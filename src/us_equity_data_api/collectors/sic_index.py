"""Lightweight SIC index: fast peers-universe widening.

The SEC directory carries no SIC code, and storing every company's
full submissions document (plus archive pages) just to learn its SIC
is slow. This module keeps only the classification fields needed for
same-SIC peer matching, in one SQLite table::

    sic_index(cik, symbol, sic, sic_description, name, source,
              retrieved_at)   -- PRIMARY KEY (cik, symbol)

One row per (company, ticker); a company with no ticker gets one row
with ``symbol=''`` so "indexed, no ticker / no SIC" is distinguishable
from "never indexed" (that distinction is what makes reruns
resumable). No full submissions document is stored by this module.

Three ingest paths, all rule-driven and universal (no company,
sector, or dataset special cases):

* Bulk archive: parse a local SEC ``submissions.zip`` (the official
  bulk file at ``BULK_SUBMISSIONS_URL``), streaming entry by entry,
  extracting only cik/sic/sicDescription/name/tickers from each
  ``CIK##########.json`` document. Archive-page entries
  (``CIK##########-submissions-*.json``) and anything else are
  counted and skipped, never parsed for classification. Upserts are
  idempotent and committed in batches, so an interrupted run keeps
  its progress and a rerun finishes the job. A record whose
  ``retrieved_at`` is older than the stored row never overwrites it.
  ``fetch_bulk_submissions_zip`` can download the archive through the
  existing ``sec.download`` (fixed-host allowlist, declared
  ``DATA_USER_AGENT`` contact identification) -- but note that path
  caps payloads at 64 MiB (curl ``--max-filesize`` in ``sec.py``),
  which the real bulk archive exceeds, so in practice the archive is
  downloaded once by the operator (or a future raised cap) and
  ingested from the local file. This module does not bypass that
  cap; it reports the failure honestly.
* Stored submissions: index companies whose submissions snapshot is
  already in the database, with no network at all.
* Per-CIK fallback: bounded parallel workers fetch only the main
  submissions document (one request per company, no archive pages,
  nothing but the index row stored) for directory CIKs that are not
  already fresh in the index. Every request first acquires a slot
  from one shared rate limiter, so the aggregate request rate is at
  most the configured rate (default 8/second, hard maximum
  10/second, SEC fair access) no matter how many workers run.
  ``sec.download`` additionally sleeps 0.6 s after the slot is
  acquired, uniformly, so slot spacing is preserved at request
  start; its internal curl retries (2, 5 s apart) are the one part
  not gated by the limiter, which the default 8/second headroom
  absorbs.

Candidate selection is targeted: only stored-directory CIKs that
are not fresh in the index are fetched, in deterministic ascending
CIK order, with ``--limit``/``--offset`` style windows.

Peers lookup (``find_same_sic_peers``) uses the SIC index first --
same-SIC candidates from the whole indexed universe, not just the
initially ingested sample -- and falls back to scanning stored
submissions snapshots when the index yields no candidates. The
target company's own SIC is resolved index-first, then from its
stored submissions. No SIC, ranking, score, or peer relationship is
ever invented: a company without a stated SIC cannot match, and
that is reported, not hidden.

Rejects: every rejected record is reported in the exact shape
``{source, record, field, reason}`` (``record`` is a safe locator --
a CIK or zip entry name -- never a payload, URL with credentials,
or upstream free text), and summaries also carry the package-wide
standardized triple from ``sec.reject_reason_fields``
(``reject_reasons`` / ``reject_reason_counts`` /
``reject_reason_records``) derived from the same rejects. The
per-record list is capped (``MAX_REJECT_EXAMPLES``) with the total
count always exact.

Freshness: a row is fresh while ``retrieved_at`` is within
``max_age_days`` (default 30). Fresh CIKs are skipped by the
per-CIK path; stale or unparseable stamps are re-fetched. Bulk
ingest upserts regardless of freshness (an explicitly supplied
archive is newer evidence) unless ``skip_fresh`` is set, but the
older-than-stored guard still applies -- pass the archive's real
retrieval time as ``retrieved_at`` (the CLI uses the file's mtime)
so an old zip cannot masquerade as fresh data.

Academic scope only, like the rest of this package.
"""

import json
import math
import os
import re
import sqlite3
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

from us_equity_data_api.collectors import sec

BULK_SUBMISSIONS_URL = (
    "https://www.sec.gov/Archives/edgar/daily-index/bulkdata/"
    "submissions.zip"
)
BULK_SOURCE = BULK_SUBMISSIONS_URL
SUBMISSIONS_SOURCE = "sec_submissions"

TABLE = "sic_index"
COLUMNS = (
    "cik", "symbol", "sic", "sic_description", "name", "source",
    "retrieved_at",
)

DEFAULT_RATE_PER_SECOND = 8.0
MAX_RATE_PER_SECOND = 10.0  # SEC fair access ceiling, never above
DEFAULT_WORKERS = 8
MAX_WORKERS = 16
DEFAULT_MAX_AGE_DAYS = 30.0
DEFAULT_PEERS_LIMIT = 100
MAX_PEERS_LIMIT = 1000
MAX_REJECT_EXAMPLES = 100
# Per-entry uncompressed cap inside the bulk zip (matches the
# package-wide raw payload cap in sec.MAX_RAW_BYTES).
MAX_ENTRY_BYTES = 64 * 1024 * 1024
MAX_BULK_ENTRIES = 500_000
DEFAULT_BATCH_SIZE = 500

_ENTRY_RE = re.compile(r"CIK(\d{10})\.json")
_ARCHIVE_ENTRY_RE = re.compile(r"CIK\d{10}-submissions-\d{3,6}\.json")
_SYMBOL_RE = re.compile(r"[A-Z0-9][A-Z0-9.\-/^]{0,19}")

__all__ = [
    "BULK_SUBMISSIONS_URL",
    "BULK_SOURCE",
    "SUBMISSIONS_SOURCE",
    "TABLE",
    "COLUMNS",
    "DEFAULT_RATE_PER_SECOND",
    "MAX_RATE_PER_SECOND",
    "DEFAULT_WORKERS",
    "MAX_WORKERS",
    "DEFAULT_MAX_AGE_DAYS",
    "DEFAULT_PEERS_LIMIT",
    "SharedRateLimiter",
    "validate_workers",
    "validate_rate_per_second",
    "validate_max_age_days",
    "normalize_cik",
    "normalize_sic",
    "make_reject",
    "ensure_sic_index",
    "extract_sic_record",
    "upsert_sic_record",
    "indexed_ciks",
    "sic_index_stats",
    "ingest_bulk_submissions_zip",
    "fetch_bulk_submissions_zip",
    "index_from_stored_submissions",
    "select_sic_candidates",
    "collect_sic_index",
    "find_same_sic_peers",
]


# ------------------------------------------------------------------
# Small pure helpers
# ------------------------------------------------------------------

def normalize_cik(value):
    """Zero-padded 10-digit CIK string, or None when not a CIK."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        number = value
    elif isinstance(value, str) and value.strip().isdigit():
        number = int(value.strip())
    else:
        return None
    if number <= 0 or number > 9_999_999_999:
        return None
    return str(number).zfill(10)


def normalize_sic(value):
    """Canonical SIC string (zero-padded 4 digits), or None.

    None/blank/0 means "no SIC stated" and also returns None; the
    caller distinguishes stated-but-invalid from absent when it
    needs a reject record (see ``extract_sic_record``).
    """
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        number = value
    elif isinstance(value, str) and value.strip().isdigit():
        number = int(value.strip())
    else:
        return None
    if number <= 0 or number > 9999:
        return None
    return str(number).zfill(4)


def _sic_is_absent(value):
    return (
        value is None
        or (isinstance(value, str) and value.strip() in ("", "0"))
        or (isinstance(value, int) and not isinstance(value, bool)
            and value == 0)
    )


def make_reject(source, record, field, reason):
    """One reject record: exact {source, record, field, reason}."""
    return {
        "source": str(source),
        "record": str(record),
        "field": field,
        "reason": str(reason),
    }


def _reject_fields(rejects):
    """Capped reject list + standardized sec.reject_reason_fields."""
    fields = sec.reject_reason_fields([
        {"source": r.get("source"), "record": r["record"],
         "field": r["field"], "reason": r["reason"]}
        for r in rejects
    ])
    return {
        "reject_count": len(rejects),
        "rejects": rejects[:MAX_REJECT_EXAMPLES],
        "rejects_truncated": len(rejects) > MAX_REJECT_EXAMPLES,
        **fields,
    }


def _failure_reason(exc):
    """Machine-readable reason; never the exception message."""
    reason = getattr(exc, "reason", None)
    if isinstance(reason, str) and re.fullmatch(
        r"[a-z][a-z0-9_]{0,127}", reason.strip()
    ):
        return reason.strip()
    return type(exc).__name__


def _parse_ts(value):
    if isinstance(value, datetime):
        stamp = value
    elif isinstance(value, str) and value.strip():
        try:
            stamp = datetime.fromisoformat(
                value.strip().replace("Z", "+00:00")
            )
        except ValueError:
            return None
    else:
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=UTC)
    return stamp.astimezone(UTC)


def _iso(value):
    stamp = _parse_ts(value)
    return stamp.isoformat() if stamp is not None else None


def _now(now=None):
    stamp = _parse_ts(now) if now is not None else None
    return stamp or datetime.now(UTC)


def _is_fresh(retrieved_at, *, now, max_age_days):
    stamp = _parse_ts(retrieved_at)
    if stamp is None:
        return False
    if max_age_days is None:
        return stamp <= now + timedelta(minutes=5)
    age = now - stamp
    return timedelta(minutes=-5) <= age <= timedelta(days=max_age_days)


def _validate_max_age(max_age_days):
    if max_age_days is None:
        return None
    if (
        isinstance(max_age_days, bool)
        or not isinstance(max_age_days, (int, float))
        or not math.isfinite(max_age_days)
        or max_age_days < 0
    ):
        raise ValueError(
            "max_age_days must be a non-negative number or None"
        )
    return float(max_age_days)


def _validate_window(limit, offset):
    if isinstance(offset, bool) or not isinstance(offset, int) \
            or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    if limit is not None and (
        isinstance(limit, bool) or not isinstance(limit, int)
        or limit < 0
    ):
        raise ValueError(
            "limit must be a non-negative integer or None"
        )


# ------------------------------------------------------------------
# Shared rate limiter (aggregate, across all workers)
# ------------------------------------------------------------------

class SharedRateLimiter:
    """Thread-safe slot reservation: aggregate rate <= configured.

    ``acquire()`` reserves the next slot under a lock -- slots are
    spaced exactly ``1 / rate`` apart, so in any one-second window
    at most ``rate`` slots can fall, however many threads contend --
    then sleeps (outside the lock) until its slot and returns the
    slot time. ``clock``/``sleep`` are injectable so pacing can be
    proven with a fake clock and no real waiting. The rate may be
    configured lower, never above SEC fair access (10/second).
    """

    def __init__(self, rate_per_second=DEFAULT_RATE_PER_SECOND, *,
                 clock=None, sleep=None):
        if (
            isinstance(rate_per_second, bool)
            or not isinstance(rate_per_second, (int, float))
            or not math.isfinite(rate_per_second)
            or rate_per_second <= 0
            or rate_per_second > MAX_RATE_PER_SECOND
        ):
            raise ValueError(
                "rate_per_second must be in (0, "
                f"{MAX_RATE_PER_SECOND:g}] (SEC fair access is at "
                "most 10 requests/second)"
            )
        self.rate_per_second = float(rate_per_second)
        self.interval = 1.0 / self.rate_per_second
        self._clock = time.monotonic if clock is None else clock
        self._sleep = time.sleep if sleep is None else sleep
        self._lock = threading.Lock()
        self._next_slot = None
        self._acquired = 0

    @property
    def acquired_count(self):
        with self._lock:
            return self._acquired

    def acquire(self):
        """Reserve a slot, wait for it, return the slot time."""
        with self._lock:
            now = self._clock()
            slot = now if self._next_slot is None else max(
                now, self._next_slot
            )
            self._next_slot = slot + self.interval
            self._acquired += 1
            wait = slot - now
        if wait > 0:
            self._sleep(wait)
        return slot


def validate_rate_per_second(rate_per_second):
    """Configured aggregate rate, enforcing the fair-access cap."""
    return SharedRateLimiter(rate_per_second).rate_per_second


def validate_max_age_days(max_age_days):
    return _validate_max_age(max_age_days)


def validate_workers(workers):
    if (
        isinstance(workers, bool)
        or not isinstance(workers, int)
        or workers < 1
        or workers > MAX_WORKERS
    ):
        raise ValueError(
            f"workers must be an integer in [1, {MAX_WORKERS}]"
        )
    return workers


# ------------------------------------------------------------------
# Storage
# ------------------------------------------------------------------

def ensure_sic_index(db):
    """Create the sic_index table/indexes idempotently on ``db``.

    Safe to call repeatedly and from parallel writers (busy timeout
    is the caller's connection setting; DDL is IF NOT EXISTS). An
    existing table missing required columns is an error, never
    silently reshaped.
    """
    db.execute(
        f"CREATE TABLE IF NOT EXISTS {TABLE} ("
        "cik TEXT NOT NULL, symbol TEXT NOT NULL DEFAULT '', "
        "sic TEXT, sic_description TEXT, name TEXT, "
        "source TEXT NOT NULL, retrieved_at TEXT NOT NULL, "
        "PRIMARY KEY (cik, symbol))"
    )
    existing = {
        row[1] for row in db.execute(f"PRAGMA table_info({TABLE})")
    }
    missing = [c for c in COLUMNS if c not in existing]
    if missing:
        raise RuntimeError(
            f"existing {TABLE} table is missing columns {missing}; "
            "refusing to reshape it"
        )
    db.execute(
        f"CREATE INDEX IF NOT EXISTS idx_{TABLE}_sic "
        f"ON {TABLE}(sic, cik)"
    )
    db.execute(
        f"CREATE INDEX IF NOT EXISTS idx_{TABLE}_symbol "
        f"ON {TABLE}(symbol, cik)"
    )
    return db


@contextmanager
def _db(db_path=None, *, create=True):
    """Yield a connection for a path / connection / default DB.

    Writer mode (``create=True``) creates the file, parent
    directory, and table. Read mode never creates anything: it
    yields None when the database file does not exist, and opens
    mode=ro otherwise. A caller-supplied connection is yielded
    as-is and never closed here.
    """
    if isinstance(db_path, sqlite3.Connection):
        if create:
            ensure_sic_index(db_path)
        yield db_path
        return
    path = Path(sec.DB if db_path is None else db_path)
    if not create:
        if not path.is_file():
            yield None
            return
        uri = path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=30)) as db:
            db.execute("PRAGMA busy_timeout=30000")
            yield db
        return
    if str(path) != ":memory:" and path.parent != Path(""):
        path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=30)) as db:
        db.execute("PRAGMA busy_timeout=30000")
        try:
            db.execute("PRAGMA journal_mode=WAL").fetchone()
        except sqlite3.Error:
            pass
        db.execute("PRAGMA synchronous=NORMAL")
        ensure_sic_index(db)
        db.commit()
        if str(path) != ":memory:":
            for suffix in ("", "-wal", "-shm"):
                try:
                    os.chmod(str(path) + suffix, 0o600)
                except OSError:
                    pass
        yield db


def _table_exists(db):
    return db is not None and db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (TABLE,),
    ).fetchone() is not None


def upsert_sic_record(db, record, *, allow_rollback=False):
    """Replace one company's index rows; return a status dict.

    The company's symbol set is replaced wholesale (the source
    document is the truth for its tickers). A record older than the
    stored row is skipped (``skipped_older``) unless
    ``allow_rollback`` -- an old bulk archive must not overwrite
    fresher per-CIK data. Does not commit; the caller batches.
    """
    cik = record["cik"]
    if not allow_rollback:
        stamps = [
            stamp for (value,) in db.execute(
                f"SELECT retrieved_at FROM {TABLE} WHERE cik=?",
                (cik,),
            )
            if (stamp := _parse_ts(value)) is not None
        ]
        new = _parse_ts(record["retrieved_at"])
        if stamps and new is not None and new < max(stamps):
            return {"rows": 0, "skipped_older": True}
    db.execute(f"DELETE FROM {TABLE} WHERE cik=?", (cik,))
    symbols = record.get("symbols") or [""]
    db.executemany(
        f"INSERT INTO {TABLE}({','.join(COLUMNS)}) "
        "VALUES(?,?,?,?,?,?,?)",
        [
            (
                cik, symbol, record.get("sic"),
                record.get("sic_description"), record.get("name"),
                record["source"], record["retrieved_at"],
            )
            for symbol in symbols
        ],
    )
    return {"rows": len(symbols), "skipped_older": False}


def indexed_ciks(db_path=None, *, fresh_only=False,
                 max_age_days=DEFAULT_MAX_AGE_DAYS, now=None):
    """Set of CIKs in the index (optionally only fresh ones)."""
    max_age_days = _validate_max_age(max_age_days)
    stamp = _now(now)
    with _db(db_path, create=False) as db:
        if not _table_exists(db):
            return set()
        rows = db.execute(
            f"SELECT cik, MAX(retrieved_at) FROM {TABLE} GROUP BY cik"
        ).fetchall()
    return {
        cik for cik, retrieved in rows
        if normalize_cik(cik) is not None
        and (not fresh_only or _is_fresh(
            retrieved, now=stamp, max_age_days=max_age_days))
    }


def sic_index_stats(db_path=None, *, max_age_days=DEFAULT_MAX_AGE_DAYS,
                    now=None):
    """Index size/freshness counts; zeros when no index exists."""
    max_age_days = _validate_max_age(max_age_days)
    stamp = _now(now)
    stats = {
        "indexed_company_count": 0,
        "indexed_with_sic_count": 0,
        "indexed_without_sic_count": 0,
        "fresh_company_count": 0,
        "stale_company_count": 0,
        "row_count": 0,
        "max_age_days": max_age_days,
    }
    with _db(db_path, create=False) as db:
        if not _table_exists(db):
            return stats
        rows = db.execute(
            f"SELECT cik, MAX(sic), MAX(retrieved_at), COUNT(*) "
            f"FROM {TABLE} GROUP BY cik"
        ).fetchall()
    for _cik, sic, retrieved, count in rows:
        stats["indexed_company_count"] += 1
        stats["row_count"] += count
        if sic:
            stats["indexed_with_sic_count"] += 1
        else:
            stats["indexed_without_sic_count"] += 1
        if _is_fresh(retrieved, now=stamp, max_age_days=max_age_days):
            stats["fresh_company_count"] += 1
        else:
            stats["stale_company_count"] += 1
    return stats


# ------------------------------------------------------------------
# Extraction: submissions document -> lightweight record
# ------------------------------------------------------------------

def extract_sic_record(document, *, expected_cik=None, source,
                       retrieved_at, record_locator=None):
    """(record | None, rejects) from one submissions document.

    Only cik/sic/sicDescription/name/tickers are read; everything
    else in the document is ignored and never stored. A missing or
    mismatched CIK rejects the whole record (indexing the wrong
    company is worse than indexing nothing); a stated-but-invalid
    SIC/ticker/name rejects that field only, and the company is
    still indexed (without the bad field) so reruns stay resumable.
    An absent SIC is not a reject -- it is honest missing data.
    """
    locator = record_locator or expected_cik or "unknown"
    rejects = []

    def reject(field, reason):
        rejects.append(make_reject(source, locator, field, reason))

    if not isinstance(document, dict):
        reject("document", "submissions_not_object")
        return None, rejects
    cik = normalize_cik(document.get("cik"))
    if cik is None:
        reject("cik", "cik_missing_or_invalid")
        return None, rejects
    if expected_cik is not None and cik != normalize_cik(expected_cik):
        reject("cik", "cik_mismatch")
        return None, rejects
    locator = record_locator or cik

    raw_sic = document.get("sic")
    sic = normalize_sic(raw_sic)
    if sic is None and not _sic_is_absent(raw_sic):
        reject("sic", "sic_invalid_format")

    description = document.get("sicDescription")
    if description is not None and not isinstance(description, str):
        reject("sicDescription", "sic_description_not_string")
        description = None
    elif isinstance(description, str):
        description = description.strip() or None

    name = document.get("name")
    if name is not None and not isinstance(name, str):
        reject("name", "name_not_string")
        name = None
    elif isinstance(name, str):
        name = name.strip() or None

    tickers = document.get("tickers")
    symbols = []
    if tickers is not None and not isinstance(tickers, list):
        reject("tickers", "tickers_not_list")
    elif isinstance(tickers, list):
        for ticker in tickers:
            symbol = (
                ticker.strip().upper()
                if isinstance(ticker, str) else ""
            )
            if not _SYMBOL_RE.fullmatch(symbol):
                reject("tickers", "ticker_invalid_format")
            elif symbol not in symbols:
                symbols.append(symbol)

    stamp = _iso(retrieved_at)
    if stamp is None:
        reject("retrieved_at", "retrieved_at_invalid")
        return None, rejects
    return {
        "cik": cik,
        "symbols": symbols,
        "sic": sic,
        "sic_description": description,
        "name": name,
        "source": str(source),
        "retrieved_at": stamp,
    }, rejects


def _parse_document_bytes(raw):
    def _constant(name):
        raise ValueError("non-finite JSON constant: " + name)

    return json.loads(raw, parse_constant=_constant)


# ------------------------------------------------------------------
# Bulk submissions.zip ingest
# ------------------------------------------------------------------

def _directory_cik_set(directory):
    """CIK set from stored-directory rows (list or {fields,data})."""
    if isinstance(directory, dict):
        fields, data = directory.get("fields"), directory.get("data")
        rows = []
        if isinstance(fields, list) and isinstance(data, list):
            for row in data:
                if isinstance(row, (list, tuple)) \
                        and len(row) == len(fields):
                    rows.append(dict(zip(fields, row)))
    elif isinstance(directory, (list, tuple)):
        rows = list(directory)
    else:
        rows = []
    return {
        cik for row in rows if isinstance(row, dict)
        if (cik := normalize_cik(row.get("cik"))) is not None
    }


def ingest_bulk_submissions_zip(zip_source, db_path=None, *,
                                only_ciks=None, directory=None,
                                retrieved_at=None, source=BULK_SOURCE,
                                limit=None, offset=0,
                                skip_fresh=False,
                                max_age_days=DEFAULT_MAX_AGE_DAYS,
                                batch_size=DEFAULT_BATCH_SIZE,
                                max_entry_bytes=MAX_ENTRY_BYTES,
                                dry_run=False, now=None):
    """Stream a local submissions.zip into the SIC index.

    ``zip_source`` is a path, bytes, or a binary file object.
    ``only_ciks`` / ``directory`` restrict ingest to a targeted CIK
    set (e.g. the stored directory); other entries are counted as
    skipped, not parsed. ``limit`` caps candidate entries processed
    this run (combine with ``skip_fresh`` to chunk a huge archive
    resumably). Entries are processed in filename order and
    committed every ``batch_size`` companies, so partial progress
    survives interruption and reruns are idempotent. A dry run
    parses and counts but writes nothing (and creates no database).
    """
    _validate_window(limit, offset)
    max_age_days = _validate_max_age(max_age_days)
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) \
            or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")
    stamp = _now(now)
    retrieved = _iso(retrieved_at) if retrieved_at is not None \
        else stamp.isoformat()
    if retrieved is None:
        raise ValueError("retrieved_at must be an ISO timestamp")

    targeted = None
    if only_ciks is not None:
        targeted = {
            cik for value in only_ciks
            if (cik := normalize_cik(value)) is not None
        }
    if directory is not None:
        from_directory = _directory_cik_set(directory)
        targeted = from_directory if targeted is None \
            else targeted & from_directory

    fresh = set()
    if skip_fresh:
        fresh = indexed_ciks(
            db_path, fresh_only=True, max_age_days=max_age_days,
            now=stamp,
        )

    if isinstance(zip_source, (bytes, bytearray)):
        import io
        handle, close_handle = io.BytesIO(bytes(zip_source)), True
    elif hasattr(zip_source, "read"):
        handle, close_handle = zip_source, False
    else:
        handle, close_handle = Path(zip_source), False

    summary = {
        "source": str(source),
        "retrieved_at": retrieved,
        "dry_run": bool(dry_run),
        "targeted_cik_count": (
            len(targeted) if targeted is not None else None
        ),
        "entry_count": 0,
        "candidate_entry_count": 0,
        "skipped_archive_page_count": 0,
        "skipped_other_entry_count": 0,
        "skipped_outside_target_count": 0,
        "skipped_fresh_count": 0,
        "processed_count": 0,
        "indexed_count": 0,
        "indexed_with_sic_count": 0,
        "indexed_without_sic_count": 0,
        "skipped_older_count": 0,
        "duplicate_entry_count": 0,
        "remaining_candidate_count": 0,
        "row_count_written": 0,
    }
    rejects = []
    seen_ciks = set()

    try:
        archive = zipfile.ZipFile(handle)
    except (zipfile.BadZipFile, OSError) as exc:
        raise ValueError(
            f"bulk submissions archive is not a readable zip "
            f"({type(exc).__name__})"
        ) from exc

    with archive:
        infos = archive.infolist()
        if len(infos) > MAX_BULK_ENTRIES:
            raise ValueError(
                f"bulk archive has {len(infos)} entries, above the "
                f"{MAX_BULK_ENTRIES} entry cap"
            )
        candidates = []
        for info in infos:
            summary["entry_count"] += 1
            base = info.filename.rsplit("/", 1)[-1]
            if info.is_dir():
                summary["skipped_other_entry_count"] += 1
            elif _ARCHIVE_ENTRY_RE.fullmatch(base):
                summary["skipped_archive_page_count"] += 1
            elif (match := _ENTRY_RE.fullmatch(base)) is not None:
                candidates.append((base, match.group(1), info))
            else:
                summary["skipped_other_entry_count"] += 1
        candidates.sort(key=lambda item: item[0])
        summary["candidate_entry_count"] = len(candidates)

        pending = []
        for base, cik, info in candidates:
            if targeted is not None and cik not in targeted:
                summary["skipped_outside_target_count"] += 1
            elif cik in fresh:
                summary["skipped_fresh_count"] += 1
            else:
                pending.append((base, cik, info))
        window = pending[offset:]
        if limit is not None:
            summary["remaining_candidate_count"] = max(
                0, len(window) - limit
            )
            window = window[:limit]
        pending = window

        def flush(db, records):
            for record in records:
                result = upsert_sic_record(db, record)
                if result["skipped_older"]:
                    summary["skipped_older_count"] += 1
                else:
                    summary["indexed_count"] += 1
                    summary["row_count_written"] += result["rows"]
                    if record["sic"]:
                        summary["indexed_with_sic_count"] += 1
                    else:
                        summary["indexed_without_sic_count"] += 1
            if records:
                db.commit()

        # Dry runs never open a writer (no DB file, no table).
        db_context = _db(db_path, create=True) if not dry_run \
            else _null_db()
        with db_context as db:
            batch = []
            for base, cik, info in pending:
                summary["processed_count"] += 1
                if cik in seen_ciks:
                    summary["duplicate_entry_count"] += 1
                seen_ciks.add(cik)
                if info.file_size > max_entry_bytes:
                    rejects.append(make_reject(
                        source, base, "document", "entry_too_large"))
                    continue
                try:
                    chunks, total = [], 0
                    with archive.open(info) as entry:
                        while True:
                            chunk = entry.read(1024 * 1024)
                            if not chunk:
                                break
                            total += len(chunk)
                            if total > max_entry_bytes:
                                raise ValueError("entry_too_large")
                            chunks.append(chunk)
                    document = _parse_document_bytes(b"".join(chunks))
                except ValueError as exc:
                    reason = (
                        "entry_too_large"
                        if str(exc) == "entry_too_large"
                        else "document_unreadable_json"
                    )
                    rejects.append(make_reject(
                        source, base, "document", reason))
                    continue
                except (OSError, RuntimeError, RecursionError) as exc:
                    rejects.append(make_reject(
                        source, base, "document",
                        f"entry_unreadable_{type(exc).__name__}"))
                    continue
                record, record_rejects = extract_sic_record(
                    document, expected_cik=cik, source=source,
                    retrieved_at=retrieved, record_locator=base,
                )
                rejects.extend(record_rejects)
                if record is None:
                    continue
                if dry_run:
                    summary["indexed_count"] += 1
                    summary["row_count_written"] += max(
                        1, len(record["symbols"]))
                    if record["sic"]:
                        summary["indexed_with_sic_count"] += 1
                    else:
                        summary["indexed_without_sic_count"] += 1
                    continue
                batch.append(record)
                if len(batch) >= batch_size:
                    flush(db, batch)
                    batch = []
            if batch:
                flush(db, batch)
    if close_handle:
        handle.close()
    summary.update(_reject_fields(rejects))
    return summary


@contextmanager
def _null_db():
    yield None


def fetch_bulk_submissions_zip(dest_path, *, url=BULK_SUBMISSIONS_URL,
                               download_fn=None):
    """Download the bulk archive to ``dest_path`` via sec.download.

    The URL must be https on sec.gov (or a subdomain) and name a
    ``submissions.zip`` -- the same host rule ``sec.download``
    enforces, checked here first so a bad URL fails before any
    network call. The declared ``DATA_USER_AGENT`` identification
    and pacing come from ``sec.download`` itself. Honest limit:
    that path caps payloads at 64 MiB, which the real archive
    exceeds; the failure propagates as-is (never an empty file
    presented as success) and the local-file ingest path is the
    supported route until the cap is raised in ``sec.py``.
    ``download_fn(url) -> bytes`` is injectable for tests.
    """
    parts = urlsplit(url) if isinstance(url, str) else None
    host = (parts.hostname or "").lower() if parts else ""
    if (
        parts is None
        or parts.scheme != "https"
        or not (host == "sec.gov" or host.endswith(".sec.gov"))
        or parts.username or parts.password or parts.fragment
        or parts.port not in (None, 443)
        or not parts.path.endswith("/submissions.zip")
    ):
        raise ValueError(
            "bulk submissions URL must be https on sec.gov and end "
            "with /submissions.zip"
        )
    download = sec.download if download_fn is None else download_fn
    raw = download(url)
    if not isinstance(raw, (bytes, bytearray)) or not raw:
        raise ValueError("bulk submissions download returned no bytes")
    dest = Path(dest_path)
    if dest.is_dir():
        raise ValueError("bulk submissions destination is a directory")
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    try:
        with open(tmp, "wb") as out:
            out.write(raw)
        os.replace(tmp, dest)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
    return {
        "source": url,
        "dest_path": str(dest),
        "byte_count": len(raw),
        "retrieved_at": datetime.now(UTC).isoformat(),
    }


# ------------------------------------------------------------------
# Index from already-stored submissions (no network)
# ------------------------------------------------------------------

def _stored_submissions(db):
    """[(cik, document|None, source, retrieved_at)] from snapshots."""
    if db is None or db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' "
        "AND name='snapshots'"
    ).fetchone() is None:
        return []
    rows = db.execute(
        "SELECT identity, body, source, fetched, retrieved_at "
        "FROM snapshots WHERE dataset='submissions'"
    ).fetchall()
    out = []
    for identity, body, source, fetched, retrieved in rows:
        cik = normalize_cik(identity)
        if cik is None:
            continue
        try:
            document = json.loads(body)
        except (ValueError, TypeError, RecursionError):
            document = None
        out.append((
            cik, document, source or SUBMISSIONS_SOURCE,
            retrieved or fetched,
        ))
    return out


def _index_stored_on(db, *, max_age_days, refresh, stamp):
    fresh = set()
    if not refresh and _table_exists(db):
        fresh = {
            cik for cik, retrieved in db.execute(
                f"SELECT cik, MAX(retrieved_at) FROM {TABLE} "
                "GROUP BY cik"
            )
            if _is_fresh(retrieved, now=stamp,
                         max_age_days=max_age_days)
        }
    summary = {
        "stored_submissions_count": 0,
        "scanned_count": 0,
        "indexed_count": 0,
        "indexed_with_sic_count": 0,
        "indexed_without_sic_count": 0,
        "skipped_fresh_count": 0,
        "skipped_older_count": 0,
        "unreadable_count": 0,
    }
    rejects = []
    stored = _stored_submissions(db)
    summary["stored_submissions_count"] = len(stored)
    for cik, document, source, retrieved in sorted(stored):
        if cik in fresh:
            summary["skipped_fresh_count"] += 1
            continue
        summary["scanned_count"] += 1
        if document is None:
            summary["unreadable_count"] += 1
            rejects.append(make_reject(
                source, cik, "document",
                "stored_submissions_unreadable"))
            continue
        record, record_rejects = extract_sic_record(
            document, expected_cik=cik, source=source,
            retrieved_at=_iso(retrieved) or stamp.isoformat(),
        )
        rejects.extend(record_rejects)
        if record is None:
            summary["unreadable_count"] += 1
            continue
        result = upsert_sic_record(
            db, record, allow_rollback=refresh)
        if result["skipped_older"]:
            summary["skipped_older_count"] += 1
        else:
            summary["indexed_count"] += 1
            if record["sic"]:
                summary["indexed_with_sic_count"] += 1
            else:
                summary["indexed_without_sic_count"] += 1
    db.commit()
    summary.update(_reject_fields(rejects))
    return summary


def index_from_stored_submissions(db_path=None, *,
                                  max_age_days=DEFAULT_MAX_AGE_DAYS,
                                  refresh=False, now=None):
    """Populate the index from stored submissions; no network."""
    max_age_days = _validate_max_age(max_age_days)
    stamp = _now(now)
    with _db(db_path, create=True) as db:
        return _index_stored_on(
            db, max_age_days=max_age_days, refresh=refresh,
            stamp=stamp,
        )


# ------------------------------------------------------------------
# Targeted candidate selection + parallel per-CIK collect
# ------------------------------------------------------------------

def select_sic_candidates(directory, fresh_indexed_ciks=(), *,
                          refresh=False, limit=None, offset=0):
    """Pure targeted plan: directory CIKs not fresh in the index.

    Deterministic ascending CIK order (same convention as
    ``peers_universe.build_plan``); the directory has no SIC, so
    freshness in the index is the only exclusion -- a company is
    never excluded by a guessed classification.
    """
    _validate_window(limit, offset)
    directory_ciks = _directory_cik_set(directory)
    fresh = {
        cik for value in fresh_indexed_ciks or ()
        if (cik := normalize_cik(value)) is not None
    }
    ordered = sorted(directory_ciks)
    eligible = ordered if refresh else [
        cik for cik in ordered if cik not in fresh
    ]
    window = eligible[offset:]
    planned = window if limit is None else window[:limit]
    return {
        "directory_company_count": len(ordered),
        "fresh_indexed_in_directory_count": len(
            directory_ciks & fresh),
        "skipped_fresh_count": (
            0 if refresh else len(directory_ciks & fresh)),
        "eligible_count": len(eligible),
        "offset": offset,
        "limit": limit,
        "planned_count": len(planned),
        "planned_ciks": planned,
        "remaining_after_plan_count": len(window) - len(planned),
        "refresh": bool(refresh),
    }


def _default_fetch_document(cik):
    """One paced download of the main submissions document only."""
    url = sec.issuer_sources(cik)["submissions"]
    raw = sec.download(url)
    return _parse_document_bytes(raw), url, datetime.now(UTC)


def _coerce_fetched(result, cik, stamp):
    """(document, source, retrieved_at) from an injected fetch."""
    if isinstance(result, (tuple, list)):
        # sec.fetch_submissions shape: (document, table, missing)
        document = result[0] if result else None
        return document, SUBMISSIONS_SOURCE, stamp
    if isinstance(result, (bytes, bytearray)):
        return _parse_document_bytes(bytes(result)), \
            SUBMISSIONS_SOURCE, stamp
    return result, SUBMISSIONS_SOURCE, stamp


def collect_sic_index(directory=None, db_path=None, *,
                      fetch_fn=None, workers=DEFAULT_WORKERS,
                      rate_per_second=DEFAULT_RATE_PER_SECOND,
                      rate_limiter=None, limit=None, offset=0,
                      refresh=False,
                      max_age_days=DEFAULT_MAX_AGE_DAYS,
                      index_stored_first=True, dry_run=False,
                      now=None):
    """Fast targeted ingest: stored first, then parallel per-CIK.

    ``directory`` is the stored directory snapshot body; when None
    it is read from the database. Companies already fresh in the
    index are skipped (resumable: rerun to continue), stored
    submissions are indexed locally first when
    ``index_stored_first``, and the remaining directory CIKs are
    fetched by at most ``workers`` threads sharing one rate limiter
    (aggregate <= ``rate_per_second`` <= 10/second). One company's
    failure is a reject record, never a stopped run; partial
    progress is committed as it lands. ``fetch_fn(cik)`` may return
    a document dict, raw bytes, or the ``sec.fetch_submissions``
    tuple; the default fetches only the main document through
    ``sec.download`` and stores only the index row. A dry run
    reports the plan with no network and no writes.
    """
    workers = validate_workers(workers)
    _validate_window(limit, offset)
    max_age_days = _validate_max_age(max_age_days)
    stamp = _now(now)
    limiter = rate_limiter or SharedRateLimiter(rate_per_second)
    if not isinstance(limiter, SharedRateLimiter):
        raise ValueError("rate_limiter must be a SharedRateLimiter")

    with _db(db_path, create=not dry_run) as db:
        if directory is None:
            directory = _load_directory(db)
        stored_summary = None
        if index_stored_first and not dry_run:
            stored_summary = _index_stored_on(
                db, max_age_days=max_age_days, refresh=refresh,
                stamp=stamp,
            )
        fresh = set()
        if _table_exists(db):
            fresh = {
                cik for cik, retrieved in db.execute(
                    f"SELECT cik, MAX(retrieved_at) FROM {TABLE} "
                    "GROUP BY cik"
                )
                if _is_fresh(retrieved, now=stamp,
                             max_age_days=max_age_days)
            }
        plan = select_sic_candidates(
            directory, fresh, refresh=refresh, limit=limit,
            offset=offset,
        )
        summary = {
            **plan,
            "dry_run": bool(dry_run),
            "workers": workers,
            "rate_per_second": limiter.rate_per_second,
            "max_age_days": max_age_days,
            "rate_limit_note": (
                "one shared limiter gates every per-CIK request; "
                "aggregate rate <= rate_per_second <= 10/second "
                "(SEC fair access); sec.download pacing and its "
                "internal retries are additional"
            ),
            "stored_indexing": stored_summary,
            "attempted_count": 0,
            "indexed_count": 0,
            "indexed_with_sic_count": 0,
            "indexed_without_sic_count": 0,
            "failed_count": 0,
            "skipped_older_count": 0,
        }
        if dry_run:
            summary.update(_reject_fields([]))
            return summary

        def fetch_one(cik):
            limiter.acquire()
            if fetch_fn is None:
                document, source, retrieved = \
                    _default_fetch_document(cik)
            else:
                document, source, retrieved = _coerce_fetched(
                    fetch_fn(cik), cik, stamp)
            return extract_sic_record(
                document, expected_cik=cik, source=source,
                retrieved_at=retrieved,
            )

        rejects = []
        started = time.monotonic()
        planned = plan["planned_ciks"]
        summary["attempted_count"] = len(planned)
        completed = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(fetch_one, cik): cik
                       for cik in planned}
            for future in as_completed(futures):
                cik = futures[future]
                completed += 1
                try:
                    record, record_rejects = future.result()
                except Exception as exc:  # isolate per company
                    summary["failed_count"] += 1
                    rejects.append(make_reject(
                        SUBMISSIONS_SOURCE, cik, "document",
                        _failure_reason(exc)))
                    continue
                rejects.extend(record_rejects)
                if record is None:
                    summary["failed_count"] += 1
                    continue
                result = upsert_sic_record(
                    db, record, allow_rollback=refresh)
                if result["skipped_older"]:
                    summary["skipped_older_count"] += 1
                else:
                    summary["indexed_count"] += 1
                    if record["sic"]:
                        summary["indexed_with_sic_count"] += 1
                    else:
                        summary["indexed_without_sic_count"] += 1
                if completed % 50 == 0:
                    db.commit()
        db.commit()
        summary["duration_seconds"] = round(
            time.monotonic() - started, 3)
        summary["limiter_acquired_count"] = limiter.acquired_count
        summary.update(_reject_fields(rejects))
        return summary


def _load_directory(db):
    if db is None or db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' "
        "AND name='snapshots'"
    ).fetchone() is None:
        raise ValueError(
            "no stored directory snapshot; run "
            "`collect --source sec --directory` first"
        )
    row = db.execute(
        "SELECT body FROM snapshots "
        "WHERE dataset='directory' AND identity='US'"
    ).fetchone()
    if row is None:
        raise ValueError(
            "no stored directory snapshot; run "
            "`collect --source sec --directory` first"
        )
    try:
        directory = json.loads(row[0])
    except (ValueError, TypeError) as exc:
        raise ValueError(
            "stored directory snapshot is unreadable"
        ) from exc
    if not isinstance(directory, list) or not directory:
        raise ValueError("stored directory snapshot is empty")
    return directory


# ------------------------------------------------------------------
# Peers lookup: SIC index first, stored submissions fallback
# ------------------------------------------------------------------

def _candidate(cik, symbols, name, sic, description, source_value,
               source_kind, retrieved_at):
    symbols = [s for s in symbols if s]
    return {
        "cik": cik,
        "symbol": symbols[0] if symbols else None,
        "symbols": symbols,
        "tickers": symbols,
        "name": name,
        "sic": sic,
        "industry_code": sic,
        "sic_description": description,
        "classification_system": "SEC SIC",
        "classification_source": source_value,
        "source": source_kind,
        "retrieved_at": retrieved_at,
    }


def find_same_sic_peers(db_path=None, *, cik=None, symbol=None,
                        sic=None, limit=DEFAULT_PEERS_LIMIT):
    """Same-SIC peer candidates, SIC index first, stored fallback.

    Identify the target by ``cik``, ``symbol``, or directly by
    ``sic``. The target's SIC resolves from the index first, then
    its stored submissions. Candidates come from the whole SIC
    index (beyond any initially ingested sample) when it has any;
    only when the index yields none does the stored-submissions
    scan run. The target company itself is always excluded.
    Ordering is deterministic (ascending CIK); there is no ranking
    or scoring. Read-only: never creates the database or table.
    """
    if isinstance(limit, bool) or not isinstance(limit, int) \
            or limit < 1 or limit > MAX_PEERS_LIMIT:
        raise ValueError(
            f"limit must be an integer in [1, {MAX_PEERS_LIMIT}]"
        )
    target_cik = normalize_cik(cik) if cik is not None else None
    if cik is not None and target_cik is None:
        raise ValueError("cik must be a positive integer CIK")
    target_symbol = None
    if symbol is not None:
        if not isinstance(symbol, str) \
                or not _SYMBOL_RE.fullmatch(symbol.strip().upper()):
            raise ValueError("symbol is not a valid ticker symbol")
        target_symbol = symbol.strip().upper()
    target_sic = None
    if sic is not None:
        target_sic = normalize_sic(sic)
        if target_sic is None:
            raise ValueError("sic must be a stated SIC code")

    result = {
        "cik": target_cik,
        "symbol": target_symbol,
        "sic": target_sic,
        "industry_code": target_sic,
        "classification_system": "SEC SIC",
        "candidates": [],
        "candidate_count": 0,
        "candidates_returned": 0,
        "candidates_truncated": False,
        "candidate_source": None,
        "missing_reason": None,
        "candidate_universe": {
            "sic_index_company_count": 0,
            "sic_index_with_sic_count": 0,
            "stored_submissions_count": 0,
            "scope_note": (
                "candidates are same-SIC companies in the SIC "
                "index when it has any, otherwise in stored "
                "submissions snapshots; companies never indexed "
                "or stored cannot be classified (the directory "
                "carries no SIC) and are not guessed"
            ),
        },
    }

    with _db(db_path, create=False) as db:
        if db is None:
            result["missing_reason"] = "database_not_ingested"
            return result
        has_index = _table_exists(db)
        has_snapshots = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' "
            "AND name='snapshots'"
        ).fetchone() is not None
        if has_snapshots:
            result["candidate_universe"][
                "stored_submissions_count"] = db.execute(
                "SELECT COUNT(*) FROM snapshots "
                "WHERE dataset='submissions'"
            ).fetchone()[0]
        if has_index:
            universe = result["candidate_universe"]
            universe["sic_index_company_count"] = db.execute(
                f"SELECT COUNT(DISTINCT cik) FROM {TABLE}"
            ).fetchone()[0]
            universe["sic_index_with_sic_count"] = db.execute(
                f"SELECT COUNT(DISTINCT cik) FROM {TABLE} "
                "WHERE sic IS NOT NULL AND sic != ''"
            ).fetchone()[0]

        stored_cache = []

        def stored():
            # Bodies are loaded only when a fallback actually
            # needs them (target resolution or candidate scan).
            if not stored_cache:
                stored_cache.append(_stored_submissions(db))
            return stored_cache[0]

        # Resolve target identity / SIC: index first, stored next.
        if target_cik is None and target_symbol is not None:
            matches = []
            if has_index:
                matches = [row[0] for row in db.execute(
                    f"SELECT DISTINCT cik FROM {TABLE} "
                    "WHERE symbol=? ORDER BY cik", (target_symbol,),
                )]
            if len(matches) > 1:
                raise ValueError(
                    "symbol maps to multiple CIKs in the SIC index; "
                    "look up by cik"
                )
            if matches:
                target_cik = matches[0]
            else:
                stored_matches = sorted({
                    entry_cik
                    for entry_cik, document, _src, _ret in stored()
                    if isinstance(document, dict)
                    and isinstance(document.get("tickers"), list)
                    and target_symbol in [
                        t.strip().upper()
                        for t in document["tickers"]
                        if isinstance(t, str)
                    ]
                })
                if len(stored_matches) > 1:
                    raise ValueError(
                        "symbol maps to multiple CIKs in stored "
                        "submissions; look up by cik"
                    )
                if stored_matches:
                    target_cik = stored_matches[0]
            result["cik"] = target_cik
        if target_sic is None and target_cik is not None:
            if has_index:
                row = db.execute(
                    f"SELECT sic FROM {TABLE} WHERE cik=? "
                    "AND sic IS NOT NULL AND sic != '' LIMIT 1",
                    (target_cik,),
                ).fetchone()
                if row:
                    target_sic = row[0]
            if target_sic is None:
                for entry_cik, document, _src, _ret in stored():
                    if entry_cik == target_cik and isinstance(
                            document, dict):
                        target_sic = normalize_sic(
                            document.get("sic"))
                        break
            result["sic"] = target_sic
            result["industry_code"] = target_sic

        if target_sic is None:
            result["missing_reason"] = (
                "industry_code_not_stored_for_company_cannot_match_peers"
                if target_cik is not None or target_symbol is not None
                else "no_target_company_or_sic_given"
            )
            return result

        # Index candidates first (SQL-filtered by SIC).
        index_candidates = []
        if has_index:
            rows = db.execute(
                f"SELECT {','.join(COLUMNS)} FROM {TABLE} "
                "WHERE cik IN (SELECT cik FROM " + TABLE +
                " WHERE sic=?) ORDER BY cik, symbol",
                (target_sic,),
            ).fetchall()
            by_cik = {}
            for row in rows:
                by_cik.setdefault(row[0], []).append(row)
            for cand_cik in sorted(by_cik):
                if cand_cik == target_cik:
                    continue
                cand_rows = by_cik[cand_cik]
                matching = [r for r in cand_rows
                            if r[2] == target_sic]
                if not matching:
                    continue
                first = matching[0]
                index_candidates.append(_candidate(
                    cand_cik, [r[1] for r in cand_rows], first[4],
                    target_sic, first[3], first[5], "sic_index",
                    first[6],
                ))
        if index_candidates:
            candidates, source_kind = index_candidates, "sic_index"
        else:
            candidates = []
            for entry_cik, document, source, retrieved in sorted(
                stored()
            ):
                if entry_cik == target_cik \
                        or not isinstance(document, dict):
                    continue
                if normalize_sic(document.get("sic")) != target_sic:
                    continue
                record, _rejects = extract_sic_record(
                    document, expected_cik=entry_cik, source=source,
                    retrieved_at=_iso(retrieved)
                    or datetime.now(UTC).isoformat(),
                )
                if record is None:
                    continue
                candidates.append(_candidate(
                    entry_cik, record["symbols"], record["name"],
                    target_sic, record["sic_description"], source,
                    "stored_submissions", record["retrieved_at"],
                ))
            source_kind = "stored_submissions" if candidates else None

    result["candidate_count"] = len(candidates)
    result["candidates"] = candidates[:limit]
    result["candidates_returned"] = len(result["candidates"])
    result["candidates_truncated"] = len(candidates) > limit
    result["candidate_source"] = source_kind
    if not candidates:
        result["missing_reason"] = (
            "no_same_sic_company_in_sic_index_or_stored_submissions"
        )
    return result
