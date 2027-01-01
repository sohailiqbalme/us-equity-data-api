"""Source receipts and reproducible local evidence checks.

Honesty boundary: verification here proves local content consistency
only -- the stored raw bytes hash to the stored digest and replay
through the stored normalizer to the stored body. It does not
authenticate the origin. Source hosts are allowlisted at ingest, and
responses say exactly this instead of claiming origin verification.

All read paths use a read-only connection and run no DDL. Legacy
databases (missing migration columns) are read with NULL fallbacks;
a writer/startup connection performs the migration.
"""

import copy
import hashlib
import json
import os
import re
import sqlite3
import threading
from collections import OrderedDict
from datetime import date
from urllib.parse import urlsplit

from fastapi import HTTPException

from ingest import LEGACY_NORMALIZER, NORMALIZER, connect, parse, table_columns

RULES = NORMALIZER
VERIFICATION = "local content digest and replay only; origin not authenticated"
ACCESSION_RE = re.compile(r"\d{10}-\d{2}-\d{6}")

# Bounded replay cache: key binds kind+identity+digest+raw hash+body
# hash, so any tampering with raw or body misses and replays (and
# then mismatches). A hit only proves this exact raw+body pair already
# replayed equal; the body is re-parsed from JSON on every read, which
# is far cheaper than deep-copying the parsed document and can never
# serve mutated cached state.
_CACHE_MAX = 32
_cache = OrderedDict()
_cache_lock = threading.Lock()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def fingerprint(value):
    return sha(
        json.dumps(
            value, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    )


def pointer(digest):
    return "/v1/evidence/" + digest


def require(condition):
    if not condition:
        raise HTTPException(503, "EVIDENCE_MISMATCH")


def _hostname(url):
    try:
        return (urlsplit(url).hostname or "").lower()
    except (ValueError, AttributeError):
        return ""


def _rights_check(*urls):
    """Massive display gate on parsed hostname, every read path."""
    if os.getenv("MASSIVE_DISPLAY_AUTHORIZED") == "yes":
        return
    for url in urls:
        if url and _hostname(url) == "api.massive.com":
            raise HTTPException(403, "DISPLAY_RIGHTS_REQUIRED")


def _col(columns, table_alias, name):
    """SELECT expression tolerating pre-migration legacy schemas."""
    return f"{table_alias}.{name}" if name in columns else "NULL"


def _readonly():
    try:
        return connect(readonly=True)
    except FileNotFoundError:
        return None


def verified_read(kind, key):
    db = _readonly()
    if db is None:
        raise HTTPException(
            404, {"code": "NOT_INGESTED", "dataset": kind, "identity": key}
        )
    with db:
        try:
            columns = table_columns(db, "snapshots")
            if not columns:
                row = None
            else:
                row = db.execute(
                    f"""SELECT s.source,s.fetched,s.sha256,s.body,a.raw,
                    {_col(columns, "s", "normalizer")},
                    {_col(columns, "s", "retrieved_at")},
                    {_col(columns, "s", "source_revision")}
                    FROM snapshots s LEFT JOIN archive a
                    USING(dataset,identity,sha256)
                    WHERE s.dataset=? AND s.identity=?""",
                    (kind, key),
                ).fetchone()
        except sqlite3.Error:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
    if not row:
        raise HTTPException(
            404, {"code": "NOT_INGESTED", "dataset": kind, "identity": key}
        )
    url, stamp, digest, body, raw, normalizer, retrieved_at, revision = row
    _rights_check(url)
    require(raw is not None and isinstance(body, str) and sha(raw) == digest)
    cache_key = (kind, key, digest, sha(raw), sha(body.encode()))
    with _cache_lock:
        cached = _cache.get(cache_key)
        if cached is not None:
            _cache.move_to_end(cache_key)
    if cached is not None:
        try:
            data = json.loads(
                body,
                parse_constant=lambda name: (_ for _ in ()).throw(
                    ValueError(name)
                ),
            )
        except Exception:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
    else:
        try:
            data = json.loads(
                body,
                parse_constant=lambda name: (_ for _ in ()).throw(
                    ValueError(name)
                ),
            )
            replayed = parse(kind, key, raw)
        except HTTPException:
            raise
        except Exception:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        require(replayed == data)
        with _cache_lock:
            _cache[cache_key] = True
            _cache.move_to_end(cache_key)
            while len(_cache) > _CACHE_MAX:
                _cache.popitem(last=False)
    return {
        "source": url,
        # retrieved_at is the stored retrieval time, None when unknown
        # (local file or pre-migration row); stored_at is save time.
        "retrieved_at": retrieved_at,
        "stored_at": stamp,
        "source_revision": revision,
        "source_sha256": digest,
        "data": data,
        "evidence": {
            "dataset": kind,
            "identity": key,
            "source_receipt": pointer(digest),
            "normalizer": normalizer or LEGACY_NORMALIZER,
            "full_snapshot_sha256": sha(body.encode()),
            "source_replayed": True,
            "verification": VERIFICATION,
            "rights": "private research, display rights not inferred",
        },
    }


def receipt(digest):
    db = _readonly()
    if db is None:
        raise HTTPException(404, "UNKNOWN_EVIDENCE")
    with db:
        try:
            archive_rows = []
            if table_columns(db, "archive"):
                archive_rows = db.execute(
                    "SELECT source,fetched,raw,dataset,identity FROM archive "
                    "WHERE sha256=? ORDER BY dataset,identity",
                    (digest,),
                ).fetchall()
            version = None
            if table_columns(db, "versions"):
                version = db.execute(
                    "SELECT source,seen,raw FROM versions WHERE digest=?",
                    (digest,),
                ).fetchone()
            batches = []
            batch_columns = table_columns(db, "batches")
            if batch_columns:
                verified_columns = table_columns(db, "verified_batches")
                complete = (
                    "v.complete" if "complete" in verified_columns else "NULL"
                )
                rejected = (
                    "v.rejected" if "rejected" in verified_columns else "NULL"
                )
                batches = db.execute(
                    f"""SELECT b.provider,b.kind,b.partition,b.source,b.observed,
                    {_col(batch_columns, "b", "normalizer")},
                    {_col(batch_columns, "b", "source_revision")},
                    {complete},{rejected}
                    FROM batches b LEFT JOIN verified_batches v
                    USING(provider,kind,partition)
                    WHERE b.digest=? ORDER BY b.provider,b.kind,b.partition""",
                    (digest,),
                ).fetchall()
            snapshot_meta = None
            snap_columns = table_columns(db, "snapshots")
            if archive_rows and snap_columns:
                snapshot_meta = db.execute(
                    f"""SELECT {_col(snap_columns, "snapshots", "normalizer")},
                    {_col(snap_columns, "snapshots", "retrieved_at")},
                    {_col(snap_columns, "snapshots", "source_revision")}
                    FROM snapshots WHERE dataset=? AND identity=? AND sha256=?""",
                    (archive_rows[0][3], archive_rows[0][4], digest),
                ).fetchone()
        except sqlite3.Error:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
    if not archive_rows and not version and not batches:
        raise HTTPException(404, "UNKNOWN_EVIDENCE")
    # Rights gate on every branch (archive, versions, batches).
    _rights_check(
        *[row[0] for row in archive_rows],
        version[0] if version else None,
        *[row[3] for row in batches],
    )
    identities = [
        {"dataset": row[3], "identity": row[4]} for row in archive_rows
    ] + [
        {
            "dataset": "market",
            "provider": row[0],
            "kind": row[1],
            "partition": row[2],
        }
        for row in batches
    ]
    if archive_rows:
        source, first, raw, dataset, key = archive_rows[0]
    elif version:
        source, first, raw = version
        dataset, key = "market", None
    else:
        source, first = batches[0][3], batches[0][4]
        dataset, key = "market", None
        raw = None
    if raw is not None:
        require(sha(raw) == digest)
    if version is not None:
        require(sha(version[2]) == digest)
        if raw is None:
            raw = version[2]
    require(raw is not None)
    normalizer = None
    retrieved_at = None
    revision = None
    if snapshot_meta:
        normalizer, retrieved_at, revision = snapshot_meta
    if normalizer is None and batches:
        normalizer = batches[0][5]
        revision = batches[0][6]
    result = {
        "sha256": digest,
        "source": source,
        "first_stored_at": first,
        "retrieved_at": retrieved_at,
        "source_revision": revision,
        "bytes": len(raw),
        "dataset": dataset,
        "identity": key,
        "identities": identities,
        "verified": True,
        "verification": VERIFICATION,
        "normalizer": normalizer or LEGACY_NORMALIZER,
    }
    if batches and batches[0][7] is not None:
        result["complete"] = bool(batches[0][7])
        result["rejected"] = batches[0][8] or 0
    host = _hostname(source)
    if host == "dolthub.com" or host.endswith(".dolthub.com"):
        result["pages"] = _dolt_pages(raw)
    return result


def _dolt_pages(raw):
    try:
        bundle = json.loads(raw)
    except Exception:
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    if not isinstance(bundle, dict) or not isinstance(bundle.get("pages"), list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    pages = []
    for page in bundle["pages"]:
        if (
            not isinstance(page, dict)
            or not isinstance(page.get("response"), str)
            or not isinstance(page.get("sha256"), str)
            or not isinstance(page.get("url"), str)
        ):
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        require(sha(page["response"].encode()) == page["sha256"])
        pages.append({"source": page["url"], "sha256": page["sha256"]})
    return pages


def _escape_pointer(segment):
    return str(segment).replace("~", "~0").replace("/", "~1")


def sec_facts(doc, taxonomy, tag, unit):
    try:
        root = doc["data"]
        values = root["facts"][taxonomy][tag]["units"][unit]
    except (KeyError, TypeError):
        raise HTTPException(404, "UNREPORTED_CONCEPT_OR_UNIT")
    if not isinstance(values, list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    evidence = doc.get("evidence", {})
    normalizer = evidence.get("normalizer") or LEGACY_NORMALIZER
    dataset = evidence.get("dataset", "facts")
    identity = evidence.get("identity")
    items = []
    for i, r in enumerate(values):
        if not isinstance(r, dict):
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        acc = r.get("accn")
        valid_acc = isinstance(acc, str) and bool(ACCESSION_RE.fullmatch(acc))
        path = "/facts/{}/{}/units/{}/{}".format(
            _escape_pointer(taxonomy),
            _escape_pointer(tag),
            _escape_pointer(unit),
            i,
        )
        filing = None
        if valid_acc:
            try:
                cik = int(root["cik"])
            except (KeyError, TypeError, ValueError):
                cik = None
            if cik is not None and cik > 0:
                filing = (
                    f"https://www.sec.gov/Archives/edgar/data/{cik}/"
                    f"{acc.replace('-', '')}/{acc}-index.html"
                )

        def _valid_day(value):
            if not isinstance(value, str):
                return False
            try:
                date.fromisoformat(value)
                return True
            except ValueError:
                return False

        val = r.get("val")
        traceable = bool(
            valid_acc
            and filing
            and _valid_day(r.get("filed"))
            and _valid_day(r.get("end"))
            and isinstance(val, (int, float))
            and not isinstance(val, bool)
        )
        items.append(
            {
                "fact": r,
                "unit": unit,
                "pointer": path,
                "receipt": evidence.get("source_receipt"),
                "id": fingerprint(
                    [dataset, identity, normalizer, doc["source_sha256"], path, r]
                ),
                "filing": filing,
                "traceable": traceable,
            }
        )
    return {
        "concept": tag,
        "taxonomy": taxonomy,
        "source": doc["source"],
        "retrieved_at": doc["retrieved_at"],
        "stored_at": doc.get("stored_at"),
        "data": items,
    }


def market_record(row):
    """Build one market record.

    row is (payload, source, digest, stamp, provider, partition, kind)
    optionally followed by (normalizer, complete, source_revision).
    A short row means the caller did not read stored metadata; the
    current normalizer is stamped for compatibility. An explicit None
    normalizer means a pre-migration row and stamps the legacy label.
    """
    payload, source, digest, stamp, provider, partition, kind = row[:7]
    normalizer = row[7] if len(row) > 7 else RULES
    complete = row[8] if len(row) > 8 else None
    revision = row[9] if len(row) > 9 else None
    try:
        r = json.loads(payload)
    except Exception:
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    if not isinstance(r, dict) or "symbol" not in r or "date" not in r:
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    locator = {
        "symbol": r["symbol"],
        "date": r["date"],
        "kind": kind,
        "partition": partition,
    }
    if "source_row" in r:
        locator["row"] = r["source_row"]
    if "source_page" in r:
        locator["page"] = r["source_page"]
    if "source_id" in r:
        locator["id"] = r["source_id"]
    record = {
        **r,
        "provider": provider,
        "source": source,
        "digest": digest,
        "retrieved_at": stamp,
        "stored_at": stamp,
        "source_revision": revision,
        "evidence": {
            "receipt": pointer(digest),
            "locator": locator,
            "normalizer": normalizer or LEGACY_NORMALIZER,
            "id": fingerprint(
                [
                    "market",
                    provider,
                    kind,
                    partition,
                    normalizer or LEGACY_NORMALIZER,
                    digest,
                    locator,
                    r,
                ]
            ),
            "verification": VERIFICATION,
            "rights": "research only",
            "valuation_eligible": False,
        },
    }
    if complete is not None:
        record["complete"] = bool(complete)
        record["evidence"]["complete"] = bool(complete)
    return record


def check_partitions(db, partition_keys):
    """Per-partition certification status for specific partitions.

    Returns {(provider, kind, partition): {exists, verified,
    digest_match, complete, rejected, digest}}. Never raises for a
    missing/mismatched partition; callers decide (read paths 503 on
    unverified or digest-mismatched contributing partitions, and flag
    incomplete ones). This replaces the old all-provider certified()
    coupling where one stale partition broke every query.
    """
    result = {}
    try:
        batch_columns = table_columns(db, "batches")
        verified_columns = table_columns(db, "verified_batches")
    except sqlite3.Error:
        batch_columns = verified_columns = set()
    for key in partition_keys:
        provider, kind, partition = key
        entry = {
            "exists": False,
            "verified": False,
            "digest_match": False,
            "complete": False,
            "rejected": 0,
            "digest": None,
        }
        if batch_columns:
            try:
                batch = db.execute(
                    "SELECT digest FROM batches "
                    "WHERE provider=? AND kind=? AND partition=?",
                    key,
                ).fetchone()
                if batch:
                    entry["exists"] = True
                    entry["digest"] = batch[0]
                    if verified_columns:
                        complete = (
                            "complete" if "complete" in verified_columns else "NULL"
                        )
                        rejected = (
                            "rejected" if "rejected" in verified_columns else "NULL"
                        )
                        verified = db.execute(
                            f"SELECT digest,{complete},{rejected} "
                            "FROM verified_batches "
                            "WHERE provider=? AND kind=? AND partition=?",
                            key,
                        ).fetchone()
                        if verified:
                            entry["verified"] = True
                            entry["digest_match"] = verified[0] == batch[0]
                            # Legacy rows predate the completeness flag;
                            # migration defaults them to complete.
                            entry["complete"] = (
                                True if verified[1] is None else bool(verified[1])
                            )
                            entry["rejected"] = verified[2] or 0
            except sqlite3.Error:
                raise HTTPException(503, "EVIDENCE_MISMATCH")
        result[(provider, kind, partition)] = entry
    return result


def certified(db, names):
    """Deprecated shim: checks nothing global.

    The old behaviour verified every batch of the named providers, so
    one stale partition 503'd every market query. Use
    check_partitions() for the partitions actually contributing rows.
    Kept only so stale callers do not crash; do not use in new code.
    """
    return None


def all_observations(
    symbol, kind, start, end, provider="combined", limit=None, offset=0
):
    """Return (rows, total, meta) for one symbol/kind/period.

    Pagination is applied in SQL. meta carries completeness:
    {"complete": bool, "incomplete_partitions": [...]}. Contributing
    partitions that are unverified or digest-mismatched 503; verified
    but incomplete partitions are served with the flag visible.
    """
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    if offset > 10**9:
        raise ValueError("offset too large")
    if limit is not None and (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or limit < 1
        or limit > 100000
    ):
        raise ValueError("limit must be an integer in 1..100000")
    names = ["archive", "dolt", "apple"] if provider == "combined" else [provider]
    if (provider == "massive" or provider == "combined") and os.getenv(
        "MASSIVE_DISPLAY_AUTHORIZED"
    ) == "yes":
        if "massive" not in names:
            names.append("massive")
    elif provider == "massive":
        raise HTTPException(403, "DISPLAY_RIGHTS_REQUIRED")
    meta = {"complete": True, "incomplete_partitions": []}
    db = _readonly()
    if db is None:
        return [], 0, meta
    clause = (
        " AND o.kind='prices'"
        if kind == "prices"
        else " AND o.kind IN ('splits','dividends','actions')"
    )
    where = (
        "o.symbol=? AND o.day BETWEEN ? AND ? AND o.provider IN ("
        + ",".join("?" for _ in names)
        + ")"
        + clause
    )
    params = (symbol, start, end, *names)
    with db:
        try:
            if not table_columns(db, "observations") or not table_columns(
                db, "batches"
            ):
                return [], 0, meta
            batch_columns = table_columns(db, "batches")
            verified_columns = table_columns(db, "verified_batches")
            complete_expr = (
                "v.complete" if "complete" in verified_columns else "NULL"
            )
            verified_join = (
                "LEFT JOIN verified_batches v USING(provider,kind,partition)"
                if verified_columns
                else ""
            )
            total = db.execute(
                "SELECT count(*) FROM observations o JOIN batches b "
                "USING(provider,kind,partition) WHERE " + where,
                params,
            ).fetchone()[0]
            sql = f"""SELECT o.payload,b.source,b.digest,b.observed,o.provider,
                o.partition,o.kind,
                {_col(batch_columns, "b", "normalizer")},{complete_expr},
                {_col(batch_columns, "b", "source_revision")},o.symbol,o.day
                FROM observations o JOIN batches b USING(provider,kind,partition)
                {verified_join}
                WHERE {where}
                ORDER BY o.day,o.provider,o.kind,o.payload"""
            if limit is not None:
                rows = db.execute(
                    sql + " LIMIT ? OFFSET ?", (*params, limit, offset)
                ).fetchall()
            elif offset:
                rows = db.execute(
                    sql + " LIMIT -1 OFFSET ?", (*params, offset)
                ).fetchall()
            else:
                rows = db.execute(sql, params).fetchall()
            contributing = sorted({(r[4], r[6], r[5]) for r in rows})
            status = check_partitions(db, contributing)
            for key in contributing:
                entry = status[key]
                # Missing verification (e.g. payload tamper fired the
                # invalidate trigger) or digest mismatch: do not serve.
                require(entry["exists"] and entry["verified"] and entry["digest_match"])
                if not entry["complete"]:
                    meta["complete"] = False
                    meta["incomplete_partitions"].append(
                        {
                            "provider": key[0],
                            "kind": key[1],
                            "partition": key[2],
                            "rejected": entry["rejected"],
                        }
                    )
                # Raw bytes: versions by digest, legacy batches.raw fallback.
                raw = None
                if table_columns(db, "versions"):
                    found = db.execute(
                        "SELECT raw FROM versions WHERE digest=?",
                        (entry["digest"],),
                    ).fetchone()
                    raw = found[0] if found else None
                if raw is None:
                    found = db.execute(
                        "SELECT raw FROM batches WHERE provider=? AND kind=? "
                        "AND partition=?",
                        key,
                    ).fetchone()
                    raw = found[0] if found and found[0] else None
                require(raw is not None and sha(raw) == entry["digest"])
                _verify_partition_rows(db, key, rows)
        except HTTPException:
            raise
        except sqlite3.Error:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
    _rights_check(*{row[1] for row in rows})
    records = []
    for row in rows:
        payload = row[0]
        try:
            parsed = json.loads(payload)
        except Exception:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        # Payload must be the row the index claims it is, even when
        # paginated (full checksum check needs the whole partition).
        require(
            isinstance(parsed, dict)
            and parsed.get("symbol") == row[10] == symbol
            and parsed.get("date") == row[11]
            and start <= row[11] <= end
        )
        records.append(market_record(row[:10]))
    return records, total, meta


def _verify_partition_rows(db, key, fetched_rows):
    """Count + (when the whole partition was fetched) checksum check."""
    verified = db.execute(
        "SELECT normalized,n FROM verified_batches "
        "WHERE provider=? AND kind=? AND partition=?",
        key,
    ).fetchone()
    require(verified is not None)
    stored_count = db.execute(
        "SELECT count(*) FROM observations "
        "WHERE provider=? AND kind=? AND partition=?",
        key,
    ).fetchone()[0]
    require(stored_count == verified[1])
    mine = [r for r in fetched_rows if (r[4], r[6], r[5]) == key]
    if len(mine) == stored_count:
        try:
            payloads = [json.loads(r[0]) for r in mine]
            values = sorted(
                json.dumps(p, sort_keys=True, allow_nan=False) for p in payloads
            )
        except Exception:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        require(
            hashlib.sha256(json.dumps(values).encode()).hexdigest() == verified[0]
        )
