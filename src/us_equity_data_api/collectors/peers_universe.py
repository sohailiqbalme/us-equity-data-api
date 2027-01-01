"""Widen the peers candidate universe by bulk submissions ingest.

Why this exists: the SEC company directory
(``company_tickers_exchange.json``) carries no SIC code, so the
bundle's ``peers_inputs`` same-SIC candidates can only come from
companies whose submissions snapshot is already stored (the SIC
lives in the submissions document). With only a small sample
ingested, most companies have few or no same-SIC candidates -- not
because peers do not exist, but because the candidate universe is
small. This collector closes that gap generically: it plans from
the *stored* directory snapshot and ingests the submissions
document (plus its ``filings.files`` archive pages, via
``sec.fetch_submissions``) for directory CIKs that do not have one
stored yet.

Candidate universe definition (stated in every summary): directory
CIKs with a stored submissions snapshot carrying an SIC code. Only
those companies can be classified for same-SIC peer matching; a
directory company without stored submissions, or whose submissions
carry no SIC, is counted honestly and never classified by guess.

Properties:

* Deterministic: unique directory CIKs in ascending CIK order, so
  ``--offset``/``--limit`` windows and reruns are reproducible.
* Resumable / idempotent: CIKs with a stored submissions snapshot
  are skipped unless ``--refresh`` is given, so an interrupted run
  is continued by simply running the same command again; already
  stored companies are never re-fetched by default.
* Failure-isolated: one company's failure (HTTP error, invalid
  document, ...) is recorded as a ``{code, count, example}``
  failure record and never stops the remaining companies. Partial
  progress stays stored; the exit code is 1 when any company
  failed so a scheduler can tell a partial run from a clean one.
* Paced: a configurable delay between companies (default 0.15 s,
  floor 0.1 s) on top of the 0.6 s pacing ``sec.download`` already
  applies before every request, keeping the request rate well
  under SEC fair access (at most 10 requests/second). Archive
  pages for one company go through the same paced download path.
* No invented data: this module only fetches and stores official
  submissions documents through the existing ``sec`` paths
  (fixed-host allowlist, contact identification, provenance
  snapshots). It assigns no SIC, ranking, or peer relationship.

Honest limits: the full directory is on the order of ten thousand
unique CIKs. At the default pacing (0.6 s download pacing plus
0.15 s between companies, before transfer time and any archive
pages) a from-scratch full run takes hours, not minutes; use
``--limit`` to widen the universe in batches. SIC comes only from
each company's submissions document, so companies whose document
carries no SIC still cannot be classified after ingest. The
directory snapshot itself is not refreshed here -- run
``collect --source sec --directory`` first if it is missing or
stale. Academic scope only, like the rest of this package.

Fast paths (``sic_index.py``, re-exported here): when only the SIC
classification is needed, ``--bulk-zip PATH`` streams a local SEC
bulk ``submissions.zip`` into a lightweight ``sic_index`` table
(cik/symbol/sic/sic_description/name/source/retrieved_at, no full
documents stored), and ``--fast`` indexes stored submissions
locally then fetches the remaining directory CIKs with bounded
parallel workers behind one shared rate limiter (default
8 requests/second aggregate, hard cap 10, SEC fair access),
skipping CIKs already fresh in the index. ``--lookup-cik`` /
``--lookup-symbol`` print same-SIC candidates from the index
first, falling back to stored submissions. The default mode above
(full submissions + archive pages, sequential) is unchanged.
"""

import argparse
import json
import math
import os
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path

from datetime import UTC, datetime

from us_equity_data_api.collectors import sec, sic_index
from us_equity_data_api.collectors.sic_index import (
    BULK_SUBMISSIONS_URL,
    SharedRateLimiter,
    collect_sic_index,
    fetch_bulk_submissions_zip,
    find_same_sic_peers,
    index_from_stored_submissions,
    ingest_bulk_submissions_zip,
    select_sic_candidates,
    sic_index_stats,
)

CANDIDATE_UNIVERSE_DEFINITION = (
    "directory CIKs with a stored submissions snapshot carrying "
    "an SIC code (the directory carries no SIC; only stored "
    "submissions can classify a company for same-SIC peer matching)"
)

# Between-company delay. sec.download already sleeps 0.6 s before
# every request; this extra delay keeps even an injected/alternate
# fetch path under SEC fair access (<=10 requests/second).
DEFAULT_DELAY_SECONDS = 0.15
MIN_DELAY_SECONDS = 0.1
MAX_DELAY_SECONDS = 3600.0

SIC_INDEX_UNIVERSE_DEFINITION = (
    "directory CIKs with a fresh sic_index row carrying an SIC "
    "code (from the SEC bulk submissions archive, stored "
    "submissions, or a per-CIK submissions fetch; the directory "
    "itself carries no SIC)"
)

__all__ = [
    "CANDIDATE_UNIVERSE_DEFINITION",
    "SIC_INDEX_UNIVERSE_DEFINITION",
    "DEFAULT_DELAY_SECONDS",
    "MIN_DELAY_SECONDS",
    "PeersUniverseError",
    "normalize_cik",
    "build_plan",
    "collect_peers_universe",
    "load_stored_state",
    "main",
    # Fast SIC-index paths (sic_index.py, re-exported for wiring).
    "BULK_SUBMISSIONS_URL",
    "SharedRateLimiter",
    "collect_sic_index",
    "fetch_bulk_submissions_zip",
    "find_same_sic_peers",
    "index_from_stored_submissions",
    "ingest_bulk_submissions_zip",
    "select_sic_candidates",
    "sic_index_stats",
    "sic_index",
]


class PeersUniverseError(RuntimeError):
    """Stored state cannot support a peers-universe run.

    Messages name what is missing and the command that fixes it;
    they never include configuration values.
    """


def normalize_cik(value):
    """Zero-padded 10-digit CIK string, or None when not a CIK.

    Accepts a positive int or a digit string (the two shapes the
    directory rows and snapshot identities use). Booleans, floats,
    blanks, and anything with non-digit characters are rejected
    rather than coerced.
    """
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


def _has_sic(value):
    """True when a submissions ``sic`` value states a code."""
    if isinstance(value, bool) or value is None:
        return False
    if isinstance(value, int):
        return value > 0
    return isinstance(value, str) and bool(value.strip())


def _directory_rows(directory):
    """Row dicts from a stored directory snapshot body.

    The stored body is the parsed row list
    (``[{cik, name, ticker, exchange}, ...]``); the raw upstream
    ``{fields, data}`` shape is also accepted so the pure core can
    be fed either. Anything else yields no rows -- the caller
    counts them as invalid instead of guessing.
    """
    if isinstance(directory, dict):
        fields = directory.get("fields")
        data = directory.get("data")
        if not isinstance(fields, list) or not isinstance(data, list):
            return []
        rows = []
        for row in data:
            if isinstance(row, (list, tuple)) and len(row) == len(fields):
                rows.append(dict(zip(fields, row)))
            else:
                rows.append(None)
        return rows
    if isinstance(directory, (list, tuple)):
        return list(directory)
    return []


def _validate_window(limit, offset):
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    if limit is not None and (
        isinstance(limit, bool) or not isinstance(limit, int) or limit < 0
    ):
        raise ValueError("limit must be a non-negative integer or None")


def validate_delay(delay_seconds):
    """Pacing delay, enforcing the fair-access floor."""
    if (
        isinstance(delay_seconds, bool)
        or not isinstance(delay_seconds, (int, float))
        or not math.isfinite(delay_seconds)
        or delay_seconds < MIN_DELAY_SECONDS
        or delay_seconds > MAX_DELAY_SECONDS
    ):
        raise ValueError(
            f"delay_seconds must be between {MIN_DELAY_SECONDS} and "
            f"{MAX_DELAY_SECONDS} seconds (SEC fair access is at most "
            "10 requests/second)"
        )
    return float(delay_seconds)


def build_plan(directory, stored_ciks, *, refresh=False, limit=None,
               offset=0, stored_with_sic_ciks=None):
    plan, _with_sic = _build_plan(
        directory, stored_ciks, refresh=refresh, limit=limit,
        offset=offset, stored_with_sic_ciks=stored_with_sic_ciks,
    )
    return plan


def _build_plan(directory, stored_ciks, *, refresh=False, limit=None,
                offset=0, stored_with_sic_ciks=None):
    """Pure ingest plan from directory rows + stored submissions CIKs.

    ``directory`` is the stored directory snapshot body (row list
    or raw ``{fields, data}``); ``stored_ciks`` is any iterable of
    CIKs/identities with a stored submissions snapshot.
    ``stored_with_sic_ciks``, when given, is the subset known to
    carry an SIC and enables an exact candidate-universe count;
    when omitted that count is reported as None (unknown), never
    estimated. No I/O, no network.
    """
    _validate_window(limit, offset)
    rows = _directory_rows(directory)
    directory_ciks = set()
    invalid_rows = 0
    for row in rows:
        cik = normalize_cik(row.get("cik")) if isinstance(row, dict) else None
        if cik is None:
            invalid_rows += 1
        else:
            directory_ciks.add(cik)
    ordered = sorted(directory_ciks)

    stored = set()
    for value in stored_ciks or ():
        cik = normalize_cik(value)
        if cik is not None:
            stored.add(cik)
    stored_in_directory = directory_ciks & stored

    if stored_with_sic_ciks is None:
        candidate_before = None
        with_sic_in_directory = None
    else:
        with_sic = set()
        for value in stored_with_sic_ciks:
            cik = normalize_cik(value)
            if cik is not None:
                with_sic.add(cik)
        with_sic_in_directory = directory_ciks & with_sic
        candidate_before = len(with_sic_in_directory)

    eligible = ordered if refresh else [
        cik for cik in ordered if cik not in stored
    ]
    window = eligible[offset:]
    planned = window if limit is None else window[:limit]
    return {
        "candidate_universe_definition": CANDIDATE_UNIVERSE_DEFINITION,
        "directory_row_count": len(rows),
        "directory_company_count": len(ordered),
        "invalid_directory_row_count": invalid_rows,
        "duplicate_directory_row_count": (
            len(rows) - invalid_rows - len(ordered)
        ),
        "stored_submissions_count": len(stored),
        "stored_in_directory_count": len(stored_in_directory),
        "stored_outside_directory_count": len(stored - directory_ciks),
        "candidate_universe_count_before": candidate_before,
        "refresh": bool(refresh),
        "skipped_already_stored_count": (
            0 if refresh else len(stored_in_directory)
        ),
        "eligible_count": len(eligible),
        "offset": offset,
        "limit": limit,
        "planned_count": len(planned),
        "planned_ciks": planned,
        "remaining_after_plan_count": len(window) - len(planned),
    }, with_sic_in_directory


def _failure_code(exc):
    """Machine-readable failure code; never the exception message.

    Messages can echo URLs or configuration, so only a stated
    ``reason`` (e.g. ``source_unavailable_http_403`` from
    ``sec.SourceUnavailableError``) or the exception type name is
    recorded, matching how ``sec.fetch`` records job status.
    """
    reason = getattr(exc, "reason", None)
    if isinstance(reason, str) and reason.strip():
        return reason.strip()
    return type(exc).__name__


def collect_peers_universe(directory, stored_ciks, *,
                           fetch_submissions_fn=None, refresh=False,
                           limit=None, offset=0,
                           delay_seconds=DEFAULT_DELAY_SECONDS,
                           dry_run=False, sleep_fn=None,
                           stored_with_sic_ciks=None):
    """Ingest submissions for planned directory CIKs; return summary.

    ``fetch_submissions_fn(cik10)`` defaults to
    ``sec.fetch_submissions`` (download + provenance save of the
    main document and archive pages) and must return its
    ``(document, merged_table, missing_archive_names)`` tuple (a
    bare document dict is also accepted, with no missing pages).
    Tests inject a mock so no network is touched. ``sleep_fn``
    defaults to ``time.sleep`` and is called with
    ``delay_seconds`` between companies (never before the first or
    after the last, never on a dry run).
    """
    delay = validate_delay(delay_seconds)
    sleep = time.sleep if sleep_fn is None else sleep_fn
    fetch_submissions_fn = (
        sec.fetch_submissions
        if fetch_submissions_fn is None
        else fetch_submissions_fn
    )
    plan, with_sic_before = _build_plan(
        directory, stored_ciks, refresh=refresh, limit=limit,
        offset=offset, stored_with_sic_ciks=stored_with_sic_ciks,
    )
    summary = {
        **plan,
        "dry_run": bool(dry_run),
        "delay_seconds": delay,
        "attempted_count": 0,
        "stored_count": 0,
        "failed_count": 0,
        "failures": [],
        "fetched_with_sic_count": 0,
        "fetched_without_sic_count": 0,
        "incomplete_archive_count": 0,
        "missing_archive_page_count": 0,
        "candidate_universe_count_after": plan[
            "candidate_universe_count_before"
        ],
    }
    if dry_run:
        return summary

    failures = {}  # code -> {code, count, example}
    newly_classified = set()
    for index, cik in enumerate(plan["planned_ciks"]):
        if index:
            sleep(delay)
        summary["attempted_count"] += 1
        try:
            result = fetch_submissions_fn(cik)
            if isinstance(result, (tuple, list)):
                document = result[0] if result else None
                missing = result[2] if len(result) > 2 else []
            else:
                document, missing = result, []
            if not isinstance(document, dict):
                raise ValueError("submissions document is not an object")
        except Exception as exc:  # isolate: one company, one record
            summary["failed_count"] += 1
            code = _failure_code(exc)
            record = failures.setdefault(
                code, {"code": code, "count": 0, "example": cik}
            )
            record["count"] += 1
            continue
        summary["stored_count"] += 1
        if _has_sic(document.get("sic")):
            summary["fetched_with_sic_count"] += 1
            newly_classified.add(cik)
        else:
            summary["fetched_without_sic_count"] += 1
        missing = list(missing or [])
        if missing:
            # The main document (and its SIC) is stored; only older
            # filing-history pages are missing. Counted separately,
            # never as a company failure and never hidden.
            summary["incomplete_archive_count"] += 1
            summary["missing_archive_page_count"] += len(missing)
    summary["failures"] = [failures[code] for code in sorted(failures)]
    if with_sic_before is not None:
        summary["candidate_universe_count_after"] = len(
            with_sic_before | newly_classified
        )
    return summary


def load_stored_state(db_path=None):
    """(directory_rows, stored_ciks, stored_with_sic_ciks) from the DB.

    Read-only: never creates or migrates the database, so a dry
    run against a fresh checkout reports what is missing instead
    of creating state. Raises PeersUniverseError naming the fix
    when the database or the directory snapshot is absent.
    ``stored_with_sic_ciks`` is None when the SIC scan cannot be
    done (no JSON1 in this SQLite build); counts then stay unknown
    rather than estimated.
    """
    path = Path(sec.DB if db_path is None else db_path)
    if not path.is_file():
        raise PeersUniverseError(
            "database not ingested yet; run "
            "`collect --source sec --directory` first"
        )
    uri = path.resolve().as_uri() + "?mode=ro"
    try:
        with closing(sqlite3.connect(uri, uri=True)) as db:
            tables = {
                row[0]
                for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            if "snapshots" not in tables:
                raise PeersUniverseError(
                    "no stored snapshots yet; run "
                    "`collect --source sec --directory` first"
                )
            row = db.execute(
                "SELECT body FROM snapshots "
                "WHERE dataset='directory' AND identity='US'"
            ).fetchone()
            if row is None:
                raise PeersUniverseError(
                    "no stored directory snapshot; run "
                    "`collect --source sec --directory` first"
                )
            try:
                directory = json.loads(row[0])
            except (ValueError, TypeError) as exc:
                raise PeersUniverseError(
                    "stored directory snapshot is unreadable; re-run "
                    "`collect --source sec --directory`"
                ) from exc
            if not isinstance(directory, list) or not directory:
                raise PeersUniverseError(
                    "stored directory snapshot is empty; re-run "
                    "`collect --source sec --directory`"
                )
            stored = {
                cik
                for (identity,) in db.execute(
                    "SELECT identity FROM snapshots "
                    "WHERE dataset='submissions'"
                )
                if (cik := normalize_cik(identity)) is not None
            }
            try:
                with_sic = {
                    cik
                    for (identity,) in db.execute(
                        "SELECT identity FROM snapshots "
                        "WHERE dataset='submissions' "
                        "AND json_valid(body) "
                        "AND ((json_type(body, '$.sic') = 'text' "
                        "AND TRIM(json_extract(body, '$.sic')) "
                        "NOT IN ('', '0')) "
                        "OR (json_type(body, '$.sic') = 'integer' "
                        "AND json_extract(body, '$.sic') > 0))"
                    )
                    if (cik := normalize_cik(identity)) is not None
                }
            except sqlite3.Error:
                with_sic = None
    except sqlite3.Error as exc:
        raise PeersUniverseError(
            f"stored snapshots unreadable ({type(exc).__name__}); "
            "check DATA_DB"
        ) from exc
    return directory, stored, with_sic


def _non_negative_int(text):
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError("must be a non-negative integer")
    return value


def _positive_int(text):
    value = int(text)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return value


def _delay_arg(text):
    try:
        return validate_delay(float(text))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _workers_arg(text):
    try:
        return sic_index.validate_workers(int(text))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _rate_arg(text):
    try:
        return sic_index.validate_rate_per_second(float(text))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _max_age_arg(text):
    try:
        return sic_index.validate_max_age_days(float(text))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def build_parser():
    parser = argparse.ArgumentParser(
        prog="us_equity_data_api collect --source peers",
        description=(
            "Ingest SEC submissions for directory CIKs without a "
            "stored snapshot, widening the same-SIC peers candidate "
            "universe. Candidate universe: "
            + CANDIDATE_UNIVERSE_DEFINITION + "."
        ),
    )
    parser.add_argument(
        "--limit", "--max-companies", dest="limit", type=_positive_int,
        default=None, metavar="N",
        help="ingest at most N companies this run (batch the universe)",
    )
    parser.add_argument(
        "--offset", type=_non_negative_int, default=0, metavar="N",
        help="skip the first N eligible CIKs (deterministic CIK order)",
    )
    parser.add_argument(
        "--refresh", action="store_true",
        help="re-fetch even CIKs with a stored submissions snapshot "
             "(default: skip stored, so reruns resume)",
    )
    parser.add_argument(
        "--delay-seconds", type=_delay_arg,
        default=DEFAULT_DELAY_SECONDS, metavar="SECONDS",
        help="delay between companies (default %(default)s, minimum "
             f"{MIN_DELAY_SECONDS}; sec.download also paces every "
             "request by 0.6s)",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="print plan counts only; no network, no writes, and no "
             "DATA_USER_AGENT needed",
    )
    parser.add_argument(
        "--show-planned", action="store_true",
        help="include the full planned CIK list in the JSON summary "
             "(default: count plus a short preview)",
    )
    parser.add_argument(
        "--bulk-zip", metavar="PATH", default=None,
        help="ingest a local SEC bulk submissions.zip into the "
             "lightweight sic_index (no network, no "
             "DATA_USER_AGENT needed; retrieved_at is the file "
             "mtime). With --download-bulk-zip, PATH is where the "
             "archive is downloaded to first",
    )
    parser.add_argument(
        "--download-bulk-zip", action="store_true",
        help="download the bulk archive to --bulk-zip PATH via "
             "sec.download first (needs DATA_USER_AGENT; note the "
             "64 MiB cap in sec.download, which the real archive "
             "exceeds -- local-file ingest is the supported route)",
    )
    parser.add_argument(
        "--bulk-url", metavar="URL", default=BULK_SUBMISSIONS_URL,
        help="bulk archive URL for --download-bulk-zip (https on "
             "sec.gov, ending /submissions.zip; default %(default)s)",
    )
    parser.add_argument(
        "--only-directory", action="store_true",
        help="with --bulk-zip, index only CIKs in the stored "
             "directory (default: every company in the archive)",
    )
    parser.add_argument(
        "--fast", "--sic-index", dest="fast", action="store_true",
        help="fast widening: index stored submissions locally, "
             "then fetch remaining directory CIKs in parallel "
             "behind one shared rate limiter, storing only "
             "sic_index rows (default mode stores full submissions "
             "sequentially)",
    )
    parser.add_argument(
        "--workers", type=_workers_arg,
        default=sic_index.DEFAULT_WORKERS, metavar="N",
        help="parallel workers for --fast (default %(default)s, "
             f"max {sic_index.MAX_WORKERS}; aggregate rate is "
             "capped by --rate-per-second regardless)",
    )
    parser.add_argument(
        "--rate-per-second", type=_rate_arg,
        default=sic_index.DEFAULT_RATE_PER_SECOND, metavar="RATE",
        help="aggregate request-rate cap for --fast (default "
             "%(default)s, max 10 = SEC fair access)",
    )
    parser.add_argument(
        "--max-age-days", type=_max_age_arg,
        default=sic_index.DEFAULT_MAX_AGE_DAYS, metavar="DAYS",
        help="sic_index freshness window for --fast/--bulk-zip "
             "skip decisions (default %(default)s)",
    )
    parser.add_argument(
        "--skip-fresh", action="store_true",
        help="with --bulk-zip, skip CIKs already fresh in the "
             "sic_index (chunk a huge archive resumably with "
             "--limit)",
    )
    parser.add_argument(
        "--lookup-cik", metavar="CIK", default=None,
        help="print same-SIC peer candidates for this CIK "
             "(sic_index first, stored submissions fallback); "
             "read-only, no DATA_USER_AGENT needed",
    )
    parser.add_argument(
        "--lookup-symbol", metavar="SYMBOL", default=None,
        help="print same-SIC peer candidates for this ticker "
             "(read-only, no DATA_USER_AGENT needed)",
    )
    parser.add_argument(
        "--peers-limit", type=_positive_int,
        default=sic_index.DEFAULT_PEERS_LIMIT, metavar="N",
        help="max peer candidates returned by --lookup-* "
             "(default %(default)s)",
    )
    return parser


def _print_summary(summary, *, show_planned=False):
    planned = summary.pop("planned_ciks", None)
    if planned is not None:
        summary["planned_ciks_preview"] = planned[:10]
        if show_planned:
            summary["planned_ciks"] = planned
    print(json.dumps(summary, indent=2, sort_keys=True))


def main(argv=None, *, fetch_submissions_fn=None, sleep_fn=None,
         fetch_fn=None, download_fn=None, rate_limiter=None):
    """CLI entry: print the JSON summary; 0 clean, 1 partial, 2 setup.

    Modes: default full-submissions ingest (unchanged); ``--fast``
    parallel SIC-index ingest; ``--bulk-zip`` local bulk archive
    ingest (optionally ``--download-bulk-zip`` first);
    ``--lookup-cik``/``--lookup-symbol`` read-only peers lookup.
    Local-file, lookup, and dry-run modes need no
    ``DATA_USER_AGENT`` because no network runs. ``fetch_fn`` /
    ``download_fn`` / ``rate_limiter`` are test injection points.
    """
    sec.load_env()  # .env on start; real env wins
    parser = build_parser()
    args = parser.parse_args(argv)
    modes = sum([
        bool(args.fast), bool(args.bulk_zip),
        bool(args.lookup_cik or args.lookup_symbol),
    ])
    if modes > 1:
        parser.error(
            "--fast, --bulk-zip, and --lookup-* are mutually "
            "exclusive"
        )
    if args.download_bulk_zip and not args.bulk_zip:
        parser.error("--download-bulk-zip requires --bulk-zip PATH")
    if args.lookup_cik and args.lookup_symbol:
        parser.error(
            "--lookup-cik and --lookup-symbol are mutually exclusive"
        )
    needs_network = not args.dry_run and (
        args.download_bulk_zip or args.fast
        or not (args.bulk_zip or args.lookup_cik
                or args.lookup_symbol)
    )
    if needs_network:
        agent = os.environ.get("DATA_USER_AGENT", "")
        if "@" not in agent or not agent.strip():
            # Name only, never the value (same rule as cli.py/config).
            print(
                "error: DATA_USER_AGENT must be set to your project "
                "name and real contact email before SEC collection "
                "runs",
                file=sys.stderr,
            )
            return 2

    if args.lookup_cik or args.lookup_symbol:
        try:
            result = find_same_sic_peers(
                cik=args.lookup_cik, symbol=args.lookup_symbol,
                limit=args.peers_limit,
            )
        except ValueError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0

    if args.bulk_zip:
        retrieved_at = None
        download_summary = None
        if args.download_bulk_zip:
            if args.dry_run:
                _print_summary({
                    "dry_run": True,
                    "would_download": args.bulk_url,
                    "bulk_zip": args.bulk_zip,
                    "note": "no network, no writes on a dry run",
                })
                return 0
            try:
                download_summary = fetch_bulk_submissions_zip(
                    args.bulk_zip, url=args.bulk_url,
                    download_fn=download_fn,
                )
            except Exception as exc:
                print(
                    "error: bulk submissions download failed "
                    f"({_failure_code(exc)}); the archive exceeds "
                    "the sec.download 64 MiB cap -- download it "
                    "once and ingest the local file with "
                    "--bulk-zip",
                    file=sys.stderr,
                )
                return 1
            retrieved_at = download_summary["retrieved_at"]
        directory = None
        if args.only_directory:
            try:
                directory, _stored, _with_sic = load_stored_state()
            except PeersUniverseError as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 2
        if retrieved_at is None:
            # Local archive: file mtime is the honest retrieval
            # proxy, so an old zip cannot look freshly retrieved.
            try:
                mtime = Path(args.bulk_zip).stat().st_mtime
            except OSError as exc:
                print(
                    f"error: bulk zip unreadable "
                    f"({type(exc).__name__})",
                    file=sys.stderr,
                )
                return 2
            retrieved_at = datetime.fromtimestamp(
                mtime, tz=UTC).isoformat()
        try:
            summary = ingest_bulk_submissions_zip(
                args.bulk_zip, directory=directory,
                retrieved_at=retrieved_at, limit=args.limit,
                offset=args.offset,
                skip_fresh=args.skip_fresh,
                max_age_days=args.max_age_days,
                dry_run=args.dry_run,
            )
        except (ValueError, OSError) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        if download_summary is not None:
            summary["download"] = download_summary
        summary["candidate_universe_definition"] = \
            SIC_INDEX_UNIVERSE_DEFINITION
        _print_summary(summary)
        return 1 if summary["reject_count"] else 0

    try:
        directory, stored, with_sic = load_stored_state()
    except PeersUniverseError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.fast:
        limiter = rate_limiter
        if limiter is None and sleep_fn is not None:
            limiter = SharedRateLimiter(
                args.rate_per_second, sleep=sleep_fn)
        try:
            summary = collect_sic_index(
                directory,
                fetch_fn=fetch_fn or fetch_submissions_fn,
                workers=args.workers,
                rate_per_second=args.rate_per_second,
                rate_limiter=limiter,
                limit=args.limit, offset=args.offset,
                refresh=args.refresh,
                max_age_days=args.max_age_days,
                dry_run=args.dry_run,
            )
        except ValueError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        summary["candidate_universe_definition"] = \
            SIC_INDEX_UNIVERSE_DEFINITION
        _print_summary(summary, show_planned=args.show_planned)
        stored_rejects = (
            (summary.get("stored_indexing") or {}).get(
                "reject_count", 0)
        )
        return 1 if summary["failed_count"] or stored_rejects else 0

    summary = collect_peers_universe(
        directory, stored,
        fetch_submissions_fn=fetch_submissions_fn,
        refresh=args.refresh, limit=args.limit, offset=args.offset,
        delay_seconds=args.delay_seconds, dry_run=args.dry_run,
        sleep_fn=sleep_fn, stored_with_sic_ciks=with_sic,
    )
    _print_summary(summary, show_planned=args.show_planned)
    return 1 if summary["failed_count"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
