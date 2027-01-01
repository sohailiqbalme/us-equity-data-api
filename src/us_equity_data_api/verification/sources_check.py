"""Rebuild every currently served batch from stored source bytes, without network access.

Copy-then-verify (default): the live database (DATA_DB, default
market.sqlite) is opened read-only and copied with SQLite's backup API to a
private temporary file; all verification and certification runs against the
copy. The live database is never written, locked for writing, or given new
tables/triggers by a default run.

--certify is the explicit exception, for the 0.3 upgrade path: after the
copy verifies cleanly, the same check is re-run against the live database,
which writes verified_batches rows into it. Only use --certify when you
intend to register the existing batches as verified in the live database
(back it up first with backup.py).
"""

import argparse
import contextlib
import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path
from urllib.parse import quote


def replay(provider, kind, part, raw):
    # Imports are deferred: DATA_DB must point at the verification copy
    # before ingest/provenance/market bind their module-level DB path.
    from us_equity_data_api.collectors import dolt
    from us_equity_data_api.collectors import massive as grouped
    from us_equity_data_api.collectors import issuer
    from us_equity_data_api.api.provenance import require, sha

    result = []

    def capture(p, k, t, url, original, rows, *extra):
        require((p, k, t) == (provider, kind, part))
        result.extend(rows)

    if provider == "archive":
        if kind == "manifest":
            require(bool(json.loads(raw)["symbols"]))
        elif kind == "prices":
            ticker, year = part.rsplit("-", 1)
            from us_equity_data_api.collectors.market import archive

            archive(ticker, int(year), raw, capture)
        else:
            from us_equity_data_api.collectors.market import archive

            archive(part, None, raw, capture)
    elif provider == "apple":
        issuer.apple(raw, capture)
    elif provider == "massive":
        for page in json.loads(raw):
            result.extend(grouped.parse(kind, part, page))
    elif provider == "dolt":
        doc = json.loads(raw)
        pages = iter(doc["pages"])

        def loader(sql, ref):
            item = next(pages)
            original = item["response"].encode()
            require(
                sha(original) == item["sha256"]
                and dolt.address(sql, ref) == item["url"]
            )
            return original

        table = {"prices": "ohlcv", "dividends": "dividend", "splits": "split"}[kind]
        query = json.loads(doc["pages"][0]["response"])["sql_query"]
        start, end = (
            (part, part)
            if table == "ohlcv"
            else (query.split("'")[1], query.split("'")[3])
        )
        # New bundles store the observed commit in "ref"/"commit" and the
        # queried ref ("master") in "requested_ref"; page URLs were built
        # with the queried ref, so replay must use that.
        dolt.ingest(
            table, start, end, doc.get("requested_ref", doc["ref"]), loader, capture
        )
        require(next(pages, None) is None)
    else:
        raise ValueError("unknown source")
    return result


def check():
    """Verify (and certify) the database named by DATA_DB in this process.

    Callers must set DATA_DB before importing this module's dependencies;
    main() arranges that so this runs against a copy unless --certify-live.
    """
    from us_equity_data_api.collectors.sec import connect
    from us_equity_data_api.collectors.market import certify, init
    from us_equity_data_api.api.provenance import require, sha, verified_read

    counts = Counter()
    with connect() as db:
        init(db)
        for k, t in db.execute("SELECT dataset,identity FROM snapshots"):
            verified_read(k, t)
            counts["snapshots"] += 1
        db.execute("BEGIN IMMEDIATE")
        for p, k, t, d, raw in db.execute(
            "SELECT b.provider,b.kind,b.partition,b.digest,"
            "CASE WHEN b.raw IS NOT NULL AND length(b.raw)>0 THEN b.raw "
            "ELSE v.raw END FROM batches b "
            "LEFT JOIN versions v ON v.digest=b.digest"
        ):
            require(raw is not None and sha(raw) == d)
            with contextlib.redirect_stdout(io.StringIO()):
                rows = replay(p, k, t, raw)
            observed = sorted(
                db.execute(
                    "SELECT symbol,day,payload FROM observations WHERE provider=? AND kind=? AND partition=?",
                    (p, k, t),
                )
            )
            expected = sorted(
                (r["symbol"], r["date"], json.dumps(r, sort_keys=True, allow_nan=False))
                for r in rows
            )
            require(observed == expected)
            rejected = db.execute(
                "SELECT count(*) FROM rejects WHERE provider=? AND kind=? "
                "AND partition=?",
                (p, k, t),
            ).fetchone()[0]
            certify(db, (p, k, t), d, rows, complete=not rejected, rejected=rejected)
            counts["batches"] += 1
            counts[p + "_" + k] += len(rows)
    print(json.dumps(counts, indent=2, sort_keys=True))
    return counts


def copy_database(source, destination):
    """Copy source to destination; source is opened read-only, never written."""
    source = Path(source)
    if not source.is_file():
        raise FileNotFoundError(f"database not found: {source}")
    fd = os.open(destination, os.O_EXCL | os.O_CREAT | os.O_WRONLY, 0o600)
    os.close(fd)
    uri = "file:" + quote(str(source.resolve())) + "?mode=ro"
    with sqlite3.connect(uri, uri=True) as src, sqlite3.connect(destination) as dst:
        src.backup(dst)


def main(argv=None):
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    parser = argparse.ArgumentParser(
        description="Verify stored source bytes against a copy of the database."
    )
    parser.add_argument(
        "--certify",
        action="store_true",
        help="after the copy verifies, re-run against the live database and "
        "write verified_batches into it (0.3 upgrade path; back up first)",
    )
    parser.add_argument("--certify-live", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    live_db = os.getenv("DATA_DB", "market.sqlite")
    if args.certify_live:
        # Internal second pass for --certify: DATA_DB already names the live
        # database and writing verified_batches is the explicit intent.
        check()
        return
    with tempfile.TemporaryDirectory(prefix="verify-sources-") as tmp:
        copy_path = Path(tmp) / "copy.sqlite"
        copy_database(live_db, copy_path)
        os.environ["DATA_DB"] = str(copy_path)
        print(f"verifying a copy of {live_db}; the live database is not written")
        check()
    if args.certify:
        print(f"--certify: writing verified_batches into live database {live_db}")
        env = dict(os.environ, DATA_DB=live_db)
        subprocess.run(
            [sys.executable, "-m", "us_equity_data_api.verification.sources_check", "--certify-live"],
            env=env,
            check=True,
        )


if __name__ == "__main__":
    main()
