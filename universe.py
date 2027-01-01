"""Report exact matches, with no inferred share class mappings."""

import collections
import csv
import inspect
import json
import os
import re
import sys
from datetime import date

from ingest import connect, parse
from market import classify_missing_price, instrument_identity
from provenance import fingerprint, pointer, require, sha

PROVIDERS = ("archive", "dolt", "apple", "massive", "combined")
_FORMULA_RE = re.compile(r"^[\s]*[=+\-@|%]")


def csv_safe(value):
    """Escape spreadsheet formula injection in a CSV string field."""
    if isinstance(value, str) and (
        _FORMULA_RE.match(value) or value[:1] in ("\t", "\r")
    ):
        return "'" + value
    return value


def write_csv(rows, stream):
    if not rows:
        return
    writer = csv.DictWriter(stream, fieldnames=list(rows[0]),
                            lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({
            k: csv_safe(json.dumps(v, sort_keys=True)
                        if isinstance(v, (dict, list)) else v)
            for k, v in row.items()
        })


def _connect_readonly():
    try:
        if "readonly" in inspect.signature(connect).parameters:
            return connect(readonly=True)
        return connect()
    except FileNotFoundError:
        raise LookupError("market data not ingested") from None


def _tables(db):
    return {
        r[0]
        for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }


def _completeness(db, names, tables):
    """Per-batch digest consistency + completeness summary.

    Does not rely on all-provider certification: each batch's stored
    raw bytes must hash to its recorded digest, and completeness is
    reported (incomplete_partitions) from verified_batches/rejects
    when those tables/columns exist, queried defensively for legacy
    schemas.
    """
    placeholders = ",".join("?" for _ in names)
    # Raw bytes live in versions (batches.raw is empty in current
    # schema, populated in legacy databases).
    if "versions" in tables:
        raw_expr = (
            "CASE WHEN length(b.raw) > 0 THEN b.raw ELSE v.raw END"
        )
        join = "LEFT JOIN versions v ON v.digest = b.digest"
    else:
        raw_expr = "b.raw"
        join = ""
    batches = db.execute(
        "SELECT b.provider,b.kind,b.partition,b.digest,"
        f"{raw_expr} FROM batches b {join} "
        f"WHERE b.provider IN ({placeholders}) OR b.kind='manifest'",
        names,
    ).fetchall()
    for _provider, _kind, _partition, digest, raw in batches:
        require(raw is not None and sha(raw) == digest)
    verified = {}
    complete_column = False
    if "verified_batches" in tables:
        columns = {
            r[1] for r in db.execute("PRAGMA table_info(verified_batches)")
        }
        if {"provider", "kind", "partition", "digest"} <= columns:
            complete_column = "complete" in columns
            select = "provider,kind,partition,digest" + (
                ",complete" if complete_column else ""
            )
            for row in db.execute(f"SELECT {select} FROM verified_batches"):
                verified[row[:3]] = row[3:]
    rejected = set()
    if "rejects" in tables:
        rejected = {
            tuple(r)
            for r in db.execute(
                "SELECT DISTINCT provider,kind,partition FROM rejects"
            )
        }
    incomplete = 0
    for provider, kind, partition, digest, _raw in batches:
        key = (provider, kind, partition)
        state = verified.get(key)
        if (
            state is None
            or state[0] != digest
            or (complete_column and not state[1])
            or key in rejected
        ):
            incomplete += 1
    return len(batches), incomplete


def audit(day, provider, include_sources=False):
    if provider not in PROVIDERS:
        raise ValueError(
            "provider must be one of: " + ", ".join(PROVIDERS)
        )
    if provider == "massive" and os.getenv("MASSIVE_DISPLAY_AUTHORIZED") != "yes":
        raise PermissionError("DISPLAY_RIGHTS_REQUIRED")
    day = date.fromisoformat(str(day)).isoformat()
    with _connect_readonly() as db:
        tables = _tables(db)
        if not {"snapshots", "archive", "batches", "observations"} <= tables:
            raise LookupError("market data not ingested")
        db.execute("BEGIN")

        def snapshot(kind, key):
            row = db.execute(
                "SELECT s.body,s.sha256,a.raw FROM snapshots s JOIN archive a USING(dataset,identity,sha256) WHERE s.dataset=? AND s.identity=?",
                (kind, key),
            ).fetchone()
            if not row:
                raise LookupError(kind + "/" + key)
            require(
                sha(row[2]) == row[1] and parse(kind, key, row[2]) == json.loads(row[0])
            )
            return json.loads(row[0])

        listings = snapshot("listings", "nasdaq") + snapshot("listings", "other")
        directory = collections.defaultdict(set)
        for row in snapshot("directory", "US"):
            directory[row["ticker"]].add(str(row["cik"]).zfill(10))
        facts = {
            r[0]
            for r in db.execute("SELECT identity FROM snapshots WHERE dataset='facts'")
        }
        if "versions" in tables:
            manifest = db.execute(
                "SELECT CASE WHEN length(b.raw) > 0 THEN b.raw "
                "ELSE v.raw END, b.digest FROM batches b "
                "LEFT JOIN versions v ON v.digest = b.digest "
                "WHERE b.provider='archive' AND b.kind='manifest' "
                "AND b.partition='US'"
            ).fetchone()
        else:
            manifest = db.execute(
                "SELECT raw,digest FROM batches WHERE provider='archive' "
                "AND kind='manifest' AND partition='US'"
            ).fetchone()
        symbols = set()
        if manifest:
            require(manifest[0] is not None and sha(manifest[0]) == manifest[1])
            manifest_symbols = json.loads(manifest[0]).get("symbols")
            require(isinstance(manifest_symbols, dict))
            symbols = {
                s
                for s, v in manifest_symbols.items()
                if isinstance(v, dict) and v.get("country") == "US"
            }
        names = ("dolt", "apple", "archive") if provider == "combined" else (provider,)
        partitions_checked, incomplete = _completeness(db, names, tables)
        prices = {}
        events = set()
        providers = collections.defaultdict(set)
        # Explicit stale-source evidence: newest price date stored per
        # checked provider (archive last-available date included), and
        # per symbol/provider. Missing is never zero or a suspension.
        source_last_available_dates = {}
        last_by_provider = collections.defaultdict(dict)
        for name in names:
            row = db.execute(
                "SELECT max(day) FROM observations "
                "WHERE provider=? AND kind='prices'",
                (name,),
            ).fetchone()
            source_last_available_dates[name] = row[0] if row else None
            for symbol, last in db.execute(
                "SELECT symbol,max(day) FROM observations WHERE provider=? AND kind='prices' AND day<=? GROUP BY symbol",
                (name, day),
            ):
                prices[symbol] = max(prices.get(symbol, ""), last)
                last_by_provider[symbol][name] = last
                if last == day:
                    providers[symbol].add(name)
            events.update(
                t
                for (t,) in db.execute(
                    "SELECT DISTINCT symbol FROM observations WHERE provider=? AND kind!='prices' AND day<=?",
                    (name, day),
                )
            )
        source_last_available_date = max(
            (d for d in source_last_available_dates.values() if d), default=None
        )
        sources = [
            (k, t, d)
            for k, t, d in db.execute(
                "SELECT dataset,identity,sha256 FROM snapshots WHERE dataset IN ('directory','listings','facts') ORDER BY dataset,identity"
            )
        ]
        sources += sorted(
            (p + ":" + k, t, d)
            for p, k, t, d in db.execute(
                "SELECT provider,kind,partition,digest FROM batches"
            )
            if p in names or k == "manifest"
        )
        source_hash = fingerprint(sources)
        counts = collections.Counter(r["symbol"] for r in listings)
        details = []
        for r in listings:
            s = r["symbol"]
            match = len(directory[s]) == 1 and counts[s] == 1
            in_source = (s in symbols) if provider in ("archive", "combined") else None
            detail = {
                "symbol": s,
                "venue": r["exchange_code"],
                "etf": r["etf"],
                "unique_sec_match": match,
                "facts_present": match and bool(directory[s] & facts),
                "archive_symbol": s in symbols,
                # Legacy name: this is a date, not a price value.
                "last_price": prices.get(s),
                "last_price_date": prices.get(s),
                "last_price_date_by_provider": dict(
                    sorted(last_by_provider[s].items())
                ),
                "price_on_date": prices.get(s) == day,
                "providers_on_date": sorted(providers[s]),
                "price_status": "observed"
                if prices.get(s) == day
                else ("older_only" if s in prices else "missing"),
                "missing_reason": classify_missing_price(
                    day, prices.get(s), in_source, source_last_available_date
                ),
                "source_last_available_date": source_last_available_date,
                "source_last_available_dates": dict(source_last_available_dates),
                "any_event": s in events,
            }
            detail.update(instrument_identity(s, r["exchange_code"]))
            details.append(detail)
        summary = dict(
            as_of=day,
            provider=provider,
            directory_timestamps=sorted({r["source_created"] for r in listings}),
            scope="Non-test exchange directory rows including ETFs and non-common securities. Exact ticker comparison only. A missing price is missing (see missing_reason), never zero and never by itself a suspension.",
            source_last_available_date=source_last_available_date,
            source_last_available_dates=dict(source_last_available_dates),
            stale_source=bool(
                source_last_available_date
                and source_last_available_date < day
            ),
            listings=len(details),
            distinct_symbols=len(counts),
            archive_us_entries=len(symbols),
            symbols_with_prices=sum(bool(d["last_price"]) for d in details),
            partitions_checked=partitions_checked,
            incomplete_partitions=incomplete,
            **{
                k: sum(r[k] for r in details)
                for k in (
                    "etf",
                    "unique_sec_match",
                    "facts_present",
                    "archive_symbol",
                    "price_on_date",
                    "any_event",
                )
            },
        )
        summary["missing_session_prices"] = len(details) - summary["price_on_date"]
        summary["missing_reason_counts"] = dict(
            sorted(collections.Counter(
                d["missing_reason"] for d in details if d["missing_reason"]
            ).items())
        )
        summary["all_data_verified"] = False
        summary["evidence"] = {
            "source_set_sha256": source_hash,
            "sources": len(sources),
            "rule": "exact symbol and observation date, no carry-forward, coverage-v2",
            "result_sha256": fingerprint(details),
        }
        if include_sources:
            summary["inputs"] = [
                {"dataset": k, "identity": t, "receipt": pointer(d)}
                for k, t, d in sources
            ]
        return summary, details


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: universe.py YYYY-MM-DD [provider] [csv-path]")
    try:
        result, rows = audit(
            date.fromisoformat(sys.argv[1]).isoformat(),
            sys.argv[2] if len(sys.argv) > 2 else "archive",
        )
    except (ValueError, PermissionError) as exc:
        raise SystemExit(str(exc)) from None
    print(json.dumps(result, indent=2))
    if len(sys.argv) > 3:
        with open(sys.argv[3], "w", newline="", encoding="utf-8") as f:
            write_csv(rows, f)
