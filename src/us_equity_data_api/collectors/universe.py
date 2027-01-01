"""Report exact matches, with no inferred share class mappings."""

import collections
import csv
import inspect
import json
import os
import re
import sys
from datetime import date

from us_equity_data_api.collectors.sec import (
    connect,
    merge_reject_reason_counts,
    parse,
    reject_reason_fields,
)
from us_equity_data_api.collectors.market import (
    MISSING_PRICE_REASON_EXPLANATIONS,
    classify_missing_price,
    fresh_price_source_status,
    identity_completeness,
    instrument_identity,
    share_class_from_security_name,
    price_freshness,
)
from us_equity_data_api.api.provenance import (
    fingerprint,
    pointer,
    providers_included,
    require,
    sha,
)

PROVIDERS = ("archive", "dolt", "apple", "massive", "twelvedata", "combined")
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
    # Provider pinning: only the pinned providers' partitions count.
    # Another provider's manifest (archive's) must not block a
    # dolt/twelvedata universe; when archive is pinned it is already
    # in names.
    batches = db.execute(
        "SELECT b.provider,b.kind,b.partition,b.digest,"
        f"{raw_expr} FROM batches b {join} "
        f"WHERE b.provider IN ({placeholders}) "
        "ORDER BY b.provider,b.kind,b.partition",
        names,
    ).fetchall()
    for _provider, _kind, _partition, digest, raw in batches:
        require(raw is not None and sha(raw) == digest)
    verified = {}
    if "verified_batches" in tables:
        columns = {
            r[1] for r in db.execute("PRAGMA table_info(verified_batches)")
        }
        if {"provider", "kind", "partition", "digest"} <= columns:
            complete_expr = "complete" if "complete" in columns else "NULL"
            rejected_expr = "rejected" if "rejected" in columns else "NULL"
            for row in db.execute(
                "SELECT provider,kind,partition,digest,"
                f"{complete_expr},{rejected_expr} FROM verified_batches"
            ):
                verified[row[:3]] = row[3:]
    rejected_counts = {}
    reject_items = {}
    if "rejects" in tables:
        columns = {
            r[1] for r in db.execute("PRAGMA table_info(rejects)")
        }
        reason_expr = "reason" if "reason" in columns else "NULL"
        day_expr = "day" if "day" in columns else "NULL"
        # Per-row locators (day is a date, or row:<locator> for
        # snapshot quarantine) so exact reject_records carry the
        # known record, in deterministic order.
        for provider, kind, partition, day, reason in db.execute(
            f"SELECT provider,kind,partition,{day_expr},{reason_expr} "
            "FROM rejects ORDER BY provider,kind,partition,"
            f"{day_expr},{reason_expr}"
        ):
            key = (provider, kind, partition)
            rejected_counts[key] = rejected_counts.get(key, 0) + 1
            reject_items.setdefault(key, []).append(
                {"record": day, "reason": reason}
            )
    details = []
    for provider, kind, partition, digest, _raw in batches:
        key = (provider, kind, partition)
        state = verified.get(key)
        rejected = max(
            (state[2] or 0) if state else 0,
            rejected_counts.get(key, 0),
        )
        if state is None or state[0] != digest:
            reason = "partition_unverified"
        elif (state[1] is not None and not state[1]) or rejected:
            # A legacy NULL complete flag defaults to complete, the
            # same reading as provenance.check_partitions; rejected
            # rows recorded in either place make it incomplete.
            reason = "partition_incomplete"
        else:
            continue
        fields = reject_reason_fields(
            reject_items.get(key, []), rejected, source=provider
        )
        details.append(
            {
                "provider": provider,
                "kind": kind,
                "partition": partition,
                "rejected": rejected,
                **fields,
                "completeness_layers": {
                    "verification": {
                        "complete": reason != "partition_unverified",
                        "verified": state is not None,
                        "digest_match": bool(
                            state and state[0] == digest
                        ),
                    },
                    "partition": {
                        "complete": bool(
                            state
                            and (state[1] is None or state[1])
                            and not rejected
                        ),
                        "rejected": rejected,
                        **fields,
                    },
                },
                "reason": reason,
            }
        )
    return len(batches), len(details), details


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
        # Same provider set as a market read: combined is archive/
        # dolt/apple, plus massive only when display authorization
        # is asserted (providers_included).
        names = tuple(providers_included(provider))
        partitions_checked, incomplete, incomplete_details = _completeness(
            db, names, tables
        )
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
            stated_class = (
                {
                    "share_class": r["share_class"],
                    "share_class_source": "stated_by_listing_or_directory",
                    "share_class_evidence": r.get("share_class_evidence"),
                    "share_class_reason": None,
                }
                if r.get("share_class")
                else share_class_from_security_name(r.get("name"))
            )
            detail.update(instrument_identity(
                s, r["exchange_code"],
                share_class=stated_class["share_class"],
                share_class_source=stated_class["share_class_source"],
                share_class_evidence=stated_class["share_class_evidence"],
                share_class_reason=stated_class["share_class_reason"],
            ))
            detail.update(identity_completeness(detail))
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
            # Count kept for compatibility; details + complete carry
            # the same list shape the market/bundle routes report.
            incomplete_partitions=incomplete,
            incomplete_partition_details=incomplete_details,
            complete=incomplete == 0,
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
        summary["universe_total"] = len(details)
        summary["covered"] = summary["price_on_date"]
        summary["missing"] = summary["missing_session_prices"]
        # An empty/no-row session is never complete: no listings
        # at all, or listings but not one price row on the
        # session, is missing data with a stated reason -- even
        # when every stored partition is itself certified
        # complete. (A holiday/weekend session reads the same
        # way: no rows were observed, so completeness of that
        # session is not asserted.)
        if not details:
            summary["missing_reason"] = "empty_universe_no_listings"
        elif not summary["covered"]:
            summary["missing_reason"] = "empty_session_no_price_rows"
        else:
            summary["missing_reason"] = None
        summary["complete"] = (
            incomplete == 0 and summary["missing_reason"] is None
        )
        # Reject evidence aggregated over incomplete partitions;
        # exact records keep each partition's provider as source
        # and its known locator, counts sum to the rejected
        # total by construction.
        summary["rejected"] = sum(
            item["rejected"] for item in incomplete_details
        )
        reject_fields = merge_reject_reason_counts(
            incomplete_details,
            source=provider if provider != "combined" else None,
        )
        summary.update(reject_fields)
        # Two-layer completeness: partition certification and
        # session coverage are separate layers; overall complete
        # requires both (an empty session fails layer 2 even
        # when every partition passes layer 1).
        summary["completeness_layers"] = {
            "partitions": {
                "complete": incomplete == 0,
                "partitions_checked": partitions_checked,
                "incomplete_partitions": incomplete,
                "rejected": summary["rejected"],
                **reject_fields,
            },
            "session_coverage": {
                "complete": summary["missing_reason"] is None,
                "universe_total": summary["universe_total"],
                "covered": summary["covered"],
                "missing": summary["missing"],
                "missing_reason": summary["missing_reason"],
            },
        }
        summary["explained_missing"] = sum(
            1 for d in details if d["missing_reason"]
        )
        summary["unexplained_missing"] = (
            summary["missing"] - summary["explained_missing"]
        )
        summary["missing_reason_taxonomy"] = dict(
            MISSING_PRICE_REASON_EXPLANATIONS
        )
        freshness = price_freshness(source_last_available_date, day)
        summary["price_freshness"] = freshness
        summary["stale"] = freshness["stale"]
        summary["stale_threshold_days"] = freshness["stale_threshold_days"]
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



def coverage_report(day, provider="combined", env=None):
    """Coverage report explaining every missing symbol (100% framework).

    universe_total = covered + missing; every missing symbol carries a
    missing_reason from the taxonomy, so explained_missing == missing
    and unexplained_missing == 0 by construction (asserted in tests).
    Generation reads local/seeded data only and never attempts a live
    collect; missing credentials/authorization or contact email are
    recorded honestly under live_collect.
    """
    summary, details = audit(day, provider)
    missing = [
        {
            "symbol": d["symbol"],
            "venue": d["venue"],
            "exchange_mic": d["exchange_mic"],
            "currency": d["currency"],
            "share_class": d["share_class"],
            "instrument_id": d["instrument_id"],
            "incomplete_for_valuation": d["incomplete_for_valuation"],
            "price": None,
            "price_status": d["price_status"],
            "missing_reason": d["missing_reason"],
            "missing_reason_explanation": (
                MISSING_PRICE_REASON_EXPLANATIONS.get(d["missing_reason"])
            ),
            "last_price_date": d["last_price_date"],
            "source_last_available_date": d["source_last_available_date"],
        }
        for d in details if d["missing_reason"]
    ]
    status = fresh_price_source_status(env)
    return {
        "as_of": summary["as_of"],
        "provider": provider,
        "universe_total": summary["universe_total"],
        "covered": summary["covered"],
        "missing": summary["missing"],
        "explained_missing": summary["explained_missing"],
        "unexplained_missing": summary["unexplained_missing"],
        "explained_percent": (
            "100" if summary["missing"] == summary["explained_missing"]
            else None
        ),
        "missing_reason_counts": summary["missing_reason_counts"],
        "missing_reason_taxonomy": dict(MISSING_PRICE_REASON_EXPLANATIONS),
        "missing_per_symbol": missing,
        "source_last_available_date": summary["source_last_available_date"],
        "source_last_available_dates": summary["source_last_available_dates"],
        "price_freshness": summary["price_freshness"],
        "stale": summary["stale"],
        "stale_source": summary["stale_source"],
        "incomplete_partitions": summary["incomplete_partitions"],
        "incomplete_partition_details": summary[
            "incomplete_partition_details"
        ],
        "complete": summary["complete"],
        "missing_reason": summary.get("missing_reason"),
        "rejected": summary.get("rejected", 0),
        "reject_records": summary.get("reject_records", []),
        "reject_reasons": summary.get("reject_reasons", []),
        "reject_reason_counts": summary.get(
            "reject_reason_counts", {}
        ),
        "reject_reason_records": summary.get(
            "reject_reason_records", []
        ),
        **({
            "reject_records_truncated": True,
            "reject_records_total": summary["reject_records_total"],
        } if summary.get("reject_records_truncated") else {}),
        "completeness_layers": summary.get("completeness_layers"),
        "live_collect": {
            "attempted": False,
            "blocked": bool(status["live_collect_blockers"]),
            "blockers": status["live_collect_blockers"],
            "sources": status["sources"],
            "note": "report generated from local stored data; live "
                    "collection requires the listed credentials/"
                    "authorization and is not attempted here",
        },
        "scope": summary["scope"],
        "evidence": summary["evidence"],
    }


if __name__ == "__main__":
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    if len(sys.argv) < 2:
        raise SystemExit("usage: universe.py YYYY-MM-DD [provider] [csv-path]")
    try:
        result, rows = audit(
            date.fromisoformat(sys.argv[1]).isoformat(),
            sys.argv[2] if len(sys.argv) > 2 else "archive",
        )
    except (ValueError, PermissionError) as exc:
        raise SystemExit(str(exc)) from None
    if "--coverage" in sys.argv:
        print(json.dumps(coverage_report(
            date.fromisoformat(sys.argv[1]).isoformat(),
            sys.argv[2] if len(sys.argv) > 2 and not sys.argv[2].startswith("-")
            else "archive",
        ), indent=2))
        raise SystemExit(0)
    print(json.dumps(result, indent=2))
    if len(sys.argv) > 3:
        with open(sys.argv[3], "w", newline="", encoding="utf-8") as f:
            write_csv(rows, f)
