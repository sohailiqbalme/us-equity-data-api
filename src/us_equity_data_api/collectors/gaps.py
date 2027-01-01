"""Independent activity diagnostics for listings without a daily bar."""

import argparse
import contextlib
import csv
import inspect
import json
import re
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from fastapi import HTTPException

from us_equity_data_api.collectors.sec import connect, save
from us_equity_data_api.collectors.market import (
    MISSING_PRICE_REASON_EXPLANATIONS,
    classify_missing_price,
    get,
    identity_completeness,
    instrument_identity,
    price_freshness,
)
from us_equity_data_api.api.provenance import fingerprint, require, sha, verified_read
from us_equity_data_api.refresh import writer_lock
from us_equity_data_api.collectors.universe import audit, csv_safe

MAX_ROWS = 200_000
# Same symbology suffix alphabet as collectors.sources
# LISTING_SYMBOL_RE; first character alphanumeric so a symbol is
# never formula-leading.
SYMBOL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.$\-/+=^#%*@!:'~]{0,23}$")
HEADER = ["Date", "Symbol", "ShortVolume", "ShortExemptVolume",
          "TotalVolume", "Market"]


def volume_url(day):
    return f"https://cdn.finra.org/equity/regsho/daily/CNMSshvol{day:%Y%m%d}.txt"


def _volume(value, field):
    if not re.fullmatch(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?",
                        (value or "").strip()):
        raise ValueError(f"invalid FINRA {field}")
    number = Decimal(value.strip())
    if not number.is_finite() or number < 0 or abs(number) > Decimal(10) ** 18:
        raise ValueError(f"invalid FINRA {field}")
    return number


def parse_volume(key, raw):
    expected = date.fromisoformat(key).strftime("%Y%m%d")
    if len(raw) > 64 * 1024 * 1024:
        raise ValueError("oversize FINRA file")
    lines = raw.decode("utf-8-sig").splitlines()
    # Trailing blank lines are not data; the trailer count is
    # still required and still checked against the data rows.
    while lines and not lines[-1].strip():
        lines.pop()
    if len(lines) < 2 or not lines[-1].strip().isdigit():
        raise ValueError("FINRA trailer count mismatch")
    # Blank lines between rows carry no evidence; skip them but
    # keep each row's true one-based file line for the receipt.
    data_lines = [
        (number, line)
        for number, line in enumerate(lines[1:-1], 2)
        if line.strip()
    ]
    if int(lines[-1].strip()) != len(data_lines):
        raise ValueError("FINRA trailer count mismatch")
    if len(data_lines) > MAX_ROWS:
        raise ValueError("too many FINRA rows")
    # Header names may be padded and columns may be reordered;
    # the column set must still match exactly (no missing,
    # extra, or duplicated column).
    header = [name.strip() for name in lines[0].split("|")]
    if sorted(header) != sorted(HEADER):
        raise ValueError("FINRA header mismatch")
    reader = csv.DictReader(
        [line for _, line in data_lines],
        fieldnames=header,
        delimiter="|",
    )
    found = {}
    result = []
    for (i, _line), row in zip(data_lines, reader, strict=True):
        if row.get(None) or any(v is None for v in row.values()):
            raise ValueError("extra or missing FINRA columns")
        t = (row["Symbol"] or "").strip()
        v = _volume(row["TotalVolume"], "TotalVolume")
        short = _volume(row["ShortVolume"], "ShortVolume")
        exempt = _volume(row["ShortExemptVolume"], "ShortExemptVolume")
        market = (row["Market"] or "").strip()
        # In the consolidated CNMS file Market lists every
        # reporting facility, comma-joined ("B,Q,N"); a single
        # code is the one-facility case. An empty Market means
        # the facility was not reported: the volume evidence
        # stands, facilities stays empty, never invented.
        facilities = (
            [token.strip() for token in market.split(",")]
            if market
            else []
        )
        if (
            (row["Date"] or "").strip() != expected
            or not SYMBOL_RE.fullmatch(t)
            or any(
                not re.fullmatch(r"[A-Za-z0-9]{1,8}", token)
                for token in facilities
            )
            or len(set(facilities)) != len(facilities)
        ):
            raise ValueError("invalid FINRA row")
        identity = (short, exempt, v, market)
        if t in found:
            # Exact duplicate: same evidence twice, keep the
            # first line. A conflicting second row for one
            # symbol is ambiguous and stays rejected.
            if found[t] == identity:
                continue
            raise ValueError("invalid FINRA row")
        found[t] = identity
        result.append(
            {
                "symbol": t,
                "date": date.fromisoformat(key).isoformat(),
                # FINRA reported volume may be fractional; it is kept
                # as the exact reported decimal string (trailing zeros
                # included), like price-bar volume, which is also an
                # exact decimal string but in canonical form. Never
                # rounded.
                "volume": str(v),
                "volume_integral": v == v.to_integral_value(),
                "line": i,
                "facilities": market,
            }
        )
    return result


def aliases(directory):
    mappings = defaultdict(set)
    for t in directory:
        mappings[t].add(t)
    for t, values in directory.items():
        for alias in values:
            if alias:
                mappings[alias].add(t)
    return mappings


def match(t, other, reverse, observations):
    keys = {a for a in (t, *other) if a and a in observations}
    if len(keys) > 1 or any(len(reverse[k]) != 1 for k in keys):
        return "ambiguous", None
    if not keys:
        return "no_matching_record", None
    symbol = keys.pop()
    record = observations[symbol]
    return ("exact" if symbol == t else "directory_alias"), record


def _connect_readonly():
    if "readonly" in inspect.signature(connect).parameters:
        return connect(readonly=True)
    return connect()


def investigate(day):
    """Gap report for one session.

    audit() reads in its own transaction and verified_read() in
    another, so this cannot be one snapshot without changing their
    signatures. Instead the directory/FINRA digests are re-checked in
    a single readonly connection against the audit inputs: if a
    concurrent refresh changed them, the report fails with 409
    MIXED_VINTAGE rather than silently mixing vintages.
    """
    key = day.isoformat()
    summary, rows = audit(key, "combined", True)
    dates = {
        datetime.strptime(x[:8], "%m%d%Y").date()
        for x in summary["directory_timestamps"]
    }
    if dates != {day}:
        raise HTTPException(409, "DIRECTORY_SESSION_MISMATCH")
    volume = verified_read("finra", key)
    observations = {r["symbol"]: r for r in volume["data"]}
    mapping = {r["symbol"]: [] for r in rows}
    with _connect_readonly() as db:
        db.execute("BEGIN")
        digest = next(
            x["receipt"].rsplit("/", 1)[-1]
            for x in summary["inputs"]
            if x["dataset"] == "listings" and x["identity"] == "other"
        )
        row = db.execute(
            "SELECT raw FROM archive WHERE dataset='listings' AND identity='other' AND sha256=?",
            (digest,),
        ).fetchone()
        if not row:
            raise HTTPException(409, "MIXED_VINTAGE")
        raw = row[0]
        current = {
            (dataset, identity): digest_value
            for dataset, identity, digest_value in db.execute(
                "SELECT dataset,identity,sha256 FROM snapshots "
                "WHERE (dataset='listings' AND identity IN ('nasdaq','other')) "
                "OR (dataset='finra' AND identity=?)",
                (key,),
            )
        }
        expected_inputs = {
            (x["dataset"], x["identity"]): x["receipt"].rsplit("/", 1)[-1]
            for x in summary["inputs"]
            if x["dataset"] == "listings"
        }
        if any(
            current.get(identity) != digest_value
            for identity, digest_value in expected_inputs.items()
        ) or current.get(("finra", key)) != volume["source_sha256"]:
            raise HTTPException(409, "MIXED_VINTAGE")
    require(sha(raw) == digest)
    directory_rows = list(
        csv.DictReader(raw.decode("utf-8-sig").splitlines()[:-1],
                       delimiter="|")
    )
    if len(directory_rows) > MAX_ROWS:
        raise ValueError("too many directory rows")
    for item in directory_rows:
        if item.get("Test Issue") == "N":
            act = item.get("ACT Symbol")
            if act in mapping:
                mapping[act] = [
                    item.get("CQS Symbol") or "",
                    item.get("NASDAQ Symbol") or "",
                ]
    reverse = aliases(mapping)
    counts = Counter()
    details = []
    for row in rows:
        if row["price_on_date"]:
            continue
        ticker = row["symbol"]
        how, r = match(ticker, mapping[ticker], reverse, observations)
        observed = r is not None and Decimal(r["volume"]) > 0
        counts[how] += 1
        if observed:
            counts["positive_volume"] += 1
        detail = {
                "symbol": ticker,
                "venue": row["venue"],
                "etf": row["etf"],
                # Missing price stays null: never zero, and missing
                # alone never establishes a halt/suspension.
                "price": None,
                "price_status": row.get("price_status", "missing"),
                "missing_reason": row.get("missing_reason")
                or classify_missing_price(
                    key,
                    row.get("last_price_date", row.get("last_price")),
                    row.get("archive_symbol"),
                    summary.get("source_last_available_date"),
                ),
                "last_price_date": row.get(
                    "last_price_date", row.get("last_price")
                ),
                "source_last_available_date": summary.get(
                    "source_last_available_date"
                ),
                "source_last_available_dates": summary.get(
                    "source_last_available_dates", {}
                ),
                "match": how,
                "finra_symbol": r["symbol"] if r else None,
                "positive_volume_observed": observed,
                "finra_line": r["line"] if r else None,
                "finra_receipt": volume["evidence"]["source_receipt"],
                "directory_receipt": "/v1/evidence/" + digest
                if row["venue"] != "Q"
                else next(
                    i["receipt"]
                    for i in summary["inputs"]
                    if i["dataset"] == "listings" and i["identity"] == "nasdaq"
                ),
            }
        detail.update(instrument_identity(
            ticker, row["venue"],
            share_class=row.get("share_class"),
            share_class_source=row.get("share_class_source"),
            share_class_evidence=row.get("share_class_evidence"),
            share_class_reason=row.get("share_class_reason"),
        ))
        detail.update(identity_completeness(detail))
        details.append(detail)
    require(len(details) == summary["missing_session_prices"])
    freshness = price_freshness(
        summary.get("source_last_available_date"), key
    )
    return {
        "session": key,
        # Partition completeness from the underlying audit, so a gap
        # report over incomplete partitions never reads complete
        # just because every listing happened to be priced.
        "complete": summary.get(
            "complete", not summary.get("incomplete_partitions")
        ),
        "missing_reason": summary.get("missing_reason")
        or ("no_price_observed_for_session" if details else None),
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
        "incomplete_partitions": summary.get("incomplete_partitions", 0),
        "incomplete_partition_details": summary.get(
            "incomplete_partition_details", []
        ),
        "universe_total": summary.get("universe_total", len(rows)),
        "covered": summary.get("covered"),
        "missing": len(details),
        "explained_missing": sum(
            1 for d in details if d["missing_reason"]
        ),
        "unexplained_missing": sum(
            1 for d in details if not d["missing_reason"]
        ),
        "missing_reason_taxonomy": dict(MISSING_PRICE_REASON_EXPLANATIONS),
        "price_freshness": freshness,
        "stale": freshness["stale"],
        "unpriced": len(details),
        "counts": dict(counts),
        "missing_reason_counts": dict(sorted(Counter(
            d["missing_reason"] for d in details
        ).items())),
        "source_last_available_date": summary.get(
            "source_last_available_date"
        ),
        "source_last_available_dates": summary.get(
            "source_last_available_dates", {}
        ),
        "coverage_evidence": summary["evidence"],
        "activity_source": volume["source"],
        "activity_digest": volume["source_sha256"],
        "result_sha256": fingerprint(details),
        "scope": "FINRA reported volume only. No match cannot establish no trading. No price is inferred; a missing price is null, never zero, and never by itself a suspension.",
        "data": details,
    }


def write_gap_csv(rows, stream):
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


if __name__ == "__main__":
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    p = argparse.ArgumentParser()
    p.add_argument("session", type=date.fromisoformat)
    p.add_argument("--stored", action="store_true")
    p.add_argument("--folder", type=Path)
    args = p.parse_args()
    lock = contextlib.nullcontext() if args.stored else writer_lock()
    with lock:
        if not args.stored:
            url = volume_url(args.session)
            save("finra", args.session.isoformat(), url, get(url))
        result = investigate(args.session)
        rows = result.pop("data")
        print(json.dumps(result, indent=2))
        if args.folder:
            args.folder.mkdir(parents=True, exist_ok=True)
            (args.folder / "gap-summary.json").write_text(
                json.dumps(result, indent=2)
            )
            if rows:
                with (args.folder / "gap-evidence.csv").open(
                    "w", newline=""
                ) as stream:
                    write_gap_csv(rows, stream)
