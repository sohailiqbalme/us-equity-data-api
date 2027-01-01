"""Independent external HTTP checks. Reads no service modules or database files.

DATA_BASE_URL must be https or loopback http, the key comes from the
DATA_API_KEY environment variable only, and server-supplied receipt URLs are
followed only when they stay on the same origin under /v1/.
"""

import argparse
import collections
import csv
import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx

from us_equity_data_api.verification._common import (
    api_key_from_env,
    base_url_from_env,
    quote_segment,
    safe_ref_url,
)


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def run(client, session, folder):
    base = str(client.base_url).rstrip("/")

    def get(url, **params):
        # Every URL, including server-supplied receipt refs, must stay on
        # this origin under /v1/ before the authenticated client follows it.
        response = client.get(safe_ref_url(url, base), params=params)
        response.raise_for_status()
        return response.json()

    path = f"/v1/universe/{quote_segment(session)}"
    page = get(path, provider="combined", limit=1, include_sources=True)
    s = page["summary"]
    inputs = s.pop("inputs")
    listing = {}
    for offset in range(0, s["listings"], 1000):
        p = get(path, provider="combined", limit=1000, offset=offset)
        check(p["summary"] == s, "changed inventory")
        for row in p["rows"]:
            check(row["symbol"] not in listing, "duplicate symbol")
            listing[row["symbol"]] = row
    check(len(listing) == s["listings"], "pagination")
    receipts = {x["receipt"] for x in inputs}
    receipts.update(i["receipt"] for i in get("/v1/coverage")["inputs"])
    report = {"coverage": s, "checked_receipts": 0, "source_pages": {}}
    for ref in sorted(receipts):
        meta = get(ref)
        check(meta["verified"] and ref.endswith(meta["sha256"]), "receipt")
        report["checked_receipts"] += 1
        if "pages" in meta:
            report["source_pages"][ref] = meta["pages"]
    prices = set()
    for kind in ("prices", "dividends", "splits"):
        endpoint = f"/v1/session/{quote_segment(session)}/{kind}"
        first = get(endpoint, limit=1)
        observed = set()
        last = ""
        for offset in range(0, first["total"], 1000):
            batch = get(endpoint, limit=1000, offset=offset)
            check(
                batch["normalized_sha256"] == first["normalized_sha256"], "changed data"
            )
            for row in batch["data"]:
                ref = row["evidence"]["receipt"]
                check(
                    ref == first["receipt"]
                    and row["page_sha256"]
                    == report["source_pages"][ref][row["source_page"]]["sha256"],
                    "page mismatch",
                )
                symbol = row["symbol"]
                key = (symbol, row["date"])
                check(
                    key not in observed and key[1] <= session,
                    "duplicate or future record",
                )
                observed.add(key)
                last = max(last, key[1])
                if kind == "prices":
                    check(
                        key[1] == session
                        and Decimal(row["low"])
                        <= min(Decimal(row["open"]), Decimal(row["close"]))
                        <= max(Decimal(row["open"]), Decimal(row["close"]))
                        <= Decimal(row["high"])
                        and Decimal(row["volume"]) >= 0,
                        "bar",
                    )
                    prices.add(symbol)
                elif kind == "splits":
                    check(
                        Decimal(row["numerator"]) > 0
                        and Decimal(row["denominator"]) > 0,
                        "split",
                    )
                else:
                    check(Decimal(row["amount"]) > 0, "dividend")
        check(len(observed) == first["total"], "count mismatch")
        report[kind] = {
            "checked": len(observed),
            "last_date": last,
            "listed_rows": sum(t in listing for t, d in observed),
        }
    matches = {k for k, r in listing.items() if "dolt" in r["providers_on_date"]}
    check(
        matches == prices.intersection(listing),
        "observations disagree with directory audit",
    )
    gaps = [r for r in listing.values() if not r["price_on_date"]]
    check(len(gaps) == s["missing_session_prices"], "gap count")
    report["missing_by_venue"] = dict(collections.Counter(r["venue"] for r in gaps))
    report["missing_etfs"] = sum(r["etf"] for r in gaps)
    report["excluded_provider_symbols"] = sorted(prices - set(listing))
    folder.mkdir(exist_ok=True, parents=True)
    with (folder / "missing-session.csv").open("w") as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=[
                "symbol",
                "venue",
                "etf",
                "unique_sec_match",
                "price_status",
                "last_price",
            ],
            extrasaction="ignore",
        )
        writer.writeheader()
        for r in gaps:
            if r["symbol"].startswith(("=", "+", "-", "@")):
                r["symbol"] = "'" + r["symbol"]
            writer.writerow(r)
    (folder / "session-verification.json").write_text(json.dumps(report, indent=2))
    print(
        "verified",
        report["checked_receipts"],
        "receipts",
        len(listing),
        "listings",
        len(matches),
        "matches",
        len(gaps),
        "unpriced",
    )


if __name__ == "__main__":
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    p = argparse.ArgumentParser()
    p.add_argument("day", type=date.fromisoformat)
    p.add_argument("folder", type=Path)
    args = p.parse_args()
    with httpx.Client(
        base_url=base_url_from_env(),
        headers={"Authorization": "Bearer " + api_key_from_env()},
        trust_env=False,
        timeout=40,
    ) as client:
        run(client, args.day.isoformat(), args.folder)
