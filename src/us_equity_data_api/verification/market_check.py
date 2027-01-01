"""External HTTP audit of every matched ticker. Only uses the running API.

DATA_BASE_URL must be https or loopback http, the key comes from the
DATA_API_KEY environment variable only, symbol path segments are
URL-encoded, and any server-supplied ref would have to stay on the same
origin under /v1/ before being followed.
"""

import collections
import json
from datetime import date
from decimal import Decimal

import httpx

from us_equity_data_api.verification._common import (
    api_key_from_env,
    base_url_from_env,
    quote_segment,
    safe_ref_url,
)
from us_equity_data_api.collectors.market import (
    MISSING_PRICE_REASONS,
    validate_corporate_actions,
    validate_price_row,
)


def run(client):
    base = str(client.base_url).rstrip("/")

    def get(path, allow_missing=False, **params):
        r = client.get(safe_ref_url(path, base), params=params)
        if (
            allow_missing
            and r.status_code == 404
            and r.json()["detail"] == "NO_OBSERVATIONS"
        ):
            return None
        r.raise_for_status()
        return r.json()

    def validate(test):
        if not test:
            raise ValueError("HTTP data invariant failed")

    directory = "/v1/universe/2026-12-31"
    summary = get(directory, limit=1)["summary"]
    rows = []
    for offset in range(0, summary["listings"], 1000):
        page = get(directory, offset=offset, limit=1000)
        validate(page["summary"] == summary)
        rows += page["rows"]
    validate(len(rows) == summary["listings"])
    totals = collections.Counter()
    last = ""
    for row in rows:
        # Missing-price taxonomy, when the API surfaces it: a reason
        # exactly when there is no price on the session, never zero.
        if "missing_reason" in row:
            validate(
                row["missing_reason"] is None
                if row["price_on_date"]
                else row["missing_reason"] in MISSING_PRICE_REASONS
            )
            if row["missing_reason"]:
                totals["missing_" + row["missing_reason"]] += 1
        if not row["archive_symbol"]:
            continue
        symbol = row["symbol"]
        symbol_prices, symbol_actions = [], []
        for kind in ("prices", "actions"):
            path = f"/v1/stocks/{quote_segment(symbol)}/market/{kind}"
            offset = 0
            previous = ""
            while True:
                page = get(path, True, limit=1000, offset=offset, end="2026-12-31")
                if not page:
                    validate(offset == 0)
                    break
                validate(
                    page["data"]
                    and page["provider"] == "archive"
                    and not page["valuation_eligible"]
                )
                for r in page["data"]:
                    validate(
                        len(r["digest"]) == 64
                        and r["symbol"] == symbol
                        and r["date"] >= previous
                    )
                    date.fromisoformat(r["date"])
                    if kind == "prices":
                        validate(r["date"] != previous)
                        last = max(last, r["date"])
                        lo, hi = Decimal(r["low"]), Decimal(r["high"])
                        validate(
                            0 < lo <= Decimal(r["close"]) <= hi
                            and Decimal(str(r["volume"])) >= 0
                        )
                        if r["open"] is None:
                            validate("open" in r["missing"])
                            totals["missing_open"] += 1
                        else:
                            validate(lo <= Decimal(r["open"]) <= hi)
                        if "adjustment_basis" in r:
                            # New typed contract; legacy rows counted.
                            validate_price_row(r)
                            totals["typed_price_rows"] += 1
                        else:
                            totals["legacy_price_rows"] += 1
                        symbol_prices.append(r)
                    elif r["type"] == "split":
                        validate(
                            Decimal(r["numerator"]) > 0
                            and Decimal(r["denominator"]) > 0
                        )
                    else:
                        validate(r["type"] == "dividend" and Decimal(r["amount"]) > 0)
                        if "currency_reason" in r and r.get("currency") is None:
                            validate(bool(r["currency_reason"]))
                    if kind == "actions":
                        symbol_actions.append(r)
                    previous = r["date"]
                offset += len(page["data"])
                if offset >= page["total"]:
                    validate(offset == page["total"])
                    break
            validate(
                bool(offset)
                == bool(row["last_price"] if kind == "prices" else row["any_event"])
            )
            totals[kind] += offset
            totals["checked_paths"] += 1
        # Flagged, never auto-corrected and never a hard failure here:
        # unknown-basis archive rows legitimately cannot validate.
        for check in validate_corporate_actions(symbol_prices, symbol_actions):
            totals["corporate_action_" + check["status"]] += 1
    print(
        json.dumps(
            {"summary": summary, "validated": dict(totals), "latest_price_date": last},
            indent=2,
        )
    )


if __name__ == "__main__":
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    with httpx.Client(
        base_url=base_url_from_env(),
        headers={"Authorization": "Bearer " + api_key_from_env()},
        trust_env=False,
        timeout=30,
    ) as client:
        run(client)
