"""Read-only US daily research feed. No account, embedded tokens or arbitrary SQL."""

import argparse
import hashlib
import inspect
import json
import re
import subprocess
import time
from datetime import date
from decimal import Decimal
from urllib.parse import urlencode

from us_equity_data_api.collectors.market import action_identity, bar, positive, put
from us_equity_data_api.refresh import writer_lock

BASE = "https://www.dolthub.com/api/v1alpha1/post-no-preference/stocks/"
HEAD = "select commit_hash, date from dolt_log limit 1"
MAX_TOTAL_BYTES = 256 * 1024 * 1024
SYMBOL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.$\-/]{0,23}$")
COMMIT_RE = re.compile(r"^[0-9a-v]{32}$")


def address(sql, ref="master"):
    if not re.fullmatch("master|[0-9a-v]{32}", ref):
        raise ValueError("revision")
    return BASE + ref + "?" + urlencode({"q": sql})


def fetch(sql, ref):
    url = address(sql, ref)
    # Rate-limit respect: pace every request; curl retries transient
    # failures (including 429, honouring Retry-After) with backoff.
    time.sleep(1)
    result = subprocess.run(
        [
            "curl",
            "-qfsS",
            "--proto",
            "=https",
            "--max-time",
            "100",
            "--max-filesize",
            "5000000",
            "--retry",
            "3",
            "--retry-delay",
            "8",
            url,
        ],
        capture_output=True,
    )
    if result.returncode != 0:
        from us_equity_data_api.collectors.sec import (
            source_unavailable_from_curl,
        )

        raise source_unavailable_from_curl(
            result.stderr, "dolthub.com", result.returncode
        )
    return result.stdout


def decode(raw, sql, ref):
    # parse_float=Decimal: fractional volume/prices stay exact instead
    # of passing through a binary float. The stored bundle keeps the
    # raw response text verbatim, so its format is unchanged.
    page = json.loads(raw, parse_float=Decimal)
    if not isinstance(page, dict) or not isinstance(page.get("rows"), list):
        raise ValueError("unexpected, incomplete or failed response")
    if (
        page.get("query_execution_status") != "Success"
        or page.get("repository_owner") != "post-no-preference"
        or page.get("repository_name") != "stocks"
        or page.get("sql_query") != sql
        or page.get("commit_ref") != ref
    ):
        raise ValueError("unexpected, incomplete or failed response")
    if len(page["rows"]) > 200_000:
        raise ValueError("too many rows in page")
    return page["rows"]


def query(table, start, end):
    if table == "ohlcv":
        return f"ohlcv where date = '{end}'", "act_symbol"
    if table not in ("split", "dividend"):
        raise ValueError("table")
    return (
        f"{table} where ex_date between '{start}' and '{end}'",
        "ex_date desc,act_symbol",
    )


def _store(store, *args, **provenance):
    params = inspect.signature(store).parameters
    if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        provenance = {k: v for k, v in provenance.items() if k in params}
    store(*args, **provenance)


def ingest(table, start, end, ref, loader=fetch, store=put, commit=None):
    """Ingest one partition.

    Queries run against ``ref`` (normally ``master``); ``commit`` is the
    observed head hash verified before/after by the caller. The stored
    bundle records the commit as its ref (with ``requested_ref`` kept
    for replay) and the commit is passed as ``source_revision``.
    """
    start = date.fromisoformat(str(start))
    end = date.fromisoformat(str(end))
    if start > end or end > date.today():
        raise ValueError("date bounds")
    if commit is not None and not COMMIT_RE.fullmatch(commit):
        raise ValueError("invalid commit hash")
    if commit is None and COMMIT_RE.fullmatch(ref or ""):
        commit = ref
    clause, sort = query(table, start, end)
    pages = []
    total_bytes = 0

    def request(sql):
        nonlocal total_bytes
        raw = loader(sql, ref)
        total_bytes += len(raw)
        if total_bytes > MAX_TOTAL_BYTES:
            raise ValueError("aggregate response size cap exceeded")
        rows = decode(raw, sql, ref)
        pages.append(
            {
                "url": address(sql, ref),
                "sha256": hashlib.sha256(raw).hexdigest(),
                "response": raw.decode("utf-8"),
            }
        )
        return rows

    n = int(request("select count(*) as n from " + clause)[0]["n"])
    if n < 0 or n > 200000 or (table == "ohlcv" and not n):
        raise ValueError("missing or implausible count")
    out = []
    seen = set()
    invalid = []
    for offset in range(0, n, 1000):
        sql = (
            "select * from "
            + clause
            + " order by "
            + sort
            + " limit 1000"
            + (f" offset {offset}" if offset else "")
        )
        records = request(sql)
        if len(records) != min(1000, n - offset):
            raise ValueError("truncated page")
        for i, x in enumerate(records):
            if not isinstance(x, dict):
                raise ValueError("invalid record")
            t = x.get("act_symbol")
            raw_day = x.get("date" if table == "ohlcv" else "ex_date")
            try:
                day = date.fromisoformat(str(raw_day)).isoformat()
            except ValueError:
                raise ValueError("invalid identity or duplicate") from None
            if (
                not isinstance(t, str)
                or (t, day) in seen
                or not start <= date.fromisoformat(day) <= end
                or (table == "ohlcv" and day != str(end))
            ):
                raise ValueError("invalid identity or duplicate")
            seen.add((t, day))
            if not SYMBOL_RE.fullmatch(t):
                # Safe locator only: the invalid symbol itself is
                # never echoed; the day + field name it.
                invalid.append((day, "act_symbol", "invalid symbol"))
                continue
            try:
                if table == "ohlcv":
                    r = bar(
                        t,
                        day,
                        x.get("open"),
                        x["high"],
                        x["low"],
                        x["close"],
                        x["volume"],
                        "unverified",
                        provider="dolt",
                        exchange=x.get("exchange") or x.get("mic"),
                        currency=x.get("currency"),
                        share_class=x.get("share_class"),
                    )
                    # volume is a canonical decimal string ("0" is
                    # the only zero form).
                    r["activity"] = (
                        "zero_volume" if r["volume"] == "0"
                        else "reported_volume"
                    )
                elif table == "split":
                    r = {
                        "symbol": t,
                        "date": day,
                        "type": "split",
                        "numerator": positive(x["to_factor"]),
                        "denominator": positive(x["for_factor"]),
                        "date_basis": "ex_date",
                    }
                    r.update(action_identity(
                        t, x.get("exchange") or x.get("mic"),
                        x.get("currency"), None, x.get("share_class")))
                else:
                    r = {
                        "symbol": t,
                        "date": day,
                        "type": "dividend",
                        "amount": positive(x["amount"]),
                        "currency": x.get("currency"),
                        "currency_basis": "stated_by_source"
                        if x.get("currency") else None,
                        "currency_reason": None if x.get("currency")
                        else "not_stated_by_source",
                        "date_basis": "ex_date",
                    }
                    r.update(action_identity(
                        t, x.get("exchange") or x.get("mic"),
                        r["currency"], r["currency_basis"],
                        x.get("share_class"), is_dividend=True))
            except (ValueError, ArithmeticError, TypeError, KeyError):
                invalid.append((f"{t}:{day}", None, "invalid values"))
                continue
            r.update(
                source_page=len(pages) - 1,
                source_row=i,
                page_sha256=pages[-1]["sha256"],
            )
            out.append(r)
    if n and not out:
        raise ValueError("no valid rows")
    bundle = json.dumps(
        {
            "ref": commit or ref,
            "requested_ref": ref,
            "commit": commit,
            "pages": pages,
        },
        separators=(",", ":"),
    ).encode()
    kind = {"ohlcv": "prices", "dividend": "dividends", "split": "splits"}[table]
    partition = str(end) if table == "ohlcv" else str(start)[:7]
    if table != "ohlcv" and (start.day != 1 or str(end)[:7] != partition):
        raise ValueError("use calendar month to date")
    provenance = {"source_revision": commit} if commit else {}
    _store(store, "dolt", kind, partition, BASE + ref, bundle, out, invalid,
           **provenance)
    print("source count", n, "quarantined", len(invalid))
    # Exact reject records at the source (JSON dict line + return
    # value); counts exact, list capped with truncation stated
    # by sec.reject_reason_fields when applicable.
    from us_equity_data_api.collectors.sec import reject_reason_fields

    summary = {
        "provider": "dolt",
        "kind": kind,
        "partition": partition,
        "rows": len(out),
        "rejected": len(invalid),
        **reject_reason_fields(
            [{"record": locator, "field": field, "reason": reason}
             for locator, field, reason in invalid],
            source="dolt",
        ),
    }
    print(json.dumps(summary), flush=True)
    return summary


def main():
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    p = argparse.ArgumentParser()
    p.add_argument("session", type=date.fromisoformat, nargs="?")
    opts = p.parse_args()
    with writer_lock():
        ref = "master"
        initial = decode(fetch(HEAD, ref), HEAD, ref)[0]["commit_hash"]
        if not isinstance(initial, str) or not COMMIT_RE.fullmatch(initial):
            raise ValueError("invalid upstream commit hash")
        staged = []

        def stage(*args, **kwargs):
            staged.append((args, kwargs))

        if opts.session:
            day = opts.session
        else:
            sql = "select * from ohlcv order by date desc limit 2"
            day = date.fromisoformat(decode(fetch(sql, ref), sql, ref)[0]["date"])
        if day >= date.today():
            raise ValueError("use a completed session")
        ingest("ohlcv", day, day, ref, store=stage, commit=initial)
        for table in ["split", "dividend"]:
            ingest(
                table, day.replace(day=1), day, ref, store=stage,
                commit=initial,
            )
        if decode(fetch(HEAD, ref), HEAD, ref)[0]["commit_hash"] != initial:
            raise ValueError("upstream changed during pagination")
        for args, kwargs in staged:
            _store(put, *args, **kwargs)


if __name__ == "__main__":
    main()
