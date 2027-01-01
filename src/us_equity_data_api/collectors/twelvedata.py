"""Optional Twelve Data daily-bars collector (own account/key only).

Academic scope: rows are stored for study/research under the
operator's own Twelve Data account and that provider's terms. No
display, redistribution, valuation or live-use rights are granted
by this API (see NOTICE); every stored row carries
display_rights="not_granted_by_this_api", valuation_eligible=false
and live_use_allowed=false, and the adjustment basis is "unknown"
because the time_series response states none.

Fetch pattern mirrors grouped.py/dolt.py: a fixed https host
(api.twelvedata.com, allowlisted in _check_url below), curl with
--proto =https, size/time caps and retry-with-backoff. The API key
comes only from TWELVE_DATA_API_KEY and travels in an Authorization
header fed to curl on stdin -- never in argv, never in the stored
source URL, never in an error message (missing/invalid key errors
name the variable only).

Rate limits (free tier): 8 requests/minute and 800 requests/day.
Requests are paced at least DEFAULT_MIN_INTERVAL_SECONDS apart
(8s, conservative against 8/minute) and one collect() run refuses
more than MAX_REQUESTS_PER_DAY symbols before fetching anything.
The daily cap is per run only -- nothing persists a cross-run
counter, so the operator must keep the day's total runs within
their plan. curl retries also consume provider quota.

Storage: market.put partition store, provider="twelvedata",
kind="prices", partition=<symbol> (one daily series per symbol,
replaced atomically per collect; use the default outputsize for
the fullest window, a narrower start/end collect shrinks the
stored window). INTEGRATION PENDING (coordinator, market.py /
provenance.py are outside this slice): market.PROVIDER_HOSTS and
market.PROVIDER_ADJUSTMENT_BASIS have no "twelvedata" entry yet and
provenance.PROVIDERS does not list it, so put() currently rejects
the provider and reads cannot pin it. collect() therefore refuses
before spending any provider quota when the real store is used and
the registration is missing; once those entries land it works
unchanged. Tests inject a fake store/fetch -- no live verification
has been performed and none is claimed.
"""

import argparse
import json
import os
import re
import subprocess
import time
from datetime import date
from urllib.parse import urlencode, urlsplit

from us_equity_data_api.collectors import market
from us_equity_data_api.collectors.market import bar, put
from us_equity_data_api.refresh import writer_lock

BASE = "https://api.twelvedata.com/time_series"
HOST = "api.twelvedata.com"
PROVIDER = "twelvedata"
KEY_ENV = "TWELVE_DATA_API_KEY"
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.$\-]{0,23}$")
# Free tier: 8 requests/minute, 800 requests/day (provider terms
# govern; a paid plan may raise the interval floor only via the
# env override below, never the daily refusal without a code change
# recording the new plan limit).
DEFAULT_MIN_INTERVAL_SECONDS = 8.0
MAX_REQUESTS_PER_DAY = 800
MAX_OUTPUTSIZE = 5000
MAX_RAW_BYTES = 32 * 1024 * 1024
ADJUSTMENT_BASIS_SOURCE = (
    "twelvedata time_series response states no adjustment basis"
)


def min_interval_seconds(env=None):
    env = os.environ if env is None else env
    raw = env.get("TWELVE_DATA_MIN_INTERVAL_SECONDS")
    if raw is None or raw == "":
        return DEFAULT_MIN_INTERVAL_SECONDS
    try:
        value = float(raw)
    except (TypeError, ValueError):
        raise ValueError(
            "TWELVE_DATA_MIN_INTERVAL_SECONDS must be a number"
        ) from None
    if not 0 <= value <= 3600:
        raise ValueError("TWELVE_DATA_MIN_INTERVAL_SECONDS must be 0..3600")
    return value


def _api_key(env=None):
    env = os.environ if env is None else env
    key = env.get(KEY_ENV)
    if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_.\-]+", key):
        # Name only: the value (if any) is never echoed.
        raise ValueError(
            f"{KEY_ENV} is missing or invalid; set it to your own "
            "Twelve Data API key"
        )
    return key


def _check_url(url):
    """Fixed-host allowlist: https api.twelvedata.com, nothing else."""
    parts = urlsplit(url)
    if (
        parts.scheme != "https"
        or (parts.hostname or "").lower() != HOST
        or parts.username
        or parts.password
        or parts.fragment
        or parts.port not in (None, 443)
        or "apikey" in parts.query.lower()
    ):
        raise ValueError("twelvedata URL host not in the fixed allowlist")
    return url


def source_url(symbol, outputsize=MAX_OUTPUTSIZE, start=None, end=None):
    """Provenance URL for one series. Carries no credential."""
    params = {
        "symbol": symbol,
        "interval": "1day",
        "outputsize": outputsize,
        "format": "JSON",
    }
    if start:
        params["start_date"] = start
    if end:
        params["end_date"] = end
    return _check_url(BASE + "?" + urlencode(params))


def fetch(url, key):
    """One paced-by-caller GET; key via stdin header, never argv."""
    _check_url(url)
    try:
        result = subprocess.run(
            [
                "curl",
                "-q",
                "-gfsS",
                "--proto",
                "=https",
                "--max-time",
                "60",
                "--max-filesize",
                str(MAX_RAW_BYTES),
                "--retry",
                "3",
                "--retry-delay",
                "8",
                "--retry-max-time",
                "120",
                "-H",
                "@-",
                "--",
                url,
            ],
            input=("Authorization: apikey " + key + "\n").encode(),
            capture_output=True,
        )
    except subprocess.SubprocessError:
        # No URL/key in the error: name the failure only.
        raise RuntimeError("twelvedata request failed") from None
    if result.returncode != 0:
        from us_equity_data_api.collectors.sec import (
            source_unavailable_from_curl,
        )

        raise source_unavailable_from_curl(
            result.stderr, "api.twelvedata.com", result.returncode
        )
    return result.stdout


def _bar(symbol, day, value, meta):
    kwargs = dict(
        exchange=meta.get("mic_code") or meta.get("exchange"),
        currency=meta.get("currency"),
    )
    try:
        row = bar(
            symbol, day, value.get("open"), value["high"], value["low"],
            value["close"], value["volume"], "unknown",
            provider=PROVIDER, **kwargs,
        )
    except ValueError as exc:
        if not str(exc).startswith("unknown provider"):
            raise
        # market.py registration pending (see module docstring):
        # build the row without the provider stamp, then state the
        # basis honestly instead of bar()'s generic source wording.
        row = bar(
            symbol, day, value.get("open"), value["high"], value["low"],
            value["close"], value["volume"], "unknown",
            provider=None, **kwargs,
        )
        row["adjustment_basis"] = "unknown"
        row["adjustment_basis_source"] = ADJUSTMENT_BASIS_SOURCE
    row.update(
        provider=PROVIDER,
        display_rights="not_granted_by_this_api",
        valuation_eligible=False,
        live_use_allowed=False,
    )
    return row


def parse(symbol, data):
    """(rows, rejected) from one time_series response.

    Rows are typed market.bar rows sorted ascending by date;
    individually invalid bars are quarantined in rejected as
    (day, reason) so the partition certifies incomplete, mirroring
    market.archive. A provider error payload, an identity mismatch
    or a structurally incomplete response raises ValueError --
    provider message text is never echoed (code only).
    """
    if not isinstance(data, dict):
        raise ValueError("incomplete twelvedata response")
    if data.get("status") == "error" or "values" not in data:
        code = data.get("code")
        suffix = f" (code {code})" if isinstance(code, int) else ""
        raise ValueError("twelvedata error response" + suffix)
    if data.get("status") not in (None, "ok"):
        raise ValueError("incomplete twelvedata response")
    meta = data.get("meta") or {}
    if not isinstance(meta, dict):
        raise ValueError("incomplete twelvedata response")
    meta_symbol = meta.get("symbol")
    if meta_symbol is not None and str(meta_symbol).upper() != symbol:
        raise ValueError("twelvedata symbol identity mismatch")
    if meta.get("interval") not in (None, "1day"):
        raise ValueError("twelvedata interval is not daily")
    values = data["values"]
    if not isinstance(values, list) or not values:
        raise ValueError("incomplete twelvedata response")
    if len(values) > MAX_OUTPUTSIZE:
        raise ValueError("too many twelvedata rows")
    rows, rejected, seen = [], [], set()
    for value in values:
        if not isinstance(value, dict):
            raise ValueError("invalid twelvedata record")
        try:
            day = date.fromisoformat(str(value.get("datetime"))[:10]).isoformat()
        except ValueError:
            raise ValueError("invalid twelvedata record date") from None
        if day in seen:
            raise ValueError("duplicate twelvedata session")
        seen.add(day)
        try:
            rows.append(_bar(symbol, day, value, meta))
        except (ArithmeticError, ValueError, KeyError, TypeError):
            rejected.append((day, "invalid or incomplete OHLCV"))
    if not rows:
        raise ValueError("no valid twelvedata rows")
    rows.sort(key=lambda row: row["date"])
    return rows, rejected


def reject_fields(rejected):
    """Exact reject fields for parse() rejected [(day, reason)].

    Source is the provider, record is the safe day locator,
    field is null (the invalid OHLCV field is not singled out);
    counts exact, list capped with truncation stated by
    sec.reject_reason_fields when applicable.
    """
    from us_equity_data_api.collectors.sec import reject_reason_fields

    return reject_reason_fields(
        [{"record": day, "reason": reason}
         for day, reason in rejected or []],
        source=PROVIDER,
    )


def collect(symbols, store=put, fetch_fn=None, sleep=time.sleep, env=None,
            outputsize=MAX_OUTPUTSIZE, start=None, end=None):
    """Collect daily bars for symbols into the market partition store.

    One request per symbol, paced by min_interval_seconds between
    requests. The caller holds refresh.writer_lock (as with
    dolt.ingest); sync() below is the locking entry point. Returns
    the list of (symbol, row_count, rejected_count) stored.
    """
    env = os.environ if env is None else env
    symbols = list(dict.fromkeys(symbols))
    for symbol in symbols:
        if not isinstance(symbol, str) or not SYMBOL_RE.fullmatch(symbol):
            raise ValueError("unsafe symbol")
    if not symbols:
        raise ValueError("no symbols")
    if len(symbols) > MAX_REQUESTS_PER_DAY:
        raise ValueError(
            f"refusing {len(symbols)} symbols: free-tier daily cap is "
            f"{MAX_REQUESTS_PER_DAY} requests/day"
        )
    if (
        isinstance(outputsize, bool)
        or not isinstance(outputsize, int)
        or not 1 <= outputsize <= MAX_OUTPUTSIZE
    ):
        raise ValueError(f"outputsize must be 1..{MAX_OUTPUTSIZE}")
    for label, bound in (("start", start), ("end", end)):
        if bound is not None:
            date.fromisoformat(str(bound))  # raises ValueError if invalid
    if start and end and str(start) > str(end):
        raise ValueError("date bounds")
    key = _api_key(env)
    if store is put and PROVIDER not in getattr(market, "PROVIDER_HOSTS", {}):
        raise RuntimeError(
            "twelvedata storage not registered yet: coordinator must add "
            "'twelvedata': ('api.twelvedata.com',) to market.PROVIDER_HOSTS "
            "(and the adjustment-basis / provenance provider entries) "
            "before collecting; refusing to spend provider quota"
        )
    fetch_fn = fetch_fn or fetch
    interval = min_interval_seconds(env)
    stored = []
    for index, symbol in enumerate(symbols):
        if index:
            sleep(interval)
        url = source_url(symbol, outputsize, start, end)
        raw = fetch_fn(url, key)
        if not isinstance(raw, (bytes, bytearray)) or len(raw) > MAX_RAW_BYTES:
            raise ValueError("twelvedata response size out of bounds")
        rows, rejected = parse(symbol, json.loads(bytes(raw)))
        store(PROVIDER, "prices", symbol, url, bytes(raw), rows, rejected)
        if rejected:
            # Exact reject records at the source (JSON dict line).
            print(json.dumps({
                "provider": PROVIDER, "kind": "prices",
                "partition": symbol, "rows": len(rows),
                "rejected": len(rejected), **reject_fields(rejected),
            }), flush=True)
        stored.append((symbol, len(rows), len(rejected)))
    return stored


def sync(symbols, **kwargs):
    """Locking entry point (collect --source twelvedata mapping)."""
    if "env" not in kwargs:
        from us_equity_data_api.collectors.sec import load_env

        load_env()  # .env on start; explicit env used as given
    with writer_lock():
        return collect(symbols, **kwargs)


def main(argv=None):
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    parser = argparse.ArgumentParser(
        description="Collect Twelve Data daily bars (own key, academic use)"
    )
    parser.add_argument("symbols", nargs="+")
    parser.add_argument("--outputsize", type=int, default=MAX_OUTPUTSIZE)
    parser.add_argument("--start")
    parser.add_argument("--end")
    args = parser.parse_args(argv)
    for symbol, count, rejected in sync(
        args.symbols, outputsize=args.outputsize,
        start=args.start, end=args.end,
    ):
        print(symbol, count, "rows,", rejected, "rejected")


if __name__ == "__main__":
    main()
