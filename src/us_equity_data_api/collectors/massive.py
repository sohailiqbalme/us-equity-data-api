"""Optional permissioned whole-session collector for Massive."""

import inspect
import json
import os
import re
import time
from datetime import date, timedelta
from decimal import Decimal
from urllib.parse import parse_qsl, urlsplit

from us_equity_data_api.collectors.market import MASS, action_identity, bar, get, positive, put
from us_equity_data_api.refresh import writer_lock

MAX_PAGES = 100
MAX_ROWS = 200_000
MAX_TOTAL_BYTES = 128 * 1024 * 1024
PAGE_LIMIT = 100  # limit=100 requested for splits/dividends
SYMBOL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.$\-]{0,23}$")
COUNT_FIELDS = ("count", "resultsCount", "total_count", "totalCount")
# Provider rate-limit pacing: default 12.2s between requests stays
# under a 5-requests/minute plan. MASSIVE_MIN_INTERVAL_SECONDS may
# raise it (or lower it only when the authorized plan allows more);
# invalid values are rejected, never silently ignored.
DEFAULT_MIN_INTERVAL_SECONDS = 12.2


def min_interval_seconds(env=None):
    env = os.environ if env is None else env
    raw = env.get("MASSIVE_MIN_INTERVAL_SECONDS")
    if raw is None or raw == "":
        return DEFAULT_MIN_INTERVAL_SECONDS
    try:
        value = float(raw)
    except (TypeError, ValueError):
        raise ValueError("MASSIVE_MIN_INTERVAL_SECONDS must be a number") from None
    if not 0 <= value <= 3600:
        raise ValueError("MASSIVE_MIN_INTERVAL_SECONDS must be 0..3600")
    return value


def _page_count(data):
    """Provider-reported total, when present and consistent."""
    found = None
    for field in COUNT_FIELDS:
        if field in data and data[field] is not None:
            value = data[field]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError("invalid provider count")
            if found is not None and found != value:
                raise ValueError("conflicting provider counts")
            found = value
    return found


def parse(kind, day, data):
    if not isinstance(data, dict):
        raise ValueError("incomplete provider response")
    if data.get("status") != "OK" or not isinstance(data.get("results"), list):
        raise ValueError("incomplete provider response")
    records = data["results"]
    if len(records) > MAX_ROWS:
        raise ValueError("too many provider records")
    count = _page_count(data)
    if kind == "prices" and (
        data.get("adjusted") is not False
        or not records
        or (count is not None and count != len(records))
    ):
        raise ValueError("missing, adjusted or incomplete session")
    if count is not None and count < len(records):
        raise ValueError("provider count below page size")
    day = date.fromisoformat(str(day)).isoformat()
    seen = set()
    rows = []
    for x in records:
        if not isinstance(x, dict):
            raise ValueError("invalid provider record")
        if kind == "prices":
            t = x.get("T")
            if not isinstance(t, str) or not SYMBOL_RE.fullmatch(t):
                raise ValueError("invalid symbol")
            if t in seen:
                raise ValueError("duplicate symbol")
            seen.add(t)
            rows.append(
                bar(t, day, x.get("o"), x["h"], x["l"], x["c"], x["v"],
                    "unadjusted", provider="massive",
                    exchange=x.get("exchange") or x.get("mic"),
                    currency=x.get("currency"),
                    share_class=x.get("share_class"))
            )
        else:
            if x.get("execution_date" if kind == "splits" else "ex_dividend_date") != day:
                raise ValueError("wrong event date")
            ticker = x.get("ticker")
            if not isinstance(ticker, str) or not SYMBOL_RE.fullmatch(ticker):
                raise ValueError("invalid symbol")
            source_id = x.get("id")
            if isinstance(source_id, bool) or not isinstance(
                source_id, (str, int)
            ) or (isinstance(source_id, str) and not 1 <= len(source_id) <= 256):
                raise ValueError("invalid source id")
            r = {"symbol": ticker, "date": day, "source_id": source_id}
            if kind == "splits":
                r.update(
                    type="split",
                    numerator=positive(x["split_to"]),
                    denominator=positive(x["split_from"]),
                )
            else:
                currency = x.get("currency")
                if not isinstance(currency, str) or not re.fullmatch(
                    r"[A-Z]{3}", currency
                ):
                    raise ValueError("missing or invalid currency")
                r.update(
                    type="dividend",
                    amount=positive(x["cash_amount"]),
                    currency=currency,
                    currency_basis="stated_by_source",
                    currency_reason=None,
                )
            r.update(action_identity(
                ticker, x.get("exchange") or x.get("mic"),
                r.get("currency"), r.get("currency_basis"),
                x.get("share_class"), is_dividend=kind == "dividends"))
            identity = (kind, str(source_id))
            if identity in seen:
                raise ValueError("duplicate event")
            seen.add(identity)
            rows.append(r)
    return rows


def _check_next_url(current, original, day):
    uri = urlsplit(current)
    base = urlsplit(original)
    if (
        uri.scheme != "https"
        or uri.netloc != "api.massive.com"
        or uri.username
        or uri.password
        or uri.fragment
        or uri.path != base.path
        or len(current) > 4096
    ):
        raise ValueError("invalid next page")
    original_params = dict(parse_qsl(base.query, keep_blank_values=True))
    seen = set()
    for name, value in parse_qsl(uri.query, keep_blank_values=True):
        if name in seen:
            raise ValueError("invalid next page query")
        seen.add(name)
        if name == "cursor":
            if not value or len(value) > 2048 or any(
                ord(c) < 32 for c in value
            ):
                raise ValueError("invalid cursor")
        elif name == "limit":
            if not value.isdigit() or not 1 <= int(value) <= 1000:
                raise ValueError("invalid page limit")
        elif name in ("execution_date", "ex_dividend_date"):
            if value != day:
                raise ValueError("next page filter changed")
        elif name in ("adjusted", "include_otc"):
            if original_params.get(name) != value:
                raise ValueError("next page filter changed")
        else:
            raise ValueError("next page query not allowed")


def _put(*args, **provenance):
    params = inspect.signature(put).parameters
    if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        provenance = {k: v for k, v in provenance.items() if k in params}
    put(*args, **provenance)


def sync(start, end):
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    token = os.environ.get("MASSIVE_API_KEY")
    if not token or os.getenv("MASSIVE_AUTHORIZED") != "yes":
        raise SystemExit("Missing permitted Massive access")
    if start > end or end >= date.today():
        raise ValueError("use completed historical days")
    with writer_lock():
        _sync(start, end, token)


def _sync(start, end, token):
    while start <= end:
        day = start.isoformat()
        start += timedelta(days=1)
        if date.fromisoformat(day).weekday() > 4:
            continue
        for kind, path in [
            (
                "prices",
                f"/v2/aggs/grouped/locale/us/market/stocks/{day}?adjusted=false&include_otc=false",
            ),
            ("splits", f"/stocks/v1/splits?execution_date={day}&limit=100"),
            ("dividends", f"/stocks/v1/dividends?ex_dividend_date={day}&limit=100"),
        ]:
            url = MASS + path
            current = url
            pages = []
            rows = []
            identities = set()
            expected_total = None
            total_bytes = 0
            last_page_size = 0
            while current:
                if len(pages) >= MAX_PAGES:
                    raise ValueError("too many provider pages")
                if current != url:
                    _check_next_url(current, url, day)
                time.sleep(min_interval_seconds())
                raw = get(current, token)
                total_bytes += len(raw)
                if total_bytes > MAX_TOTAL_BYTES:
                    raise ValueError("aggregate response size cap exceeded")
                # Massive reports fractional volume (e.g.
                # 32543793.168332): parse JSON numbers as Decimal so
                # volume/prices are exact, never binary floats. The
                # stored raw pages keep the plain parse so their
                # on-disk format is unchanged.
                data = json.loads(raw, parse_float=Decimal)
                stored_page = json.loads(raw)
                if not isinstance(data, dict):
                    raise ValueError("incomplete provider response")
                current = data.pop("next_url", None)
                if isinstance(stored_page, dict):
                    stored_page.pop("next_url", None)
                if current is not None and not isinstance(current, str):
                    raise ValueError("invalid next page")
                if (
                    kind == "prices"
                    and data.get("status") == "OK"
                    and data.get("resultsCount") == 0
                    and not data.get("results")
                    and not current
                ):
                    print(day, "no bars, closed or missing session", flush=True)
                    break
                count = _page_count(data)
                if count is not None:
                    if expected_total is not None and expected_total != count:
                        raise ValueError("provider count changed across pages")
                    expected_total = count
                page_rows = parse(kind, day, data)
                last_page_size = len(page_rows)
                for row in page_rows:
                    identity = (
                        (row["symbol"], row["date"])
                        if kind == "prices"
                        else (kind, str(row["source_id"]))
                    )
                    if identity in identities:
                        raise ValueError("duplicate record across pages")
                    identities.add(identity)
                rows.extend(page_rows)
                if len(rows) > MAX_ROWS:
                    raise ValueError("too many provider records")
                pages.append(stored_page)
            if pages:
                complete = True
                if expected_total is not None and len(rows) != expected_total:
                    if len(rows) > expected_total:
                        raise ValueError("provider count below collected rows")
                    complete = False  # provider says more exist than arrived
                elif (
                    kind in ("splits", "dividends")
                    and expected_total is None
                    and last_page_size == PAGE_LIMIT
                ):
                    # Exactly a full page and no next_url: possibly
                    # truncated, so do not certify completeness.
                    complete = False
                provenance = {} if complete else {"complete": False}
                _put(
                    "massive",
                    kind,
                    day,
                    url,
                    json.dumps(pages).encode(),
                    rows,
                    **provenance,
                )
