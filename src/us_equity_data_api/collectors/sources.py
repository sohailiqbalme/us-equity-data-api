"""Source-specific validation. No network calls.

Every parser enforces row/element caps and validates stored values
(symbols, URLs, dates, magnitudes) before anything is persisted, so a
malicious or malformed upstream payload cannot poison downstream use.
"""

import csv
import io
import json
import re
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit

from lxml import etree

BASE = "https://www.nasdaqtrader.com/dynamic/SymDir/"
BLS = "https://api.bls.gov/publicAPI/v2/timeseries/data/"
FEEDS = {
    (
        "notices",
        "nasdaq",
    ): "https://www.nasdaqtrader.com/rss.aspx?feed=currentheadlines&categorylist=105",
    ("listings", "nasdaq"): BASE + "nasdaqlisted.txt",
    ("listings", "other"): BASE + "otherlisted.txt",
    ("macro", "cpi"): BLS + "CUUR0000SA0",
    ("macro", "core-cpi"): BLS + "CUUR0000SA0L1E",
    ("macro", "unemployment"): BLS + "LNS14000000",
    ("news", "fed"): "https://www.federalreserve.gov/feeds/press_all.xml",
    ("funds", "US"): "https://www.sec.gov/files/company_tickers_mf.json",
}

MAX_RAW = 64 * 1024 * 1024
MAX_LISTINGS = 100_000
MAX_ROWS = 200_000  # CSV rows / JSON records / filing rows
MAX_XML_ELEMENTS = 200_000
MAX_XML_DEPTH = 100
MAX_FEED_ITEMS = 10_000
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.$-]{0,23}$")
# Exchange directories legitimately contain test/warrant symbols with a
# wider alphabet; still length-capped and never formula-leading.
# Suffix characters cover the documented symbology conventions
# (Nasdaq integrated / Cboe): + warrants, = units, ^ rights,
# # when-issued, % convertible, @ partial-paid, ! emerging,
# * called, : miscellaneous, ' class variant, ~ test, $ preferred /
# when-distributed, . class, - preferred, / FINRA suffix separator.
# The first character stays alphanumeric, so a symbol can never be
# spreadsheet-formula-leading.
LISTING_SYMBOL_RE = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9.$\-/+=^#%*@!:'~]{0,23}$"
)
CURRENCY_RE = re.compile(r"^[A-Z]{3}$")
_NUMBER_RE = re.compile(r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
MAX_ABS = Decimal(10) ** 18


def _check_raw(raw):
    if not isinstance(raw, (bytes, bytearray)) or len(raw) > MAX_RAW:
        raise ValueError("oversize payload")
    return bytes(raw)


def _text(value, field, cap=512, required=True):
    if value is None:
        if required:
            raise ValueError(f"missing {field}")
        return None
    if not isinstance(value, str):
        raise ValueError(f"invalid {field}")
    cleaned = _CONTROL_RE.sub("", value).strip()
    if required and not cleaned:
        raise ValueError(f"missing {field}")
    if len(cleaned) > cap:
        raise ValueError(f"oversize {field}")
    return cleaned or None


def _symbol(value, field="symbol"):
    value = _text(value, field, 24)
    if not SYMBOL_RE.fullmatch(value):
        raise ValueError(f"invalid {field}")
    return value


def _decimal(value, field, minimum=None):
    """Parse a finite Decimal with magnitude/exponent bounds."""
    if isinstance(value, bool) or value is None:
        raise ValueError(f"invalid {field}")
    if isinstance(value, (int, float)):
        text = repr(value)
    elif isinstance(value, str):
        text = value.strip()
    else:
        raise ValueError(f"invalid {field}")
    if not _NUMBER_RE.fullmatch(text):
        raise ValueError(f"invalid {field}")
    try:
        number = Decimal(text)
    except InvalidOperation:
        raise ValueError(f"invalid {field}") from None
    if (
        not number.is_finite()
        or abs(number) > MAX_ABS
        or (number and number.adjusted() > 18)
        or number.as_tuple().exponent < -18
        or (minimum is not None and number < minimum)
    ):
        raise ValueError(f"out-of-range {field}")
    return number


def _date(value, field="date"):
    """Canonical ISO date string."""
    text = _text(value, field, 32)
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError:
        raise ValueError(f"invalid {field}") from None


def _url(value, field="url", hosts=None, allow_loopback_http=False):
    text = _text(value, field, 2048)
    if any(c.isspace() for c in text):
        raise ValueError(f"invalid {field}")
    parts = urlsplit(text)
    host = (parts.hostname or "").lower()
    if parts.username or parts.password or not host:
        raise ValueError(f"invalid {field}")
    loopback = host in ("127.0.0.1", "localhost", "::1")
    if parts.scheme == "https":
        pass
    elif parts.scheme == "http" and allow_loopback_http and loopback:
        pass
    else:
        raise ValueError(f"invalid {field} scheme")
    if hosts is not None and not any(
        host == h or host.endswith("." + h) for h in hosts
    ):
        raise ValueError(f"invalid {field} host")
    return text


def _expected_cik(key):
    match = re.fullmatch(r"(\d{1,10})(?:-\d{10}-\d{2}-\d{6})?", str(key))
    return int(match.group(1)) if match else None


def _check_cik(found, expected, field):
    """Verify an identity element when present; absence is accepted."""
    if found is None or expected is None:
        return
    text = str(found).strip()
    if not text.isdigit() or int(text) != expected:
        raise ValueError(f"{field} CIK mismatch")


def xml(raw):
    raw = _check_raw(raw)
    root = etree.fromstring(
        raw,
        etree.XMLParser(
            resolve_entities=False,
            no_network=True,
            load_dtd=False,
            dtd_validation=False,
            recover=False,
            huge_tree=False,
        ),
    )
    count = 0
    stack = [(root, 1)]
    while stack:
        node, depth = stack.pop()
        count += 1
        if count > MAX_XML_ELEMENTS or depth > MAX_XML_DEPTH:
            raise ValueError("XML element/depth limit")
        stack.extend((child, depth + 1) for child in node)
    return root


def _json(raw):
    raw = _check_raw(raw)

    def pairs(items):
        obj = {}
        for k, v in items:
            if k in obj:
                raise ValueError("duplicate JSON key")
            obj[k] = v
        return obj

    def constant(name):
        raise ValueError("non-finite JSON number")

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)


def listings(raw):
    raw = _check_raw(raw)
    lines = raw.decode("utf-8-sig").splitlines()
    # Trailing blank lines (a re-saved snapshot easily gains one)
    # are not data; the trailer is still required after them.
    while lines and not lines[-1].strip():
        lines.pop()
    if not lines or not lines[-1].lstrip().startswith(
        "File Creation Time:"
    ):
        raise ValueError("truncated directory")
    if len(lines) > MAX_LISTINGS + 2:
        raise ValueError("too many listing rows")
    created = _text(
        lines[-1].split("|")[0].split(":", 1)[1], "source_created", 64
    )
    reader = csv.DictReader(lines[:-1], delimiter="|")
    if not reader.fieldnames:
        raise ValueError("invalid directory header")
    # Header names may be padded ("Symbol | Security Name | ...");
    # duplicates are ambiguous because DictReader would silently
    # overwrite the earlier column.
    reader.fieldnames = [name.strip() for name in reader.fieldnames]
    if (
        "Test Issue" not in reader.fieldnames
        or len(set(reader.fieldnames)) != len(reader.fieldnames)
    ):
        raise ValueError("invalid directory header")
    result = []
    for row in reader:
        if row.get(None):
            raise ValueError("extra listing columns")
        # Padded/lowercase flags are the same flag; anything that
        # is not an explicit "N" (test issue, blank, short row)
        # stays excluded.
        if (row.get("Test Issue") or "").strip().upper() != "N":
            continue
        symbol = row.get("Symbol") or row.get("ACT Symbol")
        symbol = _text(symbol, "symbol", 24)
        if not LISTING_SYMBOL_RE.fullmatch(symbol):
            raise ValueError("invalid listing symbol")
        # nasdaqlisted has no Exchange column: Nasdaq is the file's
        # own venue ("Q"). otherlisted states Exchange per row; a
        # blank there is unknown, never relabelled Nasdaq.
        if "Exchange" in reader.fieldnames:
            exchange = _text(
                row.get("Exchange"), "exchange_code", 8, required=False
            )
        else:
            exchange = "Q"
        if exchange is not None and not re.fullmatch(
            r"[A-Za-z0-9]+", exchange
        ):
            raise ValueError("invalid exchange code")
        etf = (row.get("ETF") or "").strip().upper()
        if etf not in ("Y", "N", ""):
            raise ValueError("invalid ETF flag")
        result.append(
            {
                "symbol": symbol,
                # A missing name stays null, never invented and
                # never a reason to reject the whole directory.
                "name": _text(
                    row.get("Security Name"), "name", 2048,
                    required=False,
                ),
                "exchange_code": exchange,
                "etf": etf == "Y",
                "source_created": created,
            }
        )
        if len(result) > MAX_LISTINGS:
            raise ValueError("too many listing rows")
    return result


def insider(raw, expected_cik=None):
    root = xml(raw)
    if root.tag != "ownershipDocument":
        raise ValueError("not an ownership filing")
    _check_cik(
        root.findtext("issuer/issuerCik"), expected_cik, "issuer"
    )
    issuer = root.findtext("issuer/issuerTradingSymbol")
    issuer = _symbol(issuer, "issuer") if issuer and issuer.strip() else None
    # Owners are document-level: compute once, not per transaction.
    owner_nodes = root.findall(".//rptOwnerName")
    if len(owner_nodes) > 100:
        raise ValueError("too many reporting owners")
    owners = [_text(v.text, "owner", 512) for v in owner_nodes]
    out = []
    seen = set()
    for kind in (
        "nonDerivativeTransaction",
        "derivativeTransaction",
        "nonDerivativeHolding",
        "derivativeHolding",
    ):
        for node in root.iter(kind):
            if len(out) >= MAX_ROWS:
                raise ValueError("too many insider rows")
            day = node.findtext("transactionDate/value")
            code = node.findtext("transactionCoding/transactionCode")
            direction = node.findtext(
                "transactionAmounts/transactionAcquiredDisposedCode/value"
            )
            numbers = {}
            for field, path in (
                ("shares", "transactionAmounts/transactionShares/value"),
                ("price", "transactionAmounts/transactionPricePerShare/value"),
                (
                    "remaining",
                    "postTransactionAmounts/sharesOwnedFollowingTransaction/value",
                ),
            ):
                value = node.findtext(path)
                if value is not None and value.strip():
                    _decimal(value, field, minimum=Decimal(0))
                    numbers[field] = value.strip()
                else:
                    numbers[field] = None
            if direction is not None and direction.strip() not in ("A", "D", ""):
                raise ValueError("invalid acquired/disposed code")
            row = {
                "kind": kind,
                "issuer": issuer,
                "owners": list(owners),
                "security": _text(
                    node.findtext("securityTitle/value"), "security", 512,
                    required=False,
                ),
                "date": _date(day) if day and day.strip() else None,
                "code": _text(code, "code", 8, required=False),
                "shares": numbers["shares"],
                "price": numbers["price"],
                "direction": (direction or "").strip() or None,
                "remaining": numbers["remaining"],
            }
            identity = (
                row["kind"], row["issuer"], tuple(owners), row["security"],
                row["date"], row["code"], row["shares"], row["price"],
                row["direction"], row["remaining"],
            )
            if identity in seen:
                raise ValueError("duplicate insider row")
            seen.add(identity)
            out.append(row)
    return out


# Known 13F information-table leaf fields; unknown leaves are dropped.
_HOLDING_LEAVES = {
    "nameOfIssuer", "titleOfClass", "cusip", "figi", "value",
    "sshPrnamt", "sshPrnamtType", "putCall", "investmentDiscretion",
    "otherManager", "Sole", "Shared", "None", "currency",
}
_HOLDING_CIK_LEAVES = {"managercik", "filercik", "managerCik", "filerCik"}


def positions(raw, expected_cik=None):
    root = xml(raw)
    # Identity element, when the document carries one at all.
    for element in root.iter():
        if isinstance(element.tag, str) and (
            etree.QName(element).localname in _HOLDING_CIK_LEAVES
        ):
            _check_cik(element.text, expected_cik, "manager")
    if etree.QName(root).localname == "infoTable":
        tables = [root]
    else:
        tables = root.findall("./{*}infoTable")
        if not tables:
            tables = root.findall(".//{*}infoTable")
    if len(tables) > MAX_ROWS:
        raise ValueError("too many holdings rows")
    rows = []
    seen = set()
    for node in tables:
        record = {}
        # Direct children plus one container level (shrsOrPrnAmt,
        # votingAuthority). Never re-traverse nested subtrees, so a
        # nested infoTable cannot cause quadratic blow-up.
        for child in node:
            if not isinstance(child.tag, str):
                continue
            leaves = [child] if len(child) == 0 else list(child)
            for leaf in leaves:
                if not isinstance(leaf.tag, str) or len(leaf):
                    continue
                name = etree.QName(leaf).localname
                if name in _HOLDING_LEAVES and name not in record:
                    record[name] = (
                        leaf.text.strip() if leaf.text and leaf.text.strip()
                        else None
                    )
        if not record.get("cusip") or not record.get("nameOfIssuer"):
            raise ValueError("invalid holding")
        if not re.fullmatch(r"[A-Za-z0-9]{9}", record["cusip"]):
            raise ValueError("invalid cusip")
        record["nameOfIssuer"] = _text(record["nameOfIssuer"], "name", 512)
        for field in ("titleOfClass", "figi", "investmentDiscretion",
                      "otherManager"):
            if record.get(field) is not None:
                record[field] = _text(record[field], field, 256)
        for field in ("value", "sshPrnamt", "Sole", "Shared", "None"):
            if record.get(field) is not None:
                _decimal(record[field], field, minimum=Decimal(0))
        if record.get("sshPrnamtType") not in (None, "SH", "PRN"):
            raise ValueError("invalid sshPrnamtType")
        if record.get("putCall") not in (None, "Put", "Call"):
            raise ValueError("invalid putCall")
        if record.get("currency") is not None and not CURRENCY_RE.fullmatch(
            record["currency"]
        ):
            raise ValueError("invalid currency")
        identity = tuple(sorted(record.items()))
        if identity in seen:
            raise ValueError("duplicate holding row")
        seen.add(identity)
        rows.append(record)
    return rows


def _period(value):
    if value is None or not value.strip():
        return None
    text = value.strip()
    if "T" in text or " " in text:
        try:
            return datetime.fromisoformat(
                text.replace("Z", "+00:00")
            ).isoformat()
        except ValueError:
            raise ValueError("invalid period") from None
    return _date(text, "period")


def exposure(raw, expected_cik=None):
    root = xml(raw)
    for element in root.findall(".//{*}identifier"):
        scheme = element.get("scheme") or ""
        if expected_cik is not None and (
            not scheme or "sec.gov" in scheme.lower()
        ):
            _check_cik(element.text, expected_cik, "entity")
    contexts = {}
    context_nodes = root.findall(".//{*}context")
    if len(context_nodes) > MAX_ROWS:
        raise ValueError("too many contexts")
    for c in context_nodes:
        member_nodes = c.findall(".//{*}explicitMember")
        if len(member_nodes) > 100:
            raise ValueError("too many context members")
        members = {
            _text(m.get("dimension"), "dimension", 256): _text(
                m.text, "member", 512
            )
            for m in member_nodes
        }
        if members:
            context_id = _text(c.get("id"), "context", 256)
            contexts[context_id] = {
                "dimensions": members,
                "start": _period(c.findtext(".//{*}startDate")),
                "end": _period(
                    c.findtext(".//{*}endDate") or c.findtext(".//{*}instant")
                ),
            }
    rows = []
    for e in root.findall(".//{*}nonFraction"):
        ctx = e.get("contextRef")
        if ctx not in contexts:
            continue
        if len(rows) >= MAX_ROWS:
            raise ValueError("too many exposure rows")
        displayed = _text("".join(e.itertext()), "displayed", 128,
                          required=False)
        if displayed and _NUMBER_RE.fullmatch(
            displayed.replace(",", "").replace("(", "-").replace(")", "")
        ):
            _decimal(
                displayed.replace(",", "").replace("(", "-").replace(")", ""),
                "displayed",
            )
        scale = e.get("scale")
        if scale is not None and (
            not re.fullmatch(r"[+-]?\d{1,3}", scale) or abs(int(scale)) > 18
        ):
            raise ValueError("invalid scale")
        sign = e.get("sign")
        if sign not in (None, "-", "+"):
            raise ValueError("invalid sign")
        rows.append(
            dict(
                **contexts[ctx],
                concept=_text(e.get("name"), "concept", 256),
                context=ctx,
                unit=_text(e.get("unitRef"), "unit", 256, required=False),
                displayed=displayed,
                scale=scale,
                sign=sign,
                format=_text(e.get("format"), "format", 256, required=False),
            )
        )
    return rows


def _csv_rows(raw, header):
    raw = _check_raw(raw)
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    if reader.fieldnames != header:
        raise ValueError("CSV header must match exactly: " + ",".join(header))
    rows = []
    for row in reader:
        if row.get(None) or any(v is None for v in row.values()):
            raise ValueError("extra or missing CSV columns")
        rows.append(row)
        if len(rows) > MAX_ROWS:
            raise ValueError("too many CSV rows")
    return rows


def _canonical_volume(text):
    """Exact volume as a canonical decimal string; never rounded.

    Same contract and bounds as market.canonical_volume (kept local
    so this validation module stays import-light): fractional volume
    is preserved digit for digit, integer volume reads "240" not
    "240.0"; negative, non-numeric, non-finite and absurd-magnitude
    values are rejected.
    """
    text = (text or "").strip()
    if len(text) > 64 or not _NUMBER_RE.fullmatch(text):
        raise ValueError("invalid volume")
    volume = Decimal(text)
    if (
        not volume.is_finite()
        or volume < 0
        or volume > Decimal("1000000000000000")  # market.MAX_VOLUME
        or volume.as_tuple().exponent < -30
        or (volume and abs(volume.adjusted()) > 30)
    ):
        raise ValueError("invalid volume")
    if volume == 0:
        return "0"
    canonical = format(volume, "f")
    if "." in canonical:
        canonical = canonical.rstrip("0").rstrip(".")
    return canonical


def bars(raw, key):
    _symbol(key, "key")
    rows = {}
    for row in _csv_rows(
        raw,
        ["symbol", "currency", "date", "open", "high", "low", "close",
         "volume"],
    ):
        if row["symbol"] != key or row["currency"] != "USD":
            raise ValueError("symbol/currency mismatch")
        day = date.fromisoformat(_date(row["date"]))
        if day in rows or day > date.today():
            raise ValueError("duplicate or future day")
        prices = [
            _decimal(row[k], k, minimum=Decimal(0))
            for k in ("open", "high", "low", "close")
        ]
        o, h, l, c = prices
        volume = _canonical_volume(row["volume"])
        if not all(x > 0 for x in prices) or not l <= min(o, c) <= max(o, c) <= h:
            raise ValueError("invalid OHLCV")
        rows[day] = {
            "symbol": key,
            "currency": "USD",
            "date": day.isoformat(),
            "open": row["open"].strip(),
            "high": row["high"].strip(),
            "low": row["low"].strip(),
            "close": row["close"].strip(),
            "volume": volume,
        }
    return [rows[d] for d in sorted(rows)]


def _actions(raw, key):
    _symbol(key, "key")
    out = []
    seen = set()
    horizon = date.today() + timedelta(days=2 * 366)
    for row in _csv_rows(raw, ["symbol", "ex_date", "type", "value"]):
        day = date.fromisoformat(_date(row["ex_date"], "ex_date"))
        value = _decimal(row["value"], "value", minimum=Decimal(0))
        if (
            row["symbol"] != key
            or row["type"] not in ("split", "dividend_usd")
            or value <= 0
            or day > horizon
        ):
            raise ValueError("invalid action")
        identity = (day.isoformat(), row["type"])
        if identity in seen:
            raise ValueError("duplicate action")
        seen.add(identity)
        out.append(
            {
                "symbol": key,
                "ex_date": day.isoformat(),
                "type": row["type"],
                "value": row["value"].strip(),
            }
        )
    return out


def _notices(raw):
    items = xml(raw).findall(".//item")
    if len(items) > MAX_FEED_ITEMS:
        raise ValueError("too many notices")
    rows = []
    for item in items:
        title = _text(item.findtext("title"), "title", 1024, required=False)
        if not title:
            continue
        ident = re.match(r"ECA[0-9]{4}-[0-9]+", title)
        if not ident:
            continue
        symbol = re.search(r"\(([A-Z0-9.]{1,12})\)\s*$", title)
        category = next(
            (
                k
                for k in [
                    "reverse stock split",
                    "stock split",
                    "merger",
                    "redemption",
                    "domicile",
                    "dividend",
                ]
                if k in title.lower()
            ),
            "other",
        )
        published = parsedate_to_datetime(item.findtext("pubDate"))
        if published is None:
            raise ValueError("invalid notice date")
        rows.append(
            {
                "id": ident.group(),
                "symbol": symbol.group(1) if symbol else None,
                "category": category,
                "published": published.isoformat(),
                "url": "https://www.nasdaqtrader.com/TraderNews.aspx?id="
                + ident.group(),
                "effective_date": None,
                "status": "notice_only",
            }
        )
    return rows


def _fed(raw):
    items = xml(raw).findall(".//item")
    if len(items) > MAX_FEED_ITEMS:
        raise ValueError("too many news items")
    rows = []
    for item in items:
        title = item.findtext("title")
        link = item.findtext("link")
        # Whitespace-only is missing, exactly like an absent
        # element: the item carries no evidence and is skipped
        # instead of rejecting the whole feed.
        if not (title or "").strip() or not (link or "").strip():
            continue
        link = link.strip()
        # Relative links resolve against the feed's own host;
        # the host allowlist in _url still decides, so a
        # protocol-relative foreign link stays rejected.
        if link.startswith("//"):
            link = "https:" + link
        elif link.startswith("/"):
            link = "https://www.federalreserve.gov" + link
        published = (item.findtext("pubDate") or "").strip() or None
        if published:
            try:
                parsed = parsedate_to_datetime(published)
            except (TypeError, ValueError):
                parsed = None
            if parsed is None:
                # ISO 8601 is the other date shape feeds use.
                try:
                    parsed = datetime.fromisoformat(
                        published.replace("Z", "+00:00")
                    )
                except ValueError:
                    raise ValueError("invalid news date") from None
            published = parsed.isoformat()
        rows.append(
            {
                "headline": _text(title, "headline", 4096),
                "url": _url(link, hosts={"federalreserve.gov"}),
                "published": published,
            }
        )
    return rows


def _signals(key, obj):
    _symbol(key, "key")
    if not isinstance(obj, dict) or not isinstance(obj.get("items"), list):
        raise ValueError("invalid signals payload")
    if len(obj["items"]) > MAX_ROWS:
        raise ValueError("too many signal records")
    out = {}
    for row in obj["items"]:
        if not isinstance(row, dict):
            raise ValueError("invalid signal record")
        tags = row.get("tags", [])
        entities = row.get("entities", [])
        if (
            not isinstance(tags, list)
            or len(tags) > 100
            or not all(isinstance(t, str) and len(t) <= 256 for t in tags)
            or not isinstance(entities, list)
            or len(entities) > 100
            or not all(isinstance(x, dict) for x in entities)
        ):
            raise ValueError("invalid signal tags/entities")
        if "company:" + key.lower() not in [t.lower() for t in tags] and not any(
            isinstance(x.get("ticker"), str) and x["ticker"].upper() == key
            for x in entities
        ):
            continue
        ident = row.get("id")
        if isinstance(ident, bool) or not isinstance(ident, (str, int)):
            raise ValueError("invalid signal id")
        if isinstance(ident, str):
            ident = _text(ident, "id", 256)
        published = _text(row.get("published_at"), "published_at", 64)
        try:
            datetime.fromisoformat(published.replace("Z", "+00:00"))
        except ValueError:
            _date(published, "published_at")
        record = {
            "id": ident,
            "url": _url(row.get("url"), allow_loopback_http=True),
            "headline": _text(row.get("headline"), "headline", 1024),
            "published_at": published,
            "source": _text(row.get("source"), "source", 256),
        }
        if ident in out and out[ident] != record:
            raise ValueError("conflicting duplicate signal id")
        out[ident] = record
    return list(out.values())


# Fund tickers use the listing alphabet plus underscore (some
# vendors write class/preferred separators that way); the first
# character stays alphanumeric, so a symbol is never
# spreadsheet-formula-leading.
_FUND_SYMBOL_RE = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9.$\-_/+=^#%*@!:'~]{0,23}$"
)
# Explicit "not stated" markers a source/adapter may write where a
# ticker or CIK is absent. They are missing data (null), never a
# symbol/CIK and never a reason to reject the whole file.
_FUND_MISSING_MARKERS = {"-", "--", "n/a", "null", "none"}


def _funds(obj, quarantine=None):
    """Funds rows, quarantining individually bad records.

    Schema-level problems (not an object, bad/duplicate fields,
    data not a list, oversize) still raise: no record can be
    identified, so there is no "rest" to serve. A bad *record*
    (row shape, value type, CIK, symbol) is quarantined with a
    reason code -- appended to ``quarantine`` as
    ``(row_index, reason)`` when a list is passed -- and the
    remaining records are served, flagged incomplete by the
    caller (reject_reasons / reject_reason_counts). One bad
    record never kills the whole collector where the rest is
    identifiable. If every record is quarantined the result is
    empty and the caller fails closed with the reasons stated.
    """
    if not isinstance(obj, dict):
        raise ValueError("invalid funds payload")
    raw_fields = obj.get("fields")
    data = obj.get("data")
    # Field names may be padded by a re-serialising adapter; the
    # trimmed name is the field. Duplicates (including ones that
    # differ only by case, which would make cik/symbol validation
    # ambiguous) stay rejected.
    fields = (
        [f.strip() if isinstance(f, str) else f for f in raw_fields]
        if isinstance(raw_fields, list)
        else raw_fields
    )
    if (
        not isinstance(fields, list)
        or not fields
        or len(fields) > 32
        or not all(
            isinstance(f, str)
            and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,63}", f)
            for f in fields
        )
        or len({f.lower() for f in fields}) != len(fields)
        or not isinstance(data, list)
        or len(data) > MAX_ROWS
    ):
        raise ValueError(
            "invalid funds schema (fields="
            + (
                ",".join(str(f) for f in fields)
                if isinstance(fields, list)
                else type(fields).__name__
            )
            + f", data_rows={len(data) if isinstance(data, list) else 'not-a-list'})"
        )
    # cik/symbol validation applies whatever case the header uses;
    # the header's own spelling is preserved in the stored row.
    cik_field = next((f for f in fields if f.lower() == "cik"), None)
    symbol_field = next(
        (f for f in fields if f.lower() == "symbol"), None
    )
    rows = []
    seen = set()
    for index, entry in enumerate(data):
        # Quarantine reasons name the field, never the value, so
        # a failing upstream file can be pinpointed from the
        # collector log / status surface alone.
        reason = None
        if isinstance(entry, dict):
            # A row re-serialised as an object keyed by the header:
            # unknown keys are ambiguous; a missing key is not
            # stated, i.e. null.
            keyed = {}
            for key, value in entry.items():
                name = key.strip() if isinstance(key, str) else key
                if name not in fields or name in keyed:
                    reason = "invalid_fund_row"
                    break
                keyed[name] = value
            record = {f: keyed.get(f) for f in fields}
        elif isinstance(entry, list) and len(entry) == len(fields):
            record = dict(zip(fields, entry, strict=True))
        else:
            record, reason = None, "invalid_fund_row"
        if reason is None:
            for name, value in record.items():
                if isinstance(value, str):
                    try:
                        record[name] = _text(
                            value, name, 2048, required=False
                        )
                    except ValueError:
                        reason = f"invalid_fund_value:{name}"
                        break
                elif isinstance(value, bool):
                    # A boolean is a legitimate JSON scalar for an
                    # added header field (e.g. a flag); it is
                    # never a CIK or a symbol.
                    if name in (cik_field, symbol_field):
                        reason = f"invalid_fund_value:{name}"
                        break
                elif value is not None and not isinstance(
                    value, (int, float)
                ):
                    reason = f"invalid_fund_value:{name}"
                    break
                elif isinstance(value, (int, float)):
                    try:
                        _decimal(value, name)
                    except ValueError:
                        reason = f"invalid_fund_value:{name}"
                        break
        if reason is None and cik_field is not None \
                and record[cik_field] is not None:
            cik = record[cik_field]
            if (
                isinstance(cik, str)
                and cik.lower() in _FUND_MISSING_MARKERS
            ):
                record[cik_field] = None
            else:
                # A re-serialised snapshot can carry an integral
                # CIK as 2110.0 or "0000002110"; both are the same
                # CIK, normalised to the integer form.
                if isinstance(cik, float) and cik.is_integer():
                    cik = int(cik)
                elif isinstance(cik, str) and cik.isdigit():
                    cik = int(cik)
                if not (
                    isinstance(cik, int)
                    and not isinstance(cik, bool)
                    and 0 < cik <= 9_999_999_999
                ):
                    reason = "invalid_fund_cik"
                else:
                    record[cik_field] = cik
        if reason is None and symbol_field is not None:
            symbol = record[symbol_field]
            if (
                isinstance(symbol, str)
                and symbol.lower() in _FUND_MISSING_MARKERS
            ):
                record[symbol_field] = None
            elif symbol is not None and not (
                isinstance(symbol, str)
                and _FUND_SYMBOL_RE.fullmatch(symbol)
            ):
                reason = "invalid_fund_symbol"
        if reason is not None:
            if quarantine is not None:
                quarantine.append((index, reason))
            continue
        identity = tuple(record.get(f) for f in fields)
        # An exact duplicate row is the same evidence twice;
        # dedupe it instead of rejecting the whole file. Rows
        # that merely share a class/symbol are kept as reported.
        if identity in seen:
            continue
        seen.add(identity)
        rows.append(record)
    return rows

def _macro(key, obj):
    if (("macro", key)) not in FEEDS or not isinstance(obj, dict):
        raise ValueError("unknown macro series")
    expected = FEEDS["macro", key][len(BLS):]
    try:
        series_list = obj["Results"]["series"]
    except (KeyError, TypeError):
        raise ValueError("invalid macro payload") from None
    if (
        obj.get("status") != "REQUEST_SUCCEEDED"
        or not isinstance(series_list, list)
        or len(series_list) != 1
        or not isinstance(series_list[0], dict)
        or series_list[0].get("seriesID") != expected
    ):
        raise ValueError("series mismatch")
    data = series_list[0].get("data")
    if not isinstance(data, list) or len(data) > MAX_ROWS:
        raise ValueError("invalid macro data")
    rows = []
    seen = {}
    for row in data:
        if not isinstance(row, dict):
            raise ValueError("invalid macro row")
        year = row.get("year")
        period = row.get("period")
        if isinstance(year, int) and not isinstance(year, bool):
            year = str(year)
        if isinstance(year, str):
            year = year.strip()
        if isinstance(period, str):
            period = period.strip().upper()
        if (
            not isinstance(year, str)
            or not re.fullmatch(r"\d{4}", year)
            or not isinstance(period, str)
            or not re.fullmatch(r"[A-Z]\d{2}", period)
        ):
            raise ValueError("invalid macro period")
        cleaned = {}
        for name, value in row.items():
            if name == "footnotes":
                if not isinstance(value, list) or len(value) > 20 or not all(
                    isinstance(f, dict) for f in value
                ):
                    raise ValueError("invalid macro footnotes")
                cleaned[name] = [
                    {
                        k: _text(v, k, 2048, required=False)
                        for k, v in f.items()
                        if isinstance(k, str) and len(k) <= 32
                    }
                    for f in value
                ]
            elif name == "calculations":
                # BLS net/percent changes, present when the
                # caller asked for them: a bounded map of maps
                # of numeric strings. A dash inside is the same
                # not-published marker as a dash value.
                if not isinstance(value, dict) or len(value) > 16:
                    raise ValueError("invalid macro calculations")
                calculations = {}
                for kind, changes in value.items():
                    if (
                        not isinstance(kind, str)
                        or len(kind) > 32
                        or not isinstance(changes, dict)
                        or len(changes) > 16
                    ):
                        raise ValueError("invalid macro calculations")
                    cleaned_changes = {}
                    for span, change in changes.items():
                        if not isinstance(span, str) or len(span) > 32:
                            raise ValueError(
                                "invalid macro calculations"
                            )
                        if isinstance(change, str):
                            change = change.strip()
                            if change == "-":
                                change = None
                            else:
                                _decimal(change, "calculations")
                        elif change is not None and (
                            isinstance(change, bool)
                            or not isinstance(change, (int, float))
                        ):
                            raise ValueError(
                                "invalid macro calculations"
                            )
                        elif isinstance(change, float):
                            _decimal(change, "calculations")
                        cleaned_changes[span] = change
                    calculations[kind] = cleaned_changes
                cleaned[name] = calculations
            elif isinstance(value, str):
                cleaned[name] = _text(value, name, 512, required=False)
            elif isinstance(value, (int, float)) and not isinstance(value, bool):
                cleaned[name] = value
            elif value is None:
                cleaned[name] = None
            else:
                raise ValueError("invalid macro value")
        cleaned["year"] = year
        cleaned["period"] = period
        if cleaned.get("value") == "-":
            # BLS publishes a dash for a period it could not
            # collect (e.g. October 2025 CPI during the lapse
            # in appropriations, footnote X). That is missing
            # data: null with a reason, never zero and never a
            # reason to reject the whole series.
            cleaned["value"] = None
            cleaned["value_missing_reason"] = (
                "not_published_by_source"
            )
        elif "value" in cleaned and cleaned["value"] is not None:
            _decimal(cleaned["value"], "value")
        record = dict(series=expected, **cleaned)
        # An exact duplicate period row is the same evidence
        # twice; a conflicting one is ambiguous and stays
        # rejected.
        if (year, period) in seen:
            if seen[year, period] == record:
                continue
            raise ValueError("duplicate macro period")
        seen[year, period] = record
        rows.append(record)
    return rows


def parse_extra(kind, key, raw):
    if kind == "finra":
        from us_equity_data_api.collectors.gaps import parse_volume

        return parse_volume(key, raw)
    if kind == "notices" and key == "nasdaq":
        return _notices(raw)
    if kind == "listings":
        return listings(raw)
    if kind == "insiders":
        return insider(raw, _expected_cik(key))
    if kind == "holdings":
        return positions(raw, _expected_cik(key))
    if kind == "exposure":
        return exposure(raw, _expected_cik(key))
    if kind == "prices":
        return bars(raw, key)
    if kind == "actions":
        return _actions(raw, key)
    if kind == "news" and key == "fed":
        return _fed(raw)
    obj = _json(raw)
    if kind == "signals":
        return _signals(key, obj)
    if kind == "funds":
        # Bad records quarantined; callers that surface the
        # reasons use parse_extra_quarantine().
        return _funds(obj, quarantine=[])
    if kind == "macro":
        return _macro(key, obj)
    raise ValueError("unknown dataset")


def parse_extra_quarantine(kind, key, raw):
    """(rows, quarantine) -- quarantine is [(row_index, reason)].

    Only funds quarantines per-record today; every other dataset
    returns an empty quarantine and keeps its fail-closed
    whole-payload validation.
    """
    if kind == "funds":
        quarantine = []
        return _funds(_json(raw), quarantine=quarantine), quarantine
    return parse_extra(kind, key, raw), []


def quarantine_reject_fields(kind, quarantine):
    """Exact reject fields for a quarantine list, at the source.

    One {source, record, field, reason} record per quarantined
    row: source is the dataset kind (e.g. "funds"), record is
    the safe "row:<index>" locator, and field is the rejected
    field when the reason names one (invalid_fund_cik ->
    "cik", invalid_fund_symbol -> "symbol",
    invalid_fund_value:<name> -> <name>); otherwise null.
    Counts/reasons/legacy summary are counted from the records
    (sec.reject_reason_fields); the list is capped there with
    truncation stated, counts exact.
    """
    from us_equity_data_api.collectors.sec import reject_reason_fields

    items = []
    for locator, reason in quarantine or []:
        field = None
        if reason == "invalid_fund_cik":
            field = "cik"
        elif reason == "invalid_fund_symbol":
            field = "symbol"
        elif isinstance(reason, str) and reason.startswith(
            "invalid_fund_value:"
        ):
            field = reason.split(":", 1)[1] or None
        items.append({
            "record": f"row:{locator}",
            "field": field,
            "reason": reason,
        })
    return reject_reason_fields(items, source=kind)
