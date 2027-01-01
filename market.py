"""Independent daily prices and corporate actions. Never splice feeds.

Raw payloads live once, in versions (keyed by digest). batches.raw is
written empty for new rows; readers join versions by digest and only
fall back to batches.raw for legacy rows written before this change.
A batch with quarantined rows is certified as incomplete, never as a
complete partition.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import time
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from urllib.parse import urlsplit

from ingest import NORMALIZER, connect, migrate_columns, retry_on_lock

ROOT = "https://securities-js.github.io/market-data/"
MASS = "https://api.massive.com"
ATTR = "securities-js/market-data, CC BY 4.0, normalized from source JSON"

# Provider -> allowed source hosts (exact host or any subdomain of it).
PROVIDER_HOSTS = {
    "archive": ("github.io", "github.com"),
    "dolt": ("dolthub.com",),
    "apple": ("investor.apple.com",),
    "massive": ("api.massive.com",),
}

MAX_PRICE = Decimal("10000000")  # 1e7
MAX_VOLUME = Decimal("1000000000000000")  # 1e15
MAX_DECIMAL_EXPONENT = 30

# --- Typed price-row contract (market layer) ---------------------------
# Prices/amounts/ratios are exact decimal strings (never binary floats);
# volume is a JSON integer; open is a decimal string or null with an
# explicit open_null_reason. Adjustment basis is one of raw / adjusted /
# unknown and is stamped only from source metadata, never inferred from
# price moves. Currency/exchange/share-class are explicit nulls with a
# *_reason field when the source/listing does not state them.
ADJUSTMENT_BASES = ("raw", "adjusted", "unknown")
_BASIS_ALIASES = {
    "raw": "raw",
    "unadjusted": "raw",
    "adjusted": "adjusted",
    "unspecified": "unknown",
    "unverified": "unknown",
    "unknown": "unknown",
}
# Per-provider adjustment basis, from each source's own metadata only:
# archive price JSON states no basis; the Dolt ohlcv columns queried
# carry no basis field; Apple produces corporate actions only (no price
# rows, so no price basis is stated); Massive grouped prices are
# requested with adjusted=false and the response flag is verified false
# in grouped.parse before any row is stored.
PROVIDER_ADJUSTMENT_BASIS = {
    "archive": {
        "adjustment_basis": "unknown",
        "adjustment_basis_source": "archive price JSON states no adjustment basis",
    },
    "dolt": {
        "adjustment_basis": "unknown",
        "adjustment_basis_source": "dolt ohlcv rows carry no adjustment-basis field",
    },
    "apple": {
        "adjustment_basis": "unknown",
        "adjustment_basis_source": "apple provider produces corporate actions only, no price rows",
    },
    "massive": {
        "adjustment_basis": "raw",
        "adjustment_basis_source": "massive grouped request adjusted=false, response adjusted flag verified false",
    },
}

# Nasdaq Trader symbol-directory exchange codes (listings store only
# this code in exchange_code; nasdaqlisted rows default to "Q") and
# common exchange names -> ISO 10383 MIC. Unknown codes/names map to
# None with a reason; they are never guessed.
EXCHANGE_CODE_TO_MIC = {
    "Q": "XNAS",  # Nasdaq
    "N": "XNYS",  # New York Stock Exchange
    "A": "XASE",  # NYSE American (formerly AMEX / NYSE MKT)
    "P": "ARCX",  # NYSE Arca
    "Z": "BATS",  # Cboe BZX
    "V": "IEXG",  # Investors Exchange (IEX)
}
EXCHANGE_NAME_TO_MIC = {
    "nasdaq": "XNAS",
    "xnas": "XNAS",
    "nyse": "XNYS",
    "new york stock exchange": "XNYS",
    "xnys": "XNYS",
    "nyse american": "XASE",
    "amex": "XASE",
    "american stock exchange": "XASE",
    "nyse mkt": "XASE",
    "xase": "XASE",
    "nyse arca": "ARCX",
    "arca": "ARCX",
    "arcx": "ARCX",
    "cboe bzx": "BATS",
    "bats": "BATS",
    "bzx": "BATS",
    "iex": "IEXG",
    "investors exchange": "IEXG",
    "investors' exchange": "IEXG",
    "iexg": "IEXG",
    "nasdaq psx": "XPSX",
    "xpsx": "XPSX",
    "nasdaq bx": "XBOS",
    "xbos": "XBOS",
}
US_MICS = frozenset(EXCHANGE_NAME_TO_MIC.values())

# Missing-price taxonomy. A missing price is never zero and never, by
# itself, evidence of a suspension/halt.
MISSING_PRICE_REASONS = (
    "not_in_source",
    "stale_source",
    "no_rows_in_range",
    "unknown",
)


def normalize_adjustment_basis(value):
    """Canonical raw/adjusted/unknown; unrecognised values are rejected."""
    if not isinstance(value, str) or value.strip().lower() not in _BASIS_ALIASES:
        raise ValueError(f"unrecognised adjustment basis: {value!r}")
    return _BASIS_ALIASES[value.strip().lower()]


def adjustment_basis_for(provider=None, basis=None):
    """{adjustment_basis, adjustment_basis_source} from source metadata."""
    if provider is not None:
        known = PROVIDER_ADJUSTMENT_BASIS.get(provider)
        if known is None:
            raise ValueError("unknown provider: " + str(provider))
        if basis is not None and normalize_adjustment_basis(basis) != known["adjustment_basis"]:
            raise ValueError("adjustment basis contradicts provider metadata")
        return dict(known)
    if basis is None:
        return {
            "adjustment_basis": "unknown",
            "adjustment_basis_source": "no source adjustment-basis metadata supplied",
        }
    return {
        "adjustment_basis": normalize_adjustment_basis(basis),
        "adjustment_basis_source": "stated by source row metadata",
    }


def mic_for_exchange(value):
    """ISO 10383 MIC for a directory code or exchange name, else None."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if len(text) == 1:
        return EXCHANGE_CODE_TO_MIC.get(text.upper())
    return EXCHANGE_NAME_TO_MIC.get(text.lower())


def local_instrument_id(symbol, exchange_mic=None, share_class=None):
    """Stable local ID: symbol+MIC+share class. Not a FIGI/ISIN/CUSIP."""
    return "local:{}@{}#{}".format(
        symbol, exchange_mic or "UNKNOWN", share_class or "UNKNOWN"
    )


def instrument_identity(symbol, exchange=None, currency=None,
                        currency_basis=None, share_class=None):
    """Currency/MIC/share-class/instrument-id fields for one price row.

    Currency is USD only when stated by the source, or when a known US
    listing exchange implies it (currency_basis="us_listing_exchange").
    Share class is never inferred from the symbol spelling.
    """
    mic = mic_for_exchange(exchange)
    if currency is not None:
        if not isinstance(currency, str) or not re.fullmatch(r"[A-Z]{3}", currency):
            raise ValueError("invalid currency")
        cur, cur_basis, cur_reason = currency, currency_basis or "stated_by_source", None
    elif mic in US_MICS:
        cur, cur_basis, cur_reason = "USD", "us_listing_exchange", None
    else:
        cur, cur_basis = None, None
        cur_reason = "not_stated_by_source_and_no_us_listing_known"
    if share_class is not None:
        if (
            not isinstance(share_class, str)
            or not share_class.strip()
            or len(share_class) > 16
            or any(c.isspace() or ord(c) < 0x20 for c in share_class)
        ):
            raise ValueError("invalid share_class")
        share_class = share_class.strip()
        share_reason = None
    else:
        share_reason = "not_stated_by_source_not_inferred_from_symbol"
    return {
        "currency": cur,
        "currency_basis": cur_basis,
        "currency_reason": cur_reason,
        "exchange_mic": mic,
        "exchange_mic_reason": None if mic else (
            "exchange_not_stated_by_source" if exchange is None
            else "unrecognized_exchange_code_or_name"
        ),
        "share_class": share_class,
        "share_class_reason": share_reason,
        "instrument_id": local_instrument_id(symbol, mic, share_class),
        "instrument_id_basis": "local:symbol+exchange_mic+share_class; not FIGI/ISIN/CUSIP",
    }


def classify_missing_price(as_of, last_price_date=None, in_source=None,
                           source_last_available_date=None):
    """Honest missing-price reason for one symbol/session, or None.

    in_source is True/False when source membership is known (e.g. the
    archive manifest) and None when it is not. A symbol with an older
    bar but none on the session is no_rows_in_range -- that alone does
    not establish a halt or suspension.
    """
    as_of = date.fromisoformat(str(as_of)).isoformat()
    last = (
        date.fromisoformat(str(last_price_date)).isoformat()
        if last_price_date else None
    )
    if last is not None and last >= as_of:
        return None
    if last is None and in_source is False:
        return "not_in_source"
    source_last = (
        date.fromisoformat(str(source_last_available_date)).isoformat()
        if source_last_available_date else None
    )
    if source_last is not None and source_last < as_of:
        return "stale_source"
    if last is not None:
        return "no_rows_in_range"
    if in_source is True:
        return "no_rows_in_range"
    return "unknown"


def _integral_volume(value):
    volume = _decimal(value, "volume")
    if volume < 0 or volume > MAX_VOLUME or volume != volume.to_integral_value():
        raise ValueError("volume must be a non-negative integer")
    return int(volume)


def init(db):
    """Create/migrate market tables. Writers/startup only, never reads.

    Safe under parallel writers on a fresh database: schema DDL is
    retried while another child holds the write lock. Call outside
    any caller transaction.
    """
    return retry_on_lock(db, lambda: _init_once(db))


def _init_once(db):
    db.execute("""CREATE TABLE IF NOT EXISTS rejects(provider TEXT,kind TEXT,partition TEXT,day TEXT,reason TEXT,
      PRIMARY KEY(provider,kind,partition,day))""")
    db.execute("""CREATE TABLE IF NOT EXISTS batches(
      provider TEXT,kind TEXT,partition TEXT,observed TEXT,digest TEXT,source TEXT,raw BLOB,
      normalizer TEXT,source_revision TEXT,
      PRIMARY KEY(provider,kind,partition))""")
    db.execute("""CREATE TABLE IF NOT EXISTS observations(
      provider TEXT,kind TEXT,partition TEXT,symbol TEXT,day TEXT,payload TEXT,
      PRIMARY KEY(provider,kind,partition,symbol,day,payload))""")
    db.execute(
        "CREATE INDEX IF NOT EXISTS market_lookup ON observations(provider,kind,symbol,day)"
    )
    db.execute("""CREATE TABLE IF NOT EXISTS versions(
      digest TEXT PRIMARY KEY,source TEXT,raw BLOB,seen TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS verified_batches(provider TEXT,kind TEXT,partition TEXT,digest TEXT,normalized TEXT,n INTEGER,
    complete INTEGER DEFAULT 1,rejected INTEGER DEFAULT 0,
    PRIMARY KEY(provider,kind,partition))""")
    migrate_columns(db, "batches", {"normalizer": "TEXT", "source_revision": "TEXT"})
    migrate_columns(
        db,
        "verified_batches",
        {"complete": "INTEGER DEFAULT 1", "rejected": "INTEGER DEFAULT 0"},
    )
    for table in ("observations", "batches"):
        for event in ("INSERT", "UPDATE", "DELETE"):
            scope = "NEW" if event == "INSERT" else "OLD"
            db.execute(f"""CREATE TRIGGER IF NOT EXISTS invalidate_{table}_{event} AFTER {event} ON {table}
            BEGIN DELETE FROM verified_batches WHERE provider={scope}.provider AND kind={scope}.kind AND partition={scope}.partition; END""")
            if event == "UPDATE":
                db.execute(f"""CREATE TRIGGER IF NOT EXISTS invalidate_new_{table} AFTER UPDATE ON {table}
                    BEGIN DELETE FROM verified_batches WHERE provider=NEW.provider AND kind=NEW.kind AND partition=NEW.partition; END""")
    db.commit()


def ensure_schema():
    """Open a writer connection with core + market schema ensured."""
    db = connect()
    init(db)
    return db


def normalized_checksum(rows):
    values = sorted(json.dumps(row, sort_keys=True, allow_nan=False) for row in rows)
    return hashlib.sha256(json.dumps(values).encode()).hexdigest(), len(values)


def certify(db, key, digest, rows, complete=True, rejected=0):
    """Record digest + normalized checksum for one partition.

    complete=False (or a non-zero rejected count) marks the partition
    incomplete: readers serve it only with that flag visible.
    """
    migrate_columns(
        db,
        "verified_batches",
        {"complete": "INTEGER DEFAULT 1", "rejected": "INTEGER DEFAULT 0"},
    )
    checksum, count = normalized_checksum(rows)
    is_complete = bool(complete) and not rejected
    db.execute(
        "INSERT OR REPLACE INTO verified_batches"
        "(provider,kind,partition,digest,normalized,n,complete,rejected) "
        "VALUES(?,?,?,?,?,?,?,?)",
        (*key, digest, checksum, count, int(is_complete), int(rejected)),
    )


def _validate_provider_url(provider, url):
    domains = PROVIDER_HOSTS.get(provider)
    if domains is None:
        raise ValueError("unknown provider: " + str(provider))
    if not isinstance(url, str) or not url or url != url.strip():
        raise ValueError("invalid source URL")
    parts = urlsplit(url)
    host = (parts.hostname or "").lower()
    if (
        parts.scheme != "https"
        or parts.username
        or parts.password
        or parts.fragment
        or parts.port not in (None, 443)
        or not any(host == d or host.endswith("." + d) for d in domains)
    ):
        raise ValueError(f"source host {host} not allowed for provider {provider}")
    return url


def _prune_versions(db):
    """Bound raw retention: drop oldest unreferenced versions."""
    try:
        cap = int(os.getenv("MAX_RAW_VERSIONS", "5000"))
    except ValueError:
        cap = 5000
    if cap < 0:
        cap = 0
    excess = db.execute(
        """SELECT count(*) FROM versions v WHERE NOT EXISTS
           (SELECT 1 FROM batches b WHERE b.digest=v.digest)"""
    ).fetchone()[0] - cap
    if excess > 0:
        db.execute(
            """DELETE FROM versions WHERE digest IN
               (SELECT v.digest FROM versions v WHERE NOT EXISTS
                (SELECT 1 FROM batches b WHERE b.digest=v.digest)
                ORDER BY v.seen ASC, v.digest ASC LIMIT ?)""",
            (excess,),
        )


def put(
    provider,
    kind,
    partition,
    url,
    raw,
    rows,
    rejected=(),
    source_revision=None,
    complete=None,
):
    """Store one partition: raw once in versions, rows, certification.

    complete=None means complete unless rows were rejected. Replacing
    a partition observed in the future (clock skew / replayed stale
    writer) is rejected unless ALLOW_ROLLBACK=yes.
    """
    _validate_provider_url(provider, url)
    if isinstance(raw, (bytearray, memoryview)):
        raw = bytes(raw)
    if not isinstance(raw, bytes) or not raw:
        raise ValueError("raw payload must be non-empty bytes")
    if source_revision is not None and (
        not isinstance(source_revision, str)
        or len(source_revision) > 512
        or any(ord(c) < 0x20 for c in source_revision)
    ):
        raise ValueError("invalid source_revision")
    rows = list(rows)
    rejected = list(rejected)
    is_complete = complete is not False and not rejected
    stamp_dt = datetime.now(UTC)
    stamp = stamp_dt.isoformat()
    digest = hashlib.sha256(raw).hexdigest()
    key = (provider, kind, partition)
    with connect() as db:
        init(db)
        db.execute("BEGIN IMMEDIATE")
        try:
            existing = db.execute(
                "SELECT observed,digest FROM batches "
                "WHERE provider=? AND kind=? AND partition=?",
                key,
            ).fetchone()
            if (
                existing
                and existing[1] != digest
                and os.getenv("ALLOW_ROLLBACK") != "yes"
            ):
                try:
                    observed = datetime.fromisoformat(
                        str(existing[0]).replace("Z", "+00:00")
                    )
                    if observed.tzinfo is None:
                        observed = observed.replace(tzinfo=UTC)
                except ValueError:
                    observed = None
                if observed is not None and observed > stamp_dt:
                    raise ValueError(
                        "rollback rejected: stored partition is newer "
                        "(set ALLOW_ROLLBACK=yes to force)"
                    )
            db.execute(
                "INSERT OR IGNORE INTO versions(digest,source,raw,seen) VALUES(?,?,?,?)",
                (digest, url, raw, stamp),
            )
            db.execute(
                "DELETE FROM rejects WHERE provider=? AND kind=? AND partition=?", key
            )
            db.executemany(
                "INSERT INTO rejects(provider,kind,partition,day,reason) VALUES(?,?,?,?,?)",
                ((*key, day, reason) for day, reason in rejected),
            )
            db.execute(
                "DELETE FROM observations WHERE provider=? AND kind=? AND partition=?",
                key,
            )
            # Raw bytes live only in versions; batches.raw stays empty.
            db.execute(
                "INSERT OR REPLACE INTO batches"
                "(provider,kind,partition,observed,digest,source,raw,normalizer,"
                "source_revision) VALUES(?,?,?,?,?,?,?,?,?)",
                (*key, stamp, digest, url, b"", NORMALIZER, source_revision),
            )
            db.executemany(
                "INSERT INTO observations(provider,kind,partition,symbol,day,payload) "
                "VALUES(?,?,?,?,?,?)",
                (
                    (
                        *key,
                        r["symbol"],
                        r["date"],
                        json.dumps(r, sort_keys=True, allow_nan=False),
                    )
                    for r in rows
                ),
            )
            certify(
                db,
                key,
                digest,
                rows,
                complete=is_complete,
                rejected=len(rejected),
            )
            _prune_versions(db)
            db.commit()
        except BaseException:
            db.rollback()
            raise
    print(provider, kind, partition, len(rows), flush=True)


def _decimal(x, field):
    if isinstance(x, bool) or x is None:
        raise ValueError(f"invalid {field}")
    if isinstance(x, str) and (not x.strip() or len(x) > 64):
        raise ValueError(f"invalid {field}")
    try:
        value = Decimal(str(x))
    except InvalidOperation as exc:
        raise ValueError(f"invalid {field}") from exc
    if not value.is_finite():
        raise ValueError(f"invalid {field}")
    if abs(value.as_tuple().exponent) > MAX_DECIMAL_EXPONENT or (
        value != 0 and abs(value.adjusted()) > MAX_DECIMAL_EXPONENT
    ):
        raise ValueError(f"{field} exponent out of bounds")
    return value


def positive(x):
    """Positive price/amount/ratio, magnitude-bounded, bool rejected."""
    value = _decimal(x, "positive input")
    if value <= 0 or value > MAX_PRICE:
        raise ValueError("positive input out of bounds")
    return str(value)


def bar(symbol, day, o, h, l, c, v, basis, provider=None, exchange=None,
        currency=None, currency_basis=None, share_class=None,
        open_null_reason=None):
    """One typed daily price row.

    open/high/low/close are exact decimal strings; open may be null
    only with open_null_reason. volume is an int (decimal strings such
    as "40.0" are converted at ingest; non-integral/negative rejected).
    ``basis`` is the legacy source wording, kept verbatim;
    adjustment_basis is its canonical raw/adjusted/unknown form.
    """
    if (
        not isinstance(symbol, str)
        or not symbol
        or len(symbol) > 32
        or any(ch.isspace() or ord(ch) < 0x20 for ch in symbol)
    ):
        raise ValueError("invalid symbol")
    if o is None:
        reason = open_null_reason or "not_stated_by_source"
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 128:
            raise ValueError("invalid open_null_reason")
        open_null_reason = reason.strip()
    elif open_null_reason is not None:
        raise ValueError("open_null_reason without a null open")
    prices = list(map(positive, [c if o is None else o, h, l, c]))
    op, high, low, close = map(Decimal, prices)
    day = date.fromisoformat(day)
    volume = _integral_volume(v)
    if day > date.today() or not low <= min(op, close) <= max(op, close) <= high:
        raise ValueError("invalid bar")
    row = {
        "symbol": symbol,
        "date": day.isoformat(),
        "open": prices[0] if o is not None else None,
        "open_null_reason": open_null_reason,
        "missing": ["open"] if o is None else [],
        "high": prices[1],
        "low": prices[2],
        "close": prices[3],
        "volume": volume,
        "basis": basis,
    }
    row.update(adjustment_basis_for(provider, basis))
    row.update(instrument_identity(symbol, exchange, currency,
                                   currency_basis, share_class))
    return row


def action_identity(symbol, exchange=None, currency=None,
                    currency_basis=None, share_class=None, is_dividend=False):
    """Identity fields for a corporate-action row.

    A dividend amount's currency is only what the source states; a US
    listing does not prove the dividend currency, so it is not stamped
    from the listing. Splits carry no currency fields at all.
    """
    identity = instrument_identity(symbol, exchange, currency,
                                   currency_basis, share_class)
    if not is_dividend:
        for field in ("currency", "currency_basis", "currency_reason"):
            identity.pop(field)
    elif currency is None:
        identity.update(currency=None, currency_basis=None,
                        currency_reason="not_stated_by_source")
    return identity


def enrich_price_row(row, listing=None, provider=None, exchange=None,
                     currency=None, share_class=None):
    """Fill identity/basis/typed fields on a stored price row (copy).

    For read-time joins: ``listing`` is a listings/directory row dict
    (exchange_code/exchange/venue, optional currency/share_class).
    Stated values on the row win; unknown fields stay explicit nulls
    with reasons. Legacy string volumes are converted only when
    integral; a non-integral legacy volume raises instead of rounding.
    """
    if not isinstance(row, dict) or not row.get("symbol"):
        raise ValueError("invalid price row")
    out = dict(row)
    listing = listing or {}
    exchange = exchange or listing.get("exchange_code") or listing.get("exchange") \
        or listing.get("venue") or out.get("exchange_mic")
    currency = currency or out.get("currency") or listing.get("currency")
    share_class = share_class or out.get("share_class") or listing.get("share_class")
    out.update(instrument_identity(out["symbol"], exchange, currency,
                                   out.get("currency_basis"), share_class))
    if out.get("adjustment_basis") not in ADJUSTMENT_BASES:
        out.update(adjustment_basis_for(provider or out.get("provider"),
                                        out.get("basis")))
    if out.get("open") is None:
        out["open_null_reason"] = out.get("open_null_reason") or "not_stated_by_source"
        missing = list(out.get("missing") or [])
        if "open" not in missing:
            missing.append("open")
        out["missing"] = missing
    else:
        out["open_null_reason"] = None
        out.setdefault("missing", [])
    if "volume" in out:
        out["volume"] = _integral_volume(out["volume"])
    return out


def validate_price_row(row):
    """Raise ValueError unless ``row`` meets the typed price contract."""
    if not isinstance(row, dict):
        raise ValueError("price row is not an object")
    if not isinstance(row.get("symbol"), str) or not row["symbol"]:
        raise ValueError("price row has no symbol")
    date.fromisoformat(str(row.get("date")))
    for field in ("high", "low", "close"):
        value = row.get(field)
        if not isinstance(value, str) or Decimal(value) <= 0:
            raise ValueError(f"{field} must be a positive decimal string")
    if row.get("open") is None:
        if not row.get("open_null_reason"):
            raise ValueError("null open requires open_null_reason")
    elif not isinstance(row["open"], str) or Decimal(row["open"]) <= 0:
        raise ValueError("open must be a positive decimal string or null")
    volume = row.get("volume")
    if isinstance(volume, bool) or not isinstance(volume, int) or volume < 0:
        raise ValueError("volume must be a non-negative integer")
    if row.get("adjustment_basis") not in ADJUSTMENT_BASES:
        raise ValueError("adjustment_basis must be raw, adjusted or unknown")
    currency = row.get("currency")
    if currency is None:
        if not row.get("currency_reason"):
            raise ValueError("null currency requires currency_reason")
    elif not isinstance(currency, str) or not re.fullmatch(r"[A-Z]{3}", currency):
        raise ValueError("invalid currency")
    mic = row.get("exchange_mic")
    if mic is None:
        if not row.get("exchange_mic_reason"):
            raise ValueError("null exchange_mic requires exchange_mic_reason")
    elif not isinstance(mic, str) or not re.fullmatch(r"[A-Z0-9]{4}", mic):
        raise ValueError("invalid exchange_mic")
    if row.get("share_class") is None and not row.get("share_class_reason"):
        raise ValueError("null share_class requires share_class_reason")
    if row.get("instrument_id") != local_instrument_id(
        row["symbol"], mic, row.get("share_class")
    ):
        raise ValueError("instrument_id does not match symbol/MIC/share class")
    return row


def validate_corporate_actions(prices, actions, jump_ratio=Decimal("2")):
    """Flag split/dividend vs price-jump inconsistencies; never correct.

    Returns one check dict per action plus unexplained-jump checks:
    {symbol, date, type, status: ok|flagged|cannot_validate, reason,
    observed_close_ratio, expected_close_ratio} with ratios as exact
    decimal strings or null. Unknown adjustment basis cannot validate
    whether a split should be reflected in prices.
    """
    bars = sorted(prices, key=lambda r: r["date"])
    checks = []

    def closes_around(day):
        prev = None
        for r in bars:
            if r["date"] < day:
                prev = r
            elif r["date"] == day:
                return prev, r
            else:
                break
        return prev, None

    split_dates = set()
    seen_actions = {}
    for action in sorted(actions, key=lambda r: (r["date"], r.get("type", ""))):
        symbol = action.get("symbol")
        day = date.fromisoformat(str(action["date"])).isoformat()
        kind = action.get("type")
        check = {"symbol": symbol, "date": day, "type": kind,
                 "status": "cannot_validate", "reason": None,
                 "observed_close_ratio": None, "expected_close_ratio": None}
        checks.append(check)
        if kind not in ("split", "dividend"):
            check.update(status="flagged", reason="unknown_corporate_action_type")
            continue
        identity = (symbol, day, kind)
        fingerprint = json.dumps(action, sort_keys=True, default=str)
        if identity in seen_actions and seen_actions[identity] != fingerprint:
            check.update(status="flagged", reason="conflicting_duplicate_action")
            continue
        seen_actions[identity] = fingerprint
        prev, event = closes_around(day)
        if prev is None or event is None:
            check["reason"] = "no_price_before_or_on_event_date"
            continue
        prev_close, event_close = Decimal(prev["close"]), Decimal(event["close"])
        observed = event_close / prev_close
        check["observed_close_ratio"] = str(observed)
        basis = event.get("adjustment_basis") or (
            normalize_adjustment_basis(event["basis"])
            if event.get("basis") else "unknown"
        )
        if kind == "split":
            split_dates.add(day)
            numerator = Decimal(str(action["numerator"]))
            denominator = Decimal(str(action["denominator"]))
            if numerator <= 0 or denominator <= 0:
                check.update(status="flagged", reason="non_positive_split_ratio")
                continue
            if numerator == denominator:
                check.update(status="flagged", reason="split_ratio_is_one")
                continue
            expected = denominator / numerator
            check["expected_close_ratio"] = str(expected)
            if basis == "unknown":
                check["reason"] = "adjustment_basis_unknown"
            elif basis == "raw":
                # Split-adjusted move should be an ordinary session move.
                if observed / expected >= jump_ratio or observed / expected <= 1 / jump_ratio:
                    check.update(status="flagged",
                                 reason="price_jump_inconsistent_with_split")
                else:
                    check.update(status="ok", reason=None)
            else:  # adjusted: split already reflected, no jump expected
                if observed >= jump_ratio or observed <= 1 / jump_ratio:
                    check.update(status="flagged",
                                 reason="split_jump_despite_adjusted_basis")
                else:
                    check.update(status="ok", reason=None)
        else:
            amount = Decimal(str(action["amount"]))
            if amount <= 0:
                check.update(status="flagged", reason="non_positive_dividend")
            elif amount >= prev_close:
                check.update(status="flagged",
                             reason="dividend_amount_not_below_prior_close")
            elif basis == "unknown":
                check["reason"] = "adjustment_basis_unknown"
            else:
                check.update(status="ok", reason=None)
    for prev, event in zip(bars, bars[1:]):
        ratio = Decimal(event["close"]) / Decimal(prev["close"])
        if (ratio >= jump_ratio or ratio <= 1 / jump_ratio) \
                and event["date"] not in split_dates:
            checks.append({
                "symbol": event.get("symbol"), "date": event["date"],
                "type": "price_jump", "status": "flagged",
                "reason": "unexplained_price_jump_no_split_action",
                "observed_close_ratio": str(ratio),
                "expected_close_ratio": None,
            })
    return checks


def get(url, key=None):
    # Only fixed upstream destinations. Secrets travel via stdin, never argv.
    cmd = [
        "curl",
        "-q",
        "-gfsS",
        "--max-time",
        "60",
        "--max-filesize",
        "33554432",
        "--proto",
        "=https",
    ]
    header = b""
    if key:
        if not re.fullmatch("[A-Za-z0-9_.-]+", key):
            raise ValueError("invalid token")
        cmd += ["-H", "@-"]
        header = ("Authorization: Bearer " + key + "\n").encode()
    else:
        cmd += ["--retry", "2", "--retry-delay", "3"]
    return subprocess.check_output(cmd + ["--", url], input=header)


def archive(symbol, year=None, raw=None, store=put, listing=None):
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9.-]{0,23}", symbol):
        raise ValueError("unsafe symbol")
    url = (
        ROOT
        + "us/symbol/"
        + symbol
        + ("/events.json" if year is None else f"/prices/{year}.json")
    )
    raw = get(url) if raw is None else raw
    data = json.loads(raw)
    if year is None:
        rows = []
        for group in ("dividends", "splits"):
            for x in data[group]:
                record = {
                    "symbol": symbol,
                    "date": date.fromisoformat(x["date"]).isoformat(),
                    "date_basis": "archive event date",
                }
                if group == "splits":
                    record.update(
                        type="split",
                        numerator=positive(x["num"]),
                        denominator=positive(x["den"]),
                    )
                else:
                    record.update(
                        type="dividend",
                        amount=positive(x["amount"]),
                        currency=x.get("currency"),
                        currency_basis="stated_by_source" if x.get("currency") else None,
                        currency_reason=None if x.get("currency")
                        else "not_stated_by_source",
                    )
                record.update(action_identity(
                    symbol,
                    (listing or {}).get("exchange_code")
                    or (listing or {}).get("exchange")
                    or x.get("exchange"),
                    record.get("currency"),
                    record.get("currency_basis"),
                    (listing or {}).get("share_class") or x.get("share_class"),
                    is_dividend=group == "dividends",
                ))
                rows.append(record)
        store("archive", "actions", symbol, url, raw, rows)
    else:
        if (
            data["symbol"] != symbol
            or int(data["year"]) != year
            or data["period"] != "day"
        ):
            raise ValueError("identity mismatch")
        rows = []
        rejected = []
        seen = set()
        for x in data["prices"]:
            day = date.fromisoformat(x["date"]).isoformat()
            if day in seen or int(day[:4]) != year:
                raise ValueError("invalid session")
            seen.add(day)
            try:
                rows.append(
                    bar(
                        symbol,
                        day,
                        x.get("open"),
                        x["hi"],
                        x["lo"],
                        x["close"],
                        x["volume"],
                        "unspecified",
                        provider="archive",
                        exchange=(listing or {}).get("exchange_code")
                        or (listing or {}).get("exchange")
                        or x.get("exchange"),
                        currency=x.get("currency"),
                        share_class=(listing or {}).get("share_class")
                        or x.get("share_class"),
                    )
                )
            except (ArithmeticError, ValueError, KeyError):
                rejected.append((day, "invalid or incomplete OHLCV"))
        if rejected:
            print("QUARANTINE", symbol, rejected, flush=True)
        if (
            not rows
            or len({r["date"] for r in rows}) != len(rows)
            or any(int(r["date"][:4]) != year for r in rows)
        ):
            raise ValueError("invalid year")
        store("archive", "prices", f"{symbol}-{year}", url, raw, rows, rejected)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("symbols", nargs="*")
    p.add_argument("--year", type=int, action="append")
    p.add_argument("--all-archive", action="store_true")
    p.add_argument("--massive", nargs=2, metavar=("START", "END"))
    a = p.parse_args()
    if a.massive:
        from grouped import sync

        return sync(*map(date.fromisoformat, a.massive))
    if not a.symbols and not a.all_archive:
        p.error("supply tickers or --all-archive")
    raw = get(ROOT + "index.json")
    manifest = {
        k: v for k, v in json.loads(raw)["symbols"].items() if v.get("country") == "US"
    }
    if not manifest:
        raise ValueError("empty manifest")
    put("archive", "manifest", "US", ROOT + "index.json", raw, [])
    errors = []
    for t in sorted(manifest if a.all_archive else set(a.symbols)):
        if t not in manifest:
            errors.append((t, "not in manifest"))
            continue
        for y in [None] + (a.year or [date.today().year - 1]):
            time.sleep(0.65)
            try:
                archive(t, y)
            except (
                    ArithmeticError,
                    ValueError,
                    LookupError,
                    OSError,
                    subprocess.SubprocessError,
                    TypeError,
                    SyntaxError,
            ) as e:
                errors.append((t, y, str(e)[:95]))
    if errors:
        raise SystemExit(str(errors))


if __name__ == "__main__":
    main()
