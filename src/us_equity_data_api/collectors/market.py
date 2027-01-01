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

from us_equity_data_api.collectors.sec import (
    NORMALIZER,
    connect,
    load_env,
    migrate_columns,
    normalize_reject_record,
    reject_reason_fields,
    retry_on_lock,
)

ROOT = "https://securities-js.github.io/market-data/"
MASS = "https://api.massive.com"
ATTR = "securities-js/market-data, CC BY 4.0, normalized from source JSON"

# Provider -> allowed source hosts (exact host or any subdomain of it).
PROVIDER_HOSTS = {
    "archive": ("github.io", "github.com"),
    "dolt": ("dolthub.com",),
    "apple": ("investor.apple.com",),
    "massive": ("api.massive.com",),
    "twelvedata": ("api.twelvedata.com",),
}

MAX_PRICE = Decimal("10000000")  # 1e7
MAX_VOLUME = Decimal("1000000000000000")  # 1e15
MAX_DECIMAL_EXPONENT = 30

# --- Typed price-row contract (market layer) ---------------------------
# Prices/amounts/ratios are exact decimal strings (never binary floats);
# volume is an exact decimal string too (providers such as Massive
# report fractional volume, e.g. 32543793.168332; it is never rounded
# and never rejected for being non-integral). Canonical volume form:
# plain decimal notation, no exponent, no trailing fractional zeros,
# so integer volumes read "240", never "240.0". Legacy stored integer
# volumes are converted to that string form when read/enriched.
# open is a decimal string or null with an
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
    "twelvedata": {
        "adjustment_basis": "unknown",
        "adjustment_basis_source": "twelvedata time_series response states no adjustment basis",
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
MISSING_PRICE_REASON_EXPLANATIONS = {
    "not_in_source": "symbol is in the listing universe but absent from "
    "the price source manifest/membership",
    "stale_source": "the price source's last available date is before "
    "the requested session, so no symbol can have a bar for it",
    "no_rows_in_range": "symbol is known to the source but has no bar "
    "on/after the requested session in the stored range; this alone "
    "does not establish a halt or suspension",
    "unknown": "source membership and last-available evidence are not "
    "recorded, so the gap cannot be attributed honestly",
}

# Freshness: a price source is stale when its last available session is
# more than PRICE_STALE_THRESHOLD_DAYS calendar days before the as-of
# date. Default 4 covers a normal weekend plus one holiday/settlement
# day (Friday close -> Tuesday). Override with the environment variable
# of the same name (integer 0..365); invalid values are rejected, never
# silently replaced.
DEFAULT_STALE_THRESHOLD_DAYS = 4
STALE_THRESHOLD_ENV = "PRICE_STALE_THRESHOLD_DAYS"

# Permitted fresh-price sources already integrated in this package.
# No other scraper is added: collection stays within each source's
# terms/authorization gate recorded here.
FRESH_PRICE_SOURCES = {
    "dolt": {
        "collector": "dolt.py",
        "requires": [],
        "note": "daily ohlcv + split/dividend tables, 1s pacing, "
        "curl retry with backoff",
    },
    "massive": {
        "collector": "grouped.py (market.py --massive)",
        "requires": ["MASSIVE_API_KEY", "MASSIVE_AUTHORIZED=yes"],
        "note": "grouped daily bars (adjusted=false) + splits/dividends, "
        "paced to the provider rate limit",
    },
    "twelvedata": {
        "collector": "twelvedata.py (collect --source twelvedata)",
        "requires": ["TWELVE_DATA_API_KEY"],
        "note": "daily time_series per symbol, free-tier pacing "
        "(8/min, 800/day per-run cap), academic use within provider terms",
    },
    "archive": {
        "collector": "market.py / backfill.py",
        "requires": [],
        "note": "historical archive; treated as stale once its last "
        "available date passes the stale threshold",
    },
}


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

# Share-class evidence audit (generic, no ticker rules):
# - SEC directory (company_tickers_exchange): fields are exactly
#   cik/name/ticker/exchange -- no share-class or securities-title field.
# - Nasdaq Trader listings: no dedicated class column, but the stated
#   Security Name carries it where a class exists, e.g.
#   "Alphabet Inc. - Class A Common Stock", "Berkshire Hathaway Inc.
#   Class B", "Meta Platforms, Inc. - Class A Common Stock". A plain
#   "Common Stock" name states no class and none is inferred.
# - SEC submissions: the standard document carries name/tickers/
#   exchanges/SIC, no securities class title field; a class is taken
#   from submissions only if a stored document explicitly carries a
#   class-title field (see routes profile extraction), never guessed.
# Extraction is read-time from the stored Security Name, so already
# ingested listings snapshots populate without re-ingest and the stored
# snapshot replay contract (parse(raw) == stored body) is unchanged.
_SHARE_CLASS_RE = re.compile(
    r"\bClass\s+([A-Z]{1,3}(?:-[0-9]{1,2})?|[0-9]{1,2})(?![A-Za-z])"
    r"(?:\s+(?:Common|Ordinary|Capital)\s+(?:Stock|Shares))?",
    re.IGNORECASE,
)
_SHARE_CLASS_SERIES_RE = re.compile(
    r"\bSeries\s+([A-Z]{1,3}|[0-9]{1,2})(?![A-Za-z])\s+Preferred\b",
    re.IGNORECASE,
)


def share_class_from_security_name(name):
    """Stated share class from a listings Security Name, or honest null.

    Returns {share_class, share_class_source, share_class_evidence,
    share_class_reason}. Only an explicit "Class X" (or "Series X
    Preferred") phrase in the stated name counts; the symbol spelling
    and a plain "Common Stock" name state nothing. Several distinct
    classes named in one security name are ambiguous and fail closed
    (null with reason), never a silent pick.
    """
    result = {
        "share_class": None,
        "share_class_source": None,
        "share_class_evidence": None,
        "share_class_reason": (
            "not_stated_by_source_not_inferred_from_symbol"
        ),
    }
    if not isinstance(name, str) or not name.strip():
        return result
    matches = []
    for pattern, kind in (
        (_SHARE_CLASS_RE, "Class"),
        (_SHARE_CLASS_SERIES_RE, "Series"),
    ):
        for match in pattern.finditer(name):
            label = match.group(1).upper()
            value = label if kind == "Class" else "Series" + label
            matches.append((value, match.group(0).strip()))
    distinct = {value for value, _ in matches}
    if len(distinct) > 1:
        result["share_class_reason"] = (
            "multiple_share_classes_stated_in_security_name"
        )
        result["share_class_evidence"] = "; ".join(
            evidence for _, evidence in matches
        )
        return result
    if distinct:
        value = next(iter(distinct))
        result.update(
            share_class=value,
            share_class_source="listings_security_name",
            share_class_evidence=matches[0][1],
            share_class_reason=None,
        )
    return result



def instrument_identity(symbol, exchange=None, currency=None,
                        currency_basis=None, share_class=None,
                        share_class_source=None,
                        share_class_evidence=None,
                        share_class_reason=None):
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
        share_class_source = None
        share_class_evidence = share_class_evidence
        share_reason = share_class_reason or (
            "not_stated_by_source_not_inferred_from_symbol"
        )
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
        "share_class_source": (
            (share_class_source or "stated_by_source_row")
            if share_class else None
        ),
        "share_class_evidence": share_class_evidence,
        "instrument_id": local_instrument_id(symbol, mic, share_class),
        "instrument_id_basis": "local:symbol+exchange_mic+share_class; not FIGI/ISIN/CUSIP",
    }


def normalize_cik(value):
    """10-digit zero-padded CIK string, or None; invalid raises."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("invalid cik")
    if isinstance(value, int):
        if not 0 < value < 10**10:
            raise ValueError("invalid cik")
        return str(value).zfill(10)
    if isinstance(value, str) and re.fullmatch(r"\d{1,10}", value.strip()):
        number = int(value.strip())
        if number <= 0:
            raise ValueError("invalid cik")
        return str(number).zfill(10)
    raise ValueError("invalid cik")


def identity_completeness(row):
    """Identity completeness; never invents values.

    Exact rule (academic gate): ``identity_complete`` is true when
    currency and exchange MIC are stated (currency may be the USD a
    known US listing MIC implies, with its basis recorded) AND share
    class is either stated or explicitly unstated with a
    ``share_class_reason``. An explained unstated share class therefore
    does not permanently block academic identity completeness: the
    listing is uniquely resolved by symbol/CIK/MIC/currency in the
    stored data, and the class gap stays visible in
    ``identity_missing_fields``/``identity_missing_reason``.
    ``incomplete_for_valuation`` stays honest and stricter: it is true
    whenever any of currency, exchange MIC or share class is unstated,
    so an unstated share class is always valuation-incomplete even
    when academic identity is complete. A share class missing with no
    reason at all is an unexplained gap and blocks both.
    """
    missing_fields = []
    reasons = {}
    for field in ("currency", "exchange_mic", "share_class"):
        if row.get(field) is None:
            missing_fields.append(field)
            reasons[field] = row.get(field + "_reason") or (
                field + "_not_stated_by_source"
            )
    share_explained = (
        row.get("share_class") is not None
        or bool(row.get("share_class_reason"))
    )
    complete = (
        row.get("currency") is not None
        and row.get("exchange_mic") is not None
        and share_explained
    )
    return {
        "identity_complete": complete,
        "incomplete_for_valuation": bool(missing_fields),
        "identity_missing_fields": missing_fields,
        "valuation_missing_fields": list(missing_fields),
        "identity_missing_reasons": reasons,
        "identity_missing_reason": None if not missing_fields else ";".join(
            f"{field}:{reasons[field]}" for field in missing_fields
        ),
    }

def stale_threshold_days(env=None):
    """Configured stale threshold in calendar days (default 4)."""
    env = os.environ if env is None else env
    raw = env.get(STALE_THRESHOLD_ENV)
    if raw is None or raw == "":
        return DEFAULT_STALE_THRESHOLD_DAYS
    if not re.fullmatch(r"\d{1,3}", str(raw).strip()):
        raise ValueError(
            f"{STALE_THRESHOLD_ENV} must be an integer 0..365"
        )
    value = int(str(raw).strip())
    if value > 365:
        raise ValueError(f"{STALE_THRESHOLD_ENV} must be an integer 0..365")
    return value


def price_freshness(source_last_available_date=None, as_of=None,
                    threshold_days=None, env=None):
    """Stale flag for one price source/session.

    Returns {source_last_available_date, as_of, age_days,
    stale_threshold_days, stale, stale_reason}. stale is None (with a
    reason) when the source's last available date is not recorded --
    unknown freshness is never reported as fresh.
    """
    threshold = (
        stale_threshold_days(env) if threshold_days is None
        else threshold_days
    )
    if isinstance(threshold, bool) or not isinstance(threshold, int) \
            or not 0 <= threshold <= 365:
        raise ValueError("stale threshold must be an integer 0..365")
    as_of_day = date.fromisoformat(str(as_of)) if as_of else date.today()
    last = (
        date.fromisoformat(str(source_last_available_date))
        if source_last_available_date else None
    )
    if last is None:
        return {
            "source_last_available_date": None,
            "as_of": as_of_day.isoformat(),
            "age_days": None,
            "stale_threshold_days": threshold,
            "stale": None,
            "stale_reason": "source_last_available_date_not_recorded",
        }
    age = (as_of_day - last).days
    stale = age > threshold
    return {
        "source_last_available_date": last.isoformat(),
        "as_of": as_of_day.isoformat(),
        "age_days": age,
        "stale_threshold_days": threshold,
        "stale": stale,
        "stale_reason": (
            "source_last_available_date_older_than_stale_threshold"
            if stale else None
        ),
    }


def source_last_available_dates(db, providers=("archive", "dolt", "massive")):
    """Newest stored price date per provider (None when no rows)."""
    tables = {
        r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    result = {}
    for provider in providers:
        if "observations" not in tables:
            result[provider] = None
            continue
        row = db.execute(
            "SELECT max(day) FROM observations "
            "WHERE provider=? AND kind='prices'",
            (provider,),
        ).fetchone()
        result[provider] = row[0] if row else None
    return result


def fresh_price_source_status(env=None):
    """Permitted fresh-price sources and their authorization blockers.

    Records honestly what blocks live collection (missing credentials
    or authorization); never exposes credential values.
    """
    env = os.environ if env is None else env
    blockers = []
    sources = {}
    for name, info in FRESH_PRICE_SOURCES.items():
        missing = []
        for requirement in info["requires"]:
            if "=" in requirement:
                key, wanted = requirement.split("=", 1)
                if env.get(key) != wanted:
                    missing.append(requirement)
            elif not env.get(requirement):
                missing.append(requirement)
        sources[name] = {
            "collector": info["collector"],
            "note": info["note"],
            "configured": not missing,
            "missing_requirements": missing,
        }
        blockers.extend(
            f"{name}: {requirement} not set" for requirement in missing
        )
    agent = env.get("DATA_USER_AGENT", "")
    if "@" not in agent:
        blockers.append(
            "directory refresh: DATA_USER_AGENT with a real contact "
            "email not set"
        )
    return {
        "sources": sources,
        "live_collect_blockers": blockers,
        "live_collect_attempted": False,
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


def canonical_volume(value):
    """Exact volume as a canonical decimal string; never rounded.

    Accepts int, float, Decimal and decimal-string inputs (fractional
    volumes included). Rejects bool/None, non-numeric text, NaN and
    infinities, negatives, and magnitudes above MAX_VOLUME (the
    exponent bounds in _decimal also apply). Canonical form is plain
    decimal notation with no exponent and no trailing fractional
    zeros: 240, "240.0" and "2.4e2" all become "240", while
    "32543793.168332" is preserved digit for digit. Trailing-zero
    stripping is exact formatting only; the value never changes.
    """
    volume = _decimal(value, "volume")
    if volume < 0 or volume > MAX_VOLUME:
        raise ValueError(
            "volume must be a non-negative decimal no greater than "
            + format(MAX_VOLUME, "f")
        )
    if volume == 0:
        return "0"
    text = format(volume, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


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
    # Append-only price revision history: every distinct stored payload
    # for (provider, symbol, day) is preserved in order; corrections
    # append a new revision, the old row is never updated or deleted
    # (enforced by triggers below).
    db.execute("""CREATE TABLE IF NOT EXISTS price_revisions(
      provider TEXT,symbol TEXT,day TEXT,revision INTEGER,
      partition TEXT,payload TEXT,payload_sha256 TEXT,source TEXT,
      source_digest TEXT,observed TEXT,change_reason TEXT,
      PRIMARY KEY(provider,symbol,day,revision))""")
    db.execute(
        "CREATE INDEX IF NOT EXISTS price_revision_lookup "
        "ON price_revisions(provider,symbol,day,revision)"
    )
    for event in ("UPDATE", "DELETE"):
        db.execute(f"""CREATE TRIGGER IF NOT EXISTS price_revisions_no_{event.lower()}
            BEFORE {event} ON price_revisions
            BEGIN SELECT RAISE(ABORT, 'price_revisions is append-only'); END""")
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


def _price_rows_identity_incomplete(kind, rows):
    """True when any price row lacks academic identity (see identity_completeness)."""
    return kind == "prices" and any(
        not isinstance(row, dict)
        or not identity_completeness(row)["identity_complete"]
        for row in rows
    )


def certify(db, key, digest, rows, complete=True, rejected=0):
    """Record digest + normalized checksum for one partition.

    complete=False (or a non-zero rejected count) marks the partition
    incomplete: readers serve it only with that flag visible. A
    partition already certified incomplete is never upgraded back to
    complete while its price rows are still identity-incomplete
    (the identity-backfill downgrade): recertification and re-put
    must not silently undo it. Identity-complete rows, or a first
    certification, are unaffected.
    """
    if isinstance(rejected, bool) or not isinstance(rejected, int) \
            or rejected < 0:
        raise ValueError("rejected must be a non-negative integer")
    migrate_columns(
        db,
        "verified_batches",
        {"complete": "INTEGER DEFAULT 1", "rejected": "INTEGER DEFAULT 0"},
    )
    rows = list(rows)
    checksum, count = normalized_checksum(rows)
    is_complete = bool(complete) and not rejected
    if is_complete and _price_rows_identity_incomplete(key[1], rows):
        prior = db.execute(
            "SELECT complete FROM verified_batches "
            "WHERE provider=? AND kind=? AND partition=?",
            key,
        ).fetchone()
        if prior is not None and not prior[0]:
            is_complete = False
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


def _payload_text(row):
    return json.dumps(row, sort_keys=True, allow_nan=False)


def append_price_revisions(db, provider, partition, url, digest, stamp,
                           old_rows, new_rows, change_reason="correction",
                           old_observed=None, old_source=None,
                           old_digest=None):
    """Append revisions for changed price payloads; return count added.

    old_rows/new_rows are payload dicts for one partition. Identical
    payloads add nothing (idempotent upsert). A pre-existing payload
    with no revision history is preserved first, then the new payload
    is appended, so a correction never destroys the prior value.
    """
    def grouped(rows):
        result = {}
        for row in rows:
            result.setdefault((row["symbol"], row["date"]), []).append(row)
        return result

    old_by_key = grouped(old_rows)
    new_by_key = grouped(new_rows)
    added = 0
    for key in sorted(new_by_key):
        symbol, day = key
        old_payloads = sorted(_payload_text(r) for r in old_by_key.get(key, []))
        new_payloads = sorted(_payload_text(r) for r in new_by_key[key])
        if old_payloads == new_payloads:
            # Seed history for rows stored before revisions existed.
            existing = db.execute(
                "SELECT count(*) FROM price_revisions "
                "WHERE provider=? AND symbol=? AND day=?",
                (provider, symbol, day),
            ).fetchone()[0]
            if existing:
                continue
            entries = [(p, "initial") for p in new_payloads]
        else:
            existing_payloads = [
                r[0] for r in db.execute(
                    "SELECT payload FROM price_revisions "
                    "WHERE provider=? AND symbol=? AND day=? "
                    "ORDER BY revision",
                    (provider, symbol, day),
                )
            ]
            entries = []
            for payload in old_payloads:
                if payload not in existing_payloads:
                    entries.append((payload, "pre_revision_history_snapshot"))
            for payload in new_payloads:
                if payload not in old_payloads:
                    entries.append((payload, change_reason))
            if not entries:
                continue
        revision = db.execute(
            "SELECT coalesce(max(revision),0) FROM price_revisions "
            "WHERE provider=? AND symbol=? AND day=?",
            (provider, symbol, day),
        ).fetchone()[0]
        for payload, reason in entries:
            revision += 1
            preserved = reason in (
                "pre_revision_history_snapshot", "initial",
            )
            db.execute(
                "INSERT INTO price_revisions(provider,symbol,day,revision,"
                "partition,payload,payload_sha256,source,source_digest,"
                "observed,change_reason) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (
                    provider, symbol, day, revision, partition, payload,
                    hashlib.sha256(payload.encode()).hexdigest(),
                    old_source if preserved and old_source else url,
                    old_digest if preserved and old_digest else digest,
                    old_observed if preserved and old_observed else stamp,
                    reason,
                ),
            )
            added += 1
    return added


def price_revision_history(provider, symbol, day, db=None):
    """Queryable append-only revision history for one price, oldest first.

    Each entry: {provider, symbol, date, revision, partition, row,
    payload_sha256, source_url, source_digest, observed_at,
    change_reason}. The latest entry is the currently stored payload
    after a correction; earlier entries are preserved verbatim.
    """
    day = date.fromisoformat(str(day)).isoformat()
    own = db is None
    if own:
        db = connect(readonly=True)
    try:
        tables = {
            r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if "price_revisions" not in tables:
            return []
        rows = db.execute(
            "SELECT revision,partition,payload,payload_sha256,source,"
            "source_digest,observed,change_reason FROM price_revisions "
            "WHERE provider=? AND symbol=? AND day=? ORDER BY revision",
            (provider, symbol, day),
        ).fetchall()
    finally:
        if own:
            db.close()
    def stamped_row(payload):
        # Served copy only; the stored payload is untouched. Every
        # price row carries its provider and a canonical basis.
        row = json.loads(payload)
        if isinstance(row, dict):
            row = {**row, "provider": provider}
            if row.get("adjustment_basis") not in ADJUSTMENT_BASES:
                try:
                    row.update(adjustment_basis_for(provider,
                                                    row.get("basis")))
                except ValueError:
                    try:
                        row.update(adjustment_basis_for(None,
                                                        row.get("basis")))
                    except ValueError:
                        row.update(adjustment_basis_for(None))
        return row

    return [
        {
            "provider": provider,
            "symbol": symbol,
            "date": day,
            "revision": revision,
            "partition": partition,
            "row": stamped_row(payload),
            "payload_sha256": payload_sha256,
            "source_url": source,
            "source_digest": source_digest,
            "observed_at": observed,
            "change_reason": change_reason,
        }
        for (revision, partition, payload, payload_sha256, source,
             source_digest, observed, change_reason) in rows
    ]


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
    writer) is rejected unless ALLOW_ROLLBACK=yes. ``rejected``
    items are (locator, reason), (locator, field, reason), exact
    {source, record, field, reason} dicts, or bare reasons; they
    are stored and returned as exact reject_records with
    source=provider and a safe truncated locator.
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
    rejected_items = []
    for item in rejected or ():
        if isinstance(item, dict):
            # This partition's provider is the origin, whatever
            # the item claims; a stated count expands honestly.
            item = {
                k: v for k, v in item.items()
                if k not in ("source", "provider", "dataset",
                             "source_url")
            }
            count = item.pop("count", 1)
            if isinstance(count, bool) or not isinstance(count, int) \
                    or count < 0 or count > 1_000_000:
                raise ValueError("invalid rejected count")
            rejected_items.extend(
                normalize_reject_record(item, provider)
                for _ in range(count)
            )
        elif isinstance(item, (list, tuple)) and len(item) == 2:
            locator, reason = item
            rejected_items.append(normalize_reject_record(
                {"record": locator, "reason": reason}, provider
            ))
        elif isinstance(item, (list, tuple)) and len(item) == 3:
            locator, field, reason = item
            rejected_items.append(normalize_reject_record(
                {"record": locator, "field": field, "reason": reason},
                provider,
            ))
        else:
            rejected_items.append(
                normalize_reject_record(item, provider)
            )
    rejected = rejected_items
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
                "SELECT observed,digest,source FROM batches "
                "WHERE provider=? AND kind=? AND partition=?",
                key,
            ).fetchone()
            # Capture the prior certification before the deletes below
            # fire the invalidate triggers: an identity-incomplete
            # downgrade survives a re-put of identity-incomplete rows
            # (see certify).
            if is_complete and _price_rows_identity_incomplete(kind, rows):
                prior = db.execute(
                    "SELECT complete FROM verified_batches "
                    "WHERE provider=? AND kind=? AND partition=?",
                    key,
                ).fetchone()
                if prior is not None and not prior[0]:
                    is_complete = False
            old_price_rows = []
            if kind == "prices":
                old_price_rows = [
                    json.loads(r[0])
                    for r in db.execute(
                        "SELECT payload FROM observations WHERE provider=? "
                        "AND kind=? AND partition=?",
                        key,
                    )
                ]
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
                (
                    (*key, item["record"], item["reason"])
                    for item in rejected
                ),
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
            if kind == "prices":
                # Append-only correction history; identical re-put is
                # a no-op here (idempotent upsert).
                append_price_revisions(
                    db, provider, partition, url, digest, stamp,
                    old_price_rows, rows,
                    change_reason=(
                        "initial" if not old_price_rows else "correction"
                    ),
                    old_observed=existing[0] if existing else None,
                    old_source=existing[2] if existing else None,
                    old_digest=existing[1] if existing else None,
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
    # Ingest status surface: quarantined rows stated as exact
    # reject_records (source=provider, safe locator) with
    # consistent reasons/counts/legacy summary; complete only
    # when no row was rejected and the partition was not
    # downgraded.
    return {
        "provider": provider,
        "kind": kind,
        "partition": partition,
        "rows": len(rows),
        "complete": bool(is_complete and not rejected),
        "rejected": len(rejected),
        **reject_reason_fields(rejected, source=provider),
    }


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
        open_null_reason=None, cik=None):
    """One typed daily price row.

    open/high/low/close are exact decimal strings; open may be null
    only with open_null_reason. volume is a canonical exact decimal
    string (see canonical_volume): fractional volumes such as
    32543793.168332 are preserved digit for digit, integer volumes
    read "240" not "240.0"; negative/non-numeric/non-finite/absurd
    volumes are rejected, never rounded.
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
    volume = canonical_volume(v)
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
    row["cik"] = normalize_cik(cik)
    row["cik_reason"] = None if row["cik"] else "issuer_cik_not_stated_by_source"
    row.update(identity_completeness(row))
    return row


def action_identity(symbol, exchange=None, currency=None,
                    currency_basis=None, share_class=None, is_dividend=False,
                    cik=None, share_class_source=None,
                    share_class_evidence=None, share_class_reason=None):
    """Identity fields for a corporate-action row.

    A dividend amount's currency is only what the source states; a US
    listing does not prove the dividend currency, so it is not stamped
    from the listing. Splits carry no currency fields at all.
    """
    identity = instrument_identity(
        symbol, exchange, currency, currency_basis, share_class,
        share_class_source=share_class_source,
        share_class_evidence=share_class_evidence,
        share_class_reason=share_class_reason,
    )
    if not is_dividend:
        for field in ("currency", "currency_basis", "currency_reason"):
            identity.pop(field)
    elif currency is None:
        identity.update(currency=None, currency_basis=None,
                        currency_reason="not_stated_by_source")
    identity["cik"] = normalize_cik(cik)
    identity["cik_reason"] = (
        None if identity["cik"] else "issuer_cik_not_stated_by_source"
    )
    return identity


def enrich_price_row(row, listing=None, provider=None, exchange=None,
                     currency=None, share_class=None, cik=None):
    """Fill identity/basis/typed fields on a stored price row (copy).

    For read-time joins and the stored-row backfill: ``listing`` is a
    listings/directory row dict (exchange_code/exchange/venue,
    optional currency/share_class/cik). Values already stated on the
    row always win: currency, MIC and share class are never relabelled
    from a listing; a disagreeing listing value is recorded in
    identity_conflicts instead. Unknown fields stay explicit nulls
    with reasons and the row is flagged incomplete_for_valuation.
    Legacy volumes (stored integers, "240.0", fractional values) are
    converted to the canonical exact decimal string; an invalid
    volume raises instead of being rounded or silently altered.
    """
    if not isinstance(row, dict) or not row.get("symbol"):
        raise ValueError("invalid price row")
    out = dict(row)
    listing = listing or {}
    conflicts = list(out.get("identity_conflicts") or [])

    def conflict(field, stated, offered):
        entry = {"field": field, "stated": stated, "listing": offered}
        if entry not in conflicts:
            conflicts.append(entry)

    offered_exchange = exchange or listing.get("exchange_code") \
        or listing.get("exchange") or listing.get("venue")
    offered_mic = mic_for_exchange(offered_exchange)
    stated_mic = out.get("exchange_mic")
    if stated_mic and offered_mic and stated_mic != offered_mic:
        conflict("exchange_mic", stated_mic, offered_mic)
    effective_exchange = stated_mic or offered_exchange

    offered_currency = currency or listing.get("currency")
    stated_currency = out.get("currency")
    if stated_currency and offered_currency \
            and stated_currency != offered_currency:
        conflict("currency", stated_currency, offered_currency)
    effective_currency = stated_currency or offered_currency
    currency_basis = out.get("currency_basis") if stated_currency else (
        "stated_by_listing" if offered_currency else None
    )

    offered_share = share_class or listing.get("share_class")
    stated_share = out.get("share_class")
    if stated_share and offered_share and stated_share != offered_share:
        conflict("share_class", stated_share, offered_share)
    effective_share = stated_share or offered_share

    share_source = (
        (out.get("share_class_source") or "stated_by_source_row")
        if stated_share
        else listing.get("share_class_source")
    )
    share_evidence = (
        out.get("share_class_evidence") if stated_share
        else listing.get("share_class_evidence")
    )
    out.update(instrument_identity(
        out["symbol"], effective_exchange, effective_currency,
        currency_basis, effective_share,
        share_class_source=share_source,
        share_class_evidence=share_evidence,
        share_class_reason=listing.get("share_class_reason"),
    ))
    if conflicts:
        out["identity_conflicts"] = conflicts
    else:
        out.pop("identity_conflicts", None)

    offered_cik = normalize_cik(
        cik if cik is not None else listing.get("cik")
    )
    stated_cik = normalize_cik(out.get("cik"))
    if stated_cik and offered_cik and stated_cik != offered_cik:
        conflict("cik", stated_cik, offered_cik)
        out["identity_conflicts"] = conflicts
    out["cik"] = stated_cik or offered_cik
    out["cik_reason"] = None if out["cik"] else (
        out.get("cik_reason") or "issuer_cik_not_stated_by_source"
    )
    if out.get("adjustment_basis") not in ADJUSTMENT_BASES:
        try:
            out.update(adjustment_basis_for(
                provider or out.get("provider"), out.get("basis")))
        except ValueError:
            # A legacy row naming an unregistered provider (or a basis
            # contradicting it) still gets an honest unknown stamp;
            # enrichment must not fail the identity join over it.
            try:
                out.update(adjustment_basis_for(None, out.get("basis")))
            except ValueError:
                out.update(adjustment_basis_for(None))
    if out.get("open") is None:
        out["open_null_reason"] = out.get("open_null_reason") or (
            "open_not_reported_by_source"
            if isinstance(out.get("missing"), list) and "open" in out["missing"]
            else "not_stated_by_source"
        )
        missing = list(out.get("missing") or [])
        if "open" not in missing:
            missing.append("open")
        out["missing"] = missing
    else:
        out["open_null_reason"] = None
        out.setdefault("missing", [])
    if "volume" in out:
        out["volume"] = canonical_volume(out["volume"])
    out.update(identity_completeness(out))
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
    # Stored/served contract: canonical exact decimal string (see
    # canonical_volume). Legacy integer volumes must pass through
    # enrich_price_row first; a non-canonical string such as "240.0"
    # is not a typed row.
    if not isinstance(volume, str) or canonical_volume(volume) != volume:
        raise ValueError(
            "volume must be a canonical non-negative decimal string"
        )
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
    if "cik" in row:
        if row["cik"] is None:
            if not row.get("cik_reason"):
                raise ValueError("null cik requires cik_reason")
        elif normalize_cik(row["cik"]) != row["cik"]:
            raise ValueError("cik must be a 10-digit zero-padded string")
    if "incomplete_for_valuation" in row:
        expected = identity_completeness(row)
        for field in ("identity_complete", "incomplete_for_valuation",
                      "identity_missing_fields", "identity_missing_reason"):
            if row.get(field) != expected[field]:
                raise ValueError(f"{field} inconsistent with identity fields")
        if "valuation_missing_fields" in row and (
            row["valuation_missing_fields"]
            != expected["valuation_missing_fields"]
        ):
            raise ValueError(
                "valuation_missing_fields inconsistent with identity fields"
            )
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


def validate_adjusted_series(prices, actions, jump_ratio=Decimal("2")):
    """Validate a price series against corporate actions.

    Contradictions are rejected with a report, never silently
    corrected: flagged checks are returned under both ``contradictions``
    and ``rejected`` and ``ok`` is False. Unknown adjustment basis
    yields cannot_validate checks, so an unknown-basis series is never
    treated as adjusted.
    """
    checks = validate_corporate_actions(prices, actions, jump_ratio)
    contradictions = [c for c in checks if c["status"] == "flagged"]
    cannot = [c for c in checks if c["status"] == "cannot_validate"]
    bases = sorted({
        r.get("adjustment_basis") or "unknown" for r in prices
    })
    return {
        "ok": not contradictions and not cannot,
        "adjustment_bases": bases,
        "checks": checks,
        "contradictions": contradictions,
        "rejected": contradictions,
        "cannot_validate": cannot,
    }


def _snapshot_rows(db, dataset, identity):
    tables = {
        r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    if "snapshots" not in tables:
        return []
    row = db.execute(
        "SELECT body FROM snapshots WHERE dataset=? AND identity=?",
        (dataset, identity),
    ).fetchone()
    if not row:
        return []
    try:
        data = json.loads(row[0])
    except (ValueError, TypeError):
        return []
    return data if isinstance(data, list) else []


def directory_by_symbol(db):
    """symbol -> {cik set, exchanges set} from directory/listings snapshots."""
    result = {}
    for record in _snapshot_rows(db, "directory", "US"):
        ticker = record.get("ticker")
        if not ticker:
            continue
        entry = result.setdefault(ticker, {"ciks": set(), "exchanges": set()})
        try:
            cik = normalize_cik(record.get("cik"))
        except ValueError:
            cik = None
        if cik:
            entry["ciks"].add(cik)
        if record.get("exchange"):
            entry["exchanges"].add(record["exchange"])
    for identity in ("nasdaq", "other"):
        for record in _snapshot_rows(db, "listings", identity):
            symbol = record.get("symbol")
            if not symbol:
                continue
            entry = result.setdefault(
                symbol, {"ciks": set(), "exchanges": set()}
            )
            if record.get("exchange_code"):
                entry["exchanges"].add(record["exchange_code"])
    return result


def corporate_actions(cik=None, instrument_id=None, symbol=None,
                      start=None, end=None, provider=None, db=None,
                      limit=10000):
    """Corporate actions per CIK / instrument / symbol, with provenance.

    Signature for the API layer:
        corporate_actions(cik=None, instrument_id=None, symbol=None,
                          start=None, end=None, provider=None, db=None,
                          limit=10000) -> dict

    Exactly one selector is required. A CIK resolves through the
    stored directory snapshot to every symbol for that issuer (share
    classes are returned, never silently picked). An instrument_id is
    the local ``local:SYMBOL@MIC#SHARE_CLASS`` form; rows match on
    symbol and, where the row states them, MIC/share class.
    Returns {cik, symbols, instrument_id, count, actions,
    missing_reason, validation, provenance}. Each action carries its
    stored payload plus provider, partition, source_url,
    source_digest, observed_at and partition_complete. ``validation``
    is validate_adjusted_series() over the same provider's stored
    prices when available (contradictions reported, not corrected),
    else a cannot_validate report with a reason.
    """
    selectors = [s for s in (cik, instrument_id, symbol) if s]
    if len(selectors) != 1:
        raise ValueError("supply exactly one of cik, instrument_id, symbol")
    if isinstance(limit, bool) or not isinstance(limit, int) \
            or not 1 <= limit <= 100000:
        raise ValueError("limit must be an integer 1..100000")
    start_day = date.fromisoformat(str(start)).isoformat() if start else "1900-01-01"
    end_day = date.fromisoformat(str(end)).isoformat() if end else date.today().isoformat()
    if start_day > end_day:
        raise ValueError("start after end")
    wanted_mic = wanted_share = None
    if instrument_id:
        match = re.fullmatch(r"local:([^@#]+)@([^#]+)#(.+)", instrument_id)
        if not match:
            raise ValueError("instrument_id must be local:SYMBOL@MIC#SHARE_CLASS")
        symbol = match.group(1)
        wanted_mic = None if match.group(2) == "UNKNOWN" else match.group(2)
        wanted_share = None if match.group(3) == "UNKNOWN" else match.group(3)
    resolved_cik = normalize_cik(cik) if cik else None
    own = db is None
    if own:
        db = connect(readonly=True)
    try:
        directory = directory_by_symbol(db)
        missing_reason = None
        if resolved_cik:
            symbols = sorted(
                s for s, entry in directory.items()
                if resolved_cik in entry["ciks"]
            )
            if not symbols:
                missing_reason = "cik_not_in_directory"
        else:
            symbols = [symbol]
            entry = directory.get(symbol, {"ciks": set()})
            if len(entry["ciks"]) == 1:
                resolved_cik = next(iter(entry["ciks"]))
            elif len(entry["ciks"]) > 1:
                missing_reason = "symbol_maps_to_multiple_ciks"
        tables = {
            r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        actions = []
        prices = []
        if symbols and {"observations", "batches"} <= tables:
            placeholders = ",".join("?" for _ in symbols)
            provider_clause = " AND o.provider=?" if provider else ""
            params = [*symbols, start_day, end_day]
            if provider:
                params.append(provider)
            verified_join = (
                "LEFT JOIN verified_batches v "
                "USING(provider,kind,partition)"
                if "verified_batches" in tables else ""
            )
            verified_columns = (
                {r[1] for r in db.execute(
                    "PRAGMA table_info(verified_batches)")}
                if verified_join else set()
            )
            complete_expr = (
                "v.complete" if "complete" in verified_columns else "NULL"
            )
            rejected_expr = (
                "v.rejected" if "rejected" in verified_columns else "NULL"
            )
            verified_digest_expr = (
                "v.digest" if "digest" in verified_columns else "NULL"
            )
            for row in db.execute(
                f"""SELECT o.payload,o.provider,o.kind,o.partition,
                    b.source,b.digest,b.observed,{complete_expr},
                    {rejected_expr},{verified_digest_expr}
                    FROM observations o
                    JOIN batches b USING(provider,kind,partition)
                    {verified_join}
                    WHERE o.symbol IN ({placeholders})
                      AND o.day BETWEEN ? AND ?
                      AND o.kind IN ('actions','splits','dividends')
                      {provider_clause}
                    ORDER BY o.day,o.symbol,o.provider,o.kind,o.payload
                    LIMIT ?""",
                (*params, limit),
            ):
                payload = json.loads(row[0])
                if wanted_mic and payload.get("exchange_mic") \
                        and payload["exchange_mic"] != wanted_mic:
                    continue
                if wanted_share and payload.get("share_class") \
                        and payload["share_class"] != wanted_share:
                    continue
                entry = directory.get(payload.get("symbol"), {})
                ciks = entry.get("ciks", set()) if entry else set()
                action = dict(payload)
                if not action.get("cik"):
                    action["cik"] = resolved_cik if len(ciks) <= 1 else None
                if action.get("cik") is None:
                    action["cik_reason"] = (
                        "symbol_maps_to_multiple_ciks" if len(ciks) > 1
                        else "issuer_cik_not_stated_by_source"
                    )
                action.update(
                    provider=row[1],
                    kind=row[2],
                    partition=row[3],
                    source_url=row[4],
                    source_digest=row[5],
                    observed_at=row[6],
                    # Same reading as check_partitions: unverified
                    # is unknown (None), a legacy NULL flag defaults
                    # complete, rejected rows make it incomplete.
                    partition_complete=(
                        None
                        if row[9] is None or row[9] != row[5]
                        else bool(row[7] is None or row[7])
                        and not (row[8] or 0)
                    ),
                )
                actions.append(action)
            for row in db.execute(
                f"""SELECT o.payload FROM observations o
                    WHERE o.symbol IN ({placeholders})
                      AND o.day BETWEEN ? AND ? AND o.kind='prices'
                      {provider_clause.replace('o.provider', 'o.provider')}
                    ORDER BY o.day,o.symbol,o.provider,o.payload""",
                params,
            ):
                prices.append(json.loads(row[0]))
    finally:
        if own:
            db.close()
    if not actions and missing_reason is None:
        missing_reason = "no_corporate_actions_in_range"
    if prices:
        # Validate per symbol: series from different symbols/providers
        # are never spliced into one close-to-close chain.
        checks = []
        for sym in sorted({p.get("symbol") for p in prices}):
            report = validate_adjusted_series(
                [p for p in prices if p.get("symbol") == sym],
                [a for a in actions if a.get("symbol") == sym],
            )
            checks.extend(report["checks"])
        contradictions = [c for c in checks if c["status"] == "flagged"]
        cannot = [c for c in checks if c["status"] == "cannot_validate"]
        validation = {
            "ok": not contradictions and not cannot,
            "adjustment_bases": sorted({
                p.get("adjustment_basis") or "unknown" for p in prices
            }),
            "checks": checks,
            "contradictions": contradictions,
            "rejected": contradictions,
            "cannot_validate": cannot,
        }
    else:
        validation = {
            "ok": False,
            "adjustment_bases": [],
            "checks": [],
            "contradictions": [],
            "rejected": [],
            "cannot_validate": [],
            "reason": "no_stored_prices_for_validation",
        }
    return {
        "cik": resolved_cik,
        "symbols": symbols,
        "instrument_id": instrument_id,
        "count": len(actions),
        "actions": actions,
        "missing_reason": missing_reason if not actions else None,
        "validation": validation,
        "provenance": {
            "providers": sorted({a["provider"] for a in actions}),
            "source_urls": sorted({a["source_url"] for a in actions}),
            "source_digests": sorted({a["source_digest"] for a in actions}),
        },
    }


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
    # Retry transient failures (including provider 429 rate-limit
    # responses, whose Retry-After curl honours) with backoff, for
    # authenticated and unauthenticated sources alike. Callers pace
    # requests to each provider's rate limit before calling get().
    cmd += ["--retry", "3", "--retry-delay", "3", "--retry-max-time", "120"]
    result = subprocess.run(
        cmd + ["--", url], input=header, capture_output=True
    )
    if result.returncode != 0:
        from us_equity_data_api.collectors.sec import (
            source_unavailable_from_curl,
        )

        raise source_unavailable_from_curl(
            result.stderr,
            (urlsplit(url).hostname or "").lower(),
            result.returncode,
        )
    return result.stdout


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
    # parse_float=Decimal: fractional volume/prices stay exact end to
    # end instead of passing through a binary float.
    data = json.loads(raw, parse_float=Decimal)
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
                    cik=(listing or {}).get("cik") or x.get("cik"),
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
            print(json.dumps({
                "provider": "archive", "kind": "prices",
                "partition": f"{symbol}-{year}",
                "rejected": len(rejected),
                **reject_reason_fields(
                    [{"record": day, "reason": reason}
                     for day, reason in rejected],
                    source="archive",
                ),
            }), flush=True)
        if (
            not rows
            or len({r["date"] for r in rows}) != len(rows)
            or any(int(r["date"][:4]) != year for r in rows)
        ):
            raise ValueError("invalid year")
        store("archive", "prices", f"{symbol}-{year}", url, raw, rows, rejected)


def main():
    load_env()  # .env on start; real env wins
    p = argparse.ArgumentParser()
    p.add_argument("symbols", nargs="*")
    p.add_argument("--year", type=int, action="append")
    p.add_argument("--all-archive", action="store_true")
    p.add_argument("--massive", nargs=2, metavar=("START", "END"))
    a = p.parse_args()
    if a.massive:
        from us_equity_data_api.collectors.massive import sync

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
