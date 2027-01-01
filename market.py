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


def bar(symbol, day, o, h, l, c, v, basis):
    if (
        not isinstance(symbol, str)
        or not symbol
        or len(symbol) > 32
        or any(c.isspace() or ord(c) < 0x20 for c in symbol)
    ):
        raise ValueError("invalid symbol")
    prices = list(map(positive, [c if o is None else o, h, l, c]))
    op, high, low, close = map(Decimal, prices)
    day = date.fromisoformat(day)
    volume = _decimal(v, "volume")
    if (
        day > date.today()
        or not low <= min(op, close) <= max(op, close) <= high
        or volume < 0
        or volume > MAX_VOLUME
    ):
        raise ValueError("invalid bar")
    return {
        "symbol": symbol,
        "date": day.isoformat(),
        "open": prices[0] if o is not None else None,
        "missing": ["open"] if o is None else [],
        "high": prices[1],
        "low": prices[2],
        "close": prices[3],
        "volume": str(volume),
        "basis": basis,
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
    else:
        cmd += ["--retry", "2", "--retry-delay", "3"]
    return subprocess.check_output(cmd + ["--", url], input=header)


def archive(symbol, year=None, raw=None, store=put):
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
                    record.update(type="dividend", amount=positive(x["amount"]))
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
