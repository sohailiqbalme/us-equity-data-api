"""Bulk archive download plus stored-row identity backfill.

``backfill.py YEARS... [--zip PATH]`` recollects archive partitions.
``backfill.py --identity [--dry-run] [--report PATH]`` applies
market.enrich_price_row to already-stored price rows (listing join for
currency/MIC/share class/CIK only where a source states them), is
idempotent, appends price revisions for changed payloads, excludes
unenrichable rows from complete partitions, and prints/writes a
completeness report listing every unenrichable row with its
missing_reason. Currency/MIC are never relabelled; a missing price is
never turned into zero or a suspension. Enrichment also rewrites
stored volumes to the canonical exact decimal string (legacy integer
240 and fractional 32543793.168332 alike; never rounded), so a
backfill run migrates legacy integer volumes in place with a price
revision; a second run is then a no-op.
"""

import argparse
import hashlib
import inspect
import io
import json
import re
import stat
from datetime import date
from zipfile import ZipFile

from us_equity_data_api.collectors.feeds import read_local_file
from us_equity_data_api.collectors.sec import (
    connect,
    merge_reject_reason_counts,
    reject_reason_fields,
)
from us_equity_data_api.collectors.market import (
    append_price_revisions,
    archive,
    certify,
    directory_by_symbol,
    enrich_price_row,
    get,
    identity_completeness,
    share_class_from_security_name,
    init as market_init,
    put,
)
from us_equity_data_api.refresh import writer_lock
from us_equity_data_api.collectors.universe import audit

URL = "https://codeload.github.com/securities-js/market-data/zip/refs/heads/main"
PREFIX = "market-data-main/"
MAX_ZIP = 512 * 1024 * 1024
MAX_ENTRIES = 500_000
MAX_UNCOMPRESSED = 8 * 1024 * 1024 * 1024
MAX_ENTRY = 5_000_000
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.$-]{0,23}$")


def _put(*args, **provenance):
    params = inspect.signature(put).parameters
    if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        provenance = {k: v for k, v in provenance.items() if k in params}
    put(*args, **provenance)


def scan(years, path=None):
    years = list(years)
    if (
        not years
        or len(years) > 50
        or any(
            isinstance(y, bool) or not isinstance(y, int)
            or not 1900 <= y <= date.today().year + 1
            for y in years
        )
    ):
        raise ValueError("invalid years")
    contents = read_local_file(path, MAX_ZIP) if path else get(URL)
    if len(contents) > MAX_ZIP:
        raise ValueError("zip exceeds size cap")
    digest = hashlib.sha256(contents).hexdigest()
    revision = "zip-sha256:" + digest
    print("ZIP SHA256", digest)
    if path:
        print(
            "local zip stored under canonical source URL with "
            "source_revision recording the local file digest",
            flush=True,
        )

    def store(provider, kind, partition, url, raw, rows, rejected=()):
        # Actual source is the bulk zip, not the per-symbol URL that
        # archive() constructs; record the zip URL + digest revision.
        _put(
            provider, kind, partition, URL, raw, rows, rejected,
            source_revision=revision,
        )

    with ZipFile(io.BytesIO(contents)) as z:
        entries = z.infolist()
        if len(entries) > MAX_ENTRIES:
            raise ValueError("too many zip entries")
        names = [e.filename for e in entries]
        if len(set(names)) != len(names):
            raise ValueError("duplicate zip entry names")
        if sum(e.file_size for e in entries) > MAX_UNCOMPRESSED:
            raise ValueError("aggregate uncompressed size cap exceeded")
        for entry in entries:
            mode = entry.external_attr >> 16
            if stat.S_ISLNK(mode) or entry.flag_bits & 0x1:
                raise ValueError("symlink or encrypted zip entry")
            if (
                entry.file_size > 1024 * 1024
                and entry.compress_size
                and entry.file_size / entry.compress_size > 1000
            ):
                raise ValueError("implausible zip compression ratio")

        def read(name):
            entry = z.getinfo(PREFIX + name)
            if entry.file_size > MAX_ENTRY:
                raise ValueError("oversize entry")
            return z.read(entry)

        raw = read("index.json")
        manifest = json.loads(raw)
        if not isinstance(manifest, dict) or not manifest.get("symbols"):
            raise ValueError("invalid manifest")
        store("archive", "manifest", "US", URL, raw, [])
        summary, rows = audit(date.today().isoformat(), "archive")
        print(
            "archive source_last_available_date",
            summary.get("source_last_available_date"),
            flush=True,
        )
        failures = []
        listings = {r["symbol"]: r for r in rows if r["archive_symbol"]}
        symbols = sorted(listings)
        for t in symbols:
            if not SYMBOL_RE.fullmatch(t):
                failures.append((t, None, "invalid symbol"))
                continue
            for y in [None, *years]:
                name = f"us/symbol/{t}/" + (
                    "events.json" if y is None else f"prices/{y}.json"
                )
                try:
                    raw = read(name)
                except KeyError:
                    # In the manifest but no partition in the zip:
                    # missing, never zero/suspended.
                    failures.append((t, y, "not_in_source"))
                    continue
                try:
                    archive(
                        t, y, raw, store,
                        listing={"exchange_code": listings[t].get("venue")},
                    )
                except (KeyError, ValueError, TypeError, ArithmeticError) as e:
                    failures.append((t, y, "unknown: " + str(e)[:80]))
        print(
            "Checked",
            len(symbols),
            "ticker intersections. Missing or invalid partitions",
            len(failures),
        )
        for item in failures:
            print("UNAVAILABLE", *item)
        if failures:
            # Exact reject records at the source; the free-text
            # "unknown: ..." detail is never echoed as a reason.
            print(json.dumps({
                "provider": "archive",
                "rejected": len(failures),
                **reject_reason_fields(
                    [{
                        "record": (
                            f"{symbol}:{year}" if year is not None
                            else symbol
                        ),
                        "reason": (
                            reason if reason in (
                                "invalid symbol", "not_in_source",
                            ) else "partition_unavailable"
                        ),
                    } for symbol, year, reason in failures],
                    source="archive",
                ),
            }), flush=True)
            raise SystemExit(2)



def _listing_map(db):
    """symbol -> listing dict, or None when listings disagree.

    Exchange/currency/share class/CIK are offered to enrich_price_row
    only when every stored listing/directory row for the symbol agrees
    (or only one states a value); disagreement yields no offer, so the
    field stays null with a reason instead of a guessed label.
    """
    from us_equity_data_api.collectors.market import _snapshot_rows, mic_for_exchange, normalize_cik

    offers = {}
    for identity in ("nasdaq", "other"):
        for record in _snapshot_rows(db, "listings", identity):
            symbol = record.get("symbol")
            if not symbol:
                continue
            entry = offers.setdefault(symbol, {
                "exchange_code": set(), "currency": set(),
                "share_class": set(), "cik": set(),
            })
            for field in entry:
                if record.get(field):
                    entry[field].add(str(record[field]))
            if not record.get("share_class"):
                # Stated Security Name evidence, read-time (stored
                # listings shape and replay contract unchanged).
                stated = share_class_from_security_name(
                    record.get("name")
                )
                if stated["share_class"]:
                    entry["share_class"].add(stated["share_class"])
                    entry.setdefault("share_class_source", set()).add(
                        stated["share_class_source"]
                    )
                    entry.setdefault("share_class_evidence", set()).add(
                        stated["share_class_evidence"]
                    )
    for symbol, entry in directory_by_symbol(db).items():
        offer = offers.setdefault(symbol, {
            "exchange_code": set(), "currency": set(),
            "share_class": set(), "cik": set(),
        })
        offer["exchange_code"].update(entry["exchanges"])
        offer["cik"].update(entry["ciks"])
    result = {}
    for symbol, entry in offers.items():
        listing = {}
        ambiguous = []
        for field, values in entry.items():
            # Agreement is semantic: "Q" and "Nasdaq" both state XNAS.
            if field == "exchange_code":
                mics = {mic_for_exchange(v) for v in values}
                mics.discard(None)
                if len(mics) == 1:
                    listing[field] = next(iter(mics))
                elif len(mics) > 1:
                    ambiguous.append(field)
                continue
            if field == "cik":
                ciks = set()
                for v in values:
                    try:
                        ciks.add(normalize_cik(v))
                    except ValueError:
                        pass
                if len(ciks) == 1:
                    listing[field] = next(iter(ciks))
                elif len(ciks) > 1:
                    ambiguous.append(field)
                continue
            if len(values) == 1:
                listing[field] = next(iter(values))
            elif len(values) > 1:
                ambiguous.append(field)
        if ambiguous:
            listing["ambiguous_fields"] = sorted(ambiguous)
        result[symbol] = listing
    return result


def identity_backfill(db=None, dry_run=False, providers=None):
    """Enrich stored price rows in place; return completeness report.

    Idempotent: a second run changes nothing and appends no revisions.
    Partitions containing unenrichable rows (academic identity
    incomplete per market.identity_completeness: currency/MIC not
    stated, or share class missing without a reason) are recertified
    incomplete, so those rows are excluded from complete partitions;
    every such row is listed in the report with missing_reason and
    incomplete_for_valuation=True. An explained unstated share class
    is valuation-incomplete but does not make a row unenrichable.
    """
    own = db is None
    if own:
        db = connect()
    try:
        market_init(db)
        listings = _listing_map(db)
        provider_clause = ""
        params = []
        if providers:
            provider_clause = " AND o.provider IN (" + ",".join(
                "?" for _ in providers) + ")"
            params = list(providers)
        rows = db.execute(
            "SELECT o.rowid,o.provider,o.partition,o.symbol,o.day,o.payload,"
            "b.source,b.digest,b.observed FROM observations o "
            "JOIN batches b USING(provider,kind,partition) "
            "WHERE o.kind='prices'" + provider_clause +
            " ORDER BY o.provider,o.partition,o.symbol,o.day",
            params,
        ).fetchall()
        verified = {}
        tables = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        if "verified_batches" in tables:
            columns = {r[1] for r in db.execute(
                "PRAGMA table_info(verified_batches)")}
            if {"provider", "kind", "partition", "digest"} <= columns:
                complete_expr = "complete" if "complete" in columns else "1"
                rejected_expr = "rejected" if "rejected" in columns else "0"
                for row in db.execute(
                    f"SELECT provider,kind,partition,digest,"
                    f"{complete_expr},{rejected_expr} FROM verified_batches"
                ):
                    verified[row[:3]] = row[3:]
        rejects = {}
        reject_items = {}
        if "rejects" in tables:
            columns = {
                r[1] for r in db.execute("PRAGMA table_info(rejects)")
            }
            reason_expr = "reason" if "reason" in columns else "NULL"
            day_expr = "day" if "day" in columns else "NULL"
            for provider, kind, partition, day, reason in db.execute(
                f"SELECT provider,kind,partition,{day_expr},"
                f"{reason_expr} FROM rejects ORDER BY "
                f"provider,kind,partition,{day_expr},{reason_expr}"
            ):
                key = (provider, kind, partition)
                rejects[key] = rejects.get(key, 0) + 1
                reject_items.setdefault(key, []).append(
                    {"record": day, "reason": reason}
                )

        def reject_entry(key, rejected, unenrichable_rows):
            fields = reject_reason_fields(
                reject_items.get(key, []), rejected, source=key[0]
            )
            return {
                "rejected": rejected,
                "rejected_rows": rejected,
                **fields,
                # Two layers: partition rejects vs identity
                # enrichment; either failing is incomplete.
                "completeness_layers": {
                    "partition": {
                        "complete": not rejected,
                        "rejected": rejected,
                        **fields,
                    },
                    "identity": {
                        "complete": not unenrichable_rows,
                        "unenrichable_rows": unenrichable_rows,
                    },
                },
            }

        partitions = {}
        unenrichable = []
        changed = 0
        unchanged = 0
        updates = []  # (key, old_row, new_row, source, digest, observed)
        for rowid, provider, partition, symbol, day, payload, source, digest, observed in rows:
            key = (provider, "prices", partition)
            state = partitions.setdefault(key, {
                "rows": [], "unenrichable": 0, "invalid": 0,
                "source": source, "digest": digest, "observed": observed,
            })
            try:
                old_row = json.loads(payload)
                listing = listings.get(symbol) or {}
                new_row = enrich_price_row(old_row, listing, provider=provider)
                completeness = identity_completeness(new_row)
                if listing.get("ambiguous_fields") and not completeness["identity_complete"]:
                    completeness = dict(completeness)
                    completeness["identity_missing_reason"] = (
                        (completeness["identity_missing_reason"] or "")
                        + ";ambiguous_listing:"
                        + ",".join(listing["ambiguous_fields"])
                    ).lstrip(";")
                    new_row["identity_missing_reason"] = \
                        completeness["identity_missing_reason"]
            except (ValueError, TypeError, KeyError) as exc:
                state["invalid"] += 1
                old_row = None
                new_row = None
                completeness = {
                    "identity_complete": False,
                    "incomplete_for_valuation": True,
                    "identity_missing_fields": ["currency", "exchange_mic",
                                                "share_class"],
                    "identity_missing_reason":
                        "invalid_stored_row:" + str(exc)[:120],
                }
            if new_row is not None:
                state["rows"].append(new_row)
                if new_row == old_row:
                    unchanged += 1
                else:
                    changed += 1
                    updates.append((key, rowid, old_row, new_row, source, digest,
                                    observed))
            if not completeness["identity_complete"]:
                state["unenrichable"] += 1
                unenrichable.append({
                    "provider": provider,
                    "partition": partition,
                    "symbol": symbol,
                    "date": day,
                    "close": None if new_row is None else new_row.get("close"),
                    "missing_fields": completeness["identity_missing_fields"],
                    "missing_reason": completeness["identity_missing_reason"],
                    "incomplete_for_valuation": True,
                })

        incomplete_partitions = []
        complete_partitions = 0
        revisions_added = 0
        if not dry_run:
            db.execute("BEGIN IMMEDIATE")
            try:
                for key, rowid, old_row, new_row, source, digest, observed in updates:
                    db.execute(
                        "UPDATE observations SET payload=? WHERE rowid=?",
                        (json.dumps(new_row, sort_keys=True), rowid),
                    )
                # Revision history per partition (append-only).
                by_partition = {}
                for key, rowid, old_row, new_row, source, digest, observed in updates:
                    by_partition.setdefault(key, []).append(
                        (old_row, new_row, source, digest, observed))
                from datetime import UTC, datetime
                stamp = datetime.now(UTC).isoformat()
                for key, items in by_partition.items():
                    revisions_added += append_price_revisions(
                        db, key[0], key[2], items[0][2], items[0][3], stamp,
                        [i[0] for i in items], [i[1] for i in items],
                        change_reason="identity_backfill",
                        old_observed=items[0][4], old_source=items[0][2],
                        old_digest=items[0][3],
                    )
                # Recertify touched partitions. The observations UPDATE
                # trigger invalidated verified_batches; restore it with
                # the new normalized checksum, downgrading completeness
                # when unenrichable rows or rejects remain. Partitions
                # that were never verified stay unverified.
                for key, state in partitions.items():
                    prior = verified.get(key)
                    if state["invalid"]:
                        # Never recertify a partition whose stored rows
                        # cannot all be read; it stays incomplete.
                        incomplete_partitions.append({
                            "provider": key[0], "kind": key[1],
                            "partition": key[2],
                            "unenrichable_rows": state["unenrichable"],
                            "invalid_rows": state["invalid"],
                            **reject_entry(
                                key,
                                rejects.get(key, 0),
                                state["unenrichable"],
                            ),
                            "reason": "invalid_stored_rows",
                        })
                        continue
                    if prior is None or prior[0] != state["digest"]:
                        if state["unenrichable"]:
                            incomplete_partitions.append({
                                "provider": key[0], "kind": key[1],
                                "partition": key[2],
                                "unenrichable_rows": state["unenrichable"],
                                **reject_entry(
                                    key,
                                    rejects.get(key, 0),
                                    state["unenrichable"],
                                ),
                                "reason": "partition_unverified",
                            })
                        continue
                    rejected = rejects.get(key, prior[2] or 0)
                    is_complete = bool(prior[1]) and not rejected \
                        and not state["unenrichable"]
                    certify(db, key, state["digest"], state["rows"],
                            complete=is_complete, rejected=rejected)
                    if is_complete:
                        complete_partitions += 1
                    else:
                        incomplete_partitions.append({
                            "provider": key[0], "kind": key[1],
                            "partition": key[2],
                            "unenrichable_rows": state["unenrichable"],
                            **reject_entry(
                                key, rejected, state["unenrichable"]
                            ),
                            "reason": (
                                "unenrichable_identity_rows"
                                if state["unenrichable"]
                                else "rejected_rows"
                            ),
                        })
                db.commit()
            except BaseException:
                db.rollback()
                raise
        else:
            for key, state in partitions.items():
                prior = verified.get(key)
                rejected = rejects.get(key, 0)
                is_complete = bool(prior and prior[0] == state["digest"]
                                   and prior[1]) and not rejected \
                    and not state["unenrichable"] and not state["invalid"]
                if is_complete:
                    complete_partitions += 1
                else:
                    incomplete_partitions.append({
                        "provider": key[0], "kind": key[1],
                        "partition": key[2],
                        "unenrichable_rows": state["unenrichable"],
                        **reject_entry(
                            key, rejected, state["unenrichable"]
                        ),
                        "reason": (
                            "unenrichable_identity_rows"
                            if state["unenrichable"] else "rejected_rows"
                        ),
                    })
        return {
            "dry_run": dry_run,
            "scanned_rows": len(rows),
            "changed_rows": changed,
            "unchanged_rows": unchanged,
            "revisions_added": revisions_added,
            "unenrichable_rows": len(unenrichable),
            "unenrichable": unenrichable,
            "partitions_scanned": len(partitions),
            "complete_partitions": complete_partitions,
            "incomplete_partitions": incomplete_partitions,
            "rejected": sum(
                item["rejected"] for item in incomplete_partitions
            ),
            **merge_reject_reason_counts(incomplete_partitions),
            "scope": "Identity only where a source states it; missing "
                     "identity stays null with missing_reason and "
                     "incomplete_for_valuation. Currency/MIC are never "
                     "relabelled; missing prices are never zero or a "
                     "suspension.",
        }
    finally:
        if own:
            db.close()


def completeness_report(db=None, providers=None):
    """Read-only identity completeness report over stored price rows."""
    return identity_backfill(db=db, dry_run=True, providers=providers)


if __name__ == "__main__":
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    p = argparse.ArgumentParser()
    p.add_argument("years", type=int, nargs="*")
    p.add_argument("--zip")
    p.add_argument("--identity", action="store_true",
                   help="backfill identity on stored price rows")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--report", help="write completeness report JSON here")
    a = p.parse_args()
    with writer_lock():
        if a.identity:
            if a.years:
                p.error("--identity takes no years")
            report = identity_backfill(dry_run=a.dry_run)
            text = json.dumps(report, indent=2)
            if a.report:
                with open(a.report, "w", encoding="utf-8") as f:
                    f.write(text + "\n")
            print(text)
        elif a.years:
            scan(a.years, a.zip)
        else:
            p.error("supply years or --identity")
