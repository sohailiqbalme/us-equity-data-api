"""Source receipts and reproducible local evidence checks.

Honesty boundary: verification here proves local content consistency
only -- the stored raw bytes hash to the stored digest and replay
through the stored normalizer to the stored body. It does not
authenticate the origin. Source hosts are allowlisted at ingest, and
responses say exactly this instead of claiming origin verification.

All read paths use a read-only connection and run no DDL. Legacy
databases (missing migration columns) are read with NULL fallbacks;
a writer/startup connection performs the migration.
"""

import copy
import hashlib
import json
import os
import re
import sqlite3
import threading
from collections import OrderedDict
from datetime import date
from urllib.parse import urlsplit

from fastapi import HTTPException

from us_equity_data_api.collectors.sec import (
    LEGACY_NORMALIZER,
    NORMALIZER,
    connect,
    REJECT_REASON_RECORD_SCHEMA,
    merge_reject_reason_counts,
    normalize_reject_fields,
    parse,
    parse_with_quarantine,
    reject_reason_fields,
    table_columns,
)

RULES = NORMALIZER
VERIFICATION = "local content digest and replay only; origin not authenticated"
ACCESSION_RE = re.compile(r"\d{10}-\d{2}-\d{6}")

# Licence / scope contract, consumer-neutral. Every data response
# carries these fields so no consumer has to infer rights from the
# endpoint it happened to call. usage_scope defaults to "academic"
# (0.8.0; previously "research"); the operator may configure
# DATA_USAGE_SCOPE to one of the allowed values below. An unset,
# blank or unrecognised value falls back to the academic default --
# configuration can never widen the scope beyond the allowed list,
# and no value grants display, redistribution, valuation or
# live-use rights: the source's own terms govern, supervisor /
# institutional permission to collect does not override them, and
# one source (Massive) is hidden entirely until the operator
# asserts display authorization.
USAGE_SCOPE_DEFAULT = "academic"
USAGE_SCOPES_ALLOWED = ["academic", "research", "internal"]
USAGE_SCOPE_ENV = "DATA_USAGE_SCOPE"
NO_LIVE_USE_BOUNDARY = (
    "Academic, research or internal use only. Not for live trading, "
    "valuation, display or redistribution; valuation_eligible is "
    "always false, live_use_allowed is always false, and no display "
    "rights are granted by this API. The source's own licence terms "
    "govern any further use; supervisor or institutional permission "
    "to collect does not override source terms."
)


def usage_scope(env=None):
    """Configured usage scope: DATA_USAGE_SCOPE or the academic default.

    ``env`` is a mapping (defaults to ``os.environ``). Only the exact
    allowed values (case-insensitive, surrounding whitespace ignored)
    are honoured; anything else returns USAGE_SCOPE_DEFAULT so a typo
    fails closed to academic instead of inventing a wider scope.
    """
    env = os.environ if env is None else env
    raw = str(env.get(USAGE_SCOPE_ENV) or "").strip().lower()
    return raw if raw in USAGE_SCOPES_ALLOWED else USAGE_SCOPE_DEFAULT
PROVIDERS = ("archive", "massive", "apple", "dolt", "twelvedata", "combined")
# provider=combined is an explicit opt-in merge of these providers
# (plus "massive" only when display authorization is asserted); rows
# are never silently merged or deduplicated across providers, and
# each row keeps its own provider field.
COMBINED_PROVIDERS = ("archive", "dolt", "apple")


def providers_included(provider):
    """Provider set a pinned provider value reads from."""
    if provider == "combined":
        names = list(COMBINED_PROVIDERS)
        if os.getenv("MASSIVE_DISPLAY_AUTHORIZED") == "yes":
            names.append("massive")
        return names
    return [provider]


def display_rights_for(source=None, provider=None):
    """Display-rights status for one source/provider, never inferred."""
    if provider == "massive" or _hostname(source) == "api.massive.com":
        if os.getenv("MASSIVE_DISPLAY_AUTHORIZED") == "yes":
            return "operator_authorized"
        return "permission_required"
    return "not_granted_by_this_api"


def licence_fields(source=None, provider=None):
    return {
        "usage_scope": usage_scope(),
        "usage_scopes_allowed": list(USAGE_SCOPES_ALLOWED),
        "display_rights": display_rights_for(source, provider),
        "valuation_eligible": False,
        "live_use_allowed": False,
        "usage_boundary": NO_LIVE_USE_BOUNDARY,
    }


def completeness_fields(complete, incomplete_partitions=None, reason=None,
                        layers=None):
    """Completeness block: True/False, or None when not asserted.

    Two-layer completeness: ``layers`` keeps the layers separate
    (e.g. verification vs partition certification, partitions vs
    session coverage, snapshot integrity vs record quarantine)
    so a pass on one layer never reads as a pass on the other;
    the top-level ``complete`` is the conjunction the caller
    computed, never a single layer relabelled.
    """
    if complete is None:
        status = "unknown"
    elif complete:
        status = "complete"
    else:
        status = "incomplete"
    block = {
        "complete": complete,
        "status": status,
        "incomplete_partitions": incomplete_partitions or [],
        "reason": reason,
    }
    if layers is not None:
        block["layers"] = layers
    return block


def _canonical_volume(value):
    """Volume as a canonical exact decimal string, else as-is.

    Same contract as market.canonical_volume (kept local to avoid an
    import cycle through the read layer): fractional volume is
    preserved digit for digit, legacy integer volume serves as
    "240" not 240 or "240.0", and nothing is ever rounded. A value
    that is not a valid volume (negative, non-numeric, non-finite,
    absurd magnitude) is returned untouched rather than failing the
    read, matching the legacy-row surfacing philosophy.
    """
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, str) and (not value.strip() or len(value) > 64):
        return value
    try:
        from decimal import Decimal, InvalidOperation

        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return value
    if (
        not number.is_finite()
        or number < 0
        or number > Decimal("1000000000000000")  # market.MAX_VOLUME
        or abs(number.as_tuple().exponent) > 30
        or (number and abs(number.adjusted()) > 30)
    ):
        return value
    if number == 0:
        return "0"
    text = format(number, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


# Price-row fields the data layer may or may not report yet. The API
# surfaces each one explicitly: the reported value when present, or
# null plus a "<field>_missing_reason" when absent, so consumers can
# tell "not reported" apart from a field that does not exist.
_PRICE_SURFACE_FIELDS = ("currency", "exchange_mic", "instrument_id")


def surface_price_fields(row):
    """Return a copy of a price row with the contract fields surfaced."""
    if not isinstance(row, dict):
        return row
    out = dict(row)
    for field in _PRICE_SURFACE_FIELDS:
        if out.get(field) is None:
            out[field] = None
            # Respect a data-layer "<field>_reason" when present.
            out.setdefault(
                field + "_missing_reason",
                out.get(field + "_reason") or "not_reported_by_source",
            )
        else:
            out.pop(field + "_missing_reason", None)
    if out.get("source_last_available") is None and out.get(
        "source_last_available_date"
    ):
        out["source_last_available"] = out["source_last_available_date"]
    # Every served price row carries provider + adjustment_basis.
    # Provider is the row's stated provider, or an explicit null with
    # a reason when no source states one (never invented). The basis
    # is always canonical raw/adjusted/unknown: a stated adjustment
    # basis wins, then a stated legacy basis (canonicalised), then
    # the provider's own metadata stamp, else unknown. It is never
    # null and never a legacy alias such as "unspecified".
    provider = out.get("provider")
    if isinstance(provider, str) and provider.strip():
        out["provider"] = provider.strip()
        out["provider_missing_reason"] = None
    else:
        out["provider"] = None
        out["provider_missing_reason"] = (
            out.get("provider_missing_reason")
            or "provider_not_stated_by_source"
        )
    from us_equity_data_api.collectors.market import (
        ADJUSTMENT_BASES,
        adjustment_basis_for,
        normalize_adjustment_basis,
    )

    basis = None
    basis_source = out.get("adjustment_basis_source")
    if out.get("adjustment_basis") in ADJUSTMENT_BASES:
        basis = out["adjustment_basis"]
    elif out.get("basis") is not None:
        try:
            basis = normalize_adjustment_basis(out["basis"])
            basis_source = basis_source or "stated by source row metadata"
        except (ValueError, TypeError):
            basis = None
    if basis is None:
        try:
            stamped = adjustment_basis_for(out["provider"])
        except (ValueError, TypeError):
            stamped = adjustment_basis_for(None)
        basis = stamped["adjustment_basis"]
        basis_source = stamped["adjustment_basis_source"]
    out["adjustment_basis"] = basis
    out["adjustment_basis_source"] = basis_source or (
        "stated by source row metadata"
    )
    out.pop("adjustment_basis_missing_reason", None)
    if "volume" in out:
        out["volume"] = _canonical_volume(out["volume"])
    missing = out.get("missing")
    if out.get("open") is None and "open" in out:
        if not out.get("open_null_reason"):
            out["open_null_reason"] = (
                "open_not_reported_by_source"
                if isinstance(missing, list) and "open" in missing
                else "open_missing_reason_not_reported"
            )
    elif "open" in out:
        out.setdefault("open_null_reason", None)
    if not out.get("missing_reason"):
        if isinstance(missing, list) and missing:
            out["missing_reason"] = "missing_fields:" + ",".join(
                str(m) for m in missing
            )
        elif out.get("open") is None and "open" in out:
            out["missing_reason"] = out.get("open_null_reason")
        else:
            out["missing_reason"] = None
    return out

# Bounded replay cache: key binds kind+identity+digest+raw hash+body
# hash, so any tampering with raw or body misses and replays (and
# then mismatches). A hit only proves this exact raw+body pair already
# replayed equal; the body is re-parsed from JSON on every read, which
# is far cheaper than deep-copying the parsed document and can never
# serve mutated cached state.
_CACHE_MAX = 32
_cache = OrderedDict()
_cache_lock = threading.Lock()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def fingerprint(value):
    return sha(
        json.dumps(
            value, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    )


def pointer(digest):
    return "/v1/evidence/" + digest


def require(condition):
    if not condition:
        raise HTTPException(503, "EVIDENCE_MISMATCH")


def _hostname(url):
    try:
        return (urlsplit(url).hostname or "").lower()
    except (ValueError, AttributeError):
        return ""


def _rights_check(*urls):
    """Massive display gate on parsed hostname, every read path."""
    if os.getenv("MASSIVE_DISPLAY_AUTHORIZED") == "yes":
        return
    for url in urls:
        if url and _hostname(url) == "api.massive.com":
            raise HTTPException(403, "DISPLAY_RIGHTS_REQUIRED")


def _col(columns, table_alias, name):
    """SELECT expression tolerating pre-migration legacy schemas."""
    return f"{table_alias}.{name}" if name in columns else "NULL"


def _readonly():
    try:
        return connect(readonly=True)
    except FileNotFoundError:
        return None


def verified_read(kind, key):
    db = _readonly()
    if db is None:
        raise HTTPException(
            404, {"code": "NOT_INGESTED", "dataset": kind, "identity": key}
        )
    with db:
        try:
            columns = table_columns(db, "snapshots")
            if not columns:
                row = None
            else:
                row = db.execute(
                    f"""SELECT s.source,s.fetched,s.sha256,s.body,a.raw,
                    {_col(columns, "s", "normalizer")},
                    {_col(columns, "s", "retrieved_at")},
                    {_col(columns, "s", "source_revision")}
                    FROM snapshots s LEFT JOIN archive a
                    USING(dataset,identity,sha256)
                    WHERE s.dataset=? AND s.identity=?""",
                    (kind, key),
                ).fetchone()
        except sqlite3.Error:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
    if not row:
        raise HTTPException(
            404, {"code": "NOT_INGESTED", "dataset": kind, "identity": key}
        )
    url, stamp, digest, body, raw, normalizer, retrieved_at, revision = row
    _rights_check(url)
    require(raw is not None and isinstance(body, str) and sha(raw) == digest)
    cache_key = (kind, key, digest, sha(raw), sha(body.encode()))
    with _cache_lock:
        cached = _cache.get(cache_key)
        if cached is not None:
            _cache.move_to_end(cache_key)
    quarantine = list(cached) if isinstance(cached, list) else []
    if cached is not None:
        try:
            data = json.loads(
                body,
                parse_constant=lambda name: (_ for _ in ()).throw(
                    ValueError(name)
                ),
            )
        except Exception:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
    else:
        try:
            data = json.loads(
                body,
                parse_constant=lambda name: (_ for _ in ()).throw(
                    ValueError(name)
                ),
            )
            replayed, quarantine = parse_with_quarantine(kind, key, raw)
        except HTTPException:
            raise
        except Exception:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        require(replayed == data)
        with _cache_lock:
            # Cache the quarantine evidence with the replay proof
            # so cached reads flag identically.
            _cache[cache_key] = list(quarantine)
            _cache.move_to_end(cache_key)
            while len(_cache) > _CACHE_MAX:
                _cache.popitem(last=False)
    reject_fields = reject_reason_fields(
        [{"code": reason, "example": f"row:{locator}"}
         for locator, reason in quarantine]
    )
    quarantined = len(quarantine)
    return {
        "source": url,
        "source_url": url,
        "sources": [url] if url else [],
        # Quarantined records (funds): the rest is served, flagged
        # incomplete with consistent reject reasons/counts.
        "complete": False if quarantined else None,
        "rejected": quarantined,
        **reject_fields,
        # retrieved_at is the stored retrieval time, None when unknown
        # (local file or pre-migration row); stored_at is save time.
        "retrieved_at": retrieved_at,
        "retrieved_at_missing_reason": (
            None if retrieved_at else "retrieval_time_not_recorded"
        ),
        "stored_at": stamp,
        "source_last_available": stamp,
        "missing_reason": (
            "quarantined_records_excluded" if quarantined else None
        ),
        "source_revision": revision,
        "source_sha256": digest,
        "content_sha256": digest,
        # Two layers: snapshot integrity is verified by replay;
        # record quarantine is stated separately. Source coverage
        # completeness is not asserted here, and quarantined
        # records make the served rest incomplete, never complete.
        "completeness": completeness_fields(
            False if quarantined else None,
            [
                {
                    "provider": "sec",
                    "kind": kind,
                    "partition": key,
                    "rejected": quarantined,
                    **reject_fields,
                    "reason": "quarantined_records_excluded",
                }
            ] if quarantined else [],
            reason=(
                "quarantined records excluded; served rest is "
                "incomplete"
                if quarantined
                else "snapshot integrity verified; source coverage "
                "completeness not asserted"
            ),
            layers={
                "snapshot_integrity": {
                    "complete": True,
                    "reason": "stored bytes replay to served body",
                },
                "record_quarantine": {
                    "complete": not quarantined,
                    "rejected": quarantined,
                    **reject_fields,
                },
            },
        ),
        **licence_fields(url),
        "data": data,
        "evidence": {
            "dataset": kind,
            "identity": key,
            "source_receipt": pointer(digest),
            "normalizer": normalizer or LEGACY_NORMALIZER,
            "full_snapshot_sha256": sha(body.encode()),
            "source_replayed": True,
            "verification": VERIFICATION,
            "rights": "private academic/research, display rights not inferred",
            "usage_scope": usage_scope(),
            "display_rights": display_rights_for(url),
            "valuation_eligible": False,
        },
    }


def receipt(digest):
    db = _readonly()
    if db is None:
        raise HTTPException(404, "UNKNOWN_EVIDENCE")
    with db:
        try:
            archive_rows = []
            if table_columns(db, "archive"):
                archive_rows = db.execute(
                    "SELECT source,fetched,raw,dataset,identity FROM archive "
                    "WHERE sha256=? ORDER BY dataset,identity",
                    (digest,),
                ).fetchall()
            version = None
            if table_columns(db, "versions"):
                version = db.execute(
                    "SELECT source,seen,raw FROM versions WHERE digest=?",
                    (digest,),
                ).fetchone()
            batches = []
            reject_reasons_by_partition = {}
            batch_columns = table_columns(db, "batches")
            if batch_columns:
                verified_columns = table_columns(db, "verified_batches")
                complete = (
                    "v.complete" if "complete" in verified_columns else "NULL"
                )
                rejected = (
                    "v.rejected" if "rejected" in verified_columns else "NULL"
                )
                verified_digest = (
                    "v.digest" if "digest" in verified_columns else "NULL"
                )
                rejects_count = (
                    "(SELECT count(*) FROM rejects r WHERE "
                    "r.provider=b.provider AND r.kind=b.kind AND "
                    "r.partition=b.partition)"
                    if table_columns(db, "rejects")
                    else "0"
                )
                batches = db.execute(
                    f"""SELECT b.provider,b.kind,b.partition,b.source,b.observed,
                    {_col(batch_columns, "b", "normalizer")},
                    {_col(batch_columns, "b", "source_revision")},
                    {complete},{rejected},{verified_digest},{rejects_count}
                    FROM batches b LEFT JOIN verified_batches v
                    USING(provider,kind,partition)
                    WHERE b.digest=? ORDER BY b.provider,b.kind,b.partition""",
                    (digest,),
                ).fetchall()
                rejects_columns = table_columns(db, "rejects")
                if rejects_columns and batches:
                    reason_expr = (
                        "reason" if "reason" in rejects_columns
                        else "NULL"
                    )
                    day_expr = (
                        "min(day)" if "day" in rejects_columns
                        else "NULL"
                    )
                    for (provider, kind, partition, reason,
                         count, example) in db.execute(
                        f"SELECT provider,kind,partition,{reason_expr},"
                        f"count(*),{day_expr} FROM rejects GROUP BY "
                        f"provider,kind,partition,{reason_expr}"
                    ):
                        reject_reasons_by_partition.setdefault(
                            (provider, kind, partition), []
                        ).append({
                            "code": reason, "count": count,
                            "example": example,
                        })
            snapshot_meta = None
            snap_columns = table_columns(db, "snapshots")
            if archive_rows and snap_columns:
                snapshot_meta = db.execute(
                    f"""SELECT {_col(snap_columns, "snapshots", "normalizer")},
                    {_col(snap_columns, "snapshots", "retrieved_at")},
                    {_col(snap_columns, "snapshots", "source_revision")}
                    FROM snapshots WHERE dataset=? AND identity=? AND sha256=?""",
                    (archive_rows[0][3], archive_rows[0][4], digest),
                ).fetchone()
        except sqlite3.Error:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
    if not archive_rows and not version and not batches:
        raise HTTPException(404, "UNKNOWN_EVIDENCE")
    # Rights gate on every branch (archive, versions, batches).
    _rights_check(
        *[row[0] for row in archive_rows],
        version[0] if version else None,
        *[row[3] for row in batches],
    )
    identities = [
        {"dataset": row[3], "identity": row[4]} for row in archive_rows
    ] + [
        {
            "dataset": "market",
            "provider": row[0],
            "kind": row[1],
            "partition": row[2],
        }
        for row in batches
    ]
    if archive_rows:
        source, first, raw, dataset, key = archive_rows[0]
    elif version:
        source, first, raw = version
        dataset, key = "market", None
    else:
        source, first = batches[0][3], batches[0][4]
        dataset, key = "market", None
        raw = None
    if raw is not None:
        require(sha(raw) == digest)
    if version is not None:
        require(sha(version[2]) == digest)
        if raw is None:
            raw = version[2]
    require(raw is not None)
    normalizer = None
    retrieved_at = None
    revision = None
    if snapshot_meta:
        normalizer, retrieved_at, revision = snapshot_meta
    if normalizer is None and batches:
        normalizer = batches[0][5]
        revision = batches[0][6]
    all_sources = sorted(
        {
            url
            for url in (
                [row[0] for row in archive_rows]
                + ([version[0]] if version else [])
                + [row[3] for row in batches]
            )
            if isinstance(url, str) and url
        }
    )
    result = {
        "sha256": digest,
        "content_sha256": digest,
        "source": source,
        "source_url": source,
        "sources": all_sources,
        "first_stored_at": first,
        "retrieved_at": retrieved_at,
        "retrieved_at_missing_reason": (
            None if retrieved_at else "retrieval_time_not_recorded"
        ),
        "source_last_available": first,
        "missing_reason": None,
        "source_revision": revision,
        "bytes": len(raw),
        "dataset": dataset,
        "identity": key,
        "identities": identities,
        "verified": True,
        "verification": VERIFICATION,
        "normalizer": normalizer or LEGACY_NORMALIZER,
        **licence_fields(source),
    }
    if batches:
        # One digest can back several partitions; completeness is
        # the aggregate over all of them, never just the first.
        # A verified row with a NULL complete flag is a legacy row
        # (migration defaults it to complete, as check_partitions
        # reads it); no verified row at all is unknown. Rejected
        # rows recorded in either place make a partition incomplete.
        incomplete = []
        unknown = False
        total_rejected = 0
        count_maps = []  # whole fields; merge keeps examples
        for row in batches:
            rejected = max(row[8] or 0, row[10] or 0)
            total_rejected += rejected
            fields = reject_reason_fields(
                reject_reasons_by_partition.get(
                    (row[0], row[1], row[2]), []
                ),
                rejected,
            )
            count_maps.append(fields)
            if row[9] is None:
                unknown = True
                continue
            complete = True if row[7] is None else bool(row[7])
            if not complete or rejected:
                incomplete.append(
                    {
                        "provider": row[0],
                        "kind": row[1],
                        "partition": row[2],
                        "rejected": rejected,
                        **fields,
                        "completeness_layers": {
                            "verification": {
                                "complete": row[9] == digest,
                                "verified": True,
                                "digest_match": row[9] == digest,
                            },
                            "partition": {
                                "complete": bool(
                                    complete and not rejected
                                ),
                                "rejected": rejected,
                                **fields,
                            },
                        },
                        "reason": "partition_incomplete",
                    }
                )
        result["rejected"] = total_rejected
        result.update(merge_reject_reason_counts(count_maps))
        layers = {
            "verification": {
                "complete": not unknown,
                "reason": (
                    "no partition completeness record"
                    if unknown
                    else "partition digest verified"
                ),
            },
            "partition": {
                "complete": not incomplete and not total_rejected,
                "rejected": total_rejected,
                "reject_reasons": result["reject_reasons"],
                "reject_reason_counts": result[
                    "reject_reason_counts"
                ],
                "reject_reason_records": result[
                    "reject_reason_records"
                ],
            },
        }
        if incomplete:
            result["complete"] = False
            result["completeness"] = completeness_fields(
                False,
                incomplete,
                "partition certified incomplete; rejected rows excluded",
                layers=layers,
            )
        elif unknown:
            result["completeness"] = completeness_fields(
                None,
                reason="no partition completeness record for this receipt",
                layers=layers,
            )
        else:
            result["complete"] = True
            result["completeness"] = completeness_fields(
                True, layers=layers
            )
    else:
        # Snapshot receipt (e.g. funds): quarantined records make
        # the served rest incomplete with stated reasons.
        quarantine = []
        if archive_rows:
            try:
                _data, quarantine = parse_with_quarantine(
                    dataset, key, raw
                )
            except Exception:
                quarantine = []
        if quarantine:
            fields = reject_reason_fields(
                [{"code": reason, "example": f"row:{locator}"}
                 for locator, reason in quarantine]
            )
            result["complete"] = False
            result["rejected"] = len(quarantine)
            result.update(fields)
            result["missing_reason"] = "quarantined_records_excluded"
            result["completeness"] = completeness_fields(
                False,
                [
                    {
                        "provider": "sec",
                        "kind": dataset,
                        "partition": key,
                        "rejected": len(quarantine),
                        **fields,
                        "reason": "quarantined_records_excluded",
                    }
                ],
                "quarantined records excluded; served rest is "
                "incomplete",
                layers={
                    "snapshot_integrity": {"complete": True},
                    "record_quarantine": {
                        "complete": False,
                        "rejected": len(quarantine),
                        **fields,
                    },
                },
            )
        else:
            result["completeness"] = completeness_fields(
                None,
                reason="no partition completeness record for this receipt",
            )
    host = _hostname(source)
    if host == "dolthub.com" or host.endswith(".dolthub.com"):
        result["pages"] = _dolt_pages(raw)
    return result


def _dolt_pages(raw):
    try:
        bundle = json.loads(raw)
    except Exception:
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    if not isinstance(bundle, dict) or not isinstance(bundle.get("pages"), list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    pages = []
    for page in bundle["pages"]:
        if (
            not isinstance(page, dict)
            or not isinstance(page.get("response"), str)
            or not isinstance(page.get("sha256"), str)
            or not isinstance(page.get("url"), str)
        ):
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        require(sha(page["response"].encode()) == page["sha256"])
        pages.append({"source": page["url"], "sha256": page["sha256"]})
    return pages


def _escape_pointer(segment):
    return str(segment).replace("~", "~0").replace("/", "~1")


def sec_facts(doc, taxonomy, tag, unit):
    try:
        root = doc["data"]
        values = root["facts"][taxonomy][tag]["units"][unit]
    except (KeyError, TypeError):
        raise HTTPException(404, "UNREPORTED_CONCEPT_OR_UNIT")
    if not isinstance(values, list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    evidence = doc.get("evidence", {})
    normalizer = evidence.get("normalizer") or LEGACY_NORMALIZER
    dataset = evidence.get("dataset", "facts")
    identity = evidence.get("identity")
    items = []
    for i, r in enumerate(values):
        if not isinstance(r, dict):
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        acc = r.get("accn")
        valid_acc = isinstance(acc, str) and bool(ACCESSION_RE.fullmatch(acc))
        path = "/facts/{}/{}/units/{}/{}".format(
            _escape_pointer(taxonomy),
            _escape_pointer(tag),
            _escape_pointer(unit),
            i,
        )
        filing = None
        if valid_acc:
            try:
                cik = int(root["cik"])
            except (KeyError, TypeError, ValueError):
                cik = None
            if cik is not None and cik > 0:
                filing = (
                    f"https://www.sec.gov/Archives/edgar/data/{cik}/"
                    f"{acc.replace('-', '')}/{acc}-index.html"
                )

        def _valid_day(value):
            if not isinstance(value, str):
                return False
            try:
                date.fromisoformat(value)
                return True
            except ValueError:
                return False

        val = r.get("val")
        traceable = bool(
            valid_acc
            and filing
            and _valid_day(r.get("filed"))
            and _valid_day(r.get("end"))
            and isinstance(val, (int, float))
            and not isinstance(val, bool)
        )
        items.append(
            {
                "fact": r,
                "unit": unit,
                "pointer": path,
                "receipt": evidence.get("source_receipt"),
                "id": fingerprint(
                    [dataset, identity, normalizer, doc["source_sha256"], path, r]
                ),
                "filing": filing,
                "traceable": traceable,
            }
        )
    untraceable = sum(1 for item in items if not item["traceable"])
    return {
        "concept": tag,
        "taxonomy": taxonomy,
        "source": doc["source"],
        "source_url": doc.get("source_url") or doc["source"],
        "sources": doc.get("sources") or [doc["source"]],
        "retrieved_at": doc["retrieved_at"],
        "retrieved_at_missing_reason": doc.get("retrieved_at_missing_reason"),
        "stored_at": doc.get("stored_at"),
        "source_last_available": doc.get("stored_at"),
        "source_sha256": doc.get("source_sha256"),
        "content_sha256": doc.get("source_sha256"),
        "completeness": completeness_fields(
            untraceable == 0,
            reason=None
            if untraceable == 0
            else f"{untraceable} fact(s) not traceable to a filing",
        ),
        "missing_reason": None if items else "concept_reported_with_no_values",
        **licence_fields(doc.get("source")),
        "data": items,
    }


def market_record(row):
    """Build one market record.

    row is (payload, source, digest, stamp, provider, partition, kind)
    optionally followed by (normalizer, complete, source_revision).
    A short row means the caller did not read stored metadata; the
    current normalizer is stamped for compatibility. An explicit None
    normalizer means a pre-migration row and stamps the legacy label.
    """
    payload, source, digest, stamp, provider, partition, kind = row[:7]
    normalizer = row[7] if len(row) > 7 else RULES
    complete = row[8] if len(row) > 8 else None
    revision = row[9] if len(row) > 9 else None
    try:
        r = json.loads(payload)
    except Exception:
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    if not isinstance(r, dict) or "symbol" not in r or "date" not in r:
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    locator = {
        "symbol": r["symbol"],
        "date": r["date"],
        "kind": kind,
        "partition": partition,
    }
    if "source_row" in r:
        locator["row"] = r["source_row"]
    if "source_page" in r:
        locator["page"] = r["source_page"]
    if "source_id" in r:
        locator["id"] = r["source_id"]
    if kind == "prices":
        # The partition provider is authoritative for the row (a
        # payload provider field never relabels it), and the
        # adjustment-basis stamp follows that provider.
        surfaced = surface_price_fields({**r, "provider": provider})
    else:
        surfaced = dict(r)
    if kind != "prices":
        surfaced.setdefault("missing_reason", None)
    record = {
        **surfaced,
        "provider": provider,
        "source": source,
        "source_url": source,
        "digest": digest,
        "content_sha256": digest,
        "retrieved_at": stamp,
        "stored_at": stamp,
        "source_revision": revision,
        **licence_fields(source, provider),
        "evidence": {
            "receipt": pointer(digest),
            "locator": locator,
            "normalizer": normalizer or LEGACY_NORMALIZER,
            "id": fingerprint(
                [
                    "market",
                    provider,
                    kind,
                    partition,
                    normalizer or LEGACY_NORMALIZER,
                    digest,
                    locator,
                    r,
                ]
            ),
            "verification": VERIFICATION,
            "rights": "academic/research only, display rights not inferred",
            "usage_scope": usage_scope(),
            "display_rights": display_rights_for(source, provider),
            "valuation_eligible": False,
        },
    }
    if complete is not None:
        record["complete"] = bool(complete)
        record["evidence"]["complete"] = bool(complete)
        record["completeness"] = completeness_fields(
            bool(complete),
            reason=None
            if complete
            else "partition certified incomplete; rejected rows excluded",
        )
    else:
        record["completeness"] = completeness_fields(
            None, reason="partition completeness not recorded for this row"
        )
    return record


def check_partitions(db, partition_keys):
    """Per-partition certification status for specific partitions.

    Returns {(provider, kind, partition): {exists, verified,
    digest_match, complete, rejected, reject_reasons,
    reject_reason_counts, reject_reason_records,
    completeness_layers, digest}}.
    Two-layer completeness: layer 1 verification (exists /
    verified / digest_match), layer 2 partition certification
    (complete flag + rejected rows with reasons); ``complete``
    is only true when both layers pass. Never raises for a
    missing/mismatched partition; callers decide (read paths 503 on
    unverified or digest-mismatched contributing partitions, and flag
    incomplete ones). This replaces the old all-provider certified()
    coupling where one stale partition broke every query.
    """
    result = {}
    try:
        batch_columns = table_columns(db, "batches")
        verified_columns = table_columns(db, "verified_batches")
        rejects_columns = table_columns(db, "rejects")
    except sqlite3.Error:
        batch_columns = verified_columns = rejects_columns = set()
    for key in partition_keys:
        provider, kind, partition = key
        entry = {
            "exists": False,
            "verified": False,
            "digest_match": False,
            "complete": False,
            "rejected": 0,
            "reject_reasons": [],
            "reject_reason_counts": {},
            "reject_reason_records": [],
            "digest": None,
        }
        recorded_reasons = []
        if batch_columns:
            try:
                batch = db.execute(
                    "SELECT digest FROM batches "
                    "WHERE provider=? AND kind=? AND partition=?",
                    key,
                ).fetchone()
                if batch:
                    entry["exists"] = True
                    entry["digest"] = batch[0]
                    if verified_columns:
                        complete = (
                            "complete" if "complete" in verified_columns else "NULL"
                        )
                        rejected = (
                            "rejected" if "rejected" in verified_columns else "NULL"
                        )
                        verified = db.execute(
                            f"SELECT digest,{complete},{rejected} "
                            "FROM verified_batches "
                            "WHERE provider=? AND kind=? AND partition=?",
                            key,
                        ).fetchone()
                        if verified:
                            entry["verified"] = True
                            entry["digest_match"] = verified[0] == batch[0]
                            # Legacy rows predate the completeness flag;
                            # migration defaults them to complete.
                            entry["complete"] = (
                                True if verified[1] is None else bool(verified[1])
                            )
                            entry["rejected"] = verified[2] or 0
                    if rejects_columns:
                        # Rejected rows recorded in the rejects table
                        # count even when a legacy/manual verified row
                        # claims complete with rejected=0; universe
                        # audit has always counted them this way.
                        # Reasons come from the same rows, so counts
                        # stay consistent with the rejected total.
                        reason_expr = (
                            "reason" if "reason" in rejects_columns
                            else "NULL"
                        )
                        day_expr = (
                            "min(day)" if "day" in rejects_columns
                            else "NULL"
                        )
                        recorded_total = 0
                        for reason, count, example in db.execute(
                            f"SELECT {reason_expr},count(*),{day_expr} "
                            "FROM rejects "
                            "WHERE provider=? AND kind=? AND partition=? "
                            f"GROUP BY {reason_expr}",
                            key,
                        ):
                            recorded_total += count
                            recorded_reasons.append({
                                "code": reason,
                                "count": count,
                                # day is a date (market) or a
                                # row:<locator> (snapshot quarantine):
                                # a safe locator, never payload.
                                "example": example,
                            })
                        entry["rejected"] = max(
                            entry["rejected"], recorded_total
                        )
                    if entry["rejected"]:
                        entry["complete"] = False
            except sqlite3.Error:
                raise HTTPException(503, "EVIDENCE_MISMATCH")
        entry.update(
            reject_reason_fields(recorded_reasons, entry["rejected"])
        )
        verification_complete = bool(
            entry["exists"]
            and entry["verified"]
            and entry["digest_match"]
        )
        partition_complete = bool(
            entry["complete"] and not entry["rejected"]
        )
        entry["completeness_layers"] = {
            "verification": {
                "complete": verification_complete,
                "exists": entry["exists"],
                "verified": entry["verified"],
                "digest_match": entry["digest_match"],
            },
            "partition": {
                "complete": partition_complete,
                "rejected": entry["rejected"],
                "reject_reasons": entry["reject_reasons"],
                "reject_reason_counts": entry[
                    "reject_reason_counts"
                ],
                "reject_reason_records": entry[
                    "reject_reason_records"
                ],
            },
        }
        # Overall complete requires both layers; a verified but
        # rejected-row partition and an unverified partition are
        # both incomplete, for different stated reasons.
        entry["complete"] = bool(
            verification_complete and partition_complete
        )
        result[(provider, kind, partition)] = entry
    return result


def certified(db, names):
    """Deprecated shim: checks nothing global.

    The old behaviour verified every batch of the named providers, so
    one stale partition 503'd every market query. Use
    check_partitions() for the partitions actually contributing rows.
    Kept only so stale callers do not crash; do not use in new code.
    """
    return None


def all_observations(symbol, kind, start, end, provider=None, limit=None, offset=0):
    """Return (rows, total, meta) for one symbol/kind/period.

    The provider must be pinned explicitly by the caller: there is
    no default, and "combined" (an explicit merge of
    COMBINED_PROVIDERS, rows kept per-provider) is only read when
    requested by name. Pagination is applied in SQL. meta carries
    completeness for the whole query, not just the returned page:
    {"complete": bool, "incomplete_partitions": [...],
    "provider": ..., "providers_included": [...]}. Contributing
    partitions that are unverified or digest-mismatched 503; verified
    but incomplete partitions are flagged in meta (the API layer
    rejects them by default; see include_incomplete).
    """
    if provider not in PROVIDERS:
        raise ValueError(
            "provider must be pinned explicitly to one of: "
            + ", ".join(PROVIDERS)
        )
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    if offset > 10**9:
        raise ValueError("offset too large")
    if limit is not None and (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or limit < 1
        or limit > 100000
    ):
        raise ValueError("limit must be an integer in 1..100000")
    names = providers_included(provider)
    if provider == "massive" and os.getenv("MASSIVE_DISPLAY_AUTHORIZED") != "yes":
        raise HTTPException(403, "DISPLAY_RIGHTS_REQUIRED")
    meta = {
        "complete": True,
        "incomplete_partitions": [],
        "rejected": 0,
        "reject_reasons": [],
        "reject_reason_counts": {},
        "reject_reason_records": [],
        "missing_reason": "no_observations_for_provider_in_range",
        "provider": provider,
        "providers_included": list(names),
    }
    db = _readonly()
    if db is None:
        return [], 0, meta
    clause = (
        " AND o.kind='prices'"
        if kind == "prices"
        else " AND o.kind IN ('splits','dividends','actions')"
    )
    where = (
        "o.symbol=? AND o.day BETWEEN ? AND ? AND o.provider IN ("
        + ",".join("?" for _ in names)
        + ")"
        + clause
    )
    params = (symbol, start, end, *names)
    with db:
        try:
            if not table_columns(db, "observations") or not table_columns(
                db, "batches"
            ):
                return [], 0, meta
            batch_columns = table_columns(db, "batches")
            verified_columns = table_columns(db, "verified_batches")
            complete_expr = (
                "v.complete" if "complete" in verified_columns else "NULL"
            )
            verified_join = (
                "LEFT JOIN verified_batches v USING(provider,kind,partition)"
                if verified_columns
                else ""
            )
            total = db.execute(
                "SELECT count(*) FROM observations o JOIN batches b "
                "USING(provider,kind,partition) WHERE " + where,
                params,
            ).fetchone()[0]
            sql = f"""SELECT o.payload,b.source,b.digest,b.observed,o.provider,
                o.partition,o.kind,
                {_col(batch_columns, "b", "normalizer")},{complete_expr},
                {_col(batch_columns, "b", "source_revision")},o.symbol,o.day
                FROM observations o JOIN batches b USING(provider,kind,partition)
                {verified_join}
                WHERE {where}
                ORDER BY o.day,o.provider,o.kind,o.payload"""
            if limit is not None:
                rows = db.execute(
                    sql + " LIMIT ? OFFSET ?", (*params, limit, offset)
                ).fetchall()
            elif offset:
                rows = db.execute(
                    sql + " LIMIT -1 OFFSET ?", (*params, offset)
                ).fetchall()
            else:
                rows = db.execute(sql, params).fetchall()
            # Completeness covers every partition matching the query,
            # not only the returned page: an incomplete partition on
            # a later page must not make page 1 look complete.
            all_keys = sorted(
                {
                    tuple(r)
                    for r in db.execute(
                        "SELECT DISTINCT o.provider,o.kind,o.partition "
                        "FROM observations o JOIN batches b "
                        "USING(provider,kind,partition) WHERE " + where,
                        params,
                    )
                }
            )
            all_status = check_partitions(db, all_keys)
            for key in all_keys:
                entry = all_status[key]
                verified_ok = (
                    entry["exists"]
                    and entry["verified"]
                    and entry["digest_match"]
                )
                if verified_ok and entry["complete"]:
                    continue
                meta["complete"] = False
                meta["incomplete_partitions"].append(
                    {
                        "provider": key[0],
                        "kind": key[1],
                        "partition": key[2],
                        "rejected": entry["rejected"],
                        **normalize_reject_fields(entry),
                        "completeness_layers": entry.get(
                            "completeness_layers"
                        ),
                        "reason": (
                            "partition_incomplete"
                            if verified_ok
                            else "partition_unverified"
                        ),
                    }
                )
            contributing = sorted({(r[4], r[6], r[5]) for r in rows})
            status = check_partitions(db, contributing)
            for key in contributing:
                entry = status[key]
                # Missing verification (e.g. payload tamper fired the
                # invalidate trigger) or digest mismatch: do not serve.
                require(entry["exists"] and entry["verified"] and entry["digest_match"])
                # Raw bytes: versions by digest, legacy batches.raw fallback.
                raw = None
                if table_columns(db, "versions"):
                    found = db.execute(
                        "SELECT raw FROM versions WHERE digest=?",
                        (entry["digest"],),
                    ).fetchone()
                    raw = found[0] if found else None
                if raw is None:
                    found = db.execute(
                        "SELECT raw FROM batches WHERE provider=? AND kind=? "
                        "AND partition=?",
                        key,
                    ).fetchone()
                    raw = found[0] if found and found[0] else None
                require(raw is not None and sha(raw) == entry["digest"])
                _verify_partition_rows(db, key, rows)
        except HTTPException:
            raise
        except sqlite3.Error:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
    _rights_check(*{row[1] for row in rows})
    records = []
    for row in rows:
        payload = row[0]
        try:
            parsed = json.loads(payload)
        except Exception:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        # Payload must be the row the index claims it is, even when
        # paginated (full checksum check needs the whole partition).
        require(
            isinstance(parsed, dict)
            and parsed.get("symbol") == row[10] == symbol
            and parsed.get("date") == row[11]
            and start <= row[11] <= end
        )
        # Per-row completeness is the partition status check_partitions
        # computed (legacy NULL defaults, rejected rows downgrade),
        # not the raw stored flag, so rows and meta never disagree.
        entry = status.get((row[4], row[6], row[5])) or {}
        record_row = (*row[:8], entry.get("complete"), row[9])
        records.append(market_record(record_row))
    meta["rejected"] = sum(
        item["rejected"] for item in meta["incomplete_partitions"]
    )
    meta.update(
        merge_reject_reason_counts(meta["incomplete_partitions"])
    )
    meta["missing_reason"] = (
        "no_observations_for_provider_in_range" if not total else None
    )
    return records, total, meta


def _verify_partition_rows(db, key, fetched_rows):
    """Count + (when the whole partition was fetched) checksum check."""
    verified = db.execute(
        "SELECT normalized,n FROM verified_batches "
        "WHERE provider=? AND kind=? AND partition=?",
        key,
    ).fetchone()
    require(verified is not None)
    stored_count = db.execute(
        "SELECT count(*) FROM observations "
        "WHERE provider=? AND kind=? AND partition=?",
        key,
    ).fetchone()[0]
    require(stored_count == verified[1])
    mine = [r for r in fetched_rows if (r[4], r[6], r[5]) == key]
    if len(mine) == stored_count:
        try:
            payloads = [json.loads(r[0]) for r in mine]
            values = sorted(
                json.dumps(p, sort_keys=True, allow_nan=False) for p in payloads
            )
        except Exception:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        require(
            hashlib.sha256(json.dumps(values).encode()).hexdigest() == verified[0]
        )
