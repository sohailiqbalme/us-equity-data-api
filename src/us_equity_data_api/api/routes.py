"""Read-only HTTP API over the locally ingested snapshots.

Startup (lifespan) is the only place schema DDL runs. Every read
endpoint, including /healthz, uses a read-only connection and never
creates the database file or tables. A missing database or missing
tables answer a clean 503, not a 500.
"""

import asyncio
import hashlib
import inspect
import logging
import os
import re
import secrets
import sqlite3
import time
from collections import Counter, defaultdict, deque
from contextlib import asynccontextmanager, closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path as FsPath
from typing import Literal
from urllib.parse import quote, urlparse

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi import Path as PathParam
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse

from us_equity_data_api.collectors import peers_universe
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api import scheduler
from us_equity_data_api.version import __version__
from us_equity_data_api.collectors import market
from us_equity_data_api.api import provenance
from us_equity_data_api.collectors.market import ATTR
from us_equity_data_api.api.provenance import (
    NO_LIVE_USE_BOUNDARY,
    USAGE_SCOPE_DEFAULT,
    USAGE_SCOPES_ALLOWED,
    all_observations,
    completeness_fields,
    display_rights_for,
    fingerprint,
    licence_fields,
    providers_included,
    receipt,
    sec_facts,
    surface_price_fields,
)
from us_equity_data_api.api.provenance import verified_read as read
from us_equity_data_api.collectors.reconcile import reconcile
from us_equity_data_api.collectors.statement_facts import (
    STATEMENT_CONCEPTS,
    STATEMENT_SLOTS,
    annual_cost_of_revenue_selections,
    shares_outstanding as _shares_outstanding,
    statement_concept_objects,
    statement_slots,
)
from us_equity_data_api.collectors.universe import audit

log = logging.getLogger(__name__)

MAX_OFFSET = 100000
MARKET_MAX_DAYS = 14600
COMBINE_MAX_DAYS = 3660
DATASETS = {
    "directory",
    "submissions",
    "submissions-archive",
    "facts",
    "treasury",
    "listings",
    "notices",
    "macro",
    "news",
    "funds",
    "insiders",
    "holdings",
    "exposure",
    "prices",
    "actions",
    "signals",
    "finra",
}


def _ensure_schema():
    """Create schema once at startup; never per request."""
    ensure = getattr(ingest, "ensure_schema", None)
    if callable(ensure):
        result = ensure()
        if hasattr(result, "close"):
            result.close()
    else:  # older core: connect() runs the ingest DDL
        with closing(ingest.connect()):
            pass
    ensure_market = getattr(market, "ensure_schema", None)
    if callable(ensure_market):
        result = ensure_market()
        if hasattr(result, "close"):
            result.close()
    elif callable(getattr(market, "init", None)):
        with closing(ingest.connect()) as db:
            market.init(db)
            db.commit()


@asynccontextmanager
async def lifespan(_app):
    try:
        _ensure_schema()
    except Exception:  # noqa: BLE001 - healthz/reads report 503 instead
        log.exception("schema setup failed; serving 503 until fixed")
    yield


API_DESCRIPTION = (
    "Read-only US equity reference, filings and market data with "
    "per-response provenance (source_url/sources, retrieved_at, "
    "freshness, completeness, content hash).\n\n"
    "Provider pinning: market reads require an explicit provider "
    "parameter; there is no silent default. provider=combined is an "
    "explicit opt-in merge of the providers listed in "
    "providers_included, with each row keeping its own provider; "
    "rows are never silently merged or deduplicated across "
    "providers. Incomplete partitions are rejected by default with "
    "409 INCOMPLETE_PARTITIONS; pass include_incomplete=true to "
    "receive the rows flagged complete=false instead.\n\n"
    "CIK-first contract: /v1/companies/{cik}/... mirrors the symbol "
    "routes (facts, submissions, profile, prices, corporate-actions, "
    "filings, bundle); /v1/companies is the paginated directory. "
    "Symbol routes include the resolved CIK and instrument_id. An "
    "ambiguous symbol/share class is 409 AMBIGUOUS_SYMBOL with a "
    "candidates list, never a silent pick. Price rows are "
    "identity-joined from directory/listings (currency, "
    "exchange_mic, instrument_id, share_class, cik); unenrichable "
    "rows carry identity_complete=false with "
    "identity_missing_reason and are never relabelled.\n\n"
    "Licence scope: academic purposes, not production. "
    "usage_scope=academic by default (allowed: academic, research, "
    "internal); live_use_allowed=false and "
    "valuation_eligible=false in every response. No production "
    "use is claimed or granted. " + NO_LIVE_USE_BOUNDARY
)

app = FastAPI(
    title="US Equity Data API",
    version=__version__,
    description=API_DESCRIPTION,
    lifespan=lifespan,
)


# --------------------------------------------------------------------------
# Connections and rights helpers
# --------------------------------------------------------------------------


def _connect(readonly=True):
    """Read-only connection for reads; no DDL, no file creation."""
    if not readonly:
        return ingest.connect()
    params = inspect.signature(ingest.connect).parameters
    if "readonly" in params or any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
    ):
        return ingest.connect(readonly=True)
    # Older core without readonly support: open the file read-only
    # ourselves rather than letting connect() run DDL / create it.
    path = getattr(ingest, "DB", None)
    if path is None or not FsPath(path).exists():
        raise FileNotFoundError("database does not exist")
    uri = "file:" + quote(str(path)) + "?mode=ro"
    return sqlite3.connect(uri, uri=True, timeout=10)


def _is_massive_source(source):
    if not isinstance(source, str) or not source:
        return False
    host = urlparse(source).hostname
    if host is None:
        host = urlparse("//" + source).hostname
    return (host or "").lower() == "api.massive.com"


def _massive_authorized():
    return os.getenv("MASSIVE_DISPLAY_AUTHORIZED") == "yes"


def _check_source_rights(source):
    if _is_massive_source(source) and not _massive_authorized():
        raise HTTPException(403, "DISPLAY_RIGHTS_REQUIRED")


def _require_tables(names=()):
    """Missing DB/tables is a clean 503, never a 404/500 from core."""
    try:
        with closing(_connect(readonly=True)) as db:
            if names:
                found = {
                    r[0]
                    for r in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                if not set(names) <= found:
                    raise HTTPException(503, "DATABASE_UNAVAILABLE")
    except HTTPException:
        raise
    except (FileNotFoundError, sqlite3.Error):
        raise HTTPException(503, "DATABASE_UNAVAILABLE")


def _read(kind, key):
    _require_tables(("snapshots", "archive"))
    doc = read(kind, key)
    if not isinstance(doc, dict):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    # Core verified_read is rights-checked; this is defence in depth so
    # the gate also holds if a snapshot source slips past core.
    _check_source_rights(doc.get("source"))
    return doc


def _attribution(rows):
    providers = sorted(
        {r["provider"] for r in rows if isinstance(r, dict) and isinstance(r.get("provider"), str)}
    )
    attributions = list(providers)
    if "archive" in providers:
        attributions.append(ATTR)
    return providers, attributions


ProviderParam = Literal[
    "archive", "massive", "apple", "dolt", "twelvedata", "combined"
]
PROVIDER_DESCRIPTION = (
    "Required, pinned explicitly: no provider is chosen silently. "
    "combined is an explicit opt-in merge of providers_included "
    "(archive, dolt, apple, plus massive only when display "
    "authorization is asserted); each row keeps its own provider "
    "and rows are not deduplicated across providers."
)
INCLUDE_INCOMPLETE_DESCRIPTION = (
    "Incomplete partitions are rejected by default (409 "
    "INCOMPLETE_PARTITIONS). Set true to receive the rows anyway, "
    "flagged complete=false with incomplete_partitions listed."
)


def _provider_semantics(provider):
    if provider == "combined":
        return (
            "explicit combined read: rows from every provider in "
            "providers_included, each row labelled with its own "
            "provider; no cross-provider deduplication or selection"
        )
    return f"pinned single-provider read: only {provider} rows"


def _reject_incomplete(complete, incomplete_partitions, include_incomplete,
                       missing_reason=None):
    """Incomplete-partition contract: reject unless explicitly opted in."""
    if complete or include_incomplete:
        return
    raise HTTPException(
        409,
        {
            "code": "INCOMPLETE_PARTITIONS",
            "message": (
                "one or more partitions matching this query are "
                "incomplete; rows are withheld by default"
            ),
            "missing_reason": missing_reason,
            "incomplete_partitions": incomplete_partitions,
            "hint": (
                "retry with include_incomplete=true to receive the "
                "rows flagged complete=false"
            ),
        },
    )


def _unknown_freshness(reason):
    return {
        "status": "unknown",
        "age_seconds": None,
        "stale": None,
        "max_age_seconds": None,
        "last_success": None,
        "reason": reason,
    }


def _enrich_doc(doc, kind, key=None, complete=None, completeness_reason=None):
    """Add the provenance/licence envelope to a snapshot document."""
    if not isinstance(doc, dict):
        return doc
    source = doc.get("source")
    doc.setdefault("source_url", source)
    doc.setdefault("sources", [source] if source else [])
    doc.setdefault("content_sha256", doc.get("source_sha256"))
    doc.setdefault("missing_reason", None)
    doc.setdefault("source_last_available", doc.get("stored_at"))
    if "freshness" not in doc:
        doc["freshness"] = _freshness_block(
            kind,
            doc.get("stored_at"),
            _job_status(kind, key) if key is not None else None,
        )
    doc["stale"] = doc["freshness"].get("stale")
    if any(
        key in doc
        for key in (
            "reject_records", "reject_reasons",
            "reject_reason_counts", "reject_reason_records",
            "rejects", "quarantine",
        )
    ):
        doc.update(_reject_fields(doc))
        _normalize_reject_surfaces(doc.get("completeness"))
    if key is not None:
        # A failed source-unavailable refresh is visible on the
        # data response itself, not only in collector exit/status.
        record = _source_unavailable(
            kind, key, last_success=doc.get("stored_at")
        )
        doc["source_unavailable"] = record
        doc["source_unavailable_reason"] = (
            record["reason"] if record else None
        )
    if complete is not None or "completeness" not in doc:
        doc["completeness"] = completeness_fields(
            complete, reason=completeness_reason
        )
    for field, value in licence_fields(source).items():
        doc.setdefault(field, value)
    return doc


def _envelope(
    *,
    source_url=None,
    sources=None,
    retrieved_at=None,
    freshness=None,
    complete=None,
    incomplete_partitions=None,
    completeness_reason=None,
    content_sha256=None,
    hash_scope=None,
    missing_reason=None,
    source_last_available=None,
    provider=None,
    completeness_layers=None,
):
    """Provenance/licence envelope fields shared by data responses."""
    sources = sources if sources is not None else (
        [source_url] if source_url else []
    )
    envelope = {
        "source_url": source_url,
        "sources": sources,
        "retrieved_at": retrieved_at,
        "retrieved_at_missing_reason": (
            None if retrieved_at else "retrieval_time_not_recorded"
        ),
        "freshness": freshness or _unknown_freshness("not_recorded"),
        "completeness": completeness_fields(
            complete, incomplete_partitions, completeness_reason,
            layers=completeness_layers,
        ),
        "content_sha256": content_sha256,
        "missing_reason": missing_reason,
        "source_last_available": source_last_available,
        "source_last_available_missing_reason": (
            None if source_last_available else "not_recorded_by_source"
        ),
        **licence_fields(source_url, provider),
    }
    if hash_scope:
        envelope["content_hash_scope"] = hash_scope
    envelope["stale"] = envelope["freshness"].get("stale")
    return envelope


def _row_sources(rows):
    return sorted(
        {
            r.get("source_url") or r.get("source")
            for r in rows
            if isinstance(r, dict) and (r.get("source_url") or r.get("source"))
        }
    )


def _max_stamp(rows, field="retrieved_at"):
    stamps = [
        r[field]
        for r in rows
        if isinstance(r, dict) and isinstance(r.get(field), str) and r[field]
    ]
    return max(stamps) if stamps else None


def _observations(symbol, kind, start, end, provider, limit, offset):
    """Call core all_observations, normalising old/new return shapes.

    New core: all_observations(..., provider, limit, offset) ->
    (rows, total, {"complete": bool, "incomplete_partitions": [...]}),
    paginated in SQL. Older core returns the full list; slice here.
    """
    func = all_observations
    params = inspect.signature(func).parameters
    if "limit" in params or any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
    ):
        result = func(symbol, kind, start, end, provider, limit=limit, offset=offset)
    else:
        result = func(symbol, kind, start, end, provider)
    if isinstance(result, tuple) and len(result) == 3:
        rows, total, meta = result
        if not isinstance(rows, list) or not isinstance(total, int):
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        meta = meta if isinstance(meta, dict) else {}
        return rows, total, {
            "complete": bool(meta.get("complete", True)),
            "incomplete_partitions": _normalize_reject_surfaces(
                meta.get("incomplete_partitions") or []
            ),
            "rejected": meta.get("rejected", 0),
            **_reject_fields(meta),
            "missing_reason": meta.get("missing_reason"),
            "providers_included": meta.get("providers_included")
            or providers_included(provider),
        }
    if isinstance(result, list):
        return result[offset : offset + limit], len(result), {
            "complete": bool(result),
            "incomplete_partitions": [],
            "rejected": 0,
            **provenance.empty_reject_fields(),
            "missing_reason": (
                None if result
                else "no_observations_for_provider_in_range"
            ),
            "providers_included": providers_included(provider),
        }
    raise HTTPException(503, "EVIDENCE_MISMATCH")


# --------------------------------------------------------------------------
# Identity: directory + listings join (CIK-first contract)
#
# The SEC directory (ticker -> CIK, exchange name) and the Nasdaq
# Trader listings (symbol -> exchange code) are the only identity
# sources read here. Values are joined, never guessed: an unknown
# exchange stays a null MIC with a reason, share class is populated
# only where a stored listing/directory row states it, and a symbol
# mapping to more than one instrument (multiple CIKs, exchanges or
# share classes in the stored data) is ambiguous -- 409 with the
# candidate list, never a silent pick.
# --------------------------------------------------------------------------

_identity_cache = {}


def _norm_cik(value):
    """10-digit CIK string or None; never raises on stored data."""
    if isinstance(value, bool) or value is None:
        return None
    text = str(value).strip()
    if not text.isdigit() or int(text) <= 0 or len(text) > 10:
        return None
    return text.zfill(10)


def _valid_currency(value):
    return (
        value
        if isinstance(value, str) and re.fullmatch(r"[A-Z]{3}", value)
        else None
    )


def _valid_share_class(value):
    if (
        isinstance(value, str)
        and value.strip()
        and len(value.strip()) <= 16
        and not any(c.isspace() or ord(c) < 0x20 for c in value.strip())
    ):
        return value.strip()
    return None


def _share_class_evidence(row, *, from_security_name=False):
    """Stated share class for a directory/listings row, with source.

    An explicit stored share_class field wins (source recorded as
    stated_by_listing_or_directory). Otherwise, for listings rows
    only, the stated Security Name is parsed at read time
    (market.share_class_from_security_name): directory names are
    issuer names and state no class, submissions state no class
    title, and the symbol spelling is never used.
    """
    explicit = _valid_share_class(row.get("share_class"))
    if explicit:
        return {
            "share_class": explicit,
            "share_class_source": row.get("share_class_source")
            or "stated_by_listing_or_directory",
            "share_class_evidence": row.get("share_class_evidence"),
            "share_class_reason": None,
        }
    if from_security_name:
        return market.share_class_from_security_name(row.get("name"))
    return {
        "share_class": None,
        "share_class_source": None,
        "share_class_evidence": None,
        "share_class_reason": (
            "not_stated_by_source_not_inferred_from_symbol"
        ),
    }


def _identity_index():
    """Directory+listings index with provenance; missing inputs flagged.

    A snapshot that was never ingested (404) or a database without
    snapshot tables is recorded in ``missing`` so price reads can
    still serve rows flagged identity-incomplete instead of failing.
    Evidence mismatches and display-rights refusals propagate.
    """
    docs = {}
    missing = {}
    for kind, key in (
        ("directory", "US"),
        ("listings", "nasdaq"),
        ("listings", "other"),
    ):
        try:
            doc = _read(kind, key)
        except HTTPException as exc:
            if exc.status_code == 404 or (
                exc.status_code == 503
                and exc.detail == "DATABASE_UNAVAILABLE"
            ):
                missing[f"{kind}:{key}"] = (
                    "not_ingested"
                    if exc.status_code == 404
                    else "database_unavailable"
                )
                continue
            raise
        if not isinstance(doc.get("data"), list):
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        docs[(kind, key)] = doc
    cache_key = tuple(
        sorted(
            [(f"{k}:{i}", d.get("source_sha256")) for (k, i), d in docs.items()]
            + [(name, None) for name in missing]
        )
    )
    cached = _identity_cache.get(cache_key)
    if cached is not None:
        return cached
    by_ticker = defaultdict(list)
    by_cik = defaultdict(list)
    listings_by_symbol = defaultdict(list)
    directory_doc = docs.get(("directory", "US"))
    if directory_doc:
        for row in directory_doc["data"]:
            if not isinstance(row, dict):
                continue
            ticker = row.get("ticker")
            cik = _norm_cik(row.get("cik"))
            if not isinstance(ticker, str) or not ticker.strip() or not cik:
                continue
            entry = {
                "ticker": ticker.strip().upper(),
                "cik": cik,
                "name": row.get("name") if isinstance(row.get("name"), str) else None,
                "exchange": row.get("exchange")
                if isinstance(row.get("exchange"), str)
                else None,
                "currency": _valid_currency(row.get("currency")),
                **_share_class_evidence(row),
                "source": directory_doc.get("source"),
                "dataset": "directory:US",
            }
            by_ticker[entry["ticker"]].append(entry)
            by_cik[cik].append(entry)
    for key in ("nasdaq", "other"):
        doc = docs.get(("listings", key))
        if not doc:
            continue
        for row in doc["data"]:
            if not isinstance(row, dict):
                continue
            symbol = row.get("symbol") or row.get("ticker")
            if not isinstance(symbol, str) or not symbol.strip():
                continue
            exchange = (
                row.get("exchange_code") or row.get("exchange") or row.get("venue")
            )
            listings_by_symbol[symbol.strip().upper()].append(
                {
                    "ticker": symbol.strip().upper(),
                    "cik": _norm_cik(row.get("cik")),
                    "name": row.get("name")
                    if isinstance(row.get("name"), str)
                    else None,
                    "exchange": exchange if isinstance(exchange, str) else None,
                    "currency": _valid_currency(row.get("currency")),
                    **_share_class_evidence(row, from_security_name=True),
                    "etf": row.get("etf") if isinstance(row.get("etf"), bool) else None,
                    "source": doc.get("source"),
                    "dataset": f"listings:{key}",
                }
            )
    sources = sorted({d["source"] for d in docs.values() if d.get("source")})
    stamps = [
        d.get("retrieved_at") or d.get("stored_at")
        for d in docs.values()
        if d.get("retrieved_at") or d.get("stored_at")
    ]
    digests = {
        f"{kind}:{key}": doc.get("source_sha256")
        for (kind, key), doc in sorted(docs.items())
    }
    index = {
        "by_ticker": dict(by_ticker),
        "by_cik": dict(by_cik),
        "listings_by_symbol": dict(listings_by_symbol),
        "missing": missing,
        "provenance": {
            "sources": sources,
            "source_url": sources[0] if len(sources) == 1 else None,
            "retrieved_at": max(stamps) if stamps else None,
            "content_sha256": fingerprint(digests) if digests else None,
            "digests": digests,
            "missing": missing,
            "missing_reason": (
                None
                if not missing
                else "identity_inputs_not_ingested:"
                + ",".join(sorted(missing))
            ),
        },
    }
    _identity_cache.clear()
    _identity_cache[cache_key] = index
    return index


def _raw_candidate(symbol, row):
    exchange = row.get("exchange")
    return {
        "symbol": symbol,
        "ticker": symbol,
        "cik": row.get("cik"),
        "name": row.get("name"),
        "exchange": exchange,
        "exchange_mic": market.mic_for_exchange(exchange),
        "currency": row.get("currency"),
        "share_class": row.get("share_class"),
        "share_class_source": row.get("share_class_source"),
        "share_class_evidence": row.get("share_class_evidence"),
        "share_class_reason": row.get("share_class_reason"),
        "etf": row.get("etf"),
        "sources": [row["source"]] if row.get("source") else [],
        "source_datasets": [row["dataset"]] if row.get("dataset") else [],
    }


def _candidates_compatible(a, b):
    for field in ("cik", "exchange_mic", "currency", "share_class", "etf"):
        if a.get(field) is not None and b.get(field) is not None:
            if a[field] != b[field]:
                return False
    return True


def _finalize_candidate(candidate):
    out = dict(candidate)
    mic = out.get("exchange_mic")
    currency = out.get("currency")
    currency_basis = out.get("currency_basis") or (
        "stated_by_listing_or_directory" if currency else None
    )
    if currency is None and mic in market.US_MICS:
        # Same rule as market.instrument_identity: a known US listing
        # exchange implies USD; anything else stays null.
        currency, currency_basis = "USD", "us_listing_exchange"
    out["currency"] = currency
    out["currency_basis"] = currency_basis
    out["currency_reason"] = (
        None if currency else "not_reported_by_source"
    )
    out["exchange_mic_reason"] = (
        None
        if mic
        else "exchange_not_stated_or_unrecognized_in_directory_or_listings"
    )
    out["share_class_reason"] = (
        None
        if out.get("share_class")
        else out.get("share_class_reason")
        or "not_stated_by_source_not_inferred_from_symbol"
    )
    out["share_class_source"] = (
        (out.get("share_class_source")
         or "stated_by_listing_or_directory")
        if out.get("share_class") else None
    )
    out.setdefault("share_class_evidence", None)
    out["cik_reason"] = (
        None if out.get("cik") else "issuer_cik_not_stated_by_source"
    )
    out["instrument_id"] = (
        market.local_instrument_id(
            out["symbol"], mic, out.get("share_class")
        )
        if mic
        else None
    )
    out["instrument_id_basis"] = (
        "local:symbol+exchange_mic+share_class; not FIGI/ISIN/CUSIP"
    )
    out["instrument_id_missing_reason"] = (
        None if out["instrument_id"] else "exchange_mic_unknown"
    )
    missing_fields = [
        field
        for field in ("cik", "currency", "exchange_mic", "share_class", "instrument_id")
        if out.get(field) is None
    ]
    # identity_complete follows market.identity_completeness (exact
    # rule there): currency + MIC stated and share class stated or
    # explicitly unstated with reason. incomplete_for_valuation is
    # stricter: any unstated currency/MIC/share class. CIK/instrument
    # gaps are listed in identity_missing_fields as well.
    completeness = market.identity_completeness(out)
    out["identity_complete"] = completeness["identity_complete"]
    out["incomplete_for_valuation"] = (
        completeness["incomplete_for_valuation"]
    )
    out["valuation_missing_fields"] = completeness[
        "valuation_missing_fields"
    ]
    out["identity_missing_fields"] = missing_fields
    out["identity_missing_reason"] = (
        None
        if not missing_fields
        else "identity_incomplete:" + ",".join(missing_fields)
    )
    out["missing_reason"] = out["identity_missing_reason"]
    return out


def _candidate_instruments(symbol, index=None):
    """Distinct instruments stored data supports for one symbol.

    Directory and listing rows are merged only when exactly one
    existing candidate is compatible; a row compatible with several
    candidates (e.g. one listing, two CIKs) stays its own candidate
    rather than being silently attached to one of them.
    """
    symbol = symbol.strip().upper()
    index = index or _identity_index()
    raws = [
        _raw_candidate(symbol, row)
        for row in index["by_ticker"].get(symbol, [])
    ] + [
        _raw_candidate(symbol, row)
        for row in index["listings_by_symbol"].get(symbol, [])
    ]
    candidates = []
    for raw in raws:
        compatible = [c for c in candidates if _candidates_compatible(c, raw)]
        if len(compatible) == 1:
            target = compatible[0]
            for field in (
                "cik",
                "name",
                "exchange",
                "exchange_mic",
                "currency",
                "share_class",
                "share_class_source",
                "share_class_evidence",
                "etf",
            ):
                if target.get(field) is None and raw.get(field) is not None:
                    target[field] = raw[field]
            if not target.get("share_class") and raw.get(
                "share_class_reason"
            ) not in (None, "not_stated_by_source_not_inferred_from_symbol"):
                target["share_class_reason"] = raw["share_class_reason"]
                target["share_class_evidence"] = raw.get(
                    "share_class_evidence"
                )
            for field in ("sources", "source_datasets"):
                for value in raw[field]:
                    if value not in target[field]:
                        target[field].append(value)
        elif not any(
            all(c.get(f) == raw.get(f) for f in ("cik", "exchange_mic", "currency", "share_class", "etf"))
            for c in candidates
        ):
            candidates.append(raw)
    # A sole directory CIK for the symbol applies to all of its
    # listings; with several CIKs nothing is attributed.
    ciks = {c["cik"] for c in candidates if c.get("cik")}
    if len(ciks) == 1:
        sole = next(iter(ciks))
        for candidate in candidates:
            candidate["cik"] = candidate.get("cik") or sole
    finalized = [_finalize_candidate(c) for c in candidates]
    finalized.sort(
        key=lambda c: (
            c.get("cik") or "",
            c.get("exchange_mic") or "",
            c.get("share_class") or "",
            c.get("currency") or "",
        )
    )
    return finalized


def _cik_candidates(cik, index=None):
    """All instruments for a CIK, across its directory tickers."""
    index = index or _identity_index()
    tickers = sorted({row["ticker"] for row in index["by_cik"].get(cik, [])})
    candidates = []
    for ticker in tickers:
        for candidate in _candidate_instruments(ticker, index):
            if candidate.get("cik") in (None, cik):
                candidate = dict(candidate)
                candidate["cik"] = cik
                candidates.append(_finalize_candidate(candidate))
    return tickers, candidates


def _ambiguous_error(symbol, candidates):
    return HTTPException(
        409,
        {
            "code": "AMBIGUOUS_SYMBOL",
            "message": (
                "symbol maps to more than one instrument in the "
                "stored directory/listings data; no candidate was "
                "picked silently"
            ),
            "symbol": symbol.strip().upper(),
            "candidates": candidates,
            "hint": (
                "use the CIK-first route /v1/companies/{cik}/... "
                "with a symbol or instrument_id selector"
            ),
        },
    )


def _resolve_symbol(symbol, index=None):
    """Single instrument for a symbol or honest 404/409.

    404 UNKNOWN_SYMBOL when the directory has no such ticker;
    409 AMBIGUOUS_SYMBOL with candidates when stored data supports
    more than one instrument (multiple CIKs, exchanges or share
    classes). A missing directory snapshot is the same 404
    NOT_INGESTED the snapshot read has always raised.
    """
    index = index or _identity_index()
    if "directory:US" in index["missing"]:
        raise HTTPException(
            404,
            {"code": "NOT_INGESTED", "dataset": "directory", "identity": "US"},
        )
    candidates = _candidate_instruments(symbol, index)
    directory_candidates = [c for c in candidates if c.get("cik")]
    if not directory_candidates:
        raise HTTPException(
            404,
            {
                "code": "UNKNOWN_SYMBOL",
                "symbol": symbol.strip().upper(),
                "candidates": candidates,
                "missing_reason": "symbol_not_in_directory",
            },
        )
    if len(candidates) != 1:
        raise _ambiguous_error(symbol, candidates)
    return candidates[0]


def resolve(symbol):
    """Ticker -> CIK, kept for existing callers."""
    return _resolve_symbol(symbol)["cik"]


def _identity_fields(candidate, symbol=None):
    """Top-level resolved-identity fields for symbol/CIK responses."""
    if candidate is None:
        return {
            "symbol": symbol.strip().upper() if symbol else None,
            "cik": None,
            "cik_missing_reason": "issuer_cik_not_stated_by_source",
            "instrument_id": None,
            "instrument_id_missing_reason": "instrument_not_resolved",
            "identity_complete": False,
            "identity_missing_reason": "instrument_not_resolved",
        }
    return {
        "symbol": candidate["symbol"],
        "cik": candidate.get("cik"),
        "cik_missing_reason": candidate.get("cik_reason"),
        "instrument_id": candidate.get("instrument_id"),
        "instrument_id_missing_reason": candidate.get(
            "instrument_id_missing_reason"
        ),
        "exchange_mic": candidate.get("exchange_mic"),
        "currency": candidate.get("currency"),
        "share_class": candidate.get("share_class"),
        "share_class_reason": candidate.get("share_class_reason"),
        "share_class_source": candidate.get("share_class_source"),
        "share_class_evidence": candidate.get("share_class_evidence"),
        "identity_complete": candidate["identity_complete"],
        "incomplete_for_valuation": candidate["incomplete_for_valuation"],
        "valuation_missing_fields": candidate.get(
            "valuation_missing_fields", []
        ),
        "identity_missing_fields": candidate["identity_missing_fields"],
        "identity_missing_reason": candidate["identity_missing_reason"],
    }


def _choose_candidate(row, candidates, hint=None):
    """Candidate a stored row belongs to, or (None, ambiguous)."""
    if hint is not None:
        candidates = [hint]
    stated = {
        "cik": _norm_cik(row.get("cik")),
        "exchange_mic": row.get("exchange_mic")
        if isinstance(row.get("exchange_mic"), str)
        else None,
        "currency": _valid_currency(row.get("currency")),
        "share_class": _valid_share_class(row.get("share_class")),
    }
    compatible = [
        c
        for c in candidates
        if all(
            stated[field] is None
            or c.get(field) is None
            or c[field] == stated[field]
            for field in stated
        )
    ]
    if len(candidates) == 1:
        # Even when stated row values disagree with the listing,
        # the sole candidate supplies the CIK/source and
        # enrich_price_row records the conflict; stated values win.
        return candidates[0], False
    disambiguating = any(
        stated[field] for field in ("cik", "exchange_mic", "share_class")
    )
    if disambiguating and len(compatible) == 1:
        return compatible[0], False
    return None, len(candidates) > 1


def _enrich_price_row(row, index=None, hint=None, candidate_cache=None):
    """Listing-join one served price row via market.enrich_price_row.

    Stated row values win and are never relabelled; the join only
    fills gaps the directory/listings support. Rows that cannot be
    fully enriched keep explicit nulls with reasons and
    identity_complete=false.
    """
    if not isinstance(row, dict) or not isinstance(row.get("symbol"), str):
        out = surface_price_fields(row) if isinstance(row, dict) else row
        if isinstance(out, dict):
            out.update(
                cik=None,
                cik_missing_reason="symbol_not_stated_by_source",
                share_class=None,
                share_class_reason="not_stated_by_source_not_inferred_from_symbol",
                identity_complete=False,
                incomplete_for_valuation=True,
                identity_missing_reason="symbol_not_stated_by_source",
            )
        return out
    index = index or _identity_index()
    symbol = row["symbol"].strip().upper()
    if candidate_cache is not None and symbol in candidate_cache:
        candidates = candidate_cache[symbol]
    else:
        candidates = _candidate_instruments(symbol, index)
        if candidate_cache is not None:
            candidate_cache[symbol] = candidates
    chosen, ambiguous = _choose_candidate(row, candidates, hint)
    listing = {}
    if chosen is not None:
        if chosen.get("exchange_mic"):
            listing["exchange_code"] = chosen["exchange_mic"]
        elif chosen.get("exchange"):
            listing["exchange"] = chosen["exchange"]
        if chosen.get("currency"):
            listing["currency"] = chosen["currency"]
        if chosen.get("share_class"):
            listing["share_class"] = chosen["share_class"]
            listing["share_class_source"] = chosen.get("share_class_source")
            listing["share_class_evidence"] = chosen.get(
                "share_class_evidence"
            )
        elif chosen.get("share_class_reason"):
            listing["share_class_reason"] = chosen["share_class_reason"]
            listing["share_class_evidence"] = chosen.get(
                "share_class_evidence"
            )
        if chosen.get("cik"):
            listing["cik"] = chosen["cik"]
    prepared = dict(row)
    # Preserve a stated legacy basis verbatim: enrich_price_row
    # would otherwise re-derive it from provider metadata and
    # reject a stated basis that differs from the provider stamp.
    if prepared.get("adjustment_basis") not in market.ADJUSTMENT_BASES:
        try:
            prepared["adjustment_basis"] = market.normalize_adjustment_basis(
                prepared.get("basis")
            )
            prepared.setdefault(
                "adjustment_basis_source", "stated by source row metadata"
            )
        except (ValueError, TypeError):
            if prepared.get("provider") not in market.PROVIDER_ADJUSTMENT_BASIS:
                prepared["adjustment_basis"] = "unknown"
                prepared.setdefault(
                    "adjustment_basis_source",
                    "no source adjustment-basis metadata supplied",
                )
            else:
                prepared.pop("adjustment_basis", None)
    # Volume contract: the API serves volume as a canonical exact
    # decimal string (fractional volumes such as 32543793.168332
    # preserved digit for digit, integer volumes as "240" not 240 or
    # "240.0"; never rounded). An invalid legacy volume must not fail
    # the identity join; it is restored untouched below.
    volume = prepared.pop("volume", None)
    has_volume = "volume" in row
    enrich_error = None
    try:
        enriched = market.enrich_price_row(prepared, listing=listing)
    except (ValueError, TypeError):
        enriched = dict(prepared)
        enrich_error = "identity_enrichment_failed_invalid_stored_field"
        for field, value in (
            ("currency", _valid_currency(row.get("currency"))),
            ("exchange_mic", row.get("exchange_mic")),
            ("share_class", _valid_share_class(row.get("share_class"))),
            ("cik", _norm_cik(row.get("cik"))),
        ):
            enriched[field] = value
    if has_volume:
        try:
            enriched["volume"] = market.canonical_volume(volume)
        except (ValueError, TypeError):
            enriched["volume"] = volume
    if "open" not in row:
        enriched.pop("open_null_reason", None)
    # Instrument ID: keep a stated ID when the join added no new
    # MIC/share-class information; never serve an UNKNOWN placeholder
    # ID for a row whose MIC is unknown.
    stated_instrument = row.get("instrument_id")
    new_identity_info = (
        (chosen or {}).get("exchange_mic") not in (None, row.get("exchange_mic"))
        or (chosen or {}).get("share_class") not in (None, row.get("share_class"))
    )
    if stated_instrument and not new_identity_info:
        enriched["instrument_id"] = stated_instrument
    elif not enriched.get("exchange_mic"):
        enriched["instrument_id"] = stated_instrument
    enriched.setdefault("instrument_id_basis", "local:symbol+exchange_mic+share_class; not FIGI/ISIN/CUSIP")
    if enriched.get("currency") is None:
        enriched["currency_reason"] = (
            row.get("currency_reason") or "not_reported_by_source"
        )
    if enriched.get("exchange_mic") is None:
        enriched["exchange_mic_reason"] = row.get("exchange_mic_reason") or (
            "ambiguous_symbol_multiple_instruments"
            if ambiguous
            else "exchange_not_stated_or_unrecognized_in_directory_or_listings"
            if candidates
            else "not_reported_by_source"
        )
    enriched.setdefault(
        "share_class_reason",
        None
        if enriched.get("share_class")
        else "not_stated_by_source_not_inferred_from_symbol",
    )
    if enriched.get("share_class") is None and not enriched.get("share_class_reason"):
        enriched["share_class_reason"] = (
            "not_stated_by_source_not_inferred_from_symbol"
        )
    enriched["cik"] = _norm_cik(enriched.get("cik")) or (
        chosen.get("cik") if chosen else None
    )
    enriched["cik_reason"] = None if enriched["cik"] else (
        "ambiguous_symbol_multiple_instruments"
        if ambiguous
        else "issuer_cik_not_stated_by_source"
    )
    enriched["cik_missing_reason"] = enriched["cik_reason"]
    out = surface_price_fields(enriched)
    if out.get("currency") is None:
        out["currency_missing_reason"] = out.get("currency_reason")
    if out.get("exchange_mic") is None:
        out["exchange_mic_missing_reason"] = out.get("exchange_mic_reason")
    out["share_class_missing_reason"] = out.get("share_class_reason")
    out["instrument_id_missing_reason"] = (
        None if out.get("instrument_id") else "exchange_mic_unknown"
    )
    completeness = market.identity_completeness(out)
    out.update(completeness)
    if enrich_error or ambiguous:
        # An invalid stated identity field or an ambiguous symbol is
        # not a resolved academic identity, even when currency/MIC
        # happen to be stated.
        out["identity_complete"] = False
        out["incomplete_for_valuation"] = True
    missing_fields = list(completeness["identity_missing_fields"])
    for field in ("cik", "instrument_id"):
        if out.get(field) is None and field not in missing_fields:
            missing_fields.append(field)
    out["identity_missing_fields"] = missing_fields
    reasons = [
        completeness["identity_missing_reason"],
        f"cik:{out['cik_reason']}" if out.get("cik") is None else None,
        "instrument_id:exchange_mic_unknown"
        if out.get("instrument_id") is None
        else None,
        enrich_error,
        "ambiguous_symbol_multiple_instruments" if ambiguous else None,
    ]
    out["identity_missing_reason"] = (
        ";".join(r for r in reasons if r) or None
    )
    out["identity_candidate_count"] = len(candidates)
    if ambiguous:
        out["identity_candidates"] = candidates
    out["identity_sources"] = (
        chosen["sources"] if chosen else index["provenance"]["sources"]
    )
    # missing_reason: keep a source-stated reason; otherwise name
    # the identity gap when the core identity is incomplete. A
    # missing share class alone is reported via
    # identity_missing_reason/incomplete_for_valuation.
    if not out.get("missing_reason") and (
        out.get("currency") is None
        or out.get("exchange_mic") is None
        or out.get("cik") is None
        or ambiguous
        or enrich_error
    ):
        out["missing_reason"] = out["identity_missing_reason"]
    return out


def _enrich_price_rows(rows, index=None, hint=None):
    index = index or _identity_index()
    cache = {}
    return [
        _enrich_price_row(row, index, hint=hint, candidate_cache=cache)
        for row in rows
    ]


def _enrich_action_row(row, index=None, hint=None, candidate_cache=None):
    """Identity-join one corporate-action row (no price fields)."""
    if not isinstance(row, dict) or not isinstance(row.get("symbol"), str):
        return row
    index = index or _identity_index()
    symbol = row["symbol"].strip().upper()
    if candidate_cache is not None and symbol in candidate_cache:
        candidates = candidate_cache[symbol]
    else:
        candidates = _candidate_instruments(symbol, index)
        if candidate_cache is not None:
            candidate_cache[symbol] = candidates
    chosen, ambiguous = _choose_candidate(row, candidates, hint)
    out = dict(row)
    is_dividend = (
        str(row.get("type") or row.get("kind") or "").lower() == "dividend"
        or "amount" in row
    )
    exchange = (
        row.get("exchange_mic")
        or (chosen or {}).get("exchange_mic")
        or (chosen or {}).get("exchange")
    )
    try:
        identity = market.action_identity(
            symbol,
            exchange=exchange,
            currency=_valid_currency(row.get("currency")),
            currency_basis=row.get("currency_basis"),
            share_class=_valid_share_class(row.get("share_class"))
            or (chosen or {}).get("share_class"),
            is_dividend=is_dividend,
            share_class_source=(
                "stated_by_source_row"
                if _valid_share_class(row.get("share_class"))
                else (chosen or {}).get("share_class_source")
            ),
            share_class_evidence=(
                row.get("share_class_evidence")
                if _valid_share_class(row.get("share_class"))
                else (chosen or {}).get("share_class_evidence")
            ),
            share_class_reason=(chosen or {}).get("share_class_reason"),
        )
    except (ValueError, TypeError):
        identity = {}
    for field, value in identity.items():
        if out.get(field) is None:
            out[field] = value
    if not out.get("exchange_mic"):
        out["instrument_id"] = row.get("instrument_id")
    elif not row.get("instrument_id"):
        out["instrument_id"] = identity.get("instrument_id")
    out["cik"] = _norm_cik(row.get("cik")) or (chosen or {}).get("cik")
    out["cik_reason"] = None if out["cik"] else (
        "ambiguous_symbol_multiple_instruments"
        if ambiguous
        else "issuer_cik_not_stated_by_source"
    )
    out["cik_missing_reason"] = out["cik_reason"]
    out.setdefault("share_class", (chosen or {}).get("share_class"))
    if out.get("share_class"):
        out["share_class_reason"] = None
    elif not out.get("share_class_reason"):
        out["share_class_reason"] = (
            (chosen or {}).get("share_class_reason")
            or "not_stated_by_source_not_inferred_from_symbol"
        )
    out.setdefault(
        "share_class_source", (chosen or {}).get("share_class_source")
    )
    out.setdefault(
        "share_class_evidence", (chosen or {}).get("share_class_evidence")
    )
    out["share_class_missing_reason"] = out.get("share_class_reason")
    out["instrument_id_missing_reason"] = (
        None if out.get("instrument_id") else "exchange_mic_unknown"
    )
    completeness = market.identity_completeness(
        {
            "currency": out.get("currency")
            or (chosen or {}).get("currency"),
            "exchange_mic": out.get("exchange_mic"),
            "share_class": out.get("share_class"),
            "currency_reason": out.get("currency_reason"),
            "exchange_mic_reason": out.get("exchange_mic_reason"),
            "share_class_reason": out.get("share_class_reason"),
        }
    )
    out.update(completeness)
    if ambiguous:
        out["identity_complete"] = False
        out["incomplete_for_valuation"] = True
    out["identity_candidate_count"] = len(candidates)
    if ambiguous:
        out["identity_candidates"] = candidates
    out["identity_sources"] = (
        chosen["sources"] if chosen else index["provenance"]["sources"]
    )
    out.setdefault("missing_reason", None)
    if not out.get("missing_reason") and (
        out.get("exchange_mic") is None or out.get("cik") is None or ambiguous
    ):
        out["missing_reason"] = out.get("identity_missing_reason")
    return out


def _enrich_action_rows(rows, index=None, hint=None):
    index = index or _identity_index()
    cache = {}
    return [
        _enrich_action_row(row, index, hint=hint, candidate_cache=cache)
        for row in rows
    ]


def _identity_summary(rows, index):
    dict_rows = [r for r in rows if isinstance(r, dict)]
    incomplete = sum(1 for r in dict_rows if not r.get("identity_complete"))
    return {
        # Page-scoped, unlike partition completeness which covers
        # the whole query; the scope says so explicitly.
        "identity_complete": bool(dict_rows) and incomplete == 0,
        "identity_incomplete_count": incomplete,
        "identity_summary_scope": "returned_page",
        "identity_provenance": index["provenance"],
    }


# --------------------------------------------------------------------------
# Auth, rate limits, concurrency, security headers
# --------------------------------------------------------------------------

_general_hits = defaultdict(deque)
_failed_hits = defaultdict(deque)
_semaphore = None
_semaphore_loop = None


def _reset_limits():
    """Test hook: clear rate-limit buckets and the concurrency semaphore."""
    global _semaphore, _semaphore_loop
    _general_hits.clear()
    _failed_hits.clear()
    _semaphore = None
    _semaphore_loop = None


def _concurrency_semaphore():
    """One semaphore per event loop, sized by MAX_CONCURRENT_REQUESTS.

    Requests queue for a slot (bounded by CONCURRENCY_WAIT_SECONDS)
    instead of being rejected immediately: work stays bounded while
    legitimate bursts of reads still succeed.
    """
    global _semaphore, _semaphore_loop
    loop = asyncio.get_running_loop()
    if _semaphore is None or _semaphore_loop is not loop:
        _semaphore = asyncio.Semaphore(_env_int("MAX_CONCURRENT_REQUESTS", 8))
        _semaphore_loop = loop
    return _semaphore


def _env_int(name, default, minimum=1):
    try:
        return max(minimum, int(os.getenv(name, "") or default))
    except ValueError:
        return default


def _prune(bucket, now):
    while bucket and bucket[0] <= now - 60:
        bucket.popleft()


def _retry_after(bucket, now):
    if not bucket:
        return 1
    return max(1, int(bucket[0] + 60 - now) + 1)


def _json(status, payload, headers=None):
    response = JSONResponse(payload, status)
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Content-Type-Options"] = "nosniff"
    for name, value in (headers or {}).items():
        response.headers[name] = str(value)
    return response


def _authorized(request, secret):
    header = request.headers.get("authorization", "")
    parts = header.split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return False
    return secrets.compare_digest(parts[1].strip().encode(), secret.encode())


@app.exception_handler(Exception)
async def unhandled(_request, _exc):
    return _json(500, {"detail": "INTERNAL_ERROR"})


@app.middleware("http")
async def guard(request: Request, call_next):
    path = request.url.path
    if path != "/healthz":
        ip = request.client.host if request.client else "unknown"
        now = time.monotonic()
        if len(_general_hits) > 10000:  # bound bucket memory by source IP
            for hits in (_general_hits, _failed_hits):
                for stale in [k for k, v in hits.items() if not v or v[-1] <= now - 60]:
                    del hits[stale]
        general = _general_hits[ip]
        _prune(general, now)
        if len(general) >= _env_int("RATE_LIMIT_PER_MINUTE", 600):
            return _json(
                429,
                {"detail": "RATE_LIMITED"},
                {"Retry-After": _retry_after(general, now)},
            )
        general.append(now)

        secret = os.environ.get("DATA_API_KEY")
        if not secret:
            return _json(503, {"detail": "DATA_API_KEY_REQUIRED"})
        if len(secret) < 32:
            return _json(503, {"detail": "DATA_API_KEY_TOO_SHORT"})
        if not _authorized(request, secret):
            failed = _failed_hits[ip]
            _prune(failed, now)
            if len(failed) >= _env_int("FAILED_AUTH_LIMIT_PER_MINUTE", 10):
                return _json(
                    429,
                    {"detail": "RATE_LIMITED"},
                    {"Retry-After": _retry_after(failed, now)},
                )
            failed.append(now)
            return _json(401, {"detail": "Unauthorized"})

        semaphore = _concurrency_semaphore()
        try:
            await asyncio.wait_for(
                semaphore.acquire(),
                timeout=_env_int("CONCURRENCY_WAIT_SECONDS", 10),
            )
        except TimeoutError:
            return _json(
                503, {"detail": "TOO_MANY_CONCURRENT_REQUESTS"}, {"Retry-After": 1}
            )
        try:
            response = await call_next(request)
        except (FileNotFoundError, sqlite3.Error):
            return _json(503, {"detail": "DATABASE_UNAVAILABLE"})
        except Exception:  # noqa: BLE001 - never leak a stack trace
            log.exception("unhandled error")
            return _json(500, {"detail": "INTERNAL_ERROR"})
        finally:
            semaphore.release()
    else:
        try:
            response = await call_next(request)
        except Exception:  # noqa: BLE001
            log.exception("unhandled error")
            return _json(500, {"detail": "INTERNAL_ERROR"})
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response


# --------------------------------------------------------------------------
# Health / readiness
# --------------------------------------------------------------------------


@app.get("/healthz")
def health():
    # Liveness only: read-only SELECT 1, no DDL, never creates the DB.
    # Breaking change in 0.5.0: a missing database answers
    # 503 {"alive": false} instead of creating an empty one.
    try:
        with closing(_connect(readonly=True)) as db:
            db.execute("SELECT 1").fetchone()
    except Exception:  # noqa: BLE001
        return _json(503, {"alive": False})
    return {"alive": True}


@app.get("/readyz")
def ready():
    try:
        max_age = int(os.getenv("MAX_AGE_SECONDS", "172800"))
        if max_age < 0:
            raise ValueError
    except ValueError:
        return _json(
            503,
            {
                "ready": False,
                "detail": "INVALID_MAX_AGE_SECONDS",
                "missing_stale_or_failed": [],
            },
        )
    requirements = []
    for item in os.getenv("REQUIRED_DATA", "directory:US").split(","):
        kind, sep, key = item.strip().partition(":")
        if not sep or not kind or not key:
            return _json(
                503,
                {
                    "ready": False,
                    "detail": "INVALID_REQUIRED_DATA",
                    "missing_stale_or_failed": [],
                },
            )
        requirements.append((item.strip(), kind, key))
    missing = []
    now = datetime.now(UTC)
    try:
        with closing(_connect(readonly=True)) as db:
            for requirement, kind, key in requirements:
                row = db.execute(
                    """SELECT s.fetched,j.status FROM snapshots s LEFT JOIN jobs j
                    USING(dataset,identity) WHERE s.dataset=? AND s.identity=?""",
                    (kind, key),
                ).fetchone()
                fresh = False
                if row and row[1] == "ok" and isinstance(row[0], str):
                    try:
                        fetched = datetime.fromisoformat(
                            row[0].replace("Z", "+00:00")
                        )
                    except ValueError:
                        fetched = None
                    if fetched is not None:
                        if fetched.tzinfo is None:  # naive means UTC
                            fetched = fetched.replace(tzinfo=UTC)
                        age = (now - fetched.astimezone(UTC)).total_seconds()
                        # Future timestamps are not fresh.
                        fresh = 0 <= age <= max_age
                if not fresh:
                    missing.append(requirement)
    except (FileNotFoundError, sqlite3.Error):
        return _json(
            503,
            {
                "ready": False,
                "detail": "DATABASE_UNAVAILABLE",
                "missing_stale_or_failed": [r for r, _, _ in requirements],
            },
        )
    return JSONResponse(
        {
            "ready": not missing,
            "missing_stale_or_failed": missing,
            "generated_at": now.isoformat(),
            "source_url": None,
            "sources": [],
            "source_url_missing_reason": "readiness summary, no single source",
            "retrieved_at": now.isoformat(),
            "freshness": _unknown_freshness(
                "per-dataset freshness in missing_stale_or_failed"
            ),
            "content_sha256": fingerprint(missing),
            "source_last_available": None,
            "missing_reason": (
                None if not missing else "required_data_missing_stale_or_failed"
            ),
            "completeness": completeness_fields(
                not missing,
                reason=None
                if not missing
                else "required datasets missing, stale or failed",
            ),
            **licence_fields(),
        },
        503 if missing else 200,
    )


# --------------------------------------------------------------------------
# Freshness: max-age policy, status labels, per-response freshness block
# --------------------------------------------------------------------------

# Default max age (seconds) per dataset / market kind, matched to the
# refresh schedule with grace (5-minute feeds: 3x cadence; daily: 2x).
# Override per dataset with FRESHNESS_MAX_AGE_<DATASET>=seconds, or for
# everything without a per-dataset override with
# FRESHNESS_MAX_AGE_SECONDS. Anything unlisted uses the fallback.
FRESHNESS_DEFAULT_MAX_AGE = {
    "news": 900,
    "signals": 900,
    "submissions": 3600,
    "submissions-archive": 3600,
    "facts": 3600,
    "directory": 172800,
    "notices": 172800,
    "listings": 172800,
    "macro": 172800,
    "treasury": 172800,
    "funds": 172800,
    "insiders": 172800,
    "holdings": 172800,
    "exposure": 172800,
    "prices": 172800,
    "actions": 172800,
}
FRESHNESS_FALLBACK_MAX_AGE = 172800

# Market kind -> batch kinds that serve it (mirrors all_observations).
_MARKET_BATCH_KINDS = {
    "prices": ("prices",),
    "actions": ("actions", "splits", "dividends"),
}

STATUS_RULE = (
    "never=no success ever; fresh=last success within max age "
    "(a failed attempt since then shows in last_status but does not "
    "downgrade data still inside its max age); failed=last success "
    "older than max age and the last attempt failed; stale=last "
    "success older than max age and the last attempt did not fail"
)


class _FreshnessConfigError(Exception):
    """Invalid FRESHNESS_MAX_AGE_* value; args[0] is the variable name."""


def _freshness_max_age(name, strict=False):
    """Resolve max age for a dataset/market kind.

    Order: FRESHNESS_MAX_AGE_<NAME>, FRESHNESS_MAX_AGE_SECONDS, then
    the built-in per-dataset default. An invalid value (non-integer or
    negative) raises _FreshnessConfigError when strict (the status
    endpoint answers a readyz-style 503 config error); otherwise it
    falls back to the built-in default so a config typo never breaks
    a data read.
    """
    default = FRESHNESS_DEFAULT_MAX_AGE.get(name, FRESHNESS_FALLBACK_MAX_AGE)
    for var in ("FRESHNESS_MAX_AGE_" + name.upper(), "FRESHNESS_MAX_AGE_SECONDS"):
        raw = os.getenv(var)
        if raw is None or raw == "":
            continue
        try:
            value = int(raw)
            if value < 0:
                raise ValueError
        except ValueError:
            if strict:
                raise _FreshnessConfigError(var)
            return default
        return value
    return default


def _parse_stamp(raw):
    if not isinstance(raw, str) or not raw:
        return None
    try:
        stamp = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if stamp.tzinfo is None:  # naive means UTC, as in /readyz
        stamp = stamp.replace(tzinfo=UTC)
    return stamp.astimezone(UTC)


def _age_seconds(raw, now):
    stamp = _parse_stamp(raw)
    if stamp is None:
        return None
    return int((now - stamp).total_seconds() // 1)


def _freshness_status(age, max_age, last_status, has_success):
    """fresh|stale|failed|never per STATUS_RULE.

    Future or unparseable success stamps are never fresh.
    """
    if not has_success:
        return "never"
    if age is not None and 0 <= age <= max_age:
        return "fresh"
    if last_status and last_status != "ok":
        return "failed"
    return "stale"


def _freshness_block(name, last_success, last_status=None, now=None):
    """Freshness label attached to data responses (additive only)."""
    now = now or datetime.now(UTC)
    max_age = _freshness_max_age(name)
    age = _age_seconds(last_success, now)
    status = _freshness_status(age, max_age, last_status, last_success is not None)
    return {
        "status": status,
        "age_seconds": age,
        "stale": status != "fresh",
        "max_age_seconds": max_age,
        "last_success": last_success,
    }


def _job_status(dataset, key):
    """Last refresh outcome for one identity; None if unknown.

    Never raises: freshness labelling must not break a data read.
    """
    try:
        with closing(_connect(readonly=True)) as db:
            row = db.execute(
                "SELECT status FROM jobs WHERE dataset=? AND identity=?",
                (dataset, key),
            ).fetchone()
    except (FileNotFoundError, sqlite3.Error):
        return None
    return row[0] if row else None


def _job_row(dataset, key):
    """(attempted, status) of last refresh for one identity."""
    try:
        with closing(_connect(readonly=True)) as db:
            row = db.execute(
                "SELECT attempted,status FROM jobs "
                "WHERE dataset=? AND identity=?",
                (dataset, key),
            ).fetchone()
    except (FileNotFoundError, sqlite3.Error):
        return None, None
    return (row[0], row[1]) if row else (None, None)


def _source_unavailable(dataset, identity, status=None,
                        recorded_at=None, last_success=None):
    """Structured source-unavailable record for one dataset/key.

    Reads the jobs row the collector persisted (see
    sec.record_source_unavailable) unless status/recorded_at are
    already in hand. Returns None when the last attempt did not
    fail source-unavailable. Shape: {dataset, identity, code,
    reason, http_status, recorded_at, last_success}; only the
    sanitized reason code is surfaced, never upstream text.
    """
    if status is None:
        recorded_at, status = _job_row(dataset, identity)
    return ingest.source_unavailable_record(
        dataset, identity, status,
        recorded_at=recorded_at, last_success=last_success,
    )


def _reject_fields(source, source_hint=None):
    """Consistent reject fields from any surface dict.

    Exact per-record shape {source, record, field, reason} in
    reject_records, with reject_reasons/reject_reason_counts
    counted from those records and the legacy aggregated
    reject_reason_records summary kept for back-compat
    (provenance.REJECT_RECORD_SCHEMA / REJECT_FIELDS_SCHEMA).
    Legacy shapes from collectors are normalized here, at the
    boundary, never echoed raw.
    """
    return provenance.standardize_reject_fields(
        source, source_hint=source_hint
    )


def _normalize_reject_surfaces(obj, source_hint=None, _depth=0):
    """Standardize reject fields wherever they surface in ``obj``.

    Walks small contract structures (incomplete partitions,
    completeness layers, summaries) -- never data rows -- and
    makes every dict carrying reject fields also carry consistent
    exact-shape reject_records. Mutates and returns obj.
    """
    return provenance.normalize_reject_surfaces(obj, source_hint)


def _market_freshness(kind, provider, now=None):
    """Freshness from the latest batch observed for provider/kind.

    Combined mirrors all_observations' provider set; Massive batches
    (by provider or by source) are excluded without display rights.
    Never raises: labelling must not break a data read.
    """
    providers = providers_included(provider)
    kinds = _MARKET_BATCH_KINDS.get(kind, (kind,))
    latest_raw = None
    latest_stamp = None
    try:
        with closing(_connect(readonly=True)) as db:
            _register_massive(db)
            massive = (
                "" if _massive_authorized() else " AND NOT is_massive_source(source)"
            )
            rows = db.execute(
                "SELECT observed FROM batches WHERE provider IN (%s) "
                "AND kind IN (%s)%s"
                % (",".join("?" * len(providers)), ",".join("?" * len(kinds)), massive),
                (*providers, *kinds),
            )
            for (observed,) in rows:
                stamp = _parse_stamp(observed)
                if stamp is not None and (
                    latest_stamp is None or stamp > latest_stamp
                ):
                    latest_stamp, latest_raw = stamp, observed
    except (FileNotFoundError, sqlite3.Error):
        latest_raw = None
    return _freshness_block(kind, latest_raw, now=now)


def _configured_providers(env=None):
    """Which optional providers are configured: presence booleans only.

    Values are never returned -- a configured provider shows as true
    whether its credential is a real key or a placeholder, and the
    credential itself (or the SEC contact address) never leaves the
    process. sec = DATA_USER_AGENT declared; massive =
    MASSIVE_API_KEY present; twelvedata = TWELVE_DATA_API_KEY
    present; news = NEWS_API_KEY present. Delegates to
    config.configured_providers when config.py is present (single
    source of truth for the mapping); the local fallback below
    mirrors it for checkouts without config.py.
    """
    env = os.environ if env is None else env
    try:
        from us_equity_data_api import config
    except ImportError:
        config = None
    delegate = getattr(config, "configured_providers", None)
    if callable(delegate):
        result = delegate(env)
        return {
            name: bool(result.get(name))
            for name in ("sec", "massive", "twelvedata", "news")
        }

    def present(*names):
        return any(str(env.get(name) or "").strip() for name in names)

    return {
        "sec": present("DATA_USER_AGENT"),
        "massive": present("MASSIVE_API_KEY"),
        "twelvedata": present("TWELVE_DATA_API_KEY"),
        "news": present("NEWS_API_KEY"),
    }


@app.get("/v1/status")
def status(
    dataset: str = Query("", max_length=64),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
):
    """Freshness-labelled inventory: one row per dataset/identity.

    Rows come from jobs LEFT JOIN snapshots (Massive-source snapshots
    hidden without display rights, as in catalog/coverage), so a
    failed refresh still lists the last verified snapshot it failed
    to replace. Summary counts cover the whole (optionally
    dataset-filtered) inventory, not just the returned page. Market
    batches are summarised per provider/kind by latest observed.
    Invalid FRESHNESS_MAX_AGE_* config answers 503, readyz-style.
    """
    # Body also carries configured_providers (presence booleans
    # only, never credential values) and row_counts (cheap
    # per-dataset/per-table counts); freshness is per dataset and
    # per market group, plus the top-level freshness block. Kept
    # out of the docstring so the pinned openapi.json is unchanged.
    now = datetime.now(UTC)
    max_ages = {}

    def max_age_for(name):
        if name not in max_ages:
            max_ages[name] = _freshness_max_age(name, strict=True)
        return max_ages[name]

    try:
        # Validate config for every known name up front, even ones
        # with no rows yet, so a typo surfaces here deterministically.
        for name in set(FRESHNESS_DEFAULT_MAX_AGE) | DATASETS | {"dividends", "splits"}:
            max_age_for(name)
    except _FreshnessConfigError as exc:
        return _json(
            503, {"detail": "INVALID_FRESHNESS_MAX_AGE", "variable": str(exc)}
        )
    massive = (
        ""
        if _massive_authorized()
        else "AND (s.source IS NULL OR NOT is_massive_source(s.source))"
    )
    try:
        with closing(_connect(readonly=True)) as db:
            _register_massive(db)
            tables = {
                r[0]
                for r in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            if not {"jobs", "snapshots"} <= tables:
                raise HTTPException(503, "DATABASE_UNAVAILABLE")
            rows = db.execute(
                f"""SELECT j.dataset,j.identity,j.attempted,j.status,s.fetched,
                s.source,s.sha256
                FROM jobs j LEFT JOIN snapshots s USING(dataset,identity)
                WHERE (?='' OR j.dataset=?) {massive}
                ORDER BY j.dataset,j.identity""",
                (dataset, dataset),
            ).fetchall()
            batch_rows = []
            if "batches" in tables:
                batch_where = (
                    "" if _massive_authorized() else "WHERE NOT is_massive_source(source)"
                )
                batch_rows = db.execute(
                    f"SELECT provider,kind,observed,source FROM batches {batch_where}"
                ).fetchall()
            # Cheap row counts (indexed COUNT/GROUP BY, no payload
            # reads). Massive-source rows stay hidden without display
            # rights, exactly as in the datasets/market lists above,
            # so counts cannot leak a hidden provider's footprint.
            row_counts = {"datasets": {}, "market": {}, "tables": {}}
            snapshot_where = (
                "WHERE (?='' OR dataset=?)"
                if _massive_authorized()
                else "WHERE (?='' OR dataset=?) "
                "AND (source IS NULL OR NOT is_massive_source(source))"
            )
            row_counts["datasets"] = {
                name: count
                for name, count in db.execute(
                    f"SELECT dataset,count(*) FROM snapshots "
                    f"{snapshot_where} GROUP BY dataset",
                    (dataset, dataset),
                )
            }
            for table in ("snapshots", "jobs", "batches", "observations"):
                if table not in tables:
                    continue
                if table == "snapshots" and not _massive_authorized():
                    count = db.execute(
                        "SELECT count(*) FROM snapshots WHERE source IS NULL "
                        "OR NOT is_massive_source(source)"
                    ).fetchone()[0]
                elif table in ("batches", "observations") and (
                    not _massive_authorized()
                ):
                    count = db.execute(
                        f"SELECT count(*) FROM {table} "
                        "WHERE provider != 'massive'"
                    ).fetchone()[0]
                else:
                    count = db.execute(
                        f"SELECT count(*) FROM {table}"
                    ).fetchone()[0]
                row_counts["tables"][table] = count
            if "observations" in tables:
                market_where = (
                    "" if _massive_authorized() else "WHERE provider != 'massive'"
                )
                row_counts["market"] = {
                    f"{provider}/{kind}": count
                    for provider, kind, count in db.execute(
                        "SELECT provider,kind,count(*) FROM observations "
                        f"{market_where} GROUP BY provider,kind"
                    )
                }
            # Quarantine evidence per partition/dataset, so status
            # surfaces state reject reasons/counts consistently
            # with the reads that serve the rest flagged.
            reject_rows = []
            if "rejects" in tables:
                reject_where = (
                    "" if _massive_authorized()
                    else "WHERE provider != 'massive'"
                )
                reject_rows = db.execute(
                    "SELECT provider,kind,partition,reason,count(*),"
                    "min(day) "
                    f"FROM rejects {reject_where} "
                    "GROUP BY provider,kind,partition,reason"
                ).fetchall()
    except HTTPException:
        raise
    except (FileNotFoundError, sqlite3.Error):
        raise HTTPException(503, "DATABASE_UNAVAILABLE")

    entries = []
    summary = {"fresh": 0, "stale": 0, "failed": 0, "never": 0}
    rejects_by_partition = {}
    rejects_by_group = {}
    for provider, kind, partition, reason, count, example in reject_rows:
        item = {"reason": reason, "count": count, "example": example}
        rejects_by_partition.setdefault(
            (provider, kind, partition), []
        ).append(item)
        rejects_by_group.setdefault((provider, kind), []).append(item)
    try:
        for ds, identity, attempted, last_status, fetched, source, digest in rows:
            max_age = max_age_for(ds)
            age = _age_seconds(fetched, now)
            label = _freshness_status(age, max_age, last_status, fetched is not None)
            summary[label] += 1
            source_unavailable_reason = (
                last_status
                if isinstance(last_status, str)
                and last_status.startswith("source_unavailable")
                else None
            )
            quarantined_items = rejects_by_partition.get(
                ("sec", ds, identity), []
            )
            quarantined_count = sum(
                item["count"] for item in quarantined_items
            )
            reject_fields = provenance.standardize_reject_fields(
                records=quarantined_items, source_hint=ds
            )
            entries.append(
                {
                    "dataset": ds,
                    "identity": identity,
                    "last_attempt": attempted,
                    "last_status": last_status,
                    "last_success": fetched,
                    "age_seconds": age,
                    "max_age_seconds": max_age,
                    "status": label,
                    "source": source,
                    "source_url": source,
                    "sources": [source] if source else [],
                    "retrieved_at": fetched,
                    "content_sha256": digest,
                    "freshness": _freshness_block(
                        ds, fetched, last_status, now=now
                    ),
                    "source_unavailable_reason": (
                        source_unavailable_reason
                    ),
                    "source_unavailable": _source_unavailable(
                        ds, identity,
                        status=last_status,
                        recorded_at=attempted,
                        last_success=fetched,
                    ),
                    "rejected": quarantined_count,
                    **reject_fields,
                    "completeness": completeness_fields(
                        False
                        if (
                            source_unavailable_reason
                            or quarantined_count
                            or not fetched
                        )
                        else None,
                        [
                            {
                                "provider": "sec",
                                "kind": ds,
                                "partition": identity,
                                "rejected": quarantined_count,
                                **reject_fields,
                                "reason": (
                                    "quarantined_records_excluded"
                                ),
                            }
                        ] if quarantined_count else [],
                        reason=(
                            source_unavailable_reason
                            or (
                                "quarantined records excluded; "
                                "served rest is incomplete"
                                if quarantined_count
                                else "snapshot integrity verified "
                                "on read; source coverage "
                                "completeness not asserted"
                            )
                        ),
                        layers={
                            "snapshot_integrity": {
                                "complete": bool(fetched),
                            },
                            "source_availability": {
                                "complete": (
                                    source_unavailable_reason
                                    is None
                                ),
                                "missing_reason": (
                                    source_unavailable_reason
                                ),
                            },
                            "record_quarantine": {
                                "complete": not quarantined_count,
                                "rejected": quarantined_count,
                                **reject_fields,
                            },
                        },
                    ),
                    "missing_reason": (
                        source_unavailable_reason
                        or (
                            "quarantined_records_excluded"
                            if quarantined_count
                            else None
                            if fetched
                            else "never_ingested_or_last_refresh_failed"
                        )
                    ),
                    "source_last_available": fetched,
                    **licence_fields(source),
                }
            )
        market_groups = {}
        for provider, kind, observed, source in batch_rows:
            group = market_groups.setdefault(
                (provider, kind),
                {"batches": 0, "latest": None, "stamp": None, "sources": set()},
            )
            group["batches"] += 1
            if source:
                group["sources"].add(source)
            stamp = _parse_stamp(observed)
            if stamp is not None and (group["stamp"] is None or stamp > group["stamp"]):
                group["stamp"], group["latest"] = stamp, observed
        market_entries = []
        for (provider, kind), group in sorted(market_groups.items()):
            max_age = max_age_for(kind)
            age = _age_seconds(group["latest"], now)
            group_items = rejects_by_group.get((provider, kind), [])
            group_count = sum(item["count"] for item in group_items)
            group_reject_fields = provenance.standardize_reject_fields(
                records=group_items, source_hint=provider
            )
            market_entries.append(
                {
                    "provider": provider,
                    "kind": kind,
                    "latest_observed": group["latest"],
                    "age_seconds": age,
                    "max_age_seconds": max_age,
                    "status": _freshness_status(
                        age, max_age, None, group["latest"] is not None
                    ),
                    "batches": group["batches"],
                    "sources": sorted(group["sources"]),
                    "source_url": (
                        sorted(group["sources"])[0]
                        if len(group["sources"]) == 1
                        else None
                    ),
                    "retrieved_at": group["latest"],
                    "source_last_available": group["latest"],
                    "missing_reason": (
                        "quarantined_invalid_rows_excluded"
                        if group_count else None
                    ),
                    "rejected": group_count,
                    **group_reject_fields,
                    "freshness": _freshness_block(kind, group["latest"], now=now),
                    "completeness": completeness_fields(
                        False if group_count else None,
                        reason=(
                            "quarantined rows excluded from some "
                            "partitions; per-partition detail on "
                            "market reads"
                            if group_count
                            else "per-partition completeness is "
                            "reported on market reads, not "
                            "summarised here"
                        ),
                        layers={
                            "partition": {
                                "complete": not group_count,
                                "rejected": group_count,
                                **group_reject_fields,
                            },
                        },
                    ),
                    **licence_fields(None, provider),
                }
            )
    except _FreshnessConfigError as exc:
        return _json(
            503, {"detail": "INVALID_FRESHNESS_MAX_AGE", "variable": str(exc)}
        )
    page = entries[offset : offset + limit]
    all_sources = sorted(
        {e["source"] for e in entries if e["source"]}
        | {s for m in market_entries for s in m["sources"]}
    )
    latest_success = max(
        (e["last_success"] for e in entries if e["last_success"]), default=None
    )
    return {
        "generated_at": now.isoformat(),
        "status_rule": STATUS_RULE,
        "total": len(entries),
        "limit": limit,
        "offset": offset,
        "summary": summary,
        "configured_providers": _configured_providers(),
        "row_counts": row_counts,
        "datasets": page,
        "market": market_entries,
        # Every dataset whose last attempt failed
        # source-unavailable (whole inventory, not just the
        # page), with the sanitized reason/http_status/recorded_at.
        "source_unavailable": [
            entry["source_unavailable"]
            for entry in entries
            if entry["source_unavailable"]
        ],
        "reject_record_schema": provenance.REJECT_RECORD_SCHEMA,
        "reject_fields_schema": provenance.REJECT_FIELDS_SCHEMA,
        "reject_reason_record_schema": (
            ingest.REJECT_REASON_RECORD_SCHEMA
        ),
        **_envelope(
            sources=all_sources,
            retrieved_at=latest_success,
            freshness=_unknown_freshness(
                "per-dataset freshness is in datasets[]/market[]; "
                "summary counts fresh/stale/failed/never"
            ),
            complete=summary["stale"] == summary["failed"] == summary["never"] == 0,
            completeness_reason=(
                None
                if summary["stale"] == summary["failed"] == summary["never"] == 0
                else "some datasets are stale, failed or never ingested; "
                "see summary and per-dataset missing_reason"
            ),
            content_sha256=fingerprint(page),
            hash_scope="returned datasets page",
            missing_reason=(
                None
                if summary["never"] == 0
                else "some datasets never ingested; see datasets[]"
            ),
            source_last_available=latest_success,
        ),
    }


# --------------------------------------------------------------------------
# Coverage / catalog (Massive-source rows hidden without display rights)
# --------------------------------------------------------------------------


def _register_massive(db):
    db.create_function(
        "is_massive_source", 1, lambda s: 1 if _is_massive_source(s) else 0
    )


@app.get("/v1/scheduler/health")
def scheduler_health(request: Request):
    """Collector health: last/next run, success/failure, stale sources.

    Academic purposes, not production. Always 200 when authenticated;
    the body's healthy flag carries the verdict.
    """
    # Auth + rate limit enforced by guard middleware (all but /healthz).
    body = scheduler.scheduler_health(env=os.environ)
    body.pop("state_path", None)  # never leak local filesystem paths
    # Presence booleans only, as on /v1/status; never credential values.
    body["configured_providers"] = _configured_providers()
    body.update(licence_fields())
    return body


@app.get("/v1/coverage")
def coverage(
    limit: int = Query(500, ge=1, le=500),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
):
    """Snapshot inventory with per-input provenance and licence scope.

    Sources without display rights are hidden. Each input carries
    source_url, retrieved_at, content_sha256, freshness,
    completeness, missing_reason, source_last_available and
    usage_scope/display_rights; per-dataset summaries carry the
    newest source date and whether it is stale.
    """
    where = "" if _massive_authorized() else "WHERE NOT is_massive_source(source)"
    with closing(_connect(readonly=True)) as db:
        _register_massive(db)
        total = db.execute(f"SELECT count(*) FROM snapshots {where}").fetchone()[0]
        inventory = []
        for k, i, d, source, fetched in db.execute(
            f"SELECT dataset,identity,sha256,source,fetched FROM snapshots {where} "
            "ORDER BY dataset,identity LIMIT ? OFFSET ?",
            (limit, offset),
        ):
            freshness = _freshness_block(k, fetched)
            inventory.append(
                {
                    "dataset": k,
                    "identity": i,
                    "receipt": "/v1/evidence/" + d,
                    "source": source,
                    "source_url": source,
                    "sources": [source] if source else [],
                    "retrieved_at": fetched,
                    "content_sha256": d,
                    "freshness": freshness,
                    "stale": freshness["stale"],
                    "completeness": completeness_fields(
                        None,
                        reason="snapshot integrity verified on read; "
                        "source coverage completeness not asserted",
                    ),
                    "missing_reason": None,
                    "source_last_available": fetched,
                    **licence_fields(source),
                }
            )
        rows = db.execute(
            f"SELECT dataset,count(*),min(fetched),max(fetched) FROM snapshots {where} "
            "GROUP BY dataset"
        ).fetchall()
        snapshots = {}
        for k, n, a, b in rows:
            freshness = _freshness_block(k, b)
            snapshots[k] = {
                "count": n,
                "oldest": a,
                "newest": b,
                "source_last_available": b,
                "freshness": freshness,
                "stale": freshness["stale"],
                "missing_reason": None,
                "usage_scope": provenance.usage_scope(),
                "usage_scopes_allowed": list(USAGE_SCOPES_ALLOWED),
                "valuation_eligible": False,
            }
        all_sources = sorted(
            {r[0] for r in db.execute(f"SELECT DISTINCT source FROM snapshots {where}")}
        )
        newest = max((b for _, _, _, b in rows if b), default=None)
        return {
            "inputs": inventory,
            "total": total,
            "limit": limit,
            "offset": offset,
            "count_rule": "count active snapshots by dataset",
            "snapshots": snapshots,
            "market_sources": [
                "archive",
                "dolt",
                "apple",
                "massive (permission required)",
            ],
            "unsupported": ["estimates"],
            **_envelope(
                sources=all_sources,
                retrieved_at=newest,
                freshness=_unknown_freshness(
                    "per-input and per-dataset freshness included"
                ),
                complete=None,
                completeness_reason=(
                    "inventory of stored snapshots; source coverage "
                    "completeness not asserted"
                ),
                content_sha256=fingerprint(inventory),
                hash_scope="returned inputs page",
                missing_reason=(
                    None if total else "no_snapshots_ingested"
                ),
                source_last_available=newest,
            ),
        }


@app.get("/v1/catalog")
def catalog(
    dataset: str = Query("", max_length=64),
    prefix: str = Query("", max_length=128),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
):
    """Dataset/identity catalog; each row carries provenance + licence.

    Rows include source_url, retrieved_at, content_sha256,
    freshness, completeness, missing_reason, source_last_available,
    usage_scope and display_rights per source. Sources without
    display rights are hidden. The bare-list shape is kept for
    backward compatibility, so the envelope lives on each row.
    """
    massive = (
        ""
        if _massive_authorized()
        else "AND (s.source IS NULL OR NOT is_massive_source(s.source))"
    )
    with closing(_connect(readonly=True)) as db:
        _register_massive(db)
        db.row_factory = sqlite3.Row
        rows = []
        for row in db.execute(
            f"""SELECT j.dataset,j.identity,j.attempted,j.status,s.fetched,s.sha256,s.source
        FROM jobs j LEFT JOIN snapshots s USING(dataset,identity)
        WHERE (?='' OR j.dataset=?) AND substr(j.identity,1,length(?))=?
        {massive}
        ORDER BY j.dataset,j.identity LIMIT ? OFFSET ?""",
            (dataset, dataset, prefix, prefix, limit, offset),
        ):
            entry = dict(row)
            freshness = _freshness_block(
                entry["dataset"], entry["fetched"], entry["status"]
            )
            entry.update(
                source_url=entry["source"],
                sources=[entry["source"]] if entry["source"] else [],
                retrieved_at=entry["fetched"],
                content_sha256=entry["sha256"],
                freshness=freshness,
                stale=freshness["stale"],
                completeness=completeness_fields(
                    None,
                    reason="snapshot integrity verified on read; "
                    "source coverage completeness not asserted",
                ),
                missing_reason=(
                    None
                    if entry["fetched"]
                    else "never_ingested_or_last_refresh_failed"
                ),
                source_last_available=entry["fetched"],
                **licence_fields(entry["source"]),
            )
            rows.append(entry)
        return rows


# --------------------------------------------------------------------------
# Issuer / dataset reads
# --------------------------------------------------------------------------


@app.get("/v1/securities")
def securities(
    q: str = Query("", max_length=100),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
    limit: int = Query(50, ge=1, le=500),
):
    doc = _read("directory", "US")
    data = doc.get("data")
    if not isinstance(data, list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    rows = []
    for r in data:
        if not isinstance(r, dict):
            continue
        ticker = r.get("ticker") if isinstance(r.get("ticker"), str) else ""
        name = r.get("name") if isinstance(r.get("name"), str) else ""
        if q.upper() in ticker.upper() or q.casefold() in name.casefold():
            rows.append(r)
    index = _identity_index()
    page = []
    for r in rows[offset : offset + limit]:
        row = dict(r)
        ticker = row.get("ticker") if isinstance(row.get("ticker"), str) else ""
        candidates = _candidate_instruments(ticker, index) if ticker else []
        chosen, ambiguous = _choose_candidate(
            {"cik": row.get("cik")}, candidates
        )
        row["cik10"] = _norm_cik(row.get("cik"))
        if chosen is not None and not ambiguous:
            row.update(
                exchange_mic=chosen["exchange_mic"],
                currency=chosen["currency"],
                share_class=chosen["share_class"],
                share_class_reason=chosen["share_class_reason"],
                share_class_source=chosen.get("share_class_source"),
                share_class_evidence=chosen.get("share_class_evidence"),
                instrument_id=chosen["instrument_id"],
                identity_complete=chosen["identity_complete"],
                incomplete_for_valuation=chosen[
                    "incomplete_for_valuation"
                ],
                valuation_missing_fields=chosen.get(
                    "valuation_missing_fields", []
                ),
                identity_missing_fields=chosen["identity_missing_fields"],
                identity_missing_reason=chosen["identity_missing_reason"],
            )
        else:
            row.update(
                exchange_mic=None,
                currency=None,
                share_class=None,
                share_class_reason="not_stated_by_source_not_inferred_from_symbol",
                share_class_source=None,
                share_class_evidence=None,
                instrument_id=None,
                identity_complete=False,
                incomplete_for_valuation=True,
                valuation_missing_fields=[
                    "currency", "exchange_mic", "share_class"
                ],
                identity_missing_reason=(
                    "ambiguous_symbol_multiple_instruments"
                    if ambiguous
                    else "instrument_not_resolved"
                ),
                identity_candidates=candidates,
            )
        page.append(row)
    doc.update(total=len(rows), data=page)
    doc["identity_provenance"] = index["provenance"]
    evidence = doc.setdefault("evidence", {})
    if isinstance(evidence, dict):
        evidence["returned_rows"] = [
            {
                "id": fingerprint([doc.get("source_sha256"), r]),
                "filtered_index": offset + i,
            }
            for i, r in enumerate(doc["data"])
        ]
    if not rows:
        doc["missing_reason"] = "no_securities_matching_query"
    return _enrich_doc(doc, "directory", "US")


def _validate_cik(cik):
    """Padded CIK or honest 422 (zero is not a CIK)."""
    padded = _norm_cik(cik)
    if padded is None:
        raise HTTPException(422, "INVALID_CIK")
    return padded


def _cik_identity_fields(cik, index=None):
    """Identity fields for a CIK route; instrument only if unique."""
    index = index or _identity_index()
    tickers, candidates = _cik_candidates(cik, index)
    if len(candidates) == 1:
        fields = _identity_fields(candidates[0])
    else:
        fields = {
            "symbol": tickers[0] if len(tickers) == 1 else None,
            "cik": cik,
            "cik_missing_reason": None,
            "instrument_id": None,
            "instrument_id_missing_reason": (
                "multiple_instruments_for_cik"
                if candidates
                else "no_instrument_in_directory_for_cik"
            ),
            "identity_complete": False,
            "identity_missing_reason": (
                "multiple_instruments_for_cik"
                if candidates
                else "no_instrument_in_directory_for_cik"
            ),
        }
    fields["tickers"] = tickers
    fields["instrument_candidates"] = candidates
    fields["identity_provenance"] = index["provenance"]
    return fields


# Submissions documents state no securities class title in their
# standard fields (name/tickers/exchanges/SIC/...). A class is taken
# from submissions only when a stored document explicitly carries one
# of these stated class-title fields; otherwise the listings Security
# Name is the stated evidence and submissions contribute nothing.
_SUBMISSIONS_CLASS_FIELDS = (
    "security12bTitle",
    "securitiesClassTitle",
    "securityClassTitle",
    "classTitle",
    "shareClass",
)


def _submissions_share_class(data):
    """Stated class title in a submissions doc, or explicit null."""
    if isinstance(data, dict):
        for field in _SUBMISSIONS_CLASS_FIELDS:
            title = data.get(field)
            if isinstance(title, str) and title.strip():
                parsed = market.share_class_from_security_name(title)
                if parsed["share_class"]:
                    return {
                        "share_class": parsed["share_class"],
                        "share_class_source": (
                            "submissions_" + field
                        ),
                        "share_class_evidence": title.strip(),
                        "share_class_reason": None,
                    }
                return {
                    "share_class": None,
                    "share_class_source": None,
                    "share_class_evidence": title.strip(),
                    "share_class_reason": parsed["share_class_reason"],
                }
    return {
        "share_class": None,
        "share_class_source": None,
        "share_class_evidence": None,
        "share_class_reason": (
            "submissions_states_no_securities_class_title"
        ),
    }


def _sic_for_cik(cik_key):
    """Stated SIC from the stored submissions snapshot, or None."""
    try:
        doc = _read("submissions", cik_key)
    except HTTPException as exc:
        if exc.status_code == 404:
            return None
        raise
    data = doc.get("data")
    return data.get("sic") if isinstance(data, dict) else None


def _profile_doc(cik_key, identity):
    doc = _read("submissions", cik_key)
    data = doc.get("data")
    if not isinstance(data, dict):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    doc["data"] = {
        k: data.get(k)
        for k in (
            "name",
            "cik",
            "sic",
            "sicDescription",
            "tickers",
            "exchanges",
            "fiscalYearEnd",
            "formerNames",
        )
    }
    doc["data"].update(_submissions_share_class(data))
    doc.update(identity)
    doc["cik"] = cik_key
    return _enrich_doc(doc, "submissions", cik_key)


@app.get("/v1/issuers/{symbol}")
def profile(symbol: str = PathParam(..., min_length=1, max_length=32)):
    """Issuer profile by symbol; resolved CIK + instrument included.

    Ambiguous symbol/share class is 409 with candidates; prefer
    /v1/companies/{cik}/profile for stable identity.
    """
    index = _identity_index()
    candidate = _resolve_symbol(symbol, index)
    identity = _identity_fields(candidate)
    identity["identity_provenance"] = index["provenance"]
    return _profile_doc(candidate["cik"], identity)


def _load_filings(cik_key):
    """Submissions doc + merged filing table for one CIK.

    Follows filings.files archive pages stored at ingest time and
    merges with recent, deduplicated by accession. A page that was
    never ingested is reported as missing, never silently treated
    as a complete history. A CIK with no ingested submissions
    snapshot raises the honest 404 NOT_INGESTED from _read: it
    means "not stored locally", not "company does not exist".
    """
    doc = _read("submissions", cik_key)
    data = doc.get("data")
    recent = (
        data.get("filings", {}).get("recent")
        if isinstance(data, dict) and isinstance(data.get("filings"), dict)
        else None
    )
    if not isinstance(recent, dict) or not isinstance(recent.get("form"), list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    try:
        archive_refs = ingest.submission_archive_refs(data)
    except ValueError:
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    tables = [recent]
    missing_archives = []
    archive_sources = []
    for name in archive_refs:
        try:
            page = _read(
                "submissions-archive", ingest.archive_identity(cik_key, name)
            )
        except HTTPException as exc:
            if exc.status_code == 404:
                missing_archives.append(name)
                continue
            raise
        if not isinstance(page.get("data"), dict):
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        tables.append(page["data"])
        if page.get("source"):
            archive_sources.append(page["source"])
    try:
        merged = ingest.merge_filing_tables(tables)
    except ValueError:
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    return doc, data, merged, archive_refs, missing_archives, archive_sources


def _normalized_filing(row, cik_key):
    """Clean filing schema shared by symbol- and CIK-keyed routes."""
    try:
        cik_int = int(cik_key)
    except (TypeError, ValueError):
        cik_int = None
    accession = row.get("accessionNumber")
    if not isinstance(accession, str) or not accession:
        accession = None
    form = row.get("form") if isinstance(row.get("form"), str) else None
    primary = row.get("primaryDocument")
    if not isinstance(primary, str) or not primary:
        primary = None
    primary_url = None
    primary_reason = None
    if accession and cik_int is not None and primary:
        segments = primary.split("/")
        if any(seg in ("", ".", "..") for seg in segments):
            primary_reason = "primary_document_path_not_safe_to_link"
        else:
            primary_url = (
                f"https://www.sec.gov/Archives/edgar/data/{cik_int}/"
                f"{accession.replace('-', '')}/"
                + "/".join(quote(seg) for seg in segments)
            )
    elif primary is None:
        primary_reason = "primary_document_not_reported_by_source"
    period = row.get("reportDate")
    if not isinstance(period, str) or not period:
        period = None
    return {
        "cik": str(cik_key).zfill(10) if cik_key else None,
        "accession": accession,
        "form": form,
        "filed_at": row.get("filingDate"),
        "accepted_at": row.get("acceptanceDateTime"),
        "period": period,
        "period_missing_reason": (
            None if period else "report_date_not_reported_by_source"
        ),
        "primary_document": primary,
        "primary_document_url": primary_url,
        "primary_document_url_missing_reason": primary_reason,
        "filing_index_url": (
            f"https://www.sec.gov/Archives/edgar/data/{cik_int}/"
            f"{accession.replace('-', '')}/{accession}-index.html"
            if cik_int is not None and accession
            else None
        ),
        "is_amendment": bool(form and form.upper().endswith("/A")),
        "items": row.get("items"),
        "size": row.get("size"),
        "is_xbrl": row.get("isXBRL"),
        "is_inline_xbrl": row.get("isInlineXBRL"),
        "missing_reason": None,
    }


def _filings_page(cik_key, form, offset, limit, normalized_only, identity=None):
    doc, data, table, archive_refs, missing_archives, archive_sources = (
        _load_filings(cik_key)
    )
    # Filter to indices first; build row dicts only for the page.
    indices = [
        i
        for i, f in enumerate(table["form"])
        if not form or (isinstance(f, str) and f == form.upper())
    ]
    rows = []
    for i in indices[offset : offset + limit]:
        raw_row = {
            k: (v[i] if isinstance(v, list) and i < len(v) else None)
            for k, v in table.items()
        }
        normalized = _normalized_filing(raw_row, cik_key)
        if normalized_only:
            rows.append(normalized)
        else:
            # Backward compatible: raw SEC column names stay, the
            # normalized fields are added alongside them.
            raw_row["filing_url"] = normalized["filing_index_url"]
            raw_row.update(normalized)
            rows.append(raw_row)
    sources = sorted(
        {s for s in [doc.get("source"), *archive_sources] if s}
    )
    doc.update(
        scope=(
            "SEC submissions recent plus archived filings.files pages"
            if not missing_archives
            else "SEC submissions recent plus ingested archive pages; "
            "history incomplete, archive pages missing"
        ),
        cik=str(cik_key).zfill(10),
        form_filter=form.upper() if form else None,
        total=len(indices),
        limit=limit,
        offset=offset,
        data=rows,
        archive_pages_expected=len(archive_refs),
        archive_pages_loaded=len(archive_refs) - len(missing_archives),
        archive_pages_missing=missing_archives,
        history_complete=not missing_archives,
        sources=sources,
        missing_reason=(
            None
            if indices
            else "no_filings_matching_form"
            if form
            else "no_filings_in_submissions_snapshot"
        ),
    )
    if identity:
        doc.update(identity)
        doc["cik"] = str(cik_key).zfill(10)
    return _enrich_doc(
        doc,
        "submissions",
        cik_key,
        complete=not missing_archives,
        completeness_reason=(
            None
            if not missing_archives
            else "archive pages missing: " + ", ".join(missing_archives)
        ),
    )


@app.get("/v1/issuers/{symbol}/filings")
def filings(
    symbol: str = PathParam(..., min_length=1, max_length=32),
    form: str | None = Query(None, max_length=32),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
    limit: int = Query(50, ge=1, le=500),
):
    """Filings by ticker (raw SEC columns plus normalized fields).

    Prefer the CIK-keyed route for stable identity: tickers can be
    reused or ambiguous. history_complete=false means archive pages
    were never ingested; the rows served are flagged, not hidden.
    """
    index = _identity_index()
    candidate = _resolve_symbol(symbol, index)
    identity = _identity_fields(candidate)
    identity["identity_provenance"] = index["provenance"]
    return _filings_page(
        candidate["cik"], form, offset, limit, False, identity
    )


@app.get("/v1/companies/{cik}/filings")
def company_filings(
    cik: str = PathParam(
        ..., pattern=r"^[0-9]{1,10}$", description="SEC CIK, 1-10 digits"
    ),
    form: str | None = Query(
        None, max_length=32, description="Exact form filter, e.g. 10-K"
    ),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
    limit: int = Query(50, ge=1, le=500),
):
    """Filings by CIK: clean, versioned, normalized schema.

    Each row: cik, accession, form, filed_at, accepted_at, period
    (null plus period_missing_reason when unreported),
    primary_document, primary_document_url, filing_index_url,
    is_amendment. Pagination via limit/offset with total. A form
    filter matching nothing is 200 with total=0 and missing_reason,
    not 404. 404 NOT_INGESTED means no submissions snapshot is
    stored locally for this CIK; it does not assert the company
    does not exist. Same bearer auth as every other /v1 route.
    """
    cik_key = _validate_cik(cik)
    return _filings_page(
        cik_key, form, offset, limit, True, _cik_identity_fields(cik_key)
    )


def _facts_doc(cik_key, concept, taxonomy, identity):
    # Whole document by design; core caches the verified read.
    doc = _read("facts", cik_key)
    if concept:
        data = doc.get("data")
        try:
            doc["data"] = data["facts"][taxonomy][concept]
        except (KeyError, TypeError):
            raise HTTPException(404, "CONCEPT_NOT_REPORTED")
        doc.update(taxonomy=taxonomy, concept=concept)
    doc.update(identity)
    doc["cik"] = cik_key
    return _enrich_doc(doc, "facts", cik_key)


@app.get("/v1/issuers/{symbol}/facts")
def facts(
    symbol: str = PathParam(..., min_length=1, max_length=32),
    concept: str | None = Query(None, max_length=128),
    taxonomy: str = Query("us-gaap", max_length=64),
):
    """Company facts by symbol; resolved CIK + instrument included.

    Ambiguous symbol/share class is 409 with candidates; prefer
    /v1/companies/{cik}/facts.
    """
    index = _identity_index()
    candidate = _resolve_symbol(symbol, index)
    identity = _identity_fields(candidate)
    identity["identity_provenance"] = index["provenance"]
    return _facts_doc(candidate["cik"], concept, taxonomy, identity)


def _submissions_doc(cik_key, identity):
    # Whole document by design; core caches the verified read.
    doc = _read("submissions", cik_key)
    doc.update(identity)
    doc["cik"] = cik_key
    return _enrich_doc(doc, "submissions", cik_key)


@app.get("/v1/issuers/{symbol}/submissions")
def submissions(symbol: str = PathParam(..., min_length=1, max_length=32)):
    """Submissions document by symbol; resolved CIK included.

    Ambiguous symbol/share class is 409 with candidates; prefer
    /v1/companies/{cik}/submissions.
    """
    index = _identity_index()
    candidate = _resolve_symbol(symbol, index)
    identity = _identity_fields(candidate)
    identity["identity_provenance"] = index["provenance"]
    return _submissions_doc(candidate["cik"], identity)


@app.get("/v1/treasury/{year}")
def treasury(year: int = PathParam(..., ge=1900, le=2100)):
    return _enrich_doc(_read("treasury", str(year)), "treasury", str(year))


@app.get("/v1/data/{dataset}/{key}")
def dataset_rows(
    dataset: str = PathParam(..., min_length=1, max_length=64),
    key: str = PathParam(..., min_length=1, max_length=128),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
    symbol: str = Query("", max_length=32),
):
    if dataset not in DATASETS:
        raise HTTPException(404, "UNKNOWN_DATASET")
    try:
        doc = _read(dataset, key)  # rights-checked in core
    except HTTPException as exc:
        # No snapshot to serve: if the last collector attempt
        # failed source-unavailable (e.g. notices HTTP 403), the
        # 404 states that reason structurally instead of a bare
        # NOT_INGESTED, so API consumers see why data is absent.
        if exc.status_code == 404:
            record = _source_unavailable(dataset, key)
            if record:
                raise HTTPException(
                    404,
                    {
                        "code": "NOT_INGESTED",
                        "error_code": "SOURCE_UNAVAILABLE",
                        "dataset": dataset,
                        "identity": key,
                        "complete": False,
                        "missing_reason": record["reason"],
                        "source_unavailable_reason": record["reason"],
                        "source_unavailable": record,
                        "completeness": completeness_fields(
                            False,
                            reason=record["reason"],
                            layers={
                                "snapshot_integrity": {
                                    "complete": False,
                                    "missing_reason": (
                                        "no_snapshot_stored"
                                    ),
                                },
                                "source_availability": {
                                    "complete": False,
                                    "missing_reason": record["reason"],
                                    "source_unavailable": record,
                                },
                            },
                        ),
                    },
                ) from None
        raise
    rows = doc.get("data")
    if not isinstance(rows, list):
        raise HTTPException(400, "Use the issuer endpoints")
    if symbol:
        rows = [
            r
            for r in rows
            if isinstance(r, dict)
            and isinstance(r.get("symbol") or r.get("ticker"), str)
            and (r.get("symbol") or r.get("ticker")).upper() == symbol.upper()
        ]
    page = rows[offset : offset + limit]
    if dataset in ("prices", "actions", "directory", "listings"):
        # Identity join: currency/exchange_mic/instrument_id/
        # share_class/cik from directory+listings where supported;
        # unenrichable rows are flagged identity_complete=false
        # with identity_missing_reason, never relabelled.
        index = _identity_index()
        if dataset == "prices":
            page = _enrich_price_rows(page, index)
        elif dataset == "actions":
            page = _enrich_action_rows(page, index)
        else:
            enriched_page = []
            for r in page:
                if not isinstance(r, dict):
                    enriched_page.append(r)
                    continue
                row = dict(r)
                ticker = row.get("symbol") or row.get("ticker")
                candidates = (
                    _candidate_instruments(ticker, index)
                    if isinstance(ticker, str)
                    else []
                )
                chosen, ambiguous = _choose_candidate(row, candidates)
                row["cik10"] = _norm_cik(row.get("cik")) or (
                    chosen or {}
                ).get("cik")
                if chosen is not None and not ambiguous:
                    for field in (
                        "exchange_mic",
                        "currency",
                        "share_class",
                        "share_class_reason",
                        "share_class_source",
                        "share_class_evidence",
                        "instrument_id",
                        "identity_complete",
                        "incomplete_for_valuation",
                        "valuation_missing_fields",
                        "identity_missing_fields",
                        "identity_missing_reason",
                    ):
                        if row.get(field) is None:
                            row[field] = chosen.get(field)
                else:
                    row.update(
                        identity_complete=False,
                        identity_missing_reason=(
                            "ambiguous_symbol_multiple_instruments"
                            if ambiguous
                            else "instrument_not_resolved"
                        ),
                        identity_candidates=candidates,
                    )
                enriched_page.append(row)
            page = enriched_page
        doc.update(_identity_summary(page, index))
        if dataset == "prices":
            dates = [
                r["date"]
                for r in rows
                if isinstance(r, dict) and isinstance(r.get("date"), str)
            ]
            if dates:
                doc["source_last_available"] = max(dates)
    doc.update(total=len(rows), limit=limit, offset=offset, data=page)
    if not rows:
        # An empty result is never complete, whatever the
        # snapshot layer says; the reason is stated.
        doc["missing_reason"] = (
            "no_rows_matching_symbol" if symbol else "snapshot_has_no_rows"
        )
        doc["complete"] = False
        prior = doc.get("completeness") or {}
        doc["completeness"] = completeness_fields(
            False,
            prior.get("incomplete_partitions") or [],
            doc["missing_reason"],
            layers={
                "snapshot_integrity": {
                    "complete": True,
                    "reason": "stored bytes replay to served body",
                },
                "result_coverage": {
                    "complete": False,
                    "missing_reason": doc["missing_reason"],
                },
            },
        )
    evidence = doc.setdefault("evidence", {})
    if isinstance(evidence, dict):
        evidence["returned_rows"] = [
            {
                "id": fingerprint([doc.get("source_sha256"), r]),
                "filtered_index": offset + i,
            }
            for i, r in enumerate(doc["data"])
        ]
    # A failed refresh never blocks the read: the last verified
    # snapshot is served, labelled stale/failed by its age.
    doc["freshness"] = _freshness_block(
        dataset, doc.get("stored_at"), _job_status(dataset, key)
    )
    record = _source_unavailable(
        dataset, key, last_success=doc.get("stored_at")
    )
    if record:
        # Reason visible on the dataset response itself (not
        # only collector exit / status): structured record plus
        # missing_reason/completeness when the served snapshot
        # is stale, so it never reads as a clean complete read.
        doc["source_unavailable"] = record
        doc["source_unavailable_reason"] = record["reason"]
        if doc["freshness"].get("stale"):
            if not doc.get("missing_reason"):
                doc["missing_reason"] = record["reason"]
            doc["complete"] = False
            prior = doc.get("completeness") or {}
            layers = dict(prior.get("layers") or {})
            layers["source_availability"] = {
                "complete": False,
                "missing_reason": record["reason"],
                "source_unavailable": record,
            }
            doc["completeness"] = completeness_fields(
                False,
                prior.get("incomplete_partitions") or [],
                record["reason"],
                layers=layers,
            )
    return _enrich_doc(doc, dataset, key)


# Statement slots/aliases live in collectors.statement_facts
# (STATEMENT_SLOTS): canonical slots, scoped alias tiers, summed
# components only where no total is reported, fail-closed ambiguity,
# latest-fiscal-year gate, SIC financial and conditional N/A rules.
# STATEMENT_CONCEPTS (primary concept per slot) is kept as a name for
# legacy callers; it is not the alias list.
def _statements_doc(cik_key, statement, identity):
    if statement not in STATEMENT_SLOTS:
        raise HTTPException(404, "UNKNOWN_STATEMENT")
    doc = _read("facts", cik_key)
    data = doc.get("data")
    if not isinstance(data, dict):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    sic = _sic_for_cik(cik_key)
    slots = statement_slots(data, statement, sic=sic)
    concept_objects = statement_concept_objects(data, statement)
    filled = [name for name, slot in slots.items()
              if slot["status"] == "filled"]
    ambiguous = [name for name, slot in slots.items()
                 if slot["status"] == "ambiguous"]
    not_applicable = [name for name, slot in slots.items()
                      if slot["status"] == "not_applicable"]
    missing_slots = [name for name, slot in slots.items()
                     if slot["status"] == "missing"
                     and not slot.get("completeness_exempt")]
    # Legacy missing list: primary concept name of every slot that is
    # missing or ambiguous (not-applicable slots are explicit, not
    # missing). Slot-level truth is in ``slots``.
    missing = [
        slots[name]["primary_concept"]
        for name in missing_slots + ambiguous
    ]
    doc.update(
        data=concept_objects,
        slots=slots,
        slots_filled=filled,
        slots_missing=missing_slots,
        slots_ambiguous=ambiguous,
        slots_not_applicable=not_applicable,
        missing=missing,
        sic=sic,
        shares_outstanding=_shares_outstanding(data),
        scope=(
            "Canonical statement slots filled by scoped standard-"
            "taxonomy alias concepts (us-gaap/ifrs-full/dei and exact-"
            "name extension concepts), latest fiscal year gate; raw "
            "concepts verbatim, slot provenance in slots"
        ),
    )
    if statement == "income":
        # Canonical cost-of-revenue decision per annual period:
        # reconciliation-based, fail-closed, with rejected candidates
        # and reasons preserved. Raw concepts above stay verbatim.
        doc["selections"] = {
            "cost_of_revenue": annual_cost_of_revenue_selections(
                data, cik=cik_key
            )
        }
    if not concept_objects:
        raise HTTPException(404, "NO_MATCHING_CONCEPTS")
    if missing:
        doc["missing_reason"] = "concepts_not_reported:" + ",".join(missing)
    doc.update(identity)
    doc["cik"] = cik_key
    # Completeness contract: the statement report is complete when
    # every slot is filled, explicitly not-applicable, or explicitly
    # missing/ambiguous with a stated reason -- and at least one slot
    # is filled. Slot gaps stay named in missing/slots; completeness
    # here states the report's truthfulness, it does not force a
    # bank's unclassified balance sheet or a no-dividend year into a
    # fabricated fill. ``slots_complete`` is the stricter all-filled
    # reading.
    doc["slots_complete"] = bool(slots) and not missing_slots and not ambiguous
    return _enrich_doc(
        doc,
        "facts",
        cik_key,
        complete=bool(filled),
        completeness_reason=(
            None
            if doc["slots_complete"]
            else "every slot filled, not-applicable, or explicitly "
            "missing/ambiguous with reason; see slots"
            if filled
            else "no statement slot filled for latest fiscal year"
        ),
    )


@app.get("/v1/stocks/{symbol}/statements/{statement}")
def statements(
    symbol: str = PathParam(..., min_length=1, max_length=32),
    statement: str = PathParam(..., min_length=1, max_length=32),
):
    """Selected statement concepts by symbol; resolved CIK included.

    Ambiguous symbol/share class is 409 with candidates.
    """
    index = _identity_index()
    candidate = _resolve_symbol(symbol, index)
    identity = _identity_fields(candidate)
    identity["identity_provenance"] = index["provenance"]
    return _statements_doc(candidate["cik"], statement, identity)


@app.get("/v1/companies/{cik}/statements/{statement}")
def company_statements(
    cik: str = PathParam(..., pattern=r"^[0-9]{1,10}$"),
    statement: str = PathParam(..., min_length=1, max_length=32),
):
    """Selected statement concepts by CIK (mirror of symbol route)."""
    cik_key = _validate_cik(cik)
    return _statements_doc(
        cik_key, statement, _cik_identity_fields(cik_key)
    )


# --------------------------------------------------------------------------
# Market / combined / universe / session
# --------------------------------------------------------------------------


def _universe_sources(provider):
    """Distinct source URLs behind a universe audit; never raises."""
    providers = providers_included(provider)
    try:
        with closing(_connect(readonly=True)) as db:
            _register_massive(db)
            massive = (
                "" if _massive_authorized() else " AND NOT is_massive_source(source)"
            )
            sources = {
                r[0]
                for r in db.execute(
                    "SELECT DISTINCT source FROM snapshots "
                    "WHERE dataset IN ('directory','listings','facts')"
                    + massive
                )
                if r[0]
            }
            tables = {
                r[0]
                for r in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            if "batches" in tables:
                sources |= {
                    r[0]
                    for r in db.execute(
                        "SELECT DISTINCT source FROM batches "
                        "WHERE provider IN (%s)%s"
                        % (",".join("?" * len(providers)), massive),
                        providers,
                    )
                    if r[0]
                }
            return sorted(sources)
    except (FileNotFoundError, sqlite3.Error):
        return []


@app.get("/v1/universe/{session}")
def universe(
    session: date,
    provider: ProviderParam = Query(..., description=PROVIDER_DESCRIPTION),
    include_sources: bool = False,
    include_incomplete: bool = Query(
        False, description=INCLUDE_INCOMPLETE_DESCRIPTION
    ),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
    limit: int = Query(100, ge=1, le=1000),
):
    """Session universe for one pinned provider (required, no default).

    provider=combined is explicit only; providers_included lists the
    merged set and each row's providers_on_date shows who reported.
    Incomplete partitions are rejected 409 by default; pass
    include_incomplete=true for flagged rows. Rows carry
    missing_reason and source_last_available (last price date).
    """
    if provider == "massive" and not _massive_authorized():
        raise HTTPException(403, "DISPLAY_RIGHTS_REQUIRED")
    try:
        summary, rows = audit(session.isoformat(), provider, include_sources)
    except LookupError:
        raise HTTPException(503, "DIRECTORIES_MISSING")
    if not isinstance(summary, dict) or not isinstance(rows, list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    incomplete = summary.get("incomplete_partitions", [])
    if "complete" in summary:
        complete = bool(summary["complete"])
    elif isinstance(incomplete, int):
        complete = incomplete == 0
    else:
        complete = not incomplete
    # The audit reports a count plus per-partition details; the 409
    # detail and the completeness block carry the list shape every
    # other market route uses, while the top-level count is kept.
    incomplete_details = summary.get("incomplete_partition_details")
    if not isinstance(incomplete_details, list):
        incomplete_details = (
            incomplete if isinstance(incomplete, list) else []
        )
    # Standard reject triple everywhere it surfaces in the audit
    # summary (top level, per-partition details, layers).
    _normalize_reject_surfaces(summary)
    _normalize_reject_surfaces(incomplete_details)
    if isinstance(incomplete, list):
        _normalize_reject_surfaces(incomplete)
    _reject_incomplete(
        complete, incomplete_details, include_incomplete,
        missing_reason=summary.get("missing_reason"),
    )
    index = _identity_index()
    page = []
    for row in rows[offset : offset + limit]:
        if isinstance(row, dict):
            row = dict(row)
            symbol = row.get("symbol")
            candidates = (
                _candidate_instruments(symbol, index)
                if isinstance(symbol, str)
                else []
            )
            chosen, ambiguous = _choose_candidate(row, candidates)
            row["cik"] = _norm_cik(row.get("cik")) or (chosen or {}).get("cik")
            row["cik_missing_reason"] = (
                None if row["cik"] else "issuer_cik_not_stated_by_source"
            )
            if not row.get("instrument_id"):
                row["instrument_id"] = (chosen or {}).get("instrument_id")
            row["instrument_id_missing_reason"] = (
                None if row.get("instrument_id") else "exchange_mic_unknown"
            )
            row.update(market.identity_completeness(row))
            if ambiguous:
                row["identity_candidates"] = candidates
            row.setdefault("source_last_available", row.get("last_price"))
            if "missing_reason" not in row:
                status = row.get("price_status")
                row["missing_reason"] = (
                    None
                    if status == "observed"
                    else "no_price_observed_for_session"
                    if status == "missing"
                    else "only_older_price_available"
                    if status == "older_only"
                    else None
                )
        page.append(row)
    freshness = _market_freshness("prices", provider)
    evidence = summary.get("evidence") if isinstance(summary.get("evidence"), dict) else {}
    missing_prices = summary.get("missing_session_prices")
    return {
        "summary": summary,
        "provider": provider,
        "providers_included": providers_included(provider),
        "provider_semantics": _provider_semantics(provider),
        "include_incomplete": include_incomplete,
        "total": len(rows),
        "limit": limit,
        "offset": offset,
        "complete": complete,
        "incomplete_partitions": incomplete,
        "incomplete_partition_details": incomplete_details,
        "rejected": summary.get("rejected", 0),
        **_reject_fields(summary),
        "completeness_layers": summary.get("completeness_layers"),
        "rows": page,
        **_identity_summary(page, index),
        **_envelope(
            sources=_universe_sources(provider),
            retrieved_at=freshness.get("last_success"),
            freshness=freshness,
            complete=complete,
            incomplete_partitions=incomplete_details,
            completeness_reason=(
                None
                if complete
                else summary.get("missing_reason")
                or "incomplete partitions; see summary"
            ),
            content_sha256=evidence.get("source_set_sha256")
            or fingerprint(page),
            hash_scope=(
                "source set" if evidence.get("source_set_sha256") else "returned rows page"
            ),
            missing_reason=(
                summary.get("missing_reason")
                or (
                    "missing_session_prices_reported_in_summary"
                    if isinstance(missing_prices, int) and missing_prices
                    else None
                )
            ),
            source_last_available=session.isoformat(),
            provider=provider,
            completeness_layers=summary.get("completeness_layers"),
        ),
        # Multiple inputs feed the audit, so sources is the list;
        # per-input evidence receipts need include_sources=true.
        "source_url_missing_reason": (
            "multiple sources; see sources"
            + (
                " and summary.inputs receipts"
                if include_sources
                else "; pass include_sources=true for receipts"
            )
        ),
    }


def _check_period(start, end, max_days):
    if start > end:
        raise HTTPException(422, "INVALID_PERIOD")
    if (end - start).days > max_days:
        raise HTTPException(422, "DATE_RANGE_TOO_LARGE")


def _symbol_market_identity(symbol, index):
    """Hint candidate for a symbol market read, or 409 if ambiguous.

    An unknown symbol is not blocked: stored observations for a
    delisted/unknown symbol are served flagged identity-incomplete.
    A symbol stored data maps to several instruments is 409 with
    candidates, never a silent pick.
    """
    candidates = _candidate_instruments(symbol, index)
    if len(candidates) > 1:
        raise _ambiguous_error(symbol, candidates)
    return candidates[0] if candidates else None



# ---------------------------------------------------------------------------
# Corporate-action completeness marking (bundle section + endpoint
# share this one reading, so they cannot disagree).
#
# A type (splits / dividends) is complete only when a source was
# actually collected for it and every relevant collected partition
# is certified complete: an "actions" partition is symbol-scoped
# and covers both types (archive events / issuer page), a
# "splits"/"dividends" partition covers its own type (symbol-scoped,
# or a month/day/year partition covering every symbol in that
# period). Empty is then a stated fact -- complete with
# empty_reason "no_actions_reported_by_source" (per type:
# "no_splits_reported_by_source" / "no_dividends_reported_by_source")
# -- never incomplete merely for having no rows. No collected
# partition for a type is not_collected (incomplete,
# "<type>_not_collected"); a collected partition that is
# unverified, certified incomplete, or has rejected rows is a
# partial source failure (incomplete, listed in
# incomplete_partitions). For a dated endpoint range, month/day/
# year partitions must cover the whole range (every month, every
# weekday, every year respectively, from one provider -- coverage
# is never spliced across providers) or the type is incomplete
# with "<type>_not_collected_for_full_range"; the bundle has no
# range, so collected partitions complete it for their stated
# scope and the scope limit is named in gap_reasons. Overall
# complete requires both types complete for every symbol.
# ---------------------------------------------------------------------------

_ACTION_KINDS = ("splits", "dividends")


def _action_partition_scope(kind, partition, symbol):
    """(covered kinds, coverage) for a batch partition, or None.

    Coverage is "symbol" (full symbol history), "month:YYYY-MM",
    "day:YYYY-MM-DD" or "year:YYYY". A partition that does not
    cover this symbol is irrelevant evidence, never counted.
    """
    if not isinstance(partition, str) or not partition:
        return None
    if kind == "actions":
        return (_ACTION_KINDS, "symbol") if partition == symbol else None
    if kind not in _ACTION_KINDS:
        return None
    if partition == symbol:
        return ((kind,), "symbol")
    suffix = None
    if partition.startswith(symbol + "-"):
        suffix = partition[len(symbol) + 1:]
    elif re.fullmatch(r"\d{4}(-\d{2}){0,2}", partition):
        suffix = partition
    if suffix is None:
        return None
    if re.fullmatch(r"\d{4}-\d{2}", suffix):
        return ((kind,), "month:" + suffix)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", suffix):
        return ((kind,), "day:" + suffix)
    if re.fullmatch(r"\d{4}", suffix):
        return ((kind,), "year:" + suffix)
    # Symbol-prefixed partition of unknown cadence: symbol-scoped.
    return ((kind,), "symbol") if partition.startswith(symbol + "-") else None


def _coverage_interval(coverage):
    """[first, last] dates a coverage scope spans, or None=symbol."""
    kind, _, value = coverage.partition(":")
    if kind == "month":
        year, month = int(value[:4]), int(value[5:7])
        first = date(year, month, 1)
        last = (
            date(year + 1, 1, 1) if month == 12
            else date(year, month + 1, 1)
        ) - timedelta(days=1)
        return first, last
    if kind == "day":
        day = date.fromisoformat(value)
        return day, day
    if kind == "year":
        return date(int(value), 1, 1), date(int(value), 12, 31)
    return None


def _coverage_covers_range(partitions, start, end):
    """True when one provider's complete partitions cover the range."""
    if start is None or end is None:
        return bool(partitions)  # bundle: collected scope, stated
    by_provider = {}
    for part in partitions:
        by_provider.setdefault(part["provider"], []).append(part)
    for parts in by_provider.values():
        if any(part["coverage"] == "symbol" for part in parts):
            return True
        intervals = sorted(
            interval for interval in (
                _coverage_interval(part["coverage"]) for part in parts
            ) if interval
        )
        # Day partitions cover weekdays (collectors skip weekends);
        # a full weekday set covers the range.
        days = {
            part["coverage"][4:] for part in parts
            if part["coverage"].startswith("day:")
        }
        if days:
            span = (end - start).days + 1
            weekdays = span // 7 * 5 + sum(
                1 for offset in range(span % 7)
                if (start + timedelta(days=offset)).weekday() < 5
            ) if span <= 3660 else None
            if weekdays is not None and len(days) >= weekdays:
                cursor, covered = start, True
                while cursor <= end:
                    if (
                        cursor.weekday() < 5
                        and cursor.isoformat() not in days
                    ):
                        covered = False
                        break
                    cursor += timedelta(days=1)
                if covered:
                    return True
        cursor = start
        for first, last in intervals:
            if first > cursor:
                break
            if last >= cursor:
                cursor = last + timedelta(days=1)
            if cursor > end:
                return True
        if cursor > end:
            return True
    return False


def _not_collected_action_types(symbols, provider=None):
    """Marking shape when no source was collected at all."""
    by_symbol = {}
    for symbol in symbols:
        by_symbol[symbol] = {
            kind: {
                "complete": False, "status": "not_collected",
                "count": 0, "collected_sources": [],
                "missing_reason": f"{kind}_not_collected",
                "empty_reason": None,
            }
            for kind in _ACTION_KINDS
        }
        by_symbol[symbol]["complete"] = False
    return {
        "complete": False,
        "total_count": 0,
        "empty_reason": None,
        "missing_reason": "corporate_actions_not_collected",
        "missing_reasons": [
            "corporate_actions_not_collected",
            "splits_not_collected", "dividends_not_collected",
        ],
        "gap_reasons": [],
        "action_type_completeness": {
            kind: {
                "complete": False, "status": "not_collected",
                "count": 0, "collected_sources": [],
                "missing_reason": f"{kind}_not_collected",
                "empty_reason": None,
                "by_symbol": {
                    symbol: by_symbol[symbol][kind]
                    for symbol in symbols
                },
            }
            for kind in _ACTION_KINDS
        },
        "by_symbol": by_symbol,
        "collected_partitions": [],
        "incomplete_partitions": [
            {
                "provider": provider, "kind": kind, "partition": None,
                "symbol": symbol, "rejected": 0,
                **provenance.empty_reject_fields(),
                "reason": f"{kind}_not_collected",
            }
            for symbol in symbols for kind in _ACTION_KINDS
        ],
        "unverified_partitions": [],
    }


def _corporate_action_marking(db, symbols, providers, start=None,
                              end=None):
    """Collected-source marking for symbols over an optional range.

    ``providers`` is the explicit provider list in scope, or None
    for every stored provider (Massive hidden without display
    authorization). Reads batches/verified status/observations
    only; never claims complete for a source that never ran.
    """
    symbols = [symbol.upper() for symbol in symbols]
    if providers is None:
        providers = [
            name for name in provenance.PROVIDERS
            if name != "combined"
            and (name != "massive" or _massive_authorized())
        ]
    placeholders = ",".join("?" * len(providers))
    batch_rows = db.execute(
        "SELECT provider,kind,partition,source,observed FROM batches "
        f"WHERE provider IN ({placeholders}) "
        "AND kind IN ('actions','splits','dividends') "
        "ORDER BY provider,kind,partition",
        providers,
    ).fetchall()
    collected = []
    for provider, kind, partition, source, observed in batch_rows:
        if provider == "massive" and not _massive_authorized():
            continue
        for symbol in symbols:
            scope = _action_partition_scope(kind, partition, symbol)
            if scope is None:
                continue
            covers, coverage = scope
            interval = _coverage_interval(coverage)
            if (
                start is not None and interval
                and (interval[1] < start or interval[0] > end)
            ):
                continue  # collected, but outside the asked range
            collected.append({
                "symbol": symbol, "provider": provider, "kind": kind,
                "partition": partition, "source": source,
                "observed": observed, "covers": list(covers),
                "coverage": coverage,
            })
    status = {}
    check = getattr(provenance, "check_partitions", None)
    keys = sorted({
        (part["provider"], part["kind"], part["partition"])
        for part in collected
    })
    if callable(check) and keys:
        status = check(db, keys)
    for part in collected:
        entry = status.get(
            (part["provider"], part["kind"], part["partition"])
        ) or {}
        verified = bool(
            entry.get("exists") and entry.get("verified")
            and entry.get("digest_match")
        )
        part["verified"] = verified
        part["complete"] = bool(verified and entry.get("complete"))
        part["rejected"] = entry.get("rejected", 0)
        part["_reject_fields"] = _reject_fields(entry) \
            if entry else provenance.empty_reject_fields()
    # Observation counts per symbol/type in scope.
    counts = {(symbol, kind): 0 for symbol in symbols
              for kind in _ACTION_KINDS}
    tables = {
        r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    if "observations" in tables and symbols:
        where = [
            "symbol IN (%s)" % ",".join("?" * len(symbols)),
            f"provider IN ({placeholders})",
            "kind IN ('actions','splits','dividends')",
        ]
        params = [*symbols, *providers]
        if start is not None:
            where.append("day BETWEEN ? AND ?")
            params += [start.isoformat(), end.isoformat()]
        clause = " AND ".join(where)
        try:
            rows = db.execute(
                "SELECT symbol,kind,"
                "json_extract(payload,'$.type'),count(*) "
                f"FROM observations WHERE {clause} "
                "GROUP BY symbol,kind,json_extract(payload,'$.type')",
                params,
            ).fetchall()
        except sqlite3.Error:
            rows = [
                (symbol, kind, None, count)
                for symbol, kind, count in db.execute(
                    "SELECT symbol,kind,count(*) FROM observations "
                    f"WHERE {clause} GROUP BY symbol,kind",
                    params,
                )
            ]
        for symbol, kind, payload_type, count in rows:
            if kind in _ACTION_KINDS:
                counts[(symbol, kind)] += count
            elif payload_type == "split":
                counts[(symbol, "splits")] += count
            elif payload_type == "dividend":
                counts[(symbol, "dividends")] += count
            else:
                # Untyped actions row: count it in the total only
                # via splits+dividends staying honest is impossible;
                # attribute to neither type's empty claim by
                # counting under both is worse. Track separately.
                counts.setdefault((symbol, "untyped"), 0)
                counts[(symbol, "untyped")] += count
    by_symbol = {}
    missing_reasons = []
    gap_reasons = []
    incomplete = []
    unverified = []
    seen_failed = set()
    for symbol in symbols:
        by_symbol[symbol] = {}
        for kind in _ACTION_KINDS:
            parts = [
                part for part in collected
                if part["symbol"] == symbol and kind in part["covers"]
            ]
            failed = [part for part in parts if not part["complete"]]
            complete_parts = [
                part for part in parts if part["complete"]
            ]
            count = counts.get((symbol, kind), 0)
            sources = [
                {
                    "provider": part["provider"],
                    "kind": part["kind"],
                    "partition": part["partition"],
                    "coverage": part["coverage"],
                    "complete": part["complete"],
                }
                for part in parts
            ]
            if failed:
                reason = (
                    "partition_unverified"
                    if any(not part["verified"] for part in failed)
                    else "partition_incomplete"
                )
                entry = {
                    "complete": False, "status": "incomplete",
                    "count": count, "collected_sources": sources,
                    "missing_reason": reason, "empty_reason": None,
                }
                for part in failed:
                    key = (
                        part["provider"], part["kind"],
                        part["partition"],
                    )
                    if key in seen_failed:
                        continue
                    seen_failed.add(key)
                    item = {
                        "provider": part["provider"],
                        "kind": part["kind"],
                        "partition": part["partition"],
                        "symbol": symbol,
                        "rejected": part["rejected"],
                        **part["_reject_fields"],
                        "completeness_layers": (
                            _normalize_reject_surfaces(
                                (status.get(key) or {}).get(
                                    "completeness_layers"
                                )
                            )
                        ),
                        "reason": (
                            "partition_unverified"
                            if not part["verified"]
                            else "partition_incomplete"
                        ),
                    }
                    incomplete.append(item)
                    if not part["verified"]:
                        unverified.append(item)
            elif not parts:
                entry = {
                    "complete": False, "status": "not_collected",
                    "count": count, "collected_sources": [],
                    "missing_reason": f"{kind}_not_collected",
                    "empty_reason": None,
                }
                incomplete.append({
                    "provider": (
                        providers[0] if len(providers) == 1 else None
                    ),
                    "kind": kind, "partition": None,
                    "symbol": symbol, "rejected": 0,
                    **provenance.empty_reject_fields(),
                    "reason": f"{kind}_not_collected",
                })
            elif not _coverage_covers_range(complete_parts, start, end):
                entry = {
                    "complete": False, "status": "incomplete",
                    "count": count, "collected_sources": sources,
                    "missing_reason": (
                        f"{kind}_not_collected_for_full_range"
                    ),
                    "empty_reason": None,
                }
                incomplete.append({
                    "provider": (
                        providers[0] if len(providers) == 1 else None
                    ),
                    "kind": kind, "partition": None,
                    "symbol": symbol, "rejected": 0,
                    **provenance.empty_reject_fields(),
                    "reason": f"{kind}_not_collected_for_full_range",
                })
            else:
                empty_reason = (
                    f"no_{kind}_reported_by_source"
                    if count == 0
                    and not counts.get((symbol, "untyped"))
                    else None
                )
                entry = {
                    "complete": True, "status": "complete",
                    "count": count, "collected_sources": sources,
                    "missing_reason": None,
                    "empty_reason": empty_reason,
                }
                if empty_reason:
                    gap_reasons.append(empty_reason)
                if start is None and not any(
                    part["coverage"] == "symbol"
                    for part in complete_parts
                ):
                    gap_reasons.append(
                        "coverage_limited_to_collected_partitions:"
                        + kind
                    )
            by_symbol[symbol][kind] = entry
            if entry["missing_reason"] and \
                    entry["missing_reason"] not in missing_reasons:
                missing_reasons.append(entry["missing_reason"])
        by_symbol[symbol]["complete"] = all(
            by_symbol[symbol][kind]["complete"]
            for kind in _ACTION_KINDS
        )
    total_count = sum(
        counts.get((symbol, kind), 0)
        for symbol in symbols
        for kind in (*_ACTION_KINDS, "untyped")
    )
    complete = all(
        by_symbol[symbol]["complete"] for symbol in symbols
    ) and bool(symbols)
    if not collected and total_count == 0:
        missing_reasons = [
            "corporate_actions_not_collected",
            *[reason for reason in missing_reasons
              if reason != "corporate_actions_not_collected"],
        ]
    empty_reason = (
        "no_actions_reported_by_source"
        if complete and total_count == 0 else None
    )
    if empty_reason and empty_reason not in gap_reasons:
        gap_reasons.insert(0, empty_reason)
    action_types = {}
    for kind in _ACTION_KINDS:
        entries = [by_symbol[symbol][kind] for symbol in symbols]
        type_complete = bool(entries) and all(
            entry["complete"] for entry in entries
        )
        type_status = (
            "complete" if type_complete
            else "not_collected"
            if entries and all(
                entry["status"] == "not_collected"
                for entry in entries
            )
            else "incomplete"
        )
        type_missing = next(
            (entry["missing_reason"] for entry in entries
             if entry["missing_reason"]),
            None,
        )
        type_count = sum(entry["count"] for entry in entries)
        action_types[kind] = {
            "complete": type_complete, "status": type_status,
            "count": type_count,
            "collected_sources": [
                source for entry in entries
                for source in entry["collected_sources"]
            ],
            "missing_reason": type_missing,
            "empty_reason": (
                f"no_{kind}_reported_by_source"
                if type_complete and type_count == 0 else None
            ),
            "by_symbol": {
                symbol: by_symbol[symbol][kind] for symbol in symbols
            },
        }
    public_collected = [
        {key: value for key, value in part.items()
         if not key.startswith("_")}
        for part in collected
    ]
    return {
        "complete": complete,
        "total_count": total_count,
        "empty_reason": empty_reason,
        "missing_reason": missing_reasons[0] if missing_reasons else None,
        "missing_reasons": missing_reasons,
        "gap_reasons": list(dict.fromkeys(gap_reasons)),
        "action_type_completeness": action_types,
        "by_symbol": by_symbol,
        "collected_partitions": public_collected,
        "incomplete_partitions": incomplete,
        "unverified_partitions": unverified,
    }


def _market_response(
    symbol,
    kind,
    provider,
    include_incomplete,
    start,
    end,
    limit,
    offset,
    hint=None,
    index=None,
):
    """Shared symbol/CIK market read: pinning + incomplete semantics.

    Corporate actions (kind="actions") carry the shared
    collected-source marking (_corporate_action_marking, the same
    reading as the bundle section): empty from a collected source
    is a 200 complete response with empty_reason
    "no_actions_reported_by_source", splits/dividends are marked
    separately in action_type_completeness, a type never collected
    or a partial source failure is incomplete; a certified
    incomplete/unverified partition keeps the 409-by-default
    contract, while missing type/range coverage serves flagged
    complete=false rows (or an empty list) with the missing
    reason stated, and nothing collected at all stays
    404 NO_OBSERVATIONS.
    """
    end = end or date.today()
    start = start or (end - timedelta(days=MARKET_MAX_DAYS))
    _check_period(start, end, MARKET_MAX_DAYS)
    if provider == "massive" and not _massive_authorized():
        raise HTTPException(403, "DISPLAY_RIGHTS_REQUIRED")
    tables = ["observations", "batches"]
    if provider in ("archive", "combined"):
        tables.append("rejects")
    _require_tables(tables)
    rows, total, meta = _observations(
        symbol.upper(), kind, start.isoformat(), end.isoformat(), provider, limit, offset
    )
    marking = None
    complete = meta["complete"]
    partition_complete = meta["complete"]
    incomplete_partitions = meta["incomplete_partitions"]
    rejected = meta.get("rejected", 0)
    reject_fields = _reject_fields(meta)
    if kind == "actions":
        with closing(_connect(readonly=True)) as db:
            marking = _corporate_action_marking(
                db, [symbol.upper()],
                meta["providers_included"], start, end,
            )
        if not total and not marking["collected_partitions"]:
            # Source never ran for this symbol/provider/range:
            # unavailable, never an empty-but-complete claim.
            raise HTTPException(404, "NO_OBSERVATIONS")
        seen = {
            (item.get("provider"), item.get("kind"),
             item.get("partition"), item.get("reason"))
            for item in incomplete_partitions
            if isinstance(item, dict)
        }
        for item in marking["incomplete_partitions"]:
            key = (
                item.get("provider"), item.get("kind"),
                item.get("partition"), item.get("reason"),
            )
            if key not in seen:
                incomplete_partitions.append(item)
                seen.add(key)
        partition_complete = bool(
            meta["complete"]
            and not any(
                item.get("reason") in (
                    "partition_incomplete", "partition_unverified",
                )
                for item in marking["incomplete_partitions"]
            )
        )
        complete = bool(partition_complete and marking["complete"])
        rejected = sum(
            item.get("rejected", 0)
            for item in incomplete_partitions
            if isinstance(item, dict)
        )
        reject_fields = provenance.merge_reject_fields(
            incomplete_partitions
        )
    _reject_incomplete(
        partition_complete, incomplete_partitions,
        include_incomplete,
        missing_reason=marking["missing_reason"] if marking else None,
    )
    if not total and kind != "actions":
        # No observations for the pinned provider in range.
        raise HTTPException(404, "NO_OBSERVATIONS")
    with closing(_connect(readonly=True)) as db:
        quarantined = (
            [
                r[0]
                for r in db.execute(
                    "SELECT day FROM rejects WHERE provider='archive' AND kind=? AND substr(partition,1,length(partition)-5)=? AND day BETWEEN ? AND ?",
                    (kind, symbol.upper(), start.isoformat(), end.isoformat()),
                )
            ]
            if provider in ("archive", "combined")
            else []
        )
    if not total:
        last = None
    elif rows and offset + len(rows) >= total:
        last = rows[-1].get("date") if isinstance(rows[-1], dict) else None
    else:
        tail, _, _ = _observations(
            symbol.upper(), kind, start.isoformat(), end.isoformat(), provider, 1, total - 1
        )
        last = tail[0].get("date") if tail and isinstance(tail[0], dict) else None
    index = index or _identity_index()
    if kind == "prices":
        rows = _enrich_price_rows(rows, index, hint=hint)
    else:
        rows = _enrich_action_rows(rows, index, hint=hint)
    providers, attributions = _attribution(rows)
    sources = _row_sources(rows)
    collected_sources = []
    collected_observed = []
    if marking:
        collected_sources = sorted({
            part["source"] for part in marking["collected_partitions"]
            if part.get("source")
        })
        collected_observed = [
            part["observed"]
            for part in marking["collected_partitions"]
            if part.get("observed")
        ]
        if not providers:
            providers = sorted({
                part["provider"]
                for part in marking["collected_partitions"]
            })
            attributions = list(providers)
        if not sources:
            sources = collected_sources
    freshness = _market_freshness(kind, provider)
    missing_reason = None
    if quarantined:
        missing_reason = "quarantined_invalid_rows_excluded"
    elif marking and not marking["complete"]:
        missing_reason = marking["missing_reason"]
    elif not rows and total:
        missing_reason = "offset_beyond_total"
    action_fields = {}
    if marking:
        action_fields = {
            "action_type_completeness": (
                marking["action_type_completeness"]
            ),
            "collected_partitions": marking["collected_partitions"],
            "empty_reason": marking["empty_reason"],
            "gap_reasons": marking["gap_reasons"],
            "missing_reasons": marking["missing_reasons"],
        }
    completeness_layers = {
        "verification": {
            "complete": not any(
                isinstance(item, dict)
                and item.get("reason") == "partition_unverified"
                for item in incomplete_partitions
            ),
        },
        "partition": {
            "complete": complete,
            "rejected": rejected,
            **reject_fields,
        },
    }
    if marking:
        completeness_layers["corporate_action_coverage"] = {
            "complete": marking["complete"],
            "missing_reasons": marking["missing_reasons"],
            "gap_reasons": marking["gap_reasons"],
            "empty_reason": marking["empty_reason"],
            "action_type_completeness": (
                marking["action_type_completeness"]
            ),
        }
    if complete and marking and marking["empty_reason"]:
        completeness_reason = (
            "no actions reported by collected source; "
            "empty result is complete for the collected scope"
        )
    elif complete:
        completeness_reason = None
    elif marking and marking["missing_reason"]:
        completeness_reason = marking["missing_reason"]
    else:
        completeness_reason = (
            "incomplete partitions included by explicit opt-in"
        )
    return {
        "provider": provider,
        "providers_included": meta["providers_included"],
        "provider_semantics": _provider_semantics(provider),
        "include_incomplete": include_incomplete,
        "providers": providers,
        "attributions": attributions,
        "attribution": "; ".join(attributions) if attributions else provider,
        "symbol": symbol.upper(),
        "kind": kind,
        "total": total,
        "limit": limit,
        "offset": offset,
        "complete": complete,
        "incomplete_partitions": incomplete_partitions,
        "rejected": rejected,
        **reject_fields,
        **action_fields,
        "last_observation": last,
        "as_of": end,
        "quarantined_dates": quarantined,
        "data": rows,
        **_identity_fields(hint, symbol),
        **_identity_summary(rows, index),
        **_envelope(
            source_url=sources[0] if len(sources) == 1 else None,
            sources=sources,
            retrieved_at=(
                _max_stamp(rows)
                or (max(collected_observed) if collected_observed else None)
                or freshness.get("last_success")
            ),
            freshness=freshness,
            complete=complete,
            incomplete_partitions=incomplete_partitions,
            completeness_reason=completeness_reason,
            content_sha256=fingerprint(rows),
            hash_scope="returned rows page",
            missing_reason=missing_reason,
            source_last_available=last,
            provider=provider,
            completeness_layers=completeness_layers,
        ),
    }


@app.get("/v1/stocks/{symbol}/market/{kind}")
def market_data(
    symbol: str = PathParam(..., min_length=1, max_length=32),
    kind: Literal["prices", "actions"] = PathParam(...),
    provider: ProviderParam = Query(..., description=PROVIDER_DESCRIPTION),
    include_incomplete: bool = Query(
        False, description=INCLUDE_INCOMPLETE_DESCRIPTION
    ),
    start: date | None = None,
    end: date | None = None,
    limit: int = Query(200, ge=1, le=1000),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
):
    """Market rows for one pinned provider (required, no default).

    BREAKING: provider used to default to archive; omitting it is
    now 422. provider=combined merges providers_included explicitly,
    each row labelled with its own provider. Incomplete partitions
    are rejected 409 INCOMPLETE_PARTITIONS by default (previously
    served flagged); include_incomplete=true opts into flagged
    rows. Price rows are identity-joined from directory/listings:
    currency, exchange_mic, instrument_id, share_class (null plus
    reason when unstated) and cik where stored data supports them;
    unenrichable rows carry identity_complete=false with
    identity_missing_reason and are never relabelled. An ambiguous
    symbol/share class is 409 AMBIGUOUS_SYMBOL with candidates.
    The response includes the resolved CIK + instrument_id.
    usage_scope/display_rights/valuation_eligible and the
    no-live-use boundary are on every response.
    """
    index = _identity_index()
    hint = _symbol_market_identity(symbol, index)
    return _market_response(
        symbol,
        kind,
        provider,
        include_incomplete,
        start,
        end,
        limit,
        offset,
        hint=hint,
        index=index,
    )


@app.get("/v1/stocks/{symbol}/corporate-actions")
def symbol_corporate_actions(
    symbol: str = PathParam(..., min_length=1, max_length=32),
    provider: ProviderParam = Query(..., description=PROVIDER_DESCRIPTION),
    include_incomplete: bool = Query(
        False, description=INCLUDE_INCOMPLETE_DESCRIPTION
    ),
    start: date | None = None,
    end: date | None = None,
    limit: int = Query(200, ge=1, le=1000),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
):
    """Corporate actions by symbol (alias of market/actions).

    Same provider pinning, incomplete-partition 409 semantics,
    identity join and provenance envelope as the market route.
    Ambiguous symbol/share class is 409 with candidates.
    """
    index = _identity_index()
    hint = _symbol_market_identity(symbol, index)
    return _market_response(
        symbol,
        "actions",
        provider,
        include_incomplete,
        start,
        end,
        limit,
        offset,
        hint=hint,
        index=index,
    )


@app.get("/v1/evidence/{digest}")
def evidence(digest: str = PathParam(..., min_length=1, max_length=128)):
    """Source receipt: source_url/sources, retrieved_at, hash, licence."""
    _require_tables()
    result = receipt(digest)  # rights-checked in core, both branches
    if isinstance(result, dict):
        _check_source_rights(result.get("source"))
        result.setdefault(
            "freshness",
            _freshness_block(
                result.get("dataset") or "evidence",
                result.get("first_stored_at"),
            ),
        )
        result["stale"] = result["freshness"].get("stale")
    return result


@app.get("/v1/issuers/{symbol}/evidence/{concept}")
def fact_evidence(
    symbol: str = PathParam(..., min_length=1, max_length=32),
    concept: str = PathParam(..., min_length=1, max_length=128),
    taxonomy: str = Query("us-gaap", max_length=64),
    unit: str = Query("USD", max_length=32),
):
    index = _identity_index()
    candidate = _resolve_symbol(symbol, index)
    doc = _read("facts", candidate["cik"])
    try:
        result = sec_facts(doc, taxonomy, concept, unit)
        result["freshness"] = _freshness_block("facts", doc.get("stored_at"))
        result["stale"] = result["freshness"].get("stale")
        result.update(_identity_fields(candidate))
        result["identity_provenance"] = index["provenance"]
        return result
    except HTTPException:
        raise
    except (KeyError, TypeError, ValueError, AttributeError):
        raise HTTPException(503, "EVIDENCE_MISMATCH")


@app.get("/v1/stocks/{symbol}/combined/{kind}")
def combine(
    symbol: str = PathParam(..., min_length=1, max_length=32),
    kind: Literal["prices", "actions"] = PathParam(...),
    start: date = Query(...),
    end: date = Query(...),
    provider: Literal["combined"] | None = Query(
        None,
        description="Optional pin; this route is combined by name and "
        "only accepts provider=combined.",
    ),
    include_incomplete: bool = Query(
        False, description=INCLUDE_INCOMPLETE_DESCRIPTION
    ),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
):
    """Explicit combined read, grouped for cross-provider comparison.

    The route name is the explicit combined opt-in (provider may
    also be pinned to combined; any other value is 422).
    providers_included lists the merged set; every observation
    keeps its own provider. Incomplete partitions are rejected 409
    by default; include_incomplete=true returns flagged groups.
    """
    _check_period(start, end, COMBINE_MAX_DAYS)
    index = _identity_index()
    hint = _symbol_market_identity(symbol, index)
    _require_tables(("observations", "batches"))
    # Groups are paginated after reconcile, inside the capped range.
    rows, total, meta = _observations(
        symbol.upper(), kind, start.isoformat(), end.isoformat(), "combined", 100000, 0
    )
    complete = bool(meta["complete"] and total <= len(rows))
    _reject_incomplete(complete, meta["incomplete_partitions"], include_incomplete)
    if kind == "prices":
        rows = _enrich_price_rows(rows, index, hint=hint)
    else:
        rows = _enrich_action_rows(rows, index, hint=hint)
    try:
        groups = reconcile(rows)
    except ValueError:
        raise HTTPException(503, "RECONCILE_FAILED")
    page = groups[offset : offset + limit]
    page_obs = [obs for group in page for obs in group.get("observations", [])]
    providers, attributions = _attribution(page_obs)
    sources = _row_sources(page_obs)
    freshness = _market_freshness(kind, "combined")
    last = max(
        (g["date"] for g in groups if isinstance(g.get("date"), str)),
        default=None,
    )
    return {
        "status": "observed" if groups else "unavailable",
        "reason": None if groups else "no observations for requested interval",
        "provider": "combined",
        "providers_included": meta["providers_included"],
        "provider_semantics": _provider_semantics("combined"),
        "include_incomplete": include_incomplete,
        "symbol": symbol.upper(),
        "kind": kind,
        "group_count": len(groups),
        "total": len(groups),
        "limit": limit,
        "offset": offset,
        "complete": complete,
        "incomplete_partitions": meta["incomplete_partitions"],
        "providers": providers,
        "attributions": attributions,
        "attribution": "; ".join(attributions) if attributions else ATTR,
        "rule": "compare-v1, group by day and type, compare reported close or action value without conversion",
        "groups": page,
        **_identity_fields(hint, symbol),
        **_identity_summary(page_obs, index),
        **_envelope(
            source_url=sources[0] if len(sources) == 1 else None,
            sources=sources,
            retrieved_at=_max_stamp(page_obs) or freshness.get("last_success"),
            freshness=freshness,
            complete=complete,
            incomplete_partitions=meta["incomplete_partitions"],
            completeness_reason=(
                None
                if complete
                else "incomplete partitions included by explicit opt-in"
            ),
            content_sha256=fingerprint(page),
            hash_scope="returned groups page",
            missing_reason=(
                None if groups else "no_observations_for_requested_interval"
            ),
            source_last_available=last,
            provider="combined",
        ),
    }


@app.get("/v1/session/{session}/{kind}")
def session_rows(
    session: date,
    kind: Literal["prices", "dividends", "splits"] = PathParam(...),
    provider: Literal["dolt"] | None = Query(
        None,
        description="Optional pin; this route serves the dolt "
        "partition only and accepts provider=dolt.",
    ),
    include_incomplete: bool = Query(
        False, description=INCLUDE_INCOMPLETE_DESCRIPTION
    ),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
    limit: int = Query(200, ge=1, le=1000),
):
    """One verified DoltHub partition, read-only, no DDL.

    Single-source by construction (provider_id=dolt; no provider is
    chosen among alternatives). Incomplete partitions are rejected
    409 by default; include_incomplete=true returns flagged rows.

    Verification per request: the batch digest is checked against the
    raw bytes (versions table first, batches.raw as fallback), the
    partition must have a verified_batches row bound to that digest
    (checked per partition, not across every batch), and each returned
    payload must parse with symbol/day matching its observation row and
    this partition. The normalized checksum over the full partition
    payload set is not recomputed per request (that would defeat
    pagination); it is bound at certification time and invalidated by
    triggers on any observation/batch change, so a stale checksum
    cannot survive a write.
    """
    day = session.isoformat()
    part = day if kind == "prices" else day[:7]
    sha = getattr(provenance, "sha", None) or (
        lambda raw: hashlib.sha256(raw).hexdigest()
    )
    with closing(_connect(readonly=True)) as db:
        complete = True
        incomplete = []
        check = getattr(provenance, "check_partitions", None)
        if callable(check):
            result = check(db, [("dolt", kind, part)])
            if result is False:
                raise HTTPException(503, "EVIDENCE_MISMATCH")
            if isinstance(result, dict):
                entry = result.get(("dolt", kind, part))
                if isinstance(entry, dict):
                    if entry.get("exists") and not (
                        entry.get("verified") and entry.get("digest_match")
                    ):
                        raise HTTPException(503, "EVIDENCE_MISMATCH")
                    complete = bool(entry.get("complete", True))
                    if not complete:
                        incomplete = [
                            {
                                "provider": "dolt",
                                "kind": kind,
                                "partition": part,
                                "rejected": entry.get("rejected", 0),
                                **_reject_fields(entry),
                                "completeness_layers": (
                                    _normalize_reject_surfaces(
                                        entry.get(
                                            "completeness_layers"
                                        )
                                    )
                                ),
                                "reason": "partition_incomplete",
                            }
                        ]
                elif "complete" in result:
                    complete = bool(result["complete"])
                    incomplete = _normalize_reject_surfaces(
                        result.get("incomplete_partitions") or []
                    )
        batch = db.execute(
            """SELECT b.digest, COALESCE(v.raw, b.raw), COALESCE(v.source, b.source),
                      vb.normalized, vb.n, b.observed
               FROM batches b
               LEFT JOIN verified_batches vb USING(provider,kind,partition)
               LEFT JOIN versions v ON v.digest = b.digest
               WHERE b.provider='dolt' AND b.kind=? AND b.partition=?""",
            (kind, part),
        ).fetchone()
        if not batch:
            raise HTTPException(404, "NO_PARTITION")
        _reject_incomplete(complete, incomplete, include_incomplete)
        digest, raw, source, normalized, n, observed = batch
        if normalized is None or n is None:
            raise HTTPException(503, "PARTITION_NOT_VERIFIED")
        if raw is None or sha(raw) != digest:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        count = db.execute(
            "SELECT count(*) FROM observations WHERE provider='dolt' AND kind=? AND partition=?",
            (kind, part),
        ).fetchone()[0]
        if count != n:
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        batch_columns = {
            r[1] for r in db.execute("PRAGMA table_info(batches)")
        }
        normalizer_expr = (
            "b.normalizer" if "normalizer" in batch_columns else "NULL"
        )
        revision_expr = (
            "b.source_revision"
            if "source_revision" in batch_columns
            else "NULL"
        )
        page = db.execute(
            f"""SELECT o.payload, COALESCE(v.source, b.source), b.digest, b.observed,
                      o.provider, o.partition, o.kind, o.symbol, o.day,
                      {normalizer_expr}, {revision_expr}
               FROM observations o
               JOIN batches b USING(provider,kind,partition)
               LEFT JOIN versions v ON v.digest = b.digest
               WHERE o.provider='dolt' AND o.kind=? AND o.partition=?
               ORDER BY o.day,o.symbol,o.payload LIMIT ? OFFSET ?""",
            (kind, part, limit, offset),
        ).fetchall()
        records = []
        for row in page:
            try:
                # Per-row completeness is the partition status, so an
                # opted-in incomplete partition flags every row, not
                # just the envelope.
                record = provenance.market_record(
                    (*row[:7], row[9], complete, row[10])
                )
            except (ValueError, KeyError, TypeError):
                raise HTTPException(503, "EVIDENCE_MISMATCH")
            in_partition = row[8] == day if kind == "prices" else row[8][:7] == part
            if (
                record.get("symbol") != row[7]
                or record.get("date") != row[8]
                or not in_partition
            ):
                raise HTTPException(503, "EVIDENCE_MISMATCH")
            records.append(record)
        index = _identity_index()
        if kind == "prices":
            records = _enrich_price_rows(records, index)
        else:
            records = _enrich_action_rows(records, index)
        return {
            "provider": "DoltHub post-no-preference/stocks",
            "provider_id": "dolt",
            "providers_included": ["dolt"],
            "provider_semantics": _provider_semantics("dolt"),
            "include_incomplete": include_incomplete,
            "period": part,
            "scope": "day" if kind == "prices" else "calendar month snapshot",
            "total": n,
            "limit": limit,
            "offset": offset,
            "complete": complete,
            "incomplete_partitions": incomplete,
            "receipt": "/v1/evidence/" + digest,
            "normalized_sha256": normalized,
            "verification": (
                "batch digest checked against raw bytes; per-partition "
                "verified_batches binding; page payloads parsed and matched "
                "to symbol/day/partition; full normalized checksum bound at "
                "certification and trigger-invalidated on write"
            ),
            "data": records,
            # A collected month partition with no rows is complete
            # with a stated empty reason, not offset/missing.
            "empty_reason": (
                f"no_{kind}_reported_by_source"
                if kind != "prices" and n == 0 and complete
                else None
            ),
            **_identity_summary(records, index),
            **_envelope(
                source_url=source,
                retrieved_at=observed,
                freshness=_freshness_block(kind, observed),
                complete=complete,
                incomplete_partitions=incomplete,
                completeness_reason=(
                    None
                    if complete
                    else "incomplete partition included by explicit opt-in"
                ),
                content_sha256=digest,
                hash_scope="source batch raw bytes",
                missing_reason=(
                    None if records or n == 0
                    else "offset_beyond_total"
                ),
                source_last_available=part,
                provider="dolt",
            ),
        }


@app.get("/v1/universe/{session}/gaps")
def session_gaps(
    session: date,
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
    limit: int = Query(100, ge=1, le=1000),
):
    from us_equity_data_api.collectors.gaps import investigate

    try:
        report = investigate(session)
    except LookupError:
        raise HTTPException(503, "DIRECTORIES_MISSING")
    if not isinstance(report, dict) or not isinstance(report.get("data"), list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    # Reject triple standardized in the embedded report too
    # (summary/details/layers), without touching data rows.
    for _key in (
        "summary", "incomplete_partition_details",
        "completeness_layers", "reject_records", "reject_reasons",
        "reject_reason_counts", "reject_reason_records",
    ):
        if _key in report:
            _normalize_reject_surfaces(report[_key])
    if any(
        _key in report
        for _key in (
            "reject_records", "reject_reasons",
            "reject_reason_counts",
        )
    ):
        report.update(_reject_fields(report))
    report.setdefault("total", len(report["data"]))
    page = []
    for row in report["data"][offset : offset + limit]:
        if isinstance(row, dict):
            row = dict(row)
            row.setdefault(
                "missing_reason", "no_price_observed_for_session"
            )
            row.setdefault("source_last_available", None)
            row.setdefault(
                "source_last_available_missing_reason",
                "no_price_observed_for_session",
            )
        page.append(row)
    report["data"] = page
    report["limit"] = limit
    report["offset"] = offset
    unpriced = report.get("unpriced")
    incomplete_details = report.get("incomplete_partition_details")
    if not isinstance(incomplete_details, list):
        incomplete_details = []
    incomplete_count = report.get("incomplete_partitions")
    partitions_complete = (
        not incomplete_details
        and not (isinstance(incomplete_count, int) and incomplete_count)
        and report.get("complete") is not False
    )
    gaps_complete = (
        (unpriced == 0 and partitions_complete)
        if isinstance(unpriced, int)
        else None
    )
    for field, value in _envelope(
        source_url=report.get("activity_source"),
        retrieved_at=None,
        freshness=_unknown_freshness(
            "gap report does not carry a retrieval time; see "
            "activity receipt for source provenance"
        ),
        complete=gaps_complete,
        incomplete_partitions=incomplete_details,
        completeness_reason=(
            None
            if gaps_complete
            else "incomplete partitions present; see "
            "incomplete_partition_details"
            if not partitions_complete
            else "unpriced listings reported; no price is inferred"
        ),
        content_sha256=report.get("activity_digest")
        or report.get("result_sha256"),
        hash_scope="activity source snapshot",
        missing_reason=(
            "no_price_observed_for_session"
            if isinstance(unpriced, int) and unpriced
            else None
        ),
        source_last_available=report.get("session"),
    ).items():
        report.setdefault(field, value)
    return report


# --------------------------------------------------------------------------
# CIK-first contract, directory, company bundle
# --------------------------------------------------------------------------

CIK_PARAM = PathParam(
    ..., pattern=r"^[0-9]{1,10}$", description="SEC CIK, 1-10 digits"
)


@app.get("/v1/companies/{cik}/profile")
def company_profile(cik: str = CIK_PARAM):
    """Issuer profile by CIK (mirror of /v1/issuers/{symbol}).

    404 NOT_INGESTED means no submissions snapshot is stored for
    this CIK; it does not assert the company does not exist.
    """
    cik_key = _validate_cik(cik)
    return _profile_doc(cik_key, _cik_identity_fields(cik_key))


@app.get("/v1/companies/{cik}/facts")
def company_facts(
    cik: str = CIK_PARAM,
    concept: str | None = Query(None, max_length=128),
    taxonomy: str = Query("us-gaap", max_length=64),
):
    """Company facts by CIK (mirror of /v1/issuers/{symbol}/facts)."""
    cik_key = _validate_cik(cik)
    return _facts_doc(
        cik_key, concept, taxonomy, _cik_identity_fields(cik_key)
    )


@app.get("/v1/companies/{cik}/submissions")
def company_submissions(cik: str = CIK_PARAM):
    """Submissions document by CIK (mirror of symbol route)."""
    cik_key = _validate_cik(cik)
    return _submissions_doc(cik_key, _cik_identity_fields(cik_key))


def _select_cik_instrument(cik_key, symbol, instrument_id, index):
    """One instrument for a CIK market read, or honest 404/409/422.

    A CIK with several tickers/instruments (share classes, dual
    listings) requires an explicit symbol or instrument_id
    selector; prices of different instruments are never merged or
    silently picked.
    """
    if "directory:US" in index["missing"]:
        raise HTTPException(
            404,
            {"code": "NOT_INGESTED", "dataset": "directory", "identity": "US"},
        )
    tickers, candidates = _cik_candidates(cik_key, index)
    if not tickers:
        raise HTTPException(
            404,
            {
                "code": "UNKNOWN_CIK",
                "cik": cik_key,
                "candidates": [],
                "missing_reason": "cik_not_in_directory",
            },
        )
    selected = candidates
    if symbol:
        selected = [
            c for c in selected if c["symbol"] == symbol.strip().upper()
        ]
        if not selected:
            raise HTTPException(
                422,
                {
                    "code": "SYMBOL_NOT_FOR_CIK",
                    "cik": cik_key,
                    "symbol": symbol.strip().upper(),
                    "candidates": candidates,
                },
            )
    if instrument_id:
        selected = [
            c for c in selected if c.get("instrument_id") == instrument_id
        ]
        if not selected:
            raise HTTPException(
                422,
                {
                    "code": "INSTRUMENT_NOT_FOR_CIK",
                    "cik": cik_key,
                    "instrument_id": instrument_id,
                    "candidates": candidates,
                },
            )
    if len(selected) != 1:
        raise HTTPException(
            409,
            {
                "code": "AMBIGUOUS_INSTRUMENT",
                "message": (
                    "CIK maps to more than one instrument; select "
                    "one explicitly, none was picked silently"
                ),
                "cik": cik_key,
                "candidates": selected,
                "hint": "retry with ?symbol= or ?instrument_id=",
            },
        )
    return selected[0]


@app.get("/v1/companies/{cik}/prices")
def company_prices(
    cik: str = CIK_PARAM,
    provider: ProviderParam = Query(..., description=PROVIDER_DESCRIPTION),
    include_incomplete: bool = Query(
        False, description=INCLUDE_INCOMPLETE_DESCRIPTION
    ),
    symbol: str | None = Query(
        None,
        max_length=32,
        description="Required when the CIK has several instruments (or use instrument_id=); omitting both is 409 AMBIGUOUS_INSTRUMENT with candidates",
    ),
    instrument_id: str | None = Query(
        None,
        max_length=128,
        description="Instrument selector when the CIK has several instruments",
    ),
    start: date | None = None,
    end: date | None = None,
    limit: int = Query(200, ge=1, le=1000),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
):
    """Prices by CIK; provider pinning + incomplete 409 preserved.

    Mirrors /v1/stocks/{symbol}/market/prices. Several instruments
    for the CIK without a symbol/instrument_id selector is 409
    AMBIGUOUS_INSTRUMENT with candidates. Rows carry the identity
    join (currency/exchange_mic/instrument_id/share_class/cik) and
    identity_complete flags; provenance/freshness envelope included.
    """
    cik_key = _validate_cik(cik)
    index = _identity_index()
    hint = _select_cik_instrument(cik_key, symbol, instrument_id, index)
    return _market_response(
        hint["symbol"],
        "prices",
        provider,
        include_incomplete,
        start,
        end,
        limit,
        offset,
        hint=hint,
        index=index,
    )


@app.get("/v1/companies/{cik}/corporate-actions")
def company_corporate_actions(
    cik: str = CIK_PARAM,
    provider: ProviderParam = Query(..., description=PROVIDER_DESCRIPTION),
    include_incomplete: bool = Query(
        False, description=INCLUDE_INCOMPLETE_DESCRIPTION
    ),
    symbol: str | None = Query(
        None,
        max_length=32,
        description="Required when the CIK has several instruments (or use instrument_id=); omitting both is 409 AMBIGUOUS_INSTRUMENT with candidates",
    ),
    instrument_id: str | None = Query(
        None,
        max_length=128,
        description="Instrument selector when the CIK has several instruments",
    ),
    start: date | None = None,
    end: date | None = None,
    limit: int = Query(200, ge=1, le=1000),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
):
    """Corporate actions by CIK/instrument with provenance.

    Mirrors the symbol market/actions read: provider pinning is
    required, incomplete partitions are 409 by default, several
    instruments without a selector is 409 with candidates.
    """
    cik_key = _validate_cik(cik)
    index = _identity_index()
    hint = _select_cik_instrument(cik_key, symbol, instrument_id, index)
    return _market_response(
        hint["symbol"],
        "actions",
        provider,
        include_incomplete,
        start,
        end,
        limit,
        offset,
        hint=hint,
        index=index,
    )


@app.get("/v1/companies")
@app.get("/v1/directory")
def companies_directory(
    q: str = Query("", max_length=100),
    offset: int = Query(0, ge=0, le=MAX_OFFSET),
    limit: int = Query(100, ge=1, le=500),
):
    """Paginated company directory grouped by CIK.

    Each company: cik, name, tickers with exchange/exchange_mic,
    currency, share_class, instrument_id and identity completeness
    flags, plus company-level completeness. Bounded pagination
    (limit 1..500) with total. Provenance/freshness envelope from
    the directory+listings snapshots.
    """
    index = _identity_index()
    if "directory:US" in index["missing"]:
        raise HTTPException(
            404,
            {"code": "NOT_INGESTED", "dataset": "directory", "identity": "US"},
        )
    needle = q.strip().upper()
    matching = []
    for cik_key in sorted(index["by_cik"], key=lambda c: int(c)):
        rows = index["by_cik"][cik_key]
        names = sorted({r["name"] for r in rows if r.get("name")})
        tickers = sorted({r["ticker"] for r in rows})
        if needle and not (
            needle in cik_key
            or any(needle in ticker for ticker in tickers)
            or any(needle in name.upper() for name in names)
        ):
            continue
        matching.append(cik_key)
    total = len(matching)
    companies = []
    for cik_key in matching[offset : offset + limit]:
        rows = index["by_cik"][cik_key]
        names = sorted({r["name"] for r in rows if r.get("name")})
        tickers = sorted({r["ticker"] for r in rows})
        _, candidates = _cik_candidates(cik_key, index)
        identity_complete = bool(candidates) and all(
            c["identity_complete"] for c in candidates
        )
        missing_fields = sorted(
            {
                field
                for c in candidates
                for field in c["identity_missing_fields"]
            }
        )
        companies.append(
            {
                "cik": cik_key,
                "name": names[0] if len(names) == 1 else None,
                "names": names,
                "name_missing_reason": (
                    None
                    if len(names) == 1
                    else "multiple_or_no_names_in_directory"
                ),
                "tickers": candidates,
                "ticker_symbols": tickers,
                "exchanges": sorted(
                    {c["exchange"] for c in candidates if c.get("exchange")}
                ),
                "exchange_mics": sorted(
                    {
                        c["exchange_mic"]
                        for c in candidates
                        if c.get("exchange_mic")
                    }
                ),
                "currencies": sorted(
                    {c["currency"] for c in candidates if c.get("currency")}
                ),
                "identity_complete": identity_complete,
                # Valuation completeness is stricter than academic
                # identity: an explained unstated share class keeps
                # this true (see market.identity_completeness).
                "incomplete_for_valuation": (
                    not candidates
                    or any(
                        c["incomplete_for_valuation"] for c in candidates
                    )
                ),
                "valuation_missing_fields": sorted(
                    {
                        field
                        for c in candidates
                        for field in c.get("valuation_missing_fields", [])
                    }
                ),
                "identity_missing_fields": missing_fields,
                "missing_reason": (
                    None
                    if identity_complete
                    else "identity_incomplete:" + ",".join(missing_fields)
                ),
                "completeness": completeness_fields(
                    identity_complete,
                    reason=(
                        None
                        if identity_complete
                        else "identity fields missing: "
                        + ",".join(missing_fields)
                    ),
                ),
            }
        )
    page = companies
    provenance_block = index["provenance"]
    freshness = _freshness_block("directory", provenance_block["retrieved_at"])
    return {
        "data": page,
        "total": total,
        "limit": limit,
        "offset": offset,
        "missing_reason": (
            None if total else "no_companies_matching_query"
        ),
        **_envelope(
            sources=provenance_block["sources"],
            retrieved_at=provenance_block["retrieved_at"],
            freshness=freshness,
            complete=None,
            completeness_reason=(
                "directory coverage completeness not asserted; "
                "per-company identity completeness included"
            ),
            content_sha256=fingerprint(page),
            hash_scope="returned companies page",
            missing_reason=(
                None if total else "no_companies_matching_query"
            ),
            source_last_available=provenance_block["retrieved_at"],
        ),
        "identity_provenance": provenance_block,
    }


def _bundle_section(
    data,
    *,
    complete,
    completeness_reason=None,
    incomplete_partitions=None,
    sources=None,
    retrieved_at=None,
    freshness=None,
    content_sha256=None,
    missing_reason=None,
    missing_reasons=None,
    gap_reasons=None,
    source_last_available=None,
    section_status=None,
    reject_source=None,
):
    # Section completeness is stated truthfully and never forced.
    # Definition (same truthfulness reading as the statements
    # endpoint): a section is complete when its data is present
    # and its completeness/gaps are explicitly stated -- by-design
    # gaps that are named with a reason (sector never stored, a
    # statement slot the issuer does not report, share-class or
    # macro-vintage limits) are stated in gap_reasons and do not
    # by themselves make present, stated data "incomplete".
    # Sections whose data is absent, unreadable, quarantined, or
    # identity-incomplete stay complete=false. The bundle-level
    # contract is separate (see company_bundle): every section
    # present with completeness stated. section_status is
    # complete / incomplete / unavailable (snapshot not ingested
    # or unreadable) / not_applicable, always consistent with
    # completeness.complete, and every incomplete/unavailable
    # section carries missing_reason + missing_reasons (never a
    # silent incomplete).
    complete = bool(complete)
    if section_status not in (
        "complete", "incomplete", "unavailable", "not_applicable"
    ):
        section_status = None
    if complete:
        section_status = "complete"
    elif section_status in (None, "complete"):
        section_status = "incomplete"
    reasons = []
    for reason in missing_reasons or []:
        if isinstance(reason, str) and reason and reason not in reasons:
            reasons.append(reason)
    if missing_reason and missing_reason not in reasons:
        reasons.insert(0, missing_reason)
    if not complete and not reasons:
        fallback = (
            completeness_reason
            if isinstance(completeness_reason, str)
            and completeness_reason
            else "section_incomplete_reason_not_recorded"
        )
        reasons = [fallback]
        missing_reason = fallback
    if not complete and not missing_reason:
        missing_reason = reasons[0]
    if complete:
        # Present + stated: gaps are reasoned separately, the
        # section itself is not missing.
        missing_reason = None
        reasons = []
    if not complete and not completeness_reason:
        completeness_reason = missing_reason
    gaps = []
    for reason in gap_reasons or []:
        if isinstance(reason, str) and reason and reason not in gaps:
            gaps.append(reason)
    sources = sorted({s for s in (sources or []) if s})
    freshness = freshness or _unknown_freshness("not_recorded")
    section = {
        "data": data,
        "complete": complete,
        "section_status": section_status,
        "completeness": completeness_fields(
            complete, incomplete_partitions, completeness_reason
        ),
        "freshness": freshness,
        "stale": freshness.get("stale"),
        "provenance": {
            "source_url": sources[0] if len(sources) == 1 else None,
            "sources": sources,
            "retrieved_at": retrieved_at,
            "retrieved_at_missing_reason": (
                None if retrieved_at else "retrieval_time_not_recorded"
            ),
            "content_sha256": content_sha256 or fingerprint(data),
            "missing_reason": missing_reason,
            "missing_reasons": reasons,
            "source_last_available": source_last_available,
            **licence_fields(sources[0] if sources else None),
        },
        "missing_reason": missing_reason,
        "missing_reasons": reasons,
        "gap_reasons": gaps,
        "source_last_available": source_last_available,
    }
    if reject_source is not None:
        section.update(_reject_fields(reject_source))
        section["rejected"] = (
            reject_source.get("rejected", 0)
            if isinstance(reject_source, dict) else 0
        )
    return section


def _missing_section(reason, data=None):
    return _bundle_section(
        data,
        complete=False,
        completeness_reason=reason,
        missing_reason=reason,
        section_status="unavailable",
    )


def _doc_section(doc, data, kind, key, complete, reason=None,
                 missing=None, missing_reasons=None, gap_reasons=None,
                 section_status=None):
    section = _bundle_section(
        data,
        complete=complete,
        completeness_reason=reason,
        sources=[doc.get("source")] if doc.get("source") else [],
        retrieved_at=doc.get("retrieved_at") or doc.get("stored_at"),
        freshness=_freshness_block(
            kind, doc.get("stored_at"), _job_status(kind, key)
        ),
        content_sha256=doc.get("source_sha256"),
        missing_reason=missing,
        missing_reasons=missing_reasons,
        gap_reasons=gap_reasons,
        source_last_available=doc.get("stored_at"),
        section_status=section_status,
        reject_source=doc,
    )
    record = _source_unavailable(
        kind, key, last_success=doc.get("stored_at")
    )
    section["source_unavailable"] = record
    section["source_unavailable_reason"] = (
        record["reason"] if record else None
    )
    return section


def _try_read(kind, key):
    try:
        return _read(kind, key)
    except HTTPException as exc:
        if exc.status_code == 404:
            return None
        raise


def _facts_summary(doc, sic=None):
    data = doc.get("data") if isinstance(doc, dict) else None
    facts_map = data.get("facts") if isinstance(data, dict) else None
    if not isinstance(facts_map, dict):
        facts_map = {}
    taxonomies = {}
    total_values = 0
    latest_filed = None
    latest_end = None
    for taxonomy, concepts in sorted(facts_map.items()):
        if not isinstance(concepts, dict):
            continue
        values = 0
        units = set()
        for concept in concepts.values():
            if not isinstance(concept, dict):
                continue
            for unit, rows in (concept.get("units") or {}).items():
                units.add(unit)
                if isinstance(rows, list):
                    values += len(rows)
                    for row in rows:
                        if isinstance(row, dict):
                            filed = row.get("filed")
                            end = row.get("end")
                            if isinstance(filed, str) and (
                                latest_filed is None or filed > latest_filed
                            ):
                                latest_filed = filed
                            if isinstance(end, str) and (
                                latest_end is None or end > latest_end
                            ):
                                latest_end = end
        taxonomies[taxonomy] = {
            "concept_count": len(concepts),
            "value_count": values,
            "units": sorted(units),
        }
        total_values += values
    statements = {}
    for name in STATEMENT_SLOTS:
        slots = (
            statement_slots(data, name, sic=sic)
            if isinstance(data, dict) else {}
        )
        filled = [k for k, v in slots.items() if v["status"] == "filled"]
        missing = [k for k, v in slots.items()
                   if v["status"] == "missing"
                   and not v.get("completeness_exempt")]
        ambiguous = [
            k for k, v in slots.items() if v["status"] == "ambiguous"
        ]
        not_applicable = [
            k for k, v in slots.items()
            if v["status"] == "not_applicable"
        ]
        statements[name] = {
            "concepts_present": sorted(
                statement_concept_objects(data, name)
            ) if isinstance(data, dict) else [],
            "concepts_missing": [
                slots[k]["primary_concept"]
                for k in missing + ambiguous
            ],
            "slots": slots,
            "slots_filled": filled,
            "slots_missing": missing,
            "slots_ambiguous": ambiguous,
            "slots_not_applicable": not_applicable,
            # Truthful slot completeness: filled or explicitly
            # not-applicable counts; missing/ambiguous does not.
            "complete": bool(slots) and not missing and not ambiguous,
        }
    statement_gaps = []
    for name in STATEMENT_SLOTS:
        stmt = statements[name]
        for slot in stmt["slots_missing"]:
            statement_gaps.append(
                f"statement_slot_not_reported:{name}:{slot}"
            )
        for slot in stmt["slots_ambiguous"]:
            statement_gaps.append(
                f"statement_slot_ambiguous:{name}:{slot}"
            )
    return {
        "snapshot_present": isinstance(data, dict),
        "facts_map_present": isinstance(
            data.get("facts"), dict
        ) if isinstance(data, dict) else False,
        "entity_name": data.get("entityName") if isinstance(data, dict) else None,
        "cik": data.get("cik") if isinstance(data, dict) else None,
        "taxonomies": taxonomies,
        "total_value_count": total_values,
        "latest_filed": latest_filed,
        "latest_period_end": latest_end,
        "sic": sic,
        "shares_outstanding": (
            _shares_outstanding(data) if isinstance(data, dict) else None
        ),
        "statements": statements,
        # Slot-level truth, stated separately from section
        # completeness: unreported/ambiguous slots are named
        # gaps, not fabricated fills.
        "slots_complete": all(
            s["complete"] for s in statements.values()
        ),
        "statement_gaps": statement_gaps,
    }


def _bundle_market_summary(tickers, kind, provider):
    """Per-symbol/per-provider summary; providers never merged.

    Corporate actions use the shared collected-source marking
    (_corporate_action_marking, same as the corporate-actions
    endpoint): collected-but-empty is complete with
    empty_reason "no_actions_reported_by_source", splits and
    dividends are marked separately, not-collected and partial
    source failures are incomplete with stated missing reasons,
    and collected empty partitions appear in by_symbol_provider
    with count 0 so the section never claims complete for a
    source that never ran.
    """
    def missing_data():
        data = {"by_symbol_provider": [], "provider": provider}
        if kind != "prices":
            marking = _not_collected_action_types(tickers, provider)
            data.update({
                "action_type_completeness": (
                    marking["action_type_completeness"]
                ),
                "collected_partitions": [],
                "empty_reason": None,
                "gap_reasons": [],
                "incomplete_partitions": (
                    marking["incomplete_partitions"]
                ),
                "unverified_partitions": [],
            })
        return data

    if not tickers:
        return _missing_section(
            "no_ticker_in_directory_for_cik", data=missing_data(),
        )
    if provider == "massive" and not _massive_authorized():
        raise HTTPException(403, "DISPLAY_RIGHTS_REQUIRED")
    kinds = ("prices",) if kind == "prices" else ("splits", "dividends", "actions")
    try:
        db = _connect(readonly=True)
    except (FileNotFoundError, sqlite3.Error):
        return _missing_section(
            "market_tables_not_ingested", data=missing_data(),
        )
    marking = None
    with closing(db):
        tables = {
            r[0]
            for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if not {"observations", "batches"} <= tables:
            return _missing_section(
                "market_tables_not_ingested", data=missing_data(),
            )
        _register_massive(db)
        where = [
            "o.symbol IN (%s)" % ",".join("?" * len(tickers)),
            "o.kind IN (%s)" % ",".join("?" * len(kinds)),
        ]
        params = [*tickers, *kinds]
        if provider:
            names = providers_included(provider)
            where.append(
                "o.provider IN (%s)" % ",".join("?" * len(names))
            )
            params.extend(names)
        elif not _massive_authorized():
            where.append("o.provider != 'massive'")
            where.append("NOT is_massive_source(b.source)")
        clause = " AND ".join(where)
        entries = []
        sources = set()
        retrieved = []
        for symbol, prov, obs_kind, count, first, last, observed in db.execute(
            f"""SELECT o.symbol,o.provider,o.kind,count(*),min(o.day),
                       max(o.day),max(b.observed)
                FROM observations o JOIN batches b
                USING(provider,kind,partition)
                WHERE {clause}
                GROUP BY o.symbol,o.provider,o.kind
                ORDER BY o.symbol,o.provider,o.kind""",
            params,
        ):
            entry_sources = sorted(
                {
                    r[0]
                    for r in db.execute(
                        f"""SELECT DISTINCT b.source FROM observations o
                            JOIN batches b USING(provider,kind,partition)
                            WHERE {clause} AND o.symbol=? AND o.provider=?
                            AND o.kind=?""",
                        (*params, symbol, prov, obs_kind),
                    )
                    if r[0]
                }
            )
            sources.update(entry_sources)
            if observed:
                retrieved.append(observed)
            entry_partitions = sorted(
                r[0]
                for r in db.execute(
                    f"""SELECT DISTINCT o.partition FROM observations o
                        JOIN batches b USING(provider,kind,partition)
                        WHERE {clause} AND o.symbol=? AND o.provider=?
                        AND o.kind=?""",
                    (*params, symbol, prov, obs_kind),
                )
            )
            entry = {
                "symbol": symbol,
                "provider": prov,
                "provider_missing_reason": None,
                "kind": obs_kind,
                "count": count,
                "first_date": first,
                "last_date": last,
                "source_last_available": last,
                "source_last_available_date": last,
                "retrieved_at": observed,
                "sources": entry_sources,
                "missing_reason": None,
                "partitions": entry_partitions,
                "collected": True,
            }
            if kind == "prices":
                # Summary rows are price rows for provenance: provider
                # plus the provider's adjustment-basis stamp, exactly
                # as on served price rows.
                try:
                    entry.update(market.adjustment_basis_for(prov))
                except ValueError:
                    entry.update(market.adjustment_basis_for(None))
                entry.update(market.price_freshness(last))
            else:
                entry["adjustment_basis"] = None
                entry["adjustment_basis_missing_reason"] = (
                    "not_a_price_row"
                )
            entries.append(entry)
        partition_keys = sorted(
            {
                tuple(r)
                for r in db.execute(
                    f"""SELECT DISTINCT o.provider,o.kind,o.partition
                        FROM observations o JOIN batches b
                        USING(provider,kind,partition) WHERE {clause}""",
                    params,
                )
            }
        )
        incomplete = []
        unverified = []
        status = {}
        check = getattr(provenance, "check_partitions", None)
        if callable(check) and partition_keys:
            status = check(db, partition_keys)
            for key in partition_keys:
                entry = status.get(key) or {}
                if not (
                    entry.get("exists")
                    and entry.get("verified")
                    and entry.get("digest_match")
                ):
                    unverified.append(
                        {
                            "provider": key[0],
                            "kind": key[1],
                            "partition": key[2],
                            "rejected": entry.get("rejected", 0),
                            **_reject_fields(entry),
                            "completeness_layers": (
                                _normalize_reject_surfaces(
                                    entry.get("completeness_layers")
                                )
                            ),
                            "reason": "partition_unverified",
                        }
                    )
                elif not entry.get("complete", True):
                    incomplete.append(
                        {
                            "provider": key[0],
                            "kind": key[1],
                            "partition": key[2],
                            "rejected": entry.get("rejected", 0),
                            **_reject_fields(entry),
                            "completeness_layers": (
                                _normalize_reject_surfaces(
                                    entry.get("completeness_layers")
                                )
                            ),
                            "reason": "partition_incomplete",
                        }
                    )
        if kind != "prices":
            marking = _corporate_action_marking(
                db, tickers,
                providers_included(provider) if provider else None,
            )
            # Collected-but-empty partitions are evidence, listed
            # with count 0; sources/retrieved follow the batch.
            known = {
                (entry["symbol"], entry["provider"], entry["kind"])
                for entry in entries
            }
            grouped = {}
            for part in marking["collected_partitions"]:
                grouped.setdefault(
                    (part["symbol"], part["provider"], part["kind"]),
                    [],
                ).append(part)
                if part.get("source"):
                    sources.add(part["source"])
                if part.get("observed"):
                    retrieved.append(part["observed"])
            for (symbol, prov, obs_kind), parts in sorted(
                grouped.items()
            ):
                if (symbol, prov, obs_kind) in known:
                    continue
                entries.append({
                    "symbol": symbol,
                    "provider": prov,
                    "provider_missing_reason": None,
                    "kind": obs_kind,
                    "count": 0,
                    "first_date": None,
                    "last_date": None,
                    "source_last_available": None,
                    "source_last_available_date": None,
                    "retrieved_at": max(
                        (part["observed"] for part in parts
                         if part.get("observed")),
                        default=None,
                    ),
                    "sources": sorted({
                        part["source"] for part in parts
                        if part.get("source")
                    }),
                    "missing_reason": (
                        "no_actions_reported_by_source"
                        if all(part["complete"] for part in parts)
                        else "partition_incomplete"
                    ),
                    "partitions": sorted({
                        part["partition"] for part in parts
                    }),
                    "collected": True,
                    "adjustment_basis": None,
                    "adjustment_basis_missing_reason": (
                        "not_a_price_row"
                    ),
                })
            entries.sort(
                key=lambda entry: (
                    entry["symbol"], entry["provider"], entry["kind"]
                )
            )
            # Merge marking failures/coverage gaps with the
            # observation-partition lists, deduplicated, so the
            # section, its completeness block and the bundle
            # incomplete_sections list all agree.
            seen = {
                (item.get("provider"), item.get("kind"),
                 item.get("partition"), item.get("reason"))
                for item in incomplete + unverified
            }
            for item in marking["incomplete_partitions"]:
                if item.get("reason") == "partition_unverified":
                    continue  # listed under unverified_partitions
                key = (
                    item.get("provider"), item.get("kind"),
                    item.get("partition"), item.get("reason"),
                )
                if key not in seen:
                    incomplete.append(item)
                    seen.add(key)
            seen_unverified = {
                (item.get("provider"), item.get("kind"),
                 item.get("partition"))
                for item in unverified
            }
            for item in marking["unverified_partitions"]:
                key = (
                    item.get("provider"), item.get("kind"),
                    item.get("partition"),
                )
                if key not in seen_unverified:
                    unverified.append(item)
                    seen_unverified.add(key)
        for entry in entries:
            partitions = entry.get("partitions", [])
            entry_incomplete = [
                item
                for item in incomplete + unverified
                if item.get("provider") == entry["provider"]
                and item.get("kind") == entry["kind"]
                and item.get("partition") in partitions
            ]
            entry["complete"] = bool(partitions) and not entry_incomplete
            entry["incomplete_partitions"] = entry_incomplete
    last_date = max(
        (e["last_date"] for e in entries if e["last_date"]), default=None
    )
    freshness = _market_freshness(kind, provider or "combined")
    if kind == "prices":
        missing_reason = None
        if not entries:
            missing_reason = "no_price_observations_for_tickers"
        elif unverified:
            missing_reason = "unverified_partitions_present"
        elif incomplete:
            missing_reason = "incomplete_partitions_present"
        complete = bool(entries) and not incomplete and not unverified
        return _bundle_section(
            {
                "provider": provider,
                "provider_semantics": (
                    _provider_semantics(provider)
                    if provider
                    else "no provider pinned: summaries are listed per "
                    "symbol and provider separately, never merged"
                ),
                "providers_included": (
                    providers_included(provider)
                    if provider
                    else sorted({e["provider"] for e in entries})
                ),
                "by_symbol_provider": entries,
                "incomplete_partitions": incomplete,
                "unverified_partitions": unverified,
                "source_last_available_date": last_date,
                "stale": market.price_freshness(last_date)["stale"],
            },
            complete=complete,
            completeness_reason=missing_reason,
            incomplete_partitions=incomplete + unverified,
            sources=sorted(sources),
            retrieved_at=max(retrieved) if retrieved else None,
            freshness=freshness,
            missing_reason=missing_reason,
            source_last_available=last_date,
            reject_source={
                **provenance.merge_reject_fields(
                    incomplete + unverified
                ),
                "rejected": sum(
                    item.get("rejected", 0)
                    for item in incomplete + unverified
                ),
            },
        )
    # Corporate actions: marking decides, lists already merged.
    complete = bool(
        marking["complete"] and not incomplete and not unverified
    )
    if complete:
        missing_reason = None
        missing_reasons = []
        completeness_reason = (
            "no actions reported by collected source; "
            "empty result is complete for the collected scope"
            if marking["empty_reason"] else None
        )
        section_status = "complete"
    else:
        if not marking["collected_partitions"] and not entries:
            missing_reason = (
                "no_corporate_action_observations_for_tickers"
            )
            section_status = "unavailable"
        else:
            missing_reason = marking["missing_reason"] or (
                "unverified_partitions_present" if unverified
                else "incomplete_partitions_present"
            )
            section_status = "incomplete"
        missing_reasons = list(dict.fromkeys(
            [missing_reason, *marking["missing_reasons"]]
        ))
        completeness_reason = missing_reason
    return _bundle_section(
        {
            "provider": provider,
            "provider_semantics": (
                _provider_semantics(provider)
                if provider
                else "no provider pinned: summaries are listed per "
                "symbol and provider separately, never merged"
            ),
            "providers_included": (
                providers_included(provider)
                if provider
                else sorted({e["provider"] for e in entries})
            ),
            "by_symbol_provider": entries,
            "action_type_completeness": (
                marking["action_type_completeness"]
            ),
            "collected_partitions": marking["collected_partitions"],
            "empty_reason": marking["empty_reason"],
            "gap_reasons": marking["gap_reasons"],
            "incomplete_partitions": incomplete,
            "unverified_partitions": unverified,
            "source_last_available_date": last_date,
            "stale": freshness.get("stale"),
        },
        complete=complete,
        completeness_reason=completeness_reason,
        incomplete_partitions=incomplete + unverified,
        sources=sorted(sources),
        retrieved_at=max(retrieved) if retrieved else None,
        freshness=freshness,
        missing_reason=missing_reason,
        missing_reasons=missing_reasons,
        gap_reasons=marking["gap_reasons"],
        source_last_available=last_date,
        section_status=section_status,
        reject_source={
            **provenance.merge_reject_fields(
                incomplete + unverified
            ),
            "rejected": sum(
                item.get("rejected", 0)
                for item in incomplete + unverified
            ),
        },
    )



def _macro_references():
    """Treasury/BLS/Fed references from stored snapshots only."""
    references = []
    sources = []
    retrieved = []
    stored = {}
    try:
        with closing(_connect(readonly=True)) as db:
            tables = {
                r[0]
                for r in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            if "snapshots" in tables:
                for dataset, identity, source, fetched in db.execute(
                    "SELECT dataset,identity,source,fetched FROM snapshots "
                    "WHERE dataset IN ('treasury','macro','news') "
                    "ORDER BY dataset,identity"
                ):
                    stored.setdefault(dataset, []).append(
                        (identity, source, fetched)
                    )
    except (FileNotFoundError, sqlite3.Error):
        stored = {}

    treasury_years = stored.get("treasury") or []
    if treasury_years:
        for year, source, fetched in treasury_years:
            doc = _try_read("treasury", year)
            rows = doc.get("data") if doc else None
            tenors = []
            last_date = None
            if isinstance(rows, list) and rows:
                last = rows[-1] if isinstance(rows[-1], dict) else {}
                tenors = sorted((last.get("rates_percent") or {}).keys())
                last_date = last.get("date")
            references.append(
                {
                    "source_name": "U.S. Department of the Treasury",
                    "dataset": "treasury",
                    "identity": year,
                    "series_ids": [f"BC_{tenor}" for tenor in tenors],
                    "series_id_missing_reason": (
                        None if tenors else "no_tenors_in_stored_rows"
                    ),
                    "units": "percent",
                    "units_basis": "stored field rates_percent",
                    "frequency": (
                        "daily"
                        if source and "daily_treasury_yield_curve" in source
                        else None
                    ),
                    "frequency_missing_reason": (
                        None
                        if source and "daily_treasury_yield_curve" in source
                        else "frequency_not_stated_in_stored_snapshot"
                    ),
                    "vintage": (doc or {}).get("retrieved_at") or fetched,
                    "vintage_basis": "snapshot retrieved/stored time; "
                    "source revision not stated",
                    "source_revision": (doc or {}).get("source_revision"),
                    "source_last_available": last_date,
                    "source_url": source,
                    "missing_reason": None if doc else "snapshot_not_readable",
                }
            )
            if source:
                sources.append(source)
            if fetched:
                retrieved.append(fetched)
    else:
        references.append(
            {
                "source_name": "U.S. Department of the Treasury",
                "dataset": "treasury",
                "identity": None,
                "series_ids": None,
                "units": None,
                "frequency": None,
                "vintage": None,
                "source_url": None,
                "missing_reason": "treasury_snapshot_not_ingested",
            }
        )

    macro_rows = stored.get("macro") or []
    if macro_rows:
        for identity, source, fetched in macro_rows:
            doc = _try_read("macro", identity)
            rows = doc.get("data") if doc else None
            series_id = None
            periods = []
            if isinstance(rows, list) and rows:
                first = rows[0] if isinstance(rows[0], dict) else {}
                series_id = first.get("series")
                periods = [
                    (r.get("year"), r.get("period"))
                    for r in rows
                    if isinstance(r, dict)
                ]
            monthly = bool(periods) and all(
                isinstance(period, str) and period.startswith("M")
                for _, period in periods
            )
            references.append(
                {
                    "source_name": "U.S. Bureau of Labor Statistics",
                    "dataset": "macro",
                    "identity": identity,
                    "series_ids": [series_id] if series_id else None,
                    "series_id_missing_reason": (
                        None if series_id else "series_not_in_stored_rows"
                    ),
                    "units": None,
                    "units_missing_reason": "units_not_stated_in_stored_rows",
                    "frequency": "monthly" if monthly else None,
                    "frequency_missing_reason": (
                        None
                        if monthly
                        else "frequency_not_stated_in_stored_rows"
                    ),
                    "vintage": (doc or {}).get("retrieved_at") or fetched,
                    "vintage_basis": "snapshot retrieved/stored time; "
                    "source revision not stated",
                    "source_revision": (doc or {}).get("source_revision"),
                    "source_last_available": (
                        f"{periods[0][0]}-{periods[0][1]}" if periods else None
                    ),
                    "source_url": source,
                    "missing_reason": None if doc else "snapshot_not_readable",
                }
            )
            if source:
                sources.append(source)
            if fetched:
                retrieved.append(fetched)
    else:
        references.append(
            {
                "source_name": "U.S. Bureau of Labor Statistics",
                "dataset": "macro",
                "identity": None,
                "series_ids": None,
                "units": None,
                "frequency": None,
                "vintage": None,
                "source_url": None,
                "missing_reason": "macro_snapshot_not_ingested",
            }
        )

    fed_rows = [
        row for row in stored.get("news") or [] if row[0] == "fed"
    ]
    if fed_rows:
        identity, source, fetched = fed_rows[0]
        references.append(
            {
                "source_name": "Federal Reserve",
                "dataset": "news",
                "identity": identity,
                "reference_type": "press_feed_not_statistical_series",
                "series_ids": None,
                "series_id_missing_reason": (
                    "no_fed_statistical_series_stored_only_press_feed"
                ),
                "units": None,
                "units_missing_reason": "not_a_statistical_series",
                "frequency": None,
                "frequency_missing_reason": "not_a_statistical_series",
                "vintage": fetched,
                "vintage_basis": "snapshot stored time",
                "source_last_available": fetched,
                "source_url": source,
                "missing_reason": "no_fed_statistical_series_stored",
            }
        )
        if source:
            sources.append(source)
        if fetched:
            retrieved.append(fetched)
    else:
        references.append(
            {
                "source_name": "Federal Reserve",
                "dataset": "news",
                "applicability": "not_applicable",
                "applicability_reason": (
                    "fed_reference_is_press_feed_not_statistical_series"
                ),
                "identity": None,
                "series_ids": None,
                "units": None,
                "frequency": None,
                "vintage": None,
                "source_url": None,
                "missing_reason": "fed_snapshot_not_ingested",
            }
        )

    complete = all(
        ref.get("series_ids") for ref in references
    )
    missing_reason = (
        None
        if complete
        else "macro_references_incomplete:"
        + ",".join(
            sorted(
                {
                    ref["missing_reason"]
                    for ref in references
                    if ref.get("missing_reason")
                }
            )
        )
    )
    return _bundle_section(
        {"references": references},
        complete=complete,
        completeness_reason=missing_reason,
        sources=sources,
        retrieved_at=max(retrieved) if retrieved else None,
        freshness=_freshness_block(
            "macro", max(retrieved) if retrieved else None
        ),
        missing_reason=missing_reason,
        gap_reasons=sorted({
            reason
            for ref in references
            for reason in (
                ref.get("units_missing_reason"),
                ref.get("frequency_missing_reason"),
                ref.get("series_id_missing_reason"),
                ref.get("missing_reason"),
            )
            if reason
        }),
        source_last_available=max(retrieved) if retrieved else None,
    )


PEERS_CANDIDATE_LIMIT = 200


def _norm_sic(value):
    """Comparable SIC code or None; never invents a classification."""
    if isinstance(value, bool) or value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.isdigit() and len(text) <= 4:
        return text.zfill(4)
    return text


def _same_sic_candidates(cik_key, sic, index):
    """Same-SIC peer candidates from the stored universe only.

    The SEC directory carries no SIC, so the only companies that can
    be classified are those with a stored submissions snapshot.
    Candidates are therefore scoped to the ingested universe (which
    may be far smaller than the listed universe); the returned
    universe block states that scope with counts instead of implying
    full-market coverage. Exact SIC match only, sorted by CIK (a
    deterministic order, not a ranking); no scoring or selection.
    A stored snapshot that fails verified read is counted as
    unreadable and skipped, never guessed at.
    """
    directory_ciks = set(index.get("by_cik") or {})
    stored_identities = []
    universe_missing_reason = None
    try:
        with closing(_connect(readonly=True)) as db:
            tables = {
                r[0]
                for r in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            if "snapshots" in tables:
                stored_identities = [
                    r[0]
                    for r in db.execute(
                        "SELECT identity FROM snapshots "
                        "WHERE dataset='submissions' ORDER BY identity"
                    )
                ]
            else:
                universe_missing_reason = "snapshot_store_unavailable"
    except (FileNotFoundError, sqlite3.Error):
        universe_missing_reason = "snapshot_store_unavailable"
    stored_ciks = {
        cik
        for cik in (_norm_cik(identity) for identity in stored_identities)
        if cik
    }
    universe = {
        "basis": "stored_submissions_snapshots_joined_to_directory",
        "scope_note": (
            "the directory carries no SIC; only companies with a "
            "stored submissions snapshot can be classified, so "
            "candidates cover the ingested universe only, not all "
            "listed companies -- ingest submissions for more "
            "companies to widen the candidate universe"
        ),
        "stored_submissions_count": len(stored_identities),
        "scanned_count": 0,
        "with_sic_count": 0,
        "without_sic_count": 0,
        "unreadable_count": 0,
        "directory_company_count": len(directory_ciks),
        "directory_companies_without_stored_submissions_count": len(
            directory_ciks - stored_ciks
        ),
        "missing_reason": universe_missing_reason,
    }
    target = _norm_sic(sic)
    if target is None:
        return [], universe, (
            "industry_code_not_stored_for_company_cannot_match_peers"
        )
    candidates = []
    seen = set()
    for identity in stored_identities:
        cik = _norm_cik(identity)
        if cik is None or cik == cik_key or cik in seen:
            continue
        seen.add(cik)
        universe["scanned_count"] += 1
        try:
            doc = _try_read("submissions", identity)
        except HTTPException:
            universe["unreadable_count"] += 1
            continue
        data = doc.get("data") if isinstance(doc, dict) else None
        if not isinstance(data, dict):
            universe["unreadable_count"] += 1
            continue
        candidate_sic = _norm_sic(data.get("sic"))
        if candidate_sic is None:
            universe["without_sic_count"] += 1
            continue
        universe["with_sic_count"] += 1
        if candidate_sic != target:
            continue
        directory_rows = index["by_cik"].get(cik, [])
        candidates.append(
            {
                "cik": cik,
                "name": (
                    data.get("name")
                    if isinstance(data.get("name"), str)
                    else None
                ),
                "tickers": sorted(
                    {
                        t.strip().upper()
                        for t in data.get("tickers") or []
                        if isinstance(t, str) and t.strip()
                    }
                ),
                "exchanges": sorted(
                    {
                        e
                        for e in data.get("exchanges") or []
                        if isinstance(e, str) and e
                    }
                ),
                "industry_code": data.get("sic"),
                "industry_description": (
                    data.get("sicDescription")
                    if isinstance(data.get("sicDescription"), str)
                    else None
                ),
                "classification_system": "SEC SIC",
                "classification_source": doc.get("source"),
                "classification_retrieved_at": doc.get("retrieved_at"),
                "classification_stored_at": doc.get("stored_at"),
                "in_directory": bool(directory_rows),
                "directory_tickers": sorted(
                    {row["ticker"] for row in directory_rows}
                ),
                "directory_names": sorted(
                    {
                        row["name"]
                        for row in directory_rows
                        if row.get("name")
                    }
                ),
                "directory_exchanges": sorted(
                    {
                        row["exchange"]
                        for row in directory_rows
                        if row.get("exchange")
                    }
                ),
            }
        )
    candidates.sort(key=lambda c: c["cik"])
    if universe["unreadable_count"]:
        universe["missing_reason"] = (
            "some_stored_submissions_unreadable_universe_incomplete"
        )
    missing_reason = (
        None
        if candidates
        else "no_same_sic_company_in_stored_submissions_universe"
    )
    return candidates, universe, missing_reason


def _peers_lookup(cik_key, index, legacy_candidates,
                  legacy_universe, legacy_missing_reason):
    """Same-SIC peers via peers_universe.find_same_sic_peers.

    The SIC index is consulted first and stored submissions are
    the fallback inside that function; its candidates/count/
    source/universe are mapped onto the existing peers_inputs
    fields additively. Legacy stored-scan candidates enrich the
    mapped candidates (exchanges, directory join, stored stamps)
    and the legacy universe counts (scanned/with-SIC/unreadable/
    directory) are kept alongside the index counts, so existing
    consumers see the same fields plus candidate_source and the
    sic_index counts. Returns (candidates, count, returned,
    truncated, source, universe, missing_reason).
    """
    legacy_by_cik = {c["cik"]: c for c in legacy_candidates}
    try:
        result = peers_universe.find_same_sic_peers(
            cik=cik_key, limit=PEERS_CANDIDATE_LIMIT
        )
    except (ValueError, OSError, sqlite3.Error):
        result = None
    if not isinstance(result, dict) or (
        result.get("missing_reason") == "database_not_ingested"
        and legacy_candidates
    ):
        # Lookup unavailable: the verified stored scan stands,
        # stated as the candidate source rather than hidden.
        universe = dict(legacy_universe)
        universe["candidate_source"] = (
            "stored_submissions" if legacy_candidates else None
        )
        return (
            legacy_candidates[:PEERS_CANDIDATE_LIMIT],
            len(legacy_candidates),
            min(len(legacy_candidates), PEERS_CANDIDATE_LIMIT),
            len(legacy_candidates) > PEERS_CANDIDATE_LIMIT,
            universe["candidate_source"],
            universe,
            legacy_missing_reason,
        )
    candidates = []
    for candidate in result.get("candidates") or []:
        if not isinstance(candidate, dict) or not candidate.get("cik"):
            continue
        base = dict(legacy_by_cik.get(candidate["cik"], {}))
        directory_rows = index["by_cik"].get(candidate["cik"], [])
        merged = {**base, **candidate}
        merged["tickers"] = sorted({
            t.strip().upper()
            for t in merged.get("tickers") or []
            if isinstance(t, str) and t.strip()
        })
        merged.setdefault("exchanges", [])
        merged["industry_description"] = (
            candidate.get("sic_description")
            or base.get("industry_description")
        )
        merged["classification_retrieved_at"] = (
            candidate.get("retrieved_at")
            or base.get("classification_retrieved_at")
        )
        merged.setdefault("classification_stored_at", None)
        merged["in_directory"] = bool(directory_rows)
        merged["directory_tickers"] = sorted(
            {row["ticker"] for row in directory_rows}
        )
        merged["directory_names"] = sorted({
            row["name"] for row in directory_rows if row.get("name")
        })
        merged["directory_exchanges"] = sorted({
            row["exchange"]
            for row in directory_rows if row.get("exchange")
        })
        candidates.append(merged)
    source = result.get("candidate_source")
    result_universe = result.get("candidate_universe") or {}
    universe = {**result_universe, **legacy_universe}
    for key in ("sic_index_company_count",
                "sic_index_with_sic_count"):
        if key in result_universe:
            universe[key] = result_universe[key]
    universe["candidate_source"] = source
    if source == "sic_index":
        universe["basis"] = "sic_index_joined_to_directory"
        if result_universe.get("scope_note"):
            universe["scope_note"] = result_universe["scope_note"]
    count = result.get("candidate_count")
    if not isinstance(count, int) or isinstance(count, bool) \
            or count < len(candidates):
        count = len(candidates)
    if candidates:
        missing_reason = None
    elif result.get("missing_reason") == (
        "no_same_sic_company_in_sic_index_or_stored_submissions"
    ) and not result_universe.get("sic_index_company_count"):
        # No index was consulted in effect: keep the established
        # stored-universe wording for existing consumers.
        missing_reason = legacy_missing_reason
    else:
        missing_reason = (
            result.get("missing_reason") or legacy_missing_reason
        )
    return (
        candidates,
        count,
        len(candidates),
        bool(result.get("candidates_truncated")) or count > len(candidates),
        source,
        universe,
        missing_reason,
    )


@app.get("/v1/companies/{cik}/bundle")
def company_bundle(
    cik: str = CIK_PARAM,
    provider: ProviderParam | None = Query(
        None,
        description="Optional provider pin for prices/corporate-action "
        "summaries; without it summaries stay per provider, unmerged",
    ),
):
    """Complete single-source company bundle by CIK.

    Sections: profile, listings/instruments, facts/statements
    summary, filings, prices summary, corporate actions,
    sector/industry (peers identity inputs plus same-SIC candidates
    from the stored submissions universe, no ranking or scoring)
    and macro references (Treasury/BLS/Fed). Every
    section carries completeness, freshness, provenance and
    missing_reason; a missing section is flagged, never invented.
    404 only when nothing at all is stored for the CIK. Academic
    scope only: usage_scope=academic, live_use_allowed=false,
    valuation_eligible=false; no production use is claimed.
    """
    cik_key = _validate_cik(cik)
    if provider == "massive" and not _massive_authorized():
        raise HTTPException(403, "DISPLAY_RIGHTS_REQUIRED")
    index = _identity_index()
    tickers, candidates = _cik_candidates(cik_key, index)
    submissions_doc = _try_read("submissions", cik_key)
    facts_unreadable = False
    try:
        facts_doc = _try_read("facts", cik_key)
    except HTTPException as exc:
        # A stored-but-unreadable facts snapshot degrades to an
        # unavailable facts section with a stated reason; it does
        # not fail the whole bundle or read as not-ingested.
        if exc.status_code != 503:
            raise
        facts_doc = None
        facts_unreadable = True
    if (
        not tickers and submissions_doc is None
        and facts_doc is None and not facts_unreadable
    ):
        raise HTTPException(
            404,
            {
                "code": "NOT_INGESTED",
                "cik": cik_key,
                "missing_reason": (
                    "no_directory_submissions_or_facts_stored_for_cik"
                ),
            },
        )
    sections = {}

    if submissions_doc is not None:
        data = submissions_doc.get("data")
        if not isinstance(data, dict):
            raise HTTPException(503, "EVIDENCE_MISMATCH")
        profile_data = {
            k: data.get(k)
            for k in (
                "name",
                "cik",
                "sic",
                "sicDescription",
                "tickers",
                "exchanges",
                "fiscalYearEnd",
                "formerNames",
                "entityType",
            )
        }
        profile_data.update(_submissions_share_class(data))
        missing_fields = [
            field
            for field in ("name", "tickers")
            if not profile_data.get(field)
        ]
        if submissions_doc.get("rejected"):
            missing_fields.append("quarantined_records")
        sections["profile"] = _doc_section(
            submissions_doc,
            profile_data,
            "submissions",
            cik_key,
            complete=not missing_fields,
            reason=(
                None
                if not missing_fields
                else "profile fields missing: " + ",".join(missing_fields)
            ),
            missing=(
                None
                if not missing_fields
                else "profile_fields_missing:" + ",".join(missing_fields)
            ),
            gap_reasons=[
                r for r in (
                    profile_data.get("share_class_reason"),
                ) if r
            ],
        )
    else:
        directory_names = sorted(
            {
                row["name"]
                for row in index["by_cik"].get(cik_key, [])
                if row.get("name")
            }
        )
        sections["profile"] = _missing_section(
            "submissions_snapshot_not_ingested",
            data={
                "name": directory_names[0] if len(directory_names) == 1 else None,
                "names": directory_names,
                "cik": cik_key,
                "tickers": tickers,
                "name_source": "directory" if directory_names else None,
            },
        )

    identity_complete = bool(candidates) and all(
        c["identity_complete"] for c in candidates
    )
    listings_missing = (
        None
        if identity_complete
        else "no_instrument_in_directory_for_cik"
        if not candidates
        else "identity_incomplete:"
        + ",".join(
            sorted(
                {
                    field
                    for c in candidates
                    for field in c["identity_missing_fields"]
                }
            )
        )
    )
    sections["listings"] = _bundle_section(
        {"tickers": tickers, "instruments": candidates},
        complete=identity_complete,
        completeness_reason=listings_missing,
        sources=index["provenance"]["sources"],
        retrieved_at=index["provenance"]["retrieved_at"],
        freshness=_freshness_block(
            "directory", index["provenance"]["retrieved_at"]
        ),
        content_sha256=index["provenance"]["content_sha256"],
        missing_reason=listings_missing,
        gap_reasons=sorted({
            reason
            for c in candidates
            for reason in (
                [c.get("share_class_reason")]
                + [
                    f"valuation_field_missing:{field}"
                    for field in c.get("valuation_missing_fields", [])
                ]
            )
            if reason
        }),
        source_last_available=index["provenance"]["retrieved_at"],
    )

    if facts_doc is not None:
        bundle_sic = (
            submissions_doc["data"].get("sic")
            if submissions_doc is not None
            and isinstance(submissions_doc.get("data"), dict)
            else None
        )
        summary = _facts_summary(facts_doc, sic=bundle_sic)
        # Facts completeness = snapshot present + completeness
        # stated (the statements-endpoint truthfulness reading).
        # Statement slots the issuer does not report, or that are
        # ambiguous, are named gaps (gap_reasons + statements
        # slots/slots_complete) -- they do not make present,
        # stated facts data incomplete. Real gaps still block:
        # malformed/empty snapshot, no values, identity gaps
        # (entity/CIK not stated or CIK mismatch), quarantined
        # records.
        real_missing = []
        if not summary["snapshot_present"] or not summary[
            "facts_map_present"
        ]:
            real_missing.append("facts_snapshot_malformed")
        if not summary["taxonomies"]:
            real_missing.append("no_fact_taxonomies_in_snapshot")
        elif not summary["total_value_count"]:
            real_missing.append("no_fact_values_in_snapshot")
        if not summary["entity_name"]:
            real_missing.append("facts_entity_name_not_stated")
        facts_cik = _norm_cik(summary["cik"])
        if facts_cik is None:
            real_missing.append("facts_cik_not_stated")
        elif facts_cik != cik_key:
            real_missing.append("facts_cik_mismatch")
        if facts_doc.get("rejected"):
            real_missing.append("quarantined_records_excluded")
        facts_complete = not real_missing
        sections["facts"] = _doc_section(
            facts_doc,
            summary,
            "facts",
            cik_key,
            complete=facts_complete,
            reason=(
                None
                if facts_complete and summary["slots_complete"]
                else "facts snapshot present with completeness "
                "stated; statement slot gaps are named in "
                "gap_reasons and statements slots "
                "(slots_complete is the stricter all-filled "
                "reading; not-applicable slots are explicit)"
                if facts_complete
                else ";".join(real_missing)
            ),
            missing=real_missing[0] if real_missing else None,
            missing_reasons=real_missing,
            gap_reasons=summary["statement_gaps"],
            section_status=(
                None if facts_complete else "incomplete"
            ),
        )
    else:
        sections["facts"] = _missing_section(
            "facts_snapshot_unreadable"
            if facts_unreadable
            else "facts_snapshot_not_ingested",
            data={
                "snapshot_present": False,
                "facts_map_present": False,
                "taxonomies": {},
                "statements": {},
                "slots_complete": False,
                "statement_gaps": [],
            },
        )

    try:
        filings_doc, _data, table, archive_refs, missing_archives, archive_sources = (
            _load_filings(cik_key)
        )
    except HTTPException as exc:
        if exc.status_code != 404:
            raise
        sections["filings"] = _missing_section(
            "submissions_snapshot_not_ingested",
            data={"total": 0, "by_form": {}},
        )
    else:
        forms = [f for f in table.get("form", []) if isinstance(f, str)]
        filed = [
            d for d in table.get("filingDate", []) if isinstance(d, str) and d
        ]
        sections["filings"] = _bundle_section(
            {
                "total": len(forms),
                "by_form": dict(sorted(Counter(forms).items())),
                "latest_filed_at": max(filed) if filed else None,
                "history_complete": not missing_archives,
                "archive_pages_expected": len(archive_refs),
                "archive_pages_missing": missing_archives,
            },
            complete=bool(forms) and not missing_archives,
            completeness_reason=(
                None
                if forms and not missing_archives
                else "archive pages missing: " + ", ".join(missing_archives)
                if missing_archives
                else "no_filings_in_submissions_snapshot"
            ),
            sources=sorted(
                {
                    s
                    for s in [filings_doc.get("source"), *archive_sources]
                    if s
                }
            ),
            retrieved_at=filings_doc.get("retrieved_at")
            or filings_doc.get("stored_at"),
            freshness=_freshness_block(
                "submissions",
                filings_doc.get("stored_at"),
                _job_status("submissions", cik_key),
            ),
            content_sha256=filings_doc.get("source_sha256"),
            missing_reason=(
                None
                if forms and not missing_archives
                else "filings_history_incomplete_or_empty"
            ),
            source_last_available=max(filed) if filed else None,
        )

    sections["prices"] = _bundle_market_summary(tickers, "prices", provider)
    sections["corporate_actions"] = _bundle_market_summary(
        tickers, "actions", provider
    )

    sic = None
    sic_description = None
    classification_source = None
    if submissions_doc is not None and isinstance(
        submissions_doc.get("data"), dict
    ):
        sic = submissions_doc["data"].get("sic")
        sic_description = submissions_doc["data"].get("sicDescription")
        classification_source = submissions_doc.get("source")
    industry = None
    industry_reason = None
    if sic or sic_description:
        industry = {
            "classification_system": "SEC SIC",
            "code": sic,
            "description": sic_description,
            "source": classification_source,
            "source_url": classification_source,
            "version": None,
            "version_missing_reason": (
                "classification_version_not_stated_in_stored_snapshot"
            ),
        }
    else:
        industry_reason = "sic_not_stated_in_stored_submissions"
    sector_reason = "sector_not_stated_in_stored_snapshot_not_derived_from_sic"
    legacy_candidates, legacy_universe, legacy_missing_reason = (
        _same_sic_candidates(cik_key, sic, index)
    )
    (
        peer_candidates, peer_candidate_count,
        peer_candidates_returned, peer_candidates_truncated,
        peer_candidate_source, peer_universe, peer_missing_reason,
    ) = _peers_lookup(
        cik_key, index, legacy_candidates, legacy_universe,
        legacy_missing_reason,
    )
    peer_sources = sorted(
        {
            source
            for source in [
                classification_source,
                *(
                    c.get("classification_source")
                    for c in peer_candidates
                ),
            ]
            if source
        }
    )
    sections["sector_industry"] = _bundle_section(
        {
            "sector": None,
            "sector_missing_reason": sector_reason,
            "industry": industry,
            "industry_missing_reason": industry_reason,
            "peers_inputs": {
                "cik": cik_key,
                "tickers": tickers,
                "sector": None,
                "industry_code": sic,
                "industry_description": sic_description,
                "classification_system": "SEC SIC" if industry else None,
                "classification_source": classification_source,
                "classification_version": None,
                "note": (
                    "peers identity inputs only; same-SIC candidates "
                    "from the SIC index when it has any, otherwise "
                    "the stored submissions universe, sorted by "
                    "CIK; no ranking or scoring"
                ),
                "candidate_universe": peer_universe,
                "candidate_source": peer_candidate_source,
                "same_industry_candidate_source": (
                    peer_candidate_source
                ),
                "same_industry_candidates": peer_candidates,
                "same_industry_candidate_count": peer_candidate_count,
                "same_industry_candidates_returned": (
                    peer_candidates_returned
                ),
                "same_industry_candidates_truncated": (
                    peer_candidates_truncated
                ),
                "same_industry_candidates_missing_reason": (
                    peer_missing_reason
                ),
            },
        },
        complete=False,
        completeness_reason=(
            "sector not stored; classification version not stored"
            if industry
            else industry_reason
        ),
        sources=peer_sources,
        retrieved_at=(
            (submissions_doc or {}).get("retrieved_at")
            or (submissions_doc or {}).get("stored_at")
        ),
        freshness=_freshness_block(
            "submissions", (submissions_doc or {}).get("stored_at")
        ),
        missing_reason=sector_reason if industry else industry_reason,
        gap_reasons=[
            sector_reason,
            "classification_version_not_stated_in_stored_snapshot",
        ] + ([industry_reason] if industry_reason else []),
        source_last_available=(submissions_doc or {}).get("stored_at"),
    )

    sections["macro"] = _macro_references()

    # Bundle completeness contract (stated definition): the
    # bundle is complete when every one of the eight sections is
    # present with its completeness stated -- section complete
    # means data present with gaps explicitly reasoned
    # (gap_reasons); section incomplete/unavailable means data
    # absent, unreadable, quarantined or identity-incomplete and
    # always carries missing_reason(s). By-design incomplete
    # sections (sector not stored, macro Fed press reference, a
    # snapshot not yet ingested) keep complete=false truthfully
    # in their section and in incomplete_sections; they are never
    # forced complete to make the bundle pass. ``data_complete``
    # is the stricter reading: every section complete.
    expected_sections = [
        "profile", "listings", "facts", "filings", "prices",
        "corporate_actions", "sector_industry", "macro",
    ]
    sections_present = [
        name for name in expected_sections if name in sections
    ]
    def _section_stated(section):
        complete = section["completeness"].get("complete")
        if not isinstance(complete, bool):
            return False
        if section.get("complete") is not complete:
            return False
        status = section.get("section_status")
        if complete:
            return status == "complete" and not section.get(
                "missing_reason"
            )
        return (
            status in ("incomplete", "unavailable", "not_applicable")
            and bool(section.get("missing_reason"))
            and bool(section.get("missing_reasons"))
            and section["missing_reason"]
            in section["missing_reasons"]
        )

    completeness_stated = all(
        _section_stated(sections[name])
        for name in sections_present
    )
    bundle_complete = (
        sections_present == expected_sections and completeness_stated
    )
    incomplete_sections = sorted(
        name
        for name, section in sections.items()
        if not section["completeness"]["complete"]
    )
    section_statuses = {
        name: sections[name].get("section_status")
        for name in sections_present
    }
    incomplete_partitions = [
        partition
        for section in sections.values()
        for partition in section["completeness"].get(
            "incomplete_partitions", []
        )
    ]
    all_sources = sorted(
        {
            source
            for section in sections.values()
            for source in section["provenance"]["sources"]
        }
    )
    retrieved = [
        section["provenance"]["retrieved_at"]
        for section in sections.values()
        if section["provenance"]["retrieved_at"]
    ]
    last_available = [
        section["source_last_available"]
        for section in sections.values()
        if section["source_last_available"]
    ]
    return {
        "cik": cik_key,
        "tickers": tickers,
        "instrument_candidates": candidates,
        "provider": provider,
        "sections": sections,
        "sections_present": sections_present,
        "section_statuses": section_statuses,
        "completeness_definition": (
            "bundle complete = all eight sections present with "
            "completeness stated; section complete = data present "
            "with gaps explicitly reasoned in gap_reasons; "
            "incomplete/unavailable sections carry "
            "missing_reason(s); data_complete = every section "
            "complete"
        ),
        "completeness_stated": completeness_stated,
        "data_complete": not incomplete_sections,
        "incomplete_sections": incomplete_sections,
        **_envelope(
            sources=all_sources,
            retrieved_at=max(retrieved) if retrieved else None,
            freshness=_unknown_freshness(
                "per-section freshness included"
            ),
            complete=bundle_complete,
            incomplete_partitions=incomplete_partitions,
            completeness_reason=(
                "every section present with completeness stated; "
                "incomplete sections are stated truthfully, not "
                "forced complete: " + ",".join(incomplete_sections)
                if bundle_complete and incomplete_sections
                else None
                if bundle_complete
                else "sections missing or completeness not stated"
            ),
            content_sha256=fingerprint(sections),
            hash_scope="bundle sections",
            missing_reason=(
                None
                if not incomplete_sections
                else "incomplete_sections:" + ",".join(incomplete_sections)
            ),
            source_last_available=(
                max(last_available) if last_available else None
            ),
            provider=provider,
        ),
        "identity_provenance": index["provenance"],
    }



# --------------------------------------------------------------------------
# OpenAPI: declare the bearer scheme the middleware actually enforces
# --------------------------------------------------------------------------

_ERROR_RESPONSES = {
    "401": {"description": "Missing or wrong bearer key"},
    "403": {"description": "Display rights required for this source"},
    "404": {"description": "Not ingested / unknown dataset, symbol or evidence"},
    "409": {"description": "Incomplete partitions withheld by default; retry with include_incomplete=true for flagged rows"},
    "422": {"description": "Validation error (bounds, date range, lengths)"},
    "429": {"description": "Rate limited; see Retry-After"},
    "503": {"description": "Database unavailable, key misconfigured, or evidence mismatch"},
}


def custom_openapi():
    if app.openapi_schema:
        return app.openapi_schema
    schema = get_openapi(
        title=app.title,
        version=app.version,
        description=app.description,
        routes=app.routes,
    )
    schema.setdefault("components", {})["securitySchemes"] = {
        "bearerAuth": {"type": "http", "scheme": "bearer"}
    }
    for path, operations in schema.get("paths", {}).items():
        for operation in operations.values():
            if not isinstance(operation, dict):
                continue
            if path == "/healthz":
                operation.pop("security", None)
                operation.setdefault("responses", {}).setdefault(
                    "503", _ERROR_RESPONSES["503"]
                )
            else:
                operation["security"] = [{"bearerAuth": []}]
                responses = operation.setdefault("responses", {})
                for code, response in _ERROR_RESPONSES.items():
                    responses.setdefault(code, response)
    app.openapi_schema = schema
    return schema


app.openapi = custom_openapi
