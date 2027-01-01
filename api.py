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
import secrets
import sqlite3
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager, closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path as FsPath
from typing import Literal
from urllib.parse import quote, urlparse

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi import Path as PathParam
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse

import ingest
import market
import provenance
from market import ATTR
from provenance import (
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
from provenance import verified_read as read
from reconcile import reconcile
from statement_facts import annual_cost_of_revenue_selections
from universe import audit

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
    "Licence scope: usage_scope defaults to research (allowed: "
    "research, academic, internal). " + NO_LIVE_USE_BOUNDARY
)

app = FastAPI(
    title="US Equity Data API",
    version="0.7.0",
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


ProviderParam = Literal["archive", "massive", "apple", "dolt", "combined"]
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


def _reject_incomplete(complete, incomplete_partitions, include_incomplete):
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
            complete, incomplete_partitions, completeness_reason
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
            "incomplete_partitions": meta.get("incomplete_partitions") or [],
            "providers_included": meta.get("providers_included")
            or providers_included(provider),
        }
    if isinstance(result, list):
        return result[offset : offset + limit], len(result), {
            "complete": True,
            "incomplete_partitions": [],
            "providers_included": providers_included(provider),
        }
    raise HTTPException(503, "EVIDENCE_MISMATCH")


# Ticker -> CIK index cached by directory digest: resolve() is on the
# hot path of every issuer endpoint and must not rescan the whole
# directory per request. A new directory snapshot has a new digest, so
# the cache can never serve a stale mapping.
_resolve_cache = {}


def resolve(symbol):
    doc = _read("directory", "US")
    rows = doc.get("data")
    if not isinstance(rows, list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
    digest = doc.get("source_sha256")
    index = _resolve_cache.get(digest) if digest else None
    if index is None:
        index = {}
        for r in rows:
            if not isinstance(r, dict):
                continue
            ticker = r.get("ticker")
            cik = r.get("cik")
            if not isinstance(ticker, str):
                continue
            if isinstance(cik, bool) or not str(cik).isdigit():
                continue
            index.setdefault(ticker.upper(), set()).add(str(cik).zfill(10))
        if digest:
            _resolve_cache.clear()
            _resolve_cache[digest] = index
    keys = index.get(symbol.upper(), set())
    if len(keys) != 1:
        raise HTTPException(
            409 if keys else 404, "AMBIGUOUS" if keys else "UNKNOWN_SYMBOL"
        )
    return next(iter(keys))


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
    except HTTPException:
        raise
    except (FileNotFoundError, sqlite3.Error):
        raise HTTPException(503, "DATABASE_UNAVAILABLE")

    entries = []
    summary = {"fresh": 0, "stale": 0, "failed": 0, "never": 0}
    try:
        for ds, identity, attempted, last_status, fetched, source, digest in rows:
            max_age = max_age_for(ds)
            age = _age_seconds(fetched, now)
            label = _freshness_status(age, max_age, last_status, fetched is not None)
            summary[label] += 1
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
                    "completeness": completeness_fields(
                        None,
                        reason="snapshot integrity verified on read; "
                        "source coverage completeness not asserted",
                    ),
                    "missing_reason": (
                        None
                        if fetched
                        else "never_ingested_or_last_refresh_failed"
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
                    "missing_reason": None,
                    "freshness": _freshness_block(kind, group["latest"], now=now),
                    "completeness": completeness_fields(
                        None,
                        reason="per-partition completeness is reported "
                        "on market reads, not summarised here",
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
        "datasets": page,
        "market": market_entries,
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
                "usage_scope": USAGE_SCOPE_DEFAULT,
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
    doc.update(total=len(rows), data=rows[offset : offset + limit])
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


@app.get("/v1/issuers/{symbol}")
def profile(symbol: str = PathParam(..., min_length=1, max_length=32)):
    doc = _read("submissions", resolve(symbol))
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
    return _enrich_doc(doc, "submissions")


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


def _filings_page(cik_key, form, offset, limit, normalized_only):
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
    return _filings_page(resolve(symbol), form, offset, limit, False)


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
    if int(cik) == 0:
        raise HTTPException(422, "INVALID_CIK")
    return _filings_page(cik.zfill(10), form, offset, limit, True)


@app.get("/v1/issuers/{symbol}/facts")
def facts(
    symbol: str = PathParam(..., min_length=1, max_length=32),
    concept: str | None = Query(None, max_length=128),
    taxonomy: str = Query("us-gaap", max_length=64),
):
    # Whole document by design; core caches the verified read.
    doc = _read("facts", resolve(symbol))
    if concept:
        data = doc.get("data")
        try:
            doc["data"] = data["facts"][taxonomy][concept]
        except (KeyError, TypeError):
            raise HTTPException(404, "CONCEPT_NOT_REPORTED")
        doc.update(taxonomy=taxonomy, concept=concept)
    return _enrich_doc(doc, "facts")


@app.get("/v1/issuers/{symbol}/submissions")
def submissions(symbol: str = PathParam(..., min_length=1, max_length=32)):
    # Whole document by design; core caches the verified read.
    return _enrich_doc(_read("submissions", resolve(symbol)), "submissions")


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
    doc = _read(dataset, key)  # rights-checked in core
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
    if dataset == "prices":
        # Surface currency/exchange_mic/instrument_id/
        # adjustment_basis/open_null_reason/missing_reason and
        # integer volume; absent fields are null plus a reason.
        page = [surface_price_fields(r) for r in page]
        dates = [
            r["date"]
            for r in rows
            if isinstance(r, dict) and isinstance(r.get("date"), str)
        ]
        if dates:
            doc["source_last_available"] = max(dates)
    doc.update(total=len(rows), limit=limit, offset=offset, data=page)
    if not rows:
        doc["missing_reason"] = (
            "no_rows_matching_symbol" if symbol else "snapshot_has_no_rows"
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
    return _enrich_doc(doc, dataset, key)


@app.get("/v1/stocks/{symbol}/statements/{statement}")
def statements(
    symbol: str = PathParam(..., min_length=1, max_length=32),
    statement: str = PathParam(..., min_length=1, max_length=32),
):
    concepts = {
        "income": [
            "Revenues",
            "RevenueFromContractWithCustomerExcludingAssessedTax",
            "SalesRevenueNet",
            "CostOfRevenue",
            "CostOfGoodsAndServicesSold",
            "GrossProfit",
            "OperatingIncomeLoss",
            "NetIncomeLoss",
            "EarningsPerShareDiluted",
            "IncomeTaxExpenseBenefit",
            "InterestExpense",
            "ResearchAndDevelopmentExpense",
        ],
        "balance": [
            "Assets",
            "Liabilities",
            "AssetsCurrent",
            "LiabilitiesCurrent",
            "StockholdersEquity",
            "CashAndCashEquivalentsAtCarryingValue",
            "LongTermDebt",
            "InventoryNet",
            "AccountsReceivableNetCurrent",
            "RetainedEarningsAccumulatedDeficit",
        ],
        "cash": [
            "NetCashProvidedByUsedInOperatingActivities",
            "NetCashProvidedByUsedInFinancingActivities",
            "NetCashProvidedByUsedInInvestingActivities",
            "PaymentsToAcquirePropertyPlantAndEquipment",
            "DepreciationDepletionAndAmortization",
            "PaymentsOfDividends",
            "PaymentsForRepurchaseOfCommonStock",
        ],
    }
    if statement not in concepts:
        raise HTTPException(404, "UNKNOWN_STATEMENT")
    cik_key = resolve(symbol)
    doc = _read("facts", cik_key)
    data = doc.get("data")
    all_facts = data.get("facts") if isinstance(data, dict) else None
    facts_map = all_facts.get("us-gaap", {}) if isinstance(all_facts, dict) else {}
    if not isinstance(facts_map, dict):
        facts_map = {}
    doc.update(
        data={k: facts_map[k] for k in concepts[statement] if k in facts_map},
        missing=[k for k in concepts[statement] if k not in facts_map],
        scope="Selected reported US GAAP concepts, all durations",
    )
    if statement == "income" and isinstance(data, dict):
        # Canonical cost-of-revenue decision per annual period:
        # reconciliation-based, fail-closed, with rejected candidates
        # and reasons preserved. Raw concepts above stay verbatim.
        doc["selections"] = {
            "cost_of_revenue": annual_cost_of_revenue_selections(
                data, cik=cik_key
            )
        }
    if not doc["data"]:
        raise HTTPException(404, "NO_MATCHING_CONCEPTS")
    if doc["missing"]:
        doc["missing_reason"] = "concepts_not_reported:" + ",".join(doc["missing"])
    return _enrich_doc(
        doc,
        "facts",
        cik_key,
        complete=not doc["missing"],
        completeness_reason=(
            None
            if not doc["missing"]
            else "selected concepts not reported; see missing"
        ),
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
    _reject_incomplete(complete, incomplete, include_incomplete)
    page = []
    for row in rows[offset : offset + limit]:
        if isinstance(row, dict):
            row = dict(row)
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
        "rows": page,
        **_envelope(
            sources=_universe_sources(provider),
            retrieved_at=freshness.get("last_success"),
            freshness=freshness,
            complete=complete,
            incomplete_partitions=incomplete if isinstance(incomplete, list) else [],
            completeness_reason=(
                None if complete else "incomplete partitions; see summary"
            ),
            content_sha256=evidence.get("source_set_sha256")
            or fingerprint(page),
            hash_scope=(
                "source set" if evidence.get("source_set_sha256") else "returned rows page"
            ),
            missing_reason=(
                "missing_session_prices_reported_in_summary"
                if isinstance(missing_prices, int) and missing_prices
                else None
            ),
            source_last_available=session.isoformat(),
            provider=provider,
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
    rows. Price rows surface currency, exchange_mic, instrument_id,
    adjustment_basis, open_null_reason, missing_reason and integer
    volume (null plus a reason when the source did not report a
    field). usage_scope/display_rights/valuation_eligible and the
    no-live-use boundary are on every response.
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
    _reject_incomplete(
        meta["complete"], meta["incomplete_partitions"], include_incomplete
    )
    if not total:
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
    if rows and offset + len(rows) >= total:
        last = rows[-1].get("date") if isinstance(rows[-1], dict) else None
    else:
        tail, _, _ = _observations(
            symbol.upper(), kind, start.isoformat(), end.isoformat(), provider, 1, total - 1
        )
        last = tail[0].get("date") if tail and isinstance(tail[0], dict) else None
    if kind == "prices":
        rows = [surface_price_fields(r) for r in rows]
    else:
        rows = [
            {**r, "missing_reason": r.get("missing_reason")}
            if isinstance(r, dict)
            else r
            for r in rows
        ]
    providers, attributions = _attribution(rows)
    sources = _row_sources(rows)
    freshness = _market_freshness(kind, provider)
    missing_reason = None
    if quarantined:
        missing_reason = "quarantined_invalid_rows_excluded"
    elif not rows:
        missing_reason = "offset_beyond_total"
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
        "complete": meta["complete"],
        "incomplete_partitions": meta["incomplete_partitions"],
        "last_observation": last,
        "as_of": end,
        "quarantined_dates": quarantined,
        "data": rows,
        **_envelope(
            source_url=sources[0] if len(sources) == 1 else None,
            sources=sources,
            retrieved_at=_max_stamp(rows) or freshness.get("last_success"),
            freshness=freshness,
            complete=meta["complete"],
            incomplete_partitions=meta["incomplete_partitions"],
            completeness_reason=(
                None
                if meta["complete"]
                else "incomplete partitions included by explicit opt-in"
            ),
            content_sha256=fingerprint(rows),
            hash_scope="returned rows page",
            missing_reason=missing_reason,
            source_last_available=last,
            provider=provider,
        ),
    }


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
    doc = _read("facts", resolve(symbol))
    try:
        result = sec_facts(doc, taxonomy, concept, unit)
        result["freshness"] = _freshness_block("facts", doc.get("stored_at"))
        result["stale"] = result["freshness"].get("stale")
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
    _require_tables(("observations", "batches"))
    # Groups are paginated after reconcile, inside the capped range.
    rows, total, meta = _observations(
        symbol.upper(), kind, start.isoformat(), end.isoformat(), "combined", 100000, 0
    )
    complete = bool(meta["complete"] and total <= len(rows))
    _reject_incomplete(complete, meta["incomplete_partitions"], include_incomplete)
    if kind == "prices":
        rows = [surface_price_fields(r) for r in rows]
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
                            }
                        ]
                elif "complete" in result:
                    complete = bool(result["complete"])
                    incomplete = result.get("incomplete_partitions") or []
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
        page = db.execute(
            """SELECT o.payload, COALESCE(v.source, b.source), b.digest, b.observed,
                      o.provider, o.partition, o.kind, o.symbol, o.day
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
                record = provenance.market_record(row[:7])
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
                missing_reason=None if records else "offset_beyond_total",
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
    from gaps import investigate

    try:
        report = investigate(session)
    except LookupError:
        raise HTTPException(503, "DIRECTORIES_MISSING")
    if not isinstance(report, dict) or not isinstance(report.get("data"), list):
        raise HTTPException(503, "EVIDENCE_MISMATCH")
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
    for field, value in _envelope(
        source_url=report.get("activity_source"),
        retrieved_at=None,
        freshness=_unknown_freshness(
            "gap report does not carry a retrieval time; see "
            "activity receipt for source provenance"
        ),
        complete=(unpriced == 0) if isinstance(unpriced, int) else None,
        completeness_reason=(
            None
            if unpriced == 0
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
