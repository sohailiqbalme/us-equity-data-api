"""Parallel writers share one WAL database. Upstream addresses fixed here.

Provenance honesty: a stored snapshot proves local content consistency
(digest + replay of the stored raw bytes under the stored normalizer).
It does not authenticate the origin; the source host is allowlisted at
ingest time so a fabricated URL cannot be labelled as an official feed.
"""

import argparse
import hashlib
import json
import math
import os
import re
import sqlite3
import subprocess
import time
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree

DB = Path(os.getenv("DATA_DB", "market.sqlite"))
_DB_AT_IMPORT = DB
_DB_FROM_LOAD_ENV = None


def load_env():
    """Load .env (config loader) and re-resolve DB from it.

    Every collector/entry module calls this first thing on start
    (its main() / __main__ block), so a direct
    ``python -m us_equity_data_api.collectors.feeds funds US``
    picks up DATA_DB / DATA_USER_AGENT / provider keys from .env
    exactly like serve/cli do. Real environment variables always
    override .env file values (config.load_dotenv). DB is only
    re-resolved while it still holds the import-time (or a
    previous load_env) value, so a caller/test that pointed DB
    elsewhere explicitly is never silently redirected.
    Returns the variable NAMES loaded from the file.
    """
    global DB, _DB_FROM_LOAD_ENV
    from us_equity_data_api.config import load_dotenv

    loaded = load_dotenv()
    raw = os.getenv("DATA_DB") or os.getenv("DATA_DB_PATH")
    if raw and DB in (_DB_AT_IMPORT, _DB_FROM_LOAD_ENV):
        DB = Path(raw)
        _DB_FROM_LOAD_ENV = DB
    return loaded


class SourceUnavailableError(RuntimeError):
    """Upstream source unavailable (e.g. HTTP 403 from notices).

    Carries a stated, machine-readable ``reason`` such as
    ``source_unavailable_http_403``. This is never an empty
    success: collectors record the reason as the job status and
    exit non-zero; readers keep serving any prior verified
    snapshot, flagged stale/failed with this reason.
    """

    def __init__(self, reason, detail=None):
        self.reason = reason
        super().__init__(detail or reason)


def source_unavailable_from_curl(stderr, host, returncode):
    """SourceUnavailableError from a failed curl run.

    Only the HTTP status code is reported; curl's stderr (which
    echoes the URL) is never propagated.
    """
    text = (
        stderr.decode("utf-8", "replace")
        if isinstance(stderr, (bytes, bytearray))
        else str(stderr or "")
    )
    match = (
        re.search(r"\bHTTP[/ ]\d(?:\.\d)?\s+(\d{3})\b", text)
        or re.search(r"returned error:\s*(\d{3})\b", text)
        or re.search(r"\berror:\s*(\d{3})\b", text)
    )
    if match:
        code = match.group(1)
        return SourceUnavailableError(
            f"source_unavailable_http_{code}",
            f"source unavailable: HTTP {code} from {host}",
        )
    return SourceUnavailableError(
        "source_unavailable_transport",
        f"source unavailable: download from {host} failed "
        f"(curl exit {returncode})",
    )


_SOURCE_UNAVAILABLE_RE = re.compile(
    r"^source_unavailable(?:_http_(\d{3})|_[a-z0-9]+(?:_[a-z0-9]+)*)?$"
)


def source_unavailable_record(dataset, identity, status,
                              recorded_at=None, last_success=None):
    """Structured source-unavailable record, or None.

    Shape: {dataset, identity, code, reason, http_status,
    recorded_at, last_success}. ``code`` and ``reason`` are the
    same machine-readable reason (e.g.
    ``source_unavailable_http_403``); only that sanitized code is
    ever surfaced -- never a URL, upstream body, or credential.
    A status that is not a well-formed source_unavailable code
    returns None rather than echoing arbitrary stored text.
    """
    if not isinstance(status, str):
        return None
    match = _SOURCE_UNAVAILABLE_RE.fullmatch(status.strip())
    if not match:
        return None
    reason = status.strip()
    return {
        "dataset": dataset,
        "identity": identity,
        "code": reason,
        "reason": reason,
        "http_status": int(match.group(1)) if match.group(1) else None,
        "recorded_at": recorded_at,
        "last_success": last_success,
    }


def record_job_status(kind, key, status, attempted=None):
    """Persist one refresh outcome in jobs (the status read path).

    This is the persistence the API reads back: /v1/status and the
    dataset route surface a source-unavailable reason from this
    row, so a collector failure is visible in the API, not only
    in the collector's exit message.
    """
    stamp = attempted or datetime.now(UTC).isoformat()
    with connect() as db:
        db.execute(
            "INSERT OR REPLACE INTO jobs(dataset,identity,attempted,status) "
            "VALUES(?,?,?,?)",
            (kind, key, stamp, status),
        )
        db.commit()
    return stamp


def record_source_unavailable(kind, key, reason, attempted=None):
    """Record a source-unavailable failure; return its record.

    The reason is sanitized to a well-formed
    ``source_unavailable...`` code before storage; anything else
    is stored as ``source_unavailable_transport`` so no raw
    upstream text or secret can reach the jobs table / API.
    """
    record = source_unavailable_record(kind, key, reason)
    code = record["code"] if record else "source_unavailable_transport"
    stamp = record_job_status(kind, key, code, attempted)
    return source_unavailable_record(kind, key, code, recorded_at=stamp)


# Standardized reject records (every surface that reports
# rejected/quarantined records), emitted at the source so direct
# collector dicts already match the API/CLI-normalized shape:
#   reject_records:        [{"source": str|None,
#                            "record": str|None,
#                            "field": str|None,
#                            "reason": str}, ...]  (exact shape,
#                            one per reject; capped, see below)
#   reject_reasons:        sorted unique reasons of the records
#   reject_reason_counts:  {reason: count} counted from the records
#   reject_reason_records: legacy aggregated summary, one
#                          {"code", "count", "example"?, "field"?}
#                          per reason, kept for back-compat.
# ``source`` is the originating provider/dataset identity (null
# when unstated, never invented; a URL contributes its hostname
# only). ``record`` is a short safe locator (e.g. "row:3", a
# symbol, a date) truncated to 80 chars -- never a raw payload,
# URL with query, credential or free-text upstream message; an
# unsafe locator/field becomes null, it is not truncated into a
# leak. ``field`` names the rejected field when known (<=64).
# When only aggregated evidence survives (counts, or one capped
# example per reason), records expand to the stated count: the
# first record per reason carries the known example/field, the
# rest carry record=null/field=null rather than invented
# locators. A rejected total above the recorded reasons adds
# "reason_not_recorded" records so counts sum to the total.
# Expansion is capped at MAX_REJECT_RECORDS; then
# reject_records_truncated=true and reject_records_total state
# the exact total (counts/reasons/legacy summary stay exact).
# This mirrors api.provenance's normalize helpers; it cannot
# import them (provenance imports this module), so the two
# implementations are kept semantically identical.
REJECT_RECORD_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["source", "record", "field", "reason"],
    "properties": {
        "source": {
            "type": ["string", "null"], "maxLength": 80,
            "description": "provider/dataset identity, null if unstated",
        },
        "record": {
            "type": ["string", "null"], "maxLength": 80,
            "description": "safe locator/excerpt only, null if unknown",
        },
        "field": {
            "type": ["string", "null"], "maxLength": 64,
            "description": "rejected field name, null if unknown",
        },
        "reason": {"type": "string", "minLength": 1, "maxLength": 128},
    },
}

REJECT_REASON_RECORD_SCHEMA = {
    "reject_records": [REJECT_RECORD_SCHEMA],
    "reject_reasons": "sorted unique reasons of reject_records",
    "reject_reason_counts": "{reason: count} counted from reject_records",
    "reject_reason_records": [
        {"code": "str", "count": "int",
         "example": "str, optional safe locator only",
         "field": "str, optional rejected field name"}
    ],
    "reject_records_truncated": (
        "true only when reject_records is capped; "
        "reject_records_total then states the exact total and "
        "reject_reason_counts stays exact"
    ),
    "reject_records_total": (
        "exact reject total, present only when "
        "reject_records_truncated is true"
    ),
}

MAX_REJECT_RECORDS = 100_000
_SAFE_EXAMPLE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.\-:/]*$")
_SAFE_FIELD_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.\-]*$")
_UNSAFE_CODE_MARKERS = (
    "@", "=", "bearer", "token", "password", "secret", "api_key",
    "apikey", "authorization", "credential", "private_key",
)


def _safe_reject_code(reason):
    text = str(reason).strip() if reason is not None else ""
    if not text or len(text) > 128:
        return "reason_not_recorded"
    lowered = text.lower()
    if any(marker in lowered for marker in _UNSAFE_CODE_MARKERS):
        return "reason_not_recorded"
    if any(ord(c) < 0x20 or ord(c) == 0x7F for c in text):
        return "reason_not_recorded"
    # Legacy reason codes are preserved verbatim (some are short
    # phrases, e.g. "duplicate day"); only over-long free text --
    # which could be an upstream message -- is not echoed.
    return text


def _safe_reject_token(value, max_length):
    """Safe locator/source token, truncated; unsafe -> None."""
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or not _SAFE_EXAMPLE_RE.fullmatch(text):
        return None
    lowered = text.lower()
    if any(marker in lowered for marker in _UNSAFE_CODE_MARKERS):
        return None
    return text[:max_length]


def _safe_reject_example(value):
    return _safe_reject_token(value, 80)


def _safe_reject_field(value):
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or not _SAFE_FIELD_RE.fullmatch(text):
        return None
    return text[:64]


def _safe_reject_source(value):
    """Source identity token; a URL contributes its hostname only."""
    if isinstance(value, str) and "://" in value:
        value = urlsplit(value).hostname or None
    return _safe_reject_token(value, 80)


def _reject_count(value, default=1):
    if isinstance(value, bool):
        return 0
    try:
        count = int(value)
    except (TypeError, ValueError):
        return default
    return count if count > 0 else 0


def normalize_reject_record(item, source=None):
    """One legacy reject item -> exactly {source, record, field, reason}.

    Accepts a reason string, a dict in any legacy shape
    (exact record, {"code", "count", "example", "field"},
    {"reason", ...}), or a tuple/list: (source, record, field,
    reason), (record, field, reason), (reason, count) or
    (record, reason) where record is an int/date/row locator.
    ``source`` is the surface's stated origin, used only when
    the item states none.
    """
    src = record = field = reason = None
    if isinstance(item, dict):
        reason = item.get("reason", item.get("code"))
        record = item.get("record", item.get("example"))
        if record is None:
            record = item.get("locator", item.get("day"))
        if record is None and isinstance(item.get("row"), int):
            record = f"row:{item['row']}"
        field = item.get("field")
        src = item.get("source", item.get("provider"))
        if src is None:
            src = item.get("dataset", item.get("source_url"))
    elif isinstance(item, (list, tuple)):
        values = list(item)
        if len(values) >= 4:
            src, record, field, reason = values[:4]
        elif len(values) == 3:
            record, field, reason = values
        elif len(values) == 2:
            first, second = values
            if isinstance(second, int) and not isinstance(second, bool):
                reason = first  # legacy (reason, count)
            elif isinstance(first, int) and not isinstance(first, bool):
                record, reason = f"row:{first}", second
            elif isinstance(first, str) and (
                re.fullmatch(r"\d{4}-\d{2}-\d{2}", first)
                or first.startswith("row:")
            ):
                record, reason = first, second
            else:
                reason, field = first, second
        elif len(values) == 1:
            reason = values[0]
    elif item is not None:
        reason = item
    return {
        "source": _safe_reject_source(src)
        or _safe_reject_source(source),
        "record": _safe_reject_token(record, 80),
        "field": _safe_reject_field(field),
        "reason": _safe_reject_code(reason),
    }


def _reject_groups(items, source_hint):
    """Legacy items -> [(exact record template, count), ...]."""
    groups = []
    if isinstance(items, dict):
        # {reason: count} or {reason: {count, example, field}} map.
        for code in sorted(items, key=str):
            value = items[code]
            if isinstance(value, dict):
                template = normalize_reject_record(
                    {"reason": code, **value}, source_hint
                )
                count = _reject_count(value.get("count", 1), default=0)
            else:
                template = normalize_reject_record(code, source_hint)
                count = _reject_count(value, default=0)
            if count:
                groups.append((template, count))
        return groups
    for item in items or []:
        count = 1
        if isinstance(item, dict) and "count" in item:
            count = _reject_count(item.get("count"), default=0)
        elif (
            isinstance(item, (list, tuple)) and len(item) == 2
            and isinstance(item[1], int)
            and not isinstance(item[1], bool)
        ):
            count = _reject_count(item[1], default=0)
        if count:
            groups.append(
                (normalize_reject_record(item, source_hint), count)
            )
    return groups


def _reject_fields_from_groups(groups, rejected=None, source_hint=None):
    counts = {}
    legacy = {}
    for template, count in groups:
        reason = template["reason"]
        counts[reason] = counts.get(reason, 0) + count
        entry = legacy.setdefault(reason, {"count": 0})
        entry["count"] += count
        if "example" not in entry and template["record"] is not None:
            entry["example"] = template["record"]
        if "field" not in entry and template["field"] is not None:
            entry["field"] = template["field"]
    recorded = sum(counts.values())
    remainder = 0
    if rejected is not None:
        remainder = max(_reject_count(rejected, default=0) - recorded, 0)
    if remainder:
        reason = "reason_not_recorded"
        counts[reason] = counts.get(reason, 0) + remainder
        entry = legacy.setdefault(reason, {"count": 0})
        entry["count"] += remainder
        groups = groups + [(
            {
                "source": _safe_reject_source(source_hint),
                "record": None, "field": None, "reason": reason,
            },
            remainder,
        )]
    total = recorded + remainder
    records = []
    for template, count in groups:
        if len(records) >= MAX_REJECT_RECORDS:
            break
        records.append(dict(template))
        # Aggregated evidence knows one locator/field at most; the
        # rest are stated as unknown, never copied locators.
        unknown = {**template, "record": None, "field": None}
        records.extend(
            dict(unknown)
            for _ in range(
                min(count - 1, MAX_REJECT_RECORDS - len(records))
            )
        )
    fields = {
        "reject_records": records,
        "reject_reasons": sorted(counts),
        "reject_reason_counts": {
            code: counts[code] for code in sorted(counts)
        },
        "reject_reason_records": [
            {"code": code, **legacy[code]} for code in sorted(legacy)
        ],
    }
    if total > len(records):
        fields["reject_records_truncated"] = True
        fields["reject_records_total"] = total
    return fields


def empty_reject_fields():
    return _reject_fields_from_groups([])


def reject_reason_fields(reasons, rejected=None, source=None):
    """Agreed reject fields: exact records + reasons/counts/legacy.

    ``reasons`` may be an iterable of per-record items (reason
    strings, exact/legacy record dicts, tuples -- see
    normalize_reject_record) or a ``{reason: count}`` /
    ``{reason: record}`` mapping. ``source`` is the originating
    provider/dataset identity stamped on records that state
    none. ``rejected`` is the surface's total rejected count
    when it may exceed the recorded reasons (a legacy
    verified_batches count with no rejects-table rows): the
    unrecorded remainder is counted honestly as
    ``reason_not_recorded`` so ``sum(counts.values())`` always
    equals ``max(rejected, recorded)`` (schema:
    REJECT_REASON_RECORD_SCHEMA).
    """
    return _reject_fields_from_groups(
        _reject_groups(reasons, source), rejected, source
    )


def _reject_source_hint(surface, hint=None):
    if hint is not None:
        return hint
    if not isinstance(surface, dict):
        return None
    provider = surface.get("provider")
    if provider == "sec" and surface.get("kind"):
        return surface["kind"]  # snapshot quarantine: dataset identity
    if surface.get("dataset"):
        return surface["dataset"]
    if provider and provider != "combined":
        return provider
    return surface.get("source") or surface.get("source_url")


def normalize_reject_fields(surface, rejected=None, source=None):
    """Standard fields from any surface dict carrying reject fields.

    Accepts a dict with any of reject_records / rejects /
    quarantine / reject_reason_records / reject_reason_counts /
    reject_reasons / rejected (older surfaces carry only the
    legacy pair); stated counts supplement exact records,
    otherwise counts are authoritative and the aggregated
    example/field seeds the first record per reason.
    Per-partition exact records nested in incomplete-partition
    lists are adopted when they account for the surface counts,
    so a merged surface keeps each record's own source.
    ``source`` overrides the origin derived from the surface.
    Always returns all fields, mutually consistent.
    """
    hint = _reject_source_hint(surface, source)
    if not isinstance(surface, dict):
        return reject_reason_fields([], rejected, source=hint)
    if rejected is None:
        rejected = surface.get("rejected")
    counts = surface.get("reject_reason_counts")

    def supplemented(items):
        groups = _reject_groups(items, hint)
        if isinstance(counts, dict) and counts:
            have = {}
            for template, count in groups:
                have[template["reason"]] = (
                    have.get(template["reason"], 0) + count
                )
            for code in sorted(counts, key=str):
                reason = _safe_reject_code(code)
                extra = _reject_count(counts[code], default=0) - have.get(
                    reason, 0
                )
                if extra > 0:
                    groups.append((
                        normalize_reject_record(code, hint), extra
                    ))
        return _reject_fields_from_groups(groups, rejected, hint)

    exact = surface.get("reject_records")
    if isinstance(exact, list) and exact:
        return supplemented(exact)
    for key in ("rejects", "quarantine", "rejected_records"):
        legacy_list = surface.get(key)
        if isinstance(legacy_list, list) and legacy_list:
            return supplemented(legacy_list)
    aggregated = surface.get("reject_reason_records")
    if isinstance(counts, dict) and counts:
        # Adopt nested per-partition records when they exactly
        # account for the stated counts (merged surfaces).
        for key in ("incomplete_partition_details",
                    "incomplete_partitions"):
            nested = surface.get(key)
            if not isinstance(nested, list) or not nested:
                continue
            merged = merge_reject_reason_counts(
                [item for item in nested if isinstance(item, dict)]
            )
            if merged["reject_reason_counts"] == {
                _safe_reject_code(code): _reject_count(n, default=0)
                for code, n in counts.items()
                if _reject_count(n, default=0)
            } and merged["reject_records"]:
                return _reject_fields_from_groups(
                    _reject_groups(merged["reject_records"], hint),
                    rejected, hint,
                )
        examples = {}
        if isinstance(aggregated, list):
            for item in aggregated:
                if isinstance(item, dict):
                    examples.setdefault(
                        _safe_reject_code(
                            item.get("code", item.get("reason"))
                        ),
                        item,
                    )
        items = []
        for code in sorted(counts, key=str):
            example = examples.get(_safe_reject_code(code), {})
            items.append({
                "reason": code, "count": counts[code],
                "example": example.get(
                    "example", example.get("record")
                ),
                "field": example.get("field"),
                "source": example.get("source"),
            })
        return _reject_fields_from_groups(
            _reject_groups(items, hint), rejected, hint
        )
    if isinstance(aggregated, list) and aggregated:
        return _reject_fields_from_groups(
            _reject_groups(aggregated, hint), rejected, hint
        )
    reasons = surface.get("reject_reasons")
    if isinstance(reasons, list) and reasons:
        return _reject_fields_from_groups(
            _reject_groups(reasons, hint), rejected, hint
        )
    return _reject_fields_from_groups([], rejected, hint)


def merge_reject_reason_counts(count_maps, source=None, rejected=None):
    """Aggregate reject evidence into the standard fields.

    Each item may be a {code: count} map, a records list, a
    single exact/legacy record dict, or a surface dict carrying
    reject_records/reject_reason_counts/records; per-record
    sources/locators are preserved, counts add up exactly, and
    the legacy summary keeps the first safe example/field per
    code. ``source`` is the fallback origin for items stating
    none. A truncated surface contributes its full counts via
    the legacy summary (its exact records were capped).
    """
    if isinstance(count_maps, dict):
        count_maps = [count_maps]
    groups = []
    for item in count_maps or []:
        if isinstance(item, dict) and any(
            key in item for key in (
                "reject_records", "rejects", "quarantine",
                "reject_reason_records", "reject_reason_counts",
                "reject_reasons", "rejected",
            )
        ):
            fields = normalize_reject_fields(item, source=source)
            if fields.get("reject_records_truncated"):
                groups.extend(_reject_groups(
                    fields["reject_reason_records"], source
                ))
            else:
                groups.extend(_reject_groups(
                    fields["reject_records"], source
                ))
        elif isinstance(item, dict) and (
            "reason" in item or "code" in item
        ) and set(item) <= {
            "source", "record", "field", "reason", "code",
            "count", "example", "locator", "day", "row",
            "provider", "dataset", "source_url",
        }:
            groups.extend(_reject_groups([item], source))
        elif isinstance(item, dict):
            groups.extend(_reject_groups(item, source))
        elif isinstance(item, (list, tuple)):
            groups.extend(_reject_groups(item, source))
        elif item is not None:
            groups.extend(_reject_groups([item], source))
    return _reject_fields_from_groups(groups, rejected, source)


DIRECTORY = "https://www.sec.gov/files/company_tickers_exchange.json"
SEC = "https://data.sec.gov/"
YIELDS = (
    "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/pages/xml"
    "?data=daily_treasury_yield_curve&field_tdr_date_value="
)

# Normalizer version stamped into every snapshot/batch at ingest time.
# provenance.RULES mirrors this; responses report the stored value.
NORMALIZER = "us-data/0.9.0"
LEGACY_NORMALIZER = "us-data/legacy"

MAX_RAW_BYTES = 64 * 1024 * 1024
# The one scoped exception to the 64 MiB download cap: the exact
# SEC bulk submissions archive (the real file exceeds 64 MiB).
# Only this exact https host+path (no query/fragment/credentials,
# default port) gets the larger cap; every other URL -- including
# other sec.gov paths and this path with a query string -- keeps
# MAX_RAW_BYTES. The cap is a download bound only; snapshot
# ingest still enforces MAX_RAW_BYTES on stored raw payloads.
BULK_SUBMISSIONS_URL = (
    "https://www.sec.gov/Archives/edgar/daily-index/bulkdata/"
    "submissions.zip"
)
BULK_SUBMISSIONS_MAX_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB
MAX_JSON_DEPTH = 100

# Dataset -> allowed source hosts (exact host or any subdomain of it).
SOURCE_HOSTS = {
    "directory": ("sec.gov",),
    "facts": ("sec.gov",),
    "submissions": ("sec.gov",),
    "submissions-archive": ("sec.gov",),
    "insiders": ("sec.gov",),
    "holdings": ("sec.gov",),
    "exposure": ("sec.gov",),
    "funds": ("sec.gov",),
    "treasury": ("home.treasury.gov",),
    "listings": ("nasdaqtrader.com",),
    "notices": ("nasdaqtrader.com",),
    "macro": ("api.bls.gov",),
    "news": ("federalreserve.gov",),
    "fed": ("federalreserve.gov",),
    "finra": ("cdn.finra.org",),
}
# Kinds whose bytes come from a local file with a public citation URL.
CITATION_KINDS = {"prices", "actions"}
# Fixed upstream hosts download() may ever contact.
DOWNLOAD_HOSTS = (
    "sec.gov",
    "home.treasury.gov",
    "nasdaqtrader.com",
    "api.bls.gov",
    "federalreserve.gov",
    "cdn.finra.org",
)
LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}
JSON_KINDS = {
    "directory",
    "facts",
    "submissions",
    "submissions-archive",
    "funds",
    "macro",
    "signals",
}
ACCESSION_RE = re.compile(r"\d{10}-\d{2}-\d{6}")
# Archived submissions pages referenced from filings.files. The name is
# bound to the issuer CIK so a document cannot point collection at an
# unrelated issuer's page or at an arbitrary path.
ARCHIVE_NAME_RE = re.compile(r"CIK(\d{10})-submissions-(\d{3,6})\.json")
MAX_ARCHIVE_PAGES = 1000
MAX_MERGED_FILINGS = 250000


def _host_allowed(host, domains):
    return bool(host) and any(
        host == domain or host.endswith("." + domain) for domain in domains
    )


def validate_source_url(kind, url):
    """Reject a source URL that does not match the dataset's origin."""
    if not isinstance(url, str) or not url or url != url.strip():
        raise ValueError("invalid source URL")
    if any(ord(c) < 0x20 or ord(c) == 0x7F for c in url):
        raise ValueError("invalid source URL")
    parts = urlsplit(url)
    host = (parts.hostname or "").lower()
    if parts.username or parts.password or parts.fragment:
        raise ValueError("source URL must not carry credentials or a fragment")
    if kind == "signals":
        # Local signal service only, over loopback HTTP.
        if parts.scheme != "http" or host not in LOOPBACK_HOSTS:
            raise ValueError("signals source must be loopback http")
        return url
    if parts.scheme != "https" or not host:
        raise ValueError("source URL must be https with a host")
    if parts.port not in (None, 443):
        raise ValueError("source URL must use the default https port")
    if kind in CITATION_KINDS:
        # Local-file citation: any public https host, but no query string
        # (queries can smuggle tokens into stored provenance).
        if parts.query:
            raise ValueError("citation URL must not carry a query string")
        return url
    domains = SOURCE_HOSTS.get(kind)
    if domains is None:
        raise ValueError("unknown dataset: " + str(kind))
    if not _host_allowed(host, domains):
        raise ValueError(f"source host {host} not allowed for dataset {kind}")
    return url


BUSY_TIMEOUT_MS = 30000


def _is_lock_error(exc):
    message = str(exc).lower()
    return any(
        marker in message
        for marker in ("locked", "busy", "duplicate column", "already exists")
    )


def retry_on_lock(db, fn, deadline_seconds=30.0):
    """Run schema DDL, retrying while a parallel writer holds the DB.

    Parallel refresh children may all start on a fresh database and
    race CREATE TABLE / ALTER TABLE. busy_timeout covers most waits;
    this covers the schema-change cases SQLite reports immediately.
    Call outside any caller transaction: a failed attempt is rolled
    back before retrying.
    """
    deadline = time.monotonic() + deadline_seconds
    delay = 0.02
    while True:
        try:
            return fn()
        except sqlite3.OperationalError as exc:
            if not _is_lock_error(exc) or time.monotonic() >= deadline:
                raise
            db.rollback()
            time.sleep(delay)
            delay = min(delay * 2, 0.5)


def table_columns(db, table):
    return {row[1] for row in db.execute(f"PRAGMA table_info({table})")}


def migrate_columns(db, table, columns):
    """Add missing columns to an existing table; no-op if table absent."""
    existing = table_columns(db, table)
    if not existing:
        return
    for name, decl in columns.items():
        if name not in existing:
            try:
                db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")
            except sqlite3.OperationalError as exc:
                # A parallel writer added it first; that is success.
                # Only the statement rolls back, never the caller's
                # transaction, so this is safe inside BEGIN IMMEDIATE.
                if "duplicate column" not in str(exc).lower():
                    raise


def ensure_schema(db=None):
    """Create/migrate the core tables. Writers/startup only.

    Market tables are created by market.init(); if they already exist,
    their migration columns are added here too so a single writer
    connection brings an old database fully up to date. Safe to call
    concurrently from parallel writers on a fresh database.
    """
    if db is None:
        return connect()
    return retry_on_lock(db, lambda: _ensure_schema_once(db))


def _ensure_schema_once(db):
    db.execute("""CREATE TABLE IF NOT EXISTS snapshots
        (dataset TEXT, identity TEXT, source TEXT, fetched TEXT, sha256 TEXT,
        body TEXT, normalizer TEXT, retrieved_at TEXT, source_revision TEXT,
        PRIMARY KEY(dataset,identity))""")
    db.execute("""CREATE TABLE IF NOT EXISTS archive
        (dataset TEXT, identity TEXT, sha256 TEXT, source TEXT, fetched TEXT, raw BLOB,
        PRIMARY KEY(dataset,identity,sha256))""")
    db.execute("""CREATE TABLE IF NOT EXISTS jobs
        (dataset TEXT, identity TEXT, attempted TEXT, status TEXT,
        PRIMARY KEY(dataset,identity))""")
    # Quarantined records (market partitions and snapshot
    # datasets such as funds): one row per rejected record with
    # its reason, so reject_reasons/counts surfaces read the
    # same evidence the collector recorded.
    db.execute("""CREATE TABLE IF NOT EXISTS rejects
        (provider TEXT, kind TEXT, partition TEXT, day TEXT,
        reason TEXT, PRIMARY KEY(provider,kind,partition,day))""")
    migrate_columns(
        db,
        "snapshots",
        {"normalizer": "TEXT", "retrieved_at": "TEXT", "source_revision": "TEXT"},
    )
    migrate_columns(db, "batches", {"normalizer": "TEXT", "source_revision": "TEXT"})
    migrate_columns(
        db,
        "verified_batches",
        {"complete": "INTEGER DEFAULT 1", "rejected": "INTEGER DEFAULT 0"},
    )
    db.commit()
    return db


def _chmod_db_files():
    for suffix in ("", "-wal", "-shm"):
        try:
            os.chmod(str(DB) + suffix, 0o600)
        except OSError:
            pass


def connect(readonly=False):
    """Open the database.

    Writer mode (default) enables WAL with a generous busy timeout so
    parallel refresh children can write concurrently, ensures the
    schema, and restricts the DB/WAL/SHM files to 0600. Readonly mode
    opens SQLite mode=ro, runs no DDL, and raises FileNotFoundError
    when the database does not exist yet.
    """
    if readonly:
        if not Path(DB).is_file():
            raise FileNotFoundError(f"database not ingested yet: {DB}")
        uri = Path(DB).resolve().as_uri() + "?mode=ro"
        db = sqlite3.connect(uri, uri=True, timeout=BUSY_TIMEOUT_MS / 1000)
        db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        return db
    db = sqlite3.connect(DB, timeout=BUSY_TIMEOUT_MS / 1000)
    try:
        db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        # Switching journal mode needs a brief exclusive moment; retry
        # while a parallel child is mid-schema on a fresh database.
        retry_on_lock(
            db, lambda: db.execute("PRAGMA journal_mode=WAL").fetchone()
        )
        db.execute("PRAGMA synchronous=NORMAL")
        # Restrict before schema writes create -wal/-shm; SQLite also
        # gives those files the database file's permissions.
        _chmod_db_files()
        ensure_schema(db)
    except BaseException:
        db.close()
        raise
    _chmod_db_files()
    return db


def _check_json_depth(raw):
    """Iterative bracket-depth scan (string-aware) before json.loads.

    Bounds parser recursion on hostile nesting; also used for the JSON
    kinds parsed in sources.py, which this module cannot guard itself.
    """
    depth = 0
    in_string = False
    escaped = False
    for byte in raw:
        if in_string:
            if escaped:
                escaped = False
            elif byte == 0x5C:  # backslash
                escaped = True
            elif byte == 0x22:  # quote
                in_string = False
            continue
        if byte == 0x22:
            in_string = True
        elif byte in (0x7B, 0x5B):  # { [
            depth += 1
            if depth > MAX_JSON_DEPTH:
                raise ValueError("JSON nesting too deep")
        elif byte in (0x7D, 0x5D):  # } ]
            depth -= 1


def _reject_constant(name):
    raise ValueError("non-finite JSON constant: " + name)


def _loads(raw):
    _check_json_depth(raw)
    return json.loads(raw, parse_constant=_reject_constant)


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _cik(value):
    if _is_int(value):
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    raise ValueError("invalid cik")


def _parse_treasury(key, raw):
    upper = raw.upper()
    if b"<!DOCTYPE" in upper or b"<!ENTITY" in upper:
        raise ValueError("treasury XML must not declare DOCTYPE/ENTITY")
    try:
        root = ElementTree.fromstring(raw)
    except ElementTree.ParseError as exc:
        raise ValueError("invalid treasury XML") from exc
    rows = []
    seen = set()
    previous = None
    for item in root.findall(".//{*}properties"):
        fields = {el.tag.split("}")[-1]: el.text for el in item}
        stamp = fields.get("NEW_DATE")
        if not stamp:
            raise ValueError("treasury row missing NEW_DATE")
        try:
            day = date.fromisoformat(stamp[:10])
        except ValueError as exc:
            raise ValueError("invalid treasury date") from exc
        if str(day.year) != str(key):
            raise ValueError("unexpected year")
        if day in seen:
            raise ValueError("duplicate treasury date")
        if previous is not None and day < previous:
            raise ValueError("treasury dates out of order")
        seen.add(day)
        previous = day
        rates = {}
        for name, value in fields.items():
            if not name.startswith("BC_") or not value:
                continue
            try:
                rate = float(value)
            except ValueError as exc:
                raise ValueError("invalid treasury rate") from exc
            if not math.isfinite(rate) or abs(rate) > 1000:
                raise ValueError("treasury rate out of bounds")
            rates[name[3:]] = rate
        if not rates:
            raise ValueError("empty yield curve row")
        rows.append({"date": day.isoformat(), "rates_percent": rates})
    if not rows:
        raise ValueError("empty yield curve")
    return rows


def _parse_directory(obj):
    if not isinstance(obj, dict):
        raise ValueError("directory format changed")
    fields = obj.get("fields")
    data = obj.get("data")
    if (
        not isinstance(fields, list)
        or set(fields) != {"cik", "name", "ticker", "exchange"}
        or not isinstance(data, list)
        or not data
    ):
        raise ValueError("directory format changed")
    rows = []
    for row in data:
        if not isinstance(row, (list, tuple)) or len(row) != len(fields):
            raise ValueError("directory row format changed")
        record = dict(zip(fields, row, strict=True))
        if not _is_int(record["cik"]) or record["cik"] <= 0:
            raise ValueError("directory cik must be a positive integer")
        for name in ("name", "ticker"):
            if not isinstance(record[name], str) or not record[name].strip():
                raise ValueError(f"directory {name} must be a non-empty string")
        if record["exchange"] is not None and not isinstance(
            record["exchange"], str
        ):
            raise ValueError("directory exchange must be a string or null")
        rows.append(record)
    return rows


def _validate_facts(obj):
    facts = obj.get("facts")
    if not isinstance(facts, dict) or not facts:
        raise ValueError("missing facts")
    for taxonomy, tags in facts.items():
        if not isinstance(taxonomy, str) or not isinstance(tags, dict):
            raise ValueError("facts structure changed")
        for tag, concept in tags.items():
            if not isinstance(tag, str) or not isinstance(concept, dict):
                raise ValueError("facts structure changed")
            units = concept.get("units")
            if not isinstance(units, dict):
                raise ValueError("facts units missing")
            for unit, values in units.items():
                if not isinstance(unit, str) or not isinstance(values, list):
                    raise ValueError("facts structure changed")
                for value in values:
                    if not isinstance(value, dict):
                        raise ValueError("fact row must be an object")
                    val = value.get("val")
                    if val is not None and (
                        isinstance(val, bool)
                        or not isinstance(val, (int, float))
                        or not math.isfinite(val)
                    ):
                        raise ValueError("fact value must be a finite number")
                    accn = value.get("accn")
                    if accn is not None and (
                        not isinstance(accn, str)
                        or not ACCESSION_RE.fullmatch(accn)
                    ):
                        raise ValueError("fact accession is invalid")
                    for field in ("start", "end", "filed"):
                        stamp = value.get(field)
                        if stamp is not None:
                            if not isinstance(stamp, str):
                                raise ValueError(f"fact {field} must be a date")
                            try:
                                date.fromisoformat(stamp)
                            except ValueError as exc:
                                raise ValueError(
                                    f"fact {field} must be a date"
                                ) from exc
                    if (
                        value.get("start") is not None
                        and value.get("end") is not None
                        and value["start"] > value["end"]
                    ):
                        raise ValueError("fact period start after end")
                    form = value.get("form")
                    if form is not None and (
                        not isinstance(form, str) or not form.strip()
                    ):
                        raise ValueError("fact form must be a non-empty string")


def _validate_filing_table(table, *, allow_empty=False):
    """Validate one columnar filing table (recent or an archive page)."""
    if not isinstance(table, dict) or not table:
        raise ValueError("invalid filing table")
    lengths = set()
    for column, values in table.items():
        if not isinstance(column, str) or not isinstance(values, list):
            raise ValueError("invalid filing table")
        lengths.add(len(values))
    if len(lengths) != 1 or (lengths == {0} and not allow_empty):
        raise ValueError("invalid filing table")
    accessions = table.get("accessionNumber")
    forms = table.get("form")
    if not isinstance(accessions, list) or not isinstance(forms, list):
        raise ValueError("invalid filing table")
    for accession in accessions:
        if not isinstance(accession, str) or not ACCESSION_RE.fullmatch(accession):
            raise ValueError("invalid accession number")
    for form in forms:
        if not isinstance(form, str) or not form.strip():
            raise ValueError("invalid filing form")
    return table


def submission_archive_refs(obj, cik=None):
    """Validated filings.files archive names, in document order.

    Each reference must name an archived page for this document's own
    CIK. Anything else (foreign CIK, path traversal, duplicate page,
    implausible count) is rejected so collection never follows an
    untrusted pointer blindly.
    """
    filings = obj.get("filings") if isinstance(obj, dict) else None
    if not isinstance(filings, dict):
        raise ValueError("invalid filing table")
    files = filings.get("files", [])
    if files is None:
        files = []
    if not isinstance(files, list) or len(files) > MAX_ARCHIVE_PAGES:
        raise ValueError("invalid filings.files archive list")
    cik = str(_cik(cik if cik is not None else obj.get("cik"))).zfill(10)
    names = []
    seen = set()
    for entry in files:
        if not isinstance(entry, dict):
            raise ValueError("invalid filings.files entry")
        name = entry.get("name")
        match = ARCHIVE_NAME_RE.fullmatch(name) if isinstance(name, str) else None
        if match is None or match.group(1) != cik:
            raise ValueError("filings.files entry is not an archive for this CIK")
        if name in seen:
            raise ValueError("duplicate filings.files archive")
        seen.add(name)
        count = entry.get("filingCount")
        if count is not None and (not _is_int(count) or count < 0):
            raise ValueError("invalid filings.files filingCount")
        for field in ("filingFrom", "filingTo"):
            stamp = entry.get(field)
            if stamp is not None:
                if not isinstance(stamp, str):
                    raise ValueError(f"invalid filings.files {field}")
                try:
                    date.fromisoformat(stamp)
                except ValueError as exc:
                    raise ValueError(f"invalid filings.files {field}") from exc
        if (
            entry.get("filingFrom") is not None
            and entry.get("filingTo") is not None
            and entry["filingFrom"] > entry["filingTo"]
        ):
            raise ValueError("filings.files range is inverted")
        names.append(name)
    return names


def archive_identity(cik, name):
    """Snapshot identity for one archived submissions page."""
    match = ARCHIVE_NAME_RE.fullmatch(name) if isinstance(name, str) else None
    if match is None or match.group(1) != str(_cik(cik)).zfill(10):
        raise ValueError("archive name is not for this CIK")
    return f"{str(_cik(cik)).zfill(10)}:{name}"


def merge_filing_tables(tables):
    """Merge columnar filing tables, deduplicated by accession number.

    Tables are taken in priority order (recent first, then archive
    pages in reference order); row order within each table is
    preserved, so filing/acceptance times keep their source ordering.
    A duplicate accession never creates a second row: fields that are
    empty in the higher-priority row are filled from the duplicate,
    but a non-empty value is never overwritten by a later page. An
    amendment (form ending /A) is a distinct accession and is kept
    alongside the original filing; merging never replaces a full
    filing with a partial amendment.
    """
    columns = []
    for table in tables:
        _validate_filing_table(table, allow_empty=True)
        for column in table:
            if column not in columns:
                columns.append(column)
    if "accessionNumber" not in columns:
        raise ValueError("invalid filing table")
    merged = {column: [] for column in columns}
    index = {}
    for table in tables:
        rows = len(table["accessionNumber"])
        for i in range(rows):
            accession = table["accessionNumber"][i]
            existing = index.get(accession)
            if existing is None:
                if len(index) >= MAX_MERGED_FILINGS:
                    raise ValueError("merged filing history exceeds row cap")
                index[accession] = len(merged["accessionNumber"])
                for column in columns:
                    values = table.get(column)
                    merged[column].append(values[i] if values is not None else None)
            else:
                for column in columns:
                    values = table.get(column)
                    if values is None:
                        continue
                    if merged[column][existing] in (None, "") and values[i] not in (
                        None,
                        "",
                    ):
                        merged[column][existing] = values[i]
    return merged


def _validate_submissions(obj):
    filings = obj.get("filings")
    if not isinstance(filings, dict):
        raise ValueError("invalid filing table")
    _validate_filing_table(filings.get("recent"))
    submission_archive_refs(obj)


def parse(kind, key, raw):
    return parse_with_quarantine(kind, key, raw)[0]


def parse_with_quarantine(kind, key, raw):
    """(data, quarantine) -- quarantine [(locator, reason), ...].

    Funds records that are individually bad are quarantined and
    the rest is returned (flagged by the caller); every other
    dataset keeps whole-payload fail-closed validation with an
    empty quarantine. An empty result is never a success: if
    quarantine emptied the dataset the error states the reasons.
    """
    if isinstance(raw, (bytearray, memoryview)):
        raw = bytes(raw)
    if not isinstance(raw, bytes):
        raise ValueError("raw payload must be bytes")
    if len(raw) > MAX_RAW_BYTES:
        raise ValueError("raw payload exceeds 64 MiB cap")
    if kind in JSON_KINDS:
        _check_json_depth(raw)
    if kind not in {
        "treasury",
        "directory",
        "facts",
        "submissions",
        "submissions-archive",
    }:
        from us_equity_data_api.collectors.sources import (
            parse_extra_quarantine,
            quarantine_reject_fields,
        )

        data, quarantine = parse_extra_quarantine(kind, key, raw)
        if not data:
            if quarantine:
                fields = quarantine_reject_fields(kind, quarantine)
                raise ValueError(
                    f"empty dataset: all {len(quarantine)} records "
                    f"quarantined; reject_reasons="
                    f"{fields['reject_reasons']} "
                    f"reject_reason_counts="
                    f"{fields['reject_reason_counts']} "
                    f"reject_records="
                    f"{json.dumps(fields['reject_records'])}"
                )
            raise ValueError("empty dataset")
        return data, quarantine
    if kind == "treasury":
        return _parse_treasury(key, raw), []
    obj = _loads(raw)
    if kind == "directory":
        return _parse_directory(obj), []
    if not isinstance(obj, dict):
        raise ValueError("issuer document must be an object")
    if kind == "submissions-archive":
        # Identity is "<cik10>:<archive name>"; the page itself is a
        # bare columnar filing table with no embedded CIK, so identity
        # binding is the name check plus the source-host allowlist.
        cik, sep, name = str(key).partition(":")
        if not sep or archive_identity(cik, name) != str(key):
            raise ValueError("invalid submissions-archive identity")
        return _validate_filing_table(obj, allow_empty=True), []
    if _cik(obj.get("cik")) != _cik(key):
        raise ValueError("issuer mismatch")
    if kind == "facts":
        _validate_facts(obj)
    else:
        _validate_submissions(obj)
    return obj, []


def _parse_stamp(value, field):
    """Validate/normalize an ISO timestamp; None stays None (unknown)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        stamp = value
    elif isinstance(value, str):
        try:
            stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"{field} must be an ISO timestamp") from exc
    else:
        raise ValueError(f"{field} must be an ISO timestamp or None")
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=UTC)
    return stamp.astimezone(UTC)


def _observation_time(kind, data):
    """Feed observation time embedded in the data, when it carries one."""
    if kind != "listings" or not isinstance(data, list) or not data:
        return None
    created = data[0].get("source_created") if isinstance(data[0], dict) else None
    if not isinstance(created, str):
        return None
    text = created.strip()
    for fmt in ("%m%d%Y%H:%M", "%m%d%Y %H:%M", "%m/%d/%Y %H:%M", "%m/%d/%Y"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    try:
        return _parse_stamp(text, "source_created")
    except ValueError:
        return None


def save(kind, key, url, raw, retrieved_at=None, source_revision=None):
    """Validate, parse and store one snapshot.

    retrieved_at is when the bytes were actually obtained (ISO string),
    or None when unknown (e.g. a local file). fetched/stored_at is when
    this process stored them. Replacing a snapshot with older data is
    rejected unless ALLOW_ROLLBACK=yes.
    """
    validate_source_url(kind, url)
    if isinstance(raw, (bytearray, memoryview)):
        raw = bytes(raw)
    if not isinstance(raw, bytes) or not raw:
        raise ValueError("raw payload must be non-empty bytes")
    if len(raw) > MAX_RAW_BYTES:
        raise ValueError("raw payload exceeds 64 MiB cap")
    retrieved = _parse_stamp(retrieved_at, "retrieved_at")
    if source_revision is not None and (
        not isinstance(source_revision, str)
        or len(source_revision) > 512
        or any(ord(c) < 0x20 for c in source_revision)
    ):
        raise ValueError("invalid source_revision")
    data, quarantine = parse_with_quarantine(kind, key, raw)
    now = datetime.now(UTC)
    if retrieved is not None and (retrieved - now).total_seconds() > 300:
        raise ValueError("retrieved_at is in the future")
    stamp = now.isoformat()
    digest = hashlib.sha256(raw).hexdigest()
    body = json.dumps(data, allow_nan=False)
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            existing = db.execute(
                "SELECT fetched,sha256,body,retrieved_at FROM snapshots "
                "WHERE dataset=? AND identity=?",
                (kind, key),
            ).fetchone()
            if existing and existing[1] != digest and os.getenv("ALLOW_ROLLBACK") != "yes":
                effective = retrieved or now
                fetched = _parse_stamp(existing[0], "fetched")
                if fetched is not None and effective < fetched:
                    raise ValueError(
                        "rollback rejected: new data older than stored snapshot "
                        "(set ALLOW_ROLLBACK=yes to force)"
                    )
                prior_retrieved = _parse_stamp(existing[3], "retrieved_at")
                if (
                    retrieved is not None
                    and prior_retrieved is not None
                    and retrieved < prior_retrieved
                ):
                    raise ValueError(
                        "rollback rejected: retrieved_at older than stored "
                        "(set ALLOW_ROLLBACK=yes to force)"
                    )
                new_obs = _observation_time(kind, data)
                if new_obs is not None:
                    try:
                        old_obs = _observation_time(kind, json.loads(existing[2]))
                    except (ValueError, TypeError):
                        old_obs = None
                    if old_obs is not None and new_obs < old_obs:
                        raise ValueError(
                            "rollback rejected: feed observation older than stored "
                            "(set ALLOW_ROLLBACK=yes to force)"
                        )
            db.execute(
                "INSERT OR IGNORE INTO archive(dataset,identity,sha256,source,fetched,raw) "
                "VALUES(?,?,?,?,?,?)",
                (kind, key, digest, url, stamp, raw),
            )
            db.execute(
                "INSERT OR REPLACE INTO jobs(dataset,identity,attempted,status) "
                "VALUES(?,?,?,?)",
                (kind, key, stamp, "ok"),
            )
            db.execute(
                "INSERT OR REPLACE INTO snapshots"
                "(dataset,identity,source,fetched,sha256,body,normalizer,"
                "retrieved_at,source_revision) VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    kind,
                    key,
                    url,
                    stamp,
                    digest,
                    body,
                    NORMALIZER,
                    retrieved.isoformat() if retrieved else None,
                    source_revision,
                ),
            )
            # Quarantine evidence replaces the prior snapshot's:
            # the served rest is flagged incomplete with these
            # reasons (rejects table, provider='sec').
            db.execute(
                "DELETE FROM rejects WHERE provider='sec' "
                "AND kind=? AND partition=?",
                (kind, key),
            )
            db.executemany(
                "INSERT INTO rejects(provider,kind,partition,day,reason) "
                "VALUES('sec',?,?,?,?)",
                (
                    (kind, key, f"row:{locator}", reason)
                    for locator, reason in quarantine
                ),
            )
            db.commit()
        except BaseException:
            db.rollback()
            raise
    if quarantine:
        from us_equity_data_api.collectors.sources import (
            quarantine_reject_fields,
        )

        fields = quarantine_reject_fields(kind, quarantine)
        print(
            "QUARANTINE", kind, key, len(quarantine),
            fields["reject_reason_counts"],
            "serving", len(data) if isinstance(data, list) else "?",
            "records flagged incomplete",
            flush=True,
        )
        # Exact reject records at the source (JSON dict line, so
        # the collector-CLI boundary passes it through unchanged).
        print(json.dumps({
            "dataset": kind, "identity": key,
            "rejected": len(quarantine), **fields,
        }), flush=True)
    return data


def _download_max_filesize(parts):
    """Curl --max-filesize cap for a parsed download URL.

    BULK_SUBMISSIONS_MAX_BYTES only for the exact bulk
    submissions archive: https, host exactly www.sec.gov, path
    exactly the bulkdata submissions.zip path, no query,
    fragment, credentials or non-default port. Every other URL
    keeps the 64 MiB MAX_RAW_BYTES cap.
    """
    if (
        parts.scheme == "https"
        and (parts.hostname or "").lower() == "www.sec.gov"
        and parts.path
        == "/Archives/edgar/daily-index/bulkdata/submissions.zip"
        and not parts.query
        and not parts.fragment
        and not parts.username
        and not parts.password
        and parts.port in (None, 443)
    ):
        return BULK_SUBMISSIONS_MAX_BYTES
    return MAX_RAW_BYTES


def download(url):
    """Download from a fixed upstream host over https.

    Proxy environment variables are honoured on purpose (corporate
    proxy users); the target host allowlist still applies, and TLS is
    verified end to end, so a proxy cannot silently substitute origin.
    The size cap is 64 MiB except for the exact SEC bulk
    submissions archive URL (see _download_max_filesize).
    """
    if not isinstance(url, str) or url.startswith("-"):
        raise ValueError("invalid download URL")
    parts = urlsplit(url)
    host = (parts.hostname or "").lower()
    if (
        parts.scheme != "https"
        or not _host_allowed(host, DOWNLOAD_HOSTS)
        or parts.username
        or parts.password
        or parts.fragment
        or parts.port not in (None, 443)
    ):
        raise ValueError("download URL host not in the fixed upstream allowlist")
    agent = os.environ.get("DATA_USER_AGENT", "")
    if (
        "@" not in agent
        or agent.startswith("-")
        or len(agent) > 512
        or any(ord(c) < 0x20 or ord(c) == 0x7F for c in agent)
    ):
        raise ValueError(
            "Set DATA_USER_AGENT to your project name and real contact email"
        )
    time.sleep(0.6)
    result = subprocess.run(
        [
            "curl",
            "-q",
            "-fsS",
            "--proto",
            "=https",
            "--max-time",
            "90",
            "--max-filesize",
            str(_download_max_filesize(parts)),
            "--retry",
            "2",
            "--retry-delay",
            "5",
            "--user-agent",
            agent,
            "--",
            url,
        ],
        capture_output=True,
    )
    if result.returncode != 0:
        # A source answering HTTP 403/404/429/5xx (e.g. Nasdaq
        # notices refusing the request) is source-unavailable
        # with a stated reason -- never an empty success and
        # never a bare traceback type.
        raise source_unavailable_from_curl(
            result.stderr, host, result.returncode
        )
    return result.stdout


def fetch(kind, key, url):
    try:
        raw = download(url)
        # Retrieval time is when the download completed, not save time.
        data = save(kind, key, url, raw, retrieved_at=datetime.now(UTC).isoformat())
    except Exception as exc:
        # Source-unavailable (and any error carrying a stated
        # reason) records that reason, not just the exception
        # type, so status/dataset surfaces can state why instead
        # of a silent empty/failed. Only a sanitized machine code
        # is persisted -- never upstream text or a credential.
        reason = getattr(exc, "reason", None)
        if source_unavailable_record(kind, key, reason):
            record_source_unavailable(kind, key, reason)
        elif isinstance(reason, str) and re.fullmatch(
            r"[a-z][a-z0-9_]{0,127}", reason
        ):
            record_job_status(kind, key, reason)
        else:
            record_job_status(kind, key, type(exc).__name__)
        raise
    print(kind, key, len(raw), "bytes")
    return data


def issuer_sources(cik):
    return {
        "submissions": SEC + f"submissions/CIK{cik}.json",
        "facts": SEC + f"api/xbrl/companyfacts/CIK{cik}.json",
    }


def fetch_submissions(cik, fetch_fn=None):
    """Fetch submissions plus every filings.files archive page.

    The main document and each archive page are stored verbatim as
    separate snapshots (provenance replay stays exact); merging is a
    read-time view. Returns (document, merged_table, missing_names).
    A page that fails to download is reported in missing_names rather
    than discarding the history that did arrive; callers must surface
    the incompleteness instead of presenting a truncated history as
    complete. All downloads go through fetch()/download(), so the
    fixed-host allowlist, contact identification and pacing apply.
    """
    fetch_fn = fetch_fn or fetch
    cik = str(_cik(cik)).zfill(10)
    document = fetch_fn("submissions", cik, issuer_sources(cik)["submissions"])
    tables = [document["filings"]["recent"]]
    missing = []
    for name in submission_archive_refs(document, cik=cik):
        try:
            tables.append(
                fetch_fn(
                    "submissions-archive",
                    archive_identity(cik, name),
                    SEC + "submissions/" + name,
                )
            )
        except Exception:  # one missing page must not lose the rest
            missing.append(name)
    return document, merge_filing_tables(tables), missing


def main():
    load_env()  # .env on start; real env wins
    p = argparse.ArgumentParser()
    p.add_argument("symbols", nargs="*")
    p.add_argument("--year", type=int, action="append", default=[])
    p.add_argument("--directory", action="store_true")
    args = p.parse_args()
    failures = []
    if args.directory or args.symbols:
        directory = fetch("directory", "US", DIRECTORY)
        done = set()
        for ticker in args.symbols:
            matches = {
                str(row["cik"]).zfill(10)
                for row in directory
                if row["ticker"] == ticker.upper()
            }
            if len(matches) != 1:
                failures.append((ticker, "unknown or ambiguous ticker"))
                continue
            cik = matches.pop()
            if cik in done:
                continue
            done.add(cik)
            for kind, url in issuer_sources(cik).items():
                try:
                    if kind == "submissions":
                        _, _, missing = fetch_submissions(cik)
                        for name in missing:
                            failures.append((ticker, "submissions-archive", name))
                    else:
                        fetch(kind, cik, url)
                except (ValueError, KeyError, subprocess.CalledProcessError) as exc:
                    failures.append((ticker, kind, type(exc).__name__))
    for year in args.year:
        fetch("treasury", str(year), YIELDS + str(year))
    if failures:
        raise SystemExit(str(failures))
    if not (args.symbols or args.directory or args.year):
        p.print_help()


if __name__ == "__main__":
    main()
