"""Accuracy cross-check: stored sample vs an independent reference.

Compares rows already stored in the local SQLite database (opened
read-only; this tool never writes to it and never creates it) against
an independent reference supplied by the operator as a local CSV or
JSON file, field by field, with configurable tolerances. The output
is an error report (JSON and/or Markdown) with the sample size, the
mismatch list, per-field max/mean absolute error, and a PASS/FAIL
verdict.

Reference file schema (one row per sampled record; extra columns are
ignored and listed in the report as warnings):

  --kind prices (default)
      symbol,date,open,high,low,close,volume[,provider][,basis]
      symbol  ticker, e.g. AAPL          date  YYYY-MM-DD
      open/high/low/close/volume  decimal numbers (empty = skip field)
      provider  optional; when present only that provider's stored
                row is compared, otherwise every stored provider row
                for the symbol/date is compared.
      basis   optional adjustment-basis label; compared as a string
              when present. The reference MUST use the same basis
              (raw/split-adjusted/dividend-adjusted) as the stored
              rows, or price differences are expected, not errors.

  --kind actions
      symbol,date,type,amount,numerator,denominator[,provider]
      type is "dividend" (amount) or "split" (numerator/denominator).

  --kind directory
      ticker,cik,name,exchange
      cik is compared numerically; name/exchange as exact strings
      (empty exchange matches a stored null).

JSON form: a list of row objects, or {"rows": [row, ...]} with the
same field names. Generate a starting file with --write-template.

Live mode (--live-sec, --kind directory only) fetches the official
SEC company directory (https://www.sec.gov/files/
company_tickers_exchange.json) as the reference instead of a file.
SEC fair-access rules require the request to identify a real contact:
DATA_USER_AGENT must be set to "<project name> <real contact email>".
Without it -- or with a placeholder/example address -- live mode
refuses to make any request and reports BLOCKED with the exact
unblock step. No credentials are needed or used.

Exit codes: 0 = PASS, 1 = FAIL (mismatches found),
2 = input/usage error, 3 = BLOCKED (live mode without a real
DATA_USER_AGENT contact).
"""

import argparse
import csv
import io
import json
import os
import re
import sqlite3
import sys
import urllib.request
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import quote

SEC_DIRECTORY_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
LIVE_MAX_BYTES = 64 * 1024 * 1024

# kind -> (key fields, numeric fields, string fields)
SCHEMAS = {
    "prices": (
        ("symbol", "date"),
        ("open", "high", "low", "close", "volume"),
        ("basis",),
    ),
    "actions": (
        ("symbol", "date", "type"),
        ("amount", "numerator", "denominator"),
        (),
    ),
    "directory": (("ticker",), ("cik",), ("name", "exchange")),
}

PLACEHOLDER_DOMAINS = {
    "example.com",
    "example.org",
    "example.net",
    "example.invalid",
    "localhost",
    "invalid",
    "test",
}
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@([A-Za-z0-9.-]+\.[A-Za-z]{2,})")


class AccuracyError(Exception):
    """Input/usage error; exit code 2."""


class BlockedError(Exception):
    """Live mode cannot run yet; exit code 3. Message is the unblock."""


# --------------------------------------------------------------------------
# Reference loading
# --------------------------------------------------------------------------


def _norm_key_value(field, value):
    text = "" if value is None else str(value).strip()
    if field in ("symbol", "ticker", "type"):
        text = text.upper() if field != "type" else text.lower()
    return text


def load_reference(path, kind):
    """Load and validate a CSV/JSON reference file. Returns (rows, warnings).

    Rows are dicts with normalized key fields. Duplicate keys (after
    normalization, including provider when present) are an error:
    an ambiguous reference cannot produce a trustworthy verdict.
    """
    key_fields, numeric_fields, string_fields = SCHEMAS[kind]
    known = set(key_fields) | set(numeric_fields) | set(string_fields) | {"provider"}
    path = Path(path)
    if not path.is_file():
        raise AccuracyError(f"reference file not found: {path}")
    suffix = path.suffix.lower()
    raw_rows = None
    if suffix == ".json":
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise AccuracyError(f"cannot parse reference JSON: {exc}") from exc
        if isinstance(doc, dict):
            raw_rows = doc.get("rows")
        elif isinstance(doc, list):
            raw_rows = doc
        if not isinstance(raw_rows, list):
            raise AccuracyError(
                'reference JSON must be a list of rows or {"rows": [...]}'
            )
    elif suffix == ".csv":
        try:
            with path.open(encoding="utf-8-sig", newline="") as handle:
                text = handle.read()
        except OSError as exc:
            raise AccuracyError(f"cannot read reference file: {exc}") from exc
        reader = csv.DictReader(io.StringIO(text))
        if not reader.fieldnames:
            raise AccuracyError("reference CSV has no header row")
        raw_rows = list(reader)
    else:
        raise AccuracyError("reference file must end in .csv or .json")

    warnings = []
    rows = []
    seen = set()
    for index, raw in enumerate(raw_rows, start=1):
        if not isinstance(raw, dict):
            raise AccuracyError(f"reference row {index} is not an object")
        row = {}
        for name, value in raw.items():
            field = str(name).strip()
            if field not in known:
                if field and field not in warnings:
                    warnings.append(f"ignored unknown reference column: {field}")
                continue
            row[field] = value
        for field in key_fields:
            value = _norm_key_value(field, row.get(field))
            if not value:
                raise AccuracyError(
                    f"reference row {index} is missing key field {field!r}"
                )
            row[field] = value
        if row.get("provider") is not None:
            row["provider"] = str(row["provider"]).strip().lower() or None
        identity = tuple(row[f] for f in key_fields) + (row.get("provider"),)
        if identity in seen:
            raise AccuracyError(f"duplicate reference key at row {index}: {identity}")
        seen.add(identity)
        rows.append(row)
    if not rows:
        raise AccuracyError("reference contains no rows; nothing to compare")
    return rows, warnings


def template_text(kind, fmt):
    """Reference-file template (schema only; no sample data invented)."""
    key_fields, numeric_fields, string_fields = SCHEMAS[kind]
    fields = list(key_fields) + list(numeric_fields) + list(string_fields)
    if kind in ("prices", "actions"):
        fields.append("provider")
    if fmt == "csv":
        return ",".join(fields) + "\n"
    return (
        json.dumps(
            {
                "schema": {
                    "kind": kind,
                    "key_fields": list(key_fields),
                    "numeric_fields": list(numeric_fields),
                    "string_fields": list(string_fields),
                    "note": (
                        "Replace rows with values from an independent "
                        "source. Empty numeric/string values skip that "
                        "field. For prices the reference adjustment "
                        "basis must match the stored basis."
                    ),
                },
                "rows": [],
            },
            indent=2,
        )
        + "\n"
    )


# --------------------------------------------------------------------------
# Stored sample (read-only)
# --------------------------------------------------------------------------


def open_readonly(db_path):
    path = Path(db_path)
    if not path.is_file():
        raise AccuracyError(
            f"database not found: {path} (this tool never creates it; "
            "collect data first or pass --db)"
        )
    uri = "file:" + quote(str(path.resolve())) + "?mode=ro"
    try:
        db = sqlite3.connect(uri, uri=True, timeout=10)
        db.execute("PRAGMA query_only=ON")
    except sqlite3.Error as exc:
        raise AccuracyError(f"cannot open database read-only: {exc}") from exc
    return db


def _tables(db):
    return {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def stored_rows(db, kind, provider=None, symbols=(), start=None, end=None):
    """Stored rows for one kind as dicts keyed like reference rows.

    Returns a list; each row carries "provider" (market kinds) so the
    matcher can honour a reference provider column. Missing tables
    are an input error, not an empty sample.
    """
    tables = _tables(db)
    if kind == "directory":
        if "snapshots" not in tables:
            raise AccuracyError("database has no snapshots table; collect data first")
        found = db.execute(
            "SELECT body FROM snapshots WHERE dataset='directory' AND identity='US'"
        ).fetchone()
        if not found:
            raise AccuracyError("no stored directory snapshot (dataset=directory, identity=US)")
        try:
            rows = json.loads(found[0])
        except (TypeError, ValueError) as exc:
            raise AccuracyError(f"stored directory body is not valid JSON: {exc}") from exc
        if not isinstance(rows, list):
            raise AccuracyError("stored directory body is not a row list")
        out = []
        wanted = {s.upper() for s in symbols}
        for row in rows:
            if not isinstance(row, dict) or not row.get("ticker"):
                continue
            ticker = str(row["ticker"]).strip().upper()
            if wanted and ticker not in wanted:
                continue
            out.append(
                {
                    "ticker": ticker,
                    "cik": row.get("cik"),
                    "name": row.get("name"),
                    "exchange": row.get("exchange"),
                }
            )
        return out

    if "observations" not in tables:
        raise AccuracyError("database has no observations table; collect data first")
    kinds = ("prices",) if kind == "prices" else ("actions", "splits", "dividends")
    sql = (
        "SELECT provider, symbol, day, payload FROM observations "
        f"WHERE kind IN ({','.join('?' * len(kinds))})"
    )
    params = list(kinds)
    if provider:
        sql += " AND provider=?"
        params.append(provider)
    if symbols:
        sql += f" AND upper(symbol) IN ({','.join('?' * len(symbols))})"
        params.extend(s.upper() for s in symbols)
    if start:
        sql += " AND day>=?"
        params.append(start)
    if end:
        sql += " AND day<=?"
        params.append(end)
    sql += " ORDER BY provider, symbol, day, payload"
    out = []
    for prov, symbol, day, payload in db.execute(sql, params):
        try:
            record = json.loads(payload)
        except (TypeError, ValueError):
            continue  # unparsable stored payload: not a comparable row
        if not isinstance(record, dict):
            continue
        row = {
            "provider": prov,
            "symbol": str(record.get("symbol") or symbol).strip().upper(),
            "date": str(record.get("date") or day),
        }
        if kind == "prices":
            for field in ("open", "high", "low", "close", "volume", "basis"):
                row[field] = record.get(field)
        else:
            row["type"] = str(record.get("type") or "").strip().lower()
            for field in ("amount", "numerator", "denominator"):
                row[field] = record.get(field)
        out.append(row)
    return out


# --------------------------------------------------------------------------
# Live SEC reference (directory only, no credentials)
# --------------------------------------------------------------------------


def validate_user_agent(agent):
    """Return the agent if it carries a real contact email, else raise.

    SEC fair access requires identifying a real contact. Placeholder
    or example addresses are refused exactly like a missing value:
    sending them would misidentify the requester to the SEC.
    """
    unblock = (
        "BLOCKED: live SEC check needs a real contact identity. "
        'Set DATA_USER_AGENT="<project name> <your real contact email>" '
        "(for example in your shell or compose environment), then re-run "
        "with --live-sec. No request was made. The offline reference-file "
        "mode (--reference FILE) works without it."
    )
    if not agent or not str(agent).strip():
        raise BlockedError(unblock)
    agent = str(agent).strip()
    match = EMAIL_RE.search(agent)
    if (
        not match
        or agent.startswith("-")
        or len(agent) > 512
        or any(ord(c) < 0x20 or ord(c) == 0x7F for c in agent)
    ):
        raise BlockedError(unblock)
    domain = match.group(1).lower()
    if domain in PLACEHOLDER_DOMAINS or domain.endswith(".example.com") or domain.endswith(".invalid") or domain.endswith(".test"):
        raise BlockedError(unblock)
    return agent


def fetch_live_directory(agent, opener=None):
    """Fetch the official SEC directory as reference rows.

    The URL is fixed; only the validated contact identity varies.
    ``opener`` is injectable for tests (defaults to urllib).
    """
    request = urllib.request.Request(
        SEC_DIRECTORY_URL,
        headers={"User-Agent": agent, "Accept": "application/json"},
    )
    open_fn = opener or urllib.request.urlopen
    try:
        with open_fn(request, timeout=30) as response:
            raw = response.read(LIVE_MAX_BYTES + 1)
    except Exception as exc:  # noqa: BLE001 - report, never traceback-only
        raise AccuracyError(f"live SEC directory fetch failed: {exc}") from exc
    if len(raw) > LIVE_MAX_BYTES:
        raise AccuracyError("live SEC directory response exceeds size cap")
    try:
        doc = json.loads(raw)
        fields, data = doc["fields"], doc["data"]
        rows = [dict(zip(fields, row, strict=True)) for row in data]
    except (ValueError, KeyError, TypeError) as exc:
        raise AccuracyError(f"live SEC directory format unexpected: {exc}") from exc
    out = []
    for row in rows:
        if not row.get("ticker"):
            continue
        out.append(
            {
                "ticker": str(row["ticker"]).strip().upper(),
                "cik": row.get("cik"),
                "name": row.get("name"),
                "exchange": row.get("exchange"),
            }
        )
    if not out:
        raise AccuracyError("live SEC directory contained no rows")
    return out


# --------------------------------------------------------------------------
# Comparison
# --------------------------------------------------------------------------


def _decimal(value):
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        number = Decimal(text)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def parse_tolerances(specs, default_abs, default_rel):
    """--tolerance FIELD=ABS[:REL] entries over the global defaults."""
    tolerances = {}
    for spec in specs or ():
        field, sep, rest = spec.partition("=")
        if not sep or not field.strip():
            raise AccuracyError(f"invalid --tolerance {spec!r}; use FIELD=ABS[:REL]")
        abs_text, _, rel_text = rest.partition(":")
        try:
            abs_tol = Decimal(abs_text)
            rel_tol = Decimal(rel_text) if rel_text else default_rel
        except InvalidOperation as exc:
            raise AccuracyError(f"invalid --tolerance {spec!r}") from exc
        if abs_tol < 0 or rel_tol < 0 or not abs_tol.is_finite() or not rel_tol.is_finite():
            raise AccuracyError(f"tolerances must be finite and >= 0: {spec!r}")
        tolerances[field.strip()] = (abs_tol, rel_tol)
    return tolerances


def compare(reference, stored, kind, tolerances, default_abs, default_rel,
            check_extra=False, max_mismatches=100):
    """Field-by-field diff. Returns the report dict (without metadata)."""
    key_fields, numeric_fields, string_fields = SCHEMAS[kind]
    by_key = {}
    for row in stored:
        key = tuple(_norm_key_value(f, row.get(f)) for f in key_fields)
        by_key.setdefault(key, []).append(row)

    field_stats = {
        field: {"compared": 0, "mismatches": 0, "abs_errors": []}
        for field in numeric_fields + string_fields
    }
    mismatches = []
    matched_stored = 0
    missing_rows = 0
    referenced_keys = set()

    def record_mismatch(key, provider, field, ref_value, stored_value, reason,
                        abs_error=None, rel_error=None):
        if len(mismatches) < max_mismatches:
            mismatches.append(
                {
                    "key": dict(zip(key_fields, key)),
                    "provider": provider,
                    "field": field,
                    "reference": None if ref_value is None else str(ref_value),
                    "stored": None if stored_value is None else str(stored_value),
                    "abs_error": None if abs_error is None else str(abs_error),
                    "rel_error": None if rel_error is None else str(rel_error),
                    "reason": reason,
                }
            )

    total_mismatches = 0
    for ref in reference:
        key = tuple(ref[f] for f in key_fields)
        referenced_keys.add(key)
        candidates = by_key.get(key, [])
        if ref.get("provider"):
            candidates = [r for r in candidates if r.get("provider") == ref["provider"]]
        if not candidates:
            missing_rows += 1
            total_mismatches += 1
            record_mismatch(key, ref.get("provider"), None, None, None,
                            "missing_in_stored")
            continue
        for row in candidates:
            matched_stored += 1
            for field in numeric_fields:
                ref_raw = ref.get(field)
                if ref_raw is None or str(ref_raw).strip() == "":
                    continue  # reference does not assert this field
                stats = field_stats[field]
                stats["compared"] += 1
                ref_num = _decimal(ref_raw)
                stored_num = _decimal(row.get(field))
                if ref_num is None:
                    total_mismatches += 1
                    stats["mismatches"] += 1
                    record_mismatch(key, row.get("provider"), field, ref_raw,
                                    row.get(field), "reference_not_numeric")
                    continue
                if stored_num is None:
                    total_mismatches += 1
                    stats["mismatches"] += 1
                    record_mismatch(key, row.get("provider"), field, ref_raw,
                                    row.get(field), "stored_missing_or_not_numeric")
                    continue
                abs_error = abs(stored_num - ref_num)
                rel_error = (abs_error / abs(ref_num)) if ref_num != 0 else None
                stats["abs_errors"].append(abs_error)
                abs_tol, rel_tol = tolerances.get(field, (default_abs, default_rel))
                allowed = abs_tol + (rel_tol * abs(ref_num))
                if abs_error > allowed:
                    total_mismatches += 1
                    stats["mismatches"] += 1
                    record_mismatch(key, row.get("provider"), field, ref_raw,
                                    row.get(field), "outside_tolerance",
                                    abs_error, rel_error)
            for field in string_fields:
                ref_raw = ref.get(field)
                if ref_raw is None:
                    continue
                ref_text = str(ref_raw).strip()
                if field == "basis" and not ref_text:
                    continue
                stats = field_stats[field]
                stats["compared"] += 1
                stored_text = "" if row.get(field) is None else str(row[field]).strip()
                if stored_text != ref_text:
                    total_mismatches += 1
                    stats["mismatches"] += 1
                    record_mismatch(key, row.get("provider"), field, ref_raw,
                                    row.get(field), "string_mismatch")

    extra_rows = 0
    if check_extra:
        for key, rows in by_key.items():
            if key not in referenced_keys:
                extra_rows += len(rows)
                for row in rows:
                    total_mismatches += 1
                    record_mismatch(key, row.get("provider"), None, None, None,
                                    "extra_in_stored")

    fields_report = {}
    for field, stats in field_stats.items():
        errors = stats["abs_errors"]
        entry = {"compared": stats["compared"], "mismatches": stats["mismatches"]}
        if field in numeric_fields:
            entry["max_abs_error"] = str(max(errors)) if errors else None
            entry["mean_abs_error"] = (
                str(sum(errors) / len(errors)) if errors else None
            )
        fields_report[field] = entry

    return {
        "sample_size": len(reference),
        "stored_rows_considered": len(stored),
        "stored_rows_matched": matched_stored,
        "missing_in_stored": missing_rows,
        "extra_in_stored": extra_rows if check_extra else None,
        "fields_compared": sum(s["compared"] for s in field_stats.values()),
        "mismatch_count": total_mismatches,
        "mismatches_truncated": total_mismatches > len(mismatches),
        "fields": fields_report,
        "mismatches": mismatches,
        "verdict": "PASS" if total_mismatches == 0 else "FAIL",
    }


# --------------------------------------------------------------------------
# Report rendering
# --------------------------------------------------------------------------


def render_markdown(report):
    lines = [
        "# Accuracy cross-check report",
        "",
        f"- Generated: {report['generated_at']}",
        f"- Kind: {report['kind']}",
        f"- Database (read-only): {report['database']}",
        f"- Reference: {report['reference']}",
        f"- Sample size (reference rows): {report['sample_size']}",
        f"- Stored rows considered: {report['stored_rows_considered']}",
        f"- Stored rows matched: {report['stored_rows_matched']}",
        f"- Missing in stored: {report['missing_in_stored']}",
    ]
    if report.get("extra_in_stored") is not None:
        lines.append(f"- Extra in stored: {report['extra_in_stored']}")
    lines += [
        f"- Fields compared: {report['fields_compared']}",
        f"- Mismatches: {report['mismatch_count']}"
        + (" (list truncated)" if report["mismatches_truncated"] else ""),
        f"- Tolerances: abs={report['tolerances']['default_abs']} "
        f"rel={report['tolerances']['default_rel']}"
        + (
            "; per-field "
            + ", ".join(
                f"{f}=abs {v[0]} rel {v[1]}"
                for f, v in sorted(report["tolerances"]["per_field"].items())
            )
            if report["tolerances"]["per_field"]
            else ""
        ),
        f"- Verdict: **{report['verdict']}**",
        "",
        "## Per-field errors",
        "",
        "| field | compared | mismatches | max abs error | mean abs error |",
        "|---|---:|---:|---:|---:|",
    ]
    for field, stats in report["fields"].items():
        lines.append(
            f"| {field} | {stats['compared']} | {stats['mismatches']} | "
            f"{stats.get('max_abs_error') or '-'} | "
            f"{stats.get('mean_abs_error') or '-'} |"
        )
    if report["warnings"]:
        lines += ["", "## Warnings", ""]
        lines += [f"- {warning}" for warning in report["warnings"]]
    lines += ["", "## Mismatches", ""]
    if not report["mismatches"]:
        lines.append("None.")
    else:
        lines += [
            "| key | provider | field | reference | stored | abs error | reason |",
            "|---|---|---|---|---|---|---|",
        ]
        for item in report["mismatches"]:
            key = ", ".join(f"{k}={v}" for k, v in item["key"].items())
            lines.append(
                f"| {key} | {item['provider'] or '-'} | {item['field'] or '-'} | "
                f"{item['reference'] if item['reference'] is not None else '-'} | "
                f"{item['stored'] if item['stored'] is not None else '-'} | "
                f"{item['abs_error'] or '-'} | {item['reason']} |"
            )
    lines += [
        "",
        "A PASS means the sampled stored values match this reference "
        "within the stated tolerances. It does not certify values "
        "outside the sample, other fields, or the reference itself.",
        "",
    ]
    return "\n".join(lines)


# --------------------------------------------------------------------------
# Blocked / template reports (no fabricated numbers)
# --------------------------------------------------------------------------


def blocked_report(blocker, kind="prices", generated_at=None):
    """Report for a check that could not run. Numbers are null, not 0.

    A blocked run compared nothing, so sample_size / fields_compared /
    mismatch_count are None (unknown, not zero) and the verdict is
    BLOCKED -- never PASS, and never a fabricated error statistic.
    """
    return {
        "generated_at": generated_at or datetime.now(UTC).isoformat(),
        "kind": kind,
        "verdict": "BLOCKED",
        "blocker": str(blocker),
        "sample_size": None,
        "stored_rows_considered": None,
        "stored_rows_matched": None,
        "missing_in_stored": None,
        "extra_in_stored": None,
        "fields_compared": None,
        "mismatch_count": None,
        "mismatches_truncated": False,
        "fields": {},
        "mismatches": [],
        "warnings": [
            "No comparison was performed; every numeric field is null. "
            "Do not quote this report as an accuracy result."
        ],
    }


def render_blocked_markdown(report):
    return "\n".join(
        [
            "# Accuracy cross-check report",
            "",
            f"- Generated: {report['generated_at']}",
            f"- Kind: {report['kind']}",
            "- Verdict: **BLOCKED**",
            f"- Blocker: {report['blocker']}",
            "- Sample size: not run (null, not zero)",
            "- Fields compared: not run",
            "- Mismatches: not run",
            "",
            "No comparison was performed and no accuracy number is "
            "claimed. Resolve the blocker above, then re-run; the "
            "offline reference-file mode (--reference FILE) needs no "
            "contact identity.",
            "",
        ]
    )


def report_template_markdown():
    """Publishable report skeleton with placeholders, not results."""
    return """# Accuracy cross-check report (template)

- Generated: <ISO-8601 UTC, filled by accuracy.py>
- Kind: <prices|actions|directory>
- Database (read-only): <path>
- Reference: <independent source file, or live SEC directory URL>
- Sample size (reference rows): <filled by accuracy.py>
- Stored rows considered / matched: <filled>
- Missing in stored: <filled>
- Fields compared: <filled>
- Mismatches: <filled, list below>
- Tolerances: abs=<...> rel=<...>
- Verdict: <PASS|FAIL|BLOCKED>

## Per-field errors

| field | compared | mismatches | max abs error | mean abs error |
|---|---:|---:|---:|---:|
| <field> | <filled> | <filled> | <filled> | <filled> |

## Mismatches

<filled list, or "None.">

A PASS means the sampled stored values match this reference within
the stated tolerances. It does not certify values outside the
sample, other fields, or the reference itself. A BLOCKED report
compared nothing: its numeric fields are null and it must never be
quoted as an accuracy result.
"""


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------


def build_parser():
    parser = argparse.ArgumentParser(
        description="Cross-check stored data against an independent reference.",
        epilog=(
            "Reference schema: prices=symbol,date,open,high,low,close,"
            "volume[,provider][,basis]; actions=symbol,date,type,amount,"
            "numerator,denominator[,provider]; directory=ticker,cik,name,"
            "exchange. CSV with header, or JSON list / {\"rows\": [...]}. "
            "Exit codes: 0 PASS, 1 FAIL, 2 input error, 3 BLOCKED "
            "(live SEC without a real DATA_USER_AGENT contact)."
        ),
    )
    parser.add_argument("--db", default=os.getenv("DATA_DB", "market.sqlite"),
                        help="SQLite database path (default: $DATA_DB or market.sqlite); opened read-only")
    parser.add_argument("--kind", choices=sorted(SCHEMAS), default="prices")
    parser.add_argument("--reference", help="reference .csv or .json file")
    parser.add_argument("--live-sec", action="store_true",
                        help="use the official SEC directory as reference "
                             "(--kind directory only; needs DATA_USER_AGENT "
                             "with a real contact email)")
    parser.add_argument("--provider", help="only compare this stored provider")
    parser.add_argument("--symbol", action="append", default=[],
                        help="restrict stored sample to this symbol/ticker (repeatable)")
    parser.add_argument("--start", help="stored sample start date YYYY-MM-DD (market kinds)")
    parser.add_argument("--end", help="stored sample end date YYYY-MM-DD (market kinds)")
    parser.add_argument("--limit", type=int, default=0,
                        help="compare at most N reference rows (sorted by key; 0 = all)")
    parser.add_argument("--abs-tol", default="0",
                        help="default absolute tolerance (default 0 = exact)")
    parser.add_argument("--rel-tol", default="0",
                        help="default relative tolerance, fraction of reference (default 0)")
    parser.add_argument("--tolerance", action="append", default=[],
                        metavar="FIELD=ABS[:REL]",
                        help="per-field tolerance, repeatable, e.g. close=0.01 volume=0:0.001")
    parser.add_argument("--check-extra", action="store_true",
                        help="also fail on stored rows (within the sample filters) "
                             "that have no reference row")
    parser.add_argument("--max-mismatches", type=int, default=100,
                        help="cap the mismatch list in the report (default 100)")
    parser.add_argument("--json-out", help="write the JSON report to this path")
    parser.add_argument("--md-out", help="write the Markdown report to this path")
    parser.add_argument("--write-template",
                        help="write a reference template (.csv or .json) and exit")
    parser.add_argument("--template", choices=("csv", "json"),
                        help="print a reference template to stdout and exit")
    parser.add_argument("--report-template", action="store_true",
                        help="print the publishable Markdown report "
                             "template (placeholders only) and exit")
    return parser


def run(args, env=None):
    env = os.environ if env is None else env
    if args.report_template:
        sys.stdout.write(report_template_markdown())
        return 0
    if args.template:
        sys.stdout.write(template_text(args.kind, args.template))
        return 0
    if args.write_template:
        suffix = Path(args.write_template).suffix.lower()
        if suffix not in (".csv", ".json"):
            raise AccuracyError("--write-template path must end in .csv or .json")
        Path(args.write_template).write_text(
            template_text(args.kind, suffix[1:]), encoding="utf-8"
        )
        print(f"template written: {args.write_template} (kind={args.kind})")
        return 0
    if bool(args.reference) == bool(args.live_sec):
        raise AccuracyError("supply exactly one of --reference FILE or --live-sec")
    if args.limit < 0 or args.max_mismatches < 0:
        raise AccuracyError("--limit and --max-mismatches must be >= 0")
    try:
        default_abs = Decimal(args.abs_tol)
        default_rel = Decimal(args.rel_tol)
    except InvalidOperation as exc:
        raise AccuracyError("--abs-tol/--rel-tol must be decimal numbers") from exc
    if default_abs < 0 or default_rel < 0 or not default_abs.is_finite() or not default_rel.is_finite():
        raise AccuracyError("tolerances must be finite and >= 0")
    tolerances = parse_tolerances(args.tolerance, default_abs, default_rel)

    warnings = []
    if args.live_sec:
        if args.kind != "directory":
            raise BlockedError(
                "BLOCKED: --live-sec is only defined for --kind directory "
                "(the official SEC company directory). For prices/actions, "
                "supply an independent reference file with --reference; "
                "there is no credential-free official live price source "
                "wired into this tool."
            )
        agent = validate_user_agent(env.get("DATA_USER_AGENT", ""))
        reference = fetch_live_directory(agent)
        reference_label = f"live SEC directory {SEC_DIRECTORY_URL}"
    else:
        reference, warnings = load_reference(args.reference, args.kind)
        reference_label = f"file {args.reference}"

    key_fields = SCHEMAS[args.kind][0]
    if args.symbol:
        wanted = {s.upper() for s in args.symbol}
        name_field = "ticker" if args.kind == "directory" else "symbol"
        reference = [r for r in reference if r[name_field] in wanted]
        if not reference:
            raise AccuracyError("no reference rows match --symbol filter")
    reference = sorted(reference, key=lambda r: tuple(r[f] for f in key_fields))
    if args.limit:
        reference = reference[: args.limit]

    db = open_readonly(args.db)
    try:
        stored = stored_rows(
            db, args.kind, provider=args.provider, symbols=args.symbol,
            start=args.start, end=args.end,
        )
    finally:
        db.close()

    report = compare(
        reference, stored, args.kind, tolerances, default_abs, default_rel,
        check_extra=args.check_extra, max_mismatches=args.max_mismatches,
    )
    report.update(
        {
            "generated_at": datetime.now(UTC).isoformat(),
            "kind": args.kind,
            "database": str(args.db),
            "reference": reference_label,
            "tolerances": {
                "default_abs": str(default_abs),
                "default_rel": str(default_rel),
                "per_field": {f: [str(a), str(r)] for f, (a, r) in tolerances.items()},
            },
            "warnings": warnings,
        }
    )
    markdown = render_markdown(report)
    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps(report, indent=2) + "\n", encoding="utf-8"
        )
    if args.md_out:
        Path(args.md_out).write_text(markdown, encoding="utf-8")
    if not args.json_out and not args.md_out:
        sys.stdout.write(markdown)
    else:
        print(
            f"{report['verdict']}: sample={report['sample_size']} "
            f"fields_compared={report['fields_compared']} "
            f"mismatches={report['mismatch_count']}"
        )
    return 0 if report["verdict"] == "PASS" else 1


def main(argv=None, env=None):
    if env is None:
        from us_equity_data_api.collectors.sec import load_env

        load_env()  # .env on start; explicit env used as given
    args = build_parser().parse_args(argv)
    try:
        return run(args, env=env)
    except BlockedError as exc:
        print(str(exc), file=sys.stderr)
        # A blocked run still publishes an honest report when asked:
        # verdict BLOCKED, numeric fields null, exact blocker recorded.
        if args.json_out or args.md_out:
            report = blocked_report(str(exc), kind=args.kind)
            if args.json_out:
                Path(args.json_out).write_text(
                    json.dumps(report, indent=2) + "\n", encoding="utf-8"
                )
            if args.md_out:
                Path(args.md_out).write_text(
                    render_blocked_markdown(report), encoding="utf-8"
                )
        return 3
    except AccuracyError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
