"""Compare observations of the same event from different providers.

Grouping is by (date, type) and never converts values between bases.
Malformed stored values raise ValueError so callers can answer 503
instead of serving a comparison built on garbage.
"""

from collections import defaultdict
from decimal import Decimal, InvalidOperation

from us_equity_data_api.api.provenance import fingerprint

_KINDS = ("price", "split", "dividend")


def _decimal(value, field):
    if isinstance(value, bool) or value is None or isinstance(value, (list, dict)):
        raise ValueError(f"invalid {field}")
    try:
        number = Decimal(str(value)) if isinstance(value, float) else Decimal(value)
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"invalid {field}") from exc
    if not number.is_finite():
        raise ValueError(f"non-finite {field}")
    return number


def _basis(value):
    # Basis markers come from stored payloads; keep them hashable even
    # if a poisoned row carries a list/dict instead of a string.
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return repr(value)


def _value_and_basis(kind, row):
    if kind == "price":
        return _decimal(row.get("close"), "close"), _basis(row.get("basis"))
    if kind == "split":
        numerator = _decimal(row.get("numerator"), "numerator")
        denominator = _decimal(row.get("denominator"), "denominator")
        if denominator == 0:
            raise ValueError("split denominator is zero")
        return numerator / denominator, _basis(row.get("date_basis"))
    # dividend
    return _decimal(row.get("amount"), "amount"), (
        _basis(row.get("currency")),
        _basis(row.get("date_basis")),
    )


def reconcile(rows):
    groups = defaultdict(list)
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("observation is not an object")
        day = row.get("date")
        kind = row.get("type", "price")
        if not isinstance(day, str) or not day:
            raise ValueError("observation has no date")
        if kind not in _KINDS:
            raise ValueError(f"unknown observation type: {kind!r}")
        groups[(day, kind)].append(row)
    result = []
    for (d, kind), items in sorted(groups.items()):
        values = set()
        bases = set()
        for row in items:
            value, basis = _value_and_basis(kind, row)
            values.add(value)
            bases.add(basis)
        providers = {
            row.get("provider") if isinstance(row.get("provider"), str) else None
            for row in items
        }
        value_conflict = len(values) > 1
        # Precedence: a basis difference is reported as the status, but
        # value_conflict still records a numeric disagreement, so both
        # facts survive. Duplicates from one provider never corroborate:
        # matching values from a single provider are multiple_same_provider,
        # not matching_reported_values.
        if len(items) == 1:
            status = "single_source"
        elif len(bases) > 1:
            status = "different_basis"
        elif value_conflict:
            status = "conflict"
        elif len(providers) == 1:
            status = "multiple_same_provider"
        else:
            status = "matching_reported_values"
        evidence_ids = []
        for row in items:
            evidence = row.get("evidence")
            evidence_id = evidence.get("id") if isinstance(evidence, dict) else None
            evidence_ids.append(
                evidence_id
                if isinstance(evidence_id, str)
                else fingerprint([row.get("provider"), d, kind, repr(sorted(row))])
            )
        result.append(
            {
                "date": d,
                "type": kind,
                "status": status,
                "value_conflict": value_conflict,
                "providers": sorted(p for p in providers if p),
                "observations": items,
                "id": fingerprint(["compare-v1", status, evidence_ids]),
            }
        )
    return result
