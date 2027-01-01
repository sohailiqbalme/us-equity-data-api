"""Generic selection among competing reported concepts for one field.

Company Facts carries every tagged concept verbatim; several concepts
can plausibly fill one canonical statement field (for example both
CostOfRevenue and CostOfGoodsAndServicesSold are reported by some
issuers for the same period, sometimes with wildly different values).
Picking by magnitude, by a global tag preference, or by issuer would
silently bake in errors, so selection here uses only structural
evidence, in order:

1. Entity: the document CIK must match the requested issuer.
2. Period and unit: exact start/end and exact unit; instant facts
   (no start) never fill a duration field.
3. Filing: candidates are grouped by accession. A partial amendment
   (form ending /A) never replaces a fuller original filing for the
   same period; an amendment is used only when it is at least as
   complete (it carries the reconciliation companions) or when no
   original exists.
4. Reconciliation: when revenue and gross profit for the same
   accession and period are reported, the candidate satisfying
   revenue - cost = gross profit (within rounding tolerance) wins.
   A candidate that misses the identity by orders of magnitude is
   rejected and flagged SUSPECTED_SCALE_ERROR; the flag is retained
   on the rejected candidate, never used to rescale a value.
5. Fail closed: distinct surviving values with no reconciliation
   evidence to separate them yield status AMBIGUOUS and no selected
   value. Rejected candidates and their reasons are always returned.

Company Facts rows are consolidated and undimensioned by construction
of that feed; segment/dimensioned values do not appear in it. Where a
future source supplies dimensions, dimensional rows must be filtered
before calling this module -- they are not guessed at here.
"""

import math

# Canonical field -> candidate concepts, most specific first. Order is
# only a tie-breaker between candidates reporting the *same* value;
# it never overrides reconciliation or completeness evidence.
CANDIDATE_CONCEPTS = {
    "cost_of_revenue": ("CostOfRevenue", "CostOfGoodsAndServicesSold"),
}
REVENUE_CONCEPTS = (
    "Revenues",
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "SalesRevenueNet",
)
GROSS_PROFIT_CONCEPT = "GrossProfit"

# Reconciliation tolerance: statements are commonly rounded to
# thousands/millions, so allow 0.5% of the larger companion.
RECONCILE_REL_TOLERANCE = 0.005
# A rejected candidate at least this far (ratio) from the value the
# identity implies is flagged as a suspected scale error.
SCALE_RATIO_THRESHOLD = 100.0


def _rows(facts_map, concept, unit):
    concept_doc = facts_map.get(concept)
    if not isinstance(concept_doc, dict):
        return []
    units = concept_doc.get("units")
    if not isinstance(units, dict):
        return []
    rows = units.get(unit)
    return rows if isinstance(rows, list) else []


def _matching(rows, start, end):
    out = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        val = row.get("val")
        if (
            row.get("start") == start
            and row.get("end") == end
            and isinstance(val, (int, float))
            and not isinstance(val, bool)
            and math.isfinite(val)
            and isinstance(row.get("accn"), str)
            and isinstance(row.get("form"), str)
        ):
            out.append(row)
    return out


def _companion(facts_map, concepts, unit, start, end, accn):
    """Reported companion value in the same filing and period, or None."""
    values = set()
    for concept in concepts:
        for row in _matching(_rows(facts_map, concept, unit), start, end):
            if row["accn"] == accn:
                values.add(row["val"])
    return values.pop() if len(values) == 1 else None


def select_field(facts_doc, field, *, cik, start, end, unit="USD"):
    """Select one canonical field value for one period, fail-closed.

    Returns a dict with status SELECTED / AMBIGUOUS / NOT_REPORTED,
    the selected candidate (or None), and every candidate considered
    with its disposition and reasons.
    """
    if field not in CANDIDATE_CONCEPTS:
        raise ValueError("unknown canonical field: " + str(field))
    result = {
        "field": field,
        "period": {"start": start, "end": end},
        "unit": unit,
        "status": "NOT_REPORTED",
        "selected": None,
        "candidates": [],
    }
    if not isinstance(facts_doc, dict):
        return result
    try:
        doc_cik = int(facts_doc.get("cik"))
        want_cik = int(cik)
    except (TypeError, ValueError):
        result["status"] = "AMBIGUOUS"
        result["reason"] = "entity identity unverifiable"
        return result
    if doc_cik != want_cik:
        result["status"] = "AMBIGUOUS"
        result["reason"] = "entity mismatch"
        return result
    facts = facts_doc.get("facts")
    facts_map = facts.get("us-gaap") if isinstance(facts, dict) else None
    if not isinstance(facts_map, dict):
        return result

    candidates = []
    seen = set()
    for concept in CANDIDATE_CONCEPTS[field]:
        for row in _matching(_rows(facts_map, concept, unit), start, end):
            key = (concept, row["accn"], row["val"], row["form"])
            if key in seen:
                continue
            seen.add(key)
            candidates.append(
                {
                    "concept": concept,
                    "value": row["val"],
                    "accession": row["accn"],
                    "form": row["form"],
                    "filed": row.get("filed"),
                    "disposition": "considered",
                    "reasons": [],
                    "flags": [],
                }
            )
    result["candidates"] = candidates
    if not candidates:
        return result

    # Reconciliation evidence per accession.
    for cand in candidates:
        revenue = _companion(
            facts_map, REVENUE_CONCEPTS, unit, start, end, cand["accession"]
        )
        gross = _companion(
            facts_map, (GROSS_PROFIT_CONCEPT,), unit, start, end, cand["accession"]
        )
        cand["_revenue"] = revenue
        cand["_gross_profit"] = gross
        cand["_complete"] = revenue is not None and gross is not None
        cand["_reconciles"] = None
        if cand["_complete"]:
            implied = revenue - gross
            tolerance = max(
                1.0, RECONCILE_REL_TOLERANCE * max(abs(revenue), abs(gross))
            )
            cand["_implied"] = implied
            cand["_reconciles"] = abs(cand["value"] - implied) <= tolerance

    # A partial amendment never replaces a fuller original: drop
    # amendment candidates that lack companions when a non-amendment
    # candidate for the period carries them.
    has_complete_original = any(
        c["_complete"] and not c["form"].endswith("/A") for c in candidates
    )
    survivors = []
    for cand in candidates:
        if (
            has_complete_original
            and cand["form"].endswith("/A")
            and not cand["_complete"]
        ):
            cand["disposition"] = "rejected"
            cand["reasons"].append(
                "partial amendment does not replace fuller original filing"
            )
        else:
            survivors.append(cand)

    reconciling = [c for c in survivors if c["_reconciles"]]
    if reconciling:
        chosen_values = {c["value"] for c in reconciling}
        if len(chosen_values) == 1:
            chosen = reconciling[0]
            for cand in survivors:
                if cand is chosen:
                    cand["disposition"] = "selected"
                    cand["reasons"].append(
                        "reconciles: revenue - cost = gross profit"
                    )
                elif cand["value"] == chosen["value"]:
                    cand["disposition"] = "corroborating"
                    cand["reasons"].append("same value as selected candidate")
                else:
                    cand["disposition"] = "rejected"
                    cand["reasons"].append(
                        "does not reconcile with reported revenue and "
                        "gross profit for the same filing and period"
                    )
                    implied = cand.get("_implied", chosen["value"])
                    if implied and cand["value"]:
                        ratio = abs(implied / cand["value"])
                        if ratio >= SCALE_RATIO_THRESHOLD or ratio <= (
                            1.0 / SCALE_RATIO_THRESHOLD
                        ):
                            cand["flags"].append("SUSPECTED_SCALE_ERROR")
            result["status"] = "SELECTED"
            result["selected"] = _public(chosen)
            _strip(candidates)
            return result
        # Several distinct values each reconcile (different filings):
        # prefer the latest filed complete filing; a tie fails closed.
        latest = max((c["filed"] or "") for c in reconciling)
        newest = [c for c in reconciling if (c["filed"] or "") == latest]
        if len({c["value"] for c in newest}) == 1:
            chosen = newest[0]
            for cand in survivors:
                if cand is chosen:
                    cand["disposition"] = "selected"
                    cand["reasons"].append(
                        "reconciles and is from the latest filed complete filing"
                    )
                elif cand["value"] == chosen["value"]:
                    cand["disposition"] = "corroborating"
                    cand["reasons"].append("same value as selected candidate")
                else:
                    cand["disposition"] = "rejected"
                    cand["reasons"].append(
                        "superseded by later filed reconciling filing"
                        if cand["_reconciles"]
                        else "does not reconcile with reported revenue and "
                        "gross profit for the same filing and period"
                    )
            result["status"] = "SELECTED"
            result["selected"] = _public(chosen)
            _strip(candidates)
            return result
        result["status"] = "AMBIGUOUS"
        result["reason"] = "multiple distinct reconciling values, no latest filing"
        _strip(candidates)
        return result

    # No candidate reconciles. If reconciliation evidence exists, every
    # candidate contradicts it: fail closed, flagging scale suspects.
    if any(c["_complete"] for c in survivors):
        for cand in survivors:
            cand["disposition"] = "rejected"
            cand["reasons"].append(
                "does not reconcile with reported revenue and gross "
                "profit for the same filing and period"
            )
            implied = cand.get("_implied")
            if implied and cand["value"]:
                ratio = abs(implied / cand["value"])
                if ratio >= SCALE_RATIO_THRESHOLD or ratio <= (
                    1.0 / SCALE_RATIO_THRESHOLD
                ):
                    cand["flags"].append("SUSPECTED_SCALE_ERROR")
        result["status"] = "AMBIGUOUS"
        result["reason"] = "no candidate reconciles with reported companions"
        _strip(candidates)
        return result

    # No reconciliation evidence: a single distinct value is usable,
    # distinct values are ambiguous and must fail closed.
    values = {c["value"] for c in survivors}
    if len(values) == 1:
        chosen = survivors[0]
        for cand in survivors:
            cand["disposition"] = (
                "selected" if cand is chosen else "corroborating"
            )
            cand["reasons"].append(
                "only reported value for the period; no reconciliation "
                "companions reported"
            )
        result["status"] = "SELECTED"
        result["selected"] = _public(chosen)
    else:
        for cand in survivors:
            cand["disposition"] = "rejected"
            cand["reasons"].append(
                "distinct competing values with no reconciliation "
                "evidence to separate them"
            )
        result["status"] = "AMBIGUOUS"
        result["reason"] = "competing values without reconciliation evidence"
    _strip(candidates)
    return result


def _public(cand):
    return {
        k: cand[k]
        for k in ("concept", "value", "accession", "form", "filed", "flags")
    }


def _strip(candidates):
    for cand in candidates:
        for key in list(cand):
            if key.startswith("_"):
                del cand[key]


def annual_cost_of_revenue_selections(facts_doc, *, cik, unit="USD"):
    """Selections for every annual (10-K family) period reported.

    Periods are discovered from the candidate concepts themselves;
    each period is decided independently by select_field.
    """
    facts = facts_doc.get("facts") if isinstance(facts_doc, dict) else None
    facts_map = facts.get("us-gaap") if isinstance(facts, dict) else None
    if not isinstance(facts_map, dict):
        return []
    periods = set()
    for concept in CANDIDATE_CONCEPTS["cost_of_revenue"]:
        for row in _rows(facts_map, concept, unit):
            if (
                isinstance(row, dict)
                and isinstance(row.get("start"), str)
                and isinstance(row.get("end"), str)
                and isinstance(row.get("form"), str)
                and row["form"].removesuffix("/A") == "10-K"
            ):
                periods.add((row["start"], row["end"]))
    return [
        select_field(facts_doc, "cost_of_revenue", cik=cik, start=s, end=e, unit=unit)
        for s, e in sorted(periods)
    ]
