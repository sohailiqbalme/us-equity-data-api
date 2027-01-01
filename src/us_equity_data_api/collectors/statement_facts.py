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
import re

# Canonical field -> candidate concepts, most specific first. Order is
# only a tie-breaker between candidates reporting the *same* value;
# it never overrides reconciliation or completeness evidence.
CANDIDATE_CONCEPTS = {
    "cost_of_revenue": (
        "CostOfRevenue",
        "CostOfGoodsAndServicesSold",
        "CostOfGoodsSold",
        "CostOfServices",
        "CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization",
        "CostOfGoodsSoldExcludingDepreciationDepletionAndAmortization",
    ),
}
REVENUE_CONCEPTS = (
    "Revenues",
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
    "SalesRevenueNet",
    "RegulatedAndUnregulatedOperatingRevenue",
    "RealEstateRevenueNet",
    "PremiumsEarnedNet",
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
    """Reported companion value in the same filing and period, or None.

    Concepts are tried in the caller's order, which for revenue is
    total-scope first: a total-revenue concept and a narrower
    contract-revenue concept legitimately coexist with different
    values in one filing, and only the total can reconcile against
    gross profit. The first concept reporting in this filing decides;
    if it reports several distinct values the companion is ambiguous
    and None is returned (fail closed), never a later concept's value
    silently substituted.
    """
    for concept in concepts:
        values = {
            row["val"]
            for row in _matching(_rows(facts_map, concept, unit), start, end)
            if row["accn"] == accn
        }
        if values:
            return values.pop() if len(values) == 1 else None
    return None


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


# ---------------------------------------------------------------------------
# Statement slots: canonical evidence slots and their concept aliases.
#
# A slot (revenue, long_term_debt, ...) is an evidence slot, not a claim
# that every alias measures the identical quantity. Issuers tag the same
# statement line with different standard concepts -- a bank reports total
# net revenue, current/non-current lines may be absent on an unclassified
# (bank) balance sheet, long-term debt is often tagged only as the
# non-current portion, dividends only as the common-stock portion,
# cash-flow lines only for continuing operations. Each alias therefore
# carries a ``scope`` naming what it measures and a ``tier``:
#
# - "total": measures the whole line.
# - "alternative": a narrower/broader stated variant that evidences the
#   line only where no total (and no complete summed component group)
#   is reported; its scope is recorded, never relabelled as a total.
# - component groups (``component_groups``): stated components that may
#   be summed ONLY where no total is reported (e.g. bank net interest
#   income + noninterest income; common + preferred dividends; goods +
#   services cost). A summed fill is labelled derived, with every
#   component concept/value recorded. Components alone never fill.
#
# Fail-closed ambiguity: conflicting values among total aliases for
# the same unit and period make the slot ``ambiguous`` -- no single
# concept or value is chosen, every competing concept stays listed.
# A total beside a narrower alternative is normal reporting, not a
# conflict: the total fills, the alternative is ``also_reported``.
# Among alternatives alone, registry order is a scope-breadth
# priority: the broadest stated variant fills with its scope, the
# rest stay ``also_reported``. Units are kind-checked per slot
# (money / per-share / shares), USD is preferred over a foreign
# currency, and currencies are never mixed or converted. Summed
# components must share unit, period and accession (one filing).
# Every fill carries ``provenance`` (concept/taxonomy/scope/period/
# unit/accession/form/filed/frame/fy/fp of the selected row).
#
# Latest fiscal year gate: a slot counts as filled only when a filling
# alias reports a value for the issuer's latest fiscal year (latest
# annual period in the stored Company Facts document: duration
# 300-400 days for income/cash, instant at the latest annual-form
# balance-sheet date for balance). A concept reported only in older
# years is ``not_reported_in_latest_fiscal_year``, not filled. The
# cost_of_revenue slot additionally follows the reconciliation
# selection: an AMBIGUOUS or NOT_REPORTED latest-annual selection is
# an incorrect/ambiguous slot, never a fill.
#
# Explicit not-applicable rules (never silent absence):
# - current_assets/current_liabilities for financial issuers
#   (SIC 6000-6999, unclassified balance sheet): not_applicable with
#   the SIC rule stated, when no alias is reported. Reported data
#   always wins over the N/A rule.
# - dividends_paid/share_repurchases/long_term_debt: conditional
#   not-applicable when nothing is reported for the latest fiscal
#   year (the issuer may genuinely have none that year); the reason
#   states it may also be untagged, so it is not asserted as zero.
#
# Aliases are generic standard-taxonomy concepts (us-gaap, ifrs-full
# for foreign private issuers, dei for shares outstanding). No
# issuer/ticker-specific concept is listed. A concept with the exact
# local name of a us-gaap alias under an issuer-extension taxonomy
# fills with that taxonomy recorded; invented local names are not
# guessed at.
#
# Round-4 tier order for the two repeatedly missing slots:
# - interest_expense is TOTAL interest expense. InterestExpense (the
#   2024 taxonomy definition: operating + nonoperating) and
#   InterestAndDebtExpense are the total tier; conflicting totals
#   fail closed as ambiguous. InterestExpenseOperating +
#   InterestExpenseNonoperating from one filing sum to the total
#   (component group, only where no total is reported). A lone
#   operating or nonoperating portion, debt-only, lease-only,
#   deposit-only or residual "other" interest fills only as a
#   scope-labelled alternative, in that breadth order; a portion is
#   never relabelled the total, and InterestIncomeExpenseNet (a net
#   figure) never fills this slot.
# - dividends_paid is TOTAL cash dividends paid (PaymentsOfDividends
#   covers common + preferred + noncontrolling interests; the IFRS
#   financing-classified concept is the other total). Below the
#   totals, in breadth order: unspecified-scope paid concepts
#   (DividendsPaid / CashDividendsPaid -- not standard us-gaap
#   elements, so in practice exact-name extension concepts, recorded
#   with their taxonomy and unspecified scope), the IFRS
#   operating-classified total, ordinary dividends, then the stated
#   portions common, preferred, noncontrolling -- a portion fills
#   only with its portion scope, never as the total, and common +
#   preferred (+ noncontrolling, tried first) from one filing sum
#   instead of the common portion alone filling. DividendsCash is
#   last: it is cash dividends DECLARED including unpaid amounts,
#   not cash paid, and fills only where no paid concept is reported,
#   with that declared scope stated. Declared common/preferred
#   concepts (DividendsCommonStock / DividendsPreferredStock, paid
#   and unpaid, cash/stock/PIK) are not aliases at all.
# Deliberately not aliased elsewhere: EarningsPerShareBasic never
# fills eps_diluted, issued/weighted-average share counts never fill
# shares_outstanding, and the noncontrolling-interest share of
# profit never fills net_income. SG&A, interest income and current
# debt have no slot in this registry; no slot is invented for them.
# ---------------------------------------------------------------------------

from datetime import date as _date

ANNUAL_FORMS = frozenset({"10-K", "20-F", "40-F"})
CONDITIONAL_NA_SLOTS = frozenset(
    {"dividends_paid", "share_repurchases", "long_term_debt"}
)
FINANCIAL_SIC_RANGE = (6000, 6999)
FINANCIAL_NA_SLOTS = frozenset({"current_assets", "current_liabilities"})


def _alias(concept, scope="total", taxonomy="us-gaap", tier="total"):
    return {
        "taxonomy": taxonomy,
        "concept": concept,
        "scope": scope,
        "tier": tier,
    }


def _alt(concept, scope, taxonomy="us-gaap"):
    return _alias(concept, scope, taxonomy, tier="alternative")


def _comp(concept, scope, taxonomy="us-gaap"):
    return _alias(concept, scope, taxonomy, tier="component")


# slot -> {"aliases": [...], "component_groups": [[...], ...]}
STATEMENT_SLOTS = {
    "income": {
        "revenue": {
            "aliases": [
                _alias("Revenues"),
                _alias("SalesRevenueNet"),
                _alias("RegulatedAndUnregulatedOperatingRevenue"),
                _alias("RealEstateRevenueNet"),
                _alt(
                    "RevenueFromContractWithCustomerExcludingAssessedTax",
                    "contract_revenue_excluding_assessed_tax",
                ),
                _alt(
                    "RevenueFromContractWithCustomerIncludingAssessedTax",
                    "contract_revenue_including_assessed_tax",
                ),
                _alias("Revenue", taxonomy="ifrs-full"),
                _alt("PremiumsEarnedNet", "insurance_premiums_earned_net"),
                _alt(
                    "InterestAndDividendIncomeOperating",
                    "interest_and_dividend_income",
                ),
                _alt("InsuranceRevenue", "insurance_revenue", "ifrs-full"),
                _alt(
                    "InterestRevenueCalculatedUsingEffective"
                    "InterestMethod",
                    "interest_revenue_effective_interest_method",
                    "ifrs-full",
                ),
            ],
            "component_groups": [
                [
                    _comp("InterestIncomeExpenseNet", "net_interest_income"),
                    _comp("NoninterestIncome", "noninterest_income"),
                ],
                [
                    _comp("SalesRevenueGoodsNet", "goods_sales_revenue"),
                    _comp(
                        "SalesRevenueServicesNet", "services_sales_revenue"
                    ),
                ],
            ],
        },
        "cost_of_revenue": {
            "aliases": [
                _alias("CostOfRevenue"),
                _alias("CostOfGoodsAndServicesSold"),
                _alt(
                    "CostOfGoodsAndServiceExcludingDepreciation"
                    "DepletionAndAmortization",
                    "excluding_depreciation_depletion_amortization",
                ),
                _alias("CostOfSales", taxonomy="ifrs-full"),
                _alt("CostOfGoodsSold", "goods_cost_only"),
                _alt("CostOfServices", "services_cost_only"),
                _alt(
                    "CostOfGoodsSoldExcludingDepreciation"
                    "DepletionAndAmortization",
                    "goods_cost_excluding_depreciation_depletion_"
                    "amortization",
                ),
                _alt(
                    "BenefitsLossesAndExpenses",
                    "insurance_benefits_losses_and_expenses",
                ),
                _alt(
                    "PolicyholderBenefitsAndClaimsIncurredNet",
                    "policyholder_benefits_and_claims_incurred_net",
                ),
            ],
            "component_groups": [[
                _comp("CostOfGoodsSold", "goods_cost"),
                _comp("CostOfServices", "services_cost"),
            ]],
        },
        "gross_profit": {
            "aliases": [
                _alias("GrossProfit"),
                _alias("GrossProfit", taxonomy="ifrs-full"),
            ],
        },
        "operating_income": {
            "aliases": [
                _alias("OperatingIncomeLoss"),
                _alias(
                    "ProfitLossFromOperatingActivities",
                    taxonomy="ifrs-full",
                ),
            ],
        },
        "net_income": {
            "aliases": [
                _alias("NetIncomeLoss"),
                _alt("ProfitLoss", "including_noncontrolling_interest"),
                _alias("ProfitLoss", taxonomy="ifrs-full"),
                _alt(
                    "NetIncomeLossAvailableToCommonStockholdersBasic",
                    "available_to_common_stockholders",
                ),
                _alt(
                    "NetIncomeLossAvailableToCommonStockholdersDiluted",
                    "available_to_common_stockholders_diluted_adjusted",
                ),
                _alt(
                    "ProfitLossAttributableToOwnersOfParent",
                    "attributable_to_owners_of_parent",
                    "ifrs-full",
                ),
            ],
        },
        "eps_diluted": {
            "aliases": [
                _alias("EarningsPerShareDiluted"),
                _alt("EarningsPerShareBasicAndDiluted", "basic_and_diluted"),
                _alias("DilutedEarningsLossPerShare", taxonomy="ifrs-full"),
                _alt(
                    "IncomeLossFromContinuingOperationsPerDilutedShare",
                    "continuing_operations_per_diluted_share",
                ),
            ],
        },
        "income_tax": {
            "aliases": [
                _alias("IncomeTaxExpenseBenefit"),
                _alt(
                    "IncomeTaxExpenseBenefitContinuingOperations",
                    "continuing_operations",
                ),
                _alt(
                    "IncomeTaxExpenseContinuingOperations",
                    "continuing_operations",
                    "ifrs-full",
                ),
            ],
        },
        "interest_expense": {
            "aliases": [
                _alias("InterestExpense"),
                _alias("InterestAndDebtExpense"),
                _alt(
                    "InterestExpenseNonoperating",
                    "nonoperating_interest_expense",
                ),
                _alt(
                    "InterestExpenseOperating",
                    "operating_interest_expense",
                ),
                _alt("InterestExpenseDebt", "debt_interest"),
                _alt("FinanceCosts", "finance_costs", "ifrs-full"),
                _alt(
                    "InterestExpenseCapitalLeaseObligations",
                    "capital_lease_interest",
                ),
                _alt("InterestExpenseDeposits", "deposit_interest"),
                _alt("InterestExpenseOther", "other_interest_expense"),
            ],
            "component_groups": [[
                _comp(
                    "InterestExpenseOperating",
                    "operating_interest_expense",
                ),
                _comp(
                    "InterestExpenseNonoperating",
                    "nonoperating_interest_expense",
                ),
            ]],
        },
        "research_and_development": {
            "aliases": [
                _alias("ResearchAndDevelopmentExpense"),
                _alt(
                    "ResearchAndDevelopmentExpenseExcluding"
                    "AcquiredInProcessCost",
                    "excluding_acquired_in_process_cost",
                ),
                _alias("ResearchAndDevelopmentExpense", taxonomy="ifrs-full"),
            ],
        },
    },
    "balance": {
        "assets": {
            "aliases": [
                _alias("Assets"), _alias("Assets", taxonomy="ifrs-full"),
            ],
            "component_groups": [[
                _comp("AssetsCurrent", "current_assets"),
                _comp("AssetsNoncurrent", "noncurrent_assets"),
            ]],
        },
        "liabilities": {
            "aliases": [
                _alias("Liabilities"),
                _alias("Liabilities", taxonomy="ifrs-full"),
            ],
            "component_groups": [[
                _comp("LiabilitiesCurrent", "current_liabilities"),
                _comp("LiabilitiesNoncurrent", "noncurrent_liabilities"),
            ]],
        },
        "current_assets": {"aliases": [
            _alias("AssetsCurrent"),
            _alias("CurrentAssets", taxonomy="ifrs-full"),
        ]},
        "current_liabilities": {"aliases": [
            _alias("LiabilitiesCurrent"),
            _alias("CurrentLiabilities", taxonomy="ifrs-full"),
        ]},
        "stockholders_equity": {"aliases": [
            _alias("StockholdersEquity"),
            _alt(
                "StockholdersEquityIncludingPortionAttributableTo"
                "NoncontrollingInterest",
                "including_noncontrolling_interest",
            ),
            _alt("PartnersCapital", "partners_capital"),
            _alt("MembersEquity", "members_equity"),
            _alias("Equity", taxonomy="ifrs-full"),
            _alt(
                "EquityAttributableToOwnersOfParent",
                "attributable_to_owners_of_parent",
                "ifrs-full",
            ),
        ]},
        "cash_and_equivalents": {"aliases": [
            _alias("CashAndCashEquivalentsAtCarryingValue"),
            _alt(
                "CashAndCashEquivalentsAtCarryingValueIncluding"
                "DiscontinuedOperations",
                "including_discontinued_operations",
            ),
            _alt(
                "CashCashEquivalentsRestrictedCashAndRestricted"
                "CashEquivalents",
                "including_restricted_cash",
            ),
            _alt("Cash", "cash_only"),
            _alt("CashAndDueFromBanks", "cash_and_due_from_banks"),
            _alias("CashAndCashEquivalents", taxonomy="ifrs-full"),
        ]},
        "long_term_debt": {
            "aliases": [
            _alias("LongTermDebt"),
            _alt("LongTermDebtNoncurrent", "noncurrent_portion"),
            _alt(
                "LongTermDebtAndCapitalLeaseObligations",
                "including_capital_lease_obligations",
            ),
            _alt(
                "LongTermDebtAndCapitalLeaseObligationsIncluding"
                "CurrentMaturities",
                "including_capital_lease_obligations_and_current_maturities",
            ),
            _alt(
                "DebtLongtermAndShorttermCombinedAmount",
                "longterm_and_shortterm_combined",
            ),
            _alt(
                "DebtAndCapitalLeaseObligations",
                "all_debt_including_shortterm_and_capital_leases",
            ),
            _alt("DebtNoncurrent", "noncurrent_debt"),
            _alt("LongTermNotesPayable", "long_term_notes_payable"),
            _alt(
                "Borrowings",
                "borrowings_including_current_portion",
                "ifrs-full",
            ),
            ],
            "component_groups": [[
                _comp("LongTermDebtCurrent", "current_portion"),
                _comp("LongTermDebtNoncurrent", "noncurrent_portion"),
            ]],
        },
        "inventory": {"aliases": [
            _alias("InventoryNet"),
            _alias("Inventories", taxonomy="ifrs-full"),
            _alt(
                "InventoryFinishedGoodsNetOfReserves",
                "finished_goods_only",
            ),
        ]},
        "accounts_receivable_current": {"aliases": [
            _alias("AccountsReceivableNetCurrent"),
            _alias("ReceivablesNetCurrent"),
            _alias("AccountsNotesAndLoansReceivableNetCurrent"),
            _alias("TradeAndOtherCurrentReceivables", taxonomy="ifrs-full"),
            _alt("AccountsReceivableNet", "receivables_including_noncurrent"),
            _alt("ReceivablesNet", "receivables_including_noncurrent"),
        ]},
        "retained_earnings": {"aliases": [
            _alias("RetainedEarningsAccumulatedDeficit"),
            _alias("RetainedEarnings", taxonomy="ifrs-full"),
        ]},
        # Input field served as reported (dei cover-page count, period
        # end is the cover date, which may post-date the fiscal year
        # end, so the latest-FY gate does not apply to this slot).
        "shares_outstanding": {
            "aliases": [
                _alias(
                    "EntityCommonStockSharesOutstanding",
                    "common_shares_outstanding_cover_date",
                    "dei",
                ),
                _alt(
                    "CommonStockSharesOutstanding",
                    "common_shares_outstanding",
                ),
            ],
            "latest_fy_gate": False,
            # Served as an input field; its absence does not block
            # statement completeness.
            "completeness_exempt": True,
        },
    },
    "cash": {
        "operating_cash_flow": {"aliases": [
            _alias("NetCashProvidedByUsedInOperatingActivities"),
            _alt(
                "NetCashProvidedByUsedInOperatingActivities"
                "ContinuingOperations",
                "continuing_operations",
            ),
            _alias(
                "CashFlowsFromUsedInOperatingActivities",
                taxonomy="ifrs-full",
            ),
        ]},
        "financing_cash_flow": {"aliases": [
            _alias("NetCashProvidedByUsedInFinancingActivities"),
            _alt(
                "NetCashProvidedByUsedInFinancingActivities"
                "ContinuingOperations",
                "continuing_operations",
            ),
            _alias(
                "CashFlowsFromUsedInFinancingActivities",
                taxonomy="ifrs-full",
            ),
        ]},
        "investing_cash_flow": {"aliases": [
            _alias("NetCashProvidedByUsedInInvestingActivities"),
            _alt(
                "NetCashProvidedByUsedInInvestingActivities"
                "ContinuingOperations",
                "continuing_operations",
            ),
            _alias(
                "CashFlowsFromUsedInInvestingActivities",
                taxonomy="ifrs-full",
            ),
        ]},
        "capital_expenditures": {"aliases": [
            _alias("PaymentsToAcquirePropertyPlantAndEquipment"),
            _alt("PaymentsToAcquireProductiveAssets", "productive_assets"),
            _alt(
                "PaymentsForCapitalImprovements", "capital_improvements"
            ),
            _alt(
                "PaymentsToAcquireOtherPropertyPlantAndEquipment",
                "other_property_plant_and_equipment",
            ),
            _alt(
                "PaymentsToAcquireOtherProductiveAssets",
                "other_productive_assets",
            ),
            _alias(
                "PurchaseOfPropertyPlantAndEquipmentClassifiedAs"
                "InvestingActivities",
                taxonomy="ifrs-full",
            ),
        ]},
        "depreciation_amortization": {
            "aliases": [
                _alias("DepreciationDepletionAndAmortization"),
                _alias("DepreciationAmortizationAndAccretionNet"),
                _alias("DepreciationAndAmortization"),
                _alias(
                    "DepreciationAndAmortisationExpense",
                    taxonomy="ifrs-full",
                ),
                _alt("Depreciation", "depreciation_only"),
                _alt(
                    "AmortizationOfIntangibleAssets", "amortization_only"
                ),
                _alt(
                    "DepreciationExpense",
                    "depreciation_only",
                    "ifrs-full",
                ),
            ],
            "component_groups": [[
                _comp("Depreciation", "depreciation_only"),
                _comp("AmortizationOfIntangibleAssets", "amortization_only"),
            ]],
        },
        "dividends_paid": {
            "aliases": [
                _alias("PaymentsOfDividends"),
                _alias(
                    "DividendsPaidClassifiedAsFinancingActivities",
                    taxonomy="ifrs-full",
                ),
                _alt(
                    "DividendsPaid",
                    "dividends_paid_scope_unspecified",
                ),
                _alt(
                    "CashDividendsPaid",
                    "cash_dividends_paid_scope_unspecified",
                ),
                _alt(
                    "DividendsPaid",
                    "dividends_paid_scope_unspecified",
                    "ifrs-full",
                ),
                _alt(
                    "DividendsPaidClassifiedAsOperatingActivities",
                    "classified_as_operating_activities",
                    "ifrs-full",
                ),
                _alt(
                    "PaymentsOfOrdinaryDividends",
                    "ordinary_dividends_common_preferred_"
                    "noncontrolling",
                ),
                _alt(
                    "PaymentsOfDividendsCommonStock", "common_stock_portion"
                ),
                _alt(
                    "PaymentsOfDividendsPreferredStockAndPreferenceStock",
                    "preferred_stock_portion",
                ),
                _alt(
                    "PaymentsOfDividendsMinorityInterest",
                    "noncontrolling_interest_portion",
                ),
                _alt(
                    "DividendsCash",
                    "cash_dividends_declared_including_unpaid",
                ),
            ],
            "component_groups": [
                [
                    _comp(
                        "PaymentsOfDividendsCommonStock",
                        "common_stock_portion",
                    ),
                    _comp(
                        "PaymentsOfDividendsPreferredStockAnd"
                        "PreferenceStock",
                        "preferred_stock_portion",
                    ),
                    _comp(
                        "PaymentsOfDividendsMinorityInterest",
                        "noncontrolling_interest_portion",
                    ),
                ],
                [
                    _comp(
                        "PaymentsOfDividendsCommonStock",
                        "common_stock_portion",
                    ),
                    _comp(
                        "PaymentsOfDividendsPreferredStockAnd"
                        "PreferenceStock",
                        "preferred_stock_portion",
                    ),
                ],
            ],
        },
        "share_repurchases": {"aliases": [
            _alias("PaymentsForRepurchaseOfCommonStock"),
            _alt("PaymentsForRepurchaseOfEquity", "equity_repurchases"),
            _alias(
                "PaymentsToAcquireOrRedeemEntitysShares",
                taxonomy="ifrs-full",
            ),
            _alt(
                "PaymentsForRepurchaseOfPreferredStockAnd"
                "PreferenceStock",
                "preferred_stock_portion",
            ),
        ]},
    },
}

# Primary (first) alias concept per slot: the historical concept name a
# missing slot is reported under in legacy ``missing`` lists.
STATEMENT_CONCEPTS = {
    statement: [
        spec["aliases"][0]["concept"] for spec in slots.values()
    ]
    for statement, slots in STATEMENT_SLOTS.items()
}


def _concept_rows(concept_doc):
    """[(unit, row)] numeric rows of one concept object."""
    out = []
    if not isinstance(concept_doc, dict):
        return out
    units = concept_doc.get("units")
    if not isinstance(units, dict):
        return out
    for unit, rows in units.items():
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            val = row.get("val")
            if (
                isinstance(val, (int, float))
                and not isinstance(val, bool)
                and math.isfinite(val)
            ):
                out.append((unit, row))
    return out


def _is_annual_form(form):
    return isinstance(form, str) and form.removesuffix("/A") in ANNUAL_FORMS


def _duration_days(row):
    start, end = row.get("start"), row.get("end")
    if not isinstance(start, str) or not isinstance(end, str):
        return None
    try:
        return (_date.fromisoformat(end) - _date.fromisoformat(start)).days
    except ValueError:
        return None


# Expected unit kind per slot: monetary slots accept a bare ISO
# currency unit only (USD preferred, a foreign currency fills labelled
# with its own unit and is never converted or mixed with USD);
# per-share and share-count slots accept only their own kind. A value
# in shares/pure/USD-per-share never fills a monetary slot.
SLOT_UNIT_KINDS = {
    "eps_diluted": "per_share",
    "shares_outstanding": "shares",
}


def _unit_kind(unit):
    if not isinstance(unit, str):
        return None
    if unit == "shares":
        return "shares"
    if unit.endswith("/shares") and len(unit) == 10:
        return "per_share"
    if len(unit) == 3 and unit.isalpha() and unit.isupper():
        return "money"
    return "other"


def _unit_rank(unit, kind):
    """Preference among compatible units; None when incompatible."""
    if _unit_kind(unit) != kind:
        return None
    if kind == "money":
        return 0 if unit == "USD" else 1
    if kind == "per_share":
        return 0 if unit == "USD/shares" else 1
    return 0


def _row_provenance(alias, unit, row):
    return {
        "taxonomy": alias["taxonomy"],
        "concept": alias["concept"],
        "scope": alias["scope"],
        "tier": alias["tier"],
        "value": row.get("val"),
        "unit": unit,
        "period_start": row.get("start"),
        "period_end": row.get("end"),
        "accession": row.get("accn"),
        "form": row.get("form"),
        "filed": row.get("filed"),
        "frame": row.get("frame"),
        "fy": row.get("fy"),
        "fp": row.get("fp"),
    }


def _dedupe_rows(rows):
    """Collapse restatements of one concept/unit/period.

    The same period is reported in its original filing, again as a
    comparative column in later annual filings, and sometimes in an
    amendment. Those are one observation, not competing values: an
    annual-form row beats a quarterly-form duplicate, then the latest
    filed row (restated/amended value) wins. A tie on filed date with
    distinct values is kept whole so resolution fails closed.
    """
    groups = {}
    for unit, row in rows:
        key = (unit, row.get("start"), row.get("end"))
        groups.setdefault(key, []).append((unit, row))
    out = []
    for group in groups.values():
        annual = [item for item in group if _is_annual_form(item[1].get("form"))]
        pool = annual or group
        latest = max((row.get("filed") or "") for _u, row in pool)
        newest = [item for item in pool if (item[1].get("filed") or "") == latest]
        if len({row["val"] for _u, row in newest}) == 1:
            out.append(newest[0])
        else:
            out.extend(newest)
    return out



def _latest_fiscal_year(facts_map, statement):
    """Latest fiscal-year period evidenced by this statement's aliases.

    Income/cash: latest end of an annual-duration (300-400 day, which
    covers 52/53-week years) period reported on an annual form.
    Balance: latest instant date reported on an annual form. The
    period end decides, never fy/fp alone: comparative prior-year
    columns in the latest filing carry the filing's fy/fp, so matching
    on fy would mistake a comparative for the latest year. Rows whose
    fp is stated and is not FY, and duration rows framed as a quarter
    (frame ending Q1-Q4), never establish the fiscal year. When no
    annual duration exists but an annual form reports a 150-299 day
    period (fiscal-year-change transition period), that period is the
    latest fiscal year and is labelled as a transition basis.
    Returns {period_end, start, basis, ...} or None when the stored
    document evidences no annual period (gate then unknown, never
    invented).
    """
    ends = []
    transition_ends = []
    for spec in STATEMENT_SLOTS[statement].values():
        if spec.get("latest_fy_gate") is False:
            continue
        for alias in spec["aliases"] + [
            c for group in spec.get("component_groups", []) for c in group
        ]:
            concepts = facts_map.get(alias["taxonomy"])
            if not isinstance(concepts, dict):
                continue
            for _unit, row in _concept_rows(concepts.get(alias["concept"])):
                if not _is_annual_form(row.get("form")):
                    continue
                if row.get("fp") is not None and row.get("fp") != "FY":
                    continue
                end = row.get("end")
                if not isinstance(end, str):
                    continue
                if statement == "balance":
                    if row.get("start") is None:
                        ends.append((end, None))
                else:
                    frame = row.get("frame")
                    if isinstance(frame, str) and re.search(
                        r"Q[1-4]$", frame
                    ):
                        continue
                    days = _duration_days(row)
                    if days is not None and 300 <= days <= 400:
                        ends.append((end, row.get("start")))
                    elif days is not None and 150 <= days < 300:
                        transition_ends.append((end, row.get("start")))
    # A transition stub ending after the last full annual period is
    # the latest fiscal year (fiscal-year change); a stub ending
    # before it is history. Same end: the full year wins.
    transition = False
    if transition_ends and statement != "balance" and (
        not ends
        or max(end for end, _ in transition_ends)
        > max(end for end, _ in ends)
    ):
        ends = transition_ends
        transition = True
    if not ends:
        return None
    period_end = max(end for end, _ in ends)
    starts = [start for end, start in ends if end == period_end and start]
    # Canonical start is the most commonly reported one for this end
    # (52/53-week and one-day tagging differences must not move it);
    # ties take the latest start deterministically.
    start = None
    if starts:
        counts = {}
        for item in starts:
            counts[item] = counts.get(item, 0) + 1
        start = max(sorted(counts), key=lambda item: counts[item])
    result = {
        "period_end": period_end,
        "start": start,
        "basis": (
            "latest annual-form balance-sheet date in stored facts"
            if statement == "balance"
            else "latest annual-form transition period in stored facts"
            if transition
            else "latest annual-duration period on an annual form "
            "in stored facts"
        ),
    }
    if statement != "balance":
        result["duration_days_min"] = 150 if transition else 300
        result["duration_days_max"] = 299 if transition else 400
    return result


def _row_in_latest_fy(row, statement, latest_fy):
    if latest_fy is None:
        return False
    if row.get("end") != latest_fy["period_end"]:
        return False
    if statement == "balance":
        return row.get("start") is None
    days = _duration_days(row)
    return (
        days is not None
        and latest_fy.get("duration_days_min", 300)
        <= days
        <= latest_fy.get("duration_days_max", 400)
    )


def _sic_number(sic):
    try:
        return int(str(sic).strip())
    except (TypeError, ValueError):
        return None


def statement_slots(facts_doc, statement, sic=None):
    """Slot provenance for one statement of a Company Facts document.

    Returns {slot: {...}}; see the registry comment above for the
    tier, summed-component, ambiguity, latest-FY and N/A rules.
    ``status`` is one of filled / ambiguous / missing /
    not_applicable. ``concept``/``taxonomy``/``value`` name a single
    filling concept only when the fill is unambiguous.
    """
    if statement not in STATEMENT_SLOTS:
        raise ValueError("unknown statement: " + str(statement))
    facts = facts_doc.get("facts") if isinstance(facts_doc, dict) else None
    facts_map = facts if isinstance(facts, dict) else {}
    latest_fy = _latest_fiscal_year(facts_map, statement)
    sic_number = _sic_number(sic)
    result = {}
    for slot, spec in STATEMENT_SLOTS[statement].items():
        aliases = spec["aliases"]
        groups = spec.get("component_groups", [])
        gate = spec.get("latest_fy_gate", True) and latest_fy is not None
        unit_kind = SLOT_UNIT_KINDS.get(slot, "money")
        unit_mismatched = []

        def candidates_for(alias_list):
            """Alias entries incl. exact-name extension-taxonomy matches."""
            out = list(alias_list)
            names = {
                a["concept"]: a for a in alias_list
                if a["taxonomy"] == "us-gaap"
            }
            for taxonomy in sorted(facts_map):
                if taxonomy in ("us-gaap", "ifrs-full", "dei"):
                    continue
                concepts = facts_map.get(taxonomy)
                if not isinstance(concepts, dict):
                    continue
                for name in sorted(set(names) & set(concepts)):
                    base = names[name]
                    out.append(_alias(
                        name, base["scope"], taxonomy, tier=base["tier"]
                    ))
            return out

        def evidence(alias):
            """(all rows, latest-FY rows, present?) for one alias."""
            concepts = facts_map.get(alias["taxonomy"])
            concept_doc = (
                concepts.get(alias["concept"])
                if isinstance(concepts, dict) else None
            )
            if concept_doc is None:
                return [], [], False
            rows = _concept_rows(concept_doc)
            period_rows = [
                (unit, row) for unit, row in rows
                if not gate or _row_in_latest_fy(row, statement, latest_fy)
            ]
            fy_rows = [
                (unit, row) for unit, row in period_rows
                if _unit_rank(unit, unit_kind) is not None
            ]
            if period_rows and not fy_rows:
                entry = dict(alias)
                entry["units_reported"] = sorted(
                    {unit for unit, _row in period_rows}
                )
                entry["expected_unit_kind"] = unit_kind
                if entry not in unit_mismatched:
                    unit_mismatched.append(entry)
            return rows, _dedupe_rows(fy_rows), True

        # Evidence per tier, latest-FY rows deciding the gate.
        tier_evidence = {"total": [], "alternative": []}
        also_reported = []
        present_without_values = []
        reported_ever = False
        for alias in candidates_for(aliases):
            rows, fy_rows, present = evidence(alias)
            if present and rows:
                reported_ever = True
            if present and not rows:
                present_without_values.append(dict(alias))
            if fy_rows:
                tier_evidence[alias["tier"]].append((alias, fy_rows))
            elif present and rows:
                also_reported.append(dict(alias))

        filled_by = []
        fill_kind = None
        derived = None
        ambiguous = False
        ambiguity_reason = None
        value = None
        value_unit = None
        provenance = None

        def resolve(entries, kind):
            """Unambiguous value from filling entries, or ambiguity.

            Only rows in the most preferred compatible unit compete
            (USD before a foreign currency; units are never mixed or
            converted, other-unit rows stay also_reported). Among
            total aliases, distinct values for the same unit+period
            are ambiguous. Among alternatives the registry order is a
            scope-breadth priority: the broadest stated variant fills
            and narrower variants stay also_reported with their scope,
            instead of every co-reported variant forcing ambiguity.
            """
            nonlocal ambiguous, ambiguity_reason, value, value_unit
            nonlocal provenance
            ranks = [
                _unit_rank(unit, unit_kind)
                for _alias, fy_rows in entries
                for unit, _row in fy_rows
            ]
            best_rank = min(ranks)
            preferred = [
                (
                    alias,
                    [
                        (unit, row) for unit, row in fy_rows
                        if _unit_rank(unit, unit_kind) == best_rank
                    ],
                )
                for alias, fy_rows in entries
            ]
            preferred = [entry for entry in preferred if entry[1]]
            demoted = [
                dict(alias) for alias, _rows in entries
                if alias not in [a for a, _r in preferred]
            ]
            if kind == "alternative" and len(preferred) > 1:
                demoted = [dict(a) for a, _r in preferred[1:]] + demoted
                preferred = preferred[:1]
            by_period = {}
            for alias, fy_rows in preferred:
                for unit, row in fy_rows:
                    key = (unit, row.get("start"), row.get("end"))
                    by_period.setdefault(key, set()).add(row["val"])
            if any(len(values) > 1 for values in by_period.values()):
                ambiguous = True
                ambiguity_reason = (
                    "conflicting alias values for the same unit and "
                    "period; no single concept or value was chosen"
                )
                return (
                    [dict(a) for a, _ in preferred], kind, demoted
                )
            # Latest period end wins (a no-gate slot may carry many);
            # ties take the latest filed row, then registry order.
            best = None
            for index, (alias, fy_rows) in enumerate(preferred):
                for unit, row in fy_rows:
                    rank = (
                        row.get("end") or "",
                        row.get("filed") or "",
                        -index,
                    )
                    if best is None or rank > best[0]:
                        best = (rank, alias, unit, row)
            if best is not None:
                _rank, alias, value_unit, row = best
                value = row["val"]
                provenance = _row_provenance(alias, value_unit, row)
            return [dict(a) for a, _ in preferred], kind, demoted

        if tier_evidence["total"]:
            filled_by, fill_kind, demoted = resolve(
                tier_evidence["total"], "total"
            )
            also_reported = (
                demoted
                + [dict(a) for a, _ in tier_evidence["alternative"]]
                + also_reported
            )
        else:
            # Summed components only where no total is reported, and
            # only a complete group for one unit+period.
            summed = None
            for group in groups:
                group_entries = []
                complete = True
                for alias in candidates_for(group):
                    rows, fy_rows, present = evidence(alias)
                    if present and rows:
                        reported_ever = True
                    if fy_rows:
                        group_entries.append((alias, fy_rows))
                # One entry per component concept name.
                by_name = {}
                for alias, fy_rows in group_entries:
                    by_name.setdefault(alias["concept"], (alias, fy_rows))
                if len(by_name) != len(group):
                    complete = False
                if not complete:
                    continue
                # Find a unit+period+accession every component
                # reports: components are summed only when they are
                # disjoint stated lines of the same filing, never
                # stitched across filings, periods or units. USD is
                # preferred over a foreign currency, as in resolve.
                periods = None
                for alias, fy_rows in by_name.values():
                    keys = {
                        (
                            unit, row.get("start"), row.get("end"),
                            row.get("accn"),
                        )
                        for unit, row in fy_rows
                        if isinstance(row.get("accn"), str)
                    }
                    periods = keys if periods is None else periods & keys
                if not periods:
                    continue
                period = sorted(
                    periods,
                    key=lambda k: (
                        k[2] or "",
                        -(_unit_rank(k[0], unit_kind) or 0),
                        k[0],
                    ),
                )[-1]
                components = []
                total_value = 0
                conflict = False
                for alias, fy_rows in by_name.values():
                    matching = [
                        row for unit, row in fy_rows
                        if (
                            unit, row.get("start"), row.get("end"),
                            row.get("accn"),
                        ) == period
                    ]
                    values = {row["val"] for row in matching}
                    if len(values) != 1:
                        conflict = True
                        break
                    component_value = next(iter(values))
                    total_value += component_value
                    components.append(
                        _row_provenance(alias, period[0], matching[0])
                    )
                if conflict:
                    ambiguous = True
                    ambiguity_reason = (
                        "conflicting component values for the same "
                        "unit and period; no sum was chosen"
                    )
                    filled_by = [dict(a) for a, _ in by_name.values()]
                    fill_kind = "summed_components"
                    summed = True
                    break
                derived = {
                    "derivation": "summed_components_no_total_reported",
                    "unit": period[0],
                    "start": period[1],
                    "end": period[2],
                    "accession": period[3],
                    "value": total_value,
                    "components": components,
                }
                provenance = {
                    "taxonomy": None,
                    "concept": None,
                    "scope": "summed_components_no_total_reported",
                    "tier": "component",
                    "value": total_value,
                    "unit": period[0],
                    "period_start": period[1],
                    "period_end": period[2],
                    "accession": period[3],
                    "form": components[0]["form"] if components else None,
                    "filed": components[0]["filed"] if components else None,
                    "frame": None,
                    "fy": None,
                    "fp": None,
                }
                value, value_unit = total_value, period[0]
                filled_by = [dict(a) for a, _ in by_name.values()]
                fill_kind = "summed_components"
                summed = True
                break
            if not summed and tier_evidence["alternative"]:
                filled_by, fill_kind, demoted = resolve(
                    tier_evidence["alternative"], "alternative"
                )
                also_reported = demoted + also_reported

        # Cost slot follows the reconciliation selection for the
        # latest annual period: AMBIGUOUS/NOT_REPORTED never fills.
        selection_status = None
        if slot == "cost_of_revenue" and gate and isinstance(
            facts_doc, dict
        ):
            selections = annual_cost_of_revenue_selections(
                facts_doc, cik=facts_doc.get("cik")
            )
            latest_selection = None
            for selection in selections:
                if selection["period"]["end"] == latest_fy["period_end"]:
                    latest_selection = selection
            if latest_selection is not None:
                selection_status = latest_selection["status"]
                if selection_status != "SELECTED":
                    ambiguous = selection_status == "AMBIGUOUS"
                    ambiguity_reason = (
                        "latest annual cost-of-revenue selection is "
                        + selection_status
                        + "; slot does not count as filled"
                    )
                    filled_by = []
                    fill_kind = None
                    value = None
                    value_unit = None
                    provenance = None
                    derived = None
                else:
                    # Reconciliation is the resolution evidence for
                    # competing cost concepts: a SELECTED selection
                    # fills the slot with the selected concept, the
                    # rejected competitors stay in also_reported and
                    # in selections.cost_of_revenue with reasons.
                    chosen = latest_selection["selected"]
                    also_reported = [
                        filler for filler in filled_by
                        if filler["concept"] != chosen["concept"]
                    ] + also_reported
                    filled_by = [{
                        "taxonomy": "us-gaap",
                        "concept": chosen["concept"],
                        "scope": "reconciled_selection",
                        "tier": "total",
                    }]
                    fill_kind = "reconciled_selection"
                    value = chosen["value"]
                    value_unit = latest_selection["unit"]
                    provenance = {
                        "taxonomy": "us-gaap",
                        "concept": chosen["concept"],
                        "scope": "reconciled_selection",
                        "tier": "total",
                        "value": chosen["value"],
                        "unit": value_unit,
                        "period_start": latest_selection["period"]["start"],
                        "period_end": latest_selection["period"]["end"],
                        "accession": chosen["accession"],
                        "form": chosen["form"],
                        "filed": chosen["filed"],
                        "frame": None,
                        "fy": None,
                        "fp": None,
                    }
                    ambiguous = False
                    ambiguity_reason = None

        sole = filled_by[0] if len(filled_by) == 1 and not ambiguous else None
        if ambiguous:
            status = "ambiguous"
            missing_reason = ambiguity_reason
        elif filled_by:
            status = "filled"
            missing_reason = None
        elif (
            slot in FINANCIAL_NA_SLOTS
            and sic_number is not None
            and FINANCIAL_SIC_RANGE[0] <= sic_number <= FINANCIAL_SIC_RANGE[1]
        ):
            status = "not_applicable"
            missing_reason = (
                "financial_issuer_sic_6000_6999_unclassified_"
                "balance_sheet_current_lines_not_applicable"
            )
        elif slot in CONDITIONAL_NA_SLOTS:
            status = "not_applicable"
            missing_reason = (
                "conditional_not_applicable_no_alias_reported_for_"
                "latest_fiscal_year_may_be_none_or_untagged_not_zero"
            )
        else:
            status = "missing"
            missing_reason = (
                "not_reported_in_latest_fiscal_year"
                if reported_ever and gate
                else "no_alias_concept_reported_for_slot"
            )
        result[slot] = {
            "status": status,
            "concept": sole["concept"] if sole else None,
            "taxonomy": sole["taxonomy"] if sole else None,
            "scope": sole["scope"] if sole else None,
            "fill_kind": fill_kind,
            "filled_by": filled_by,
            "also_reported": also_reported,
            "ambiguous": ambiguous,
            "ambiguity_reason": ambiguity_reason,
            "value": value if not ambiguous else None,
            "unit": value_unit if not ambiguous else None,
            "derived": derived,
            "selection_status": selection_status,
            "latest_fiscal_year": latest_fy if gate else None,
            "latest_fy_gate_applied": gate,
            "aliases": [dict(a) for a in aliases],
            "component_groups": [
                [dict(c) for c in group] for group in groups
            ],
            "primary_concept": aliases[0]["concept"],
            "present_without_values": present_without_values,
            "provenance": provenance if not ambiguous else None,
            "unit_mismatched": unit_mismatched,
            "missing_reason": missing_reason,
            "completeness_exempt": bool(spec.get("completeness_exempt")),
        }
    return result


def statement_concept_objects(facts_doc, statement):
    """Verbatim concept objects for every reported alias of a statement.

    Keyed by bare concept name for us-gaap (the historical shape) and
    ``taxonomy:Concept`` for every other taxonomy, so an extension,
    dei or ifrs-full concept can never silently overwrite a us-gaap
    one. Includes also-reported and component concepts: raw evidence
    stays visible even when it did not fill the slot.
    """
    facts = facts_doc.get("facts") if isinstance(facts_doc, dict) else None
    facts_map = facts if isinstance(facts, dict) else {}
    out = {}
    for spec in STATEMENT_SLOTS[statement].values():
        alias_list = list(spec["aliases"]) + [
            c for group in spec.get("component_groups", []) for c in group
        ]
        names = {
            a["concept"] for a in alias_list if a["taxonomy"] == "us-gaap"
        }
        expanded = list(alias_list)
        for taxonomy in sorted(facts_map):
            if taxonomy in ("us-gaap", "ifrs-full", "dei"):
                continue
            concepts = facts_map.get(taxonomy)
            if isinstance(concepts, dict):
                for name in sorted(names & set(concepts)):
                    expanded.append(_alias(name, taxonomy=taxonomy))
        for alias in expanded:
            concepts = facts_map.get(alias["taxonomy"])
            if not isinstance(concepts, dict):
                continue
            concept_doc = concepts.get(alias["concept"])
            if concept_doc is None:
                continue
            key = (
                alias["concept"]
                if alias["taxonomy"] == "us-gaap"
                else alias["taxonomy"] + ":" + alias["concept"]
            )
            out[key] = concept_doc
    return out


def shares_outstanding(facts_doc):
    """Latest dei shares-outstanding input, or explicit null + reason.

    Served as reported evidence (cover-date count); never derived
    from weighted-average shares and never used as a valuation input
    by this package (valuation_eligible stays false).
    """
    facts = facts_doc.get("facts") if isinstance(facts_doc, dict) else None
    facts_map = facts if isinstance(facts, dict) else {}
    for taxonomy, concept in (
        ("dei", "EntityCommonStockSharesOutstanding"),
        ("us-gaap", "CommonStockSharesOutstanding"),
    ):
        concepts = facts_map.get(taxonomy)
        concept_doc = (
            concepts.get(concept) if isinstance(concepts, dict) else None
        )
        rows = [
            (unit, row) for unit, row in _concept_rows(concept_doc)
            if unit == "shares"
        ]
        if not rows:
            continue
        unit, row = max(
            rows,
            key=lambda item: (
                item[1].get("end") or "", item[1].get("filed") or ""
            ),
        )
        return {
            "value": row["val"],
            "unit": unit,
            "taxonomy": taxonomy,
            "concept": concept,
            "period_end": row.get("end"),
            "filed": row.get("filed"),
            "form": row.get("form"),
            "accession": row.get("accn"),
            "missing_reason": None,
        }
    return {
        "value": None,
        "unit": None,
        "taxonomy": None,
        "concept": None,
        "period_end": None,
        "filed": None,
        "form": None,
        "accession": None,
        "missing_reason": "shares_outstanding_not_reported_in_stored_facts",
    }
