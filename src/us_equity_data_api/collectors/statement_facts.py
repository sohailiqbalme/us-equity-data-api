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
    "cost_of_revenue": (
        "CostOfRevenue",
        "CostOfGoodsAndServicesSold",
        "CostOfGoodsSold",
        "CostOfServices",
        "CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization",
    ),
}
REVENUE_CONCEPTS = (
    "Revenues",
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
    "SalesRevenueNet",
    "RegulatedAndUnregulatedOperatingRevenue",
    "RealEstateRevenueNet",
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
# Fail-closed ambiguity: conflicting values among the filling aliases
# for the same unit and period make the slot ``ambiguous`` -- no single
# concept or value is chosen, every competing concept stays listed.
# A total beside a narrower alternative is normal reporting, not a
# conflict: the total fills, the alternative is ``also_reported``.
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
            ],
            "component_groups": [[
                _comp("InterestIncomeExpenseNet", "net_interest_income"),
                _comp("NoninterestIncome", "noninterest_income"),
            ]],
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
            ],
        },
        "eps_diluted": {
            "aliases": [
                _alias("EarningsPerShareDiluted"),
                _alt("EarningsPerShareBasicAndDiluted", "basic_and_diluted"),
                _alias("DilutedEarningsLossPerShare", taxonomy="ifrs-full"),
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
                _alt("InterestExpenseDebt", "debt_interest"),
                _alt("FinanceCosts", "finance_costs", "ifrs-full"),
            ],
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
        "assets": {"aliases": [
            _alias("Assets"), _alias("Assets", taxonomy="ifrs-full"),
        ]},
        "liabilities": {"aliases": [
            _alias("Liabilities"),
            _alias("Liabilities", taxonomy="ifrs-full"),
        ]},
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
        ]},
        "cash_and_equivalents": {"aliases": [
            _alias("CashAndCashEquivalentsAtCarryingValue"),
            _alt(
                "CashCashEquivalentsRestrictedCashAndRestricted"
                "CashEquivalents",
                "including_restricted_cash",
            ),
            _alt("Cash", "cash_only"),
            _alias("CashAndCashEquivalents", taxonomy="ifrs-full"),
        ]},
        "long_term_debt": {"aliases": [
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
        ]},
        "inventory": {"aliases": [
            _alias("InventoryNet"),
            _alias("Inventories", taxonomy="ifrs-full"),
        ]},
        "accounts_receivable_current": {"aliases": [
            _alias("AccountsReceivableNetCurrent"),
            _alias("ReceivablesNetCurrent"),
            _alias("AccountsNotesAndLoansReceivableNetCurrent"),
            _alias("TradeAndOtherCurrentReceivables", taxonomy="ifrs-full"),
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
            ],
            "component_groups": [[
                _comp("Depreciation", "depreciation_only"),
                _comp("AmortizationOfIntangibleAssets", "amortization_only"),
            ]],
        },
        "dividends_paid": {
            "aliases": [
                _alias("PaymentsOfDividends"),
                _alt(
                    "PaymentsOfDividendsCommonStock", "common_stock_portion"
                ),
                _alias(
                    "DividendsPaidClassifiedAsFinancingActivities",
                    taxonomy="ifrs-full",
                ),
            ],
            "component_groups": [[
                _comp(
                    "PaymentsOfDividendsCommonStock", "common_stock_portion"
                ),
                _comp(
                    "PaymentsOfDividendsPreferredStockAndPreferenceStock",
                    "preferred_stock_portion",
                ),
            ]],
        },
        "share_repurchases": {"aliases": [
            _alias("PaymentsForRepurchaseOfCommonStock"),
            _alt("PaymentsForRepurchaseOfEquity", "equity_repurchases"),
            _alias(
                "PaymentsToAcquireOrRedeemEntitysShares",
                taxonomy="ifrs-full",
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


def _latest_fiscal_year(facts_map, statement):
    """Latest fiscal-year period evidenced by this statement's aliases.

    Income/cash: latest end of an annual-duration (300-400 day) period
    reported on an annual form. Balance: latest instant date reported
    on an annual form. Returns {period_end, start} or None when the
    stored document evidences no annual period (gate then unknown,
    never invented).
    """
    ends = []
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
                end = row.get("end")
                if not isinstance(end, str):
                    continue
                if statement == "balance":
                    if row.get("start") is None:
                        ends.append((end, None))
                else:
                    days = _duration_days(row)
                    if days is not None and 300 <= days <= 400:
                        ends.append((end, row.get("start")))
    if not ends:
        return None
    period_end = max(end for end, _ in ends)
    starts = [start for end, start in ends if end == period_end and start]
    return {
        "period_end": period_end,
        "start": max(starts) if starts else None,
        "basis": (
            "latest annual-form balance-sheet date in stored facts"
            if statement == "balance"
            else "latest annual-duration period on an annual form "
            "in stored facts"
        ),
    }


def _row_in_latest_fy(row, statement, latest_fy):
    if latest_fy is None:
        return False
    if row.get("end") != latest_fy["period_end"]:
        return False
    if statement == "balance":
        return row.get("start") is None
    days = _duration_days(row)
    return days is not None and 300 <= days <= 400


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
            fy_rows = [
                (unit, row) for unit, row in rows
                if not gate or _row_in_latest_fy(row, statement, latest_fy)
            ]
            return rows, fy_rows, True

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

        def resolve(entries, kind):
            """Unambiguous value from filling entries, or ambiguity."""
            nonlocal ambiguous, ambiguity_reason, value, value_unit
            # Conflict = distinct values for same unit+period among
            # the filling aliases. Identical values corroborate.
            by_period = {}
            for alias, fy_rows in entries:
                for unit, row in fy_rows:
                    key = (unit, row.get("start"), row.get("end"))
                    by_period.setdefault(key, set()).add(row["val"])
            if any(len(values) > 1 for values in by_period.values()):
                ambiguous = True
                ambiguity_reason = (
                    "conflicting alias values for the same unit and "
                    "period; no single concept or value was chosen"
                )
                return [dict(a) for a, _ in entries], kind
            # Single value: prefer the latest-FY period, then a
            # deterministic unit order; several periods (comparatives
            # are excluded by the gate for balance/income/cash, but a
            # no-gate slot may carry many) take the latest end.
            best = None
            for alias, fy_rows in entries:
                for unit, row in fy_rows:
                    rank = (row.get("end") or "", row.get("filed") or "")
                    if best is None or rank > best[0]:
                        best = (rank, unit, row["val"])
            if best is not None:
                value_unit, value = best[1], best[2]
            return [dict(a) for a, _ in entries], kind

        if tier_evidence["total"]:
            filled_by, fill_kind = resolve(tier_evidence["total"], "total")
            also_reported = (
                [dict(a) for a, _ in tier_evidence["alternative"]]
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
                # Find a unit+period every component reports once.
                periods = None
                for alias, fy_rows in by_name.values():
                    keys = {
                        (unit, row.get("start"), row.get("end"))
                        for unit, row in fy_rows
                    }
                    periods = keys if periods is None else periods & keys
                if not periods:
                    continue
                period = sorted(
                    periods, key=lambda k: (k[2] or "", k[0])
                )[-1]
                components = []
                total_value = 0
                conflict = False
                for alias, fy_rows in by_name.values():
                    values = {
                        row["val"] for unit, row in fy_rows
                        if (unit, row.get("start"), row.get("end")) == period
                    }
                    if len(values) != 1:
                        conflict = True
                        break
                    component_value = next(iter(values))
                    total_value += component_value
                    components.append({
                        **dict(alias), "value": component_value,
                    })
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
                    "value": total_value,
                    "components": components,
                }
                value, value_unit = total_value, period[0]
                filled_by = [dict(a) for a, _ in by_name.values()]
                fill_kind = "summed_components"
                summed = True
                break
            if not summed and tier_evidence["alternative"]:
                filled_by, fill_kind = resolve(
                    tier_evidence["alternative"], "alternative"
                )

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
        rows = _concept_rows(concept_doc)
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
