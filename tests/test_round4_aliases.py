"""Round 4 aliases: interest-expense and dividend variants, audit adds.

Synthetic Company Facts fixtures only. Tier contract under test:
totals fill first and conflicting totals fail closed ambiguous;
summed stated components fill only where no total is reported;
a portion (operating/nonoperating interest, common/preferred/
noncontrolling dividends) fills only with its portion scope in
provenance, never relabelled as the total.
"""

import unittest

from us_equity_data_api.collectors.statement_facts import statement_slots

ACC = "0000000001-25-000001"
ACC2 = "0000000001-25-000002"


def row(val, start="2024-01-01", end="2024-12-31", form="10-K",
        filed="2025-02-01", accn=ACC, **extra):
    out = {
        "val": val, "end": end, "form": form,
        "filed": filed, "accn": accn,
    }
    if start:
        out["start"] = start
    out.update(extra)
    return out


def facts(concepts, cik=1, taxonomy="us-gaap", extra=None):
    built = {}
    for name, spec in concepts.items():
        pairs = spec if isinstance(spec, list) else [spec]
        built[name] = {"units": {unit: rows for unit, rows in pairs}}
    doc = {"cik": cik, "entityName": "Example",
           "facts": {taxonomy: built}}
    if extra:
        doc["facts"].update(extra)
    return doc


def usd(*rows):
    return ("USD", list(rows))


def slot(doc, statement, name):
    return statement_slots(doc, statement)[name]


class InterestExpenseAliasTests(unittest.TestCase):
    def test_each_named_variant_fills_with_provenance(self):
        cases = [
            ("InterestExpenseNonoperating",
             "nonoperating_interest_expense"),
            ("InterestExpenseOperating", "operating_interest_expense"),
            ("InterestExpenseDebt", "debt_interest"),
            ("InterestExpenseOther", "other_interest_expense"),
            ("InterestExpenseCapitalLeaseObligations",
             "capital_lease_interest"),
            ("InterestExpenseDeposits", "deposit_interest"),
        ]
        for concept, scope in cases:
            with self.subTest(concept=concept):
                doc = facts({
                    concept: usd(row(7_000)),
                    "NetIncomeLoss": usd(row(10_000)),
                })
                interest = slot(doc, "income", "interest_expense")
                self.assertEqual(interest["status"], "filled")
                self.assertEqual(interest["concept"], concept)
                self.assertEqual(interest["scope"], scope)
                self.assertEqual(interest["value"], 7_000)
                prov = interest["provenance"]
                self.assertEqual(prov["concept"], concept)
                self.assertEqual(prov["taxonomy"], "us-gaap")
                self.assertEqual(prov["scope"], scope)
                self.assertEqual(prov["tier"], "alternative")
                self.assertEqual(prov["accession"], ACC)
                self.assertEqual(prov["period_end"], "2024-12-31")
                self.assertEqual(prov["unit"], "USD")

    def test_operating_plus_nonoperating_sum_to_total(self):
        doc = facts({
            "InterestExpenseOperating": usd(row(30_000)),
            "InterestExpenseNonoperating": usd(row(12_000)),
            "NetIncomeLoss": usd(row(10_000)),
        })
        interest = slot(doc, "income", "interest_expense")
        self.assertEqual(interest["status"], "filled")
        self.assertEqual(interest["fill_kind"], "summed_components")
        self.assertEqual(interest["value"], 42_000)
        self.assertEqual(
            [c["concept"] for c in interest["derived"]["components"]],
            ["InterestExpenseOperating", "InterestExpenseNonoperating"],
        )
        # Components from different filings never sum; the broader
        # stated portion fills scope-labelled instead.
        split = facts({
            "InterestExpenseOperating": usd(row(30_000)),
            "InterestExpenseNonoperating": usd(row(12_000, accn=ACC2)),
            "NetIncomeLoss": usd(row(10_000)),
        })
        interest = slot(split, "income", "interest_expense")
        self.assertEqual(interest["concept"],
                         "InterestExpenseNonoperating")
        self.assertEqual(interest["scope"],
                         "nonoperating_interest_expense")
        self.assertIsNone(interest["derived"])
        self.assertIn(
            "InterestExpenseOperating",
            [a["concept"] for a in interest["also_reported"]],
        )

    def test_primary_total_wins_over_portions(self):
        doc = facts({
            "InterestExpense": usd(row(42_000)),
            "InterestExpenseNonoperating": usd(row(12_000)),
            "InterestExpenseDebt": usd(row(40_000)),
            "NetIncomeLoss": usd(row(10_000)),
        })
        interest = slot(doc, "income", "interest_expense")
        self.assertEqual(interest["concept"], "InterestExpense")
        self.assertEqual(interest["scope"], "total")
        self.assertEqual(interest["value"], 42_000)
        self.assertEqual(
            [a["concept"] for a in interest["also_reported"]],
            ["InterestExpenseNonoperating", "InterestExpenseDebt"],
        )

    def test_conflicting_totals_fail_closed_ambiguous(self):
        doc = facts({
            "InterestExpense": usd(row(42_000)),
            "InterestAndDebtExpense": usd(row(45_000)),
            "InterestExpenseNonoperating": usd(row(12_000)),
            "NetIncomeLoss": usd(row(10_000)),
        })
        interest = slot(doc, "income", "interest_expense")
        self.assertEqual(interest["status"], "ambiguous")
        self.assertTrue(interest["ambiguous"])
        self.assertIsNone(interest["concept"])
        self.assertIsNone(interest["value"])
        self.assertIsNone(interest["provenance"])
        self.assertEqual(
            [a["concept"] for a in interest["filled_by"]],
            ["InterestExpense", "InterestAndDebtExpense"],
        )

    def test_net_interest_never_fills_expense_slot(self):
        doc = facts({
            "InterestIncomeExpenseNet": usd(row(90_000)),
            "NetIncomeLoss": usd(row(10_000)),
        })
        interest = slot(doc, "income", "interest_expense")
        self.assertEqual(interest["status"], "missing")
        self.assertIsNone(interest["value"])

    def test_ifrs_finance_costs_scope_labelled(self):
        doc = facts(
            {
                "FinanceCosts": ("EUR", [row(9_000, form="20-F")]),
                "ProfitLoss": ("EUR", [row(10_000, form="20-F")]),
            },
            taxonomy="ifrs-full",
        )
        interest = slot(doc, "income", "interest_expense")
        self.assertEqual(interest["status"], "filled")
        self.assertEqual(interest["taxonomy"], "ifrs-full")
        self.assertEqual(interest["scope"], "finance_costs")
        self.assertEqual(interest["unit"], "EUR")


class DividendAliasTests(unittest.TestCase):
    def test_each_named_variant_fills_with_provenance(self):
        cases = [
            ("DividendsPaid", "dividends_paid_scope_unspecified"),
            ("CashDividendsPaid",
             "cash_dividends_paid_scope_unspecified"),
            ("PaymentsOfOrdinaryDividends",
             "ordinary_dividends_common_preferred_noncontrolling"),
            ("PaymentsOfDividendsCommonStock", "common_stock_portion"),
            ("PaymentsOfDividendsPreferredStockAndPreferenceStock",
             "preferred_stock_portion"),
            ("PaymentsOfDividendsMinorityInterest",
             "noncontrolling_interest_portion"),
            ("DividendsCash",
             "cash_dividends_declared_including_unpaid"),
        ]
        for concept, scope in cases:
            with self.subTest(concept=concept):
                doc = facts({
                    concept: usd(row(5_000)),
                    "NetCashProvidedByUsedInOperatingActivities":
                        usd(row(20_000)),
                })
                dividends = slot(doc, "cash", "dividends_paid")
                self.assertEqual(dividends["status"], "filled")
                self.assertEqual(dividends["concept"], concept)
                self.assertEqual(dividends["scope"], scope)
                self.assertEqual(dividends["value"], 5_000)
                prov = dividends["provenance"]
                self.assertEqual(prov["concept"], concept)
                self.assertEqual(prov["scope"], scope)
                self.assertEqual(prov["tier"], "alternative")
                self.assertEqual(prov["accession"], ACC)

    def test_extension_dividends_paid_records_taxonomy(self):
        doc = facts(
            {"NetCashProvidedByUsedInOperatingActivities":
             usd(row(20_000))},
            extra={
                "example-ext": {
                    "DividendsPaid": {"units": {"USD": [row(5_000)]}}
                }
            },
        )
        dividends = slot(doc, "cash", "dividends_paid")
        self.assertEqual(dividends["status"], "filled")
        self.assertEqual(dividends["taxonomy"], "example-ext")
        self.assertEqual(dividends["scope"],
                         "dividends_paid_scope_unspecified")
        self.assertEqual(dividends["provenance"]["taxonomy"],
                         "example-ext")

    def test_primary_total_wins_over_portions_and_declared(self):
        doc = facts({
            "PaymentsOfDividends": usd(row(8_000)),
            "PaymentsOfDividendsCommonStock": usd(row(6_000)),
            "PaymentsOfDividendsPreferredStockAndPreferenceStock":
                usd(row(1_500)),
            "PaymentsOfDividendsMinorityInterest": usd(row(500)),
            "DividendsCash": usd(row(9_000)),
            "NetCashProvidedByUsedInOperatingActivities":
                usd(row(20_000)),
        })
        dividends = slot(doc, "cash", "dividends_paid")
        self.assertEqual(dividends["concept"], "PaymentsOfDividends")
        self.assertEqual(dividends["scope"], "total")
        self.assertEqual(dividends["value"], 8_000)
        self.assertIsNone(dividends["derived"])

    def test_common_preferred_minority_sum_not_conflated(self):
        doc = facts({
            "PaymentsOfDividendsCommonStock": usd(row(6_000)),
            "PaymentsOfDividendsPreferredStockAndPreferenceStock":
                usd(row(1_500)),
            "PaymentsOfDividendsMinorityInterest": usd(row(500)),
            "NetCashProvidedByUsedInOperatingActivities":
                usd(row(20_000)),
        })
        dividends = slot(doc, "cash", "dividends_paid")
        self.assertEqual(dividends["fill_kind"], "summed_components")
        self.assertEqual(dividends["value"], 8_000)
        self.assertEqual(
            [c["scope"] for c in dividends["derived"]["components"]],
            ["common_stock_portion", "preferred_stock_portion",
             "noncontrolling_interest_portion"],
        )
        # Without the minority portion, common + preferred still sum
        # rather than the common portion alone posing as the total.
        pair = facts({
            "PaymentsOfDividendsCommonStock": usd(row(6_000)),
            "PaymentsOfDividendsPreferredStockAndPreferenceStock":
                usd(row(1_500)),
            "NetCashProvidedByUsedInOperatingActivities":
                usd(row(20_000)),
        })
        dividends = slot(pair, "cash", "dividends_paid")
        self.assertEqual(dividends["fill_kind"], "summed_components")
        self.assertEqual(dividends["value"], 7_500)

    def test_preferred_and_minority_never_pose_as_common_or_total(self):
        doc = facts({
            "PaymentsOfDividendsPreferredStockAndPreferenceStock":
                usd(row(1_500)),
            "PaymentsOfDividendsMinorityInterest": usd(row(500)),
            "NetCashProvidedByUsedInOperatingActivities":
                usd(row(20_000)),
        })
        dividends = slot(doc, "cash", "dividends_paid")
        self.assertEqual(
            dividends["concept"],
            "PaymentsOfDividendsPreferredStockAndPreferenceStock",
        )
        self.assertEqual(dividends["scope"], "preferred_stock_portion")
        self.assertEqual(dividends["value"], 1_500)
        self.assertIn(
            "PaymentsOfDividendsMinorityInterest",
            [a["concept"] for a in dividends["also_reported"]],
        )

    def test_paid_concepts_win_over_declared_dividends_cash(self):
        doc = facts({
            "PaymentsOfDividendsCommonStock": usd(row(6_000)),
            "DividendsCash": usd(row(9_000)),
            "NetCashProvidedByUsedInOperatingActivities":
                usd(row(20_000)),
        })
        dividends = slot(doc, "cash", "dividends_paid")
        self.assertEqual(dividends["concept"],
                         "PaymentsOfDividendsCommonStock")
        self.assertEqual(dividends["value"], 6_000)

    def test_conflicting_totals_fail_closed_ambiguous(self):
        doc = facts(
            {
                "PaymentsOfDividends": usd(row(8_000)),
                "NetCashProvidedByUsedInOperatingActivities":
                    usd(row(20_000)),
            },
            extra={
                "ifrs-full": {
                    "DividendsPaidClassifiedAsFinancingActivities": {
                        "units": {"USD": [row(7_000)]}
                    }
                }
            },
        )
        dividends = slot(doc, "cash", "dividends_paid")
        self.assertEqual(dividends["status"], "ambiguous")
        self.assertIsNone(dividends["value"])
        self.assertIsNone(dividends["provenance"])

    def test_ifrs_dividend_variants(self):
        financing = facts(
            {
                "DividendsPaidClassifiedAsFinancingActivities":
                    ("EUR", [row(5_000, form="20-F")]),
                "CashFlowsFromUsedInOperatingActivities":
                    ("EUR", [row(20_000, form="20-F")]),
            },
            taxonomy="ifrs-full",
        )
        dividends = slot(financing, "cash", "dividends_paid")
        self.assertEqual(dividends["status"], "filled")
        self.assertEqual(dividends["scope"], "total")
        self.assertEqual(dividends["taxonomy"], "ifrs-full")
        self.assertEqual(dividends["unit"], "EUR")
        operating = facts(
            {
                "DividendsPaidClassifiedAsOperatingActivities":
                    ("EUR", [row(5_000, form="20-F")]),
                "CashFlowsFromUsedInOperatingActivities":
                    ("EUR", [row(20_000, form="20-F")]),
            },
            taxonomy="ifrs-full",
        )
        dividends = slot(operating, "cash", "dividends_paid")
        self.assertEqual(dividends["scope"],
                         "classified_as_operating_activities")
        plain = facts(
            {
                "DividendsPaid": ("EUR", [row(5_000, form="20-F")]),
                "CashFlowsFromUsedInOperatingActivities":
                    ("EUR", [row(20_000, form="20-F")]),
            },
            taxonomy="ifrs-full",
        )
        dividends = slot(plain, "cash", "dividends_paid")
        self.assertEqual(dividends["concept"], "DividendsPaid")
        self.assertEqual(dividends["taxonomy"], "ifrs-full")
        self.assertEqual(dividends["scope"],
                         "dividends_paid_scope_unspecified")


class AuditAliasTests(unittest.TestCase):
    def test_net_income_diluted_adjusted_alternative(self):
        doc = facts({
            "NetIncomeLossAvailableToCommonStockholdersDiluted":
                usd(row(9_500)),
            "Revenues": usd(row(100_000)),
        })
        net = slot(doc, "income", "net_income")
        self.assertEqual(net["status"], "filled")
        self.assertEqual(
            net["scope"],
            "available_to_common_stockholders_diluted_adjusted",
        )
        # Basic available-to-common ranks above the diluted-adjusted
        # numerator; the primary total ranks above both.
        both = facts({
            "NetIncomeLossAvailableToCommonStockholdersBasic":
                usd(row(9_000)),
            "NetIncomeLossAvailableToCommonStockholdersDiluted":
                usd(row(9_500)),
            "Revenues": usd(row(100_000)),
        })
        self.assertEqual(
            slot(both, "income", "net_income")["value"], 9_000
        )

    def test_cash_and_debt_audit_aliases(self):
        doc = facts({
            "CashAndCashEquivalentsAtCarryingValueIncluding"
            "DiscontinuedOperations": usd(row(30_000, None)),
            "DebtAndCapitalLeaseObligations": usd(row(80_000, None)),
            "Assets": usd(row(500_000, None)),
        })
        balance = statement_slots(doc, "balance")
        cash = balance["cash_and_equivalents"]
        self.assertEqual(cash["scope"],
                         "including_discontinued_operations")
        debt = balance["long_term_debt"]
        self.assertEqual(
            debt["scope"],
            "all_debt_including_shortterm_and_capital_leases",
        )
        bank_cash = facts({
            "CashAndDueFromBanks": usd(row(25_000, None)),
            "Assets": usd(row(500_000, None)),
        })
        self.assertEqual(
            slot(bank_cash, "balance", "cash_and_equivalents")["scope"],
            "cash_and_due_from_banks",
        )
        ifrs_debt = facts(
            {
                "Borrowings": ("EUR", [row(80_000, None, form="20-F")]),
                "Assets": ("EUR", [row(500_000, None, form="20-F")]),
            },
            taxonomy="ifrs-full",
        )
        debt = slot(ifrs_debt, "balance", "long_term_debt")
        self.assertEqual(debt["taxonomy"], "ifrs-full")
        self.assertEqual(debt["scope"],
                         "borrowings_including_current_portion")

    def test_capex_other_variants(self):
        for concept, scope in [
            ("PaymentsToAcquireOtherPropertyPlantAndEquipment",
             "other_property_plant_and_equipment"),
            ("PaymentsToAcquireOtherProductiveAssets",
             "other_productive_assets"),
        ]:
            with self.subTest(concept=concept):
                doc = facts({
                    concept: usd(row(15_000)),
                    "NetCashProvidedByUsedInOperatingActivities":
                        usd(row(20_000)),
                })
                capex = slot(doc, "cash", "capital_expenditures")
                self.assertEqual(capex["status"], "filled")
                self.assertEqual(capex["concept"], concept)
                self.assertEqual(capex["scope"], scope)
                self.assertEqual(capex["provenance"]["concept"],
                                 concept)

    def test_inexact_concepts_never_fill(self):
        # Basic EPS is not diluted EPS; issued shares are not shares
        # outstanding; the NCI share of profit is not net income.
        doc = facts({
            "EarningsPerShareBasic": ("USD/shares", [row(5)]),
            "CommonStockSharesIssued": ("shares", [row(1_000, None)]),
            "NetIncomeLossAttributableToNoncontrollingInterest":
                usd(row(500)),
            "Revenues": usd(row(100_000)),
            "Assets": usd(row(500_000, None)),
        })
        income = statement_slots(doc, "income")
        self.assertEqual(income["eps_diluted"]["status"], "missing")
        self.assertEqual(income["net_income"]["status"], "missing")
        balance = statement_slots(doc, "balance")
        self.assertEqual(balance["shares_outstanding"]["status"],
                         "missing")


if __name__ == "__main__":
    unittest.main()
