"""Round 3 statement slots: sector aliases, latest-FY period choice.

Realistic synthetic Company Facts fixtures only: bank, insurer,
retail, energy, tech and IFRS-filer concept variants, comparative
columns, Q4-vs-FY, 52/53-week years, amendments/restatements, unit
and currency discipline, and same-filing summed components. No
issuer-specific logic is exercised or expected.
"""

import unittest

from us_equity_data_api.collectors.statement_facts import (
    shares_outstanding,
    statement_slots,
)

ACC = "0000000001-25-000001"
ACC2 = "0000000001-25-000002"
ACC3 = "0000000001-26-000003"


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
    """concepts: name -> (unit, rows) or [(unit, rows), ...]."""
    built = {}
    for name, spec in concepts.items():
        pairs = spec if isinstance(spec, list) else [spec]
        built[name] = {"units": {unit: rows for unit, rows in pairs}}
    doc = {
        "cik": cik,
        "entityName": "Example",
        "facts": {taxonomy: built},
    }
    if extra:
        doc["facts"].update(extra)
    return doc


def usd(*rows):
    return ("USD", list(rows))


class SectorAliasTests(unittest.TestCase):
    def test_bank_summed_revenue_and_interest_scopes(self):
        doc = facts({
            "InterestIncomeExpenseNet": usd(row(90_000)),
            "NoninterestIncome": usd(row(80_000)),
            "InterestExpense": usd(row(120_000)),
            "InterestExpenseDeposits": usd(row(70_000)),
            "NetIncomeLoss": usd(row(50_000)),
        })
        income = statement_slots(doc, "income", sic="6021")
        revenue = income["revenue"]
        self.assertEqual(revenue["status"], "filled")
        self.assertEqual(revenue["value"], 170_000)
        self.assertEqual(revenue["derived"]["accession"], ACC)
        self.assertEqual(
            [c["accession"] for c in revenue["derived"]["components"]],
            [ACC, ACC],
        )
        interest = income["interest_expense"]
        self.assertEqual(interest["concept"], "InterestExpense")
        self.assertEqual(
            [a["concept"] for a in interest["also_reported"]],
            ["InterestExpenseDeposits"],
        )
        self.assertEqual(interest["provenance"]["accession"], ACC)
        self.assertEqual(interest["provenance"]["period_end"],
                         "2024-12-31")
        self.assertEqual(interest["provenance"]["unit"], "USD")

    def test_summed_components_never_stitched_across_filings_or_units(self):
        across_filings = facts({
            "InterestIncomeExpenseNet": usd(row(90)),
            "NoninterestIncome": usd(row(80, accn=ACC2)),
            "NetIncomeLoss": usd(row(50)),
        })
        revenue = statement_slots(across_filings, "income")["revenue"]
        self.assertEqual(revenue["status"], "missing")
        self.assertIsNone(revenue["value"])
        across_units = facts({
            "InterestIncomeExpenseNet": usd(row(90)),
            "NoninterestIncome": ("EUR", [row(80)]),
            "NetIncomeLoss": usd(row(50)),
        })
        revenue = statement_slots(across_units, "income")["revenue"]
        self.assertEqual(revenue["status"], "missing")

    def test_insurer_premiums_and_claims_scopes(self):
        doc = facts({
            "PremiumsEarnedNet": usd(row(60_000)),
            "BenefitsLossesAndExpenses": usd(row(48_000)),
            "PolicyholderBenefitsAndClaimsIncurredNet": usd(row(42_000)),
            "NetIncomeLossAvailableToCommonStockholdersBasic": usd(
                row(7_500)
            ),
        }, )
        income = statement_slots(doc, "income", sic="6331")
        revenue = income["revenue"]
        self.assertEqual(revenue["status"], "filled")
        self.assertEqual(revenue["concept"], "PremiumsEarnedNet")
        self.assertEqual(revenue["scope"],
                         "insurance_premiums_earned_net")
        cost = income["cost_of_revenue"]
        self.assertEqual(cost["status"], "filled")
        # Broadest stated alternative fills; narrower claims line is
        # also_reported, not an ambiguity and not relabelled a total.
        self.assertEqual(cost["concept"], "BenefitsLossesAndExpenses")
        self.assertEqual(cost["scope"],
                         "insurance_benefits_losses_and_expenses")
        self.assertIn(
            "PolicyholderBenefitsAndClaimsIncurredNet",
            [a["concept"] for a in cost["also_reported"]],
        )
        net = income["net_income"]
        self.assertEqual(net["scope"], "available_to_common_stockholders")

    def test_retail_cogs_inventory_receivables(self):
        doc = facts({
            "Revenues": usd(row(100_000)),
            "GrossProfit": usd(row(30_000)),
            "CostOfGoodsSold": usd(row(70_000)),
            "InventoryFinishedGoodsNetOfReserves": usd(row(18_000, None)),
            "AccountsReceivableNet": usd(row(4_000, None)),
            "Assets": usd(row(90_000, None)),
        })
        income = statement_slots(doc, "income", sic="5411")
        cost = income["cost_of_revenue"]
        self.assertEqual(cost["status"], "filled")
        self.assertEqual(cost["concept"], "CostOfGoodsSold")
        self.assertEqual(cost["value"], 70_000)
        balance = statement_slots(doc, "balance", sic="5411")
        self.assertEqual(balance["inventory"]["scope"],
                         "finished_goods_only")
        self.assertEqual(
            balance["accounts_receivable_current"]["scope"],
            "receivables_including_noncurrent",
        )

    def test_energy_capex_and_depreciation_only(self):
        doc = facts({
            "Revenues": usd(row(200_000)),
            "NetIncomeLoss": usd(row(20_000)),
            "PaymentsForCapitalImprovements": usd(row(25_000)),
            "Depreciation": usd(row(15_000)),
            "NetCashProvidedByUsedInOperatingActivities": usd(row(40_000)),
        })
        cash = statement_slots(doc, "cash", sic="1311")
        self.assertEqual(cash["capital_expenditures"]["scope"],
                         "capital_improvements")
        dna = cash["depreciation_amortization"]
        self.assertEqual(dna["status"], "filled")
        self.assertEqual(dna["scope"], "depreciation_only")
        depletion = facts({
            "DepreciationDepletionAndAmortization": usd(row(17_000)),
            "NetCashProvidedByUsedInOperatingActivities": usd(row(40_000)),
        })
        dna = statement_slots(depletion, "cash")[
            "depreciation_amortization"
        ]
        self.assertEqual(
            dna["concept"], "DepreciationDepletionAndAmortization"
        )
        self.assertEqual(dna["scope"], "total")

    def test_tech_sbc_never_fills_rd_and_eps_continuing(self):
        doc = facts({
            "Revenues": usd(row(300_000)),
            "ShareBasedCompensation": usd(row(25_000)),
            "ResearchAndDevelopmentExpenseExcludingAcquiredInProcessCost":
                usd(row(40_000)),
            "IncomeLossFromContinuingOperationsPerDilutedShare": (
                "USD/shares", [row(5)]
            ),
            "NetIncomeLoss": usd(row(60_000)),
        })
        income = statement_slots(doc, "income", sic="7372")
        rd = income["research_and_development"]
        self.assertEqual(rd["value"], 40_000)
        self.assertEqual(rd["scope"], "excluding_acquired_in_process_cost")
        eps = income["eps_diluted"]
        self.assertEqual(eps["value"], 5)
        self.assertEqual(eps["unit"], "USD/shares")
        self.assertEqual(
            eps["scope"], "continuing_operations_per_diluted_share"
        )
        # SBC alone is not R&D evidence.
        sbc_only = facts({
            "ShareBasedCompensation": usd(row(25_000)),
            "NetIncomeLoss": usd(row(60_000)),
        })
        self.assertEqual(
            statement_slots(sbc_only, "income")[
                "research_and_development"
            ]["status"],
            "missing",
        )

    def test_ifrs_filer_foreign_currency_labelled_not_converted(self):
        doc = facts(
            {
                "Revenue": ("EUR", [row(100_000, form="20-F")]),
                "CostOfSales": ("EUR", [row(60_000, form="20-F")]),
                "GrossProfit": ("EUR", [row(40_000, form="20-F")]),
                "ProfitLoss": ("EUR", [row(12_000, form="20-F")]),
                "DilutedEarningsLossPerShare": (
                    "EUR/shares", [row(3, form="20-F")]
                ),
                "Assets": ("EUR", [row(500_000, None, form="20-F")]),
                "CashFlowsFromUsedInOperatingActivities": (
                    "EUR", [row(30_000, form="20-F")]
                ),
                "DepreciationAndAmortisationExpense": (
                    "EUR", [row(9_000, form="20-F")]
                ),
            },
            taxonomy="ifrs-full",
        )
        income = statement_slots(doc, "income")
        revenue = income["revenue"]
        self.assertEqual(revenue["status"], "filled")
        self.assertEqual(revenue["taxonomy"], "ifrs-full")
        self.assertEqual(revenue["unit"], "EUR")
        self.assertEqual(revenue["value"], 100_000)
        self.assertEqual(income["eps_diluted"]["unit"], "EUR/shares")
        balance = statement_slots(doc, "balance")
        self.assertEqual(balance["assets"]["unit"], "EUR")
        cash = statement_slots(doc, "cash")
        self.assertEqual(cash["operating_cash_flow"]["value"], 30_000)
        self.assertEqual(
            cash["depreciation_amortization"]["concept"],
            "DepreciationAndAmortisationExpense",
        )

    def test_summed_balance_and_debt_groups(self):
        doc = facts({
            "AssetsCurrent": usd(row(50_000, None)),
            "AssetsNoncurrent": usd(row(150_000, None)),
            "LiabilitiesCurrent": usd(row(40_000, None)),
            "LiabilitiesNoncurrent": usd(row(90_000, None)),
            "LongTermDebtCurrent": usd(row(5_000, None)),
            "LongTermDebtNoncurrent": usd(row(45_000, None)),
        })
        balance = statement_slots(doc, "balance", sic="3531")
        self.assertEqual(balance["assets"]["value"], 200_000)
        self.assertEqual(balance["assets"]["fill_kind"],
                         "summed_components")
        self.assertEqual(balance["liabilities"]["value"], 130_000)
        debt = balance["long_term_debt"]
        self.assertEqual(debt["value"], 50_000)
        self.assertEqual(debt["fill_kind"], "summed_components")

    def test_goods_services_revenue_sum(self):
        doc = facts({
            "SalesRevenueGoodsNet": usd(row(70)),
            "SalesRevenueServicesNet": usd(row(30)),
            "NetIncomeLoss": usd(row(10)),
        })
        revenue = statement_slots(doc, "income")["revenue"]
        self.assertEqual(revenue["value"], 100)
        self.assertEqual(revenue["fill_kind"], "summed_components")


class PeriodSelectionTests(unittest.TestCase):
    def test_comparative_columns_not_mistaken_for_latest(self):
        doc = facts({
            "Revenues": usd(
                row(100, "2023-01-01", "2023-12-31",
                    filed="2024-02-01", accn=ACC2, fy=2023, fp="FY",
                    frame="CY2023"),
                # Comparative column inside the latest filing: same
                # fy/fp as the filing, prior-year period end.
                row(100, "2023-01-01", "2023-12-31",
                    fy=2024, fp="FY", frame="CY2023"),
                row(110, fy=2024, fp="FY", frame="CY2024"),
            ),
            "ResearchAndDevelopmentExpense": usd(
                row(5, "2023-01-01", "2023-12-31", fy=2024, fp="FY",
                    frame="CY2023"),
            ),
            "NetIncomeLoss": usd(row(10, fy=2024, fp="FY")),
        })
        income = statement_slots(doc, "income")
        self.assertEqual(income["revenue"]["value"], 110)
        self.assertEqual(
            income["revenue"]["latest_fiscal_year"]["period_end"],
            "2024-12-31",
        )
        rd = income["research_and_development"]
        self.assertEqual(rd["status"], "missing")
        self.assertEqual(rd["missing_reason"],
                         "not_reported_in_latest_fiscal_year")

    def test_q4_and_ytd_never_fill_annual_slot(self):
        doc = facts({
            "Revenues": usd(
                row(110, fy=2024, fp="FY", frame="CY2024"),
                row(35, "2024-10-01", "2024-12-31", form="10-Q",
                    filed="2025-02-01", accn=ACC2, fy=2024, fp="Q4",
                    frame="CY2024Q4"),
                row(75, "2024-01-01", "2024-09-30", form="10-Q",
                    filed="2024-11-01", accn=ACC3, fy=2024, fp="Q3"),
            ),
            "NetIncomeLoss": usd(row(10)),
        })
        revenue = statement_slots(doc, "income")["revenue"]
        self.assertEqual(revenue["value"], 110)
        self.assertEqual(revenue["provenance"]["form"], "10-K")

    def test_53_week_year(self):
        doc = facts({
            "Revenues": usd(row(110, "2023-12-24", "2024-12-29")),
            "NetIncomeLoss": usd(row(10, "2023-12-24", "2024-12-29")),
            "Assets": usd(row(500, None, "2024-12-29")),
            "Liabilities": usd(row(300, None, "2024-12-29")),
        })
        income = statement_slots(doc, "income")
        self.assertEqual(income["revenue"]["value"], 110)
        self.assertEqual(
            income["revenue"]["latest_fiscal_year"]["start"],
            "2023-12-24",
        )
        balance = statement_slots(doc, "balance")
        self.assertEqual(balance["assets"]["value"], 500)

    def test_amended_and_restated_values_win_by_filed_date(self):
        amended = facts({
            "Revenues": usd(
                row(100),
                row(105, form="10-K/A", filed="2025-03-01", accn=ACC2),
            ),
            "NetIncomeLoss": usd(row(10)),
        })
        revenue = statement_slots(amended, "income")["revenue"]
        self.assertEqual(revenue["value"], 105)
        self.assertEqual(revenue["provenance"]["form"], "10-K/A")
        self.assertEqual(revenue["provenance"]["accession"], ACC2)
        restated = facts({
            "Revenues": usd(
                row(100),
                row(102, filed="2026-02-01", accn=ACC3, fy=2025,
                    fp="FY", frame="CY2024"),
            ),
            "NetIncomeLoss": usd(row(10)),
        })
        revenue = statement_slots(restated, "income")["revenue"]
        self.assertEqual(revenue["value"], 102)
        # Same filed date, distinct values: fail closed.
        tied = facts({
            "Revenues": usd(row(100), row(105, accn=ACC2)),
            "NetIncomeLoss": usd(row(10)),
        })
        revenue = statement_slots(tied, "income")["revenue"]
        self.assertEqual(revenue["status"], "ambiguous")
        self.assertIsNone(revenue["value"])

    def test_transition_period_after_fiscal_year_change(self):
        doc = facts({
            "Revenues": usd(
                row(100, "2023-07-01", "2024-06-30",
                    filed="2024-08-01", accn=ACC2, fy=2024, fp="FY"),
                row(55, "2024-07-01", "2024-12-31", fy=2024, fp="FY"),
            ),
            "NetIncomeLoss": usd(
                row(6, "2024-07-01", "2024-12-31", fy=2024, fp="FY")
            ),
        })
        income = statement_slots(doc, "income")
        # The transition stub ending after the last full year is the
        # latest fiscal year; the prior full year is comparative.
        self.assertEqual(
            income["revenue"]["latest_fiscal_year"]["period_end"],
            "2024-12-31",
        )
        self.assertEqual(income["revenue"]["value"], 55)
        stub_only = facts({
            "Revenues": usd(
                row(55, "2024-07-01", "2024-12-31", fy=2024, fp="FY")
            ),
            "NetIncomeLoss": usd(
                row(6, "2024-07-01", "2024-12-31", fy=2024, fp="FY")
            ),
        })
        income = statement_slots(stub_only, "income")
        self.assertEqual(income["revenue"]["value"], 55)
        self.assertIn(
            "transition",
            income["revenue"]["latest_fiscal_year"]["basis"],
        )

    def test_instant_and_duration_never_cross_fill(self):
        doc = facts({
            "Revenues": usd(row(100, None)),
            "NetIncomeLoss": usd(row(10)),
            "Assets": usd(row(500)),
            "Liabilities": usd(row(300, None)),
        })
        self.assertEqual(
            statement_slots(doc, "income")["revenue"]["status"],
            "missing",
        )
        self.assertEqual(
            statement_slots(doc, "balance")["assets"]["status"],
            "missing",
        )


class UnitDisciplineTests(unittest.TestCase):
    def test_wrong_unit_kind_never_fills(self):
        doc = facts({
            "Revenues": ("shares", [row(100)]),
            "EarningsPerShareDiluted": usd(row(5)),
            "NetIncomeLoss": usd(row(10)),
        }, extra={
            "dei": {
                "EntityCommonStockSharesOutstanding": {
                    "units": {"USD": [row(2_800, None, "2025-02-01")]}
                }
            }
        })
        income = statement_slots(doc, "income")
        revenue = income["revenue"]
        self.assertEqual(revenue["status"], "missing")
        self.assertEqual(
            revenue["unit_mismatched"][0]["units_reported"], ["shares"]
        )
        self.assertEqual(income["eps_diluted"]["status"], "missing")
        self.assertIsNone(shares_outstanding(doc)["value"])

    def test_usd_preferred_foreign_currency_not_mixed(self):
        both = facts({
            "Revenues": [("EUR", [row(90)]), ("USD", [row(100)])],
            "NetIncomeLoss": usd(row(10)),
        })
        revenue = statement_slots(both, "income")["revenue"]
        self.assertEqual(revenue["value"], 100)
        self.assertEqual(revenue["unit"], "USD")
        foreign_only = facts({
            "Revenues": ("EUR", [row(90)]),
            "NetIncomeLoss": ("EUR", [row(10)]),
        })
        revenue = statement_slots(foreign_only, "income")["revenue"]
        self.assertEqual(revenue["value"], 90)
        self.assertEqual(revenue["unit"], "EUR")

    def test_alternative_priority_and_total_conflict_still_ambiguous(self):
        doc = facts({
            "LongTermDebtNoncurrent": usd(row(45_000, None)),
            "DebtNoncurrent": usd(row(50_000, None)),
            "Assets": usd(row(500_000, None)),
        })
        debt = statement_slots(doc, "balance")["long_term_debt"]
        self.assertEqual(debt["status"], "filled")
        self.assertEqual(debt["concept"], "LongTermDebtNoncurrent")
        self.assertIn(
            "DebtNoncurrent",
            [a["concept"] for a in debt["also_reported"]],
        )
        conflict = facts({
            "Revenues": usd(row(100)),
            "SalesRevenueNet": usd(row(90)),
            "NetIncomeLoss": usd(row(10)),
        })
        revenue = statement_slots(conflict, "income")["revenue"]
        self.assertEqual(revenue["status"], "ambiguous")
        self.assertIsNone(revenue["provenance"])


if __name__ == "__main__":
    unittest.main()
