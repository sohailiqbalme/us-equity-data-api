"""Slice A: statement aliases, share-class identity, bundle contract.

Synthetic realistic fixtures only (bank-style and industrial-style
concept variants); no issuer-specific logic is exercised or expected.
"""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from us_equity_data_api.api.routes import app
from us_equity_data_api.collectors import market
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors.statement_facts import (
    shares_outstanding,
    statement_slots,
)

KEY = "test-only-key-0123456789abcdefxyz"
ACC = "0000000001-25-000001"


def row(val, start="2024-01-01", end="2024-12-31", form="10-K"):
    out = {
        "val": val, "end": end, "form": form,
        "filed": "2025-02-01", "accn": ACC,
    }
    if start:
        out["start"] = start
    return out


def facts(concepts, cik=1, taxonomy="us-gaap", extra=None):
    doc = {
        "cik": cik,
        "entityName": "Example",
        "facts": {
            taxonomy: {
                name: {"units": {unit: rows}}
                for name, (unit, rows) in concepts.items()
            }
        },
    }
    if extra:
        doc["facts"].update(extra)
    return doc


def usd(*rows):
    return ("USD", list(rows))


class StatementSlotTests(unittest.TestCase):
    def test_bank_style_slots_and_financial_na(self):
        doc = facts(
            {
                "Revenues": usd(row(180_000)),
                "NetIncomeLoss": usd(row(50_000)),
                "EarningsPerShareDiluted": ("USD/shares", [row(20)]),
                "IncomeTaxExpenseBenefit": usd(row(15_000)),
                "InterestExpense": usd(row(90_000)),
                "Assets": usd(row(4_000_000, None)),
                "Liabilities": usd(row(3_600_000, None)),
                "StockholdersEquityIncludingPortionAttributableTo"
                "NoncontrollingInterest": usd(row(400_000, None)),
                "CashAndCashEquivalentsAtCarryingValue": usd(
                    row(300_000, None)
                ),
                "LongTermDebtNoncurrent": usd(row(500_000, None)),
                "RetainedEarningsAccumulatedDeficit": usd(
                    row(200_000, None)
                ),
                "NetCashProvidedByUsedInOperatingActivities": usd(
                    row(-40_000)
                ),
                "PaymentsOfDividendsCommonStock": usd(row(12_000)),
                "PaymentsForRepurchaseOfCommonStock": usd(row(20_000)),
            },
            extra={
                "dei": {
                    "EntityCommonStockSharesOutstanding": {
                        "units": {
                            "shares": [row(2_800, None, "2025-02-01")]
                        }
                    }
                }
            },
        )
        balance = statement_slots(doc, "balance", sic="6021")
        self.assertEqual(balance["current_assets"]["status"],
                         "not_applicable")
        self.assertIn("sic_6000_6999",
                      balance["current_assets"]["missing_reason"])
        self.assertEqual(balance["current_liabilities"]["status"],
                         "not_applicable")
        equity = balance["stockholders_equity"]
        self.assertEqual(equity["status"], "filled")
        self.assertEqual(equity["scope"],
                         "including_noncontrolling_interest")
        debt = balance["long_term_debt"]
        self.assertEqual(debt["concept"], "LongTermDebtNoncurrent")
        self.assertEqual(debt["scope"], "noncurrent_portion")
        self.assertEqual(debt["value"], 500_000)
        shares = balance["shares_outstanding"]
        self.assertEqual(shares["status"], "filled")
        self.assertEqual(shares["taxonomy"], "dei")
        self.assertEqual(shares_outstanding(doc)["value"], 2_800)
        # Non-financial SIC: current lines are missing, not N/A.
        industrial = statement_slots(doc, "balance", sic="3531")
        self.assertEqual(industrial["current_assets"]["status"],
                         "missing")
        income = statement_slots(doc, "income", sic="6021")
        self.assertEqual(income["revenue"]["value"], 180_000)
        # Bank does not report cost/gross/operating/R&D: explicit
        # missing, never invented from components.
        for slot in ("cost_of_revenue", "gross_profit",
                     "operating_income", "research_and_development"):
            self.assertEqual(income[slot]["status"], "missing", slot)
            self.assertTrue(income[slot]["missing_reason"], slot)
        cash = statement_slots(doc, "cash", sic="6021")
        self.assertEqual(cash["dividends_paid"]["status"], "filled")
        self.assertEqual(cash["dividends_paid"]["scope"],
                         "common_stock_portion")

    def test_industrial_style_and_reconciled_cost(self):
        doc = facts({
            "Revenues": usd(row(64_809)),
            "RevenueFromContractWithCustomerExcludingAssessedTax": usd(
                row(60_000)
            ),
            "GrossProfit": usd(row(24_610)),
            "CostOfRevenue": usd(row(40_199)),
            "CostOfGoodsAndServicesSold": usd(row(33)),
            "OperatingIncomeLoss": usd(row(13_072)),
            "NetIncomeLoss": usd(row(10_792)),
            "ResearchAndDevelopmentExpense": usd(row(2_000)),
            "AssetsCurrent": usd(row(50_000, None)),
            "LiabilitiesCurrent": usd(row(35_000, None)),
            "InventoryNet": usd(row(16_000, None)),
            "ReceivablesNetCurrent": usd(row(9_000, None)),
            "LongTermDebtNoncurrent": usd(row(27_000, None)),
        })
        income = statement_slots(doc, "income", sic="3531")
        # Total revenue fills; narrower contract revenue also reported,
        # not a conflict and not chosen.
        revenue = income["revenue"]
        self.assertEqual(revenue["status"], "filled")
        self.assertEqual(revenue["concept"], "Revenues")
        self.assertEqual(
            [a["concept"] for a in revenue["also_reported"]],
            ["RevenueFromContractWithCustomerExcludingAssessedTax"],
        )
        # Competing cost concepts resolved only by reconciliation.
        cost = income["cost_of_revenue"]
        self.assertEqual(cost["status"], "filled")
        self.assertEqual(cost["concept"], "CostOfRevenue")
        self.assertEqual(cost["value"], 40_199)
        self.assertEqual(cost["selection_status"], "SELECTED")
        balance = statement_slots(doc, "balance", sic="3531")
        self.assertEqual(
            balance["accounts_receivable_current"]["concept"],
            "ReceivablesNetCurrent",
        )

    def test_conflicting_aliases_ambiguous_never_picked(self):
        doc = facts({
            "Revenues": usd(row(100)),
            "SalesRevenueNet": usd(row(90)),
            "NetIncomeLoss": usd(row(10)),
        })
        revenue = statement_slots(doc, "income")["revenue"]
        self.assertEqual(revenue["status"], "ambiguous")
        self.assertTrue(revenue["ambiguous"])
        self.assertIsNone(revenue["concept"])
        self.assertIsNone(revenue["value"])
        self.assertEqual(len(revenue["filled_by"]), 2)

    def test_ambiguous_and_not_reported_cost_slot_not_filled(self):
        ambiguous = facts({
            "CostOfRevenue": usd(row(100)),
            "CostOfGoodsAndServicesSold": usd(row(33)),
            "NetIncomeLoss": usd(row(10)),
        })
        cost = statement_slots(ambiguous, "income")["cost_of_revenue"]
        self.assertEqual(cost["status"], "ambiguous")
        self.assertEqual(cost["selection_status"], "AMBIGUOUS")
        self.assertIsNone(cost["value"])
        absent = facts({"NetIncomeLoss": usd(row(10))})
        cost = statement_slots(absent, "income")["cost_of_revenue"]
        self.assertEqual(cost["status"], "missing")
        self.assertIsNone(cost["value"])

    def test_summed_components_only_where_no_total(self):
        bank = facts({
            "InterestIncomeExpenseNet": usd(row(90)),
            "NoninterestIncome": usd(row(80)),
            "NetIncomeLoss": usd(row(50)),
        })
        revenue = statement_slots(bank, "income")["revenue"]
        self.assertEqual(revenue["status"], "filled")
        self.assertEqual(revenue["fill_kind"], "summed_components")
        self.assertEqual(revenue["value"], 170)
        self.assertEqual(
            revenue["derived"]["derivation"],
            "summed_components_no_total_reported",
        )
        self.assertEqual(len(revenue["derived"]["components"]), 2)
        # Total reported: components do not sum or compete.
        with_total = facts({
            "Revenues": usd(row(175)),
            "InterestIncomeExpenseNet": usd(row(90)),
            "NoninterestIncome": usd(row(80)),
            "NetIncomeLoss": usd(row(50)),
        })
        revenue = statement_slots(with_total, "income")["revenue"]
        self.assertEqual(revenue["concept"], "Revenues")
        self.assertEqual(revenue["value"], 175)
        self.assertIsNone(revenue["derived"])
        # One component alone never fills.
        partial = facts({
            "NoninterestIncome": usd(row(80)),
            "NetIncomeLoss": usd(row(50)),
        })
        self.assertEqual(
            statement_slots(partial, "income")["revenue"]["status"],
            "missing",
        )

    def test_latest_fiscal_year_gate(self):
        doc = facts({
            "Revenues": usd(
                row(100, "2023-01-01", "2023-12-31"),
                row(110),
            ),
            "ResearchAndDevelopmentExpense": usd(
                row(5, "2023-01-01", "2023-12-31")
            ),
            "NetIncomeLoss": usd(row(10)),
        })
        income = statement_slots(doc, "income")
        self.assertEqual(income["revenue"]["value"], 110)
        self.assertEqual(
            income["revenue"]["latest_fiscal_year"]["period_end"],
            "2024-12-31",
        )
        stale = income["research_and_development"]
        self.assertEqual(stale["status"], "missing")
        self.assertEqual(
            stale["missing_reason"],
            "not_reported_in_latest_fiscal_year",
        )

    def test_conditional_na_and_extension_and_ifrs(self):
        doc = facts({
            "NetCashProvidedByUsedInOperatingActivities": usd(row(10)),
        })
        cash = statement_slots(doc, "cash")
        for slot in ("dividends_paid", "share_repurchases"):
            self.assertEqual(cash[slot]["status"], "not_applicable")
            self.assertIn("conditional_not_applicable",
                          cash[slot]["missing_reason"])
            self.assertIn("not_zero", cash[slot]["missing_reason"])
        balance = statement_slots(doc, "balance")
        self.assertEqual(balance["long_term_debt"]["status"],
                         "not_applicable")
        # Exact-name extension concept fills with taxonomy recorded.
        ext = facts(
            {"NetIncomeLoss": usd(row(10))},
            extra={
                "example-ext": {
                    "Revenues": {"units": {"USD": [row(100)]}}
                }
            },
        )
        revenue = statement_slots(ext, "income")["revenue"]
        self.assertEqual(revenue["status"], "filled")
        self.assertEqual(revenue["taxonomy"], "example-ext")
        # Invented extension names are not guessed.
        invented = facts(
            {"NetIncomeLoss": usd(row(10))},
            extra={
                "example-ext": {
                    "TotalNetRevenueCustom": {
                        "units": {"USD": [row(100)]}
                    }
                }
            },
        )
        self.assertEqual(
            statement_slots(invented, "income")["revenue"]["status"],
            "missing",
        )
        ifrs = facts(
            {"Revenue": usd(row(100)), "ProfitLoss": usd(row(10))},
            taxonomy="ifrs-full",
        )
        income = statement_slots(ifrs, "income")
        self.assertEqual(income["revenue"]["taxonomy"], "ifrs-full")
        self.assertEqual(income["net_income"]["status"], "filled")


class ShareClassTests(unittest.TestCase):
    def test_security_name_extraction(self):
        cases = {
            "Alphabet Inc. - Class A Common Stock": "A",
            "Alphabet Inc. - Class C Capital Stock": "C",
            "Berkshire Hathaway Inc. - Class B": "B",
            "Meta Platforms, Inc. - Class A Common Stock": "A",
            "Foo Inc. Series A Preferred Stock": "SeriesA",
        }
        for name, expected in cases.items():
            parsed = market.share_class_from_security_name(name)
            self.assertEqual(parsed["share_class"], expected, name)
            self.assertEqual(parsed["share_class_source"],
                             "listings_security_name")
            self.assertTrue(parsed["share_class_evidence"])
        for name in (
            "JPMorgan Chase & Co. Common Stock",
            "Caterpillar, Inc. Common Stock",
            "Multi Class Corp",
            "Classical Music Inc. Common Stock",
            None,
        ):
            parsed = market.share_class_from_security_name(name)
            self.assertIsNone(parsed["share_class"], name)
            self.assertTrue(parsed["share_class_reason"], name)
        ambiguous = market.share_class_from_security_name(
            "Example Corp Class A and Class B Common Stock"
        )
        self.assertIsNone(ambiguous["share_class"])
        self.assertEqual(
            ambiguous["share_class_reason"],
            "multiple_share_classes_stated_in_security_name",
        )

    def test_identity_completeness_exact_rule(self):
        explained = market.identity_completeness({
            "currency": "USD", "exchange_mic": "XNYS",
            "share_class": None,
            "share_class_reason":
                "not_stated_by_source_not_inferred_from_symbol",
        })
        self.assertTrue(explained["identity_complete"])
        self.assertTrue(explained["incomplete_for_valuation"])
        self.assertEqual(explained["valuation_missing_fields"],
                         ["share_class"])
        unexplained = market.identity_completeness({
            "currency": "USD", "exchange_mic": "XNYS",
            "share_class": None,
        })
        self.assertFalse(unexplained["identity_complete"])
        stated = market.identity_completeness({
            "currency": "USD", "exchange_mic": "XNAS",
            "share_class": "A", "share_class_reason": None,
        })
        self.assertTrue(stated["identity_complete"])
        self.assertFalse(stated["incomplete_for_valuation"])
        no_mic = market.identity_completeness({
            "currency": None, "exchange_mic": None,
            "share_class": "A",
            "currency_reason": "not_reported_by_source",
            "exchange_mic_reason": "exchange_not_stated_by_source",
        })
        self.assertFalse(no_mic["identity_complete"])
        self.assertTrue(no_mic["incomplete_for_valuation"])


class ApiSliceATests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        previous = ingest.DB
        self.addCleanup(setattr, ingest, "DB", previous)
        ingest.DB = Path(tmp.name) / "test.sqlite"
        env = patch.dict("os.environ", {"DATA_API_KEY": KEY})
        env.start()
        self.addCleanup(env.stop)
        directory = {
            "fields": ["cik", "ticker", "name", "exchange"],
            "data": [
                [1, "BNK", "Example Bank Corp", "NYSE"],
                [2, "DUAL", "Dual Example Inc.", "Nasdaq"],
            ],
        }
        ingest.save(
            "directory", "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            json.dumps(directory).encode(),
        )
        ingest.save(
            "listings", "nasdaq",
            "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt",
            (
                "Symbol|Security Name|Market Category|Test Issue|"
                "Financial Status|Round Lot Size|ETF|NextShares\n"
                "DUAL|Dual Example Inc. - Class A Common Stock|Q|N|N|"
                "100|N|N\n"
                "File Creation Time: 0102202507:00|||||||\n"
            ).encode(),
        )
        ingest.save(
            "listings", "other",
            "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt",
            (
                "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|"
                "Round Lot Size|Test Issue|NASDAQ Symbol\n"
                "BNK|Example Bank Corp. Common Stock|N|BNK|N|100|N|BNK\n"
                "File Creation Time: 0102202507:00|||||||\n"
            ).encode(),
        )
        submissions = {
            "cik": 1, "name": "Example Bank Corp", "sic": "6021",
            "sicDescription": "National Commercial Banks",
            "tickers": ["BNK"], "exchanges": ["NYSE"],
            "fiscalYearEnd": "1231", "formerNames": [],
            "filings": {
                "recent": {
                    "accessionNumber": [ACC], "form": ["10-K"],
                    "filingDate": ["2025-02-01"],
                    "acceptanceDateTime": ["2025-02-01T12:00:00.000Z"],
                    "primaryDocument": ["bnk-10k.htm"],
                    "reportDate": ["2024-12-31"],
                },
                "files": [],
            },
        }
        ingest.save(
            "submissions", "0000000001",
            "https://data.sec.gov/submissions/CIK0000000001.json",
            json.dumps(submissions).encode(),
        )
        bank_facts = facts(
            {
                "Revenues": usd(row(180_000)),
                "NetIncomeLoss": usd(row(50_000)),
                "Assets": usd(row(4_000_000, None)),
                "Liabilities": usd(row(3_600_000, None)),
                "LongTermDebtNoncurrent": usd(row(500_000, None)),
                "NetCashProvidedByUsedInOperatingActivities": usd(
                    row(-40_000)
                ),
            },
            extra={
                "dei": {
                    "EntityCommonStockSharesOutstanding": {
                        "units": {
                            "shares": [row(2_800, None, "2025-02-01")]
                        }
                    }
                }
            },
        )
        ingest.save(
            "facts", "0000000001",
            "https://data.sec.gov/api/xbrl/companyfacts/"
            "CIK0000000001.json",
            json.dumps(bank_facts).encode(),
        )
        self.client = TestClient(
            app, headers={"Authorization": "Bearer " + KEY}
        )

    def test_listings_share_class_and_bank_identity(self):
        companies = self.client.get("/v1/companies?limit=10").json()
        by_cik = {c["cik"]: c for c in companies["data"]}
        bank = by_cik["0000000001"]
        self.assertTrue(bank["identity_complete"])
        self.assertTrue(bank["incomplete_for_valuation"])
        ticker = bank["tickers"][0]
        self.assertIsNone(ticker["share_class"])
        self.assertTrue(ticker["share_class_reason"])
        dual = by_cik["0000000002"]["tickers"][0]
        self.assertEqual(dual["share_class"], "A")
        self.assertEqual(dual["share_class_source"],
                         "listings_security_name")
        self.assertEqual(dual["share_class_evidence"],
                         "Class A Common Stock")
        self.assertFalse(dual["incomplete_for_valuation"])
        self.assertEqual(dual["instrument_id"], "local:DUAL@XNAS#A")

    def test_statements_slots_na_and_shares(self):
        body = self.client.get(
            "/v1/companies/1/statements/balance"
        ).json()
        self.assertEqual(body["sic"], "6021")
        self.assertEqual(
            body["slots"]["current_assets"]["status"], "not_applicable"
        )
        self.assertEqual(
            body["slots"]["long_term_debt"]["concept"],
            "LongTermDebtNoncurrent",
        )
        self.assertIn("LongTermDebtNoncurrent", body["data"])
        self.assertIn(
            "dei:EntityCommonStockSharesOutstanding", body["data"]
        )
        self.assertEqual(body["shares_outstanding"]["value"], 2_800)
        self.assertNotIn("AssetsCurrent", body["missing"])
        self.assertTrue(body["completeness"]["complete"])
        self.assertFalse(body["slots_complete"])

    def test_bundle_present_stated_truthful_sections(self):
        body = self.client.get("/v1/companies/1/bundle").json()
        self.assertEqual(
            body["sections_present"],
            ["profile", "listings", "facts", "filings", "prices",
             "corporate_actions", "sector_industry", "macro"],
        )
        self.assertTrue(body["completeness_stated"])
        # Bundle complete = present + stated; by-design incomplete
        # sections stay truthfully incomplete, never forced.
        self.assertTrue(body["completeness"]["complete"])
        self.assertFalse(body["data_complete"])
        self.assertIn("sector_industry", body["incomplete_sections"])
        self.assertIn("macro", body["incomplete_sections"])
        sector = body["sections"]["sector_industry"]
        self.assertFalse(sector["completeness"]["complete"])
        self.assertEqual(sector["section_status"], "incomplete")
        self.assertTrue(sector["completeness"]["reason"])
        listings = body["sections"]["listings"]
        self.assertTrue(listings["completeness"]["complete"])
        facts_section = body["sections"]["facts"]["data"]
        self.assertEqual(
            facts_section["shares_outstanding"]["value"], 2_800
        )
        balance = facts_section["statements"]["balance"]
        self.assertIn("current_assets", balance["slots_not_applicable"])
        self.assertIn(
            "LongTermDebtNoncurrent", balance["concepts_present"]
        )
        macro_refs = body["sections"]["macro"]["data"]["references"]
        fed = [r for r in macro_refs
               if r["source_name"] == "Federal Reserve"][0]
        self.assertEqual(fed["applicability"], "not_applicable")


if __name__ == "__main__":
    unittest.main()
