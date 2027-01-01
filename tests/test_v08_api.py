"""Slice A contract tests: identity join, CIK-first routes, directory,
bundle. All fixtures synthetic; no network.

Academic scope contract: usage_scope=academic, live_use_allowed and
valuation_eligible always false, no production claim.
"""

import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

import us_equity_data_api.api.routes as api
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.api import provenance
from us_equity_data_api.api.routes import app

KEY = "test-only-key-0123456789abcdefxyz"
CIK1 = "0000000001"
ACC_1 = "0000000001-25-000001"

DIRECTORY = {
    "fields": ["cik", "ticker", "name", "exchange"],
    "data": [
        [1, "ABC", "Example Corp", "Nasdaq"],
        [2, "XYZ", "Other Corp", "NYSE"],
        [3, "DUAL", "Dual Listed Corp", "Nasdaq"],
        [4, "AMB", "Ambiguous One", "Nasdaq"],
        [5, "AMB", "Ambiguous Two", "NYSE"],
        [6, "MUL1", "Multi Class Corp", "Nasdaq"],
        [6, "MUL2", "Multi Class Corp", "Nasdaq"],
        [7, "NOEX", "No Exchange Corp", None],
    ],
}

NASDAQ_LISTINGS = (
    "Symbol|Security Name|Market Category|Test Issue|Financial "
    "Status|Round Lot Size|ETF|NextShares\n"
    "ABC|Example Corp|Q|N|N|100|N|N\n"
    "DUAL|Dual Listed Corp|Q|N|N|100|N|N\n"
    "MUL1|Multi Class Corp|Q|N|N|100|N|N\n"
    "MUL2|Multi Class Corp|Q|N|N|100|N|N\n"
    "File Creation Time: 0102202507:00|||||||\n"
).encode()

OTHER_LISTINGS = (
    "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot "
    "Size|Test Issue|NASDAQ Symbol\n"
    "XYZ|Other Corp|N|XYZ|N|100|N|XYZ\n"
    "DUAL|Dual Listed Corp|N|DUAL|N|100|N|DUAL\n"
    "File Creation Time: 0102202507:00|||||||\n"
).encode()


def filing_table(rows):
    columns = [
        "accessionNumber", "form", "filingDate", "acceptanceDateTime",
        "primaryDocument", "reportDate", "items", "size",
        "isXBRL", "isInlineXBRL",
    ]
    return {c: [r.get(c) for r in rows] for c in columns}


class V08Base(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        previous = ingest.DB
        self.addCleanup(setattr, ingest, "DB", previous)
        ingest.DB = self.tmp / "test.sqlite"
        env = patch.dict("os.environ", {"DATA_API_KEY": KEY})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("MASSIVE_DISPLAY_AUTHORIZED", None)
        api._reset_limits()
        self.addCleanup(api._reset_limits)
        ingest.save(
            "directory", "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            json.dumps(DIRECTORY).encode(),
        )
        ingest.save(
            "listings", "nasdaq",
            "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt",
            NASDAQ_LISTINGS,
        )
        ingest.save(
            "listings", "other",
            "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt",
            OTHER_LISTINGS,
        )
        submissions = {
            "cik": 1,
            "name": "Example Corp",
            "sic": "7372",
            "sicDescription": "Services-Prepackaged Software",
            "tickers": ["ABC"],
            "exchanges": ["Nasdaq"],
            "fiscalYearEnd": "1231",
            "formerNames": [],
            "filings": {
                "recent": filing_table([
                    {
                        "accessionNumber": ACC_1, "form": "10-K",
                        "filingDate": "2025-02-01",
                        "acceptanceDateTime": "2025-02-01T12:00:00.000Z",
                        "primaryDocument": "abc-10k.htm",
                        "reportDate": "2024-12-31",
                    },
                    {
                        "accessionNumber": "0000000001-25-000002",
                        "form": "8-K", "filingDate": "2025-03-01",
                        "acceptanceDateTime": "2025-03-01T09:30:00.000Z",
                        "primaryDocument": "abc-8k.htm",
                        "reportDate": "2025-03-01",
                    },
                ]),
                "files": [],
            },
        }
        ingest.save(
            "submissions", CIK1,
            "https://data.sec.gov/submissions/CIK0000000001.json",
            json.dumps(submissions).encode(),
        )
        facts = {
            "cik": 1,
            "entityName": "Example Corp",
            "facts": {
                "us-gaap": {
                    "Assets": {"units": {"USD": [
                        {"val": 10, "end": "2024-12-31",
                         "filed": "2025-02-01", "accn": ACC_1},
                    ]}},
                    "Revenues": {"units": {"USD": [
                        {"val": 5, "end": "2024-12-31",
                         "filed": "2025-02-01", "accn": ACC_1},
                    ]}},
                }
            },
        }
        ingest.save(
            "facts", CIK1,
            "https://data.sec.gov/api/xbrl/companyfacts/CIK0000000001.json",
            json.dumps(facts).encode(),
        )
        ingest.save(
            "macro", "cpi",
            "https://api.bls.gov/publicAPI/v2/timeseries/data/CUUR0000SA0",
            json.dumps({
                "status": "REQUEST_SUCCEEDED",
                "Results": {"series": [{
                    "seriesID": "CUUR0000SA0",
                    "data": [{
                        "year": "2025", "period": "M01",
                        "periodName": "January", "value": "315.0",
                    }],
                }]},
            }).encode(),
        )
        ingest.save(
            "treasury", "2025",
            "https://home.treasury.gov/resource-center/data-chart-center/"
            "interest-rates/pages/xml"
            "?data=daily_treasury_yield_curve&field_tdr_date_value=2025",
            b"<feed><entry><content><properties>"
            b"<NEW_DATE>2025-01-02</NEW_DATE>"
            b"<BC_3MONTH>4.2</BC_3MONTH><BC_10YEAR>4.5</BC_10YEAR>"
            b"</properties></content></entry></feed>",
        )
        self.client = TestClient(
            app, headers={"Authorization": "Bearer " + KEY}
        )
        self.anon = TestClient(app)

    def assert_envelope(self, body):
        for field in (
            "source_url", "sources", "retrieved_at", "freshness",
            "completeness", "content_sha256", "missing_reason",
            "source_last_available", "usage_scope",
            "usage_scopes_allowed", "display_rights",
            "valuation_eligible", "live_use_allowed", "usage_boundary",
        ):
            self.assertIn(field, body, field)
        self.assertEqual(body["usage_scope"], "academic")
        self.assertFalse(body["valuation_eligible"])
        self.assertFalse(body["live_use_allowed"])
        self.assertIn("status", body["freshness"])
        self.assertIn("complete", body["completeness"])

    def fake_observations(self, rows, complete=True):
        def fake(symbol, kind, start, end, provider, limit=None, offset=0):
            page = rows[offset:offset + limit] if limit else rows[offset:]
            return page, len(rows), {
                "complete": complete,
                "incomplete_partitions": (
                    [] if complete else [{
                        "provider": "archive", "kind": kind,
                        "partition": f"{symbol}-2025", "rejected": 1,
                        "reason": "partition_incomplete",
                    }]
                ),
                "providers_included": provenance.providers_included(provider),
            }
        return fake

    def price_row(self, symbol="ABC", **overrides):
        row = {
            "provider": "archive",
            "symbol": symbol,
            "date": "2025-01-02",
            "open": "10", "high": "11", "low": "9", "close": "10.5",
            "volume": 240, "basis": "raw",
            "source": "https://example.org/prices.json",
            "retrieved_at": "2025-01-03T00:00:00+00:00",
            "digest": "a" * 64,
        }
        row.update(overrides)
        return row

    def get_prices(self, url, rows, complete=True):
        market.ensure_schema().close()
        with patch.object(
            api, "all_observations",
            self.fake_observations(rows, complete),
        ):
            return self.client.get(url)


class IdentityJoinTests(V08Base):
    def test_price_row_enriched_from_directory_and_listings(self):
        response = self.get_prices(
            "/v1/stocks/ABC/market/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31",
            [self.price_row()],
        )
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assert_envelope(body)
        self.assertEqual(body["cik"], CIK1)
        self.assertEqual(body["instrument_id"], "local:ABC@XNAS#UNKNOWN")
        sources = body["identity_provenance"]["sources"]
        self.assertTrue(any("sec.gov" in s for s in sources))
        self.assertTrue(any("nasdaqtrader.com" in s for s in sources))
        row = body["data"][0]
        self.assertEqual(row["currency"], "USD")
        self.assertEqual(row["exchange_mic"], "XNAS")
        self.assertEqual(row["instrument_id"], "local:ABC@XNAS#UNKNOWN")
        self.assertEqual(row["cik"], CIK1)
        # Share class is not stated by either source: null + reason,
        # never inferred from the symbol. Academic identity is
        # complete (currency+MIC stated, class explicitly unstated);
        # valuation identity stays incomplete.
        self.assertIsNone(row["share_class"])
        self.assertTrue(row["share_class_reason"])
        self.assertTrue(row["identity_complete"])
        self.assertTrue(row["incomplete_for_valuation"])
        self.assertEqual(row["valuation_missing_fields"], ["share_class"])
        self.assertIn("share_class", row["identity_missing_reason"])
        self.assertEqual(body["identity_incomplete_count"], 0)

    def test_unenrichable_and_unknown_rows_flagged_not_relabelled(self):
        response = self.get_prices(
            "/v1/stocks/NOEX/market/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31",
            [self.price_row("NOEX")],
        )
        self.assertEqual(response.status_code, 200, response.text)
        row = response.json()["data"][0]
        self.assertIsNone(row["currency"])
        self.assertTrue(row["currency_missing_reason"])
        self.assertIsNone(row["exchange_mic"])
        self.assertTrue(row["exchange_mic_missing_reason"])
        self.assertIsNone(row["instrument_id"])
        self.assertTrue(row["instrument_id_missing_reason"])
        self.assertEqual(row["cik"], "0000000007")
        self.assertFalse(row["identity_complete"])
        self.assertTrue(row["missing_reason"])

        response = self.get_prices(
            "/v1/stocks/ZZZZ/market/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31",
            [self.price_row("ZZZZ")],
        )
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertIsNone(body["cik"])
        row = body["data"][0]
        self.assertIsNone(row["cik"])
        self.assertTrue(row["cik_missing_reason"])
        self.assertFalse(row["identity_complete"])

    def test_stated_identity_never_relabelled_conflict_recorded(self):
        response = self.get_prices(
            "/v1/stocks/ABC/market/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31",
            [self.price_row(currency="EUR", exchange_mic="XNYS")],
        )
        self.assertEqual(response.status_code, 200, response.text)
        row = response.json()["data"][0]
        self.assertEqual(row["currency"], "EUR")
        self.assertEqual(row["exchange_mic"], "XNYS")
        self.assertEqual(row["cik"], CIK1)
        conflicts = {c["field"] for c in row.get("identity_conflicts", [])}
        self.assertIn("currency", conflicts)
        self.assertIn("exchange_mic", conflicts)

    def test_share_class_from_listing_completes_identity(self):
        index = {
            "by_ticker": {"ABC": [{
                "ticker": "ABC", "cik": CIK1, "name": "Example Corp",
                "exchange": "Nasdaq", "currency": None,
                "share_class": None,
                "source": "https://www.sec.gov/x", "dataset": "directory:US",
            }]},
            "by_cik": {},
            "listings_by_symbol": {"ABC": [{
                "ticker": "ABC", "cik": None, "name": "Example Corp",
                "exchange": "Q", "currency": "USD", "share_class": "A",
                "etf": False,
                "source": "https://www.nasdaqtrader.com/x",
                "dataset": "listings:nasdaq",
            }]},
            "missing": {},
            "provenance": {"sources": [], "missing": {}},
        }
        row = api._enrich_price_row(self.price_row(), index)
        self.assertEqual(row["share_class"], "A")
        self.assertEqual(row["instrument_id"], "local:ABC@XNAS#A")
        self.assertTrue(row["identity_complete"])
        self.assertFalse(row["incomplete_for_valuation"])
        self.assertIsNone(row["identity_missing_reason"])

    def test_dataset_prices_enriched(self):
        ingest.save(
            "prices", "ABC", "https://example.org/prices.csv",
            b"symbol,currency,date,open,high,low,close,volume\n"
            b"ABC,USD,2025-01-02,10,11,9,10.5,240\n",
        )
        body = self.client.get("/v1/data/prices/ABC").json()
        self.assert_envelope(body)
        row = body["data"][0]
        self.assertEqual(row["exchange_mic"], "XNAS")
        self.assertEqual(row["cik"], CIK1)
        self.assertEqual(row["instrument_id"], "local:ABC@XNAS#UNKNOWN")
        self.assertIn("identity_provenance", body)


class AmbiguityTests(V08Base):
    def test_dual_listed_symbol_409_with_candidates(self):
        for url in (
            "/v1/issuers/DUAL",
            "/v1/issuers/DUAL/facts",
            "/v1/stocks/DUAL/market/prices?provider=archive",
            "/v1/stocks/DUAL/corporate-actions?provider=archive",
        ):
            market.ensure_schema().close()
            response = self.client.get(url)
            self.assertEqual(response.status_code, 409, url)
            detail = response.json()["detail"]
            self.assertEqual(detail["code"], "AMBIGUOUS_SYMBOL")
            mics = {c["exchange_mic"] for c in detail["candidates"]}
            self.assertEqual(mics, {"XNAS", "XNYS"})
            self.assertTrue(
                all(c["cik"] == "0000000003" for c in detail["candidates"])
            )

    def test_same_ticker_two_ciks_409_with_candidates(self):
        response = self.client.get("/v1/issuers/AMB/filings")
        self.assertEqual(response.status_code, 409)
        detail = response.json()["detail"]
        self.assertEqual(detail["code"], "AMBIGUOUS_SYMBOL")
        ciks = {c["cik"] for c in detail["candidates"]}
        self.assertEqual(ciks, {"0000000004", "0000000005"})

    def test_share_class_ambiguity_from_stored_data(self):
        index = {
            "by_ticker": {"ABC": [{
                "ticker": "ABC", "cik": CIK1, "name": "Example Corp",
                "exchange": "Nasdaq", "currency": None,
                "share_class": None,
                "source": "https://www.sec.gov/x", "dataset": "directory:US",
            }]},
            "by_cik": {},
            "listings_by_symbol": {"ABC": [
                {
                    "ticker": "ABC", "cik": None, "name": "Example A",
                    "exchange": "Q", "currency": "USD", "share_class": "A",
                    "etf": False, "source": "https://www.nasdaqtrader.com/x",
                    "dataset": "listings:nasdaq",
                },
                {
                    "ticker": "ABC", "cik": None, "name": "Example B",
                    "exchange": "Q", "currency": "USD", "share_class": "B",
                    "etf": False, "source": "https://www.nasdaqtrader.com/x",
                    "dataset": "listings:nasdaq",
                },
            ]},
            "missing": {},
            "provenance": {"sources": [], "missing": {}},
        }
        with self.assertRaises(Exception) as caught:
            api._resolve_symbol("ABC", index)
        detail = caught.exception.detail
        self.assertEqual(caught.exception.status_code, 409)
        classes = {c["share_class"] for c in detail["candidates"]}
        self.assertEqual(classes, {"A", "B"})

    def test_unknown_symbol_404_and_symbol_identity_fields(self):
        response = self.client.get("/v1/issuers/ZZZZ")
        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.json()["detail"]["code"], "UNKNOWN_SYMBOL")
        for url in (
            "/v1/issuers/ABC",
            "/v1/issuers/ABC/facts",
            "/v1/issuers/ABC/submissions",
            "/v1/issuers/ABC/filings",
            "/v1/stocks/ABC/statements/balance",
            "/v1/issuers/ABC/evidence/Assets",
        ):
            response = self.client.get(url)
            self.assertEqual(response.status_code, 200, url)
            body = response.json()
            self.assert_envelope(body)
            self.assertEqual(body["cik"], CIK1, url)
            self.assertEqual(
                body["instrument_id"], "local:ABC@XNAS#UNKNOWN", url
            )
            self.assertIn("identity_provenance", body, url)


class CikRouteTests(V08Base):
    def test_cik_profile_facts_submissions_mirror_symbol_routes(self):
        for url in (
            "/v1/companies/1/profile",
            "/v1/companies/0000000001/facts",
            "/v1/companies/1/facts?concept=Assets",
            "/v1/companies/1/submissions",
            "/v1/companies/1/statements/balance",
        ):
            response = self.client.get(url)
            self.assertEqual(response.status_code, 200, url)
            body = response.json()
            self.assert_envelope(body)
            self.assertEqual(body["cik"], CIK1, url)
            self.assertEqual(
                body["instrument_id"], "local:ABC@XNAS#UNKNOWN", url
            )
        profile = self.client.get("/v1/companies/1/profile").json()
        self.assertEqual(profile["data"]["name"], "Example Corp")
        self.assertEqual(profile["tickers"], ["ABC"])

    def test_cik_honest_404_and_422(self):
        for url in (
            "/v1/companies/9999999999/profile",
            "/v1/companies/9999999999/facts",
            "/v1/companies/9999999999/submissions",
            "/v1/companies/9999999999/prices?provider=archive",
            "/v1/companies/9999999999/bundle",
        ):
            response = self.client.get(url)
            self.assertEqual(response.status_code, 404, url)
        for url in (
            "/v1/companies/0/profile",
            "/v1/companies/abc/facts",
            "/v1/companies/12345678901/submissions",
            "/v1/companies/0/prices?provider=archive",
            "/v1/companies/0/bundle",
        ):
            self.assertEqual(self.client.get(url).status_code, 422, url)
        self.assertEqual(
            self.anon.get("/v1/companies/1/profile").status_code, 401
        )

    def test_cik_prices_pinning_incomplete_and_identity(self):
        market.ensure_schema().close()
        self.assertEqual(
            self.client.get("/v1/companies/1/prices").status_code, 422
        )
        response = self.get_prices(
            "/v1/companies/1/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31",
            [self.price_row()],
        )
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assert_envelope(body)
        self.assertEqual(body["cik"], CIK1)
        self.assertEqual(body["symbol"], "ABC")
        self.assertEqual(body["data"][0]["exchange_mic"], "XNAS")
        self.assertEqual(body["data"][0]["cik"], CIK1)

        rejected = self.get_prices(
            "/v1/companies/1/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31",
            [self.price_row()],
            complete=False,
        )
        self.assertEqual(rejected.status_code, 409)
        self.assertEqual(
            rejected.json()["detail"]["code"], "INCOMPLETE_PARTITIONS"
        )
        served = self.get_prices(
            "/v1/companies/1/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31&include_incomplete=true",
            [self.price_row()],
            complete=False,
        )
        self.assertEqual(served.status_code, 200)
        self.assertFalse(served.json()["complete"])

    def test_cik_prices_multi_instrument_selector(self):
        market.ensure_schema().close()
        response = self.client.get(
            "/v1/companies/6/prices?provider=archive"
        )
        self.assertEqual(response.status_code, 409)
        detail = response.json()["detail"]
        self.assertEqual(detail["code"], "AMBIGUOUS_INSTRUMENT")
        symbols = {c["symbol"] for c in detail["candidates"]}
        self.assertEqual(symbols, {"MUL1", "MUL2"})

        response = self.get_prices(
            "/v1/companies/6/prices?provider=archive&symbol=MUL1"
            "&start=2025-01-01&end=2025-01-31",
            [self.price_row("MUL1")],
        )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["symbol"], "MUL1")
        self.assertEqual(response.json()["cik"], "0000000006")

        response = self.get_prices(
            "/v1/companies/6/prices?provider=archive"
            "&instrument_id=local%3AMUL2%40XNAS%23UNKNOWN"
            "&start=2025-01-01&end=2025-01-31",
            [self.price_row("MUL2")],
        )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["symbol"], "MUL2")

        for url in (
            "/v1/companies/6/prices?provider=archive&symbol=ABC",
            "/v1/companies/6/prices?provider=archive"
            "&instrument_id=local%3AABC%40XNAS%23UNKNOWN",
        ):
            self.assertEqual(self.client.get(url).status_code, 422, url)

    def test_cik_corporate_actions(self):
        market.ensure_schema().close()
        self.assertEqual(
            self.client.get(
                "/v1/companies/1/corporate-actions"
            ).status_code,
            422,
        )
        row = {
            "provider": "archive", "symbol": "ABC",
            "date": "2025-01-15", "type": "dividend", "amount": "0.25",
            "source": "https://example.org/actions.json",
            "retrieved_at": "2025-01-16T00:00:00+00:00",
            "digest": "b" * 64,
        }
        response = self.get_prices(
            "/v1/companies/1/corporate-actions?provider=archive"
            "&start=2025-01-01&end=2025-01-31",
            [row],
        )
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assert_envelope(body)
        self.assertEqual(body["cik"], CIK1)
        action = body["data"][0]
        self.assertEqual(action["cik"], CIK1)
        self.assertEqual(action["exchange_mic"], "XNAS")
        self.assertEqual(
            action["instrument_id"], "local:ABC@XNAS#UNKNOWN"
        )
        self.assertIsNone(action["share_class"])
        self.assertTrue(action["share_class_reason"])


class DirectoryTests(V08Base):
    def test_paginated_directory_with_completeness_flags(self):
        response = self.client.get("/v1/companies?limit=2&offset=0")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assert_envelope(body)
        self.assertEqual(body["total"], 7)
        self.assertEqual(len(body["data"]), 2)
        first = body["data"][0]
        self.assertEqual(first["cik"], CIK1)
        self.assertEqual(first["name"], "Example Corp")
        ticker = first["tickers"][0]
        self.assertEqual(ticker["symbol"], "ABC")
        self.assertEqual(ticker["exchange_mic"], "XNAS")
        self.assertEqual(ticker["currency"], "USD")
        self.assertIsNone(ticker["share_class"])
        self.assertTrue(ticker["share_class_reason"])
        # Explained unstated share class: academic identity complete,
        # valuation incomplete, gap still named.
        self.assertTrue(first["identity_complete"])
        self.assertTrue(first["incomplete_for_valuation"])
        self.assertIn("share_class", first["identity_missing_fields"])
        self.assertIn("share_class", first["valuation_missing_fields"])
        self.assertIn("completeness", first)

        page2 = self.client.get("/v1/directory?limit=2&offset=2").json()
        self.assertEqual(
            [c["cik"] for c in page2["data"]],
            ["0000000003", "0000000004"],
        )
        dual = page2["data"][0]
        self.assertEqual(len(dual["tickers"]), 2)
        self.assertEqual(set(dual["exchange_mics"]), {"XNAS", "XNYS"})

        found = self.client.get("/v1/companies?q=multi").json()
        self.assertEqual(found["total"], 1)
        self.assertEqual(found["data"][0]["ticker_symbols"], ["MUL1", "MUL2"])
        self.assertEqual(
            self.client.get("/v1/companies?limit=501").status_code, 422
        )
        self.assertEqual(
            self.client.get("/v1/companies?offset=-1").status_code, 422
        )

    def test_securities_rows_carry_identity(self):
        body = self.client.get("/v1/securities?q=ABC").json()
        self.assert_envelope(body)
        row = body["data"][0]
        self.assertEqual(row["cik10"], CIK1)
        self.assertEqual(row["exchange_mic"], "XNAS")
        self.assertEqual(row["currency"], "USD")
        self.assertEqual(row["instrument_id"], "local:ABC@XNAS#UNKNOWN")


class BundleTests(V08Base):
    def insert_observations(self):
        market.ensure_schema().close()
        stamp = datetime.now(UTC).isoformat()
        batches = [
            ("archive", "prices", "ABC-2025", [
                ("ABC", "2025-01-02", {"symbol": "ABC", "date": "2025-01-02",
                                       "close": "10.5"}),
                ("ABC", "2025-01-03", {"symbol": "ABC", "date": "2025-01-03",
                                       "close": "11"}),
            ]),
            ("archive", "splits", "ABC-2025", [
                ("ABC", "2025-01-15", {"symbol": "ABC", "date": "2025-01-15",
                                       "type": "split"}),
            ]),
        ]
        with sqlite3.connect(ingest.DB) as db:
            columns = {
                r[1] for r in db.execute("PRAGMA table_info(verified_batches)")
            }
            for provider, kind, partition, rows in batches:
                raw = f"{provider}-{kind}-{partition}".encode()
                digest = hashlib.sha256(raw).hexdigest()
                db.execute(
                    "INSERT OR REPLACE INTO batches(provider,kind,partition,"
                    "observed,digest,source,raw) VALUES(?,?,?,?,?,?,?)",
                    (provider, kind, partition, stamp, digest,
                     "https://example.org/prices.json", raw),
                )
                for symbol, day, payload in rows:
                    db.execute(
                        "INSERT OR REPLACE INTO observations(provider,kind,"
                        "partition,symbol,day,payload) VALUES(?,?,?,?,?,?)",
                        (provider, kind, partition, symbol, day,
                         json.dumps(payload)),
                    )
                if "complete" in columns:
                    db.execute(
                        "INSERT OR REPLACE INTO verified_batches(provider,"
                        "kind,partition,digest,normalized,n,complete,rejected)"
                        " VALUES(?,?,?,?,?,?,?,?)",
                        (provider, kind, partition, digest, "f" * 64,
                         len(rows), 1, 0),
                    )
                else:
                    db.execute(
                        "INSERT OR REPLACE INTO verified_batches(provider,"
                        "kind,partition,digest,normalized,n)"
                        " VALUES(?,?,?,?,?,?)",
                        (provider, kind, partition, digest, "f" * 64,
                         len(rows)),
                    )

    def test_bundle_sections_provenance_and_macro(self):
        self.insert_observations()
        response = self.client.get("/v1/companies/1/bundle")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assert_envelope(body)
        self.assertEqual(body["cik"], CIK1)
        self.assertEqual(body["tickers"], ["ABC"])
        sections = body["sections"]
        self.assertEqual(
            set(sections),
            {"profile", "listings", "facts", "filings", "prices",
             "corporate_actions", "sector_industry", "macro"},
        )
        for name, section in sections.items():
            self.assertIn("completeness", section, name)
            self.assertIn("complete", section["completeness"], name)
            self.assertIn("freshness", section, name)
            self.assertIn("provenance", section, name)
            for field in ("sources", "retrieved_at", "content_sha256",
                          "missing_reason", "source_last_available",
                          "usage_scope", "valuation_eligible",
                          "live_use_allowed"):
                self.assertIn(field, section["provenance"], (name, field))
            self.assertEqual(
                section["provenance"]["usage_scope"], "academic", name
            )
            self.assertFalse(section["provenance"]["live_use_allowed"])
            self.assertFalse(section["provenance"]["valuation_eligible"])
            self.assertIn("missing_reason", section, name)

        self.assertEqual(
            sections["profile"]["data"]["name"], "Example Corp"
        )
        instrument = sections["listings"]["data"]["instruments"][0]
        self.assertEqual(instrument["exchange_mic"], "XNAS")
        self.assertEqual(instrument["currency"], "USD")
        facts = sections["facts"]["data"]
        self.assertEqual(facts["taxonomies"]["us-gaap"]["concept_count"], 2)
        self.assertIn(
            "Assets", facts["statements"]["balance"]["concepts_present"]
        )
        self.assertIn(
            "Liabilities",
            facts["statements"]["balance"]["concepts_missing"],
        )
        filings = sections["filings"]["data"]
        self.assertEqual(filings["total"], 2)
        self.assertEqual(filings["by_form"], {"10-K": 1, "8-K": 1})
        self.assertTrue(filings["history_complete"])

        prices = sections["prices"]["data"]
        self.assertEqual(len(prices["by_symbol_provider"]), 1)
        entry = prices["by_symbol_provider"][0]
        self.assertEqual(entry["provider"], "archive")
        self.assertEqual(entry["count"], 2)
        self.assertEqual(entry["last_date"], "2025-01-03")
        self.assertEqual(entry["source_last_available_date"], "2025-01-03")
        self.assertIn("stale", entry)
        actions = sections["corporate_actions"]["data"]
        self.assertEqual(
            actions["by_symbol_provider"][0]["kind"], "splits"
        )

        sector = sections["sector_industry"]["data"]
        self.assertIsNone(sector["sector"])
        self.assertTrue(sector["sector_missing_reason"])
        self.assertEqual(sector["industry"]["code"], "7372")
        self.assertEqual(
            sector["industry"]["classification_system"], "SEC SIC"
        )
        self.assertTrue(sector["industry"]["source"])
        self.assertIsNone(sector["industry"]["version"])
        self.assertTrue(sector["industry"]["version_missing_reason"])
        peers = sector["peers_inputs"]
        self.assertEqual(peers["industry_code"], "7372")
        for banned in ("rank", "ranking", "score", "rating"):
            self.assertNotIn(banned, peers)

        refs = {
            ref["dataset"]: ref
            for ref in sections["macro"]["data"]["references"]
        }
        treasury = refs["treasury"]
        self.assertIn("BC_10YEAR", treasury["series_ids"])
        self.assertEqual(treasury["units"], "percent")
        self.assertEqual(treasury["frequency"], "daily")
        self.assertTrue(treasury["vintage"])
        bls = refs["macro"]
        self.assertEqual(bls["series_ids"], ["CUUR0000SA0"])
        self.assertIsNone(bls["units"])
        self.assertTrue(bls["units_missing_reason"])
        self.assertEqual(bls["frequency"], "monthly")
        fed = refs["news"]
        self.assertIsNone(fed["series_ids"])
        self.assertTrue(fed["missing_reason"])
        self.assertFalse(sections["macro"]["completeness"]["complete"])

    def test_bundle_partial_company_and_provider_pin(self):
        market.ensure_schema().close()
        response = self.client.get("/v1/companies/7/bundle")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assert_envelope(body)
        sections = body["sections"]
        self.assertEqual(
            sections["profile"]["missing_reason"],
            "submissions_snapshot_not_ingested",
        )
        self.assertEqual(
            sections["profile"]["data"]["name"], "No Exchange Corp"
        )
        self.assertEqual(
            sections["facts"]["missing_reason"],
            "facts_snapshot_not_ingested",
        )
        self.assertTrue(
            sections["prices"]["missing_reason"].startswith(
                "no_price_observations"
            )
        )
        self.assertIn("profile", body["incomplete_sections"])

        self.insert_observations()
        pinned = self.client.get(
            "/v1/companies/1/bundle?provider=dolt"
        ).json()
        self.assertEqual(pinned["provider"], "dolt")
        self.assertEqual(
            pinned["sections"]["prices"]["data"]["by_symbol_provider"], []
        )
        self.assertEqual(
            self.client.get(
                "/v1/companies/1/bundle?provider=whatever"
            ).status_code,
            422,
        )


class OpenApiTests(V08Base):
    def test_openapi_documents_cik_first_academic_contract(self):
        schema = app.openapi()
        for path in (
            "/v1/companies",
            "/v1/directory",
            "/v1/companies/{cik}/profile",
            "/v1/companies/{cik}/facts",
            "/v1/companies/{cik}/submissions",
            "/v1/companies/{cik}/prices",
            "/v1/companies/{cik}/corporate-actions",
            "/v1/companies/{cik}/bundle",
            "/v1/stocks/{symbol}/corporate-actions",
        ):
            self.assertIn(path, schema["paths"], path)
            self.assertEqual(
                schema["paths"][path]["get"]["security"],
                [{"bearerAuth": []}],
                path,
            )
        description = schema["info"]["description"]
        self.assertIn("CIK-first", description)
        self.assertIn("AMBIGUOUS_SYMBOL", description)
        self.assertIn("academic purposes, not production", description)
        self.assertIn("live_use_allowed=false", description)
        self.assertIn("valuation_eligible=false", description)
        prices = schema["paths"]["/v1/companies/{cik}/prices"]["get"]
        params = {p["name"]: p for p in prices["parameters"]}
        self.assertTrue(params["provider"]["required"])
        self.assertIn("409", prices["responses"])


if __name__ == "__main__":
    unittest.main()
