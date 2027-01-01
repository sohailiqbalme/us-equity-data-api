"""Slice C contract tests: provider pinning, licence scope, CIK
filings, provenance completeness, price-row surfacing.

All fixtures synthetic. Breaking-change contract under test:
market/universe reads require an explicit provider (422 without),
incomplete partitions are 409 by default and only served flagged
with include_incomplete=true.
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
from us_equity_data_api.collectors import gaps
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.api import provenance
from us_equity_data_api.api.routes import app
from us_equity_data_api.client import DataClient

KEY = "test-only-key-0123456789abcdefxyz"
CIK = "0000000001"
ACC_1 = "0000000001-25-000001"
ACC_2 = "0000000001-25-000002"
ENVELOPE_FIELDS = (
    "usage_scope",
    "usage_scopes_allowed",
    "display_rights",
    "valuation_eligible",
    "live_use_allowed",
    "usage_boundary",
    "freshness",
    "completeness",
    "content_sha256",
    "missing_reason",
    "source_last_available",
)


def filing_table(rows):
    columns = [
        "accessionNumber",
        "form",
        "filingDate",
        "acceptanceDateTime",
        "primaryDocument",
        "reportDate",
        "items",
        "size",
        "isXBRL",
        "isInlineXBRL",
    ]
    return {c: [r.get(c) for r in rows] for c in columns}


class IssueApiBase(unittest.TestCase):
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
            "directory",
            "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            b'{"fields":["cik","ticker","name","exchange"],'
            b'"data":[[1,"ABC","Example","X"]]}',
        )
        doc = {
            "cik": 1,
            "name": "Example Issuer",
            "tickers": ["ABC"],
            "exchanges": ["X"],
            "filings": {
                "recent": filing_table(
                    [
                        {
                            "accessionNumber": ACC_1,
                            "form": "10-K",
                            "filingDate": "2025-02-01",
                            "acceptanceDateTime": "2025-02-01T12:00:00.000Z",
                            "primaryDocument": "abc-10k.htm",
                            "reportDate": "2024-12-31",
                            "size": 1234,
                            "isXBRL": 1,
                            "isInlineXBRL": 1,
                        },
                        {
                            "accessionNumber": ACC_2,
                            "form": "10-K/A",
                            "filingDate": "2025-03-01",
                            "acceptanceDateTime": "2025-03-01T09:30:00.000Z",
                            "primaryDocument": "",
                            "reportDate": "",
                        },
                    ]
                ),
                "files": [],
            },
        }
        ingest.save(
            "submissions",
            CIK,
            "https://data.sec.gov/submissions/CIK0000000001.json",
            json.dumps(doc).encode(),
        )
        facts = {
            "cik": 1,
            "facts": {
                "us-gaap": {
                    "Assets": {
                        "units": {
                            "USD": [
                                {
                                    "val": 10,
                                    "end": "2024-12-31",
                                    "filed": "2025-02-01",
                                    "accn": ACC_1,
                                }
                            ]
                        }
                    }
                }
            },
        }
        ingest.save(
            "facts",
            CIK,
            "https://data.sec.gov/api/xbrl/companyfacts/CIK0000000001.json",
            json.dumps(facts).encode(),
        )
        self.client = TestClient(
            app, headers={"Authorization": "Bearer " + KEY}
        )
        self.anon = TestClient(app)

    def assert_envelope(self, body, source_key="source_url"):
        for field in ENVELOPE_FIELDS:
            self.assertIn(field, body, field)
        self.assertTrue(
            body.get(source_key) or body.get("sources"),
            "source_url or sources required",
        )
        self.assertIn("retrieved_at", body)
        self.assertEqual(body["usage_scope"], "academic")
        self.assertEqual(
            body["usage_scopes_allowed"],
            ["academic", "research", "internal"],
        )
        self.assertFalse(body["valuation_eligible"])
        self.assertFalse(body["live_use_allowed"])
        self.assertIn("Not for live trading", body["usage_boundary"])
        self.assertIn("status", body["freshness"])
        self.assertIn("complete", body["completeness"])
        self.assertIn("status", body["completeness"])


class ProviderPinningTests(IssueApiBase):
    def test_market_and_universe_require_explicit_provider(self):
        for url in (
            "/v1/stocks/ABC/market/prices",
            "/v1/stocks/ABC/market/actions",
            "/v1/universe/2025-01-02",
        ):
            self.assertEqual(self.client.get(url).status_code, 422, url)
        # An unknown provider is also 422, never silently mapped.
        self.assertEqual(
            self.client.get(
                "/v1/stocks/ABC/market/prices?provider=whatever"
            ).status_code,
            422,
        )

    def test_combined_and_session_routes_reject_other_providers(self):
        self.assertEqual(
            self.client.get(
                "/v1/stocks/ABC/combined/prices"
                "?provider=archive&start=2025-01-01&end=2025-01-31"
            ).status_code,
            422,
        )
        self.assertEqual(
            self.client.get(
                "/v1/session/2025-01-02/prices?provider=archive"
            ).status_code,
            422,
        )

    def test_all_observations_requires_pinned_provider(self):
        with self.assertRaises(ValueError):
            provenance.all_observations(
                "ABC", "prices", "2025-01-01", "2025-01-31"
            )
        with self.assertRaises(ValueError):
            provenance.all_observations(
                "ABC", "prices", "2025-01-01", "2025-01-31",
                provider="whatever",
            )

    def _fake_market(self, complete=True):
        rows = [
            {
                "provider": "archive",
                "symbol": "ABC",
                "date": "2025-01-02",
                "open": None,
                "missing": ["open"],
                "high": "11",
                "low": "9",
                "close": "10",
                "volume": "240.0",
                "basis": "raw",
                "source": "https://example.org/prices.json",
                "retrieved_at": "2025-01-03T00:00:00+00:00",
                "digest": "a" * 64,
            },
            {
                "provider": "dolt",
                "symbol": "ABC",
                "date": "2025-01-02",
                "open": "10",
                "high": "11",
                "low": "9",
                "close": "10",
                "volume": 100,
                "basis": "raw",
                "currency": "USD",
                "exchange_mic": "XNAS",
                "instrument_id": "local:ABC:XNAS:UNKNOWN",
                "adjustment_basis": "raw",
                "source": "https://www.dolthub.com/x",
                "retrieved_at": "2025-01-03T00:00:00+00:00",
                "digest": "b" * 64,
            },
        ]

        def fake(symbol, kind, start, end, provider, limit=None, offset=0):
            return rows[offset : offset + limit], len(rows), {
                "complete": complete,
                "incomplete_partitions": (
                    []
                    if complete
                    else [
                        {
                            "provider": "archive",
                            "kind": "prices",
                            "partition": "ABC-2025",
                            "rejected": 1,
                            "reason": "partition_incomplete",
                        }
                    ]
                ),
                "providers_included": provenance.providers_included(provider),
            }

        return fake

    def test_combined_semantics_and_row_surfacing(self):
        market.ensure_schema().close()
        with patch.object(api, "all_observations", self._fake_market()):
            body = self.client.get(
                "/v1/stocks/ABC/market/prices?provider=combined"
                "&start=2025-01-01&end=2025-01-31"
            ).json()
        self.assertEqual(body["provider"], "combined")
        self.assertEqual(
            body["providers_included"], ["archive", "dolt", "apple"]
        )
        self.assertIn("explicit combined", body["provider_semantics"])
        self.assertEqual(
            [r["provider"] for r in body["data"]], ["archive", "dolt"]
        )
        self.assert_envelope(body)
        self.assertEqual(body["source_last_available"], "2025-01-02")
        first, second = body["data"]
        # Absent data-layer fields: explicit null plus reason.
        self.assertIsNone(first["currency"])
        self.assertEqual(
            first["currency_missing_reason"], "not_reported_by_source"
        )
        self.assertIsNone(first["exchange_mic"])
        self.assertTrue(first["exchange_mic_missing_reason"])
        self.assertIsNone(first["instrument_id"])
        self.assertTrue(first["instrument_id_missing_reason"])
        self.assertEqual(first["adjustment_basis"], "raw")  # from basis
        self.assertEqual(
            first["open_null_reason"], "open_not_reported_by_source"
        )
        self.assertEqual(first["missing_reason"], "missing_fields:open")
        # Legacy "240.0" serves as the canonical decimal string.
        self.assertEqual(first["volume"], "240")
        self.assertIsInstance(first["volume"], str)
        # Present fields pass through untouched.
        self.assertEqual(second["currency"], "USD")
        self.assertEqual(second["exchange_mic"], "XNAS")
        self.assertEqual(second["instrument_id"], "local:ABC:XNAS:UNKNOWN")
        self.assertIsNone(second["open_null_reason"])
        self.assertIsNone(second["missing_reason"])
        self.assertNotIn("currency_missing_reason", second)

    def test_incomplete_rejected_by_default_opt_in_flagged(self):
        market.ensure_schema().close()
        with patch.object(
            api, "all_observations", self._fake_market(complete=False)
        ):
            rejected = self.client.get(
                "/v1/stocks/ABC/market/prices?provider=combined"
                "&start=2025-01-01&end=2025-01-31"
            )
            self.assertEqual(rejected.status_code, 409)
            detail = rejected.json()["detail"]
            self.assertEqual(detail["code"], "INCOMPLETE_PARTITIONS")
            self.assertEqual(
                detail["incomplete_partitions"][0]["partition"], "ABC-2025"
            )
            self.assertIn("include_incomplete=true", detail["hint"])
            served = self.client.get(
                "/v1/stocks/ABC/market/prices?provider=combined"
                "&start=2025-01-01&end=2025-01-31&include_incomplete=true"
            )
            self.assertEqual(served.status_code, 200)
            body = served.json()
            self.assertFalse(body["complete"])
            self.assertFalse(body["completeness"]["complete"])
            self.assertEqual(body["completeness"]["status"], "incomplete")
            self.assertTrue(body["include_incomplete"])

    def test_universe_incomplete_rejected_and_rows_surfaced(self):
        summary = {
            "incomplete_partitions": [
                {"provider": "archive", "kind": "prices", "partition": "x"}
            ],
            "missing_session_prices": 1,
            "evidence": {"source_set_sha256": "c" * 64},
        }
        rows = [
            {
                "symbol": "ABC",
                "last_price": "2025-01-01",
                "price_on_date": False,
                "price_status": "older_only",
                "providers_on_date": [],
            }
        ]
        with patch.object(api, "audit", return_value=(summary, rows)):
            rejected = self.client.get(
                "/v1/universe/2025-01-02?provider=archive"
            )
            self.assertEqual(rejected.status_code, 409)
            served = self.client.get(
                "/v1/universe/2025-01-02?provider=archive"
                "&include_incomplete=true"
            )
            self.assertEqual(served.status_code, 200)
            body = served.json()
            self.assertEqual(body["provider"], "archive")
            self.assertEqual(body["providers_included"], ["archive"])
            self.assertEqual(
                body["rows"][0]["missing_reason"],
                "only_older_price_available",
            )
            self.assertEqual(
                body["rows"][0]["source_last_available"], "2025-01-01"
            )
            self.assert_envelope(body, source_key="sources")
            self.assertTrue(body["source_url_missing_reason"])

    def test_combine_incomplete_rejected_by_default(self):
        market.ensure_schema().close()
        with patch.object(
            api, "all_observations", self._fake_market(complete=False)
        ):
            url = (
                "/v1/stocks/ABC/combined/prices"
                "?start=2025-01-01&end=2025-01-31"
            )
            self.assertEqual(self.client.get(url).status_code, 409)
            served = self.client.get(url + "&include_incomplete=true")
            self.assertEqual(served.status_code, 200)
            body = served.json()
            self.assertEqual(body["provider"], "combined")
            self.assertEqual(
                body["providers_included"], ["archive", "dolt", "apple"]
            )
            self.assertFalse(body["complete"])
            self.assert_envelope(body)


class LicenceAndProvenanceTests(IssueApiBase):
    def test_snapshot_endpoints_carry_envelope(self):
        for url in (
            "/v1/securities",
            "/v1/issuers/ABC",
            "/v1/issuers/ABC/filings",
            "/v1/companies/1/filings",
            "/v1/issuers/ABC/facts",
            "/v1/issuers/ABC/facts?concept=Assets",
            "/v1/issuers/ABC/submissions",
            "/v1/stocks/ABC/statements/balance",
            "/v1/issuers/ABC/evidence/Assets",
        ):
            response = self.client.get(url)
            self.assertEqual(response.status_code, 200, url)
            self.assert_envelope(response.json())

    def test_catalog_coverage_status_carry_envelope(self):
        catalog = self.client.get("/v1/catalog").json()
        self.assertTrue(catalog)
        for row in catalog:
            self.assert_envelope(row)
            self.assertEqual(row["source_url"], row["source"])
        coverage = self.client.get("/v1/coverage").json()
        self.assert_envelope(coverage, source_key="sources")
        self.assertTrue(coverage["inputs"])
        for entry in coverage["inputs"]:
            self.assert_envelope(entry)
        for snap in coverage["snapshots"].values():
            self.assertIn("source_last_available", snap)
            self.assertIn("stale", snap)
            self.assertEqual(snap["usage_scope"], "academic")
        status = self.client.get("/v1/status").json()
        self.assert_envelope(status, source_key="sources")
        for entry in status["datasets"]:
            self.assert_envelope(entry)

    def test_evidence_receipt_envelope(self):
        securities = self.client.get("/v1/securities").json()
        digest = securities["source_sha256"]
        body = self.client.get("/v1/evidence/" + digest).json()
        self.assert_envelope(body)
        self.assertEqual(body["content_sha256"], digest)
        self.assertTrue(body["verified"])

    def test_dataset_prices_surfacing_and_stale_date(self):
        ingest.save(
            "prices",
            "ABC",
            "https://example.org/prices.csv",
            b"symbol,currency,date,open,high,low,close,volume\n"
            b"ABC,USD,2025-01-02,10,11,9,10.5,240\n",
        )
        body = self.client.get("/v1/data/prices/ABC").json()
        self.assert_envelope(body)
        self.assertEqual(body["source_last_available"], "2025-01-02")
        row = body["data"][0]
        self.assertEqual(row["volume"], "240")
        self.assertIsInstance(row["volume"], str)
        self.assertEqual(row["currency"], "USD")
        self.assertIsNone(row["exchange_mic"])
        self.assertTrue(row["exchange_mic_missing_reason"])
        self.assertIsNone(row["instrument_id"])
        self.assertIn("adjustment_basis", row)
        self.assertIn("open_null_reason", row)
        self.assertIn("missing_reason", row)

    def test_gaps_envelope_and_row_missing_reason(self):
        report = {
            "session": "2025-01-02",
            "unpriced": 1,
            "activity_source": "https://example.org/finra",
            "activity_digest": "d" * 64,
            "data": [{"symbol": "ABC", "price": None}],
        }
        with patch.object(gaps, "investigate", return_value=report):
            body = self.client.get("/v1/universe/2025-01-02/gaps").json()
        self.assert_envelope(body)
        self.assertEqual(
            body["data"][0]["missing_reason"],
            "no_price_observed_for_session",
        )
        self.assertFalse(body["completeness"]["complete"])

    def test_display_rights_per_source(self):
        self.assertEqual(
            provenance.display_rights_for("https://api.massive.com/v2/x"),
            "permission_required",
        )
        self.assertEqual(
            provenance.display_rights_for("https://www.sec.gov/x"),
            "not_granted_by_this_api",
        )
        with patch.dict(
            "os.environ", {"MASSIVE_DISPLAY_AUTHORIZED": "yes"}
        ):
            self.assertEqual(
                provenance.display_rights_for(
                    "https://api.massive.com/v2/x"
                ),
                "operator_authorized",
            )
        body = self.client.get("/v1/securities").json()
        self.assertEqual(body["display_rights"], "not_granted_by_this_api")


class CikFilingsTests(IssueApiBase):
    def test_normalized_schema_pagination_and_amendment(self):
        body = self.client.get("/v1/companies/1/filings?limit=1").json()
        self.assertEqual(body["cik"], CIK)
        self.assertEqual(body["total"], 2)
        self.assertEqual(len(body["data"]), 1)
        self.assert_envelope(body)
        row = body["data"][0]
        self.assertEqual(
            row,
            {
                "cik": CIK,
                "accession": ACC_1,
                "form": "10-K",
                "filed_at": "2025-02-01",
                "accepted_at": "2025-02-01T12:00:00.000Z",
                "period": "2024-12-31",
                "period_missing_reason": None,
                "primary_document": "abc-10k.htm",
                "primary_document_url": (
                    "https://www.sec.gov/Archives/edgar/data/1/"
                    "000000000125000001/abc-10k.htm"
                ),
                "primary_document_url_missing_reason": None,
                "filing_index_url": (
                    "https://www.sec.gov/Archives/edgar/data/1/"
                    "000000000125000001/0000000001-25-000001-index.html"
                ),
                "is_amendment": False,
                "items": None,
                "size": 1234,
                "is_xbrl": 1,
                "is_inline_xbrl": 1,
                "missing_reason": None,
            },
        )
        page2 = self.client.get(
            "/v1/companies/0000000001/filings?limit=1&offset=1"
        ).json()
        amendment = page2["data"][0]
        self.assertEqual(amendment["form"], "10-K/A")
        self.assertTrue(amendment["is_amendment"])
        self.assertIsNone(amendment["period"])
        self.assertTrue(amendment["period_missing_reason"])
        self.assertIsNone(amendment["primary_document_url"])
        self.assertTrue(amendment["primary_document_url_missing_reason"])

    def test_form_filter_no_match_is_200_empty_with_reason(self):
        body = self.client.get("/v1/companies/1/filings?form=8-K").json()
        self.assertEqual(body["total"], 0)
        self.assertEqual(body["data"], [])
        self.assertEqual(body["missing_reason"], "no_filings_matching_form")
        only = self.client.get("/v1/companies/1/filings?form=10-k").json()
        self.assertEqual(only["total"], 1)

    def test_honest_404_and_validation_and_auth(self):
        missing = self.client.get("/v1/companies/9999999999/filings")
        self.assertEqual(missing.status_code, 404)
        self.assertEqual(missing.json()["detail"]["code"], "NOT_INGESTED")
        for url in (
            "/v1/companies/abc/filings",
            "/v1/companies/0/filings",
            "/v1/companies/12345678901/filings",
            "/v1/companies/1/filings?limit=501",
        ):
            self.assertEqual(self.client.get(url).status_code, 422, url)
        self.assertEqual(
            self.anon.get("/v1/companies/1/filings").status_code, 401
        )

    def test_symbol_route_backward_compatible_plus_normalized(self):
        body = self.client.get("/v1/issuers/ABC/filings").json()
        row = body["data"][0]
        self.assertEqual(row["accessionNumber"], ACC_1)  # raw column
        self.assertEqual(row["accession"], ACC_1)  # normalized
        self.assertTrue(row["filing_url"].endswith("-index.html"))
        self.assertEqual(row["filing_index_url"], row["filing_url"])
        self.assertTrue(body["history_complete"])


class SessionAndOpenApiTests(IssueApiBase):
    def _insert_session(self, complete):
        market.ensure_schema().close()
        raw = b"dolt-raw-bytes"
        digest = hashlib.sha256(raw).hexdigest()
        stamp = datetime.now(UTC).isoformat()
        payload = json.dumps(
            {
                "symbol": "ABC",
                "date": "2025-01-02",
                "open": None,
                "missing": ["open"],
                "close": "10",
                "volume": "100",
                "basis": "raw",
            }
        )
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "INSERT OR REPLACE INTO batches(provider,kind,partition,"
                "observed,digest,source,raw) VALUES(?,?,?,?,?,?,?)",
                (
                    "dolt",
                    "prices",
                    "2025-01-02",
                    stamp,
                    digest,
                    "https://www.dolthub.com/repositories/"
                    "post-no-preference/stocks",
                    raw,
                ),
            )
            db.execute(
                "INSERT OR REPLACE INTO observations(provider,kind,"
                "partition,symbol,day,payload) VALUES(?,?,?,?,?,?)",
                ("dolt", "prices", "2025-01-02", "ABC", "2025-01-02", payload),
            )
            columns = {
                r[1]
                for r in db.execute("PRAGMA table_info(verified_batches)")
            }
            if "complete" in columns:
                db.execute(
                    "INSERT OR REPLACE INTO verified_batches(provider,"
                    "kind,partition,digest,normalized,n,complete,rejected) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (
                        "dolt",
                        "prices",
                        "2025-01-02",
                        digest,
                        "f" * 64,
                        1,
                        1 if complete else 0,
                        0 if complete else 2,
                    ),
                )
            else:
                db.execute(
                    "INSERT OR REPLACE INTO verified_batches(provider,"
                    "kind,partition,digest,normalized,n) VALUES(?,?,?,?,?,?)",
                    ("dolt", "prices", "2025-01-02", digest, "f" * 64, 1),
                )
        return digest

    def test_session_envelope_and_surfacing(self):
        digest = self._insert_session(complete=True)
        body = self.client.get(
            "/v1/session/2025-01-02/prices?provider=dolt"
        ).json()
        self.assert_envelope(body)
        self.assertEqual(body["provider_id"], "dolt")
        self.assertEqual(body["providers_included"], ["dolt"])
        self.assertEqual(body["content_sha256"], digest)
        self.assertIn("dolthub.com", body["source_url"])
        row = body["data"][0]
        self.assertEqual(row["volume"], "100")
        self.assertTrue(row["open_null_reason"])
        self.assertIsNone(row["currency"])
        self.assertTrue(row["currency_missing_reason"])
        self.assertEqual(row["usage_scope"], "academic")

    def test_session_incomplete_rejected_by_default(self):
        self._insert_session(complete=False)
        url = "/v1/session/2025-01-02/prices"
        # Only meaningful when the schema records completeness.
        with sqlite3.connect(ingest.DB) as db:
            columns = {
                r[1]
                for r in db.execute("PRAGMA table_info(verified_batches)")
            }
        if "complete" not in columns:
            self.skipTest("verified_batches has no complete column")
        self.assertEqual(self.client.get(url).status_code, 409)
        served = self.client.get(url + "?include_incomplete=true")
        self.assertEqual(served.status_code, 200)
        self.assertFalse(served.json()["complete"])

    def test_openapi_documents_contract(self):
        schema = app.openapi()
        self.assertIn("Provider pinning", schema["info"]["description"])
        self.assertIn("Not for live trading", schema["info"]["description"])
        market_op = schema["paths"]["/v1/stocks/{symbol}/market/{kind}"]["get"]
        params = {p["name"]: p for p in market_op["parameters"]}
        self.assertTrue(params["provider"]["required"])
        self.assertIn("combined", params["provider"]["description"])
        self.assertIn("409", market_op["responses"])
        self.assertIn(
            "include_incomplete=true",
            market_op["responses"]["409"]["description"],
        )
        cik_op = schema["paths"]["/v1/companies/{cik}/filings"]["get"]
        self.assertEqual(cik_op["security"], [{"bearerAuth": []}])
        self.assertIn("NOT_INGESTED", cik_op["description"])
        universe_op = schema["paths"]["/v1/universe/{session}"]["get"]
        uparams = {p["name"]: p for p in universe_op["parameters"]}
        self.assertTrue(uparams["provider"]["required"])


class ClientContractTests(unittest.TestCase):
    def test_market_requires_pinned_provider(self):
        client = DataClient("https://example.com")
        with self.assertRaises(TypeError):
            client.market("ABC")  # provider has no default
        with self.assertRaises(ValueError):
            client.market("ABC", "whatever")
        with self.assertRaises(ValueError):
            client.universe("2025-01-02", None)
        with self.assertRaises(ValueError):
            client.company_filings("not-a-cik")

    def test_client_sends_pin_and_opt_in(self):
        client = DataClient("https://example.com")
        calls = []

        def fake_request(path, **params):
            calls.append((path, params))
            return {
                "provider": params.get("provider"),
                "complete": True,
                "data": [],
                "total": 0,
            }

        with patch.object(client, "request", side_effect=fake_request):
            client.market("ABC", "combined", include_incomplete=True)
            client.combined("ABC", "prices", "2025-01-01", "2025-01-31")
            client.company_filings(1, form="10-K")
        self.assertEqual(calls[0][1]["provider"], "combined")
        self.assertEqual(calls[0][1]["include_incomplete"], "true")
        self.assertEqual(calls[1][1]["provider"], "combined")
        self.assertEqual(calls[2][0], "companies/0000000001/filings")
        self.assertEqual(calls[2][1]["form"], "10-K")


if __name__ == "__main__":
    unittest.main()
