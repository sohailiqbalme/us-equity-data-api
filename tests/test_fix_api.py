import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

import us_equity_data_api.api.routes as api
from us_equity_data_api import client as client_module
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.api.routes import app
from us_equity_data_api.client import DataClient
from us_equity_data_api.collectors.reconcile import reconcile

KEY = "test-only-key-0123456789abcdefxyz"
DIRECTORY_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
MASSIVE_URL = "https://api.massive.com/v2/aggs/ticker/ABC/range/1/day/2025-01-02/2025-01-02"


def ensure_market_tables():
    ensure = getattr(market, "ensure_schema", None)
    if callable(ensure):
        ensure()
    else:
        with ingest.connect() as db:
            market.init(db)


class FixBase(unittest.TestCase):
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
        for name in (
            "MASSIVE_DISPLAY_AUTHORIZED",
            "RATE_LIMIT_PER_MINUTE",
            "FAILED_AUTH_LIMIT_PER_MINUTE",
            "MAX_CONCURRENT_REQUESTS",
            "REQUIRED_DATA",
            "MAX_AGE_SECONDS",
        ):
            os.environ.pop(name, None)
        api._reset_limits()
        self.addCleanup(api._reset_limits)
        ingest.save(
            "directory",
            "US",
            DIRECTORY_URL,
            b'{"fields":["cik","ticker","name","exchange"],"data":[[1,"ABC","Example","X"]]}',
        )
        self.client = TestClient(app, headers={"Authorization": "Bearer " + KEY})
        self.anon = TestClient(app)

    def insert_snapshot(self, dataset, identity, source, raw, body):
        digest = hashlib.sha256(raw).hexdigest()
        stamp = datetime.now(UTC).isoformat()
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "INSERT OR REPLACE INTO archive(dataset,identity,sha256,source,fetched,raw) VALUES(?,?,?,?,?,?)",
                (dataset, identity, digest, source, stamp, raw),
            )
            db.execute(
                "INSERT OR REPLACE INTO snapshots(dataset,identity,source,fetched,sha256,body) VALUES(?,?,?,?,?,?)",
                (dataset, identity, source, stamp, digest, json.dumps(body)),
            )
            db.execute(
                "INSERT OR REPLACE INTO jobs(dataset,identity,attempted,status) VALUES(?,?,?,?)",
                (dataset, identity, stamp, "ok"),
            )
        return digest

    def insert_massive_prices(self):
        raw = (
            b"symbol,currency,date,open,high,low,close,volume\n"
            b"ABC,USD,2025-01-02,10,11,9,10.5,100\n"
        )
        body = [
            {
                "symbol": "ABC",
                "currency": "USD",
                "date": "2025-01-02",
                "open": "10",
                "high": "11",
                "low": "9",
                "close": "10.5",
                "volume": "100",
            }
        ]
        return self.insert_snapshot("prices", "ABC", MASSIVE_URL, raw, body)


class AuthTests(FixBase):
    def test_missing_and_wrong_key_401_with_security_headers(self):
        for headers in ({}, {"Authorization": "Bearer wrong-key-wrong-key-wrong-key-00"}):
            response = self.anon.get("/v1/securities", headers=headers)
            self.assertEqual(response.status_code, 401)
            self.assertEqual(response.headers["cache-control"], "no-store")
            self.assertEqual(response.headers["x-content-type-options"], "nosniff")

    def test_bearer_scheme_case_insensitive(self):
        response = self.anon.get(
            "/v1/securities", headers={"Authorization": "bearer " + KEY}
        )
        self.assertEqual(response.status_code, 200)

    def test_short_key_503_but_healthz_exempt(self):
        with patch.dict("os.environ", {"DATA_API_KEY": "short"}):
            response = self.client.get("/v1/securities")
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json()["detail"], "DATA_API_KEY_TOO_SHORT")
            self.assertEqual(self.anon.get("/healthz").status_code, 200)

    def test_unset_key_503_but_healthz_exempt(self):
        with patch.dict("os.environ", {}, clear=False):
            os.environ.pop("DATA_API_KEY", None)
            response = self.client.get("/v1/securities")
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json()["detail"], "DATA_API_KEY_REQUIRED")
            self.assertEqual(self.anon.get("/healthz").json(), {"alive": True})

    def test_docs_and_openapi_behind_auth(self):
        self.assertEqual(self.anon.get("/docs").status_code, 401)
        self.assertEqual(self.anon.get("/openapi.json").status_code, 401)
        self.assertEqual(self.client.get("/openapi.json").status_code, 200)

    def test_failed_auth_rate_limit_429(self):
        with patch.dict("os.environ", {"FAILED_AUTH_LIMIT_PER_MINUTE": "3"}):
            api._reset_limits()
            for _ in range(3):
                response = self.anon.get(
                    "/v1/securities", headers={"Authorization": "Bearer nope"}
                )
                self.assertEqual(response.status_code, 401)
            response = self.anon.get(
                "/v1/securities", headers={"Authorization": "Bearer nope"}
            )
            self.assertEqual(response.status_code, 429)
            self.assertIn("retry-after", response.headers)

    def test_general_rate_limit_429(self):
        with patch.dict("os.environ", {"RATE_LIMIT_PER_MINUTE": "2"}):
            api._reset_limits()
            self.assertEqual(self.client.get("/v1/securities").status_code, 200)
            self.assertEqual(self.client.get("/v1/securities").status_code, 200)
            response = self.client.get("/v1/securities")
            self.assertEqual(response.status_code, 429)
            self.assertIn("retry-after", response.headers)


class HealthAndReadinessTests(FixBase):
    def test_healthz_public_and_creates_no_db(self):
        ingest.DB = self.tmp / "missing.sqlite"
        response = self.anon.get("/healthz")
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json(), {"alive": False})
        self.assertFalse(ingest.DB.exists())

    def test_read_endpoint_missing_db_503_no_creation(self):
        ingest.DB = self.tmp / "missing.sqlite"
        response = self.client.get("/v1/coverage")
        self.assertEqual(response.status_code, 503)
        self.assertFalse(ingest.DB.exists())

    def test_readyz_malformed_env_503_not_500(self):
        with patch.dict("os.environ", {"REQUIRED_DATA": "bogus"}):
            response = self.client.get("/readyz")
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json()["detail"], "INVALID_REQUIRED_DATA")
        with patch.dict("os.environ", {"MAX_AGE_SECONDS": "abc"}):
            response = self.client.get("/readyz")
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json()["detail"], "INVALID_MAX_AGE_SECONDS")

    def test_readyz_future_not_fresh_and_naive_is_utc(self):
        future = (datetime.now(UTC) + timedelta(days=1)).isoformat()
        with sqlite3.connect(ingest.DB) as db:
            db.execute("UPDATE snapshots SET fetched=? WHERE dataset='directory'", (future,))
        response = self.client.get("/readyz")
        self.assertEqual(response.status_code, 503)
        self.assertIn("directory:US", response.json()["missing_stale_or_failed"])
        naive = datetime.now(UTC).replace(tzinfo=None).isoformat()
        with sqlite3.connect(ingest.DB) as db:
            db.execute("UPDATE snapshots SET fetched=? WHERE dataset='directory'", (naive,))
        self.assertEqual(self.client.get("/readyz").status_code, 200)


class RightsAndBoundsTests(FixBase):
    def test_massive_rights_gate_and_catalog_coverage_filtering(self):
        self.insert_massive_prices()
        self.assertEqual(self.client.get("/v1/data/prices/ABC").status_code, 403)
        catalog = self.client.get("/v1/catalog").json()
        self.assertFalse(any(r["identity"] == "ABC" for r in catalog))
        self.assertFalse(any("massive" in (r["source"] or "") for r in catalog))
        coverage = self.client.get("/v1/coverage").json()
        self.assertFalse(any(r["identity"] == "ABC" for r in coverage["inputs"]))
        self.assertNotIn("prices", coverage["snapshots"])
        with patch.dict("os.environ", {"MASSIVE_DISPLAY_AUTHORIZED": "yes"}):
            self.assertEqual(self.client.get("/v1/data/prices/ABC").status_code, 200)
            catalog = self.client.get("/v1/catalog").json()
            self.assertTrue(any(r["identity"] == "ABC" for r in catalog))
            coverage = self.client.get("/v1/coverage").json()
            self.assertTrue(any(r["identity"] == "ABC" for r in coverage["inputs"]))

    def test_dataset_allowlist_404(self):
        self.assertEqual(self.client.get("/v1/data/evil/ABC").status_code, 404)

    def test_offset_and_length_caps_422(self):
        for url in (
            "/v1/securities?offset=100001",
            "/v1/catalog?offset=100001",
            "/v1/coverage?offset=100001",
            "/v1/stocks/ABC/market/prices?offset=100001",
            "/v1/stocks/ABC/combined/prices?start=2025-01-01&end=2025-01-02&offset=100001",
            "/v1/session/2025-01-02/prices?offset=100001",
            "/v1/securities?q=" + "x" * 101,
            "/v1/issuers/" + "A" * 33,
        ):
            self.assertEqual(self.client.get(url).status_code, 422, url)

    def test_date_range_caps_422(self):
        response = self.client.get(
            "/v1/stocks/ABC/market/prices?start=1980-01-01&end=2025-01-01"
        )
        self.assertEqual(response.status_code, 422)
        response = self.client.get(
            "/v1/stocks/ABC/combined/prices?start=2010-01-01&end=2025-01-01"
        )
        self.assertEqual(response.status_code, 422)

    def test_coverage_paginated(self):
        coverage = self.client.get("/v1/coverage?limit=1&offset=0").json()
        self.assertEqual(len(coverage["inputs"]), 1)
        self.assertGreaterEqual(coverage["total"], 1)


class MarketShapeTests(FixBase):
    def test_market_pagination_meta_and_attribution(self):
        ensure_market_tables()
        rows = [
            {"provider": "archive", "date": "2025-01-02", "close": "10"},
            {"provider": "dolt", "date": "2025-01-02", "close": "10"},
        ]

        def fake(symbol, kind, start, end, provider, limit=None, offset=0):
            return rows[offset : offset + limit], len(rows), {
                "complete": False,
                "incomplete_partitions": ["archive:prices:ABC-2025"],
            }

        with patch.object(api, "all_observations", fake):
            body = self.client.get(
                "/v1/stocks/ABC/market/prices?provider=combined&include_incomplete=true"
                "&start=2025-01-01&end=2025-01-31&limit=1"
            ).json()
        self.assertEqual(body["total"], 2)
        self.assertFalse(body["complete"])
        self.assertEqual(body["incomplete_partitions"], ["archive:prices:ABC-2025"])
        self.assertEqual(body["providers"], ["archive"])
        self.assertIn("CC BY 4.0", body["attribution"])
        self.assertEqual(body["last_observation"], "2025-01-02")

    def test_combine_attribution_lists_providers(self):
        ensure_market_tables()
        rows = [
            {
                "provider": "archive",
                "date": "2025-01-02",
                "close": "10",
                "basis": "raw",
                "evidence": {"id": "a"},
            },
            {
                "provider": "dolt",
                "date": "2025-01-02",
                "close": "10",
                "basis": "raw",
                "evidence": {"id": "b"},
            },
        ]

        def fake(symbol, kind, start, end, provider, limit=None, offset=0):
            return rows, len(rows), {"complete": True, "incomplete_partitions": []}

        with patch.object(api, "all_observations", fake):
            body = self.client.get(
                "/v1/stocks/ABC/combined/prices?start=2025-01-01&end=2025-01-31"
            ).json()
        self.assertEqual(body["providers"], ["archive", "dolt"])
        self.assertIn("dolt", body["attribution"])
        self.assertIn("CC BY 4.0", body["attribution"])
        self.assertTrue(body["complete"])
        self.assertEqual(body["groups"][0]["status"], "matching_reported_values")

    def test_universe_completeness_passthrough(self):
        summary = {"incomplete_partitions": 2}
        with patch.object(api, "audit", return_value=(summary, [{"symbol": "ABC"}])):
            body = self.client.get("/v1/universe/2025-01-02?provider=archive&include_incomplete=true").json()
        self.assertFalse(body["complete"])
        self.assertEqual(body["incomplete_partitions"], 2)
        self.assertEqual(body["total"], 1)

    def test_session_partition_readonly_shape(self):
        ensure_market_tables()
        raw = b"dolt-raw-bytes"
        digest = hashlib.sha256(raw).hexdigest()
        stamp = datetime.now(UTC).isoformat()
        payload = json.dumps(
            {"symbol": "ABC", "date": "2025-01-02", "close": "10", "basis": "raw"}
        )
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "INSERT OR REPLACE INTO batches(provider,kind,partition,observed,digest,source,raw) VALUES(?,?,?,?,?,?,?)",
                ("dolt", "prices", "2025-01-02", stamp, digest,
                 "https://www.dolthub.com/repositories/post-no-preference/stocks", raw),
            )
            db.execute(
                "INSERT OR REPLACE INTO observations(provider,kind,partition,symbol,day,payload) VALUES(?,?,?,?,?,?)",
                ("dolt", "prices", "2025-01-02", "ABC", "2025-01-02", payload),
            )
            db.execute(
                "INSERT OR REPLACE INTO verified_batches(provider,kind,partition,digest,normalized,n) VALUES(?,?,?,?,?,?)",
                ("dolt", "prices", "2025-01-02", digest, "f" * 64, 1),
            )
        response = self.client.get("/v1/session/2025-01-02/prices")
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertTrue(body["complete"])
        self.assertEqual(body["total"], 1)
        self.assertEqual(body["data"][0]["symbol"], "ABC")


class OpenApiTests(FixBase):
    def test_openapi_pinned_and_declares_security(self):
        on_disk = json.loads((Path(__file__).parents[1] / "openapi.json").read_text())
        self.assertEqual(on_disk, app.openapi())
        self.assertEqual(app.title, "US Equity Data API")
        self.assertEqual(app.version, "1.1.0")
        scheme = on_disk["components"]["securitySchemes"]["bearerAuth"]
        self.assertEqual(scheme, {"type": "http", "scheme": "bearer"})
        health = on_disk["paths"]["/healthz"]["get"]
        self.assertNotIn("security", health)
        securities = on_disk["paths"]["/v1/securities"]["get"]
        self.assertEqual(securities["security"], [{"bearerAuth": []}])
        for code in ("401", "403", "404", "422", "429", "503"):
            self.assertIn(code, securities["responses"])


class ClientTests(unittest.TestCase):
    def test_base_url_rules(self):
        for bad in (
            "http://example.com",
            "ftp://example.com",
            "https://user:pass@example.com",
            "example.com",
            "",
        ):
            with self.assertRaises(ValueError, msg=bad):
                DataClient(bad)
        for good in (
            "https://example.com",
            "http://127.0.0.1:8090",
            "http://localhost:8090",
            "http://[::1]:8090",
        ):
            DataClient(good)

    def test_path_traversal_refused(self):
        client = DataClient("https://example.com")
        for bad in ("../etc", "/v1/securities", "https://evil.example/x",
                    "a/../../b", "%2e%2e/x", "", "a\\b"):
            with self.assertRaises(ValueError, msg=bad):
                client.request(bad)

    def test_ticker_dot_refused(self):
        client = DataClient()
        for bad in (".", ".."):
            with self.assertRaises(ValueError):
                client.company_facts(bad)
            with self.assertRaises(ValueError):
                list(client.bars(bad))

    def test_bars_empty_page_guard(self):
        client = DataClient()
        page = {"data": [], "total": 5, "source_sha256": "x"}
        with patch.object(client, "request", return_value=page):
            with self.assertRaises(RuntimeError):
                list(client.bars("ABC"))

    def test_bars_total_sanity(self):
        client = DataClient()
        page = {"data": [1, 2], "total": 1, "source_sha256": "x"}
        with patch.object(client, "request", return_value=page):
            with self.assertRaises(RuntimeError):
                list(client.bars("ABC"))

    def _fake_response(self, headers, chunks):
        class Fake:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def raise_for_status(self):
                pass

            def iter_bytes(self):
                yield from chunks

        fake = Fake()
        fake.headers = headers
        return fake

    def test_response_content_type_and_size_caps(self):
        client = DataClient("https://example.com")
        html = self._fake_response({"content-type": "text/html"}, [b"<html>"])
        with patch.object(client_module.httpx, "stream", return_value=html):
            with self.assertRaises(ValueError):
                client.request("securities")
        huge = self._fake_response(
            {"content-type": "application/json", "content-length": str(65 * 1024 * 1024)},
            [b"{}"],
        )
        with patch.object(client_module.httpx, "stream", return_value=huge):
            with self.assertRaises(ValueError):
                client.request("securities")
        big = self._fake_response(
            {"content-type": "application/json"}, [b"x" * 20]
        )
        with patch.object(client_module, "MAX_RESPONSE_BYTES", 10):
            with patch.object(client_module.httpx, "stream", return_value=big):
                with self.assertRaises(ValueError):
                    client.request("securities")
        ok = self._fake_response(
            {"content-type": "application/json; charset=utf-8"}, [b'{"a": 1}']
        )
        with patch.object(client_module.httpx, "stream", return_value=ok):
            self.assertEqual(client.request("securities"), {"a": 1})


def obs(provider, **fields):
    row = {"provider": provider, "date": "2025-01-02", "evidence": {"id": provider + str(fields)}}
    row.update(fields)
    return row


class ReconcileTests(unittest.TestCase):
    def test_zero_denominator(self):
        with self.assertRaises(ValueError):
            reconcile([obs("a", type="split", numerator="2", denominator="0",
                           date_basis="ex")])

    def test_non_finite_and_unknown_type(self):
        with self.assertRaises(ValueError):
            reconcile([obs("a", close="NaN", basis="raw")])
        with self.assertRaises(ValueError):
            reconcile([obs("a", type="dividend", amount="Infinity",
                           currency="USD", date_basis="ex")])
        with self.assertRaises(ValueError):
            reconcile([obs("a", type="bonus", amount="1")])

    def test_duplicate_same_provider_not_corroboration(self):
        groups = reconcile([
            obs("a", close="10", basis="raw"),
            obs("a", close="10", basis="raw"),
        ])
        self.assertEqual(groups[0]["status"], "multiple_same_provider")
        self.assertFalse(groups[0]["value_conflict"])

    def test_matching_across_providers(self):
        groups = reconcile([
            obs("a", close="10", basis="raw"),
            obs("b", close="10.0", basis="raw"),
        ])
        self.assertEqual(groups[0]["status"], "matching_reported_values")

    def test_different_basis_and_value_conflict_both_reported(self):
        groups = reconcile([
            obs("a", close="10", basis="raw"),
            obs("b", close="11", basis="adjusted"),
        ])
        self.assertEqual(groups[0]["status"], "different_basis")
        self.assertTrue(groups[0]["value_conflict"])

    def test_same_provider_conflict(self):
        groups = reconcile([
            obs("a", close="10", basis="raw"),
            obs("a", close="11", basis="raw"),
        ])
        self.assertEqual(groups[0]["status"], "conflict")
        self.assertTrue(groups[0]["value_conflict"])


if __name__ == "__main__":
    unittest.main()
