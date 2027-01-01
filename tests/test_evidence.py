import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from us_equity_data_api.collectors import dolt
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.api.routes import app
from us_equity_data_api.collectors.reconcile import reconcile


class ProofTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        for scope in [
            patch.object(ingest, "DB", Path(tmp.name) / "market.db"),
            patch.dict("os.environ", {"DATA_API_KEY": "proof-key-0123456789abcdef0123456789"}),
        ]:
            scope.start()
            self.addCleanup(scope.stop)
        self.client = TestClient(app, headers={"Authorization": "Bearer proof-key-0123456789abcdef0123456789"})

    def test_market_tamper(self):
        data = {
            "symbol": "TEST",
            "year": "2025",
            "period": "day",
            "prices": [
                {"date": "2025-01-02", "hi": 5, "lo": 3, "close": 4, "volume": 25}
            ],
        }
        market.archive("TEST", 2025, json.dumps(data).encode())
        url = "/v1/stocks/TEST/market/prices?provider=archive"
        res = self.client.get(url).json()["data"][0]
        self.assertTrue(self.client.get(res["evidence"]["receipt"]).json()["verified"])
        with ingest.connect() as db:
            db.execute("UPDATE observations SET payload='{}'")
        self.assertEqual(self.client.get(url).status_code, 503)

    def test_missing_receipt(self):
        # No database yet: honest 503, and the request must not create one.
        self.assertEqual(self.client.get("/v1/evidence/unknown").status_code, 503)
        self.assertFalse(ingest.DB.exists())
        ingest.ensure_schema()
        market.ensure_schema()
        self.assertEqual(self.client.get("/v1/evidence/unknown").status_code, 404)

    def test_body_tamper(self):
        ingest.save(
            "directory",
            "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            b'{"fields":["cik","ticker","name","exchange"],"data":[[1,"ABC","Example","X"]]}',
        )
        with ingest.connect() as db:
            db.execute("UPDATE snapshots SET body='[]'")
        self.assertEqual(self.client.get("/v1/securities").status_code, 503)

    def test_conflict(self):
        row = {
            "date": "2026-12-31",
            "basis": "raw",
            "close": "10",
            "provider": "a",
            "evidence": {"id": "1"},
        }
        for c, b, status in [
            ("10.0", "raw", "matching_reported_values"),
            ("11", "raw", "conflict"),
            ("11", "adjusted", "different_basis"),
        ]:
            peer = dict(row, provider="b", close=c, basis=b, evidence={"id": "2"})
            self.assertEqual(reconcile([row, peer])[0]["status"], status)

    def test_incomplete_response(self):
        def load(sql, ref):
            return json.dumps(
                {
                    "query_execution_status": "Success",
                    "repository_owner": "post-no-preference",
                    "repository_name": "stocks",
                    "sql_query": sql,
                    "commit_ref": ref,
                    "rows": [{"n": "2"}] if "count" in sql else [],
                }
            ).encode()

        with self.assertRaises(ValueError):
            dolt.ingest("ohlcv", "2026-12-31", "2026-12-31", "master", load)

    def test_unknown_date(self):
        # DB exists but the session partition was never ingested.
        market.ensure_schema().close()
        self.assertEqual(
            self.client.get("/v1/session/2026-12-31/prices").status_code, 404
        )
