import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.api.routes import app


class Service(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        previous = ingest.DB
        self.addCleanup(setattr, ingest, "DB", previous)
        ingest.DB = Path(tmp.name) / "test.sqlite"
        env = patch.dict("os.environ", {"DATA_API_KEY": "test-only-key-0123456789abcdefxyz"})
        env.start()
        self.addCleanup(env.stop)
        self.client = TestClient(app, headers={"Authorization": "Bearer test-only-key-0123456789abcdefxyz"})
        ingest.save(
            "directory",
            "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            b'{"fields":["cik","ticker","name","exchange"],"data":[[1,"ABC","Example","X"]]}',
        )

    def test_missing(self):
        self.assertEqual(
            self.client.get("/v1/issuers/ABC/facts").json()["detail"]["code"],
            "NOT_INGESTED",
        )
        self.assertEqual(self.client.get("/v1/issuers/ZZZ").status_code, 404)

    def test_limits(self):
        self.assertEqual(self.client.get("/v1/securities?limit=501").status_code, 422)
        self.assertEqual(self.client.get("/v1/securities?q=exam").json()["total"], 1)

    def test_transaction(self):
        ingest.save(
            "facts",
            "0000000001",
            "https://data.sec.gov/api/xbrl/companyfacts/CIK0000000001.json",
            b'{"cik":1,"facts":{"us-gaap":{"Test":{"units":{}}}}}',
        )
        with self.assertRaises(ValueError):
            ingest.save(
                "facts",
                "0000000001",
                "https://data.sec.gov/api/xbrl/companyfacts/CIK0000000001.json",
                b'{"cik":2,"facts":{}}',
            )
        url = "/v1/issuers/abc/facts?concept="
        self.assertEqual(self.client.get(url + "Test").status_code, 200)
        self.assertEqual(self.client.get(url + "Missing").status_code, 404)

    def test_invalid_yield(self):
        with self.assertRaises(ValueError):
            ingest.parse("treasury", "2025", b"<empty/>")

    def test_bad_filing(self):
        with self.assertRaises(ValueError):
            ingest.parse(
                "submissions",
                "1",
                b'{"cik":1,"filings":{"recent":{"accessionNumber":["a"],"form":[]}}}',
            )
