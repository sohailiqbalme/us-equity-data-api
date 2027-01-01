"""Freshness-labelled serving: /v1/status and per-response blocks.

Status rule under test (api.STATUS_RULE):
  never  = no success ever (no snapshot)
  fresh  = last success within max age, even if the last attempt
           since then failed (visible via last_status)
  failed = last success older than max age and last attempt failed
  stale  = last success older than max age, last attempt did not fail
"""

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
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.api.routes import app

KEY = "test-only-key-0123456789abcdefxyz"
DIRECTORY_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
MASSIVE_URL = "https://api.massive.com/v2/aggs/ticker/ABC/range/1/day/2025-01-02/2025-01-02"
PRICES_RAW = (
    b"symbol,currency,date,open,high,low,close,volume\n"
    b"ABC,USD,2025-01-02,10,11,9,10.5,100\n"
)
PRICES_BODY = [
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


def stamp(seconds_ago):
    return (datetime.now(UTC) - timedelta(seconds=seconds_ago)).isoformat()


def ensure_market_tables():
    ensure = getattr(market, "ensure_schema", None)
    if callable(ensure):
        ensure()
    else:
        with ingest.connect() as db:
            market.init(db)


class FreshnessBase(unittest.TestCase):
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
        for name in list(os.environ):
            if name.startswith("FRESHNESS_") or name in (
                "MASSIVE_DISPLAY_AUTHORIZED",
                "RATE_LIMIT_PER_MINUTE",
                "FAILED_AUTH_LIMIT_PER_MINUTE",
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

    def insert_job(self, dataset, identity, status, attempted_ago=0):
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "INSERT OR REPLACE INTO jobs(dataset,identity,attempted,status) "
                "VALUES(?,?,?,?)",
                (dataset, identity, stamp(attempted_ago), status),
            )

    def insert_snapshot_row(self, dataset, identity, fetched_ago, source=None):
        """Snapshot row for status tests (not a verified-read fixture)."""
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "INSERT OR REPLACE INTO snapshots"
                "(dataset,identity,source,fetched,sha256,body) VALUES(?,?,?,?,?,?)",
                (
                    dataset,
                    identity,
                    source or "https://example.com/" + dataset,
                    stamp(fetched_ago),
                    "0" * 64,
                    "[]",
                ),
            )

    def insert_prices(self, fetched_ago=0, job_status="ok", source=None):
        """Verified-read-capable prices snapshot with controlled age."""
        digest = hashlib.sha256(PRICES_RAW).hexdigest()
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "INSERT OR REPLACE INTO archive"
                "(dataset,identity,sha256,source,fetched,raw) VALUES(?,?,?,?,?,?)",
                ("prices", "ABC", digest, source or "https://example.com/prices.csv",
                 stamp(fetched_ago), PRICES_RAW),
            )
            db.execute(
                "INSERT OR REPLACE INTO snapshots"
                "(dataset,identity,source,fetched,sha256,body) VALUES(?,?,?,?,?,?)",
                ("prices", "ABC", source or "https://example.com/prices.csv",
                 stamp(fetched_ago), digest, json.dumps(PRICES_BODY)),
            )
            db.execute(
                "INSERT OR REPLACE INTO jobs(dataset,identity,attempted,status) "
                "VALUES(?,?,?,?)",
                ("prices", "ABC", stamp(0), job_status),
            )

    def insert_batch(self, provider, kind, partition, observed_ago, source=None):
        ensure_market_tables()
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "INSERT OR REPLACE INTO batches"
                "(provider,kind,partition,observed,digest,source,raw) "
                "VALUES(?,?,?,?,?,?,?)",
                (provider, kind, partition, stamp(observed_ago), "1" * 64,
                 source or "https://example.com/batch", b"raw"),
            )

    def status_row(self, dataset, identity, **query):
        body = self.client.get("/v1/status", params=query).json()
        for row in body["datasets"]:
            if row["dataset"] == dataset and row["identity"] == identity:
                return row, body
        self.fail(f"no status row for {dataset}/{identity}: {body}")


class StatusEndpointTests(FreshnessBase):
    def test_auth_required(self):
        self.assertEqual(self.anon.get("/v1/status").status_code, 401)
        wrong = self.anon.get(
            "/v1/status", headers={"Authorization": "Bearer wrong-key-000000000000000000"}
        )
        self.assertEqual(wrong.status_code, 401)
        self.assertEqual(self.client.get("/v1/status").status_code, 200)

    def test_fresh_then_stale_by_age(self):
        self.insert_snapshot_row("news", "latest", fetched_ago=100)
        self.insert_job("news", "latest", "ok", attempted_ago=100)
        row, body = self.status_row("news", "latest")
        self.assertEqual(row["status"], "fresh")
        self.assertEqual(row["max_age_seconds"], 900)  # news default
        self.assertGreaterEqual(row["age_seconds"], 100)
        self.assertLess(row["age_seconds"], 200)
        self.assertIsNotNone(row["last_success"])
        self.assertIsNotNone(row["last_attempt"])
        self.assertIn("generated_at", body)
        self.assertIn("status_rule", body)

        # Same row, success now older than max age, last attempt ok.
        self.insert_snapshot_row("news", "latest", fetched_ago=1000)
        row, _ = self.status_row("news", "latest")
        self.assertEqual(row["status"], "stale")
        self.assertGreaterEqual(row["age_seconds"], 1000)

    def test_failed_after_success_and_fresh_despite_failed_attempt(self):
        # Old success + failed last attempt -> failed.
        self.insert_snapshot_row("news", "latest", fetched_ago=7200)
        self.insert_job("news", "latest", "ConnectionError", attempted_ago=10)
        row, _ = self.status_row("news", "latest")
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["last_status"], "ConnectionError")
        self.assertIsNotNone(row["last_success"])

        # Success still within max age + failed attempt -> fresh,
        # failure still visible via last_status.
        self.insert_snapshot_row("news", "latest", fetched_ago=100)
        row, _ = self.status_row("news", "latest")
        self.assertEqual(row["status"], "fresh")
        self.assertEqual(row["last_status"], "ConnectionError")

    def test_never(self):
        self.insert_job("signals", "latest", "TimeoutError", attempted_ago=30)
        row, _ = self.status_row("signals", "latest")
        self.assertEqual(row["status"], "never")
        self.assertIsNone(row["last_success"])
        self.assertIsNone(row["age_seconds"])
        self.assertEqual(row["max_age_seconds"], 900)

    def test_default_max_ages(self):
        for dataset, expected in (
            ("news", 900),
            ("signals", 900),
            ("submissions", 3600),
            ("facts", 3600),
            ("directory", 172800),
            ("notices", 172800),
            ("listings", 172800),
            ("macro", 172800),
            ("treasury", 172800),
            ("funds", 172800),
            ("insiders", 172800),
            ("holdings", 172800),
            ("exposure", 172800),
            ("prices", 172800),
            ("actions", 172800),
            ("finra", 172800),  # unlisted -> fallback
        ):
            self.insert_snapshot_row(dataset, "x", fetched_ago=0)
            self.insert_job(dataset, "x", "ok")
            row, _ = self.status_row(dataset, "x")
            self.assertEqual(row["max_age_seconds"], expected, dataset)

    def test_summary_counts_and_pagination(self):
        self.insert_snapshot_row("news", "a", fetched_ago=10)
        self.insert_job("news", "a", "ok")
        self.insert_snapshot_row("news", "b", fetched_ago=5000)
        self.insert_job("news", "b", "ok")
        self.insert_snapshot_row("news", "c", fetched_ago=5000)
        self.insert_job("news", "c", "ValueError")
        self.insert_job("news", "d", "ValueError")
        body = self.client.get("/v1/status", params={"dataset": "news", "limit": 2}).json()
        self.assertEqual(body["total"], 4)
        self.assertEqual(len(body["datasets"]), 2)
        self.assertEqual(
            body["summary"], {"fresh": 1, "stale": 1, "failed": 1, "never": 1}
        )
        page2 = self.client.get(
            "/v1/status", params={"dataset": "news", "limit": 2, "offset": 2}
        ).json()
        self.assertEqual(len(page2["datasets"]), 2)
        self.assertEqual(page2["summary"], body["summary"])

    def test_market_batches_summary(self):
        self.insert_batch("archive", "prices", "ABC-2026", observed_ago=3600)
        self.insert_batch("archive", "prices", "XYZ-2026", observed_ago=7200)
        self.insert_batch("dolt", "prices", "2026-01-01", observed_ago=300000)
        body = self.client.get("/v1/status").json()
        market = {(m["provider"], m["kind"]): m for m in body["market"]}
        archive = market[("archive", "prices")]
        self.assertEqual(archive["status"], "fresh")
        self.assertEqual(archive["batches"], 2)
        self.assertGreaterEqual(archive["age_seconds"], 3600)
        self.assertLess(archive["age_seconds"], 7200)  # latest, not oldest
        self.assertEqual(archive["max_age_seconds"], 172800)
        self.assertEqual(market[("dolt", "prices")]["status"], "stale")

    def test_massive_hidden_without_display_rights(self):
        self.insert_prices(fetched_ago=10, source=MASSIVE_URL)
        self.insert_batch("massive", "prices", "ABC-2026", observed_ago=10,
                          source=MASSIVE_URL)
        self.insert_batch("archive", "prices", "ABC-2026", observed_ago=10)
        body = self.client.get("/v1/status").json()
        self.assertFalse(
            any(r["dataset"] == "prices" for r in body["datasets"]), body["datasets"]
        )
        self.assertFalse(any(m["provider"] == "massive" for m in body["market"]))
        self.assertTrue(any(m["provider"] == "archive" for m in body["market"]))
        with patch.dict("os.environ", {"MASSIVE_DISPLAY_AUTHORIZED": "yes"}):
            body = self.client.get("/v1/status").json()
            self.assertTrue(any(r["dataset"] == "prices" for r in body["datasets"]))
            self.assertTrue(any(m["provider"] == "massive" for m in body["market"]))

    def test_missing_db_503_no_creation(self):
        ingest.DB = self.tmp / "missing.sqlite"
        response = self.client.get("/v1/status")
        self.assertEqual(response.status_code, 503)
        self.assertFalse(ingest.DB.exists())


class EnvOverrideTests(FreshnessBase):
    def test_per_dataset_override(self):
        self.insert_snapshot_row("news", "latest", fetched_ago=100)
        self.insert_job("news", "latest", "ok")
        with patch.dict("os.environ", {"FRESHNESS_MAX_AGE_NEWS": "60"}):
            row, _ = self.status_row("news", "latest")
            self.assertEqual(row["max_age_seconds"], 60)
            self.assertEqual(row["status"], "stale")

    def test_global_override_and_per_dataset_wins(self):
        self.insert_snapshot_row("news", "latest", fetched_ago=100)
        self.insert_job("news", "latest", "ok")
        with patch.dict("os.environ", {"FRESHNESS_MAX_AGE_SECONDS": "60"}):
            row, _ = self.status_row("news", "latest")
            self.assertEqual(row["max_age_seconds"], 60)
            self.assertEqual(row["status"], "stale")
        with patch.dict(
            "os.environ",
            {"FRESHNESS_MAX_AGE_SECONDS": "60", "FRESHNESS_MAX_AGE_NEWS": "9000"},
        ):
            row, _ = self.status_row("news", "latest")
            self.assertEqual(row["max_age_seconds"], 9000)
            self.assertEqual(row["status"], "fresh")

    def test_invalid_env_status_503_but_reads_fall_back(self):
        self.insert_prices(fetched_ago=10)
        for bad in ("abc", "-5", "1.5"):
            with patch.dict("os.environ", {"FRESHNESS_MAX_AGE_NEWS": bad}):
                response = self.client.get("/v1/status")
                self.assertEqual(response.status_code, 503, bad)
                self.assertEqual(response.json()["detail"], "INVALID_FRESHNESS_MAX_AGE")
                self.assertEqual(response.json()["variable"], "FRESHNESS_MAX_AGE_NEWS")
        # Data reads never break on freshness config: built-in default.
        with patch.dict("os.environ", {"FRESHNESS_MAX_AGE_PRICES": "abc"}):
            response = self.client.get("/v1/data/prices/ABC")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["freshness"]["max_age_seconds"], 172800)


class FreshnessBlockTests(FreshnessBase):
    def test_dataset_rows_freshness_block(self):
        self.insert_prices(fetched_ago=100)
        body = self.client.get("/v1/data/prices/ABC").json()
        # Existing fields unchanged.
        self.assertEqual(body["total"], 1)
        # Stored fields preserved; volume serves as the exact decimal
        # string it was stored as (canonical form).
        for key, value in PRICES_BODY[0].items():
            self.assertEqual(body["data"][0][key], value)
        self.assertIn("currency", body["data"][0])
        self.assertIn("source_sha256", body)
        self.assertIn("evidence", body)
        freshness = body["freshness"]
        self.assertEqual(freshness["status"], "fresh")
        self.assertFalse(freshness["stale"])
        self.assertEqual(freshness["max_age_seconds"], 172800)
        self.assertGreaterEqual(freshness["age_seconds"], 100)
        self.assertEqual(freshness["last_success"], body["stored_at"])

    def test_failed_refresh_still_serves_last_verified_data(self):
        # Scraper failure must not break reads: old snapshot + failed
        # job still serves, labelled stale/failed.
        self.insert_prices(fetched_ago=7200, job_status="ConnectionError")
        with patch.dict("os.environ", {"FRESHNESS_MAX_AGE_PRICES": "900"}):
            response = self.client.get("/v1/data/prices/ABC")
            self.assertEqual(response.status_code, 200)
            body = response.json()
            for key, value in PRICES_BODY[0].items():
                self.assertEqual(body["data"][0][key], value)
            freshness = body["freshness"]
            self.assertTrue(freshness["stale"])
            self.assertEqual(freshness["status"], "failed")
            self.assertGreaterEqual(freshness["age_seconds"], 7200)
            self.assertEqual(freshness["max_age_seconds"], 900)
            row, _ = self.status_row("prices", "ABC")
            self.assertEqual(row["status"], "failed")

    def test_market_and_combine_freshness_blocks(self):
        ensure_market_tables()
        self.insert_batch("archive", "prices", "ABC-2026", observed_ago=3600)
        rows = [{"provider": "archive", "date": "2025-01-02", "close": "10",
                 "basis": "raw", "evidence": {"id": "a"}}]

        def fake(symbol, kind, start, end, provider, limit=None, offset=0):
            return rows, len(rows), {"complete": True, "incomplete_partitions": []}

        with patch.object(api, "all_observations", fake):
            body = self.client.get(
                "/v1/stocks/ABC/market/prices?provider=archive"
                "&start=2025-01-01&end=2025-01-31"
            ).json()
            self.assertEqual(body["total"], 1)  # existing fields intact
            for key, value in rows[0].items():
                self.assertEqual(body["data"][0][key], value)
            self.assertEqual(body["data"][0]["adjustment_basis"], "raw")
            freshness = body["freshness"]
            self.assertEqual(freshness["status"], "fresh")
            self.assertFalse(freshness["stale"])
            self.assertGreaterEqual(freshness["age_seconds"], 3600)
            self.assertEqual(freshness["max_age_seconds"], 172800)
            self.assertIsNotNone(freshness["last_success"])

            combined = self.client.get(
                "/v1/stocks/ABC/combined/prices?start=2025-01-01&end=2025-01-31"
            ).json()
            self.assertIn("groups", combined)
            self.assertEqual(combined["freshness"]["status"], "fresh")
            self.assertGreaterEqual(combined["freshness"]["age_seconds"], 3600)

    def test_market_freshness_excludes_massive_batches(self):
        ensure_market_tables()
        self.insert_batch("archive", "prices", "ABC-2026", observed_ago=300000)
        self.insert_batch("massive", "prices", "ABC-2026", observed_ago=10,
                          source=MASSIVE_URL)
        rows = [{"provider": "archive", "date": "2025-01-02", "close": "10"}]

        def fake(symbol, kind, start, end, provider, limit=None, offset=0):
            return rows, len(rows), {"complete": True, "incomplete_partitions": []}

        with patch.object(api, "all_observations", fake):
            body = self.client.get(
                "/v1/stocks/ABC/market/prices?provider=combined"
                "&start=2025-01-01&end=2025-01-31"
            ).json()
        # Massive batch is newest but hidden: freshness uses archive.
        self.assertTrue(body["freshness"]["stale"])
        self.assertGreaterEqual(body["freshness"]["age_seconds"], 300000)

    def test_session_freshness_block(self):
        ensure_market_tables()
        raw = b"dolt-raw-bytes"
        digest = hashlib.sha256(raw).hexdigest()
        payload = json.dumps(
            {"symbol": "ABC", "date": "2025-01-02", "close": "10", "basis": "raw"}
        )
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "INSERT OR REPLACE INTO batches(provider,kind,partition,observed,digest,source,raw) VALUES(?,?,?,?,?,?,?)",
                ("dolt", "prices", "2025-01-02", stamp(3600), digest,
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
        body = self.client.get("/v1/session/2025-01-02/prices").json()
        self.assertEqual(body["total"], 1)
        self.assertEqual(body["data"][0]["symbol"], "ABC")
        self.assertEqual(body["freshness"]["status"], "fresh")
        self.assertGreaterEqual(body["freshness"]["age_seconds"], 3600)
        self.assertEqual(body["freshness"]["max_age_seconds"], 172800)


if __name__ == "__main__":
    unittest.main()
