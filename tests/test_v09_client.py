"""Slice C tests: DataClient.from_env, /v1/status configured
providers + row counts, scheduler-health configured providers, and
the Twelve Data adapter. All fixtures synthetic, fetch/store
mocked; no network, no live keys, no live verification claimed.
"""

import json
import os
import sqlite3
import sys
import tempfile
import types
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

import us_equity_data_api.api.routes as api
from us_equity_data_api import client as client_module
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.collectors import twelvedata
from us_equity_data_api.api.routes import app
from us_equity_data_api.client import DataClient

KEY = "test-only-key-0123456789abcdefxyz"
# Obviously-fake sentinels: asserted absent from every response.
SECRETS = {
    "DATA_USER_AGENT": "Sentinel Project sentinel-contact@university.edu",
    "MASSIVE_API_KEY": "sentinel-massive-value-0001",
    "TWELVE_DATA_API_KEY": "sentinel-twelvedata-value-0002",
    "NEWS_API_KEY": "sentinel-news-value-0003",
}


def stamp(seconds_ago=0):
    return (datetime.now(UTC) - timedelta(seconds=seconds_ago)).isoformat()


class FromEnvTests(unittest.TestCase):
    def test_defaults_loopback_8090(self):
        client = DataClient.from_env(env={"DATA_API_KEY": KEY})
        self.assertEqual(client.base_url, "http://127.0.0.1:8090")

    def test_host_port_from_env(self):
        client = DataClient.from_env(
            env={"DATA_API_KEY": KEY, "DATA_HOST": "localhost",
                 "DATA_PORT": "9001"}
        )
        self.assertEqual(client.base_url, "http://localhost:9001")

    def test_bind_all_host_maps_to_loopback(self):
        for host in ("0.0.0.0", "::"):
            client = DataClient.from_env(
                env={"DATA_API_KEY": KEY, "DATA_HOST": host,
                     "DATA_PORT": "8090"}
            )
            self.assertEqual(client.base_url, "http://127.0.0.1:8090")

    def test_ipv6_loopback_bracketed(self):
        client = DataClient.from_env(
            env={"DATA_API_KEY": KEY, "DATA_HOST": "::1", "DATA_PORT": 8091}
        )
        self.assertEqual(client.base_url, "http://[::1]:8091")

    def test_base_url_wins_over_host_port(self):
        client = DataClient.from_env(env={
            "DATA_API_KEY": KEY,
            "DATA_BASE_URL": "https://data.example.com/",
            "DATA_HOST": "localhost",
            "DATA_PORT": "9001",
        })
        self.assertEqual(client.base_url, "https://data.example.com")

    def test_constructor_args_override_env(self):
        env = {"DATA_API_KEY": "env-key-value", "DATA_HOST": "localhost",
               "DATA_PORT": "9001",
               "DATA_BASE_URL": "https://env.example.com"}
        client = DataClient.from_env(
            base_url="https://arg.example.com", api_key=KEY, env=env
        )
        self.assertEqual(client.base_url, "https://arg.example.com")
        self.assertEqual(client._api_key, KEY)
        client = DataClient.from_env(host="127.0.0.1", port=1234, env={
            "DATA_API_KEY": KEY, "DATA_HOST": "localhost",
            "DATA_PORT": "9001",
        })
        self.assertEqual(client.base_url, "http://127.0.0.1:1234")

    def test_missing_key_name_only_error(self):
        for env in ({}, {"DATA_API_KEY": "  "}):
            with self.assertRaises(ValueError) as caught:
                DataClient.from_env(env=env)
            self.assertIn("DATA_API_KEY", str(caught.exception))

    def test_bad_port_name_only_error(self):
        for port in ("abc", "0", "70000"):
            with self.assertRaises(ValueError) as caught:
                DataClient.from_env(
                    env={"DATA_API_KEY": KEY, "DATA_PORT": port}
                )
            self.assertIn("DATA_PORT", str(caught.exception))
            self.assertNotIn(KEY, str(caught.exception))

    def test_http_non_loopback_base_url_refused(self):
        with self.assertRaises(ValueError):
            DataClient.from_env(env={
                "DATA_API_KEY": KEY,
                "DATA_BASE_URL": "http://example.com",
            })

    def test_config_load_probed_when_present(self):
        fake = types.ModuleType("us_equity_data_api.config")
        calls = []

        def load_env():
            calls.append(True)
            os.environ["DATA_API_KEY"] = KEY
            os.environ["DATA_PORT"] = "8123"

        fake.load_env = load_env
        with patch.dict(sys.modules, {"us_equity_data_api.config": fake}):
            with patch.dict("os.environ", {}, clear=True):
                client = DataClient.from_env()
        self.assertEqual(calls, [True])
        self.assertEqual(client.base_url, "http://127.0.0.1:8123")

    def test_tls_env_derives_https_via_config(self):
        try:
            from us_equity_data_api import config  # noqa: F401
        except ImportError:
            self.skipTest("config.py not present")
        client = DataClient.from_env(env={
            "DATA_API_KEY": KEY, "DATA_HOST": "data.example.com",
            "DATA_PORT": "8443", "DATA_TLS_CERT": "/tmp/cert.pem",
            "DATA_TLS_KEY": "/tmp/key.pem",
        })
        self.assertEqual(client.base_url, "https://data.example.com:8443")

    def test_absent_config_falls_back_to_environ(self):
        with patch.dict(sys.modules, {"us_equity_data_api.config": None}):
            with patch.dict("os.environ", {"DATA_API_KEY": KEY}, clear=True):
                client = DataClient.from_env()
        self.assertEqual(client.base_url, "http://127.0.0.1:8090")

    def _capture_headers(self, client):
        captured = {}

        class Fake:
            headers = {"content-type": "application/json"}

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def raise_for_status(self):
                pass

            def iter_bytes(self):
                yield b"{}"

        def stream(method, url, params=None, headers=None, **kwargs):
            captured.update(method=method, url=url, headers=headers)
            return Fake()

        with patch.object(client_module.httpx, "stream", stream):
            client.request("status")
        return captured

    def test_from_env_key_sent_as_bearer(self):
        client = DataClient.from_env(env={"DATA_API_KEY": KEY})
        captured = self._capture_headers(client)
        self.assertEqual(
            captured["headers"], {"Authorization": "Bearer " + KEY}
        )
        self.assertEqual(captured["url"], "http://127.0.0.1:8090/v1/status")

    def test_constructor_key_overrides_env_at_request_time(self):
        client = DataClient("https://example.com", api_key=KEY)
        with patch.dict("os.environ", {"DATA_API_KEY": "other-value"}):
            captured = self._capture_headers(client)
        self.assertEqual(
            captured["headers"], {"Authorization": "Bearer " + KEY}
        )

    def test_env_key_fallback_preserved_without_constructor_key(self):
        client = DataClient("https://example.com")
        with patch.dict("os.environ", {"DATA_API_KEY": KEY}):
            captured = self._capture_headers(client)
        self.assertEqual(
            captured["headers"], {"Authorization": "Bearer " + KEY}
        )

    def test_provider_pinning_including_twelvedata(self):
        client = DataClient("https://example.com", api_key=KEY)
        page = {"provider": "twelvedata", "complete": True, "data": []}
        with patch.object(client, "request", return_value=page):
            self.assertEqual(
                client.market("ABC", "twelvedata"), page
            )
        with self.assertRaises(ValueError):
            client.market("ABC", "not-a-provider")
        with self.assertRaises(ValueError):
            client.market("ABC", None)


class StatusBase(unittest.TestCase):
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
        for name in (*SECRETS, "NEWS_SYMBOLS", "MASSIVE_DISPLAY_AUTHORIZED"):
            os.environ.pop(name, None)
        api._reset_limits()
        self.addCleanup(api._reset_limits)
        ingest.save(
            "directory", "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            b'{"fields":["cik","ticker","name","exchange"],'
            b'"data":[[1,"ABC","Example","X"]]}',
        )
        ensure = getattr(market, "ensure_schema", None)
        if callable(ensure):
            ensure()
        else:
            with ingest.connect() as db:
                market.init(db)
        self.client = TestClient(
            app, headers={"Authorization": "Bearer " + KEY}
        )

    def insert(self, sql, params):
        with sqlite3.connect(ingest.DB) as db:
            db.execute(sql, params)
            db.commit()


class StatusConfiguredProvidersTests(StatusBase):
    def test_unconfigured_all_false(self):
        body = self.client.get("/v1/status").json()
        self.assertEqual(
            body["configured_providers"],
            {"sec": False, "massive": False, "twelvedata": False,
             "news": False},
        )

    def test_configured_true_and_no_secret_values(self):
        with patch.dict("os.environ", SECRETS):
            response = self.client.get("/v1/status")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["configured_providers"],
            {"sec": True, "massive": True, "twelvedata": True,
             "news": True},
        )
        for value in SECRETS.values():
            self.assertNotIn(value, response.text)

    def test_configured_providers_matches_config_module(self):
        # config.py is the single source of truth for the mapping.
        try:
            from us_equity_data_api import config
        except ImportError:
            self.skipTest("config.py not present")
        env = dict(SECRETS)
        self.assertEqual(
            api._configured_providers(env), config.configured_providers(env)
        )
        self.assertEqual(
            api._configured_providers({}), config.configured_providers({})
        )

    def test_row_counts_and_freshness_present(self):
        self.insert(
            "INSERT OR REPLACE INTO jobs(dataset,identity,attempted,status)"
            " VALUES(?,?,?,?)",
            ("news", "latest", stamp(), "ok"),
        )
        self.insert(
            "INSERT OR REPLACE INTO snapshots"
            "(dataset,identity,source,fetched,sha256,body)"
            " VALUES(?,?,?,?,?,?)",
            ("news", "latest", "https://www.federalreserve.gov/feed",
             stamp(), "0" * 64, "[]"),
        )
        self.insert(
            "INSERT OR REPLACE INTO batches"
            "(provider,kind,partition,observed,digest,source,raw)"
            " VALUES(?,?,?,?,?,?,?)",
            ("archive", "prices", "ABC-2026", stamp(), "1" * 64,
             "https://securities-js.github.io/market-data/x", b"raw"),
        )
        for day in ("2026-01-02", "2026-01-05"):
            self.insert(
                "INSERT INTO observations"
                "(provider,kind,partition,symbol,day,payload)"
                " VALUES(?,?,?,?,?,?)",
                ("archive", "prices", "ABC-2026", "ABC", day, "{}"),
            )
        body = self.client.get("/v1/status").json()
        counts = body["row_counts"]
        self.assertEqual(counts["datasets"]["directory"], 1)
        self.assertEqual(counts["datasets"]["news"], 1)
        self.assertEqual(counts["market"]["archive/prices"], 2)
        self.assertEqual(counts["tables"]["observations"], 2)
        self.assertEqual(counts["tables"]["batches"], 1)
        self.assertGreaterEqual(counts["tables"]["snapshots"], 2)
        self.assertGreaterEqual(counts["tables"]["jobs"], 1)
        # Freshness verified present at every level it already had.
        self.assertIn("freshness", body)
        self.assertIn("stale", body)
        news = [d for d in body["datasets"] if d["dataset"] == "news"]
        self.assertEqual(news[0]["freshness"]["status"], "fresh")
        archive = [m for m in body["market"] if m["provider"] == "archive"]
        self.assertEqual(archive[0]["freshness"]["status"], "fresh")

    def test_row_counts_hide_massive_without_display_rights(self):
        self.insert(
            "INSERT OR REPLACE INTO batches"
            "(provider,kind,partition,observed,digest,source,raw)"
            " VALUES(?,?,?,?,?,?,?)",
            ("massive", "prices", "2026-01-02", stamp(), "2" * 64,
             "https://api.massive.com/v2/aggs/grouped/x", b"raw"),
        )
        self.insert(
            "INSERT INTO observations"
            "(provider,kind,partition,symbol,day,payload)"
            " VALUES(?,?,?,?,?,?)",
            ("massive", "prices", "2026-01-02", "ABC", "2026-01-02", "{}"),
        )
        body = self.client.get("/v1/status").json()
        self.assertNotIn("massive/prices", body["row_counts"]["market"])
        self.assertEqual(body["row_counts"]["tables"]["batches"], 0)
        self.assertEqual(body["row_counts"]["tables"]["observations"], 0)

    def test_scheduler_health_configured_providers_no_secrets(self):
        env = dict(SECRETS, DATA_DB=str(self.tmp / "test.sqlite"))
        with patch.dict("os.environ", env):
            response = self.client.get("/v1/scheduler/health")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(
            body["configured_providers"],
            {"sec": True, "massive": True, "twelvedata": True,
             "news": True},
        )
        self.assertNotIn("state_path", body)
        for value in SECRETS.values():
            self.assertNotIn(value, response.text)


TD_RESPONSE = {
    "meta": {
        "symbol": "ABC",
        "interval": "1day",
        "currency": "USD",
        "exchange": "NASDAQ",
        "mic_code": "XNAS",
        "type": "Common Stock",
    },
    "values": [
        {"datetime": "2026-01-05", "open": "10.5", "high": "11",
         "low": "10", "close": "10.8", "volume": "1200.5"},
        {"datetime": "2026-01-02", "open": "10", "high": "10.6",
         "low": "9.9", "close": "10.5", "volume": "1000"},
        {"datetime": "2026-01-06", "open": "bad", "high": "11",
         "low": "10", "close": "10.9", "volume": "10"},
    ],
    "status": "ok",
}


class TwelveDataParseTests(unittest.TestCase):
    def test_parse_rows_provenance_and_quarantine(self):
        rows, rejected = twelvedata.parse("ABC", TD_RESPONSE)
        self.assertEqual([r["date"] for r in rows],
                         ["2026-01-02", "2026-01-05"])  # ascending
        self.assertEqual(rejected, [("2026-01-06",
                                     "invalid or incomplete OHLCV")])
        row = rows[0]
        self.assertEqual(row["provider"], "twelvedata")
        self.assertEqual(row["open"], "10")
        # Canonical exact decimal-string volume (fractional-volume
        # contract); fractional values preserved, never rounded.
        self.assertEqual(row["volume"], "1000")
        self.assertEqual(rows[1]["volume"], "1200.5")
        self.assertEqual(row["currency"], "USD")
        self.assertEqual(row["exchange_mic"], "XNAS")
        self.assertEqual(row["adjustment_basis"], "unknown")
        self.assertIn("no adjustment basis",
                      row["adjustment_basis_source"])
        self.assertEqual(row["display_rights"], "not_granted_by_this_api")
        self.assertIs(row["valuation_eligible"], False)
        self.assertIs(row["live_use_allowed"], False)
        market.validate_price_row(row)

    def test_error_payload_code_only_no_message_echo(self):
        data = {"code": 429, "message": "sentinel-provider-message",
                "status": "error"}
        with self.assertRaises(ValueError) as caught:
            twelvedata.parse("ABC", data)
        self.assertIn("429", str(caught.exception))
        self.assertNotIn("sentinel-provider-message", str(caught.exception))

    def test_identity_and_interval_mismatch_refused(self):
        bad = json.loads(json.dumps(TD_RESPONSE))
        bad["meta"]["symbol"] = "XYZ"
        with self.assertRaises(ValueError):
            twelvedata.parse("ABC", bad)
        bad = json.loads(json.dumps(TD_RESPONSE))
        bad["meta"]["interval"] = "1h"
        with self.assertRaises(ValueError):
            twelvedata.parse("ABC", bad)

    def test_duplicate_session_refused(self):
        bad = json.loads(json.dumps(TD_RESPONSE))
        bad["values"].append(dict(bad["values"][0]))
        with self.assertRaises(ValueError):
            twelvedata.parse("ABC", bad)

    def test_source_url_allowlist_and_no_key(self):
        url = twelvedata.source_url("ABC", 100)
        self.assertTrue(url.startswith("https://api.twelvedata.com/"))
        self.assertNotIn("apikey", url.lower())
        for bad in ("https://evil.example.com/time_series",
                    "http://api.twelvedata.com/time_series",
                    "https://api.twelvedata.com/time_series?apikey=x"):
            with self.assertRaises(ValueError, msg=bad):
                twelvedata._check_url(bad)


class TwelveDataCollectTests(unittest.TestCase):
    def _collect(self, symbols=("ABC", "XYZ"), **kwargs):
        stored, fetched, sleeps = [], [], []

        def fake_fetch(url, key):
            fetched.append((url, key))
            symbol = "ABC" if "symbol=ABC" in url else "XYZ"
            data = json.loads(json.dumps(TD_RESPONSE))
            data["meta"]["symbol"] = symbol
            return json.dumps(data).encode()

        def fake_store(provider, kind, partition, url, raw, rows, rejected):
            stored.append({
                "provider": provider, "kind": kind,
                "partition": partition, "url": url, "raw": raw,
                "rows": rows, "rejected": rejected,
            })

        result = twelvedata.collect(
            list(symbols), store=fake_store, fetch_fn=fake_fetch,
            sleep=sleeps.append,
            env={"TWELVE_DATA_API_KEY": SECRETS["TWELVE_DATA_API_KEY"]},
            **kwargs,
        )
        return result, stored, fetched, sleeps

    def test_collect_stores_with_provenance_and_pacing(self):
        result, stored, fetched, sleeps = self._collect()
        self.assertEqual(result, [("ABC", 2, 1), ("XYZ", 2, 1)])
        self.assertEqual([s["provider"] for s in stored],
                         ["twelvedata", "twelvedata"])
        self.assertEqual([s["kind"] for s in stored], ["prices", "prices"])
        self.assertEqual([s["partition"] for s in stored], ["ABC", "XYZ"])
        for entry in stored:
            self.assertTrue(
                entry["url"].startswith("https://api.twelvedata.com/")
            )
            self.assertNotIn(SECRETS["TWELVE_DATA_API_KEY"], entry["url"])
            self.assertNotIn(
                SECRETS["TWELVE_DATA_API_KEY"].encode(), entry["raw"]
            )
            self.assertEqual(len(entry["rejected"]), 1)
        # One pacing sleep between the two requests, at/above the
        # free-tier 8/minute spacing (60/8 = 7.5s).
        self.assertEqual(len(sleeps), 1)
        self.assertGreaterEqual(sleeps[0], 7.5)
        self.assertEqual(
            [key for _, key in fetched],
            [SECRETS["TWELVE_DATA_API_KEY"]] * 2,
        )

    def test_missing_key_refusal_name_only_no_fetch(self):
        fetched = []
        with self.assertRaises(ValueError) as caught:
            twelvedata.collect(
                ["ABC"], store=lambda *a: None,
                fetch_fn=lambda url, key: fetched.append(url),
                env={},
            )
        self.assertIn("TWELVE_DATA_API_KEY", str(caught.exception))
        self.assertEqual(fetched, [])

    def test_daily_cap_refused_before_fetch(self):
        symbols = [f"S{i}" for i in range(twelvedata.MAX_REQUESTS_PER_DAY + 1)]
        with self.assertRaises(ValueError) as caught:
            twelvedata.collect(
                symbols, store=lambda *a: None,
                fetch_fn=lambda url, key: self.fail("must not fetch"),
                env={"TWELVE_DATA_API_KEY": "x"},
            )
        self.assertIn("800", str(caught.exception))

    def test_unsafe_symbol_and_outputsize_refused(self):
        env = {"TWELVE_DATA_API_KEY": "x"}
        for symbols, kwargs in ((["../etc"], {}), (["abc"], {}),
                                (["ABC"], {"outputsize": 5001})):
            with self.assertRaises(ValueError):
                twelvedata.collect(
                    symbols, store=lambda *a: None,
                    fetch_fn=lambda url, key: b"{}", env=env, **kwargs,
                )

    def test_real_store_refuses_until_registered(self):
        # market.PROVIDER_HOSTS has no twelvedata entry in this slice;
        # collect must refuse before spending provider quota. If the
        # coordinator registration has landed, this expectation flips
        # and the test says so instead of failing obscurely.
        if "twelvedata" in market.PROVIDER_HOSTS:
            self.skipTest("twelvedata registered in market.PROVIDER_HOSTS")
        with self.assertRaises(RuntimeError) as caught:
            twelvedata.collect(
                ["ABC"],
                fetch_fn=lambda url, key: self.fail("must not fetch"),
                env={"TWELVE_DATA_API_KEY": "x"},
            )
        self.assertIn("PROVIDER_HOSTS", str(caught.exception))

    def test_min_interval_env_override_validated(self):
        self.assertEqual(twelvedata.min_interval_seconds({}), 8.0)
        self.assertEqual(
            twelvedata.min_interval_seconds(
                {"TWELVE_DATA_MIN_INTERVAL_SECONDS": "20"}
            ),
            20.0,
        )
        with self.assertRaises(ValueError):
            twelvedata.min_interval_seconds(
                {"TWELVE_DATA_MIN_INTERVAL_SECONDS": "abc"}
            )


if __name__ == "__main__":
    unittest.main()
