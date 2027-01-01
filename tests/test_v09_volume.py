"""Fractional volume: exact Decimal end to end, never rounded.

Breaking-change contract under test: price-bar volume is a canonical
exact decimal string everywhere (ingest, storage, API), e.g.
"32543793.168332" for a fractional Massive volume and "240" (never
240 or "240.0") for an integer volume. Legacy stored integer volumes
still serve, converted to the canonical string on read/backfill.
"""

import json
import os
import sqlite3
import tempfile
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from us_equity_data_api.collectors import archive as backfill
from us_equity_data_api.collectors import dolt
from us_equity_data_api.collectors import massive as grouped
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.api import provenance
from us_equity_data_api.collectors import sources

FRACTIONAL = "32543793.168332"
KEY = "test-only-key-0123456789abcdefxyz"


def bar(volume, day="2025-01-02"):
    return market.bar("ABC", day, 10, 11, 9, 10, volume, "raw")


class CanonicalVolume(unittest.TestCase):
    def test_fractional_exact_round_trip(self):
        self.assertEqual(market.canonical_volume(FRACTIONAL), FRACTIONAL)
        self.assertEqual(
            market.canonical_volume(Decimal(FRACTIONAL)), FRACTIONAL)
        self.assertEqual(
            market.canonical_volume(32543793.168332), FRACTIONAL)
        row = bar(FRACTIONAL)
        self.assertEqual(row["volume"], FRACTIONAL)
        self.assertIsInstance(row["volume"], str)
        market.validate_price_row(row)
        # JSON storage round-trip keeps the exact string.
        stored = json.loads(json.dumps(row))
        self.assertEqual(stored["volume"], FRACTIONAL)
        market.validate_price_row(stored)

    def test_integer_volumes_canonical_string(self):
        for value in (240, "240", "240.0", "240.000", "2.4e2", 240.0,
                      Decimal("240.00")):
            self.assertEqual(market.canonical_volume(value), "240", value)
            self.assertEqual(bar(value)["volume"], "240", value)
        self.assertEqual(market.canonical_volume(0), "0")
        self.assertEqual(market.canonical_volume("-0.0"), "0")
        self.assertEqual(market.canonical_volume("0.5000"), "0.5")

    def test_no_rounding_many_decimal_places(self):
        many = "0.123456789012345678901234567891"  # 30 decimal places
        self.assertEqual(market.canonical_volume(many), many)
        big = "123456789.123456789012345678901234"
        self.assertEqual(market.canonical_volume(big), big)
        self.assertEqual(bar(big)["volume"], big)
        # A float input is taken at its exact repr, never extended.
        self.assertEqual(market.canonical_volume(0.1), "0.1")

    def test_rejections(self):
        for bad in (-1, "-1", "-0.5", "abc", "", " ", None, True, False,
                    "NaN", "Infinity", "-Infinity", float("nan"),
                    float("inf"), "1000000000000001", "1e16",
                    Decimal("1E+30"), "1e-31", [240], {"v": 240}):
            with self.assertRaises(ValueError, msg=repr(bad)):
                market.canonical_volume(bad)
            with self.assertRaises(ValueError, msg=repr(bad)):
                bar(bad)

    def test_validate_price_row_contract(self):
        row = bar(FRACTIONAL)
        market.validate_price_row(row)
        market.validate_price_row(dict(row, volume="240"))
        for bad in (240, 240.0, "240.0", "-1", "abc", "NaN", None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                market.validate_price_row(dict(row, volume=bad))

    def test_enrich_legacy_and_fractional(self):
        legacy = {"symbol": "ABC", "date": "2025-01-02", "open": "10",
                  "high": "11", "low": "9", "close": "10", "volume": 240,
                  "basis": "unspecified"}
        self.assertEqual(
            market.enrich_price_row(legacy)["volume"], "240")
        self.assertEqual(
            market.enrich_price_row(
                dict(legacy, volume="240.0"))["volume"], "240")
        self.assertEqual(
            market.enrich_price_row(
                dict(legacy, volume=FRACTIONAL))["volume"], FRACTIONAL)
        with self.assertRaises(ValueError):
            market.enrich_price_row(dict(legacy, volume=-1))


class GroupedMassive(unittest.TestCase):
    DOC = ('{"status":"OK","adjusted":false,"resultsCount":1,'
           '"results":[{"T":"ABC","o":10,"h":11,"l":9,"c":10,'
           '"v":32543793.168332}]}')

    def test_grouped_parse_fractional(self):
        # The collector parses JSON numbers as Decimal.
        data = json.loads(self.DOC, parse_float=Decimal)
        row = grouped.parse("prices", "2025-01-02", data)[0]
        self.assertEqual(row["volume"], FRACTIONAL)
        market.validate_price_row(row)
        # String and float forms of the same value also land exactly.
        for value in (FRACTIONAL, 32543793.168332, Decimal(FRACTIONAL)):
            doc = {"status": "OK", "adjusted": False, "results": [
                {"T": "ABC", "o": 10, "h": 11, "l": 9, "c": 10,
                 "v": value}]}
            self.assertEqual(
                grouped.parse("prices", "2025-01-02", doc)[0]["volume"],
                FRACTIONAL, value)
        doc = {"status": "OK", "adjusted": False, "results": [
            {"T": "ABC", "o": 10, "h": 11, "l": 9, "c": 10, "v": 240}]}
        self.assertEqual(
            grouped.parse("prices", "2025-01-02", doc)[0]["volume"],
            "240")

    def test_grouped_sync_stores_fractional(self):
        captured = {}

        def fake_get(url, token=None):
            if "/aggs/grouped/" in url:
                return self.DOC.encode()
            return b'{"status":"OK","resultsCount":0,"results":[]}'

        def fake_put(provider, kind, partition, url, raw, rows,
                     rejected=(), **provenance):
            captured[kind] = (raw, rows)

        with patch.object(grouped, "get", fake_get), \
                patch.object(grouped, "put", fake_put), \
                patch.object(grouped, "min_interval_seconds",
                             lambda env=None: 0), \
                patch.object(grouped.time, "sleep", lambda s: None):
            grouped._sync(date(2025, 1, 2), date(2025, 1, 2), "token")
        raw, rows = captured["prices"]
        self.assertEqual(rows[0]["volume"], FRACTIONAL)
        # Stored raw pages keep the provider number verbatim.
        self.assertIn(FRACTIONAL.encode(), raw)
        json.loads(raw)  # still plain JSON, no Decimal leakage


class DoltAndArchive(unittest.TestCase):
    def test_dolt_fractional_and_zero_activity(self):
        records = [
            {"act_symbol": "ABC", "date": "2025-01-02", "open": "10",
             "high": "11", "low": "9", "close": "10",
             "volume": FRACTIONAL},
            {"act_symbol": "XYZ", "date": "2025-01-02", "open": 10,
             "high": 11, "low": 9, "close": 10, "volume": 0},
        ]

        def loader(sql, ref):
            rows = [{"n": len(records)}] if "count(*)" in sql else records
            return json.dumps({
                "query_execution_status": "Success",
                "repository_owner": "post-no-preference",
                "repository_name": "stocks",
                "sql_query": sql,
                "commit_ref": ref,
                "rows": rows,
            }).encode()

        captured = {}

        def store(provider, kind, partition, url, raw, rows,
                  rejected=(), **provenance):
            captured["rows"] = rows

        dolt.ingest("ohlcv", "2025-01-02", "2025-01-02", "master",
                    loader=loader, store=store)
        by_symbol = {r["symbol"]: r for r in captured["rows"]}
        self.assertEqual(by_symbol["ABC"]["volume"], FRACTIONAL)
        self.assertEqual(by_symbol["ABC"]["activity"], "reported_volume")
        self.assertEqual(by_symbol["XYZ"]["volume"], "0")
        self.assertEqual(by_symbol["XYZ"]["activity"], "zero_volume")

    def test_archive_fractional(self):
        raw = json.dumps({
            "symbol": "ABC", "year": 2025, "period": "day",
            "prices": [
                {"date": "2025-01-02", "open": 10, "hi": 11, "lo": 9,
                 "close": 10, "volume": 32543793.168332},
                {"date": "2025-01-03", "open": 10, "hi": 11, "lo": 9,
                 "close": 10, "volume": 240},
            ],
        }).encode()
        # The exact provider digits are in the raw bytes; a binary
        # float round-trip in the fixture would hide a parse bug.
        self.assertIn(FRACTIONAL.encode(), raw)
        captured = {}

        def store(provider, kind, partition, url, payload, rows,
                  rejected=()):
            captured["rows"] = rows
            captured["rejected"] = rejected

        market.archive("ABC", 2025, raw=raw, store=store)
        self.assertEqual(captured["rejected"], [])
        self.assertEqual(
            [r["volume"] for r in captured["rows"]], [FRACTIONAL, "240"])


class ManualCsv(unittest.TestCase):
    HEADER = b"symbol,currency,date,open,high,low,close,volume\n"

    def test_csv_fractional_and_integer(self):
        rows = sources.bars(
            self.HEADER
            + b"ABC,USD,2025-01-02,10,11,9,10,32543793.168332\n"
            + b"ABC,USD,2025-01-03,10,11,9,10,240.0\n",
            "ABC",
        )
        self.assertEqual(
            [r["volume"] for r in rows], [FRACTIONAL, "240"])

    def test_csv_rejections(self):
        for bad in (b"-1", b"abc", b"NaN", b"Infinity",
                    b"1000000000000001"):
            with self.assertRaises(ValueError, msg=bad):
                sources.bars(
                    self.HEADER
                    + b"ABC,USD,2025-01-02,10,11,9,10," + bad + b"\n",
                    "ABC",
                )


class StorageAndBackfill(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        setting = patch.object(ingest, "DB", Path(tmp.name) / "test.db")
        setting.start()
        self.addCleanup(setting.stop)

    def _payloads(self):
        with sqlite3.connect(ingest.DB) as db:
            return [json.loads(r[0]) for r in db.execute(
                "SELECT payload FROM observations WHERE kind='prices' "
                "ORDER BY day")]

    def test_storage_round_trip(self):
        row = market.bar("ABC", "2025-01-02", 10, 11, 9, 10, FRACTIONAL,
                         "unspecified", provider="archive")
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/us/"
                   "symbol/ABC/prices/2025.json", b'{"v":1}', [row])
        stored = self._payloads()
        self.assertEqual(stored[0]["volume"], FRACTIONAL)
        self.assertIsInstance(stored[0]["volume"], str)

    def test_backfill_migrates_legacy_integer_volume(self):
        legacy = {"symbol": "ABC", "date": "2025-01-02", "open": "10",
                  "high": "11", "low": "9", "close": "10", "volume": 240,
                  "basis": "unspecified"}
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/us/"
                   "symbol/ABC/prices/2025.json", b'{"v":1}', [legacy])
        report = backfill.identity_backfill()
        self.assertGreaterEqual(report["changed_rows"], 1)
        self.assertEqual(self._payloads()[0]["volume"], "240")
        # Idempotent: the canonical string needs no further change
        # for volume (identity fields may already be settled too).
        before = self._payloads()
        backfill.identity_backfill()
        self.assertEqual(self._payloads(), before)


class ApiVolume(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        setting = patch.object(ingest, "DB", Path(tmp.name) / "test.db")
        setting.start()
        self.addCleanup(setting.stop)
        env = patch.dict(os.environ, {"DATA_API_KEY": KEY})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("MASSIVE_DISPLAY_AUTHORIZED", None)
        import us_equity_data_api.api.routes as api
        from fastapi.testclient import TestClient

        api._reset_limits()
        self.addCleanup(api._reset_limits)
        self.client = TestClient(api.app)
        self.addCleanup(self.client.close)
        self.headers = {"Authorization": "Bearer " + KEY}

    def test_dataset_prices_fractional_and_integer(self):
        ingest.save(
            "prices", "ABC", "https://example.org/prices.csv",
            b"symbol,currency,date,open,high,low,close,volume\n"
            b"ABC,USD,2025-01-02,10,11,9,10,32543793.168332\n"
            b"ABC,USD,2025-01-03,10,11,9,10,240.0\n",
        )
        body = self.client.get("/v1/data/prices/ABC",
                               headers=self.headers).json()
        self.assertEqual(
            [r["volume"] for r in body["data"]], [FRACTIONAL, "240"])
        self.assertTrue(
            all(isinstance(r["volume"], str) for r in body["data"]))

    def test_market_prices_fractional_and_legacy_integer(self):
        row = market.bar("ABC", "2025-01-02", 10, 11, 9, 10, FRACTIONAL,
                         "unspecified", provider="archive")
        legacy = dict(row, date="2025-01-03", volume=240)
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/us/"
                   "symbol/ABC/prices/2025.json", b'{"v":1}',
                   [row, legacy])
        response = self.client.get(
            "/v1/stocks/ABC/market/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31", headers=self.headers)
        self.assertEqual(response.status_code, 200, response.text)
        data = response.json()["data"]
        self.assertEqual(
            [(r["date"], r["volume"]) for r in data],
            [("2025-01-02", FRACTIONAL), ("2025-01-03", "240")])
        self.assertTrue(
            all(isinstance(r["volume"], str) for r in data))

    def test_surface_price_fields(self):
        surface = provenance.surface_price_fields
        self.assertEqual(surface({"volume": 240})["volume"], "240")
        self.assertEqual(surface({"volume": "240.0"})["volume"], "240")
        self.assertEqual(
            surface({"volume": FRACTIONAL})["volume"], FRACTIONAL)
        # Invalid legacy values are left untouched, never rounded.
        self.assertEqual(surface({"volume": -1})["volume"], -1)
        self.assertEqual(surface({"volume": "abc"})["volume"], "abc")


if __name__ == "__main__":
    unittest.main()
