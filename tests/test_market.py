import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from us_equity_data_api.collectors import massive as grouped
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market


class TestMarket(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        setting = patch.object(ingest, "DB", Path(tmp.name) / "test.db")
        setting.start()
        self.addCleanup(setting.stop)

    def test_null_open(self):
        r = market.bar("TEST", "2025-01-02", None, 15, 11, 12, 40, "unspecified")
        self.assertIsNone(r["open"])
        self.assertEqual(r["missing"], ["open"])

    def test_invalid(self):
        with self.assertRaises(ValueError):
            market.bar(
                "AAPL",
                "2026-06-22",
                297.31,
                302.42,
                297.34,
                300.13,
                16287201,
                "unspecified",
            )

    def test_archive(self):
        price = {"date": "2025-03-04", "hi": 10, "lo": 5, "close": 6, "volume": 130}
        raw = json.dumps(
            {
                "year": "2025",
                "symbol": "TEST",
                "period": "day",
                "prices": [price, dict(price, date="2025-03-05", open=1)],
            }
        ).encode()
        with patch.object(market, "get", return_value=raw):
            market.archive("TEST", 2025)
            market.archive("TEST", 2025)
            with self.assertRaises(ValueError):
                market.archive("OTHER", 2025)
        with ingest.connect() as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM observations").fetchone()[0], 1
            )
            self.assertEqual(
                db.execute("SELECT day FROM rejects").fetchone()[0], "2025-03-05"
            )

    def test_grouped(self):
        sample = {"T": "TEST", "o": 13, "c": 11, "h": 14, "l": 10, "v": 100}
        doc = {"status": "OK", "adjusted": False, "results": [sample]}
        self.assertEqual(grouped.parse("prices", "2026-01-05", doc)[0]["close"], "11")
        for edit in [
            {"adjusted": True},
            {"results": [sample, sample]},
            {"status": "ERROR"},
            {"resultsCount": 2},
        ]:
            with self.assertRaises(ValueError):
                grouped.parse("prices", "2026-01-05", dict(doc, **edit))

    def test_actions(self):
        d = "2025-03-04"
        for k, extra in [
            ("splits", {"split_to": 1, "split_from": 10, "execution_date": d}),
            (
                "dividends",
                {"currency": "USD", "ex_dividend_date": d, "cash_amount": 0.34},
            ),
        ]:
            record = {"status": "OK", "results": [dict(id="a", ticker="TEST", **extra)]}
            self.assertEqual(grouped.parse(k, d, record)[0]["symbol"], "TEST")
            with self.assertRaises(ValueError):
                grouped.parse(k, "2025-03-05", record)

    def test_dividend_currency_required(self):
        d = "2025-03-04"
        record = {
            "status": "OK",
            "results": [
                {
                    "id": "a",
                    "ticker": "TEST",
                    "ex_dividend_date": d,
                    "cash_amount": 0.34,
                }
            ],
        }
        with self.assertRaises(ValueError):
            grouped.parse("dividends", d, record)
        record["results"][0]["currency"] = "EUR"
        self.assertEqual(
            grouped.parse("dividends", d, record)[0]["currency"], "EUR"
        )

    def test_no_key(self):
        with patch.dict("os.environ", {}, clear=True), self.assertRaises(SystemExit):
            grouped.sync(date.today(), date.today())
