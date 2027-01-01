"""Slice A: missing-price taxonomy, identity, adjustment basis, typing."""

import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from us_equity_data_api.collectors import gaps
from us_equity_data_api.collectors import massive as grouped
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.collectors import universe


def bar(close=10, day="2025-01-02", basis="raw", **kw):
    return market.bar("ABC", day, close, close + 1, close - 1, close, 100,
                      basis, **kw)


class MissingPrices(unittest.TestCase):
    def test_taxonomy(self):
        c = market.classify_missing_price
        self.assertIsNone(c("2025-01-03", "2025-01-03", True, "2025-01-03"))
        self.assertEqual(c("2025-01-03", None, False, "2025-01-03"),
                         "not_in_source")
        self.assertEqual(c("2025-01-03", "2024-12-31", True, "2024-12-31"),
                         "stale_source")
        self.assertEqual(c("2025-01-03", None, True, "2024-12-31"),
                         "stale_source")
        # Older bar, source current: missing session only, not suspended.
        self.assertEqual(c("2025-01-03", "2025-01-02", True, "2025-01-03"),
                         "no_rows_in_range")
        self.assertEqual(c("2025-01-03", None, True, "2025-01-03"),
                         "no_rows_in_range")
        self.assertEqual(c("2025-01-03", None, None, None), "unknown")
        self.assertNotIn("suspended", market.MISSING_PRICE_REASONS)
        self.assertNotIn("zero", market.MISSING_PRICE_REASONS)

    def test_missing_open_is_null_never_zero(self):
        row = market.bar("ABC", "2025-01-02", None, 11, 9, 10, 0, "raw")
        self.assertIsNone(row["open"])
        self.assertEqual(row["open_null_reason"], "not_stated_by_source")
        self.assertEqual(row["volume"], "0")  # reported zero volume is data


class Identity(unittest.TestCase):
    def test_exchange_code_and_name_to_mic(self):
        for value, mic in [("Q", "XNAS"), ("N", "XNYS"), ("A", "XASE"),
                           ("P", "ARCX"), ("Z", "BATS"), ("V", "IEXG"),
                           ("NASDAQ", "XNAS"), ("NYSE", "XNYS"),
                           ("AMEX", "XASE"), ("NYSE Arca", "ARCX"),
                           ("XNAS", "XNAS")]:
            self.assertEqual(market.mic_for_exchange(value), mic, value)
        self.assertIsNone(market.mic_for_exchange("F"))
        self.assertIsNone(market.mic_for_exchange(None))
        self.assertIsNone(market.mic_for_exchange("Nowhere Exchange"))

    def test_unknown_identity_is_explicit_null_with_reason(self):
        row = bar()
        self.assertIsNone(row["currency"])
        self.assertTrue(row["currency_reason"])
        self.assertIsNone(row["exchange_mic"])
        self.assertEqual(row["exchange_mic_reason"],
                         "exchange_not_stated_by_source")
        self.assertIsNone(row["share_class"])
        self.assertTrue(row["share_class_reason"])
        self.assertEqual(row["instrument_id"], "local:ABC@UNKNOWN#UNKNOWN")
        market.validate_price_row(row)

    def test_listing_implies_usd_with_documented_basis(self):
        row = bar(exchange="N", share_class="A")
        self.assertEqual(row["exchange_mic"], "XNYS")
        self.assertEqual((row["currency"], row["currency_basis"]),
                         ("USD", "us_listing_exchange"))
        self.assertEqual(row["instrument_id"], "local:ABC@XNYS#A")
        market.validate_price_row(row)

    def test_share_class_never_inferred_from_symbol(self):
        row = market.bar("BRK.B", "2025-01-02", 10, 11, 9, 10, 1, "raw",
                         exchange="N")
        self.assertIsNone(row["share_class"])
        self.assertEqual(row["instrument_id"], "local:BRK.B@XNYS#UNKNOWN")

    def test_stated_currency_wins_and_bad_currency_rejected(self):
        row = bar(exchange="Q", currency="EUR")
        self.assertEqual((row["currency"], row["currency_basis"]),
                         ("EUR", "stated_by_source"))
        with self.assertRaises(ValueError):
            bar(currency="usd")
        with self.assertRaises(ValueError):
            bar(currency="US")

    def test_dividend_currency_not_stamped_from_listing(self):
        identity = market.action_identity("ABC", "N", None, None, None,
                                          is_dividend=True)
        self.assertIsNone(identity["currency"])
        self.assertEqual(identity["currency_reason"], "not_stated_by_source")
        self.assertEqual(identity["exchange_mic"], "XNYS")
        split = market.action_identity("ABC", "N")
        self.assertNotIn("currency", split)

    def test_enrich_legacy_row_with_listing(self):
        legacy = {"symbol": "ABC", "date": "2025-01-02", "open": None,
                  "high": "11", "low": "9", "close": "10", "volume": "40.0",
                  "basis": "unspecified"}
        row = market.enrich_price_row(legacy, {"exchange_code": "Q"})
        self.assertEqual(row["volume"], "40")
        self.assertEqual(row["exchange_mic"], "XNAS")
        self.assertEqual(row["currency"], "USD")
        self.assertEqual(row["adjustment_basis"], "unknown")
        self.assertEqual(row["open_null_reason"], "not_stated_by_source")
        market.validate_price_row(row)
        # Fractional legacy volume is preserved exactly, not rejected.
        self.assertEqual(
            market.enrich_price_row(dict(legacy, volume="40.5"))["volume"],
            "40.5",
        )


class AdjustmentBasis(unittest.TestCase):
    def test_provider_bases_documented(self):
        expected = {"archive": "unknown", "dolt": "unknown",
                    "apple": "unknown", "massive": "raw"}
        for provider, basis in expected.items():
            info = market.adjustment_basis_for(provider)
            self.assertEqual(info["adjustment_basis"], basis, provider)
            self.assertTrue(info["adjustment_basis_source"])

    def test_bar_stamps_canonical_and_keeps_legacy(self):
        row = bar(basis="unadjusted", provider="massive")
        self.assertEqual((row["basis"], row["adjustment_basis"]),
                         ("unadjusted", "raw"))
        row = bar(basis="unspecified", provider="archive")
        self.assertEqual(row["adjustment_basis"], "unknown")
        with self.assertRaises(ValueError):  # contradicts provider metadata
            bar(basis="adjusted", provider="massive")
        with self.assertRaises(ValueError):  # never infer/guess a basis
            bar(basis="probably-adjusted")

    def test_grouped_massive_is_raw(self):
        doc = {"status": "OK", "adjusted": False,
               "results": [{"T": "ABC", "o": 10, "h": 11, "l": 9, "c": 10,
                            "v": "100.0"}]}
        row = grouped.parse("prices", "2025-01-02", doc)[0]
        self.assertEqual(row["adjustment_basis"], "raw")
        self.assertEqual(row["volume"], "100")
        market.validate_price_row(row)

    def test_corporate_action_validation_flags_not_corrects(self):
        prices = [bar(100, "2025-01-02"), bar(50, "2025-01-03")]
        split = [{"symbol": "ABC", "date": "2025-01-03", "type": "split",
                  "numerator": "2", "denominator": "1"}]
        checks = market.validate_corporate_actions(prices, split)
        self.assertEqual(checks[0]["status"], "ok")
        self.assertEqual(checks[0]["expected_close_ratio"], "0.5")

        # Raw prices that ignore a 2-for-1 split: flagged, unchanged.
        prices = [bar(100, "2025-01-02"), bar(100, "2025-01-03")]
        checks = market.validate_corporate_actions(prices, split)
        self.assertEqual(checks[0]["status"], "flagged")
        self.assertEqual(prices[1]["close"], "100")

        # Unknown basis cannot validate split reflection.
        prices = [bar(100, "2025-01-02", "unspecified"),
                  bar(50, "2025-01-03", "unspecified")]
        checks = market.validate_corporate_actions(prices, split)
        self.assertEqual((checks[0]["status"], checks[0]["reason"]),
                         ("cannot_validate", "adjustment_basis_unknown"))

        # Unexplained jump with no split action, and implausible dividend.
        prices = [bar(100, "2025-01-02"), bar(30, "2025-01-03")]
        checks = market.validate_corporate_actions(prices, [])
        self.assertEqual(checks[0]["reason"],
                         "unexplained_price_jump_no_split_action")
        dividend = [{"symbol": "ABC", "date": "2025-01-03",
                     "type": "dividend", "amount": "150"}]
        checks = market.validate_corporate_actions(prices, dividend)
        self.assertEqual(checks[0]["reason"],
                         "dividend_amount_not_below_prior_close")


class TypedContract(unittest.TestCase):
    def test_volume_decimal_string_conversion_and_rejection(self):
        for value, expected in [(40, "40"), ("40", "40"), ("40.0", "40"),
                                ("4e2", "400"), (40.0, "40"), (0, "0"),
                                ("40.5", "40.5"), (40.5, "40.5")]:
            row = market.bar("ABC", "2025-01-02", 10, 11, 9, 10, value, "raw")
            self.assertEqual(row["volume"], expected)
            self.assertIsInstance(row["volume"], str)
        for bad in [-1, "-1", True, None, "", "nan", "inf", "abc",
                    "1000000000000001"]:
            with self.assertRaises(ValueError, msg=repr(bad)):
                market.bar("ABC", "2025-01-02", 10, 11, 9, 10, bad, "raw")

    def test_prices_are_decimal_strings(self):
        row = bar()
        for field in ("open", "high", "low", "close"):
            self.assertIsInstance(row[field], str, field)
        market.validate_price_row(dict(row, volume="100"))
        with self.assertRaises(ValueError):  # legacy int is not typed
            market.validate_price_row(dict(row, volume=100))
        with self.assertRaises(ValueError):  # non-canonical string
            market.validate_price_row(dict(row, volume="100.0"))
        with self.assertRaises(ValueError):
            market.validate_price_row(dict(row, open=None,
                                           open_null_reason=None))

    def test_finra_fractional_volume_preserved_not_rounded(self):
        header = b"Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market\n"
        body = header + b"20250102|A|4|0|24.2500|Q\n1"
        row = gaps.parse_volume("2025-01-02", body)[0]
        self.assertEqual(row["volume"], "24.2500")
        self.assertFalse(row["volume_integral"])


class UniverseCoverage(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        setting = patch.object(ingest, "DB", Path(tmp.name) / "test.db")
        setting.start()
        self.addCleanup(setting.stop)
        nasdaq = (
            "Symbol|Security Name|Market Category|Test Issue|Financial "
            "Status|Round Lot Size|ETF|NextShares\n"
            "ABC|Example Corp|Q|N|N|100|N|N\n"
            "XYZ|Other Corp|Q|N|N|100|N|N\n"
            "File Creation Time: 0103202507:00|||||||\n"
        ).encode()
        other = (
            "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot "
            "Size|Test Issue|NASDAQ Symbol\n"
            "NYSE1|NYSE Corp|N|NYSE1|N|100|N|NYSE1\n"
            "File Creation Time: 0103202507:00|||||||\n"
        ).encode()
        ingest.save("listings", "nasdaq",
                    "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt",
                    nasdaq)
        ingest.save("listings", "other",
                    "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt",
                    other)
        ingest.save("directory", "US",
                    "https://www.sec.gov/files/company_tickers_exchange.json",
                    b'{"fields":["cik","ticker","name","exchange"],'
                    b'"data":[[1,"ABC","Example","Nasdaq"]]}')
        manifest = json.dumps({"symbols": {
            "ABC": {"country": "US"}, "NYSE1": {"country": "US"}}}).encode()
        market.put("archive", "manifest", "US",
                   "https://securities-js.github.io/market-data/index.json",
                   manifest, [])
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/us/symbol/"
                   "ABC/prices/2025.json",
                   b'{"v":1}', [bar(10, "2025-01-02", "unspecified",
                                     provider="archive", exchange="Q")])

    def test_missing_reasons_and_source_last_available(self):
        summary, rows = universe.audit("2025-01-03", "archive")
        by_symbol = {r["symbol"]: r for r in rows}
        # ABC has an older bar; archive last-available is 2025-01-02,
        # before the session, so the source itself is stale.
        self.assertEqual(summary["source_last_available_date"], "2025-01-02")
        self.assertEqual(summary["source_last_available_dates"],
                         {"archive": "2025-01-02"})
        self.assertTrue(summary["stale_source"])
        self.assertEqual(by_symbol["ABC"]["missing_reason"], "stale_source")
        self.assertEqual(by_symbol["ABC"]["last_price_date"], "2025-01-02")
        self.assertEqual(by_symbol["ABC"]["exchange_mic"], "XNAS")
        self.assertEqual(by_symbol["ABC"]["currency"], "USD")
        # XYZ is listed but not in the archive manifest.
        self.assertEqual(by_symbol["XYZ"]["missing_reason"], "not_in_source")
        # NYSE1 is in the manifest, no rows, stale source.
        self.assertEqual(by_symbol["NYSE1"]["missing_reason"], "stale_source")
        self.assertEqual(by_symbol["NYSE1"]["exchange_mic"], "XNYS")
        self.assertEqual(summary["missing_reason_counts"],
                         {"not_in_source": 1, "stale_source": 2})
        out = io.StringIO()
        universe.write_csv(rows, out)
        self.assertIn("missing_reason", out.getvalue())


if __name__ == "__main__":
    unittest.main()
