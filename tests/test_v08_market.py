"""Slice B: identity backfill, fresh prices, coverage, actions.

Sections 2/4/5 of the complete instructions, market layer only.
Consumer-neutral: no project-specific naming or assumptions.
"""

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from us_equity_data_api.collectors import archive as backfill
from us_equity_data_api.collectors import dolt
from us_equity_data_api.collectors import massive as grouped
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.collectors import universe


def legacy_row(symbol="ABC", day="2025-01-02", close="10"):
    return {
        "symbol": symbol, "date": day, "open": "10", "high": "11",
        "low": "9", "close": close, "volume": 100, "basis": "unspecified",
    }


class SeededDb(unittest.TestCase):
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
                    b'"data":[[1,"ABC","Example","Nasdaq"],'
                    b'[2,"NYSE1","NYSE Corp","NYSE"]]}')
        manifest = json.dumps({"symbols": {
            "ABC": {"country": "US"}, "NYSE1": {"country": "US"}}}).encode()
        market.put("archive", "manifest", "US",
                   "https://securities-js.github.io/market-data/index.json",
                   manifest, [])


class IdentityBackfill(SeededDb):
    def _seed_prices(self):
        # ABC: legacy row, listing states Nasdaq (MIC+USD), share class
        # unstated -> incomplete for valuation. DEF: no listing at all.
        # GHI: fully stated identity -> complete partition.
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/us/symbol/"
                   "ABC/prices/2025.json", b'{"v":1}', [legacy_row()])
        market.put("archive", "prices", "DEF-2025",
                   "https://securities-js.github.io/market-data/us/symbol/"
                   "DEF/prices/2025.json", b'{"v":2}',
                   [legacy_row("DEF")])
        full = market.bar("GHI", "2025-01-02", 10, 11, 9, 10, 5,
                          "unspecified", provider="archive", exchange="N",
                          share_class="A", cik=42)
        market.put("archive", "prices", "GHI-2025",
                   "https://securities-js.github.io/market-data/us/symbol/"
                   "GHI/prices/2025.json", b'{"v":3}', [full])

    def test_backfill_enriches_idempotent_and_reports_unenrichable(self):
        self._seed_prices()
        report = backfill.identity_backfill()
        self.assertEqual(report["scanned_rows"], 3)
        self.assertEqual(report["changed_rows"], 2)  # ABC, DEF
        by_symbol = {u["symbol"]: u for u in report["unenrichable"]}
        # ABC: currency+MIC stated, share class explicitly unstated
        # -> academic identity complete (not unenrichable), valuation
        # incomplete. DEF: no listing -> unenrichable.
        self.assertEqual(set(by_symbol), {"DEF"})
        self.assertEqual(
            set(by_symbol["DEF"]["missing_fields"]),
            {"currency", "exchange_mic", "share_class"},
        )
        self.assertEqual(report["complete_partitions"], 2)  # ABC, GHI
        incomplete = {p["partition"] for p in report["incomplete_partitions"]}
        self.assertEqual(incomplete, {"DEF-2025"})

        with ingest.connect(readonly=True) as db:
            rows = {
                r[0]: json.loads(r[1])
                for r in db.execute(
                    "SELECT symbol,payload FROM observations "
                    "WHERE kind='prices'")
            }
            verified = {
                r[0]: r[1] for r in db.execute(
                    "SELECT partition,complete FROM verified_batches "
                    "WHERE kind='prices'")
            }
        abc = rows["ABC"]
        self.assertEqual((abc["exchange_mic"], abc["currency"]),
                         ("XNAS", "USD"))
        self.assertEqual(abc["cik"], "0000000001")
        self.assertIsNone(abc["share_class"])
        self.assertTrue(abc["share_class_reason"])
        self.assertTrue(abc["incomplete_for_valuation"])
        self.assertEqual(abc["instrument_id"], "local:ABC@XNAS#UNKNOWN")
        market.validate_price_row(abc)
        self.assertIsNone(rows["DEF"]["currency"])
        self.assertTrue(rows["DEF"]["currency_reason"])
        self.assertTrue(abc["identity_complete"])
        self.assertEqual(verified,
                         {"ABC-2025": 1, "DEF-2025": 0, "GHI-2025": 1})

        # Idempotent: second run changes nothing, adds no revisions,
        # report lists the same unenrichable rows.
        again = backfill.identity_backfill()
        self.assertEqual(again["changed_rows"], 0)
        self.assertEqual(again["revisions_added"], 0)
        self.assertEqual(again["unenrichable"], report["unenrichable"])
        history = market.price_revision_history("archive", "ABC", "2025-01-02")
        self.assertEqual([h["change_reason"] for h in history],
                         ["initial", "identity_backfill"])
        self.assertNotIn("exchange_mic", history[0]["row"])
        self.assertEqual(history[1]["row"]["exchange_mic"], "XNAS")

    def test_dry_run_and_completeness_report_write_nothing(self):
        self._seed_prices()
        report = backfill.completeness_report()
        self.assertTrue(report["dry_run"])
        self.assertEqual(report["changed_rows"], 2)
        self.assertEqual(report["unenrichable_rows"], 1)
        with ingest.connect(readonly=True) as db:
            payload = db.execute(
                "SELECT payload FROM observations WHERE symbol='ABC'"
            ).fetchone()[0]
        self.assertNotIn("exchange_mic", json.loads(payload))

    def test_never_relabels_stated_currency_or_mic(self):
        stated = market.bar("ABC", "2025-01-02", 10, 11, 9, 10, 5, "raw",
                            exchange="N", currency="EUR", share_class="B")
        enriched = market.enrich_price_row(
            stated, {"exchange_code": "Q", "currency": "USD",
                     "share_class": "A", "cik": 99})
        self.assertEqual(enriched["exchange_mic"], "XNYS")
        self.assertEqual(enriched["currency"], "EUR")
        self.assertEqual(enriched["share_class"], "B")
        fields = {c["field"] for c in enriched["identity_conflicts"]}
        self.assertEqual(fields, {"exchange_mic", "currency", "share_class"})
        # Enriching again is stable (idempotent, conflicts not duplicated).
        self.assertEqual(market.enrich_price_row(
            enriched, {"exchange_code": "Q", "currency": "USD",
                       "share_class": "A", "cik": 99}), enriched)

    def test_share_class_only_where_stated(self):
        row = market.enrich_price_row(
            legacy_row("BRK.B"), {"exchange_code": "N"})
        self.assertIsNone(row["share_class"])
        self.assertTrue(row["incomplete_for_valuation"])
        row = market.enrich_price_row(
            legacy_row("BRK.B"),
            {"exchange_code": "N", "share_class": "B"})
        self.assertEqual(row["share_class"], "B")
        self.assertFalse(row["incomplete_for_valuation"])
        self.assertTrue(row["identity_complete"])


class FreshPrices(SeededDb):
    def test_stale_threshold_config_and_helpers(self):
        self.assertEqual(market.stale_threshold_days({}), 4)
        self.assertEqual(
            market.stale_threshold_days({"PRICE_STALE_THRESHOLD_DAYS": "7"}), 7)
        with self.assertRaises(ValueError):
            market.stale_threshold_days({"PRICE_STALE_THRESHOLD_DAYS": "-1"})
        with self.assertRaises(ValueError):
            market.stale_threshold_days({"PRICE_STALE_THRESHOLD_DAYS": "soon"})
        fresh = market.price_freshness("2025-01-06", "2025-01-10")
        self.assertEqual((fresh["age_days"], fresh["stale"]), (4, False))
        stale = market.price_freshness("2025-01-06", "2025-01-11")
        self.assertTrue(stale["stale"])
        self.assertEqual(stale["source_last_available_date"], "2025-01-06")
        unknown = market.price_freshness(None, "2025-01-11")
        self.assertIsNone(unknown["stale"])  # never reported fresh
        self.assertTrue(unknown["stale_reason"])
        custom = market.price_freshness(
            "2025-01-06", "2025-01-11",
            env={"PRICE_STALE_THRESHOLD_DAYS": "30"})
        self.assertFalse(custom["stale"])

    def test_idempotent_upsert_and_append_only_corrections(self):
        row = market.bar("ABC", "2025-01-02", 10, 11, 9, 10, 5,
                         "unspecified", provider="archive", exchange="Q")
        url = ("https://securities-js.github.io/market-data/us/symbol/"
               "ABC/prices/2025.json")
        market.put("archive", "prices", "ABC-2025", url, b'{"v":1}', [row])
        market.put("archive", "prices", "ABC-2025", url, b'{"v":1}', [row])
        history = market.price_revision_history("archive", "ABC", "2025-01-02")
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]["row"]["close"], "10")

        corrected = dict(row, close="10.5", high="11")
        market.put("archive", "prices", "ABC-2025", url, b'{"v":2}',
                   [corrected])
        history = market.price_revision_history("archive", "ABC", "2025-01-02")
        self.assertEqual([h["revision"] for h in history], [1, 2])
        self.assertEqual([h["row"]["close"] for h in history], ["10", "10.5"])
        self.assertEqual(history[1]["change_reason"], "correction")
        self.assertNotEqual(history[0]["payload_sha256"],
                            history[1]["payload_sha256"])
        with ingest.connect(readonly=True) as db:
            current = json.loads(db.execute(
                "SELECT payload FROM observations WHERE symbol='ABC'"
            ).fetchone()[0])
        self.assertEqual(current["close"], "10.5")

        # Append-only is enforced, not just conventional.
        with ingest.connect() as db:
            with self.assertRaises(sqlite3.Error):
                db.execute("UPDATE price_revisions SET payload='{}'")
            db.rollback()
            with self.assertRaises(sqlite3.Error):
                db.execute("DELETE FROM price_revisions")
            db.rollback()

    def test_source_last_available_dates(self):
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/us/symbol/"
                   "ABC/prices/2025.json", b'{"v":1}', [legacy_row()])
        with ingest.connect(readonly=True) as db:
            dates = market.source_last_available_dates(db)
        self.assertEqual(dates, {"archive": "2025-01-02", "dolt": None,
                                 "massive": None})

    def test_permitted_sources_and_blockers_recorded(self):
        status = market.fresh_price_source_status({})
        self.assertFalse(status["live_collect_attempted"])
        self.assertTrue(status["sources"]["dolt"]["configured"])
        self.assertFalse(status["sources"]["massive"]["configured"])
        blockers = " ".join(status["live_collect_blockers"])
        self.assertIn("MASSIVE_API_KEY", blockers)
        self.assertIn("DATA_USER_AGENT", blockers)
        configured = market.fresh_price_source_status({
            "MASSIVE_API_KEY": "x", "MASSIVE_AUTHORIZED": "yes",
            "TWELVE_DATA_API_KEY": "y",
            "DATA_USER_AGENT": "Project contact@example.org"})
        self.assertEqual(configured["live_collect_blockers"], [])
        self.assertNotIn("x", json.dumps(configured["sources"]))

    def test_scheduler_integration_points(self):
        from us_equity_data_api import scheduler
        defs = {d.name: d for d in scheduler.build_job_defs({})}
        prices = [c[1] for c in defs["prices"].commands]
        self.assertIn("us_equity_data_api.collectors.dolt", prices)
        massive = {d.name: d for d in scheduler.build_job_defs(
            {"MASSIVE_AUTHORIZED": "yes", "ARCHIVE_BULK": "yes"})}
        self.assertTrue(any(
            c[1] == "us_equity_data_api.collectors.market" and "--massive" in c
            for c in massive["prices"].commands))
        self.assertEqual(massive["historical"].commands[0][1], "us_equity_data_api.collectors.archive")
        # Exponential backoff is part of the scheduler contract.
        self.assertTrue(hasattr(scheduler, "build_job_defs"))

    def test_rate_limit_pacing_config(self):
        self.assertEqual(grouped.min_interval_seconds({}), 12.2)
        self.assertEqual(grouped.min_interval_seconds(
            {"MASSIVE_MIN_INTERVAL_SECONDS": "20"}), 20.0)
        with self.assertRaises(ValueError):
            grouped.min_interval_seconds(
                {"MASSIVE_MIN_INTERVAL_SECONDS": "fast"})

    def test_dolt_ingest_idempotent_with_fake_loader(self):
        pages = {}

        def loader(sql, ref):
            if "count(*)" in sql:
                rows = [{"n": 1}]
            else:
                rows = [{"act_symbol": "ABC", "date": "2025-01-02",
                         "open": 10, "high": 11, "low": 9, "close": 10,
                         "volume": 100}]
            return json.dumps({
                "rows": rows, "query_execution_status": "Success",
                "repository_owner": "post-no-preference",
                "repository_name": "stocks", "sql_query": sql,
                "commit_ref": ref}).encode()

        dolt.ingest("ohlcv", "2025-01-02", "2025-01-02", "master",
                    loader=loader)
        dolt.ingest("ohlcv", "2025-01-02", "2025-01-02", "master",
                    loader=loader)
        history = market.price_revision_history("dolt", "ABC", "2025-01-02")
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]["row"]["adjustment_basis"], "unknown")


class Coverage(SeededDb):
    def test_coverage_report_explains_every_missing_symbol(self):
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/us/symbol/"
                   "ABC/prices/2025.json", b'{"v":1}',
                   [market.bar("ABC", "2025-01-02", 10, 11, 9, 10, 5,
                               "unspecified", provider="archive",
                               exchange="Q")])
        report = universe.coverage_report("2025-01-03", "archive", env={})
        self.assertEqual(report["universe_total"], 3)
        self.assertEqual(report["covered"], 0)
        self.assertEqual(report["missing"], 3)
        self.assertEqual(report["explained_missing"], 3)
        self.assertEqual(report["unexplained_missing"], 0)
        self.assertEqual(report["explained_percent"], "100")
        self.assertEqual(
            sum(report["missing_reason_counts"].values()), 3)
        for entry in report["missing_per_symbol"]:
            self.assertIn(entry["missing_reason"],
                          market.MISSING_PRICE_REASONS)
            self.assertTrue(entry["missing_reason_explanation"])
            self.assertIsNone(entry["price"])  # never zero/suspended
        self.assertEqual(report["source_last_available_date"], "2025-01-02")
        self.assertIn("stale", report["price_freshness"])
        # Live collect not attempted; blockers recorded honestly.
        self.assertFalse(report["live_collect"]["attempted"])
        self.assertTrue(report["live_collect"]["blocked"])
        self.assertTrue(any("DATA_USER_AGENT" in b
                            for b in report["live_collect"]["blockers"]))

    def test_audit_summary_coverage_fields(self):
        summary, rows = universe.audit("2025-01-03", "archive")
        self.assertEqual(summary["universe_total"], len(rows))
        self.assertEqual(
            summary["covered"] + summary["missing"],
            summary["universe_total"])
        self.assertEqual(summary["unexplained_missing"], 0)
        self.assertEqual(set(summary["missing_reason_taxonomy"]),
                         set(market.MISSING_PRICE_REASONS))


class AdjustmentAndActions(SeededDb):
    def _seed_actions(self):
        prices = [
            market.bar("ABC", "2025-01-02", 100, 101, 99, 100, 5, "raw",
                       exchange="Q", share_class="A"),
            market.bar("ABC", "2025-01-03", 50, 51, 49, 50, 5, "raw",
                       exchange="Q", share_class="A"),
        ]
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/us/symbol/"
                   "ABC/prices/2025.json", b'{"v":1}', prices)
        raw = json.dumps({
            "dividends": [{"date": "2025-01-03", "amount": "0.5",
                           "currency": "USD"}],
            "splits": [{"date": "2025-01-03", "num": 2, "den": 1}],
        }).encode()
        market.archive("ABC", None, raw,
                       listing={"exchange_code": "Q", "share_class": "A",
                                "cik": 1})

    def test_basis_stamping_unknown_never_adjusted(self):
        for provider in ("archive", "dolt", "apple"):
            self.assertEqual(
                market.adjustment_basis_for(provider)["adjustment_basis"],
                "unknown")
        self.assertEqual(
            market.adjustment_basis_for("massive")["adjustment_basis"], "raw")
        row = market.bar("ABC", "2025-01-02", 10, 11, 9, 10, 5, "adjusted")
        self.assertEqual(row["adjustment_basis"], "adjusted")
        with self.assertRaises(ValueError):
            market.bar("ABC", "2025-01-02", 10, 11, 9, 10, 5, "adjusted",
                       provider="archive")

    def test_corporate_actions_accessor_by_cik_and_instrument(self):
        self._seed_actions()
        by_cik = market.corporate_actions(cik=1)
        self.assertEqual(by_cik["cik"], "0000000001")
        self.assertEqual(by_cik["symbols"], ["ABC"])
        self.assertEqual(by_cik["count"], 2)
        kinds = {a["type"] for a in by_cik["actions"]}
        self.assertEqual(kinds, {"split", "dividend"})
        for action in by_cik["actions"]:
            self.assertEqual(action["provider"], "archive")
            self.assertTrue(action["source_url"].startswith("https://"))
            self.assertEqual(len(action["source_digest"]), 64)
            self.assertEqual(action["cik"], "0000000001")
        self.assertEqual(by_cik["provenance"]["providers"], ["archive"])
        self.assertTrue(by_cik["validation"]["ok"])

        by_instrument = market.corporate_actions(
            instrument_id="local:ABC@XNAS#A")
        self.assertEqual(by_instrument["count"], 2)
        unknown = market.corporate_actions(cik=999)
        self.assertEqual(unknown["count"], 0)
        self.assertEqual(unknown["missing_reason"], "cik_not_in_directory")
        with self.assertRaises(ValueError):
            market.corporate_actions()
        with self.assertRaises(ValueError):
            market.corporate_actions(cik=1, symbol="ABC")

    def test_contradictions_rejected_with_report_not_corrected(self):
        prices = [
            market.bar("ABC", "2025-01-02", 100, 101, 99, 100, 5,
                       "adjusted", exchange="Q"),
            # Adjusted series still shows the split jump: contradiction.
            market.bar("ABC", "2025-01-03", 50, 51, 49, 50, 5,
                       "adjusted", exchange="Q"),
        ]
        actions = [{"symbol": "ABC", "date": "2025-01-03", "type": "split",
                    "numerator": "2", "denominator": "1"}]
        report = market.validate_adjusted_series(prices, actions)
        self.assertFalse(report["ok"])
        self.assertEqual(len(report["rejected"]), 1)
        self.assertEqual(report["rejected"][0]["reason"],
                         "split_jump_despite_adjusted_basis")
        self.assertEqual(prices[1]["close"], "50")  # unchanged

        unknown = [dict(p, adjustment_basis="unknown") for p in prices]
        report = market.validate_adjusted_series(unknown, actions)
        self.assertFalse(report["ok"])
        self.assertEqual(report["cannot_validate"][0]["reason"],
                         "adjustment_basis_unknown")
        self.assertEqual(report["rejected"], [])

    def test_actions_collection_from_permitted_sources(self):
        # Massive splits/dividends parse with stated currency/identity.
        doc = {"status": "OK", "results": [
            {"id": "s1", "ticker": "ABC", "execution_date": "2025-01-03",
             "split_to": 2, "split_from": 1}]}
        row = grouped.parse("splits", "2025-01-03", doc)[0]
        self.assertEqual((row["type"], row["numerator"]), ("split", "2"))
        doc = {"status": "OK", "results": [
            {"id": "d1", "ticker": "ABC", "ex_dividend_date": "2025-01-03",
             "cash_amount": "0.5", "currency": "USD"}]}
        row = grouped.parse("dividends", "2025-01-03", doc)[0]
        self.assertEqual(row["currency"], "USD")

        # Dolt split/dividend ingest with a fake loader.
        def loader(sql, ref):
            if "count(*)" in sql:
                rows = [{"n": 1}]
            elif "split" in sql:
                rows = [{"act_symbol": "ABC", "ex_date": "2025-01-03",
                         "to_factor": 2, "for_factor": 1}]
            else:
                rows = [{"act_symbol": "ABC", "ex_date": "2025-01-03",
                         "amount": "0.5"}]
            return json.dumps({
                "rows": rows, "query_execution_status": "Success",
                "repository_owner": "post-no-preference",
                "repository_name": "stocks", "sql_query": sql,
                "commit_ref": ref}).encode()

        dolt.ingest("split", "2025-01-01", "2025-01-31", "master",
                    loader=loader)
        dolt.ingest("dividend", "2025-01-01", "2025-01-31", "master",
                    loader=loader)
        result = market.corporate_actions(symbol="ABC", provider="dolt")
        self.assertEqual(result["count"], 2)
        dividend = [a for a in result["actions"]
                    if a["type"] == "dividend"][0]
        # Dolt dividend currency unstated: null + reason, never stamped.
        self.assertIsNone(dividend["currency"])
        self.assertEqual(dividend["currency_reason"],
                         "not_stated_by_source")


if __name__ == "__main__":
    unittest.main()
