"""Slice B: incomplete-partition consistency + price-row provenance.

Synthetic fixtures only. Partition completeness (rejected/truncated
source partitions, 409 by default) and identity completeness
(currency/MIC/share class on a row) are separate axes on a fresh
put; once a partition has been recertified incomplete while its
price rows are identity-incomplete, a re-put/recertify must not
silently upgrade it back to complete.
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
from us_equity_data_api.api import provenance
from us_equity_data_api.api.routes import app
from us_equity_data_api.collectors import gaps, market, universe
from us_equity_data_api.collectors import sec as ingest

KEY = "test-only-key-0123456789abcdefxyz"
ARCHIVE_URL = (
    "https://securities-js.github.io/market-data/us/symbol/"
    "ABC/prices/2025.json"
)
NASDAQ_LISTINGS = (
    "Symbol|Security Name|Market Category|Test Issue|Financial "
    "Status|Round Lot Size|ETF|NextShares\n"
    "ABC|Example Corp|Q|N|N|100|N|N\n"
    "File Creation Time: 0102202507:00|||||||\n"
).encode()
OTHER_LISTINGS = (
    "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot "
    "Size|Test Issue|NASDAQ Symbol\n"
    "XYZ|Other Corp|N|XYZ|N|100|N|XYZ\n"
    "File Creation Time: 0102202507:00|||||||\n"
).encode()


def price_row(symbol="ABC", day="2025-01-02", **overrides):
    row = market.bar(
        symbol, day, 10, 11, 9, 10, 100, "unspecified",
        provider="archive",
    )
    row.update(overrides)
    return row


def full_identity_row(symbol="ABC", day="2025-01-02"):
    return market.bar(
        symbol, day, 10, 11, 9, 10, 100, "unspecified",
        provider="archive", exchange="Q", share_class="A", cik=1,
    )


class PartitionBase(unittest.TestCase):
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
            "directory", "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            b'{"fields":["cik","ticker","name","exchange"],'
            b'"data":[[1,"ABC","Example Corp","Nasdaq"]]}',
        )
        ingest.save(
            "listings", "nasdaq",
            "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt",
            NASDAQ_LISTINGS,
        )
        ingest.save(
            "listings", "other",
            "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt",
            OTHER_LISTINGS,
        )
        self.client = TestClient(
            app, headers={"Authorization": "Bearer " + KEY}
        )

    def verified(self, provider="archive", kind="prices",
                 partition="ABC-2025"):
        with ingest.connect(readonly=True) as db:
            return db.execute(
                "SELECT complete,rejected FROM verified_batches "
                "WHERE provider=? AND kind=? AND partition=?",
                (provider, kind, partition),
            ).fetchone()


class CertificationTests(PartitionBase):
    def test_identity_downgrade_survives_reput_and_recertify(self):
        row = price_row()  # identity-incomplete: no MIC/share class
        self.assertFalse(row["identity_complete"])
        market.put("archive", "prices", "ABC-2025", ARCHIVE_URL,
                   b'{"v":1}', [row])
        # Fresh put: source partition complete, identity flagged on row.
        self.assertEqual(self.verified(), (1, 0))
        # Identity backfill recertifies it incomplete.
        with ingest.connect() as db:
            market.certify(
                db, ("archive", "prices", "ABC-2025"),
                hashlib.sha256(b'{"v":1}').hexdigest(), [row],
                complete=False, rejected=0,
            )
            db.commit()
        self.assertEqual(self.verified(), (0, 0))
        # A generic recertify claiming complete must not upgrade it
        # while the rows are still identity-incomplete.
        with ingest.connect() as db:
            market.certify(
                db, ("archive", "prices", "ABC-2025"),
                hashlib.sha256(b'{"v":1}').hexdigest(), [row],
                complete=True, rejected=0,
            )
            db.commit()
        self.assertEqual(self.verified(), (0, 0))
        # Neither must a re-put of the same identity-incomplete rows.
        market.put("archive", "prices", "ABC-2025", ARCHIVE_URL,
                   b'{"v":1}', [row])
        self.assertEqual(self.verified(), (0, 0))
        # Once identity is complete, completeness can be restored.
        market.put("archive", "prices", "ABC-2025", ARCHIVE_URL,
                   b'{"v":2}', [full_identity_row()])
        self.assertEqual(self.verified(), (1, 0))

    def test_rejected_rows_make_partition_incomplete_everywhere(self):
        market.put("archive", "prices", "ABC-2025", ARCHIVE_URL,
                   b'{"v":1}', [full_identity_row()])
        with ingest.connect() as db:
            # Legacy/manual state: verified claims complete, but
            # rejected rows exist in both places that record them.
            db.execute(
                "UPDATE verified_batches SET complete=1,rejected=2 "
                "WHERE provider='archive'"
            )
            db.executemany(
                "INSERT INTO rejects(provider,kind,partition,day,reason) "
                "VALUES('archive','prices','ABC-2025',?,'invalid')",
                [("2025-01-03",), ("2025-01-06",)],
            )
            db.commit()
            status = provenance.check_partitions(
                db, [("archive", "prices", "ABC-2025")]
            )
        entry = status[("archive", "prices", "ABC-2025")]
        self.assertFalse(entry["complete"])
        self.assertEqual(entry["rejected"], 2)
        rows, _total, meta = provenance.all_observations(
            "ABC", "prices", "2025-01-01", "2025-01-31",
            provider="archive",
        )
        self.assertFalse(meta["complete"])
        self.assertFalse(rows[0]["complete"])
        self.assertFalse(rows[0]["completeness"]["complete"])
        # Default route withholds, opt-in serves flagged.
        url = ("/v1/stocks/ABC/market/prices?provider=archive"
               "&start=2025-01-01&end=2025-01-31")
        self.assertEqual(self.client.get(url).status_code, 409)
        served = self.client.get(url + "&include_incomplete=true")
        self.assertEqual(served.status_code, 200)
        self.assertFalse(served.json()["complete"])
        self.assertFalse(served.json()["data"][0]["complete"])

    def test_legacy_null_complete_agrees_across_readers(self):
        market.put("archive", "prices", "ABC-2025", ARCHIVE_URL,
                   b'{"v":1}', [full_identity_row()])
        with ingest.connect() as db:
            db.execute("UPDATE verified_batches SET complete=NULL")
            db.commit()
            status = provenance.check_partitions(
                db, [("archive", "prices", "ABC-2025")]
            )
        self.assertTrue(status[("archive", "prices", "ABC-2025")]["complete"])
        rows, _total, meta = provenance.all_observations(
            "ABC", "prices", "2025-01-01", "2025-01-31",
            provider="archive",
        )
        self.assertTrue(meta["complete"])
        self.assertTrue(rows[0]["complete"])
        summary, _rows = universe.audit("2025-01-02", "archive")
        self.assertEqual(summary["incomplete_partitions"], 0)
        self.assertTrue(summary["complete"])
        self.assertEqual(summary["incomplete_partition_details"], [])


class PriceRowProvenanceTests(PartitionBase):
    def test_market_record_stamps_provider_and_canonical_basis(self):
        payload = json.dumps({
            "symbol": "ABC", "date": "2025-01-02", "close": "10",
            "volume": "100",
        })
        record = provenance.market_record((
            payload, "https://api.massive.com/v2/x", "a" * 64,
            "2025-01-03T00:00:00+00:00", "massive", "2025-01-02",
            "prices",
        ))
        self.assertEqual(record["provider"], "massive")
        self.assertEqual(record["adjustment_basis"], "raw")
        self.assertTrue(record["adjustment_basis_source"])
        # A stated legacy basis wins, canonicalised.
        payload = json.dumps({
            "symbol": "ABC", "date": "2025-01-02", "close": "10",
            "volume": "100", "basis": "unspecified",
        })
        record = provenance.market_record((
            payload, "https://api.massive.com/v2/x", "a" * 64,
            "2025-01-03T00:00:00+00:00", "massive", "2025-01-02",
            "prices",
        ))
        self.assertEqual(record["adjustment_basis"], "unknown")
        self.assertEqual(record["basis"], "unspecified")

    def test_surface_price_fields_always_provider_and_basis(self):
        row = provenance.surface_price_fields(
            {"symbol": "ABC", "date": "2025-01-02", "close": "10"}
        )
        self.assertIn("provider", row)
        self.assertIsNone(row["provider"])
        self.assertTrue(row["provider_missing_reason"])
        self.assertEqual(row["adjustment_basis"], "unknown")

    def test_dataset_price_rows_carry_provider_and_basis(self):
        ingest.save(
            "prices", "ABC", "https://example.org/prices.csv",
            b"symbol,currency,date,open,high,low,close,volume\n"
            b"ABC,USD,2025-01-02,10,11,9,10.5,240\n",
        )
        body = self.client.get("/v1/data/prices/ABC").json()
        row = body["data"][0]
        self.assertIn("provider", row)
        self.assertIsNone(row["provider"])
        self.assertTrue(row["provider_missing_reason"])
        self.assertEqual(row["adjustment_basis"], "unknown")
        self.assertEqual(row["volume"], "240")
        self.assertNotIn("raw_volume", row)

    def test_enrich_failure_still_stamps_provider_and_basis(self):
        index = {
            "by_ticker": {}, "by_cik": {}, "listings_by_symbol": {},
            "missing": {},
            "provenance": {"sources": [], "missing": {}},
        }
        row = api._enrich_price_row(
            {
                "symbol": "ABC", "date": "2025-01-02",
                "provider": "archive", "close": "10", "volume": "100",
                "currency": "USD", "exchange_mic": "XNAS",
                "share_class": "A" * 20,
            },
            index,
        )
        self.assertEqual(row["provider"], "archive")
        self.assertEqual(row["adjustment_basis"], "unknown")
        self.assertFalse(row["identity_complete"])

    def test_twelvedata_is_pinnable_and_flagged(self):
        row = market.bar(
            "ABC", "2025-01-02", 10, 11, 9, 10, 100, "unspecified",
            provider="twelvedata", exchange="Q", share_class="A",
        )
        market.put(
            "twelvedata", "prices", "ABC-2025",
            "https://api.twelvedata.com/time_series", b'{"v":1}', [row],
            rejected=[("2025-01-03", "invalid")],
        )
        url = ("/v1/stocks/ABC/market/prices?provider=twelvedata"
               "&start=2025-01-01&end=2025-01-31")
        self.assertEqual(self.client.get(url).status_code, 409)
        served = self.client.get(url + "&include_incomplete=true")
        self.assertEqual(served.status_code, 200, served.text)
        body = served.json()
        self.assertFalse(body["complete"])
        self.assertEqual(body["data"][0]["provider"], "twelvedata")
        self.assertEqual(body["data"][0]["adjustment_basis"], "unknown")
        summary, _rows = universe.audit("2025-01-02", "twelvedata")
        self.assertEqual(summary["provider"], "twelvedata")
        self.assertFalse(summary["complete"])


class RouteConsistencyTests(PartitionBase):
    def _seed_incomplete_archive(self):
        market.put(
            "archive", "prices", "ABC-2025", ARCHIVE_URL, b'{"v":1}',
            [full_identity_row()],
            rejected=[("2025-01-03", "invalid or incomplete OHLCV")],
        )

    def test_bundle_agrees_with_prices_on_incomplete(self):
        self._seed_incomplete_archive()
        prices = self.client.get(
            "/v1/stocks/ABC/market/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31"
        )
        self.assertEqual(prices.status_code, 409)
        bundle = self.client.get("/v1/companies/1/bundle?provider=archive")
        self.assertEqual(bundle.status_code, 200, bundle.text)
        body = bundle.json()
        section = body["sections"]["prices"]
        self.assertFalse(section["completeness"]["complete"])
        self.assertEqual(
            section["completeness"]["incomplete_partitions"],
            section["data"]["incomplete_partitions"],
        )
        self.assertTrue(section["completeness"]["incomplete_partitions"])
        entry = section["data"]["by_symbol_provider"][0]
        self.assertEqual(entry["provider"], "archive")
        self.assertEqual(entry["adjustment_basis"], "unknown")
        self.assertTrue(entry["adjustment_basis_source"])
        self.assertFalse(entry["complete"])
        self.assertIn("prices", body["incomplete_sections"])
        # Bundle contract: complete = every section present with
        # completeness stated; the incomplete prices section stays
        # truthfully incomplete (data_complete false), never forced.
        self.assertTrue(body["completeness"]["complete"])
        self.assertFalse(body["data_complete"])
        self.assertTrue(body["completeness"]["incomplete_partitions"])
        self.assertFalse(body["valuation_eligible"])
        self.assertFalse(body["live_use_allowed"])

    def test_universe_and_coverage_report_incomplete_details(self):
        self._seed_incomplete_archive()
        summary, _rows = universe.audit("2025-01-02", "archive")
        self.assertFalse(summary["complete"])
        self.assertEqual(summary["incomplete_partitions"], 1)
        details = summary["incomplete_partition_details"]
        self.assertEqual(len(details), 1)
        self.assertEqual(details[0]["provider"], "archive")
        self.assertEqual(details[0]["partition"], "ABC-2025")
        self.assertEqual(details[0]["rejected"], 1)
        report = universe.coverage_report("2025-01-02", "archive", env={})
        self.assertFalse(report["complete"])
        self.assertEqual(report["incomplete_partitions"], 1)
        self.assertEqual(
            report["incomplete_partition_details"], details
        )
        url = "/v1/universe/2025-01-02?provider=archive"
        rejected = self.client.get(url)
        self.assertEqual(rejected.status_code, 409)
        detail = rejected.json()["detail"]
        self.assertEqual(
            detail["incomplete_partitions"][0]["partition"], "ABC-2025"
        )
        served = self.client.get(url + "&include_incomplete=true")
        self.assertEqual(served.status_code, 200, served.text)
        body = served.json()
        self.assertFalse(body["complete"])
        self.assertEqual(
            body["completeness"]["incomplete_partitions"], details
        )

    def test_other_provider_manifest_does_not_block_universe(self):
        market.put(
            "archive", "manifest", "US",
            "https://securities-js.github.io/market-data/index.json",
            b'{"symbols":{}}', [], complete=False,
        )
        row = market.bar(
            "ABC", "2025-01-02", 10, 11, 9, 10, 100, "unspecified",
            provider="dolt", exchange="Q", share_class="A",
        )
        market.put(
            "dolt", "prices", "2025-01-02",
            "https://www.dolthub.com/repositories/post-no-preference/stocks",
            b'{"v":1}', [row],
        )
        summary, _rows = universe.audit("2025-01-02", "dolt")
        self.assertEqual(summary["incomplete_partitions"], 0)
        self.assertTrue(summary["complete"])

    def test_session_rows_flagged_per_row_when_opted_in(self):
        market.ensure_schema().close()
        raw = b"dolt-raw-bytes"
        digest = hashlib.sha256(raw).hexdigest()
        stamp = datetime.now(UTC).isoformat()
        payload = json.dumps({
            "symbol": "ABC", "date": "2025-01-02", "close": "10",
            "volume": "100",
        })
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "INSERT OR REPLACE INTO batches(provider,kind,partition,"
                "observed,digest,source,raw,normalizer,source_revision) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                ("dolt", "prices", "2025-01-02", stamp, digest,
                 "https://www.dolthub.com/repositories/"
                 "post-no-preference/stocks", raw, "us-data/0.9.0", None),
            )
            db.execute(
                "INSERT OR REPLACE INTO observations(provider,kind,"
                "partition,symbol,day,payload) VALUES(?,?,?,?,?,?)",
                ("dolt", "prices", "2025-01-02", "ABC",
                 "2025-01-02", payload),
            )
            db.execute(
                "INSERT OR REPLACE INTO verified_batches(provider,kind,"
                "partition,digest,normalized,n,complete,rejected) "
                "VALUES(?,?,?,?,?,?,?,?)",
                ("dolt", "prices", "2025-01-02", digest, "f" * 64,
                 1, 0, 2),
            )
            db.commit()
        url = "/v1/session/2025-01-02/prices"
        self.assertEqual(self.client.get(url).status_code, 409)
        served = self.client.get(url + "?include_incomplete=true")
        self.assertEqual(served.status_code, 200, served.text)
        body = served.json()
        self.assertFalse(body["complete"])
        row = body["data"][0]
        self.assertEqual(row["provider"], "dolt")
        self.assertEqual(row["adjustment_basis"], "unknown")
        self.assertFalse(row["complete"])
        self.assertFalse(row["completeness"]["complete"])
        self.assertEqual(
            body["incomplete_partitions"][0]["reason"],
            "partition_incomplete",
        )

    def test_receipt_aggregates_all_partitions_for_digest(self):
        raw = b'{"shared":true}'
        market.put("archive", "prices", "ABC-2025", ARCHIVE_URL,
                   raw, [full_identity_row("ABC")])
        market.put(
            "archive", "prices", "XYZ-2025",
            "https://securities-js.github.io/market-data/us/symbol/"
            "XYZ/prices/2025.json",
            raw, [full_identity_row("XYZ")],
            rejected=[("2025-01-03", "invalid")],
        )
        digest = hashlib.sha256(raw).hexdigest()
        body = self.client.get("/v1/evidence/" + digest).json()
        self.assertFalse(body["complete"])
        self.assertEqual(body["rejected"], 1)
        self.assertFalse(body["completeness"]["complete"])
        partitions = {
            p["partition"]
            for p in body["completeness"]["incomplete_partitions"]
        }
        self.assertEqual(partitions, {"XYZ-2025"})

    def test_gaps_completeness_includes_incomplete_partitions(self):
        report = {
            "session": "2025-01-02",
            "unpriced": 0,
            "incomplete_partitions": 1,
            "incomplete_partition_details": [{
                "provider": "archive", "kind": "prices",
                "partition": "ABC-2025", "rejected": 1,
                "reason": "partition_incomplete",
            }],
            "activity_source": "https://example.org/finra",
            "activity_digest": "d" * 64,
            "data": [],
        }
        with patch.object(gaps, "investigate", return_value=report):
            body = self.client.get("/v1/universe/2025-01-02/gaps").json()
        self.assertFalse(body["completeness"]["complete"])
        self.assertEqual(
            body["completeness"]["incomplete_partitions"],
            report["incomplete_partition_details"],
        )

    def test_identity_summary_scope_is_returned_page(self):
        market.put("archive", "prices", "ABC-2025", ARCHIVE_URL,
                   b'{"v":1}', [full_identity_row()])
        body = self.client.get(
            "/v1/stocks/ABC/market/prices?provider=archive"
            "&start=2025-01-01&end=2025-01-31"
        ).json()
        self.assertTrue(body["complete"])
        self.assertEqual(body["identity_summary_scope"], "returned_page")
        row = body["data"][0]
        self.assertEqual(row["provider"], "archive")
        self.assertEqual(row["adjustment_basis"], "unknown")
        self.assertNotIn("raw_volume", row)

    def test_revision_history_and_actions_carry_provenance(self):
        legacy = {
            "symbol": "ABC", "date": "2025-01-02", "open": "10",
            "high": "11", "low": "9", "close": "10", "volume": "100",
        }
        market.put("archive", "prices", "ABC-2025", ARCHIVE_URL,
                   b'{"v":1}', [legacy])
        history = market.price_revision_history(
            "archive", "ABC", "2025-01-02"
        )
        self.assertEqual(history[0]["row"]["provider"], "archive")
        self.assertEqual(
            history[0]["row"]["adjustment_basis"], "unknown"
        )
        action = {
            "symbol": "ABC", "date": "2025-01-02", "type": "split",
            "numerator": "2", "denominator": "1",
        }
        market.put(
            "archive", "actions", "ABC",
            "https://securities-js.github.io/market-data/us/symbol/"
            "ABC/events.json",
            b'{"v":2}', [action],
            rejected=[("2025-01-03", "invalid")],
        )
        result = market.corporate_actions(symbol="ABC", provider="archive")
        self.assertEqual(result["actions"][0]["provider"], "archive")
        self.assertFalse(result["actions"][0]["partition_complete"])


if __name__ == "__main__":
    unittest.main()
