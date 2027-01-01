"""Slice A core DB/provenance fixes: readonly reads, host allowlists,
rollback guards, stored normalizer/retrieval time, cache tamper
detection, receipt rights/determinism, parse limits, magnitude
bounds, raw retention, incomplete certification."""

import hashlib
import json
import os
import sqlite3
import stat
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException

from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import market
from us_equity_data_api.api import provenance

DIRECTORY_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
DIRECTORY_RAW = (
    b'{"fields":["cik","ticker","name","exchange"],'
    b'"data":[[1,"ABC","Example","Nasdaq"]]}'
)
DIRECTORY_RAW2 = (
    b'{"fields":["cik","ticker","name","exchange"],'
    b'"data":[[2,"XYZ","Other","NYSE"]]}'
)
PRICES_CSV = (
    b"symbol,currency,date,open,high,low,close,volume\n"
    b"ABC,USD,2025-01-02,10,11,9,10,100\n"
)


def listings_raw(created):
    return (
        "Symbol|Security Name|Market Category|Test Issue|Financial Status|"
        "Round Lot Size|ETF|NextShares\n"
        "ABC|Example Corp|Q|N|N|100|N|N\n"
        f"File Creation Time: {created}|||||||\n"
    ).encode()


class CoreFixTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db_path = Path(tmp.name) / "market.db"
        env = {
            k: v
            for k, v in os.environ.items()
            if k
            not in (
                "ALLOW_ROLLBACK",
                "MASSIVE_DISPLAY_AUTHORIZED",
                "MAX_RAW_VERSIONS",
                "DATA_USER_AGENT",
            )
        }
        for scope in [
            patch.object(ingest, "DB", self.db_path),
            patch.dict("os.environ", env, clear=True),
        ]:
            scope.start()
            self.addCleanup(scope.stop)
        provenance._cache.clear()

    # -- connections / schema -------------------------------------------

    def test_readonly_missing_db(self):
        with self.assertRaises(FileNotFoundError):
            ingest.connect(readonly=True)

    def test_readonly_runs_no_ddl(self):
        self.db_path.touch()
        with ingest.connect(readonly=True) as db:
            tables = db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        self.assertEqual(tables, [])
        self.assertEqual(self.db_path.stat().st_size, 0)

    def test_writer_db_permissions_0600(self):
        with ingest.connect() as db:
            db.execute("SELECT 1")
        self.assertEqual(stat.S_IMODE(self.db_path.stat().st_mode), 0o600)

    def test_legacy_db_migrates_and_reads(self):
        legacy = sqlite3.connect(self.db_path)
        legacy.execute(
            "CREATE TABLE snapshots(dataset TEXT,identity TEXT,source TEXT,"
            "fetched TEXT,sha256 TEXT,body TEXT,PRIMARY KEY(dataset,identity))"
        )
        legacy.execute(
            "CREATE TABLE archive(dataset TEXT,identity TEXT,sha256 TEXT,"
            "source TEXT,fetched TEXT,raw BLOB,"
            "PRIMARY KEY(dataset,identity,sha256))"
        )
        legacy.execute(
            "CREATE TABLE jobs(dataset TEXT,identity TEXT,attempted TEXT,"
            "status TEXT,PRIMARY KEY(dataset,identity))"
        )
        digest = hashlib.sha256(DIRECTORY_RAW).hexdigest()
        body = json.dumps(ingest.parse("directory", "US", DIRECTORY_RAW))
        legacy.execute(
            "INSERT INTO snapshots VALUES(?,?,?,?,?,?)",
            ("directory", "US", DIRECTORY_URL, "2026-01-01T00:00:00+00:00",
             digest, body),
        )
        legacy.execute(
            "INSERT INTO archive VALUES(?,?,?,?,?,?)",
            ("directory", "US", digest, DIRECTORY_URL,
             "2026-01-01T00:00:00+00:00", DIRECTORY_RAW),
        )
        legacy.commit()
        legacy.close()
        # Readonly read works pre-migration, stamps legacy normalizer.
        doc = provenance.verified_read("directory", "US")
        self.assertEqual(doc["evidence"]["normalizer"], "us-data/legacy")
        self.assertIsNone(doc["retrieved_at"])
        # Writer connection migrates in place.
        with ingest.connect() as db:
            columns = ingest.table_columns(db, "snapshots")
        self.assertTrue({"normalizer", "retrieved_at", "source_revision"} <= columns)

    # -- source URL allowlists ------------------------------------------

    def test_source_host_rejection(self):
        for kind, key, url, raw in [
            ("directory", "US", "https://evil.example/x.json", DIRECTORY_RAW),
            ("directory", "US", "http://www.sec.gov/x.json", DIRECTORY_RAW),
            ("directory", "US", "https://www.sec.gov.evil.example/x", DIRECTORY_RAW),
            ("treasury", "2025", "https://www.sec.gov/x", b"<x/>"),
            ("prices", "ABC", "https://example.org/p.csv?token=1", PRICES_CSV),
            ("prices", "ABC", "https://user@example.org/p.csv", PRICES_CSV),
            ("signals", "ABC", "http://example.org/signals", b"{}"),
            ("signals", "ABC", "https://127.0.0.1/signals", b"{}"),
        ]:
            with self.assertRaises(ValueError, msg=url):
                ingest.save(kind, key, url, raw)
        # Loopback signals and citation prices are accepted.
        ingest.save(
            "signals",
            "ABC",
            "http://127.0.0.1:8080/v1/signals?company=ABC",
            json.dumps(
                {
                    "items": [
                        {
                            "id": "1",
                            "url": "https://example.org/a",
                            "headline": "h",
                            "published_at": "2026-01-01",
                            "source": "wire",
                            "tags": ["company:abc"],
                        }
                    ]
                }
            ).encode(),
        )
        ingest.save("prices", "ABC", "https://example.org/p.csv", PRICES_CSV)

    def test_market_provider_host_rejection(self):
        row = market.bar("ABC", "2025-01-02", 10, 11, 9, 10, 100, "raw")
        with self.assertRaises(ValueError):
            market.put("archive", "prices", "ABC-2025",
                       "https://evil.example/x.json", b"{}", [row])
        with self.assertRaises(ValueError):
            market.put("massive", "prices", "2025-01-02",
                       "https://api.massive.com.evil.example/x", b"{}", [row])
        with self.assertRaises(ValueError):
            market.put("unknown", "prices", "x",
                       "https://example.org/x", b"{}", [row])

    def test_download_url_validation_no_network(self):
        with patch.dict(
            "os.environ", {"DATA_USER_AGENT": "Project contact@example.org"}
        ):
            for url in [
                "http://www.sec.gov/x",
                "https://evil.example/x",
                "https://www.sec.gov.evil.example/x",
                "-oProxyCommand=evil",
                "file:///etc/passwd",
            ]:
                with self.assertRaises(ValueError, msg=url):
                    ingest.download(url)
        with patch.dict(
            "os.environ", {"DATA_USER_AGENT": "-evil contact@example.org"}
        ):
            with self.assertRaises(ValueError):
                ingest.download("https://www.sec.gov/x")

    # -- rollback guards -------------------------------------------------

    def test_rollback_rejection_and_override(self):
        now = datetime.now(UTC)
        ingest.save("directory", "US", DIRECTORY_URL, DIRECTORY_RAW,
                    retrieved_at=now.isoformat())
        with self.assertRaises(ValueError):
            ingest.save(
                "directory", "US", DIRECTORY_URL, DIRECTORY_RAW2,
                retrieved_at=(now - timedelta(days=1)).isoformat(),
            )
        with patch.dict("os.environ", {"ALLOW_ROLLBACK": "yes"}):
            ingest.save(
                "directory", "US", DIRECTORY_URL, DIRECTORY_RAW2,
                retrieved_at=(now - timedelta(days=1)).isoformat(),
            )

    def test_listings_observation_rollback(self):
        url = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
        ingest.save("listings", "nasdaq", url, listings_raw("0102202607:00"))
        with self.assertRaises(ValueError):
            ingest.save("listings", "nasdaq", url, listings_raw("0101202607:00"))

    # -- normalizer / retrieved_at ---------------------------------------

    def test_normalizer_and_retrieved_at_stored(self):
        stamp = datetime.now(UTC).isoformat()
        ingest.save("directory", "US", DIRECTORY_URL, DIRECTORY_RAW,
                    retrieved_at=stamp, source_revision="rev-1")
        doc = provenance.verified_read("directory", "US")
        self.assertEqual(provenance.RULES, "us-data/0.9.0")
        self.assertEqual(doc["evidence"]["normalizer"], "us-data/0.9.0")
        self.assertEqual(doc["retrieved_at"], stamp)
        self.assertEqual(doc["source_revision"], "rev-1")
        self.assertIsNotNone(doc["stored_at"])
        self.assertIn("origin not authenticated", doc["evidence"]["verification"])

    def test_retrieved_at_none_for_local_file(self):
        ingest.save("prices", "ABC", "https://example.org/p.csv", PRICES_CSV)
        doc = provenance.verified_read("prices", "ABC")
        self.assertIsNone(doc["retrieved_at"])
        self.assertIsNotNone(doc["stored_at"])

    # -- cache tamper detection ------------------------------------------

    def test_cache_tamper_detection(self):
        ingest.save("directory", "US", DIRECTORY_URL, DIRECTORY_RAW)
        first = provenance.verified_read("directory", "US")
        first["data"][0]["name"] = "mutated"
        second = provenance.verified_read("directory", "US")  # cache hit
        self.assertEqual(second["data"][0]["name"], "Example")
        with ingest.connect() as db:
            db.execute("UPDATE snapshots SET body='[]'")
            db.commit()
        with self.assertRaises(HTTPException) as ctx:
            provenance.verified_read("directory", "US")
        self.assertEqual(ctx.exception.status_code, 503)

    def test_raw_tamper_detection(self):
        ingest.save("directory", "US", DIRECTORY_URL, DIRECTORY_RAW)
        provenance.verified_read("directory", "US")
        with ingest.connect() as db:
            db.execute("UPDATE archive SET raw=?", (DIRECTORY_RAW2,))
            db.commit()
        with self.assertRaises(HTTPException) as ctx:
            provenance.verified_read("directory", "US")
        self.assertEqual(ctx.exception.status_code, 503)

    # -- receipt ----------------------------------------------------------

    def test_receipt_determinism_and_identities(self):
        ingest.save("directory", "US", DIRECTORY_URL, DIRECTORY_RAW)
        ingest.save("funds", "US",
                    "https://www.sec.gov/files/company_tickers_mf.json",
                    DIRECTORY_RAW)
        digest = hashlib.sha256(DIRECTORY_RAW).hexdigest()
        one = provenance.receipt(digest)
        two = provenance.receipt(digest)
        self.assertEqual(one, two)
        self.assertEqual(
            [(i["dataset"], i["identity"]) for i in one["identities"]],
            [("directory", "US"), ("funds", "US")],
        )
        self.assertEqual(one["normalizer"], "us-data/0.9.0")

    def test_receipt_rights_both_branches(self):
        # Archive branch: licensed bytes stored as a prices snapshot.
        ingest.save("prices", "ABC",
                    "https://api.massive.com/v2/aggs/ABC", PRICES_CSV)
        digest = hashlib.sha256(PRICES_CSV).hexdigest()
        with self.assertRaises(HTTPException) as ctx:
            provenance.receipt(digest)
        self.assertEqual(ctx.exception.status_code, 403)
        with self.assertRaises(HTTPException) as ctx:
            provenance.verified_read("prices", "ABC")
        self.assertEqual(ctx.exception.status_code, 403)
        # Versions branch: market batch from Massive.
        row = market.bar("ABC", "2025-01-02", 10, 11, 9, 10, 100, "unadjusted")
        raw = b'{"results":[]}'
        market.put("massive", "prices", "2025-01-02",
                   "https://api.massive.com/v2/aggs/grouped/2025-01-02",
                   raw, [row])
        market_digest = hashlib.sha256(raw).hexdigest()
        with self.assertRaises(HTTPException) as ctx:
            provenance.receipt(market_digest)
        self.assertEqual(ctx.exception.status_code, 403)
        with patch.dict("os.environ", {"MASSIVE_DISPLAY_AUTHORIZED": "yes"}):
            self.assertTrue(provenance.receipt(digest)["verified"])
            self.assertTrue(provenance.receipt(market_digest)["verified"])

    def test_receipt_dolt_bad_shape_is_503(self):
        row = market.bar("ABC", "2025-01-02", 10, 11, 9, 10, 100, "raw")
        raw = b'{"pages": "not-a-list"}'
        market.put("dolt", "prices", "2025-01-02",
                   "https://www.dolthub.com/api/v1alpha1/post-no-preference/stocks/master",
                   raw, [row])
        with self.assertRaises(HTTPException) as ctx:
            provenance.receipt(hashlib.sha256(raw).hexdigest())
        self.assertEqual(ctx.exception.status_code, 503)

    # -- parse limits ------------------------------------------------------

    def test_parse_depth_nan_entity(self):
        deep = b'{"fields":[],"data":' + b"[" * 150 + b"]" * 150 + b"}"
        with self.assertRaises(ValueError):
            ingest.parse("directory", "US", deep)
        with self.assertRaises(ValueError):
            ingest.parse("facts", "1", b'{"cik":1,"facts":{"a":{"b":{"units":{"USD":[{"val":NaN}]}}}}}')
        with self.assertRaises(ValueError):
            ingest.parse("facts", "1", b'{"cik":1,"facts":{"a":{"b":{"units":{"USD":[{"val":Infinity}]}}}}}')
        with self.assertRaises(ValueError):
            ingest.parse(
                "treasury", "2025",
                b'<?xml version="1.0"?><!DOCTYPE x [<!ENTITY e "boom">]>'
                b"<feed><entry><content><properties>"
                b"<NEW_DATE>2025-01-02</NEW_DATE><BC_10YEAR>4.0</BC_10YEAR>"
                b"</properties></content></entry></feed>",
            )

    def test_treasury_validation(self):
        def doc(rows):
            entries = "".join(
                "<entry><content><properties>"
                f"<NEW_DATE>{day}</NEW_DATE><BC_10YEAR>{rate}</BC_10YEAR>"
                "</properties></content></entry>"
                for day, rate in rows
            )
            return f"<feed>{entries}</feed>".encode()

        ok = ingest.parse("treasury", "2025",
                          doc([("2025-01-02", "4.0"), ("2025-01-03", "4.1")]))
        self.assertEqual(len(ok), 2)
        for rows in [
            [("2025-01-03", "4.0"), ("2025-01-02", "4.1")],  # unsorted
            [("2025-01-02", "4.0"), ("2025-01-02", "4.1")],  # duplicate
            [("2025-13-02", "4.0")],  # invalid date
            [("2025-01-02", "inf")],  # non-finite rate
            [("2024-01-02", "4.0")],  # wrong year
        ]:
            with self.assertRaises(ValueError, msg=str(rows)):
                ingest.parse("treasury", "2025", doc(rows))

    def test_directory_and_submissions_types(self):
        with self.assertRaises(ValueError):
            ingest.parse(
                "directory", "US",
                b'{"fields":["cik","ticker","name","exchange"],'
                b'"data":[[true,"ABC","Example","Nasdaq"]]}',
            )
        with self.assertRaises(ValueError):
            ingest.parse(
                "submissions", "1",
                b'{"cik":1,"filings":{"recent":{'
                b'"accessionNumber":["bad"],"form":["10-K"]}}}',
            )
        with self.assertRaises(ValueError):
            ingest.parse(
                "submissions", "1",
                b'{"cik":1,"filings":{"recent":{'
                b'"accessionNumber":["0000000001-25-000001"],"form":[10]}}}',
            )

    # -- magnitude bounds ---------------------------------------------------

    def test_magnitude_bounds(self):
        for bad in [True, "1E+999999999", "10000001", 0, -1, "nan", None, ""]:
            with self.assertRaises(ValueError, msg=repr(bad)):
                market.positive(bad)
        self.assertEqual(market.positive("10000000"), "10000000")
        with self.assertRaises(ValueError):
            market.bar("ABC", "2025-01-02", 10, 11, 9, 10, True, "raw")
        with self.assertRaises(ValueError):
            market.bar("ABC", "2025-01-02", 10, 11, 9, 10, "1E+16", "raw")
        with self.assertRaises(ValueError):
            market.bar("ABC", "2025-01-02", 10, "1E+8", 9, 10, 100, "raw")

    # -- market storage ------------------------------------------------------

    def _archive_row(self, day="2025-01-02", close=10):
        return market.bar("ABC", day, close, close + 1, close - 1, close, 100,
                          "unspecified")

    def test_raw_only_in_versions(self):
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/us/symbol/ABC/prices/2025.json",
                   b'{"v":1}', [self._archive_row()])
        with ingest.connect(readonly=True) as db:
            batch_raw, normalizer = db.execute(
                "SELECT raw,normalizer FROM batches"
            ).fetchone()
            version_raw = db.execute("SELECT raw FROM versions").fetchone()[0]
        self.assertEqual(batch_raw, b"")
        self.assertEqual(version_raw, b'{"v":1}')
        self.assertEqual(normalizer, "us-data/0.9.0")
        rows, total, meta = provenance.all_observations(
            "ABC", "prices", "2025-01-01", "2025-01-31", provider="archive"
        )
        self.assertEqual((len(rows), total), (1, 1))
        self.assertTrue(meta["complete"])
        self.assertEqual(rows[0]["evidence"]["normalizer"], "us-data/0.9.0")
        self.assertTrue(rows[0]["complete"])

    def test_retention_prune(self):
        with patch.dict("os.environ", {"MAX_RAW_VERSIONS": "2"}):
            for i in range(5):
                market.put(
                    "archive", "prices", "ABC-2025",
                    "https://securities-js.github.io/market-data/x.json",
                    json.dumps({"v": i}).encode(),
                    [self._archive_row()],
                )
        with ingest.connect(readonly=True) as db:
            versions = db.execute("SELECT count(*) FROM versions").fetchone()[0]
            referenced = db.execute(
                "SELECT count(*) FROM versions v WHERE EXISTS "
                "(SELECT 1 FROM batches b WHERE b.digest=v.digest)"
            ).fetchone()[0]
        self.assertEqual(referenced, 1)
        self.assertLessEqual(versions, 3)  # 1 referenced + cap 2 unreferenced

    def test_incomplete_certify_flag(self):
        market.put(
            "archive", "prices", "ABC-2025",
            "https://securities-js.github.io/market-data/x.json",
            b'{"v":1}', [self._archive_row()],
            rejected=[("2025-01-03", "invalid or incomplete OHLCV")],
        )
        with ingest.connect(readonly=True) as db:
            status = provenance.check_partitions(
                db, [("archive", "prices", "ABC-2025")]
            )
        entry = status[("archive", "prices", "ABC-2025")]
        self.assertTrue(entry["verified"] and entry["digest_match"])
        self.assertFalse(entry["complete"])
        self.assertEqual(entry["rejected"], 1)
        rows, total, meta = provenance.all_observations(
            "ABC", "prices", "2025-01-01", "2025-01-31", provider="archive"
        )
        self.assertEqual(len(rows), 1)  # served, but flagged
        self.assertFalse(meta["complete"])
        self.assertEqual(meta["incomplete_partitions"][0]["partition"], "ABC-2025")
        self.assertFalse(rows[0]["complete"])

    def test_complete_false_param(self):
        market.put(
            "archive", "prices", "ABC-2025",
            "https://securities-js.github.io/market-data/x.json",
            b'{"v":1}', [self._archive_row()], complete=False,
        )
        with ingest.connect(readonly=True) as db:
            complete = db.execute(
                "SELECT complete FROM verified_batches"
            ).fetchone()[0]
        self.assertEqual(complete, 0)

    def test_all_observations_pagination(self):
        rows_in = [
            self._archive_row("2025-01-02"),
            self._archive_row("2025-01-03"),
            self._archive_row("2025-01-06"),
        ]
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/x.json",
                   b'{"v":1}', rows_in)
        page, total, _ = provenance.all_observations(
            "ABC", "prices", "2025-01-01", "2025-01-31",
            provider="archive", limit=2, offset=0,
        )
        self.assertEqual((len(page), total), (2, 3))
        page2, total2, _ = provenance.all_observations(
            "ABC", "prices", "2025-01-01", "2025-01-31",
            provider="archive", limit=2, offset=2,
        )
        self.assertEqual((len(page2), total2), (1, 3))
        with self.assertRaises(ValueError):
            provenance.all_observations(
                "ABC", "prices", "2025-01-01", "2025-01-31",
                provider="archive", limit=2, offset=10**12,
            )

    def test_payload_tamper_503(self):
        market.put("archive", "prices", "ABC-2025",
                   "https://securities-js.github.io/market-data/x.json",
                   b'{"v":1}', [self._archive_row()])
        with ingest.connect() as db:
            db.execute("UPDATE observations SET payload='{}'")
            db.commit()
        with self.assertRaises(HTTPException) as ctx:
            provenance.all_observations(
                "ABC", "prices", "2025-01-01", "2025-01-31", provider="archive"
            )
        self.assertEqual(ctx.exception.status_code, 503)

    def test_check_partitions_missing(self):
        market.ensure_schema().close()
        with ingest.connect(readonly=True) as db:
            status = provenance.check_partitions(
                db, [("archive", "prices", "NOPE-2025")]
            )
        self.assertFalse(status[("archive", "prices", "NOPE-2025")]["exists"])

    # -- sec_facts ------------------------------------------------------------

    def test_sec_facts_pointer_and_accession(self):
        doc = {
            "data": {
                "cik": 1,
                "facts": {
                    "us-gaap": {
                        "Rev/enue~x": {
                            "units": {
                                "USD/shares": [
                                    {
                                        "val": 5,
                                        "accn": "not-an-accession",
                                        "filed": "2025-02-01",
                                        "end": "2024-12-31",
                                    },
                                    {
                                        "val": 6,
                                        "accn": "0000000001-25-000001",
                                        "filed": "2025-02-01",
                                        "end": "2024-12-31",
                                    },
                                ]
                            }
                        }
                    }
                },
            },
            "source": "https://data.sec.gov/api/xbrl/companyfacts/CIK0000000001.json",
            "retrieved_at": None,
            "stored_at": "2026-01-01T00:00:00+00:00",
            "source_sha256": "ab" * 32,
            "evidence": {
                "dataset": "facts",
                "identity": "0000000001",
                "normalizer": "us-data/0.9.0",
                "source_receipt": "/v1/evidence/" + "ab" * 32,
            },
        }
        out = provenance.sec_facts(doc, "us-gaap", "Rev/enue~x", "USD/shares")
        bad, good = out["data"]
        self.assertEqual(
            bad["pointer"], "/facts/us-gaap/Rev~1enue~0x/units/USD~1shares/0"
        )
        self.assertIsNone(bad["filing"])
        self.assertFalse(bad["traceable"])
        self.assertIn("/Archives/edgar/data/1/000000000125000001/", good["filing"])
        self.assertTrue(good["traceable"])


if __name__ == "__main__":
    unittest.main()
