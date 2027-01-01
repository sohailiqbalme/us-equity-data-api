"""Round 4 peers: SIC index, bulk zip ingest, parallel fast ingest.

Synthetic fixtures and injected fetch/download functions only; no
network. Covers: lightweight sic_index storage, streaming bulk
submissions.zip parsing (only cik/sic/name/tickers, no full
documents stored), idempotent/resumable upserts, targeted candidate
selection, bounded parallel workers behind one shared rate limiter
(aggregate <= 10/second proven with a fake clock), failure
isolation with {source, record, field, reason} rejects plus the
standardized reject triple, and peers lookup using the index first
(candidates beyond the initially ingested sample) with stored
submissions as fallback.
"""

import io
import json
import os
import sqlite3
import tempfile
import threading
import unittest
import zipfile
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

from us_equity_data_api.collectors import peers_universe as peers
from us_equity_data_api.collectors import sec, sic_index

AGENT = "Fake Project fake@university.edu"
NOW = datetime(2027, 1, 1, tzinfo=UTC)


def cik10(number):
    return f"{number:010d}"


def doc(cik, sic="7372", tickers=None, name=None):
    document = {
        "cik": int(cik),
        "name": name or f"Corp {int(cik)}",
        "tickers": tickers if tickers is not None
        else [f"T{int(cik)}"],
        "exchanges": ["Nasdaq"],
        "filings": {
            "recent": {
                "accessionNumber": [f"{int(cik):010d}-25-000001"],
                "form": ["10-K"],
                "filingDate": ["2025-02-01"],
                "acceptanceDateTime": ["2025-02-01T12:00:00.000Z"],
                "primaryDocument": ["doc.htm"],
                "reportDate": ["2024-12-31"],
            },
            "files": [],
        },
    }
    if sic is not None:
        document["sic"] = sic
        document["sicDescription"] = "Services-Prepackaged Software"
    return document


def directory_rows(*ciks):
    return [
        {"cik": cik, "name": f"Corp {cik}", "ticker": f"T{cik}",
         "exchange": "Nasdaq"}
        for cik in ciks
    ]


def make_bulk_zip(path, entries):
    """entries: {arcname: obj|str|bytes}"""
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, payload in entries.items():
            if isinstance(payload, (dict, list)):
                payload = json.dumps(payload)
            zf.writestr(name, payload)
    return path


class SicIndexTestCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.db = self.tmp / "test.sqlite"
        previous = sec.DB
        self.addCleanup(setattr, sec, "DB", previous)
        sec.DB = self.db

    def rows(self):
        with sqlite3.connect(self.db) as db:
            return db.execute(
                "SELECT cik,symbol,sic,sic_description,name,source,"
                "retrieved_at FROM sic_index ORDER BY cik,symbol"
            ).fetchall()


class BulkZipTests(SicIndexTestCase):
    def _zip(self):
        return make_bulk_zip(self.tmp / "submissions.zip", {
            f"CIK{cik10(1)}.json": doc(1, tickers=["AAA", "AAB"]),
            f"CIK{cik10(2)}.json": doc(2, sic=7372),
            f"CIK{cik10(3)}.json": doc(3, sic=None, tickers=[]),
            # Archive page: counted, never parsed for SIC.
            f"CIK{cik10(1)}-submissions-001.json": {"form": ["10-K"]},
            "README.txt": "not a company",
            f"CIK{cik10(4)}.json": "not json {",
            # CIK inside does not match the entry name.
            f"CIK{cik10(5)}.json": doc(6),
            f"CIK{cik10(7)}.json": doc(
                7, sic="bogus", tickers=["OK", "bad ticker!"]),
        })

    def test_bulk_ingest_extracts_only_index_fields(self):
        summary = sic_index.ingest_bulk_submissions_zip(
            self._zip(), self.db, retrieved_at=NOW)
        self.assertEqual(summary["entry_count"], 8)
        self.assertEqual(summary["candidate_entry_count"], 6)
        self.assertEqual(summary["skipped_archive_page_count"], 1)
        self.assertEqual(summary["skipped_other_entry_count"], 1)
        self.assertEqual(summary["processed_count"], 6)
        self.assertEqual(summary["indexed_count"], 4)
        self.assertEqual(summary["indexed_with_sic_count"], 2)
        self.assertEqual(summary["indexed_without_sic_count"], 2)
        rows = self.rows()
        self.assertEqual(
            [(r[0], r[1], r[2]) for r in rows],
            [
                (cik10(1), "AAA", "7372"),
                (cik10(1), "AAB", "7372"),
                (cik10(2), "T2", "7372"),
                (cik10(3), "", None),      # indexed, no SIC/ticker
                (cik10(7), "OK", None),    # bad SIC/ticker dropped
            ],
        )
        self.assertEqual(rows[0][3], "Services-Prepackaged Software")
        self.assertEqual(rows[0][5], sic_index.BULK_SUBMISSIONS_URL)
        self.assertEqual(rows[0][6], NOW.isoformat())
        # No full submissions stored: no snapshots table at all.
        with sqlite3.connect(self.db) as db:
            tables = {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            columns = [r[1] for r in db.execute(
                "PRAGMA table_info(sic_index)")]
        self.assertNotIn("snapshots", tables)
        self.assertEqual(columns, list(sic_index.COLUMNS))

    def test_bulk_reject_shape_and_standardized_triple(self):
        summary = sic_index.ingest_bulk_submissions_zip(
            self._zip(), self.db, retrieved_at=NOW)
        for reject in summary["rejects"]:
            self.assertEqual(
                set(reject), {"source", "record", "field", "reason"})
        reasons = {(r["record"], r["field"], r["reason"])
                   for r in summary["rejects"]}
        self.assertIn(
            (f"CIK{cik10(4)}.json", "document",
             "document_unreadable_json"), reasons)
        self.assertIn(
            (f"CIK{cik10(5)}.json", "cik", "cik_mismatch"), reasons)
        self.assertIn(
            (f"CIK{cik10(7)}.json", "sic", "sic_invalid_format"),
            reasons)
        self.assertIn(
            (f"CIK{cik10(7)}.json", "tickers",
             "ticker_invalid_format"), reasons)
        self.assertEqual(summary["reject_count"], 4)
        self.assertEqual(
            sum(summary["reject_reason_counts"].values()), 4)
        self.assertEqual(
            summary["reject_reasons"],
            sorted(summary["reject_reason_counts"]))
        for record in summary["reject_reason_records"]:
            self.assertIn("code", record)
            self.assertIn("count", record)

    def test_bulk_idempotent_older_guard_and_targeting(self):
        path = self._zip()
        sic_index.ingest_bulk_submissions_zip(
            path, self.db, retrieved_at=NOW)
        again = sic_index.ingest_bulk_submissions_zip(
            path, self.db, retrieved_at=NOW)
        self.assertEqual(again["indexed_count"], 4)
        self.assertEqual(len(self.rows()), 5)
        # An older archive never overwrites fresher rows.
        older = sic_index.ingest_bulk_submissions_zip(
            path, self.db, retrieved_at=NOW - timedelta(days=90))
        self.assertEqual(older["indexed_count"], 0)
        self.assertEqual(older["skipped_older_count"], 4)
        # Targeted: only directory CIKs are parsed/indexed.
        targeted_db = self.tmp / "targeted.sqlite"
        summary = sic_index.ingest_bulk_submissions_zip(
            path, targeted_db, directory=directory_rows(1, 2),
            retrieved_at=NOW)
        self.assertEqual(summary["targeted_cik_count"], 2)
        self.assertEqual(summary["indexed_count"], 2)
        self.assertEqual(summary["skipped_outside_target_count"], 4)

    def test_bulk_limit_skip_fresh_resumable_and_dry_run(self):
        entries = {
            f"CIK{cik10(n)}.json": doc(n) for n in range(1, 11)
        }
        path = make_bulk_zip(self.tmp / "submissions.zip", entries)
        dry = sic_index.ingest_bulk_submissions_zip(
            path, self.db, retrieved_at=NOW, dry_run=True)
        self.assertEqual(dry["indexed_count"], 10)
        self.assertFalse(self.db.exists())  # dry run creates nothing
        first = sic_index.ingest_bulk_submissions_zip(
            path, self.db, retrieved_at=NOW, limit=4,
            skip_fresh=True, now=NOW)
        self.assertEqual(first["indexed_count"], 4)
        self.assertEqual(first["remaining_candidate_count"], 6)
        # Resume with the same command shape: fresh ones skipped.
        second = sic_index.ingest_bulk_submissions_zip(
            path, self.db, retrieved_at=NOW, limit=4,
            skip_fresh=True, now=NOW)
        self.assertEqual(second["skipped_fresh_count"], 4)
        self.assertEqual(second["indexed_count"], 4)
        third = sic_index.ingest_bulk_submissions_zip(
            path, self.db, retrieved_at=NOW, skip_fresh=True,
            now=NOW)
        self.assertEqual(third["indexed_count"], 2)
        self.assertEqual(
            sic_index.sic_index_stats(self.db, now=NOW)
            ["indexed_company_count"], 10)

    def test_bulk_entry_size_cap_and_bad_zip(self):
        path = make_bulk_zip(self.tmp / "submissions.zip", {
            f"CIK{cik10(1)}.json": doc(1),
        })
        summary = sic_index.ingest_bulk_submissions_zip(
            path, self.db, retrieved_at=NOW, max_entry_bytes=10)
        self.assertEqual(summary["indexed_count"], 0)
        self.assertEqual(
            summary["rejects"][0]["reason"], "entry_too_large")
        bad = self.tmp / "bad.zip"
        bad.write_bytes(b"not a zip")
        with self.assertRaises(ValueError):
            sic_index.ingest_bulk_submissions_zip(bad, self.db)

    def test_fetch_bulk_zip_mocked_and_url_rules(self):
        dest = self.tmp / "dl" / "submissions.zip"
        seen = []

        def download(url):
            seen.append(url)
            return b"PK fake archive bytes"

        summary = sic_index.fetch_bulk_submissions_zip(
            dest, download_fn=download)
        self.assertEqual(seen, [sic_index.BULK_SUBMISSIONS_URL])
        self.assertEqual(dest.read_bytes(), b"PK fake archive bytes")
        self.assertEqual(summary["byte_count"], 21)
        for bad_url in (
            "http://www.sec.gov/Archives/edgar/daily-index/"
            "bulkdata/submissions.zip",
            "https://evil.example/submissions.zip",
            "https://www.sec.gov.evil.example/submissions.zip",
            "https://www.sec.gov/other.zip",
            "https://user@www.sec.gov/x/submissions.zip",
        ):
            with self.assertRaises(ValueError, msg=bad_url):
                sic_index.fetch_bulk_submissions_zip(
                    dest, url=bad_url, download_fn=download)
        self.assertEqual(len(seen), 1)  # bad URLs never fetched


class RateLimiterTests(unittest.TestCase):
    def test_fake_clock_slots_spaced_aggregate_capped(self):
        clock = [1000.0]
        sleeps = []
        limiter = sic_index.SharedRateLimiter(
            8, clock=lambda: clock[0],
            sleep=lambda s: sleeps.append(s))
        slots = [limiter.acquire() for _ in range(25)]
        for earlier, later in zip(slots, slots[1:]):
            self.assertAlmostEqual(later - earlier, 0.125)
        # Aggregate proof: the 9th slot is >=1s after the 1st, so
        # no one-second window holds more than 8 requests.
        for i in range(len(slots) - 8):
            self.assertGreaterEqual(slots[i + 8] - slots[i], 1.0 - 1e-9)
        self.assertEqual(limiter.acquired_count, 25)
        self.assertEqual(len(sleeps), 24)

    def test_threaded_acquire_still_spaced(self):
        limiter = sic_index.SharedRateLimiter(
            10, clock=lambda: 0.0, sleep=lambda s: None)
        slots, lock = [], threading.Lock()

        def grab():
            slot = limiter.acquire()
            with lock:
                slots.append(slot)

        threads = [threading.Thread(target=grab) for _ in range(40)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        slots.sort()
        for earlier, later in zip(slots, slots[1:]):
            self.assertAlmostEqual(later - earlier, 0.1)
        for i in range(len(slots) - 10):
            self.assertGreaterEqual(slots[i + 10] - slots[i], 1.0 - 1e-9)

    def test_rate_validation_and_default(self):
        self.assertEqual(sic_index.DEFAULT_RATE_PER_SECOND, 8.0)
        self.assertLessEqual(
            sic_index.DEFAULT_RATE_PER_SECOND, 10)
        for bad in (0, -1, 10.5, float("inf"), "fast", True):
            with self.assertRaises(ValueError, msg=repr(bad)):
                sic_index.SharedRateLimiter(bad)
        sic_index.SharedRateLimiter(10)  # ceiling itself allowed
        sic_index.SharedRateLimiter(0.5)  # lower is fine


class FastCollectTests(SicIndexTestCase):
    def _limiter(self, rate=8):
        self.slots = []
        limiter = sic_index.SharedRateLimiter(
            rate, clock=lambda: 0.0, sleep=lambda s: None)
        original = limiter.acquire

        def acquire():
            slot = original()
            self.slots.append(slot)
            return slot

        limiter.acquire = acquire
        return limiter

    def test_parallel_collect_widens_beyond_sample(self):
        fetched = []
        lock = threading.Lock()

        def fetch(cik):
            with lock:
                fetched.append(cik)
            return doc(cik)

        summary = sic_index.collect_sic_index(
            directory_rows(*range(1, 46)), self.db,
            fetch_fn=fetch, workers=8,
            rate_limiter=self._limiter(8), now=NOW)
        self.assertEqual(summary["attempted_count"], 45)
        self.assertEqual(summary["indexed_count"], 45)
        self.assertEqual(summary["failed_count"], 0)
        self.assertEqual(sorted(fetched),
                         [cik10(n) for n in range(1, 46)])
        # Every request gated: 45 slots, aggregate <=8/second.
        self.assertEqual(len(self.slots), 45)
        ordered = sorted(self.slots)
        for i in range(len(ordered) - 8):
            self.assertGreaterEqual(ordered[i + 8] - ordered[i], 1.0 - 1e-9)
        # Peers now widen well beyond a 30-company sample.
        result = sic_index.find_same_sic_peers(
            self.db, cik=1, limit=100)
        self.assertEqual(result["candidate_source"], "sic_index")
        self.assertEqual(result["candidate_count"], 44)
        self.assertGreater(result["candidates_returned"], 30)

    def test_resumable_skip_fresh_stale_refetch_refresh(self):
        fetched = []

        def fetch(cik):
            fetched.append(cik)
            return doc(cik)

        rows = directory_rows(1, 2, 3)
        sic_index.collect_sic_index(
            rows, self.db, fetch_fn=fetch, workers=2,
            rate_limiter=self._limiter(), now=NOW)
        fetched.clear()
        again = sic_index.collect_sic_index(
            rows, self.db, fetch_fn=fetch, workers=2,
            rate_limiter=self._limiter(), now=NOW)
        self.assertEqual(fetched, [])
        self.assertEqual(again["skipped_fresh_count"], 3)
        self.assertEqual(again["attempted_count"], 0)
        # Stale after the freshness window: re-fetched.
        later = NOW + timedelta(days=31)
        stale = sic_index.collect_sic_index(
            rows, self.db, fetch_fn=fetch, workers=2,
            rate_limiter=self._limiter(), now=later)
        self.assertEqual(stale["attempted_count"], 3)
        # Refresh forces even fresh rows.
        fetched.clear()
        refreshed = sic_index.collect_sic_index(
            rows, self.db, fetch_fn=fetch, workers=2,
            rate_limiter=self._limiter(), now=later, refresh=True)
        self.assertEqual(refreshed["attempted_count"], 3)

    def test_failure_isolation_and_reject_shape(self):
        def fetch(cik):
            if cik == cik10(2):
                raise sec.SourceUnavailableError(
                    "source_unavailable_http_429")
            if cik == cik10(3):
                return doc(99)  # mismatch
            return doc(cik)

        summary = sic_index.collect_sic_index(
            directory_rows(1, 2, 3, 4), self.db, fetch_fn=fetch,
            workers=4, rate_limiter=self._limiter(), now=NOW)
        self.assertEqual(summary["indexed_count"], 2)
        self.assertEqual(summary["failed_count"], 2)
        for reject in summary["rejects"]:
            self.assertEqual(
                set(reject), {"source", "record", "field", "reason"})
        by_record = {r["record"]: r for r in summary["rejects"]}
        self.assertEqual(
            by_record[cik10(2)]["reason"],
            "source_unavailable_http_429")
        self.assertEqual(by_record[cik10(3)]["field"], "cik")
        self.assertEqual(
            by_record[cik10(3)]["reason"], "cik_mismatch")
        self.assertEqual(
            sum(summary["reject_reason_counts"].values()),
            summary["reject_count"])
        # Partial progress stored; rerun only retries the failures.
        retry = sic_index.collect_sic_index(
            directory_rows(1, 2, 3, 4), self.db,
            fetch_fn=lambda cik: doc(cik), workers=2,
            rate_limiter=self._limiter(), now=NOW)
        self.assertEqual(retry["planned_ciks"],
                         [cik10(2), cik10(3)])
        self.assertEqual(retry["indexed_count"], 2)

    def test_stored_submissions_indexed_without_fetch(self):
        sec.save(
            "directory", "US", sec.DIRECTORY,
            json.dumps({
                "fields": ["cik", "name", "ticker", "exchange"],
                "data": [[n, f"Corp {n}", f"T{n}", "Nasdaq"]
                         for n in (1, 2, 3)],
            }).encode(),
        )
        sec.save(
            "submissions", cik10(1),
            sec.issuer_sources(cik10(1))["submissions"],
            json.dumps(doc(1)).encode(),
        )
        fetched = []
        summary = sic_index.collect_sic_index(
            None, self.db,
            fetch_fn=lambda cik: fetched.append(cik) or doc(cik),
            workers=2, rate_limiter=self._limiter())
        self.assertEqual(
            summary["stored_indexing"]["indexed_count"], 1)
        self.assertEqual(sorted(fetched), [cik10(2), cik10(3)])
        # Stored full document untouched; index row added alongside.
        self.assertEqual(
            sic_index.sic_index_stats(self.db)
            ["indexed_company_count"], 3)

    def test_dry_run_and_validation(self):
        summary = sic_index.collect_sic_index(
            directory_rows(1, 2), self.db,
            fetch_fn=lambda cik: (_ for _ in ()).throw(
                AssertionError("dry run fetched")),
            dry_run=True, now=NOW)
        self.assertTrue(summary["dry_run"])
        self.assertEqual(summary["planned_count"], 2)
        self.assertFalse(self.db.exists())
        for kwargs in ({"workers": 0}, {"workers": 99},
                       {"rate_per_second": 11},
                       {"max_age_days": -1}, {"limit": -1}):
            with self.assertRaises(ValueError, msg=str(kwargs)):
                sic_index.collect_sic_index(
                    directory_rows(1), self.db,
                    fetch_fn=lambda cik: doc(cik), **kwargs)

    def test_select_candidates_targeted(self):
        plan = sic_index.select_sic_candidates(
            directory_rows(3, 1, 2, 2), [cik10(2)], limit=1)
        self.assertEqual(plan["directory_company_count"], 3)
        self.assertEqual(plan["skipped_fresh_count"], 1)
        self.assertEqual(plan["planned_ciks"], [cik10(1)])
        self.assertEqual(plan["remaining_after_plan_count"], 1)


class PeersLookupTests(SicIndexTestCase):
    def _save_stored(self, cik, sic="7372", tickers=None):
        sec.save(
            "submissions", cik10(cik),
            sec.issuer_sources(cik10(cik))["submissions"],
            json.dumps(doc(cik, sic=sic, tickers=tickers)).encode(),
        )

    def test_index_first_then_stored_fallback(self):
        # Stored universe: target + one peer.
        self._save_stored(1, tickers=["AAA"])
        self._save_stored(2, tickers=["BBB"])
        result = sic_index.find_same_sic_peers(self.db, cik=1)
        self.assertEqual(result["candidate_source"],
                         "stored_submissions")
        self.assertEqual(
            [c["cik"] for c in result["candidates"]], [cik10(2)])
        # Index a wider universe: index wins, beyond stored sample.
        path = make_bulk_zip(self.tmp / "submissions.zip", {
            f"CIK{cik10(n)}.json": doc(n) for n in range(1, 41)
        })
        sic_index.ingest_bulk_submissions_zip(
            path, self.db, retrieved_at=NOW)
        result = sic_index.find_same_sic_peers(
            self.db, symbol="aaa", limit=100)
        self.assertEqual(result["cik"], cik10(1))
        self.assertEqual(result["sic"], "7372")
        self.assertEqual(result["candidate_source"], "sic_index")
        self.assertEqual(result["candidate_count"], 39)
        candidate = result["candidates"][0]
        self.assertEqual(candidate["industry_code"], "7372")
        self.assertEqual(
            candidate["classification_system"], "SEC SIC")
        self.assertNotIn(
            cik10(1), [c["cik"] for c in result["candidates"]])
        universe = result["candidate_universe"]
        self.assertEqual(universe["sic_index_company_count"], 40)
        self.assertEqual(universe["stored_submissions_count"], 2)

    def test_no_sic_and_missing_db_are_honest(self):
        result = sic_index.find_same_sic_peers(self.db, cik=1)
        self.assertEqual(result["missing_reason"],
                         "database_not_ingested")
        self.assertFalse(self.db.exists())  # lookup creates nothing
        self._save_stored(6, sic=None)
        result = sic_index.find_same_sic_peers(self.db, cik=6)
        self.assertEqual(result["candidates"], [])
        self.assertEqual(
            result["missing_reason"],
            "industry_code_not_stored_for_company_cannot_match_peers")
        self._save_stored(4, sic="6021")
        result = sic_index.find_same_sic_peers(self.db, cik=4)
        self.assertEqual(
            result["missing_reason"],
            "no_same_sic_company_in_sic_index_or_stored_submissions")
        with self.assertRaises(ValueError):
            sic_index.find_same_sic_peers(self.db, cik="bad")
        with self.assertRaises(ValueError):
            sic_index.find_same_sic_peers(self.db, sic="bogus")


class CliModeTests(SicIndexTestCase):
    def _main(self, argv, env=None, **kwargs):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, env or {}, clear=True), \
                mock.patch.object(sec, "load_env", return_value=[]), \
                redirect_stdout(out), redirect_stderr(err):
            code = peers.main(argv, **kwargs)
        return code, out.getvalue(), err.getvalue()

    def test_bulk_zip_cli_no_user_agent_and_lookup(self):
        path = make_bulk_zip(self.tmp / "submissions.zip", {
            f"CIK{cik10(n)}.json": doc(n) for n in range(1, 6)
        })
        code, out, _err = self._main(["--bulk-zip", str(path)])
        self.assertEqual(code, 0, out)
        summary = json.loads(out)
        self.assertEqual(summary["indexed_count"], 5)
        self.assertIn("sic_index", summary[
            "candidate_universe_definition"])
        code, out, _err = self._main(["--lookup-cik", "1"])
        self.assertEqual(code, 0)
        result = json.loads(out)
        self.assertEqual(result["candidate_count"], 4)
        self.assertEqual(result["candidate_source"], "sic_index")

    def test_fast_cli_dry_run_and_injected_fetch(self):
        sec.save(
            "directory", "US", sec.DIRECTORY,
            json.dumps({
                "fields": ["cik", "name", "ticker", "exchange"],
                "data": [[n, f"Corp {n}", f"T{n}", "Nasdaq"]
                         for n in (1, 2, 3)],
            }).encode(),
        )
        code, out, _err = self._main(["--fast", "--dry-run"])
        self.assertEqual(code, 0, out)
        self.assertEqual(json.loads(out)["planned_count"], 3)
        # Fast without an agent is refused before any fetch.
        code, _out, err = self._main(
            ["--fast"],
            fetch_fn=lambda cik: (_ for _ in ()).throw(
                AssertionError("fetched without agent")))
        self.assertEqual(code, 2)
        self.assertIn("DATA_USER_AGENT", err)
        limiter = sic_index.SharedRateLimiter(
            8, clock=lambda: 0.0, sleep=lambda s: None)
        code, out, _err = self._main(
            ["--fast", "--workers", "2"],
            env={"DATA_USER_AGENT": AGENT},
            fetch_fn=lambda cik: doc(cik), rate_limiter=limiter)
        self.assertEqual(code, 0, out)
        self.assertEqual(json.loads(out)["indexed_count"], 3)

    def test_cli_rejects_bad_fast_args_and_mode_mix(self):
        for argv in (
            ["--fast", "--workers", "0"],
            ["--fast", "--rate-per-second", "11"],
            ["--fast", "--bulk-zip", "x.zip"],
            ["--download-bulk-zip"],
            ["--lookup-cik", "1", "--lookup-symbol", "AAA"],
        ):
            with redirect_stderr(io.StringIO()), \
                    self.assertRaises(SystemExit) as caught:
                peers.main(argv)
            self.assertEqual(caught.exception.code, 2, argv)

    def test_reexports_for_parent_wiring(self):
        for name in (
            "collect_sic_index", "ingest_bulk_submissions_zip",
            "fetch_bulk_submissions_zip", "find_same_sic_peers",
            "select_sic_candidates", "SharedRateLimiter",
            "BULK_SUBMISSIONS_URL",
        ):
            self.assertTrue(hasattr(peers, name), name)


if __name__ == "__main__":
    unittest.main()
