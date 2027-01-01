"""Peers candidate-universe collection (collect --source peers).

Synthetic fixtures and injected fetch functions only; no network.
The candidate universe is directory CIKs with a stored submissions
snapshot carrying SIC -- the directory itself has no SIC, so bulk
submissions ingest is what widens same-SIC peer matching beyond
the initially ingested sample.
"""

import io
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from us_equity_data_api import cli, config
from us_equity_data_api.collectors import peers_universe as peers
from us_equity_data_api.collectors import sec

AGENT = "Fake Project fake@university.edu"


def directory_rows(*ciks):
    return [
        {"cik": cik, "name": f"Corp {cik}", "ticker": f"T{cik}",
         "exchange": "Nasdaq"}
        for cik in ciks
    ]


def submissions_doc(cik, sic="7372"):
    doc = {
        "cik": int(cik),
        "name": f"Corp {int(cik)}",
        "tickers": [f"T{int(cik)}"],
        "exchanges": ["Nasdaq"],
        "fiscalYearEnd": "1231",
        "formerNames": [],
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
        doc["sic"] = sic
        doc["sicDescription"] = "Services-Prepackaged Software"
    return doc


def cik10(number):
    return f"{number:010d}"


class PlanTests(unittest.TestCase):
    def test_plan_unique_deterministic_skip_stored(self):
        rows = directory_rows(3, 1, 2, 2, 5) + [
            {"cik": "bad", "name": "Bad", "ticker": "BAD",
             "exchange": None},
            {"name": "No Cik", "ticker": "NOC", "exchange": None},
        ]
        plan = peers.build_plan(rows, [cik10(2), cik10(99)])
        self.assertEqual(plan["directory_row_count"], 7)
        self.assertEqual(plan["directory_company_count"], 4)
        self.assertEqual(plan["invalid_directory_row_count"], 2)
        self.assertEqual(plan["duplicate_directory_row_count"], 1)
        self.assertEqual(plan["stored_submissions_count"], 2)
        self.assertEqual(plan["stored_in_directory_count"], 1)
        self.assertEqual(plan["stored_outside_directory_count"], 1)
        self.assertEqual(plan["skipped_already_stored_count"], 1)
        self.assertEqual(plan["eligible_count"], 3)
        # Ascending CIK order regardless of directory row order.
        self.assertEqual(
            plan["planned_ciks"], [cik10(1), cik10(3), cik10(5)]
        )
        self.assertEqual(plan["remaining_after_plan_count"], 0)
        # SIC presence unknown without the scan: None, not invented.
        self.assertIsNone(plan["candidate_universe_count_before"])
        self.assertIn(
            "stored submissions snapshot carrying an SIC",
            plan["candidate_universe_definition"],
        )

    def test_plan_accepts_raw_directory_shape(self):
        raw = {
            "fields": ["cik", "name", "ticker", "exchange"],
            "data": [[2, "B Corp", "B", "NYSE"],
                     [1, "A Corp", "A", "Nasdaq"]],
        }
        plan = peers.build_plan(raw, [])
        self.assertEqual(plan["planned_ciks"], [cik10(1), cik10(2)])

    def test_plan_refresh_includes_stored(self):
        plan = peers.build_plan(
            directory_rows(1, 2, 3), [cik10(2)], refresh=True
        )
        self.assertEqual(plan["skipped_already_stored_count"], 0)
        self.assertEqual(plan["eligible_count"], 3)
        self.assertEqual(
            plan["planned_ciks"], [cik10(1), cik10(2), cik10(3)]
        )

    def test_plan_limit_offset_window(self):
        rows = directory_rows(1, 2, 3, 4, 5)
        plan = peers.build_plan(rows, [cik10(1)], limit=2, offset=1)
        self.assertEqual(plan["eligible_count"], 4)
        self.assertEqual(plan["planned_ciks"], [cik10(3), cik10(4)])
        self.assertEqual(plan["planned_count"], 2)
        self.assertEqual(plan["remaining_after_plan_count"], 1)
        # Offset past the end is an empty plan, not an error.
        plan = peers.build_plan(rows, [], offset=99)
        self.assertEqual(plan["planned_ciks"], [])
        self.assertEqual(plan["remaining_after_plan_count"], 0)

    def test_plan_candidate_count_from_sic_scan(self):
        plan = peers.build_plan(
            directory_rows(1, 2, 3), [cik10(1), cik10(2)],
            stored_with_sic_ciks=[cik10(1), cik10(99)],
        )
        # Only CIK 1 is directory + stored + SIC; 99 is outside.
        self.assertEqual(plan["candidate_universe_count_before"], 1)

    def test_plan_rejects_bad_window(self):
        for kwargs in ({"limit": -1}, {"offset": -1},
                       {"limit": True}, {"offset": 1.5}):
            with self.assertRaises(ValueError):
                peers.build_plan(directory_rows(1), [], **kwargs)

    def test_normalize_cik(self):
        self.assertEqual(peers.normalize_cik(320193), "0000320193")
        self.assertEqual(peers.normalize_cik("320193"), "0000320193")
        for bad in (0, -1, True, 1.5, "", "12a", None, 10_000_000_000):
            self.assertIsNone(peers.normalize_cik(bad), bad)


class CollectTests(unittest.TestCase):
    def test_collect_stores_counts_sic_and_paces(self):
        fetched, sleeps = [], []

        def fetch(cik):
            fetched.append(cik)
            sic = None if cik == cik10(3) else "7372"
            return submissions_doc(cik, sic=sic), {}, []

        summary = peers.collect_peers_universe(
            directory_rows(1, 2, 3), [cik10(1)],
            fetch_submissions_fn=fetch, sleep_fn=sleeps.append,
            stored_with_sic_ciks=[cik10(1)],
        )
        self.assertEqual(fetched, [cik10(2), cik10(3)])
        # One delay between the two companies, none before/after.
        self.assertEqual(sleeps, [peers.DEFAULT_DELAY_SECONDS])
        self.assertEqual(summary["attempted_count"], 2)
        self.assertEqual(summary["stored_count"], 2)
        self.assertEqual(summary["failed_count"], 0)
        self.assertEqual(summary["failures"], [])
        self.assertEqual(summary["fetched_with_sic_count"], 1)
        self.assertEqual(summary["fetched_without_sic_count"], 1)
        # Universe widens only by the SIC-carrying company.
        self.assertEqual(summary["candidate_universe_count_before"], 1)
        self.assertEqual(summary["candidate_universe_count_after"], 2)
        self.assertFalse(summary["dry_run"])

    def test_default_delay_respects_fair_access(self):
        self.assertGreaterEqual(peers.DEFAULT_DELAY_SECONDS, 0.1)
        self.assertLessEqual(peers.DEFAULT_DELAY_SECONDS, 0.6)
        # <=10 requests/second even without sec.download's pacing.
        self.assertLessEqual(1 / peers.DEFAULT_DELAY_SECONDS, 10)

    def test_custom_delay_and_floor(self):
        sleeps = []
        peers.collect_peers_universe(
            directory_rows(1, 2, 3), [],
            fetch_submissions_fn=lambda cik: (submissions_doc(cik), {}, []),
            delay_seconds=0.25, sleep_fn=sleeps.append,
        )
        self.assertEqual(sleeps, [0.25, 0.25])
        for bad in (0, 0.05, -1, float("inf"), "fast"):
            with self.assertRaises(ValueError):
                peers.collect_peers_universe(
                    directory_rows(1), [],
                    fetch_submissions_fn=lambda cik: None,
                    delay_seconds=bad, sleep_fn=lambda s: None,
                )

    def test_failure_isolation_and_reason_records(self):
        fetched = []

        def fetch(cik):
            fetched.append(cik)
            if cik in (cik10(2), cik10(4)):
                raise sec.SourceUnavailableError(
                    "source_unavailable_http_403",
                    "source unavailable: HTTP 403 from data.sec.gov",
                )
            if cik == cik10(3):
                raise ValueError("issuer mismatch")
            return submissions_doc(cik), {}, []

        summary = peers.collect_peers_universe(
            directory_rows(1, 2, 3, 4, 5), [],
            fetch_submissions_fn=fetch, sleep_fn=lambda s: None,
        )
        # Every company attempted; failures never stop the run.
        self.assertEqual(
            fetched, [cik10(n) for n in (1, 2, 3, 4, 5)]
        )
        self.assertEqual(summary["stored_count"], 2)
        self.assertEqual(summary["failed_count"], 3)
        self.assertEqual(
            summary["failures"],
            [
                {"code": "ValueError", "count": 1,
                 "example": cik10(3)},
                {"code": "source_unavailable_http_403", "count": 2,
                 "example": cik10(2)},
            ],
        )

    def test_missing_archive_pages_counted_not_failed(self):
        def fetch(cik):
            missing = [f"CIK{cik}-submissions-001.json"] \
                if cik == cik10(1) else []
            return submissions_doc(cik), {}, missing

        summary = peers.collect_peers_universe(
            directory_rows(1, 2), [], fetch_submissions_fn=fetch,
            sleep_fn=lambda s: None,
        )
        self.assertEqual(summary["stored_count"], 2)
        self.assertEqual(summary["failed_count"], 0)
        self.assertEqual(summary["incomplete_archive_count"], 1)
        self.assertEqual(summary["missing_archive_page_count"], 1)

    def test_dry_run_no_fetch_no_sleep_plan_counts(self):
        def fetch(cik):  # pragma: no cover - must not be called
            raise AssertionError("dry run fetched")

        summary = peers.collect_peers_universe(
            directory_rows(1, 2, 3, 4), [cik10(1)],
            fetch_submissions_fn=fetch, limit=2, dry_run=True,
            sleep_fn=lambda s: (_ for _ in ()).throw(
                AssertionError("dry run slept")),
            stored_with_sic_ciks=[cik10(1)],
        )
        self.assertTrue(summary["dry_run"])
        self.assertEqual(summary["attempted_count"], 0)
        self.assertEqual(summary["stored_count"], 0)
        self.assertEqual(summary["planned_count"], 2)
        self.assertEqual(summary["eligible_count"], 3)
        self.assertEqual(summary["remaining_after_plan_count"], 1)
        self.assertEqual(summary["candidate_universe_count_before"], 1)
        self.assertEqual(summary["candidate_universe_count_after"], 1)

    def test_resume_and_idempotent_skip_via_stored_set(self):
        stored = set()
        fetched = []

        def fetch(cik):
            fetched.append(cik)
            stored.add(cik)
            return submissions_doc(cik), {}, []

        rows = directory_rows(1, 2, 3)
        first = peers.collect_peers_universe(
            rows, stored, fetch_submissions_fn=fetch, limit=2,
            sleep_fn=lambda s: None,
        )
        self.assertEqual(first["stored_count"], 2)
        # Rerun (resume): stored CIKs skipped, only the rest fetched.
        second = peers.collect_peers_universe(
            rows, stored, fetch_submissions_fn=fetch,
            sleep_fn=lambda s: None,
        )
        self.assertEqual(second["skipped_already_stored_count"], 2)
        self.assertEqual(second["planned_ciks"], [cik10(3)])
        # Third run: fully ingested, nothing attempted.
        third = peers.collect_peers_universe(
            rows, stored, fetch_submissions_fn=fetch,
            sleep_fn=lambda s: None,
        )
        self.assertEqual(third["attempted_count"], 0)
        self.assertEqual(fetched, [cik10(1), cik10(2), cik10(3)])


class StoredStateTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        previous = sec.DB
        self.addCleanup(setattr, sec, "DB", previous)
        sec.DB = self.tmp / "test.sqlite"

    def _save_directory(self, *ciks):
        sec.save(
            "directory", "US", sec.DIRECTORY,
            json.dumps({
                "fields": ["cik", "name", "ticker", "exchange"],
                "data": [[cik, f"Corp {cik}", f"T{cik}", "Nasdaq"]
                         for cik in ciks],
            }).encode(),
        )

    def _save_submissions(self, cik, sic="7372"):
        sec.save(
            "submissions", cik10(cik),
            sec.issuer_sources(cik10(cik))["submissions"],
            json.dumps(submissions_doc(cik10(cik), sic=sic)).encode(),
        )

    def test_load_stored_state_and_sic_scan(self):
        self._save_directory(1, 2, 3)
        self._save_submissions(1)
        self._save_submissions(2, sic=None)
        # Tampered body: counted as stored, never as SIC-carrying,
        # and never fatal to the scan.
        with sqlite3.connect(sec.DB) as db:
            db.execute(
                "INSERT INTO snapshots(dataset,identity,source,"
                "fetched,sha256,body) VALUES('submissions',?,"
                "'https://data.sec.gov/','2026-01-01','x','not json')",
                (cik10(3),),
            )
        with sqlite3.connect(sec.DB) as db:
            # A non-string/number SIC is not a classification.
            db.execute(
                "INSERT INTO snapshots(dataset,identity,source,"
                "fetched,sha256,body) VALUES('submissions',?,"
                "'https://data.sec.gov/','2026-01-01','x',?)",
                (cik10(4), json.dumps({"cik": 4, "sic": True})),
            )
        directory, stored, with_sic = peers.load_stored_state()
        self.assertEqual(len(directory), 3)
        self.assertEqual(
            stored, {cik10(1), cik10(2), cik10(3), cik10(4)}
        )
        self.assertEqual(with_sic, {cik10(1)})

    def test_load_stored_state_missing_db_and_directory(self):
        with self.assertRaises(peers.PeersUniverseError) as caught:
            peers.load_stored_state()
        self.assertIn("collect --source sec --directory",
                      str(caught.exception))
        # Dry-run safety: reading never creates the database.
        self.assertFalse(sec.DB.exists())
        self._save_submissions(1)
        with self.assertRaises(peers.PeersUniverseError) as caught:
            peers.load_stored_state()
        self.assertIn("directory", str(caught.exception))

    def test_collect_then_rerun_against_real_save_path(self):
        self._save_directory(1, 2, 3)
        self._save_submissions(1)

        def fetch(cik):
            # The real sec.fetch_submissions stores through
            # sec.save; mirror that here without network.
            self._save_submissions(int(cik))
            return submissions_doc(cik), {}, []

        directory, stored, with_sic = peers.load_stored_state()
        summary = peers.collect_peers_universe(
            directory, stored, fetch_submissions_fn=fetch,
            sleep_fn=lambda s: None, stored_with_sic_ciks=with_sic,
        )
        self.assertEqual(summary["stored_count"], 2)
        self.assertEqual(summary["candidate_universe_count_before"], 1)
        self.assertEqual(summary["candidate_universe_count_after"], 3)
        # Resume from the database: nothing left to fetch.
        directory, stored, with_sic = peers.load_stored_state()
        again = peers.collect_peers_universe(
            directory, stored, fetch_submissions_fn=fetch,
            sleep_fn=lambda s: None, stored_with_sic_ciks=with_sic,
        )
        self.assertEqual(again["attempted_count"], 0)
        self.assertEqual(again["skipped_already_stored_count"], 3)

    def test_main_dry_run_json_without_user_agent(self):
        self._save_directory(1, 2, 3)
        self._save_submissions(1)
        out = io.StringIO()
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(sec, "load_env", return_value=[]), \
                redirect_stdout(out):
            code = peers.main(
                ["--dry-run", "--max-companies", "1"],
                fetch_submissions_fn=lambda cik: (_ for _ in ()).throw(
                    AssertionError("dry run fetched")),
            )
        self.assertEqual(code, 0)
        summary = json.loads(out.getvalue())
        self.assertTrue(summary["dry_run"])
        self.assertEqual(summary["planned_count"], 1)
        self.assertEqual(summary["planned_ciks_preview"], [cik10(2)])
        self.assertNotIn("planned_ciks", summary)
        self.assertEqual(summary["candidate_universe_count_before"], 1)
        self.assertIn("SIC", summary["candidate_universe_definition"])

    def test_main_missing_user_agent_name_only_no_fetch(self):
        self._save_directory(1)
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(sec, "load_env", return_value=[]), \
                redirect_stdout(out), redirect_stderr(err):
            code = peers.main(
                [], fetch_submissions_fn=lambda cik: (_ for _ in ()
                ).throw(AssertionError("fetched without agent")))
        self.assertEqual(code, 2)
        self.assertIn("DATA_USER_AGENT", err.getvalue())

    def test_main_partial_failure_exit_1_and_success_0(self):
        self._save_directory(1, 2)

        def flaky(cik):
            if cik == cik10(2):
                raise sec.SourceUnavailableError(
                    "source_unavailable_http_429")
            self._save_submissions(int(cik))
            return submissions_doc(cik), {}, []

        out = io.StringIO()
        with mock.patch.dict(os.environ,
                             {"DATA_USER_AGENT": AGENT}, clear=True), \
                mock.patch.object(sec, "load_env", return_value=[]), \
                redirect_stdout(out):
            code = peers.main([], fetch_submissions_fn=flaky,
                              sleep_fn=lambda s: None)
        self.assertEqual(code, 1)
        summary = json.loads(out.getvalue())
        self.assertEqual(summary["stored_count"], 1)
        self.assertEqual(
            summary["failures"],
            [{"code": "source_unavailable_http_429", "count": 1,
              "example": cik10(2)}],
        )
        # Resume run succeeds and exits 0.
        out = io.StringIO()
        with mock.patch.dict(os.environ,
                             {"DATA_USER_AGENT": AGENT}, clear=True), \
                mock.patch.object(sec, "load_env", return_value=[]), \
                redirect_stdout(out):
            code = peers.main(
                [], sleep_fn=lambda s: None,
                fetch_submissions_fn=lambda cik: (
                    submissions_doc(cik), {}, []),
            )
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out.getvalue())["stored_count"], 1)

    def test_main_rejects_bad_args(self):
        for argv in (["--limit", "0"], ["--offset", "-1"],
                     ["--delay-seconds", "0.01"], ["--bogus"]):
            with redirect_stderr(io.StringIO()), \
                    self.assertRaises(SystemExit) as caught:
                peers.main(argv)
            self.assertEqual(caught.exception.code, 2, argv)


class CliWiringTests(unittest.TestCase):
    def _main(self, argv, env):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(config, "load_dotenv",
                                  return_value=[]), \
                mock.patch.object(cli.subprocess, "run") as run, \
                redirect_stdout(out), redirect_stderr(err):
            run.return_value.returncode = 0
            code = cli.main(argv)
        return code, out.getvalue(), err.getvalue(), run

    def test_collect_peers_delegates_extra_args(self):
        code, _out, _err, run = self._main(
            ["collect", "--source", "peers", "--limit", "500",
             "--offset", "10"],
            {"DATA_USER_AGENT": AGENT},
        )
        self.assertEqual(code, 0)
        command = run.call_args[0][0]
        self.assertEqual(
            command[1:3],
            ["-m", "us_equity_data_api.collectors.peers_universe"],
        )
        self.assertEqual(
            command[3:], ["--limit", "500", "--offset", "10"]
        )

    def test_collect_peers_missing_agent_name_only_no_child(self):
        code, _out, err, run = self._main(
            ["collect", "--source", "peers"], {}
        )
        self.assertEqual(code, 2)
        self.assertIn("DATA_USER_AGENT", err)
        run.assert_not_called()

    def test_collect_peers_dry_run_and_help_need_no_agent(self):
        for extra in (["--dry-run"], ["--dry-run", "--limit", "5"]):
            code, _out, _err, run = self._main(
                ["collect", "--source", "peers", *extra], {}
            )
            self.assertEqual(code, 0, extra)
            self.assertEqual(run.call_args[0][0][3:], extra)
        # Child help via `--` (bare --help is the collect parser's,
        # as for every source) also needs no agent.
        code, _out, _err, run = self._main(
            ["collect", "--source", "peers", "--", "--help"], {}
        )
        self.assertEqual(code, 0)
        self.assertEqual(run.call_args[0][0][3:], ["--help"])


if __name__ == "__main__":
    unittest.main()
