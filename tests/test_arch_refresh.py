"""Parallel refresh cycle: provider groups overlap, jobs inside a
group stay sequential, failures are isolated, the status file stays
atomic, and parallel children can write one WAL database safely,
including schema creation/migration races on a fresh database."""

import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api import refresh

HERE = Path(__file__).resolve().parents[1]


def argv_runner(command, timeout, env):
    """Runner for tests: command is a full argv, run as given."""
    return subprocess.run(
        command, check=False, timeout=timeout, env=env
    ).returncode


def sleep_job(seconds):
    return [sys.executable, "-c", f"import time; time.sleep({seconds})"]


class RefreshArchTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.db_path = self.folder / "market.db"
        for scope in [
            patch.object(ingest, "DB", self.db_path),
            patch.dict(os.environ, {}, clear=False),
        ]:
            scope.start()
            self.addCleanup(scope.stop)
        os.environ.pop("DATA_LOCK_HELD", None)
        os.environ.pop("REFRESH_PARALLEL", None)

    # -- grouping ------------------------------------------------------

    def test_group_inference_covers_every_job_kind(self):
        jobs = refresh.build_jobs(
            {
                "SYMBOLS": "AAPL MSFT",
                "ISSUER_CIKS": "111 222",
                "MANAGER_CIKS": "333",
                "NEWS_SYMBOLS": "AAPL",
                "FINRA_SESSION": "2025-01-03",
                "APPLE_NOTICES": "yes",
                "ARCHIVE_BULK": "yes",
                "MASSIVE_AUTHORIZED": "yes",
            },
            today=date(2025, 1, 6),
        )
        self.assertEqual(
            [refresh.job_group(job) for job in jobs],
            [
                "sec-ingest",
                "feeds",
                "treasury",
                "insiders",
                "insiders",
                "exposure",
                "exposure",
                "holdings",
                "signals",
                "dolt",
                "finra-gaps",
                "issuer",
                "archive",
                "massive",
            ],
        )
        archive = refresh.build_jobs(
            {"ARCHIVE_SYMBOLS": "AAPL", "DOLT_DAILY": "no"},
            today=date(2025, 1, 6),
        )
        self.assertEqual(refresh.job_group(archive[-1]), "archive")
        self.assertEqual(refresh.job_group(["mystery.py", "x"]), "mystery")
        self.assertEqual(refresh.job_group([]), "other")

    def test_parallel_limit_validation(self):
        self.assertEqual(refresh.parallel_limit({}), 4)
        self.assertEqual(refresh.parallel_limit({"REFRESH_PARALLEL": "1"}), 1)
        self.assertEqual(
            refresh.parallel_limit({"REFRESH_PARALLEL": "16"}), 16
        )
        for raw in ("0", "17", "-1", "x", "4.0", "", " 4", "4 "):
            with self.assertRaises(ValueError, msg=raw):
                refresh.parallel_limit({"REFRESH_PARALLEL": raw})
        with self.assertRaises(ValueError):
            refresh.run_jobs([], parallel=0)
        with self.assertRaises(ValueError):
            refresh.run_jobs([], parallel=17)

    # -- parallel execution --------------------------------------------

    def test_groups_actually_overlap(self):
        jobs = [(f"group-{i}", sleep_job(0.6)) for i in range(4)]
        started = time.monotonic()
        results = refresh.run_jobs(
            jobs, timeout=30, env=dict(os.environ), parallel=4,
            runner=argv_runner,
        )
        elapsed = time.monotonic() - started
        # Sequential would take at least 2.4s of sleep alone.
        self.assertLess(elapsed, 1.6)
        self.assertEqual([r["returncode"] for r in results], [0, 0, 0, 0])
        self.assertEqual(
            [r["group"] for r in results],
            ["group-0", "group-1", "group-2", "group-3"],
        )
        for result in results:
            self.assertGreaterEqual(result["duration_seconds"], 0.55)
            self.assertEqual(result["command"][0], sys.executable)

    def test_parallel_bound_is_respected(self):
        jobs = [(f"group-{i}", sleep_job(0.5)) for i in range(4)]
        started = time.monotonic()
        results = refresh.run_jobs(
            jobs, timeout=30, env=dict(os.environ), parallel=2,
            runner=argv_runner,
        )
        elapsed = time.monotonic() - started
        # Two waves of 0.5s sleeps cannot finish faster than ~1.0s.
        self.assertGreaterEqual(elapsed, 0.9)
        self.assertLess(elapsed, 2.2)
        self.assertEqual([r["returncode"] for r in results], [0] * 4)

    def test_same_group_jobs_run_sequentially_in_order(self):
        log = self.folder / "order.log"
        code = (
            "import sys, time\n"
            "path, label = sys.argv[1], sys.argv[2]\n"
            "with open(path, 'a') as f:\n"
            "    f.write(f'start {label} {time.time()}\\n')\n"
            "time.sleep(0.3)\n"
            "with open(path, 'a') as f:\n"
            "    f.write(f'end {label} {time.time()}\\n')\n"
        )
        jobs = [
            ("same", [sys.executable, "-c", code, str(log), str(i)])
            for i in range(3)
        ]
        results = refresh.run_jobs(
            jobs, timeout=30, env=dict(os.environ), parallel=4,
            runner=argv_runner,
        )
        self.assertEqual([r["returncode"] for r in results], [0, 0, 0])
        events = [
            line.split() for line in log.read_text().splitlines()
        ]
        self.assertEqual(
            [(kind, label) for kind, label, _ in events],
            [
                ("start", "0"), ("end", "0"),
                ("start", "1"), ("end", "1"),
                ("start", "2"), ("end", "2"),
            ],
        )
        stamps = [float(stamp) for _, _, stamp in events]
        for end, next_start in zip(stamps[1::2], stamps[2::2]):
            self.assertLessEqual(end, next_start)

    def test_failure_and_timeout_do_not_stop_others(self):
        jobs = [
            ("bad", [sys.executable, "-c", "raise SystemExit(3)"]),
            ("good", [sys.executable, "-c", "pass"]),
            ("slow", sleep_job(5)),
            ("also-good", [sys.executable, "-c", "pass"]),
        ]
        started = time.monotonic()
        results = refresh.run_jobs(
            jobs, timeout=0.4, env=dict(os.environ), parallel=4,
            runner=argv_runner,
        )
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual(
            [r["returncode"] for r in results], [3, 0, "timeout", 0]
        )
        self.assertEqual(
            [r["group"] for r in results],
            ["bad", "good", "slow", "also-good"],
        )

    def test_runner_error_is_recorded_not_raised(self):
        def runner(command, timeout, env):
            if command == ["boom"]:
                raise OSError("cannot start")
            return 0

        results = refresh.run_jobs(
            [("a", ["ok"]), ("b", ["boom"]), ("c", ["ok-2"])],
            timeout=5, env={}, parallel=3, runner=runner,
        )
        self.assertEqual(
            [r["returncode"] for r in results], [0, "error", 0]
        )
        self.assertIn("OSError", results[1]["error"])
        self.assertNotIn("error", results[0])

    def test_empty_job_list(self):
        self.assertEqual(refresh.run_jobs([], parallel=4), [])

    # -- status file / main --------------------------------------------

    def test_status_file_contents_and_atomic_replace(self):
        results = refresh.run_jobs(
            [("a", ["one"]), ("b", ["two"])],
            timeout=5, env={}, parallel=2,
            runner=lambda command, timeout, env: 0,
        )
        refresh._write_status(results)
        status_path = self.folder / "refresh-status.json"
        status = json.loads(status_path.read_text())
        self.assertTrue(status["ok"])
        self.assertIn("finished_at", status)
        self.assertEqual(len(status["jobs"]), 2)
        for job in status["jobs"]:
            self.assertEqual(job["returncode"], 0)
            self.assertIn("command", job)
            self.assertIn("group", job)
            self.assertIn("duration_seconds", job)
        # No temp file is left behind, and a rewrite replaces cleanly.
        self.assertEqual(
            [p.name for p in self.folder.glob(".refresh-status-*")], []
        )
        refresh._write_status([], error="bad env")
        status = json.loads(status_path.read_text())
        self.assertFalse(status["ok"])
        self.assertEqual(status["error"], "bad env")
        self.assertEqual(status["jobs"], [])

    def test_main_runs_parallel_and_reports_failure(self):
        (self.folder / "ok.py").write_text("raise SystemExit(0)\n")
        (self.folder / "bad.py").write_text("raise SystemExit(2)\n")
        os.environ["REFRESH_PARALLEL"] = "2"
        cwd = os.getcwd()
        os.chdir(self.folder)
        self.addCleanup(os.chdir, cwd)
        with patch.object(
            refresh,
            "build_jobs",
            return_value=[["ok.py"], ["bad.py"], ["ok.py"]],
        ):
            with self.assertRaises(SystemExit):
                refresh.main()
        status = json.loads(
            (self.folder / "refresh-status.json").read_text()
        )
        self.assertFalse(status["ok"])
        self.assertEqual(
            [job["returncode"] for job in status["jobs"]], [0, 2, 0]
        )
        self.assertEqual(
            [job["command"] for job in status["jobs"]],
            [["ok.py"], ["bad.py"], ["ok.py"]],
        )
        for job in status["jobs"]:
            self.assertIn("group", job)
            self.assertGreaterEqual(job["duration_seconds"], 0)

    def test_main_rejects_invalid_parallel_before_running(self):
        os.environ["REFRESH_PARALLEL"] = "99"
        with patch.object(refresh, "build_jobs", return_value=[]):
            with self.assertRaises(SystemExit) as caught:
                refresh.main()
        self.assertIn("REFRESH_PARALLEL", str(caught.exception))
        status = json.loads(
            (self.folder / "refresh-status.json").read_text()
        )
        self.assertFalse(status["ok"])
        self.assertIn("REFRESH_PARALLEL", status["error"])

    # -- SQLite contention ----------------------------------------------

    def test_writer_connection_uses_wal_and_busy_timeout(self):
        with ingest.connect() as db:
            mode = db.execute("PRAGMA journal_mode").fetchone()[0]
            busy = db.execute("PRAGMA busy_timeout").fetchone()[0]
            sync = db.execute("PRAGMA synchronous").fetchone()[0]
            self.assertEqual(mode.lower(), "wal")
            self.assertEqual(busy, 30000)
            self.assertEqual(sync, 1)  # NORMAL
            for suffix in ("", "-wal", "-shm"):
                path = Path(str(self.db_path) + suffix)
                if path.exists():
                    self.assertEqual(
                        stat.S_IMODE(path.stat().st_mode), 0o600, suffix
                    )
        with ingest.connect(readonly=True) as db:
            busy = db.execute("PRAGMA busy_timeout").fetchone()[0]
            self.assertEqual(busy, 30000)

    def _spawn_writers(self, code, count=6):
        env = {
            **os.environ,
            "DATA_DB": str(self.db_path),
            "DATA_LOCK_HELD": "1",
        }
        procs = [
            subprocess.Popen(
                [sys.executable, "-c", code, str(i)],
                cwd=HERE,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for i in range(count)
        ]
        failures = []
        for proc in procs:
            _, stderr = proc.communicate(timeout=60)
            if proc.returncode != 0:
                failures.append((proc.returncode, stderr[-500:]))
        self.assertEqual(failures, [])

    def test_fresh_db_parallel_child_writers(self):
        # Mirror refresh children: all start at once on a database
        # that does not exist yet, create core + market schema, write.
        code = (
            "import sys\n"
            "from us_equity_data_api.collectors import sec as ingest, market\n"
            "db = ingest.connect()\n"
            "market.init(db)\n"
            "db.execute('BEGIN IMMEDIATE')\n"
            "db.execute(\n"
            "    'INSERT INTO snapshots(dataset, identity) VALUES (?, ?)',\n"
            "    ('test', sys.argv[1]),\n"
            ")\n"
            "db.commit()\n"
            "db.close()\n"
        )
        self._spawn_writers(code)
        with ingest.connect(readonly=True) as db:
            rows = db.execute(
                "SELECT identity FROM snapshots WHERE dataset='test'"
            ).fetchall()
            tables = {
                row[0]
                for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
        self.assertEqual(len(rows), 6)
        self.assertTrue(
            {"snapshots", "archive", "jobs", "batches", "observations",
             "versions", "verified_batches", "rejects"} <= tables
        )

    def test_legacy_db_parallel_migration_race(self):
        # Old-schema tables missing the migration columns; parallel
        # children race the ALTER TABLEs and must not crash.
        legacy = sqlite3.connect(self.db_path)
        legacy.execute(
            "CREATE TABLE batches(provider TEXT, kind TEXT,"
            " partition TEXT, observed TEXT, digest TEXT, source TEXT,"
            " raw BLOB, PRIMARY KEY(provider, kind, partition))"
        )
        legacy.execute(
            "CREATE TABLE verified_batches(provider TEXT, kind TEXT,"
            " partition TEXT, digest TEXT, normalized TEXT, n INTEGER,"
            " PRIMARY KEY(provider, kind, partition))"
        )
        legacy.commit()
        legacy.close()
        code = (
            "from us_equity_data_api.collectors import sec as ingest, market\n"
            "db = ingest.connect()\n"
            "market.init(db)\n"
            "db.close()\n"
        )
        self._spawn_writers(code)
        with ingest.connect(readonly=True) as db:
            batches = ingest.table_columns(db, "batches")
            verified = ingest.table_columns(db, "verified_batches")
        self.assertTrue({"normalizer", "source_revision"} <= batches)
        self.assertTrue({"complete", "rejected"} <= verified)


if __name__ == "__main__":
    unittest.main()
