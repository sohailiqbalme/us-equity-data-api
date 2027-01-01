"""0.8.0 ops/version/licence/accuracy slice tests (instructions 1, 6, 8, 9).

Offline only: the live SEC accuracy path is asserted to refuse
without a real contact (no request attempted), and the rate-limit
posture is exercised in-process with a seeded bucket.
"""

import io
import json
import os
import re
import sqlite3
import stat
import tempfile
import time
import unittest
from collections import deque
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]


def read(name):
    return (ROOT / name).read_text(encoding="utf-8")


class VersionTruthTest(unittest.TestCase):
    def test_single_source_and_docs_agree(self):
        from us_equity_data_api import version

        self.assertEqual(version.__version__, "1.4.0")
        self.assertEqual(version.VERSION, version.__version__)
        readme_version = re.search(r"^- Version: (\d+\.\d+\.\d+)", read("README.md"), re.M)
        self.assertIsNotNone(readme_version)
        self.assertEqual(readme_version.group(1), version.__version__)
        changelog_version = re.search(r"^## (\d+\.\d+\.\d+) ", read("CHANGELOG.md"), re.M)
        self.assertIsNotNone(changelog_version)
        self.assertEqual(changelog_version.group(1), version.__version__)
        contract = re.search(r"^## Contract notes \((\d+\.\d+\.\d+)\)", read("README.md"), re.M)
        self.assertIsNotNone(contract)
        self.assertEqual(contract.group(1), version.__version__)

    def test_changelog_080_slice_entries_and_placeholders(self):
        text = read("CHANGELOG.md")
        section = text.split("## 0.7.0", 1)[0]
        for phrase in (
            "usage_scope` now defaults to `academic`",
            "version.py",
            "scheduler_health",
            "BLOCKED",
            "TODO (coordinator)",
        ):
            self.assertIn(phrase, section, phrase)

    def test_readme_workflow_manual_add_note(self):
        text = read("README.md")
        self.assertIn("must be added/updated manually by the repository owner", text)
        self.assertIn("403", text)


class CiWorkflowTest(unittest.TestCase):
    def test_workflow_runs_full_suite_and_blackbox_offline(self):
        if not (ROOT / ".github/workflows/test.yml").exists():
            self.skipTest(
                ".github/workflows/test.yml absent: the workflow file "
                "must be added manually by the repository owner "
                "(GitHub App cannot push workflow files, 403); "
                "content assertions run when the file is present"
            )
        text = read(".github/workflows/test.yml")
        self.assertIn("on: [push, pull_request]", text)
        self.assertIn("python-version: '3.12'", text)
        self.assertIn("pip install --require-hashes -r requirements.lock", text)
        self.assertIn("python -m unittest discover -s tests -v", text)
        self.assertIn("python tests/blackbox.py", text)
        self.assertIn("no network in unit tests", text)
        self.assertIn("persist-credentials: false", text)
        self.assertIn("contents: read", text)
        self.assertIn("added/updated manually", text)
        for line in text.splitlines():
            if "uses: actions/" in line:
                ref = line.split("@", 1)[1].split()[0]
                self.assertEqual(len(ref), 40, line)
                int(ref, 16)


class LicenceTest(unittest.TestCase):
    def test_default_academic_and_env_selection(self):
        from us_equity_data_api.api import provenance

        self.assertEqual(provenance.USAGE_SCOPE_DEFAULT, "academic")
        self.assertEqual(
            provenance.USAGE_SCOPES_ALLOWED, ["academic", "research", "internal"]
        )
        self.assertEqual(provenance.usage_scope({}), "academic")
        self.assertEqual(provenance.usage_scope({"DATA_USAGE_SCOPE": ""}), "academic")
        self.assertEqual(
            provenance.usage_scope({"DATA_USAGE_SCOPE": "research"}), "research"
        )
        self.assertEqual(
            provenance.usage_scope({"DATA_USAGE_SCOPE": " Internal "}), "internal"
        )
        # Unknown values fail closed to academic, never widen scope.
        for bad in ("commercial", "live", "academic,research", "yes"):
            self.assertEqual(
                provenance.usage_scope({"DATA_USAGE_SCOPE": bad}), "academic", bad
            )

    def test_licence_fields(self):
        from us_equity_data_api.api import provenance

        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("DATA_USAGE_SCOPE", None)
            os.environ.pop("MASSIVE_DISPLAY_AUTHORIZED", None)
            fields = provenance.licence_fields("https://www.sec.gov/x")
            self.assertEqual(fields["usage_scope"], "academic")
            self.assertEqual(
                fields["usage_scopes_allowed"], ["academic", "research", "internal"]
            )
            self.assertEqual(fields["display_rights"], "not_granted_by_this_api")
            self.assertIs(fields["valuation_eligible"], False)
            self.assertIs(fields["live_use_allowed"], False)
            self.assertIn("does not override source terms", fields["usage_boundary"])
            massive = provenance.licence_fields(provider="massive")
            self.assertEqual(massive["display_rights"], "permission_required")
            self.assertIs(massive["valuation_eligible"], False)
            self.assertIs(massive["live_use_allowed"], False)
        with mock.patch.dict(
            os.environ,
            {"DATA_USAGE_SCOPE": "research", "MASSIVE_DISPLAY_AUTHORIZED": "yes"},
        ):
            fields = provenance.licence_fields(provider="massive")
            self.assertEqual(fields["usage_scope"], "research")
            self.assertEqual(fields["display_rights"], "operator_authorized")
            self.assertIs(fields["live_use_allowed"], False)

    def test_notice_permission_basis(self):
        text = read("NOTICE")
        for phrase in (
            "Permission basis per source",
            "does NOT override any source's own terms",
            "research candidates only",
            "CC BY 4.0",
            "Massive",
            "operator_authorized",
            "permission_required",
            "academic (default",
            "valuation_eligible",
            "live_use_allowed remain false",
        ):
            self.assertIn(phrase, text, phrase)


class AccuracyBlockedTest(unittest.TestCase):
    def test_refusal_without_contact_and_no_request(self):
        from us_equity_data_api import accuracy

        for env in (
            {},
            {"DATA_USER_AGENT": ""},
            {"DATA_USER_AGENT": "Project test@example.com"},
            {"DATA_USER_AGENT": "Project someone@localhost"},
            {"DATA_USER_AGENT": "No email here"},
        ):
            with self.assertRaises(accuracy.BlockedError, msg=str(env)):
                accuracy.validate_user_agent(env.get("DATA_USER_AGENT", ""))

        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            json_out, md_out = tmp / "r.json", tmp / "r.md"
            out, err = io.StringIO(), io.StringIO()
            with mock.patch.object(accuracy.urllib.request, "urlopen") as urlopen:
                with redirect_stdout(out), redirect_stderr(err):
                    code = accuracy.main(
                        [
                            "--kind", "directory", "--live-sec",
                            "--db", str(tmp / "missing.sqlite"),
                            "--json-out", str(json_out),
                            "--md-out", str(md_out),
                        ],
                        env={},
                    )
            self.assertEqual(code, 3)
            urlopen.assert_not_called()
            self.assertIn("DATA_USER_AGENT", err.getvalue())
            report = json.loads(json_out.read_text())
            self.assertEqual(report["verdict"], "BLOCKED")
            self.assertIn("DATA_USER_AGENT", report["blocker"])
            # No fabricated numbers: a blocked run compared nothing.
            for field in ("sample_size", "fields_compared", "mismatch_count"):
                self.assertIsNone(report[field], field)
            self.assertEqual(report["mismatches"], [])
            md = md_out.read_text()
            self.assertIn("BLOCKED", md)
            self.assertIn("not run (null, not zero)", md)

    def test_report_and_reference_templates_have_no_results(self):
        from us_equity_data_api import accuracy

        template = accuracy.report_template_markdown()
        self.assertIn("<filled", template)
        self.assertIn("BLOCKED", template)
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(accuracy.main(["--report-template"], env={}), 0)
        self.assertEqual(out.getvalue(), template)
        self.assertTrue(accuracy.template_text("prices", "csv").startswith("symbol,date,"))

    def test_readme_accuracy_scope_recorded(self):
        text = read("README.md")
        self.assertIn("Accuracy status (1.4.0): **no live result published", text)
        self.assertIn("out of scope for this academic release", text)
        self.assertIn("no sample size or error statistic is claimed", text)


class SchedulerHealthTest(unittest.TestCase):
    def setUp(self):
        from us_equity_data_api import scheduler

        self.scheduler = scheduler
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.state_path = self.dir / "scheduler-status.json"
        self.now = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)

    def _seed(self):
        s = self.scheduler
        states = {
            "news": s.JobState(
                last_run=self.now - timedelta(seconds=70),
                last_finished=self.now - timedelta(seconds=60),
                next_run=self.now + timedelta(seconds=240),
                last_status="ok",
            ),
            "filings": s.JobState(
                last_run=self.now - timedelta(seconds=70),
                last_finished=self.now - timedelta(seconds=60),
                next_run=self.now + timedelta(seconds=60),
                last_status="failed",
                consecutive_failures=2,
                last_error="boom Bearer abc123secret person@real-domain.org DATA_API_KEY=xyz789",
            ),
            "feeds": s.JobState(
                last_run=self.now - timedelta(seconds=50010),
                last_finished=self.now - timedelta(seconds=50000),
                next_run=self.now - timedelta(seconds=100),
                last_status="ok",
            ),
        }
        s.StateStore(self.state_path).save(states)

    def test_health_snapshot(self):
        self._seed()
        health = self.scheduler.scheduler_health(
            env={}, state_path=self.state_path, now=self.now
        )
        json.dumps(health)  # JSON-ready for the API route
        self.assertFalse(health["healthy"])
        self.assertTrue(health["state_file_exists"])
        by_name = {c["name"]: c for c in health["collectors"]}
        self.assertEqual(set(by_name), set(self.scheduler.JOB_NAMES))
        self.assertTrue(by_name["news"]["success"])
        self.assertFalse(by_name["news"]["stale"])
        self.assertEqual(by_name["news"]["age_seconds"], 60)
        self.assertFalse(by_name["filings"]["success"])
        self.assertEqual(by_name["filings"]["consecutive_failures"], 2)
        self.assertNotIn("abc123secret", by_name["filings"]["last_error"])
        self.assertNotIn("person@real-domain.org", by_name["filings"]["last_error"])
        self.assertNotIn("xyz789", by_name["filings"]["last_error"])
        self.assertTrue(by_name["feeds"]["stale"])
        self.assertTrue(by_name["feeds"]["overdue"])
        self.assertIn("feeds", health["stale_sources"])
        self.assertEqual(health["failed_sources"], ["filings"])
        # Enabled never-run collectors are stale + listed; disabled are not.
        for name in ("directory", "prices", "integrity"):
            self.assertIn(name, health["never_run"], name)
            self.assertIn(name, health["stale_sources"], name)
            self.assertIsNone(by_name[name]["success"])
            self.assertIsNotNone(by_name[name]["next_run"])
        for name in ("corporate_actions", "historical"):
            self.assertFalse(by_name[name]["enabled"], name)
            self.assertFalse(by_name[name]["stale"], name)
            self.assertNotIn(name, health["stale_sources"])

    def test_health_missing_state_file(self):
        health = self.scheduler.scheduler_health(
            env={}, state_path=self.dir / "absent.json", now=self.now
        )
        self.assertFalse(health["state_file_exists"])
        self.assertFalse(health["healthy"])
        self.assertIn("news", health["never_run"])

    def test_scheduler_health_and_log_event_methods(self):
        lines = []
        sched = self.scheduler.Scheduler(
            env={}, state_path=self.state_path,
            now_fn=lambda: self.now, log=lines.append,
        )
        health = sched.health()
        self.assertEqual(health["generated_at"], self.now.isoformat())
        line = sched.log_event("job_finished", job="news", status="ok",
                               api_key="should-not-appear")
        self.assertEqual(lines, [line])
        payload = json.loads(line)
        self.assertEqual(payload["event"], "job_finished")
        self.assertEqual(payload["api_key"], "[redacted]")
        self.assertNotIn("should-not-appear", line)


class StructuredLogTest(unittest.TestCase):
    def test_redaction(self):
        from us_equity_data_api import scheduler

        line = scheduler.structured_log_line(
            "collector_failed", level="error", now=datetime(2027, 1, 1, tzinfo=UTC),
            job="prices", contact_email="person@real-domain.org",
            authorization="Bearer abc123secret",
            detail="DATA_API_KEY=xyz789 for person@real-domain.org",
            nested={"token": "abc123secret", "count": 3},
        )
        for secret in ("abc123secret", "xyz789", "person@real-domain.org"):
            self.assertNotIn(secret, line)
        payload = json.loads(line)
        self.assertEqual(payload["level"], "error")
        self.assertEqual(payload["nested"]["count"], 3)
        self.assertEqual(payload["contact_email"], "[redacted]")

    def test_level_fallback_and_truncation(self):
        from us_equity_data_api import scheduler

        payload = json.loads(
            scheduler.structured_log_line("x", level="shouty", detail="a" * 900)
        )
        self.assertEqual(payload["level"], "info")
        self.assertLessEqual(len(payload["detail"]), 500)


class BackupRestoreTest(unittest.TestCase):
    def setUp(self):
        from us_equity_data_api.storage import backup

        self.backup = backup
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.source = self.dir / "live.sqlite"
        with sqlite3.connect(self.source) as db:
            db.execute("CREATE TABLE t (v TEXT)")
            db.executemany("INSERT INTO t VALUES (?)", [("a",), ("b",)])

    def rows(self, path):
        with sqlite3.connect(path) as db:
            return db.execute("SELECT v FROM t ORDER BY v").fetchall()

    def test_round_trip(self):
        backup_path = self.dir / "backup.sqlite"
        with redirect_stdout(io.StringIO()):
            digest = self.backup.backup(backup_path, source=self.source)
        self.assertEqual(self.backup.verify_backup(backup_path, digest), digest)
        restored = self.dir / "restored.sqlite"
        with redirect_stdout(io.StringIO()):
            self.backup.restore(backup_path, restored, expected_sha256=digest)
        self.assertEqual(self.rows(restored), [("a",), ("b",)])
        self.assertEqual(stat.S_IMODE(restored.stat().st_mode), 0o600)
        # Existing destination refused without overwrite...
        with self.assertRaises(FileExistsError):
            self.backup.restore(backup_path, restored)
        # ...and replaced with it, after verification.
        with sqlite3.connect(restored) as db:
            db.execute("DELETE FROM t")
        with redirect_stdout(io.StringIO()):
            self.backup.restore(backup_path, restored, overwrite=True)
        self.assertEqual(self.rows(restored), [("a",), ("b",)])

    def test_restore_refusals_leave_destination_untouched(self):
        backup_path = self.dir / "backup.sqlite"
        with redirect_stdout(io.StringIO()):
            self.backup.backup(backup_path, source=self.source)
        dest = self.dir / "dest.sqlite"
        with self.assertRaises(RuntimeError):  # wrong digest
            self.backup.restore(backup_path, dest, expected_sha256="0" * 64)
        self.assertFalse(dest.exists())
        with self.assertRaises(RuntimeError):  # onto itself
            self.backup.restore(backup_path, backup_path, overwrite=True)
        corrupt = self.dir / "corrupt.sqlite"
        corrupt.write_bytes(b"not a database at all" * 10)
        with self.assertRaises((RuntimeError, sqlite3.Error)):
            self.backup.restore(corrupt, dest)
        self.assertFalse(dest.exists())
        with self.assertRaises(FileNotFoundError):
            self.backup.restore(self.dir / "absent.sqlite", dest)

    def test_cli_restore(self):
        backup_path = self.dir / "backup.sqlite"
        with redirect_stdout(io.StringIO()):
            digest = self.backup.backup(backup_path, source=self.source)
        dest = self.dir / "cli-restored.sqlite"
        with redirect_stdout(io.StringIO()):
            code = self.backup.main(
                ["--restore", "--sha256", digest, str(backup_path), str(dest)]
            )
        self.assertEqual(code, 0)
        self.assertEqual(self.rows(dest), [("a",), ("b",)])
        with redirect_stderr(io.StringIO()):
            self.assertEqual(
                self.backup.main(["--restore", str(backup_path), str(dest)]), 1
            )


class ServePostureTest(unittest.TestCase):
    def test_loopback_default_and_remote_http_refused(self):
        from us_equity_data_api import serve

        posture = serve.serve_posture(serve.validate_config(env={}))
        self.assertEqual(posture["host"], "127.0.0.1")
        self.assertTrue(posture["loopback"])
        self.assertFalse(posture["tls"])
        self.assertFalse(posture["remote_plain_http_allowed"])
        for host in ("0.0.0.0", "192.168.1.10", "example.com"):
            with self.assertRaises(serve.ServeConfigError, msg=host):
                serve.validate_config(host=host, env={})
        acked = serve.serve_posture(
            serve.validate_config(
                host="0.0.0.0",
                reverse_proxy_ack=serve.REVERSE_PROXY_ACK_VALUE,
                env={},
            )
        )
        self.assertTrue(acked["reverse_proxy_ack"])
        self.assertFalse(acked["remote_plain_http_allowed"])


class RateLimitAuthPostureTest(unittest.TestCase):
    """600/min + Retry-After, bearer >= 32, fail-closed auth (api.py)."""

    KEY = "test-only-key-0123456789abcdefxyz"  # 33 chars, test fixture

    def setUp(self):
        import us_equity_data_api.api.routes as api
        from us_equity_data_api.collectors import sec as ingest
        from fastapi.testclient import TestClient

        self.api = api
        self.ingest = ingest
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        previous_db = ingest.DB
        self.addCleanup(setattr, ingest, "DB", previous_db)
        ingest.DB = Path(self.tmp.name) / "missing.sqlite"
        env = mock.patch.dict(os.environ, {"DATA_API_KEY": self.KEY})
        env.start()
        self.addCleanup(env.stop)
        for name in ("RATE_LIMIT_PER_MINUTE", "FAILED_AUTH_LIMIT_PER_MINUTE"):
            os.environ.pop(name, None)
        api._reset_limits()
        self.addCleanup(api._reset_limits)
        self.client = TestClient(
            api.app, headers={"Authorization": "Bearer " + self.KEY}
        )
        self.anon = TestClient(api.app)

    def test_default_limit_is_600_per_minute_with_retry_after(self):
        # Seed the caller's bucket just under / at the default limit
        # instead of firing 600 requests: 599 prior hits still pass
        # the limiter, the 601st request in the minute is refused.
        now = time.monotonic()
        self.api._general_hits["testclient"] = deque([now] * 599)
        response = self.client.get("/v1/catalog")
        self.assertNotEqual(response.status_code, 429)
        self.api._general_hits["testclient"] = deque([now] * 600)
        response = self.client.get("/v1/catalog")
        self.assertEqual(response.status_code, 429)
        self.assertEqual(response.json()["detail"], "RATE_LIMITED")
        self.assertGreaterEqual(int(response.headers["retry-after"]), 1)

    def test_bearer_key_minimum_32_and_fail_closed(self):
        self.assertEqual(self.anon.get("/v1/catalog").status_code, 401)
        with mock.patch.dict(os.environ, {"DATA_API_KEY": "x" * 31}):
            self.api._reset_limits()
            response = self.client.get("/v1/catalog")
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json()["detail"], "DATA_API_KEY_TOO_SHORT")
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("DATA_API_KEY", None)
            self.api._reset_limits()
            response = self.client.get("/v1/catalog")
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json()["detail"], "DATA_API_KEY_REQUIRED")


if __name__ == "__main__":
    unittest.main()
