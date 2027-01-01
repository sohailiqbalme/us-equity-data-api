"""Ops/docs/verify slice tests (0.5.0 audit fixes S-05, S-06, S-10..S-12)."""

import hashlib
import os
import sqlite3
import stat
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]


def read(name):
    return (ROOT / name).read_text()


class LicenseNoticeTest(unittest.TestCase):
    def test_license_mit(self):
        text = read("LICENSE")
        self.assertIn("MIT License", text)
        self.assertIn("Copyright (c) 2027 Sohail Iqbal", text)

    def test_notice_sources_and_terms(self):
        text = read("NOTICE")
        for phrase in (
            "us-equity-data-api",
            "grants no rights to any data",
            "SEC EDGAR",
            "US Treasury",
            "BLS",
            "Federal Reserve",
            "Nasdaq Trader",
            "FINRA",
            "post-no-preference/stocks",
            "securities-js/market-data",
            "CC BY 4.0",
            "https://github.com/securities-js/market-data",
            "Apple investor",
            "Massive",
            "NewsPulse",
            "your own SEC contact email",
            "your own DATA_API_KEY",
            "Do not redistribute collected provider data",
            "research candidates only",
            "No investment advice",
            "research and analysis",
        ):
            self.assertIn(phrase, text, phrase)

    def test_evidence_directory_absent(self):
        self.assertFalse((ROOT / "evidence").exists())

    def test_changelog_050(self):
        text = read("CHANGELOG.md")
        self.assertIn("## 0.5.0", text)
        for n in range(1, 13):
            self.assertIn(f"S-{n:02d}", text)
        self.assertIn("## 0.4.1", text)


class ImageAndComposeTest(unittest.TestCase):
    def test_dockerfile_explicit_copy_no_tests(self):
        text = read("Dockerfile")
        self.assertNotIn("COPY *.py", text)
        # scheduler.py + verify_sources.py ship deliberately (0.6.0
        # scheduler daemon and its integrity job); other verify scripts
        # and tests stay out of the image.
        for shipped in ("pyproject.toml", "COPY src ./src", "pip install --no-cache-dir --no-deps ."):
            self.assertIn(shipped, text)
        copy_lines = [l for l in text.splitlines() if l.startswith("COPY")]
        joined = " ".join(copy_lines)
        for banned in ("test_", "blackbox.py", "verify.py",
                       "verify_combined.py", "verify_market.py"):
            self.assertNotIn(banned, joined, banned)
        self.assertIn("--require-hashes", text)
        self.assertIn("HEALTHCHECK", text)
        self.assertIn("EXPOSE 8090", text)
        self.assertIn("USER service", text)
        self.assertIn("@sha256:", text)  # digest-pinned base image

    def test_dockerignore_allowlist(self):
        lines = [l.strip() for l in read(".dockerignore").splitlines() if l.strip() and not l.strip().startswith("#")]
        self.assertEqual(lines[0], "*")
        self.assertIn("!src/**", lines)
        self.assertIn("!requirements.lock", lines)
        self.assertNotIn("!*.py", lines)
        self.assertIn("!pyproject.toml", lines)
        self.assertIn("!README.md", lines)
        for banned in ("blackbox", "verify.py", "verify_combined",
                       "verify_market", "test_"):
            self.assertFalse(any(banned in l for l in lines), banned)

    def test_compose_hardening(self):
        text = read("compose.yaml")
        for phrase in (
            "read_only: true",
            "cap_drop: [ALL]",
            "no-new-privileges:true",
            "mem_limit:",
            "cpus:",
            "pids_limit:",
            "tmpfs:",
            '"127.0.0.1:8090:8090"',
            "${DATA_API_KEY:?",
            "${DATA_USER_AGENT:?",
            "healthcheck:",
            "store:/data",
        ):
            self.assertIn(phrase, text, phrase)

    def test_ci_hardening(self):
        if not (ROOT / ".github/workflows/test.yml").exists():
            self.skipTest(
                ".github/workflows/test.yml absent: the workflow file "
                "must be added manually by the repository owner "
                "(GitHub App cannot push workflow files, 403); "
                "content assertions run when the file is present"
            )
        text = read(".github/workflows/test.yml")
        self.assertIn("persist-credentials: false", text)
        self.assertIn("timeout-minutes: 20", text)
        self.assertIn("pip install --require-hashes -r requirements.lock", text)
        self.assertIn("python tests/blackbox.py", text)
        self.assertIn("docker build", text)
        self.assertIn("healthz", text)
        # Actions pinned to full commit SHAs, not floating tags.
        for line in text.splitlines():
            if "uses: actions/" in line:
                ref = line.split("@", 1)[1].split()[0]
                self.assertEqual(len(ref), 40, line)
                int(ref, 16)

    def test_gitignore_patterns(self):
        lines = {l.strip() for l in read(".gitignore").splitlines()}
        for pattern in (
            "*.db",
            "*.sqlite3",
            "*.key",
            "*.pem",
            ".env",
            "refresh-status.json",
            "coverage.csv",
            "diagnostics/",
        ):
            self.assertIn(pattern, lines, pattern)

    def test_requirements_pinned_and_hashed(self):
        self.assertIn("lxml==6.2.1", read("requirements.txt"))
        lock = read("requirements.lock")
        for line in lock.splitlines():
            if "==" in line and not line.startswith((" ", "#")):
                self.assertTrue(line.rstrip().endswith("\\"), line)
        self.assertIn("--hash=sha256:", lock)


class VerifyCommonTest(unittest.TestCase):
    def setUp(self):
        from us_equity_data_api.verification._common import safe_ref_url, validate_base_url

        self.validate = validate_base_url
        self.safe_ref = safe_ref_url

    def test_loopback_http_allowed(self):
        for url in (
            "http://127.0.0.1:8090",
            "http://localhost:8090/",
            "http://[::1]:8090",
            "https://data.example.com",
        ):
            self.validate(url)

    def test_remote_http_refused(self):
        for url in (
            "http://data.example.com",
            "http://192.168.1.10:8090",
            "http://10.0.0.5:8090",
            "ftp://127.0.0.1",
            "http://user:pass@127.0.0.1:8090",
            "",
        ):
            with self.assertRaises(ValueError, msg=url):
                self.validate(url)

    def test_base_url_from_env_refusal(self):
        from us_equity_data_api.verification._common import base_url_from_env

        with mock.patch.dict(os.environ, {"DATA_BASE_URL": "http://example.com"}):
            with self.assertRaises(ValueError):
                base_url_from_env()

    def test_safe_ref_same_origin(self):
        base = "http://127.0.0.1:8090"
        self.assertEqual(self.safe_ref("/v1/evidence/abc", base), "/v1/evidence/abc")
        self.assertEqual(
            self.safe_ref("http://127.0.0.1:8090/v1/evidence/abc?x=1", base),
            "/v1/evidence/abc?x=1",
        )
        for ref in (
            "http://evil.example/v1/evidence/abc",
            "https://127.0.0.1:8090/v1/evidence/abc",
            "//evil.example/v1/evidence/abc",
            "/etc/passwd",
            "/v1/../secret",
            "javascript:alert(1)",
            "",
        ):
            with self.assertRaises(ValueError, msg=ref):
                self.safe_ref(ref, base)

    def test_quote_segment(self):
        from us_equity_data_api.verification._common import quote_segment

        self.assertEqual(quote_segment("BRK/B"), "BRK%2FB")
        self.assertEqual(quote_segment("AAPL"), "AAPL")

    def test_api_key_min_length(self):
        from us_equity_data_api.verification._common import api_key_from_env

        with mock.patch.dict(os.environ, {"DATA_API_KEY": "short"}):
            with self.assertRaises(ValueError):
                api_key_from_env()
        with mock.patch.dict(os.environ, {"DATA_API_KEY": "x" * 32}):
            self.assertEqual(api_key_from_env(), "x" * 32)


class BackupTest(unittest.TestCase):
    def test_backup_readonly_source_and_checksum(self):
        from us_equity_data_api.storage import backup as backup_module

        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            source = tmp / "live.sqlite"
            with sqlite3.connect(source) as db:
                db.execute("CREATE TABLE t (v TEXT)")
                db.execute("INSERT INTO t VALUES ('row')")
            source.chmod(0o444)  # read-only: backup must not need write access
            before = hashlib.sha256(source.read_bytes()).hexdigest()
            destination = tmp / "backup.sqlite"
            digest = backup_module.backup(destination, source=source)
            self.assertEqual(digest, hashlib.sha256(destination.read_bytes()).hexdigest())
            self.assertEqual(hashlib.sha256(source.read_bytes()).hexdigest(), before)
            self.assertEqual(stat.S_IMODE(destination.stat().st_mode), 0o600)
            with sqlite3.connect(destination) as db:
                self.assertEqual(db.execute("SELECT v FROM t").fetchall(), [("row",)])
            with self.assertRaises(FileExistsError):
                backup_module.backup(destination, source=source)


class VerifySourcesCopyTest(unittest.TestCase):
    def test_copy_database_leaves_source_untouched(self):
        from us_equity_data_api.verification import sources_check as verify_sources

        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            source = tmp / "live.sqlite"
            with sqlite3.connect(source) as db:
                db.execute("CREATE TABLE t (v TEXT)")
                db.execute("INSERT INTO t VALUES ('row')")
            before = source.read_bytes()
            copy_path = tmp / "copy.sqlite"
            verify_sources.copy_database(source, copy_path)
            self.assertEqual(source.read_bytes(), before)
            self.assertEqual(stat.S_IMODE(copy_path.stat().st_mode), 0o600)
            with sqlite3.connect(copy_path) as db:
                self.assertEqual(db.execute("SELECT v FROM t").fetchall(), [("row",)])


if __name__ == "__main__":
    unittest.main()
