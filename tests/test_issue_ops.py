"""Issue-program slice B tests: accuracy.py cross-check + serve.py TLS policy.

Offline only: the live SEC path is tested with an injected opener /
mocked urlopen, and the blocked path asserts no request is attempted.
TLS tests generate a throwaway self-signed cert with openssl when it
is available and skip (saying so) when it is not.
"""

import io
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from us_equity_data_api import accuracy
from us_equity_data_api import serve

OPENSSL = shutil.which("openssl")


def seed_db(path):
    """Stored sample: 3 price rows (2 symbols), 1 dividend, directory."""
    db = sqlite3.connect(path)
    db.execute(
        "CREATE TABLE observations(provider TEXT,kind TEXT,partition TEXT,"
        "symbol TEXT,day TEXT,payload TEXT,"
        "PRIMARY KEY(provider,kind,partition,symbol,day,payload))"
    )
    db.execute(
        "CREATE TABLE snapshots(dataset TEXT,identity TEXT,source TEXT,"
        "fetched TEXT,sha256 TEXT,body TEXT,normalizer TEXT,"
        "retrieved_at TEXT,source_revision TEXT,"
        "PRIMARY KEY(dataset,identity))"
    )
    prices = [
        ("archive", "AAPL", "2026-01-05",
         {"symbol": "AAPL", "date": "2026-01-05", "open": "100.00",
          "high": "101.50", "low": "99.50", "close": "101.00",
          "volume": "1000000", "basis": "unspecified"}),
        ("archive", "AAPL", "2026-01-06",
         {"symbol": "AAPL", "date": "2026-01-06", "open": "101.00",
          "high": "102.00", "low": "100.50", "close": "101.50",
          "volume": "900000", "basis": "unspecified"}),
        ("archive", "MSFT", "2026-01-05",
         {"symbol": "MSFT", "date": "2026-01-05", "open": "200.00",
          "high": "202.00", "low": "198.00", "close": "201.00",
          "volume": "500000", "basis": "unspecified"}),
    ]
    for provider, symbol, day, payload in prices:
        db.execute(
            "INSERT INTO observations VALUES(?,?,?,?,?,?)",
            (provider, "prices", f"{symbol}-2026", symbol, day, json.dumps(payload)),
        )
    db.execute(
        "INSERT INTO observations VALUES(?,?,?,?,?,?)",
        ("archive", "actions", "AAPL", "AAPL", "2026-02-01",
         json.dumps({"symbol": "AAPL", "date": "2026-02-01",
                     "type": "dividend", "amount": "0.25"})),
    )
    directory = [
        {"cik": 320193, "name": "Apple Inc.", "ticker": "AAPL", "exchange": "Nasdaq"},
        {"cik": 789019, "name": "MICROSOFT CORP", "ticker": "MSFT", "exchange": "Nasdaq"},
    ]
    db.execute(
        "INSERT INTO snapshots VALUES('directory','US','https://www.sec.gov/x',"
        "'2026-01-01T00:00:00+00:00','deadbeef',?,NULL,NULL,NULL)",
        (json.dumps(directory),),
    )
    db.commit()
    db.close()


class AccuracyTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.db = self.dir / "market.sqlite"
        seed_db(self.db)

    def write_ref(self, name, text):
        path = self.dir / name
        path.write_text(text)
        return path

    def run_cli(self, argv, env=None):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = accuracy.main(argv, env={} if env is None else env)
        return code, out.getvalue(), err.getvalue()

    def test_exact_csv_passes_with_json_and_md_reports(self):
        ref = self.write_ref(
            "ref.csv",
            "symbol,date,open,high,low,close,volume,provider\n"
            "AAPL,2026-01-05,100.00,101.50,99.50,101.00,1000000,archive\n"
            "MSFT,2026-01-05,200.00,202.00,198.00,201.00,500000,archive\n",
        )
        json_out, md_out = self.dir / "r.json", self.dir / "r.md"
        code, out, _ = self.run_cli(
            ["--db", str(self.db), "--reference", str(ref),
             "--json-out", str(json_out), "--md-out", str(md_out)]
        )
        self.assertEqual(code, 0, out)
        report = json.loads(json_out.read_text())
        self.assertEqual(report["verdict"], "PASS")
        self.assertEqual(report["sample_size"], 2)
        self.assertEqual(report["mismatch_count"], 0)
        self.assertEqual(report["fields"]["close"]["compared"], 2)
        self.assertEqual(report["fields"]["close"]["max_abs_error"], "0.00")
        self.assertEqual(report["fields"]["close"]["mean_abs_error"], "0.00")
        md = md_out.read_text()
        self.assertIn("Verdict: **PASS**", md)
        self.assertIn("Sample size (reference rows): 2", md)

    def test_planted_errors_detected_per_field(self):
        # close planted +1.00 off on AAPL 01-05, volume planted off on
        # MSFT, one reference row absent from stored data entirely.
        ref = self.write_ref(
            "ref.csv",
            "symbol,date,close,volume\n"
            "AAPL,2026-01-05,102.00,1000000\n"
            "AAPL,2026-01-06,101.50,900000\n"
            "MSFT,2026-01-05,201.00,400000\n"
            "TSLA,2026-01-05,250.00,700000\n",
        )
        json_out = self.dir / "r.json"
        code, _, _ = self.run_cli(
            ["--db", str(self.db), "--reference", str(ref),
             "--json-out", str(json_out)]
        )
        self.assertEqual(code, 1)
        report = json.loads(json_out.read_text())
        self.assertEqual(report["verdict"], "FAIL")
        self.assertEqual(report["sample_size"], 4)
        self.assertEqual(report["missing_in_stored"], 1)
        self.assertEqual(report["mismatch_count"], 3)
        close = report["fields"]["close"]
        self.assertEqual((close["compared"], close["mismatches"]), (3, 1))
        self.assertEqual(close["max_abs_error"], "1.00")
        # mean over the 3 compared closes: (1.00 + 0 + 0) / 3
        self.assertTrue(close["mean_abs_error"].startswith("0.333"))
        volume = report["fields"]["volume"]
        self.assertEqual(volume["max_abs_error"], "100000")
        reasons = {(m["field"], m["reason"]) for m in report["mismatches"]}
        self.assertIn(("close", "outside_tolerance"), reasons)
        self.assertIn(("volume", "outside_tolerance"), reasons)
        self.assertIn((None, "missing_in_stored"), reasons)

    def test_tolerance_config_abs_and_rel(self):
        ref = self.write_ref(
            "ref.json",
            json.dumps({"rows": [
                {"symbol": "AAPL", "date": "2026-01-05",
                 "close": "101.004", "volume": "1000500"},
            ]}),
        )
        # Exact comparison fails on both fields...
        code, _, _ = self.run_cli(["--db", str(self.db), "--reference", str(ref)])
        self.assertEqual(code, 1)
        # ...abs tolerance for close and rel tolerance for volume pass.
        code, out, _ = self.run_cli(
            ["--db", str(self.db), "--reference", str(ref),
             "--tolerance", "close=0.005", "--tolerance", "volume=0:0.001"]
        )
        self.assertEqual(code, 0, out)
        # Global defaults work too.
        code, _, _ = self.run_cli(
            ["--db", str(self.db), "--reference", str(ref),
             "--abs-tol", "0.01", "--rel-tol", "0.001"]
        )
        self.assertEqual(code, 0)

    def test_directory_kind_string_and_cik_mismatch(self):
        ref = self.write_ref(
            "dir.csv",
            "ticker,cik,name,exchange\n"
            "AAPL,320193,Apple Inc.,Nasdaq\n"
            "MSFT,789019,Microsoft Corporation,Nasdaq\n",  # planted name diff
        )
        json_out = self.dir / "r.json"
        code, _, _ = self.run_cli(
            ["--db", str(self.db), "--kind", "directory",
             "--reference", str(ref), "--json-out", str(json_out)]
        )
        self.assertEqual(code, 1)
        report = json.loads(json_out.read_text())
        self.assertEqual(report["fields"]["cik"]["mismatches"], 0)
        self.assertEqual(report["fields"]["name"]["mismatches"], 1)
        self.assertEqual(report["mismatches"][0]["reason"], "string_mismatch")

    def test_actions_kind(self):
        ref = self.write_ref(
            "act.csv",
            "symbol,date,type,amount\nAAPL,2026-02-01,dividend,0.26\n",
        )
        code, _, _ = self.run_cli(
            ["--db", str(self.db), "--kind", "actions", "--reference", str(ref)]
        )
        self.assertEqual(code, 1)  # stored 0.25 vs reference 0.26

    def test_check_extra_flags_unreferenced_stored_rows(self):
        ref = self.write_ref(
            "ref.csv", "symbol,date,close\nAAPL,2026-01-05,101.00\n"
        )
        code, _, _ = self.run_cli(["--db", str(self.db), "--reference", str(ref)])
        self.assertEqual(code, 0)
        json_out = self.dir / "r.json"
        code, _, _ = self.run_cli(
            ["--db", str(self.db), "--reference", str(ref), "--check-extra",
             "--json-out", str(json_out)]
        )
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(json_out.read_text())["extra_in_stored"], 2)

    def test_input_errors_exit_2_and_db_never_created(self):
        missing_db = self.dir / "nope.sqlite"
        ref = self.write_ref("ref.csv", "symbol,date,close\nAAPL,2026-01-05,101\n")
        code, _, err = self.run_cli(
            ["--db", str(missing_db), "--reference", str(ref)]
        )
        self.assertEqual(code, 2)
        self.assertFalse(missing_db.exists())  # read-only: never creates

        dup = self.write_ref(
            "dup.csv",
            "symbol,date,close\nAAPL,2026-01-05,101\nAAPL,2026-01-05,101\n",
        )
        code, _, err = self.run_cli(["--db", str(self.db), "--reference", str(dup)])
        self.assertEqual(code, 2)
        self.assertIn("duplicate", err)

        code, _, _ = self.run_cli(["--db", str(self.db)])  # neither mode
        self.assertEqual(code, 2)

    def test_db_is_read_only(self):
        before = self.db.read_bytes()
        ref = self.write_ref("ref.csv", "symbol,date,close\nAAPL,2026-01-05,101.00\n")
        code, _, _ = self.run_cli(["--db", str(self.db), "--reference", str(ref)])
        self.assertEqual(code, 0)
        self.assertEqual(self.db.read_bytes(), before)
        self.assertFalse(Path(str(self.db) + "-wal").exists())

    def test_templates(self):
        code, out, _ = self.run_cli(["--template", "csv"])
        self.assertEqual(code, 0)
        self.assertEqual(
            out.strip(),
            "symbol,date,open,high,low,close,volume,basis,provider",
        )
        target = self.dir / "template.json"
        code, _, _ = self.run_cli(
            ["--kind", "directory", "--write-template", str(target)]
        )
        self.assertEqual(code, 0)
        doc = json.loads(target.read_text())
        self.assertEqual(doc["schema"]["key_fields"], ["ticker"])
        self.assertEqual(doc["rows"], [])

    def test_live_sec_blocked_without_real_contact(self):
        for env in (
            {},
            {"DATA_USER_AGENT": ""},
            {"DATA_USER_AGENT": "My Project"},
            {"DATA_USER_AGENT": "Test test@example.com"},
            {"DATA_USER_AGENT": "Test someone@localhost"},
        ):
            with mock.patch.object(urllib.request, "urlopen") as urlopen:
                code, _, err = self.run_cli(
                    ["--db", str(self.db), "--kind", "directory", "--live-sec"],
                    env=env,
                )
            self.assertEqual(code, 3, env)
            self.assertIn("BLOCKED", err)
            self.assertIn("DATA_USER_AGENT", err)
            self.assertIn("real contact email", err)
            urlopen.assert_not_called()  # refused before any request

    def test_live_sec_wrong_kind_blocked(self):
        code, _, err = self.run_cli(
            ["--db", str(self.db), "--kind", "prices", "--live-sec"],
            env={"DATA_USER_AGENT": "Project person@real-domain.example.org"},
        )
        self.assertEqual(code, 3)
        self.assertIn("directory", err)

    def test_live_sec_with_contact_and_mocked_fetch(self):
        payload = json.dumps({
            "fields": ["cik", "name", "ticker", "exchange"],
            "data": [
                [320193, "Apple Inc.", "AAPL", "Nasdaq"],
                [789019, "MICROSOFT CORP", "MSFT", "Nasdaq"],
            ],
        }).encode()

        class FakeResponse:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def read(self, _n=-1):
                return payload

        seen = {}

        def fake_urlopen(request, timeout=None):
            seen["url"] = request.full_url
            seen["ua"] = request.get_header("User-agent")
            return FakeResponse()

        with mock.patch.object(urllib.request, "urlopen", fake_urlopen):
            code, out, _ = self.run_cli(
                ["--db", str(self.db), "--kind", "directory", "--live-sec"],
                env={"DATA_USER_AGENT": "Accuracy Check person@real-domain.org"},
            )
        self.assertEqual(code, 0, out)
        self.assertEqual(seen["url"], accuracy.SEC_DIRECTORY_URL)
        self.assertIn("person@real-domain.org", seen["ua"])
        self.assertIn("Verdict: **PASS**", out)


def make_self_signed(directory):
    cert = Path(directory) / "cert.pem"
    key = Path(directory) / "key.pem"
    subprocess.run(
        [OPENSSL, "req", "-x509", "-newkey", "rsa:2048", "-nodes",
         "-keyout", str(key), "-out", str(cert), "-days", "1",
         "-subj", "/CN=localhost"],
        check=True, capture_output=True,
    )
    os.chmod(key, 0o600)
    return cert, key


class ServeConfigTest(unittest.TestCase):
    def test_default_is_loopback_plain_http(self):
        config = serve.validate_config(env={})
        self.assertEqual((config.host, config.port), ("127.0.0.1", 8090))
        self.assertFalse(config.tls)
        self.assertEqual(
            serve.uvicorn_kwargs(config),
            {"host": "127.0.0.1", "port": 8090, "log_level": "info"},
        )

    def test_loopback_variants_allowed(self):
        for host in ("127.0.0.1", "127.0.0.2", "::1", "localhost", "app.localhost"):
            config = serve.validate_config(host=host, env={})
            self.assertTrue(config.loopback, host)

    def test_non_loopback_plain_http_refused(self):
        for host in ("0.0.0.0", "::", "192.168.1.10", "example.internal"):
            with self.assertRaises(serve.ServeConfigError, msg=host) as ctx:
                serve.validate_config(host=host, env={})
            self.assertIn("DATA_TLS_CERT", str(ctx.exception))
            self.assertIn("DATA_REVERSE_PROXY_ACK", str(ctx.exception))

    def test_reverse_proxy_ack_exact_value_only(self):
        config = serve.validate_config(
            host="0.0.0.0",
            env={"DATA_REVERSE_PROXY_ACK": "tls-terminating-reverse-proxy"},
        )
        self.assertTrue(config.reverse_proxy_ack)
        self.assertTrue(any("reverse-proxy" in w for w in config.warnings))
        for bad in ("yes", "true", "1", "tls-terminating-reverse-proxy "):
            # Trailing space in env is stripped by pick(); the rest refuse.
            if bad.endswith(" "):
                continue
            with self.assertRaises(serve.ServeConfigError, msg=bad):
                serve.validate_config(
                    host="127.0.0.1", env={"DATA_REVERSE_PROXY_ACK": bad}
                )

    def test_env_and_cli_precedence_and_port_validation(self):
        config = serve.validate_config(
            env={"DATA_HOST": "127.0.0.1", "DATA_PORT": "9001"}
        )
        self.assertEqual(config.port, 9001)
        config = serve.validate_config(
            port=9002, env={"DATA_PORT": "9001"}
        )
        self.assertEqual(config.port, 9002)
        for bad in ("0", "65536", "abc"):
            with self.assertRaises(serve.ServeConfigError, msg=bad):
                serve.validate_config(env={"DATA_PORT": bad})

    def test_tls_pair_required_and_files_validated(self):
        with tempfile.TemporaryDirectory() as tmp:
            cert = Path(tmp) / "cert.pem"
            cert.write_text("not a certificate")
            with self.assertRaises(serve.ServeConfigError):
                serve.validate_config(env={"DATA_TLS_CERT": str(cert)})
            with self.assertRaises(serve.ServeConfigError):
                serve.validate_config(env={"DATA_TLS_KEY": str(cert)})
            missing = str(Path(tmp) / "missing.pem")
            with self.assertRaises(serve.ServeConfigError) as ctx:
                serve.validate_config(
                    env={"DATA_TLS_CERT": missing, "DATA_TLS_KEY": missing}
                )
            self.assertIn("does not exist", str(ctx.exception))
            key = Path(tmp) / "key.pem"
            key.write_text("not a key")
            with self.assertRaises(serve.ServeConfigError) as ctx:
                serve.validate_config(
                    env={"DATA_TLS_CERT": str(cert), "DATA_TLS_KEY": str(key)}
                )
            self.assertIn("cannot be loaded", str(ctx.exception))

    @unittest.skipUnless(OPENSSL, "openssl not available; validation-only TLS tests ran")
    def test_tls_non_loopback_allowed_and_key_permission_warning(self):
        with tempfile.TemporaryDirectory() as tmp:
            cert, key = make_self_signed(tmp)
            config = serve.validate_config(
                host="0.0.0.0",
                env={"DATA_TLS_CERT": str(cert), "DATA_TLS_KEY": str(key)},
            )
            self.assertTrue(config.tls)
            self.assertEqual(config.warnings, [])
            kwargs = serve.uvicorn_kwargs(config)
            self.assertEqual(kwargs["ssl_certfile"], str(cert))
            self.assertEqual(kwargs["ssl_keyfile"], str(key))
            self.assertEqual(
                serve.healthcheck_url(config), "https://127.0.0.1:8090/healthz"
            )
            os.chmod(key, 0o644)
            config = serve.validate_config(
                host="0.0.0.0",
                env={"DATA_TLS_CERT": str(cert), "DATA_TLS_KEY": str(key)},
            )
            self.assertTrue(any("chmod 600" in w for w in config.warnings))

    def test_healthcheck_url_and_probe(self):
        config = serve.validate_config(host="0.0.0.0", port=8123,
                                       env={"DATA_REVERSE_PROXY_ACK":
                                            "tls-terminating-reverse-proxy"})
        self.assertEqual(serve.healthcheck_url(config),
                         "http://127.0.0.1:8123/healthz")

        class Resp:
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        self.assertEqual(
            serve.run_healthcheck(config, opener=lambda *a, **k: Resp()), 0
        )

        def boom(*a, **k):
            raise OSError("refused")

        self.assertEqual(serve.run_healthcheck(config, opener=boom), 1)

    def test_cli_refuses_non_loopback_without_starting(self):
        proc = subprocess.run(
            [sys.executable, str(ROOT / "serve.py"), "--host", "0.0.0.0"],
            capture_output=True, text=True, timeout=30,
            env={"PATH": os.environ.get("PATH", "")},
        )
        self.assertEqual(proc.returncode, 2)
        self.assertIn("refusing non-loopback", proc.stderr)

    def test_cli_check_config(self):
        proc = subprocess.run(
            [sys.executable, str(ROOT / "serve.py"), "--check-config"],
            capture_output=True, text=True, timeout=30,
            env={"PATH": os.environ.get("PATH", "")},
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("127.0.0.1:8090", proc.stderr)


def free_port():
    with closing(socket.socket()) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class ServeSmokeTest(unittest.TestCase):
    """Real entry point: loopback HTTP, and HTTPS when openssl exists."""

    def start_and_probe(self, extra_env, scheme):
        import ssl as ssl_module

        with tempfile.TemporaryDirectory() as tmp:
            port = free_port()
            env = {
                "PATH": os.environ.get("PATH", ""),
                "PYTHONPATH": str(ROOT),
                "PYTHONDONTWRITEBYTECODE": "1",
                "DATA_DB": str(Path(tmp) / "market.sqlite"),
                "DATA_HOST": "127.0.0.1",
                "DATA_PORT": str(port),
                **extra_env(tmp),
            }
            proc = subprocess.Popen(
                [sys.executable, str(ROOT / "serve.py")],
                env=env, cwd=ROOT,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            )
            try:
                context = (
                    ssl_module._create_unverified_context()
                    if scheme == "https" else None
                )
                deadline = time.time() + 30
                last = None
                while time.time() < deadline:
                    if proc.poll() is not None:
                        raise AssertionError(
                            f"serve.py exited {proc.returncode}: {proc.stdout.read()}"
                        )
                    try:
                        with urllib.request.urlopen(
                            f"{scheme}://127.0.0.1:{port}/healthz",
                            timeout=2, context=context,
                        ) as response:
                            self.assertEqual(response.status, 200)
                            self.assertEqual(
                                json.loads(response.read()), {"alive": True}
                            )
                        # The healthcheck mode must agree.
                        probe = subprocess.run(
                            [sys.executable, str(ROOT / "serve.py"), "--healthcheck"],
                            env=env, cwd=ROOT, capture_output=True, text=True,
                            timeout=30,
                        )
                        self.assertEqual(probe.returncode, 0, probe.stderr)
                        return
                    except Exception as exc:  # noqa: BLE001 - retry until deadline
                        last = exc
                        time.sleep(0.2)
                raise AssertionError(f"server never answered /healthz: {last}")
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10)

    def test_loopback_http_smoke(self):
        self.start_and_probe(lambda tmp: {}, "http")

    @unittest.skipUnless(OPENSSL, "openssl not available; HTTPS smoke skipped")
    def test_loopback_https_smoke(self):
        def tls_env(tmp):
            cert, key = make_self_signed(tmp)
            return {"DATA_TLS_CERT": str(cert), "DATA_TLS_KEY": str(key)}

        self.start_and_probe(tls_env, "https")


class DockerComposeTest(unittest.TestCase):
    def test_dockerfile_uses_serve_entrypoint(self):
        text = (ROOT / "Dockerfile").read_text()
        self.assertIn('CMD ["python", "-m", "us_equity_data_api", "serve"]', text)
        self.assertNotIn('"uvicorn"', text)
        self.assertIn("COPY src ./src", text)
        self.assertIn("COPY src ./src", text)
        self.assertIn('"--healthcheck"', text)
        self.assertIn("DATA_HOST=0.0.0.0", text)
        # No acknowledgement baked into the image ENV (the comment
        # explaining it is fine): bare docker run must fail closed
        # until the operator chooses.
        env_lines = [l for l in text.splitlines() if l.startswith("ENV ")]
        self.assertFalse(any("DATA_REVERSE_PROXY_ACK" in l for l in env_lines))

    def test_compose_acknowledgement_and_loopback_publish(self):
        text = (ROOT / "compose.yaml").read_text()
        self.assertIn('"127.0.0.1:8090:8090"', text)
        self.assertIn(
            'DATA_REVERSE_PROXY_ACK: "tls-terminating-reverse-proxy"', text
        )
        self.assertIn('DATA_HOST: "0.0.0.0"', text)
        self.assertIn('"python", "-m", "us_equity_data_api", "serve", "--healthcheck"', text)


if __name__ == "__main__":
    unittest.main()
