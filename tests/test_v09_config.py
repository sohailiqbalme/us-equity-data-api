"""0.9 config/entry-point slice tests (Slice A).

Offline only: collector delegation is mocked at subprocess.run, so
no network, no real .env, and no real secrets are ever involved.
All credential-looking values below are fake test strings.
"""

import io
import os
import re
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from us_equity_data_api import config
from us_equity_data_api import cli as entry

ROOT = Path(__file__).resolve().parents[1]
FAKE_KEY = "fake-test-key-that-is-long-enough-0123456789"
FAKE_SECRET = "fake-secret-value-must-never-leak"


class ParseDotenvTest(unittest.TestCase):
    def test_quotes_comments_export_and_blanks(self):
        values = config.parse_dotenv(
            "# comment line\n"
            "\n"
            "PLAIN=value\n"
            "export EXPORTED=exported-value\n"
            'DOUBLE="quoted value # not a comment"\n'
            "SINGLE='literal $HOME \\n'\n"
            "INLINE=value # trailing comment\n"
            "EMPTY=\n"
            "SPACED = spaced-value \n"
            "not an assignment\n"
            "1BAD=nope\n"
        )
        self.assertEqual(values["PLAIN"], "value")
        self.assertEqual(values["EXPORTED"], "exported-value")
        self.assertEqual(values["DOUBLE"], "quoted value # not a comment")
        self.assertEqual(values["SINGLE"], "literal $HOME \\n")
        self.assertEqual(values["INLINE"], "value")
        self.assertEqual(values["EMPTY"], "")
        self.assertEqual(values["SPACED"], "spaced-value")
        self.assertNotIn("1BAD", values)

    def test_double_quote_escapes_and_later_wins(self):
        values = config.parse_dotenv('A="line\\nbreak"\nA=second\n')
        self.assertEqual(values["A"], "second")
        self.assertEqual(config.parse_dotenv('A="line\\nbreak"\n')["A"],
                         "line\nbreak")


class LoadDotenvTest(unittest.TestCase):
    def _write_env(self, directory, text):
        path = Path(directory) / ".env"
        path.write_text(text, encoding="utf-8")
        return path

    def test_real_environment_overrides_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write_env(tmp, "FROM_FILE=file\nOVERRIDDEN=file\n")
            environ = {"OVERRIDDEN": "real"}
            loaded = config.load_dotenv(path, environ=environ)
            self.assertEqual(environ["FROM_FILE"], "file")
            self.assertEqual(environ["OVERRIDDEN"], "real")
            self.assertEqual(loaded, ["FROM_FILE"])

    def test_missing_file_is_not_an_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            environ = {}
            self.assertEqual(
                config.load_dotenv(Path(tmp) / ".env", environ=environ), []
            )
            self.assertEqual(environ, {})

    def test_search_order_cwd_then_package_dir(self):
        with tempfile.TemporaryDirectory() as cwd, \
                tempfile.TemporaryDirectory() as package:
            self._write_env(package, "WHERE=package\n")
            environ = {}
            with mock.patch.object(config, "_PACKAGE_DIR", Path(package)), \
                    mock.patch.object(Path, "cwd", return_value=Path(cwd)):
                config.load_dotenv(environ=environ)
            self.assertEqual(environ["WHERE"], "package")
            self._write_env(cwd, "WHERE=cwd\n")
            environ = {}
            with mock.patch.object(config, "_PACKAGE_DIR", Path(package)), \
                    mock.patch.object(Path, "cwd", return_value=Path(cwd)):
                config.load_dotenv(environ=environ)
            self.assertEqual(environ["WHERE"], "cwd")

    def test_data_db_path_alias_mirrors_into_data_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write_env(tmp, "DATA_DB_PATH=data/from-alias.sqlite\n")
            environ = {}
            loaded = config.load_dotenv(path, environ=environ)
            self.assertEqual(environ["DATA_DB"], "data/from-alias.sqlite")
            self.assertIn("DATA_DB", loaded)


class ValidateConfigTest(unittest.TestCase):
    def test_missing_names_only_never_values(self):
        env = {"PRESENT_SECRET": FAKE_SECRET, "BLANK": "  "}
        with self.assertRaises(config.ConfigError) as caught:
            config.validate_config(
                required=["PRESENT_SECRET", "MISSING_ONE", "BLANK"], env=env
            )
        message = str(caught.exception)
        self.assertIn("MISSING_ONE", message)
        self.assertIn("BLANK", message)
        self.assertNotIn(FAKE_SECRET, message)

    def test_all_present_returns_true(self):
        self.assertTrue(
            config.validate_config(required=["A"], env={"A": "x"})
        )

    def test_api_key_length_rule_name_only(self):
        with self.assertRaises(config.ConfigError) as caught:
            config.api_key(env={"DATA_API_KEY": "short-fake"})
        self.assertIn("DATA_API_KEY", str(caught.exception))
        self.assertNotIn("short-fake", str(caught.exception))
        with self.assertRaises(config.ConfigError):
            config.api_key(env={})
        self.assertEqual(config.api_key(env={"DATA_API_KEY": FAKE_KEY}),
                         FAKE_KEY)

    def test_configured_providers_are_booleans_only(self):
        providers = config.configured_providers(env={
            "DATA_USER_AGENT": "Fake Project fake@university.edu",
            "MASSIVE_API_KEY": FAKE_SECRET,
        })
        self.assertEqual(providers, {
            "sec": True, "massive": True,
            "twelvedata": False, "news": False,
        })
        self.assertNotIn(FAKE_SECRET, repr(providers))
        self.assertTrue(all(isinstance(v, bool) for v in providers.values()))


class SettingsTest(unittest.TestCase):
    def test_defaults_and_alias_precedence(self):
        self.assertEqual(str(config.data_db_path(env={})), "market.sqlite")
        self.assertEqual(
            str(config.data_db_path(env={"DATA_DB_PATH": "alias.sqlite"})),
            "alias.sqlite",
        )
        self.assertEqual(
            str(config.data_db_path(env={
                "DATA_DB": "main.sqlite", "DATA_DB_PATH": "alias.sqlite",
            })),
            "main.sqlite",
        )
        self.assertEqual(config.data_host(env={}), "127.0.0.1")
        self.assertEqual(config.data_port(env={}), 8090)

    def test_base_url_derivation(self):
        self.assertEqual(config.data_base_url(env={}),
                         "http://127.0.0.1:8090")
        self.assertEqual(
            config.data_base_url(env={"DATA_HOST": "0.0.0.0",
                                      "DATA_PORT": "9000"}),
            "http://127.0.0.1:9000",
        )
        self.assertEqual(
            config.data_base_url(env={
                "DATA_TLS_CERT": "cert.pem", "DATA_TLS_KEY": "key.pem",
            }),
            "https://127.0.0.1:8090",
        )
        self.assertEqual(
            config.data_base_url(env={"DATA_BASE_URL": "https://x.test/"}),
            "https://x.test",
        )

    def test_bad_port_name_only(self):
        with self.assertRaises(config.ConfigError) as caught:
            config.data_port(env={"DATA_PORT": "not-a-port"})
        self.assertIn("DATA_PORT", str(caught.exception))
        self.assertNotIn("not-a-port", str(caught.exception))

    def test_get_settings_has_no_secret_values(self):
        settings = config.get_settings(env={"DATA_API_KEY": FAKE_KEY})
        self.assertTrue(settings["api_key_configured"])
        self.assertNotIn(FAKE_KEY, repr(settings))


def _env_vars_used_in_code():
    """Env var names read by non-test modules, incl. dynamic families."""
    patterns = [
        r"""os\.environ\.get\(["']([A-Z][A-Z0-9_]*)["']""",
        r"""os\.getenv\(["']([A-Z][A-Z0-9_]*)["']""",
        r"""os\.environ\[["']([A-Z][A-Z0-9_]*)["']\]""",
        r"""\benv\.get\(["']([A-Z][A-Z0-9_]*)["']""",
        r"""\benv\[["']([A-Z][A-Z0-9_]*)["']\]""",
        r"""_env_int\(["']([A-Z][A-Z0-9_]*)["']""",
        r"""_int_env\([^,]+,\s*["']([A-Z][A-Z0-9_]*)["']""",
        r"""_(?:symbols|ciks|flag)\(env,\s*["']([A-Z][A-Z0-9_]*)["']""",
        r"""pick\([^,]+,\s*["']([A-Z][A-Z0-9_]*)["']""",
        r"""^[A-Z_]*ENV[A-Z_]*\s*=\s*["']([A-Z][A-Z0-9_]*)["']""",
    ]
    names = set()
    for path in ROOT.glob("*.py"):
        if path.name.startswith("test_"):
            continue
        text = path.read_text(encoding="utf-8")
        for pattern in patterns:
            names.update(re.findall(pattern, text, re.M))
    # Dynamic families built by f-string/concatenation in the code:
    # scheduler.py SCHEDULER_<JOB>[/_INTERVAL_SECONDS] (prices runs at
    # market close: switch only), api.py FRESHNESS_MAX_AGE_<DATASET>.
    for job in ("NEWS", "FILINGS", "CORPORATE_ACTIONS", "DIRECTORY",
                "PRICES", "FEEDS", "INTEGRITY", "HISTORICAL"):
        names.add(f"SCHEDULER_{job}")
        if job != "PRICES":
            names.add(f"SCHEDULER_{job}_INTERVAL_SECONDS")
    for dataset in ("NEWS", "SIGNALS", "SUBMISSIONS", "FACTS",
                    "DIRECTORY", "NOTICES", "LISTINGS", "MACRO",
                    "TREASURY", "FUNDS", "INSIDERS", "HOLDINGS",
                    "EXPOSURE", "PRICES", "ACTIONS", "DIVIDENDS",
                    "SPLITS"):
        names.add(f"FRESHNESS_MAX_AGE_{dataset}")
    # System variables set by the OS/test harness, not operator config.
    names -= {"PATH", "HOME", "PYTHONPATH", "PYTHONDONTWRITEBYTECODE",
              "TMPDIR"}
    return names


class EnvExampleTest(unittest.TestCase):
    def test_example_covers_every_env_var_in_code(self):
        example = (ROOT / ".env.example").read_text(encoding="utf-8")
        documented = set(re.findall(r"^#?\s*([A-Z][A-Z0-9_]*)=",
                                    example, re.M))
        missing = _env_vars_used_in_code() - documented
        self.assertEqual(missing, set(),
                         f".env.example is missing: {sorted(missing)}")
        # The one unsettable name (hyphen) is explained in a comment.
        self.assertIn("FRESHNESS_MAX_AGE_SUBMISSIONS-ARCHIVE", example)

    def test_example_api_key_placeholder_is_fake_and_long_enough(self):
        example = (ROOT / ".env.example").read_text(encoding="utf-8")
        match = re.search(r"^DATA_API_KEY=(\S+)", example, re.M)
        self.assertIsNotNone(match)
        self.assertGreaterEqual(len(match.group(1)), 32)
        self.assertIn("replace", match.group(1))

    def test_gitignore_covers_env_but_not_example(self):
        lines = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
        self.assertIn(".env", lines)
        self.assertIn("data/", lines)
        self.assertIn("!.env.example", lines)
        # The exception must come after the .env* wildcard to win.
        self.assertGreater(lines.index("!.env.example"),
                           lines.index(".env*"))


class EntryPointTest(unittest.TestCase):
    def _main(self, argv, env):
        """Run entry.main offline: no .env file, no child processes."""
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(config, "load_dotenv", return_value=[]), \
                mock.patch.object(entry.subprocess, "run") as run, \
                redirect_stdout(out), redirect_stderr(err):
            run.return_value.returncode = 0
            code = entry.main(argv)
        return code, out.getvalue(), err.getvalue(), run

    def test_help(self):
        for argv in (["--help"], ["collect", "--help"]):
            out = io.StringIO()
            with redirect_stdout(out), self.assertRaises(SystemExit) as caught:
                entry.main(argv)
            self.assertEqual(caught.exception.code, 0)
            self.assertIn("usage:", out.getvalue())

    def test_no_command_prints_help_and_fails(self):
        code, out, _err, _run = self._main([], {})
        self.assertEqual(code, 2)
        self.assertIn("usage:", out)

    def test_collect_sec_missing_config_no_child_no_network(self):
        code, _out, err, run = self._main(["collect", "--source", "sec"], {})
        self.assertEqual(code, 2)
        self.assertIn("DATA_USER_AGENT", err)
        run.assert_not_called()

    def test_collect_massive_validation_names_only(self):
        code, _out, err, run = self._main(
            ["collect", "--source", "massive"], {})
        self.assertEqual(code, 2)
        self.assertIn("MASSIVE_API_KEY", err)
        self.assertIn("MASSIVE_AUTHORIZED", err)
        run.assert_not_called()
        code, _out, err, run = self._main(
            ["collect", "--source", "massive"],
            {"MASSIVE_API_KEY": FAKE_SECRET, "MASSIVE_AUTHORIZED": "no"})
        self.assertEqual(code, 2)
        self.assertIn("MASSIVE_AUTHORIZED", err)
        self.assertNotIn(FAKE_SECRET, err)
        run.assert_not_called()

    def test_collect_twelvedata_not_configured(self):
        code, _out, err, run = self._main(
            ["collect", "--source", "twelvedata"], {})
        self.assertEqual(code, 2)
        self.assertIn("TWELVE_DATA_API_KEY", err)
        run.assert_not_called()

    def test_collect_twelvedata_configured_delegates_or_reports(self):
        code, _out, err, run = self._main(
            ["collect", "--source", "twelvedata", "AAPL"],
            {"TWELVE_DATA_API_KEY": FAKE_SECRET})
        self.assertNotIn(FAKE_SECRET, err)
        if True:
            self.assertEqual(code, 0)
            command = run.call_args[0][0]
            self.assertEqual(command[1:3], ["-m", "us_equity_data_api.collectors.twelvedata"])
            self.assertEqual(command[3:], ["AAPL"])
        else:
            self.assertEqual(code, 2)
            self.assertIn("not implemented", err)
            run.assert_not_called()

    def test_collect_sec_default_and_passthrough(self):
        env = {"DATA_USER_AGENT": "Fake Project fake@university.edu",
               "SYMBOLS": "AAPL MSFT"}
        code, _out, _err, run = self._main(
            ["collect", "--source", "sec"], env)
        self.assertEqual(code, 0)
        command = run.call_args[0][0]
        self.assertEqual(command[1:3], ["-m", "us_equity_data_api.collectors.sec"])
        self.assertEqual(command[3:], ["--directory", "--", "AAPL", "MSFT"])
        code, _out, _err, run = self._main(
            ["collect", "--source", "sec", "--year", "2026"], env)
        self.assertEqual(code, 0)
        self.assertEqual(run.call_args[0][0][3:], ["--year", "2026"])

    def test_collect_massive_dates_passthrough(self):
        env = {"MASSIVE_API_KEY": FAKE_SECRET, "MASSIVE_AUTHORIZED": "yes"}
        code, _out, _err, run = self._main(
            ["collect", "--source", "massive", "2026-01-01", "2026-01-02"],
            env)
        self.assertEqual(code, 0)
        command = run.call_args[0][0]
        self.assertEqual(command[1:3], ["-m", "us_equity_data_api.collectors.market"])
        self.assertEqual(command[3:],
                         ["--massive", "2026-01-01", "2026-01-02"])

    def test_collect_all_runs_refresh_cycle(self):
        env = {"DATA_USER_AGENT": "Fake Project fake@university.edu"}
        code, _out, _err, run = self._main(
            ["collect", "--source", "all"], env)
        self.assertEqual(code, 0)
        self.assertEqual(run.call_args[0][0][1:3], ["-m", "us_equity_data_api.refresh"])

    def test_serve_requires_api_key_name_only(self):
        code, _out, err, _run = self._main(["serve", "--check-config"], {})
        self.assertEqual(code, 2)
        self.assertIn("DATA_API_KEY", err)

    def test_serve_delegates_to_serve_module(self):
        from us_equity_data_api import serve as serve_module

        with mock.patch.object(serve_module, "main", return_value=0) as main:
            code, _out, _err, _run = self._main(
                ["serve", "--check-config"], {"DATA_API_KEY": FAKE_KEY})
        self.assertEqual(code, 0)
        main.assert_called_once_with(["--check-config"])

    def test_serve_help_delegates_without_api_key(self):
        from us_equity_data_api import serve as serve_module

        with mock.patch.object(serve_module, "main", return_value=0) as main:
            code, _out, _err, _run = self._main(["serve", "--help"], {})
        self.assertEqual(code, 0)
        main.assert_called_once_with(["--help"])


class ServeLoadsDotenvTest(unittest.TestCase):
    def test_serve_main_loads_dotenv_unless_env_passed(self):
        from us_equity_data_api import serve as serve_module

        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(config, "load_dotenv",
                                  return_value=[]) as load, \
                redirect_stderr(io.StringIO()):
            self.assertEqual(serve_module.main(["--check-config"]), 0)
            load.assert_called_once_with()
            load.reset_mock()
            self.assertEqual(
                serve_module.main(["--check-config"], env={}), 0)
            load.assert_not_called()


if __name__ == "__main__":
    unittest.main()
