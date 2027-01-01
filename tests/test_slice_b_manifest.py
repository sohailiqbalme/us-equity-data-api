"""Slice B: funds quarantine, .env on start, empty-session and
source-unavailable honesty, reject_reasons/counts, two-layer
completeness. Synthetic fixtures only; no network.
"""

import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient

import us_equity_data_api.api.routes as api
from us_equity_data_api.api import provenance
from us_equity_data_api.api.routes import app
from us_equity_data_api.collectors import feeds, market, universe
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors.sources import (
    parse_extra,
    parse_extra_quarantine,
)

KEY = "test-only-key-0123456789abcdefxyz"
ROOT = Path(__file__).resolve().parents[1]
FUND_FIELDS = ["cik", "seriesId", "classId", "symbol"]
FUND_ROW = [2110, "S000009184", "C000024954", "LACAX"]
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


def funds_payload(fields, data):
    return json.dumps({"fields": fields, "data": data}).encode()


class DbBase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        previous = ingest.DB
        self.addCleanup(setattr, ingest, "DB", previous)
        ingest.DB = self.tmp / "test.sqlite"
        env = mock.patch.dict(os.environ, {"DATA_API_KEY": KEY})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("MASSIVE_DISPLAY_AUTHORIZED", None)
        api._reset_limits()
        self.addCleanup(api._reset_limits)
        self.client = TestClient(
            app, headers={"Authorization": "Bearer " + KEY}
        )

    def seed_directories(self):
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


class FundsQuarantineTest(DbBase):
    def test_realistic_hardened_shapes(self):
        rows, quarantine = parse_extra_quarantine(
            "funds", "US",
            funds_payload(
                [" cik ", "seriesId", "classId", "symbol", "isEtf"],
                [
                    ["0000002110", "S1", "C1", "LACAX", False],
                    [2110, None, "", "-", True],
                    {"cik": 2110, "symbol": "ABC_X"},
                ],
            ),
        )
        self.assertEqual(quarantine, [])
        self.assertEqual(rows[0]["cik"], 2110)
        self.assertIsNone(rows[1]["symbol"])  # placeholder = missing
        self.assertEqual(rows[2]["symbol"], "ABC_X")
        self.assertIsNone(rows[2]["seriesId"])

    def test_bad_records_quarantined_rest_served_flagged(self):
        raw = funds_payload(
            FUND_FIELDS,
            [
                FUND_ROW,
                [0, "S1", "C2", "BADX"],
                [2110, "S1", "C3", "=cmd"],
                [2110, "S1"],
                [2110, "S1", "C4", "GOODX"],
            ],
        )
        with redirect_stdout(io.StringIO()):
            data = ingest.save(
                "funds", "US",
                "https://www.sec.gov/files/company_tickers_mf.json",
                raw,
            )
        self.assertEqual(
            [r["symbol"] for r in data], ["LACAX", "GOODX"]
        )
        body = self.client.get("/v1/data/funds/US").json()
        self.assertEqual(body["total"], 2)
        self.assertFalse(body["complete"])
        self.assertEqual(body["rejected"], 3)
        self.assertEqual(
            body["reject_reason_counts"],
            {
                "invalid_fund_cik": 1,
                "invalid_fund_row": 1,
                "invalid_fund_symbol": 1,
            },
        )
        self.assertEqual(
            sum(body["reject_reason_counts"].values()),
            body["rejected"],
        )
        self.assertEqual(
            sorted(body["reject_reason_counts"]),
            body["reject_reasons"],
        )
        self.assertEqual(
            body["missing_reason"], "quarantined_records_excluded"
        )
        layers = body["completeness"]["layers"]
        self.assertTrue(layers["snapshot_integrity"]["complete"])
        self.assertFalse(layers["record_quarantine"]["complete"])
        # Status surface states the same evidence.
        status = self.client.get("/v1/status?dataset=funds").json()
        entry = status["datasets"][0]
        self.assertEqual(entry["rejected"], 3)
        self.assertEqual(
            entry["reject_reason_counts"],
            body["reject_reason_counts"],
        )
        self.assertFalse(entry["completeness"]["complete"])
        # Receipt surface too.
        receipt = self.client.get(
            "/v1/evidence/" + body["source_sha256"]
        ).json()
        self.assertFalse(receipt["complete"])
        self.assertEqual(receipt["rejected"], 3)
        self.assertEqual(
            sum(receipt["reject_reason_counts"].values()), 3
        )

    def test_all_quarantined_fails_closed_with_reasons(self):
        self.seed_directories()
        raw = funds_payload(
            FUND_FIELDS, [[0, "S1", "C1", "BADX"]]
        )
        with self.assertRaises(ValueError) as caught:
            ingest.save(
                "funds", "US",
                "https://www.sec.gov/files/company_tickers_mf.json",
                raw,
            )
        self.assertIn("invalid_fund_cik", str(caught.exception))
        self.assertEqual(
            self.client.get("/v1/data/funds/US").status_code, 404
        )

    def test_schema_level_still_raises(self):
        with self.assertRaises(ValueError):
            parse_extra(
                "funds", "US",
                funds_payload(FUND_FIELDS + ["Symbol"],
                              [FUND_ROW + ["ABCX"]]),
            )
        with self.assertRaises(ValueError):
            parse_extra("funds", "US", b'{"fields":"x","data":[]}')

    def test_empty_symbol_filter_not_complete(self):
        ingest.save(
            "funds", "US",
            "https://www.sec.gov/files/company_tickers_mf.json",
            funds_payload(FUND_FIELDS, [FUND_ROW]),
        )
        body = self.client.get(
            "/v1/data/funds/US?symbol=ZZZZX"
        ).json()
        self.assertEqual(body["total"], 0)
        self.assertFalse(body["complete"])
        self.assertEqual(
            body["missing_reason"], "no_rows_matching_symbol"
        )


class NoticesSourceUnavailableTest(DbBase):
    def _curl_403(self, *args, **kwargs):
        return subprocess.CompletedProcess(
            args=args[0] if args else [],
            returncode=22,
            stdout=b"",
            stderr=b"curl: (22) The requested URL returned "
                   b"error: 403\n",
        )

    def test_download_403_is_source_unavailable(self):
        with mock.patch.dict(
            os.environ,
            {"DATA_USER_AGENT": "Project contact@example.org"},
        ), mock.patch.object(
            ingest.subprocess, "run", side_effect=self._curl_403
        ), mock.patch.object(ingest.time, "sleep"):
            with self.assertRaises(
                ingest.SourceUnavailableError
            ) as caught:
                ingest.download(
                    "https://www.nasdaqtrader.com/rss.aspx"
                    "?feed=currentheadlines&categorylist=105"
                )
        self.assertEqual(
            caught.exception.reason, "source_unavailable_http_403"
        )

    def test_fetch_records_reason_and_status_states_it(self):
        url = (
            "https://www.nasdaqtrader.com/rss.aspx"
            "?feed=currentheadlines&categorylist=105"
        )
        with mock.patch.object(
            ingest, "download",
            side_effect=ingest.SourceUnavailableError(
                "source_unavailable_http_403",
                "source unavailable: HTTP 403 from "
                "www.nasdaqtrader.com",
            ),
        ):
            with self.assertRaises(ingest.SourceUnavailableError):
                ingest.fetch("notices", "nasdaq", url)
        with ingest.connect(readonly=True) as db:
            status = db.execute(
                "SELECT status FROM jobs WHERE dataset='notices'"
            ).fetchone()[0]
        self.assertEqual(status, "source_unavailable_http_403")
        body = self.client.get("/v1/status?dataset=notices").json()
        entry = body["datasets"][0]
        self.assertEqual(
            entry["source_unavailable_reason"],
            "source_unavailable_http_403",
        )
        self.assertEqual(
            entry["missing_reason"], "source_unavailable_http_403"
        )
        self.assertFalse(entry["completeness"]["complete"])
        self.assertFalse(
            entry["completeness"]["layers"]
            ["source_availability"]["complete"]
        )
        # Not a fake empty success: no snapshot is served.
        self.assertEqual(
            self.client.get("/v1/data/notices/nasdaq").status_code,
            404,
        )

    def test_feeds_main_exits_with_stated_reason(self):
        with mock.patch.object(
            feeds, "fetch",
            side_effect=ingest.SourceUnavailableError(
                "source_unavailable_http_403",
                "source unavailable: HTTP 403",
            ),
        ), mock.patch.object(
            sys, "argv", ["feeds", "notices", "nasdaq"]
        ), mock.patch.object(feeds, "writer_lock") as lock:
            lock.return_value.__enter__ = lambda *a: None
            lock.return_value.__exit__ = lambda *a: False
            with self.assertRaises(SystemExit) as caught:
                feeds.main()
        self.assertIn(
            "source_unavailable_http_403", str(caught.exception)
        )


class EnvOnStartTest(unittest.TestCase):
    ENTRY_MODULES = [
        "collectors/sec.py", "collectors/feeds.py",
        "collectors/market.py", "collectors/dolt.py",
        "collectors/twelvedata.py", "collectors/archive.py",
        "collectors/gaps.py", "collectors/issuer.py",
        "collectors/universe.py",
        "collectors/previous_session.py",
        "collectors/massive.py", "refresh.py", "scheduler.py",
        "accuracy.py", "storage/backup.py",
        "verification/verify.py",
        "verification/sources_check.py",
        "verification/combined.py",
        "verification/market_check.py", "serve.py", "cli.py",
    ]

    def test_every_entry_module_loads_env_on_start(self):
        base = ROOT / "src" / "us_equity_data_api"
        for rel in self.ENTRY_MODULES:
            text = (base / rel).read_text(encoding="utf-8")
            self.assertTrue(
                "load_env()" in text or "load_dotenv()" in text,
                rel,
            )

    def _run_feeds_funds(self, tmp, extra_env):
        (tmp / ".env").write_text(
            "DATA_USER_AGENT=File Project file@example.org\n"
            f"DATA_DB={tmp / 'from-env.sqlite'}\n",
            encoding="utf-8",
        )
        seen = {}

        def fake_fetch(kind, key, url):
            seen["agent"] = os.environ.get("DATA_USER_AGENT")
            seen["db"] = str(ingest.DB)
            return []

        previous_db = ingest.DB
        cwd = os.getcwd()
        try:
            os.chdir(tmp)
            with mock.patch.dict(os.environ, extra_env, clear=False), \
                    mock.patch.object(feeds, "fetch", fake_fetch), \
                    mock.patch.object(
                        sys, "argv", ["feeds", "funds", "US"]
                    ), mock.patch.object(feeds, "writer_lock") as lock:
                os.environ.pop("DATA_DB", None)
                if "DATA_USER_AGENT" not in extra_env:
                    os.environ.pop("DATA_USER_AGENT", None)
                lock.return_value.__enter__ = lambda *a: None
                lock.return_value.__exit__ = lambda *a: False
                feeds.main()
        finally:
            os.chdir(cwd)
            ingest.DB = previous_db
            ingest._DB_FROM_LOAD_ENV = None
        return seen

    def test_collector_picks_up_env_file_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            seen = self._run_feeds_funds(Path(tmp), {})
            self.assertEqual(
                seen["agent"], "File Project file@example.org"
            )
            self.assertEqual(
                seen["db"], str(Path(tmp) / "from-env.sqlite")
            )

    def test_real_environment_overrides_env_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            seen = self._run_feeds_funds(
                Path(tmp),
                {"DATA_USER_AGENT": "Real Project real@example.org"},
            )
            self.assertEqual(
                seen["agent"], "Real Project real@example.org"
            )

    def test_collector_first_import_no_circular_crash(self):
        # Entry-point collectors import api.provenance; that must
        # not drag routes (which imports collectors) in first.
        env = dict(os.environ, PYTHONPATH=str(ROOT / "src"))
        for module in (
            "us_equity_data_api.collectors.archive",
            "us_equity_data_api.collectors.universe",
            "us_equity_data_api.collectors.gaps",
        ):
            result = subprocess.run(
                [sys.executable, "-c", f"import {module}"],
                env=env, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_backup_entry_uses_env_file_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            source = tmp / "from-env.sqlite"
            with sqlite3.connect(source) as db:
                db.execute("CREATE TABLE t (x INTEGER)")
                db.execute("INSERT INTO t VALUES (1)")
            (tmp / ".env").write_text(
                f"DATA_DB={source}\n", encoding="utf-8"
            )
            env = {
                k: v for k, v in os.environ.items()
                if not k.startswith("DATA_")
            }
            env["PYTHONPATH"] = str(ROOT / "src")
            dest = tmp / "backup.sqlite"
            result = subprocess.run(
                [sys.executable, "-m",
                 "us_equity_data_api.storage.backup", str(dest)],
                cwd=tmp, env=env, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(dest.is_file())


class EmptyUniverseTest(DbBase):
    def test_empty_session_never_complete(self):
        self.seed_directories()
        market.ensure_schema().close()
        summary, rows = universe.audit("2025-01-02", "archive")
        self.assertTrue(rows)
        self.assertEqual(summary["covered"], 0)
        self.assertFalse(summary["complete"])
        self.assertEqual(
            summary["missing_reason"], "empty_session_no_price_rows"
        )
        layers = summary["completeness_layers"]
        self.assertTrue(layers["partitions"]["complete"])
        self.assertFalse(layers["session_coverage"]["complete"])
        report = universe.coverage_report(
            "2025-01-02", "archive", env={}
        )
        self.assertFalse(report["complete"])
        self.assertEqual(
            report["missing_reason"], "empty_session_no_price_rows"
        )
        url = "/v1/universe/2025-01-02?provider=archive"
        rejected = self.client.get(url)
        self.assertEqual(rejected.status_code, 409)
        self.assertEqual(
            rejected.json()["detail"]["missing_reason"],
            "empty_session_no_price_rows",
        )
        served = self.client.get(url + "&include_incomplete=true")
        self.assertEqual(served.status_code, 200, served.text)
        body = served.json()
        self.assertFalse(body["complete"])
        self.assertEqual(
            body["missing_reason"], "empty_session_no_price_rows"
        )
        self.assertFalse(
            body["completeness"]["layers"]
            ["session_coverage"]["complete"]
        )


class RejectFieldsTest(DbBase):
    def test_put_check_partitions_universe_receipt_status(self):
        self.seed_directories()
        row = market.bar(
            "ABC", "2025-01-02", 10, 11, 9, 10, 100,
            "unspecified", provider="archive", exchange="Q",
            share_class="A",
        )
        with redirect_stdout(io.StringIO()):
            status = market.put(
                "archive", "prices", "ABC-2025",
                "https://securities-js.github.io/market-data/"
                "us/symbol/ABC/prices/2025.json",
                b'{"v":1}', [row],
                rejected=[
                    ("2025-01-03", "invalid or incomplete OHLCV"),
                    ("2025-01-04", "invalid or incomplete OHLCV"),
                    ("2025-01-05", "duplicate day"),
                ],
            )
        self.assertFalse(status["complete"])
        self.assertEqual(status["rejected"], 3)
        self.assertEqual(
            status["reject_reason_counts"],
            {"duplicate day": 1,
             "invalid or incomplete OHLCV": 2},
        )
        with ingest.connect(readonly=True) as db:
            entry = provenance.check_partitions(
                db, [("archive", "prices", "ABC-2025")]
            )[("archive", "prices", "ABC-2025")]
        self.assertFalse(entry["complete"])
        self.assertEqual(
            sum(entry["reject_reason_counts"].values()),
            entry["rejected"],
        )
        layers = entry["completeness_layers"]
        self.assertTrue(layers["verification"]["complete"])
        self.assertFalse(layers["partition"]["complete"])
        summary, _rows = universe.audit("2025-01-02", "archive")
        self.assertFalse(summary["complete"])
        self.assertEqual(summary["rejected"], 3)
        self.assertEqual(
            sum(summary["reject_reason_counts"].values()), 3
        )
        detail = summary["incomplete_partition_details"][0]
        self.assertEqual(
            detail["reject_reason_counts"],
            status["reject_reason_counts"],
        )
        body = self.client.get("/v1/status").json()
        market_entry = [
            e for e in body["market"]
            if e["provider"] == "archive" and e["kind"] == "prices"
        ][0]
        self.assertEqual(market_entry["rejected"], 3)
        self.assertEqual(
            sum(market_entry["reject_reason_counts"].values()), 3
        )
        self.assertFalse(market_entry["completeness"]["complete"])

    def test_legacy_rejected_count_reason_not_recorded(self):
        fields = ingest.reject_reason_fields([], rejected=2)
        self.assertEqual(
            fields["reject_reason_counts"],
            {"reason_not_recorded": 2},
        )
        self.assertEqual(fields["reject_reasons"],
                         ["reason_not_recorded"])


if __name__ == "__main__":
    unittest.main()
