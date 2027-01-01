"""Round 4 integrator: reject records at the source, peers route
wiring, peers CLI exemptions, scoped bulk-download cap.

Synthetic fixtures and mocked subprocess only; no network.
"""

import io
import json
import os
import tempfile
import unittest
import zipfile
from collections import Counter
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient

import us_equity_data_api.api.routes as api
from us_equity_data_api import cli, config
from us_equity_data_api.api.routes import app
from us_equity_data_api.collectors import archive as archive_collector
from us_equity_data_api.collectors import dolt, market, sic_index
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import sources, twelvedata, universe

KEY = "test-only-key-0123456789abcdefxyz"
AGENT = "Fake Project fake@university.edu"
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


def assert_reject_contract(case, fields):
    records = fields["reject_records"]
    for record in records:
        case.assertEqual(
            set(record), {"source", "record", "field", "reason"}
        )
    counts = dict(Counter(r["reason"] for r in records))
    if not fields.get("reject_records_truncated"):
        case.assertEqual(fields["reject_reason_counts"], counts)
    case.assertEqual(
        fields["reject_reasons"],
        sorted(fields["reject_reason_counts"]),
    )
    case.assertEqual(
        [(r["code"], r["count"])
         for r in fields["reject_reason_records"]],
        sorted(fields["reject_reason_counts"].items()),
    )
    return records


class SecRejectFieldsTests(unittest.TestCase):
    def test_exact_records_source_and_legacy(self):
        fields = ingest.reject_reason_fields(
            [
                {"record": "2025-01-03", "field": "close",
                 "reason": "invalid_row"},
                ("2025-01-04", "invalid_row"),
                "duplicate day",
            ],
            rejected=4,
            source="archive",
        )
        records = assert_reject_contract(self, fields)
        self.assertEqual(records[0], {
            "source": "archive", "record": "2025-01-03",
            "field": "close", "reason": "invalid_row",
        })
        self.assertEqual(records[1]["record"], "2025-01-04")
        self.assertEqual(records[-1]["reason"], "reason_not_recorded")
        self.assertEqual(records[-1]["source"], "archive")
        legacy = {
            r["code"]: r for r in fields["reject_reason_records"]
        }
        self.assertEqual(legacy["invalid_row"]["example"], "2025-01-03")
        self.assertEqual(legacy["invalid_row"]["field"], "close")
        schema = ingest.REJECT_REASON_RECORD_SCHEMA
        self.assertIn("reject_records", schema)
        self.assertEqual(
            set(schema["reject_records"][0]["required"]),
            {"source", "record", "field", "reason"},
        )

    def test_unsafe_locator_null_long_token_truncated(self):
        fields = ingest.reject_reason_fields(
            [
                {"record": "https://example.org/?key=abc123",
                 "field": "x; DROP", "reason": "invalid_row"},
                {"record": "A" * 200, "field": "f" * 100,
                 "reason": "invalid_row"},
            ],
            source="archive",
        )
        records = assert_reject_contract(self, fields)
        self.assertIsNone(records[0]["record"])
        self.assertIsNone(records[0]["field"])
        self.assertEqual(len(records[1]["record"]), 80)
        self.assertEqual(len(records[1]["field"]), 64)
        self.assertNotIn("abc123", json.dumps(fields))

    def test_normalize_and_merge_preserve_source(self):
        normalized = ingest.normalize_reject_fields({
            "provider": "archive",
            "reject_reason_counts": {"invalid_row": 2},
            "reject_reason_records": [
                {"code": "invalid_row", "count": 2,
                 "example": "2025-01-02", "field": "close"}],
            "rejected": 3,
        })
        records = assert_reject_contract(self, normalized)
        self.assertEqual(records[0]["source"], "archive")
        self.assertEqual(records[0]["record"], "2025-01-02")
        self.assertIsNone(records[1]["record"])
        merged = ingest.merge_reject_reason_counts([
            {"provider": "archive",
             "reject_reason_counts": {"invalid_row": 2}},
            {"provider": "dolt", "reject_records": [
                {"source": "dolt", "record": "2025-01-03",
                 "field": None, "reason": "bad_date"}]},
        ])
        records = assert_reject_contract(self, merged)
        self.assertEqual(
            [r["source"] for r in records],
            ["archive", "archive", "dolt"],
        )

    def test_capped_list_truncation_stated_counts_exact(self):
        with mock.patch.object(ingest, "MAX_REJECT_RECORDS", 3):
            fields = ingest.reject_reason_fields({"invalid_row": 5})
        self.assertEqual(len(fields["reject_records"]), 3)
        self.assertTrue(fields["reject_records_truncated"])
        self.assertEqual(fields["reject_records_total"], 5)
        self.assertEqual(
            fields["reject_reason_counts"], {"invalid_row": 5}
        )
        assert_reject_contract(self, fields)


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
            b'"data":[[1,"ABC","Example Corp","Nasdaq"],'
            b'[9,"PEER","Peer Corp","Nasdaq"]]}',
        )
        ingest.save(
            "listings", "nasdaq",
            "https://www.nasdaqtrader.com/dynamic/SymDir/"
            "nasdaqlisted.txt",
            NASDAQ_LISTINGS,
        )
        ingest.save(
            "listings", "other",
            "https://www.nasdaqtrader.com/dynamic/SymDir/"
            "otherlisted.txt",
            OTHER_LISTINGS,
        )
        market.ensure_schema().close()

    def put_rejected(self):
        row = market.bar(
            "ABC", "2025-01-02", 10, 11, 9, 10, 100,
            "unspecified", provider="archive", exchange="Q",
            share_class="A",
        )
        with redirect_stdout(io.StringIO()):
            return market.put(
                "archive", "prices", "ABC-2025",
                "https://securities-js.github.io/market-data/"
                "us/symbol/ABC/prices/2025.json",
                b'{"v":1}', [row],
                rejected=[
                    ("2025-01-03", "close",
                     "invalid or incomplete OHLCV"),
                    ("2025-01-04", "invalid or incomplete OHLCV"),
                ],
            )


class CollectorRejectSurfaceTests(DbBase):
    def test_market_put_universe_coverage_archive_exact(self):
        self.seed_directories()
        status = self.put_rejected()
        records = assert_reject_contract(self, status)
        self.assertEqual(records[0], {
            "source": "archive", "record": "2025-01-03",
            "field": "close",
            "reason": "invalid or incomplete OHLCV",
        })
        summary, _rows = universe.audit("2025-01-02", "archive")
        records = assert_reject_contract(self, summary)
        self.assertEqual(
            [r["record"] for r in records],
            ["2025-01-03", "2025-01-04"],
        )
        self.assertTrue(all(r["source"] == "archive" for r in records))
        detail = summary["incomplete_partition_details"][0]
        self.assertEqual(detail["reject_records"], records)
        layer = summary["completeness_layers"]["partitions"]
        self.assertEqual(layer["reject_records"], records)
        report = universe.coverage_report(
            "2025-01-02", "archive", env={}
        )
        self.assertEqual(report["reject_records"], records)
        self.assertEqual(
            report["incomplete_partition_details"],
            summary["incomplete_partition_details"],
        )
        backfill = archive_collector.completeness_report()
        records = assert_reject_contract(self, backfill)
        self.assertEqual(len(records), 2)
        self.assertTrue(all(r["source"] == "archive" for r in records))
        entry = backfill["incomplete_partitions"][0]
        self.assertEqual(entry["reject_records"], records)

    def test_funds_quarantine_fields(self):
        fields = sources.quarantine_reject_fields("funds", [
            (1, "invalid_fund_cik"),
            (2, "invalid_fund_symbol"),
            (3, "invalid_fund_value:meta"),
            (4, "invalid_fund_row"),
        ])
        records = assert_reject_contract(self, fields)
        self.assertEqual(
            [(r["source"], r["record"], r["field"]) for r in records],
            [
                ("funds", "row:1", "cik"),
                ("funds", "row:2", "symbol"),
                ("funds", "row:3", "meta"),
                ("funds", "row:4", None),
            ],
        )

    def test_dolt_summary_exact_records(self):
        rows = [
            {"act_symbol": "ABC", "date": "2025-01-06",
             "open": "1", "high": "2", "low": "1", "close": "2",
             "volume": "10"},
            {"act_symbol": "bad symbol!", "date": "2025-01-06",
             "open": "1", "high": "2", "low": "1", "close": "2",
             "volume": "10"},
            {"act_symbol": "XYZ", "date": "2025-01-06",
             "open": "x", "high": "2", "low": "1", "close": "2",
             "volume": "10"},
        ]

        def loader(sql, ref):
            payload = (
                [{"n": str(len(rows))}] if "count" in sql else rows
            )
            return json.dumps({
                "rows": payload,
                "query_execution_status": "Success",
                "repository_owner": "post-no-preference",
                "repository_name": "stocks",
                "sql_query": sql, "commit_ref": ref,
            }).encode()

        out = io.StringIO()
        with redirect_stdout(out):
            summary = dolt.ingest(
                "ohlcv", "2025-01-06", "2025-01-06", "master",
                loader=loader, store=lambda *a, **k: None,
            )
        records = assert_reject_contract(self, summary)
        self.assertEqual(summary["rejected"], 2)
        self.assertEqual(records[0], {
            "source": "dolt", "record": "2025-01-06",
            "field": "act_symbol", "reason": "invalid symbol",
        })
        self.assertEqual(records[1]["record"], "XYZ:2025-01-06")
        self.assertNotIn("bad symbol", out.getvalue())

    def test_twelvedata_reject_fields_and_collect_print(self):
        fields = twelvedata.reject_fields(
            [("2025-01-03", "invalid or incomplete OHLCV")]
        )
        records = assert_reject_contract(self, fields)
        self.assertEqual(records, [{
            "source": "twelvedata", "record": "2025-01-03",
            "field": None, "reason": "invalid or incomplete OHLCV",
        }])
        payload = {
            "meta": {"symbol": "ABC", "interval": "1day"},
            "values": [
                {"datetime": "2025-01-02", "open": "1",
                 "high": "2", "low": "1", "close": "2",
                 "volume": "10"},
                {"datetime": "2025-01-03", "open": "x",
                 "high": "2", "low": "1", "close": "2",
                 "volume": "10"},
            ],
        }
        out = io.StringIO()
        with redirect_stdout(out):
            result = twelvedata.collect(
                ["ABC"], store=lambda *a: None,
                fetch_fn=lambda url, key: json.dumps(payload).encode(),
                sleep=lambda s: None,
                env={"TWELVE_DATA_API_KEY": "test-key"},
            )
        self.assertEqual(result, [("ABC", 1, 1)])
        printed = json.loads(out.getvalue().strip())
        assert_reject_contract(self, printed)
        self.assertEqual(
            printed["reject_records"][0]["source"], "twelvedata"
        )


class PeersRouteIndexTests(DbBase):
    def test_bundle_peers_from_sic_index(self):
        self.seed_directories()
        ingest.save(
            "submissions", "0000000001",
            "https://data.sec.gov/submissions/CIK0000000001.json",
            json.dumps({
                "cik": 1, "name": "Example Corp", "sic": "7372",
                "sicDescription": "Software", "tickers": ["ABC"],
                "exchanges": ["Nasdaq"], "fiscalYearEnd": "1231",
                "formerNames": [],
                "filings": {
                    "recent": {
                        "accessionNumber": ["0000000001-25-000001"],
                        "form": ["10-K"],
                        "filingDate": ["2025-02-01"],
                        "acceptanceDateTime": [
                            "2025-02-01T12:00:00.000Z"],
                        "primaryDocument": ["doc.htm"],
                        "reportDate": ["2024-12-31"],
                    },
                    "files": [],
                },
            }).encode(),
        )
        zip_path = self.tmp / "submissions.zip"
        with zipfile.ZipFile(zip_path, "w") as zf:
            zf.writestr("CIK0000000009.json", json.dumps({
                "cik": 9, "name": "Peer Corp", "sic": "7372",
                "sicDescription": "Software", "tickers": ["PEER"],
                "exchanges": ["Nasdaq"],
                "filings": {"recent": {}, "files": []},
            }))
        sic_index.ingest_bulk_submissions_zip(zip_path, ingest.DB)
        original = api.peers_universe.find_same_sic_peers
        with mock.patch.object(
            api.peers_universe, "find_same_sic_peers",
            wraps=original,
        ) as lookup:
            response = self.client.get("/v1/companies/1/bundle")
        self.assertEqual(response.status_code, 200, response.text)
        lookup.assert_called_once_with(
            cik="0000000001", limit=api.PEERS_CANDIDATE_LIMIT
        )
        peers = response.json()["sections"]["sector_industry"][
            "data"]["peers_inputs"]
        self.assertEqual(peers["candidate_source"], "sic_index")
        self.assertEqual(
            peers["same_industry_candidate_source"], "sic_index"
        )
        self.assertEqual(peers["same_industry_candidate_count"], 1)
        self.assertEqual(peers["same_industry_candidates_returned"], 1)
        self.assertFalse(peers["same_industry_candidates_truncated"])
        candidate = peers["same_industry_candidates"][0]
        self.assertEqual(candidate["cik"], "0000000009")
        self.assertEqual(candidate["tickers"], ["PEER"])
        self.assertTrue(candidate["in_directory"])
        self.assertEqual(candidate["directory_tickers"], ["PEER"])
        self.assertEqual(candidate["industry_code"], "7372")
        universe_block = peers["candidate_universe"]
        self.assertEqual(universe_block["candidate_source"], "sic_index")
        self.assertEqual(universe_block["sic_index_company_count"], 1)
        self.assertEqual(universe_block["stored_submissions_count"], 1)


class CliPeersExemptionTests(unittest.TestCase):
    def _main(self, argv, env):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(config, "load_dotenv",
                                  return_value=[]), \
                mock.patch.object(cli.subprocess, "run") as run, \
                redirect_stdout(out), redirect_stderr(err):
            run.return_value.returncode = 0
            run.return_value.stdout = ""
            code = cli.main(argv)
        return code, err.getvalue(), run

    def test_local_bulk_zip_and_lookup_need_no_agent(self):
        for extra in (
            ["--bulk-zip", "submissions.zip"],
            ["--bulk-zip=submissions.zip"],
            ["--lookup-cik", "1"],
            ["--lookup-symbol=ABC"],
        ):
            code, _err, run = self._main(
                ["collect", "--source", "peers", *extra], {}
            )
            self.assertEqual(code, 0, extra)
            self.assertEqual(run.call_args[0][0][3:], extra)

    def test_download_bulk_zip_still_needs_agent(self):
        code, err, run = self._main(
            ["collect", "--source", "peers",
             "--bulk-zip", "submissions.zip", "--download-bulk-zip"],
            {},
        )
        self.assertEqual(code, 2)
        self.assertIn("DATA_USER_AGENT", err)
        run.assert_not_called()


class DownloadCapTests(unittest.TestCase):
    def _download(self, url):
        with mock.patch.dict(
            os.environ, {"DATA_USER_AGENT": AGENT}
        ), mock.patch.object(ingest.time, "sleep"), \
                mock.patch.object(ingest.subprocess, "run") as run:
            run.return_value.returncode = 0
            run.return_value.stdout = b"payload"
            run.return_value.stderr = b""
            self.assertEqual(ingest.download(url), b"payload")
        command = run.call_args[0][0]
        return command[command.index("--max-filesize") + 1]

    def test_exact_bulk_url_gets_2gib_cap(self):
        self.assertEqual(
            self._download(ingest.BULK_SUBMISSIONS_URL),
            str(2 * 1024 * 1024 * 1024),
        )
        self.assertEqual(
            ingest.BULK_SUBMISSIONS_URL,
            "https://www.sec.gov/Archives/edgar/daily-index/"
            "bulkdata/submissions.zip",
        )

    def test_all_other_urls_keep_64mib_cap(self):
        for url in (
            "https://www.sec.gov/files/company_tickers_exchange.json",
            ingest.BULK_SUBMISSIONS_URL + "?download=1",
            "https://data.sec.gov/Archives/edgar/daily-index/"
            "bulkdata/submissions.zip",
            "https://www.sec.gov/Archives/edgar/daily-index/"
            "bulkdata/submissions.zip/extra",
            "https://www.sec.gov/archives/edgar/daily-index/"
            "bulkdata/submissions.zip",
        ):
            self.assertEqual(
                self._download(url), str(64 * 1024 * 1024), url
            )


if __name__ == "__main__":
    unittest.main()
