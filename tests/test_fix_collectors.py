"""Regression tests for collector/parser hardening (slice C)."""

import io
import json
import os
import tempfile
import unittest
import warnings
import zipfile
from datetime import date
from pathlib import Path
from unittest.mock import patch

from us_equity_data_api.collectors import archive as backfill
from us_equity_data_api.collectors import feeds as collect
from us_equity_data_api.collectors import dolt
from us_equity_data_api.collectors import massive as grouped
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors import issuer
from us_equity_data_api.collectors import previous_session
from us_equity_data_api import refresh
from us_equity_data_api.collectors import universe
from us_equity_data_api.collectors.gaps import write_gap_csv
from us_equity_data_api.collectors.sources import parse_extra
from us_equity_data_api.collectors.universe import csv_safe, write_csv


def bls(series_id):
    return json.dumps(
        {
            "status": "REQUEST_SUCCEEDED",
            "Results": {
                "series": [
                    {
                        "seriesID": series_id,
                        "data": [
                            {
                                "year": "2025",
                                "period": "M01",
                                "periodName": "January",
                                "value": "315.0",
                            }
                        ],
                    }
                ]
            },
        }
    ).encode()


class SourcesFixes(unittest.TestCase):
    def test_bls_series_equality(self):
        self.assertEqual(parse_extra("macro", "cpi", bls("CUUR0000SA0"))[0]["series"], "CUUR0000SA0")
        for wrong in ("SA0", "CUUR0000SA0X", "cuur0000sa0", ""):
            with self.assertRaises(ValueError):
                parse_extra("macro", "cpi", bls(wrong))

    def test_fed_javascript_and_foreign_url_rejected(self):
        for link in (
            "javascript:alert(1)",
            "data:text/html,x",
            "https://evil.example/x",
            "http://www.federalreserve.gov/x",
        ):
            raw = (
                f"<rss><channel><item><title>T</title><link>{link}</link>"
                "</item></channel></rss>"
            ).encode()
            with self.assertRaises(ValueError, msg=link):
                parse_extra("news", "fed", raw)

    def test_signals_javascript_url_rejected(self):
        record = {
            "id": "1",
            "headline": "test",
            "published_at": "2025-01-01T00:00:00Z",
            "source": "demo",
            "url": "javascript:alert(1)",
            "tags": ["company:abc"],
        }
        with self.assertRaises(ValueError):
            parse_extra("signals", "ABC", json.dumps({"items": [record]}).encode())

    def test_csv_extra_column_rejected(self):
        bars = (
            b"symbol,currency,date,open,high,low,close,volume,extra\n"
            b"ABC,USD,2025-01-02,1,2,1,2,10,x\n"
        )
        with self.assertRaises(ValueError):
            parse_extra("prices", "ABC", bars)
        bars_row_extra = (
            b"symbol,currency,date,open,high,low,close,volume\n"
            b"ABC,USD,2025-01-02,1,2,1,2,10,999\n"
        )
        with self.assertRaises(ValueError):
            parse_extra("prices", "ABC", bars_row_extra)
        actions = b"symbol,ex_date,type,value,note\nABC,2025-01-02,split,2,x\n"
        with self.assertRaises(ValueError):
            parse_extra("actions", "ABC", actions)

    def test_actions_duplicate_and_far_future_rejected(self):
        dup = (
            b"symbol,ex_date,type,value\n"
            b"ABC,2025-01-02,split,2\nABC,2025-01-02,split,3\n"
        )
        with self.assertRaises(ValueError):
            parse_extra("actions", "ABC", dup)
        future = b"symbol,ex_date,type,value\nABC,2999-01-02,split,2\n"
        with self.assertRaises(ValueError):
            parse_extra("actions", "ABC", future)

    def test_insider_owners_once_and_cik_identity(self):
        transactions = "".join(
            "<nonDerivativeTransaction>"
            "<securityTitle><value>Common</value></securityTitle>"
            f"<transactionDate><value>2025-01-{(i % 28) + 1:02d}</value></transactionDate>"
            "<transactionCoding><transactionCode>P</transactionCode></transactionCoding>"
            "<transactionAmounts>"
            f"<transactionShares><value>{i + 1}</value></transactionShares>"
            "<transactionPricePerShare><value>10</value></transactionPricePerShare>"
            "<transactionAcquiredDisposedCode><value>A</value>"
            "</transactionAcquiredDisposedCode></transactionAmounts>"
            "</nonDerivativeTransaction>"
            for i in range(2000)
        )
        raw = (
            "<ownershipDocument><issuer><issuerCik>0000000001</issuerCik>"
            "<issuerTradingSymbol>ABC</issuerTradingSymbol></issuer>"
            "<reportingOwner><reportingOwnerId>"
            "<rptOwnerName>Owner One</rptOwnerName></reportingOwnerId>"
            "</reportingOwner>" + transactions + "</ownershipDocument>"
        ).encode()
        rows = parse_extra(
            "insiders", "0000000001-0000000001-25-000001", raw
        )
        self.assertEqual(len(rows), 2000)
        self.assertTrue(all(r["owners"] == ["Owner One"] for r in rows))
        rows[0]["owners"].append("mutated")
        self.assertEqual(rows[1]["owners"], ["Owner One"])
        with self.assertRaises(ValueError):
            parse_extra("insiders", "0000000002-0000000002-25-000001", raw)

    def test_holdings_unknown_leaf_dropped_and_no_nested_retraversal(self):
        raw = (
            "<informationTable><infoTable>"
            "<nameOfIssuer>Example</nameOfIssuer><cusip>037833100</cusip>"
            "<value>100</value><evilLeaf>drop me</evilLeaf>"
            "<infoTable><cusip>999999999</cusip>"
            "<nameOfIssuer>Nested</nameOfIssuer></infoTable>"
            "<shrsOrPrnAmt><sshPrnamt>10</sshPrnamt>"
            "<sshPrnamtType>SH</sshPrnamtType></shrsOrPrnAmt>"
            "</infoTable></informationTable>"
        ).encode()
        rows = parse_extra("holdings", "0000000001-0000000001-25-000001", raw)
        self.assertEqual(len(rows), 1)
        self.assertNotIn("evilLeaf", rows[0])
        self.assertEqual(rows[0]["cusip"], "037833100")
        self.assertEqual(rows[0]["sshPrnamt"], "10")

    def test_holdings_bad_currency_and_duplicate_rejected(self):
        entry = (
            "<infoTable><nameOfIssuer>Example</nameOfIssuer>"
            "<cusip>037833100</cusip><currency>US</currency></infoTable>"
        )
        with self.assertRaises(ValueError):
            parse_extra(
                "holdings", "1",
                f"<informationTable>{entry}</informationTable>".encode(),
            )
        good = entry.replace("<currency>US</currency>", "")
        with self.assertRaises(ValueError):
            parse_extra(
                "holdings", "1",
                f"<informationTable>{good}{good}</informationTable>".encode(),
            )

    def test_listings_formula_symbol_rejected(self):
        raw = (
            b"Symbol|Security Name|Test Issue|ETF\n"
            b"=cmd|Evil|N|N\nFile Creation Time: 1231202517:00"
        )
        from us_equity_data_api.collectors.sources import listings

        with self.assertRaises(ValueError):
            listings(raw)


class CsvEscaping(unittest.TestCase):
    def test_universe_and_gaps_escaping(self):
        for value in ("=x", " +x", "\t-x", "\r@x", "|x", "%x"):
            self.assertEqual(csv_safe(value), "'" + value)
        out = io.StringIO()
        write_csv([{"symbol": " =cmd", "venue": "Q"}], out)
        self.assertIn("' =cmd", out.getvalue())
        out = io.StringIO()
        write_gap_csv([{"symbol": "\t+cmd", "venue": "Q"}], out)
        self.assertIn("'\t+cmd", out.getvalue())


class CollectFixes(unittest.TestCase):
    def test_file_size_cap_and_fifo_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "big.csv"
            path.write_bytes(b"x" * 100)
            with self.assertRaises(ValueError):
                collect.read_local_file(path, cap=10)
            self.assertEqual(len(collect.read_local_file(path, cap=100)), 100)
            fifo = Path(tmp) / "pipe"
            os.mkfifo(fifo)
            with self.assertRaises(ValueError):
                collect.read_local_file(fifo, cap=100)

    def test_one_bad_filing_does_not_abort_later(self):
        table = {
            "filings": {
                "recent": {
                    "form": ["4", "4"],
                    "accessionNumber": [
                        "0000000001-25-000001",
                        "0000000001-25-000002",
                    ],
                    "primaryDocument": ["bad name.xml", "good.xml"],
                }
            }
        }
        fetched = []

        def fake_fetch(kind, key, url):
            if kind == "submissions":
                return table
            fetched.append((kind, key, url))
            return []

        with patch.object(collect, "fetch", fake_fetch):
            with self.assertRaises(SystemExit):
                collect.filings("0000000001", "insiders", 1)
        self.assertEqual(len(fetched), 1)
        self.assertIn("25-000002", fetched[0][1])


class DoltFixes(unittest.TestCase):
    def _loader(self, rows):
        def load(sql, ref):
            payload = {
                "query_execution_status": "Success",
                "repository_owner": "post-no-preference",
                "repository_name": "stocks",
                "sql_query": sql,
                "commit_ref": ref,
                "rows": [{"n": str(len(rows))}] if "count" in sql else rows,
            }
            return json.dumps(payload).encode()

        return load

    def test_commit_stored_as_ref_and_revision(self):
        commit = "a" * 32
        rows = [
            {
                "act_symbol": "ABC",
                "date": "2025-01-06",
                "open": "1",
                "high": "2",
                "low": "1",
                "close": "2",
                "volume": "10",
            },
            {
                "act_symbol": "=evil",
                "date": "2025-01-06",
                "open": "1",
                "high": "2",
                "low": "1",
                "close": "2",
                "volume": "10",
            },
        ]
        captured = {}

        def store(*args, **kwargs):
            captured["args"] = args
            captured["kwargs"] = kwargs

        dolt.ingest(
            "ohlcv", "2025-01-06", "2025-01-06", "master",
            loader=self._loader(rows), store=store, commit=commit,
        )
        bundle = json.loads(captured["args"][4])
        self.assertEqual(bundle["ref"], commit)
        self.assertEqual(bundle["requested_ref"], "master")
        self.assertEqual(captured["kwargs"]["source_revision"], commit)
        # Invalid-symbol row is quarantined, not stored.
        self.assertEqual(len(captured["args"][5]), 1)
        self.assertEqual(len(captured["args"][6]), 1)


class GroupedFixes(unittest.TestCase):
    def _run_sync(self, pages_by_path):
        calls = []

        def fake_get(url, token):
            for marker, payload in pages_by_path.items():
                if marker in url:
                    if isinstance(payload, list):
                        return json.dumps(payload.pop(0)).encode()
                    return json.dumps(payload).encode()
            raise AssertionError(url)

        def fake_put(*args, **kwargs):
            calls.append((args, kwargs))

        env = {
            "MASSIVE_API_KEY": "test",
            "MASSIVE_AUTHORIZED": "yes",
            "DATA_LOCK_HELD": "1",
        }
        with (
            patch.dict(os.environ, env),
            patch.object(grouped, "get", fake_get),
            patch.object(grouped, "put", fake_put),
            patch.object(grouped.time, "sleep", lambda *_: None),
        ):
            grouped.sync(date(2025, 1, 6), date(2025, 1, 6))
        return calls

    def _prices_page(self):
        return {
            "status": "OK",
            "adjusted": False,
            "resultsCount": 1,
            "results": [
                {"T": "ABC", "o": 1, "h": 2, "l": 1, "c": 2, "v": 10}
            ],
        }

    def _split(self, ident):
        return {
            "id": str(ident),
            "ticker": "ABC",
            "execution_date": "2025-01-06",
            "split_to": 2,
            "split_from": 1,
        }

    def test_full_page_without_next_is_incomplete(self):
        calls = self._run_sync(
            {
                "grouped": self._prices_page(),
                "splits": {
                    "status": "OK",
                    "results": [self._split(i) for i in range(100)],
                },
                "dividends": {"status": "OK", "results": []},
            }
        )
        by_kind = {args[1]: kwargs for args, kwargs in calls}
        self.assertEqual(by_kind["splits"].get("complete"), False)
        self.assertNotIn("complete", by_kind["prices"])

    def test_count_total_marks_complete_or_incomplete(self):
        calls = self._run_sync(
            {
                "grouped": self._prices_page(),
                "splits": {
                    "status": "OK",
                    "count": 100,
                    "results": [self._split(i) for i in range(100)],
                },
                "dividends": {
                    "status": "OK",
                    "count": 5,
                    "results": [],
                },
            }
        )
        by_kind = {args[1]: kwargs for args, kwargs in calls}
        self.assertNotIn("complete", by_kind["splits"])
        self.assertEqual(by_kind["dividends"].get("complete"), False)

    def test_cross_page_duplicate_rejected(self):
        page1 = {
            "status": "OK",
            "results": [self._split(1)],
            "next_url": (
                "https://api.massive.com/stocks/v1/splits"
                "?execution_date=2025-01-06&limit=100&cursor=abc"
            ),
        }
        page2 = {"status": "OK", "results": [self._split(1)]}
        with self.assertRaises(ValueError):
            self._run_sync(
                {
                    "grouped": self._prices_page(),
                    "splits": [page1, page2],
                    "dividends": {"status": "OK", "results": []},
                }
            )

    def test_next_url_query_allowlist(self):
        page1 = {
            "status": "OK",
            "results": [self._split(1)],
            "next_url": (
                "https://api.massive.com/stocks/v1/splits"
                "?execution_date=2025-01-06&apiKey=secret"
            ),
        }
        with self.assertRaises(ValueError):
            self._run_sync(
                {
                    "grouped": self._prices_page(),
                    "splits": [page1],
                    "dividends": {"status": "OK", "results": []},
                }
            )


class BackfillFixes(unittest.TestCase):
    def test_duplicate_entries_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "dup.zip"
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                with zipfile.ZipFile(path, "w") as z:
                    z.writestr("market-data-main/index.json", "{}")
                    z.writestr("market-data-main/index.json", "{}")
            with self.assertRaises(ValueError):
                backfill.scan([2025], str(path))

    def test_oversize_zip_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "big.zip"
            path.write_bytes(b"x" * 100)
            with patch.object(backfill, "MAX_ZIP", 10):
                with self.assertRaises(ValueError):
                    backfill.scan([2025], str(path))


class RefreshFixes(unittest.TestCase):
    def test_env_option_injection_rejected(self):
        for env in (
            {"SYMBOLS": "--help"},
            {"SYMBOLS": "-rf"},
            {"ISSUER_CIKS": "--directory"},
            {"MANAGER_CIKS": "-1"},
            {"NEWS_SYMBOLS": "--x"},
            {"ARCHIVE_SYMBOLS": "-rf"},
            {"FINRA_SESSION": "--help"},
        ):
            with self.assertRaises(ValueError, msg=str(env)):
                refresh.build_jobs(env, today=date(2025, 1, 6))

    def test_valid_jobs_use_separator(self):
        jobs = refresh.build_jobs(
            {"SYMBOLS": "AAPL", "ISSUER_CIKS": "320193"},
            today=date(2025, 1, 6),
        )
        self.assertIn(["-m", "us_equity_data_api.collectors.sec", "--directory", "--", "AAPL"], jobs)
        self.assertIn(["-m", "us_equity_data_api.collectors.feeds", "insiders", "--", "320193"], jobs)

    def test_writer_lock_excludes_second_writer(self):
        with tempfile.TemporaryDirectory() as tmp:
            with (
                patch.object(ingest, "DB", Path(tmp) / "test.db"),
                patch.dict(os.environ, {}, clear=False),
            ):
                os.environ.pop("DATA_LOCK_HELD", None)
                with refresh.writer_lock():
                    with self.assertRaises(SystemExit):
                        with refresh.writer_lock():
                            pass


class UniverseFixes(unittest.TestCase):
    def test_massive_gate_and_provider_allowlist(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(PermissionError):
                universe.audit("2025-01-06", "massive")
        with self.assertRaises(ValueError):
            universe.audit("2025-01-06", "evil")


class IssuerFixes(unittest.TestCase):
    def test_duplicate_action_date_rejected(self):
        row = (
            '<tr><td data-heading="Declared">January 2, 2025</td>'
            "<td>February 3, 2025</td><td>February 10, 2025</td>"
            "<td>$0.25</td><td>Cash</td></tr>"
        )
        raw = f"<html><body><table>{row}{row}</table></body></html>".encode()
        with self.assertRaises(ValueError):
            issuer.apple(raw, store=lambda *a: None)


class PreviousSessionFixes(unittest.TestCase):
    def _folder(self, tmp):
        folder = Path(tmp)
        (folder / "gap-summary.json").write_text(
            json.dumps({"session": "2025-01-07", "unpriced": 2})
        )
        (folder / "gap-evidence.csv").write_text(
            "symbol,positive_volume_observed\nABC,True\nXYZ,False\n"
        )
        return folder

    def _loader(self, expected, returned):
        def load(sql, ref):
            rows = (
                [{"n": str(expected)}]
                if "count" in sql
                else [
                    {"act_symbol": s, "date": "2025-01-06"}
                    for s in returned
                ]
            )
            return json.dumps(
                {
                    "query_execution_status": "Success",
                    "repository_owner": "post-no-preference",
                    "repository_name": "stocks",
                    "sql_query": sql,
                    "commit_ref": ref,
                    "rows": rows,
                }
            ).encode()

        return load

    def test_truncation_detected_by_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = self._folder(tmp)
            with self.assertRaises(ValueError):
                previous_session.compare(
                    date(2025, 1, 7),
                    date(2025, 1, 6),
                    folder,
                    loader=self._loader(2, ["ABC"]),
                )

    def test_output_replaces_symlink_not_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = self._folder(tmp)
            target = folder / "target.json"
            target.write_text("original")
            (folder / "prior-session.json").symlink_to(target)
            result = previous_session.compare(
                date(2025, 1, 7),
                date(2025, 1, 6),
                folder,
                loader=self._loader(1, ["ABC"]),
            )
            self.assertEqual(result["prior_bar_present"], 1)
            self.assertEqual(target.read_text(), "original")
            self.assertFalse((folder / "prior-session.json").is_symlink())


if __name__ == "__main__":
    unittest.main()
