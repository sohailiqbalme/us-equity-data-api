"""Round 4 contract: corporate-action completeness marking and
standardized reject records {source, record, field, reason}.

Synthetic fixtures only; no network. Empty corporate actions from
a collected source are complete with a stated empty reason;
not-collected and partial-failure markings agree across the
corporate-actions endpoint, the bundle section and the bundle
incomplete_sections list. Reject records are exact-shape at the
API and collector-CLI boundaries, with reject_reasons /
reject_reason_counts counted from the records (legacy aggregated
reject_reason_records kept consistent for back-compat).
"""

import io
import json
import os
import tempfile
import unittest
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient

import us_equity_data_api.api.routes as api
from us_equity_data_api import cli
from us_equity_data_api.api import provenance
from us_equity_data_api.api.routes import app
from us_equity_data_api.collectors import market
from us_equity_data_api.collectors import sec as ingest

KEY = "test-only-key-0123456789abcdefxyz"
ARCHIVE_ACTIONS_URL = (
    "https://securities-js.github.io/market-data/us/symbol/"
    "ABC/events.json"
)
DOLT_URL = (
    "https://www.dolthub.com/api/v1alpha1/"
    "post-no-preference/stocks/master"
)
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
    """Exact records; reasons/counts/legacy counted from them."""
    records = fields["reject_records"]
    for record in records:
        case.assertEqual(
            set(record), {"source", "record", "field", "reason"}
        )
        case.assertIsInstance(record["reason"], str)
        case.assertTrue(record["reason"])
        for key in ("source", "record", "field"):
            case.assertTrue(
                record[key] is None
                or isinstance(record[key], str),
                (key, record),
            )
    counts = dict(Counter(r["reason"] for r in records))
    case.assertEqual(fields["reject_reason_counts"], counts)
    case.assertEqual(fields["reject_reasons"], sorted(counts))
    case.assertEqual(
        [(r["code"], r["count"])
         for r in fields["reject_reason_records"]],
        sorted(counts.items()),
    )
    return records


class RejectRecordContractTest(unittest.TestCase):
    def test_schema_constant_exact_shape(self):
        schema = provenance.REJECT_RECORD_SCHEMA
        self.assertEqual(
            set(schema["required"]),
            {"source", "record", "field", "reason"},
        )
        self.assertFalse(schema["additionalProperties"])
        self.assertEqual(
            set(schema["properties"]),
            {"source", "record", "field", "reason"},
        )
        self.assertIn("reject_records", provenance.REJECT_FIELDS_SCHEMA)

    def test_legacy_shapes_normalized_counts_match(self):
        fields = provenance.standardize_reject_fields(
            records=[
                "bad_date",
                {"reason": "invalid_row"},
                {"code": "invalid_row", "count": 2,
                 "example": "row:3", "field": "symbol"},
                ("duplicate day", 2),
                (7, "invalid_fund_cik"),
                ("archive", "2025-01-02", "close", "invalid_ohlcv"),
            ],
            source_hint="funds",
        )
        records = assert_reject_contract(self, fields)
        self.assertEqual(len(records), 8)
        self.assertEqual(fields["reject_reason_counts"], {
            "bad_date": 1, "duplicate day": 2,
            "invalid_fund_cik": 1, "invalid_ohlcv": 1,
            "invalid_row": 3,
        })
        by_reason = {}
        for record in records:
            by_reason.setdefault(record["reason"], []).append(record)
        # Aggregated example/field seed only the first record;
        # the rest state unknown instead of copying the locator.
        self.assertEqual(
            by_reason["invalid_row"][1]["record"], "row:3")
        self.assertEqual(
            by_reason["invalid_row"][1]["field"], "symbol")
        self.assertIsNone(by_reason["invalid_row"][2]["record"])
        self.assertEqual(
            by_reason["invalid_fund_cik"][0]["record"], "row:7")
        self.assertEqual(
            by_reason["invalid_ohlcv"][0]["source"], "archive")
        self.assertEqual(by_reason["bad_date"][0]["source"], "funds")

    def test_counts_surface_and_remainder(self):
        fields = provenance.standardize_reject_fields({
            "provider": "archive",
            "reject_reasons": ["invalid_row"],
            "reject_reason_counts": {"invalid_row": 4},
            "reject_reason_records": [
                {"code": "invalid_row", "count": 4,
                 "example": "2025-01-02", "field": "close"}],
            "rejected": 5,
        })
        records = assert_reject_contract(self, fields)
        self.assertEqual(len(records), 5)
        self.assertEqual(records[0]["source"], "archive")
        self.assertEqual(records[0]["record"], "2025-01-02")
        self.assertEqual(records[-1]["reason"], "reason_not_recorded")
        self.assertIsNone(records[-1]["record"])

    def test_secret_like_values_never_leaked_long_token_truncated(self):
        fields = provenance.standardize_reject_fields(
            records=[
                {"reason": "invalid_row",
                 "example": "Bearer abc123secretpayload",
                 "field": "x; DROP TABLE"},
                {"reason": "token=abc123secretpayload",
                 "example": "https://example.org/?key=abc123"},
                {"reason": "invalid_row",
                 "example": "A" * 200, "field": "f" * 100},
            ],
            source_hint="https://example.org/?key=abc123secretpayload",
        )
        records = assert_reject_contract(self, fields)
        text = json.dumps(fields)
        self.assertNotIn("abc123", text)
        self.assertNotIn("Bearer", text)
        self.assertNotIn("DROP", text)
        self.assertIsNone(records[0]["record"])
        self.assertIsNone(records[0]["field"])
        self.assertEqual(records[1]["reason"], "reason_not_recorded")
        self.assertEqual(len(records[2]["record"]), 80)
        self.assertEqual(len(records[2]["field"]), 64)

    def test_merge_preserves_per_record_source(self):
        merged = provenance.merge_reject_fields([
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

    def test_cli_dict_and_output_normalized(self):
        collector_dict = {
            "provider": "archive", "rejected": 3,
            "reject_reasons": ["invalid_row"],
            "reject_reason_counts": {"invalid_row": 2},
            "rejects": [{"reason": "bad_date", "example": "row:9"}],
        }
        normalized = cli.normalize_reject_dict(collector_dict)
        # rejects list rewritten to exact records; fields counted
        # from the stated records, consistent everywhere.
        for record in normalized["rejects"]:
            self.assertEqual(
                set(record),
                {"source", "record", "field", "reason"},
            )
        assert_reject_contract(self, normalized)
        self.assertEqual(
            normalized["reject_reason_counts"],
            {"bad_date": 1, "invalid_row": 2})
        # Original dict untouched.
        self.assertNotIn("reject_records", collector_dict)

        text = (
            "archive actions ABC 0\n"
            + json.dumps({
                "rejected": 2,
                "reject_reasons": ["invalid_row", "invalid_row"],
            }, indent=2)
            + "\ndone\n"
        )
        out = cli.normalize_collector_output(text, source="archive")
        self.assertTrue(out.startswith("archive actions ABC 0\n"))
        self.assertTrue(out.endswith("\ndone\n"))
        body = json.loads(out[out.index("{"):out.rindex("}") + 1])
        records = assert_reject_contract(self, body)
        self.assertEqual([r["source"] for r in records],
                         ["archive", "archive"])
        # Plain output without reject fields passes through verbatim.
        plain = "archive prices ABC-2025 10\n"
        self.assertEqual(
            cli.normalize_collector_output(plain), plain)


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
        self.seed_company()

    def seed_company(self):
        ingest.save(
            "directory", "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            b'{"fields":["cik","ticker","name","exchange"],'
            b'"data":[[1,"ABC","Example Corp","Nasdaq"]]}',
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
        table = {
            "accessionNumber": ["0000000001-25-000001"],
            "form": ["10-K"],
            "filingDate": ["2025-02-01"],
            "acceptanceDateTime": ["2025-02-01T12:00:00.000Z"],
            "primaryDocument": ["abc-10k.htm"],
            "reportDate": ["2024-12-31"],
        }
        ingest.save(
            "submissions", "0000000001",
            "https://data.sec.gov/submissions/CIK0000000001.json",
            json.dumps({
                "cik": 1, "name": "Example Corp", "sic": "7372",
                "sicDescription": "Software", "tickers": ["ABC"],
                "exchanges": ["Nasdaq"], "fiscalYearEnd": "1231",
                "formerNames": [],
                "filings": {"recent": table, "files": []},
            }).encode(),
        )
        ingest.save(
            "facts", "0000000001",
            "https://data.sec.gov/api/xbrl/companyfacts/"
            "CIK0000000001.json",
            json.dumps({
                "cik": 1, "entityName": "Example Corp",
                "facts": {"us-gaap": {"Assets": {"units": {"USD": [
                    {"val": 10, "end": "2024-12-31",
                     "filed": "2025-02-01",
                     "accn": "0000000001-25-000001"}]}}}},
            }).encode(),
        )
        market.ensure_schema().close()

    def put(self, *args, **kwargs):
        with redirect_stdout(io.StringIO()):
            return market.put(*args, **kwargs)

    def bundle_section(self, query=""):
        body = self.client.get(
            "/v1/companies/1/bundle" + query).json()
        return body, body["sections"]["corporate_actions"]


class CorporateActionMarkingTest(DbBase):
    def test_empty_collected_complete_endpoint_and_bundle(self):
        self.put(
            "archive", "actions", "ABC", ARCHIVE_ACTIONS_URL,
            b'{"dividends":[],"splits":[]}', [],
        )
        response = self.client.get(
            "/v1/stocks/ABC/corporate-actions?provider=archive")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["data"], [])
        self.assertEqual(body["total"], 0)
        self.assertTrue(body["complete"])
        self.assertTrue(body["completeness"]["complete"])
        self.assertIsNone(body["missing_reason"])
        self.assertEqual(
            body["empty_reason"], "no_actions_reported_by_source")
        for kind in ("splits", "dividends"):
            entry = body["action_type_completeness"][kind]
            self.assertTrue(entry["complete"], kind)
            self.assertEqual(entry["status"], "complete", kind)
            self.assertEqual(entry["count"], 0, kind)
            self.assertEqual(
                entry["empty_reason"],
                f"no_{kind}_reported_by_source", kind)
        self.assertEqual(body["incomplete_partitions"], [])
        assert_reject_contract(self, body)

        cik_body = self.client.get(
            "/v1/companies/1/corporate-actions?provider=archive"
        ).json()
        self.assertTrue(cik_body["complete"])
        self.assertEqual(
            cik_body["empty_reason"],
            "no_actions_reported_by_source")

        bundle, section = self.bundle_section("?provider=archive")
        self.assertTrue(section["complete"])
        self.assertTrue(section["completeness"]["complete"])
        self.assertEqual(section["section_status"], "complete")
        self.assertIsNone(section["missing_reason"])
        self.assertNotIn(
            "corporate_actions", bundle["incomplete_sections"])
        data = section["data"]
        self.assertEqual(
            data["empty_reason"], "no_actions_reported_by_source")
        self.assertIn(
            "no_actions_reported_by_source", section["gap_reasons"])
        entries = data["by_symbol_provider"]
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["count"], 0)
        self.assertTrue(entries[0]["collected"])
        self.assertTrue(entries[0]["complete"])
        for kind in ("splits", "dividends"):
            self.assertTrue(
                data["action_type_completeness"][kind]["complete"],
                kind,
            )

    def test_not_collected_incomplete_bundle_endpoint_404(self):
        response = self.client.get(
            "/v1/stocks/ABC/corporate-actions?provider=archive")
        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.json()["detail"], "NO_OBSERVATIONS")

        bundle, section = self.bundle_section("?provider=archive")
        self.assertFalse(section["complete"])
        self.assertFalse(section["completeness"]["complete"])
        self.assertEqual(section["section_status"], "unavailable")
        self.assertEqual(
            section["missing_reason"],
            "no_corporate_action_observations_for_tickers")
        self.assertIn(
            "splits_not_collected", section["missing_reasons"])
        self.assertIn(
            "dividends_not_collected", section["missing_reasons"])
        self.assertIn(
            "corporate_actions", bundle["incomplete_sections"])
        for kind in ("splits", "dividends"):
            entry = section["data"]["action_type_completeness"][kind]
            self.assertFalse(entry["complete"], kind)
            self.assertEqual(entry["status"], "not_collected", kind)
            self.assertIsNone(entry["empty_reason"], kind)

    def test_splits_only_dividends_not_collected(self):
        row = {
            "symbol": "ABC", "date": "2025-01-15", "type": "split",
            "numerator": "2", "denominator": "1",
            "date_basis": "ex_date",
        }
        self.put(
            "dolt", "splits", "2025-01", DOLT_URL,
            b'{"pages":[]}', [row],
        )
        url = (
            "/v1/stocks/ABC/corporate-actions?provider=dolt"
            "&start=2025-01-01&end=2025-01-31"
        )
        # Missing coverage serves flagged, not 409: only a
        # certified incomplete partition withholds rows.
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertFalse(body["complete"])
        self.assertEqual(body["total"], 1)
        self.assertEqual(
            body["missing_reason"], "dividends_not_collected")
        splits = body["action_type_completeness"]["splits"]
        dividends = body["action_type_completeness"]["dividends"]
        self.assertTrue(splits["complete"])
        self.assertEqual(splits["count"], 1)
        self.assertFalse(dividends["complete"])
        self.assertEqual(dividends["status"], "not_collected")

        bundle, section = self.bundle_section("?provider=dolt")
        self.assertFalse(section["complete"])
        self.assertIn(
            "corporate_actions", bundle["incomplete_sections"])
        self.assertIn(
            "dividends_not_collected", section["missing_reasons"])
        types = section["data"]["action_type_completeness"]
        self.assertTrue(types["splits"]["complete"])
        self.assertEqual(types["dividends"]["status"], "not_collected")

    def test_dividends_only_splits_not_collected(self):
        row = {
            "symbol": "ABC", "date": "2025-01-15",
            "type": "dividend", "amount": "0.25",
            "currency": "USD", "date_basis": "ex_date",
        }
        self.put(
            "dolt", "dividends", "2025-01", DOLT_URL,
            b'{"pages":[]}', [row],
        )
        body = self.client.get(
            "/v1/stocks/ABC/corporate-actions?provider=dolt"
            "&start=2025-01-01&end=2025-01-31"
            "&include_incomplete=true"
        ).json()
        self.assertFalse(body["complete"])
        self.assertEqual(
            body["missing_reason"], "splits_not_collected")
        types = body["action_type_completeness"]
        self.assertTrue(types["dividends"]["complete"])
        self.assertEqual(types["splits"]["status"], "not_collected")

        _bundle, section = self.bundle_section("?provider=dolt")
        self.assertFalse(section["complete"])
        types = section["data"]["action_type_completeness"]
        self.assertTrue(types["dividends"]["complete"])
        self.assertEqual(types["splits"]["status"], "not_collected")

    def test_partial_failure_incomplete_with_reject_records(self):
        self.put(
            "archive", "actions", "ABC", ARCHIVE_ACTIONS_URL,
            b'{"dividends":[],"splits":[]}', [],
            rejected=[("2025-01-02", "invalid_row")],
        )
        url = "/v1/stocks/ABC/corporate-actions?provider=archive"
        response = self.client.get(url)
        self.assertEqual(response.status_code, 409, response.text)
        body = self.client.get(
            url + "&include_incomplete=true").json()
        self.assertFalse(body["complete"])
        self.assertEqual(body["data"], [])
        self.assertIsNone(body["empty_reason"])
        records = assert_reject_contract(self, body)
        self.assertEqual(records, [{
            "source": "archive", "record": "2025-01-02",
            "field": None, "reason": "invalid_row",
        }])
        self.assertTrue(any(
            item.get("partition") == "ABC"
            and item.get("reason") == "partition_incomplete"
            for item in body["incomplete_partitions"]
        ))

        bundle, section = self.bundle_section("?provider=archive")
        self.assertFalse(section["complete"])
        self.assertIn(
            "corporate_actions", bundle["incomplete_sections"])
        self.assertTrue(any(
            item.get("partition") == "ABC"
            for item in section["data"]["incomplete_partitions"]
        ))
        records = assert_reject_contract(self, section)
        self.assertEqual(records[0]["source"], "archive")
        self.assertEqual(records[0]["reason"], "invalid_row")

    def test_month_coverage_range_truthfulness(self):
        for kind in ("splits", "dividends"):
            self.put(
                "dolt", kind, "2025-01", DOLT_URL,
                b'{"pages":[]}', [],
            )
        january = self.client.get(
            "/v1/stocks/ABC/corporate-actions?provider=dolt"
            "&start=2025-01-01&end=2025-01-31"
        )
        self.assertEqual(january.status_code, 200, january.text)
        self.assertTrue(january.json()["complete"])
        self.assertEqual(
            january.json()["empty_reason"],
            "no_actions_reported_by_source")

        wider = self.client.get(
            "/v1/stocks/ABC/corporate-actions?provider=dolt"
            "&start=2025-01-01&end=2025-02-28"
            "&include_incomplete=true"
        ).json()
        self.assertFalse(wider["complete"])
        self.assertEqual(
            wider["missing_reason"],
            "splits_not_collected_for_full_range")

        _bundle, section = self.bundle_section("?provider=dolt")
        self.assertTrue(section["complete"])
        self.assertTrue(any(
            reason.startswith(
                "coverage_limited_to_collected_partitions")
            for reason in section["gap_reasons"]
        ))

    def test_dividend_present_no_split_stated_complete(self):
        row = {
            "symbol": "ABC", "date": "2025-01-15",
            "type": "dividend", "amount": "0.25",
            "currency": "USD", "currency_basis": "stated_by_source",
            "date_basis": "archive event date",
        }
        self.put(
            "archive", "actions", "ABC", ARCHIVE_ACTIONS_URL,
            b'{"dividends":[1],"splits":[]}', [row],
        )
        body = self.client.get(
            "/v1/stocks/ABC/corporate-actions?provider=archive"
        ).json()
        self.assertTrue(body["complete"])
        self.assertIsNone(body["missing_reason"])
        self.assertIsNone(body["empty_reason"])
        splits = body["action_type_completeness"]["splits"]
        self.assertTrue(splits["complete"])
        self.assertEqual(
            splits["empty_reason"], "no_splits_reported_by_source")
        self.assertIn(
            "no_splits_reported_by_source", body["gap_reasons"])


class RejectSurfacesApiTest(DbBase):
    def test_funds_exact_records_dataset_status_receipt(self):
        raw = json.dumps({
            "fields": ["cik", "seriesId", "classId", "symbol"],
            "data": [
                [2110, "S1", "C1", "LACAX"],
                [0, "S1", "C2", "BADX"],
                [2110, "S1", "C3", "=cmd"],
            ],
        }).encode()
        with redirect_stdout(io.StringIO()):
            ingest.save(
                "funds", "US",
                "https://www.sec.gov/files/company_tickers_mf.json",
                raw,
            )
        body = self.client.get("/v1/data/funds/US").json()
        records = assert_reject_contract(self, body)
        self.assertEqual(len(records), 2)
        self.assertTrue(all(r["source"] == "funds" for r in records))
        self.assertTrue(all(
            r["record"].startswith("row:") for r in records))
        layer = body["completeness"]["layers"]["record_quarantine"]
        assert_reject_contract(self, layer)
        self.assertEqual(layer["reject_records"], records)

        status = self.client.get("/v1/status?dataset=funds").json()
        self.assertEqual(
            status["reject_record_schema"],
            provenance.REJECT_RECORD_SCHEMA,
        )
        entry = status["datasets"][0]
        status_records = assert_reject_contract(self, entry)
        self.assertEqual(
            Counter(r["reason"] for r in status_records),
            Counter(r["reason"] for r in records),
        )
        self.assertTrue(all(
            r["source"] == "funds" for r in status_records))

        receipt = self.client.get(
            "/v1/evidence/" + body["source_sha256"]).json()
        receipt_records = assert_reject_contract(self, receipt)
        self.assertEqual(receipt_records, records)


if __name__ == "__main__":
    unittest.main()
