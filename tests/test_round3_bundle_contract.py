"""Round 3 slice C: bundle facts completeness, reject-reason
record schema, notices source-unavailable surfacing in the API.

Synthetic fixtures only; no network (collector failures mocked).
"""

import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from fastapi.testclient import TestClient

import us_equity_data_api.api.routes as api
from us_equity_data_api.api.routes import app
from us_equity_data_api.collectors import feeds
from us_equity_data_api.collectors import sec as ingest

KEY = "test-only-key-0123456789abcdefxyz"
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
NOTICES_RSS = (
    b'<?xml version="1.0"?><rss><channel><item>'
    b"<title>ECA2025-1 Notice (ABC)</title>"
    b"<pubDate>Thu, 02 Jan 2025 07:00:00 GMT</pubDate>"
    b"</item></channel></rss>"
)
NOTICES_URL = (
    "https://www.nasdaqtrader.com/rss.aspx"
    "?feed=currentheadlines&categorylist=105"
)


def assert_reject_schema(case, fields):
    """Legacy pair + records mutually consistent, sorted, safe."""
    case.assertEqual(
        fields["reject_reasons"],
        sorted(fields["reject_reason_counts"]),
    )
    case.assertEqual(
        [(r["code"], r["count"])
         for r in fields["reject_reason_records"]],
        sorted(fields["reject_reason_counts"].items()),
    )
    for record in fields["reject_reason_records"]:
        case.assertLessEqual(
            set(record), {"code", "count", "example", "field"}
        )
        case.assertIsInstance(record["count"], int)


class RejectRecordSchemaTest(unittest.TestCase):
    def test_strings_dicts_and_remainder(self):
        fields = ingest.reject_reason_fields(
            [
                "invalid_row",
                {"code": "invalid_row", "example": "row:3",
                 "field": "symbol"},
                {"reason": "bad_date", "count": 2,
                 "example": "2025-01-02", "field": "date"},
            ],
            rejected=6,
        )
        assert_reject_schema(self, fields)
        self.assertEqual(
            fields["reject_reason_counts"],
            {"bad_date": 2, "invalid_row": 2,
             "reason_not_recorded": 2},
        )
        by_code = {r["code"]: r
                   for r in fields["reject_reason_records"]}
        self.assertEqual(by_code["invalid_row"]["example"], "row:3")
        self.assertEqual(by_code["invalid_row"]["field"], "symbol")
        self.assertEqual(sum(fields["reject_reason_counts"].values()), 6)

    def test_unsafe_example_field_and_code_dropped(self):
        fields = ingest.reject_reason_fields([
            {"code": "invalid_row",
             "example": "Bearer abc123 secret payload",
             "field": "x; DROP TABLE"},
            {"code": "token=abc123", "count": 1},
            {"code": "https://example.org/?key=abc", "count": 1},
        ])
        assert_reject_schema(self, fields)
        text = json.dumps(fields)
        self.assertNotIn("abc123", text)
        self.assertNotIn("Bearer", text)
        self.assertNotIn("DROP", text)
        record = fields["reject_reason_records"][0]
        self.assertNotIn("example", record)
        self.assertNotIn("field", record)

    def test_merge_preserves_counts_and_capped_example(self):
        merged = ingest.merge_reject_reason_counts([
            {"invalid_row": 2},
            [{"code": "invalid_row", "count": 3,
              "example": "row:9", "field": "symbol"}],
            {"reject_reasons": ["bad_date"],
             "reject_reason_counts": {"bad_date": 1},
             "reject_reason_records": [
                 {"code": "bad_date", "count": 1,
                  "example": "2025-01-02"}],
             "rejected": 1},
            [{"code": "invalid_row", "count": 1,
              "example": "row:99"}],
        ])
        assert_reject_schema(self, merged)
        self.assertEqual(
            merged["reject_reason_counts"],
            {"bad_date": 1, "invalid_row": 6},
        )
        by_code = {r["code"]: r
                   for r in merged["reject_reason_records"]}
        # First safe example wins; exactly one per code.
        self.assertEqual(by_code["invalid_row"]["example"], "row:9")
        self.assertEqual(by_code["bad_date"]["example"], "2025-01-02")

    def test_normalize_legacy_surface(self):
        fields = ingest.normalize_reject_fields({
            "reject_reasons": ["invalid_row"],
            "reject_reason_counts": {"invalid_row": 4},
            "rejected": 5,
        })
        assert_reject_schema(self, fields)
        self.assertEqual(
            fields["reject_reason_counts"],
            {"invalid_row": 4, "reason_not_recorded": 1},
        )
        # Legacy phrase codes preserved verbatim for back-compat.
        legacy = ingest.reject_reason_fields(
            ["duplicate day", "duplicate day"])
        self.assertEqual(
            legacy["reject_reason_records"],
            [{"code": "duplicate day", "count": 2}],
        )
        empty = ingest.normalize_reject_fields({})
        self.assertEqual(empty["reject_reason_records"], [])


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

    def seed_company(self, facts_entity="Example Corp"):
        ingest.save(
            "directory", "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            b'{"fields":["cik","ticker","name","exchange"],'
            b'"data":[[1,"ABC","Example Corp","Nasdaq"],'
            b'[2,"DEF","No Facts Corp","Nasdaq"]]}',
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
        facts = {
            "cik": 1,
            "facts": {"us-gaap": {
                "Assets": {"units": {"USD": [
                    {"val": 10, "end": "2024-12-31",
                     "filed": "2025-02-01",
                     "accn": "0000000001-25-000001"}]}},
                "Revenues": {"units": {"USD": [
                    {"val": 5, "end": "2024-12-31",
                     "filed": "2025-02-01",
                     "accn": "0000000001-25-000001"}]}},
            }},
        }
        if facts_entity is not None:
            facts["entityName"] = facts_entity
        ingest.save(
            "facts", "0000000001",
            "https://data.sec.gov/api/xbrl/companyfacts/"
            "CIK0000000001.json",
            json.dumps(facts).encode(),
        )


class BundleFactsContractTest(DbBase):
    def assert_section_consistency(self, body):
        self.assertEqual(
            body["section_statuses"],
            {name: s["section_status"]
             for name, s in body["sections"].items()},
        )
        for name, section in body["sections"].items():
            complete = section["completeness"]["complete"]
            self.assertEqual(section["complete"], complete, name)
            if complete:
                self.assertEqual(
                    section["section_status"], "complete", name)
                self.assertIsNone(section["missing_reason"], name)
                self.assertEqual(section["missing_reasons"], [], name)
            else:
                self.assertIn(
                    section["section_status"],
                    ("incomplete", "unavailable", "not_applicable"),
                    name,
                )
                self.assertTrue(section["missing_reason"], name)
                self.assertIn(
                    section["missing_reason"],
                    section["missing_reasons"], name,
                )

    def test_facts_present_stated_gaps_reasoned(self):
        self.seed_company()
        body = self.client.get("/v1/companies/1/bundle").json()
        self.assert_section_consistency(body)
        facts = body["sections"]["facts"]
        # Present + stated: unreported statement slots are named
        # gaps, not a silent/incomplete facts section.
        self.assertTrue(facts["completeness"]["complete"])
        self.assertEqual(facts["section_status"], "complete")
        self.assertTrue(facts["gap_reasons"])
        self.assertTrue(any(
            g.startswith("statement_slot_not_reported:")
            for g in facts["gap_reasons"]
        ))
        self.assertFalse(facts["data"]["slots_complete"])
        self.assertFalse(
            facts["data"]["statements"]["balance"]["complete"])
        self.assertNotIn("facts", body["incomplete_sections"])
        # Bundle complete per stated definition; stricter
        # data_complete stays false (sector/macro by design).
        self.assertTrue(body["completeness"]["complete"])
        self.assertTrue(body["completeness_stated"])
        self.assertIn("present", body["completeness_definition"])
        self.assertFalse(body["data_complete"])
        self.assertIn("sector_industry", body["incomplete_sections"])
        sector = body["sections"]["sector_industry"]
        self.assertTrue(sector["gap_reasons"])
        self.assertTrue(sector["missing_reasons"])

    def test_facts_missing_is_unavailable_with_reason(self):
        self.seed_company()
        body = self.client.get("/v1/companies/2/bundle").json()
        self.assert_section_consistency(body)
        facts = body["sections"]["facts"]
        self.assertEqual(facts["section_status"], "unavailable")
        self.assertFalse(facts["completeness"]["complete"])
        self.assertEqual(
            facts["missing_reason"], "facts_snapshot_not_ingested")
        self.assertIn("facts", body["incomplete_sections"])
        self.assertTrue(body["completeness"]["complete"])

    def test_facts_identity_gap_stays_incomplete(self):
        self.seed_company(facts_entity=None)
        body = self.client.get("/v1/companies/1/bundle").json()
        self.assert_section_consistency(body)
        facts = body["sections"]["facts"]
        self.assertFalse(facts["completeness"]["complete"])
        self.assertEqual(facts["section_status"], "incomplete")
        self.assertIn(
            "facts_entity_name_not_stated", facts["missing_reasons"])

    def test_facts_unreadable_is_unavailable_not_bundle_failure(self):
        self.seed_company()
        with ingest.connect() as db:
            db.execute(
                "UPDATE archive SET raw=? WHERE dataset='facts'",
                (b"{}",),
            )
            db.commit()
        response = self.client.get("/v1/companies/1/bundle")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assert_section_consistency(body)
        facts = body["sections"]["facts"]
        self.assertEqual(facts["section_status"], "unavailable")
        self.assertEqual(
            facts["missing_reason"], "facts_snapshot_unreadable")


class RejectSurfacesApiTest(DbBase):
    def test_funds_records_on_dataset_status_receipt(self):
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
        assert_reject_schema(self, body)
        self.assertEqual(body["rejected"], 2)
        layers = body["completeness"]["layers"]
        assert_reject_schema(self, layers["record_quarantine"])
        for record in body["reject_reason_records"]:
            self.assertTrue(
                record.get("example", "").startswith("row:"))
        status = self.client.get("/v1/status?dataset=funds").json()
        entry = status["datasets"][0]
        assert_reject_schema(self, entry)
        self.assertEqual(
            entry["reject_reason_counts"],
            body["reject_reason_counts"],
        )
        self.assertIn("reject_reason_record_schema", status)
        receipt = self.client.get(
            "/v1/evidence/" + body["source_sha256"]).json()
        assert_reject_schema(self, receipt)
        assert_reject_schema(
            self,
            receipt["completeness"]["layers"]["record_quarantine"],
        )


class NoticesSourceUnavailableApiTest(DbBase):
    def _fail_feeds_notices(self):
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
            "source_unavailable_http_403", str(caught.exception))

    def test_no_snapshot_reason_in_status_and_dataset_404(self):
        self._fail_feeds_notices()
        status = self.client.get("/v1/status?dataset=notices").json()
        entry = status["datasets"][0]
        record = entry["source_unavailable"]
        self.assertEqual(record["dataset"], "notices")
        self.assertEqual(record["identity"], "nasdaq")
        self.assertEqual(
            record["code"], "source_unavailable_http_403")
        self.assertEqual(record["reason"], record["code"])
        self.assertEqual(record["http_status"], 403)
        self.assertTrue(record["recorded_at"])
        self.assertEqual(status["source_unavailable"], [record])
        self.assertEqual(
            entry["source_unavailable_reason"], record["code"])

        response = self.client.get("/v1/data/notices/nasdaq")
        self.assertEqual(response.status_code, 404)
        detail = response.json()["detail"]
        self.assertEqual(detail["code"], "NOT_INGESTED")
        self.assertEqual(detail["error_code"], "SOURCE_UNAVAILABLE")
        self.assertEqual(detail["missing_reason"], record["code"])
        self.assertEqual(
            detail["source_unavailable"]["http_status"], 403)
        self.assertTrue(
            detail["source_unavailable"]["recorded_at"])
        self.assertFalse(detail["completeness"]["complete"])

    def test_stale_snapshot_served_flagged_with_reason(self):
        ingest.save("notices", "nasdaq", NOTICES_URL, NOTICES_RSS)
        with ingest.connect() as db:
            db.execute(
                "UPDATE snapshots SET fetched=? WHERE dataset='notices'",
                ("2020-01-01T00:00:00+00:00",),
            )
            db.commit()
        ingest.record_source_unavailable(
            "notices", "nasdaq", "source_unavailable_http_403")
        body = self.client.get("/v1/data/notices/nasdaq").json()
        self.assertEqual(body["total"], 1)
        self.assertEqual(
            body["source_unavailable"]["code"],
            "source_unavailable_http_403",
        )
        self.assertEqual(body["source_unavailable"]["http_status"], 403)
        self.assertEqual(
            body["source_unavailable"]["last_success"],
            "2020-01-01T00:00:00+00:00",
        )
        self.assertEqual(
            body["missing_reason"], "source_unavailable_http_403")
        self.assertFalse(body["complete"])
        self.assertFalse(body["completeness"]["complete"])
        self.assertFalse(
            body["completeness"]["layers"]
            ["source_availability"]["complete"]
        )

    def test_fresh_snapshot_reason_visible_not_forced_incomplete(self):
        ingest.save("notices", "nasdaq", NOTICES_URL, NOTICES_RSS)
        ingest.record_source_unavailable(
            "notices", "nasdaq", "source_unavailable_http_429")
        body = self.client.get("/v1/data/notices/nasdaq").json()
        self.assertEqual(
            body["source_unavailable"]["http_status"], 429)
        self.assertIsNone(body["missing_reason"])

    def test_unsafe_reason_never_persisted_or_surfaced(self):
        record = ingest.record_source_unavailable(
            "notices", "nasdaq", "Bearer abc123 https://x/?key=abc")
        self.assertEqual(record["code"], "source_unavailable_transport")
        status = self.client.get("/v1/status?dataset=notices").json()
        self.assertNotIn("abc123", json.dumps(status))


if __name__ == "__main__":
    unittest.main()
