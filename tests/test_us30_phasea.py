"""Regression tests: archived filing history and concept selection.

All fixtures are synthetic and generic; no issuer-specific logic is
exercised or expected anywhere in the implementation.
"""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.api.routes import app
from us_equity_data_api.collectors.statement_facts import select_field

CIK = "0000000001"
ACC_1 = "0000000001-25-000001"
ACC_2 = "0000000001-24-000002"
ACC_3 = "0000000001-23-000003"
ACC_A = "0000000001-25-000009"


def table(rows):
    columns = [
        "accessionNumber",
        "form",
        "filingDate",
        "acceptanceDateTime",
        "primaryDocument",
        "reportDate",
    ]
    return {c: [r.get(c) for r in rows] for c in columns}


def row(accn, form, filed, accepted=None, doc="doc.htm", report="2024-12-31"):
    return {
        "accessionNumber": accn,
        "form": form,
        "filingDate": filed,
        "acceptanceDateTime": accepted or (filed + "T12:00:00.000Z"),
        "primaryDocument": doc,
        "reportDate": report,
    }


def submissions_doc(files=None):
    doc = {
        "cik": 1,
        "name": "Example Issuer",
        "filings": {
            "recent": table([row(ACC_1, "10-K", "2025-02-01")]),
            "files": files or [],
        },
    }
    return doc


ARCHIVE = {
    "name": "CIK0000000001-submissions-001.json",
    "filingFrom": "2020-01-01",
    "filingTo": "2024-12-31",
    "filingCount": 2,
}


class ArchiveMerge(unittest.TestCase):
    def test_merge_dedupes_by_accession_and_preserves_times(self):
        recent = table([row(ACC_1, "10-K", "2025-02-01")])
        archive = table(
            [
                # Duplicate of recent with an empty field to fill and
                # a conflicting acceptance time that must not win.
                row(ACC_1, "10-K", "2025-02-01", "2025-02-01T09:00:00.000Z", doc=""),
                row(ACC_2, "10-K", "2024-02-01"),
                row(ACC_3, "10-K", "2023-02-01"),
            ]
        )
        recent["primaryDocument"][0] = ""
        merged = ingest.merge_filing_tables([recent, archive])
        self.assertEqual(
            merged["accessionNumber"], [ACC_1, ACC_2, ACC_3]
        )
        self.assertEqual(merged["form"].count("10-K"), 3)
        # Non-empty higher-priority values win; empties are filled.
        self.assertEqual(
            merged["acceptanceDateTime"][0], "2025-02-01T12:00:00.000Z"
        )
        self.assertEqual(merged["filingDate"][2], "2023-02-01")

    def test_duplicate_archive_pages_do_not_duplicate_rows(self):
        page = table([row(ACC_2, "10-K", "2024-02-01")])
        merged = ingest.merge_filing_tables(
            [table([row(ACC_1, "10-K", "2025-02-01")]), page, dict(page)]
        )
        self.assertEqual(merged["accessionNumber"], [ACC_1, ACC_2])

    def test_amendment_kept_alongside_original(self):
        merged = ingest.merge_filing_tables(
            [
                table(
                    [
                        row(ACC_A, "10-K/A", "2025-03-01", doc="amend.htm"),
                        row(ACC_1, "10-K", "2025-02-01"),
                    ]
                )
            ]
        )
        self.assertEqual(merged["accessionNumber"], [ACC_A, ACC_1])
        self.assertEqual(merged["primaryDocument"][1], "doc.htm")

    def test_archive_refs_validated(self):
        doc = submissions_doc([ARCHIVE])
        self.assertEqual(
            ingest.submission_archive_refs(doc), [ARCHIVE["name"]]
        )
        for bad in (
            [{"name": "CIK0000000002-submissions-001.json"}],  # foreign CIK
            [{"name": "../CIK0000000001-submissions-001.json"}],
            [{"name": "CIK0000000001-submissions-001.json"},
             {"name": "CIK0000000001-submissions-001.json"}],  # duplicate
            [dict(ARCHIVE, filingCount=-1)],
            [dict(ARCHIVE, filingFrom="2025-01-01", filingTo="2020-01-01")],
            [{"name": "other.json"}],
        ):
            with self.assertRaises(ValueError):
                ingest.parse(
                    "submissions",
                    CIK,
                    json.dumps(submissions_doc(bad)).encode(),
                )

    def test_archive_page_parse_binds_identity(self):
        page = table([row(ACC_2, "10-K", "2024-02-01")])
        parsed = ingest.parse(
            "submissions-archive",
            ingest.archive_identity(CIK, ARCHIVE["name"]),
            json.dumps(page).encode(),
        )
        self.assertEqual(parsed["accessionNumber"], [ACC_2])
        with self.assertRaises(ValueError):
            ingest.parse(
                "submissions-archive",
                "0000000002:" + ARCHIVE["name"],
                json.dumps(page).encode(),
            )

    def test_fetch_submissions_follows_and_reports_missing(self):
        doc = submissions_doc(
            [ARCHIVE, dict(ARCHIVE, name="CIK0000000001-submissions-002.json")]
        )
        page = table([row(ACC_2, "10-K", "2024-02-01")])
        calls = []

        def fake_fetch(kind, key, url):
            calls.append((kind, key, url))
            if kind == "submissions":
                return doc
            if key.endswith("001.json"):
                return page
            raise OSError("missing archive")

        _, merged, missing = ingest.fetch_submissions(CIK, fetch_fn=fake_fetch)
        self.assertEqual(merged["accessionNumber"], [ACC_1, ACC_2])
        self.assertEqual(missing, ["CIK0000000001-submissions-002.json"])
        archive_urls = [u for k, _, u in calls if k == "submissions-archive"]
        self.assertTrue(
            all(
                u.startswith("https://data.sec.gov/submissions/CIK")
                for u in archive_urls
            )
        )

    def test_many_archive_pages_overflow(self):
        # 73-page style history: every page merged, none truncated.
        recent = table([row(ACC_1, "10-K", "2025-02-01")])
        pages = []
        for n in range(73):
            accn = f"0000000001-{20 + n % 5:02d}-{100000 + n:06d}"
            pages.append(table([row(accn, "10-K", "2020-02-01")]))
        merged = ingest.merge_filing_tables([recent] + pages)
        self.assertEqual(len(merged["accessionNumber"]), 74)
        self.assertEqual(len(set(merged["accessionNumber"])), 74)


def facts_doc(concepts, cik=18230):
    return {
        "cik": cik,
        "entityName": "Example",
        "facts": {
            "us-gaap": {
                name: {"units": {"USD": rows}} for name, rows in concepts.items()
            }
        },
    }


def fact(val, accn="0000018230-25-000008", form="10-K", filed="2025-02-01",
         start="2024-01-01", end="2024-12-31"):
    return {
        "start": start,
        "end": end,
        "val": val,
        "accn": accn,
        "fy": 2024,
        "fp": "FY",
        "form": form,
        "filed": filed,
    }


class ConceptSelection(unittest.TestCase):
    def select(self, doc, cik=18230):
        return select_field(
            doc, "cost_of_revenue", cik=cik,
            start="2024-01-01", end="2024-12-31",
        )

    def test_conflicting_concepts_reconciled_not_by_magnitude(self):
        # Consolidated revenue 64,809m, gross profit 24,610m, so cost
        # is 40,199m. A competing 33m candidate must be rejected with
        # the scale flag retained, not selected or rescaled.
        doc = facts_doc(
            {
                "Revenues": [fact(64_809_000_000)],
                "GrossProfit": [fact(24_610_000_000)],
                "CostOfRevenue": [fact(40_199_000_000)],
                "CostOfGoodsAndServicesSold": [fact(33_000_000)],
            }
        )
        result = self.select(doc)
        self.assertEqual(result["status"], "SELECTED")
        self.assertEqual(result["selected"]["concept"], "CostOfRevenue")
        self.assertEqual(result["selected"]["value"], 40_199_000_000)
        rejected = [
            c for c in result["candidates"] if c["disposition"] == "rejected"
        ]
        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0]["concept"], "CostOfGoodsAndServicesSold")
        self.assertIn("SUSPECTED_SCALE_ERROR", rejected[0]["flags"])
        self.assertTrue(rejected[0]["reasons"])

    def test_goods_and_services_concept_correct_when_it_reconciles(self):
        # Counterexample: the other concept is the right one here,
        # even though a larger CostOfRevenue value is also reported
        # (magnitude must not decide).
        doc = facts_doc(
            {
                "Revenues": [fact(10_000_000_000)],
                "GrossProfit": [fact(4_000_000_000)],
                "CostOfRevenue": [fact(9_500_000_000)],
                "CostOfGoodsAndServicesSold": [fact(6_000_000_000)],
            }
        )
        result = self.select(doc)
        self.assertEqual(result["status"], "SELECTED")
        self.assertEqual(
            result["selected"]["concept"], "CostOfGoodsAndServicesSold"
        )
        self.assertEqual(result["selected"]["value"], 6_000_000_000)

    def test_single_concept_without_companions_selected(self):
        doc = facts_doc({"CostOfGoodsAndServicesSold": [fact(6_000_000_000)]})
        result = self.select(doc)
        self.assertEqual(result["status"], "SELECTED")
        self.assertEqual(result["selected"]["value"], 6_000_000_000)

    def test_ambiguous_without_reconciliation_fails_closed(self):
        doc = facts_doc(
            {
                "CostOfRevenue": [fact(40_199_000_000)],
                "CostOfGoodsAndServicesSold": [fact(33_000_000)],
            }
        )
        result = self.select(doc)
        self.assertEqual(result["status"], "AMBIGUOUS")
        self.assertIsNone(result["selected"])
        self.assertEqual(len(result["candidates"]), 2)

    def test_no_candidate_reconciles_fails_closed_with_flag(self):
        doc = facts_doc(
            {
                "Revenues": [fact(64_809_000_000)],
                "GrossProfit": [fact(24_610_000_000)],
                "CostOfGoodsAndServicesSold": [fact(33_000_000)],
            }
        )
        result = self.select(doc)
        self.assertEqual(result["status"], "AMBIGUOUS")
        self.assertIsNone(result["selected"])
        self.assertIn(
            "SUSPECTED_SCALE_ERROR", result["candidates"][0]["flags"]
        )

    def test_partial_amendment_does_not_replace_original(self):
        doc = facts_doc(
            {
                "Revenues": [fact(10_000_000_000)],
                "GrossProfit": [fact(4_000_000_000)],
                "CostOfRevenue": [
                    fact(6_000_000_000),
                    fact(
                        1_000_000,
                        accn="0000018230-25-000099",
                        form="10-K/A",
                        filed="2025-06-01",
                    ),
                ],
            }
        )
        result = self.select(doc)
        self.assertEqual(result["status"], "SELECTED")
        self.assertEqual(result["selected"]["value"], 6_000_000_000)
        self.assertEqual(result["selected"]["form"], "10-K")
        amendment = [
            c for c in result["candidates"] if c["form"] == "10-K/A"
        ][0]
        self.assertEqual(amendment["disposition"], "rejected")

    def test_wrong_entity_period_or_unit_not_selected(self):
        doc = facts_doc({"CostOfRevenue": [fact(6_000_000_000)]})
        self.assertEqual(self.select(doc, cik=999)["status"], "AMBIGUOUS")
        other_period = select_field(
            doc, "cost_of_revenue", cik=18230,
            start="2023-01-01", end="2023-12-31",
        )
        self.assertEqual(other_period["status"], "NOT_REPORTED")
        other_unit = select_field(
            doc, "cost_of_revenue", cik=18230,
            start="2024-01-01", end="2024-12-31", unit="EUR",
        )
        self.assertEqual(other_unit["status"], "NOT_REPORTED")

    def test_facts_validation_rejects_bad_accession_and_period(self):
        bad = facts_doc({"CostOfRevenue": [fact(1, accn="not-an-accession")]})
        with self.assertRaises(ValueError):
            ingest.parse("facts", "0000018230", json.dumps(bad).encode())
        inverted = facts_doc(
            {"CostOfRevenue": [fact(1, start="2024-12-31", end="2024-01-01")]}
        )
        with self.assertRaises(ValueError):
            ingest.parse("facts", "0000018230", json.dumps(inverted).encode())


class ApiHistoryAndSelections(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        previous = ingest.DB
        self.addCleanup(setattr, ingest, "DB", previous)
        ingest.DB = Path(tmp.name) / "test.sqlite"
        env = patch.dict(
            "os.environ", {"DATA_API_KEY": "test-only-key-0123456789abcdefxyz"}
        )
        env.start()
        self.addCleanup(env.stop)
        self.client = TestClient(
            app, headers={"Authorization": "Bearer test-only-key-0123456789abcdefxyz"}
        )
        ingest.save(
            "directory",
            "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            b'{"fields":["cik","ticker","name","exchange"],'
            b'"data":[[1,"ABC","Example","X"]]}',
        )

    def _save_submissions(self, with_archive):
        doc = submissions_doc([ARCHIVE])
        ingest.save(
            "submissions",
            CIK,
            "https://data.sec.gov/submissions/CIK0000000001.json",
            json.dumps(doc).encode(),
        )
        if with_archive:
            page = table(
                [
                    row(ACC_1, "10-K", "2025-02-01"),  # duplicate page row
                    row(ACC_2, "10-K", "2024-02-01"),
                ]
            )
            ingest.save(
                "submissions-archive",
                ingest.archive_identity(CIK, ARCHIVE["name"]),
                "https://data.sec.gov/submissions/" + ARCHIVE["name"],
                json.dumps(page).encode(),
            )

    def test_filings_endpoint_merges_archive_history(self):
        self._save_submissions(with_archive=True)
        body = self.client.get("/v1/issuers/ABC/filings?form=10-K").json()
        self.assertEqual(body["total"], 2)
        self.assertTrue(body["history_complete"])
        self.assertEqual(body["archive_pages_loaded"], 1)
        self.assertEqual(
            [r["accessionNumber"] for r in body["data"]], [ACC_1, ACC_2]
        )

    def test_filings_endpoint_reports_missing_archive(self):
        self._save_submissions(with_archive=False)
        body = self.client.get("/v1/issuers/ABC/filings").json()
        self.assertEqual(body["total"], 1)
        self.assertFalse(body["history_complete"])
        self.assertEqual(body["archive_pages_missing"], [ARCHIVE["name"]])

    def test_statements_endpoint_carries_selection(self):
        doc = facts_doc(
            {
                "Revenues": [fact(64_809_000_000, accn=ACC_1)],
                "GrossProfit": [fact(24_610_000_000, accn=ACC_1)],
                "CostOfRevenue": [fact(40_199_000_000, accn=ACC_1)],
                "CostOfGoodsAndServicesSold": [fact(33_000_000, accn=ACC_1)],
            },
            cik=1,
        )
        ingest.save(
            "facts",
            CIK,
            "https://data.sec.gov/api/xbrl/companyfacts/CIK0000000001.json",
            json.dumps(doc).encode(),
        )
        body = self.client.get("/v1/stocks/ABC/statements/income").json()
        selections = body["selections"]["cost_of_revenue"]
        self.assertEqual(len(selections), 1)
        self.assertEqual(selections[0]["status"], "SELECTED")
        self.assertEqual(selections[0]["selected"]["value"], 40_199_000_000)
        # Raw competing concept stays visible verbatim.
        self.assertIn("CostOfGoodsAndServicesSold", body["data"])


if __name__ == "__main__":
    unittest.main()
