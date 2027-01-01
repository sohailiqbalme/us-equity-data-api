"""Peers-inputs expansion: same-SIC candidates from stored universe.

Synthetic fixtures only; no network. The directory carries no SIC,
so candidates can only come from companies with a stored
submissions snapshot; the bundle must state that universe scope
with counts and never rank, score, or invent a classification.
Academic gate unchanged: valuation_eligible/live_use_allowed false.
"""

import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

import us_equity_data_api.api.routes as api
from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.api.routes import app

KEY = "test-only-key-0123456789abcdefxyz"

DIRECTORY = {
    "fields": ["cik", "ticker", "name", "exchange"],
    "data": [
        [1, "ABC", "Example Corp", "Nasdaq"],
        [2, "XYZ", "Peer One Corp", "NYSE"],
        [4, "BNK", "Bank Corp", "NYSE"],
        [5, "DIR", "Directory Only Corp", "Nasdaq"],
        [6, "NOS", "No Sic Corp", "Nasdaq"],
    ],
}


def submissions(cik, name, sic, tickers, exchanges):
    doc = {
        "cik": cik,
        "name": name,
        "tickers": tickers,
        "exchanges": exchanges,
        "fiscalYearEnd": "1231",
        "formerNames": [],
        "filings": {
            "recent": {
                "accessionNumber": [f"{cik:010d}-25-000001"],
                "form": ["10-K"],
                "filingDate": ["2025-02-01"],
                "acceptanceDateTime": ["2025-02-01T12:00:00.000Z"],
                "primaryDocument": ["doc.htm"],
                "reportDate": ["2024-12-31"],
            },
            "files": [],
        },
    }
    if sic is not None:
        doc["sic"] = sic
        doc["sicDescription"] = "Services-Prepackaged Software"
    return doc


class PeersInputsTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        previous = ingest.DB
        self.addCleanup(setattr, ingest, "DB", previous)
        ingest.DB = self.tmp / "test.sqlite"
        env = patch.dict("os.environ", {"DATA_API_KEY": KEY})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("MASSIVE_DISPLAY_AUTHORIZED", None)
        api._reset_limits()
        self.addCleanup(api._reset_limits)
        ingest.save(
            "directory", "US",
            "https://www.sec.gov/files/company_tickers_exchange.json",
            json.dumps(DIRECTORY).encode(),
        )
        for cik, name, sic, tickers, exchanges in (
            (1, "Example Corp", "7372", ["ABC"], ["Nasdaq"]),
            (2, "Peer One Corp", "7372", ["XYZ"], ["NYSE"]),
            # CIK 3: stored submissions, not in the directory.
            (3, "Peer Two Corp", 7372, ["P2"], ["Nasdaq"]),
            (4, "Bank Corp", "6021", ["BNK"], ["NYSE"]),
            (6, "No Sic Corp", None, ["NOS"], ["Nasdaq"]),
        ):
            ingest.save(
                "submissions", f"{cik:010d}",
                f"https://data.sec.gov/submissions/CIK{cik:010d}.json",
                json.dumps(
                    submissions(cik, name, sic, tickers, exchanges)
                ).encode(),
            )
        self.client = TestClient(
            app, headers={"Authorization": "Bearer " + KEY}
        )

    def peers(self, cik=1):
        response = self.client.get(f"/v1/companies/{cik}/bundle")
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertFalse(body["valuation_eligible"])
        self.assertFalse(body["live_use_allowed"])
        return body["sections"]["sector_industry"]["data"]["peers_inputs"]

    def test_same_sic_candidates_from_stored_universe(self):
        peers = self.peers()
        # Pre-existing identity inputs are unchanged (additive only).
        self.assertEqual(peers["cik"], "0000000001")
        self.assertEqual(peers["industry_code"], "7372")
        self.assertIsNone(peers["sector"])
        for banned in ("rank", "ranking", "score", "rating"):
            self.assertNotIn(banned, peers)

        candidates = peers["same_industry_candidates"]
        self.assertEqual(
            [c["cik"] for c in candidates],
            ["0000000002", "0000000003"],
        )
        self.assertEqual(peers["same_industry_candidate_count"], 2)
        self.assertEqual(peers["same_industry_candidates_returned"], 2)
        self.assertFalse(peers["same_industry_candidates_truncated"])
        self.assertIsNone(
            peers["same_industry_candidates_missing_reason"]
        )
        peer_one, peer_two = candidates
        self.assertEqual(peer_one["tickers"], ["XYZ"])
        self.assertTrue(peer_one["in_directory"])
        self.assertEqual(peer_one["directory_tickers"], ["XYZ"])
        self.assertEqual(peer_one["industry_code"], "7372")
        self.assertEqual(
            peer_one["classification_system"], "SEC SIC"
        )
        self.assertTrue(peer_one["classification_source"])
        # Submissions-only peer: classified, but directory join is
        # honestly empty rather than invented.
        self.assertFalse(peer_two["in_directory"])
        self.assertEqual(peer_two["directory_tickers"], [])
        self.assertEqual(peer_two["tickers"], ["P2"])

        universe = peers["candidate_universe"]
        self.assertEqual(universe["stored_submissions_count"], 5)
        self.assertEqual(universe["scanned_count"], 4)
        self.assertEqual(universe["with_sic_count"], 3)
        self.assertEqual(universe["without_sic_count"], 1)
        self.assertEqual(universe["unreadable_count"], 0)
        self.assertEqual(universe["directory_company_count"], 5)
        # CIK 5 is directory-only: unclassifiable, counted not hidden.
        self.assertEqual(
            universe[
                "directory_companies_without_stored_submissions_count"
            ],
            1,
        )
        self.assertIn("ingested universe only", universe["scope_note"])

    def test_no_same_sic_peer_is_honest_empty(self):
        peers = self.peers(cik=4)
        self.assertEqual(peers["same_industry_candidates"], [])
        self.assertEqual(peers["same_industry_candidate_count"], 0)
        self.assertEqual(
            peers["same_industry_candidates_missing_reason"],
            "no_same_sic_company_in_stored_submissions_universe",
        )

    def test_company_without_sic_cannot_match(self):
        peers = self.peers(cik=6)
        self.assertEqual(peers["same_industry_candidates"], [])
        self.assertEqual(
            peers["same_industry_candidates_missing_reason"],
            "industry_code_not_stored_for_company_cannot_match_peers",
        )
        self.assertEqual(peers["candidate_universe"]["scanned_count"], 0)

    def test_truncation_is_flagged_with_total_count(self):
        with patch.object(api, "PEERS_CANDIDATE_LIMIT", 1):
            peers = self.peers()
        self.assertEqual(len(peers["same_industry_candidates"]), 1)
        self.assertEqual(peers["same_industry_candidate_count"], 2)
        self.assertEqual(peers["same_industry_candidates_returned"], 1)
        self.assertTrue(peers["same_industry_candidates_truncated"])

    def test_unreadable_peer_snapshot_counted_not_fatal(self):
        with sqlite3.connect(ingest.DB) as db:
            db.execute(
                "UPDATE snapshots SET body=? "
                "WHERE dataset='submissions' AND identity=?",
                ('{"cik": 2, "tampered": true}', "0000000002"),
            )
        peers = self.peers()
        self.assertEqual(
            [c["cik"] for c in peers["same_industry_candidates"]],
            ["0000000003"],
        )
        universe = peers["candidate_universe"]
        self.assertEqual(universe["unreadable_count"], 1)
        self.assertEqual(
            universe["missing_reason"],
            "some_stored_submissions_unreadable_universe_incomplete",
        )


if __name__ == "__main__":
    unittest.main()
