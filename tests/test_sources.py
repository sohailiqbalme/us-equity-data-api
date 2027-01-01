import json
import unittest
from unittest.mock import patch

from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.collectors.sources import listings, parse_extra


class Collectors(unittest.TestCase):
    def test_news_contract(self):
        record = {
            "id": "1",
            "headline": "test",
            "published_at": "2025-01-01T00:00:00Z",
            "source": "demo",
            "url": "https://example.org",
            "tags": ["company:abc"],
        }
        raw = json.dumps({"items": [record, record], "next_cursor": ""}).encode()
        self.assertEqual(len(parse_extra("signals", "ABC", raw)), 1)
        self.assertEqual(parse_extra("signals", "XYZ", raw), [])

    def test_truncation(self):
        with self.assertRaises(ValueError):
            listings(b"Symbol|Test Issue\nFOO|N")

    def test_test_issue(self):
        self.assertEqual(
            listings(b"Symbol|Test Issue\nABC|Y\nFile Creation Time: 123"), []
        )

    def test_series(self):
        with self.assertRaises(ValueError):
            parse_extra(
                "macro",
                "cpi",
                b'{"Results":{"series":[{"seriesID":"wrong"}]},"status":"REQUEST_SUCCEEDED"}',
            )

    def test_no_contact(self):
        with (
            patch.dict("os.environ", {"DATA_USER_AGENT": ""}),
            self.assertRaises(ValueError),
        ):
            ingest.download("https://www.sec.gov")

    def test_wrong_document(self):
        with self.assertRaises(ValueError):
            parse_extra("insiders", "1", b"<html/>")

    def test_fed_real_url_and_key(self):
        raw = (
            b"<rss><channel><item><title>Release</title>"
            b"<link>https://www.federalreserve.gov/newsevents/pressreleases/x.htm</link>"
            b"<pubDate>Wed, 31 Dec 2025 19:00:00 GMT</pubDate>"
            b"</item></channel></rss>"
        )
        rows = parse_extra("news", "fed", raw)
        self.assertEqual(rows[0]["headline"], "Release")
        self.assertTrue(rows[0]["published"].startswith("2025-12-31"))

    def test_listings_real_header(self):
        raw = (
            b"Symbol|Security Name|Market Category|Test Issue|Financial Status|"
            b"Round Lot Size|ETF|NextShares\n"
            b"AAPL|Apple Inc. Common Stock|Q|N|N|100|N|N\n"
            b"File Creation Time: 1231202517:00"
        )
        rows = listings(raw)
        self.assertEqual(rows[0]["symbol"], "AAPL")
        self.assertEqual(rows[0]["exchange_code"], "Q")
