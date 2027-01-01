"""GOJO evidence-validation audit: synthetic realistic payloads.

Each test reproduces a rule that rejected (or silently dropped) a
legitimate payload shape for macro CPI / Fed news / funds / FINRA /
listings, or pins a fail-closed rule that must stay. Synthetic
payloads only -- they are not GOJO payloads and do not prove what
GOJO actually sent.
"""

import json
import unittest

from us_equity_data_api.collectors.sources import (
    listings,
    parse_extra,
    parse_extra_quarantine,
)


def bls(rows, series="CUUR0000SA0", status="REQUEST_SUCCEEDED"):
    return json.dumps(
        {
            "status": status,
            "responseTime": 42,
            "message": [],
            "Results": {"series": [{"seriesID": series, "data": rows}]},
        }
    ).encode()


CPI_SEP = {
    "year": "2025",
    "period": "M09",
    "periodName": "September",
    "value": "324.800",
    "footnotes": [{}],
}
# BLS publishes a dash for a month it could not collect (October 2025,
# lapse in appropriations), with footnote X explaining why. The dash
# is missing data, never zero.
CPI_OCT_MISSING = {
    "year": "2025",
    "period": "M10",
    "periodName": "October",
    "value": "-",
    "footnotes": [
        {
            "code": "X",
            "text": "Data unavailable due to the 2025 lapse in "
            "appropriations",
        }
    ],
}


class MacroCpi(unittest.TestCase):
    def test_missing_month_dash_is_null_not_rejection(self):
        rows = parse_extra(
            "macro", "cpi", bls([CPI_OCT_MISSING, CPI_SEP])
        )
        october, september = rows
        self.assertIsNone(october["value"])
        self.assertEqual(
            october["value_missing_reason"], "not_published_by_source"
        )
        self.assertEqual(october["footnotes"][0]["code"], "X")
        self.assertEqual(september["value"], "324.800")
        self.assertNotIn("value_missing_reason", september)

    def test_calculations_block_preserved_and_validated(self):
        row = dict(
            CPI_SEP,
            calculations={
                "net_changes": {"1": "1.002", "12": "-"},
                "pct_changes": {"1": "0.3", "12": "-"},
            },
        )
        rows = parse_extra("macro", "cpi", bls([row]))
        self.assertEqual(
            rows[0]["calculations"]["net_changes"]["1"], "1.002"
        )
        self.assertIsNone(rows[0]["calculations"]["pct_changes"]["12"])
        bad = dict(CPI_SEP, calculations={"net_changes": {"1": "soon"}})
        with self.assertRaises(ValueError):
            parse_extra("macro", "cpi", bls([bad]))

    def test_exact_duplicate_period_deduped_conflict_rejected(self):
        rows = parse_extra("macro", "cpi", bls([CPI_SEP, dict(CPI_SEP)]))
        self.assertEqual(len(rows), 1)
        conflict = dict(CPI_SEP, value="999.999")
        with self.assertRaises(ValueError):
            parse_extra("macro", "cpi", bls([CPI_SEP, conflict]))

    def test_period_and_year_whitespace_and_case(self):
        row = dict(CPI_SEP, year=" 2025 ", period=" m09 ")
        rows = parse_extra("macro", "cpi", bls([row]))
        self.assertEqual(rows[0]["year"], "2025")
        self.assertEqual(rows[0]["period"], "M09")

    def test_long_footnote_text_accepted(self):
        row = dict(
            CPI_SEP,
            footnotes=[{"code": "X", "text": "note " * 200}],
        )
        rows = parse_extra("macro", "cpi", bls([row]))
        self.assertTrue(rows[0]["footnotes"][0]["text"].startswith("note"))

    def test_fail_closed_rules_stay(self):
        with self.assertRaises(ValueError):  # wrong series identity
            parse_extra("macro", "cpi", bls([CPI_SEP], series="SA0"))
        with self.assertRaises(ValueError):  # BLS did not serve it
            parse_extra(
                "macro",
                "cpi",
                bls([CPI_SEP], status="REQUEST_NOT_PROCESSED"),
            )
        with self.assertRaises(ValueError):  # non-numeric, not a dash
            parse_extra(
                "macro", "cpi", bls([dict(CPI_SEP, value="soon")])
            )
        with self.assertRaises(ValueError):  # boolean is not a value
            parse_extra(
                "macro", "cpi", bls([dict(CPI_SEP, latest=True)])
            )


def fed(items):
    return (
        "<rss version='2.0'><channel>" + items + "</channel></rss>"
    ).encode()


FED_ITEM = (
    "<item><title>Federal Reserve issues FOMC statement</title>"
    "<link>https://www.federalreserve.gov/newsevents/pressreleases/"
    "monetary20251210a.htm</link>"
    "<pubDate>Wed, 10 Dec 2025 19:00:00 GMT</pubDate></item>"
)


class FedNews(unittest.TestCase):
    def test_realistic_item_and_bom(self):
        rows = parse_extra("news", "fed", b"\xef\xbb\xbf" + fed(FED_ITEM))
        self.assertEqual(rows[0]["published"], "2025-12-10T19:00:00+00:00")

    def test_whitespace_only_optional_fields(self):
        item = FED_ITEM.replace("Wed, 10 Dec 2025 19:00:00 GMT", " \n ")
        rows = parse_extra("news", "fed", fed(item))
        self.assertIsNone(rows[0]["published"])
        # Whitespace-only title or link: item carries no evidence,
        # skip it like a missing title/link instead of rejecting
        # the whole feed.
        for broken in (
            FED_ITEM.replace(
                "Federal Reserve issues FOMC statement", "  \n "
            ),
            FED_ITEM.replace(
                "https://www.federalreserve.gov/newsevents/"
                "pressreleases/monetary20251210a.htm",
                "  ",
            ),
        ):
            self.assertEqual(
                parse_extra("news", "fed", fed(broken + FED_ITEM)),
                parse_extra("news", "fed", fed(FED_ITEM)),
            )

    def test_iso8601_pubdate(self):
        item = FED_ITEM.replace(
            "Wed, 10 Dec 2025 19:00:00 GMT", "2025-12-10T19:00:00Z"
        )
        rows = parse_extra("news", "fed", fed(item))
        self.assertEqual(rows[0]["published"], "2025-12-10T19:00:00+00:00")

    def test_relative_link_resolved_against_fed_host(self):
        item = FED_ITEM.replace("https://www.federalreserve.gov", "")
        rows = parse_extra("news", "fed", fed(item))
        self.assertEqual(
            rows[0]["url"],
            "https://www.federalreserve.gov/newsevents/pressreleases/"
            "monetary20251210a.htm",
        )
        protocol_relative = FED_ITEM.replace(
            "https://www.federalreserve.gov", "//www.federalreserve.gov"
        )
        rows = parse_extra("news", "fed", fed(protocol_relative))
        self.assertTrue(rows[0]["url"].startswith("https://www."))

    def test_long_headline_accepted(self):
        item = FED_ITEM.replace(
            "Federal Reserve issues FOMC statement", "Release " * 200
        )
        rows = parse_extra("news", "fed", fed(item))
        self.assertTrue(rows[0]["headline"].startswith("Release"))

    def test_fail_closed_rules_stay(self):
        for link in (
            "javascript:alert(1)",
            "https://evil.example/x.htm",
            "//evil.example/x.htm",
            "http://www.federalreserve.gov/x.htm",
        ):
            item = FED_ITEM.replace(
                "https://www.federalreserve.gov/newsevents/"
                "pressreleases/monetary20251210a.htm",
                link,
            )
            with self.assertRaises(ValueError, msg=link):
                parse_extra("news", "fed", fed(item))
        garbage_date = FED_ITEM.replace(
            "Wed, 10 Dec 2025 19:00:00 GMT", "next Wednesday-ish"
        )
        with self.assertRaises(ValueError):
            parse_extra("news", "fed", fed(garbage_date))


def funds(fields, data):
    return json.dumps({"fields": fields, "data": data}).encode()


FUND_FIELDS = ["cik", "seriesId", "classId", "symbol"]
FUND_ROW = [2110, "S000009184", "C000024954", "LACAX"]


class Funds(unittest.TestCase):
    def test_realistic_row_and_missing_symbol(self):
        rows = parse_extra(
            "funds",
            "US",
            funds(
                FUND_FIELDS,
                [FUND_ROW, [2110, "S000009184", "C000024955", None],
                 [2110, "S000009184", "C000024956", ""]],
            ),
        )
        self.assertEqual(rows[0]["symbol"], "LACAX")
        self.assertIsNone(rows[1]["symbol"])
        self.assertIsNone(rows[2]["symbol"])

    def test_exact_duplicate_row_deduped(self):
        rows = parse_extra(
            "funds", "US", funds(FUND_FIELDS, [FUND_ROW, list(FUND_ROW)])
        )
        self.assertEqual(len(rows), 1)

    def test_integral_float_cik_from_reserialised_json(self):
        row = [2110.0, "S000009184", "C000024954", "LACAX"]
        rows = parse_extra("funds", "US", funds(FUND_FIELDS, [row]))
        self.assertEqual(rows[0]["cik"], 2110)
        bad = [2110.5, "S000009184", "C000024954", "LACAX"]
        # Bad record quarantined with a reason; no rest to serve
        # here, so the row list is empty (caller fails closed).
        rows, quarantine = parse_extra_quarantine(
            "funds", "US", funds(FUND_FIELDS, [bad])
        )
        self.assertEqual(rows, [])
        self.assertEqual(quarantine, [(0, "invalid_fund_cik")])

    def test_added_field_with_hyphenated_name_and_long_value(self):
        rows = parse_extra(
            "funds",
            "US",
            funds(
                FUND_FIELDS + ["series-name"],
                [FUND_ROW + ["Example " * 100]],
            ),
        )
        self.assertTrue(rows[0]["series-name"].startswith("Example"))

    def test_fail_closed_rules_stay(self):
        with self.assertRaises(ValueError):  # duplicate field name
            parse_extra(
                "funds", "US", funds(FUND_FIELDS + ["symbol"],
                                     [FUND_ROW + ["ABCX"]])
            )
        # Record-level badness quarantines with a stated reason
        # and the rest is served; it never kills the collector
        # and the bad record is never served.
        for fields, bad, reason in (
            (FUND_FIELDS + ["meta"], FUND_ROW + [{"a": 1}],
             "invalid_fund_value:meta"),  # nested value, flat schema
            (FUND_FIELDS, [2110], "invalid_fund_row"),  # width
            (FUND_FIELDS, [2110, "S1", "C1", "=cmd"],
             "invalid_fund_symbol"),  # formula-leading symbol
        ):
            good = FUND_ROW + (["ok"] if len(fields) > 4 else [])
            rows, quarantine = parse_extra_quarantine(
                "funds", "US", funds(fields, [good, bad])
            )
            self.assertEqual(len(rows), 1, reason)
            self.assertEqual(rows[0]["symbol"], "LACAX")
            self.assertEqual(quarantine, [(1, reason)])


FINRA_HEADER = (
    "Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market"
)


def finra(rows, trailer=None, header=FINRA_HEADER):
    count = len(rows) if trailer is None else trailer
    return ("\n".join([header] + rows + [str(count)])).encode()


class Finra(unittest.TestCase):
    def test_consolidated_market_is_a_facility_list(self):
        # Real CNMS rows list every reporting facility, comma-joined.
        rows = parse_extra(
            "finra",
            "2025-12-31",
            finra(
                [
                    "20251231|AAPL|100|0|200|B,Q,N",
                    "20251231|ABRpD|10|0|20|Q,N",
                    "20251231|AAC/WS|5|0|9|Q",
                ]
            ),
        )
        self.assertEqual(rows[0]["facilities"], "B,Q,N")
        self.assertEqual(rows[1]["symbol"], "ABRpD")
        self.assertEqual(rows[2]["line"], 4)

    def test_zero_row_file_header_and_trailer_only(self):
        # FINRA still produces a file on a day with no short data.
        self.assertEqual(
            parse_extra("finra", "2025-12-31", finra([])), []
        )

    def test_trailing_blank_lines_and_trailer_whitespace(self):
        raw = finra(["20251231|AAPL|100|0|200|Q"], trailer="1 ")
        self.assertEqual(
            len(parse_extra("finra", "2025-12-31", raw + b"\n\n")), 1
        )

    def test_header_spacing_and_column_order(self):
        spaced = FINRA_HEADER.replace("|", " | ")
        rows = parse_extra(
            "finra",
            "2025-12-31",
            finra(["20251231|AAPL|100|0|200|Q"], header=spaced),
        )
        self.assertEqual(rows[0]["volume"], "200")
        reordered = (
            "Symbol|Date|TotalVolume|ShortVolume|"
            "ShortExemptVolume|Market"
        )
        rows = parse_extra(
            "finra",
            "2025-12-31",
            finra(["AAPL|20251231|200|100|0|B,Q"], header=reordered),
        )
        self.assertEqual(rows[0]["facilities"], "B,Q")

    def test_padded_fields_and_empty_market(self):
        rows = parse_extra(
            "finra",
            "2025-12-31",
            finra(
                [
                    " 20251231 | AAPL | 100 | 0 | 200 | B, Q ",
                    "20251231|MSFT|1|0|2|",
                ]
            ),
        )
        self.assertEqual(rows[0]["symbol"], "AAPL")
        self.assertEqual(rows[0]["facilities"], "B, Q")
        self.assertEqual(rows[1]["facilities"], "")

    def test_exact_duplicate_deduped_conflict_rejected(self):
        row = "20251231|AAPL|100|0|200|B,Q,N"
        rows = parse_extra("finra", "2025-12-31", finra([row, row]))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["line"], 2)
        with self.assertRaises(ValueError):
            parse_extra(
                "finra",
                "2025-12-31",
                finra([row, "20251231|AAPL|50|0|80|N"]),
            )

    def test_fail_closed_rules_stay(self):
        with self.assertRaises(ValueError):  # trailer count mismatch
            parse_extra(
                "finra", "2025-12-31",
                finra(["20251231|AAPL|100|0|200|Q"], trailer=2),
            )
        with self.assertRaises(ValueError):  # wrong session date
            parse_extra(
                "finra", "2025-12-31",
                finra(["20251230|AAPL|100|0|200|Q"]),
            )
        with self.assertRaises(ValueError):  # empty facility token
            parse_extra(
                "finra", "2025-12-31",
                finra(["20251231|AAPL|100|0|200|B,,Q"]),
            )
        with self.assertRaises(ValueError):  # non-numeric volume
            parse_extra(
                "finra", "2025-12-31",
                finra(["20251231|AAPL|NaN|0|200|Q"]),
            )
        with self.assertRaises(ValueError):  # unknown extra column
            parse_extra(
                "finra", "2025-12-31",
                finra(
                    ["20251231|AAPL|100|0|200|Q|x"],
                    header=FINRA_HEADER + "|Extra",
                ),
            )


NASDAQ_HEADER = (
    "Symbol|Security Name|Market Category|Test Issue|"
    "Financial Status|Round Lot Size|ETF|NextShares"
)
OTHER_HEADER = (
    "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|"
    "Round Lot Size|Test Issue|NASDAQ Symbol"
)
TRAILER = "File Creation Time: 1231202517:00|||||||"


def directory(rows, header=NASDAQ_HEADER, trailer=TRAILER):
    return ("\n".join([header] + rows + [trailer])).encode()


class Listings(unittest.TestCase):
    def test_realistic_nasdaq_and_other_rows(self):
        rows = listings(
            directory(["AAPL|Apple Inc. Common Stock|Q|N|N|100|N|N"])
        )
        self.assertEqual(rows[0]["exchange_code"], "Q")

    def test_blank_otherlisted_exchange_is_null_not_nasdaq(self):
        rows = listings(
            directory(
                ["XYZ|Example Corp Common Stock||XYZ|N|100|N|XYZ"],
                header=OTHER_HEADER,
            )
        )
        self.assertIsNone(rows[0]["exchange_code"])
        rows = listings(
            directory(
                [
                    "ABR$D|Arbor Realty Trust Preferred|N|ABRpD|"
                    "N|100|N|ABR-D",
                    "AAC.U|Ares Acquisition Units|N|AAC.U|N|100|N|AAC=",
                    "AAC.W|Ares Acquisition Warrants|N|AAC.WS|"
                    "N|100|N|AAC+",
                ],
                header=OTHER_HEADER,
            )
        )
        self.assertEqual(
            [r["symbol"] for r in rows], ["ABR$D", "AAC.U", "AAC.W"]
        )

    def test_integrated_platform_suffix_symbols(self):
        # Nasdaq integrated symbology: + warrants, = units,
        # ^ rights, # when-issued. Suffix position only; a
        # formula-leading symbol stays rejected (pinned below).
        rows = listings(
            directory(
                [
                    "AAC+|Example Warrants|Q|N|N|100|N|N",
                    "AAC=|Example Units|Q|N|N|100|N|N",
                    "AAC^|Example Rights|Q|N|N|100|N|N",
                    "AAC#|Example When Issued|Q|N|N|100|N|N",
                ]
            )
        )
        self.assertEqual(len(rows), 4)

    def test_trailing_blank_lines_and_trailer_whitespace(self):
        raw = directory(
            ["AAPL|Apple|Q|N|N|100|N|N"],
            trailer="  " + TRAILER,
        )
        self.assertEqual(len(listings(raw + b"\n\n")), 1)

    def test_header_spacing(self):
        rows = listings(
            directory(
                ["AAPL|Apple|Q|N|N|100|N|N"],
                header=NASDAQ_HEADER.replace("|", " | "),
            )
        )
        self.assertEqual(rows[0]["symbol"], "AAPL")

    def test_padded_and_lowercase_flags(self):
        rows = listings(
            directory(
                [
                    "AAPL|Apple|Q|N |N|100|n|N",
                    "ZZZT|Test Issue Row|Q|y|N|100|N|N",
                    "MSFT|Microsoft|Q|n|N|100|Y |N",
                ]
            )
        )
        self.assertEqual([r["symbol"] for r in rows], ["AAPL", "MSFT"])
        self.assertFalse(rows[0]["etf"])
        self.assertTrue(rows[1]["etf"])

    def test_long_and_missing_security_name(self):
        rows = listings(
            directory(
                [
                    "AAPL|" + "Example " * 100 + "|Q|N|N|100|N|N",
                    "MSFT||Q|N|N|100|N|N",
                ]
            )
        )
        self.assertTrue(rows[0]["name"].startswith("Example"))
        self.assertIsNone(rows[1]["name"])

    def test_fail_closed_rules_stay(self):
        with self.assertRaises(ValueError):  # no trailer: truncated
            listings(b"Symbol|Test Issue\nAAPL|N")
        with self.assertRaises(ValueError):  # formula-leading symbol
            listings(directory(["=cmd|Evil|Q|N|N|100|N|N"]))
        with self.assertRaises(ValueError):  # extra columns in a row
            listings(
                directory(["AAPL|Apple | Inc.|Q|N|N|100|N|N"])
            )
        with self.assertRaises(ValueError):  # duplicate header name
            listings(
                directory(
                    ["AAPL|Apple|Q|N|N|100|N|N"],
                    header=NASDAQ_HEADER.replace(
                        "Security Name", "Symbol"
                    ),
                )
            )
        with self.assertRaises(ValueError):  # invalid ETF flag value
            listings(directory(["AAPL|Apple|Q|N|N|100|X|N"]))


if __name__ == "__main__":
    unittest.main()
