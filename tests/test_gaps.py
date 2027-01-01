import unittest

from us_equity_data_api.collectors.gaps import aliases, csv_safe, match, parse_volume


class Activity(unittest.TestCase):
    def test_formula_escaping(self):
        for value in ("=cmd", " =cmd", "\t+cmd", "\r@cmd", "|cmd", "%cmd"):
            self.assertEqual(csv_safe(value), "'" + value)
        self.assertEqual(csv_safe("AAPL"), "AAPL")
        self.assertEqual(csv_safe(None), None)

    def test_empty_match_not_zero(self):
        self.assertEqual(
            match("A", [], aliases({"A": []}), {}), ("no_matching_record", None)
        )

    def test_verified_case_sensitive_alias(self):
        names = {"GLU$B": ["GLUpB", "GLU-B"]}
        self.assertEqual(
            match("GLU$B", names["GLU$B"], aliases(names), {"GLUpB": 1}),
            ("directory_alias", 1),
        )
        self.assertEqual(
            match("GLU$B", names["GLU$B"], aliases(names), {"GLUPB": 1})[0],
            "no_matching_record",
        )

    def test_reject_ambiguous_symbol(self):
        names = {"T.A": ["T-A"], "T-A": []}
        self.assertEqual(
            match("T.A", names["T.A"], aliases(names), {"T-A": 2})[0], "ambiguous"
        )

    def test_preserve_fraction(self):
        header = b"Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market\n"
        body = header + b"20261231|A|4|0|24.2500|Q\n1"
        self.assertEqual(parse_volume("2026-12-31", body)[0]["volume"], "24.2500")
        for bad in [
            body[:-1] + b"2",
            body.replace(b"20261231", b"20261230"),
            body.replace(b"24.2500", b"NaN"),
        ]:
            with self.assertRaises(ValueError):
                parse_volume("2026-12-31", bad)
