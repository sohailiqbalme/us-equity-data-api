"""Issuer notices are kept on their actual date basis."""

import re
from datetime import datetime

from lxml import html

from us_equity_data_api.collectors.market import get, positive, put
from us_equity_data_api.refresh import writer_lock

APPLE = "https://investor.apple.com/dividend-history/default.aspx"
MAX_RAW = 32 * 1024 * 1024
MAX_NODES = 200_000
MAX_ROWS = 10_000


def day(text):
    text = re.sub(r"\s*,\s*", ", ", text).replace(".", "")
    for fmt in ("%B %d, %Y", "%b %d, %Y"):
        try:
            return (
                datetime.strptime(text.rstrip("*").replace("Sept ", "Sep "), fmt)
                .date()
                .isoformat()
            )
        except ValueError:
            continue
    raise ValueError("unknown issuer date: " + text[:80])


def apple(raw, store=put):
    if len(raw) > MAX_RAW:
        raise ValueError("oversize issuer page")
    doc = html.fromstring(
        raw, parser=html.HTMLParser(no_network=True, huge_tree=False)
    )
    if len(doc.xpath("//*")) > MAX_NODES:
        raise ValueError("too many HTML nodes")
    rows = []
    seen = set()
    for i, tr in enumerate(doc.xpath('//tr[td[@data-heading="Declared"]]')):
        if len(rows) >= MAX_ROWS:
            raise ValueError("too many issuer rows")
        cells = tr.xpath("./td")
        if len(cells) != 5:
            raise ValueError("unexpected issuer row shape")
        declared, record, payable, amount, kind = [
            " ".join(t.text_content().split()) for t in cells
        ]
        if len(kind) > 256 or len(amount) > 64:
            raise ValueError("oversize issuer field")
        row = {
            "symbol": "AAPL",
            "declared": day(declared),
            "record": day(record),
            "date": day(payable),
            "date_basis": "payable",
            "source_row": i,
        }
        if "Stock Split" in kind:
            a, b = kind.split()[0].split("-for-")
            row.update(
                type="split",
                numerator=positive(a),
                denominator=positive(b),
                date_basis="issuer split date",
            )
        elif "Cash" in kind and amount.startswith("$"):
            row.update(type="dividend", currency="USD", amount=positive(amount[1:]))
        else:
            raise ValueError("unknown action")
        identity = (row["date"], row["type"])
        if identity in seen:
            raise ValueError("duplicate issuer action date")
        seen.add(identity)
        rows.append(row)
    if not rows:
        raise ValueError("no issuer rows")
    store("apple", "actions", "AAPL", APPLE, raw, rows)


if __name__ == "__main__":
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    with writer_lock():
        apple(get(APPLE))
