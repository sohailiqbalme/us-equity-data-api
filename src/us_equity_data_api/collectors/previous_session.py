"""Check for prior daily records among gaps without copying historical prices forward."""

import argparse
import csv
import io
import json
import os
import re
import tempfile
from datetime import date
from pathlib import Path

from us_equity_data_api.collectors.feeds import read_local_file
from us_equity_data_api.collectors.dolt import address, decode, fetch
from us_equity_data_api.api.provenance import sha

MAX_SUMMARY = 10 * 1024 * 1024
MAX_EVIDENCE = 64 * 1024 * 1024
MAX_GAPS = 100_000
SYMBOL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.$\-/]{0,23}$")


def _write_atomic(folder, name, text):
    """Temp file (O_EXCL via mkstemp) in the same dir, then replace.

    os.replace swaps the directory entry itself, so a pre-existing
    symlink at the output path is replaced, never followed.
    """
    fd, tmp = tempfile.mkstemp(dir=folder, prefix=".prior-session-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, folder / name)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def compare(day, prior, folder, loader=fetch):
    if prior >= day:
        raise ValueError("prior date must precede target")
    folder = Path(folder)
    if not folder.is_dir():
        raise ValueError("gap folder missing")
    summary = json.loads(
        read_local_file(folder / "gap-summary.json", MAX_SUMMARY)
    )
    evidence = read_local_file(folder / "gap-evidence.csv", MAX_EVIDENCE)
    gaps = list(csv.DictReader(io.StringIO(evidence.decode("utf-8-sig"))))
    if len(gaps) > MAX_GAPS:
        raise ValueError("too many gap rows")
    if not isinstance(summary, dict):
        raise ValueError("gap inventory mismatch")
    names = [row.get("symbol") for row in gaps]
    if (
        summary.get("session") != day.isoformat()
        or not isinstance(summary.get("unpriced"), int)
        or len(set(names)) != len(names)
        or len(names) != summary["unpriced"]
    ):
        raise ValueError("gap inventory mismatch")
    if not all(
        isinstance(name, str) and SYMBOL_RE.fullmatch(name) for name in names
    ):
        raise ValueError("unsafe ticker")
    records = set()
    pages = []
    for offset in range(0, len(names), 156):
        batch = names[offset : offset + 156]
        symbols = ",".join("'" + t + "'" for t in batch)
        where = f"ohlcv where date = '{prior}' and act_symbol in ({symbols})"
        # Expected-count query first, so a truncated page is detected
        # instead of being read as "no prior bar".
        count_query = "select count(*) as n from " + where
        count_raw = loader(count_query, "master")
        count_rows = decode(count_raw, count_query, "master")
        if len(count_rows) != 1:
            raise ValueError("invalid count response")
        expected = int(count_rows[0]["n"])
        if not 0 <= expected <= len(batch):
            raise ValueError("implausible expected count")
        query = (
            "select act_symbol,date from "
            + where
            + " order by act_symbol"
        )
        raw = loader(query, "master")
        matches = decode(raw, query, "master")
        if len(matches) != expected:
            raise ValueError("truncated page: count mismatch")
        for row in matches:
            symbol = row["act_symbol"]
            if symbol not in batch or symbol in records or row["date"] != str(prior):
                raise ValueError("unexpected row")
            records.add(symbol)
        pages.append(
            {
                "url": address(query),
                "digest": sha(raw),
                "count_url": address(count_query),
                "count_digest": sha(count_raw),
                "expected": expected,
                "returned": len(matches),
                "symbols": [r["act_symbol"] for r in matches],
            }
        )
    positive = {r["symbol"] for r in gaps if r.get("positive_volume_observed") == "True"}
    result = {
        "session": str(day),
        "comparison": str(prior),
        "gap_count": len(gaps),
        "prior_bar_present": len(records),
        "prior_bar_and_current_volume": len(records & positive),
        "prior_bar_or_current_volume": len(records | positive),
        "no_positive_evidence_in_either": len(names) - len(records | positive),
        "scope": "Prior bar presence only. Never substitute a prior value or assume no trades from an absence.",
        "pages": pages,
    }
    _write_atomic(folder, "prior-session.json", json.dumps(result, indent=2))
    return result


if __name__ == "__main__":
    from us_equity_data_api.collectors.sec import load_env

    load_env()  # .env on start; real env wins
    p = argparse.ArgumentParser()
    p.add_argument("day", type=date.fromisoformat)
    p.add_argument("prior", type=date.fromisoformat)
    p.add_argument("folder", type=Path)
    a = p.parse_args()
    print(compare(a.day, a.prior, a.folder)["prior_bar_present"])
