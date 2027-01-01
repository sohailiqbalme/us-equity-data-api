"""Single bulk download. No per-symbol upstream calls."""

import argparse
import hashlib
import inspect
import io
import json
import re
import stat
from datetime import date
from zipfile import ZipFile

from collect import read_local_file
from market import archive, get, put
from refresh import writer_lock
from universe import audit

URL = "https://codeload.github.com/securities-js/market-data/zip/refs/heads/main"
PREFIX = "market-data-main/"
MAX_ZIP = 512 * 1024 * 1024
MAX_ENTRIES = 500_000
MAX_UNCOMPRESSED = 8 * 1024 * 1024 * 1024
MAX_ENTRY = 5_000_000
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.$-]{0,23}$")


def _put(*args, **provenance):
    params = inspect.signature(put).parameters
    if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        provenance = {k: v for k, v in provenance.items() if k in params}
    put(*args, **provenance)


def scan(years, path=None):
    years = list(years)
    if (
        not years
        or len(years) > 50
        or any(
            isinstance(y, bool) or not isinstance(y, int)
            or not 1900 <= y <= date.today().year + 1
            for y in years
        )
    ):
        raise ValueError("invalid years")
    contents = read_local_file(path, MAX_ZIP) if path else get(URL)
    if len(contents) > MAX_ZIP:
        raise ValueError("zip exceeds size cap")
    digest = hashlib.sha256(contents).hexdigest()
    revision = "zip-sha256:" + digest
    print("ZIP SHA256", digest)
    if path:
        print(
            "local zip stored under canonical source URL with "
            "source_revision recording the local file digest",
            flush=True,
        )

    def store(provider, kind, partition, url, raw, rows, rejected=()):
        # Actual source is the bulk zip, not the per-symbol URL that
        # archive() constructs; record the zip URL + digest revision.
        _put(
            provider, kind, partition, URL, raw, rows, rejected,
            source_revision=revision,
        )

    with ZipFile(io.BytesIO(contents)) as z:
        entries = z.infolist()
        if len(entries) > MAX_ENTRIES:
            raise ValueError("too many zip entries")
        names = [e.filename for e in entries]
        if len(set(names)) != len(names):
            raise ValueError("duplicate zip entry names")
        if sum(e.file_size for e in entries) > MAX_UNCOMPRESSED:
            raise ValueError("aggregate uncompressed size cap exceeded")
        for entry in entries:
            mode = entry.external_attr >> 16
            if stat.S_ISLNK(mode) or entry.flag_bits & 0x1:
                raise ValueError("symlink or encrypted zip entry")
            if (
                entry.file_size > 1024 * 1024
                and entry.compress_size
                and entry.file_size / entry.compress_size > 1000
            ):
                raise ValueError("implausible zip compression ratio")

        def read(name):
            entry = z.getinfo(PREFIX + name)
            if entry.file_size > MAX_ENTRY:
                raise ValueError("oversize entry")
            return z.read(entry)

        raw = read("index.json")
        manifest = json.loads(raw)
        if not isinstance(manifest, dict) or not manifest.get("symbols"):
            raise ValueError("invalid manifest")
        store("archive", "manifest", "US", URL, raw, [])
        summary, rows = audit(date.today().isoformat(), "archive")
        print(
            "archive source_last_available_date",
            summary.get("source_last_available_date"),
            flush=True,
        )
        failures = []
        listings = {r["symbol"]: r for r in rows if r["archive_symbol"]}
        symbols = sorted(listings)
        for t in symbols:
            if not SYMBOL_RE.fullmatch(t):
                failures.append((t, None, "invalid symbol"))
                continue
            for y in [None, *years]:
                name = f"us/symbol/{t}/" + (
                    "events.json" if y is None else f"prices/{y}.json"
                )
                try:
                    raw = read(name)
                except KeyError:
                    # In the manifest but no partition in the zip:
                    # missing, never zero/suspended.
                    failures.append((t, y, "not_in_source"))
                    continue
                try:
                    archive(
                        t, y, raw, store,
                        listing={"exchange_code": listings[t].get("venue")},
                    )
                except (KeyError, ValueError, TypeError, ArithmeticError) as e:
                    failures.append((t, y, "unknown: " + str(e)[:80]))
        print(
            "Checked",
            len(symbols),
            "ticker intersections. Missing or invalid partitions",
            len(failures),
        )
        for item in failures:
            print("UNAVAILABLE", *item)
        if failures:
            raise SystemExit(2)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("years", type=int, nargs="+")
    p.add_argument("--zip")
    a = p.parse_args()
    with writer_lock():
        scan(a.years, a.zip)
