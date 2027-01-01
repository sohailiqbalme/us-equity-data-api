"""Operator CLI. No caller-controlled URLs in the public API."""

import argparse
import hashlib
import inspect
import json
import os
import re
import stat
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from us_equity_data_api.collectors.sec import SourceUnavailableError, download, fetch, fetch_submissions, load_env, record_source_unavailable, save
from us_equity_data_api.refresh import writer_lock
from us_equity_data_api.collectors.sources import FEEDS, parse_extra

MAX_FILE = 64 * 1024 * 1024
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.$-]{0,23}$")


def _record_source_unavailable(kind, key, exc):
    """Persist a source-unavailable failure for the API read path.

    fetch() already records it in jobs; recording again here is
    idempotent and covers a fetch layer that raised before it
    could persist, so /v1/status and /v1/data/<dataset>/<key>
    state the reason instead of a bare failure/404. Best effort:
    a persistence error must not mask the stated reason/exit.
    Only the sanitized reason code is stored (see sec.py).
    """
    try:
        record_source_unavailable(
            kind, key, getattr(exc, "reason", None)
        )
    except Exception:  # noqa: BLE001 - exit reason still stated
        pass


def _save(kind, key, url, raw, **provenance):
    """Call ingest.save with contract kwargs when it accepts them."""
    params = inspect.signature(save).parameters
    if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        provenance = {k: v for k, v in provenance.items() if k in params}
    return save(kind, key, url, raw, **provenance)


def read_local_file(path, cap=MAX_FILE):
    """Read an operator file: regular files only, size-capped."""
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("not a regular file")
        if info.st_size > cap:
            raise ValueError("file exceeds size cap")
        chunks = []
        total = 0
        while True:
            chunk = os.read(fd, 1024 * 1024)
            if not chunk:
                break
            total += len(chunk)
            if total > cap:
                raise ValueError("file exceeds size cap")
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def filings(cik, kind, limit):
    forms = {
        "insiders": {"3", "4", "5"},
        "holdings": {"13F-HR"},
        "exposure": {"10-K", "10-Q"},
    }[kind]
    # Full history: recent merged with every filings.files archive
    # page, deduplicated by accession. Missing pages are failures,
    # never a silently truncated scan.
    _, table, missing_archives = fetch_submissions(cik, fetch_fn=fetch)
    count = 0
    attempts = 0
    failures = [("archive:" + name, "missing") for name in missing_archives]
    # One bad filing must not abort later ones; bound total attempts so a
    # long run of bad filings cannot scan the whole recent table.
    max_attempts = max(limit + 10, limit * 5)
    for i, form in enumerate(table["form"]):
        if count >= limit or attempts >= max_attempts:
            break
        if form.removesuffix("/A") not in forms:
            continue
        attempts += 1
        accession = table["accessionNumber"][i]
        try:
            if not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession):
                raise ValueError("bad accession")
            root = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace('-', '')}/"
            name = table["primaryDocument"][i].split("/")[-1]
            if kind == "holdings":
                items = json.loads(download(root + "index.json"))["directory"][
                    "item"
                ]
                names = [
                    e["name"]
                    for e in items
                    if isinstance(e.get("name"), str)
                    and e["name"].endswith(".xml")
                    and e["name"] != name
                ]
                if len(names) != 1:
                    raise ValueError("ambiguous information table")
                name = names[0]
            if not re.fullmatch(r"[\w.-]+\.(xml|htm|html)", name):
                raise ValueError("invalid document")
            # Key carries the CIK so the parser can verify filing identity.
            fetch(kind, cik + "-" + accession, root + name)
            count += 1
        except Exception as exc:  # keep collecting later filings
            failures.append((str(accession), type(exc).__name__))
    if failures:
        raise SystemExit(f"filing failures: {failures}")
    if count == 0:
        raise ValueError("no matching filings")


def _signals(key):
    url = "http://127.0.0.1:8080/v1/signals?company=" + key
    cmd = [
        "curl",
        "-qfsS",
        "--noproxy",
        "*",
        "--proto",
        "=http",
        "--max-time",
        "12",
        "--max-filesize",
        "8000000",
    ]
    header = b""
    token = os.environ.get("NEWS_API_KEY")
    if token:
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", token):
            raise ValueError("invalid NEWS_API_KEY")
        cmd += ["-H", "@-"]  # secret via stdin, never argv
        header = ("Authorization: Bearer " + token + "\n").encode()
    raw = subprocess.check_output(cmd + [url], input=header)
    parse_extra("signals", key, raw)  # validate before storing
    _save(
        "signals",
        key,
        url,
        raw,
        retrieved_at=datetime.now(UTC).isoformat(),
    )


def main():
    load_env()  # .env on start; real env wins
    p = argparse.ArgumentParser()
    p.add_argument(
        "dataset",
        choices=sorted(
            {k for k, _ in FEEDS}
            | {
                "prices",
                "actions",
                "signals",
                "insiders",
                "holdings",
                "exposure",
                "feeds",
            }
        ),
    )
    p.add_argument("key", nargs="?")
    p.add_argument("--file", type=Path)
    p.add_argument("--source")
    p.add_argument("--limit", type=int, choices=range(1, 51), default=1)
    a = p.parse_args()
    k = a.dataset
    with writer_lock():
        if k == "feeds":
            failed = []
            for (dataset, key), url in FEEDS.items():
                try:
                    fetch(dataset, key, url)
                except (
                    ArithmeticError,
                    ValueError,
                    LookupError,
                    OSError,
                    subprocess.SubprocessError,
                    TypeError,
                    SyntaxError,
                    SourceUnavailableError,
                ) as e:
                    if isinstance(e, SourceUnavailableError):
                        _record_source_unavailable(dataset, key, e)
                    # Stated reason (e.g. source_unavailable_http_403
                    # for notices), never a silent empty success.
                    failed.append(
                        (dataset, key,
                         getattr(e, "reason", None)
                         or type(e).__name__)
                    )
            if failed:
                raise SystemExit(str(failed))
        elif (k, a.key) in FEEDS:
            try:
                fetch(k, a.key, FEEDS[k, a.key])
            except SourceUnavailableError as e:
                _record_source_unavailable(k, a.key, e)
                # e.g. notices HTTP 403: stated reason, non-zero
                # exit, prior snapshot (if any) left untouched.
                # The reason is persisted in jobs so the API
                # surfaces it (status + dataset), not only here.
                raise SystemExit(
                    f"{k} {a.key}: {e.reason} ({e})"
                ) from None
        elif k in ("insiders", "holdings", "exposure"):
            if not re.fullmatch(r"[0-9]{1,10}", a.key or ""):
                p.error("supply CIK")
            filings(a.key.zfill(10), k, a.limit)
        elif k in ("prices", "actions", "signals"):
            if not SYMBOL_RE.fullmatch(a.key or ""):
                p.error("supply uppercase ticker")
            if k == "signals":
                _signals(a.key)
            else:
                if not a.source or not a.file:
                    p.error("supply --file and --source")
                url = a.source
                parts = urlsplit(url)
                if (
                    parts.scheme != "https"
                    or not parts.hostname
                    or parts.username
                    or parts.password
                    or parts.query
                    or parts.fragment
                    or len(url) > 2048
                    or any(c.isspace() or ord(c) < 32 for c in url)
                ):
                    p.error(
                        "use a public HTTPS citation without credentials or query"
                    )
                raw = read_local_file(a.file)
                # Honest provenance: the citation is operator-supplied and
                # unverified; the revision is the local file digest and
                # retrieval time is unknown (None), not "now".
                _save(
                    k,
                    a.key,
                    url,
                    raw,
                    retrieved_at=None,
                    source_revision="file-sha256:"
                    + hashlib.sha256(raw).hexdigest(),
                )
                print("stored local file; citation URL unverified", flush=True)
        else:
            p.error("unknown feed key")


if __name__ == "__main__":
    main()
