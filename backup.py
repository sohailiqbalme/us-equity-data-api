"""Create a consistent local backup and verify its structural integrity.

The source database is opened read-only (SQLite URI mode=ro), so a backup
never writes to, locks for writing, or creates the live database. The
destination is created exclusively with 0600 permissions, checked with
PRAGMA integrity_check, and its SHA-256 is printed so the backup can be
verified later. The backup itself is not encrypted; store it like the
database it came from.
"""

import argparse
import hashlib
import os
import sqlite3
from pathlib import Path
from urllib.parse import quote

from ingest import DB


def backup(path, source=None):
    source = Path(DB if source is None else source)
    path = Path(path)
    if not source.is_file():
        raise FileNotFoundError(source)
    with os.fdopen(os.open(path, os.O_EXCL | os.O_CREAT | os.O_WRONLY, 0o600), "wb"):
        pass
    try:
        uri = "file:" + quote(str(source.resolve())) + "?mode=ro"
        with sqlite3.connect(uri, uri=True) as src, sqlite3.connect(path) as dst:
            src.backup(dst)
            if dst.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise RuntimeError("invalid backup")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        print("backup integrity OK")
        print(f"sha256 {digest}  {path}")
        return digest
    except Exception:
        path.unlink(missing_ok=True)
        raise


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("destination", type=Path)
    backup(p.parse_args().destination)
