"""Create and restore consistent local SQLite backups.

Backup: the source database is opened read-only (SQLite URI
mode=ro), so a backup never writes to, locks for writing, or
creates the live database. The destination is created exclusively
with 0600 permissions, checked with PRAGMA integrity_check, and its
SHA-256 is printed so the backup can be verified later.

Restore: the backup file is verified first (integrity_check, plus
the SHA-256 when the operator supplies the digest printed at backup
time), then copied through SQLite's backup API into a destination
created exclusively with 0600 permissions and integrity-checked
again. An existing destination is refused unless ``overwrite=True``
is explicit, in which case the restored copy is built beside it
and atomically replaced over it only after it verifies -- a failed
restore never destroys the previous database. Restoring onto the
backup file itself is always refused.

Neither file is encrypted; store backups and restored databases
like the database they came from, and never commit them (they
contain collected provider data; see NOTICE).

CLI:
    python backup.py DEST                       # back up $DATA_DB
    python backup.py --restore BACKUP DEST      # restore
    python backup.py --restore --overwrite --sha256 HEX BACKUP DEST
"""

import argparse
import hashlib
import os
import sqlite3
import sys
import tempfile
from pathlib import Path
from urllib.parse import quote

from us_equity_data_api.collectors import sec as _sec
from us_equity_data_api.collectors.sec import DB


def _readonly_uri(path):
    return "file:" + quote(str(Path(path).resolve())) + "?mode=ro"


def _integrity_ok(path):
    with sqlite3.connect(_readonly_uri(path), uri=True) as db:
        return db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]


def _sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def backup(path, source=None):
    # _sec.DB, not the import-time DB name: load_env() may have
    # re-resolved it from .env after this module was imported.
    source = Path(_sec.DB if source is None else source)
    path = Path(path)
    if not source.is_file():
        raise FileNotFoundError(source)
    with os.fdopen(os.open(path, os.O_EXCL | os.O_CREAT | os.O_WRONLY, 0o600), "wb"):
        pass
    try:
        with sqlite3.connect(_readonly_uri(source), uri=True) as src, sqlite3.connect(path) as dst:
            src.backup(dst)
            if dst.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise RuntimeError("invalid backup")
        digest = _sha256(path)
        print("backup integrity OK")
        print(f"sha256 {digest}  {path}")
        return digest
    except Exception:
        path.unlink(missing_ok=True)
        raise


def verify_backup(path, expected_sha256=None):
    """Verify a backup file; return its SHA-256 digest.

    Raises FileNotFoundError for a missing file and RuntimeError for
    a digest mismatch or a failed integrity_check. Read-only: the
    backup file is never modified.
    """
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(path)
    digest = _sha256(path)
    if expected_sha256 is not None and digest != str(expected_sha256).strip().lower():
        raise RuntimeError(
            f"backup sha256 mismatch: expected {expected_sha256}, got {digest}"
        )
    if not _integrity_ok(path):
        raise RuntimeError(f"backup failed integrity_check: {path}")
    return digest


def restore(backup_path, destination, overwrite=False, expected_sha256=None):
    """Restore ``backup_path`` to ``destination``; return its SHA-256.

    The digest returned is of the restored destination file (SQLite
    may rewrite header counters during the copy, so it can differ
    from the backup file's digest; ``expected_sha256`` is checked
    against the backup file before copying).
    """
    backup_path = Path(backup_path)
    destination = Path(destination)
    verify_backup(backup_path, expected_sha256)
    if backup_path.resolve() == destination.resolve():
        raise RuntimeError("refusing to restore a backup onto itself")
    if destination.exists() and not overwrite:
        raise FileExistsError(
            f"destination exists: {destination} "
            "(pass overwrite=True / --overwrite to replace it)"
        )
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=destination.parent, prefix=".restore-", suffix=".sqlite"
    )
    os.close(fd)
    tmp = Path(tmp_name)
    try:
        os.chmod(tmp, 0o600)
        with sqlite3.connect(_readonly_uri(backup_path), uri=True) as src, sqlite3.connect(tmp) as dst:
            src.backup(dst)
            if dst.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise RuntimeError("restored database failed integrity_check")
        os.chmod(tmp, 0o600)
        if destination.exists():
            os.replace(tmp, destination)  # only reached with overwrite=True
        else:
            # Exclusive create semantics: link fails if a destination
            # appeared while we were copying, instead of clobbering it.
            os.link(tmp, destination)
            tmp.unlink()
        os.chmod(destination, 0o600)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    digest = _sha256(destination)
    print("restore integrity OK")
    print(f"sha256 {digest}  {destination}")
    return digest


def main(argv=None):
    _sec.load_env()  # .env on start; real env wins
    parser = argparse.ArgumentParser(
        description="Back up the SQLite store, or restore a backup."
    )
    parser.add_argument(
        "--restore", action="store_true",
        help="restore BACKUP to DEST instead of backing up $DATA_DB to DEST",
    )
    parser.add_argument(
        "--overwrite", action="store_true",
        help="with --restore, replace an existing DEST (only after the "
             "restored copy verifies)",
    )
    parser.add_argument(
        "--sha256", metavar="HEX",
        help="with --restore, require the backup file to hash to HEX "
             "(the digest printed when the backup was made)",
    )
    parser.add_argument("paths", nargs="+", metavar="PATH",
                        help="DEST for a backup; BACKUP DEST for --restore")
    args = parser.parse_args(argv)
    try:
        if args.restore:
            if len(args.paths) != 2:
                parser.error("--restore needs exactly BACKUP and DEST")
            restore(args.paths[0], args.paths[1],
                    overwrite=args.overwrite, expected_sha256=args.sha256)
        else:
            if args.overwrite or args.sha256:
                parser.error("--overwrite/--sha256 only apply with --restore")
            if len(args.paths) != 1:
                parser.error("backup needs exactly one DEST")
            backup(Path(args.paths[0]))
    except (FileNotFoundError, FileExistsError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
