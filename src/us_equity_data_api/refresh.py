"""One scheduled cycle for Linux/macOS. Nonzero status means at least one job failed.

Jobs are grouped by provider/source and groups run concurrently
(bounded by ``REFRESH_PARALLEL``, default 4); jobs inside one group
run sequentially so per-provider sleeps and rate limits still hold.
One job or group failing or timing out never stops the others.

Environment values are validated before they reach any argv, so a value
like ``--help`` or ``-rf`` can never become an option for a child job.
Manual collector entrypoints share the same writer lock (see
``writer_lock``); refresh sets ``DATA_LOCK_HELD=1`` for its children so
they do not try to re-acquire it. Note: manual ``market.py`` archive
runs are core-owned and not locked; scheduled runs are covered by the
refresh lock held for the whole cycle.
"""

import contextlib
import fcntl
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from us_equity_data_api.collectors import sec as ingest

SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.$-]{0,23}$")
CIK_RE = re.compile(r"^[0-9]{1,10}$")


@contextlib.contextmanager
def writer_lock():
    """Single-writer flock next to the database; fail fast if held."""
    if os.getenv("DATA_LOCK_HELD") == "1":
        yield
        return
    with open(str(ingest.DB) + ".lock", "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit(
                "another data writer holds the lock; not starting"
            ) from None
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def _symbols(env, name, default=""):
    values = env.get(name, default).split()
    for value in values:
        if value.startswith("-") or not SYMBOL_RE.fullmatch(value):
            raise ValueError(f"invalid symbol in {name}: {value!r}")
    return values


def _ciks(env, name):
    values = env.get(name, "").split()
    for value in values:
        if value.startswith("-") or not CIK_RE.fullmatch(value):
            raise ValueError(f"invalid CIK in {name}: {value!r}")
    return values


def _flag(env, name, default="no"):
    value = env.get(name, default)
    if value not in ("yes", "no"):
        raise ValueError(f"{name} must be yes or no")
    return value == "yes"


def job_timeout(env=None):
    env = os.environ if env is None else env
    raw = env.get("REFRESH_JOB_TIMEOUT", "3600")
    if not re.fullmatch(r"\d{1,6}", raw or "") or not 1 <= int(raw) <= 86400:
        raise ValueError("REFRESH_JOB_TIMEOUT must be 1..86400 seconds")
    return int(raw)


def parallel_limit(env=None):
    """Max provider groups running at once (REFRESH_PARALLEL, 1..16)."""
    env = os.environ if env is None else env
    raw = env.get("REFRESH_PARALLEL", "4")
    if not re.fullmatch(r"\d{1,2}", raw or "") or not 1 <= int(raw) <= 16:
        raise ValueError("REFRESH_PARALLEL must be 1..16")
    return int(raw)


def build_jobs(env=None, today=None):
    """Validated job argv list from environment values."""
    env = os.environ if env is None else env
    today = date.today() if today is None else today
    symbols = _symbols(env, "SYMBOLS", "AAPL")
    jobs = [
        ["-m", "us_equity_data_api.collectors.sec", "--directory", "--", *symbols],
        ["-m", "us_equity_data_api.collectors.feeds", "feeds"],
        ["-m", "us_equity_data_api.collectors.sec", "--year", str(today.year)],
    ]
    for var, kind in [
        ("ISSUER_CIKS", "insiders"),
        ("ISSUER_CIKS", "exposure"),
        ("MANAGER_CIKS", "holdings"),
    ]:
        jobs.extend([["-m", "us_equity_data_api.collectors.feeds", kind, "--", s] for s in _ciks(env, var)])
    jobs.extend(
        ["-m", "us_equity_data_api.collectors.feeds", "signals", "--", s]
        for s in _symbols(env, "NEWS_SYMBOLS")
    )
    if _flag(env, "DOLT_DAILY", "yes"):
        jobs.append(["-m", "us_equity_data_api.collectors.dolt"])
    if env.get("FINRA_SESSION"):
        session = date.fromisoformat(env["FINRA_SESSION"]).isoformat()
        jobs.append(["-m", "us_equity_data_api.collectors.gaps", session])
    if _flag(env, "APPLE_NOTICES"):
        jobs.append(["-m", "us_equity_data_api.collectors.issuer"])
    if _flag(env, "ARCHIVE_BULK"):
        jobs.append(["-m", "us_equity_data_api.collectors.archive", str(today.year - 1), str(today.year)])
    elif env.get("ARCHIVE_SYMBOLS"):
        # market.py takes symbols then --year flags, so "--" cannot be
        # used here; the symbol validation above is the guard.
        jobs.append(
            [
                "-m", "us_equity_data_api.collectors.market",
                *_symbols(env, "ARCHIVE_SYMBOLS"),
                "--year",
                str(today.year - 1),
                "--year",
                str(today.year),
            ]
        )
    if _flag(env, "MASSIVE_AUTHORIZED"):
        jobs.append(
            [
                "-m", "us_equity_data_api.collectors.market",
                "--massive",
                str(today - timedelta(days=5)),
                str(today - timedelta(days=1)),
            ]
        )
    return jobs


def job_group(command):
    """Provider/source group for one build_jobs() command.

    Jobs sharing a group run sequentially (their upstream sleeps and
    rate limits are per provider); different groups may overlap.
    Unknown commands form their own group named after the program, so
    an unrecognised job never serialises behind an unrelated one.
    """
    if not command:
        return "other"
    argv = [str(arg) for arg in command]
    if len(argv) >= 2 and argv[0] == "-m":
        program, args = argv[1], argv[2:]
    else:
        program, args = Path(argv[0]).name, argv[1:]
    if program in ("ingest.py", "us_equity_data_api.collectors.sec"):
        return "treasury" if "--year" in args else "sec-ingest"
    if program in ("collect.py", "us_equity_data_api.collectors.feeds"):
        kind = args[0] if args else ""
        if kind in ("feeds", "insiders", "exposure", "holdings", "signals"):
            return kind
        return "collect"
    if program in ("dolt.py", "us_equity_data_api.collectors.dolt"):
        return "dolt"
    if program in ("gaps.py", "us_equity_data_api.collectors.gaps"):
        return "finra-gaps"
    if program in ("issuer.py", "us_equity_data_api.collectors.issuer"):
        return "issuer"
    if program in ("backfill.py", "us_equity_data_api.collectors.archive"):
        return "archive"
    if program in ("market.py", "us_equity_data_api.collectors.market"):
        return "massive" if "--massive" in args else "archive"
    base = program.removesuffix(".py")
    return base.rsplit(".", 1)[-1] or "other"


def _normalize_job(job):
    """Accept a plain command, a (group, command) pair, or a dict.

    The pair/dict forms let callers (and tests) state the group
    explicitly instead of relying on job_group() inference.
    """
    if isinstance(job, dict):
        return str(job["group"]), list(job["command"])
    if (
        isinstance(job, tuple)
        and len(job) == 2
        and isinstance(job[0], str)
        and isinstance(job[1], (list, tuple))
    ):
        return job[0], list(job[1])
    command = list(job)
    return job_group(command), command


def group_jobs(jobs):
    """Ordered {group: [(index, command), ...]} preserving job order."""
    groups = {}
    for index, job in enumerate(jobs):
        group, command = _normalize_job(job)
        groups.setdefault(group, []).append((index, command))
    return groups


def _default_runner(command, timeout, env):
    return subprocess.run(
        [sys.executable, *command],
        check=False,
        timeout=timeout,
        env=env,
    ).returncode


def run_jobs(jobs, timeout=None, env=None, parallel=None, runner=None):
    """Run jobs grouped by provider; return per-job results in job order.

    Groups run concurrently, bounded by ``parallel`` (default from
    REFRESH_PARALLEL); jobs within a group run sequentially. A job
    that fails, times out, or cannot even start is recorded and never
    stops other jobs or groups. Each result keeps the historical
    ``command``/``returncode`` fields and adds ``group`` and
    ``duration_seconds``; timeouts record returncode ``"timeout"``
    and spawn/runner errors record ``"error"`` plus an ``error``
    message. ``runner(command, timeout, env) -> returncode`` is
    injectable so tests can pass full argv commands (for example
    ``[sys.executable, "-c", ...]``) with a plain subprocess runner.
    """
    if timeout is None:
        timeout = job_timeout(env)
    if not isinstance(timeout, (int, float)) or isinstance(timeout, bool):
        raise ValueError("timeout must be a positive number of seconds")
    if timeout <= 0:
        raise ValueError("timeout must be a positive number of seconds")
    if parallel is None:
        parallel = parallel_limit(env)
    if (
        not isinstance(parallel, int)
        or isinstance(parallel, bool)
        or not 1 <= parallel <= 16
    ):
        raise ValueError("REFRESH_PARALLEL must be 1..16")
    if env is None:
        env = {**os.environ, "DATA_LOCK_HELD": "1"}
    if runner is None:
        runner = _default_runner
    groups = group_jobs(jobs)
    results = [None] * sum(len(entries) for entries in groups.values())

    def run_group(group, entries):
        for index, command in entries:
            started = time.monotonic()
            result = {"command": command, "group": group}
            try:
                result["returncode"] = runner(command, timeout, env)
            except subprocess.TimeoutExpired:
                result["returncode"] = "timeout"
            except Exception as exc:  # one bad job must not stop others
                result["returncode"] = "error"
                result["error"] = f"{type(exc).__name__}: {exc}"[:500]
            result["duration_seconds"] = round(time.monotonic() - started, 3)
            # Keep the historical field order: command, returncode, ...
            results[index] = {
                "command": result["command"],
                "returncode": result["returncode"],
                "group": result["group"],
                "duration_seconds": result["duration_seconds"],
                **({"error": result["error"]} if "error" in result else {}),
            }

    if groups:
        with ThreadPoolExecutor(max_workers=min(parallel, len(groups))) as pool:
            futures = [
                pool.submit(run_group, group, entries)
                for group, entries in groups.items()
            ]
            for future in futures:
                future.result()
    return results


def _write_status(results, error=None):
    """Atomically record per-job results next to the database."""
    status = {
        "finished_at": datetime.now(UTC).isoformat(),
        "ok": error is None and all(r["returncode"] == 0 for r in results),
        "jobs": results,
    }
    if error is not None:
        status["error"] = error
    folder = Path(ingest.DB).parent
    folder.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=folder, prefix=".refresh-status-")
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(status, stream, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, folder / "refresh-status.json")
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(name)
        raise


def main():
    ingest.load_env()  # .env on start; real env wins
    with writer_lock():
        try:
            jobs = build_jobs()
            timeout = job_timeout()
            parallel = parallel_limit()
        except ValueError as exc:
            _write_status([], error=str(exc))
            raise SystemExit(str(exc)) from None
        child_env = {**os.environ, "DATA_LOCK_HELD": "1"}
        results = run_jobs(
            jobs, timeout=timeout, env=child_env, parallel=parallel
        )
        failed = [r["command"] for r in results if r["returncode"] != 0]
        _write_status(results)
        if failed:
            print("FAILED", failed, flush=True)
            raise SystemExit(str(failed))


if __name__ == "__main__":
    main()
