"""Built-in scheduler daemon for the US Equity Data API collectors.

Usage:
    python scheduler.py            # daemon loop (foreground)
    python scheduler.py --once     # run every due job once, then exit
    python scheduler.py --list     # print the schedule, run nothing
    python scheduler.py --dry-run  # alias for --list

Jobs (command argv shapes mirror ``refresh.build_jobs``; environment
values are validated with the same ``refresh`` helpers, so a value such
as ``--help`` can never become an option for a child job):

    news              every 5m    collect.py news fed, plus
                                  collect.py signals for NEWS_SYMBOLS
    filings           every 15m   ingest.py -- SYMBOLS...
    corporate_actions every 6h    issuer.py (APPLE_NOTICES=yes) and/or
                                  market.py ARCHIVE_SYMBOLS --year <this year>
    directory         daily       ingest.py --directory, plus the
                                  listings feeds (nasdaq + other)
    prices            weekdays    dolt.py (DOLT_DAILY, default yes) and
                      at close    the massive revisit window
                                  (MASSIVE_AUTHORIZED=yes)
    feeds             every 6h    collect.py feeds (macro + the other
                                  fixed feeds; see note below)
    integrity         daily       verify_sources.py (copy-then-verify)
    historical        daily       backfill.py <prev> <this year>
                                  (ARCHIVE_BULK=yes), else market.py
                                  ARCHIVE_SYMBOLS for both years

Enable/disable any job with ``SCHEDULER_<JOB>=yes/no`` (for example
``SCHEDULER_NEWS=no``). Override an interval job's cadence with
``SCHEDULER_<JOB>_INTERVAL_SECONDS`` (60..604800). The prices job runs
at ``SCHEDULER_MARKET_CLOSE=HH:MM`` in America/New_York, default 16:30
-- 30 minutes after the regular 16:00 close so upstream daily data has
time to settle. Tuning: ``SCHEDULER_BACKOFF_BASE_SECONDS`` (default
60), ``SCHEDULER_BACKOFF_MAX_SECONDS`` (default 3600),
``SCHEDULER_STAGGER_SECONDS`` (default 10), ``SCHEDULER_TICK_SECONDS``
(default 5). Per-command timeouts reuse ``REFRESH_JOB_TIMEOUT``.

Known limitations, by design:

* filings: there is no EDGAR current-filings feed collector in this
  codebase. The job re-checks the configured SYMBOLS every 15 minutes;
  submissions/facts (and therefore statements) update when a new
  filing changes them. Symbols outside SYMBOLS are not watched.
* corporate_actions: market.py has no actions-only mode; an archive
  run always fetches the events snapshot plus at least one price year.
  This job passes only the current year to limit overlap with the
  daily historical job, which covers the previous and current years.
* feeds is a separate job, not folded into directory, because macro
  data is wanted every 6h while the directory is daily. collect.py
  feeds fetches every fixed feed, so it overlaps the news (fed),
  directory (listings) and funds/notices snapshots. Collectors store
  content-addressed snapshots, so the overlap is redundant work, not
  conflicting data.
* prices runs on weekdays only, but there is no US holiday or
  early-close calendar in this codebase: on a holiday the job still
  runs and the collectors fetch the latest completed session / the
  revisit window, which is redundant rather than wrong.
* Interval cadences are the quiet period between the end of one run
  and the start of the next, so a long run shifts later runs instead
  of causing an immediate catch-up burst. Missed intervals coalesce
  into a single run. A job that has never run is due immediately
  (prices: immediately if today's close has passed or it is the
  weekend, otherwise at today's close).

Concurrency and locking decisions:

* One scheduler job runs at a time (bounded concurrency of 1), in
  due-time order. On daemon startup, overdue jobs additionally get a
  stagger offset (SCHEDULER_STAGGER_SECONDS apart) so a restart does
  not fire every collector at once. A job never overlaps itself.
* The daemon does not hold the refresh writer lock for its lifetime
  (that would block manual collectors forever). Instead each job
  acquires ``refresh.writer_lock`` for its own commands and passes
  ``DATA_LOCK_HELD=1`` to children, exactly like one refresh cycle.
  If a manual collector or refresh cycle holds the lock, the job is
  deferred (status ``skipped-lock``, retried after 60s) rather than
  counted as a failure. The integrity job is the exception: it runs
  verify_sources.py in its default copy-then-verify mode, which
  never writes the live database, so it takes no writer lock and
  does not block writers while it replays a copy.
* One daemon per database: the daemon holds an flock on
  ``scheduler.lock`` next to the database and refuses to start if
  another daemon holds it. --once and --list do not take that lock.

State (last_run, next_run, last_status, consecutive_failures) is
persisted as JSON in ``scheduler-status.json`` next to the database
(DATA_DB), written atomically (temp file + replace). It is not stored
in the market database. A corrupt state file is reported on stderr
and treated as empty, which simply makes jobs due again; collectors
are idempotent. Failures back off exponentially (base, 2x, 4x, ...,
capped) and the backoff is persisted via next_run and
consecutive_failures.

SIGTERM/SIGINT: the current job (if any) finishes, state is
persisted, no new job starts, and the daemon exits 0. Each command
is bounded by REFRESH_JOB_TIMEOUT, so shutdown cannot hang forever
on one collector.
"""

import argparse
import contextlib
import fcntl
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from us_equity_data_api.collectors import sec as ingest
from us_equity_data_api.refresh import _flag, _symbols, job_timeout, writer_lock

PROJECT_DIR = Path.cwd()
MARKET_TZ = ZoneInfo("America/New_York")
DEFAULT_MARKET_CLOSE = time(16, 30)
LOCK_RETRY_SECONDS = 60
STATE_VERSION = 1

# name -> default interval seconds (None = market-close schedule)
_JOB_INTERVALS = (
    ("news", 5 * 60),
    ("filings", 15 * 60),
    ("corporate_actions", 6 * 3600),
    ("directory", 24 * 3600),
    ("prices", None),
    ("feeds", 6 * 3600),
    ("integrity", 24 * 3600),
    ("historical", 24 * 3600),
)
JOB_NAMES = tuple(name for name, _ in _JOB_INTERVALS)


@dataclass(frozen=True)
class JobDef:
    name: str
    interval_seconds: int | None  # None for the market-close job
    commands: tuple
    enabled: bool
    disabled_reason: str | None
    cadence: str
    needs_writer_lock: bool = True
    close_time: time | None = None


@dataclass
class JobState:
    last_run: datetime | None = None
    next_run: datetime | None = None
    last_status: str = "never"
    consecutive_failures: int = 0
    last_error: str | None = None
    last_finished: datetime | None = None

    def to_dict(self):
        def iso(value):
            return value.astimezone(UTC).isoformat() if value else None

        return {
            "last_run": iso(self.last_run),
            "next_run": iso(self.next_run),
            "last_status": self.last_status,
            "consecutive_failures": self.consecutive_failures,
            "last_error": self.last_error,
            "last_finished": iso(self.last_finished),
        }

    @classmethod
    def from_dict(cls, raw):
        if not isinstance(raw, dict):
            raise ValueError("job state is not an object")

        def parse(key):
            value = raw.get(key)
            if value is None:
                return None
            parsed = datetime.fromisoformat(value)
            if parsed.tzinfo is None:
                raise ValueError(f"{key} has no timezone")
            return parsed

        failures = raw.get("consecutive_failures", 0)
        if isinstance(failures, bool) or not isinstance(failures, int) or failures < 0:
            raise ValueError("bad consecutive_failures")
        status = raw.get("last_status", "never")
        error = raw.get("last_error")
        if not isinstance(status, str) or (error is not None and not isinstance(error, str)):
            raise ValueError("bad status fields")
        return cls(
            last_run=parse("last_run"),
            next_run=parse("next_run"),
            last_status=status,
            consecutive_failures=failures,
            last_error=error,
            last_finished=parse("last_finished"),
        )


# ---------------------------------------------------------------------------
# Environment parsing (validation reuses refresh helpers where they exist)
# ---------------------------------------------------------------------------


def _int_env(env, name, default, low, high):
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    if not re.fullmatch(r"\d{1,9}", raw) or not low <= int(raw) <= high:
        raise ValueError(f"{name} must be an integer {low}..{high}")
    return int(raw)


def parse_market_close(env):
    raw = env.get("SCHEDULER_MARKET_CLOSE", "")
    if not raw:
        return DEFAULT_MARKET_CLOSE
    match = re.fullmatch(r"([01]\d|2[0-3]):([0-5]\d)", raw)
    if not match:
        raise ValueError("SCHEDULER_MARKET_CLOSE must be HH:MM (24h)")
    return time(int(match.group(1)), int(match.group(2)))


def _human_interval(seconds):
    if seconds % 86400 == 0:
        days = seconds // 86400
        return "daily (every 24h)" if days == 1 else f"every {days}d"
    if seconds % 3600 == 0:
        return f"every {seconds // 3600}h"
    if seconds % 60 == 0:
        return f"every {seconds // 60}m"
    return f"every {seconds}s"


def build_job_defs(env=None, today=None):
    """Validated job definitions for one scheduling pass.

    ``today`` is the America/New_York date used for year/window
    arguments; the scheduler rebuilds definitions each pass so a
    long-lived daemon rolls over midnight and year boundaries.
    Command argv shapes mirror refresh.build_jobs, but jobs are built
    individually: filtering the full refresh list would couple the
    scheduler to unrelated refresh jobs (FINRA session, issuer CIKs)
    and would suppress the archive command under ARCHIVE_BULK, which
    corporate_actions still needs.
    """
    env = os.environ if env is None else env
    today = date.today() if today is None else today
    symbols = _symbols(env, "SYMBOLS", "AAPL")
    news_symbols = _symbols(env, "NEWS_SYMBOLS")
    archive_symbols = _symbols(env, "ARCHIVE_SYMBOLS")
    close = parse_market_close(env)

    commands = {
        "news": (
            ("-m", "us_equity_data_api.collectors.feeds", "news", "fed"),
            *(("-m", "us_equity_data_api.collectors.feeds", "signals", "--", s) for s in news_symbols),
        ),
        "filings": (("-m", "us_equity_data_api.collectors.sec", "--", *symbols),) if symbols else (),
        "corporate_actions": tuple(
            cmd
            for cmd in (
                ("-m", "us_equity_data_api.collectors.issuer",) if _flag(env, "APPLE_NOTICES") else None,
                (
                    ("-m", "us_equity_data_api.collectors.market", *archive_symbols, "--year", str(today.year))
                    if archive_symbols
                    else None
                ),
            )
            if cmd
        ),
        "directory": (
            ("-m", "us_equity_data_api.collectors.sec", "--directory"),
            ("-m", "us_equity_data_api.collectors.feeds", "listings", "nasdaq"),
            ("-m", "us_equity_data_api.collectors.feeds", "listings", "other"),
        ),
        "prices": tuple(
            cmd
            for cmd in (
                ("-m", "us_equity_data_api.collectors.dolt",) if _flag(env, "DOLT_DAILY", "yes") else None,
                (
                    (
                        "-m", "us_equity_data_api.collectors.market",
                        "--massive",
                        str(today - timedelta(days=5)),
                        str(today - timedelta(days=1)),
                    )
                    if _flag(env, "MASSIVE_AUTHORIZED")
                    else None
                ),
            )
            if cmd
        ),
        "feeds": (("-m", "us_equity_data_api.collectors.feeds", "feeds"),),
        "integrity": (("-m", "us_equity_data_api.verification.sources_check",),),
        "historical": (
            (("-m", "us_equity_data_api.collectors.archive", str(today.year - 1), str(today.year)),)
            if _flag(env, "ARCHIVE_BULK")
            else (
                (
                    "-m", "us_equity_data_api.collectors.market",
                    *archive_symbols,
                    "--year",
                    str(today.year - 1),
                    "--year",
                    str(today.year),
                ),
            )
            if archive_symbols
            else ()
        ),
    }
    unconfigured = {
        "filings": "SYMBOLS is empty",
        "corporate_actions": "set APPLE_NOTICES=yes and/or ARCHIVE_SYMBOLS",
        "prices": "set DOLT_DAILY=yes and/or MASSIVE_AUTHORIZED=yes",
        "historical": "set ARCHIVE_BULK=yes or ARCHIVE_SYMBOLS",
    }

    defs = []
    for name, default_interval in _JOB_INTERVALS:
        if default_interval is None:
            interval = None
            cadence = f"weekdays {close:%H:%M} America/New_York"
        else:
            interval = _int_env(
                env,
                f"SCHEDULER_{name.upper()}_INTERVAL_SECONDS",
                default_interval,
                60,
                7 * 86400,
            )
            cadence = _human_interval(interval)
        reason = None
        if not _flag(env, f"SCHEDULER_{name.upper()}", "yes"):
            reason = f"SCHEDULER_{name.upper()}=no"
        elif not commands[name]:
            reason = unconfigured.get(name, "not configured")
        defs.append(
            JobDef(
                name=name,
                interval_seconds=interval,
                commands=commands[name],
                enabled=reason is None,
                disabled_reason=reason,
                cadence=cadence,
                needs_writer_lock=name != "integrity",
                close_time=close if interval is None else None,
            )
        )
    return defs


# ---------------------------------------------------------------------------
# Pure schedule computations (all take an aware ``now``)
# ---------------------------------------------------------------------------


def _aware(value, name="now"):
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError(f"{name} must be a timezone-aware datetime")
    return value


def interval_next_run(anchor, interval_seconds):
    """Next run one interval after ``anchor`` (a run's finish time)."""
    _aware(anchor, "anchor")
    if interval_seconds <= 0:
        raise ValueError("interval_seconds must be positive")
    return anchor + timedelta(seconds=interval_seconds)


def next_market_close_run(now, close=DEFAULT_MARKET_CLOSE):
    """First weekday ``close`` time in America/New_York strictly after now.

    Zoneinfo resolves the UTC offset for each candidate date, so the
    result is 21:30 UTC in standard time and 20:30 UTC in daylight
    time for the default 16:30 close, across DST transitions.
    """
    _aware(now)
    local = now.astimezone(MARKET_TZ)
    for offset in range(8):
        day = local.date() + timedelta(days=offset)
        if day.weekday() >= 5:
            continue
        candidate = datetime.combine(day, close, tzinfo=MARKET_TZ)
        if candidate > now:
            return candidate
    raise AssertionError("no weekday within 8 days")  # pragma: no cover


def initial_next_run(job, now):
    """Next run for a job with no persisted state.

    Interval jobs are due immediately. The prices job is due
    immediately once today's close has passed (or on a weekend, to
    catch up the last session), otherwise at today's close.
    """
    _aware(now)
    if job.interval_seconds is not None:
        return now
    local = now.astimezone(MARKET_TZ)
    if local.weekday() >= 5 or local.time() >= job.close_time:
        return now
    return next_market_close_run(now, job.close_time)


def scheduled_next_run(job, finished):
    """Next run after a successful run that finished at ``finished``."""
    _aware(finished, "finished")
    if job.interval_seconds is not None:
        return interval_next_run(finished, job.interval_seconds)
    return next_market_close_run(finished, job.close_time)


def backoff_delay(consecutive_failures, base=60, cap=3600):
    """Exponential failure delay: base, 2*base, 4*base, ..., capped."""
    if consecutive_failures <= 0:
        return 0
    if base <= 0 or cap < base:
        raise ValueError("backoff requires 0 < base <= cap")
    if consecutive_failures > 30:
        return cap
    return min(cap, base * 2 ** (consecutive_failures - 1))


def is_due(next_run, now):
    _aware(now)
    return next_run is not None and next_run <= now


def stagger_offsets(names, stagger_seconds, start):
    """Map each name to a not-before time, stagger_seconds apart."""
    _aware(start, "start")
    return {
        name: start + timedelta(seconds=index * stagger_seconds)
        for index, name in enumerate(names)
    }


# ---------------------------------------------------------------------------
# Persisted state (JSON next to the database, atomic replace)
# ---------------------------------------------------------------------------


def default_state_path(env=None):
    env = os.environ if env is None else env
    db = Path(env.get("DATA_DB") or ingest.DB).expanduser()
    return db.resolve().parent / "scheduler-status.json"


class StateStore:
    def __init__(self, path):
        self.path = Path(path)

    def load(self):
        """Return {job: JobState}; missing/corrupt file means empty."""
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            jobs = raw["jobs"]
            if not isinstance(jobs, dict):
                raise ValueError("jobs is not an object")
            states = {}
            for name in JOB_NAMES:
                if name in jobs:
                    try:
                        states[name] = JobState.from_dict(jobs[name])
                    except (ValueError, TypeError) as exc:
                        print(
                            f"scheduler: ignoring bad state for {name}: {exc}",
                            file=sys.stderr,
                        )
            return states
        except FileNotFoundError:
            return {}
        except (OSError, ValueError, KeyError, TypeError) as exc:
            print(
                f"scheduler: ignoring unreadable state {self.path}: {exc}",
                file=sys.stderr,
            )
            return {}

    def save(self, states):
        payload = {
            "version": STATE_VERSION,
            "updated_at": datetime.now(UTC).isoformat(),
            "jobs": {name: states[name].to_dict() for name in JOB_NAMES if name in states},
        }
        folder = self.path.parent
        folder.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=folder, prefix=".scheduler-status-")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(payload, stream, indent=2)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(name, self.path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(name)
            raise


# ---------------------------------------------------------------------------
# Structured logging (JSON lines, secrets/PII redacted) and health data
# ---------------------------------------------------------------------------

_SECRET_KEY_RE = re.compile(
    r"(secret|token|password|passwd|api[_-]?key|authorization|credential|"
    r"private[_-]?key|cookie|session)",
    re.IGNORECASE,
)
_PII_KEY_RE = re.compile(r"(e-?mail|phone|address|contact)", re.IGNORECASE)
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_BEARER_RE = re.compile(r"(?i)\bbearer\s+\S+")
_KV_SECRET_RE = re.compile(
    r"(?i)\b([A-Z0-9_]*(?:KEY|TOKEN|SECRET|PASSWORD|AUTHORIZATION)[A-Z0-9_]*)"
    r"\s*=\s*\S+"
)
_LOG_LEVELS = ("debug", "info", "warning", "error")


def redact_for_log(value, key=None):
    """Copy of ``value`` safe to log: secrets and PII removed.

    Dict keys naming a secret (``*key*``, ``*token*``, ``password``,
    ``authorization``, ...) or PII (``email``, ``phone``, ...) have
    their values replaced wholesale; inside strings, bearer tokens,
    ``NAME=value`` secret assignments and email addresses are
    redacted. Strings are truncated so one field cannot flood logs.
    """
    if key is not None and (_SECRET_KEY_RE.search(str(key)) or _PII_KEY_RE.search(str(key))):
        return "[redacted]"
    if isinstance(value, dict):
        return {str(k): redact_for_log(v, k) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact_for_log(item) for item in value]
    if isinstance(value, str):
        text = _BEARER_RE.sub("Bearer [redacted]", value)
        text = _KV_SECRET_RE.sub(r"\1=[redacted]", text)
        text = _EMAIL_RE.sub("[redacted-email]", text)
        return text[:500]
    if isinstance(value, (bool, int, float)) or value is None:
        return value
    return redact_for_log(str(value))


def structured_log_line(event, level="info", now=None, **fields):
    """One JSON log line: ``ts``, ``level``, ``event`` plus fields.

    Fields pass through :func:`redact_for_log`, so callers may pass
    job names, statuses and counts freely but never need to remember
    to scrub a key, token or contact email themselves.
    """
    now = datetime.now(UTC) if now is None else _aware(now)
    level = str(level).lower()
    payload = {
        "ts": now.astimezone(UTC).isoformat(),
        "level": level if level in _LOG_LEVELS else "info",
        "event": redact_for_log(str(event))[:120],
    }
    payload.update(redact_for_log(fields))
    return json.dumps(payload, sort_keys=True, default=str)


def scheduler_health(env=None, state_path=None, now=None, states=None):
    """Health snapshot per collector, ready for an API route to serve.

    Signature for the coordinator wiring the route (no route exists
    yet; this function is the contract)::

        scheduler_health(env=None, state_path=None, now=None,
                         states=None) -> dict

    ``env`` defaults to ``os.environ`` (job definitions and the
    ``DATA_DB``-relative state path are derived from it);
    ``state_path`` overrides the ``scheduler-status.json`` location;
    ``now`` is an aware datetime (default: current UTC); ``states``
    optionally supplies in-memory ``{job: JobState}`` instead of
    reading the state file. Reading never runs a job, takes no lock
    and writes nothing; a missing/corrupt state file reads as
    "never run", exactly like the scheduler itself treats it.

    Returns a JSON-serializable dict::

        {
          "generated_at": iso8601, "healthy": bool,
          "state_path": str, "state_file_exists": bool,
          "collectors": [ {name, enabled, disabled_reason, cadence,
              interval_seconds, last_run, last_finished, next_run,
              last_status, success (True/False/None),
              consecutive_failures, last_error (redacted),
              age_seconds, stale, stale_reason, overdue}, ... ],
          "stale_sources": [name, ...],   # enabled and stale
          "failed_sources": [name, ...],  # enabled, last run failed
          "never_run": [name, ...],       # enabled, no finished run
        }

    A collector is stale when it is enabled and either it has never
    finished a run, or its last finished run is older than twice
    its interval (prices, the market-close job: older than 4 days,
    covering a weekend plus a holiday). Disabled collectors are
    listed but never count as stale/failed and never make the
    snapshot unhealthy.
    """
    env = dict(os.environ if env is None else env)
    now = datetime.now(UTC) if now is None else _aware(now)
    path = Path(state_path) if state_path else default_state_path(env)
    if states is None:
        states = StateStore(path).load()
    collectors = []
    stale_sources, failed_sources, never_run = [], [], []
    for job in build_job_defs(env, today=now.astimezone(MARKET_TZ).date()):
        state = states.get(job.name) or JobState()
        threshold = job.interval_seconds * 2 if job.interval_seconds else 4 * 86400
        anchor = state.last_finished or state.last_run
        age = (now - anchor).total_seconds() if anchor else None
        if not job.enabled:
            stale, stale_reason = False, None
        elif anchor is None:
            stale, stale_reason = True, "never_run"
        elif age is not None and age > threshold:
            stale, stale_reason = True, f"last run {int(age)}s ago (limit {threshold}s)"
        else:
            stale, stale_reason = False, None
        if job.enabled and stale:
            stale_sources.append(job.name)
        if job.enabled and state.last_status in ("failed", "timeout"):
            failed_sources.append(job.name)
        if job.enabled and anchor is None:
            never_run.append(job.name)
        next_run = state.next_run
        if job.enabled and next_run is None:
            next_run = initial_next_run(job, now)
        collectors.append(
            {
                "name": job.name,
                "enabled": job.enabled,
                "disabled_reason": job.disabled_reason,
                "cadence": job.cadence,
                "interval_seconds": job.interval_seconds,
                "last_run": state.last_run.astimezone(UTC).isoformat() if state.last_run else None,
                "last_finished": state.last_finished.astimezone(UTC).isoformat() if state.last_finished else None,
                "next_run": next_run.astimezone(UTC).isoformat() if next_run else None,
                "last_status": state.last_status,
                "success": True if state.last_status == "ok" else False if state.last_status in ("failed", "timeout") else None,
                "consecutive_failures": state.consecutive_failures,
                "last_error": redact_for_log(state.last_error) if state.last_error else None,
                "age_seconds": int(age) if age is not None else None,
                "stale": stale,
                "stale_reason": stale_reason,
                "overdue": bool(job.enabled and next_run and next_run <= now),
            }
        )
    return {
        "generated_at": now.astimezone(UTC).isoformat(),
        "healthy": not stale_sources and not failed_sources,
        "state_path": str(path),
        "state_file_exists": path.is_file(),
        "collectors": collectors,
        "stale_sources": stale_sources,
        "failed_sources": failed_sources,
        "never_run": never_run,
    }


@contextlib.contextmanager
def _daemon_lock(state_path):
    """Refuse a second daemon for the same database (flock, fail fast)."""
    lock_path = Path(state_path).parent / "scheduler.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit(
                "another scheduler daemon holds scheduler.lock; not starting"
            ) from None
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def subprocess_runner(command, env, timeout):
    """Run one collector command; return its exit code or 'timeout'."""
    try:
        return subprocess.run(
            [sys.executable, *command],
            cwd=PROJECT_DIR,
            env=env,
            timeout=timeout,
            check=False,
        ).returncode
    except subprocess.TimeoutExpired:
        return "timeout"


# ---------------------------------------------------------------------------
# Scheduler
# ---------------------------------------------------------------------------


@dataclass
class Scheduler:
    env: dict = field(default_factory=lambda: dict(os.environ))
    state_path: Path | None = None
    runner: object = None  # callable(command, env, timeout) -> int | "timeout"
    now_fn: object = None  # callable() -> aware datetime
    sleep_fn: object = None  # callable(seconds); default waits on shutdown
    lock_factory: object = None  # writer-lock context manager factory
    log: object = None  # callable(str)

    def __post_init__(self):
        self.env = dict(self.env)
        self.state_path = (
            Path(self.state_path) if self.state_path else default_state_path(self.env)
        )
        self.store = StateStore(self.state_path)
        self.runner = self.runner or subprocess_runner
        self.now_fn = self.now_fn or (lambda: datetime.now(UTC))
        self.lock_factory = self.lock_factory or writer_lock
        self.log = self.log or (lambda message: print(message, flush=True))
        self.backoff_base = _int_env(
            self.env, "SCHEDULER_BACKOFF_BASE_SECONDS", 60, 1, 3600
        )
        self.backoff_cap = _int_env(
            self.env, "SCHEDULER_BACKOFF_MAX_SECONDS", 3600, 1, 86400
        )
        if self.backoff_cap < self.backoff_base:
            raise ValueError(
                "SCHEDULER_BACKOFF_MAX_SECONDS must be >= "
                "SCHEDULER_BACKOFF_BASE_SECONDS"
            )
        self.stagger_seconds = _int_env(
            self.env, "SCHEDULER_STAGGER_SECONDS", 10, 0, 300
        )
        self.tick_seconds = _int_env(self.env, "SCHEDULER_TICK_SECONDS", 5, 1, 60)
        self.states = self.store.load()
        self._running = set()
        self._running_lock = threading.Lock()
        self._not_before = {}
        self.shutdown = threading.Event()

    # -- helpers -----------------------------------------------------------

    def _defs(self, now):
        return build_job_defs(self.env, today=now.astimezone(MARKET_TZ).date())

    def _state(self, name):
        return self.states.setdefault(name, JobState())

    def effective_next_run(self, job, now):
        state = self._state(job.name)
        return state.next_run or initial_next_run(job, now)

    def _save(self):
        for name in JOB_NAMES:
            self._state(name)
        self.store.save(self.states)

    def _child_env(self, job):
        env = dict(self.env)
        # Children run with cwd=PROJECT_DIR; pin DATA_DB to the absolute
        # path the scheduler resolved so relative paths cannot drift.
        db = Path(env.get("DATA_DB") or ingest.DB).expanduser()
        env["DATA_DB"] = str(db.resolve())
        if job.needs_writer_lock:
            env["DATA_LOCK_HELD"] = "1"
        else:
            env.pop("DATA_LOCK_HELD", None)
        return env

    def request_shutdown(self, signum=None, frame=None):
        self.shutdown.set()

    # -- running jobs ------------------------------------------------------

    def run_job(self, job):
        """Run one job now; return its status string. Never overlaps itself."""
        if not job.enabled:
            return "disabled"
        with self._running_lock:
            if job.name in self._running:
                return "skipped-running"
            self._running.add(job.name)
        try:
            return self._run_job_locked(job)
        finally:
            with self._running_lock:
                self._running.discard(job.name)

    def _run_job_locked(self, job):
        state = self._state(job.name)
        lock = self.lock_factory() if job.needs_writer_lock else contextlib.nullcontext()
        try:
            lock.__enter__()
        except SystemExit as exc:
            # writer_lock refuses when a manual collector/refresh (or a
            # second --once) is writing. Defer; this is not a failure.
            now = self.now_fn()
            state.last_status = "skipped-lock"
            state.last_error = str(exc) or "writer lock held"
            state.next_run = now + timedelta(seconds=LOCK_RETRY_SECONDS)
            self._save()
            self.log(f"scheduler: {job.name} deferred, writer lock held")
            return "skipped-lock"
        try:
            return self._execute(job, state)
        finally:
            lock.__exit__(None, None, None)

    def _execute(self, job, state):
        start = self.now_fn()
        state.last_run = start
        state.last_status = "running"
        state.last_error = None
        self._save()
        self.log(f"scheduler: {job.name} starting")
        timeout = job_timeout(self.env)
        env = self._child_env(job)
        failures = []
        for command in job.commands:
            try:
                code = self.runner(list(command), env, timeout)
            except OSError as exc:
                code = f"error:{type(exc).__name__}"
            if code != 0:
                failures.append(f"{' '.join(command)} -> {code}")
        finished = self.now_fn()
        state.last_finished = finished
        if failures:
            state.consecutive_failures += 1
            state.last_status = (
                "timeout" if any(f.endswith("-> timeout") for f in failures) else "failed"
            )
            state.last_error = "; ".join(failures)[:500]
            delay = backoff_delay(
                state.consecutive_failures, self.backoff_base, self.backoff_cap
            )
            state.next_run = finished + timedelta(seconds=delay)
            self.log(
                f"scheduler: {job.name} {state.last_status} "
                f"({state.consecutive_failures} in a row), "
                f"retry in {delay}s: {state.last_error}"
            )
        else:
            state.consecutive_failures = 0
            state.last_status = "ok"
            state.last_error = None
            state.next_run = scheduled_next_run(job, finished)
            self.log(
                f"scheduler: {job.name} ok, next "
                f"{state.next_run.astimezone(UTC).isoformat()}"
            )
        self._save()
        return state.last_status

    def due_jobs(self, now):
        defs = self._defs(now)
        due = []
        for index, job in enumerate(defs):
            if not job.enabled:
                continue
            next_run = self.effective_next_run(job, now)
            if is_due(next_run, now) and is_due(
                self._not_before.get(job.name, now), now
            ):
                due.append((next_run, index, job))
        due.sort(key=lambda item: (item[0], item[1]))
        return [job for _, _, job in due]

    def run_due(self, now=None, stagger=False):
        """Run every currently due job once, serially. Returns {name: status}."""
        now = now or self.now_fn()
        _aware(now)
        if stagger and self.stagger_seconds:
            overdue = self.due_jobs(now)
            self._not_before.update(
                stagger_offsets(
                    [job.name for job in overdue], self.stagger_seconds, now
                )
            )
        results = {}
        for job in self.due_jobs(now):
            if self.shutdown.is_set():
                break
            results[job.name] = self.run_job(job)
        return results

    def run_once(self):
        job_timeout(self.env)  # fail fast on bad config before running
        results = self.run_due()
        if not results:
            self.log("scheduler: no jobs due")
            return 0
        bad = {n: s for n, s in results.items() if s != "ok"}
        return 1 if bad else 0

    # -- daemon ------------------------------------------------------------

    def _wait_seconds(self, now):
        waits = []
        for job in self._defs(now):
            if not job.enabled:
                continue
            target = max(
                self.effective_next_run(job, now),
                self._not_before.get(job.name, now),
            )
            waits.append((target - now).total_seconds())
        if not waits:
            return self.tick_seconds
        return max(0.05, min(self.tick_seconds, min(waits)))

    def run_daemon(self, max_ticks=None):
        job_timeout(self.env)  # fail fast on bad config
        old_handlers = {}
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                old_handlers[sig] = signal.signal(sig, self.request_shutdown)
            except (ValueError, OSError):
                pass  # not the main thread; caller owns signals
        try:
            with _daemon_lock(self.state_path):
                self.log("scheduler: daemon starting")
                first = True
                ticks = 0
                while not self.shutdown.is_set():
                    self.run_due(stagger=first)
                    first = False
                    ticks += 1
                    if self.shutdown.is_set():
                        break
                    if max_ticks is not None and ticks >= max_ticks:
                        break
                    wait = self._wait_seconds(self.now_fn())
                    if self.sleep_fn is not None:
                        self.sleep_fn(wait)
                    else:
                        self.shutdown.wait(wait)
                self._save()
                self.log("scheduler: daemon stopped")
                return 0
        finally:
            for sig, handler in old_handlers.items():
                with contextlib.suppress(ValueError, OSError):
                    signal.signal(sig, handler)

    # -- listing -----------------------------------------------------------

    def health(self, now=None):
        """scheduler_health() over this scheduler's env/state (in-memory)."""
        return scheduler_health(
            env=self.env,
            state_path=self.state_path,
            now=now or self.now_fn(),
            states=self.states,
        )

    def log_event(self, event, level="info", **fields):
        """Emit one redacted structured (JSON) log line; returns it."""
        line = structured_log_line(event, level=level, now=self.now_fn(), **fields)
        self.log(line)
        return line

    def format_schedule(self, now=None):
        now = now or self.now_fn()
        rows = []
        for job in self._defs(now):
            state = self._state(job.name)
            last = (
                state.last_run.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
                if state.last_run
                else "-"
            )
            if job.enabled:
                nxt = (
                    self.effective_next_run(job, now)
                    .astimezone(UTC)
                    .strftime("%Y-%m-%dT%H:%M:%SZ")
                )
            else:
                nxt = "-"
            rows.append(
                (
                    job.name,
                    job.cadence,
                    "yes" if job.enabled else "no",
                    last,
                    nxt,
                    state.last_status,
                    job.disabled_reason or "-",
                )
            )
        header = ("job", "cadence", "enabled", "last_run", "next_run", "last_status", "reason")
        widths = [
            max(len(str(row[i])) for row in [header, *rows]) for i in range(len(header))
        ]

        def render(row):
            return "  ".join(str(cell).ljust(widths[i]) for i, cell in enumerate(row)).rstrip()

        lines = [render(header), render(tuple("-" * w for w in widths))]
        lines.extend(render(row) for row in rows)
        lines.append("")
        lines.append("commands:")
        for job in self._defs(now):
            rendered = "; ".join(" ".join(cmd) for cmd in job.commands) or "(none configured)"
            lines.append(f"  {job.name}: {rendered}")
        lines.append(f"state: {self.state_path}")
        return "\n".join(lines)


def main(argv=None, env=None, runner=None, now_fn=None, state_path=None):
    if env is None:
        ingest.load_env()  # .env on start; explicit env used as given
    parser = argparse.ArgumentParser(
        description="Built-in scheduler for the data collectors."
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--once", action="store_true", help="run every due job once, then exit"
    )
    group.add_argument(
        "--list",
        "--dry-run",
        dest="list",
        action="store_true",
        help="print the schedule table and exit without running anything",
    )
    args = parser.parse_args(argv)
    try:
        scheduler = Scheduler(
            env=dict(os.environ) if env is None else env,
            state_path=state_path,
            runner=runner,
            now_fn=now_fn,
        )
        if args.list:
            print(scheduler.format_schedule())
            return 0
        if args.once:
            return scheduler.run_once()
        return scheduler.run_daemon()
    except ValueError as exc:
        print(f"scheduler: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
