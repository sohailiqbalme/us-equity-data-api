"""Scheduler slice tests: pure schedule math, state, and fake-runner runs.

No test touches the network or a real collector: every run goes
through an injected runner, and state lives in a temporary directory.
"""

import contextlib
import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import unittest
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from us_equity_data_api import scheduler
from us_equity_data_api.scheduler import (
    JobState,
    Scheduler,
    StateStore,
    backoff_delay,
    build_job_defs,
    initial_next_run,
    interval_next_run,
    is_due,
    next_market_close_run,
    parse_market_close,
    scheduled_next_run,
    stagger_offsets,
)

ET = ZoneInfo("America/New_York")
ROOT = Path(__file__).resolve().parents[1]


def et(year, month, day, hour=0, minute=0):
    return datetime(year, month, day, hour, minute, tzinfo=ET)


def utc(year, month, day, hour=0, minute=0):
    return datetime(year, month, day, hour, minute, tzinfo=UTC)


def only(*enabled):
    """Env with every scheduler job disabled except the named ones."""
    env = {f"SCHEDULER_{name.upper()}": "no" for name in scheduler.JOB_NAMES}
    for name in enabled:
        env[f"SCHEDULER_{name.upper()}"] = "yes"
    return env


class FakeClock:
    def __init__(self, start):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)


class SchedulerTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state_path = Path(self.tmp.name) / "scheduler-status.json"
        self.clock = FakeClock(utc(2027, 1, 4, 15, 0))  # Monday
        self.calls = []

    def make(self, env=None, runner=None, **kwargs):
        def recording_runner(command, child_env, timeout):
            self.calls.append((list(command), dict(child_env), timeout))
            return 0

        kwargs.setdefault("lock_factory", contextlib.nullcontext)
        return Scheduler(
            env=env if env is not None else {},
            state_path=self.state_path,
            runner=runner or recording_runner,
            now_fn=self.clock,
            log=lambda message: None,
            **kwargs,
        )


class PureScheduleTest(unittest.TestCase):
    def test_interval_next_run(self):
        anchor = utc(2027, 1, 4, 15, 0)
        self.assertEqual(
            interval_next_run(anchor, 300), utc(2027, 1, 4, 15, 5)
        )
        self.assertEqual(
            interval_next_run(anchor, 86400), utc(2027, 1, 5, 15, 0)
        )
        with self.assertRaises(ValueError):
            interval_next_run(datetime(2027, 1, 4, 15, 0), 300)  # naive
        with self.assertRaises(ValueError):
            interval_next_run(anchor, 0)

    def test_is_due(self):
        now = utc(2027, 1, 4, 15, 0)
        self.assertTrue(is_due(now, now))
        self.assertTrue(is_due(now - timedelta(seconds=1), now))
        self.assertFalse(is_due(now + timedelta(seconds=1), now))
        self.assertFalse(is_due(None, now))

    def test_market_close_weekday_before_and_after(self):
        # Monday 2027-01-04, default close 16:30 ET = 21:30 UTC (EST).
        self.assertEqual(
            next_market_close_run(et(2027, 1, 4, 9, 0)),
            et(2027, 1, 4, 16, 30),
        )
        self.assertEqual(
            next_market_close_run(et(2027, 1, 4, 16, 29)),
            et(2027, 1, 4, 16, 30),
        )
        # At/after the close, the next run is the next weekday.
        self.assertEqual(
            next_market_close_run(et(2027, 1, 4, 16, 30)),
            et(2027, 1, 5, 16, 30),
        )
        self.assertEqual(
            next_market_close_run(et(2027, 1, 4, 20, 0)),
            et(2027, 1, 5, 16, 30),
        )

    def test_market_close_weekend(self):
        # Friday 2027-01-01 after close -> Monday 2027-01-04.
        self.assertEqual(
            next_market_close_run(et(2027, 1, 1, 17, 0)),
            et(2027, 1, 4, 16, 30),
        )
        # Saturday and Sunday -> Monday.
        self.assertEqual(
            next_market_close_run(et(2027, 1, 2, 10, 0)),
            et(2027, 1, 4, 16, 30),
        )
        self.assertEqual(
            next_market_close_run(et(2027, 1, 3, 23, 59)),
            et(2027, 1, 4, 16, 30),
        )

    def test_market_close_dst_spring_forward(self):
        # DST starts Sunday 2026-03-08. Friday close is EST (21:30 UTC),
        # Monday close is EDT (20:30 UTC); wall time stays 16:30 ET.
        friday = next_market_close_run(et(2026, 3, 6, 9, 0))
        self.assertEqual(friday, et(2026, 3, 6, 16, 30))
        self.assertEqual(friday.astimezone(UTC), utc(2026, 3, 6, 21, 30))
        monday = next_market_close_run(et(2026, 3, 6, 17, 0))
        self.assertEqual(monday, et(2026, 3, 9, 16, 30))
        self.assertEqual(monday.astimezone(UTC), utc(2026, 3, 9, 20, 30))

    def test_market_close_dst_fall_back(self):
        # DST ends Sunday 2026-11-01. Friday close is EDT (20:30 UTC),
        # Monday close is EST (21:30 UTC).
        friday = next_market_close_run(et(2026, 10, 30, 9, 0))
        self.assertEqual(friday.astimezone(UTC), utc(2026, 10, 30, 20, 30))
        monday = next_market_close_run(et(2026, 10, 30, 17, 0))
        self.assertEqual(monday, et(2026, 11, 2, 16, 30))
        self.assertEqual(monday.astimezone(UTC), utc(2026, 11, 2, 21, 30))

    def test_market_close_custom_time_and_validation(self):
        self.assertEqual(parse_market_close({}), time(16, 30))
        self.assertEqual(
            parse_market_close({"SCHEDULER_MARKET_CLOSE": "17:05"}), time(17, 5)
        )
        for bad in ("4:30pm", "24:00", "16:60", "1630", "--help"):
            with self.assertRaises(ValueError, msg=bad):
                parse_market_close({"SCHEDULER_MARKET_CLOSE": bad})
        self.assertEqual(
            next_market_close_run(et(2027, 1, 4, 16, 45), time(17, 5)),
            et(2027, 1, 4, 17, 5),
        )

    def test_initial_next_run(self):
        defs = {job.name: job for job in build_job_defs({})}
        now = et(2027, 1, 4, 9, 0)  # Monday morning
        self.assertEqual(initial_next_run(defs["news"], now), now)
        self.assertEqual(
            initial_next_run(defs["prices"], now), et(2027, 1, 4, 16, 30)
        )
        # After today's close / on a weekend, prices catch up promptly.
        evening = et(2027, 1, 4, 18, 0)
        self.assertEqual(initial_next_run(defs["prices"], evening), evening)
        saturday = et(2027, 1, 2, 10, 0)
        self.assertEqual(initial_next_run(defs["prices"], saturday), saturday)

    def test_scheduled_next_run_after_success(self):
        defs = {job.name: job for job in build_job_defs({})}
        finished = et(2027, 1, 4, 16, 35)
        self.assertEqual(
            scheduled_next_run(defs["prices"], finished), et(2027, 1, 5, 16, 30)
        )
        # An early prices run does not satisfy today's close run.
        early = et(2027, 1, 4, 10, 0)
        self.assertEqual(
            scheduled_next_run(defs["prices"], early), et(2027, 1, 4, 16, 30)
        )
        self.assertEqual(
            scheduled_next_run(defs["news"], finished),
            finished + timedelta(minutes=5),
        )

    def test_backoff_progression_and_cap(self):
        self.assertEqual(backoff_delay(0), 0)
        self.assertEqual(
            [backoff_delay(n) for n in range(1, 9)],
            [60, 120, 240, 480, 960, 1920, 3600, 3600],
        )
        self.assertEqual(backoff_delay(100), 3600)
        self.assertEqual(backoff_delay(3, base=10, cap=25), 25)
        with self.assertRaises(ValueError):
            backoff_delay(1, base=100, cap=50)

    def test_stagger_offsets(self):
        start = utc(2027, 1, 4, 15, 0)
        offsets = stagger_offsets(["a", "b", "c"], 10, start)
        self.assertEqual(offsets["a"], start)
        self.assertEqual(offsets["b"], start + timedelta(seconds=10))
        self.assertEqual(offsets["c"], start + timedelta(seconds=20))


class JobDefinitionTest(unittest.TestCase):
    def defs(self, env):
        return {job.name: job for job in build_job_defs(env, today=datetime(2027, 1, 4).date())}

    def test_default_jobs_and_cadences(self):
        defs = self.defs({})
        self.assertEqual(list(defs), list(scheduler.JOB_NAMES))
        self.assertEqual(defs["news"].interval_seconds, 300)
        self.assertEqual(defs["filings"].interval_seconds, 900)
        self.assertEqual(defs["corporate_actions"].interval_seconds, 6 * 3600)
        self.assertEqual(defs["directory"].interval_seconds, 86400)
        self.assertIsNone(defs["prices"].interval_seconds)
        self.assertEqual(defs["feeds"].interval_seconds, 6 * 3600)
        self.assertEqual(defs["integrity"].interval_seconds, 86400)
        self.assertEqual(defs["historical"].interval_seconds, 86400)
        self.assertIn("16:30 America/New_York", defs["prices"].cadence)

    def test_default_commands(self):
        defs = self.defs({})
        self.assertEqual(defs["news"].commands, (("-m", "us_equity_data_api.collectors.feeds", "news", "fed"),))
        self.assertEqual(
            defs["filings"].commands, (("-m", "us_equity_data_api.collectors.sec", "--", "AAPL"),)
        )
        self.assertEqual(
            defs["directory"].commands,
            (
                ("-m", "us_equity_data_api.collectors.sec", "--directory"),
                ("-m", "us_equity_data_api.collectors.feeds", "listings", "nasdaq"),
                ("-m", "us_equity_data_api.collectors.feeds", "listings", "other"),
            ),
        )
        self.assertEqual(defs["prices"].commands, (("-m", "us_equity_data_api.collectors.dolt",),))
        self.assertEqual(defs["feeds"].commands, (("-m", "us_equity_data_api.collectors.feeds", "feeds"),))
        self.assertEqual(defs["integrity"].commands, (("-m", "us_equity_data_api.verification.sources_check",),))
        self.assertFalse(defs["integrity"].needs_writer_lock)

    def test_unconfigured_jobs_disabled_with_reason(self):
        defs = self.defs({})
        self.assertFalse(defs["corporate_actions"].enabled)
        self.assertIn("APPLE_NOTICES", defs["corporate_actions"].disabled_reason)
        self.assertFalse(defs["historical"].enabled)
        self.assertIn("ARCHIVE_BULK", defs["historical"].disabled_reason)
        for name in ("news", "filings", "directory", "prices", "feeds", "integrity"):
            self.assertTrue(defs[name].enabled, name)

    def test_configured_commands(self):
        defs = self.defs(
            {
                "SYMBOLS": "AAPL MSFT",
                "NEWS_SYMBOLS": "NVDA",
                "APPLE_NOTICES": "yes",
                "ARCHIVE_SYMBOLS": "AAPL MSFT",
                "MASSIVE_AUTHORIZED": "yes",
            }
        )
        self.assertEqual(
            defs["news"].commands,
            (
                ("-m", "us_equity_data_api.collectors.feeds", "news", "fed"),
                ("-m", "us_equity_data_api.collectors.feeds", "signals", "--", "NVDA"),
            ),
        )
        self.assertEqual(
            defs["filings"].commands, (("-m", "us_equity_data_api.collectors.sec", "--", "AAPL", "MSFT"),)
        )
        self.assertEqual(
            defs["corporate_actions"].commands,
            (
                ("-m", "us_equity_data_api.collectors.issuer",),
                ("-m", "us_equity_data_api.collectors.market", "AAPL", "MSFT", "--year", "2027"),
            ),
        )
        self.assertTrue(defs["corporate_actions"].enabled)
        self.assertEqual(
            defs["prices"].commands,
            (
                ("-m", "us_equity_data_api.collectors.dolt",),
                ("-m", "us_equity_data_api.collectors.market", "--massive", "2026-12-30", "2027-01-03"),
            ),
        )
        self.assertEqual(
            defs["historical"].commands,
            (("-m", "us_equity_data_api.collectors.market", "AAPL", "MSFT", "--year", "2026", "--year", "2027"),),
        )

    def test_historical_bulk_and_prices_disabled(self):
        defs = self.defs({"ARCHIVE_BULK": "yes", "DOLT_DAILY": "no"})
        self.assertEqual(
            defs["historical"].commands, (("-m", "us_equity_data_api.collectors.archive", "2026", "2027"),)
        )
        self.assertFalse(defs["prices"].enabled)
        self.assertIn("DOLT_DAILY", defs["prices"].disabled_reason)
        # Archive symbols still feed corporate_actions under ARCHIVE_BULK.
        defs = self.defs({"ARCHIVE_BULK": "yes", "ARCHIVE_SYMBOLS": "AAPL"})
        self.assertTrue(defs["corporate_actions"].enabled)

    def test_enable_disable_env(self):
        defs = self.defs({"SCHEDULER_NEWS": "no", "SCHEDULER_PRICES": "no"})
        self.assertFalse(defs["news"].enabled)
        self.assertEqual(defs["news"].disabled_reason, "SCHEDULER_NEWS=no")
        self.assertFalse(defs["prices"].enabled)
        with self.assertRaises(ValueError):
            self.defs({"SCHEDULER_NEWS": "maybe"})

    def test_cadence_override_env(self):
        defs = self.defs({"SCHEDULER_NEWS_INTERVAL_SECONDS": "120"})
        self.assertEqual(defs["news"].interval_seconds, 120)
        self.assertEqual(defs["news"].cadence, "every 2m")
        for bad in ("30", "99999999", "5m", "--help"):
            with self.assertRaises(ValueError, msg=bad):
                self.defs({"SCHEDULER_NEWS_INTERVAL_SECONDS": bad})

    def test_env_option_injection_rejected(self):
        for env in (
            {"SYMBOLS": "--help"},
            {"NEWS_SYMBOLS": "-rf"},
            {"ARCHIVE_SYMBOLS": "--year"},
        ):
            with self.assertRaises(ValueError, msg=str(env)):
                self.defs(env)

    def test_empty_symbols_disables_filings(self):
        defs = self.defs({"SYMBOLS": ""})
        self.assertFalse(defs["filings"].enabled)
        self.assertIn("SYMBOLS", defs["filings"].disabled_reason)


class StatePersistenceTest(SchedulerTestCase):
    def test_round_trip(self):
        store = StateStore(self.state_path)
        states = {
            "news": JobState(
                last_run=utc(2027, 1, 4, 15, 0),
                next_run=utc(2027, 1, 4, 15, 5),
                last_status="ok",
                consecutive_failures=0,
                last_finished=utc(2027, 1, 4, 15, 0),
            ),
            "filings": JobState(
                last_run=utc(2027, 1, 4, 14, 0),
                next_run=utc(2027, 1, 4, 14, 2),
                last_status="failed",
                consecutive_failures=3,
                last_error="ingest.py -- AAPL -> 1",
            ),
        }
        store.save(states)
        loaded = store.load()
        self.assertEqual(loaded["news"], states["news"])
        self.assertEqual(loaded["filings"], states["filings"])
        raw = json.loads(self.state_path.read_text())
        self.assertEqual(raw["version"], 1)
        self.assertEqual(
            set(raw["jobs"]["news"]),
            {
                "last_run",
                "next_run",
                "last_status",
                "consecutive_failures",
                "last_error",
                "last_finished",
            },
        )
        # Atomic write leaves no temp files behind.
        self.assertEqual(
            [p.name for p in Path(self.tmp.name).iterdir()],
            ["scheduler-status.json"],
        )

    def test_missing_and_corrupt_state(self):
        store = StateStore(self.state_path)
        self.assertEqual(store.load(), {})
        self.state_path.write_text("{not json")
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(store.load(), {})
        self.state_path.write_text(
            json.dumps({"jobs": {"news": {"next_run": "2027-01-04T15:00:00"}}})
        )
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(store.load(), {})  # naive timestamp rejected


class RunBehaviourTest(SchedulerTestCase):
    def test_once_runs_due_jobs_with_fake_runner(self):
        sched = self.make(env=only("news"))
        self.assertEqual(sched.run_once(), 0)
        self.assertEqual([c[0] for c in self.calls], [["-m", "us_equity_data_api.collectors.feeds", "news", "fed"]])
        # Children of locked jobs get DATA_LOCK_HELD=1 and an absolute DB.
        child_env = self.calls[0][1]
        self.assertEqual(child_env["DATA_LOCK_HELD"], "1")
        self.assertTrue(Path(child_env["DATA_DB"]).is_absolute())
        state = sched.states["news"]
        self.assertEqual(state.last_status, "ok")
        self.assertEqual(state.last_run, self.clock.now)
        self.assertEqual(state.next_run, self.clock.now + timedelta(minutes=5))
        # Persisted for the next process.
        reloaded = StateStore(self.state_path).load()
        self.assertEqual(reloaded["news"].last_status, "ok")
        self.assertEqual(reloaded["news"].next_run, state.next_run)

    def test_once_nothing_due(self):
        sched = self.make(env=only("news"))
        sched.states["news"] = JobState(
            last_run=self.clock.now,
            next_run=self.clock.now + timedelta(minutes=5),
            last_status="ok",
        )
        self.assertEqual(sched.run_once(), 0)
        self.assertEqual(self.calls, [])

    def test_once_failure_backoff_persisted_and_resets(self):
        outcomes = iter([1, 1, 0])

        def runner(command, child_env, timeout):
            self.calls.append((list(command), dict(child_env), timeout))
            return next(outcomes)

        sched = self.make(env=only("news"), runner=runner)
        self.assertEqual(sched.run_once(), 1)
        state = sched.states["news"]
        self.assertEqual(state.last_status, "failed")
        self.assertEqual(state.consecutive_failures, 1)
        self.assertEqual(state.next_run, self.clock.now + timedelta(seconds=60))
        self.assertIn("-m us_equity_data_api.collectors.feeds news fed -> 1", state.last_error)
        # Not due again until the backoff expires.
        self.assertEqual(sched.run_once(), 0)
        self.assertEqual(len(self.calls), 1)
        self.clock.advance(60)
        self.assertEqual(sched.run_once(), 1)
        self.assertEqual(state.consecutive_failures, 2)
        self.assertEqual(state.next_run, self.clock.now + timedelta(seconds=120))
        self.clock.advance(120)
        self.assertEqual(sched.run_once(), 0)
        self.assertEqual(state.consecutive_failures, 0)
        self.assertEqual(state.last_status, "ok")
        self.assertEqual(state.next_run, self.clock.now + timedelta(minutes=5))
        reloaded = StateStore(self.state_path).load()
        self.assertEqual(reloaded["news"].consecutive_failures, 0)

    def test_timeout_status(self):
        sched = self.make(env=only("news"), runner=lambda *a: "timeout")
        self.assertEqual(sched.run_once(), 1)
        self.assertEqual(sched.states["news"].last_status, "timeout")

    def test_no_overlap_reentrant(self):
        seen = []

        def runner(command, child_env, timeout):
            # Re-entering the same job while it runs must be refused.
            job = next(j for j in sched._defs(sched.now_fn()) if j.name == "news")
            seen.append(sched.run_job(job))
            return 0

        sched = self.make(env=only("news"), runner=runner)
        self.assertEqual(sched.run_once(), 0)
        self.assertEqual(seen, ["skipped-running"])
        self.assertEqual(sched.states["news"].last_status, "ok")

    def test_writer_lock_held_defers_without_failure(self):
        @contextlib.contextmanager
        def held_lock():
            raise SystemExit("another data writer holds the lock; not starting")
            yield  # pragma: no cover

        sched = self.make(env=only("news"), lock_factory=held_lock)
        self.assertEqual(sched.run_once(), 1)  # --once reports it
        state = sched.states["news"]
        self.assertEqual(state.last_status, "skipped-lock")
        self.assertEqual(state.consecutive_failures, 0)
        self.assertIsNone(state.last_run)  # never actually ran
        self.assertEqual(
            state.next_run,
            self.clock.now + timedelta(seconds=scheduler.LOCK_RETRY_SECONDS),
        )
        self.assertEqual(self.calls, [])

    def test_integrity_runs_without_writer_lock(self):
        @contextlib.contextmanager
        def forbidden_lock():
            raise AssertionError("integrity must not take the writer lock")
            yield  # pragma: no cover

        env = only("integrity")
        env["DATA_LOCK_HELD"] = "1"  # must not leak into the child
        sched = self.make(env=env, lock_factory=forbidden_lock)
        self.assertEqual(sched.run_once(), 0)
        self.assertEqual([c[0] for c in self.calls], [["-m", "us_equity_data_api.verification.sources_check"]])
        self.assertNotIn("DATA_LOCK_HELD", self.calls[0][1])

    def test_disabled_job_never_runs(self):
        sched = self.make(env=only())  # everything disabled
        self.assertEqual(sched.run_once(), 0)
        self.assertEqual(self.calls, [])
        job = sched._defs(self.clock.now)[0]
        self.assertEqual(sched.run_job(job), "disabled")

    def test_startup_stagger_bounds_herd(self):
        env = only("news", "filings", "feeds")
        env["SCHEDULER_STAGGER_SECONDS"] = "10"
        sched = self.make(env=env)
        results = sched.run_due(stagger=True)
        # Only the first overdue job runs immediately; the rest wait
        # for their stagger offsets even though all are overdue.
        self.assertEqual(list(results), ["news"])
        self.clock.advance(10)
        results = sched.run_due()
        self.assertEqual(list(results), ["filings"])
        self.clock.advance(10)
        results = sched.run_due()
        self.assertEqual(list(results), ["feeds"])

    def test_shutdown_stops_starting_new_jobs(self):
        sched = self.make(env=only("news", "filings"))
        sched.request_shutdown()
        self.assertEqual(sched.run_due(), {})
        self.assertEqual(self.calls, [])


class ListAndMainTest(SchedulerTestCase):
    def test_list_output_runs_nothing(self):
        def boom(command, child_env, timeout):
            raise AssertionError("--list must not run commands")

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = scheduler.main(
                ["--list"],
                env={},
                runner=boom,
                now_fn=self.clock,
                state_path=self.state_path,
            )
        self.assertEqual(code, 0)
        text = out.getvalue()
        for name in scheduler.JOB_NAMES:
            self.assertIn(name, text)
        for phrase in (
            "every 5m",
            "every 15m",
            "every 6h",
            "daily (every 24h)",
            "weekdays 16:30 America/New_York",
            "last_run",
            "next_run",
            "last_status",
            "APPLE_NOTICES",  # disabled reason for corporate_actions
            "ARCHIVE_BULK",  # disabled reason for historical
            "-m us_equity_data_api.collectors.feeds news fed",
            "us_equity_data_api.verification.sources_check",
        ):
            self.assertIn(phrase, text, phrase)
        # --list writes no state file.
        self.assertFalse(self.state_path.exists())

    def test_dry_run_alias_and_once_via_main(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(
                scheduler.main(
                    ["--dry-run"],
                    env=only("news"),
                    runner=lambda *a: 0,
                    now_fn=self.clock,
                    state_path=self.state_path,
                ),
                0,
            )
        self.assertIn("news", out.getvalue())
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(
                scheduler.main(
                    ["--once"],
                    env=only("news"),
                    runner=lambda *a: 0,
                    now_fn=self.clock,
                    state_path=self.state_path,
                ),
                0,
            )
        self.assertTrue(self.state_path.exists())

    def test_bad_config_exit_code(self):
        with contextlib.redirect_stderr(io.StringIO()):
            code = scheduler.main(
                ["--list"],
                env={"SCHEDULER_NEWS": "maybe"},
                now_fn=self.clock,
                state_path=self.state_path,
            )
        self.assertEqual(code, 2)


class DaemonTest(SchedulerTestCase):
    def test_daemon_ticks_and_persists(self):
        env = only("news")
        env["SCHEDULER_STAGGER_SECONDS"] = "0"
        sched = self.make(
            env=env, sleep_fn=lambda seconds: self.clock.advance(seconds)
        )
        self.assertEqual(sched.run_daemon(max_ticks=2), 0)
        # First tick runs news (never run); it is not due again within
        # the tick wait, so exactly one collector call happens.
        self.assertEqual(len(self.calls), 1)
        self.assertTrue(self.state_path.exists())
        # Daemon lock released on exit: a second daemon can start.
        sched2 = self.make(env=env, sleep_fn=lambda seconds: None)
        self.assertEqual(sched2.run_daemon(max_ticks=1), 0)

    def test_second_daemon_refused(self):
        env = only()
        sched = self.make(env=env, sleep_fn=lambda seconds: None)
        with scheduler._daemon_lock(self.state_path):
            with self.assertRaises(SystemExit):
                sched.run_daemon(max_ticks=1)

    def test_daemon_sigterm_exits_zero(self):
        # Real subprocess: all jobs disabled, daemon idles, SIGTERM
        # must produce a clean exit 0 and a persisted state file.
        env = {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "PYTHONDONTWRITEBYTECODE": "1",
            "DATA_DB": str(Path(self.tmp.name) / "market.sqlite"),
            **only(),
        }
        if os.environ.get("HOME"):
            env["HOME"] = os.environ["HOME"]
        proc = subprocess.Popen(
            [sys.executable, "scheduler.py"],
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            # Wait for the startup line before signalling.
            line = proc.stdout.readline()
            self.assertIn("daemon starting", line)
            proc.send_signal(signal.SIGTERM)
            _, stderr = proc.communicate(timeout=15)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
        self.assertEqual(proc.returncode, 0, stderr)
        self.assertTrue((Path(self.tmp.name) / "scheduler-status.json").exists())

    def test_cli_list_subprocess(self):
        env = {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "PYTHONDONTWRITEBYTECODE": "1",
            "DATA_DB": str(Path(self.tmp.name) / "market.sqlite"),
        }
        if os.environ.get("HOME"):
            env["HOME"] = os.environ["HOME"]
        result = subprocess.run(
            [sys.executable, "scheduler.py", "--list"],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("corporate_actions", result.stdout)
        self.assertFalse((Path(self.tmp.name) / "scheduler-status.json").exists())


if __name__ == "__main__":
    unittest.main()
