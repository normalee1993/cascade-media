"""Tests for the scheduler's steps, its watchdog and the record of discovery runs.

No child process of ours, no network: the services, the clock and the waits are
fakes, the database is a real temp file.
"""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch
from urllib.parse import urlsplit

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db
import media_automation as ma
import scheduler
from tests.test_service_helpers import BASE, Answer, Service


class Clock:
    """time.monotonic() that only moves when somebody waits."""

    def __init__(self, start=100_000.0):
        self.now = start

    def __call__(self):
        return self.now


class FakeEvent:
    """A shutdown_event whose wait() moves the clock instead of sleeping.
    `on_wait(event, seconds)` can set it, so a loop ends."""

    def __init__(self, clock, on_wait=None):
        self.clock, self.on_wait, self.flag, self.waits = clock, on_wait, False, []

    def is_set(self):
        return self.flag

    def set(self):
        self.flag = True

    def clear(self):
        self.flag = False

    def wait(self, seconds=None):
        self.waits.append(seconds)
        if len(self.waits) > 5000:
            raise AssertionError("the loop does not end")
        if not self.flag:
            self.clock.now += seconds or 0
            if self.on_wait:
                self.on_wait(self, seconds)
        return self.flag


class LoopCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.path = os.path.join(self.dir, "media_automation.db")
        self.patch(patch.dict(os.environ, {"DB_PATH": self.path, "DRY_RUN": "false"}))
        self.patch(patch.object(ma, "DB_PATH", self.path))
        saved = dict(scheduler._playback_state)

        def restore():
            scheduler._playback_state.clear()
            scheduler._playback_state.update(saved)

        self.addCleanup(restore)
        scheduler._playback_state.update(heartbeat=None, disabled=False)
        self.clock = Clock()
        self.patch(patch.object(scheduler.time, "monotonic", self.clock))

    def patch(self, p):
        out = p.start()
        self.addCleanup(p.stop)
        return out

    def connect(self):
        conn = db.connect()
        self.addCleanup(conn.close)
        return conn

    def event(self, on_wait=None):
        return self.patch(patch.object(scheduler, "shutdown_event", FakeEvent(self.clock, on_wait)))


# ------------------------------------------------------------------ one step
class LoopStepTests(LoopCase):
    def setUp(self):
        super().setUp()
        self.conn = self.connect()

    def step(self, fn, name="sweep", conn=None, seconds=None):
        return scheduler._loop_step(name, fn, conn or self.conn, seconds)

    def test_an_error_stays_inside_and_is_logged_with_its_name(self):
        def broken(*a, **kw):
            raise RuntimeError("no luck")

        with self.assertLogs("scheduler", "ERROR") as logged:
            self.step(broken, name="step-a")
        self.assertIn("step-a", logged.output[0])
        self.assertIn("no luck", logged.output[0])

    def test_traceback_only_at_the_first_failure_in_a_row(self):
        def broken(*a, **kw):
            raise RuntimeError("no luck")

        def tracebacks(times):
            with self.assertLogs("scheduler", "ERROR") as logged:
                for _ in range(times):
                    self.step(broken, name="step-b")
            return [bool(r.exc_info) for r in logged.records]

        self.assertEqual(tracebacks(3), [True, False, False])
        self.step(lambda *a, **kw: None, name="step-b")
        self.assertEqual(tracebacks(2), [True, False])

    def test_two_steps_do_not_share_the_failure_count(self):
        def broken(*a, **kw):
            raise RuntimeError("no luck")

        with self.assertLogs("scheduler", "ERROR") as logged:
            self.step(broken, name="step-c")
            self.step(broken, name="step-d")
        self.assertEqual([bool(r.exc_info) for r in logged.records], [True, True])

    def test_an_open_transaction_is_rolled_back(self):
        other = self.connect()

        def forgetful(*a, **kw):
            self.conn.execute("INSERT INTO app_state VALUES ('half', '1', 'now')")

        with self.assertLogs("scheduler", "ERROR") as logged:
            self.step(forgetful, name="step-e")
        self.assertFalse(self.conn.in_transaction)
        self.assertIn("step-e", "\n".join(logged.output))
        self.assertIsNone(db.get_state(other, "half"))
        db.set_state(other, "free", 1)  # the write lock is free again

    def test_rolled_back_after_an_error_too(self):
        def broken(*a, **kw):
            self.conn.execute("INSERT INTO app_state VALUES ('half', '1', 'now')")
            raise RuntimeError("no luck")

        with self.assertLogs("scheduler", "ERROR"):
            self.step(broken)
        self.assertFalse(self.conn.in_transaction)
        self.assertIsNone(db.get_state(self.conn, "half"))

    def test_a_clean_step_is_silent_and_keeps_its_work(self):
        with self.assertNoLogs("scheduler", "WARNING"):
            self.step(lambda *a, **kw: db.set_state(self.conn, "done", 1))
        self.assertEqual(db.get_state(self.conn, "done"), 1)

    def test_heartbeat_before_and_after(self):
        seen = []

        def slow(*a, **kw):
            seen.append(scheduler._playback_state["heartbeat"])
            self.clock.now += 500

        scheduler._playback_state["heartbeat"] = 1.0
        before = self.clock.now
        self.step(slow)
        self.assertEqual(seen, [before])
        self.assertEqual(scheduler._playback_state["heartbeat"], before + 500)

    def test_heartbeat_also_after_an_error(self):
        def broken(*a, **kw):
            self.clock.now += 500
            raise RuntimeError("no luck")

        with self.assertLogs("scheduler", "ERROR"):
            self.step(broken)
        self.assertEqual(scheduler._playback_state["heartbeat"], self.clock.now)

    def test_the_state_names_the_running_step(self):
        seen = []
        self.step(lambda *a, **kw: seen.append(scheduler._playback_state.get("step")), name="step-f")
        self.assertEqual(seen, ["step-f"])

    def test_time_limit_only_when_asked_for(self):
        svc = Service(Answer(200, []))
        with patch.object(ma, "SONARR_URL", "http://sonarr.test"):
            self.step(lambda *a, **kw: ma.sonarr_get("/x", session=svc), seconds=None)
            self.step(lambda *a, **kw: ma.sonarr_get("/x", session=svc), seconds=60)
            ma.sonarr_get("/x", session=svc)  # nothing is left behind
        self.assertEqual([c.timeout for c in svc.calls], [30, 10, 30])

    def test_a_step_whose_time_is_up_ends_there(self):
        svc = Service(Answer(200, []))
        reached = []

        def slow(*a, **kw):
            self.clock.now += 61
            ma.sonarr_get("/x", session=svc)
            reached.append(1)

        with self.assertLogs("scheduler", "WARNING") as logged:
            self.step(slow, name="step-g", seconds=60)
        self.assertEqual((svc.calls, reached), ([], []))
        self.assertIn("step-g", "\n".join(logged.output))


# ------------------------------------------------------------------ the loop
class PlaybackLoopTests(LoopCase):
    def run_loop(self, playback, favorites, rounds=1, on_wait=None):
        """Run the real loop with fake steps until it has waited `rounds` times."""
        def end(event, seconds):
            if len(event.waits) >= rounds:
                event.set()
            if on_wait:
                on_wait(event, seconds)

        event = self.event(end)
        scheduler._playback_state["generation"] = 5
        self.playback = MagicMock(side_effect=playback)
        self.favorites = MagicMock(side_effect=favorites)
        with patch.object(ma, "check_active_playback", self.playback), \
             patch.object(scheduler.favorites, "check_favorites", self.favorites):
            scheduler.playback_check_loop(5)
        return event

    def test_both_steps_run_with_the_loops_own_resources(self):
        event = self.run_loop(None, None, rounds=3)
        self.assertEqual((self.playback.call_count, self.favorites.call_count), (3, 3))
        for step in (self.playback, self.favorites):
            args, kwargs = step.call_args
            self.assertIsInstance(args[0], sqlite3.Connection)
            self.assertIsNotNone(kwargs["session"])
            self.assertIs(kwargs["stop_event"], event)

    def test_a_failing_step_does_not_stop_the_next(self):
        with self.assertLogs("scheduler", "ERROR"):
            self.run_loop(RuntimeError("no luck"), RuntimeError("no luck"), rounds=2)
        self.assertEqual((self.playback.call_count, self.favorites.call_count), (2, 2))

    def test_a_replaced_loop_stops_between_the_steps(self):
        def replaced(*a, **kw):
            scheduler._playback_state["generation"] += 1

        self.run_loop(replaced, None, rounds=9)
        self.assertEqual((self.playback.call_count, self.favorites.call_count), (1, 0))

    def test_shutdown_stops_between_the_steps(self):
        self.run_loop(lambda *a, **kw: scheduler.shutdown_event.set(), None, rounds=9)
        self.assertEqual((self.playback.call_count, self.favorites.call_count), (1, 0))

    def test_heartbeat_after_every_step(self):
        """Two steps that each take most of the allowed time are not a stall."""
        most = scheduler.PLAYBACK_STALL_SECONDS * 0.8
        stalled = []

        def slow(*a, **kw):
            self.clock.now += most
            stalled.append(scheduler.playback_loop_stalled())

        self.run_loop(slow, slow)
        self.assertEqual(stalled, [False, False])
        self.assertFalse(scheduler.playback_loop_stalled())

    def test_an_open_transaction_does_not_reach_the_next_step(self):
        def forgetful(conn, **kw):
            conn.execute("INSERT INTO app_state VALUES ('half', '1', 'now')")

        seen = []
        with self.assertLogs("scheduler", "ERROR"):
            self.run_loop(forgetful, lambda conn, **kw: seen.append(conn.in_transaction))
        self.assertEqual(seen, [False])

    def test_favorites_has_a_limit_and_playback_has_none(self):
        svc = Service(Answer(200, []))

        def call(*a, **kw):
            ma.sonarr_get("/x", session=svc)

        with patch.object(ma, "SONARR_URL", "http://sonarr.test"):
            self.run_loop(call, call)
        self.assertEqual(svc.calls[0].timeout, 30)
        self.assertLessEqual(svc.calls[1].timeout, 10)


class SlowUnlockTests(LoopCase):
    """The old unlock waits 120 seconds for SABnzbd on purpose, longer than any
    step limit. A limit there would silently drop the priority boost."""

    SERIES = {"id": 42, "title": "Example Show", "tvdbId": 999}

    def reply(self, call):
        host = urlsplit(call.url).hostname
        self.wire.append((host, call.method, call.path, dict(call.query), call.timeout))
        if host == "jellyfin.test" and call.path == "/Sessions":
            return Answer(200, [{"UserId": "user-1", "UserName": "tester", "NowPlayingItem": {
                "Type": "Episode", "IndexNumber": 1, "ParentIndexNumber": 2,
                "SeriesName": "Example Show", "SeriesId": "jf-1"}}])
        if host == "sab.test":
            if call.query.get("name") == "priority":
                self.boosted.append((call.query["value"], call.query["value2"], self.clock.now - self.began))
                return Answer(200, {"status": True, "position": 0})
            # The downloads show up late, only after the long wait.
            late = self.clock.now - self.began >= 120
            return Answer(200, {"queue": {"slots": [
                {"nzo_id": "nzo-2", "priority": "Normal", "status": "Queued"},
                {"nzo_id": "nzo-3", "priority": "Normal", "status": "Queued"}] if late else []}})
        if call.path.endswith("/series"):
            return Answer(200, [self.SERIES])
        if call.path.endswith("/episode"):
            return Answer(200, [{"id": 100 + n, "seasonNumber": 2, "episodeNumber": n, "monitored": True}
                                for n in (1, 2, 3)])
        if call.path.endswith("/queue"):
            return Answer(200, {"totalRecords": 2, "records": [
                {"id": 1, "seriesId": 42, "episodeId": 102, "downloadId": "nzo-2"},
                {"id": 2, "seriesId": 42, "episodeId": 103, "downloadId": "nzo-3"}]})
        return Answer(200, {"id": 1})

    def test_the_boost_is_finished_however_long_it_takes(self):
        self.wire, self.boosted = [], []
        for name, value in {**BASE, "JELLYFIN_USER_IDS": ["user-1"], "SABNZBD_QUEUE_WAIT_SECONDS": 120}.items():
            self.patch(patch.object(ma, name, value))
        self.patch(patch.object(ma.time, "sleep", side_effect=AssertionError("must use the event")))
        svc = Service(self.reply)
        svc.close = lambda: None
        self.patch(patch.object(scheduler.requests, "Session", return_value=svc))
        interval = scheduler.PLAYBACK_CHECK_INTERVAL
        self.event(lambda event, seconds: event.set() if seconds == interval else None)
        self.assertNotEqual(interval, 120)
        limits = []

        def favorites(*a, **kw):
            limits.append(self.clock.now)
            ma.radarr_get("/after", session=kw["session"])  # its own 60 s start now

        self.began = self.clock.now
        scheduler._playback_state["generation"] = 5
        with patch.object(scheduler.favorites, "check_favorites", favorites):
            scheduler.playback_check_loop(5)

        self.assertEqual([b[:2] for b in self.boosted], [("nzo-2", "2"), ("nzo-3", "1")])
        self.assertGreaterEqual(self.boosted[0][2], 120)
        conn = self.connect()
        self.assertTrue(ma.is_season_unlocked(conn, 42, 2))
        self.assertTrue(ma.is_season_boosted(conn, 42, 2))
        self.assertGreaterEqual(limits[0] - self.began, 120)
        after = [w for w in self.wire if w[2].endswith("/after")]
        self.assertEqual(len(after), 1)
        self.assertLessEqual(after[0][4], 10)


# -------------------------------------------------------------- the watchdog
class WatchdogTests(LoopCase):
    def setUp(self):
        super().setUp()
        self.started = []

        def stands_still(generation=None):
            self.started.append(generation)

        self.patch(patch.object(scheduler, "playback_check_loop", stands_still))
        scheduler._playback_state.update(restarts=[], step=None)

    def watch(self, seconds, tick, on_wait=None):
        """Run the watchdog for `seconds` of fake time. Returns the tick mock."""
        end = self.clock.now + seconds

        def step(event, waited):
            if on_wait:
                on_wait()
            if self.clock.now > end:
                event.set()

        self.event(step)
        mock = MagicMock(side_effect=tick)
        with patch.object(scheduler.alerts, "tick", mock):
            scheduler.playback_watchdog_loop(check_every=60)
        return mock

    def alive(self):
        scheduler._playback_state["heartbeat"] = self.clock.now

    def test_tick_every_quarter_of_an_hour(self):
        self.alive()
        tick = self.watch(2 * 3600, None, on_wait=self.alive)
        self.assertGreaterEqual(tick.call_count, 7)
        self.assertLessEqual(tick.call_count, 9)

    def test_tick_gets_its_own_short_lived_connection(self):
        seen = []

        def tick(conn, api, playback=None, **kw):
            seen.append((conn, api, playback))
            self.assertEqual(conn.execute("PRAGMA busy_timeout").fetchone()[0], 5000)
            self.assertIn("app_state", {r[0] for r in conn.execute("SELECT name FROM sqlite_master")})

        self.alive()
        self.watch(3600, tick, on_wait=self.alive)
        conn, api, playback = seen[0]
        self.assertIs(api, ma)
        self.assertEqual(playback["restarts"], [])
        self.assertIs(playback["disabled"], False)
        self.assertIn("step", playback)
        for conn, _, _ in seen:
            with self.assertRaises(sqlite3.ProgrammingError):
                conn.execute("SELECT 1")  # closed

    def test_a_failing_tick_never_stops_the_watchdog(self):
        self.alive()
        with self.assertLogs("scheduler", "WARNING"):
            tick = self.watch(2 * 3600, RuntimeError("no luck"), on_wait=self.alive)
        self.assertGreaterEqual(tick.call_count, 2)
        # ... and it still does its first job.
        scheduler._playback_state["heartbeat"] = self.clock.now - scheduler.PLAYBACK_STALL_SECONDS - 1
        with self.assertLogs("scheduler", "ERROR"):
            self.watch(120, RuntimeError("no luck"))
        self.assertEqual(len(self.started), 1)

    def test_a_locked_database_never_stops_the_watchdog(self):
        self.alive()
        with patch.object(scheduler.db, "connect", side_effect=sqlite3.OperationalError("locked")) as connect, \
             self.assertLogs("scheduler", "WARNING"):
            tick = self.watch(2 * 3600, None, on_wait=self.alive)
        self.assertGreaterEqual(connect.call_count, 2)
        tick.assert_not_called()

    def test_a_hang_names_its_step_and_is_reported_to_tick(self):
        scheduler._playback_state.update(heartbeat=self.clock.now - scheduler.PLAYBACK_STALL_SECONDS - 1,
                                         step="favorites")
        seen = []
        with self.assertLogs("scheduler", "ERROR") as logged:
            self.watch(1000, lambda conn, api, playback=None, **kw: seen.append(playback))
        self.assertIn("favorites", logged.output[0])
        self.assertEqual(len(self.started), 1)
        last = seen[-1]
        self.assertEqual(len(last["restarts"]), 1)
        moment = datetime.fromisoformat(last["restarts"][0])
        self.assertLess(abs((datetime.now(timezone.utc) - moment).total_seconds()), 60)

    def test_a_loop_that_was_switched_off_is_reported(self):
        scheduler._playback_state.update(heartbeat=self.clock.now, disabled=True)
        seen = []
        self.watch(1000, lambda conn, api, playback=None, **kw: seen.append(playback))
        self.assertIs(seen[-1]["disabled"], True)
        self.assertEqual(self.started, [])


# ----------------------------------------------------------- discovery's runs
class DiscoveryRunTests(LoopCase):
    def run_script(self, outcome, args=("discover",)):
        """run_trakt_script with a child that ends with `outcome` (code, exception or function)."""
        def child(cmd, timeout):
            self.assertIn("/app/trakt_discovery.py", cmd)
            if callable(outcome):
                return MagicMock(returncode=outcome())
            if isinstance(outcome, BaseException):
                raise outcome
            return MagicMock(returncode=outcome)

        with patch.object(scheduler, "_run_tracked", side_effect=child) as run:
            out = scheduler.run_trakt_script(list(args))
        run.assert_called_once()
        return out

    def rows(self):
        conn = self.connect()
        return [(job, ok, finished is not None, json.loads(detail or "{}")) for job, ok, finished, detail in
                conn.execute("SELECT job, ok, finished_at, detail FROM job_runs ORDER BY id")]

    def test_a_good_run(self):
        self.assertTrue(self.run_script(0))
        self.assertEqual([r[:3] for r in self.rows()], [("discovery", 1, True)])

    def test_the_row_is_open_while_the_child_runs(self):
        open_rows = []

        def child():
            open_rows.extend(self.rows())
            return 0

        self.run_script(child)
        self.assertEqual([r[:3] for r in open_rows], [("discovery", None, False)])

    def test_the_number_the_child_wrote_survives_the_end(self):
        """The child notes `requested` in the open row; the scheduler closes that row."""
        def child(code):
            conn = self.connect()
            with conn:
                conn.execute("UPDATE job_runs SET detail = ? WHERE finished_at IS NULL",
                             (json.dumps({"requested": 3}),))
            return code

        self.assertTrue(self.run_script(lambda: child(0)))
        self.assertFalse(self.run_script(lambda: child(1)))
        good, bad = self.rows()
        self.assertEqual((good[1], good[3].get("requested")), (1, 3))
        self.assertEqual((bad[1], bad[3].get("requested"), bad[3].get("reason")), (0, 3, "exit 1"))

    def test_reasons(self):
        for outcome, reason in ((3, "database read-only"), (4, "watched history unreadable"), (1, "exit 1"),
                                (-15, "exit -15"), (subprocess.TimeoutExpired("x", 300), "timeout")):
            with self.assertLogs("scheduler", "ERROR"):
                self.assertFalse(self.run_script(outcome))
            job, ok, finished, detail = self.rows()[-1]
            self.assertEqual((ok, finished, detail.get("reason")), (0, True, reason))

    def test_a_run_that_could_not_start_is_not_left_open(self):
        with self.assertLogs("scheduler", "ERROR"):
            self.assertFalse(self.run_script(OSError("no python")))
        self.assertEqual([r[:3] for r in self.rows()], [("discovery", 0, True)])

    def test_a_dry_run_is_not_recorded(self):
        with patch.dict(os.environ, {"DRY_RUN": "true"}):
            self.assertTrue(self.run_script(0))
        self.assertTrue(self.run_script(0, args=("discover", "--dry-run")))
        self.assertEqual(self.rows(), [])

    def test_recording_never_stops_or_fails_a_run(self):
        for name in ("connect", "job_start", "job_end"):
            with patch.object(scheduler.db, name, side_effect=sqlite3.OperationalError("locked")):
                self.assertTrue(self.run_script(0), name)
        self.assertFalse(scheduler.trakt_lock.locked())

    def test_a_skipped_run_leaves_no_row(self):
        with scheduler.trakt_lock:
            self.assertFalse(scheduler.run_trakt_script(["discover"]))
        self.assertEqual(self.rows(), [])


# -------------------------------------------------------- children and start
class ChildTests(LoopCase):
    @unittest.skipUnless(os.path.exists("/proc/self/oom_score_adj"), "Linux only")
    def test_the_kernel_stops_a_child_first(self):
        code = ("import sys, time\n"
                "for _ in range(200):\n"
                "    if open('/proc/self/oom_score_adj').read().strip() == '500': sys.exit(9)\n"
                "    time.sleep(0.005)\n")
        self.assertEqual(scheduler._run_tracked([sys.executable, "-S", "-c", code], timeout=10).returncode, 9)

    def test_it_is_only_a_wish(self):
        real = open

        def refuse(path, *a, **kw):
            if str(path).startswith("/proc/"):
                raise PermissionError("no")
            return real(path, *a, **kw)

        with patch("builtins.open", refuse):
            self.assertEqual(scheduler._run_tracked([sys.executable, "-S", "-c", "raise SystemExit(4)"],
                                                    timeout=10).returncode, 4)


class MainTests(LoopCase):
    def run_main(self, connect):
        order = []

        def note(name, out=None):
            def fn(*a, **kw):
                order.append(name)
                return out
            return fn

        thread = MagicMock(side_effect=note("thread", MagicMock()))
        event = self.event()

        def poll(*a, **kw):
            order.append("poll")
            event.set()

        umask = os.umask(0o022)
        self.addCleanup(os.umask, umask)
        os.umask(umask)
        with patch.object(scheduler.signal, "signal"), \
             patch.object(scheduler, "BoundedThreadingHTTPServer"), \
             patch.object(scheduler, "webhook_executor"), \
             patch.object(scheduler.webui_server, "start"), \
             patch.object(scheduler, "_start_playback_thread", side_effect=note("thread")), \
             patch.object(scheduler.threading, "Thread", thread), \
             patch.object(scheduler, "run_poll_script", side_effect=poll), \
             patch.object(scheduler, "RUN_CATCHUP_ON_START", False), \
             patch.object(scheduler.db, "connect", side_effect=connect(order)):
            scheduler.main()
        return order

    def test_the_tables_exist_before_anything_starts(self):
        conns = []

        def connect(order):
            def fn(*a, **kw):
                order.append("db")
                conns.append(MagicMock())
                return conns[-1]
            return fn

        order = self.run_main(connect)
        self.assertEqual(order[0], "db")
        self.assertEqual(order.count("db"), 1)
        conns[0].close.assert_called_once()
        self.assertIn("poll", order)

    def test_a_broken_database_does_not_stop_the_start(self):
        def connect(order):
            def fn(*a, **kw):
                raise sqlite3.OperationalError("unable to open database file")
            return fn

        self.assertIn("poll", self.run_main(connect))


if __name__ == "__main__":
    unittest.main()
