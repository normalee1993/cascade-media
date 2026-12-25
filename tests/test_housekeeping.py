"""Tests for the small background jobs (housekeeping.py, v1.14.0) and for how the
scheduler starts them.

The jobs run against a real database file and the small Trakt of
test_trakt_ratings.py, with a clock that is moved by hand. The scheduler's child
is a fake process, except where two real ones are needed to meet each other.
"""

import os
import signal
import subprocess
import sys
import textwrap
import threading
import time
import unittest
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
import housekeeping
import media_automation as ma
import scheduler
from tests.test_loop import LoopCase
from tests.test_service_helpers import BASE
from tests.test_trakt_ratings import ACTIVITIES, DOWN, RatingsCase

DAY = 86400


class JobCase(RatingsCase):
    def setUp(self):
        super().setUp()
        for p in self.clock.patches(housekeeping):
            self.patch(p)
        self.done = []

    def step(self, name, seconds=0, limit=30, fn=None):
        def job(conn):
            self.done.append(name)
            if fn:
                fn(conn)
        return name, seconds, limit, job

    def run_steps(self, *steps):
        self.done.clear()
        out = housekeeping.run(self.conn, steps)
        self.assertFalse(self.conn.in_transaction, "an open transaction would block every other process")
        return out


# ------------------------------------------------------------------ the rhythm
class RunTests(JobCase):
    def test_every_step_has_its_own_rhythm(self):
        steps = self.step("always"), self.step("hourly", 3600), self.step("daily", DAY)
        ok, later = "ok", "not due"
        for wait, hourly, daily in ((0, ok, ok), (15, later, later), (46, ok, later), (23 * 60, ok, ok)):
            self.later(minutes=wait)
            with self.subTest(wait=wait):
                self.assertEqual(self.run_steps(*steps), {"always": ok, "hourly": hourly, "daily": daily})
                self.assertEqual(self.done, [n for n, r in (("always", ok), ("hourly", hourly), ("daily", daily))
                                             if r == ok])

    def test_the_rhythm_survives_a_new_process(self):
        steps = (self.step("daily", DAY),)
        self.run_steps(*steps)
        self.later(minutes=15)
        self.conn = self.open()
        self.assertEqual(self.run_steps(*steps), {"daily": "not due"})

    def test_a_failing_step_does_not_stop_the_next(self):
        def broken(conn):
            raise RuntimeError("no luck")

        for trouble in (broken, lambda conn: ma.sonarr_get("/x"), lambda conn: conn.execute("SELECT nonsense")):
            with patch.object(ma, "SONARR_URL", "http://sonarr.test:8989"):
                self.trakt.broken = {"/api/v3/x": DOWN}
                out = self.run_steps(self.step("first", fn=trouble), self.step("second"))
            self.assertEqual(out, {"first": "failed", "second": "ok"})
            self.assertEqual(self.done, ["first", "second"])

    def test_the_failure_is_logged_with_the_name_of_the_step(self):
        def broken(conn):
            raise RuntimeError("no luck")

        self.logs.clear()
        self.run_steps(self.step("step-a", fn=broken), self.step("step-b"))
        text = "\n".join(self.lines(30))  # warnings and errors
        self.assertIn("step-a", text)
        self.assertIn("no luck", text)
        self.assertNotIn("step-b", text)

    def test_half_the_work_of_a_failed_step_is_not_kept(self):
        def half(conn):
            conn.execute("INSERT INTO app_state (key, value, updated_at) VALUES ('half', '1', 'x')")
            raise RuntimeError("no luck")

        def other(conn):
            db.set_state(conn, "other", 1)

        self.run_steps(self.step("first", fn=half), self.step("second", fn=other))
        self.assertIsNone(db.get_state(self.conn, "half"))
        self.assertEqual(db.get_state(self.conn, "other"), 1)

    def test_a_step_that_used_up_its_time_gets_no_more_answers(self):
        """And the next step starts with its own time."""
        seen = []

        def slow(conn):
            self.later(seconds=31)
            ma.sonarr_get("/x")

        def quick(conn):
            self.trakt.broken = {"/api/v3/x": (200, {"fine": True})}
            seen.append(ma.sonarr_get("/x"))

        for name, value in BASE.items():
            self.patch(patch.object(ma, name, value))
        self.trakt.calls.clear()
        out = self.run_steps(self.step("slow", limit=30, fn=slow), self.step("quick", limit=30, fn=quick))
        self.assertEqual(out, {"slow": "failed", "quick": "ok"})
        self.assertEqual(seen, [{"fine": True}])
        self.assertEqual(len(self.trakt.calls), 1)

    def test_two_that_meet_do_a_daily_job_once(self):
        inside, go = threading.Event(), threading.Event()

        def job(conn):
            inside.set()
            go.wait(3)

        steps, results = (self.step("daily", DAY, fn=job),), {}
        other = self.open()
        first = threading.Thread(target=lambda: results.update(first=housekeeping.run(self.conn, steps)))
        first.start()
        try:
            self.assertTrue(inside.wait(3))
            results["second"] = housekeeping.run(other, steps)
        finally:
            go.set()
            first.join(5)
        self.assertEqual(self.done, ["daily"])
        self.assertEqual(results, {"first": {"daily": "ok"}, "second": {"daily": "not due"}})


# ------------------------------------------------------------------- the jobs
class JobTests(JobCase):
    def run_all(self):
        self.trakt.calls.clear()
        out = housekeeping.run(self.conn)
        self.assertFalse(self.conn.in_transaction)
        return out

    def old_run(self, days):
        with self.conn:
            self.conn.execute("INSERT INTO job_runs (job, started_at) VALUES ('discovery', ?)",
                              (db.iso(self.now(days=-days)),))

    def kept(self):
        return self.conn.execute("SELECT COUNT(*) FROM job_runs WHERE job = 'discovery'").fetchone()[0]

    def test_the_jobs_of_this_release(self):
        self.assertEqual({name: (seconds, limit) for name, seconds, limit, _ in housekeeping.STEPS},
                         {"stars": (0, 60), "blocks": (DAY, 60), "viewing": (3600, 120), "prune": (DAY, 30)})

    def test_the_viewing_log_is_looked_at_every_hour(self):
        """Its own answer is what the step says, and a fault in it stops nobody."""
        with patch.object(housekeeping.viewing_log, "upkeep") as job:
            for wait, answer, want, runs in ((0, "ok", "ok", 1), (15, "ok", "not due", 1), (46, "failed", "failed", 2),
                                             (61, RuntimeError("no luck"), "failed", 3), (61, "not due", "not due", 4)):
                self.later(minutes=wait)
                job.side_effect = [answer]
                with self.subTest(runs=runs, wait=wait):
                    out = self.run_all()
                    self.assertEqual((out["viewing"], job.call_count), (want, runs))
                    self.assertIn(out["prune"], ("ok", "not due"))

    def test_nobody_is_recorded_so_trakt_is_not_asked_for_plays(self):
        with patch.dict(os.environ, {"HISTORY_USERS": "", "KEEP_MODE": "off"}):
            self.assertEqual(self.run_all()["viewing"], "not due")
        self.assertEqual(self.trakt.calls, [])

    def test_blocks_are_taken_back_whatever_the_queue_guard_is_set_to(self):
        with patch.object(housekeeping.queue_guard, "release_blocks") as job:
            for runs, mode in enumerate(("off", "dry-run", "on"), 1):
                self.later(days=2)
                with self.subTest(mode), patch.dict(os.environ, {"QUEUE_GUARD": mode}):
                    self.assertEqual((self.run_all()["blocks"], job.call_count), ("ok", runs))

    def test_the_stars_are_read_at_every_run(self):
        for mode in ("dry-run", "on"):
            self.patch(patch.dict(os.environ, {"KEEP_MODE": mode}))
            self.switch_on(mode)
            for _ in range(2):
                self.later(minutes=15)
                self.trakt.give("movies", 1, 9)
                self.assertEqual(self.run_all()["stars"], "ok")
                self.assertEqual(list(self.stars()), [("movie", 10_001)])
                self.assertIn(ACTIVITIES, self.trakt.asked())

    def test_trakt_is_not_asked_while_stars_decide_nothing(self):
        self.trakt.give("movies", 1, 9)
        for off in ("KEEP_MODE", "KEEP_STAR_THRESHOLD"):
            with self.subTest(off), patch.dict(os.environ, {"KEEP_MODE": "on", "KEEP_STAR_THRESHOLD": "8", off: "off"}):
                self.later(days=2)
                out = self.run_all()
                self.assertEqual(self.trakt.calls, [])
                self.assertEqual(self.table(), [])
                self.assertEqual(out["prune"], "ok")

    def test_old_records_are_deleted_once_a_day(self):
        self.old_run(399)
        self.old_run(401)
        self.assertEqual(self.run_all()["prune"], "ok")
        self.assertEqual(self.kept(), 1)
        self.old_run(401)
        self.later(minutes=15)
        self.assertEqual(self.run_all()["prune"], "not due")
        self.assertEqual(self.kept(), 2)
        self.later(hours=24)
        self.assertEqual(self.run_all()["prune"], "ok")
        self.assertEqual(self.kept(), 0)

    def test_the_rest_is_done_while_trakt_is_down(self):
        self.trakt.broken = {ACTIVITIES: DOWN}
        self.old_run(401)
        self.assertEqual(self.run_all()["prune"], "ok")
        self.assertEqual(self.kept(), 0)

    def test_a_slow_trakt_is_given_up_after_a_minute(self):
        """And half the stars are not taken for all of them."""
        self.switch_on()
        for n in range(1, 1501):
            self.trakt.give("movies", n, 9, tell=False)
        self.trakt.tell("movies")
        self.trakt.seconds = 25
        out = self.run_all()
        self.assertLessEqual(len(self.trakt.calls), 4)
        self.assertEqual(self.table(), [])
        self.assertEqual(out["prune"], "ok")
        self.trakt.seconds = 0
        self.later(minutes=15)
        self.run_all()
        self.assertEqual(len(self.stars()), 1500)


# ------------------------------------------------------------------ the script
class ScriptTests(JobCase):
    def test_main_does_what_is_due(self):
        for argv in (["housekeeping.py"], ["housekeeping.py", "--dry-run"]):
            # The scheduler hands its own --dry-run on to every child.
            with self.subTest(argv), patch.object(housekeeping, "STEPS", (self.step("one"), self.step("two"))):
                self.done.clear()
                self.assertFalse(housekeeping.main(argv), "a good run ends with 0")
                self.assertEqual(self.done, ["one", "two"])

    def test_two_at_once_do_each_job_once(self):
        """Two real processes: the one of the poll and one started by hand. Also
        for a job that is due every time, or both would ask Trakt for everything."""
        note = os.path.join(self.dir, "note")
        code = textwrap.dedent(f"""
            import os, sys, time
            sys.path.insert(0, {ROOT!r})
            import housekeeping

            def job(name):
                def fn(conn):
                    with open({note!r}, "a") as f:
                        f.write(name + "\\n")
                    if name == "always":  # until the other one is through, two seconds at most
                        for _ in range(100):
                            if os.path.exists({note!r} + ".end"):
                                break
                            time.sleep(0.02)
                return fn

            housekeeping.STEPS = (("always", 0, 30, job("always")), ("daily", {DAY}, 30, job("daily")))
            print("ready", flush=True)
            sys.stdin.readline()
            housekeeping.main(["housekeeping.py"])
            open({note!r} + ".end", "w").close()
        """)
        children = [subprocess.Popen([sys.executable, "-c", code], text=True, stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) for _ in range(2)]
        try:
            for child in children:
                self.assertEqual(child.stdout.readline(), "ready\n")
            for child in children:
                child.stdin.write("go\n")
                child.stdin.flush()
            for child in children:
                self.assertEqual(child.wait(timeout=15), 0)
        finally:
            for child in children:
                child.kill()
                child.wait()
                child.stdin.close()
                child.stdout.close()
        with open(note) as f:
            self.assertEqual(sorted(f.read().split()), ["always", "daily"])


# -------------------------------------------------------------- the scheduler
class Child:
    """A process of the scheduler. The poll ends at once; what housekeeping does
    is up to the test: "ok", "hang", "busy" (ends after a moment) or a function."""

    pid = 2 ** 30  # nobody has this number

    def __init__(self, house, cmd):
        self.house, self.cmd = house, cmd
        self.is_poll = cmd[1].endswith("media_automation.py")
        self.returncode, self.ended, self.stopped_by = None, threading.Event(), None

    def end(self, code, by=None):
        if self.returncode is None:
            self.returncode, self.stopped_by = code, by
            with self.house.lock:
                self.house.alive.discard(self)
            self.ended.set()

    def poll(self):
        return self.returncode

    def terminate(self):
        self.end(-signal.SIGTERM, "terminate")

    def kill(self):
        self.end(-signal.SIGKILL, "kill")

    def wait(self, timeout=None):
        if self.returncode is None:
            self.house.waited.append((self, timeout))
            if self.is_poll:
                self.end(self.house.poll_code)
            elif callable(self.house.outcome):
                self.house.outcome(self)
            elif self.house.outcome == "ok":
                self.end(0)
            elif self.house.outcome == "busy":
                self.ended.wait(0.05)
                self.end(0)
        # Hanging: a real process would sit there until the limit. A moment stands for it.
        if not self.ended.wait(0.2 if timeout is not None else 5):
            if timeout is None:
                raise AssertionError("waiting for a child that hangs, without a limit")
            raise subprocess.TimeoutExpired(self.cmd, timeout)
        return self.returncode


class House:
    """Stands in for subprocess.Popen and remembers every child."""

    def __init__(self):
        self.lock = threading.Lock()
        self.children, self.alive, self.waited = [], set(), []
        self.outcome, self.poll_code, self.most, self.refuse = "ok", 0, 0, 0

    def __call__(self, cmd, *args, **kwargs):
        child = Child(self, cmd)
        with self.lock:
            if not child.is_poll and self.refuse:
                self.refuse -= 1
                raise OSError("no more processes")
            self.children.append(child)
            self.alive.add(child)
            self.most = max(self.most, len([c for c in self.alive if not c.is_poll]))
        return child

    @property
    def polls(self):
        return [c for c in self.children if c.is_poll]

    @property
    def jobs(self):
        return [c for c in self.children if not c.is_poll]


def until(condition, seconds=1.5):
    """Give a background thread the chance to get there. Returns whether it did."""
    end = time.time() + seconds
    while not condition():
        if time.time() > end:
            return False
        threading.Event().wait(0.002)
    return True


class SchedulerTests(LoopCase):
    """scheduler.main() with everything but the poll loop taken out."""

    def setUp(self):
        super().setUp()
        self.house = House()
        self.threads = threading.active_count()
        self.patch(patch.object(subprocess, "Popen", self.house))
        for target, name in ((scheduler.signal, "signal"), (scheduler, "BoundedThreadingHTTPServer"),
                             (scheduler, "webhook_executor"), (scheduler.webui_server, "start"),
                             (scheduler, "_start_playback_thread"), (scheduler, "start_webhook_server"),
                             (scheduler, "playback_watchdog_loop")):
            self.patch(patch.object(target, name))
        for name in ("RUN_CATCHUP_ON_START", "TRAKT_DISCOVERY_ENABLED"):
            self.patch(patch.object(scheduler, name, False))
        self.patch(patch.object(sys, "argv", ["scheduler.py"]))
        umask = os.umask(0o022)
        self.addCleanup(os.umask, umask)

    def settle(self, condition=None):
        """Wait until housekeeping has started and ended (or for `condition`). False if that never came."""
        condition = condition or (lambda: len(self.house.jobs) == len(self.house.polls))
        came = until(lambda: condition() and not self.house.alive)
        until(lambda: threading.active_count() <= self.threads, 0.3)  # a thread that waited for it is through, too
        return came

    def main(self, polls=3, between=None):
        """Run until `polls` polls are done. between() is called in each pause and may
        wait for something; if it says False that never came, and the run ends."""
        def on_wait(event, seconds):
            if seconds == scheduler.INTERVAL_MINUTES * 60:
                if between and between() is False:
                    event.set()
                if len(self.house.polls) >= polls:
                    event.set()

        event = self.event(on_wait)
        with self.assertLogs("scheduler", "INFO") as self.logged:
            scheduler.main()
        self.assertTrue(until(lambda: not self.house.alive), "a child is left behind")
        return event

    def test_it_starts_after_every_poll(self):
        def between():
            return self.settle(lambda: len(self.house.jobs) == len(self.house.polls))

        for code in (0, 1):  # also when the poll went wrong
            self.house.children.clear()
            self.house.poll_code = code
            self.main(3, between)
            self.assertEqual([c.is_poll for c in self.house.children], [True, False] * 3)
        for child in self.house.jobs:
            self.assertEqual(child.cmd[0], sys.executable)
            self.assertEqual(os.path.basename(child.cmd[1]), "housekeeping.py")

    def test_it_gets_15_minutes(self):
        self.main(1, self.settle)
        self.assertEqual([t for child, t in self.house.waited if not child.is_poll], [15 * 60])

    def test_never_two_at_once(self):
        """However it is started, the next poll may come before it has ended."""
        self.house.outcome = "busy"
        self.main(6)
        self.assertTrue(self.house.jobs, "no housekeeping at all")
        self.assertEqual(self.house.most, 1)

    def test_one_that_hangs_is_ended_and_the_polls_go_on(self):
        self.house.outcome = "hang"
        self.main(3, self.settle)
        self.assertEqual(len(self.house.polls), 3)
        self.assertEqual([c.stopped_by for c in self.house.jobs], ["kill"] * 3)

    def test_the_next_one_starts_after_one_that_hung(self):
        self.house.outcome = "hang"

        def between():
            came = self.settle()
            self.house.outcome = "ok"
            return came

        self.main(2, between)
        self.assertEqual([c.returncode for c in self.house.jobs], [-signal.SIGKILL, 0])

    def test_one_that_can_not_be_started_does_not_stop_the_polls(self):
        self.house.refuse = 1
        self.main(3, lambda: self.settle(lambda: len(self.house.jobs) == len(self.house.polls) - 1))
        self.assertEqual((len(self.house.polls), len(self.house.jobs)), (3, 2))

    def test_a_stop_of_the_container_ends_it(self):
        def stop(child):
            scheduler._handle_shutdown_signal(signal.SIGTERM, None)

        self.house.outcome = stop
        self.main(5, self.settle)
        self.assertEqual([c.stopped_by for c in self.house.jobs], ["terminate"])
        self.assertEqual(len(self.house.polls), 1)

    def test_nothing_is_started_after_a_stop(self):
        """The stop comes while the poll runs."""
        real = Child.wait

        def wait(child, timeout=None):
            if child.is_poll:
                scheduler._handle_shutdown_signal(signal.SIGTERM, None)
            return real(child, timeout)

        with patch.object(Child, "wait", wait):
            self.main(5)
        self.assertEqual((len(self.house.polls), self.house.jobs), (1, []))


if __name__ == "__main__":
    unittest.main()
