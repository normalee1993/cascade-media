"""Tests for webui/jobs.py: work the settings page starts in the background.

Every job here is a real child process, a script of a few lines in a temporary
folder. No job exists in the app yet, so these tests are its only user.
"""

import json
import logging
import os
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import scheduler
from tests.webui_fixtures import container
from webui import jobs, server

SAY = "import json, sys, time, os, signal\ndef say(**line): print(json.dumps(line), flush=True)\n"
# Says that it is there, and goes on until somebody stops it.
ENDLESS = "say(phase='Reading', done=3, total=552, pid=os.getpid())\ntime.sleep(60)\n"


def alive(pid):
    """Is the process still running? A finished one that nobody collected is not."""
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


class JobCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder, self.names = tmp.name, []
        quick = patch.object(jobs, "KILL_AFTER", 0.3)
        quick.start()
        self.addCleanup(quick.stop)
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.addCleanup(self.stop_all)  # runs before the folder goes

    def stop_all(self):
        for name in self.names:
            jobs.cancel(name)
        self.wait(lambda: not jobs.running(), "a job outlived its test")

    def wait(self, true, why="it did not happen", seconds=8):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            answer = true()
            if answer:
                return answer
            time.sleep(0.005)
        self.fail(why)

    def start(self, code, name="example", label="Example job", args=(), **kwargs):
        """jobs.start() with a script of its own. An absolute path stays one when
        it is joined to the folder of the app."""
        path = os.path.join(self.folder, f"{name}-{len(self.names)}.py")
        with open(path, "w", encoding="utf-8") as f:
            f.write(SAY + code)
        self.names.append(name)
        return jobs.start(name, label, [path, *args], **kwargs)

    def begin(self, *args, **kwargs):
        ok, message = self.start(*args, **kwargs)
        self.assertTrue(ok, message)

    def ended(self, name="example"):
        """The status once it no longer runs."""
        state = self.wait(lambda: jobs.status(name)["state"] != "running" and jobs.status(name), "it never ended")
        json.dumps(state)  # the page gets it as it is
        return state

    def reads(self, name="example"):
        """The status once ENDLESS has said its first line, and its process."""
        state = self.wait(lambda: jobs.status(name).get("phase") == "Reading" and jobs.status(name))
        return state, self.wait(jobs.live_children)[-1].pid

    def assertFailed(self, state):
        self.assertEqual(state["state"], "error")
        self.assertIsNone(state["result"])
        self.assertTrue(state["error"].strip())


class HowItEnds(JobCase):
    def test_a_result(self):
        self.begin("say(phase='Reading')\nsay(result={'titles': sys.argv[1:]})", args=("a b", "--c"))
        state = self.ended()
        self.assertEqual((state["state"], state["result"], state["error"]), ("done", {"titles": ["a b", "--c"]}, None))
        self.assertEqual(jobs.running(), [])
        self.assertEqual(jobs.live_children(), [])

    def test_a_dry_run_from_the_command_line(self):
        """It reaches every job except one that writes only our own database."""
        with patch.object(sys, "argv", ["scheduler.py", "--dry-run"]):
            self.assertEqual(jobs._command(["x.py", "a"])[-2:], ["a", "--dry-run"])
            self.assertEqual(jobs._command(["x.py", "a"], own=True)[-1], "a")
        self.assertEqual(jobs._command(["x.py", "a"])[-1], "a")

    def test_a_result_can_be_zero_or_empty(self):
        for value in (0, [], {}, False):
            with self.subTest(value=value):
                self.begin(f"say(result={value!r})")
                self.assertEqual((self.ended()["state"], jobs.status("example")["result"]), ("done", value))

    def test_what_the_script_says_is_wrong(self):
        self.begin("say(error='The key was refused.')\nsys.exit(1)")
        state = self.ended()
        self.assertFailed(state)
        self.assertEqual(state["error"], "The key was refused.")

    def test_a_crash_is_no_result(self):
        """Also when it had already handed over a result, or said nothing at all."""
        for code in ("sys.exit(3)", "say(result=1)\nsys.exit(3)", "pass", "say(phase='Reading')"):
            with self.subTest(code=code):
                self.begin(code)
                self.assertFailed(self.ended())

    def test_other_output_does_no_harm(self):
        self.begin("print('a warning')\nprint('[1, 2]')\nprint('7')\nprint('{broken')\nprint(chr(233) * 9)\n"
                   "sys.stdout.flush(); sys.stdout.buffer.write(bytes([255, 10])); say(result='fine')")
        self.assertEqual(self.ended()["result"], "fine")

    def test_a_script_that_is_not_there(self):
        self.names.append("example")
        jobs.start("example", "Example job", [os.path.join(self.folder, "gone.py")])
        self.assertFailed(self.ended())


class WhileItRuns(JobCase):
    def test_nothing_was_started(self):
        self.assertEqual(jobs.status("never")["state"], "idle")
        self.assertFalse(jobs.cancel("never"))

    def test_how_far_it_is(self):
        self.begin(ENDLESS)
        state, _ = self.reads()
        self.assertEqual((state["label"], state["phase"], state["done"], state["total"], state["result"], state["error"]),
                         ("Example job", "Reading", 3, 552, None, None))
        self.assertEqual(jobs.running(), ["Example job"])

    def test_the_time_limit(self):
        self.begin(ENDLESS, timeout=0.3)
        _, pid = self.reads()
        self.assertFailed(self.ended())
        self.wait(lambda: not alive(pid), "the process is still there")

    def test_stopped_by_the_user(self):
        self.begin(ENDLESS)
        _, pid = self.reads()
        jobs.cancel("example")
        self.assertFailed(self.ended())
        self.wait(lambda: not alive(pid), "the process is still there")

    def test_what_the_script_started_goes_with_it(self):
        """It holds the script's stdout, so the job would run until it ends by itself."""
        for how in ("cancel", "time limit"):
            for ends in ("time.sleep(60)", ""):  # the script itself may be gone already
                with self.subTest(how=how, script=ends or "has ended"):
                    self.begin("import subprocess\nchild = subprocess.Popen(['sleep', '60'])\n"
                               f"say(phase='Reading', pid=0, done=child.pid)\n{ends}", timeout=60 if how == "cancel" else 0.4)
                    state = self.wait(lambda: jobs.status("example").get("done") and jobs.status("example"))
                    if how == "cancel":
                        jobs.cancel("example")
                    self.assertFailed(self.ended())
                    self.wait(lambda: not alive(state["done"]), "what it started is still there")

    def test_a_script_that_will_not_stop(self):
        self.begin("signal.signal(signal.SIGTERM, signal.SIG_IGN)\n" + ENDLESS)
        _, pid = self.reads()
        jobs.cancel("example")
        self.assertFailed(self.ended())
        self.wait(lambda: not alive(pid), "the process is still there")

    def test_the_next_start_forgets_the_last_end(self):
        self.begin("say(error='No.')")
        self.ended()
        self.begin(ENDLESS)
        state, _ = self.reads()
        self.assertEqual((state["state"], state["error"]), ("running", None))


class OneAtATime(JobCase):
    def test_a_second_start_is_refused_and_does_not_disturb_the_first(self):
        self.begin(ENDLESS)
        self.reads()
        for name, label in (("example", "Example job"), ("other", "Other job")):
            ok, message = self.start("say(result=1)", name=name, label=label)
            self.assertFalse(ok, name)
            self.assertIn("Example job", message)  # says what it waits for
        self.assertEqual(jobs.status("example")["state"], "running")
        self.assertEqual(jobs.status("other")["state"], "idle")

    def test_a_small_job_may_run_next_to_a_heavy_one(self):
        self.begin(ENDLESS)
        self.begin("say(result=1)", name="small", heavy=False)
        self.assertEqual(self.ended("small")["result"], 1)
        self.assertEqual(jobs.status("example")["state"], "running")

    def test_free_again_afterwards(self):
        self.begin("say(result=1)")
        self.ended()
        self.begin("say(result=2)", name="other")
        self.assertEqual(self.ended("other")["result"], 2)


class WhatItIsGiven(JobCase):
    def test_a_big_file(self):
        self.begin("data = sys.stdin.buffer.read()\nsay(result=[len(data), data[-3:].decode()])",
                   stdin=b"x" * 3_000_000 + b"end")
        self.assertEqual(self.ended()["result"], [3_000_003, "end"])

    def test_a_script_that_does_not_read_it(self):
        self.begin("say(error='This is not the right file.')", stdin=b"x" * 3_000_000)
        self.assertEqual(self.ended()["error"], "This is not the right file.")

    def test_without_a_file_there_is_nothing_to_read(self):
        """It must not wait for the terminal of the container."""
        self.begin("say(result=len(sys.stdin.read()))")
        self.assertEqual(self.ended()["result"], 0)


class StoppingTheContainer(JobCase):
    def test_the_restart_button_waits_for_a_job(self):
        with container(self.folder) as page, patch.object(server, "_trigger_restart") as restart:
            self.begin(ENDLESS, label="Example job")
            self.reads()
            code, data = page.ask("/api/restart", {})
            self.assertEqual(code, 409)
            self.assertIn("Example job", json.dumps(data))
            restart.assert_not_called()
            self.assertEqual(page.ask("/api/restart", {"force": True})[0], 202)
            self.wait(lambda: restart.called)

    def test_the_restart_button_without_a_job(self):
        with container(self.folder) as page, patch.object(server, "_trigger_restart") as restart:
            self.assertEqual(page.ask("/api/restart", {})[0], 202)
            self.wait(lambda: restart.called)

    def test_a_stop_of_the_container_ends_the_job(self):
        self.addCleanup(scheduler.shutdown_event.clear)
        self.begin(ENDLESS)
        _, pid = self.reads()
        scheduler._handle_shutdown_signal(15, None)
        self.assertFailed(self.ended())
        self.wait(lambda: not alive(pid), "the process is still there")


if __name__ == "__main__":
    unittest.main()
