"""Tests for alerts.py: what is sent, what is remembered, and by whom.

The memory lives in the database, so "later" is simulated by moving every
stored time into the past, and "another process" by another connection (one test
starts two real processes).
"""

import json
import os
import re
import shutil
import smtplib
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import MagicMock, patch

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import alerts
import db
import favorites
import trakt_discovery

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NO_CHANNEL = {"ALERT_WEBHOOK_URL": "", "ALERT_EMAIL_TO": "", "ALERT_EMAIL_FROM": "",
              "ALERT_EMAIL_SUBJECT_PREFIX": "[Test]", "SMTP_HOST": "", "SMTP_PORT": "587",
              "SMTP_USER": "", "SMTP_PASS": "", "SMTP_USE_TLS": "true"}
MAIL = {"ALERT_EMAIL_TO": "to@example.com", "ALERT_EMAIL_FROM": "from@example.com",
        "SMTP_HOST": "smtp.example.com", "SMTP_PORT": "587", "SMTP_USE_TLS": "true"}
_TIME = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00")


class AlertCase(unittest.TestCase):
    """A webhook on a fake requests.post, a fake SMTP server, a temp database."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        env = {"DB_PATH": os.path.join(self.dir, "a.db"), **NO_CHANNEL,
               "ALERT_WEBHOOK_URL": "http://hook.test/secret-path"}
        self.patch(patch.dict(os.environ, env))
        self.status = 204
        self.post = self.patch(patch.object(requests, "post", side_effect=self._post))
        self.smtp = self.patch(patch.object(smtplib, "SMTP"))
        self.conn = self.connect()

    def _post(self, url, *a, **kw):
        if isinstance(self.status, Exception):
            raise self.status
        return MagicMock(status_code=self.status)

    def patch(self, p):
        out = p.start()
        self.addCleanup(p.stop)
        return out

    def connect(self):
        conn = db.connect()
        self.addCleanup(conn.close)
        return conn

    def sent(self):
        """Texts of the webhook messages so far."""
        return [c.kwargs["json"]["content"] for c in self.post.call_args_list]

    def mails(self):
        server = self.smtp.return_value.__enter__.return_value
        return [c.args[0] for c in server.send_message.call_args_list]

    def later(self, hours):
        """Let `hours` pass: every remembered time becomes that much older."""
        def older(match):
            return (datetime.fromisoformat(match.group(0)) - timedelta(hours=hours)).isoformat()

        with self.conn:
            for key, value, updated in self.conn.execute("SELECT key, value, updated_at FROM app_state").fetchall():
                self.conn.execute("UPDATE app_state SET value = ?, updated_at = ? WHERE key = ?",
                                  (_TIME.sub(older, value), _TIME.sub(older, updated), key))

    def notify(self, key="disk", subject="Disk full", message="No space left.", conn=None, **kw):
        return alerts.notify(conn or self.conn, key, subject, message, **kw)


class DeliverTests(AlertCase):
    def test_every_channel_and_its_result(self):
        with patch.dict(os.environ, MAIL):
            out = alerts.deliver("Disk full", "No space left.")
        self.assertEqual(out, {"webhook": (True, 204), "email": (True, "sent")})
        self.assertEqual(self.post.call_args.args[0], "http://hook.test/secret-path")
        self.assertEqual(self.post.call_args.kwargs["json"], {"content": "No space left.", "text": "No space left."})
        mail = self.mails()[0]
        self.assertEqual((mail["Subject"], mail["To"], mail["From"]),
                         ("[Test] Disk full", "to@example.com", "from@example.com"))
        self.assertIn("No space left.", mail.get_content())

    def test_not_configured_is_none(self):
        with patch.dict(os.environ, NO_CHANNEL):
            self.assertEqual(alerts.deliver("s", "m"), {"webhook": None, "email": None})
        self.post.assert_not_called()
        self.smtp.assert_not_called()

    def test_failures_are_results_not_exceptions(self):
        self.status = requests.exceptions.ConnectionError("http://hook.test/secret-path refused")
        self.smtp.side_effect = OSError("no route")
        with patch.dict(os.environ, MAIL), self.assertLogs(level="WARNING") as logged:
            out = alerts.deliver("s", "m")
        self.assertEqual(out, {"webhook": (False, None), "email": (False, "error")})
        self.assertNotIn("secret-path", "\n".join(logged.output))  # the address is the key

    def test_settings_are_read_when_it_sends(self):
        """The scheduler runs for weeks; a channel saved in the page must work at once."""
        with patch.dict(os.environ, {"ALERT_WEBHOOK_URL": "http://other.test/x"}):
            alerts.deliver("s", "m")
        self.assertEqual(self.post.call_args.args[0], "http://other.test/x")

    def test_cfg_beats_the_environment(self):
        cfg = {**NO_CHANNEL, "ALERT_WEBHOOK_URL": "http://cfg.test/x"}
        with patch.dict(os.environ, MAIL):
            out = alerts.deliver("s", "m", cfg=cfg)
        self.assertEqual(self.post.call_args.args[0], "http://cfg.test/x")
        self.assertIsNone(out["email"])

    def test_the_message_is_redacted(self):
        text = "GET http://me:pw-invented@sonarr.test/api?apikey=KEY-INVENTED failed"
        with patch.dict(os.environ, MAIL):
            alerts.deliver("s", text)
        for out in (self.sent()[0], self.mails()[0].get_content()):
            self.assertNotIn("pw-invented", out)
            self.assertNotIn("KEY-INVENTED", out)
            self.assertIn("failed", out)


class NotifyTests(AlertCase):
    def test_first_time_sends_and_remembers(self):
        self.assertIs(self.notify(), True)
        self.assertEqual(self.sent(), ["No space left."])
        state = db.get_state(self.connect(), "alert:disk")
        self.assertEqual(state["sent"], 1)
        self.assertRegex(state["first"], _TIME)
        self.assertEqual(state["first"], state["last"])
        self.assertFalse(self.conn.in_transaction)

    def test_quiet_until_72_hours_then_a_reminder(self):
        self.notify()
        first = db.get_state(self.conn, "alert:disk")["first"]
        self.assertIs(self.notify(), False)
        self.later(71)
        self.assertIs(self.notify(), False)
        self.assertEqual(len(self.sent()), 1)
        self.later(1.1)
        self.assertIs(self.notify(message="Still no space."), True)
        self.assertEqual(self.sent(), ["No space left.", "Still no space."])
        state = db.get_state(self.conn, "alert:disk")
        self.assertEqual(state["sent"], 2)
        self.assertLess(state["first"], first)  # moved back with the clock, but not renewed
        self.assertGreater(state["last"], state["first"])
        self.assertIs(self.notify(), False)

    def test_own_interval(self):
        self.notify(repeat_hours=1)
        self.later(0.9)
        self.assertIs(self.notify(repeat_hours=1), False)
        self.later(0.2)
        self.assertIs(self.notify(repeat_hours=1), True)

    def test_keys_do_not_block_each_other(self):
        self.assertTrue(self.notify("a"))
        self.assertTrue(self.notify("b"))
        self.assertEqual(len(self.sent()), 2)

    def test_one_channel_is_enough(self):
        self.status = 500
        with patch.dict(os.environ, MAIL):
            self.assertIs(self.notify(), True)
            self.later(2)
            self.assertIs(self.notify(), False)
        self.assertEqual(len(self.mails()), 1)

    def test_failed_delivery_is_tried_again_after_an_hour(self):
        self.status = requests.exceptions.ConnectionError("down")
        self.assertFalse(self.notify())
        self.assertFalse(self.notify())
        self.later(0.9)
        self.assertFalse(self.notify())
        self.assertEqual(self.post.call_count, 1)
        self.later(0.2)
        self.assertFalse(self.notify())
        self.assertEqual(self.post.call_count, 2)
        self.status = 200
        self.later(1.1)
        self.assertTrue(self.notify())
        self.assertEqual(self.post.call_count, 3)
        self.later(2)
        self.assertFalse(self.notify())  # now it did arrive: 72 hours again
        self.assertEqual(self.post.call_count, 3)

    def test_no_channel_warns_once_and_remembers(self):
        with patch.dict(os.environ, NO_CHANNEL):
            with self.assertLogs(level="WARNING"):
                self.notify()
            self.assertIsNotNone(db.get_state(self.conn, "alert:disk"))
            with self.assertNoLogs(level="WARNING"):
                self.notify()
                self.later(2)
                self.notify()
        self.post.assert_not_called()


class LimitTests(AlertCase):
    def test_at_most_six_in_a_day_over_all_keys(self):
        for n in range(6):
            self.assertTrue(self.notify(f"k{n}", message=f"m{n}"))
        with self.assertLogs(level="WARNING"):
            self.assertFalse(self.notify("k6", message="m6"))
        self.assertFalse(self.notify("k7", message="m7"))
        self.assertEqual(len(self.sent()), 6)

        # Held back is not forgotten and not "sent": it goes out when there is room.
        self.later(23)
        self.assertFalse(self.notify("k6", message="m6"))
        self.later(1.1)
        self.assertTrue(self.notify("k6", message="m6"))
        self.assertEqual(self.sent()[-1], "m6")
        self.assertEqual(db.get_state(self.conn, "alert:k6")["sent"], 1)

    def test_reminders_count_too(self):
        self.notify("old", repeat_hours=1)
        self.later(30)
        for n in range(5):
            self.notify(f"k{n}")
        self.assertTrue(self.notify("old", repeat_hours=1))
        self.assertFalse(self.notify("k5"))
        self.assertEqual(len(self.sent()), 7)

    def test_the_window_moves(self):
        for n in range(3):
            self.notify(f"a{n}")
        self.later(20)
        for n in range(3):
            self.notify(f"b{n}")
        self.assertFalse(self.notify("c0"))
        self.later(5)  # the first three are now 25 hours old, the others 5
        self.assertTrue(self.notify("c0"))
        self.assertTrue(self.notify("c1"))
        self.assertTrue(self.notify("c2"))
        self.assertFalse(self.notify("c3"))

    def test_the_same_trouble_coming_and_going_is_limited_too(self):
        """A service that flaps all day must not send all day: resolve() forgets the key, not the count."""
        for _ in range(10):
            self.notify("flap", message="down")
            alerts.resolve(self.conn, "flap", "Working again", "up")
        self.assertEqual(self.sent().count("down"), 6)

    def test_good_news_does_not_use_up_the_day(self):
        for n in range(3):
            self.notify(f"k{n}")
            alerts.resolve(self.conn, f"k{n}", "Working again", "up")
        for n in range(3, 6):
            self.assertTrue(self.notify(f"k{n}"))
        self.assertEqual(self.sent().count("No space left."), 6)

    def test_good_news_gets_through_when_the_day_is_full(self):
        for n in range(6):
            self.notify(f"k{n}")
        self.assertTrue(alerts.resolve(self.conn, "k0", "Working again", "up"))
        self.assertEqual(self.sent()[-1], "up")


class ResolveTests(AlertCase):
    def test_sends_once_after_an_alert(self):
        self.notify()
        self.assertIs(alerts.resolve(self.conn, "disk", "Space again", "All fine."), True)
        alerts.resolve(self.conn, "disk", "Space again", "All fine.")
        alerts.resolve(self.connect(), "disk", "Space again", "All fine.")
        self.assertEqual(self.sent(), ["No space left.", "All fine."])
        self.assertIsNone(db.get_state(self.conn, "alert:disk"))

    def test_silent_when_nothing_was_wrong(self):
        self.assertIs(alerts.resolve(self.conn, "disk", "Space again", "All fine."), False)
        self.assertEqual(self.sent(), [])

    def test_silent_without_a_subject(self):
        self.notify()
        alerts.resolve(self.conn, "disk")
        self.assertEqual(len(self.sent()), 1)
        self.assertIsNone(db.get_state(self.conn, "alert:disk"))

    def test_silent_when_the_alert_never_arrived(self):
        self.status = 500
        self.notify()
        self.status = 200
        self.post.reset_mock()
        alerts.resolve(self.conn, "disk", "Space again", "All fine.")
        self.assertEqual(self.sent(), [])

    def test_new_trouble_is_told_at_once(self):
        self.notify()
        alerts.resolve(self.conn, "disk", "Space again", "All fine.")
        self.assertTrue(self.notify())
        self.assertEqual(len(self.sent()), 3)

    def test_two_processes_send_one_message(self):
        self.notify()
        conns, start = [self.connect() for _ in range(3)], threading.Barrier(3)

        def run(conn):
            start.wait(5)
            alerts.resolve(conn, "disk", "Space again", "All fine.")

        threads = [threading.Thread(target=run, args=(c,)) for c in conns]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(self.sent().count("All fine."), 1)


class SeveralProcessesTests(AlertCase):
    def test_another_connection_does_not_send_again(self):
        self.assertTrue(self.notify())
        self.assertFalse(self.notify(conn=self.connect()))
        self.assertEqual(len(self.sent()), 1)

    def race(self, keys):
        """All at the same moment, each with its own connection. Returns what notify said."""
        conns, start, out = [self.connect() for _ in keys], threading.Barrier(len(keys)), []

        def run(conn, key):
            start.wait(5)
            out.append(self.notify(key, conn=conn))

        threads = [threading.Thread(target=run, args=pair) for pair in zip(conns, keys)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        return out

    def test_the_same_key_at_the_same_moment_is_one_alert(self):
        for round_ in range(5):
            out = self.race([f"r{round_}"] * 4)
            self.assertEqual(sorted(out), [False, False, False, True])
            self.assertEqual(len(self.sent()), round_ + 1)

    def test_the_daily_limit_holds_in_a_race(self):
        out = self.race([f"k{n}" for n in range(10)])
        self.assertEqual(out.count(True), 6)
        self.assertEqual(len(self.sent()), 6)

    def test_two_real_processes(self):
        """Nothing but the database is shared, and a later start remembers."""
        got = []

        class Hook(BaseHTTPRequestHandler):
            def do_POST(self):
                got.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                self.send_response(204)
                self.end_headers()

            def log_message(self, *a):
                pass

        server = HTTPServer(("127.0.0.1", 0), Hook)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        env = {**os.environ, "ALERT_WEBHOOK_URL": f"http://127.0.0.1:{server.server_address[1]}/x",
               "NO_PROXY": "*"}
        code = ("import alerts, db; c = db.connect(); "
                "print(alerts.notify(c, 'disk', 'Disk full', 'No space left.'))")

        def start():
            return subprocess.Popen([sys.executable, "-c", code], cwd=ROOT, env=env,
                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

        both = [start(), start()]
        out = [p.communicate(timeout=20)[0].strip() for p in both]
        self.assertEqual(sorted(out), ["False", "True"])
        self.assertEqual(start().communicate(timeout=20)[0].strip(), "False")
        self.assertEqual(len(got), 1)


class WrapperTests(AlertCase):
    """The older names in trakt_discovery and favorites use the same code."""

    def test_discovery_passes_its_own_settings(self):
        with patch.object(trakt_discovery, "ALERT_WEBHOOK_URL", "http://module.test/x"), \
             patch.object(trakt_discovery, "SMTP_HOST", ""):
            out = trakt_discovery._send_alert_webhook("m", subject="s")
        self.assertEqual(self.post.call_args.args[0], "http://module.test/x")
        self.assertEqual(out, {"webhook": (True, 204), "email": None})

    def test_favorites_uses_the_settings_of_now(self):
        saved = dict(favorites._state["alerts"])
        self.addCleanup(lambda: favorites._state.update(alerts=saved))
        favorites._state["alerts"] = {}
        with patch.dict(os.environ, {"ALERT_WEBHOOK_URL": "http://now.test/x"}):
            self.assertTrue(favorites._alert("k", "s", "failed: http://me:pw-invented@x.test"))
            self.assertFalse(favorites._alert("k", "s", "again"))  # its own cooldown stays
        self.assertEqual(self.post.call_args.args[0], "http://now.test/x")
        self.assertEqual(len(self.sent()), 1)
        self.assertNotIn("pw-invented", self.sent()[0])


if __name__ == "__main__":
    unittest.main()
