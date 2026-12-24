"""Tests for the watch for silent stops (alerts.tick) and for a discovery run
that tells the truth about itself: exit codes, counts, dry run, failed requests.

The services are faked one level below requests.get, so it does not matter how a
probe is sent; time is the `now` that tick() is given.
"""

import json
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from urllib.parse import urlsplit

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import alerts
import db
import media_automation as ma
import trakt_discovery as td
from tests.test_service_helpers import Answer, Call

URLS = {"sonarr": "http://me:pw-invented@sonarr.test:8989", "radarr": "http://radarr.test:7878",
        "jellyfin": "http://jellyfin.test:8096", "sabnzbd": "http://sabnzbd.test:8080",
        "seerr": "http://seerr.test:5055"}
KEYS = {name: f"{name}-key-invented" for name in URLS}
NAMES = {"sonarr": "Sonarr", "radarr": "Radarr", "jellyfin": "Jellyfin", "sabnzbd": "SABnzbd", "seerr": "Seerr"}
GOOD = {"sonarr": {"version": "4"}, "radarr": {"version": "5"}, "jellyfin": {"Version": "12"},
        "sabnzbd": {"queue": {"slots": []}}, "seerr": {"applicationTitle": "x"}}
HOUR = timedelta(hours=1)


class TickCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        path = os.path.join(self.dir, "a.db")
        env = {"DB_PATH": path, "TRAKT_DISCOVERY_ENABLED": "true", "DRY_RUN": "false",
               "ALERT_WEBHOOK_URL": "http://hook.test/x", "SMTP_HOST": "", "ALERT_EMAIL_TO": ""}
        for name in URLS:
            env[f"{name.upper()}_URL"], env[f"{name.upper()}_API_KEY"] = URLS[name], KEYS[name]
            self.patch(patch.object(ma, f"{name.upper()}_URL", URLS[name]))
            self.patch(patch.object(ma, f"{name.upper()}_API_KEY", KEYS[name]))
        for name in ("sonarr", "radarr", "seerr"):
            self.patch(patch.object(ma, f"{name.upper()}_HEADERS", {"X-Api-Key": KEYS[name]}))
        self.patch(patch.object(ma, "JELLYFIN_HEADERS", {"Authorization": f'MediaBrowser Token="{KEYS["jellyfin"]}"'}))
        self.patch(patch.dict(os.environ, env))
        self.down = {}       # service -> what it answers instead of a good answer
        self.probes = []
        self.patch(patch.object(requests.sessions.Session, "request", self._network()))
        self.patch(patch.object(ma.time, "sleep", side_effect=AssertionError("a probe must not wait")))
        self.sent = []       # (subject, message)
        self.patch(patch.object(alerts, "deliver", self._deliver))
        self.conn = db.connect()
        self.addCleanup(self.conn.close)
        self.now = datetime.now(timezone.utc).replace(microsecond=0)

    def patch(self, p):
        out = p.start()
        self.addCleanup(p.stop)
        return out

    def _deliver(self, subject, message, cfg=None, send_email=None):
        self.sent.append((subject, message))
        return {"webhook": (True, 204), "email": None}

    def _network(self):
        """What replaces requests.Session.request (it is called with the session first)."""
        def request(session, method, url, params=None, **kwargs):
            call = Call(method.upper(), url, params, kwargs)
            name = (urlsplit(url).hostname or "").split(".")[0]
            if name not in URLS:
                raise AssertionError(f"unexpected call to {url}")
            self.probes.append((name, call))
            out = self.down.get(name, Answer(200, GOOD[name]))
            if isinstance(out, Exception):
                raise out
            return out
        return request

    def tick(self, playback=None, hours=0.0):
        """One tick, `hours` after the last one."""
        self.now += timedelta(hours=hours)
        return alerts.tick(self.conn, ma, playback=playback, now=self.now)

    def subjects(self):
        return [s for s, _ in self.sent]

    def run_row(self, hours_ago, ok=1, dry=0, finished=True, **detail):
        start = self.now - timedelta(hours=hours_ago)
        with self.conn:
            self.conn.execute("INSERT INTO job_runs (job, started_at, finished_at, ok, dry_run, detail) "
                              "VALUES ('discovery', ?, ?, ?, ?, ?)",
                              (db.iso(start - timedelta(minutes=3)), db.iso(start) if finished else None,
                               ok if finished else None, dry, json.dumps(detail) if detail else None))

    def long_ago(self):
        """This installation has been watching for a long time already."""
        self.tick()
        self.assertEqual(self.sent, [])
        row = db.get_state(self.conn, "alerts.since")
        self.assertIsNotNone(row)
        db.set_state(self.conn, "alerts.since", db.iso(self.now - timedelta(days=30)))


DOWN = requests.exceptions.ConnectionError("http://me:pw-invented@sonarr.test:8989 refused")


class DiscoverySilentTests(TickCase):
    def test_first_start_is_quiet_for_26_hours(self):
        self.tick()
        self.tick(hours=25)
        self.assertEqual(self.sent, [])
        self.tick(hours=2)
        self.assertEqual(len(self.sent), 1)
        self.assertTrue(self.subjects()[0].startswith("No new titles since "), self.subjects())

    def test_after_an_update_nothing_is_sent(self):
        """An old database without any recorded run, every service up."""
        self.tick()
        self.tick(hours=0.25)
        self.assertEqual(self.sent, [])

    def test_a_good_run_a_day_keeps_it_quiet(self):
        self.long_ago()
        self.run_row(25, requested=3)
        self.tick()
        self.assertEqual(self.sent, [])

    def test_alert_when_the_last_good_run_is_older(self):
        self.long_ago()
        self.run_row(51, requested=3)
        self.run_row(27, requested=3)
        self.run_row(3, ok=0, reason="timeout")     # failed
        self.run_row(1, finished=False)             # never finished
        self.tick()
        self.tick(hours=0.25)
        self.assertEqual(len(self.sent), 1)
        subject = self.subjects()[0]
        self.assertTrue(subject.startswith("No new titles since "), subject)

    def test_the_date_is_the_one_of_the_last_good_run(self):
        self.now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
        self.long_ago()
        self.run_row(24 * 4, requested=3)   # 20 December, noon
        self.run_row(3, ok=0, reason="timeout")
        self.tick()
        self.assertIn("20", self.subjects()[0].split("since", 1)[1].replace("2026", ""))

    def test_quiet_when_discovery_is_switched_off(self):
        self.long_ago()
        self.run_row(100, requested=3)
        with patch.dict(os.environ, {"TRAKT_DISCOVERY_ENABLED": "false"}):
            self.tick()
        self.assertEqual(self.sent, [])


class DiscoveryEmptyTests(TickCase):
    SUBJECT = "The nightly search asked for nothing"

    def runs(self, *requested):
        """Good runs, oldest first, one a night."""
        for n, count in enumerate(requested):
            self.run_row(24 * (len(requested) - 1 - n) + 1, requested=count)

    def test_three_empty_nights(self):
        self.long_ago()
        self.runs(5, 0, 0, 0)
        self.tick()
        self.tick(hours=0.25)
        self.assertEqual(self.subjects(), [self.SUBJECT])

    def test_quiet_with_less(self):
        for counts in ((0,), (0, 0), (5, 0, 0), (0, 0, 1), (0, 0, 0, 2), (0, 3, 0)):
            with self.subTest(counts):
                with self.conn:
                    self.conn.execute("DELETE FROM job_runs")
                self.runs(*counts)
                self.tick()
                self.assertEqual(self.sent, [])

    def test_dry_and_failed_runs_do_not_count(self):
        self.long_ago()
        self.runs(0, 0)
        self.run_row(0.5, dry=1, requested=0)
        self.run_row(0.4, ok=0, requested=0)
        self.run_row(0.3, finished=False, requested=0)
        self.tick()
        self.assertEqual(self.sent, [])

    def test_an_unknown_number_is_not_zero(self):
        self.long_ago()
        self.runs(0, 0)
        self.run_row(0.5)
        self.tick()
        self.assertEqual(self.sent, [])


class ServiceTests(TickCase):
    def hours_down(self, name, answer, hours):
        """Quarter-hour ticks while `name` gives `answer`."""
        self.down[name] = answer
        for _ in range(int(hours * 4)):
            self.tick(hours=0.25)

    def test_each_service_after_three_hours(self):
        self.tick()
        for name in URLS:
            with self.subTest(name):
                self.sent.clear()
                with self.conn:  # the limit of six a day is not the point here
                    self.conn.execute("DELETE FROM app_state WHERE key LIKE 'alert%' AND key != 'alerts.since'")
                    self.conn.execute("DELETE FROM job_runs")
                self.run_row(0)
                self.hours_down(name, DOWN, 2.75)
                self.assertEqual(self.sent, [])
                self.hours_down(name, DOWN, 1)
                self.assertEqual(self.subjects(), [f"{NAMES[name]} has not answered for 3 hours"])
                self.assertIn("Test connections", self.sent[0][1])
                state = db.get_state(self.conn, f"service:{name}")
                self.assertEqual(state["problem"], "no connection")
                self.assertIsNotNone(state["down"])
                self.sent.clear()
                del self.down[name]
                self.tick(hours=0.25)
                self.tick(hours=0.25)
                self.assertEqual(self.subjects(), [f"Working again: {NAMES[name]}"])
                self.assertIsNone(db.get_state(self.conn, f"service:{name}")["down"])

    def test_a_short_restart_is_quiet(self):
        self.tick()
        for _ in range(3):
            self.hours_down("jellyfin", DOWN, 2)
            del self.down["jellyfin"]
            self.tick(hours=0.25)
        self.assertEqual(self.sent, [])

    def test_down_at_the_very_first_look_still_gets_three_hours(self):
        self.hours_down("radarr", DOWN, 2.75)
        self.assertEqual(self.sent, [])
        self.hours_down("radarr", DOWN, 1)
        self.assertEqual(len(self.sent), 1)

    def test_time_we_did_not_look_is_not_time_down(self):
        """The server was off overnight. After the start one service needs a minute longer."""
        self.tick()
        self.down["sonarr"] = DOWN
        self.tick(hours=9)
        self.assertEqual(self.sent, [])
        del self.down["sonarr"]
        self.tick(hours=0.25)
        self.assertEqual(self.sent, [])

    def test_a_refused_key_counts_as_down(self):
        refusals = {"sonarr": Answer(401, {"error": "Unauthorized"}), "radarr": Answer(401, {}),
                    "jellyfin": Answer(401), "seerr": Answer(403, {"message": "no"}),
                    "sabnzbd": Answer(200, {"status": False, "error": "API Key Incorrect"})}
        self.tick()
        self.down.update(refusals)
        for _ in range(14):
            self.tick(hours=0.25)
        self.assertEqual(sorted(self.subjects()), sorted(f"{n} has not answered for 3 hours" for n in NAMES.values()))
        for name in URLS:
            self.assertEqual(db.get_state(self.conn, f"service:{name}")["problem"], "it refuses our key", name)

    def test_an_error_page_counts_as_down(self):
        self.tick()
        self.hours_down("seerr", Answer(502), 3.25)
        self.assertEqual(self.subjects(), ["Seerr has not answered for 3 hours"])
        self.assertEqual(db.get_state(self.conn, "service:seerr")["problem"], "error 502")

    def test_one_short_question_each(self):
        self.tick()
        self.assertEqual(sorted(name for name, _ in self.probes), sorted(URLS))
        paths = {name: call.path for name, call in self.probes}
        self.assertEqual(paths, {"sonarr": "/api/v3/system/status", "radarr": "/api/v3/system/status",
                                 "jellyfin": "/System/Info", "sabnzbd": "/api", "seerr": "/api/v1/settings/main"})
        for name, call in self.probes:
            self.assertEqual(call.method, "GET")
            self.assertLessEqual(call.timeout, 5)
            sent = str(call.kwargs.get("headers")) + str(call.query)
            self.assertIn(KEYS[name], sent)
        sab = dict(self.probes)["sabnzbd"].query
        self.assertEqual((sab["mode"], sab["limit"]), ("queue", "1"))

    def test_no_second_try(self):
        for trouble in (DOWN, requests.exceptions.ReadTimeout("slow"), Answer(503), Answer(429)):
            self.probes.clear()
            self.down = {name: trouble for name in URLS}
            self.tick()
            self.assertEqual(sorted(name for name, _ in self.probes), sorted(URLS))

    def test_a_service_that_is_not_configured_is_left_alone(self):
        self.down = {name: DOWN for name in URLS}
        for name in ("RADARR", "SEERR"):
            self.patch(patch.object(ma, f"{name}_URL", ""))
            self.patch(patch.object(ma, f"{name}_API_KEY", ""))
        with patch.dict(os.environ, {"RADARR_URL": "", "RADARR_API_KEY": "", "SEERR_URL": "", "SEERR_API_KEY": ""}):
            for _ in range(14):
                self.tick(hours=0.25)
        self.assertEqual({name for name, _ in self.probes}, {"sonarr", "jellyfin", "sabnzbd"})
        self.assertEqual(len(self.sent), 3)


class PlaybackTests(TickCase):
    SUBJECT = "The playback check hangs"

    def state(self, restarts=0, disabled=False, step=None):
        return {"restarts": [db.iso(self.now - (n + 1) * HOUR) for n in range(restarts)],
                "disabled": disabled, "step": step}

    def test_two_restarts_or_switched_off(self):
        for playback in (self.state(restarts=2, step="favorites"), self.state(restarts=5), self.state(disabled=True)):
            self.sent.clear()
            with self.conn:
                self.conn.execute("DELETE FROM app_state WHERE key LIKE 'alert%' AND key != 'alerts.since'")
            self.tick(playback)
            self.assertEqual(self.subjects(), [self.SUBJECT])

    def test_one_restart_is_quiet(self):
        self.tick(self.state())
        self.tick(self.state(restarts=1))
        self.tick(None)
        self.assertEqual(self.sent, [])


class TextTests(TickCase):
    def test_no_titles_names_or_secrets_in_any_text(self):
        with patch.object(td, "DB_PATH", os.environ["DB_PATH"]):
            td.init_db().close()
        with self.conn:
            self.conn.execute("INSERT INTO trakt_discovered VALUES ('show', 1, 2, 'Zebra Invented Show', 'trending', "
                              "'2026-01-01', 'requested', 8)")
            self.conn.execute("INSERT INTO trakt_request_log (media_type, tmdb_id, title, source, requested_at) "
                              "VALUES ('show', 2, 'Zebra Invented Show', 'trending', '2026-01-01')")
        self.long_ago()
        for n in range(3):
            self.run_row(30 + n, requested=0)
        self.down = {"sonarr": DOWN, "sabnzbd": Answer(200, {"status": False, "error": "API Key Incorrect"}),
                     "jellyfin": Answer(500, {"title": "Zebra Invented Show"})}
        playback = {"restarts": [db.iso(self.now)] * 3, "disabled": False, "step": "favorites"}
        for _ in range(14):
            self.tick(playback, hours=0.25)
        self.assertEqual(len(self.sent), 6, self.subjects())
        for subject, message in self.sent:
            text = f"{subject}\n{message}"
            self.assertNotIn("Zebra", text)
            self.assertNotIn("-invented", text)
            self.assertNotIn("Traceback", text)
            self.assertGreater(len(message), 40, "the message says what does not work and what to do")
            self.assertNotIn("None", text)


class NeverRaisesTests(TickCase):
    def test_a_closed_connection(self):
        conn = db.connect()
        conn.close()
        with self.assertLogs(level="WARNING"):
            alerts.tick(conn, ma, playback=None, now=self.now)

    def test_a_missing_table_does_not_stop_the_other_checks(self):
        with self.conn:
            self.conn.execute("DROP TABLE job_runs")
        with self.assertLogs(level="WARNING"):
            self.tick({"restarts": [], "disabled": True, "step": None})
        self.assertEqual(self.subjects(), ["The playback check hangs"])
        self.assertEqual(len(self.probes), 5)

    def test_strange_input(self):
        for playback in ({}, {"restarts": None}, "text", {"restarts": 3, "disabled": None}):
            alerts.tick(self.conn, ma, playback=playback, now=self.now)
        self.assertEqual(self.sent, [])
        self.assertIsNotNone(db.get_state(self.conn, "service:sonarr")["ok"])

    def test_strange_answers(self):
        self.down = {"sonarr": Answer(200, None), "sabnzbd": Answer(200, []), "jellyfin": ValueError("odd"),
                     "radarr": Answer(302, headers={"Location": "http://elsewhere.test/"}), "seerr": Answer(200, "x")}
        self.tick()
        self.assertEqual(self.sent, [])

    def test_delivery_that_explodes(self):
        with patch.object(alerts, "deliver", side_effect=RuntimeError("no")):
            self.tick({"restarts": [], "disabled": True, "step": None})
        self.assertFalse(self.conn.in_transaction)

    def test_without_now(self):
        alerts.tick(self.conn, ma)
        self.assertEqual(self.sent, [])


# ------------------------------------------------ what discovery says of itself
class DiscoveryCase(unittest.TestCase):
    """The real pipeline of trakt_discovery against a temp database; Trakt, TMDB
    and Seerr answer through three patched functions."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        path = os.path.join(self.dir, "a.db")
        config = {"DB_PATH": path, "DRY_RUN": False, "TRAKT_CLIENT_ID": "id", "SEERR_URL": "http://seerr.test",
                  "SEERR_API_KEY": "key", "TRAKT_DISCOVER_SHOWS": True, "TRAKT_DISCOVER_MOVIES": True,
                  "TRAKT_LISTS": ["trending"], "TRAKT_CROSS_LIST_PRIORITY": False, "TRAKT_MIN_RATING": 7.0,
                  "TRAKT_MIN_VOTES": 10, "TRAKT_YEAR_MIN": None, "TRAKT_YEAR_MAX": None,
                  "TRAKT_EXCLUDE_GENRES": [], "FILTER_CONTENT_RATINGS": [], "FILTER_EXCLUDE_CONTENT_RATINGS": [],
                  "TMDB_API_KEY": "", "TRAKT_MAX_REQUESTS_PER_CYCLE": 10, "TRAKT_MAX_SHOW_REQUESTS": 0,
                  "TRAKT_MAX_MOVIE_REQUESTS": 0, "SEERR_USER_ID": 0, "TRAKT_SEERR_RECHECK_DAYS": 365}
        self.patch(patch.dict(os.environ, {"DB_PATH": path, "DRY_RUN": "false"}))
        for name, value in config.items():
            self.patch(patch.object(td, name, value))
        self.patch(patch.object(td, "seerr_get", return_value={}))
        self.seerr = self.patch(patch.object(td, "seerr_post", return_value={"id": 1}))
        self.watched = self.patch(patch.object(td, "fetch_watched_ids", return_value={"show": {900}, "movie": set()}))
        self.patch(patch.object(td, "fetch_list", side_effect=lambda conn, list_, kind: list(self.lists[kind])))
        self.patch(patch.object(td, "_send_alert_webhook", return_value={"webhook": None, "email": None}))
        self.lists = {"show": [self.item(1), self.item(2)], "movie": [self.item(3)]}
        self.conn = td.init_db()
        self.addCleanup(self.conn.close)

    def patch(self, p):
        out = p.start()
        self.addCleanup(p.stop)
        return out

    @staticmethod
    def item(n, **extra):
        return {"title": f"Example Title {n}", "year": 2026, "rating": 8.0, "votes": 500,
                "ids": {"trakt": n, "tmdb": 1000 + n}, **extra}

    def stored(self):
        return dict(self.conn.execute("SELECT trakt_id, action FROM trakt_discovered"))

    def http_error(self, status):
        return requests.exceptions.HTTPError(f"{status} Error", response=Answer(status, {}))

    def main(self, *argv):
        """Run main() the way the scheduler starts it; returns the exit code."""
        with patch.object(sys, "argv", ["trakt_discovery.py", *argv]):
            umask = os.umask(0o022)
            try:
                td.main()
            except SystemExit as e:
                return 0 if e.code is None else e.code
            finally:
                os.umask(umask)
        return 0


class FailedRequestTests(DiscoveryCase):
    def test_a_failed_request_is_looked_at_again(self):
        """It used to be stored as 'already there', which hid the title for a year."""
        for trouble in (self.http_error(500), self.http_error(403), requests.exceptions.ConnectionError("down"),
                        requests.exceptions.ReadTimeout("slow")):
            self.seerr.side_effect = trouble
            self.assertEqual(td.discover_content(self.conn), 0)
            self.assertEqual(self.stored(), {})
        self.seerr.side_effect = None
        self.assertEqual(td.discover_content(self.conn), 3)
        self.assertEqual(self.stored(), {1: "requested", 2: "requested", 3: "requested"})

    def test_an_empty_answer_is_a_failure_too(self):
        self.seerr.return_value = None
        self.assertEqual(td.discover_content(self.conn), 0)
        self.assertEqual(self.stored(), {})

    def test_already_requested_is_stored_as_existing(self):
        self.seerr.side_effect = self.http_error(409)
        self.assertEqual(td.discover_content(self.conn), 0)
        self.assertEqual(self.stored(), {1: "skipped_exists", 2: "skipped_exists", 3: "skipped_exists"})
        self.seerr.reset_mock()
        td.discover_content(self.conn)
        self.seerr.assert_not_called()  # and that does last

    def test_one_failure_does_not_hide_behind_an_older_409(self):
        """The reason belongs to this title, not to the one before it."""
        self.seerr.side_effect = [self.http_error(409), self.http_error(500), self.http_error(500)]
        td.discover_content(self.conn)
        self.assertEqual(self.stored(), {1: "skipped_exists"})

    def test_the_answer_stays_true_or_false(self):
        self.assertIs(td.request_via_seerr("show", 5, "Example"), True)
        for trouble in (self.http_error(409), self.http_error(500)):
            self.seerr.side_effect = trouble
            self.assertIs(td.request_via_seerr("show", 5, "Example"), False)


class DryRunTests(DiscoveryCase):
    def test_a_dry_run_writes_nothing(self):
        self.lists["show"] += [self.item(900), self.item(5, rating=2.0), self.item(6, votes=1),
                               self.item(7, ids={"trakt": 7, "tmdb": None})]
        run = db.job_start(self.conn, "discovery")
        before = list(self.conn.iterdump())
        with patch.object(td, "DRY_RUN", True):
            self.assertEqual(td.discover_content(self.conn), 3)
            self.assertEqual(self.main("discover"), 0)
        self.assertEqual(list(self.conn.iterdump()), before)
        self.seerr.assert_not_called()
        self.assertIsNone(self.conn.execute("SELECT detail FROM job_runs WHERE id = ?", (run,)).fetchone()[0])

    def test_record_discovered_itself(self):
        row = (self.conn, "show", 1, 2, "Example", "trending", "skipped_exists", 8.0)
        with patch.object(td, "DRY_RUN", True):
            td.record_discovered(*row)
        self.assertEqual(self.stored(), {})
        td.record_discovered(*row)
        self.assertEqual(self.stored(), {1: "skipped_exists"})


class ExitCodeTests(DiscoveryCase):
    def detail(self, run):
        return json.loads(self.conn.execute("SELECT detail FROM job_runs WHERE id = ?", (run,)).fetchone()[0] or "{}")

    def test_a_normal_run_notes_its_number_in_the_open_row(self):
        old = db.job_start(self.conn, "discovery")
        db.job_end(self.conn, old, True, requested=9)
        other = db.job_start(self.conn, "copy")
        run = db.job_start(self.conn, "discovery")
        self.assertEqual(self.main("discover"), 0)
        self.assertEqual(self.detail(run).get("requested"), 3)
        self.assertEqual(self.detail(old), {"requested": 9})
        self.assertEqual(self.detail(other), {})
        self.assertIsNone(self.conn.execute("SELECT finished_at FROM job_runs WHERE id = ?", (run,)).fetchone()[0],
                          "closing the row is the scheduler's job")

    def test_nothing_found_is_a_zero_not_a_gap(self):
        self.lists = {"show": [], "movie": []}
        run = db.job_start(self.conn, "discovery")
        self.assertEqual(self.main("discover"), 0)
        self.assertEqual(self.detail(run).get("requested"), 0)

    def test_started_by_hand_there_is_no_row_and_that_is_fine(self):
        self.assertEqual(self.main("discover"), 0)
        self.assertEqual(self.main(), 0)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM job_runs").fetchone()[0], 0)

    def test_read_only_database(self):
        with patch.object(td, "check_db_writable", return_value=False):
            self.assertEqual(self.main("discover"), 3)
        self.seerr.assert_not_called()

    def test_watched_history_unreadable_for_every_type(self):
        self.watched.return_value = {"show": None, "movie": None}
        self.assertEqual(self.main("discover"), 4)
        self.seerr.assert_not_called()
        self.assertEqual(self.stored(), {})

    def test_one_readable_type_is_enough(self):
        self.watched.return_value = {"show": None, "movie": set()}
        self.assertEqual(self.main("discover"), 0)
        self.assertEqual(self.stored(), {3: "requested"})

    def test_only_the_enabled_types_count(self):
        self.watched.return_value = {"show": None, "movie": set()}
        with patch.object(td, "TRAKT_DISCOVER_MOVIES", False):
            self.assertEqual(self.main("discover"), 4)


class PromptTests(unittest.TestCase):
    def test_the_prompt_names_the_floor_that_is_applied(self):
        with patch.object(td, "AI_MIN_RATING", 6.3), patch.object(td, "TRAKT_MIN_RATING", 7.9):
            prompt = td.build_ai_prompt([], [], [], [], 3, 3)
        self.assertIn("6.3", prompt)
        self.assertNotIn("7.9", prompt)


if __name__ == "__main__":
    unittest.main()
