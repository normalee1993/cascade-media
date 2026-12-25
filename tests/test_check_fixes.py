"""One test per fault the checkers found in v1.13.2 before its release: dry runs
that left a mark, time in which nobody looked, a database that can't be written."""

import os
import shutil
import sqlite3
import sys
import tempfile
import unittest
from datetime import timedelta
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import alerts
import db
import force_queue
import media_automation as ma
import scheduler
import season_starts
from tests.test_ops import RestoreTests as _Restore
from tests.test_service_helpers import Answer
from tests.test_silent_stops import DiscoveryCase, TickCase

SHOW = {"id": 12, "title": "Example Show", "seasons": []}


class DryRunLeavesNoMark(unittest.TestCase):
    def setUp(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        self.path = os.path.join(folder, "a.db")
        for p in (patch.dict(os.environ, {"DB_PATH": self.path}), patch.object(ma, "DB_PATH", self.path),
                  patch.object(ma, "SABNZBD_API_KEY", "key")):
            p.start()
            self.addCleanup(p.stop)
        self.conn = ma.init_db()
        self.addCleanup(self.conn.close)
        with self.conn:
            self.conn.execute("INSERT INTO processed_series (sonarr_id, title, processed_at) VALUES (12, 'Example Show', 'x')")
        ma.mark_season_unlocked(self.conn, 12, 1, "tester")

    def counts(self):
        return [self.conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                for t in ("processed_series", "unlocked_seasons", "priority_boosts")]

    def test_reprocess(self):
        with patch.object(ma, "sonarr_get", return_value=SHOW), patch.object(ma, "process_new_series") as again:
            with patch.object(ma, "DRY_RUN", True):
                ma.run_reprocess(12)
            self.assertEqual(self.counts(), [1, 1, 0])
            again.assert_called_once()
            with patch.object(ma, "DRY_RUN", False):
                ma.run_reprocess(12)
        self.assertEqual(self.counts(), [0, 0, 0])

    def test_cleanup_of_removed_shows(self):
        with self.conn:
            self.conn.execute("INSERT INTO processed_series (sonarr_id, title, processed_at) VALUES (13, 'Other', 'x')")
        with patch.object(ma, "sonarr_get", return_value=[{"id": 13}]):
            with patch.object(ma, "DRY_RUN", True):
                ma.cleanup_stale_db_entries(self.conn)
            self.assertEqual(self.counts(), [2, 1, 0])
            with patch.object(ma, "DRY_RUN", False):
                ma.cleanup_stale_db_entries(self.conn)
        self.assertEqual(self.counts(), [1, 0, 0])

    def test_a_dry_run_of_the_download_order_does_not_stop_the_real_one(self):
        season_starts.claim(self.conn, 12, 2, "Example Show", "tester", "high")

        def sonarr(endpoint, session=None):
            if endpoint.startswith("/episode"):
                return [{"id": 5, "seasonNumber": 2, "episodeNumber": 2}]
            return {"records": [{"id": 1, "seriesId": 12, "episodeId": 5, "downloadId": "nzo"}]}
        queue = {"queue": {"slots": [{"nzo_id": "nzo", "priority": "Normal"}]}}
        with patch.object(ma, "sonarr_get", side_effect=sonarr), \
             patch.object(ma, "sabnzbd_api", return_value=queue), \
             patch.object(ma, "sabnzbd_set_priority", return_value=True) as put:
            before = list(self.conn.iterdump())
            with patch.object(ma, "DRY_RUN", True):
                force_queue.enforce(self.conn, ma)
            put.assert_not_called()
            self.assertEqual(list(self.conn.iterdump()), before)
            with patch.object(ma, "DRY_RUN", False):
                force_queue.enforce(self.conn, ma)
        put.assert_called_once()


class DiscoveryCommands(DiscoveryCase):
    def test_no_history_asks_no_list(self):
        self.watched.return_value = {"show": None, "movie": None}
        with patch("trakt_discovery.fetch_list", side_effect=ConnectionError("Trakt is down")):
            self.assertEqual(self.main("discover"), 4)


class RefusedFlag(DiscoveryCase):
    def test_reset_reauth_auth(self):
        with self.conn:
            self.conn.execute("INSERT INTO trakt_tokens VALUES (1, 'a', 'r', '2099-01-01', '2026-12-01')")
        for command in ("reset", "reauth", "auth"):
            with self.subTest(command):
                self.assertEqual(self.main(command, "--dry-run"), 1)
                self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM trakt_tokens").fetchone()[0], 1)


class NobodyLooked(TickCase):
    DOWN = Answer(503, {})

    def test_trouble_just_before_the_gap_is_no_three_hours(self):
        self.tick()
        self.down = {"sonarr": self.DOWN}
        self.tick(hours=0.25)
        self.tick(hours=9)                       # the server was off for the night
        self.assertEqual(self.sent, [])
        for _ in range(13):
            self.tick(hours=0.25)
        self.assertEqual(self.subjects(), ["Sonarr has not answered for 3 hours"])

    def test_two_days_with_another_version_are_quiet_then_the_clock_runs(self):
        self.tick()
        self.tick(hours=48)
        self.assertEqual(self.sent, [])
        for _ in range(27 * 2):
            self.tick(hours=0.5)
        self.assertEqual(len(self.sent), 1)
        self.assertIn("No new titles since", self.sent[0][0])

    def test_off_every_night_still_reports_the_missing_search(self):
        self.tick()
        for _ in range(3):
            for _ in range(28):
                self.tick(hours=0.5)
            self.tick(hours=10)
        self.assertEqual(len([s for s in self.subjects() if s.startswith("No new titles")]), 1)

    def test_a_clock_that_was_wrong_once_silences_nothing(self):
        self.tick()
        right = self.now
        self.now = right + timedelta(days=400)
        self.tick()
        self.now = right
        for _ in range(28 * 2):
            self.tick(hours=0.5)
        self.assertEqual(len([s for s in self.subjects() if s.startswith("No new titles")]), 1)

    def test_reminders_and_the_daily_limit_survive_a_wrong_clock(self):
        self.down = {name: self.DOWN for name in ("sonarr", "radarr", "jellyfin", "sabnzbd", "seerr")}
        for _ in range(14):
            self.tick(hours=0.25)
        right = self.now
        self.now = right + timedelta(days=400)
        self.tick()
        self.now = right
        self.sent.clear()
        self.tick(hours=0.25)
        self.assertGreaterEqual(len(self.sent), 5)

    def test_an_open_alert_stays_open_over_a_gap(self):
        self.down = {"sonarr": self.DOWN}
        for _ in range(14):
            self.tick(hours=0.25)
        self.assertEqual(len(self.sent), 1)
        self.tick(hours=9)
        self.assertEqual(len(self.sent), 1)
        self.down = {}
        self.tick(hours=0.25)
        self.assertEqual(self.subjects()[-1], "Working again: Sonarr")


@unittest.skipIf(os.geteuid() == 0, "root can write every file")
class UnwritableDatabase(unittest.TestCase):
    """A file that belongs to somebody else, as after a restore by root."""

    def setUp(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        self.path = os.path.join(folder, "old.db")
        conn = sqlite3.connect(self.path)        # a database from before v1.13.2
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE processed_series (sonarr_id INTEGER)")
        conn.commit()
        conn.close()
        p = patch.dict(os.environ, {"DB_PATH": self.path})
        p.start()
        self.addCleanup(p.stop)

    def test_the_alert_goes_out_although_nothing_can_be_remembered(self):
        def readonly(conn):
            raise sqlite3.OperationalError("attempt to write a readonly database")
        alerts._memory.clear()
        self.addCleanup(alerts._memory.clear)
        with patch.object(db, "ensure_schema", side_effect=readonly), \
             patch.object(alerts, "deliver", return_value={"webhook": (True, 204), "email": None}) as sent, \
             patch.object(alerts, "SERVICES", ()), patch.dict(os.environ, {"TRAKT_DISCOVERY_ENABLED": "false"}), \
             patch.dict(scheduler._playback_state, {"disabled": True}):
            scheduler._alert_tick()
            scheduler._alert_tick()
        self.assertEqual([c.args[0] for c in sent.call_args_list], ["The database cannot be used"])

    def test_a_folder_that_cannot_be_written_is_reported_once_and_cleared(self):
        folder = os.path.dirname(self.path)
        alerts._memory.clear()
        self.addCleanup(alerts._memory.clear)
        self.addCleanup(os.chmod, folder, 0o700)
        with patch.object(alerts, "deliver", return_value={"webhook": (True, 204), "email": None}) as sent, \
             patch.object(alerts, "SERVICES", ()), patch.dict(os.environ, {"TRAKT_DISCOVERY_ENABLED": "false"}), \
             patch.dict(scheduler._playback_state, {"disabled": False}):
            scheduler._alert_tick()              # the new tables are there
            for breakage in ("folder", "file", "read-only"):
                with self.subTest(breakage):
                    sent.reset_mock()
                    if breakage == "folder":
                        os.chmod(folder, 0o500)
                    else:
                        os.chmod(self.path, 0o000 if breakage == "file" else 0o400)
                    with scheduler._playback_state_lock:  # the loop dies without a database
                        scheduler._playback_state["restarts"] = [db.iso(), db.iso()]
                    scheduler._alert_tick()
                    scheduler._alert_tick()
                    os.chmod(folder, 0o700)
                    os.chmod(self.path, 0o600)
                    scheduler._alert_tick()
                    self.assertEqual([c.args[0] for c in sent.call_args_list],
                                     ["The database cannot be used", "The database can be used again"])

    def test_a_damaged_page_is_reported_although_the_file_opens(self):
        alerts._memory.clear()
        self.addCleanup(alerts._memory.clear)
        conn = db.connect()
        root, size = (conn.execute("SELECT rootpage FROM sqlite_master WHERE name = 'app_state'").fetchone()[0],
                      conn.execute("PRAGMA page_size").fetchone()[0])
        conn.close()
        with open(self.path, "r+b") as f:
            f.seek((root - 1) * size)
            f.write(b"\xff" * size)
        db.connect().close()                     # still opens
        with patch.object(alerts, "deliver", return_value={"webhook": (True, 204), "email": None}) as sent:
            scheduler._alert_tick()
        self.assertEqual([c.args[0] for c in sent.call_args_list], ["The database cannot be used"])

    def test_a_busy_database_is_no_alert(self):
        with patch.object(db, "connect", side_effect=sqlite3.OperationalError("database is locked")), \
             patch.object(alerts, "deliver") as sent:
            scheduler._alert_tick()
        sent.assert_not_called()

    def test_another_database_error_still_raises(self):
        with patch.object(db, "ensure_schema", side_effect=sqlite3.OperationalError("disk I/O error")):
            with self.assertRaises(sqlite3.OperationalError):
                db.connect()


@unittest.skipIf(os.geteuid() == 0, "root can write every file")
class RestoreKeepsTheSignIn(_Restore):
    def test_a_file_that_cannot_be_written_stops_the_restore(self):
        name, conn = self.prepare("2026-12-20T00:00:00+00:00")
        conn.close()
        os.chmod(self.path, 0o444)
        out = self.ops("restore", name, "--db", code=None)
        os.chmod(self.path, 0o660)
        self.assertIn("user 99", out)
        now = self.open(self.path)
        self.assertEqual(now.execute("SELECT refresh_token FROM trakt_tokens").fetchone()[0], "refresh-token-second")

    def test_a_show_removed_from_sonarr_is_no_loss(self):
        with patch.object(ma, "DB_PATH", self.path):
            ma.init_db().close()
        conn = self.live()
        with conn:
            conn.executemany("INSERT INTO processed_series (sonarr_id, title, processed_at) VALUES (?, 'x', 'x')",
                             [(1,), (2,)])
        self.backup()
        with conn:
            conn.execute("DELETE FROM processed_series WHERE sonarr_id = 2")
        self.ops("verify")
        with conn:
            conn.execute("DELETE FROM processed_series")
        self.ops("verify", code=1)

    def test_lost_seasons_of_a_show_that_is_still_there_are_a_loss(self):
        with patch.object(ma, "DB_PATH", self.path):
            ma.init_db().close()
        conn = self.live()
        with conn:
            conn.executemany("INSERT INTO processed_series (sonarr_id, title, processed_at) VALUES (?, 'x', 'x')",
                             [(1,), (2,)])
        for show, season in ((1, 1), (1, 2), (2, 1)):
            ma.mark_season_unlocked(conn, show, season, "tester")
        with conn:
            conn.execute("INSERT INTO priority_boosts VALUES (2, 1, 'x')")
        self.backup()
        with conn:                               # show 2 leaves with everything it had
            for table in ("processed_series", "unlocked_seasons", "priority_boosts"):
                conn.execute(f"DELETE FROM {table} WHERE sonarr_id = 2")
        self.assertIn("normal", self.ops("verify"))
        with conn:
            conn.execute("DELETE FROM unlocked_seasons WHERE season_number = 2")
        self.assertIn("unlocked_seasons lost 1 rows", self.ops("verify", code=1))

    def test_lost_seasons_of_a_show_that_was_never_set_up_are_a_loss(self):
        with patch.object(ma, "DB_PATH", self.path):
            ma.init_db().close()
        conn = self.live()
        ma.mark_season_unlocked(conn, 9, 1, "tester")
        self.backup()
        with conn:
            conn.execute("DELETE FROM unlocked_seasons")
        self.ops("verify", code=1)


# Only the new tests, not the inherited ones a second time.
for _name in [n for n in dir(_Restore) if n.startswith("test")]:
    setattr(RestoreKeepsTheSignIn, _name, None)
del _Restore, _name


if __name__ == "__main__":
    unittest.main()
