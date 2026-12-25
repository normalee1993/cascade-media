"""Tests for ops.py, run the way an operator runs it: as a command.

Every test has its own small data folder. The database is open in WAL mode with
its newest rows not yet in the main file, which is how a live one looks.
"""

import json
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db
import trakt_discovery
from webui import features, overlay, schema, server

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OPS = os.path.join(ROOT, "ops.py")
SECRET_KEYS = sorted(k for k, f in schema.FIELDS.items() if f["type"] == "secret")
PASSWORD = "page-pw-invented"
ACCESS, REFRESH = "access-token-invented", "refresh-token-invented"


def find(data, key):
    """The first value stored under `key` anywhere in nested dicts."""
    if isinstance(data, dict):
        if key in data:
            return data[key]
        for value in data.values():
            got = find(value, key)
            if got is not None:
                return got
    return None


class OpsCase(unittest.TestCase):
    def setUp(self):
        self.top = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.top, ignore_errors=True)
        self.data = os.path.join(self.top, "data")
        os.mkdir(self.data)
        self.path = os.path.join(self.data, "media_automation.db")
        self.gui = os.path.join(self.data, "gui_settings.json")
        self.backups = os.path.join(self.data, "backups")
        self.env = {k: v for k, v in os.environ.items()
                    if k not in schema.FIELDS and k not in ("_CASCADE_ENV_BASE", "CONFIG_OVERRIDES_PATH")}
        self.env.update(DB_PATH=self.path, WEBUI_PASSWORD=PASSWORD, WEBUI_PORT="1", WEBHOOK_PORT="1",
                        NO_PROXY="*", TRAKT_MIN_RATING="7.5")
        env = patch.dict(os.environ, {"DB_PATH": self.path})
        env.start()
        self.addCleanup(env.stop)

    # ---- a data folder that looks alive ----
    def live(self):
        """An open database: an older row in the main file, a newer one only in the -wal file."""
        with patch.object(trakt_discovery, "DB_PATH", self.path):
            trakt_discovery.init_db().close()
        conn = db.connect()
        self.addCleanup(conn.close)
        self.token(conn, REFRESH, "2026-12-01T00:00:00+00:00")
        db.set_state(conn, "older", "row")
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.execute("PRAGMA wal_autocheckpoint=0")
        self.discovered(conn, 1)
        return conn

    def token(self, conn, refresh, created):
        with conn:
            conn.execute("INSERT OR REPLACE INTO trakt_tokens VALUES (1, ?, ?, '2026-12-08T00:00:00+00:00', ?)",
                         (ACCESS, refresh, created))

    def discovered(self, conn, n):
        with conn:
            conn.execute("INSERT INTO trakt_discovered VALUES ('show', ?, ?, 'Zebra Invented Show', 'trending', "
                         "'2026-12-01', 'requested', 8)", (n, n))

    def settings(self, **values):
        with open(self.gui, "w", encoding="utf-8") as f:
            json.dump(values, f)

    # ---- running it ----
    def ops(self, *args, piped=False, code=0, cwd=ROOT, timeout=30, **env):
        """Run a command; `code` is the exit code it must have (None = any failure)."""
        cmd = [sys.executable, "-" if piped else OPS, *args]
        with open(OPS, "rb") as source:
            done = subprocess.run(cmd, cwd=cwd, env={**self.env, **env}, timeout=timeout,
                                  stdin=source if piped else subprocess.DEVNULL,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        out = done.stdout.decode("utf-8", "replace")
        if code is None:
            self.assertNotEqual(done.returncode, 0, out)
        else:
            self.assertEqual(done.returncode, code, out)
        self.assertNotIn(PASSWORD, out)
        return out

    def sets(self):
        """The complete backup sets, oldest first."""
        if not os.path.isdir(self.backups):
            return []
        return sorted(n for n in os.listdir(self.backups)
                      if os.path.isfile(os.path.join(self.backups, n, "manifest.json")))

    def backup(self, label="test", **kw):
        before = set(self.sets())
        self.ops("backup", label, **kw)
        new = [n for n in self.sets() if n not in before]
        self.assertEqual(len(new), 1)
        return os.path.join(self.backups, new[0])

    def open(self, *parts):
        conn = sqlite3.connect(os.path.join(*parts))
        self.addCleanup(conn.close)
        return conn

    def rows(self, conn, table="trakt_discovered"):
        return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


class BackupTests(OpsCase):
    def test_rows_that_are_only_in_the_wal_file_are_in_it(self):
        self.live()
        plain = os.path.join(self.top, "plain.db")
        shutil.copy(self.path, plain)
        self.assertEqual(self.rows(self.open(plain)), 0, "the test needs a row that a file copy misses")

        folder = self.backup("before-update")
        self.assertRegex(os.path.basename(folder), r"^\d.*_before-update$")
        copy = self.open(folder, "media_automation.db")
        self.assertEqual(self.rows(copy), 1)
        self.assertEqual(copy.execute("SELECT refresh_token FROM trakt_tokens").fetchone()[0], REFRESH)
        self.assertEqual(copy.execute("PRAGMA journal_mode").fetchone()[0], "delete")
        self.assertEqual(copy.execute("PRAGMA quick_check").fetchone()[0], "ok")
        copy.close()
        self.assertEqual(sorted(os.listdir(folder)), ["manifest.json", "media_automation.db"])

    def test_while_somebody_writes(self):
        conn = self.live()
        stop, written, errors = threading.Event(), [1], []
        writer = db.connect(busy_ms=5000)
        self.addCleanup(writer.close)

        def write():
            try:
                while not stop.is_set():
                    self.discovered(writer, written[0] + 1)
                    written[0] += 1
            except Exception as e:  # noqa: BLE001 - the test reports it
                errors.append(e)

        thread = threading.Thread(target=write)
        thread.start()
        try:
            folder = self.backup("busy")
        finally:
            stop.set()
            thread.join(10)
        self.assertEqual(errors, [])
        copy = self.open(folder, "media_automation.db")
        ids = [r[0] for r in copy.execute("SELECT trakt_id FROM trakt_discovered ORDER BY trakt_id")]
        self.assertEqual(ids, list(range(1, len(ids) + 1)), "a gap means a mixed copy")
        self.assertGreaterEqual(len(ids), 1)
        with open(os.path.join(folder, "manifest.json"), encoding="utf-8") as f:
            self.assertEqual(find(json.load(f), "trakt_discovered"), len(ids), "counted in the copy, not in the original")
        self.assertEqual(self.rows(conn), written[0])

    def test_unfinished_work_is_not_in_it(self):
        self.live()
        writer = db.connect()
        self.addCleanup(writer.close)
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("INSERT INTO app_state VALUES ('half', '1', 'now')")
        folder = self.backup("open")
        self.assertIsNone(db.get_state(self.open(folder, "media_automation.db"), "half"))
        writer.commit()

    def test_nothing_is_written_to_the_original(self):
        conn = self.live()
        before = list(conn.iterdump())
        self.backup()
        self.assertEqual(list(conn.iterdump()), before)
        self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")

    def test_only_the_owner_can_read_it(self):
        self.live()
        self.settings(DRY_RUN="false")
        folder = self.backup()
        self.assertEqual(stat.S_IMODE(os.stat(folder).st_mode), 0o700)
        self.assertEqual(sorted(os.listdir(folder)), ["gui_settings.json", "manifest.json", "media_automation.db"])
        for name in os.listdir(folder):
            self.assertEqual(stat.S_IMODE(os.stat(os.path.join(folder, name)).st_mode), 0o600, name)

    def test_the_manifest(self):
        self.live()
        self.settings(WATCH_THRESHOLD="0.8", RADARR_API_KEY="")
        folder = self.backup(SONARR_API_KEY="x-invented")
        with open(os.path.join(folder, "manifest.json"), encoding="utf-8") as f:
            manifest = json.load(f)
        import version
        self.assertEqual(manifest["version"], version.VERSION)
        self.assertEqual(find(manifest, "trakt_discovered"), 1)
        self.assertEqual(find(manifest, "app_state"), 1)
        self.assertEqual(find(manifest, "WATCH_THRESHOLD"), "0.8")    # from the page
        self.assertEqual(find(manifest, "TRAKT_MIN_RATING"), "7.5")   # from the environment
        self.assertEqual(find(manifest, "SONARR_API_KEY"), "set")
        self.assertEqual(find(manifest, "RADARR_API_KEY"), "not set")
        with open(os.path.join(folder, "gui_settings.json"), encoding="utf-8") as f:
            self.assertEqual(json.load(f), {"WATCH_THRESHOLD": "0.8", "RADARR_API_KEY": ""})

    def test_no_secret_in_the_manifest_or_on_the_screen(self):
        self.live()
        half = len(SECRET_KEYS) // 2
        self.settings(**{k: f"{k}-GUI-INVENTED" for k in SECRET_KEYS[:half]})
        env = {k: f"{k}-ENV-INVENTED" for k in SECRET_KEYS}
        env["SONARR_URL"] = "http://me:URL-INVENTED@sonarr.test:8989"
        out = self.ops("backup", "secrets", **env)
        folder = os.path.join(self.backups, self.sets()[0])
        with open(os.path.join(folder, "manifest.json"), encoding="utf-8") as f:
            manifest = f.read()
        out += self.ops("verify", **env)
        out += self.ops("report", **env)
        for text in (out, manifest):
            for part in ("-INVENTED", ACCESS, REFRESH, PASSWORD, "Zebra"):
                self.assertNotIn(part, text)

    def many(self, folder, count):
        """`count` older copies of one set, one a year."""
        year = re.match(r"\d{4}", os.path.basename(folder)).group(0)
        for n in range(count):
            old = os.path.join(self.backups, os.path.basename(folder).replace(year, str(2000 + n), 1))
            shutil.copytree(folder, old)
            os.utime(old, (946684800 + n * 31536000,) * 2)

    def test_keeps_the_newest_fourteen(self):
        self.live()
        self.many(self.backup("a"), 15)
        os.mkdir(os.path.join(self.backups, "my notes"))
        newest = os.path.basename(self.backup("b"))
        sets = self.sets()
        self.assertEqual(len(sets), 14)
        self.assertEqual(sets[-1], newest)
        self.assertTrue(sets[0].startswith("2003"), sets[0])
        self.assertTrue(os.path.isdir(os.path.join(self.backups, "my notes")), "not ours, not touched")

    def damage(self):
        """Overwrite pages in the middle of the file: it opens, but the check fails."""
        conn = sqlite3.connect(self.path)
        conn.execute("CREATE TABLE big (a INTEGER PRIMARY KEY, b TEXT)")
        conn.executemany("INSERT INTO big (b) VALUES (?)", [("x" * 500,) for _ in range(400)])
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.close()
        size = os.path.getsize(self.path)
        with open(self.path, "r+b") as f:
            f.seek(size // 2)
            f.write(b"\xa5" * 8192)

    def test_a_failed_backup_deletes_nothing(self):
        self.live().close()
        self.many(self.backup("a"), 14)
        before = self.sets()
        self.assertEqual(len(before), 15)
        self.damage()
        self.ops("backup", "broken", code=None)
        self.assertEqual(self.sets(), before, "no old set went, no broken one counts as a set")

    def test_damage_that_only_the_check_finds(self):
        """Every table can still be read and counted, so only quick_check notices."""
        conn = self.live()
        with conn:
            conn.execute("CREATE TABLE strict_one (a TEXT)")
            conn.execute("INSERT INTO strict_one VALUES (NULL)")
        conn.execute("PRAGMA writable_schema=ON")
        with conn:
            conn.execute("UPDATE sqlite_master SET sql = 'CREATE TABLE strict_one (a TEXT NOT NULL)' "
                         "WHERE name = 'strict_one'")
        conn.close()
        self.assertNotEqual(self.open(self.path).execute("PRAGMA quick_check").fetchone()[0], "ok")
        self.ops("backup", "broken", code=None)
        self.assertEqual(self.sets(), [])

    def test_without_a_database(self):
        self.ops("backup", "none", code=None)
        self.assertFalse(os.path.exists(self.path), "a backup must never create an empty database")
        self.assertEqual(self.sets(), [])

    def test_a_label_can_not_leave_the_folder(self):
        self.live()
        done = subprocess.run([sys.executable, OPS, "backup", "../../out side"], cwd=ROOT, env=self.env,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.assertEqual(os.listdir(self.top), ["data"])
        if done.returncode == 0:
            self.assertEqual(len(self.sets()), 1)
        self.assertNotIn(b"Traceback", done.stdout)

    def test_piped_into_a_container_that_does_not_have_it(self):
        """`docker exec -i ... python - backup LABEL < ops.py` with an image that knows none of the new modules."""
        self.live()
        old_app = os.path.join(self.top, "app")
        os.mkdir(old_app)
        shutil.copytree(os.path.join(ROOT, "webui"), os.path.join(old_app, "webui"),
                        ignore=shutil.ignore_patterns("__pycache__"))
        folder = self.backup("piped", piped=True, cwd=old_app, SONARR_API_KEY="x-invented")
        self.assertEqual(self.rows(self.open(folder, "media_automation.db")), 1)
        with open(os.path.join(folder, "manifest.json"), encoding="utf-8") as f:
            self.assertEqual(find(json.load(f), "SONARR_API_KEY"), "set")
        self.ops("verify", piped=True, cwd=old_app, SONARR_API_KEY="x-invented")
        self.ops("report", piped=True, cwd=old_app)


class VerifyTests(OpsCase):
    def listing(self):
        """Everything in the data folder except SQLite's own -shm/-wal helpers."""
        out = {}
        for folder, _, names in os.walk(self.data):
            for name in names:
                if not name.endswith(("-shm", "-wal")):
                    p = os.path.join(folder, name)
                    out[os.path.relpath(p, self.data)] = (os.path.getsize(p), os.stat(p).st_mtime_ns)
        return out

    def test_all_well_and_it_only_reads(self):
        conn = self.live()
        self.backup()
        self.discovered(conn, 2)  # more rows than before are fine
        before, dump = self.listing(), list(conn.iterdump())
        self.ops("verify")
        self.assertEqual(self.listing(), before)
        self.assertEqual(list(conn.iterdump()), dump)

    def test_a_table_that_lost_rows(self):
        conn = self.live()
        self.discovered(conn, 2)
        name = os.path.basename(self.backup())
        with conn:
            conn.execute("DELETE FROM trakt_discovered WHERE trakt_id = 2")
        self.assertIn("trakt_discovered", self.ops("verify", code=1))
        self.assertIn("trakt_discovered", self.ops("verify", name, code=1))

    def test_boost_marks_of_shows_that_were_gone_before_the_backup_may_go(self):
        conn = self.live()
        with conn:
            conn.execute("CREATE TABLE IF NOT EXISTS processed_series "
                         "(sonarr_id INTEGER PRIMARY KEY, title TEXT, processed_at TEXT, status TEXT)")
            conn.execute("CREATE TABLE IF NOT EXISTS episode_boosts (sonarr_id INTEGER, season_number INTEGER, "
                         "episode_number INTEGER, boosted_at TEXT)")
            conn.execute("INSERT INTO processed_series VALUES (1, 'Example Show', ?, 'done')", (db.iso(),))
            conn.executemany("INSERT INTO episode_boosts (sonarr_id, season_number, episode_number, boosted_at) "
                             "VALUES (?, 7, 1, ?)", [(1, db.iso()), (77, db.iso())])
        self.backup()
        with conn:
            conn.execute("DELETE FROM episode_boosts WHERE sonarr_id = 77")
        self.ops("verify")
        with conn:
            conn.execute("DELETE FROM episode_boosts WHERE sonarr_id = 1")
        self.assertIn("episode_boosts", self.ops("verify", code=1))

    def test_a_table_that_is_gone(self):
        conn = self.live()
        self.backup()
        with conn:
            conn.execute("DROP TABLE trakt_request_log")
            conn.execute("DROP TABLE trakt_discovered")
        self.assertIn("trakt_discovered", self.ops("verify", code=1))

    def test_the_named_set_is_used(self):
        conn = self.live()
        self.discovered(conn, 2)
        first = os.path.basename(self.backup("a"))
        with conn:
            conn.execute("DELETE FROM trakt_discovered WHERE trakt_id = 2")
        second = os.path.basename(self.backup("b"))
        self.ops("verify", second)
        self.ops("verify", first, code=1)

    def test_settings_that_differ_are_named_without_secrets(self):
        self.live()
        self.settings(WATCH_THRESHOLD="0.8")
        self.backup(SONARR_API_KEY="one-invented")
        self.settings(WATCH_THRESHOLD="0.9")
        done = subprocess.run([sys.executable, OPS, "verify"], cwd=ROOT, env=self.env,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.assertIn("WATCH_THRESHOLD", done.stdout)
        self.assertIn("SONARR_API_KEY", done.stdout)  # set before, not set now
        self.assertNotIn("invented", done.stdout)
        self.assertNotIn("TRAKT_MIN_RATING", done.stdout)

    def test_a_part_that_changed_its_mode_is_shown_with_both_values(self):
        self.live()
        self.settings(KEEP_MODE="dry-run")
        self.backup()
        self.settings(KEEP_MODE="on")
        self.assertIn("Setting KEEP_MODE differs: 'dry-run' before, 'on' now", self.ops("verify", code=1))

    def test_a_damaged_database(self):
        self.live().close()
        self.backup()
        BackupTests.damage(self)
        self.ops("verify", code=1)

    def test_a_set_that_does_not_exist(self):
        self.live()
        self.ops("verify", "20200101_none", code=None)


class ReportTests(OpsCase):
    def test_numbers_only(self):
        conn = self.live()
        run = db.job_start(conn, "discovery")
        db.job_end(conn, run, False, reason="timeout", requested=4)
        out = self.ops("report", "--hours", "48")
        import version
        self.assertIn(version.VERSION, out)
        self.assertIn("discovery", out)
        self.assertIn("timeout", out)
        self.assertNotIn("Zebra", out)
        self.assertNotIn(REFRESH, out)

    def test_open_alerts_are_named(self):
        conn = self.live()
        db.set_state(conn, "alert:service-radarr", {"first": db.iso(), "last": db.iso(), "sent": 1})
        self.assertIn("service-radarr", self.ops("report"))

    def test_a_database_from_before_this_release(self):
        conn = sqlite3.connect(self.path)
        conn.execute("CREATE TABLE unlocked_seasons (a)")
        conn.commit()
        conn.close()
        self.ops("report")
        names = {r[0] for r in self.open(self.path).execute("SELECT name FROM sqlite_master")}
        self.assertEqual(names, {"unlocked_seasons"}, "a report must not add tables")


class PageCase(OpsCase):
    """With the real settings page on a free port."""

    def setUp(self):
        super().setUp()
        env = patch.dict(os.environ, {"CONFIG_OVERRIDES_PATH": self.gui, "WEBUI_PASSWORD": PASSWORD})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop(overlay._BASE_ENV, None)
        overlay._base.clear()
        self.addCleanup(overlay._base.clear)
        features.remember_running()
        self.addCleanup(features._running.clear)
        for p in (patch.object(server.time, "sleep"), patch.object(server, "_trigger_restart")):
            p.start()
            self.addCleanup(p.stop)
        self.env["WEBUI_PORT"] = str(self.serve(server.Handler, server._Server))

    def serve(self, handler, kind=HTTPServer):
        httpd = kind(("127.0.0.1", 0), handler)
        threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        return httpd.server_address[1]

    def health(self, status):
        """The scheduler's health check; answers with `status`."""
        asked = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                asked.append(self.path)
                self.send_response(status)
                self.end_headers()

            def log_message(self, *a):
                pass

        self.env["WEBHOOK_PORT"] = str(self.serve(Handler))
        return asked


class SetTests(PageCase):
    def test_saves_through_the_page(self):
        out = self.ops("set", "WATCH_THRESHOLD=0.9", "SONARR_API_KEY=x-INVENTED",
                       "ALERT_EMAIL_SUBJECT_PREFIX=[a=b]")
        self.assertEqual(overlay.load(), {"WATCH_THRESHOLD": "0.9", "SONARR_API_KEY": "x-INVENTED",
                                          "ALERT_EMAIL_SUBJECT_PREFIX": "[a=b]"})
        self.assertIn("WATCH_THRESHOLD", out)
        self.assertIn("SONARR_API_KEY", out)
        self.assertNotIn("x-INVENTED", out)
        self.assertIn("restart", out.lower())  # the Sonarr key is read at the start

    def test_empty_value_and_reset(self):
        overlay.save({"TRAKT_YEARS": "2020-2026", "WATCH_THRESHOLD": "0.9"})
        self.ops("set", "TRAKT_YEARS=", "--reset", "WATCH_THRESHOLD")
        self.assertEqual(overlay.load(), {"TRAKT_YEARS": ""})

    def test_a_wrong_value_saves_nothing(self):
        out = self.ops("set", "WATCH_THRESHOLD=0.9", "RUN_INTERVAL_MINUTES=soon", code=None)
        self.assertIn("RUN_INTERVAL_MINUTES", out)
        self.assertNotIn("Traceback", out)
        self.assertEqual(overlay.load(), {})

    def test_a_refused_secret_is_not_shown(self):
        out = self.ops("set", "SONARR_API_KEY=bad-INVENTED\nX=1", code=None)
        self.assertNotIn("bad-INVENTED", out)
        self.assertEqual(overlay.load(), {})

    def test_text_without_an_equals_sign(self):
        out = self.ops("set", "secret-INVENTED", code=None)
        self.assertNotIn("Traceback", out)
        self.assertEqual(overlay.load(), {})

    def test_wrong_password_and_no_page(self):
        for env in ({"WEBUI_PASSWORD": "other-INVENTED"}, {"WEBUI_PORT": "1"}, {"WEBUI_PASSWORD": ""}):
            out = self.ops("set", "WATCH_THRESHOLD=0.9", code=None, **env)
            self.assertNotIn("Traceback", out)
            self.assertNotIn("other-INVENTED", out)
        self.assertEqual(overlay.load(), {})


class RehearsalTests(OpsCase):
    def rehearse(self, target=None, **kw):
        target = target or os.path.join(self.top, "trial")
        self.ops("rehearsal", target, **kw)
        return target

    def test_the_copy_can_not_renew_the_trakt_sign_in(self):
        """The refresh token works once. Spent by a trial container, the live one is signed out."""
        conn = self.live()
        target = self.rehearse()
        copy = self.open(target, "media_automation.db")
        self.assertEqual(self.rows(copy), 1)
        self.assertEqual(copy.execute("SELECT refresh_token, expires_at FROM trakt_tokens").fetchall(),
                         [("rehearsal", "2099-01-01T00:00:00+00:00")])
        trakt_discovery._token_cache.clear()
        self.addCleanup(trakt_discovery._token_cache.clear)
        with patch.object(trakt_discovery.requests, "post") as post:
            trakt_discovery.get_valid_token(copy)
        post.assert_not_called()
        for folder, _, names in os.walk(target):
            for name in names:
                with open(os.path.join(folder, name), "rb") as f:
                    self.assertNotIn(REFRESH.encode(), f.read(), f"the real token is still in {name}")
        # and the live one is as it was
        self.assertEqual(conn.execute("SELECT refresh_token, expires_at FROM trakt_tokens").fetchone(),
                         (REFRESH, "2026-12-08T00:00:00+00:00"))

    def test_the_copy_can_not_act_or_send(self):
        """Started with the same .env as the live container."""
        self.live()
        live_gui = {"DRY_RUN": "false", "FAVORITES_DRY_RUN": "false", "GEMINI_API_KEY": "g", "SMTP_HOST": "s",
                    "ALERT_WEBHOOK_URL": "http://hook.test/x", "TRAKT_LISTS": "ai,recommended,watchlist",
                    "WATCH_THRESHOLD": "0.8"}
        self.settings(**live_gui)
        target = self.rehearse()
        with open(os.path.join(target, "gui_settings.json"), encoding="utf-8") as f:
            saved = json.load(f)
        self.assertEqual({k: saved[k] for k in live_gui},
                         {"DRY_RUN": "true", "FAVORITES_DRY_RUN": "true", "GEMINI_API_KEY": "", "SMTP_HOST": "",
                          "ALERT_WEBHOOK_URL": "", "TRAKT_LISTS": "recommended,watchlist", "WATCH_THRESHOLD": "0.8"})
        with open(self.gui, encoding="utf-8") as f:
            self.assertEqual(json.load(f), live_gui, "the live settings are not touched")

    def test_values_that_only_stand_in_the_environment(self):
        self.live()
        env = {"DRY_RUN": "false", "FAVORITES_DRY_RUN": "false", "GEMINI_API_KEY": "g", "SMTP_HOST": "s",
               "ALERT_WEBHOOK_URL": "http://hook.test/x", "TRAKT_LISTS": "ai,trending"}
        target = self.rehearse(**env)
        code = ("import json, trakt_discovery as t, favorites as f; print(json.dumps([t.DRY_RUN, f.is_dry_run(), "
                "t.GEMINI_API_KEY, t.SMTP_HOST, t.ALERT_WEBHOOK_URL, t.TRAKT_LISTS]))")
        out = subprocess.run([sys.executable, "-c", code], cwd=ROOT, stdout=subprocess.PIPE, text=True,
                             env={**self.env, **env, "DB_PATH": os.path.join(target, "media_automation.db")})
        self.assertEqual(json.loads(out.stdout), [True, True, "", "", "", ["trending"]])

    def test_never_onto_the_live_folder(self):
        conn = self.live()
        self.settings(DRY_RUN="false")
        self.ops("rehearsal", self.data, code=None)
        self.assertEqual(conn.execute("SELECT refresh_token FROM trakt_tokens").fetchone()[0], REFRESH)
        with open(self.gui, encoding="utf-8") as f:
            self.assertEqual(json.load(f), {"DRY_RUN": "false"})

    def test_without_a_sign_in(self):
        conn = self.live()
        with conn:
            conn.execute("DELETE FROM trakt_tokens")
        copy = self.open(self.rehearse(), "media_automation.db")
        self.assertEqual(self.rows(copy, "trakt_tokens"), 0)


class RestoreTests(PageCase):
    def replaced(self):
        """The folder with the files that were there before."""
        found = [os.path.join(folder, n) for folder, names, _ in os.walk(self.data) for n in names
                 if n.endswith("_replaced")]
        self.assertEqual(len(found), 1, found)
        return found[0]

    def state(self):
        return {r[0]: r[1] for r in self.open(self.path).execute("SELECT key, value FROM app_state")}

    def prepare(self, created_later):
        """A backup, then newer rows and another sign-in in the live files. Everybody closed."""
        conn = self.live()
        self.settings(WATCH_THRESHOLD="0.8")
        name = os.path.basename(self.backup())
        db.set_state(conn, "newer", "row")
        self.token(conn, "refresh-token-second", created_later)
        self.settings(WATCH_THRESHOLD="0.9")
        return name, conn

    def test_database_keeps_the_newer_sign_in(self):
        name, conn = self.prepare("2026-12-20T00:00:00+00:00")
        # Stopped hard: the newest rows are still in the -wal file next to it.
        wal = self.path + "-wal"
        kept = os.path.join(self.top, "kept")
        os.mkdir(kept)
        for p in (self.path, wal):
            shutil.copy(p, kept)
        conn.close()
        for n in os.listdir(kept):
            shutil.copy(os.path.join(kept, n), self.data)
        self.assertGreater(os.path.getsize(wal), 0)

        self.ops("restore", name, "--db")
        now = self.open(self.path)
        self.assertEqual(now.execute("PRAGMA quick_check").fetchone()[0], "ok")
        self.assertEqual(self.state(), {"older": '"row"'})
        self.assertEqual(self.rows(now), 1)
        self.assertEqual(now.execute("SELECT refresh_token, created_at FROM trakt_tokens").fetchall(),
                         [("refresh-token-second", "2026-12-20T00:00:00+00:00")])
        # The replaced files are complete, the rows of the -wal file included.
        old = self.open(self.replaced(), "media_automation.db")
        self.assertEqual({r[0] for r in old.execute("SELECT key FROM app_state")}, {"older", "newer"})
        with open(self.gui, encoding="utf-8") as f:
            self.assertEqual(json.load(f), {"WATCH_THRESHOLD": "0.9"}, "--db is only the database")

    def test_an_older_sign_in_does_not_replace_the_one_in_the_backup(self):
        name, conn = self.prepare("2026-11-01T00:00:00+00:00")
        conn.close()
        self.ops("restore", name, "--db")
        self.assertEqual(self.open(self.path).execute("SELECT refresh_token FROM trakt_tokens").fetchall(), [(REFRESH,)])

    def test_a_lost_or_damaged_database_can_be_restored(self):
        name, conn = self.prepare("2026-12-20T00:00:00+00:00")
        conn.close()
        for trouble in ("damaged", "lost"):
            with self.subTest(trouble):
                for end in ("-wal", "-shm"):
                    if os.path.exists(self.path + end):
                        os.unlink(self.path + end)
                if trouble == "lost":
                    os.unlink(self.path)
                else:
                    with open(self.path, "wb") as f:
                        f.write(b"not a database" * 500)
                self.ops("restore", name, "--db")
                self.assertEqual(self.state(), {"older": '"row"'})
                for n in os.listdir(self.backups):
                    if n.endswith("_replaced"):
                        shutil.rmtree(os.path.join(self.backups, n))

    def test_refused_while_the_scheduler_runs(self):
        name, conn = self.prepare("2026-12-20T00:00:00+00:00")
        # Nobody has the file open, so only the health check can tell.
        conn.close()
        before = sorted(os.listdir(self.data)), sorted(os.listdir(self.backups))
        # 503 is its answer while the playback loop hangs: also a running scheduler.
        for status in (200, 503):
            with self.subTest(status):
                asked = self.health(status)
                self.ops("restore", name, "--db", code=None)
                self.assertTrue(asked)
                self.assertEqual((sorted(os.listdir(self.data)), sorted(os.listdir(self.backups))), before)
        self.assertIn("newer", self.state())

    def test_refused_while_another_container_has_the_file_open(self):
        """Its health check is out of reach from here."""
        name, conn = self.prepare("2026-12-20T00:00:00+00:00")
        self.ops("restore", name, "--db", code=None)
        self.assertEqual(db.get_state(conn, "newer"), "row")

    def test_settings_only(self):
        name, conn = self.prepare("2026-12-20T00:00:00+00:00")
        self.ops("restore", name, "--settings")
        with open(self.gui, encoding="utf-8") as f:
            self.assertEqual(json.load(f), {"WATCH_THRESHOLD": "0.8"})
        self.assertEqual(stat.S_IMODE(os.stat(self.gui).st_mode) & 0o007, 0)
        self.assertEqual(db.get_state(conn, "newer"), "row")

    def test_nothing_happens_without_a_set_or_a_choice(self):
        name, conn = self.prepare("2026-12-20T00:00:00+00:00")
        conn.close()
        with open(self.path, "rb") as f:
            before = f.read()
        for args in ((name,), ("20200101_none", "--db"), ("20200101_none", "--settings"), ("../..", "--db"),
                     ("--db",)):
            out = self.ops("restore", *args, code=None)
            self.assertNotIn("Traceback", out)
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)
        with open(self.gui, encoding="utf-8") as f:
            self.assertEqual(json.load(f), {"WATCH_THRESHOLD": "0.9"})

    def test_a_broken_backup_does_not_cost_the_live_data(self):
        name, conn = self.prepare("2026-12-20T00:00:00+00:00")
        conn.close()
        with open(os.path.join(self.backups, name, "media_automation.db"), "wb") as f:
            f.write(b"not a database" * 500)
        self.ops("restore", name, "--db", code=None)
        kept = []
        for folder, _, names in os.walk(self.data):
            if "media_automation.db" in names and os.path.basename(folder) != name:
                try:
                    kept.append(self.open(folder, "media_automation.db").execute(
                        "SELECT COUNT(*) FROM app_state").fetchone()[0])
                except sqlite3.DatabaseError:
                    pass
        self.assertIn(2, kept)


class RestartTests(PageCase):
    def test_asks_the_page_and_waits_for_the_health_check(self):
        asked = self.health(200)

        def new_process():
            server._started_at = time.time()  # the page reports how long it has been up

        started = patch.object(server, "_started_at", time.time() - 5000)
        started.start()
        self.addCleanup(started.stop)
        server._trigger_restart.side_effect = new_process
        self.ops("restart")
        server._trigger_restart.assert_called_once()
        self.assertTrue(asked)

    def test_a_refused_restart_is_a_failure(self):
        self.health(200)
        self.ops("restart", code=None, WEBUI_PASSWORD="other")
        server._trigger_restart.assert_not_called()

    def test_a_job_that_is_still_running_is_named(self):
        self.health(200)
        with patch.object(server.jobs, "running", return_value=["Example job"]):
            self.assertIn("Wait for this first: Example job.", self.ops("restart", code=None))
        server._trigger_restart.assert_not_called()


class UsageTests(OpsCase):
    def test_a_wrong_command_does_nothing(self):
        for args in ((), ("destroy",), ("backup",), ("rehearsal",), ("restore",), ("set",)):
            out = self.ops(*args, code=None)
            self.assertNotIn("Traceback", out)
        self.assertEqual(os.listdir(self.data), [])


if __name__ == "__main__":
    unittest.main()
