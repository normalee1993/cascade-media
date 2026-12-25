"""Tests for the routes of the settings page: who may call them, what the panels
say about an empty and an invented database, which part is live, what waits for
a restart, and the one button that decides something.

Everything goes over a real connection to the real server (tests/webui_fixtures.py).
"""

import ast
import contextlib
import itertools
import json
import logging
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
from tests import demo_data
from tests.test_docs_sync import tables_in_code
from tests.webui_fixtures import KEY, PASSWORD, Services, container, note_poll, scene
from webui import db as page_db
from webui import panels, schema, server

CSP = "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
PRIVATE = "Example Private Title"


def everything(data):
    """All text and numbers in an answer, without the names of the fields."""
    if isinstance(data, dict):
        return [x for value in data.values() for x in everything(value)]
    if isinstance(data, list):
        return [x for value in data for x in everything(value)]
    return [data]


class PageCase(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)

    def enter(self, context):
        page = context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)
        return page

    def folder(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        return tmp.name

    def get(self, page, path):
        code, data = page.ask(path)
        self.assertEqual(code, 200, f"{path}: {data}")
        return data


# ----------------------------------------------------------------- the demo itself
class DemoData(PageCase):
    def test_every_table_has_an_example(self):
        """A release with a new table adds a row to tests/demo_data.py."""
        path = demo_data.build(self.folder(), live=True)
        with contextlib.closing(sqlite3.connect(path)) as conn:
            tables = tables_in_code()
            self.assertGreater(len(tables), 10)
            self.assertEqual([t for t in sorted(tables) if not conn.execute(f"SELECT 1 FROM {t} LIMIT 1").fetchone()], [])

    def test_as_a_command(self):
        folder = self.folder()
        env = {**os.environ, "DB_PATH": "/nonexistent/x.db"}
        for code in (0, 1):  # the second time it must not write into a database that is there
            made = subprocess.run([sys.executable, os.path.join(ROOT, "tests", "demo_data.py"), folder],
                                  capture_output=True, text=True, env=env, cwd="/")
            self.assertEqual(made.returncode, code, made.stderr)
        with contextlib.closing(sqlite3.connect(demo_data.path_in(folder))) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM trakt_tokens").fetchone(), (1,))

    def test_the_preview_shows_what_was_asked_for(self):
        """--live has to look live. serve() starts Python again with the settings in place; that is caught here."""
        for words, mode in ((["--live"], "on"), ([], "dry-run")):
            folder = self.folder()
            with patch.dict(os.environ), patch.object(demo_data.os, "execv", side_effect=SystemExit):
                for key in schema.FIELDS:
                    os.environ.pop(key, None)
                with self.assertRaises(SystemExit):
                    demo_data.main(["demo_data.py", folder, "--serve", *words])
                settings = {key: os.environ[key] for key in schema.FIELDS if key in os.environ}
            with container(folder, settings) as page:
                self.assertEqual({part["mode"] for part in page.features().values()} - {"off"}, {mode})
                self.assertEqual(self.get(page, "/api/keep")["mode"], mode)

    def test_the_services_refuse_a_wrong_key(self):
        """If they were kinder than the real ones, a missing key would go unnoticed."""
        import requests
        services = Services()
        self.addCleanup(services.close)
        url = services.settings()["JELLYFIN_URL"]
        self.assertEqual(requests.get(f"{url}/Users", headers={"X-Emby-Token": KEY}).status_code, 401)
        self.assertEqual(requests.get(f"{url}/api/v3/qualityprofile").status_code, 401)
        good = requests.get(f"{url}/Users", headers={"Authorization": f'MediaBrowser Token="{KEY}"'})
        self.assertEqual([user["Name"] for user in good.json()], ["Anna Example", "Ben Example"])


# --------------------------------------------------------------------- security
class WhoMayCall(PageCase):
    """Loops over the tables of routes, so a new route is covered without a new test."""

    def setUp(self):
        super().setUp()
        self.page = self.enter(container(self.folder()))
        self.called = []

        def stand_in(path):
            return lambda req: (self.called.append(path), (200, {}))[1]

        for table in (server.GET_ROUTES, server.POST_ROUTES):
            self.enter(patch.dict(table, {path: stand_in(path) for path in table}))

    def test_the_tables_are_the_ones_in_use(self):
        for path in server.GET_ROUTES:
            self.assertEqual(self.page.ask(path)[0], 200, path)
        for path in server.POST_ROUTES:
            self.assertEqual(self.page.ask(path, {})[0], 200, path)
        self.assertEqual(self.called, [*server.GET_ROUTES, *server.POST_ROUTES])
        self.assertLessEqual({"/api/config", "/api/overview", "/api/trakt", "/api/keep", "/api/queue",
                              "/api/lookup/people", "/api/lookup/profiles"}, set(server.GET_ROUTES))
        self.assertLessEqual({"/api/config", "/api/validate", "/api/restart", "/api/trakt/connect",
                              "/api/trakt/cancel", "/api/keep/confirm", "/api/queue/resume"}, set(server.POST_ROUTES))

    def test_nothing_without_the_password(self):
        reads = [*server.STATIC_FILES, *server.GET_ROUTES, "/api/nothing-here"]
        for path in reads:
            for password in (None, "wrong", ""):
                code, headers, body = self.page.raw(path, password=password)
                self.assertEqual(code, 401, f"{path} with {password!r}")
                self.assertIn("Basic", headers["WWW-Authenticate"])
                self.assertLess(len(body), 100)
            self.assertEqual(self.page.raw(path, password=None, method="HEAD")[0], 401, path)
        for path in [*server.POST_ROUTES, "/api/nothing-here"]:
            for password in (None, "wrong"):
                self.assertEqual(self.page.raw(path, {}, password=password)[0], 401, path)
        self.assertEqual(self.called, [])

    def test_no_change_from_another_website(self):
        """The browser sends the password by itself, also when another site asks it to."""
        for path in [*server.POST_ROUTES, "/api/nothing-here"]:
            for headers in ({server.CSRF_HEADER: None}, {server.CSRF_HEADER: "0"}, {"Origin": "http://evil.example"},
                            {"Origin": "null"}, {"Origin": self.page.base + ".evil.example"}):
                self.assertEqual(self.page.raw(path, {}, headers=headers)[0], 403, f"{path} {headers}")
        self.assertEqual(self.called, [])
        self.assertEqual(self.page.raw("/api/restart", {}, headers={"Origin": self.page.base})[0], 200)

    def test_a_link_changes_nothing(self):
        """GET needs no header against other websites, so it must never do anything."""
        for path in server.POST_ROUTES.keys() - server.GET_ROUTES.keys():
            self.assertIn(self.page.raw(path)[0], (404, 405), path)
        for path in server.GET_ROUTES.keys() - server.POST_ROUTES.keys():
            self.assertIn(self.page.raw(path, {})[0], (404, 405), path)
        self.assertEqual(self.called, [])

    def test_the_headers_that_protect_the_page(self):
        for path in ("/", "/js/core.js", "/api/config", "/api/nothing-here"):
            _, headers, _ = self.page.raw(path)
            self.assertEqual(headers["Content-Security-Policy"], CSP, path)
            self.assertEqual((headers["X-Frame-Options"], headers["X-Content-Type-Options"], headers["Cache-Control"]),
                             ("DENY", "nosniff", "no-store"), path)


class WhatARouteGets(PageCase):
    def setUp(self):
        super().setUp()
        self.page = self.enter(container(self.folder()))

    def route(self, fn, table="GET_ROUTES", path="/api/test-route"):
        self.enter(patch.dict(getattr(server, table), {path: fn}))
        return path

    def test_values_in_the_address(self):
        path = self.route(lambda req: (200, [req.arg("name"), req.arg("gone", "x"), req.number("n", 5, 1, 10)]))
        for query, wanted in (("?name=a%20b&n=7.5", ["a b", "x", 7.5]), ("", ["", "x", 5]), ("?n=99", ["", "x", 10]),
                              ("?n=-3", ["", "x", 1]), ("?n=inf", ["", "x", 10])):
            self.assertEqual(self.page.ask(path + query), (200, wanted), query)
        for query in ("?n=many", "?n=nan"):
            code, data = self.page.ask(path + query)
            self.assertEqual(code, 400, query)
            self.assertTrue(data["error"].strip())

    def test_a_body(self):
        path = self.route(lambda req: (200, req.json()), "POST_ROUTES")
        self.assertEqual(self.page.ask(path, {"a": ["\u00e9"]}), (200, {"a": ["\u00e9"]}))
        for body in (b"{broken", b"[1]", b"\xff\xfe", b'"text"'):
            code, data = self.page.ask(path, body)
            self.assertEqual(code, 400, body)
            self.assertTrue(data["error"].strip())

    def test_too_much_gets_an_answer(self):
        """Without one the browser reports a lost connection. Also far above the limit."""
        for size in (server.MAX_BODY + 1, 3_000_000):
            code, data = self.page.ask("/api/config", b" " * size)
            self.assertEqual(code, 413)
            self.assertTrue(data["error"].strip())
        self.assertEqual(self.page.ask("/api/config", b'{"set": {}}' + b" " * 1000)[0], 200)

    def test_an_answer_for_a_person(self):
        def fn(req):
            raise server.BadRequest("Choose a person first.", 409)
        self.assertEqual(self.page.ask(self.route(fn)), (409, {"error": "Choose a person first."}))

    def test_a_fault_hides_its_details(self):
        """The log is copied into chats and issues: no address, no body, no text of the error."""
        def fn(req):
            raise RuntimeError(f"{PRIVATE}: {req.arg('title')} {req.json() if req.arg('body') else ''}")

        logging.disable(logging.NOTSET)
        for table, query, body in (("GET_ROUTES", "?title=Example+Private+Title", None),
                                   ("POST_ROUTES", "?body=1", {"title": PRIVATE})):
            path = self.route(fn, table)
            with self.assertLogs("webui", "ERROR") as logged:
                code, answer = self.page.ask(path + query, body)
            self.assertEqual((code, list(answer)), (500, ["error"]))
            self.assertTrue(answer["error"].strip())
            for text in ("\n".join(logged.output), json.dumps(answer)):
                self.assertNotIn("Example", text)
                self.assertNotIn("Traceback", text)
            self.assertIn(path, logged.output[0])
            self.assertIn("RuntimeError", logged.output[0])
            self.assertNotIn("RuntimeError", json.dumps(answer))

    def test_the_program_goes_on_after_a_fault(self):
        path = self.route(lambda req: 1 / 0)
        self.assertEqual([self.page.ask(path)[0], self.page.ask("/api/config")[0]], [500, 200])


class WhatIsLoaded(unittest.TestCase):
    def python(self, code):
        return subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True,
                              env={**os.environ, "DB_PATH": "/nonexistent/x.db"})

    def test_the_page_does_not_load_heavy_modules(self):
        """trakt_discovery freezes the settings of the day; an AI library costs memory for weeks."""
        ran = self.python("import webui.server, sys; print(*sys.modules)")
        self.assertEqual(ran.returncode, 0, ran.stderr)
        self.assertFalse({"trakt_discovery", "anthropic", "openai", "google.genai"} & set(ran.stdout.split()))
        for folder, _, names in os.walk(os.path.join(ROOT, "webui")):  # also not inside a function
            for name in names:
                if name.endswith(".py"):
                    with open(os.path.join(folder, name), encoding="utf-8") as f:
                        tree = ast.parse(f.read())
                    used = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
                    used |= {n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
                    self.assertFalse({"trakt_discovery", "anthropic", "scheduler"} & {u.split(".")[0] for u in used}, name)

    def test_a_route_used_twice_stops_the_start(self):
        for change in ("m.GET['/api/config'] = 1", "m.POST['/api/restart'] = 1"):
            ran = self.python(f"from webui.panels import status as m\n{change}\nimport webui.server")
            self.assertNotEqual(ran.returncode, 0, change)

    def test_every_panel_has_both_tables(self):
        for module in panels.MODULES:
            for path in [*module.GET, *module.POST]:
                self.assertTrue(path.startswith("/api/"), path)
        # A call to Trakt, Jellyfin or Radarr is a POST, so that no other website can start it. The names are
        # the exception; what they answer is kept for a minute.
        self.assertEqual({"/api/overview", "/api/trakt", "/api/keep", "/api/shows/examples", "/api/queue", "/api/estimate", "/api/estimate/inputs",
                          "/api/people",
                          "/api/lookup/people", "/api/lookup/profiles"},
                         {path for module in panels.MODULES for path in module.GET})


# --------------------------------------------------------------------- the database
class ReadingTheDatabase(PageCase):
    def test_nothing_there_yet(self):
        folder = self.folder()
        path = os.path.join(folder, "none.db")
        with patch.dict(os.environ, {"DB_PATH": path}):
            self.assertEqual(page_db.rows("SELECT * FROM keep_titles"), [])
            self.assertEqual(os.listdir(folder), [], "looking must not create the database")
            sqlite3.connect(path).close()
            self.assertEqual(page_db.rows("SELECT * FROM keep_titles"), [])

    def test_rows(self):
        folder = os.path.join(self.folder(), "my data #1?")  # special characters in an address of a file
        os.makedirs(folder)
        with patch.dict(os.environ, {"DB_PATH": os.path.join(folder, "x.db")}):
            with contextlib.closing(db.connect()) as conn:
                db.set_state(conn, "a", 1)
                conn.execute("BEGIN IMMEDIATE")  # somebody is writing right now
                self.assertEqual(page_db.rows("SELECT key, value FROM app_state WHERE key = ?", ("a",)),
                                 [{"key": "a", "value": "1"}])
                conn.rollback()
            with self.assertRaises(sqlite3.Error):
                page_db.rows("DELETE FROM app_state")
            self.assertEqual(len(page_db.rows("SELECT * FROM app_state")), 1)
            for wrong in ("SELECT nothing FROM app_state", "SELEC"):  # a fault is not "nothing yet"
                with self.assertRaises(sqlite3.Error):
                    page_db.rows(wrong)


class EmptyDatabase(PageCase):
    def check(self, page):
        for path in server.GET_ROUTES:
            if not path.startswith("/api/lookup/"):
                self.get(page, path)
        overview = self.get(page, "/api/overview")
        self.assertFalse(overview["last_poll"])
        self.assertFalse(overview["last_discovery"])
        self.assertEqual(overview["problems"], [])
        counts = self.get(page, "/api/keep")["counts"]
        self.assertEqual(set(counts.values()), {0})
        for path in ("/api/keep/confirm", "/api/queue/resume"):
            code, data = page.ask(path, {})
            self.assertLess(code, 500, data)
        queue = self.get(page, "/api/queue")
        self.assertEqual((queue["stopped"], queue["removed"], queue["waiting"], queue["would_remove"], queue["saved"]),
                         (None, [], [], [], {"count": 0, "bytes": 0}))

    def test_no_file(self):
        self.check(self.enter(container(self.folder())))

    def test_no_tables(self):
        folder = self.folder()
        with contextlib.closing(sqlite3.connect(demo_data.path_in(folder))) as conn:
            conn.execute("CREATE TABLE unlocked_seasons (a)")
        self.check(self.enter(container(folder, {"KEEP_MODE": "on", "FAVORITES_DRY_RUN": "false",
                                                 "QUEUE_GUARD": "on"})))

    def test_new_tables(self):
        folder = self.folder()
        with patch.dict(os.environ, {"DB_PATH": demo_data.path_in(folder)}):
            db.connect().close()
        self.check(self.enter(container(folder, {"KEEP_MODE": "dry-run", "QUEUE_GUARD": "dry-run"})))


# --------------------------------------------------------------------- panels
class AtAGlance(PageCase):
    def start(self, live=True, **settings):
        self.data = self.folder()
        demo_data.build(self.data, live=live)
        return self.enter(container(self.data, settings))

    def sql(self, *statement):
        with contextlib.closing(sqlite3.connect(demo_data.path_in(self.data))) as conn, conn:
            conn.execute(*statement)

    def alert(self, key, sent=1):
        now = db.iso()
        self.sql("INSERT OR REPLACE INTO app_state VALUES (?, ?, ?)",
                 (f"alert:{key}", json.dumps({"first": now, "last": now, "sent": sent}), now))

    def problems(self, page):
        found = self.get(page, "/api/overview")["problems"]
        pages = {section["id"] for section in page.config()["sections"]}
        for problem in found:
            self.assertIn(problem["page"], pages)
            self.assertTrue(problem["text"].strip())
        return found

    def test_the_last_runs(self):
        page = self.start()
        self.assertFalse(self.get(page, "/api/overview")["last_poll"], "a restart forgets the last poll")
        note_poll()
        data = self.get(page, "/api/overview")
        self.assertEqual((data["last_poll"]["ok"], data["last_poll"]["seconds"]), (True, 2))
        self.assertEqual((data["last_discovery"]["ok"], data["last_discovery"]["seconds"]), (True, 195))
        for run, age in ((data["last_poll"], timedelta(0)), (data["last_discovery"], timedelta(hours=9))):
            at = datetime.fromisoformat(run["at"])
            self.assertEqual(at.utcoffset(), timedelta(0))  # the browser turns it into local time
            self.assertLess(abs(datetime.now(timezone.utc) - at - age), timedelta(minutes=10))

    def test_a_failed_search_is_not_called_good(self):
        page = self.start()
        now = db.iso()
        self.sql("INSERT INTO job_runs (job, started_at, finished_at, ok, detail) VALUES ('discovery', ?, ?, 0, ?)",
                 (now, now, '{"reason": "timeout"}'))
        last = self.get(page, "/api/overview")["last_discovery"]
        self.assertIs(bool(last["ok"]), False)
        self.assertTrue(last["text"].strip(), "why it failed")

    def test_a_search_that_is_running_or_was_cut_off(self):
        page = self.start()
        for detail in (None, "{broken", "[]"):
            self.sql("INSERT INTO job_runs (job, started_at, detail) VALUES ('discovery', ?, ?)", (db.iso(), detail))
            self.get(page, "/api/overview")

    def test_a_problem_that_is_open(self):
        page = self.start()
        found = self.problems(page)
        self.assertEqual(len(found), 1, found)
        self.assertIn("Radarr", found[0]["text"])
        self.assertEqual(found[0]["page"], "connections")
        self.sql("DELETE FROM app_state WHERE key LIKE 'alert:%'")
        self.assertEqual(self.problems(page), [])

    def test_a_problem_nobody_could_be_told_about(self):
        """No email set up, or it failed: then the page is the only place."""
        page = self.start()
        self.alert("service-sonarr", sent=0)
        self.assertIn("Sonarr", " ".join(p["text"] for p in self.problems(page)))

    def test_every_problem_has_words(self):
        page = self.start(KEEP_MODE="on", FAVORITES_ENABLED="true", FAVORITES_DRY_RUN="false", QUEUE_GUARD="on")
        self.sql("DELETE FROM app_state WHERE key LIKE 'alert:%'")
        for key, where in (("service-sabnzbd", "connections"), ("discovery-silent", None), ("discovery-empty", None),
                           ("playback-loop", None), ("database", None), ("keep-held-leaving", "favorites"),
                           ("keep-held-hearts", "favorites"), ("keep-held-profiles", "favorites"),
                           ("keep-failed", "favorites"), ("keep-still-leaving:movie:1001", "favorites"),
                           ("keep-setting", "favorites"), ("seasons-switched-on", "cascade"),
                           ("queue-guard-stopped", "downloads"), ("queue-guard-loop", "downloads"),
                           ("sabnzbd-disk-full", "connections"), ("trakt-auth", "trakt"), ("trakt-auth-ended", "trakt"),
                           ("something-of-a-later-release", None)):
            with self.subTest(key):
                self.alert(key)
                found = self.problems(page)
                self.assertEqual(len(found), 1)
                if "-" in key:  # an internal name
                    self.assertNotIn(key, found[0]["text"])
                if where:
                    self.assertEqual(found[0]["page"], where)
                self.sql("DELETE FROM app_state WHERE key = ?", (f"alert:{key}",))
        self.alert("season-repair")  # a message that nothing ever ends, not a state
        self.assertEqual(self.problems(page), [])

    def test_a_part_that_is_off_has_no_problems(self):
        page = self.start(KEEP_MODE="off")
        self.sql("DELETE FROM app_state WHERE key LIKE 'alert:%'")
        self.alert("keep-failed")
        self.alert("queue-guard-stopped")
        self.assertEqual(self.problems(page), [])
        self.alert("keep-setting")  # this one is why it is off
        self.assertEqual(len(self.problems(page)), 1)


class WhatStays(PageCase):
    def start(self, name, **settings):
        self.page = self.enter(scene(name, **settings))
        return self.get(self.page, "/api/keep")

    def rows(self, sql):
        with contextlib.closing(sqlite3.connect(demo_data.path_in(self.page.folder))) as conn:
            return conn.execute(sql).fetchall()

    def test_live(self):
        data = self.start("live")
        said = everything(data)
        self.assertEqual(data["mode"], "on")
        self.assertEqual(data["counts"], demo_data.COUNTS)
        self.assertIn(demo_data.KEPT, said)
        self.assertNotIn(demo_data.OLDEST, said, "only the last 20 decisions")
        self.assertEqual(len(data["recent"]), 20)
        self.assertEqual(data["recent"][0]["title"], demo_data.KEPT, "the newest one first, and only what is done")
        self.assertFalse(data["preview"])
        for title in (*demo_data.HELD, demo_data.HEART_GONE, demo_data.PROFILE_HELD):
            self.assertIn(title, said, "held back by a brake")

    def test_dry_run(self):
        data = self.start("demo")
        said = everything(data)
        self.assertEqual(data["mode"], "dry-run")
        for title in (demo_data.WOULD_KEEP, demo_data.WOULD_LEAVE, demo_data.WOULD_BE_HELD, demo_data.WOULD_MOVE):
            self.assertIn(title, said)
        self.assertFalse(data["recent"], "decisions of an earlier time would look like news")

    def test_a_left_over_list_is_not_shown(self):
        """The next pass removes it, 45 seconds after the stars went live."""
        for mode in ("on", "off"):
            data = self.start("demo", KEEP_MODE=mode, DRY_RUN="false")
            self.assertEqual(data["mode"], mode)
            self.assertNotIn(demo_data.WOULD_KEEP, everything(data))

    def test_every_dry_run_counts(self):
        for switch in ("DRY_RUN", "FAVORITES_DRY_RUN"):
            self.assertEqual(self.start("live", **{switch: "true"})["mode"], "dry-run", switch)

    def test_switched_off(self):
        data = self.start("off")
        self.assertEqual(data["mode"], "off")
        self.assertEqual(data["counts"]["leave_early"], 3, "that many titles still carry the tag")

    def test_let_them_go(self):
        seen = self.start("live")["held"]["fingerprint"]
        code, data = self.page.ask("/api/keep/confirm", {"fingerprint": seen})
        self.assertEqual(code, 200, data)
        self.assertEqual(self.rows("SELECT title FROM keep_titles WHERE held IS NOT NULL"), [])
        note = json.loads(self.rows("SELECT value FROM app_state WHERE key = 'keep:confirmed'")[0][0])
        self.assertEqual({tuple(key) for key in note["titles"]},
                         {("movie", ext) for ext in (1400, 1401, 1402, 1090, 1091)})
        self.assertEqual(len(note["films"]), 11)
        self.assertEqual(self.rows("SELECT ext_id FROM keep_signals WHERE state = 'gone' ORDER BY 1"), [(1090,), (1091,)])
        left = everything(self.get(self.page, "/api/keep"))
        self.assertNotIn(demo_data.PROFILE_HELD, left)
        # Pressed twice, or in two windows: nothing breaks.
        self.assertLess(self.page.ask("/api/keep/confirm", {})[0], 500)
        self.assertEqual(len(self.rows("SELECT 1 FROM app_state WHERE key = 'keep:confirmed'")), 1)

    def test_only_looking_lets_nothing_go(self):
        self.start("live")
        before = self.rows("SELECT * FROM keep_titles"), self.rows("SELECT * FROM keep_signals"), \
            self.rows("SELECT * FROM app_state")
        for path in server.GET_ROUTES:
            self.page.ask(path)
        self.assertEqual(self.page.raw("/api/keep/confirm")[0], 404)
        self.assertEqual(before, (self.rows("SELECT * FROM keep_titles"), self.rows("SELECT * FROM keep_signals"),
                                  self.rows("SELECT * FROM app_state")))


class NewShows(PageCase):
    def test_a_sentence_for_every_choice(self):
        text = self.get(self.enter(scene("empty")), "/api/shows/examples")["text"]
        self.assertEqual(len(text), 9 * 4)
        self.assertIn("4 of 24", text["2-0-1"])
        self.assertIn("7 of 24", text["4-1-1"])
        self.assertIn("all of season 1", text["0-0-1"])


class Names(PageCase):
    def setUp(self):
        super().setUp()
        self.services = Services()
        self.addCleanup(self.services.close)

    def start(self, **settings):
        return self.enter(container(self.folder(), {**self.services.settings(), **settings}))

    def test_people_and_profiles(self):
        page = self.start()
        self.assertEqual(self.get(page, "/api/lookup/people")["items"],
                         [{"value": demo_data.ANNA, "label": "Anna Example"}, {"value": demo_data.BEN, "label": "Ben Example"}])
        self.assertEqual(self.get(page, "/api/lookup/profiles")["items"],
                         [{"value": name, "label": name} for name in sorted((*demo_data.PROFILES, "Example SD"))])

    def test_kept_for_a_minute(self):
        """It is a GET, so another website could call it as often as it likes."""
        page = self.start()
        for _ in range(3):
            self.get(page, "/api/lookup/people")
            self.get(page, "/api/lookup/profiles")
        self.assertEqual(sorted(self.services.asked), ["/Users", "/api/v3/qualityprofile"])

    def test_no_answer_and_then_one(self):
        page = self.start()
        for fault in ({"status": 500}, {"status": 401}, {"garbage": "<html>"}, {"garbage": '{"message": "x"}'},
                      {"garbage": "null"}, {"garbage": '["x"]'}):
            with self.subTest(fault), patch.multiple(self.services, **fault):
                for path, name in (("/api/lookup/people", "Jellyfin"), ("/api/lookup/profiles", "Radarr")):
                    code, data = page.ask(path)
                    self.assertEqual((code, data), (502, {"error": f"{name} didn't answer. Check it under Connections."}))
        self.assertEqual(len(self.get(page, "/api/lookup/people")["items"]), 2)
        self.assertEqual(len(self.get(page, "/api/lookup/profiles")["items"]), 3)

    def test_nobody_there_or_not_set_up(self):
        for settings in ({"JELLYFIN_URL": "http://127.0.0.1:1", "RADARR_URL": "http://127.0.0.1:1"},
                         {"JELLYFIN_URL": "", "RADARR_URL": "", "RADARR_API_KEY": "", "JELLYFIN_API_KEY": ""}):
            page = self.start(**settings)
            for path in ("/api/lookup/people", "/api/lookup/profiles"):
                self.assertEqual(page.ask(path)[0], 502, path)


class Secrets(PageCase):
    def test_no_answer_holds_a_key(self):
        page = self.enter(scene("live", SONARR_API_KEY=KEY, SMTP_PASS=KEY, WEBHOOK_SECRET=KEY, TRAKT_CLIENT_SECRET=KEY))
        page.save(SEERR_API_KEY=KEY)
        for path in server.GET_ROUTES:
            _, _, body = page.raw(path)
            for secret in (KEY, PASSWORD, "demo-access-token", "demo-refresh-token"):
                self.assertNotIn(secret.encode(), body, path)


class WhatLeftTheQueue(PageCase):
    """The panel Downloads; what the job itself does is in tests/test_queue_guard.py."""

    def start(self, name, **settings):
        self.page = self.enter(scene(name, **settings))
        return self.get(self.page, "/api/queue")

    def test_stopped(self):
        data = self.start("live")
        self.assertEqual((data["mode"], data["stopped"]["count"]), ("on", 5))
        self.assertEqual(len(data["removed"]), 20)
        self.assertEqual(data["removed"][0]["title"], demo_data.REPEATED, "the newest one first")
        self.assertEqual(set(data["removed"][0]), {"app", "title", "release", "reason", "detail", "size", "at"})
        self.assertNotIn(demo_data.OLD_REPEAT, everything(data))
        self.assertEqual(data["saved"], {"count": 21, "bytes": 21 * 4_000_000_000}, "all of them, not only the last 20")
        self.assertEqual([entry["title"] for entry in data["waiting"]], [demo_data.REFUSED])
        hour = datetime.fromisoformat(data["waiting"][0]["until"]) - datetime.now(timezone.utc)
        self.assertTrue(timedelta(minutes=30) < hour < timedelta(minutes=40), hour)
        self.assertEqual([entry["title"] for entry in data["would_remove"]], [demo_data.SINCE_STOPPED],
                         "not what an old dry run had found")

    def test_only_ninety_days_are_added_up(self):
        """Older removals can still be there, because their block was not given back."""
        self.start("live")
        old = (datetime.now(timezone.utc) - timedelta(days=100)).isoformat()
        with contextlib.closing(sqlite3.connect(demo_data.path_in(self.page.folder))) as conn, conn:
            conn.execute("UPDATE queue_guard SET removed_at = ? WHERE title = ?", (old, demo_data.OLD_REPEAT))
        self.assertEqual(self.get(self.page, "/api/queue")["saved"]["count"], 20)

    def test_let_it_go_on(self):
        self.start("live")
        code, data = self.page.ask("/api/queue/resume", {})
        self.assertEqual((code, data["ok"], data["queue"]["stopped"]), (200, True, None))
        self.assertEqual(data["queue"]["would_remove"], [])
        code, again = self.page.ask("/api/queue/resume", {})
        self.assertEqual((code, again["ok"]), (200, True))
        self.assertNotEqual(again["message"], data["message"], "nothing was stopped any more")

    def test_the_database_is_busy(self):
        self.start("live")
        with contextlib.closing(sqlite3.connect(demo_data.path_in(self.page.folder))) as conn, \
                patch("webui.panels.queue.store.connect", lambda busy_ms: sqlite3.connect(
                    demo_data.path_in(self.page.folder), timeout=0.05, check_same_thread=False)):
            conn.execute("BEGIN IMMEDIATE")
            code, data = self.page.ask("/api/queue/resume", {})
            self.assertEqual(code, 409, data)
        self.assertIsNotNone(self.get(self.page, "/api/queue")["stopped"])

    def test_dry_run(self):
        data = self.start("demo", DRY_RUN="false")
        self.assertEqual((data["mode"], data["stopped"], data["removed"], data["waiting"]), ("dry-run", None, [], []))
        self.assertEqual({entry["title"]: entry["gone"] for entry in data["would_remove"]},
                         {demo_data.WOULD_REMOVE: True, "Example Film 2": False})
        self.assertEqual(data["would_remove_total"], 2)

    def test_the_general_dry_run_counts_at_once(self):
        self.start("live")
        self.page.save(DRY_RUN="true")
        self.assertEqual(self.get(self.page, "/api/queue")["mode"], "dry-run")

    def test_switched_off(self):
        data = self.start("off")
        self.assertEqual((data["mode"], data["stopped"], data["waiting"], data["would_remove"]), ("off", None, [], []))
        self.assertEqual(len(data["removed"]), 20)


# --------------------------------------------------------------------- live, dry run, off
class Parts(PageCase):
    HEARTS = {"FAVORITES_ENABLED": "true", "FAVORITES_DRY_RUN": "false"}

    def modes(self, **settings):
        with container(self.folder(), settings) as page:
            self.found = page.features()
        return {name: part["mode"] for name, part in self.found.items()}

    def test_a_fresh_install(self):
        self.assertEqual(self.modes(), {"discovery": "off", "hearts": "off", "keep": "off", "profiles": "off",
                                        "queue": "off", "viewlog": "off", "imports": "on"})
        self.assertEqual({part["page"] for part in self.found.values()}, {"discovery", "favorites", "downloads", "people"})
        for part in self.found.values():
            self.assertTrue(part["title"].strip())
            self.assertIs(part["waiting"], False)
            self.assertIs(part["global"], False)

    def test_hearts_live_while_the_stars_only_pretend(self):
        found = self.modes(**self.HEARTS, KEEP_MODE="dry-run", KEEP_MANAGE_PROFILES="true")
        self.assertEqual((found["hearts"], found["keep"], found["profiles"]), ("on", "dry-run", "dry-run"))

    def test_everything_live(self):
        self.assertEqual(set(self.modes(**self.HEARTS, KEEP_MODE="on", KEEP_MANAGE_PROFILES="true",
                                        TRAKT_DISCOVERY_ENABLED="true", QUEUE_GUARD="on",
                                        HISTORY_USERS=demo_data.ANNA).values()), {"on"})

    def test_the_dry_run_of_the_hearts_holds_the_stars_too(self):
        for enabled, hearts in (("true", "dry-run"), ("false", "off")):
            found = self.modes(FAVORITES_ENABLED=enabled, FAVORITES_DRY_RUN="true", KEEP_MODE="on", KEEP_MANAGE_PROFILES="true")
            self.assertEqual((found["hearts"], found["keep"], found["profiles"]), (hearts, "dry-run", "dry-run"))

    def test_hearts_switched_on_for_the_first_time_only_pretend(self):
        self.assertEqual(self.modes(FAVORITES_ENABLED="true")["hearts"], "dry-run")

    def test_film_profiles_never_do_more_than_the_stars(self):
        self.assertEqual(self.modes(**self.HEARTS, KEEP_MODE="off", KEEP_MANAGE_PROFILES="true")["profiles"], "off")
        self.assertEqual(self.modes(**self.HEARTS, KEEP_MODE="on")["profiles"], "off")

    def test_the_general_dry_run(self):
        found = self.modes(DRY_RUN="true", **self.HEARTS, KEEP_MODE="on", TRAKT_DISCOVERY_ENABLED="true",
                           QUEUE_GUARD="on", HISTORY_USERS=demo_data.ANNA)
        self.assertEqual(found, {"discovery": "dry-run", "hearts": "dry-run", "keep": "dry-run", "profiles": "off",
                                 "queue": "dry-run", "viewlog": "on", "imports": "dry-run"})
        for name in ("discovery", "hearts", "queue", "imports"):
            self.assertIs(self.found[name]["global"], True, name)
        self.assertIs(self.found["profiles"]["global"], False)

    def test_a_change_counts_at_once(self):
        with container(self.folder(), self.HEARTS) as page:
            page.save(KEEP_MODE="on")
            self.assertEqual(page.features()["keep"]["mode"], "on")
            page.save(KEEP_MODE="dry-run")
            self.assertEqual(page.features()["keep"]["mode"], "dry-run")


class WaitingForARestart(PageCase):
    def test_undone_by_hand(self):
        with container(self.folder(), {"RUN_INTERVAL_MINUTES": "30"}) as page:
            self.assertEqual(page.save(RUN_INTERVAL_MINUTES="20")["waiting"], ["RUN_INTERVAL_MINUTES"])
            self.assertEqual(page.save(RUN_INTERVAL_MINUTES="25", WATCH_THRESHOLD="0.9")["waiting"],
                             ["RUN_INTERVAL_MINUTES", "WATCH_THRESHOLD"])
            self.assertEqual(page.save(RUN_INTERVAL_MINUTES="30")["waiting"], ["WATCH_THRESHOLD"])
            data = page.ask("/api/config", {"reset": ["WATCH_THRESHOLD"]})[1]
            self.assertEqual(data["config"]["waiting"], [])

    def test_the_default_written_out_is_no_change(self):
        with container(self.folder()) as page:
            self.assertEqual(page.save(RUN_INTERVAL_MINUTES="15", LOG_LEVEL="INFO")["waiting"], [])
            self.assertEqual(page.save(RUN_INTERVAL_MINUTES="")["waiting"], [])

    def test_settings_that_are_read_every_time(self):
        with container(self.folder()) as page:
            self.assertEqual(page.save(TRAKT_MIN_RATING="8", KEEP_MODE="on", KEEP_STAR_THRESHOLD="8")["waiting"], [])

    def test_gone_after_the_restart_and_the_change_is_there(self):
        folder = self.folder()
        with container(folder) as page:
            self.assertEqual(page.save(DRY_RUN="true")["waiting"], ["DRY_RUN"])
        with container(folder) as page:
            config = page.config()
            self.assertEqual(config["waiting"], [])
            self.assertTrue(all(part["mode"] != "on" for part in config["features"]))

    def test_the_part_it_belongs_to(self):
        with container(self.folder(), {"FAVORITES_ENABLED": "true"}) as page:
            page.save(FAVORITES_DRY_RUN="false")
            found = page.features()
            self.assertEqual([found[name]["waiting"] for name in ("hearts", "discovery", "imports")], [True, False, False])
            page.save(FAVORITES_DRY_RUN="true")
            self.assertIs(page.features()["hearts"]["waiting"], False)

    def test_a_value_that_is_refused_changes_nothing(self):
        with container(self.folder()) as page:
            self.assertEqual(page.ask("/api/config", {"set": {"RUN_INTERVAL_MINUTES": "0"}})[0], 400)
            self.assertEqual(page.config()["waiting"], [])


class TwoAtOnce(PageCase):
    def test_one_connection_test_at_a_time(self):
        inside, go = threading.Event(), threading.Event()
        self.addCleanup(go.set)

        def slow():
            inside.set()
            go.wait(5)
            return True, "fine"

        with container(self.folder()) as page, patch.object(server, "run_validate", side_effect=slow):
            answers = []
            first = threading.Thread(target=lambda: answers.append(page.ask("/api/validate", {})))
            first.start()
            self.assertTrue(inside.wait(5))
            code, data = page.ask("/api/validate", {})
            self.assertEqual(code, 409)
            self.assertTrue(data["error"].strip())
            go.set()
            first.join(5)
            self.assertEqual(answers, [(200, {"ok": True, "output": "fine"})])


# ------------------------------------------------------- the storage estimator
class EstimatorPanel(PageCase):
    def test_what_the_sliders_start_with(self):
        found = self.get(self.enter(scene("demo")), "/api/estimate/inputs")
        self.assertEqual((found["state"], found["old"], found["error"]), ("idle", False, None))
        self.assertEqual(found["saved"], {"films": 35, "shows": 35, "first": 0, "last": False, "previews": True})
        self.assertEqual((found["inputs"]["keep"], found["inputs"]["film_profile"]),
                         ({"films": 180, "shows": 180}, demo_data.PROFILES[0]))
        self.assertTrue(self.get(self.enter(scene("live")), "/api/estimate/inputs")["old"])  # read 7 hours ago

    def test_the_container_got_its_number_in_seerr_since(self):
        """What was read without it knows none of the container's own titles."""
        page = self.enter(scene("demo"))
        for number, old in (("", True), ("0", True), ("16", True), ("3", False)):
            page.save(SEERR_USER_ID=number)
            self.assertEqual(self.get(page, "/api/estimate/inputs")["old"], old, number)

    def test_nothing_was_read_yet(self):
        page = self.enter(scene("empty"))
        found = self.get(page, "/api/estimate/inputs")
        self.assertEqual((found["old"], found["inputs"]), (True, None))
        self.assertIn("no sizes yet", self.get(page, "/api/estimate?films=5")["error"])

    def test_no_single_title_leaves_the_server(self):
        text = json.dumps(self.get(self.enter(scene("demo")), "/api/estimate/inputs"))
        for word in ("film_picks", "show_picks", "scheduled"):
            self.assertNotIn(word, text)

    def test_the_calculation(self):
        page = self.enter(scene("demo"))
        few = self.get(page, "/api/estimate?films=2&shows=2&first=2&last=0&previews=1&keep=180&reserve=7")
        many = self.get(page, "/api/estimate?films=20&shows=20&first=2&last=0&previews=1&keep=180&reserve=7")
        self.assertEqual(few["asked"], {"films": 2, "shows": 2, "first": 2, "last": False, "previews": True, "keep": 180,
                                        "reserve": 7.0, "profile": demo_data.PROFILES[0]})
        self.assertLess(few["result"]["picks_tb_month"], many["result"]["picks_tb_month"])
        self.assertEqual(few["saved"], many["saved"])
        self.assertEqual(len(few["result"]["free_tb"]), 37)
        self.assertIn("2 films and 2 shows a week add", few["sentence"])

    def test_what_is_left_out_is_the_setting(self):
        page = self.enter(scene("demo"))
        data = self.get(page, "/api/estimate")
        self.assertEqual({key: data["asked"][key] for key in ("films", "shows", "first", "last", "previews")},
                         self.get(page, "/api/estimate/inputs")["saved"])
        self.assertEqual((data["asked"]["keep"], data["asked"]["reserve"]), (180, 7.2))
        self.assertEqual(data["result"]["free_tb"], data["saved"]["free_tb"])

    def test_numbers_out_of_range_and_nonsense(self):
        page = self.enter(scene("demo"))
        asked = self.get(page, "/api/estimate?films=9999&shows=-4&first=2.4&keep=1e9&reserve=-1&profile=Unknown")["asked"]
        self.assertEqual((asked["films"], asked["shows"], asked["first"], asked["keep"], asked["reserve"], asked["profile"]),
                         (35, 0, 2, 730, 0, demo_data.PROFILES[0]))  # as many as the settings now
        with patch.dict(os.environ, {"TRAKT_MAX_REQUESTS_PER_CYCLE": "2"}):
            self.assertEqual(self.get(page, "/api/estimate?films=9999")["asked"]["films"], 30)
        for query in ("films=many", "keep=nan", "reserve=x"):
            self.assertEqual(page.ask(f"/api/estimate?{query}")[0], 400, query)

    def test_the_weekly_numbers_from_the_nightly_limits(self):
        from webui.panels import estimator as panel
        for total, shows, films, want in ((2, 0, 0, (7, 7)), (4, 1, 0, (28, 7)), (4, 0, 1, (7, 28)), (3, 9, 1, (7, 63)),
                                          (0, 0, 0, (0, 0)), (1, 0, 0, (0, 0)), (5, 0, 0, (14, 14)), (0, 2, 2, (14, 14))):
            env = {"TRAKT_MAX_REQUESTS_PER_CYCLE": str(total), "TRAKT_MAX_SHOW_REQUESTS": str(shows),
                   "TRAKT_MAX_MOVIE_REQUESTS": str(films), "TRAKT_DISCOVERY_ENABLED": "true"}
            with self.subTest(env), patch.dict(os.environ, env):
                now = panel.saved()
                self.assertEqual((now["films"], now["shows"]), want)
                with patch.dict(os.environ, {"TRAKT_DISCOVER_MOVIES": "false"}):
                    self.assertEqual(panel.saved()["films"], 0)
                with patch.dict(os.environ, {"TRAKT_DISCOVERY_ENABLED": "false"}):
                    self.assertEqual((panel.saved()["films"], panel.saved()["shows"]), (0, 0))

    def test_the_weekly_numbers_are_those_of_the_discovery(self):
        import trakt_discovery as td
        from webui.panels import estimator as panel
        names = "TRAKT_MAX_REQUESTS_PER_CYCLE", "TRAKT_MAX_SHOW_REQUESTS", "TRAKT_MAX_MOVIE_REQUESTS"
        for numbers in itertools.product((0, 1, 2, 5, 10), (0, 1, 4), (0, 1, 12)):
            for films, shows in itertools.product((True, False), repeat=2):
                env = {**dict(zip(names, map(str, numbers))), "TRAKT_DISCOVERY_ENABLED": "true",
                       "TRAKT_DISCOVER_MOVIES": str(films).lower(), "TRAKT_DISCOVER_SHOWS": str(shows).lower()}
                with patch.dict(os.environ, env), patch.multiple(td, **dict(zip(names, numbers))):
                    real = td._per_type_limits([kind for kind, on in (("movie", films), ("show", shows)) if on])
                    now = panel.saved()
                self.assertEqual((now["films"], now["shows"]), (7 * real["movie"], 7 * real["show"]), env)

    def test_reading_again_starts_one_job(self):
        from webui import jobs
        page = self.enter(scene("demo"))
        started = []

        def start(name, label, args, **kwargs):
            started.append((name, args, kwargs["heavy"]))
            return len(started) == 1, "busy"
        with patch.object(jobs, "start", start), patch.object(jobs, "status", lambda name: {"state": "running"}):
            for _ in range(2):  # the second press finds it running
                self.assertEqual(page.ask("/api/estimate/refresh", {})[0], 200)
        self.assertEqual(started, [("estimator", ["estimator.py", "inputs"], False)] * 2)
        with patch.object(jobs, "start", lambda *a, **k: (False, "Could not start: no memory")):
            self.assertEqual(page.ask("/api/estimate/refresh", {}), (500, {"error": "Could not start: no memory"}))

    def test_the_example_of_a_new_show_has_a_size(self):
        text = self.get(self.enter(scene("demo")), "/api/shows/examples")["text"]
        self.assertIn("4 of 24 episodes, about 21 GB.", text["2-0-1"])  # 4 x (5.5 + 4 + 6) / 3
        self.assertIn("4 of 24 episodes.", self.get(self.enter(scene("empty")), "/api/shows/examples")["text"]["2-0-1"])


# ------------------------------------------------------- people and viewing log
class PeoplePanel(PageCase):
    """What the panel does with viewing_log.summary(); the counting itself is tested with that module."""

    NUMBERS = {"playing_now": 1, "people": {demo_data.ANNA: {"plays": 4, "last_play": "2026-12-24T20:00:00+00:00"}},
               "trakt": {"person": demo_data.ANNA, "plays": 9, "bulk": 6, "from": "2024-07-01T20:00:00+00:00",
                         "to": "2026-12-22T20:00:00+00:00", "read_at": None}}

    def test_nobody_is_recorded(self):
        for page in (self.enter(container(self.folder())), self.enter(scene("demo"))):
            self.assertEqual(self.get(page, "/api/people"), {"recording": False, "playing_now": 0, "people": {}, "trakt": None,
                                                             "job": {"state": "idle"}})

    def test_the_numbers_of_the_log(self):
        with patch("viewing_log.summary", lambda conn: self.NUMBERS):
            found = self.get(self.enter(scene("live")), "/api/people")
        self.assertEqual(found, {**self.NUMBERS, "recording": True, "job": {"state": "idle"}})

    def test_the_demo_with_the_real_summary(self):
        found = self.get(self.enter(scene("live")), "/api/people")
        self.assertEqual((found["recording"], found["playing_now"]), (True, 1))
        self.assertEqual(set(found["people"]), {demo_data.ANNA, demo_data.BEN})
        for person in found["people"].values():
            self.assertGreater(person["plays"], 0)
            self.assertIsNotNone(datetime.fromisoformat(person["last_play"]).tzinfo)
        self.assertEqual((found["trakt"]["person"], found["trakt"]["bulk"]), (demo_data.ANNA, 6))
        self.assertGreaterEqual(found["trakt"]["plays"], 8)
        self.assertLess(found["trakt"]["from"], found["trakt"]["to"])
        for text in everything(found):  # who watched what is nobody's business here
            self.assertNotIn(text, (demo_data.WATCHED, demo_data.WOULD_KEEP, "Example Show 2", "Example Show 3"))

    def test_it_can_only_read(self):
        page = self.enter(scene("live"))
        for sql, code in (("DELETE FROM watch_events", 500), ("SELECT * FROM a_table_of_later", 200)):
            with patch("viewing_log.summary", lambda conn: conn.execute(sql).fetchall()):
                self.assertEqual(page.ask("/api/people")[0], code, sql)
        self.assertGreater(page_db.rows("SELECT COUNT(*) AS n FROM watch_events")[0]["n"], 0)

    def test_a_tick_counts_without_a_restart(self):
        page = self.enter(scene("demo"))
        self.assertEqual(page.save(HISTORY_USERS=demo_data.BEN)["waiting"], [])
        self.assertTrue(self.get(page, "/api/people")["recording"])
        page.save(HISTORY_USERS="")
        self.assertFalse(self.get(page, "/api/people")["recording"])

    def test_copying_the_trakt_history_starts_one_job(self):
        from webui import jobs
        page = self.enter(scene("live"))
        started = []

        def start(name, label, args, **kwargs):
            started.append((name, args))
            return len(started) == 1, "busy"
        with patch.object(jobs, "start", start), patch.object(jobs, "status", lambda name: {"state": "running"}):
            for _ in range(2):  # the second press finds it running
                code, data = page.ask("/api/people/trakt", {})
                self.assertEqual((code, data["job"]), (200, {"state": "running"}))
        self.assertEqual(started, [("viewing-trakt", ["viewing_log.py", "import", "trakt"])] * 2)
        with patch.object(jobs, "start", lambda *a, **k: (False, "Something else is still running.")):
            self.assertEqual(page.ask("/api/people/trakt", {}), (409, {"error": "Something else is still running."}))

    def test_nothing_is_copied_for_nobody(self):
        from webui import jobs
        page = self.enter(scene("live"))
        with patch.object(jobs, "start", side_effect=AssertionError("must not start")):
            for key in ("HISTORY_USERS", "AI_PROFILE_JELLYFIN_USER"):
                page.save(**{key: ""})
                code, data = page.ask("/api/people/trakt", {})
                self.assertEqual(code, 409, key)
                self.assertIn("save", data["error"])
                page.ask("/api/config", {"reset": [key]})


if __name__ == "__main__":
    unittest.main()
