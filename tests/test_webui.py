"""Tests for the settings web GUI (webui/).

Covers the three things that must not regress:
  - schema stays in sync with .env.example (a new variable can't be forgotten)
  - the overlay layers / restores environment values correctly
  - the HTTP server refuses unauthenticated and cross-site requests, never
    leaks a secret value, and validates before it writes
No real network beyond a loopback socket to the server under test.
"""

import base64
import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db as store
import version
from webui import db as page_db, features, jobs, overlay, panels, runs, schema, server, trakt_auth
from webui.panels import keep as keep_panel, lookup


def _env_example_keys():
    with open(os.path.join(ROOT, ".env.example"), encoding="utf-8") as f:
        return set(re.findall(r"^#? ?([A-Z][A-Z0-9_]+)=", f.read(), flags=re.M))


class SchemaSyncTest(unittest.TestCase):
    def test_every_env_example_variable_is_in_the_gui(self):
        not_editable = {"WEBUI_PASSWORD"}  # the GUI must not change its own password
        missing = _env_example_keys() - set(schema.FIELDS) - schema.COMPOSE_ONLY - not_editable
        self.assertEqual(missing, set(),
                         "Variables in .env.example with no entry in webui/schema.py — "
                         "add a field so the GUI can edit them")

    def test_every_gui_setting_is_documented_in_env_example(self):
        """The reverse direction: a variable removed or renamed in .env.example
        must not linger in the GUI as a setting that does nothing."""
        stale = set(schema.FIELDS) - _env_example_keys()
        self.assertEqual(stale, set(),
                         "Settings in webui/schema.py that are not in .env.example — "
                         "remove/rename the field, or document the variable")

    def test_keys_unique_and_defaults_valid(self):
        keys = [f["key"] for s in schema.SECTIONS for f in s["fields"]]
        self.assertEqual(len(keys), len(set(keys)))
        for field in schema.FIELDS.values():
            default = schema.normalize(field, field["default"])
            self.assertIsNone(schema.validate(field, default), field["key"])

    def test_protected_keys_are_never_editable(self):
        for key in overlay.PROTECTED_KEYS & set(schema.FIELDS):
            self.assertTrue(schema.FIELDS[key].get("readonly"), key)


class ValidateTest(unittest.TestCase):
    def check(self, key, value):
        field = schema.FIELDS[key]
        return schema.validate(field, schema.normalize(field, value))

    def test_accepts_good_values(self):
        for key, value in [("SONARR_URL", "http://sonarr:8989"), ("WATCH_THRESHOLD", "0.8"),
                           ("RUN_INTERVAL_MINUTES", "15"), ("DRY_RUN", "TRUE"),
                           ("TRAKT_DISCOVERY_TIME", "03:30"), ("TRAKT_YEARS", "2020-2026"),
                           ("TRAKT_DISCOVERY_TZ", "America/Chicago"), ("LOG_LEVEL", "DEBUG"),
                           ("TRAKT_YEARS", ""), ("AI_MIN_RATING", "")]:
            self.assertIsNone(self.check(key, value), f"{key}={value!r}")

    def test_rejects_bad_values(self):
        for key, value in [("SONARR_URL", "sonarr:8989"), ("WATCH_THRESHOLD", "1.5"),
                           ("RUN_INTERVAL_MINUTES", "0"), ("RUN_INTERVAL_MINUTES", "abc"),
                           ("DRY_RUN", "yes"), ("TRAKT_DISCOVERY_TIME", "25:00"),
                           ("TRAKT_YEARS", "2020"), ("TRAKT_DISCOVERY_TZ", "Mars/Olympus"),
                           ("LOG_LEVEL", "LOUD"), ("WATCH_THRESHOLD", "nan"),
                           ("SMTP_HOST", "a\nINJECTED=1")]:
            self.assertIsNotNone(self.check(key, value), f"{key}={value!r}")

    def test_list_is_normalized(self):
        self.assertEqual(schema.normalize(schema.FIELDS["TRAKT_LISTS"], " ai , trending,,"), "ai,trending")


class _Isolated(unittest.TestCase):
    """Point the overlay at a temp file and restore os.environ afterwards."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "gui_settings.json")
        env = patch.dict(os.environ, {"CONFIG_OVERRIDES_PATH": self.path,
                                      "WEBUI_PASSWORD": "hunter2-test"})
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop(overlay._BASE_ENV, None)
        overlay._base.clear()
        self.addCleanup(overlay._base.clear)
        features.remember_running()
        self.addCleanup(features._running.clear)


class OverlayTest(_Isolated):
    def test_missing_file_is_a_noop(self):
        self.assertEqual(overlay.apply(), {})

    def test_corrupt_file_is_ignored(self):
        with open(self.path, "w") as f:
            f.write("{not json")
        self.assertEqual(overlay.apply(), {})

    def test_override_wins_and_removal_restores_env_value(self):
        os.environ["WATCH_THRESHOLD"] = "0.75"
        os.environ.pop("TRAKT_YEARS", None)
        overlay.save({"WATCH_THRESHOLD": "0.9", "TRAKT_YEARS": "2020-2026"})
        self.assertEqual(os.environ["WATCH_THRESHOLD"], "0.9")
        self.assertEqual(os.environ["TRAKT_YEARS"], "2020-2026")
        self.assertEqual(overlay.base_value("WATCH_THRESHOLD"), "0.75")
        self.assertIsNone(overlay.base_value("TRAKT_YEARS"))
        overlay.save({})
        self.assertEqual(os.environ["WATCH_THRESHOLD"], "0.75")
        self.assertNotIn("TRAKT_YEARS", os.environ)

    def test_base_survives_into_a_fresh_process(self):
        """A child / re-exec'd scheduler inherits the overlaid env; it must still
        know the real .env value and restore it once the override is gone."""
        os.environ["WATCH_THRESHOLD"] = "0.75"
        overlay.save({"WATCH_THRESHOLD": "0.9"})
        overlay._base.clear()                 # simulate the new process
        overlay.apply()
        self.assertEqual(overlay.base_value("WATCH_THRESHOLD"), "0.75")
        os.unlink(self.path)
        overlay._base.clear()
        overlay.apply()
        self.assertEqual(os.environ["WATCH_THRESHOLD"], "0.75")

    def test_protected_keys_cannot_be_overridden(self):
        with open(self.path, "w") as f:
            json.dump({"WEBUI_PASSWORD": "pwned", "DB_PATH": "/tmp/x", "DRY_RUN": "true"}, f)
        applied = overlay.apply()
        self.assertEqual(applied, {"DRY_RUN": "true"})
        self.assertEqual(os.environ["WEBUI_PASSWORD"], "hunter2-test")

    def test_file_is_not_world_readable(self):
        overlay.save({"SONARR_API_KEY": "abc"})
        self.assertEqual(os.stat(self.path).st_mode & 0o007, 0)


class _ServerCase(_Isolated):
    """The real server on a free port."""

    def setUp(self):
        super().setUp()
        self.httpd = server._Server(("127.0.0.1", 0), server.Handler)
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        self.addCleanup(self.httpd.server_close)
        self.addCleanup(self.httpd.shutdown)
        sleep = patch.object(server.time, "sleep")  # skip the failed-login delay
        sleep.start()
        self.addCleanup(sleep.stop)

    def request(self, path, body=None, password="hunter2-test", headers=None):
        req = urllib.request.Request(self.base + path)
        if password is not None:
            req.add_header("Authorization", "Basic " + base64.b64encode(f"me:{password}".encode()).decode())
        if body is not None:
            req.data = json.dumps(body).encode()
            req.add_header("Content-Type", "application/json")
            req.add_header(server.CSRF_HEADER, "1")
        for name, value in (headers or {}).items():
            if value is None:
                req.remove_header(name.capitalize())
            else:
                req.add_header(name, value)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()


class ServerTest(_ServerCase):
    def test_requires_password_everywhere(self):
        for path in ("/", "/api/config", "/js/main.js", "/logo.svg"):
            self.assertEqual(self.request(path, password=None)[0], 401, path)
            self.assertEqual(self.request(path, password="wrong")[0], 401, path)
        self.assertEqual(self.request("/api/config", body={"set": {}}, password="wrong")[0], 401)

    def test_serves_page_and_assets(self):
        for path in ("/", "/app.css", "/logo.svg"):
            status, body = self.request(path)
            self.assertEqual(status, 200, path)
            self.assertTrue(body)
        self.assertEqual(self.request("/../server.py")[0], 404)

    def test_secret_values_never_leave_the_server(self):
        os.environ["SONARR_API_KEY"] = "ENVSECRET-1234567890"
        self.request("/api/config", body={"set": {"JELLYFIN_API_KEY": "GUISECRET-0987654321"}})
        status, body = self.request("/api/config")
        self.assertEqual(status, 200)
        self.assertNotIn(b"ENVSECRET", body)
        self.assertNotIn(b"GUISECRET", body)
        self.assertNotIn(b"hunter2", body)
        fields = {f["key"]: f for s in json.loads(body)["sections"] for f in s["fields"]}
        self.assertTrue(fields["SONARR_API_KEY"]["is_set"])
        self.assertEqual(fields["SONARR_API_KEY"]["source"], "env")
        self.assertEqual(fields["JELLYFIN_API_KEY"]["source"], "gui")

    def test_save_and_revert(self):
        os.environ["TRAKT_MIN_RATING"] = "7.0"
        status, body = self.request("/api/config", body={"set": {"TRAKT_MIN_RATING": "7.5"}})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["changed"], ["TRAKT_MIN_RATING"])
        self.assertEqual(os.environ["TRAKT_MIN_RATING"], "7.5")
        self.assertFalse(json.loads(body)["config"]["restart_pending"])  # discovery-only key
        status, body = self.request("/api/config", body={"reset": ["TRAKT_MIN_RATING"]})
        self.assertEqual(status, 200)
        self.assertEqual(os.environ["TRAKT_MIN_RATING"], "7.0")
        self.assertEqual(overlay.load(), {})

    def test_scheduler_setting_flags_restart(self):
        status, body = self.request("/api/config", body={"set": {"RUN_INTERVAL_MINUTES": "20"}})
        self.assertEqual(status, 200)
        self.assertTrue(json.loads(body)["config"]["restart_pending"])

    def test_invalid_value_saves_nothing(self):
        status, body = self.request("/api/config", body={
            "set": {"TRAKT_MIN_RATING": "8", "RUN_INTERVAL_MINUTES": "soon"}})
        self.assertEqual(status, 400)
        self.assertIn("RUN_INTERVAL_MINUTES", json.loads(body)["errors"])
        self.assertEqual(overlay.load(), {})

    def test_locked_and_unknown_keys_refused(self):
        for key in ("WEBHOOK_PORT", "WEBUI_PASSWORD", "PATH", "DB_PATH"):
            status, _ = self.request("/api/config", body={"set": {key: "1"}})
            self.assertEqual(status, 400, key)
        self.assertEqual(overlay.load(), {})

    def test_cross_site_posts_refused(self):
        body = {"set": {"DRY_RUN": "true"}}
        self.assertEqual(self.request("/api/config", body=body, headers={server.CSRF_HEADER: None})[0], 403)
        self.assertEqual(self.request("/api/config", body=body, headers={"Origin": "http://evil.example"})[0], 403)
        self.assertEqual(self.request("/api/restart", body={}, headers={server.CSRF_HEADER: None})[0], 403)
        self.assertEqual(overlay.load(), {})

    def test_disabled_without_password(self):
        with patch.dict(os.environ, {"WEBUI_PASSWORD": ""}):
            self.assertIsNone(server.start())

    def test_validate_reports_command_output(self):
        with patch.object(server, "run_validate", return_value=(True, "✓ Sonarr")):
            status, body = self.request("/api/validate", body={})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"ok": True, "output": "✓ Sonarr"})


class _Resp:
    def __init__(self, status_code, data=None):
        self.status_code = status_code
        self._data = data or {}

    def json(self):
        return self._data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise trakt_auth.requests.exceptions.HTTPError(str(self.status_code))


class TraktAuthTest(_Isolated):
    def setUp(self):
        super().setUp()
        env = patch.dict(os.environ, {"DB_PATH": os.path.join(self.tmp.name, "test.db"),
                                      "TRAKT_CLIENT_ID": "cid", "TRAKT_CLIENT_SECRET": "csecret"})
        env.start()
        self.addCleanup(env.stop)
        trakt_auth.cancel()
        trakt_auth._verify_cache.update(token=None, at=0.0, ok=None)
        self.addCleanup(trakt_auth.cancel)

    def _wait_for_result(self):
        for _ in range(200):
            result = trakt_auth.status()["result"]
            if result:
                return result
            threading.Event().wait(0.01)
        self.fail("sign-in never finished")

    def test_unconfigured_and_disconnected(self):
        self.assertEqual(trakt_auth.status()["state"], "disconnected")  # no DB yet
        with patch.dict(os.environ, {"TRAKT_CLIENT_ID": ""}):
            self.assertEqual(trakt_auth.status()["state"], "unconfigured")
            self.assertFalse(trakt_auth.start()[0])

    def test_connected_expired_and_rejected(self):
        trakt_auth.save_tokens({"access_token": "a", "refresh_token": "r", "expires_in": 7 * 86400})
        with patch.object(trakt_auth.requests, "get", return_value=_Resp(200)):
            status = trakt_auth.status()
        self.assertEqual((status["state"], status["days_left"]), ("connected", 6))
        trakt_auth._verify_cache.update(token=None)
        with patch.object(trakt_auth.requests, "get", return_value=_Resp(401)):
            self.assertEqual(trakt_auth.status()["state"], "rejected")
        trakt_auth._verify_cache.update(token=None)
        with patch.object(trakt_auth.requests, "get",
                          side_effect=trakt_auth.requests.exceptions.ConnectionError()):
            self.assertEqual(trakt_auth.status()["state"], "connected")  # can't tell -> trust expiry
        trakt_auth.save_tokens({"access_token": "a", "refresh_token": "r", "expires_in": -5})
        self.assertEqual(trakt_auth.status()["state"], "expired")

    def test_device_flow_stores_tokens(self):
        code = _Resp(200, {"device_code": "dev", "user_code": "ABCD1234", "interval": 0,
                           "verification_url": "https://trakt.tv/activate", "expires_in": 600})
        answers = [_Resp(400), _Resp(200, {"access_token": "new-a", "refresh_token": "new-r",
                                           "expires_in": 7 * 86400})]

        def post(url, json=None, timeout=None, headers=None, allow_redirects=True):
            if url.endswith("/oauth/device/code"):
                self.assertEqual(json, {"client_id": "cid"})  # asking for a code needs no secret
                return code
            self.assertEqual(json, {"code": "dev", "client_id": "cid", "client_secret": "csecret"})
            return answers.pop(0)

        with patch.object(trakt_auth.requests, "post", side_effect=post), \
                patch.object(trakt_auth.time, "sleep"), \
                patch.object(trakt_auth.requests, "get", return_value=_Resp(200)):
            self.assertTrue(trakt_auth.start()[0])
            self.assertTrue(self._wait_for_result()["ok"])
            status = trakt_auth.status()
        self.assertEqual(status["state"], "connected")
        self.assertIsNone(status["pending"])
        self.assertEqual(trakt_auth.load_tokens()["access_token"], "new-a")
        # the row is the one trakt_discovery reads
        import sqlite3
        import trakt_discovery
        conn = sqlite3.connect(os.environ["DB_PATH"])
        self.addCleanup(conn.close)
        self.assertEqual(trakt_discovery.load_tokens(conn)["refresh_token"], "new-r")

    def test_pending_code_is_reported_then_denied(self):
        code = _Resp(200, {"device_code": "dev", "user_code": "WXYZ9876", "interval": 0,
                           "verification_url": "https://trakt.tv/activate", "expires_in": 600})
        gate = threading.Event()

        def post(url, json=None, timeout=None, headers=None, allow_redirects=True):
            if url.endswith("/oauth/device/code"):
                return code
            gate.wait(5)
            return _Resp(418)

        with patch.object(trakt_auth.requests, "post", side_effect=post), \
                patch.object(trakt_auth.time, "sleep"):
            trakt_auth.start()
            pending = trakt_auth.status()["pending"]
            self.assertEqual(pending["user_code"], "WXYZ9876")
            self.assertNotIn("device_code", pending)
            gate.set()
            result = self._wait_for_result()
        self.assertFalse(result["ok"])
        self.assertIsNone(trakt_auth.load_tokens())

    def test_bad_client_id_is_explained(self):
        with patch.object(trakt_auth.requests, "post", return_value=_Resp(403)):
            ok, message = trakt_auth.start()
        self.assertFalse(ok)
        self.assertIn("client ID", message)


class PageLayoutTest(unittest.TestCase):
    """The catalogue as a set of pages."""
    MAY_BE_LONG = {"connections"}  # a first setup needs all of it

    def test_every_page_has_a_group_and_a_text(self):
        groups = {group["id"] for group in schema.GROUPS}
        ids = [section["id"] for section in schema.SECTIONS]
        self.assertEqual(len(ids), len(set(ids)))
        for section in schema.SECTIONS:
            self.assertIn(section["nav"], groups, section["id"])
            self.assertTrue(section["title"] and section["intro"], section["id"])
            self.assertIsInstance(section["panels"], list)
            self.assertIsInstance(section["panels_after"], list)

    def test_pages_stay_small(self):
        for section in schema.SECTIONS:
            shown = [f["key"] for f in section["fields"] if not f.get("advanced") and not f.get("show_if")]
            if section["id"] not in self.MAY_BE_LONG:
                self.assertLessEqual(len(shown), 12, f"{section['id']}: {shown}")

    def test_the_fields_of_a_group_stand_together(self):
        for section in schema.SECTIONS:
            groups = [f.get("group") for f in section["fields"]]
            runs = [g for i, g in enumerate(groups) if g and (i == 0 or groups[i - 1] != g)]
            self.assertEqual(len(runs), len(set(runs)), section["id"])

    def test_show_if_points_to_choice_fields(self):
        for field in schema.FIELDS.values():
            rules = field.get("show_if") or []
            for rule in rules if isinstance(rules, list) else [rules]:
                for key, values in rule.items():
                    other = schema.FIELDS[key]
                    self.assertIn(other["type"], ("select", "mode", "bool"), field["key"])
                    for value in values:
                        self.assertIsNone(schema.validate(other, value), field["key"])

    def test_field_options_make_sense(self):
        for key, field in schema.FIELDS.items():
            self.assertLessEqual(set(field.get("labels") or {}), set(field.get("choices") or []), key)
            if field["type"] == "mode":
                self.assertEqual(field["choices"], ["off", "dry-run", "on"])
            if field.get("suggest_from"):
                self.assertIn(field["suggest_from"], server.GET_ROUTES, key)
                self.assertIn(field["type"], ("text", "list"), key)

    def test_mode_values(self):
        field = schema.FIELDS["KEEP_MODE"]
        self.assertEqual(field["type"], "mode")
        self.assertEqual(schema.normalize(field, " Dry-Run "), "dry-run")
        for good in ("off", "dry-run", "on", ""):
            self.assertIsNone(schema.validate(field, good))
        self.assertIsNotNone(schema.validate(field, "true"))
        import settings
        with patch.dict(os.environ, {"KEEP_MODE": "dry-run"}):
            self.assertEqual(settings.value("KEEP_MODE"), "dry-run")

    def test_the_two_tags_must_differ(self):
        import keep
        self.assertEqual(schema.LEAVE_TAG, keep.LEAVE_TAG)
        values = {"FAVORITES_TAG": "leave-early"}
        self.assertIn("FAVORITES_TAG", schema.cross_check(values.get, {"FAVORITES_TAG"}))
        for tag, wrong in (("3-kept", True), ("4k-kept", False), ("kept-3", False)):
            self.assertEqual("FAVORITES_TAG" in schema.cross_check({"FAVORITES_TAG": tag}.get, {"FAVORITES_TAG"}), wrong, tag)
            with patch.object(keep.favorites, "FAVORITES_TAG", tag):
                self.assertEqual(bool(keep._tag_problem()), wrong, tag)
        self.assertEqual(schema.cross_check(values.get, {"DRY_RUN"}), {})  # an old mistake blocks nothing else

    def test_every_feature_names_a_page_and_real_settings(self):
        pages = {section["id"] for section in schema.SECTIONS}
        for part in features.FEATURES:
            self.assertIn(part["page"], pages)
            self.assertLessEqual(set(part["keys"]), set(schema.FIELDS))


JS = os.path.join(ROOT, "webui", "static", "js")


@unittest.skipUnless(os.path.exists(os.path.join(JS, "main.js")), "the page's new script files are not here yet")
class StaticFilesTest(unittest.TestCase):
    def test_static_list_matches(self):
        found = {os.path.relpath(os.path.join(folder, name), JS).replace(os.sep, "/")
                 for folder, _, names in os.walk(JS) for name in names}
        self.assertEqual(found, set(server.JS_FILES))
        with open(os.path.join(server.STATIC_DIR, "index.html"), encoding="utf-8") as f:
            tags = re.findall(r"<script[^>]*\bsrc=\"([^\"]+)\"", f.read())
        self.assertEqual([tag.lstrip("/") for tag in tags], [f"js/{name}" for name in server.JS_FILES])

    def test_every_listed_file_is_there(self):
        for name, _ in server.STATIC_FILES.values():
            if name != "tmdb.svg":  # the sentence can come without the logo
                self.assertTrue(os.path.isfile(os.path.join(server.STATIC_DIR, name)), name)

    def test_every_panel_has_a_script(self):
        text = ""
        for name in server.JS_FILES:
            with open(os.path.join(JS, name), encoding="utf-8") as f:
                text += f.read()
        in_schema = {name for s in schema.SECTIONS for name in s["panels"] + s["panels_after"]}
        self.assertEqual(set(re.findall(r"App\.panel\(\s*[\"']([\w-]+)[\"']", text)), in_schema)


class RouteTest(_ServerCase):
    """The rules every route has to follow, over the real tables."""

    def raw(self, method, path, body=b"", headers=None, length=None):
        """A request as bytes, for what urllib would not send. Returns (status, body)."""
        auth = base64.b64encode(b"me:hunter2-test").decode()
        lines = [f"{method} {path} HTTP/1.0", f"Authorization: Basic {auth}", f"{server.CSRF_HEADER}: 1"]
        if length is not False:
            lines.append(f"Content-Length: {len(body) if length is None else length}")
        with socket.create_connection(self.httpd.server_address, timeout=5) as conn:
            conn.sendall("\r\n".join(lines + ["", ""]).encode() + body)
            conn.shutdown(socket.SHUT_WR)
            answer = b""
            while chunk := conn.recv(65536):
                answer += chunk
        head, _, payload = answer.partition(b"\r\n\r\n")
        return int(head.split()[1]), payload

    def test_every_address_needs_the_password(self):
        with patch.dict(server.GET_ROUTES, {path: self.fail for path in server.GET_ROUTES}), \
                patch.dict(server.POST_ROUTES, {path: self.fail for path in server.POST_ROUTES}):
            for path in [*server.STATIC_FILES, *server.GET_ROUTES, "/nothing/here"]:
                self.assertEqual(self.request(path, password=None)[0], 401, path)
                self.assertEqual(self.request(path, password="wrong")[0], 401, path)
            for path in [*server.POST_ROUTES, "/nothing/here"]:
                self.assertEqual(self.request(path, body={}, password=None)[0], 401, path)
                self.assertEqual(self.request(path, body={}, password="wrong")[0], 401, path)

    def test_every_post_route_refused_from_another_site(self):
        self.assertIn("/api/keep/confirm", server.POST_ROUTES)
        with patch.dict(server.POST_ROUTES, {path: self.fail for path in server.POST_ROUTES}):
            for path in [*server.POST_ROUTES, "/nothing/here"]:
                self.assertEqual(self.request(path, body={}, headers={server.CSRF_HEADER: None})[0], 403, path)
                self.assertEqual(self.request(path, body={}, headers={"Origin": "http://evil.example"})[0], 403, path)

    def test_a_post_route_can_not_be_read(self):
        for path in set(server.POST_ROUTES) - set(server.GET_ROUTES):
            self.assertEqual(self.request(path)[0], 404, path)

    def test_only_listed_files_are_served(self):
        for path in ("/js/../server.py", "/js/%2e%2e/%2e%2e/server.py", "//etc/passwd", "/js/", "/js/other.js",
                     "/index.html", "/static/index.html"):
            self.assertEqual(self.raw("GET", path)[0], 404, path)

    def test_a_missing_file_is_no_crash(self):
        with patch.dict(server.STATIC_FILES, {"/gone.js": ("gone.js", "text/plain")}):
            self.assertEqual(self.request("/gone.js")[0], 500)

    def test_oversized_body(self):
        big = json.dumps({"set": {"TRAKT_YEARS": "x" * (server.MAX_BODY + 10)}}).encode()
        status, body = self.raw("POST", "/api/config", big)
        self.assertEqual((status, json.loads(body)), (413, {"error": "Too large (limit 256 KB)."}))
        self.assertEqual(self.raw("POST", "/api/config", b"{}", length=10 ** 12)[0], 413)
        self.assertEqual(overlay.load(), {})

    def test_unreadable_bodies(self):
        for body, length in ((b"{not json", None), (b"[1]", None), (b"\xff\xfe", None), (b"{}", "many"), (b"{}", -5),
                             (b"{}", False)):
            status, answer = self.raw("POST", "/api/config", body, length=length)
            self.assertEqual(status, 400, body)
            self.assertIn("error", json.loads(answer))

    def test_a_failing_route_hides_details(self):
        def broken(req):
            raise RuntimeError(f"no /data/secret.db for {req.arg('name')}")

        def no_json(req):
            return 200, {"value": object()}

        def refused(req):
            raise server.BadRequest("Choose another one.", 409)

        with patch.dict(server.GET_ROUTES, {"/api/broken": broken, "/api/object": no_json, "/api/refused": refused}), \
                self.assertLogs("webui", "ERROR") as logged:
            status, body = self.request("/api/broken?name=Example%20Show")
            self.assertEqual((status, list(json.loads(body))), (500, ["error"]))
            self.assertNotIn(b"secret", body)
            self.assertNotIn(b"RuntimeError", body)
            self.assertEqual(self.request("/api/object")[0], 500)
            self.assertEqual(self.request("/api/refused"), (409, b'{"error": "Choose another one."}'))
        text = "\n".join(logged.output)
        self.assertIn("/api/broken failed: RuntimeError in test_webui.py", text)
        self.assertNotIn("Example", text)
        self.assertNotIn("secret", text)
        self.assertEqual(len(logged.output), 2)

    def test_values_from_the_address(self):
        req = server.Request(None, "keep=9999&films=abc&empty=&bad=nan")
        self.assertEqual(req.number("keep", 180, 30, 730), 730)
        self.assertEqual(req.number("other", 180, 30, 730), 180)
        self.assertEqual((req.arg("empty", "x"), req.arg("other", "x")), ("", "x"))
        for name in ("films", "bad"):
            with self.assertRaises(server.BadRequest):
                req.number(name, 1, 0, 10)

    def test_a_route_used_twice_fails(self):
        with self.assertRaises(RuntimeError):
            server._add_routes({"/api/x": 1}, {"/api/x": 2}, "test")

    def test_the_policy_header_stays(self):
        req = urllib.request.Request(self.base + "/")
        req.add_header("Authorization", "Basic " + base64.b64encode(b"me:hunter2-test").decode())
        with urllib.request.urlopen(req, timeout=5) as resp:
            self.assertEqual(resp.headers["Content-Security-Policy"],
                             "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
            self.assertEqual(resp.headers["X-Frame-Options"], "DENY")
            self.assertEqual(resp.headers["Cache-Control"], "no-store")

    def test_save_with_the_wrong_tag(self):
        status, body = self.request("/api/config", body={"set": {"FAVORITES_TAG": "leave-early", "DRY_RUN": "true"}})
        self.assertEqual((status, list(json.loads(body)["errors"])), (400, ["FAVORITES_TAG"]))
        self.assertEqual(overlay.load(), {})

    def test_restart(self):
        with patch.object(server, "_trigger_restart") as restart:
            with patch.object(jobs, "running", return_value=["Example job"]):
                status, body = self.request("/api/restart", body={})
                self.assertEqual((status, json.loads(body)),
                                 (409, {"error": "Wait for this first: Example job.", "running": ["Example job"]}))
                self.assertEqual(self.request("/api/restart", body={"force": "yes"})[0], 409)
                restart.assert_not_called()
                self.assertEqual(self.request("/api/restart", body={"force": True})[0], 202)
                restart.assert_called_once()
            self.assertEqual(self.request("/api/restart", body={})[0], 202)
            self.assertEqual(restart.call_count, 2)


class ConfigTest(_Isolated):
    def config(self):
        return json.loads(json.dumps(server.describe_config()))

    def test_the_answer(self):
        config = self.config()
        self.assertEqual([g["id"] for g in config["groups"]], ["overview", "picked", "stays", "household", "system"])
        self.assertEqual({s["nav"] for s in config["sections"]}, {g["id"] for g in config["groups"]})
        self.assertEqual(config["version"], version.VERSION)
        self.assertEqual((config["waiting"], config["restart_pending"]), ([], False))
        self.assertEqual({f["id"] for f in config["features"]}, {"discovery", "hearts", "keep", "profiles", "queue", "viewlog",
                                                             "imports"})
        keep = next(s for s in config["sections"] if s["id"] == "favorites")
        self.assertEqual(keep["panels"], ["keep"])
        for field in (f for s in config["sections"] for f in s["fields"]):
            self.assertNotIn("pattern", field)
            if field["type"] == "secret":
                self.assertEqual(field["value"], "")
                self.assertNotIn("env_value", field)

    def test_a_switch_that_is_there_but_empty_is_off(self):
        """The program reads it as off, also where the default is on. The page has to say the same."""
        os.environ.update({"FAVORITES_DRY_RUN": "", "FAVORITES_TAG": ""})

        def field(key):
            return next(f for s in self.config()["sections"] for f in s["fields"] if f["key"] == key)

        self.assertEqual([field("FAVORITES_DRY_RUN")[k] for k in ("value", "env_value", "source")], ["false", "false", "env"])
        self.assertEqual(field("FAVORITES_TAG")["value"], "", "only switches")
        os.environ.pop("FAVORITES_DRY_RUN")
        self.assertEqual([field("FAVORITES_DRY_RUN")[k] for k in ("value", "env_value", "source")], ["", None, "default"])
        overlay.save({"FAVORITES_DRY_RUN": ""})
        self.assertEqual([field("FAVORITES_DRY_RUN")[k] for k in ("value", "env_value", "source")], ["false", None, "gui"])

    def test_every_switch_says_what_the_program_does(self):
        """Also for values written by hand: with a space, in capitals, or empty."""
        ask = ("import alerts, favorites, json, media_automation as ma, scheduler, settings, sys, trakt_discovery as td\n"
               "out = {'alerts': alerts._config()['SMTP_USE_TLS']}\n"
               "for key in sys.argv[1:]:\n"
               "    found = [getattr(m, key) for m in (ma, td, favorites, scheduler) if hasattr(m, key)]\n"
               "    out[key] = found or [settings.value(key)]\n"
               "print(json.dumps(out))")
        keys = [key for key, spec in schema.FIELDS.items() if spec["type"] == "bool"]
        self.assertGreater(len(keys), 10)
        for text in ("true ", " TRUE", "", " ", "False "):
            os.environ.update(dict.fromkeys(keys, text))
            ran = subprocess.run([sys.executable, "-c", ask, *keys], cwd=ROOT, capture_output=True, text=True,
                                 env={**os.environ, "DB_PATH": os.path.join(self.tmp.name, "x.db")})
            self.assertEqual(ran.returncode, 0, ran.stderr)
            real = json.loads(ran.stdout.splitlines()[-1])
            shown = {f["key"]: f["value"] for s in self.config()["sections"] for f in s["fields"] if f["type"] == "bool"}
            for key in keys:
                self.assertEqual({str(value).lower() for value in real[key]}, {shown[key]}, (key, text))
            self.assertEqual(str(real["alerts"]).lower(), shown["SMTP_USE_TLS"], text)

    def test_an_empty_page_is_not_sent(self):
        empty = {"id": "later", "nav": "of-its-own", "title": "Later", "intro": "x", "panels": [],
                 "panels_after": [], "fields": []}
        with patch.object(schema, "SECTIONS", schema.SECTIONS + [empty]), \
                patch.object(schema, "GROUPS", schema.GROUPS + [{"id": "of-its-own", "title": "Later"}]):
            config = self.config()
        self.assertNotIn("later", [s["id"] for s in config["sections"]])
        self.assertNotIn("of-its-own", [g["id"] for g in config["groups"]])

    def test_the_restart_notice_clears_when_undone(self):
        self.assertEqual(server.apply_changes({"set": {"RUN_INTERVAL_MINUTES": "20", "TRAKT_MIN_VOTES": "5"}})[0], {})
        self.assertEqual(self.config()["waiting"], ["RUN_INTERVAL_MINUTES"])
        server.apply_changes({"set": {"RUN_INTERVAL_MINUTES": "15"}})  # the default, typed by hand
        self.assertEqual(self.config()["waiting"], [])
        server.apply_changes({"set": {"RUN_INTERVAL_MINUTES": "20"}})
        server.apply_changes({"reset": ["RUN_INTERVAL_MINUTES"]})
        self.assertFalse(self.config()["restart_pending"])


class FeaturesTest(_Isolated):
    """What the page calls live must be what the jobs really do."""

    def states(self, saved=None, **running):
        for key in ("DRY_RUN", "TRAKT_DISCOVERY_ENABLED", "FAVORITES_ENABLED", "FAVORITES_DRY_RUN", "KEEP_MODE",
                    "KEEP_MANAGE_PROFILES", "KEEP_STAR_THRESHOLD", "AUTO_IMPORT_BLOCKED", "QUEUE_GUARD", "HISTORY_USERS"):
            os.environ.pop(key, None)
        os.environ.update(running)
        features.remember_running()
        os.environ.update(saved or {})
        return {part["id"]: part for part in features.states()}

    def modes(self, **kwargs):
        return {name: part["mode"] for name, part in self.states(**kwargs).items()}

    def test_a_fresh_container(self):
        self.assertEqual(self.modes(), {"discovery": "off", "hearts": "off", "keep": "off", "profiles": "off",
                                        "queue": "off", "viewlog": "off", "imports": "on"})

    def test_hearts_live_while_keep_is_in_dry_run(self):
        modes = self.modes(FAVORITES_ENABLED="true", FAVORITES_DRY_RUN="false", KEEP_MODE="dry-run",
                           KEEP_MANAGE_PROFILES="true")
        self.assertEqual((modes["hearts"], modes["keep"], modes["profiles"]), ("on", "dry-run", "dry-run"))

    def test_the_dry_run_of_the_hearts_covers_the_stars(self):
        parts = self.states(FAVORITES_ENABLED="true", KEEP_MODE="on", KEEP_MANAGE_PROFILES="true")
        self.assertEqual([parts[n]["mode"] for n in ("hearts", "keep", "profiles")], ["dry-run"] * 3)
        self.assertFalse(parts["keep"]["global"])

    def test_profiles_never_do_more_than_keep(self):
        for mode in schema.MODES:
            modes = self.modes(FAVORITES_DRY_RUN="false", KEEP_MODE=mode, KEEP_MANAGE_PROFILES="true")
            self.assertEqual((modes["keep"], modes["profiles"]), (mode, mode))
        self.assertEqual(self.modes(FAVORITES_DRY_RUN="false", KEEP_MODE="on")["profiles"], "off")

    def test_the_general_dry_run(self):
        parts = self.states(DRY_RUN="true", TRAKT_DISCOVERY_ENABLED="true", FAVORITES_ENABLED="true",
                            FAVORITES_DRY_RUN="false", KEEP_MODE="on", QUEUE_GUARD="on")
        self.assertEqual({name: (p["mode"], p["global"]) for name, p in parts.items()},
                         {"discovery": ("dry-run", True), "hearts": ("dry-run", True), "keep": ("dry-run", True),
                          "profiles": ("off", False), "queue": ("dry-run", True), "viewlog": ("off", False),
                          "imports": ("dry-run", True)})

    def test_the_viewing_log_never_pretends(self):
        """It only writes its own table, so a dry run does not stop it, and a change needs no restart."""
        for general in ("true", "false"):
            part = self.states(DRY_RUN=general, HISTORY_USERS="ab12" * 8)["viewlog"]
            self.assertEqual((part["mode"], part["global"], part["own"]), ("on", False, True), general)
        part = self.states(saved={"HISTORY_USERS": "AB12" * 8})["viewlog"]
        self.assertEqual((part["mode"], part["waiting"]), ("on", False))
        self.assertEqual([name for name, other in self.states().items() if other["own"]], ["viewlog"])
        self.assertEqual(self.states(HISTORY_USERS="Alex Example")["viewlog"]["mode"], "off")  # a name records nobody

    def test_dry_run_from_the_command_line_beats_a_saved_setting(self):
        with patch.object(sys, "argv", ["scheduler.py", "--dry-run"]):
            self.assertEqual(self.modes(DRY_RUN="false")["imports"], "dry-run")
            self.assertEqual(features.waiting_keys(), [])

    def test_a_saved_change_counts_after_the_restart(self):
        live = {"FAVORITES_ENABLED": "true", "FAVORITES_DRY_RUN": "false", "KEEP_MODE": "on",
                "TRAKT_DISCOVERY_ENABLED": "true"}
        parts = self.states(saved={"FAVORITES_DRY_RUN": "true"}, **live)
        self.assertEqual((parts["hearts"]["mode"], parts["hearts"]["waiting"]), ("on", True))
        self.assertEqual((parts["keep"]["mode"], parts["keep"]["waiting"]), ("on", True))
        self.assertFalse(parts["discovery"]["waiting"])
        # The nightly search is a new process: a saved dry run counts there at once.
        parts = self.states(saved={"DRY_RUN": "true"}, **live)
        self.assertEqual((parts["discovery"]["mode"], parts["discovery"]["waiting"]), ("dry-run", False))
        self.assertEqual((parts["hearts"]["mode"], parts["hearts"]["waiting"]), ("on", True))
        # KEEP_MODE is read at every pass.
        parts = self.states(saved={"KEEP_MODE": "off"}, **live)
        self.assertEqual((parts["keep"]["mode"], parts["keep"]["waiting"]), ("off", False))

    def test_a_setting_that_was_empty_at_the_start_stays_empty(self):
        self.states(saved={"FAVORITES_FROM_PROFILE": "Example profile"}, FAVORITES_FROM_PROFILE="")
        self.assertEqual(features.value("FAVORITES_FROM_PROFILE"), "")

    def test_the_same_answer_as_the_jobs(self):
        import favorites
        import keep
        import media_automation as ma
        import queue_guard
        for general in ("true", "false"):
            for hearts in ("true", "false", ""):
                for chosen in schema.MODES:
                    modes = self.modes(DRY_RUN=general, FAVORITES_DRY_RUN=hearts, KEEP_MODE=chosen,
                                       FAVORITES_ENABLED="true", QUEUE_GUARD=chosen)
                    with patch.object(ma, "DRY_RUN", general == "true"), \
                            patch.object(favorites, "FAVORITES_DRY_RUN", favorites._env_bool("FAVORITES_DRY_RUN", "true")):
                        self.assertEqual(modes["keep"], keep.mode(), (general, hearts, chosen))
                        self.assertEqual(modes["hearts"], "dry-run" if favorites.is_dry_run() else "on")
                        self.assertEqual(modes["queue"], queue_guard.mode(ma))

    def test_spaces_around_a_value_make_no_difference(self):
        """The page promises "Nothing is changed", so a new process has to agree."""
        ask = ("import media_automation as ma, trakt_discovery as td, scheduler, json; print(json.dumps([ma.DRY_RUN, "
               "td.DRY_RUN, ma.AUTO_IMPORT_BLOCKED, td.TRAKT_DISCOVERY_ENABLED, scheduler.TRAKT_DISCOVERY_ENABLED]))")
        for general in ("true ", " TRUE"):
            parts = self.states(DRY_RUN=general, AUTO_IMPORT_BLOCKED=" true", TRAKT_DISCOVERY_ENABLED="true ")
            self.assertEqual([(parts[n]["mode"], parts[n]["global"]) for n in ("imports", "discovery")],
                             [("dry-run", True)] * 2)
            ran = subprocess.run([sys.executable, "-c", ask], cwd=ROOT, capture_output=True, text=True,
                                 env={**os.environ, "DB_PATH": os.path.join(self.tmp.name, "x.db")})
            self.assertEqual(ran.returncode, 0, ran.stderr)
            self.assertEqual(json.loads(ran.stdout.splitlines()[-1]), [True] * 5, general)

    def test_a_settings_file_that_was_replaced_from_outside(self):
        """`ops.py restore --settings`: the next poll reads the file, the scheduler only after a restart."""
        live = {"FAVORITES_ENABLED": "true", "FAVORITES_DRY_RUN": "false", "KEEP_MODE": "on",
                "TRAKT_DISCOVERY_ENABLED": "true"}
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump({"DRY_RUN": "false", "AUTO_IMPORT_BLOCKED": "false", "KEEP_MODE": "off"}, f)
        parts = self.states(DRY_RUN="true", AUTO_IMPORT_BLOCKED="true", **live)
        self.assertEqual({name: (p["mode"], p["global"]) for name, p in parts.items()},
                         {"discovery": ("on", False), "hearts": ("dry-run", True), "keep": ("dry-run", True),
                          "profiles": ("off", False), "queue": ("off", False), "viewlog": ("off", False),
                          "imports": ("off", False)})
        self.assertEqual(features.waiting_keys(), ["DRY_RUN"])
        with patch.object(sys, "argv", ["scheduler.py", "--dry-run"]):
            self.assertEqual(self.modes(DRY_RUN="true", **live)["discovery"], "dry-run")

    def test_notes(self):
        parts = self.states(KEEP_MODE="on", KEEP_STAR_THRESHOLD="8", TRAKT_DISCOVERY_ENABLED="true")
        self.assertEqual(parts["keep"]["note"], "8 stars or more")
        self.assertEqual(parts["discovery"]["note"], "Every day at 00:00 (UTC)")


class PanelTest(_ServerCase):
    """The panels' routes on an empty and on a filled database."""

    def setUp(self):
        super().setUp()
        self.db = os.path.join(self.tmp.name, "test.db")
        os.environ.update({"DB_PATH": self.db, "KEEP_MODE": "on", "FAVORITES_DRY_RUN": "false", "DRY_RUN": "false",
                           "KEEP_STAR_THRESHOLD": "8", "TRAKT_CLIENT_ID": ""})
        features.remember_running()
        for forget in (runs.forget, lookup.forget):
            forget()
            self.addCleanup(forget)

    def get(self, path, code=200):
        status, body = self.request(path)
        self.assertEqual(status, code, body)
        return json.loads(body)

    def post(self, path, code=200, data=None):
        status, body = self.request(path, body=data or {})
        self.assertEqual(status, code, body)
        return json.loads(body)

    def fill(self, titles=(), facts=None, signals=()):
        conn = store.connect()
        with conn:
            for media, ext, title, verdict, reason, applied, owner, held in titles:
                conn.execute("INSERT INTO keep_titles (media_type, ext_id, arr_id, title, verdict, reason, decided_at, "
                             "applied_at, tag_owner, held) VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?, ?)",
                             (media, ext, title, verdict, reason, f"2027-01-0{ext % 9 + 1}T10:00:00+00:00",
                              "2027-01-09T10:00:00+00:00" if applied else None, owner, held))
            for media, ext, source, account, state, gone in signals:
                conn.execute("INSERT INTO keep_signals VALUES (?, ?, ?, ?, ?, '2027-01-01', ?, '2027-01-01')",
                             (media, ext, source, account, state, gone))
        for key, value in (facts or {}).items():
            store.set_state(conn, key, value)
        self.addCleanup(conn.close)
        return conn

    TITLES = [("movie", 1, "Example Film", "keep", "heart", True, "container", None),
              ("movie", 2, "Other Film", "keep", "star", True, "container", None),
              ("show", 2, "Example Show", "keep", "tag", True, "hand", None),
              ("show", 3, "Loose Show", "keep", "released", True, "released", None),
              ("movie", 4, "Bad Film", "leave_early", "low-star", True, None, None),
              ("movie", 5, "Late Film", "leave_early", "low-star", False, None, None),
              ("movie", 6, "Held Film", "leave_early", "low-star", False, None, "leaving"),
              ("show", 7, "Held Show", "keep", "heart", True, "container", "hearts")]

    def test_every_panel_route_on_a_missing_and_an_empty_database(self):
        paths = [path for module in panels.MODULES for path in module.GET if "/lookup/" not in path]
        self.assertGreaterEqual(len(paths), 3)
        for mode in schema.MODES:
            os.environ["KEEP_MODE"] = mode
            for path in paths:
                self.get(path)
        self.assertFalse(os.path.exists(self.db), "looking at the page must not make a database")
        open(self.db, "wb").close()
        for path in paths:
            self.get(path)
        self.assertEqual(self.post("/api/keep/confirm")["message"], "Nothing is held back any more.")

    def test_reading_never_waits_for_a_writer(self):
        conn = self.fill(self.TITLES)
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE keep_titles SET title = 'x'")
        self.assertEqual(self.get("/api/keep")["counts"]["star"], 1)
        conn.rollback()

    def test_the_page_can_not_write_through_its_reader(self):
        self.fill(self.TITLES)
        with self.assertRaises(sqlite3.OperationalError):
            page_db.rows("DELETE FROM keep_titles")

    def test_overview(self):
        self.assertEqual(self.get("/api/overview")["last_poll"], None)
        runs.note("poll", False, 2.4, "It took too long and was stopped.")
        conn = self.fill(self.TITLES, {
            "alert:service-sonarr": {"first": "2027-01-02T00:00:00+00:00", "last": "x", "sent": 1},
            "alert:season-repair": {"first": "x", "last": "x", "sent": 1},
            "alert:keep-still-leaving:movie:2": {"first": "x", "last": "x", "sent": 1},
            "alert:something-new": {"first": "x", "last": "x", "sent": 0}, "alerts.sent": []})
        run = store.job_start(conn, "discovery")
        store.job_end(conn, run, True, requested=4)
        store.job_start(conn, "discovery")  # still running, or killed
        data = self.get("/api/overview")
        self.assertEqual((data["last_poll"]["ok"], data["last_poll"]["seconds"]), (False, 2))
        self.assertEqual((data["last_discovery"]["ok"], data["last_discovery"]["text"],
                          data["last_discovery"]["requested"]), (True, "", 4))
        self.assertEqual({(p["page"], p["text"]) for p in data["problems"]}, {
            ("connections", "Sonarr has not answered for hours."),
            ("favorites", "Other Film is kept, but Maintainerr still has it on its list to delete."),
            ("alerts", "There is an open alert. The email about it or the log has the details.")})
        self.assertEqual(len(data["features"]), len(features.FEATURES))
        store.job_end(conn, store.job_start(conn, "discovery"), False, reason="timeout")
        self.assertEqual(self.get("/api/overview")["last_discovery"]["text"], "it took too long and was stopped")
        os.environ["KEEP_MODE"] = "off"
        self.assertNotIn("favorites", [p["page"] for p in self.get("/api/overview")["problems"]])

    def test_overview_with_a_damaged_database(self):
        with open(self.db, "wb") as f:
            f.write(b"not a database" * 500)
        self.assertEqual(self.get("/api/overview")["problems"][0]["text"], "The database can't be read.")

    def test_a_tag_that_stops_everything_is_a_problem(self):
        import favorites
        with patch.object(favorites, "FAVORITES_TAG", "3-kept"):
            for mode, count in (("on", 1), ("off", 0)):
                with patch.dict(os.environ, {"KEEP_MODE": mode}):
                    found = [p for p in self.get("/api/overview")["problems"] if "nothing is decided" in p["text"]]
                    self.assertEqual(len(found), count, mode)

    def test_a_dry_run_names_the_titles_that_get_the_new_tag(self):
        self.fill((), {"keep:preview": {"at": "2027-01-01T10:00:00+00:00", "titles": [], "films": [], "rename": 5}})
        with patch.dict(os.environ, {"KEEP_MODE": "dry-run"}):
            self.assertEqual(self.get("/api/keep")["preview_rename"], 5)

    def test_keep_live(self):
        self.fill(self.TITLES, {"keep:profiles-held": {"why": "many", "films": [[8, "Moved Film", "to"]]},
                                "keep:hearts-held": [["show", 7, "heart", "a"], ["movie", 9, "heart", "a"]],
                                "keep:preview": {"at": "x", "titles": [], "films": ["Old Preview"]}})
        data = self.get("/api/keep")
        self.assertEqual((data["mode"], data["threshold"]), ("on", "8"))
        self.assertEqual(data["counts"], {"heart": 2, "star": 1, "hand": 1, "leave_early": 1})
        self.assertEqual((data["preview"], data["preview_total"], data["leftover"]), ([], 0, None))
        recent = {entry["title"]: entry["action"] for entry in data["recent"]}
        self.assertEqual(recent, {"Example Film": "keep", "Other Film": "keep", "Example Show": "keep",
                                  "Loose Show": "end", "Bad Film": "release"})
        self.assertEqual([e["at"] for e in data["recent"]], sorted((e["at"] for e in data["recent"]), reverse=True))
        self.assertEqual(data["open"], 1)
        self.assertEqual((data["held"]["total"], data["held"]["early"]), (4, 1))
        self.assertEqual({(e["title"], e["action"]) for e in data["held"]["items"]},
                         {("Held Film", "release"), ("Held Show", "end"), ("Moved Film", "profile"),
                          ("A title that is not in Radarr or Sonarr", "end")})
        self.assertEqual(len(data["held"]["reasons"]), 3)
        self.assertTrue(data["stopped"])
        # Only what was really done is told as done.
        self.assertEqual({e["title"] for e in data["recent"] + data["held"]["items"] if e["effects"]}, {"Bad Film"})

    def test_what_is_held_but_left_the_library(self):
        """Nobody has to agree to anything about a film that is no longer there."""
        held = [("movie", n, f"Film {n}", "leave_early", "low-star", False, None, "leaving") for n in (1, 2, 3)]
        self.fill(held, {"keep:not-there": [["movie", 1]]})
        before = self.get("/api/keep")["held"]
        self.assertEqual((before["total"], before["early"], before["counts"]["leaving"]), (2, 2, 2))
        self.assertEqual({entry["title"] for entry in before["items"]}, {"Film 2", "Film 3"})
        self.fill((), {"keep:not-there": [["movie", 1], ["movie", 2], ["movie", 3]]})
        self.assertIsNone(self.get("/api/keep")["held"])

    def test_held_hearts_of_titles_that_left_the_library(self):
        self.fill((), {"keep:hearts-held": [["movie", 8, "heart", "a"], ["movie", 9, "heart", "a"]],
                       "keep:not-there": [["movie", 8]]})
        self.assertEqual(self.get("/api/keep")["held"]["total"], 1)
        self.fill((), {"keep:not-there": [["movie", 8], ["movie", 9]]})
        self.assertIsNone(self.get("/api/keep")["held"])

    def test_what_undo_took_off_is_no_decision(self):
        self.fill([("movie", 4, "Bad Film", "leave_early", "undone", True, None, None),
                   ("movie", 5, "Next Film", "leave_early", "low-star", True, None, None)])
        data = self.get("/api/keep")
        self.assertEqual([e["title"] for e in data["recent"]], ["Next Film"])
        self.assertEqual(data["counts"]["leave_early"], 1)

    def test_titles_that_are_gone_are_not_counted(self):
        """The cleanup tool has deleted them: that is how most of them end."""
        signals = [("movie", 1, "heart", "a", "on", None), ("show", 2, "tag", "hand", "on", None)]
        self.fill(self.TITLES, {"keep:not-there": [["movie", 1], ["movie", 2], ["movie", 4], ["movie", 5]]}, signals)
        data = self.get("/api/keep")
        self.assertEqual(data["counts"], {"heart": 1, "star": 0, "hand": 1, "leave_early": 0})
        self.assertEqual(data["open"], 0, "nobody writes to a title that is gone")
        os.environ["KEEP_MODE"] = "dry-run"
        self.assertEqual(self.get("/api/keep")["counts"], {"heart": 0, "star": 0, "hand": 1, "leave_early": 0})
        os.environ["KEEP_MODE"] = "off"
        self.assertIsNone(self.get("/api/keep")["leftover"])

    def test_nobody_is_asked_to_agree_to_a_fault(self):
        held = {"why": "no-remux", "films": [[8, "Moved Film", "from"]]}
        conn = self.fill(self.TITLES, {"keep:profiles-held": held})
        reasons = " ".join(self.get("/api/keep")["held"]["reasons"])
        self.assertIn("looks like a fault. Check Radarr first.", reasons)
        self.assertNotIn("let them go", reasons)
        store.set_state(conn, "keep:profiles-held", {**held, "why": "many"})
        self.assertTrue(self.get("/api/keep")["held"]["reasons"][-1].endswith("If you expected this, let them go."))
    def test_keep_in_dry_run(self):
        os.environ["KEEP_MODE"] = "dry-run"
        plan = [{"media_type": "movie", "ext_id": n, "title": f"Film {n}", "verdict": "leave_early",
                 "reason": "low-star", "held": "leaving" if n else None} for n in range(60)]
        self.fill(self.TITLES, {"keep:preview": {"at": "2027-01-05T00:00:00+00:00", "titles": plan, "films": ["Film B"]}},
                  signals=[("movie", 1, "heart", "a", "on", None), ("movie", 1, "tag", "hand", "on", None),
                           ("movie", 11, "tag", "hand", "on", None), ("movie", 12, "heart", "a", "gone", None)])
        data = self.get("/api/keep")
        self.assertEqual((len(data["preview"]), data["preview_total"]), (50, 61))
        self.assertEqual(data["preview"][0], {"media": "movie", "title": "Film 0", "action": "release",
                                              "reason": "too few stars", "effects": [], "held": False})
        self.assertEqual([e["title"] for e in data["preview"] if e["effects"]], [], "nothing has been done")
        self.assertTrue(data["preview"][1]["held"])
        self.assertEqual((data["recent"], data["held"], data["preview_at"]), ([], None, "2027-01-05T00:00:00+00:00"))
        self.assertEqual(data["counts"], {"heart": 1, "star": 1, "hand": 1, "leave_early": 1})
        self.assertIn("nothing is held back", self.post("/api/keep/confirm", 409)["error"])

    def test_keep_off_tells_what_is_left(self):
        os.environ["KEEP_MODE"] = "off"
        self.fill(self.TITLES)
        data = self.get("/api/keep")
        self.assertEqual(data["leftover"], {"count": 1, "tag": "leave-early",
                                            "command": "docker exec cascade-media python keep.py undo"})
        self.assertEqual((data["recent"], data["preview"], data["held"]), ([], [], None))

    def test_let_them_go_is_the_command_confirm(self):
        """The same database after the button and after the command."""
        facts = {"keep:hearts-held": [["show", 7, "heart", "a"]],
                 "keep:profiles-held": {"why": "many", "films": [[8, "Moved Film", "to"]]}}
        signals = [("show", 7, "heart", "a", "on", "2027-01-01"), ("movie", 1, "heart", "a", "on", None)]
        self.fill(self.TITLES, facts, signals)

        def picture():
            facts = page_db.states("keep:")
            facts["confirmed"].pop("at")
            return (facts, page_db.rows("SELECT * FROM keep_titles ORDER BY media_type, ext_id"),
                    page_db.rows("SELECT * FROM keep_signals ORDER BY media_type, ext_id"))

        with patch("builtins.print"):
            answer = self.post("/api/keep/confirm", data={"fingerprint": self.get("/api/keep")["held"]["fingerprint"]})
        self.assertTrue(answer["ok"])
        self.assertIsNone(answer["keep"]["held"])
        page = picture()
        self.assertEqual(page[0]["confirmed"]["films"], [[8, "to"]])
        self.assertEqual([s["state"] for s in page[2]], ["on", "gone"])

        self.db = os.environ["DB_PATH"] = os.path.join(self.tmp.name, "second.db")
        self.fill(self.TITLES, facts, signals)
        import keep
        with patch("builtins.print"), patch.object(keep.ma, "DB_PATH", self.db):
            self.assertEqual(keep.main(["keep.py", "confirm"]), 0)
        self.assertEqual(picture(), page)

    def test_only_what_the_page_has_shown_goes(self):
        """A page that stayed open must not end the protection of titles nobody saw."""
        many = [("movie", 100 + n, f"Film {n}", "leave_early", "low-star", False, None, "leaving") for n in range(60)]
        hearts = [["show", 7, "heart", "a"]]
        films = [[200 + n, f"Moved Film {n}", "to"] for n in range(11)]
        conn = self.fill(self.TITLES + many, {"keep:hearts-held": hearts, "keep:profiles-held": {"why": "many", "films": films}},
                         [("show", 7, "heart", "a", "on", "2027-01-01")])

        def sql(text):
            with conn:
                conn.execute(text)

        def picture():
            return (page_db.states("keep:"), page_db.rows("SELECT * FROM keep_titles"),
                    page_db.rows("SELECT * FROM keep_signals"))

        def seen():
            return self.get("/api/keep")["held"]["fingerprint"]

        # The same titles with another time or name are still the same.
        first = seen()
        sql("UPDATE keep_titles SET title = title || ' (2027)', decided_at = '2027-02-01T00:00:00+00:00'")
        store.set_state(conn, "keep:profiles-held", {"why": "many", "films": [[ext, "?", role] for ext, _, role in films[::-1]]})
        self.assertEqual(seen(), first)

        for what, change in (
                ("a title more, behind the 50 that are listed",
                 lambda: sql("UPDATE keep_titles SET held = 'leaving' WHERE ext_id = 5")),
                ("one instead of another", lambda: sql("UPDATE keep_titles SET ext_id = 999 WHERE ext_id = 159")),
                ("it would now leave early", lambda: sql("UPDATE keep_titles SET verdict = 'none' WHERE ext_id = 158")),
                ("held by another brake", lambda: sql("UPDATE keep_titles SET held = 'hearts' WHERE ext_id = 157")),
                ("somebody else's heart", lambda: store.set_state(conn, "keep:hearts-held", hearts + [["show", 7, "heart", "b"]])),
                ("a film more", lambda: store.set_state(conn, "keep:profiles-held",
                                                        {"why": "many", "films": films + [[300, "New Film", "from"]]})),
                ("Radarr looks broken now", lambda: store.set_state(conn, "keep:profiles-held",
                                                                   {"why": "no-remux", "films": films}))):
            with self.subTest(what):
                old = seen()
                change()
                before = picture()
                for sent in ({"fingerprint": old}, {}, {"fingerprint": None}, {"fingerprint": [old]}):
                    self.assertIn("has changed", self.post("/api/keep/confirm", 409, sent)["error"])
                self.assertEqual(picture(), before)
        with patch("builtins.print"):
            self.assertTrue(self.post("/api/keep/confirm", data={"fingerprint": seen()})["ok"])
        self.assertIsNone(self.get("/api/keep")["held"])

    def test_let_them_go_waits_for_the_scheduler(self):
        self.fill(self.TITLES)
        with patch.object(keep_panel, "PATIENCE", 0), store.lock("keep") as mine:
            self.assertTrue(mine)
            self.assertIn("busy", self.post("/api/keep/confirm", 409)["error"])
        self.assertEqual(self.get("/api/keep")["held"]["total"], 2)

    def test_names_for_the_fields(self):
        asked = []

        def get(url, headers=None, timeout=None, allow_redirects=True, **kwargs):
            asked.append((url, headers))
            data = ([{"Id": "ab12", "Name": "zoe"}, {"Id": "cd34", "Name": "Alex", "Policy": {"x": "private"}}]
                    if url.endswith("/Users") else [{"id": 1, "name": "WEB"}, {"id": 2, "name": "Remux"}])
            return _Resp(200, data)

        os.environ.update({"JELLYFIN_URL": "http://jellyfin.example/", "JELLYFIN_API_KEY": "KEY-ONE",
                           "RADARR_URL": "http://radarr.example", "RADARR_API_KEY": "KEY-TWO"})
        with patch.object(lookup.requests, "get", side_effect=get):
            for _ in range(2):
                self.assertEqual(self.get("/api/lookup/people"), {"items": [{"value": "cd34", "label": "Alex"},
                                                                            {"value": "ab12", "label": "zoe"}]})
            self.assertEqual(self.get("/api/lookup/profiles"), {"items": [{"value": "Remux", "label": "Remux"},
                                                                          {"value": "WEB", "label": "WEB"}]})
            self.assertEqual([url for url, _ in asked], ["http://jellyfin.example/Users",
                                                         "http://radarr.example/api/v3/qualityprofile"])
            os.environ["JELLYFIN_API_KEY"] = "KEY-THREE"  # a change on the page asks again
            self.get("/api/lookup/people")
            self.assertIn("KEY-THREE", str(asked[-1][1]))

    def test_no_names(self):
        os.environ.update({"JELLYFIN_URL": "http://jellyfin.example", "JELLYFIN_API_KEY": "KEY-ONE", "RADARR_URL": ""})
        self.assertIn("not set up", self.get("/api/lookup/profiles", 502)["error"])
        for answer in (_Resp(401), _Resp(200, {"no": "list"}), _Resp(200, [])):
            with patch.object(lookup.requests, "get", return_value=answer), self.assertLogs("webui", "WARNING") as logged:
                data = self.get("/api/lookup/people", 502)
            self.assertEqual(data, {"error": "Jellyfin didn't answer. Check it under Connections."})
            self.assertNotIn("KEY-ONE", "\n".join(logged.output))

    def test_trakt(self):
        self.assertEqual(self.get("/api/trakt")["state"], "unconfigured")
        self.assertFalse(self.post("/api/trakt/connect", 400)["ok"])
        self.assertEqual(list(self.post("/api/trakt/cancel")), ["trakt"])


class JobTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(jobs._jobs.clear)
        self.count = 0

    def script(self, text):
        self.count += 1
        path = os.path.join(self.tmp.name, f"job{self.count}.py")
        with open(path, "w") as f:
            f.write("import json, sys, time\ndef say(**k): print(json.dumps(k), flush=True)\n" + text)
        return [path]

    def wait(self, name="test", until=lambda s: s["state"] != "running"):
        for _ in range(1000):
            status = jobs.status(name)
            if until(status):
                return status
            threading.Event().wait(0.01)
        self.fail(f"never happened: {status}")

    def run_job(self, text, **kwargs):
        ok, message = jobs.start("test", "Example job", self.script(text), **kwargs)
        self.assertEqual((ok, message), (True, "Example job started."))
        return self.wait()

    def test_result(self):
        status = self.run_job("print('hello')\nprint('[1]')\nsay(phase='Reading', done=3, total=5)\nsay(result={'films': 2})")
        self.assertEqual((status["state"], status["result"], status["error"]), ("done", {"films": 2}, None))
        self.assertEqual((status["phase"], status["done"], status["total"]), ("Reading", 3, 5))
        self.assertEqual((jobs.running(), jobs.live_children()), ([], []))
        self.assertEqual(jobs.status("never"), {"state": "idle"})

    def test_error(self):
        self.assertEqual(self.run_job("say(error='No sizes yet.')")["error"], "No sizes yet.")
        for text in ("sys.exit(3)", "pass", "say(result=1); sys.exit(1)"):
            status = self.run_job(text)
            self.assertEqual((status["state"], status["result"]), ("error", None))
            self.assertIn("container's log", status["error"])

    def test_an_empty_result_is_a_result(self):
        self.assertEqual(self.run_job("say(result=None)")["state"], "done")

    def test_time_limit(self):
        self.assertEqual(self.run_job("say(phase='x'); time.sleep(60)", timeout=0.3)["error"], "Stopped after 0.3 seconds.")

    def test_a_child_that_ignores_the_polite_stop(self):
        with patch.object(jobs, "KILL_AFTER", 0.2):
            status = self.run_job("import signal; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)",
                                  timeout=0.5)
        self.assertEqual(status["state"], "error")

    def test_cancel_and_second_start(self):
        slow = self.script("say(phase='Waiting'); time.sleep(60)")
        self.assertTrue(jobs.start("test", "Example job", slow)[0])
        self.wait(until=lambda s: s["phase"] == "Waiting")
        self.assertEqual(jobs.start("test", "Example job", slow, heavy=False),
                         (False, "Example job is still running. Try again when it has finished."))
        self.assertFalse(jobs.start("other", "Other job", slow)[0])  # one heavy job at a time
        self.assertTrue(jobs.start("light", "Light job", self.script("say(result=1)"), heavy=False)[0])
        self.wait("light")
        self.assertEqual((jobs.running(), len(jobs.live_children())), (["Example job"], 1))
        self.assertTrue(jobs.cancel("test"))
        self.assertEqual(self.wait()["error"], "Stopped by you.")
        self.assertFalse(jobs.cancel("test"))
        self.assertFalse(jobs.cancel("never"))

    def test_stdin(self):
        status = self.run_job("data = sys.stdin.buffer.read(); say(result=len(data))", stdin=b"x" * 300000)
        self.assertEqual(status["result"], 300000)
        self.assertEqual(self.run_job("say(result=1)", stdin=b"x" * 300000)["result"], 1)  # never read

    def test_could_not_start(self):
        with patch.object(jobs.subprocess, "Popen", side_effect=OSError(12, "Cannot allocate memory")):
            self.assertEqual(jobs.start("test", "Example job", ["x.py"]),
                             (False, "Could not start: Cannot allocate memory"))
        self.assertEqual(jobs.running(), [])

    def test_the_dry_run_flag_is_handed_on(self):
        with patch.object(sys, "argv", ["scheduler.py", "--dry-run"]):
            self.assertEqual(jobs._command(["keep.py", "x"])[2:], [os.path.join(ROOT, "keep.py"), "x", "--dry-run"])

    def test_the_scheduler_stops_them(self):
        import signal
        import scheduler
        self.assertTrue(jobs.start("test", "Example job", self.script("say(phase='x'); time.sleep(60)"))[0])
        self.addCleanup(scheduler.shutdown_event.clear)
        with self.assertLogs("scheduler"):
            scheduler._handle_shutdown_signal(signal.SIGTERM, None)
        self.assertEqual(self.wait()["state"], "error")


class PollNoteTest(unittest.TestCase):
    """The scheduler tells the page about each poll."""

    def setUp(self):
        runs.forget()
        self.addCleanup(runs.forget)

    def poll(self, outcome, args=None):
        import scheduler
        kwargs = {"side_effect": outcome} if isinstance(outcome, Exception) else {
            "return_value": unittest.mock.Mock(returncode=outcome)}
        with patch.object(scheduler, "_run_tracked", **kwargs), patch.object(scheduler, "log"):
            scheduler.run_poll_script(args)
        self.assertFalse(scheduler.poll_lock.locked())
        return runs.last("poll")

    def test_each_ending(self):
        self.assertIsNone(self.poll(0, ["catchup"]))
        self.assertEqual({k: v for k, v in self.poll(0).items() if k != "at"}, {"ok": True, "seconds": 0, "text": ""})
        self.assertEqual(self.poll(2)["text"], "It ended with an error (code 2).")
        self.assertEqual(self.poll(jobs.subprocess.TimeoutExpired("x", 1))["text"], "It took too long and was stopped.")
        self.assertEqual(self.poll(ValueError("x"))["text"], "It could not be started.")


if __name__ == "__main__":
    unittest.main()
