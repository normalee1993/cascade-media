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
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from webui import overlay, schema, server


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
        server._restart_pending[0] = False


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


class ServerTest(_Isolated):
    def setUp(self):
        super().setUp()
        self.httpd = server._Server(("127.0.0.1", 0), server.Handler)
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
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

    def test_requires_password_everywhere(self):
        for path in ("/", "/api/config", "/app.js", "/logo.svg"):
            self.assertEqual(self.request(path, password=None)[0], 401, path)
            self.assertEqual(self.request(path, password="wrong")[0], 401, path)
        self.assertEqual(self.request("/api/config", body={"set": {}}, password="wrong")[0], 401)

    def test_serves_page_and_assets(self):
        for path in ("/", "/app.js", "/app.css", "/themes.css", "/logo.svg"):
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


if __name__ == "__main__":
    unittest.main()
