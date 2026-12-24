"""Tests for settings.py: live values, typed and limited by webui/schema.py."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import settings
from webui import schema

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# A small catalogue of its own, so the tests do not move with the real one.
FIELDS = {f["key"]: f for f in (
    schema.F("T_INT", "", "int", default=10, min=1, max=50),
    schema.F("T_FLOAT", "", "float", default="7.5", min=0, max=10),
    schema.F("T_BOOL", "", "bool", default="true"),
    schema.F("T_LIST", "", "list", default="a,b"),
    schema.F("T_SELECT", "", "select", default="low", choices=["low", "high"]),
    schema.F("T_SECRET", "", "secret"),
    schema.F("T_TEXT", "", "text", default="hello"),
    schema.F("T_NO_INT", "", "int"),
    schema.F("T_NO_FLOAT", "", "float"),
    schema.F("T_NO_BOOL", "", "bool"),
    schema.F("T_NO_LIST", "", "list"),
    schema.F("T_NO_TEXT", "", "text"),
)}


class SettingsCase(unittest.TestCase):
    def setUp(self):
        for p in (patch.object(schema, "FIELDS", FIELDS),
                  patch.dict(os.environ, {k: "" for k in FIELDS})):
            p.start()
            self.addCleanup(p.stop)

    def value(self, key, text):
        with patch.dict(os.environ, {key: text}):
            return settings.value(key)

    def value_logged(self, key, text):
        with self.assertLogs("settings", "ERROR") as logged:
            out = self.value(key, text)
        return out, "\n".join(logged.output)


class DefaultTests(SettingsCase):
    def test_empty_means_the_default_of_that_type(self):
        expected = {"T_INT": 10, "T_FLOAT": 7.5, "T_BOOL": True, "T_LIST": ["a", "b"],
                    "T_SELECT": "low", "T_TEXT": "hello"}
        for key, want in expected.items():
            for text in ("", "   "):
                got = self.value(key, text)
                self.assertEqual(got, want, key)
                self.assertIs(type(got), type(want), key)

    def test_missing_is_like_empty(self):
        env = {k: v for k, v in os.environ.items() if k not in FIELDS}
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(settings.value("T_INT"), 10)
            self.assertFalse(settings.is_set("T_INT"))

    def test_no_default_gives_the_empty_value_of_the_type(self):
        for key, want in (("T_NO_INT", 0), ("T_NO_FLOAT", 0.0), ("T_NO_BOOL", False),
                          ("T_NO_LIST", []), ("T_NO_TEXT", ""), ("T_SECRET", "")):
            got = self.value(key, "")
            self.assertEqual(got, want, key)
            self.assertIs(type(got), type(want), key)

    def test_a_list_default_is_not_shared(self):
        settings.value("T_NO_LIST").append("x")
        settings.value("T_LIST").append("x")
        self.assertEqual(settings.value("T_NO_LIST"), [])
        self.assertEqual(settings.value("T_LIST"), ["a", "b"])

    def test_unknown_name_is_a_programming_error(self):
        with self.assertRaises(KeyError):
            settings.value("T_NOT_THERE")


class ParseTests(SettingsCase):
    def test_numbers_are_clamped(self):
        for text, want in (("0", 1), ("-9", 1), ("1", 1), ("50", 50), ("51", 50), (" 20 ", 20)):
            self.assertEqual(self.value("T_INT", text), want, text)
        self.assertEqual(self.value("T_FLOAT", "99.5"), 10)
        self.assertEqual(self.value("T_FLOAT", "-1"), 0)

    def test_wrong_text_gives_the_default_and_one_error(self):
        for key, text, want in (("T_INT", "ten", 10), ("T_INT", "7.5", 10), ("T_FLOAT", "x", 7.5),
                                ("T_FLOAT", "nan", 7.5), ("T_FLOAT", "inf", 7.5),
                                ("T_BOOL", "yes", True), ("T_SELECT", "medium", "low")):
            got, text_logged = self.value_logged(key, text)
            self.assertEqual(got, want, (key, text))
            self.assertIn(key, text_logged)

    def test_bool_in_any_case(self):
        for text, want in (("TRUE", True), ("False", False), ("false", False)):
            self.assertIs(self.value("T_BOOL", text), want)

    def test_list_drops_an_inline_comment(self):
        self.assertEqual(self.value("T_LIST", "one, two ,,three  # a, comment"), ["one", "two", "three"])
        self.assertEqual(self.value("T_LIST", "a#b,c"), ["a#b", "c"])

    def test_secrets_never_reach_the_log(self):
        def refuse(field, text):
            if text:
                raise ValueError("does not fit")

        with patch.object(settings, "_parse", side_effect=refuse):
            _, logged = self.value_logged("T_SECRET", "hunter2-invented")
        self.assertNotIn("hunter2", logged)
        self.assertIn("(hidden)", logged)


class LiveTests(SettingsCase):
    def test_a_change_is_seen_without_a_reload(self):
        self.assertEqual(settings.value("T_INT"), 10)
        with patch.dict(os.environ, {"T_INT": "20"}):
            self.assertEqual(settings.value("T_INT"), 20)
            os.environ["T_INT"] = "30"
            self.assertEqual(settings.value("T_INT"), 30)
        self.assertEqual(settings.value("T_INT"), 10)

    def test_is_set(self):
        self.assertFalse(settings.is_set("T_TEXT"))
        with patch.dict(os.environ, {"T_TEXT": "  "}):
            self.assertFalse(settings.is_set("T_TEXT"))
        with patch.dict(os.environ, {"T_TEXT": "hello"}):
            self.assertTrue(settings.is_set("T_TEXT"))


class RealCatalogueTests(unittest.TestCase):
    """The project's own settings must all be readable through value()."""

    def test_every_default_fits_its_own_type_and_limits(self):
        with patch.dict(os.environ, {k: "" for k in schema.FIELDS}):
            for key in schema.FIELDS:
                with self.assertNoLogs("settings", "ERROR"):
                    settings.value(key)

    def test_importing_it_applies_the_page_settings(self):
        with tempfile.TemporaryDirectory() as folder:
            with open(os.path.join(folder, "gui_settings.json"), "w", encoding="utf-8") as f:
                json.dump({"RUN_INTERVAL_MINUTES": "33"}, f)
            env = {k: v for k, v in os.environ.items()
                   if k not in ("_CASCADE_ENV_BASE", "CONFIG_OVERRIDES_PATH")}
            env.update(DB_PATH=os.path.join(folder, "x.db"), RUN_INTERVAL_MINUTES="15")
            out = subprocess.run([sys.executable, "-c",
                                  "import settings; print(settings.value('RUN_INTERVAL_MINUTES'))"],
                                 cwd=ROOT, env=env, capture_output=True, text=True)
        self.assertEqual(out.stdout.strip(), "33", out.stderr)


class DryRunFlagTests(unittest.TestCase):
    """`docker exec cascade-media python X.py --dry-run` has to be dry, whatever is saved in the page."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = os.path.join(folder.name, "x.db")
        with open(os.path.join(folder.name, "gui_settings.json"), "w", encoding="utf-8") as f:
            json.dump({"DRY_RUN": "false"}, f)
        self.env = {k: v for k, v in os.environ.items()
                    if k not in schema.FIELDS and k not in ("_CASCADE_ENV_BASE", "CONFIG_OVERRIDES_PATH")}
        self.env.update(DB_PATH=self.path, DRY_RUN="false")

    def run_(self, *args):
        out = subprocess.run([sys.executable, *args], cwd=ROOT, env=self.env, text=True,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.assertEqual(out.returncode, 0, out.stdout)
        return out.stdout

    def test_it_beats_the_value_saved_in_the_page(self):
        code = ("import media_automation as m, trakt_discovery as t, favorites as f, settings; "
                "print(m.DRY_RUN, t.DRY_RUN, f.is_dry_run(), settings.value('DRY_RUN'))")
        self.env["FAVORITES_DRY_RUN"] = "false"
        self.assertEqual(self.run_("-c", code).strip(), "False False False False")
        self.assertEqual(self.run_("-c", code, "discover", "--dry-run").strip(), "True True True True")

    def test_the_scripts_do_not_take_it_for_a_command(self):
        for args in (("--dry-run", "list"), ("list", "--dry-run")):
            self.assertIn("No processed series", self.run_("media_automation.py", *args))
        for args in (("--dry-run", "status"), ("status", "--dry-run")):
            self.assertIn("No favorites have been processed", self.run_("favorites.py", *args))

    def test_discovery_does_not_take_it_for_a_command(self):
        import trakt_discovery
        for argv, command in ((["--dry-run"], "cmd_discover"), (["discover", "--dry-run"], "cmd_discover"),
                              (["--dry-run", "status"], "cmd_status")):
            with patch.object(sys, "argv", ["trakt_discovery.py", *argv]), \
                 patch.object(trakt_discovery, "DB_PATH", self.path), \
                 patch.object(trakt_discovery, "cmd_discover", return_value=0) as discover, \
                 patch.object(trakt_discovery, "cmd_status") as status, \
                 patch.object(trakt_discovery.os, "umask"):
                try:
                    trakt_discovery.main()
                except SystemExit as e:
                    self.assertIn(e.code, (0, None))
            called = {"cmd_discover": discover.called, "cmd_status": status.called}
            self.assertEqual([k for k, v in called.items() if v], [command], argv)


if __name__ == "__main__":
    unittest.main()
