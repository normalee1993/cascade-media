"""Tests for the settings page as a whole: which setting stands where, which
files belong to it, and the page itself in a stub browser.

The page test needs node. GitHub's runners have it; where it is missing the test
is skipped, and tests/webui_fixtures.py says how to run it in a container.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import settings
import version
from tests.webui_fixtures import STATIC, container, read, scripts
from webui import panels, schema, server

NODE = shutil.which("node") or shutil.which("nodejs")

# docs/roadmap/v1.15.0-settings-page.md, "Groups and pages": (group, page) -> visible, advanced.
# A later release adds its settings here.
PAGES = {
    ("overview", "overview"): ("", ""),
    ("picked", "discovery"): (
        "TRAKT_DISCOVERY_ENABLED TRAKT_DISCOVERY_TIME TRAKT_DISCOVERY_TZ TRAKT_LISTS TRAKT_DISCOVER_SHOWS "
        "TRAKT_DISCOVER_MOVIES TRAKT_MAX_REQUESTS_PER_CYCLE TRAKT_MAX_SHOW_REQUESTS TRAKT_MAX_MOVIE_REQUESTS",
        "TRAKT_ITEMS_PER_LIST TRAKT_SEERR_RECHECK_DAYS TRAKT_CROSS_LIST_PRIORITY TRAKT_CROSS_LIST_SOURCES "
        "TRAKT_CROSS_LIST_TARGETS"),
    ("picked", "filters"): (
        "TRAKT_MIN_RATING TRAKT_MIN_VOTES AI_MIN_RATING AI_MIN_VOTES TRAKT_YEARS TRAKT_LANGUAGES TRAKT_GENRES "
        "TRAKT_EXCLUDE_GENRES FILTER_CONTENT_RATINGS FILTER_EXCLUDE_CONTENT_RATINGS",
        "TRAKT_PREMIUM_BYPASS_ENABLED TRAKT_PREMIUM_BYPASS_MIN_RATING TRAKT_PREMIUM_BYPASS_LISTS "
        "TRAKT_PREMIUM_BYPASS_FILTERS"),
    ("picked", "tmdb"): (
        "TMDB_API_KEY TMDB_ORIGINAL_LANGUAGE TMDB_MAX_EPISODES TMDB_MAX_SEASONS TMDB_ALLOWED_SHOW_STATUS "
        "TMDB_EXCLUDE_SHOW_TYPES TMDB_DISALLOWED_PROVIDERS TMDB_PROVIDER_REGION TMDB_ALLOWED_NETWORKS "
        "TMDB_DISALLOWED_NETWORKS", ""),
    ("picked", "ai"): ("GEMINI_API_KEY AI_MODEL AI_WEB_SEARCH",
                       "AI_TIMEOUT_SECONDS AI_HISTORY_ITEMS AI_SUGGESTIONS_MULTIPLIER"),
    ("picked", "taste"): ("AI_PROFILE AI_PROFILE_HALF_LIFE_DAYS", ""),
    ("stays", "cascade"): ("NEW_SHOW_FIRST_EPISODES NEW_SHOW_LAST_EPISODE NEW_SHOW_PREVIEWS NEW_SHOW_REST_TRIGGER "
                           "NEW_SHOW_REST_PRIORITY WATCH_THRESHOLD INPROGRESS_BOOST_WINDOW_DAYS",
                           "NEW_SERIES_LOOKBACK_HOURS"),
    ("stays", "downloads"): ("QUEUE_GUARD AUTO_IMPORT_BLOCKED", ""),
    ("stays", "estimator"): ("", ""),
    ("stays", "favorites"): (
        "FAVORITES_ENABLED FAVORITES_DRY_RUN FAVORITES_TAG_SERIES KEEP_MODE "
        "KEEP_STAR_THRESHOLD FAVORITES_FROM_PROFILE FAVORITES_TO_PROFILE KEEP_MANAGE_PROFILES FAVORITES_SAB_PRIORITY",
        "FAVORITES_TAG FAVORITES_CHECK_INTERVAL_SECONDS"),
    ("household", "people"): ("AI_PROFILE_JELLYFIN_USER",
                              "JELLYFIN_USER_IDS FAVORITES_JELLYFIN_USER_IDS HISTORY_USERS"),
    ("system", "connections"): (
        "SONARR_URL SONARR_API_KEY RADARR_URL RADARR_API_KEY JELLYFIN_URL JELLYFIN_API_KEY "
        "SEERR_URL SEERR_API_KEY SABNZBD_URL SABNZBD_API_KEY MAINTAINERR_URL", "SEERR_USER_ID"),
    ("system", "trakt"): ("TRAKT_CLIENT_ID TRAKT_CLIENT_SECRET", ""),
    ("system", "scheduler"): (
        "DRY_RUN RUN_INTERVAL_MINUTES PLAYBACK_CHECK_INTERVAL RUN_CATCHUP_ON_START WEBHOOK_SECRET LOG_LEVEL",
        "SCRIPT_TIMEOUT_MINUTES TRAKT_SCRIPT_TIMEOUT MAX_WEBHOOK_CONNECTIONS MAX_PENDING_WEBHOOKS "
        "WEBHOOK_PORT WEBUI_PORT"),
    ("system", "alerts"): (
        "ALERT_WEBHOOK_URL ALERT_EMAIL_TO ALERT_EMAIL_FROM ALERT_EMAIL_SUBJECT_PREFIX SMTP_HOST SMTP_PORT SMTP_USER "
        "SMTP_PASS SMTP_USE_TLS", ""),
}
LIMIT = 12
MANY_FIELDS = {"connections"}  # a first setup needs all of them
CHOICES = {"select", "mode", "bool"}

TRAKT_NOTICE = "Cascade Media uses Trakt but is not endorsed or certified by Trakt"
TMDB_NOTICE = "This product uses the TMDB API but is not endorsed or certified by TMDB."


def panel_modules():
    return {module.__name__.rsplit(".", 1)[1] for module in panels.MODULES}


def rules(field):
    found = field.get("show_if") or []
    return found if isinstance(found, list) else [found]


class WhereSettingsStand(unittest.TestCase):
    maxDiff = None

    def setUp(self):
        self.pages = {section["id"]: section for section in schema.SECTIONS}

    def test_every_page_and_its_group(self):
        groups = [group["id"] for group in schema.GROUPS]
        self.assertEqual(len(groups), len(set(groups)))
        for section in schema.SECTIONS:
            self.assertIn(section["nav"], groups, section["id"])
            self.assertTrue(section["title"].strip() and section["intro"].strip(), section["id"])
        placed = [(s["nav"], s["id"]) for s in schema.SECTIONS if s["fields"] or s.get("panels")]
        self.assertEqual(sorted(placed), sorted(PAGES))
        # The menu keeps the order of the groups.
        self.assertEqual([groups.index(nav) for nav, _ in placed], sorted(groups.index(nav) for nav, _ in placed))

    def test_every_setting_is_on_one_page_and_on_the_right_one(self):
        placed = [field["key"] for section in schema.SECTIONS for field in section["fields"]]
        self.assertEqual({key for key in placed if placed.count(key) > 1}, set())
        self.assertEqual(set(placed), set(schema.FIELDS))
        for (_, page), (visible, advanced) in PAGES.items():
            self.assertEqual({field["key"] for field in self.pages[page]["fields"]},
                             set((visible + " " + advanced).split()), page)

    def test_what_hides_under_advanced(self):
        for (_, page), (visible, _) in PAGES.items():
            shown = {f["key"] for f in self.pages[page]["fields"] if not f.get("advanced") and not f.get("readonly")}
            self.assertEqual(shown, set(visible.split()), page)

    def test_pages_stay_small(self):
        for section in schema.SECTIONS:
            shown = [f["key"] for f in section["fields"]
                     if not (f.get("advanced") or f.get("readonly") or f.get("show_if"))]
            if section["id"] not in MANY_FIELDS:
                self.assertLessEqual(len(shown), LIMIT, f"{section['id']}: move something to Advanced")

    def test_dry_run_comes_first(self):
        self.assertEqual(self.pages["scheduler"]["fields"][0]["key"], "DRY_RUN")

    def test_headings_inside_a_page(self):
        found = []
        for field in self.pages["favorites"]["fields"]:
            if not field.get("advanced") and (not found or found[-1][0] != field.get("group")):
                found.append((field.get("group"), []))
            if not field.get("advanced"):
                found[-1][1].append(field["key"])
        self.assertEqual([name for name, _ in found], ["Hearts", "Stars and removed hearts", "Film quality"])
        self.assertEqual(set(found[1][1]), {"KEEP_MODE", "KEEP_STAR_THRESHOLD"})


class FieldRules(unittest.TestCase):
    def test_only_a_choice_may_show_or_hide_another_field(self):
        for key, field in schema.FIELDS.items():
            for rule in rules(field):
                self.assertTrue(rule, key)
                for other, values in rule.items():
                    control = schema.FIELDS[other]
                    self.assertNotEqual(other, key)
                    self.assertIn(control["type"], CHOICES, f"{key} depends on {other}")
                    self.assertIsInstance(values, list, key)
                    for value in values:
                        self.assertIsNone(schema.validate(control, value), f"{key}: {other} is never {value!r}")

    def test_the_stars_have_three_states(self):
        field = schema.FIELDS["KEEP_MODE"]
        self.assertEqual((field["type"], field["default"]), ("mode", "off"))
        for value in ("off", "dry-run", "on", "", " Dry-Run ", "ON"):
            self.assertIsNone(schema.validate(field, schema.normalize(field, value)), value)
        self.assertEqual(schema.normalize(field, " Dry-Run "), "dry-run")
        for value in ("true", "log", "dry run", "yes"):
            self.assertIsNotNone(schema.validate(field, schema.normalize(field, value)), value)

    def test_the_program_reads_the_three_states(self):
        for text, value in (("off", "off"), ("dry-run", "dry-run"), ("on", "on"), ("", "off")):
            with patch.dict(os.environ, {"KEEP_MODE": text}):
                self.assertEqual(settings.value("KEEP_MODE"), value)
        with patch.dict(os.environ, {"KEEP_MODE": "maybe"}), self.assertLogs("settings", "ERROR"):
            self.assertEqual(settings.value("KEEP_MODE"), "off")

    def test_words_for_choices(self):
        for key, field in schema.FIELDS.items():
            self.assertLessEqual(set(field.get("labels", {})), set(field.get("choices", [])), key)

    def test_people_are_chosen_by_name(self):
        """The page offers names, so no text may send anybody away to look for an ID first."""
        for key in ("JELLYFIN_USER_IDS", "FAVORITES_JELLYFIN_USER_IDS", "HISTORY_USERS"):
            self.assertIn("by name", schema.FIELDS[key]["help"], key)
            self.assertNotIn("UUID", schema.FIELDS[key]["help"], key)

    def test_the_old_pages_say_where_the_people_went(self):
        """A new container starts under Connections, and JELLYFIN_USER_IDS is required but no longer there."""
        pages = {section["id"]: section for section in schema.SECTIONS}
        for page in ("taste", "favorites", "connections"):
            self.assertIn(f"under {pages['people']['title']}", pages[page]["intro"], page)
        self.assertIn("unlocks seasons", pages["connections"]["intro"])
        self.assertTrue(schema.FIELDS["JELLYFIN_USER_IDS"]["required"])

    def test_a_list_of_names_comes_from_a_route(self):
        named = {key: field["suggest_from"] for key, field in schema.FIELDS.items() if field.get("suggest_from")}
        for key, path in named.items():
            self.assertIn(path, server.GET_ROUTES, key)
        self.assertEqual(named.get("FAVORITES_JELLYFIN_USER_IDS"), "/api/lookup/people")
        self.assertEqual({named.get("FAVORITES_FROM_PROFILE"), named.get("FAVORITES_TO_PROFILE")},
                         {"/api/lookup/profiles"})


class RulesOverSeveralSettings(unittest.TestCase):
    """The tag that keeps a title must not be the one that lets it go."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = folder.name

    def saved(self):
        try:
            with open(os.path.join(self.folder, "gui_settings.json"), encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            return {}

    def test_refused_and_nothing_is_saved(self):
        with container(self.folder) as page:
            code, data = page.ask("/api/config", {"set": {"FAVORITES_TAG": "leave-early", "TRAKT_MIN_RATING": "8"}})
        self.assertEqual(code, 400)
        self.assertEqual(list(data["errors"]), ["FAVORITES_TAG"])
        self.assertTrue(data["errors"]["FAVORITES_TAG"].strip())
        self.assertEqual(self.saved(), {})

    def test_another_word_is_fine(self):
        with container(self.folder) as page:
            page.save(FAVORITES_TAG="stays-here")
        self.assertEqual(self.saved(), {"FAVORITES_TAG": "stays-here"})

    def test_a_fault_in_the_env_file_does_not_block_other_settings(self):
        with container(self.folder, {"FAVORITES_TAG": "leave-early"}) as page:
            page.save(TRAKT_MIN_RATING="8")
        self.assertEqual(self.saved(), {"TRAKT_MIN_RATING": "8"})


class WhatThePageIsTold(unittest.TestCase):
    def test_config(self):
        with tempfile.TemporaryDirectory() as folder, container(folder) as page:
            config = page.config()
        self.assertEqual(config["version"], version.VERSION)
        self.assertEqual(config["waiting"], [])
        shown = [section["id"] for section in config["sections"]]
        self.assertEqual(sorted(shown), sorted(page for _, page in PAGES))
        for section in config["sections"]:
            self.assertTrue(section["fields"] or section["panels"], f"{section['id']} is empty")
            for name in ("nav", "title", "intro"):
                self.assertTrue(section[name], section["id"])
        groups = [g["id"] if isinstance(g, dict) else g[0] for g in config["groups"]]
        self.assertEqual(groups, ["overview", "picked", "stays", "household", "system"])
        self.assertLessEqual({part["page"] for part in config["features"]}, set(shown))


class Files(unittest.TestCase):
    """The list of files is written by hand, so that no request can name another one."""

    def setUp(self):
        self.files = sorted(os.path.relpath(os.path.join(folder, name), STATIC).replace(os.sep, "/")
                            for folder, _, names in os.walk(STATIC) for name in names)
        self.scripts = [name for name in self.files if name.endswith(".js")]
        self.index = read("index.html")

    def code(self):
        return {name: read(name) for name in self.scripts}

    def test_static_list_matches(self):
        listed = [name if name.startswith("js/") else f"js/{name}" for name in server.JS_FILES]
        self.assertEqual(sorted(listed), self.scripts, "JS_FILES and the files in webui/static disagree")
        self.assertEqual(scripts(), listed, "index.html loads other scripts, or in another order")
        self.assertEqual((listed[0], listed[-1]), ("js/core.js", "js/main.js"))
        served = {path.lstrip("/") or "index.html" for path in server.STATIC_FILES}
        self.assertEqual(sorted(served), self.files, "STATIC_FILES and the files in webui/static disagree")

    def test_every_file_is_sent_with_its_type(self):
        types = {"js": "application/javascript", "css": "text/css", "svg": "image/svg+xml", "png": "image/png",
                 "html": "text/html"}
        with tempfile.TemporaryDirectory() as folder, container(folder) as page:
            for path in server.STATIC_FILES:
                code, headers, body = page.raw(path)
                name = path.lstrip("/") or "index.html"
                self.assertEqual(code, 200, path)
                self.assertEqual(headers.get_content_type(), types[name.rsplit(".", 1)[1]], path)
                with open(os.path.join(STATIC, name), "rb") as f:
                    self.assertEqual(body, f.read(), path)
            for path in ("/app.js", "/../server.py", "/js/../../server.py", "/js/", "/js/panels/none.js", "/js%2fcore.js"):
                self.assertEqual(page.raw(path)[0], 404, path)

    def test_what_the_page_refers_to_is_there(self):
        wanted = re.findall(r'(?:src|href)="([^"#]+)"', self.index)
        wanted += re.findall(r"""url\(\s*["']?([^"')]+)""", read("app.css"))
        self.assertTrue(wanted)
        for name in wanted:
            self.assertIn("/" + name.lstrip("/"), server.STATIC_FILES)

    def test_panels_have_two_halves(self):
        """The name in schema.py, the Python file and App.panel("...") in the script."""
        named = [name for s in schema.SECTIONS for name in [*s.get("panels", []), *s.get("panels_after", [])]]
        self.assertEqual(len(named), len(set(named)))
        self.assertEqual({s["id"]: s["panels"] for s in schema.SECTIONS if s.get("panels")},
                         {"overview": ["status"], "favorites": ["keep"], "estimator": ["estimator"], "trakt": ["trakt"],
                          "cascade": ["shows"], "downloads": ["queue"], "people": ["people"]})
        drawn = [name for code in self.code().values() for name in re.findall(r"""App\.panel\(\s*["']([^"']+)""", code)]
        self.assertEqual(sorted(drawn), sorted(named))
        self.assertLessEqual(set(named), panel_modules())

    def test_scripts_ask_only_for_routes_that_exist(self):
        asked = {path for code in self.code().values() for path in re.findall(r"""["'`](/api/[a-z/-]+)""", code)}
        self.assertIn("/api/config", asked)
        routes = server.GET_ROUTES.keys() | server.POST_ROUTES.keys()
        for path in asked:  # "/api/lookup/" + the name of the list
            self.assertTrue(path in routes or path.endswith("/") and any(r.startswith(path) for r in routes), path)

    def test_nothing_the_browser_would_refuse(self):
        """The Content-Security-Policy blocks these without a word on the page."""
        self.assertNotRegex(self.index, r"(?is)<style|\sstyle\s*=|\son[a-z]+\s*=|javascript:")
        for tag in re.findall(r"(?is)<script\b.*?</script>", self.index):
            self.assertRegex(tag, r'(?is)^<script\b[^>]*\bsrc="[^"]+"[^>]*>\s*</script>$')
        for text, what in ((self.index, "index.html"), (read("app.css"), "app.css")):
            self.assertNotRegex(text, r"""(?i)(src|href)="(https?:)?//|url\(\s*["']?(https?:|//|data:)|@import""", what)
        traps = (r"\.(inner|outer)HTML\b", r"\binsertAdjacentHTML\b", r"\bdocument\.write", r"\bcssText\b",
                 r"""setAttribute\(\s*["'](style|on)""", r"\beval\s*\(", r"\bnew Function\b", r"\bimport\s*\(",
                 r"""\bset(Timeout|Interval)\(\s*["'`]""", r"""(fetch|api|\bsrc\s*=)\s*\(?\s*["'`](https?:)?//""",
                 r"\bDOMParser\b", r"createContextualFragment")
        for name, code in self.code().items():
            code = re.sub(r"(?m)^\s*//.*$", "", code)
            for trap in traps:
                self.assertNotRegex(code, trap, name)

    def test_no_window_that_a_browser_can_suppress(self):
        self.assertRegex(self.index + "".join(self.code().values()), r"""<dialog|["']dialog["']""")
        for name, code in self.code().items():
            self.assertNotRegex(code, r"window\.(confirm|alert|prompt)\(", name)
            self.assertNotRegex(code, r"\bdebugger\b", name)

    def test_the_two_notices(self):
        text = re.sub(r"\s+", " ", self.index + "".join(self.code().values()))
        self.assertIn(TRAKT_NOTICE, text)
        self.assertIn(TMDB_NOTICE, text)

    def test_what_a_phone_needs(self):
        """How it looks can't be tested here; that nobody dropped these can."""
        css = re.sub(r"\s+", " ", read("app.css"))
        for needed in ("safe-area-inset-bottom", "pointer: coarse", "max-width: 820px", "max-width: 620px",
                       "font-size: 16px", "44px"):
            self.assertIn(needed, css.replace("pointer:coarse", "pointer: coarse"))
        # The save bar is at the bottom of a long page, so its answer must not stay behind at the top of it.
        flash = re.search(r"#flash \{([^}]*)\}", css)
        self.assertTrue(flash and "position: sticky" in flash[1] and "background: var(--bg)" in flash[1], flash)
        self.assertRegex(self.index, r'<meta name="viewport" content="[^"]*width=device-width')
        self.assertNotRegex(self.index, r"user-scalable|maximum-scale")  # people must be able to zoom


@unittest.skipUnless(NODE, "needs node")
class InAStubBrowser(unittest.TestCase):
    """tests/js/smoke.js opens every page with empty, demo, live and failing answers."""

    def test_the_page(self):
        made = subprocess.run([sys.executable, os.path.join(ROOT, "tests", "webui_fixtures.py"), "--page"],
                              capture_output=True, text=True, encoding="utf-8", cwd=ROOT, timeout=60)
        self.assertEqual(made.returncode, 0, made.stderr[-3000:])
        ran = subprocess.run([NODE, "-"], input=made.stdout, capture_output=True, text=True, encoding="utf-8", timeout=60)
        self.assertEqual(ran.returncode, 0, (ran.stdout + ran.stderr)[-6000:])
        self.assertRegex(ran.stdout, r"\d+ checks, all good")


if __name__ == "__main__":
    unittest.main()
