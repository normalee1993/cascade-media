"""Favorites job (v1.12.0): a Jellyfin heart upgrades a movie and protects a title.

Covers the behaviour the feature was specified with: a favorited movie on the
"from" profile is moved to the "to" profile, tagged, monitored and searched
exactly once; anything else is only tagged; a hearted show (or one of its
seasons/episodes) tags the whole series; nothing is ever downgraded; a dry run
changes nothing and writes no DB state; and the resulting download's SABnzbd
priority is raised once Radarr grabs it.
"""

import os
import sqlite3
import sys
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import alerts  # noqa: E402
import db  # noqa: E402
import favorites  # noqa: E402
import media_automation  # noqa: E402
import scheduler  # noqa: E402
import trakt_discovery  # noqa: E402

AUTO, REMUX, OTHER = 10, 9, 4
USER = "a1b2c3d4e5f60718293a4b5c6d7e8f90"
USER2 = "0f1e2d3c4b5a69788796a5b4c3d2e1f0"


def _jf_movie(name, tmdb, jf_id=None):
    return {"Name": name, "Id": jf_id or f"jf{tmdb}", "Type": "Movie",
            "ProviderIds": {"Tmdb": str(tmdb)} if tmdb else {}}


def _jf_series(name, tvdb, jf_id=None):
    return {"Name": name, "Id": jf_id or f"jfs{tvdb}", "Type": "Series",
            "ProviderIds": {"Tvdb": str(tvdb)} if tvdb else {}}


class FakeStack:
    """In-memory Radarr + Sonarr + Jellyfin + SABnzbd behind media_automation's helpers."""

    def __init__(self):
        self.profiles = [{"id": AUTO, "name": "Auto - WEB 2160p"},
                         {"id": REMUX, "name": "Remux + WEB 1080p/2160p"},
                         {"id": OTHER, "name": "Something Else"}]
        self.radarr_tags = [{"id": 4, "label": "3-cascade-media"}]
        self.sonarr_tags = [{"id": 4, "label": "3-cascade-media"}]
        self.movies = {}      # radarr id -> movie
        self.shows = {}       # sonarr id -> series
        self.queue = []       # radarr queue records
        self.sab = []         # sabnzbd slots
        self.sab_set = []     # (nzo_id, priority)
        self.favs = {}        # user id -> list of jellyfin items
        self.jf_items = {}    # jellyfin id -> item (for Ids= lookups)
        self.names = {USER: "HomeUser", USER2: "OtherUser"}
        self.writes = []      # (app, verb, endpoint, data)
        self.fail = set()     # endpoints/keys that raise
        self.editor_noop = False

    def add_movie(self, radarr_id, title, tmdb, profile, tags=(), monitored=False):
        self.movies[radarr_id] = {"id": radarr_id, "title": title, "year": 2025, "tmdbId": tmdb,
                                  "qualityProfileId": profile, "tags": list(tags),
                                  "monitored": monitored, "hasFile": True}

    def add_show(self, sonarr_id, title, tvdb, tags=()):
        self.shows[sonarr_id] = {"id": sonarr_id, "title": title, "tvdbId": tvdb,
                                 "tags": list(tags), "qualityProfileId": 1, "monitored": True}

    # ---- Radarr
    def radarr_get(self, endpoint, session=None):
        if "radarr" in self.fail:
            raise RuntimeError("radarr down")
        if endpoint == "/qualityprofile":
            return list(self.profiles)
        if endpoint == "/tag":
            return list(self.radarr_tags)
        if endpoint.startswith("/movie?tmdbId="):
            tmdb = int(endpoint.split("=")[1])
            return [dict(m) for m in self.movies.values() if m["tmdbId"] == tmdb]
        if endpoint.startswith("/movie/"):
            return dict(self.movies[int(endpoint.split("/")[2])])
        if endpoint.startswith("/queue"):
            return {"records": list(self.queue)}
        raise AssertionError(f"unexpected radarr GET {endpoint}")

    def radarr_put(self, endpoint, data, session=None):
        self.writes.append(("radarr", "put", endpoint, data))
        if endpoint == "/movie/editor":
            if "editor" in self.fail:
                raise RuntimeError("editor failed")
            changed = []
            for movie_id in data["movieIds"]:
                movie = self.movies[movie_id]
                if not self.editor_noop:
                    if "qualityProfileId" in data:
                        movie["qualityProfileId"] = data["qualityProfileId"]
                    if "monitored" in data:
                        movie["monitored"] = data["monitored"]
                    if data.get("applyTags") == "add":
                        movie["tags"] = sorted(set(movie["tags"]) | set(data.get("tags", [])))
                changed.append(dict(movie))
            return changed
        raise AssertionError(f"unexpected radarr PUT {endpoint}")

    def radarr_post(self, endpoint, data, session=None):
        self.writes.append(("radarr", "post", endpoint, data))
        if endpoint == "/tag":
            tag = {"id": 50 + len(self.radarr_tags), "label": data["label"]}
            self.radarr_tags.append(tag)
            return tag
        if endpoint == "/command":
            if "search" in self.fail:
                raise RuntimeError("command failed")
            return {"id": 1, "name": data["name"]}
        raise AssertionError(f"unexpected radarr POST {endpoint}")

    # ---- Sonarr
    def sonarr_get(self, endpoint, session=None):
        if endpoint == "/tag":
            return list(self.sonarr_tags)
        if endpoint.startswith("/series?tvdbId="):
            tvdb = int(endpoint.split("=")[1])
            return [dict(s) for s in self.shows.values() if s["tvdbId"] == tvdb]
        if endpoint.startswith("/series/"):
            return dict(self.shows[int(endpoint.split("/")[2])])
        raise AssertionError(f"unexpected sonarr GET {endpoint}")

    def sonarr_put(self, endpoint, data, session=None):
        self.writes.append(("sonarr", "put", endpoint, data))
        if endpoint == "/series/editor":
            for series_id in data["seriesIds"]:
                show = self.shows[series_id]
                show["tags"] = sorted(set(show["tags"]) | set(data.get("tags", [])))
            return [dict(self.shows[i]) for i in data["seriesIds"]]
        raise AssertionError(f"unexpected sonarr PUT {endpoint}")

    def sonarr_post(self, endpoint, data, session=None):
        self.writes.append(("sonarr", "post", endpoint, data))
        if endpoint == "/tag":
            tag = {"id": 70 + len(self.sonarr_tags), "label": data["label"]}
            self.sonarr_tags.append(tag)
            return tag
        raise AssertionError(f"unexpected sonarr POST {endpoint}")

    # ---- Jellyfin
    def jellyfin_get(self, endpoint, params=None, session=None):
        params = params or {}
        parts = endpoint.strip("/").split("/")
        user_id = parts[1]
        if len(parts) == 2:
            return {"Name": self.names.get(user_id, user_id), "Id": user_id}
        if ("jf", user_id) in self.fail:
            raise RuntimeError("401 Unauthorized")
        if "Ids" in params:
            return {"Items": [self.jf_items[i] for i in params["Ids"].split(",") if i in self.jf_items]}
        assert params.get("IsFavorite") == "true"
        return {"Items": list(self.favs.get(user_id, []))}

    # ---- SABnzbd
    def sabnzbd_get_queue(self, session=None):
        return list(self.sab)

    def sabnzbd_set_priority(self, nzo_id, priority, session=None):
        self.sab_set.append((nzo_id, priority))
        return True

    def writes_to(self, app):
        return [w for w in self.writes if w[0] == app]


class FavoritesTestCase(unittest.TestCase):
    """Wires a FakeStack + a fresh in-memory DB and turns the job on, live."""

    dry_run = False

    def setUp(self):
        self.stack = FakeStack()
        self.conn = sqlite3.connect(":memory:")
        self.alerts = MagicMock()
        favorites.reset_state()
        patches = [
            patch.object(media_automation, name, getattr(self.stack, name))
            for name in ("radarr_get", "radarr_put", "radarr_post", "sonarr_get", "sonarr_put",
                         "sonarr_post", "jellyfin_get", "sabnzbd_get_queue", "sabnzbd_set_priority")
        ] + [
            patch.object(media_automation, "RADARR_URL", "http://radarr:7878"),
            patch.object(media_automation, "RADARR_API_KEY", "rk"),
            patch.object(media_automation, "SABNZBD_API_KEY", "sk"),
            patch.object(media_automation, "DRY_RUN", False),
            patch.object(favorites, "FAVORITES_ENABLED", True),
            patch.object(favorites, "FAVORITES_DRY_RUN", self.dry_run),
            patch.object(favorites, "FAVORITES_FROM_PROFILE", "Auto - WEB 2160p"),
            patch.object(favorites, "FAVORITES_TO_PROFILE", "Remux + WEB 1080p/2160p"),
            patch.object(favorites, "FAVORITES_TAG", "favorites"),
            patch.object(favorites, "FAVORITES_TAG_SERIES", True),
            patch.object(favorites, "FAVORITES_SAB_PRIORITY", "high"),
            patch.object(favorites, "FAVORITES_CHECK_INTERVAL_SECONDS", 45),
            patch.object(favorites, "FAVORITES_JELLYFIN_USER_IDS", [USER]),
            patch.object(alerts, "deliver", lambda subject, message: self.alerts(message, subject=subject)),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        self.addCleanup(self.conn.close)
        self.addCleanup(favorites.reset_state)

    def run_pass(self):
        return favorites.check_favorites(self.conn, force=True)

    def ledger(self):
        try:
            return {(r[0], r[1]): r for r in self.conn.execute(
                "SELECT media_type, ext_id, action, searched_at, priority_state FROM favorite_items")}
        except sqlite3.OperationalError:
            return None  # table was never created

    def tag_id(self, app="radarr"):
        tags = self.stack.radarr_tags if app == "radarr" else self.stack.sonarr_tags
        return next((t["id"] for t in tags if t["label"] == "favorites"), None)


class MovieUpgrade(FavoritesTestCase):
    def test_match_on_auto_profile_is_upgraded_tagged_monitored_and_searched(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO, tags=[4], monitored=False)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]

        summary = self.run_pass()

        movie = self.stack.movies[101]
        self.assertEqual(summary["upgraded"], ["Black Bag"])
        self.assertEqual(movie["qualityProfileId"], REMUX)
        self.assertTrue(movie["monitored"])
        self.assertEqual(movie["tags"], sorted([4, self.tag_id()]))  # existing tag kept
        commands = [w for w in self.stack.writes if w[2] == "/command"]
        self.assertEqual(commands, [("radarr", "post", "/command",
                                     {"name": "MoviesSearch", "movieIds": [101]})])
        row = self.ledger()[("movie", 1233575)]
        self.assertEqual(row[2], "upgraded")
        self.assertIsNotNone(row[3])
        self.assertEqual(row[4], "pending")
        self.alerts.assert_not_called()

    def test_blocked_releases_are_freed_before_the_search(self):
        """An old post does not come back over RSS, so afterwards would be too late."""
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        seen, post, answers = [], favorites.ma.radarr_post, [None, {"id": 1}]

        def free(conn, api, arr_id, wanted=False, session=None):
            seen.append(("free", arr_id, wanted))

        def search(endpoint, *args, **kwargs):
            if endpoint != "/command":
                return post(endpoint, *args, **kwargs)
            seen.append("search")
            return answers.pop(0)
        with patch.object(favorites.queue_guard, "before_search", free), \
                patch.object(favorites.ma, "radarr_post", search):
            self.run_pass()                              # its search fails, and is repeated at once
        self.assertEqual(seen, [("free", 101, True), "search", ("free", 101, False), "search"])

    def test_tag_is_created_when_missing_and_reused_when_present(self):
        self.stack.add_movie(101, "A", 1, AUTO)
        self.stack.add_movie(102, "B", 2, AUTO)
        self.stack.favs[USER] = [_jf_movie("A", 1), _jf_movie("B", 2)]
        self.run_pass()
        creates = [w for w in self.stack.writes if w[2] == "/tag"]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0][3], {"label": "favorites"})

    def test_profiles_are_resolved_by_name_not_id(self):
        self.stack.profiles = [{"id": 77, "name": "auto - web 2160P "},
                               {"id": 88, "name": "Remux  +  WEB 1080p/2160p"}]
        self.stack.add_movie(101, "A", 1, 77)
        self.stack.favs[USER] = [_jf_movie("A", 1)]
        self.run_pass()
        self.assertEqual(self.stack.movies[101]["qualityProfileId"], 88)

    def test_no_match_in_radarr_is_skipped_and_not_recorded(self):
        self.stack.favs[USER] = [_jf_movie("Ghost", 999)]
        with self.assertLogs("favorites", level="INFO") as logs:
            summary = self.run_pass()
        self.assertEqual(summary["unmatched"], ["Ghost"])
        self.assertEqual(self.stack.writes, [])
        self.assertIn(self.ledger(), (None, {}))
        self.assertTrue(any("not in Radarr" in line for line in logs.output))

    def test_no_match_is_not_looked_up_again_until_the_recheck_window(self):
        self.stack.favs[USER] = [_jf_movie("Ghost", 999)]
        self.run_pass()
        with patch.object(media_automation, "radarr_get",
                          side_effect=AssertionError("Radarr must not be called")):
            summary = self.run_pass()
        self.assertEqual(summary["unmatched"], [])

    def test_already_on_remux_is_only_tagged(self):
        self.stack.add_movie(101, "The Mummy", 1304313, REMUX, tags=[3])
        self.stack.favs[USER] = [_jf_movie("The Mummy", 1304313)]
        summary = self.run_pass()
        movie = self.stack.movies[101]
        self.assertEqual(summary["tagged"], ["The Mummy"])
        self.assertEqual(movie["qualityProfileId"], REMUX)
        self.assertIn(self.tag_id(), movie["tags"])
        self.assertFalse([w for w in self.stack.writes if w[2] == "/command"])  # no search
        puts = [w for w in self.stack.writes if w[1] == "put"]
        self.assertEqual(len(puts), 1)
        self.assertNotIn("qualityProfileId", puts[0][3])
        self.assertNotIn("monitored", puts[0][3])
        self.assertEqual(self.ledger()[("movie", 1304313)][2], "tagged")

    def test_movie_on_another_profile_is_tagged_but_never_moved(self):
        self.stack.add_movie(101, "Elsewhere", 5, OTHER)
        self.stack.favs[USER] = [_jf_movie("Elsewhere", 5)]
        self.run_pass()
        self.assertEqual(self.stack.movies[101]["qualityProfileId"], OTHER)
        self.assertIn(self.tag_id(), self.stack.movies[101]["tags"])

    def test_already_processed_is_never_touched_again(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        self.run_pass()
        first = list(self.stack.writes)
        # Someone moves it back by hand; the job must not fight them.
        self.stack.movies[101]["qualityProfileId"] = AUTO
        with patch.object(media_automation, "radarr_put",
                          side_effect=AssertionError("must not write again")):
            summary = self.run_pass()
        self.assertEqual(summary["upgraded"], [])
        self.assertEqual(self.stack.writes, first)
        self.assertEqual(self.stack.movies[101]["qualityProfileId"], AUTO)

    def test_unfavoriting_does_nothing(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        self.run_pass()
        self.stack.favs[USER] = []
        writes = list(self.stack.writes)
        self.run_pass()
        self.assertEqual(self.stack.writes, writes)
        self.assertEqual(self.stack.movies[101]["qualityProfileId"], REMUX)  # never downgraded
        self.assertIn(self.tag_id(), self.stack.movies[101]["tags"])

    def test_same_movie_hearted_by_two_users_is_handled_once(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        self.stack.favs[USER2] = [_jf_movie("Black Bag", 1233575)]
        with patch.object(favorites, "FAVORITES_JELLYFIN_USER_IDS", [USER, USER2]):
            summary = self.run_pass()
        self.assertEqual(summary["upgraded"], ["Black Bag"])
        self.assertEqual(len([w for w in self.stack.writes if w[2] == "/command"]), 1)

    def test_movie_without_tmdb_id_is_skipped(self):
        self.stack.favs[USER] = [_jf_movie("No Id", None)]
        summary = self.run_pass()
        self.assertEqual(self.stack.writes, [])
        self.assertEqual(summary["unmatched"], [])


class FailureHandling(FavoritesTestCase):
    def test_unknown_profile_name_changes_nothing_and_alerts_once(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        with patch.object(favorites, "FAVORITES_TO_PROFILE", "Does Not Exist"):
            self.run_pass()
            self.run_pass()
        self.assertEqual(self.stack.writes, [])
        self.assertEqual(self.stack.movies[101]["qualityProfileId"], AUTO)
        self.assertEqual(self.alerts.call_count, 1)  # deduped across passes
        self.assertIn("Does Not Exist", self.alerts.call_args[0][0])

    def test_unset_profiles_change_nothing(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        with patch.object(favorites, "FAVORITES_FROM_PROFILE", ""):
            self.run_pass()
        self.assertEqual(self.stack.writes, [])

    def test_radarr_write_failure_alerts_records_nothing_and_is_retried(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        self.stack.fail.add("editor")
        summary = self.run_pass()
        self.assertEqual(summary["failed"], ["Black Bag"])
        self.assertNotIn(("movie", 1233575), self.ledger() or {})
        self.assertEqual(self.alerts.call_count, 1)
        # Once Radarr recovers and the back-off has passed, it goes through.
        self.stack.fail.clear()
        favorites._state["unmatched"].clear()
        self.assertEqual(self.run_pass()["upgraded"], ["Black Bag"])

    def test_profile_change_is_verified_not_trusted(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        self.stack.editor_noop = True  # Radarr answers 2xx but changes nothing
        summary = self.run_pass()
        self.assertEqual(summary["failed"], ["Black Bag"])
        self.assertFalse([w for w in self.stack.writes if w[2] == "/command"])
        self.assertNotIn(("movie", 1233575), self.ledger() or {})

    def test_failed_search_is_retried_later(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        self.stack.fail.add("search")
        self.run_pass()
        self.assertEqual(self.stack.movies[101]["qualityProfileId"], REMUX)
        self.assertIsNone(self.ledger()[("movie", 1233575)][3])
        self.stack.fail.clear()
        favorites._state["search_retry"].clear()
        self.run_pass()
        self.assertIsNotNone(self.ledger()[("movie", 1233575)][3])

    def test_one_unreadable_user_does_not_block_the_others(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER2] = [_jf_movie("Black Bag", 1233575)]
        self.stack.fail.add(("jf", USER))
        with patch.object(favorites, "FAVORITES_JELLYFIN_USER_IDS", [USER, USER2]):
            summary = self.run_pass()
        self.assertEqual(summary["upgraded"], ["Black Bag"])

    def test_alert_failure_never_breaks_the_pass(self):
        self.alerts.side_effect = RuntimeError("smtp down")
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        self.stack.fail.add("editor")
        self.assertEqual(self.run_pass()["failed"], ["Black Bag"])

    def test_invalid_tag_name_changes_nothing(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.add_show(7, "Eric", 421652)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575), _jf_series("Eric (2024)", 421652)]
        with patch.object(favorites, "FAVORITES_TAG", "my favs!"):
            self.run_pass()
        self.assertEqual(self.stack.writes, [])


class DryRun(FavoritesTestCase):
    dry_run = True

    def _library(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.add_movie(102, "The Mummy", 1304313, REMUX)
        self.stack.add_show(7, "Eric", 421652)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575), _jf_movie("The Mummy", 1304313),
                                 _jf_series("Eric (2024)", 421652)]

    def test_dry_run_writes_nothing_anywhere(self):
        self._library()
        with self.assertLogs("favorites", level="INFO") as logs:
            summary = self.run_pass()
        self.assertEqual(self.stack.writes, [])            # no Radarr/Sonarr write, no tag created
        self.assertEqual(self.stack.sab_set, [])
        self.assertIsNone(self.ledger())                   # ledger table not even created
        self.assertEqual(summary["would_upgrade"], ["Black Bag"])
        self.assertEqual(sorted(summary["would_tag"]), ["Eric (2024)", "The Mummy"])
        self.assertEqual(self.stack.movies[101]["qualityProfileId"], AUTO)
        text = "\n".join(logs.output)
        self.assertIn("[DRY RUN] Would upgrade 'Black Bag (2025)'", text)
        self.assertIn("'Auto - WEB 2160p' -> 'Remux + WEB 1080p/2160p'", text)

    def test_dry_run_reports_each_title_once_per_process(self):
        self._library()
        self.run_pass()
        with patch.object(media_automation, "radarr_get",
                          side_effect=AssertionError("Radarr must not be called again")):
            summary = self.run_pass()
        self.assertEqual(summary["would_upgrade"], [])

    def test_global_dry_run_wins_over_favorites_flag(self):
        self._library()
        with patch.object(favorites, "FAVORITES_DRY_RUN", False), \
             patch.object(media_automation, "DRY_RUN", True):
            self.run_pass()
        self.assertEqual(self.stack.writes, [])
        self.assertIsNone(self.ledger())

    def test_going_live_after_a_dry_run_acts(self):
        self._library()
        self.run_pass()
        favorites.reset_state()  # a container recreate
        with patch.object(favorites, "FAVORITES_DRY_RUN", False):
            summary = self.run_pass()
        self.assertEqual(summary["upgraded"], ["Black Bag"])


class SeriesTagging(FavoritesTestCase):
    def test_hearted_show_is_tagged_in_sonarr_and_nothing_else_changes(self):
        self.stack.add_show(7, "Eric", 421652, tags=[4])
        self.stack.favs[USER] = [_jf_series("Eric (2024)", 421652)]
        summary = self.run_pass()
        show = self.stack.shows[7]
        self.assertEqual(summary["tagged"], ["Eric (2024)"])
        self.assertEqual(show["tags"], sorted([4, self.tag_id("sonarr")]))
        self.assertEqual(show["qualityProfileId"], 1)
        self.assertEqual(self.stack.writes_to("radarr"), [])
        puts = [w for w in self.stack.writes_to("sonarr") if w[1] == "put"]
        self.assertEqual(puts[0][3], {"seriesIds": [7], "tags": [self.tag_id("sonarr")],
                                      "applyTags": "add"})
        self.assertEqual(self.ledger()[("series", 421652)][2], "tagged")

    def test_hearted_episode_or_season_protects_the_whole_show(self):
        self.stack.add_show(7, "The Last of Us", 392256)
        self.stack.jf_items["jfshow"] = _jf_series("The Last of Us", 392256, jf_id="jfshow")
        self.stack.favs[USER] = [
            {"Name": "Long, Long Time", "Id": "ep3", "Type": "Episode", "SeriesId": "jfshow",
             "SeriesName": "The Last of Us", "ProviderIds": {"Tvdb": "9999999"}},
            {"Name": "Season 2", "Id": "s2", "Type": "Season", "SeriesId": "jfshow",
             "SeriesName": "The Last of Us", "ProviderIds": {}},
        ]
        summary = self.run_pass()
        self.assertEqual(summary["tagged"], ["The Last of Us"])
        self.assertIn(self.tag_id("sonarr"), self.stack.shows[7]["tags"])
        self.assertEqual(len([w for w in self.stack.writes_to("sonarr") if w[1] == "put"]), 1)

    def test_show_not_in_sonarr_is_skipped(self):
        self.stack.favs[USER] = [_jf_series("Unknown", 5)]
        self.assertEqual(self.run_pass()["unmatched"], ["Unknown"])
        self.assertEqual(self.stack.writes, [])

    def test_series_tagging_can_be_turned_off(self):
        self.stack.add_show(7, "Eric", 421652)
        self.stack.favs[USER] = [_jf_series("Eric (2024)", 421652)]
        with patch.object(favorites, "FAVORITES_TAG_SERIES", False):
            self.run_pass()
        self.assertEqual(self.stack.writes, [])

    def test_already_tagged_show_is_recorded_without_a_write(self):
        self.stack.sonarr_tags.append({"id": 9, "label": "favorites"})
        self.stack.add_show(7, "Eric", 421652, tags=[9])
        self.stack.favs[USER] = [_jf_series("Eric (2024)", 421652)]
        self.run_pass()
        self.assertEqual(self.stack.writes, [])
        self.assertEqual(self.ledger()[("series", 421652)][2], "tagged")


class DownloadPriority(FavoritesTestCase):
    def _upgraded(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        self.run_pass()

    def test_grabbed_download_is_raised_to_high(self):
        self._upgraded()
        self.assertEqual(self.stack.sab_set, [])  # nothing grabbed yet
        self.stack.queue = [{"movieId": 101, "downloadId": "nzo-remux"},
                            {"movieId": 555, "downloadId": "nzo-other"}]
        self.stack.sab = [{"nzo_id": "nzo-other", "priority": "Normal"},
                          {"nzo_id": "nzo-remux", "priority": "Normal"}]
        summary = self.run_pass()
        self.assertEqual(self.stack.sab_set, [("nzo-remux", 1)])
        self.assertEqual(summary["priority_set"], 1)
        self.assertEqual(self.ledger()[("movie", 1233575)][4], "set")
        self.run_pass()
        self.assertEqual(self.stack.sab_set, [("nzo-remux", 1)])  # only once

    def test_stays_pending_until_the_download_reaches_sabnzbd(self):
        self._upgraded()
        self.stack.queue = [{"movieId": 101, "downloadId": "nzo-remux"}]
        self.run_pass()
        self.assertEqual(self.ledger()[("movie", 1233575)][4], "pending")

    def test_download_already_at_force_is_left_alone(self):
        self._upgraded()
        self.stack.queue = [{"movieId": 101, "downloadId": "nzo-remux"}]
        self.stack.sab = [{"nzo_id": "nzo-remux", "priority": "Force"}]
        self.run_pass()
        self.assertEqual(self.stack.sab_set, [])
        self.assertEqual(self.ledger()[("movie", 1233575)][4], "set")

    def test_priority_normal_tracks_nothing(self):
        with patch.object(favorites, "FAVORITES_SAB_PRIORITY", "normal"):
            self._upgraded()
            self.assertIsNone(self.ledger()[("movie", 1233575)][4])
            self.stack.queue = [{"movieId": 101, "downloadId": "nzo-remux"}]
            self.stack.sab = [{"nzo_id": "nzo-remux", "priority": "Normal"}]
            self.run_pass()
        self.assertEqual(self.stack.sab_set, [])

    def test_old_upgrade_is_polled_slowly_then_expires(self):
        self._upgraded()
        old = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        self.conn.execute("UPDATE favorite_items SET processed_at=?", (old,))
        self.conn.commit()
        favorites._state["last_slow_priority"] = None  # the setup pass started the timer
        calls = []
        real = self.stack.radarr_get

        def counting(endpoint, session=None):
            calls.append(endpoint)
            return real(endpoint, session=session)

        with patch.object(media_automation, "radarr_get", counting):
            self.run_pass()
            self.run_pass()
        self.assertEqual(len([c for c in calls if c.startswith("/queue")]), 1)  # throttled

        ancient = (datetime.now(timezone.utc) - timedelta(days=31)).isoformat()
        self.conn.execute("UPDATE favorite_items SET processed_at=?", (ancient,))
        self.conn.commit()
        self.run_pass()
        self.assertEqual(self.ledger()[("movie", 1233575)][4], "expired")


class Scheduling(FavoritesTestCase):
    def test_disabled_job_does_nothing_at_all(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        with patch.object(favorites, "FAVORITES_ENABLED", False), \
             patch.object(media_automation, "jellyfin_get",
                          side_effect=AssertionError("must not call Jellyfin")):
            self.assertIsNone(favorites.check_favorites(self.conn, force=True))
        self.assertEqual(self.stack.writes, [])

    def test_passes_are_throttled_to_the_interval(self):
        self.assertIsNotNone(favorites.check_favorites(self.conn))
        self.assertIsNone(favorites.check_favorites(self.conn))  # too soon
        favorites._state["last_check"] -= 46
        self.assertIsNotNone(favorites.check_favorites(self.conn))

    def test_nothing_new_costs_no_radarr_or_sonarr_call(self):
        self.stack.add_movie(101, "Black Bag", 1233575, REMUX)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575)]
        self.run_pass()
        with patch.object(media_automation, "radarr_get",
                          side_effect=AssertionError("Radarr must not be called")), \
             patch.object(media_automation, "sonarr_get",
                          side_effect=AssertionError("Sonarr must not be called")):
            self.run_pass()

    def test_without_radarr_configured_movies_are_skipped_but_shows_still_tag(self):
        self.stack.add_movie(101, "Black Bag", 1233575, AUTO)
        self.stack.add_show(7, "Eric", 421652)
        self.stack.favs[USER] = [_jf_movie("Black Bag", 1233575), _jf_series("Eric (2024)", 421652)]
        with patch.object(media_automation, "RADARR_API_KEY", ""):
            summary = self.run_pass()
        self.assertEqual(self.stack.writes_to("radarr"), [])
        self.assertEqual(summary["tagged"], ["Eric (2024)"])

    def test_playback_loop_runs_the_favorites_check(self):
        """scheduler.playback_check_loop must call the job with its own conn/session."""
        stop = scheduler.shutdown_event
        seen = {}

        def fake_check(conn, session=None, stop_event=None):
            seen["args"] = (conn, session, stop_event)
            stop.set()

        try:
            with patch.object(media_automation, "init_db", return_value=self.conn), \
                 patch.object(media_automation, "check_db_writable", return_value=True), \
                 patch.object(media_automation, "check_active_playback"), \
                 patch.object(favorites, "check_favorites", side_effect=fake_check):
                self.conn_closed = False
                scheduler.playback_check_loop()
        finally:
            stop.clear()
        self.assertIs(seen["args"][2], stop)
        self.assertIsNotNone(seen["args"][1])
        # the loop closed the connection it was given; replace it for tearDown
        self.conn = sqlite3.connect(":memory:")

    def test_a_crashing_favorites_check_does_not_stop_the_loop(self):
        stop = scheduler.shutdown_event
        calls = []

        def boom(conn, session=None, stop_event=None):
            calls.append(1)
            stop.set()
            raise RuntimeError("boom")

        try:
            with patch.object(media_automation, "init_db", return_value=self.conn), \
                 patch.object(media_automation, "check_db_writable", return_value=True), \
                 patch.object(media_automation, "check_active_playback"), \
                 patch.object(favorites, "check_favorites", side_effect=boom), \
                 self.assertLogs("scheduler", level="ERROR"):
                scheduler.playback_check_loop()  # returns normally
        finally:
            stop.clear()
        self.assertEqual(calls, [1])
        self.conn = sqlite3.connect(":memory:")


class UsedByKeep(FavoritesTestCase):
    """What keep.py needs from this job, see docs/roadmap/v1.14.0-stars-and-hearts.md."""

    def _signal(self, kind, ext_id, account, state):
        db.ensure_schema(self.conn)
        self.conn.execute("INSERT OR REPLACE INTO keep_signals (media_type, ext_id, source, account, state, since, seen_at) "
                          "VALUES (?, ?, 'heart', ?, ?, '2026-12-24T12:00:00+00:00', '2026-12-24T12:00:00+00:00')",
                          (kind, ext_id, account, state))
        self.conn.commit()

    def test_a_heart_that_is_coming_off_is_not_a_new_one(self):
        self.stack.add_movie(101, "Example Film", 1, AUTO)
        self.stack.add_show(7, "Example Show", 2)
        self.stack.jf_items["jfshow"] = _jf_series("Example Show", 2, jf_id="jfshow")
        self.stack.favs[USER] = [_jf_movie("Example Film", 1), {
            "Name": "Episode 3", "Id": "ep3", "Type": "Episode", "SeriesId": "jfshow", "ProviderIds": {}}]
        self._signal("movie", 1, USER, "removing")
        self._signal("show", 2, USER, "removing")
        self.run_pass()
        self.assertEqual(self.stack.writes, [])
        self._signal("movie", 1, USER, "off")  # and hearted again after that
        self.assertEqual(self.run_pass()["upgraded"], ["Example Film"])

    def test_the_heart_of_another_user_still_counts(self):
        dashed = f"{USER[:8]}-{USER[8:]}".upper()
        self.stack.add_movie(101, "Example Film", 1, AUTO)
        self.stack.favs[dashed] = [_jf_movie("Example Film", 1)]
        self._signal("movie", 1, USER, "removing")
        with patch.object(favorites, "FAVORITES_JELLYFIN_USER_IDS", [dashed]):
            self.assertEqual(self.run_pass()["upgraded"], [])
        self.stack.favs[USER2] = [_jf_movie("Example Film", 1)]
        with patch.object(favorites, "FAVORITES_JELLYFIN_USER_IDS", [dashed, USER2]):
            self.assertEqual(self.run_pass()["upgraded"], ["Example Film"])

    def test_a_forgotten_title_can_be_hearted_again(self):
        self.stack.add_movie(101, "Example Film", 1, AUTO)
        self.stack.favs[USER] = [_jf_movie("Example Film", 1)]
        self.run_pass()
        favorites.stop_waiting(self.conn, "movie", 1)
        self.assertIsNone(self.ledger()[("movie", 1)][4])       # no download is waited for
        self.assertEqual(self.run_pass()["tagged"], [])         # but the title still counts as handled
        favorites.forget(self.conn, "movie", 1)
        self.assertEqual(self.run_pass()["tagged"], ["Example Film"])

    def test_a_tag_that_radarr_cleaned_up_is_made_again(self):
        self.stack.add_movie(101, "Example Film", 1, AUTO)
        self.stack.add_movie(102, "Example Film 2", 2, AUTO)
        self.stack.favs[USER] = [_jf_movie("Example Film", 1)]
        self.run_pass()
        old = self.tag_id()
        self.stack.radarr_tags = [{"id": 90 + n, "label": f"other-{n}"} for n in range(5)]
        self.stack.favs[USER].append(_jf_movie("Example Film 2", 2))
        self.run_pass()
        self.assertNotEqual(self.tag_id(), old)
        self.assertIn(self.tag_id(), self.stack.movies[102]["tags"])


class Validation(FavoritesTestCase):
    def _levels(self, report):
        return {label: level for level, label, _ in report}

    def test_disabled_reports_nothing(self):
        with patch.object(favorites, "FAVORITES_ENABLED", False):
            self.assertEqual(favorites.validation_report(), [])

    def test_good_config_reports_ok_and_is_read_only(self):
        report = favorites.validation_report()
        levels = self._levels(report)
        self.assertEqual(levels["Favorites profiles"], "ok")
        self.assertEqual(levels["Favorites users"], "ok")
        self.assertEqual(levels["Favorites download priority"], "ok")
        self.assertEqual(levels["Favorites mode"], "ok")
        self.assertEqual(self.stack.writes, [])  # the tag is NOT created by validate
        detail = dict((label, d) for _, label, d in report)
        self.assertIn("will be created", detail["Favorites tag (Radarr)"])
        self.assertIn("HomeUser", detail["Favorites users"])

    def test_bad_profile_user_and_priority_are_flagged(self):
        with patch.object(favorites, "FAVORITES_TO_PROFILE", "Nope"), \
             patch.object(favorites, "FAVORITES_SAB_PRIORITY", "urgent"), \
             patch.object(favorites, "FAVORITES_JELLYFIN_USER_IDS", []):
            levels = self._levels(favorites.validation_report())
        self.assertEqual(levels["Favorites profiles"], "fail")
        self.assertEqual(levels["Favorites users"], "fail")
        self.assertEqual(levels["Favorites download priority"], "fail")

    def test_dry_run_is_reported_as_a_note(self):
        with patch.object(favorites, "FAVORITES_DRY_RUN", True):
            self.assertEqual(self._levels(favorites.validation_report())["Favorites mode"], "info")

    def test_validate_command_prints_the_favorites_section(self):
        results = {"required_fail": False, "optional_unset": []}
        with patch("builtins.print") as printed:
            trakt_discovery._probe_favorites(results)
        text = "\n".join(str(c.args[0]) for c in printed.call_args_list)
        self.assertIn("✓ Favorites profiles", text)
        self.assertFalse(results["required_fail"])

    def test_validate_command_lists_a_disabled_job_as_skipped(self):
        results = {"required_fail": False, "optional_unset": []}
        with patch.object(favorites, "FAVORITES_ENABLED", False), patch("builtins.print"):
            trakt_discovery._probe_favorites(results)
        self.assertEqual(len(results["optional_unset"]), 1)


class Defaults(unittest.TestCase):
    def test_job_is_off_and_dry_by_default(self):
        """With no FAVORITES_* variables set, upgrading the image changes nothing."""
        import importlib
        import subprocess
        code = ("import favorites as f; "
                "print(f.FAVORITES_ENABLED, f.FAVORITES_DRY_RUN, f.FAVORITES_TAG, "
                "f.FAVORITES_SAB_PRIORITY, f.FAVORITES_CHECK_INTERVAL_SECONDS, "
                "repr(f.FAVORITES_FROM_PROFILE), f.FAVORITES_TAG_SERIES)")
        env = {k: v for k, v in os.environ.items() if not k.startswith("FAVORITES_")}
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env,
                             cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        self.assertEqual(out.stdout.strip(), "False True favorites high 45 '' True", out.stderr)
        self.assertIsNotNone(importlib.util.find_spec("favorites"))


if __name__ == "__main__":
    unittest.main()
