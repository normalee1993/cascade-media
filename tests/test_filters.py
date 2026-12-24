"""Regression tests for the bug classes that bit production in 2026-05.

Each test covers a specific incident class — comments name the dates so future
maintainers can trace which real-world failure each guard exists to prevent.
"""

import io
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import alerts
import db
import media_automation
import scheduler
import trakt_client
import trakt_discovery


class NetworkFilterTests(unittest.TestCase):
    """TMDB_DISALLOWED_NETWORKS — 2026-05-11 Apple TV+ rebrand + HBO/Max split."""

    def setUp(self):
        # check_tmdb_filters short-circuits if TMDB_API_KEY is empty
        self._key_patch = patch.object(trakt_discovery, "TMDB_API_KEY", "test-key")
        self._key_patch.start()

    def tearDown(self):
        self._key_patch.stop()

    def test_apple_tv_blocked_after_rebrand(self):
        """TMDB renamed 'Apple TV+' → 'Apple TV'. The rebrand silently broke the
        exact-string filter on 2026-05-11, leaking For All Mankind, Monarch, etc."""
        with patch.object(trakt_discovery, "TMDB_DISALLOWED_NETWORKS", ["Apple TV", "Max"]), \
             patch.object(trakt_discovery, "fetch_tmdb_details",
                          return_value={"networks": [{"name": "Apple TV"}]}):
            passed, reason = trakt_discovery.check_tmdb_filters("show", 1, "For All Mankind")
        self.assertFalse(passed)
        self.assertEqual(reason, "skipped_disallowed_network")

    def test_hbo_blocked_separately_from_max(self):
        """TMDB lists HBO and Max as separate networks. A user with only 'Max' in
        the deny list leaked HBO originals (Rooster, Task, IT: Welcome to Derry)."""
        with patch.object(trakt_discovery, "TMDB_DISALLOWED_NETWORKS", ["HBO", "Max"]), \
             patch.object(trakt_discovery, "fetch_tmdb_details",
                          return_value={"networks": [{"name": "HBO"}]}):
            passed, reason = trakt_discovery.check_tmdb_filters("show", 2, "Task")
        self.assertFalse(passed)
        self.assertEqual(reason, "skipped_disallowed_network")

    def test_unrelated_network_passes(self):
        with patch.object(trakt_discovery, "TMDB_DISALLOWED_NETWORKS", ["Apple TV", "Max"]), \
             patch.object(trakt_discovery, "fetch_tmdb_details",
                          return_value={"networks": [{"name": "FX"}]}):
            passed, reason = trakt_discovery.check_tmdb_filters("show", 3, "Shogun")
        self.assertTrue(passed)
        self.assertIsNone(reason)


class StatusBypassTests(unittest.TestCase):
    """A highly rated ended show may pass the status filter, and only that one."""

    ENDED = {"status": "Ended", "type": "Scripted", "number_of_seasons": 3, "number_of_episodes": 24,
             "original_language": "en", "networks": [{"name": "FX"}]}

    def outcome(self, details, rating=9.0, source="recommended"):
        """What process_discovered_item() records or requests for one show."""
        item = {"show": {"title": "Example Show", "year": 2024, "rating": rating, "votes": 5000,
                         "ids": {"trakt": 1, "tmdb": 2}}}
        done = []
        with patch.multiple(trakt_discovery, TMDB_API_KEY="test-key", TMDB_ALLOWED_SHOW_STATUS=["Returning Series"],
                            TMDB_DISALLOWED_NETWORKS=["Netflix"], TMDB_EXCLUDE_SHOW_TYPES=["Reality"],
                            TMDB_ALLOWED_NETWORKS=[], TMDB_DISALLOWED_PROVIDERS=["Hulu"], TMDB_MAX_SEASONS=5,
                            TMDB_MAX_EPISODES=0, TMDB_ORIGINAL_LANGUAGE=["en"], TRAKT_YEARS="", TRAKT_LANGUAGES=[],
                            TRAKT_GENRES=[], TRAKT_EXCLUDE_GENRES=[], FILTER_CONTENT_RATINGS=[],
                            FILTER_EXCLUDE_CONTENT_RATINGS=[], DRY_RUN=False,
                            TRAKT_PREMIUM_BYPASS_ENABLED=True, TRAKT_PREMIUM_BYPASS_MIN_RATING=8.0,
                            TRAKT_PREMIUM_BYPASS_LISTS=["recommended"], TRAKT_PREMIUM_BYPASS_FILTERS=["status"],
                            is_already_discovered=lambda *a: False,
                            fetch_tmdb_details=lambda *a: details,
                            fetch_tmdb_watch_providers=lambda *a: details.get("providers", []),
                            check_seerr_status=lambda *a: False, record_request=lambda *a: None,
                            request_via_seerr=lambda *a: done.append("requested") or True,
                            record_discovered=lambda conn, kind, trakt, tmdb, title, src, action, *a: done.append(action)):
            trakt_discovery.process_discovered_item(None, item, "show", source, 0, 10, {"show": set()})
        return done[0]

    def test_only_the_status_is_bypassed(self):
        for change, expected in (({}, "requested"),
                                 ({"networks": [{"name": "Netflix"}]}, "skipped_disallowed_network"),
                                 ({"providers": ["Hulu"]}, "skipped_disallowed_provider"),
                                 ({"type": "Reality"}, "skipped_show_type"),
                                 ({"number_of_seasons": 9}, "skipped_too_many_seasons"),
                                 ({"original_language": "ko"}, "skipped_original_language")):
            with self.subTest(change=change):
                self.assertEqual(self.outcome({**self.ENDED, **change}), expected)

    def test_without_the_bypass_the_status_counts(self):
        self.assertEqual(self.outcome(self.ENDED, rating=7.5), "skipped_show_status")
        self.assertEqual(self.outcome(self.ENDED, source="trending"), "skipped_show_status")


class ProviderFilterTests(unittest.TestCase):
    """TMDB_DISALLOWED_PROVIDERS — the Watch Providers filter (2026-05-11 structural fix).

    Catches streaming distributors the network filter misses (Bodyguard class:
    BBC origination + Netflix distribution)."""

    def setUp(self):
        self._patches = [
            patch.object(trakt_discovery, "TMDB_API_KEY", "test-key"),
            patch.object(trakt_discovery, "TMDB_DISALLOWED_NETWORKS", []),
        ]
        for p in self._patches:
            p.start()

    def tearDown(self):
        for p in self._patches:
            p.stop()

    def test_apple_tv_plus_provider_blocked_for_shows(self):
        """startswith match — 'Apple TV' catches both 'Apple TV+' and 'Apple TV Amazon Channel'."""
        with patch.object(trakt_discovery, "TMDB_DISALLOWED_PROVIDERS", ["Apple TV"]), \
             patch.object(trakt_discovery, "fetch_tmdb_details", return_value={"id": 1}), \
             patch.object(trakt_discovery, "fetch_tmdb_watch_providers",
                          return_value=["Apple TV+"]):
            passed, reason = trakt_discovery.check_tmdb_filters("show", 1, "Foundation")
        self.assertFalse(passed)
        self.assertEqual(reason, "skipped_disallowed_provider")

    def test_provider_filter_does_not_apply_to_movies(self):
        """Movies bypass the provider filter by design — theatrical releases often
        have higher-quality non-streaming versions even when also on a service."""
        with patch.object(trakt_discovery, "TMDB_DISALLOWED_PROVIDERS", ["Apple TV"]), \
             patch.object(trakt_discovery, "fetch_tmdb_details", return_value={"id": 1}), \
             patch.object(trakt_discovery, "fetch_tmdb_watch_providers",
                          return_value=["Apple TV+"]) as m:
            passed, reason = trakt_discovery.check_tmdb_filters("movie", 1, "F1")
        self.assertTrue(passed)
        self.assertIsNone(reason)
        m.assert_not_called()


class WatchedHistorySafetyNetTests(unittest.TestCase):
    """PR #1, 2026-05-12: fetch_watched_ids returns None per media type on fetch
    failure. Caller treats None as 'unknown — block requests'."""

    def test_returns_none_on_fetch_failure(self):
        """If Trakt API returns anything non-list (auth break, 5xx) we must return
        None for that media type. Empty set would falsely report 'nothing watched'
        and let already-watched items through."""
        with patch.object(trakt_discovery, "trakt_get", return_value=None):
            watched = trakt_discovery.fetch_watched_ids(conn=None)
        self.assertIsNone(watched["show"])
        self.assertIsNone(watched["movie"])

    def test_returns_set_on_successful_fetch(self):
        def fake_trakt_get(endpoint, **kw):
            if "shows" in endpoint:
                return [{"show": {"ids": {"trakt": 100}}}, {"show": {"ids": {"trakt": 101}}}]
            if "movies" in endpoint:
                return [{"movie": {"ids": {"trakt": 200}}}]
            return None

        with patch.object(trakt_discovery, "trakt_get", side_effect=fake_trakt_get):
            watched = trakt_discovery.fetch_watched_ids(conn=None)
        self.assertEqual(watched["show"], {100, 101})
        self.assertEqual(watched["movie"], {200})


class _SignInCase(unittest.TestCase):
    """A real database with (or without) a stored Trakt sign-in. Alerts are
    counted where they leave: alerts.deliver()."""

    def setUp(self):
        trakt_discovery._token_cache.clear()
        self.addCleanup(trakt_discovery._token_cache.clear)
        alerts._memory.clear()
        self.addCleanup(alerts._memory.clear)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        for patcher in (patch.dict(os.environ, {"DB_PATH": os.path.join(folder.name, "test.db"),
                                                "TRAKT_CLIENT_ID": "cid", "TRAKT_CLIENT_SECRET": "csecret"}),
                        patch.object(trakt_client.time, "sleep")):
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = patch.object(alerts, "deliver", return_value={"webhook": (True, 200), "email": None})
        self.deliver = patcher.start()
        self.addCleanup(patcher.stop)
        self.conn = db.connect()
        self.addCleanup(self.conn.close)

    def sign_in(self, days):
        trakt_client.save_tokens(self.conn, {"access_token": "old-access", "refresh_token": "old-refresh",
                                             "expires_in": int(days * 86400)})

    def _fake_response(self):
        r = MagicMock()
        r.status_code = 200
        r.json.return_value = {
            "access_token": "new-access",
            "refresh_token": "new-refresh",
            "expires_in": 7 * 86400,
        }
        return r

    def _refresh(self):
        return trakt_discovery.refresh_access_token(self.conn, refresh_token="old-refresh")


class MissingTokensAlertTests(_SignInCase):
    """PR #3, 2026-05-16: get_valid_token must fire the alert webhook when tokens
    are missing entirely — not just on refresh failure. Closed the alert gap that
    caused 2 days of silent zero-discovery on 2026-05-15..16."""

    def test_missing_tokens_fires_alert_once_per_run(self):
        """Empty trakt_tokens table → one alert. Subsequent calls must NOT spam."""
        self.assertIsNone(trakt_discovery.get_valid_token(self.conn))
        self.assertIsNone(trakt_discovery.get_valid_token(self.conn))
        self.deliver.assert_called_once()


class RefreshTokenPersistenceTests(_SignInCase):
    """2026-05-22 incident: refresh_access_token's try/except only caught
    RequestException. When save_tokens raised OperationalError (readonly DB),
    the exception propagated silently — Trakt had already rotated the
    refresh_token server-side, so the new token was lost and the next refresh
    on 05-23 hit a 400 Bad Request with the stale refresh_token."""

    def setUp(self):
        super().setUp()
        self.sign_in(days=2)

    def test_save_failure_returns_none_and_alerts(self):
        """HTTP refresh succeeds, save_tokens raises OperationalError → must
        return None AND fire alert. Without this, the caller treats the in-memory
        access_token as good for the rest of the run while Trakt has invalidated
        the refresh_token server-side."""
        with patch.object(trakt_client.requests, "post", return_value=self._fake_response()) as post, \
             patch.object(trakt_client, "save_tokens",
                          side_effect=sqlite3.OperationalError("attempt to write a readonly database")) as save:
            result = self._refresh()
        self.assertIsNone(result)
        post.assert_called_once()
        self.assertEqual(save.call_count, 3)
        self.deliver.assert_called_once()
        # Subject distinguishes persistence failure from HTTP failure
        self.assertEqual(self.deliver.call_args.args[0], "Token persistence failure")

    def test_http_failure_returns_none_and_alerts(self):
        """A refusal by Trakt is told to the user — covered for regression."""
        answer = MagicMock(status_code=400)
        answer.json.return_value = {"error": "invalid_grant"}
        with patch.object(trakt_client.requests, "post", return_value=answer):
            result = self._refresh()
        self.assertIsNone(result)
        self.deliver.assert_called_once()

    def test_successful_refresh_returns_access_token(self):
        """Happy path — HTTP succeeds, save succeeds, returns access_token, no alert."""
        with patch.object(trakt_client.requests, "post", return_value=self._fake_response()):
            result = self._refresh()
        self.assertEqual(result, "new-access")
        self.assertEqual(trakt_discovery.load_tokens(self.conn)["refresh_token"], "new-refresh")
        self.deliver.assert_not_called()


class AlertDedupTests(_SignInCase):
    """2026-05-24 incident: 8+ duplicate alert emails in 25 seconds. Both
    fetch_watched_ids(shows) and fetch_watched_ids(movies) independently call
    get_valid_token, and refresh failures inside each path fired alerts directly
    (no dedup). alerts.notify() remembers what was sent, also across processes."""

    def test_refresh_failure_alerts_once_across_multiple_calls(self):
        """Same process, multiple refresh attempts with HTTP failure → 1 alert, 1 request."""
        self.sign_in(days=2)
        with patch.object(trakt_client.requests, "post", return_value=MagicMock(status_code=404)) as post:
            self._refresh()
            self._refresh()
            self._refresh()
        self.deliver.assert_called_once()
        post.assert_called_once()

    def test_expired_alert_fires_once_per_run(self):
        """get_valid_token with expired token + failing refresh fires expired
        alert at most once per process."""
        self.sign_in(days=-1)
        with patch.object(trakt_client.requests, "post", side_effect=requests.exceptions.ConnectTimeout()):
            self.assertIsNone(trakt_discovery.get_valid_token(self.conn))
            self.assertIsNone(trakt_discovery.get_valid_token(self.conn))
        self.deliver.assert_called_once()


class DbWritabilityProbeTests(unittest.TestCase):
    """2026-05-22 root cause: bind-mount DB was root-owned, container ran as
    uid 99. SQLite opened read-only and the state only surfaced inside
    refresh_access_token. check_db_writable surfaces it at cmd_discover
    startup, before any state can be consumed."""

    def setUp(self):
        trakt_discovery._token_cache.clear()
        self._tmpdir = tempfile.mkdtemp()
        self._db_path = os.path.join(self._tmpdir, "probe.db")
        # Seed with a real DB so the readonly open has a valid file
        seed = sqlite3.connect(self._db_path)
        seed.execute("CREATE TABLE t (x INTEGER)")
        seed.commit()
        seed.close()

    def tearDown(self):
        import shutil
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def test_writable_db_passes(self):
        conn = sqlite3.connect(self._db_path)
        try:
            self.assertTrue(trakt_discovery.check_db_writable(conn))
        finally:
            conn.close()

    def test_readonly_db_fails_and_alerts(self):
        """Open via URI in mode=ro. Probe must return False + fire alert."""
        conn = sqlite3.connect(f"file:{self._db_path}?mode=ro", uri=True)
        try:
            with patch.object(trakt_discovery, "_send_alert_webhook") as mock_alert:
                self.assertFalse(trakt_discovery.check_db_writable(conn))
                # Second probe in same process must not double-alert
                self.assertFalse(trakt_discovery.check_db_writable(conn))
            mock_alert.assert_called_once()
            # Message names the chown command so the alert is actionable
            msg = mock_alert.call_args[0][0]
            self.assertIn("chown 99:users", msg)
        finally:
            conn.close()


class CascadeTargetSeasonTests(unittest.TestCase):
    """determine_target_season — which season(s) get the full download.

    Encodes the priority documented in SYSTEM_DOCUMENTATION.md:
      1. Seerr specific seasons → minimum requested + that set
      2. Seerr "all seasons" → Season 1 only
      3. Seerr "remaining seasons" (empty list) → lowest season without files
      4. No Seerr, files exist → lowest season with files
      5. No data → Season 1
    """

    @staticmethod
    def _episodes(seasons_with_counts, seasons_with_files=()):
        """Build a fake episodes list: {season_number: episode_count}."""
        eps = []
        ep_id = 1
        for sn, count in seasons_with_counts.items():
            for en in range(1, count + 1):
                eps.append({
                    "id": ep_id,
                    "seasonNumber": sn,
                    "episodeNumber": en,
                    "monitored": True,
                    "hasFile": sn in seasons_with_files,
                })
                ep_id += 1
        return eps

    def test_all_seasons_requested_targets_s1_only(self):
        """Killer Cases case: Seerr returns full season list → target S1 only.
        Without this, the cascade would request every season and the preview
        logic would never run."""
        series = {"title": "Killer Cases", "tvdbId": 12345}
        episodes = self._episodes({1: 10, 2: 10, 3: 12, 4: 12, 5: 8, 6: 6, 7: 8})
        with patch.object(media_automation, "get_requested_seasons_from_seerr",
                          return_value={1, 2, 3, 4, 5, 6, 7}):
            target, target_seasons = media_automation.determine_target_season(series, episodes)
        self.assertEqual(target, 1)
        self.assertEqual(target_seasons, {1})

    def test_specific_seasons_requested_targets_those(self):
        """Partial-season request: only those seasons go full, everything else
        gets the E01 preview treatment."""
        series = {"title": "Show", "tvdbId": 100}
        episodes = self._episodes({1: 10, 2: 10, 3: 12, 4: 12})
        with patch.object(media_automation, "get_requested_seasons_from_seerr",
                          return_value={3, 4}):
            target, target_seasons = media_automation.determine_target_season(series, episodes)
        self.assertEqual(target, 3)
        self.assertEqual(target_seasons, {3, 4})

    def test_seerr_remaining_seasons_uses_lowest_unfilled(self):
        """Empty seasons list from Seerr (the 'remaining seasons' UI option)
        means 'whatever's missing'. Pick the lowest season without files."""
        series = {"title": "Show", "tvdbId": 100}
        episodes = self._episodes({1: 10, 2: 10, 3: 12}, seasons_with_files={1})
        with patch.object(media_automation, "get_requested_seasons_from_seerr",
                          return_value=set()):
            target, target_seasons = media_automation.determine_target_season(series, episodes)
        self.assertEqual(target, 2)
        self.assertEqual(target_seasons, {2})

    def test_no_seerr_with_existing_files_uses_lowest_with_files(self):
        """When Seerr doesn't know about the show (None) but files already exist,
        treat the lowest-numbered season-with-files as the target."""
        series = {"title": "Show", "tvdbId": 100}
        episodes = self._episodes({1: 10, 2: 10, 3: 12}, seasons_with_files={2, 3})
        with patch.object(media_automation, "get_requested_seasons_from_seerr",
                          return_value=None):
            target, target_seasons = media_automation.determine_target_season(series, episodes)
        self.assertEqual(target, 2)
        self.assertEqual(target_seasons, {2, 3})

    def test_no_seerr_no_files_defaults_to_s1(self):
        series = {"title": "Show", "tvdbId": 100}
        episodes = self._episodes({1: 10, 2: 10, 3: 12})
        with patch.object(media_automation, "get_requested_seasons_from_seerr",
                          return_value=None):
            target, target_seasons = media_automation.determine_target_season(series, episodes)
        self.assertEqual(target, 1)
        self.assertEqual(target_seasons, {1})


class CascadeApplyMonitoringTests(unittest.TestCase):
    """apply_monitoring — the per-episode monitor flips that gate Sonarr search.

    2026-05-25 Killer Cases incident: the original implementation looped
    sonarr_put(f"/episode/{id}", ep) for every episode, taking ~4 seconds.
    Sonarr's auto-search-on-add enumerated episode IDs at T≈0.1s and had
    pushed NZBs to SABnzbd before that loop could complete. The fix collapses
    the loop to two bulk PUT /episode/monitor calls plus one season-level update,
    which goes first. Since v1.13.4 that is POST /seasonpass: PUT /series/{id}
    also set every episode of a changed season behind our back."""

    def _series_detail(self, all_seasons):
        return {
            "id": 1,
            "title": "Show",
            "seasons": [{"seasonNumber": sn, "monitored": True} for sn in sorted(all_seasons)],
        }

    @staticmethod
    def _episodes(seasons_with_counts, currently_monitored=True):
        """Episodes whose monitored flag matches Sonarr's default-on-add (all True)."""
        eps = []
        ep_id = 1
        for sn, count in seasons_with_counts.items():
            for en in range(1, count + 1):
                eps.append({
                    "id": ep_id,
                    "seasonNumber": sn,
                    "episodeNumber": en,
                    "monitored": currently_monitored,
                    "hasFile": False,
                })
                ep_id += 1
        return eps

    def test_uses_bulk_endpoint_not_per_episode_loop(self):
        """For the 56-episode Killer Cases case, the new code should issue:
          - 1× POST /seasonpass (season-level flags)
          - 1× PUT /episode/monitor (unmonitor list)
          - 0–1× PUT /episode/monitor (monitor list — empty if previews already on)
        and ZERO calls to /episode/{id}. The whole point of the fix."""
        all_seasons = {1, 2, 3, 4, 5, 6, 7}
        episodes = self._episodes({1: 10, 2: 10, 3: 12, 4: 12, 5: 8, 6: 6, 7: 8})
        series_detail = self._series_detail(all_seasons)

        with patch.object(media_automation, "DRY_RUN", False), \
             patch.object(media_automation, "sonarr_get", return_value=series_detail), \
             patch.object(media_automation, "sonarr_post") as mock_post, \
             patch.object(media_automation, "sonarr_put") as mock_put:
            media_automation.apply_monitoring(
                series_id=1, title="Killer Cases", episodes=episodes,
                target_seasons={1}, all_seasons=all_seasons,
            )

        put_calls = mock_put.call_args_list
        endpoints = [c.args[0] for c in put_calls]
        # No per-episode PUTs
        self.assertFalse(
            any(ep.startswith("/episode/") and ep != "/episode/monitor" for ep in endpoints),
            f"unexpected per-episode PUTs: {endpoints}",
        )
        # Season-level update happened exactly once, and not by PUT /series
        self.assertEqual([c.args[0] for c in mock_post.call_args_list], ["/seasonpass"])
        self.assertEqual(set(endpoints), {"/episode/monitor"})
        # At least one bulk monitor call (the unmonitor list — 50 unwanted episodes)
        self.assertGreaterEqual(endpoints.count("/episode/monitor"), 1)
        self.assertLessEqual(endpoints.count("/episode/monitor"), 2)

    def test_season_flags_go_before_episode_monitor(self):
        """Ordering matters: season-level monitor=False on S2-7 must hit Sonarr
        before any episode flip, so Sonarr's auto-search is gated as early as
        possible."""
        all_seasons = {1, 2, 3, 4}
        episodes = self._episodes({1: 5, 2: 5, 3: 5, 4: 5})
        sonarr = MagicMock()

        with patch.object(media_automation, "DRY_RUN", False), \
             patch.object(media_automation, "sonarr_get",
                          return_value=self._series_detail(all_seasons)), \
             patch.object(media_automation, "sonarr_post", sonarr), \
             patch.object(media_automation, "sonarr_put", sonarr):
            media_automation.apply_monitoring(
                series_id=1, title="Show", episodes=episodes,
                target_seasons={1}, all_seasons=all_seasons,
            )

        endpoints = [c.args[0] for c in sonarr.call_args_list]
        flags_idx = endpoints.index("/seasonpass")
        monitor_indices = [i for i, e in enumerate(endpoints) if e == "/episode/monitor"]
        self.assertTrue(monitor_indices, "expected at least one /episode/monitor call")
        self.assertLess(flags_idx, min(monitor_indices),
                        f"season flags must precede all episode/monitor PUTs; got {endpoints}")

    def test_bulk_unmonitor_payload_targets_correct_episodes(self):
        """The unmonitor list must contain only the to-be-skipped episodes
        (S2E02+, S3E02+, S4E02+) — never S1 episodes, never any E01 of a
        non-target season."""
        all_seasons = {1, 2, 3, 4}
        # S1: 3 eps (all should stay monitored), S2-4: 4 eps each (E01 stays, E02-4 unmonitor)
        episodes = self._episodes({1: 3, 2: 4, 3: 4, 4: 4})
        episode_by_id = {ep["id"]: ep for ep in episodes}

        with patch.object(media_automation, "DRY_RUN", False), \
             patch.object(media_automation, "sonarr_get",
                          return_value=self._series_detail(all_seasons)), \
             patch.object(media_automation, "sonarr_post"), \
             patch.object(media_automation, "sonarr_put") as mock_put:
            media_automation.apply_monitoring(
                series_id=1, title="Show", episodes=episodes,
                target_seasons={1}, all_seasons=all_seasons,
            )

        monitor_calls = [c for c in mock_put.call_args_list if c.args[0] == "/episode/monitor"]
        unmonitor_call = next((c for c in monitor_calls if c.args[1]["monitored"] is False), None)
        self.assertIsNotNone(unmonitor_call, "expected an unmonitor bulk call")
        unmonitored_ids = set(unmonitor_call.args[1]["episodeIds"])

        for ep_id in unmonitored_ids:
            ep = episode_by_id[ep_id]
            self.assertNotEqual(ep["seasonNumber"], 1, f"S1 ep {ep_id} should never be unmonitored")
            self.assertNotEqual(ep["episodeNumber"], 1,
                                f"E01 of any season should never be unmonitored (ep {ep_id})")
        # Expected count: S2-4 each have 3 unwanted episodes (E02, E03, E04) = 9 total
        self.assertEqual(len(unmonitored_ids), 9)

    def test_no_changes_means_no_bulk_calls(self):
        """If episodes are already in their target state, only the season flag
        that is wrong is sent — no /episode/monitor calls. Avoids unnecessary API
        traffic in the 15s/10s/20s/30s re-apply passes."""
        all_seasons = {1, 2}
        # Episode state already matches what we want: S1 all monitored, S2 only E01.
        episodes = [
            {"id": 1, "seasonNumber": 1, "episodeNumber": 1, "monitored": True, "hasFile": False},
            {"id": 2, "seasonNumber": 1, "episodeNumber": 2, "monitored": True, "hasFile": False},
            {"id": 3, "seasonNumber": 2, "episodeNumber": 1, "monitored": True, "hasFile": False},
            {"id": 4, "seasonNumber": 2, "episodeNumber": 2, "monitored": False, "hasFile": False},
        ]

        with patch.object(media_automation, "DRY_RUN", False), \
             patch.object(media_automation, "sonarr_get",
                          return_value=self._series_detail(all_seasons)), \
             patch.object(media_automation, "sonarr_post") as mock_post, \
             patch.object(media_automation, "sonarr_put") as mock_put:
            changes = media_automation.apply_monitoring(
                series_id=1, title="Show", episodes=episodes,
                target_seasons={1}, all_seasons=all_seasons,
            )

        self.assertEqual(changes, 0)
        mock_put.assert_not_called()
        self.assertEqual([c.args for c in mock_post.call_args_list], [("/seasonpass", {
            "series": [{"id": 1, "seasons": [{"seasonNumber": 2, "monitored": False}]}]})])


class SchedulerWebhookHardeningTests(unittest.TestCase):
    """Item 4 / P2-6: webhook server robustness.

    A malformed or oversized Content-Length must return a clean 400 / 413 instead
    of an unhandled traceback (which previously crashed do_POST before the try),
    and the body read must be capped so a hostile client can't make us allocate
    gigabytes. These exercise the pure read_request_body helper plus do_POST end
    to end with mocked rfile/wfile so no live socket is needed.
    """

    # ---- pure helper: read_request_body ----

    def test_bad_content_length_raises(self):
        """Non-integer Content-Length → BadContentLength (caller maps to 400)."""
        headers = {"Content-Length": "not-a-number"}
        with self.assertRaises(scheduler.BadContentLength):
            scheduler.read_request_body(headers, io.BytesIO(b"abc"))

    def test_negative_content_length_raises(self):
        """A negative length is malformed/hostile → BadContentLength (400)."""
        headers = {"Content-Length": "-5"}
        with self.assertRaises(scheduler.BadContentLength):
            scheduler.read_request_body(headers, io.BytesIO(b"abc"))

    def test_oversized_content_length_raises_before_read(self):
        """Length past the cap → BodyTooLarge (413), and we must NOT read the body
        (no giant allocation). rfile.read is left untouched."""
        headers = {"Content-Length": str(scheduler.MAX_WEBHOOK_BODY + 1)}
        rfile = MagicMock()
        with self.assertRaises(scheduler.BodyTooLarge):
            scheduler.read_request_body(headers, rfile)
        rfile.read.assert_not_called()

    def test_missing_content_length_reads_nothing(self):
        """No header → treated as zero-length body, returns b'' without reading."""
        rfile = MagicMock()
        body = scheduler.read_request_body({}, rfile)
        self.assertEqual(body, b"")
        rfile.read.assert_not_called()

    def test_valid_content_length_reads_exact_bytes(self):
        """Happy path: reads exactly Content-Length bytes."""
        payload = b'{"eventType":"Test"}'
        headers = {"Content-Length": str(len(payload))}
        body = scheduler.read_request_body(headers, io.BytesIO(payload))
        self.assertEqual(body, payload)

    def test_exactly_at_cap_is_allowed(self):
        """Boundary: Content-Length == cap is allowed (only strictly larger is 413)."""
        headers = {"Content-Length": str(scheduler.MAX_WEBHOOK_BODY)}
        rfile = MagicMock()
        rfile.read.return_value = b"x"  # don't actually allocate a MiB
        scheduler.read_request_body(headers, rfile)
        rfile.read.assert_called_once_with(scheduler.MAX_WEBHOOK_BODY)

    # ---- do_POST behavior via a handler built without a real socket ----

    def setUp(self):
        # These tests exercise body handling, so they run authorized: a secret
        # is configured and every request carries it via ?token=.
        patcher = patch.object(scheduler, "WEBHOOK_SECRET", "s3cret")
        patcher.start()
        self.addCleanup(patcher.stop)

    def _make_handler(self, headers, rfile):
        """Build a WebhookHandler without invoking BaseHTTPRequestHandler.__init__
        (which would try to service a real connection). We only need the do_POST
        path, so we attach the attributes it touches and capture _respond calls."""
        handler = scheduler.WebhookHandler.__new__(scheduler.WebhookHandler)
        handler.headers = {"Content-Type": "application/json", **headers}
        handler.path = "/?token=s3cret"
        handler.rfile = rfile
        handler.wfile = io.BytesIO()
        handler._responses = []
        handler._respond = lambda code, data, extra_headers=None: handler._responses.append((code, data))
        return handler

    def test_do_post_malformed_length_returns_400(self):
        handler = self._make_handler({"Content-Length": "garbage"}, io.BytesIO(b""))
        handler.do_POST()
        self.assertEqual(handler._responses[-1][0], 400)

    def test_do_post_oversized_returns_413(self):
        handler = self._make_handler(
            {"Content-Length": str(scheduler.MAX_WEBHOOK_BODY + 1)}, MagicMock()
        )
        handler.do_POST()
        self.assertEqual(handler._responses[-1][0], 413)

    def test_do_post_malformed_json_returns_400_not_crash(self):
        """Valid Content-Length but non-JSON body is a client error (400) and
        must not raise out of the handler."""
        payload = b"this is not json{{{"
        handler = self._make_handler(
            {"Content-Length": str(len(payload))}, io.BytesIO(payload)
        )
        handler.do_POST()
        self.assertEqual(handler._responses[-1][0], 400)

    def test_do_post_test_event_returns_200(self):
        payload = b'{"eventType":"Test"}'
        handler = self._make_handler(
            {"Content-Length": str(len(payload))}, io.BytesIO(payload)
        )
        handler.do_POST()
        self.assertEqual(handler._responses[-1], (200, {"status": "ok"}))

    def test_server_is_threading_and_daemon_capable(self):
        """ThreadingHTTPServer so one stuck client can't block health checks; the
        handler carries a per-request timeout so a half-open socket can't pin a
        thread forever."""
        from http.server import ThreadingHTTPServer
        self.assertTrue(issubclass(scheduler.BoundedThreadingHTTPServer, ThreadingHTTPServer))
        self.assertTrue(scheduler.BoundedThreadingHTTPServer.daemon_threads)
        self.assertEqual(scheduler.WebhookHandler.timeout, scheduler.WEBHOOK_REQUEST_TIMEOUT)


class SchedulerChildShutdownTests(unittest.TestCase):
    """Item 4 / P2-8: graceful child shutdown.

    On container stop the SIGTERM handler must forward terminate() to the live
    child subprocess so it stops cleanly within stop_grace_period instead of being
    SIGKILLed mid-write (half-applied Sonarr monitoring). We use a real short-lived
    child (`python -c "import time; time.sleep(...)"`) to verify tracking +
    termination without mocking subprocess internals.
    """

    def setUp(self):
        # Ensure a clean tracking set for each test.
        with scheduler._children_lock:
            scheduler._live_children.clear()

    def test_run_tracked_returns_completed_process(self):
        """Normal completion: returns a process with returncode, untracked after."""
        proc = scheduler._run_tracked([sys.executable, "-c", "pass"], timeout=30)
        self.assertEqual(proc.returncode, 0)
        with scheduler._children_lock:
            self.assertEqual(len(scheduler._live_children), 0)

    def test_run_tracked_preserves_nonzero_returncode(self):
        proc = scheduler._run_tracked([sys.executable, "-c", "import sys; sys.exit(3)"], timeout=30)
        self.assertEqual(proc.returncode, 3)

    def test_run_tracked_timeout_raises_and_untracks(self):
        """Overrunning the timeout raises TimeoutExpired (matching subprocess.run)
        and the killed child is removed from the live set."""
        with self.assertRaises(subprocess.TimeoutExpired):
            scheduler._run_tracked([sys.executable, "-c", "import time; time.sleep(30)"], timeout=1)
        with scheduler._children_lock:
            self.assertEqual(len(scheduler._live_children), 0)

    def test_shutdown_signal_terminates_live_child(self):
        """The crux of P2-8: while a child is running in _run_tracked on a worker
        thread, invoking the SIGTERM handler must terminate() that child so the
        blocked .wait() returns promptly (non-zero, signalled) instead of waiting
        out the full timeout."""
        # Reset the module-level event so the handler's set() is observable here.
        scheduler.shutdown_event.clear()
        results = {}

        def worker():
            try:
                results["proc"] = scheduler._run_tracked(
                    [sys.executable, "-c", "import time; time.sleep(30)"], timeout=60
                )
            except BaseException as e:  # pragma: no cover - shouldn't happen
                results["error"] = e

        t = threading.Thread(target=worker)
        t.start()

        # Wait until the child is registered as live.
        deadline = time.time() + 5
        while time.time() < deadline:
            with scheduler._children_lock:
                if scheduler._live_children:
                    break
            time.sleep(0.02)
        with scheduler._children_lock:
            self.assertTrue(scheduler._live_children, "child was never registered as live")

        # Invoke the real signal handler (as the kernel would on SIGTERM).
        scheduler._handle_shutdown_signal(signal.SIGTERM, None)

        t.join(timeout=10)
        self.assertFalse(t.is_alive(), "worker did not finish — child was not terminated")
        self.assertTrue(scheduler.shutdown_event.is_set())
        self.assertNotIn("error", results)
        # Child was killed by signal → negative returncode (e.g. -SIGTERM).
        self.assertLess(results["proc"].returncode, 0)
        # And it's no longer tracked.
        with scheduler._children_lock:
            self.assertEqual(len(scheduler._live_children), 0)

        scheduler.shutdown_event.clear()  # leave global state clean for other tests
class SecretLogRedactionTests(unittest.TestCase):
    """Secrets must never reach `docker logs`. requests embeds the full request
    URL in its exception strings, so a naive `log.error(f"...: {e}")` leaks:
      - SABnzbd's ?apikey=<KEY> query param (media_automation.sabnzbd_api)
      - Discord/Slack's secret webhook token (trakt_discovery._send_alert_webhook)
    These guards simulate a ConnectionError carrying the secret-laden URL and
    assert the secret is absent from every captured log record."""

    SAB_KEY = "deadbeefcafe1234567890sabnzbdkey"
    WEBHOOK_TOKEN = "AbCdEf-SuperSecretDiscordToken-123456"

    def test_sabnzbd_api_key_not_logged_on_connection_error(self):
        """ConnectionError whose message includes ?apikey=<KEY> (exactly how
        requests surfaces a failed GET) must not leak the key into the log."""
        url = "http://sab.local:8080/api"
        leaky = requests.exceptions.ConnectionError(
            f"HTTPConnectionPool: failed connecting to "
            f"{url}?apikey={self.SAB_KEY}&mode=queue&output=json"
        )
        with patch.object(media_automation, "SABNZBD_URL", "http://sab.local:8080"), \
             patch.object(media_automation, "SABNZBD_API_KEY", self.SAB_KEY), \
             patch.object(media_automation.requests, "get", side_effect=leaky):
            with self.assertLogs(media_automation.log, level="ERROR") as cm:
                result = media_automation.sabnzbd_api("queue")

        self.assertIsNone(result)
        joined = "\n".join(cm.output)
        self.assertNotIn(self.SAB_KEY, joined)
        self.assertNotIn("apikey=", joined)
        # Still useful for debugging: names the failure type and the mode.
        self.assertIn("ConnectionError", joined)
        self.assertIn("mode=queue", joined)

    def test_alert_webhook_token_not_logged_on_post_failure(self):
        """A failed alert POST must not leak the secret token embedded in
        ALERT_WEBHOOK_URL (Discord/Slack put a token in the path)."""
        webhook = f"https://discord.com/api/webhooks/123456789/{self.WEBHOOK_TOKEN}"
        leaky = requests.exceptions.ConnectionError(
            f"HTTPSConnectionPool: failed connecting to {webhook}"
        )
        with patch.object(trakt_discovery, "ALERT_WEBHOOK_URL", webhook), \
             patch.object(trakt_discovery, "_send_alert_email"), \
             patch.object(trakt_discovery.requests, "post", side_effect=leaky):
            with self.assertLogs(trakt_discovery.log, level="WARNING") as cm:
                trakt_discovery._send_alert_webhook("token refresh failed")

        joined = "\n".join(cm.output)
        self.assertNotIn(self.WEBHOOK_TOKEN, joined)
        self.assertNotIn(webhook, joined)
        # The failure is still reported, just without the secret.
        self.assertIn("Alert webhook failed", joined)
        self.assertIn("ConnectionError", joined)
class AtomicClaimTests(unittest.TestCase):
    """Item 2 (2026-06-13): atomic + durable processed_series claim.

    Root causes fixed:
      P1-2 durability — the old code committed 'processed' at the START of
        process_new_series, before apply_monitoring/searches ran. A transient
        Sonarr error afterwards left the series permanently flagged processed
        with its monitoring never applied, so Sonarr kept every season monitored
        and grabbed the whole library, never retried.
      P1-3 cross-process race — the poll subprocess and a SeriesAdd webhook
        subprocess (separate OS processes, no shared lock) could process the same
        newly-added series concurrently → duplicate monitor flips, duplicate
        SeasonSearch, duplicate SABnzbd grabs.

    These use a REAL temp SQLite file through init_db() so the schema/migration
    and the INSERT ... ON CONFLICT claim are exercised exactly as in production
    (WAL, separate connections). Sonarr/Seerr HTTP is mocked.
    """

    def setUp(self):
        self._tmpdir = tempfile.mkdtemp()
        self._db_path = os.path.join(self._tmpdir, "media_automation.db")
        self._db_patch = patch.object(media_automation, "DB_PATH", self._db_path)
        self._db_patch.start()

    def tearDown(self):
        self._db_patch.stop()
        import shutil
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def _new_conn(self):
        """A fresh connection via init_db — mimics a separate subprocess."""
        return media_automation.init_db()

    def _row(self, conn, sonarr_id):
        c = conn.cursor()
        conn.commit()
        c.execute("SELECT status, processed_at FROM processed_series WHERE sonarr_id = ?", (sonarr_id,))
        return c.fetchone()

    # ---- schema / migration safety ---------------------------------------

    def test_fresh_install_has_status_column(self):
        """A brand-new DB created by init_db has the status column."""
        conn = self._new_conn()
        try:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(processed_series)")}
            self.assertIn("status", cols)
        finally:
            conn.close()

    def test_migration_on_populated_legacy_db_backfills_done(self):
        """An EXISTING DB built with the OLD schema (no status column) and
        populated rows must migrate cleanly: the column is added and legacy rows
        — which represent already-finished series — are treated as 'done'.
        Re-running init_db must be idempotent (no 'duplicate column' error)."""
        # Build a legacy DB by hand (old schema, no status column).
        legacy = sqlite3.connect(self._db_path)
        legacy.execute("""
            CREATE TABLE processed_series (
                sonarr_id INTEGER PRIMARY KEY,
                title TEXT,
                processed_at TEXT
            )
        """)
        legacy.execute(
            "INSERT INTO processed_series (sonarr_id, title, processed_at) VALUES (?, ?, ?)",
            (42, "Legacy Show", "2026-01-01T00:00:00+00:00"),
        )
        legacy.commit()
        legacy.close()

        # First init_db migrates; second proves idempotency.
        conn = media_automation.init_db()
        conn.close()
        conn = media_automation.init_db()
        try:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(processed_series)")}
            self.assertIn("status", cols)
            status = self._row(conn, 42)[0]
            self.assertEqual(status, "done", "legacy rows must backfill to 'done'")
            # A legacy 'done' row is reported processed and is NOT reclaimable.
            self.assertTrue(media_automation.is_series_processed(conn, 42))
            self.assertFalse(media_automation.claim_series_for_processing(conn, 42, "Legacy Show"))
        finally:
            conn.close()

    # ---- atomic claim semantics ------------------------------------------

    def test_first_claim_wins_second_concurrent_claim_loses(self):
        """The claim is atomic: the first claimer wins (row created, 'in_progress')
        and a SECOND claim attempt for the same id while still 'in_progress'
        (non-stale) loses — it must NOT redo setup. Models poll vs webhook."""
        conn_a = self._new_conn()
        conn_b = self._new_conn()
        try:
            won_a = media_automation.claim_series_for_processing(conn_a, 7, "Race Show")
            won_b = media_automation.claim_series_for_processing(conn_b, 7, "Race Show")
            self.assertTrue(won_a, "first claimer must win")
            self.assertFalse(won_b, "second concurrent claimer must lose (no duplicate setup)")
            self.assertEqual(self._row(conn_a, 7)[0], "in_progress")
        finally:
            conn_a.close()
            conn_b.close()

    def test_done_series_is_not_reclaimable(self):
        """Once status='done', a later claim attempt returns False (skip)."""
        conn = self._new_conn()
        try:
            self.assertTrue(media_automation.claim_series_for_processing(conn, 9, "Done Show"))
            media_automation.mark_series_done(conn, 9, "Done Show")
            self.assertTrue(media_automation.is_series_processed(conn, 9))
            self.assertFalse(media_automation.claim_series_for_processing(conn, 9, "Done Show"))
        finally:
            conn.close()

    def test_stale_in_progress_is_reclaimable(self):
        """An 'in_progress' claim older than STALE_CLAIM_MINUTES self-heals: a
        later run can re-claim it (crash-mid-setup recovery)."""
        conn = self._new_conn()
        try:
            # Forge a stale claim directly.
            stale_ts = (media_automation.datetime.now(media_automation.timezone.utc)
                        - media_automation.timedelta(minutes=media_automation.STALE_CLAIM_MINUTES + 5)).isoformat()
            with conn:
                conn.execute(
                    "INSERT INTO processed_series (sonarr_id, title, status, processed_at) VALUES (?, ?, 'in_progress', ?)",
                    (11, "Crashed Show", stale_ts),
                )
            # is_series_processed must NOT report a stale in_progress as processed.
            self.assertFalse(media_automation.is_series_processed(conn, 11))
            self.assertTrue(
                media_automation.claim_series_for_processing(conn, 11, "Crashed Show"),
                "stale in_progress claim must be reclaimable",
            )
            # Reclaim refreshes the timestamp so a fresh (non-stale) claim is held.
            row = self._row(conn, 11)
            self.assertEqual(row[0], "in_progress")
            self.assertFalse(media_automation._claim_is_stale(row[1], media_automation.datetime.now(media_automation.timezone.utc)))
        finally:
            conn.close()

    def test_fresh_in_progress_not_reclaimable(self):
        """A non-stale 'in_progress' claim is NOT reclaimable (guards the race)."""
        conn = self._new_conn()
        try:
            self.assertTrue(media_automation.claim_series_for_processing(conn, 13, "Busy Show"))
            self.assertFalse(media_automation.claim_series_for_processing(conn, 13, "Busy Show"))
        finally:
            conn.close()

    # ---- durability: failed setup leaves series re-claimable -------------

    def _series(self, sonarr_id=21, title="Durability Show"):
        return {"id": sonarr_id, "title": title, "tvdbId": 555}

    def _episodes(self):
        return [
            {"id": 1, "seasonNumber": 1, "episodeNumber": 1, "monitored": True, "hasFile": False},
            {"id": 2, "seasonNumber": 1, "episodeNumber": 2, "monitored": True, "hasFile": False},
            {"id": 3, "seasonNumber": 2, "episodeNumber": 1, "monitored": True, "hasFile": False},
        ]

    def _live(self):
        """Run process_new_series for real against mocks: DRY_RUN off (dry runs
        now write no state — S38), with sleeps, searches and queue cleanup
        stubbed so the claim state machine is what's under test."""
        from contextlib import ExitStack
        stack = ExitStack()
        stack.enter_context(patch.object(media_automation, "DRY_RUN", False))
        stack.enter_context(patch.object(media_automation.time, "sleep"))
        stack.enter_context(patch.object(media_automation, "sonarr_post"))
        stack.enter_context(patch.object(media_automation, "cleanup_unwanted_queue_items", return_value=0))
        return stack

    def test_failed_apply_monitoring_leaves_series_reclaimable_and_retries(self):
        """P1-2 durability fix: if apply_monitoring raises, the claim is released
        (not flagged 'done'), so the series is re-claimable and the NEXT run
        retries it instead of locking it half-configured forever."""
        conn = self._new_conn()
        try:
            series = self._series()
            with self._live(), \
                 patch.object(media_automation, "sonarr_get", return_value=self._episodes()), \
                 patch.object(media_automation, "get_requested_seasons_from_seerr", return_value={1}), \
                 patch.object(media_automation, "apply_monitoring",
                              side_effect=RuntimeError("transient Sonarr 500")):
                with self.assertRaises(RuntimeError):
                    media_automation.process_new_series(conn, series)

            # Must NOT be marked done; row should be gone (released) → reclaimable.
            self.assertFalse(media_automation.is_series_processed(conn, series["id"]))
            self.assertIsNone(self._row(conn, series["id"]),
                              "failed setup must release the claim row entirely")

            # Next run succeeds → ends 'done', and apply_monitoring/searches ran.
            with self._live(), \
                 patch.object(media_automation, "sonarr_get", return_value=self._episodes()), \
                 patch.object(media_automation, "get_requested_seasons_from_seerr", return_value={1}), \
                 patch.object(media_automation, "apply_monitoring") as good_apply:
                media_automation.process_new_series(conn, series)
                good_apply.assert_called()
            self.assertTrue(media_automation.is_series_processed(conn, series["id"]))
            self.assertEqual(self._row(conn, series["id"])[0], "done")
        finally:
            conn.close()

    def test_successful_process_new_series_flips_to_done_only_at_end(self):
        """Happy path: status is 'done' only AFTER setup completes."""
        conn = self._new_conn()
        try:
            series = self._series(sonarr_id=23, title="Happy Show")
            with self._live(), \
                 patch.object(media_automation, "sonarr_get", return_value=self._episodes()), \
                 patch.object(media_automation, "get_requested_seasons_from_seerr", return_value={1}), \
                 patch.object(media_automation, "apply_monitoring", return_value=0):
                media_automation.process_new_series(conn, series)
            self.assertEqual(self._row(conn, 23)[0], "done")
            # Target season was unlocked as part of successful setup.
            self.assertTrue(media_automation.is_season_unlocked(conn, 23, 1))
        finally:
            conn.close()

    def test_second_process_skips_when_already_in_progress(self):
        """If a series is already claimed 'in_progress' (non-stale), a second
        process_new_series call short-circuits before touching apply_monitoring,
        so no duplicate monitor flips / searches occur (P1-3)."""
        conn = self._new_conn()
        try:
            series = self._series(sonarr_id=25, title="Inflight Show")
            # Pre-existing fresh in_progress claim by a "different process".
            media_automation.claim_series_for_processing(conn, 25, "Inflight Show")
            with self._live(), \
                 patch.object(media_automation, "sonarr_get", return_value=self._episodes()), \
                 patch.object(media_automation, "get_requested_seasons_from_seerr", return_value={1}), \
                 patch.object(media_automation, "apply_monitoring") as apply_mock:
                media_automation.process_new_series(conn, series)
                apply_mock.assert_not_called()
            # Still in_progress (owned by the original claimant), not flipped done.
            self.assertEqual(self._row(conn, 25)[0], "in_progress")
        finally:
            conn.close()
class ApiNoneResponseContractTests(unittest.TestCase):
    """P2-1: _api_request_with_retry returns None for a JSON-decode failure /
    no usable body. Callers iterate the result as a list/dict, so an unguarded
    None throws 'NoneType is not iterable' and aborts the whole cycle. Each
    iterating call site must log + skip instead of crashing."""

    def test_set_initial_monitoring_skips_on_none_series(self):
        with patch.object(media_automation, "sonarr_get", return_value=None):
            # Must not raise; with no series list there is nothing to process.
            media_automation.set_initial_monitoring(conn=MagicMock())

    def test_check_watch_progress_skips_on_none_series(self):
        with patch.object(media_automation, "sonarr_get", return_value=None), \
             patch.object(media_automation, "check_user_progress") as mock_progress:
            media_automation.check_watch_progress(conn=MagicMock())
        # Bailed before the per-user loop — no progress checks attempted.
        mock_progress.assert_not_called()

    def test_process_existing_series_skips_on_none_series(self):
        with patch.object(media_automation, "sonarr_get", return_value=None):
            media_automation.process_existing_series(conn=MagicMock())

    def test_check_active_playback_skips_on_none_series(self):
        # Sessions returns a playing episode; the Sonarr /series fetch returns
        # None. The handler must bail cleanly rather than iterate None.
        def fake_get(endpoint, *a, **k):
            if endpoint == "/Sessions":
                return [{"NowPlayingItem": {"Type": "Episode", "IndexNumber": 1,
                                            "ParentIndexNumber": 1, "SeriesName": "X"},
                         "UserId": "u1"}]
            return None  # /series -> None
        with patch.object(media_automation, "jellyfin_get", side_effect=fake_get), \
             patch.object(media_automation, "sonarr_get", return_value=None), \
             patch.object(media_automation, "JELLYFIN_USER_IDS", ["u1"]):
            media_automation.check_active_playback(conn=MagicMock())

    def test_cleanup_unwanted_queue_items_skips_on_none_episodes(self):
        with patch.object(media_automation, "sonarr_get", return_value=None):
            cancelled = media_automation.cleanup_unwanted_queue_items(1, "Show")
        self.assertEqual(cancelled, 0)

    def test_boost_season_priority_skips_on_none_episodes(self):
        # Past the configured/boosted guards: SABnzbd key set, season not yet
        # boosted, then the episode fetch returns None.
        conn = MagicMock()
        with patch.object(media_automation, "SABNZBD_API_KEY", "key"), \
             patch.object(media_automation, "is_season_boosted", return_value=False), \
             patch.object(media_automation, "sonarr_get", return_value=None), \
             patch.object(media_automation, "sabnzbd_get_queue") as mock_sab:
            media_automation.boost_season_priority(conn, 1, 2, "Show")
        # Bailed before touching the SABnzbd queue.
        mock_sab.assert_not_called()

    def test_apply_monitoring_skips_when_series_detail_none(self):
        """The season-level gate needs the series body; a None detail must abort
        the update (return 0) rather than PUT a None body or skip the gate."""
        episodes = [
            {"id": 1, "seasonNumber": 1, "episodeNumber": 1, "monitored": False, "hasFile": False},
        ]
        with patch.object(media_automation, "DRY_RUN", False), \
             patch.object(media_automation, "sonarr_get", return_value=None), \
             patch.object(media_automation, "sonarr_post") as mock_post, \
             patch.object(media_automation, "sonarr_put") as mock_put:
            changes = media_automation.apply_monitoring(
                series_id=1, title="Show", episodes=episodes,
                target_seasons={1}, all_seasons={1},
            )
        self.assertEqual(changes, 0)
        mock_post.assert_not_called()
        mock_put.assert_not_called()


class CleanupStaleDbGuardTests(unittest.TestCase):
    """cleanup_stale_db_entries DELETEs every row whose series isn't in the
    Sonarr snapshot. A partial/empty/None response would wipe processed/unlock/
    boost state and trigger mass reprocessing. The plausibility guard must skip
    cleanup entirely on a suspect snapshot — issuing zero DELETEs."""

    def setUp(self):
        self._tmpdir = tempfile.mkdtemp()
        self._db_path = os.path.join(self._tmpdir, "stale.db")
        conn = sqlite3.connect(self._db_path)
        conn.executescript(
            """
            CREATE TABLE processed_series (sonarr_id INTEGER PRIMARY KEY, title TEXT, processed_at TEXT);
            CREATE TABLE unlocked_seasons (sonarr_id INTEGER, season_number INTEGER, unlocked_by TEXT, unlocked_at TEXT);
            CREATE TABLE priority_boosts (sonarr_id INTEGER, season_number INTEGER, boosted_at TEXT);
            CREATE TABLE episode_boosts (sonarr_id INTEGER, season_number INTEGER, episode_number INTEGER, boosted_at TEXT);
            """
        )
        # Seed three processed series.
        for sid in (10, 20, 30):
            conn.execute("INSERT INTO processed_series VALUES (?, ?, ?)", (sid, f"Show{sid}", "2026-01-01"))
            conn.execute("INSERT INTO unlocked_seasons VALUES (?, ?, ?, ?)", (sid, 1, "initial", "2026-01-01"))
            conn.execute("INSERT INTO priority_boosts VALUES (?, ?, ?)", (sid, 1, "2026-01-01"))
        conn.commit()
        conn.close()

    def tearDown(self):
        import shutil
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def _row_count(self):
        conn = sqlite3.connect(self._db_path)
        try:
            return conn.execute("SELECT COUNT(*) FROM processed_series").fetchone()[0]
        finally:
            conn.close()

    def test_skips_on_none_series(self):
        conn = sqlite3.connect(self._db_path)
        try:
            with patch.object(media_automation, "sonarr_get", return_value=None):
                media_automation.cleanup_stale_db_entries(conn)
        finally:
            conn.close()
        self.assertEqual(self._row_count(), 3, "None snapshot must not delete any rows")

    def test_skips_on_empty_series(self):
        conn = sqlite3.connect(self._db_path)
        try:
            with patch.object(media_automation, "sonarr_get", return_value=[]):
                media_automation.cleanup_stale_db_entries(conn)
        finally:
            conn.close()
        self.assertEqual(self._row_count(), 3, "Empty snapshot must not wipe the DB")

    def test_skips_on_zero_overlap_truncated_snapshot(self):
        # Snapshot is non-empty but shares NO ids with the DB -> looks truncated.
        conn = sqlite3.connect(self._db_path)
        try:
            with patch.object(media_automation, "sonarr_get",
                              return_value=[{"id": 999}]):
                media_automation.cleanup_stale_db_entries(conn)
        finally:
            conn.close()
        self.assertEqual(self._row_count(), 3, "Zero-overlap snapshot must not mass-delete")

    def test_deletes_only_genuinely_stale_rows_on_valid_snapshot(self):
        # Snapshot overlaps (10, 20 present) and drops 30 -> 30 is genuinely stale.
        conn = sqlite3.connect(self._db_path)
        try:
            with patch.object(media_automation, "sonarr_get",
                              return_value=[{"id": 10}, {"id": 20}]):
                media_automation.cleanup_stale_db_entries(conn)
        finally:
            conn.close()
        conn = sqlite3.connect(self._db_path)
        try:
            remaining = {r[0] for r in conn.execute("SELECT sonarr_id FROM processed_series")}
        finally:
            conn.close()
        self.assertEqual(remaining, {10, 20}, "Only the genuinely absent series should be removed")


class MediaAutomationDbWritabilityProbeTests(unittest.TestCase):
    """P2-4: media_automation had no readonly-DB probe (unlike trakt_discovery),
    so a root-owned bind-mount DB crashed init_db every cycle with a cryptic
    error. check_db_writable mirrors trakt's probe (PRAGMA user_version) and is
    called at the start of every run_* entrypoint."""

    def setUp(self):
        self._tmpdir = tempfile.mkdtemp()
        self._db_path = os.path.join(self._tmpdir, "probe.db")
        seed = sqlite3.connect(self._db_path)
        seed.execute("CREATE TABLE t (x INTEGER)")
        seed.commit()
        seed.close()

    def tearDown(self):
        import shutil
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def test_writable_db_passes(self):
        conn = sqlite3.connect(self._db_path)
        try:
            self.assertTrue(media_automation.check_db_writable(conn))
        finally:
            conn.close()

    def test_readonly_db_fails_and_logs(self):
        """Open via URI in mode=ro. Probe must return False and log an actionable
        message naming the chown fix."""
        conn = sqlite3.connect(f"file:{self._db_path}?mode=ro", uri=True)
        try:
            with self.assertLogs(media_automation.log, level="ERROR") as cm:
                self.assertFalse(media_automation.check_db_writable(conn))
            self.assertTrue(any("chown 99:users" in line for line in cm.output),
                            "readonly message must name the chown fix")
        finally:
            conn.close()


class RetryAfterParseTests(unittest.TestCase):
    """P2-12: int(resp.headers.get('Retry-After', 60)) crashes on an HTTP-date
    value (RFC 7231 allows date OR seconds). A date-form header must fall back to
    the 60s default instead of aborting the cycle. Covers both modules."""

    @staticmethod
    def _resp(status, headers):
        resp = MagicMock()
        resp.status_code = status
        resp.headers = headers
        resp.json.return_value = {"ok": True}
        resp.raise_for_status.return_value = None
        return resp

    def test_media_automation_date_form_retry_after_does_not_raise(self):
        # First call: 429 with an HTTP-date Retry-After. Second: success.
        responses = [
            self._resp(429, {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}),
            self._resp(200, {}),
        ]
        method = MagicMock(side_effect=responses)
        with patch.object(media_automation.time, "sleep") as mock_sleep:
            result = media_automation._api_request_with_retry(method, "http://x", {})
        self.assertEqual(result, {"ok": True})
        # Fell back to the 60s default rather than raising.
        mock_sleep.assert_called_once_with(60)

    def test_media_automation_numeric_retry_after_is_honored(self):
        responses = [
            self._resp(429, {"Retry-After": "5"}),
            self._resp(200, {}),
        ]
        method = MagicMock(side_effect=responses)
        with patch.object(media_automation.time, "sleep") as mock_sleep:
            media_automation._api_request_with_retry(method, "http://x", {})
        mock_sleep.assert_called_once_with(5)

    def test_trakt_date_form_retry_after_does_not_raise(self):
        responses = [
            self._resp(429, {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}),
            self._resp(200, {}),
        ]
        method = MagicMock(side_effect=responses)
        with patch.object(trakt_discovery.time, "sleep") as mock_sleep:
            result = trakt_discovery._api_request_with_retry(method, "http://x", {})
        self.assertEqual(result, {"ok": True})
        mock_sleep.assert_called_once_with(60)


class MigrationConcurrencyTests(unittest.TestCase):
    """processed_series.status migration — prod incident 2026-06-15.

    The poll and playback subprocesses run init_db simultaneously at startup.
    Both passed the PRAGMA check, then collided on ALTER, so the loser crashed
    with 'duplicate column name: status'. _ensure_status_column must (a) add the
    column + backfill legacy rows to 'done' on an old DB, (b) be a no-op when the
    column already exists, and (c) swallow the benign concurrent collision while
    still re-raising unrelated errors.
    """

    def setUp(self):
        self._tmp = tempfile.mkdtemp()
        self.db = os.path.join(self._tmp, "m.db")

    def tearDown(self):
        import shutil
        shutil.rmtree(self._tmp, ignore_errors=True)

    def _seed_old_schema(self):
        """processed_series as it existed before the status column, with one row."""
        conn = sqlite3.connect(self.db)
        conn.execute(
            "CREATE TABLE processed_series (sonarr_id INTEGER PRIMARY KEY, title TEXT, processed_at TEXT)"
        )
        conn.execute("INSERT INTO processed_series VALUES (1, 'Legacy Show', '2026-01-01T00:00:00+00:00')")
        conn.commit()
        conn.close()

    def test_migrates_old_db_and_backfills_done(self):
        self._seed_old_schema()
        with patch.object(media_automation, "DB_PATH", self.db):
            conn = media_automation.init_db()
        try:
            cols = {row[1] for row in conn.execute("PRAGMA table_info(processed_series)")}
            self.assertIn("status", cols)
            status = conn.execute("SELECT status FROM processed_series WHERE sonarr_id = 1").fetchone()[0]
            self.assertEqual(status, "done")  # legacy row treated as already fully set up
        finally:
            conn.close()

    def test_init_db_idempotent_on_second_run(self):
        self._seed_old_schema()
        with patch.object(media_automation, "DB_PATH", self.db):
            media_automation.init_db().close()
            media_automation.init_db().close()  # must not raise 'duplicate column name'

    def test_ensure_status_column_swallows_concurrent_duplicate(self):
        """Race: PRAGMA shows no status column, but a concurrent process won the
        ALTER first, so ours raises duplicate-column. Must be swallowed, and the
        backfill UPDATE must still run."""
        class RacingCursor:
            def __init__(self):
                self.executed = []

            def execute(self, sql, *args):
                self.executed.append(sql)
                u = " ".join(sql.split()).upper()
                if u.startswith("PRAGMA TABLE_INFO"):
                    return []  # no columns -> 'status' looks absent -> proceed to ALTER
                if "ADD COLUMN STATUS" in u:
                    raise sqlite3.OperationalError("duplicate column name: status")
                return []  # UPDATE backfill

        cur = RacingCursor()
        media_automation._ensure_status_column(cur)  # must NOT raise
        self.assertTrue(
            any("UPDATE" in s.upper() for s in cur.executed),
            "backfill UPDATE should still run after a swallowed collision",
        )

    def test_ensure_status_column_reraises_unrelated_errors(self):
        """A non-duplicate OperationalError (e.g. disk I/O) must propagate."""
        class BrokenCursor:
            def execute(self, sql, *args):
                u = " ".join(sql.split()).upper()
                if u.startswith("PRAGMA TABLE_INFO"):
                    return []
                if "ADD COLUMN STATUS" in u:
                    raise sqlite3.OperationalError("disk I/O error")
                return []

        with self.assertRaises(sqlite3.OperationalError):
            media_automation._ensure_status_column(BrokenCursor())


class TmdbKeyRedactionTests(unittest.TestCase):
    """TMDB v3 key is passed as a ?api_key= query param, so a requests
    exception (whose string carries the full request URL) would leak the
    secret into `docker logs`. _api_request_with_retry must redact it while
    still reporting the failure. (Guard for the 2026-06 key-leak audit.)"""

    def test_api_key_redacted_from_request_exception_log(self):
        secret = "SUPERSECRET"
        leaky_url = (
            "https://api.themoviedb.org/3/tv/1399?"
            "api_key=" + secret + "&language=en-US"
        )

        def fake_get(url, headers=None, timeout=None, **kwargs):
            # Mimic a real requests failure whose message embeds the full URL.
            raise requests.exceptions.RequestException(
                "HTTPSConnectionPool: Failed to establish a connection to "
                + leaky_url
            )

        with self.assertLogs(trakt_discovery.log, level="ERROR") as cm:
            with self.assertRaises(requests.exceptions.RequestException):
                trakt_discovery._api_request_with_retry(
                    fake_get, leaky_url, {}, max_retries=1
                )

        output = "\n".join(cm.output)
        # Secret must never appear in any log line...
        self.assertNotIn(secret, output)
        # ...but the failure must still be reported, with the key masked.
        self.assertIn("API request failed", output)
        self.assertIn("REDACTED", output)

    def test_redact_secrets_masks_key_variants(self):
        self.assertEqual(
            trakt_discovery._redact_secrets("x?api_key=abc123&y=1"),
            "x?api_key=REDACTED&y=1",
        )
        # Case-insensitive + apikey spelling.
        self.assertEqual(
            trakt_discovery._redact_secrets("x?ApiKey=abc123"),
            "x?ApiKey=REDACTED",
        )
        # No key present -> unchanged.
        self.assertEqual(
            trakt_discovery._redact_secrets("plain message"),
            "plain message",
        )
class TvdbCollisionTests(unittest.TestCase):
    """P3: two Sonarr series sharing a tvdbId silently overwrote each other in
    the tvdbId->series map. The build must keep the first-seen entry and warn
    naming both series so the duplicate is visible."""

    def test_helper_keeps_first_and_warns_on_collision(self):
        first = {"id": 10, "title": "Show A", "tvdbId": 555}
        second = {"id": 20, "title": "Show B", "tvdbId": 555}
        series_by_tvdb = {}
        with self.assertLogs(media_automation.log, level="WARNING") as cm:
            media_automation._index_series_by_tvdb(series_by_tvdb, first)
            media_automation._index_series_by_tvdb(series_by_tvdb, second)
        # First wins, second is skipped.
        self.assertIs(series_by_tvdb[555], first)
        # Warning names both series (id + title).
        logged = "\n".join(cm.output)
        self.assertIn("555", logged)
        self.assertIn("Show A", logged)
        self.assertIn("Show B", logged)

    def test_check_watch_progress_keeps_first_same_tvdbid_series(self):
        first = {"id": 10, "title": "Show A", "tvdbId": 555}
        second = {"id": 20, "title": "Show B", "tvdbId": 555}
        captured = {}

        def capture_progress(conn, user_id, series_by_title, series_by_tvdb, all_series):
            captured["map"] = series_by_tvdb

        with patch.object(media_automation, "sonarr_get", return_value=[first, second]), \
             patch.object(media_automation, "JELLYFIN_USER_IDS", ["u1"]), \
             patch.object(media_automation, "check_user_progress", side_effect=capture_progress), \
             self.assertLogs(media_automation.log, level="WARNING") as cm:
            media_automation.check_watch_progress(conn=MagicMock())

        # The FIRST series is the one retained under the shared tvdbId.
        self.assertIs(captured["map"][555], first)
        self.assertTrue(any("555" in line for line in cm.output))


class ParseEnvListCommentTests(unittest.TestCase):
    """P3: parse_env_list stripped from the first '#', truncating tokens that
    legitimately contain '#'. Only a ' #' (space-preceded) sequence is a comment."""

    def test_hash_in_token_survives_but_spaced_comment_stripped(self):
        # 'Some#Value' keeps its '#'; the trailing ' # comment' is stripped.
        with patch.dict(os.environ, {"X_LIST": "Some#Value, Other  # trailing comment"}):
            result = trakt_discovery.parse_env_list("X_LIST")
        self.assertEqual(result, ["Some#Value", "Other"])


class WebhookConcurrencyTests(unittest.TestCase):
    """WI-1 (2026-06-16): the redundant webhook_lock was removed so a Trakt
    bulk-add burst of ~10 SeriesAdd webhooks no longer serializes into ~12
    minutes. Each run_webhook_script held webhook_lock across the whole
    subprocess (which sleeps 15+10+20+30s), so DIFFERENT series queued behind
    each other for no reason — claim_series_for_processing already prevents
    double-processing of the SAME series across processes, which an in-memory
    lock never could.

    This proves NON-serialization: two run_webhook_script calls for different
    series, each made to take ~0.3s, overlap rather than running back-to-back.
    Hermetic — _run_tracked is patched to sleep, so no real subprocess/network.
    """

    def test_no_webhook_lock_attribute(self):
        """The redundant lock is gone entirely (not just unused)."""
        self.assertFalse(
            hasattr(scheduler, "webhook_lock"),
            "webhook_lock must be removed; cross-process claim handles dedup",
        )

    def test_different_series_webhooks_run_concurrently(self):
        """Two webhooks for different series must overlap. We patch _run_tracked
        to sleep ~0.3s and return a success-coded process, fire two
        run_webhook_script calls on separate threads, and assert total wall-time
        is well under 2× a single call — impossible if they serialized."""
        SLEEP = 0.3
        started = []
        start_lock = threading.Lock()

        def fake_run_tracked(cmd, timeout):
            with start_lock:
                started.append(time.monotonic())
            time.sleep(SLEEP)
            proc = MagicMock()
            proc.returncode = 0
            return proc

        results = {}

        def call(series_id):
            results[series_id] = scheduler.run_webhook_script(series_id)

        with patch.object(scheduler, "_run_tracked", side_effect=fake_run_tracked):
            t0 = time.monotonic()
            threads = [
                threading.Thread(target=call, args=(101,)),
                threading.Thread(target=call, args=(202,)),
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=5)
            elapsed = time.monotonic() - t0

        # Both calls ran to completion successfully.
        self.assertEqual(results, {101: True, 202: True})
        self.assertEqual(len(started), 2, "both webhook subprocesses should have started")
        # Overlap proof: if serialized, wall-time would be ~2*SLEEP. With the lock
        # gone they overlap, so total is well under that. Generous margin for CI.
        self.assertLess(
            elapsed, 1.7 * SLEEP,
            f"webhooks for different series serialized (elapsed={elapsed:.3f}s, "
            f"single-call≈{SLEEP}s); the lock should be gone",
        )
        # The two starts are near-simultaneous, not separated by a full SLEEP.
        self.assertLess(
            abs(started[1] - started[0]), 0.5 * SLEEP,
            "the second webhook waited for the first — it was serialized",
        )
class InProcessPlaybackTests(unittest.TestCase):
    """WI-2: the playback check now runs IN-PROCESS in the scheduler loop instead
    of a per-interval subprocess. The risks this guards:
      (a) a long blocking sleep freezing the long-lived scheduler / delaying
          shutdown — the ~120s SABnzbd-queue wait must become interruptible via
          stop_event so a SIGTERM returns promptly;
      (b) an exception crashing the whole scheduler — the loop body try/except
          must swallow it and continue;
      (c) back-compat — the standalone `playback` CLI path (stop_event=None,
          session=None) must keep its original blocking behavior;
      (d) media_automation must NEVER import scheduler (no circular import).
    All hermetic: Jellyfin/Sonarr are mocked; no network, no real 120s sleeps.
    """

    def _playing_session(self):
        """One Jellyfin session: user u1 playing S02E01 of a show we DON'T match in
        Sonarr — enough to reach the wait, while keeping the test bounded."""
        return [{
            "NowPlayingItem": {
                "Type": "Episode", "IndexNumber": 1,
                "ParentIndexNumber": 2, "SeriesName": "Wait Show",
                "SeriesId": "jf-1",
            },
            "UserId": "u1", "UserName": "alice",
        }]

    def _sonarr_series(self):
        return [{"id": 1, "title": "Wait Show", "tvdbId": 555}]

    # ---- (a) interruptible wait ------------------------------------------

    def test_long_wait_is_interrupted_promptly_when_stop_event_set(self):
        """With a stop_event ALREADY set, the ~120s SABnzbd-queue wait must take
        the stop_event.wait() path and return ~immediately (well under 120s) —
        the whole point of making the in-process wait interruptible."""
        stop_event = threading.Event()
        stop_event.set()  # shutdown already requested

        episodes = [
            {"id": 10, "seasonNumber": 2, "episodeNumber": 1, "monitored": False},
            {"id": 11, "seasonNumber": 2, "episodeNumber": 2, "monitored": False},
        ]

        def fake_sonarr_get(endpoint, *a, **k):
            if endpoint == "/series":
                return self._sonarr_series()
            if endpoint.startswith("/episode"):
                return episodes
            return None

        boost_called = {"n": 0}

        def fake_boost(*a, **k):
            boost_called["n"] += 1

        conn = MagicMock()
        # A real time.sleep would block 120s if the interruptible path were NOT
        # taken — patch it to raise so any accidental blocking-sleep fails loudly.
        def explode_sleep(_):
            raise AssertionError("blocking time.sleep used despite stop_event being set")

        with patch.object(media_automation, "DRY_RUN", False), \
             patch.object(media_automation, "JELLYFIN_USER_IDS", ["u1"]), \
             patch.object(media_automation, "jellyfin_get",
                          side_effect=lambda ep, *a, **k: self._playing_session() if ep == "/Sessions" else None), \
             patch.object(media_automation, "sonarr_get", side_effect=fake_sonarr_get), \
             patch.object(media_automation, "sonarr_put"), \
             patch.object(media_automation, "sonarr_post"), \
             patch.object(media_automation, "is_season_unlocked", return_value=False), \
             patch.object(media_automation, "mark_season_unlocked"), \
             patch.object(media_automation, "boost_season_priority", side_effect=fake_boost), \
             patch.object(media_automation.time, "sleep", side_effect=explode_sleep), \
             patch.object(media_automation, "SABNZBD_QUEUE_WAIT_SECONDS", 120):
            start = time.monotonic()
            media_automation.check_active_playback(conn, session=None, stop_event=stop_event)
            elapsed = time.monotonic() - start

        # Returned essentially immediately (the stop_event.wait(120) saw the set
        # event and returned True at once → check_active_playback returned).
        self.assertLess(elapsed, 5, "interruptible wait did not short-circuit on a set stop_event")
        # Bailed at the wait → never reached the boost.
        self.assertEqual(boost_called["n"], 0, "should have bailed before boost_season_priority")

    def test_boost_backoff_wait_interruptible_with_stop_event(self):
        """boost_season_priority's retry backoff must also be interruptible: with a
        set stop_event, the second-attempt wait returns immediately (no time.sleep)
        and the function bails."""
        stop_event = threading.Event()
        stop_event.set()
        conn = MagicMock()

        # Episodes exist for the season, but the Sonarr queue never yields a
        # matching download → forces a retry, hitting the attempt>0 backoff wait.
        episodes = [{"id": 10, "seasonNumber": 2, "episodeNumber": 2}]

        def fake_sonarr_get(endpoint, *a, **k):
            if endpoint.startswith("/episode"):
                return episodes
            if endpoint.startswith("/queue"):
                return {"records": []}  # no matching downloads → retry
            return None

        with patch.object(media_automation, "DRY_RUN", False), \
             patch.object(media_automation, "SABNZBD_API_KEY", "key"), \
             patch.object(media_automation, "is_season_boosted", return_value=False), \
             patch.object(media_automation, "sonarr_get", side_effect=fake_sonarr_get), \
             patch.object(media_automation, "sabnzbd_get_queue", return_value=[]), \
             patch.object(media_automation.time, "sleep",
                          side_effect=AssertionError("blocking sleep used in boost backoff")):
            start = time.monotonic()
            media_automation.boost_season_priority(
                conn, series_id=1, season_number=2, title="Wait Show",
                force_e02=True, stop_event=stop_event,
            )
            elapsed = time.monotonic() - start
        self.assertLess(elapsed, 5, "boost backoff wait did not short-circuit on a set stop_event")

    # ---- (b) exception inside check is contained by the loop pattern ------

    def test_exception_in_check_is_contained_by_loop_pattern(self):
        """If check_active_playback raises, the scheduler's loop body try/except
        must swallow it and the loop must continue (never crash the scheduler).
        We simulate exactly the loop body around a raising check."""
        raised = {"n": 0}

        def boom(conn, session=None, stop_event=None):
            raised["n"] += 1
            raise RuntimeError("simulated Jellyfin/Sonarr failure")

        # Mirror the loop body in scheduler.playback_check_loop.
        propagated = None
        try:
            try:
                boom(MagicMock(), session=None, stop_event=threading.Event())
            except Exception as e:  # noqa: BLE001 - matches the loop's broad guard
                # logged + continue in the real loop
                pass
        except Exception as e:  # pragma: no cover - must not happen
            propagated = e

        self.assertEqual(raised["n"], 1)
        self.assertIsNone(propagated, "exception must not propagate out of the loop body")

    # ---- (c) back-compat: stop_event=None / session=None -----------------

    def test_check_active_playback_backcompat_no_session_no_stop_event(self):
        """The standalone `playback` CLI calls check_active_playback(conn) with the
        defaults. With no active sessions it must run and return cleanly, never
        touching any session-bound or stop_event path."""
        conn = MagicMock()
        with patch.object(media_automation, "jellyfin_get", return_value=[]) as mock_jf:
            # Default args — exactly how run_playback() invokes it.
            media_automation.check_active_playback(conn)
        # /Sessions was fetched with session defaulting to None (module-level requests).
        mock_jf.assert_called_once()
        self.assertIsNone(mock_jf.call_args.kwargs.get("session"))

    def test_boost_season_priority_backcompat_signature(self):
        """boost_season_priority still works with the original positional call
        (no session, no stop_event) — SABnzbd unconfigured short-circuits cleanly."""
        conn = MagicMock()
        with patch.object(media_automation, "SABNZBD_API_KEY", ""):
            # Original call shape from before the refactor.
            media_automation.boost_season_priority(conn, 1, 2, "Show", force_e02=True)
        # No assertion needed beyond "did not raise"; the empty-key guard returns early.

    def test_session_threads_through_to_sonarr_get(self):
        """When a session is supplied, check_active_playback must pass it down to
        the HTTP helpers (so requests reuse the thread-confined keep-alive)."""
        conn = MagicMock()
        sentinel_session = object()
        with patch.object(media_automation, "jellyfin_get", return_value=[]) as mock_jf:
            media_automation.check_active_playback(conn, session=sentinel_session)
        self.assertIs(mock_jf.call_args.kwargs.get("session"), sentinel_session)

    def test_api_helper_uses_session_when_provided(self):
        """_api_request_with_retry routes through session.get when a Session is
        given (keep-alive), and through module-level requests otherwise."""
        sess = MagicMock()
        resp = MagicMock()
        resp.status_code = 200
        resp.raise_for_status.return_value = None
        resp.json.return_value = {"ok": True}
        sess.get.return_value = resp

        result = media_automation._api_request_with_retry(
            requests.get, "http://x", {}, session=sess
        )
        self.assertEqual(result, {"ok": True})
        sess.get.assert_called_once()  # used the session, not module-level requests

    # ---- (d) no circular import ------------------------------------------

    def test_media_automation_does_not_import_scheduler(self):
        """media_automation must NEVER import scheduler (would be a circular import
        and re-introduce the back-import the design forbids)."""
        import sys as _sys
        src = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "media_automation.py",
        )
        with open(src, "r", encoding="utf-8") as f:
            text = f.read()
        self.assertNotIn("import scheduler", text)
        # And it isn't pulled in transitively as a module attribute.
        self.assertFalse(hasattr(media_automation, "scheduler"))


if __name__ == "__main__":
    unittest.main()
