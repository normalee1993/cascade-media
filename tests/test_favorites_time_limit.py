"""A used-up time limit (media_automation.call_policy) ends a favorites pass
quietly: nothing counts as failed, nothing backs off, no alert, and the next
pass carries on where this one stopped."""

import unittest
from unittest.mock import patch

from tests.test_favorites import AUTO, REMUX, USER, FavoritesTestCase, _jf_movie, _jf_series

import favorites
import media_automation


class TimeLimitTests(FavoritesTestCase):
    def setUp(self):
        super().setUp()
        for n in (1, 2, 3):
            self.stack.add_movie(100 + n, f"Example Film {n}", 1000 + n, AUTO)
        self.stack.favs[USER] = [_jf_movie(f"Example Film {n}", 1000 + n) for n in (1, 2, 3)]

    def stop_at(self, name, match, exc=None, times=1):
        """Let the call `name` whose endpoint contains `match` hit the limit, `times` times."""
        real, left = getattr(self.stack, name), [1] * times

        def call(endpoint, *args, **kwargs):
            if match in endpoint and left:
                left.pop()
                raise exc or media_automation.BudgetExceeded("time is up")
            return real(endpoint, *args, **kwargs)
        return patch.object(media_automation, name, call)

    def assert_quiet(self, summary):
        self.assertEqual(summary["failed"], [])
        self.assertEqual(favorites._state["unmatched"], {})
        self.alerts.assert_not_called()

    def test_the_rest_follows_in_the_next_pass(self):
        with self.stop_at("radarr_get", "tmdbId=1002"):
            first = self.run_pass()
        self.assertEqual(first["upgraded"], ["Example Film 1"])
        self.assert_quiet(first)
        self.assertEqual(self.run_pass()["upgraded"], ["Example Film 2", "Example Film 3"])

    def test_every_place_that_can_run_out_of_time(self):
        for name, match in (("jellyfin_get", "/Items"), ("jellyfin_get", f"/Users/{USER}"),
                            ("radarr_get", "/qualityprofile"), ("radarr_get", "/tag"),
                            ("radarr_put", "/movie/editor"), ("radarr_get", "/movie/101"),
                            ("radarr_get", "/queue")):
            with self.subTest(match):
                self.assert_quiet(self.run_with(name, match))
        self.assertEqual({r[2] for r in self.ledger().values()}, {"upgraded"})

    def test_the_downloads_are_looked_at_in_the_next_pass(self):
        """Out of time is not "looked and found nothing", which would have to wait some minutes."""
        self.run_pass()
        for trouble, looked in ((media_automation.BudgetExceeded("time is up"), False), (RuntimeError("down"), True)):
            favorites._state["last_slow_priority"] = None
            with self.stop_at("radarr_get", "/queue", trouble):
                self.assert_quiet(self.run_pass())
            self.assertEqual(favorites._state["last_slow_priority"] is not None, looked, trouble)

    def run_with(self, name, match):
        with self.stop_at(name, match):
            return self.run_pass()

    def test_a_moved_film_is_still_searched_later(self):
        """Radarr moved it, then the time ran out before the search."""
        with self.stop_at("radarr_get", "/movie/101"):
            self.assert_quiet(self.run_pass())
        self.assertEqual(self.stack.movies[101]["qualityProfileId"], REMUX)
        self.assertNotIn(("movie", 1001), self.ledger() or {})
        self.assertIn("Example Film 1", self.run_pass()["upgraded"])
        searched = [w[3]["movieIds"] for w in self.stack.writes if w[2] == "/command"]
        self.assertIn([101], searched)
        self.assertEqual(self.ledger()[("movie", 1001)][2], "upgraded")

    def test_the_last_short_timeout_counts_as_the_limit(self):
        timeout = media_automation.requests.exceptions.ReadTimeout("read timed out")
        with self.stop_at("radarr_get", "tmdbId=1001", timeout), \
             patch.object(media_automation, "_call_timeout", side_effect=media_automation.BudgetExceeded("up")):
            self.assert_quiet(self.run_pass())

    def test_a_real_timeout_is_still_a_failure(self):
        timeout = media_automation.requests.exceptions.ReadTimeout("read timed out")
        with self.stop_at("radarr_get", "tmdbId=1001", timeout), media_automation.call_policy(60):
            summary = self.run_pass()
        self.assertEqual(summary["failed"], ["Example Film 1"])
        self.assertEqual(self.alerts.call_count, 1)

    def test_a_search_that_was_never_sent_has_no_back_off(self):
        with self.stop_at("radarr_post", "/command", times=99):
            self.assert_quiet(self.run_pass())
        self.assertIsNone(self.ledger()[("movie", 1001)][3])
        self.assertEqual(favorites._state["search_retry"], {})
        self.run_pass()
        self.assertIsNotNone(self.ledger()[("movie", 1001)][3])

    def test_shows(self):
        self.stack.favs[USER] = [_jf_series("Example Show", 77)]
        self.stack.add_show(7, "Example Show", 77)
        with self.stop_at("sonarr_get", "tvdbId=77"):
            self.assert_quiet(self.run_pass())
        self.assertEqual(self.run_pass()["tagged"], ["Example Show"])


if __name__ == "__main__":
    unittest.main()
