"""Trakt list paging (v1.13.1).

Since mid-2026 Trakt sends only the first 100 items of a long list unless each
page is requested. Discovery read one page, so it knew at most 100 watched movies
and 100 watched shows, and kept requesting titles that had already been seen.
"""
import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DATA_DIR", "/tmp/media-automation-tests")

import trakt_discovery


def _movies(first, count):
    return [{"movie": {"title": f"Movie {n}", "year": 2020, "ids": {"trakt": n, "tmdb": n}}}
            for n in range(first, first + count)]


class FakeTrakt:
    """Serves `items` in pages the way Trakt does, and records every request."""

    def __init__(self, items, max_limit=250, fail_on_page=None, error=None):
        self.items, self.max_limit = items, max_limit
        self.fail_on_page, self.error = fail_on_page, error
        self.requests = []

    def __call__(self, endpoint, params=None, auth_required=False, conn=None):
        params = params or {}
        self.requests.append((endpoint, params))
        page = params.get("page", 1)
        if page == self.fail_on_page:
            if self.error:
                raise self.error
            return None
        size = min(int(params.get("limit", 100)), self.max_limit)
        return self.items[(page - 1) * size:page * size]


class TraktGetAllTests(unittest.TestCase):
    def test_reads_every_page(self):
        trakt = FakeTrakt(_movies(1, 620))
        with patch.object(trakt_discovery, "trakt_get", side_effect=trakt):
            items = trakt_discovery.trakt_get_all("/users/me/watched/movies",
                                                  params={"extended": "full"}, auth_required=True)
        self.assertEqual([i["movie"]["ids"]["trakt"] for i in items], list(range(1, 621)))
        self.assertEqual([p["page"] for _, p in trakt.requests], [1, 2, 3, 4])
        self.assertTrue(all(p["limit"] == 250 and p["extended"] == "full" for _, p in trakt.requests))

    def test_smaller_pages_than_requested(self):
        """Trakt may cap `limit` lower than asked; a short page is not the end."""
        trakt = FakeTrakt(_movies(1, 230), max_limit=100)
        with patch.object(trakt_discovery, "trakt_get", side_effect=trakt):
            items = trakt_discovery.trakt_get_all("/users/me/watched/movies")
        self.assertEqual(len(items), 230)

    def test_empty_list(self):
        with patch.object(trakt_discovery, "trakt_get", side_effect=FakeTrakt([])):
            self.assertEqual(trakt_discovery.trakt_get_all("/users/me/ratings/movies"), [])

    def test_endpoint_that_ignores_paging_is_not_duplicated(self):
        with patch.object(trakt_discovery, "trakt_get", return_value=_movies(1, 3)) as m:
            items = trakt_discovery.trakt_get_all("/users/me/ratings/movies")
        self.assertEqual(len(items), 3)
        self.assertEqual(m.call_count, 2)

    def test_failed_page_returns_none_not_a_partial_list(self):
        trakt = FakeTrakt(_movies(1, 620), fail_on_page=3)
        with patch.object(trakt_discovery, "trakt_get", side_effect=trakt):
            self.assertIsNone(trakt_discovery.trakt_get_all("/users/me/watched/movies"))

    def test_error_on_a_later_page_is_not_swallowed(self):
        trakt = FakeTrakt(_movies(1, 620), fail_on_page=2, error=RuntimeError("502"))
        with patch.object(trakt_discovery, "trakt_get", side_effect=trakt):
            with self.assertRaises(RuntimeError):
                trakt_discovery.trakt_get_all("/users/me/watched/movies")

    def test_endless_list_stops_and_counts_as_failed(self):
        pages = iter(range(1, 10_000))
        with patch.object(trakt_discovery, "TRAKT_MAX_PAGES", 5), \
             patch.object(trakt_discovery, "trakt_get", side_effect=lambda *a, **k: _movies(next(pages), 1)) as m:
            self.assertIsNone(trakt_discovery.trakt_get_all("/x"))
        self.assertEqual(m.call_count, 5)


class FullHistoryTests(unittest.TestCase):
    """The places that need the whole list actually get it."""

    def setUp(self):
        trakt_discovery._ai_cache.clear()

    def tearDown(self):
        trakt_discovery._ai_cache.clear()

    def test_movie_beyond_the_first_page_counts_as_watched(self):
        """The bug itself: an old watched movie must be skipped, not requested."""
        old_favourite = _movies(500, 1)[0]
        with patch.object(trakt_discovery, "trakt_get", side_effect=FakeTrakt(_movies(1, 620))):
            watched = trakt_discovery.fetch_watched_ids(conn=None)
        self.assertEqual(len(watched["movie"]), 620)

        with patch.object(trakt_discovery, "is_already_discovered", return_value=False), \
             patch.object(trakt_discovery, "record_discovered") as record, \
             patch.object(trakt_discovery, "request_via_seerr") as request:
            count = trakt_discovery.process_discovered_item(
                MagicMock(), old_favourite, "movie", "trending", 0, 2, watched_ids=watched)
        self.assertEqual(count, 0)
        request.assert_not_called()
        self.assertEqual(record.call_args.args[6], "skipped_watched")

    def test_one_failed_page_blocks_requests(self):
        """Half a history must read as 'unknown' (None), which stops requests."""
        with patch.object(trakt_discovery, "trakt_get", side_effect=FakeTrakt(_movies(1, 620), fail_on_page=2)):
            watched = trakt_discovery.fetch_watched_ids(conn=None)
        self.assertIsNone(watched["movie"])

    def test_ai_sees_the_whole_history(self):
        with patch.object(trakt_discovery, "trakt_get", side_effect=FakeTrakt(_movies(1, 620))):
            items = trakt_discovery._fetch_watched_items(None, "movie")
        self.assertEqual(len(items), 620)

    def test_watchlist_is_read_in_full(self):
        with patch.object(trakt_discovery, "trakt_get", side_effect=FakeTrakt(_movies(1, 300))):
            self.assertEqual(len(trakt_discovery.fetch_list(None, "watchlist", "movie")), 300)

    def test_rankings_are_still_one_request(self):
        """Trending has thousands of entries; only the configured top N is wanted."""
        trakt = FakeTrakt(_movies(1, 5000))
        with patch.object(trakt_discovery, "TRAKT_ITEMS_PER_LIST", 50), \
             patch.object(trakt_discovery, "trakt_get", side_effect=trakt):
            self.assertEqual(len(trakt_discovery.fetch_list(None, "trending", "movie")), 50)
        self.assertEqual(len(trakt.requests), 1)

    def test_taste_profile_gets_every_rating(self):
        with patch.object(trakt_discovery, "GEMINI_API_KEY", "k"), \
             patch.object(trakt_discovery, "AI_PROFILE", True), \
             patch.object(trakt_discovery, "_fetch_watched_items", return_value=[]), \
             patch.object(trakt_discovery, "_fetch_tmdb_trending", return_value={}), \
             patch.object(trakt_discovery.taste_profile, "build_and_render",
                          side_effect=RuntimeError("stop here")) as build:
            trakt_discovery.fetch_ai_list(None, "movie")
        self.assertIs(build.call_args.kwargs["trakt_get"], trakt_discovery.trakt_get_all)


if __name__ == "__main__":
    unittest.main()
