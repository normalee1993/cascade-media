"""Tests for the copy of Trakt's stars (trakt_ratings.py) and for who is who
(people.py), both new in v1.14.0.

A small Trakt stands where requests hands a finished request to the network. It
pages like the real one: 100 items without `limit`, 250 at most, page numbers in
the X-Pagination-* headers, an empty list after the last page. Jellyfin and Seerr
stand next to it. The database is a real file, the clock is moved by hand.
"""

import importlib
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from urllib.parse import parse_qsl, urlsplit

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
import media_automation as ma
import people
import trakt_ratings
from tests.test_service_helpers import BASE
from tests.test_trakt_client import CLIENT_ID, OLD, Sent, TraktCase, response

ACTIVITIES, MOVIES, SHOWS = "/sync/last_activities", "/sync/ratings/movies", "/sync/ratings/shows"
START = datetime(2031, 3, 5, 10, 20, 30, tzinfo=timezone.utc)  # never near midnight
MIDNIGHT = datetime(2031, 3, 5, tzinfo=timezone.utc)
DOWN = requests.exceptions.ConnectionError("down")
# Every way in which a read can go wrong: none of them means "there are no stars".
BAD_ANSWERS = ((500, {}), (502, "<html>Bad Gateway</html>"), (200, "<html>Hello</html>"), (200, None),
               (200, {"error": "x"}), (401, {}), (429, {}, {"Retry-After": "1"}), DOWN,
               requests.exceptions.ReadTimeout("read timeout=30"))


def stamp(moment):
    """The way Trakt writes a time."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


class StarTrakt:
    """The three addresses the stars come from. Everything else is `unexpected`."""

    def __init__(self, clock):
        self.clock = clock
        self.stars = {"movies": {}, "shows": {}}
        self.told = {"movies": "2030-01-01T00:00:00.000Z", "shows": "2030-01-01T00:00:00.000Z"}
        self.calls, self.unexpected = [], []
        self.broken = {}     # (path, page) or path -> answer
        self.after = None    # called with (path, page) once the answer is made
        self.seconds = 0     # how long each answer takes
        self.most = 250      # titles on one page, whatever was asked for
        self._changes = 0

    # ---- what people do
    def give(self, kind, trakt_id, rating, at=None, tell=True, title=None, **ids):
        """A star. The ids of films and shows are far apart, so a mix-up shows."""
        at = at or self.clock.now(timezone.utc)
        base = {"trakt": trakt_id, "slug": f"example-{trakt_id}", "imdb": f"tt{trakt_id:07}"}
        base |= ({"tmdb": 10_000 + trakt_id} if kind == "movies" else
                 {"tvdb": 20_000 + trakt_id, "tmdb": 30_000 + trakt_id})
        one = kind[:-1]
        self.stars[kind][trakt_id] = {"rated_at": at if isinstance(at, str) else stamp(at), "rating": rating,
                                      "type": one, one: {"title": title or f"Example {one} {trakt_id}",
                                                         "year": 2020, "ids": {**base, **ids}}}
        if tell:
            self.tell(kind)

    def take(self, kind, trakt_id, tell=True):
        del self.stars[kind][trakt_id]
        if tell:
            self.tell(kind)

    def tell(self, kind):
        self._changes += 1
        self.told[kind] = f"{self.clock.now(timezone.utc):%Y-%m-%dT%H:%M:%S}.{self._changes:03}Z"

    # ---- what was asked
    def pages(self, path):
        """The pages of a list that were asked for."""
        return [int(c.query.get("page", 1)) for c in self.calls if c.path == path]

    def asked(self):
        return {c.path for c in self.calls}

    # ---- answers
    def send(self, adapter, request, **kwargs):
        call = Sent(request, kwargs.get("timeout"))
        call.query = dict(parse_qsl(urlsplit(request.url).query))
        self.calls.append(call)
        self.clock.advance(seconds=self.seconds)
        page = int(call.query.get("page", 1))
        reply = self.broken.get((call.path, page), self.broken.get(call.path)) or self._answer(call, page)
        if self.after:
            self.after(call.path, page)
        if isinstance(reply, BaseException):
            raise reply
        return response(*reply, request=request)

    def _answer(self, call, page):
        if call.method != "GET" or call.host != "https://api.trakt.tv" or call.path not in (ACTIVITIES, MOVIES, SHOWS):
            self.unexpected.append(f"{call.method} {call.url}")
            return 404, None
        if call.headers.get("Authorization") != f"Bearer {OLD}" or call.headers.get("trakt-api-key") != CLIENT_ID:
            return 401, None
        if call.path == ACTIVITIES:
            plays = {"watched_at": "2031-03-01T20:00:00.000Z"}
            return 200, {"all": max(self.told.values()), "movies": {**plays, "rated_at": self.told["movies"]},
                         "shows": {"rated_at": self.told["shows"]},
                         "seasons": {"rated_at": "2030-01-01T00:00:00.000Z"},
                         "episodes": {**plays, "rated_at": "2030-01-01T00:00:00.000Z"}}
        rows = sorted(self.stars[call.path.rsplit("/", 1)[1]].values(), key=lambda s: s["rated_at"], reverse=True)
        limit = min(int(call.query.get("limit", 100)), self.most)
        return 200, rows[(page - 1) * limit:page * limit], {
            "X-Pagination-Page": str(page), "X-Pagination-Limit": str(limit),
            "X-Pagination-Page-Count": str(-(-len(rows) // limit)), "X-Pagination-Item-Count": str(len(rows))}


class RatingsCase(TraktCase):
    """A signed-in container, a Trakt with stars, 10:20:30 in the morning."""

    def setUp(self):
        super().setUp()
        self.clock.ahead = START.timestamp() - self.clock._time()
        for p in self.clock.patches(trakt_ratings, people, ma):
            self.patch(p)
        self.patch(patch.dict(os.environ, {"KEEP_MODE": "on", "KEEP_STAR_THRESHOLD": "8"}))
        self.trakt = trakt = StarTrakt(self.clock)
        self.patch(patch.object(requests.adapters.HTTPAdapter, "send",
                                lambda adapter, request, **kw: trakt.send(adapter, request, **kw)))
        self.addCleanup(lambda: self.assertEqual(trakt.unexpected, [], "calls that nobody should make"))
        self.store(days=30)

    def sync(self, **kwargs):
        self.trakt.calls.clear()
        out = trakt_ratings.sync(self.conn, **kwargs)
        self.assertFalse(self.conn.in_transaction, "an open transaction would block every other process")
        return out

    def later(self, **kwargs):
        self.clock.advance(**kwargs)

    def now(self, **kwargs):
        return self.clock.now(timezone.utc) + timedelta(**kwargs)

    def switch_on(self, mode="on"):
        trakt_ratings.note_mode(self.conn, mode)

    def stars(self):
        """{(media type, id): stars} of those that may decide."""
        return {key: rating for key, (rating, _) in trakt_ratings.hand_stars(self.conn).items()}

    def old_stars(self):
        return {key: rating for key, (rating, _) in trakt_ratings.old_hand_stars(self.conn).items()}

    def table(self):
        return self.conn.execute("SELECT * FROM trakt_ratings ORDER BY media_type, trakt_id").fetchall()

    def star_row(self, media_type, trakt_id, columns):
        return self.conn.execute(f"SELECT {columns} FROM trakt_ratings WHERE media_type = ? AND trakt_id = ?",
                                 (media_type, trakt_id)).fetchone()


# ---------------------------------------------------------------- app thumbs
class ThumbTests(unittest.TestCase):
    def test_only_3_7_and_10_at_exactly_midnight(self):
        for rating in range(1, 11):
            for at in ("2031-03-05T00:00:00.000Z", "2031-03-05T00:00:00Z", "2031-03-05T00:00:00+00:00"):
                with self.subTest(rating=rating, at=at):
                    self.assertEqual(bool(trakt_ratings.is_app_thumb(rating, at)), rating in (3, 7, 10))

    def test_one_second_is_enough_for_a_hand(self):
        for at in ("2031-03-05T00:00:01.000Z", "2031-03-04T23:59:59.000Z", "2031-03-05T00:01:00.000Z",
                   "2031-03-05T01:00:00Z", "2031-03-05T10:00:00+00:00"):
            with self.subTest(at=at):
                self.assertFalse(trakt_ratings.is_app_thumb(10, at))


# ------------------------------------------------------------ since when it counts
class ModeTests(RatingsCase):
    def since(self):
        return db.get_state(self.conn, "stars.on_since")

    def test_nothing_is_noted_while_it_is_off(self):
        self.switch_on("off")
        self.assertIsNone(self.since())

    def test_a_dry_run_starts_the_clock_and_on_does_not_restart_it(self):
        self.switch_on("dry-run")
        first = self.since()
        self.assertEqual(first, db.iso(START))
        for mode in ("dry-run", "on", "on", "dry-run"):
            self.later(hours=5)
            self.switch_on(mode)
            self.assertEqual(self.since(), first, mode)

    def test_off_forgets_it_and_on_starts_again(self):
        self.switch_on()
        self.later(days=1)
        self.switch_on("off")
        self.assertIsNone(self.since())
        self.later(days=1)
        self.switch_on()
        self.assertEqual(self.since(), db.iso(START + timedelta(days=2)))

    def test_no_star_decides_while_it_is_off(self):
        self.trakt.give("movies", 1, 9)
        self.sync()
        self.assertEqual(self.stars(), {})

    def test_a_star_from_the_dry_run_counts_after_switching_on(self):
        self.switch_on("dry-run")
        self.later(hours=1)
        self.trakt.give("movies", 1, 9)
        with patch.dict(os.environ, {"DRY_RUN": "true"}), patch.object(ma, "DRY_RUN", True):
            self.assertIsNotNone(self.sync(), "reading the stars is allowed in a dry run")
        self.later(days=1)
        self.switch_on("on")
        self.assertEqual(self.stars(), {("movie", 10_001): 9})

    def test_older_stars_do_nothing_but_are_listed(self):
        self.trakt.give("movies", 1, 9, at=START - timedelta(days=90))
        self.trakt.give("shows", 1, 2, at=START - timedelta(seconds=1))
        self.switch_on()
        self.trakt.give("movies", 2, 8, at=START)  # in the same second: "at or after"
        self.later(hours=1)
        self.trakt.give("shows", 2, 4)
        self.sync()
        self.assertEqual(self.stars(), {("movie", 10_002): 8, ("show", 20_002): 4})
        self.assertEqual(self.old_stars(), {("movie", 10_001): 9, ("show", 20_001): 2})

    def test_a_new_star_on_an_old_one_counts(self):
        self.trakt.give("movies", 1, 9, at=START - timedelta(days=90))
        self.switch_on()
        self.sync()
        self.later(hours=1)
        self.trakt.give("movies", 1, 5)
        self.sync()
        self.assertEqual(self.stars(), {("movie", 10_001): 5})
        self.assertEqual(self.old_stars(), {})


# ------------------------------------------------------------------ reading Trakt
class SyncTests(RatingsCase):
    def setUp(self):
        super().setUp()
        self.switch_on()

    def many(self, count, first=1):
        """Films with 6 stars, the first one given last, so number `count` is on the last page."""
        self.later(minutes=15)
        for n in range(first, first + count):
            self.trakt.give("movies", n, 6, at=START + timedelta(seconds=count - n), tell=False)
        self.trakt.tell("movies")

    def test_every_page_is_read(self):
        self.many(620)
        self.trakt.give("shows", 1, 9)
        out = self.sync()
        self.assertEqual((out["read"], out["movies"], out["shows"]), (True, 620, 1))
        self.assertEqual((out["thumbs"], out["by_hand"], out["removed"]), (0, 621, 0))
        self.assertEqual(len(self.stars()), 621)
        self.assertEqual(self.stars()[("movie", 10_620)], 6)

    def test_a_short_page_is_not_the_end(self):
        """Trakt may send fewer than asked for, as it did before."""
        self.trakt.most = 100
        self.many(230)
        self.assertEqual(self.sync()["movies"], 230)
        self.assertEqual(len(self.stars()), 230)

    def test_films_go_by_tmdb_and_shows_by_tvdb(self):
        """The same Trakt number can be a film and a show."""
        self.trakt.give("movies", 7, 9, tmdb=500)
        self.trakt.give("shows", 7, 3, tvdb=500, tmdb=501)
        self.sync()
        self.assertEqual(self.stars(), {("movie", 500): 9, ("show", 500): 3})

    def test_the_time_can_be_compared_with_ours(self):
        """keep.py compares it as text with the time of a heart (db.iso)."""
        at = START + timedelta(minutes=5)
        self.trakt.give("movies", 1, 9, at=at)
        self.sync()
        self.assertEqual(trakt_ratings.hand_stars(self.conn), {("movie", 10_001): (9, db.iso(at))})

    def test_a_title_without_an_id_does_not_stop_the_others(self):
        self.trakt.give("movies", 1, 9, tmdb=None)
        self.trakt.give("shows", 1, 9, tvdb=None)
        self.trakt.give("movies", 2, 9)
        self.assertIsNotNone(self.sync())
        self.assertEqual(self.stars(), {("movie", 10_002): 9})

    def test_no_stars_at_all_is_an_answer(self):
        out = self.sync()
        self.assertEqual((out["read"], out["movies"], out["shows"]), (True, 0, 0))

    def test_nothing_new_costs_one_request(self):
        self.trakt.give("movies", 1, 9)
        self.sync()
        self.later(minutes=15)
        out = self.sync()
        self.assertFalse(out["read"])
        self.assertEqual([c.path for c in self.trakt.calls], [ACTIVITIES])
        self.assertEqual(self.stars(), {("movie", 10_001): 9})

    def test_only_the_list_that_changed_is_read(self):
        """And the stars of the other list are not taken for missing."""
        self.trakt.give("movies", 1, 9)
        self.trakt.give("shows", 1, 9)
        self.sync()
        for n in range(2, 5):
            self.later(minutes=15)
            self.trakt.give("shows", n, 8)
            self.assertTrue(self.sync()["read"])
            self.assertEqual(self.trakt.asked(), {ACTIVITIES, SHOWS})
        self.assertIn(("movie", 10_001), self.stars())
        self.assertIsNone(self.star_row("movie", 1, "gone_since")[0])

    def test_full_reads_both_lists(self):
        self.sync()
        self.later(minutes=1)
        self.sync(full=True)
        self.assertLessEqual({MOVIES, SHOWS}, self.trakt.asked())

    def test_both_lists_are_read_once_a_day_anyway(self):
        self.sync()
        self.later(hours=25)
        self.sync()
        self.assertLessEqual({MOVIES, SHOWS}, self.trakt.asked())
        self.later(hours=1)
        self.sync()
        self.assertEqual(self.trakt.asked(), {ACTIVITIES})

    def test_a_changed_star(self):
        self.trakt.give("movies", 1, 9)
        self.sync()
        self.later(hours=1)
        self.trakt.give("movies", 1, 4)
        self.sync()
        self.assertEqual(trakt_ratings.hand_stars(self.conn),
                         {("movie", 10_001): (4, self.trakt_time("movies", 1))})

    def trakt_time(self, kind, trakt_id):
        return db.iso(datetime.fromisoformat(self.trakt.stars[kind][trakt_id]["rated_at"]))

    def test_a_changed_star_that_kept_its_date(self):
        """Nobody has proved that Trakt moves the date when a star is changed."""
        self.trakt.give("movies", 1, 9, at=START)
        self.sync()
        self.later(hours=1)
        self.trakt.give("movies", 1, 4, at=START)
        self.sync()
        self.assertEqual(self.stars(), {("movie", 10_001): 4})

    def test_a_star_given_while_the_lists_are_read_is_not_lost(self):
        """Trakt's note about changes was read before the lists, so it says nothing about this star."""
        def meanwhile(path, page):
            if path == SHOWS and not self.trakt.stars["movies"]:
                self.trakt.give("movies", 1, 9)

        self.trakt.after = meanwhile
        self.trakt.give("shows", 1, 6)
        self.sync()
        self.later(minutes=15)
        self.sync()
        self.assertIn(("movie", 10_001), self.stars())

    # ---- a read that failed
    def test_a_failed_read_changes_nothing(self):
        self.many(300)
        self.trakt.give("shows", 1, 9)
        self.sync()
        before = self.table()
        # Now everything is different on Trakt: a new star, a changed one and a removed one in each list.
        self.later(minutes=20)
        for kind in ("movies", "shows"):
            self.trakt.give(kind, 900, 9)
        self.trakt.give("movies", 2, 1)
        self.trakt.take("movies", 5)
        self.trakt.take("shows", 1)
        for place in ((MOVIES, 1), (MOVIES, 2), (SHOWS, 1), ACTIVITIES):
            for answer in BAD_ANSWERS:
                if place == ACTIVITIES and answer == (200, {"error": "x"}):
                    continue  # reading both lists would be a good answer to that, too
                with self.subTest(place=place, answer=str(answer)[:60]):
                    self.trakt.broken = {place: answer}
                    self.assertIsNone(self.sync())
                    self.assertEqual(self.table(), before)
        # What Trakt said about changes was not taken as read: the next run looks again.
        self.trakt.broken = {}
        self.later(minutes=1)
        self.assertTrue(self.sync()["read"])
        self.assertEqual([self.stars()[("movie", 10_000 + n)] for n in (900, 2)], [9, 1])
        self.assertIn(("show", 20_900), self.stars())

    def test_without_a_sign_in_nothing_is_asked(self):
        self.trakt.give("movies", 1, 9)
        self.sync()
        with self.conn:
            self.conn.execute("DELETE FROM trakt_tokens")
        self._forget()
        self.trakt.give("movies", 1, 2)
        before = self.table()
        self.assertIsNone(self.sync())
        self.assertEqual(self.trakt.calls, [])
        self.assertEqual(self.table(), before)


# --------------------------------------------------------------- thumbs from apps
class AppThumbTests(RatingsCase):
    def setUp(self):
        super().setUp()
        trakt_ratings.note_mode(self.conn, "on")
        # Switched on some days ago, so that the thumbs of last midnight are new.
        db.set_state(self.conn, "stars.on_since", db.iso(START - timedelta(days=3)))

    def test_they_are_stored_but_decide_nothing(self):
        for n, rating in ((1, 10), (2, 7), (3, 3)):
            self.trakt.give("movies", n, rating, at=MIDNIGHT)
        self.trakt.give("shows", 1, 10, at=MIDNIGHT - timedelta(days=60))
        self.trakt.give("movies", 4, 8, at=MIDNIGHT)       # an app never sends 8
        self.trakt.give("movies", 5, 10, at=MIDNIGHT + timedelta(seconds=1))
        out = self.sync()
        self.assertEqual((out["movies"], out["shows"], out["thumbs"], out["by_hand"]), (5, 1, 4, 2))
        self.assertEqual(self.stars(), {("movie", 10_004): 8, ("movie", 10_005): 10})
        self.assertEqual(self.old_stars(), {})
        self.assertEqual(self.star_row("movie", 1, "rating, is_thumb, hand_rating"), (10, 1, None))

    def test_a_thumb_leaves_the_star_as_it_was(self):
        """The person gave 4 stars; a day later the app reports that the film was watched to the end."""
        given = START - timedelta(days=2)
        self.trakt.give("movies", 1, 4, at=given)
        self.trakt.give("movies", 2, 9, at=START - timedelta(days=50))
        self.sync()
        self.trakt.give("movies", 1, 10, at=MIDNIGHT)
        self.trakt.give("movies", 2, 3, at=MIDNIGHT)
        self.later(minutes=15)
        self.assertEqual(self.sync()["removed"], 0)
        self.assertEqual(trakt_ratings.hand_stars(self.conn), {("movie", 10_001): (4, db.iso(given))})
        self.assertEqual(self.old_stars(), {("movie", 10_002): 9})
        self.assertEqual(self.star_row("movie", 1, "rating, is_thumb, hand_rating"), (10, 1, 4))

    def test_a_star_after_a_thumb_counts(self):
        self.trakt.give("movies", 1, 10, at=MIDNIGHT)
        self.sync()
        self.later(hours=1)
        self.trakt.give("movies", 1, 5)
        self.sync()
        self.assertEqual(self.stars(), {("movie", 10_001): 5})
        self.assertEqual(self.star_row("movie", 1, "is_thumb"), (0,))

    def test_the_star_ends_when_the_thumb_that_replaced_it_is_removed(self):
        self.trakt.give("movies", 1, 9, at=START - timedelta(days=2))
        self.sync()
        self.trakt.give("movies", 1, 10, at=MIDNIGHT)
        self.later(minutes=15)
        self.sync()
        self.trakt.take("movies", 1)
        for _ in range(2):
            self.later(minutes=15)
            self.sync()
        self.assertEqual(self.stars(), {})


# ----------------------------------------------------------------- removed stars
class RemovedStarTests(RatingsCase):
    def setUp(self):
        super().setUp()
        self.switch_on()
        self.trakt.give("movies", 1, 9)
        self.trakt.give("movies", 2, 9)
        self.trakt.give("shows", 1, 9)
        self.sync()

    def left(self, **later):
        """Another look after some time; returns whether film 1 still has its star."""
        self.later(**later)
        self.last = self.sync()
        self.assertLessEqual({("movie", 10_002), ("show", 20_001)}, set(self.stars()), "a star nobody touched")
        return ("movie", 10_001) in self.stars()

    def test_it_takes_two_looks_ten_minutes_apart(self):
        self.trakt.take("movies", 1)
        self.assertTrue(self.left(minutes=15), "one look proves nothing")
        self.assertEqual(self.last["removed"], 0)
        self.assertTrue(self.left(minutes=5), "the second look came too early")
        # Trakt reports no further change; the second look happens anyway.
        self.assertFalse(self.left(minutes=6))
        self.assertEqual(self.last["removed"], 1)
        self.assertEqual(self.star_row("movie", 1, "rating, rated_at"), (None, None))

    def test_after_that_it_is_quiet_again(self):
        self.trakt.take("movies", 1)
        self.left(minutes=15)
        self.left(minutes=15)
        self.assertFalse(self.left(minutes=15))
        self.assertEqual(self.trakt.asked(), {ACTIVITIES})

    def test_a_removal_that_trakt_does_not_report(self):
        self.trakt.take("movies", 1, tell=False)
        self.assertTrue(self.left(minutes=15))
        self.assertTrue(self.left(hours=25), "the daily look is the first one that sees it")
        self.assertFalse(self.left(minutes=15))

    def test_a_star_that_comes_back_starts_from_the_beginning(self):
        gone = self.trakt.stars["movies"][1]
        self.trakt.take("movies", 1)
        self.left(minutes=15)
        self.trakt.stars["movies"][1] = gone
        self.trakt.tell("movies")
        self.assertTrue(self.left(minutes=15))
        self.assertIsNone(self.star_row("movie", 1, "gone_since")[0])
        self.trakt.take("movies", 1)
        self.assertTrue(self.left(minutes=15))
        self.assertTrue(self.left(minutes=5))
        self.assertFalse(self.left(minutes=6))

    def test_a_failed_look_is_no_look(self):
        self.trakt.take("movies", 1)
        self.left(minutes=15)
        self.trakt.broken = {MOVIES: (500, {})}
        self.assertTrue(self.left(minutes=15))
        self.assertIsNone(self.last)
        self.trakt.broken = {}
        self.assertFalse(self.left(minutes=1))

    def test_a_new_star_after_the_removal_counts(self):
        self.trakt.take("movies", 1)
        self.left(minutes=15)
        self.left(minutes=15)
        self.later(hours=1)
        self.trakt.give("movies", 1, 2)
        self.sync()
        self.assertEqual(self.stars()[("movie", 10_001)], 2)

    def test_an_old_star_that_was_removed_is_not_listed(self):
        self.trakt.give("movies", 3, 10, at=START - timedelta(days=90, seconds=5))
        self.sync()
        self.assertIn(("movie", 10_003), self.old_stars())
        self.trakt.take("movies", 3)
        self.left(minutes=15)
        self.left(minutes=15)
        self.assertNotIn(("movie", 10_003), self.old_stars())


# ================================================================== people.py
ALEX, KIM, SAM = "a1" * 16, "b2" * 16, "c3" * 16


def dashed(user_id):
    """The other way Jellyfin ids are written."""
    return "-".join((user_id[:8], user_id[8:12], user_id[12:16], user_id[16:20], user_id[20:])).upper()


class Household:
    """Jellyfin's and Seerr's lists of accounts, Seerr's in pages of 10."""

    def __init__(self):
        self.jellyfin = [{"Name": "Alex", "Id": ALEX}, {"Name": "Kim", "Id": KIM}, {"Name": "Sam", "Id": SAM}]
        self.seerr = [{"id": 1, "displayName": "Owner", "jellyfinUserId": None},
                      {"id": 2, "displayName": "Kim", "jellyfinUserId": KIM},
                      {"id": 4, "displayName": "Alex", "jellyfinUserId": dashed(ALEX)}]
        self.calls, self.broken = [], {}

    def send(self, adapter, request, **kwargs):
        parts = urlsplit(request.url)
        self.calls.append(f"{request.method} {parts.path}")
        query = dict(parse_qsl(parts.query))
        reply = self.broken.get(parts.path)
        if callable(reply):
            reply = reply(query)
        reply = reply or self._answer(request.method, parts, query)
        if isinstance(reply, BaseException):
            raise reply
        return response(*reply, request=request)

    def _answer(self, method, parts, query):
        if method == "GET" and parts.hostname == "jellyfin.test":
            if parts.path == "/Users":
                return 200, self.jellyfin
            found = [u for u in self.jellyfin if parts.path == f"/Users/{u['Id']}"]
            return (200, found[0]) if found else (404, None)
        if method == "GET" and parts.hostname == "seerr.test":
            if parts.path == "/api/v1/auth/me":
                return 200, {"id": 1, "displayName": "Owner"}
            if parts.path == "/api/v1/user":
                take, skip = int(query.get("take", 10)), int(query.get("skip", 0))
                return 200, {"pageInfo": {"pages": -(-len(self.seerr) // take), "pageSize": take,
                                          "results": len(self.seerr), "page": skip // take + 1},
                             "results": self.seerr[skip:skip + take]}
        return 404, None


class PeopleCase(TraktCase):
    def setUp(self):
        super().setUp()
        for p in self.clock.patches(ma):
            self.patch(p)
        self.forget()
        self.house = house = Household()
        self.patch(patch.object(requests.adapters.HTTPAdapter, "send",
                                lambda adapter, request, **kw: house.send(adapter, request, **kw)))
        for name, value in {**BASE, "JELLYFIN_API_KEY": "x", "SEERR_URL": "http://seerr.test:5055",
                            "SEERR_API_KEY": "x", "SEERR_HEADERS": {}}.items():
            self.patch(patch.object(ma, name, value))
        self.setting(AI_PROFILE_JELLYFIN_USER="Alex", SEERR_USER_ID="")

    def tearDown(self):
        super().tearDown()
        self.assertEqual([c for c in self.house.calls if not c.startswith("GET ")], [])

    def forget(self):
        """As after a restart: whatever people.py remembers is gone."""
        importlib.reload(people)
        for p in self.clock.patches(people):
            self.patch(p)

    def setting(self, **values):
        self.patch(patch.dict(os.environ, values))


class NormTests(unittest.TestCase):
    def test_one_way_to_write_an_id(self):
        self.assertEqual(people.norm(dashed(ALEX)), ALEX)
        self.assertEqual(people.norm(ALEX), ALEX)


class OwnerTests(PeopleCase):
    def test_by_name(self):
        for name in ("Alex", "alex", " Alex "):
            with self.subTest(name):
                self.setting(AI_PROFILE_JELLYFIN_USER=name)
                self.assertEqual(people.owner(ma), (True, ALEX))

    def test_by_id(self):
        for text in (ALEX, dashed(ALEX)):
            with self.subTest(text):
                self.setting(AI_PROFILE_JELLYFIN_USER=text)
                self.assertEqual(people.owner(ma), (True, ALEX))

    def test_with_the_session_of_the_loop(self):
        with requests.Session() as session:
            self.assertEqual(people.owner(ma, session=session), (True, ALEX))

    def test_an_empty_setting_is_nobody(self):
        self.setting(AI_PROFILE_JELLYFIN_USER="")
        self.assertEqual(people.owner(ma), (True, None))

    def test_a_name_nobody_has_is_not_nobody(self):
        """With "nobody", a low star would leave the heart on and still go on."""
        self.setting(AI_PROFILE_JELLYFIN_USER="Robin")
        self.assertEqual(people.owner(ma), (False, None))

    def test_a_failed_read_is_not_nobody(self):
        for answer in BAD_ANSWERS:
            with self.subTest(str(answer)[:60]):
                self.forget()
                self.house.broken = {"/Users": answer}
                self.assertEqual(people.owner(ma), (False, None))
        self.house.broken = {}
        self.clock.advance(minutes=11)
        self.assertEqual(people.owner(ma), (True, ALEX))

    def test_it_asks_again_only_after_ten_minutes(self):
        people.owner(ma)
        asked = len(self.house.calls)
        for _ in range(12):
            self.clock.advance(seconds=45)
            people.owner(ma)
        self.assertEqual(len(self.house.calls), asked)
        self.house.jellyfin[0]["Id"] = again = "d4" * 16  # the account was made again
        self.clock.advance(minutes=2)
        self.assertEqual(people.owner(ma), (True, again))

    def test_a_changed_setting_counts_at_once(self):
        """For ten minutes a low star would take off the wrong person's heart."""
        people.owner(ma)
        self.setting(AI_PROFILE_JELLYFIN_USER="Kim")
        self.assertEqual(people.owner(ma), (True, KIM))
        self.setting(AI_PROFILE_JELLYFIN_USER="")
        self.assertEqual(people.owner(ma), (True, None))


class SeerrNumberTests(PeopleCase):
    def test_numbers_by_jellyfin_id(self):
        self.setting(SEERR_USER_ID="3")
        self.assertEqual(people.seerr_numbers(ma), {"container": 3, "people": {KIM: 2, ALEX: 4}})

    def test_the_container_is_the_owner_of_the_key_without_a_number(self):
        for text in ("", "0"):
            with self.subTest(text):
                self.forget()
                self.setting(SEERR_USER_ID=text)
                self.assertEqual(people.seerr_numbers(ma)["container"], 1)

    def test_more_people_than_one_page(self):
        self.house.seerr += [{"id": n, "jellyfinUserId": f"{n:032x}"} for n in range(10, 270)]
        found = people.seerr_numbers(ma)["people"]
        self.assertEqual(len(found), 262)
        self.assertEqual(found[f"{269:032x}"], 269)

    def test_a_failed_read_is_not_an_empty_list(self):
        for path in ("/api/v1/user", "/api/v1/auth/me"):
            for answer in BAD_ANSWERS:
                with self.subTest(path=path, answer=str(answer)[:60]):
                    self.forget()
                    self.house.broken = {path: answer}
                    self.assertIsNone(people.seerr_numbers(ma))

    def test_half_a_list_is_not_the_list(self):
        self.house.seerr += [{"id": n, "jellyfinUserId": f"{n:032x}"} for n in range(10, 1500)]
        self.house.broken = {"/api/v1/user": lambda query: (500, {}) if int(query.get("skip", 0)) else None}
        # One big page would be fine too; then nothing is missing.
        found = people.seerr_numbers(ma)
        self.assertTrue(found is None or len(found["people"]) == 1492, "people are missing without a word")

    def test_it_asks_again_only_after_ten_minutes(self):
        people.seerr_numbers(ma)
        asked = len(self.house.calls)
        self.clock.advance(minutes=9)
        people.seerr_numbers(ma)
        self.assertEqual(len(self.house.calls), asked)
        self.house.seerr.append({"id": 9, "jellyfinUserId": SAM})
        self.clock.advance(minutes=2)
        self.assertEqual(people.seerr_numbers(ma)["people"][SAM], 9)


class TagNumberTests(unittest.TestCase):
    def test_request_tags(self):
        for label, number in (("3-name", 3), ("3 - name", 3), ("12-example-name", 12), ("12 - Example Name", 12)):
            with self.subTest(label):
                self.assertEqual(people.tag_number(label), number)

    def test_every_other_tag(self):
        """Taken for a request, "4k" would make a title the property of person 4."""
        for label in ("favorites", "leave-early", "4k", "4k-remux", "1080p", "90s-movies", "name-3", ""):
            with self.subTest(label):
                self.assertIsNone(people.tag_number(label))


if __name__ == "__main__":
    unittest.main()
