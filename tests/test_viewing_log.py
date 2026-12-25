"""Tests for the viewing log of v1.19.0 (viewing_log.py): what the chosen people
watched, for how long, and one play for one play however many sources report it.

A small Jellyfin and a small Trakt stand where requests hands a finished request to
the network. They are as awkward as the real ones where that matters: Jellyfin's type
filter for the activity log compares a part of the word, an item without the asked
field simply lacks it, an episode carries a number of its own that is not the show's;
Trakt sends 250 rows at most, knows no seconds and pages by headers. Anything but a
GET, and any address the hand-off file does not name, fails the test.

Somebody presses play, pause and stop, the clock is moved by hand and stands still in
between, and the minutes are worked out by hand. The tests look at what is left in the
database: the table where rows matter, the view for what everybody else reads.
"""

import contextlib
import importlib
import io
import itertools
import json
import logging
import os
import random
import sqlite3
import sys
import time
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from urllib.parse import parse_qsl, urlsplit
from zoneinfo import ZoneInfo

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
import housekeeping
import media_automation as ma
import people
import scheduler
import viewing_log
from tests.test_loop import LoopCase
from tests.test_service_helpers import BASE
from tests.test_trakt_client import CLIENT_ID, OLD, Sent, TraktCase, response

START = datetime(2031, 3, 5, 18, 0, tzinfo=timezone.utc)  # a Wednesday, six in the evening
ALEX, KIM, SAM = "a1" * 16, "b2" * 16, "c3" * 16
NAMES = {ALEX: "Alexandrine", KIM: "Kimberlyn", SAM: "Samothrace"}
TICKS = 600_000_000  # of a minute
SESSIONS, ITEMS, USERS, LOG = "/Sessions", "/Items", "/Users", "/System/ActivityLog/Entries"
ACTIVITIES, HISTORY = "/sync/last_activities", "/sync/history"
INTERVAL = 45  # seconds between two passes of the playback loop
DOWN = requests.exceptions.ConnectionError("down")
# Every way in which a read can go wrong: none of them means "nothing is there".
BAD_ANSWERS = ((500, {}), (502, "<html>Bad Gateway</html>"), (200, "<html>Hello</html>"), (200, None),
               (200, {"error": "x"}), (401, {}), (429, {}, {"Retry-After": "1"}), DOWN,
               requests.exceptions.ReadTimeout("read timeout=10"))


class Killed(BaseException):
    """The process ends here: no handler in the code may see it."""


def dashed(user_id):
    """The other way Jellyfin ids are written."""
    return "-".join((user_id[:8], user_id[8:12], user_id[12:16], user_id[16:20], user_id[20:])).upper()


def film_id(n):
    return f"f1{n:030x}"


def show_id(n):
    return f"5e{n:030x}"


def episode_id(show, season, number):
    return f"e9{show * 1_000_000 + season * 1000 + number:030x}"


# The three kinds of TMDB numbers are far apart, so a mix-up shows.
def film_tmdb(n):
    return 8_100_000 + n


def show_tmdb(n):
    return 8_200_000 + n


def film_title(n):
    return f"Quartz Lantern {n}"


def show_title(n):
    return f"Velvet Harbour {n}"


def episode_title(season, number):
    return f"Copper Kite {season}-{number}"


# ================================================================ the services
class Play:
    """One device that shows something."""

    def __init__(self, house, user, item, at=0, device="Living Room"):
        self.house, self.user, self.item, self.device = house, user, item, device
        self.base, self.since, self.paused = at, house.clock.time(), False
        self.fields = {}       # changes of NowPlayingItem; None takes a field away
        self.no_position = False

    def position(self):
        """In minutes; it ends at the runtime."""
        gone = 0 if self.paused else (self.house.clock.time() - self.since) / 60
        ticks = self.house.items.get(self.item, {}).get("RunTimeTicks")
        return min(self.base + gone, ticks / TICKS if ticks else 1e9)

    def _set(self, position, paused):
        self.base, self.since, self.paused = position, self.house.clock.time(), paused

    def pause(self):
        self._set(self.position(), True)

    def resume(self):
        self._set(self.position(), False)

    def jump(self, to):
        self._set(to, self.paused)

    def stop(self):
        self.house.playing.remove(self)

    def session(self):
        item = {**self.house.items[self.item], **self.fields}
        state = {"PositionTicks": round(self.position() * TICKS), "IsPaused": self.paused, "CanSeek": True}
        if self.no_position:
            del state["PositionTicks"]
        return {"Id": f"session-{self.device}", "UserId": self.user, "UserName": NAMES.get(self.user, ""),
                "Client": "Example Player", "DeviceName": self.device, "PlayState": state,
                "NowPlayingItem": {k: v for k, v in item.items() if v is not None}}


class Jellyfin:
    """Accounts, items, what is playing, and the activity log."""

    HOST = "http://jellyfin.test:8096"

    def __init__(self, clock):
        self.clock = clock
        self.items, self.playing, self.log = {}, [], []
        self.calls, self.unexpected = [], []
        self.broken = {}     # path -> answer, exception or function(query)
        self.after = None    # called with (path, query) once the answer is made
        self._entry = 100

    # ---- the library
    def film(self, n, runtime=120, tmdb="own", year=2020, **more):
        ids = {"Imdb": f"tt{n:07}"} | ({"Tmdb": str(film_tmdb(n) if tmdb == "own" else tmdb)} if tmdb else {})
        self.items[film_id(n)] = {"Id": film_id(n), "Name": film_title(n), "Type": "Movie", "ProviderIds": ids,
                                  "ProductionYear": year, "RunTimeTicks": runtime and runtime * TICKS, **more}
        return film_id(n)

    def show(self, n, tmdb="own"):
        ids = {"Tvdb": str(9_000_000 + n)} | ({"Tmdb": str(show_tmdb(n))} if tmdb else {})
        self.items[show_id(n)] = {"Id": show_id(n), "Name": show_title(n), "Type": "Series", "ProviderIds": ids,
                                  "ProductionYear": 2019}
        return show_id(n)

    def episode(self, show, season, number, runtime=45, **more):
        if show_id(show) not in self.items:
            self.show(show)
        item = episode_id(show, season, number)
        self.items[item] = {"Id": item, "Name": episode_title(season, number), "Type": "Episode",
                            "SeriesId": show_id(show), "SeriesName": show_title(show), "ParentIndexNumber": season,
                            "IndexNumber": number, "RunTimeTicks": runtime * TICKS, "ProductionYear": 2021,
                            # The trap: these are the episode's own numbers, not the show's.
                            "ProviderIds": {"Tmdb": str(8_300_000 + season * 100 + number), "Tvdb": "77"}, **more}
        return item

    # ---- people
    def play(self, user, item, at=0, device="Living Room"):
        self.playing.append(Play(self, user, item, at, device))
        return self.playing[-1]

    def entry(self, kind, user, item, moment, name=None):
        """One line of the activity log. Jellyfin writes seven digits after the seconds."""
        self._entry += 1
        known = self.items.get(item, {})
        title = name or " - ".join(filter(None, (known.get("SeriesName"), known.get("Name"))))
        text = {"VideoPlayback": f"{NAMES.get(user)} is playing {title} on Living Room",
                "VideoPlaybackStopped": f"{NAMES.get(user)} has finished playing {title} on Living Room"}
        self.log.append({"Id": self._entry, "Name": text.get(kind, "Example event"), "Type": kind, "ItemId": item,
                         "Date": moment.strftime("%Y-%m-%dT%H:%M:%S.0000000Z"), "UserId": user,
                         "Severity": "Information"})
        return self._entry

    def logged(self, user, item, start=None, stop=None, name=None):
        """A play in the activity log. Returns the number of its start."""
        first = start and self.entry("VideoPlayback", user, item, start, name)
        if stop:
            self.entry("VideoPlaybackStopped", user, item, stop, name)
        return first

    # ---- answers
    def asked(self, path):
        return [c for c in self.calls if c.path == path]

    def answer(self, call):
        call.query = {k.lower(): v for k, v in call.query.items()}  # the real one does not mind either
        self.calls.append(call)
        reply = self.broken.get(call.path)
        if callable(reply) and not isinstance(reply, BaseException):
            reply = reply(call.query)
        reply = reply or self._answer(call)
        if self.after:
            self.after(call.path, call.query)
        return reply

    def _answer(self, call):
        if call.method != "GET" or call.path not in (SESSIONS, ITEMS, USERS, LOG):
            self.unexpected.append(f"{call.method} {call.url}")
            return 404, None
        if call.headers.get("Authorization") != BASE["JELLYFIN_HEADERS"]["Authorization"]:
            return 401, None
        if call.path == USERS:
            return 200, [{"Name": name, "Id": user, "Policy": {}} for user, name in NAMES.items()]
        if call.path == SESSIONS:  # a device that shows nothing is in the list, too
            idle = {"Id": "session-idle", "UserId": ALEX, "UserName": NAMES[ALEX], "Client": "Example Player",
                    "DeviceName": "Kitchen", "PlayState": {"IsPaused": False, "CanSeek": False}}
            return 200, [idle] + [p.session() for p in self.playing]
        if call.path == ITEMS:
            return self._items(call)
        return self._entries(call.query)

    def _items(self, call):
        wanted = [i for i in call.query.get("ids", "").replace("-", "").lower().split(",") if i]
        if not 1 <= len(wanted) <= 50:  # without ids the real one sends the whole library
            self.unexpected.append(f"{len(wanted)} ids at once")
        extra = call.query.get("fields", "").lower().split(",")
        found = [dict(self.items[i]) for i in dict.fromkeys(wanted) if i in self.items]
        for item in found:
            if "providerids" not in extra:
                del item["ProviderIds"]
        return 200, {"Items": [{k: v for k, v in i.items() if v is not None} for i in found],
                     "TotalRecordCount": len(found), "StartIndex": 0}

    def _entries(self, query):
        rows = sorted(self.log, key=lambda e: (e["Date"], e["Id"]), reverse=True)  # the newest first
        rows = [e for e in rows if query.get("type", "") in e["Type"]]
        first = int(query.get("startindex", 0))
        last = first + int(query["limit"]) if query.get("limit") else None
        return 200, {"Items": rows[first:last], "TotalRecordCount": len(rows), "StartIndex": first}


class Trakt:
    """The history of one account and Trakt's note about changes."""

    HOST = "https://api.trakt.tv"

    def __init__(self, clock):
        self.clock = clock
        self.rows = {}
        self.told = {"movies": "2030-01-01T00:00:00.000Z", "episodes": "2030-01-01T00:00:00.000Z"}
        self.calls, self.unexpected = [], []
        self.broken = {}     # path, or (HISTORY, page) for the lists -> answer or exception
        self.after = None
        self.extra = 0       # rows it announces and does not send
        self._row, self._changes = 5000, 0

    # ---- what people do
    def add(self, at, film=None, episode=None, action="watch", tell=True, **ids):
        """A play. Trakt has no seconds. Returns the history number."""
        self._row += 1
        row = {"id": self._row, "watched_at": at.strftime("%Y-%m-%dT%H:%M:00.000Z"), "action": action}
        if film is not None:
            row |= {"type": "movie", "movie": {"title": film_title(film), "year": 2020, "ids": {
                "trakt": film, "tmdb": film_tmdb(film), "imdb": f"tt{film:07}", **ids}}}
        else:
            show, season, number = episode
            row |= {"type": "episode",
                    "episode": {"season": season, "number": number, "title": episode_title(season, number),
                                "ids": {"trakt": 70_000 + number, "tmdb": 8_300_000 + season * 100 + number}},
                    "show": {"title": show_title(show), "year": 2019,
                             "ids": {"trakt": 60_000 + show, "tvdb": 9_000_000 + show, "tmdb": show_tmdb(show), **ids}}}
        self.rows[self._row] = row
        if tell:
            self.tell("movies" if film is not None else "episodes")
        return self._row

    def take(self, number, tell=True):
        row = self.rows.pop(number)
        if tell:
            self.tell(row["type"] + "s")
        return row

    def tell(self, kind):
        self._changes += 1
        self.told[kind] = f"{self.clock.now(timezone.utc):%Y-%m-%dT%H:%M:%S}.{self._changes % 1000:03}Z"

    # ---- what was asked
    def asked(self, path=HISTORY):
        return [c for c in self.calls if c.path == path]

    def counted(self):
        return [c for c in self.asked() if c.query.get("limit") == "1"]

    def windows(self):
        return [c for c in self.asked() if c.query.get("start_at")]

    def whole(self):
        """The pages of complete reads."""
        return [c for c in self.asked() if c not in self.counted() and c not in self.windows()]

    # ---- answers
    def answer(self, call):
        call.at = self.clock.now(timezone.utc)
        self.calls.append(call)
        page = int(call.query.get("page", 1))
        listed = call.path == HISTORY and call.query.get("limit") != "1"
        reply = (listed and self.broken.get((HISTORY, page))) or self.broken.get(call.path) or self._answer(call, page)
        if self.after:
            self.after(call.path, call.query)
        return reply

    def _answer(self, call, page):
        if call.method != "GET" or call.path not in (ACTIVITIES, HISTORY):
            self.unexpected.append(f"{call.method} {call.url}")
            return 404, None
        if call.headers.get("Authorization") != f"Bearer {OLD}" or call.headers.get("trakt-api-key") != CLIENT_ID:
            return 401, None
        if call.path == ACTIVITIES:
            return 200, {"all": max(self.told.values()),
                         "movies": {"watched_at": self.told["movies"], "rated_at": "2030-01-01T00:00:00.000Z"},
                         "episodes": {"watched_at": self.told["episodes"], "rated_at": "2030-01-01T00:00:00.000Z"},
                         "shows": {"rated_at": "2030-01-01T00:00:00.000Z"}}
        rows = sorted(self.rows.values(), key=lambda r: (r["watched_at"], r["id"]), reverse=True)
        since, until = (call.query.get(k) for k in ("start_at", "end_at"))
        rows = [r for r in rows if (not since or moment(r["watched_at"]) >= moment(since))
                and (not until or moment(r["watched_at"]) <= moment(until))]
        limit = min(int(call.query.get("limit", 10)), 250)
        return 200, rows[(page - 1) * limit:page * limit], {
            "X-Pagination-Page": str(page), "X-Pagination-Limit": str(limit),
            "X-Pagination-Page-Count": str(-(-len(rows) // limit)),
            "X-Pagination-Item-Count": str(len(rows) + self.extra)}


def moment(text):
    """A time out of any answer or column. Without a zone it is UTC."""
    out = datetime.fromisoformat(text)
    return out if out.tzinfo else out.replace(tzinfo=timezone.utc)


# ==================================================================== the case
class LogCase(TraktCase):
    """Alex is recorded and owns the Trakt account; Kim and Sam have no tick. It is 18:00."""

    def setUp(self):
        super().setUp()
        self.clock._time, self.clock._monotonic = START.timestamp, lambda: 5000.0  # it stands still
        self.addCleanup(importlib.reload, viewing_log)  # no memory for the tests after this one
        for p in self.clock.patches(people, ma, housekeeping):
            self.patch(p)
        for name, value in {**BASE, "JELLYFIN_API_KEY": "x", "DB_PATH": self.path}.items():
            self.patch(patch.object(ma, name, value))
        self.jellyfin, self.trakt = Jellyfin(self.clock), Trakt(self.clock)
        self.patch(patch.object(requests.adapters.HTTPAdapter, "send",
                                lambda adapter, request, **kw: self._send(request, **kw)))
        self.addCleanup(lambda: self.assertEqual(self.jellyfin.unexpected + self.trakt.unexpected, [],
                                                 "calls that nobody should make"))
        self.setting(AI_PROFILE_JELLYFIN_USER=NAMES[ALEX], PLAYBACK_CHECK_INTERVAL=str(INTERVAL))
        self.tick(ALEX)
        self.store(days=3000)
        self.session = requests.Session()
        self.addCleanup(self.session.close)
        self._refs = itertools.count(1)
        self.restart()

    def _send(self, request, **kwargs):
        call = Sent(request, kwargs.get("timeout"))
        call.query = dict(parse_qsl(urlsplit(request.url).query))
        for service in (self.jellyfin, self.trakt):
            if call.host == service.HOST:
                reply = service.answer(call)
                break
        else:
            self.trakt.unexpected.append(f"{call.method} {call.url}")
            reply = 404, None
        if isinstance(reply, BaseException):
            raise reply
        return response(*reply, request=request)

    # ---- the world
    def setting(self, **values):
        self.patch(patch.dict(os.environ, values))

    def tick(self, *users):
        self.setting(HISTORY_USERS=",".join(users))

    def restart(self):
        """What the process remembers besides the database is gone."""
        importlib.reload(viewing_log)
        people.reset_state()
        for p in self.clock.patches(viewing_log):
            self.patch(p)

    def later(self, **kwargs):
        self.clock.advance(**kwargs)

    def now(self):
        return self.clock.now(timezone.utc)

    @staticmethod
    def at(text, day=5):
        """A time of March 2031; it starts on the 5th."""
        hour, minute = text.split(":")
        return datetime(2031, 3, day, int(hour), int(minute), tzinfo=timezone.utc)

    def calls(self):
        return self.jellyfin.calls + self.trakt.calls

    def forget_calls(self):
        self.jellyfin.calls.clear()
        self.trakt.calls.clear()

    def clear(self):
        """An empty log, at 18:00 again."""
        with self.conn:
            self.conn.execute("DELETE FROM watch_events")
            self.conn.execute("DELETE FROM app_state")
            self.conn.execute("DELETE FROM job_runs")
        self.clock.ahead = 0
        self.restart()
        self.forget_calls()

    # ---- what the container does
    def closed(self, out=None):
        self.assertFalse(self.conn.in_transaction, "an open transaction would block every other process")
        return out

    def look(self):
        """One pass of the playback loop, with its time limit."""
        with ma.call_policy(10):
            viewing_log.record(self.conn, session=self.session)
        self.closed()

    def passes(self, minutes, every=INTERVAL):
        """Time goes by, and the loop looks every so often."""
        left = round(minutes * 60)
        while left > 0:
            step = min(every, left)
            left -= step
            self.later(seconds=step)
            self.look()

    def begin(self, item, user=ALEX, **more):
        """Somebody starts to watch, just before the loop looks."""
        play = self.jellyfin.play(user, item, **more)
        self.look()
        return play

    def end(self, play):
        """They stop, and the loop sees that it is gone."""
        play.stop()
        self.later(seconds=INTERVAL)
        self.look()

    def sync(self, **kwargs):
        return self.closed(viewing_log.sync_trakt(self.conn, **kwargs))

    def merge(self, *person):
        return self.closed(viewing_log.merge(self.conn, *person))

    def settle(self):
        """Numbers and duplicates, the way every import ends."""
        self.closed(viewing_log.identify(self.conn))
        self.merge()

    def upkeep(self):
        """The hourly step the way housekeeping runs it, without its rhythm."""
        with ma.call_policy(120):
            return self.closed(viewing_log.upkeep(self.conn))

    def attempt(self, fn, *args, **kwargs):
        """Run something that may fail; both loops roll back what is left open."""
        try:
            return fn(*args, **kwargs)
        except NotImplementedError:
            raise
        except Exception as e:
            return e
        finally:
            if self.conn.in_transaction:
                self.conn.rollback()

    def cli(self, *args, stdin=""):
        """(exit code, what it printed) of one command, as `python viewing_log.py ...`."""
        out, argv, umask = io.StringIO(), ["viewing_log.py", *map(str, args)], os.umask(0o022)
        try:
            with patch.object(sys, "stdin", io.StringIO(stdin)), patch.object(sys, "argv", argv), \
                    contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                try:
                    code = viewing_log.main(list(argv))
                except SystemExit as e:
                    code = e.code
        finally:
            os.umask(umask)
        return code or 0, out.getvalue()

    # ---- what is in the database
    def rows(self, where="1", *values):
        cur = self.conn.execute(f"SELECT * FROM watch_events WHERE {where} ORDER BY COALESCE(started_at, ended_at), id",
                                values)
        names = [c[0] for c in cur.description]
        return [dict(zip(names, row)) for row in cur]

    def row(self, where="1", *values):
        found = self.rows(where, *values)
        self.assertEqual(len(found), 1, found)
        return found[0]

    def plays(self, columns, where="1", *values):
        """From the view, the oldest first. One column gives plain values."""
        got = self.conn.execute(f"SELECT {columns} FROM watch_plays WHERE {where} "
                                "ORDER BY played_at, media_type, tmdb_id, season, episode, source", values).fetchall()
        return [r[0] for r in got] if "," not in columns else got

    def count(self, where="1", *values):
        return len(self.plays("source", where, *values))

    def view(self):
        """Everything the view says, without the row numbers."""
        names = [c[1] for c in self.conn.execute("PRAGMA table_info(watch_plays)") if c[1] != "id"]
        got = self.conn.execute(f"SELECT {', '.join(names)} FROM watch_plays").fetchall()
        return sorted([tuple(round(v, 3) if isinstance(v, float) else v for v in row) for row in got], key=repr)

    def table(self):
        return self.conn.execute("SELECT * FROM watch_events ORDER BY id").fetchall()

    def insert(self, source, start=None, end=None, film=None, episode=None, person=ALEX, **more):
        """A row as an import would leave it. Trakt's `scrobble` has an end only. `episode` is (show,
        season, number), or just the column. Returns its number."""
        ref = str(next(self._refs))
        values = {"person": person, "source": source, "source_ref": ref, "started_at": start and db.iso(start),
                  "ended_at": end and db.iso(end), "time_quality": "minute" if source == "trakt" else "exact",
                  "created_at": db.iso(self.now())}
        if film is not None:
            values |= {"media_type": "movie", "tmdb_id": film_tmdb(film), "title": film_title(film)}
        if isinstance(episode, int):
            values["episode"] = episode
        elif episode is not None:
            values |= {"media_type": "episode", "tmdb_id": show_tmdb(episode[0]), "season": episode[1],
                       "episode": episode[2], "title": show_title(episode[0])}
        values |= more
        with self.conn:
            return self.conn.execute(f"INSERT INTO watch_events ({', '.join(values)}) "
                                     f"VALUES ({', '.join('?' * len(values))})", list(values.values())).lastrowid

    def sound(self):
        """What must be true of the pointers after every merge."""
        known = {r["id"]: r for r in self.rows()}
        for row in known.values():
            if row["dup_of"] is not None:
                kept = known.get(row["dup_of"])
                self.assertIsNotNone(kept, "a pointer to nothing")
                self.assertEqual((kept["person"], kept["dup_of"], kept["removed"]), (row["person"], None, 0), row)

    def assertMinutes(self, got, want, off=0.02):
        self.assertIsNotNone(got)
        self.assertLessEqual(abs(got - want), off, f"{got} minutes instead of {want}")

    @contextlib.contextmanager
    def disk_trouble(self, what, when="1"):
        """Every INSERT or UPDATE of such a row fails."""
        with self.conn:
            self.conn.execute(f"CREATE TRIGGER trouble BEFORE {what} ON watch_events WHEN {when} "
                              "BEGIN SELECT RAISE(ABORT, 'disk trouble'); END")
        try:
            yield
        finally:
            if self.conn.in_transaction:
                self.conn.rollback()
            with self.conn:
                self.conn.execute("DROP TRIGGER trouble")

    # ---- files and streams
    def stat(self, number, end, seconds, film=None, episode=None, user=ALEX, **more):
        """One line of Jellystat. `end` is the end of the play."""
        line = {"id": f"stat-{number}", "user": user, "end": end.strftime("%Y-%m-%dT%H:%M:%S+00:00"),
                "seconds": seconds, "client": "Example Player", "device": "Living Room"}
        if film is not None:
            line |= {"series": None, "name": film_title(film), "s": None, "e": None, "item": film_id(film),
                     "series_item": None, "year": 2020}
        else:
            show, season, n = episode
            line |= {"series": show_title(show), "name": episode_title(season, n), "s": season, "e": n,
                     "item": episode_id(show, season, n), "series_item": show_id(show), "year": 2019}
        return json.dumps(line | more)

    def corrections(self, *entries):
        path = os.path.join(self.dir, "corrections.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(list(entries), f)
        return path

    @staticmethod
    def wrong(minute, film=None, episode=None):
        show, season, number = episode or (None, None, None)
        return {"source": "trakt", "media_type": "movie" if film else "episode",
                "tmdb_id": film_tmdb(film) if film else show_tmdb(show), "season": season, "episode": number,
                "minute": minute}

    def from_log(self, person=ALEX, **more):
        return self.closed(viewing_log.import_jellyfin_log(self.conn, person, **more))

    def from_stat(self, *lines, person=ALEX, **more):
        return self.closed(viewing_log.import_jellystat(self.conn, person, list(lines), **more))

    def correct(self, *entries, **more):
        return self.closed(viewing_log.import_corrections(self.conn, ALEX, self.corrections(*entries), **more))


# =============================================================== are the fakes true?
class FakeTests(LogCase):
    """If the services were kinder than the real ones, the tests below would prove nothing."""

    def trakt_get(self, path, **params):
        return requests.get(f"https://api.trakt.tv{path}", params=params, timeout=5, headers={
            "Authorization": f"Bearer {OLD}", "trakt-api-key": CLIENT_ID})

    def test_a_position_moves_only_while_it_plays(self):
        play = self.jellyfin.play(ALEX, self.jellyfin.film(1, runtime=60), at=10)

        def shown():
            state = ma.jellyfin_get(SESSIONS, session=self.session)[1]["PlayState"]
            return state["PositionTicks"] / TICKS, state["IsPaused"]

        self.later(minutes=5)
        self.assertEqual(shown(), (15, False))
        play.pause()
        self.later(minutes=5)
        self.assertEqual(shown(), (15, True))
        play.resume()
        self.later(minutes=1)
        self.assertEqual(shown(), (16, False))
        play.jump(50)
        self.later(minutes=30)
        self.assertEqual(shown(), (60, False), "the end of the film")
        play.stop()
        self.assertEqual(len(ma.jellyfin_get(SESSIONS)), 1, "only the idle device")

    def test_items(self):
        ids = [self.jellyfin.film(1), self.jellyfin.episode(1, 2, 3), "0" * 32]
        bare = ma.jellyfin_get(ITEMS, params={"ids": ",".join(ids)})["Items"]
        self.assertEqual([i["Type"] for i in bare], ["Movie", "Episode"], "a deleted item is just not there")
        self.assertNotIn("ProviderIds", bare[0])
        full = ma.jellyfin_get(ITEMS, params={"Ids": ",".join(ids), "Fields": "ProviderIds"})["Items"]
        self.assertEqual([i["ProviderIds"]["Tmdb"] for i in full], [str(film_tmdb(1)), "8300203"])

    def test_the_type_filter_compares_a_part_of_the_word(self):
        film = self.jellyfin.film(1)
        self.jellyfin.logged(ALEX, film, self.at("10:00"), self.at("12:00"))
        self.jellyfin.entry("SessionStarted", ALEX, None, self.at("09:59"))
        got = ma.jellyfin_get(LOG, params={"type": "VideoPlayback"})
        self.assertEqual([e["Type"] for e in got["Items"]], ["VideoPlaybackStopped", "VideoPlayback"])
        self.assertEqual(ma.jellyfin_get(LOG)["TotalRecordCount"], 3)
        self.assertEqual(ma.jellyfin_get(LOG, params={"startIndex": 2, "limit": 5})["Items"][0]["Type"],
                         "SessionStarted")

    def test_trakt_pages(self):
        for n in range(301):
            self.trakt.add(START - timedelta(hours=n), film=n)
        first = self.trakt_get(HISTORY, page=1, limit=1000)
        self.assertEqual((len(first.json()), first.headers["X-Pagination-Page-Count"],
                          first.headers["X-Pagination-Item-Count"]), (250, "2", "301"))
        self.assertEqual(first.json()[0]["movie"]["ids"]["tmdb"], film_tmdb(0), "the newest first")
        self.assertEqual(len(self.trakt_get(HISTORY, page=2, limit=250).json()), 51)
        self.assertEqual(self.trakt_get(HISTORY, page=3, limit=250).json(), [])
        self.assertEqual(len(self.trakt_get(HISTORY).json()), 10)
        since = self.trakt_get(HISTORY, start_at=db.iso(START - timedelta(hours=4)), limit=250)
        self.assertEqual((len(since.json()), since.headers["X-Pagination-Item-Count"]), (5, "5"))
        self.assertEqual((len(self.trakt.counted()), len(self.trakt.windows()), len(self.trakt.whole())), (0, 1, 4))

    def test_trakt_has_no_seconds(self):
        self.trakt.add(START + timedelta(seconds=59), film=1)
        self.assertEqual(self.trakt_get(HISTORY).json()[0]["watched_at"], "2031-03-05T18:00:00.000Z")

    def test_everything_else_is_noted(self):
        for method, url in (("POST", "https://api.trakt.tv/sync/history"), ("GET", "http://jellyfin.test:8096/Items/1"),
                            ("DELETE", "http://jellyfin.test:8096/Items"), ("GET", "http://sonarr.test:8989/x")):
            self.assertEqual(requests.request(method, url, timeout=5).status_code, 404)
        requests.get("http://jellyfin.test:8096/Items", timeout=5, params={"ids": ",".join(["0" * 32] * 51)},
                     headers=BASE["JELLYFIN_HEADERS"])
        self.assertEqual((len(self.trakt.unexpected), len(self.jellyfin.unexpected)), (2, 3))
        self.trakt.unexpected.clear()
        self.jellyfin.unexpected.clear()

    def test_the_clock_stands_still(self):
        self.assertEqual((self.now(), db.iso()), (START, db.iso(START)))
        self.later(minutes=1)
        self.assertEqual(db.iso(), "2031-03-05T18:01:00+00:00")


# ==================================================================== the view
class ViewTests(LogCase):
    def one(self, **values):
        self.clear()
        self.insert(values.pop("source", "jellyfin"), START, film=1, **values)
        return self.plays("opened, finished")[0]

    def test_opened(self):
        for minutes, runtime, want in ((9.9, 120, 0), (10, 120, 1), (6, 12, 1), (5.9, 12, 0), (9.9, None, 0),
                                       (10, None, 1), (0, 120, 0)):
            with self.subTest(minutes=minutes, runtime=runtime):
                self.assertEqual(self.one(minutes=minutes, runtime_min=runtime)[0], want)

    def test_opened_without_minutes(self):
        for source, want in (("trakt", 1), ("correction", 1), ("netflix", 1), ("jellyfin_log", None), ("jellystat", None)):
            with self.subTest(source):
                self.assertEqual(self.one(source=source)[0], want)

    def test_finished(self):
        for pct, want in ((None, None), (79.9, 0), (80, 1), (100, 1)):
            with self.subTest(pct):
                self.assertEqual(self.one(minutes=30, max_pct=pct)[1], want)

    def test_a_marked_list_says_neither(self):
        self.assertEqual(self.one(source="trakt", time_quality="bulk", minutes=30, max_pct=90), (None, None))

    def test_the_time_is_the_start_or_else_the_end(self):
        self.insert("trakt", None, self.at("22:00"), film=1)
        self.insert("jellyfin", self.at("19:00"), self.at("21:00"), film=2)
        self.assertEqual(self.plays("played_at"), [db.iso(self.at("19:00")), db.iso(self.at("22:00"))])

    def test_hidden_rows(self):
        kept = self.insert("jellyfin", START, film=1)
        self.insert("trakt", START, film=1, dup_of=kept)
        self.insert("trakt", START, film=2, removed=1)
        self.insert("trakt", START, film=3, removed=2)
        self.assertEqual(self.plays("source"), ["jellyfin"])


# ============================================================== the pure rules
class SittingTests(unittest.TestCase):
    """One look: the row says 10 minutes watched, position 10 of 120, last seen at 18:00."""

    def look(self, position, wall=INTERVAL, paused=False, runtime=120, **row):
        values = {"id": 1, "person": ALEX, "source": "jellyfin", "item_id": film_id(1), "started_at": db.iso(START),
                  "ended_at": None, "minutes": 10.0, "max_pct": 100 * 10 / 120, "runtime_min": runtime, "is_open": 1,
                  "last_seen_at": db.iso(START), "last_position": 10.0, **row}
        now = START + timedelta(seconds=wall)
        out = dict(viewing_log.sitting(values, position, runtime, paused, now, INTERVAL))
        seen = out["last_seen_at"]
        self.assertEqual(seen if isinstance(seen, str) else db.iso(seen), db.iso(now))
        return out

    def more(self, *args, **kwargs):
        return round(self.look(*args, **kwargs)["minutes"] - 10, 3)

    def test_the_minutes_of_one_look(self):
        # (what happened, position now, seconds since the last look, minutes watched)
        for what, position, wall, want in (
                ("it played on", 10.75, 45, 0.75),
                ("it stood still for a moment", 10.5, 45, 0.5),
                ("a little more than the time that passed", 11.1, 45, 0.75),
                ("the button for 30 seconds ahead", 11.25, 45, 0.75),
                ("a jump far ahead", 100, 45, 0.75),
                ("a jump back", 2, 45, 0.75),
                ("the same place, and not paused", 10, 45, 0.75),
                ("ten minutes without a look, it played on", 20, 600, 10),
                ("ten minutes without a look, four of them played", 14, 600, 4),
                ("ten minutes without a look, a bit more than played", 24, 600, 10),
                ("ten minutes without a look and a jump", 90, 600, 1.5),
                ("ten minutes without a look and a jump back", 5, 600, 1.5),
                ("no position at all", None, 45, 0.75),
                ("no position and a long gap", None, 600, 1.5)):
            with self.subTest(what):
                self.assertEqual(self.more(position, wall), want)

    def test_a_pause_adds_nothing(self):
        for position, wall in ((10, 45), (10, 6 * 3600), (90, 45), (2, 45), (None, 45)):
            with self.subTest(position=position, wall=wall):
                self.assertEqual(self.more(position, wall, paused=True), 0)

    def test_a_clock_that_is_set_back_takes_nothing_away(self):
        for position in (10.75, 10, 50, None):
            with self.subTest(position):
                self.assertGreaterEqual(self.more(position, wall=-3600), 0)
                self.assertLessEqual(self.more(position, wall=-3600), 0.75)

    def test_never_more_than_the_runtime_and_a_tenth(self):
        self.assertAlmostEqual(self.look(5, minutes=131.9)["minutes"], 132, places=3)
        self.assertAlmostEqual(self.look(5, minutes=132.0)["minutes"], 132, places=3)
        self.assertAlmostEqual(self.look(5, minutes=132.0, runtime=None)["minutes"], 132.75, places=3)

    def test_the_furthest_point_stays(self):
        self.assertAlmostEqual(self.look(60)["max_pct"], 50, places=3)
        self.assertAlmostEqual(self.look(2, max_pct=50.0)["max_pct"], 50, places=3)
        self.assertAlmostEqual(self.look(60, paused=True)["max_pct"], 50, places=3)
        self.assertLessEqual(self.look(121)["max_pct"], 100)
        self.assertIsNone(self.look(60, runtime=None, max_pct=None)["max_pct"])

    def test_the_place_is_remembered(self):
        for paused in (False, True):
            self.assertAlmostEqual(self.look(2, paused=paused)["last_position"], 2, places=3)


class PairTests(LogCase):
    """Entries of the activity log to plays; the answer must not depend on their order."""

    def pairs(self, runtimes=None, **kwargs):
        wanted, entries = None, self.jellyfin.log
        for seed in range(6):
            mixed = list(entries)
            random.Random(seed).shuffle(mixed)
            got = [(str(p["ref"]), p["item_id"], p["started_at"][11:16], (p["ended_at"] or "")[11:16],
                    None if p["minutes"] is None else round(p["minutes"], 2))
                   for p in viewing_log.pair_log(mixed, runtimes, **kwargs)]
            got.sort(key=lambda p: (p[2], p[0]))
            self.assertEqual(got, wanted if wanted is not None else got, "the order of the entries matters")
            wanted = got
        return wanted

    def log(self, *plays, item=None):
        item = item or self.jellyfin.film(1)
        return [str(self.jellyfin.logged(ALEX, item, *(t and self.at(t) for t in play))) for play in plays]

    def test_start_and_stop(self):
        a, b = self.log(("10:00", "11:30"), ("14:00", "14:20"))
        self.assertEqual(self.pairs(), [(a, film_id(1), "10:00", "11:30", 90), (b, film_id(1), "14:00", "14:20", 20)])

    def test_a_break_of_less_than_an_hour_is_one_play(self):
        """The minutes are watched minutes, so the break does not count."""
        a, _, c = self.log(("10:00", "10:40"), ("11:30", "12:10"), ("13:15", "13:30"))
        self.assertEqual(self.pairs(), [(a, film_id(1), "10:00", "12:10", 80), (c, film_id(1), "13:15", "13:30", 15)])
        self.assertEqual(len(self.pairs(gap_minutes=30)), 3)

    def test_two_items_at_once(self):
        a, = self.log(("10:00", "11:00"))
        b, = self.log(("10:30", "10:45"), item=self.jellyfin.film(2))
        self.assertEqual(self.pairs(), [(a, film_id(1), "10:00", "11:00", 60), (b, film_id(2), "10:30", "10:45", 15)])

    def test_a_start_without_a_stop(self):
        a, b = self.log(("10:00", None), ("15:00", "16:00"))
        self.assertEqual(self.pairs(), [(a, film_id(1), "10:00", "", None), (b, film_id(1), "15:00", "16:00", 60)])

    def test_only_the_first_stop_counts_and_a_stop_alone_is_nothing(self):
        self.log((None, "09:00"))
        a, _ = self.log(("10:00", "11:00"), (None, "11:20"))
        self.assertEqual(self.pairs(), [(a, film_id(1), "10:00", "11:00", 60)])

    def test_at_most_the_runtime(self):
        a, = self.log(("10:00", "15:00"))
        self.assertEqual(self.pairs({film_id(1): 120}), [(a, film_id(1), "10:00", "15:00", 120)])
        self.assertEqual(self.pairs({film_id(2): 120})[0][4], 300)

    def test_other_events_are_no_plays(self):
        self.jellyfin.entry("SessionStarted", ALEX, film_id(1), self.at("10:00"))
        self.jellyfin.entry("AudioPlayback", ALEX, film_id(1), self.at("10:01"))
        self.assertEqual(self.pairs(), [])
        a, = self.log(("12:00", "13:00"))
        for kind in ("AudioPlaybackStopped", "SessionEnded", "VideoPlaybackPaused"):
            self.jellyfin.entry(kind, ALEX, film_id(1), self.at("12:30"))
        self.assertEqual(self.pairs(), [(a, film_id(1), "12:00", "13:00", 60)])


class BulkTests(unittest.TestCase):
    AT = "2031-03-05T16:09:00+00:00"

    def minutes(self, *rows, **kwargs):
        return {str(m)[:16] for m in viewing_log.bulk_minutes(list(rows), **kwargs)}

    def test_three_different_titles_in_one_minute(self):
        films = [(self.AT, "movie", n, None, None) for n in (1, 2, 3)]
        self.assertEqual(self.minutes(*films), {"2031-03-05T16:09"})
        self.assertEqual(self.minutes(*films[:2]), set(), "the end of one and the start of the next")
        self.assertEqual(self.minutes(*films[:2], n=2), {"2031-03-05T16:09"})
        self.assertEqual(self.minutes(*films[:2], ("2031-03-05T16:10:00+00:00", "movie", 3, None, None)), set())
        self.assertEqual(self.minutes(), set())

    def test_what_is_a_different_title(self):
        self.assertEqual(self.minutes(*[(self.AT, "movie", 1, None, None)] * 5), set())
        self.assertEqual(len(self.minutes(*((self.AT, "episode", 1, 1, n) for n in (1, 2, 3)))), 1)
        self.assertEqual(len(self.minutes((self.AT, "movie", 1, None, None), (self.AT, "episode", 1, 1, 1),
                                          (self.AT, "episode", 1, 2, 1))), 1)
        self.assertEqual(len(self.minutes(*((self.AT, "movie", t, None, None) for t in ("Alpha", "Beta", "Gamma")))), 1)


# ================================================================== recording
class RecordTests(LogCase):
    def test_nobody_is_ticked(self):
        self.jellyfin.play(ALEX, self.jellyfin.film(1))
        self.tick()
        self.passes(3)
        self.assertEqual((self.calls(), self.table()), ([], []))

    def test_a_film_from_start_to_end(self):
        play = self.begin(self.jellyfin.film(1))
        row = self.row()
        self.assertEqual((row["is_open"], row["started_at"], row["ended_at"]), (1, db.iso(START), None))
        self.passes(120)
        self.end(play)
        row = self.row()
        self.assertEqual((row["person"], row["source"], row["media_type"], row["tmdb_id"], row["item_id"],
                          row["season"], row["time_quality"], row["is_open"], row["removed"], row["dup_of"]),
                         (ALEX, "jellyfin", "movie", film_tmdb(1), film_id(1), None, "exact", 0, 0, None))
        self.assertEqual(row["source_ref"], f"{film_id(1)}:{row['started_at']}")
        self.assertEqual((row["started_at"], row["ended_at"]), (db.iso(START), db.iso(self.at("20:00"))))
        self.assertMinutes(row["minutes"], 120)
        self.assertAlmostEqual(row["max_pct"], 100, places=1)
        self.assertAlmostEqual(row["runtime_min"], 120, places=1)
        self.assertEqual(self.plays("title, year, opened, finished"), [(film_title(1), 2020, 1, 1)])
        self.assertEqual(self.jellyfin.asked(ITEMS), [], "the session already had the number")

    def test_the_row_is_written_in_every_pass(self):
        self.begin(self.jellyfin.film(1))
        other = self.open()
        for n in range(1, 5):
            self.passes(0.75)
            minutes, seen = other.execute("SELECT minutes, last_seen_at FROM watch_events").fetchone()
            self.assertMinutes(minutes, n * 0.75)
            self.assertEqual(seen, db.iso(self.now()))

    def test_pauses_do_not_count(self):
        play = self.begin(self.jellyfin.film(1))
        for watched, waited in ((30, 10), (15, 45), (30, 3)):
            self.passes(watched)
            play.pause()
            self.passes(waited)
            play.resume()
        self.passes(15)
        self.end(play)
        row = self.row()
        self.assertMinutes(row["minutes"], 90)
        self.assertAlmostEqual(row["max_pct"], 75, places=1)
        self.assertEqual(row["ended_at"], db.iso(START + timedelta(minutes=148)))
        self.assertEqual(self.plays("opened, finished"), [(1, 0)])

    def test_a_pause_over_night(self):
        play = self.begin(self.jellyfin.film(1))
        self.passes(60)
        play.pause()
        self.passes(10 * 60)
        play.resume()
        self.passes(60)
        self.end(play)
        self.assertMinutes(self.row()["minutes"], 120)
        self.assertEqual(self.plays("played_at"), [db.iso(START)])

    def test_the_television_was_off_over_night(self):
        play = self.begin(self.jellyfin.film(1))
        self.passes(60)
        self.end(play)
        self.later(hours=10)
        self.end_after(self.begin(film_id(1), at=60), 60)
        first, second = self.rows()
        self.assertMinutes(first["minutes"], 60)
        self.assertMinutes(second["minutes"], 60)
        self.assertEqual(self.plays("finished"), [0, 1])

    def end_after(self, play, minutes):
        self.passes(minutes)
        self.end(play)

    def test_a_short_stop_is_one_play(self):
        self.end_after(self.begin(self.jellyfin.film(1)), 40)
        self.later(minutes=10)
        self.end_after(self.begin(film_id(1), at=40), 80)
        self.assertEqual(self.plays("played_at"), [db.iso(START)])
        self.sound()

    def test_the_same_film_on_two_evenings(self):
        self.jellyfin.film(1)
        for _ in range(2):
            self.end_after(self.begin(film_id(1)), 120)
            self.later(days=1)
        self.assertEqual(self.count(), 2)
        for minutes in self.plays("minutes"):
            self.assertMinutes(minutes, 120)

    def test_stopped_and_resumed_is_one_play(self):
        """Many players stop instead of pausing. In two halves nobody would have seen the end."""
        for wait, minutes, finished in ((10, [114], [1]), (45, [60, 54], [0, 1])):
            with self.subTest(wait=wait):
                self.clear()
                film = self.jellyfin.film(1)
                play = self.begin(film)
                self.passes(60)
                left = play.position()
                self.end(play)
                self.later(minutes=wait)
                play = self.begin(film, at=left + 5)   # skipped a little: that was not watched
                self.assertEqual([row["is_open"] for row in self.rows("is_open = 1")], [1])
                self.passes(54)
                self.end(play)
                self.sound()
                for (got, done), want, end in zip(self.plays("minutes, finished"), minutes, finished, strict=True):
                    self.assertAlmostEqual(got, want, delta=2.5)
                    self.assertEqual(done, end)

    def test_a_jump_to_the_end(self):
        play = self.begin(self.jellyfin.film(1))
        self.passes(6)
        play.jump(118)
        self.passes(1.5)
        self.end(play)
        row = self.row()
        self.assertMinutes(row["minutes"], 7.5)
        self.assertGreaterEqual(row["max_pct"], 98)
        self.assertEqual(self.plays("opened, finished"), [(0, 1)])

    def test_a_jump_back(self):
        play = self.begin(self.jellyfin.film(1))
        self.passes(30)
        play.jump(0)
        self.passes(30)
        self.end(play)
        self.assertMinutes(self.row()["minutes"], 60)
        self.assertAlmostEqual(self.row()["max_pct"], 25, places=1)

    def test_one_episode_again_and_again_is_not_endless(self):
        play = self.begin(self.jellyfin.episode(1, 1, 1, runtime=20))
        for _ in range(4):
            self.passes(19.5)
            play.jump(0)
        self.end(play)
        self.assertMinutes(self.row()["minutes"], 22)

    def test_without_a_runtime(self):
        play = self.begin(self.jellyfin.film(1, runtime=None))
        self.passes(30)
        self.end(play)
        row = self.row()
        self.assertMinutes(row["minutes"], 30)
        self.assertEqual((row["runtime_min"], row["max_pct"]), (None, None))
        self.assertEqual(self.plays("opened, finished"), [(1, None)])

    def test_without_a_position(self):
        play = self.jellyfin.play(ALEX, self.jellyfin.film(1))
        play.no_position = True
        self.look()
        self.passes(30)
        self.end(play)
        self.assertMinutes(self.row()["minutes"], 30)

    def test_the_general_dry_run_does_not_stop_it(self):
        self.setting(DRY_RUN="true")
        with patch.object(ma, "DRY_RUN", True):
            self.end_after(self.begin(self.jellyfin.film(1)), 30)
        self.assertMinutes(self.row()["minutes"], 30)

    # ---- who and what
    def test_only_people_with_a_tick(self):
        self.jellyfin.play(KIM, self.jellyfin.film(1), device="Bedroom")
        self.jellyfin.play(None, film_id(1), device="Nobody")
        self.passes(6)
        self.assertEqual(self.table(), [])

    def test_the_other_way_to_write_an_id(self):
        self.tick(dashed(ALEX))
        self.jellyfin.play(dashed(ALEX).lower(), self.jellyfin.film(1))
        self.passes(3)
        self.assertEqual(self.row()["person"], ALEX)

    def test_a_tick_taken_away_counts_at_once(self):
        self.tick(ALEX, KIM)
        self.begin(self.jellyfin.film(1))
        self.begin(film_id(1), user=KIM, device="Bedroom")
        self.passes(15)
        self.tick(KIM)
        self.passes(15)
        self.assertMinutes(self.row("person = ?", ALEX)["minutes"], 15)
        self.assertMinutes(self.row("person = ?", KIM)["minutes"], 30)

    def test_only_films_and_episodes(self):
        for n, kind in enumerate(("Trailer", "Audio", "TvChannel", "Video", "MusicVideo"), 1):
            self.jellyfin.play(ALEX, self.jellyfin.film(n, Type=kind), device=f"Device {n}")
        self.passes(6)
        self.assertEqual(self.table(), [])

    def test_two_people_at_once(self):
        self.tick(ALEX, KIM)
        one = self.begin(self.jellyfin.film(1))
        two = self.begin(film_id(1), user=KIM, device="Bedroom")
        self.passes(30)
        one.pause()
        self.passes(15)
        self.end(two)
        self.assertEqual(self.row("is_open = 1")["person"], ALEX)
        self.end(one)
        self.assertMinutes(self.row("person = ?", ALEX)["minutes"], 30)
        self.assertMinutes(self.row("person = ?", KIM)["minutes"], 45)
        self.assertEqual(self.count(), 2)

    def test_one_person_on_two_devices(self):
        """The same film is one play, its minutes count once, and the furthest position counts."""
        for places in ((0, 30), (30, 0)):
            with self.subTest(places):
                self.clear()
                one, two = (self.jellyfin.play(ALEX, self.jellyfin.film(1), at=at, device=f"Device {at}")
                            for at in places)
                self.look()
                self.passes(15)
                self.assertMinutes(self.row()["minutes"], 15)
                self.assertAlmostEqual(self.row()["max_pct"], 37.5, places=1)
                one.stop()
                self.passes(15)
                self.end(two)
                self.assertMinutes(self.row()["minutes"], 30)
                self.assertEqual(self.count(), 1)

    def test_two_films_on_two_devices(self):
        self.begin(self.jellyfin.film(1))
        self.begin(self.jellyfin.film(2), device="Bedroom")
        self.passes(15)
        self.assertEqual([r["tmdb_id"] for r in self.rows()], [film_tmdb(1), film_tmdb(2)])
        for row in self.rows():
            self.assertMinutes(row["minutes"], 15)

    def test_one_episode_after_the_other(self):
        play = self.begin(self.jellyfin.episode(1, 1, 1))
        self.passes(45)
        play.stop()
        play = self.begin(self.jellyfin.episode(1, 1, 2))
        self.passes(45)
        self.end(play)
        self.assertEqual([(r["tmdb_id"], r["season"], r["episode"], r["is_open"]) for r in self.rows()],
                         [(show_tmdb(1), 1, 1, 0), (show_tmdb(1), 1, 2, 0)])
        for row in self.rows():
            self.assertMinutes(row["minutes"], 45)

    # ---- the numbers
    def test_an_episode_goes_by_the_number_of_its_show(self):
        self.end_after(self.begin(self.jellyfin.episode(1, 2, 3)), 45)
        row = self.row()
        self.assertEqual((row["media_type"], row["tmdb_id"], row["season"], row["episode"], row["item_id"],
                          row["series_item_id"], row["title"], row["episode_title"]),
                         ("episode", show_tmdb(1), 2, 3, episode_id(1, 2, 3), show_id(1), show_title(1),
                          episode_title(2, 3)))

    def test_the_number_of_a_show_is_asked_once(self):
        for number in (1, 2, 3):
            self.end_after(self.begin(self.jellyfin.episode(1, 1, number)), 6)
        self.assertEqual([c.query["ids"].replace("-", "") for c in self.jellyfin.asked(ITEMS)], [show_id(1)])
        self.assertEqual({r["tmdb_id"] for r in self.rows()}, {show_tmdb(1)})

    def test_a_film_whose_session_has_no_numbers(self):
        play = self.jellyfin.play(ALEX, self.jellyfin.film(1))
        play.fields["ProviderIds"] = None
        self.look()
        self.passes(6)
        self.assertEqual(self.row()["tmdb_id"], film_tmdb(1))
        self.assertEqual(len(self.jellyfin.asked(ITEMS)), 1)

    def test_a_failed_look_up_is_tried_again_every_ten_minutes(self):
        for item, number in ((self.jellyfin.episode(1, 1, 1), show_tmdb(1)), (self.jellyfin.film(1), film_tmdb(1))):
            for bad in BAD_ANSWERS:
                with self.subTest(item=item[:2], bad=str(bad)[:40]):
                    self.clear()
                    self.jellyfin.playing.clear()
                    self.jellyfin.broken = {ITEMS: bad}
                    play = self.jellyfin.play(ALEX, item)
                    if item == film_id(1):
                        play.fields["ProviderIds"] = None
                    self.look()
                    self.passes(24)
                    self.assertIsNone(self.row()["tmdb_id"])
                    self.assertMinutes(self.row()["minutes"], 24)
                    self.assertIn(len(self.jellyfin.asked(ITEMS)), (2, 3), "asked in 24 minutes")
                    self.jellyfin.broken = {}
                    self.passes(11)
                    self.assertEqual(self.row()["tmdb_id"], number)
                    self.assertMinutes(self.row()["minutes"], 35)

    def test_an_episode_without_numbers(self):
        """No season, no episode, a show nobody has a number for: still two plays."""
        self.jellyfin.show(1, tmdb=None)
        for number in (1, 2):
            item = self.jellyfin.episode(1, 1, number, ParentIndexNumber=None, IndexNumber=None)
            self.end_after(self.begin(item), 45)
        for row in self.rows():
            self.assertEqual((row["media_type"], row["tmdb_id"], row["season"], row["episode"], row["series_item_id"]),
                             ("episode", None, None, None, show_id(1)))
            self.assertMinutes(row["minutes"], 45)
        self.assertEqual(self.count(), 2)

    def test_two_episodes_without_numbers_of_a_known_show(self):
        """"Not known" is not a number both have."""
        for number in (1, 2):
            item = self.jellyfin.episode(1, 1, number, ParentIndexNumber=None, IndexNumber=None)
            self.end_after(self.begin(item), 45)
        self.assertEqual(self.plays("tmdb_id"), [show_tmdb(1)] * 2)

    # ---- trouble
    def test_a_failed_read_changes_nothing(self):
        play = self.begin(self.jellyfin.film(1))
        self.passes(15)
        for bad in (*BAD_ANSWERS, (200, ["x"]), (200, "null")):
            with self.subTest(str(bad)[:60]):
                before = self.table()
                self.jellyfin.broken = {SESSIONS: bad}
                self.later(seconds=INTERVAL)
                self.look()
                self.assertEqual(self.table(), before)
        self.jellyfin.broken = {}
        self.later(seconds=INTERVAL)
        self.look()
        self.assertMinutes(self.row()["minutes"], 15 + 0.75 * 12)
        self.end(play)
        self.assertEqual(self.count(), 1)

    def test_a_session_that_comes_and_goes(self):
        """The place in the film proves that it went on."""
        for seen, gone in ((INTERVAL, INTERVAL), (25 * 60, 25 * 60)):
            with self.subTest(gone=gone):
                self.clear()
                play = self.begin(self.jellyfin.film(1))
                for _ in range(round(100 * 60 / (seen + gone))):
                    self.passes(seen / 60)
                    self.jellyfin.broken = {SESSIONS: (200, [])}
                    self.look()
                    self.later(seconds=gone)
                    self.jellyfin.broken = {}
                    self.look()
                self.end(play)
                self.assertMinutes(self.row()["minutes"], 100, off=2)

    def test_the_clock_was_ahead_for_days(self):
        film = self.jellyfin.film(1)
        self.later(days=10)
        play = self.begin(film)
        self.passes(5)
        self.end(play)
        self.later(days=-10, hours=3)
        play = self.begin(film)
        self.passes(100)
        self.end(play)
        self.assertEqual([at[:10] for at in self.plays("played_at")], ["2031-03-05", "2031-03-15"])
        self.assertMinutes(self.plays("minutes")[0], 100, off=1)

    def test_a_typed_name_records_nobody(self):
        self.tick("Alex Example")
        self.begin(self.jellyfin.film(1))
        self.assertEqual((viewing_log.recorded(), self.rows(), self.calls()), (set(), [], []))

    def test_jellyfin_is_away_for_two_hours_and_the_film_goes_on(self):
        play = self.begin(self.jellyfin.film(1, runtime=200))
        self.passes(30)
        self.jellyfin.broken = {SESSIONS: DOWN}
        self.passes(120)
        self.jellyfin.broken = {}
        self.passes(15)
        self.end(play)
        self.assertMinutes(self.row()["minutes"], 165)

    def test_the_loop_stood_still_and_somebody_jumped(self):
        """It can't know what happened in between, so it counts two passes."""
        play = self.begin(self.jellyfin.film(1))
        self.passes(15)
        play.jump(80)
        self.later(minutes=20)
        self.look()
        self.assertMinutes(self.row()["minutes"], 16.5)
        self.end(play)

    def test_a_break_after_the_clock_was_ahead(self):
        film = self.jellyfin.film(1)
        self.later(days=10)
        play = self.begin(film)
        self.passes(5)
        self.end(play)
        self.later(days=-10, hours=3)
        play = self.begin(film)
        self.passes(50)
        self.end(play)
        self.later(minutes=10)
        play = self.begin(film, at=50)
        self.passes(60)
        self.end(play)
        self.assertEqual([round(m) for m in self.plays("minutes")], [110, 5])

    def test_more_than_three_hours_without_a_look(self):
        """Then it is a new row, and the old one ended when it was last seen."""
        for gap, count in ((2.9, 1), (3.1, 2)):
            with self.subTest(gap):
                self.clear()
                self.jellyfin.playing.clear()
                self.begin(self.jellyfin.film(1, runtime=600))
                self.passes(30)
                self.later(hours=gap)
                self.look()
                rows = self.rows()
                self.assertEqual(len(rows), count)
                self.assertEqual([r["is_open"] for r in rows], [0] * (count - 1) + [1])
                if count == 2:
                    self.assertEqual(rows[0]["ended_at"], db.iso(self.at("18:30")))
                    self.assertMinutes(rows[0]["minutes"], 30)
                    self.assertEqual(rows[1]["started_at"], db.iso(self.now()))
                    self.assertMinutes(rows[1]["minutes"], 0)

    def test_a_restart_in_the_middle(self):
        play = self.begin(self.jellyfin.film(1))
        self.passes(30)
        self.conn.close()
        self.conn = self.open()
        self.restart()
        self.later(minutes=3)
        self.look()
        self.passes(27)
        self.end(play)
        self.assertMinutes(self.row()["minutes"], 60)
        self.assertEqual(self.row()["started_at"], db.iso(START))

    def test_it_ended_while_the_container_was_away(self):
        for hours in (1, 8):
            with self.subTest(hours):
                self.clear()
                play = self.begin(self.jellyfin.film(1))
                self.passes(30)
                play.stop()
                self.later(hours=hours)
                self.restart()
                self.look()
                row = self.row()
                self.assertEqual((row["is_open"], row["ended_at"]), (0, db.iso(self.at("18:30"))))
                self.assertMinutes(row["minutes"], 30)

    def test_a_clock_that_is_set_back(self):
        for back in (10, 60):
            with self.subTest(back):
                self.clear()
                play = self.begin(self.jellyfin.film(1))
                self.passes(30)
                position = play.position()
                self.later(minutes=-back)
                play.jump(position)
                self.look()
                self.assertMinutes(self.row()["minutes"], 30, off=0.75)
                self.passes(30)
                self.end(play)
                self.assertMinutes(self.row()["minutes"], 60, off=0.75)
                self.assertEqual((self.row()["is_open"], self.count()), (0, 1))

    def test_killed_while_it_asks_for_a_number(self):
        play = self.jellyfin.play(ALEX, self.jellyfin.episode(1, 1, 1))
        self.jellyfin.broken = {ITEMS: Killed()}
        with self.assertRaises(Killed):
            self.look()
        self.conn.close()
        self.conn = self.open()
        self.restart()
        self.jellyfin.broken = {}
        self.passes(30)
        self.end(play)
        self.assertEqual((self.row()["tmdb_id"], self.count()), (show_tmdb(1), 1))
        self.assertMinutes(self.row()["minutes"], 30, off=0.75)

    def test_a_database_that_refuses_for_a_while(self):
        play = self.begin(self.jellyfin.film(1))
        self.passes(9)
        with self.disk_trouble("UPDATE"):
            for _ in range(4):
                self.later(seconds=INTERVAL)
                self.attempt(self.look)
        self.passes(9)
        self.end(play)
        self.assertMinutes(self.row()["minutes"], 21)

    def test_random_sittings(self):
        """Uneven passes, pauses and jumps at any moment. The truth is counted from the first look
        to the last. The look that finds a pause counts nothing, so each pause may cost one pass."""
        for seed in range(30):
            with self.subTest(seed=seed):
                rng = random.Random(seed)
                longest, truth, pauses = 80, 0, 0
                play = self.begin(self.jellyfin.film(seed, runtime=300), at=rng.randint(60, 100))
                for _ in range(rng.randint(20, 120)):
                    step = rng.randint(20, longest)
                    first = rng.randint(1, step - 1)
                    self.later(seconds=first)
                    truth += 0 if play.paused else first
                    chance = rng.random()
                    if chance < 0.12:
                        pauses += not play.paused
                        play.resume() if play.paused else play.pause()
                    elif chance < 0.2 and not play.paused:
                        play.jump(rng.choice([p for p in range(10, 200, 10) if abs(p - play.position()) > 10]))
                    self.later(seconds=step - first)
                    truth += 0 if play.paused else step - first
                    self.look()
                self.end(play)
                got = self.row("item_id = ?", film_id(seed))["minutes"]
                self.assertLessEqual(got, truth / 60 + 0.1, "more than was watched")
                self.assertGreaterEqual(got, (truth - longest * max(1, pauses)) / 60 - 0.1, "too much is missing")
                self.later(days=1)

    def test_passes_that_are_not_whole_seconds(self):
        """The times in the table have no fractions; that must not add up."""
        play = self.begin(self.jellyfin.film(1))
        for _ in range(80):
            self.later(seconds=45.37)
            self.look()
        self.end(play)
        self.assertMinutes(self.row()["minutes"], 80 * 45.37 / 60, off=INTERVAL / 60)


# ==================================================================== merging
class MergeTests(LogCase):
    def merged(self, *rows):
        """How many plays are left of these rows, whichever came first."""
        counts = set()
        for order in itertools.permutations(rows):
            with self.conn:
                self.conn.execute("DELETE FROM watch_events")
            for source, start, end, more in order:
                self.insert(source, start and self.at(start), end and self.at(end), **more)
            self.merge()
            self.sound()
            counts.add(self.count())
        self.assertEqual(len(counts), 1, "the order matters")
        return counts.pop()

    def test_a_start_without_an_end_tells_less_than_a_short_look(self):
        for source, start, end, more in (("jellyfin", "20:00", "20:03", {**self.FILM, "minutes": 3, "max_pct": 2}),
                                         ("jellyfin_log", "20:00", None, self.FILM)):
            self.insert(source, self.at(start), end and self.at(end), **more)
        self.merge()
        self.assertEqual(self.plays("source, minutes, opened"), [("jellyfin", 3, 0)])

    FILM = {"film": 1, "runtime_min": 120}
    EPISODE = {"episode": (1, 1, 1), "runtime_min": 45}

    def test_a_play_and_a_moment(self):
        """The film ran from 14:00 to 16:00. 15 minutes before and 30 after still belong to it."""
        play = ("jellyfin", "14:00", "16:00", self.FILM)
        for when, count in (("13:25", 2), ("13:46", 1), ("14:00", 1), ("15:00", 1), ("16:29", 1), ("16:35", 2)):
            for moment_of in ((when, None), (None, when)):
                with self.subTest(when=when, start=bool(moment_of[0])):
                    self.assertEqual(self.merged(play, ("trakt", *moment_of, self.FILM)), count)

    def test_two_plays_with_a_length(self):
        play = ("jellyfin", "14:00", "16:00", self.FILM)
        for start, end, count in (("14:01", "16:01", 1), ("14:30", "15:00", 1), ("13:00", "17:00", 1),
                                  ("16:25", "17:00", 1), ("16:40", "18:00", 2), ("11:00", "13:25", 2)):
            with self.subTest(start):
                self.assertEqual(self.merged(play, ("jellystat", start, end, self.FILM)), count)

    def test_two_moments(self):
        """Three hours, or for a long film its runtime and half an hour."""
        for title, end, count in ((self.EPISODE, "12:50", 1), (self.EPISODE, "13:10", 2),
                                  ({"film": 1}, "12:50", 1), ({"film": 1}, "13:10", 2),
                                  ({"film": 1, "runtime_min": 100}, "12:50", 1),
                                  ({"film": 1, "runtime_min": 200}, "13:45", 1),
                                  ({"film": 1, "runtime_min": 200}, "13:55", 2)):
            with self.subTest(title=title, end=end):
                self.assertEqual(self.merged(("trakt", "10:00", None, title), ("trakt", None, end, title)), count)

    def test_different_titles_stay_apart(self):
        play = ("jellyfin", "14:00", "14:45", self.EPISODE)
        for other in ({"episode": (1, 1, 2)}, {"episode": (1, 2, 1)}, {"episode": (2, 1, 1)}, {"film": 1},
                      {**self.EPISODE, "person": KIM}):
            with self.subTest(str(other)):
                self.assertEqual(self.merged(play, ("trakt", "14:00", None, other)), 2)

    def test_a_chain_does_not_swallow_a_second_viewing(self):
        """Each is near the one before it, but the third is far from the first."""
        self.assertEqual(self.merged(("trakt", "10:00", None, self.EPISODE), ("trakt", "12:30", None, self.EPISODE),
                                     ("trakt", "15:00", None, self.EPISODE)), 2)
        self.assertEqual(self.merged(("jellyfin", "14:00", "16:00", self.FILM), ("trakt", None, "16:20", self.FILM),
                                     ("trakt", "17:10", None, self.FILM)), 2)

    def test_which_row_is_kept(self):
        best_first = (("jellyfin", "10:00", "11:00", None), ("jellystat", "10:01", "11:01", None),
                      ("jellyfin_log", "10:02", "11:02", None), ("correction", "10:03", None, None),
                      ("trakt", None, "11:00", "scrobble"), ("trakt", "10:00", None, "watch"))
        for one, two in itertools.combinations(best_first, 2):
            for pair in ((one, two), (two, one)):
                with self.subTest(pair=[p[0] + str(p[3] or "") for p in pair]):
                    self.clear()
                    ids = {row: self.insert(row[0], row[1] and self.at(row[1]), row[2] and self.at(row[2]), film=1)
                           for row in pair}
                    self.merge()
                    self.assertEqual({r["id"]: r["dup_of"] for r in self.rows()}, {ids[one]: None, ids[two]: ids[one]})

    def test_a_row_that_is_gone_represents_nothing(self):
        for removed in (1, 2):
            self.clear()
            best = self.insert("jellystat", self.at("10:00"), self.at("12:00"), film=1)
            other = self.insert("trakt", None, self.at("12:00"), film=1)
            self.merge()
            self.assertEqual(self.plays("id"), [best])
            with self.conn:
                self.conn.execute("UPDATE watch_events SET removed = ? WHERE id = ?", (removed, best))
            self.merge()
            self.sound()
            self.assertEqual(self.plays("id"), [other])

    # ---- marked lists
    def test_three_titles_in_one_minute_are_a_list(self):
        for count, quality in ((2, "minute"), (3, "bulk"), (4, "bulk")):
            with self.subTest(count):
                self.clear()
                for n in range(count):
                    self.insert("trakt", self.at("10:00"), film=n)
                self.merge()
                self.assertEqual(self.plays("time_quality"), [quality] * count)
                self.assertEqual(self.plays("opened"), [1 if quality == "minute" else None] * count)

    def test_the_end_of_one_and_the_start_of_the_next_are_no_list(self):
        self.insert("trakt", None, self.at("10:45"), episode=(1, 1, 1))
        self.insert("trakt", self.at("10:45"), episode=(1, 1, 2))
        self.insert("trakt", self.at("10:45"), episode=(1, 1, 2))
        self.merge()
        self.assertEqual(self.plays("time_quality"), ["minute"] * 2)

    def test_forty_marked_episodes(self):
        for n in range(1, 41):
            self.insert("trakt", self.at("10:00"), episode=(1, 1, n))
        self.merge()
        self.assertEqual(self.plays("time_quality, opened, finished"), [("bulk", None, None)] * 40)
        # Marked again another day: still 40 titles.
        for n in range(1, 41):
            self.insert("trakt", self.at("11:00", day=7), episode=(1, 1, n))
        self.merge()
        self.sound()
        self.assertEqual(self.plays("season, episode"), [(1, n) for n in range(1, 41)])

    def test_a_list_counts_only_without_a_real_play(self):
        real = self.insert("trakt", self.at("20:00", day=1) - timedelta(days=700), film=1)
        for n in (1, 2, 3):
            self.insert("trakt", self.at("10:00"), film=n)
        self.merge()
        self.sound()
        self.assertEqual(self.plays("id", "tmdb_id = ?", film_tmdb(1)), [real])
        self.assertEqual(self.count(), 3)

    def test_a_glance_does_not_hide_that_it_was_seen(self):
        for minutes, qualities in ((1, ["bulk", "exact"]), (30, ["exact"]), (None, ["exact"])):
            with self.subTest(minutes=minutes):
                self.clear()
                for n in (1, 2, 3):
                    self.insert("trakt", self.at("10:00"), film=n)
                self.insert("jellyfin", self.at("20:00", day=9), self.at("20:40", day=9), film=1, minutes=minutes)
                self.merge()
                self.sound()
                self.assertEqual(sorted(self.plays("time_quality", "tmdb_id = ?", film_tmdb(1))), qualities)

    def test_a_glance_does_not_hide_a_scrobble(self):
        """The container came back for the last minute; Trakt knows that it was seen."""
        self.assertEqual(self.merged(("jellyfin", "20:21", "20:22", {**self.EPISODE, "minutes": 1}),
                                     ("trakt", None, "20:22", {"episode": (1, 1, 1)})), 1)
        self.assertEqual(self.plays("source, opened"), [("trakt", 1)])

    def test_only_trakt_has_lists(self):
        for n in (1, 2, 3):
            self.insert("jellystat", self.at("10:00"), self.at("11:00"), film=n, minutes=60)
        self.merge()
        self.assertEqual(self.plays("time_quality"), ["exact"] * 3)

    def test_everything_is_worked_out_anew(self):
        """Two rows of the list were moved to another minute; the last one is a play again."""
        ids = [self.insert("trakt", self.at("10:00"), film=n) for n in (1, 2, 3)]
        self.merge()
        with self.conn:
            self.conn.execute("DELETE FROM watch_events WHERE id IN (?, ?)", ids[1:])
        self.merge()
        self.assertEqual(self.plays("time_quality, opened"), [("minute", 1)])

    # ---- days and items
    def test_a_day_goes_by_the_local_date(self):
        """03:00 UTC on the 6th is nine in the evening of the 5th in Chicago."""
        self.setting(TRAKT_DISCOVERY_TZ="America/Chicago")
        for day, count in ((3, 2), (4, 1), (5, 1), (6, 1), (7, 2)):
            with self.subTest(day):
                self.clear()
                self.restart()
                kept = self.insert("jellystat", self.at("03:00", day=6), self.at("04:00", day=6), film=1, minutes=60)
                self.insert("trakt", datetime(2031, 1, 1, tzinfo=timezone.utc), film=1)
                self.correct({"wrong": self.wrong("2031-01-01T00:00", film=1),
                              "plays": [{"day": f"2031-03-{day:02}", "minutes": None}]})
                self.merge()
                self.sound()
                self.assertEqual(self.count(), count)
                self.assertIn(kept, self.plays("id"))

    def test_rows_without_a_number_go_by_their_item(self):
        nameless = {"media_type": "movie", "title": film_title(1)}
        for item, known, count in ((film_id(1), False, 1), (film_id(2), False, 2), (film_id(1), True, 1),
                                   (film_id(2), True, 2), (None, False, 2)):
            with self.subTest(item=item, known=known):
                self.clear()
                self.insert("jellyfin_log", self.at("10:00"), self.at("12:00"), item_id=film_id(1), **nameless)
                self.insert("jellystat", self.at("10:01"), self.at("12:01"), item_id=item,
                            **nameless, **({"tmdb_id": film_tmdb(1)} if known else {}))
                self.merge()
                self.sound()
                self.assertEqual(self.count(), count)

    # ---- as a whole
    def test_a_second_time_changes_nothing(self):
        self.insert("jellyfin", self.at("10:00"), self.at("12:00"), film=1)
        for n in (1, 2, 3):
            self.insert("trakt", self.at("12:00"), film=n)
        self.assertGreater(self.merge(), 0)
        before = self.table()
        self.assertEqual(self.merge(), 0)
        self.assertEqual(self.table(), before)

    def test_one_person_or_everybody(self):
        for person in (ALEX, KIM):
            self.insert("trakt", self.at("10:00"), film=1, person=person)
            self.insert("trakt", None, self.at("12:00"), film=1, person=person)
        self.merge(ALEX)
        self.assertEqual((self.count("person = ?", ALEX), self.count("person = ?", KIM)), (1, 2))
        self.merge()
        self.assertEqual((self.count("person = ?", ALEX), self.count("person = ?", KIM)), (1, 1))

    def test_all_or_nothing(self):
        self.insert("trakt", self.at("10:00"), film=1)
        self.insert("trakt", None, self.at("12:00"), film=1)
        for n in range(2, 12):
            self.insert("trakt", self.at("14:00"), film=n)
        last = max(r["id"] for r in self.rows())
        before = self.table()
        with self.disk_trouble("UPDATE", f"NEW.id = {last}"):
            self.assertIsInstance(self.attempt(viewing_log.merge, self.conn), Exception)
        self.assertEqual(self.table(), before)
        self.merge()
        self.assertEqual(self.count(), 11)

    @staticmethod
    def same(one, two):
        """The rule for one title in minutes, written down a second time. None: the words leave it open."""
        (a, b), (c, d) = sorted(((one[0], one[1]), (two[0], two[1])))
        if a == b and c == d:
            return c - a <= 180
        if a == b < c and 15 < c - b <= 30:
            return None
        return c - b <= (15 if a == b else 30)

    def test_random_plays_in_any_order(self):
        """The view is the same whatever came first; a pointer goes to a row that fits, and no two
        plays that are left belong together. All times are multiples of 7 minutes, so none is on an edge."""
        for seed in range(25):
            rng = random.Random(seed)
            rows = {}
            for _ in range(rng.randint(4, 14)):
                source = rng.choice(("jellyfin", "jellystat", "jellyfin_log", "scrobble", "watch"))
                start, title = 7 * rng.randint(0, 120), rng.randint(1, 2)
                length = 7 * rng.randint(1, 12) if source.startswith("jelly") else 0
                rows[source, title, start] = length
            if len({(t, s) for (k, t, s) in rows if not k.startswith("jelly")}) != \
                    len({s for (k, t, s) in rows if not k.startswith("jelly")}):
                continue  # two titles in one minute; the lists have tests of their own
            views = []
            for _ in range(4):
                order = list(rows.items())
                rng.shuffle(order)
                self.clear()
                times = {}
                for (source, title, start), length in order:
                    begin, end = self.at("00:00") + timedelta(minutes=start), None
                    end = begin + timedelta(minutes=length)
                    trakt = not source.startswith("jelly")
                    number = self.insert("trakt" if trakt else source, None if source == "scrobble" else begin,
                                         None if source == "watch" else end, episode=(title, 1, 1),
                                         minutes=None if trakt else length)
                    times[number] = (title, (start, start + length))
                self.merge()
                self.sound()
                views.append(self.view())
                found = self.rows()
                for row in found:
                    if row["dup_of"]:
                        self.assertIsNot(self.same(times[row["id"]][1], times[row["dup_of"]][1]), False, f"seed {seed}")
                kept = [times[r["id"]] for r in found if not r["dup_of"]]
                for one, two in itertools.combinations(kept, 2):
                    if one[0] == two[0]:
                        self.assertIsNot(self.same(one[1], two[1]), True, f"seed {seed}")
            self.assertEqual([v for v in views if v != views[0]], [], f"seed {seed}: the order matters")

    def test_the_rule_without_a_database(self):
        self.insert("jellyfin", self.at("10:00"), self.at("12:00"), film=1)
        self.insert("trakt", None, self.at("12:00"), film=1)
        for n in (2, 3, 4):
            self.insert("trakt", self.at("15:00"), film=n)
        rows = self.rows()
        first, second, *marked = [r["id"] for r in rows]
        want = {first: ("exact", None), second: ("minute", first), **{n: ("bulk", None) for n in marked}}
        for order in itertools.permutations(rows):
            got = viewing_log.merged(list(order), ZoneInfo("UTC"))
            self.assertEqual({k: tuple(v) for k, v in got.items()}, want)

    def test_a_long_history_is_no_matter_of_minutes(self):
        """The hourly step has two minutes for everything."""
        with self.conn:
            for n in range(9000):
                self.conn.execute(
                    "INSERT INTO watch_events (person, source, source_ref, media_type, tmdb_id, season, episode, "
                    "started_at, time_quality, created_at) VALUES (?, 'trakt', ?, 'episode', ?, 1, ?, ?, 'minute', ?)",
                    (ALEX, str(n), show_tmdb(n % 90), n % 50, db.iso(START - timedelta(minutes=60 * (n // 4))),
                     db.iso(START)))
        began = time.perf_counter()
        self.merge()
        self.assertLess(time.perf_counter() - began, 20)


# ====================================================================== Trakt
class TraktTests(LogCase):
    def many(self, count, first=1):
        """Films, one every five hours; number `first` is the newest."""
        for n in range(first, first + count):
            self.trakt.add(START - timedelta(hours=5 * n), film=n, tell=False)
        self.trakt.tell("movies")

    def hour(self):
        self.later(hours=1)
        self.forget_calls()
        return self.sync()

    def new(self, out):
        return (out or {}).get("new", 0)

    def shown(self):
        return sorted(r["tmdb_id"] - film_tmdb(0) for r in self.rows("removed = 0"))

    def test_the_first_time_everything_is_read(self):
        self.many(620)
        out = self.sync()
        self.assertEqual((out["new"], out["gone"], out["known"]), (620, 0, 0))
        self.assertEqual(self.shown(), list(range(1, 621)))
        for call in self.trakt.whole() + self.trakt.windows():
            self.assertEqual(call.query["limit"], "250")

    def test_what_a_row_becomes(self):
        film = self.trakt.add(self.at("10:00"), film=1, action="watch")
        end = self.trakt.add(self.at("12:00"), film=2, action="scrobble")
        check = self.trakt.add(self.at("14:00"), episode=(1, 2, 3), action="checkin")
        self.sync()
        got = {r["source_ref"]: r for r in self.rows()}
        self.assertEqual(set(got), {str(film), str(end), str(check)})
        for row in got.values():
            self.assertEqual((row["person"], row["source"], row["time_quality"], row["minutes"], row["is_open"]),
                             (ALEX, "trakt", "minute", None, 0))
        one, two, three = got[str(film)], got[str(end)], got[str(check)]
        self.assertEqual((one["started_at"], one["ended_at"]), (db.iso(self.at("10:00")), None))
        self.assertEqual((two["started_at"], two["ended_at"]), (None, db.iso(self.at("12:00"))))
        self.assertEqual((three["started_at"], three["ended_at"]), (db.iso(self.at("14:00")), None))
        self.assertEqual((one["media_type"], one["tmdb_id"], one["title"], one["year"]),
                         ("movie", film_tmdb(1), film_title(1), 2020))
        self.assertEqual((three["media_type"], three["tmdb_id"], three["season"], three["episode"], three["title"],
                          three["episode_title"]), ("episode", show_tmdb(1), 2, 3, show_title(1), episode_title(2, 3)))

    def test_specials_and_titles_without_a_number(self):
        self.trakt.add(self.at("10:00"), episode=(1, 0, 1))
        self.trakt.add(self.at("12:00"), film=1, tmdb=None)
        self.assertEqual(self.sync()["new"], 2)
        self.assertEqual([(r["tmdb_id"], r["season"]) for r in self.rows()], [(show_tmdb(1), 0), (None, None)])

    def test_nothing_new_costs_one_request(self):
        self.many(3)
        self.sync()
        for _ in range(5):
            self.assertEqual(self.new(self.hour()), 0)
            self.assertEqual([c.path for c in self.trakt.calls], [ACTIVITIES])

    def test_a_new_play_is_looked_for_in_the_last_two_weeks(self):
        self.many(300)
        self.sync()
        newest = START - timedelta(hours=5)
        for kind in ({"film": 900}, {"episode": (1, 1, 1)}):
            self.later(minutes=30)
            newest, before = self.now(), newest
            self.trakt.add(newest, **kind)
            out = self.hour()
            self.assertEqual((out["new"], out["gone"]), (1, 0))
            self.assertEqual(self.trakt.whole(), [])
            for call in self.trakt.windows():
                off = moment(call.query["start_at"]) - (before - timedelta(days=14))
                self.assertLess(abs(off), timedelta(minutes=1))
        self.assertEqual(len(self.rows("removed = 0")), 302, "what is older than the window is still there")

    def test_a_play_that_is_reported_late(self):
        """Ten days late is in the window; three weeks late is found by the daily count."""
        self.many(3)
        self.sync()
        self.trakt.add(START - timedelta(days=10), film=11)
        self.trakt.add(START - timedelta(days=21), film=12)
        self.hour()
        self.assertEqual(self.shown(), [1, 2, 3, 11])
        self.later(hours=24)
        self.sync()
        self.assertEqual(self.shown(), [1, 2, 3, 11, 12])

    def test_a_play_that_was_taken_back(self):
        self.many(6)
        self.sync()
        gone = [n for n, r in self.trakt.rows.items() if r["movie"]["ids"]["trakt"] == 4][0]
        row = self.trakt.take(gone, tell=False)
        self.later(hours=25)
        self.assertEqual(self.sync()["gone"], 1)
        self.assertEqual((self.shown(), self.row("removed = 1")["source_ref"]), ([1, 2, 3, 5, 6], str(gone)))
        self.trakt.rows[gone] = row
        self.later(hours=25)
        self.sync()
        self.assertEqual((self.shown(), len(self.rows())), ([1, 2, 3, 4, 5, 6], 6))

    def test_a_row_hidden_by_a_correction_stays_hidden(self):
        self.many(6)
        self.sync()
        hidden = self.row("tmdb_id = ?", film_tmdb(3))
        with self.conn:
            self.conn.execute("UPDATE watch_events SET removed = 2 WHERE id = ?", (hidden["id"],))
        for _ in range(2):
            self.later(hours=25)
            self.sync(full=True)
            self.assertEqual(self.row("id = ?", hidden["id"])["removed"], 2)
        self.trakt.take(int(hidden["source_ref"]))
        self.later(hours=25)
        self.sync(full=True)
        self.assertEqual(self.row("id = ?", hidden["id"])["removed"], 2)

    def test_a_hidden_row_does_not_make_the_count_wrong(self):
        self.many(6)
        self.sync()
        with self.conn:
            self.conn.execute("UPDATE watch_events SET removed = 2 WHERE tmdb_id = ?", (film_tmdb(3),))
        self.later(hours=25)
        self.forget_calls()
        self.sync()
        self.assertEqual((len(self.trakt.counted()), self.trakt.whole()), (1, []))

    def test_the_count_is_compared_once_a_day(self):
        self.many(6)
        self.sync()
        self.forget_calls()
        for _ in range(72):
            self.later(hours=1)
            self.sync()
        self.assertIn(len(self.trakt.counted()), (2, 3))
        self.assertEqual(self.trakt.whole(), [])

    def test_at_most_one_complete_read_a_day(self):
        """Something disappears without a word every hour."""
        self.many(100)
        self.sync()
        self.forget_calls()
        for _ in range(72):
            self.later(hours=1)
            self.trakt.take(max(self.trakt.rows), tell=False)
            self.sync()
        times = [c.at for c in self.trakt.whole() if c.query.get("page", "1") == "1"]
        self.assertIn(len(times), (2, 3))
        for one, two in zip(times, times[1:]):
            self.assertGreaterEqual(two - one, timedelta(hours=23))

    def test_a_list_that_can_not_be_read_is_not_tried_every_hour(self):
        """What the last two weeks brought is kept all the same."""
        self.many(3)
        self.sync()
        self.later(hours=25)
        self.trakt.add(self.now(), film=50)
        self.trakt.extra = 1  # it announces a play that never comes
        self.forget_calls()
        window = lambda call: "start_at" in call.query
        answer = self.trakt.answer

        def windows_are_fine(call):
            self.trakt.extra = 0 if window(call) else 1
            return answer(call)
        with patch.object(self.trakt, "answer", windows_are_fine):
            for _ in range(24):
                self.sync()
                self.later(hours=1)
        self.assertEqual(self.shown(), [1, 2, 3, 50])
        self.assertLessEqual(len([c for c in self.trakt.whole() if c.query.get("page", "1") == "1"]), 2)

    def test_a_play_that_got_another_date_is_found_within_a_month(self):
        self.many(5)
        self.sync()
        self.trakt.take(max(self.trakt.rows), tell=False)
        self.trakt.add(START - timedelta(days=400), film=1, tell=False)
        for _ in range(32):
            self.later(days=1)
            self.sync()
        self.assertEqual(len(self.rows("removed = 0 AND started_at < ?", db.iso(START - timedelta(days=300)))), 1)
        self.assertEqual(len(self.shown()), 5)

    def test_the_account_belongs_to_somebody_else(self):
        self.many(4)
        self.sync()
        self.tick(ALEX, KIM)
        for owner, other in ((KIM, ALEX), (ALEX, KIM)):
            with self.subTest(owner=owner):
                self.setting(AI_PROFILE_JELLYFIN_USER=NAMES[owner])
                self.later(hours=25)
                self.sync()
                self.assertEqual((self.count("person = ?", owner), self.count("person = ?", other)), (4, 0))
                self.sound()

    def test_a_complete_read_on_request(self):
        self.many(3)
        self.sync()
        self.trakt.take(max(self.trakt.rows), tell=False)
        self.later(hours=25)
        out = self.sync(full=True)
        self.assertEqual((out["new"], out["gone"], out["known"]), (0, 1, 2))

    # ---- lists that can't be believed
    def test_a_list_that_is_not_complete_changes_nothing(self):
        self.many(600)
        self.sync()
        self.later(hours=25)
        for n in range(5):
            self.trakt.take(max(self.trakt.rows))
        self.trakt.add(START, film=900)
        before = self.table()
        for page in (1, 2, 3):
            for bad in (*BAD_ANSWERS, (200, [])):
                if page == 1 and bad == (200, []):
                    continue
                with self.subTest(page=page, bad=str(bad)[:60]):
                    self.trakt.broken = {(HISTORY, page): bad}
                    self.assertIsNone(self.sync(full=True))
                    self.assertEqual(self.table(), before)
        self.trakt.broken = {}
        self.trakt.extra = 1  # it announces a row that never comes
        self.assertIsNone(self.sync(full=True))
        self.assertEqual(self.table(), before)
        self.trakt.extra = 0
        self.later(hours=25)
        out = self.sync(full=True)
        self.assertEqual((out["new"], out["gone"]), (1, 5))

    def test_a_failed_question_about_changes(self):
        self.many(3)
        self.sync()
        self.trakt.add(START, film=9)
        before = self.table()
        for bad in BAD_ANSWERS:
            with self.subTest(str(bad)[:60]):
                self.later(hours=1)
                self.trakt.broken = {ACTIVITIES: bad, HISTORY: bad}
                self.sync()
                self.assertEqual(self.table(), before)
        self.trakt.broken = {}
        self.hour()
        self.assertEqual(self.shown(), [1, 2, 3, 9])

    def test_an_empty_or_short_list_counts_after_a_day(self):
        for left in (0, 4):
            with self.subTest(left):
                self.trakt.rows.clear()
                self.clear()
                self.many(10)
                self.sync()
                for number in sorted(self.trakt.rows)[left:]:
                    self.trakt.take(number)
                self.later(hours=25)
                self.sync(full=True)
                self.assertEqual(len(self.shown()), 10, "one look proves nothing")
                self.later(hours=1)
                self.sync(full=True)
                self.assertEqual(len(self.shown()), 10, "the second look came too early")
                self.later(hours=25)
                self.sync(full=True)
                self.assertEqual(self.shown(), list(range(1, left + 1)))

    def switched(self):
        """Ten plays, copied for Alex first and then for Kim."""
        self.many(10)
        self.sync()
        self.tick(ALEX, KIM)
        self.setting(AI_PROFILE_JELLYFIN_USER=NAMES[KIM])
        self.later(hours=2)

    def both(self):
        return self.count("person = ?", ALEX), self.count("person = ?", KIM)

    def test_an_empty_list_at_the_change_of_the_account(self):
        self.switched()
        rows, self.trakt.rows = self.trakt.rows, {}
        self.sync()
        self.assertEqual(self.both(), (10, 0))
        self.trakt.rows = rows
        self.later(hours=25)
        self.sync()
        self.assertEqual(self.both(), (0, 10))

    def test_back_to_the_first_account_with_one_failure(self):
        self.switched()
        self.sync()
        self.setting(AI_PROFILE_JELLYFIN_USER=NAMES[ALEX])
        self.later(hours=2)
        answer = self.trakt.answer
        whole = lambda call: call.path == HISTORY and call.query.get("limit") != "1" and "start_at" not in call.query
        with patch.object(self.trakt, "answer", lambda call: (502, "<html>") if whole(call) else answer(call)):
            self.sync()
        self.later(hours=1)
        self.sync()
        self.assertEqual(self.both(), (10, 0))

    def test_a_copy_that_stops_half_way_does_not_say_that_nothing_changed(self):
        self.many(3)
        self.sync()
        self.later(hours=25)
        self.trakt.add(self.now(), film=50)
        answer = self.trakt.answer

        def windows_are_fine(call):
            self.trakt.extra = 0 if "start_at" in call.query else 1
            return answer(call)
        with patch.object(self.trakt, "answer", windows_are_fine), self.assertLogs("viewing_log", "INFO") as logs:
            self.assertIsNone(self.sync())
        text = " ".join(logs.output)
        self.assertIn("not finished", text)
        self.assertNotIn("nothing was changed", text)

    def test_an_empty_list_that_was_a_mistake(self):
        self.many(10)
        self.sync()
        rows, self.trakt.rows = self.trakt.rows, {}
        for _ in range(2):  # the good answer in between ends the suspicion
            self.later(hours=25)
            self.sync(full=True)
            self.trakt.rows = rows
            self.later(hours=25)
            self.sync(full=True)
            self.trakt.rows = {}
        self.later(hours=25)
        self.sync(full=True)
        self.assertEqual(len(self.shown()), 10)

    def test_a_mistake_is_forgotten_as_soon_as_the_number_is_right(self):
        """Without the button: the hourly look."""
        self.many(10)
        self.sync()
        rows = self.trakt.rows
        for _ in range(2):
            self.trakt.rows = {}
            self.later(hours=25)
            self.sync()
            self.trakt.rows = rows
            for _ in range(5):
                self.later(hours=25)
                self.sync()
        self.assertEqual(len(self.shown()), 10)
        self.assertNotIn("doubt", db.get_state(self.conn, viewing_log.TRAKT_KEY))

    def test_more_than_half_counts_at_once(self):
        self.many(10)
        self.sync()
        for number in sorted(self.trakt.rows)[6:]:
            self.trakt.take(number)
        self.later(hours=25)
        self.assertEqual(self.sync(full=True)["gone"], 4)

    # ---- the end of the process
    def test_killed_between_two_pages(self):
        self.many(600)
        self.trakt.broken = {(HISTORY, 2): Killed()}
        with self.assertRaises(Killed):
            viewing_log.sync_trakt(self.conn)
        self.conn.close()
        self.conn = self.open()
        self.assertEqual(self.table(), [])
        self.restart()
        self.trakt.broken = {}
        self.later(hours=25)
        self.sync()
        self.assertEqual(len(self.shown()), 600)

    def test_killed_after_a_new_play_was_announced(self):
        """The note about changes must not be kept without the rows."""
        self.many(3)
        self.sync()
        self.trakt.add(START, film=9)
        self.later(hours=1)
        self.trakt.broken = {(HISTORY, 1): Killed()}
        with self.assertRaises(Killed):
            viewing_log.sync_trakt(self.conn)
        self.conn.close()
        self.conn = self.open()
        self.restart()
        self.trakt.broken = {}
        self.hour()
        self.assertEqual(self.shown(), [1, 2, 3, 9])

    def test_a_database_that_refuses_a_row(self):
        self.many(300)
        middle = sorted(self.trakt.rows)[150]
        with self.disk_trouble("INSERT", f"NEW.source_ref = '{middle}'"):
            self.attempt(viewing_log.sync_trakt, self.conn)
        self.assertEqual(self.rows("removed <> 0"), [])
        self.later(hours=25)
        self.sync()
        self.assertEqual(self.shown(), list(range(1, 301)))

    def test_a_play_that_arrives_while_the_pages_are_read(self):
        """It pushes the last row of page 1 to page 2, where it comes a second time."""
        self.many(400)

        def meanwhile(path, query):
            if path == HISTORY and query.get("limit") != "1" and 900 not in {
                    r["movie"]["ids"]["trakt"] for r in self.trakt.rows.values()}:
                self.trakt.add(START, film=900)

        self.trakt.after = meanwhile
        self.sync()
        self.trakt.after = None
        for _ in range(26):
            self.hour()
        self.assertEqual(self.shown(), [*range(1, 401), 900])
        self.assertEqual(len(self.rows()), 401)

    # ---- whose it is
    def test_only_for_a_person_with_a_tick(self):
        self.many(3)
        for ticked, owner in ((KIM, NAMES[ALEX]), ("", NAMES[ALEX]), (ALEX, ""), (ALEX, "Nobody Known"),
                              (ALEX, NAMES[KIM])):
            with self.subTest(ticked=ticked[:2], owner=owner):
                self.setting(HISTORY_USERS=ticked, AI_PROFILE_JELLYFIN_USER=owner)
                people.reset_state()
                for full in (False, True):
                    self.attempt(viewing_log.sync_trakt, self.conn, full=full)
                self.attempt(viewing_log.upkeep, self.conn)
                self.assertEqual((self.trakt.calls, self.table()), ([], []))

    def test_jellyfin_can_not_say_who_it_is(self):
        self.many(3)
        self.jellyfin.broken = {USERS: DOWN}
        self.attempt(viewing_log.sync_trakt, self.conn)
        self.assertEqual((self.trakt.calls, self.table()), ([], []))

    def test_without_a_sign_in_nothing_is_asked(self):
        self.many(3)
        with self.conn:
            self.conn.execute("DELETE FROM trakt_tokens")
        self.assertIsNone(self.sync())
        self.assertEqual((self.trakt.calls, self.table()), ([], []))

    def test_the_general_dry_run_does_not_stop_it(self):
        self.many(3)
        self.setting(DRY_RUN="true")
        with patch.object(ma, "DRY_RUN", True):
            self.assertEqual(self.sync()["new"], 3)
        self.assertEqual(self.shown(), [1, 2, 3])


# ==================================================================== imports
class LogImportTests(LogCase):
    def test_live(self):
        film, episode = self.jellyfin.film(1), self.jellyfin.episode(1, 2, 3)
        a = self.jellyfin.logged(ALEX, film, self.at("10:00"), self.at("11:30"))
        b = self.jellyfin.logged(ALEX, episode, self.at("12:00"), self.at("12:40"))
        c = self.jellyfin.logged(ALEX, film, self.at("16:00"))
        self.from_log()
        self.settle()
        got = [(r["person"], r["source"], r["source_ref"], r["media_type"], r["tmdb_id"], r["season"], r["episode"],
                r["item_id"], r["series_item_id"], r["started_at"], r["ended_at"], r["time_quality"], r["minutes"])
               for r in self.rows()]
        self.assertEqual(got, [
            (ALEX, "jellyfin_log", str(a), "movie", film_tmdb(1), None, None, film, None, db.iso(self.at("10:00")),
             db.iso(self.at("11:30")), "exact", 90),
            (ALEX, "jellyfin_log", str(b), "episode", show_tmdb(1), 2, 3, episode, show_id(1),
             db.iso(self.at("12:00")), db.iso(self.at("12:40")), "exact", 40),
            (ALEX, "jellyfin_log", str(c), "movie", film_tmdb(1), None, None, film, None, db.iso(self.at("16:00")),
             None, "exact", None)])
        self.assertEqual(self.plays("opened"), [1, 1, None])

    def test_from_a_file(self):
        self.jellyfin.logged(ALEX, self.jellyfin.film(1, runtime=60), self.at("10:00"), self.at("13:00"))
        self.from_log(lines=[json.dumps(e) + "\n" for e in reversed(self.jellyfin.log)] + ["\n"])
        self.assertEqual(self.jellyfin.asked(LOG), [])
        self.assertMinutes(self.row()["minutes"], 60)

    def test_only_the_person_that_was_asked_for(self):
        self.tick(ALEX, KIM)
        self.jellyfin.logged(ALEX, self.jellyfin.film(1), self.at("10:00"), self.at("11:00"))
        self.jellyfin.logged(KIM, film_id(1), self.at("10:30"), self.at("12:00"))
        self.jellyfin.logged(SAM, film_id(1), self.at("10:40"), self.at("12:10"))
        for lines in (None, [json.dumps(e) for e in self.jellyfin.log]):
            with self.subTest(live=lines is None):
                self.clear()
                self.from_log(lines=lines)
                self.assertEqual((self.row()["person"], self.row()["ended_at"]), (ALEX, db.iso(self.at("11:00"))))
                self.from_log(dashed(KIM), lines=lines)
                self.assertMinutes(self.row("person = ?", KIM)["minutes"], 90)

    def test_a_person_without_a_tick_is_not_stored(self):
        self.jellyfin.logged(KIM, self.jellyfin.film(1), self.at("10:00"), self.at("11:00"))
        for lines in (None, [json.dumps(e) for e in self.jellyfin.log]):
            self.attempt(viewing_log.import_jellyfin_log, self.conn, KIM, lines=lines)
            self.attempt(viewing_log.import_jellyfin_log, self.conn, ALEX, lines=lines)
            self.assertEqual(self.table(), [])

    def test_many_pages(self):
        for n in range(700):
            at = START - timedelta(hours=3 * n + 3)
            self.jellyfin.logged(ALEX, self.jellyfin.film(n), at, at + timedelta(hours=2))
        moved = []

        def meanwhile(path, query):  # a new line pushes everything one place down
            if path == LOG and not moved:
                moved.append(self.jellyfin.entry("SessionStarted", ALEX, None, START))
                self.jellyfin.logged(ALEX, film_id(0), START - timedelta(minutes=30))

        self.jellyfin.after = meanwhile
        self.from_log()
        self.assertEqual(len(self.rows("ended_at IS NOT NULL")), 700)
        self.assertGreaterEqual(len(self.jellyfin.asked(LOG)), 3)
        self.assertEqual({c.query.get("limit") for c in self.jellyfin.asked(LOG)}, {"500"})

    def test_a_failed_page_changes_nothing(self):
        for n in range(400):
            at = START - timedelta(hours=3 * n + 3)
            self.jellyfin.logged(ALEX, self.jellyfin.film(n), at, at + timedelta(hours=2))
        for bad in (*BAD_ANSWERS, Killed()):
            with self.subTest(str(bad)[:60]):
                self.jellyfin.broken = {LOG: lambda query, bad=bad: bad if int(query.get("startindex", 0)) else None}
                with contextlib.suppress(Killed):
                    self.attempt(self.from_log)
                self.assertEqual(self.table(), [])
        self.jellyfin.broken = {}
        self.from_log()
        self.assertEqual(len(self.rows()), 400)

    def test_a_deleted_film_keeps_the_logged_name(self):
        self.jellyfin.logged(ALEX, film_id(7), self.at("10:00"), self.at("11:00"), name="Marble Orchard")
        self.from_log()
        self.assertIsNone(self.row()["tmdb_id"])
        self.assertIn("Marble Orchard", self.row()["title"])

    def test_a_trailer_is_no_film(self):
        self.jellyfin.logged(ALEX, self.jellyfin.film(1, Type="Trailer"), self.at("10:00"), self.at("10:02"))
        self.from_log()
        self.assertEqual(self.rows("media_type IS NOT NULL"), [])


class StatImportTests(LogCase):
    def test_the_time_is_the_end(self):
        self.from_stat(self.stat(1, self.at("12:00"), 5400, film=1), "",
                       self.stat(2, self.at("13:00"), 1500, episode=(1, 2, 3)))
        got = [(r["person"], r["source"], r["source_ref"], r["media_type"], r["season"], r["episode"], r["item_id"],
                r["series_item_id"], r["started_at"], r["ended_at"], r["time_quality"], r["minutes"], r["title"],
                r["app"], r["device"]) for r in self.rows()]
        self.assertEqual(got, [
            (ALEX, "jellystat", "stat-1", "movie", None, None, film_id(1), None, db.iso(self.at("10:30")),
             db.iso(self.at("12:00")), "exact", 90, film_title(1), "Example Player", "Living Room"),
            (ALEX, "jellystat", "stat-2", "episode", 2, 3, episode_id(1, 2, 3), show_id(1), db.iso(self.at("12:35")),
             db.iso(self.at("13:00")), "exact", 25, show_title(1), "Example Player", "Living Room")])
        self.assertEqual((self.rows()[0]["year"], self.rows()[1]["episode_title"]), (2020, episode_title(2, 3)))

    def test_only_the_person_that_was_asked_for(self):
        self.from_stat(self.stat(1, self.at("12:00"), 600, film=1, user=KIM),
                       self.stat(2, self.at("12:00"), 600, film=1, user=dashed(ALEX)))
        self.assertEqual((self.row()["person"], self.row()["source_ref"]), (ALEX, "stat-2"))

    def test_a_person_without_a_tick_is_not_stored(self):
        line = self.stat(1, self.at("12:00"), 600, film=1, user=KIM)
        self.attempt(viewing_log.import_jellystat, self.conn, KIM, [line])
        self.assertEqual(self.table(), [])

    def test_a_crash_in_the_middle(self):
        lines = [self.stat(n, self.at("12:00") - timedelta(hours=5 * n), 600, film=n) for n in range(1, 41)]
        with self.disk_trouble("INSERT", "NEW.source_ref = 'stat-20'"):
            self.attempt(viewing_log.import_jellystat, self.conn, ALEX, lines)
        self.from_stat(*lines)
        self.assertEqual(sorted(r["source_ref"] for r in self.rows()), sorted(f"stat-{n}" for n in range(1, 41)))


class CorrectionTests(LogCase):
    def setUp(self):
        super().setUp()
        self.trakt.add(self.at("16:08"), film=1)
        self.trakt.add(self.at("16:08", day=4), film=1)
        self.trakt.add(self.at("16:08"), film=2)
        self.trakt.add(self.at("16:20"), episode=(1, 1, 1))
        self.sync()
        self.entry = {"wrong": self.wrong("2031-03-05T16:08", film=1), "plays": [
            {"started_at": "2031-01-10T20:00:00+00:00", "minutes": 105}, {"day": "2030-12-01", "minutes": None}]}

    def test_the_wrong_row_goes_and_the_plays_come(self):
        self.correct(self.entry)
        self.merge()
        self.assertEqual((self.row("removed = 2")["tmdb_id"], self.row("removed = 2")["started_at"]),
                         (film_tmdb(1), db.iso(self.at("16:08"))))
        self.assertEqual([(source, at[:10], minutes) for source, at, minutes in
                          self.plays("source, played_at, minutes", "tmdb_id = ?", film_tmdb(1))],
                         [("correction", "2030-12-01", None), ("correction", "2031-01-10", 105),
                          ("trakt", "2031-03-04", None)])
        self.assertEqual([r["time_quality"] for r in self.rows("source = 'correction'")][0], "day")
        self.assertEqual({(r["person"], r["media_type"]) for r in self.rows("source = 'correction'")},
                         {(ALEX, "movie")})
        self.assertEqual(self.plays("opened", "source = 'correction'"), [1, 1])

    def test_two_real_plays_close_together(self):
        """Somebody wrote both down, so both count; one real play under two wrong marks is one."""
        for days, want in ((("2031-01-01", "2031-01-02"), 2), (("2031-01-01", "2031-01-01"), 2)):
            with self.subTest(days):
                self.correct({**self.entry, "plays": [{"day": day, "minutes": 100} for day in days]})
                self.merge()
                self.assertEqual(self.count("source = 'correction'"), want)
                self.assertEqual(self.correct({**self.entry, "plays": [{"day": day, "minutes": 100} for day in days]})["new"], 0)
                with self.conn:
                    self.conn.execute("DELETE FROM watch_events WHERE source = 'correction'")
        play = {"day": "2031-01-05", "minutes": 100}
        other = {"wrong": self.wrong("2031-03-04T16:09", film=1), "plays": [{"day": "2031-01-05"}]}  # not in the table
        self.correct({**self.entry, "plays": [play]}, other)
        self.merge()
        self.assertEqual(self.plays("minutes, title IS NULL", "source = 'correction'"),
                         [(100, self.row("source = 'trakt' AND tmdb_id = ? AND removed = 2", film_tmdb(1))["title"] is None)])

    def test_two_real_plays_and_one_of_them_is_known_already(self):
        start = self.at("19:00", day=1).replace(month=1)
        for days in (("2031-01-01", "2031-01-01"), ("2031-01-01", "2031-01-02")):
            for source in ("jellystat", "jellyfin_log"):
                with self.subTest(days=days, source=source), self.conn:
                    self.conn.execute("DELETE FROM watch_events WHERE source != 'trakt'")
                self.insert(source, start, start + timedelta(minutes=100), film=1, minutes=100, runtime_min=110)
                self.correct({**self.entry, "plays": [{"day": day, "minutes": 100} for day in days]})
                self.merge()
                self.assertEqual(self.count("played_at < '2031-02'"), 2)

    def test_an_episode(self):
        self.correct({"wrong": self.wrong("2031-03-05T16:20", episode=(1, 1, 1)),
                      "plays": [{"started_at": "2031-02-01T20:00:00+00:00", "minutes": 40}]})
        self.merge()
        self.assertEqual(self.plays("source, season, episode, played_at", "media_type = 'episode'"),
                         [("correction", 1, 1, "2031-02-01T20:00:00+00:00")])

    def test_a_second_time(self):
        self.correct(self.entry)
        self.merge()
        before, view = len(self.rows()), self.view()
        self.correct(self.entry)
        self.merge()
        self.assertEqual((len(self.rows()), self.view()), (before, view))

    def test_trakt_does_not_bring_it_back(self):
        self.correct(self.entry)
        self.later(hours=25)
        self.sync(full=True)
        self.merge()
        self.assertEqual(self.count("tmdb_id = ? AND source = 'trakt'", film_tmdb(1)), 1)

    def test_a_crash_in_the_middle(self):
        """Neither half the plays nor a hidden row without its plays."""
        before = self.table()
        with self.disk_trouble("INSERT", "NEW.minutes IS NULL"):
            self.attempt(self.correct, self.entry)
        self.assertEqual(self.table(), before)
        self.correct(self.entry)
        self.assertEqual(len(self.rows("source = 'correction'")), 2)

    def test_a_file_that_is_not_there_or_not_readable(self):
        path = os.path.join(self.dir, "broken.json")
        with open(path, "w") as f:
            f.write('[{"wrong": ')
        before = self.table()
        for name in (path, os.path.join(self.dir, "nowhere.json")):
            self.attempt(viewing_log.import_corrections, self.conn, ALEX, name)
            self.assertEqual(self.table(), before)
            self.assertNotEqual(self.cli("import", "corrections", name)[0], 0)
            self.assertEqual(self.table(), before)


class AllImportsTests(LogCase):
    """Four sources that tell the same days in their own way."""

    def setUp(self):
        super().setUp()
        for n in (1, 2, 3, 6, 7, 8):
            self.jellyfin.film(n)
        self.jellyfin.episode(1, 1, 1)
        self.first = self.trakt.add(self.at("16:08", day=3), film=3)  # marked, never watched on that day
        self.baseline = dict(self.trakt.rows)

        # March 1st: film 1 from 20:00 to 22:00, in every source.
        self.trakt.add(self.at("20:00", day=1), film=1)
        self.trakt.add(self.at("22:00", day=1), film=1, action="scrobble")
        self.jellyfin.logged(ALEX, film_id(1), self.at("20:00", day=1), self.at("22:00", day=1))
        # March 2nd: film 2 elsewhere, an episode at home, a film that was deleted since.
        self.trakt.add(self.at("12:00", day=2), film=2)
        self.trakt.add(self.at("20:45", day=2), episode=(1, 1, 1), action="scrobble")
        self.jellyfin.logged(ALEX, episode_id(1, 1, 1), self.at("20:00", day=2), self.at("20:45", day=2))
        self.jellyfin.logged(ALEX, film_id(5), self.at("22:00", day=2), self.at("23:00", day=2), name=film_title(5))
        # March 4th: a marked list, film 1 among them.
        for n in (1, 6, 7, 8):
            self.trakt.add(self.at("10:00", day=4), film=n)
        self.stats = (self.stat(1, self.at("22:01", day=1), 118 * 60, film=1),
                      self.stat(2, self.at("23:00", day=2), 58 * 60, film=5),
                      self.stat(3, datetime(2031, 1, 10, 21, 45, tzinfo=timezone.utc), 105 * 60, film=3))
        self.entry = {"wrong": self.wrong("2031-03-03T16:08", film=3), "plays": [
            {"started_at": "2031-01-10T20:01:00+00:00", "minutes": 104},
            {"started_at": "2030-07-01T20:00:00+00:00", "minutes": 100}]}
        self.everything = dict(self.trakt.rows)
        self.steps = {"trakt": lambda **kw: self.sync(full=True, **kw),
                      "jellyfin_log": lambda **kw: self.from_log(**kw),
                      "jellystat": lambda **kw: self.from_stat(*self.stats, **kw),
                      "correction": lambda **kw: self.correct(self.entry, **kw)}

    WANT = [("correction", 3, "2030-07-01T20:00", "exact"), ("jellystat", 3, "2031-01-10T20:00", "exact"),
            ("jellystat", 1, "2031-03-01T20:03", "exact"), ("trakt", 2, "2031-03-02T12:00", "minute"),
            ("jellyfin_log", None, "2031-03-02T20:00", "exact"), ("jellystat", 5, "2031-03-02T22:02", "exact"),
            ("trakt", 6, "2031-03-04T10:00", "bulk"), ("trakt", 7, "2031-03-04T10:00", "bulk"),
            ("trakt", 8, "2031-03-04T10:00", "bulk")]

    def told(self):
        """Source, film (None = the episode), minute, quality. How exact a correction is, is left open."""
        out = []
        for source, kind, title, at, quality in self.plays("source, media_type, title, played_at, time_quality"):
            film = None if kind == "episode" else int(title.split()[-1])
            out.append((source, film, at[:16], "exact" if source == "correction" else quality))
        return sorted(out, key=lambda p: (p[2], p[1] or 0))

    def begin_again(self):
        """Trakt was read once, before the other films were there."""
        self.clear()
        self.trakt.rows = dict(self.baseline)
        self.sync(full=True)
        self.trakt.rows = dict(self.everything)
        self.trakt.tell("movies")
        self.later(hours=25)

    def test_every_order_gives_the_same(self):
        first = None
        for order in itertools.permutations(self.steps):
            with self.subTest(order=order):
                self.begin_again()
                for name in order:
                    self.steps[name]()
                    self.merge()
                self.settle()
                self.sound()
                self.assertEqual(self.told(), self.WANT)
                first = first or self.view()
                self.assertEqual(self.view(), first)

    def test_a_second_time_nothing_is_new(self):
        self.begin_again()
        for step in self.steps.values():
            step()
        self.settle()
        rows, view = len(self.rows()), self.view()
        for _ in range(2):
            self.later(hours=25)
            for name, step in self.steps.items():
                with self.subTest(name):
                    self.assertEqual((step() or {}).get("new", 0), 0)
                    self.settle()
                    self.assertEqual((len(self.rows()), self.view()), (rows, view))

    def test_corrections_that_came_too_early_can_be_repeated(self):
        """There was no row to hide yet; once Trakt is copied the same file does it."""
        self.trakt.rows = dict(self.everything)
        self.steps["correction"]()
        self.steps["trakt"]()
        self.steps["correction"]()
        self.merge()
        self.assertEqual(self.row("removed = 2")["source_ref"], str(self.first))
        self.assertEqual(len(self.rows("source = 'correction'")), 2)

    def test_a_dry_run_only_counts(self):
        self.begin_again()
        everything = (self.table(), self.conn.execute("SELECT * FROM app_state ORDER BY key").fetchall())
        dry = {name: step(dry=True) for name, step in self.steps.items()}
        self.assertEqual((self.table(), self.conn.execute("SELECT * FROM app_state ORDER BY key").fetchall()),
                         everything)
        self.assertEqual(dry["trakt"]["new"], len(self.everything) - 1)
        for name, step in self.steps.items():
            with self.subTest(name):
                self.assertTrue(dry[name], "a dry run tells what it would do")
                self.assertEqual(step().get("new"), dry[name].get("new"))
        self.settle()
        self.assertEqual(self.told(), self.WANT)


# ================================================================= the numbers
class IdentifyTests(LogCase):
    def nameless(self, title, item=None, kind="movie", **more):
        return self.insert("jellystat", self.now(), media_type=kind, title=title, item_id=item, **more)

    def number(self, row):
        return self.row("id = ?", row)["tmdb_id"]

    def identify(self):
        return self.closed(viewing_log.identify(self.conn))

    def test_by_the_item(self):
        film = self.nameless("x", self.jellyfin.film(1))
        item = self.jellyfin.episode(1, 1, 2)
        episode = self.nameless("y", item, "episode", series_item_id=show_id(1), season=1, episode=2)
        lost = self.nameless("z", self.jellyfin.episode(2, 1, 2), "episode", season=1, episode=2)  # no show is noted
        self.assertEqual(self.identify(), 3)
        self.assertEqual([self.number(r) for r in (film, episode, lost)], [film_tmdb(1), show_tmdb(1), show_tmdb(2)])

    def test_fifty_at_once(self):
        """The fake reports a request with more."""
        for n in range(120):
            self.nameless(film_title(n), self.jellyfin.film(n))
        self.assertEqual(self.identify(), 120)
        self.assertEqual(len(self.jellyfin.asked(ITEMS)), 3)

    def test_what_jellyfin_does_not_know_is_asked_once_a_day(self):
        row = self.nameless("Marble Orchard", film_id(1))
        self.identify()
        self.forget_calls()
        for _ in range(20):
            self.later(hours=1)
            self.assertEqual(self.identify(), 0)
        self.assertEqual(self.calls(), [])
        self.jellyfin.film(1)
        self.later(hours=5)
        self.assertEqual(self.identify(), 1)
        self.assertEqual(self.number(row), film_tmdb(1))

    def test_a_failed_read_does_not_use_up_the_day(self):
        row = self.nameless("x", self.jellyfin.film(1))
        for bad in BAD_ANSWERS:
            with self.subTest(str(bad)[:60]):
                self.jellyfin.broken = {ITEMS: bad}
                self.attempt(viewing_log.identify, self.conn)
                self.assertIsNone(self.number(row))
        self.jellyfin.broken = {}
        self.later(hours=1)
        self.identify()
        self.assertEqual(self.number(row), film_tmdb(1))

    def test_by_the_name(self):
        same = "Marble Orchard"
        for name, known_year, year, found in ((same, 2020, 2020, True), (same.upper(), 2020, 2020, True),
                                              (same, 2020, 2021, False), (same, None, 2021, True),
                                              (same, 2020, None, True), (same + "s", 2020, 2020, False),
                                              ("Marble", 2020, 2020, False)):
            with self.subTest(name=name, known_year=known_year, year=year):
                self.clear()
                self.insert("trakt", START, film=1, title="Marble Orchard", year=known_year)
                row = self.nameless(name, year=year)
                self.identify()
                self.assertEqual(self.number(row), film_tmdb(1) if found else None)

    def test_a_name_with_two_numbers_is_left_alone(self):
        for n in (1, 2):
            self.insert("trakt", START, film=n, title="Marble Orchard")
        row = self.nameless("Marble Orchard")
        self.identify()
        self.assertIsNone(self.number(row))

    def test_a_general_episode_name_says_nothing(self):
        for name, found in (("Episode 1", False), ("Chapter 3", False), ("The Long Way Home", True)):
            with self.subTest(name):
                self.clear()
                self.insert("trakt", START, episode=(1, 2, 1), episode_title=name)
                row = self.nameless(f"{show_title(1)} - {name}", kind=None)
                self.identify()
                self.assertEqual((self.row("id = ?", row)["season"] == 2, self.number(row) is not None), (found, found))

    def test_a_film_is_not_a_show(self):
        self.insert("trakt", START, film=1, title="Marble Orchard")
        self.insert("trakt", START, episode=(1, 1, 1), title="Marble Orchard")
        film = self.nameless("Marble Orchard")
        episode = self.nameless("Marble Orchard", kind="episode", season=3, episode=4)
        self.identify()
        self.assertEqual((self.number(film), self.number(episode)), (film_tmdb(1), show_tmdb(1)))
        self.assertEqual((self.row("id = ?", episode)["season"], self.row("id = ?", episode)["episode"]), (3, 4))

    def test_nothing_to_do_asks_nobody(self):
        self.insert("trakt", START, film=1)
        self.assertEqual((self.identify(), self.calls()), (0, []))


# ============================================================ from end to end
class ChainTests(LogCase):
    """A film watched in Jellyfin with Trakt connected. One play, not three."""

    def film_night(self):
        """18:00 to 20:35: 120 minutes and two pauses. Trakt hears of the start and of the end."""
        play = self.begin(self.jellyfin.film(1))
        self.trakt.add(self.now(), film=1, action="watch")
        self.passes(45)
        play.pause()
        self.passes(30)
        play.resume()
        self.passes(60)
        play.pause()
        self.passes(5)
        play.resume()
        self.passes(15)
        self.trakt.add(self.now(), film=1, action="scrobble")
        self.end(play)

    def one_play(self):
        self.sound()
        self.assertEqual(self.plays("source, tmdb_id, played_at, opened, finished"),
                         [("jellyfin", film_tmdb(1), db.iso(START), 1, 1)])
        self.assertMinutes(self.plays("minutes")[0], 120)

    def test_the_whole_way(self):
        self.film_night()
        self.assertEqual(self.upkeep() or "ok", "ok")
        self.assertEqual([r["source"] for r in self.rows()].count("trakt"), 2, "every source keeps its rows")
        self.one_play()
        for _ in range(30):
            self.later(hours=1)
            self.upkeep()
        self.one_play()
        self.assertEqual(len(self.rows()), 3)

    def test_trakt_is_read_while_it_plays(self):
        play = self.begin(self.jellyfin.film(1))
        self.trakt.add(self.now(), film=1)
        self.passes(30)
        self.upkeep()
        self.assertEqual(self.plays("source"), ["jellyfin"])
        self.passes(90)
        self.end(play)
        self.one_play()

    def test_the_end_of_a_play_merges(self):
        """The rows of Trakt were there first; nobody has to wait for the next hour."""
        self.sync()
        play = self.begin(self.jellyfin.film(1))
        self.insert("trakt", self.now(), film=1)
        self.insert("trakt", None, self.now() + timedelta(minutes=120), film=1)
        self.passes(120)
        self.end(play)
        self.one_play()

    def test_with_the_old_sources_on_top(self):
        self.film_night()
        self.jellyfin.logged(ALEX, film_id(1), START, self.at("20:35"))
        self.assertEqual(self.cli("import", "jellyfin-log", ALEX)[0], 0)
        self.assertEqual(self.cli("import", "jellystat", ALEX, "-",
                                  stdin=self.stat(1, self.at("20:35"), 7200, film=1) + "\n")[0], 0)
        self.assertEqual(self.cli("import", "trakt")[0], 0)
        self.assertEqual(len(self.rows()), 5)
        self.one_play()

    def test_the_step_of_housekeeping(self):
        self.film_night()
        steps = [s for s in housekeeping.STEPS if s[0] == "viewing"]
        self.assertEqual(housekeeping.run(self.conn, steps), {"viewing": "ok"})
        self.one_play()

    def test_nobody_is_recorded(self):
        self.tick()
        self.trakt.add(START, film=1)
        self.assertEqual(self.upkeep(), "not due")
        self.assertEqual((self.calls(), self.table()), ([], []))

    def test_trakt_is_down_and_the_rest_goes_on(self):
        self.film_night()
        self.trakt.broken = {ACTIVITIES: DOWN, HISTORY: DOWN}
        self.attempt(self.upkeep)
        self.one_play()
        self.trakt.broken = {}
        self.later(hours=1)
        self.upkeep()
        self.one_play()
        self.assertEqual(len(self.rows()), 3)


# ================================================================= the command
class CommandTests(LogCase):
    def setUp(self):
        super().setUp()
        self.trakt.add(self.at("10:00"), film=1)
        self.trakt.add(self.at("12:00"), film=1, action="scrobble")
        self.jellyfin.logged(ALEX, self.jellyfin.film(1), self.at("10:00"), self.at("12:00"))
        self.stats = self.stat(1, self.at("12:00"), 7000, film=1) + "\n"
        self.file = self.corrections({"wrong": self.wrong("2031-03-05T10:00", film=1), "plays": [
            {"started_at": "2031-01-10T20:00:00+00:00", "minutes": 105}]})
        self.commands = (("trakt", ("import", "trakt"), ""), ("jellyfin_log", ("import", "jellyfin-log", ALEX), ""),
                         ("jellystat", ("import", "jellystat", ALEX, "-"), self.stats),
                         ("correction", ("import", "corrections", self.file), ""))

    def test_a_name_instead_of_an_id(self):
        self.tick("Alex Example")
        self.assertIn("HISTORY_USERS holds no ID", self.cli("status")[1])

    def jobs(self):
        return [(job.replace("-", "_"), ok, dry, bool(end)) for job, ok, dry, end in
                self.conn.execute("SELECT job, ok, dry_run, finished_at FROM job_runs ORDER BY id")]

    def test_each_import_leaves_a_record(self):
        for name, args, stdin in self.commands:
            code, out = self.cli(*args, stdin=stdin)
            self.assertEqual(code, 0, out)
            self.assertRegex(out, r"\d")
        self.assertEqual({r["source"] for r in self.rows()}, {name for name, *_ in self.commands})
        names = [job for job, *_ in self.jobs()]
        self.assertEqual(names[:3], ["import_trakt", "import_jellyfin_log", "import_jellystat"])
        self.assertIn(names[3], ("import_correction", "import_corrections"))
        self.assertEqual([job[1:] for job in self.jobs()], [(1, 0, True)] * 4)
        self.assertEqual(self.plays("source"), ["correction", "jellystat"], "merged without a word")

    def test_the_log_on_stdin(self):
        lines = "\n".join(json.dumps(e) for e in self.jellyfin.log)
        self.assertEqual(self.cli("import", "jellyfin-log", ALEX, "-", stdin=lines)[0], 0)
        self.assertEqual((len(self.rows()), self.jellyfin.asked(LOG)), (1, []))

    def test_dry_runs(self):
        for name, args, stdin in self.commands:
            with self.subTest(name):
                code, out = self.cli(*args, "--dry-run", stdin=stdin)
                self.assertEqual(code, 0, out)
                self.assertRegex(out, r"\d")
                self.assertEqual(self.table(), [])
        self.assertEqual({dry for _, _, dry, _ in self.jobs()} - {1}, set(), "a dry run is noted as one")

    def test_a_failed_import_says_so(self):
        self.trakt.broken = {ACTIVITIES: DOWN, HISTORY: DOWN}
        self.jellyfin.broken = {LOG: DOWN}
        for name, args, stdin in self.commands[:2]:
            with self.subTest(name):
                self.assertNotEqual(self.cli(*args)[0], 0)
                self.assertEqual(self.table(), [])
        self.assertEqual([ok for _, ok, _, _ in self.jobs()], [0, 0])

    def test_what_is_stored_is_never_called_nothing(self):
        """Only the sorting afterwards fails."""
        for what in ("identify", "merge"):
            with self.subTest(what):
                self.clear()
                broken = patch.object(viewing_log, what, side_effect=sqlite3.OperationalError("database is locked"))
                name, args, stdin = self.commands[1 if what == "identify" else 2]
                keep = viewing_log.merge
                with broken as fake:
                    if what == "merge":  # the import sorts in what it brought; the one after that fails
                        fake.side_effect = [keep(self.conn), sqlite3.OperationalError("database is locked")]
                    code, out = self.cli(*args, stdin=stdin)
                self.assertEqual((code, len(self.rows()), [job[1] for job in self.jobs()]), (0, 1, [1]), out)

    def test_nobody_is_imported_without_a_tick(self):
        self.tick(KIM)
        for name, args, stdin in self.commands[:3]:
            with self.subTest(name):
                self.cli(*args, stdin=stdin)
                self.assertEqual(self.table(), [])

    def test_status_and_merge(self):
        for source in ("trakt", "jellystat"):
            self.insert(source, self.at("10:00"), film=1)
        self.assertEqual(self.cli("merge")[0], 0)
        self.assertEqual(self.count(), 1)
        code, out = self.cli("status")
        self.assertEqual(code, 0)
        for word in ("trakt", "jellystat", "2031-03"):
            self.assertIn(word, out)
        self.assertEqual(self.calls(), [])

    def test_erase_wants_the_id_typed(self):
        self.insert("trakt", self.at("10:00"), film=1)
        self.insert("trakt", self.at("10:00"), film=1, person=KIM)
        for typed in ("", "yes\n", f"{KIM}\n"):
            self.cli("erase", "--person", ALEX, stdin=typed)
            self.assertEqual(len(self.rows()), 2, f"typed: {typed!r}")
        self.assertEqual(self.cli("erase", "--person", dashed(ALEX), stdin=f"{dashed(ALEX)}\n")[0], 0)
        self.assertEqual([r["person"] for r in self.rows()], [KIM])

    def test_nonsense(self):
        for args in (("nonsense",), ("import",), ("import", "nonsense"), ("import", "jellystat"), ("erase",)):
            with self.subTest(args):
                self.assertNotEqual(self.cli(*args)[0], 0)
        self.assertEqual((self.table(), self.calls()), ([], []))


# ================================================================== the page
class SummaryTests(LogCase):
    def test_an_empty_log(self):
        out = viewing_log.summary(self.conn)
        self.assertEqual((out["playing_now"], out["people"]), (0, {}))

    def test_what_the_page_shows(self):
        self.tick(ALEX, KIM)
        self.trakt.add(self.at("10:00", day=1), film=1)
        for n in (2, 3, 4):
            self.trakt.add(self.at("10:00", day=2), film=n)
        self.upkeep()
        self.begin(self.jellyfin.film(9), user=KIM)
        self.end(self.begin(self.jellyfin.film(8), user=KIM, device="Bedroom"))
        self.forget_calls()
        out = viewing_log.summary(self.conn)
        self.assertEqual(self.calls(), [], "it only reads our own database")
        self.assertEqual(out["playing_now"], 1)
        self.assertEqual(set(out["people"]), {ALEX, KIM})
        self.assertEqual((out["people"][KIM]["plays"], out["people"][KIM]["last_play"]), (2, db.iso(START)))
        trakt = out["trakt"]
        self.assertLessEqual({"person", "plays", "bulk", "from", "to", "read_at"}, set(trakt))
        self.assertEqual((trakt["person"], trakt["bulk"], trakt["read_at"]), (ALEX, 3, db.iso(START)))
        self.assertEqual(trakt["from"][:10], "2031-03-01")
        json.dumps(out)


# ===================================================================== privacy
class PrivacyTests(LogCase):
    TITLES = ("Quartz Lantern", "Velvet Harbour", "Copper Kite", "Marble Orchard")
    PEOPLE = tuple(NAMES.values())
    IDS = tuple(text for user in NAMES for text in (user, dashed(user), dashed(user).lower())) + (
        film_id(1), film_id(2), film_id(3), show_id(1), episode_id(1, 1, 1), str(film_tmdb(1)), str(film_tmdb(2)),
        str(film_tmdb(3)), str(show_tmdb(1)))

    def clean(self, printed=(), words=(*TITLES, *PEOPLE, *IDS)):
        """Nothing private in the log, in job_runs, in an alert or in what a command printed."""
        jobs = [str(row) for row in self.conn.execute("SELECT * FROM job_runs")]
        for where, texts in (("log", self.lines(logging.INFO)), ("job_runs", jobs),
                             ("alert", [f"{s}\n{m}" for s, m in self.sent])):
            for text in texts:
                for word in words:
                    self.assertNotIn(word, text, f"in: {where}")
        for text in printed:
            for word in self.TITLES:
                self.assertNotIn(word, text, "a command printed it")

    def everything(self):
        """All that happens in a day, and every command."""
        play = self.begin(self.jellyfin.film(1))
        self.begin(self.jellyfin.episode(1, 1, 1), device="Bedroom")
        self.passes(30)
        self.end(play)
        self.trakt.add(START, film=1)
        for n in (2, 3, 4):
            self.trakt.add(self.at("10:00"), film=n)
        self.attempt(self.upkeep)
        self.jellyfin.logged(ALEX, film_id(1), START, self.at("18:30"))
        self.jellyfin.logged(ALEX, film_id(2), self.at("10:00"), self.at("11:00"), name="Marble Orchard")
        path = self.corrections({"wrong": self.wrong("2031-03-05T10:00", film=3), "plays": [
            {"started_at": "2031-01-10T20:00:00+00:00", "minutes": 105}]})
        printed = []
        for dry in (("--dry-run",), ()):
            for args, stdin in ((("trakt",), ""), (("jellyfin-log", ALEX), ""),
                                (("jellystat", ALEX, "-"), self.stat(1, self.at("18:31"), 1800, film=1)),
                                (("corrections", path), "")):
                printed.append(self.cli("import", *args, *dry, stdin=stdin)[1])
        printed += [self.cli("merge")[1], self.cli("status")[1]]
        self.later(hours=25)
        self.attempt(self.upkeep)
        return printed

    def test_nothing_private_is_told(self):
        printed = self.everything()
        self.assertGreater(len(self.rows()), 5)
        self.clean(printed)

    def test_nothing_private_is_told_when_things_fail(self):
        """Titles and people. The number of an item can be in the address that media_automation
        logs as an error for every service, so items are not looked for here."""
        words = (*self.TITLES, *self.PEOPLE, *(i for user in NAMES for i in (user, dashed(user), dashed(user).lower())))
        for path in (ITEMS, USERS, LOG, HISTORY, ACTIVITIES, SESSIONS):
            for bad in ((500, {}), (404, None), DOWN, (200, {"error": "x"})):
                with self.subTest(path=path, bad=str(bad)[:40]):
                    self.clear()
                    self.logs.clear()
                    self.jellyfin.playing.clear()
                    self.jellyfin.log.clear()
                    self.trakt.rows.clear()
                    self.jellyfin.broken = self.trakt.broken = {path: bad}
                    self.clean(self.everything(), words)


# ==================================================================== the loop
class LoopTests(LoopCase):
    def test_it_is_the_first_step(self):
        """The season check behind it can wait for two minutes."""
        done = []
        self.event(lambda event, seconds: event.set())
        scheduler._playback_state["generation"] = 5
        with patch.object(viewing_log, "record",
                          lambda conn, session=None: done.append(("log", session is not None))), \
                patch.object(ma, "check_active_playback", lambda *a, **kw: done.append(("playback", True))):
            scheduler.playback_check_loop(5)
        self.assertEqual(done[:2], [("log", True), ("playback", True)])


if __name__ == "__main__":
    unittest.main()
