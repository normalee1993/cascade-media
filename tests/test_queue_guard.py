"""Tests for the queue guard of v1.17.0: a release that was imported before leaves the
queue, a download that Radarr or Sonarr refused leaves it after an hour, and
everything else stays.

Behind requests stand a small Radarr and a small Sonarr with a memory. They are as
strict as the real ones where that matters: one queue record per episode, one DELETE
takes the whole download, writes a blocklist entry and starts a new search unless
told not to, the history filters by number and answers with names, and the two events
of an upgrade carry the same second in no reliable order. A request the hand-off file
does not name raises, and is reported again at the end of the test.

The tests look at what is left afterwards: the queue, the blocklist, the table and the
alerts. The clock stands still until a test moves it.
"""

import contextlib
import importlib
import importlib.util
import io
import itertools
import json
import logging
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import alerts
import db
import favorites
import housekeeping
import keep
import media_automation as ma
import queue_guard
import season_starts
from tests import test_season_fixes as fixes
from tests.test_season_fixes import BAD_ANSWERS, copy
from tests.test_service_helpers import BASE, Answer, Call
from tests.test_trakt_client import Clock
from tests.webui_fixtures import container

APPS = ("radarr", "sonarr")
START = datetime(2027, 3, 3, 12, 0, tzinfo=timezone.utc)
STAMP = "%Y-%m-%dT%H:%M:%SZ"
A = "Example.Film.2027.2160p.UHD.BluRay.REMUX-GRPA"
B = "Example.Film.2027.2160p.WEB-DL.DV.HDR-GRPB"
C = "Example.Film.2027.1080p.WEB-DL-GRPC"
ENDINGS = ("-Obfuscated", "-AsRequested", "-xpost", "-postbot", "-Scrambled", "-BUYMORE", "-NZBGeek", "-4P",
           "-WhiteRev")
WHERE = {"radarr": "movie file(s)", "sonarr": "episode file(s)"}
SUMMARY = {"title": "One or more movies expected in this release were not imported or missing from the release",
           "messages": []}


def refusals(app):
    """The four texts of "no better", the way the app writes them."""
    first = {"radarr": "movie file", "sonarr": "episode file(s)"}[app]
    return (f"Not an upgrade for existing {first}. Existing quality: Remux-2160p. New Quality WEBDL-2160p.",
            f"Not a quality revision upgrade for existing {WHERE[app]}. Existing quality: v2. New Quality v1.",
            f"Not a Custom Format upgrade for existing {WHERE[app]}. New: [HDR] (100) do not improve on Existing: (300)",
            f"Not a Custom Format upgrade for existing {WHERE[app]}. AfterRename: [] (0) do not improve on [DV] (300)")


LEAVE_ALONE = (
    "Unable to parse download, automatic import is not possible.",
    "Not enough free space",
    "File is still being unpacked",
    "Locked file, try again later",
    "Movie title mismatch, automatic import is not possible. Manual Import required.",
    "Series title mismatch, automatic import is not possible. Manual Import required.",
    "Found matching movie via grab history, but release was matched to movie by ID. Automatic import is not possible.",
    "Found matching series via grab history, but release was matched to series by ID. Automatic import is not possible.",
    "No files found are eligible for import in /data/usenet/complete/example",
    "Unable to determine if file is a sample",
    "Caution: Found executable file with extension: '.exe'",
    "Episode S01E02 was not found in the grabbed release: Example.Show.S01E01",
    "Download wasn't grabbed by Radarr and not in a category, Skipping.",
    "[/downloads/example] is not a valid local path. You may need a Remote Path Mapping.",
    "A text of a later version that nobody knows yet",
)


class Killed(BaseException):
    """The process ends here: no handler in the code may see it."""


class Strange(Exception):
    """A request that is not in the hand-off file."""


# ============================================================ the services
class Arr:
    """Radarr or Sonarr. A "thing" is what has a file: a film, or one episode."""

    EVENTS = {
        "radarr": {1: "grabbed", 3: "downloadFolderImported", 4: "downloadFailed", 6: "movieFileDeleted",
                   7: "movieFolderImported", 8: "movieFileRenamed", 9: "downloadIgnored"},
        "sonarr": {1: "grabbed", 2: "seriesFolderImported", 3: "downloadFolderImported", 4: "downloadFailed",
                   5: "episodeFileDeleted", 6: "episodeFileRenamed", 7: "downloadIgnored"}}

    def __init__(self, app, clock):
        self.app, self.clock, self.film = app, clock, app == "radarr"
        self.shows, self.things = {}, {}
        self.history, self.queue, self.blocklist = [], [], []
        self.removed = []        # downloadId of every download a DELETE really took away
        self.searches = 0        # new searches that a DELETE set off
        self.imported = []       # downloadId of every finished import
        self._id, self._turn = 1000, 0

    def new_id(self):
        self._id += 1
        return self._id

    def now(self):
        return self.clock.now(timezone.utc).strftime(STAMP)

    # ---- set up
    def add(self, number, episodes=1, title=None):
        """A film, or a show with one season. Returns the ids of its things."""
        title = title or f"Example {'Film' if self.film else 'Show'} {number}"
        if self.film:
            self.things[number] = {"id": number, "title": title, "tmdbId": 5000 + number, "hasFile": False,
                                   "monitored": True, "year": 2027}
            return [number]
        self.shows[number] = {"id": number, "title": title, "tvdbId": 9000 + number, "monitored": True}
        ids = [number * 100 + n for n in range(1, episodes + 1)]
        for n, i in enumerate(ids, 1):
            self.things[i] = {"id": i, "seriesId": number, "seasonNumber": 1, "episodeNumber": n, "title": "TBA",
                              "hasFile": False, "monitored": True}
        return ids

    def _of(self, thing):
        return {"movieId": thing} if self.film else {"episodeId": thing, "seriesId": self.things[thing]["seriesId"]}

    def event(self, number, thing, release, nzo=None, **data):
        record = {"id": self.new_id(), **self._of(thing), "sourceTitle": release, "date": self.now(),
                  "eventType": self.EVENTS[self.app][number], "quality": {"quality": {"name": "Remux-2160p"}},
                  "customFormatScore": 0, "data": data}
        if nzo:
            record["downloadId"] = nzo
        self.history.append(record)
        return record

    def grab(self, things, release, indexer="Indexer A", size=60_000_000_000, source="Rss", record=True, **more):
        """A download starts. record=False: somebody else put it there."""
        nzo = more.pop("nzo", None) or f"{self.app}-nzo-{self.new_id()}"
        for thing in things if record else ():
            self.event(1, thing, release, nzo, indexer=indexer, size=str(size), releaseSource=source,
                       guid=f"https://{indexer[-1].lower()}.test/{nzo}", publishedDate=self.now())
        for thing in things:
            show = {} if self.film else {"seasonNumber": self.things[thing]["seasonNumber"]}
            self.queue.append({"id": self.new_id(), **self._of(thing), **show, "title": f"job.{nzo}",
                               "status": "downloading", "trackedDownloadStatus": "ok", "trackedDownloadState": "downloading",
                               "statusMessages": [], "downloadId": nzo, "indexer": "the queue's own word", "size": 1.0,
                               "protocol": "usenet", "downloadClient": "SABnzbd", **more})
        return nzo

    def records(self, nzo):
        return [r for r in self.queue if r.get("downloadId") == nzo]

    def set(self, nzo, **values):
        for record in self.records(nzo):
            record.update(copy(values))

    def refuse(self, nzo, *rows, state="importPending"):
        """The download is there, and this is what the app says about it."""
        self.set(nzo, status="completed", trackedDownloadStatus="warning", trackedDownloadState=state,
                 statusMessages=list(rows))

    def finish(self, nzo):
        """It is imported. What was there goes in the same second, and the ids of the two
        events are not in a reliable order. For a pack Sonarr writes down the names of its files."""
        grabbed = next(e for e in self.history if e.get("downloadId") == nzo and e["eventType"] == "grabbed")
        things = [r["movieId" if self.film else "episodeId"] for r in self.records(nzo)]
        for thing in things:
            name = grabbed["sourceTitle"] if len(things) == 1 else f"{grabbed['sourceTitle']}.E{thing % 100:02d}.Part"
            steps = [lambda: self.event(3, thing, name, nzo, importedPath="/library/example.mkv")]
            if self.things[thing]["hasFile"]:
                steps.append(lambda: self.event(6 if self.film else 5, thing, "Example old file.mkv", reason="Upgrade"))
            self._turn += 1
            for step in steps if self._turn % 2 else reversed(steps):
                step()
            self.things[thing]["hasFile"] = True
        self.queue = [r for r in self.queue if r.get("downloadId") != nzo]
        self.imported.append(nzo)

    def delete_file(self, thing, reason="Manual"):
        self.things[thing]["hasFile"] = False
        if not (self.film and reason == "NoLinkedEpisodes"):  # Radarr writes nothing down for this one
            self.event(6 if self.film else 5, thing, "Example old file.mkv", reason=reason)

    def rss(self, things, release, posts):
        """The next RSS sync: the first post that is not blocked is grabbed again, whatever
        the history says. That is the fault behind the loop of six."""
        busy = {r.get("movieId" if self.film else "episodeId") for r in self.queue}
        for indexer, size in posts:
            blocked = any(e["sourceTitle"] == release and e["indexer"] == indexer for e in self.blocklist)
            if not blocked and not busy.intersection(things):
                return self.grab(things, release, indexer, size)
        return None

    # ---- the API
    def answer(self, call):
        query = parse_qs(urlsplit(call.url).query, keep_blank_values=True)
        for name, value in (call.kwargs.get("params") or {}).items():
            query[name] = [str(value)]
        parts = call.path.removeprefix("/api/v3/").split("/")
        shape = " ".join([call.method, *("#" if p.isdigit() else p for p in parts)])
        number = int(parts[-1]) if parts[-1].isdigit() else None
        handler = {
            "GET queue": self._queue, "GET history": self._history, "DELETE queue #": self._remove,
            "DELETE blocklist #": self._unblock,
            **({"GET movie": self._all, "GET movie #": self._one, "GET history movie": self._film_history,
                "GET blocklist movie": self._film_blocklist} if self.film else
               {"GET series": self._all, "GET series #": self._one, "GET episode": self._episodes,
                "GET episode #": self._one_episode, "GET blocklist": self._show_blocklist})}.get(shape)
        if handler is None:
            raise Strange(f"{self.app}: {call.method} {call.path}")
        self._line = f"{self.app}: {call.method} {call.path} {query}"
        return handler(query, number) if number is not None else handler(query)

    def _ask(self, query, needed=(), known=()):
        """Fails for a parameter that is not agreed: the real service would ignore it silently."""
        if set(needed) - set(query) or set(query) - set(needed) - set(known):
            raise Strange(self._line)

    def _page(self, rows, query):
        page, size = int(query["page"][0]), int(query["pageSize"][0])
        if not 1 <= size <= 200:
            raise Strange(f"{self._line}: too much for the memory of the container")
        return Answer(200, copy({"page": page, "pageSize": size, "totalRecords": len(rows),
                                 "records": rows[(page - 1) * size: page * size]}))

    def _queue(self, query):
        self._ask(query, ("page", "pageSize"), (f"includeUnknown{'Movie' if self.film else 'Series'}Items",))
        return self._page(self.queue, query)

    def _history(self, query):
        titles = ("movieIds",) if self.film else ("episodeId", "seriesIds")
        self._ask(query, ("page", "pageSize"), ("downloadId", "eventType", "sortKey", "sortDirection", *titles))
        if not {"downloadId", *titles} & set(query):
            raise Strange(f"{self._line}: the whole history does not fit into the container")
        if query.get("sortKey", ["date"]) != ["date"] or query.get("sortDirection", ["descending"]) != ["descending"]:
            raise Strange(self._line)
        rows = self.history
        if "eventType" in query:
            if not all(v.isdigit() for v in query["eventType"]):
                return Answer(400, {"message": "The value is not valid"})
            names = {self.EVENTS[self.app].get(int(v)) for v in query["eventType"]}
            rows = [e for e in rows if e["eventType"] in names]
        for name, field in (("downloadId", "downloadId"), ("movieIds", "movieId"), ("episodeId", "episodeId"),
                            ("seriesIds", "seriesId")):
            if name in query:
                rows = [e for e in rows if str(e.get(field)) in query[name]]
        return self._page(self._newest_first(rows), query)

    @staticmethod
    def _newest_first(rows):
        return sorted(rows, key=lambda e: (e["date"], e["id"]), reverse=True)

    def _film_history(self, query):
        self._ask(query, ("movieId",), ("includeMovie",))
        return Answer(200, copy(self._newest_first([e for e in self.history if str(e["movieId"]) in query["movieId"]])))

    def _all(self, query):
        self._ask(query)
        return Answer(200, copy(list((self.things if self.film else self.shows).values())))

    def _one(self, query, number):
        self._ask(query)
        found = (self.things if self.film else self.shows).get(number)
        return Answer(200, copy(found)) if found else Answer(404, {"message": "NotFound"})

    def _one_episode(self, query, number):
        self._ask(query)
        return Answer(200, copy(self.things[number])) if number in self.things else Answer(404, {"message": "NotFound"})

    def _episodes(self, query):
        self._ask(query, (), ("seriesId", "seasonNumber", "episodeIds"))
        if len({"seriesId", "episodeIds"} & set(query)) != 1:
            raise Strange(self._line)
        if "episodeIds" in query:
            # The real one takes one number for each episodeIds, and all of them must exist.
            if not all(value.isdigit() for value in query["episodeIds"]):
                return Answer(400, {"title": "One or more validation errors occurred."})
            ids = {int(value) for value in query["episodeIds"]}
            found = [e for e in self.things.values() if e["id"] in ids]
            return Answer(200, copy(found)) if len(found) == len(ids) else Answer(500, {
                "message": f"Expected query to return {len(ids)} rows but returned {len(found)}"})
        return Answer(200, copy([e for e in self.things.values() if str(e["seriesId"]) in query["seriesId"]
                                 and query.get("seasonNumber") in (None, [str(e["seasonNumber"])])]))

    def _remove(self, query, number):
        self._ask(query, (), ("removeFromClient", "blocklist", "skipRedownload", "changeCategory"))
        record = next((r for r in self.queue if r["id"] == number), None)
        if record is None:
            return Answer(404, {"message": "NotFound"})
        on = {name: query.get(name, [str(name == "removeFromClient")])[0].lower() == "true"
              for name in ("removeFromClient", "blocklist", "skipRedownload")}
        nzo = record.get("downloadId")
        siblings = self.records(nzo) if nzo else [record]
        grabbed = next((e for e in self.history if e.get("downloadId") == nzo and e["eventType"] == "grabbed"), None)
        if on["blocklist"] and grabbed:
            things = [r["movieId" if self.film else "episodeId"] for r in siblings]
            self.block(things, grabbed["sourceTitle"], grabbed["data"]["indexer"])
            for thing in things:
                self.event(4, thing, grabbed["sourceTitle"], nzo, message="Manually marked as failed")
            self.searches += not on["skipRedownload"]
        if on["removeFromClient"]:
            self.queue = [r for r in self.queue if r not in siblings]
            self.removed.append(nzo)
        return Answer(200, {})

    def block(self, things, release, indexer="Indexer A"):
        one = {"movieId": things[0]} if self.film else {
            "seriesId": self.things[things[0]]["seriesId"], "episodeIds": list(things)}
        self.blocklist.append({"id": self.new_id(), **one, "sourceTitle": release, "date": self.now(),
                               "indexer": indexer, "protocol": "usenet", "message": "Manually marked as failed"})

    def _film_blocklist(self, query):
        self._ask(query, ("movieId",))
        return Answer(200, copy([e for e in self.blocklist if str(e["movieId"]) in query["movieId"]]))

    def _show_blocklist(self, query):
        self._ask(query, ("seriesIds", "page", "pageSize"))
        return self._page([e for e in self.blocklist if str(e["seriesId"]) in query["seriesIds"]], query)

    def _unblock(self, query, number):
        self._ask(query)
        if not any(e["id"] == number for e in self.blocklist):
            return Answer(404, {"message": "NotFound"})
        self.blocklist = [e for e in self.blocklist if e["id"] != number]
        return Answer(200, {})


class World(fixes.World):
    """Radarr and Sonarr behind requests.Session.request, and nobody else."""

    def __init__(self, clock, path):
        super().__init__()
        self.arr = {app: Arr(app, clock) for app in APPS}
        self.before = None       # called with (call) before the service sees it
        self.trouble = []        # rules of failing()
        self.strange, self.held = [], []
        self.probe = sqlite3.connect(path, timeout=0, isolation_level=None)

    @staticmethod
    def kind(call):
        """What a request is about: queue, grab, events, title, delete, blocklist, unblock."""
        path = call.path.removeprefix("/api/v3/")
        if call.method == "DELETE":
            return "delete" if path.startswith("queue") else "unblock"
        if path == "history":
            return "grab" if "downloadId" in call.query else "events"
        return {"queue": "queue", "history/movie": "events"}.get(path, "blocklist" if "blocklist" in path else "title")

    @contextlib.contextmanager
    def failing(self, kind, answer, app=None):
        """While inside, such requests get this answer. answer: also a function of (call, ask), where
        ask() lets the service answer; None = let it through."""
        rule = {"kind": kind, "answer": answer, "app": app, "used": 0}
        self.trouble.append(rule)
        try:
            yield rule
        finally:
            self.trouble.remove(rule)

    def request(self, session, method, url, params=None, **kwargs):
        call = Call(method.upper(), url, params, {**kwargs, "params": params})
        call.service, call.session = self.HOSTS.get(urlsplit(url).hostname), session
        self.calls.append(call)
        self._nobody_waits_for_us(call)
        if self.before:
            self.before(call)
        try:
            out = self._troubled(call)
            if out is None:
                if call.service not in self.arr:
                    raise Strange(f"{call.method} {url}")
                out = self.arr[call.service].answer(call)
        except Strange as e:
            self.strange.append(str(e))
            raise
        if self.after:
            self.after(call)
        if isinstance(out, BaseException):
            raise out
        return out

    def _troubled(self, call):
        for rule in self.trouble:
            if rule["kind"] == self.kind(call) and rule["app"] in (None, call.service):
                rule["used"] += 1
                answer = rule["answer"]
                return answer(call, lambda: self.arr[call.service].answer(call)) if callable(answer) else answer
        return None

    def _nobody_waits_for_us(self, call):
        """A slow service must not keep the database locked for the other processes."""
        try:
            self.probe.execute("BEGIN IMMEDIATE")
            self.probe.execute("ROLLBACK")
        except sqlite3.OperationalError:
            self.held.append(f"{call.method} {call.url}")

    def of(self, kind, app=None):
        return [c for c in self.calls if self.kind(c) == kind and app in (None, c.service)]


# ============================================================ the household
class GuardCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.addCleanup(importlib.reload, queue_guard)  # no memory for the tests after this one
        self.patch(patch.dict(os.environ, {
            "DB_PATH": os.path.join(self.dir, "0.db"), "DRY_RUN": "false", "QUEUE_GUARD": "on", "KEEP_MODE": "off",
            "ALERT_WEBHOOK_URL": "http://hook.test/x", "SMTP_HOST": ""}))
        for name, value in {**BASE, "SONARR_API_KEY": "x", "RADARR_API_KEY": "x", "SABNZBD_API_KEY": "",
                            "DB_PATH": os.path.join(self.dir, "0.db"), "AUTO_IMPORT_BLOCKED": True}.items():
            self.patch(patch.object(ma, name, value))
        self.clock = Clock()
        self.clock._time, self.clock._monotonic = START.timestamp, lambda: 5000.0
        for p in self.clock.patches(db, alerts, ma, favorites, keep):
            self.patch(p)
        self.patch(patch.object(requests.sessions.Session, "request",
                                lambda session, method, url, **kw: self.world.request(session, method, url, **kw)))
        self.patch(patch.object(alerts, "deliver", self._deliver))
        self._catch_logs()
        self.session = requests.Session()
        self.addCleanup(self.session.close)
        self.stop = threading.Event()
        self.conn, self.world, self.homes = None, None, 0
        self.addCleanup(self._move_out)
        self.move_in()

    def patch(self, p):
        out = p.start()
        self.addCleanup(p.stop)
        return out

    def _catch_logs(self):
        self.lines, root = [], logging.getLogger()

        class Keep(logging.Handler):
            def emit(handler, record):
                self.lines.append(record.getMessage())

        before = root.handlers[:], root.level
        root.handlers[:] = [Keep()]
        root.setLevel(logging.INFO)
        self.addCleanup(lambda: (root.handlers.__setitem__(slice(None), before[0]), root.setLevel(before[1])))

    def _deliver(self, subject, message, *args, **kwargs):
        self.alerts.append((subject, message))
        return {"webhook": (True, 204), "email": None}

    def _move_out(self):
        if self.conn is not None:
            self.conn.close()
            self.world.probe.close()

    def move_in(self):
        """Services without anything in them, an empty database, a process that remembers nothing."""
        if self.conn is not None:
            self.no_strange_things()
        self._move_out()
        self.homes += 1
        self.path = os.path.join(self.dir, f"{self.homes}.db")
        os.environ["DB_PATH"] = ma.DB_PATH = self.path
        self.clock.ahead, self.clock.on_sleep, self.alerts = 0.0, None, []
        self.lines.clear()
        self.stop.clear()
        self.forget()
        self.conn = ma.init_db()
        self.world = World(self.clock, self.path)
        self.radarr, self.sonarr = self.world.arr["radarr"], self.world.arr["sonarr"]

    def _use_clock(self, module):
        for p in self.clock.patches(module)[3:]:  # the first three move the module `time`
            self.patch(p)

    def forget(self):
        """What a new process knows: nothing."""
        self._use_clock(importlib.reload(queue_guard))
        alerts._memory.clear()

    def restart(self):
        """The process ended and started again: no memory, no open transaction."""
        self.conn.close()
        self.world.before = self.world.after = None
        self.forget()
        self.conn = ma.init_db()

    def another_process(self):
        """The same program once more, with a memory of its own."""
        spec = importlib.util.spec_from_file_location("queue_guard_elsewhere", queue_guard.__file__)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self._use_clock(module)
        return module

    def tearDown(self):
        self.no_strange_things()

    def no_strange_things(self):
        self.assertEqual(self.world.strange, [], "requests the hand-off file does not know")
        self.assertEqual(self.world.held, [], "sent while the database was locked for everybody else")
        self.assertEqual([a.searches for a in self.world.arr.values()], [0, 0], "a removal set off a new search")

    # ---- settings
    def set(self, guard="on", dry_run=False):
        os.environ["QUEUE_GUARD"], os.environ["DRY_RUN"] = guard, str(dry_run).lower()
        ma.DRY_RUN = dry_run

    def every_app(self):
        """Each app in a new home."""
        for app in APPS:
            with self.subTest(app=app):
                self.move_in()
                yield app, self.world.arr[app]

    # ---- time and passes
    def wait(self, **kwargs):
        self.clock.advance(**kwargs)

    def at(self, **since_start):
        """Move the clock to a time after START."""
        ahead = timedelta(**since_start).total_seconds()
        self.assertGreaterEqual(ahead, self.clock.ahead)
        self.clock.ahead = ahead

    def check(self, tolerate=False):
        """One pass, as the playback loop runs it."""
        mark = len(self.world.calls)
        try:
            with ma.call_policy(30):
                found = queue_guard.check(self.conn, ma, session=self.session, stop_event=self.stop)
            self.assertFalse(self.conn.in_transaction, "a transaction was left open")
            return found
        except NotImplementedError:
            raise
        except Exception:  # the scheduler logs it and goes on
            if not tolerate:
                raise
            return 0
        finally:
            if self.conn.in_transaction:
                self.conn.rollback()
            self.assertTrue(all(c.session is self.session for c in self.world.calls[mark:]),
                            "the loop has its own connection")

    def passes(self, minutes, tolerate=False):
        """Passes of the loop for a while. Returns the number of downloads they say they removed."""
        end, found = self.clock.ahead + minutes * 60, 0
        while True:
            found += self.check(tolerate) or 0
            if self.clock.ahead + 45 > end:
                self.clock.ahead = end
                return found
            self.wait(seconds=45)

    def housekeep(self, answer="ok"):
        """What runs after a poll, once a day."""
        steps = [s for s in housekeeping.STEPS if s[0] in ("blocks", "prune")]
        self.assertEqual(len(steps), 2)
        out = housekeeping.run(self.conn, steps)
        self.assertNotEqual(out["prune"], "failed")
        if answer:
            self.assertEqual(out["blocks"], answer)

    # ---- titles
    def had(self, arr, things, *releases, hours=5):
        """These releases were imported, one after the other."""
        for release in releases:
            arr.finish(arr.grab(things, release))
            self.wait(hours=hours)

    def repeat(self, arr, number=1, episodes=1, **more):
        """A title that has release A, and A is on its way again."""
        things = arr.add(number, episodes)
        self.had(arr, things, A)
        return arr.grab(things, A, **more)

    def refused(self, arr, number=1, episodes=1, text=None, state="importPending", **more):
        """A title that has release B, and the finished download of C is no better."""
        things = arr.add(number, episodes)
        self.had(arr, things, B)
        nzo = arr.grab(things, C, **more)
        arr.refuse(nzo, {"title": f"{C}.mkv", "messages": [text or refusals(arr.app)[0]]}, state=state)
        return nzo

    def heart(self, arr, thing):
        """Handled by the favorites job right now."""
        kind, ext, arr_id, title = self._ids(arr, thing, "series")
        favorites._record(self.conn, kind, ext, arr_id, title, "user-1", "upgraded" if arr.film else "tagged")

    def star(self, arr, thing):
        """Kept because of a star, right now."""
        kind, ext, arr_id, title = self._ids(arr, thing, "show")
        with self.conn:
            self.conn.execute(
                "INSERT INTO keep_titles (media_type, ext_id, arr_id, title, verdict, reason, kept_since, decided_at, "
                "applied_at) VALUES (?, ?, ?, ?, 'keep', 'star', ?, ?, ?)", (kind, ext, arr_id, title, *[db.iso()] * 3))

    @staticmethod
    def _ids(arr, thing, show):
        if arr.film:
            return "movie", arr.things[thing]["tmdbId"], thing, arr.things[thing]["title"]
        found = arr.shows[arr.things[thing]["seriesId"]]
        return show, found["tvdbId"], found["id"], found["title"]

    # ---- look
    def rows(self, **where):
        """The table, oldest first."""
        self.conn.commit()
        cur = self.conn.execute("SELECT * FROM queue_guard ORDER BY first_seen, download_id")
        names = [c[0] for c in cur.description]
        found = [dict(zip(names, row)) for row in cur]
        return [r for r in found if all(r[k] == v for k, v in where.items())]

    def row(self, nzo):
        found = self.rows(download_id=nzo)
        self.assertEqual(len(found), 1, f"rows for {nzo}")
        return found[0]

    def dump(self):
        self.conn.commit()
        return list(self.conn.iterdump())

    def untouched(self, arr, nzo):
        """The download is still there, and nothing was even tried."""
        self.assertTrue(arr.records(nzo), "the download is gone")
        self.assertEqual((arr.removed, arr.blocklist, self.world.of("delete")), ([], [], []))

    def once(self, arr, nzo):
        """It is gone, by exactly one removal that was written down."""
        self.assertEqual((arr.removed, arr.records(nzo)), ([nzo], []))
        self.assertEqual(len(self.rows()), 1)
        row = self.row(nzo)
        self.assertIsNotNone(row["removed_at"])
        self.assertEqual((row["app"], row["dry"]), (arr.app, 0))
        return row


# ============================================================ the fake itself
class FakeTests(GuardCase):
    """If the services were kinder than the real ones, the tests below would prove nothing."""

    def test_one_delete_takes_the_whole_download(self):
        things = self.sonarr.add(1, 3)
        nzo, other = self.sonarr.grab(things, A), self.sonarr.grab(self.sonarr.add(2), A)
        last = self.sonarr.records(nzo)[-1]["id"]
        ma.sonarr_delete(f"/queue/{last}?removeFromClient=true&blocklist=true&skipRedownload=true")
        self.assertEqual([r["downloadId"] for r in self.sonarr.queue], [other])
        self.assertEqual([(e["seriesId"], e["episodeIds"], e["sourceTitle"]) for e in self.sonarr.blocklist],
                         [(1, things, A)])
        self.assertEqual(ma.sonarr_delete(f"/queue/{last}"), {})  # 404

    def test_without_the_third_switch_it_searches_again(self):
        self.radarr.grab(self.radarr.add(1), A)
        ma.radarr_delete(f"/queue/{self.radarr.queue[0]['id']}?removeFromClient=true&blocklist=true")
        self.assertEqual(self.radarr.searches, 1)
        self.radarr.searches = 0

    def test_the_history(self):
        for app, arr in self.every_app():
            things = arr.add(1)
            nzo = arr.grab(things, A)
            arr.finish(nzo)
            get = getattr(ma, f"{app}_get")
            found = get(f"/history?page=1&pageSize=50&downloadId={nzo}")["records"]
            self.assertEqual({e["eventType"] for e in found}, {"grabbed", "downloadFolderImported"})
            found = get(f"/history?page=1&pageSize=50&downloadId={nzo}&eventType=1")["records"]
            self.assertEqual([(e["eventType"], e["sourceTitle"]) for e in found], [("grabbed", A)])
            arr.delete_file(things[0])
            by = f"movieIds={things[0]}" if arr.film else f"episodeId={things[0]}"
            for number, count in ((6, arr.film), (5, not arr.film)):
                self.assertEqual(len(get(f"/history?page=1&pageSize=9&{by}&eventType={number}")["records"]), count)

    def test_anything_else_raises(self):
        for fn in (lambda: ma.radarr_get("/history?page=1&pageSize=200"),
                   lambda: ma.sonarr_get("/history/series?seriesId=1"),
                   lambda: ma.radarr_get("/history?page=1&pageSize=1000&movieIds=1"),
                   lambda: ma.radarr_get("/movie?tmdbId=1"),
                   lambda: ma.sonarr_get("/blocklist?page=1&pageSize=200"), lambda: ma.radarr_post("/command", {}),
                   lambda: ma.radarr_get("/history?movieIds=1"), lambda: ma.jellyfin_get("/Users")):
            with self.assertRaises(Strange):
                fn()
        self.assertEqual(len(self.world.strange), 8)
        self.world.strange.clear()

    def test_without_a_guard_the_loop_goes_on(self):
        self.set("off")
        for app, arr in self.every_app():
            self.loop_of_six(arr)
            self.assertEqual(len(arr.imported), 6)

    def loop_of_six(self, arr, posts=(("Indexer A", 76_000_000_000), ("Indexer B", 75_900_000_000))):
        things = arr.add(1)
        for _ in range(6):
            arr.rss(things, A, posts)
            self.passes(2)
            for nzo in {r["downloadId"] for r in arr.queue}:
                arr.finish(nzo)
            self.wait(minutes=58)
        return things


# ============================================================ the pure functions
class NameTests(unittest.TestCase):
    def same(self, one, two):
        self.assertEqual(queue_guard.same_name(one), queue_guard.same_name(two), (one, two))

    def differ(self, one, two):
        self.assertNotEqual(queue_guard.same_name(one), queue_guard.same_name(two), (one, two))

    def test_what_does_not_count(self):
        self.same(A, A.upper())
        self.same(A, A.lower())
        for other in (A.replace(".", " "), A.replace(".", "_"), A.replace(".", " . "), A.replace(".", "._ "),
                      A.replace(".", "  ")):
            self.same(A, other)

    def test_repost_endings(self):
        for ending in ENDINGS:
            self.same(A, A + ending)
            self.same(A, A + ending.lower())
            self.same(A, A + ending.upper())
        for one, two in itertools.permutations(ENDINGS, 2):
            self.same(A, A + one + two)
        self.same(A, A + "".join(ENDINGS))

    def test_what_counts(self):
        for one, two in itertools.combinations((A, B, C), 2):
            self.differ(one, two)
        self.differ(A, A.replace("GRPA", "GRPB"))
        self.differ(A, A.replace("-GRPA", ""))
        self.differ(A, A.replace("2160p", "1080p"))
        self.differ(A, A.replace("REMUX", "REMUX.PROPER"))
        self.differ("Example.Show.S01E01.1080p.WEB-GRP", "Example.Show.S01E02.1080p.WEB-GRP")

    def test_an_ending_counts_only_at_the_end(self):
        self.differ("Example-Obfuscated.Film.2027.1080p-GRP", "Example.Film.2027.1080p-GRP")
        self.differ("Example.4P.Film-GRP", "Example.Film-GRP")
        self.differ("Example.Film.2027.X4P", "Example.Film.2027.X")


class RepeatRuleTests(unittest.TestCase):
    NAMES = {"radarr": "movieFileDeleted", "sonarr": "episodeFileDeleted"}
    SAME, REPLACED = "the same release as the file you have", "imported before and replaced since"

    def setUp(self):
        self.app = "radarr"

    def date(self, minute):
        return (START + timedelta(minutes=minute)).strftime(STAMP)

    def event(self, kind, minute, release, nzo=None, **data):
        self.number = getattr(self, "number", 0) + 1
        return {"id": self.number, "eventType": kind, "date": self.date(minute), "sourceTitle": release,
                **({"downloadId": nzo} if nzo else {}), "data": data}

    def imported(self, minute, release, nzo=None):
        return self.event("downloadFolderImported", minute, release, nzo or f"old-{minute}")

    def deleted(self, minute, reason="Manual"):
        return self.event(self.NAMES[self.app], minute, "Example old file.mkv", reason=reason)

    def upgraded(self, minute, release):
        return [self.imported(minute, release), self.deleted(minute, "Upgrade")]

    def judge(self, events, want, release=A, has_file=True, kept=None):
        """In every order the API could hand the events over, for both apps."""
        events = list(events)
        orders = itertools.permutations(events) if len(events) < 5 else (
            events, events[::-1], sorted(events, key=lambda e: (e["date"], e["id"])),
            sorted(events, key=lambda e: (e["date"], -e["id"]), reverse=True))
        kept_at = db.iso(START + timedelta(minutes=kept)) if kept is not None else None
        for order in orders:
            said = queue_guard.repeat_reason(list(order), release, "new", has_file, kept_at)
            if want is None:
                self.assertIsNone(said)
            else:
                self.assertIsInstance(said, str)
                self.assertIn(want, said.lower())

    def both(self):
        for self.app in APPS:
            with self.subTest(app=self.app):
                yield

    def test_the_file_is_this_release(self):
        for _ in self.both():
            self.judge([self.imported(0, A)], self.SAME)
            self.judge([self.imported(0, B), *self.upgraded(60, A)], self.SAME)

    def test_the_loop_of_six(self):
        for _ in self.both():
            events = [self.imported(0, A)]
            for hour in range(1, 7):
                self.judge(events, self.SAME)
                events += self.upgraded(hour * 60, A)

    def test_it_was_replaced(self):
        for _ in self.both():
            self.judge([self.imported(0, A), *self.upgraded(60, B)], self.REPLACED)
            self.judge([self.imported(0, A), *self.upgraded(60, B), *self.upgraded(90, C)], self.REPLACED)

    def test_never_imported(self):
        for _ in self.both():
            self.judge([], None)
            self.judge([self.imported(0, B), *self.upgraded(60, C)], None)

    def test_no_file(self):
        for _ in self.both():
            self.judge([self.imported(0, A)], None, has_file=False)
            self.judge([self.imported(0, A), *self.upgraded(60, B)], None, has_file=False)

    def test_a_deletion_forgets_what_was_before(self):
        for _ in self.both():
            for reason in ("Manual", "MissingFromDisk", "NoLinkedEpisodes", "ManualOverride"):
                self.judge([self.imported(0, A), self.deleted(30, reason)], None)
                self.judge([self.imported(0, A), self.deleted(30, reason), self.imported(60, B)], None)
                self.judge([self.imported(0, A), self.deleted(30, reason), self.imported(60, A)], self.SAME)

    def test_an_upgrade_does_not(self):
        for _ in self.both():
            self.judge([self.imported(0, A), self.deleted(30, "Upgrade")], self.SAME)

    def test_in_the_same_second_the_deletion_comes_first(self):
        """Otherwise the import that replaced a deleted file would be forgotten with it."""
        for _ in self.both():
            self.judge([self.imported(0, B), self.deleted(60, "Manual"), self.imported(60, A)], self.SAME)

    def test_a_heart_or_star_later_allows_one_more(self):
        for _ in self.both():
            replaced = [self.imported(0, A), *self.upgraded(60, B)]
            self.judge(replaced, None, kept=90)
            self.judge(replaced, None, kept=30)        # after A, before B: still later than A
            self.judge(replaced, self.REPLACED, kept=-30)
            again = replaced + self.upgraded(120, A) + self.upgraded(180, C)
            self.judge(again, self.REPLACED, kept=90)  # that one was used up at 120
            self.judge(again, None, kept=150)

    def test_a_heart_does_not_help_the_file_that_is_there(self):
        for _ in self.both():
            self.judge([self.imported(0, A)], self.SAME, kept=30)

    def test_its_own_import_does_not_count(self):
        """A season pack is imported piece by piece while it is still in the queue."""
        for _ in self.both():
            self.judge([self.imported(0, A, "new")], None)
            self.judge([self.imported(0, B), self.imported(30, A, "new")], None)

    def test_names_are_compared_loosely(self):
        for _ in self.both():
            self.judge([self.imported(0, A.replace(".", " "))], self.SAME)
            self.judge([self.imported(0, A)], self.SAME, release=f"{A.lower()}-xpost-Obfuscated")
            self.judge([self.imported(0, A), *self.upgraded(60, f"{A}-AsRequested")], self.SAME)

    def test_other_events_say_nothing(self):
        for _ in self.both():
            renamed = "movieFileRenamed" if self.app == "radarr" else "episodeFileRenamed"
            others = [self.event("grabbed", 1, A, "old-9", releaseSource="Rss"),
                      self.event("downloadFailed", 2, A, "old-9"),
                      self.event("downloadIgnored", 3, A, "old-8"), self.event(renamed, 4, A)]
            self.judge(others, None)
            self.judge([self.imported(0, A), self.event(renamed, 4, B)], self.SAME)
            self.judge([self.imported(0, A), self.event("grabbed", 4, B, "old-7")], self.SAME)

    def test_a_name_that_is_missing_is_no_match(self):
        for release in ("", None):
            for old in ("", None):
                self.assertIsNone(queue_guard.repeat_reason([self.imported(0, old)], release, "new", True, None))


class RefusalRuleTests(unittest.TestCase):
    def records(self, *rows, count=1, **more):
        return [copy({"id": n, "movieId": 1, "downloadId": "nzo", "title": "job", "status": "completed",
                      "trackedDownloadStatus": "warning", "trackedDownloadState": "importPending",
                      "statusMessages": list(rows), **more}) for n in range(1, count + 1)]

    @staticmethod
    def file(*messages, name="Example.Film.2027.mkv"):
        return {"title": name, "messages": list(messages)}

    SAMPLE = {"title": "example.film.sample.mkv", "messages": ["Sample"]}

    def yes(self, records, text):
        self.assertEqual(queue_guard.refusal(records), text)

    def no(self, records):
        self.assertIsNone(queue_guard.refusal(records), records)

    def test_every_text_in_both_states(self):
        for app in APPS:
            for text in refusals(app):
                for state in ("importPending", "importBlocked"):
                    with self.subTest(text=text, state=state):
                        self.yes(self.records(self.file(text), trackedDownloadState=state), text)
                        self.yes(self.records(SUMMARY, self.file(text), trackedDownloadState=state), text)
                        self.yes(self.records(self.file(text), self.SAMPLE, trackedDownloadState=state), text)
                        self.yes(self.records(SUMMARY, self.SAMPLE, self.file(text), trackedDownloadState=state), text)
                        self.yes(self.records(self.file(text), count=8, trackedDownloadState=state), text)

    def test_several_files_all_refused(self):
        one, two, three, _ = refusals("sonarr")
        said = queue_guard.refusal(self.records(SUMMARY, self.file(one), self.file(two, three, name="b.mkv"), count=2))
        self.assertIn(said, (one, two, three))

    def test_any_other_text_anywhere(self):
        for app in APPS:
            text = refusals(app)[0]
            for other in LEAVE_ALONE:
                with self.subTest(other=other):
                    self.no(self.records(self.file(other)))
                    self.no(self.records(self.file(text, other)))
                    self.no(self.records(self.file(other, text)))
                    self.no(self.records(self.file(text), self.file(other, name="b.mkv")))
                    self.no(self.records(self.file(other, name="b.mkv"), self.file(text)))
                    self.no(self.records(self.file(text), self.file(other, name="b-sample.mkv")))
                    self.no(self.records(self.file(text), self.file("Sample", other, name="b-sample.mkv")))

    def test_the_text_must_be_at_the_start_of_a_message(self):
        text = refusals("radarr")[0]
        self.no(self.records(self.file(f"Somebody wrote: {text}")))
        self.no(self.records({"title": text, "messages": []}))  # the name of a file is not Radarr's word

    def test_a_sample(self):
        text = refusals("radarr")[2]
        self.no(self.records(self.SAMPLE))
        self.no(self.records(SUMMARY, self.SAMPLE))
        self.no(self.records(self.file(text), self.file("Sample", name="the-film-itself.mkv")))

    def test_no_text_at_all(self):
        self.no([])
        self.no(self.records())
        self.no(self.records(SUMMARY))
        self.no(self.records(statusMessages=None))
        records = self.records()
        del records[0]["statusMessages"]
        self.no(records)

    def test_any_other_state(self):
        row = self.file(refusals("radarr")[0])
        self.assertIsNotNone(queue_guard.refusal(self.records(row)))
        for state in ("downloading", "importing", "imported", "failedPending", "failed", "ignored", None):
            self.no(self.records(row, trackedDownloadState=state))
        for status in ("downloading", "queued", "paused", "warning", "failed", None):
            self.no(self.records(row, status=status))
        for status in ("ok", "error", None):
            self.no(self.records(row, trackedDownloadStatus=status))

    def test_every_record_of_the_download_counts(self):
        row = self.file(refusals("sonarr")[0])
        good = self.records(row)
        for other in (self.records(row, trackedDownloadState="importing"), self.records(self.file(LEAVE_ALONE[1])),
                      self.records(row, status="downloading")):
            self.no(good + other)
            self.no(other + good)


# ============================================================ the setting
class SettingTests(GuardCase):
    def test_mode(self):
        for guard, dry_run, want in (("off", False, "off"), ("off", True, "off"), ("dry-run", False, "dry-run"),
                                     ("dry-run", True, "dry-run"), ("on", False, "on"), ("on", True, "dry-run"),
                                     ("", False, "off"), ("nonsense", False, "off")):
            with self.subTest(guard=guard, dry_run=dry_run):
                self.set(guard, dry_run)
                self.assertEqual(queue_guard.mode(ma), want)

    def test_off_asks_nobody(self):
        self.repeat(self.radarr)
        self.refused(self.sonarr)
        self.set("off")
        before = self.dump()
        self.assertEqual(self.passes(90), 0)
        self.housekeep()
        self.assertEqual(self.world.calls, [])
        self.assertEqual([line for line in self.dump() if "every:housekeeping" not in line],
                         before)

    def test_it_counts_without_a_restart(self):
        self.set("off")
        nzo = self.repeat(self.radarr)
        self.passes(20)
        self.set("on")
        self.passes(1)
        self.once(self.radarr, nzo)


class DryRunTests(GuardCase):
    WAYS = (("dry-run", False), ("on", True), ("dry-run", True))

    def test_nothing_is_removed(self):
        for way in self.WAYS:
            for app, arr in self.every_app():
                self.set()
                repeat, refused = self.repeat(arr, 1), self.refused(arr, 2)
                self.set(*way)
                self.assertEqual(self.passes(150), 0)
                self.housekeep(answer=None)
                self.untouched(arr, repeat)
                self.untouched(arr, refused)
                self.assertEqual({(r["download_id"], r["reason"], r["dry"], r["removed_at"], r["released_at"])
                                  for r in self.rows()},
                                 {(repeat, "repeat", 1, None, None), (refused, "refused", 1, None, None)})
                self.assertEqual((self.alerts, queue_guard.stopped(self.conn)), ([], None))
                self.assertTrue([line for line in self.lines if re.search(r"dry run|would", line, re.I)])

    def test_the_row_says_what_it_was(self):
        self.set("dry-run")
        nzo = self.repeat(self.radarr, 7, indexer="Indexer B", size=61_000_000_000)
        self.passes(1)
        row = self.row(nzo)
        self.assertEqual((row["app"], row["arr_id"], row["release"], row["indexer"], row["size_bytes"]),
                         ("radarr", 7, A, "Indexer B", 61_000_000_000))

    def test_a_real_pass_judges_the_repeat_afresh(self):
        for way in self.WAYS:
            for app, arr in self.every_app():
                self.set()
                nzo = self.repeat(arr)
                self.set(*way)
                self.passes(30)
                self.set()
                self.passes(12)
                self.assertEqual(self.once(arr, nzo)["reason"], "repeat")

    def test_a_real_pass_judges_the_refused_one_afresh(self):
        for app, arr in self.every_app():
            self.set()
            nzo = self.refused(arr)
            self.set("dry-run")
            self.passes(30)
            self.set()
            self.passes(25)
            self.untouched(arr, nzo)  # not even an hour since the first look of all
            self.passes(60)
            self.once(arr, nzo)

    def test_what_is_allowed_by_then_stays(self):
        self.set("dry-run")
        nzo = self.repeat(self.radarr)
        self.passes(5)
        self.radarr.delete_file(1)
        self.set()
        self.passes(30)
        self.untouched(self.radarr, nzo)

    def test_it_never_counts_as_a_removal(self):
        """Neither for the brake nor for "something keeps grabbing it"."""
        self.set("dry-run")
        for n in range(1, 9):
            self.repeat(self.radarr, n)
        self.passes(30)
        self.assertEqual((self.alerts, queue_guard.stopped(self.conn)), ([], None))
        self.radarr.queue.clear()
        self.set()
        nzo = self.repeat(self.radarr, 20)
        self.passes(1)
        self.assertEqual((self.radarr.removed, self.alerts, queue_guard.stopped(self.conn)), ([nzo], [], None))


# ============================================================ the same release again
class RepeatTests(GuardCase):
    def test_the_loop_of_six_ends_after_one(self):
        for app, arr in self.every_app():
            things = FakeTests.loop_of_six(self, arr)
            self.assertEqual(len(arr.imported), 1)
            self.assertEqual(len(arr.removed), 2)      # one per indexer: a block counts for one post only
            self.assertEqual({(e["indexer"], e["sourceTitle"]) for e in arr.blocklist},
                             {("Indexer A", A), ("Indexer B", A)})
            self.assertTrue(arr.things[things[0]]["hasFile"])
            self.assertEqual((self.alerts, queue_guard.stopped(self.conn)), ([], None))
            self.assertEqual([(r["reason"], r["indexer"], r["size_bytes"]) for r in self.rows()],
                             [("repeat", "Indexer A", 76_000_000_000), ("repeat", "Indexer B", 75_900_000_000)])

    def test_the_removal(self):
        for app, arr in self.every_app():
            nzo = self.repeat(arr, 7, indexer="Indexer B", size=61_000_000_000)
            ids = [r["id"] for r in arr.records(nzo)]
            self.assertEqual(self.check(), 1)
            row = self.once(arr, nzo)
            sent, = self.world.of("delete")
            self.assertEqual(sent.path, f"/api/v3/queue/{ids[0]}")
            self.assertEqual({k: v for k, v in sent.query.items() if k != "changeCategory"},
                             {"removeFromClient": "true", "blocklist": "true", "skipRedownload": "true"})
            self.assertNotEqual(sent.query.get("changeCategory"), "true")
            self.assertEqual({k: row[k] for k in ("arr_id", "release", "indexer", "size_bytes", "reason", "removed_at",
                                                  "released_at")},
                             {"arr_id": 7, "release": A, "indexer": "Indexer B", "size_bytes": 61_000_000_000,
                              "reason": "repeat", "removed_at": db.iso(), "released_at": None})
            self.assertIn("same release as the file", row["detail"].lower())
            self.assertIn("Example", row["title"])
            self.assertEqual((row["first_seen"], row["last_seen"]), (db.iso(), db.iso()))
            if not arr.film:
                self.assertEqual(json.loads(row["episode_ids"]), [701])
            self.assertEqual(self.passes(30), 0)
            self.assertEqual(len(self.world.of("delete")), 1)

    def test_imported_before_and_replaced(self):
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, A, B)
            nzo = arr.grab(things, f"{A}-xpost")
            self.passes(1)
            self.assertIn("replaced since", self.once(arr, nzo)["detail"].lower())

    def test_something_new_stays(self):
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, A)
            nzo = arr.grab(things, B)
            self.passes(30)
            self.untouched(arr, nzo)
            self.assertEqual(self.rows(), [])

    def test_the_first_download_of_a_title_stays(self):
        for app, arr in self.every_app():
            nzo = arr.grab(arr.add(1), A)
            self.passes(15)
            arr.set(nzo, status="completed", trackedDownloadState="importPending")
            self.passes(15)
            self.untouched(arr, nzo)

    def test_both_apps_and_several_downloads_in_one_pass(self):
        gone = [self.repeat(self.radarr, 1), self.repeat(self.radarr, 2)]
        shows = [self.repeat(self.sonarr, 1), self.repeat(self.sonarr, 2)]
        stays = self.radarr.grab(self.radarr.add(3), A)
        self.assertEqual(self.passes(1), 4)
        self.assertEqual((sorted(self.radarr.removed), sorted(self.sonarr.removed)), (sorted(gone), sorted(shows)))
        self.assertTrue(self.radarr.records(stays))

    def test_a_film_and_a_show_with_the_same_number(self):
        """Radarr and Sonarr both count from 1, and so may their downloads."""
        self.had(self.radarr, self.radarr.add(1), A)
        self.had(self.sonarr, self.sonarr.add(1), A)
        self.radarr.grab([1], A, nzo="same")
        self.sonarr.grab([101], A, nzo="same")
        self.passes(2)
        self.assertEqual((self.radarr.removed, self.sonarr.removed), (["same"], ["same"]))
        self.assertEqual({(r["app"], r["download_id"], r["removed_at"] is not None) for r in self.rows()},
                         {("radarr", "same", True), ("sonarr", "same", True)})

    def test_a_long_queue(self):
        """The queue comes in pages, and the records of one download can be on two of them."""
        for app, arr in self.every_app():
            nobody = arr.add(50)
            for count in (199, 150):
                for _ in range(count):
                    arr.grab(nobody, C, record=False)
                    del arr.queue[-1]["downloadId"]  # held back by a delay profile
                if count == 199:
                    nzo = self.repeat(arr, 1, episodes=3)
            self.passes(1)
            self.once(arr, nzo)
            self.assertEqual(len(arr.queue), 349)

    def test_a_season_pack_goes_once(self):
        nzo = self.repeat(self.sonarr, 1, episodes=8)
        self.passes(15)
        row = self.once(self.sonarr, nzo)
        self.assertEqual(sorted(json.loads(row["episode_ids"])), list(range(101, 109)))
        self.assertEqual((row["arr_id"], len(self.world.of("delete"))), (1, 1))

    def test_a_pack_of_a_long_season(self):
        nzo = self.repeat(self.sonarr, 1, episodes=60)
        self.passes(15)
        self.once(self.sonarr, nzo)

    def test_a_season_pack_with_an_episode_nobody_has(self):
        for missing in (101, 104, 108):
            with self.subTest(missing=missing):
                self.move_in()
                things = self.sonarr.add(1, 8)
                self.had(self.sonarr, [i for i in things if i != missing], A)
                nzo = self.sonarr.grab(things, A)
                self.passes(15)
                self.untouched(self.sonarr, nzo)

    def test_a_season_pack_with_an_episode_that_came_in_another_way(self):
        for other in (101, 104, 108):
            with self.subTest(other=other):
                self.move_in()
                things = self.sonarr.add(1, 8)
                self.had(self.sonarr, [i for i in things if i != other], A)
                self.had(self.sonarr, [other], B)
                nzo = self.sonarr.grab(things, A)
                self.passes(15)
                self.untouched(self.sonarr, nzo)

    def test_the_first_episode_that_is_no_repeat_ends_the_questions(self):
        things = self.sonarr.add(1, 8)
        self.had(self.sonarr, things, B)
        nzo = self.sonarr.grab(things, A)
        self.check()
        self.untouched(self.sonarr, nzo)
        self.assertLessEqual(len(self.world.of("events")), 1)

    def test_after_a_deleted_file_it_may_come_again(self):
        for reason in ("Manual", "MissingFromDisk", "ManualOverride", "NoLinkedEpisodes"):
            for app, arr in self.every_app():
                things = arr.add(1)
                self.had(arr, things, A)
                arr.delete_file(things[0], reason)
                self.wait(hours=1)
                nzo = arr.grab(things, A)
                self.passes(15)
                self.untouched(arr, nzo)
                arr.finish(nzo)
                self.wait(hours=1)
                again = arr.grab(things, A)
                self.passes(1)
                self.once(arr, again)

    def test_deleted_and_another_release_since(self):
        """The file is there, but what was before the deletion is forgotten."""
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, A)
            arr.delete_file(things[0])
            self.wait(hours=1)
            self.had(arr, things, B)
            nzo = arr.grab(things, A)
            self.passes(15)
            self.untouched(arr, nzo)

    def test_a_heart_or_a_star_allows_one_more_import(self):
        for mark in (self.heart, self.star):
            for app, arr in self.every_app():
                things = arr.add(1)
                self.had(arr, things, A, B)
                mark(arr, things[0])
                self.wait(hours=1)
                nzo = arr.grab(things, A)
                self.passes(15)
                self.untouched(arr, nzo)
                arr.finish(nzo)
                self.wait(hours=1)
                self.had(arr, things, C)
                again = arr.grab(things, A)
                self.passes(1)
                self.once(arr, again)

    def test_an_older_heart_or_star_does_not(self):
        for mark in (self.heart, self.star):
            for app, arr in self.every_app():
                things = arr.add(1)
                mark(arr, things[0])
                self.wait(hours=1)
                self.had(arr, things, A, B)
                nzo = arr.grab(things, A)
                self.passes(1)
                self.once(arr, nzo)

    def test_the_newer_of_a_heart_and_a_star(self):
        for first, second in ((self.heart, self.star), (self.star, self.heart)):
            for app, arr in self.every_app():
                things = arr.add(1)
                first(arr, things[0])
                self.wait(hours=1)
                self.had(arr, things, A, B)
                second(arr, things[0])
                self.wait(hours=1)
                nzo = arr.grab(things, A)
                self.passes(15)
                self.untouched(arr, nzo)

    def test_the_heart_of_somebody_else(self):
        """Of another title, or of the show that has the same number as the film."""
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, A, B)
            other = self.world.arr[{"radarr": "sonarr", "sonarr": "radarr"}[app]]
            self.heart(other, other.add(1)[0])
            self.star(other, other.add(1)[0])
            self.heart(arr, arr.add(2)[0])
            self.star(arr, arr.add(2)[0])
            self.wait(hours=1)
            nzo = arr.grab(things, A)
            self.passes(1)
            self.once(arr, nzo)

    def test_before_the_imports_by_id_of_the_poll(self):
        """run_once: those go past Radarr's own checks, so the guard has to be first."""
        nzo = self.repeat(self.radarr)
        self.radarr.refuse(nzo, {"title": A, "messages": [LEAVE_ALONE[6]]}, state="importBlocked")
        seen = []
        names = ("set_initial_monitoring", "look_after_small_starts", "check_watch_progress", "repair_missed_episodes",
                 "boost_in_progress_episodes", "cleanup_stale_db_entries")
        with contextlib.ExitStack() as stack:
            for name in names:
                stack.enter_context(patch.object(ma, name))
            stack.enter_context(patch.object(season_starts, "check_recent_plays"))
            stack.enter_context(patch.object(ma, "resolve_all_blocked_imports",
                                             lambda: seen.append(len(self.radarr.queue))))
            ma.run_once()
        self.assertEqual(seen, [0])
        self.once(self.radarr, nzo)


# ============================================================ what stays
class LeaveAloneTests(GuardCase):
    def test_nobody_knows_who_chose_it(self):
        for source in ("InteractiveSearch", "Unknown", "", "SomethingNew"):
            for app, arr in self.every_app():
                things = arr.add(1)
                self.had(arr, things, A)
                nzo = arr.grab(things, A, source=source)
                self.passes(20)
                self.untouched(arr, nzo)

    def hours(self, arr, nzo):
        """Nothing for hours, also after a restart, and no word about it on the page."""
        self.passes(100)
        self.restart()
        self.passes(100)
        self.untouched(arr, nzo)
        self.assertEqual((self.rows(), self.alerts), ([], []))

    def test_picked_by_hand(self):
        for source in ("InteractiveSearch", "interactiveSearch", "INTERACTIVESEARCH"):
            for app, arr in self.every_app():
                self.hours(arr, self.repeat(arr, source=source))
                self.move_in()
                arr = self.world.arr[app]
                self.hours(arr, self.refused(arr, source=source))

    def test_every_other_way_to_grab_is_no_hand_pick(self):
        for source in ("Rss", "Search", "UserInvokedSearch"):
            for app, arr in self.every_app():
                nzo = self.repeat(arr, source=source)
                self.passes(1)
                self.once(arr, nzo)

    def test_no_grab_record(self):
        for app, arr in self.every_app():
            self.hours(arr, self.repeat(arr, record=False))
            self.move_in()
            arr = self.world.arr[app]
            self.hours(arr, self.refused(arr, record=False))

    def test_a_pack_that_was_imported_in_part(self):
        """Then its own import is in the history as well, and that says nothing about who picked it."""
        for more in ({"source": "InteractiveSearch"}, {"record": False}):
            for prepare in (self.repeat, self.refused):
                self.move_in()
                nzo = prepare(self.sonarr, 1, 3, **more)
                self.wait(minutes=1)
                self.sonarr.event(3, 101, "Example.Show.S01.1080p.WEB-GRP", nzo, importedPath="/library/example.mkv")
                self.hours(self.sonarr, nzo)

    def test_an_unknown_message(self):
        for text in LEAVE_ALONE:
            with self.subTest(text=text):
                self.move_in()
                self.radarr.finish(self.radarr.grab(self.radarr.add(1), B))
                nzo = self.refused(self.radarr, 2, text=text)
                mixed = self.refused(self.radarr, 3)
                self.radarr.records(mixed)[0]["statusMessages"].append({"title": "b.mkv", "messages": [text]})
                self.passes(75)
                self.untouched(self.radarr, nzo)
                self.untouched(self.radarr, mixed)
                self.assertEqual(self.rows(), [])

    def test_refused_but_there_is_no_file(self):
        for app, arr in self.every_app():
            nzo = self.refused(arr)
            arr.delete_file(arr.records(nzo)[0]["movieId" if arr.film else "episodeId"])
            self.hours(arr, nzo)

    def test_a_refused_pack_with_one_episode_nobody_has(self):
        for missing in (101, 103, 105):
            with self.subTest(missing=missing):
                self.move_in()
                nzo = self.refused(self.sonarr, 1, episodes=5)
                self.sonarr.things[missing]["hasFile"] = False
                self.hours(self.sonarr, nzo)

    def test_states_in_which_something_happens_already(self):
        for state in ("importing", "imported", "failedPending", "failed", "ignored"):
            for app, arr in self.every_app():
                nzo = self.repeat(arr)
                arr.set(nzo, trackedDownloadState=state)
                self.passes(15)
                self.untouched(arr, nzo)
                self.assertEqual({World.kind(c) for c in self.world.calls}, {"queue"})

    def test_records_without_a_download(self):
        for app, arr in self.every_app():
            nzo = self.repeat(arr)
            del arr.records(nzo)[0]["downloadId"]
            self.passes(15)
            self.assertEqual((len(arr.queue), self.rows()), (1, []))
            self.assertEqual({World.kind(c) for c in self.world.calls}, {"queue"})


class EffortTests(GuardCase):
    def test_an_empty_queue_costs_one_request_per_app(self):
        self.assertEqual(self.check(), 0)
        self.assertEqual([(c.service, World.kind(c)) for c in self.world.calls].count(("radarr", "queue")), 1)
        self.assertEqual(len(self.world.calls), 2)

    def test_an_app_that_is_not_set_up(self):
        for app, arr in self.every_app():
            other = {"radarr": "sonarr", "sonarr": "radarr"}[app]
            nzo = self.repeat(arr)
            with patch.object(ma, f"{other.upper()}_API_KEY", ""):
                self.passes(1)
            self.once(arr, nzo)
            self.assertEqual({c.service for c in self.world.calls}, {app})

    def test_a_download_is_looked_at_every_ten_minutes(self):
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, B)
            nzo = arr.grab(things, A)
            began = self.clock.ahead
            self.check()
            self.assertGreater(len(self.world.of("events", app)), 0)
            self.world.calls.clear()
            self.wait(seconds=45)
            self.passes(8)                              # 8:45 since the first look
            self.assertEqual({World.kind(c) for c in self.world.calls}, {"queue"})
            other = arr.add(2)
            self.had(arr, other, A, hours=0)
            new = arr.grab(other, A)                    # a new one does not wait for the others
            self.check()
            self.assertEqual(arr.removed, [new])
            self.had(arr, things, A, hours=0)           # and by now the first one has become a repeat
            self.passes(4)
            self.assertLessEqual(self.clock.ahead - began, 13 * 60)
            self.assertEqual(arr.removed, [new, nzo])

    def test_the_time_of_the_last_look_is_no_secret_of_the_database(self):
        """The poll is a new process each time: it has to look at everything again."""
        self.repeat(self.radarr)
        with self.world.failing("title", Answer(500, {})):
            self.check(tolerate=True)
        self.assertEqual(self.radarr.removed, [])
        self.restart()
        self.check()
        self.assertEqual(len(self.radarr.removed), 1)


# ============================================================ refused downloads
class RefusedTests(GuardCase):
    def test_it_goes_after_an_hour(self):
        for app, arr in self.every_app():
            for text, state in itertools.product(refusals(app), ("importPending", "importBlocked")):
                with self.subTest(text=text, state=state):
                    self.move_in()
                    arr = self.world.arr[app]
                    nzo = self.refused(arr, 7, text=text, state=state)
                    seen = db.iso()
                    self.check()
                    row = self.row(nzo)
                    self.assertEqual((row["app"], row["reason"], row["detail"], row["first_seen"], row["removed_at"],
                                      row["dry"]), (app, "refused", text, seen, None, 0))
                    self.wait(minutes=54)
                    self.check()
                    self.assertEqual((self.row(nzo)["first_seen"], self.row(nzo)["last_seen"]), (seen, db.iso()))
                    self.wait(minutes=5, seconds=30)     # 59:30
                    self.check()
                    self.untouched(arr, nzo)
                    self.wait(minutes=1)                 # 60:30, the next look would be at 64 minutes
                    self.assertEqual(self.check(), 1)
                    row = self.once(arr, nzo)
                    self.assertEqual((row["reason"], row["first_seen"], row["removed_at"], row["detail"]),
                                     ("refused", seen, db.iso(), text))
                    self.assertEqual((row["release"], row["indexer"], row["size_bytes"], row["arr_id"]),
                                     (C, "Indexer A", 60_000_000_000, 7))
                    self.assertEqual([e["sourceTitle"] for e in arr.blocklist], [C])

    def test_with_a_summary_and_a_sample(self):
        for app, arr in self.every_app():
            nzo = self.refused(arr, state="importBlocked")
            file = arr.records(nzo)[0]["statusMessages"][0]
            arr.set(nzo, statusMessages=[SUMMARY, file, {"title": "example.sample.mkv", "messages": ["Sample"]}])
            self.passes(62)
            self.once(arr, nzo)

    def test_refused_and_a_repeat_at_once(self):
        """Whatever it is called, it goes once."""
        for app, arr in self.every_app():
            nzo = self.repeat(arr)
            arr.refuse(nzo, {"title": f"{A}.mkv", "messages": [refusals(app)[2]]})
            self.passes(75)
            self.once(arr, nzo)

    def test_a_pack(self):
        nzo = self.refused(self.sonarr, 1, episodes=5, state="importBlocked")
        self.passes(62)
        row = self.once(self.sonarr, nzo)
        self.assertEqual(sorted(json.loads(row["episode_ids"])), [101, 102, 103, 104, 105])
        self.assertEqual(len(self.world.of("delete")), 1)

    def test_a_restart_does_not_start_the_hour_again(self):
        """The poll and the loop share it too: it is in the table."""
        nzo = self.refused(self.radarr)
        self.passes(40)
        self.restart()
        self.passes(18)
        self.untouched(self.radarr, nzo)
        self.passes(4)
        self.once(self.radarr, nzo)

    def test_the_refusal_goes_away_and_comes_back(self):
        for app, arr in self.every_app():
            nzo = self.refused(arr)
            rows = arr.records(nzo)[0]["statusMessages"]
            self.passes(30)
            self.assertEqual(len(self.rows()), 1)
            arr.refuse(nzo, {"title": "b.mkv", "messages": [LEAVE_ALONE[1]]})
            self.passes(12)
            self.assertEqual(self.rows(), [])
            arr.refuse(nzo, *rows)
            self.passes(50)                              # 92 minutes since the first refusal
            self.untouched(arr, nzo)
            self.passes(23)
            self.once(arr, nzo)

    def test_the_file_goes_away_meanwhile(self):
        """Then it is about to be imported by itself."""
        for app, arr in self.every_app():
            nzo = self.refused(arr)
            self.passes(55)
            arr.delete_file(arr.records(nzo)[0]["movieId" if arr.film else "episodeId"])
            self.passes(60)
            self.untouched(arr, nzo)
            self.assertEqual(self.rows(), [])

    def test_somebody_took_it_meanwhile(self):
        nzo = self.refused(self.radarr)
        self.passes(30)
        self.radarr.finish(nzo)
        self.passes(60)
        self.assertEqual((self.radarr.removed, self.world.of("delete")), ([], []))
        self.assertEqual([r for r in self.rows() if r["removed_at"]], [])

    def test_an_outage_is_no_end_of_the_refusal(self):
        """Unknown is not "no file" and not "no longer refused": the hour goes on."""
        for kind in ("queue", "grab", "title"):
            for bad in BAD_ANSWERS:
                for app, arr in self.every_app():
                    nzo = self.refused(arr)
                    self.passes(5)
                    with self.world.failing(kind, bad):
                        self.passes(40, tolerate=True)
                    self.untouched(arr, nzo)
                    self.passes(12)
                    self.untouched(arr, nzo)
                    self.passes(5)                       # 62 minutes since the first look
                    self.once(arr, nzo)


# ============================================================ right before the removal
class SecondLookTests(GuardCase):
    def test_the_file_is_deleted_meanwhile(self):
        for app, arr in self.every_app():
            nzo = self.repeat(arr, 1, 1 if arr.film else 3)
            looks = []

            def delete(call):
                looks.append(World.kind(call) == "queue")
                if sum(looks) == 2 and looks[-1]:        # right before the queue is read again
                    arr.delete_file(next(iter(arr.things)))
            self.world.before = delete
            self.check()
            self.world.before = None
            self.untouched(arr, nzo)

    """A pass can take half a minute, and the queue was read at its start."""

    def due(self, arr, what):
        """A download that the next pass would remove."""
        if what == "repeat":
            return self.repeat(arr)
        nzo = self.refused(arr)
        self.check()
        self.wait(minutes=61)
        return nzo

    def meanwhile(self, arr, change):
        """`change` happens right before the pass reads the queue of this app again."""
        asked = []

        def before(call):
            if World.kind(call) == "queue" and self.world.arr[call.service] is arr:
                asked.append(call)
                if len(asked) == 2:
                    self.world.before = None
                    change()
        self.world.before = before

    def test_the_import_has_begun(self):
        for what in ("repeat", "refused"):
            for app, arr in self.every_app():
                nzo = self.due(arr, what)
                self.meanwhile(arr, lambda: arr.set(nzo, trackedDownloadState="importing", trackedDownloadStatus="ok"))
                self.check()
                self.assertIsNone(self.world.before)
                self.untouched(arr, nzo)

    def test_the_refusal_is_gone(self):
        for app, arr in self.every_app():
            nzo = self.due(arr, "refused")
            self.meanwhile(arr, lambda: arr.refuse(nzo, {"title": "x", "messages": [LEAVE_ALONE[6]]}))
            self.check()
            self.assertIsNone(self.world.before)
            self.untouched(arr, nzo)

    def test_the_queue_can_not_be_read_a_second_time(self):
        for what in ("repeat", "refused"):
            for bad in BAD_ANSWERS:
                for app, arr in self.every_app():
                    nzo = self.due(arr, what)
                    asked = []

                    def second(call, ask):
                        asked.append(call)
                        return ask() if len(asked) == 1 else bad

                    with self.world.failing("queue", second, app=app):
                        self.check(tolerate=True)
                    self.assertGreater(len(asked), 1)
                    self.untouched(arr, nzo)
                    self.assertFalse([r for r in self.rows() if r["removed_at"]])
                    self.passes(12)
                    self.once(arr, nzo)

    def test_it_is_gone_by_then(self):
        """Before the second look, and between that and the DELETE: 404 is no trouble."""
        for what in ("repeat", "refused"):
            for app, arr in self.every_app():
                self.due(arr, what)
                self.meanwhile(arr, arr.queue.clear)
                self.check()
                self.assertIsNone(self.world.before)
                self.passes(30)
                self.assertEqual(arr.removed, [])

                self.move_in()
                arr = self.world.arr[app]
                self.due(arr, what)

                def quicker(call):
                    if World.kind(call) == "delete":
                        arr.queue.clear()
                self.world.before = quicker
                self.passes(30)
                self.assertEqual((arr.removed, len(self.world.of("delete"))), ([], 1))


# ============================================================ the brake
class BrakeTests(GuardCase):
    def test_a_clock_that_was_ahead_when_it_went_on(self):
        self.repeat(self.radarr, 1)
        self.passes(1)
        db.set_state(self.conn, queue_guard.STOPPED_KEY, {"at": db.iso(), "count": 5})
        self.wait(days=400)
        self.assertTrue(queue_guard.resume(self.conn))
        self.wait(days=-400)
        for number in range(2, 12):
            self.repeat(self.radarr, number)
        self.passes(5)
        self.assertEqual(len(self.radarr.removed), 1 + queue_guard.LIMIT)  # the first one is two days old by then

    def test_removals_of_a_clock_that_was_ahead(self):
        self.wait(days=400)
        self.queue_up(5)
        self.passes(1)
        self.assertEqual(len(self.radarr.removed), 5)
        self.wait(days=-399)
        self.queue_up(3, first=20)
        self.passes(5)
        self.assertEqual((len(self.radarr.removed), queue_guard.stopped(self.conn)), (8, None))
        self.assertEqual(self.alerts, [])

    def test_open_removals_from_before_it_went_on_do_not_count(self):
        """Asked for, but never proven: Radarr said 404 and the downloads are gone."""
        for left in (3, 5):                              # each repeat takes five hours to build
            with self.subTest(left):
                self.move_in()
                self.queue_up(left)
                with self.world.failing("delete", Answer(404, {"message": "NotFound"})):
                    self.check()
                self.radarr.queue.clear()
                self.assertEqual(len(queue_guard._pending(self.conn, "radarr")), left)
                self.queue_up(6 - left, first=20)
                self.passes(1)
                self.assertEqual(len(self.radarr.removed), 5 - left)
                self.assertIsNotNone(queue_guard.stopped(self.conn), "they count until then")
                self.wait(minutes=1)
                queue_guard.resume(self.conn)
                self.wait(minutes=1)
                self.queue_up(4, first=40)               # and the one that was too many
                self.passes(5)
                self.assertEqual((len(self.radarr.removed), queue_guard.stopped(self.conn)), (10 - left, None))

    def queue_up(self, count, first=1, arr=None):
        return [self.repeat(arr or self.radarr, n) for n in range(first, first + count)]

    def test_the_sixth_is_not_done(self):
        gone = self.queue_up(7)
        self.assertEqual(self.check(), 5)
        self.assertEqual(len(self.radarr.removed), 5)
        self.assertLessEqual(set(self.radarr.removed), set(gone))
        note = db.get_state(self.conn, queue_guard.STOPPED_KEY)
        self.assertEqual(queue_guard.stopped(self.conn), note)
        self.assertEqual(note["at"], db.iso())
        self.assertIsInstance(note["count"], int)
        self.assertEqual(len(self.alerts), 1)
        self.assertEqual(self.passes(180), 0)
        self.restart()
        self.passes(180)
        self.assertEqual((len(self.radarr.removed), len(self.world.of("delete")), len(self.alerts)), (5, 5, 1))
        self.assertEqual(len([r for r in self.rows() if r["removed_at"]]), 5)

    def test_five_are_fine(self):
        self.queue_up(5)
        self.assertEqual(self.passes(30), 5)
        self.assertEqual((self.alerts, queue_guard.stopped(self.conn)), ([], None))

    def test_films_and_episodes_together(self):
        self.queue_up(3)
        self.queue_up(3, arr=self.sonarr)
        self.passes(30)
        self.assertEqual(len(self.radarr.removed) + len(self.sonarr.removed), 5)
        self.assertIsNotNone(queue_guard.stopped(self.conn))

    def test_refused_ones_count_too(self):
        for n in range(1, 7):
            self.refused(self.radarr, n)
        self.passes(90)
        self.assertEqual((len(self.radarr.removed), len(self.alerts)), (5, 1))
        self.assertIsNotNone(queue_guard.stopped(self.conn))

    def five_then(self, **later):
        self.queue_up(5)
        self.passes(1)
        self.assertEqual(len(self.radarr.removed), 5)
        self.wait(**later)
        self.repeat(self.radarr, 9)                      # takes five hours by itself
        self.passes(1)

    def test_the_day_counts_from_each_removal(self):
        self.five_then(hours=18)
        self.assertEqual(len(self.radarr.removed), 5)
        self.assertIsNotNone(queue_guard.stopped(self.conn))
        self.move_in()
        self.five_then(hours=20)
        self.assertEqual(len(self.radarr.removed), 6)
        self.assertIsNone(queue_guard.stopped(self.conn))

    def test_while_it_stands_it_only_looks(self):
        """Also on the next days, when the five no longer count."""
        self.queue_up(6)
        self.passes(1)
        left = self.radarr.queue[0]["downloadId"]
        for _ in range(3):
            self.wait(days=1)
            self.passes(15)
        self.assertEqual((len(self.radarr.removed), len(self.alerts)), (5, 1))
        self.assertTrue(self.radarr.records(left))
        self.assertEqual([r for r in self.rows(download_id=left) if r["removed_at"]], [])

    def test_resume(self):
        self.queue_up(7)
        self.passes(15)
        self.assertIs(queue_guard.resume(self.conn), True)
        self.assertIsNone(queue_guard.stopped(self.conn))
        self.assertIsNone(db.get_state(self.conn, queue_guard.STOPPED_KEY))
        self.wait(minutes=1)
        self.passes(12)
        self.assertEqual((len(self.radarr.removed), self.radarr.queue), (7, []))
        self.assertIsNone(queue_guard.stopped(self.conn))
        self.queue_up(4, first=20)                       # 2 + 3 within a day are fine, the sixth is not
        self.passes(15)
        self.assertEqual(len(self.radarr.removed), 10)
        self.assertIsNotNone(queue_guard.stopped(self.conn))
        self.assertEqual(len(self.alerts), 2)            # a new stop is news again

    def test_resume_without_a_reason(self):
        self.assertIs(queue_guard.resume(self.conn), False)
        self.queue_up(5)
        self.passes(1)
        self.assertIs(queue_guard.resume(self.conn), False)


class LoopAlertTests(GuardCase):
    """The same title three times within a day: something keeps grabbing it."""

    def again(self, times, arr, things, wait=1):
        for n in range(times):
            arr.grab(things, A, f"Indexer {n}")
            self.passes(1)
            self.wait(hours=wait)

    def noted(self):
        return [key for key, in self.conn.execute("SELECT key FROM app_state") if key.startswith("alert:queue-guard-loop")]

    def test_three_times(self):
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, A)
            self.again(2, arr, things)
            self.assertEqual((self.alerts, self.noted()), ([], []))
            self.again(1, arr, things)
            self.assertEqual((len(self.alerts), len(self.noted())), (1, 1))
            self.again(1, arr, things)
            self.assertEqual((len(arr.removed), len(self.alerts)), (4, 1))

    def test_not_within_a_day(self):
        things = self.radarr.add(1)
        self.had(self.radarr, things, A)
        self.again(4, self.radarr, things, wait=13)
        self.assertEqual((len(self.radarr.removed), self.alerts), (4, []))

    def test_different_titles(self):
        """Also a film and a show with the same number."""
        for arr in (self.radarr, self.sonarr):
            things = arr.add(1)
            self.had(arr, things, A, hours=0)
            self.again(2, arr, things)
        self.assertEqual((len(self.radarr.removed), len(self.sonarr.removed), self.alerts), (2, 2, []))
        self.move_in()
        for n in range(1, 5):
            self.repeat(self.radarr, n)
        self.passes(1)
        self.assertEqual((len(self.radarr.removed), self.alerts), (4, []))


# ============================================================ when something goes wrong
class TroubleTests(GuardCase):
    def test_an_answer_that_can_not_be_used(self):
        for kind in ("queue", "grab", "events", "title"):
            for bad in BAD_ANSWERS:
                for app, arr in self.every_app():
                    nzo = self.repeat(arr)
                    with self.world.failing(kind, bad) as rule:
                        self.passes(25, tolerate=True)
                    self.assertGreater(rule["used"], 0)
                    self.untouched(arr, nzo)
                    self.assertFalse([r for r in self.rows() if r["removed_at"]])
                    self.passes(12)
                    self.once(arr, nzo)

    def test_half_an_answer(self):
        """A queue with less than it announces, a grab without a name, a title that says nothing about files."""
        def half(call, ask):
            data = ask().json()
            return Answer(200, {**data, "totalRecords": data["totalRecords"] + 3})

        def nameless(call, ask):
            data = ask().json()
            for record in data["records"]:
                del record["sourceTitle"]
            return Answer(200, data)

        def silent(call, ask):
            data = ask().json()
            for entry in data if isinstance(data, list) else [data]:
                entry.pop("hasFile", None)
            return Answer(200, data)

        for kind, answer in (("queue", half), ("grab", nameless), ("title", silent)):
            for app, arr in self.every_app():
                nzo, other = self.repeat(arr, 1), self.refused(arr, 2)
                with self.world.failing(kind, answer):
                    self.passes(80, tolerate=True)
                self.untouched(arr, nzo)
                self.untouched(arr, other)

    def test_one_episode_of_a_pack_can_not_be_read(self):
        for kind in ("events", "title"):
            for hidden in (101, 102, 103):
                with self.subTest(kind=kind, hidden=hidden):
                    self.move_in()
                    nzo = self.repeat(self.sonarr, 1, episodes=3)

                    def one(call, ask):
                        if call.query.get("episodeId") == str(hidden) or call.path.endswith(f"/episode/{hidden}"):
                            return Answer(500, {})
                        answer = ask()
                        if isinstance(answer.json(), list):
                            return Answer(200, [e for e in answer.json() if e["id"] != hidden])
                        return answer

                    with self.world.failing(kind, one):
                        self.passes(25, tolerate=True)
                    self.untouched(self.sonarr, nzo)
                    self.passes(12)
                    self.once(self.sonarr, nzo)

    def test_one_app_is_away(self):
        for app, arr in self.every_app():
            other = {"radarr": "sonarr", "sonarr": "radarr"}[app]
            nzo, waits = self.repeat(arr), self.repeat(self.world.arr[other])
            with contextlib.ExitStack() as stack:
                for kind in ("queue", "grab", "events", "title"):
                    stack.enter_context(self.world.failing(kind, fixes.DOWN, app=other))
                self.passes(5, tolerate=True)
                self.once(arr, nzo)
            self.assertTrue(self.world.arr[other].records(waits))
            self.passes(12)
            self.assertEqual(self.world.arr[other].removed, [waits])

    def test_one_title_that_can_not_be_read_does_not_hold_up_the_others(self):
        for app, arr in self.every_app():
            bad, good = self.repeat(arr, 1), self.repeat(arr, 2)
            first = "1" if arr.film else "101"

            def one(call, ask):
                mine = first in (call.query.get(name) for name in ("movieId", "movieIds", "episodeId"))
                return Answer(500, {}) if mine else ask()

            with self.world.failing("events", one):
                self.passes(25, tolerate=True)
            self.assertEqual(arr.removed, [good])
            self.assertTrue(arr.records(bad))

    def test_the_removal_fails(self):
        for bad in (Answer(500, {}), Answer(401, {}), BAD_ANSWERS[-1], requests.exceptions.ReadTimeout("slow")):
            for app, arr in self.every_app():
                nzo = self.repeat(arr)
                with self.world.failing("delete", bad):
                    self.passes(5, tolerate=True)
                self.assertIsNone(self.row(nzo)["removed_at"])
                self.passes(12)
                self.once(arr, nzo)

    def test_the_answer_to_the_removal_is_lost(self):
        """It was done, but nobody told us."""
        def lost(call, ask):
            ask()
            return requests.exceptions.ReadTimeout("read timeout=10")

        for app, arr in self.every_app():
            nzo = self.repeat(arr)
            with self.world.failing("delete", lost):
                self.check(tolerate=True)
            self.passes(25)
            self.once(arr, nzo)
            self.assertEqual(len(arr.blocklist), 1)

    def test_a_removal_that_failed_while_the_queue_looks_empty(self):
        """Radarr and Sonarr show no downloads while they can not reach SABnzbd, and right after a start."""
        for bad in (Answer(500, {}), Answer(404, {"message": "NotFound"}), requests.exceptions.ConnectionError()):
            for app, arr in self.every_app():
                nzo = self.repeat(arr)
                with self.world.failing("delete", bad):
                    self.check(tolerate=True)
                hidden, arr.queue = arr.queue, []
                self.passes(3)
                self.assertEqual((arr.removed, self.rows()[0]["removed_at"]), ([], None))
                arr.queue = hidden
                self.passes(3)
                self.once(arr, nzo)
                self.assertEqual(len(arr.blocklist), 1)

    def test_a_removal_that_failed_and_a_download_that_never_comes_back(self):
        for app, arr in self.every_app():
            self.repeat(arr)
            with self.world.failing("delete", Answer(500, {})):
                self.check(tolerate=True)
            arr.queue = []
            self.passes(5)
            self.assertEqual(len(self.rows()), 1)
            self.wait(hours=25)
            self.passes(2)
            self.assertEqual((self.rows(), queue_guard._pending(self.conn)), ([], {}))

    def test_a_removal_without_an_answer_that_stays_listed_as_failed(self):
        def lost(call, ask):
            ask()
            return Answer(500, {})

        for proven in (True, False):
            for app, arr in self.every_app():
                nzo = self.repeat(arr)
                record = copy(arr.records(nzo)[0])
                with self.world.failing("delete", lost if proven else Answer(500, {})):
                    self.check(tolerate=True)
                record["trackedDownloadState"] = "failed"
                arr.queue = [record]
                self.passes(3)
                self.assertEqual(bool(self.rows()[0]["removed_at"]), proven)
                self.assertEqual(bool(queue_guard._pending(self.conn)), not proven)
                self.wait(hours=25)
                self.passes(1)
                self.assertEqual(queue_guard._pending(self.conn), {})

    def scenes(self):
        """(name, how to get to the pass that removes something)"""
        def repeat(arr):
            return self.repeat(arr, 1, 1 if arr.film else 3)

        def refused(arr):
            nzo = self.refused(arr, 1, 1 if arr.film else 3)
            self.check()
            self.wait(minutes=61)
            return nzo

        return ("repeat", repeat), ("refused", refused)

    def requests_of(self, app, prepare):
        """How many requests the removing pass takes when all is well."""
        self.move_in()
        prepare(self.world.arr[app])
        self.world.calls.clear()
        self.assertEqual(self.check(), 1)
        return len(self.world.calls)

    def test_the_time_limit_runs_out(self):
        for name, prepare in self.scenes():
            for app in APPS:
                for n in range(1, self.requests_of(app, prepare) + 1):
                    with self.subTest(what=name, app=app, request=n):
                        self.move_in()
                        arr = self.world.arr[app]
                        nzo = prepare(arr)
                        self.world.calls.clear()

                        def slow(call):
                            if len(self.world.calls) == n:
                                self.wait(seconds=31)
                        self.world.before = slow
                        self.check(tolerate=True)
                        self.assertEqual(len(self.world.calls), n)  # nothing more once the time is up
                        self.world.before = None
                        self.passes(25)
                        self.once(arr, nzo)

    def test_the_process_ends_at_any_moment(self):
        """Before the service sees a request, and after it did it but before the answer."""
        for name, prepare in self.scenes():
            for app in APPS:
                for n in range(1, self.requests_of(app, prepare) + 1):
                    for moment in ("before", "after"):
                        with self.subTest(what=name, app=app, request=n, moment=moment):
                            self.move_in()
                            arr = self.world.arr[app]
                            nzo = prepare(arr)
                            self.world.calls.clear()

                            def killed(call):
                                if len(self.world.calls) == n:
                                    raise Killed
                            setattr(self.world, moment, killed)
                            with self.assertRaises(Killed):
                                self.check()
                            done = list(arr.removed)
                            self.restart()
                            self.passes(25)
                            self.assertEqual((arr.removed, arr.queue, len(arr.blocklist)), ([nzo], [], 1))
                            if name == "repeat" or not done:
                                self.once(arr, nzo)

    def test_the_row_is_there_before_the_request(self):
        for name, prepare in self.scenes():
            for app, arr in self.every_app():
                nzo, seen = prepare(arr), []

                def look(call):
                    if World.kind(call) == "delete":
                        with contextlib.closing(sqlite3.connect(self.path)) as conn:
                            seen.extend(conn.execute("SELECT app, download_id, reason, dry, removed_at FROM queue_guard"))
                self.world.before = look
                self.check()
                self.assertEqual(seen, [(app, nzo, name, 0, None)])

    def test_two_processes_at_once(self):
        """The poll and the loop, at every moment of the pass."""
        for name, prepare in self.scenes():
            for app in APPS:
                for n in range(1, self.requests_of(app, prepare) + 1):
                    with self.subTest(what=name, app=app, request=n):
                        self.move_in()
                        arr = self.world.arr[app]
                        nzo = prepare(arr)
                        other, found = self.another_process(), []
                        self.world.calls.clear()

                        def both(call):
                            if len(self.world.calls) == n and not found:
                                conn = db.connect(busy_ms=100)
                                try:
                                    found.append(other.check(conn, ma))
                                finally:
                                    conn.close()
                                self.assertEqual(len(self.world.calls), n, "the second one asked for something")
                        self.world.before = both
                        self.assertEqual(self.check(), 1)
                        self.assertEqual(found, [0])
                        self.once(arr, nzo)
                        self.world.before = None
                        self.assertEqual(other.check(self.conn, ma), 0)  # and later it finds nothing left
                        self.once(arr, nzo)

    def test_the_container_stops(self):
        self.repeat(self.radarr, 1)
        self.repeat(self.radarr, 2)
        self.repeat(self.sonarr, 1)
        self.stop.set()
        self.check()
        self.assertEqual(self.world.of("delete"), [])
        self.stop.clear()

        def stop(call):
            if World.kind(call) == "delete":
                self.stop.set()
        self.world.before = stop
        self.passes(12)
        self.assertEqual((len(self.radarr.removed), self.sonarr.removed), (1, []))
        self.assertEqual(len([r for r in self.rows() if r["removed_at"]]), 1)


# ============================================================ taking the block back
class BlockTests(GuardCase):
    def removed(self, arr, number=1, episodes=1):
        """A repeat that the guard removed. Returns the things."""
        nzo = self.repeat(arr, number, episodes)
        self.passes(1)
        self.assertIn(nzo, arr.removed)
        return [i for i, t in arr.things.items() if number in (t.get("seriesId"), i)]

    def released(self):
        return [r["released_at"] for r in self.rows()]

    def test_a_title_without_a_file_may_have_it_again(self):
        for app, arr in self.every_app():
            things = self.removed(arr, 1, 1 if arr.film else 3)
            self.housekeep()
            self.assertEqual((len(arr.blocklist), self.released()), (1, [None]))
            for thing in things:
                arr.delete_file(thing)
            self.wait(hours=25)
            self.housekeep()
            self.assertEqual((arr.blocklist, self.released()), ([], [db.iso()]))
            again = arr.rss(things, A, [("Indexer A", 1)])
            self.assertIsNotNone(again)
            self.passes(30)
            self.assertTrue(arr.records(again))
            self.world.calls.clear()
            self.wait(hours=25)
            self.housekeep()
            self.assertEqual(self.world.of("unblock"), [])  # once is enough

    def test_once_a_day(self):
        self.removed(self.radarr)
        self.housekeep()
        self.radarr.delete_file(1)
        self.world.calls.clear()
        self.wait(hours=20)
        self.housekeep(answer="not due")
        self.assertEqual((self.world.calls, len(self.radarr.blocklist)), ([], 1))

    def test_both_indexers(self):
        for app, arr in self.every_app():
            FakeTests.loop_of_six(self, arr)
            self.assertEqual(len(arr.blocklist), 2)
            arr.delete_file(next(iter(arr.things)))
            self.housekeep()
            self.assertEqual((arr.blocklist, self.released()), ([], [db.iso()] * 2))

    def test_a_block_that_a_person_made_afterwards_stays(self):
        for app, arr in self.every_app():
            things = self.removed(arr)
            arr.delete_file(things[0])
            self.housekeep()
            self.assertEqual(arr.blocklist, [])
            arr.block(things, A)
            self.wait(hours=25)
            self.housekeep()
            self.assertEqual(len(arr.blocklist), 1)

    def test_what_somebody_else_blocked_stays(self):
        for app, arr in self.every_app():
            things = self.removed(arr)
            other = arr.add(2)                           # has no file either
            arr.block(things, B)
            arr.block(other, A)
            arr.delete_file(things[0])
            self.housekeep()
            self.assertEqual([(e["movieId" if arr.film else "seriesId"], e["sourceTitle"]) for e in arr.blocklist],
                             [(1, B), (2, A)])

    def test_rows_that_are_no_removals(self):
        """Waiting ones and the ones of a dry run never blocked anything."""
        self.set("dry-run")
        dry = self.repeat(self.radarr, 1)
        self.passes(1)
        self.set()
        self.radarr.queue.clear()
        waiting = self.refused(self.radarr, 2)
        self.passes(5)
        self.assertEqual({(r["download_id"], r["removed_at"]) for r in self.rows()}, {(dry, None), (waiting, None)})
        self.radarr.block([1], A)                        # somebody blocked the same ones by hand
        self.radarr.block([2], C)
        self.radarr.queue.clear()
        for thing in (1, 2):
            self.radarr.delete_file(thing)
        self.housekeep()
        self.assertEqual(len(self.radarr.blocklist), 2)

    def test_unknown_is_not_without_a_file(self):
        for kind in ("title", "blocklist", "unblock"):
            # A DELETE with any answer below 400 was done, whatever it says.
            for bad in BAD_ANSWERS if kind != "unblock" else BAD_ANSWERS[:2] + BAD_ANSWERS[4:]:
                for app, arr in self.every_app():
                    things = self.removed(arr)
                    arr.delete_file(things[0])
                    with self.world.failing(kind, bad) as rule:
                        self.housekeep(answer=None)
                    self.assertGreater(rule["used"], 0)
                    self.assertEqual((len(arr.blocklist), self.released()), (1, [None]))
                    self.wait(hours=25)
                    self.housekeep()
                    self.assertEqual((arr.blocklist, self.released()), ([], [db.iso()]))

    def test_an_answer_without_the_word_file(self):
        for app, arr in self.every_app():
            self.removed(arr)
            with self.world.failing("title", Answer(200, {"message": "x"})):
                self.housekeep(answer=None)
            self.assertEqual((len(arr.blocklist), self.released()), (1, [None]))

    def test_a_title_that_is_gone_does_not_hold_up_the_others(self):
        for app, arr in self.every_app():
            self.removed(arr, 1)
            things = self.removed(arr, 2)
            for thing in [i for i, t in arr.things.items() if 1 in (t.get("seriesId"), i)]:
                del arr.things[thing]
            arr.shows.pop(1, None)
            arr.blocklist = [e for e in arr.blocklist if e["movieId" if arr.film else "seriesId"] != 1]
            arr.delete_file(things[0])
            self.housekeep(answer=None)
            self.assertEqual(arr.blocklist, [])
            self.assertIsNotNone(self.rows(arr_id=2)[0]["released_at"])

    def test_the_entry_is_gone_already(self):
        for app, arr in self.every_app():
            things = self.removed(arr)
            arr.delete_file(things[0])

            def quicker(call):
                if World.kind(call) == "unblock":
                    arr.blocklist.clear()
            self.world.before = quicker
            self.housekeep()

    def test_a_dry_run_changes_nothing(self):
        self.removed(self.radarr)
        self.radarr.delete_file(1)
        self.set("on", dry_run=True)
        before = self.rows()
        self.housekeep(answer=None)
        self.assertEqual((len(self.radarr.blocklist), self.rows()), (1, before))
        self.assertEqual(self.world.of("unblock"), [])


    def test_a_heart_or_a_star_after_the_removal(self):
        for mark in (self.heart, self.star):
            for app, arr in self.every_app():
                things = arr.add(1)
                self.had(arr, things, A, B)
                first = arr.grab(things, A)
                self.passes(1)
                self.once(arr, first)
                self.housekeep()
                self.assertEqual(self.released(), [None])
                self.wait(hours=25)
                mark(arr, things[0])
                self.wait(minutes=5)
                self.housekeep()
                self.assertEqual((arr.blocklist, self.released()), ([], [db.iso()]))
                again = arr.rss(things, A, [("Indexer A", 1)])
                self.passes(15)
                self.assertTrue(arr.records(again))

    def test_a_heart_does_not_bring_back_the_file_that_is_there(self):
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, A)
            nzo = arr.grab(things, A)
            self.passes(1)
            self.once(arr, nzo)
            self.wait(hours=1)
            self.heart(arr, things[0])
            self.housekeep()
            self.assertEqual((len(arr.blocklist), self.released()), (1, [None]))

    def test_the_release_became_the_file_since(self):
        for searched in (True, False):
            for app, arr in self.every_app():
                if searched and not arr.film:
                    continue
                things = arr.add(1, 1 if arr.film else 3)
                self.had(arr, things, A, B)
                nzo = arr.grab(things, A)
                self.passes(1)
                self.once(arr, nzo)
                arr.finish(arr.grab(things, A, source="InteractiveSearch"))  # somebody picks it by hand
                self.wait(hours=1)
                self.heart(arr, things[0])
                if searched:
                    queue_guard.before_search(self.conn, ma, 1, wanted=True)
                else:
                    self.housekeep()
                self.assertEqual((len(arr.blocklist), self.released()), (1, [None]))

    def test_the_file_that_was_there_has_been_replaced_since(self):
        """What counts for a heart is the release that is the file now."""
        for searched in (True, False):
            for app, arr in self.every_app():
                if searched and not arr.film:
                    continue
                things = arr.add(1, 1 if arr.film else 3)
                self.had(arr, things, A)
                nzo = arr.grab(things, A)
                self.passes(1)
                self.once(arr, nzo)
                self.had(arr, things, B)
                if searched:
                    queue_guard.before_search(self.conn, ma, 1, wanted=True)
                else:
                    self.heart(arr, things[0])
                    with self.world.failing("events", Answer(500, {})):
                        self.housekeep()
                    self.assertEqual(self.released(), [None], "unknown is not replaced")
                    self.wait(hours=25)
                    self.housekeep()
                self.assertEqual((arr.blocklist, self.released()), ([], [db.iso()]))
                again = arr.rss(things, A, [("Indexer A", 1)])
                self.passes(15)
                self.assertTrue(arr.records(again) if not searched else True)

    def test_before_the_search_for_a_better_copy(self):
        for wanted in (True, False):                     # the heart is new, or its search is repeated
            for app, arr in self.every_app():
                if not arr.film:
                    continue
                nzo = self.refused(arr)
                self.passes(90)
                self.once(arr, nzo)
                queue_guard.before_search(self.conn, ma, 1)
                self.assertEqual(self.released(), [None], "there is no heart")
                if not wanted:
                    self.wait(minutes=5)
                    self.heart(arr, 1)
                queue_guard.before_search(self.conn, ma, 1, wanted=wanted)
                self.assertEqual((arr.blocklist, self.released()), ([], [db.iso()]))

    def test_trouble_with_the_blocks_never_stops_the_search(self):
        self.removed(self.radarr)
        for bad in BAD_ANSWERS:
            with self.world.failing("blocklist", bad):
                queue_guard.before_search(self.conn, ma, 1, wanted=True)
        self.assertEqual(self.released(), [None])

    def test_a_block_that_a_person_made_while_ours_stands(self):
        for app, arr in self.every_app():
            things = self.removed(arr)
            self.wait(days=3)
            arr.block(things, A)                         # "mark as failed", the same words as ours
            arr.block(things, A, "Indexer B")
            theirs = [e["id"] for e in arr.blocklist[1:]]
            arr.delete_file(things[0])
            self.housekeep()
            self.assertEqual([e["id"] for e in arr.blocklist], theirs)

    def test_given_back_after_it_was_switched_off(self):
        for value, left in (("off", 0), ("dry-run", 1)):
            for app, arr in self.every_app():
                things = self.removed(arr)
                self.set(value)
                arr.delete_file(things[0])
                self.housekeep()
                self.assertEqual(len(arr.blocklist), left, value)
                self.set()


class PruneTests(GuardCase):
    def test_after_ninety_days(self):
        """Only then nobody has to know any more that the block was ours."""
        self.repeat(self.radarr)
        self.passes(1)
        self.wait(days=200)
        self.housekeep()
        self.assertEqual((len(self.rows()), len(self.radarr.blocklist)), (1, 1))
        self.radarr.delete_file(1)
        self.wait(days=2)
        self.housekeep()
        self.assertEqual(self.radarr.blocklist, [])
        self.wait(days=2)
        self.housekeep()
        self.assertEqual(self.rows(), [])

    def test_a_waiting_row_that_nobody_sees_any_more(self):
        nzo = self.refused(self.radarr)
        self.passes(30)
        self.radarr.finish(nzo)
        self.wait(hours=26)
        self.passes(2)
        self.housekeep()
        self.assertEqual(self.rows(), [])

    def test_a_removal_is_kept(self):
        """It has no download any more either, but the page and the brake need it."""
        self.repeat(self.radarr)
        self.passes(1)
        self.wait(hours=26)
        self.passes(2)
        self.housekeep()
        self.assertEqual(len(self.rows()), 1)


# ============================================================ replay and the commands
class ReplayTests(GuardCase):
    def replay(self):
        said = []
        before = self.dump()
        found = queue_guard.replay(ma, out=lambda *args: said.append(" ".join(map(str, args))))
        self.assertEqual({c.method for c in self.world.calls}, {"GET"})
        self.assertEqual(self.dump(), before)
        self.assertEqual(self.world.of("queue"), [])
        return {app: found.get(app, 0) for app in APPS}, "\n".join(said)

    def test_the_loop_of_six(self):
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, *[A] * 6)
            self.had(arr, arr.add(2), A, B, C)
            found, text = self.replay()
            self.assertEqual(found, {**dict.fromkeys(APPS, 0), app: 5})
            self.assertRegex(text, r"\b5\b")

    def test_both_apps(self):
        self.had(self.radarr, self.radarr.add(1), A, A, B, A)
        self.had(self.sonarr, self.sonarr.add(1), A, A)
        self.assertEqual(self.replay()[0], {"radarr": 2, "sonarr": 1})

    def test_what_the_rule_allows(self):
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, A)
            arr.delete_file(things[0], "MissingFromDisk")
            self.wait(hours=1)
            self.had(arr, things, A)
            arr.finish(arr.grab(things, A, source="InteractiveSearch"))
            self.assertEqual(self.replay()[0], dict.fromkeys(APPS, 0))

    def test_a_pack_is_one_download(self):
        things = self.sonarr.add(1, 4)
        self.had(self.sonarr, things, A, A)
        self.assertEqual(self.replay()[0], {"radarr": 0, "sonarr": 1})
        self.move_in()
        things = self.sonarr.add(1, 4)
        self.had(self.sonarr, things[:3], A)
        self.had(self.sonarr, things, A)
        self.assertEqual(self.replay()[0], {"radarr": 0, "sonarr": 0})

    def test_a_long_history(self):
        """The first import and the last grab are not on the same page."""
        for app, arr in self.every_app():
            things = arr.add(1)
            self.had(arr, things, A)
            for n in range(230):
                self.had(arr, things, f"Example.Film.2027.Version.{n}-GRP", hours=1)
            self.had(arr, things, A)
            self.assertEqual(self.replay()[0], {**dict.fromkeys(APPS, 0), app: 1})
            pages = [c for c in self.world.of("events") if c.path == "/api/v3/history"]
            self.assertLessEqual({c.query["pageSize"] for c in pages}, {"200"})


class CommandTests(GuardCase):
    def run_it(self, *args):
        said = io.StringIO()
        with contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
            try:
                code = queue_guard.main(["queue_guard.py", *args])
            except SystemExit as e:
                code = e.code
        return code, said.getvalue()

    def test_resume(self):
        for n in range(1, 7):
            self.repeat(self.radarr, n)
        self.passes(1)
        self.assertIsNotNone(queue_guard.stopped(self.conn))
        for codes in ((0, None), (0, None, 1)):  # the second time there is nothing to do
            code, said = self.run_it("resume")
            self.assertTrue(said.strip())
            self.assertIsNone(queue_guard.stopped(self.conn))
            self.assertIn(code, codes)
        self.passes(12)
        self.assertEqual(len(self.radarr.removed), 6)

    def test_status_only_looks(self):
        nzo = self.refused(self.radarr)
        self.passes(5)
        before = self.dump()
        code, said = self.run_it("status")
        self.assertIn(code, (0, None))
        self.assertTrue(said.strip())
        self.assertEqual(self.dump(), before)
        self.untouched(self.radarr, nzo)

    def test_replay(self):
        self.had(self.radarr, self.radarr.add(1), A, A, A, A)
        code, said = self.run_it("replay")
        self.assertIn(code, (0, None))
        self.assertRegex(said, r"\b3\b")
        self.assertEqual({c.method for c in self.world.calls}, {"GET"})

    def test_a_word_it_does_not_know(self):
        before = self.dump()
        self.assertNotIn(self.run_it("remove-everything")[0], (0, None))
        self.assertEqual((self.world.calls, self.dump()), ([], before))


# ============================================================ the page
class PageTests(unittest.TestCase):
    NOW = datetime.now(timezone.utc)

    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = tmp.name
        self.page = None

    def open(self, **settings):
        context = container(self.folder, settings)
        self.page = context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)
        self.conn = db.connect()
        self.addCleanup(self.conn.close)

    def ago(self, **kwargs):
        return db.iso(self.NOW - timedelta(**kwargs))

    def add(self, name, reason="repeat", app="radarr", size=1_000_000_000, dry=0, seen=None, removed=None,
            detail="the same release as the file you have"):
        seen = seen or removed or self.ago(minutes=5)
        with self.conn:
            self.conn.execute(
                "INSERT INTO queue_guard (app, download_id, arr_id, title, release, indexer, size_bytes, reason, detail, "
                "first_seen, last_seen, dry, removed_at) VALUES (?, ?, 1, ?, ?, 'Indexer A', ?, ?, ?, ?, ?, ?, ?)",
                (app, f"nzo-{name}", f"Title {name}", f"Release.{name}-GRP", size, reason, detail, seen, seen, dry, removed))

    def get(self):
        code, data = self.page.ask("/api/queue")
        self.assertEqual(code, 200, data)
        return data

    def everything(self, data):
        """All values in an answer."""
        if isinstance(data, (dict, list)):
            return [x for value in (data.values() if isinstance(data, dict) else data) for x in self.everything(value)]
        return [data]

    def text(self, data):
        return " ".join(str(x) for x in self.everything(data))

    def lists_with(self, data, title):
        """The lists of entries in which this title is named."""
        found = []
        for value in data.values() if isinstance(data, dict) else data:
            if isinstance(value, list):
                found += [value] * (title in self.text(value))
            elif isinstance(value, dict):
                found += self.lists_with(value, title)
        return found

    def test_an_empty_database(self):
        self.open()
        data = self.get()
        self.assertEqual((data["mode"], data["stopped"]), ("off", None))

    def test_the_mode(self):
        for settings, want in (({"QUEUE_GUARD": "on"}, "on"), ({"QUEUE_GUARD": "dry-run"}, "dry-run"),
                               ({"QUEUE_GUARD": "on", "DRY_RUN": "true"}, "dry-run"), ({"DRY_RUN": "true"}, "off")):
            with self.subTest(settings=settings), container(self.folder, settings) as self.page:
                self.assertEqual(self.get()["mode"], want)

    def test_the_last_twenty_removals(self):
        self.open(QUEUE_GUARD="on")
        for n in range(25):
            self.add(f"R{n:02}", removed=self.ago(days=1, hours=n), size=1_000_000_000 + n)
        text = self.text(self.get())
        for n in range(25):
            (self.assertIn if n < 20 else self.assertNotIn)(f"Title R{n:02}", text)
        removals, = self.lists_with(self.get(), "Title R00")
        self.assertEqual(len(removals), 20)
        self.assertEqual([next(n for n in range(25) if f"Title R{n:02}" in self.text(e)) for e in removals], list(range(20)))
        first = self.text(removals[0])
        for part in ("Release.R00-GRP", "same release", self.ago(days=1)):
            self.assertIn(part, first)

    def test_what_waits_and_what_a_dry_run_found(self):
        self.open(QUEUE_GUARD="dry-run")
        self.add("Gone", removed=self.ago(days=2))
        self.add("Would", dry=1)
        self.add("WouldToo", dry=1, reason="refused", detail=refusals("radarr")[0], seen=self.ago(hours=2))
        data = self.get()
        for name in ("Gone", "Would", "WouldToo"):
            self.assertIn(f"Release.{name}-GRP", self.text(data))
        for entries in self.lists_with(data, "Title Gone"):  # it must not sound like something that happened
            self.assertNotIn("Title Would", self.text(entries))

    def test_a_download_that_waits_for_its_hour(self):
        self.open(QUEUE_GUARD="on")
        self.add("Gone", removed=self.ago(days=2))
        self.add("Waits", reason="refused", detail=refusals("radarr")[0], seen=self.ago(minutes=20))
        data = self.get()
        self.assertTrue(self.lists_with(data, "Title Waits"))
        for entries in self.lists_with(data, "Title Gone"):
            self.assertNotIn("Title Waits", self.text(entries))

    def test_stopped_and_let_go_on(self):
        self.open(QUEUE_GUARD="on")
        at = self.ago(hours=3)
        db.set_state(self.conn, queue_guard.STOPPED_KEY, {"at": at, "count": 5})
        stopped = self.get()["stopped"]
        self.assertIn(at, self.text(stopped))
        self.assertIn("5", self.everything(stopped) and [str(x) for x in self.everything(stopped)])
        code, data = self.page.ask("/api/queue/resume", {})
        self.assertEqual(code, 200, data)
        self.assertIsNone(db.get_state(self.conn, queue_guard.STOPPED_KEY))
        self.assertIsNone(self.get()["stopped"])
        self.assertLess(self.page.ask("/api/queue/resume", {})[0], 500)  # pressed twice

    def test_the_space_that_was_saved(self):
        """In bytes, or in a sentence; what a dry run found was not saved."""
        self.open(QUEUE_GUARD="on")
        for n in range(3):
            self.add(f"R{n}", removed=self.ago(days=n + 1), size=20_000_000_000)
        self.add("Old", removed=self.ago(days=89, hours=23), size=3_000_000_000)
        self.add("Dry", dry=1, size=500_000_000_000)
        self.add("Waits", reason="refused", size=700_000_000_000, seen=self.ago(minutes=5))
        values = self.everything(self.get())
        self.assertTrue(63_000_000_000 in values or
                        [v for v in values if isinstance(v, str) and re.search(r"\b(63|58[.,]7|59)([.,]0+)?\s*G", v)], values)


if __name__ == "__main__":
    unittest.main()
