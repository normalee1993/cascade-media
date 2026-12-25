"""Tests for "new shows start small" (v1.16.0): what is switched on, what is
searched, what the table season_starts remembers and in which order SABnzbd
downloads the rest.

Everything runs through the real entry points: run_once, process_single_series,
check_active_playback, and the two steps behind it in the playback loop. The
services stand one level below requests and have a memory. The Sonarr and World of
test_season_fixes.py are extended here with what the small start needs: searches
that end in SABnzbd's queue, waiting releases, Jellyfin's activity log, and a
SABnzbd with its real rules for Force, switch and Repair. The clock stands still
until a test moves it; a sleep in the code only moves it on.
"""

import contextlib
import copy as copying
import io
import json
import logging
import os
import random
import re
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import alerts
import db
import favorites
import force_queue
import media_automation as ma
import season_starts
from tests import test_season_fixes as fixes
from tests.test_season_fixes import BAD_ANSWERS, DOWN, REPAIR_KEY, copy, ep, paged
from tests.test_service_helpers import BASE, Answer, Call
from tests.test_trakt_client import Clock

Choice = season_starts.Choice
START = datetime(2027, 3, 3, 12, 0, tzinfo=timezone.utc)
ANNA, BEN, GUEST = "user-1", "user-2", "user-3"  # the guest is not tracked
IDEA_A, IDEA_B, WHOLE = Choice(4, True, True), Choice(2, False, True), Choice(0, False, True)
STAMP = "%Y-%m-%dT%H:%M:%SZ"
REST = [3, 4, 5, 6, 7, 8]
OLD_TABLES = ("processed_series", "unlocked_seasons", "priority_boosts", "episode_boosts")


class Killed(BaseException):
    """The process ends here: no handler in the code may see it."""


# ----------------------------------------------------- what a module remembers
def _plain(value):
    return value is None or type(value) in (dict, set, list, tuple, int, float, str, bool)


_FRESH = {m: {n: copying.deepcopy(v) for n, v in vars(m).items() if not n.startswith("__") and _plain(v)}
          for m in (season_starts, force_queue)}


def forget():
    """What a new process knows: nothing. Keeps one test's throttles and notes out of the next."""
    for module, names in _FRESH.items():
        for name, value in names.items():
            held = getattr(module, name, None)
            if type(held) in (dict, set, list) and type(held) is type(value):
                held.clear()
                held.extend(value) if type(held) is list else held.update(copying.deepcopy(value))
            else:
                setattr(module, name, value)
    alerts._memory.clear()


# ---------------------------------------------------------------- the services
class Sab:
    """SABnzbd's queue after nzbqueue.py of 5.1.3: __set_priority and switch."""

    RANKS = {"Low": -1, "Normal": 0, "High": 1, "Force": 2, "Repair": 3}
    LABELS = {v: k for k, v in RANKS.items()}

    def __init__(self):
        self.jobs = []           # top first: {"id", "priority" (number), "paused"}
        self.down = False
        self.paused = False      # the whole queue: by hand, or the quota is used up
        self.disk_full = False   # SABnzbd pauses itself and says so

    def add(self, nzo, priority="Normal", paused=False):
        """A new job goes below everything that is at least as urgent, Force on top."""
        self.jobs.append({"id": nzo, "priority": None, "paused": False})
        self.set_priority(nzo, self.RANKS[priority])
        self.find(nzo)["paused"] = paused

    def remove(self, nzo):
        self.jobs = [j for j in self.jobs if j["id"] != nzo]

    def find(self, nzo):
        return next((j for j in self.jobs if j["id"] == nzo), None)

    def set_priority(self, nzo, priority):
        job = self.find(nzo)
        if job is None:
            return -1
        if job["priority"] == priority:
            return self.jobs.index(job)  # nothing moves, a paused job stays paused
        job["priority"], job["paused"] = priority, False
        self.jobs.remove(job)
        at = 0 if priority == 2 else next(
            (n for n, other in enumerate(self.jobs) if other["priority"] < priority), len(self.jobs))
        self.jobs.insert(at, job)
        return at

    def switch(self, nzo, target):
        """`target`: a place or another job. The moved job can take over a neighbour's priority."""
        place = None
        if re.fullmatch(r"-?\d+", str(target)):
            place = int(target)
            if not -len(self.jobs) <= place < len(self.jobs):
                return -1
            target = self.jobs[place]["id"]
        one, two = self.find(nzo), self.find(target)
        if one is None or two is None or one is two:
            return -1            # also for a job that is there already
        below = self.jobs[place + 1] if place is not None and place + 1 < len(self.jobs) else None
        if below is None or two["priority"] > one["priority"] or (
                two["priority"] != one["priority"] and below["priority"] != one["priority"]):
            one["priority"] = two["priority"]
        at = self.jobs.index(two)
        self.jobs.remove(one)
        self.jobs.insert(at, one)
        return at

    @property
    def stopped(self):
        return self.paused or self.disk_full

    def order(self):
        """In which order SABnzbd downloads now. Force also runs while the queue is paused."""
        return [j["id"] for j in self.jobs if not j["paused"] and (j["priority"] >= 2 or not self.stopped)]

    def look(self):
        return {j["id"]: self.LABELS[j["priority"]] for j in self.jobs}

    def slots(self):
        out, active = [], False
        for n, job in enumerate(self.jobs):
            status = "Paused" if job["paused"] else "Queued"
            if status == "Queued" and not self.stopped and not active:
                status, active = "Downloading", True
            out.append({"index": n, "nzo_id": job["id"], "filename": f"Release {job['id']}", "status": status,
                        "priority": self.LABELS[job["priority"]], "mb": "1000.00", "mbleft": "1000.00"})
        return out

    def api(self, query):
        if self.down:
            return DOWN
        mode, free = query.get("mode"), "0.10" if self.disk_full else "3000.00"
        header = {"paused": self.stopped, "paused_all": False, "status": "Paused" if self.stopped else "Downloading",
                  "diskspace1": free, "diskspace2": free, "diskspacetotal1": "4000.00", "diskspacetotal2": "4000.00",
                  "have_warnings": str(int(self.disk_full)), "version": "5.1.3"}
        if mode == "queue" and "name" not in query:
            return Answer(200, {"queue": {**header, "noofslots": len(self.jobs), "slots": self.slots()}})
        if mode == "queue" and query["name"] == "priority":
            at = -1
            for nzo in query["value"].split(","):
                at = self.set_priority(nzo.strip(), int(query["value2"]))
            return Answer(200, {"status": True, "position": at})
        if mode == "switch":
            at = self.switch(query["value"], query["value2"])
            job = self.find(query["value"])
            return Answer(200, {"result": {"position": at, "priority": job["priority"] if job else 0}})
        if mode == "version":
            return Answer(200, {"version": "5.1.3"})
        if mode == "warnings" and "name" not in query:
            return Answer(200, {"warnings": [{"type": "WARNING", "text": "Too little diskspace forcing PAUSE",
                                              "time": int(START.timestamp()), "origin": ""}] * self.disk_full})
        if mode in ("status", "fullstatus"):
            return Answer(200, {"status": header})
        if mode == "get_config":
            return Answer(200, {"config": {"misc": {"download_free": "5G", "complete_free": "5G", "top_only": 1}}})
        return None


class Sonarr(fixes.Sonarr):
    """Now with searches that end in a download, waiting releases and new seasons."""

    def __init__(self, clock, world):
        super().__init__()
        self.clock, self.world = clock, world
        self.unfindable = set()  # ids of episodes no indexer has
        self.new_items = []      # every change of "monitor new items"

    # ---- what happens to the shows
    def announce(self, sid, season, number, days, **more):
        super().announce(sid, season, number, days)
        self.episodes[self.id_of(sid, season, number)].update(more)

    def new_season(self, sid, season, rows):
        """The daily refresh finds a new season. "Monitor new items: all" brings all of it."""
        on = self.series[sid]["monitorNewItems"] == "all"
        self.series[sid]["seasons"].append({"seasonNumber": season, "monitored": on})
        for row in rows:
            self._episode(sid, season, {**row, "monitored": on})

    def delete_file(self, sid, season, number):
        """Sonarr is set to switch such an episode off as well."""
        self.episodes[self.id_of(sid, season, number)].update(hasFile=False, monitored=False)

    def remove(self, sid):
        """Without its files, as Maintainerr and people do it."""
        del self.series[sid]
        self.episodes = {i: e for i, e in self.episodes.items() if e["seriesId"] != sid}
        for nzo in {r.get("downloadId") for r in self.queue if r["seriesId"] == sid}:
            self.world.sabnzbd.remove(nzo)
        self.queue = [r for r in self.queue if r["seriesId"] != sid]

    def has_aired(self, episode):
        return episode.get("airDateUtc", "9") <= self.clock.now(timezone.utc).strftime(STAMP)

    def queued(self):
        return {r["episodeId"] for r in self.queue}

    def _grab(self, ids):
        """One release per episode, handed to SABnzbd or kept back while that is away."""
        for i in ids:
            e = self.episodes[i]
            if e["hasFile"] or i in self.queued() or i in self.unfindable or not self.has_aired(e):
                continue
            nzo = name = f"{e['seriesId']}x{e['seasonNumber']}x{e['episodeNumber']}"
            while self.world.sabnzbd.find(nzo) or nzo in self.used:
                nzo += "+"       # the same episode again: a new id
            if self.world.sabnzbd.down:
                self.download(e["seriesId"], e["seasonNumber"], [e["episodeNumber"]], None,
                              title=f"Release {name}", status="downloadClientUnavailable")
            else:
                self._send(nzo, e)

    def _send(self, nzo, e):
        self.used.add(nzo)
        self.download(e["seriesId"], e["seasonNumber"], [e["episodeNumber"]], nzo)
        self.world.sabnzbd.add(nzo)

    @property
    def used(self):
        return self.__dict__.setdefault("_used", set())

    def rss(self):
        """What the indexers' new releases bring: every episode that is on and has aired."""
        self._grab([i for i, e in self.episodes.items() if e["monitored"]])

    def finish(self, *nzos):
        """These downloads (default: all of them) are done and imported."""
        for record in [r for r in self.queue if r.get("downloadId") and (not nzos or r["downloadId"] in nzos)]:
            self.episodes[record["episodeId"]]["hasFile"] = True
            self.queue.remove(record)
            self.world.sabnzbd.remove(record["downloadId"])

    def fail(self, nzo):
        """A download breaks; Sonarr takes another release for its episodes."""
        ids = [r["episodeId"] for r in self.queue if r.get("downloadId") == nzo]
        self.queue = [r for r in self.queue if r.get("downloadId") != nzo]
        self.world.sabnzbd.remove(nzo)
        self.used.add(nzo)
        self._grab(ids)

    def files(self, sid, season):
        return {e["episodeNumber"] for e in self.episodes.values()
                if (e["seriesId"], e["seasonNumber"]) == (sid, season) and e["hasFile"]}

    # ---- the API
    def answer(self, call, world):
        path = call.path.removeprefix("/api/v3")
        body = copy(call.kwargs.get("json"))
        if call.method == "GET" and re.fullmatch(r"/series(/\d+)?", path):
            for sid, show in self.series.items():
                show["statistics"] = self._count([e for e in self.episodes.values() if e["seriesId"] == sid])
                for season in show["seasons"]:
                    season["statistics"] = self._count([
                        e for e in self.episodes.values()
                        if (e["seriesId"], e["seasonNumber"]) == (sid, season["seasonNumber"])])
        if (call.method, path) == ("GET", "/queue") and call.query.get("includeEpisode") == "true":
            return paged([{**r, "episode": self.episodes.get(r["episodeId"])} for r in self.queue], call)
        if (call.method, path) == ("GET", "/queue/details"):
            sid, whole = call.query.get("seriesId"), call.query.get("includeEpisode") == "true"
            return Answer(200, copy([{**r, **({"episode": self.episodes.get(r["episodeId"])} if whole else {})}
                                     for r in self.queue if sid in (None, str(r["seriesId"]))]))
        if call.method == "GET" and re.fullmatch(r"/episode/\d+", path):
            found = self.episodes.get(int(path.split("/")[2]))
            return Answer(200, copy(found)) if found else Answer(404, {"message": "NotFound"})
        if call.method == "POST" and path.startswith("/queue/grab/"):
            ids = body["ids"] if path.endswith("/bulk") else [int(path.split("/")[3])]
            return self._grab_waiting(ids)
        if (call.method, path) == ("PUT", "/series/editor"):
            if "monitorNewItems" in body:
                for sid in body["seriesIds"]:
                    self.series[sid]["monitorNewItems"] = body["monitorNewItems"]
                    self.new_items.append((sid, body["monitorNewItems"]))
            return Answer(202, copy([self.series[sid] for sid in body["seriesIds"]]))
        return super().answer(call, world)

    def _count(self, episodes):
        return {"totalEpisodeCount": len(episodes), "episodeFileCount": sum(e["hasFile"] for e in episodes),
                "episodeCount": sum(e["hasFile"] or (e["monitored"] and self.has_aired(e)) for e in episodes)}

    def _grab_waiting(self, ids):
        if self.world.sabnzbd.down:
            return Answer(500, {"message": "Unable to connect to SABnzbd"})
        for record in [r for r in self.queue if r["id"] in ids and not r.get("downloadId")]:
            self.queue.remove(record)
            self._send(record["title"].split()[-1], self.episodes[record["episodeId"]])
        return Answer(200, {})

    def _put_series(self, sid, body):
        if body.get("monitorNewItems") != self.series[sid].get("monitorNewItems"):
            self.new_items.append((sid, body.get("monitorNewItems")))
        return super()._put_series(sid, body)

    def _command(self, body):
        """SeasonSearch takes only what is on, has aired and is not there. EpisodeSearch does not
        look at the switch, a trap of the real one: what was asked for is what comes."""
        self.commands.append(body)
        ids = body.get("episodeIds") if body["name"] == "EpisodeSearch" else [
            i for i, e in sorted(self.episodes.items(), key=lambda p: p[1]["episodeNumber"])
            if (e["seriesId"], e["seasonNumber"]) == (body.get("seriesId"), body.get("seasonNumber"))
            and e["monitored"] and not e["hasFile"] and self.has_aired(e)]
        self.searched |= set(ids)
        self._grab(ids)
        return Answer(201, {"id": self.new_id(), "name": body["name"], "status": "queued"})

    def _cancel(self, record_id, query, world):
        nzo = next((r.get("downloadId") for r in self.queue if r["id"] == record_id), None)
        out = super()._cancel(record_id, query, world)
        if nzo and query.get("removeFromClient") == "true":
            world.sabnzbd.remove(nzo)
        return out


class World(fixes.World):
    """All services behind requests.Session.request, for several people."""

    def __init__(self, clock, db_path):
        super().__init__()
        self.clock, self.sonarr, self.sabnzbd = clock, Sonarr(clock, self), Sab()
        self.requested = []      # Seerr's requests
        self.activity = []       # Jellyfin's log, newest last
        self.before = None       # called with (call) while nothing has happened yet; may answer or raise
        self.lock = threading.RLock()
        self.probe = sqlite3.connect(db_path, timeout=0, isolation_level=None, check_same_thread=False)
        self.watch_lock, self.held = True, []

    # ---- people
    def item(self, sid, season, number, end=None):
        """An episode as Jellyfin describes it. end: the last episode of a file with two."""
        out = {"Id": f"ep-{sid}-{season}-{number}", "Type": "Episode", "SeriesId": f"jf-{sid}",
               "SeriesName": self.names[sid], "ParentIndexNumber": season, "IndexNumber": number}
        return {**out, "IndexNumberEnd": end} if end else out

    @property
    def names(self):
        """Jellyfin still knows a show that has just left Sonarr."""
        known = self.__dict__.setdefault("_names", {})
        known.update({sid: show["title"] for sid, show in self.sonarr.series.items()})
        return known

    def play(self, sid, season, number, user=ANNA):
        """Somebody is watching right now. In the activity log as well, as in reality."""
        self.stop(user)
        item = self.item(sid, season, number)
        self.sessions.append({"UserId": user, "UserName": f"name of {user}", "NowPlayingItem": item,
                              "PlayState": {"PositionTicks": 10_000_000, "IsPaused": False}})
        self.note(item["Id"], user)

    def stop(self, user=ANNA):
        self.sessions = [s for s in self.sessions if s["UserId"] != user]

    def note(self, item_id, user=ANNA, kind="VideoPlayback", **back):
        """A line in the activity log, `back` ago."""
        self.activity.append({"Id": len(self.activity) + 1, "Type": kind, "ItemId": item_id, "UserId": user,
                              "Name": "somebody did something", "Severity": "Information",
                              "Date": (self.clock.now(timezone.utc) - timedelta(**back)).strftime(
                                  "%Y-%m-%dT%H:%M:%S.0000000Z")})

    def watch(self, sid, season, number, user=ANNA, end=None, **back):
        """Seen to the end, or marked as watched: Jellyfin does not tell which."""
        when = self.clock.now(timezone.utc) - timedelta(**back)
        self.watched.append((user, {**self.item(sid, season, number, end), "UserData": {
            "Played": True, "PlayCount": 1, "LastPlayedDate": when.strftime("%Y-%m-%dT%H:%M:%S.0000000Z")}}))

    def request_seasons(self, sid, *seasons):
        self.requested.append({"type": "tv", "status": 2, "media": {"tvdbId": 9000 + sid},
                               "seasons": [{"seasonNumber": n} for n in seasons]})

    # ---- look
    @staticmethod
    def changes(call):
        if call.service == "sabnzbd":
            return "name" in call.query or call.query.get("mode") in ("switch", "pause", "resume")
        return call.method != "GET"

    def label(self, i):
        e = self.sonarr.episodes[i]
        return f"{e['seasonNumber']}x{e['episodeNumber']}"

    def wire(self, call):
        """One request as a readable line."""
        path, body = call.path.removeprefix("/api/v3"), call.kwargs.get("json") or {}
        if call.service == "sabnzbd":
            return f"sab {call.query.get('mode')} {call.query.get('value', '')} {call.query.get('value2', '')}".strip()
        if path == "/seasonpass":
            seasons = body["series"][0]["seasons"]
            return "flags " + " ".join(f"{s['seasonNumber']}={'on' if s['monitored'] else 'off'}" for s in seasons)
        if path == "/series/editor":
            return f"new items {body.get('monitorNewItems')}"
        if path == "/episode/monitor":
            return ("on " if body["monitored"] else "off ") + " ".join(map(self.label, body["episodeIds"]))
        if path == "/command" and "episodeIds" in body:
            return f"{body['name']} " + " ".join(map(self.label, body["episodeIds"]))
        if path == "/command":
            return f"{body['name']} {body.get('seasonNumber')}"
        query = "&".join(f"{k}={v}" for k, v in sorted(call.query.items()))
        return f"{call.method} {path}{'?' if query else ''}{query}"

    @property
    def sent(self):
        """Every change that was sent, as readable lines."""
        return [self.wire(c) for c in self.calls if self.changes(c)]

    # ---- answer
    def request(self, session, method, url, params=None, **kwargs):
        with self.lock:
            call = Call(method.upper(), url, params, kwargs)
            call.service, call.session = self.HOSTS.get(call.url.split("/")[2].split(":")[0]), session
            self.calls.append(call)
            if self.watch_lock:
                self._nobody_waits_for_us(call)
            out = self.before(call) if self.before else None
            if out is None:
                out = self._ruled(call) or self._answer(call)
            if out is None:
                self.unexpected.append(f"{call.method} {call.path} {call.query.get('mode', '')}")
                out = Answer(404, {})
            if self.after:
                self.after(call)
            if isinstance(out, BaseException):
                raise out
            return out

    def _nobody_waits_for_us(self, call):
        """A slow service must not keep the database locked for the other processes."""
        try:
            self.probe.execute("BEGIN IMMEDIATE")
            self.probe.execute("ROLLBACK")
        except sqlite3.OperationalError:
            self.held.append(self.wire(call))

    def _answer(self, call):
        if call.service == "sabnzbd":
            return self.sabnzbd.api(call.query)
        if call.service == "seerr" and call.method == "GET":
            return Answer(200, {"results": copy(self.requested)})
        if call.service == "jellyfin" and call.method == "GET":
            return self._jellyfin(call)
        return super()._answer(call)

    def _jellyfin(self, call):
        query = {k.lower(): v for k, v in call.query.items()}
        if call.path == "/Sessions":
            return Answer(200, copy(self.sessions))
        if call.path == "/System/ActivityLog/Entries":
            kind, since = query.get("type", ""), query.get("mindate")
            found = [e for e in reversed(self.activity) if kind in e["Type"]  # a part of the word is enough
                     and (since is None or ma._parse_jf_datetime(e["Date"]) >= ma._parse_jf_datetime(since))]
            first = int(query.get("startindex", 0))
            return Answer(200, copy({"Items": found[first:first + int(query.get("limit", 100))],
                                     "TotalRecordCount": len(found), "StartIndex": first}))
        user, _, rest = call.path.removeprefix("/Users/").partition("/") if "/Users/" in call.path else ("", "", "")
        if user and not rest:
            return Answer(200, {"Name": f"name of {user}", "Id": user})
        if rest == "Items" and "ids" not in query:
            return Answer(200, {"Items": copy([i for who, i in self.watched if who == user])})
        items = [i for i in (query.get("ids") or call.path.partition("Items/")[2]).split(",") if i]
        found = [self._by_id(i) for i in items]
        if "ids" in query:
            return Answer(200, {"Items": [f for f in found if f], "TotalRecordCount": len(items)})
        return Answer(200, found[0]) if found and found[0] else Answer(404, {})

    def _by_id(self, item_id):
        kind, *numbers = item_id.split("-")
        if kind == "ep" and int(numbers[0]) in self.names:
            return self.item(*map(int, numbers))
        if kind == "jf" and int(numbers[0]) in self.names:
            return {"Id": item_id, "Type": "Series", "Name": self.names[int(numbers[0])],
                    "ProviderIds": {"Tvdb": str(9000 + int(numbers[0]))}}
        return {"Id": item_id, "Type": "Movie", "Name": "Example Film"} if kind == "film" else None


# ------------------------------------------------------------------ the household
class StartCase(unittest.TestCase):
    first, last, previews, trigger, priority = 2, False, True, "play", "force"

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.patch(patch.dict(os.environ, {"DRY_RUN": "false", "SMTP_HOST": "", "JELLYFIN_USER_IDS": f"{ANNA},{BEN}",
                                           "ALERT_WEBHOOK_URL": "http://hook.test/x",
                                           "DB_PATH": os.path.join(self.dir, "0.db")}))
        for name, value in {**BASE, "SONARR_API_KEY": "x", "RADARR_API_KEY": "x", "JELLYFIN_API_KEY": "x",
                            "SEERR_URL": "http://seerr.test:5055", "SEERR_API_KEY": "x", "SEERR_HEADERS": {},
                            "DB_PATH": os.path.join(self.dir, "0.db"), "JELLYFIN_USER_IDS": [ANNA, BEN],
                            "WATCH_THRESHOLD": 0.75, "NEW_SERIES_LOOKBACK_HOURS": 48, "STALE_CLAIM_MINUTES": 30,
                            "AUTO_IMPORT_BLOCKED": True, "INPROGRESS_BOOST_WINDOW_DAYS": 7}.items():
            self.patch(patch.object(ma, name, value))
        self.patch(patch.object(fixes, "NOW", START))  # what its air dates are counted from
        self.clock = Clock()
        self.clock._time, self.clock._monotonic = START.timestamp, lambda: 5000.0
        for p in self.clock.patches(season_starts, force_queue, favorites, alerts, db, ma):
            self.patch(p)
        self.patch(patch.object(requests.sessions.Session, "request",
                                lambda session, method, url, **kw: self.world.request(session, method, url, **kw)))
        self.patch(patch.object(alerts, "deliver", self._deliver))
        self._catch_logs()
        self.addCleanup(forget)
        self.session = requests.Session()
        self.addCleanup(self.session.close)
        self.set()
        self.conn, self.world, self.homes = None, None, 0
        self.addCleanup(self._move_out)
        self.move_in()

    def patch(self, p):
        out = p.start()
        self.addCleanup(p.stop)
        return out

    def _catch_logs(self):
        """[(level, text)]"""
        self.lines, root = [], logging.getLogger()

        class Keep(logging.Handler):
            def emit(handler, record):
                self.lines.append((record.levelno, record.getMessage()))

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
        """Services without anything in them and an empty database."""
        if self.conn is not None:
            self.no_strange_things()
        self._move_out()
        self.homes += 1
        path = os.path.join(self.dir, f"{self.homes}.db")
        os.environ["DB_PATH"] = ma.DB_PATH = path
        self.clock.ahead, self.clock.on_sleep, self.alerts = 0.0, None, []
        self.lines.clear()
        forget()
        self.conn = ma.init_db()
        self.world = World(self.clock, path)
        self.sonarr, self.sab = self.world.sonarr, self.world.sabnzbd
        db.set_state(self.conn, REPAIR_KEY, {"pending": 0})  # the one-time repair of v1.13.4 is over

    def restart(self):
        """The process ended and started again: no memory, no open transaction."""
        self.conn.close()
        forget()
        self.world.before = self.world.after = None
        self.conn = ma.init_db()

    def tearDown(self):
        self.no_strange_things()

    def no_strange_things(self):
        self.assertEqual(self.world.unexpected, [], "calls the fake services do not know")
        self.assertEqual(self.world.held, [], "sent while the database was locked for everybody else")

    # ---- settings
    def set(self, **changes):
        """NEW_SHOW_* as the page saves them."""
        now = {**{n: getattr(self, n) for n in ("first", "last", "previews", "trigger", "priority")}, **changes}
        for name, value in now.items():
            setattr(self, name, value)
        os.environ.update(NEW_SHOW_FIRST_EPISODES=str(self.first), NEW_SHOW_LAST_EPISODE=str(self.last).lower(),
                          NEW_SHOW_PREVIEWS=str(self.previews).lower(), NEW_SHOW_REST_TRIGGER=self.trigger,
                          NEW_SHOW_REST_PRIORITY=self.priority)

    @contextlib.contextmanager
    def dry(self):
        with patch.object(ma, "DRY_RUN", True), patch.dict(os.environ, {"DRY_RUN": "true"}):
            yield

    # ---- shows
    def show(self, sid=1, seasons=(8, 8, 8), *, start=-400, ended=True, every=1, added=0.0, on="requested"):
        """A show as Seerr adds it: season 1 switched on, nothing searched.

        seasons: episodes per season; season 1 starts `start` days from START, then
        one episode every `every` days. on="files": all of it is there already."""
        day, out = start, {0: (False, [ep(1, start)])}
        for season, count in enumerate(seasons, 1):
            state = "on file" if on == "files" else "on" if season == 1 else ""
            out[season] = (on == "files" or season == 1, [ep(n + 1, day + n * every, state) for n in range(count)])
            day += count * every + 30
        self.sonarr.add(sid, f"Example Show {sid}", out, added=added)
        self.sonarr.series[sid].update(status="ended" if ended else "continuing", ended=ended, monitorNewItems="all",
                                       monitored=True, seriesType="standard")
        for season, count in enumerate(seasons, 1):
            if ended or season < len(seasons):
                self.sonarr.episodes[self.sonarr.id_of(sid, season, count)]["finaleType"] = (
                    "series" if season == len(seasons) else "season")

    def set_up(self, sid=1, *seasons, finish=True, **kwargs):
        """The show arrives and the webhook sets it up; finish: the first downloads are there."""
        self.show(sid, *seasons, **kwargs)
        ma.process_single_series(self.conn, sid)
        if finish:
            self.sonarr.finish()
            self.world.calls.clear()
            self.sonarr.commands.clear()

    # ---- time and passes
    def wait(self, **kwargs):
        self.clock.advance(**kwargs)

    def step(self, name, tolerate=False):
        fn, seconds = {
            "playback": (lambda: ma.check_active_playback(self.conn, session=self.session), 30),
            "season-fetch": (lambda: season_starts.drive(self.conn, ma, self.session), 30),
            "force-queue": (lambda: force_queue.enforce(self.conn, ma, self.session), 20)}[name]
        try:
            with ma.call_policy(seconds):
                return fn()
        except Exception as e:  # the scheduler logs it and goes on
            if not tolerate or isinstance(e, NotImplementedError):
                raise
        finally:
            if self.conn.in_transaction:
                self.conn.rollback()
                self.assertTrue(tolerate, f"{name} left a transaction open")

    def loop(self, times=1, seconds=45, tolerate=False):
        """Passes of the playback loop, as the scheduler runs them."""
        for _ in range(times):
            for name in ("playback", "season-fetch", "force-queue"):
                self.step(name, tolerate)
            self.wait(seconds=seconds)

    def poll(self, tolerate=False):
        """What the poll does in its own process every 15 minutes."""
        mark = len(self.lines)
        ma.run_once()
        if not tolerate:
            self.assertEqual([t for _, t in self.lines[mark:] if "failed steps" in t or "Error during" in t], [])

    def hours(self, count, every=5, tolerate=False):
        """Loop and poll together for a while, in steps of `every` minutes."""
        for n in range(int(count * 60 / every)):
            self.loop(seconds=0, tolerate=tolerate)
            if n * every % 15 == 0:
                self.poll(tolerate)
            self.wait(minutes=every)

    # ---- look
    def sent(self):
        """Every change but the one "monitor new items", which every new show gets once from the poll."""
        return [s for s in self.world.sent if not s.startswith("new items")]

    def starts(self):
        """{(show, season): state} in season_starts."""
        self.conn.commit()
        return {(a, b): c for a, b, c in self.conn.execute(
            "SELECT sonarr_id, season_number, state FROM season_starts")}

    def row(self, sid=1, season=1):
        self.conn.commit()
        cur = self.conn.execute("SELECT * FROM season_starts WHERE sonarr_id = ? AND season_number = ?", (sid, season))
        found = cur.fetchone()
        return types.SimpleNamespace(**dict(zip([c[0] for c in cur.description], found))) if found else None

    def unlocked(self):
        self.conn.commit()
        return set(self.conn.execute("SELECT sonarr_id, season_number FROM unlocked_seasons"))

    def on(self, sid=1):
        return {n: self.sonarr.on(sid, n) for n in self.sonarr.flags(sid) if n}

    def flags(self, sid=1):
        return {n for n, flag in self.sonarr.flags(sid).items() if flag}

    def searches(self, name=None):
        return [c for c in self.sonarr.commands if name in (None, c["name"])]

    def dump(self):
        self.conn.commit()
        return list(self.conn.iterdump())

    def said(self, text, level=logging.INFO):
        return [line for lvl, line in self.lines if lvl >= level and text in line]

    def whole(self, sid=1, season=1, episodes=8):
        """All of the season was asked for."""
        self.assertEqual(self.sonarr.on(sid, season), set(range(1, episodes + 1)))
        self.assertIn(season, self.flags(sid))
        self.assertIn((sid, season), self.unlocked())

    def small(self, sid=1, season=1, episodes=(1, 2)):
        """The season waits for its first play."""
        self.assertEqual((self.sonarr.on(sid, season), self.starts().get((sid, season))), (set(episodes), "waiting"))
        self.assertNotIn(season, self.flags(sid))
        self.assertNotIn((sid, season), self.unlocked())


# ------------------------------------------------------------ the fakes themselves
class FakeServicesTests(StartCase):
    """If the fakes were kinder than the real services, the tests below would prove nothing."""

    def test_season_search_takes_only_what_is_on_has_aired_and_is_missing(self):
        self.show(1, (6,), start=-3.5)
        ids = [self.sonarr.id_of(1, 1, n) for n in (1, 2)]
        self.sonarr.episodes[ids[0]]["hasFile"] = True
        self.sonarr.episodes[ids[1]]["monitored"] = False
        ma.sonarr_post("/command", {"name": "SeasonSearch", "seriesId": 1, "seasonNumber": 1})
        self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4"])

    def test_an_episode_that_waits_for_sabnzbd_is_sent_by_hand(self):
        self.show()
        self.sab.down = True
        ma.sonarr_post("/command", {"name": "EpisodeSearch", "episodeIds": [self.sonarr.id_of(1, 1, 1)]})
        record = ma.arr_queue("sonarr")[0]
        self.assertEqual((record["status"], record.get("downloadId")), ("downloadClientUnavailable", None))
        self.sab.down = False
        ma.sonarr_post(f"/queue/grab/{record['id']}", {})
        self.assertEqual((self.sab.order(), len(self.sonarr.queue)), (["1x1x1"], 1))

    def test_a_new_season_comes_whole_unless_it_was_told_not_to(self):
        self.show(1, (2,))
        self.sonarr.new_season(1, 2, [ep(1, -1), ep(2, 6)])
        ma.sonarr_put("/series/editor", {"seriesIds": [1], "monitorNewItems": "none"})
        self.sonarr.new_season(1, 3, [ep(1, -1), ep(2, 6)])
        self.assertEqual((self.on(), self.flags()), ({1: {1, 2}, 2: {1, 2}, 3: set()}, {1, 2}))

    def test_the_activity_log_takes_a_part_of_the_type(self):
        self.show()
        self.world.note("ep-1-1-1")
        self.world.note("ep-1-1-1", kind="VideoPlaybackStopped")
        found = ma.jellyfin_get("/System/ActivityLog/Entries", params={"type": "VideoPlayback"})["Items"]
        self.assertEqual([e["Type"] for e in found], ["VideoPlaybackStopped", "VideoPlayback"])
        self.assertEqual(ma.jellyfin_get("/Items", params={"ids": "ep-1-1-1"})["Items"][0]["IndexNumber"], 1)

    def test_a_locked_database_is_noticed(self):
        self.conn.execute("BEGIN IMMEDIATE")
        ma.sonarr_get("/series")
        self.conn.rollback()
        self.assertEqual(len(self.world.held), 1)
        self.world.held.clear()

    def test_the_memory_of_the_two_modules_is_wiped(self):
        with patch.dict(_FRESH, {season_starts: {"_probe": {}}}):
            season_starts._probe = {"seen": 1}
            forget()
            self.assertEqual(season_starts._probe, {})
            del season_starts._probe


# ------------------------------------------------------------------ pure parts
def season(numbers, start=-400, number=1, every=1, files=(), finale=None):
    """Sonarr's episodes of one season, aired one by one from `start` days after START."""
    return [{"id": number * 100 + n, "seasonNumber": number, "episodeNumber": n, "monitored": True,
             "hasFile": n in files, "airDateUtc": (START + timedelta(days=start + i * every)).strftime(STAMP),
             "finaleType": finale if n == max(numbers) else None} for i, n in enumerate(numbers)]


class PlanTests(unittest.TestCase):
    ENDED = {"id": 1, "title": "Example Show", "status": "ended", "ended": True}
    RUNNING = {"id": 1, "title": "Example Show", "status": "continuing", "ended": False}

    def plan(self, episodes, how=IDEA_B, target=(1,), series=None):
        return season_starts.season_plan(episodes, set(target), how, series or self.ENDED, START)

    def three(self, **kwargs):
        return [e for n in (1, 2, 3) for e in season(range(1, 9), -400 + 40 * n, n, **kwargs)]

    def wanted(self, plan):
        return {n: list(p.wanted) for n, p in plan.items() if p.wanted}

    def test_two_first_episodes_and_previews(self):
        plan = self.plan(self.three())
        self.assertEqual(self.wanted(plan), {1: [1, 2], 2: [1], 3: [1]})
        self.assertEqual({n: (p.kind, p.flag, p.rest_exists) for n, p in plan.items()},
                         {1: ("start", False, True), 2: ("preview", False, True), 3: ("preview", False, True)})

    def test_four_first_and_the_last(self):
        self.assertEqual(self.wanted(self.plan(self.three(), IDEA_A)), {1: [1, 2, 3, 4, 8], 2: [1], 3: [1]})

    def test_without_previews(self):
        self.assertEqual(self.wanted(self.plan(self.three(), Choice(2, False, False))), {1: [1, 2]})

    def test_zero_is_the_whole_season_and_first_episodes_of_the_others(self):
        plan = self.plan(self.three(), WHOLE)
        self.assertEqual(self.wanted(plan), {1: list(range(1, 9)), 2: [1], 3: [1]})
        self.assertEqual((plan[1].kind, plan[1].flag, plan[1].rest_exists), ("whole", True, False))
        self.assertEqual((plan[2].flag, plan[3].flag), (False, False))

    def test_every_requested_season_starts_small(self):
        plan = self.plan(self.three(), target=(1, 3))
        self.assertEqual(self.wanted(plan), {1: [1, 2], 2: [1], 3: [1, 2]})
        self.assertEqual([plan[n].kind for n in (1, 2, 3)], ["start", "preview", "start"])

    def test_first_means_the_first_of_the_list_not_the_lowest_numbers(self):
        self.assertEqual(self.wanted(self.plan(season([5, 6, 7, 8]))), {1: [5, 6]})
        self.assertEqual(self.wanted(self.plan(list(reversed(season(range(1, 6)))))), {1: [1, 2]})

    def test_specials_and_episode_zero_never_count(self):
        episodes = season([1, 2, 3], number=0) + season([0, 1, 2, 3, 4]) + season([0, 1, 2], number=2)
        plan = self.plan(episodes)
        self.assertEqual(self.wanted(plan), {1: [1, 2], 2: [1]})
        self.assertFalse(plan.get(0) and (plan[0].wanted or plan[0].flag))
        self.assertFalse(self.wanted(self.plan(season([1, 2], number=0))))

    def test_what_is_there_stays_on(self):
        plan = self.plan(season(range(1, 9), files=(1, 5)) + season(range(1, 9), number=2, files=(4,)))
        self.assertEqual(self.wanted(plan), {1: [1, 2, 5], 2: [1, 4]})
        self.assertTrue(plan[1].rest_exists)

    def test_a_short_season_that_is_over_has_no_rest(self):
        for numbers in ([1], [1, 2]):
            for more, series in (([], self.ENDED), (season([1, 2, 3], -100, 2), self.RUNNING)):
                with self.subTest(numbers, series=series["status"]):
                    plan = self.plan(season(numbers) + more, series=series)
                    self.assertEqual((list(plan[1].wanted), plan[1].flag, plan[1].rest_exists), (numbers, True, False))

    def test_a_short_season_that_goes_on_waits(self):
        plan = self.plan(season([1, 2], start=-1, every=7), series=self.RUNNING)
        self.assertEqual((list(plan[1].wanted), plan[1].flag, plan[1].rest_exists), ([1, 2], False, True))

    def test_three_episodes_leave_one_for_later(self):
        plan = self.plan(season([1, 2, 3]))
        self.assertEqual((list(plan[1].wanted), plan[1].rest_exists), ([1, 2], True))
        plan = self.plan(season([1, 2, 3]), Choice(2, True, True))
        self.assertEqual((list(plan[1].wanted), plan[1].flag, plan[1].rest_exists), ([1, 2, 3], True, False))

    def test_the_last_one_only_once_it_is_known(self):
        episodes = season(range(1, 9), start=-10, every=7)
        self.assertEqual(self.wanted(self.plan(episodes, IDEA_A, series=self.RUNNING)), {1: [1, 2, 3, 4]})
        episodes[-1]["finaleType"] = "season"
        self.assertEqual(self.wanted(self.plan(episodes, IDEA_A, series=self.RUNNING)), {1: [1, 2, 3, 4, 8]})

    def test_nothing_is_changed_by_planning(self):
        episodes = self.three()
        before = json.dumps(episodes)
        self.plan(episodes, IDEA_A)
        self.assertEqual(json.dumps(episodes), before)

    def test_episodes_without_a_date(self):
        episodes = season([1, 2, 3, 4], start=-3)
        for e in episodes[1:]:
            e.pop("airDateUtc")
        self.assertEqual(self.wanted(self.plan(episodes, IDEA_A, series=self.RUNNING)), {1: [1, 2, 3, 4]})


class LastEpisodeTests(unittest.TestCase):
    def last(self, episodes, later=False, ended=False):
        return season_starts.last_episode(episodes, later, ended, START)

    def test_known(self):
        old, running = season(range(1, 9)), season(range(1, 9), start=-10, every=7)
        self.assertEqual(self.last(old), 8, "aired long ago and nothing is announced")
        self.assertEqual(self.last(running, later=True), 8)
        self.assertEqual(self.last(running, ended=True), 8)
        for kind in ("season", "series"):
            self.assertEqual(self.last(season(range(1, 9), start=-10, every=7, finale=kind)), 8)

    def test_unknown_while_the_season_is_running(self):
        self.assertIsNone(self.last(season(range(1, 9), start=-10, every=7)))
        self.assertIsNone(self.last(season(range(1, 4), start=-13, every=1)), "the newest is 11 days old")
        self.assertIsNone(self.last(season(range(1, 4), finale="midseason", start=-5)))

    def test_fourteen_days_without_anything_new(self):
        self.assertIsNone(self.last(season([1, 2, 3], start=-15)))
        self.assertEqual(self.last(season([1, 2, 3], start=-17)), 3)
        announced = season([1, 2, 3], start=-40) + season([4], start=30)
        self.assertIsNone(self.last(announced), "one more is announced")
        announced[-1].pop("airDateUtc")
        self.assertIsNone(self.last(announced), "announced without a date")

    def test_a_finale_in_the_middle_never_counts(self):
        for kind in ("season", "series", "midseason"):
            episodes = season(range(1, 9), start=-10, every=7)
            episodes[3]["finaleType"] = kind
            self.assertIsNone(self.last(episodes))
            self.assertEqual(self.last(episodes, later=True), 8)

    def test_order_specials_and_nothing(self):
        self.assertEqual(self.last(list(reversed(season([1, 2, 3])))), 3)
        self.assertIsNone(self.last([]))


class SettingsTests(StartCase):
    def test_read_live(self):
        self.assertEqual(season_starts.choice(), (2, False, True))
        self.set(first=4, last=True, previews=False)
        self.assertEqual(season_starts.choice(), Choice(4, True, False))

    def test_not_set_means_as_before(self):
        for name in [n for n in os.environ if n.startswith("NEW_SHOW_")]:
            del os.environ[name]
        self.assertEqual(season_starts.choice(), Choice(0, False, True))

    def test_the_sentence_for_the_page(self):
        lines = {how: season_starts.describe(how) for how in (IDEA_A, IDEA_B, WHOLE, Choice(2, False, False))}
        self.assertEqual(len(set(lines.values())), 4, lines)
        for how, line in lines.items():
            self.assertIsInstance(line, str)
            self.assertTrue(line.strip(), how)
        for how, rest in ((IDEA_B, "set below"), (WHOLE, "starts watching"), (Choice(2, False, False), "Later seasons")):
            self.assertIn(rest, lines[how])
        self.assertNotIn("rest", season_starts.describe(Choice(8, False, False)).split(".", 1)[1])
        for how in (Choice(20, True, True), Choice(1, True, False)):
            self.assertTrue(season_starts.describe(how, seasons=1, episodes=1).strip())
            self.assertTrue(season_starts.describe(how, seasons=2, episodes=3).strip())


# ------------------------------------------------------------ a new show arrives
class SetUpTests(StartCase):
    def arrives(self, *args, **kwargs):
        self.set_up(1, *args, finish=False, **kwargs)

    def test_two_episodes_and_the_previews(self):
        self.arrives()
        self.assertEqual((self.on(), self.flags()), ({1: {1, 2}, 2: {1}, 3: {1}}, set()))
        self.assertEqual([s for s in self.sent() if "Search" in s], ["EpisodeSearch 1x1 1x2 2x1 3x1"])
        self.assertEqual(self.sab.order(), ["1x1x1", "1x1x2", "1x2x1", "1x3x1"])
        self.assertEqual(self.starts(), {(1, n): "waiting" for n in (1, 2, 3)})
        self.assertEqual(self.unlocked(), set(), "an older version still finds a locked season")
        self.assertTrue(ma.is_series_processed(self.conn, 1))

    def test_what_the_table_says(self):
        self.set(first=4, last=True)
        self.arrives()
        start, preview = self.row(), self.row(season=2)
        self.assertEqual((start.kind, start.first_count, start.want_last, json.loads(start.wanted)),
                         ("start", 4, 1, [1, 2, 3, 4, 8]))
        self.assertEqual((preview.kind, json.loads(preview.wanted)), ("preview", [1]))
        self.assertEqual((start.known_total, start.title, start.triggered_at, start.searched_at),
                         (8, "Example Show 1", None, None))
        self.assertTrue(db.iso(START) <= start.started_at <= db.iso(self.clock.now(timezone.utc)))

    def test_four_and_the_last(self):
        self.set(first=4, last=True)
        self.arrives()
        self.assertEqual(self.on(), {1: {1, 2, 3, 4, 8}, 2: {1}, 3: {1}})
        self.assertEqual([s for s in self.sent() if "Search" in s], ["EpisodeSearch 1x1 1x2 1x3 1x4 1x8 2x1 3x1"])

    def test_without_previews(self):
        self.set(previews=False)
        self.arrives()
        self.assertEqual((self.on(), self.flags()), ({1: {1, 2}, 2: set(), 3: set()}, set()))
        self.assertEqual([s for s in self.sent() if "Search" in s], ["EpisodeSearch 1x1 1x2"])

    def test_the_poll_finds_it_as_well(self):
        self.show()
        self.poll()
        self.small()
        self.assertEqual(len(self.searches("EpisodeSearch")), 1)
        self.poll()
        self.small()
        self.assertEqual(len(self.searches()), 1)

    def test_somebody_asked_for_another_season(self):
        self.world.request_seasons(1, 2)
        self.arrives()
        self.assertEqual(self.on(), {1: {1}, 2: {1, 2}, 3: {1}})
        self.assertEqual({n: self.row(season=n).kind for n in (1, 2, 3)}, {1: "preview", 2: "start", 3: "preview"})

    def test_somebody_asked_for_two_seasons(self):
        self.world.request_seasons(1, 1, 3)
        self.arrives()
        self.assertEqual(self.on(), {1: {1, 2}, 2: {1}, 3: {1, 2}})
        self.assertEqual(len(self.searches()), 1)
        self.assertEqual([self.sonarr.looked_for(1, n) for n in (1, 2, 3)], [{1, 2}, {1}, {1, 2}])

    def test_a_short_season_that_is_over_comes_whole(self):
        for count in (1, 2):
            with self.subTest(count):
                self.move_in()
                self.arrives((count, 8))
                self.assertEqual(self.sonarr.on(1, 1), set(range(1, count + 1)))
                self.assertEqual(self.sonarr.looked_for(1, 1), set(range(1, count + 1)))
                self.assertIn((1, 1), self.unlocked())
                self.assertNotIn((1, 1), self.starts())
                self.assertIn(1, self.flags())
                self.small(season=2, episodes=(1,))

    def test_an_episode_that_has_not_aired_comes_by_itself(self):
        self.arrives((8,), start=-3, every=7, ended=False)  # episode 2 airs in four days
        self.small()
        self.assertEqual([s for s in self.sent() if "Search" in s], ["EpisodeSearch 1x1"])
        self.sonarr.finish()
        self.wait(days=12)
        self.sonarr.rss()
        self.assertEqual(self.sab.order(), ["1x1x2"], "episode 3 has aired as well and stays off")

    def test_nothing_has_aired_yet(self):
        self.arrives((8,), start=10, every=7, ended=False)
        self.small()
        self.assertEqual(self.searches(), [])

    def test_only_specials(self):
        self.arrives(())
        self.poll()
        self.poll()
        self.assertEqual((self.sent(), self.starts(), self.unlocked()), ([], {}, set()))
        self.loop(3)
        self.assertEqual(self.sent(), [])

    def test_first_only_specials_and_days_later_a_season(self):
        self.show(1, ())
        self.poll()
        self.hours(72, every=60)
        self.assertLessEqual(len(self.said("No regular seasons", logging.WARNING)), 4, "once a day")
        self.sonarr.new_season(1, 1, [ep(n, -20 + n) for n in range(1, 9)])
        self.poll()
        self.small()

    def test_a_set_up_that_is_repeated_is_about_the_same_seasons(self):
        """The first episodes it brought are no sign that somebody asked for those seasons."""
        for how in ("the search gets no answer", "killed after the search"):
            with self.subTest(how):
                self.move_in()
                self.set(first=4, last=True)
                self.show(1, (6, 6, 6))
                if how.startswith("killed"):
                    def killed():
                        if self.searches():
                            raise Killed()
                        self.clock.on_sleep = killed
                    self.clock.on_sleep = killed
                    with self.assertRaises(Killed):
                        ma.process_single_series(self.conn, 1)
                    self.restart()
                else:
                    def late(call):
                        if call.path.endswith("/command"):
                            raise requests.exceptions.ReadTimeout("late")
                    self.world.after = late
                    ma.run_webhook(1)
                    self.world.after = None
                    self.assertFalse(ma.is_series_processed(self.conn, 1))
                self.assertEqual(sorted(self.sab.order())[-2:], ["1x2x1", "1x3x1"])
                self.sonarr.finish()
                self.wait(minutes=31)
                self.poll()
                self.sonarr.finish()
                self.assertEqual([self.sonarr.files(1, n) for n in (1, 2, 3)], [{1, 2, 3, 4, 6}, {1}, {1}])
                self.assertIsNone(season_starts.asked_seasons(self.conn, 1))

    def test_an_episode_listed_after_the_search_of_a_whole_season(self):
        self.show(1, (1,))

        def listed():
            if self.searches():
                self.sonarr.announce(1, 1, 2, -390)
            else:
                self.clock.on_sleep = listed

        self.clock.on_sleep = listed
        ma.process_single_series(self.conn, 1)
        self.assertIn((1, 1), self.unlocked())
        self.assertEqual(self.sonarr.looked_for(1, 1), {1, 2})

    def test_old_marks_while_the_set_up_has_not_worked_yet(self):
        self.show(1, (8, 8))
        for n in (1, 2):
            self.sonarr.episodes[self.sonarr.id_of(1, 1, n)]["hasFile"] = True
            self.world.watch(1, 1, n, days=300)
        with self.world.broken("POST", "/command", Answer(500, {})):
            self.poll(tolerate=True)
        self.assertEqual(self.unlocked(), set())
        self.poll()
        self.small()

    def test_owned_episodes_stay_on(self):
        self.show()
        for n in (4, 5):
            self.sonarr.episodes[self.sonarr.id_of(1, 1, n)]["hasFile"] = True
        ma.process_single_series(self.conn, 1)
        self.assertEqual(self.sonarr.on(1, 1), {1, 2, 4, 5})
        self.assertEqual(self.sonarr.looked_for(1, 1) - {4, 5}, {1, 2})

    def test_sonarr_switches_all_of_it_on_again_meanwhile(self):
        """Its own work after adding a show can undo ours; every later look repairs it."""
        def again():
            for i, e in self.sonarr.episodes.items():
                e["monitored"] = e["seasonNumber"] == 1
            self.sonarr._grab([self.sonarr.id_of(1, 1, 5)])  # and fetches one we do not want

        self.show()
        self.clock.on_sleep = again
        ma.process_single_series(self.conn, 1)
        self.assertEqual(self.on(), {1: {1, 2}, 2: {1}, 3: {1}})
        self.assertEqual(self.sab.order(), ["1x1x1", "1x1x2", "1x2x1", "1x3x1"])

    def test_the_plan_is_made_again_when_more_episodes_turn_up(self):
        """The poll can meet a show Sonarr has only half read."""
        self.show(1, (1,), start=-3, every=1, ended=False)

        def refreshed():
            for n in (2, 3, 4):
                self.sonarr.announce(1, 1, n, -3 + n / 2)

        self.clock.on_sleep = refreshed
        ma.process_single_series(self.conn, 1)
        self.small()
        self.assertEqual(self.sonarr.looked_for(1, 1), {1, 2})

    def test_a_failed_set_up_leaves_nothing_waiting_and_is_done_again(self):
        for method, path in (("PUT", "/episode/monitor"), ("POST", "/command")):
            with self.subTest(path):
                self.move_in()
                self.show()
                with self.world.broken(method, path, Answer(500, {})):
                    ma.run_webhook(1)
                self.assertEqual((self.starts(), self.unlocked()), ({}, set()))
                self.assertFalse(ma.is_series_processed(self.conn, 1))
                self.poll()
                self.small()
                self.assertEqual(self.sab.order(), ["1x1x1", "1x1x2", "1x2x1", "1x3x1"])

    def test_play_during_the_set_up_is_not_undone(self):
        """The set-up looks at the show again and again for more than a minute."""
        def pressed():
            self.world.play(1, 1, 1)
            other = ma.init_db()
            self.addCleanup(other.close)
            ma.check_active_playback(other)

        self.show()
        self.clock.on_sleep = pressed
        ma.process_single_series(self.conn, 1)
        self.hours(1)
        self.whole()
        self.assertEqual(set(self.sab.order()) & {f"1x1x{n}" for n in REST}, {f"1x1x{n}" for n in REST})

    def test_new_settings_do_not_touch_a_show_that_waits(self):
        self.set_up()
        for first, last in ((4, True), (0, False)):
            self.set(first=first, last=last)
            self.poll()
            self.small()
        self.assertEqual(self.searches(), [])
        self.world.play(1, 1, 1)
        self.loop()
        self.whole()

    def test_requested_again_the_old_plays_do_not_count(self):
        self.show()
        for n in (1, 2, 3):
            self.world.watch(1, 1, n, days=20)
        self.world.note("ep-1-1-2", hours=3)
        self.wait(hours=1)
        self.poll()
        self.poll()
        self.loop(3)
        self.small()
        self.world.watch(1, 1, 1)
        self.poll()
        self.whole()


class ZeroTests(StartCase):
    """NEW_SHOW_FIRST_EPISODES=0: the same requests as v1.15.0, one by one. The lists
    were written down from that version."""
    first = 0

    LOOK = ["GET /series/1"]
    READ = ["GET /episode?seriesId=1"]
    QUIET = READ + LOOK + READ
    SET_UP = (LOOK + READ + ["GET /api/v1/request?skip=0&sort=added&take=50"]
              + LOOK + ["on 2x1 3x1"] + READ + LOOK
              + ["SeasonSearch 1", "EpisodeSearch 2x1", "EpisodeSearch 3x1"]
              + (QUIET + ["GET /queue?includeUnknownSeriesItems=false&page=1&pageSize=200"]) * 3)

    def requests(self):
        return [self.world.wire(c) for c in self.world.calls]

    def test_the_set_up_request_by_request(self):
        self.set_up(finish=False)
        self.assertEqual(self.requests(), self.SET_UP)
        self.assertEqual((self.on(), self.flags()), ({1: set(range(1, 9)), 2: {1}, 3: {1}}, {1}))
        self.assertEqual(self.unlocked(), {(1, 1)})
        self.assertEqual(self.clock.sleeps, [15, 10, 20, 30])

    def test_the_other_new_settings_change_nothing_then(self):
        self.set(last=True, trigger="watched", priority="normal")
        self.set_up(finish=False)
        self.assertEqual(self.requests(), self.SET_UP)

    def test_wrong_switches_are_turned_the_same_way(self):
        self.show()
        for e in self.sonarr.episodes.values():
            e["monitored"] = True
        for s in self.sonarr.series[1]["seasons"]:
            s["monitored"] = True
        self.world.request_seasons(1, 2)
        ma.process_single_series(self.conn, 1)
        rest = " ".join(f"{s}x{n}" for s in (1, 3) for n in range(2, 9))
        first, second = rest.split(" 3x2")
        self.assertEqual(self.world.sent, ["flags 0=off 1=off 3=off", f"off 0x1 {first} 3x2{second}",
                                           "SeasonSearch 2", "EpisodeSearch 1x1", "EpisodeSearch 3x1"])

    def test_the_polls_after_it_send_nothing(self):
        self.set_up()
        self.poll()
        self.sonarr.new_season(1, 4, [ep(1, -1), ep(2, 6)])
        self.poll()
        self.loop(2)
        self.assertEqual(self.world.sent, [])
        self.assertEqual(self.sonarr.on(1, 4), {1, 2}, "a new season still arrives whole")

    def test_a_preview_opens_its_season_as_before(self):
        self.set_up()
        self.world.play(1, 2, 1)
        self.step("playback")
        self.assertEqual([s for s in self.world.sent if not s.startswith("sab")],
                         ["flags 2=on", "on 2x2 2x3 2x4 2x5 2x6 2x7 2x8", "SeasonSearch 2"])
        self.assertEqual(self.unlocked(), {(1, 1), (1, 2)})


# ------------------------------------------------------------------ the first play
class PlayTests(StartCase):
    def test_the_rest_on_top_and_in_order(self):
        self.set_up()
        self.sab.add("film-heart", "Force")
        self.sab.add("other-show", "High")
        self.world.play(1, 1, 1)
        self.loop(2)
        self.whole()
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST] + ["film-heart", "other-show"])
        self.assertEqual({p for n, p in self.sab.look().items() if n[0] == "1"}, {"Force"})
        self.assertEqual([c["name"] for c in self.searches()], ["SeasonSearch"])
        self.small(season=2, episodes=(1,))
        self.small(season=3, episodes=(1,))
        self.sonarr.finish()
        self.loop(2)
        self.assertEqual(self.starts(), {(1, 1): "done", (1, 2): "waiting", (1, 3): "waiting"})
        self.assertTrue(self.row().finished_at)

    def test_it_does_not_wait_for_anything(self):
        self.set_up()
        self.clock.sleeps.clear()
        self.world.play(1, 1, 1)
        self.step("playback")
        self.assertEqual(self.clock.sleeps, [])
        self.assertEqual(self.sent(), ["flags 1=on", "on 1x3 1x4 1x5 1x6 1x7 1x8", "SeasonSearch 1"])

    def test_what_the_table_says(self):
        self.set_up()
        self.wait(days=3)
        self.world.play(1, 1, 2)
        self.step("playback")
        row, now = self.row(), db.iso(self.clock.now(timezone.utc))
        self.assertEqual((row.state, row.trigger_episode, row.priority, row.triggered_at, row.monitored_at,
                          row.searched_at), ("fetching", 2, "force", now, now, now))
        self.assertIn(ANNA, row.triggered_by)
        self.assertEqual((row.kind, json.loads(row.wanted)[:2]), ("start", [1, 2]))
        by, at = self.conn.execute("SELECT unlocked_by, unlocked_at FROM unlocked_seasons").fetchone()
        self.assertTrue(by and at)

    def test_any_episode_counts(self):
        self.set(first=4, last=True)
        for number in (1, 2, 4, 8):
            with self.subTest(number):
                self.move_in()
                self.set_up()
                self.world.play(1, 1, number)
                self.loop()
                self.whole()

    def test_starting_in_the_middle(self):
        """What comes after the played episode first, then the gap before it."""
        self.show()
        self.sonarr.episodes[self.sonarr.id_of(1, 1, 5)]["hasFile"] = True
        self.set(first=1)
        ma.process_single_series(self.conn, 1)
        self.sonarr.finish()
        self.world.play(1, 1, 5)
        self.loop(2)
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in (6, 7, 8, 2, 3, 4)])

    def test_a_preview_opens_only_its_own_season(self):
        self.set_up()
        self.world.play(1, 3, 1)
        self.loop(2)
        self.whole(season=3)
        self.small()
        self.small(season=2, episodes=(1,))
        self.assertEqual(self.sab.order(), [f"1x3x{n}" for n in range(2, 9)])

    def test_a_weekly_season_comes_week_by_week(self):
        self.set_up(1, (4,), start=-8, every=7, ended=False)  # 1 and 2 have aired
        self.world.play(1, 1, 1)
        self.loop(2)
        self.assertEqual((self.on(), self.flags(), self.sab.order()), ({1: {1, 2, 3, 4}}, {1}, []))
        self.assertEqual(self.starts(), {(1, 1): "done"})
        self.sonarr.announce(1, 1, 5, 20)
        self.wait(days=6.5)
        self.sonarr.rss()
        self.assertEqual(self.sab.order(), ["1x1x3"])
        self.wait(days=14)
        self.sonarr.rss()
        self.assertEqual(self.sonarr.queued(), {self.sonarr.id_of(1, 1, n) for n in (3, 4, 5)})

    def test_a_second_viewer_starts_nothing_again(self):
        self.set_up()
        self.world.play(1, 1, 1)
        self.loop(2)
        self.world.calls.clear()
        self.world.play(1, 1, 2, user=BEN)
        self.loop(3)
        self.world.watch(1, 1, 1)
        self.world.watch(1, 1, 2, user=BEN)
        self.poll()
        self.assertEqual(self.sent(), [])
        self.assertEqual(self.row().trigger_episode, 1)

    def test_two_people_two_shows_take_turns(self):
        self.set_up(1, (4,))
        self.set_up(2, (4,))
        self.world.play(1, 1, 1)
        self.loop()
        self.world.play(2, 1, 1, user=BEN)
        self.loop(2)
        order = self.sab.order()
        self.assertEqual(sorted(order), ["1x1x3", "1x1x4", "2x1x3", "2x1x4"])
        self.assertEqual([n[-1] for n in order], ["3", "3", "4", "4"])
        self.assertEqual(order[0][0], "2", "of two equal ones the latest play is first")

    def test_who_and_what_does_not_count(self):
        self.set_up()
        self.world.play(1, 1, 1, user=GUEST)
        self.world.sessions += [
            {"UserId": ANNA, "UserName": "someone"},
            {"UserId": ANNA, "UserName": "someone", "NowPlayingItem": {"Type": "Movie", "Name": "Example Film"}},
            {"UserId": BEN, "UserName": "someone", "NowPlayingItem": {
                **self.world.item(1, 0, 1)}},
            {"UserId": BEN, "UserName": "someone", "NowPlayingItem": {
                **self.world.item(1, 1, 1), "IndexNumber": None, "ParentIndexNumber": None}}]
        self.loop(3)
        self.poll()
        self.assertEqual((self.sent(), self.unlocked()), ([], set()))
        self.small()

    def test_nobody_watches_nothing_is_read_from_sonarr(self):
        self.set_up()
        for sessions in ([], [{"UserId": ANNA, "UserName": "idle"}],
                         [{"UserId": GUEST, "NowPlayingItem": self.world.item(1, 1, 1)}],
                         [{"UserId": ANNA, "NowPlayingItem": {"Type": "Movie", "Name": "Example Film"}}]):
            with self.subTest(sessions):
                self.world.sessions = sessions
                self.world.calls.clear()
                self.step("playback")
                self.assertEqual([c.service for c in self.world.calls], ["jellyfin"])

    def test_a_season_without_a_row_opens_only_on_episode_one(self):
        """Shows from before the update, also while a new one waits."""
        self.set_up(2, (8,))
        self.show(1, on="files")
        for i, e in self.sonarr.episodes.items():
            if e["seasonNumber"] == 2:
                e.update(hasFile=e["episodeNumber"] < 4, monitored=e["episodeNumber"] < 4)
        with self.conn:
            self.conn.execute("INSERT INTO processed_series (sonarr_id, title, processed_at, status) "
                              "VALUES (1, 'Example Show 1', ?, 'done')", (db.iso(START - timedelta(days=90)),))
        self.world.play(1, 2, 3)
        self.loop(2)
        self.assertEqual((self.sent(), self.starts()), ([], {(2, 1): "waiting"}))
        self.world.play(1, 2, 1)
        self.loop(2)
        self.whole(season=2)
        self.assertEqual(self.sab.order(), [f"1x2x{n}" for n in (4, 5, 6, 7, 8)])
        self.assertEqual((self.row(season=2).kind, self.starts()),
                         ("unlock", {(1, 2): "fetching", (2, 1): "waiting"}))

    def test_sonarr_or_jellyfin_without_an_answer(self):
        self.set_up()
        self.world.play(1, 1, 1)
        for service, path in (("sonarr", "/series"), ("jellyfin", "/Sessions"), ("sonarr", "/episode")):
            for bad in BAD_ANSWERS:
                with self.subTest(path, bad=bad), self.world.broken("GET", path, bad):
                    self.loop(tolerate=True)
                    self.assertFalse(self.searches("EpisodeSearch"))
                    self.assertNotEqual(self.starts()[1, 1], "done")
        self.hours(1)
        self.whole()
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST])

    def test_one_after_the_last_of_the_first(self):
        self.set(trigger="last-start")
        self.set_up()
        self.world.play(1, 1, 1)
        self.loop(2)
        self.poll()
        self.world.stop()
        self.world.watch(1, 1, 1)
        self.poll()
        self.small()
        self.world.play(1, 1, 2)
        self.loop()
        self.whole()

    def test_last_start_also_when_the_loop_missed_it(self):
        self.set(trigger="last-start")
        for how in ("in the activity log", "watched"):
            with self.subTest(how):
                self.move_in()
                self.set_up()
                self.wait(minutes=20)
                if how == "watched":
                    self.world.watch(1, 1, 2)
                else:
                    self.world.note("ep-1-1-2")
                self.poll()
                self.whole()

    def test_last_start_opens_a_preview_with_its_only_episode(self):
        """Else it could never be opened."""
        self.set(trigger="last-start")
        self.set_up()
        self.world.play(1, 2, 1)
        self.loop()
        self.whole(season=2)
        self.small()

    def test_only_once_watched(self):
        self.set(trigger="watched")
        self.set_up()
        self.world.play(1, 1, 1)
        self.loop(2)
        self.world.play(1, 1, 2)
        self.loop(2)
        self.wait(minutes=30)
        self.poll()
        self.small()
        self.world.watch(1, 1, 1)
        self.poll()
        self.whole()

    def test_a_season_that_came_after_the_one_before(self):
        """Opened by three quarters of season 1 it is not urgent, until somebody presses Play in it."""
        for number, priority, label in ((1, "force", "Force"), (3, "force", "Force"), (1, "normal", "High")):
            with self.subTest(number, priority=priority):
                self.move_in()
                self.set(priority=priority)
                self.set_up(1, (4, 8))
                self.world.play(1, 1, 1)
                self.loop(2)
                self.world.stop()
                self.sonarr.finish()
                self.wait(hours=8)
                for n in (1, 2, 3):
                    self.world.watch(1, 1, n, hours=5 - n)
                self.poll()
                self.loop()
                self.sab.add("film", "High")
                self.assertEqual(set(self.sab.look().values()), {"High"})
                self.sonarr.finish("1x2x2", "1x2x3")
                self.world.play(1, 2, number)
                self.loop(3)
                self.assertEqual(self.sab.look(), {"film": "High", **{f"1x2x{n}": label for n in (4, 5, 6, 7, 8)}})
                if label == "Force":
                    self.assertEqual(self.sab.order(), [f"1x2x{n}" for n in (4, 5, 6, 7, 8)] + ["film"])
                self.assertEqual(self.row(season=2).trigger_episode, number)
                self.world.play(1, 2, 2, user=BEN)
                self.loop()
                self.assertEqual(self.row(season=2).trigger_episode, number, "only the first play counts")

    def test_a_first_episode_that_was_watched_and_deleted_stays_away(self):
        self.set(trigger="last-start")
        self.set_up()
        self.world.play(1, 1, 1)
        self.loop()
        self.world.stop()
        self.sonarr.delete_file(1, 1, 1)
        self.world.play(1, 1, 2)
        self.loop(3)
        self.assertEqual(self.sonarr.on(1, 1), set(range(2, 9)))
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST])
        self.sonarr.finish()
        self.loop(2, seconds=301)
        self.assertEqual(self.row().state, "done")

    def test_a_dry_run_says_it_once(self):
        self.set_up()
        self.world.play(1, 1, 1)
        with self.dry():
            self.loop(5)
        self.assertEqual([len(self.said(text)) for text in ("Would switch on and fetch", "Unlocking Example Show 1")],
                         [1, 1])

    def test_high_and_normal(self):
        for priority, label in (("high", "High"), ("normal", "Normal")):
            with self.subTest(priority):
                self.move_in()
                self.set(priority=priority)
                self.set_up()
                self.sab.add("film-heart", "Force")
                self.world.play(1, 1, 1)
                self.loop(3)
                self.world.stop()
                self.world.watch(1, 1, 1)
                self.poll()          # the weekly boost must keep off a season that is being fetched
                self.assertEqual(self.sab.look(), {"film-heart": "Force", **{f"1x1x{n}": label for n in REST}})
                self.assertEqual(self.row().priority, priority)

    def test_the_old_note_of_boosts_is_not_written_any_more(self):
        self.set_up()
        self.world.play(1, 1, 1)
        self.loop(3)
        self.poll()
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM priority_boosts").fetchone(), (0,))


# --------------------------------------------------------------- plays the loop missed
class RecentPlaysTests(StartCase):
    def setUp(self):
        super().setUp()
        self.set_up()
        self.wait(hours=2)

    def test_a_short_play(self):
        self.world.note("ep-1-1-2", minutes=9)
        self.poll()
        self.whole()
        self.assertEqual((self.row().trigger_episode, len(self.searches("SeasonSearch"))), (2, 1))
        self.loop(2)
        self.poll()
        self.assertEqual(len(self.searches()), 1)
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST])
        self.small(season=2, episodes=(1,))

    def test_only_the_season_that_was_played(self):
        self.world.note("ep-1-3-1", user=BEN, minutes=9)
        self.poll()
        self.whole(season=3)
        self.small()

    def test_what_does_not_count(self):
        self.world.note("ep-1-1-1", kind="VideoPlaybackStopped")
        self.world.note("ep-1-1-1", user=GUEST)
        self.world.note("ep-1-1-1", hours=5)           # before the show was set up
        self.world.note("film-7")
        self.world.note("ep-1-0-1")
        self.world.note("ep-77-1-1")                   # gone from Jellyfin
        self.poll()
        self.assertEqual(self.sent(), [])
        self.small()

    def test_a_play_that_only_the_log_filter_lets_through_hides_no_other(self):
        for minutes in range(1, 30):
            self.world.note("ep-1-1-1", kind="VideoPlaybackStopped", minutes=minutes)
        self.world.note("ep-1-1-1", minutes=40)
        self.poll()
        self.whole()

    def test_waiting_for_watched_the_log_is_not_a_reason(self):
        self.set(trigger="watched")
        self.world.note("ep-1-1-1")
        self.poll()
        self.small()

    def test_nobody_waits_and_the_log_is_not_read(self):
        self.poll()
        self.assertTrue(self.world.reads("/System/ActivityLog/Entries"))
        with self.conn:
            self.conn.execute("DELETE FROM season_starts")
            self.conn.execute("DELETE FROM app_state WHERE key LIKE 'small-start:%'")
        self.world.calls.clear()
        self.poll()
        self.assertEqual(self.world.reads("/System/ActivityLog/Entries"), [])

    def test_an_unreadable_log_changes_nothing(self):
        self.poll()
        self.world.calls.clear()
        self.world.note("ep-1-1-1")
        for path in ("/System/ActivityLog/Entries", "/Items"):
            for bad in BAD_ANSWERS:
                with self.subTest(path, bad=bad), self.world.broken("GET", path, bad):
                    self.poll(tolerate=True)
                    self.assertEqual(self.sent(), [])
        self.poll()
        self.whole()


# --------------------------------------------------------------- watched episodes
class ProgressTests(StartCase):
    def test_any_watched_episode(self):
        for number in (1, 2):
            with self.subTest(number):
                self.move_in()
                self.set_up()
                self.wait(hours=1)
                self.world.watch(1, 1, number, minutes=10)
                self.poll()
                self.whole()
                self.loop(2)
                self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST])

    def test_a_watched_preview(self):
        self.set_up()
        self.world.watch(1, 2, 1, user=BEN)
        self.poll()
        self.whole(season=2)
        self.small()

    def marked_shows(self, *minutes):
        """The first episode of one show after the other, marked so many minutes apart."""
        self.move_in()
        for sid, _ in enumerate(minutes, 1):
            self.set_up(sid, (8,))
        self.wait(hours=1)
        for sid, at in enumerate(minutes, 1):
            self.world.watch(sid, 1, 1, minutes=30 - at)

    def test_many_shows_marked_at_once_are_ignored(self):
        self.marked_shows(0, 0.5, 1, 1.5)
        self.poll()
        self.restart()
        self.wait(hours=5)
        self.poll()                  # the same answer every time
        for sid in (1, 2, 3, 4):
            self.small(sid)
        self.world.watched.pop(0)    # then somebody really watches one of them
        self.world.watch(1, 1, 1)
        self.poll()
        self.whole(1)
        for sid in (2, 3, 4):
            self.small(sid)

    def test_two_at_once_or_three_far_apart_count(self):
        for minutes in ((0, 1), (0, 5, 10)):
            with self.subTest(minutes):
                self.marked_shows(*minutes)
                self.poll()
                for sid, _ in enumerate(minutes, 1):
                    self.whole(sid)

    def test_a_show_marked_as_watched_is_no_play(self):
        """Nobody watches episodes of five seasons in the same minute."""
        self.set_up(1, (8,) * 5)
        self.wait(hours=1)
        for season, number in ((1, 1), (1, 2), (2, 1), (3, 1), (4, 1), (5, 1)):
            self.world.watch(1, season, number, minutes=10)
        self.poll()
        self.loop(2)
        self.hours(1)
        self.assertEqual((self.unlocked(), self.sab.order()), (set(), []))
        self.world.play(1, 3, 1)
        self.loop()
        self.assertEqual(self.unlocked(), {(1, 3)})

    def test_somebody_elses_marks_do_not_hide_a_real_play(self):
        self.set(trigger="watched")
        for plays, marks in ((ANNA, BEN), (BEN, ANNA)):
            with self.subTest(plays):
                self.move_in()
                for sid in (1, 2, 3):
                    self.set_up(sid, (8,))
                self.wait(hours=1)
                self.world.watch(1, 1, 1, user=plays, minutes=12)
                for sid in (1, 2, 3):
                    self.world.watch(sid, 1, 1, user=marks, minutes=10)
                self.poll()
                self.whole(1)
                self.small(2)
                self.small(3)

    def test_a_huge_library_marked_at_once(self):
        """The same answer as counting every window anew, in one go through the list."""
        start = datetime(2027, 1, 1, tzinfo=timezone.utc)
        rnd = random.Random(7)
        for _ in range(200):
            plays = [(rnd.choice("abcde"), start + timedelta(seconds=rnd.randrange(1500))) for _ in range(25)]
            ordered = sorted(plays, key=lambda play: play[1])
            slow = {play for end in ordered for window in [
                [p for p in ordered if timedelta() <= end[1] - p[1] <= season_starts.MARKED_WITHIN]]
                if len({show for show, _ in window}) >= 3 for play in window}
            self.assertEqual(season_starts.marked_together(plays), slow)
        many = [(n // 10, start + timedelta(milliseconds=5 * n)) for n in range(20000)]
        began = time.process_time()
        self.assertEqual(len(season_starts.marked_together(many)), 20000)
        self.assertLess(time.process_time() - began, 2)

    def old_marks(self, days=300):
        """Jellyfin still knows from an earlier life of the shows that all of it was watched."""
        self.world.watched = [w for w in self.world.watched if w[1].get("real")]
        for e in self.sonarr.episodes.values():
            if e["hasFile"]:
                self.world.watch(e["seriesId"], e["seasonNumber"], e["episodeNumber"], days=days)

    def test_marks_from_an_earlier_life_open_nothing(self):
        for first, last, seasons in ((4, True, (6,) * 4), (2, False, (2, 8, 8)), (2, False, (8,) * 4)):
            with self.subTest(first=first, seasons=seasons):
                self.move_in()
                self.set(first=first, last=last)
                self.set_up(1, seasons)
                before = self.unlocked()
                for _ in range(6):
                    self.old_marks()
                    self.poll()
                    self.loop(2)
                    self.sonarr.finish()
                self.assertEqual(self.unlocked(), before)
                self.assertEqual([self.sonarr.files(1, n) for n in range(2, len(seasons) + 1)],
                                 [{1}] * (len(seasons) - 1))

    def test_one_play_brings_one_season_whatever_is_marked(self):
        self.set_up(1, (8,) * 4)
        self.world.play(1, 1, 1)
        for _ in range(6):
            self.loop(2)
            self.sonarr.finish()
            self.old_marks()
            self.poll()
        self.assertEqual([len(self.sonarr.files(1, n)) for n in (1, 2, 3, 4)], [8, 1, 1, 1])

    def test_a_marked_list_does_not_open_the_next_seasons(self):
        self.set(first=4, last=True)
        for sid in (1, 2, 3, 4):
            self.set_up(sid, (6, 6))
        self.wait(hours=1)
        for sid in (1, 2, 3, 4):
            for n in (1, 2, 3, 4, 6):
                self.world.watch(sid, 1, n, minutes=5)
        self.poll()
        self.loop(2)
        self.assertEqual((self.unlocked(), self.sab.order()), (set(), []))

    def test_a_marked_list_of_older_shows_is_remembered(self):
        """One of them is really watched later: then only two still carry the time of the marks."""
        for sid in (1, 2, 3):
            self.show(sid, (8, 8), added=-90)
            ma.mark_series_done(self.conn, sid, f"Example Show {sid}")
            self.world.watch(sid, 2, 1, minutes=5)
        self.poll()
        self.assertEqual(self.unlocked(), set())
        self.restart()
        self.wait(days=1)
        self.world.watched.pop(0)
        self.world.watch(1, 2, 1)
        self.poll()
        self.assertEqual(self.unlocked(), {(1, 2)})

    def test_three_episodes_of_one_show_are_no_marking_of_many(self):
        self.set(first=3)
        self.set_up(1, (8,))
        for n in (1, 2, 3):
            self.world.watch(1, 1, n)
        self.poll()
        self.whole()

    def open_first_season(self):
        self.set_up()
        self.world.play(1, 1, 1)
        self.loop()
        self.world.stop()
        self.sonarr.finish()
        self.loop()
        self.wait(hours=10)  # what follows is watched after the set-up
        self.world.calls.clear()

    def test_three_quarters_open_the_next_season_without_pushing_ahead(self):
        self.open_first_season()
        for n in (1, 2, 3, 4, 5):
            self.world.watch(1, 1, n, hours=9 - n)
        self.poll()
        self.small(season=2, episodes=(1,))
        self.world.watch(1, 1, 6)
        self.poll()
        self.loop(2)
        self.whole(season=2)
        self.small(season=3, episodes=(1,))
        self.assertEqual(self.sab.look(), {f"1x2x{n}": "High" for n in range(2, 9)})
        self.assertEqual(self.row(season=2).priority, "high")

    def test_a_preview_deleted_unplayed_comes_back_when_the_season_opens(self):
        """Nobody has watched it: the 75% rule opened the season, not a play in it."""
        self.open_first_season()
        self.sonarr.delete_file(1, 2, 1)
        for n in range(1, 7):
            self.world.watch(1, 1, n)
        self.poll()
        self.loop(2)
        self.whole(season=2)
        self.assertIn("1x2x1+", self.sab.look())  # its second download

    def test_a_file_with_two_episodes_counts_as_two(self):
        self.open_first_season()
        for n in (1, 3):
            self.world.watch(1, 1, n, end=n + 1, hours=1)
        self.poll()
        self.small(season=2, episodes=(1,))
        self.world.watch(1, 1, 5, end=6)
        self.poll()
        self.whole(season=2)

    def test_the_next_season_also_opens_without_previews(self):
        self.set(previews=False)
        self.open_first_season()
        for n in range(1, 8):
            self.world.watch(1, 1, n)
        self.poll()
        self.whole(season=2)

    def test_one_show_that_fails_does_not_stop_the_others(self):
        for bad in (Answer(500, {}), DOWN, Answer(200, None)):
            with self.subTest(bad):
                self.move_in()
                for sid in (1, 2, 3):
                    self.set_up(sid, (8,))
                self.wait(hours=1)
                for sid in (1, 2, 3):
                    self.world.watch(sid, 1, 1, minutes=10 * sid)
                with self.world.broken("GET", "/episode", bad, seriesId=1):
                    self.poll(tolerate=True)
                if bad is DOWN:  # Sonarr is away: asking for the other shows would only take longer
                    self.poll()
                self.whole(2)
                self.whole(3)
                self.hours(1)
                self.whole(1)

    def test_a_season_switch_that_could_not_be_set_is_tried_again(self):
        """Also if the rest has arrived meanwhile: else episodes announced later never come."""
        self.set_up(1, (8,))
        self.world.play(1, 1, 1)
        with self.world.broken("POST", "/seasonpass", Answer(500, {})):
            self.loop(3, tolerate=True)
            self.sonarr.rss()
            self.sonarr.finish()
            self.loop(3, tolerate=True)
        self.assertEqual(self.flags(), set())
        self.hours(1)
        self.whole()
        self.sonarr.finish()
        self.loop(2, seconds=301)
        self.assertEqual(self.starts(), {(1, 1): "done"})


# ------------------------------------------------------------------- the claim
class ClaimTests(StartCase):
    def claim(self, conn=None, season=1, by="playback:someone", priority="force", episode=1):
        return season_starts.claim(conn or self.conn, 1, season, "Example Show 1", by, priority, episode)

    def test_the_first_one_wins(self):
        self.set_up()
        self.assertIs(self.claim(episode=2), True)
        self.assertIs(self.claim(by="somebody else", priority="high"), False)
        row = self.row()
        self.assertEqual((row.state, row.triggered_by, row.priority, row.trigger_episode),
                         ("fetching", "playback:someone", "force", 2))
        self.assertEqual(self.unlocked(), {(1, 1)})
        self.assertFalse(self.conn.in_transaction)

    def test_a_season_nobody_prepared(self):
        self.assertTrue(self.claim(season=4))
        self.assertEqual((self.row(season=4).kind, self.row(season=4).state), ("unlock", "fetching"))
        self.assertEqual(set(season_starts.fetching(self.conn)), {(1, 4)})

    def test_a_season_that_was_unlocked_before(self):
        with self.conn:
            self.conn.execute("INSERT INTO unlocked_seasons VALUES (1, 1, 'initial_setup', ?)", (db.iso(START),))
        self.assertFalse(self.claim())
        self.assertEqual(self.starts(), {})
        self.assertEqual(self.conn.execute("SELECT unlocked_by FROM unlocked_seasons").fetchone(), ("initial_setup",))

    def test_the_lists(self):
        self.set_up(1)
        self.set_up(2, (8,))
        self.assertEqual(set(season_starts.waiting(self.conn)), {(1, 1), (1, 2), (1, 3), (2, 1)})
        self.assertEqual(set(season_starts.waiting(self.conn, 2)), {(2, 1)})
        self.claim()
        self.assertEqual(set(season_starts.waiting(self.conn, 1)), {(1, 2), (1, 3)})
        found = season_starts.fetching(self.conn)
        self.assertEqual(set(found), {(1, 1)})
        self.assertEqual((found[1, 1]["title"], found[1, 1]["season_number"]), ("Example Show 1", 1))

    def test_only_waiting_rows_are_dropped(self):
        self.set_up(1)
        self.set_up(2, (8,))
        self.claim()
        season_starts.drop_waiting(self.conn, 1)
        self.assertEqual(self.starts(), {(1, 1): "fetching", (2, 1): "waiting"})

    def test_several_connections_at_once(self):
        """Poll, playback loop and `docker exec` are processes of their own."""
        gate, wins, errors = threading.Barrier(4), [], []

        def race(name):
            conn = db.connect()
            try:
                for season in range(1, 21):
                    gate.wait(5)
                    if self.claim(conn, season, by=name):
                        wins.append((season, name))
            except Exception as e:
                errors.append(e)
                gate.abort()
            finally:
                conn.close()

        threads = [threading.Thread(target=race, args=(f"process {n}",)) for n in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(20)
        self.assertEqual(errors, [])
        self.assertEqual(sorted(season for season, _ in wins), list(range(1, 21)))
        self.assertEqual({(s, self.row(season=s).triggered_by) for s in range(1, 21)}, set(wins))

    def nested(self, act, other):
        """Run act() again and again, each time with other() as a whole in a second process
        at another of its requests. Yields after each."""
        at, done = 0, False
        while not done:
            self.move_in()
            count, done = [0], True

            def before(call):
                nonlocal done
                count[0] += 1
                if count[0] == at + 1:
                    done, self.world.before, mine = False, None, self.conn
                    self.conn = ma.init_db()
                    try:
                        other()
                    finally:
                        self.conn.close()
                        self.conn = mine

            act(lambda: setattr(self.world, "before", before))
            self.world.before = None
            yield at
            at += 1
            self.assertLess(at, 60)

    def test_poll_and_loop_meet_at_any_request(self):
        def act(watch_from_here):
            self.set_up(1, (4, 4))
            self.world.play(1, 1, 1)
            self.world.watch(1, 1, 1)
            watch_from_here()
            self.loop()

        for at in self.nested(act, self.poll):
            with self.subTest(at=at):
                self.loop(2)
                self.whole(episodes=4)
                self.assertEqual([c["name"] for c in self.searches()], ["SeasonSearch"])
                self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4"])
        self.assertGreater(at, 5)

    def test_the_other_way_round(self):
        """The poll has claimed the season; the loop takes over the fetching in the middle of it."""
        def act(watch_from_here):
            self.set_up(1, (4,))
            self.poll()
            self.world.watch(1, 1, 1)
            watch_from_here()
            self.poll()

        for at in self.nested(act, self.loop):
            with self.subTest(at=at):
                self.loop(2)
                self.whole(episodes=4)
                self.assertEqual([c["name"] for c in self.searches()], ["SeasonSearch"])
                self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4"])
        self.assertGreater(at, 8)

    def test_webhook_and_poll_meet_at_any_request(self):
        def act(watch_from_here):
            self.show(1, (4, 4))
            watch_from_here()
            ma.process_single_series(self.conn, 1)

        for at in self.nested(act, self.poll):
            with self.subTest(at=at):
                self.poll()
                self.small()
                self.assertEqual([s for s in self.sent() if "Search" in s], ["EpisodeSearch 1x1 1x2 2x1"])


# ------------------------------------------------------------ fetching the rest
class FetchTests(StartCase):
    def opened(self, *seasons, missing=(), **kwargs):
        """A show whose season 1 was started just now. missing: episodes no indexer has."""
        self.set_up(1, *(seasons or ((8,),)), **kwargs)
        self.sonarr.unfindable = {self.sonarr.id_of(1, 1, n) for n in missing}
        self.world.play(1, 1, 1)
        self.loop()
        self.world.stop()

    def test_one_step_at_a_time(self):
        self.set_up(1, (8,))
        self.assertTrue(season_starts.claim(self.conn, 1, 1, "Example Show 1", "someone", "force", 1))
        row = season_starts.fetching(self.conn)[1, 1]
        self.assertEqual(season_starts.advance(self.conn, ma, row, self.session), "fetching")
        self.whole()
        self.assertEqual(len(self.searches()), 1)
        self.sonarr.finish()
        self.assertEqual(season_starts.advance(self.conn, ma, season_starts.fetching(self.conn)[1, 1]), "done")
        self.assertEqual((self.starts(), season_starts.fetching(self.conn)), ({(1, 1): "done"}, {}))
        self.assertEqual(len(self.searches()), 1)

    def test_a_refused_search_is_repeated_at_the_next_pass(self):
        """Not only after the half hour that a search without a result gets."""
        for bad in (Answer(500, {}), Answer(429, {}), DOWN):
            with self.subTest(bad):
                self.move_in()
                self.set_up(1, (8,))
                self.world.play(1, 1, 1)
                with self.world.broken("POST", "/command", bad):
                    self.loop(2, tolerate=True)
                self.assertIsNone(self.row().searched_at)
                self.loop(2)
                self.assertEqual([c["name"] for c in self.searches()], ["SeasonSearch"])
                self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST])

    def test_how_many_are_left(self):
        for sid in (1, 2):
            self.set_up(sid, (8,))
            season_starts.claim(self.conn, sid, 1, f"Example Show {sid}", "someone", "force", 1)
        self.assertEqual(self.step("season-fetch"), 2)
        self.sonarr.finish(*[f"1x1x{n}" for n in REST])
        self.assertEqual(self.step("season-fetch"), 1)
        self.sonarr.finish()
        self.assertEqual(self.step("season-fetch"), 0)

    def test_the_connection_of_the_loop_is_used(self):
        self.set_up(1, (8,))
        self.world.play(1, 1, 1)
        self.loop(2)
        self.assertEqual({c.session is self.session for c in self.world.calls}, {True})

    def test_a_shutdown_ends_it_between_two_seasons(self):
        for sid in (1, 2, 3):
            self.set_up(sid, (8,))
            season_starts.claim(self.conn, sid, 1, f"Example Show {sid}", "someone", "force", 1)
        stop = threading.Event()
        self.world.after = lambda call: stop.set() if "/command" in call.path else None
        season_starts.drive(self.conn, ma, self.session, stop)
        self.assertEqual(len(self.searches()), 1)
        self.world.after = None
        season_starts.drive(self.conn, ma, self.session, threading.Event())
        self.assertEqual(len(self.searches()), 3)

    def test_what_nobody_has_is_searched_again_less_and_less_often(self):
        self.opened(missing=(4, 6))
        self.sonarr.finish()
        times = [self.clock.ahead - 45]
        for _ in range(int(2 * 24 * 60 / 5)):
            before = len(self.searches())
            self.step("season-fetch")
            times += [self.clock.ahead] * (len(self.searches()) - before)
            self.wait(minutes=5)
        gaps = [(b - a) / 3600 for a, b in zip(times, times[1:])]
        self.assertEqual({self.world.wire(c) for c in self.world.calls if "/command" in c.path},
                         {"SeasonSearch 1", "EpisodeSearch 1x4 1x6"})
        for gap, least in zip(gaps, (0.5, 3, 12, 24)):
            self.assertTrue(least <= gap <= least + 0.35, gaps)
        self.assertEqual(len(gaps), 4, gaps)
        self.assertEqual(self.row().state, "fetching")

    def test_a_clock_that_was_ahead_for_a_while(self):
        self.opened(missing=(4,))
        self.sonarr.finish()
        self.wait(days=1)
        self.loop(2)
        self.clock.ahead -= 86400
        before = len(self.searches())
        self.loop(2)
        self.assertEqual(len(self.searches()), before + 1)
        self.loop(20)
        self.assertEqual(len(self.searches()), before + 1, "and then at the usual pace")

    def test_found_at_a_later_search_it_goes_on_top(self):
        self.opened(missing=(4,))
        self.sonarr.finish("1x1x3")
        self.sonarr.unfindable.clear()
        self.wait(minutes=31)
        self.loop(2)
        self.assertEqual(self.sab.order(), ["1x1x4", "1x1x5", "1x1x6", "1x1x7", "1x1x8"])

    def test_at_most_ten_and_in_order(self):
        self.opened((16,), missing=range(3, 17))
        self.wait(minutes=31)
        self.loop()
        self.assertEqual(self.sent()[-1], "EpisodeSearch " + " ".join(f"1x{n}" for n in range(3, 13)))

    def test_what_is_in_the_queue_is_not_searched_again(self):
        self.opened()
        self.sonarr.filler(250)
        self.hours(30, every=60)
        self.assertEqual([c["name"] for c in self.searches()], ["SeasonSearch"])
        self.assertEqual(self.starts(), {(1, 1): "fetching"})

    def test_a_deleted_or_switched_off_episode_stays_away(self):
        self.opened(missing=(8,))
        self.sonarr.finish()
        self.sonarr.delete_file(1, 1, 3)
        self.sonarr.episodes[self.sonarr.id_of(1, 1, 8)]["monitored"] = False
        self.hours(2)
        self.assertEqual(self.sonarr.on(1, 1), {1, 2, 4, 5, 6, 7})
        self.assertEqual((len(self.searches()), self.starts()), (1, {(1, 1): "done"}))

    def test_unknown_is_not_empty(self):
        self.opened(missing=(5,))
        self.wait(minutes=31)
        before = self.row()
        for paths in (("/queue", "/queue/details"), ("/episode",)):
            for bad in BAD_ANSWERS:
                with self.subTest(paths, bad=bad), contextlib.ExitStack() as stack:
                    for path in paths:
                        stack.enter_context(self.world.broken("GET", path, bad))
                    self.step("season-fetch", tolerate=True)
                    self.wait(minutes=6)
                    self.assertEqual((len(self.searches()), self.row().state, self.row().search_rounds),
                                     (1, "fetching", before.search_rounds))
        self.loop()
        self.assertEqual(self.sent()[-1], "EpisodeSearch 1x5")

    def test_after_seven_days_it_ends_with_one_warning(self):
        self.opened(missing=(5,))
        self.sonarr.finish()

        def hours(count):
            for _ in range(count):
                self.step("season-fetch")
                self.wait(hours=1)

        hours(6 * 24 + 20)
        self.assertEqual(self.starts(), {(1, 1): "fetching"})
        self.lines.clear()
        hours(10)
        self.assertEqual(self.starts(), {(1, 1): "done"})
        self.assertEqual(len(self.said("Example Show 1", logging.WARNING)), 1)
        searches = len(self.searches())
        self.sonarr.unfindable.clear()
        hours(30)
        self.assertEqual((len(self.searches()), len(self.said("Example Show 1", logging.WARNING))), (searches, 1))
        self.whole()

    def test_older_ones_are_looked_at_every_five_minutes(self):
        self.opened()

        def asked():
            before = len(self.world.calls)
            self.step("season-fetch")
            return [c for c in self.world.calls[before:] if c.service == "sonarr"]

        for _ in range(4):
            self.wait(seconds=45)
            self.assertTrue(asked())
        self.wait(minutes=30)
        self.assertTrue(asked())
        for _ in range(4):
            self.wait(seconds=45)
            self.assertEqual(asked(), [])
        self.wait(minutes=3)
        self.assertTrue(asked())

    def test_nothing_to_fetch_nothing_is_read(self):
        self.set_up()
        self.world.calls.clear()
        self.assertEqual(self.step("season-fetch"), 0)
        self.assertEqual(self.world.calls, [])

    def test_sabnzbd_away_for_a_day(self):
        self.set_up(1, (8,))
        self.sab.down = True
        self.world.play(1, 1, 1)
        self.hours(24, every=30)
        self.assertEqual((self.starts(), len(self.sonarr.queue)), ({(1, 1): "fetching"}, 6))
        self.assertEqual([s for s in self.sent() if "grab" in s], [])
        self.assertEqual(len(self.searches()), 1, "a waiting release is in the queue")
        self.sab.down = False
        for _ in range(12):
            before = len(self.sent())
            self.loop(seconds=301)
            grabs = [s for s in self.sent()[before:] if "grab" in s]
            self.assertEqual(len(grabs), len(set(grabs)), "each at most once in a pass")
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST])
        self.sonarr.finish()
        self.loop(2, seconds=301)
        self.assertEqual(self.starts(), {(1, 1): "done"})

    def test_only_waiting_releases_of_this_season_are_sent(self):
        self.opened()
        other = {"id": 99, "seriesId": 777, "episodeId": 5_000_000, "title": "Other", "status":
                 "downloadClientUnavailable"}
        delayed = {"id": 98, "seriesId": 1, "episodeId": self.sonarr.id_of(1, 1, 8), "title": "Release 1x1x8",
                   "status": "delay", "seasonNumber": 1}
        self.sonarr.queue += [other, delayed]
        self.loop(4)
        self.assertEqual([s for s in self.sent() if "grab" in s], [])

    def test_a_show_that_was_removed_meanwhile(self):
        self.show(2, on="files", added=-90)
        with self.conn:
            self.conn.execute("INSERT INTO processed_series VALUES (2, 'Example Show 2', ?, 'done')", (db.iso(),))
        self.opened()
        self.sonarr.remove(1)
        self.loop(3, tolerate=True)
        self.poll()
        self.loop(2)
        self.assertEqual((self.starts(), len(self.searches())), ({}, 1))


# --------------------------------------------------------- a crash at every request
class CrashTests(StartCase):
    """Whatever ends the work, and wherever: soon after, everything is as it should be."""

    HOW = ("killed before", "killed after", "refused", "answer lost", "time is up")

    def crash(self, prepare, act, settle):
        """Yields (how, number of the request) with the household settled again."""
        for how in self.HOW:
            at = 0
            while True:
                at += 1
                self.move_in()
                prepare()
                hit = self._arm(how, at)
                with contextlib.suppress(Killed), self.quiet():
                    act()
                self.world.before = self.world.after = None
                if not hit:
                    self.assertGreater(at, 2, "nothing was sent")
                    break
                if how.startswith("killed"):
                    self.restart()
                settle()
                yield how, at
                self.assertLess(at, 40)

    @contextlib.contextmanager
    def quiet(self):
        """What the scheduler does around a step that fails."""
        try:
            yield
        except NotImplementedError:
            raise
        except Exception:
            self.conn.rollback()

    def _arm(self, how, at):
        hit, count = [], [0]

        def reached(call):
            if not self.world.changes(call):
                return False
            count[0] += 1
            return count[0] == at

        def before(call):
            if how == "killed before" and reached(call):
                hit.append(call)
                raise Killed()
            if how == "refused" and (hit and self.world.changes(call) or reached(call)):
                hit.append(call)
                return Answer(503, {})  # and everything after it
            if how == "answer lost" and (hit and call.url == hit[0].url or reached(call)):
                hit.append(call)
                self.world._answer(call)
                return requests.exceptions.ReadTimeout("slow")

        def after(call):
            if how == "killed after" and reached(call):
                hit.append(call)
                raise Killed()
            if how == "time is up" and reached(call):
                hit.append(call)
                self.clock.advance(seconds=31)

        self.world.before, self.world.after = before, after
        return hit

    def test_the_first_play(self):
        def prepare():
            self.set_up(1, (6, 6))
            self.world.play(1, 1, 1)

        def act():
            for _ in range(3):
                for name in ("playback", "season-fetch", "force-queue"):
                    self.step(name, tolerate=True)
                self.wait(seconds=45)

        def settle():
            self.world.stop()
            self.hours(1)

        for how, at in self.crash(prepare, act, settle):
            with self.subTest(how, at=at):
                self.whole(episodes=6)
                self.assertEqual(self.sab.order(), ["1x1x3", "1x1x4", "1x1x5", "1x1x6"])
                self.assertEqual(set(self.sab.look().values()), {"Force"})
                self.small(season=2, episodes=(1,))
                self.sonarr.finish()
                self.loop(2, seconds=301)
                self.assertEqual(self.starts()[1, 1], "done")

    def test_a_new_show(self):
        def settle():
            self.wait(minutes=31)  # until then a set-up that was killed counts as running
            self.hours(0.6, every=15)

        for how, at in self.crash(lambda: self.show(1, (6, 6)), lambda: ma.run_webhook(1), settle):
            with self.subTest(how, at=at):
                self.small()
                self.small(season=2, episodes=(1,))
                self.assertEqual(sorted(self.sab.order()), ["1x1x1", "1x1x2", "1x2x1"])
                self.assertEqual((self.sonarr.looked_for(1, 1), self.sonarr.looked_for(1, 2)), ({1, 2}, {1}))
                self.assertEqual(self.sonarr.series[1]["monitorNewItems"], "none")
                self.assertTrue(ma.is_series_processed(self.conn, 1))

    def test_what_is_announced_later(self):
        def prepare():
            self.set_up(1, (1,), start=-3, ended=False)
            self.poll()
            self.sonarr.announce(1, 1, 2, -1)
            self.sonarr.announce(1, 1, 3, -0.5)
            self.sonarr.new_season(1, 2, [ep(1, -0.4), ep(2, 6)])

        for how, at in self.crash(prepare, ma.run_once, lambda: self.hours(1)):
            with self.subTest(how, at=at):
                self.small()
                self.small(season=2, episodes=(1,))
                self.assertEqual(sorted(self.sab.order()), ["1x1x2", "1x2x1"])

    def test_the_catch_up(self):
        def prepare():
            self.show(1, (6, 6), added=-90)
            for e in self.sonarr.episodes.values():
                e["hasFile"] = e["seasonNumber"] == 2 or e["seasonNumber"] == 1 and e["episodeNumber"] < 3
                e["monitored"] = e["hasFile"] or e["episodeNumber"] == 4

        def settle():
            self.wait(minutes=31)
            ma.run_catchup()
            self.loop(2)

        for how, at in self.crash(prepare, ma.run_catchup, settle):
            with self.subTest(how, at=at):
                self.small()
                self.assertIn((1, 2), self.unlocked())
                self.assertEqual((self.flags(), self.sab.order()), ({2}, []))


# --------------------------------------------------------------- the 15-minute look
class MaintainTests(StartCase):
    def test_first_episodes_nobody_had_are_searched_again(self):
        """Without them there is nothing to press Play on."""
        self.show(1, (8, 8))
        self.sonarr.unfindable = set(self.sonarr.episodes)
        ma.process_single_series(self.conn, 1)
        self.assertEqual(self.sab.order(), [])
        begun, times = self.clock.ahead, []
        for _ in range(9 * 24 * 4):
            before = len(self.searches())
            self.poll()
            times += [round((self.clock.ahead - begun) / 3600)] * (len(self.searches()) - before)
            self.wait(minutes=15)
        season_one = times[::2]
        self.assertEqual(season_one[:4], [3, 15, 39, 63], times)
        self.assertLessEqual(max(times), 7 * 24)
        self.small()

    def test_the_week_begins_when_the_set_up_works(self):
        """However long ago its first try failed."""
        for failing in (0, 5, 8 * 24):
            with self.subTest(failing):
                self.move_in()
                self.show(1, (8,))
                self.sonarr.unfindable = set(self.sonarr.episodes)
                if failing:
                    with self.world.broken("POST", "/command", Answer(500, {})):
                        ma.run_reprocess(1)
                    self.wait(hours=failing)
                ma.run_reprocess(1)
                self.sonarr.commands.clear()
                begun, times = self.clock.ahead, []
                for _ in range(30 * 4):
                    before = len(self.searches())
                    self.poll()
                    times += [round((self.clock.ahead - begun) / 3600)] * (len(self.searches()) - before)
                    self.wait(minutes=15)
                self.assertEqual(times, [3, 15])

    def test_only_what_is_really_missing_is_searched_again(self):
        self.show(1, (8, 8))
        self.sonarr.unfindable = {self.sonarr.id_of(1, 1, 2)}
        ma.process_single_series(self.conn, 1)
        self.sonarr.finish("1x1x1")          # 1x2x1 is still on its way
        self.wait(hours=4)
        self.sonarr.delete_file(1, 1, 1)
        self.sonarr.unfindable.clear()
        self.poll()
        self.assertEqual(self.sab.order(), ["1x2x1", "1x1x2"])
        self.sonarr.finish()
        self.world.play(1, 1, 2)
        self.loop(2)
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST])

    def test_new_items_are_switched_off_once(self):
        self.set_up()
        self.poll()
        self.assertEqual(self.sonarr.new_items, [(1, "none")])
        self.sonarr.series[1]["monitorNewItems"] = "all"  # somebody wants it otherwise
        self.poll()
        self.restart()
        self.poll()
        self.assertEqual(self.sonarr.new_items, [(1, "none")])

    def test_a_first_episode_that_is_announced_later(self):
        self.set_up(1, (1,), start=-3, ended=False)
        self.small(episodes=(1,))
        self.sonarr.announce(1, 1, 2, 4)
        self.poll()
        self.small()
        self.assertEqual(self.searches(), [], "it has not aired")
        self.sonarr.announce(1, 1, 3, 5)
        self.sonarr.announce(1, 1, 4, 6)
        self.wait(days=5.5)
        self.poll()
        self.sonarr.rss()
        self.small()
        self.assertEqual(self.sab.order(), ["1x1x2"])

    def test_aired_already_it_is_searched(self):
        self.set_up(1, (1,), start=-3, ended=False)
        self.sonarr.announce(1, 1, 2, -1)
        self.poll()
        self.small()
        self.assertEqual([s for s in self.sent() if "Search" in s], ["EpisodeSearch 1x2"])
        self.assertEqual(json.loads(self.row().wanted), [1, 2])
        self.poll()
        self.assertEqual(len(self.searches()), 1)

    def test_the_last_one_once_it_is_known(self):
        self.set(last=True)
        self.set_up(1, (6,), start=-8, every=7, ended=False)
        self.poll()
        self.small()
        last = self.sonarr.episodes[self.sonarr.id_of(1, 1, 6)]
        self.sonarr.episodes[self.sonarr.id_of(1, 1, 3)]["finaleType"] = "midseason"
        self.poll()
        self.small()
        self.wait(days=28)
        last["finaleType"] = "season"
        self.poll()
        self.small(episodes=(1, 2, 6))
        self.assertEqual([s for s in self.sent() if "Search" in s], ["EpisodeSearch 1x6"])

    def test_the_last_one_is_not_wanted(self):
        self.set_up(1, (6,), start=-8, every=7, ended=False)
        self.sonarr.episodes[self.sonarr.id_of(1, 1, 6)]["finaleType"] = "season"
        self.wait(days=40)
        self.poll()
        self.small()

    def test_what_was_deleted_or_switched_off_never_comes_back(self):
        self.set_up(1, (8,), start=-20, ended=False)
        self.sonarr.delete_file(1, 1, 1)
        self.sonarr.episodes[self.sonarr.id_of(1, 1, 2)]["monitored"] = False
        for _ in range(4):
            self.poll()
            self.wait(days=1)
        self.sonarr.announce(1, 1, 9, 2)
        self.poll()
        self.small(episodes=())
        self.assertEqual(self.searches(), [])

    def test_a_season_switched_on_by_hand(self):
        self.set_up()
        self.wait(minutes=11)
        self.sonarr._season_pass({"series": [{"id": 1, "seasons": [{"seasonNumber": 1, "monitored": True}]}]})
        self.poll()
        self.loop(2)
        self.whole()
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST], "nobody has played: the natural order")
        self.small(season=2, episodes=(1,))
        self.assertTrue(self.row().triggered_by)

    def test_shortly_after_the_set_up_it_may_be_sonarr_itself(self):
        self.set_up(2, (8,))
        self.sonarr._season_pass({"series": [{"id": 2, "seasons": [{"seasonNumber": 1, "monitored": True}]}]})
        self.poll()
        self.assertEqual(self.starts()[2, 1], "waiting")
        self.assertEqual(self.sonarr.looked_for(2, 1), {1, 2})

    def test_a_new_season_starts_with_its_first_episode(self):
        self.set_up(1, (8,), ended=False)
        self.poll()
        self.sonarr.new_season(1, 2, [ep(1, 1), ep(2, 8)])
        self.poll()
        self.small(season=2, episodes=(1,))
        self.assertEqual((self.row(season=2).kind, self.searches()), ("preview", []))
        self.wait(days=1.5)
        self.sonarr.rss()
        self.assertEqual(self.sab.order(), ["1x2x1"])
        self.sonarr.finish()
        self.world.play(1, 2, 1)
        self.loop()
        self.whole(season=2, episodes=2)

    def test_a_new_season_that_has_aired_is_searched(self):
        self.set_up(1, (8,), ended=False)
        self.poll()
        self.sonarr.new_season(1, 2, [ep(1, -1), ep(2, 6)])
        self.poll()
        self.poll()
        self.assertEqual([s for s in self.sent() if "Search" in s], ["EpisodeSearch 2x1"])

    def test_a_new_season_while_the_first_is_done(self):
        self.set_up(1, (8,), ended=False)
        self.world.play(1, 1, 1)
        self.loop()
        self.world.stop()
        self.sonarr.finish()
        self.loop()
        self.poll()
        self.sonarr.new_season(1, 2, [ep(1, -1), ep(2, 6)])
        self.poll()
        self.whole()
        self.small(season=2, episodes=(1,))

    def test_a_new_season_without_previews(self):
        self.set(previews=False)
        self.set_up(1, (8,), ended=False)
        self.poll()
        self.sonarr.new_season(1, 2, [ep(1, -1), ep(2, 6)])
        self.poll()
        self.assertEqual((self.sonarr.on(1, 2), self.flags(), self.searches()), (set(), set(), []))

    def test_an_unreadable_sonarr_changes_nothing(self):
        self.set_up(1, (1,), start=-3, ended=False)
        self.poll()
        self.world.calls.clear()
        self.sonarr.announce(1, 1, 2, -1)
        before = self.starts()
        for path in ("/series", "/episode"):
            for bad in BAD_ANSWERS:
                with self.subTest(path, bad=bad), self.world.broken("GET", path, bad):
                    self.poll(tolerate=True)
                    self.assertEqual((self.sent(), self.starts()), ([], before))
        self.poll()
        self.small()

    def test_quiet_polls_send_nothing(self):
        self.set_up()
        self.poll()
        self.world.calls.clear()
        self.hours(5, every=15)
        self.assertEqual(self.world.sent, [])


# ------------------------------------------------------- shows from before the update
class ExistingShowsTests(StartCase):
    def old_library(self):
        """A database of v1.15.0, with every kind of show in it. Set up, but never with a row here."""
        with self.conn:
            self.conn.execute("DROP TABLE season_starts")
        self.show(1, (8, 8, 8), added=-90)                   # season 1 fetched, the others as previews
        for e in self.sonarr.episodes.values():
            e["hasFile"] = e["monitored"] = e["seasonNumber"] == 1 or e["seasonNumber"] > 1 and e["episodeNumber"] == 1
        self.show(2, (8, 8), added=-1, on="files")           # set up yesterday
        self.show(3, (3,), start=-15, every=7, added=-60, ended=False)  # weekly
        with self.conn:
            for sid, seasons in ((1, [1]), (2, [1, 2]), (3, [1])):
                self.conn.execute("INSERT INTO processed_series (sonarr_id, title, processed_at, status) VALUES "
                                  "(?, ?, ?, 'done')", (sid, f"Example Show {sid}", db.iso(START - timedelta(days=1))))
                self.conn.executemany("INSERT INTO unlocked_seasons VALUES (?, ?, 'initial_setup', ?)",
                                      [(sid, n, db.iso(START - timedelta(days=1))) for n in seasons])
        self.restart()

    def old_rows(self):
        self.conn.commit()
        return {t: self.conn.execute(f"SELECT * FROM {t} ORDER BY 1, 2").fetchall() for t in OLD_TABLES}

    def test_nothing_happens_to_them(self):
        self.old_library()
        before = self.old_rows(), copying.deepcopy(self.sonarr.episodes)
        self.hours(3, every=15)
        self.assertEqual((self.world.sent, self.starts()), ([], {}))
        self.assertEqual((self.old_rows(), self.sonarr.episodes), before)
        self.sonarr.new_season(1, 4, [ep(1, 3), ep(2, 10)])
        self.sonarr.announce(3, 1, 4, 6)
        self.poll()
        self.assertEqual((self.world.sent, self.starts()), ([], {}))
        self.assertEqual((self.sonarr.on(1, 4), self.sonarr.on(3, 1)), ({1, 2}, {1, 2, 3, 4}))

    def test_opening_a_season_does_not_make_it_a_new_show(self):
        """The row of an unlock must not bring the rules for new shows along."""
        self.old_library()
        self.world.play(1, 2, 1)
        self.loop(2)
        self.whole(season=2)
        self.assertEqual(self.sab.order(), [f"1x2x{n}" for n in range(2, 9)])
        self.sonarr.finish()
        self.sonarr.new_season(1, 4, [ep(1, 3), ep(2, 10)])
        self.world.calls.clear()
        self.hours(1)
        self.assertEqual((self.world.sent, self.sonarr.new_items), ([], []))
        self.assertEqual((self.sonarr.on(1, 4), self.starts()), ({1, 2}, {(1, 2): "done"}))

    def test_an_unlocked_season_is_left_alone_when_played(self):
        self.old_library()
        self.world.play(2, 1, 1)
        self.world.play(3, 1, 2, user=BEN)
        self.loop(2)
        self.assertEqual((self.world.sent, self.starts()), ([], {}))

    def test_a_season_the_repair_of_old_unlocks_looks_at(self):
        """What waits has its switch off on purpose; the repair must not take it for a victim."""
        self.set_up(1, (8,), start=-20, ended=False)
        db.del_state(self.conn, REPAIR_KEY)
        self.wait(days=3)
        self.poll()
        self.small()


class LookBackTests(StartCase):
    """New shows are looked for back to the last good poll."""

    def setUp(self):
        super().setUp()
        self.show(9, on="files", added=-90)  # an empty list of shows would be no good answer
        with self.conn:
            self.conn.execute("INSERT INTO processed_series VALUES (9, 'Example Show 9', ?, 'done')", (db.iso(),))

    def test_a_container_that_was_off_for_days(self):
        self.poll()
        self.wait(days=6)
        self.show(1, added=1.5)
        self.show(2, added=5)
        self.poll()
        self.small(1)
        self.small(2)

    def test_a_poll_that_could_not_read_the_shows_is_not_a_good_one(self):
        self.poll()
        self.wait(days=1)
        self.show(1, added=1)
        for _ in range(4):
            with self.world.broken("GET", "/series", Answer(500, {})):
                self.poll(tolerate=True)
            self.wait(days=1)
        self.poll()
        self.small()

    def test_the_hours_of_the_setting_are_the_least(self):
        self.poll()
        self.wait(hours=1)
        self.show(1, added=-1)       # restored from a backup: its date is older than the last poll
        self.poll()
        self.small()

    def test_the_first_poll_after_the_update_goes_by_the_setting(self):
        self.show(1, added=-4)
        self.show(2, added=-1)
        self.poll()
        self.assertEqual({sid for sid, _ in self.starts()}, {2})
        self.poll()
        self.assertEqual({sid for sid, _ in self.starts()}, {2})


# -------------------------------------------------------------------- catch-up
class MarkedInOneGoTests(StartCase):
    def test_one_of_three_marked_shows_is_played_later(self):
        """Its own date moves away. The other two must not look like single plays then."""
        for sid in (1, 2, 3):
            self.set_up(sid, (8,))
        self.wait(hours=1)
        for sid in (1, 2, 3):
            self.world.watch(sid, 1, 1)
        self.poll()
        for sid in (1, 2, 3):
            self.small(sid)
        self.wait(hours=5)
        self.world.watch(2, 1, 1)
        self.poll()
        self.whole(2)
        self.small(1)
        self.small(3)


class CatchUpTests(StartCase):
    def untracked(self, files, seasons=(8,), **kwargs):
        """A show nobody set up. files: {season: episodes that are there}"""
        self.show(1, seasons, added=-90, **kwargs)
        for e in self.sonarr.episodes.values():
            e["hasFile"] = e["episodeNumber"] in files.get(e["seasonNumber"], ())
            e["monitored"] = e["seasonNumber"] > 0
        for s in self.sonarr.series[1]["seasons"]:
            s["monitored"] = False
        ma.run_catchup()
        self.assertTrue(ma.is_series_processed(self.conn, 1))

    def test_only_the_first_episodes_are_there(self):
        for files in ((1,), (1, 2), (2,)):
            with self.subTest(files):
                self.move_in()
                self.untracked({1: files})
                self.assertEqual((self.starts(), self.unlocked(), self.flags()), ({(1, 1): "waiting"}, set(), set()))
                self.assertEqual(self.sonarr.on(1, 1) & set(REST), set())
                self.world.play(1, 1, files[0])
                self.loop()
                self.whole()

    def test_last_start_with_only_the_first_episode_there(self):
        self.set(trigger="last-start")
        self.untracked({1: (1,)})
        self.world.play(1, 1, 1)
        self.loop()
        self.whole()

    def test_more_or_all_of_it_is_there(self):
        for files in (range(1, 9), (1, 2, 3), (5,)):
            with self.subTest(files):
                self.move_in()
                self.untracked({1: files})
                self.assertEqual((self.starts(), self.unlocked(), self.flags()), ({}, {(1, 1)}, {1}))
                self.assertEqual(self.searches(), [])

    def test_all_that_has_aired_is_there(self):
        self.untracked({1: (1, 2)}, start=-8, every=7, ended=False)
        self.assertEqual((self.starts(), self.unlocked(), self.flags()), ({}, {(1, 1)}, {1}))

    def test_a_season_with_a_row_is_left_alone(self):
        self.set_up()
        self.world.play(1, 2, 1)
        self.loop()
        with self.conn:
            self.conn.execute("DELETE FROM processed_series")
        before = self.starts(), self.on(), self.flags()
        self.sonarr.commands.clear()
        ma.run_catchup()
        self.assertEqual((self.starts(), self.on(), self.flags()), before)
        self.assertEqual((self.unlocked(), self.searches()), ({(1, 2)}, []))


# ------------------------------------------------------------- the smaller commands
class CommandTests(StartCase):
    def test_reprocess_starts_small_again(self):
        self.set_up()
        self.world.watch(1, 1, 1)
        self.poll()
        self.loop()
        self.sonarr.finish("1x1x3", "1x1x4")
        self.wait(days=1)
        ma.run_reprocess(1)
        self.assertEqual((self.starts(), self.unlocked()), ({(1, n): "waiting" for n in (1, 2, 3)}, set()))
        self.assertEqual((self.sonarr.on(1, 1), self.flags()), ({1, 2, 3, 4}, set()))
        self.poll()
        self.assertEqual(self.starts()[1, 1], "waiting", "the old play does not count any more")

    def watched_before(self, added=-90, **ago):
        """An older show, all of it watched long ago and deleted since."""
        self.show(1, (8, 8, 8), added=added)
        ma.mark_series_done(self.conn, 1, "Example Show 1")
        for season in (1, 2, 3):
            for n in range(1, 9):
                self.world.watch(1, season, n, **(ago or {"days": 60}))

    def test_reprocess_that_fails_is_done_again_and_old_plays_do_not_count(self):
        self.watched_before()
        with self.world.broken("POST", "/command", Answer(500, {})):
            ma.run_reprocess(1)
            self.poll(tolerate=True)
            looked = db.get_state(self.conn, ma.NEW_SERIES_KEY)
            self.wait(hours=1)
            self.poll(tolerate=True)
            self.assertGreater(db.get_state(self.conn, ma.NEW_SERIES_KEY), looked, "one old show does not hold it")
        self.assertEqual(self.unlocked(), set())
        self.poll()
        self.poll()
        self.small()
        self.assertEqual(self.sab.order(), ["1x1x1", "1x1x2", "1x2x1", "1x3x1"])
        self.assertEqual(season_starts.unfinished(self.conn), {})

    def test_a_poll_during_the_reprocess(self):
        def poll():
            other = ma.init_db()
            self.addCleanup(other.close)
            ma.check_watch_progress(other)

        self.watched_before()
        self.clock.on_sleep = poll
        ma.run_reprocess(1)
        self.assertEqual(self.unlocked(), set())
        self.small()

    def test_a_show_of_yesterday_is_set_up_anew(self):
        """It was added inside the look-back, and watched since."""
        self.watched_before(added=-1, hours=10)
        with self.world.broken("POST", "/command", Answer(500, {})):
            ma.run_reprocess(1)
            self.poll(tolerate=True)
        self.assertEqual(self.unlocked(), set())
        self.poll()
        self.small()

    def test_a_reprocess_in_the_middle_of_a_poll(self):
        self.watched_before()
        self.show(2)
        ma.mark_series_done(self.conn, 2, "Example Show 2")
        self.world.watch(2, 1, 1)
        ran = []

        def meanwhile(call):
            if call.method == "GET" and call.query.get("seriesId") == "2" and not ran:
                ran.append(1)
                ma.run_reprocess(1)
        jellyfin = ma.jellyfin_get

        def show_two_first(path, *args, **kwargs):
            answer = jellyfin(path, *args, **kwargs)
            if isinstance(answer, dict) and "Items" in answer:
                answer["Items"].sort(key=lambda item: "2" not in str(item.get("SeriesName")))
            return answer
        with patch.object(ma, "jellyfin_get", show_two_first):
            self.world.before = meanwhile
            ma.check_watch_progress(self.conn)
            self.world.before = None
        self.assertTrue(ran)
        self.assertNotIn(1, {show for show, _ in self.unlocked()})

    def test_a_whole_show_is_marked_while_its_set_up_fails(self):
        self.watched_before()
        with self.world.broken("POST", "/command", Answer(500, {})):
            ma.run_reprocess(1)
            self.wait(hours=1)
            for season in (1, 2, 3):
                for n in range(1, 9):
                    self.world.watch(1, season, n)
            self.poll(tolerate=True)
        self.assertEqual(self.unlocked(), set())

    def test_a_play_while_the_set_up_fails_counts_once_it_works(self):
        self.watched_before()
        with self.world.broken("POST", "/command", Answer(500, {})):
            ma.run_reprocess(1)
            self.wait(minutes=5)
            self.world.watch(1, 1, 2)
        self.poll()
        self.poll()
        self.assertEqual(self.unlocked(), {(1, 1)})

    def test_the_show_is_removed_before_the_set_up_worked(self):
        self.watched_before()
        self.show(2)
        ma.process_single_series(self.conn, 2)
        with self.world.broken("POST", "/command", Answer(500, {})):
            ma.run_reprocess(1)
        self.sonarr.remove(1)
        self.poll()
        self.assertEqual(season_starts.unfinished(self.conn), {})

    def test_reprocess_dry_run(self):
        self.set_up()
        before = self.dump()
        with self.dry():
            ma.run_reprocess(1)
        self.assertEqual((self.dump(), self.sent()), (before, []))

    def test_rows_of_removed_shows_go(self):
        self.set_up(1)
        self.set_up(2)
        self.set_up(3, (8,))
        with self.conn:
            self.conn.execute("DELETE FROM processed_series WHERE sonarr_id = 3")  # known in the new table only
        for sid in (1, 3):
            self.sonarr.remove(sid)
        with self.dry():
            self.poll()
        self.assertEqual(len(self.starts()), 7)
        with self.world.broken("GET", "/series", Answer(200, [])):
            self.poll(tolerate=True)
        self.assertEqual(len(self.starts()), 7, "an empty list is no reason")
        self.poll()
        self.assertEqual(self.starts(), {(2, n): "waiting" for n in (1, 2, 3)})

    def test_the_list_shows_them(self):
        self.set_up()
        self.world.play(1, 2, 1)
        self.loop()
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            ma.run_list()
        self.assertRegex(out.getvalue().lower(), "wait")
        self.assertRegex(out.getvalue().lower(), "fetch")

    def test_the_playback_command_does_all_of_it(self):
        self.set_up()
        self.world.play(1, 1, 1)
        ma.run_playback()
        self.whole()
        self.assertEqual(len(self.searches()), 1)


# --------------------------------------------------------------------- dry run
class DryRunTests(StartCase):
    def unchanged(self, act):
        """act() in a dry run changes nothing in any service and nothing in the database."""
        before = self.dump(), copying.deepcopy((self.sonarr.series, self.sonarr.episodes, self.sab.jobs))
        for season in before[1][0].values():
            season.pop("statistics", None)
            [s.pop("statistics", None) for s in season["seasons"]]
        self.world.calls.clear()
        with self.dry():
            act()
        for season in self.sonarr.series.values():
            season.pop("statistics", None)
            [s.pop("statistics", None) for s in season["seasons"]]
        self.assertEqual(self.world.sent, [])
        self.assertEqual((self.dump(), (self.sonarr.series, self.sonarr.episodes, self.sab.jobs)), before)

    def test_a_new_show(self):
        self.show()
        self.unchanged(lambda: ma.process_single_series(self.conn, 1))
        self.assertTrue(self.said("DRY RUN"))
        self.unchanged(self.poll)
        self.poll()
        self.small()

    def test_every_way_to_start_a_season(self):
        def play():
            self.world.play(1, 1, 1)
            self.loop(3)

        def short_play():
            self.world.note("ep-1-1-2")
            self.poll()

        def watched():
            self.world.watch(1, 1, 1)
            self.poll()

        def by_hand():
            self.poll()

        for act in (play, short_play, watched, by_hand):
            with self.subTest(act.__name__):
                self.move_in()
                self.set_up()
                self.wait(hours=1)
                if act is by_hand:
                    self.sonarr._season_pass({"series": [{"id": 1, "seasons": [
                        {"seasonNumber": 1, "monitored": True}]}]})
                self.unchanged(act)
                self.assertTrue(self.said("DRY RUN"))
                self.poll() if act is not play else self.loop()
                self.whole()

    def test_a_trigger_that_repeats_is_logged_once(self):
        self.set_up()
        self.world.play(1, 1, 1)

        def twice():
            self.step("playback")
            told = len(self.said("DRY RUN"))
            self.assertGreater(told, 0)
            for _ in range(5):
                self.loop()
            self.assertEqual(len(self.said("DRY RUN")), told)

        self.lines.clear()
        self.unchanged(twice)

    def test_a_season_that_is_being_fetched(self):
        self.set_up(1, (8,))
        self.sonarr.unfindable = {self.sonarr.id_of(1, 1, 5)}
        self.world.play(1, 1, 1)
        self.step("playback")
        self.wait(minutes=40)
        self.unchanged(lambda: self.loop(3))
        self.restart()
        self.sonarr.unfindable.clear()
        self.loop(2)
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST])

    def test_the_fifteen_minute_look(self):
        self.set_up(1, (1,), start=-3, ended=False)
        self.sonarr.announce(1, 1, 2, -1)
        self.sonarr.new_season(1, 2, [ep(1, -1), ep(2, 6)])
        self.unchanged(self.poll)
        self.poll()
        self.small()

    def test_the_catch_up(self):
        self.show(1, (8,), added=-90)
        for e in self.sonarr.episodes.values():
            e["hasFile"] = e["episodeNumber"] == 1
        self.unchanged(ma.run_catchup)

    def test_a_dry_poll_is_not_the_last_good_one(self):
        self.show(9, on="files", added=-90)
        with self.conn:
            self.conn.execute("INSERT INTO processed_series VALUES (9, 'Example Show 9', ?, 'done')", (db.iso(),))
        self.poll()
        self.show(1, added=0.5)
        self.wait(days=4)
        with self.dry():
            self.poll()
        self.poll()
        self.small()


# --------------------------------------------------------------- in the scheduler
class SchedulerTests(StartCase):
    def run_rounds(self, rounds):
        """The real loop thread's function, with a wait that only moves the clock."""
        import scheduler

        case, steps, real = self, [], scheduler._loop_step

        class Event(threading.Event):
            left = rounds

            def wait(self, seconds=None):
                case.clock.advance(seconds=seconds or 0)
                self.left -= 1
                if self.left <= 0:
                    self.set()
                return self.is_set()

        def step(name, fn, conn, seconds=None, generation=None):
            steps.append((name, seconds))
            return real(name, fn, conn, seconds, generation)

        before = copying.deepcopy(scheduler._playback_state)
        self.addCleanup(scheduler._playback_state.update, before)
        with patch.object(scheduler, "shutdown_event", Event()), patch.object(scheduler, "_loop_step", step):
            scheduler.playback_check_loop()
        return steps

    def test_the_three_steps_and_their_limits(self):
        steps = self.run_rounds(1)
        self.assertEqual([s for s in steps if s[0] in ("playback", "season-fetch", "force-queue")],
                         [("playback", 30), ("season-fetch", 30), ("force-queue", 20)])

    def test_play_and_the_rest_is_on_top_within_two_minutes(self):
        self.set_up()
        self.sab.add("film-heart", "High")
        self.world.play(1, 1, 1)
        self.run_rounds(2)
        self.whole()
        self.assertEqual(self.sab.order(), [f"1x1x{n}" for n in REST] + ["film-heart"])


if __name__ == "__main__":
    unittest.main()
