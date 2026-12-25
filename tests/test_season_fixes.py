"""Tests for the season fixes of v1.13.4: which episodes are switched on, what is
searched, what is cancelled and which downloads are moved up.

One small Sonarr with a memory stands behind requests, together with SABnzbd,
Jellyfin, Radarr and Seerr. It does what the real one does, also where that is a
trap: PUT /series/{id} switches every episode of a season whose flag changed,
POST /seasonpass changes only the flags, a newly announced episode gets the state
of its season, and one deleted queue record takes its whole download along.
The tests look at what is left afterwards, not at how it was done.
"""

import contextlib
import glob
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from urllib.parse import urlsplit

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import alerts
import db
import favorites
import force_queue
import media_automation as ma
import season_starts
from tests.test_service_helpers import BASE, Answer, Call

USER = "user-1"
NOW = datetime.now(timezone.utc)
DOWN = requests.exceptions.ConnectionError("down")
BUSY = Answer(429, {})  # on every try: the request helper then gives None and raises nothing
# Every way in which a read can go wrong: none of them means "there is nothing".
BAD_ANSWERS = (Answer(500, {}), Answer(401, {}), Answer(200, None), Answer(200, {"message": "x"}), DOWN)
TABLES = ("processed_series", "unlocked_seasons", "priority_boosts", "episode_boosts")
REPAIR_KEY = "repair:missed-episodes"


def air(days):
    """An air date the way Sonarr writes it; negative = in the past."""
    return (NOW + timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")


def ep(number, days, state=""):
    """An episode for Sonarr.add(). state: "on" (monitored) and/or "file"; days=None: no date yet."""
    return {"episodeNumber": number, "days": days, "monitored": "on" in state, "hasFile": "file" in state}


def copy(data):
    """What arrives after a trip over the wire. Fails for a body that is not JSON, as requests does."""
    return json.loads(json.dumps(data))


class Sonarr:
    def __init__(self):
        self.series, self.episodes, self.history, self.queue = {}, {}, [], []
        self.commands = []       # bodies of POST /command
        self.searched = set()    # ids of the episodes a search looked for
        self.cancelled = []      # downloadId (or release title) of every download taken away
        self.blocklisted = []
        self.manual = {}         # downloadId -> candidates for a manual import
        self._id = 1000

    def new_id(self):
        self._id += 1
        return self._id

    # ---- set up
    def add(self, sid, title, seasons, added=-400, tags=()):
        """seasons: {number: (flag, [ep(), ...])}"""
        self.series[sid] = {"id": sid, "title": title, "tvdbId": 9000 + sid, "monitored": True,
                            "added": air(added), "tags": list(tags),
                            "seasons": [{"seasonNumber": n, "monitored": flag} for n, (flag, _) in seasons.items()]}
        for number, (_, rows) in seasons.items():
            for row in rows:
                self._episode(sid, number, row)

    def _episode(self, sid, season, row):
        row = dict(row)
        days, new = row.pop("days"), self.new_id()
        self.episodes[new] = {"id": new, "seriesId": sid, "seasonNumber": season, "title": "TBA", **row}
        if days is not None:
            self.episodes[new]["airDateUtc"] = air(days)

    def announce(self, sid, season, number, days):
        """The daily refresh finds a new episode: it gets the state of its season."""
        flag = self.flags(sid)[season]
        self._episode(sid, season, ep(number, days, "on" if flag else ""))

    def remember(self, sid, season, number, *events):
        for event in events:
            self.history.append({"id": self.new_id(), "seriesId": sid, "eventType": event, "date": air(-1),
                                 "episodeId": self.id_of(sid, season, number), "sourceTitle": "Release"})

    def download(self, sid, season, numbers, nzo, **more):
        """One queue record per episode, as Sonarr lists them. nzo=None: a waiting release."""
        for number in numbers:
            row = {"id": self.new_id(), "seriesId": sid, "seasonNumber": season, "title": f"Release {nzo}",
                   "episodeId": self.id_of(sid, season, number), "status": "queued", **more}
            if nzo:
                row["downloadId"] = nzo
            self.queue.append(row)

    def filler(self, count):
        """Downloads of a show nobody here asks about."""
        self.queue += [{"id": self.new_id(), "seriesId": 777, "episodeId": 5_000_000 + n, "status": "queued",
                        "downloadId": f"other-{n}", "title": "Other"} for n in range(count)]

    # ---- look
    def id_of(self, sid, season, number):
        return next(i for i, e in self.episodes.items()
                    if (e["seriesId"], e["seasonNumber"], e["episodeNumber"]) == (sid, season, number))

    def on(self, sid, season):
        """The numbers of the episodes that are switched on."""
        return {e["episodeNumber"] for e in self.episodes.values()
                if (e["seriesId"], e["seasonNumber"]) == (sid, season) and e["monitored"]}

    def flags(self, sid):
        return {s["seasonNumber"]: s["monitored"] for s in self.series[sid]["seasons"]}

    def looked_for(self, sid, season):
        return {self.episodes[i]["episodeNumber"] for i in self.searched
                if (self.episodes[i]["seriesId"], self.episodes[i]["seasonNumber"]) == (sid, season)}

    # ---- the API
    def answer(self, call, world):
        path = call.path.removeprefix("/api/v3")
        parts = path.strip("/").split("/")
        body = copy(call.kwargs.get("json"))
        what = (call.method, parts[0], len(parts))
        if what == ("GET", "series", 1):
            wanted = call.query.get("tvdbId")
            return Answer(200, copy([s for s in self.series.values() if wanted in (None, str(s["tvdbId"]))]))
        if what == ("GET", "series", 2):
            found = self.series.get(int(parts[1]))
            return Answer(200, copy(found)) if found else Answer(404, {"message": "NotFound"})
        if what == ("GET", "episode", 1):
            return Answer(200, copy([e for e in self.episodes.values()
                                     if e["seriesId"] == int(call.query["seriesId"])
                                     and call.query.get("seasonNumber") in (None, str(e["seasonNumber"]))]))
        if (call.method, path) == ("GET", "/history/series"):
            season = call.query.get("seasonNumber")
            return Answer(200, copy([h for h in self.history if h["seriesId"] == int(call.query["seriesId"])
                                     and season in (None, str(self.episodes[h["episodeId"]]["seasonNumber"]))]))
        if what == ("GET", "queue", 1):
            return paged(self.queue, call)
        if what == ("GET", "manualimport", 1):
            return Answer(200, copy(self.manual.get(call.query["downloadId"], [])))
        if what == ("PUT", "series", 2) and parts[1].isdigit():
            return self._put_series(int(parts[1]), body)
        if what == ("POST", "seasonpass", 1):
            return self._season_pass(body)
        if (call.method, path) == ("PUT", "/episode/monitor"):
            for i in body["episodeIds"]:
                self.episodes[i]["monitored"] = body["monitored"]
            return Answer(202, [])
        if what == ("PUT", "episode", 2):
            self.episodes[int(parts[1])]["monitored"] = body["monitored"]
            return Answer(202, body)
        if what == ("POST", "command", 1):
            return self._command(body)
        if what == ("DELETE", "queue", 2):
            return self._cancel(int(parts[1]), call.query, world)
        return None

    def _put_series(self, sid, body):
        """The trap: the whole record is replaced, and every episode of a season
        whose flag changed gets the state of the season."""
        before = self.flags(sid)
        self.series[sid] = body
        for season, flag in self.flags(sid).items():
            if flag != before.get(season):
                self._set_all(sid, season, flag)
        return Answer(202, body)

    def _season_pass(self, body):
        for entry in body["series"]:
            show = self.series[entry["id"]]
            if entry.get("monitored") is not None:
                show["monitored"] = entry["monitored"]
            sent = {s["seasonNumber"]: s["monitored"] for s in entry.get("seasons") or []}
            for season in show["seasons"]:
                season["monitored"] = sent.get(season["seasonNumber"], season["monitored"])
            if body.get("monitoringOptions") is not None:  # with them it changes episodes as well
                for season, flag in self.flags(entry["id"]).items():
                    self._set_all(entry["id"], season, flag)
        return Answer(202, {})

    def _set_all(self, sid, season, flag):
        for e in self.episodes.values():
            if (e["seriesId"], e["seasonNumber"]) == (sid, season):
                e["monitored"] = flag

    def _command(self, body):
        self.commands.append(body)
        if body["name"] == "EpisodeSearch":
            self.searched |= set(body["episodeIds"])
        if body["name"] == "SeasonSearch":  # looks only for what is on, has aired and is not there
            self.searched |= {e["id"] for e in self.episodes.values()
                              if (e["seriesId"], e["seasonNumber"]) == (body["seriesId"], body["seasonNumber"])
                              and e["monitored"] and not e["hasFile"] and e.get("airDateUtc", "9") <= air(0)}
        return Answer(201, {"id": self.new_id()})

    def _cancel(self, record_id, query, world):
        record = next((r for r in self.queue if r["id"] == record_id), None)
        if record is None:
            return Answer(404, {"message": "NotFound"})
        nzo = record.get("downloadId")
        # A waiting release has no downloadId, but goes as a whole too.
        same = ("downloadId",) if nzo else ("downloadId", "title", "indexer", "protocol", "seriesId")
        if query.get("blocklist", "false") == "true":
            self.blocklisted.append(nzo or record["title"])
        if query.get("removeFromClient") == "true" or not nzo:
            self.queue = [r for r in self.queue if any(r.get(k) != record.get(k) for k in same)]
            world.sab = [s for s in world.sab if s["nzo_id"] != nzo]
        self.cancelled.append(nzo or record["title"])
        return Answer(200, {})


def paged(rows, call):
    page, size = int(call.query.get("page", 1)), int(call.query.get("pageSize", 10))
    return Answer(200, copy({"page": page, "pageSize": size, "totalRecords": len(rows),
                             "records": rows[(page - 1) * size: page * size]}))


class World:
    """All services behind requests.Session.request."""

    HOSTS = {urlsplit(BASE[f"{n}_URL"]).hostname: n.lower() for n in ("SONARR", "RADARR", "JELLYFIN", "SABNZBD")}
    HOSTS["seerr.test"] = "seerr"
    PRIORITIES = {"-1": "Low", "0": "Normal", "1": "High", "2": "Force"}

    def __init__(self):
        self.sonarr = Sonarr()
        self.sab, self.radarr_queue, self.watched, self.sessions = [], [], [], []
        self.calls, self.unexpected, self.rules = [], [], []
        self.after = None        # called with (call) once the answer is made: what happens in between

    # ---- set up
    def slot(self, nzo, priority="Normal", status="Queued"):
        self.sab.append({"nzo_id": nzo, "priority": priority, "status": status, "filename": nzo})

    def watch(self, sid, season, number, days=-1):
        show = self.sonarr.series[sid]
        self.watched.append({"SeriesName": show["title"], "SeriesId": f"jf-{sid}", "ParentIndexNumber": season,
                             "IndexNumber": number, "UserData": {"LastPlayedDate": air(days), "Played": True}})

    @contextlib.contextmanager
    def broken(self, method, path, answer, times=None, **query):
        """While inside, calls to `path` get this answer (only the first `times` of them)."""
        rule = {"method": method, "path": path, "query": {k: str(v) for k, v in query.items()},
                "answer": answer, "left": times, "used": 0}
        self.rules.append(rule)
        try:
            yield rule
        finally:
            self.rules.remove(rule)

    # ---- look
    def job(self, nzo):
        """(priority, status) of a job in SABnzbd."""
        return next((s["priority"], s["status"]) for s in self.sab if s["nzo_id"] == nzo)

    @staticmethod
    def changes(call):
        if call.service == "sabnzbd":
            return call.query.get("mode") != "queue" or "name" in call.query
        return call.method != "GET"

    @property
    def writes(self):
        """Everything that was sent to change something, as readable text."""
        return [f"{c.method} {c.service} {c.path} {c.query if c.service == 'sabnzbd' else ''}".strip()
                for c in self.calls if self.changes(c)]

    def reads(self, path):
        return [c for c in self.calls if c.method == "GET" and c.path.endswith(path)]

    # ---- answer
    def request(self, session, method, url, params=None, **kwargs):
        call = Call(method.upper(), url, params, kwargs)
        call.service, call.session = self.HOSTS.get(urlsplit(url).hostname), session
        self.calls.append(call)
        out = self._ruled(call) or self._answer(call)
        if out is None:
            self.unexpected.append(f"{call.method} {url}")
            out = Answer(404, {})
        if self.after:
            self.after(call)
        if isinstance(out, Exception):
            raise out
        return out

    def _ruled(self, call):
        for rule in self.rules:
            if (rule["method"] == call.method and call.path.endswith(rule["path"]) and rule["left"] != 0
                    and all(call.query.get(k) == v for k, v in rule["query"].items())):
                rule["used"] += 1
                if rule["left"]:
                    rule["left"] -= 1
                return rule["answer"]
        return None

    def _answer(self, call):
        if call.service == "sonarr":
            return self.sonarr.answer(call, self)
        if call.service == "sabnzbd":
            return self._sabnzbd(call.query)
        if call.service == "radarr" and (call.method, call.path) == ("GET", "/api/v3/queue"):
            return paged(self.radarr_queue, call)
        if call.service == "seerr" and call.method == "GET":
            return Answer(200, {"results": []})
        if call.service == "jellyfin" and call.method == "GET":
            if call.path == "/Sessions":
                return Answer(200, copy(self.sessions))
            if call.path == f"/Users/{USER}":
                return Answer(200, {"Name": "someone"})
            if call.path == f"/Users/{USER}/Items":
                return Answer(200, {"Items": copy(self.watched)})
        return None

    def _sabnzbd(self, query):
        if query.get("mode") != "queue":
            return None
        if "name" not in query:
            return Answer(200, {"queue": {"slots": copy(self.sab)}})
        if query["name"] != "priority":
            return None
        for position, slot in enumerate(self.sab):
            if slot["nzo_id"] == query["value"]:
                slot["priority"] = self.PRIORITIES[query["value2"]]
                slot["status"] = "Queued"  # any change of priority resumes a paused job
                return Answer(200, {"status": True, "position": position})
        return Answer(200, {"status": True, "position": -1})


class LogLines(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


class SeasonCase(unittest.TestCase):
    def setUp(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        path = os.path.join(folder, "media_automation.db")
        self.patch(patch.dict(os.environ, {"DB_PATH": path, "DRY_RUN": "false", "SMTP_HOST": "",
                                           "ALERT_WEBHOOK_URL": "http://hook.test/x"}))
        settings = {**BASE, "SONARR_API_KEY": "x", "RADARR_API_KEY": "x", "JELLYFIN_API_KEY": "x",
                    "SEERR_URL": "http://seerr.test:5055", "SEERR_API_KEY": "x", "SEERR_HEADERS": {},
                    "DB_PATH": path, "JELLYFIN_USER_IDS": [USER], "WATCH_THRESHOLD": 0.75,
                    "NEW_SERIES_LOOKBACK_HOURS": 48, "STALE_CLAIM_MINUTES": 30, "AUTO_IMPORT_BLOCKED": True,
                    "INPROGRESS_BOOST_WINDOW_DAYS": 7}
        for name, value in settings.items():
            self.patch(patch.object(ma, name, value))
        self.sleeps = []
        self.patch(patch.object(ma.time, "sleep", side_effect=self.sleeps.append))

        self.world = World()
        self.sonarr = self.world.sonarr
        world = self.world
        self.patch(patch.object(requests.sessions.Session, "request",
                                lambda session, method, url, **kw: world.request(session, method, url, **kw)))
        # A call the fake does not know is often swallowed by the code: say so at the end.
        self.addCleanup(lambda: self.assertEqual(world.unexpected, [], "calls the fake services do not know"))

        self.alerts = []         # (subject, message)
        self.patch(patch.object(alerts, "deliver", self._deliver))
        self.patch(patch.dict(alerts._memory, clear=True))

        self.handler = LogLines()
        for name in ("media-automation", "favorites", "alerts"):
            logger = logging.getLogger(name)
            for p in (patch.object(logger, "propagate", False), patch.object(logger, "level", logging.INFO),
                      patch.object(logger, "handlers", [self.handler])):
                self.patch(p)
            logger.manager._clear_cache()
        self.conn = ma.init_db()
        self.addCleanup(self.conn.close)

    def patch(self, p):
        out = p.start()
        self.addCleanup(p.stop)
        return out

    def _deliver(self, subject, message, *args, **kwargs):
        self.alerts.append((subject, message))
        return {"webhook": (True, 204), "email": None}

    @property
    def log(self):
        return "\n".join(self.handler.lines)

    def dry(self):
        return patch.object(ma, "DRY_RUN", True)

    def swallow(self, fn, *args, **kwargs):
        """For failures where it is open whether the function raises: only what it did counts."""
        try:
            return fn(*args, **kwargs)
        except (requests.exceptions.RequestException, ValueError, TypeError, AttributeError, KeyError) as e:
            return e

    # ---- database
    def done(self, sid, title="Example Show"):
        with self.conn:
            self.conn.execute("INSERT INTO processed_series (sonarr_id, title, processed_at, status) "
                              "VALUES (?, ?, ?, 'done')", (sid, title, NOW.isoformat()))

    def unlocked(self, sid, season, days=-30.0, at=None):
        with self.conn:
            self.conn.execute("INSERT INTO unlocked_seasons VALUES (?, ?, 'someone', ?)",
                              (sid, season, at if at is not None else (NOW + timedelta(days=days)).isoformat()))

    def row(self, table, sid):
        """One row for series `sid` in one of the four tables."""
        if table == "processed_series":
            return self.done(sid)
        if table == "unlocked_seasons":
            return self.unlocked(sid, 1)
        with self.conn:
            self.conn.execute(f"INSERT INTO {table} VALUES ({'?, ' * (2 if table == 'priority_boosts' else 3)}?)",
                              (sid, 1, NOW.isoformat()) if table == "priority_boosts" else (sid, 1, 2, NOW.isoformat()))

    def known(self, table):
        self.conn.commit()
        return {r[0] for r in self.conn.execute(f"SELECT sonarr_id FROM {table}")}

    def dump(self):
        self.conn.commit()
        return list(self.conn.iterdump())


# ------------------------------------------------------------ the fake itself
class FakeSonarrTests(SeasonCase):
    """If the fake were kinder than the real Sonarr, the tests below would prove nothing."""

    def setUp(self):
        super().setUp()
        self.sonarr.add(1, "Example Show", {1: (True, [ep(1, -9, "on"), ep(2, -8)]),
                                            2: (False, [ep(1, -7, "on"), ep(2, -6)])}, tags=[4])

    def test_put_series_switches_the_episodes_and_replaces_the_record(self):
        show = ma.sonarr_get("/series/1")
        show["seasons"][1]["monitored"] = True
        self.sonarr.series[1]["tags"].append(5)
        ma.sonarr_put("/series/1", show)
        self.assertEqual((self.sonarr.on(1, 1), self.sonarr.on(1, 2)), ({1}, {1, 2}))
        self.assertEqual(self.sonarr.series[1]["tags"], [4])

    def test_seasonpass_changes_only_the_flag(self):
        ma.sonarr_post("/seasonpass", {"series": [{"id": 1, "seasons": [{"seasonNumber": 2, "monitored": True}]}]})
        self.assertEqual(self.sonarr.flags(1), {1: True, 2: True})
        self.assertEqual((self.sonarr.on(1, 1), self.sonarr.on(1, 2)), ({1}, {1}))

    def test_a_deleted_record_takes_its_download_along(self):
        self.sonarr.download(1, 1, [1, 2], "nzo-pack")
        self.world.slot("nzo-pack")
        ma.sonarr_delete(f"/queue/{self.sonarr.queue[1]['id']}?removeFromClient=true&blocklist=false")
        self.assertEqual((self.sonarr.queue, self.world.sab), ([], []))


# ------------------------------------------------------------------- helpers
class HelperTests(SeasonCase):
    def setUp(self):
        super().setUp()
        self.sonarr.add(1, "Example Show", {n: (n == 1, [ep(1, -9, "on"), ep(2, -8)]) for n in (0, 1, 2, 3)})

    def test_flags_are_changed_and_nothing_else(self):
        ma.set_season_flags(1, {1: False, 2: True})
        self.assertEqual(self.sonarr.flags(1), {0: False, 1: False, 2: True, 3: False})
        self.assertTrue(self.sonarr.series[1]["monitored"])
        self.assertEqual([self.sonarr.on(1, n) for n in (1, 2, 3)], [{1}] * 3)

    def test_the_body_is_the_agreed_one(self):
        ma.set_season_flags(1, {1: True})
        call = self.world.calls[-1]
        self.assertEqual((call.method, call.path), ("POST", "/api/v3/seasonpass"))
        self.assertEqual(call.kwargs["json"], {"series": [{"id": 1, "seasons": [
            {"seasonNumber": 1, "monitored": True}]}]})

    def test_episodes_in_one_call(self):
        ids = [self.sonarr.id_of(1, 2, 1), self.sonarr.id_of(1, 2, 2)]
        ma.set_episodes_monitored(ids, True)
        self.assertEqual(self.sonarr.on(1, 2), {1, 2})
        ma.set_episodes_monitored(ids, False)
        self.assertEqual(self.sonarr.on(1, 2), set())
        self.assertEqual(self.world.writes, ["PUT sonarr /api/v3/episode/monitor"] * 2)

    def test_no_episodes_no_call(self):
        ma.set_episodes_monitored([], True)
        ma.set_episodes_monitored([], False)
        self.assertEqual(self.world.calls, [])

    def test_the_session_of_the_caller_is_used(self):
        """The playback loop keeps its own connection; no other thread's session may appear in it."""
        session = requests.Session()
        self.addCleanup(session.close)
        ma.set_season_flags(1, {2: True}, session=session)
        ma.set_episodes_monitored([self.sonarr.id_of(1, 2, 2)], True, session=session)
        self.assertEqual([c.session is session for c in self.world.calls], [True, True])

    def test_no_confirmation_is_a_failure(self):
        """Rate limited three times in a row, the request helper gives None and raises nothing."""
        ids = [self.sonarr.id_of(1, 2, 2)]
        for silent in (BUSY, Answer(200, None)):
            with self.subTest(silent.status_code):
                with self.world.broken("POST", "/seasonpass", silent), self.assertRaises(ValueError):
                    ma.set_season_flags(1, {2: True})
                with self.world.broken("PUT", "/episode/monitor", silent), self.assertRaises(ValueError):
                    ma.set_episodes_monitored(ids, True)

    def test_an_empty_object_is_a_confirmation(self):
        """What the real Sonarr answers to /seasonpass, here as a real response."""
        real = requests.Response()
        real.status_code, real._content = 202, b"{}"
        with self.world.broken("POST", "/seasonpass", real) as rule:
            self.assertEqual(ma.sonarr_post("/seasonpass", {}), {})
            ma.set_season_flags(1, {2: True})
        self.assertEqual(rule["used"], 2)

    def test_dry_run_sends_nothing_and_says_so(self):
        for fn, args in ((ma.set_season_flags, (1, {2: True})),
                         (ma.set_episodes_monitored, ([self.sonarr.id_of(1, 2, 2)], True))):
            self.handler.lines.clear()
            with self.dry():
                fn(*args)
            self.assertEqual(self.world.writes, [])
            self.assertIn("DRY RUN", self.log)


# -------------------------------------------------------------------- unlock
class UnlockTests(SeasonCase):
    def setUp(self):
        super().setUp()
        self.sonarr.add(1, "Example Show", {
            1: (True, [ep(1, -90, "on file"), ep(2, -83, "on file")]),
            2: (False, [ep(1, -20, "on file"), ep(2, -13), ep(3, -6), ep(4, 1)]),
            3: (False, [ep(1, 200, "on"), ep(2, 207)])})

    def unlock(self, season=2, **kwargs):
        episodes = ma.sonarr_get("/episode?seriesId=1")
        return ma.unlock_and_download_season(self.conn, 1, season, "Example Show", "someone", episodes,
                                             "high", **kwargs)

    def test_flag_then_one_call_for_the_episodes_then_the_search(self):
        self.assertTrue(self.unlock())
        self.assertEqual(self.world.writes, ["POST sonarr /api/v3/seasonpass", "PUT sonarr /api/v3/episode/monitor",
                                             "POST sonarr /api/v3/command"])
        self.assertEqual(self.sonarr.flags(1), {1: True, 2: True, 3: False})
        self.assertEqual(self.sonarr.on(1, 2), {1, 2, 3, 4})
        self.assertEqual(self.sonarr.on(1, 3), {1})
        self.assertEqual(self.sonarr.commands, [{"name": "SeasonSearch", "seriesId": 1, "seasonNumber": 2}])
        self.assertEqual(self.sonarr.looked_for(1, 2), {2, 3})
        self.assertTrue(ma.is_season_unlocked(self.conn, 1, 2))

    def test_an_episode_announced_later_is_on(self):
        """The bug itself: episodes 5 and 6 of a running season never came."""
        self.unlock()
        self.sonarr.announce(1, 2, 5, 8)
        self.sonarr.announce(1, 3, 3, 214)
        self.assertIn(5, self.sonarr.on(1, 2))
        self.assertEqual(self.sonarr.on(1, 3), {1}, "a season that is not unlocked keeps only its first episode")

    def test_only_what_is_off_is_sent(self):
        self.unlock()
        sent = next(c for c in self.world.calls if c.path.endswith("/episode/monitor")).kwargs["json"]
        self.assertEqual({self.sonarr.episodes[i]["episodeNumber"] for i in sent["episodeIds"]}, {2, 3, 4})

    def test_the_flag_call_fails_and_the_season_still_comes(self):
        for trouble in (Answer(500, {}), Answer(400, {}), BUSY, DOWN):
            with self.subTest(trouble):
                with self.conn:
                    self.conn.execute("DELETE FROM unlocked_seasons")
                    self.conn.execute("DELETE FROM season_starts")
                self.sonarr._set_all(1, 2, False)
                self.sonarr.commands.clear()
                with self.world.broken("POST", "/seasonpass", trouble) as rule, \
                        self.assertLogs("media-automation", "WARNING") as logged:
                    self.assertTrue(self.unlock())
                self.assertGreater(rule["used"], 0)
                self.assertEqual(self.sonarr.on(1, 2), {1, 2, 3, 4})
                self.assertIn("Failed to switch on Example Show Season 2 itself", "\n".join(logged.output))
                self.assertEqual([c["name"] for c in self.sonarr.commands], ["SeasonSearch"])
                self.assertTrue(ma.is_season_unlocked(self.conn, 1, 2))

    def test_every_episode_is_already_on(self):
        self.sonarr._set_all(1, 2, True)
        self.unlock()
        self.assertEqual(self.world.writes, ["POST sonarr /api/v3/seasonpass", "POST sonarr /api/v3/command"])
        self.assertTrue(self.sonarr.flags(1)[2])

    def test_episodes_that_could_not_be_switched_on_are_not_forgotten(self):
        """The season is claimed first, so the next pass of the loop has to go on with it."""
        for trouble in (Answer(500, {}), BUSY):
            with self.subTest(trouble.status_code):
                with self.conn:
                    self.conn.execute("DELETE FROM unlocked_seasons")
                    self.conn.execute("DELETE FROM season_starts")
                self.sonarr._set_all(1, 2, False)
                self.sonarr.commands.clear()
                with self.world.broken("PUT", "/episode/monitor", trouble):
                    self.assertTrue(self.unlock())
                self.assertEqual((self.sonarr.on(1, 2), self.sonarr.commands), (set(), []))
                season_starts.drive(self.conn, ma)
                self.assertEqual(self.sonarr.on(1, 2), {1, 2, 3, 4})
                self.assertEqual([c["name"] for c in self.sonarr.commands], ["SeasonSearch"])

    def test_nothing_waits(self):
        self.unlock()
        self.assertEqual(self.sleeps, [])

    def test_playback_uses_its_own_connection_for_everything(self):
        self.world.sessions = [{"UserId": USER, "UserName": "someone", "NowPlayingItem": {
            "Type": "Episode", "SeriesName": "Example Show", "SeriesId": "jf-1",
            "ParentIndexNumber": 2, "IndexNumber": 1}}]
        session = requests.Session()
        self.addCleanup(session.close)
        ma.check_active_playback(self.conn, session=session)
        self.assertEqual((self.sonarr.flags(1)[2], self.sonarr.on(1, 2)), (True, {1, 2, 3, 4}))
        self.assertEqual([c.url for c in self.world.calls if c.session is not session], [])

    def test_dry_run(self):
        before = self.dump()
        with self.dry():
            self.unlock()
        self.assertEqual(self.world.writes, [])
        self.assertEqual(self.dump(), before)


# ---------------------------------------------------------- apply_monitoring
class ApplyMonitoringTests(SeasonCase):
    def show(self, flags, state):
        """Seasons 0 to 3 with three episodes each, all in the same state."""
        self.sonarr.add(1, "Example Show", {n: (flags[n], [ep(i, -30 + i, state) for i in (1, 2, 3)])
                                            for n in range(4)}, tags=[4])

    def apply(self, targets=(1,), episodes=None):
        episodes = episodes or ma.sonarr_get("/episode?seriesId=1")
        return ma.apply_monitoring(1, "Example Show", episodes, set(targets), {1, 2, 3})

    def outcome(self):
        return [self.sonarr.on(1, n) for n in range(4)]

    def test_a_season_that_goes_off_keeps_exactly_its_first_episode(self):
        """With PUT /series the first episodes went off too, unseen by the old comparison."""
        self.show([True] * 4, "on")
        self.apply()
        self.assertEqual(self.outcome(), [set(), {1, 2, 3}, {1}, {1}])
        self.assertEqual(self.sonarr.flags(1), {0: False, 1: True, 2: False, 3: False})

    def test_a_season_that_goes_on_is_complete(self):
        self.show([False] * 4, "")
        self.apply(targets=(1, 2))
        self.assertEqual(self.outcome(), [set(), {1, 2, 3}, {1, 2, 3}, {1}])
        self.assertEqual(self.sonarr.flags(1), {0: False, 1: True, 2: True, 3: False})

    def test_flags_that_are_right_are_not_sent(self):
        self.show([False, True, True, False], "on")
        self.apply()
        sent = [c.kwargs["json"] for c in self.world.calls if c.path.endswith("/seasonpass")]
        self.assertEqual(sent, [{"series": [{"id": 1, "seasons": [{"seasonNumber": 2, "monitored": False}]}]}])

    def test_all_flags_right_no_call_for_them(self):
        self.show([False, True, False, False], "on")
        self.apply()
        self.assertEqual(self.world.writes, ["PUT sonarr /api/v3/episode/monitor"])
        self.assertEqual(self.outcome(), [set(), {1, 2, 3}, {1}, {1}])

    def test_a_second_time_changes_nothing(self):
        """A new series gets this five times in a row."""
        self.show([True] * 4, "on")
        self.apply()
        self.world.calls.clear()
        self.apply()
        self.assertEqual(self.world.writes, [])

    def test_the_flags_go_first_and_off_comes_before_on(self):
        """Sonarr must stop looking for the unwanted ones as early as possible."""
        self.show([True, False, True, True], "")
        self.sonarr._set_all(1, 3, True)
        self.apply()
        steps = [c.kwargs["json"].get("monitored", "flags") for c in self.world.calls if self.world.changes(c)]
        self.assertEqual(steps, ["flags", False, True])

    def test_a_tag_written_in_the_same_second_survives(self):
        self.show([True] * 4, "on")
        self.world.after = (lambda call: self.sonarr.series[1].update(tags=[4, 5])
                            if (call.method, call.path) == ("GET", "/api/v3/series/1") else None)
        self.apply()
        self.assertEqual(self.sonarr.series[1]["tags"], [4, 5])
        self.assertTrue(self.sonarr.series[1]["monitored"])

    def test_nothing_changes_when_the_series_cannot_be_read(self):
        self.show([True] * 4, "on")
        episodes = ma.sonarr_get("/episode?seriesId=1")
        for bad in (Answer(500, {}), Answer(404, {}), Answer(200, None), Answer(200, []), DOWN):
            with self.subTest(bad), self.world.broken("GET", "/series/1", bad) as rule:
                self.swallow(self.apply, episodes=episodes)
                self.assertGreater(rule["used"], 0)
                self.assertEqual(self.world.writes, [])

    def test_dry_run(self):
        self.show([True] * 4, "on")
        with self.dry():
            self.apply()
        self.assertEqual(self.world.writes, [])

    def test_no_whole_series_is_sent_back_anywhere(self):
        for path in glob.glob(os.path.join(ROOT, "*.py")):
            with open(path, encoding="utf-8") as f:
                found = re.findall(r"""sonarr_put\(\s*f?["']/series/(?!editor)[^)]*""", f.read())
            self.assertEqual(found, [], os.path.basename(path))


class NewSeriesTests(SeasonCase):
    def test_first_season_whole_and_one_episode_of_the_others(self):
        """From the state Sonarr leaves after adding a show to the state the user gets."""
        self.sonarr.add(1, "Example Show", {n: (True, [ep(i, -30 + i, "on") for i in (1, 2, 3)])
                                            for n in range(4)}, added=-0.01)
        ma.set_initial_monitoring(self.conn)
        self.assertEqual([self.sonarr.on(1, n) for n in range(4)], [set(), {1, 2, 3}, {1}, {1}])
        self.assertEqual([self.sonarr.looked_for(1, n) for n in range(4)], [set(), {1, 2, 3}, {1}, {1}])
        self.assertEqual(self.sleeps, [15, 10, 20, 30])
        self.sonarr.announce(1, 1, 4, 3)
        self.sonarr.announce(1, 3, 4, 3)
        self.assertEqual((self.sonarr.on(1, 1), self.sonarr.on(1, 3)), ({1, 2, 3, 4}, {1}))


# ------------------------------------------------------------- queue cleanup
class QueueCleanupTests(SeasonCase):
    def setUp(self):
        super().setUp()
        self.sonarr.add(1, "Example Show", {
            1: (True, [ep(i, -40 + i, "on") for i in range(1, 7)]),
            2: (False, [ep(1, -9, "on")] + [ep(i, -9 + i) for i in range(2, 7)])})

    def grab(self, season, numbers, nzo, **more):
        self.sonarr.download(1, season, numbers, nzo, **more)
        self.world.slot(nzo)

    def clean(self):
        ma.cleanup_unwanted_queue_items(1, "Example Show")
        return self.sonarr.cancelled

    def test_a_double_episode_with_one_wanted_half_stays(self):
        self.grab(2, [1, 2], "nzo-first-wanted")
        self.assertEqual(self.clean(), [])
        self.sonarr.queue.reverse()
        self.assertEqual(self.clean(), [])
        self.assertEqual(self.world.job("nzo-first-wanted"), ("Normal", "Queued"))

    def test_a_download_without_a_wanted_episode_goes_once(self):
        self.grab(2, [2, 3, 4, 5, 6], "nzo-pack")
        self.grab(2, [4, 5], "nzo-double")
        self.grab(2, [3], "nzo-single")
        self.grab(1, [2], "nzo-wanted")
        self.assertEqual(sorted(self.clean()), ["nzo-double", "nzo-pack", "nzo-single"])
        self.assertEqual(len(self.world.writes), 3, "one delete per download")
        self.assertEqual([s["nzo_id"] for s in self.world.sab], ["nzo-wanted"])
        self.assertEqual(self.sonarr.blocklisted, [])

    def test_a_season_pack_with_one_wanted_episode_stays(self):
        self.grab(2, [1, 2, 3, 4, 5, 6], "nzo-pack")
        self.assertEqual(self.clean(), [])

    def test_the_wanted_half_is_on_the_next_page(self):
        self.sonarr.filler(199)
        self.grab(2, [2, 1], "nzo-double")
        self.assertEqual(self.clean(), [])

    def test_an_unwanted_download_on_page_three_is_found(self):
        self.sonarr.filler(450)
        self.grab(2, [2, 3], "nzo-late")
        self.assertEqual(self.clean(), ["nzo-late"])

    def test_an_episode_nobody_knows_is_not_unwanted(self):
        """Announced a moment ago, or a record without an episode: unknown, so the download stays."""
        for unknown in (4_000_000, None):
            with self.subTest(unknown):
                self.grab(2, [2, 3], f"nzo-{unknown}")
                self.sonarr.queue[-1]["episodeId"] = unknown
                self.assertEqual(self.clean(), [])

    def test_waiting_releases_are_judged_one_by_one(self):
        """They have no downloadId yet and must not count as one big download."""
        self.sonarr.download(1, 2, [1], None, status="delay", title="wanted")
        self.sonarr.download(1, 2, [2], None, status="delay", title="unwanted")
        self.sonarr.download(1, 2, [3], None, status="delay", title="unwanted too")
        self.assertEqual(sorted(self.clean()), ["unwanted", "unwanted too"])
        self.assertEqual([r["title"] for r in self.sonarr.queue], ["wanted"])

    def test_a_waiting_release_with_one_wanted_half_stays(self):
        """It has one record per episode, and deleting one of them drops all of it."""
        self.sonarr.download(1, 2, [1, 2], None, status="delay", title="double", indexer="A", protocol="usenet")
        self.assertEqual(self.clean(), [])
        self.sonarr.queue.reverse()
        self.assertEqual(self.clean(), [])
        self.assertEqual(len(self.sonarr.queue), 2)

    def test_a_waiting_release_without_a_wanted_episode_goes_once(self):
        self.sonarr.download(1, 2, [2, 3, 4], None, status="delay", title="pack", indexer="A", protocol="usenet")
        self.assertEqual(self.clean(), ["pack"])
        self.assertEqual(len(self.world.writes), 1, "one delete per release")

    def test_waiting_releases_that_differ_in_one_thing_are_not_one(self):
        self.sonarr.add(2, "Sample Series", {1: (True, [ep(1, -9, "on")])})
        same = {"title": "release", "indexer": "A", "protocol": "usenet"}
        for other in ({"title": "other"}, {"indexer": "B"}, {"protocol": "torrent"}, {"sid": 2}):
            with self.subTest(other):
                self.sonarr.queue, self.sonarr.cancelled = [], []
                self.sonarr.download(1, 2, [2], None, status="delay", **same)
                self.sonarr.download(other.get("sid", 1), 1, [1], None, status="delay",
                                     **{**same, **{k: v for k, v in other.items() if k != "sid"}})
                self.assertEqual(self.clean(), ["release"])
                self.assertEqual(len(self.sonarr.queue), 1)

    def test_other_shows_are_left_alone(self):
        self.sonarr.add(2, "Sample Series", {1: (False, [ep(1, -9), ep(2, -8)])})
        self.sonarr.download(2, 1, [1, 2], "nzo-other-show")
        self.grab(2, [2], "nzo-mine")
        self.assertEqual(self.clean(), ["nzo-mine"])

    def test_nothing_is_cancelled_when_the_queue_cannot_be_read_to_the_end(self):
        self.grab(2, [2], "nzo-unwanted")
        self.sonarr.filler(300)
        for page in (1, 2):
            for bad in BAD_ANSWERS:
                with self.subTest(page=page, bad=bad), self.world.broken("GET", "/queue", bad, page=page) as rule:
                    self.assertEqual(self.clean(), [])
                    self.assertGreater(rule["used"], 0)
        self.assertEqual(self.clean(), ["nzo-unwanted"])

    def test_nothing_is_cancelled_without_the_episode_list(self):
        self.grab(2, [2], "nzo-unwanted")
        for bad in BAD_ANSWERS:
            with self.subTest(bad), self.world.broken("GET", "/episode", bad):
                self.assertEqual(self.clean(), [])

    def test_one_refused_delete_does_not_stop_the_others(self):
        self.grab(2, [2], "nzo-a")
        self.grab(2, [3], "nzo-b")
        with self.world.broken("DELETE", f"/queue/{self.sonarr.queue[0]['id']}", Answer(400, {})):
            self.assertEqual(self.clean(), ["nzo-b"])

    def test_dry_run(self):
        self.grab(2, [2, 3], "nzo-pack")
        with self.dry():
            self.assertEqual(self.clean(), [])
        self.assertEqual(self.world.writes, [])


# -------------------------------------------------------------------- boosts
class BoostCase(SeasonCase):
    def setUp(self):
        super().setUp()
        self.sonarr.add(1, "Example Show", {1: (True, [ep(i, -40 + i, "on") for i in range(1, 6)])})

    def job(self, number, nzo, priority="Normal", status="Queued"):
        self.sonarr.download(1, 1, [number], nzo)
        self.world.slot(nzo, priority, status)

    def states(self):
        return {s["nzo_id"]: (s["priority"], s["status"]) for s in self.world.sab}


class SeasonBoostTests(BoostCase):
    """The downloads of a season that is being fetched with priority High."""

    def boost(self, priority="high"):
        season_starts.claim(self.conn, 1, 1, "Example Show", "someone", priority, episode=1)
        return force_queue.enforce(self.conn, ma)

    def test_nothing_is_lowered_and_nothing_is_resumed(self):
        self.job(1, "nzo-force", "Force")
        self.job(2, "nzo-paused", "Normal", "Paused")
        self.job(3, "nzo-normal")
        self.job(4, "nzo-low", "Low")
        self.boost()
        self.assertEqual(self.states(), {"nzo-force": ("Force", "Queued"), "nzo-paused": ("Normal", "Paused"),
                                         "nzo-normal": ("High", "Queued"), "nzo-low": ("High", "Queued")})

    def test_with_force_every_missing_episode_is_forced(self):
        for number in (2, 3, 4):
            self.job(number, f"nzo-{number}")
        self.boost("force")
        self.assertEqual([s["priority"] for s in self.world.sab], ["Force"] * 3)

    def test_jobs_that_are_high_already_need_nothing(self):
        self.job(1, "nzo-high", "High")
        self.job(2, "nzo-force", "Force")
        self.assertEqual(self.boost(), 0)
        self.assertEqual(self.world.writes, [])

    def test_a_job_on_page_three_is_found(self):
        self.sonarr.filler(450)
        self.job(2, "nzo-late")
        self.boost()
        self.assertEqual(self.states(), {"nzo-late": ("High", "Queued")})

    def test_a_refused_change_is_tried_again(self):
        self.job(2, "nzo-a")
        with self.world.broken("GET", "/api", Answer(200, {"position": -1}), name="priority"):
            self.assertEqual(self.boost(), 0)
        self.assertEqual(self.boost(), 1)
        self.assertEqual(self.states(), {"nzo-a": ("High", "Queued")})

    def test_an_unreadable_queue_changes_nothing(self):
        self.job(2, "nzo-a")
        self.sonarr.filler(300)
        with self.world.broken("GET", "/queue", Answer(500, {}), page=2):
            self.boost()
        self.assertEqual(self.states(), {"nzo-a": ("Normal", "Queued")})

    def test_dry_run_changes_nothing(self):
        self.job(2, "nzo-a")
        self.job(3, "nzo-high", "High")
        season_starts.claim(self.conn, 1, 1, "Example Show", "someone", "high", episode=1)
        before = self.dump()
        with self.dry():
            force_queue.enforce(self.conn, ma)
        self.assertEqual(self.world.writes, [])
        self.assertEqual(self.dump(), before)
        self.boost()
        self.assertEqual(self.world.job("nzo-a"), ("High", "Queued"))


class InProgressBoostTests(BoostCase):
    def boost(self):
        ma._boost_in_progress_season(self.conn, 1, 1, "Example Show")

    def marked(self):
        return {n for n in range(1, 6) if ma.is_episode_boosted(self.conn, 1, 1, n)}

    def test_force_stays_force(self):
        self.job(2, "nzo-force", "Force")
        self.job(3, "nzo-high", "High")
        self.job(4, "nzo-normal")
        self.boost()
        self.assertEqual([s["priority"] for s in self.world.sab], ["Force", "High", "High"])
        self.assertEqual(len(self.world.writes), 1)
        self.assertEqual(self.marked(), {2, 3, 4})

    def test_a_paused_job_stays_paused_and_is_raised_once_it_runs_again(self):
        self.job(2, "nzo-paused", "Normal", "Paused")
        self.boost()
        self.assertEqual(self.states(), {"nzo-paused": ("Normal", "Paused")})
        self.world.sab[0]["status"] = "Queued"  # the user resumes it
        self.boost()
        self.assertEqual(self.states(), {"nzo-paused": ("High", "Queued")})

    def test_a_paused_job_is_never_noted_as_done(self):
        for label in ("Normal", "High", "Force"):
            with self.subTest(label):
                self.world.sab.clear()
                self.sonarr.queue.clear()
                self.job(2, "nzo-paused", label, "Paused")
                self.boost()
                self.assertEqual((self.world.writes, self.marked()), ([], set()))

    def test_a_job_on_page_three_is_found(self):
        self.sonarr.filler(450)
        self.job(2, "nzo-late")
        self.boost()
        self.assertEqual(self.states(), {"nzo-late": ("High", "Queued")})

    def test_an_unreadable_queue_changes_nothing(self):
        self.job(2, "nzo-a")
        self.sonarr.filler(300)
        for bad in BAD_ANSWERS:
            with self.subTest(bad), self.world.broken("GET", "/queue", bad, page=2):
                self.boost()
                self.assertEqual((self.world.writes, self.marked()), ([], set()))

    def test_dry_run_leaves_no_marker(self):
        self.job(2, "nzo-a")
        self.job(3, "nzo-high", "High")
        before = self.dump()
        with self.dry():
            self.boost()
        self.assertEqual(self.world.writes, [])
        self.assertEqual(self.dump(), before)


class FavoritesPriorityTests(SeasonCase):
    """favorites.apply_priorities: the same rules for the film of a heart."""

    def setUp(self):
        super().setUp()
        self.patch(patch.object(favorites, "FAVORITES_SAB_PRIORITY", "high"))
        favorites.reset_state()
        self.addCleanup(favorites.reset_state)
        favorites._record(self.conn, "movie", 501, 11, "Example Film", "someone", "upgraded",
                          priority_state="pending")
        self.world.radarr_queue = [{"id": 1, "movieId": 11, "downloadId": "nzo-film"}]

    def apply(self, dry=False):
        favorites.apply_priorities(self.conn, dry)
        return self.conn.execute("SELECT priority_state FROM favorite_items").fetchone()[0]

    def test_raised(self):
        self.world.slot("nzo-film")
        self.assertEqual(self.apply(), "set")
        self.assertEqual(self.world.job("nzo-film"), ("High", "Queued"))

    def test_as_high_already_counts_as_done(self):
        for label in ("High", "Force", "Repair"):
            with self.subTest(label):
                self.conn.execute("UPDATE favorite_items SET priority_state = 'pending'")
                self.world.sab.clear()
                self.world.slot("nzo-film", label)
                self.assertEqual(self.apply(), "set")
                self.assertEqual(self.world.job("nzo-film"), (label, "Queued"))
        self.assertEqual(self.world.writes, [])

    def test_a_paused_job_stays_paused_and_is_raised_once_it_runs_again(self):
        self.world.slot("nzo-film", "Normal", "Paused")
        self.apply()
        self.assertEqual(self.world.job("nzo-film"), ("Normal", "Paused"))
        self.world.sab[0]["status"] = "Queued"
        self.assertEqual(self.apply(), "set")
        self.assertEqual(self.world.job("nzo-film"), ("High", "Queued"))

    def test_a_paused_job_is_never_noted_as_done(self):
        for setting in ("high", "low"):
            for label in ("Low", "Normal", "High", "Force"):
                with self.subTest(setting=setting, label=label), \
                        patch.object(favorites, "FAVORITES_SAB_PRIORITY", setting):
                    self.world.sab.clear()
                    self.world.slot("nzo-film", label, "Paused")
                    self.assertEqual(self.apply(), "pending")
        self.assertEqual(self.world.writes, [])

    def test_low_still_lowers(self):
        self.world.slot("nzo-film")
        with patch.object(favorites, "FAVORITES_SAB_PRIORITY", "low"):
            self.assertEqual(self.apply(), "set")
        self.assertEqual(self.world.job("nzo-film"), ("Low", "Queued"))

    def test_a_job_on_a_later_page_is_found(self):
        self.world.radarr_queue[:0] = [{"id": 100 + n, "movieId": 9000 + n, "downloadId": f"other-{n}"}
                                       for n in range(1200)]
        self.world.slot("nzo-film")
        self.assertEqual(self.apply(), "set")

    def test_an_unreadable_queue_changes_nothing(self):
        self.world.slot("nzo-film")
        for bad in BAD_ANSWERS:
            with self.subTest(bad), self.world.broken("GET", "/queue", bad):
                self.assertEqual(self.apply(), "pending")
        self.assertEqual(self.world.writes, [])

    def test_dry_run(self):
        for label in ("Normal", "High"):
            self.world.sab.clear()
            self.world.slot("nzo-film", label)
            for how in ({"dry": True}, {}):  # its own switch, and the one for everything
                with self.subTest(label, **how), (self.dry() if not how else contextlib.nullcontext()):
                    self.assertEqual(self.apply(**how) if how else self.apply(favorites.is_dry_run()), "pending")
        self.assertEqual(self.world.writes, [])


# ------------------------------------------------------ reprocess, stale rows
class ReprocessTests(SeasonCase):
    def setUp(self):
        super().setUp()
        self.sonarr.add(1, "Example Show", {n: (n == 2, [ep(i, -30 + i, "on") for i in (1, 2)]) for n in (1, 2)})
        self.done(1)
        self.done(2, "Sample Series")
        self.unlocked(1, 1)
        self.unlocked(1, 2)

    def test_dry_run_deletes_nothing_and_says_what_it_would_delete(self):
        before = self.dump()
        with self.dry():
            ma.run_reprocess(1)
        self.assertEqual(self.dump(), before)
        self.assertEqual(self.world.writes, [])
        lines = [line for line in self.handler.lines if "DRY RUN" in line and "Example Show" in line]
        self.assertTrue(any(re.search(r"clear|delete|remove|forget", line, re.I) for line in lines), lines)

    def test_for_real_it_starts_from_the_beginning(self):
        ma.run_reprocess(1)
        self.assertEqual(self.known("processed_series"), {1, 2})
        self.assertEqual(self.conn.execute("SELECT season_number FROM unlocked_seasons").fetchall(), [(1,)])
        self.assertEqual((self.sonarr.on(1, 1), self.sonarr.on(1, 2)), ({1, 2}, {1}))
        self.assertEqual(self.sonarr.flags(1), {1: True, 2: False})


class StaleRowsTests(SeasonCase):
    def setUp(self):
        super().setUp()
        self.sonarr.add(1, "Example Show", {1: (True, [ep(1, -9, "on")])})
        self.sonarr.add(2, "Sample Series", {1: (True, [ep(1, -9, "on")])})

    def clean(self):
        ma.cleanup_stale_db_entries(self.conn)
        return {table: self.known(table) for table in TABLES}

    def test_removed_from_every_table(self):
        for table in TABLES:
            self.row(table, 1)
            self.row(table, 99)
        self.assertEqual(self.clean(), {table: {1} for table in TABLES})

    def test_a_row_in_only_one_table_is_enough(self):
        for table in TABLES:
            with self.subTest(table):
                self.row("processed_series", 1)
                self.row(table, 99)
                self.assertEqual(self.clean()[table] - {1}, set())
                with self.conn:
                    self.conn.execute("DELETE FROM processed_series")

    def test_known_in_any_table_is_enough_to_trust_the_list(self):
        """The only set-up show was deleted; another table still knows a show that is there."""
        for table in TABLES[1:]:
            with self.subTest(table):
                self.row("processed_series", 99)
                self.row(table, 2)
                self.assertEqual(self.clean()["processed_series"], set())
                with self.conn:
                    self.conn.execute(f"DELETE FROM {table}")

    def test_a_foreign_list_deletes_nothing(self):
        for number, table in enumerate(TABLES):
            self.row(table, 90 + number)
        before = self.dump()
        self.clean()
        self.assertEqual(self.dump(), before)

    def test_a_foreign_list_and_no_set_up_show(self):
        for table in TABLES[1:]:
            self.row(table, 99)
        self.assertEqual(self.clean(), {"processed_series": set(), **{table: {99} for table in TABLES[1:]}})

    def test_an_empty_or_unreadable_list_deletes_nothing(self):
        for table in TABLES:
            self.row(table, 1)
            self.row(table, 99)
        before = self.dump()
        for bad in (Answer(200, []), *BAD_ANSWERS):
            with self.subTest(bad), self.world.broken("GET", "/series", bad):
                self.clean()
                self.assertEqual(self.dump(), before)

    def test_dry_run(self):
        for table in TABLES:
            self.row(table, 1)
            self.row(table, 99)
        before = self.dump()
        with self.dry():
            self.clean()
        self.assertEqual(self.dump(), before)


# -------------------------------------------------------------------- repair
class RepairCase(SeasonCase):
    def running_season(self, sid=1, title="Example Show", missed=(4, 5), upcoming=(6, 7), unlock=True):
        """Season 2 was unlocked 30 days ago after its episode 2; its flag stayed off,
        so everything announced since then is off."""
        self.sonarr.add(sid, title, {
            1: (True, [ep(1, -200, "on file"), ep(2, -193, "on file")]),
            2: (False, [ep(1, -60, "on file"), ep(2, -53, "on file"), ep(3, -40)]
                + [ep(n, -10 + 0.1 * n) for n in missed] + [ep(n, 3 + n) for n in upcoming]),
            3: (False, [ep(1, -5, "on"), ep(2, -4), ep(3, 5)])})
        self.unlocked(sid, 1, -200)
        if unlock:
            self.unlocked(sid, 2, -30)

    def repair(self):
        self.swallow(ma.repair_missed_episodes, self.conn)

    def assert_repaired(self, sid=1, missed=(4, 5), upcoming=(6, 7)):
        self.assertEqual(self.sonarr.flags(sid), {1: True, 2: True, 3: False})
        self.assertEqual(self.sonarr.on(sid, 2), {1, 2, *missed, *upcoming})
        self.assertEqual(self.sonarr.looked_for(sid, 2), set(missed))
        self.assertEqual((self.sonarr.on(sid, 3), self.sonarr.looked_for(sid, 3)), ({1}, set()))

    def assert_untouched(self):
        self.assertEqual(self.world.writes, [])

    def remembered(self):
        self.conn.commit()
        return self.conn.execute("SELECT value FROM app_state WHERE key = ?", (REPAIR_KEY,)).fetchone()


class RepairTests(RepairCase):
    def test_what_was_announced_later_comes(self):
        self.running_season()
        self.repair()
        self.assert_repaired()
        self.assertEqual([c["name"] for c in self.sonarr.commands], ["EpisodeSearch"])
        self.assertEqual(self.alerts, [])
        self.sonarr.announce(1, 2, 8, 20)
        self.assertIn(8, self.sonarr.on(1, 2), "and from now on by itself")

    def test_one_search_per_season(self):
        self.running_season(1)
        self.running_season(2, "Sample Series", missed=(4, 5, 6), upcoming=())
        self.repair()
        self.assert_repaired(1)
        self.assert_repaired(2, missed=(4, 5, 6), upcoming=())
        self.assertEqual(sorted(len(c["episodeIds"]) for c in self.sonarr.commands), [2, 3])

    def test_a_season_whose_files_were_deleted_is_not_touched(self):
        """Watched and cleaned up: they must not come back."""
        self.running_season()
        for number in (4, 5):
            self.sonarr.remember(1, 2, number, "grabbed", "downloadFolderImported", "episodeFileDeleted")
        self.repair()
        self.assert_untouched()
        self.assertEqual(ma.find_missed_episodes(self.conn, ma.sonarr_get("/series")), [])

    def test_a_show_that_is_switched_off_is_not_looked_at(self):
        self.running_season(1)
        self.running_season(2, "Sample Series")
        self.sonarr.series[1]["monitored"] = False
        found = ma.find_missed_episodes(self.conn, ma.sonarr_get("/series"))
        self.assertEqual([item["series_id"] for item in found], [2])
        self.sonarr.series[2]["monitored"] = False
        self.assertEqual(ma.find_missed_episodes(self.conn, ma.sonarr_get("/series")), [])
        self.repair()
        self.assert_untouched()

    def test_any_line_of_history_is_enough(self):
        for event in ("grabbed", "downloadFailed", "downloadIgnored", "downloadFolderImported",
                      "episodeFileDeleted"):
            with self.subTest(event):
                self.sonarr.history.clear()
                self.sonarr.episodes.clear()
                with self.conn:
                    self.conn.execute("DELETE FROM app_state")
                    self.conn.execute("DELETE FROM unlocked_seasons")
                self.running_season(missed=(4,), upcoming=())
                self.sonarr.remember(1, 2, 4, event)
                self.repair()
                self.assert_untouched()

    def test_a_deleted_episode_stays_away_next_to_a_missed_one(self):
        self.running_season()
        self.sonarr.remember(1, 2, 4, "grabbed", "downloadFolderImported", "episodeFileDeleted")
        self.repair()
        self.assertEqual(self.sonarr.on(1, 2), {1, 2, 5, 6, 7})
        self.assertEqual(self.sonarr.looked_for(1, 2), {5})

    def test_episodes_that_aired_before_the_unlock_are_not_touched(self):
        """Episode 3 is off and missing too, but the unlock had seen it: somebody switched it off."""
        self.running_season(missed=(), upcoming=(6, 7))
        self.repair()
        self.assert_untouched()

    def test_the_day_of_the_unlock_goes_by_the_hour(self):
        """Sonarr writes ...Z, the database +00:00 and fractions: compared as text they mix."""
        self.running_season(missed=(), upcoming=())
        unlocked = (NOW - timedelta(days=12)).replace(hour=12, minute=0, second=0, microsecond=500)
        with self.conn:
            self.conn.execute("UPDATE unlocked_seasons SET unlocked_at = ? WHERE season_number = 2",
                              (unlocked.isoformat(),))
        for number, hour in ((4, 11), (5, 13)):
            self.sonarr._episode(1, 2, ep(number, None))
            self.sonarr.episodes[self.sonarr.id_of(1, 2, number)]["airDateUtc"] = \
                unlocked.replace(hour=hour, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.repair()
        self.assertEqual((self.sonarr.on(1, 2), self.sonarr.looked_for(1, 2)), ({1, 2, 5}, {5}))

    def test_a_season_whose_flag_is_on_is_not_touched(self):
        """Somebody switched single episodes off by hand."""
        self.running_season()
        self.sonarr._season_pass({"series": [{"id": 1, "seasons": [{"seasonNumber": 2, "monitored": True}]}]})
        self.repair()
        self.assert_untouched()

    def test_a_season_that_was_never_unlocked_is_not_touched(self):
        self.running_season(unlock=False)
        self.repair()
        self.assert_untouched()

    def test_episodes_that_are_there_or_on_are_not_missed(self):
        self.running_season()
        self.sonarr.episodes[self.sonarr.id_of(1, 2, 4)]["hasFile"] = True
        self.sonarr.episodes[self.sonarr.id_of(1, 2, 5)]["monitored"] = True
        self.repair()
        self.assert_untouched()

    def test_an_episode_without_a_date_is_not_missed_but_has_not_aired_either(self):
        self.running_season(missed=(), upcoming=())
        self.sonarr._episode(1, 2, ep(9, None))
        self.repair()
        self.assert_untouched()
        with self.conn:
            self.conn.execute("DELETE FROM app_state")
        self.sonarr._episode(1, 2, ep(4, -10))
        self.repair()
        self.assertEqual((self.sonarr.on(1, 2), self.sonarr.looked_for(1, 2)), ({1, 2, 4, 9}, {4}))

    def test_an_unreadable_unlock_time_is_unknown_not_long_ago(self):
        self.running_season(1)
        self.running_season(2, "Sample Series")
        for junk in (None, "", "yesterday"):
            with self.subTest(junk):
                with self.conn:
                    self.conn.execute("UPDATE unlocked_seasons SET unlocked_at = ? WHERE sonarr_id = 1", (junk,))
                self.repair()
                self.assertEqual((self.sonarr.flags(1)[2], self.sonarr.on(1, 2)), (False, {1, 2}))

    def test_rows_of_shows_and_seasons_that_are_gone_do_not_matter(self):
        self.running_season()
        self.unlocked(99, 1)
        self.unlocked(1, 9)
        self.repair()
        self.assert_repaired()

    def test_finding_only_reads(self):
        self.running_season()
        before = self.dump()
        found = ma.find_missed_episodes(self.conn, ma.sonarr_get("/series"))
        self.assertEqual([(item["series_id"], item["title"], item["season"]) for item in found],
                         [(1, "Example Show", 2)])
        self.assertEqual([[e["episodeNumber"] for e in found[0][part]] for part in ("missed", "upcoming")],
                         [[4, 5], [6, 7]])
        self.assert_untouched()
        self.assertEqual(self.dump(), before)


class RepairLimitTests(RepairCase):
    def shows(self, *sizes):
        for sid, size in enumerate(sizes, 1):
            self.running_season(sid, f"Example Show {sid}", missed=range(4, 4 + size), upcoming=())

    def test_as_much_as_is_allowed(self):
        self.shows(7, 7, 6)
        self.repair()
        for sid, size in enumerate((7, 7, 6), 1):
            self.assert_repaired(sid, missed=range(4, 4 + size), upcoming=())
        self.assertEqual(self.alerts, [])

    def too_many(self, *sizes):
        self.shows(*sizes)
        self.repair()
        self.assert_untouched()
        self.assertEqual(len(self.alerts), 1)
        with self.conn:  # as if the alert's own quiet time were over
            self.conn.execute("DELETE FROM app_state WHERE key LIKE 'alert%'")
        self.repair()
        self.assert_untouched()
        self.assertEqual(len(self.alerts), 1, "it is not tried again")

    def test_too_many_seasons(self):
        self.too_many(1, 1, 1, 1)

    def test_too_many_episodes_in_one_season(self):
        self.too_many(21)

    def test_too_many_episodes_together(self):
        self.too_many(7, 7, 7)

    def test_the_alert_has_its_own_key(self):
        self.shows(21)
        self.repair()
        self.assertIsNotNone(db.get_state(self.conn, "alert:season-repair"))

    def polls(self, count):
        """Polls so far apart that the quiet time after a failed delivery is over."""
        for _ in range(count):
            with self.conn:
                self.conn.execute("DELETE FROM app_state WHERE key LIKE 'alert:%'")
            self.repair()

    def test_an_alert_that_could_not_be_delivered_is_sent_later(self):
        self.shows(21)
        lost = {"webhook": (False, 500), "email": None}
        with patch.object(alerts, "deliver", return_value=lost) as deliver:
            self.repair()
            self.polls(2)
        self.assertEqual(deliver.call_count, 3)
        self.world.calls.clear()
        self.polls(1)
        self.assertEqual(len(self.alerts), 1)
        self.assertIn("21 episodes in 1 seasons", self.alerts[0][1])
        self.polls(3)
        self.assertEqual(len(self.alerts), 1, "sent once")
        self.assertEqual(self.world.calls, [], "nobody looks at Sonarr again")

    def test_an_alert_held_back_by_the_daily_limit_is_sent_later(self):
        self.shows(21)
        db.set_state(self.conn, alerts.SENT_KEY, [db.iso(NOW)] * alerts.MAX_PER_DAY)
        self.repair()
        self.assertEqual(self.alerts, [])
        db.del_state(self.conn, alerts.SENT_KEY)
        self.repair()
        self.assertEqual(len(self.alerts), 1)

    def test_the_alert_is_given_up_after_two_days_of_polls(self):
        self.shows(21)
        lost = {"webhook": (False, 500), "email": None}
        with patch.object(alerts, "deliver", return_value=lost) as deliver:
            self.repair()
            self.polls(205)
        self.assertEqual(deliver.call_count, 200)
        self.polls(1)
        self.assertEqual(self.alerts, [])
        self.assertTrue(all(type(n) is int for n in json.loads(self.remembered()[0]).values()))

    def test_dry_run_leaves_an_alert_that_is_due_alone(self):
        self.shows(21)
        with patch.object(alerts, "deliver", return_value={"webhook": (False, 500), "email": None}):
            self.repair()
        before = self.dump()
        with self.dry():
            self.repair()
        self.assertEqual((self.alerts, self.dump()), ([], before))

    def test_seasons_without_a_missed_episode_do_not_count(self):
        self.shows(1, 0, 0, 0, 0)
        self.repair()
        self.assert_repaired(1, missed=(4,), upcoming=())
        self.assertEqual(self.alerts, [])


class RepairOnceTests(RepairCase):
    def test_only_once_per_database(self):
        self.running_season()
        self.repair()
        self.assert_repaired()
        self.world.calls.clear()
        self.running_season(2, "Sample Series")
        self.repair()
        self.assert_untouched()
        self.assertEqual(self.world.reads("/history/series"), [])

    def test_nothing_to_repair_is_an_answer_too(self):
        self.running_season(missed=())
        self.repair()
        self.assertIsNotNone(self.remembered())
        self.running_season(2, "Sample Series")
        self.repair()
        self.assert_untouched()

    def test_only_numbers_are_remembered(self):
        self.running_season()
        self.repair()

        def leaves(value):
            for item in value.values() if isinstance(value, dict) else value if isinstance(value, list) else []:
                yield from leaves(item)
            if not isinstance(value, (dict, list)):
                yield value

        value = json.loads(self.remembered()[0])
        self.assertTrue(all(isinstance(leaf, (int, float)) for leaf in leaves(value)), value)

    def test_a_failed_read_changes_nothing_and_the_next_poll_tries_again(self):
        self.running_season(1)
        self.running_season(2, "Sample Series")
        for path, query in (("/series", {}), ("/episode", {"seriesId": 1}), ("/episode", {"seriesId": 2}),
                            ("/history/series", {"seriesId": 1}), ("/history/series", {"seriesId": 2})):
            for bad in BAD_ANSWERS:
                with self.subTest(path=path, bad=bad, **query):
                    with self.world.broken("GET", path, bad, **query) as rule:
                        self.repair()
                    self.assertGreater(rule["used"], 0)
                    self.assert_untouched()
                    self.assertIsNone(self.remembered())
        self.repair()
        self.assert_repaired(1)
        self.assert_repaired(2)
        self.assertEqual(self.alerts, [])

    def failed_write(self, method, path):
        """The first poll could not finish. Whatever it left behind, the polls after it must."""
        self.running_season()
        with self.world.broken(method, path, Answer(500, {})) as rule:
            ma.run_once()
        self.assertGreater(rule["used"], 0)
        ma.run_once()
        ma.run_once()
        self.assert_repaired()

    def test_the_flag_call_fails(self):
        self.failed_write("POST", "/seasonpass")

    def test_the_episode_call_fails(self):
        self.failed_write("PUT", "/episode/monitor")

    def test_the_search_fails(self):
        self.failed_write("POST", "/command")

    def test_no_confirmation_is_not_done(self):
        """Rate limited on every try, or an answer without a usable body: nothing is raised."""
        self.running_season()
        for method, path, silent in (("POST", "/seasonpass", BUSY), ("PUT", "/episode/monitor", BUSY),
                                     ("POST", "/command", BUSY), ("POST", "/command", Answer(200, None)),
                                     ("POST", "/command", Answer(200, {}))):
            with self.subTest(path=path, silent=silent.status_code):
                with self.world.broken(method, path, silent) as rule:
                    self.repair()
                self.assertGreater(rule["used"], 0)
                self.assertEqual((self.plan()["pending"], len(self.plan()["open"])), (1, 1))
        self.repair()
        self.assert_repaired()
        self.assertEqual(self.plan()["pending"], 0)

    def plan(self):
        return json.loads(self.remembered()[0])

    def half_done(self, method="POST", path="/command", **show):
        """One poll that could not finish. The next one has a plan to work off."""
        self.running_season(**show)
        with self.world.broken(method, path, Answer(500, {})):
            self.repair()
        self.assertEqual(self.plan()["pending"], 1)
        self.world.calls.clear()
        self.sonarr.searched.clear()

    def test_the_plan_is_stored_before_the_first_change(self):
        self.running_season()
        seen = []

        def look(call):
            if self.world.changes(call):
                with contextlib.closing(db.connect()) as other:
                    seen.append(db.get_state(other, REPAIR_KEY))
        self.world.after = look
        self.repair()
        ids = [self.sonarr.id_of(1, 2, n) for n in (4, 5)]
        self.assertEqual(len(seen), 3)
        for plan in seen:
            self.assertEqual(plan["pending"], 1)
            self.assertEqual(plan["open"], [{"series": 1, "season": 2, "missed": ids, "failed": 0}])
        self.assertEqual((self.plan()["pending"], self.plan()["open"]), (0, []))

    def test_only_the_season_that_failed_is_done_again(self):
        self.running_season(1)
        self.running_season(2, "Sample Series")
        with self.world.broken("POST", "/seasonpass", Answer(400, {}), times=1):
            self.repair()
        self.assert_repaired(2)
        self.assertEqual((self.sonarr.flags(1)[2], self.sonarr.on(1, 2)), (False, {1, 2}))
        self.repair()
        self.assert_repaired(1)
        self.assertEqual(len(self.sonarr.commands), 2, "one search per season")
        self.world.calls.clear()
        self.repair()
        self.assertEqual(self.world.calls, [])

    def test_what_came_or_went_since_is_left_out(self):
        self.half_done("PUT", "/episode/monitor", missed=(4, 5, 8, 9))
        self.sonarr.episodes[self.sonarr.id_of(1, 2, 4)]["hasFile"] = True
        self.sonarr.remember(1, 2, 5, "grabbed", "episodeFileDeleted")
        del self.sonarr.episodes[self.sonarr.id_of(1, 2, 8)]
        self.repair()
        self.assertEqual((self.sonarr.flags(1)[2], self.sonarr.on(1, 2)), (True, {1, 2, 6, 7, 9}))
        self.assertEqual(self.sonarr.commands[-1]["episodeIds"], [self.sonarr.id_of(1, 2, 9)])
        self.assertEqual(self.plan()["pending"], 0)

    def test_an_episode_that_aired_since_is_fetched_too(self):
        """It was only "upcoming" in the plan, and nobody looks a second time."""
        self.half_done("POST", "/seasonpass")
        plan = self.plan()
        db.set_state(self.conn, REPAIR_KEY, {**plan, "planned_at": plan["planned_at"] - 2 * 86400})
        self.sonarr.episodes[self.sonarr.id_of(1, 2, 6)]["airDateUtc"] = air(-1)
        self.repair()
        self.assert_repaired(missed=(4, 5, 6), upcoming=(7,))

    def test_a_season_with_nothing_left_is_not_touched(self):
        self.half_done("POST", "/seasonpass")
        for number in (4, 5):
            self.sonarr.remember(1, 2, number, "grabbed", "downloadFolderImported", "episodeFileDeleted")
        self.repair()
        self.assert_untouched()
        self.assertEqual(self.plan()["pending"], 0)

    def test_a_half_done_season_with_nothing_missed_left_still_gets_its_upcoming_ones(self):
        """Its flag is on but its known episodes are off, and nobody else would switch them on."""
        self.half_done("PUT", "/episode/monitor")
        self.assertTrue(self.sonarr.flags(1)[2])
        for number in (4, 5):
            self.sonarr.remember(1, 2, number, "grabbed", "downloadFolderImported", "episodeFileDeleted")
        self.repair()
        self.assertEqual((self.sonarr.on(1, 2), self.sonarr.on(1, 3)), ({1, 2, 6, 7}, {1}))
        self.assertEqual(self.sonarr.commands, [], "there is nothing to search for")
        self.assertEqual(self.plan()["pending"], 0)

    def test_a_show_that_was_removed_or_switched_off_since(self):
        for gone in (True, False):
            with self.subTest(gone=gone):
                with self.conn:
                    self.conn.execute("DELETE FROM app_state")
                    self.conn.execute("DELETE FROM unlocked_seasons")
                self.sonarr.episodes.clear()
                self.half_done()
                self.sonarr.add(2, "Sample Series", {})
                if gone:
                    del self.sonarr.series[1]
                else:
                    self.sonarr.series[1]["monitored"] = False
                self.repair()
                self.assert_untouched()
                self.assertEqual(self.plan()["pending"], 0)

    def test_a_failed_read_at_a_later_poll_changes_nothing(self):
        self.half_done("POST", "/seasonpass")
        for path in ("/series", "/episode", "/history/series"):
            for bad in BAD_ANSWERS:
                with self.subTest(path=path, bad=bad):
                    db.set_state(self.conn, REPAIR_KEY, {**self.plan(), "open": [
                        {**self.plan()["open"][0], "failed": 0}]})
                    with self.world.broken("GET", path, bad) as rule:
                        self.repair()
                    self.assertGreater(rule["used"], 0)
                    self.assert_untouched()
                    self.assertEqual(self.plan()["pending"], 1)
        self.repair()
        self.assert_repaired()

    def test_it_gives_up_on_a_season_after_ten_failed_polls(self):
        self.running_season()
        with self.world.broken("POST", "/command", Answer(400, {})):
            for _ in range(9):
                self.repair()
            self.assertEqual((self.plan()["pending"], self.plan()["open"][0]["failed"]), (1, 9))
            self.assertNotIn("Giving up", self.log)
            self.repair()
        self.assertRegex(self.log, "Giving up on the missed episodes of Example Show Season 2")
        self.assertEqual((self.plan()["pending"], self.plan()["given_up"]), (0, 1))
        self.world.calls.clear()
        self.repair()
        self.assertEqual(self.world.calls, [])

    def test_polls_without_any_answer_from_sonarr_do_not_use_up_the_tries(self):
        self.half_done()
        with self.world.broken("GET", "/series", DOWN):
            for _ in range(12):
                self.repair()
        self.repair()
        self.assert_repaired()

    def test_dry_run_leaves_an_open_plan_alone(self):
        self.half_done()
        before = self.dump()
        with self.dry():
            self.repair()
        self.assert_untouched()
        self.assertEqual(self.dump(), before)
        self.repair()
        self.assert_repaired()

    def test_dry_run_only_lists(self):
        self.running_season()
        before = self.dump()
        with self.dry():
            self.repair()
        self.assert_untouched()
        self.assertEqual(self.dump(), before)
        self.assertIn("Example Show", self.log)
        self.repair()
        self.assert_repaired()

    def test_dry_run_with_too_many_sends_no_alert(self):
        self.running_season(missed=range(4, 30), upcoming=())
        before = self.dump()
        with self.dry():
            self.repair()
        self.assert_untouched()
        self.assertEqual((self.alerts, self.dump()), ([], before))


# ------------------------------------------------------------------- the poll
STEPS = {  # step -> words of which one must be in the last line when it fails
    "set_initial_monitoring": "monitoring|initial|new", "check_watch_progress": "watch|progress",
    "boost_in_progress_episodes": "boost", "resolve_all_blocked_imports": "import",
    "repair_missed_episodes": "repair|missed", "cleanup_stale_db_entries": "clean|stale",
}


class PollTests(RepairCase):
    def busy_day(self):
        """Something to do for every step of the poll."""
        s = self.sonarr
        self.running_season()                                                    # repair
        s.add(2, "Sample Series", {n: (True, [ep(i, -30 + i, "on") for i in (1, 2, 3)]) for n in (1, 2)},
              added=-0.01)                                                       # a new show
        s.add(3, "Test Drama", {1: (True, [ep(i, -90 + i, "on file") for i in (1, 2, 3)]),
                                2: (False, [ep(1, -20, "on file"), ep(2, -13), ep(3, 1)])})
        self.unlocked(3, 1)                                                      # season 1 is watched: unlock 2
        s.add(4, "Another Story", {1: (True, [ep(1, -20, "on file"), ep(2, -13, "on"), ep(3, -6, "on")]),
                                   2: (False, [ep(1, -1, "on"), ep(2, 6)])})
        self.unlocked(4, 1)                                                      # season 1 is being watched: boost
        s.download(4, 1, [2], "nzo-next")
        self.world.slot("nzo-next")
        s.download(4, 2, [2], "nzo-unwanted")
        self.world.slot("nzo-unwanted")
        s.download(4, 1, [3], "nzo-blocked", trackedDownloadState="importBlocked", statusMessages=[
            {"title": "x", "messages": ["Episode matched to series by ID. Automatic import is not possible."]}])
        s.manual["nzo-blocked"] = [{"path": "/dl/a.mkv", "series": {"id": 4}, "quality": {},
                                    "episodes": [{"id": s.id_of(4, 1, 3)}]}]     # an import that is stuck
        for number in (1, 2, 3):
            self.world.watch(3, 1, number, days=-20)
        self.world.watch(4, 1, 1)
        for sid in (1, 3, 4):
            self.done(sid, self.sonarr.series[sid]["title"])
        for table in TABLES:
            self.row(table, 99)                                                  # rows of a show that is gone
        self.world.sessions = [{"UserId": USER, "UserName": "someone", "NowPlayingItem": {
            "Type": "Episode", "SeriesName": "Another Story", "SeriesId": "jf-4",
            "ParentIndexNumber": 2, "IndexNumber": 1}}]

    def test_everything_at_once(self):
        """Also proves that the dry run below had something to do in every step."""
        self.busy_day()
        ma.run_once()
        self.assert_repaired()
        self.assertEqual((self.sonarr.on(2, 1), self.sonarr.on(2, 2)), ({1, 2, 3}, {1}))
        self.assertEqual((self.sonarr.flags(3)[2], self.sonarr.on(3, 2)), (True, {1, 2, 3}))
        self.assertEqual(self.world.job("nzo-next"), ("High", "Queued"))
        self.assertIn("ManualImport", [c["name"] for c in self.sonarr.commands])
        self.assertTrue(all(99 not in self.known(table) for table in TABLES))
        ma.run_webhook(4)
        self.assertEqual(self.sonarr.cancelled, ["nzo-unwanted"])
        ma.run_playback()
        self.assertEqual(self.sonarr.on(4, 2), {1, 2})

    def test_a_dry_run_changes_nothing_anywhere(self):
        self.busy_day()
        before = self.dump()
        with self.dry():
            for run in (ma.run_once, ma.run_playback, ma.run_catchup, lambda: ma.run_webhook(4),
                        lambda: ma.run_webhook(2), lambda: ma.run_reprocess(1)):
                run()
        self.assertEqual(self.world.writes, [])
        self.assertEqual(self.dump(), before)
        self.assertEqual(self.alerts, [])

    def poll(self, *failing):
        """One poll with these steps failing. Returns (steps that ran, last log line)."""
        ran = []

        def step(name):
            def run(*args, **kwargs):
                ran.append(name)
                if name in failing:
                    raise RuntimeError("invented trouble")
            return run

        with contextlib.ExitStack() as stack:
            for name in STEPS:
                stack.enter_context(patch.object(ma, name, step(name)))
            self.handler.lines.clear()
            ma.run_once()
        return ran, self.handler.lines[-1]

    def test_a_failing_step_does_not_stop_the_others_and_is_named(self):
        ran, clean = self.poll()
        self.assertEqual(set(ran), set(STEPS))
        lines = {clean}
        for name, words in STEPS.items():
            with self.subTest(name):
                ran, last = self.poll(name)
                self.assertEqual(sorted(ran), sorted(STEPS))
                self.assertRegex(last.lower(), words)
                self.assertNotRegex(clean.lower(), words)
                self.assertNotIn(last, lines)
                lines.add(last)

    def test_two_failing_steps_are_both_named(self):
        last = self.poll("check_watch_progress", "cleanup_stale_db_entries")[1].lower()
        self.assertRegex(last, STEPS["check_watch_progress"])
        self.assertRegex(last, STEPS["cleanup_stale_db_entries"])

    def test_the_rest_is_done_when_the_first_step_gets_no_answer(self):
        """The same without replacing a step: Sonarr refuses the very first question."""
        self.busy_day()
        with self.world.broken("GET", "/series", Answer(400, {}), times=1):
            ma.run_once()
        self.assertEqual(self.sonarr.on(3, 2), {1, 2, 3})
        self.assert_repaired()
        self.assertTrue(all(99 not in self.known(table) for table in TABLES))
        self.assertEqual(self.sonarr.on(2, 2), {1, 2, 3}, "the new show waits for the next poll")
        ma.run_once()
        self.assertEqual(self.sonarr.on(2, 2), {1})


if __name__ == "__main__":
    unittest.main()
