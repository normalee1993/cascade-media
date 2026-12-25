"""Tests for keep.py (v1.14.0): stars and hearts decide what stays.

One small household with a memory stands behind requests: Jellyfin with accounts,
items and hearts, Radarr and Sonarr with tags, profiles, files and a queue, Seerr
with its people, Maintainerr with a "Leaving Soon" list. Stars go straight into
the table trakt_ratings. Each pass runs the hearts job and then keep.check(), as
the scheduler does, and a clock is moved by hand.

The tests look at what is left afterwards: tags, hearts, profiles, searches, rule
runs and alerts. A crash is an exception inside a chosen request, after which all
memory of the process and every open transaction is gone.
"""

import collections
import contextlib
import copy as copies
import io
import json
import logging
import os
import re
import shutil
import sqlite3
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
import keep
import maintainerr
import media_automation as ma
import people
import trakt_ratings
from tests.test_season_fixes import World, copy, paged
from tests.test_service_helpers import BASE, Answer
from tests.test_trakt_client import Clock

START = datetime(2027, 3, 3, 12, 0, tzinfo=timezone.utc)
ANNA = "a11a0000000000000000000000000001"  # the Trakt account is hers
BEN = "be110000000000000000000000000002"
SEERR = {"Anna": 14, "Ben": 2, "cascade": 3}  # 14 starts with the number of somebody else
BOT, HERS, HIS = "3-cascade", "14-anna", "2-ben"  # request tags
WEB, BEST, OTHER = 10, 9, 4
WEB_NAME, BEST_NAME = "Web copies", "Best copies"
DOWN = requests.exceptions.ConnectionError("down")
# Every way in which a read can go wrong: none of them means "there is nothing".
BAD_ANSWERS = (Answer(500, {}), Answer(401, {}), Answer(200, None), Answer(200, {"message": "x"}), DOWN)
FILES = {"web": ("WEBDL-2160p", "none"), "remux": ("Remux-2160p", "remux"), "disk": ("BR-DISK", "brdisk")}


class Crash(BaseException):
    """The process ends right here."""


def dashed(account):
    return "-".join((account[:8], account[8:12], account[12:16], account[16:20], account[20:])).upper()


def plain(account):
    return str(account).replace("-", "").lower()


# ---------------------------------------------------------------- the household
class Arr:
    """Radarr or Sonarr. Only the calls that change single fields are known: a
    PUT of a whole record would overwrite what somebody else wrote meanwhile."""

    def __init__(self, kind):
        self.kind = kind  # "movie" | "series"
        self.id_key, self.ids_key = {"movie": ("tmdbId", "movieIds"), "series": ("tvdbId", "seriesIds")}[kind]
        self.titles, self.tags, self.queue, self.searched = {}, {}, [], []
        self.profiles = [{"id": WEB, "name": WEB_NAME}, {"id": BEST, "name": BEST_NAME},
                         {"id": OTHER, "name": "By hand"}]
        self._id = 700

    def new_id(self):
        self._id += 1
        return self._id

    def tag_id(self, label):
        for number, known in self.tags.items():
            if known == label.lower():
                return number
        number = self.new_id()
        self.tags[number] = label.lower()
        return number

    def by_ext(self, ext):
        return next((t for t in self.titles.values() if t[self.id_key] == ext), None)

    def labels(self, ext):
        return {self.tags[t] for t in self.by_ext(ext)["tags"]}

    def answer(self, call):
        path = call.path.removeprefix("/api/v3")
        parts, body = path.strip("/").split("/"), copy(call.kwargs.get("json"))
        what = (call.method, *(["#" if p.isdigit() else p for p in parts]))
        if what == ("GET", self.kind):
            wanted = call.query.get(self.id_key)
            return Answer(200, copy([t for t in self.titles.values() if wanted in (None, str(t[self.id_key]))]))
        if what == ("GET", self.kind, "#"):
            found = self.titles.get(int(parts[1]))
            return Answer(200, copy(found)) if found else Answer(404, {"message": "NotFound"})
        if what == ("PUT", self.kind, "editor"):
            return self._edit(body)
        if what == ("GET", "tag"):
            return Answer(200, [{"id": i, "label": label} for i, label in self.tags.items()])
        if what in (("GET", "tag", "detail"), ("GET", "tag", "detail", "#")):
            rows = [{"id": i, "label": label, self.ids_key: [t["id"] for t in self.titles.values() if i in t["tags"]]}
                    for i, label in self.tags.items()]
            if parts[-1] == "detail":
                return Answer(200, rows)
            return next((Answer(200, r) for r in rows if r["id"] == int(parts[-1])), Answer(404, {}))
        if what == ("POST", "tag"):
            return Answer(201, {"id": self.tag_id(body["label"]), "label": body["label"].lower()})
        if what == ("GET", "qualityprofile"):
            return Answer(200, copy(self.profiles))
        if what == ("GET", "queue"):
            return paged(self.queue, call)
        if what == ("POST", "command") and body.get("name") == "MoviesSearch" and self.kind == "movie":
            self.searched += body["movieIds"]
            return Answer(201, {"id": self.new_id(), "name": body["name"]})
        return None

    def _edit(self, body):
        for number in body[self.ids_key]:
            title = self.titles.get(number)
            if title is None:
                return Answer(404, {"message": "NotFound"})
            for key in ("qualityProfileId", "monitored"):
                if body.get(key) is not None:
                    title[key] = body[key]
            sent = set(body.get("tags") or [])
            if body.get("tags") is not None:
                how = body.get("applyTags", "add")
                title["tags"] = sorted({"add": set(title["tags"]) | sent, "remove": set(title["tags"]) - sent,
                                        "replace": sent}[how])
        return Answer(202, copy([self.titles[i] for i in body[self.ids_key]]))


class Jellyfin:
    def __init__(self):
        self.accounts = {ANNA: "Anna", BEN: "Ben"}
        self.items, self.hearts, self.parked = {}, set(), {}

    def item(self, number, kind, name, **more):
        self.items[number] = {"Id": number, "Type": kind, "Name": name, "ProviderIds": {}, **more}

    def look(self, item, account, with_data=True):
        out = {**item, "ServerId": "x"}
        if with_data:
            out["UserData"] = {"IsFavorite": (account, item["Id"]) in self.hearts, "Played": False}
        return out

    def answer(self, call, world):
        parts = call.path.strip("/").split("/")
        query = {k.lower(): v for k, v in call.query.items()}
        account = plain(query.get("userid", ""))
        if call.method == "GET" and parts == ["Users"]:
            return Answer(200, [{"Id": i, "Name": n} for i, n in self.accounts.items()])
        if parts[0] == "Users" and len(parts) > 1:  # the older addresses, which still answer
            account = plain(parts[1])
            if account not in self.accounts:
                return Answer(404, {})
            parts = parts[2:] or ["Me"]
        if call.method == "GET" and parts == ["Me"]:
            return Answer(200, {"Id": account, "Name": self.accounts[account]})
        if call.method == "GET" and parts[0] == "Items":
            if account not in self.accounts:  # the real one leaves out half of the library then
                world.unexpected.append(f"without a valid userId: {call.url} {query}")
                return Answer(400, {})
            if len(parts) == 2:
                found = self.items.get(parts[1])
                return Answer(200, self.look(found, account)) if found else Answer(404, {})
            return self._list(query, account)
        if call.method == "GET" and parts[0] == "UserItems" and parts[-1] == "UserData":
            found = self.items.get(parts[1])
            return Answer(200, self.look(found, account)["UserData"]) if found else Answer(404, {})
        if parts[0] == "UserFavoriteItems" and call.method == "DELETE":
            if account not in self.accounts or parts[1] not in self.items:
                return Answer(404, {})
            self.hearts.discard((account, parts[1]))
            return Answer(200, {"IsFavorite": False, "ItemId": parts[1]})
        return None

    def _list(self, query, account):
        kinds = [k for k in query.get("includeitemtypes", "").split(",") if k]
        rows = list(self.items.values())
        if kinds:
            rows = [i for i in rows if i["Type"] in kinds]
        if query.get("ids"):
            wanted = {plain(i) for i in query["ids"].split(",")}
            rows = [i for i in rows if plain(i["Id"]) in wanted]
        if query.get("isfavorite"):
            rows = [i for i in rows if ((account, i["Id"]) in self.hearts) == (query["isfavorite"].lower() == "true")]
        if query.get("parentid"):
            rows = [i for i in rows if i.get("SeriesId") == query["parentid"]]
        total, start = len(rows), int(query.get("startindex", 0))
        rows = rows[start:start + int(query["limit"])] if query.get("limit") else rows[start:]
        with_data = query.get("enableuserdata", "true").lower() == "true"
        return Answer(200, copy({"Items": [self.look(i, account, with_data) for i in rows],
                                 "TotalRecordCount": total, "StartIndex": start}))


class Maintainerr:
    """The rules of the real one in short: `leave-early` puts a title on the
    list, `favorites` takes it off, but only when the rules run, and never a
    title that was put there by hand."""

    GROUPS = {"movie": (3, 13), "show": (4, 14)}  # (rule group, its collection)

    def __init__(self):
        self.members = {"movie": {}, "show": {}}  # ext id -> put there by hand?
        self.busy, self.runs = False, []          # runs: (type, time)

    def answer(self, call, world):
        path = call.path.removeprefix("/api").strip("/")
        if (call.method, path) == ("GET", "rules"):
            return Answer(200, copy([self._group(kind) for kind in self.GROUPS]))
        if (call.method, path) == ("GET", "collections"):
            return Answer(200, copy([self._group(kind)["collection"] for kind in self.GROUPS]))
        if (call.method, path) == ("GET", "collections/media"):
            kind = next(k for k, ids in self.GROUPS.items() if str(ids[1]) == call.query["collectionId"])
            return Answer(200, [self._member(kind, ext, by_hand) for ext, by_hand in self.members[kind].items()])
        page = re.fullmatch(r"collections/media/(\d+)/content/1", path)
        if call.method == "GET" and page:  # the same members, with their titles
            kind = next(k for k, ids in self.GROUPS.items() if str(ids[1]) == page[1])
            items = [dict(self._member(kind, ext, by_hand), mediaData={"title": f"Title {ext}"})
                     for ext, by_hand in self.members[kind].items()]
            return Answer(200, {"totalSize": len(items), "items": items})
        run = re.fullmatch(r"rules/(\d+)/execute", path)
        if call.method == "POST" and run:
            if self.busy:
                return Answer(409, {"message": "already running"})
            kind = next((k for k, ids in self.GROUPS.items() if str(ids[0]) == run[1]), None)
            if kind is None:
                return Answer(404, {})
            self.runs.append((kind, world.clock.now(timezone.utc)))
            self._run(kind, world.radarr if kind == "movie" else world.sonarr)
            return Answer(201, {})
        return None

    def _group(self, kind):
        group, collection = self.GROUPS[kind]
        app = 1 if kind == "movie" else 2
        rules = [{"operator": None, "action": 5, "section": 0, "firstVal": [6, 0],
                  "customVal": {"ruleTypeId": 0, "value": "15552000"}},
                 {"operator": 1, "action": 4, "section": 1, "firstVal": [app, 2],
                  "customVal": {"ruleTypeId": 2, "value": "leave-early"}},
                 {"operator": 0, "action": 9, "section": 2, "firstVal": [app, 2],
                  "customVal": {"ruleTypeId": 2, "value": "favorites"}}]
        return {"id": group, "name": "Leaving Soon", "isActive": True, "dataType": kind, "collectionId": collection,
                "rules": [{"id": n, "ruleGroupId": group, "section": r["section"], "isActive": True,
                           "ruleJson": json.dumps(r)} for n, r in enumerate(rules)],
                "collection": {"id": collection, "title": "Leaving Soon", "type": kind, "isActive": True,
                               "deleteAfterDays": 30}}

    def _member(self, kind, ext, by_hand):
        ids = {"tmdbId": ext, "tvdbId": None} if kind == "movie" else {"tmdbId": ext + 50000, "tvdbId": ext}
        return {"id": ext, "collectionId": self.GROUPS[kind][1], "mediaServerId": f"jf-{ext}", **ids, "sizeBytes": 10,
                "addDate": START.isoformat(), "isManual": by_hand, "includedByRule": not by_hand}

    def _run(self, kind, arr):
        members = self.members[kind]
        for title in arr.titles.values():
            ext = title[arr.id_key]
            if "favorites" in arr.labels(ext):
                if members.get(ext) is False:
                    del members[ext]
            elif "leave-early" in arr.labels(ext):
                members.setdefault(ext, False)


class Household(World):
    """All services behind requests.Session.request."""

    HOSTS = {**World.HOSTS, "maintainerr.test": "maintainerr"}

    def __init__(self, clock):
        super().__init__()
        self.clock, self.before = clock, None  # before: called with (call) when nothing has happened yet
        self.radarr, self.sonarr = Arr("movie"), Arr("series")
        self.jellyfin, self.maintainerr = Jellyfin(), Maintainerr()

    # ---- set up
    def arr(self, ext):
        return self.radarr if ext < 5000 else self.sonarr

    def film(self, ext, *labels, profile=WEB, file="web", items=1):
        """A film on Radarr, with a file ("web", "remux", "disk", None), and in Jellyfin."""
        quality, modifier = FILES[file or "web"]
        new = {"id": self.radarr.new_id(), "title": f"Example Film {ext}", "year": 2025, "tmdbId": ext,
               "qualityProfileId": profile, "monitored": True, "hasFile": bool(file),
               "tags": [self.radarr.tag_id(label) for label in labels]}
        if file:
            new["movieFile"] = {"id": ext, "movieId": new["id"], "quality": {
                "quality": {"id": 1, "name": quality, "resolution": 2160, "modifier": modifier}, "revision": {}}}
        self.radarr.titles[new["id"]] = new
        for n in range(items if file else 0):
            self.jellyfin.item(f"film-{ext}-{n}", "Movie", new["title"], ProviderIds={"Tmdb": str(ext)})
        return ext

    def show(self, ext, *labels):
        new = {"id": self.sonarr.new_id(), "title": f"Example Show {ext}", "tvdbId": ext, "monitored": True,
               "qualityProfileId": 1, "tags": [self.sonarr.tag_id(label) for label in labels]}
        self.sonarr.titles[new["id"]] = new
        series, name = f"show-{ext}", new["title"]
        self.jellyfin.item(series, "Series", name, ProviderIds={"Tvdb": str(ext)})
        # A season and an episode have ids of their own, not those of the show.
        self.jellyfin.item(f"{series}-s1", "Season", "Season 1", SeriesId=series, SeriesName=name,
                           ProviderIds={"Tvdb": str(ext + 90000)})
        for n in (1, 2):
            self.jellyfin.item(f"{series}-s1e{n}", "Episode", f"Part {n}", SeriesId=series, SeriesName=name,
                               ProviderIds={"Tvdb": str(ext + 91000 + n)})
        return ext

    def items_of(self, ext):
        return [i for i in self.jellyfin.items if re.match(rf"(film|show)-{ext}(-|$)", i)]

    def heart(self, account, ext, part=""):
        """A heart on the film or show itself, or on a part of it ("-s1e2", "-1")."""
        first = f"show-{ext}" if ext >= 5000 else next(i for i in self.items_of(ext))
        item = f"show-{ext}{part}" if ext >= 5000 else f"film-{ext}{part}" if part else first
        assert item in self.jellyfin.items, item
        self.jellyfin.hearts.add((account, item))

    def unheart(self, account, *exts):
        gone = {(account, item) for ext in exts for item in self.items_of(ext)}
        assert gone & self.jellyfin.hearts, "there was no heart"
        self.jellyfin.hearts -= gone

    def vanish(self, ext):
        """Jellyfin forgets the title, and its hearts with it (it parks them)."""
        items = set(self.items_of(ext))
        self.jellyfin.parked[ext] = {(a, i) for a, i in self.jellyfin.hearts if i in items}
        self.jellyfin.hearts -= self.jellyfin.parked[ext]
        for item in items:
            del self.jellyfin.items[item]

    def come_back(self, ext, hearts=True):
        """The better copy: a new item, and the parked hearts on it."""
        item = f"film-{ext}-new"
        self.jellyfin.item(item, "Movie", f"Example Film {ext}", ProviderIds={"Tmdb": str(ext)})
        if hearts:
            self.jellyfin.hearts |= {(account, item) for account, _ in self.jellyfin.parked[ext]}

    def tag(self, ext, label):
        title = self.arr(ext).by_ext(ext)
        title["tags"] = sorted({*title["tags"], self.arr(ext).tag_id(label)})

    def untag(self, ext, label):
        self.arr(ext).by_ext(ext)["tags"].remove(self.arr(ext).tag_id(label))

    # ---- look
    def marks(self, ext):
        """The tags that decide something."""
        return self.arr(ext).labels(ext) & {"favorites", "loved", "stay", "leave-early"}

    def hearts(self, ext):
        items = set(self.items_of(ext))
        return sorted({self.jellyfin.accounts[a] for a, i in self.jellyfin.hearts if i in items})

    def profile(self, ext):
        return self.radarr.by_ext(ext)["qualityProfileId"]

    def searches(self, ext):
        return self.radarr.searched.count(self.radarr.by_ext(ext)["id"])

    def picture(self):
        """Everything a person could see, without the numbers."""
        exts = [t[a.id_key] for a in (self.radarr, self.sonarr) for t in a.titles.values()]
        return {ext: (sorted(self.arr(ext).labels(ext)), self.hearts(ext),
                      (self.profile(ext), self.searches(ext) > 0) if ext < 5000 else None) for ext in exts}

    def everything(self):
        """The state of all services, for "nothing changed"."""
        return copies.deepcopy([self.radarr.__dict__, self.sonarr.__dict__, self.jellyfin.__dict__,
                                self.maintainerr.__dict__, self.sab])

    # ---- answer
    def _ruled(self, call):
        call.at = self.clock.now(timezone.utc)
        if self.before:
            out = self.before(call)
            if out is not None:
                return out
        return super()._ruled(call)

    def _answer(self, call):
        if call.service in ("radarr", "sonarr"):
            return getattr(self, call.service).answer(call)
        if call.service in ("jellyfin", "maintainerr"):
            return getattr(self, call.service).answer(call, self)
        if call.service == "sabnzbd":
            return self._sabnzbd(call.query)
        if call.service == "seerr" and call.method == "GET":
            return self._seerr(call)
        return None

    def _seerr(self, call):
        path = call.path.removeprefix("/api/v1")
        if path == "/auth/me":
            return Answer(200, {"id": SEERR["cascade"], "displayName": "cascade"})
        if path != "/user":
            return None
        accounts = {name: account for account, name in self.jellyfin.accounts.items()}
        names = {number: name for name, number in SEERR.items()}
        rows = [{"id": n, "displayName": names.get(n, f"Guest {n}"), "jellyfinUsername": names.get(n),
                 "jellyfinUserId": accounts.get(names.get(n))} for n in range(1, 15)]
        take, skip = int(call.query.get("take", 10)), int(call.query.get("skip", 0))  # 10 a page, as the real one
        return Answer(200, {"pageInfo": {"pages": -(-len(rows) // take), "pageSize": take, "results": len(rows),
                                         "page": skip // take + 1}, "results": rows[skip:skip + take]})


# ---------------------------------------------------------- memory of a process
OWN = (keep, people, maintainerr, trakt_ratings)


def _memory(module):
    simple = (dict, list, set, collections.deque, int, float, str, bool, type(None))
    return {k: v for k, v in vars(module).items() if not k.startswith("__") and isinstance(v, simple)}


FRESH = {module: copies.deepcopy(_memory(module)) for module in OWN}


def forget():
    """What a restart does to the modules: all that is only in memory is gone."""
    for module in OWN:
        for name in set(_memory(module)) - set(FRESH[module]):
            delattr(module, name)
        for name, value in copies.deepcopy(FRESH[module]).items():
            now = getattr(module, name)
            if isinstance(now, (dict, set)):
                now.clear()
                now.update(value)
            elif isinstance(now, list):
                now[:] = value
            else:
                setattr(module, name, value)
        for thing in list(vars(module).values()):
            if hasattr(thing, "cache_clear"):
                thing.cache_clear()
    favorites.reset_state()
    alerts._memory.clear()


# ------------------------------------------------------------------- the case
class KeepCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.patch(patch.dict(os.environ))
        for name, value in {**BASE, "RADARR_API_KEY": "x", "SONARR_API_KEY": "x", "JELLYFIN_API_KEY": "x",
                            "SEERR_URL": "http://seerr.test:5055", "SEERR_API_KEY": "x", "SEERR_HEADERS": {},
                            "JELLYFIN_USER_IDS": [ANNA, BEN], "DB_PATH": ""}.items():
            self.patch(patch.object(ma, name, value))
            if isinstance(value, str):
                os.environ[name] = value
        for name in [n for n in vars(favorites) if n.startswith("FAVORITES_")]:
            self.patch(patch.object(favorites, name, getattr(favorites, name)))
        self.set(DRY_RUN="false", KEEP_MODE="on", KEEP_STAR_THRESHOLD="8", KEEP_MANAGE_PROFILES="false",
                 MAINTAINERR_URL="", AI_PROFILE_JELLYFIN_USER="Anna", SEERR_USER_ID="3",
                 JELLYFIN_USER_IDS=f"{ANNA},{BEN}", ALERT_WEBHOOK_URL="", SMTP_HOST="", TRAKT_DISCOVERY_TZ="UTC",
                 FAVORITES_ENABLED="true", FAVORITES_DRY_RUN="false", FAVORITES_FROM_PROFILE=WEB_NAME,
                 FAVORITES_TO_PROFILE=BEST_NAME, FAVORITES_TAG="favorites", FAVORITES_TAG_SERIES="true",
                 FAVORITES_SAB_PRIORITY="high", FAVORITES_CHECK_INTERVAL_SECONDS="45",
                 FAVORITES_JELLYFIN_USER_IDS=f"{ANNA},{BEN}")
        self.clock = Clock()
        self.clock._time, self.clock._monotonic = START.timestamp, lambda: 5000.0
        for p in self.clock.patches(keep, people, maintainerr, trakt_ratings, favorites, alerts, db, ma):
            self.patch(p)
        self.patch(patch.object(requests.sessions.Session, "request",
                                lambda session, method, url, **kw: self.home.request(session, method, url, **kw)))
        self.patch(patch.object(alerts, "deliver", self._deliver))
        self._catch_logs()
        self.addCleanup(forget)
        self.session = requests.Session()
        self.addCleanup(self.session.close)
        self.conn, self.count = None, 0
        self.addCleanup(lambda: self.conn.close())
        self.move_in()

    def move_in(self):
        """An empty household and an empty database."""
        if self.conn is not None:
            self.no_strange_calls()
            self.conn.close()
        self.count += 1
        path = os.path.join(self.dir, f"{self.count}.db")
        os.environ["DB_PATH"] = ma.DB_PATH = path
        self.home, self.alerts = Household(self.clock), []
        forget()
        self.conn = ma.init_db()

    def restart(self):
        """The process died and started again: no memory, no open transaction."""
        self.conn.close()
        forget()
        self.home.before = self.home.after = None
        self.conn = ma.init_db()

    def tearDown(self):
        self.no_strange_calls()

    def no_strange_calls(self):
        # A call the fake does not know is often swallowed by the code: say so at the end.
        self.assertEqual(self.home.unexpected, [], "calls the fake services do not know")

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

    def set(self, **values):
        """Change settings, for code that reads them live and for the constants of the older modules."""
        for name, text in values.items():
            os.environ[name] = text
            if name == "DRY_RUN":
                ma.DRY_RUN = text == "true"
            elif hasattr(favorites, name):
                old = getattr(favorites, name)
                setattr(favorites, name, text == "true" if isinstance(old, bool) else int(text)
                        if isinstance(old, int) else text.split(",") if isinstance(old, list) else text)

    # ---- time and passes
    def now(self, **back):
        return db.iso(self.clock.now(timezone.utc) - timedelta(**back))

    def step(self, name, tolerate=False):
        fn = {"favorites": favorites.check_favorites, "keep": keep.check}[name]
        try:
            with ma.call_policy(60):
                return fn(self.conn, session=self.session)
        except Exception as e:
            # The scheduler logs it and goes on. Without a fault in a service there is no reason for one.
            if not tolerate or isinstance(e, NotImplementedError):
                raise
        finally:
            if self.conn.in_transaction:
                self.conn.rollback()
                self.assertTrue(tolerate, f"{name} left a transaction open")

    def loop(self, times=1, minutes=1, tolerate=False):
        """Passes of the playback loop, `minutes` apart. Returns the last summary of keep."""
        out = None
        for _ in range(times):
            self.clock.advance(minutes=minutes)
            self.step("favorites", tolerate)
            out = self.step("keep", tolerate)
        return out

    def switch_on(self):
        """The first pass with the household as it is; what is done to it later is news."""
        self.loop(3)
        self.home.calls.clear()

    # ---- the database
    def star(self, ext, rating, by_app=None, at=None):
        """A star given now. by_app: the thumb that an app sent afterwards."""
        at = at or self.now()
        row = {"media_type": "movie" if ext < 5000 else "show", "trakt_id": 70000 + ext,
               "tmdb_id": ext if ext < 5000 else ext + 50000, "tvdb_id": None if ext < 5000 else ext,
               "title": f"Example {'Film' if ext < 5000 else 'Show'} {ext}", "rating": by_app or rating,
               "rated_at": at, "is_thumb": int(bool(by_app)), "hand_rating": rating,
               "hand_rated_at": at if rating else None, "gone_since": None, "changed_at": self.now()}
        if by_app:
            row["rated_at"] = at[:10] + "T00:00:00+00:00"
        with self.conn:
            self.conn.execute(f"INSERT OR REPLACE INTO trakt_ratings ({', '.join(row)}) "
                              f"VALUES ({', '.join('?' * len(row))})", list(row.values()))

    def take_star_back(self, ext):
        with self.conn:
            self.conn.execute("UPDATE trakt_ratings SET rating = NULL, rated_at = NULL, hand_rating = NULL, "
                              "hand_rated_at = NULL, gone_since = ?, changed_at = ? WHERE trakt_id = ?",
                              (self.now(minutes=10), self.now(), 70000 + ext))

    def rows(self, table):
        """All rows as dicts; None if there is no such table yet."""
        try:
            found = self.conn.execute(f"SELECT * FROM {table} ORDER BY 1, 2")
        except sqlite3.OperationalError:
            return None
        names = [c[0] for c in found.description]
        return [dict(zip(names, row)) for row in found]

    def decided(self, ext):
        return next((r for r in self.rows("keep_titles") if r["ext_id"] == ext), None)

    def signal(self, ext, account=ANNA):
        return next((r for r in self.rows("keep_signals") if (r["ext_id"], r["account"]) == (ext, account)), None)

    def in_ledger(self, ext):
        """Does the hearts job still have its note about the title?"""
        return any(r["ext_id"] == ext for r in self.rows("favorite_items") or [])

    # ---- short checks
    def marks(self, ext):
        return self.home.marks(ext)

    def assertKept(self, ext, msg=None):
        self.assertEqual(self.marks(ext), {"favorites"}, msg)

    def assertLeaving(self, ext, msg=None):
        self.assertEqual(self.marks(ext), {"leave-early"}, msg)

    def lists_read(self):
        return sum(1 for call in self.home.calls if call.method == "GET" and re.search(r"/(movie|series)$", call.path))

    def command(self, *args):
        """`python keep.py ...`; everything it said."""
        out, before = io.StringIO(), len(self.lines)
        with contextlib.redirect_stdout(out):
            try:
                self.exit_code = keep.main(["keep.py", *args])
            except SystemExit as e:
                self.exit_code = e.code
        return "\n".join([out.getvalue(), *self.lines[before:]])

    def others(self, *exts):
        """More films with Anna's heart, so that one heart less is not all of them."""
        for ext in exts:
            self.home.film(ext, BOT)
            self.home.heart(ANNA, ext)


# ------------------------------------------------------------ the fake itself
class FakeHouseholdTests(KeepCase):
    """If the fake were kinder than the real services, the tests below would prove nothing."""

    def test_tags_are_added_and_removed_in_two_ways(self):
        ext = self.home.film(1001, BOT, "favorites")
        number, tag = self.home.radarr.by_ext(ext)["id"], self.home.radarr.tag_id("leave-early")
        ma.radarr_put("/movie/editor", {"movieIds": [number], "tags": [tag], "applyTags": "add"})
        self.assertEqual(self.marks(ext), {"favorites", "leave-early"})
        ma.radarr_put("/movie/editor", {"movieIds": [number], "tags": [tag], "applyTags": "remove"})
        self.assertEqual(self.home.radarr.labels(ext), {"favorites", BOT})

    def test_a_heart_is_one_item_and_one_account(self):
        ext = self.home.film(1001, items=2)
        self.home.heart(ANNA, ext, "-0")
        self.home.heart(ANNA, ext, "-1")
        self.home.heart(BEN, ext)
        ma.jellyfin_delete("/UserFavoriteItems/film-1001-0", params={"userId": dashed(ANNA)})
        self.assertEqual(self.home.hearts(ext), ["Anna", "Ben"])
        listed = ma.jellyfin_get("/Items", {"userId": ANNA, "Recursive": "true", "IsFavorite": "true"})["Items"]
        self.assertEqual([i["Id"] for i in listed], ["film-1001-1"])
        self.assertEqual(ma.jellyfin_delete("/UserFavoriteItems/film-9", params={"userId": ANNA}), {})

    def test_the_better_copy_is_a_new_item_with_the_old_heart(self):
        ext = self.home.film(1001)
        self.home.heart(ANNA, ext)
        self.home.vanish(ext)
        self.assertEqual((self.home.items_of(ext), self.home.hearts(ext)), ([], []))
        self.home.come_back(ext)
        self.assertEqual((self.home.items_of(ext), self.home.hearts(ext)), (["film-1001-new"], ["Anna"]))

    def test_the_rules_take_a_kept_title_off_the_list_but_not_one_added_by_hand(self):
        self.home.film(1001, "leave-early")
        self.home.maintainerr.members["movie"] = {1002: False, 1003: True}
        for ext in (1002, 1003):
            self.home.film(ext, "favorites")
        requests.post("http://maintainerr.test:6246/api/rules/3/execute")
        self.assertEqual(self.home.maintainerr.members["movie"], {1001: False, 1003: True})

    def test_a_crash_loses_the_open_transaction_and_the_memory(self):
        self.conn.execute("INSERT INTO app_state VALUES ('x', '1', 'now')")
        favorites._state["moving"].add(1)
        self.restart()
        self.assertIsNone(db.get_state(self.conn, "x"))
        self.assertEqual(favorites._state["moving"], set())

    def test_the_clock_stands_still_until_it_is_moved(self):
        self.assertEqual(self.now(), "2027-03-03T12:00:00+00:00")
        self.clock.advance(minutes=5)
        self.assertEqual((db.iso(), self.now(minutes=5)), ("2027-03-03T12:05:00+00:00", "2027-03-03T12:00:00+00:00"))


# ---------------------------------------------------------------- pure parts
T1, T2, T3 = (f"2027-03-0{n}T10:00:00+00:00" for n in (1, 2, 3))


class VerdictTests(unittest.TestCase):
    def check(self, wanted, hearts=None, tag=None, star=None, threshold=8, owner=ANNA):
        out = keep.verdict(hearts or {}, tag, star, threshold, owner)
        self.assertEqual(len(out), 3)
        self.assertEqual(out[:len(wanted)], wanted)

    def test_nothing(self):
        self.check(("none", ""))

    def test_the_newest_of_heart_and_star(self):
        self.check(("let_go", "low-star", T2), {ANNA: T1}, star=(3, T2))
        self.check(("keep", "heart", T2), {ANNA: T2}, star=(3, T1))
        self.check(("keep", "star", T2), {ANNA: T1}, star=(9, T2))
        self.check(("keep", "heart", T2), {ANNA: T2}, star=(9, T1))

    def test_equal_times_keep(self):
        self.check(("keep",), {ANNA: T1}, star=(1, T1))
        self.check(("keep",), tag=T1, star=(1, T1))

    def test_the_layout_of_the_time_does_not_decide(self):
        """Trakt writes the same second with a fraction and a Z."""
        self.check(("keep",), {ANNA: T1}, star=(1, "2027-03-01T10:00:00.000Z"))
        self.check(("let_go",), {ANNA: T1}, star=(1, "2027-03-01T10:00:01.000Z"))

    def test_a_heart_of_somebody_else_always_keeps(self):
        self.check(("keep", "heart-other"), {BEN: T1}, star=(1, T3))
        self.check(("keep", "heart-other"), {BEN: T1, ANNA: T2}, star=(1, T3))

    def test_a_tag_written_by_hand(self):
        self.check(("keep", "tag", T1), tag=T1)
        self.check(("keep", "tag", T2), tag=T2, star=(2, T1))
        self.check(("let_go", "low-star", T2), tag=T1, star=(2, T2))
        self.check(("let_go", "low-star", T3), {ANNA: T1}, tag=T2, star=(2, T3))

    def test_the_threshold_itself_keeps(self):
        for threshold in (1, 5, 8, 10):
            for rating in range(1, 11):
                with self.subTest(threshold=threshold, rating=rating):
                    self.check(("keep", "star", T1) if rating >= threshold else ("let_go", "low-star", T1),
                               star=(rating, T1), threshold=threshold)

    def test_without_a_threshold_stars_say_nothing(self):
        self.check(("none", ""), star=(1, T1), threshold=None)
        self.check(("none", ""), star=(10, T1), threshold=None)
        self.check(("keep", "heart", T1), {ANNA: T1}, star=(1, T2), threshold=None)

    def test_nobody_is_the_star_giver(self):
        """Then every heart is somebody else's, and a star can not beat it."""
        self.check(("keep",), {ANNA: T1}, star=(1, T2), owner=None)
        self.check(("let_go", "low-star", T2), star=(1, T2), owner=None)


class MayLeaveEarlyTests(unittest.TestCase):
    def test_whose_title(self):
        for labels, wanted in (
                ([BOT], True), ([HERS], True), ([BOT, HERS], True), (["3 - cascade media"], True),
                ([BOT, "favorites", "leave-early"], True), ([HERS, "leave-early"], True),
                ([HIS], False), ([BOT, HIS], False), ([BOT, HERS, HIS], False),
                ([BOT, "kids"], False), (["kids"], False), ([BOT, "4k"], False),
                ([], False), (["favorites"], False), (["favorites", "leave-early"], False),
                (["31-carla"], False), (["1-admin"], False), (["1-admin", HERS], False)):
            with self.subTest(labels):
                self.assertIs(keep.may_leave_early(labels, 3, 14), wanted)

    def test_a_number_nobody_knows(self):
        self.assertTrue(keep.may_leave_early([BOT], 3, None))
        self.assertFalse(keep.may_leave_early([HERS], 3, None))
        self.assertTrue(keep.may_leave_early([HERS], None, 14))
        self.assertFalse(keep.may_leave_early([BOT], None, 14))
        self.assertFalse(keep.may_leave_early(["kids"], None, None))


class ModeTests(KeepCase):
    def test_one_brake_holds_both_jobs(self):
        for setting, dry, hearts_dry, wanted in (
                ("off", "false", "false", "off"), ("off", "true", "true", "off"), ("on", "false", "false", "on"),
                ("dry-run", "false", "false", "dry-run"), ("on", "true", "false", "dry-run"),
                ("on", "false", "true", "dry-run"), ("", "false", "false", "off"), ("yes", "false", "false", "off")):
            with self.subTest(setting, dry=dry, hearts_dry=hearts_dry):
                self.set(KEEP_MODE=setting, DRY_RUN=dry, FAVORITES_DRY_RUN=hearts_dry)
                self.assertEqual(keep.mode(), wanted)

    def test_off_asks_nobody(self):
        self.set(KEEP_MODE="off", MAINTAINERR_URL="http://maintainerr.test:6246", KEEP_MANAGE_PROFILES="true")
        self.home.film(1001, BOT, "leave-early", profile=BEST)
        self.star(1001, 9)
        self.assertIsNone(keep.check(self.conn, session=self.session, force=True))
        self.assertEqual(self.home.calls, [])
        self.assertEqual((self.rows("keep_titles"), self.rows("keep_signals")), ([], []))

    def test_the_hearts_job_works_while_this_is_off(self):
        self.set(KEEP_MODE="off")
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.loop(3)
        self.assertKept(1001)
        self.assertEqual(self.home.profile(1001), BEST)
        self.home.unheart(ANNA, 1001)
        self.loop(30)
        self.assertKept(1001, "without KEEP_MODE a heart protects for good")

    def test_not_more_often_than_the_interval(self):
        self.assertIsNotNone(keep.check(self.conn, session=self.session))
        self.home.calls.clear()
        self.assertIsNone(keep.check(self.conn, session=self.session))
        self.assertEqual(self.home.calls, [])
        self.assertIsNotNone(keep.check(self.conn, session=self.session, force=True))

    def test_the_summary(self):
        out = keep.check(self.conn, session=self.session, force=True)
        self.assertEqual(out, {**{k: [] for k in ("kept", "leaving", "released", "hearts_off", "moved", "held",
                                                  "failed")}, "dry_run": False})
        for ext in (1001, 1002):
            self.home.film(ext, BOT)
        self.home.heart(ANNA, 1002)
        self.loop(2)
        self.star(1001, 9)
        self.star(1002, 2)
        self.clock.advance(minutes=1)
        out = keep.check(self.conn, session=self.session, force=True)
        self.assertEqual((out["kept"], out["leaving"], out["failed"]),
                         (["Example Film 1001"], ["Example Film 1002"], []))


# --------------------------------------------------------------- stars that keep
class KeepingTests(KeepCase):
    def test_a_high_star_does_what_a_heart_does(self):
        for ext in (1001, 1002):
            self.home.film(ext, BOT)
        self.switch_on()
        self.star(1001, 8)
        self.home.heart(ANNA, 1002)
        self.loop()
        for ext in (1001, 1002):
            with self.subTest(ext):
                self.assertKept(ext)
                self.assertEqual((self.home.profile(ext), self.home.searches(ext)), (BEST, 1))
                self.assertTrue(self.in_ledger(ext))
        self.loop(20)
        self.assertEqual((self.home.searches(1001), self.home.searches(1002)), (1, 1), "searched again")
        row = self.decided(1001)
        self.assertEqual((row["verdict"], row["reason"], row["held"]), ("keep", "star", None))
        self.assertTrue(row["applied_at"] and row["kept_since"])
        self.assertEqual(self.alerts, [])

    def test_the_download_of_the_better_copy_still_gets_its_priority(self):
        """Judging a film again right after the hearts job must not lose what that job waits for."""
        for ext in (1001, 1002):
            self.home.film(ext, BOT)
        self.switch_on()
        self.star(1001, 9)
        self.home.heart(ANNA, 1002)
        self.loop(4)
        for ext in (1001, 1002):
            self.home.slot(f"nzo-{ext}")
            self.home.radarr.queue.append({"id": ext, "movieId": self.home.radarr.by_ext(ext)["id"],
                                           "downloadId": f"nzo-{ext}", "status": "queued"})
        self.loop(4)
        self.assertEqual([self.home.job(f"nzo-{ext}")[0] for ext in (1001, 1002)], ["High", "High"])

    def test_a_show_gets_only_the_tag(self):
        self.home.show(5001, BOT)
        self.home.show(5002, BOT)
        self.switch_on()
        self.star(5001, 10)
        self.home.heart(BEN, 5002, "-s1e2")
        self.loop(3)
        for ext in (5001, 5002):
            self.assertKept(ext)
            self.assertEqual(self.home.sonarr.by_ext(ext)["qualityProfileId"], 1)
        self.assertEqual({c.path for c in self.home.calls if c.method != "GET"},
                         {"/api/v3/tag", "/api/v3/series/editor"})

    def test_a_film_on_a_third_profile_gets_only_the_tag(self):
        self.home.film(1001, BOT, profile=OTHER)
        self.switch_on()
        self.star(1001, 9)
        self.loop(3)
        self.assertKept(1001)
        self.assertEqual((self.home.profile(1001), self.home.searches(1001)), (OTHER, 0))

    def test_thumbs_and_old_stars_do_nothing(self):
        for ext in range(1001, 1006):
            self.home.film(ext, BOT)
        self.star(1001, 9)
        self.star(1002, 2)
        self.clock.advance(minutes=1)
        self.switch_on()
        self.star(1003, None, by_app=10)
        self.star(1004, None, by_app=3)
        before = self.home.picture()
        self.loop(20)
        self.assertEqual(self.home.picture(), before)

    def test_a_star_given_by_hand_at_midnight_counts(self):
        self.clock.advance(hours=12)  # exactly 00:00:00
        self.home.film(1001, BOT)
        self.loop()
        self.clock.advance(hours=23, minutes=59)
        self.star(1001, 8)
        self.assertTrue(self.now().endswith("T00:00:00+00:00"))
        self.loop()
        self.assertKept(1001)

    def test_a_thumb_after_the_star_changes_nothing(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 9)
        self.loop(2)
        self.star(1001, 9, by_app=3, at=self.now(minutes=2))
        self.loop(5)
        self.assertKept(1001)

    def test_a_star_given_again_after_the_switch_counts(self):
        self.home.film(1001, BOT)
        self.star(1001, 9)
        self.clock.advance(minutes=1)
        self.switch_on()
        self.assertEqual(self.marks(1001), set())
        self.star(1001, 9)
        self.loop()
        self.assertKept(1001)

    def test_a_star_given_while_it_was_off_stays_old(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.set(KEEP_MODE="off")
        self.loop(2)
        self.assertIsNone(db.get_state(self.conn, trakt_ratings.STARS_ON_KEY))
        self.star(1001, 9)
        self.loop(2)
        self.set(KEEP_MODE="on")
        self.loop(5)
        self.assertEqual(self.marks(1001), set())

    def test_the_threshold_is_read_live(self):
        self.set(KEEP_STAR_THRESHOLD="off")
        for ext, stars in ((1001, 10), (1002, 1)):
            self.home.film(ext, BOT)
        self.switch_on()
        self.star(1001, 10)
        self.star(1002, 1)
        self.loop(5)
        self.assertEqual((self.marks(1001), self.marks(1002)), (set(), set()))
        self.set(KEEP_STAR_THRESHOLD="8")
        self.loop(2)
        self.assertKept(1001)
        self.assertLeaving(1002)

    def test_a_star_taken_back_ends_the_protection(self):
        for ext in (1001, 1002, 1003, 5001):
            (self.home.film if ext < 5000 else self.home.show)(ext, BOT)
        self.home.heart(ANNA, 1002)
        self.home.tag(1003, "favorites")
        self.switch_on()
        for ext in (1001, 1002, 1003, 5001):
            self.star(ext, 9)
        self.loop(3)
        for ext in (1001, 1002, 1003, 5001):
            self.take_star_back(ext)
        self.loop(3)
        self.assertEqual((self.marks(1001), self.marks(5001)), (set(), set()))
        self.assertKept(1002, "the heart is still there")
        self.assertKept(1003, "somebody wrote this tag by hand")
        self.assertFalse(self.in_ledger(1001))

    def test_a_title_that_arrives_after_its_star(self):
        self.home.film(1002, BOT)
        self.switch_on()
        self.star(1001, 9)
        self.loop(5)
        self.home.film(1001, BOT)
        self.loop(20)
        self.assertKept(1001)
        self.assertEqual(self.alerts, [])

    def test_twelve_at_once(self):
        """All are safe at once; the searches come in small groups."""
        for ext in range(1001, 1013):
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in range(1001, 1013):
            self.star(ext, 9)
        self.loop()
        for ext in range(1001, 1013):
            self.assertKept(ext)
        self.assertEqual(len(self.home.radarr.searched), 10)
        self.loop(10)
        self.assertEqual([self.home.searches(ext) for ext in range(1001, 1013)], [1] * 12)
        self.assertEqual([self.home.profile(ext) for ext in range(1001, 1013)], [BEST] * 12)
        self.assertEqual(self.alerts, [])

    def test_switching_on_changes_nothing(self):
        """A household that used only the hearts job so far."""
        self.set(KEEP_MODE="off")
        for ext in (1001, 1002):
            self.home.film(ext, BOT)
            self.home.heart(ANNA, ext)
        self.home.show(5001, HIS)
        self.home.heart(BEN, 5001)
        self.loop(2)
        self.home.unheart(ANNA, 1002)  # long ago, when that did nothing
        self.home.film(1003, BOT, "favorites", profile=BEST)
        self.home.film(1004, BOT)
        self.star(1004, 2)
        heart_time = self.rows("favorite_items")[0]["processed_at"]
        self.clock.advance(days=9)
        before, searched = self.home.picture(), list(self.home.radarr.searched)
        self.set(KEEP_MODE="on")
        self.loop(30)
        self.assertEqual(self.home.picture(), before)
        self.assertEqual((self.home.radarr.searched, self.alerts), (searched, []))
        self.assertEqual(self.signal(1001)["since"][:19], heart_time[:19], "the heart is as old as its first copy")


# --------------------------------------------------------- stars that let go
class LettingGoTests(KeepCase):
    def test_a_low_star_beats_the_older_heart(self):
        self.home.film(1001, BOT, items=2)
        for part in ("-0", "-1"):
            self.home.heart(ANNA, 1001, part)
        self.switch_on()
        self.assertKept(1001)
        self.star(1001, 3)
        self.loop(2)
        self.assertLeaving(1001)
        self.assertEqual(self.home.hearts(1001), [])
        self.assertFalse(self.in_ledger(1001))
        self.assertEqual(self.decided(1001)["verdict"], "leave_early")
        self.loop(40)
        self.assertLeaving(1001)
        self.assertEqual((self.home.searches(1001), self.alerts), (1, []), "taken for a new or a removed heart")
        self.assertEqual(self.signal(1001)["state"], "off")

    def test_a_show_with_hearts_on_its_parts(self):
        self.home.show(5001, HERS)
        for part in ("", "-s1", "-s1e2"):
            self.home.heart(ANNA, 5001, part)
        self.switch_on()
        self.star(5001, 1)
        self.loop(30)
        self.assertLeaving(5001)
        self.assertEqual(self.home.hearts(5001), [])

    def test_the_heart_of_somebody_else_wins(self):
        self.home.film(1001, BOT)
        self.home.film(1002, HIS)
        self.home.heart(ANNA, 1001)
        for ext in (1001, 1002):
            self.home.heart(BEN, ext)
        self.switch_on()
        self.star(1001, 1)
        self.loop(20)
        self.assertKept(1001)
        self.assertIn("Ben", self.home.hearts(1001))
        self.assertEqual([c.query["userId"] for c in self.home.calls if c.method == "DELETE"
                          and plain(c.query["userId"]) != ANNA], [])

    def test_when_the_other_heart_goes_the_low_star_counts(self):
        self.home.film(1001, BOT)
        self.home.heart(BEN, 1001)
        for ext in (1002, 1003):
            self.home.film(ext, HIS)
            self.home.heart(BEN, ext)
        self.switch_on()
        self.star(1001, 1)
        self.loop(3)
        self.assertKept(1001)
        self.home.unheart(BEN, 1001)
        self.loop(30)
        self.assertLeaving(1001)

    def test_only_titles_nobody_else_asked_for(self):
        cases = {1001: ((BOT,), True), 1002: ((HERS,), True), 1003: ((BOT, HERS), True), 1004: ((BOT, HIS), False),
                 1005: ((HIS,), False), 1006: ((), False), 1007: ((BOT, "kids"), False)}
        for ext, (labels, _) in cases.items():
            self.home.film(ext, *labels)
            self.home.heart(ANNA, ext)
        self.switch_on()
        for ext in cases:
            self.star(ext, 2)
        self.loop(3)
        for ext, (labels, leaves) in cases.items():
            with self.subTest(labels):
                self.assertEqual(self.marks(ext), {"leave-early"} if leaves else set())
                self.assertEqual(self.home.hearts(ext), [])
                self.assertEqual(self.decided(ext)["verdict"], "leave_early" if leaves else "protection_off")
                self.assertFalse(self.in_ledger(ext))
        self.assertEqual(self.alerts, [])

    def test_the_container_is_the_owner_of_the_key(self):
        """SEERR_USER_ID empty or 0."""
        for number, ext in (("0", 1001), ("", 1002)):
            with self.subTest(number):
                self.move_in()
                self.set(SEERR_USER_ID=number)
                self.home.film(ext, BOT)
                self.switch_on()
                self.star(ext, 2)
                self.loop(2)
                self.assertLeaving(ext)

    def test_a_number_that_can_not_be_read(self):
        """The owner of the key may be a person, and must not stand in for a typing error."""
        self.set(SEERR_USER_ID="3 # the container")
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.home.film(1002, BOT)
        self.switch_on()
        self.star(1001, 1)
        self.star(1002, 9)
        self.loop(20)
        self.assertNotIn("leave-early", self.marks(1001))
        self.assertKept(1002, "stars still keep")
        self.assertIn(("fail", "Keep requests"), [line[:2] for line in keep.validation_report()])
        self.assertIn("SEERR_USER_ID", " ".join(line[2] for line in keep.validation_report()))

    def test_a_tag_with_another_name(self):
        self.set(FAVORITES_TAG="loved")
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.assertEqual(self.marks(1001), {"loved"})
        self.star(1001, 2)
        self.loop(2)
        self.assertLeaving(1001)

    def test_ids_are_written_in_different_ways(self):
        """The settings hold ids with dashes or in capitals, Jellyfin answers without."""
        for person in ("anna", dashed(ANNA), ANNA):
            with self.subTest(person):
                self.move_in()
                self.set(AI_PROFILE_JELLYFIN_USER=person, FAVORITES_JELLYFIN_USER_IDS=f"{dashed(ANNA)},{dashed(BEN)}")
                self.home.film(1001, HERS)
                self.home.heart(ANNA, 1001)
                self.switch_on()
                self.star(1001, 2)
                self.loop(2)
                self.assertLeaving(1001)
                self.assertEqual(self.home.hearts(1001), [])

    def test_nobody_is_behind_the_trakt_account(self):
        self.set(AI_PROFILE_JELLYFIN_USER="")
        for ext in (1001, 1002):
            self.home.film(ext, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        for ext in (1001, 1002):
            self.star(ext, 2)
        self.loop(20)
        self.assertKept(1001)
        self.assertEqual(self.home.hearts(1001), ["Anna"])
        self.assertLeaving(1002, "a pick of the container needs no star-giver")

    def test_the_star_giver_could_not_be_found(self):
        """Filled in but unknown: whose heart it is can not be told, so nothing goes."""
        self.set(AI_PROFILE_JELLYFIN_USER="Nobody Here")
        for ext in (1001, 1002):
            self.home.film(ext, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        for ext in (1001, 1002):
            self.star(ext, 2)
        self.loop(20)
        self.assertKept(1001)
        self.assertEqual((self.home.hearts(1001), self.marks(1002)), (["Anna"], set()))
        self.set(AI_PROFILE_JELLYFIN_USER="Anna")
        self.loop(20)
        self.assertLeaving(1001)
        self.assertLeaving(1002)

    def test_waiting_for_the_better_copy_ends(self):
        self.home.film(1001, BOT)
        self.home.film(1002, BOT)
        self.home.heart(ANNA, 1001)
        self.home.heart(ANNA, 1002)
        with self.home.broken("POST", "/command", Answer(500, {})):
            self.loop(3)
            self.star(1001, 2)
            self.loop(2)
        self.home.slot("nzo-1")
        self.home.radarr.queue.append({"id": 1, "movieId": self.home.radarr.by_ext(1001)["id"], "downloadId": "nzo-1"})
        self.loop(15)
        self.assertEqual((self.home.searches(1001), self.home.searches(1002)), (0, 1))
        self.assertEqual(self.home.job("nzo-1")[0], "Normal")

    def test_every_change_of_mind(self):
        self.home.film(1001, BOT)
        self.others(1002, 1003)
        self.switch_on()
        steps = (("low star", lambda: self.star(1001, 2), "leave-early"),
                 ("heart", lambda: self.home.heart(ANNA, 1001), "favorites"),
                 ("low star again", lambda: self.star(1001, 4), "leave-early"),
                 ("heart again", lambda: self.home.heart(ANNA, 1001), "favorites"),
                 ("lower star", lambda: self.star(1001, 1), "leave-early"),
                 ("high star", lambda: self.star(1001, 9), "favorites"),
                 ("low star once more", lambda: self.star(1001, 5), "leave-early"),
                 ("tag by hand", lambda: self.home.tag(1001, "favorites"), "favorites"),
                 ("last low star", lambda: self.star(1001, 5), "leave-early"))
        for name, act, wanted in steps:
            with self.subTest(name):
                self.clock.advance(minutes=30)
                act()
                self.loop(20)
                self.assertEqual(self.marks(1001), {wanted})
                self.assertEqual(self.home.hearts(1001), ["Anna"] if name.startswith("heart") else [])
        self.assertEqual(self.alerts, [])

    def test_a_kept_title_is_safe_before_it_is_taken_off_the_list(self):
        """At no moment may a leaving film be without both tags while it is being kept."""
        self.home.film(1001, BOT)
        self.home.show(5001, BOT)
        self.switch_on()
        for ext in (1001, 5001):
            self.star(ext, 2)
        self.loop(2)
        seen = []
        self.home.after = lambda call: seen.extend((ext, frozenset(self.marks(ext))) for ext in (1001, 5001))
        for ext in (1001, 5001):
            self.star(ext, 9)
        self.loop(2)
        self.assertKept(1001)
        self.assertKept(5001)
        self.assertEqual([s for s in seen if not s[1]], [])


# --------------------------------------------------------- hearts taken off
class HeartTests(KeepCase):
    def test_a_heart_taken_off_ends_its_protection(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.home.show(5001, BOT)
        self.home.heart(ANNA, 5001)
        self.others(1002, 1003, 1004)
        self.switch_on()
        for ext in (1001, 5001):
            with self.subTest(ext):
                self.clock.advance(hours=2)
                self.home.unheart(ANNA, ext)
                self.loop(9)
                self.assertKept(ext, "one look, or two in short order, is not enough")
                self.loop(16)
                self.assertEqual(self.marks(ext), set())
                self.assertFalse(self.in_ledger(ext))
                self.assertEqual(self.signal(ext)["state"], "gone")
        self.assertEqual(self.alerts, [])
        for ext in (1002, 1003, 1004):
            self.assertKept(ext)

    def test_and_a_heart_given_again_is_a_new_one(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.others(1002, 1003, 1004)
        self.switch_on()
        first = self.signal(1001)["since"]
        self.home.unheart(ANNA, 1001)
        self.loop(25)
        self.home.heart(ANNA, 1001)
        self.loop(2)
        self.assertKept(1001)
        self.assertTrue(self.in_ledger(1001))
        self.assertEqual(self.signal(1001)["state"], "on")
        self.assertGreater(self.signal(1001)["since"], first)

    def test_back_within_the_ten_minutes(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.others(1002, 1003, 1004)
        self.switch_on()
        for _ in range(3):  # three short gaps are not one long one
            self.home.unheart(ANNA, 1001)
            self.loop(6)
            self.home.heart(ANNA, 1001)
            self.loop(2)
            self.assertKept(1001)
        self.assertEqual(self.home.searches(1001), 1)

    def test_a_heart_given_again_within_minutes_is_the_newest_word(self):
        """Off, a low star, on again, and Trakt tells us about the star last."""
        self.others(1002, 1003, 1004)
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.home.unheart(ANNA, 1001)
        self.loop(2)
        rated = self.now()
        self.loop(2)
        self.home.heart(ANNA, 1001)
        self.loop(2)
        self.star(1001, 2, at=rated)
        self.loop(20)
        self.assertKept(1001)
        self.assertEqual(self.home.hearts(1001), ["Anna"])

    def test_a_heart_given_again_after_the_tag_was_taken_off(self):
        for ext in (1001, 1002, 1003):
            self.home.film(ext, HIS)
            self.home.heart(BEN, ext)
        self.switch_on()
        self.home.untag(1001, "favorites")
        self.loop(20)
        self.assertEqual(self.marks(1001), set())
        self.home.unheart(BEN, 1001)
        self.loop(3)
        self.home.heart(BEN, 1001)
        self.loop(20)
        self.assertKept(1001)

    def test_a_low_star_taken_back_before_the_heart_came_off(self):
        self.others(1002, 1003)
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.star(1001, 2)
        with self.home.broken("DELETE", "/UserFavoriteItems/film-1001-0", DOWN):
            self.loop(3, tolerate=True)
            self.assertEqual(self.signal(1001)["state"], "removing")
            self.take_star_back(1001)
            self.loop(40, tolerate=True)
        self.loop(20)
        self.assertKept(1001)
        self.assertEqual((self.home.hearts(1001), self.signal(1001)["state"]), (["Anna"], "on"))

    def test_a_low_star_taken_back_while_the_film_was_away(self):
        self.others(1002, 1003)
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.home.vanish(1001)
        self.loop(2)
        self.star(1001, 2)
        self.loop(5)
        self.take_star_back(1001)
        self.loop(5)
        self.home.come_back(1001)
        self.loop(20)
        self.assertKept(1001)
        self.assertEqual(self.home.hearts(1001), ["Anna"])

    def test_a_new_heart_does_not_wait_for_the_old_one(self):
        """The pause after a heart that could not be taken off is about letting go, not about keeping."""
        for wish in ("heart", "star"):
            with self.subTest(wish):
                self.move_in()
                self.others(1002, 1003)
                self.home.film(1001, BOT)
                self.home.heart(ANNA, 1001)
                self.switch_on()
                self.home.vanish(1001)
                self.star(1001, 2)
                self.loop(2)
                self.assertLeaving(1001)
                self.home.come_back(1001)
                if wish == "heart":
                    self.home.jellyfin.hearts.add((BEN, "film-1001-new"))
                else:
                    self.star(1001, 10)
                self.loop(2)
                self.assertKept(1001)

    def test_a_heart_on_something_without_a_number(self):
        """Nobody can tell which title it protects, so the title it may be on stays."""
        for ext in (1001, 1002, 5001, 5002):
            (self.home.film if ext < 5000 else self.home.show)(ext, BOT)
        self.home.heart(BEN, 1001)
        self.home.jellyfin.items["film-1001-0"]["ProviderIds"] = {"Imdb": "tt1"}
        self.home.heart(BEN, 5001, "-s1e1")
        self.home.jellyfin.items["show-5001"]["ProviderIds"] = {}
        self.switch_on()
        for ext in (1001, 1002, 5001, 5002):
            self.star(ext, 1)
        self.loop(20)
        self.assertEqual([self.marks(ext) for ext in (1001, 1002, 5001, 5002)],
                         [set(), {"leave-early"}, set(), {"leave-early"}])
        self.assertIn("Example Film 1001", " ".join(line[2] for line in keep.validation_report()))
        del self.home.jellyfin.items["show-5001-s1e1"]["SeriesId"]  # not even the show is known now
        self.star(5002, 9)
        self.loop(20)
        self.star(5002, 1)
        self.loop(20)
        self.assertKept(5002, "it may be the show of that episode")

    def test_other_signals_go_on_protecting(self):
        for ext in (1001, 1002, 1003):
            self.home.film(ext, BOT, items=2)
        self.home.show(5001, BOT)
        self.others(1005, 1006, 1007)
        for ext in (1001, 1002, 5001):
            self.home.heart(ANNA, ext)
        self.home.heart(ANNA, 1003, "-0")
        self.home.heart(ANNA, 1003, "-1")
        self.home.heart(ANNA, 5001, "-s1e1")
        self.home.heart(BEN, 1001)
        self.switch_on()
        self.star(1002, 9)
        self.loop(2)
        self.home.unheart(ANNA, 1001)                             # Ben's heart stays
        self.home.jellyfin.hearts.discard((ANNA, "film-1003-0"))  # the other copy still has one
        self.home.jellyfin.hearts.discard((ANNA, "show-5001"))    # an episode still has one
        self.loop(30)
        self.home.unheart(ANNA, 1002)                             # the high star stays
        self.clock.advance(hours=2)
        self.loop(30)
        for ext in (1001, 1002, 1003, 5001):
            self.assertKept(ext)
        self.assertEqual(self.alerts, [])

    def test_a_heart_that_vanishes_during_an_upgrade(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        since, before = self.signal(1001)["since"], self.home.picture()[1001][0]
        self.home.vanish(1001)
        self.loop(40)
        self.assertEqual(self.signal(1001)["state"], "missing")
        self.assertKept(1001)
        self.home.come_back(1001, hearts=False)  # Jellyfin needs a moment to give the heart back
        self.loop(4)
        self.home.heart(ANNA, 1001)
        self.loop(20)
        self.assertEqual(self.home.picture()[1001][0], before)
        self.assertEqual((self.signal(1001)["state"], self.signal(1001)["since"]), ("on", since))
        self.assertEqual((self.home.searches(1001), self.alerts), (1, []))

    def test_a_returning_heart_is_older_than_the_low_star(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.home.vanish(1001)
        self.loop(3)
        self.star(1001, 2)
        self.loop(3)
        self.home.come_back(1001)
        self.loop(20)
        self.assertLeaving(1001)
        self.assertEqual((self.home.hearts(1001), self.home.searches(1001)), ([], 1))

    def test_a_deleted_title_comes_back_with_its_old_heart(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.home.vanish(1001)
        del self.home.radarr.titles[self.home.radarr.by_ext(1001)["id"]]
        self.loop(40)
        self.assertEqual(self.alerts, [])
        self.home.film(1001, HERS)  # a new number in Radarr, without our tag
        self.home.heart(ANNA, 1001)
        self.loop(40)
        self.assertKept(1001)

    def test_a_heart_that_can_not_be_taken_off(self):
        """It stays "ours to remove" and never looks like a new one."""
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.star(1001, 2)
        still_there = Answer(200, {"IsFavorite": True})
        for trouble in (Answer(500, {}), DOWN, still_there):
            with self.home.broken("DELETE", "/UserFavoriteItems/film-1001-0", trouble) as rule:
                self.loop(40, tolerate=True)  # the pauses grow to 15 minutes
            self.assertGreater(rule["used"], 1, "tried only once")
            self.assertEqual(self.signal(1001)["state"], "removing")
            self.assertTrue(self.in_ledger(1001), "without this note the hearts job starts the copy again")
            self.assertEqual(self.home.searches(1001), 1)
        self.loop(20)
        self.assertLeaving(1001)
        self.assertEqual((self.home.hearts(1001), self.in_ledger(1001), self.home.searches(1001)), ([], False, 1))

    def test_an_item_jellyfin_no_longer_knows(self):
        self.home.film(1001, BOT, items=2)
        self.home.heart(ANNA, 1001, "-0")
        self.home.heart(ANNA, 1001, "-1")
        self.switch_on()
        self.star(1001, 2)

        def gone(call):
            if call.method == "DELETE" and call.path.endswith("film-1001-1"):
                self.home.jellyfin.items.pop("film-1001-1", None)  # between the list and the call
                self.home.jellyfin.hearts.discard((ANNA, "film-1001-1"))
        self.home.before = gone
        self.loop(20)
        self.assertLeaving(1001)
        self.assertFalse(self.in_ledger(1001))

    def test_only_the_accounts_that_count(self):
        self.set(FAVORITES_JELLYFIN_USER_IDS=ANNA)
        self.home.film(1001, BOT)
        self.home.heart(BEN, 1001)
        self.switch_on()
        self.assertEqual(self.marks(1001), set())
        self.star(1001, 2)
        self.loop(2)
        self.assertLeaving(1001)
        self.assertEqual(self.home.hearts(1001), ["Ben"])


# ------------------------------------------------------- tags written by hand
class TagTests(KeepCase):
    def test_a_tag_written_by_hand_keeps_until_a_low_star(self):
        self.home.film(1001, BOT, "favorites", profile=BEST)
        self.home.show(5001, BOT, "favorites")
        self.switch_on()
        self.loop(30)
        for ext in (1001, 5001):
            self.assertKept(ext)
            self.assertEqual(self.signal(ext, "hand")["state"], "on")
            self.star(ext, 2)
        self.loop(20)
        self.assertLeaving(1001)
        self.assertLeaving(5001)

    def test_it_survives_a_heart_that_comes_and_goes(self):
        self.home.film(1001, BOT, "favorites", profile=BEST)
        self.others(1002, 1003, 1004)
        self.switch_on()
        self.loop(20)
        self.home.heart(ANNA, 1001)
        self.loop(5)
        self.home.unheart(ANNA, 1001)
        self.loop(40)
        self.assertKept(1001, "the tag was there before the heart")

    def test_taken_off_by_hand_it_stays_off(self):
        """Ours or theirs: whoever removes the tag in Radarr or Sonarr means it."""
        self.home.film(1001, BOT)                                     # ours, because of a heart
        self.home.heart(ANNA, 1001)
        self.home.film(1002, BOT, "favorites", profile=BEST)          # by hand
        self.home.show(5001, BOT)                                     # ours, because of a star
        self.switch_on()
        self.star(5001, 9)
        self.loop(20)
        for ext in (1001, 1002, 5001):
            self.assertKept(ext)
            self.home.untag(ext, "favorites")
        self.loop(40)
        for ext in (1001, 1002, 5001):
            self.assertEqual(self.marks(ext), set(), ext)
        self.assertEqual(self.decided(1001)["tag_owner"], "released")
        self.star(1001, 9)
        self.star(5001, 10)
        self.loop(20)
        self.assertKept(1001, "a newer signal counts again")
        self.assertKept(5001, "a newer signal counts again")

    def test_it_survives_a_heart_that_came_at_the_same_time(self):
        """The tag was there first, but nobody had noticed it when the heart came."""
        for enabled in ("true", "false"):
            with self.subTest(hearts_job=enabled):
                self.move_in()
                self.set(FAVORITES_ENABLED=enabled)
                self.others(1002, 1003, 1004)
                self.home.film(1001, BOT)
                self.home.show(5001, BOT)
                self.switch_on()
                for ext in (1001, 5001):
                    self.home.tag(ext, "favorites")
                    self.home.heart(ANNA, ext)
                self.loop(20)
                self.home.unheart(ANNA, 1001)
                self.loop(80)
                self.home.unheart(ANNA, 5001)
                self.loop(80)
                self.assertKept(1001)
                self.assertKept(5001)

    def test_a_star_given_before_the_removal_was_noticed(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 9)
        self.loop(3)
        self.home.untag(1001, "favorites")
        self.loop(2)
        rated = self.now()
        self.loop(20)
        self.assertEqual(self.marks(1001), set())
        self.star(1001, 10, at=rated)
        self.loop(3)
        self.assertKept(1001)

    def test_the_tag_gets_a_new_name(self):
        """The cleanup tool looks for the new name from now on: every kept title needs it."""
        self.set(KEEP_MANAGE_PROFILES="true")
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.home.film(1002, HIS)
        self.home.heart(BEN, 1002)
        self.home.film(1003, BOT)
        self.star(1003, 9)
        self.home.film(1004, BOT, "favorites")
        self.home.show(5001, BOT)
        self.home.heart(BEN, 5001)
        self.home.film(1005, BOT)
        self.switch_on()
        self.star(1003, 9)
        self.loop(3)
        for ext in (1001, 1002, 1003, 1004, 5001):
            self.assertKept(ext)
        self.set(FAVORITES_TAG="loved")
        forget()
        self.home.before = lambda call: DOWN if call.service == "sonarr" else None
        self.loop(20, tolerate=True)
        self.home.before = None
        self.loop(40)
        for ext in (1001, 1002, 1003, 1004, 5001):
            self.assertIn("loved", self.marks(ext), ext)
        self.assertNotIn("loved", self.marks(1005))
        self.assertEqual([self.home.profile(ext) for ext in (1001, 1002, 1003)], [BEST] * 3)
        self.home.untag(1001, "loved")
        self.loop(40)
        self.assertNotIn("loved", self.marks(1001), "after that a removal by hand counts again")


class NewNameTests(KeepCase):
    """FAVORITES_TAG is changed while titles carry the old name."""

    def rename(self, name):
        self.set(FAVORITES_TAG=name)
        self.restart()

    def down(self, *services):
        self.home.before = lambda call: DOWN if call.service in services else None

    def test_held_titles_stay_held_and_get_it_too(self):
        for way in ("stars before", "stars at the same moment"):
            with self.subTest(way):
                self.move_in()
                self.set(FAVORITES_TAG="favorites")
                films = range(1001, 1013)
                for ext in films:
                    self.home.film(ext, HERS if ext % 2 else HIS)
                    self.home.heart(ANNA, ext)
                self.switch_on()
                for ext in films:
                    self.star(ext, 2)
                if way == "stars before":
                    self.loop(5)
                self.rename("loved")
                self.loop(40)
                self.assertEqual([self.marks(ext) for ext in films], [{"favorites", "loved"}] * 12)
                self.assertEqual([self.home.hearts(ext) for ext in films], [["Anna"]] * 12)
                self.assertEqual({self.decided(ext)["held"] for ext in films}, {"leaving"})
                self.command("confirm")
                self.loop(5)
                self.assertEqual([self.marks(ext) for ext in films], [{"leave-early"}, set()] * 6)

    def test_there_and_back_before_it_was_done(self):
        self.set(KEEP_MANAGE_PROFILES="true")
        for ext in (1001, 1002, 1003):
            self.home.film(ext, BOT)
        self.home.heart(ANNA, 1003)
        self.home.show(5001, BOT)
        self.switch_on()
        self.rename("loved")
        self.down("sonarr")
        self.home.heart(BEN, 1001)
        self.star(1002, 9)
        self.loop(20, tolerate=True)
        self.assertEqual([self.marks(1001), self.marks(1002)], [{"loved"}] * 2)
        self.rename("favorites")
        self.loop(40)
        self.assertEqual([self.marks(ext) for ext in (1001, 1002, 1003)], [{"favorites", "loved"}] * 3)
        self.assertEqual([self.home.profile(ext) for ext in (1001, 1002, 1003)], [BEST] * 3)
        self.assertEqual({self.decided(ext)["tag_owner"] for ext in (1001, 1002, 1003)}, {"container"})

    def test_one_title_that_does_not_take_it(self):
        self.set(KEEP_MANAGE_PROFILES="true")
        for ext in (1001, 1002):
            self.home.film(ext, BOT)
            self.home.heart(ANNA, ext)
        self.switch_on()
        self.rename("loved")
        broken = self.home.radarr.by_ext(1002)["id"]
        self.home.before = lambda call: Answer(500, {}) if call.method == "PUT" and broken in (
            call.kwargs.get("json") or {}).get("movieIds", []) else None
        self.loop(30, tolerate=True)
        self.assertEqual([self.marks(1001), self.marks(1002)], [{"favorites", "loved"}, {"favorites"}])
        self.assertEqual(self.home.profile(1002), BEST, "it still counts as kept")
        self.assertEqual([subject for subject, _ in self.alerts], ["Some titles did not get the new name of the tag"])
        self.assertIn("Example Film 1002", self.alerts[0][1])
        self.assertLess(self.lists_read(), 40, "tried again less and less often")
        self.home.before = None
        self.loop(16)
        self.assertEqual(self.marks(1002), {"favorites", "loved"})

    def test_a_second_new_name_that_fails_is_said_again(self):
        """Also where Sonarr is not set up at all."""
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        with patch.object(ma, "SONARR_URL", ""):
            self.switch_on()
            for count, name in enumerate(("loved", "favorites", "loved"), 1):
                self.home.radarr.by_ext(1001)["tags"] = [
                    tag for tag in self.home.radarr.by_ext(1001)["tags"] if tag != self.home.radarr.tag_id(name)]
                self.rename(name)
                self.home.before = lambda call: Answer(500, {}) if call.method == "PUT" else None
                self.loop(20, tolerate=True)
                self.assertEqual(len(self.alerts), count, self.alerts)
                self.home.before = None
                self.loop(20)
                self.assertIn(name, self.marks(1001))

    def test_a_service_that_is_not_set_up_at_the_moment(self):
        """Its titles get the new name when it is back, and no removal by hand is read into it."""
        self.home.film(1001, BOT)
        self.home.show(5001, BOT)
        self.home.show(5002, BOT)
        self.home.heart(ANNA, 1001)
        self.home.heart(ANNA, 5001)
        self.switch_on()
        self.star(5002, 9)
        self.loop(3)
        with patch.object(ma, "SONARR_URL", ""):
            self.rename("loved")
            self.loop(20, tolerate=True)
            self.assertEqual(self.marks(1001), {"favorites", "loved"})
        self.restart()
        self.loop(40)
        self.assertEqual([self.marks(5001), self.marks(5002)], [{"favorites", "loved"}] * 2)
        self.assertEqual({self.decided(ext)["tag_owner"] for ext in (5001, 5002)}, {"container"})

    def test_two_new_names_before_a_pass_got_through(self):
        """The one in the middle is on the title and must not look like no tag at all."""
        for way in ("a pass that fails", "a dry run in between", "off in between"):
            with self.subTest(way):
                self.move_in()
                self.set(FAVORITES_TAG="favorites", KEEP_MODE="on")
                self.home.film(1001, HIS)
                self.home.film(1002, HERS)
                self.home.heart(BEN, 1002)
                self.switch_on()
                self.set(KEEP_MODE={"a pass that fails": "on", "off in between": "off"}.get(way, "dry-run"))
                self.rename("loved")
                if way == "a pass that fails":
                    self.home.before = lambda call: DOWN if (call.method, call.path) == ("GET", "/api/v3/movie") and \
                        not call.query else None
                self.home.heart(BEN, 1001)
                self.loop(3, tolerate=True)
                self.home.before = None
                self.assertIn("loved", self.marks(1001))
                self.set(KEEP_MODE="on")
                self.rename("stay")
                self.loop(40)
                for ext in (1001, 1002):
                    self.assertIn("stay", self.marks(ext), ext)
                    self.assertEqual(self.decided(ext)["tag_owner"], "container")

    def test_a_tag_by_hand_under_the_earlier_name(self):
        """The new name and a heart come before keep.py has seen it."""
        self.home.film(1001, BOT)
        self.home.show(5001, BOT)
        self.home.film(1002, BOT)
        self.switch_on()
        self.home.tag(1001, "favorites")
        self.home.tag(5001, "favorites")
        for ext in (1001, 1002, 5001):
            self.home.heart(ANNA, ext)
        self.rename("loved")
        self.loop(20)
        for ext in (1001, 1002, 5001):
            self.assertIn("loved", self.marks(ext))
            self.home.unheart(ANNA, ext)
        self.loop(40)
        self.command("confirm")                          # three hearts at once are held back
        self.loop(20)
        for ext in (1001, 5001):
            self.assertIn("loved", self.marks(ext), "a person had tagged it")
        self.assertNotIn("loved", self.marks(1002), "only the heart had")

    def test_that_tag_by_hand_when_the_new_one_fails_at_first(self):
        """keep.py writes it then; it is still a person's tag."""
        self.home.film(1001, BOT)
        self.home.show(5001, BOT)
        self.switch_on()
        for ext in (1001, 5001):
            self.home.tag(ext, "favorites")
            self.home.heart(ANNA, ext)
        self.rename("loved")
        failed = []

        def first(call):
            if call.method == "PUT" and call.service not in failed:
                failed.append(call.service)
                return Answer(500, {})
        self.home.before = first
        self.loop(20, tolerate=True)
        self.assertEqual(sorted(failed), ["radarr", "sonarr"])
        for ext in (1001, 5001):
            self.home.unheart(ANNA, ext)
        self.loop(40)
        self.command("confirm")
        self.loop(20)
        self.assertEqual([self.marks(ext) for ext in (1001, 5001)], [{"favorites", "loved"}] * 2)

    def test_a_note_that_can_not_be_written_does_not_stop_the_tag(self):
        self.home.film(1001, BOT)
        self.home.show(5001, BOT)
        self.switch_on()
        for ext in (1001, 5001):
            self.home.tag(ext, "favorites")
            self.home.heart(ANNA, ext)
        self.rename("loved")
        with patch.object(db, "set_state", side_effect=sqlite3.OperationalError("database is locked")):
            favorites.check_favorites(self.conn, force=True)
        self.assertEqual([self.marks(ext) for ext in (1001, 5001)], [{"favorites", "loved"}] * 2)

    def test_the_old_tag_the_container_wrote_is_nobodys_wish(self):
        """Somebody takes only the new one off; the old one stays there and says nothing."""
        for ext in (1001, 1002):                         # a second heart: the only one would be held back
            self.home.film(ext, BOT)
            self.home.heart(ANNA, ext)
        self.switch_on()
        self.rename("loved")
        self.loop(20)
        self.home.untag(1001, "loved")
        self.loop(20)
        self.home.unheart(ANNA, 1001)
        self.loop(40)
        self.assertEqual(self.marks(1001), {"favorites"})
        self.home.heart(ANNA, 1001)
        self.loop(20)
        self.assertIn("loved", self.marks(1001))
        self.home.unheart(ANNA, 1001)
        self.loop(40)
        self.assertNotIn("loved", self.marks(1001))

    def test_a_tag_by_hand_that_is_taken_off_again(self):
        """After that the tag for a new heart is ours, and goes with that heart."""
        self.home.film(1001, BOT)
        self.switch_on()
        self.home.tag(1001, "favorites")
        self.home.heart(ANNA, 1001)
        self.loop(20)
        self.assertEqual(self.decided(1001)["tag_owner"], "hand")
        self.home.untag(1001, "favorites")
        self.loop(40)
        self.home.heart(BEN, 1001)
        self.loop(20)
        self.assertKept(1001)
        self.home.unheart(BEN, 1001)
        self.home.unheart(ANNA, 1001)
        self.loop(40)
        self.command("confirm")
        self.loop(20)
        self.assertEqual(self.marks(1001), set())

    def tagged_by_hand_again(self, during, after, heart=True):
        """A tag by hand, then (or not) a heart. During a time in which nothing can be decided the
        tag comes off and is written again; afterwards the heart goes."""
        self.home.film(1001, BOT)
        self.others(1002, 1003)
        self.switch_on()
        self.home.tag(1001, "favorites")
        if heart:
            self.home.heart(ANNA, 1001)
        self.loop(20)
        during()
        self.home.untag(1001, "favorites")
        self.loop(20, tolerate=True)
        self.home.tag(1001, "favorites")
        self.loop(20, tolerate=True)
        after()
        if heart:
            self.home.unheart(ANNA, 1001)
        self.loop(60)
        self.assertEqual(self.marks(1001), {"favorites"})

    def test_a_tag_by_hand_written_again_while_seerr_is_down(self):
        def down():
            self.down("seerr")
            self.star(1001, 2)
        for heart in (True, False):
            with self.subTest(heart=heart):
                self.move_in()
                self.tagged_by_hand_again(down, self.down, heart)

    def test_a_tag_by_hand_written_again_in_a_dry_run(self):
        for heart in (True, False):
            with self.subTest(heart=heart):
                self.move_in()
                self.tagged_by_hand_again(lambda: self.set(KEEP_MODE="dry-run"), lambda: self.set(KEEP_MODE="on"), heart)

    def test_our_tag_on_a_held_title_that_gets_a_heart(self):
        films = [1001 + n for n in range(13)]
        for ext in films:
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in films:
            self.star(ext, 9)
        self.loop(1)
        for ext in films:
            self.take_star_back(ext)
        self.loop(20)
        self.assertEqual(self.decided(1013)["held"], "leaving")
        self.home.heart(BEN, 1013)
        self.others(1050, 1051)
        self.loop(20)
        self.home.unheart(BEN, 1013)
        self.loop(40)
        self.command("confirm")
        self.loop(30)
        self.assertEqual(self.marks(1013), set())

    def test_a_heart_after_somebody_took_the_tag_off(self):
        """The tag for that heart is ours, although the last thing we knew was a person's wish."""
        for ext, more in ((5001, {}), (1001, {"profile": OTHER})):
            with self.subTest(ext=ext):
                self.move_in()
                self.home.show(ext, BOT) if ext > 5000 else self.home.film(ext, BOT, **more)
                self.others(1050, 1051)
                self.switch_on()
                self.home.tag(ext, "favorites")
                self.loop(10)
                self.star(ext, 9)
                self.loop(10)
                self.home.untag(ext, "favorites")
                self.loop(20)
                self.assertEqual((self.marks(ext), self.decided(ext)["tag_owner"]), (set(), "released"))
                self.home.heart(BEN, ext)
                self.loop(20)
                self.assertKept(ext)
                self.take_star_back(ext)
                self.home.unheart(BEN, ext)
                self.loop(60)
                self.command("confirm")
                self.loop(20)
                self.assertEqual(self.marks(ext), set())

    def test_our_tag_is_not_taken_for_one_by_hand_while_its_title_waits(self):
        """All new titles get their tag at once, but only ten a pass get the rest of their work."""
        films = [1001 + n for n in range(13)]
        for ext in films:
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in films:
            self.star(ext, 9)
        self.loop(1)
        self.home.heart(BEN, 1013)
        self.others(1050, 1051)
        self.loop(40)
        self.assertEqual({self.decided(ext)["tag_owner"] for ext in films}, {"container"})
        self.take_star_back(1013)
        self.home.unheart(BEN, 1013)
        self.loop(60)
        self.command("confirm")
        self.loop(20)
        self.assertEqual(self.marks(1013), set())

    def test_an_empty_list_right_after_the_new_name(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.rename("loved")
        asked = []

        def empty(call):
            if (call.method, call.path) == ("GET", "/api/v3/movie") and not call.query and not asked:
                asked.append(call)
                return Answer(200, [])
        self.home.before = empty
        self.loop(40)
        self.assertEqual((len(asked), self.marks(1001)), (1, {"favorites", "loved"}))
        self.assertEqual(self.decided(1001)["tag_owner"], "container")

    def test_the_preview_of_film_moves_after_a_new_name(self):
        self.set(KEEP_MANAGE_PROFILES="true", KEEP_MODE="dry-run")
        self.home.film(1001, BOT, profile=BEST)
        self.home.film(1002, BOT, profile=BEST)
        self.home.heart(ANNA, 1002)
        self.switch_on()
        self.assertEqual(db.get_state(self.conn, keep.PREVIEW_KEY)["films"], ["Example Film 1001"])
        self.rename("loved")
        self.home.film(1003, BOT, profile=BEST)
        self.loop(60)
        self.assertEqual(db.get_state(self.conn, keep.PREVIEW_KEY)["films"], ["Example Film 1001", "Example Film 1003"])

    def test_a_name_like_a_request_tag_is_refused(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        for name in ("2-ben", "3-cascade"):
            self.rename(name)
            before = self.home.everything()
            self.loop(5, tolerate=True)
            self.assertIn("request tag", self.command("status"))
            self.assertIsNone(self.decided(1001) and self.decided(1001)["held"])
            self.assertEqual(self.home.everything(), before)

    def test_the_old_name_goes_too_after_a_failure(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.rename("loved")
        self.loop(20)
        old, failed = self.home.radarr.tag_id("favorites"), []

        def once(call):
            sent = call.kwargs.get("json") or {}
            if call.method == "PUT" and sent.get("applyTags") == "remove" and old in sent["tags"] and not failed:
                failed.append(call)
                return Answer(500, {})

        self.home.before = once
        self.star(1001, 1)
        self.loop(20, tolerate=True)
        self.assertEqual(len(failed), 1)
        self.assertLeaving(1001)

    def test_the_preview_says_it(self):
        for ext in (1001, 1002):
            self.home.film(ext, BOT)
            self.home.heart(ANNA, ext)
        self.switch_on()
        self.rename("loved")
        self.assertIn("2 kept titles would get the tag 'loved'", self.command("preview"))
        self.set(KEEP_MODE="dry-run", FAVORITES_ENABLED="false")
        mark = len(self.lines)
        self.loop(5)
        self.assertEqual(len([line for line in self.lines[mark:] if "would get the tag 'loved'" in line]), 1)

    def test_a_low_star_after_it(self):
        """The old name says nothing about who asked for the film, and it does not come back as a wish."""
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.rename("loved")
        self.loop(20)
        self.star(1001, 1)
        self.loop(5)
        self.assertLeaving(1001)
        self.rename("favorites")
        self.loop(20)
        self.assertLeaving(1001)

    def test_a_dry_run_only_looks(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.home.film(1002, BOT, "favorites")
        self.switch_on()
        self.set(KEEP_MODE="dry-run", FAVORITES_ENABLED="false")
        self.rename("loved")
        before = self.home.everything()
        out = self.loop(5)
        self.assertEqual([out["kept"], out["released"], self.home.everything() == before], [[], [], True])
        self.set(KEEP_MODE="on")
        self.loop(3)
        self.assertEqual([self.marks(1001), self.marks(1002)], [{"favorites", "loved"}] * 2)


class WhoseTagTests(KeepCase):
    def test_a_list_of_tags_that_can_not_be_used(self):
        """It must not count as "that tag does not exist" while our own tag comes off."""
        for bad in BAD_ANSWERS:
            with self.subTest(bad):
                self.move_in()
                self.home.film(1001, BOT)
                self.home.heart(ANNA, 1001)
                self.switch_on()
                self.loop(3)
                asked = []

                def once(call):
                    if call.method == "GET" and call.path == "/api/v3/tag" and not asked:
                        asked.append(call)
                        return bad
                self.star(1001, 1)
                self.home.before = once
                self.loop(20, tolerate=True)
                self.home.before = None
                self.loop(40)
                self.assertTrue(asked)
                self.assertLeaving(1001)

    """A tag somebody wrote by hand is never taken for ours, and ours never for theirs."""

    def test_written_while_the_heart_can_not_come_off(self):
        for asked in (BOT, HIS):
            with self.subTest(asked):
                self.move_in()
                self.others(1002, 1003)
                self.home.film(1001, asked)
                self.home.heart(ANNA, 1001)
                self.switch_on()
                self.home.vanish(1001)
                self.star(1001, 2)
                self.loop(5)
                self.assertNotIn("favorites", self.marks(1001))
                self.home.tag(1001, "favorites")
                self.loop(60)
                self.assertKept(1001)
                self.home.come_back(1001)
                self.loop(40)
                self.assertKept(1001)

    def test_the_same_when_the_tag_before_was_not_ours(self):
        """Whoever wrote the first one: it is gone, and the next one is a new wish."""
        self.others(1002, 1003)
        self.home.film(1001, BOT)
        self.switch_on()
        self.home.tag(1001, "favorites")
        self.loop(20)
        self.assertEqual(self.decided(1001)["tag_owner"], "hand")
        self.home.heart(ANNA, 1001)
        self.loop(3)
        self.home.vanish(1001)
        self.star(1001, 2)
        self.loop(5)
        self.assertNotIn("favorites", self.marks(1001))
        self.home.tag(1001, "favorites")
        self.loop(60)
        self.assertKept(1001)
        self.home.come_back(1001)
        self.loop(40)
        self.assertKept(1001)

    def test_the_same_when_nobody_noted_whose_tag_it_was(self):
        self.others(1002, 1003)
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        with self.conn:
            self.conn.execute("UPDATE keep_titles SET tag_owner = NULL WHERE ext_id = 1001")
        self.home.vanish(1001)
        self.star(1001, 2)
        self.loop(5)
        self.home.tag(1001, "favorites")
        self.loop(60)
        self.assertKept(1001)

    def test_a_heart_protects_although_nothing_can_be_noted(self):
        """The disk is full: the tag matters more than the note about it."""
        self.set(KEEP_MODE="off")
        self.home.film(1001, BOT)
        self.home.show(5001, BOT)
        self.loop(2)
        self.conn.execute("PRAGMA query_only = ON")
        self.home.heart(ANNA, 1001)
        self.home.heart(ANNA, 5001)
        self.loop(5, tolerate=True)
        self.conn.execute("PRAGMA query_only = OFF")
        self.assertKept(1001)
        self.assertKept(5001)

    def test_ours_also_after_a_long_break_of_the_service(self):
        for service, ext in (("sonarr", 5001), ("radarr", 1001)):
            with self.subTest(service):
                self.move_in()
                self.others(1002, 1003)
                self.home.show(5001, BOT)
                self.home.film(1001, BOT, profile=BEST)
                self.switch_on()
                written = []

                def gone(call):
                    if call.service == service and written:
                        return DOWN
                    if call.service == service and call.method == "PUT":
                        written.append(call)

                self.home.before = gone
                self.home.heart(ANNA, ext)
                self.loop(150, tolerate=True)
                self.home.before = None
                self.loop(20)
                self.assertKept(ext)
                self.home.unheart(ANNA, ext)
                self.loop(90)
                self.assertEqual(self.marks(ext), set())

    def refused_once(self):
        """Anna's heart on a film and a show, whose tags could not be written; Ben's things are fine."""
        self.others(1002, 1003, 1004)
        self.home.show(5001, BOT)
        self.home.film(1001, BOT, profile=BEST)
        self.switch_on()
        self.home.before = lambda call: Answer(500, {}) if call.method == "PUT" else None
        self.home.heart(ANNA, 5001)
        self.home.heart(ANNA, 1001)
        self.loop(2, tolerate=True)
        self.home.before = None
        self.assertEqual(favorites.writing_tags(self.conn), {("series", 5001), ("movie", 1001)})

    def test_a_title_that_left_and_comes_back_with_a_tag_by_hand(self):
        self.refused_once()
        parked = {}
        for arr, ext in ((self.home.sonarr, 5001), (self.home.radarr, 1001)):
            parked[ext] = arr.by_ext(ext)
            arr.titles = {number: title for number, title in arr.titles.items() if title is not parked[ext]}
        self.loop(150, minutes=20)
        for arr, ext in ((self.home.sonarr, 5001), (self.home.radarr, 1001)):
            arr.titles[parked[ext]["id"] + 500] = {**parked[ext], "id": parked[ext]["id"] + 500}
            self.home.tag(ext, "favorites")
        self.loop(40)
        for ext in (5001, 1001):
            self.home.unheart(ANNA, ext)
            self.loop(90)
            self.assertKept(ext)

    def test_a_dry_pass_writes_no_note(self):
        self.set(KEEP_MODE="off")
        self.refused_once()
        self.set(FAVORITES_DRY_RUN="true")
        self.restart()
        before = list(self.conn.iterdump())
        self.loop(5)
        self.assertEqual(list(self.conn.iterdump()), before)

    def test_a_crash_right_after_our_tag_came_off(self):
        self.others(1002, 1003)
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.switch_on()
        self.home.vanish(1001)
        self.star(1001, 2)

        def crash(call):
            if call.method == "PUT" and call.kwargs["json"].get("applyTags") == "remove":
                raise Crash()

        self.home.after = lambda call, answer=None: crash(call)
        with contextlib.suppress(Crash):
            self.loop(5)
        self.assertNotIn("favorites", self.marks(1001))
        self.restart()
        self.loop(20)
        self.home.tag(1001, "favorites")
        self.loop(40)
        self.assertKept(1001)

    def test_under_a_heart_the_hearts_job_never_handles(self):
        self.set(KEEP_MODE="off", FAVORITES_TAG_SERIES="false", FAVORITES_FROM_PROFILE="", FAVORITES_TO_PROFILE="")
        self.others(1002, 1003, 1004)
        self.home.show(5001, BOT, "favorites")
        self.home.film(1001, HIS, "favorites")
        self.home.heart(ANNA, 5001)
        self.home.heart(ANNA, 1001)
        self.loop(5)
        self.set(KEEP_MODE="on")
        self.loop(20)
        self.home.unheart(ANNA, 5001)
        self.loop(90)
        self.home.unheart(ANNA, 1001)
        self.loop(90)
        self.assertKept(5001)
        self.assertKept(1001)

    def test_ours_although_the_check_after_it_failed(self):
        """Found again on the next try, it is still our own tag, and goes with the heart."""
        for enabled in ("off", "on"):
            with self.subTest(keep=enabled):
                self.move_in()
                self.set(KEEP_MODE="on")
                self.others(1002, 1003, 1004)
                self.home.film(1001, BOT, profile=BEST)
                self.home.show(5001, BOT)
                self.switch_on()
                self.set(KEEP_MODE=enabled)
                written = set()

                def fault(call):
                    if call.method == "PUT":
                        written.add(call.service)
                    elif call.service in written and re.search(r"/(movie|series)/[0-9]+$", call.path):
                        written.discard(call.service)
                        return DOWN
                    return None

                self.home.before = fault
                self.home.heart(ANNA, 1001)
                self.home.heart(ANNA, 5001)
                self.loop(2, tolerate=True)
                self.home.before = None
                self.loop(20)
                self.assertKept(1001)
                self.assertKept(5001)
                self.assertEqual(favorites.found_tags(self.conn), [])
                self.set(KEEP_MODE="on")
                self.loop(20)
                self.home.unheart(ANNA, 1001)
                self.loop(90)
                self.home.unheart(ANNA, 5001)
                self.loop(90)
                self.assertEqual([self.marks(1001), self.marks(5001)], [set(), set()])

    def test_an_old_note_says_nothing(self):
        """The heart was gone before a second try, so nobody knows whose tag it is a day later."""
        self.set(KEEP_MODE="off")
        self.others(1002, 1003, 1004)
        self.home.show(5001, BOT)
        self.loop(1)
        self.home.heart(ANNA, 5001)
        self.home.before = lambda call: DOWN if call.method == "PUT" else None
        self.loop(2, tolerate=True)
        self.home.before = None
        self.home.unheart(ANNA, 5001)
        self.loop(3, minutes=60)
        self.home.tag(5001, "favorites")
        self.set(KEEP_MODE="on")
        self.loop(20)
        self.home.heart(ANNA, 5001)
        self.loop(20)
        self.home.unheart(ANNA, 5001)
        self.loop(90)
        self.assertKept(5001)

    def test_no_note_is_left_behind(self):
        self.home.film(1001, BOT)
        self.home.film(1002, BOT, profile=BEST)
        self.home.show(5001, BOT)
        for ext in (1001, 1002, 5001):
            self.home.heart(ANNA, ext)
        self.loop(3)
        self.assertEqual(favorites.writing_tags(self.conn), set())


# ------------------------------------------------------------ reads that fail
class FailedReadTests(KeepCase):
    def build(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.home.film(1002, HIS)
        self.home.heart(BEN, 1002)
        self.home.show(5001, BOT)
        self.home.heart(ANNA, 5001, "-s1e1")
        self.home.film(1003, BOT)
        self.switch_on()

    def test_an_account_that_could_not_be_read_keeps_its_hearts(self):
        for trouble in BAD_ANSWERS:
            with self.subTest(trouble):
                self.move_in()
                self.build()
                before = self.home.picture()

                def fail(call):
                    query = {k.lower(): v for k, v in call.query.items()}
                    if "/Items" in call.path and query.get("isfavorite") == "true" \
                            and (ANNA in call.path or plain(query.get("userid", "")) == ANNA):
                        return trouble
                self.home.before = fail
                self.loop(8, minutes=5, tolerate=True)
                self.assertEqual(self.home.picture(), before)
                self.home.before = None
                self.loop(4)
                self.assertEqual((self.home.picture(), self.signal(1001)["state"]), (before, "on"))

    def test_one_answer_with_too_few_items_is_not_enough(self):
        """Jellyfin lists no hearts for a moment, for example while it starts."""
        self.build()
        before = self.home.picture()
        parked, self.home.jellyfin.hearts = self.home.jellyfin.hearts, set()
        self.loop(6)
        self.home.jellyfin.hearts = parked
        self.loop(20)
        self.assertEqual((self.home.picture(), self.alerts), (before, []))

    def test_a_service_that_is_down_changes_nothing_and_is_asked_again(self):
        """New: a low star for a film and a show, and a high one."""
        for service in ("jellyfin", "radarr", "sonarr", "seerr"):
            for trouble in BAD_ANSWERS:
                with self.subTest(service, trouble=trouble):
                    self.move_in()
                    self.build()
                    for ext, stars in ((1001, 2), (5001, 2), (1003, 9)):
                        self.star(ext, stars)
                    before = self.home.picture()
                    self.home.before = lambda call: trouble if call.service == service else None
                    self.loop(6, minutes=5, tolerate=True)
                    now = self.home.picture()
                    if service != "sonarr":  # it says nothing about films
                        self.assertEqual({e: now[e] for e in (1001, 1002)}, {e: before[e] for e in (1001, 1002)})
                    if service != "radarr":
                        self.assertEqual(now[5001], before[5001])
                    self.home.before = None
                    self.loop(10, minutes=5)
                    self.assertLeaving(1001)
                    self.assertLeaving(5001)
                    self.assertKept(1003)
                    self.assertKept(1002)


# ---------------------------------------------------- a stop at any moment
class StopTests(KeepCase):
    """The same news with and without an accident must end the same way."""

    def hearted(self):
        self.home.film(1001, BOT)

    def give_heart(self):
        self.home.heart(ANNA, 1001)

    def hearted_twice(self):
        self.home.film(1001, BOT, items=2)
        self.home.heart(ANNA, 1001, "-0")
        self.home.heart(ANNA, 1001, "-1")
        self.home.show(5001, HERS)
        self.home.heart(ANNA, 5001, "-s1e1")

    def low_stars(self):
        self.star(1001, 2)
        self.star(5001, 2)

    def leaving(self):
        self.hearted_twice()
        self.loop(2)
        self.low_stars()

    def high_stars(self):
        self.star(1001, 9)
        self.star(5001, 9)

    def three_hearts(self):
        self.home.film(1001, BOT)
        self.home.heart(ANNA, 1001)
        self.others(1002, 1003, 1004)

    def take_off(self):
        self.home.unheart(ANNA, 1001)

    SCENES = {"a new heart": (hearted, give_heart, {1001: {"favorites"}}),
              "low stars": (hearted_twice, low_stars, {1001: {"leave-early"}, 5001: {"leave-early"}}),
              "high stars after low ones": (leaving, high_stars, {1001: {"favorites"}, 5001: {"favorites"}}),
              "a heart taken off": (three_hearts, take_off, {1001: set()})}

    def scene(self, name):
        """Set it up and let the news happen."""
        self.move_in()
        self.set(MAINTAINERR_URL="http://maintainerr.test:6246")
        build, act, _ = self.SCENES[name]
        build(self)
        self.switch_on()
        act(self)

    def settle(self):
        self.loop(7, minutes=6)

    def clean_run(self, name):
        self.scene(name)
        self.settle()
        for ext, marks in self.SCENES[name][2].items():
            self.assertEqual(self.marks(ext), marks)
        return self.home.picture(), list(self.home.calls)

    def assertSame(self, wanted, searches=True):
        now = self.home.picture()
        if not searches:
            now, wanted = ({ext: (tags, hearts, arr and arr[0]) for ext, (tags, hearts, arr) in p.items()}
                           for p in (now, wanted))
        self.assertEqual(now, wanted)
        left = [r["state"] for r in self.rows("keep_signals") if r["state"] == "removing"]
        self.assertEqual((left, [r for r in self.rows("keep_titles") if not r["applied_at"]]), ([], []))
        self.assertLessEqual(self.home.searches(1001), 2)

    def test_a_crash_around_every_change(self):
        for name in self.SCENES:
            wanted, calls = self.clean_run(name)
            changes = sum(self.home.changes(c) for c in calls)
            self.assertGreater(changes, 1)
            for when in ("before", "after"):
                for number in range(changes):
                    with self.subTest(name, crash=when, change=number + 1):
                        self.scene(name)
                        left = [number]

                        def crash(call):
                            if self.home.changes(call):
                                left[0] -= 1
                                if left[0] < 0:
                                    raise Crash
                        setattr(self.home, when, crash)
                        with self.assertRaises(Crash):
                            self.settle()
                        self.restart()
                        self.settle()
                        # The hearts job alone can forget its search in a crash, as before.
                        self.assertSame(wanted, searches=name != "a new heart")

    @staticmethod
    def kind(call):
        """Calls that ask for the same thing look the same."""
        path = re.sub(r"\d{3,}|[0-9a-f]{32}", "#", call.path)
        return call.method, call.service, path, tuple(sorted(call.query))

    def test_one_request_goes_wrong(self):
        for name in self.SCENES:
            wanted, calls = self.clean_run(name)
            for kind in sorted({self.kind(c) for c in calls}):
                # A service that is down is tested above; a change that came to nothing says so with an error.
                wrong = Answer(200, {"message": "x"}) if kind[0] == "GET" else DOWN
                for trouble in (wrong, ma.BudgetExceeded("time is up"))[:1 if "after" in name else 2]:
                    with self.subTest(name, call=kind, trouble=trouble):
                        self.scene(name)
                        left = [1]

                        def fail(call):
                            if left[0] and self.kind(call) == kind:
                                left[0] = 0
                                return trouble
                        self.home.before = fail
                        self.loop(7, minutes=6, tolerate=True)
                        self.assertSame(wanted)

    def test_removing_is_written_down_before_the_heart_is_taken_off(self):
        """Another process must see it: this one could be gone a moment later."""
        self.scene("low stars")
        seen = []

        def look(call):
            if call.method == "DELETE":
                other = sqlite3.connect(os.environ["DB_PATH"])
                seen.append(other.execute("SELECT state FROM keep_signals WHERE ext_id = ? AND account = ?",
                                          (1001 if "film" in call.path else 5001, ANNA)).fetchone())
                other.close()
        self.home.before = look
        self.settle()
        self.assertEqual(set(seen), {("removing",)})

    def test_a_heart_given_right_after_ours_was_taken_off(self):
        self.scene("low stars")

        def crash(call):
            if call.method == "DELETE":
                raise Crash
        self.home.after = crash
        with self.assertRaises(Crash):
            self.settle()
        self.restart()
        self.settle()
        self.home.heart(ANNA, 1001)
        self.settle()
        self.assertKept(1001)
        self.assertEqual(self.home.hearts(1001), ["Anna"])
        self.assertLeaving(5001)


# ------------------------------------------------------------------- brakes
class BrakeTests(KeepCase):
    def one_alert(self):
        self.assertEqual(len(self.alerts), 1, self.alerts)

    def test_ten_low_stars_go_through(self):
        for ext in range(1001, 1011):
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in range(1001, 1011):
            self.star(ext, 1)
        self.loop(3)
        for ext in range(1001, 1011):
            self.assertLeaving(ext)
        self.assertEqual(self.alerts, [])

    def test_eleven_low_stars_wait_for_a_yes(self):
        exts = range(1001, 1012)
        for ext in exts:
            self.home.film(ext, BOT)
            self.home.heart(ANNA, ext)
        self.home.film(1020, BOT)
        self.switch_on()
        self.loop(3)
        for ext in exts:
            self.star(ext, 1)
        self.loop(30)
        held = [ext for ext in exts if "leave-early" not in self.marks(ext)]
        self.assertTrue(held, "nothing was held back")
        for ext in held:  # nothing about a held title has changed
            self.assertKept(ext)
            self.assertEqual(self.home.hearts(ext), ["Anna"])
            self.assertTrue(self.decided(ext)["held"])
        self.one_alert()
        self.star(1020, 9)
        self.loop()
        self.assertKept(1020, "keeping never waits")
        said = self.command("status")
        for ext in held:
            self.assertIn(f"Example Film {ext}", said)
        self.assertIn(self.exit_code, (0, None))

        self.command("confirm")
        self.loop(5)
        for ext in exts:
            self.assertLeaving(ext)
            self.assertIsNone(self.decided(ext)["held"])
        self.one_alert()

    def test_the_count_goes_over_a_day(self):
        exts = range(1001, 1013)
        for ext in exts:
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in list(exts)[:6]:
            self.star(ext, 1)
        self.loop(3)
        self.clock.advance(hours=5)
        for ext in list(exts)[6:]:
            self.star(ext, 1)
        self.loop(3)
        self.assertLessEqual(sum(self.marks(ext) == {"leave-early"} for ext in exts), 10)
        self.one_alert()

    def delete(self, *exts):
        """Somebody deletes the films in Radarr, and Jellyfin forgets them."""
        for ext in exts:
            del self.home.radarr.titles[self.home.radarr.by_ext(ext)["id"]]
            self.home.vanish(ext)

    def open_alerts(self):
        return {row["key"] for row in self.rows("app_state") if row["key"].startswith("alert:keep-held")}

    def test_held_titles_that_are_deleted_need_no_yes(self):
        exts = range(1001, 1013)
        for ext in (*exts, 1020, 1021):
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in exts:
            self.star(ext, 1)
        self.loop(3)
        self.assertEqual(self.open_alerts(), {"alert:keep-held-leaving"})
        self.clock.advance(hours=25)
        kept = self.home.radarr.by_ext(1012)
        self.delete(*exts)
        self.loop(20)
        self.assertEqual(self.open_alerts(), set())
        self.star(1020, 1)  # one low star is nothing unusual
        self.loop(3)
        self.assertLeaving(1020)
        self.home.radarr.titles[kept["id"]] = kept  # it comes back, and waits as before
        self.loop(20)
        self.assertEqual((self.marks(1012), self.open_alerts()), (set(), {"alert:keep-held-leaving"}))

    def test_held_titles_that_are_deleted_on_the_same_day(self):
        """They never lost anything, so they don't count for the brake either."""
        exts = range(1001, 1013)
        for ext in (*exts, 1020):
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in exts:
            self.star(ext, 1)
        self.loop(3)
        self.delete(*exts)
        self.loop(20)
        self.star(1020, 1)
        self.loop(3)
        self.assertLeaving(1020)
        self.one_alert()

    def test_an_empty_list_says_nothing_about_held_titles(self):
        for ext in range(1001, 1013):
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in range(1001, 1013):
            self.star(ext, 1)
        self.loop(3)
        self.home.before = lambda call: Answer(200, []) if (call.method, call.path) == (
            "GET", "/api/v3/movie") and not call.query else None
        self.loop(40)
        self.assertEqual(self.open_alerts(), {"alert:keep-held-leaving"})
        self.home.before = None
        self.loop(20)
        self.one_alert()

    def test_hearts_that_are_held_on_deleted_titles_need_no_yes(self):
        for ext in (1001, 1002, 1003):
            self.home.film(ext, BOT)
            self.home.heart(ANNA, ext)
        self.switch_on()
        self.loop(3)
        self.home.unheart(ANNA, 1001, 1002)
        self.loop(20)
        self.assertEqual(self.open_alerts(), {"alert:keep-held-hearts"})
        self.delete(1001, 1002)
        self.loop(20)
        self.assertEqual(self.open_alerts(), set())

    def test_the_alert_stays_while_radarr_is_away(self):
        for ext in range(1001, 1013):
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in range(1001, 1013):
            self.star(ext, 1)
        self.loop(3)
        self.home.before = lambda call: DOWN if call.service == "radarr" else None
        self.loop(40)
        self.assertEqual(self.open_alerts(), {"alert:keep-held-leaving"})
        self.one_alert()

    def test_a_held_title_can_still_be_kept(self):
        for ext in range(1001, 1016):
            self.home.film(ext, BOT)
        self.switch_on()
        for ext in range(1001, 1016):
            self.star(ext, 1)
        self.loop(3)
        held = [ext for ext in range(1001, 1016) if not self.marks(ext)]
        self.star(held[0], 10)
        self.loop(3)
        self.assertKept(held[0])
        self.command("confirm")
        self.loop(3)
        self.assertKept(held[0])

    def hearts_of(self, account, *exts):
        for ext in exts:
            self.home.film(ext, BOT)
            self.home.heart(account, ext)

    def test_two_hearts_gone_within_an_hour(self):
        self.hearts_of(ANNA, 1001, 1002, 1003, 1004, 1005)
        self.switch_on()
        self.home.unheart(ANNA, 1001, 1002)
        self.loop(40)
        self.assertKept(1001)
        self.assertKept(1002)
        self.one_alert()
        self.home.film(1006, BOT)
        self.star(1006, 9)
        self.loop()
        self.assertKept(1006, "keeping never waits")
        self.command("confirm")
        self.loop(15)
        self.assertEqual((self.marks(1001), self.marks(1002)), (set(), set()))
        self.assertKept(1003)
        self.one_alert()

    def test_held_hearts_that_come_back(self):
        self.hearts_of(ANNA, 1001, 1002, 1003, 1004)
        self.switch_on()
        before = self.home.picture()
        self.home.unheart(ANNA, 1001, 1002)
        self.loop(30)
        for ext in (1001, 1002):
            self.home.heart(ANNA, ext)
        self.loop(10)
        self.assertEqual(self.home.picture(), before)
        self.assertEqual([self.signal(ext)["state"] for ext in (1001, 1002)], ["on", "on"])
        self.assertEqual([r["title"] for r in self.rows("keep_titles") if r["held"]], [])
        self.command("confirm")
        self.loop(20)
        self.assertEqual(self.home.picture(), before)

    def test_all_hearts_of_one_account(self):
        self.hearts_of(ANNA, 1001, 1002, 1003)
        self.hearts_of(BEN, 1011)
        self.switch_on()
        self.home.unheart(BEN, 1011)
        self.loop(40)
        self.assertKept(1011)
        self.one_alert()
        self.command("confirm")
        self.loop(15)
        self.assertEqual(self.marks(1011), set())

    def test_two_hearts_hours_apart_are_no_alarm(self):
        self.hearts_of(ANNA, 1001, 1002, 1003, 1004)
        self.switch_on()
        for ext in (1001, 1002):
            self.home.unheart(ANNA, ext)
            self.loop(25)
            self.assertEqual(self.marks(ext), set())
            self.clock.advance(hours=3)
        self.assertEqual(self.alerts, [])

    def test_hearts_the_container_took_off_are_no_alarm(self):
        self.hearts_of(ANNA, 1001, 1002, 1003)
        self.switch_on()
        for ext in (1001, 1002, 1003):
            self.star(ext, 2)
        self.loop(90)
        for ext in (1001, 1002, 1003):
            self.assertLeaving(ext)
        self.assertEqual(self.alerts, [])


# ------------------------------------------------------------------ dry run
    def test_a_hold_outlives_an_outage(self):
        """Nobody knows whose heart it is while Jellyfin is down. That is no yes."""
        for ext in range(1001, 1013):
            self.home.film(ext, BOT)
            if ext < 1008:
                self.home.heart(ANNA, ext)
        self.switch_on()
        for ext in range(1001, 1013):
            self.star(ext, 2)
        self.loop(3)
        self.one_alert()
        self.loop(26, minutes=60)
        for down in ("/Users", ""):
            self.home.before = lambda call: DOWN if call.service == "jellyfin" and call.path.endswith(down) else None
            self.loop(12, tolerate=True)
            self.home.before = None
            self.loop(20)
        self.assertEqual([ext for ext in range(1001, 1013) if "leave-early" in self.marks(ext)], [])
        self.assertEqual(len(self.home.hearts(1001)), 1)
        self.command("confirm")
        self.loop(20)
        for ext in range(1001, 1013):
            self.assertLeaving(ext)

    def test_only_some_of_the_held_hearts_come_back(self):
        """The alert promised that the others stay protected until somebody says yes."""
        for back in ((1002,), (1002, 1003, 1004)):
            with self.subTest(back):
                self.move_in()
                self.hearts_of(ANNA, 1001, 1002, 1003, 1004)
                self.switch_on()
                gone = (1001, 1002) if len(back) == 1 else (1001, 1002, 1003, 1004)
                self.home.unheart(ANNA, *gone)
                self.loop(15)
                for ext in back:
                    self.home.heart(ANNA, ext)
                    self.loop(1)
                self.loop(10)
                self.restart()
                self.loop(30)
                self.assertKept(1001)
                self.command("confirm")
                self.loop(15)
                self.assertEqual(self.marks(1001), set())
                for ext in back:
                    self.assertKept(ext)

    def test_keeping_goes_on_while_a_held_heart_can_not_be_taken_off(self):
        self.hearts_of(ANNA, 1001, 1002)
        self.home.film(1003, BOT)
        self.switch_on()
        self.home.unheart(ANNA, 1002)
        self.loop(15)  # one heart went long ago
        self.loop(3, minutes=60)
        self.home.unheart(ANNA, 1001)
        self.loop(15)
        self.star(1001, 2)
        with self.home.broken("DELETE", "/UserFavoriteItems/film-1001-0", DOWN):
            self.loop(2, tolerate=True)
        self.star(1003, 9)
        self.loop(2)
        self.assertKept(1003)

    def test_a_clock_that_goes_back_while_hearts_are_held(self):
        self.hearts_of(ANNA, 1001, 1002, 1003)
        self.switch_on()
        self.home.unheart(ANNA, 1001, 1002)
        self.loop(15)
        self.clock._time = lambda: START.timestamp() - 3600
        self.home.film(1004, BOT)
        self.loop(2)
        self.star(1004, 9, at=db.iso(START + timedelta(seconds=self.clock.ahead)))  # Trakt's clock is right
        self.loop(30)
        for ext in (1001, 1002, 1003, 1004):
            self.assertKept(ext)

    def test_an_old_yes_gets_no_new_date(self):
        self.hearts_of(ANNA, 1001, 1010, 1011, 1012)
        self.home.heart(BEN, 1001)
        self.switch_on()
        self.home.unheart(ANNA, 1012, 1001)
        self.home.heart(BEN, 1001)
        self.loop(15)
        self.command("confirm")
        self.loop(30, minutes=24 * 60)
        self.home.unheart(ANNA, 1010, 1011)
        self.loop(15)
        self.command("confirm")
        self.assertNotIn(["movie", 1001], db.get_state(self.conn, keep.CONFIRMED_KEY)["titles"])


class GuardTests(KeepCase):
    """Each of these holds back a release for a reason nobody would notice at first."""

    def test_a_new_heart_in_a_list_that_can_not_be_read(self):
        self.home.film(1001, BOT)
        self.home.film(1002, BOT)
        self.home.heart(BEN, 1002)
        self.switch_on()
        self.home.heart(BEN, 1001)
        self.home.before = lambda call: DOWN if call.service == "jellyfin" and call.query.get("userId") == BEN else None
        self.star(1001, 1)
        self.loop(20, tolerate=True)
        self.assertNotIn("leave-early", self.marks(1001))
        self.home.before = None
        self.loop(20)
        self.assertKept(1001)

    def test_a_tag_whose_name_is_unknown(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.home.radarr.by_ext(1001)["tags"].append(999)
        before = list(self.home.radarr.by_ext(1001)["tags"])
        self.star(1001, 1)
        self.loop(20)
        self.assertEqual(self.home.radarr.by_ext(1001)["tags"], before)

    def test_somebody_asks_for_it_between_decision_and_write(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 1)

        def before(call):
            if call.service == "radarr" and re.search(r"/movie/\d+$", call.path):
                self.home.before = None
                self.home.tag(1001, HIS)

        self.home.before = before
        self.loop(21)
        self.assertIsNone(self.home.before, "the tag was never added")
        self.assertEqual([call.path for call in self.home.calls if call.method == "PUT"], [])

    def test_a_low_star_for_an_earlier_copy(self):
        self.home.film(1001, BOT)
        self.home.radarr.by_ext(1001)["added"] = "2027-03-03T13:00:00Z"
        self.switch_on()
        self.star(1001, 1)
        self.loop(20)
        self.assertEqual(self.marks(1001), set())

    def test_a_low_star_after_undo(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 1)
        self.loop(3)
        self.assertLeaving(1001)
        self.command("undo")
        self.loop(20)
        self.assertEqual(self.marks(1001), set())
        self.star(1001, 2)
        self.loop(20)
        self.assertLeaving(1001)

    def test_a_low_star_given_again_is_no_endless_work(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 1)
        self.loop(3)
        self.star(1001, 2)
        self.loop(3)
        self.home.calls.clear()
        self.loop(10)
        self.assertLeaving(1001)
        self.assertEqual([c for c in self.home.calls if c.method != "GET"], [])
        self.assertLessEqual(self.lists_read(), 2)

    def test_a_setting_that_can_not_be_read_changes_nothing(self):
        for name, wrong, right in (("KEEP_STAR_THRESHOLD", "8 stars", "8"), ("KEEP_MODE", "yes", "on")):
            with self.subTest(name):
                self.move_in()
                self.alerts.clear()
                self.home.film(1001, BOT)
                self.home.film(1002, BOT)
                self.switch_on()
                self.star(1001, 9)
                self.loop(3)
                self.star(1002, 9)
                self.set(**{name: wrong})
                self.loop(20)
                self.assertKept(1001)
                self.assertEqual(len(self.alerts), 1, self.alerts)
                self.assertEqual(keep.validation_report()[0][0], "fail")
                self.set(**{name: right})
                self.loop(3)
                self.assertKept(1002)

    def test_the_commands_name_a_setting_that_can_not_be_read(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 9)
        self.loop(3)
        self.set(KEEP_STAR_THRESHOLD="8 stars")
        said = self.command("preview")
        self.assertEqual(self.exit_code, 1)
        self.assertIn("KEEP_STAR_THRESHOLD", said)
        self.assertNotIn("Example Film 1001", said)
        self.assertIn("KEEP_STAR_THRESHOLD", self.command("status"))

    def test_capital_letters_are_no_mistake(self):
        self.set(KEEP_MODE="ON")
        self.assertEqual(keep.mode(), "on")

    def test_the_search_after_a_crash_and_a_new_heart(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 9)

        def before(call):
            if call.method == "POST" and call.path.endswith("/command"):
                raise Crash()

        self.home.before = before
        with self.assertRaises(Crash):
            self.loop(1)
        self.restart()
        self.home.heart(ANNA, 1001)
        self.loop(5)
        self.assertEqual((self.home.searches(1001), self.home.profile(1001)), (1, BEST))


class DryRunTests(KeepCase):
    WAYS = ({"KEEP_MODE": "dry-run"}, {"DRY_RUN": "true"}, {"FAVORITES_DRY_RUN": "true"})

    def build(self):
        """A household in the middle of things, then news of every kind."""
        self.set(KEEP_MODE="on", DRY_RUN="false", FAVORITES_DRY_RUN="false", KEEP_MANAGE_PROFILES="true",
                 MAINTAINERR_URL="http://maintainerr.test:6246")
        for ext in (1001, 1002, 1003, 1004):
            self.home.film(ext, BOT)
        for ext in (5001, 5002):
            self.home.show(ext, BOT)
        self.others(1005, 1006, 1007)
        for ext in (1002, 1003, 5002):
            self.home.heart(ANNA, ext)
        self.switch_on()
        self.star(1004, 2)
        self.loop(2)
        self.assertLeaving(1004)

    def news(self):
        self.star(1001, 9)
        self.star(1002, 2)
        self.star(1004, 9)
        self.star(5001, 2)
        self.star(5002, 1)
        self.home.unheart(ANNA, 1003)
        self.home.film(1008, BOT, file="remux")
        self.home.calls.clear()

    def state(self):
        return self.home.everything(), self.rows("keep_titles"), self.rows("favorite_items")

    def test_nothing_changes_anywhere(self):
        for way in self.WAYS:
            with self.subTest(way):
                self.move_in()
                self.build()
                self.news()
                before = self.state()
                self.set(**way)
                for _ in range(40):
                    self.clock.advance(minutes=1)
                    out = self.step("keep")
                    self.assertTrue(out["dry_run"])
                self.assertEqual(self.home.writes, [])
                self.assertEqual(self.state(), before)
                self.assertEqual(self.alerts, [])

    def test_it_says_what_it_would_do_once(self):
        self.build()
        self.news()
        self.set(KEEP_MODE="dry-run")
        self.lines.clear()
        self.clock.advance(minutes=1)
        self.step("keep")
        titles = ("Example Film 1001", "Example Film 1002", "Example Film 1004", "Example Show 5001",
                  "Example Show 5002")
        said = {t: sum(t in line for line in self.lines) for t in titles}
        self.assertEqual([t for t, n in said.items() if not n], [])
        page = json.dumps(db.get_state(self.conn, "keep:preview"))
        self.assertEqual([t for t in titles if t not in page], [])
        for _ in range(5):
            self.clock.advance(minutes=1)
            self.step("keep")
        self.assertEqual({t: sum(t in line for line in self.lines) for t in titles}, said, "said again")

    def test_a_star_given_during_the_dry_run_acts_afterwards(self):
        self.set(KEEP_MODE="dry-run")
        for ext in (1001, 1002, 1003):
            self.home.film(ext, BOT)
        self.home.heart(ANNA, 1002)
        self.star(1003, 9)
        self.clock.advance(minutes=1)
        self.switch_on()
        self.star(1001, 9)
        self.star(1002, 2)
        self.loop(5)
        self.assertEqual((self.marks(1001), self.home.hearts(1002)), (set(), ["Anna"]))
        self.clock.advance(days=2)
        self.set(KEEP_MODE="on")
        self.loop(3)
        self.assertKept(1001)
        self.assertLeaving(1002)
        self.assertEqual(self.home.hearts(1002), [])
        self.assertEqual(self.marks(1003), set(), "older than the dry run")


# ------------------------------------------------------------ film profiles
class ProfileTests(KeepCase):
    def setUp(self):
        super().setUp()
        self.set(KEEP_MANAGE_PROFILES="true")

    def place(self, **kwargs):
        return keep.place_films(self.conn, session=self.session, **kwargs)

    def test_every_film_goes_where_it_belongs(self):
        cases = {1001: (dict(file="remux"), (), WEB, BEST),
                 1002: (dict(file="web"), ("favorites",), WEB, BEST),
                 1003: (dict(file="disk"), (), BEST, WEB),  # the whole disk is not a Remux
                 1004: (dict(file="web"), (), BEST, WEB),
                 1005: (dict(file=None), (), BEST, WEB),
                 1006: (dict(file="web"), ("leave-early",), BEST, WEB),
                 1007: (dict(file="remux"), ("favorites",), OTHER, OTHER),
                 1008: (dict(file="web"), (), OTHER, OTHER),
                 1009: (dict(file="web"), (), WEB, WEB),
                 1010: (dict(file="remux"), (), BEST, BEST)}
        for ext, (more, labels, profile, _) in cases.items():
            self.home.film(ext, BOT, *labels, profile=profile, **more)
        tags = {ext: self.home.radarr.labels(ext) for ext in cases}
        out = self.place()
        for ext, (more, labels, before, wanted) in cases.items():
            with self.subTest(more, labels=labels, before=before):
                self.assertEqual(self.home.profile(ext), wanted)
        self.assertEqual((len(out["moved"]), out["held"]), (6, False))
        self.assertEqual((self.home.radarr.searched, {e: self.home.radarr.labels(e) for e in cases}), ([], tags))

    def test_not_while_a_download_is_running(self):
        for ext in (1001, 1002):
            self.home.film(ext, BOT, file="remux")
        self.home.radarr.queue = [{"id": n, "movieId": 999_000 + n} for n in range(250)] + [
            {"id": 900, "movieId": self.home.radarr.by_ext(1001)["id"], "downloadId": "nzo"}]
        self.place()
        self.assertEqual((self.home.profile(1001), self.home.profile(1002)), (WEB, BEST))
        self.home.radarr.queue.pop()
        self.place()
        self.assertEqual(self.home.profile(1001), BEST)

    def test_a_list_that_could_not_be_read(self):
        self.home.film(1001, BOT, file="remux")
        for path in ("/queue", "/movie", "/qualityprofile", "/tag"):
            for trouble in BAD_ANSWERS:
                with self.subTest(path, trouble=trouble):
                    forget()
                    with self.home.broken("GET", path, trouble) as rule:
                        out = self.place()
                    if rule["used"]:
                        self.assertIsNone(out)
                        self.assertEqual((self.home.profile(1001), self.home.writes), (WEB, []))
                    self.home.radarr.by_ext(1001)["qualityProfileId"] = WEB
                    self.home.calls.clear()

    def test_a_film_that_changed_since_the_list_was_read(self):
        def change(call):
            if (call.method, call.path) == ("GET", "/api/v3/movie") and not call.query:
                self.home.radarr.by_ext(1001)["qualityProfileId"] = OTHER  # somebody moves it by hand
                self.home.tag(1002, "favorites")                           # or gives it a heart
        self.home.film(1001, BOT, file="remux")
        self.home.film(1002, BOT, profile=BEST)
        self.home.after = change
        self.place()
        self.assertEqual((self.home.profile(1001), self.home.profile(1002)), (OTHER, BEST))

    def test_dry_run_only_says_it(self):
        self.home.film(1001, BOT, file="remux")
        before = self.home.everything()
        self.place(dry=True)
        self.assertEqual((self.home.writes, self.home.everything()), ([], before))
        self.assertIn("Example Film 1001", "\n".join(self.lines))

    def test_every_15_minutes_and_only_when_wanted(self):
        self.set(KEEP_MANAGE_PROFILES="false")
        self.home.film(1001, BOT, file="remux")
        self.loop(20)
        self.assertEqual(self.home.profile(1001), WEB)
        self.set(KEEP_MANAGE_PROFILES="true")
        self.loop(17)
        self.assertEqual(self.home.profile(1001), BEST)
        self.home.calls.clear()
        self.home.film(1002, BOT, file="remux")
        self.loop(17)
        self.assertEqual(self.home.profile(1002), BEST)
        self.assertEqual(self.home.radarr.searched, [])

    def test_a_film_that_is_no_longer_kept_goes_back(self):
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 9)
        self.loop(20)
        self.assertEqual(self.home.profile(1001), BEST)
        self.take_star_back(1001)
        self.loop(20)
        self.assertEqual((self.marks(1001), self.home.profile(1001)), (set(), WEB))

    def test_more_than_ten_wait_for_a_yes(self):
        exts = range(1001, 1012)
        for ext in exts:
            self.home.film(ext, BOT, file="remux")
        self.loop(40)
        self.assertIn(WEB, [self.home.profile(ext) for ext in exts], "nothing was held back")
        self.assertEqual(len(self.alerts), 1, self.alerts)
        self.home.film(1020, BOT)
        self.star(1020, 9)
        self.loop()
        self.assertKept(1020, "keeping never waits")
        self.command("confirm")
        self.loop(40)
        self.assertEqual([self.home.profile(ext) for ext in exts], [BEST] * 11)
        self.assertEqual(len(self.alerts), 1, self.alerts)

    def test_ten_are_no_alarm(self):
        for ext in range(1001, 1011):
            self.home.film(ext, BOT, file="remux")
        out = self.place()
        self.assertEqual((len(out["moved"]), out["held"], self.alerts), (10, False, []))

    def test_not_one_remux_among_many_files(self):
        """More likely a list without its details than a library without a Remux."""
        for ext in range(1001, 1021):
            self.home.film(ext, BOT, profile=BEST if ext < 1004 else WEB)
        out = self.place()
        self.assertEqual((out["moved"], out["held"]), ([], True))
        self.assertEqual([self.home.profile(ext) for ext in (1001, 1002, 1003)], [BEST] * 3)
        self.assertEqual(len(self.alerts), 1)
        self.command("confirm")
        self.loop(20)
        self.assertEqual([self.home.profile(ext) for ext in (1001, 1002, 1003)], [WEB] * 3)

    def test_nineteen_files_without_a_remux_are_possible(self):
        for ext in range(1001, 1020):
            self.home.film(ext, BOT, profile=BEST if ext < 1004 else WEB)
        self.assertEqual(len(self.place()["moved"]), 3)


# ---------------------------------------------------------- the clean-up tool
class NewTitleTests(KeepCase):
    """The lists of Radarr and Sonarr are kept for 15 minutes."""

    def test_a_star_for_a_title_that_was_just_added(self):
        self.switch_on()
        self.home.film(1001, BOT)
        self.home.show(5001, BOT)
        self.star(1001, 9)
        self.star(5001, 9)
        self.loop(2)
        self.assertKept(1001)
        self.assertKept(5001)

    def test_a_star_for_a_title_nobody_has(self):
        """Most stars are for things seen elsewhere: they must not cost a big read in every pass."""
        self.switch_on()
        for ext in (1001, 5001):
            self.star(ext, 9)
        self.loop(2)
        self.home.calls.clear()
        self.loop(10)
        self.assertLessEqual(self.lists_read(), 2)


    def test_quiet_passes_are_cheap_in_every_mode(self):
        self.home.film(1001, BOT)
        self.home.film(1002, "favorites")
        self.home.show(5001, BOT)
        self.home.heart(BEN, 1001)
        self.star(5001, 2)
        for mode in ("dry-run", "on"):  # this order: "on" stores decisions that a dry run would find
            with self.subTest(mode):
                self.set(KEEP_MODE=mode)
                forget()
                self.loop(3)
                self.home.calls.clear()
                self.loop(10)
                self.assertLessEqual(self.lists_read(), 2)


class RuleRunTests(KeepCase):
    def setUp(self):
        super().setUp()
        self.set(MAINTAINERR_URL="http://maintainerr.test:6246")
        self.tool = self.home.maintainerr
        for ext in (1001, 1002, 1003):
            self.home.film(ext, BOT)
        self.home.show(5001, BOT)
        self.switch_on()
        self.assertEqual(self.tool.runs, [], "nothing has changed yet")

    def runs(self, kind):
        return [at for k, at in self.tool.runs if k == kind]

    def test_one_run_for_the_type_that_changed(self):
        self.star(1001, 2)
        self.loop(2)
        self.assertEqual([k for k, _ in self.tool.runs], ["movie"])
        self.assertIn(1001, self.tool.members["movie"])
        self.star(5001, 2)
        self.loop(2)
        self.assertEqual([k for k, _ in self.tool.runs], ["movie", "show"])
        self.loop(30)
        self.assertEqual(len(self.tool.runs), 2, "without a change there is no run")

    def test_at_most_every_ten_minutes(self):
        for n, ext in enumerate((1001, 1002, 1003, 1001, 1002, 1003)):
            self.star(ext, 2 if n < 3 else 9)
            self.loop(4)
        changed = self.clock.now(timezone.utc)
        self.loop(12)
        runs = self.runs("movie")
        self.assertTrue(all(b - a >= timedelta(minutes=10) for a, b in zip(runs, runs[1:])), runs)
        self.assertGreater(runs[-1], changed - timedelta(minutes=4), "the last change was never told")
        self.assertEqual(self.tool.members["movie"], {})

    def test_changes_of_the_hearts_job_count_too(self):
        self.tool.members["movie"] = {1001: False}
        self.home.heart(BEN, 1001)
        self.loop(2)
        self.assertEqual(self.runs("movie")[1:], [])
        self.assertEqual(self.tool.members["movie"], {})

    def test_a_run_that_is_going_on_is_tried_again_soon(self):
        self.tool.busy = True
        self.star(1001, 2)
        self.loop(3)
        self.assertLeaving(1001)
        self.assertEqual(self.tool.runs, [])
        self.tool.busy = False
        self.loop(2)
        self.assertEqual(len(self.runs("movie")), 1)

    def test_a_tool_that_is_down_is_not_asked_in_every_pass(self):
        self.star(1001, 9)
        self.home.before = lambda call: DOWN if call.service == "maintainerr" else None
        self.home.calls.clear()
        self.loop(60)
        asked = sum(1 for call in self.home.calls if call.service == "maintainerr")
        self.assertGreater(asked, 3)
        self.assertLess(asked, 20, "once a minute would fill the log")

    def test_the_tool_is_down(self):
        self.home.before = lambda call: DOWN if call.service == "maintainerr" else None
        self.star(1001, 9)
        self.star(1002, 2)
        self.loop(20)
        self.assertKept(1001)
        self.assertLeaving(1002)
        self.home.before = None
        self.loop(12)
        self.assertEqual(len(self.runs("movie")), 1)

    def test_a_kept_title_that_is_still_on_the_list(self):
        self.tool.members["movie"] = {1001: True, 1003: True}  # put there by hand: no rule takes it off
        self.tool.members["show"] = {5001: True}
        self.home.heart(ANNA, 1001)
        self.loop(28)
        self.assertEqual(self.alerts, [])
        self.loop(8)
        self.assertEqual(len(self.alerts), 1, self.alerts)
        self.loop(48, minutes=5)
        self.assertEqual(len(self.alerts), 1, self.alerts)

    def test_a_kept_title_that_left_the_list(self):
        self.tool.members["movie"] = {1001: False}
        self.star(1001, 10)
        self.loop(50)
        self.assertEqual((self.alerts, self.tool.members["movie"]), ([], {}))
        self.assertIsNone(self.decided(1001)["check_after"])

    def test_a_list_that_could_not_be_read_is_read_later(self):
        self.tool.members["movie"] = {1001: True}
        self.star(1001, 10)
        with self.home.broken("GET", "/collections/media", Answer(500, {})):
            self.loop(45)
            self.assertEqual(self.alerts, [])
        self.loop(30)
        self.assertEqual(len(self.alerts), 1, self.alerts)

    def test_no_address_no_calls(self):
        self.set(MAINTAINERR_URL="")
        self.star(1001, 2)
        self.star(1002, 9)
        self.loop(40)
        self.assertLeaving(1001)
        self.assertEqual([c for c in self.home.calls if c.service == "maintainerr"], [])
        self.assertEqual(self.alerts, [])


# ----------------------------------------------------- command and validation
class CommandTests(KeepCase):
    def test_an_unknown_word(self):
        self.command("nonsense")
        self.assertTrue(self.exit_code)
        self.assertEqual(self.home.calls, [])

    def test_the_preview_only_reads(self):
        self.home.film(1001, BOT)
        self.home.film(1002, BOT)
        self.home.heart(ANNA, 1002)
        self.switch_on()
        self.star(1001, 9)
        self.star(1002, 2)
        before = self.home.everything(), self.rows("keep_titles"), self.rows("favorite_items")
        said = self.command("preview")
        self.assertIn("Example Film 1001", said)
        self.assertIn("Example Film 1002", said)
        self.assertEqual((self.home.everything(), self.rows("keep_titles"), self.rows("favorite_items")), before)
        self.assertEqual(self.home.writes, [])
        self.loop()
        self.assertKept(1001, "a look does not use up the star")

    def test_old_stars(self):
        for ext, stars in ((1001, 9), (1002, 5), (1004, 8)):
            self.star(ext, stars)
        self.star(1003, None, by_app=10)
        self.star(1009, 10)  # not in the library
        self.star(5001, 10)
        for ext in (1001, 1002, 1003, 1004, 1005):
            self.home.film(ext, BOT)
        self.home.show(5001, BOT)
        self.clock.advance(minutes=1)
        self.switch_on()
        self.star(1005, 10)
        said = self.command("old-stars")
        listed = {ext for ext in (1001, 1002, 1003, 1004, 1005, 1009, 5001) if re.search(rf"Example \w+ {ext}", said)}
        self.assertEqual(listed, {1001, 1004, 5001})
        self.assertEqual(self.home.writes, [])

    def test_undo_for_going_back(self):
        self.home.film(1001, BOT)
        self.home.film(1002, BOT)
        self.home.show(5001, BOT)
        self.switch_on()
        for ext, stars in ((1001, 2), (1002, 9), (5001, 2)):
            self.star(ext, stars)
        self.loop(2)
        self.set(KEEP_MODE="off", DRY_RUN="true")
        self.home.calls.clear()
        self.command("undo")
        self.assertEqual(self.home.writes, [])
        self.assertLeaving(1001)
        self.set(DRY_RUN="false")
        self.command("undo")
        self.assertIn(self.exit_code, (0, None))
        self.assertEqual((self.marks(1001), self.marks(5001)), (set(), set()))
        self.assertKept(1002)
        self.assertEqual(self.home.radarr.labels(1001), {BOT})

    def test_undo_that_radarr_did_not_do(self):
        """It said yes and kept the tag: then nothing may claim that the tag is off."""
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 2)
        self.loop(2)
        self.home.before = lambda call: Answer(202, []) if call.path.endswith("/editor") else None
        self.assertIn("1 titles still have the tag", self.command("undo"))
        self.assertTrue(self.exit_code)
        self.assertLeaving(1001)
        self.assertEqual(self.decided(1001)["reason"], "low-star")
        self.home.before = None
        self.command("undo")
        self.assertEqual((self.marks(1001), self.decided(1001)["reason"]), (set(), "undone"))
        self.assertIn("taken off again", self.command("status"))

    def test_undo_of_what_was_never_written(self):
        """Held titles never had the tag: the page must not say so when the undo fails for the others."""
        self.home.film(1001, BOT)
        self.switch_on()
        self.star(1001, 2)
        self.loop(2)
        for ext in range(1002, 1018):
            self.home.film(ext, BOT)
        self.loop(20)
        for ext in range(1002, 1018):
            self.star(ext, 2)
        self.loop(2)
        held = {row["ext_id"] for row in self.rows("keep_titles") if row["held"]}
        self.assertGreater(len(held), 10)
        self.home.before = lambda call: Answer(202, []) if call.path.endswith("/editor") else None
        self.command("undo")
        reasons = {row["ext_id"]: row["reason"] for row in self.rows("keep_titles")}
        self.assertEqual({ext for ext, why in reasons.items() if why == "undone"}, held)

    def test_a_heart_on_a_title_that_left_is_noted_before_the_first_live_pass(self):
        """In a dry run there is no decision yet, but the page counts the hearts."""
        self.set(KEEP_MODE="dry-run", FAVORITES_ENABLED="false")
        for ext in (1001, 1002):
            self.home.film(ext, BOT)
            self.home.heart(ANNA, ext)
        self.loop(3)
        del self.home.radarr.titles[self.home.radarr.by_ext(1002)["id"]]
        self.loop(20)
        self.assertEqual(self.rows("keep_titles"), [])
        self.assertEqual(db.get_state(self.conn, "keep:not-there"), [["movie", 1002]])

    def test_titles_that_left_the_library_are_noted_for_the_page(self):
        self.home.film(1001, BOT)
        self.home.show(5001, BOT)
        self.switch_on()
        self.star(1001, 2)
        self.star(5001, 2)
        self.loop(2)

        def note():
            return self.conn.execute("SELECT value, updated_at FROM app_state WHERE key = 'keep:not-there'").fetchone()

        self.assertIsNone(note())
        film, show = self.home.radarr.by_ext(1001), self.home.sonarr.by_ext(5001)
        rows = self.rows("keep_titles")
        del self.home.radarr.titles[film["id"]]
        self.loop(20)
        first = note()
        self.assertEqual(json.loads(first[0]), [["movie", 1001]])
        self.loop(20)
        self.assertEqual(note(), first, "written only when it changes")
        self.assertEqual(self.rows("keep_titles"), rows, "the title may come back")
        # Unknown is not "gone", and not "there" either.
        del self.home.sonarr.titles[show["id"]]
        for down in ("sonarr", "radarr"):
            self.home.before = lambda call, name=down: DOWN if call.service == name else None
            self.loop(20)
            self.assertEqual(json.loads(note()[0]), [["movie", 1001]] if down == "sonarr"
                             else [["movie", 1001], ["show", 5001]])
        self.home.before = None
        self.home.radarr.titles[film["id"]] = film
        self.home.sonarr.titles[show["id"]] = show
        self.loop(20)
        self.assertEqual(json.loads(note()[0]), [])

    def test_validation(self):
        self.set(KEEP_MODE="off")
        self.assertEqual(keep.validation_report(), [])
        self.assertEqual(self.home.calls, [])
        self.set(KEEP_MODE="on")
        live = keep.validation_report()
        self.assertTrue(live)
        for level, label, detail in live:
            self.assertIn(level, ("ok", "fail", "info"))
            self.assertTrue(label and isinstance(detail, str))
        self.assertNotIn("fail", [row[0] for row in live])
        for way in ({"FAVORITES_DRY_RUN": "true"}, {"DRY_RUN": "true"}):
            with self.subTest(way):
                self.set(FAVORITES_DRY_RUN="false", DRY_RUN="false")
                self.set(**way)
                self.assertIn(next(iter(way)), str(keep.validation_report()))
        self.assertEqual(self.home.writes, [])


if __name__ == "__main__":
    unittest.main()
