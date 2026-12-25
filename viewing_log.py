#!/usr/bin/env python3
"""What the chosen people watched, and for how long (v1.19.0).

Owner of the table watch_events. Every source keeps its own rows; one play that
arrives from two sources stays two rows, and merge() lets the duplicate point to
the row that represents the play. Other modules read the view watch_plays only.

Only people in HISTORY_USERS are stored. DRY_RUN does not matter here: other
services are asked with GET only, and the table is our own. Titles never go into
the log at INFO, into job_runs or into an alert.

record() runs in the playback loop, upkeep() in housekeeping.py, the commands in
a process of their own. Whatever adds or compares many rows holds one lock;
record() never waits for it.

Usage:
  python viewing_log.py status
  python viewing_log.py import trakt [--dry-run]
  python viewing_log.py import jellyfin-log <person> [-] [--dry-run]
  python viewing_log.py import jellystat <person> - [--dry-run]
  python viewing_log.py import corrections <file> [--dry-run]
  python viewing_log.py merge
  python viewing_log.py erase --person <id>
"""

import contextlib
import functools
import hashlib
import json
import logging
import os
import re
import sys
import threading
import time
import traceback
import unicodedata
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests

import db
import media_automation as ma
import people
import settings
import trakt_client
import trakt_ratings
from security_utils import redact

log = logging.getLogger("viewing_log")

LOCK = "viewing-log"                   # imports, sync, merge and erase: one at a time, across processes
LOCK_WAIT = 60
TRAKT_KEY = "viewing:trakt"            # app_state, see _trakt_state()

RECORD_SECONDS = 10                    # all requests of one pass
LOST = timedelta(hours=3)              # an open play that was not seen for so long has ended
ASK_AGAIN = 10 * 60                    # seconds between two questions for the number of one title
LOOK_UP_EVERY = timedelta(days=1)
RESUMED = timedelta(minutes=30)        # stopped and started again within this time is one play

PAGE_SIZE, MAX_PAGES = 250, 200        # Trakt's largest page
LOG_PAGE, LOG_MAX_PAGES = 500, 1000    # Jellyfin's activity log
ITEMS_AT_ONCE = 50
DAY = timedelta(days=1)
OVERLAP = timedelta(days=14)           # services report to Trakt late

# merge(), in minutes
BEFORE, AFTER = 15, 30                 # around a play whose length is known
POINTS = 180                           # between two plays of which only one moment is known
RANK = {"jellyfin": 0, "jellystat": 1, "jellyfin_log": 2, "correction": 3}  # Trakt comes last

COLUMNS = ("person", "source", "source_ref", "media_type", "tmdb_id", "season", "episode", "title", "episode_title",
           "year", "item_id", "series_item_id", "started_at", "ended_at", "time_quality", "minutes", "runtime_min",
           "max_pct", "app", "device", "is_open", "last_seen_at", "last_position", "created_at")

_state = {}  # per process
_held = threading.local()


def reset_state():
    """Forget what this process remembers (tests)."""
    _state.clear()
    _state.update(numbers={},   # Jellyfin id of a film or show -> TMDB id
                  asked={},     # the same id -> monotonic time of the last question
                  merge=set(),  # people with a play that ended and was not compared yet
                  why="")       # the last reason of _or_none()


reset_state()


# ============================================================
# SMALL THINGS
# ============================================================
class Refused(Exception):
    """Nothing was changed. The text says why, without a title, name or id."""


def _now():
    return datetime.now(timezone.utc).replace(microsecond=0)


def _moment(value):
    """A stored or received time as datetime in UTC, None if it is not one."""
    if isinstance(value, str):
        value = ma._parse_jf_datetime(value)
    if not hasattr(value, "astimezone"):
        return None
    try:
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def _stamp(value):
    moment = _moment(value)
    return db.iso(moment) if moment else None


def _number(value):
    """A whole number, or None. Some sources write a missing one as the text 'None'."""
    try:
        return None if isinstance(value, bool) else int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _title_number(ids, key):
    """The TMDB number in a list of ids; its name is 'Tmdb' in Jellyfin and 'tmdb' in Trakt."""
    number = _number(ids.get(key)) if isinstance(ids, dict) else None
    return number if number and number > 0 else None


def _minutes(ticks):
    """Jellyfin counts in units of 100 ns."""
    return ticks / 600_000_000 if isinstance(ticks, (int, float)) and not isinstance(ticks, bool) and ticks >= 0 \
        else None


def _zone():
    try:
        return ZoneInfo(settings.value("TRAKT_DISCOVERY_TZ") or "UTC")
    except (KeyError, ValueError, OSError):
        return timezone.utc


def recorded():
    """The people whose plays are recorded. A name that was typed is no ID and does nothing."""
    return {person for person in map(people.norm, settings.value("HISTORY_USERS")) if re.fullmatch("[0-9a-f]{32}", person)}


def _rows(conn, sql, params=()):
    cur = conn.execute(sql, params)
    names = [column[0] for column in cur.description]
    return [dict(zip(names, row)) for row in cur]


def _fault(e):
    """What went wrong with a request, without its address, which may hold ids."""
    status = getattr(getattr(e, "response", None), "status_code", None)
    return f"HTTP {status}" if status else type(e).__name__


@contextlib.contextmanager
def _alone(wait=LOCK_WAIT):
    """db.lock() that the same thread may enter again: an import ends with merge()."""
    if getattr(_held, "lock", False):
        yield True
        return
    with db.lock(LOCK, wait=wait) as mine:
        _held.lock = mine
        try:
            yield mine
        finally:
            _held.lock = False


@contextlib.contextmanager
def _work(dry):
    """The lock for something that writes. A dry run needs none."""
    if dry:
        yield
        return
    with _alone() as mine:
        if not mine:
            raise Refused("another import or comparison is running; try again in a minute")
        yield


def _or_none(fn):
    """None instead of an exception when a service does not answer or the work is refused."""
    @functools.wraps(fn)
    def run(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Refused as e:
            _state["why"] = str(e)
        except requests.exceptions.RequestException as e:
            _state["why"] = f"a service did not answer ({_fault(e)})"
        log.warning(f"Viewing log: not finished: {_state['why']}")
        return None
    return run


def _must_be_ticked(person):
    person = people.norm(person)
    if not person or person not in recorded():
        raise Refused("this person has no tick under 'History counts for the picks' (HISTORY_USERS)")
    return person


# ============================================================
# PURE RULES
# ============================================================
def sitting(row, position, runtime, paused, now, interval):
    """The changed values of an open row after one more look: minutes, max_pct,
    last_seen_at, last_position. position and runtime in minutes, either may be None;
    interval in seconds, the pause between two looks."""
    now, seen = _moment(now).replace(microsecond=0), _moment(row["last_seen_at"])
    minutes, before = row["minutes"] or 0.0, row["last_position"]
    wall = max(0.0, (now - seen).total_seconds() / 60) if seen else 0.0  # below zero: the clock was set back
    if not paused:
        ahead = position - before if position is not None and before is not None else None
        if row.get("resumed"):  # a break, unless it went on by just the time nobody saw it
            minutes += min(wall, ahead) if ahead is not None and 0.9 * wall < ahead <= 1.5 * wall else 0
        elif ahead is not None and 0 < ahead <= 1.5 * wall:
            minutes += min(wall, ahead)
        else:  # a jump, or a player that does not say where it is
            minutes += min(wall, 2 * interval / 60)
    if runtime:
        minutes = min(minutes, 1.1 * runtime)
    return {"minutes": minutes, "max_pct": _furthest(row["max_pct"], position, runtime),
            "last_seen_at": db.iso(now), "last_position": before if position is None else position}


def _furthest(known, position, runtime):
    if position is None or not runtime:
        return known
    return max(known or 0.0, min(100.0, 100 * position / runtime))


def pair_log(entries, runtimes=None, gap_minutes=60):
    """Plays out of the entries of Jellyfin's activity log (of one person):
    [{"ref", "item_id", "name", "started_at", "ended_at", "minutes"}].

    A start belongs to the first stop of the same item before that item's next
    start. Pairs of one item with a short break between them are one play; its
    minutes do not count the break. `runtimes`: {item id: minutes}."""
    runtimes = {people.norm(item_id): minutes for item_id, minutes in (runtimes or {}).items()}
    items = {}
    for entry in entries:
        when, item_id = _moment(entry.get("Date")), people.norm(entry.get("ItemId"))
        # Exactly these two: Jellyfin's own filter lets everything through that contains the word.
        if when and item_id and entry.get("Type") in ("VideoPlayback", "VideoPlaybackStopped"):
            items.setdefault(item_id, []).append((when, _number(entry.get("Id")) or 0, str(entry.get("Id")), entry))
    plays = []
    for item_id, events in items.items():
        events.sort(key=lambda event: event[:3])
        last = waiting = None  # the last complete play; the start that has no stop yet
        for when, _, ref, entry in events:
            if entry["Type"] == "VideoPlayback":
                if waiting:
                    plays.append(waiting)
                waiting = {"ref": ref, "item_id": item_id, "name": entry.get("Name"), "start": when, "end": None,
                           "minutes": None}
            elif waiting:
                minutes = (when - waiting["start"]).total_seconds() / 60
                if last and waiting["start"] - last["end"] < timedelta(minutes=gap_minutes):
                    last.update(end=when, minutes=last["minutes"] + minutes)
                else:
                    last = {**waiting, "end": when, "minutes": minutes}
                    plays.append(last)
                waiting = None
        if waiting:
            plays.append(waiting)
    out = []
    for play in sorted(plays, key=lambda play: (play["start"], play["ref"])):
        minutes, runtime = play["minutes"], runtimes.get(play["item_id"])
        out.append({"ref": play["ref"], "item_id": play["item_id"], "name": play["name"],
                    "started_at": db.iso(play["start"]), "ended_at": db.iso(play["end"]) if play["end"] else None,
                    "minutes": min(minutes, runtime) if minutes is not None and runtime else minutes})
    return out


def bulk_minutes(rows, n=3):
    """The minutes ('2026-12-24T16:09') at which n or more different titles were marked.
    rows: [(time, media_type, tmdb_id or title, season, episode)]. Two are normal: the
    end of one episode and the start of the next can share a minute."""
    titles = {}
    for when, *title in rows:
        if when:
            titles.setdefault(str(when)[:16], set()).add(tuple(title))
    return {minute for minute, marked in titles.items() if len(marked) >= n}


class _Play:
    """One row, prepared for the comparison."""
    __slots__ = ("id", "bulk", "glance", "by_hand", "day", "start", "end", "point", "title", "item", "film", "order", "_dates")

    def __init__(self, row, quality):
        self.id, self.bulk = row["id"], quality == "bulk"
        # As in the view watch_plays: too short to count as opened.
        self.glance = row.get("minutes") is not None and row["minutes"] < min(10, (row.get("runtime_min") or 20) / 2)
        start, end = _moment(row.get("started_at")), _moment(row.get("ended_at"))
        if end is None and start and row.get("is_open"):
            end = _moment(row.get("last_seen_at"))
        self.point = not (start and end)
        self.start, self.end = start or end, end or start
        if self.start and self.end < self.start:  # the clock was set back in between
            self.start, self.end = self.end, self.start
        # A day is stored as noon UTC, so its date is the one that is written there.
        self.day = str(row.get("started_at") or row.get("ended_at"))[:10] if quality == "day" else None
        self.film = row.get("media_type") == "movie"
        numbers = (row.get("season"), row.get("episode"))
        # An episode without its number would look like every other one of that show.
        known = row.get("tmdb_id") is not None and (self.film or None not in numbers)
        self.title = (row.get("media_type"), row["tmdb_id"], *((None, None) if self.film else numbers)) if known \
            else None
        self.item = row.get("item_id") or None
        source = row.get("source")
        self.by_hand = source == "correction"
        rank = RANK.get(source, 4) if source != "trakt" else 6 if row.get("started_at") else 5  # 5: a scrobble
        # Never the row's id: it depends on which import ran first.
        # A start in Jellyfin's log without its end says nothing about how long it was.
        no_end = source == "jellyfin_log" and not row.get("ended_at")
        self.order = (self.bulk, self.glance or no_end, rank, 0 if self.bulk else -(row.get("minutes") or 0),
                      db.iso(self.start) if self.start else "", str(row.get("source_ref") or ""), str(row["id"]))
        self._dates = None

    def dates(self, zone):
        if self._dates is None:
            self._dates = [date.fromisoformat(self.day)] if self.day else \
                [moment.astimezone(zone).date() for moment in {self.start, self.end}]
        return self._dates


def _distance(a, b, zone, points):
    """How far apart two rows of one title are, in minutes; None if they are two plays."""
    if a.start is None or b.start is None or (a.by_hand and b.by_hand):  # somebody wrote down both
        return None
    apart = max(a.start - b.end, b.start - a.end, timedelta(0)).total_seconds() / 60
    if a.day or b.day:
        days = min(abs((x - y).days) for x in a.dates(zone) for y in b.dates(zone))
        return apart if days <= 1 else None
    if a.point and b.point:
        return apart if apart <= points else None
    # Before a play less room than after it. Between two whole plays the later one is always "after".
    early = (a.point and a.start < b.start) or (b.point and b.start < a.start)
    return apart if apart <= (BEFORE if early else AFTER) else None


def merged(rows, zone):
    """{id: (time_quality, dup_of)} for all rows of one person. The order of `rows` doesn't matter."""
    rows = [dict(row) for row in rows]
    trakt = [row for row in rows if row.get("source") == "trakt"]
    # Rows that are hidden or gone count here: the list was marked all the same.
    marked = bulk_minutes([(row.get("started_at") or row.get("ended_at"), row.get("media_type"),
                            row.get("tmdb_id") or row.get("title") or f"row {row['id']}", row.get("season"),
                            row.get("episode")) for row in trakt])
    out, plays, runtimes = {}, [], {}
    for row in rows:
        quality = row.get("time_quality")
        if row.get("source") == "trakt":
            when = row.get("started_at") or row.get("ended_at")
            # 1970 is Trakt's way to say "I don't know when".
            quality = "bulk" if not when or when[:16] in marked or when < "1971" else "minute"
        out[row["id"]] = (quality, None)
        play = _Play(row, quality)
        if play.title and play.film and row.get("runtime_min"):
            runtimes[play.title] = max(row["runtime_min"], runtimes.get(play.title, 0))
        if not row.get("removed"):
            plays.append(play)

    # The best row first: whoever finds no better row of the same play stands for it. So each
    # row is compared with rows that are kept, and a chain can't swallow a second viewing.
    by_title, by_item, by_hand = {}, {}, set()
    for play in sorted(plays, key=lambda play: play.order):
        same = list(by_title.get(play.title, ())) if play.title else []
        # The Jellyfin id counts only where one of the two has no title number.
        same += [other for other in by_item.get(play.item, ()) if play.item and not (play.title and other.title)]
        points = max(POINTS, runtimes.get(play.title, 0) + 30)
        best = None
        for other in same:
            if play.by_hand and other.id in by_hand:  # one row can't be both of two plays somebody wrote down
                continue
            if play.bulk:  # seen, but nobody knows when: any play of the title says more, except a short look
                apart = None if other.glance else \
                    abs(play.start - other.start).total_seconds() / 60 if play.start and other.start else 0
            else:
                apart = _distance(play, other, zone, points)
            if apart is not None and (best is None or (other.bulk, apart) < best[0]):
                best = ((other.bulk, apart), other)
        if best:
            out[play.id] = (out[play.id][0], best[1].id)
            if play.by_hand:
                by_hand.add(best[1].id)
            continue
        if play.title:
            by_title.setdefault(play.title, []).append(play)
        if play.item:
            by_item.setdefault(play.item, []).append(play)
    return out


def _plain(title):
    """A name for an exact comparison: no case, accents, punctuation or leading 'the'."""
    text = unicodedata.normalize("NFKD", str(title or "").replace("&", " and ")).casefold()
    text = "".join(c if c.isalnum() else " " for c in text if not unicodedata.combining(c) and c not in "'’")
    return re.sub(r"^the ", "", " ".join(text.split()))


# ============================================================
# RECORDING
# ============================================================
def _playing(ticked, session):
    """{(person, item id): what Jellyfin says}, or None if the answer is no usable list."""
    try:
        sessions = ma.jellyfin_get("/Sessions", session=session)
    except requests.exceptions.RequestException as e:  # the helper has logged it
        log.debug(f"Viewing log: no sessions ({_fault(e)})")
        return None
    if not isinstance(sessions, list) or not all(isinstance(one, dict) for one in sessions):
        log.warning("Viewing log: Jellyfin gave no usable list of sessions; nothing was changed")
        return None
    out = {}
    for one in sessions:
        person = people.norm(one.get("UserId"))
        item = one.get("NowPlayingItem")
        if person not in ticked or not isinstance(item, dict) or item.get("Type") not in ("Movie", "Episode"):
            continue
        item_id, play = people.norm(item.get("Id")), one.get("PlayState") or {}
        if not item_id:
            continue
        look = {**_facts(item), "position": _minutes(play.get("PositionTicks")), "paused": bool(play.get("IsPaused")),
                "app": one.get("Client"), "device": one.get("DeviceName")}
        other = out.get((person, item_id))
        if other:  # the same title on two devices: the furthest position counts, and one that runs is enough
            look = {**max(other, look, key=lambda x: -1 if x["position"] is None else x["position"]),
                    "paused": other["paused"] and look["paused"]}
        out[(person, item_id)] = look
    return out


def _facts(item, shows=None):
    """The columns of a row that Jellyfin's entry for a film or an episode gives. The numbers in an
    episode's own ProviderIds are those of the EPISODE; the show's come from `shows`, {id: item}."""
    out = {"media_type": "movie", "tmdb_id": _title_number(item.get("ProviderIds"), "Tmdb"), "season": None,
           "episode": None, "title": item.get("Name"), "episode_title": None,
           "year": _number(item.get("ProductionYear")),
           "series_item_id": None, "runtime_min": _minutes(item.get("RunTimeTicks"))}
    if item.get("Type") == "Episode":
        series_id = people.norm(item.get("SeriesId")) or None
        show = (shows or {}).get(series_id) or {}
        out.update(media_type="episode", tmdb_id=_title_number(show.get("ProviderIds"), "Tmdb"),
                   season=_number(item.get("ParentIndexNumber")), episode=_number(item.get("IndexNumber")),
                   title=item.get("SeriesName") or show.get("Name"), episode_title=item.get("Name"),
                   year=_number(show.get("ProductionYear")), series_item_id=series_id)
    return out


def _end(conn, rows):
    """These plays are over; they ended when they were seen last."""
    if not rows:
        return
    with conn:
        conn.executemany("UPDATE watch_events SET is_open = 0, ended_at = MAX(started_at, last_seen_at) WHERE id = ?",
                         [(row["id"],) for row in rows])
    _state["merge"].update(row["person"] for row in rows)


def _note(conn, playing, rows, now):
    """Write one look at what is playing. `rows`: {(person, item id): open row}."""
    interval = settings.value("PLAYBACK_CHECK_INTERVAL")
    with conn:
        for (person, item_id), look in playing.items():
            row, position, runtime = rows.get((person, item_id)), look["position"], look["runtime_min"]
            if row:
                new = sitting(row, position, runtime or row["runtime_min"], look["paused"], now, interval)
                conn.execute("UPDATE watch_events SET is_open = 1, ended_at = NULL, minutes = ?, max_pct = ?, "
                             "last_seen_at = ?, last_position = ?, runtime_min = COALESCE(?, runtime_min) WHERE id = ?",
                             (new["minutes"], new["max_pct"], new["last_seen_at"], new["last_position"], runtime,
                              row["id"]))
                continue
            stamp = db.iso(now)
            # Conflict: the clock was set back to the very second in which this title was started before.
            _insert(conn, [{**look, "person": person, "source": "jellyfin", "source_ref": f"{item_id}:{stamp}",
                            "item_id": item_id, "started_at": stamp, "time_quality": "exact", "minutes": 0.0,
                            "max_pct": _furthest(None, position, runtime), "is_open": 1, "last_seen_at": stamp,
                            "last_position": position}], "DO UPDATE SET is_open = 1, ended_at = NULL")


def _resumed(conn, person, item_id, now):
    """The play of this title that ended a moment ago, or None. Without it somebody who stops a film and
    goes on after ten minutes would have two halves and never have seen the end."""
    for row in _rows(conn, "SELECT * FROM watch_events WHERE source = 'jellyfin' AND person = ? AND item_id = ? "
                           "AND is_open = 0 AND last_seen_at <= ? ORDER BY last_seen_at DESC, id DESC LIMIT 1",
                     (person, item_id, db.iso(now + RESUMED))):
        seen = _moment(row["last_seen_at"])
        if seen and abs(now - seen) <= RESUMED:  # abs: the clock may have been ahead
            return {**row, "resumed": True}
    return None


def _find_numbers(conn, playing, session):
    """The TMDB number of titles that play and have none yet."""
    missing = {(row["person"], row["item_id"]) for row in
               _rows(conn, "SELECT person, item_id FROM watch_events WHERE is_open = 1 AND tmdb_id IS NULL")}
    for key in missing & set(playing):
        look, (person, item_id) = playing[key], key
        ask = item_id if look["media_type"] == "movie" else look["series_item_id"]
        number = look["tmdb_id"] or _state["numbers"].get(ask) or _ask_number(ask, session)
        if number:
            with conn:
                conn.execute("UPDATE watch_events SET tmdb_id = ? WHERE is_open = 1 AND tmdb_id IS NULL "
                             "AND person = ? AND item_id = ?", (number, person, item_id))


def _ask_number(item_id, session):
    last = _state["asked"].get(item_id)
    if not item_id or (last is not None and time.monotonic() - last < ASK_AGAIN):
        return None
    _state["asked"][item_id] = time.monotonic()
    try:
        item = _read_items([item_id], session).get(item_id)
    except (Refused, requests.exceptions.RequestException) as e:
        log.debug(f"Viewing log: a title number could not be read ({_fault(e)})")
        return None
    number = _title_number((item or {}).get("ProviderIds"), "Tmdb")
    if number:
        _state["numbers"][item_id] = number
    return number


def record(conn, session=None):
    """First step of the playback loop. Raises nothing that a failed request causes."""
    ticked, now = recorded(), _now()
    rows, over = {}, []
    # The newest first; a second open row of the same play can only come from a loop that hung.
    for row in _rows(conn, "SELECT * FROM watch_events WHERE is_open = 1 ORDER BY last_seen_at DESC, id DESC"):
        key, seen = (row["person"], row["item_id"]), _moment(row["last_seen_at"])
        if row["person"] not in ticked or seen is None or abs(now - seen) > LOST or key in rows:
            over.append(row)
        else:
            rows[key] = row
    _end(conn, over)
    if ticked:
        with ma.call_policy(RECORD_SECONDS):
            playing = _playing(ticked, session)
            if playing is not None:  # only a good answer without the title ends a play
                _end(conn, [row for key, row in rows.items() if key not in playing])
                if playing:
                    for key in set(playing) - set(rows):
                        rows[key] = _resumed(conn, *key, now)
                    _note(conn, playing, rows, now)
                    _find_numbers(conn, playing, session)
    if _state["merge"]:
        with _alone(wait=0) as mine:  # an import runs: the next pass comes soon
            for person in sorted(_state["merge"]) if mine else ():
                merge(conn, person)
                _state["merge"].discard(person)


# ============================================================
# IMPORTS
# ============================================================
def _insert(conn, rows, conflict="DO NOTHING"):
    """Add rows (dicts with columns as keys). The caller commits."""
    stamp = db.iso(_now())
    conn.executemany(
        f"INSERT INTO watch_events ({', '.join(COLUMNS)}) VALUES ({', '.join('?' * len(COLUMNS))}) "
        f"ON CONFLICT(source, person, source_ref) {conflict}",
        ([{"is_open": 0, "created_at": stamp, **row}.get(column) for column in COLUMNS] for row in rows))


def _known(conn, source, person):
    """{source_ref: removed} of the rows we have."""
    return dict(tuple(row) for row in conn.execute(
        "SELECT source_ref, removed FROM watch_events WHERE source = ? AND person = ?", (source, person)))


def _read_items(ids, session=None):
    """{id: item} from Jellyfin; a deleted one is missing. Raises if an answer is unusable."""
    ids, out = sorted(set(ids)), {}
    for start in range(0, len(ids), ITEMS_AT_ONCE):
        data = ma.jellyfin_get("/Items", params={"ids": ",".join(ids[start:start + ITEMS_AT_ONCE]),
                                                 "fields": "ProviderIds"}, session=session)
        items = data.get("Items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise Refused("Jellyfin gave no usable list of titles")
        out.update((people.norm(item.get("Id")), item) for item in items if isinstance(item, dict))
    return out


def _json_lines(lines):
    """(objects, how many lines were unreadable)."""
    out, bad = [], 0
    for line in lines:
        if not line.strip():
            continue
        try:
            entry = json.loads(line)
        except ValueError:
            entry = None
        if isinstance(entry, dict):
            out.append(entry)
        else:
            bad += 1
    if not out:
        raise Refused("no usable line arrived")
    return out, bad


# ---- Trakt
def _trakt_person():
    ok, person = people.owner(ma)
    if not ok:
        raise Refused("it could not be found out whose Trakt account this is")
    if not person:
        raise Refused("AI_PROFILE_JELLYFIN_USER (Whose Trakt account this is) is empty")
    return _must_be_ticked(person)


def _token(conn, dry):
    if not dry:
        token = trakt_client.get_token(conn)  # the only one that renews; it tells the user what is wrong
    else:  # a renewal would write
        tokens = trakt_client.load_tokens(conn)
        token = tokens["access_token"] if tokens and trakt_client.time_left(tokens) > timedelta(0) else None
    if not token:
        raise Refused("there is no usable Trakt sign-in")
    return token


def _trakt_state(conn, person):
    """What is remembered between two looks at Trakt:
    watched_at  Trakt's own times of the last change, per group
    read_at     our last successful read of anything
    counted_at, full_at   the last comparison of the counts, the last read of everything
    apart       Trakt's count minus ours after that read, e.g. a hidden play that was deleted there
    doubt       since when Trakt sends far less than we know"""
    state = db.get_state(conn, TRAKT_KEY)
    return state if isinstance(state, dict) and state.get("person") == person else {"person": person}


def _due(stamp, now, days=1):
    """True if that many days have passed. A time ahead of us is from a clock that was wrong."""
    return not stamp or not db.iso(now - days * DAY) < stamp <= db.iso(now)


def _trakt_row(item):
    """One play from Trakt as columns, or None if it can't be read."""
    kind = item.get("type")
    title, episode = item.get("movie" if kind == "movie" else "show"), item.get("episode")
    if kind not in ("movie", "episode") or not isinstance(title, dict) \
            or (kind == "episode" and not isinstance(episode, dict)):
        return None
    when = _stamp(item.get("watched_at"))
    out = {"media_type": kind, "tmdb_id": _title_number(title.get("ids"), "tmdb"),
           "title": sys.intern(str(title.get("title") or "")) or None, "year": _number(title.get("year")),
           "time_quality": "minute"}
    if kind == "episode":
        out.update(season=_number(episode.get("season")), episode=_number(episode.get("number")),
                   episode_title=episode.get("title"))
    # A scrobble arrives when the play ends, everything else carries the start.
    out["ended_at" if item.get("action") == "scrobble" else "started_at"] = when
    return out


def _read_history(token, known, since=None):
    """({ref: new row}, all refs, is every entry readable, the count Trakt announced). Raises unless
    the list is complete: a play that is missing here counts as deleted. A page is dropped as soon as
    it is read, because the container has little memory."""
    new, seen, unreadable, announced, previous = {}, set(), 0, None, None
    for page in range(1, MAX_PAGES + 1):
        params = {"page": page, "limit": PAGE_SIZE, **({"start_at": since} if since else {})}
        batch, headers = trakt_ratings._get("/sync/history", token, params)
        if not isinstance(batch, list):
            raise Refused(f"Trakt gave no usable answer for page {page} of the history")
        if page == 1:
            announced = _number(headers.get("X-Pagination-Item-Count"))
        refs = [_number(item.get("id")) if isinstance(item, dict) else None for item in batch]
        # An address that ignores `page` sends its first page again and again.
        if not batch or refs == previous:
            break
        for ref, item in zip(refs, batch):
            if ref is None:
                unreadable += 1
                continue
            ref = str(ref)
            if ref not in known and ref not in seen:
                row = _trakt_row(item)
                if row:
                    new[ref] = row
            seen.add(ref)
        previous = refs
        if page == _number(headers.get("X-Pagination-Page-Count")):
            break
    else:
        raise Refused(f"Trakt's history did not end after {MAX_PAGES} pages")
    if announced is not None and len(seen) + unreadable < announced:
        raise Refused(f"Trakt announced {announced} plays and sent {len(seen) + unreadable}")
    if unreadable:
        log.warning(f"Viewing log: {unreadable} plays from Trakt could not be read, so none counts as deleted")
    return new, seen, not unreadable, announced


@_or_none
def sync_trakt(conn, full=False, dry=False):
    """Copy Trakt's history. Returns counts {"read", "new", "gone", "known"}, or None: it did not finish.
    The plays of the last days may be saved then all the same."""
    person = _trakt_person()
    with _work(dry):
        return _sync(conn, person, full, dry)


def _sync(conn, person, full, dry):
    now, state, token = _now(), _trakt_state(conn, person), _token(conn, dry)
    # Asked before the list: a play that comes in between is found next time.
    activity, _ = trakt_ratings._get("/sync/last_activities", token)
    if not isinstance(activity, dict) or not all(isinstance(activity.get(g), dict) for g in ("movies", "episodes")):
        raise Refused("Trakt gave no usable answer about the last changes")
    watched_at = {group: activity[group].get("watched_at") for group in ("movies", "episodes")}
    known = _known(conn, "trakt", person)
    counts = {"read": 0, "new": 0, "gone": 0}

    def ours():
        return sum(removed != 1 for removed in known.values())

    def store(new, seen, gone=()):
        """A complete list: its rows, saved at once. In a dry run it is only counted."""
        back = [ref for ref in seen if known.get(ref) == 1]
        counts.update(read=len(seen), new=counts["new"] + len(new), gone=len(gone))
        known.update({**dict.fromkeys([*new, *back], 0), **dict.fromkeys(gone, 1)})
        if dry or not (new or gone or back):
            return
        with conn:
            _insert(conn, ({**row, "person": person, "source": "trakt", "source_ref": ref}
                           for ref, row in new.items()))
            conn.executemany("UPDATE watch_events SET removed = ? WHERE source = 'trakt' AND person = ? "
                             "AND source_ref = ? AND removed = ?",
                             [(1, person, ref, 0) for ref in gone] + [(0, person, ref, 1) for ref in back])
        merge(conn, person)
        log.info(f"Viewing log: Trakt's history: {len(new)} new plays, {len(gone)} deleted there, {len(back)} back")

    newest = conn.execute("SELECT MAX(COALESCE(started_at, ended_at)) FROM watch_events WHERE source = 'trakt' "
                          "AND person = ? AND COALESCE(started_at, ended_at) <= ?", (person, db.iso(now))).fetchone()[0]
    changed = watched_at != state.get("watched_at")
    if not full and newest and changed:
        new, seen, _, _ = _read_history(token, known, (_moment(newest) - OVERLAP).strftime("%Y-%m-%dT%H:%M:%S.000Z"))
        store(new, seen)
        state["watched_at"] = watched_at

    counting = not full and (_due(state.get("counted_at"), now) or (changed and not newest))
    if counting:
        _, headers = trakt_ratings._get("/sync/history", token, {"page": 1, "limit": 1})
        count = _number(headers.get("X-Pagination-Item-Count"))
        if count is None:
            raise Refused("Trakt did not say how many plays there are")
        if count * 2 >= ours():
            state.pop("doubt", None)  # the short list was a mistake
        # Once a month in any case: a play that got another date on Trakt does not change the number.
        full = (count != ours() + state.get("apart", 0) and _due(state.get("full_at"), now)) \
            or _due(state.get("full_at"), now, 30)
        # Noted before: a list that can't be read is not tried every hour. The first copy is.
        if state.get("full_at") and not dry:
            state.update({"counted_at": db.iso(now), **({"full_at": db.iso(now)} if full else {})})
            db.set_state(conn, TRAKT_KEY, state)
    if full:
        new, seen, whole, announced = _read_history(token, known)
        if ours() and len(seen) * 2 < ours() and whole:
            since = state.get("doubt")
            if not since or since > db.iso(now):
                since = db.iso(now)
            if since > db.iso(now - DAY):
                if not dry:
                    db.set_state(conn, TRAKT_KEY, {**state, "doubt": since, "counted_at": db.iso(now),
                                                   "full_at": db.iso(now)})
                raise Refused("Trakt sent far fewer plays than are known; that counts only if it says the same "
                              "a day later")
        store(new, seen, [ref for ref, removed in known.items() if whole and removed == 0 and ref not in seen])
        if whole and seen and not dry:  # an empty list may be a mistake
            _only_one_account(conn, person)
    counts["known"] = max(0, counts["read"] - counts["new"])
    if dry:
        return counts
    state.update(watched_at=watched_at, read_at=db.iso(now))
    if counting or full:
        state["counted_at"] = db.iso(now)
    if full:
        state.pop("doubt", None)
        state.update(full_at=db.iso(now), apart=announced - ours() if announced is not None else 0)
    db.set_state(conn, TRAKT_KEY, state)  # last: a crash before this only reads the list again
    return counts


def _only_one_account(conn, person):
    """The Trakt account belongs to `person` now. What was copied for somebody else before is hidden;
    it comes back when the setting does."""
    others = [row[0] for row in conn.execute("SELECT DISTINCT person FROM watch_events WHERE source = 'trakt' "
                                             "AND removed = 0 AND person != ?", (person,))]
    if others:
        with conn:
            conn.execute("UPDATE watch_events SET removed = 1 WHERE source = 'trakt' AND removed = 0 AND person != ?",
                         (person,))
        for other in others:
            merge(conn, other)


# ---- Jellyfin's activity log
def _read_log(person):
    """This person's starts and stops, live."""
    out, start, first_total = {}, 0, None
    for _ in range(LOG_MAX_PAGES):
        data = ma.jellyfin_get("/System/ActivityLog/Entries", params={
            "startIndex": start, "limit": LOG_PAGE, "hasUserId": "true", "type": "VideoPlayback"})
        items = data.get("Items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise Refused("Jellyfin's activity log gave no usable list")
        total = _number(data.get("TotalRecordCount"))
        first_total = total if first_total is None else first_total
        start += len(items)
        # A new entry in between moves the pages, so one can come twice.
        out.update((str(entry.get("Id")), entry if people.norm(entry.get("UserId")) == person else None)
                   for entry in items if isinstance(entry, dict))
        if not items or (total is not None and start >= total):
            break
    else:
        raise Refused("Jellyfin's activity log did not end")
    if first_total is not None and len(out) < first_total:
        raise Refused("Jellyfin's activity log was not complete")
    return [entry for entry in out.values() if entry]


def _logged_title(name):
    """'<person> is playing <title> on <device>' -> the title; any other wording stays as it is."""
    match = re.match(r".*? is playing (.+) on .+$", str(name or ""), re.DOTALL)
    return match.group(1) if match else name


@_or_none
def import_jellyfin_log(conn, person, lines=None, dry=False):
    """lines: JSON lines, None = ask Jellyfin. Returns counts {"read", "plays", "new", "known",
    "longer", "deleted", "other", "unreadable"}, or None: nothing was changed."""
    person, bad = _must_be_ticked(person), 0
    if lines is not None:
        lines, bad = _json_lines(lines)
        lines = [entry for entry in lines if people.norm(entry.get("UserId")) == person]
    with _work(dry):
        entries = _read_log(person) if lines is None else lines
        known = {row["source_ref"]: row for row in _rows(
            conn, "SELECT source_ref, ended_at FROM watch_events WHERE source = 'jellyfin_log' AND person = ?",
            (person,))}

        def fresh(plays):
            return [play for play in plays if play["ref"] not in known
                    or (play["ended_at"] or "") > (known[play["ref"]]["ended_at"] or "")]

        plays = pair_log(entries)
        items = _read_items({play["item_id"] for play in fresh(plays)})
        shows = _read_items({people.norm(item.get("SeriesId")) for item in items.values()} - {""})
        runtimes = {item_id: _minutes(item.get("RunTimeTicks")) for item_id, item in items.items()}
        rows, deleted, other = [], 0, 0
        for play in fresh(pair_log(entries, runtimes)):
            item = items.get(play["item_id"])
            if item and item.get("Type") not in ("Movie", "Episode"):
                other += 1  # a trailer
                continue
            deleted += item is None
            rows.append({**(_facts(item, shows) if item else {"title": _logged_title(play["name"])}),
                         "person": person, "source": "jellyfin_log", "source_ref": play["ref"],
                         "item_id": play["item_id"], "started_at": play["started_at"], "ended_at": play["ended_at"],
                         "minutes": play["minutes"], "time_quality": "exact"})
        new = sum(row["source_ref"] not in known for row in rows)
        if rows and not dry:
            with conn:
                # Known already: the play was still going on, or went on, after the last import.
                _insert(conn, rows, "DO UPDATE SET ended_at = excluded.ended_at, minutes = excluded.minutes")
            merge(conn, person)
        return {"read": len(entries), "plays": len(plays), "new": new, "known": len(plays) - len(rows) - other,
                "longer": len(rows) - new, "deleted": deleted, "other": other, "unreadable": bad}


# ---- Jellystat
def _jellystat_row(entry):
    end, seconds = _moment(entry.get("end")), entry.get("seconds")
    try:
        start = end - timedelta(seconds=max(0.0, float(seconds)))
    except (TypeError, ValueError, OverflowError):
        return None
    if entry.get("id") in (None, ""):
        return None
    show = entry.get("series") or entry.get("series_item")
    return {"source_ref": str(entry["id"]), "media_type": "episode" if show else "movie",
            "season": _number(entry.get("s")) if show else None, "episode": _number(entry.get("e")) if show else None,
            "title": entry.get("series") if show else entry.get("name"),
            "episode_title": entry.get("name") if show else None, "year": _number(entry.get("year")),
            "item_id": people.norm(entry.get("item")) or None,
            "series_item_id": people.norm(entry.get("series_item")) or None,
            "started_at": db.iso(start), "ended_at": db.iso(end), "minutes": max(0.0, float(seconds)) / 60,
            "time_quality": "exact", "app": entry.get("client"), "device": entry.get("device")}


@_or_none
def import_jellystat(conn, person, lines, dry=False):
    """lines: JSON lines of Jellystat's table. Returns counts {"read", "new", "known", "others",
    "unreadable"}, or None: nothing was changed."""
    person = _must_be_ticked(person)
    entries, bad = _json_lines(lines)
    rows, others = {}, 0
    for entry in entries:
        if people.norm(entry.get("user")) != person:
            others += 1
            continue
        row = _jellystat_row(entry)
        if row:
            rows[row["source_ref"]] = {**row, "person": person, "source": "jellystat"}
        else:
            bad += 1
    with _work(dry):
        known = _known(conn, "jellystat", person)
        new = [row for ref, row in rows.items() if ref not in known]
        if new and not dry:
            with conn:
                _insert(conn, new)
            merge(conn, person)
        return {"read": len(entries) + bad, "new": len(new), "known": len(rows) - len(new), "others": others,
                "unreadable": bad}


# ---- corrections
def _corrections(path):
    """[(where the wrong row is, [plays as columns])] from the file. All of it must be readable."""
    if not os.path.isabs(path):
        path = os.path.join(os.path.dirname(db.path()) or ".", path)
    try:
        with open(path, encoding="utf-8") as f:
            entries = json.load(f)
    except OSError as e:
        raise Refused(f"the file could not be read ({e.strerror or type(e).__name__})") from None
    except ValueError:
        raise Refused("the file is not valid JSON") from None
    out = []
    if not isinstance(entries, list):
        raise Refused("the file must hold a list")
    for number, entry in enumerate(entries, 1):
        try:
            wrong, plays, used = entry["wrong"], [], {}  # per entry: two wrong marks can name one real play
            kind, tmdb_id = wrong["media_type"], int(wrong["tmdb_id"])
            season, episode = (int(wrong["season"]), int(wrong["episode"])) if kind == "episode" else (None, None)
            minute = _stamp(wrong["minute"])[:16]
            if kind not in ("movie", "episode") or not isinstance(wrong["source"], str) or not tmdb_id:
                raise ValueError
            for play in entry["plays"]:
                minutes = None if play.get("minutes") is None else float(play["minutes"])
                if play.get("day"):
                    # Noon UTC is the same date nearly everywhere.
                    start, end, quality = _moment(f"{date.fromisoformat(play['day'])}T12:00:00Z"), None, "day"
                else:
                    start, quality = _moment(play["started_at"]), "minute"
                    end = start + timedelta(minutes=minutes) if minutes is not None else None
                key = (kind, tmdb_id, season, episode, db.iso(start), quality)
                used[key] = used.get(key, 0) + 1  # twice on one day is possible
                plays.append({"media_type": kind, "tmdb_id": tmdb_id, "season": season, "episode": episode,
                              "started_at": db.iso(start), "ended_at": db.iso(end) if end else None,
                              "minutes": minutes, "time_quality": quality, "source": "correction",
                              "source_ref": hashlib.sha256(json.dumps([*key, used[key]]).encode()).hexdigest()[:32]})
        except (AttributeError, KeyError, OverflowError, TypeError, ValueError):
            raise Refused(f"entry {number} of the file can not be used") from None
        out.append(((wrong["source"], kind, tmdb_id, season, episode, minute), plays))
    return out


@_or_none
def import_corrections(conn, person, path, dry=False):
    """Hide wrong rows and add the real plays. Returns counts {"read", "hidden", "not_found", "new",
    "known"}, or None: nothing was changed. "not_found": wrong rows that are not in the table.
    Without a person it is the one behind Trakt, where the wrong marks come from."""
    person, entries = _must_be_ticked(person) if person else _trakt_person(), _corrections(path)
    with _work(dry):
        known, hide, missing, rows = _known(conn, "correction", person), {}, 0, {}
        for (source, *title, minute), plays in entries:
            wrong = _rows(conn, "SELECT id, removed, title, episode_title, year, runtime_min FROM watch_events "
                                "WHERE person = ? AND source = ? AND media_type = ? AND tmdb_id = ? AND season IS ? "
                                "AND episode IS ? AND SUBSTR(COALESCE(started_at, ended_at), 1, 16) = ?",
                          (person, source, *title, minute))
            missing += not wrong
            hide.update((row["id"], row["removed"]) for row in wrong)
            names = {key: wrong[0][key] for key in ("title", "episode_title", "year", "runtime_min")} if wrong else {}
            for play in plays:  # two wrong marks can name one real play: what either of them knows stays
                row = rows.setdefault(play["source_ref"], {**names, "person": person})
                row.update({key: value for key, value in {**names, **play}.items()
                            if value is not None or key not in row})
        hidden = [row_id for row_id, removed in hide.items() if removed != 2]
        new = sum(ref not in known for ref in rows)
        if not dry:
            with conn:
                conn.executemany("UPDATE watch_events SET removed = 2 WHERE id = ?", [(row_id,) for row_id in hidden])
                _insert(conn, rows.values(), "DO UPDATE SET minutes = excluded.minutes, ended_at = excluded.ended_at")
            merge(conn, person)
        return {"read": len(entries), "hidden": len(hidden), "not_found": missing, "new": new,
                "known": len(rows) - new}


# ============================================================
# WHICH TITLE IT IS
# ============================================================
def identify(conn, session=None):
    """Look up the title numbers of rows that have none. Returns how many were found."""
    found = 0
    try:
        found = _identify_by_item(conn, session)
    except (Refused, requests.exceptions.RequestException) as e:
        log.warning(f"Viewing log: Jellyfin could not be asked for title numbers ({_fault(e)}); trying again later")
    found += _identify_by_name(conn)
    if found:
        log.info(f"Viewing log: found the title number of {found} plays")
    return found


def _identify_by_item(conn, session):
    now, found, asks = _now(), 0, {}
    for row in _rows(conn, "SELECT id, item_id, series_item_id FROM watch_events WHERE tmdb_id IS NULL "
                           "AND COALESCE(series_item_id, item_id) IS NOT NULL "
                           "AND (looked_up_at IS NULL OR looked_up_at <= ? OR looked_up_at > ?)",
                     (db.iso(now - LOOK_UP_EVERY), db.iso(now))):
        asks.setdefault(row["series_item_id"] or row["item_id"], []).append(row["id"])
    ids = sorted(asks)
    for start in range(0, len(ids), ITEMS_AT_ONCE):  # each batch is saved: the time may run out
        batch = ids[start:start + ITEMS_AT_ONCE]
        items = _read_items(batch, session)
        shows = _read_items({people.norm(item.get("SeriesId")) for item in items.values()} - {""} - set(items), session)
        changes = []
        for item_id in batch:
            item, facts = items.get(item_id) or {}, {}
            if item.get("Type") in ("Movie", "Episode"):
                facts = _facts(item, {**items, **shows})
            elif item.get("Type") == "Series":
                facts = {"media_type": "episode", "tmdb_id": _title_number(item.get("ProviderIds"), "Tmdb"),
                         "title": item.get("Name"), "year": _number(item.get("ProductionYear"))}
            found += len(asks[item_id]) if facts.get("tmdb_id") else 0
            changes += [(row_id, facts) for row_id in asks[item_id]]
        with conn:
            conn.executemany("UPDATE watch_events SET looked_up_at = ? WHERE id = ?",
                             [(db.iso(now), row_id) for row_id, _ in changes])
            _improve(conn, changes)
    return found


def _improve(conn, changes):
    """Fill in what was found out: [(row id, columns)]. The caller commits."""
    for row_id, facts in changes:
        facts = {column: value for column, value in facts.items() if value is not None}
        if facts:
            conn.execute(f"UPDATE watch_events SET {', '.join(f'{column} = ?' for column in facts)} "
                         "WHERE id = ? AND tmdb_id IS NULL", (*facts.values(), row_id))


def _identify_by_name(conn):
    rows = _rows(conn, "SELECT id, media_type, title, year FROM watch_events WHERE tmdb_id IS NULL "
                       "AND title IS NOT NULL")
    if not rows:
        return 0
    films, shows, episodes = {}, {}, {}  # plain name -> what has it
    for known in _rows(conn, "SELECT DISTINCT media_type, tmdb_id, title, year FROM watch_events "
                             "WHERE tmdb_id IS NOT NULL AND title IS NOT NULL"):
        if known["media_type"] == "movie":
            films.setdefault(_plain(known["title"]), set()).add((known["tmdb_id"], known["year"]))
        else:
            shows.setdefault(_plain(known["title"]), set()).add(known["tmdb_id"])
    if any(row["media_type"] is None for row in rows):  # only Jellyfin's own line: "Example Show - Example Episode"
        for known in _rows(conn, "SELECT DISTINCT tmdb_id, season, episode, title, episode_title FROM watch_events "
                                 "WHERE media_type = 'episode' AND tmdb_id IS NOT NULL AND title IS NOT NULL "
                                 "AND episode_title IS NOT NULL AND season IS NOT NULL AND episode IS NOT NULL"):
            if re.fullmatch(r"\w+ \d+", _plain(known["episode_title"])):
                continue  # "Episode 1" is in every season
            # The same episode can be spelled in two ways; the number says whether it is one.
            episodes.setdefault(_plain(f"{known['title']} - {known['episode_title']}"), {})[
                (known["tmdb_id"], known["season"], known["episode"])] = (known["title"], known["episode_title"])
    changes = []
    for row in rows:
        name, kind, fits = _plain(row["title"]), row["media_type"], []
        if not name:
            continue
        if kind in ("movie", None):
            fits += [{"media_type": "movie", "tmdb_id": number} for number in
                     {number for number, year in films.get(name, ()) if not year or not row["year"]
                      or year == row["year"]}]
        if kind == "episode":
            fits += [{"tmdb_id": number} for number in shows.get(name, ())]
        elif kind is None:
            fits += [{"media_type": "episode", "tmdb_id": number, "season": season, "episode": episode,
                      "title": title, "episode_title": episode_title}
                     for (number, season, episode), (title, episode_title) in episodes.get(name, {}).items()]
        if len(fits) == 1:  # two titles with one name: nobody knows which
            changes.append((row["id"], fits[0]))
    if changes:
        with conn:
            _improve(conn, changes)
    return len(changes)


# ============================================================
# DUPLICATES
# ============================================================
def _changes(conn, person, zone):
    """[(time_quality, dup_of, id)] of the rows of one person that merged() sees in another way."""
    rows = _rows(conn, "SELECT id, source, source_ref, media_type, tmdb_id, season, episode, title, item_id, "
                       "started_at, ended_at, time_quality, minutes, runtime_min, is_open, last_seen_at, "
                       "removed, dup_of FROM watch_events WHERE person = ?", (person,))
    now = merged(rows, zone)
    return [(*now[row["id"]], row["id"]) for row in rows if now[row["id"]] != (row["time_quality"], row["dup_of"])]


def _people_in_table(conn):
    return [row[0] for row in conn.execute("SELECT DISTINCT person FROM watch_events ORDER BY person")]


def merge(conn, person=None):
    """Work out bulk rows and duplicates anew, for one person or everybody. Returns how many rows changed."""
    changed, zone = 0, _zone()
    with _work(dry=False):
        if conn.in_transaction:
            conn.commit()
        for one in [people.norm(person)] if person else _people_in_table(conn):
            conn.execute("BEGIN IMMEDIATE")  # nobody changes a row between the reading and the writing
            try:
                changes = _changes(conn, one, zone)
                conn.executemany("UPDATE watch_events SET time_quality = ?, dup_of = ? WHERE id = ?", changes)
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            changed += len(changes)
    return changed


def upkeep(conn):
    """Housekeeping, every hour: Trakt, title numbers, merge."""
    ticked = recorded()
    if not ticked:
        return "not due"
    with _alone(wait=0) as mine:
        if not mine:  # an import by hand does the same work
            return "not due"
        ok, person = people.owner(ma)
        if ok and person in ticked and trakt_client.client_id():
            ok = sync_trakt(conn) is not None
        identify(conn)
        merge(conn)
    return "ok" if ok else "failed"


# ============================================================
# FOR THE PAGE
# ============================================================
def summary(conn):
    """{"playing_now": n, "people": {id: {"plays", "last_play"}}, "trakt": {...} | None}. Asks nobody.
    A marked list is no play; "bulk" says how much of Trakt's history is one."""
    playing = conn.execute("SELECT COUNT(*) FROM watch_events WHERE is_open = 1 AND last_seen_at >= ?",
                           (db.iso(_now() - LOST),)).fetchone()[0]
    plays = {person: {"plays": count, "last_play": last} for person, count, last in conn.execute(
        "SELECT person, COUNT(*), MAX(played_at) FROM watch_plays WHERE time_quality <> 'bulk' GROUP BY person")}
    state = db.get_state(conn, TRAKT_KEY)
    state = state if isinstance(state, dict) else {}
    person, trakt = state.get("person"), None
    if person:
        count, bulk = conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(time_quality = 'bulk'), 0) FROM watch_events WHERE source = 'trakt' "
            "AND person = ? AND removed <> 1", (person,)).fetchone()
        first, last = conn.execute(
            "SELECT MIN(COALESCE(started_at, ended_at)), MAX(COALESCE(started_at, ended_at)) FROM watch_events "
            "WHERE source = 'trakt' AND person = ? AND removed <> 1 AND COALESCE(started_at, ended_at) >= '1971'",
            (person,)).fetchone()
        trakt = {"person": person, "plays": count, "bulk": bulk, "from": first, "to": last,
                 "read_at": state.get("read_at")}
    return {"playing_now": playing, "people": plays, "trakt": trakt}


# ============================================================
# COMMANDS
# ============================================================
USAGE = """Usage: python viewing_log.py status                              # rows per person, source and month
       python viewing_log.py import trakt [--dry-run]            # Trakt's whole history
       python viewing_log.py import jellyfin-log <person> [-]    # Jellyfin's activity log, or JSON lines on stdin
       python viewing_log.py import jellystat <person> -         # JSON lines on stdin
       python viewing_log.py import corrections <file>           # a JSON file in the data folder
       python viewing_log.py merge                               # look for duplicates again
       python viewing_log.py erase --person <id>                 # delete everything of one person
<person> is the ID of a Jellyfin account with a tick in HISTORY_USERS. With --dry-run nothing is written."""


def _say(**line):
    """One JSON line, the way webui/jobs.py reads it."""
    print(json.dumps(line, ensure_ascii=False), flush=True)


def _stdin():
    return getattr(sys.stdin, "buffer", sys.stdin)


def _importer(args):
    """What `import <args>` asks for, as fn(conn, dry), or None if it is not a valid command."""
    source, rest = (args[0], args[1:]) if args else (None, [])
    if source == "trakt" and not rest:
        return lambda conn, dry: sync_trakt(conn, full=True, dry=dry)
    if source == "jellyfin-log" and rest and rest[0] != "-" and rest[1:] in ([], ["-"]):
        return lambda conn, dry: import_jellyfin_log(conn, rest[0], _stdin() if rest[1:] else None, dry=dry)
    if source == "jellystat" and len(rest) == 2 and rest[0] != "-" and rest[1] == "-":
        return lambda conn, dry: import_jellystat(conn, rest[0], _stdin(), dry=dry)
    if source == "corrections" and len(rest) == 1:
        return lambda conn, dry: import_corrections(conn, None, rest[0], dry=dry)
    return None


def _cmd_import(conn, source, fn, dry):
    """Run one import; its counts go to stdout and into job_runs."""
    run_id = None if dry else db.job_start(conn, f"import-{source}")
    counts, reason = None, None
    try:
        counts = fn(conn, dry)
        if counts is None:
            reason = _state["why"]
    except Exception as e:
        log.error(f"Viewing log: the import failed: {redact(traceback.format_exc())}")
        counts, reason = None, f"it broke off ({type(e).__name__})"
    if counts is not None and not dry:
        try:
            counts["identified"] = identify(conn)
            merge(conn)
        except Exception as e:  # the plays are stored; the hourly step does the rest
            log.warning(f"Viewing log: the plays are stored, but not all of them are sorted in yet ({type(e).__name__})")
    if run_id is not None:
        db.job_end(conn, run_id, counts is not None, **(counts or {"reason": reason}))
    if counts is None:
        _say(error=f"The import did not finish: {reason}. It is safe to run it again.")
        return 1
    _say(result=counts)
    return 0


def _cmd_status(conn):
    ticked = recorded()
    for person in sorted(ticked | set(_people_in_table(conn))):
        rows, plays = (conn.execute(f"SELECT COUNT(*) FROM {table} WHERE person = ?", (person,)).fetchone()[0]
                       for table in ("watch_events", "watch_plays"))
        print(f"{person} ({'recorded' if person in ticked else 'not recorded'}): {rows} rows, {plays} plays")
        for source, month, count, shown in conn.execute(
                "SELECT source, COALESCE(SUBSTR(COALESCE(started_at, ended_at), 1, 7), 'no date'), COUNT(*), "
                "SUM(dup_of IS NULL AND removed = 0) FROM watch_events WHERE person = ? GROUP BY 1, 2 ORDER BY 1, 2",
                (person,)):
            print(f"  {source:<13} {month:<8} {count:>6} rows {shown:>6} shown")
    if not ticked:
        print("Nobody is recorded: HISTORY_USERS holds no ID of a person.")
    return 0


def _cmd_merge(conn, dry):
    if dry:
        zone = _zone()
        changed = sum(len(_changes(conn, person, zone)) for person in _people_in_table(conn))
    else:
        changed = merge(conn)
    print(f"{changed} rows {'would change' if dry else 'changed'}.")
    return 0


def _cmd_erase(conn, person, dry):
    person = people.norm(person)
    count = conn.execute("SELECT COUNT(*) FROM watch_events WHERE person = ?", (person,)).fetchone()[0]
    if dry or not count:
        print(f"{count} rows would be deleted." if count else "There are no rows of this person.")
        return 0
    try:
        typed = input(f"{count} rows will be deleted for good. Type the ID again to go on: ")
    except EOFError:
        typed = ""
    if people.norm(typed) != person:
        print("Nothing was deleted: the ID was not typed. In a container this needs `docker exec -it`.")
        return 1
    with _work(dry=False):
        with conn:
            count = conn.execute("DELETE FROM watch_events WHERE person = ?", (person,)).rowcount
        if (db.get_state(conn, TRAKT_KEY) or {}).get("person") == person:
            db.del_state(conn, TRAKT_KEY)
    print(f"{count} rows deleted.")
    if person in recorded():
        print("This person still has a tick in HISTORY_USERS, so the log fills again. Take the tick off to stop it.")
    return 0


def main(argv):
    os.umask(0o007)
    dry, args = "--dry-run" in argv[1:], [a for a in argv[1:] if a != "--dry-run"]
    command, rest = (args[0], args[1:]) if args else ("help", [])
    importer = _importer(rest) if command == "import" else None
    good = importer or (command in ("status", "merge") and not rest) or (
        command == "erase" and len(rest) == 2 and rest[0] == "--person" and people.norm(rest[1]))
    if not good:
        print(USAGE)
        return 0 if command in ("help", "--help", "-h") else 2
    try:
        conn = db.connect()
    except Exception as e:
        _say(error=f"The database can not be used ({type(e).__name__}).")
        return 1
    try:
        if importer:
            return _cmd_import(conn, rest[0], importer, dry)
        if command == "status":
            return _cmd_status(conn)
        return _cmd_merge(conn, dry) if command == "merge" else _cmd_erase(conn, rest[1], dry)
    except Refused as e:
        print(f"Nothing was changed: {e}.")
        return 1
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
