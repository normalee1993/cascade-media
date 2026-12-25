#!/usr/bin/env python3
"""Stars and hearts decide what stays (v1.14.0).

Reads the hearts in Jellyfin, the `favorites` tags written by hand and the stars
in `trakt_ratings`, comes to one verdict per title, and writes it as tags to
Radarr and Sonarr. A cleanup tool (Maintainerr) reads the tags. This module
never deletes media.

favorites.py keeps its own job (a new heart protects and upgrades); this module
uses its functions and favorites.py never imports this one.

Runs as a step of the 45-second loop in the scheduler, after `favorites`.
Everything it knows is in `keep_signals` and `keep_titles`; it survives a crash
at any point, because what it is about to do is stored first.

Rules that hold everywhere in here:
  - What could not be read is unknown, never "gone". While one Jellyfin account can't
    be read nothing is released, while Radarr or Sonarr can't be read its titles stay
    as they are, and while Seerr can't be read nothing leaves early. Keeping goes on.
  - Protection is written first: all new kept titles before anything is released,
    and the tag that keeps before the tag that lets go comes off.
  - A heart or tag we take off is stored as `removing` before the request, so it
    is never read as something a person did.

Usage: python keep.py status | preview | old-stars | confirm | undo
"""

import logging
import os
import re
import sqlite3
import sys
import time
import types
from datetime import datetime, timedelta, timezone

import alerts
import db
import favorites
import maintainerr
import media_automation as ma
import people
import settings
import trakt_ratings
from security_utils import redact, safe_log

log = logging.getLogger("keep")

LEAVE_TAG = "leave-early"

LOCK = "keep"                          # one pass or command at a time, across processes
LOOK_AGAIN_SECONDS = 15 * 60           # library lists, titles that are missing, film profiles
CONFIRM_GONE = timedelta(minutes=10)   # between the two looks that end a heart
GONE_TOGETHER = timedelta(hours=1)
LEAVING_LIMIT = 10                     # titles that may lose their place in 24 hours
MOVES_LIMIT = 10                       # films that may change their profile in one pass
SEARCHES_PER_PASS = 10
NO_REMUX_FILES = 20                    # that many films with a file and no Remux: Radarr's answer looks wrong
RULES_EVERY = timedelta(minutes=10)
STILL_THERE = timedelta(minutes=30)
RETRY_SECONDS = (0, 0, 60, 300, 900)   # after 0, 1, 2 ... failures of one title
TOOL_RETRY_SECONDS = (0, 60, 120, 300, 600)  # the same for the cleanup tool
ALERT_AFTER = 3                        # failures of one title

# keep_titles.held
HELD_LEAVING = "leaving"
HELD_HEARTS = "hearts"

# app_state
ACCOUNTS_KEY = "keep:accounts"         # accounts whose hearts were read at least once
CHILDREN_KEY = "keep:episode-hearts"   # {"account|tvdb id": [hearted seasons and episodes]}
MOVING_KEY = "keep:moving"             # films sent to the better profile, search not confirmed yet
CONFIRMED_KEY = "keep:confirmed"       # {"at": time, "titles": [...], "films": [...]}
HEARTS_KEY = "keep:hearts-held"        # [[kind, id, "heart", account]]
PROFILES_KEY = "keep:profiles-held"    # {"why": ..., "films": [[tmdb id, title, "to" | "from"]]}
PREVIEW_KEY = "keep:preview"
TAG_KEY = "keep:tag"                   # the names FAVORITES_TAG had, see _tag_names()
WANTED_KEY = "keep:rules-wanted"       # {"movie": time, "show": time}
RAN_KEY = "keep:rules-ran"
HEARTS_JOB_KEY = "keep:hearts-job"     # what the hearts job had done when we last looked
MISSING_KEY = "keep:not-there"         # [[kind, id]] of decided titles that left Radarr or Sonarr, for the page

APPS = {"movie": ("radarr", "movie", "tmdbId"), "show": ("sonarr", "series", "tvdbId")}
OLD_KIND = {"movie": "movie", "show": "series"}  # favorite_items is older

WHY = {"heart": "own heart", "heart-other": "someone's heart", "tag": "tag written by hand",
       "star": "enough stars", "low-star": "too few stars", "": "no heart or star left",
       "released": "tag was taken off by hand", "undone": "the tag was taken off again"}

# Per process. Only the loop thread or the command touches it.
_state = {}


def reset_state():
    """Forget all per-process caches (tests, commands)."""
    _state.clear()
    _state.update(last_check=None,   # monotonic time of the last pass
                  library={},        # "movie"/"show" -> (monotonic time, {id: title})
                  absent=set(),      # titles with a heart or star that those lists do not have
                  tool={},           # "movie"/"show" -> (failures, monotonic time to try again)
                  looked={},         # signal -> monotonic time Jellyfin was asked about it
                  held=set(),        # hearts the brake held in the last pass
                  shown=set(),       # what the last dry run came to
                  retry={},          # key -> monotonic time before which we don't try again
                  rename_failures=0,
                  profiles_at=None)


reset_state()


# ============================================================
# SMALL THINGS
# ============================================================
def _now():
    return datetime.now(timezone.utc)


def _moment(text):
    """A stored or received time as datetime in UTC, None if it is not one."""
    try:
        moment = datetime.fromisoformat(str(text))
        return (moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def _name(title):
    return safe_log(title["title"] if isinstance(title, dict) else title or "?")


def _set_state(conn, key, value):
    """Store a fact only if it is a new one: this runs every 45 seconds."""
    if db.get_state(conn, key) != value:
        db.set_state(conn, key, value)


def mode():
    """'off', 'dry-run' or 'on'. 'on' counts as 'dry-run' while DRY_RUN or
    FAVORITES_DRY_RUN is set, because the same titles are changed."""
    chosen = settings.value("KEEP_MODE")
    return "dry-run" if chosen == "on" and favorites.is_dry_run() else chosen


def _setting_problem():
    """Why KEEP_MODE or KEEP_STAR_THRESHOLD can't be read, or None. Their default is
    "off", and that would release every title a star keeps."""
    for key in ("KEEP_MODE", "KEEP_STAR_THRESHOLD"):
        problem = settings.problem(key)
        if problem:
            return f"{key} can't be read ({problem})"
    return None


def _threshold():
    text = str(settings.value("KEEP_STAR_THRESHOLD"))
    return int(text) if text.isdigit() else None


def _tag_names(conn):
    """{"name": FAVORITES_TAG, "old": every name it had before, "movie" and "show": the
    names that kept titles there may still carry instead}. A second new name before
    the first one was written everywhere is just one more of those."""
    name, parts = favorites.FAVORITES_TAG, ("old", *APPS)
    names = db.get_state(conn, TAG_KEY) or {"name": name, **dict.fromkeys(parts, [])}
    if names["name"] == name:
        return names
    return {"name": name, **{part: sorted({*names[part], names["name"]} - {name}) for part in parts}}


def _note_name(conn, chosen):
    """Store a new name of FAVORITES_TAG at once, whatever this pass may do and
    however it ends: a name we never knew would look like no tag at all later."""
    if (chosen != "off" or db.get_state(conn, TAG_KEY)) and not _tag_problem():
        _set_state(conn, TAG_KEY, _tag_names(conn))


def _tag_problem():
    """Why nothing can be done with the configured tag, or None."""
    if not favorites._TAG_RE.match(favorites.FAVORITES_TAG):
        return f"FAVORITES_TAG='{favorites.FAVORITES_TAG}' is not a valid tag (use a-z, 0-9 and '-')"
    if favorites.FAVORITES_TAG == LEAVE_TAG:
        return f"FAVORITES_TAG must not be '{LEAVE_TAG}': that tag lets a title go"
    if people.tag_number(favorites.FAVORITES_TAG) is not None:
        return (f"FAVORITES_TAG='{favorites.FAVORITES_TAG}' looks like a request tag of Seerr (a number and a dash "
                f"first): nobody could tell any more who asked for a title")
    return None


# ============================================================
# THE DECISION
# ============================================================
def verdict(hearts, tag_since, star, threshold, owner):
    """The decision for one title. Pure.

    hearts: {account: since} of the hearts that are on; tag_since: when a
    hand-written tag was first seen, or None; star: (rating, rated_at) or None;
    threshold: 1-10 or None (stars give no signal); owner: account of the
    star-giver or None. Times are ISO texts in UTC.
    Returns (verdict, reason, since): 'keep', 'let_go' or 'none'; reason is one
    of 'heart', 'heart-other', 'tag', 'star', 'low-star', ''."""
    first, last = datetime.min.replace(tzinfo=timezone.utc), datetime.max.replace(tzinfo=timezone.utc)

    def when(text, unknown=last):
        return _moment(text) or unknown

    others = [since for account, since in hearts.items() if account != owner]
    if others:
        return "keep", "heart-other", max(others, key=when)
    keeping, low = [], None
    if owner in hearts:
        keeping.append(("heart", hearts[owner]))
    if tag_since is not None:
        keeping.append(("tag", tag_since))
    if star is not None and threshold is not None:
        rating, rated_at = star
        if rating >= threshold:
            keeping.append(("star", rated_at))
        else:
            low = rated_at
    newest = max(keeping, key=lambda signal: when(signal[1]), default=None)
    # Equal times keep, and a low star without a readable time loses to everything.
    if low is not None and (newest is None or when(low, first) > when(newest[1])):
        return "let_go", "low-star", low
    return ("keep", *newest) if newest else ("none", "", None)


def _request_numbers(tag_labels):
    """The numbers of the people who asked for a title, None if it carries a tag we
    don't know. Pure."""
    numbers = set()
    for label in tag_labels:
        label = str(label).strip().lower()
        if label in (favorites.FAVORITES_TAG, LEAVE_TAG):
            continue
        number = people.tag_number(label)
        if number is None:
            return None
        numbers.add(number)
    return numbers


def may_leave_early(tag_labels, container_number, owner_number):
    """True if every request tag belongs to the container or the star-giver and
    there is at least one. Any tag we don't know: False. Pure."""
    numbers = _request_numbers(tag_labels)
    return bool(numbers) and numbers <= {n for n in (container_number, owner_number) if n is not None}


# ============================================================
# ONE PASS: WHAT IT KNOWS
# ============================================================
class _Pass:
    """Everything one pass has read, so that all of it judges the same picture."""

    def __init__(self, conn, summary, dry, session=None, stop_event=None, force=False):
        self.conn, self.summary, self.dry, self.session = conn, summary, dry, session
        self.stop_event, self.force = stop_event, force
        self.now = _now()
        self.stamp = db.iso(self.now)
        self.threshold = _threshold()
        self.signals = {}       # (kind, id, source, account) -> {"state", "since", "gone_since", "seen_at"}
        self.rows = {}          # (kind, id) -> row of keep_titles
        self.handled = {}       # (kind, id) -> Radarr/Sonarr id in favorite_items
        self.handled_at = {}    # (kind, id) -> when, as datetime
        self.retagged = set()   # (kind, id) whose ledger row says 'tagged'
        self.found = set()      # (kind, id) that had the tag before their heart was handled
        self.writing = set()    # (kind, id) whose tag the hearts job was writing a moment ago
        self.names = _tag_names(conn)
        self.bare = 0           # titles that still need the new name of the tag
        self.accounts = {}      # stored form of a user id -> the form in the settings
        self.hearts = {}        # account -> what _read_account() found, None = unreadable
        self.library = {}       # kind -> {id: title}, None = unreadable
        self.cached = False     # a list in `library` is from an earlier pass
        self.items = {}         # account -> {(kind, id): [(item id, is favorite)]}
        self.held_hearts = set()
        self.stars, self.old_stars = {}, None
        self.owner_ok, self.owner = False, None
        self.refs = {"from": None, "to": None}
        self.refs_unread = False
        self.moving = set(db.get_state(conn, MOVING_KEY) or [])
        self.confirmed = db.get_state(conn, CONFIRMED_KEY) or {}
        if not _elapsed(self, self.confirmed.get("at"), timedelta(0)) or \
                _elapsed(self, self.confirmed.get("at"), timedelta(hours=24)):
            self.confirmed = {}  # a yes is about now, not about whatever is held next month

    @property
    def hearts_complete(self):
        return all(read is not None for read in self.hearts.values())

    def nameless(self, kind, title):
        """True if somebody's heart may be on this title and we could not tell: Jellyfin
        has no number for a hearted title of that name, or for the show of an episode."""
        reads = [read for read in self.hearts.values() if read is not None]
        return (kind == "show" and any(not read["sure"] for read in reads)) or any(
            (kind, _plain(title["title"])) in read["nameless"] for read in reads)

    def there(self, key):
        """Is the title in Radarr or Sonarr? None = unknown: the list could not be read,
        or it is empty, which is more likely a fault than the truth."""
        titles = self.library.get(key[0])
        return key[1] in titles if titles else None

    def stopping(self):
        return self.stop_event is not None and self.stop_event.is_set()


_ROW = ("media_type", "ext_id", "arr_id", "title", "verdict", "reason", "kept_since", "decided_at",
        "applied_at", "tag_owner", "held", "check_after", "attempts", "last_error")


def _load(p):
    """The stored part of the picture."""
    p.signals = {(kind, int(ext), source, account):
                 {"state": state, "since": since, "gone_since": gone, "seen_at": seen}
                 for kind, ext, source, account, state, since, gone, seen in p.conn.execute(
                     "SELECT media_type, ext_id, source, account, state, since, gone_since, seen_at FROM keep_signals")}
    p.rows = {(row[0], int(row[1])): dict(zip(_ROW, row))
              for row in p.conn.execute(f"SELECT {', '.join(_ROW)} FROM keep_titles")}
    kinds = {old: kind for kind, old in OLD_KIND.items()}
    p.found = {(kinds[old], int(ext)) for old, ext in favorites.found_tags(p.conn) if old in kinds}
    p.writing = {(kinds[old], ext) for old, ext in favorites.writing_tags(p.conn) if old in kinds}
    for old, ext, arr_id, at, action in favorites._query(
            p.conn, "SELECT media_type, ext_id, arr_id, processed_at, action FROM favorite_items"):
        if old in kinds:
            if action == "tagged":
                p.retagged.add((kinds[old], int(ext)))
            p.handled[(kinds[old], int(ext))] = arr_id
            p.handled_at[(kinds[old], int(ext))] = _moment(at)
    p.stars = trakt_ratings.hand_stars(p.conn)


def _save_signals(p, changed):
    """Write the named signals in one step."""
    if not changed:
        return
    with p.conn:
        p.conn.executemany(
            "INSERT OR REPLACE INTO keep_signals "
            "(media_type, ext_id, source, account, state, since, gone_since, seen_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [(*key, s["state"], s["since"], s["gone_since"], s["seen_at"]) for key, s in
             ((key, p.signals[key]) for key in sorted(changed))])


def _first_seen(p, key, since=None):
    """Since when a new signal counts: now, and never older than a star we already
    know, even if the clock of this machine is behind."""
    star = _moment((p.stars.get(key[:2]) or (0, None))[1])
    return since or db.iso(max(p.now, star) if star else p.now)


def _elapsed(p, since, wait):
    """True if `wait` has passed since the stored time."""
    moment = _moment(since)
    return moment is not None and p.now - moment >= wait


# ============================================================
# HEARTS
# ============================================================
def _whole_list(answer):
    """The items of a Jellyfin answer, None if it is not a complete list."""
    items = answer.get("Items") if isinstance(answer, dict) else None
    if not isinstance(items, list):
        return None
    total = answer.get("TotalRecordCount")
    return None if isinstance(total, int) and total > len(items) else items


def _key_of(item):
    """(kind, id) of a Jellyfin film or show, None without a usable id."""
    kind, name = {"Movie": ("movie", "Tmdb"), "Series": ("show", "Tvdb")}.get(item.get("Type"), (None, None))
    ext = favorites._as_int((item.get("ProviderIds") or {}).get(name)) if kind else None
    return (kind, ext) if ext else None


def _plain(title):
    """A title without case, punctuation and year, to compare names of two services."""
    return re.sub(r"[\W_]+", "", re.sub(r"\s*\(\d{4}\)\s*$", "", str(title or "")).casefold())


def _read_account(p, user_id):
    """The hearts of one account: {"on": {(kind, id): [item ids]}, "children":
    {tvdb id: [hearted seasons and episodes]}, "nameless": {(kind, plain title):
    title}, "sure": bool}, or None.
    "nameless": hearted titles for which Jellyfin has no TMDB or TVDB number.
    "sure" is False if a hearted episode belongs to a show we could not find: then
    nobody can say which hearts are missing."""
    try:
        items = _whole_list(ma.jellyfin_get("/Items", params={
            "userId": user_id, "Recursive": "true", "IsFavorite": "true",
            "IncludeItemTypes": "Movie,Series,Season,Episode", "Fields": "ProviderIds",
            "EnableImages": "false"}, session=p.session))
        if items is None:
            raise ValueError("no complete list")
        found = {"on": {}, "children": {}, "nameless": {}, "sure": True}
        parents = {}

        def nameless(item):
            kind = {"Movie": "movie", "Series": "show"}.get(item.get("Type"))
            if kind:
                found["nameless"][(kind, _plain(item.get("Name")))] = str(item.get("Name") or "?")

        for item in items:
            if item.get("Type") in ("Season", "Episode"):
                if item.get("SeriesId"):
                    parents.setdefault(item["SeriesId"], []).append(item["Id"])
                else:
                    found["sure"] = False
            elif _key_of(item):
                found["on"].setdefault(_key_of(item), []).append(item["Id"])
            else:
                nameless(item)
        if parents:
            shows = _whole_list(ma.jellyfin_get("/Items", params={
                "userId": user_id, "Ids": ",".join(sorted(parents)), "Fields": "ProviderIds",
                "EnableImages": "false"}, session=p.session))
            if shows is None:
                raise ValueError("the shows of hearted episodes are not a complete list")
            for show in shows:
                children, key = parents.pop(show.get("Id"), None), _key_of(show)
                if children and key:
                    found["on"].setdefault(key, []).extend(children)
                    found["children"].setdefault(key[1], []).extend(children)
                elif children:
                    nameless(show)
            found["sure"] = found["sure"] and not parents
        if found["nameless"] or not found["sure"]:
            names = ", ".join(safe_log(name) for name in sorted(found["nameless"].values())) or "an episode without a show"
            favorites._warn_every(("keep-nameless", user_id),
                                  f"Keep: a heart of user {safe_log(user_id)} is on something Jellyfin has no TMDB or "
                                  f"TVDB number for ({names}). It can't protect the title in Radarr or Sonarr; "
                                  f"titles it may belong to do not leave early.", every=24 * 3600)
        return found
    except Exception as e:
        if favorites._out_of_time(e):
            raise
        favorites._warn_every(("keep-hearts", user_id),
                              f"Keep: could not read the hearts of user {safe_log(user_id)}: {redact(e)}. "
                              f"Until this works, nothing is released and nothing leaves early.")
        return None


def _items_of(p, account):
    """Every film and show in Jellyfin as this account sees it, or None."""
    if account not in p.items:
        try:
            items = _whole_list(ma.jellyfin_get("/Items", params={
                "userId": p.accounts.get(account, account), "Recursive": "true",
                "IncludeItemTypes": "Movie,Series", "Fields": "ProviderIds",
                "EnableUserData": "true", "EnableImages": "false"}, session=p.session))
            if items is None:
                raise ValueError("no complete list")
            titles = {}
            for item in items:
                if _key_of(item):
                    titles.setdefault(_key_of(item), []).append(
                        (item["Id"], (item.get("UserData") or {}).get("IsFavorite")))
            p.items[account] = titles
        except Exception as e:
            if favorites._out_of_time(e):
                raise
            favorites._warn_every(("keep-items", account), f"Keep: could not read Jellyfin's titles: {redact(e)}")
            p.items[account] = None
    return p.items[account]


def _find_heart(p, kind, ext, account):
    """What became of a heart that is not in the list any more:
    'on' (it is there after all), 'off' (the title is there, without the heart),
    'missing' (the title, or the episode that carried the heart, is not in
    Jellyfin just now) or None (could not be read)."""
    titles = _items_of(p, account)
    if titles is None:
        return None
    marks = [mark for _, mark in titles.get((kind, ext), [])]
    if not marks:
        return "missing"
    if True in marks:
        return "on"
    if None in marks:
        return None
    children = (db.get_state(p.conn, CHILDREN_KEY) or {}).get(f"{account}|{ext}") if kind == "show" else None
    if children:
        try:
            found = _whole_list(ma.jellyfin_get("/Items", params={
                "userId": p.accounts.get(account, account), "Ids": ",".join(children),
                "EnableUserData": "true", "EnableImages": "false"}, session=p.session))
        except Exception as e:
            if favorites._out_of_time(e):
                raise
            return None
        if found is None:
            return None
        marks = [(item.get("UserData") or {}).get("IsFavorite") for item in found]
        if True in marks:
            return "on"
        if None in marks:
            return None
        if len({item.get("Id") for item in found}) < len(set(children)):
            return "missing"  # a new file of an episode is a new item: nobody took its heart off
    return "off"


def _look_at_missing(p, key):
    """One look at a heart that is not listed. A heart that was missing in two looks
    goes into p.held_hearts; _end_hearts() decides. True if the signal changed."""
    kind, ext, _, account = key
    signal = p.signals[key]
    before = dict(signal)
    first = _moment(signal["gone_since"])
    if first is None or first > p.now:  # later than now: written while the clock was wrong
        signal["gone_since"] = first = None
    second = first is not None and _elapsed(p, signal["gone_since"], CONFIRM_GONE)
    if first and not second:
        return False  # looked at already, and it is too early for the second look
    asked = _state["looked"].get(key)
    if (signal["state"] in ("missing", "removing") or key in _state["held"]) and not p.force and \
            asked is not None and time.monotonic() - asked < LOOK_AGAIN_SECONDS:
        if key in _state["held"] and signal["state"] == "on" and signal["gone_since"]:
            p.held_hearts.add(key)
        return signal != before
    # An account that is no longer in the settings is not asked; the brake holds its hearts.
    answer = _find_heart(p, kind, ext, account) if account in p.hearts else "off"
    if answer is None:
        return signal != before
    _state["looked"][key] = time.monotonic()
    if signal["state"] == "removing":
        if answer == "off":  # our request came through, only the note about it is missing
            signal["state"] = "off"
    elif answer != "off":
        signal.update(state=answer, gone_since=None)
    elif second:
        p.held_hearts.add(key)
    else:
        signal.update(state="on", gone_since=p.stamp)
    return signal != before


def _end_hearts(p):
    """End the hearts that were missing in two looks, unless so many went together
    that it looks like a fault. Returns the changed signals."""
    going = {key: _moment(s["gone_since"]) for key, s in p.signals.items()
             if key[2] == "heart" and s["gone_since"] and s["state"] in ("on", "gone")}
    changed = set()
    # What was held stays held until the heart is back or somebody says yes, also when
    # the others came back in the meantime.
    held = {key for key in _state["held"] | {tuple(key) for key in db.get_state(p.conn, HEARTS_KEY) or []}
            if (p.signals.get(key) or {}).get("state") in ("on", "missing")
            and key[:2] not in (p.hearts.get(key[3]) or {"on": {}})["on"]}
    for key in sorted(p.held_hearts - held):
        if key not in going:
            continue
        together = sum(1 for moment in going.values() if abs(moment - going[key]) <= GONE_TOGETHER)
        left = any(s["state"] == "on" and not s["gone_since"] for other, s in p.signals.items()
                   if other[2] == "heart" and other[3] == key[3])
        if together >= 2 or not left:
            held.add(key)
        else:
            p.signals[key]["state"] = "gone"
            changed.add(key)
    p.held_hearts = held
    _state["held"] = held
    return changed


def _update_hearts(p):
    """Compare the hearts in Jellyfin with the stored ones."""
    for user_id in favorites.FAVORITES_JELLYFIN_USER_IDS:
        p.accounts.setdefault(people.norm(user_id), user_id)
    for account, user_id in p.accounts.items():
        p.hearts[account] = _read_account(p, user_id)

    known = set(db.get_state(p.conn, ACCOUNTS_KEY) or [])
    changed = set()
    for account, read in p.hearts.items():
        if read is None:
            continue
        for kind, ext in read["on"]:
            key = (kind, ext, "heart", account)
            signal = p.signals.get(key)
            if signal is None or signal["state"] in ("off", "gone"):
                # The very first look at an account: the hearts job may have seen it earlier.
                old = p.handled_at.get((kind, ext)) if signal is None and account not in known else None
                p.signals[key] = {"state": "on", "since": _first_seen(p, key, db.iso(min(old, p.now)) if old else None),
                                  "gone_since": None, "seen_at": p.stamp}
                changed.add(key)
            elif signal["state"] == "on" and signal["gone_since"]:
                # The title was there without it, so somebody took it off and gave it again.
                signal.update(since=_first_seen(p, key), gone_since=None, seen_at=p.stamp)
                changed.add(key)
            elif signal["state"] == "missing" or (signal["state"] == "removing" and (
                    (p.owner_ok and account != p.owner)  # another star-giver now
                    or (kind, ext) not in p.stars or p.threshold is None)):  # the low star is gone
                signal.update(state="on", gone_since=None, seen_at=p.stamp)
                changed.add(key)
            elif _elapsed(p, signal["seen_at"], timedelta(hours=1)):
                signal["seen_at"] = p.stamp
                changed.add(key)
    for key, signal in list(p.signals.items()):
        kind, ext, source, account = key
        if source != "heart" or signal["state"] not in ("on", "missing", "removing"):
            continue
        read = p.hearts.get(account, {"on": {}, "sure": True})  # not in the settings any more: not listed
        if read is None or not read["sure"] or (kind, ext) in read["on"]:
            continue
        if account not in p.hearts and signal["state"] != "on":
            continue
        if _look_at_missing(p, key):
            changed.add(key)
    changed |= _end_hearts(p)
    _save_signals(p, changed)
    if not p.dry and (p.held_hearts or db.get_state(p.conn, HEARTS_KEY)):
        _set_state(p.conn, HEARTS_KEY, [list(key) for key in sorted(p.held_hearts)])

    # Remembered for the day an episode heart disappears, see _find_heart().
    children = dict(db.get_state(p.conn, CHILDREN_KEY) or {})
    for account, read in p.hearts.items():
        if read is None:
            continue
        for name in [n for n in children if n.startswith(f"{account}|")]:
            ext = int(name.split("|")[1])
            state = (p.signals.get(("show", ext, "heart", account)) or {}).get("state")
            if ("show", ext) in read["on"] or state in (None, "gone", "off"):
                del children[name]
        children.update({f"{account}|{ext}": sorted(ids) for ext, ids in read["children"].items()})
    if children or db.get_state(p.conn, CHILDREN_KEY):
        _set_state(p.conn, CHILDREN_KEY, children)
    known |= {account for account, read in p.hearts.items() if read is not None}
    if known:
        _set_state(p.conn, ACCOUNTS_KEY, sorted(known))


# ============================================================
# RADARR AND SONARR
# ============================================================
def _get(kind, endpoint, session=None):
    return (ma.radarr_get if kind == "movie" else ma.sonarr_get)(endpoint, session=session)


def _put(kind, endpoint, data, session=None):
    return (ma.radarr_put if kind == "movie" else ma.sonarr_put)(endpoint, data, session=session)


def _file_kind(movie):
    """'remux', 'other', 'none' (no file) or 'unknown'."""
    file = movie.get("movieFile")
    if not file:
        return "unknown" if movie.get("hasFile") else "none"
    quality = ((file.get("quality") or {}).get("quality")) or {}
    if "modifier" in quality:
        return "remux" if str(quality["modifier"]).lower() == "remux" else "other"
    if not quality.get("name"):
        return "unknown"
    return "remux" if "remux" in quality["name"].lower() else "other"


def _title(kind, data, labels):
    """The part of a film or show we need. `unclear`: it carries a tag whose name we
    could not read, so nobody can say whose title it is."""
    ids = set(data.get("tags") or [])
    return {"id": data["id"], "title": data.get("title") or "?", "tag_ids": ids,
            "tags": {labels[i] for i in ids if i in labels}, "unclear": not ids <= set(labels),
            "profile": data.get("qualityProfileId"), "added": data.get("added"),
            "file": _file_kind(data) if kind == "movie" else None}


def _read_library(kind, session=None):
    """({id: title}, {tag id: label}) of Radarr or Sonarr, or None if it could not be read."""
    app, endpoint, id_field = APPS[kind]
    if not (getattr(ma, f"{app.upper()}_URL") and getattr(ma, f"{app.upper()}_API_KEY")):
        return None
    try:
        titles = _get(kind, f"/{endpoint}", session=session)
        tags = _get(kind, "/tag", session=session)
        if not isinstance(titles, list) or not isinstance(tags, list):
            raise ValueError("no usable answer")
        labels = {tag["id"]: str(tag.get("label") or "").strip().lower() for tag in tags}
        return {int(t[id_field]): _title(kind, t, labels) for t in titles if t.get(id_field)}, labels
    except Exception as e:
        if favorites._out_of_time(e):
            raise
        favorites._warn_every(("keep-library", kind), f"Keep: could not read {app.capitalize()}: {redact(e)}. "
                                                      f"Nothing was changed there.")
        return None


def _load_library(p, fresh):
    """Fill p.library. The lists are big, so a quiet pass uses those of the last
    15 minutes; before anything is changed they are read again."""
    p.cached = False
    wanted = {key[:2] for key, s in p.signals.items() if s["state"] == "on"} | set(p.stars)
    for kind in APPS:
        cached = _state["library"].get(kind)
        if cached and any(key[0] == kind and key[1] not in cached[1] for key in wanted - _state["absent"]):
            cached = None  # a new heart or star: its title may have been added a minute ago
        if not fresh and cached and time.monotonic() - cached[0] < LOOK_AGAIN_SECONDS:
            p.library[kind], p.cached = _with_new_name(p.names, kind, cached[1]), True
            continue
        read = _read_library(kind, session=p.session)
        p.library[kind] = read and _with_new_name(p.names, kind, read[0])
        if read:
            _state["library"][kind] = (time.monotonic(), read[0])
        else:
            _state["library"].pop(kind, None)
    _state["absent"] = {key for key in wanted if key[1] not in (p.library.get(key[0]) or {})}


def _with_new_name(names, kind, titles):
    """The titles as if the favorites tag always had its present name: a title that
    still carries it under the name before counts as protected (`bare` until the new
    tag is written), and older names say nothing about who asked for the title."""
    old, before = set(names["old"]), set(names[kind])
    if not old:
        return titles
    name = favorites.FAVORITES_TAG
    return {ext: {**title, "bare": name not in title["tags"] and bool(before & title["tags"]),
                  "tags": (title["tags"] - old) | ({name} if before & title["tags"] else set())}
            for ext, title in titles.items()}


def _write_new_name(p):
    """FAVORITES_TAG has a new name: write it to every title that carries the one
    before, also to held ones. The old tag stays, a cleanup rule may still look for it."""
    def bare(kind):
        return [title for title in (p.library.get(kind) or {}).values() if p.names[kind] and title["bare"]]

    p.bare = sum(len(bare(kind)) for kind in APPS)
    if p.dry:
        return
    if p.bare and not _waits(p, TAG_KEY):
        for kind in APPS:
            if bare(kind):
                _tag_many(p, kind, bare(kind))
        _load_library(p, fresh=True)
        left = [title["title"] for kind in APPS for title in bare(kind)]
        failures = _state["rename_failures"] = _state["rename_failures"] + 1 if left else 0
        if left:
            _state["retry"][TAG_KEY] = time.monotonic() + RETRY_SECONDS[min(failures, len(RETRY_SECONDS) - 1)]
        if failures >= ALERT_AFTER:
            alerts.notify(p.conn, "keep-rename", "Some titles did not get the new name of the tag",
                          f"FAVORITES_TAG is '{favorites.FAVORITES_TAG}' now, but Radarr or Sonarr did not accept it "
                          f"for {', '.join(left[:10])}{' and others' if len(left) > 10 else ''}. They still have the "
                          f"old tag, so a cleanup tool that looks for the new one may take them. It is tried again "
                          f"every 15 minutes. Adding the tag by hand helps as well.")
    # Done for an app once its list was read. One that is not set up at the moment stays open,
    # and so does an empty list, which is more likely a fault than the truth.
    for kind in APPS:
        if p.names[kind] and p.library.get(kind) and not bare(kind):
            p.names = {**p.names, kind: []}
            log.info(f"Keep: every kept {OLD_KIND[kind]} carries the tag '{favorites.FAVORITES_TAG}' now")
    if not any(p.names[kind] and getattr(ma, f"{app.upper()}_URL") for kind, (app, _, _) in APPS.items()):
        alerts.resolve(p.conn, "keep-rename")
    _set_state(p.conn, TAG_KEY, p.names)


_NEVER = datetime.min.replace(tzinfo=timezone.utc)


def _is_ours(p, key, title):
    """True if the container wrote the favorites tag of this title."""
    row = p.rows.get(key) or {}
    if row.get("tag_owner") == "released" and key not in p.found and p.handled.get(key) == title["id"] \
            and (p.handled_at.get(key) or _NEVER) > (_moment(row["decided_at"]) or _NEVER):
        return True  # a heart came after somebody had taken the tag off, and the hearts job wrote it again
    if row.get("tag_owner") in ("released", "taken") or key in p.found:
        return False
    if key in p.writing or (row.get("tag_owner") == "container" and row["arr_id"] == title["id"]):
        return True
    return p.handled.get(key) == title["id"]


def _update_tags(p):
    """Notice favorites tags people write or take off in Radarr and Sonarr."""
    changed = set()
    for kind, titles in p.library.items():
        for ext, title in (titles or {}).items():
            if title["unclear"]:
                continue
            key = (kind, ext, "tag", "hand")
            signal = p.signals.get(key)
            state = signal and signal["state"]
            if favorites.FAVORITES_TAG in title["tags"]:
                if state not in ("on", "removing") and not _is_ours(p, (kind, ext), title):
                    p.signals[key] = {"state": "on", "since": _first_seen(p, key), "gone_since": None,
                                      "seen_at": p.stamp}
                    changed.add(key)
                continue
            if state in ("on", "removing"):
                signal.update(state="gone" if state == "on" else "off", seen_at=p.stamp)
                changed.add(key)
    _save_signals(p, changed)


def _set_tag(p, kind, arr_id, label, on):
    """Put a tag on one title or take it off, and read it back. True if it changed."""
    app, endpoint, _ = APPS[kind]
    field = "movieIds" if kind == "movie" else "seriesIds"
    tag_id = (favorites.ensure_tag if on else favorites.find_tag)(app, session=p.session, label=label)
    if tag_id is None:
        return False  # the tag does not exist, so nothing carries it
    if (tag_id in _tags_of(p, kind, arr_id)) == on:
        return False
    _want_rules(p, kind)
    _state["library"].pop(kind, None)
    _put(kind, f"/{endpoint}/editor", {field: [arr_id], "tags": [tag_id], "applyTags": "add" if on else "remove"},
         session=p.session)
    if (tag_id in _tags_of(p, kind, arr_id)) != on:
        raise RuntimeError(f"{app.capitalize()} did not {'add' if on else 'remove'} the tag '{label}'")
    return True


def _tags_of(p, kind, arr_id):
    data = _get(kind, f"/{APPS[kind][1]}/{arr_id}", session=p.session)
    if not isinstance(data, dict) or data.get("id") != arr_id:
        raise RuntimeError(f"no usable answer from {APPS[kind][0].capitalize()}")
    return set(data.get("tags") or [])


# ============================================================
# WHAT HAS TO HAPPEN
# ============================================================
def _star_for(p, key, title):
    """The star that counts for this title, or None."""
    star, row = p.stars.get(key), p.rows.get(key)
    if star is None and row and row["verdict"] == "keep" and row["reason"] == "star" and p.threshold:
        # KEEP_MODE was off for a while, so this star is an old one now. It is still
        # there and has already decided: switching off and on must not drop a protection.
        if p.old_stars is None:
            p.old_stars = trakt_ratings.old_hand_stars(p.conn)
        old = p.old_stars.get(key)
        return old if old and old[0] >= p.threshold else None
    if star and p.threshold and star[0] < p.threshold:
        rated, added = _moment(star[1]), _moment(title["added"])
        if rated is None or (added and rated < added):
            return None  # it was about an earlier copy; somebody asked for the title again since
    return star


def _how_to_let_go(p, title):
    """'leave_early', 'protection_off', or None if Seerr could not tell whose title it is."""
    if not _request_numbers(title["tags"]):
        return "protection_off"
    numbers = people.seerr_numbers(ma, session=p.session) if ma.SEERR_URL else {"container": None, "people": {}}
    if numbers is None:
        favorites._warn_every("keep-seerr", "Keep: Seerr did not say whose titles these are; "
                                            "nothing leaves early until it does.")
        return None
    own = numbers["people"].get(p.owner) if p.owner else None
    return "leave_early" if may_leave_early(title["tags"], numbers["container"], own) else "protection_off"


def _newest(p, times):
    """The time of the newest signal, not later than now."""
    moments = [moment for moment in map(_moment, times) if moment]
    return min(max(moments, default=p.now), p.now)


def _judge(p, key):
    """What this title needs, or None if nothing. Only reads."""
    kind, ext = key
    title = (p.library.get(kind) or {}).get(ext)
    if title is None or title["unclear"]:
        return None
    row = p.rows.get(key)
    hearts = {k[3]: s["since"] for k, s in p.signals.items()
              if k[:3] == (kind, ext, "heart") and s["state"] in ("on", "missing")}
    tag = p.signals.get((kind, ext, "tag", "hand"))
    tag_since = tag["since"] if tag and tag["state"] == "on" else None
    star = _star_for(p, key, title)
    what, reason, _ = verdict(hearts, tag_since, star, p.threshold, p.owner)
    if what != "keep" and (not p.hearts_complete or p.nameless(kind, title)):
        return None  # the heart that keeps it may be one we could not read or name
    if not p.owner_ok and reason == "heart-other" and row and row["held"] == HELD_LEAVING:
        return None  # that may be the star-giver's own heart: no reason to end the hold
    if what == "let_go":
        what = _how_to_let_go(p, title) if p.owner_ok else None
        if what is None:
            return None

    fav_on, leave_on = favorites.FAVORITES_TAG in title["tags"], LEAVE_TAG in title["tags"]
    ours, handled = _is_ours(p, key, title), p.handled.get(key) == title["id"]
    same = bool(row) and row["verdict"] == what and row["arr_id"] == title["id"]
    applied = same and row["applied_at"] is not None
    item = {"key": key, "title": title, "verdict": what, "reason": reason, "row": row, "same": same,
            "again": same,  # stored in an earlier pass, so its time stays
            "process": False, "upgrade": False, "released": False, "take": False, "held": None,
            "owner": "hand" if tag_since else "container"}

    if what == "keep":
        newest = _newest(p, [*hearts.values(), tag_since, star and star[1]])
        item["newest"] = db.iso(newest)
        released = bool(row) and row["tag_owner"] == "released"
        if not fav_on and (applied or (row is None and handled)):
            # The tag was there and somebody took it off in Radarr or Sonarr. Only a
            # heart or star that came after everything we had acted on writes it again.
            acted = _moment(row["kept_since"]) if row else p.handled_at.get(key)
            if acted is None or newest <= acted:
                return None if released else dict(item, released=True, again=False, reason="released", work=False)
            applied = item["again"] = False
        elif fav_on and released:
            applied = item["again"] = False  # and somebody put it back
        if applied and not leave_on:
            known = row["reason"] == reason and row["kept_since"] == item["newest"]
            return None if known else dict(item, work=False)
        if not applied:
            unfinished = kind == "movie" and ext in p.moving and (not handled or key in p.retagged)
            item["upgrade"] = unfinished or (kind == "movie" and not handled and (
                p.refs_unread or (p.refs["from"] is not None and title["profile"] == p.refs["from"])))
            item["process"] = item["upgrade"] or not fav_on
        item["work"] = item["process"] or leave_on
        return item

    if applied:
        given, decided = _moment(star[1]) if star else None, _moment(row["decided_at"])
        if what == "none" or not given or not decided or given <= decided:
            return None  # done; what somebody changes by hand afterwards stays as it is
        item["again"] = False  # a new low star, for example after `undo`
    own = p.signals.get((kind, ext, "heart", p.owner)) if p.owner else None
    own_on = bool(own) and own["state"] in ("on", "missing", "removing")
    drop = fav_on and (ours or what != "none")
    item["drop"] = drop
    item["work"] = bool(drop or leave_on != (what == "leave_early") or key in p.handled
                        or (own_on and what != "none"))
    item["take"] = drop or what == "leave_early"
    return item if row or item["work"] or what != "none" else None


def _admit(p, items):
    """The brake: hold back new titles that would lose their place, if they are too many."""
    confirmed = {tuple(key) for key in p.confirmed.get("titles", [])}
    new = []
    for item in items:
        row = item["row"]
        if not item["take"] or item["key"] in confirmed:
            continue
        if row and row["held"] == HELD_LEAVING:
            item["held"] = HELD_LEAVING  # until `confirm`, however long it takes
        elif not (item["same"] and row["applied_at"] is None):  # else: let through in an earlier pass
            new.append(item)
    # Counted again from the last `confirm` on.
    day_ago = p.now - timedelta(hours=24)
    after = max(day_ago, _moment(p.confirmed.get("at")) or day_ago)
    keys = {item["key"] for item in new}
    recent = sum(1 for key, row in p.rows.items() if key not in keys and key not in confirmed and (
        # These wait for the same yes, however old they are. A title that is no longer there needs none.
        p.there(key) is not False if row["held"] == HELD_LEAVING else (
            (row["verdict"] == "leave_early" or (row["verdict"] != "keep" and row["kept_since"]))
            and after < (_moment(row["decided_at"]) or p.now) <= p.now + timedelta(hours=1))))
    if new and recent + len(new) > LEAVING_LIMIT:
        for item in new:
            item["held"] = HELD_LEAVING


def _decide(p):
    keys = ({key[:2] for key in p.signals} | set(p.stars) | set(p.rows))
    items = [item for item in (_judge(p, key) for key in sorted(keys)) if item]
    _admit(p, items)
    return items


def _waits(p, key):
    """True while a title that failed, or whose heart can't come off yet, has to wait."""
    return not p.force and _state["retry"].get(key, 0) > time.monotonic()


def _summary_of(item):
    return item["key"], item["verdict"], item["reason"], item["work"], item["held"]


def _is_news(p, item):
    """False if this item only repeats what the pass before already knew."""
    if p.dry:  # nothing is stored in a dry run, so the last pass is remembered in memory
        return _summary_of(item) not in _state["shown"]
    if item["held"] and item["row"] and item["row"]["held"] == item["held"] and item["same"]:
        return False
    return not (item["same"] and _waits(p, item["key"]))


def _store(p, items):
    """Write down what is about to happen, before any of it happens."""
    written = []
    for item in items:
        key, title, row = item["key"], item["title"], item["row"]
        keep = item["verdict"] == "keep"
        again = item["again"]
        if key in p.found and item["process"] and item["owner"] == "container" \
                and favorites.FAVORITES_TAG not in title["tags"]:
            p.found.discard(key)  # what a person wrote is gone, and the next one is ours
            favorites.forget_found_tag(p.conn, OLD_KIND[key[0]], key[1])
        elif key not in p.found and keep and item["process"] and item["owner"] == "hand":
            p.found.add(key)  # the row that is written now for the better copy must not make the tag ours
            favorites.note_found_tag(p.conn, OLD_KIND[key[0]], key[1])
        new = dict(row or dict.fromkeys(_ROW), media_type=key[0], ext_id=key[1], arr_id=title["id"],
                   title=title["title"], verdict=item["verdict"], reason=item["reason"], held=item["held"])
        if not again:
            _state["retry"].pop(key, None)  # the pause was about the decision before
            new.update(decided_at=p.stamp, attempts=0, last_error=None, check_after=None)
        if keep:
            new["kept_since"] = item["newest"]
        if item["released"]:
            new.update(tag_owner="released", applied_at=p.stamp)
        elif item["work"] or item["held"]:
            new["applied_at"] = None
            if keep:
                new["tag_owner"] = item["owner"]
        elif not (again and row["applied_at"]):
            new.update(applied_at=p.stamp, tag_owner=item["owner"] if keep else None, attempts=0, last_error=None,
                       check_after=db.iso(p.now + STILL_THERE) if keep else None)
        new["attempts"] = new["attempts"] or 0
        if new != row:
            written.append(new)
        item["row"] = new
    hearts_held = {key[:2] for key in p.held_hearts}
    rows = {**p.rows, **{(new["media_type"], new["ext_id"]): new for new in written}}
    for key, row in rows.items():
        held = HELD_HEARTS if key in hearts_held else None if row["held"] == HELD_HEARTS else row["held"]
        if row["held"] != held and (row["held"] in (None, HELD_HEARTS)):
            row["held"] = held
            if row not in written:
                written.append(row)
    if written:
        with p.conn:
            p.conn.executemany(f"INSERT OR REPLACE INTO keep_titles ({', '.join(_ROW)}) "
                               f"VALUES ({', '.join('?' * len(_ROW))})", [[row[c] for c in _ROW] for row in written])
    p.rows = rows
    if p.confirmed.get("titles"):
        done = {item["key"] for item in items}
        left = [key for key in p.confirmed["titles"] if tuple(key) not in done and tuple(key) in p.rows]
        if left != p.confirmed["titles"]:
            p.confirmed["titles"] = left
            db.set_state(p.conn, CONFIRMED_KEY, p.confirmed)


def _note_missing(p):
    """Titles that were decided, or have a heart or a tag, and are no longer in Radarr or
    Sonarr, so that the page does not count them. Their rows stay: a title may come back."""
    before = {tuple(key) for key in db.get_state(p.conn, MISSING_KEY) or []}
    known = {*p.rows, *(key[:2] for key, signal in p.signals.items() if signal["state"] in ("on", "missing"))}
    gone = {key for key in known if (key in before if p.library.get(key[0]) is None else key[1] not in p.library[key[0]])}
    if gone != before:
        db.set_state(p.conn, MISSING_KEY, sorted(gone))


# ============================================================
# DOING IT
# ============================================================
def _want_rules(p, kind):
    """Note that the rules of the cleanup tool should run. Before the tags are
    changed: after a crash in between nobody would know that they did."""
    wanted = db.get_state(p.conn, WANTED_KEY) or {}
    if kind not in wanted:
        db.set_state(p.conn, WANTED_KEY, {**wanted, kind: p.stamp})


def _update_row(p, key, **values):
    p.rows[key].update(values)
    with p.conn:
        p.conn.execute(f"UPDATE keep_titles SET {', '.join(f'{name} = ?' for name in values)} "
                       "WHERE media_type = ? AND ext_id = ?", (*values.values(), *key))


def _try(p, item, fn):
    """Run one title. Its failure is noted, tried again later and stops nobody else."""
    key = item["key"]
    try:
        if not fn(p, item):
            return
        _state["retry"].pop(key, None)
        _update_row(p, key, applied_at=db.iso(_now()), attempts=0, last_error=None,
                    tag_owner=item["owner"] if item["verdict"] == "keep" else None,
                    check_after=db.iso(_now() + STILL_THERE) if item["verdict"] == "keep" else None)
        title = item["title"]["title"]
        if item["verdict"] == "keep":
            p.summary["kept"].append(title)
        elif item["verdict"] == "leave_early":
            p.summary["leaving"].append(title)
        else:
            p.summary["released"].append(title)
        log.info(f"Keep: '{_name(title)}' {_SAYS[item['verdict']]} ({WHY[item['reason']]})")
    except Exception as e:
        if favorites._out_of_time(e):
            raise
        attempts = p.rows[key]["attempts"] + 1
        _update_row(p, key, attempts=attempts, last_error=redact(e)[:200])
        _state["retry"][key] = time.monotonic() + RETRY_SECONDS[min(attempts, len(RETRY_SECONDS) - 1)]
        p.summary["failed"].append(item["title"]["title"])
        log.error(f"Keep: '{_name(item['title'])}' failed ({attempts} times): {redact(e)}")


_SAYS = {"keep": "is kept", "leave_early": "may leave early", "protection_off": "follows the normal rules again",
         "none": "follows the normal rules again"}


def _tag_many(p, kind, titles):
    """The favorites tag for many titles in one request. The caller checks the result."""
    app, endpoint, _ = APPS[kind]
    field = "movieIds" if kind == "movie" else "seriesIds"
    try:
        _want_rules(p, kind)
        _state["library"].pop(kind, None)
        tag_id = favorites.ensure_tag(app, session=p.session)
        _put(kind, f"/{endpoint}/editor", {field: [title["id"] for title in titles], "tags": [tag_id],
                                           "applyTags": "add"}, session=p.session)
    except Exception as e:
        if favorites._out_of_time(e):
            raise
        # One title that is gone can spoil the request for all.
        log.warning(f"Keep: could not tag {len(titles)} titles at once ({redact(e)}); one by one")
        for title in titles:
            try:
                _set_tag(p, kind, title["id"], favorites.FAVORITES_TAG, True)
            except Exception as e2:
                if favorites._out_of_time(e2):
                    raise
                log.warning(f"Keep: could not tag '{_name(title)}': {redact(e2)}")


def _protect_all(p, items):
    """The tag for many titles at once: whatever happens to the rest of this pass, they
    are safe. process_movie() and process_series() check each one."""
    for kind in APPS:
        bare = [item["title"] for item in items if item["key"][0] == kind
                and favorites.FAVORITES_TAG not in item["title"]["tags"]]
        if len(bare) > 1:
            _tag_many(p, kind, bare)


def _keep_title(p, item):
    """Tag, better copy, search: the same as after a heart. Then `leave-early` off."""
    (kind, ext), title = item["key"], item["title"]
    if item["process"]:
        info = {"title": title["title"], "user": WHY[item["reason"]], "why": WHY[item["reason"]]}
        _want_rules(p, kind)
        _state["library"].pop(kind, None)
        if kind == "show":
            outcome = favorites.process_series(p.conn, ext, info, False, session=p.session)
        else:
            if p.refs_unread:
                _set_tag(p, kind, title["id"], favorites.FAVORITES_TAG, True)
                raise RuntimeError("Radarr's quality profiles could not be read")
            if item["upgrade"]:
                # process_movie() only remembers in memory that a search has to follow the move.
                if ext in p.moving:
                    favorites._state["moving"].add(ext)
                p.moving.add(ext)
                _set_state(p.conn, MOVING_KEY, sorted(p.moving))
            outcome = favorites.process_movie(p.conn, ext, info, p.refs, False, session=p.session)
            if ext in p.moving:
                p.moving.discard(ext)
                _set_state(p.conn, MOVING_KEY, sorted(p.moving))
        if outcome == "unmatched":
            return False  # left Radarr or Sonarr a moment ago
    _set_tag(p, kind, title["id"], LEAVE_TAG, False)
    tag = (kind, ext, "tag", "hand")
    if (p.signals.get(tag) or {}).get("state") == "removing":  # we wanted to take it off, now it stays
        p.signals[tag].update(state="on", seen_at=p.stamp)
        _save_signals(p, {tag})
    return True


def _take_hearts_off(p, key):
    """Take the star-giver's hearts off this title. True once none is left."""
    kind, ext = key
    name = (kind, ext, "heart", p.owner)
    signal = p.signals.get(name) if p.owner else None
    if signal is None or signal["state"] in ("off", "gone"):
        return True
    if not p.hearts.get(p.owner):
        return False  # their list could not be read, or is not read at all
    if signal["state"] != "removing":
        signal.update(state="removing", gone_since=None, seen_at=p.stamp)
        _save_signals(p, {name})
    titles = _items_of(p, p.owner)
    if titles is None:
        return False
    items = dict.fromkeys([item for item, _ in titles.get(key, [])] + p.hearts[p.owner]["on"].get(key, []))
    if not items:
        return False  # not in Jellyfin just now; the heart may come back with it
    replaced = False
    for item in items:
        answer = ma.jellyfin_delete(f"/UserFavoriteItems/{item}", params={"userId": p.accounts[p.owner]},
                                    session=p.session)
        if answer is None or (answer and answer.get("IsFavorite") is not False):
            raise RuntimeError("Jellyfin did not confirm that the heart is off")
        replaced = replaced or not answer
    if replaced:
        # An item is gone. If a better copy took its place, the heart went there with it.
        del p.items[p.owner]
        titles = _items_of(p, p.owner)
        if titles is None or any(mark is not False for _, mark in titles.get(key, [])):
            return False
    signal.update(state="off", seen_at=p.stamp)
    _save_signals(p, {name})
    title = (p.library.get(kind) or {}).get(ext) or p.rows.get(key) or {}
    p.summary["hearts_off"].append(title.get("title") or "?")
    return True


def _let_go(p, item):
    """Take the protection away; for leave_early also say that the title may go."""
    key, title, what = item["key"], item["title"], item["verdict"]
    kind, ext = key
    if _tags_of(p, kind, title["id"]) != title["tag_ids"]:
        _state["library"].pop(kind, None)
        return False  # somebody changed the tags since we decided: look again in the next pass
    tag = (kind, ext, "tag", "hand")
    hearts_off = True
    if what != "none":
        hearts_off = _take_hearts_off(p, key)
        if (p.signals.get(tag) or {}).get("state") == "on":
            p.signals[tag].update(state="removing", seen_at=p.stamp)
            _save_signals(p, {tag})
    _set_tag(p, kind, title["id"], LEAVE_TAG, what == "leave_early")
    if item["drop"]:
        # The present name last: if one of them fails, all of it is done again.
        for label in (*p.names["old"], favorites.FAVORITES_TAG):
            _set_tag(p, kind, title["id"], label, False)
    if (item["drop"] or favorites.FAVORITES_TAG not in title["tags"]) and p.rows[key]["tag_owner"] != "taken":
        # It is gone from here on. One that turns up while a heart still has to come off is somebody's wish.
        _update_row(p, key, tag_owner="taken")
    if (p.signals.get(tag) or {}).get("state") == "removing":
        p.signals[tag].update(state="off", seen_at=p.stamp)
        _save_signals(p, {tag})
    favorites.stop_waiting(p.conn, OLD_KIND[kind], ext)
    if ext in p.moving and kind == "movie":
        p.moving.discard(ext)
        _set_state(p.conn, MOVING_KEY, sorted(p.moving))
    if not hearts_off or any(k[:3] == (kind, ext, "heart") and s["state"] in ("on", "missing", "removing")
                             for k, s in p.signals.items()):
        # The hearts job must not take the heart that is still there for a new one.
        _state["retry"][key] = time.monotonic() + LOOK_AGAIN_SECONDS
        return False
    favorites.forget(p.conn, OLD_KIND[kind], ext)
    return True


def _finish_hearts(p, done):
    """Hearts we were taking off when the title's verdict changed, or when it left Radarr or Sonarr."""
    for name, signal in list(p.signals.items()):
        key = name[:2]
        if name[2] != "heart" or signal["state"] != "removing" or name[3] != p.owner or key in done or p.stopping():
            continue
        if key not in p.hearts.get(p.owner, {"on": {}})["on"] or _waits(p, name):
            continue
        try:
            if _take_hearts_off(p, key):
                continue
        except Exception as e:
            if favorites._out_of_time(e):
                raise
            log.warning(f"Keep: could not take a heart off: {redact(e)}")
        _state["retry"][name] = time.monotonic() + LOOK_AGAIN_SECONDS


def _apply(p, items):
    todo = [item for item in items if item["work"] and not item["held"] and not _waits(p, item["key"])]
    keeps = [item for item in todo if item["verdict"] == "keep"]
    _protect_all(p, keeps)
    searches = 0
    for item in keeps:
        if p.stopping():
            return
        if item["upgrade"]:
            searches += 1
            if searches > SEARCHES_PER_PASS:
                continue  # it has its tag; the search follows in one of the next passes
        _try(p, item, _keep_title)
    for item in todo:
        if p.stopping():
            return
        if item["verdict"] != "keep":
            _try(p, item, _let_go)
    if p.hearts.get(p.owner) is not None:
        _finish_hearts(p, {item["key"] for item in items if item["verdict"] != "keep"})


# ============================================================
# THE CLEANUP TOOL
# ============================================================
def _tool_rests(kind):
    """True while the cleanup tool, which did not answer or was busy, is left alone."""
    return _state["tool"].get(kind, (0, 0))[1] > time.monotonic()


def _tool_answered(kind, worked):
    failures = 0 if worked else _state["tool"].get(kind, (0, 0))[0] + 1
    wait = TOOL_RETRY_SECONDS[min(failures, len(TOOL_RETRY_SECONDS) - 1)]
    _state["tool"][kind] = (failures, time.monotonic() + wait)


def _run_rules(p):
    """Let the cleanup tool look at the tags soon after they changed."""
    kinds = {old: kind for kind, old in OLD_KIND.items()}
    seen, known = {}, db.get_state(p.conn, HEARTS_JOB_KEY) or {}
    for old, count, newest in favorites._query(
            p.conn, "SELECT media_type, COUNT(*), MAX(processed_at) FROM favorite_items GROUP BY media_type"):
        kind = kinds.get(old)
        if not kind:
            continue
        seen[kind] = [count, newest]
        fresh = _moment(newest)
        if known.get(kind) != seen[kind] and (kind in known or (fresh and p.now - fresh < RULES_EVERY)):
            _want_rules(p, kind)  # the hearts job wrote a tag
    if seen or known:
        _set_state(p.conn, HEARTS_JOB_KEY, seen)

    wanted, ran = db.get_state(p.conn, WANTED_KEY) or {}, db.get_state(p.conn, RAN_KEY) or {}
    for kind in list(wanted):
        last = _moment(ran.get(kind) or "")
        if _tool_rests(kind) or (last and timedelta(0) <= _now() - last < RULES_EVERY):
            continue
        # Noted first, so that a crash can not turn into a run every 45 seconds.
        db.set_state(p.conn, RAN_KEY, {**ran, kind: db.iso(_now())})
        started = maintainerr.run_rules(kind)
        _tool_answered(kind, started)
        if started:
            ran[kind] = db.iso(_now())
            del wanted[kind]
            db.set_state(p.conn, WANTED_KEY, wanted)
        else:
            db.set_state(p.conn, RAN_KEY, ran)


def _still_leaving(p):
    """The deletion does not look at tags again, so a kept title has to be off the list."""
    due = {}
    for key, row in p.rows.items():
        if row["check_after"] and row["verdict"] == "keep" and row["applied_at"] and row["check_after"] <= p.stamp:
            due.setdefault(key[0], []).append(key)
    for kind, keys in due.items():
        if _tool_rests(kind):
            continue
        listed = maintainerr.collection_items(kind)
        _tool_answered(kind, listed is not None)
        if listed is None:
            continue
        listed = {item["ext_id"] for item in listed}
        for key in keys:
            alert = f"keep-still-leaving:{kind}:{key[1]}"
            if key[1] not in listed:
                alerts.resolve(p.conn, alert)
                _update_row(p, key, check_after=None)
                continue
            _update_row(p, key, check_after=db.iso(p.now + STILL_THERE))
            alerts.notify(p.conn, alert, "A title you want to keep is still on the list to be deleted",
                          f"'{p.rows[key]['title']}' is kept, but it is still in the collection of titles that will be "
                          f"deleted, 30 minutes after its tag was written. Open Maintainerr, take it out of the "
                          f"collection, and check that the rule leaves out titles with the tag "
                          f"'{favorites.FAVORITES_TAG}'.", repeat_hours=24 * 7)


# ============================================================
# ENTRY POINT
# ============================================================
def _switched_off(conn):
    """KEEP_MODE is off: nobody would finish a heart or tag we were taking off, so
    it just counts again. A left-over preview would be out of date."""
    try:
        if conn.execute("SELECT 1 FROM keep_signals WHERE state = 'removing' LIMIT 1").fetchone():
            with conn:
                conn.execute("UPDATE keep_signals SET state = 'on' WHERE state = 'removing'")
        if db.get_state(conn, PREVIEW_KEY) is not None:
            db.del_state(conn, PREVIEW_KEY)
    except sqlite3.OperationalError as e:
        if "no such table" not in str(e):
            raise


def check(conn, session=None, stop_event=None, force=False):
    """One pass. Returns a summary {"kept", "leaving", "released", "hearts_off",
    "moved", "held", "failed": lists of titles, "dry_run": bool}, or None when
    switched off or not due yet."""
    problem = _setting_problem()
    if problem:
        favorites._warn_every("keep-setting", f"Keep: {problem}; until it is corrected nothing changes",
                              level=logging.ERROR)
        alerts.notify(conn, "keep-setting", "A setting for stars and hearts can't be read",
                      f"{problem}. Until you correct it in .env or on the settings page, stars and removed hearts "
                      f"change nothing. New hearts still protect their titles.")
        return None
    alerts.resolve(conn, "keep-setting")
    chosen = mode()
    trakt_ratings.note_mode(conn, chosen)
    _note_name(conn, chosen)
    if chosen == "off":
        _switched_off(conn)
        return None
    now = time.monotonic()
    if not force and _state["last_check"] is not None and \
            now - _state["last_check"] < max(favorites.FAVORITES_CHECK_INTERVAL_SECONDS, 1):
        return None
    _state["last_check"] = now
    problem = _tag_problem()
    if problem:
        favorites._warn_every("keep-tag", f"Keep: {problem}; nothing was changed", level=logging.ERROR)
        return None
    with db.lock(LOCK) as mine:
        if not mine:
            return None
        return _pass(conn, chosen != "on", session, stop_event, force)


def _pass(conn, dry, session=None, stop_event=None, force=False):
    summary = {"kept": [], "leaving": [], "released": [], "hearts_off": [], "moved": [], "held": [],
               "failed": [], "dry_run": dry}
    try:
        _run_pass(_Pass(conn, summary, dry, session, stop_event, force))
    except Exception as e:
        if not favorites._out_of_time(e):
            raise
        favorites._warn_every("keep-time-limit", "Keep: this pass used up its time; the rest follows in the next one",
                              level=logging.INFO)
    return summary


def _run_pass(p):
    """The work of check(); fills p.summary. A used-up time limit leaves it as an
    exception: what is not done yet is still noted as not done."""
    _load(p)
    p.owner_ok, owner = people.owner(ma, session=p.session)
    p.owner = people.norm(owner) if owner else None
    if not p.owner_ok:
        favorites._warn_every("keep-owner", "Keep: the Jellyfin account in AI_PROFILE_JELLYFIN_USER could not be "
                                            "found; until then no heart is taken off and nothing leaves early")
    _update_hearts(p)
    try:
        refs, problem = favorites.resolve_profiles(session=p.session) if ma.RADARR_URL else (None, None)
    except Exception as e:
        if favorites._out_of_time(e):
            raise
        refs, problem, p.refs_unread = None, f"could not read Radarr's quality profiles: {redact(e)}", True
    if refs:
        p.refs = refs
    elif problem:
        favorites._warn_every("keep-profiles", f"Keep: {problem}; films only get their tag", level=logging.ERROR)

    _load_library(p, fresh=p.force)
    _write_new_name(p)
    _update_tags(p)
    items = _decide(p)
    if p.cached and any(_is_news(p, item) for item in items):
        _load_library(p, fresh=True)
        _update_tags(p)
        items = _decide(p)
    p.summary["held"] = _held_names(p, items)
    _note_missing(p)

    if p.dry:
        _state["shown"] = {_summary_of(item) for item in items}
        for item in items:
            if item["work"] and not item["held"]:
                p.summary[{"keep": "kept", "leave_early": "leaving"}.get(item["verdict"], "released")].append(
                    item["title"]["title"])
    else:
        _store(p, items)
        if db.get_state(p.conn, PREVIEW_KEY) is not None:
            db.del_state(p.conn, PREVIEW_KEY)
        _apply(p, items)
        _report_brakes(p)
        if maintainerr.configured():
            _run_rules(p)
            _still_leaving(p)
        if not favorites.FAVORITES_ENABLED:  # else the hearts job does this
            favorites.retry_searches(p.conn, False, session=p.session)
            favorites.apply_priorities(p.conn, False, session=p.session)

    films = None
    last = _state["profiles_at"]
    if not settings.value("KEEP_MANAGE_PROFILES"):
        if not p.dry and db.get_state(p.conn, PROFILES_KEY) is not None:
            db.del_state(p.conn, PROFILES_KEY)
            alerts.resolve(p.conn, "keep-held-profiles")
    elif not p.stopping() and (
            p.force or last is None or time.monotonic() - last >= LOOK_AGAIN_SECONDS):
        _state["profiles_at"] = time.monotonic()
        films = place_films(p.conn, session=p.session, dry=p.dry)
        if films:
            p.summary["moved"] = films["moved"]
            if films["held"]:
                p.summary["held"].append("film profiles")
    if p.dry:
        _write_preview(p, items, films)


def _held_names(p, items):
    names = {item["key"]: item["title"]["title"] for item in items if item["held"]}
    for key in p.held_hearts:
        title = (p.library.get(key[0]) or {}).get(key[1]) or p.rows.get(key[:2]) or {}
        names.setdefault(key[:2], title.get("title") or "?")
    return [names[key] for key in sorted(names)]


def _write_preview(p, items, films):
    """What a real pass would do: in the log once per change, and for the page."""
    old = db.get_state(p.conn, PREVIEW_KEY) or {}
    titles = [{"media_type": item["key"][0], "ext_id": item["key"][1], "title": item["title"]["title"],
               "verdict": item["verdict"], "reason": item["reason"], "held": item["held"]}
              for item in items if item["work"]]
    for kind, ext, _, _ in sorted(p.held_hearts):
        title = (p.library.get(kind) or {}).get(ext) or {}
        titles.append({"media_type": kind, "ext_id": ext, "title": title.get("title", "?"), "verdict": "none",
                       "reason": "", "held": HELD_HEARTS})
    moves = films["moved"] if films else []
    if films is None and settings.value("KEEP_MANAGE_PROFILES"):
        moves = old.get("films", [])  # not looked at in this pass
    for entry in titles:
        if entry not in old.get("titles", []):
            held = " - held back until confirmed" if entry["held"] else ""
            log.info(f"Keep: [DRY RUN] '{_name(entry['title'])}' {_SAYS[entry['verdict']]} ({WHY[entry['reason']]}){held}")
    if p.bare and p.bare != old.get("rename"):
        log.info(f"Keep: [DRY RUN] {p.bare} kept titles would get the tag '{favorites.FAVORITES_TAG}', "
                 f"the new name of FAVORITES_TAG")
    if titles != old.get("titles") or moves != old.get("films") or p.bare != old.get("rename", 0):
        db.set_state(p.conn, PREVIEW_KEY, {"at": p.stamp, "titles": titles, "films": moves,
                                           **({"rename": p.bare} if p.bare else {})})


CONFIRM_HOW = ("Look at them with\n  docker exec cascade-media python keep.py status\n"
               "and, if this is right, let them go with\n  docker exec cascade-media python keep.py confirm")


def _report_brakes(p):
    """One alert per brake that holds something, and an end to it when it lets go."""
    def waiting(keys):
        """(how many wait for a yes, may the alert end): a title that left Radarr or Sonarr needs none."""
        there = [p.there(key) for key in keys]
        return there.count(True), None not in there

    leaving, certain = waiting(key for key, row in p.rows.items() if row["held"] == HELD_LEAVING)
    if leaving:
        alerts.notify(p.conn, "keep-held-leaving", f"{leaving} titles are waiting for your confirmation",
                      f"More than {LEAVING_LIMIT} titles would lose their protection or leave early within 24 hours. "
                      f"That is unusual, so {leaving} of them are held back and stay as they are. {CONFIRM_HOW}")
    elif certain:
        alerts.resolve(p.conn, "keep-held-leaving")
    hearts, certain = waiting(key[:2] for key in p.held_hearts)
    if hearts:
        alerts.notify(p.conn, "keep-held-hearts", f"{hearts} hearts are gone",
                      f"{hearts} hearts disappeared from Jellyfin close together, or all hearts of one "
                      f"account. If nobody took them off, something is wrong in Jellyfin. Their titles stay protected "
                      f"until you confirm it; a heart that comes back needs nothing. {CONFIRM_HOW}")
    elif certain and p.hearts_complete:
        alerts.resolve(p.conn, "keep-held-hearts")
    failing = sum(1 for row in p.rows.values() if row["applied_at"] is None and row["attempts"] >= ALERT_AFTER)
    if failing:
        alerts.notify(p.conn, "keep-failed", f"{failing} titles could not be marked",
                      f"Cascade Media could not write what stays and what may go for {failing} titles in Radarr, Sonarr "
                      f"or Jellyfin, {ALERT_AFTER} times or more. It keeps trying. See the log, or run\n"
                      f"  docker exec cascade-media python keep.py status")
    else:
        alerts.resolve(p.conn, "keep-failed")


# ============================================================
# FILM PROFILES
# ============================================================
def _right_profile(title):
    """'to', 'from', or None if we can't tell what kind of file it has."""
    if favorites.FAVORITES_TAG in title["tags"] or title["file"] == "remux":
        return "to"
    return None if title["file"] == "unknown" else "from"


def place_films(conn, session=None, dry=False):
    """Put every film on the profile it belongs to. Returns {"moved": [...],
    "held": bool}, or None if a list could not be read (nothing was changed)."""
    dry = dry or favorites.is_dry_run()
    if _tag_problem():
        return None
    names = _tag_names(conn)
    if names["movie"] and not dry:
        return None  # the tag has a new name: until all kept films carry it they would look unprotected
    try:
        refs, problem = favorites.resolve_profiles(session=session)
    except Exception as e:
        if favorites._out_of_time(e):
            raise
        refs, problem = None, f"could not read Radarr's quality profiles: {redact(e)}"
    if refs is None:
        favorites._warn_every("keep-place", f"Keep: {problem}; no film was moved", level=logging.ERROR)
        return None
    read = _read_library("movie", session=session)
    queue = ma.arr_queue("radarr", session=session) if read else None
    if read is None or queue is None:
        return None
    films, labels = _with_new_name(names, "movie", read[0]), read[1]
    busy = {record.get("movieId") for record in queue}
    # A kept film that waits for its search: process_movie() moves it, together with the search.
    busy |= {row[0] for row in conn.execute(
        "SELECT arr_id FROM keep_titles WHERE media_type = 'movie' AND applied_at IS NULL AND held IS NULL")}

    def wanted(title):
        """The profile it has to move to, or None."""
        if title["unclear"] or title["id"] in busy or title["profile"] not in (refs["from"], refs["to"]):
            return None
        role = _right_profile(title)
        return role if role and title["profile"] != refs[role] else None

    moves = [(ext, film, wanted(film)) for ext, film in sorted(films.items()) if wanted(film)]
    confirmed = db.get_state(conn, CONFIRMED_KEY) or {}
    agreed = {tuple(move) for move in confirmed.get("films", [])}
    held_before = db.get_state(conn, PROFILES_KEY) or {}
    unasked = [move for move in moves if (move[0], move[2]) not in agreed]
    files = [film for film in films.values() if film["file"] != "none"]
    asked = {(ext, role) for ext, _, role in held_before.get("films", [])}
    why = None
    if len(files) >= NO_REMUX_FILES and not any(film["file"] == "remux" for film in files) and \
            any(film["profile"] == refs["to"] for film in films.values()):
        why = "no-remux"
    elif len(unasked) > MOVES_LIMIT:
        why = "many"
    elif asked & {(ext, role) for ext, _, role in unasked}:
        why = held_before["why"]  # until `confirm`, or until they belong where they are
    held = unasked if why else []
    go = [move for move in moves if move not in held]

    if not dry:
        if held:
            _set_state(conn, PROFILES_KEY, {"why": why, "films": [[ext, film["title"], role] for ext, film, role in held]})
            reason = (f"{len(held)} films would change their quality profile in one go"
                      if why == "many" else "Radarr's list shows no Remux file at all, which looks like a fault")
            alerts.notify(conn, "keep-held-profiles", f"{len(held)} films are waiting for your confirmation",
                          f"{reason}. They are held back and stay on their profile. {CONFIRM_HOW}")
        else:
            if held_before:
                db.del_state(conn, PROFILES_KEY)
            alerts.resolve(conn, "keep-held-profiles")

    moved, done = [], set()
    names = {"from": favorites.FAVORITES_FROM_PROFILE, "to": favorites.FAVORITES_TO_PROFILE}
    for ext, film, role in go:
        if dry:
            moved.append(film["title"])
            favorites._warn_every(("keep-dry-move", ext, role),
                                  f"Keep: [DRY RUN] Would move '{_name(film)}' to the profile '{names[role]}'",
                                  every=10 ** 9, level=logging.INFO)
            continue
        try:
            now = _get("movie", f"/movie/{film['id']}", session=session)
            if not isinstance(now, dict) or now.get("id") != film["id"] or wanted(_title("movie", now, labels)) != role:
                continue  # changed since the list was read; the next round looks again
            _state["library"].pop("movie", None)
            _put("movie", "/movie/editor", {"movieIds": [film["id"]], "qualityProfileId": refs[role]}, session=session)
            after = _get("movie", f"/movie/{film['id']}", session=session)
            if not isinstance(after, dict) or after.get("qualityProfileId") != refs[role]:
                raise RuntimeError("Radarr did not change the profile")
            moved.append(film["title"])
            done.add(ext)
            log.info(f"Keep: moved '{_name(film)}' to the profile '{names[role]}'")
        except Exception as e:
            if favorites._out_of_time(e):
                raise
            log.error(f"Keep: could not move '{_name(film)}' to the profile '{names[role]}': {redact(e)}")
    if agreed and not dry:
        # Used up once they are done or no longer needed; a new move is asked about again.
        left = sorted([ext, role] for ext, film, role in moves if (ext, role) in agreed and ext not in done)
        if left != confirmed["films"]:
            db.set_state(conn, CONFIRMED_KEY, {**confirmed, "films": left})
    return {"moved": moved, "held": bool(held)}


# ============================================================
# VALIDATION (called by `trakt_discovery.py validate`)
# ============================================================
def validation_report(session=None):
    """[(level, label, detail)] like favorites.validation_report(); [] when off."""
    problem = _setting_problem()
    if problem:
        return [("fail", "Keep mode", f"{problem}; until it is corrected nothing changes")]
    chosen, wanted = mode(), settings.value("KEEP_MODE")
    if chosen == "off":
        return []
    out = []
    if chosen == "on":
        out.append(("ok", "Keep mode", "ON - stars and hearts change tags in Radarr and Sonarr"))
    elif wanted == "on":
        out.append(("info", "Keep mode", "KEEP_MODE is on, but DRY_RUN or FAVORITES_DRY_RUN is true, so it only logs"))
    else:
        out.append(("info", "Keep mode", "DRY RUN - logs what it would do, changes nothing"))
    problem = _tag_problem()
    if problem:
        out.append(("fail", "Keep tag", problem))
    threshold = _threshold()
    out.append(("ok", "Keep stars", f"{threshold} or more keep a title") if threshold
               else ("info", "Keep stars", "KEEP_STAR_THRESHOLD is off: stars do nothing"))
    if not favorites.FAVORITES_JELLYFIN_USER_IDS:
        out.append(("fail", "Keep hearts", "no accounts: set FAVORITES_JELLYFIN_USER_IDS or JELLYFIN_USER_IDS"))
    if not favorites.FAVORITES_ENABLED:  # else favorites reports it
        for user_id in favorites.FAVORITES_JELLYFIN_USER_IDS:
            try:
                if not (ma.jellyfin_get(f"/Users/{user_id}", session=session) or {}).get("Name"):
                    raise ValueError("no usable answer")
            except Exception:
                out.append(("fail", "Keep hearts", f"{user_id} was not found in Jellyfin: "
                                                   f"nothing is released and nothing leaves early"))
    for user_id in favorites.FAVORITES_JELLYFIN_USER_IDS:
        read = _read_account(types.SimpleNamespace(session=session), user_id)
        if read and (read["nameless"] or not read["sure"]):
            names = ", ".join(sorted(read["nameless"].values())[:5]) or "an episode without a show"
            out.append(("info", "Keep hearts", f"Jellyfin has no TMDB or TVDB number for a hearted title ({names}): "
                                               f"identify it there, or its heart protects nothing"))
    try:
        ok, owner = people.owner(ma, session=session)
        if not ok:
            out.append(("fail", "Keep star-giver", "the account in AI_PROFILE_JELLYFIN_USER was not found: "
                                                   "nothing leaves early and no heart is taken off"))
        elif owner is None:
            out.append(("info", "Keep star-giver",
                        "AI_PROFILE_JELLYFIN_USER is empty: a low star takes nobody's heart off"))
        else:
            out.append(("ok", "Keep star-giver", "found in Jellyfin"))
        if threshold and ma.SEERR_URL:
            numbers = people.seerr_numbers(ma, session=session)
            own = numbers["people"].get(people.norm(owner)) if numbers and owner else None
            bad_number = settings.problem("SEERR_USER_ID")
            if bad_number:
                out.append(("fail", "Keep requests", f"SEERR_USER_ID can't be read ({bad_number}): "
                                                     f"nothing leaves early"))
            elif numbers is None:
                out.append(("fail", "Keep requests", "Seerr did not say who is who: nothing leaves early"))
            else:
                out.append(("ok", "Keep requests", f"only titles requested by Seerr user {numbers['container']} "
                                                   f"(the container){f' or {own} (the star-giver)' if own else ''} "
                                                   f"may leave early"))
                if owner and own is None:
                    out.append(("info", "Keep requests", "the star-giver was not found in Seerr: titles they asked "
                                                         "for do not leave early"))
    except Exception as e:
        out.append(("fail", "Keep accounts", f"{type(e).__name__}: {redact(e)}"))
    if not favorites.FAVORITES_ENABLED or settings.value("KEEP_MANAGE_PROFILES"):  # else favorites reports it
        try:
            refs, problem = favorites.resolve_profiles(session=session, use_cache=False)
            names = f"'{favorites.FAVORITES_FROM_PROFILE}' and '{favorites.FAVORITES_TO_PROFILE}'"
            out.append(("ok", "Keep profiles", names) if refs else ("fail", "Keep profiles", problem))
        except Exception as e:
            out.append(("fail", "Keep profiles", f"{type(e).__name__}: {redact(e)}"))
    return out


# ============================================================
# COMMANDS
# ============================================================
def _status(conn):
    problem = _setting_problem() or _tag_problem()
    if problem:
        print(f"{problem}. Until it is corrected nothing changes.")
    print(f"Mode: {mode()}, stars that keep a title: {_threshold() or 'off'}, "
          f"film profiles: {'managed' if settings.value('KEEP_MANAGE_PROFILES') else 'not managed'}")
    rows = [dict(zip(_ROW, row)) for row in conn.execute(
        f"SELECT {', '.join(_ROW)} FROM keep_titles ORDER BY verdict, title")]
    if not rows:
        print("Nothing has been decided yet.")
    for row in rows:
        extra = ""
        if row["held"] == HELD_LEAVING:
            extra = " | HELD BACK: too many titles at once"
        elif row["held"] == HELD_HEARTS:
            extra = " | HELD BACK: its heart is gone together with others"
        elif row["applied_at"] is None:
            extra = " | not written yet"
            if row["attempts"]:
                extra += f", failed {row['attempts']} times: {row['last_error']}"
        print(f"  [{row['media_type']}] {row['title']}: {row['verdict'].replace('_', ' ')} "
              f"({WHY.get(row['reason'], row['reason'])}, {row['decided_at'][:16]}){extra}")
    held = db.get_state(conn, PROFILES_KEY)
    if held:
        why = "too many at once" if held["why"] == "many" else "no Remux file in the whole list"
        print(f"Film profiles, HELD BACK ({why}):")
        for _, title, role in held["films"]:
            print(f"  {title} -> {favorites.FAVORITES_TO_PROFILE if role == 'to' else favorites.FAVORITES_FROM_PROFILE}")
    known = {(row["media_type"], row["ext_id"]) for row in rows}
    hearts = db.get_state(conn, HEARTS_KEY) or []
    others = [key for key in hearts if tuple(key[:2]) not in known]
    if others:
        print(f"HELD BACK: {len(others)} hearts are gone from titles that are not in Radarr or Sonarr.")
    if held or hearts or any(row["held"] for row in rows):
        print("Let the held ones go with: python keep.py confirm")
    return 0


def _preview(conn):
    """A dry pass on a copy of the database in memory: nothing is written anywhere."""
    problem = _setting_problem() or _tag_problem()
    if problem:
        print(problem)
        return 1
    copy = sqlite3.connect(":memory:")
    try:
        conn.backup(copy)
        trakt_ratings.note_mode(copy, "dry-run")
        db.del_state(copy, PREVIEW_KEY)
        summary = _pass(copy, True, force=True)
        plan = db.get_state(copy, PREVIEW_KEY) or {"titles": [], "films": []}
    finally:
        copy.close()
    for entry in plan["titles"]:
        print(f"  [{entry['media_type']}] {entry['title']} {_SAYS[entry['verdict']]} ({WHY[entry['reason']]})"
              f"{' - would be held back until confirmed' if entry['held'] else ''}")
    for title in plan["films"]:
        print(f"  [movie] {title} would change its quality profile")
    if "film profiles" in summary["held"]:
        print("  More films would change their profile, held back until confirmed.")
    if plan.get("rename"):
        print(f"  {plan['rename']} kept titles would get the tag '{favorites.FAVORITES_TAG}', "
              f"the new name of FAVORITES_TAG")
    if not (plan["titles"] or plan["films"] or plan.get("rename") or summary["held"]):
        print("Nothing would change.")
    return 0


def _old_stars(conn):
    threshold = _threshold()
    if threshold is None:
        print("KEEP_STAR_THRESHOLD is off, so no star keeps a title.")
        return 0
    stars = trakt_ratings.old_hand_stars(conn)
    failed = found = 0
    for kind in APPS:
        read = _read_library(kind)
        if read is None:
            print(f"Could not read {APPS[kind][0].capitalize()}.")
            failed = 1
            continue
        for (star_kind, ext), (rating, rated_at) in sorted(stars.items()):
            if star_kind == kind and ext in read[0] and rating >= threshold:
                found += 1
                kept = " (is kept already)" if favorites.FAVORITES_TAG in read[0][ext]["tags"] else ""
                print(f"  [{kind}] {read[0][ext]['title']}: {rating} stars, {str(rated_at)[:10]}{kept}")
    print(f"{found} titles have an older star of {threshold} or more. Older stars do nothing; "
          f"give a title its star again, or a heart, to keep it.")
    return failed


def _confirm(conn):
    """Let go what a brake holds. Only notes it; the next pass does the work."""
    held = [(row[0], int(row[1]), row[2]) for row in conn.execute(
        "SELECT media_type, ext_id, held FROM keep_titles WHERE held IS NOT NULL")]
    hearts = [tuple(key) for key in db.get_state(conn, HEARTS_KEY) or []]
    films = (db.get_state(conn, PROFILES_KEY) or {}).get("films", [])
    if not held and not hearts and not films:
        print("Nothing is held back.")
        return 0
    old = db.get_state(conn, CONFIRMED_KEY) or {}
    if (_moment(old.get("at")) or _now() - timedelta(days=2)) < _now() - timedelta(hours=24):
        old = {}  # an old yes must not get a new date
    titles = {(kind, ext) for kind, ext, _ in held} | {key[:2] for key in hearts}
    note = {"at": db.iso(_now()), "titles": sorted(titles | {tuple(key) for key in old.get("titles", [])}),
            "films": sorted([ext, role] for ext, _, role in films) or old.get("films", [])}
    db.set_state(conn, CONFIRMED_KEY, note)
    with conn:
        conn.executemany("UPDATE keep_signals SET state = 'gone' WHERE media_type = ? AND ext_id = ? AND source = ? "
                         "AND account = ? AND (state = 'missing' OR (state = 'on' AND gone_since IS NOT NULL))", hearts)
        conn.execute("UPDATE keep_titles SET held = NULL")
    db.del_state(conn, HEARTS_KEY)
    db.del_state(conn, PROFILES_KEY)
    print(f"Confirmed: {len(titles)} titles, {len(films)} film profiles.")
    print("The next pass does it, within a minute; film profiles within 15 minutes." if mode() == "on"
          else "Nothing happens while KEEP_MODE is not on.")
    return 0


def _undo(conn):
    """Take `leave-early` off everywhere."""
    failed = 0
    for kind, (app, endpoint, _) in APPS.items():
        read = _read_library(kind)
        if read is None:
            print(f"Could not read {app.capitalize()}; nothing was changed there.")
            failed = 1
            continue
        ids = sorted(t["id"] for t in read[0].values() if LEAVE_TAG in t["tags"])
        tag_id = next((i for i, label in read[1].items() if label == LEAVE_TAG), None)
        if ma.DRY_RUN:
            print(f"[DRY RUN] Would take '{LEAVE_TAG}' off {len(ids)} titles in {app.capitalize()}.")
            continue
        if ids:
            wanted = db.get_state(conn, WANTED_KEY) or {}
            db.set_state(conn, WANTED_KEY, {**wanted, kind: db.iso()})
            _put(kind, f"/{endpoint}/editor", {"movieIds" if kind == "movie" else "seriesIds": ids, "tags": [tag_id],
                                               "applyTags": "remove"})
        with conn:  # what has not been written yet must not follow after this
            conn.execute("UPDATE keep_titles SET applied_at = ?, held = NULL, reason = 'undone' WHERE media_type = ? "
                         "AND verdict = 'leave_early' AND applied_at IS NULL", (db.iso(), kind))
        after = _read_library(kind) if ids else read
        left = None if after is None else sum(1 for t in after[0].values() if LEAVE_TAG in t["tags"])
        if left != 0:
            what = "could not check the result" if left is None else f"{left} titles still have the tag"
            print(f"{app.capitalize()}: {what}.")
            failed = 1
        else:
            with conn:
                conn.execute("UPDATE keep_titles SET reason = 'undone' WHERE media_type = ? "
                             "AND verdict = 'leave_early'", (kind,))
            print(f"{app.capitalize()}: took '{LEAVE_TAG}' off {len(ids)} titles.")
    return failed


COMMANDS = {"status": _status, "preview": _preview, "old-stars": _old_stars, "confirm": _confirm, "undo": _undo}


def main(argv):
    os.umask(0o007)
    args = [a for a in argv[1:] if a != "--dry-run"]  # the flag is handled by webui/overlay.py
    command = args[0] if args else "help"
    if command not in COMMANDS:
        print("Usage: python keep.py status     # what was decided, what is held back\n"
              "       python keep.py preview    # what would change now; only reads\n"
              "       python keep.py old-stars  # titles with an older star that would keep them; only reads\n"
              "       python keep.py confirm    # let go what is held back\n"
              "       python keep.py undo       # take the tag 'leave-early' off everywhere")
        return 0 if command in ("help", "--help", "-h") else 2
    conn = ma.init_db()
    try:
        if command in ("confirm", "undo"):
            if not ma.check_db_writable(conn):
                return 1
            with db.lock(LOCK, wait=75) as mine:  # a running pass may take a minute
                if not mine:
                    print("The scheduler is busy with the same titles. Try again in a minute.")
                    return 1
                return COMMANDS[command](conn)
        return COMMANDS[command](conn)
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
