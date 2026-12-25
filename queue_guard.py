#!/usr/bin/env python3
"""No release twice, and no refused download in the queue (v1.17.0).

Radarr and Sonarr can grab a release again that they imported before, and they
keep a finished download in their queue for ever when it is no better than the
file they have. This looks at both queues, on every pass of the playback loop
and before every poll's imports. Nothing is asked while QUEUE_GUARD is off.

media_automation is handed in as `api` and never imported here, except by main().

Rules that hold everywhere in here:
  - What could not be read is unknown, never "no file" and never "refused": then
    the download stays where it is.
  - A removal is noted before the request (row and REMOVING_KEY) and completed
    after it. What a crash or a lost answer leaves open is settled by the next
    pass from the history of Radarr or Sonarr, not by asking twice.
  - No request is made while a write to the database is open.

Usage: python queue_guard.py status | resume | replay
"""

import collections
import json
import logging
import os
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import requests

import alerts
import db
import settings
from security_utils import redact, safe_log

log = logging.getLogger("media-automation")

STOPPED_KEY = "queue-guard:stopped"  # app_state: {"at": time, "count": n}; from then on it only looks
LIMIT = 5                            # removals in 24 hours; one more stops it
GRACE_MINUTES = 60                   # how long a refusal lasts before the download goes

RESUMED_KEY = "queue-guard:resumed"    # app_state: {"at": time, "before": removals with that time or a later one}
REMOVING_KEY = "queue-guard:removing"  # app_state: {app: {download id: time}}, asked for but not confirmed yet
LOCK = "queue-guard"
STOPPED_ALERT, LOOP_ALERT = "queue-guard-stopped", "queue-guard-loop"
SAME_TITLE = 3                       # refusals of one film or episode in 24 hours that are worth an alert

DAY = timedelta(hours=24)
GRACE = timedelta(minutes=GRACE_MINUTES)
LOOK_AGAIN = timedelta(minutes=10)
PATIENCE = 3                         # so many failed looks in a row are repeated at the next pass, then LOOK_AGAIN

Service = collections.namedtuple("Service", "name keep_type favorite_type")
APPS = {"radarr": Service("Radarr", "movie", "movie"), "sonarr": Service("Sonarr", "show", "series")}

# trackedDownloadState of downloads that are none of our business (any more).
SKIP_STATES = {"importing", "imported", "failedpending", "failed", "ignored"}
IMPORTED = "downloadfolderimported"
DELETED = {"moviefiledeleted", "episodefiledeleted"}
FAILED = "downloadfailed"            # also written when a download is removed and blocked
# Who chose a release: only these are known not to be a person who picked it by hand.
AUTOMATIC = {"rss", "search", "userinvokedsearch", "releasepush"}
SAME = "the same release as the file you have"

NO_BETTER = ("Not an upgrade for existing movie file", "Not an upgrade for existing episode file(s)",
             "Not a quality revision upgrade for existing", "Not a Custom Format upgrade for existing")
_BY_ID_RE = re.compile(r"\bmatched to (?:the )?(?:series|movie) by id\b", re.IGNORECASE)
# What reposters hang on the name of a release. After same_name() has turned spaces into dots.
_REPOST_RE = re.compile(r"(?:\.?-\.?(?:obfuscated|asrequested|xpost|postbot|scrambled|buymore|nzbgeek|4p|whiterev))+$")

COLUMNS = ("app", "download_id", "arr_id", "episode_ids", "title", "release", "indexer", "size_bytes", "reason",
           "detail", "first_seen", "last_seen", "dry", "removed_at", "released_at")

# What this process knows about the downloads in the queues:
# (database file, app, download id) -> {"at", "look", "refused", "over", "failures", "grab"}
_seen = {}


class Unknown(Exception):
    """An answer that can not be used."""


# ------------------------------------------------------------------ small helpers
def _now():
    return datetime.now(timezone.utc)


def _time(text):
    """ISO text from Radarr, Sonarr or our own tables as an aware time, or None."""
    try:
        moment = datetime.fromisoformat(str(text).strip().replace("Z", "+00:00"))
        return (moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def _dry(api):
    return bool(api.DRY_RUN) or settings.value("DRY_RUN")


def _configured(api):
    return [app for app in APPS if getattr(api, f"{app.upper()}_URL") and getattr(api, f"{app.upper()}_API_KEY")]


def _get(api, app, endpoint, session=None):
    return {"radarr": api.radarr_get, "sonarr": api.sonarr_get}[app](endpoint, session=session)


def _delete(api, app, endpoint, session=None):
    return {"radarr": api.radarr_delete, "sonarr": api.sonarr_delete}[app](endpoint, session=session)


def _rows(conn, where="", params=()):
    return [dict(zip(COLUMNS, row)) for row in
            conn.execute(f"SELECT {', '.join(COLUMNS)} FROM queue_guard {where}", params)]


def _list(answer):
    """A plain list of records."""
    if not isinstance(answer, list) or not all(isinstance(item, dict) for item in answer):
        raise Unknown("no usable list")
    return answer


def _page(answer, size):
    """The records of one page; one with fewer records than it should have is no answer."""
    records = _list(answer.get("records") if isinstance(answer, dict) else None)
    total = answer.get("totalRecords")
    if isinstance(total, int) and len(records) < min(total, size):
        raise Unknown("only a part of the records came")
    return records


def _type(event):
    return str(event.get("eventType") or "").lower()


def _data(event):
    data = event.get("data")
    return data if isinstance(data, dict) else {}


def _number(text):
    try:
        return int(text)
    except (TypeError, ValueError):
        return None


def _episodes(row):
    """The episode ids of a row, [] for a film."""
    try:
        return list(json.loads(row["episode_ids"] or "[]"))
    except (TypeError, ValueError):
        return []


def size_text(size):
    return f"{size / 1e9:.1f} GB" if size else "size unknown"


def _name(row):
    title, release = safe_log(row["title"] or ""), safe_log(row["release"] or "")
    return f"{title} ({release})" if title else release


def over(row, moment):
    """True if the hour of a refused download was up at this (ISO) time."""
    first, moment = _time(row["first_seen"]), _time(moment)
    return first is not None and moment is not None and moment - first >= GRACE


# ----------------------------------------------------------------- setting and brake
def mode(api):
    """'off', 'dry-run' or 'on': the setting and DRY_RUN. After the brake it still
    says 'on', but only looks until resume(): ask stopped() too."""
    chosen = settings.value("QUEUE_GUARD")
    return "dry-run" if chosen == "on" and _dry(api) else chosen


def stopped(conn):
    """What the brake noted, or None."""
    return db.get_state(conn, STOPPED_KEY)


def _keep_fact(conn, key, value):
    """db.set_state() for use inside a transaction."""
    conn.execute("INSERT INTO app_state (key, value, updated_at) VALUES (?, ?, ?) "
                 "ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                 (key, json.dumps(value), db.iso(_now())))


def resume(conn):
    """Let it go on after the brake. True if it had stopped.

    One transaction and no lock, so the page never waits for a pass. A pass that
    runs just now only looks until it ends; the next one starts to count at zero."""
    stamp = db.iso(_now())
    with conn:
        if conn.execute("DELETE FROM app_state WHERE key = ?", (STOPPED_KEY,)).rowcount != 1:
            return False
        before = conn.execute("SELECT COUNT(*) FROM queue_guard WHERE removed_at >= ?", (stamp,)).fetchone()[0]
        _keep_fact(conn, RESUMED_KEY, {"at": stamp, "before": before})
    alerts.resolve(conn, STOPPED_ALERT)
    log.info("The queue guard goes on: repeated and refused downloads are removed again")
    return True


def _removals(conn, now):
    """How many downloads were removed in the last 24 hours, or since the last resume(),
    with those that were asked for and are not proven yet."""
    # A time in the future is from a clock that was wrong: it would hold the brake, or switch it off, until then.
    since, latest, last = db.iso(now - DAY), db.iso(now + LOOK_AGAIN), db.get_state(conn, RESUMED_KEY)
    resumed = last if isinstance(last, dict) and since < last["at"] <= latest else None
    open_ones = sum(1 for ids in _pending(conn).values() for at in ids.values() if not resumed or at >= resumed["at"])
    if resumed:
        return conn.execute("SELECT COUNT(*) FROM queue_guard WHERE removed_at >= ?",
                            (resumed["at"],)).fetchone()[0] - resumed["before"] + open_ones
    return conn.execute("SELECT COUNT(*) FROM queue_guard WHERE removed_at > ? AND removed_at <= ?",
                        (since, latest)).fetchone()[0] + open_ones


# --------------------------------------------------------------------- the two rules
def same_name(name):
    """A release name as it is compared. Pure."""
    text = re.sub(r"[\s._]+", ".", str(name or "").lower()).strip(".")
    return _REPOST_RE.sub("", text)


def repeat_reason(events, release, download_id, has_file, kept_at):
    """Why this download is a repeat, in one sentence, or None. Pure.

    events: Radarr's or Sonarr's history records of the film or of one episode. The import
    of a season pack carries the names of its files, so its grab says which release it was;
    kept_at: ISO time of the newest heart or star that was acted on, or None."""
    wanted, own = same_name(release), str(download_id).lower()
    if not has_file or not wanted:
        return None
    grabbed = {str(event.get("downloadId") or "").lower(): same_name(event.get("sourceTitle"))
               for event in events if _type(event) == "grabbed"}
    timeline = []
    for event in events:
        kind = _type(event)
        if kind in DELETED or (kind == IMPORTED and str(event.get("downloadId") or "").lower() != own):
            date = _time(event.get("date"))
            if date is None:
                return None  # it may have been a deletion after everything else
            # An upgrade writes both in the same second, in any order.
            timeline.append(((date.replace(microsecond=0), kind == IMPORTED, date), event))
    seen = last = None
    for (_, imported, date), event in sorted(timeline, key=lambda entry: entry[0]):
        if imported:
            last = same_name(event.get("sourceTitle"))
            if grabbed.get(str(event.get("downloadId") or "").lower()) == wanted:
                last = wanted
            if last == wanted:
                seen = date
        elif str(_data(event).get("reason") or "").lower() != "upgrade":
            seen = last = None  # deleted by a person or a cleanup tool, or missing: it may come back
    if seen is None:
        return None
    if last == wanted:
        return SAME
    if kept_at:
        kept = _time(kept_at)
        if kept is None or kept > seen:
            return None  # a title that is worth more now may get its older release back, once
    return "imported before and replaced since"


def _messages(records):
    """[(name of the file, texts)] of every message Radarr or Sonarr shows for a download."""
    out = []
    for record in records:
        if record.get("errorMessage"):
            out.append(("", [str(record["errorMessage"]).strip()]))
        for row in record.get("statusMessages") or []:
            if not isinstance(row, dict) or not isinstance(row.get("messages") or [], list):
                return [("", ["unreadable"])]
            out.append((str(row.get("title") or ""), [str(text).strip() for text in row.get("messages") or []]))
    return out


def _is_sample(name, text):
    return text.lower() == "sample" and "sample" in name.lower()


def refusal(records):
    """The text of Radarr or Sonarr if it refused this finished download only because
    it is no better, else None. Pure. records: its records in the queue."""
    for record in records:
        if (str(record.get("status")).lower() != "completed"
                or str(record.get("trackedDownloadStatus")).lower() != "warning"
                or str(record.get("trackedDownloadState")).lower() not in ("importpending", "importblocked")):
            return None
    found = None
    for name, texts in _messages(records):
        samples = [text for text in texts if _is_sample(name, text)]
        refusals = [text for text in texts if text.startswith(NO_BETTER)]
        if len(samples) + len(refusals) != len(texts):
            return None  # an allow-list: whatever else it says, a person has to look
        if refusals and not samples and found is None:
            found = refusals[0][:500]
    return found


def _has_other_text(records):
    """True if a message says something this module does not know. The block "matched by
    ID" is known: without us such a repeat would be imported past all checks."""
    return any(not (_is_sample(name, text) or text.startswith(NO_BETTER) or _BY_ID_RE.search(text))
               for name, texts in _messages(records) for text in texts)


# ------------------------------------------------------------------------- one pass
class _Pass:
    def __init__(self, conn, api, chosen, session, stop_event):
        self.conn, self.api, self.session, self.stop_event = conn, api, session, stop_event
        self.live = chosen == "on"          # False in a dry run
        self.look = not self.live or stopped(conn) is not None  # nothing is removed
        self.removed = 0
        self.file = next((row[2] for row in conn.execute("PRAGMA database_list") if row[1] == "main"), "")
        self.rows = {}                      # download id -> row, of the app that is looked at

    def get(self, app, endpoint):
        return _get(self.api, app, endpoint, self.session)

    def stopping(self):
        return self.stop_event is not None and self.stop_event.is_set()

    def would(self):
        return "The queue guard has stopped, it would remove" if self.live else "[DRY RUN] Would remove"


class _Download:
    """One download in the queue of an app: all its records."""

    def __init__(self, app, download_id, records):
        self.app, self.id, self.records = app, download_id, records
        self.title = None
        first = records[0]
        self.arr_id = first.get("movieId" if app == "radarr" else "seriesId")
        self.targets = [self.arr_id] if app == "radarr" else sorted({r.get("episodeId") for r in records} - {None})
        # Every record must say what it is for, or a part of the download is unknown to us.
        self.clear = bool(self.arr_id and self.targets) and all(
            r.get("movieId") == self.arr_id if app == "radarr" else
            r.get("seriesId") == self.arr_id and r.get("episodeId") for r in records)

    def skipped(self):
        return any(str(r.get("trackedDownloadState")).lower() in SKIP_STATES for r in self.records)


def _grouped(app, queue):
    groups = {}
    for record in queue:
        if record.get("downloadId"):
            groups.setdefault(str(record["downloadId"]), []).append(record)
    return {download_id: _Download(app, download_id, records) for download_id, records in groups.items()}


def _write(conn, row):
    """Store a row; one of a removed download stays as it is. For use inside a transaction."""
    conn.execute(f"INSERT INTO queue_guard ({', '.join(COLUMNS)}) VALUES ({', '.join('?' * len(COLUMNS))}) "
                 f"ON CONFLICT(app, download_id) DO UPDATE SET "
                 f"{', '.join(f'{name} = excluded.{name}' for name in COLUMNS[2:])} "
                 f"WHERE queue_guard.removed_at IS NULL", [row[name] for name in COLUMNS])


def _drop(p, app, download_id):
    """Forget a download that waits no more. Never one that was removed."""
    if p.rows.pop(download_id, None) is not None:
        with p.conn:
            p.conn.execute("DELETE FROM queue_guard WHERE app = ? AND download_id = ? AND removed_at IS NULL",
                           (app, download_id))


# ---- removals that were not confirmed
def _pending(conn, app=None):
    """{app: {download id: time}}, or the part of one app."""
    facts = db.get_state(conn, REMOVING_KEY) or {}
    return facts if app is None else facts.get(app) or {}


def _set_pending(conn, app, download_id, stamp):
    """Note or (stamp None) forget an open removal. For use inside a transaction."""
    facts = _pending(conn)
    mine = facts.setdefault(app, {})
    mine.pop(download_id, None)
    if stamp:
        mine[download_id] = stamp
    if any(facts.values()):
        _keep_fact(conn, REMOVING_KEY, facts)
    else:
        conn.execute("DELETE FROM app_state WHERE key = ?", (REMOVING_KEY,))


def _complete(p, app, download_id, stamp):
    with p.conn:
        p.conn.execute("UPDATE queue_guard SET removed_at = ?, last_seen = MAX(last_seen, ?), dry = 0 WHERE app = ? "
                       "AND download_id = ? AND removed_at IS NULL", (stamp, stamp, app, download_id))
        _set_pending(p.conn, app, download_id, None)
    row = p.rows.get(download_id)
    if row:
        row["removed_at"] = stamp


def _settle(p, app, groups):
    """What became of removals whose answer never came. Returns the ids that are still open."""
    still_open = set()
    for download_id, asked_at in _pending(p.conn, app).items():
        try:
            events = _page(p.get(app, f"/history?page=1&pageSize=100&downloadId={quote(download_id, safe='')}"), 100)
        except (p.api.BudgetExceeded, requests.exceptions.ConnectionError, requests.exceptions.Timeout):
            raise
        except Exception as e:
            log.warning(f"Could not check whether {APPS[app].name} removed a download: {redact(e)}")
            still_open.add(download_id)
            continue
        imported = any(_type(event) == IMPORTED and str(event.get("date") or "") >= asked_at[:19] for event in events)
        # Only this event proves a removal. A queue without the download does not: Radarr and Sonarr
        # show an empty one after a start and while they can't reach SABnzbd.
        if any(_type(event) == FAILED for event in events):
            _complete(p, app, download_id, asked_at)
            row = p.rows.get(download_id)
            if row:
                log.info(f"{APPS[app].name} had removed {_name(row)}")
                p.removed += 1
            continue
        # On its way out, being imported after all, or not listed: a day to find out.
        waits = groups[download_id].skipped() if download_id in groups else not imported
        if waits and abs(_now() - (_time(asked_at) or _now())) < DAY:
            still_open.add(download_id)
            continue
        # The request did not arrive. If it is still listed, it is judged again like a new one.
        with p.conn:
            _set_pending(p.conn, app, download_id, None)
        if download_id not in groups:
            _drop(p, app, download_id)
    return still_open


# ---- judging one download
def _automatic(grabs):
    return all(str(_data(grab).get("releaseSource") or "").lower() in AUTOMATIC for grab in grabs)


def _grab(p, d):
    """{"release", "indexer", "size"} of the grab, None if this download is not ours to
    judge: picked by hand, or not grabbed by the app at all."""
    records = _page(p.get(d.app, f"/history?page=1&pageSize=50&downloadId={quote(d.id, safe='')}&eventType=1"), 50)
    if not records or not _automatic(records):
        return None
    first = records[0]
    if not str(first.get("sourceTitle") or "").strip():
        return None
    return {"release": str(first["sourceTitle"]), "indexer": _data(first).get("indexer"),
            "size": _number(_data(first).get("size"))}


def _item(api, app, number, session=None):
    """The film or episode as it is now."""
    item = _get(api, app, f"/{'movie' if app == 'radarr' else 'episode'}/{number}", session)
    if not isinstance(item, dict) or not isinstance(item.get("hasFile"), bool):
        raise Unknown("it does not say whether there is a file")
    return item


def _all_have_files(p, d):
    """In one request, however large the pack is."""
    if d.app == "radarr":
        return _item(p.api, d.app, d.arr_id, p.session)["hasFile"]
    found = {episode.get("id"): episode.get("hasFile") for episode in
             _list(p.get(d.app, "/episode?" + "&".join(f"episodeIds={number}" for number in d.targets)))}
    if not all(isinstance(found.get(number), bool) for number in d.targets):
        raise Unknown("it does not say which episodes have a file")
    return all(found[number] for number in d.targets)


def _events(api, app, number, session=None):
    """The history of a film or of one episode."""
    if app == "radarr":
        return _list(_get(api, app, f"/history/movie?movieId={number}", session))
    return _page(_get(api, app, f"/history?episodeId={number}&pageSize=100&page=1", session), 100)


def _kept_at(conn, app, arr_id, tmdb_id=None):
    """When the newest heart or star of the title was acted on, or None."""
    times = []
    for table, column, kind in (("keep_titles", "kept_since", APPS[app].keep_type),
                                ("favorite_items", "processed_at", APPS[app].favorite_type)):
        try:
            times += conn.execute(f"SELECT {column} FROM {table} WHERE media_type = ? AND {column} IS NOT NULL "
                                  f"AND (arr_id = ? OR ext_id = ?)", (kind, arr_id, tmdb_id)).fetchall()
        except sqlite3.OperationalError as e:
            if "no such table" not in str(e):  # there was never a heart
                raise
    newest = max((moment for moment in (_time(row[0]) for row in times) if moment), default=None)
    return newest and newest.isoformat()


def _judge(p, d, grab):
    """('repeat' | 'refused', why) or None: leave it alone."""
    refused = refusal(d.records)
    repeat = not _has_other_text(d.records)  # still possible
    detail = None
    for number in d.targets:
        if not repeat and not refused:
            return None
        item = _item(p.api, d.app, number, p.session)
        d.title = d.title or (item.get("title") if d.app == "radarr" else (item.get("series") or {}).get("title"))
        if not item["hasFile"]:
            return None  # both rules need a file, for every episode
        if repeat:
            kept = _kept_at(p.conn, d.app, d.arr_id, item.get("tmdbId") if d.app == "radarr" else None)
            why = repeat_reason(_events(p.api, d.app, number, p.session), grab["release"], d.id, True, kept)
            repeat, detail = bool(why), detail or why
    if repeat:
        return "repeat", detail
    return ("refused", refused) if refused else None


def _find_title(p, d):
    """The name of the show, if the episode did not bring it. Only for people, so it may fail."""
    d.title = d.title or (p.rows.get(d.id) or {}).get("title")
    if d.title or d.app == "radarr":
        return
    try:
        show = p.get(d.app, f"/series/{d.arr_id}")
        d.title = show.get("title") if isinstance(show, dict) else None
    except p.api.BudgetExceeded:
        raise
    except Exception as e:
        log.debug(f"Could not read the name of a show: {redact(e)}")


def _new_row(d, grab, reason, detail, first_seen, stamp, dry):
    return {"app": d.app, "download_id": d.id, "arr_id": d.arr_id,
            "episode_ids": json.dumps(d.targets) if d.app == "sonarr" else None, "title": d.title,
            "release": grab["release"], "indexer": grab["indexer"], "size_bytes": grab["size"], "reason": reason,
            "detail": detail, "first_seen": first_seen, "last_seen": stamp, "dry": int(dry),
            "removed_at": None, "released_at": None}


def _note(p, d, grab, reason, detail):
    """Store what was found, say it once, and return the row."""
    old, stamp = p.rows.get(d.id), db.iso(_now())
    # A dry run leaves dry rows only. After the brake a refused download keeps its place and its hour.
    dry = p.look and not (p.live and old and not old["dry"] and old["reason"] == reason == "refused")
    # A real pass judges afresh what a dry run had noted.
    fresh = old is None or old["reason"] != reason or bool(old["dry"] and not dry)
    row = _new_row(d, grab, reason, detail, stamp if fresh else min(old["first_seen"], stamp), stamp, dry)
    with p.conn:
        _write(p.conn, row)
    p.rows[d.id] = row
    app = APPS[d.app].name
    if reason == "refused" and fresh:
        log.info(f"{app} refused {_name(row)}: {safe_log(detail).rstrip('.')}. "
                 + ("It goes in an hour if nothing changes" if not p.look else "Nothing is removed for now"))
    due = reason == "repeat" or over(row, stamp)
    was_due = not fresh and (reason == "repeat" or over(old, old["last_seen"]))
    if p.look and due and not was_due:
        log.info(f"{p.would()} from {app}: {_name(row)}, {size_text(row['size_bytes'])}: {safe_log(detail)}")
    return row


def _stop(p, count):
    """The brake: from now on only look."""
    db.set_state(p.conn, STOPPED_KEY, {"at": db.iso(_now()), "count": count})
    p.look = True
    log.warning(f"The queue guard has stopped: {count} downloads were removed within 24 hours. It only looks until you "
                f"let it go on, with the button on the page Downloads or `python queue_guard.py resume`")


def _remove(p, d, grab, reason, detail):
    """Take one download out of the queue, and block its release."""
    if mode(p.api) != "on":  # switched off a moment ago
        return
    count = _removals(p.conn, _now())
    if count >= LIMIT:
        _stop(p, count)
        if reason == "repeat":
            _note(p, d, grab, reason, detail)
        return
    # The queue was read at the start of the pass; it may have moved on.
    queue = p.api.arr_queue(d.app, session=p.session)
    if queue is None:
        raise Unknown("its queue could not be read again")
    now = _grouped(d.app, queue).get(d.id)
    if now is None:
        _drop(p, d.app, d.id)
        return
    if now.skipped():
        return
    if now.targets != d.targets or not (refusal(now.records) if reason == "refused" else
                                        not _has_other_text(now.records)):
        _drop(p, d.app, d.id)
        return
    if not _all_have_files(p, d):
        _drop(p, d.app, d.id)  # its file was deleted a moment ago
        return
    record_id = now.records[0].get("id")
    if record_id is None:
        raise Unknown("its record has no id")

    old, stamp = p.rows.get(d.id), db.iso(_now())
    row = _new_row(d, grab, reason, detail, old["first_seen"] if old and not old["dry"] else stamp, stamp, False)
    with p.conn:
        _write(p.conn, row)
        _set_pending(p.conn, d.app, d.id, stamp)
    p.rows[d.id] = row
    # Without blocklist the same post comes back over RSS; without skipRedownload a new search starts at once.
    # One try: a lost answer does not mean that nothing happened. _settle() finds out. The apps delete the
    # files before they answer, so it may take a while.
    with p.api.call_policy(30, timeout=30, retries=1):
        answer = _delete(p.api, d.app, f"/queue/{record_id}?removeFromClient=true&blocklist=true&skipRedownload=true",
                         p.session)
    if answer is None:  # DRY_RUN: nothing was sent
        with p.conn:
            _set_pending(p.conn, d.app, d.id, None)
        return
    if answer == {}:  # "not found": also said while the queue is empty for a moment, so _settle() finds out
        return
    _complete(p, d.app, d.id, db.iso(_now()))
    p.removed += 1
    log.info(f"Removed a {'repeated' if reason == 'repeat' else 'refused'} download from {APPS[d.app].name}: "
             f"{_name(row)}, {size_text(row['size_bytes'])}: {safe_log(detail)}")


def _look_at(p, d, known):
    known["over"] = False
    if "grab" not in known:
        known["grab"] = _grab(p, d)
    grab = known["grab"]
    found = _judge(p, d, grab) if grab else None
    if found is None:
        _drop(p, d.app, d.id)
        return
    _find_title(p, d)
    if p.look or found[0] == "refused":
        row = _note(p, d, grab, *found)
        known["over"] = found[0] == "refused" and over(row, db.iso(_now()))
        if p.look or not known["over"]:
            return
    _remove(p, d, grab, *found)


# ---- which downloads are looked at
def _is_due(p, d, known):
    """New, looked at 10 minutes ago, or something about it is different now."""
    if known.get("grab", True) is None:
        return False  # picked by hand: never again
    if "at" not in known or known["look"] != p.look or known["refused"] != bool(refusal(d.records)):
        return True
    row = p.rows.get(d.id)
    if row and row["reason"] == "refused" and not known["over"] and over(row, db.iso(_now())):
        return True
    if 0 < known["failures"] < PATIENCE:
        return True
    return abs(_now() - known["at"]) >= LOOK_AGAIN  # abs: somebody may have set the clock back


def _tidy(p, app, groups, still_open):
    """Forget what has left the queue. A dry run keeps what it would have removed, for the page."""
    for key in [key for key in _seen if key[:2] == (p.file, app) and key[2] not in groups]:
        del _seen[key]
    for download_id, row in list(p.rows.items()):
        would_be_gone = row["dry"] and (row["reason"] == "repeat" or over(row, row["last_seen"]))
        if not (row["removed_at"] or would_be_gone or download_id in groups or download_id in still_open):
            _drop(p, app, download_id)


def _check_app(p, app):
    p.rows = {row["download_id"]: row for row in _rows(p.conn, "WHERE app = ?", (app,))}
    # A refusal nobody has looked at for a day is not an hour of waiting.
    for download_id, row in list(p.rows.items()):
        if (not row["removed_at"] and not row["dry"] and row["last_seen"] < db.iso(_now() - DAY)
                and download_id not in _pending(p.conn, app)):
            _drop(p, app, download_id)
    queue = p.api.arr_queue(app, session=p.session)
    if queue is None:
        return
    groups = _grouped(app, queue)
    still_open = _settle(p, app, groups)
    _tidy(p, app, groups, still_open)

    due = []
    for d in groups.values():
        row = p.rows.get(d.id)
        # A removed one can stay listed for a pass or two.
        if d.skipped() or not d.clear or d.id in still_open or (row and row["removed_at"]):
            continue
        if row and row["reason"] == "refused" and not refusal(d.records):
            _drop(p, app, d.id)  # the refusal is gone; a later one waits a new hour
        known = _seen.setdefault((p.file, app, d.id), {"failures": 0, "over": False})
        if _is_due(p, d, known):
            due.append((d, known))
    # What failed before goes last, or one slow download would keep the others from being looked at.
    for d, known in sorted(due, key=lambda entry: entry[1]["failures"]):
        if p.stopping():
            return
        failed = True
        try:
            _look_at(p, d, known)
            failed = False
        except (p.api.BudgetExceeded, requests.exceptions.ConnectionError, requests.exceptions.Timeout, sqlite3.Error):
            raise
        except Exception as e:
            if not known["failures"]:
                log.warning(f"Could not judge a download of {APPS[app].name}, so it stays: {redact(e)}")
        finally:
            known.update(at=_now(), look=p.look, refused=bool(refusal(d.records)),
                         failures=known["failures"] + 1 if failed else 0)


def _report(p):
    """Alerts, from what is stored, so a pass that was cut off only sends them later."""
    if not p.live:
        return
    if stopped(p.conn) is not None:
        alerts.notify(p.conn, STOPPED_ALERT, "Many downloads were removed, so this has stopped",
                      f"Cascade Media removed {LIMIT} repeated or refused downloads within 24 hours and found one more. "
                      f"That is unusual, so it only looks from now on and removes nothing. Look at the list on the page "
                      f"Downloads. If it is right, press 'Let it go on' there, or run\n"
                      f"  docker exec cascade-media python queue_guard.py resume",
                      repeat_hours=24 * 365)
    else:
        alerts.resolve(p.conn, STOPPED_ALERT)
    refused = collections.Counter()
    for row in _rows(p.conn, "WHERE removed_at > ? AND removed_at <= ?",
                     (db.iso(_now() - DAY), db.iso(_now() + LOOK_AGAIN))):
        refused.update((row["app"], row["arr_id"], episode) for episode in _episodes(row) or [None])
    if any(times >= SAME_TITLE for times in refused.values()):
        alerts.notify(p.conn, LOOP_ALERT, "The same title was refused three times",
                      f"Within 24 hours, {SAME_TITLE} downloads of the same film or episode were removed because you "
                      f"had the release already or it was no better. Something keeps grabbing it. The page Downloads "
                      f"names it; look at its quality profile in Radarr or Sonarr.")
    else:
        alerts.resolve(p.conn, LOOP_ALERT)


def check(conn, api, session=None, stop_event=None):
    """One pass over both queues. Returns the number of downloads removed.

    The loop and a poll can meet here, so there is a lock: whoever does not get it
    leaves the work to the other. A used-up time limit (BudgetExceeded) is raised
    once everything is stored; the next pass goes on."""
    chosen = mode(api)
    if chosen == "off":
        return 0
    with db.lock(LOCK) as mine:
        if not mine:
            return 0
        p = _Pass(conn, api, chosen, session, stop_event)
        for app in _configured(api):
            if p.stopping():
                break
            try:
                _check_app(p, app)
            except api.BudgetExceeded:
                raise
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                log.warning(f"{APPS[app].name} stopped answering; its queue is looked at again at the next pass: "
                            f"{redact(e)}")
        _report(p)
        return p.removed


# --------------------------------------------------------------------- housekeeping
def _without_file(api, row, files):
    """True if the film, or every episode of the download, has no file any more."""
    targets = [row["arr_id"]] if row["app"] == "radarr" else _episodes(row)
    for number in targets:
        if number not in files:
            try:
                files[number] = _item(api, row["app"], number)["hasFile"]
            except requests.exceptions.HTTPError as e:
                if getattr(e.response, "status_code", None) != 404:
                    raise
                files[number] = False  # the title itself is gone
        if files[number]:
            return False
    return bool(targets)


def _blocklist(api, app, arr_id, session=None):
    if app == "radarr":
        return _list(_get(api, app, f"/blocklist/movie?movieId={arr_id}", session))
    entries, page = [], 1
    while True:
        answer = _get(api, app, f"/blocklist?seriesIds={arr_id}&page={page}&pageSize=200")
        records = _list(answer.get("records") if isinstance(answer, dict) else None)
        entries += records
        if len(records) < 200 or page * 200 >= (_number(answer.get("totalRecords")) or 0):
            return entries
        page += 1


def _is_ours(entry, row):
    """What Radarr or Sonarr blocked itself, or a person by hand at another time, stays blocked.
    A person's block has the same text as ours, so the time decides."""
    message, at, removed = str(entry.get("message") or "").lower(), _time(entry.get("date")), _time(row["removed_at"])
    same_post = not (entry.get("indexer") and row["indexer"]) or entry["indexer"] == row["indexer"]
    return (entry.get("sourceTitle") == row["release"] and (not message or "manually" in message) and same_post
            and at is not None and removed is not None and abs(at - removed) <= LOOK_AGAIN)


def _unblock(conn, api, app, arr_id, rows, why, session=None):
    """Take the blocks of these removed downloads back."""
    entries = _blocklist(api, app, arr_id, session) if rows else []
    for row in rows:
        if _dry(api) or settings.value("QUEUE_GUARD") == "dry-run":
            log.info(f"[DRY RUN] Would let {_name(row)} come again: {why}")
            continue
        ids = [entry["id"] for entry in entries if _is_ours(entry, row)]
        if any([_delete(api, app, f"/blocklist/{number}", session) is None for number in ids]):
            continue
        with conn:
            conn.execute("UPDATE queue_guard SET released_at = ? WHERE app = ? AND download_id = ?",
                         (db.iso(_now()), app, row["download_id"]))
        log.info(f"{_name(row)} may come again: {why}")


_BLOCKED = "WHERE app = ? AND removed_at IS NOT NULL AND released_at IS NULL AND arr_id IS NOT NULL"


def _wanted_again(api, row, session=None):
    """A heart or star allows an older release once more, not the one that is the file
    now. Which one that is may have changed since the removal."""
    try:
        return any(repeat_reason(_events(api, row["app"], number, session), row["release"], row["download_id"], True,
                                 None) != SAME for number in _episodes(row) or [row["arr_id"]])
    except (Unknown, requests.exceptions.HTTPError) as e:
        log.warning(f"Could not tell which release of {_name(row)} is there, so its block stays: {redact(e)}")
        return False


def before_search(conn, api, arr_id, wanted=False, session=None):
    """A film is searched because of a heart or a star: what was removed before that may come again.
    wanted: the heart or star is new and not stored yet. Never stops the search."""
    try:
        rows = _rows(conn, f"{_BLOCKED} AND arr_id = ?", ("radarr", arr_id))
        kept = _now() if wanted else rows and _time(_kept_at(conn, "radarr", arr_id))
        rows = [row for row in rows if kept and (wanted or kept > _time(row["removed_at"]))
                and _wanted_again(api, row, session)]
        _unblock(conn, api, "radarr", arr_id, rows, "the film has a new heart or star", session)
    except api.BudgetExceeded:
        raise
    except Exception as e:
        log.warning(f"Could not take back the blocks of a film in Radarr: {redact(e)}")


def release_blocks(conn, api):
    """Housekeeping, once a day: a removed release may come again once the title has no file any
    more, or got a heart or a star since. Asks nothing while nothing was ever removed."""
    for app in _configured(api):
        titles = {}
        for row in _rows(conn, f"{_BLOCKED} ORDER BY removed_at", (app,)):
            titles.setdefault(row["arr_id"], []).append(row)
        for arr_id, rows in titles.items():
            try:
                files, kept = {}, _time(_kept_at(conn, app, arr_id))
                again = [row for row in rows if kept and kept > _time(row["removed_at"])
                         and _wanted_again(api, row)]
                _unblock(conn, api, app, arr_id, again, "the title has a new heart or star")
                _unblock(conn, api, app, arr_id, [row for row in rows if row not in again
                                                  and _without_file(api, row, files)], "the title has no file any more")
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout, sqlite3.Error):
                raise
            except Exception as e:
                log.warning(f"Could not check the blocks of a title in {APPS[app].name}: {redact(e)}")


# ------------------------------------------------------------------------- commands
def _slim(event):
    """Only what the rule and the count need: a long history must fit into memory."""
    data = _data(event)
    return {"eventType": event.get("eventType"), "date": event.get("date"), "sourceTitle": event.get("sourceTitle"),
            "downloadId": event.get("downloadId"), "episodeId": event.get("episodeId"),
            "data": {key: data[key] for key in ("reason", "releaseSource", "size") if key in data}}


def _whole_history(api, app, arr_id):
    if app == "radarr":
        return [_slim(event) for event in _list(_get(api, app, f"/history/movie?movieId={arr_id}"))]
    events, page = [], 1
    while True:
        answer = _get(api, app, f"/history?seriesIds={arr_id}&page={page}&pageSize=200")
        records = _list(answer.get("records") if isinstance(answer, dict) else None)
        events += [_slim(event) for event in records]
        if len(records) < 200 or page * 200 >= (_number(answer.get("totalRecords")) or 0):
            return events
        page += 1


def _replay_title(events):
    """(downloads, how many the rule would have refused, their size) of one title. Pure."""
    by_episode, downloads = {}, {}
    for event in events:
        by_episode.setdefault(event["episodeId"], []).append(event)
        if _type(event) == "grabbed" and event["downloadId"] and _time(event["date"]):
            downloads.setdefault(event["downloadId"], []).append(event)
    refused = size = 0
    for download_id, grabs in downloads.items():
        at = min(_time(grab["date"]) for grab in grabs)
        if not _automatic(grabs):
            continue
        # A file that was there at the time: a deletion in the history makes the rule forget anyway.
        if all(repeat_reason([e for e in by_episode[grab["episodeId"]] if (_time(e["date"]) or at) <= at],
                             grab["sourceTitle"], download_id, True, None) for grab in grabs):
            refused += 1
            size += _number(grabs[0]["data"].get("size")) or 0
    return len(downloads), refused, size


def replay(api, out=print):
    """What the repeat rule would have refused in the past. Only reads. Returns {app: count}."""
    counts = {}
    for app in _configured(api):
        name, downloads, refused, size, unread = APPS[app].name, 0, 0, 0, 0
        try:
            titles = [(item["id"], item.get("title")) for item in
                      _list(_get(api, app, "/movie" if app == "radarr" else "/series"))]
        except Exception as e:
            out(f"{name}: the list of titles could not be read: {redact(e)}")
            continue
        for arr_id, title in titles:
            try:
                found = _replay_title(_whole_history(api, app, arr_id))
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
                out(f"{name} stopped answering, so its numbers are not complete: {redact(e)}")
                break
            except Exception:
                unread += 1
                continue
            if found[1]:
                out(f"  {name}: {safe_log(title)}: {found[1]} of {found[0]} downloads, {size_text(found[2])}")
            downloads, refused, size = downloads + found[0], refused + found[1], size + found[2]
        out(f"{name}: {refused} of {downloads} past downloads were repeats and would have been refused"
            f"{f', {size_text(size)}' if size else ''}."
            f"{f' The history of {unread} titles could not be read.' if unread else ''}")
        counts[app] = refused
    return counts


def _status(conn, api):
    print(f"Mode: {mode(api)}")
    brake = stopped(conn)
    if brake:
        print(f"STOPPED at {brake.get('at')} after {brake.get('count')} removals within 24 hours. It only looks. "
              f"Let it go on with: python queue_guard.py resume")
    waiting = _rows(conn, "WHERE removed_at IS NULL ORDER BY first_seen")
    for row in waiting:
        what = "only noted in a dry run" if row["dry"] else "waits for its hour"
        print(f"  [{APPS[row['app']].name}] {_name(row)}: {row['reason']}, {what}, since {row['first_seen'][:16]}")
    gone = _rows(conn, "WHERE removed_at IS NOT NULL ORDER BY removed_at DESC LIMIT 20")
    print("Last removals:" if gone else "Nothing has been removed yet.")
    for row in gone:
        print(f"  {row['removed_at'][:16]} [{APPS[row['app']].name}] {_name(row)}, {size_text(row['size_bytes'])}: "
              f"{safe_log(row['detail'])}")


def main(argv):
    os.umask(0o007)
    args = [a for a in argv[1:] if a != "--dry-run"]  # the flag is handled by webui/overlay.py
    command = args[0] if args else "help"
    if command not in ("status", "resume", "replay"):
        print("Usage: python queue_guard.py status   # what was removed, what waits\n"
              "       python queue_guard.py resume   # let it go on after it has stopped\n"
              "       python queue_guard.py replay   # how many past downloads were repeats; only reads")
        return 0 if command in ("help", "--help", "-h") else 2
    import media_automation as api
    if command == "replay":
        if not _configured(api):
            print("Neither Radarr nor Sonarr is set up.")
        replay(api)
        return 0
    conn = db.connect()
    try:
        if command == "status":
            _status(conn, api)
        elif not resume(conn):
            print("It had not stopped.")
        else:
            print("It goes on at the next check, within a minute." if mode(api) == "on"
                  else "Done, but nothing is removed while QUEUE_GUARD is not on.")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
