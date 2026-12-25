#!/usr/bin/env python3
"""Favorites job (v1.12.0): a Jellyfin heart protects a title and upgrades a movie.

When a tracked Jellyfin user favorites ("hearts") something, for example on
Jellyfin's web page or in its phone app, this job:

  * MOVIE on the "from" quality profile  -> switches it to the "to" profile,
    adds the favorites tag, sets it monitored, runs one MoviesSearch, and then
    raises the resulting download's SABnzbd priority once Radarr grabs it.
  * MOVIE on any other profile           -> adds the favorites tag only.
  * SERIES (or a hearted season/episode) -> adds the favorites tag to the whole
    series in Sonarr. TV quality is never changed and nothing is searched.

A Jellyfin favorite is a per-user flag, not a tag, so nothing downstream can see
it. The tag this job writes is what a cleanup tool (e.g. Maintainerr)
can key on.

Rules:
  - Never downgrades: only a movie that is currently on the "from" profile is moved.
  - This job alone does nothing when a heart is taken off. With KEEP_MODE on,
    keep.py ends the protection then; without it the tag stays.
  - Idempotent: every handled title is recorded in the `favorite_items` table
    (same SQLite DB) and is not handled again while its row is there. Only
    keep.py forgets a row, once the protection has ended; a heart given after
    that is a new one.
  - Dry run (FAVORITES_DRY_RUN, default true, or the global DRY_RUN) makes no
    Radarr/Sonarr/SABnzbd write and writes no DB state; it logs what it would do.
  - Profiles and the tag are resolved by NAME from config, never by id.

Runs inside the scheduler's in-process playback loop (same thread, same sqlite
connection and requests.Session), so a heart is noticed within one interval.
media_automation is imported for its API helpers; media_automation never
imports this module.
"""

import json
import logging
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

import alerts
import db
import media_automation as ma
import queue_guard
from security_utils import redact, safe_log

log = logging.getLogger("favorites")


# ============================================================
# CONFIGURATION
# ============================================================
def _env_bool(key, default):
    return os.getenv(key, default).strip().lower() == "true"


def _env_list(key):
    """Comma-separated env list; a trailing ' # comment' is ignored."""
    raw = re.sub(r"\s+#.*$", "", os.getenv(key, ""))
    return [part.strip() for part in raw.split(",") if part.strip()]


FAVORITES_ENABLED = _env_bool("FAVORITES_ENABLED", "false")
# Defaults to true on purpose: enabling the job first shows what it would do.
FAVORITES_DRY_RUN = _env_bool("FAVORITES_DRY_RUN", "true")
# Radarr quality profile names. Both are required once the job is enabled.
FAVORITES_FROM_PROFILE = os.getenv("FAVORITES_FROM_PROFILE", "").strip()
FAVORITES_TO_PROFILE = os.getenv("FAVORITES_TO_PROFILE", "").strip()
FAVORITES_TAG = os.getenv("FAVORITES_TAG", "favorites").strip().lower()
FAVORITES_TAG_SERIES = _env_bool("FAVORITES_TAG_SERIES", "true")
FAVORITES_SAB_PRIORITY = os.getenv("FAVORITES_SAB_PRIORITY", "high").strip().lower()
FAVORITES_CHECK_INTERVAL_SECONDS = ma.get_int_env("FAVORITES_CHECK_INTERVAL_SECONDS", 45)
# Users whose favorites count. Empty -> the same users the cascade tracks.
FAVORITES_JELLYFIN_USER_IDS = _env_list("FAVORITES_JELLYFIN_USER_IDS") or list(ma.JELLYFIN_USER_IDS)

SAB_PRIORITIES = {"low": -1, "normal": 0, "high": 1, "force": 2}
_SAB_LABEL_RANK = {"low": -1, "normal": 0, "high": 1, "force": 2}
_TAG_RE = re.compile(r"^[a-z0-9-]+$")  # the only characters Radarr/Sonarr accept

# How long an upgraded movie's download is watched for, so a release Radarr
# grabs later (via its RSS sync) still gets its priority raised.
PRIORITY_WATCH_DAYS = 30
# A freshly searched movie is checked every pass; after this, only every
# PRIORITY_SLOW_SECONDS, so a Remux that takes weeks to appear costs ~nothing.
PRIORITY_FAST_WINDOW_SECONDS = 30 * 60
PRIORITY_SLOW_SECONDS = 5 * 60
# A favorite with no Radarr/Sonarr match is re-checked at most this often.
UNMATCHED_RECHECK_SECONDS = 15 * 60
SEARCH_RETRY_SECONDS = 5 * 60
REFS_TTL_SECONDS = 10 * 60
ALERT_COOLDOWN_SECONDS = 24 * 3600

FOUND_TAGS_KEY = "favorites:found-tag"  # app_state: [[media_type, ext_id]], see _note_found_tag()
WRITING_TAG_KEY = "favorites:writing-tag"  # app_state: {"movie:1001": time}, see _note_writing_tag()

# Per-process state. Only the single loop thread (or the CLI) touches it.
_state = {
    "last_check": None,       # monotonic time of the last pass
    "last_slow_priority": None,
    "refs": None,             # (expires_monotonic, {"from": id, "to": id})
    "user_names": {},         # user id -> display name
    "unmatched": {},          # (media_type, ext_id) -> monotonic time last seen unmatched
    "moving": set(),          # TMDB ids sent to the "to" profile, not yet recorded as done
    "dry_logged": set(),      # (media_type, ext_id) already reported in dry run
    "search_retry": {},       # ext_id -> monotonic time of last retry
    "alerts": {},             # key -> monotonic time last sent
    "warned": {},             # key -> monotonic time last logged
}


def reset_state():
    """Forget all per-process caches (tests, and the CLI's fresh pass)."""
    _state.update(last_check=None, last_slow_priority=None, refs=None,
                  user_names={}, unmatched={}, moving=set(), dry_logged=set(), search_retry={},
                  alerts={}, warned={})


def is_dry_run():
    return FAVORITES_DRY_RUN or ma.DRY_RUN


def describe():
    """One line for the scheduler's startup banner."""
    if not FAVORITES_ENABLED:
        return "disabled"
    mode = "DRY RUN (logs only)" if is_dry_run() else "LIVE"
    return (f"enabled, {mode}; '{FAVORITES_FROM_PROFILE or '?'}' -> "
            f"'{FAVORITES_TO_PROFILE or '?'}', tag '{FAVORITES_TAG}', "
            f"every {max(FAVORITES_CHECK_INTERVAL_SECONDS, 1)}s")


def _now_iso():
    return datetime.now(timezone.utc).isoformat()


def _norm(name):
    return " ".join(str(name).split()).casefold()


# ============================================================
# ALERTS + RATE-LIMITED LOGGING
# ============================================================
def _warn_every(key, message, every=UNMATCHED_RECHECK_SECONDS, level=logging.WARNING):
    """Log `message` at most once per `every` seconds for `key` — the loop runs
    every ~45s and a persistent failure must not flood the log."""
    now = time.monotonic()
    last = _state["warned"].get(key)
    if last is None or now - last >= every:
        _state["warned"][key] = now
        log.log(level, message)


def _alert(key, subject, message):
    """Send one alert per `key` per ALERT_COOLDOWN_SECONDS by webhook and email.
    Never raises."""
    now = time.monotonic()
    last = _state["alerts"].get(key)
    if last is not None and now - last < ALERT_COOLDOWN_SECONDS:
        return False
    _state["alerts"][key] = now
    try:
        alerts.deliver(subject, redact(message))
        return True
    except Exception as e:  # alerting must never break the job
        log.warning(f"Favorites: could not send alert: {type(e).__name__}")
        return False


def _out_of_time(e):
    """True if `e` only means that this pass used up its time limit (the
    scheduler's ma.call_policy). The last call before the limit gets what is left
    of the time, so it can also end in a plain timeout."""
    if isinstance(e, ma.BudgetExceeded):
        return True
    if not isinstance(e, ma.requests.exceptions.Timeout):
        return False
    try:
        ma._call_timeout()
    except ma.BudgetExceeded:
        return True
    return False


# ============================================================
# LEDGER
# ============================================================
def ensure_schema(conn):
    """Create the ledger table. Called only right before a real write, so a dry
    run leaves the database untouched."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS favorite_items (
            media_type TEXT NOT NULL,
            ext_id INTEGER NOT NULL,
            arr_id INTEGER,
            title TEXT,
            favorited_by TEXT,
            action TEXT NOT NULL,
            processed_at TEXT NOT NULL,
            searched_at TEXT,
            priority_state TEXT,
            priority_at TEXT,
            PRIMARY KEY (media_type, ext_id)
        )
    """)
    conn.commit()


def _query(conn, sql, params=()):
    """SELECT that treats a not-yet-created ledger as empty."""
    try:
        return conn.execute(sql, params).fetchall()
    except sqlite3.OperationalError as e:
        if "no such table" in str(e).lower():
            return []
        raise


def ledger_keys(conn):
    return {(row[0], int(row[1])) for row in
            _query(conn, "SELECT media_type, ext_id FROM favorite_items")}


def _record(conn, media_type, ext_id, arr_id, title, user, action,
            searched_at=None, priority_state=None):
    ensure_schema(conn)
    conn.execute(
        "INSERT OR REPLACE INTO favorite_items (media_type, ext_id, arr_id, title, "
        "favorited_by, action, processed_at, searched_at, priority_state, priority_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)",
        (media_type, int(ext_id), arr_id, title, user, action, _now_iso(),
         searched_at, priority_state),
    )
    conn.commit()
    _forget_writing_tag(conn, media_type, ext_id)


def _note_writing_tag(conn, media_type, ext_id):
    """Before the tag is written: if the process ends before the title has its row,
    or the check fails, the tag found next time is ours and nobody else's."""
    try:
        db.ensure_schema(conn)
        db.set_state(conn, WRITING_TAG_KEY,
                     {**(db.get_state(conn, WRITING_TAG_KEY) or {}), f"{media_type}:{int(ext_id)}": _now_iso()})
    except sqlite3.Error as e:  # the protection does not depend on a note
        log.warning(f"Favorites: could not note that a tag is being written: {e}")


def _still_writing_tag(conn, media_type, ext_id):
    """The heart is still there and it is tried again: keep the note alive meanwhile."""
    if (media_type, int(ext_id)) in writing_tags(conn):
        _note_writing_tag(conn, media_type, ext_id)


def _forget_writing_tag(conn, media_type, ext_id):
    if (media_type, int(ext_id)) in _writing_notes(conn):
        notes = db.get_state(conn, WRITING_TAG_KEY)
        del notes[f"{media_type}:{int(ext_id)}"]
        db.set_state(conn, WRITING_TAG_KEY, notes)


def _writing_notes(conn):
    row = _query(conn, "SELECT value FROM app_state WHERE key=?", (WRITING_TAG_KEY,))
    return {(name.split(":")[0], int(name.split(":")[1])): at
            for name, at in (json.loads(row[0][0]) if row else {}).items()}


def writing_tags(conn):
    """{(media_type, ext_id)} of the titles whose tag was being written within the last
    hour. The hearts job tries again every pass, so an older note is from a heart that
    is gone, and a tag there may be anybody's."""
    hour_ago = datetime.now(timezone.utc) - timedelta(hours=1)
    return {key for key, at in _writing_notes(conn).items() if datetime.fromisoformat(at) > hour_ago}


def _note_found_tag(conn, media_type, ext_id, info, arr_id):
    """The title had the tag before its heart was handled, so a person wrote it.
    keep.py asks for this later; its own calls (with a "why") don't count."""
    if _query(conn, "SELECT 1 FROM keep_titles WHERE media_type=? AND ext_id=? AND arr_id=? "
                    "AND tag_owner='container'", ("show" if media_type == "series" else media_type, ext_id, arr_id)):
        return  # keep.py wrote it a moment ago and has not come to the rest of this title yet
    if "why" not in info and (media_type, int(ext_id)) not in writing_tags(conn):
        note_found_tag(conn, media_type, ext_id)


def note_found_tag(conn, media_type, ext_id):
    found = found_tags(conn)
    if [media_type, ext_id] not in found:
        db.ensure_schema(conn)
        db.set_state(conn, FOUND_TAGS_KEY, found + [[media_type, ext_id]])


def _note_earlier_tag(conn, app, media_type, ext_id, title, info, session=None):
    """The same for a tag under the name FAVORITES_TAG had before, while keep.py still
    writes the new one: with both on it, nobody could tell any more that a person wrote it."""
    row = _query(conn, "SELECT value FROM app_state WHERE key='keep:tag'")  # written by keep.py
    names = json.loads(row[0][0]) if row else None
    earlier = {names["name"], *names["show" if media_type == "series" else media_type]} - {FAVORITES_TAG} \
        if names else set()
    was_there = earlier and title.get("tags") and \
        {number for name, number in _tags(app, session) if name in earlier}.intersection(title["tags"])
    try:
        if was_there:
            _note_found_tag(conn, media_type, ext_id, info, title["id"])
        elif "why" not in info:  # what a person once wrote is gone, and the next one is ours
            forget_found_tag(conn, media_type, ext_id)
    except sqlite3.Error as e:  # the protection does not depend on a note
        log.warning(f"Favorites: could not note whose tag it is: {e}")


def found_tags(conn):
    """[[media_type, ext_id]] of the titles whose tag a person wrote before their heart came."""
    row = _query(conn, "SELECT value FROM app_state WHERE key=?", (FOUND_TAGS_KEY,))
    return json.loads(row[0][0]) if row else []


def forget_found_tag(conn, media_type, ext_id):
    found = found_tags(conn)
    if [media_type, ext_id] in found:
        db.set_state(conn, FOUND_TAGS_KEY, [key for key in found if key != [media_type, ext_id]])


def stop_waiting(conn, media_type, ext_id):
    """Forget the search and the download this title is still waiting for. The row
    stays, so a heart that is still on is not taken for a new one."""
    if media_type != "movie":
        return
    _state["moving"].discard(ext_id)
    if _query(conn, "SELECT 1 FROM favorite_items WHERE media_type=? AND ext_id=? AND action='upgraded' "
                    "AND (priority_state='pending' OR searched_at IS NULL)", (media_type, ext_id)):
        conn.execute("UPDATE favorite_items SET priority_state=NULL, searched_at=COALESCE(searched_at, ?) "
                     "WHERE media_type=? AND ext_id=?", (_now_iso(), media_type, ext_id))
        conn.commit()


def forget(conn, media_type, ext_id):
    """Drop the row of a title. From now on a heart on it counts as a new one, so
    call this only when no heart that ended its protection is still on."""
    if _query(conn, "SELECT 1 FROM favorite_items WHERE media_type=? AND ext_id=?", (media_type, ext_id)):
        conn.execute("DELETE FROM favorite_items WHERE media_type=? AND ext_id=?", (media_type, ext_id))
        conn.commit()
    _forget_writing_tag(conn, media_type, ext_id)
    forget_found_tag(conn, media_type, ext_id)
    _state["dry_logged"].discard((media_type, ext_id))
    _state["unmatched"].pop((media_type, ext_id), None)


def _hearts_coming_off(conn):
    """{(media type, id, account)} of the hearts keep.py is taking off just now."""
    if conn is None:
        return set()
    return {("series" if kind == "show" else kind, int(ext_id), account) for kind, ext_id, account in _query(
        conn, "SELECT media_type, ext_id, account FROM keep_signals WHERE source='heart' AND state='removing'")}


# ============================================================
# JELLYFIN: READ FAVORITES
# ============================================================
def _user_name(user_id, session=None):
    cached = _state["user_names"].get(user_id)
    if cached:
        return cached
    name = user_id
    try:
        data = ma.jellyfin_get(f"/Users/{user_id}", session=session)
        name = (data or {}).get("Name") or user_id
    except ma.BudgetExceeded:
        raise
    except Exception:
        pass
    _state["user_names"][user_id] = name
    return name


def _as_int(value):
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def fetch_favorites(user_ids=None, session=None, conn=None):
    """Read every tracked user's favorites.

    Returns (movies, series): dicts keyed by TMDB id / TVDB id, each value
    {"title": ..., "user": display name of the first user seen favoriting it}.
    A hearted season or episode counts as a favorite of its series. A user whose
    favorites can't be read is skipped (logged, rate-limited); favorites only
    ever ADD work, so a partial read is safe. With `conn`, a heart that keep.py
    is taking off is left out; hearts of other users on that title still count.
    """
    movies, series = {}, {}
    coming_off = _hearts_coming_off(conn)
    for user_id in (FAVORITES_JELLYFIN_USER_IDS if user_ids is None else user_ids):
        try:
            data = ma.jellyfin_get(
                f"/Users/{user_id}/Items",
                params={
                    "Recursive": "true",
                    "IsFavorite": "true",
                    "IncludeItemTypes": "Movie,Series,Season,Episode",
                    "Fields": "ProviderIds",
                    "EnableImages": "false",
                    "EnableUserData": "false",
                },
                session=session,
            )
        except ma.BudgetExceeded:
            raise
        except Exception as e:
            _warn_every(("jf", user_id),
                        f"Favorites: could not read favorites for user {safe_log(user_id)}: {redact(e)}")
            continue
        items = (data or {}).get("Items") or []
        if not items:
            continue
        user = _user_name(user_id, session=session)
        account = str(user_id).replace("-", "").lower()  # the way keep_signals stores it

        parent_series = {}  # Jellyfin series id -> name, from hearted seasons/episodes
        for item in items:
            kind = item.get("Type")
            provider = item.get("ProviderIds") or {}
            title = item.get("Name") or "?"
            if kind == "Movie":
                tmdb = _as_int(provider.get("Tmdb"))
                if tmdb is None:
                    _warn_every(("noid", item.get("Id")),
                                f"Favorites: movie '{safe_log(title)}' has no TMDB id in Jellyfin; skipping",
                                level=logging.INFO)
                    continue
                if ("movie", tmdb, account) not in coming_off:
                    movies.setdefault(tmdb, {"title": title, "user": user})
            elif kind == "Series":
                tvdb = _as_int(provider.get("Tvdb"))
                if tvdb is None:
                    _warn_every(("noid", item.get("Id")),
                                f"Favorites: show '{safe_log(title)}' has no TVDB id in Jellyfin; skipping",
                                level=logging.INFO)
                    continue
                if ("series", tvdb, account) not in coming_off:
                    series.setdefault(tvdb, {"title": title, "user": user})
            elif kind in ("Season", "Episode") and item.get("SeriesId"):
                parent_series.setdefault(item["SeriesId"], item.get("SeriesName") or "?")

        if parent_series:
            # A season/episode only carries its own provider ids; fetch the
            # parent shows in one call to get their TVDB ids.
            try:
                parents = ma.jellyfin_get(
                    f"/Users/{user_id}/Items",
                    params={"Ids": ",".join(sorted(parent_series)), "Fields": "ProviderIds",
                            "EnableImages": "false", "EnableUserData": "false"},
                    session=session,
                )
            except ma.BudgetExceeded:
                raise
            except Exception as e:
                _warn_every(("jfparent", user_id),
                            f"Favorites: could not resolve shows for {safe_log(user)}'s "
                            f"hearted episodes: {redact(e)}")
                parents = None
            for parent in (parents or {}).get("Items") or []:
                tvdb = _as_int((parent.get("ProviderIds") or {}).get("Tvdb"))
                if tvdb is None or ("series", tvdb, account) in coming_off:
                    continue
                series.setdefault(tvdb, {"title": parent.get("Name") or "?", "user": user})
    return movies, series


# ============================================================
# RADARR / SONARR: RESOLVE NAMES
# ============================================================
def resolve_profiles(session=None, use_cache=True):
    """Resolve FAVORITES_FROM_PROFILE / FAVORITES_TO_PROFILE to Radarr ids.

    Returns ({"from": id, "to": id}, None) or (None, "what is wrong"). Matching
    is by name, case- and whitespace-insensitive.
    """
    now = time.monotonic()
    cached = _state["refs"]
    if use_cache and cached and cached[0] > now:
        return cached[1], None
    if not FAVORITES_FROM_PROFILE or not FAVORITES_TO_PROFILE:
        return None, "FAVORITES_FROM_PROFILE and FAVORITES_TO_PROFILE must both be set"
    if _norm(FAVORITES_FROM_PROFILE) == _norm(FAVORITES_TO_PROFILE):
        return None, "FAVORITES_FROM_PROFILE and FAVORITES_TO_PROFILE are the same profile"
    profiles = ma.radarr_get("/qualityprofile", session=session)
    if not isinstance(profiles, list):
        return None, "Radarr returned no quality profiles"
    by_name = {}
    for profile in profiles:
        by_name.setdefault(_norm(profile.get("name", "")), profile.get("id"))
    refs = {}
    for role, wanted in (("from", FAVORITES_FROM_PROFILE), ("to", FAVORITES_TO_PROFILE)):
        profile_id = by_name.get(_norm(wanted))
        if profile_id is None:
            names = ", ".join(sorted(f"'{p.get('name')}'" for p in profiles))
            return None, (f"Radarr has no quality profile named '{wanted}' "
                          f"(FAVORITES_{role.upper()}_PROFILE). Profiles: {names}")
        refs[role] = profile_id
    _state["refs"] = (now + REFS_TTL_SECONDS, refs)
    return refs, None


def find_tag(app, session=None, label=None):
    """Return the id of a tag (the favorites tag by default) in `app`
    ('radarr'/'sonarr'), or None."""
    return next((number for name, number in _tags(app, session) if name == (label or FAVORITES_TAG)), None)


def _tags(app, session=None):
    """[(name, id)] of every tag in `app`. An answer that can't be used is an error, not "no tags"."""
    tags = (ma.radarr_get if app == "radarr" else ma.sonarr_get)("/tag", session=session)
    if not isinstance(tags, list):
        raise RuntimeError(f"no usable list of tags from {app.capitalize()}")
    return [(str(tag.get("label", "")).lower(), tag.get("id")) for tag in tags]


def ensure_tag(app, session=None, label=None):
    """Id of a tag (the favorites tag by default) in `app`, creating it if missing.
    Not for dry runs. Looked up every time: Radarr and Sonarr clean up a tag that
    no title uses any more, and an old id would protect nothing."""
    label = label or FAVORITES_TAG
    tag_id = find_tag(app, session=session, label=label)
    if tag_id is None:
        post = ma.radarr_post if app == "radarr" else ma.sonarr_post
        created = post("/tag", {"label": label}, session=session)
        tag_id = (created or {}).get("id")
        if tag_id is None:
            raise RuntimeError(f"could not create tag '{label}' in {app}")
        log.info(f"Favorites: created tag '{label}' in {app.capitalize()} (id {tag_id})")
    return tag_id


# ============================================================
# MOVIES
# ============================================================
def process_movie(conn, tmdb_id, info, refs, dry, session=None):
    """Handle one newly favorited movie. Returns one of:
    'upgraded', 'tagged', 'unmatched', 'would_upgrade', 'would_tag', 'failed'.
    info["why"] replaces "hearted by <user>" in the log (keep.py: a star)."""
    user = info.get("user", "?")
    why = safe_log(info.get("why") or f"hearted by {user}")
    if not dry:
        _still_writing_tag(conn, "movie", tmdb_id)
    found = ma.radarr_get(f"/movie?tmdbId={int(tmdb_id)}", session=session)
    movie = found[0] if isinstance(found, list) and found else None
    if not movie:
        log.info(f"Favorites: '{safe_log(info.get('title', '?'))}' (TMDB {tmdb_id}, "
                 f"{why}) is not in Radarr; skipping")
        if found == [] and not dry:  # it left, and our tag with it
            _forget_writing_tag(conn, "movie", tmdb_id)
        return "unmatched"

    movie_id = movie["id"]
    label = safe_log(f"{movie.get('title', info.get('title', '?'))} ({movie.get('year', '?')})")
    on_from = movie.get("qualityProfileId") == refs["from"]
    on_to = movie.get("qualityProfileId") == refs["to"]
    # An earlier pass moved it but ended before the search: carry on from there,
    # or it would look like a movie that needs nothing but the tag.
    unfinished = on_to and tmdb_id in _state["moving"]

    if not on_from and not unfinished:
        where = (f"already on '{FAVORITES_TO_PROFILE}'" if on_to
                 else "on another quality profile, which is left unchanged")
        if dry:
            tag_id = find_tag("radarr", session=session)
            if tag_id is not None and tag_id in (movie.get("tags") or []):
                log.info(f"Favorites: [DRY RUN] '{label}' ({where}) already has the "
                         f"'{FAVORITES_TAG}' tag; nothing to do")
            else:
                log.info(f"Favorites: [DRY RUN] Would tag '{label}' with '{FAVORITES_TAG}' "
                         f"({where}; {why})")
            return "would_tag"
        tag_id = ensure_tag("radarr", session=session)
        if tag_id not in (movie.get("tags") or []):
            _note_earlier_tag(conn, "radarr", "movie", tmdb_id, movie, info, session)
            _note_writing_tag(conn, "movie", tmdb_id)
            ma.radarr_put("/movie/editor", {
                "movieIds": [movie_id], "tags": [tag_id], "applyTags": "add",
            }, session=session)
            after = ma.radarr_get(f"/movie/{movie_id}", session=session) or {}
            if tag_id not in (after.get("tags") or []):
                raise RuntimeError(f"Radarr did not apply the tag to '{label}'")
        else:
            _note_found_tag(conn, "movie", tmdb_id, info, movie_id)
        _record(conn, "movie", tmdb_id, movie_id, movie.get("title"), user, "tagged")
        log.info(f"Favorites: tagged '{label}' with '{FAVORITES_TAG}' ({where}; "
                 f"{why})")
        return "tagged"

    if dry:
        log.info(f"Favorites: [DRY RUN] Would upgrade '{label}': '{FAVORITES_FROM_PROFILE}' -> "
                 f"'{FAVORITES_TO_PROFILE}', tag '{FAVORITES_TAG}', set monitored, search "
                 f"({why})")
        return "would_upgrade"

    tag_id = ensure_tag("radarr", session=session)
    if tag_id not in (movie.get("tags") or []):
        _note_earlier_tag(conn, "radarr", "movie", tmdb_id, movie, info, session)
        _note_writing_tag(conn, "movie", tmdb_id)
    elif not unfinished:
        _note_found_tag(conn, "movie", tmdb_id, info, movie_id)
    # One atomic call: profile + tag + monitored. The editor endpoint only
    # touches the fields it is given, so nothing else on the movie can be
    # clobbered by a stale copy.
    _state["moving"].add(tmdb_id)
    ma.radarr_put("/movie/editor", {
        "movieIds": [movie_id],
        "qualityProfileId": refs["to"],
        "monitored": True,
        "tags": [tag_id],
        "applyTags": "add",
    }, session=session)
    # Verify rather than trust the response body.
    after = ma.radarr_get(f"/movie/{movie_id}", session=session) or {}
    if after.get("qualityProfileId") != refs["to"] or tag_id not in (after.get("tags") or []):
        raise RuntimeError(f"Radarr did not move '{label}' to '{FAVORITES_TO_PROFILE}'")

    searched_at = None
    queue_guard.before_search(conn, ma, movie_id, wanted=True, session=session)
    try:
        if ma.radarr_post("/command", {"name": "MoviesSearch", "movieIds": [movie_id]},
                          session=session) is not None:
            searched_at = _now_iso()
    except Exception as e:
        log.warning(f"Favorites: search for '{label}' failed ({redact(e)}); will retry")

    wants_priority = SAB_PRIORITIES.get(FAVORITES_SAB_PRIORITY, 1) != 0 and bool(ma.SABNZBD_API_KEY)
    _record(conn, "movie", tmdb_id, movie_id, movie.get("title"), user, "upgraded",
            searched_at=searched_at, priority_state="pending" if wants_priority else None)
    _state["moving"].discard(tmdb_id)
    log.info(f"Favorites: upgraded '{label}' to '{FAVORITES_TO_PROFILE}' and tagged "
             f"'{FAVORITES_TAG}' ({why}); "
             f"{'search started' if searched_at else 'search will be retried'}")
    return "upgraded"


def retry_searches(conn, dry, session=None):
    """Re-run the search for an upgraded movie whose first search call failed."""
    if dry:
        return 0
    done = 0
    now = time.monotonic()
    for ext_id, arr_id, title in _query(
            conn, "SELECT ext_id, arr_id, title FROM favorite_items "
                  "WHERE media_type='movie' AND action='upgraded' AND searched_at IS NULL"):
        last = _state["search_retry"].get(ext_id)
        if last is not None and now - last < SEARCH_RETRY_SECONDS:
            continue
        _state["search_retry"][ext_id] = now
        try:
            queue_guard.before_search(conn, ma, arr_id, session=session)
            if ma.radarr_post("/command", {"name": "MoviesSearch", "movieIds": [arr_id]},
                              session=session) is None:
                continue
        except ma.BudgetExceeded:
            _state["search_retry"].pop(ext_id, None)  # it was never sent: no back-off
            raise
        except Exception as e:
            _warn_every(("search", ext_id),
                        f"Favorites: search retry for '{safe_log(title)}' failed: {redact(e)}")
            continue
        conn.execute("UPDATE favorite_items SET searched_at=? WHERE media_type='movie' AND ext_id=?",
                     (_now_iso(), ext_id))
        conn.commit()
        log.info(f"Favorites: search started for '{safe_log(title)}' (retry)")
        done += 1
    return done


def apply_priorities(conn, dry, session=None):
    """Raise the SABnzbd priority of downloads Radarr grabbed for upgraded movies.

    Radarr's queue record carries the download client's id (downloadId), which
    for SABnzbd is the nzo_id. Rows stay 'pending' until the download shows up
    in SABnzbd, or expire after PRIORITY_WATCH_DAYS.
    """
    desired = SAB_PRIORITIES.get(FAVORITES_SAB_PRIORITY, 1)
    rows = _query(conn, "SELECT ext_id, arr_id, title, processed_at FROM favorite_items "
                        "WHERE media_type='movie' AND priority_state='pending'")
    if not rows:
        return 0

    now_dt = datetime.now(timezone.utc)
    pending = {}
    fresh = False
    for ext_id, arr_id, title, processed_at in rows:
        try:
            age = now_dt - datetime.fromisoformat(processed_at)
        except (TypeError, ValueError):
            age = timedelta(0)
        if age > timedelta(days=PRIORITY_WATCH_DAYS):
            if not dry:
                conn.execute("UPDATE favorite_items SET priority_state='expired', priority_at=? "
                             "WHERE media_type='movie' AND ext_id=?", (_now_iso(), ext_id))
                conn.commit()
                log.info(f"Favorites: stopped watching for a download of '{safe_log(title)}' "
                         f"(nothing grabbed in {PRIORITY_WATCH_DAYS} days)")
            continue
        if age.total_seconds() <= PRIORITY_FAST_WINDOW_SECONDS:
            fresh = True
        pending[arr_id] = (ext_id, title)
    if not pending:
        return 0

    # Only fresh upgrades are polled every pass; older ones every few minutes.
    now = time.monotonic()
    if not fresh:
        last = _state["last_slow_priority"]
        if last is not None and now - last < PRIORITY_SLOW_SECONDS:
            return 0
    _state["last_slow_priority"] = now

    queue = ma.arr_queue("radarr", session=session)
    if queue is None:
        return 0
    downloads = {}  # nzo_id -> movie id
    for record in queue:
        if record.get("movieId") in pending and record.get("downloadId"):
            downloads[record["downloadId"]] = record["movieId"]
    if not downloads:
        return 0

    changed = 0
    handled = set()
    for slot in ma.sabnzbd_get_queue(session=session):
        nzo_id = slot.get("nzo_id", "")
        movie_id = downloads.get(nzo_id)
        if movie_id is None:
            continue
        if ma.sabnzbd_is_paused(slot):
            continue  # any change of priority would resume it; look again later
        ext_id, title = pending[movie_id]
        current = _SAB_LABEL_RANK.get(str(slot.get("priority", "")).lower())
        if current is not None and (current == desired or (desired > 0 and current > desired)):
            if not dry:
                handled.add(ext_id)  # already at (or above) the wanted priority
            continue
        if dry:
            _warn_every(("drysab", ext_id),
                        f"Favorites: [DRY RUN] Would set '{safe_log(title)}' download to "
                        f"{FAVORITES_SAB_PRIORITY} priority in SABnzbd", level=logging.INFO)
            continue
        if desired > 0:
            confirmed = ma.sabnzbd_raise_priority(slot, desired, session=session) is not False
        else:  # "low" is the one setting that asks for less
            confirmed = ma.sabnzbd_set_priority(nzo_id, desired, session=session)
        if confirmed:
            log.info(f"Favorites: set '{safe_log(title)}' download to "
                     f"{FAVORITES_SAB_PRIORITY} priority in SABnzbd")
            handled.add(ext_id)
            changed += 1
        else:
            _warn_every(("sab", ext_id),
                        f"Favorites: could not set SABnzbd priority for '{safe_log(title)}'")
    for ext_id in handled:
        conn.execute("UPDATE favorite_items SET priority_state='set', priority_at=? "
                     "WHERE media_type='movie' AND ext_id=?", (_now_iso(), ext_id))
    if handled:
        conn.commit()
    return changed


# ============================================================
# SERIES
# ============================================================
def process_series(conn, tvdb_id, info, dry, session=None):
    """Tag one newly favorited show in Sonarr. Returns 'tagged', 'unmatched',
    'would_tag' or raises. Quality profile, monitoring and searches are untouched."""
    user = info.get("user", "?")
    why = safe_log(info.get("why") or f"hearted by {user}")
    if not dry:
        _still_writing_tag(conn, "series", tvdb_id)
    found = ma.sonarr_get(f"/series?tvdbId={int(tvdb_id)}", session=session)
    show = found[0] if isinstance(found, list) and found else None
    if not show:
        log.info(f"Favorites: '{safe_log(info.get('title', '?'))}' (TVDB {tvdb_id}, "
                 f"{why}) is not in Sonarr; skipping")
        if found == [] and not dry:  # it left, and our tag with it
            _forget_writing_tag(conn, "series", tvdb_id)
        return "unmatched"
    label = safe_log(show.get("title", info.get("title", "?")))
    if dry:
        tag_id = find_tag("sonarr", session=session)
        if tag_id is not None and tag_id in (show.get("tags") or []):
            log.info(f"Favorites: [DRY RUN] show '{label}' already has the '{FAVORITES_TAG}' tag; "
                     f"nothing to do")
        else:
            log.info(f"Favorites: [DRY RUN] Would tag show '{label}' with '{FAVORITES_TAG}' "
                     f"(all seasons; {why})")
        return "would_tag"
    tag_id = ensure_tag("sonarr", session=session)
    if tag_id not in (show.get("tags") or []):
        _note_earlier_tag(conn, "sonarr", "series", tvdb_id, show, info, session)
        _note_writing_tag(conn, "series", tvdb_id)
        ma.sonarr_put("/series/editor", {
            "seriesIds": [show["id"]], "tags": [tag_id], "applyTags": "add",
        }, session=session)
        after = ma.sonarr_get(f"/series/{show['id']}", session=session) or {}
        if tag_id not in (after.get("tags") or []):
            raise RuntimeError(f"Sonarr did not apply the tag to '{label}'")
    else:
        _note_found_tag(conn, "series", tvdb_id, info, show["id"])
    _record(conn, "series", tvdb_id, show["id"], show.get("title"), user, "tagged")
    log.info(f"Favorites: tagged show '{label}' with '{FAVORITES_TAG}' "
             f"(all seasons; {why})")
    return "tagged"


# ============================================================
# ENTRY POINT
# ============================================================
def _skip_unmatched(key):
    last = _state["unmatched"].get(key)
    return last is not None and time.monotonic() - last < UNMATCHED_RECHECK_SECONDS


def check_favorites(conn, session=None, stop_event=None, force=False):
    """One pass. Returns a summary dict, or None when disabled / not yet due.

    Cheap when nothing is new: one small Jellyfin request per tracked user and
    one indexed SQLite read. Radarr/Sonarr are contacted only for a favorite
    that has never been handled.
    """
    if not FAVORITES_ENABLED:
        return None
    now = time.monotonic()
    interval = max(FAVORITES_CHECK_INTERVAL_SECONDS, 1)
    if not force and _state["last_check"] is not None and now - _state["last_check"] < interval:
        return None
    _state["last_check"] = now

    dry = is_dry_run()
    summary = {"upgraded": [], "tagged": [], "unmatched": [], "would_upgrade": [],
               "would_tag": [], "failed": [], "priority_set": 0, "dry_run": dry}
    try:
        _run_pass(conn, summary, dry, session, stop_event)
    except Exception as e:
        if not _out_of_time(e):
            raise
        _state["last_slow_priority"] = None  # let the next pass look at the downloads
        _warn_every("time-limit", "Favorites: this pass used up its time; the rest follows in the next one",
                    level=logging.INFO)
    return summary


def _run_pass(conn, summary, dry, session, stop_event):
    """The work of check_favorites(); fills `summary`. A used-up time limit
    (_out_of_time) leaves it as an exception, and what is not done yet counts as
    not looked at: no failure, no back-off, no alert."""
    radarr_ready = bool(ma.RADARR_URL and ma.RADARR_API_KEY)
    if not radarr_ready:
        _warn_every("no-radarr", "Favorites: RADARR_URL / RADARR_API_KEY not set; movies are skipped",
                    every=ALERT_COOLDOWN_SECONDS)

    movies, series = fetch_favorites(session=session, conn=conn)
    done = ledger_keys(conn)

    def _is_new(key):
        return key not in done and key not in _state["dry_logged"] and not _skip_unmatched(key)

    new_movies = {k: v for k, v in movies.items() if _is_new(("movie", k))} if radarr_ready else {}
    new_series = ({k: v for k, v in series.items() if _is_new(("series", k))}
                  if FAVORITES_TAG_SERIES else {})

    refs = None
    if new_movies:
        try:
            refs, problem = resolve_profiles(session=session)
        except Exception as e:
            if _out_of_time(e):
                raise
            refs, problem = None, f"could not read Radarr's quality profiles: {redact(e)}"
            for tmdb_id in () if dry else new_movies:  # Radarr is away, and process_movie() is not reached
                _still_writing_tag(conn, "movie", tmdb_id)
        if refs is None:
            _warn_every("profiles", f"Favorites: {problem}; no movie was changed", level=logging.ERROR)
            _alert("profiles", "Favorites job cannot run",
                   f"cascade-media favorites job: {problem}. No movie was changed. "
                   f"Fix the FAVORITES_* settings (or Radarr) and it resumes on its own.")
        elif not _TAG_RE.match(FAVORITES_TAG):
            refs = None
            _warn_every("tagname", f"Favorites: FAVORITES_TAG='{safe_log(FAVORITES_TAG)}' is not a "
                                   f"valid tag (use a-z, 0-9 and '-'); nothing was changed",
                        level=logging.ERROR)

    def _handle(kind, ext_id, info, fn):
        key = (kind, ext_id)
        try:
            outcome = fn()
        except Exception as e:
            if _out_of_time(e):
                raise
            outcome = "failed"
            what = "movie" if kind == "movie" else "show"
            log.error(f"Favorites: failed to process {what} '{safe_log(info.get('title', '?'))}': {redact(e)}")
            _alert(("fail", kind), "Favorites job failed",
                   f"cascade-media favorites job could not process the {what} "
                   f"'{info.get('title', '?')}': {redact(e)}. It will be retried.")
            _state["unmatched"][key] = time.monotonic()  # back off before retrying
        summary[outcome].append(info.get("title", "?"))
        if outcome == "unmatched":
            _state["unmatched"][key] = time.monotonic()
        elif outcome in ("would_upgrade", "would_tag"):
            _state["dry_logged"].add(key)

    if refs is not None:
        for tmdb_id, info in sorted(new_movies.items()):
            if stop_event is not None and stop_event.is_set():
                return
            _handle("movie", tmdb_id, info,
                    lambda t=tmdb_id, i=info: process_movie(conn, t, i, refs, dry, session=session))

    if new_series and _TAG_RE.match(FAVORITES_TAG):
        for tvdb_id, info in sorted(new_series.items()):
            if stop_event is not None and stop_event.is_set():
                return
            _handle("series", tvdb_id, info,
                    lambda t=tvdb_id, i=info: process_series(conn, t, i, dry, session=session))

    if radarr_ready:
        try:
            retry_searches(conn, dry, session=session)
            summary["priority_set"] = apply_priorities(conn, dry, session=session)
        except Exception as e:
            if _out_of_time(e):
                raise
            _warn_every("followup", f"Favorites: follow-up step failed: {redact(e)}")


# ============================================================
# VALIDATION (called by `trakt_discovery.py validate`)
# ============================================================
def validation_report(session=None):
    """Check the FAVORITES_* settings against the live services, read-only.

    Returns a list of (level, label, detail) with level 'ok' | 'fail' | 'info'.
    An empty list means the job is disabled.
    """
    if not FAVORITES_ENABLED:
        return []
    out = []
    out.append(("info" if is_dry_run() else "ok", "Favorites mode",
                "DRY RUN — logs what it would do, changes nothing (FAVORITES_DRY_RUN=false to go live)"
                if is_dry_run() else "LIVE — will change Radarr/Sonarr"))

    if not _TAG_RE.match(FAVORITES_TAG):
        out.append(("fail", "Favorites tag", f"FAVORITES_TAG='{FAVORITES_TAG}' is invalid (a-z, 0-9, '-')"))

    if not (ma.RADARR_URL and ma.RADARR_API_KEY):
        out.append(("fail", "Favorites profiles", "RADARR_URL / RADARR_API_KEY not set"))
    else:
        try:
            refs, problem = resolve_profiles(session=session, use_cache=False)
            if refs is None:
                out.append(("fail", "Favorites profiles", problem))
            else:
                out.append(("ok", "Favorites profiles",
                            f"'{FAVORITES_FROM_PROFILE}' (id {refs['from']}) -> "
                            f"'{FAVORITES_TO_PROFILE}' (id {refs['to']})"))
            if _TAG_RE.match(FAVORITES_TAG):
                tag_id = find_tag("radarr", session=session)
                out.append(("ok", "Favorites tag (Radarr)",
                            f"'{FAVORITES_TAG}' exists (id {tag_id})" if tag_id is not None
                            else f"'{FAVORITES_TAG}' will be created on first use"))
        except Exception as e:
            out.append(("fail", "Favorites profiles", f"{type(e).__name__}: {redact(e)}"))

    if FAVORITES_TAG_SERIES and _TAG_RE.match(FAVORITES_TAG):
        try:
            tag_id = find_tag("sonarr", session=session)
            out.append(("ok", "Favorites tag (Sonarr)",
                        f"'{FAVORITES_TAG}' exists (id {tag_id})" if tag_id is not None
                        else f"'{FAVORITES_TAG}' will be created on first use"))
        except Exception as e:
            out.append(("fail", "Favorites tag (Sonarr)", f"{type(e).__name__}: {redact(e)}"))

    if not FAVORITES_JELLYFIN_USER_IDS:
        out.append(("fail", "Favorites users",
                    "no users: set FAVORITES_JELLYFIN_USER_IDS or JELLYFIN_USER_IDS"))
    else:
        names, bad = [], []
        for user_id in FAVORITES_JELLYFIN_USER_IDS:
            try:
                data = ma.jellyfin_get(f"/Users/{user_id}", session=session)
                (names if data and data.get("Name") else bad).append(
                    (data or {}).get("Name") or user_id)
            except Exception:
                bad.append(user_id)
        if bad:
            out.append(("fail", "Favorites users", f"not found in Jellyfin: {', '.join(bad)}"))
        if names:
            out.append(("ok", "Favorites users", ", ".join(names)))

    if FAVORITES_SAB_PRIORITY not in SAB_PRIORITIES:
        out.append(("fail", "Favorites download priority",
                    f"FAVORITES_SAB_PRIORITY='{FAVORITES_SAB_PRIORITY}' — use low, normal, high or force"))
    elif FAVORITES_SAB_PRIORITY != "normal" and not ma.SABNZBD_API_KEY:
        out.append(("info", "Favorites download priority",
                    "SABnzbd not configured — downloads keep their default priority"))
    else:
        out.append(("ok", "Favorites download priority", FAVORITES_SAB_PRIORITY))

    if FAVORITES_CHECK_INTERVAL_SECONDS < 1:
        out.append(("fail", "Favorites interval", "FAVORITES_CHECK_INTERVAL_SECONDS must be 1 or more"))
    return out


# ============================================================
# CLI
# ============================================================
def print_status(conn):
    rows = _query(conn, "SELECT media_type, title, action, favorited_by, processed_at, "
                        "searched_at, priority_state FROM favorite_items ORDER BY processed_at")
    print(f"Favorites job: {describe()}")
    if not rows:
        print("No favorites have been processed yet.")
        return
    for media_type, title, action, user, processed_at, searched_at, priority_state in rows:
        extra = ""
        if action == "upgraded":
            extra = (f" | search: {'started' if searched_at else 'pending'}"
                     f" | priority: {priority_state or 'n/a'}")
        print(f"  [{media_type}] {title} — {action} ({user}, {str(processed_at)[:19]}){extra}")


def main(argv):
    os.umask(0o007)
    args = [a for a in argv[1:] if a != "--dry-run"]  # the flag is handled by webui/overlay.py
    command = args[0] if args else "help"
    if command not in ("run", "status"):
        print("Usage: python favorites.py run     # one pass now (honors FAVORITES_DRY_RUN / DRY_RUN / --dry-run)\n"
              "       python favorites.py status  # show what has been processed")
        return 0 if command in ("help", "--help", "-h") else 2
    conn = ma.init_db()
    try:
        if command == "status":
            print_status(conn)
            return 0
        if not FAVORITES_ENABLED:
            print("Favorites job is disabled (FAVORITES_ENABLED is not 'true').")
            return 0
        if not is_dry_run() and not ma.check_db_writable(conn):
            return 1
        log.info(f"Favorites: {describe()}")
        summary = check_favorites(conn, force=True)
        new = sum(len(summary[k]) for k in ("upgraded", "tagged", "would_upgrade", "would_tag"))
        log.info(f"Favorites: pass complete — {new} new favorite(s) handled, "
                 f"{len(summary['unmatched'])} not in Radarr/Sonarr, {len(summary['failed'])} failed")
        return 1 if summary["failed"] else 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
