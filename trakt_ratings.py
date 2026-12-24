"""The stars somebody gave on Trakt (or in Infuse, which sends them there).

A copy of Trakt's ratings in the table `trakt_ratings`, read by keep.py. Only
this module writes the table, and only housekeeping.py runs sync(): the
45-second loop never waits for Trakt.

Streaming apps send thumbs to Trakt as 3, 7 or 10 at exactly midnight UTC. They
are stored, but they are nobody's stars and never decide anything.
"""

import logging
from datetime import datetime, timedelta, timezone

import requests

import db
import media_automation as ma
import trakt_client
from security_utils import redact

log = logging.getLogger("trakt-ratings")

STARS_ON_KEY = "stars.on_since"        # app_state: stars given before this moment do nothing
ACTIVITY_KEY = "trakt.ratings-seen"    # app_state: what Trakt said last about changes
# Per media type: "rated_at" (Trakt's own time of the last change), "read_at"
# (our last complete read) and, after an empty answer nobody expected, "empty_since".

GROUPS = {"movie": "movies", "show": "shows"}  # media_type -> Trakt's name for the list
PAGE_SIZE, MAX_PAGES = 250, 200
READ_EVERY = timedelta(days=1)         # Trakt does not promise to report a removed star
SECOND_LOOK = timedelta(minutes=10)


def _now():
    return datetime.now(timezone.utc)


def _moment(text):
    """A time as Trakt writes it. Raises ValueError or TypeError if it is none."""
    moment = datetime.fromisoformat(text)
    return moment.astimezone(timezone.utc) if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


def is_app_thumb(rating, rated_at):
    """True for a thumb of a streaming app: 3, 7 or 10 at exactly 00:00:00."""
    try:
        moment = _moment(rated_at)
    except (TypeError, ValueError):
        return False
    return rating in (3, 7, 10) and (moment.hour, moment.minute, moment.second) == (0, 0, 0)


def note_mode(conn, mode):
    """Remember since when stars count: written when KEEP_MODE first leaves
    'off' (a dry run counts), forgotten when it goes back to 'off'."""
    since = db.get_state(conn, STARS_ON_KEY)  # called every few seconds: write only a change
    if mode == "off":
        if since is not None:
            db.del_state(conn, STARS_ON_KEY)
    elif since is None:
        db.set_state(conn, STARS_ON_KEY, db.iso(_now()))


# ============================================================
# READING TRAKT
# ============================================================
def _get(path, token, params=None):
    """(JSON answer or None, headers) of one GET. Raises if it was refused."""
    answers = []

    def get(url, **kwargs):  # keeps the headers, which the helper does not hand out
        answers.append(requests.get(url, **kwargs))
        return answers[-1]

    data = ma._api_request_with_retry(get, f"{trakt_client.API_URL}{path}", trakt_client.headers(token),
                                      params=params)
    return data, answers[-1].headers if answers else {}


def _number(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _parse(item, media_type):
    """(trakt_id, tmdb_id, tvdb_id, title, rating, rated_at) of one item, or None
    if it can not be read."""
    try:
        title, rating = item[media_type], int(item["rating"])
        ids = title["ids"]
        if not 1 <= rating <= 10:
            return None
        return (int(ids["trakt"]), _number(ids.get("tmdb")), _number(ids.get("tvdb")), title.get("title"),
                rating, db.iso(_moment(item["rated_at"])))
    except (AttributeError, KeyError, OverflowError, TypeError, ValueError):
        return None


def _read_list(media_type, token):
    """Every star of one type: ({trakt_id: star}, whether each item was readable).
    Raises ValueError unless the list is complete: a star that is missing here
    counts as taken back."""
    group, stars, unreadable, announced, previous = GROUPS[media_type], {}, 0, None, None
    for page in range(1, MAX_PAGES + 1):
        batch, headers = _get(f"/sync/ratings/{group}", token, {"page": page, "limit": PAGE_SIZE})
        if not isinstance(batch, list):
            raise ValueError(f"no usable answer for page {page} of the {group}")
        if page == 1:
            announced = _number(headers.get("X-Pagination-Item-Count"))
        # Only an empty page is the end; an address that ignores `page` sends its whole list again.
        if not batch or batch == previous:
            break
        for item in batch:
            star = _parse(item, media_type)
            if star is None:
                unreadable += 1
            else:
                stars[star[0]] = star
        previous = batch
    else:
        raise ValueError(f"the list of {group} did not end after {MAX_PAGES} pages")
    if announced is not None and len(stars) + unreadable < announced:
        raise ValueError(f"Trakt announced {announced} {group} and sent {len(stars) + unreadable}")
    if unreadable:
        log.warning(f"Trakt stars: {unreadable} {group} could not be read, so no star counts as taken back")
    return stars, not unreadable


# ============================================================
# THE TABLE
# ============================================================
def _store(conn, media_type, stars, whole, now, first_look=None):
    """Write one complete list. Returns how many stars were removed. `first_look`:
    when all of them were already missing before. The caller commits."""
    stamp, removed = db.iso(now), 0
    for trakt_id, tmdb_id, tvdb_id, title, rating, rated_at in stars.values():
        thumb = is_app_thumb(rating, rated_at)
        by_hand = (None, None) if thumb else (rating, rated_at)
        conn.execute(
            "INSERT INTO trakt_ratings (media_type, trakt_id, tmdb_id, tvdb_id, title, rating, rated_at, is_thumb, "
            "hand_rating, hand_rated_at, changed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(media_type, trakt_id) DO UPDATE SET tmdb_id = COALESCE(excluded.tmdb_id, tmdb_id), "
            "tvdb_id = COALESCE(excluded.tvdb_id, tvdb_id), title = COALESCE(excluded.title, title), "
            # A thumb on top of a star given by hand leaves that star as it was.
            "hand_rating = CASE WHEN excluded.is_thumb THEN hand_rating ELSE excluded.hand_rating END, "
            "hand_rated_at = CASE WHEN excluded.is_thumb THEN hand_rated_at ELSE excluded.hand_rated_at END, "
            "changed_at = CASE WHEN rating IS excluded.rating AND rated_at IS excluded.rated_at "
            "THEN changed_at ELSE excluded.changed_at END, "
            "rating = excluded.rating, rated_at = excluded.rated_at, is_thumb = excluded.is_thumb, gone_since = NULL",
            (media_type, trakt_id, tmdb_id, tvdb_id, title, rating, rated_at, int(thumb), *by_hand, stamp))
    if not whole:
        return 0
    rows = conn.execute("SELECT trakt_id, gone_since FROM trakt_ratings WHERE media_type = ? "
                        "AND rating IS NOT NULL", (media_type,)).fetchall()
    for trakt_id, gone_since in rows:
        if trakt_id in stars:
            continue
        gone_since = gone_since or first_look
        if gone_since and gone_since <= db.iso(now - SECOND_LOOK):
            # The star given by hand goes too, or a later thumb would bring it back.
            conn.execute("UPDATE trakt_ratings SET rating = NULL, rated_at = NULL, is_thumb = 0, hand_rating = NULL, "
                         "hand_rated_at = NULL, gone_since = ?, changed_at = ? WHERE media_type = ? AND trakt_id = ?",
                         (gone_since, stamp, media_type, trakt_id))
            removed += 1
        elif not gone_since or gone_since > stamp:  # later than now: the clock was wrong
            conn.execute("UPDATE trakt_ratings SET gone_since = ? WHERE media_type = ? AND trakt_id = ?",
                         (stamp, media_type, trakt_id))
    return removed


def _have(conn, media_type):
    """(stars we know of, how many of them wait for the second look)."""
    return conn.execute("SELECT COUNT(*), COUNT(gone_since) FROM trakt_ratings WHERE media_type = ? "
                        "AND rating IS NOT NULL", (media_type,)).fetchone()


def _summary(conn, read, removed=0):
    movies, shows, thumbs = conn.execute(
        "SELECT COALESCE(SUM(media_type = 'movie'), 0), COALESCE(SUM(media_type = 'show'), 0), "
        "COALESCE(SUM(is_thumb), 0) FROM trakt_ratings WHERE rating IS NOT NULL").fetchone()
    return {"read": read, "movies": movies, "shows": shows, "thumbs": thumbs, "by_hand": movies + shows - thumbs,
            "removed": removed}


def sync(conn, full=False):
    """Bring the table up to date. Returns counts:
    {"read": bool, "movies": n, "shows": n, "thumbs": n, "by_hand": n, "removed": n},
    or None if Trakt could not be read completely; then nothing was changed."""
    token = trakt_client.get_token(conn)
    if not token:
        return None  # it has told the user why
    now = _now()
    seen = {kind: {} for kind in GROUPS} | (db.get_state(conn, ACTIVITY_KEY) or {})
    try:
        # Asked before the lists: a star that comes in between is found next time.
        activity, _ = _get("/sync/last_activities", token)
        if not isinstance(activity, dict) or not all(isinstance(activity.get(g), dict) for g in GROUPS.values()):
            raise ValueError("no usable answer about the last changes")
        rated_at = {kind: activity[group].get("rated_at") for kind, group in GROUPS.items()}
        lists = {}
        for kind, known in seen.items():
            fresh = db.iso(now - READ_EVERY) < (known.get("read_at") or "") <= db.iso(now)
            if (full or not fresh or known.get("rated_at") != rated_at[kind] or known.get("empty_since")
                    or _have(conn, kind)[1]):
                lists[kind] = _read_list(kind, token)
    except (requests.exceptions.RequestException, ValueError) as e:
        log.warning(f"The stars on Trakt could not be read, nothing was changed: {redact(e)}")
        return None
    if not lists:
        return _summary(conn, read=False)

    # No star at all where we know some looks like a fault of Trakt. It counts
    # only when a second look, ten minutes later or more, says the same.
    believed = True
    for kind, (stars, whole) in lists.items():
        since = seen[kind].get("empty_since")
        if stars or not whole or not _have(conn, kind)[0]:
            seen[kind].pop("empty_since", None)
        elif not since or since > db.iso(now - SECOND_LOOK):
            seen[kind]["empty_since"] = since if since and since <= db.iso(now) else db.iso(now)
            believed = False
    if not believed:
        db.set_state(conn, ACTIVITY_KEY, seen)
        log.warning("Trakt sent an empty list of stars although some are known; nothing was changed, looking again")
        return None

    removed = 0
    with conn:
        for kind, (stars, whole) in lists.items():
            removed += _store(conn, kind, stars, whole, now, seen[kind].pop("empty_since", None))
            seen[kind].update(rated_at=rated_at[kind], read_at=db.iso(now))
    db.set_state(conn, ACTIVITY_KEY, seen)  # last: a crash before this only reads the lists again
    out = _summary(conn, read=True, removed=removed)
    log.info(f"Trakt stars: {out['movies']} films and {out['shows']} shows, {out['thumbs']} of them thumbs from "
             f"streaming apps, {out['by_hand']} given by hand; {removed} taken back")
    return out


# ============================================================
# FOR keep.py
# ============================================================
def _by_hand(conn, condition="1", params=()):
    """{(media_type, ext_id): (rating, rated_at)}; the newest one if two rows share an id."""
    out = {}
    for media_type, ext_id, rating, rated_at in conn.execute(
            "SELECT media_type, CASE media_type WHEN 'movie' THEN tmdb_id ELSE tvdb_id END AS ext_id, hand_rating, "
            "hand_rated_at FROM trakt_ratings WHERE rating IS NOT NULL AND hand_rating IS NOT NULL "
            f"AND ext_id IS NOT NULL AND {condition} ORDER BY hand_rated_at", params):
        out[(media_type, ext_id)] = (rating, rated_at)
    return out


def hand_stars(conn):
    """The stars that may decide: {(media_type, ext_id): (rating, rated_at)}.

    media_type 'movie' with the TMDB id or 'show' with the TVDB id; only stars
    given by hand since `stars.on_since`, and not removed since."""
    since = db.get_state(conn, STARS_ON_KEY)
    return _by_hand(conn, "hand_rated_at >= ?", (since,)) if since else {}


def old_hand_stars(conn):
    """Stars given by hand before that moment, same shape as hand_stars().
    While KEEP_MODE is off that is every one of them."""
    since = db.get_state(conn, STARS_ON_KEY)
    return _by_hand(conn, "hand_rated_at < ?", (since,)) if since else _by_hand(conn)
