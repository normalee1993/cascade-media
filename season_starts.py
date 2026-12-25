"""New shows start small (v1.16.0): a few episodes now, the rest at the first play.

Table `season_starts` remembers every season that waits for its first play or is
being fetched. `unlocked_seasons` keeps its meaning: the whole season was asked
for. So an older version of the container, which does not know this table, still
unlocks a waiting season when episode 1 is played.

Used by media_automation.py, which runs as a script of its own and inside the
scheduler. That module is always handed in as `api` and never imported here.

Rules that hold everywhere in here:
  - A poll, a webhook run and the loop work on the same rows at the same time. Who
    may do something is decided by one UPDATE or INSERT and its rowcount.
  - Every step is stored after it was done and is safe to do twice, so a crash
    at any point only repeats a step.
  - What could not be read is unknown, never "nothing": then nothing is fetched.
"""

import collections
import json
import logging
from datetime import datetime, timedelta, timezone

import requests

import alerts
import db
import settings
from security_utils import redact

log = logging.getLogger("media-automation")

SeasonPlan = collections.namedtuple("SeasonPlan", "kind wanted flag rest_exists")
# kind: 'start' (somebody asked for this season), 'preview' (episode 1 only) or 'whole'
# wanted: sorted episode numbers that are switched on now; flag: the season's own switch in Sonarr
# rest_exists: False if nothing is left to fetch later

Choice = collections.namedtuple("Choice", "first last previews")  # NEW_SHOW_* as (int, bool, bool)

QUIET_DAYS = timedelta(days=14)          # nothing aired for so long and nothing announced: the season is over
SEARCH_AGAIN = (timedelta(minutes=30), timedelta(hours=3), timedelta(hours=12), timedelta(hours=24))
SEARCH_LIMIT = 10                        # episodes in one repeated search: each one costs a query per indexer
GIVE_UP = timedelta(days=7)
YOUNG = timedelta(minutes=30)            # so long after the trigger a season is looked at in every pass
OLDER_EVERY = 300                        # seconds between two looks at the others
SWITCH_AGE = timedelta(minutes=10)       # a season switch counts as turned by hand once its row is that old
SWITCHED_SHOWS = 3                       # switched on in more shows than this at once: that was no wish
MARKED_SHOWS, MARKED_WITHIN = 3, timedelta(minutes=2)
FIRST_AGAIN = (timedelta(hours=3), timedelta(hours=12), timedelta(hours=24))  # when nobody had the first episodes
PLAYS_BACK = timedelta(hours=48)
BY_HAND = "monitored-in-sonarr"          # triggered_by of a season somebody switched on in Sonarr

_said = set()                            # what a dry run has said already, per process


# ------------------------------------------------------------------ small helpers
def _now():
    return datetime.now(timezone.utc)


def _time(text):
    """ISO text from Sonarr, Jellyfin or our own tables as an aware time, or None."""
    try:
        moment = datetime.fromisoformat(str(text).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


def _number(ep):
    number = ep.get("episodeNumber")
    return number if isinstance(number, int) else 0


def aired(ep, now):
    airs = _time(ep.get("airDateUtc") or "")
    return airs is not None and airs <= now


def say_once(conn, *what):
    """True the first time in this process and for this database. A dry run stores
    nothing, so it would announce the same thing at every pass."""
    # The path keeps two databases of one process (the tests) apart.
    file = next((row[2] for row in conn.execute("PRAGMA database_list") if row[1] == "main"), "")
    if (file, *what) in _said:
        return False
    _said.add((file, *what))
    return True


def _rows(conn, sql, params=()):
    cur = conn.execute(sql, params)
    names = [column[0] for column in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def _by_state(conn, state, series_id):
    rows = _rows(conn, "SELECT * FROM season_starts WHERE state = ? AND (? IS NULL OR sonarr_id = ?) "
                       "ORDER BY triggered_at, sonarr_id, season_number", (state, series_id, series_id))
    return {(row["sonarr_id"], row["season_number"]): row for row in rows}


def _change(conn, row, sql, params=(), state="fetching", extra="", extra_params=()):
    """UPDATE the row while it is still in `state`. True if it was."""
    with conn:
        return conn.execute(f"UPDATE season_starts SET {sql} WHERE sonarr_id = ? AND season_number = ? "
                            f"AND state = '{state}'{extra}",
                            (*params, row["sonarr_id"], row["season_number"], *extra_params)).rowcount == 1


def _dry(api):
    return bool(api.DRY_RUN) or settings.value("DRY_RUN")


def _wanted(row):
    try:
        return set(json.loads(row["wanted"]))
    except (TypeError, ValueError):
        return set()


def _setup_key(series_id):
    """Fact in app_state while a show is set up: {"since": time of the first try,
    "seasons": the ones somebody asked for, or None}."""
    return f"setup:{series_id}"


def _show_key(series_id):
    """Fact in app_state: this show was set up small. 1 once Sonarr leaves its new seasons to us."""
    return f"small-start:{series_id}"


# ----------------------------------------------------------------------- the plan
def choice():
    """The settings for a new show, read live."""
    return Choice(settings.value("NEW_SHOW_FIRST_EPISODES"), settings.value("NEW_SHOW_LAST_EPISODE"),
                  settings.value("NEW_SHOW_PREVIEWS"))


def season_plan(episodes, target_seasons, how, series, now):
    """What to switch on for a new show: {season number: SeasonPlan}. Pure.

    episodes: Sonarr's episode list; target_seasons: requested season numbers;
    how: a Choice; series: Sonarr's series; now: datetime in UTC."""
    seasons = {}
    for ep in episodes:
        seasons.setdefault(ep.get("seasonNumber", 0), []).append(ep)
    seasons.pop(0, None)
    targets = set(target_seasons) - {0}
    ended = bool(series.get("ended")) or str(series.get("status", "")).lower() == "ended"

    plan = {}
    for season in sorted(targets | set(seasons)):
        listed = seasons.get(season, [])
        if how.first <= 0:  # as before v1.16.0, episode 0 included
            numbers = sorted({_number(ep) for ep in listed})
            plan[season] = (SeasonPlan("whole", numbers, True, False) if season in targets else
                            SeasonPlan("preview", [n for n in numbers if n == 1], False, len(numbers) > 1))
            continue
        listed = [ep for ep in listed if _number(ep) > 0]
        numbers = sorted({_number(ep) for ep in listed})
        last = last_episode(listed, any(other > season for other in seasons), ended, now)
        if season in targets:
            wanted = set(numbers[:how.first]) | ({last} if how.last and last else set())
        else:
            wanted = {1} & set(numbers) if how.previews else set()
        wanted |= {_number(ep) for ep in listed if ep.get("hasFile")}  # what is there stays on
        if numbers and last and wanted == set(numbers):
            plan[season] = SeasonPlan("whole", numbers, True, False)
        else:
            plan[season] = SeasonPlan("start" if season in targets else "preview", sorted(wanted), False, True)
    return plan


def last_episode(episodes, has_later_season, ended, now):
    """Number of the season's last episode, or None while nobody can know it. Pure."""
    episodes = [ep for ep in episodes if _number(ep) > 0]
    if not episodes:
        return None
    last = max(_number(ep) for ep in episodes)
    # Midseason finales, and finales in the middle of a list, say nothing about the end.
    finale = any(str(ep.get("finaleType") or "").lower() in ("season", "series")
                 for ep in episodes if _number(ep) == last)
    if finale or has_later_season or ended:
        return last
    dates = [_time(ep.get("airDateUtc") or "") for ep in episodes]
    if None not in dates and max(dates) < now - QUIET_DAYS:
        return last
    return None


# ----------------------------------------------------------------------- the rows
def note_start(conn, series_id, title, plan, how, total_by_season):
    """Write a waiting row for every season of the plan that has a rest. Not in a dry run."""
    if settings.value("DRY_RUN"):
        return
    if how.first <= 0:
        drop_waiting(conn, series_id)
        return
    # A play between a first try that failed and this one counts for the waiting seasons.
    # The 75% rule counts from the end of the set-up, see counted_from().
    now = (db.get_state(conn, _setup_key(series_id)) or {}).get("since") or db.iso(_now())
    with conn:
        conn.execute("INSERT INTO app_state (key, value, updated_at) VALUES (?, '0', ?) "
                     "ON CONFLICT(key) DO NOTHING", (_show_key(series_id), now))
        for season, part in sorted(plan.items()):
            if not part.rest_exists:
                conn.execute("DELETE FROM season_starts WHERE sonarr_id = ? AND season_number = ? "
                             "AND state = 'waiting'", (series_id, season))
                continue
            asked = part.kind == "start"
            written = conn.execute(
                "INSERT INTO season_starts (sonarr_id, season_number, title, kind, first_count, want_last, wanted, "
                "known_total, state, started_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'waiting', ?) "
                "ON CONFLICT(sonarr_id, season_number) DO UPDATE SET title = excluded.title, kind = excluded.kind, "
                "first_count = excluded.first_count, want_last = excluded.want_last, wanted = excluded.wanted, "
                "known_total = excluded.known_total WHERE season_starts.state = 'waiting'",
                (series_id, season, title, part.kind, how.first if asked else int(how.previews),
                 int(asked and how.last), json.dumps(part.wanted), total_by_season.get(season), now))
            if written.rowcount == 1:
                # An unlock from before this set-up would keep claim() from ever winning.
                conn.execute("DELETE FROM unlocked_seasons WHERE sonarr_id = ? AND season_number = ?",
                             (series_id, season))


def drop_waiting(conn, series_id):
    """The set-up failed: forget the rows that still wait."""
    with conn:
        conn.execute("DELETE FROM season_starts WHERE sonarr_id = ? AND state = 'waiting'", (series_id,))
        conn.execute("DELETE FROM app_state WHERE key = ? AND NOT EXISTS "
                     "(SELECT 1 FROM season_starts WHERE sonarr_id = ?)", (_show_key(series_id), series_id))


def forget(conn, series_id):
    """The show is gone or starts from the beginning. Runs inside the caller's transaction."""
    conn.execute("DELETE FROM season_starts WHERE sonarr_id = ?", (series_id,))
    conn.execute("DELETE FROM app_state WHERE key IN (?, ?, ?)",
                 (_show_key(series_id), _setup_key(series_id), f"every:no-seasons:{series_id}"))


def begin_again(conn, series_id):
    """An older show is set up anew. Until that is done, what was watched before does not
    count, and every poll tries it again. Runs inside the caller's transaction."""
    now = db.iso(_now())
    conn.execute("INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES (?, ?, ?)",
                 (_setup_key(series_id), json.dumps({"since": now, "seasons": None}), now))


def unfinished(conn):
    """{series id: time of the first try} of the shows whose set-up did not get to its end."""
    return {int(key.split(":")[1]): _time(json.loads(value)["since"]) for key, value in conn.execute(
        "SELECT key, value FROM app_state WHERE key LIKE 'setup:%'")}


def asked_seasons(conn, series_id):
    """The seasons a set-up that did not get to its end was about, or None. The files it
    brought say nothing about what somebody asked for."""
    seasons = (db.get_state(conn, _setup_key(series_id)) or {}).get("seasons")
    return set(seasons) if seasons else None


def note_asked_seasons(conn, series_id, seasons):
    """Before the first change of a set-up; None once it is done."""
    if settings.value("DRY_RUN"):
        return
    if seasons:
        begun = db.get_state(conn, _setup_key(series_id)) or {"since": db.iso(_now())}
        db.set_state(conn, _setup_key(series_id), {**begun, "seasons": sorted(seasons)})
    else:
        db.del_state(conn, _setup_key(series_id))


def nothing_to_add(conn, series_id):
    """Catch-up found a show with files: whatever is missing there waits for a play."""
    with conn:
        conn.execute("UPDATE season_starts SET start_complete = 1 WHERE sonarr_id = ? AND state = 'waiting'",
                     (series_id,))


def waiting(conn, series_id=None):
    """{(series id, season number): row as dict} of the seasons that wait for their first play."""
    return _by_state(conn, "waiting", series_id)


def fetching(conn, series_id=None):
    """The same for the seasons that are being fetched."""
    return _by_state(conn, "fetching", series_id)


def unled(conn):
    """(series id, season number) of the seasons that are being fetched although nobody
    pressed Play in them yet."""
    return {key for key, row in fetching(conn).items() if row["trigger_episode"] is None}


def watching(conn, series_id, season_number, by, priority, episode):
    """Somebody presses Play in a season that was opened for another reason: from now on
    its downloads get the priority and the order of a play. True for the first play."""
    row = fetching(conn, series_id).get((series_id, season_number))
    if row is None or row["trigger_episode"] is not None or settings.value("DRY_RUN"):
        return False
    ranks = ("normal", "high", "force")
    if priority not in ranks or (row["priority"] in ranks and ranks.index(priority) < ranks.index(row["priority"])):
        priority = row["priority"]
    return _change(conn, row, "priority = ?, trigger_episode = ?, triggered_by = ?, triggered_at = ?",
                   (priority, episode, by, db.iso(_now())), extra=" AND trigger_episode IS NULL")


def triggered(conn, series_id):
    """Seasons of a show whose rest was asked for already."""
    return {row[0] for row in conn.execute("SELECT season_number FROM season_starts WHERE sonarr_id = ? "
                                           "AND state != 'waiting'", (series_id,))}


def claim(conn, series_id, season_number, title, by, priority, episode=None):
    """Exactly one caller, in whatever process, gets True: the season is his to fetch."""
    if settings.value("DRY_RUN"):
        return False
    now = db.iso(_now())
    with conn:
        won = conn.execute("INSERT INTO unlocked_seasons (sonarr_id, season_number, unlocked_by, unlocked_at) "
                           "VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
                           (series_id, season_number, by, now)).rowcount == 1
        if won:  # in the same transaction: an unlocked season without its row would never be fetched
            conn.execute(
                "INSERT INTO season_starts (sonarr_id, season_number, title, kind, first_count, wanted, "
                "start_complete, state, started_at, triggered_at, triggered_by, trigger_episode, priority) "
                "VALUES (?, ?, ?, 'unlock', 0, '[]', 1, 'fetching', ?, ?, ?, ?, ?) "
                "ON CONFLICT(sonarr_id, season_number) DO UPDATE SET state = 'fetching', "
                "triggered_at = excluded.triggered_at, triggered_by = excluded.triggered_by, "
                "trigger_episode = excluded.trigger_episode, priority = excluded.priority, "
                "monitored_at = NULL, searched_at = NULL, search_rounds = 0, finished_at = NULL",
                (series_id, season_number, title, now, now, by, episode, priority))
    return won


# ------------------------------------------------------------------- the triggers
def wakes(row, episode, finished=False):
    """True if this episode sets off the rest of a waiting season (NEW_SHOW_REST_TRIGGER)."""
    mode = settings.value("NEW_SHOW_REST_TRIGGER")
    if mode == "watched":
        return finished
    if mode == "last-start":
        first = sorted(_wanted(row))[:row["first_count"]]
        # Fewer announced than the setting asks for: the last of them is still to come,
        # unless nothing more is added to this start.
        return not row["first_count"] or (bool(first) and episode >= first[-1] and (
            len(first) == row["first_count"] or bool(row["start_complete"])))
    return True


def marked_together(plays, count=MARKED_SHOWS):
    """The plays that are really a list marked as watched: three or more shows
    within two minutes. `plays`: (show, time) pairs; the answer is a set of them.
    Goes by the dates alone, so it is the same at every poll. Pure."""
    plays = sorted((play for play in plays if play[1] is not None), key=lambda play: play[1])
    marked, start, done = set(), 0, 0
    window = collections.Counter()  # {show: plays} between start and end
    for end, (show, when) in enumerate(plays):
        window[show] += 1
        while when - plays[start][1] > MARKED_WITHIN:
            window[plays[start][0]] -= 1
            window += collections.Counter()  # drops the zeros
            start += 1
        if len(window) >= count:
            marked.update(plays[max(start, done):end + 1])
            done = end + 1
    return marked


def _windows(marked, known):
    """{show: [[from, to], ...]} of the marks and of those we knew already."""
    out = {show: [[_time(start), _time(end)] for start, end in spans] for show, spans in known.items()}
    for show, when in marked:
        out.setdefault(show, []).append([when, when])
    for show, spans in out.items():
        joined = []
        for start, end in sorted(spans):
            if joined and start - joined[-1][1] <= MARKED_WITHIN:
                joined[-1][1] = max(joined[-1][1], end)
            else:
                joined.append([start, end])
        out[show] = [[start.isoformat(), end.isoformat()] for start, end in joined]
    return out


def marks(conn, user_id, plays):
    """A function (show, time, small) that says whether a play was only a mark.

    plays: (show, season, time) of everything this person has watched. A list of
    several shows marked at once never counts. For a show that started `small`
    neither do two of its seasons at the same moment: nobody watches that fast.
    The times are remembered: when one show of a list is played later, its date
    moves, and the others would no longer look like a list."""
    key = f"marked:{_account(user_id)}"
    known = db.get_state(conn, key) or {}
    by_season = {}
    for show, season, when in plays:
        by_season.setdefault(show, []).append((season, when))
    found = {"lists": marked_together([(show, when) for show, _, when in plays]),
             "seasons": {(show, when) for show, watched in by_season.items()
                         for _, when in marked_together(watched, count=2)}}
    now = {part: _windows(marked, known.get(part) or {}) for part, marked in found.items()}
    if now != known and any(now.values()) and not settings.value("DRY_RUN"):
        db.set_state(conn, key, now)
    spans = {part: {show: [(_time(start), _time(end)) for start, end in times] for show, times in shows.items()}
             for part, shows in now.items()}

    def is_mark(show, when, small):
        return when is not None and any(start <= when <= end for part in ("lists", "seasons")[:1 + bool(small)]
                                        for start, end in spans[part].get(show, ()))
    return is_mark


def counted_from(conn):
    """{series id: time of the set-up} for the shows that started small: what was watched
    before that is from an earlier life of the show and opens nothing."""
    small = small_shows(conn)
    return {series_id: _time(at) for series_id, at in conn.execute(
        "SELECT sonarr_id, processed_at FROM processed_series") if series_id in small and _time(at)}


# ---------------------------------------------------------------------- the fetch
def _being_set_up(conn, api, series_id):
    """True while another process still sets the show up: its last pass could switch our episodes off."""
    row = conn.execute("SELECT status, processed_at FROM processed_series WHERE sonarr_id = ?",
                       (series_id,)).fetchone()
    return row is not None and row[0] == "in_progress" and not api._claim_is_stale(row[1], _now())


def _order(numbers, played):
    """Episode numbers in the order they will be watched: from the played one on, then earlier gaps."""
    played = played or 1
    return sorted(numbers, key=lambda n: (n < played, n))


def _search(conn, api, row, command, session):
    """Send a search for the season. False if another process was faster."""
    stamp, before, rounds = db.iso(_now()), row["searched_at"], row["search_rounds"]
    if not _change(conn, row, "searched_at = ?, search_rounds = ?", (stamp, rounds + 1),
                   extra=" AND searched_at IS ?", extra_params=(before,)):
        return False
    try:
        if not api.sonarr_post("/command", command, session=session):
            raise ValueError("Sonarr did not confirm the search")
    except requests.exceptions.ReadTimeout:
        # Sonarr got the request and may well be searching. Sent again at every pass it
        # would use up the indexers' limits; the next round looks for what is missing.
        raise
    except Exception:
        _change(conn, row, "searched_at = ?, search_rounds = ?", (before, rounds),
                extra=" AND searched_at = ?", extra_params=(stamp,))
        raise
    return True


def _push_waiting_release(api, records, missing, played, session):
    """SABnzbd was away when Sonarr found a release, which keeps it until its next
    RSS sync. Hand one over now if SABnzbd answers again."""
    numbers = {ep["id"]: _number(ep) for ep in missing}
    stuck = {numbers[r["episodeId"]]: r["id"] for r in records
             if r.get("episodeId") in numbers and r.get("id") is not None and not r.get("downloadId")
             and str(r.get("status", "")).lower() == "downloadclientunavailable"}
    if not stuck or not api.SABNZBD_API_KEY:
        return
    answer = api.sabnzbd_api("queue", {"limit": "1"}, session=session)
    if not isinstance(answer, dict) or "queue" not in answer:
        return
    first = _order(stuck, played)[0]
    try:
        api.sonarr_post(f"/queue/grab/{stuck[first]}", {}, session=session)
        log.info(f"  Handed the waiting release of E{first:02d} to SABnzbd")
    except (requests.exceptions.ConnectionError, requests.exceptions.Timeout):
        raise
    except requests.exceptions.RequestException as e:  # must not keep the other episodes from being searched
        log.info(f"  Sonarr could not hand over the waiting release of E{first:02d} yet: {redact(e)}")


def _too_soon(last, pause):
    """True until `pause` has passed since `last`. A time ahead of us is from a clock
    that was wrong and has been corrected since."""
    return last is not None and timedelta(minutes=-5) < _now() - last < pause


def _search_again(conn, api, row, missing, queued, session):
    """What neither arrived nor is on its way is searched again, less and less often."""
    absent = {_number(ep): ep["id"] for ep in missing if ep["id"] not in queued}
    rounds, last = max(row["search_rounds"], 1), _time(row["searched_at"])
    pause = SEARCH_AGAIN[min(rounds, len(SEARCH_AGAIN)) - 1]
    if not absent or _too_soon(last, pause):
        return
    # This search does not care about switches: ask whether somebody switched the show off.
    show = api.sonarr_get(f"/series/{row['sonarr_id']}", session=session)
    if not isinstance(show, dict) or show.get("monitored") is False:
        return
    order = _order(absent, row["trigger_episode"])
    # More than fit in one search take turns, or the first ones would block the others.
    start = (rounds - 1) * SEARCH_LIMIT % len(order) if len(order) > SEARCH_LIMIT else 0
    batch = order[start:start + SEARCH_LIMIT]
    if _search(conn, api, row, {"name": "EpisodeSearch", "episodeIds": [absent[n] for n in batch]}, session):
        log.info(f"  Searched again for {row['title']} Season {row['season_number']}: "
                 f"{', '.join(f'E{n:02d}' for n in batch)}")


def advance(conn, api, row, session=None):
    """The next steps for one season that is being fetched. Safe to repeat at any point.
    Returns 'fetching' or 'done'."""
    series_id, season = key = row["sonarr_id"], row["season_number"]
    row = fetching(conn, series_id).get(key)  # as it is now: another process may have been here
    if row is None:
        return "done"
    label = f"{row['title']} Season {season}"
    if _dry(api):
        if say_once(conn, "advance", *key):
            log.info(f"  [DRY RUN] Would go on fetching {label}")
        return "fetching"
    if _being_set_up(conn, api, series_id):
        return "fetching"

    episodes = api.sonarr_get(f"/episode?seriesId={series_id}&seasonNumber={season}", session=session)
    if not isinstance(episodes, list):
        raise ValueError(f"no usable episode list for {label}")
    episodes = [ep for ep in episodes if ep.get("seasonNumber") == season]
    now = _now()

    switched_on = row["monitored_at"] is not None
    if not switched_on and episodes:
        # Without the season's own switch, episodes announced from now on would stay off.
        # If only that fails, the known episodes still come, and it is tried again.
        try:
            api.set_season_flags(series_id, {season: True}, session=session)
            switched_on = True
        except api.BudgetExceeded:
            raise
        except Exception as e:
            log.warning(f"  Failed to switch on {label} itself, episodes announced later will be missing "
                        f"until it works: {redact(e)}")
        # A first episode that is off again and has no file was watched and deleted: it stays
        # away. Not if no play has opened the season (the 75% rule, a switch in Sonarr): then most
        # likely nobody has watched it, and a second download is better than a gap for good.
        gone = set() if row["trigger_episode"] is None else _wanted(row)
        off = [ep for ep in episodes if not ep.get("monitored") and not (_number(ep) in gone and not ep.get("hasFile"))]
        api.set_episodes_monitored([ep["id"] for ep in off], True, session=session)
        if switched_on:
            _change(conn, row, "monitored_at = ?", (db.iso(now),))
        on = {ep["id"] for ep in off}
        episodes = [{**ep, "monitored": True} if ep["id"] in on else ep for ep in episodes]

    missing = [ep for ep in episodes if ep.get("monitored") and not ep.get("hasFile") and aired(ep, now)]
    if not missing and switched_on and episodes:  # no episodes at all is no answer: there were some
        if _change(conn, row, "state = 'done', finished_at = ?", (db.iso(now),)):
            log.info(f"  {label} is complete as far as it has aired")
        return "done"
    if missing and row["searched_at"] is None:
        if _search(conn, api, row, {"name": "SeasonSearch", "seriesId": series_id, "seasonNumber": season}, session):
            log.info(f"  Triggered download for {label}")
        return "fetching"

    begun = _time(row["triggered_at"])
    if begun is None or now - begun > GIVE_UP:
        if _change(conn, row, "state = 'done', finished_at = ?", (db.iso(now),)):
            log.warning(f"  Giving up on {label}: {len(missing)} aired episodes are still missing after "
                        f"{GIVE_UP.days} days. Sonarr takes them if they turn up; a search in Sonarr may find them")
        return "done"
    if missing:
        queue = api.arr_queue("sonarr", session=session)
        if queue is not None:  # else unknown: they may all be on their way
            records = [record for record in queue if record.get("seriesId") == series_id]
            _push_waiting_release(api, records, missing, row["trigger_episode"], session)
            _search_again(conn, api, row, missing, {record.get("episodeId") for record in records}, session)
    return "fetching"


def drive(conn, api, session=None, stop_event=None):
    """Loop step: advance() for every season that is due. Returns how many are left."""
    rows = list(fetching(conn).values())
    if not rows:
        return 0
    now = _now()
    young = [row for row in rows if (_time(row["triggered_at"]) or now) > now - YOUNG]
    older = [row for row in rows if row not in young]
    young.reverse()  # who pressed Play last is waiting now
    if older and not _dry(api):
        if db.claim_every(conn, "season-fetch", OLDER_EVERY, now=now):
            turn = int(now.timestamp()) // OLDER_EVERY % len(older)  # so that no season is always the last
            older = older[turn:] + older[:turn]
        else:
            older = []
    left = len(rows)
    for row in young + older:
        if stop_event is not None and stop_event.is_set():
            break
        try:
            if advance(conn, api, row, session=session) == "done":
                left -= 1
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            log.warning(f"Fetching seasons stops for now, going on at the next pass: {redact(e)}")
            break
        except Exception as e:
            log.warning(f"  Could not go on with {row['title']} Season {row['season_number']}, "
                        f"trying again: {redact(e)}")
    return left


# ----------------------------------------------------------------------- the poll
def _account(user_id):
    return str(user_id or "").replace("-", "").lower()


def episode_numbers(item):
    """The numbers in a Jellyfin episode: two or more for a file that holds several."""
    first, last = item.get("IndexNumber"), item.get("IndexNumberEnd")
    if not isinstance(first, int):
        return set()
    if not isinstance(last, int) or not first <= last < first + 20:
        last = first
    return set(range(first, last + 1))


def check_recent_plays(conn, api):
    """Poll: plays from Jellyfin's activity log that the loop missed."""
    rows = waiting(conn)
    if not rows or settings.value("NEW_SHOW_REST_TRIGGER") == "watched":
        return
    since = _now() - PLAYS_BACK
    data = api.jellyfin_get("/System/ActivityLog/Entries", params={
        "minDate": since.strftime("%Y-%m-%dT%H:%M:%SZ"), "hasUserId": "true", "type": "VideoPlayback", "limit": 1000})
    entries = data.get("Items") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        log.warning("Jellyfin's activity log gave no usable list; looking for missed plays at the next poll")
        return
    tracked = {_account(user_id): user_id for user_id in api.JELLYFIN_USER_IDS}
    earliest = min((_time(row["started_at"]) or _now()) for row in rows.values())
    plays = []
    for entry in entries:
        when = api._parse_jf_datetime(entry.get("Date"))
        # The type is checked again: Jellyfin compares only a part of it, so "...Stopped" comes along.
        if (entry.get("Type") == "VideoPlayback" and entry.get("ItemId") and when is not None
                and when >= max(since, earliest) and _account(entry.get("UserId")) in tracked):
            plays.append((when, str(entry["ItemId"]), tracked[_account(entry["UserId"])]))
    if not plays:
        return
    plays.sort(reverse=True)  # the newest play of a season decides where to go on

    items, ids = {}, sorted({item_id for _, item_id, _ in plays})
    for start in range(0, len(ids), 50):
        found = api.jellyfin_get("/Items", params={"ids": ",".join(ids[start:start + 50])})
        items.update({_account(item.get("Id")): item for item in (found or {}).get("Items") or []})
    episodes = {i: item for i, item in items.items() if item.get("Type") == "Episode" and episode_numbers(item)}
    if not any(_account(item_id) in episodes for _, item_id, _ in plays):
        return
    all_series = api.sonarr_get("/series")
    if not isinstance(all_series, list):
        log.warning("Sonarr /series returned no usable list; looking for missed plays at the next poll")
        return
    by_title, by_tvdb = api._series_maps(all_series)
    for when, item_id, user_id in plays:
        item = episodes.get(_account(item_id))
        if item is None:
            continue
        name = item.get("SeriesName") or ""
        show = api._resolve_sonarr_series(name, item.get("SeriesId") or "", user_id, by_title, by_tvdb)
        row = rows.get((show["id"], item.get("ParentIndexNumber"))) if show else None
        number = max(episode_numbers(item))
        if row is None or number < 1 or when < (_time(row["started_at"]) or _now()) or not wakes(row, number):
            continue
        log.info(f"  A play that the loop missed: {name} S{row['season_number']:02d}E{number:02d}")
        try:
            _start_rest(conn, api, row, f"activity-log:{user_id}", number)
            del rows[(row["sonarr_id"], row["season_number"])]
        except Exception as e:
            log.error(f"  Could not start the rest of {name} Season {row['season_number']}: {redact(e)}")


def _start_rest(conn, api, row, by, episode=None):
    series_id, season = row["sonarr_id"], row["season_number"]
    episodes = api.sonarr_get(f"/episode?seriesId={series_id}")
    if not isinstance(episodes, list):
        raise ValueError("no usable episode list")
    return api.unlock_and_download_season(conn, series_id, season, row["title"], by, episodes,
                                          settings.value("NEW_SHOW_REST_PRIORITY"), trigger_episode=episode)


def small_shows(conn):
    """{series id: True once Sonarr leaves its new seasons to us} of the shows that were set up small."""
    shows = {row[0]: False for row in conn.execute(
        "SELECT DISTINCT sonarr_id FROM season_starts WHERE kind IN ('start', 'preview')")}
    for key, value in conn.execute("SELECT key, value FROM app_state WHERE key LIKE 'small-start:%'"):
        shows[int(key.split(":")[1])] = value == "1"
    return shows


def maintain(conn, api, all_series):
    """Poll: first episodes that were announced later, a switch somebody turned by hand, new seasons."""
    small = small_shows(conn)
    if not small:
        return
    dry = _dry(api)
    if not dry:
        # An older version of the container knew nothing of the row and unlocked the season itself.
        with conn:
            conn.execute("UPDATE season_starts SET state = 'done', finished_at = ? WHERE state = 'waiting' "
                         "AND EXISTS (SELECT 1 FROM unlocked_seasons u WHERE u.sonarr_id = season_starts.sonarr_id "
                         "AND u.season_number = season_starts.season_number)", (db.iso(_now()),))
    # While a set-up runs, or after it crashed, the switches in Sonarr are not ours yet.
    unfinished = {row[0] for row in conn.execute(
        "SELECT sonarr_id FROM processed_series WHERE status = 'in_progress'")}
    shows = [show for show in all_series if show["id"] in small and show["id"] not in unfinished
             and show.get("monitored") is not False]

    steps = [lambda: _leave_new_seasons_to_us(conn, api, [s for s in shows if not small[s["id"]]], dry)]
    by_hand, set_up = [], counted_from(conn)
    for show in shows:
        rows = {row["season_number"]: row for row in
                _rows(conn, "SELECT * FROM season_starts WHERE sonarr_id = ?", (show["id"],))}
        for row in rows.values():  # started_at can be the first of several tries, days before anything was searched
            row["begun"] = max(filter(None, (_time(row["started_at"]), set_up.get(show["id"]))), default=None)
        by_hand += [(show, rows[season]) for season in _switched_on(show, rows)]
        steps.append(lambda show=show, rows=rows: _look_after(conn, api, show, rows, dry))
        steps += [lambda row=row: _search_first_again(conn, api, row) for row in _first_missing(show, rows) if not dry]
    if len({show["id"] for show, _ in by_hand}) > SWITCHED_SHOWS:
        log.warning(f"  Seasons that wait for their first play were switched on in more than {SWITCHED_SHOWS} shows "
                    f"at once. That looks like an accident, so nothing is fetched")
        if not dry:
            alerts.notify(conn, "seasons-switched-on", "Many seasons were switched on in Sonarr",
                          f"{len(by_hand)} seasons that wait for their first play are switched on in Sonarr, in more "
                          f"than {SWITCHED_SHOWS} shows at once. Cascade Media would fetch all of them, so it does "
                          f"nothing. Switch off the seasons you do not want; {SWITCHED_SHOWS} shows or fewer are "
                          f"fetched at the next poll.")
    else:
        if not dry:
            alerts.resolve(conn, "seasons-switched-on")
        steps += [lambda row=row: _start_rest(conn, api, row, BY_HAND) for _, row in by_hand]
    for step in steps:
        try:
            step()
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout):
            raise  # Sonarr is away: the other shows would only wait for it too
        except Exception as e:
            log.warning(f"  Could not look after a show that started small, trying again at the next poll: {redact(e)}")


def _switched_on(show, rows):
    """Waiting seasons whose switch in Sonarr is on: we switched it off, so somebody wants the season."""
    for season in show.get("seasons") or []:
        row = rows.get(season.get("seasonNumber"))
        if (row and row["state"] == "waiting" and season.get("monitored") is True
                and (row["begun"] or _now()) < _now() - SWITCH_AGE):
            yield season["seasonNumber"]


def _first_missing(show, rows):
    """Waiting seasons whose first episodes did not come although they have aired: without
    them there is nothing to press Play on. Tried again for a week, less and less often."""
    for season in show.get("seasons") or []:
        row, numbers = rows.get(season.get("seasonNumber")), season.get("statistics") or {}
        # Without known_total it is from the catch-up, where nothing is searched before a play.
        if (row and row["state"] == "waiting" and row["known_total"] is not None
                and numbers.get("episodeFileCount", 0) < numbers.get("episodeCount", 0)):
            begun, pause = row["begun"], FIRST_AGAIN[min(row["search_rounds"], len(FIRST_AGAIN) - 1)]
            if begun and _now() - begun < GIVE_UP and not _too_soon(_time(row["searched_at"]) or begun, pause):
                yield row


def _search_first_again(conn, api, row):
    series_id, season = row["sonarr_id"], row["season_number"]
    episodes = api.sonarr_get(f"/episode?seriesId={series_id}&seasonNumber={season}")
    queue = api.arr_queue("sonarr")
    events = api.sonarr_get(f"/history/series?seriesId={series_id}&seasonNumber={season}")
    if not isinstance(episodes, list) or queue is None or not isinstance(events, list):
        raise ValueError(f"no usable answer about {row['title']} Season {season}")
    # On its way, or here before and deleted since.
    leave = {record.get("episodeId") for record in queue} | {
        event.get("episodeId") for event in events
        if event.get("eventType") in ("downloadFolderImported", "seriesFolderImported", "episodeFileDeleted")}
    now, wanted = _now(), _wanted(row)
    missing = [ep for ep in episodes if ep.get("seasonNumber") == season and _number(ep) in wanted
               and ep.get("monitored") and not ep.get("hasFile") and aired(ep, now) and ep["id"] not in leave]
    if missing and api.sonarr_post("/command", {"name": "EpisodeSearch", "episodeIds": [ep["id"] for ep in missing]}):
        log.info(f"  Searched again for the first episodes of {row['title']} Season {season}: "
                 f"{', '.join(f'E{_number(ep):02d}' for ep in missing)}")
    _change(conn, row, "searched_at = ?, search_rounds = search_rounds + 1", (db.iso(now),), state="waiting")


def _leave_new_seasons_to_us(conn, api, shows, dry):
    """Once per show: a season announced later must not arrive whole."""
    ids = [show["id"] for show in shows if show.get("monitorNewItems") != "none"]
    if dry:
        if ids:
            log.info(f"  [DRY RUN] Would keep Sonarr from switching on new seasons of {len(ids)} shows")
        return
    if ids and api.sonarr_put("/series/editor", {"seriesIds": ids, "monitorNewItems": "none"}) is None:
        raise ValueError("Sonarr did not confirm the change of the shows")
    for show in shows:
        db.set_state(conn, _show_key(show["id"]), 1)


def _look_after(conn, api, show, rows, dry):
    """First episodes, or the last one, that were not known at the set-up, and seasons that are new."""
    unlocked = {row[0] for row in conn.execute("SELECT season_number FROM unlocked_seasons WHERE sonarr_id = ?",
                                               (show["id"],))}
    listed = {s.get("seasonNumber"): s for s in show.get("seasons") or []}
    new = [number for number, season in listed.items() if number and number not in rows and number not in unlocked
           and (season.get("statistics") or {}).get("totalEpisodeCount") != 0]
    open_rows = [row for row in rows.values() if row["state"] == "waiting" and not row["start_complete"]]
    if not new and not open_rows:
        return
    episodes = api.sonarr_get(f"/episode?seriesId={show['id']}")
    if not isinstance(episodes, list):
        raise ValueError(f"no usable episode list for {show.get('title')}")
    how = choice()
    previews = how.previews or how.first <= 0
    for number in sorted(new):
        if any(ep.get("seasonNumber") == number for ep in episodes):
            row = {"sonarr_id": show["id"], "season_number": number, "title": show.get("title"), "kind": "preview",
                   "first_count": int(previews), "want_last": 0, "wanted": "[]", "known_total": None}
            _add_episodes(conn, api, show, row, episodes, dry, new=True)
    for row in open_rows:
        _add_episodes(conn, api, show, row, episodes, dry)


def _add_episodes(conn, api, show, row, episodes, dry, new=False):
    """Switch on and search what belongs to the small start and was never switched on
    before. A number that is in `wanted` stays alone: its file may have been deleted."""
    now, season = _now(), row["season_number"]
    listed = [ep for ep in episodes if ep.get("seasonNumber") == season and _number(ep) > 0]
    numbers = sorted({_number(ep) for ep in listed})
    ended = bool(show.get("ended")) or str(show.get("status", "")).lower() == "ended"
    last = last_episode(listed, any(ep.get("seasonNumber", 0) > season for ep in episodes), ended, now)
    if row["kind"] == "preview":
        want = {1} & set(numbers) if row["first_count"] else set()
    else:
        want = set(numbers[:row["first_count"]])
    complete = len(want) >= row["first_count"] or last is not None
    if row["want_last"]:
        want |= {last} if last else set()
        complete = complete and last is not None
    known = _wanted(row)
    fresh = [ep for ep in listed if _number(ep) in want - known and not ep.get("hasFile")]
    names = ", ".join(f"E{_number(ep):02d}" for ep in fresh)
    if dry:
        if fresh:
            log.info(f"  [DRY RUN] Would add {names} of {show.get('title')} Season {season}")
        return
    if fresh:
        api.set_episodes_monitored([ep["id"] for ep in fresh if not ep.get("monitored")], True)
        ids = [ep["id"] for ep in fresh if aired(ep, now)]
        if ids and not api.sonarr_post("/command", {"name": "EpisodeSearch", "episodeIds": ids}):
            raise ValueError("Sonarr did not confirm the search")
        log.info(f"  Added {names} of {show.get('title')} Season {season}")
    # Stored last: after a crash the same episodes are switched on and searched once more.
    values = (json.dumps(sorted(known | want)), len(numbers), int(complete))
    if not new:
        if values != (row["wanted"], row["known_total"], row["start_complete"]):
            _change(conn, row, "wanted = ?, known_total = ?, start_complete = ?", values, state="waiting")
        return
    with conn:
        conn.execute("INSERT INTO season_starts (sonarr_id, season_number, title, kind, first_count, wanted, "
                     "known_total, start_complete, state, started_at) VALUES (?, ?, ?, 'preview', ?, ?, ?, ?, "
                     "'waiting', ?) ON CONFLICT DO NOTHING",
                     (row["sonarr_id"], season, row["title"], row["first_count"], *values, db.iso(now)))


# ----------------------------------------------------------------------- the page
def _span(first, last):
    return f"episode {first}" if first == last else f"episodes {first} {'and' if last == first + 1 else 'to'} {last}"


def describe(how, seasons=3, episodes=8, episode_gb=None):
    """The sentence that shows what a Choice means for an example show. Pure.
    `episode_gb`: the size of an episode, if it is known."""
    whole = how.first <= 0 or how.first >= episodes
    first = episodes if whole else how.first
    last = how.last and first < episodes
    parts = ["all of season 1" if whole else
             _span(1, first) + (f" and the last one, episode {episodes}," if last else "") + " of season 1"]
    others = seasons - 1 if how.previews or how.first <= 0 else 0
    if others:
        parts.append("episode 1 of " + (f"season {seasons}" if others == 1 else
                                        f"seasons 2 {'and' if others == 2 else 'to'} {seasons}"))
    count = first + int(last) + others
    size = f", about {max(1, round(count * episode_gb))} GB" if episode_gb else ""
    rest = ""
    if how.first <= 0:
        rest = " The rest of a season follows when somebody starts watching it." if count < seasons * episodes else ""
    elif not whole or others:
        rest = " What fetches the rest of a season is set below."
    if how.first > 0 and not how.previews and seasons > 1:
        rest += " Later seasons follow when enough of the season before them is watched."
    return (f"A new show with {seasons} seasons of {episodes} episodes starts with {' and '.join(parts)}: "
            f"{count} of {seasons * episodes} episodes{size}.{rest}")
