#!/usr/bin/env python3
"""What do these numbers mean for disk space? (the storage estimator)

Works out, month by month, how much space stays free with a given number of new
films and shows a week, and when the disks reach the reserve. It uses the real
sizes of the library.

It only informs. Nothing here may ever decide whether something is downloaded.

  estimate(), longest_keep(), show_sizes(), answer()   pure: no network, no settings
  collect_inputs()                                     reads Radarr, Sonarr and Maintainerr
  cached(), refresh()                                  the result, kept in app_state for 6 hours

GB and TB are decimal (1e9 and 1e12 bytes), because Radarr and Sonarr count bytes.

Usage:
  python estimator.py inputs     read the services again; one JSON object per line
  python estimator.py show --films 10 --shows 10 --first 2 --keep 180 --reserve 7
"""

import argparse
import json
import logging
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone

import db
from security_utils import redact

log = logging.getLogger("estimator")

DAYS_PER_MONTH = 365.25 / 12          # 30.4375
PICKS_PER_MONTH = DAYS_PER_MONTH / 7  # one title a week = 4.348 a month

STATE_KEY = "estimator:inputs"  # in app_state
CACHE_HOURS = 6
HISTORY_DAYS = 90       # longer lists have used up the container's memory
SOURCE_SECONDS = 30     # for one service, all its calls together
NEWEST = 150            # shows are measured on the newest picks (old ones are often longer and in lower
                        # quality), and these tell which profile new films get

KEEP_DAYS = 180         # when Maintainerr has no answer
NOTICE_DAYS = 30
OPENED_SHARE = 0.1      # picks somebody starts: a guess, until the container keeps its own log
OPENED_EXTRA_DAYS = 60  # and how much longer those stay
MONTHS = 36
ENDED_SHARE = 0.5       # shows that have ended, when Sonarr can't tell
TARGET_MONTHS = 24      # what "longest keep time" has to reach
RESERVE_SHARE = 0.10

NO_SIZES = "Radarr or Sonarr didn't answer, so there are no sizes yet."
MONTH_NAMES = ("January", "February", "March", "April", "May", "June", "July",
               "August", "September", "October", "November", "December")


# ============================================================
# THE FORMULA
# ============================================================
def _stock(rate, life_days, t):
    return rate * (t if life_days is None else min(t, life_days / DAYS_PER_MONTH))


def _life(keep_days, notice_days):
    return None if not keep_days else keep_days + notice_days   # 0 = never deleted


def estimate(free_tb, films_per_week, shows_per_week, film_gb, show_start_gb, show_rest_gb,
             other_tb_month, keep_days_films, keep_days_shows, *, start, notice_days_films=NOTICE_DAYS,
             notice_days_shows=NOTICE_DAYS, opened_share=OPENED_SHARE, opened_extra_days=OPENED_EXTRA_DAYS,
             ended_share=ENDED_SHARE, running_shows_leave=True, kept_film_gb=None, existing=(),
             reserve_tb=0.0, months=MONTHS):
    """Free space at the end of each month, and the month it falls below the reserve.

    `start` is today's date. `existing` lists what is on the disks now and will
    leave: (days until then, TB); None as days = stays. Keep days of 0 = for
    ever. `opened_extra_days`: how much longer an opened title stays, None = for
    ever. `kept_film_gb`: an opened film gets a heart, so a copy of this size
    takes its place and stays for ever. An opened show leaves only once it has
    ended, whatever the rule says about running ones: many rules let those go
    only if nobody ever opened them.
    A level exists only if everything unopened leaves one day.
    """
    films = films_per_week * PICKS_PER_MONTH * film_gb / 1000
    n = shows_per_week * PICKS_PER_MONTH / 1000
    first, opened_show = n * show_start_gb, n * (show_start_gb + show_rest_gb)
    o = opened_share
    kept = o * films_per_week * PICKS_PER_MONTH * kept_film_gb / 1000 if kept_film_gb else None
    r = 1.0 if running_shows_leave else ended_share      # unopened shows that may leave
    e = ended_share                                      # opened shows leave only once ended
    lf, ls = _life(keep_days_films, notice_days_films), _life(keep_days_shows, notice_days_shows)
    x = opened_extra_days
    of = None if x is None or lf is None else lf + x
    os_ = None if x is None or ls is None else ls + x
    free = []
    for t in range(months + 1):
        gone = sum(tb for leave_in, tb in existing
                   if leave_in is not None and t and leave_in <= t * DAYS_PER_MONTH)
        opened_films = films * o * _stock(1, of, t) if kept is None else kept * t
        disk = (films * (1 - o) * _stock(1, lf, t) + opened_films
                + (1 - o) * first * (r * _stock(1, ls, t) + (1 - r) * t)
                + o * opened_show * (e * _stock(1, os_, t) + (1 - e) * t))
        free.append(free_tb - other_tb_month * t + gone - disk)
    full = next((t for t, f in enumerate(free) if f < reserve_tb), None)
    m = None if full is None else start.month - 1 + full
    level = None if lf is None or ls is None or r < 1 else \
        (1 - o) * (films * lf + first * ls) / DAYS_PER_MONTH
    picks = (films if kept is None else films * (1 - o) + kept) + first + o * n * show_rest_gb
    return {"picks_tb_month": round(picks, 2),
            "total_tb_month": round(picks + other_tb_month, 2),
            "unopened_level_tb": None if level is None else round(level, 1),
            "free_tb": [round(f, 1) for f in free],
            "full_after_months": full,
            "full_month": None if m is None else f"{start.year + m // 12}-{m % 12 + 1:02d}"}


def longest_keep(target_months, step=10, lo=30, hi=730, **inputs):
    """The most keep days that leave space for `target_months`, or None: not possible.

    `inputs` is what estimate() takes, without the two keep days. `existing` may
    be a function of the keep days: a longer keep time also holds back what is
    on the disks now.
    """
    existing = inputs.pop("existing", ())
    inputs["months"] = target_months
    for keep in range(hi, lo - 1, -step):
        full = estimate(keep_days_films=keep, keep_days_shows=keep,
                        existing=existing(keep) if callable(existing) else existing,
                        **inputs)["full_after_months"]
        if full is None or full >= target_months:
            return keep
    return None


def show_sizes(shows, first, last, previews):
    """(GB a new show starts with, GB that follow once somebody opens it), on average.

    `shows`: [GB per episode, episodes of the first season, later seasons] per
    show. `first` episodes, 0 = the whole season; `last`: the season's last
    episode too; `previews`: episode 1 of each later season. None without shows.
    """
    if not shows:
        return None
    start = rest = 0.0
    for episode_gb, episodes, later in shows:
        now = min(episodes, first + bool(last)) if first else episodes
        start += (now + (later if previews else 0)) * episode_gb
        rest += (episodes - now) * episode_gb
    return start / len(shows), rest / len(shows)


# ============================================================
# READING THE SERVICES (GET only)
# ============================================================
def _list(answer, what):
    """The answer, if it is a list. Anything else is "not read", never "empty"."""
    if not isinstance(answer, list):
        raise ValueError(f"no usable list of {what}")
    return answer


def _number(value):
    """A size as a number; odd or missing ones count as 0."""
    try:
        value = float(value)
    except (TypeError, ValueError):
        return 0.0
    return value if 0 < value < float("inf") else 0.0


def _day(text):
    """The date in a service's time text, or None."""
    try:
        return date.fromisoformat(str(text)[:10])
    except ValueError:
        return None


def _id(value):
    """TMDB or TVDB number; the apps may write it as text."""
    return int(value) if str(value).isdigit() else None


def _averages(sizes):
    """{name: [bytes, ...]} -> {name: {"gb", "count"}}."""
    return {name: {"gb": round(sum(all_) / len(all_) / 1e9, 2), "count": len(all_)}
            for name, all_ in sorted(sizes.items())}


def seerr_user():
    """The number whose request tag marks the container's own titles, or None if it is not
    set: Seerr then files them under the owner of the API key, and so that person's own."""
    text = os.environ.get("SEERR_USER_ID", "").strip()
    return text if text.strip("0") else None


def _tag_ids(tags):
    """(ids of the container's request tag, ids of the tag that keeps a title).

    Seerr labels a request with the user's number and name: "3-name" in one app,
    "3 - name" in the other.
    """
    user = seerr_user()
    keep = os.environ.get("FAVORITES_TAG", "").strip().lower() or "favorites"
    labels = {tag["id"]: str(tag.get("label", "")).strip().lower() for tag in _list(tags, "tags")}
    picks = {i for i, label in labels.items() if user and re.match(rf"{re.escape(user)}\s*-", label)}
    return picks, {i for i, label in labels.items() if label == keep}


def _space(get):
    """Free and total TB of the disks behind the first root folder.

    Asked in one app only: both see the same disks, so adding them would count
    the space twice. The total is only in /diskspace, which also lists other disks.
    """
    root = _list(get("/rootfolder"), "root folders")[0]
    out = {"free_tb": float(root["freeSpace"]) / 1e12}
    path = root["path"].rstrip("/") + "/"
    disks = [d for d in _list(get("/diskspace"), "disks")
             if path.startswith(str(d.get("path", "?")).rstrip("/") + "/")]
    if disks:
        out["total_tb"] = float(max(disks, key=lambda d: len(d["path"]))["totalSpace"]) / 1e12
    return out


def _growth(get, now, id_key, deleted_event, new_picks):
    """TB a month that came in without the container's new picks: imports minus
    the copies they replaced. New picks are left out because the formula adds
    them itself. A file with two episodes is listed twice and counted once."""
    since = (now - timedelta(days=HISTORY_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    net = 0.0
    for event, sign in (("downloadFolderImported", 1), (deleted_event, -1)):
        seen = set()
        for item in _list(get(f"/history/since?date={since}&eventType={event}"), "events"):
            data = item.get("data") or {}
            if item.get(id_key) in new_picks or item.get("eventType", event) != event:
                continue
            if sign < 0 and str(data.get("reason", "")).lower() != "upgrade":
                continue
            file = (item.get(id_key), data.get("importedPath") or item.get("sourceTitle"), data.get("size"),
                    str(item.get("date"))[:16])
            if file not in seen:
                seen.add(file)
                net += sign * _number(data.get("size"))
    return net / 1e12 * DAYS_PER_MONTH / HISTORY_DAYS


def _read_radarr(api, now, got):
    get = api.radarr_get
    got.update(_space(get))
    picks, keepers = _tag_ids(get("/tag"))
    names = {p["id"]: p["name"] for p in _list(get("/qualityprofile"), "quality profiles")}
    by_profile, by_quality = defaultdict(list), defaultdict(list)
    titles, new_picks, profiles = [], set(), []
    since = (now - timedelta(days=HISTORY_DAYS)).date()
    for film in _list(get("/movie"), "films"):
        added, tags = _day(film.get("added")), set(film.get("tags") or [])
        pick = bool(tags & picks)
        if pick and added and added >= since:
            new_picks.add(film.get("id"))
        file = film.get("movieFile") or {}
        size, profile = _number(file.get("size")), names.get(film.get("qualityProfileId"))
        profiles.append((pick, str(added or ""), profile))
        if not size:
            continue
        if profile:
            by_profile[profile].append(size)
        by_quality[((file.get("quality") or {}).get("quality") or {}).get("name") or "Unknown"].append(size)
        if pick and added:
            titles.append([_id(film.get("tmdbId")), added.isoformat(), round(size / 1e12, 5),
                           "kept" if tags & keepers else ""])
    # Which profile do new films get? The one films wait on before a heart, else
    # the one most of the newest picks (or of all films) are on.
    wanted = os.environ.get("FAVORITES_FROM_PROFILE", "").strip()
    if wanted not in by_profile:
        newest = sorted((p for p in profiles if p[2] in by_profile), reverse=True)[:NEWEST]
        wanted = Counter(p[2] for p in newest).most_common(1)[0][0] if newest else None
    better = os.environ.get("FAVORITES_TO_PROFILE", "").strip()
    hearts = os.environ.get("FAVORITES_ENABLED", "").strip().lower() == "true"
    got.update(film_gb_by_profile=_averages(by_profile), film_gb_by_quality=_averages(by_quality),
               film_profile=wanted, film_picks=titles,
               kept_profile=better if hearts and better in by_profile and better != wanted else None)
    got["other_films_tb_month"] = _growth(get, now, "movieId", "movieFileDeleted", new_picks)


def _show_figures(show):
    """[GB per episode, episodes of the first season, later seasons], or None if
    the show has no files or no first season."""
    stats = show.get("statistics") or {}  # a show that is only announced has none
    files, size = _number(stats.get("episodeFileCount")), _number(stats.get("sizeOnDisk"))
    seasons = {s.get("seasonNumber"): s for s in show.get("seasons") or [] if s.get("seasonNumber")}
    if not files or not size or not seasons:
        return None
    first = seasons[min(seasons)]  # some shows count their seasons by year
    episodes = int(_number((first.get("statistics") or {}).get("totalEpisodeCount")))
    return [round(size / files / 1e9, 3), episodes, len(seasons) - 1] if episodes else None


def _read_sonarr(api, now, got):
    get = api.sonarr_get
    if got.get("free_tb") is None:
        got.update(_space(get))
    picks, keepers = _tag_ids(get("/tag"))
    figures, titles, new_picks = [], [], set()
    since = (now - timedelta(days=HISTORY_DAYS)).date()
    for show in _list(get("/series"), "shows"):
        added, tags = _day(show.get("added")), set(show.get("tags") or [])
        pick, ended = bool(tags & picks), bool(show.get("ended"))
        if pick and added and added >= since:
            new_picks.add(show.get("id"))
        size = _number((show.get("statistics") or {}).get("sizeOnDisk"))
        if pick and added and size:
            titles.append([_id(show.get("tvdbId")), added.isoformat(), round(size / 1e12, 5),
                           "kept" if tags & keepers else "" if ended else "running"])
        numbers = _show_figures(show)
        if numbers:
            figures.append((pick, str(added or ""), ended, numbers))
    # Only the picks if there are any, else the newest shows of the library.
    chosen = [f for f in figures if f[0]] or figures
    chosen = sorted(chosen, key=lambda f: f[1], reverse=True)[:NEWEST]
    got.update(shows=[f[3] for f in chosen], show_picks=titles,
               ended_share=round(sum(f[2] for f in chosen) / len(chosen), 3) if chosen else None)
    got["other_shows_tb_month"] = _growth(get, now, "seriesId", "episodeFileDeleted", new_picks)


def _read_maintainerr(api, now, got):
    import maintainerr  # here, because it loads the settings and the pure part must not need them

    known = maintainerr.rules()
    if known is None:
        raise ValueError("no usable rules")
    keep, notice, running, scheduled = {}, {}, None, {"films": [], "shows": []}
    for media_type, kind in maintainerr.NAMES.items():
        group = known.get(media_type)
        if group is None:
            continue
        if group["notice_days"] is None:
            keep[kind] = 0  # a group that never deletes
            continue
        if group["keep_days"]:
            keep[kind], notice[kind] = group["keep_days"], int(group["notice_days"])
            if kind == "shows":
                running = group["ended"] != {True}
        titles = maintainerr.collection_items(media_type)
        if titles is None:
            raise ValueError("no usable list of planned titles")
        for item in titles:
            day = _day(item["added_at"])
            if day:
                scheduled[kind].append([_id(item["ext_id"]), (day + timedelta(days=int(group["notice_days"]))).isoformat(),
                                        round(_number(item["size"]) / 1e12, 5)])
    got.update(keep=keep, notice=notice, running_shows_leave=running, scheduled=scheduled)


# Which service delivers what. The empty values are for a service that is not set up.
_FROM = (
    ("Radarr", "RADARR_URL", _read_radarr,
     {"film_gb_by_profile": {}, "film_gb_by_quality": {}, "film_profile": None, "kept_profile": None,
      "film_picks": [], "other_films_tb_month": 0.0}),
    ("Sonarr", "SONARR_URL", _read_sonarr,
     {"shows": [], "ended_share": None, "show_picks": [], "other_shows_tb_month": 0.0}),
    ("Maintainerr", "MAINTAINERR_URL", _read_maintainerr,
     {"keep": {}, "notice": {}, "running_shows_leave": None, "scheduled": None}),
)


def collect_inputs(api, now=None, last=None, phase=lambda text: None):
    """Everything answer() needs, read with GET requests only.

    `api` is the module media_automation, `last` an earlier result. What a
    service does not deliver is taken from `last` (else None) and the service is
    named in "stale". Each service gets SOURCE_SECONDS in total.
    """
    now = now or datetime.now(timezone.utc)
    last = last or {}
    got, stale = {"picks_known": seerr_user() is not None, "picks_user": seerr_user()}, []
    for name, setting, read, empty in _FROM:
        url = os.environ.get(setting, "") if name == "Maintainerr" else getattr(api, setting)
        if not url.strip():
            got.update(empty)
            continue
        phase(f"Reading {name}")
        try:
            with api.call_policy(SOURCE_SECONDS):
                read(api, now, got)
        except Exception as e:  # also an answer in an unknown form: the last known values are better
            log.warning(f"{name} could not be read completely: {type(e).__name__}: {redact(e)[:200]}")
            stale.append(name)
            for key in empty:
                got.setdefault(key, last.get(key))
    for key in ("free_tb", "total_tb"):
        if got.get(key) is None:
            got[key] = last.get(key)
    if last and {"Radarr", "Sonarr"} & set(stale):  # one list is still the one that was read with the number before
        got.update({key: last[key] for key in ("picks_known", "picks_user") if key in last})
    return {**got, "read_at": db.iso(now), "stale": stale}


# ============================================================
# CACHE
# ============================================================
def cached(conn, now=None, any_age=False):
    """The inputs read last, or None if there are none or they are over 6 hours old."""
    inputs = db.get_state(conn, STATE_KEY)
    if not isinstance(inputs, dict) or "read_at" not in inputs:
        return None
    oldest = db.iso((now or datetime.now(timezone.utc)) - timedelta(hours=CACHE_HOURS))
    return inputs if any_age or inputs["read_at"] > oldest else None


def refresh(conn, api, now=None, phase=lambda text: None):
    """Read the services and remember the result. If neither Radarr nor Sonarr
    answered, the cache and its time stay as they are."""
    inputs = collect_inputs(api, now, cached(conn, any_age=True), phase)
    if not {"Radarr", "Sonarr"} <= set(inputs["stale"]):
        db.set_state(conn, STATE_KEY, inputs)
    return inputs


def episode_gb(inputs):
    """The average size of an episode of the shows that were measured, or None."""
    shows = inputs.get("shows") if isinstance(inputs, dict) else None
    return sum(show[0] for show in shows) / len(shows) if shows else None


def summary(inputs):
    """The part of the inputs a page may show: no list of single titles or shows."""
    keep, notice = inputs.get("keep") or {}, inputs.get("notice") or {}
    return {**{key: inputs.get(key) for key in (
                "read_at", "stale", "free_tb", "total_tb", "film_gb_by_profile", "film_gb_by_quality",
                "film_profile", "kept_profile", "ended_share", "running_shows_leave",
                "other_films_tb_month", "other_shows_tb_month")},
            "keep": {kind: keep.get(kind, KEEP_DAYS) for kind in ("films", "shows")},
            "notice": {kind: notice.get(kind, NOTICE_DAYS) for kind in ("films", "shows")},
            "keep_from_maintainerr": sorted(keep), "picks_known": inputs.get("picks_known", True),
            "shows_measured": len(inputs.get("shows") or [])}


# ============================================================
# THE ANSWER FOR THE PAGE
# ============================================================
def _existing(inputs, keep, today):
    """[(days until it leaves, TB)] for what is on the disks now.

    Planned by Maintainerr: its day, or later if the keep time gets longer.
    Other picks: when their keep time is over, with the full notice. Old enough
    but not planned means somebody played it lately, so its time starts again.
    Kept titles never leave, nor do running shows if the rule spares them.
    """
    out = defaultdict(float)
    planned_by_type = inputs.get("scheduled")
    for kind, picks in (("films", inputs.get("film_picks")), ("shows", inputs.get("show_picks"))):
        days = keep[kind]
        if not days:
            continue  # for ever
        rule = (inputs.get("keep") or {}).get(kind)
        notice = (inputs.get("notice") or {}).get(kind, NOTICE_DAYS)
        planned = {ext_id or -n: (date.fromisoformat(day), tb)  # -n: a title without a number still counts
                   for n, (ext_id, day, tb) in enumerate((planned_by_type or {}).get(kind, ()), 1)}
        for ext_id, added, tb, state in picks or ():
            day, _ = planned.pop(ext_id, (None, 0))
            age = (today - date.fromisoformat(added)).days
            if state == "kept" or (state == "running" and inputs.get("running_shows_leave") is False
                                   and day is None):
                continue
            if day is not None:
                left = max((day - today).days, days + notice - age)
            elif planned_by_type is not None and rule and age > rule + 1:
                left = days + notice
            else:
                left = max(notice, days + notice - age)
            out[left] += tb
        for day, tb in planned.values():  # planned, but not one of our picks
            if day >= today:
                out[(day - today).days] += tb
    return sorted(out.items())


def _filled(inputs, values):
    """`values` with everything that was left out."""
    keep = values.get("keep")
    rule = {kind: (inputs.get("keep") or {}).get(kind, KEEP_DAYS) for kind in ("films", "shows")}
    reserve = values.get("reserve")
    if reserve is None:
        reserve = round((inputs.get("total_tb") or 0) * RESERVE_SHARE, 1)
    asked = {"films": values.get("films") or 0, "shows": values.get("shows") or 0,
             "first": values.get("first") or 0, "last": bool(values.get("last")),
             # Without a number of first episodes the previews always come.
             "previews": bool(values.get("previews", True)) or not values.get("first"),
             "keep": max(rule.values()) if keep is None else keep, "reserve": reserve,
             "profile": values.get("profile") or inputs.get("film_profile")}
    return asked, rule if keep is None else {"films": keep, "shows": keep}


def _usable(inputs):
    """False while something that every calculation needs was never read."""
    return None not in [inputs.get(key) for key in ("free_tb", "film_gb_by_profile", "shows",
                                                    "other_films_tb_month", "other_shows_tb_month")]


def _arguments(inputs, asked):
    """What estimate() needs for `asked`, without the keep days and `existing`."""
    if not _usable(inputs):
        raise LookupError(NO_SIZES)
    films = inputs["film_gb_by_profile"]
    film = films.get(asked["profile"])
    if asked["films"] and not film:
        raise LookupError("There is no film with a file on this quality profile yet, so its size is not known.")
    sizes = show_sizes(inputs["shows"], asked["first"], asked["last"], asked["previews"])
    if asked["shows"] and not sizes:
        raise LookupError("There is no show with a file yet, so its size is not known.")
    out = {"free_tb": inputs["free_tb"], "films_per_week": asked["films"], "shows_per_week": asked["shows"],
           "film_gb": film["gb"] if film else 0, "show_start_gb": sizes[0] if sizes else 0,
           "show_rest_gb": sizes[1] if sizes else 0,
           "other_tb_month": inputs["other_films_tb_month"] + inputs["other_shows_tb_month"],
           **{f"notice_days_{kind}": (inputs.get("notice") or {}).get(kind, NOTICE_DAYS) for kind in ("films", "shows")},
           "running_shows_leave": inputs.get("running_shows_leave") is not False,
           "reserve_tb": asked["reserve"]}
    if inputs.get("ended_share") is not None:
        out["ended_share"] = inputs["ended_share"]
    kept = films.get(inputs.get("kept_profile"))
    if kept:  # careful: every film somebody opens gets a heart and with it a big copy that stays
        out["kept_film_gb"] = kept["gb"]
    return out


def _tb(value, digits=2):
    """'7.2', '7', '20.96'."""
    return f"{value:.{digits}f}".rstrip("0").rstrip(".")


def _rate(value):
    return f"{value:.1f} TB" if value >= 0.05 or value <= -0.05 else "less than 0.1 TB"


def _sentence(asked, result, free_tb):
    counts = [f"{asked[kind]} {kind[:-1] if asked[kind] == 1 else kind}" for kind in ("films", "shows") if asked[kind]]
    total, reserve = result["total_tb_month"], asked["reserve"]
    total = f"the disks gain about {_rate(-total)}" if total <= -0.05 else f"it is {_rate(total)}"
    if counts:
        adds = "adds" if len(counts) == 1 and 1 in (asked["films"], asked["shows"]) else "add"
        text = (f"{' and '.join(counts)} a week {adds} about {_rate(result['picks_tb_month'])} a month. "
                f"With everything else {total} a month. ").replace("about less", "less")
    else:
        text = f"Without new films and shows {total} a month. "
    if round(free_tb, 2) < reserve:
        return text + f"Only {_tb(free_tb)} TB is free, so you are already below your reserve."
    aim = f"down to your reserve of {_tb(reserve)} TB" if reserve else "full"
    if result["full_month"] is None:
        return text + f"At this pace the disks are not {aim} within the next {MONTHS // 12} years."
    year, month = result["full_month"].split("-")
    return text + f"At this pace the disks are {aim} in {MONTH_NAMES[int(month) - 1]} {year}."


def answer(inputs, asked, saved, today):
    """The answer of `GET /api/estimate`, with its two sentences.

    `asked` and `saved` (the settings now): {"films", "shows", "first", "last",
    "previews", "keep", "reserve", "profile"}. first 0 = whole season, keep 0 =
    for ever, reserve 0 = none. Left out or None: keep as Maintainerr has it,
    reserve 10% of the disks, profile as new films get it, previews on, else 0.
    {"error": text} if a size that is needed is not known; "saved" is None if
    only the settings now need it.
    """
    def run(values):
        filled, keep = _filled(inputs, values)
        arguments = _arguments(inputs, filled)
        return filled, arguments, estimate(keep_days_films=keep["films"], keep_days_shows=keep["shows"],
                                           existing=_existing(inputs, keep, today), start=today, **arguments)
    try:
        asked, arguments, result = run(asked)
    except LookupError as e:
        return {"error": str(e)}
    try:
        now = run(saved)[2]
    except LookupError:
        now = None

    def longest(**changed):
        return longest_keep(TARGET_MONTHS, start=today, **{
            **arguments, "existing": lambda k: _existing(inputs, {"films": k, "shows": k}, today), **changed})
    days = longest()
    if days is None:
        second = f"No keep time gives you {TARGET_MONTHS} months at this pace."
        if longest(films_per_week=0, shows_per_week=0) is not None:
            second += " Fewer titles a week would."
    elif days >= 730:  # the end of the slider, not a limit
        full = estimate(keep_days_films=0, keep_days_shows=0, start=today, months=TARGET_MONTHS,
                        existing=_existing(inputs, {"films": 0, "shows": 0}, today), **arguments)["full_after_months"]
        more = " or longer" if full is None or full >= TARGET_MONTHS else ""
        second = f"To have space for {TARGET_MONTHS} months, unopened titles can stay {days} days{more}."
    else:
        second = f"To have space for {TARGET_MONTHS} months, unopened titles can stay at most {days} days."
    return {"asked": asked, "start": today.strftime("%Y-%m"),
            "result": {"picks_tb_month": result["picks_tb_month"], "total_tb_month": result["total_tb_month"],
                       "full_month": result["full_month"], "free_tb": result["free_tb"],
                       "level_tb": result["unopened_level_tb"]},
            "saved": now and {"full_month": now["full_month"], "free_tb": now["free_tb"]},
            "longest_keep": {"months": TARGET_MONTHS, "days": days},
            "free_now": round(inputs["free_tb"], 2),
            "sentence": _sentence(asked, result, inputs["free_tb"]),
            "second_line": second}


# ============================================================
# COMMAND LINE
# ============================================================
def _say(**line):
    print(json.dumps(line, ensure_ascii=False), flush=True)


def _cmd_inputs(conn, api, args):
    inputs = refresh(conn, api, phase=lambda text: _say(phase=text))
    if not _usable(inputs):
        _say(error=NO_SIZES)
        return 1
    if {"Radarr", "Sonarr"} <= set(inputs["stale"]):
        _say(error="Radarr and Sonarr didn't answer, so these numbers are older.")
        return 1
    _say(result=summary(inputs))
    return 0


def _cmd_show(conn, api, args):
    inputs = cached(conn) or refresh(conn, api)
    asked = {key: getattr(args, key) for key in
             ("films", "shows", "first", "last", "previews", "keep", "reserve", "profile")}
    out = answer(inputs, asked, asked, date.today())
    print(out.get("error") or f"{out['sentence']}\n{out['second_line']}")
    if not inputs.get("picks_known", True):
        print("SEERR_USER_ID was not set when your library was read, so your own new titles are counted twice, and "
              "of those on the disks only what Maintainerr has planned already is expected to leave.")
    if inputs["stale"]:
        print(f"Not up to date: {', '.join(inputs['stale'])} didn't answer.")
    return 1 if "error" in out else 0


def main(argv=None):
    parser = argparse.ArgumentParser(prog="estimator.py", description="What your numbers mean for disk space.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("inputs", help="read the services again").set_defaults(run=_cmd_inputs)
    show = commands.add_parser("show", help="say in words what these numbers mean")
    show.set_defaults(run=_cmd_show)
    show.add_argument("--films", type=int, default=10, help="new films a week")
    show.add_argument("--shows", type=int, default=10, help="new shows a week")
    show.add_argument("--first", type=int, default=0, help="first episodes of a show, 0 = whole season")
    show.add_argument("--last", action="store_true", help="the season's last episode too")
    show.add_argument("--no-previews", dest="previews", action="store_false", help="no episode 1 of later seasons")
    show.add_argument("--keep", type=int, help="days an unopened title stays, 0 = for ever")
    show.add_argument("--reserve", type=float, help="TB to keep free")
    show.add_argument("--profile", help="Radarr quality profile of new films")
    argv = sys.argv[1:] if argv is None else argv
    args = parser.parse_args([a for a in argv if a != "--dry-run"])  # the page's jobs pass it on; here all is read-only

    import media_automation as api  # here, because the pure part must not need the settings
    try:
        conn = db.connect()
        try:
            return args.run(conn, api, args)
        finally:
            conn.close()
    except Exception as e:
        text = f"{type(e).__name__}: {redact(e)[:200]}"
        if args.command == "inputs":
            _say(error=text)
        else:
            print(text, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
