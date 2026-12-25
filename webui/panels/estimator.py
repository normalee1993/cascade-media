"""The storage estimator: what the numbers on its sliders mean for the disks.

The services are only read by a job of its own (estimator.py inputs), because
the lists are several megabytes. This file calculates with what that job stored.
"""

from datetime import date, datetime, timedelta, timezone

import db as store
import estimator
import settings

from .. import db, jobs

JOB = "estimator"
MOST_A_WEEK = 30       # the end of the sliders, unless the settings now are more
MOST_KEEP_DAYS = 730


def saved():
    """The numbers of the settings now. Weekly: seven nights at the nightly limits,
    counted as trakt_discovery._per_type_limits() does it."""
    total, shows, films = (settings.value(key) for key in (
        "TRAKT_MAX_REQUESTS_PER_CYCLE", "TRAKT_MAX_SHOW_REQUESTS", "TRAKT_MAX_MOVIE_REQUESTS"))
    kinds = {kind for kind, key in (("films", "TRAKT_DISCOVER_MOVIES"), ("shows", "TRAKT_DISCOVER_SHOWS"))
             if settings.value("TRAKT_DISCOVERY_ENABLED") and settings.value(key)}

    def weekly(kind, own):
        if kind not in kinds:
            return 0
        return 7 * ((own or total) if shows or films else total // len(kinds))
    return {"films": weekly("films", films), "shows": weekly("shows", shows),
            "first": settings.value("NEW_SHOW_FIRST_EPISODES"), "last": settings.value("NEW_SHOW_LAST_EPISODE"),
            "previews": settings.value("NEW_SHOW_PREVIEWS")}


def _inputs():
    """What was read last, of any age, or None."""
    found = db.state(estimator.STATE_KEY)
    return found if isinstance(found, dict) and "read_at" in found else None


def describe():
    """What the sliders need. old: the services should be read again."""
    inputs, job = _inputs(), jobs.status(JOB)
    oldest = store.iso(datetime.now(timezone.utc) - timedelta(hours=estimator.CACHE_HOURS))
    return {"state": job["state"], "phase": job.get("phase"), "error": job.get("error"),
            "old": inputs is None or inputs["read_at"] <= oldest
            or inputs.get("picks_user") != estimator.seerr_user(),  # another number since then
            "inputs": estimator.summary(inputs) if inputs else None, "saved": saved()}


def _look(req):
    return 200, describe()


def _refresh(req):
    """Read the services again. One that is running already is as good as a new one."""
    ok, message = jobs.start(JOB, "Reading your library", ["estimator.py", "inputs"], timeout=180, heavy=False)
    if not ok and jobs.status(JOB)["state"] != "running":
        return 500, {"error": message}
    return 200, describe()


def _flag(req, name, now):
    text = req.arg(name)
    return now if text == "" else text in ("1", "true")


def _calculate(req):
    """What is left out counts as in the settings; no keep days: as Maintainerr has it.
    A size that is not known is an answer too: {"error": text}."""
    inputs, now = _inputs(), saved()
    if inputs is None:
        return 200, {"error": estimator.NO_SIZES}

    def whole(name, hi):
        return round(req.number(name, now[name], 0, hi))
    profile = req.arg("profile")
    asked = {**{kind: whole(kind, max(MOST_A_WEEK, now[kind])) for kind in ("films", "shows")}, "first": whole("first", 100),
             "last": _flag(req, "last", now["last"]), "previews": _flag(req, "previews", now["previews"]),
             "keep": round(req.number("keep", 0, 0, MOST_KEEP_DAYS)) if req.arg("keep") else None,
             "reserve": round(req.number("reserve", 0, 0, 10000), 1) if req.arg("reserve") else None,
             "profile": profile if profile in (inputs.get("film_gb_by_profile") or {}) else None}
    return 200, estimator.answer(inputs, asked, now, date.today())


GET = {"/api/estimate/inputs": _look, "/api/estimate": _calculate}
POST = {"/api/estimate/refresh": _refresh}
