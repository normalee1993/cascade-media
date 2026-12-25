"""People and viewing log: how much is recorded of whom, and the copy of Trakt's history.

The names come from /api/lookup/people and the ticks are settings, so this file
only has numbers. viewing_log.py owns the table and counts them.
"""

import settings
import viewing_log

from .. import db, jobs

JOB = "viewing-trakt"


def describe():
    """Asks nobody outside. No name of a person and no title is in here."""
    found = db.ask(viewing_log.summary) or {}
    return {"recording": bool(viewing_log.recorded()), "playing_now": found.get("playing_now") or 0,
            "people": found.get("people") or {}, "trakt": found.get("trakt"), "job": jobs.status(JOB)}


def _look(req):
    return 200, describe()


def _copy(req):
    """Read the whole Trakt history again. One that is running already is as good as a new one."""
    if not settings.value("AI_PROFILE_JELLYFIN_USER"):
        return 409, {"error": "Choose whose Trakt account this is and save it first."}
    if not viewing_log.recorded():
        return 409, {"error": "Nobody's history counts yet, so nothing is copied. Tick somebody and save first."}
    ok, message = jobs.start(JOB, "Copying the Trakt history", ["viewing_log.py", "import", "trakt"], own=True)
    if not ok and jobs.status(JOB)["state"] != "running":
        return 409, {"error": message}
    return 200, describe()


GET = {"/api/people": _look}
POST = {"/api/people/trakt": _copy}
