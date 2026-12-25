"""At a glance: when Cascade last looked, what is wrong, and which part does what."""

import json
import logging
import sqlite3
from datetime import datetime

import alerts
import keep

from .. import db, features, runs

log = logging.getLogger("webui")


def _last_discovery():
    """The newest nightly search that has ended. A dry run is not recorded."""
    found = db.rows("SELECT started_at, finished_at, ok, detail FROM job_runs WHERE job = 'discovery' "
                    "AND finished_at IS NOT NULL ORDER BY id DESC LIMIT 1")
    if not found:
        return None
    run = found[0]
    try:
        detail = json.loads(run["detail"] or "{}")
        seconds = (datetime.fromisoformat(run["finished_at"]) - datetime.fromisoformat(run["started_at"])).total_seconds()
    except (TypeError, ValueError):
        detail, seconds = {}, None
    reason = "" if run["ok"] else str(detail.get("reason") or "unknown")
    return {"at": run["started_at"], "ok": bool(run["ok"]), "seconds": None if seconds is None else round(seconds),
            "text": alerts._REASONS.get(reason, reason and f"the search failed ({reason})"),
            "requested": detail.get("requested")}


_SERVICES = {service[0]: service[1] for service in alerts.SERVICES}
# alert key -> (page that helps, what is wrong). Alerts that end by themselves only.
_PROBLEMS = {
    "database": ("overview", "The database could not be used."),
    "trakt-auth": ("trakt", "The Trakt sign-in needs a look."),
    "trakt-auth-ended": ("trakt", "The Trakt sign-in has ended. Connect it again."),
    "discovery-silent": ("discovery", "The nightly search has not finished for more than a day."),
    "discovery-empty": ("filters", "The last nightly searches asked for nothing. A rule may be too strict."),
    "playback-loop": ("scheduler", "The playback check hangs. Press Restart scheduler."),
    "seasons-switched-on": ("cascade", "Many seasons were switched on in Sonarr at once, so nothing is fetched."),
    "sabnzbd-disk-full": ("connections", "SABnzbd has stopped because its disk is full."),
    "keep-setting": ("favorites", "The settings for stars and hearts can't be read. Choose them again."),
    "keep-held-leaving": ("favorites", "Many titles would lose their place at once. They wait for your word."),
    "keep-held-hearts": ("favorites", "Many hearts are gone at once. Their titles wait for your word."),
    "keep-held-profiles": ("favorites", "Many films would change their profile at once. They wait for your word."),
    "keep-failed": ("favorites", "Some titles could not be marked in Radarr, Sonarr or Jellyfin."),
    "queue-guard-stopped": ("downloads", "Many downloads were removed within a day, so nothing more is removed. It waits "
                                         "for your word."),
    "queue-guard-loop": ("downloads", "The same film or episode was removed from the queue three times within a day. "
                                      "Something keeps grabbing it."),
}
ONE_TIME = {"season-repair"}  # a message, not a state: nothing ever ends it


def _problems():
    """What the alerts say is wrong right now."""
    out, live = [], features.mode("keep") == "on"
    titles = {}
    for key, known in db.states("alert:").items():
        if key in ONE_TIME or not isinstance(known, dict) or (
                key.startswith("keep-") and key != "keep-setting" and not live) or (
                key.startswith("queue-guard-") and features.mode("queue") != "on"):
            continue
        if key.startswith("service-"):
            name = key.removeprefix("service-")
            page, text = "connections", f"{_SERVICES.get(name, name)} has not answered for hours."
        elif key.startswith("keep-still-leaving:"):
            titles = titles or {f"{row['media_type']}:{row['ext_id']}": row["title"] for row in
                                db.rows("SELECT media_type, ext_id, title FROM keep_titles WHERE verdict = 'keep'")}
            title = titles.get(key.removeprefix("keep-still-leaving:"))
            page, text = "favorites", (f"{title or 'A title you keep'} is kept, but Maintainerr still has it on its "
                                       "list to delete.")
        else:
            page, text = _PROBLEMS.get(key, ("alerts", "There is an open alert. The email about it or the log has the details."))
        out.append({"page": page, "text": text, "since": known.get("first")})
    if features.mode("keep") != "off" and keep._tag_problem():
        out.append({"page": "favorites", "text": "The tag for kept titles can't be used, so nothing is decided. Choose "
                                                 "another word.", "since": None})
    return out


def _overview(req):
    answer = {"last_poll": runs.last("poll"), "last_discovery": None, "problems": [], "features": features.states(),
              "waiting": features.waiting_keys(), "dry_run": features.dry_run_saved()}
    try:
        answer["last_discovery"] = _last_discovery()
        answer["problems"] = _problems()
    except sqlite3.Error as e:
        log.error("Web GUI: the overview could not read the database: %s", type(e).__name__)
        answer["problems"] = [{"page": "overview", "text": "The database can't be read.", "since": None}]
    return 200, answer


GET = {"/api/overview": _overview}
POST = {}
