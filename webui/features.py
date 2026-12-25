"""Which part of the container is live, which one only lists what it would do,
and which one is off.

The page has to tell what happens now, not what was saved a minute ago: a
setting with restart=True counts from the next start of the scheduler on. So
remember_running() keeps those values at the start, and a changed one waits.
"""

import os
import re
import sys

from . import overlay, schema

_running = {}  # KEY -> text at the start, for every setting that needs a restart


def _stored(key, text):
    """`text` of a setting in its stored form; None = not set."""
    if key == "DRY_RUN" and "--dry-run" in sys.argv[1:]:
        return "true"  # the command line beats a saved setting, see overlay.apply()
    field = schema.FIELDS[key]
    if text is None:
        return schema.normalize(field, field["default"])
    # A switch that is there but empty counts as off in the older modules.
    return schema.normalize(field, text) or ("false" if field["type"] == "bool" and field.get("blank") != "default"
                                             else schema.normalize(field, field["default"]))


def _now(key):
    """What the setting says at this moment in this process, the scheduler."""
    return _stored(key, os.environ.get(key))


def _next(key, saved):
    """What a process that starts now reads. `saved` is overlay.load(): the file may have
    been replaced from outside the page (`ops.py restore`), and only new processes see that."""
    return _stored(key, saved[key] if key in saved else overlay.base_value(key))


def remember_running():
    """Called once when the scheduler starts."""
    _running.clear()
    _running.update({key: _now(key) for key, field in schema.FIELDS.items() if field.get("restart")})


def dry_run_saved():
    """Is the general dry run switched on, for a process that starts now?"""
    return str(_next("DRY_RUN", overlay.load()) or "").strip().lower() == "true"


def waiting_keys():
    """The settings that were changed and need a restart to count. Undoing the
    change takes a setting off this list."""
    saved = overlay.load()
    return sorted(key for key, value in _running.items() if _next(key, saved) != value)


def value(key):
    """The text of the setting as the running scheduler uses it."""
    return _running[key] if key in _running else _now(key)


def _on(key):
    return value(key) == "true"


# mode() of a part: (mode by its own settings, True if the general dry run covers it).
def _discovery():
    return "on" if _on("TRAKT_DISCOVERY_ENABLED") else "off"


def _hearts():
    if not _on("FAVORITES_ENABLED"):
        return "off"
    return "dry-run" if _on("FAVORITES_DRY_RUN") else "on"


def _keep():
    """Like keep.mode(): the same titles are changed, so the hearts' dry run covers it."""
    chosen = value("KEEP_MODE")
    if chosen not in schema.MODES:
        return "off"
    return "dry-run" if chosen == "on" and _on("FAVORITES_DRY_RUN") else chosen


def _profiles():
    return _keep() if _on("KEEP_MANAGE_PROFILES") else "off"


def _queue():
    chosen = value("QUEUE_GUARD")
    return chosen if chosen in schema.MODES else "off"


def _viewing():
    # Read live, and a dry run doesn't matter to it. A name that was typed records nobody.
    ids = _next("HISTORY_USERS", overlay.load()).split(",")
    return "on" if any(re.fullmatch("[0-9a-f]{32}", person.strip().replace("-", "").lower()) for person in ids) else "off"


def _imports():
    return "on" if _next("AUTO_IMPORT_BLOCKED", overlay.load()) == "true" else "off"  # read by the poll only


def _nightly():
    return f"Every day at {value('TRAKT_DISCOVERY_TIME')} ({value('TRAKT_DISCOVERY_TZ')})"


def _what_hearts():
    return "Films and shows" if _on("FAVORITES_TAG_SERIES") else "Films only"


def _stars():
    stars = value("KEEP_STAR_THRESHOLD")
    return "Stars do nothing" if stars == "off" else "10 stars" if stars == "10" else f"{stars} stars or more"


def _both_profiles():
    return "" if value("FAVORITES_FROM_PROFILE") and value("FAVORITES_TO_PROFILE") else "Choose both film profiles first"


# keys: what the part depends on; the page says so while one of them waits for a restart.
# fresh: the work is done by a new process each time, so a saved dry run counts there at once.
# own: it only writes its own table, so a dry run doesn't matter to it.
FEATURES = (
    {"id": "discovery", "title": "Nightly picks", "page": "discovery", "mode": _discovery, "note": _nightly,
     "keys": ("TRAKT_DISCOVERY_ENABLED", "TRAKT_DISCOVERY_TIME", "TRAKT_DISCOVERY_TZ"), "fresh": True},
    {"id": "hearts", "title": "Hearts", "page": "favorites", "mode": _hearts, "note": _what_hearts,
     "keys": ("FAVORITES_ENABLED", "FAVORITES_DRY_RUN", "FAVORITES_TAG_SERIES", "FAVORITES_JELLYFIN_USER_IDS",
              "FAVORITES_TAG", "FAVORITES_FROM_PROFILE", "FAVORITES_TO_PROFILE", "DRY_RUN")},
    {"id": "keep", "title": "Stars and removed hearts", "page": "favorites", "mode": _keep, "note": _stars,
     "keys": ("KEEP_MODE", "FAVORITES_DRY_RUN", "FAVORITES_JELLYFIN_USER_IDS", "FAVORITES_TAG",
              "FAVORITES_FROM_PROFILE", "FAVORITES_TO_PROFILE", "DRY_RUN")},
    {"id": "profiles", "title": "Film profiles", "page": "favorites", "mode": _profiles, "note": _both_profiles,
     "keys": ("KEEP_MODE", "KEEP_MANAGE_PROFILES", "FAVORITES_DRY_RUN", "FAVORITES_FROM_PROFILE",
              "FAVORITES_TO_PROFILE", "DRY_RUN")},
    {"id": "queue", "title": "Repeated and refused downloads", "page": "downloads", "mode": _queue, "note": lambda: "",
     "keys": ("QUEUE_GUARD", "DRY_RUN")},
    {"id": "viewlog", "title": "Viewing log", "page": "people", "mode": _viewing, "note": lambda: "",
     "keys": ("HISTORY_USERS",), "own": True},
    {"id": "imports", "title": "Stuck imports", "page": "downloads", "mode": _imports, "note": lambda: "",
     "keys": ("AUTO_IMPORT_BLOCKED",), "fresh": True},
)


def states():
    """[{"id", "title", "page", "mode", "note", "waiting", "global", "own"}] for the page.

    mode     'off' | 'dry-run' | 'on', as it runs now
    waiting  a saved change of this part starts after a restart
    global   the general DRY_RUN turned 'on' into 'dry-run'
    own      it only writes its own table
    """
    changed, out = set(waiting_keys()), []
    dry_run = {True: _next("DRY_RUN", overlay.load()) == "true", False: value("DRY_RUN") == "true"}  # by `fresh`
    for part in FEATURES:
        mode = part["mode"]()
        dry = dry_run[bool(part.get("fresh"))] and not part.get("own")
        out.append({"id": part["id"], "title": part["title"], "page": part["page"],
                    "mode": "dry-run" if mode == "on" and dry else mode,
                    "note": part["note"]() if mode != "off" else "",
                    "waiting": bool(changed.intersection(part["keys"])),
                    "global": mode == "on" and dry, "own": bool(part.get("own"))})
    return out


def mode(name):
    """The mode of one part."""
    return next(part["mode"] for part in states() if part["id"] == name)
