#!/usr/bin/env python3
"""Small background jobs, each with its own rhythm.

The scheduler starts this script after every poll, as its own process with a
time limit, so that a slow Trakt can not hold up hearts or playback. A step that
fails is logged and the next one still runs. Two of these at once do each job
only once (db.claim_every, and a lock per step while it runs).

Usage: python housekeeping.py [run]
"""

import logging
import os
import sys
import traceback

import db
import media_automation as ma
import queue_guard
import settings
import trakt_ratings
import viewing_log
from security_utils import redact

log = logging.getLogger("housekeeping")


def _stars(conn):
    """The stars on Trakt; nobody needs them while they decide nothing."""
    if "off" in (settings.value("KEEP_MODE"), str(settings.value("KEEP_STAR_THRESHOLD"))):
        return "not due"
    return "ok" if trakt_ratings.sync(conn) else "failed"


def _blocks(conn):
    """Also while QUEUE_GUARD is off: what was blocked before is given back all the same."""
    queue_guard.release_blocks(conn, ma)


def _viewing(conn):
    """Trakt's history, title numbers and duplicates; nothing while nobody is recorded."""
    return viewing_log.upkeep(conn)


def _prune(conn):
    db.prune(conn)


STEPS = (  # (name, seconds between two runs or 0 for every time, time limit in seconds, fn(conn))
    ("stars", 0, 60, _stars),
    ("blocks", 24 * 3600, 60, _blocks),
    ("viewing", 3600, 120, _viewing),
    ("prune", 24 * 3600, 30, _prune),
)


def _run_step(conn, name, every, limit, fn):
    """"ok", "failed" or "not due". fn may answer with one of these words itself;
    its service calls get `limit` seconds in total."""
    with db.lock(f"housekeeping-{name}") as mine:
        if not mine or (every and not db.claim_every(conn, f"housekeeping:{name}", every)):
            return "not due"
        with ma.call_policy(limit):
            answer = fn(conn)
        return answer if answer in ("failed", "not due") else "ok"


def run(conn, steps=None):
    """Run what is due. Returns {name: "ok" | "failed" | "not due"}."""
    out = {}
    for name, every, limit, fn in STEPS if steps is None else steps:
        try:
            out[name] = _run_step(conn, name, every, limit, fn)
        except Exception:
            log.error(f"Housekeeping: the step '{name}' failed: {redact(traceback.format_exc())}")
            out[name] = "failed"
        finally:
            if conn.in_transaction:  # never hand half a step's work to the next one
                conn.rollback()
    return out


def main(argv):
    os.umask(0o007)
    args = [a for a in argv[1:] if a != "--dry-run"]  # the flag is handled by webui/overlay.py
    if args not in ([], ["run"]):
        print("Usage: python housekeeping.py [run]   # do the small background jobs that are due")
        return 0 if args[0] in ("help", "--help", "-h") else 2
    try:
        conn = db.connect()
    except Exception as e:
        log.error(f"Housekeeping can not use the database: {redact(e)}")
        return 1
    try:
        return 1 if "failed" in run(conn).values() else 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
