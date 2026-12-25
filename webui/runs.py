"""The last run of a job that has no row in the database: the poll, which comes
by every few minutes. In memory, so a restart forgets it."""

import threading
from datetime import datetime, timedelta, timezone

import db

_lock = threading.Lock()
_last = {}  # job -> what last() returns


def note(job, ok, seconds, text=""):
    """A run of `job` has just ended after `seconds`. `text`: why it failed, for people."""
    began = datetime.now(timezone.utc) - timedelta(seconds=seconds)
    with _lock:
        _last[job] = {"at": db.iso(began), "ok": bool(ok), "seconds": round(seconds), "text": text}


def last(job):
    """{"at" (its start), "ok", "seconds", "text"}, or None since the last restart."""
    with _lock:
        return dict(_last[job]) if job in _last else None


def forget():
    """Tests."""
    with _lock:
        _last.clear()
