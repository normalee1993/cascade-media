"""Repeated and refused downloads: what left the queue, what waits for its hour,
what a dry run would remove, and the button that lets it go on after the brake."""

import sqlite3
from datetime import datetime, timedelta, timezone

import db as store
import queue_guard as job
import settings

from .. import db, features

SHOWN = 20  # downloads in one list
SAVED = timedelta(days=90)  # the time the page adds up


def _entry(row, **more):
    return {"app": job.APPS[row["app"]].name if row["app"] in job.APPS else row["app"], "title": row["title"] or "",
            "release": row["release"] or "", "reason": row["reason"], "detail": row["detail"] or "",
            "size": row["size_bytes"], **more}


def _hour(row):
    """When the hour of a refused download is up. A repeat has none."""
    return store.iso(datetime.fromisoformat(row["first_seen"]) + job.GRACE) if row["reason"] == "refused" else None


def _noted(row):
    """A download that was only looked at. gone: with "on" it would have left the queue."""
    until = _hour(row)
    return _entry(row, at=until or row["first_seen"], gone=until is None or job.over(row, row["last_seen"]))


def describe():
    """Everything the panel shows. Asks nobody outside."""
    mode = features.mode("queue")
    if mode == "on" and settings.value("DRY_RUN"):
        mode = "dry-run"  # just saved: this job obeys it before the restart
    brake = db.state(job.STOPPED_KEY) if mode == "on" else None
    if mode == "dry-run":
        noted = db.rows("SELECT * FROM queue_guard WHERE dry = 1 AND removed_at IS NULL ORDER BY first_seen DESC")
    elif brake:
        noted = db.rows("SELECT * FROM queue_guard WHERE dry = 1 AND removed_at IS NULL AND last_seen >= ? "
                        "ORDER BY first_seen DESC", (brake["at"],))
    else:
        noted = []
    waiting = db.rows("SELECT * FROM queue_guard WHERE dry = 0 AND removed_at IS NULL "
                      "ORDER BY first_seen") if mode == "on" else []
    removed = db.rows("SELECT * FROM queue_guard WHERE removed_at IS NOT NULL ORDER BY removed_at DESC, first_seen DESC "
                      "LIMIT ?", (SHOWN,))
    total = db.rows("SELECT COUNT(*) AS count, COALESCE(SUM(size_bytes), 0) AS bytes FROM queue_guard "
                    "WHERE removed_at >= ?", (store.iso(datetime.now(timezone.utc) - SAVED),))
    return {
        "mode": mode,
        "stopped": {"at": brake["at"], "count": brake["count"]} if brake else None,
        "removed": [_entry(row, at=row["removed_at"]) for row in removed],
        "waiting": [_entry(row, until=_hour(row)) for row in waiting],
        "would_remove": [_noted(row) for row in noted[:SHOWN]], "would_remove_total": len(noted),
        "saved": total[0] if total else {"count": 0, "bytes": 0},
    }


def _resume(req):
    """Let it go on. The next pass of the scheduler does the work."""
    if db.state(job.STOPPED_KEY) is None:  # also when there is no database yet
        return 200, {"ok": True, "message": "It had not stopped.", "queue": describe()}
    try:
        conn = store.connect(busy_ms=5000)
        try:
            job.resume(conn)
        finally:
            conn.close()
    except sqlite3.OperationalError as e:
        if "locked" in str(e) or "busy" in str(e):
            return 409, {"error": "The database is busy. Try again in a minute."}
        raise
    return 200, {"ok": True, "queue": describe(), "message": "Done. It goes on at the next check, within a minute."}


GET = {"/api/queue": lambda req: (200, describe())}
POST = {"/api/queue/resume": _resume}
