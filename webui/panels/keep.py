"""What stays and why: the numbers, what a dry run would do, what was decided,
and what a brake of keep.py holds back."""

import hashlib
import json
import sqlite3

import db as store
import keep as job

from .. import db, features

SHOWN = 50   # titles in one list; the totals say how many there are
RECENT = 20
PATIENCE = 20  # seconds; a pass of the scheduler over the same titles can take a minute

ACTIONS = {"keep": "keep", "leave_early": "release", "protection_off": "end", "none": "end"}
UNDO = "docker exec cascade-media python keep.py undo"


def _entry(media, title, action, reason, **more):
    return {"media": media, "title": title or "?", "action": action, "reason": reason, "effects": [], **more}


def _decided(row, **more):
    # 'released': somebody took our tag off in Radarr or Sonarr, so the title is not kept any more.
    action = "end" if row["tag_owner"] == "released" else ACTIONS.get(row["verdict"], "end")
    entry = _entry(row["media_type"], row["title"], action, job.WHY.get(row["reason"], row["reason"] or ""), **more)
    if action == "release" and row["applied_at"] and not row["held"]:  # only what has really happened
        entry["effects"] = [f"Marked with the tag {job.LEAVE_TAG}"]
    return entry


def _counts(titles, live, gone):
    """How many titles are kept, by what, and how many may leave early. `gone`: titles
    that are not in Radarr or Sonarr any more."""
    why = {(row["media_type"], row["ext_id"]): "star" if row["reason"] == "star" else
           "hand" if row["reason"] == "tag" else "heart"
           for row in titles if row["verdict"] == "keep" and row["tag_owner"] != "released"}
    if not live:
        # keep_titles stands still then. The hearts and the tags are still read, and still protect.
        why = {key: reason for key, reason in why.items() if reason == "star"}
        for row in db.rows("SELECT media_type, ext_id, source FROM keep_signals "
                           "WHERE state IN ('on', 'missing') ORDER BY source DESC"):  # tags first: a heart wins
            if (row["media_type"], row["ext_id"]) not in gone:
                why[(row["media_type"], row["ext_id"])] = "hand" if row["source"] == "tag" else "heart"
    kept = list(why.values())
    return {"heart": kept.count("heart"), "star": kept.count("star"), "hand": kept.count("hand"),
            "leave_early": len(_leaving(titles))}


def _leaving(titles):
    return [row for row in titles if row["verdict"] == "leave_early" and row["applied_at"] and not row["held"]
            and row["reason"] != "undone"]


def _preview():
    """What the last dry run came to. It is written down when it changes."""
    plan = db.state(job.PREVIEW_KEY)
    if not isinstance(plan, dict):
        return [], None, 0
    entries = [_entry(entry["media_type"], entry["title"], ACTIONS.get(entry["verdict"], "end"),
                      job.WHY.get(entry["reason"], ""), held=bool(entry["held"])) for entry in plan.get("titles", [])]
    entries += [_entry("movie", title, "profile", "", held=False) for title in plan.get("films", [])]
    return entries, plan.get("at"), plan.get("rename") or 0


def _held(titles, gone):
    """What the brakes hold back, None if nothing: the same as `keep.py confirm` lets go.

    `early`        so many of them get the tag that lets a title go early
    `fingerprint`  of everything that is held, also of what `items` cuts off. The button
                   sends it back, so nobody lets go what the page did not show.
    Titles that left Radarr or Sonarr (`gone`) are only part of the fingerprint."""
    everybody = [row for row in titles if row["held"]]
    known = {(row["media_type"], row["ext_id"]) for row in everybody}
    waiting = [row for row in everybody if (row["media_type"], row["ext_id"]) not in gone]
    hearts_held = db.state(job.HEARTS_KEY) or []
    hearts = {(key[0], key[1]) for key in hearts_held}
    films = db.state(job.PROFILES_KEY) or {}
    if not (waiting or hearts - known - gone or films.get("films")):
        return None
    reasons = []
    if any(row["held"] == job.HELD_LEAVING for row in waiting):
        reasons.append(f"More than {job.LEAVING_LIMIT} titles would lose their protection or leave early within 24 hours.")
    if hearts - known - gone or any(row["held"] == job.HELD_HEARTS for row in waiting):
        reasons.append("Several hearts disappeared from Jellyfin close together, or all hearts of one account.")
    if films.get("films"):
        reasons.append("Radarr's list shows no Remux file at all, which looks like a fault. Check Radarr first."
                       if films.get("why") == "no-remux" else "Many films would change their quality profile in one go.")
    if films.get("why") != "no-remux":  # nobody is asked to agree to a fault
        reasons[-1] += " If you expected this, let them go."
    names = {(row["media_type"], row["ext_id"]): row["title"] for row in titles}
    items = [_entry(row["media_type"], row["title"], "end", "its heart is gone", why="hearts")
             if row["held"] == job.HELD_HEARTS else _decided(row, why="leaving") for row in waiting]
    items += [_entry(media, names.get((media, ext)) or "A title that is not in Radarr or Sonarr", "end",
                     "its heart is gone", why="hearts") for media, ext in sorted(hearts - known - gone)]
    items += [_entry("movie", title, "profile", "to the upgrade profile" if role == "to" else "to the normal profile",
                     why="profiles") for _, title, role in films.get("films") or []]
    counts = {why: sum(1 for item in items if item["why"] == why) for why in ("leaving", "hearts", "profiles")}
    everything = [sorted([row["media_type"], row["ext_id"], row["held"], row["verdict"]] for row in everybody),
                  sorted(hearts_held), films.get("why"), sorted([ext, role] for ext, _, role in films.get("films") or [])]
    return {"total": len(items), "counts": counts, "reasons": reasons, "items": items[:SHOWN],
            "early": sum(1 for row in waiting if row["verdict"] == "leave_early"),
            "fingerprint": hashlib.sha256(json.dumps(everything).encode()).hexdigest()[:16]}


def describe():
    """Everything the panel shows. Asks nobody outside."""
    mode = features.mode("keep")
    titles = db.rows("SELECT media_type, ext_id, title, verdict, reason, decided_at, applied_at, tag_owner, held "
                     "FROM keep_titles ORDER BY decided_at DESC, title")
    # Most titles that may leave are deleted one day. They stay in the table, but nothing is marked any more.
    gone = {tuple(key) for key in db.state(job.MISSING_KEY) or []}
    there = [row for row in titles if (row["media_type"], row["ext_id"]) not in gone]
    preview, preview_at, rename = _preview() if mode == "dry-run" else ([], None, 0)
    held = _held(titles, gone) if mode == "on" else None
    done = [row for row in titles if row["applied_at"] and not row["held"] and row["reason"] != "undone"] \
        if mode == "on" else []
    left = _leaving(there) if mode == "off" else []
    return {
        "mode": mode,
        "threshold": features.value("KEEP_STAR_THRESHOLD"),
        "counts": _counts(there, live=mode == "on", gone=gone),
        "preview": preview[:SHOWN], "preview_total": len(preview), "preview_at": preview_at,
        "preview_rename": rename,
        "recent": [_decided(row, at=row["decided_at"]) for row in done[:RECENT]],
        "open": sum(1 for row in there if not row["applied_at"] and not row["held"]) if mode == "on" else 0,
        "held": held,
        "stopped": " ".join(held["reasons"]) if held else None,
        "leftover": {"count": len(left), "tag": job.LEAVE_TAG, "command": UNDO} if left else None,
    }


def _confirm(req):
    """Let go what is held back, if it is still what the page has shown. The next pass
    of the scheduler does the work."""
    seen = req.json().get("fingerprint")
    if features.mode("keep") != "on":
        return 409, {"error": "This part does not change anything right now, so nothing is held back."}
    try:
        with store.lock(job.LOCK, wait=PATIENCE) as mine:
            if not mine:
                return 409, {"error": "The scheduler is busy with the same titles. Try again in a minute."}
            before = describe()["held"]
            if before is None:
                return 200, {"ok": True, "message": "Nothing is held back any more.", "keep": describe()}
            if seen != before["fingerprint"]:
                return 409, {"error": "What is held back has changed, so nothing was let go. Look at it again."}
            conn = store.connect(busy_ms=5000)
            try:
                failed = job.COMMANDS["confirm"](conn)
            finally:
                conn.close()
    except sqlite3.OperationalError as e:
        if "locked" in str(e) or "busy" in str(e):
            return 409, {"error": "The database is busy. Try again in a minute."}
        raise
    if failed:
        return 500, {"error": "It did not work. The container's log has the details."}
    return 200, {"ok": True, "keep": describe(),
                 "message": "Done. Cascade does it at the next check, within a minute; film profiles follow within "
                            "15 minutes."}


GET = {"/api/keep": lambda req: (200, describe())}
POST = {"/api/keep/confirm": _confirm}
