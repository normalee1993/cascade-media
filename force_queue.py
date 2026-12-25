"""The rest of a season in the order it will be watched, ahead of everything (v1.16.0).

SABnzbd puts the job that was set to Force last on top, and setting Force on a
job that already has it moves nothing. So the list is worked through from last
to first, and jobs that have Force already are moved with `switch`.

media_automation is handed in as `api` and never imported here.
"""

import logging
import re

import alerts
import season_starts
from security_utils import redact

log = logging.getLogger("media-automation")

DISK_FULL = "sabnzbd-disk-full"  # alert
LEVELS = {"normal": 0, "high": 1, "force": 2}


def wanted_order(jobs):
    """Job ids, the one to download first in front. Pure.

    jobs: {"nzo": id, "episode": lowest episode number in it, "played": episode the
    viewer started, "played_at": ISO time}. Episodes after the played one come first,
    by distance, then earlier gaps; ties go to the latest play."""
    def rank(job):
        played = job["played"] or 1
        return (0, job["episode"] - played) if job["episode"] >= played else (1, job["episode"])

    order = []
    for job in sorted(sorted(jobs, key=lambda job: job["played_at"] or "", reverse=True), key=rank):
        if job["nzo"] not in order:
            order.append(job["nzo"])
    return order


def _priority(slot):
    return str(slot.get("priority", "")).strip().lower()


def moves(order, slots):
    """[("force" | "switch", job id)] that bring SABnzbd's queue into `order`, or []. Pure.

    slots: SABnzbd's queue from top to bottom. A paused job is left out; while a
    job with priority Repair is there, nothing is switched."""
    forced = {slot.get("nzo_id"): _priority(slot) == "force" for slot in slots}
    paused = {slot.get("nzo_id") for slot in slots if str(slot.get("status", "")).lower() == "paused"}
    order = [nzo for nzo in order if nzo in forced and nzo not in paused]
    if any(_priority(slot) == "repair" for slot in slots):
        # A job switched next to it would become a Repair job too.
        repair = {slot.get("nzo_id") for slot in slots if _priority(slot) == "repair"}
        return [("force", nzo) for nzo in reversed(order) if not forced[nzo] and nzo not in repair]
    queue = [slot.get("nzo_id") for slot in slots]
    if queue[:len(order)] == order and all(forced[nzo] for nzo in order):
        return []
    steps = []
    for nzo in reversed(order):
        if forced[nzo] and queue[0] == nzo:
            continue  # on top already; SABnzbd would refuse to move it
        steps.append(("switch" if forced[nzo] else "force", nzo))
        queue.remove(nzo)
        queue.insert(0, nzo)
    return steps


def _gigabytes(text):
    """SABnzbd's sizes: '12.50' (GB), '500M', '1.5T'. None if it is no size."""
    match = re.fullmatch(r"\s*([\d.]+)\s*([KMGTP]?)B?\s*", str(text), flags=re.I)
    try:
        return float(match[1]) * 1024 ** ("KMGTP".index((match[2] or "G").upper()) - 2)
    except (TypeError, ValueError):
        return None


def _disk_is_full(api, queue, session):
    """True if SABnzbd stands still and has no room for its biggest job. Force would
    make it go on downloading. A pause by hand or by the quota is no reason."""
    if queue.get("paused") is not True:
        return False
    answer = api.sabnzbd_api("get_config", {"section": "misc"}, session=session)
    config = answer.get("config") if isinstance(answer, dict) else None
    misc = config.get("misc") if isinstance(config, dict) else None
    misc = misc if isinstance(misc, dict) else {}
    biggest = max([(_gigabytes(slot.get("mb")) or 0) / 1024 for slot in queue.get("slots") or []], default=0)
    for free, keep in (("diskspace1", "download_free"), ("diskspace2", "complete_free")):
        free = _gigabytes(queue.get(free))
        if free is not None and free < max((_gigabytes(misc.get(keep)) or 0) + biggest, 1):
            return True
    return False


def _jobs(api, rows, records, session):
    """[{"nzo", "episode", "played", "played_at", "level"}] for the downloads of the
    seasons in `rows` that bring an episode nobody has yet."""
    jobs = []
    for (series_id, season), row in rows.items():
        mine = [r for r in records if r.get("seriesId") == series_id and r.get("downloadId")]
        if not mine:
            continue
        episodes = api.sonarr_get(f"/episode?seriesId={series_id}&seasonNumber={season}", session=session)
        if not isinstance(episodes, list):
            log.warning(f"  No usable episode list for {row['title']}; its downloads keep their place for now")
            continue
        numbers = {ep["id"]: ep.get("episodeNumber") or 0 for ep in episodes
                   if ep.get("seasonNumber") == season and not ep.get("hasFile")}
        lowest = {}
        for record in mine:
            number = numbers.get(record.get("episodeId"))
            if number is not None:
                nzo = record["downloadId"]
                lowest[nzo] = min(number, lowest.get(nzo, number))
        jobs += [{"nzo": nzo, "episode": number, "played": row["trigger_episode"], "played_at": row["triggered_at"],
                  "level": LEVELS.get(row["priority"], 1)} for nzo, number in lowest.items()]
    return jobs


def enforce(conn, api, session=None):
    """Loop step. Returns the number of jobs that were moved."""
    rows = season_starts.fetching(conn)
    if not rows or not api.SABNZBD_API_KEY:
        if not api.DRY_RUN:
            alerts.resolve(conn, DISK_FULL)  # nobody is waiting any more
        return 0
    records = api.arr_queue("sonarr", session=session)
    if not records:
        return 0  # nothing on its way, or unknown
    jobs = _jobs(api, rows, records, session)
    if not jobs:
        return 0
    answer = api.sabnzbd_api("queue", session=session)
    queue = answer.get("queue") if isinstance(answer, dict) else None
    if not isinstance(queue, dict) or not queue.get("slots"):
        return 0
    slots = {slot.get("nzo_id"): slot for slot in queue["slots"]}

    moved = 0
    for job in jobs:
        if job["level"] < LEVELS["force"] and job["nzo"] in slots:
            moved += api.sabnzbd_raise_priority(slots[job["nzo"]], job["level"], session=session) is True
    order = wanted_order([job for job in jobs if job["level"] == LEVELS["force"]])
    steps = moves(order, queue["slots"])
    if not steps:
        return moved
    if api.DRY_RUN:
        if season_starts.say_once(conn, "order", *order):
            log.info(f"  [DRY RUN] Would bring {len(steps)} downloads to the top of SABnzbd's queue")
        return moved
    if _disk_is_full(api, queue, session):
        log.warning("SABnzbd has stopped because its disk is full; no download is set to Force")
        alerts.notify(conn, DISK_FULL, "SABnzbd has stopped: its disk is full",
                      "SABnzbd is paused and has no room for its next downloads. Somebody is waiting for episodes, "
                      "but Cascade Media sets nothing to Force while the disk is full. Make room, then resume "
                      "SABnzbd; the episodes move to the top by themselves.")
        return moved
    alerts.resolve(conn, DISK_FULL)
    done = 0
    for step, nzo in steps:
        if step == "force":
            confirmed = api.sabnzbd_raise_priority(slots[nzo], LEVELS["force"], session=session)
        else:
            confirmed = api.sabnzbd_switch(nzo, 0, session=session)
        if confirmed is True:
            done += 1
        else:
            log.info(f"  SABnzbd did not move the download {redact(nzo)}; looking again at the next pass")
    if done:
        log.info(f"  Moved {done} downloads to the top of SABnzbd's queue, in the order they will be watched")
    return moved + done
