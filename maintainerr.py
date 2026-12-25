"""Small client for Maintainerr (MAINTAINERR_URL, no key). Reads its rules and
collections and can start a rule run. It never adds a title to a collection:
nothing could save such a title any more.
"""

import json
import logging
import time
from datetime import datetime, timezone

import requests

import db
import media_automation as ma
import settings
from security_utils import redact

log = logging.getLogger("maintainerr")

NAMES = {"movie": "films", "show": "shows"}
# Maintainerr's own numbers for what a rule looks at: (service, property).
DATE_ADDED = {(1, 0), (2, 0), (6, 0), (6, 16)}  # Radarr, Sonarr, Jellyfin, Jellyfin's newest episode
TAGS = {(1, 2), (2, 2)}                         # the tags in Radarr and Sonarr
ENDED = {(2, 7)}                                # "show ended" in Sonarr
NOT_EQUAL, BEFORE = 3, 5                        # the actions "not equals" and "before"
DAYS, TEXT, TEXT_LIST = 0, 2, 4                 # the kind of a rule's value; days are stored as seconds
WARN_EVERY = 3600

_warned = {}  # text -> monotonic time last logged


def _warn(text):
    """Once an hour: the loop comes by every few seconds."""
    now = time.monotonic()
    if text not in _warned or now - _warned[text] >= WARN_EVERY:
        _warned[text] = now
        log.warning(text)


def _url(path):
    return f"{settings.value('MAINTAINERR_URL').rstrip('/')}/api{path}"


def _get(path):
    """The JSON answer, or None. One try; every caller comes by again."""
    try:
        # Not through the shared helper: it logs an error for every try, and this loop runs all day.
        resp = requests.get(_url(path), headers={"Accept": "application/json"}, timeout=ma._call_timeout(),
                            allow_redirects=False)
        if not 200 <= resp.status_code < 300:
            raise ValueError(f"HTTP {resp.status_code}")
        return resp.json()
    except (requests.exceptions.RequestException, ValueError) as e:
        _warn(f"Maintainerr could not be read: {redact(e)}")
        return None


def configured():
    """True if MAINTAINERR_URL is set."""
    return bool(settings.value("MAINTAINERR_URL"))


def _leave_tag():
    from keep import LEAVE_TAG  # here, because keep imports this module
    return LEAVE_TAG


def _rule_facts(rules):
    """(longest "added before N days" or None, every tag that is named, every answer to
    "has the show ended" that lets it leave)."""
    keep_days, tags, ended = [], set(), set()
    for rule in rules:
        try:
            rule = json.loads(rule["ruleJson"])
            looks_at, value = tuple(rule["firstVal"]), rule.get("customVal") or {}
            kind, text = value.get("ruleTypeId"), value.get("value")
            if looks_at in DATE_ADDED and rule["action"] == BEFORE and kind == DAYS:
                keep_days.append(int(text) // 86400)
            elif looks_at in ENDED:
                ended.add((str(text).strip().lower() in ("1", "true")) != (rule["action"] == NOT_EQUAL))
            elif looks_at in TAGS and kind in (TEXT, TEXT_LIST):
                if kind == TEXT_LIST or str(text).startswith("["):
                    text = json.loads(text) if isinstance(text, str) else text
                tags.update(str(tag).strip().lower() for tag in (text if isinstance(text, list) else [text]))
        except (AttributeError, KeyError, TypeError, ValueError):
            continue  # a rule of a kind we don't know says nothing about days or tags
    return max(keep_days, default=None), tags, ended


def rules():
    """The active rule group per type, or None if it could not be read:
    {"movie": {"group_id", "collection_id", "keep_days", "notice_days", "tags": set(),
    "ended": set()}, "show": {...}}.

    keep_days: the longest "added before N days" rule. tags: every tag a rule
    names. ended: {True} if only shows that have ended may leave. A type without a group is missing. Of several groups for one type
    the one that knows our tag counts, else the oldest."""
    if not configured():
        return None
    groups = _get("/rules?activeOnly=true")
    if not isinstance(groups, list):
        return None
    out = {}
    for group in groups:
        kind = group.get("dataType") if isinstance(group, dict) else None
        if kind not in NAMES or group.get("isActive") is False or not isinstance(group.get("id"), int):
            continue
        collection = group["collection"] if isinstance(group.get("collection"), dict) else {}
        keep_days, tags, ended = _rule_facts(group.get("rules") or [])
        found = {"group_id": group["id"], "collection_id": collection.get("id"), "keep_days": keep_days,
                 "notice_days": collection.get("deleteAfterDays"), "tags": tags, "ended": ended}

        def rank(entry):
            return (_leave_tag() not in entry["tags"], entry["group_id"])

        if kind not in out or rank(found) < rank(out[kind]):
            out[kind] = found
    return out


def run_rules(media_type):
    """Start the rule run of 'movie' or 'show'. True if it started, False if one
    is running already or it did not work (try again in the next pass)."""
    group = (rules() or {}).get(media_type)
    if group is None:
        return False
    if ma.DRY_RUN:
        log.info(f"[DRY RUN] Would run Maintainerr's rules for {NAMES[media_type]}")
        return False
    try:
        # Sent here and not through a helper: 409 is a normal answer, not an error to log.
        resp = requests.post(_url(f"/rules/{group['group_id']}/execute"), timeout=ma._call_timeout(),
                             allow_redirects=False)
    except requests.exceptions.RequestException as e:
        _warn(f"Maintainerr's rules for {NAMES[media_type]} could not be started: {redact(e)}")
        return False
    if 200 <= resp.status_code < 300:
        log.info(f"Maintainerr checks its rules for {NAMES[media_type]} now")
        return True
    if resp.status_code != 409:
        _warn(f"Maintainerr did not start its rules for {NAMES[media_type]} (HTTP {resp.status_code})")
    return False


def _when(text):
    try:
        moment = datetime.fromisoformat(text)
    except (TypeError, ValueError):
        return None
    return db.iso(moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc))


def collection_items(media_type):
    """What is in "Leaving Soon": a list of {"ext_id", "title", "added_at", "size"}
    (TMDB id for films, TVDB id for shows), or None if it could not be read.

    The first call is the whole list. The second one only adds the titles:
    Maintainerr leaves out there what Jellyfin does not know at the moment."""
    known = rules()
    if known is None:
        return None
    collection = (known.get(media_type) or {}).get("collection_id")
    if collection is None:
        return []
    members = _get(f"/collections/media?collectionId={collection}")
    if not isinstance(members, list) or not all(isinstance(member, dict) for member in members):
        return None
    page = _get(f"/collections/media/{collection}/content/1?size={len(members)}") if members else None
    named = page.get("items") if isinstance(page, dict) else None
    titles = {item.get("mediaServerId"): (item.get("mediaData") or {}).get("title")
              for item in named or [] if isinstance(item, dict)}
    key = "tmdbId" if media_type == "movie" else "tvdbId"
    return [{"ext_id": member.get(key), "title": titles.get(member.get("mediaServerId")),
             "added_at": _when(member.get("addDate")), "size": member.get("sizeBytes")} for member in members]


def validation_report():
    """[(level, label, detail)] like favorites.validation_report(); [] without a URL."""
    if not configured():
        return []
    known = rules()
    if known is None:
        return [("fail", "Maintainerr", f"no usable answer from {redact(settings.value('MAINTAINERR_URL'))}")]
    if not known:
        return [("fail", "Maintainerr", "answers, but has no active rule group for films or shows")]
    out = []
    for kind, group in sorted(known.items()):
        def days(key):
            return "?" if group[key] is None else group[key]
        out.append(("ok", f"Maintainerr ({NAMES[kind]})",
                    f"titles may leave {days('keep_days')} days after they were added, "
                    f"with {days('notice_days')} days' notice"))
    lacking = [NAMES[kind] for kind, group in sorted(known.items()) if _leave_tag() not in group["tags"]]
    if lacking:
        out.append(("info", "Maintainerr rules",
                    f"no rule for {' and '.join(lacking)} uses the tag '{_leave_tag()}', so a low star does not "
                    f"make them leave early"))
    return out
