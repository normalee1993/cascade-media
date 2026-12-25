#!/usr/bin/env python3
"""
Media Automation for Unraid
- Sets new TV shows to: Requested season full + Episode 1 of all other seasons,
  or only the first episodes until somebody presses Play (season_starts.py)
- Monitors Jellyfin watch progress and auto-downloads next season at 75%
- Queries Seerr to determine which season was actually requested
- Runs on a configurable schedule
"""

# GUI-saved settings (webui/) are layered over the container's environment
# here, BEFORE anything below reads configuration. No-op when none are saved.
from webui import overlay as _config_overlay
_config_overlay.apply()

import contextlib
import requests
import json
import re
import time
import os
import logging
import sqlite3
import sys
import threading
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import alerts
import db
import force_queue
import queue_guard
import season_starts
import settings
from security_utils import (clamp_retry_after, jellyfin_auth_headers, redact, redact_exception,
                            same_host_redirect,
                            tighten_file_mode)

# ============================================================
# LOGGING (must be before config so log is available)
# ============================================================
logging.basicConfig(
    level=getattr(logging, os.getenv("LOG_LEVEL", "INFO").strip().upper(), logging.INFO),
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y/%m/%d %H:%M:%S"
)
log = logging.getLogger("media-automation")
# urllib3 logs every request line (query string included) at DEBUG, which would
# put SABnzbd's ?apikey= and TMDB's ?api_key= into docker logs whenever
# LOG_LEVEL=DEBUG. Keep it at WARNING regardless of LOG_LEVEL (S7).
logging.getLogger("urllib3").setLevel(logging.WARNING)

# ============================================================
# CONFIGURATION (overridable via environment variables)
# ============================================================
def get_float_env(key, default):
    """Get float from environment with validation."""
    try:
        return float(os.getenv(key, str(default)))
    except ValueError:
        log.error(f"Invalid {key}='{os.getenv(key)}', must be a number. Using default: {default}")
        return default

def get_int_env(key, default):
    """Get integer from environment with validation."""
    try:
        return int(os.getenv(key, str(default)))
    except ValueError:
        log.error(f"Invalid {key}='{os.getenv(key)}', must be an integer. Using default: {default}")
        return default

SONARR_URL = os.getenv("SONARR_URL", "")
SONARR_API_KEY = os.getenv("SONARR_API_KEY", "")

# Radarr (movies). No client existed before Phase 3; mirrors the Sonarr config.
RADARR_URL = os.getenv("RADARR_URL", "")
RADARR_API_KEY = os.getenv("RADARR_API_KEY", "")

# Phase 3: auto-resolve "matched by ID" import blocks in Sonarr/Radarr. Master
# toggle; default on whenever the relevant *_API_KEY is configured. Set to
# "false" to disable even when keys are present.
AUTO_IMPORT_BLOCKED = os.getenv("AUTO_IMPORT_BLOCKED", "true").strip().lower() == "true"

JELLYFIN_URL = os.getenv("JELLYFIN_URL", "")
JELLYFIN_API_KEY = os.getenv("JELLYFIN_API_KEY", "")

SEERR_URL = os.getenv("SEERR_URL", "")
SEERR_API_KEY = os.getenv("SEERR_API_KEY", "")

# Watch progress threshold (0.75 = 75% of season watched triggers next season download)
WATCH_THRESHOLD = get_float_env("WATCH_THRESHOLD", 0.75)
if not 0 < WATCH_THRESHOLD <= 1:
    log.warning(f"WATCH_THRESHOLD={WATCH_THRESHOLD} is out of range (0-1), using 0.75")
    WATCH_THRESHOLD = 0.75

# How far back to look for newly added series (in hours)
NEW_SERIES_LOOKBACK_HOURS = get_int_env("NEW_SERIES_LOOKBACK_HOURS", 48)

# A processed_series row stuck in 'in_progress' beyond this many minutes is
# considered abandoned (the owning subprocess crashed or was killed mid-setup)
# and may be re-claimed by a later run so the series self-heals instead of
# staying permanently half-configured. See claim_series_for_processing().
STALE_CLAIM_MINUTES = get_int_env("STALE_CLAIM_MINUTES", 30)

# Jellyfin user IDs to monitor (exclude SuggestArr bot)
JELLYFIN_USER_IDS = os.getenv("JELLYFIN_USER_IDS", "").split(",")
JELLYFIN_USER_IDS = [uid.strip() for uid in JELLYFIN_USER_IDS if uid.strip()]

SABNZBD_URL = os.getenv("SABNZBD_URL", "")
SABNZBD_API_KEY = os.getenv("SABNZBD_API_KEY", "")

# Phase 1: in-progress weekly priority boost. A season the user is actively
# working through (>=1 episode played, most-recent play within this many days)
# gets its still-queued episodes bumped to High priority so the next episode
# lands before the user catches up. 0/negative effectively disables the boost.
INPROGRESS_BOOST_WINDOW_DAYS = get_int_env("INPROGRESS_BOOST_WINDOW_DAYS", 7)

# Database path for tracking what we've already processed
DB_PATH = os.getenv("DB_PATH", "/data/media_automation.db")

# Dry run mode
DRY_RUN = os.getenv("DRY_RUN", "false").strip().lower() == "true"

# ============================================================
# API HELPERS
# ============================================================
SONARR_HEADERS = {"X-Api-Key": SONARR_API_KEY, "Content-Type": "application/json"}
RADARR_HEADERS = {"X-Api-Key": RADARR_API_KEY, "Content-Type": "application/json"}
JELLYFIN_HEADERS = {**jellyfin_auth_headers(JELLYFIN_API_KEY), "Content-Type": "application/json"}
SEERR_HEADERS = {"X-Api-Key": SEERR_API_KEY, "Content-Type": "application/json"}


def _parse_retry_after(headers, default=60):
    """Parse a Retry-After header into seconds.

    Per RFC 7231 the header may be either a non-negative integer (delay seconds)
    or an HTTP-date. int() chokes on the date form and would crash the whole
    retry loop, so fall back to the default for anything non-numeric.
    """
    raw = headers.get('Retry-After', default)
    seconds, numeric = clamp_retry_after(raw, default=default)
    if not numeric:
        log.warning(f"Non-numeric Retry-After header '{redact(raw)[:60]}', using {seconds}s")
    # Clamped to [0, 120]: a hostile/buggy upstream can't make time.sleep() raise
    # (negative/overflow) or stall the in-process playback loop for years (S9).
    return seconds


def _session_equivalent(method, session):
    """Map a module-level requests.<verb> callable to the same verb bound to a Session.

    The public helpers pass requests.get/post/put/delete as `method`. When the
    in-process playback loop supplies its own thread-confined Session, we want the
    request to go through session.get/post/... (keep-alive reuse) instead of the
    module-level function. We resolve the verb by identity against the known
    requests functions; anything we don't recognise (e.g. a test MagicMock) is
    returned unchanged so behavior is preserved.
    """
    if session is None:
        return method
    verb = {
        requests.get: "get",
        requests.post: "post",
        requests.put: "put",
        requests.delete: "delete",
    }.get(method)
    if verb is None:
        return method
    return getattr(session, verb)


class BudgetExceeded(requests.exceptions.Timeout):
    """The time a call_policy() block was given is used up; no further call is made."""


# The limits of the call_policy() block this thread is in, if any.
_policy = threading.local()


@contextlib.contextmanager
def call_policy(seconds, timeout=10, retries=1):
    """Keep every service call inside the block to `seconds` in total.

    Each call gets `retries` tries of at most `timeout` seconds and never waits
    between them; once the time is up the next call raises BudgetExceeded. For
    steps that share a thread, so one slow service can't hold up the others.
    Only the calling thread is affected. A block inside a block can make the
    deadline earlier, never later. Without a block: 30 s per call, 3 tries.
    """
    outer = getattr(_policy, "limits", None)
    deadline = time.monotonic() + seconds
    if outer is not None:
        deadline = min(deadline, outer[0])
    _policy.limits = (deadline, timeout, max(1, retries))
    try:
        yield
    finally:
        _policy.limits = outer


def _call_limits(tries=3):
    """(tries, patient) for one service call: the block's own number of tries and
    no waiting inside call_policy(), else `tries` with a pause before each retry."""
    limits = getattr(_policy, "limits", None)
    return (tries, True) if limits is None else (limits[2], False)


def _call_timeout():
    """Timeout for the next HTTP request; raises BudgetExceeded when the time is up."""
    limits = getattr(_policy, "limits", None)
    if limits is None:
        return 30
    deadline, timeout, _ = limits
    left = deadline - time.monotonic()
    if left <= 0:
        raise BudgetExceeded("the time limit of this step is used up")
    return min(timeout, left)


def _api_request_with_retry(method, url, headers, max_retries=3, session=None, **kwargs):
    """Make API request with retry logic for transient failures.

    When a `session` (requests.Session) is supplied, the call is routed through
    that session's bound verb (keep-alive connection reuse) instead of the
    module-level requests function. The session is owned by ONE caller thread
    (the in-process playback loop). When session is None this is a no-op and the
    original module-level `requests` callable is used, preserving behavior for
    every other (subprocess) entrypoint.

    Redirects are not followed automatically: requests would re-send our
    X-Api-Key header to whatever host a 3xx names. A redirect to
    the same host (incl. an http->https upgrade) is followed once; anything else
    is refused (S8). Every logged URL and every re-raised exception is redacted
    (URL userinfo + query-string keys) so credentials never reach logs (S11).

    Inside call_policy() the block's limits replace the 30 s timeout and
    `max_retries`, and there is no waiting between tries.
    """
    http_call = _session_equivalent(method, session)
    safe_url = redact(url)
    max_retries, patient = _call_limits(max_retries)
    for attempt in range(max_retries):
        try:
            resp = http_call(url, headers=headers, timeout=_call_timeout(), allow_redirects=False, **kwargs)

            if 300 <= resp.status_code < 400 and resp.headers.get("Location"):
                target = same_host_redirect(url, resp.headers["Location"])
                if target is None:
                    raise requests.exceptions.RequestException(
                        f"refused cross-host redirect ({resp.status_code}) from {safe_url} "
                        f"to {redact(resp.headers['Location'])[:200]} — set the service URL "
                        f"to its final address")
                resp = http_call(target, headers=headers, timeout=_call_timeout(), allow_redirects=False, **kwargs)
                if 300 <= resp.status_code < 400:
                    raise requests.exceptions.RequestException(
                        f"too many redirects from {safe_url}")

            # Handle rate limiting
            if resp.status_code == 429:
                if not patient:
                    log.warning(f"Rate limited by {safe_url}")
                    continue
                retry_after = _parse_retry_after(resp.headers, 60)
                log.warning(f"Rate limited, waiting {retry_after}s before retry")
                time.sleep(retry_after)
                continue

            # Handle server errors with retry
            if resp.status_code >= 500:
                if attempt < max_retries - 1:
                    wait_time = 2 ** attempt if patient else 0
                    log.warning(f"Server error {resp.status_code}, retrying in {wait_time}s")
                    if patient:
                        time.sleep(wait_time)
                    continue

            resp.raise_for_status()

            try:
                return resp.json()
            except json.JSONDecodeError:
                log.error(f"Invalid JSON response from {safe_url}: {redact(resp.text[:200])}")
                return None

        except BudgetExceeded:
            raise
        except requests.exceptions.Timeout as e:
            if attempt < max_retries - 1:
                log.warning(f"Request timeout, retrying ({attempt + 1}/{max_retries})")
                continue
            log.error(f"Request timed out after {max_retries} attempts: {safe_url}")
            raise redact_exception(e)
        except requests.exceptions.ConnectionError as e:
            if attempt < max_retries - 1:
                wait_time = 2 ** attempt if patient else 0
                log.warning(f"Connection error, retrying in {wait_time}s ({attempt + 1}/{max_retries})")
                if patient:
                    time.sleep(wait_time)
                continue
            log.error(f"Connection failed after {max_retries} attempts: {safe_url}")
            raise redact_exception(e)
        except requests.exceptions.RequestException as e:
            redact_exception(e)
            log.error(f"API request failed: {safe_url} - {e}")
            raise

    return None


def sonarr_get(endpoint, session=None):
    """GET request to Sonarr API."""
    return _api_request_with_retry(requests.get, f"{SONARR_URL}/api/v3{endpoint}", SONARR_HEADERS, session=session)


def sonarr_put(endpoint, data, session=None):
    """PUT request to Sonarr API."""
    return _api_request_with_retry(requests.put, f"{SONARR_URL}/api/v3{endpoint}", SONARR_HEADERS, session=session, json=data)


def sonarr_post(endpoint, data, session=None):
    """POST request to Sonarr API."""
    return _api_request_with_retry(requests.post, f"{SONARR_URL}/api/v3{endpoint}", SONARR_HEADERS, session=session, json=data)


def set_season_flags(series_id, flags, session=None):
    """Switch seasons of a show on or off: `flags` is {season number: bool}.

    A season's flag decides whether episodes announced later are monitored.
    /seasonpass without monitoringOptions changes only the flags. Saving the whole show
    would also set every episode of a changed season, and overwrite whatever
    another job (the favorites tag) wrote to the show in the meantime.
    """
    if not flags:
        return
    if DRY_RUN:
        log.info(f"  [DRY RUN] Would set the season flags of series {series_id}: {flags}")
        return
    seasons = [{"seasonNumber": number, "monitored": on} for number, on in sorted(flags.items())]
    # Sonarr answers {}. None means no answer at all: rate limited on every try, or an unreadable one.
    if sonarr_post("/seasonpass", {"series": [{"id": series_id, "seasons": seasons}]}, session=session) is None:
        raise ValueError("Sonarr did not confirm the season flags")


def set_episodes_monitored(ids, monitored, session=None):
    """Switch episodes on or off in one call; their season flags stay as they are."""
    ids = list(ids)
    if not ids:
        return
    if DRY_RUN:
        log.info(f"  [DRY RUN] Would set {len(ids)} episodes to {'monitored' if monitored else 'unmonitored'}")
        return
    if sonarr_put("/episode/monitor", {"episodeIds": ids, "monitored": monitored}, session=session) is None:
        raise ValueError("Sonarr did not confirm the change of the episodes")


def radarr_get(endpoint, session=None):
    """GET request to Radarr API."""
    return _api_request_with_retry(requests.get, f"{RADARR_URL}/api/v3{endpoint}", RADARR_HEADERS, session=session)


def radarr_post(endpoint, data, session=None):
    """POST request to Radarr API."""
    return _api_request_with_retry(requests.post, f"{RADARR_URL}/api/v3{endpoint}", RADARR_HEADERS, session=session, json=data)


def radarr_put(endpoint, data, session=None):
    """PUT request to Radarr API."""
    return _api_request_with_retry(requests.put, f"{RADARR_URL}/api/v3{endpoint}", RADARR_HEADERS, session=session, json=data)


def _send_change(verb, service, base, endpoint, headers, params=None, session=None):
    """Send a DELETE, or a POST without a body.

    Returns the response, {} if the service does not know the item (404), or None
    in DRY_RUN, where nothing is sent (S38). A lost connection, a timeout and a
    5xx are tried again; every other refusal is final.
    """
    if DRY_RUN:
        log.info(f"  [DRY RUN] Would {verb} {redact(endpoint)} on {service}")
        return None
    url = f"{base}{endpoint}"
    send = getattr(requests if session is None else session, verb.lower())
    extra = {"params": params} if params else {}
    tries, patient = _call_limits()
    for attempt in range(tries):
        final = False
        try:
            # No redirects: a 3xx would replay the call and our key elsewhere.
            resp = send(url, headers=headers, timeout=_call_timeout(), allow_redirects=False, **extra)
            final = 300 <= resp.status_code < 500
            if resp.status_code == 404:
                log.log(logging.DEBUG if verb == "DELETE" else logging.WARNING,
                        f"{service} does not know {redact(endpoint)} (404)")
                return {}
            if 300 <= resp.status_code < 400:
                raise requests.exceptions.RequestException(
                    f"refused redirect ({resp.status_code}) for {verb} {redact(url)}")
            resp.raise_for_status()
            return resp
        except BudgetExceeded:
            raise
        except requests.exceptions.RequestException as e:
            if not final and attempt < tries - 1:
                if patient:
                    time.sleep(2 ** attempt)
                continue
            redact_exception(e)
            log.error(f"{verb} request failed: {redact(url)} - {e}")
            raise
    return None


def sonarr_delete(endpoint, session=None):
    """DELETE request to Sonarr API. {} if it was already gone; no-op (logged) in DRY_RUN."""
    return _send_change("DELETE", "Sonarr", f"{SONARR_URL}/api/v3", endpoint, SONARR_HEADERS, session=session)


def radarr_delete(endpoint, session=None):
    """DELETE request to Radarr API. {} if it was already gone; no-op (logged) in DRY_RUN."""
    return _send_change("DELETE", "Radarr", f"{RADARR_URL}/api/v3", endpoint, RADARR_HEADERS, session=session)


def arr_queue(app, session=None):
    """Every download in the queue of 'sonarr' or 'radarr', as one list.

    None if any page could not be read: half a queue must never look like the
    whole one. A download that ends between two pages moves the next ones up, and
    one of them is on neither page. So the number of different records must be the
    announced one, else the queue is read once more, then given up as unknown.
    A used-up time limit (BudgetExceeded) is raised.
    """
    get, kind = {"sonarr": (sonarr_get, "Series"), "radarr": (radarr_get, "Movie")}[app]
    size = 200
    for _ in range(2):
        items, page, total = [], 1, None
        while True:
            try:
                data = get(f"/queue?page={page}&pageSize={size}&includeUnknown{kind}Items=false", session=session)
                records = data.get("records") if isinstance(data, dict) else None
                if not isinstance(records, list):
                    raise ValueError("no usable answer")
                announced = data.get("totalRecords")
                if page == 1:
                    total = announced
                items.extend(records)
                if announced != total or len(records) < size or (total is not None and page * size >= total):
                    break
            except BudgetExceeded:
                raise
            except Exception as e:
                if isinstance(e, requests.exceptions.Timeout):
                    _call_timeout()  # the last call only gets the time that is left: raises if that was it
                log.warning(f"Could not read page {page} of the {app.capitalize()} queue: {redact(e)}")
                return None
            page += 1
        if announced == total and (total is None or len({item.get("id") for item in items}) == total):
            return items
    log.warning(f"The {app.capitalize()} queue changed while it was read, twice in a row; it counts as unknown")
    return None


def jellyfin_get(endpoint, params=None, session=None):
    """GET request to Jellyfin API."""
    return _api_request_with_retry(requests.get, f"{JELLYFIN_URL}{endpoint}", JELLYFIN_HEADERS, session=session, params=params)


def _jellyfin_change(verb, endpoint, params, session):
    """_send_change() for Jellyfin, answered with the JSON it sent back: {} when
    there is none (or 404), None in DRY_RUN or when the answer is unreadable."""
    resp = _send_change(verb, "Jellyfin", JELLYFIN_URL, endpoint, JELLYFIN_HEADERS, params=params, session=session)
    if resp is None or isinstance(resp, dict):
        return resp
    if resp.status_code == 204:
        return {}
    try:
        return resp.json()
    except ValueError:
        if not resp.text:
            return {}
        log.error(f"Invalid JSON response from Jellyfin for {verb} {redact(endpoint)}: {redact(resp.text[:200])}")
        return None


def jellyfin_delete(endpoint, params=None, session=None):
    """DELETE request to Jellyfin API. {} if it was already gone; no-op (logged) in DRY_RUN."""
    return _jellyfin_change("DELETE", endpoint, params, session)


def jellyfin_post(endpoint, params=None, session=None):
    """POST request without a body to Jellyfin API. {} if Jellyfin does not know
    the item; no-op (logged) in DRY_RUN."""
    return _jellyfin_change("POST", endpoint, params, session)


def seerr_get(endpoint, params=None):
    """GET request to Seerr API."""
    return _api_request_with_retry(requests.get, f"{SEERR_URL}/api/v1{endpoint}", SEERR_HEADERS, params=params)


# ============================================================
# SABNZBD API HELPERS
# ============================================================
def sabnzbd_api(mode, params=None, session=None):
    """Generic SABnzbd API call.

    When `session` is supplied (the in-process playback loop's thread-confined
    requests.Session) the GET reuses that session's keep-alive connection; else
    it falls back to the module-level requests.get (subprocess back-compat).
    Any failure gives None, except a used-up time limit (BudgetExceeded).
    """
    if not SABNZBD_API_KEY:
        log.warning("SABNZBD_API_KEY not set, skipping SABnzbd call")
        return None

    url = f"{SABNZBD_URL}/api"
    req_params = {"apikey": SABNZBD_API_KEY, "mode": mode, "output": "json"}
    if params:
        req_params.update(params)

    getter = session.get if session is not None else requests.get
    try:
        resp = getter(url, params=req_params, timeout=_call_timeout())
        resp.raise_for_status()
        return resp.json()
    except BudgetExceeded:
        raise
    except Exception as e:
        # The exception string can embed the full request URL, which includes
        # ?apikey=<SABNZBD_API_KEY> as a query param. Logging it verbatim leaks
        # the key into `docker logs`. Log only the exception type and the
        # query-stripped base URL instead.
        log.error(f"SABnzbd API error (mode={mode}): {type(e).__name__} on {redact(url)}")
        return None


def sabnzbd_get_queue(session=None):
    """Get current SABnzbd queue slots."""
    data = sabnzbd_api("queue", session=session)
    if data and "queue" in data:
        return data["queue"].get("slots", [])
    return []


def _sab_position(answer):
    """The queue position in SABnzbd's answer to a priority or switch call, or
    None. For a job it does not know SABnzbd answers with position -1."""
    if isinstance(answer, dict) and isinstance(answer.get("result"), dict):
        answer = answer["result"]  # mode=switch wraps it
    position = answer.get("position") if isinstance(answer, dict) else None
    if isinstance(position, int) and not isinstance(position, bool) and position >= 0:
        return position
    return None


def sabnzbd_set_priority(nzo_id, priority, session=None):
    """Set priority for a SABnzbd queue item. True only if SABnzbd confirms it.
    Priority codes: -1=low, 0=normal, 1=high, 2=force
    """
    result = sabnzbd_api("queue", {"name": "priority", "value": nzo_id, "value2": str(priority)}, session=session)
    return _sab_position(result) is not None


# SABnzbd's priority names, as the queue lists them, in its own numbers.
_SAB_RANKS = {"low": -1, "normal": 0, "high": 1, "force": 2, "repair": 3}


def sabnzbd_is_paused(slot):
    """True if this job itself is paused in SABnzbd."""
    return str(slot.get("status", "")).lower() == "paused"


def sabnzbd_raise_priority(slot, level, session=None):
    """Raise a queue slot to `level` (1=high, 2=force), never lower it.

    True if raised, False if SABnzbd did not confirm it, None if there was
    nothing to do: already that high, DRY_RUN, or paused, because any change of
    priority makes SABnzbd resume a paused job.
    """
    if sabnzbd_is_paused(slot):
        return None
    if _SAB_RANKS.get(str(slot.get("priority", "")).strip().lower(), 0) >= level:
        return None
    nzo_id = slot.get("nzo_id")
    if not nzo_id:
        return False
    if DRY_RUN:
        log.info(f"  [DRY RUN] Would raise SABnzbd job {nzo_id} to priority {level}")
        return None
    return sabnzbd_set_priority(nzo_id, level, session=session)


def sabnzbd_switch(nzo_id, index, session=None):
    """Move a job to place `index` in the SABnzbd queue (0 = first). True only if
    SABnzbd confirms it; False in DRY_RUN, where nothing is moved."""
    if DRY_RUN:
        log.info(f"  [DRY RUN] Would move SABnzbd job {nzo_id} to place {index}")
        return False
    answer = sabnzbd_api("switch", {"value": nzo_id, "value2": str(index)}, session=session)
    return _sab_position(answer) is not None


# ============================================================
# SEERR INTEGRATION
# ============================================================
# Seerr MediaRequestStatus: 1=PENDING, 2=APPROVED, 3=DECLINED, 4=FAILED,
# 5=COMPLETED (newer Jellyseerr). Only requests an admin hasn't approved are
# ignored; FAILED/COMPLETED were approved and still describe the wanted seasons.
_SEERR_UNAPPROVED_STATUSES = {1, 3}


def _seerr_request_counts(req):
    """True unless the Seerr request is still PENDING or was DECLINED."""
    status = req.get("status")
    try:
        return int(status) not in _SEERR_UNAPPROVED_STATUSES
    except (TypeError, ValueError):
        return True  # status missing/unknown: keep legacy behavior


def get_requested_seasons_from_seerr(tvdb_id, title):
    """Query Seerr to find which seasons were actually requested for a series."""
    if not SEERR_API_KEY:
        log.warning("  SEERR_API_KEY not set, cannot determine requested seasons")
        return None

    try:
        # Search Seerr requests (most recent first)
        request_data = seerr_get("/request", params={
            "take": 50,
            "skip": 0,
            "sort": "added",
        })

        if not request_data or "results" not in request_data:
            log.warning("  No request data from Seerr")
            return None

        # Find matching request by TVDB ID. PENDING/DECLINED requests are skipped:
        # an unapproved request must not decide which seasons get downloaded (S10).
        for req in request_data["results"]:
            if req.get("type") != "tv" or not _seerr_request_counts(req):
                continue

            media = req.get("media", {})
            req_tvdb = media.get("tvdbId")

            if req_tvdb and int(req_tvdb) == int(tvdb_id):
                # Found matching request - extract requested seasons
                requested_seasons = set()
                for season in req.get("seasons", []):
                    sn = season.get("seasonNumber", 0)
                    if sn > 0:
                        requested_seasons.add(sn)

                if requested_seasons:
                    log.info(f"  Seerr: Found request for '{title}' - seasons {sorted(requested_seasons)}")
                    return requested_seasons
                else:
                    # Request exists but no specific seasons listed (e.g., "remaining seasons")
                    log.info(f"  Seerr: Found request for '{title}' but no specific seasons listed (treating as 'all remaining')")
                    return set()  # Empty set means "request exists, no specific seasons"

        # Also try matching by title if TVDB didn't match
        for req in request_data["results"]:
            if req.get("type") != "tv" or not _seerr_request_counts(req):
                continue

            media = req.get("media", {})
            # Try to get title from the media info
            media_info = media.get("mediaInfo", {})
            req_title = media.get("title", "") or media_info.get("title", "")

            if req_title and req_title.lower().strip() == title.lower().strip():
                requested_seasons = set()
                for season in req.get("seasons", []):
                    sn = season.get("seasonNumber", 0)
                    if sn > 0:
                        requested_seasons.add(sn)

                if requested_seasons:
                    log.info(f"  Seerr: Found request for '{title}' (title match) - seasons {sorted(requested_seasons)}")
                    return requested_seasons

        log.info(f"  Seerr: No matching request found for '{title}' (tvdbId={tvdb_id})")
        return None

    except Exception as e:
        log.warning(f"  Seerr query failed: {e}")
        return None


# ============================================================
# DATABASE (tracks processed series and season unlocks)
# ============================================================
def _ensure_status_column(c):
    """Add processed_series.status if missing — idempotent AND safe under concurrent init_db.

    The scheduler launches the poll and playback subprocesses at the same instant and
    each calls init_db on the same database. Both can read PRAGMA table_info (seeing no
    `status` column) before either runs the ALTER, then serialize on the write — so the
    loser's `ALTER TABLE ... ADD COLUMN` raises "duplicate column name: status". That
    collision is benign (the column exists either way), so swallow it; re-raise anything
    else. Rows predating the column are backfilled to 'done' — they were fully set up
    under the old model and must never be re-processed. (Prod incident 2026-06-15.)
    """
    existing_cols = {row[1] for row in c.execute("PRAGMA table_info(processed_series)")}
    if "status" in existing_cols:
        return
    try:
        c.execute("ALTER TABLE processed_series ADD COLUMN status TEXT")
    except sqlite3.OperationalError as e:
        if "duplicate column name" not in str(e).lower():
            raise
    c.execute("UPDATE processed_series SET status = 'done' WHERE status IS NULL")


def init_db():
    """Initialize SQLite database for tracking."""
    db_dir = os.path.dirname(DB_PATH)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    # Retry logic to handle concurrent initialization
    max_retries = 5
    for attempt in range(max_retries):
        try:
            conn = sqlite3.connect(DB_PATH, timeout=30.0, check_same_thread=False)
            # Set busy_timeout BEFORE journal_mode to handle concurrent access
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute("PRAGMA journal_mode=WAL")
            # The DB holds Trakt tokens + viewing history: never world-readable (S25).
            tighten_file_mode(DB_PATH)

            c = conn.cursor()
            # ---- processed_series schema + status migration (Item 2) -------------
            # Fresh installs get the `status` column up front. status is one of
            # 'in_progress' (a subprocess has claimed the series and is applying
            # monitoring / running searches) or 'done' (setup fully completed).
            c.execute("""
                CREATE TABLE IF NOT EXISTS processed_series (
                    sonarr_id INTEGER PRIMARY KEY,
                    title TEXT,
                    processed_at TEXT,
                    status TEXT NOT NULL DEFAULT 'done'
                )
            """)
            # Idempotent migration for EXISTING populated DBs created before the
            # status column existed. Safe under concurrent init_db (the poll and
            # playback subprocesses race it at startup) — see _ensure_status_column.
            _ensure_status_column(c)
            # ---- end processed_series schema + status migration ------------------
            c.execute("""
                CREATE TABLE IF NOT EXISTS unlocked_seasons (
                    sonarr_id INTEGER,
                    season_number INTEGER,
                    unlocked_by TEXT,
                    unlocked_at TEXT,
                    PRIMARY KEY (sonarr_id, season_number)
                )
            """)
            c.execute("""
                CREATE TABLE IF NOT EXISTS priority_boosts (
                    sonarr_id INTEGER,
                    season_number INTEGER,
                    boosted_at TEXT,
                    PRIMARY KEY (sonarr_id, season_number)
                )
            """)
            # ---- episode_boosts ledger (Phase 1: in-progress weekly boost) -------
            # Per-episode boost ledger, distinct from the season-level priority_boosts
            # table. Records that an individual queued episode of an in-progress
            # season has already been bumped to High priority so a later cycle does
            # not re-boost (and re-log) the same nzo.
            c.execute("""
                CREATE TABLE IF NOT EXISTS episode_boosts (
                    sonarr_id INTEGER,
                    season_number INTEGER,
                    episode_number INTEGER,
                    boosted_at TEXT,
                    PRIMARY KEY (sonarr_id, season_number, episode_number)
                )
            """)
            conn.commit()
            try:
                db.ensure_schema(conn)
            except sqlite3.OperationalError as e:
                # Every caller asks check_db_writable() next, which says what to do.
                if "readonly" not in str(e).lower():
                    raise
            return conn
        except sqlite3.OperationalError as e:
            if "locked" in str(e) and attempt < max_retries - 1:
                wait_time = 0.5 * (attempt + 1)  # Exponential backoff: 0.5s, 1s, 1.5s, 2s
                log.warning(f"Database locked, retrying in {wait_time}s (attempt {attempt + 1}/{max_retries})")
                time.sleep(wait_time)
                continue
            else:
                log.error(f"Failed to initialize database after {max_retries} attempts: {e}")
                raise

    raise sqlite3.OperationalError("Failed to initialize database after all retries")


def check_db_writable(conn):
    """Probe DB writability before doing work that depends on persistence.

    Mirrors trakt_discovery.check_db_writable but is intentionally self-contained
    (media_automation must not import trakt_discovery).

    On a bind-mounted DB that is root-owned while the container runs as uid 99,
    SQLite opens the file read-only. init_db's CREATE TABLE IF NOT EXISTS would
    then crash every cycle with a cryptic "attempt to write a readonly database".
    This probe surfaces the readonly state loudly and lets the run skip cleanly.

    Returns True if writable, False (after logging an actionable message) if not.
    """
    try:
        # PRAGMA user_version = X writes the DB header even when X is unchanged,
        # reproducing the exact readonly error path without mutating any data.
        current = conn.execute("PRAGMA user_version").fetchone()[0]
        conn.execute(f"PRAGMA user_version = {int(current)}")
        return True
    except sqlite3.OperationalError as e:
        log.error(
            f"Database is READONLY: {e}\n"
            "Monitoring/unlock/boost state cannot be persisted; skipping run.\n"
            "Fix on the Unraid host:\n"
            "  chown 99:users /mnt/user/appdata/media-automation/data/media_automation.db\n"
            "  chmod 660 /mnt/user/appdata/media-automation/data/media_automation.db"
        )
        return False


def is_series_processed(conn, sonarr_id):
    """Return True only if this series is FULLY set up (status='done').

    A series with an outstanding 'in_progress' claim is deliberately reported as
    NOT processed so that a later run (after the stale threshold) can re-claim
    and finish it. Callers that gate "skip, already done" therefore correctly
    skip only fully-completed series and retry crashed/half-done ones.
    """
    conn.commit()  # Ensure we read the latest cross-process committed state (WAL).
    c = conn.cursor()
    c.execute("SELECT 1 FROM processed_series WHERE sonarr_id = ? AND status = 'done'", (sonarr_id,))
    return c.fetchone() is not None


def claim_series_for_processing(conn, sonarr_id, title):
    """Atomically claim a series for setup. Returns True iff THIS process won.

    The claim is a single INSERT ... ON CONFLICT DO NOTHING, which is atomic
    across the separate OS subprocesses (poll, webhook, catchup) that all open
    their own WAL connection on the same DB. The winner is the process whose
    INSERT actually created the row (cursor.rowcount == 1); every other process
    sees rowcount == 0 and must NOT redo setup.

    Recovery: if the existing row is 'in_progress' but older than
    STALE_CLAIM_MINUTES, the owning process is presumed dead, so we forcibly
    take over the claim (refresh processed_at + re-stamp 'in_progress') and
    return True. If the existing row is 'done', or 'in_progress' and still
    fresh, we return False.
    """
    if DRY_RUN:
        # Dry runs must leave no state behind: a 'done'/'in_progress' row written
        # here would stop the real run from ever setting the series up (S38).
        log.info(f"  [DRY RUN] Would claim series '{title}' (ID: {sonarr_id}) for setup")
        return True
    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()
    with conn:
        c = conn.cursor()
        c.execute(
            """
            INSERT INTO processed_series (sonarr_id, title, status, processed_at)
            VALUES (?, ?, 'in_progress', ?)
            ON CONFLICT(sonarr_id) DO NOTHING
            """,
            (sonarr_id, title, now_iso),
        )
        if c.rowcount == 1:
            # We inserted the row → we own the claim.
            return True

        # Row already existed. Inspect it to decide whether it's reclaimable.
        c.execute(
            "SELECT status, processed_at FROM processed_series WHERE sonarr_id = ?",
            (sonarr_id,),
        )
        row = c.fetchone()
        if row is None:
            # Extremely unlikely race (row deleted between INSERT and SELECT);
            # treat as not-claimed so the next cycle retries.
            return False

        status, processed_at = row[0], row[1]
        if status == "done":
            return False

        # status == 'in_progress' (or legacy NULL treated as not-done): reclaim
        # only if the existing claim is stale.
        if _claim_is_stale(processed_at, now):
            c.execute(
                "UPDATE processed_series SET status = 'in_progress', title = ?, processed_at = ? WHERE sonarr_id = ?",
                (title, now_iso, sonarr_id),
            )
            log.warning(
                f"Reclaiming stale 'in_progress' series '{title}' (ID: {sonarr_id}); "
                f"previous claim at {processed_at} exceeded {STALE_CLAIM_MINUTES} min"
            )
            return True
        return False


def _claim_is_stale(processed_at, now):
    """True if an 'in_progress' processed_at timestamp is older than the threshold.

    A missing/unparseable timestamp is treated as stale so a malformed claim can
    never lock a series forever.
    """
    if not processed_at:
        return True
    try:
        claimed = datetime.fromisoformat(processed_at)
    except (ValueError, TypeError):
        return True
    if claimed.tzinfo is None:
        claimed = claimed.replace(tzinfo=timezone.utc)
    return (now - claimed) >= timedelta(minutes=STALE_CLAIM_MINUTES)


def mark_series_done(conn, sonarr_id, title):
    """Flip a claimed series to status='done' after setup completes successfully."""
    if DRY_RUN:
        log.info(f"  [DRY RUN] Would mark series '{title}' (ID: {sonarr_id}) as done")
        return
    with conn:
        c = conn.cursor()
        c.execute(
            "INSERT OR REPLACE INTO processed_series (sonarr_id, title, status, processed_at) VALUES (?, ?, 'done', ?)",
            (sonarr_id, title, datetime.now(timezone.utc).isoformat()),
        )


def release_series_claim(conn, sonarr_id):
    """Drop an unfinished claim so the series is retried next run.

    Called when setup raises after we won the claim: deleting the row (rather
    than leaving it 'in_progress') lets the very next cycle re-claim immediately
    instead of waiting out STALE_CLAIM_MINUTES.
    """
    if DRY_RUN:
        return  # nothing was written by the dry-run claim
    try:
        with conn:
            c = conn.cursor()
            c.execute(
                "DELETE FROM processed_series WHERE sonarr_id = ? AND status != 'done'",
                (sonarr_id,),
            )
    except sqlite3.Error as e:
        log.warning(f"Failed to release claim for series {sonarr_id}: {e}")


def is_season_unlocked(conn, sonarr_id, season_number):
    """Check if a season has already been fully unlocked."""
    conn.commit()  # Ensure fresh transaction
    c = conn.cursor()
    c.execute(
        "SELECT unlocked_by, unlocked_at FROM unlocked_seasons WHERE sonarr_id = ? AND season_number = ? ORDER BY unlocked_at DESC LIMIT 1",
        (sonarr_id, season_number)
    )
    row = c.fetchone()
    if row:
        log.debug(f"  Season {season_number} already unlocked by {row[0]} at {row[1]}")
    return row is not None


def mark_season_unlocked(conn, sonarr_id, season_number, unlocked_by):
    """Mark a season as fully unlocked. No-op in DRY_RUN (S38): a dry run that
    recorded the unlock would make the real run skip the season forever."""
    if DRY_RUN:
        log.info(f"  [DRY RUN] Would mark series {sonarr_id} season {season_number} "
                 f"unlocked ({unlocked_by})")
        return
    try:
        with conn:
            c = conn.cursor()
            c.execute(
                "INSERT OR REPLACE INTO unlocked_seasons (sonarr_id, season_number, unlocked_by, unlocked_at) VALUES (?, ?, ?, ?)",
                (sonarr_id, season_number, unlocked_by, datetime.now(timezone.utc).isoformat())
            )
    except sqlite3.IntegrityError:
        log.debug(f"Season {season_number} already unlocked for series {sonarr_id}")


# ============================================================
# TASK 1: Set monitoring for newly added series
# Requested season = all episodes, Other seasons = Episode 1 only
# ============================================================
NEW_SERIES_KEY = "new-series:looked-until"  # in app_state: start of the last poll that left no new show open


def set_initial_monitoring(conn):
    """Find newly added series and set monitoring."""
    log.info("=== Checking for newly added series ===")

    started = datetime.now(timezone.utc)
    all_series = sonarr_get("/series")
    if not isinstance(all_series, list):
        log.warning("Sonarr /series returned no usable list; skipping new-series check this cycle")
        return
    cutoff, last_good = _new_series_since(conn, started), db.get_state(conn, NEW_SERIES_KEY)

    newly_added, unfinished = [], season_starts.unfinished(conn)
    again = set()  # older shows whose `reprocess` did not get to its end; they don't hold the look-back
    for series in all_series:
        added_str = series.get("added", "")
        if not added_str:
            continue
        try:
            added_date = datetime.fromisoformat(added_str.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            continue

        if (added_date >= cutoff or series["id"] in unfinished) and not is_series_processed(conn, series["id"]):
            newly_added.append(series)
            if added_date < cutoff:
                again.add(series["id"])

    if not newly_added:
        log.info("No new unprocessed series found")
        _new_series_looked_until(conn, started)
        return

    log.info(f"Found {len(newly_added)} new series to process")

    all_done = True
    for series in newly_added:
        # Isolate each series: a failure (e.g. transient Sonarr error) must not
        # abort the whole batch. process_new_series already releases its claim
        # before re-raising, so the failed series stays re-claimable next cycle.
        try:
            if process_new_series(conn, series) is False and series["id"] not in again:
                all_done = False
        except Exception as e:
            log.error(f"Failed to process new series '{series.get('title', series.get('id'))}': {e}", exc_info=True)
            all_done = all_done and series["id"] in again
    # Without a good poll so far, remember how far back this one looked.
    if all_done or last_good is None:
        _new_series_looked_until(conn, started if all_done else cutoff)


def _new_series_since(conn, now):
    """Shows added after this are new. Back to the last poll that left nothing open: one
    added while the container was off for longer than the look-back would never be set up."""
    cutoff = now - timedelta(hours=NEW_SERIES_LOOKBACK_HOURS)
    last_good = _parse_jf_datetime(db.get_state(conn, NEW_SERIES_KEY))
    return cutoff if last_good is None else min(cutoff, last_good)


def _new_series_looked_until(conn, moment):
    if not DRY_RUN:
        db.set_state(conn, NEW_SERIES_KEY, db.iso(moment))


def determine_target_season(series, episodes, before=None):
    """Determine which season to fully download.

    Priority:
    1. Query Seerr for the actually requested season(s)
    2. What an earlier try of this set-up was about (`before`)
    3. If episodes have files, use the lowest season with files
    4. Fallback to Season 1
    """
    title = series["title"]
    tvdb_id = series.get("tvdbId")

    # All seasons excluding specials
    seasons = set()
    seasons_with_files = set()
    for ep in episodes:
        sn = ep.get("seasonNumber", 0)
        if sn == 0:
            continue
        seasons.add(sn)
        if ep.get("hasFile"):
            seasons_with_files.add(sn)

    if not seasons:
        return None, set()

    # 1. Ask Seerr which seasons were requested
    if tvdb_id:
        requested = get_requested_seasons_from_seerr(tvdb_id, title)
        if requested is not None:  # Request exists (could be empty set or populated set)
            if not requested:  # Empty set = "remaining seasons"
                target = min(seasons - seasons_with_files) if seasons - seasons_with_files else min(seasons)
                log.info(f"  Seerr 'remaining seasons' request - defaulting to Season {target}")
                return target, {target}
            elif requested >= seasons or len(requested) >= len(seasons):
                # If ALL (or nearly all) seasons were requested, treat as
                # "Season 1 full + E01 of the rest" to avoid downloading everything
                target = min(seasons)
                log.info(f"  All seasons requested - defaulting to Season {target} full + E01 of rest")
                return target, {target}
            return min(requested), requested

    # 2. The files may be the first episodes that an earlier try brought.
    if before and before & seasons:
        return min(before & seasons), before & seasons

    # 3. If episodes have files, use the lowest season with files
    if seasons_with_files:
        target = min(seasons_with_files)
        log.info(f"  Detected existing files in Season {target}")
        return target, seasons_with_files

    # 4. Fallback to Season 1
    target = min(seasons)
    log.info(f"  No Seerr data or files found, defaulting to Season {target}")
    return target, {target}


def apply_monitoring(series_id, title, episodes, target_seasons, all_seasons, plan=None):
    """Set episode monitoring: full download for target seasons, E01 only for others.

    Args:
        target_seasons: set of season numbers to fully monitor
        plan: season_starts.season_plan() for these episodes, if the show starts small

    Issues at most three Sonarr API calls instead of one per episode:
      1. POST /seasonpass            — the season flags that are wrong. Goes FIRST
         so that episodes Sonarr adds meanwhile get the right state. It leaves the
         episodes alone, so `episodes` is still true for steps 2 and 3.
      2. PUT /episode/monitor (unmonitor list) — bulk-flip everything that
         should be off (E02+ of preview seasons, specials).
      3. PUT /episode/monitor (monitor list)   — bulk-flip preview E01s on.

    The original implementation looped sonarr_put(f"/episode/{id}", ep) for
    every episode, taking ~4 seconds for a typical series. Sonarr's
    auto-search-on-add enumerates monitored episode IDs at T≈0.1s and pushes
    NZBs to SABnzbd faster than that loop could complete, so unwanted seasons
    were grabbed before we could unmonitor them (2026-05-25 Killer Cases).
    The bulk endpoint reduces the race window to ~250ms.
    """
    small = plan is not None
    if not small:
        plan = season_starts.season_plan(episodes, target_seasons, season_starts.Choice(0, False, True), {},
                                         datetime.now(timezone.utc))
    to_monitor = []
    to_unmonitor = []
    dry_run_changes = []

    for ep in episodes:
        season = ep.get("seasonNumber", 0)
        episode_num = ep.get("episodeNumber", 0)

        should_monitor = season in plan and episode_num in plan[season].wanted

        if ep.get("monitored") == should_monitor:
            continue

        if should_monitor:
            to_monitor.append(ep["id"])
        else:
            to_unmonitor.append(ep["id"])

        if DRY_RUN:
            action = "MONITOR" if should_monitor else "UNMONITOR"
            dry_run_changes.append(
                f"  [DRY RUN] Would {action}: {title} S{season:02d}E{episode_num:02d}"
            )

    changes_made = len(to_monitor) + len(to_unmonitor)

    # Season flags: whole seasons on, all others off. A flag that is on makes
    # Sonarr monitor every episode announced later, and undo our preview-only setup.
    series_detail = sonarr_get(f"/series/{series_id}")
    if not isinstance(series_detail, dict):
        # Without the show we don't know its season flags, which go first. Change
        # nothing rather than only half of it.
        log.warning(f"  Could not fetch series detail for {title} (id {series_id}); skipping monitoring update this pass")
        return 0
    whole = {number for number, part in plan.items() if part.flag}
    flags = {season["seasonNumber"]: season["seasonNumber"] in whole
             for season in series_detail.get("seasons", [])
             if season.get("monitored") != (season["seasonNumber"] in whole)}

    if DRY_RUN:
        for line in dry_run_changes:
            log.info(line)
    # Order matters: season flags first, then unmonitor, then monitor.
    set_season_flags(series_id, flags)
    set_episodes_monitored(to_unmonitor, False)
    set_episodes_monitored(to_monitor, True)

    if small:
        parts = [f"S{number:02d} {'whole' if part.flag else _fmt_episodes(part.wanted)}"
                 for number, part in sorted(plan.items())]
        log.info(f"  Set monitoring for {title}: {', '.join(parts)} ({changes_made} changes)")
        return changes_made
    other_count = len(all_seasons - target_seasons)
    log.info(f"  Set monitoring for {title}: Seasons {sorted(target_seasons)} (full) + E01 of {other_count} other seasons ({changes_made} changes)")

    return changes_made


def _fmt_episodes(numbers):
    return " ".join(f"E{number:02d}" for number in numbers) or "nothing"


def _plan_new_series(conn, series, episodes, target_seasons, how):
    """(plan, seasons whose rest was asked for already). Somebody can press Play while
    the set-up still runs, or before it is repeated: such a season stays whole."""
    plan = season_starts.season_plan(episodes, target_seasons, how, series, datetime.now(timezone.utc))
    asked = season_starts.triggered(conn, series["id"])
    for season in asked:
        numbers = sorted({ep.get("episodeNumber", 0) for ep in episodes if ep.get("seasonNumber") == season})
        plan[season] = season_starts.SeasonPlan("whole", numbers, True, False)
    return plan, asked


def _search_small_start(title, episodes, plan, asked):
    """One search for everything a small start wants now: requested seasons first, then the previews."""
    now = datetime.now(timezone.utc)
    wanted = []
    for season, part in sorted(plan.items(), key=lambda item: (item[1].kind == "preview", item[0])):
        if season in asked:
            continue  # its own search is on the way, see season_starts.advance()
        numbered = {ep.get("episodeNumber"): ep for ep in episodes if ep.get("seasonNumber") == season}
        wanted += [numbered[n] for n in part.wanted
                   if n in numbered and not numbered[n].get("hasFile") and season_starts.aired(numbered[n], now)]
    if not wanted:
        log.info(f"  Nothing of {title} has aired yet, there is nothing to search for")
        return
    # Without this search the first episodes would never come, so a failure ends the set-up.
    if not sonarr_post("/command", {"name": "EpisodeSearch", "episodeIds": [ep["id"] for ep in wanted]}):
        raise ValueError(f"Sonarr did not confirm the search for {title}")
    log.info(f"  Triggered search for {title}: "
             + ", ".join(f"S{ep['seasonNumber']:02d}E{ep['episodeNumber']:02d}" for ep in wanted))


def _note_small_start(conn, series_id, title, episodes, plan, asked, how, switched_on):
    """Store the waiting seasons. Only what the search covered counts as switched on
    once: episodes that Sonarr listed after it are added by season_starts.maintain()."""
    totals = {}
    for ep in episodes:
        if ep.get("episodeNumber"):
            totals[ep.get("seasonNumber")] = totals.get(ep.get("seasonNumber"), 0) + 1
    season_starts.note_start(conn, series_id, title, {
        season: part._replace(wanted=[n for n in part.wanted if n in switched_on.get(season, ())])
        for season, part in plan.items() if season not in asked}, how, totals)


def process_new_series(conn, series):
    """Set monitoring for a single new series based on Seerr request.

    Returns False if it has to be looked at again: no regular episodes known yet,
    or another run is at it. With NEW_SHOW_FIRST_EPISODES above 0 the show starts
    small, see season_starts.py.

    Requires Jellyseerr/Overseerr to have "Enable Automatic Search" UNCHECKED on
    the Sonarr server config. Without that, Sonarr fires MissingEpisodeSearch
    the same second the series is added, snapshots every monitored episode ID
    (Sonarr's default = all monitored), and serially grabs them regardless of
    any subsequent monitor flip. v1.2.2 narrowed the monitor-flip window;
    v1.2.3 tried to DELETE the running search command and discovered Sonarr
    returns 409 Conflict for any command in `started` status (transitions
    queued→started in <1 s). v1.2.4 removed the cancel attempt and moved the
    fix to the Jellyseerr config layer instead. See SYSTEM_DOCUMENTATION "Required external
    configuration" for the setting.
    """
    series_id = series["id"]
    title = series["title"]

    log.info(f"Processing new series: {title} (ID: {series_id})")

    episodes = sonarr_get(f"/episode?seriesId={series_id}")
    if not episodes:
        log.warning(f"No episodes found for {title}")
        return False

    # All non-special seasons
    all_seasons = set()
    for ep in episodes:
        if ep.get("seasonNumber", 0) > 0:
            all_seasons.add(ep["seasonNumber"])

    if not all_seasons:
        # It is looked at in every poll until its first season is listed: say so once a day.
        news = DRY_RUN or db.claim_every(conn, f"no-seasons:{series_id}", 86400)
        log.log(logging.WARNING if news else logging.DEBUG, f"No regular seasons found for {title}")
        return False

    # Determine which season(s) to fully download
    target_season, target_seasons = determine_target_season(
        series, episodes, season_starts.asked_seasons(conn, series_id))

    if target_season is None:
        log.warning(f"Could not determine target season for {title}")
        return False

    # Atomically claim this series before doing any setup. The claim is the
    # cross-process lock the in-memory scheduler locks cannot provide: the poll
    # subprocess and a SeriesAdd webhook subprocess can hit the same newly-added
    # series concurrently. Only the winner runs apply_monitoring + searches; a
    # loser (or a re-entry while still 'in_progress') skips out here, preventing
    # duplicate monitor flips / SeasonSearch / SABnzbd grabs. The row is left
    # 'in_progress' — NOT 'done' — until the setup block below completes, so a
    # crash mid-setup is retried (durability fix for the old "mark done at the
    # start" bug that permanently flagged a show whose monitoring never applied).
    if not claim_series_for_processing(conn, series_id, title):
        log.info(f"  Skipping {title} (ID: {series_id}): already claimed/processed by another run")
        return False

    how = season_starts.choice()
    small = how.first > 0
    season_starts.note_asked_seasons(conn, series_id, target_seasons)

    def _apply():
        """Bring Sonarr in line with the plan for the episodes as they are now."""
        plan, asked = _plan_new_series(conn, series, episodes, target_seasons, how)
        extra = {"plan": plan} if small or asked else {}
        apply_monitoring(series_id, title, episodes, target_seasons, all_seasons, **extra)
        return plan, asked

    try:
        # Apply monitoring rules IMMEDIATELY to reduce the window in which Sonarr's
        # auto-search can queue unwanted episodes. Sonarr begins searching for all
        # monitored episodes as soon as a series is added — if we wait before setting
        # monitoring, it will have already queued S2/S3 before we can stop it.
        plan, asked = _apply()

        # Also wait for Sonarr to finish its initial processing, then re-apply.
        # Sonarr's background tasks (episode import, auto-search) run after SeriesAdd
        # and may re-monitor everything, undoing our changes. Re-applying after the
        # wait ensures we correct any monitoring that Sonarr reset during processing.
        if not DRY_RUN:
            log.info(f"  Waiting 15s for Sonarr to finish initial processing...")
            time.sleep(15)
            # Re-fetch and re-apply in case Sonarr re-monitored during initial processing.
            # If the re-fetch returns no usable list, keep the prior good episodes
            # rather than passing None into apply_monitoring (which would crash).
            refetched = sonarr_get(f"/episode?seriesId={series_id}")
            if isinstance(refetched, list) and refetched:
                episodes = refetched
            else:
                log.warning(f"  Episode re-fetch for {title} returned no usable list; reusing prior snapshot")
            plan, asked = _apply()

        if small and not DRY_RUN:
            # The rows go first: from now on a play sets off the rest, also while we are still here.
            switched_on = {season: part.wanted for season, part in plan.items()}
            _note_small_start(conn, series_id, title, episodes, plan, asked, how, switched_on)
            _search_small_start(title, episodes, plan, asked)

        # Trigger search ONLY for the target seasons (not the whole series)
        if not small and not DRY_RUN:
            for sn in target_seasons:
                try:
                    sonarr_post("/command", {
                        "name": "SeasonSearch",
                        "seriesId": series_id,
                        "seasonNumber": sn
                    })
                    log.info(f"  Triggered search for {title} Season {sn}")
                except Exception as e:
                    log.warning(f"  Failed to trigger search for {title} S{sn:02d}: {e}")

            # Search for E01 of all non-target preview seasons
            other_seasons = all_seasons - target_seasons
            if other_seasons:
                for sn in sorted(other_seasons):
                    # Find E01 episode ID for this season
                    e01_episodes = [ep for ep in episodes if ep.get("seasonNumber") == sn and ep.get("episodeNumber") == 1]
                    if e01_episodes:
                        try:
                            sonarr_post("/command", {
                                "name": "EpisodeSearch",
                                "episodeIds": [e01_episodes[0]["id"]]
                            })
                            log.info(f"  Triggered search for {title} S{sn:02d}E01 (preview)")
                        except Exception as e:
                            log.warning(f"  Failed to trigger E01 search for {title} S{sn:02d}: {e}")

        # Aggressive queue cleanup + re-apply monitoring in case Sonarr
        # re-monitored episodes during search. All 3 passes always run — no early exit.
        # Skipping passes based on "0 cancelled" is unsafe: 0 could mean downloads
        # already completed (damage done) or not queued yet (pass too early). Always
        # re-apply monitoring on each pass in case Sonarr reset it again.
        if not DRY_RUN:
            for delay in [10, 20, 30]:
                try:
                    time.sleep(delay)
                    # Re-fetch and re-apply monitoring each pass. Reuse the prior
                    # snapshot if a pass returns no usable list (don't pass None on).
                    refetched = sonarr_get(f"/episode?seriesId={series_id}")
                    if isinstance(refetched, list) and refetched:
                        episodes = refetched
                    plan, asked = _apply()
                    cleanup_unwanted_queue_items(series_id, title)
                except Exception as e:
                    log.warning(f"  Cleanup pass failed: {e}")

        if small and not DRY_RUN:
            _note_small_start(conn, series_id, title, episodes, plan, asked, how, switched_on)
            # A season without a rest is nobody's from here on: what Sonarr listed after the search goes out now.
            late = {season: part._replace(wanted=[n for n in part.wanted if n not in switched_on.get(season, ())])
                    for season, part in plan.items() if part.flag}
            if any(part.wanted for part in late.values()):
                try:
                    _search_small_start(title, episodes, late, asked)
                except Exception as e:
                    log.warning(f"  Could not search what Sonarr listed late for {title}: {redact(e)}")
        elif not DRY_RUN:
            season_starts.drop_waiting(conn, series_id)  # from an earlier try with another setting

        # Unlock target seasons now that setup has succeeded; of a small start only
        # those that have no rest.
        for sn in target_seasons if not small else [n for n, part in plan.items() if part.flag and n not in asked]:
            mark_season_unlocked(conn, series_id, sn, "initial_setup")
    except Exception:
        # Setup failed AFTER we won the claim (e.g. a transient Sonarr error in
        # apply_monitoring). Drop the claim so the series is re-claimable and
        # retried on the next cycle, instead of being locked 'in_progress' with
        # its monitoring never applied (the old durability bug).
        log.error(f"Setup failed for {title} (ID: {series_id}); releasing claim for retry", exc_info=True)
        if not DRY_RUN:
            season_starts.drop_waiting(conn, series_id)
        release_series_claim(conn, series_id)
        raise

    # Flip to 'done' only after the full setup block above completed without
    # raising. This is the single point at which the series is considered
    # permanently configured.
    mark_series_done(conn, series_id, title)
    season_starts.note_asked_seasons(conn, series_id, None)


def process_single_series(conn, series_id):
    """Process a single series by Sonarr ID (called from webhook handler)."""
    log.info(f"=== Webhook-triggered processing for series ID {series_id} ===")

    try:
        series = sonarr_get(f"/series/{series_id}")
    except Exception as e:
        log.error(f"Could not fetch series {series_id}: {e}")
        return

    if not series:
        log.error(f"Series {series_id} not found in Sonarr")
        return

    if is_series_processed(conn, series_id):
        log.info(f"Series '{series.get('title', series_id)}' already processed, running queue cleanup")
        # Still do queue cleanup in case there are unwanted items
        cleanup_unwanted_queue_items(series_id, series.get("title", str(series_id)))
        return

    process_new_series(conn, series)


def cleanup_unwanted_queue_items(series_id, title):
    """Cancel queued downloads that hold only unmonitored episodes of a series.
    Returns the number of cancelled downloads."""
    try:
        episodes = sonarr_get(f"/episode?seriesId={series_id}")
    except Exception as e:
        log.warning(f"  Failed to get episodes for queue cleanup: {e}")
        return 0

    if not isinstance(episodes, list):
        log.warning(f"  No usable episode list for queue cleanup of {title}; skipping")
        return 0

    unmonitored_episode_ids = set()
    for ep in episodes:
        if not ep.get("monitored"):
            unmonitored_episode_ids.add(ep["id"])

    if not unmonitored_episode_ids:
        return 0

    queue = arr_queue("sonarr")
    if queue is None:
        return 0

    # Sonarr lists one record per episode, so a double episode or a season pack
    # has several with the same downloadId. A release that still waits has no
    # downloadId, but one record per episode too, and deleting any of them drops
    # the whole release: what its records have in common keeps them together.
    downloads = {}
    for item in queue:
        release = item.get("downloadId") or ("waiting", item.get("title"), item.get("indexer"),
                                             item.get("protocol"), item.get("seriesId"))
        downloads.setdefault(release, []).append(item)

    cancelled = 0
    for items in downloads.values():
        if not all(item.get("seriesId") == series_id and item.get("episodeId") in unmonitored_episode_ids
                   for item in items):
            continue
        queue_id = items[0].get("id")
        try:
            sonarr_delete(f"/queue/{queue_id}?removeFromClient=true&blocklist=false")
            cancelled += 1
        except Exception as e:
            log.warning(f"  Failed to cancel queue item {queue_id}: {e}")

    if cancelled > 0 and not DRY_RUN:
        log.info(f"  Cancelled {cancelled} unwanted downloads for {title}")

    return cancelled


# ============================================================
# PHASE 3: auto-resolve "matched by ID" import blocks
# ============================================================
# When a completed download's release name doesn't self-parse to a library
# title (e.g. "Battlestar.Galactica.2005.S02E01" vs "Battlestar Galactica
# (2003)"), Sonarr/Radarr match it only via grab-history ID and then refuse to
# auto-import as a safety measure. The queue item sits in importBlocked/
# importPending with a status message like "...matched to series by ID.
# Automatic import is not possible. ... Manual Import required." We detect that
# specific signature, pull the resolved candidate via /manualimport, and fire a
# ManualImport command to clear it. We deliberately ignore genuinely-unparseable
# junk ("No files are eligible for import") and benign quality rejections
# ("Not a Custom Format upgrade").

# Tracked-download states that indicate the item is held pending a manual
# import decision (i.e. a real import block, not still downloading).
_IMPORT_BLOCKED_STATES = {"importblocked", "importpending"}
_BY_ID_RE = re.compile(r"\bmatched to (?:the )?(?:series|movie) by id\b")
# Belt-and-braces sample detection on the file name, in addition to the *arr's
# own "Sample" rejection.
_SAMPLE_RE = re.compile(r"(?:^|[\W_])sample(?:[\W_]|$)", re.IGNORECASE)


def _is_matched_by_id_block(record):
    """True iff a queue record is a "matched by ID" import block we should auto-clear.

    Conservative on purpose: requires both an import-block tracked state AND a
    status message that carries the distinctive by-ID signature. The two benign
    cases the spec calls out -- season-pack "No files are eligible for import"
    and quality "Not a Custom Format upgrade" rejections -- must NOT match.
    """
    state = str(record.get("trackedDownloadState", "")).strip().lower()
    if state not in _IMPORT_BLOCKED_STATES:
        return False

    # Gather the *arr-generated status message strings. statusMessages[].title is
    # deliberately NOT included: it is the release / file name, which the
    # uploader controls, so a crafted name must not be able to trip the gate (S16).
    messages = []
    for sm in record.get("statusMessages", []) or []:
        for m in sm.get("messages", []) or []:
            if m:
                messages.append(str(m))
    blob = " ".join(messages).lower()
    if not blob:
        return False

    # by-ID signature, in the *arr's own phrasing: "...matched to series by ID"
    # / "...matched to movie by ID". Require the exact phrase so we don't fire on
    # unrelated manual-import nudges.
    if not _BY_ID_RE.search(blob):
        return False

    # Explicitly steer clear of the benign cases even if some future message
    # ever combined them with by-ID text.
    if "no files are eligible for import" in blob:
        return False
    if "not a custom format upgrade" in blob:
        return False

    return True


def _build_sonarr_import_file(candidate, download_id):
    """Map a Sonarr /manualimport candidate row to a ManualImport `files` entry.

    Carries through the resolved seriesId/episodeIds/quality the manualimport
    response already worked out for us. Returns None if the candidate didn't
    resolve to a series + at least one episode (nothing safe to import).
    """
    series = candidate.get("series") or {}
    series_id = series.get("id") or candidate.get("seriesId")
    episode_ids = [e["id"] for e in (candidate.get("episodes") or []) if e.get("id")]
    if not series_id or not episode_ids:
        return None

    entry = {
        "path": candidate.get("path"),
        "seriesId": series_id,
        "episodeIds": episode_ids,
        "quality": candidate.get("quality"),
        "languages": candidate.get("languages"),
        "releaseGroup": candidate.get("releaseGroup"),
        "downloadId": download_id,
    }
    # Carry through optional fields only when present (mirrors the UI payload).
    if candidate.get("customFormats") is not None:
        entry["customFormats"] = candidate.get("customFormats")
    if candidate.get("indexerFlags") is not None:
        entry["indexerFlags"] = candidate.get("indexerFlags")
    return entry


def _build_radarr_import_file(candidate, download_id):
    """Map a Radarr /manualimport candidate row to a ManualImport `files` entry.

    Radarr uses movieId instead of seriesId/episodeIds. Returns None if the
    candidate didn't resolve to a movie.
    """
    movie = candidate.get("movie") or {}
    movie_id = movie.get("id") or candidate.get("movieId")
    if not movie_id:
        return None

    entry = {
        "path": candidate.get("path"),
        "movieId": movie_id,
        "quality": candidate.get("quality"),
        "languages": candidate.get("languages"),
        "releaseGroup": candidate.get("releaseGroup"),
        "downloadId": download_id,
    }
    if candidate.get("customFormats") is not None:
        entry["customFormats"] = candidate.get("customFormats")
    if candidate.get("indexerFlags") is not None:
        entry["indexerFlags"] = candidate.get("indexerFlags")
    return entry


def _candidate_rejections(candidate):
    """Human-readable rejection reasons the *arr attached to a candidate."""
    reasons = []
    for rej in candidate.get("rejections") or []:
        if isinstance(rej, dict):
            reasons.append(str(rej.get("reason") or rej.get("type") or "rejected"))
        elif rej:
            reasons.append(str(rej))
    return reasons


def _select_import_files(label, title, download_id, candidates, build_file_fn):
    """Turn /manualimport candidates into a safe ManualImport `files` list.

    Safeguards (S13/S15): a ManualImport command bypasses the *arr's own import
    checks, so anything the *arr flagged is NOT forced through:
      * candidates carrying any `rejections` (Sample, Not an upgrade, not in the
        grabbed release, free space, ...) are skipped, with the reasons logged;
      * sample files are skipped even if unflagged;
      * if two remaining files map to the same movie or to an overlapping set of
        episodes, the whole download is skipped — importing both would let the
        later file silently replace the earlier one.
    Returns the list of files to import ([] = nothing safe to do).
    """
    files = []
    claimed = {}
    for cand in candidates:
        if not isinstance(cand, dict):
            continue
        path = str(cand.get("path") or "")
        reasons = _candidate_rejections(cand)
        if reasons:
            log.info(f"  [{label}] '{title}': skipping {os.path.basename(path) or '?'} "
                     f"— rejected by {label}: {'; '.join(reasons)[:200]}")
            continue
        if _SAMPLE_RE.search(os.path.basename(path)):
            log.info(f"  [{label}] '{title}': skipping sample file {os.path.basename(path)}")
            continue
        entry = build_file_fn(cand, download_id)
        if not entry:
            continue
        targets = ([("movie", entry["movieId"])] if "movieId" in entry
                   else [("episode", eid) for eid in entry["episodeIds"]])
        clash = next((claimed[t] for t in targets if t in claimed), None)
        if clash is not None:
            log.warning(f"  [{label}] '{title}': {os.path.basename(path)} and "
                        f"{os.path.basename(clash)} map to the same {targets[0][0]} — "
                        f"skipping this download; import it manually")
            return []
        for t in targets:
            claimed[t] = path
        files.append(entry)
    return files


def _resolve_blocked_imports(label, get_fn, post_fn, build_file_fn):
    """Shared blocked-queue -> manualimport -> ManualImport flow.

    `label` is "Sonarr"/"Radarr" for logs; get_fn/post_fn are the *arr clients;
    build_file_fn maps a manualimport candidate to a ManualImport `files` entry.
    Returns the number of import commands fired (0 in DRY_RUN). Pages the queue
    with the same pattern as cleanup_unwanted_queue_items.

    Each downloadId is handled once per run: Sonarr lists a season pack as one
    queue record per episode, and re-firing the same whole-pack ManualImport per
    record would import it N times (S17). In DRY_RUN the read-only /manualimport
    lookup still runs, so the log shows exactly which files would be imported and
    which the safeguards would skip.
    """
    resolved = 0
    page = 1
    page_size = 100
    seen_downloads = set()

    while True:
        try:
            queue_data = get_fn(
                f"/queue?page={page}&pageSize={page_size}&includeUnknownSeriesItems=false")
        except Exception as e:
            log.warning(f"  [{label}] Failed to get queue page {page}: {e}")
            break

        if not queue_data:
            break

        records = queue_data.get("records", [])
        if not records:
            break

        for record in records:
            if not _is_matched_by_id_block(record):
                continue

            download_id = record.get("downloadId")
            title = str(record.get("title", "?"))[:200]
            if not download_id:
                log.warning(f"  [{label}] by-ID block '{title}' has no downloadId; skipping")
                continue
            download_id = str(download_id)
            if download_id in seen_downloads:
                continue
            seen_downloads.add(download_id)

            try:
                candidates = get_fn(f"/manualimport?downloadId={quote(download_id, safe='')}")
            except Exception as e:
                log.warning(f"  [{label}] manualimport lookup failed for '{title}': {e}")
                continue

            if not isinstance(candidates, list) or not candidates:
                log.warning(f"  [{label}] no manualimport candidates for '{title}'; skipping")
                continue

            files = _select_import_files(label, title, download_id, candidates, build_file_fn)
            if not files:
                log.warning(f"  [{label}] '{title}' did not resolve to importable files; skipping")
                continue

            if DRY_RUN:
                names = ", ".join(os.path.basename(str(f.get("path") or "?")) for f in files)
                log.info(f"  [{label}] DRY RUN: would import by-ID block '{title}' "
                         f"({len(files)} file(s): {names[:300]})")
                continue

            try:
                post_fn("/command", {"name": "ManualImport", "files": files, "importMode": "auto"})
                resolved += 1
                log.info(f"  [{label}] Auto-imported by-ID block '{title}' ({len(files)} file(s))")
            except Exception as e:
                log.warning(f"  [{label}] ManualImport command failed for '{title}': {e}")

        total_records = queue_data.get("totalRecords", 0)
        if page * page_size >= total_records:
            break

        page += 1

    return resolved


def resolve_blocked_imports():
    """Auto-resolve Sonarr "matched by ID" import blocks. Returns count resolved."""
    return _resolve_blocked_imports("Sonarr", sonarr_get, sonarr_post, _build_sonarr_import_file)


def resolve_blocked_imports_radarr():
    """Auto-resolve Radarr "matched by ID" import blocks. Returns count resolved."""
    return _resolve_blocked_imports("Radarr", radarr_get, radarr_post, _build_radarr_import_file)


def resolve_all_blocked_imports():
    """Run both *arr blocked-import resolvers, each gated on its API key and the
    AUTO_IMPORT_BLOCKED master toggle. Each call is wrapped so a failure in one
    can't abort the cycle."""
    if not AUTO_IMPORT_BLOCKED:
        return

    if SONARR_API_KEY:
        try:
            resolve_blocked_imports()
        except Exception as e:
            log.error(f"Sonarr blocked-import resolution failed: {e}", exc_info=True)

    if RADARR_API_KEY:
        try:
            resolve_blocked_imports_radarr()
        except Exception as e:
            log.error(f"Radarr blocked-import resolution failed: {e}", exc_info=True)


def _index_series_by_tvdb(series_by_tvdb, s):
    """Insert a Sonarr series into a tvdbId->series map, keeping the first on collision.

    Two Sonarr entries sharing a tvdbId would otherwise silently overwrite each
    other. We keep the first-seen entry and warn naming both series so the
    duplicate is visible in logs.
    """
    tvdb_id = s.get("tvdbId")
    if not tvdb_id:
        return
    existing = series_by_tvdb.get(tvdb_id)
    if existing is not None:
        log.warning(
            f"Duplicate tvdbId {tvdb_id} in Sonarr: keeping "
            f"'{existing.get('title')}' (id={existing.get('id')}), "
            f"skipping '{s.get('title')}' (id={s.get('id')})"
        )
        return
    series_by_tvdb[tvdb_id] = s


def _series_maps(all_series):
    """(title -> series or list of series, tvdbId -> series) for _resolve_sonarr_series()."""
    series_by_title = {}
    series_by_tvdb = {}
    for s in all_series:
        title_lower = s["title"].lower().strip()
        if title_lower not in series_by_title:
            series_by_title[title_lower] = s
        else:
            existing = series_by_title[title_lower]
            if isinstance(existing, list):
                existing.append(s)
            else:
                series_by_title[title_lower] = [existing, s]
        _index_series_by_tvdb(series_by_tvdb, s)
    return series_by_title, series_by_tvdb


def _resolve_sonarr_series(series_name, series_jf_id, user_id, series_by_title, series_by_tvdb):
    """Match a Jellyfin series to its Sonarr record by title, then TVDB id.

    Shared by the watch-progress cascade and the in-progress boost so both apply
    the same (intentionally conservative) matching: exact case-insensitive title
    first, falling back to a Jellyfin ProviderIds TVDB lookup. Returns the Sonarr
    series dict or None.
    """
    sonarr_series = None
    title_lower = series_name.lower().strip()

    # Ambiguous base title ("X" and "X (2003)" both in Sonarr): Jellyfin's
    # SeriesName usually drops the year, so a bare-title match could pick the
    # wrong show. Try the TVDB id first in that case (S19).
    if _base_title(title_lower) in _ambiguous_base_titles(series_by_title):
        by_tvdb = _lookup_series_by_tvdb(series_name, series_jf_id, user_id, series_by_tvdb)
        if by_tvdb:
            return by_tvdb

    match = series_by_title.get(title_lower)
    if match:
        if isinstance(match, list):
            for candidate in match:
                if candidate["title"].lower().strip() == title_lower:
                    sonarr_series = candidate
                    break
            if not sonarr_series:
                sonarr_series = match[0]
        else:
            if match["title"].lower().strip() == title_lower:
                sonarr_series = match

    if not sonarr_series:
        sonarr_series = _lookup_series_by_tvdb(series_name, series_jf_id, user_id, series_by_tvdb)

    return sonarr_series


def _lookup_series_by_tvdb(series_name, series_jf_id, user_id, series_by_tvdb):
    """Resolve a Jellyfin series to Sonarr via its TVDB ProviderId, or None."""
    try:
        jf_series_data = jellyfin_get(f"/Users/{user_id}/Items/{series_jf_id}")
        tvdb_id = (jf_series_data or {}).get("ProviderIds", {}).get("Tvdb")
        if tvdb_id:
            sonarr_series = series_by_tvdb.get(int(tvdb_id))
            if sonarr_series:
                log.debug(f"  Matched '{series_name}' via TVDB ID {tvdb_id}")
            return sonarr_series
    except Exception as e:
        log.debug(f"  Could not get provider IDs for {series_name}: {e}")
    return None


_YEAR_SUFFIX_RE = re.compile(r"\s*\((?:19|20)\d{2}\)\s*$")
_ambiguous_cache = {"key": None, "value": frozenset()}


def _base_title(title_lower):
    """'battlestar galactica (2003)' -> 'battlestar galactica'."""
    return _YEAR_SUFFIX_RE.sub("", title_lower).strip()


def _ambiguous_base_titles(series_by_title):
    """Base titles shared by more than one Sonarr series (e.g. a bare-titled show
    plus a year-suffixed remake). Memoized per index dict: the index is built
    once per cycle and consulted for every Jellyfin series."""
    key = (id(series_by_title), len(series_by_title))
    if _ambiguous_cache["key"] != key:
        counts = {}
        for title_key, value in series_by_title.items():
            n = len(value) if isinstance(value, list) else 1
            base = _base_title(title_key)
            counts[base] = counts.get(base, 0) + n
        _ambiguous_cache["key"] = key
        _ambiguous_cache["value"] = frozenset(b for b, n in counts.items() if n > 1)
    return _ambiguous_cache["value"]


def _fmt_num(value):
    """Zero-padded episode/season number, or '??' when Jellyfin sends none."""
    return f"{value:02d}" if isinstance(value, int) else "??"


def unlock_and_download_season(conn, sonarr_id, season_number, series_name, unlocked_by,
                               sonarr_episodes, priority, trigger_episode=None, session=None):
    """Ask for a whole season: claim it, take the first steps, return at once.

    Every trigger ends here. `sonarr_episodes` is the already-fetched /episode list
    of the series; `priority` ("force", "high" or "normal") is what its downloads get
    in SABnzbd; `trigger_episode` is the episode that was started, if any. Returns
    True if the season is ours to fetch now, False if it has no episodes in Sonarr or
    another run was faster.

    Whatever fails after the claim is repeated by season_starts.drive() in the
    scheduler's loop, so nothing here has to wait or to be undone.
    """
    if not any(e.get("seasonNumber") == season_number for e in sonarr_episodes):
        log.warning(f"  {series_name} Season {season_number} has no episodes in Sonarr")
        return False

    if DRY_RUN:
        news = season_starts.say_once(conn, "unlock", sonarr_id, season_number)
        if news:
            log.info(f"  [DRY RUN] Would switch on and fetch all of {series_name} S{season_number:02d} "
                     f"with priority '{priority}' ({unlocked_by})")
        return news

    if not season_starts.claim(conn, sonarr_id, season_number, series_name, unlocked_by, priority,
                               episode=trigger_episode):
        log.debug(f"  {series_name} Season {season_number} was asked for already")
        return False
    try:
        season_starts.advance(conn, sys.modules[__name__],
                              {"sonarr_id": sonarr_id, "season_number": season_number}, session=session)
    except Exception as e:
        log.warning(f"  {series_name} Season {season_number} could not be fetched yet, "
                    f"it goes on at the next pass: {redact(e)}")
    return True


def _try_unlock(conn, sonarr_id, season_number, series_name, *args, **kwargs):
    """unlock_and_download_season(), but one season that fails does not end the caller's step."""
    try:
        return unlock_and_download_season(conn, sonarr_id, season_number, series_name, *args, **kwargs)
    except Exception as e:
        log.error(f"  Could not unlock {series_name} Season {season_number}: {redact(e)}", exc_info=True)
        return False


# ============================================================
# TASK 2: Monitor watch progress and unlock next seasons
# ============================================================
def check_watch_progress(conn):
    """Check Jellyfin watch progress and download next season when threshold met."""
    log.info("=== Checking watch progress across all users ===")

    all_series = sonarr_get("/series")
    if not isinstance(all_series, list):
        log.warning("Sonarr /series returned no usable list; skipping watch-progress check this cycle")
        return

    series_by_title, series_by_tvdb = _series_maps(all_series)

    for user_id in JELLYFIN_USER_IDS:
        check_user_progress(conn, user_id, series_by_title, series_by_tvdb, all_series)


def check_user_progress(conn, user_id, series_by_title, series_by_tvdb, all_series):
    """Check a single user's watch progress."""
    try:
        user_info = jellyfin_get(f"/Users/{user_id}")
        user_name = user_info.get("Name", user_id)
    except Exception as e:
        log.warning(f"Could not get user info for {user_id}: {e}")
        user_name = user_id

    log.info(f"Checking progress for user: {user_name}")

    try:
        watched_data = jellyfin_get(f"/Users/{user_id}/Items", params={
            "IncludeItemTypes": "Episode",
            "Recursive": "true",
            "IsPlayed": "true",
            "Fields": "SeriesName,ParentIndexNumber,IndexNumber,ProviderIds,UserData",
            "Limit": "10000"
        })
    except Exception as e:
        log.warning(f"Could not get watched episodes for {user_name}: {e}")
        return

    watched_items = watched_data.get("Items", [])
    if not watched_items:
        log.info(f"  No watched episodes found for {user_name}")
        return

    series_progress = {}
    plays = []  # (series, season, when) of every watched episode
    for item in watched_items:
        series_name = item.get("SeriesName", "")
        series_jf_id = item.get("SeriesId", "")
        season_num = item.get("ParentIndexNumber", 0)

        if not series_name or not series_jf_id or season_num == 0:
            continue

        played_at = _parse_jf_datetime((item.get("UserData") or {}).get("LastPlayedDate"))
        plays.append((series_jf_id, season_num, played_at))

        if series_jf_id not in series_progress:
            series_progress[series_jf_id] = {
                "name": series_name,
                "seasons": {}
            }

        seasons = series_progress[series_jf_id]["seasons"]
        # {episode number: last played, None if unknown}; a file with two episodes counts as two.
        watched = seasons.setdefault(season_num, {})
        for ep_index in season_starts.episode_numbers(item):
            watched[ep_index] = max(filter(None, (watched.get(ep_index), played_at)), default=None)

    # A list that was marked as watched looks like many first plays. It must not
    # fetch a season of every show on it.
    is_mark = season_starts.marks(conn, user_id, plays)
    # Shows whose set-up is still to come, or runs: what was watched before they were added is old.
    new_since = _new_series_since(conn, datetime.now(timezone.utc)) if season_starts.choice().first > 0 else None
    rest_priority = settings.value("NEW_SHOW_REST_PRIORITY")

    for series_jf_id, progress_data in series_progress.items():
        series_name = progress_data["name"]

        sonarr_series = _resolve_sonarr_series(
            series_name, series_jf_id, user_id, series_by_title, series_by_tvdb)

        if not sonarr_series:
            log.debug(f"  '{series_name}' not found in Sonarr")
            continue

        sonarr_id = sonarr_series["id"]

        # Fetch the Sonarr episode list ONCE per series. It drives both the
        # aired-count denominator (Bug 1) and the actual monitor/search of any
        # season we unlock. If it isn't a usable list we can't compute aired
        # counts, so skip all unlocks for this series this cycle rather than
        # fall back to the Jellyfin (downloaded-only) count (the original bug).
        try:
            sonarr_episodes = sonarr_get(f"/episode?seriesId={sonarr_id}")
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout):
            raise  # Sonarr is away: every other show would only wait for it too
        except requests.exceptions.RequestException:
            sonarr_episodes = None  # the request helper has logged why
        if not isinstance(sonarr_episodes, list):
            log.warning(f"  No usable Sonarr episode list for {series_name}; "
                        f"skipping unlocks this cycle")
            continue

        now = datetime.now(timezone.utc)

        def _aired_count(season):
            count = 0
            for e in sonarr_episodes:
                if e.get("seasonNumber") != season:
                    continue
                ad = e.get("airDateUtc")
                if not ad:
                    continue
                try:
                    aired = datetime.fromisoformat(ad.replace("Z", "+00:00"))
                except (ValueError, TypeError):
                    continue
                if aired <= now:
                    count += 1
            return count

        # Read for each show: somebody may have started a reprocess since the last one.
        conn.commit()
        waiting = season_starts.waiting(conn)
        small_since = season_starts.counted_from(conn)
        done = {row[0] for row in conn.execute("SELECT sonarr_id FROM processed_series WHERE status = 'done'")}
        small, since = sonarr_id in small_since, small_since.get(sonarr_id)
        added = _parse_jf_datetime(sonarr_series.get("added"))
        if new_since and not small and sonarr_id not in done:
            since = max(filter(None, (added if added and added >= new_since else None,
                                      season_starts.unfinished(conn).get(sonarr_id))), default=None)

        for season_num, watched_eps in progress_data["seasons"].items():
            row = waiting.get((sonarr_id, season_num))
            from_when = max(filter(None, (since, row and _parse_jf_datetime(row["started_at"]))), default=None)
            counting = {number for number, when in watched_eps.items()
                        if not is_mark(series_jf_id, when, small or bool(row) or since is not None)
                        and (from_when is None or (when is not None and when >= from_when))}
            watched_count = len(counting)

            if row:
                # It started small: any episode watched since then fetches the rest.
                # Older marks are from an earlier life of the show in this library.
                episode = _woken_by(row, watched_eps, lambda when: is_mark(series_jf_id, when, True))
                if episode is not None and not is_season_unlocked(conn, sonarr_id, season_num):
                    log.info(f"  {user_name} watched E{episode:02d} of {series_name} S{season_num:02d} "
                             f"-> Fetching the rest of Season {season_num}")
                    _try_unlock(conn, sonarr_id, season_num, series_name, f"watched-e{episode:02d}:{user_name}",
                                sonarr_episodes, rest_priority, trigger_episode=episode)

            # Bug 2: watching a preview E01 unlocks THAT season (independent of
            # the next-season cascade). With Bug 1's aired denominator, watching
            # only E01 is a low % so the next season won't unlock from it.
            elif 1 in counting and not is_season_unlocked(conn, sonarr_id, season_num):
                log.info(f"  {user_name} watched E01 of {series_name} S{season_num:02d} "
                         f"-> Unlocking current Season {season_num}")
                _try_unlock(conn, sonarr_id, season_num, series_name, f"watched-e01:{user_name}",
                            sonarr_episodes, rest_priority, trigger_episode=1)

            next_season = season_num + 1

            if is_season_unlocked(conn, sonarr_id, next_season):
                continue

            # Bug 1: denominator is AIRED episodes (per Sonarr), not the count of
            # episodes Jellyfin can see (downloaded). Preview-only seasons would
            # otherwise read as 100% watched off a single downloaded E01.
            aired_count = _aired_count(season_num)
            if aired_count == 0:
                continue

            progress = watched_count / aired_count

            if progress < WATCH_THRESHOLD:
                continue

            next_season_episodes = [e for e in sonarr_episodes if e.get("seasonNumber") == next_season]
            if not next_season_episodes:
                log.debug(f"  {series_name} Season {next_season} doesn't exist in Sonarr")
                continue

            log.info(f"  {user_name} watched {watched_count}/{aired_count} of {series_name} "
                     f"S{season_num:02d} ({progress:.0%}) -> Unlocking Season {next_season}")

            _try_unlock(conn, sonarr_id, next_season, series_name, user_name, sonarr_episodes, "high")


def _woken_by(row, watched, is_mark):
    """The episode that sets off the rest of a waiting season, the one played last, or None."""
    since = _parse_jf_datetime(row["started_at"])
    played = [(when, number) for number, when in watched.items()
              if number > 0 and when and since and when >= since and not is_mark(when)
              and season_starts.wakes(row, number, finished=True)]
    return max(played)[1] if played else None


# ============================================================
# ONE-TIME REPAIR: episodes announced after their season was unlocked
# ============================================================
# Up to v1.13.3 an unlock switched on the known episodes but not the season, so
# episodes announced later stayed off and were never fetched.
REPAIR_KEY = "repair:missed-episodes"  # in app_state: the plan, "pending" until all of it is done
REPAIR_MAX_SEASONS, REPAIR_MAX_EPISODES = 3, 20
REPAIR_MAX_TRIES = 10  # polls that tried a season and failed
REPAIR_ALERT_TRIES = 200  # polls that may try the alert: two days, because the limit on alerts looks back one


def _episodes_with_history(series_id, season, session=None):
    """Ids of the episodes Sonarr ever grabbed, imported or deleted. Raises if unknown."""
    history = sonarr_get(f"/history/series?seriesId={series_id}&seasonNumber={season}", session=session)
    if not isinstance(history, list):
        raise ValueError(f"no usable history for series {series_id}")
    return {event["episodeId"] for event in history}


def find_missed_episodes(conn, all_series, session=None):
    """The episodes the old unlock missed. Reads only; `all_series` is Sonarr's /series.

    Returns [{"series_id", "title", "season", "missed", "upcoming"}], the last two
    as lists of Sonarr's episodes, or None if anything could not be read.

    Sonarr also switches an episode off when its file is deleted, and those must
    stay away. They have a history, a missed episode has none at all.
    """
    unlocked = {}
    for sonarr_id, season, unlocked_at in conn.execute(
            "SELECT sonarr_id, season_number, unlocked_at FROM unlocked_seasons ORDER BY season_number"):
        unlocked.setdefault(sonarr_id, {})[season] = unlocked_at

    now = datetime.now(timezone.utc)
    found = []
    try:
        for series in all_series:
            if series.get("monitored") is False:
                continue  # somebody switched the whole show off
            series_id = series["id"]
            flags = {s["seasonNumber"]: s.get("monitored") for s in series.get("seasons") or []}
            seasons = {n: _parse_jf_datetime(at) for n, at in unlocked.get(series_id, {}).items()
                       if flags.get(n) is False}
            if not seasons:
                continue
            episodes = sonarr_get(f"/episode?seriesId={series_id}", session=session)
            if not isinstance(episodes, list):
                raise ValueError(f"no usable episode list for series {series_id}")
            for season, unlocked_at in seasons.items():
                off = [(ep, _parse_jf_datetime(ep.get("airDateUtc"))) for ep in episodes
                       if ep.get("seasonNumber") == season
                       and ep.get("monitored") is False and ep.get("hasFile") is False]
                missed = [ep for ep, airs in off if unlocked_at and airs and unlocked_at < airs <= now]
                if not missed:
                    continue
                known = _episodes_with_history(series_id, season, session)
                missed = [ep for ep in missed if ep["id"] not in known]
                if missed:
                    found.append({"series_id": series_id, "title": series.get("title", series_id), "season": season,
                                  "missed": missed,
                                  "upcoming": [ep for ep, airs in off
                                               if (airs is None or airs > now) and ep["id"] not in known]})
    except Exception as e:
        log.warning(f"Could not look for missed episodes, trying again at the next poll: {redact(e)}")
        return None
    return found


def _finish_season(planned, planned_at, all_series):
    """Switch on one planned season and search for what it misses.

    True when nothing is left to do, False to try again at the next poll. Always
    goes by what Sonarr says now, because days can lie between two tries: what
    got a file or a history meanwhile, or is gone, is left out. Episodes that had
    not aired when the plan was made belong to it too, also if they aired since.
    """
    series_id, season = planned["series"], planned["season"]
    label = f"series {series_id} Season {season}"
    try:
        series = next((s for s in all_series if s["id"] == series_id), None)
        if series is None or series.get("monitored") is False:
            log.info(f"  Nothing left to fetch for {label}: the show was removed or switched off")
            return True
        label = f"{series.get('title', series_id)} Season {season}"
        episodes = sonarr_get(f"/episode?seriesId={series_id}")
        if not isinstance(episodes, list):
            raise ValueError("no usable episode list")
        known = _episodes_with_history(series_id, season)
        now, wanted, aired = datetime.now(timezone.utc), [], []
        for ep in episodes:
            if ep.get("seasonNumber") != season or ep.get("hasFile") is not False or ep["id"] in known:
                continue
            airs = _parse_jf_datetime(ep.get("airDateUtc"))
            if ep["id"] in planned["missed"] or airs is None or airs.timestamp() > planned_at:
                wanted.append(ep)
                if airs and airs <= now:
                    aired.append(ep["id"])
        flag_on = any(s["seasonNumber"] == season and s.get("monitored") for s in series.get("seasons") or [])
        if not aired and not flag_on:  # like any season without a missed episode: leave it alone
            log.info(f"  Nothing left to fetch for {label}")
            return True
        set_season_flags(series_id, {season: True})
        set_episodes_monitored([ep["id"] for ep in wanted if not ep.get("monitored")], True)
        if aired:
            if not sonarr_post("/command", {"name": "EpisodeSearch", "episodeIds": aired}):
                raise ValueError("Sonarr did not confirm the search")
            log.info(f"  Triggered search for {len(aired)} missed episodes of {label}")
        return True
    except Exception as e:
        log.warning(f"  Could not fetch the missed episodes of {label}: {redact(e)}")
        return False


def _finish_repair(conn, state, all_series):
    """Work off the seasons still open in the stored plan and store what is left."""
    still_open = []
    for planned in state["open"]:
        if _finish_season(planned, state["planned_at"], all_series):
            continue
        failed = planned["failed"] + 1
        if failed < REPAIR_MAX_TRIES:
            still_open.append({**planned, "failed": failed})
            continue
        state["given_up"] += 1
        title = next((s.get("title") for s in all_series if s.get("id") == planned["series"]), None)
        log.warning(f"  Giving up on the missed episodes of {title or 'a removed show'} Season {planned['season']} "
                    f"after {failed} polls. Please switch on the season and its episodes in Sonarr and start "
                    f"a search there")
    state["open"] = still_open
    state["pending"] = int(bool(still_open))
    db.set_state(conn, REPAIR_KEY, state)
    if still_open:
        log.info(f"  Missed episodes: {len(still_open)} seasons are not finished, trying again at the next poll")
    else:
        log.info(f"  Missed episodes: {state['episodes']} in {state['seasons']} seasons; this was a one-time check")


def _send_repair_alert(conn, state):
    """Tell once that there was too much to repair.

    The daily limit or a failed delivery can hold the alert back, so "alert_tries"
    in the stored state counts the polls that may still try it; 0 = settled."""
    if DRY_RUN:
        log.info("  [DRY RUN] Would send the alert about the missed episodes")
        return
    sent = alerts.notify(conn, "season-repair", "Missed episodes found, nothing was changed",
                         f"Cascade Media found {state['episodes']} episodes in {state['seasons']} seasons that were "
                         f"announced after the season was unlocked and never fetched. It repairs at most "
                         f"{REPAIR_MAX_EPISODES} episodes in {REPAIR_MAX_SEASONS} seasons by itself, so it changed "
                         f"nothing and will not try again.\n"
                         f"The log of the container lists them. For those you want: switch on the season and its "
                         f"episodes in Sonarr and start a search there.")
    left = 0 if sent else state["alert_tries"] - 1
    db.set_state(conn, REPAIR_KEY, {**state, "alert_tries": left})
    if not sent:
        log.warning("  The alert about the missed episodes was not sent, "
                    + ("trying again at the next poll" if left else "giving up"))


def repair_missed_episodes(conn):
    """Fetch the episodes the old unlock missed, once per database.

    What to do is stored before the first change, as numbers only. Half a repair
    would hide its season from a second look (the flag is on by then), so every
    poll finishes what is still open in the plan."""
    state = db.get_state(conn, REPAIR_KEY)
    if state is not None and not state.get("pending"):
        if state.get("alert_tries"):
            _send_repair_alert(conn, state)
        return
    if state is None:
        log.info("=== Looking for episodes that were announced after their season was unlocked ===")
    else:
        log.info(f"=== Finishing the repair of missed episodes, {len(state['open'])} seasons to go ===")
        if DRY_RUN:
            log.info("  [DRY RUN] Would switch them on and search for what they miss")
            return
    planned_at = int(time.time())  # before the look: what airs in between must not fall through
    try:
        all_series = sonarr_get("/series")
    except Exception as e:
        log.warning(f"Could not read the shows in Sonarr: {redact(e)}")
        return
    if not isinstance(all_series, list) or not all_series:
        log.warning("Sonarr /series returned no usable list; looking for missed episodes at the next poll")
        return
    if state is not None:
        _finish_repair(conn, state, all_series)
        return
    found = find_missed_episodes(conn, all_series)
    if found is None:
        return

    for item in found:
        numbers = ", ".join(f"E{_fmt_num(ep.get('episodeNumber'))}" for ep in item["missed"])
        log.info(f"  {'[DRY RUN] ' if DRY_RUN else ''}Missed: {item['title']} S{item['season']:02d} {numbers} "
                 f"({len(item['upcoming'])} more have not aired yet)")
    counts = {"seasons": len(found), "episodes": sum(len(item["missed"]) for item in found)}
    too_many = counts["seasons"] > REPAIR_MAX_SEASONS or counts["episodes"] > REPAIR_MAX_EPISODES
    if DRY_RUN:
        log.info(f"  [DRY RUN] Would {'only send an alert about' if too_many else 'fetch'} "
                 f"{counts['episodes']} missed episodes in {counts['seasons']} seasons")
        return

    if too_many:
        log.warning(f"  {counts['episodes']} missed episodes in {counts['seasons']} seasons are more than "
                    f"expected; nothing was changed")
        state = {**counts, "repaired": 0, "alert_tries": REPAIR_ALERT_TRIES}
        db.set_state(conn, REPAIR_KEY, state)  # first: whatever happens to the alert, never look again
        _send_repair_alert(conn, state)
        return

    state = {**counts, "planned_at": planned_at, "given_up": 0, "pending": int(bool(found)),
             "open": [{"series": item["series_id"], "season": item["season"],
                       "missed": [ep["id"] for ep in item["missed"]], "failed": 0} for item in found]}
    db.set_state(conn, REPAIR_KEY, state)
    _finish_repair(conn, state, all_series)


# ============================================================
# TASK 3: Process existing series that were added before this script
# ============================================================
def _seasons_that_are_small(conn, series, episodes, seasons, how):
    """{season: SeasonPlan} of the seasons of an untracked show whose files are no more
    than a small start, while more has aired. Nothing is searched for them."""
    if how.first <= 0 or not seasons:
        return {}
    now = datetime.now(timezone.utc)
    # The plan without the files, which would count as wanted whatever they are.
    bare = [{**ep, "hasFile": False} for ep in episodes]
    plan = season_starts.season_plan(bare, seasons, how, series, now)
    small = {}
    for season in seasons:
        part = plan[season]
        listed = [ep for ep in episodes if ep.get("seasonNumber") == season]
        files = {ep.get("episodeNumber") for ep in listed if ep.get("hasFile")}
        more = any(ep.get("episodeNumber") not in part.wanted and season_starts.aired(ep, now) for ep in listed)
        if (part.rest_exists and files <= set(part.wanted) and more
                and not is_season_unlocked(conn, series["id"], season)):
            small[season] = part
    return small


def _switch_seasons(series, on, off):
    """Set the season flags of a show that differ from this."""
    wanted = {**{sn: True for sn in on}, **{sn: False for sn in off}}
    set_season_flags(series["id"], {s["seasonNumber"]: wanted[s["seasonNumber"]] for s in series.get("seasons") or []
                                    if s.get("seasonNumber") in wanted
                                    and s.get("monitored") != wanted[s["seasonNumber"]]})


def process_existing_series(conn):
    """Process all existing series that haven't been set up with our monitoring logic."""
    log.info("=== Processing existing series (catch-up) ===")

    all_series = sonarr_get("/series")
    if not isinstance(all_series, list):
        log.warning("Sonarr /series returned no usable list; skipping catch-up this run")
        return
    unprocessed = [s for s in all_series if not is_series_processed(conn, s["id"])]

    if not unprocessed:
        log.info("All existing series already processed")
        return

    log.info(f"Found {len(unprocessed)} existing series to process")

    for series in unprocessed:
        series_id = series["id"]
        title = series["title"]
        # Isolate each series so one failure (transient Sonarr error, etc.) does
        # not abort the whole catch-up batch and does not leave a show locked.
        try:
            episodes = sonarr_get(f"/episode?seriesId={series_id}")
            if not isinstance(episodes, list):
                log.warning(f"  No usable episode list for {title} (id {series_id}); skipping (will retry next run)")
                continue
            has_files = any(ep.get("hasFile") for ep in episodes)

            if has_files:
                # Atomically claim before mutating monitoring so a concurrent
                # webhook/poll subprocess cannot also re-do this setup. Only the
                # winner proceeds; the row stays 'in_progress' until we finish.
                if not claim_series_for_processing(conn, series_id, title):
                    log.info(f"  Skipping existing series {title} (ID: {series_id}): claimed by another run")
                    continue

                try:
                    seasons_with_files = set()
                    for ep in episodes:
                        if ep.get("hasFile") and ep.get("seasonNumber", 0) > 0:
                            seasons_with_files.add(ep["seasonNumber"])

                    # A season that waits for its first play, or is being fetched, stays as it is.
                    noted = {season for sid, season in season_starts.waiting(conn, series_id)}
                    noted |= season_starts.triggered(conn, series_id)
                    how = season_starts.choice()
                    small = _seasons_that_are_small(conn, series, episodes, seasons_with_files - noted, how)
                    whole = seasons_with_files - noted - set(small)
                    for sn in whole:
                        mark_season_unlocked(conn, series_id, sn, "existing_content")

                    all_seasons = set(ep.get("seasonNumber", 0) for ep in episodes if ep.get("seasonNumber", 0) > 0)
                    seasons_without_files = all_seasons - seasons_with_files
                    _switch_seasons(series, on=whole,
                                    off=set(small) | (seasons_without_files - noted if small else set()))

                    changes = 0
                    for ep in episodes:
                        season = ep.get("seasonNumber", 0)
                        episode_num = ep.get("episodeNumber", 0)

                        if season == 0:
                            should_monitor = False
                        elif season in small and episode_num not in small[season].wanted:
                            should_monitor = False
                        elif season in seasons_with_files or season in noted:
                            continue
                        elif episode_num == 1:
                            should_monitor = True
                        else:
                            should_monitor = False

                        if ep.get("monitored") != should_monitor:
                            if not DRY_RUN:
                                ep["monitored"] = should_monitor
                                sonarr_put(f"/episode/{ep['id']}", ep)
                            changes += 1

                    if changes > 0:
                        log.info(f"  Adjusted {title}: {len(seasons_with_files)} seasons with files, "
                                 f"{len(seasons_without_files)} seasons set to E01 only ({changes} changes)")
                    if small and not DRY_RUN:
                        log.info(f"  {title}: the rest of Season {', '.join(map(str, sorted(small)))} "
                                 f"waits for the first play")
                        preview = season_starts.SeasonPlan("preview", [1], False, True)
                        # Only what is there counts as the start: nothing else of it is searched before a play.
                        there = {sn: part._replace(wanted=[
                            n for n in part.wanted if any(ep.get("hasFile") and ep.get("episodeNumber") == n
                                                          and ep.get("seasonNumber") == sn for ep in episodes)])
                                 for sn, part in small.items()}
                        season_starts.note_start(conn, series_id, title, {
                            **there, **{sn: preview for sn in seasons_without_files - noted}}, how, {})
                        season_starts.nothing_to_add(conn, series_id)
                except Exception:
                    # Setup raised after we claimed → release so it retries.
                    release_series_claim(conn, series_id)
                    raise

                # Flip to done only after the has-files setup completed cleanly.
                mark_series_done(conn, series_id, title)
            else:
                # process_new_series owns its own claim + 'done' flip (and its
                # own claim release on failure), so do NOT claim or mark done here.
                process_new_series(conn, series)
        except Exception as e:
            log.error(f"Failed to process existing series '{title}' (ID: {series_id}): {e}", exc_info=True)
            continue


# ============================================================
# SABNZBD PRIORITY BOOST
# ============================================================
def is_episode_boosted(conn, sonarr_id, season_number, episode_number):
    """Check if a single episode has already had its priority boosted."""
    c = conn.cursor()
    c.execute(
        "SELECT 1 FROM episode_boosts WHERE sonarr_id = ? AND season_number = ? AND episode_number = ?",
        (sonarr_id, season_number, episode_number)
    )
    return c.fetchone() is not None


def mark_episode_boosted(conn, sonarr_id, season_number, episode_number):
    """Record that a single episode's download has been priority boosted."""
    try:
        with conn:
            c = conn.cursor()
            c.execute(
                "INSERT OR REPLACE INTO episode_boosts "
                "(sonarr_id, season_number, episode_number, boosted_at) VALUES (?, ?, ?, ?)",
                (sonarr_id, season_number, episode_number, datetime.now(timezone.utc).isoformat())
            )
    except sqlite3.IntegrityError:
        pass


def _parse_jf_datetime(value):
    """Parse a Jellyfin ISO timestamp into an aware UTC datetime, or None.

    Jellyfin returns timestamps like '2026-06-15T20:11:33.0000000Z'. Python's
    fromisoformat rejects the trailing 'Z' (pre-3.11) and 7-digit fractional
    seconds, so normalize both before parsing.
    """
    if not value:
        return None
    s = value.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    # Trim over-long fractional seconds (Jellyfin emits 7 digits; Python wants <=6).
    if "." in s:
        head, _, tail = s.partition(".")
        frac = tail
        tz = ""
        for marker in ("+", "-"):
            idx = tail.find(marker)
            if idx != -1:
                frac, tz = tail[:idx], tail[idx:]
                break
        frac = frac[:6]
        s = f"{head}.{frac}{tz}"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def boost_in_progress_episodes(conn):
    """Weekly in-progress boost (Phase 1).

    For each season a user is actively working through — at least one played
    episode, most-recent play within INPROGRESS_BOOST_WINDOW_DAYS — that is
    already unlocked/in-progress (is_season_unlocked True) but has NOT yet
    triggered its next-season unlock, bump that season's still-queued episodes
    to High priority so the next episode lands before the user catches up.

    It uses the per-episode episode_boosts ledger so each queued nzo is boosted (and
    logged) exactly once. A season that is being fetched is left to force_queue.
    No-op when SABnzbd is unconfigured or the window is disabled (<= 0). Honors DRY_RUN.
    """
    if not SABNZBD_API_KEY:
        log.debug("In-progress boost: SABnzbd not configured, skipping")
        return

    if INPROGRESS_BOOST_WINDOW_DAYS <= 0:
        log.debug("In-progress boost: INPROGRESS_BOOST_WINDOW_DAYS <= 0, disabled")
        return

    log.info("=== In-progress episode priority boost ===")

    all_series = sonarr_get("/series")
    if not isinstance(all_series, list):
        log.warning("Sonarr /series returned no usable list; skipping in-progress boost this cycle")
        return

    series_by_title, series_by_tvdb = _series_maps(all_series)

    cutoff = datetime.now(timezone.utc) - timedelta(days=INPROGRESS_BOOST_WINDOW_DAYS)

    for user_id in JELLYFIN_USER_IDS:
        _boost_in_progress_for_user(conn, user_id, series_by_title, series_by_tvdb, cutoff)


def _boost_in_progress_for_user(conn, user_id, series_by_title, series_by_tvdb, cutoff):
    """In-progress boost for a single Jellyfin user (see boost_in_progress_episodes)."""
    try:
        watched_data = jellyfin_get(f"/Users/{user_id}/Items", params={
            "IncludeItemTypes": "Episode",
            "Recursive": "true",
            "IsPlayed": "true",
            "Fields": "SeriesName,ParentIndexNumber,IndexNumber,ProviderIds,UserData",
            "Limit": "10000"
        })
    except Exception as e:
        log.warning(f"In-progress boost: could not get watched episodes for {user_id}: {e}")
        return

    watched_items = (watched_data or {}).get("Items", [])
    if not watched_items:
        return

    # Aggregate per (series_jf_id, season): play count + most-recent play time.
    series_progress = {}
    for item in watched_items:
        series_name = item.get("SeriesName", "")
        series_jf_id = item.get("SeriesId", "")
        season_num = item.get("ParentIndexNumber", 0)

        if not series_name or not series_jf_id or season_num == 0:
            continue

        entry = series_progress.setdefault(series_jf_id, {"name": series_name, "last_played": {}})
        last_played = entry["last_played"]

        played_at = _parse_jf_datetime((item.get("UserData") or {}).get("LastPlayedDate"))
        if played_at is not None:
            prev = last_played.get(season_num)
            if prev is None or played_at > prev:
                last_played[season_num] = played_at

    for series_jf_id, progress_data in series_progress.items():
        series_name = progress_data["name"]
        sonarr_series = _resolve_sonarr_series(
            series_name, series_jf_id, user_id, series_by_title, series_by_tvdb)
        if not sonarr_series:
            log.debug(f"  In-progress boost: '{series_name}' not found in Sonarr")
            continue

        sonarr_id = sonarr_series["id"]

        for season_num, played_at in progress_data["last_played"].items():
            # Only seasons whose most-recent play is recent enough.
            if played_at < cutoff:
                continue

            # The current season must be unlocked/in-progress...
            if not is_season_unlocked(conn, sonarr_id, season_num):
                continue

            # ...and must not have already cascaded into the next season (that's
            # the season-unlock path's job, handled by force_queue).
            if is_season_unlocked(conn, sonarr_id, season_num + 1):
                continue

            _boost_in_progress_season(conn, sonarr_id, season_num, series_name)


def _boost_in_progress_season(conn, sonarr_id, season_number, title):
    """Bump still-queued, not-yet-boosted episodes of one in-progress season.

    Single-pass (no wait/retry); dedupes per episode via episode_boosts. Skips a
    season that is being fetched: force_queue looks after its downloads.
    """
    if (sonarr_id, season_number) in season_starts.fetching(conn):
        return
    try:
        episodes = sonarr_get(f"/episode?seriesId={sonarr_id}")
    except Exception as e:
        log.warning(f"  In-progress boost: failed to get episodes for {title}: {e}")
        return

    if not isinstance(episodes, list):
        return

    ep_number_map = {}
    for ep in episodes:
        if ep.get("seasonNumber") == season_number:
            ep_number_map[ep["id"]] = ep.get("episodeNumber", 0)

    if not ep_number_map:
        return

    sonarr_queue = arr_queue("sonarr")
    if sonarr_queue is None:
        return

    # download_id -> episode_number for this series/season's queued items.
    download_ids = {}
    for queue_item in sonarr_queue:
        if queue_item.get("seriesId") != sonarr_id:
            continue
        ep_id = queue_item.get("episodeId")
        if ep_id not in ep_number_map:
            continue
        dl_id = queue_item.get("downloadId")
        if dl_id:
            download_ids[dl_id] = ep_number_map[ep_id]

    if not download_ids:
        return

    sab_slots = sabnzbd_get_queue()
    for slot in sab_slots:
        nzo_id = slot.get("nzo_id", "")
        if nzo_id not in download_ids:
            continue

        ep_num = download_ids[nzo_id]

        if is_episode_boosted(conn, sonarr_id, season_number, ep_num):
            log.debug(f"  {title} S{season_number:02d}E{ep_num:02d} already in-progress boosted, skipping")
            continue

        raised = sabnzbd_raise_priority(slot, 1)
        if raised is False:
            log.warning(f"  In-progress boost: failed to set priority for "
                        f"{title} S{season_number:02d}E{ep_num:02d}")
            continue
        if raised:
            log.info(f"  Set {title} S{season_number:02d}E{ep_num:02d} "
                     f"to High priority (in-progress boost)")
        elif DRY_RUN or sabnzbd_is_paused(slot):
            continue  # not settled: look again at the next poll
        mark_episode_boosted(conn, sonarr_id, season_number, ep_num)


# ============================================================
# PLAYBACK DETECTION (Jellyfin /Sessions polling)
# ============================================================
def _plain_id(user_id):
    """A Jellyfin user id may be saved with dashes or in capitals."""
    return str(user_id or "").strip().replace("-", "").lower()


def check_active_playback(conn, session=None, stop_event=None):
    """Check Jellyfin's active sessions for a play that sets off a season: any
    episode of a season that started small, episode 1 of every other locked one.

    Args:
        session: Optional thread-confined requests.Session. The scheduler's
                 in-process playback loop owns ONE Session (and ONE conn) and
                 passes it here so every Jellyfin/Sonarr/SABnzbd call reuses
                 keep-alive connections on that single thread. None → module-level
                 requests (standalone `playback` CLI, unchanged).
        stop_event: Optional threading.Event (the scheduler's shutdown_event).
                 Once it is set, no further season is started.
    """
    log.debug("Checking active playback sessions...")

    try:
        sessions = jellyfin_get("/Sessions", session=session)
    except Exception as e:
        log.warning(f"Failed to get Jellyfin sessions: {e}")
        return

    # NOTE: jf_session is a Jellyfin session dict, distinct from the `session`
    # parameter (the optional HTTP requests.Session).
    playing, tracked = [], {_plain_id(user_id) for user_id in JELLYFIN_USER_IDS}
    for jf_session in sessions or []:
        now_playing = jf_session.get("NowPlayingItem")
        if (not now_playing or now_playing.get("Type") != "Episode"
                or _plain_id(jf_session.get("UserId")) not in tracked):
            continue
        # Specials / unnumbered items carry IndexNumber/ParentIndexNumber of None;
        # one such session must not abort the whole loop (S18).
        season_number = now_playing.get("ParentIndexNumber")
        numbers = {n for n in season_starts.episode_numbers(now_playing) if n > 0}
        if not numbers or not isinstance(season_number, int) or season_number <= 0:
            continue
        playing.append((jf_session, now_playing, season_number, numbers))
    if not playing:
        return

    waiting, unled = season_starts.waiting(conn), season_starts.unled(conn)
    if not waiting and not unled:
        playing = [play for play in playing if 1 in play[3]]
        if not playing:
            return  # nothing can come of it: don't read Sonarr's whole list every few seconds

    # Pre-fetch Sonarr series data to avoid lazy loading in loop
    try:
        all_series = sonarr_get("/series", session=session)
        if not isinstance(all_series, list):
            log.warning("Sonarr /series returned no usable list; skipping playback check this cycle")
            return
        series_by_title = {}
        series_by_tvdb = {}
        for s in all_series:
            title_lower = s["title"].lower().strip()
            if title_lower not in series_by_title:
                series_by_title[title_lower] = s
            _index_series_by_tvdb(series_by_tvdb, s)
    except Exception as e:
        log.warning(f"Failed to fetch Sonarr series for playback check: {e}")
        return  # Can't proceed without series data

    for jf_session, now_playing, season_number, numbers in playing:
        user_id = jf_session.get("UserId", "")
        series_name = now_playing.get("SeriesName", "")
        series_jf_id = now_playing.get("SeriesId", "")
        user_name = jf_session.get("UserName", user_id)
        episode = max(numbers)

        if 1 in numbers:
            log.info(f"  Playback detected: {user_name} playing {series_name} S{season_number:02d}E01")

        # Match to Sonarr series. When the title is ambiguous (Sonarr holds both
        # "X" and "X (2003)", and Jellyfin's SeriesName drops the year) prefer the
        # TVDB id so we don't unlock the wrong show (S19).
        title_key = series_name.lower().strip()
        sonarr_series = series_by_title.get(title_key)
        if sonarr_series and _base_title(title_key) in _ambiguous_base_titles(series_by_title):
            sonarr_series = None

        if not sonarr_series and series_jf_id:
            try:
                jf_series = jellyfin_get(f"/Items/{series_jf_id}", params={"Fields": "ProviderIds"}, session=session)
                tvdb_id = jf_series.get("ProviderIds", {}).get("Tvdb") if jf_series else None
                if tvdb_id:
                    sonarr_series = series_by_tvdb.get(int(tvdb_id))
            except Exception:
                pass

        if not sonarr_series:
            sonarr_series = series_by_title.get(title_key)  # TVDB lookup failed: fall back
        if not sonarr_series:
            log.debug(f"  '{series_name}' not found in Sonarr, skipping playback detection")
            continue

        sonarr_id = sonarr_series["id"]

        # Skip if season already unlocked
        conn.commit()  # Ensure fresh read
        if is_season_unlocked(conn, sonarr_id, season_number):
            if ((sonarr_id, season_number) in unled and settings.value("NEW_SHOW_REST_TRIGGER") != "watched"
                    and season_starts.watching(
                        conn, sonarr_id, season_number, f"playback:{user_name}",
                        settings.value("NEW_SHOW_REST_PRIORITY"), episode)):
                log.info(f"  {user_name} is watching {series_name} S{season_number:02d}E{episode:02d}: "
                         f"what is still missing of the season comes first now")
            continue

        row = waiting.get((sonarr_id, season_number))
        if row and not season_starts.wakes(row, episode):
            log.debug(f"  {series_name} S{season_number:02d}E{episode:02d} does not set off the rest yet "
                      f"(NEW_SHOW_REST_TRIGGER)")
            continue
        if not row and 1 not in numbers:
            log.debug(f"  {user_name} is playing {series_name} S{season_number:02d}E{episode:02d} (not E01, skipping)")
            continue

        # Unlock the full season
        try:
            sonarr_episodes = sonarr_get(f"/episode?seriesId={sonarr_id}", session=session)
        except Exception as e:  # somebody else may be waiting for another show
            log.warning(f"  Could not read the episodes of {series_name}, trying again at the next pass: {redact(e)}")
            continue
        if not isinstance(sonarr_episodes, list):
            log.warning(f"  No usable episode list for {series_name}; skipping playback unlock this cycle")
            continue

        if _try_unlock(conn, sonarr_id, season_number, series_name, f"playback:{user_name}", sonarr_episodes,
                       settings.value("NEW_SHOW_REST_PRIORITY"), trigger_episode=episode, session=session):
            log.info(f"  Playback trigger: Unlocking {series_name} Season {season_number} "
                     f"(user {user_name} started E{episode:02d})")

        # Bail out promptly on SIGTERM.
        if stop_event is not None and stop_event.is_set():
            return


# ============================================================
# DATABASE CLEANUP
# ============================================================
_SERIES_TABLES = ("processed_series", "unlocked_seasons", "priority_boosts", "episode_boosts", "season_starts")


def cleanup_stale_db_entries(conn):
    """Remove DB entries for series that no longer exist in Sonarr.

    This DELETEs every DB row whose series isn't in the Sonarr snapshot, so a
    partial/empty/None response would wipe processed/unlock/boost state and
    trigger mass reprocessing of the whole library. Guard against that: never
    mass-delete from a suspect snapshot — only act on a snapshot that is
    plausibly the full series list.
    """
    try:
        # Read before Sonarr's list: a show that a webhook adds in between must
        # not look removed. Rows of a show can be in any of the tables.
        c = conn.cursor()
        known_ids = {row[0] for table in _SERIES_TABLES for row in c.execute(f"SELECT sonarr_id FROM {table}")}
        known_ids |= set(season_starts.unfinished(conn))

        all_series = sonarr_get("/series")

        # Plausibility guard 1: response must be a non-empty list. None (decode
        # error / no usable body) or [] (truncated/empty) is never a valid basis
        # for deletion — an empty Sonarr would mean "the user really has zero
        # series", which is indistinguishable from a failed fetch, so skip.
        if not isinstance(all_series, list) or not all_series:
            log.warning("Skipping stale-DB cleanup: Sonarr /series returned no usable list (refusing to mass-delete from a suspect snapshot)")
            return

        active_ids = {s["id"] for s in all_series}

        # Plausibility guard 2: if the DB tracks series but the snapshot overlaps
        # with NONE of them, the snapshot is almost certainly truncated/wrong
        # rather than a legitimate wholesale library change. Bailing here avoids
        # wiping every processed/unlock/boost row at once.
        if known_ids and not known_ids & active_ids:
            log.warning(
                f"Skipping stale-DB cleanup: none of {len(known_ids)} tracked series "
                f"appear in the {len(active_ids)}-item Sonarr snapshot (likely truncated)"
            )
            return

        stale_ids = sorted(known_ids - active_ids)
        if not stale_ids:
            return

        if DRY_RUN:
            log.info(f"  [DRY RUN] Would remove {len(stale_ids)} stale series from the database")
            return

        titles = dict(c.execute("SELECT sonarr_id, title FROM processed_series"))
        for sid in stale_ids:
            log.info(f"  Cleaning up stale DB entry: '{titles.get(sid, 'title unknown')}' (ID: {sid})")

        with conn:
            for table in _SERIES_TABLES:
                c.executemany(f"DELETE FROM {table} WHERE sonarr_id = ?", [(sid,) for sid in stale_ids])
            for sid in stale_ids:
                season_starts.forget(conn, sid)

        log.info(f"  Removed {len(stale_ids)} stale series from database")
    except Exception as e:
        log.warning(f"DB cleanup failed: {e}")


# ============================================================
# MAIN
# ============================================================
def look_after_small_starts(conn):
    """Poll step: what changed in Sonarr for the shows that started small."""
    if not season_starts.small_shows(conn):
        return
    log.info("=== Checking shows that started small ===")
    all_series = sonarr_get("/series")
    if not isinstance(all_series, list):
        log.warning("Sonarr /series returned no usable list; looking after small starts at the next poll")
        return
    season_starts.maintain(conn, sys.modules[__name__], all_series)


def run_once():
    """Run all tasks once."""
    log.info("=" * 60)
    log.info("Media Automation starting")
    if DRY_RUN:
        log.info("*** DRY RUN MODE - no changes will be made ***")
    log.info("=" * 60)

    conn = init_db()
    failed = []

    try:
        if not check_db_writable(conn):
            return
        # Each step by itself: one that fails must not keep the others from running.
        for name, step in (
                ("new series", lambda: set_initial_monitoring(conn)),
                ("small starts", lambda: look_after_small_starts(conn)),
                ("recent plays", lambda: season_starts.check_recent_plays(conn, sys.modules[__name__])),
                ("watch progress", lambda: check_watch_progress(conn)),
                ("missed episodes", lambda: repair_missed_episodes(conn)),
                ("in-progress boost", lambda: boost_in_progress_episodes(conn)),
                # Before the imports by ID, which go past Radarr's and Sonarr's own checks.
                ("queue guard", lambda: queue_guard.check(conn, sys.modules[__name__])),
                ("blocked imports", lambda: resolve_all_blocked_imports()),
                ("database cleanup", lambda: cleanup_stale_db_entries(conn))):
            try:
                step()
            except Exception as e:
                log.error(f"Error during automation run, step '{name}': {e}", exc_info=True)
                failed.append(name)
    finally:
        conn.close()

    if failed:
        log.warning(f"Media Automation run complete, failed steps: {', '.join(failed)}")
    else:
        log.info("Media Automation run complete")


def run_catchup():
    """One-time catch-up for existing series."""
    log.info("Running one-time catch-up for existing series...")
    conn = init_db()
    try:
        if not check_db_writable(conn):
            return
        process_existing_series(conn)
    except Exception as e:
        log.error(f"Error during catch-up: {e}", exc_info=True)
    finally:
        conn.close()


def run_webhook(series_id):
    """Process a single series triggered by webhook."""
    conn = init_db()
    try:
        if not check_db_writable(conn):
            return
        process_single_series(conn, series_id)
    except Exception as e:
        log.error(f"Error during webhook processing: {e}", exc_info=True)
    finally:
        conn.close()


def run_playback():
    """Check active Jellyfin playback once, and go on with the seasons that are being fetched."""
    conn = init_db()
    try:
        if not check_db_writable(conn):
            return
        check_active_playback(conn)
        season_starts.drive(conn, sys.modules[__name__])
        force_queue.enforce(conn, sys.modules[__name__])
    except Exception as e:
        log.error(f"Error during playback check: {e}", exc_info=True)
    finally:
        conn.close()


def run_reprocess(series_id):
    """Clear a series from the DB and reprocess it."""
    conn = init_db()
    try:
        # Look up the series in Sonarr
        try:
            series = sonarr_get(f"/series/{series_id}")
        except Exception as e:
            log.error(f"Series {series_id} not found in Sonarr: {e}")
            return

        title = series.get("title", str(series_id))
        log.info(f"Reprocessing: {title} (ID: {series_id})")

        # Clear from DB. Not in a dry run: the next real poll would take the seasons
        # for locked, switch every episode on again and search for them.
        if DRY_RUN:
            seasons = conn.execute("SELECT COUNT(*) FROM unlocked_seasons WHERE sonarr_id = ?",
                                   (series_id,)).fetchone()[0]
            log.info(f"  [DRY RUN] Would delete the DB entries for {title}: "
                     f"its setup and {seasons} unlocked seasons")
        else:
            with conn:
                c = conn.cursor()
                c.execute("DELETE FROM processed_series WHERE sonarr_id = ?", (series_id,))
                for table in ("unlocked_seasons", "priority_boosts", "episode_boosts"):
                    c.execute(f"DELETE FROM {table} WHERE sonarr_id = ?", (series_id,))
                season_starts.forget(conn, series_id)
                season_starts.begin_again(conn, series_id)
            log.info(f"  Cleared DB entries for {title}")

        # Reprocess
        process_new_series(conn, series)

    except Exception as e:
        log.error(f"Error during reprocess: {e}", exc_info=True)
    finally:
        conn.close()


def print_usage():
    """Print CLI usage."""
    print("Usage: media_automation.py [command] [args]")
    print()
    print("Commands:")
    print("  (none)              Run full polling cycle")
    print("  catchup             One-time catch-up for existing series")
    print("  webhook <id>        Process a single series by Sonarr ID (webhook mode)")
    print("  reprocess <id>      Clear DB and reprocess a series by Sonarr ID")
    print("  playback            Check active playback once and go on with the seasons being fetched")
    print("  list                List all processed series in the DB")
    print()
    print("Add --dry-run to log what a run would do without changing Sonarr, Radarr, Jellyfin or SABnzbd")


def run_list():
    """List all processed series in the DB."""
    conn = init_db()
    try:
        c = conn.cursor()
        c.execute("SELECT sonarr_id, title, processed_at FROM processed_series ORDER BY processed_at DESC")
        rows = c.fetchall()
        if not rows:
            print("No processed series in database")
            return
        print(f"{'ID':>5}  {'Title':<40}  {'Processed At'}")
        print("-" * 75)
        for sid, title, processed_at in rows:
            print(f"{sid:>5}  {title:<40}  {processed_at}")

        c.execute("SELECT COUNT(*) FROM unlocked_seasons")
        unlock_count = c.fetchone()[0]
        print(f"\nTotal: {len(rows)} series, {unlock_count} unlocked seasons")

        for heading, seasons in (("Waiting for the first play", season_starts.waiting(conn)),
                                 ("Being fetched", season_starts.fetching(conn))):
            if seasons:
                print(f"\n{heading}: {len(seasons)} seasons")
            for (sid, season), row in sorted(seasons.items()):
                print(f"{sid:>5}  {row['title'] or '':<40}  Season {season}")
    finally:
        conn.close()


if __name__ == "__main__":
    import sys

    # Created files (DB, WAL) must not be world-readable, also when this script is
    # run directly via `docker exec` rather than under the scheduler (S25).
    os.umask(0o007)

    # --dry-run already did its work in overlay.apply(); it is not a command.
    sys.argv = [arg for arg in sys.argv if arg != "--dry-run"]

    if len(sys.argv) > 1:
        if sys.argv[1] == "catchup":
            run_catchup()
        elif sys.argv[1] == "webhook" and len(sys.argv) > 2:
            try:
                run_webhook(int(sys.argv[2]))
            except ValueError:
                log.error(f"Invalid series ID: {sys.argv[2]}")
                sys.exit(1)
        elif sys.argv[1] == "reprocess" and len(sys.argv) > 2:
            try:
                run_reprocess(int(sys.argv[2]))
            except ValueError:
                log.error(f"Invalid series ID: {sys.argv[2]}")
                sys.exit(1)
        elif sys.argv[1] == "playback":
            run_playback()
        elif sys.argv[1] == "list":
            run_list()
        elif sys.argv[1] in ("help", "--help", "-h"):
            print_usage()
        else:
            run_once()
    else:
        run_once()
