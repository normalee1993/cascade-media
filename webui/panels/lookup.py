"""Names for the fields that would otherwise want an ID or an exact spelling.

Asks with the settings as they are saved now, so the lists work right after the
first setup, before a restart. Good answers are kept for a minute.
"""

import logging
import threading
import time

import requests

import media_automation as ma
import settings
from security_utils import jellyfin_auth_headers

log = logging.getLogger("webui")

CACHE_SECONDS = 60
PATIENCE = 8  # seconds for the whole answer, so a slow service can't pile up requests

_lock = threading.Lock()
_cache = {}  # name -> (monotonic time it ends, what was asked, items)


def forget():
    """Tests."""
    with _lock:
        _cache.clear()


def _ask(url, headers):
    with ma.call_policy(PATIENCE, timeout=PATIENCE / 2):
        return ma._api_request_with_retry(requests.get, url, headers)


def _people(url, key):
    users = _ask(f"{url}/Users", jellyfin_auth_headers(key))
    items = [{"value": str(user["Id"]), "label": str(user.get("Name") or user["Id"])} for user in users]
    return sorted(items, key=lambda item: item["label"].casefold())


def _profiles(url, key):
    names = {str(profile["name"]) for profile in _ask(f"{url}/api/v3/qualityprofile", {"X-Api-Key": key})}
    return [{"value": name, "label": name} for name in sorted(names, key=str.casefold)]


def _lookup(name, service, prefix, read):
    asked = (settings.value(f"{prefix}_URL").rstrip("/"), settings.value(f"{prefix}_API_KEY"))
    if not all(asked):
        return 502, {"error": f"{service} is not set up yet. Fill in its URL and key under Connections."}
    with _lock:
        known = _cache.get(name)
    if known and time.monotonic() < known[0] and known[1] == asked:
        return 200, {"items": known[2]}
    try:
        items = read(*asked)
        if not items:
            raise ValueError("an empty list")
    except Exception as e:  # not reachable, refused, or an answer that is no list
        log.warning("Web GUI: could not read the names from %s: %s", service, type(e).__name__)
        return 502, {"error": f"{service} didn't answer. Check it under Connections."}
    with _lock:
        _cache[name] = (time.monotonic() + CACHE_SECONDS, asked, items)
    return 200, {"items": items}


GET = {
    "/api/lookup/people": lambda req: _lookup("people", "Jellyfin", "JELLYFIN", _people),
    "/api/lookup/profiles": lambda req: _lookup("profiles", "Radarr", "RADARR", _profiles),
}
POST = {}
