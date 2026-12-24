"""Who is who: Jellyfin accounts, the person behind the Trakt account, Seerr numbers.

Everything is cached for ten minutes. None means "could not be read", which is
never the same as "nobody".

`api` is the module media_automation, handed in so that this file stays small.
"""

import logging
import re
import time

import settings
from security_utils import redact

log = logging.getLogger("people")

CACHE_SECONDS = 10 * 60
SEERR_PAGE, SEERR_MAX_PAGES = 100, 50

_cache = {}   # name -> (monotonic time it ends, value); a failed read is not kept
_warned = {}  # text -> monotonic time last logged


def reset_state():
    """Forget the cache (tests)."""
    _cache.clear()
    _warned.clear()


def _warn(text):
    """Once per CACHE_SECONDS: the callers come by every few seconds."""
    now = time.monotonic()
    if text not in _warned or now - _warned[text] >= CACHE_SECONDS:
        _warned[text] = now
        log.warning(text)


def _cached(name, what, read):
    """read(), kept for ten minutes. None if it failed, for whatever reason; a
    time limit that is used up shows itself again at the caller's next request."""
    known = _cache.get(name)
    if known and time.monotonic() < known[0]:
        return known[1]
    try:
        value = read()
    except Exception as e:
        _warn(f"{what} could not be read: {redact(e)}")
        return None
    _cache[name] = (time.monotonic() + CACHE_SECONDS, value)
    return value


def norm(user_id):
    """A Jellyfin user id the way we store it: lower case, no dashes."""
    return str(user_id or "").strip().replace("-", "").lower()


def _accounts(api, session):
    """{id: name} of every Jellyfin account."""
    users = api.jellyfin_get("/Users", session=session)
    if not isinstance(users, list) or not users:
        raise ValueError("no usable answer")
    return {norm(user["Id"]): str(user.get("Name") or "") for user in users}


def owner(api, session=None):
    """(ok, id): the Jellyfin id behind AI_PROFILE_JELLYFIN_USER (a name or an id).
    (True, None) if the setting is empty, (False, None) if it could not be resolved."""
    wanted = settings.value("AI_PROFILE_JELLYFIN_USER").strip()
    if not wanted:
        return True, None
    accounts = _cached("accounts", "The accounts of Jellyfin", lambda: _accounts(api, session))
    if accounts is None:
        return False, None
    if norm(wanted) in accounts:
        return True, norm(wanted)
    for user_id, name in accounts.items():
        if name.casefold() == wanted.casefold():
            return True, user_id
    _warn("AI_PROFILE_JELLYFIN_USER (Whose Trakt account this is) is neither the name nor the ID of a "
          "Jellyfin account")
    return False, None


def _seerr_people(api):
    """{jellyfin id: Seerr number} from every page of Seerr's user list."""
    people, read, total = {}, 0, None
    for _ in range(SEERR_MAX_PAGES):
        data = api.seerr_get("/user", params={"take": SEERR_PAGE, "skip": read})
        users = data.get("results") if isinstance(data, dict) else None
        if not isinstance(users, list):
            raise ValueError("no usable answer")
        total = (data.get("pageInfo") or {}).get("results")
        read += len(users)
        for user in users:
            if user.get("jellyfinUserId"):  # accounts of Seerr's own have none
                people[norm(user["jellyfinUserId"])] = int(user["id"])
        if not users or (isinstance(total, int) and read >= total):
            break
    else:
        raise ValueError(f"the list did not end after {SEERR_MAX_PAGES} pages")
    if isinstance(total, int) and read < total:
        raise ValueError(f"{total} users announced, {read} sent")
    return people


def seerr_numbers(api, session=None):
    """{"container": number, "people": {jellyfin id: number}} from Seerr, or None.

    The container's number is SEERR_USER_ID, or the owner of the API key when
    that is 0 or empty."""
    if not (api.SEERR_URL and api.SEERR_API_KEY) or settings.problem("SEERR_USER_ID"):
        return None
    people = _cached("seerr-people", "The users of Seerr", lambda: _seerr_people(api))
    if people is None:
        return None
    number = settings.value("SEERR_USER_ID") or _cached(
        "seerr-me", "The owner of Seerr's API key", lambda: int(api.seerr_get("/auth/me")["id"]))
    return {"container": number, "people": dict(people)} if number else None


def tag_number(label):
    """The Seerr number a request tag starts with ('3-name', '3 - name'), or None."""
    match = re.match(r"\s*([0-9]+)\s*-", str(label or ""))
    return int(match.group(1)) if match else None
