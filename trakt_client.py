"""The Trakt sign-in: addresses, headers, stored tokens and their renewal.

Sign-in calls go to auth.trakt.tv, data calls to api.trakt.tv. Client ID and
secret are read from the environment at each call, so a value saved on the
settings page counts at once; the scheduler process may import this module.

A renewal token works ONCE. renew() is the only place that spends one: one
process at a time, never without a database that can be written, never cut off
by a stop between Trakt's answer and the save, and never twice in a row when
the outcome is unknown.
"""

import contextlib
import hashlib
import logging
import os
import re
import signal
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone

import requests

import alerts
import db
from security_utils import clamp_retry_after, redact, safe_log
from version import VERSION

log = logging.getLogger("trakt")

API_URL = "https://api.trakt.tv"
AUTH_URL = "https://auth.trakt.tv"
REDIRECT_URI = "urn:ietf:wg:oauth:2.0:oob"  # still required by Trakt for a renewal
USER_AGENT = f"cascade-media/{VERSION}"
APPS_PAGE = "https://developer.trakt.tv/apps"

RECONNECT = ("press Reconnect on the settings page of Cascade Media, under Trakt discovery. Without that page, run:\n"
             "  docker exec cascade-media python -u /app/trakt_discovery.py auth")
CONNECT = RECONNECT.replace("Reconnect", "Connect Trakt")  # the button of a page without a sign-in

# Trakt's access tokens last 7 days. With one search per night, 3 days give
# three tries before the sign-in ends.
RENEW_BEFORE = timedelta(days=3)
LOCK = "trakt-renew"
STATE = "trakt:auth"     # app_state: how the last renewal of the stored token went
ALERT = "trakt-auth"
ENDED = "trakt-auth-ended"  # its own key: a milder alert of the last days must not keep this one quiet
HOUR = 3600
# "rejected" is less than a day, so that the next nightly search is not a few
# seconds too early.
WAIT = {"offline": HOUR, "refused": HOUR, "slow_down": HOUR // 4, "rejected": 20 * HOUR, "unknown": 6 * HOUR}
# Connect, then wait for the answer. With the save it should fit into the 25 s
# that scheduler.main() waits for a renewal when the container is stopped. Not a
# hard limit: requests counts per address and per piece of the answer.
RENEW_TIMEOUT = (5, 15)

# Must stay identical to the table trakt_discovery.init_db() creates. Created
# here too so a brand-new install can connect before discovery has ever run.
TOKENS_TABLE = """
    CREATE TABLE IF NOT EXISTS trakt_tokens (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        access_token TEXT NOT NULL,
        refresh_token TEXT NOT NULL,
        expires_at TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
"""


# ============================================================
# REQUESTS
# ============================================================
def client_id():
    return os.environ.get("TRAKT_CLIENT_ID", "").strip()


def _client_secret():
    return os.environ.get("TRAKT_CLIENT_SECRET", "").strip()


def headers(token=None):
    out = {"Content-Type": "application/json", "User-Agent": USER_AGENT,
           "trakt-api-version": "2", "trakt-api-key": client_id()}
    if token:
        out["Authorization"] = f"Bearer {token}"
    return out


def auth_post(path, body, timeout=30):
    """POST to the sign-in address. The secret is sent only if there is one
    (newer Trakt apps have none) and never to ask for a code, which needs none. Redirects are not followed, because the body
    holds the secret and the renewal token."""
    data = {"client_id": client_id(), **body}
    if _client_secret() and path != "/oauth/device/code":
        data["client_secret"] = _client_secret()
    return requests.post(f"{AUTH_URL}{path}", json=data, headers=headers(), timeout=timeout, allow_redirects=False)


def json_body(resp):
    """The JSON object in an answer, or None. A firewall in front of Trakt
    answers with a web page instead."""
    try:
        data = resp.json()
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def explain(resp):
    """(kind, text) for an answer of the sign-in address that is not a success.
    `kind` is a key of WAIT or "dead"; `text` holds Trakt's own reason and never
    a token."""
    status, data = resp.status_code, json_body(resp)
    text = f"HTTP {status}"
    # Trakt's own words, without anything long enough to be a token.
    words = [re.sub(r"[\w.~+/=-]{20,}", "(hidden)", safe_log(redact(data[key])))
             for key in ("error", "error_description") if data and data.get(key)]
    if words:
        text = f"{': '.join(words)} ({text})"
    if status == 429:
        return "slow_down", f"Trakt asks to wait ({text})"
    if status == 403 and data is None:
        return "refused", f"Trakt's firewall refused the request ({text})"
    if 300 <= status < 400 or status in (404, 405) or (status in (400, 401) and data is None):
        return "refused", f"Trakt did not take the request ({text})"
    if status in (400, 401, 403) and data.get("error") == "invalid_grant":
        return "dead", text  # Trakt has used both 400 and 401 for this
    if status in (400, 401, 403):
        return "rejected", text
    return "unknown", f"unexpected answer ({text})"


def _explain_error(e):
    """(kind, text) for a request without an answer. Only what certainly failed
    before anything was sent counts as offline."""
    reason = getattr(e.args[0], "reason", None) if e.args else None
    if isinstance(e, requests.exceptions.SSLError):
        # Encryption can also break after sending, and the wording depends on
        # the OpenSSL version. Only a refused certificate is clear.
        before_sending = "certificate verify failed" in str(e).lower().replace("_", " ")
    else:
        before_sending = isinstance(e, (requests.exceptions.ConnectTimeout, requests.exceptions.ProxyError)) \
            or isinstance(reason, requests.packages.urllib3.exceptions.NewConnectionError)
    if before_sending:
        return "offline", f"no connection to Trakt ({type(e).__name__})"
    return "unknown", f"the connection broke before Trakt's answer arrived ({type(e).__name__})"


# ============================================================
# STORED TOKENS
# ============================================================
def load_tokens(conn):
    """The stored sign-in as a dict, or None if there is none."""
    try:
        row = conn.execute("SELECT access_token, refresh_token, expires_at FROM trakt_tokens WHERE id = 1").fetchone()
    except sqlite3.OperationalError as e:
        if "no such table" in str(e):
            return None  # never connected
        raise
    return {"access_token": row[0], "refresh_token": row[1], "expires_at": row[2]} if row else None


def save_tokens(conn, token_data):
    """Store new tokens. Raises if they could not be stored, else returns when
    they end. For the tokens of a new sign-in use save_sign_in()."""
    now = datetime.now(timezone.utc)
    try:
        expires_at = (now + timedelta(seconds=int(token_data.get("expires_in") or 24 * HOUR))).isoformat()
    except (TypeError, ValueError, OverflowError):
        # Good tokens must not be lost over an odd number: the next night renews again.
        expires_at = (now + timedelta(hours=24)).isoformat()
    row = (token_data["access_token"], token_data["refresh_token"], expires_at, now.isoformat())
    with conn:
        conn.execute(TOKENS_TABLE)
        conn.execute("INSERT OR REPLACE INTO trakt_tokens (id, access_token, refresh_token, expires_at, created_at) "
                     "VALUES (1, ?, ?, ?, ?)", row)
    # The tokens are safe. Nothing below may look like a failed save: a note
    # that stays behind belongs to the old token and is ignored.
    try:
        db.del_state(conn, STATE)
    except Exception as e:
        log.warning(f"Could not clear the note about the old Trakt sign-in: {type(e).__name__}")
    return expires_at


def _all_well(conn):
    """Every trouble with the old sign-in is over: say so once, if one was told.
    Sends mail, so never call it while a lock or a signal is held."""
    try:
        ended = alerts.resolve(conn, ENDED)
        text = "Trakt is connected again", "The Trakt sign-in of Cascade Media works again."
        if not alerts.resolve(conn, ALERT, *text) and ended:
            alerts.deliver(*text)
    except Exception as e:
        log.warning(f"Could not clear the alerts about the old Trakt sign-in: {type(e).__name__}")


def save_sign_in(conn, token_data):
    """Store the tokens of a new sign-in. Waits for a running renewal, which
    would overwrite them otherwise. Stores them even if that takes longer than
    any renewal should: the code the user approved can't be used again."""
    try:
        with db.lock(LOCK, wait=70):
            save_tokens(conn, token_data)
    except OSError as e:  # the lock file belongs to somebody else
        log.warning(f"Saving the Trakt sign-in without its lock: {type(e).__name__}: {e.filename}")
        save_tokens(conn, token_data)
    _all_well(conn)


def time_left(tokens):
    """How long the access token still works; zero if the stored time is unreadable."""
    try:
        end = datetime.fromisoformat(tokens["expires_at"])
    except ValueError:
        return timedelta(0)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    return end - datetime.now(timezone.utc)


# ============================================================
# RENEWAL
# ============================================================
# A stop, Ctrl-C, or a closed terminal around `docker exec`.
HELD_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)


@contextlib.contextmanager
def _signals_held():
    """Hold back signals that would end the process; they arrive afterwards.

    Works in the main thread only, which is where discovery renews. In another
    thread the kernel would hand the signal to the main thread anyway, so there
    only the lock protects (against a second renewal, not against a stop).
    """
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    before = signal.pthread_sigmask(signal.SIG_BLOCK, ())
    try:
        # Inside the try: this call can raise with the signals already blocked,
        # when a Ctrl-C arrived just before it.
        signal.pthread_sigmask(signal.SIG_BLOCK, HELD_SIGNALS)
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, before)


def _fingerprint(tokens):
    return hashlib.sha256(tokens["refresh_token"].encode()).hexdigest()[:12]


def _state(conn, tokens):
    """What is known about the last renewal of this very token, or {}."""
    try:
        state = db.get_state(conn, STATE)
    except sqlite3.Error:
        return {}  # _note() finds out before anything is sent
    return state if isinstance(state, dict) and state.get("token") == _fingerprint(tokens) else {}


def is_dead(conn, tokens):
    """True if Trakt will not renew this sign-in any more. Only reads."""
    return bool(_state(conn, tokens).get("dead"))


def _note(conn, tokens, kind, text="", wait=None):
    """Remember how the renewal went. The token itself is never written here."""
    until = None if kind == "dead" else db.iso(
        datetime.now(timezone.utc) + timedelta(seconds=WAIT["unknown"] if wait is None else wait))
    db.set_state(conn, STATE, {"token": _fingerprint(tokens), "kind": kind, "reason": text,
                               "dead": kind == "dead", "next_attempt": until})


def _must_wait(state, force):
    if state.get("dead"):
        return True
    now, until = datetime.now(timezone.utc), state.get("next_attempt")
    # Nothing waits longer than a day; a later time was written while the clock was wrong.
    return bool(not force and until and db.iso(now) < until <= db.iso(now + timedelta(days=1, minutes=1)))


def _hide(text, *secrets):
    for secret in secrets:
        if secret:
            text = text.replace(secret, "(hidden)")
    return text


def _renew_once(conn, tokens):
    """Spend the renewal token. Only while holding the lock. Returns (kind, text);
    kind is "renewed", "unsaved", "no_database", or what explain() says."""
    try:
        # Also the proof that the database can be written. If the process is
        # killed after sending, this note stops the next one from sending the
        # same token again at once.
        db.ensure_schema(conn)
        if conn.in_transaction:
            conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        _note(conn, tokens, "sending")  # commits
    except sqlite3.Error as e:
        return "no_database", str(redact(e))

    body = {"refresh_token": tokens["refresh_token"], "redirect_uri": REDIRECT_URI, "grant_type": "refresh_token"}
    wait = None
    with _signals_held():
        try:
            resp = auth_post("/oauth/token", body, timeout=RENEW_TIMEOUT)
        except Exception as e:  # an unexpected one must not skip the note either
            kind, text = _explain_error(e)
        else:
            data = json_body(resp) if 200 <= resp.status_code < 300 else None
            if data and data.get("access_token") and data.get("refresh_token"):
                kind, text = _save_renewed(conn, data)
                if kind == "unsaved":  # the old token is spent all the same: don't send it again
                    with contextlib.suppress(sqlite3.Error):
                        _note(conn, tokens, "dead", "the renewed sign-in could not be saved")
                return kind, text
            kind, text = explain(resp)
            text = _hide(text, tokens["refresh_token"], tokens["access_token"], _client_secret())
            if kind == "slow_down":
                wait = clamp_retry_after(resp.headers.get("Retry-After"), WAIT[kind], HOUR)[0]
        try:
            _note(conn, tokens, kind, text, wait or WAIT.get(kind))
        except sqlite3.Error as e:
            log.warning(f"Could not note how the Trakt renewal went: {e}")  # "sending" stays: 6 hours
    return kind, text


def _save_renewed(conn, data):
    """The old renewal token is spent now, so try hard to keep the new one."""
    for pause in (1, 3, None):
        try:
            expires_at = save_tokens(conn, data)
            break
        except Exception as e:
            problem = _hide(f"{type(e).__name__}: {redact(e)}", data["access_token"], data["refresh_token"])
            log.error(f"The renewed Trakt sign-in could not be saved: {problem}")
            if pause is None:
                return "unsaved", problem
            time.sleep(pause)
    log.info(f"Trakt sign-in renewed through {AUTH_URL.split('//')[1]}, valid until {str(expires_at)[:10]}")
    return "renewed", ""


def _alert(conn, tokens, kind, text, first=True, key=ALERT):
    """Tell the user, for the kinds that need telling. alerts.notify() keeps a
    fault that comes back every night from mailing every night."""
    works = (f"The search for new titles still works until {tokens['expires_at'][:10]}."
             if time_left(tokens) > timedelta(0) else "Until then no new titles are requested.")
    if kind == "dead":
        subject, message = "Trakt needs a new sign-in", (
            f"Trakt no longer accepts the saved sign-in: {text}.\n{works} To connect again, {RECONNECT}")
    elif kind == "unsaved":
        subject, message = "Token persistence failure", (
            f"Trakt renewed the sign-in, but it could not be saved: {text}.\n"
            "The data folder and media_automation.db in it must belong to user 99, group 100, and the disk must not "
            f"be full. {works} When that is fixed, {RECONNECT}")
    elif kind == "no_database":
        subject, message = "The Trakt sign-in was not renewed", (
            f"The database cannot be written ({text}), so Trakt was not asked: a renewal that is not saved is lost.\n"
            "The data folder and media_automation.db in it must belong to user 99, group 100. "
            f"{works} After the repair the sign-in renews itself.")
    elif kind == "refused":
        subject, message = "The Trakt sign-in could not be renewed", (
            f"{text}\nNothing is lost and it is tried again. {works} If this message comes again, {RECONNECT}")
    elif kind == "rejected":
        subject, message = "Trakt refuses to renew the sign-in", (
            f"Trakt's reason: {text}.\nCompare the client ID and the client secret on the settings page with your "
            f"app at {APPS_PAGE}. The next nightly search tries again. {works} If this message comes again, {RECONNECT}")
    else:
        return
    if first and kind in ("dead", "unsaved"):
        # Now the user has to act: a milder alert of the last days must not keep this one quiet.
        alerts.resolve(conn, ALERT)
    alerts.notify(conn, key, subject, message)


def renew(conn, force=False):
    """Renew the sign-in if it is due and allowed. The one place that renews.

    Returns the access token to use now: the new one, or the stored one if
    nothing was sent or it did not work; None without a sign-in. `force` renews
    before it is due and does not wait for the next attempt; a token that Trakt
    declared dead is never sent again. DRY_RUN does not stop a renewal, or the
    sign-in would run out.
    """
    tokens = load_tokens(conn)
    if tokens is None:
        return None
    state = _state(conn, tokens)
    # "sending": another process is at it, or was killed. The lock tells which.
    if state.get("kind") != "sending" and _must_wait(state, force):
        if state.get("dead"):  # again, in case the process ended before the alert was out
            _alert(conn, tokens, "dead", state.get("reason"), first=False)
        return tokens["access_token"]

    try:
        with db.lock(LOCK, wait=40) as mine:
            before, tokens = tokens, load_tokens(conn)
            if tokens is None:
                return None
            done = (tokens["refresh_token"] != before["refresh_token"] if force
                    else time_left(tokens) > RENEW_BEFORE)
            if not mine or done or _must_wait(_state(conn, tokens), force):
                return tokens["access_token"]
            kind, text = _renew_once(conn, tokens)
    except OSError as e:  # the lock file; everything inside handles its own
        kind, text = "no_database", f"{e.strerror}: {e.filename}"

    # From here on no lock is held and no signal: a slow mail server blocks nobody.
    if kind == "renewed":
        _all_well(conn)
        return (load_tokens(conn) or tokens)["access_token"]
    log.error(f"The Trakt sign-in was not renewed: {text}")
    if time_left(tokens) > timedelta(0) or kind in ("dead", "unsaved"):
        _alert(conn, tokens, kind, text)
    elif kind == "no_database":  # instead of "has ended": connecting again would not help
        _alert(conn, tokens, kind, text, key=ENDED)
    # The other kinds: get_token() says that the sign-in has ended, and why.
    return tokens["access_token"]


def get_token(conn):
    """A usable access token, or None (the user has been told why)."""
    tokens = load_tokens(conn)
    if tokens is None:
        log.error("Trakt is not connected")
        alerts.notify(conn, ALERT, "Trakt is not connected",
                      f"There is no Trakt sign-in, so no new titles are requested. To connect, {CONNECT}")
        return None
    if time_left(tokens) > RENEW_BEFORE:
        _all_well(conn)  # a stop right after the renewal may have cut the all-clear off
        return tokens["access_token"]
    token, tokens = renew(conn), load_tokens(conn)
    if tokens and time_left(tokens) > timedelta(0):
        return token
    state = _state(conn, tokens) if tokens else {}
    reason = state.get("reason")
    log.error("The Trakt sign-in has ended")
    # Whoever was already asked to connect again needs no second message.
    alerts.notify(conn, ALERT if state.get("dead") else ENDED, "The Trakt sign-in has ended",
                  "It could not be renewed, so no new titles are requested." +
                  (f" Reason: {reason}." if reason else "") + f"\nTo connect again, {RECONNECT}")
    return None
