"""Trakt connection status and device-code sign-in for the web GUI.

The GUI equivalent of `trakt_discovery.py status` / `auth`: report whether the
stored Trakt token is usable, and run Trakt's device-code flow (show a short
code, the user approves it on trakt.tv, we collect and store the tokens).

Never imports trakt_discovery: that module freezes TRAKT_CLIENT_ID at import
time, while this must use whatever is saved right now (a first-time setup saves
the client ID in the GUI and connects straight away, with no restart). Address,
headers and the stored row come from trakt_client, which discovery uses too.
Nothing here renews the sign-in.
"""

import logging
import sqlite3
import threading
import time
from datetime import timedelta

import requests

import db
import trakt_client

log = logging.getLogger("webui")

HTTP_TIMEOUT = 20
VERIFY_CACHE_SECONDS = 120

FIREWALL = "Trakt's firewall refused the request. Try again in a few minutes."
CHECK_APP = f"Check it against your app at {trakt_client.APPS_PAGE}, save, and try again."

_lock = threading.Lock()
_flow = {"pending": None, "result": None}   # the one sign-in in progress, if any
_verify_cache = {"token": None, "at": 0.0, "ok": None}


def _connect():
    conn = sqlite3.connect(db.path(), timeout=30.0)
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def load_tokens():
    """The stored token row as a dict, or None. Never raises."""
    try:
        conn = _connect()
        try:
            return trakt_client.load_tokens(conn)
        finally:
            conn.close()
    except sqlite3.Error:
        return None


def _used_up(tokens):
    """True if Trakt has said that this sign-in can't be renewed any more."""
    try:
        conn = _connect()
        try:
            return trakt_client.is_dead(conn, tokens)
        finally:
            conn.close()
    except sqlite3.Error:
        return False


def save_tokens(token_data):
    conn = db.connect()
    try:
        trakt_client.save_sign_in(conn, token_data)
    finally:
        conn.close()


def _verify(access_token):
    """Ask Trakt whether it still accepts the token. True / False / None
    (None = couldn't tell, e.g. Trakt unreachable). Cached briefly so opening
    the page repeatedly doesn't hammer Trakt."""
    now = time.time()
    with _lock:
        if (_verify_cache["token"] == access_token
                and now - _verify_cache["at"] < VERIFY_CACHE_SECONDS):
            return _verify_cache["ok"]
    try:
        resp = requests.get(f"{trakt_client.API_URL}/users/settings", timeout=HTTP_TIMEOUT,
                            headers=trakt_client.headers(access_token))
        # A 403 without JSON comes from Trakt's firewall and says nothing about the token.
        refused = resp.status_code == 401 or (resp.status_code == 403 and trakt_client.json_body(resp) is not None)
        ok = True if resp.status_code == 200 else False if refused else None
    except requests.exceptions.RequestException:
        ok = None
    with _lock:
        _verify_cache.update(token=access_token, at=now, ok=ok)
    return ok


def status():
    """What the Trakt panel shows. `state` is one of:
    unconfigured | disconnected | expired | rejected | connected."""
    out = {"configured": bool(trakt_client.client_id()), "state": "disconnected",
           "expires_at": None, "days_left": None, "needs_reconnect": False, "pending": None, "result": None}

    with _lock:
        pending = _flow["pending"]
        if pending:
            out["pending"] = {
                "user_code": pending["user_code"],
                "verification_url": pending["verification_url"],
                "seconds_left": max(0, int(pending["deadline"] - time.time())),
            }
        out["result"] = _flow["result"]

    if not out["configured"]:
        out["state"] = "unconfigured"
        return out
    tokens = load_tokens()
    if not tokens:
        return out
    remaining = trakt_client.time_left(tokens)
    out["expires_at"] = tokens["expires_at"]
    if remaining <= timedelta(0):
        out["state"] = "expired"
        return out
    out["days_left"] = remaining.days
    out["needs_reconnect"] = _used_up(tokens)
    out["state"] = "rejected" if _verify(tokens["access_token"]) is False else "connected"
    return out


def start():
    """Begin a device-code sign-in. Returns (ok, message). The code itself is
    read back through status()."""
    if not trakt_client.client_id():
        return False, "Save your Trakt client ID first."
    with _lock:
        pending = _flow["pending"]
        if pending and pending["deadline"] > time.time():
            return True, "A sign-in is already waiting for approval."
    try:
        resp = trakt_client.auth_post("/oauth/device/code", {}, timeout=HTTP_TIMEOUT)
    except requests.exceptions.RequestException as e:
        log.error("Trakt sign-in: could not reach Trakt: %s", type(e).__name__)
        return False, "Couldn't reach Trakt. Check the server's internet connection and try again."
    if resp.status_code == 403 and trakt_client.json_body(resp) is None:
        return False, FIREWALL
    if resp.status_code in (400, 401, 403, 404):
        return False, f"Trakt didn't recognise the client ID. {CHECK_APP}"
    try:
        resp.raise_for_status()
        data = resp.json()
        pending = {
            "device_code": data["device_code"],
            "user_code": data["user_code"],
            "verification_url": data["verification_url"],
            "interval": max(1, int(data.get("interval", 5))),
            "deadline": time.time() + int(data["expires_in"]),
        }
    except (requests.exceptions.RequestException, ValueError, KeyError, TypeError):
        return False, f"Trakt returned an unexpected answer (HTTP {resp.status_code}). Try again in a minute."
    with _lock:
        _flow["pending"] = pending
        _flow["result"] = None
    threading.Thread(target=_poll, args=(pending,), daemon=True, name="trakt-signin").start()
    log.info("Trakt sign-in started from the web GUI")
    return True, "Waiting for approval."


def cancel():
    with _lock:
        _flow["pending"] = None
        _flow["result"] = None


def _finish(pending, ok, message):
    with _lock:
        if _flow["pending"] is not pending:
            return  # cancelled or superseded: stay silent
        _flow["pending"] = None
        _flow["result"] = {"ok": ok, "message": message}
        _verify_cache.update(token=None, at=0.0, ok=None)
    (log.info if ok else log.warning)("Trakt sign-in: %s", message)


def _poll(pending):
    """Wait for the user to approve the code on trakt.tv, then store the tokens.
    Status codes are Trakt's documented device-flow answers."""
    interval = pending["interval"]
    while time.time() < pending["deadline"]:
        time.sleep(interval)
        with _lock:
            if _flow["pending"] is not pending:
                return
        try:
            resp = trakt_client.auth_post("/oauth/device/token", {"code": pending["device_code"]},
                                          timeout=HTTP_TIMEOUT)
        except requests.exceptions.RequestException:
            continue  # transient network trouble: keep waiting
        code = resp.status_code
        if code == 200:
            try:
                save_tokens(resp.json())
            except (sqlite3.Error, OSError, ValueError, KeyError, TypeError) as e:
                _finish(pending, False, f"Trakt approved the code but the token couldn't be saved "
                                        f"({type(e).__name__}). Check the data folder is writable, then connect again.")
                return
            _finish(pending, True, "Connected to Trakt.")
            return
        if code == 400:
            continue  # not approved yet
        if code == 429:
            interval += 1
            continue
        if code == 418:
            _finish(pending, False, "The request was denied on trakt.tv.")
            return
        if code in (404, 409, 410):
            _finish(pending, False, "That code is no longer valid. Start again to get a new one.")
            return
        if code == 403 and trakt_client.json_body(resp) is None:
            _finish(pending, False, FIREWALL)
            return
        if code in (401, 403):
            _finish(pending, False, f"Trakt rejected the client secret, or your app needs one. {CHECK_APP}")
            return
    _finish(pending, False, "The code expired before it was approved. Start again to get a new one.")
