"""Trakt connection status and device-code sign-in for the web GUI.

The GUI equivalent of `trakt_discovery.py status` / `auth`: report whether the
stored Trakt token is usable, and run Trakt's device-code flow (show a short
code, the user approves it on trakt.tv, we collect and store the tokens).

Deliberately standalone rather than importing trakt_discovery: that module
freezes TRAKT_CLIENT_ID/SECRET at import time, while this must use whatever is
saved right now (a first-time setup saves the client ID in the GUI and connects
straight away, with no restart). It writes the same `trakt_tokens` row that
trakt_discovery.save_tokens() writes, so discovery picks the tokens up as-is.
"""

import logging
import os
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone

import requests

log = logging.getLogger("webui")

TRAKT_BASE_URL = "https://api.trakt.tv"
HTTP_TIMEOUT = 20
VERIFY_CACHE_SECONDS = 120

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

_lock = threading.Lock()
_flow = {"pending": None, "result": None}   # the one sign-in in progress, if any
_verify_cache = {"token": None, "at": 0.0, "ok": None}


def _client():
    return (os.environ.get("TRAKT_CLIENT_ID", "").strip(),
            os.environ.get("TRAKT_CLIENT_SECRET", "").strip())


def _db_path():
    return os.environ.get("DB_PATH", "/data/media_automation.db")


def _connect():
    conn = sqlite3.connect(_db_path(), timeout=30.0)
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def load_tokens():
    """The stored token row as a dict, or None. Never raises."""
    try:
        conn = _connect()
        try:
            row = conn.execute(
                "SELECT access_token, expires_at FROM trakt_tokens WHERE id = 1").fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return None  # no DB / no table yet = never connected
    if not row:
        return None
    return {"access_token": row[0], "expires_at": row[1]}


def save_tokens(token_data):
    now = datetime.now(timezone.utc)
    expires_at = (now + timedelta(seconds=int(token_data["expires_in"]))).isoformat()
    os.makedirs(os.path.dirname(_db_path()) or ".", exist_ok=True)
    conn = _connect()
    try:
        conn.execute(TOKENS_TABLE)
        conn.execute(
            "INSERT OR REPLACE INTO trakt_tokens (id, access_token, refresh_token, expires_at, created_at) "
            "VALUES (1, ?, ?, ?, ?)",
            (token_data["access_token"], token_data["refresh_token"], expires_at, now.isoformat()))
        conn.commit()
    finally:
        conn.close()


def _verify(access_token, client_id):
    """Ask Trakt whether it still accepts the token. True / False / None
    (None = couldn't tell, e.g. Trakt unreachable). Cached briefly so opening
    the page repeatedly doesn't hammer Trakt."""
    now = time.time()
    with _lock:
        if (_verify_cache["token"] == access_token
                and now - _verify_cache["at"] < VERIFY_CACHE_SECONDS):
            return _verify_cache["ok"]
    try:
        resp = requests.get(f"{TRAKT_BASE_URL}/users/settings", timeout=HTTP_TIMEOUT, headers={
            "Content-Type": "application/json", "trakt-api-version": "2",
            "trakt-api-key": client_id, "Authorization": f"Bearer {access_token}"})
        ok = True if resp.status_code == 200 else False if resp.status_code in (401, 403) else None
    except requests.exceptions.RequestException:
        ok = None
    with _lock:
        _verify_cache.update(token=access_token, at=now, ok=ok)
    return ok


def status():
    """What the Trakt panel shows. `state` is one of:
    unconfigured | disconnected | expired | rejected | connected."""
    client_id, client_secret = _client()
    out = {"configured": bool(client_id and client_secret), "state": "disconnected",
           "expires_at": None, "days_left": None, "pending": None, "result": None}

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
    try:
        expires_at = datetime.fromisoformat(tokens["expires_at"])
    except ValueError:
        out["state"] = "expired"
        return out
    out["expires_at"] = tokens["expires_at"]
    remaining = expires_at - datetime.now(timezone.utc)
    if remaining.total_seconds() <= 0:
        out["state"] = "expired"
        return out
    out["days_left"] = remaining.days
    out["state"] = "rejected" if _verify(tokens["access_token"], client_id) is False else "connected"
    return out


def start():
    """Begin a device-code sign-in. Returns (ok, message). The code itself is
    read back through status()."""
    client_id, client_secret = _client()
    if not client_id or not client_secret:
        return False, "Save your Trakt client ID and client secret first."
    with _lock:
        pending = _flow["pending"]
        if pending and pending["deadline"] > time.time():
            return True, "A sign-in is already waiting for approval."
    try:
        resp = requests.post(f"{TRAKT_BASE_URL}/oauth/device/code",
                             json={"client_id": client_id}, timeout=HTTP_TIMEOUT)
    except requests.exceptions.RequestException as e:
        log.error("Trakt sign-in: could not reach Trakt: %s", type(e).__name__)
        return False, "Couldn't reach Trakt. Check the server's internet connection and try again."
    if resp.status_code in (400, 401, 403, 404):
        return False, ("Trakt didn't recognise the client ID. Check it against your app at "
                       "trakt.tv/oauth/applications, save, and try again.")
    try:
        resp.raise_for_status()
        data = resp.json()
        pending = {
            "device_code": data["device_code"],
            "user_code": data["user_code"],
            "verification_url": data["verification_url"],
            "interval": max(1, int(data.get("interval", 5))),
            "deadline": time.time() + int(data["expires_in"]),
            "client_id": client_id,
            "client_secret": client_secret,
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
    body = {"code": pending["device_code"], "client_id": pending["client_id"],
            "client_secret": pending["client_secret"]}
    while time.time() < pending["deadline"]:
        time.sleep(interval)
        with _lock:
            if _flow["pending"] is not pending:
                return
        try:
            resp = requests.post(f"{TRAKT_BASE_URL}/oauth/device/token", json=body, timeout=HTTP_TIMEOUT)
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
        if code in (401, 403):
            _finish(pending, False, "Trakt rejected the client secret. Check it against your app at "
                                    "trakt.tv/oauth/applications, save, and try again.")
            return
    _finish(pending, False, "The code expired before it was approved. Start again to get a new one.")
