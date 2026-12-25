"""Alerts that remember across restarts, and the watch for silent stops.

deliver() sends by webhook and email. notify() and resolve() add a memory in
the table app_state, so trouble that comes back every night does not mail every
night and a restart does not repeat a message. tick() looks every 15 minutes for
things that stopped without an error anyone would see.

ALERT_* and SMTP_* are read from the environment when something is sent, so a
change on the settings page counts at once. No text in here ever holds a title
or a person's name.
"""

import json
import logging
import os
import sqlite3
import ssl
import threading
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests

import db
from security_utils import jellyfin_auth_headers, redact, same_host_redirect

log = logging.getLogger("alerts")

MAX_PER_DAY = 6                        # over all keys; the "works again" messages do not count
RETRY_AFTER = timedelta(hours=1)       # when no channel could deliver
DISCOVERY_SILENT = timedelta(hours=26)
GAP = timedelta(hours=1)               # ticks come every 15 minutes
SERVICE_SILENT = timedelta(hours=3)    # longer than a nightly restart of the server
EMPTY_RUNS = 3
PROBE_SECONDS = 5

SENT_KEY = "alerts.sent"               # times of the alerts of the last 24 hours
SINCE_KEY = "alerts.since"             # first tick ever: the clock while no run is recorded yet
TICK_KEY = "alerts.last-tick"          # to see for how long nobody looked
OFF_KEY = "alerts.discovery-off"       # last tick that found the nightly search switched off


# ============================================================
# SENDING
# ============================================================
_CONFIG = {
    "ALERT_WEBHOOK_URL": "", "ALERT_EMAIL_TO": "", "ALERT_EMAIL_FROM": "",
    "ALERT_EMAIL_SUBJECT_PREFIX": "[Cascade Media Alert]",
    "SMTP_HOST": "", "SMTP_PORT": "587", "SMTP_USER": "", "SMTP_PASS": "", "SMTP_USE_TLS": "true",
}


def _config(cfg=None):
    """The channel settings as they are now; `cfg` overrides the environment."""
    out = {key: os.environ.get(key, default) for key, default in _CONFIG.items()}
    out.update(cfg or {})
    try:
        out["SMTP_PORT"] = int(out["SMTP_PORT"])
    except (TypeError, ValueError):
        out["SMTP_PORT"] = int(_CONFIG["SMTP_PORT"])
    out["SMTP_USE_TLS"] = (str(out["SMTP_USE_TLS"]).strip() or _CONFIG["SMTP_USE_TLS"]).lower() == "true"
    return out


def post_webhook(message, cfg=None, logger=None):
    """Post to the alert webhook. None = not set up, otherwise (ok, HTTP status);
    the status is None when there was no answer at all."""
    cfg, logger = _config(cfg), logger or log
    if not cfg["ALERT_WEBHOOK_URL"]:
        return None
    payload = {"content": message, "text": message}
    try:
        resp = requests.post(cfg["ALERT_WEBHOOK_URL"], json=payload, timeout=10)
        status = getattr(resp, "status_code", None)
        ok = status is not None and 200 <= status < 300
        if ok:
            logger.info("Alert webhook sent")
        else:
            logger.warning(f"Alert webhook returned non-2xx status: {status}")
        return ok, status
    except Exception as e:
        # The exception string can embed the full ALERT_WEBHOOK_URL, which
        # for Discord/Slack includes a secret token. Log only the exception
        # type so the token never lands in `docker logs`.
        logger.warning(f"Alert webhook failed: {type(e).__name__}")
        return False, None


def send_mail(subject, body, cfg=None, logger=None):
    """Send by SMTP. None = not set up (nothing tried), True = the mail server
    took the message, False = it failed. SMTP has no status code, so success
    means send_message() ended without an exception."""
    cfg, logger = _config(cfg), logger or log
    if not (cfg["SMTP_HOST"] and cfg["ALERT_EMAIL_TO"] and cfg["ALERT_EMAIL_FROM"]):
        return None
    import smtplib
    from email.message import EmailMessage
    try:
        msg = EmailMessage()
        # A subject is one line. EmailMessage refuses any header with a line
        # break, so an address can't smuggle in a second header either.
        msg["Subject"] = " ".join(f"{cfg['ALERT_EMAIL_SUBJECT_PREFIX']} {subject}".split())
        msg["From"] = cfg["ALERT_EMAIL_FROM"]
        msg["To"] = cfg["ALERT_EMAIL_TO"]
        msg.set_content(body)
        # Verify the server certificate + hostname: without a context smtplib
        # uses an unverified one, handing SMTP_PASS to any on-path MITM (S22).
        tls_context = ssl.create_default_context()
        if cfg["SMTP_USE_TLS"]:
            with smtplib.SMTP(cfg["SMTP_HOST"], cfg["SMTP_PORT"], timeout=15) as s:
                s.starttls(context=tls_context)
                if cfg["SMTP_USER"] and cfg["SMTP_PASS"]:
                    s.login(cfg["SMTP_USER"], cfg["SMTP_PASS"])
                s.send_message(msg)
        else:
            with smtplib.SMTP_SSL(cfg["SMTP_HOST"], cfg["SMTP_PORT"], timeout=15, context=tls_context) as s:
                if cfg["SMTP_USER"] and cfg["SMTP_PASS"]:
                    s.login(cfg["SMTP_USER"], cfg["SMTP_PASS"])
                s.send_message(msg)
        logger.info(f"Alert email sent to {cfg['ALERT_EMAIL_TO']}")
        return True
    except Exception as e:
        logger.warning(f"Alert email failed: {redact(e)}")
        return False


def deliver(subject, message, cfg=None, send_email=None, logger=None):
    """Send to every configured channel now, without any memory.

    cfg         overrides the environment, same names
    send_email  replaces send_mail(); called as send_email(subject, message)
    Returns {"webhook": ..., "email": ...}. Each value is None (not set up) or
    (ok, status); the status is the webhook's HTTP status (None without an
    answer) and "sent" / "error" for email.
    """
    subject, message = redact(subject), redact(message)
    webhook = post_webhook(message, cfg, logger)
    if send_email is None:
        mailed = send_mail(subject, message, cfg, logger)
    else:
        mailed = send_email(subject, message)
    return {"webhook": webhook,
            "email": None if mailed is None else (mailed, "sent" if mailed else "error")}


# ============================================================
# MEMORY
# ============================================================
# Stands in for app_state while the database cannot be written: exactly then an
# alert matters, and it must not go out every 15 minutes.
_memory = {}


def _put(conn, name, before, after):
    if after == before:
        return
    if after is None:
        conn.execute("DELETE FROM app_state WHERE key = ?", (name,))
    else:
        conn.execute("INSERT INTO app_state (key, value, updated_at) VALUES (?, ?, ?) "
                     "ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                     (name, json.dumps(after), db.iso()))


def _change(conn, key, step):
    """Run step(state, sent) -> (state, sent, answer) so that no other process
    can get in between, keep what it returns and hand back the answer.

    `state` is what is remembered for this alert (None = nothing), `sent` the
    times of the last alerts. Nothing slow may happen in `step`: it runs while
    the database is locked.
    """
    name = f"alert:{key}"
    try:
        if conn.in_transaction:
            conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        try:
            state, sent = db.get_state(conn, name), db.get_state(conn, SENT_KEY)
            new_state, new_sent, answer = step(state or _memory.get(name), list(sent or []))
            _put(conn, name, state, new_state)
            _put(conn, SENT_KEY, sent, new_sent or None)
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        _memory.pop(name, None)
        return answer
    except sqlite3.Error as e:
        if "locked" in str(e) or "busy" in str(e):
            log.warning(f"Alert '{key}': the database is busy, trying again later")
            return None
        state, sent, answer = step(_memory.get(name), list(_memory.get(SENT_KEY) or []))
        _memory.update({name: state, SENT_KEY: sent})
        return answer


def notify(conn, key, subject, message, repeat_hours=72, now=None):
    """Send one alert for `key`, then stay quiet until `repeat_hours` have passed.

    Safe to call on every pass while the trouble lasts, from any process: only
    one of them sends. At most MAX_PER_DAY alerts leave in 24 hours; one that is
    held back is tried again at the next call. Returns True if it was sent now.
    """
    now = now or datetime.now(timezone.utc)
    stamp, repeat = db.iso(now), timedelta(hours=repeat_hours)

    def claim(state, sent):
        # A time well after now was written while the clock was wrong. An hour of
        # leeway, because another process may have claimed this a moment later.
        latest = db.iso(now + timedelta(hours=1))
        sent = [when for when in sent if db.iso(now - timedelta(hours=24)) < when <= latest]
        if state and db.iso(now - repeat) < state["last"] <= latest:
            return state, sent, "quiet"
        if len(sent) >= MAX_PER_DAY:
            return state, sent, "held back"
        state = state or {"first": stamp, "sent": 0}
        return {"first": state["first"], "last": stamp, "sent": state["sent"] + 1}, sent + [stamp], "mine"

    verdict = _change(conn, key, claim)
    if verdict == "held back":
        log.warning(f"Alert held back, {MAX_PER_DAY} were sent in the last 24 hours: {redact(subject)}")
    if verdict != "mine":
        return False

    # From here on no lock is held: a slow mail server blocks nobody.
    try:
        outcome = deliver(subject, message) or {}
    except Exception as e:  # an alert must never break its caller
        log.warning(f"Alert '{key}' could not be sent: {type(e).__name__}")
        outcome = {"webhook": (False, None)}
    results = [r for r in (outcome.get("webhook"), outcome.get("email")) if r is not None]
    if not results:
        log.warning(f"Alert (no webhook or email is set up): {redact(subject)}")
        return False
    if any(r[0] for r in results):
        return True

    def undo(state, sent):
        if not state or state["last"] != stamp:
            return state, sent, None  # settled by somebody else in the meantime
        if stamp in sent:
            sent.remove(stamp)
        # Looks as old as it has to be to come up again after RETRY_AFTER.
        last = db.iso(now - max(repeat - RETRY_AFTER, timedelta(0)))
        return {**state, "last": last, "sent": state["sent"] - 1}, sent, None

    _change(conn, key, undo)
    return False


def resolve(conn, key, subject=None, message=None):
    """The trouble behind `key` is over: forget it, and say so once if an alert
    was sent and a `subject` is given. Returns True if an alert had been sent."""
    name = f"alert:{key}"
    try:
        known = db.get_state(conn, name) or _memory.get(name)
    except sqlite3.Error:
        known = _memory.get(name)
    if not known:
        return False
    state = _change(conn, key, lambda state, sent: (None, sent, state))
    if not state or not state["sent"]:
        return False
    if subject:
        try:
            deliver(subject, message or subject)
        except Exception as e:
            log.warning(f"The all-clear for '{key}' could not be sent: {type(e).__name__}")
    return True


def database_down(problem, now=None):
    """The database can't be opened, read or written, so nothing in it can
    remember this alert: a closed connection makes notify() use this process's memory."""
    if "locked" in str(problem) or "busy" in str(problem):
        return False  # somebody is writing; the next tick tries again
    nowhere = sqlite3.connect(":memory:")
    nowhere.close()
    return notify(nowhere, "database", "The database cannot be used",
                  f"Cascade Media cannot open, read or write its database ({redact(problem)}). Until this is fixed, "
                  "no new titles are requested and no further episodes are fetched.\n"
                  "The data folder and media_automation.db in it must belong to user 99, group 100, with "
                  "mode 660 for the file. If the file is damaged, restore a backup: see 'Back Up, Check and "
                  "Restore' in the README.", now=now)


# ============================================================
# SILENT STOPS
# ============================================================
# key, name, what to ask, what does not work without it
SERVICES = (
    ("sonarr", "Sonarr", "/api/v3/system/status",
     "New shows are not set up and no further seasons are fetched."),
    ("radarr", "Radarr", "/api/v3/system/status",
     "Films with a heart are not upgraded, and film downloads that got stuck are not imported."),
    ("jellyfin", "Jellyfin", "/System/Info",
     "Plays and hearts are not seen, so no further episodes are fetched."),
    ("sabnzbd", "SABnzbd", "/api",
     "No film or episode can download."),
    ("seerr", "Seerr", "/api/v1/settings/main",
     "Nothing new can be requested."),
)
NO_CONNECTION, REFUSED = "no connection", "it refuses our key"

_REASONS = {  # what scheduler.run_trakt_script() records -> plain words
    "timeout": "it took too long and was stopped",
    "database read-only": "the database cannot be written",
    "watched history unreadable": "Trakt did not hand over the watched history",
}


def _when(iso_text, layout="%Y-%m-%d %H:%M"):
    """A stored time in the time zone of the nightly search, for people."""
    moment = datetime.fromisoformat(iso_text)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    try:
        return moment.astimezone(ZoneInfo(os.environ.get("TRAKT_DISCOVERY_TZ") or "UTC")).strftime(layout)
    except Exception:  # unknown zone name
        return moment.astimezone(timezone.utc).strftime(layout)


def _is_on(name):
    """An on/off setting, read the way the scheduler and discovery read it."""
    return os.environ.get(name, "false").strip().lower() == "true"


def _setting(api, name):
    """A service setting as the scheduler uses it; from the environment if
    media_automation has none of that name."""
    value = getattr(api, name, None)
    return (value if isinstance(value, str) else os.environ.get(name, "")).strip()


def _get(url, **kwargs):
    """One GET that takes PROBE_SECONDS at most. The timeout of requests only
    limits the wait for each piece of an answer, so a service that drips could
    otherwise hold up the very watchdog that has to notice hangs. Returns the
    response, or None."""
    box = []

    def run():
        try:
            box.append(requests.get(url, timeout=PROBE_SECONDS, allow_redirects=False, **kwargs))
        except Exception:
            pass

    thread = threading.Thread(target=run, daemon=True, name="alert-probe")
    thread.start()
    thread.join(PROBE_SECONDS)
    return box[0] if box else None


def _probe(key, url, api_key, path):
    """Ask one service something that needs our key. "" = a good answer,
    otherwise what is wrong. Nothing is logged: SABnzbd's key is in the URL."""
    extra = {}
    if key == "sabnzbd":
        extra["params"] = {"mode": "queue", "limit": "1", "output": "json", "apikey": api_key}
    elif key == "jellyfin":
        extra["headers"] = jellyfin_auth_headers(api_key)
    else:
        extra["headers"] = {"X-Api-Key": api_key}
    target = f"{url.rstrip('/')}{path}"
    resp = _get(target, **extra)
    if resp is not None and 300 <= resp.status_code < 400 and resp.headers.get("Location"):
        # Follow what media_automation follows: one hop on the same host.
        target = same_host_redirect(target, resp.headers["Location"])
        if target:
            resp = _get(target, headers=extra.get("headers"))
    if resp is None:
        return NO_CONNECTION
    if resp.status_code in (401, 403):
        return REFUSED
    if not 200 <= resp.status_code < 300:
        return f"error {resp.status_code}"
    if key == "sabnzbd":  # says "API Key Incorrect" with status 200
        try:
            data = resp.json()
        except ValueError:
            return f"error {resp.status_code}"
        if isinstance(data, dict) and "error" in data:
            return REFUSED
    return ""


def _check_service(conn, api, now, key, label, path, consequence):
    url, api_key = _setting(api, f"{key.upper()}_URL"), _setting(api, f"{key.upper()}_API_KEY")
    known = db.get_state(conn, f"service:{key}") or {}
    if not (url and api_key):
        if known:
            db.del_state(conn, f"service:{key}")
        resolve(conn, f"service-{key}")
        return

    problem = _probe(key, url, api_key, path)
    if not problem:
        db.set_state(conn, f"service:{key}", {"ok": db.iso(now), "down": None, "problem": ""})
        since = ""
        if known.get("down"):
            log.info(f"{label} answers again")
            since = f" It had given no good answer since {_when(known['down'])}."
        resolve(conn, f"service-{key}", f"Working again: {label}", f"{label} answers again.{since}")
        return

    down, last_ok = min(known.get("down") or db.iso(now), db.iso(now)), known.get("ok")
    db.set_state(conn, f"service:{key}", {"ok": last_ok, "down": down, "problem": problem})
    if not known.get("down"):
        log.warning(f"{label} gives no good answer: {problem}")
    if down > db.iso(now - SERVICE_SILENT):
        return
    todo = (f"Copy the current API key of {label} to the settings page of Cascade Media"
            if problem == REFUSED else
            f"Check that {label} is running, then open the settings page of Cascade Media")
    notify(conn, f"service-{key}", f"{label} has not answered for 3 hours",
           f"{label} has given no good answer since {_when(down)}. Meanwhile: {consequence}\n"
           f"Problem: {problem}. Last good answer: {_when(last_ok) if last_ok else 'none seen yet'}.\n"
           f"{todo} and press Test connections.", now=now)


def _check_discovery(conn, now):
    since, off = db.get_state(conn, SINCE_KEY), db.get_state(conn, OFF_KEY) or ""
    if not since or since > db.iso(now):  # later than now: the clock was wrong for a while
        since = db.iso(now)
        db.set_state(conn, SINCE_KEY, since)
    if off > db.iso(now):
        off = db.iso(now)
        db.set_state(conn, OFF_KEY, off)
    if not _is_on("TRAKT_DISCOVERY_ENABLED") or _is_on("DRY_RUN"):
        # Nothing is expected (a dry run is not recorded). The clock starts
        # again when the search is switched back on.
        db.set_state(conn, OFF_KEY, db.iso(now))
        resolve(conn, "discovery-silent")
        resolve(conn, "discovery-empty")
        return

    good = conn.execute("SELECT MAX(finished_at) FROM job_runs WHERE job = 'discovery' AND ok = 1 "
                        "AND finished_at <= ?", (db.iso(now),)).fetchone()[0]
    start = max(good or since, off)
    if start <= db.iso(now - DISCOVERY_SILENT):
        notify(conn, "discovery-silent", f"No new titles since {_when(start, '%Y-%m-%d')}",
               f"The nightly search has not finished since {_when(start)}. Nothing new is requested "
               f"until this is fixed.\nReason: {_last_reason(conn)}.\n"
               "Open the settings page of Cascade Media and look at Trakt account. If Trakt is not "
               "connected there, connect it again. Otherwise press Test connections.", now=now)
    else:
        resolve(conn, "discovery-silent")

    rows = conn.execute("SELECT detail FROM job_runs WHERE job = 'discovery' AND ok = 1 AND dry_run = 0 "
                        "AND finished_at IS NOT NULL ORDER BY id DESC LIMIT ?", (EMPTY_RUNS,)).fetchall()
    # A run without a number is unknown, not zero.
    if len(rows) == EMPTY_RUNS and all(_detail(row[0]).get("requested") == 0 for row in rows):
        notify(conn, "discovery-empty", "The nightly search asked for nothing",
               f"The last {EMPTY_RUNS} nightly searches ran through, but none of them requested a title. "
               "Either no title passed your rules, or Seerr turned every request down.\n"
               "Open the settings page of Cascade Media and press Test connections. If all is well there, "
               "loosen a rule on one of the pages under What gets picked.", now=now)
    else:
        resolve(conn, "discovery-empty")


def _detail(text):
    try:
        detail = json.loads(text or "{}")
    except ValueError:
        return {}
    return detail if isinstance(detail, dict) else {}


def _last_reason(conn):
    """Why the newest search did not end well, in plain words."""
    row = conn.execute("SELECT finished_at, ok, detail FROM job_runs WHERE job = 'discovery' "
                       "ORDER BY id DESC LIMIT 1").fetchone()
    if row is None or row[1]:
        return "no search was started since then"
    if row[0] is None:
        return "the last search was started but did not end"
    reason = _detail(row[2]).get("reason") or "unknown"
    return _REASONS.get(reason, f"the search failed ({reason})")


def _check_playback(conn, playback, now):
    if not playback:
        return
    restarts = [when for when in playback.get("restarts") or [] if when > db.iso(now - timedelta(hours=24))]
    if playback.get("disabled"):
        what = ("The playback check is switched off because the database cannot be written.\n"
                "Make the data folder writable for the container (user 99, group 100)")
    elif len(restarts) >= 2:
        step = f" It hung in the step '{playback['step']}'." if playback.get("step") else ""
        what = (f"The playback check had to be restarted {len(restarts)} times in the last 24 hours.{step}\n"
                "Open the settings page of Cascade Media and press Test connections")
    else:
        resolve(conn, "playback-loop")
        return
    notify(conn, "playback-loop", "The playback check hangs",
           f"{what}, then press Restart scheduler.\n"
           "Until then, starting a show may not fetch its next episodes, and new hearts may not be seen.",
           now=now)


def _after_a_gap(conn, now):
    """Time in which nobody looked (server off, another version running) is not
    time in which something was down. Troubles already reported stay as they are."""
    last = db.get_state(conn, TICK_KEY)
    db.set_state(conn, TICK_KEY, db.iso(now))
    if not last or last > db.iso(now - GAP):
        return
    for service in SERVICES:
        known = db.get_state(conn, f"service:{service[0]}") or {}
        if known.get("down") and db.get_state(conn, f"alert:service-{service[0]}") is None:
            db.set_state(conn, f"service:{service[0]}", {**known, "down": db.iso(now)})
    # Only after a long gap: a server that is off every night at the time of the
    # search would otherwise start this clock again each day and never be told.
    if last <= db.iso(now - DISCOVERY_SILENT) and db.get_state(conn, "alert:discovery-silent") is None:
        db.set_state(conn, OFF_KEY, db.iso(now))


def tick(conn, api, playback=None, now=None):
    """Look for silent stops. Called every 15 minutes by the scheduler's
    watchdog thread. Never raises.

    api       the module media_automation (URLs and keys of the services)
    playback  {"restarts": [iso times], "disabled": bool, "step": str | None}
    """
    now = now or datetime.now(timezone.utc)
    checks = [("last tick", _after_a_gap, (conn, now)),
              ("playback", _check_playback, (conn, playback, now)),
              ("discovery", _check_discovery, (conn, now))]
    checks += [(service[0], _check_service, (conn, api, now, *service)) for service in SERVICES]
    for name, check, args in checks:
        try:
            check(*args)
        except Exception as e:
            log.warning(f"The watch for silent stops could not check '{name}': "
                        f"{type(e).__name__}: {redact(e)}")
