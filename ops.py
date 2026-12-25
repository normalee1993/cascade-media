#!/usr/bin/env python3
"""Operator tools: backup, check, report, settings, restart, restore.

    ops.py backup LABEL          a backup set in <data>/backups/; keeps the newest 14
    ops.py verify [SET]          read-only: is anything lost or different since the set?
    ops.py report [--hours 26]   read-only: version, runs, open alerts, counts
    ops.py set KEY=VALUE ...     save settings through the settings page; --reset KEY drops one
    ops.py restart               restart the scheduler, wait until it answers
    ops.py rehearsal DIR         a copy of the data for a trial container that can't act
    ops.py restore SET --settings
    ops.py restore SET --db      stop the container first, run it from a second one

SET is the name of a set, or its label (the newest set with that label).

restore --db: the check on 127.0.0.1 only sees a scheduler in the same container.
One in another container is noticed by its open database file, but do not rely on
it: stop the container first.

Standard library only, and nothing of ours is needed, so it can also be piped
into an older container (the working directory there is /app):

    docker exec -i cascade-media python - backup LABEL < ops.py

It never prints a password, a key or a title, and never touches the Trakt sign-in.
"""

import argparse
import base64
import contextlib
import http.client
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

KEEP_SETS = 14
RESTART_WAIT = 120
DB_NAME, GUI_NAME, MANIFEST = "media_automation.db", "gui_settings.json", "manifest.json"
SET_RE = re.compile(r"^\d{8}T\d{6}Z_.")
SECRET_RE = re.compile(r"(KEY|SECRET|PASS|PASSWORD|TOKEN)$")
# Fewer rows are normal here: a fact is dropped when it is over, old runs are pruned.
MAY_SHRINK = {"app_state", "job_runs"}
# Every poll removes the rows of shows that are gone from Sonarr.
SHRINKS_WITH_SONARR = {"processed_series": "sonarr_id", "unlocked_seasons": "sonarr_id, season_number",
                       "season_starts": "sonarr_id, season_number",
                       "priority_boosts": "sonarr_id, season_number",
                       "episode_boosts": "sonarr_id, season_number, episode_number"}


class Problem(Exception):
    """Told to the operator in one line; exit code 1."""


# ============================================================
# WHERE THINGS ARE
# ============================================================
def db_path():
    return os.path.abspath(os.environ.get("DB_PATH") or "/data/media_automation.db")


def data_dir():
    return os.path.dirname(db_path())


def gui_path():
    """Same rule as webui/overlay.py."""
    explicit = os.environ.get("CONFIG_OVERRIDES_PATH", "").strip()
    return os.path.abspath(explicit) if explicit else os.path.join(data_dir(), GUI_NAME)


def backups_dir():
    return os.path.join(data_dir(), "backups")


def new_folder_name(label):
    """A free path backups/<UTC time>_<label>."""
    while True:
        path = os.path.join(backups_dir(), f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{label}")
        if not os.path.lexists(path):
            return path
        time.sleep(0.2)


def all_sets():
    """Names of the complete backup sets, oldest first."""
    try:
        names = os.listdir(backups_dir())
    except FileNotFoundError:
        return []
    return sorted(n for n in names if SET_RE.match(n)
                  and os.path.isfile(os.path.join(backups_dir(), n, MANIFEST)))


def find_set(name=None):
    """The set with this name or label, the newest one without a name. None only
    if no name was given and there is no set."""
    names = all_sets()
    if name is None:
        return names[-1] if names else None
    matches = [n for n in names if name in (n, n.split("_", 1)[1])]
    if not matches:
        raise Problem(f"There is no backup set '{name}'. The newest are: {', '.join(names[-5:]) or 'none'}")
    return matches[-1]


# ============================================================
# SETTINGS AND DATABASE, READING
# ============================================================
def version():
    try:
        from version import VERSION
        return VERSION
    except ImportError:
        return "older than 1.13.2"


def _redact(text):
    try:
        from security_utils import redact
        return redact(text)
    except ImportError:
        return "(hidden)" if "://" in text and ("@" in text or "=" in text) else text


def _catalogue():
    """{KEY: field} of the settings page, with its saved values laid over the
    environment. Empty in an image that has no settings page yet."""
    try:
        from webui import overlay, schema
    except ImportError:
        return {}
    overlay.apply()
    return schema.FIELDS


def current_settings():
    """{KEY: value in effect}; a secret is only "set" or "not set"."""
    out = {}
    for key, field in _catalogue().items():
        value = os.environ.get(key)
        if field["type"] == "secret" or SECRET_RE.search(key):
            out[key] = "set" if (value or "").strip() else "not set"
        else:
            out[key] = _redact(str(field["default"]) if value is None else value)
    return out


def read_only(path):
    if not os.path.isfile(path):
        raise Problem(f"There is no database at {path}")
    return contextlib.closing(sqlite3.connect(f"file:{quote(path)}?mode=ro", uri=True, timeout=30))


def check_sound(conn, what):
    """Raise unless SQLite finds the database in order."""
    try:
        answer = conn.execute("PRAGMA quick_check").fetchone()[0]
    except sqlite3.DatabaseError as e:
        answer = str(e)
    if answer != "ok":
        raise Problem(f"{what} is damaged: {answer.splitlines()[0]}")


def row_counts(conn):
    names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' "
                                        "AND name NOT LIKE 'sqlite_%' ORDER BY name")]
    return {n: conn.execute('SELECT COUNT(*) FROM "{}"'.format(n.replace('"', '""'))).fetchone()[0] for n in names}


def sign_in(conn):
    """The Trakt sign-in as a row (created_at last), or None. Never print it."""
    try:
        return conn.execute("SELECT id, access_token, refresh_token, expires_at, created_at "
                            "FROM trakt_tokens WHERE id = 1").fetchone()
    except sqlite3.DatabaseError:
        return None


def is_newer(row, other):
    """True if the sign-in `row` was made after `other`."""
    if not row or not other:
        return bool(row)
    try:
        return datetime.fromisoformat(row[-1]) > datetime.fromisoformat(other[-1])
    except (TypeError, ValueError):
        return str(row[-1]) > str(other[-1])


# ============================================================
# WRITING FILES
# ============================================================
def copy_database(target):
    """Copy the live database to `target`, also while somebody writes to it. Not
    a file copy: the newest rows are in the -wal file next to it."""
    with read_only(db_path()) as src, contextlib.closing(sqlite3.connect(target)) as dst:
        src.backup(dst)  # all pages in one step, so it is one moment in time
        dst.execute("PRAGMA journal_mode=DELETE")  # a single file, no -wal beside it
        check_sound(dst, "The copy of the database")


def write_json(path, data, mode=0o600):
    """Replace `path` in one step, so that nobody ever reads half a file."""
    fd, part = tempfile.mkstemp(prefix=".ops-", dir=os.path.dirname(path))
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, sort_keys=True)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(part, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(part)
        raise


def read_json(path):
    """The dict in a JSON file. Raises Problem if there is no such dict."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError) as e:
        raise Problem(f"Can't read {path}: {type(e).__name__}") from None
    if not isinstance(data, dict):
        raise Problem(f"{path} does not hold settings")
    return data


# ============================================================
# THE RUNNING CONTAINER
# ============================================================
def _port(key, default):
    try:
        return int(os.environ.get(key) or default)
    except ValueError:
        raise Problem(f"{key} is not a number") from None


def _call(port, method, path, body=None, headers=None, timeout=30):
    """(status, text) from this container, past any proxy and without following
    a redirect; (None, "") if nobody answers."""
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        return resp.status, resp.read().decode("utf-8", "replace")
    except (OSError, http.client.HTTPException):
        return None, ""
    finally:
        conn.close()


def health():
    """Status of the scheduler's health check, None if no scheduler answers.
    503 is a running scheduler too: its playback loop hangs."""
    return _call(_port("WEBHOOK_PORT", 9191), "GET", "/", timeout=5)[0]


def page(method, path, body=None):
    """(status, data) from the settings page."""
    password = os.environ.get("WEBUI_PASSWORD", "").strip()
    if not password:
        raise Problem("The settings page is switched off: WEBUI_PASSWORD is not set")
    port = _port("WEBUI_PORT", 9292)
    status, text = _call(port, method, path, None if body is None else json.dumps(body), {
        "Authorization": "Basic " + base64.b64encode(f"ops:{password}".encode()).decode(),
        "Content-Type": "application/json", "X-Cascade-Request": "1"})
    if status is None:
        raise Problem(f"The settings page does not answer on port {port}")
    if status == 401:
        raise Problem("The settings page refused the password in WEBUI_PASSWORD")
    try:
        data = json.loads(text)
    except ValueError:
        data = {}
    return status, data if isinstance(data, dict) else {}


# ============================================================
# COMMANDS
# ============================================================
def cmd_backup(args):
    label = re.sub(r"[^A-Za-z0-9._-]+", "-", args.label).strip("-._")
    if not label:
        raise Problem("The label needs letters or numbers")
    with read_only(db_path()):
        pass  # no database: say so before anything is created
    os.makedirs(backups_dir(), mode=0o700, exist_ok=True)
    part = tempfile.mkdtemp(prefix=".part-", dir=backups_dir())  # mode 0700
    try:
        copy = os.path.join(part, DB_NAME)
        copy_database(copy)
        os.chmod(copy, 0o600)
        has_gui = os.path.isfile(gui_path())
        if has_gui:
            shutil.copyfile(gui_path(), os.path.join(part, GUI_NAME))
            os.chmod(os.path.join(part, GUI_NAME), 0o600)
        with read_only(copy) as conn:
            tables = row_counts(conn)
        write_json(os.path.join(part, MANIFEST), {
            "version": version(), "created": datetime.now(timezone.utc).isoformat(), "label": label,
            "gui_settings": has_gui, "tables": tables, "settings": current_settings()})
        target = new_folder_name(label)
        os.rename(part, target)
    except BaseException:
        shutil.rmtree(part, ignore_errors=True)
        raise
    print(f"Backup set: {os.path.basename(target)}")
    print(f"  {len(tables)} tables with {sum(tables.values())} rows, "
          f"page settings {'included' if has_gui else 'not there'}")
    # Only now, with a new set that passed its check.
    old = [n for n in all_sets()[:-KEEP_SETS] if n != os.path.basename(target)]
    for name in old:
        shutil.rmtree(os.path.join(backups_dir(), name))
    if old:
        print(f"  deleted {len(old)} old set(s), the newest {KEEP_SETS} stay")


def _may_show(field):
    """Settings whose value is harmless on a screen; of the others (addresses,
    names, IDs) only the name is shown."""
    return (field or {}).get("type") in ("bool", "int", "float", "select", "mode", "time")


def lost_show_rows(saved, live):
    """Compare the tables about shows row by row. Rows of a show that is gone are
    normal (a note); every other missing row is a loss. The two boost tables only
    mark downloads that were moved up, so there a show we don't know is enough."""
    problems = []

    def rows(conn, table, columns):
        try:
            return set(conn.execute(f"SELECT {columns} FROM {table}"))
        except sqlite3.OperationalError:  # no such table: reported by the caller
            return set()

    shows = rows(live, "processed_series", "sonarr_id")
    here = {row[0] for row in shows}
    removed = {row[0] for row in rows(saved, "processed_series", "sonarr_id") - shows}
    for table, columns in SHRINKS_WITH_SONARR.items():
        before = rows(saved, table, columns)
        missing = before - rows(live, table, columns)
        lost = [row for row in missing
                if (row[0] in here if table.endswith("_boosts") else row[0] not in removed)]
        if lost:
            problems.append(f"Table {table} lost {len(lost)} rows of shows that were not removed")
        elif table == "processed_series" and missing and (not shows or len(missing) > max(5, len(before) // 10)):
            problems.append(f"Table {table} lost rows: {len(missing)} of {len(before)} shows are gone")
        elif missing:
            print(f"Table {table}: {len(missing)} rows of removed shows are gone, which is normal")
    return problems


def cmd_verify(args):
    name = find_set(args.set)
    folder = os.path.join(backups_dir(), name or "")
    manifest = read_json(os.path.join(folder, MANIFEST)) if name else {}
    print(f"Compared with: {name}" if name else "There is no backup set to compare with.")
    problems = []
    try:
        with read_only(db_path()) as conn:
            check_sound(conn, "The database")
            now, live_sign_in = row_counts(conn), sign_in(conn)
        print(f"Database: in order, {len(now)} tables")
        for table, rows in sorted((manifest.get("tables") or {}).items()):
            if table not in now:
                problems.append(f"Table {table} is gone ({rows} rows in the set)")
            elif now[table] < rows and table not in MAY_SHRINK and table not in SHRINKS_WITH_SONARR:
                problems.append(f"Table {table} lost rows: {rows} before, {now[table]} now")
        if name:
            with read_only(os.path.join(folder, DB_NAME)) as conn, read_only(db_path()) as live:
                saved = sign_in(conn)
                problems += lost_show_rows(conn, live)
            if saved and live_sign_in and is_newer(saved, live_sign_in):
                problems.append("The Trakt sign-in is older than the one in the set")
    except (Problem, sqlite3.Error) as e:
        problems.append(str(e))

    if os.path.isfile(gui_path()):
        try:
            read_json(gui_path())
        except Problem as e:
            problems.append(str(e))
    settings, fields = current_settings(), _catalogue()
    for key, before in sorted((manifest.get("settings") or {}).items()):
        if key in settings and settings[key] != before:
            secret = {before, settings[key]} <= {"set", "not set"}
            values = f": {before!r} before, {settings[key]!r} now" if secret or _may_show(fields.get(key)) else ""
            problems.append(f"Setting {key} differs{values}")

    for problem in problems:
        print(f"PROBLEM: {problem}")
    if not problems:
        print("Nothing is lost and no setting differs." if name else "No problem found.")
    return 1 if problems else 0


def _known(conn, sql, params=()):
    """Rows, or [] if this database does not have the table yet."""
    try:
        return conn.execute(sql, params).fetchall()
    except sqlite3.OperationalError as e:
        if "no such table" in str(e):
            return []
        raise


def _dict(text):
    try:
        data = json.loads(text or "{}")
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def cmd_report(args):
    since = (datetime.now(timezone.utc) - timedelta(hours=args.hours)).replace(microsecond=0).isoformat()
    settings = current_settings()
    print(f"Cascade Media {version()}, the last {args.hours:g} hours")
    for key in ("DRY_RUN", "FAVORITES_ENABLED", "FAVORITES_DRY_RUN", "TRAKT_DISCOVERY_ENABLED"):
        if key in settings:
            print(f"  {key}: {settings[key]}")
    with read_only(db_path()) as conn:
        print("Runs:")
        jobs = {}
        for job, ok, finished, dry, detail in _known(
                conn, "SELECT job, ok, finished_at, dry_run, detail FROM job_runs "
                      "WHERE started_at >= ? ORDER BY id", (since,)):
            entry = jobs.setdefault(job, {"good": 0, "failed": 0, "not finished": 0, "dry": 0, "sums": {}, "why": {}})
            entry["not finished" if finished is None else "good" if ok else "failed"] += 1
            entry["dry"] += bool(dry)
            for key, value in _dict(detail).items():
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    entry["sums"][key] = entry["sums"].get(key, 0) + value
                elif key == "reason":
                    entry["why"][str(value)] = entry["why"].get(str(value), 0) + 1
        for job, entry in sorted(jobs.items()):
            parts = [f"{entry[k]} {k}" for k in ("good", "failed", "not finished", "dry") if entry[k]]
            parts += [f"{key} {value}" for key, value in sorted(entry["sums"].items())]
            parts += [f"{why} ({count}x)" for why, count in sorted(entry["why"].items())]
            print(f"  {job}: {', '.join(parts)}")
        if not jobs:
            print("  none recorded")
        for job, last in _known(conn, "SELECT job, MAX(finished_at) FROM job_runs WHERE ok = 1 GROUP BY job"):
            print(f"  {job}: last good run {last}")
        requests = _known(conn, "SELECT COUNT(*) FROM trakt_request_log WHERE requested_at >= ?", (since,))
        if requests:
            print(f"Requests sent: {requests[0][0]}")
        print("Open alerts:")
        alerts = _known(conn, "SELECT key, value FROM app_state WHERE key LIKE 'alert:%' ORDER BY key")
        for key, value in alerts:
            state = _dict(value)
            print(f"  {key.split(':', 1)[1]}: since {state.get('first')}, sent {state.get('sent')} time(s)")
        if not alerts:
            print("  none")
        for key, value in _known(conn, "SELECT key, value FROM app_state WHERE key LIKE 'service:%' ORDER BY key"):
            state = _dict(value)
            if state.get("down"):
                print(f"Service {key.split(':', 1)[1]}: {state.get('problem')} since {state['down']}")
        print("Rows:")
        for table, rows in row_counts(conn).items():
            print(f"  {table}: {rows}")
    return 0


SET_USAGE = "usage: ops.py set KEY=VALUE ... [--reset KEY]   (KEY= saves an empty value)"


def cmd_set(words):
    """Parsed by hand: argparse would print a word it does not understand, and
    that word may be a key or a password."""
    values, reset = {}, []
    words = list(words)
    if not words or words[0] in ("-h", "--help"):
        print(SET_USAGE)
        return 0 if words else 2
    number = 0
    while words:
        number += 1
        word = words.pop(0)
        if word == "--reset" and words:
            key = words.pop(0)
            reset.append(key)
        else:
            key, equals, value = word.partition("=")
            if not equals:
                key = ""
            values[key] = value
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", key):
            raise Problem(f"Nothing was saved: part {number} is not KEY=VALUE\n{SET_USAGE}")
    status, data = page("POST", "/api/config", {"set": values, "reset": reset})
    if status != 200:
        for key, message in (data.get("errors") or {"": data.get("error") or f"error {status}"}).items():
            print(f"  {key}: {message}" if key else f"  {message}")
        raise Problem("Nothing was saved")
    changed = data.get("changed") or []
    print(f"Changed: {', '.join(changed)}" if changed else "Saved; nothing changed, these values were already in effect")
    pending = (data.get("config") or {}).get("restart_pending")
    print("Restart needed: " + ("yes (ops.py restart)" if pending else "no"))
    return 0


def _uptime():
    """How long the process behind the page has been running, None if it is away."""
    try:
        return page("GET", "/api/config")[1].get("uptime_seconds")
    except Problem:
        return None


def cmd_restart(args):
    before = _uptime()
    status, data = page("POST", "/api/restart", {})
    if status != 202:
        raise Problem(f"The settings page did not accept the restart: {data.get('error') or f'error {status}'}")
    print("Restart asked for, waiting for the health check ...")
    start = time.monotonic()
    fresh = False
    while time.monotonic() - start < RESTART_WAIT:
        time.sleep(1)
        waited, uptime = time.monotonic() - start, _uptime()
        # The old process answers a moment longer; a new one counts from zero.
        fresh = fresh or (None not in (uptime, before) and uptime < before + waited - 2)
        if (fresh or waited > 10) and health() == 200:
            print(f"The health check answers after {waited:.0f} s.")
            if not fresh:
                print("WARNING: could not see that a new process took over. Look at the container's log.")
            return 0
    raise Problem(f"The health check did not answer within {RESTART_WAIT} s")


def cmd_rehearsal(args):
    target = os.path.abspath(args.dir)
    if os.path.realpath(target) == os.path.realpath(data_dir()):
        raise Problem("That is the live data folder")
    if os.path.lexists(target) and (not os.path.isdir(target) or os.listdir(target)):
        raise Problem(f"{target} is not an empty folder")
    # The trial container finds its files by the same settings as the live one.
    gui_name = os.path.relpath(gui_path(), data_dir())
    if gui_name.startswith(".."):
        raise Problem("CONFIG_OVERRIDES_PATH is outside the data folder; a trial container would use the live settings")
    fields = _catalogue()
    if not fields:
        raise Problem("This image has no settings page, so its settings can't be neutralised")
    with read_only(db_path()):
        pass
    os.makedirs(target, mode=0o700, exist_ok=True)
    os.chmod(target, 0o700)

    settings = read_json(gui_path()) if os.path.isfile(gui_path()) else {}
    ai_keys = [k for k, f in fields.items() if f["type"] == "secret" and re.match(r"AI_|.*_API_KEY$", k)
               and k not in SERVICE_KEYS]
    settings.update({key: "" for key in ai_keys})
    settings.update({"DRY_RUN": "true", "FAVORITES_DRY_RUN": "true", "SMTP_HOST": "", "ALERT_WEBHOOK_URL": ""})
    lists = [part.strip() for part in os.environ.get("TRAKT_LISTS", "").split(" #")[0].split(",") if part.strip()]
    if lists:
        settings["TRAKT_LISTS"] = ",".join(name for name in lists if name.lower() != "ai")
    os.makedirs(os.path.dirname(os.path.join(target, gui_name)), exist_ok=True)
    write_json(os.path.join(target, gui_name), settings)

    copy = os.path.join(target, os.path.basename(db_path()))
    try:
        copy_database(copy)
        with contextlib.closing(sqlite3.connect(copy)) as conn:
            conn.execute("PRAGMA secure_delete=ON")  # leave no trace of the real token in the file
            if "trakt_tokens" in row_counts(conn):
                # The renewal token works once. Spent by a trial container, it
                # would sign the live one out.
                conn.execute("UPDATE trakt_tokens SET refresh_token = 'rehearsal', "
                             "expires_at = '2099-01-01T00:00:00+00:00'")
                conn.commit()
        os.chmod(copy, 0o600)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(copy)  # never leave a copy with the real token behind
        raise
    print(f"Trial data: {target}")
    print("  dry run, no AI keys, no alerts, and it can't renew the Trakt sign-in")
    print("Mount it as /data in the trial container and delete it afterwards.")


# API keys a trial container needs for reading.
SERVICE_KEYS = {"SONARR_API_KEY", "RADARR_API_KEY", "JELLYFIN_API_KEY", "SEERR_API_KEY", "SABNZBD_API_KEY",
                "TMDB_API_KEY"}


def _move_away(paths, folder):
    """Move files into `folder`; put them all back if one can't be moved."""
    os.makedirs(folder, mode=0o700, exist_ok=True)
    moved = []
    try:
        for path in paths:
            if os.path.lexists(path):
                kept = os.path.join(folder, os.path.basename(path))
                os.rename(path, kept)
                moved.append((path, kept))
    except OSError:
        for path, kept in moved:
            os.rename(kept, path)
        raise
    return moved


def _swap(new, path, extra, folder):
    """Move `path` (and the `extra` files that belong to it) to `folder` and put
    `new` in its place; new=None leaves the place empty."""
    moved = _move_away([path, *extra], folder)
    try:
        if new is not None:
            os.rename(new, path)
    except OSError:
        for old, kept in moved:
            os.rename(kept, old)
        raise


def _restore_settings(folder, replaced):
    source, target = os.path.join(folder, GUI_NAME), gui_path()
    if not os.path.isfile(source):
        _swap(None, target, [], replaced)
        print("Settings: the set has none from the page, so the page starts without saved values")
        return
    part = f"{target}.restore"
    write_json(part, read_json(source), mode=0o660)  # the mode the page itself uses
    _swap(part, target, [], replaced)
    print("Settings: restored. Restart the scheduler so that all of them count (ops.py restart).")


def _restore_database(folder, replaced):
    source, target = os.path.join(folder, DB_NAME), db_path()
    with read_only(source) as conn:
        check_sound(conn, "The database in the set")
    current = None
    if os.path.exists(target):
        # First, and on its own: a file that can be read but not written must not
        # cost the newer sign-in.
        with contextlib.suppress(sqlite3.DatabaseError, OSError, Problem):
            with read_only(target) as conn:
                current = sign_in(conn)
        try:
            with contextlib.closing(sqlite3.connect(target, timeout=5)) as conn:
                # Moves the rows of the -wal file into the main file. SQLite only
                # allows it when nobody else has the database open, which also
                # finds a scheduler in another container.
                mode = conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
                if mode != "delete":
                    raise sqlite3.OperationalError("database is locked")
                current = sign_in(conn)
        except sqlite3.DatabaseError as e:
            if "locked" in str(e) or "busy" in str(e):
                raise Problem("Another process has the database open. Stop the container first.") from None
            if isinstance(e, sqlite3.OperationalError):
                raise Problem(f"The current database can't be written ({e}). Make the data folder belong to "
                              "user 99, group 100, then try again. If the file is beyond repair, move it out "
                              "of the data folder first.") from None
            print(f"The current database is damaged ({e}); it is kept as it is")
            if current is None:
                print("Its Trakt sign-in can't be read, so the older one from the set is used")
    # Everything that can fail happens on a file beside the live one.
    part = f"{target}.restore"
    try:
        shutil.copyfile(source, part)
        os.chmod(part, 0o660)  # the mode the scheduler itself uses
        with contextlib.closing(sqlite3.connect(part)) as conn:
            # Every renewal token works once, so the one in the backup is
            # probably spent: keep the newest sign-in.
            keep = is_newer(current, sign_in(conn))
            if keep:
                conn.execute("CREATE TABLE IF NOT EXISTS trakt_tokens (id INTEGER PRIMARY KEY CHECK (id = 1), "
                             "access_token TEXT NOT NULL, refresh_token TEXT NOT NULL, "
                             "expires_at TEXT NOT NULL, created_at TEXT NOT NULL)")
                conn.execute("INSERT OR REPLACE INTO trakt_tokens (id, access_token, refresh_token, expires_at, "
                             "created_at) VALUES (?, ?, ?, ?, ?)", current)
                conn.commit()
            check_sound(conn, "The restored database")
        # An old -wal file next to the restored database would be read into it.
        _swap(part, target, [f"{target}{end}" for end in ("-wal", "-shm", "-journal")], replaced)
    except BaseException:
        for end in ("", "-journal"):
            with contextlib.suppress(OSError):
                os.unlink(f"{part}{end}")
        raise
    print("Database: restored" + (", with the current Trakt sign-in" if keep else
                                  ". If Trakt refuses the sign-in in it, connect again on the settings page."))


def cmd_restore(args):
    if not (args.settings or args.db):
        raise Problem("Say what to restore: --settings or --db")
    folder = os.path.join(backups_dir(), find_set(args.set))
    if args.db:
        if health() is not None:
            raise Problem("The scheduler is running. Stop the container first, then restore from a container "
                          "that only has the data folder.")
        print("This needs the container to be stopped: a scheduler in another container may not be noticed.")
    replaced = new_folder_name("replaced")
    if args.db:
        _restore_database(folder, replaced)
    if args.settings:
        _restore_settings(folder, replaced)
    if os.path.isdir(replaced):
        print(f"The files from before are in {replaced}")


def _hours(text):
    hours = float(text)
    if not 0 < hours <= 100000:
        raise ValueError
    return hours


def main(argv=None):
    """Returns the exit code: 0 all well, 1 a problem, 2 a wrong command."""
    argv = list(sys.argv[1:] if argv is None else argv)
    os.umask(0o077)
    parser = argparse.ArgumentParser(prog="ops.py", description="Operator tools of Cascade Media.")
    commands = parser.add_subparsers(dest="command", required=True, metavar="command")

    def command(name, run, text):
        sub = commands.add_parser(name, help=text, description=text)
        sub.set_defaults(run=run)
        return sub

    command("backup", cmd_backup, f"write a backup set, keep the newest {KEEP_SETS}").add_argument("label")
    command("verify", cmd_verify, "compare the live data with a set; exit 1 on a problem").add_argument("set", nargs="?")
    command("report", cmd_report, "runs, open alerts and counts").add_argument("--hours", type=_hours, default=26)
    command("set", None, "save settings through the settings page")
    command("restart", cmd_restart, "restart the scheduler")
    command("rehearsal", cmd_rehearsal, "a copy of the data for a trial container").add_argument("dir")
    restore = command("restore", cmd_restore, "put a backup set back")
    restore.add_argument("set")
    restore.add_argument("--settings", action="store_true", help="the settings saved on the page")
    restore.add_argument("--db", action="store_true",
                         help="the database; stop the container first, a scheduler in another container may not be noticed")
    try:
        if argv[:1] == ["set"]:
            return cmd_set(argv[1:])
        args = parser.parse_args(argv)
        return args.run(args) or 0
    except Problem as e:
        print(f"Error: {e}", file=sys.stderr)
    except (sqlite3.Error, OSError) as e:
        print(f"Error: {type(e).__name__}: {e}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
