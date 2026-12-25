"""Shared database helpers for the modules added from v1.13.2 on.

The older tables stay where they were created (media_automation.init_db,
trakt_discovery.init_db, favorites.ensure_schema). Every newer table is listed
in SCHEMA below, one block per release with its owner module: only the owner
writes to a table, everybody else reads it with plain SQL.

Rules that keep an older image able to open a newer database:
  - only CREATE TABLE / INDEX / VIEW IF NOT EXISTS; never drop, rename or retype
  - a new table instead of a new column in an old one
  - never PRAGMA user_version: check_db_writable() reads and rewrites it
Times are UTC ISO text with a fixed layout, so they can be compared in SQL.
"""

import contextlib
import fcntl
import json
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone

from security_utils import tighten_file_mode

SCHEMA = (
    # ---- v1.13.2, owner: db.py ------------------------------------------
    # Small remembered facts. Keys: "alert:<key>", "every:<key>", "once:<name>",
    # "service:<name>", ... Values are JSON.
    ("app_state", """
        CREATE TABLE IF NOT EXISTS app_state (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )"""),
    # One row per background run. `detail` holds counts and short reasons only,
    # never titles or names.
    ("job_runs", """
        CREATE TABLE IF NOT EXISTS job_runs (
            id INTEGER PRIMARY KEY,
            job TEXT NOT NULL,
            subject TEXT NOT NULL DEFAULT '',
            started_at TEXT NOT NULL,
            finished_at TEXT,
            ok INTEGER,
            dry_run INTEGER NOT NULL DEFAULT 0,
            detail TEXT
        )"""),
    ("ix_job_runs_job", "CREATE INDEX IF NOT EXISTS ix_job_runs_job ON job_runs(job, started_at)"),
    # ---- v1.14.0, owner: trakt_ratings.py -------------------------------
    # One row per rated title. media_type: 'movie' | 'show'.
    #   rating, rated_at            what Trakt says now; NULL once the star is removed
    #   is_thumb                    1 = sent by a streaming app, never decides anything
    #   hand_rating, hand_rated_at  the newest star given by hand; a thumb never overwrites it
    #   gone_since                  first full read without the star; a second one 10 minutes later removes it
    ("trakt_ratings", """
        CREATE TABLE IF NOT EXISTS trakt_ratings (
            media_type TEXT NOT NULL,
            trakt_id INTEGER NOT NULL,
            tmdb_id INTEGER,
            tvdb_id INTEGER,
            title TEXT,
            rating INTEGER,
            rated_at TEXT,
            is_thumb INTEGER NOT NULL DEFAULT 0,
            hand_rating INTEGER,
            hand_rated_at TEXT,
            gone_since TEXT,
            changed_at TEXT NOT NULL,
            PRIMARY KEY (media_type, trakt_id)
        )"""),
    # ---- v1.14.0, owner: keep.py ----------------------------------------
    # What people said about a title. ext_id: TMDB id of a movie, TVDB id of a show.
    #   source      'heart' | 'tag' (the favorites tag, written by hand)
    #   account     Jellyfin user id (lower case, no dashes), or 'hand' for a tag
    #   state       'on' | 'missing' (title not in Jellyfin just now) | 'removing' (we take it off) |
    #               'gone' (its owner took it off) | 'off' (we took it off)
    #   since       first seen; decides "the newest wins"
    #   gone_since  first look without the heart while the title was there
    ("keep_signals", """
        CREATE TABLE IF NOT EXISTS keep_signals (
            media_type TEXT NOT NULL,
            ext_id INTEGER NOT NULL,
            source TEXT NOT NULL,
            account TEXT NOT NULL,
            state TEXT NOT NULL,
            since TEXT NOT NULL,
            gone_since TEXT,
            seen_at TEXT NOT NULL,
            PRIMARY KEY (media_type, ext_id, source, account)
        )"""),
    # What was decided and done.
    #   verdict      'keep' | 'leave_early' | 'protection_off' | 'none'
    #   kept_since   when it was last kept; read by queue_guard from v1.17.0 on
    #   applied_at   NULL = still to be written to Radarr/Sonarr
    #   tag_owner    who wrote the favorites tag: 'container' | 'hand' | 'released' (somebody took ours off) | 'taken' (we took ours off)
    #   held         why a brake holds it back, NULL = not held
    #   check_after  when to look whether a kept title has left "Leaving Soon", NULL = done
    ("keep_titles", """
        CREATE TABLE IF NOT EXISTS keep_titles (
            media_type TEXT NOT NULL,
            ext_id INTEGER NOT NULL,
            arr_id INTEGER,
            title TEXT,
            verdict TEXT NOT NULL,
            reason TEXT,
            kept_since TEXT,
            decided_at TEXT NOT NULL,
            applied_at TEXT,
            tag_owner TEXT,
            held TEXT,
            check_after TEXT,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            PRIMARY KEY (media_type, ext_id)
        )"""),
    ("season_starts", """
        CREATE TABLE IF NOT EXISTS season_starts (
            sonarr_id INTEGER NOT NULL,
            season_number INTEGER NOT NULL,
            title TEXT,
            kind TEXT NOT NULL,
            first_count INTEGER NOT NULL,
            want_last INTEGER NOT NULL DEFAULT 0,
            wanted TEXT NOT NULL,
            known_total INTEGER,
            start_complete INTEGER NOT NULL DEFAULT 0,
            state TEXT NOT NULL,
            started_at TEXT NOT NULL,
            triggered_at TEXT,
            triggered_by TEXT,
            trigger_episode INTEGER,
            priority TEXT,
            monitored_at TEXT,
            searched_at TEXT,
            search_rounds INTEGER NOT NULL DEFAULT 0,
            finished_at TEXT,
            PRIMARY KEY (sonarr_id, season_number)
        )"""),
    ("queue_guard", """
        CREATE TABLE IF NOT EXISTS queue_guard (
            app TEXT NOT NULL,
            download_id TEXT NOT NULL,
            arr_id INTEGER, episode_ids TEXT,
            title TEXT, release TEXT, indexer TEXT, size_bytes INTEGER,
            reason TEXT NOT NULL,
            detail TEXT,
            first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
            dry INTEGER NOT NULL DEFAULT 0,
            removed_at TEXT,
            released_at TEXT,
            PRIMARY KEY (app, download_id)
        )"""),
    # ---- v1.19.0, owner: viewing_log.py ---------------------------------
    # One row per play and source.
    #   person         Jellyfin user id, lower case, no dashes
    #   source         'jellyfin' | 'jellyfin_log' | 'jellystat' | 'trakt' | 'correction'
    #   tmdb_id        the film, or the SHOW of an episode; NULL = not known yet
    #   time_quality   'exact' | 'minute' | 'day' | 'bulk' (a marked list: seen, but the date means nothing)
    #   minutes        watched, without pauses; NULL = the source does not say
    #   removed        0 = shown, 1 = gone at the source, 2 = hidden by a correction
    #   dup_of         id of the row that represents the same play
    ("watch_events", """
        CREATE TABLE IF NOT EXISTS watch_events (
            id INTEGER PRIMARY KEY,
            person TEXT NOT NULL,
            source TEXT NOT NULL,
            source_ref TEXT NOT NULL,
            media_type TEXT,
            tmdb_id INTEGER,
            season INTEGER, episode INTEGER,
            title TEXT, episode_title TEXT, year INTEGER,
            item_id TEXT, series_item_id TEXT,
            started_at TEXT, ended_at TEXT,
            time_quality TEXT NOT NULL,
            minutes REAL, runtime_min REAL, max_pct REAL,
            app TEXT, device TEXT,
            is_open INTEGER NOT NULL DEFAULT 0,
            last_seen_at TEXT, last_position REAL,
            removed INTEGER NOT NULL DEFAULT 0,
            dup_of INTEGER,
            looked_up_at TEXT,
            created_at TEXT NOT NULL,
            UNIQUE (source, person, source_ref)
        )"""),
    ("ix_watch_identity", "CREATE INDEX IF NOT EXISTS ix_watch_identity "
                          "ON watch_events(person, media_type, tmdb_id, season, episode)"),
    ("ix_watch_time", "CREATE INDEX IF NOT EXISTS ix_watch_time ON watch_events(person, started_at)"),
    ("ix_watch_open", "CREATE INDEX IF NOT EXISTS ix_watch_open ON watch_events(person) WHERE is_open = 1"),
    # What everybody else reads. opened, finished: 1, 0 or NULL = not known.
    ("watch_plays", """
        CREATE VIEW IF NOT EXISTS watch_plays AS
        SELECT id, person, source, media_type, tmdb_id, season, episode, title, episode_title, year,
               COALESCE(started_at, ended_at) AS played_at, time_quality, minutes, runtime_min, max_pct, app,
               CASE WHEN time_quality = 'bulk' THEN NULL
                    WHEN minutes IS NULL THEN CASE WHEN source IN ('trakt', 'correction', 'netflix') THEN 1 END
                    WHEN minutes >= MIN(10.0, COALESCE(runtime_min, 20.0) / 2.0) THEN 1
                    ELSE 0 END AS opened,
               CASE WHEN time_quality = 'bulk' OR max_pct IS NULL THEN NULL
                    WHEN max_pct >= 80 THEN 1
                    ELSE 0 END AS finished
        FROM watch_events
        WHERE dup_of IS NULL AND removed = 0"""),
)

# What prune() deletes: (table, SQL with one ? for the cutoff time, days to keep).
RETENTION = (
    ("job_runs", "DELETE FROM job_runs WHERE started_at < ?", 400),
    ("queue_guard", "DELETE FROM queue_guard WHERE last_seen < ? "
     "AND (removed_at IS NULL OR released_at IS NOT NULL)", 90),  # else nobody would know whose block it is
)


def path():
    return os.environ.get("DB_PATH", "/data/media_automation.db")


def iso(moment=None):
    """UTC time as text with a fixed layout ('2026-12-24T19:40:00+00:00')."""
    moment = moment or datetime.now(timezone.utc)
    return moment.astimezone(timezone.utc).replace(microsecond=0).isoformat()


def connect(busy_ms=30000):
    """Open the database the way init_db() does and make sure the newer tables exist."""
    folder = os.path.dirname(path())
    if folder:
        os.makedirs(folder, exist_ok=True)
    conn = sqlite3.connect(path(), timeout=busy_ms / 1000, check_same_thread=False)
    conn.execute(f"PRAGMA busy_timeout={int(busy_ms)}")
    for attempt in range(5):
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            break
        except sqlite3.OperationalError as e:
            # Switching a brand-new file to WAL ignores busy_timeout, so several
            # processes that create it together can hit "database is locked".
            if attempt == 4 or "locked" not in str(e).lower():
                conn.close()
                raise
            time.sleep(0.1 * (attempt + 1))
    tighten_file_mode(path())
    try:
        ensure_schema(conn)
    except sqlite3.OperationalError as e:
        # A read-only file must not stop the caller: check_db_writable() and the
        # alerts can only report it with an open connection.
        if "readonly" not in str(e).lower():
            conn.close()
            raise
    return conn


def ensure_schema(conn):
    """Create whatever is missing from SCHEMA. Safe when several processes start
    together: BEGIN IMMEDIATE lets one in at a time, IF NOT EXISTS makes the
    second a no-op. Commits an open transaction first."""
    have = {row[0] for row in conn.execute("SELECT name FROM sqlite_master")}
    missing = [sql for name, sql in SCHEMA if name not in have]
    if not missing:
        return
    if conn.in_transaction:
        conn.commit()
    conn.execute("BEGIN IMMEDIATE")
    try:
        for sql in missing:
            conn.execute(sql)
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise


# ---- small remembered facts -------------------------------------------------
def get_state(conn, key, default=None):
    row = conn.execute("SELECT value FROM app_state WHERE key = ?", (key,)).fetchone()
    if row is None:
        return default
    try:
        return json.loads(row[0])
    except ValueError:
        return default


def set_state(conn, key, obj):
    with conn:
        conn.execute("INSERT INTO app_state (key, value, updated_at) VALUES (?, ?, ?) "
                     "ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                     (key, json.dumps(obj), iso()))


def del_state(conn, key):
    """Forget a fact. True if it was there."""
    with conn:
        return conn.execute("DELETE FROM app_state WHERE key = ?", (key,)).rowcount == 1


def claim_every(conn, key, seconds, now=None):
    """True for exactly one caller per `seconds`, across processes and restarts."""
    now = now or datetime.now(timezone.utc)
    with conn:
        cur = conn.execute(
            "INSERT INTO app_state (key, value, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at "
            # A time ahead of us is from a clock that was wrong and has been corrected since.
            "WHERE app_state.value <= ? OR app_state.value > ?",
            (f"every:{key}", json.dumps(iso(now)), iso(now), json.dumps(iso(now - timedelta(seconds=seconds))),
             json.dumps(iso(now + timedelta(minutes=5)))))
        return cur.rowcount == 1


def once(conn, name, fn):
    """Run fn(conn) exactly once in the life of this database, in one
    transaction together with the note that it ran. fn must not commit.
    Returns True if it ran now; an exception undoes everything."""
    if conn.in_transaction:
        conn.commit()
    conn.execute("BEGIN IMMEDIATE")
    try:
        key = f"once:{name}"
        if conn.execute("SELECT 1 FROM app_state WHERE key = ?", (key,)).fetchone():
            conn.execute("ROLLBACK")
            return False
        fn(conn)
        conn.execute("INSERT INTO app_state (key, value, updated_at) VALUES (?, ?, ?)",
                     (key, json.dumps(iso()), iso()))
        conn.execute("COMMIT")
        return True
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


# ---- background runs --------------------------------------------------------
def job_start(conn, job, subject="", dry_run=False):
    """Note that a background run began. Returns its id for job_end()."""
    with conn:
        return conn.execute("INSERT INTO job_runs (job, subject, started_at, dry_run) VALUES (?, ?, ?, ?)",
                            (job, subject, iso(), int(bool(dry_run)))).lastrowid


def job_note(conn, run_id, **detail):
    """Add facts to a run's `detail`; keys already there stay unless given again.
    The child of a run and the scheduler that started it both write here."""
    with conn:
        conn.execute("UPDATE job_runs SET detail = json_patch(COALESCE(detail, '{}'), ?) WHERE id = ?",
                     (json.dumps(detail), run_id))


def job_end(conn, run_id, ok, **detail):
    """Note how it ended. `detail`: numbers and short reasons, never titles."""
    if detail:
        job_note(conn, run_id, **detail)
    with conn:
        conn.execute("UPDATE job_runs SET finished_at = ?, ok = ? WHERE id = ?",
                     (iso(), int(bool(ok)), run_id))


# ---- one at a time, across processes ---------------------------------------
@contextlib.contextmanager
def lock(name, wait=0):
    """`with lock("x") as mine:`; mine is False if another process holds it and
    it did not become free within `wait` seconds. The kernel frees the lock when
    a process dies, so a crash never leaves it behind."""
    safe = re.sub(r"[^a-z0-9-]", "-", name.lower())
    fd = os.open(os.path.join(os.path.dirname(path()) or ".", f".lock-{safe}"),
                 os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o660)
    try:
        deadline = time.monotonic() + wait
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                mine = True
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    mine = False
                    break
                time.sleep(0.1)
        yield mine
    finally:
        os.close(fd)  # also releases the lock


def prune(conn, now=None):
    """Delete rows past their keep time. Returns {table: rows deleted}."""
    now = now or datetime.now(timezone.utc)
    out = {}
    for table, sql, days in RETENTION:
        with conn:
            out[table] = conn.execute(sql, (iso(now - timedelta(days=days)),)).rowcount
    return out
