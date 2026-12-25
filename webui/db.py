"""Read-only questions of the settings page to the database.

A connection per call that can't write and never holds up the jobs. A panel
whose job has not run yet gets an empty list, so it can show its empty state.
"""

import json
import os
import sqlite3
from contextlib import closing
from urllib.parse import quote

import db

WAIT_SECONDS = 5


def ask(fn):
    """fn(conn) with such a connection, for the module that owns the tables. None
    while the table or the file is missing. Any other error goes up."""
    path = db.path()
    if not os.path.exists(path):
        return None
    with closing(sqlite3.connect(f"file:{quote(path)}?mode=ro", uri=True, timeout=WAIT_SECONDS)) as conn:
        try:
            return fn(conn)
        except sqlite3.OperationalError as e:
            if "no such table" in str(e):
                return None
            raise


def rows(sql, params=()):
    """The answer as a list of dicts; [] while the table or the file is missing."""
    def read(conn):
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute(sql, params)]
    return ask(read) or []


def _parsed(text):
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return None


def state(key, default=None):
    """One remembered fact of app_state."""
    found = rows("SELECT value FROM app_state WHERE key = ?", (key,))
    value = _parsed(found[0]["value"]) if found else None
    return default if value is None else value


def states(prefix):
    """{key without the prefix: value} of every fact whose key starts with `prefix`."""
    return {row["key"][len(prefix):]: _parsed(row["value"]) for row in
            rows("SELECT key, value FROM app_state WHERE substr(key, 1, ?) = ? ORDER BY key", (len(prefix), prefix))}
