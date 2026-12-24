"""GUI settings overlay.

The container's environment (.env via docker compose, or the Unraid template)
is fixed when the container is created. Settings saved from the web GUI live in
a small JSON file next to the SQLite DB and are layered ON TOP of that
environment by apply(), which every entrypoint calls before it reads any
configuration:

    scheduler.py         -> once at start (its own settings need a restart)
    media_automation.py  -> every poll / webhook / docker-exec run
    trakt_discovery.py   -> every discovery / docker-exec run

So a saved setting reaches poll and discovery runs on their next cycle, and the
scheduler itself after a restart (the GUI has a button for that).

One thing beats a saved setting: `--dry-run` on the command line. Without it a
DRY_RUN saved in the GUI would silently win over `docker exec -e DRY_RUN=true`.

Stdlib only, and it never raises: a missing or corrupt file means "no
overrides", so a bad GUI file can't stop the automation from starting.
"""

import json
import os
import sys
import tempfile
import threading

# Never taken from the GUI file, even if someone hand-edits it in:
#  - WEBUI_*: the GUI must not be able to change its own password or port
#  - WEBHOOK_PORT / DATA_DIR: baked into the container's port + volume mapping
#  - DB_PATH / CONFIG_OVERRIDES_PATH: decide where this very file lives
PROTECTED_KEYS = frozenset({
    "WEBUI_PASSWORD", "WEBUI_PORT", "WEBUI_ENABLED",
    "WEBHOOK_PORT", "DATA_DIR", "DB_PATH", "CONFIG_OVERRIDES_PATH",
    "_CASCADE_ENV_BASE",
})

_lock = threading.Lock()
# The value each overridden key had in the real environment before the first
# apply() touched it (None = was unset). Lets the GUI show ".env" values and
# restore them when an override is removed.
_base = {}


def overrides_path():
    explicit = os.environ.get("CONFIG_OVERRIDES_PATH", "").strip()
    if explicit:
        return explicit
    db_path = os.environ.get("DB_PATH", "/data/media_automation.db")
    return os.path.join(os.path.dirname(db_path) or ".", "gui_settings.json")


def _usable(key, value):
    return (isinstance(key, str) and isinstance(value, str)
            and key.isupper() and key not in PROTECTED_KEYS
            and "\x00" not in value and "\n" not in value and "\r" not in value)


def load():
    """Return the saved overrides as {KEY: "value"}; {} if none/unreadable."""
    path = overrides_path()
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        print(f"WARNING: ignoring unreadable GUI settings file {path}: {e}", file=sys.stderr)
        return {}
    if not isinstance(data, dict):
        print(f"WARNING: ignoring malformed GUI settings file {path}", file=sys.stderr)
        return {}
    return {k: v for k, v in data.items() if _usable(k, v)}


_BASE_ENV = "_CASCADE_ENV_BASE"


def _sync(overrides):
    """Make os.environ reflect `overrides`: set each one, and put back the base
    value of any key that used to be overridden but no longer is. The base map
    is mirrored into an env var so it survives into child runs and across the
    scheduler re-exec'ing itself (both inherit the already-overlaid env)."""
    with _lock:
        try:
            inherited = json.loads(os.environ.get(_BASE_ENV, "") or "{}")
        except ValueError:
            inherited = {}
        if isinstance(inherited, dict):
            for key, value in inherited.items():
                if isinstance(key, str) and (value is None or isinstance(value, str)):
                    _base.setdefault(key, value)
        for key in list(_base):
            if key not in overrides:
                original = _base.pop(key)
                if original is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = original
        for key, value in overrides.items():
            _base.setdefault(key, os.environ.get(key))
            os.environ[key] = value
        os.environ[_BASE_ENV] = json.dumps(_base)


def apply():
    """Layer the saved overrides onto os.environ, then the --dry-run flag.
    Idempotent; never raises."""
    try:
        overrides = load()
        _sync(overrides)
        return overrides
    except Exception as e:  # config loading must never take the app down
        print(f"WARNING: could not apply GUI settings: {e}", file=sys.stderr)
        return {}
    finally:
        if "--dry-run" in sys.argv[1:]:
            os.environ["DRY_RUN"] = "true"


def base_value(key):
    """What `key` is in the container's own environment (None = unset),
    ignoring any GUI override."""
    with _lock:
        if key in _base:
            return _base[key]
    return os.environ.get(key)


def save(overrides):
    """Atomically replace the overrides file and bring this process's
    os.environ in line, so child runs started from now on inherit it:
    new/changed overrides are set, removed ones fall back to the base value."""
    clean = {k: v for k, v in overrides.items() if _usable(k, v)}
    path = overrides_path()
    directory = os.path.dirname(path) or "."
    fd, tmp = tempfile.mkstemp(prefix=".gui_settings.", suffix=".tmp", dir=directory)
    try:
        os.fchmod(fd, 0o660)  # holds API keys: owner+group only, like the DB
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(clean, f, indent=2, sort_keys=True)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise

    _sync(clean)
    return clean
