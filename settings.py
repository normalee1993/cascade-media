"""Live, typed access to the settings.

webui/schema.py holds every setting's name, type, default and limits; this
module turns the text in os.environ into a value of that type. New code calls
value(KEY) inside the function that needs it, never into a module constant, so a
change saved in the web GUI takes effect on the next pass without a restart.

Importing this module layers the GUI-saved settings over the environment, so a
script started with `docker exec` sees the same values as the scheduler.
"""

import logging
import os

from webui import overlay, schema

overlay.apply()

log = logging.getLogger("settings")


def _parse(field, text):
    """`text` as the field's type; raises ValueError when it does not fit."""
    kind = field["type"]
    if kind == "bool":
        if text.lower() not in ("true", "false"):
            raise ValueError("not true or false")
        return text.lower() == "true"
    if kind in ("int", "float"):
        number = int(text) if kind == "int" else float(text)
        if number != number or number in (float("inf"), float("-inf")):
            raise ValueError("not a finite number")
        if "min" in field:
            number = max(number, field["min"])
        if "max" in field:
            number = min(number, field["max"])
        return number
    if kind in ("select", "mode"):
        for choice in field["choices"]:
            if text.lower() == choice.lower():
                return choice
        raise ValueError("not one of the choices")
    if kind == "list":
        # Same rule as the older env parsers: " #" starts a comment, "a#b" does not.
        return [part.strip() for part in text.split(" #")[0].split(",") if part.strip()]
    return text


def _empty(kind):
    return {"bool": False, "int": 0, "float": 0.0, "list": []}.get(kind, "")


def value(key):
    """The current value of a setting, typed by its entry in webui/schema.py.

    Empty, missing or unreadable text gives the default; numbers are clamped to
    the field's limits. A default of "" gives False, 0, 0.0, [] or "".
    Raises KeyError for a name that is not in the schema.
    """
    field = schema.FIELDS[key]
    text = (os.environ.get(key) or "").strip()
    if text:
        try:
            return _parse(field, text)
        except ValueError as e:
            shown = "(hidden)" if field["type"] == "secret" else repr(text[:60])
            log.error(f"Invalid {key}={shown}: {e}. Using the default.")
    default = str(field["default"]).strip()
    return _parse(field, default) if default else _empty(field["type"])


def problem(key):
    """Why the text of a setting can't be used, or None. value() gives the default
    then, which is wrong where the default would undo something."""
    text = (os.environ.get(key) or "").strip()
    try:
        if text:
            _parse(schema.FIELDS[key], text)
    except ValueError as e:
        return str(e)
    return None


def is_set(key):
    """True if the setting has any text of its own, from .env or the GUI."""
    return bool((os.environ.get(key) or "").strip())
