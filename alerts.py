"""Alerts that remember across restarts, and the watch for silent stops.

FRAME: signatures are fixed, bodies are written by the builder of this module.
"""


def deliver(subject, message, cfg=None, send_email=None):
    """Send to every configured channel now. Returns {"webhook": ..., "email": ...}."""
    raise NotImplementedError


def notify(conn, key, subject, message, repeat_hours=72):
    """Send one alert for `key`, then stay quiet until `repeat_hours` have passed."""
    raise NotImplementedError


def resolve(conn, key, subject=None, message=None):
    """The trouble behind `key` is over: forget it, and say so once if an alert was sent."""
    raise NotImplementedError


def tick(conn, api, playback=None, now=None):
    """Look for silent stops. Called every 15 minutes by the scheduler's watchdog thread. Never raises."""
    raise NotImplementedError
