"""The Trakt account: is it connected, and the sign-in with a code."""

from .. import trakt_auth


def _status(req):
    return 200, trakt_auth.status()


def _connect(req):
    ok, message = trakt_auth.start()
    return 200 if ok else 400, {"ok": ok, "message": message, "trakt": trakt_auth.status()}


def _cancel(req):
    trakt_auth.cancel()
    return 200, {"trakt": trakt_auth.status()}


GET = {"/api/trakt": _status}
POST = {"/api/trakt/connect": _connect, "/api/trakt/cancel": _cancel}
