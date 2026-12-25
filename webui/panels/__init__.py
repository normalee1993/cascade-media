"""One file per panel of the settings page.

Each module offers GET = {path: fn} and POST = {path: fn}. server.py calls
fn(req) after the password and the cross-site check and sends what it returns,
(status code, data), as JSON. Titles are sent as plain text.

A GET only reads our own database and memory. Whatever asks an outside service
is a POST, except the lookups of names and the Trakt status, which are cached.
Nothing in here may import trakt_discovery (it freezes the settings when it is
loaded) or anything heavy.
"""

from . import estimator, keep, lookup, people, queue, shows, status, trakt

MODULES = (status, trakt, keep, shows, queue, estimator, people, lookup)
