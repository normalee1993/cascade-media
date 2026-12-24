"""The stars somebody gave on Trakt (or in Infuse, which sends them there).

A copy of Trakt's ratings in the table `trakt_ratings`, read by keep.py. Only
this module writes the table, and only housekeeping.py runs sync(): the
45-second loop never waits for Trakt.

Streaming apps send thumbs to Trakt as 3, 7 or 10 at exactly midnight UTC. They
are stored, but they are nobody's stars and never decide anything.
"""

STARS_ON_KEY = "stars.on_since"        # app_state: stars given before this moment do nothing
ACTIVITY_KEY = "trakt.ratings-seen"    # app_state: what Trakt said last about changes


def is_app_thumb(rating, rated_at):
    """True for a thumb of a streaming app: 3, 7 or 10 at exactly 00:00:00."""
    raise NotImplementedError


def note_mode(conn, mode):
    """Remember since when stars count: written when KEEP_MODE first leaves
    'off' (a dry run counts), forgotten when it goes back to 'off'."""
    raise NotImplementedError


def sync(conn, full=False):
    """Bring the table up to date. Returns counts:
    {"read": bool, "movies": n, "shows": n, "thumbs": n, "by_hand": n, "removed": n},
    or None if Trakt could not be read completely; then nothing was changed."""
    raise NotImplementedError


def hand_stars(conn):
    """The stars that may decide: {(media_type, ext_id): (rating, rated_at)}.

    media_type 'movie' with the TMDB id or 'show' with the TVDB id; only stars
    given by hand since `stars.on_since`, and not removed since."""
    raise NotImplementedError


def old_hand_stars(conn):
    """Stars given by hand before that moment, same shape as hand_stars()."""
    raise NotImplementedError
