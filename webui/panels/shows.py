"""New shows: what the chosen numbers mean for an example, for every choice, so the
page can show it before anything is saved."""

import sqlite3

import estimator
import season_starts

from .. import db

EPISODES = 8  # of each season of the example


def _episode_gb():
    """The size of an episode in this library, or None before the storage estimator has looked."""
    try:
        return estimator.episode_gb(db.state(estimator.STATE_KEY))
    except sqlite3.Error:
        return None


def _examples(req):
    """{"episodes": 8, "text": {"<first>-<last>-<previews>": sentence}}; more first episodes read like all of them."""
    size = _episode_gb()
    return 200, {"episodes": EPISODES, "text": {
        f"{first}-{last:d}-{previews:d}": season_starts.describe(season_starts.Choice(first, last, previews),
                                                                 episodes=EPISODES, episode_gb=size)
        for first in range(EPISODES + 1) for last in (False, True) for previews in (False, True)}}


GET = {"/api/shows/examples": _examples}
POST = {}
