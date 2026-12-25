"""New shows: what the chosen numbers mean for an example, for every choice, so the
page can show it before anything is saved."""

import season_starts

EPISODES = 8  # of each season of the example


def _examples(req):
    """{"episodes": 8, "text": {"<first>-<last>-<previews>": sentence}}; more first episodes read like all of them."""
    return 200, {"episodes": EPISODES, "text": {
        f"{first}-{last:d}-{previews:d}": season_starts.describe(season_starts.Choice(first, last, previews),
                                                                 episodes=EPISODES)
        for first in range(EPISODES + 1) for last in (False, True) for previews in (False, True)}}


GET = {"/api/shows/examples": _examples}
POST = {}
