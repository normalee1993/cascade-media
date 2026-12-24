"""Small client for Maintainerr (MAINTAINERR_URL, no key). Reads its rules and
collections and can start a rule run. It never adds a title to a collection:
nothing could save such a title any more.
"""


def configured():
    """True if MAINTAINERR_URL is set."""
    raise NotImplementedError


def rules():
    """The active rule group per type, or None if it could not be read:
    {"movie": {"group_id", "collection_id", "keep_days", "notice_days", "tags": set()}, "show": {...}}.

    keep_days: the longest "added before N days" rule. tags: every tag a rule
    names. A type without a group is missing."""
    raise NotImplementedError


def run_rules(media_type):
    """Start the rule run of 'movie' or 'show'. True if it started, False if one
    is running already or it did not work (try again in the next pass)."""
    raise NotImplementedError


def collection_items(media_type):
    """What is in "Leaving Soon": a list of {"ext_id", "title", "added_at", "size"}
    (TMDB id for films, TVDB id for shows), or None if it could not be read."""
    raise NotImplementedError


def validation_report():
    """[(level, label, detail)] like favorites.validation_report(); [] without a URL."""
    raise NotImplementedError
