#!/usr/bin/env python3
"""Stars and hearts decide what stays (v1.14.0).

Reads the hearts in Jellyfin, the `favorites` tags written by hand and the stars
in `trakt_ratings`, comes to one verdict per title, and writes it as tags to
Radarr and Sonarr. A cleanup tool (Maintainerr) reads the tags. This module
never deletes media.

favorites.py keeps its own job (a new heart protects and upgrades); this module
uses its functions and favorites.py never imports this one.

Runs as a step of the 45-second loop in the scheduler, after `favorites`.
Everything it knows is in `keep_signals` and `keep_titles`; it survives a crash
at any point, because what it is about to do is stored first.

Usage: python keep.py status | preview | old-stars | confirm | undo
"""

LEAVE_TAG = "leave-early"


def mode():
    """'off', 'dry-run' or 'on'. 'on' counts as 'dry-run' while DRY_RUN or
    FAVORITES_DRY_RUN is set, because the same titles are changed."""
    raise NotImplementedError


def verdict(hearts, tag_since, star, threshold, owner):
    """The decision for one title. Pure.

    hearts: {account: since} of the hearts that are on; tag_since: when a
    hand-written tag was first seen, or None; star: (rating, rated_at) or None;
    threshold: 1-10 or None (stars give no signal); owner: account of the
    star-giver or None. Times are ISO texts in UTC.
    Returns (verdict, reason, since): 'keep', 'let_go' or 'none'; reason is one
    of 'heart', 'heart-other', 'tag', 'star', 'low-star', ''."""
    raise NotImplementedError


def may_leave_early(tag_labels, container_number, owner_number):
    """True if every request tag belongs to the container or the star-giver and
    there is at least one. Any tag we don't know: False. Pure."""
    raise NotImplementedError


def check(conn, session=None, stop_event=None, force=False):
    """One pass. Returns a summary {"kept", "leaving", "released", "hearts_off",
    "moved", "held", "failed": lists of titles, "dry_run": bool}, or None when
    switched off or not due yet."""
    raise NotImplementedError


def place_films(conn, session=None, dry=False):
    """Put every film on the profile it belongs to. Returns {"moved": [...],
    "held": bool}, or None if a list could not be read (nothing was changed)."""
    raise NotImplementedError


def validation_report(session=None):
    """[(level, label, detail)] like favorites.validation_report(); [] when off."""
    raise NotImplementedError


def main(argv):
    raise NotImplementedError


if __name__ == "__main__":
    import sys
    sys.exit(main(sys.argv))
