#!/usr/bin/env python3
"""Small background jobs, each with its own rhythm.

The scheduler starts this script after every poll, as its own process with a
time limit, so that a slow Trakt can not hold up hearts or playback. A step that
fails is logged and the next one still runs. Two of these at once do each job
only once (db.claim_every).
"""

STEPS = ()  # (name, seconds between two runs or 0 for every time, time limit in seconds, fn(conn))


def run(conn, steps=None):
    """Run what is due. Returns {name: "ok" | "failed" | "not due"}."""
    raise NotImplementedError


def main(argv):
    raise NotImplementedError


if __name__ == "__main__":
    import sys
    sys.exit(main(sys.argv))
