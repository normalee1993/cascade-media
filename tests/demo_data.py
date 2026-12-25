"""A small database full of invented titles: for the tests of the settings page
and for a preview container that knows nobody's real library.

    python tests/demo_data.py <folder>            writes <folder>/media_automation.db
    python tests/demo_data.py <folder> --live     the same after the stars were switched on for real
    python tests/demo_data.py <folder> --serve    writes it and shows the page, without the scheduler:
                                                  the scheduler would look at the (missing) services
                                                  and clear the list of what it would do. With --live
                                                  the page shows the parts as live

--serve needs WEBUI_PASSWORD. Every table that exists in the code has at least
one row; tests/test_webui_panels.py fails when a later release forgets its own.
"""

import json
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

ANNA, BEN = "a11a0000000000000000000000000001", "be110000000000000000000000000002"
SERVICES_PORT = 19191           # inside the preview container, see serve()
READY = "CASCADE_DEMO_READY"
PROFILES = ("Example WEB 2160p", "Example Remux 2160p")

# What each part of the database is about, so that a test can look for it on the page.
WOULD_KEEP = "The Copper Lighthouse"
WOULD_LEAVE = "Ninety Paper Boats"
WOULD_BE_HELD = "Orchard of Folded Glass"
WOULD_MOVE = "A Clockmaker's Winter"
KEPT = "Salt and Static"          # the newest decision in the live database
OLDEST = "The Quiet Cartographer"  # decision number 21 and later: no longer listed
HELD = ("Moss on the Moon", "Tin Whistle Summer", "Letters to a Glacier")
HEART_GONE = "The Umbrella Orchestra"
PROFILE_HELD = "Marble and Rain"
COUNTS = {"heart": 5, "star": 2, "hand": 1, "leave_early": 3}
REPEATED = "Seven Borrowed Umbrellas"      # removed from the queue
OLD_REPEAT = "The Long Way to the Harbour"  # removal number 21: no longer listed
REFUSED = "Lanterns over Linden Street"    # waits for its hour
WOULD_REMOVE = "The Paper Aeroplane Club"  # only noted, by a dry run
SINCE_STOPPED = "Nobody Feeds the Heron"   # only noted, after the brake
WATCHED = "The Night Ferry Club"           # in the viewing log


def _ago(now, **kwargs):
    return (now - timedelta(**kwargs)).astimezone(timezone.utc).replace(microsecond=0).isoformat()


def path_in(folder):
    return os.path.join(folder, "media_automation.db")


def _create(folder):
    """Every table, made by the functions that own them."""
    path = path_in(folder)
    with patch.dict(os.environ, {"DB_PATH": path}):
        import db
        import favorites
        import media_automation
        import taste_profile
        import trakt_discovery
        with patch.object(media_automation, "DB_PATH", path), patch.object(trakt_discovery, "DB_PATH", path):
            media_automation.init_db().close()
            trakt_discovery.init_db().close()
        conn = db.connect()
        favorites.ensure_schema(conn)
        taste_profile.ensure_metadata_table(conn)
    return conn


def _insert(conn, table, *rows):
    for row in rows:
        conn.execute(f"INSERT INTO {table} ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})", list(row.values()))


def _state(conn, now, facts):
    _insert(conn, "app_state", *({"key": key, "value": json.dumps(value),
                                  "updated_at": _ago(now)} for key, value in facts.items()))


def _title(ext, title, verdict, reason, decided, **more):
    row = {"media_type": "movie" if ext < 5000 else "show", "ext_id": ext, "arr_id": ext % 1000, "title": title,
           "verdict": verdict, "reason": reason, "kept_since": decided if verdict == "keep" else None,
           "decided_at": decided, "applied_at": decided, "tag_owner": "container" if verdict == "keep" else None,
           "held": None, "check_after": None, "attempts": 0, "last_error": None}
    return {**row, **more}


def build(folder, live=False, now=None):
    """Write the database. Returns its path."""
    now = now or datetime.now(timezone.utc)
    os.makedirs(folder, exist_ok=True)
    conn = _create(folder)
    with conn:
        # ---- the older tables
        _insert(conn, "processed_series",
                {"sonarr_id": 1, "title": KEPT, "processed_at": _ago(now, days=9), "status": "done"})
        _insert(conn, "unlocked_seasons",
                {"sonarr_id": 1, "season_number": 2, "unlocked_by": "watched", "unlocked_at": _ago(now, days=2)})
        _insert(conn, "priority_boosts", {"sonarr_id": 1, "season_number": 2, "boosted_at": _ago(now, days=2)})
        _insert(conn, "episode_boosts",
                {"sonarr_id": 1, "season_number": 2, "episode_number": 3, "boosted_at": _ago(now, days=1)})
        _insert(conn, "season_starts",
                {"sonarr_id": 2, "season_number": 1, "title": "Example Show 1", "kind": "start", "first_count": 2,
                 "wanted": "[1, 2]", "known_total": 8, "start_complete": 1, "state": "waiting",
                 "started_at": _ago(now, days=1)})
        _insert(conn, "favorite_items",
                {"media_type": "movie", "ext_id": 1001, "arr_id": 1, "title": WOULD_KEEP, "favorited_by": "Anna",
                 "action": "upgraded", "processed_at": _ago(now, days=3), "searched_at": _ago(now, days=3),
                 "priority_state": "done", "priority_at": _ago(now, days=3)})
        _insert(conn, "trakt_tokens",
                {"id": 1, "access_token": "demo-access-token", "refresh_token": "demo-refresh-token",
                 "expires_at": _ago(now, days=-6, hours=-2), "created_at": _ago(now, days=1)})
        _insert(conn, "trakt_discovered",
                {"media_type": "movie", "trakt_id": 71001, "tmdb_id": 1001, "title": WOULD_KEEP, "source": "trending",
                 "discovered_at": _ago(now, days=12), "action": "requested", "rating": 7.8})
        _insert(conn, "trakt_request_log",
                {"media_type": "movie", "tmdb_id": 1001, "title": WOULD_KEEP, "source": "trending",
                 "requested_at": _ago(now, days=12)})
        _insert(conn, "ai_title_metadata",
                {"tmdb_id": 1001, "media_type": "movie", "title": WOULD_KEEP, "keywords": '["lighthouse"]',
                 "cast_names": '["Example Actor"]', "directors": '["Example Director"]', "runtime": 104,
                 "collected_at": _ago(now, days=1)})

        # ---- runs and problems
        _insert(conn, "job_runs",
                {"job": "discovery", "started_at": _ago(now, days=1, hours=9), "finished_at": _ago(now, days=1, hours=8.9),
                 "ok": 0, "detail": '{"reason": "timeout"}'},
                {"job": "discovery", "started_at": _ago(now, hours=9), "finished_at": _ago(now, hours=9, seconds=-195),
                 "ok": 1, "detail": '{"requested": 4}'},
                {"job": "something-else", "started_at": _ago(now, hours=1), "finished_at": _ago(now, hours=1),
                 "ok": 0, "detail": "{}"})
        _state(conn, now, {"alert:service-radarr": {"first": _ago(now, hours=5), "last": _ago(now, hours=5), "sent": 1},
                             "alerts.sent": [_ago(now, hours=5)], "alerts.last-tick": _ago(now, minutes=4),
                             "service:radarr": {"ok": _ago(now, hours=8), "down": _ago(now, hours=8),
                                                "problem": "no connection"},
                             "service:sonarr": {"ok": _ago(now, minutes=4), "down": None, "problem": ""}})

        # ---- stars and hearts
        for number, (ext, title, rating) in enumerate(((1001, WOULD_KEEP, 9), (1002, WOULD_LEAVE, 4))):
            _insert(conn, "trakt_ratings",
                    {"media_type": "movie", "trakt_id": 71000 + number, "tmdb_id": ext, "title": title, "rating": rating,
                     "rated_at": _ago(now, hours=5), "is_thumb": 0, "hand_rating": rating,
                     "hand_rated_at": _ago(now, hours=5), "changed_at": _ago(now, hours=5)})
        _insert(conn, "keep_signals",
                *({"media_type": "movie", "ext_id": ext, "source": "heart", "account": account, "state": "on",
                   "since": _ago(now, days=20), "gone_since": gone, "seen_at": _ago(now, minutes=1)}
                  for ext, account, gone in ((1003, ANNA, None), (1090, ANNA, _ago(now, minutes=50)),
                                             (1091, BEN, _ago(now, minutes=50)))))
        _insert(conn, "keep_titles", *_decisions(now, live))
        _insert(conn, "queue_guard", *_downloads(now, live))
        _state(conn, now, {"estimator:inputs": _space(now, live)})
        if live:
            _insert(conn, "watch_events", *_plays(now))   # in the other one nobody is recorded
            _state(conn, now, {
                "viewing:trakt": {"person": ANNA, "read_at": _ago(now, minutes=35), "full_at": _ago(now, hours=9)},
                "queue-guard:stopped": {"at": _ago(now, minutes=40), "count": 5},
                "keep:hearts-held": [["movie", 1090, "heart", ANNA], ["movie", 1091, "heart", BEN]],
                "keep:profiles-held": {"why": "many", "films": [[1300 + n, PROFILE_HELD if not n else f"Example Film {n}",
                                                                 "to" if n % 2 else "from"] for n in range(11)]}})
        else:
            _state(conn, now, {"keep:preview": {"at": _ago(now, minutes=3), "films": [WOULD_MOVE], "titles": [
                {"media_type": "movie", "ext_id": 1001, "title": WOULD_KEEP, "verdict": "keep", "reason": "star",
                 "held": None},
                {"media_type": "movie", "ext_id": 1002, "title": WOULD_LEAVE, "verdict": "leave_early",
                 "reason": "low-star", "held": None},
                {"media_type": "show", "ext_id": 5009, "title": WOULD_BE_HELD, "verdict": "leave_early",
                 "reason": "low-star", "held": "leaving"}]}})
    conn.close()
    return path_in(folder)


def _decisions(now, live):
    """25 finished decisions, the newest first: 8 kept, 3 leaving early, 14 whose
    protection ended. In the live database a brake holds back three more."""
    kept = ["star", "heart", "heart", "heart", "heart-other", "heart", "star", "tag"]
    rows = [_title(5100 + n, KEPT if not n else f"Example Show {n}", "keep", reason, _ago(now, hours=2 + n),
                   tag_owner="hand" if reason == "tag" else "container") for n, reason in enumerate(kept)]
    rows += [_title(1100 + n, f"Example Film {40 + n}", "leave_early", "low-star", _ago(now, hours=20 + n))
             for n in range(3)]
    rows += [_title(1200 + n, OLDEST if n == 13 else f"Example Film {60 + n}", "none", "", _ago(now, days=3 + n))
             for n in range(14)]
    if live:
        rows += [_title(1400 + n, title, "leave_early", "low-star", _ago(now, minutes=30), applied_at=None, held="leaving")
                 for n, title in enumerate(HELD)]
        rows += [_title(1090, HEART_GONE, "keep", "heart", _ago(now, days=20)),
                 _title(1091, "Example Film 91", "keep", "heart", _ago(now, days=20))]
        # The two above are kept by a heart as well.
        rows = [row for row in rows if row["ext_id"] not in (5101, 5102)]
    return rows


def _download(number, title, reason, seen, **more):
    show = number % 2
    row = {"app": "sonarr" if show else "radarr", "download_id": f"demo-download-{number}", "arr_id": 1 + number,
           "episode_ids": "[11, 12]" if show else None, "title": title,
           "release": f"{title.replace(' ', '.')}.2160p.WEB-DL-DEMO", "indexer": "Example Indexer",
           "size_bytes": 4_000_000_000, "reason": reason,
           "detail": "the same release as the file you have" if reason == "repeat" else
           "Not an upgrade for existing movie file. Existing quality: Remux-2160p. New Quality WEBDL-2160p.",
           "first_seen": seen, "last_seen": seen, "dry": 0, "removed_at": None, "released_at": None}
    return {**row, **more}


def _downloads(now, live):
    """The dry run found two, one of them still has time. In the live database 21 were
    removed, one waits, and the brake has stopped the rest."""
    if not live:
        return [_download(1, WOULD_REMOVE, "repeat", _ago(now, hours=3), dry=1),
                _download(2, "Example Film 2", "refused", _ago(now, minutes=20), dry=1)]
    rows = [_download(10 + n, REPEATED if not n else OLD_REPEAT if n == 20 else f"Example Download {n}",
                      "refused" if n % 3 else "repeat", _ago(now, hours=2 + 4 * n), removed_at=_ago(now, hours=1 + 4 * n))
            for n in range(21)]
    return rows + [_download(40, REFUSED, "refused", _ago(now, minutes=25)),
                   _download(41, SINCE_STOPPED, "repeat", _ago(now, minutes=30), dry=1),
                   # A dry run of last week is no news any more.
                   _download(42, WOULD_REMOVE, "repeat", _ago(now, days=7), dry=1)]


def _play(now, number, person, source, days, **more):
    """One row of the viewing log: an episode of 48 minutes, watched to its end."""
    row = {"id": number, "person": person, "source": source, "source_ref": f"demo-play-{number}", "media_type": "episode",
           "tmdb_id": 61001, "season": 1, "episode": number, "title": WATCHED, "episode_title": f"Example Episode {number}",
           "year": 2024, "item_id": f"demo-item-{number}", "series_item_id": "demo-series-1", "started_at": _ago(now, days=days),
           "ended_at": _ago(now, days=days, minutes=-47), "time_quality": "exact", "minutes": 46.5, "runtime_min": 48.0,
           "max_pct": 97.0, "app": "Example Player", "device": "Example TV", "is_open": 0, "last_seen_at": None,
           "last_position": None, "removed": 0, "dup_of": None, "looked_up_at": None, "created_at": _ago(now, days=days)}
    if source == "trakt":  # knows neither minutes nor devices, and has no seconds
        row.update({"item_id": None, "series_item_id": None, "ended_at": None, "time_quality": "minute", "minutes": None,
                    "runtime_min": None, "max_pct": None, "app": None, "device": None})
    return {**row, **more}


def _plays(now):
    """Anna: one play that is going on, three that ended, and Trakt with one of them
    again, two of its own and a season that was marked in one go. Ben: one film."""
    return [_play(now, 1, ANNA, "jellyfin", 0, started_at=_ago(now, minutes=25), ended_at=None, minutes=24.5, max_pct=51.0,
                  is_open=1, last_seen_at=_ago(now), last_position=24.5),
            *(_play(now, n, ANNA, "jellystat", n) for n in (2, 3, 4)),
            _play(now, 5, ANNA, "trakt", 2, episode=2, started_at=None, ended_at=_ago(now, days=2, minutes=-47), dup_of=2),
            *(_play(now, n, ANNA, "trakt", 30 * n, tmdb_id=61002, title="Example Show 2") for n in (6, 7)),
            *(_play(now, n, ANNA, "trakt", 900, tmdb_id=61003, title="Example Show 3", episode=n - 7, time_quality="bulk")
              for n in range(8, 14)),
            _play(now, 14, BEN, "jellyfin", 5, media_type="movie", tmdb_id=1001, season=None, episode=None, title=WOULD_KEEP,
                  episode_title=None, series_item_id=None, runtime_min=104.0, minutes=52.0, max_pct=50.0)]


def _space(now, live):
    """What the storage estimator has read. In the live database Maintainerr did not answer the last time."""
    today = now.date()
    films = [[1000 + n, (today - timedelta(days=4 * n)).isoformat(), 0.014, "kept" if n % 9 == 0 else ""] for n in range(60)]
    shows = [[5000 + n, (today - timedelta(days=5 * n)).isoformat(), 0.045, "running" if n % 3 == 0 else ""]
             for n in range(40)]
    return {"read_at": _ago(now, hours=7 if live else 1), "stale": ["Maintainerr"] if live else [], "free_tb": 21.5, "total_tb": 72.0,
            "film_gb_by_profile": {PROFILES[0]: {"gb": 14.2, "count": 60}, PROFILES[1]: {"gb": 61.0, "count": 12}},
            "film_gb_by_quality": {"Remux-2160p": {"gb": 61.0, "count": 12}, "WEBDL-2160p": {"gb": 14.2, "count": 60}},
            "picks_known": True, "picks_user": "3", "film_profile": PROFILES[0], "kept_profile": PROFILES[1], "film_picks": films, "show_picks": shows,
            "shows": [[5.5, 8, 2], [4.0, 10, 0], [6.0, 6, 4]], "ended_share": 0.6, "other_films_tb_month": 0.9,
            "other_shows_tb_month": 0.7, "keep": {} if live else {"films": 180, "shows": 180},
            "notice": {} if live else {"films": 30, "shows": 30}, "running_shows_leave": None if live else True,
            "scheduled": None if live else {"films": [[1050, (today + timedelta(days=9)).isoformat(), 0.014]], "shows": []}}


def serve(folder, live=False):
    """The page alone, with small invented services behind it, until it is stopped."""
    from tests import webui_fixtures
    if os.environ.get(READY) != folder:
        # Modules read settings once, when they are loaded. Start again with the
        # settings in place; the restart button on the page does the same.
        services = f"http://127.0.0.1:{SERVICES_PORT}"
        for key, value in {**webui_fixtures.SCENES["live" if live else "demo"].settings, "DB_PATH": path_in(folder),
                           "JELLYFIN_URL": services, "JELLYFIN_API_KEY": webui_fixtures.KEY,
                           "RADARR_URL": services, "RADARR_API_KEY": webui_fixtures.KEY}.items():
            os.environ.setdefault(key, value)
        os.environ[READY] = folder
        os.execv(sys.executable, [sys.executable, *sys.argv])

    from webui import overlay, server
    stop = []
    for number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(number, lambda *_: stop.append(1))
    webui_fixtures.Services(SERVICES_PORT)
    overlay.apply()
    webui_fixtures.note_poll()
    if server.start() is None:
        sys.exit("The page did not start. Is WEBUI_PASSWORD set?")
    print(f"The page is on port {os.environ.get('WEBUI_PORT') or server.DEFAULT_PORT}. Everything on it is invented.",
          flush=True)
    while not stop:
        time.sleep(0.5)
    server.exec_restart_if_requested()


def main(argv):
    folders = [arg for arg in argv[1:] if not arg.startswith("--")]
    if len(folders) != 1 or set(argv[1:]) - set(folders) - {"--live", "--serve"}:
        print(__doc__)
        return 2
    os.umask(0o007)
    if os.path.exists(path_in(folders[0])):
        if "--serve" not in argv:  # never add invented titles to a database that is there already
            print(f"{path_in(folders[0])} exists already. Nothing was changed.")
            return 1
    else:
        build(folders[0], live="--live" in argv)
    if "--serve" in argv:
        serve(folders[0], live="--live" in argv)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
