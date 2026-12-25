"""The storage estimator: the formula, reading the services, the cache and the
two sentences for the page. All titles, sizes and addresses are invented."""

import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
import estimator
import media_automation as ma

NOW = datetime(2027, 6, 30, 12, tzinfo=timezone.utc)
TODAY = NOW.date()
GB, TB = 10**9, 10**12


def ago(days):
    return (NOW - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------- formula
BASE = dict(free_tb=10, films_per_week=7, shows_per_week=0, film_gb=10, show_start_gb=0, show_rest_gb=0,
            other_tb_month=1, keep_days_films=60, keep_days_shows=60, opened_share=0, months=12,
            start=date(2027, 1, 31))


class FormulaTests(unittest.TestCase):
    def check(self, free, full, month, level, picks=0.3, total=1.3, **changed):
        out = estimator.estimate(**{**BASE, **changed})
        self.assertEqual(len(out["free_tb"]), len(free))
        for got, want in zip(out["free_tb"], free):
            self.assertAlmostEqual(got, want, delta=0.05)
        self.assertEqual((out["full_after_months"], out["full_month"]), (full, month))
        self.assertAlmostEqual(out["picks_tb_month"], picks, delta=0.05)
        self.assertAlmostEqual(out["total_tb_month"], total, delta=0.05)
        if level is None:
            self.assertIsNone(out["unopened_level_tb"])
        else:
            self.assertAlmostEqual(out["unopened_level_tb"], level, delta=0.05)

    def test_films_only(self):
        self.check([10.0, 8.7, 7.4, 6.1, 5.1, 4.1, 3.1, 2.1, 1.1, 0.1, -0.9, -1.9, -2.9], 10, "2027-11", 0.9)

    def test_what_is_there_now_leaves_on_its_day(self):
        self.check([10.0, 10.7, 10.4, 9.1, 8.1, 7.1, 6.1, 5.1, 4.1, 3.1, 2.1, 1.1, 0.1], None, None, 0.9,
                   existing=[(30, 2.0), (31, 1.0), (None, 5)])

    def test_kept_for_ever_has_no_level(self):
        self.check([10.0, 8.7, 7.4, 6.1, 4.8, 3.5, 2.2, 0.9, -0.4, -1.7, -3.0], 8, "2027-09", None,
                   keep_days_films=0, months=10)

    def test_shows_that_get_opened(self):
        self.check([10.0, 8.4, 6.8, 5.2, 3.7, 2.3, 1.1], None, None, 0.5, picks=0.61, total=1.61,
                   films_per_week=0, shows_per_week=7, show_start_gb=10, show_rest_gb=20, opened_share=.5,
                   ended_share=.5, months=6)

    def test_months_over_the_end_of_a_year(self):
        flat = dict(films_per_week=0, other_tb_month=1)
        for start, free, month in ((date(2027, 12, 31), 0.5, "2028-01"), (date(2027, 11, 30), 0.5, "2027-12"),
                                   (date(2027, 1, 1), 10.5, "2027-12"), (date(2027, 1, 1), 11.5, "2028-01"),
                                   (date(2027, 12, 1), -1, "2027-12")):
            out = estimator.estimate(**{**BASE, **flat, "start": start, "free_tb": free})
            self.assertEqual(out["full_month"], month, (start, free))

    def test_today_must_be_given(self):
        with self.assertRaises(TypeError):
            estimator.estimate(**{k: v for k, v in BASE.items() if k != "start"})

    def test_films_and_shows_have_their_own_notice(self):
        self.check([10.0, 8.7, 7.4, 6.1, 5.1, 4.1, 3.1, 2.1, 1.1, 0.1, -0.9, -1.9, -2.9], 10, "2027-11", 0.9,
                   notice_days_shows=90)
        shows = dict(films_per_week=0, shows_per_week=7, show_start_gb=10)
        self.assertEqual(estimator.estimate(**{**BASE, **shows, "notice_days_shows": 90})["unopened_level_tb"], 1.5)

    def test_an_opened_film_becomes_the_big_copy_that_stays(self):
        """Half of 30.4 films a month: 0.15 TB that leaves again, and 0.76 TB that does not."""
        self.check([10.0, 8.1, 6.2, 4.3, 2.5, 0.7, -1.0], 6, "2027-07", 0.5, picks=0.91, total=1.91,
                   opened_share=.5, kept_film_gb=50, months=6)

    def test_running_shows_that_never_leave_leave_no_level(self):
        out = estimator.estimate(**{**BASE, "running_shows_leave": False})
        self.assertIsNone(out["unopened_level_tb"])


class LongestKeepTests(unittest.TestCase):
    INPUTS = {k: v for k, v in BASE.items() if not k.startswith("keep_days") and k != "months"}

    def test_the_longest_that_fits_and_no_longer(self):
        inputs = {**self.INPUTS, "other_tb_month": 0.3}
        days = estimator.longest_keep(24, **inputs)

        def full(keep):
            return estimator.estimate(keep_days_films=keep, keep_days_shows=keep, months=36,
                                      **inputs)["full_after_months"]
        self.assertGreaterEqual(full(days), 24)
        self.assertLess(full(days + 10), 24)

    def test_not_possible(self):
        self.assertIsNone(estimator.longest_keep(24, **self.INPUTS))

    def test_the_end_of_the_range(self):
        self.assertEqual(estimator.longest_keep(24, **{**self.INPUTS, "free_tb": 900}), 730)

    def test_what_is_there_may_depend_on_the_keep_time(self):
        inputs = {**self.INPUTS, "films_per_week": 0, "free_tb": 5}
        self.assertEqual(estimator.longest_keep(8, existing=lambda keep: [(keep, 5)], **inputs), 180)


class ShowSizeTests(unittest.TestCase):
    SHOWS = [[2, 8, 1], [4, 3, 0]]  # GB per episode, first season, later seasons

    def test_sizes(self):
        for first, last, previews, want in (
                (2, False, False, (6, 8)),      # (4 + 8) / 2, rest (12 + 4) / 2
                (2, False, True, (7, 8)),
                (4, True, True, (12, 3)),       # 6 + 3 episodes, the short season is complete
                (0, False, True, (15, 0)), (0, True, False, (14, 0)), (10, False, False, (14, 0))):
            with self.subTest(first=first, last=last, previews=previews):
                self.assertEqual(estimator.show_sizes(self.SHOWS, first, last, previews), want)

    def test_no_shows_is_not_zero(self):
        self.assertIsNone(estimator.show_sizes([], 2, False, True))


# ---------------------------------------------------------------- services
class Answer:
    status_code, headers, text = 200, {}, ""

    def __init__(self, data):
        self.data = data

    def json(self):
        return self.data

    def raise_for_status(self):
        pass


def film(number, days, gb, quality="WEB", profile=1, tags=(7,)):
    return {"id": number, "tmdbId": 1000 + number, "added": ago(days), "qualityProfileId": profile,
            "tags": list(tags), "movieFile": {"size": gb * GB, "quality": {"quality": {"name": quality}}}}


def show(number, days, episode_gb, files, first=8, later=1, ended=True, tags=(9,)):
    seasons = [{"seasonNumber": 0, "statistics": {"totalEpisodeCount": 30}},
               {"seasonNumber": 1, "statistics": {"totalEpisodeCount": first}}]
    seasons += [{"seasonNumber": n + 2, "statistics": {"totalEpisodeCount": 9}} for n in range(later)]
    return {"id": number, "tvdbId": 2000 + number, "added": ago(days), "ended": ended, "tags": list(tags),
            "seasons": seasons, "statistics": {"sizeOnDisk": episode_gb * files * GB, "episodeFileCount": files}}


def rule(prop, action, kind, value):
    return {"ruleJson": json.dumps({"firstVal": prop, "action": action,
                                    "customVal": {"ruleTypeId": kind, "value": value}})}


def event(kind, key, number, gb, reason=None, path="/x", when=5):
    data = {"size": str(gb * GB), "importedPath": path} if reason is None else {"size": str(gb * GB), "reason": reason}
    return {"eventType": kind, key: number, "date": ago(when), "sourceTitle": path, "data": data}


def world():
    """What the invented services answer, by app and path."""
    disks = [{"path": "/", "totalSpace": 1 * TB}, {"path": "/media", "totalSpace": 50 * TB},
             {"path": "/med", "totalSpace": 3 * TB}]
    roots = [{"path": "/media/films", "freeSpace": 20 * TB}]
    return {
        "radarr": {
            "/rootfolder": roots, "/diskspace": disks,
            "/tag": [{"id": 7, "label": "3-example"}, {"id": 8, "label": "33-other"}, {"id": 5, "label": "favorites"}],
            "/qualityprofile": [{"id": 1, "name": "Web"}, {"id": 2, "name": "Big"}, {"id": 3, "name": "Unused"}],
            "/movie": [film(1, 200, 10), film(2, 100, 20), film(3, 10, 12, "HD"), film(4, 300, 60, "Remux", 2, (7, 5)),
                       film(5, 300, 40, "Remux", 2, (8,)), {"id": 6, "tmdbId": 1006, "added": ago(3),
                                                           "qualityProfileId": 1, "tags": [7]}],
            "/history/since": {
                "downloadFolderImported": [event("downloadFolderImported", "movieId", 1, 3000, path="/a"),
                                           event("downloadFolderImported", "movieId", 3, 500, path="/new")],
                "movieFileDeleted": [event("movieFileDeleted", "movieId", 1, 1000, "Upgrade"),
                                     event("movieFileDeleted", "movieId", 2, 700, "Manual")]}},
        "sonarr": {
            "/rootfolder": roots, "/diskspace": disks,
            "/tag": [{"id": 9, "label": "3 - example"}, {"id": 4, "label": "4 - other"}],
            "/series": [show(1, 200, 2, 8), show(2, 50, 4, 2, first=3, later=0, ended=False),
                        show(3, 20, 9, 10, tags=(4,)),
                        {"id": 4, "tvdbId": 2004, "added": ago(1), "tags": [9], "seasons": [{"seasonNumber": 1}]}],
            "/history/since": {
                "downloadFolderImported": [event("downloadFolderImported", "seriesId", 1, 900, path="/two-in-one"),
                                           event("downloadFolderImported", "seriesId", 1, 900, path="/two-in-one"),
                                           event("downloadFolderImported", "seriesId", 2, 400, path="/new")],
                "episodeFileDeleted": []}},
        "maintainerr": {
            "/rules": [
                {"id": 1, "dataType": "movie", "collection": {"id": 1, "deleteAfterDays": 20}, "rules": [
                    rule([1, 2], 4, 4, "3-example"), rule([6, 0], 5, 0, str(90 * 86400)),
                    rule([6, 47], 5, 0, str(500 * 86400))]},
                {"id": 2, "dataType": "show", "collection": {"id": 2, "deleteAfterDays": 20}, "rules": [
                    rule([6, 16], 5, 0, str(90 * 86400)), rule([2, 7], 2, 3, "1")]}],
            "/collections/media": {"1": [{"tmdbId": 1001, "addDate": ago(5), "sizeBytes": 10 * GB},
                                         {"tmdbId": 1999, "addDate": ago(5), "sizeBytes": 30 * GB}],
                                   "2": []}}}


class ServiceCase(unittest.TestCase):
    """A fake `requests.get`; every other verb fails the test."""

    def setUp(self):
        self.world, self.broken, self.calls = world(), set(), []
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, True)
        env = {"SEERR_USER_ID": "3", "MAINTAINERR_URL": "http://maintainerr.test:6246/", "FAVORITES_TAG": "",
               "DB_PATH": os.path.join(self.folder, "test.db"), "FAVORITES_FROM_PROFILE": "",
               "FAVORITES_TO_PROFILE": "Big", "FAVORITES_ENABLED": "true"}
        changes = [patch.dict(os.environ, env), patch.object(ma, "RADARR_URL", "http://radarr.test:7878"),
                   patch.object(ma, "SONARR_URL", "http://sonarr.test:8989"), patch.object(requests, "get", self.get)]
        changes += [patch.object(requests, verb, self.no_write) for verb in ("post", "put", "patch", "delete")]
        changes.append(patch.object(requests.Session, "request", self.no_write))
        for change in changes:
            change.start()
            self.addCleanup(change.stop)
        ma.log.disabled = estimator.log.disabled = True
        self.addCleanup(setattr, ma.log, "disabled", False)
        self.addCleanup(setattr, estimator.log, "disabled", False)

    def no_write(self, *args, **kwargs):
        raise AssertionError(f"unexpected request: {args}")

    def get(self, url, **kwargs):
        parts = urlsplit(url)
        app, path = parts.hostname.split(".")[0], parts.path.replace("/api/v3", "").replace("/api", "")
        query = {k: v[0] for k, v in parse_qs(parts.query).items()}
        self.calls.append((app, path, query, kwargs))
        if app in self.broken or (app, path) in self.broken:
            raise requests.exceptions.ConnectionError("no answer")
        if path.endswith("/content/1"):  # the titles by name, which nobody needs here
            return Answer({"items": []})
        data = self.world[app][path]
        if isinstance(data, dict):
            data = data[query.get("eventType") or query.get("collectionId")]
        return Answer(data)

    def collect(self, last=None):
        return estimator.collect_inputs(ma, NOW, last)

    def connect(self):
        conn = db.connect()
        self.addCleanup(conn.close)
        return conn


class CollectTests(ServiceCase):
    def test_free_space_once_and_the_total_of_the_right_disk(self):
        out = self.collect()
        self.assertEqual((out["free_tb"], out["total_tb"], out["stale"]), (20, 50, []))
        self.assertNotIn(("sonarr", "/rootfolder"), [c[:2] for c in self.calls])

    def test_film_sizes_by_profile_and_quality(self):
        out = self.collect()
        self.assertEqual(out["film_gb_by_profile"], {"Big": {"gb": 50, "count": 2}, "Web": {"gb": 14, "count": 3}})
        self.assertEqual(out["film_gb_by_quality"], {"HD": {"gb": 12, "count": 1}, "Remux": {"gb": 50, "count": 2},
                                                     "WEB": {"gb": 15, "count": 2}})
        self.assertEqual((out["film_profile"], out["kept_profile"]), ("Web", "Big"))

    def test_the_profile_before_a_heart_is_the_one_new_films_get(self):
        os.environ.update(FAVORITES_FROM_PROFILE="Big", FAVORITES_TO_PROFILE="Web")
        self.assertEqual(self.collect()["film_profile"], "Big")
        os.environ.update(FAVORITES_FROM_PROFILE="Gone", FAVORITES_ENABLED="false")
        out = self.collect()
        self.assertEqual((out["film_profile"], out["kept_profile"]), ("Web", None))

    def test_only_the_tag_of_this_seerr_user_counts(self):
        out = self.collect()
        self.assertEqual([p[0] for p in out["film_picks"]], [1001, 1002, 1003, 1004])
        self.assertEqual([p[3] for p in out["film_picks"]], ["", "", "", "kept"])
        self.assertEqual([(p[0], p[3]) for p in out["show_picks"]], [(2001, ""), (2002, "running")])

    def test_show_figures_come_from_the_newest_picks(self):
        out = self.collect()
        self.assertEqual((out["shows"], out["ended_share"]), ([[4, 3, 0], [2, 8, 1]], 0.5))
        with patch.object(estimator, "NEWEST", 1):
            self.assertEqual(self.collect()["shows"], [[4, 3, 0]])

    def test_without_picks_the_whole_library_is_measured(self):
        os.environ["SEERR_USER_ID"] = ""
        out = self.collect()
        self.assertEqual((len(out["shows"]), out["film_picks"], out["show_picks"]), (3, [], []))

    def test_odd_shows(self):
        good = show(1, 5, 2, 4)
        self.assertEqual(estimator._show_figures(good), [2, 8, 1])
        by_year = {**good, "seasons": [{"seasonNumber": 2021, "statistics": {"totalEpisodeCount": 6}},
                                       {"seasonNumber": 2022}]}
        self.assertEqual(estimator._show_figures(by_year), [2, 6, 1])
        for change in ({"statistics": None}, {"seasons": None}, {"seasons": [{"seasonNumber": 1}]},
                       {"statistics": {"sizeOnDisk": 0, "episodeFileCount": 0}},
                       {"statistics": {"sizeOnDisk": "odd", "episodeFileCount": 3}}):
            self.assertIsNone(estimator._show_figures({**good, **change}), change)

    def test_growth_leaves_out_new_picks_and_counts_a_file_once(self):
        out = self.collect()
        month = estimator.DAYS_PER_MONTH / 90
        self.assertAlmostEqual(out["other_films_tb_month"], 2.0 * month)  # 3.0 in, 1.0 replaced
        self.assertAlmostEqual(out["other_shows_tb_month"], 0.9 * month)

    def test_never_more_than_90_days_of_history_and_only_the_events_needed(self):
        self.collect()
        asked = [c[2] for c in self.calls if c[1] == "/history/since"]
        self.assertEqual(len(asked), 4)
        for query in asked:
            self.assertEqual(query["date"], ago(90))
            self.assertIn("eventType", query)

    def test_keep_time_notice_and_plan_from_maintainerr(self):
        out = self.collect()
        self.assertEqual((out["keep"], out["notice"]), ({"films": 90, "shows": 90}, {"films": 20, "shows": 20}))
        self.assertIs(out["running_shows_leave"], False)
        day = (TODAY + timedelta(days=15)).isoformat()
        self.assertEqual(out["scheduled"], {"films": [[1001, day, .01], [1999, day, .03]], "shows": []})

    def test_a_second_word_on_running_shows_lets_them_leave(self):
        self.world["maintainerr"]["/rules"][1]["rules"].append(rule([2, 7], 2, 3, "0"))
        self.assertIs(self.collect()["running_shows_leave"], True)

    def test_a_group_that_never_deletes_keeps_for_ever(self):
        self.world["maintainerr"]["/rules"][0]["collection"]["deleteAfterDays"] = None
        out = self.collect()
        self.assertEqual((out["keep"], out["scheduled"]["films"], out["stale"]), ({"films": 0, "shows": 90}, [], []))
        self.assertEqual(estimator.summary(out)["keep"], {"films": 0, "shows": 90})
        self.assertIsNone(estimator.answer(out, {"films": 5}, {}, TODAY)["result"]["level_tb"])

    def test_without_the_number_of_the_container_in_seerr(self):
        """Its own titles can't be told apart, and that must not stay a secret."""
        for text, known in (("", False), ("0", False), ("3", True)):
            os.environ["SEERR_USER_ID"] = text
            out = self.collect()
            self.assertEqual((bool(out["film_picks"]), estimator.summary(out)["picks_known"]), (known, known), text)

    def test_a_new_number_counts_once_both_lists_were_read_with_it(self):
        os.environ["SEERR_USER_ID"] = ""
        before = self.collect()
        os.environ["SEERR_USER_ID"] = "3"
        self.world["radarr"]["/movie"] = RuntimeError("away")
        out = self.collect(last=before)
        self.assertEqual((out["stale"], out["picks_known"], out["picks_user"]), (["Radarr"], False, None))
        self.assertEqual(self.collect()["picks_user"], "3")

    def test_without_maintainerr_nothing_is_out_of_date(self):
        os.environ["MAINTAINERR_URL"] = ""
        out = self.collect(last={"keep": {"films": 90}})
        self.assertEqual((out["stale"], out["keep"], out["scheduled"]), ([], {}, None))
        self.assertEqual(estimator.summary(out)["keep"], {"films": 180, "shows": 180})
        self.assertEqual(estimator.summary(out)["keep_from_maintainerr"], [])

    def test_a_silent_service_keeps_its_last_values(self):
        last = self.collect()
        self.world["sonarr"]["/series"].append(show(9, 5, 1, 5, ended=False))
        self.broken = {"radarr", "maintainerr"}
        out = self.collect(last)
        self.assertEqual(out["stale"], ["Radarr", "Maintainerr"])
        for key in ("film_gb_by_profile", "film_picks", "other_films_tb_month", "keep", "scheduled", "total_tb"):
            self.assertEqual(out[key], last[key], key)
        self.assertEqual(len(out["shows"]), 3)
        self.assertEqual(out["free_tb"], 20)  # from Sonarr this time

    def test_no_guess_without_earlier_values(self):
        self.broken = {"radarr"}
        out = self.collect()
        self.assertIsNone(out["film_gb_by_profile"])
        self.assertIsNone(out["other_films_tb_month"])
        self.assertEqual(estimator.answer(out, {"shows": 5}, {}, TODAY), {"error": estimator.NO_SIZES})

    def test_what_was_read_before_the_failure_is_new(self):
        last = {**self.collect(), "other_films_tb_month": 0.77}
        self.world["radarr"]["/movie"] = [film(1, 200, 30)]
        self.broken = {("radarr", "/history/since")}
        out = self.collect(last)
        self.assertEqual((out["film_gb_by_profile"]["Web"]["gb"], out["other_films_tb_month"], out["stale"]),
                         (30, 0.77, ["Radarr"]))

    def test_an_answer_in_an_unknown_form_is_a_failure(self):
        last = self.collect()
        for app, path, odd in (("radarr", "/movie", None), ("sonarr", "/series", {None: "text"}),
                               ("maintainerr", "/rules", {"": "text"}),
                               ("maintainerr", "/collections/media", {"1": None, "2": []})):
            self.world = world()
            self.world[app][path] = odd
            out = self.collect(last)
            self.assertEqual(out["stale"], [app.capitalize()])
            self.assertEqual({**out, "stale": []}, last)

    def test_a_service_that_is_not_set_up_is_empty(self):
        with patch.object(ma, "RADARR_URL", ""):
            out = self.collect()
        self.assertEqual((out["stale"], out["film_gb_by_profile"], out["free_tb"]), ([], {}, 20))
        self.assertIn("sentence", estimator.answer(out, {"shows": 5}, {}, TODAY))
        self.assertIn("error", estimator.answer(out, {"films": 5}, {}, TODAY))

    def test_every_call_has_a_time_limit_and_one_try(self):
        self.broken = {"radarr", "sonarr", "maintainerr"}
        self.collect()
        self.assertEqual([c[0] for c in self.calls], ["radarr", "sonarr", "maintainerr"])
        for call in self.calls:
            self.assertLessEqual(call[3]["timeout"], 10)


# ---------------------------------------------------------------- cache
class CacheTests(ServiceCase):
    def test_kept_for_six_hours(self):
        conn = self.connect()
        self.assertIsNone(estimator.cached(conn))
        made = estimator.refresh(conn, ma, NOW)
        self.assertEqual(estimator.cached(conn, NOW + timedelta(hours=5, minutes=59)), made)
        self.assertIsNone(estimator.cached(conn, NOW + timedelta(hours=6, minutes=1)))
        self.assertEqual(estimator.cached(conn, NOW + timedelta(days=9), any_age=True), made)

    def test_a_refresh_falls_back_to_the_cache_of_any_age(self):
        conn = self.connect()
        first = estimator.refresh(conn, ma, NOW)
        self.broken = {"maintainerr"}
        later = estimator.refresh(conn, ma, NOW + timedelta(days=3))
        self.assertEqual((later["keep"], later["stale"]), (first["keep"], ["Maintainerr"]))
        self.assertEqual(db.get_state(conn, "estimator:inputs"), later)

    def test_a_refresh_without_radarr_and_sonarr_changes_nothing(self):
        conn = self.connect()
        first = estimator.refresh(conn, ma, NOW)
        self.broken = {"radarr", "sonarr"}
        self.assertEqual(estimator.refresh(conn, ma, NOW + timedelta(days=3))["stale"], ["Radarr", "Sonarr"])
        self.assertEqual(estimator.cached(conn, any_age=True), first)

    def test_the_summary_has_no_single_titles(self):
        text = json.dumps(estimator.summary(self.collect()))
        for name in ("picks\"", "scheduled", "1001", "2001"):
            self.assertNotIn(name, text)


class CommandTests(ServiceCase):
    def run_it(self, *argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = estimator.main(list(argv))
        return code, out.getvalue().splitlines()

    def test_inputs_prints_one_object_per_line(self):
        code, lines = self.run_it("inputs")
        lines = [json.loads(line) for line in lines]
        self.assertEqual(code, 0)
        self.assertEqual(lines[:3], [{"phase": f"Reading {n}"} for n in ("Radarr", "Sonarr", "Maintainerr")])
        self.assertEqual(lines[3]["result"]["free_tb"], 20)

    def test_a_container_in_dry_run_can_read_too(self):
        """webui/jobs.py passes the flag of the scheduler on to every job."""
        self.assertEqual(self.run_it("inputs", "--dry-run")[0], 0)

    def test_inputs_says_when_there_is_nothing(self):
        self.broken = {"radarr", "sonarr", "maintainerr"}
        code, lines = self.run_it("inputs")
        self.assertEqual((code, json.loads(lines[-1])), (1, {"error": estimator.NO_SIZES}))

    def test_inputs_says_when_the_numbers_stay_the_old_ones(self):
        self.assertEqual(self.run_it("inputs")[0], 0)
        self.broken = {"radarr"}
        self.assertEqual(self.run_it("inputs")[0], 0)    # half of it is new
        self.broken = {"radarr", "sonarr"}
        code, lines = self.run_it("inputs")
        self.assertEqual((code, json.loads(lines[-1])),
                         (1, {"error": "Radarr and Sonarr didn't answer, so these numbers are older."}))

    def test_show_prints_the_sentences_and_uses_the_cache(self):
        argv = "show --films 10 --shows 10 --first 2 --keep 180 --reserve 7".split()
        code, lines = self.run_it(*argv)
        self.assertEqual((code, len(lines)), (0, 2))
        self.assertTrue(lines[0].startswith("10 films and 10 shows a week add about "), lines)
        before = len(self.calls)
        self.assertEqual(self.run_it(*argv), (code, lines))
        self.assertEqual(len(self.calls), before)

    def test_an_unexpected_error_is_one_line(self):
        with patch.object(estimator, "refresh", side_effect=RuntimeError("boom")):
            code, lines = self.run_it("inputs")
        self.assertEqual((code, json.loads(lines[-1])), (1, {"error": "RuntimeError: boom"}))


# ---------------------------------------------------------------- the answer
def inputs(**changed):
    return {"read_at": "2027-06-30T12:00:00+00:00", "stale": [], "free_tb": 20.0, "total_tb": 72.0,
            "film_gb_by_profile": {"Web": {"gb": 10, "count": 5}, "Big": {"gb": 50, "count": 5}},
            "film_gb_by_quality": {}, "film_profile": "Web", "kept_profile": None, "film_picks": [],
            "other_films_tb_month": 0.6, "other_shows_tb_month": 0.4, "shows": [[2, 8, 1]], "ended_share": 1.0,
            "show_picks": [], "keep": {"films": 180, "shows": 180}, "notice": {"films": 30, "shows": 30},
            "running_shows_leave": True, "scheduled": {"films": [], "shows": []}, **changed}


class ExistingTests(unittest.TestCase):
    def existing(self, keep=180, **changed):
        return estimator._existing(inputs(**changed), {"films": keep, "shows": keep}, TODAY)

    def day(self, days):
        return (TODAY + timedelta(days=days)).isoformat()

    def test_by_age_with_the_full_notice_at_least(self):
        picks = [[1, self.day(-10), 1.0, ""], [2, self.day(-175), 2.0, ""]]
        self.assertEqual(self.existing(film_picks=picks), [(35, 2.0), (200, 1.0)])
        self.assertEqual(self.existing(film_picks=picks, keep=60), [(30, 2.0), (80, 1.0)])

    def test_planned_titles_leave_on_their_day_or_later_if_kept_longer(self):
        plan = {"films": [[1, self.day(12), 1.0], [77, self.day(3), 4.0], [None, self.day(4), 5.0],
                          [None, self.day(4), 6.0]], "shows": []}
        picks = [[1, self.day(-200), 1.0, ""]]
        others = [(3, 4.0), (4, 11.0)]
        self.assertEqual(self.existing(film_picks=picks, scheduled=plan), others + [(12, 1.0)])
        self.assertEqual(self.existing(film_picks=picks, scheduled=plan, keep=365), others + [(195, 1.0)])

    def test_titles_that_never_leave(self):
        picks = [[1, self.day(-10), 1.0, "kept"], [2, self.day(-10), 2.0, "running"]]
        self.assertEqual(self.existing(show_picks=picks, running_shows_leave=False), [])
        self.assertEqual(self.existing(show_picks=picks), [(200, 2.0)])
        self.assertEqual(self.existing(show_picks=picks, keep=0), [])

    def test_old_but_not_planned_was_played_lately(self):
        picks = [[1, self.day(-300), 1.0, ""]]
        self.assertEqual(self.existing(film_picks=picks), [(210, 1.0)])
        self.assertEqual(self.existing(film_picks=picks, scheduled=None, keep=180), [(30, 1.0)])  # nobody planned


class AnswerTests(unittest.TestCase):
    ASKED = {"films": 10, "shows": 10, "first": 2, "last": False, "previews": True, "keep": 180, "reserve": 7.2}

    def ask(self, asked=None, **changed):
        return estimator.answer(inputs(**changed), {**self.ASKED, **(asked or {})}, self.ASKED, TODAY)

    def test_the_shape_the_page_expects(self):
        out = json.loads(json.dumps(self.ask({"films": 5})))
        self.assertEqual(set(out), {"asked", "start", "result", "saved", "longest_keep", "free_now", "sentence",
                                    "second_line"})
        self.assertEqual(out["start"], TODAY.strftime("%Y-%m"))
        self.assertEqual(out["asked"], {**self.ASKED, "films": 5, "profile": "Web"})
        self.assertEqual(set(out["result"]), {"picks_tb_month", "total_tb_month", "full_month", "free_tb", "level_tb"})
        self.assertEqual((len(out["result"]["free_tb"]), len(out["saved"]["free_tb"])), (37, 37))
        self.assertLess(out["saved"]["full_month"], out["result"]["full_month"])
        self.assertEqual((out["longest_keep"]["months"], out["free_now"]), (24, 20.0))

    def test_down_to_the_reserve(self):
        out = self.ask()
        self.assertEqual(out["sentence"], "10 films and 10 shows a week add about 0.8 TB a month. With everything "
                         "else it is 1.8 TB a month. At this pace the disks are down to your reserve of 7.2 TB in "
                         "February 2028.")
        self.assertEqual(out["result"]["full_month"], "2028-02")

    def test_full(self):
        self.assertRegex(self.ask({"reserve": 0})["sentence"], r"At this pace the disks are full in \w+ 20\d\d\.$")

    def test_not_within_three_years(self):
        self.assertTrue(self.ask(free_tb=400.0)["sentence"].endswith(
            "At this pace the disks are not down to your reserve of 7.2 TB within the next 3 years."))
        self.assertTrue(self.ask({"reserve": 0}, free_tb=400.0)["sentence"].endswith(
            "At this pace the disks are not full within the next 3 years."))

    def test_already_below(self):
        self.assertTrue(self.ask(free_tb=5.25)["sentence"].endswith(
            "Only 5.25 TB is free, so you are already below your reserve."))

    def test_more_leaves_than_comes_in(self):
        less = {"other_films_tb_month": -0.6, "other_shows_tb_month": 0.1}
        self.assertTrue(self.ask({"films": 0, "shows": 0}, **less)["sentence"].startswith(
            "Without new films and shows the disks gain about 0.5 TB a month. "))
        self.assertIn(" With everything else the disks gain about 0.4 TB a month. ",
                      self.ask({"films": 1, "shows": 1}, **less)["sentence"])

    def test_a_hair_below_the_reserve_reads_like_it(self):
        self.assertNotIn("already below", self.ask(free_tb=7.1996)["sentence"])

    def test_the_settings_now_need_a_size_that_is_not_known(self):
        """The question on the sliders is answered all the same."""
        for missing, asked in (({"film_gb_by_profile": {}}, {"films": 0}), ({"shows": []}, {"shows": 0})):
            out = self.ask(asked, **missing)
            self.assertIsNone(out["saved"])
            self.assertEqual(len(out["result"]["free_tb"]), 37)
            self.assertIn("error", self.ask(**missing))

    def test_numbers_in_words(self):
        for films, shows, start in ((1, 0, "1 film a week adds less than 0.1 TB a month. "),
                                    (0, 10, "10 shows a week add about "), (1, 1, "1 film and 1 show a week add "),
                                    (0, 0, "Without new films and shows it is 1.0 TB a month. ")):
            self.assertTrue(self.ask({"films": films, "shows": shows})["sentence"].startswith(start), (films, shows))

    def test_second_line(self):
        limit = self.ask(free_tb=38.0)
        self.assertRegex(limit["second_line"],
                         r"^To have space for 24 months, unopened titles can stay at most \d+ days\.$")
        self.assertIn(f" {limit['longest_keep']['days']} days", limit["second_line"])
        self.assertEqual(self.ask(free_tb=400.0)["second_line"],
                         "To have space for 24 months, unopened titles can stay 730 days or longer.")
        # A block that leaves just before month 24 makes room; kept for ever it does not.
        block = [[n, (TODAY - timedelta(days=160)).isoformat(), 0.1, ""] for n in range(100)]
        out = self.ask({"films": 0, "shows": 0, "reserve": 0}, film_picks=block, free_tb=22.0)
        self.assertEqual((out["longest_keep"]["days"], out["second_line"]),
                         (730, "To have space for 24 months, unopened titles can stay 730 days."))
        out = self.ask(free_tb=31.0)
        self.assertEqual((out["longest_keep"]["days"], out["second_line"]),
                         (None, "No keep time gives you 24 months at this pace. Fewer titles a week would."))
        self.assertEqual(self.ask()["second_line"], "No keep time gives you 24 months at this pace.")

    def test_the_far_ends_of_the_sliders(self):
        whole, some = self.ask({"first": 0}), self.ask()
        self.assertGreater(whole["result"]["picks_tb_month"], some["result"]["picks_tb_month"])
        for_ever = self.ask({"keep": 0})
        self.assertIsNone(for_ever["result"]["level_tb"])
        self.assertLess(for_ever["result"]["free_tb"][36], some["result"]["free_tb"][36])

    def test_what_is_left_out_comes_from_the_services(self):
        out = estimator.answer(inputs(keep={"films": 90, "shows": 90}), {"films": 2}, {}, TODAY)
        self.assertEqual(out["asked"], {"films": 2, "shows": 0, "first": 0, "last": False, "previews": True,
                                        "keep": 90, "reserve": 7.2, "profile": "Web"})
        no_rule = estimator.answer(inputs(keep={}, notice={}, scheduled=None, total_tb=None), {}, {}, TODAY)
        self.assertEqual((no_rule["asked"]["keep"], no_rule["asked"]["reserve"]), (180, 0))

    def test_a_whole_season_always_has_the_previews(self):
        def rate(**more):
            return estimator.answer(inputs(), {"shows": 7, "first": 0, **more}, {}, TODAY)["result"]["picks_tb_month"]
        self.assertEqual(rate(previews=False), rate(previews=True))

    def test_another_profile(self):
        self.assertGreater(self.ask({"profile": "Big"})["result"]["picks_tb_month"],
                           self.ask()["result"]["picks_tb_month"])
        self.assertIn("quality profile", self.ask({"profile": "Unused"})["error"])

    def test_films_that_get_a_heart_stay_in_the_big_copy(self):
        kept, plain = self.ask(kept_profile="Big")["result"], self.ask()["result"]
        for key in ("picks_tb_month", "total_tb_month"):  # it belongs to the films of the slider
            self.assertAlmostEqual(kept[key] - plain[key], 0.17, delta=0.011)
        self.assertLess(kept["free_tb"][36], plain["free_tb"][36])

    def test_the_inputs_are_not_changed(self):
        given = inputs(film_picks=[[1, "2027-06-01", 1.0, ""]])
        before = json.dumps(given)
        estimator.answer(given, self.ASKED, self.ASKED, TODAY)
        self.assertEqual(json.dumps(given), before)


class BoundaryTests(unittest.TestCase):
    def test_no_download_code_uses_the_estimator_and_it_never_loads_discovery(self):
        for name in ("media_automation.py", "trakt_discovery.py", "favorites.py"):
            with open(os.path.join(ROOT, name), encoding="utf-8") as f:
                self.assertNotRegex(f.read(), r"import estimator|from estimator")
        with open(estimator.__file__, encoding="utf-8") as f:
            self.assertNotIn("trakt_discovery", f.read())


if __name__ == "__main__":
    unittest.main()
