"""Tests for the small Maintainerr client (maintainerr.py, v1.14.0).

A Maintainerr with one rule group for films and one for shows stands where
requests hands a finished request to the network. Its answers have the shape of
version 3: every rule is a JSON text, days are written as seconds, the notice is
`deleteAfterDays` of the group's collection.
"""

import importlib
import json
import logging
import os
import sys
import unittest
from datetime import datetime
from unittest.mock import patch
from urllib.parse import parse_qsl, urlsplit

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
import maintainerr
import media_automation as ma
from tests.test_trakt_client import Clock, response

URL = "http://maintainerr.test:6246"
DOWN = requests.exceptions.ConnectionError("down")
# Every way in which a read can go wrong: none of them means "there is nothing".
BAD_ANSWERS = ((500, {}), (502, "<html>Bad Gateway</html>"), (200, "<html>Hello</html>"), (200, None),
               (200, {"message": "x"}), (404, {}), DOWN, requests.exceptions.ReadTimeout("read timeout=30"))

# [application, property] of a rule: Radarr 1, Sonarr 2, Jellyfin 6
FILM_TAGS, SHOW_TAGS, SHOW_ENDED = [1, 2], [2, 2], [2, 7]
FILM_ADDED, SHOW_ADDED, JF_ADDED, JF_EPISODE_ADDED = [1, 0], [2, 0], [6, 0], [6, 16]
LAST_PLAY, PLAYLISTS, HEARTED_BY = [6, 47], [6, 20], [6, 39]
EQUALS, CONTAINS, BEFORE, NOT_CONTAINS, NOT_EXISTS = 2, 4, 5, 9, 19
AND, OR = "0", "1"


def rule(first, action, value=None, section=0, operator=AND):
    """One rule as Maintainerr sends it. value: days for BEFORE, text, number or bool."""
    out = {"operator": operator, "action": action, "section": section, "firstVal": first}
    if value is not None:
        kind, text = ((0, str(value * 86400)) if action == BEFORE else (3, str(int(value))) if isinstance(value, bool)
                      else (0, str(value)) if isinstance(value, int) else (2, value))
        out["customVal"] = {"ruleTypeId": kind, "value": text}
    return out


def film_rules(days=180, leave_early=True):
    rules = [rule(FILM_TAGS, CONTAINS, "9-example", operator=None), rule(JF_ADDED, BEFORE, days),
             rule(LAST_PLAY, BEFORE, 400, 1), rule([6, 30], EQUALS, 0, 1, OR)]
    if leave_early:
        rules += [rule(LAST_PLAY, BEFORE, 7, 2, OR), rule(LAST_PLAY, NOT_EXISTS, None, 2, OR),
                  rule(FILM_TAGS, CONTAINS, "leave-early", 2)]
    return rules + [rule(FILM_TAGS, NOT_CONTAINS, "favorites", 3), rule(PLAYLISTS, EQUALS, 0, 4)]


def show_rules(days=120, leave_early=True):
    rules = [rule(SHOW_TAGS, CONTAINS, "9-example", operator=None), rule(JF_EPISODE_ADDED, BEFORE, 60),
             rule(SHOW_ENDED, EQUALS, True), rule(LAST_PLAY, NOT_EXISTS, None, 1),
             rule(SHOW_TAGS, CONTAINS, "9-example", 2, OR), rule(JF_ADDED, BEFORE, days, 2)]
    if leave_early:
        rules.append(rule(SHOW_TAGS, CONTAINS, "leave-early", 3))
    return rules + [rule(SHOW_TAGS, NOT_CONTAINS, "favorites", 4)]


def group(number, kind, rules, notice=30, active=True):
    collection = 10 + number  # not the same number, so that a mix-up shows
    return {"id": number, "name": f"Example {kind} group", "description": "", "libraryId": "f" * 32,
            "isActive": active, "collectionId": collection, "useRules": True, "listExclusions": True, "dataType": kind,
            "rules": [{"id": 100 * number + n, "ruleJson": json.dumps(r), "section": r["section"],
                       "ruleGroupId": number, "isActive": True} for n, r in enumerate(rules)],
            "collection": {"id": collection, "title": f"Example {kind}s leaving soon", "type": kind,
                           "isActive": active, "arrAction": 0, "deleteAfterDays": notice}}


class Maintainerr:
    """Reads and the start of a rule run. Everything else is `unexpected`,
    above all adding a title to a collection."""

    def __init__(self):
        self.groups = [group(3, "movie", film_rules()), group(4, "show", show_rules())]
        self.members = {13: [], 14: []}
        self.calls, self.started, self.unexpected = [], [], []
        self.broken = {}          # (method, start of the path) -> answer
        self.run_answer = (201, {"code": 1, "message": "Success"})

    def member(self, collection, number, size=1000, added="2031-02-01T06:00:00.000Z", **ids):
        self.members[collection].append({
            "id": 7000 + number, "collectionId": collection, "mediaServerId": f"{number:032x}",
            "tmdbId": 10_000 + number, "tvdbId": None if collection == 13 else 20_000 + number, "addDate": added,
            "sizeBytes": size, "isManual": False, "includedByRule": True, "image_path": "", **ids})

    def send(self, adapter, request, **kwargs):
        parts = urlsplit(request.url)
        self.calls.append(f"{request.method} {parts.path}")
        for (method, path), answer in self.broken.items():
            if method == request.method and parts.path.startswith(path):
                break
        else:
            answer = self._answer(request.method, parts, dict(parse_qsl(parts.query)))
        if answer is None:
            self.unexpected.append(f"{request.method} {request.url}")
            answer = 404, {"message": "Cannot do that"}
        if isinstance(answer, BaseException):
            raise answer
        return response(*answer, request=request)

    def _answer(self, method, parts, query):
        steps = parts.path.strip("/").split("/")
        if parts.netloc != urlsplit(URL).netloc or steps[0] != "api":
            return None
        if method == "GET":
            return self._read(steps[1:], query)
        if method == "POST" and steps[1:2] == ["rules"] and steps[3:] == ["execute"]:
            if self.run_answer[0] == 201:
                self.started.append(int(steps[2]))
            return self.run_answer
        return None

    def _read(self, steps, query):
        if steps == ["rules"]:
            return 200, [g for g in self.groups if g["isActive"] or query.get("activeOnly") != "true"]
        if steps[0] == "rules" and len(steps) == 2 and steps[1].isdigit():
            return 200, next(g for g in self.groups if g["id"] == int(steps[1]))
        if steps == ["rules", "execute", "status"]:
            return 200, {"processingQueue": False, "executingRuleGroupId": None, "pendingRuleGroupIds": []}
        if steps == ["collections"]:
            return 200, [g["collection"] for g in self.groups]
        if steps == ["collections", "media"]:
            return 200, self.members[int(query["collectionId"])]
        if steps[:2] == ["collections", "media"] and steps[3:4] == ["content"]:
            rows, size, page = self.members[int(steps[2])], int(query.get("size", 25)), int(steps[4])
            return 200, {"totalSize": len(rows), "items": [
                {**r, "mediaData": {"id": r["mediaServerId"], "title": title(r)}}
                for r in rows[(page - 1) * size:page * size]]}
        return None


def title(member):
    return f"Example Title {member['id']}"


class MaintainerrCase(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        importlib.reload(maintainerr)  # forget what it remembers
        self.clock = Clock()
        for p in self.clock.patches(maintainerr, ma, db):
            self.patch(p)
        self.setting(MAINTAINERR_URL=URL, KEEP_MODE="on", DRY_RUN="false", NO_PROXY="*",
                     DB_PATH="/nonexistent/x.db")
        self.patch(patch.object(ma, "DRY_RUN", False))
        self.server = server = Maintainerr()
        self.patch(patch.object(requests.adapters.HTTPAdapter, "send",
                                lambda adapter, request, **kw: server.send(adapter, request, **kw)))
        self.addCleanup(lambda: self.assertEqual(server.unexpected, [], "calls that nobody should make"))

    def patch(self, p):
        out = p.start()
        self.addCleanup(p.stop)
        return out

    def setting(self, **values):
        self.patch(patch.dict(os.environ, values))


# ----------------------------------------------------------------- the setting
class AddressTests(MaintainerrCase):
    def test_without_an_address_nothing_is_asked(self):
        for text in ("", "  "):
            self.setting(MAINTAINERR_URL=text)
            self.assertFalse(maintainerr.configured())
            self.assertIsNone(maintainerr.rules())
            self.assertIsNone(maintainerr.collection_items("movie"))
            self.assertFalse(maintainerr.run_rules("movie"))
            self.assertEqual(maintainerr.validation_report(), [])
        self.assertEqual(self.server.calls, [])

    def test_an_address_saved_a_moment_ago_counts(self):
        self.setting(MAINTAINERR_URL="")
        self.assertFalse(maintainerr.configured())
        self.setting(MAINTAINERR_URL=URL)
        self.assertTrue(maintainerr.configured())
        self.assertIsNotNone(maintainerr.rules())

    def test_a_slash_at_the_end_does_no_harm(self):
        self.setting(MAINTAINERR_URL=URL + "/")
        self.assertEqual(set(maintainerr.rules()), {"movie", "show"})
        self.assertTrue(maintainerr.run_rules("show"))
        self.assertEqual([c for c in self.server.calls if "//" in c], [])


# --------------------------------------------------------------- the rule groups
class RulesTests(MaintainerrCase):
    def test_both_groups(self):
        found = maintainerr.rules()
        self.assertEqual(set(found), {"movie", "show"})
        film, show = found["movie"], found["show"]
        self.assertEqual((film["group_id"], film["collection_id"]), (3, 13))
        self.assertEqual((show["group_id"], show["collection_id"]), (4, 14))
        self.assertEqual((film["keep_days"], film["notice_days"]), (180, 30))
        self.assertEqual(set(film["tags"]), {"9-example", "leave-early", "favorites"})
        self.assertEqual(set(show["tags"]), {"9-example", "leave-early", "favorites"})

    def test_the_longest_added_rule_counts_and_plays_do_not(self):
        """The film group also names 400 and 7 days without a play."""
        found = maintainerr.rules()
        self.assertEqual(found["show"]["keep_days"], 120)
        self.assertEqual(found["movie"]["keep_days"], 180)

    def test_every_kind_of_added_date(self):
        for first in (FILM_ADDED, SHOW_ADDED, JF_ADDED, JF_EPISODE_ADDED):
            with self.subTest(first):
                importlib.reload(maintainerr)
                self.server.groups = [group(3, "movie", [rule(first, BEFORE, 45), rule(LAST_PLAY, BEFORE, 90)])]
                self.assertEqual(maintainerr.rules()["movie"]["keep_days"], 45)

    def test_a_group_without_days(self):
        self.server.groups = [group(3, "movie", [rule(FILM_TAGS, CONTAINS, "leave-early")], notice=None)]
        found = maintainerr.rules()["movie"]
        self.assertFalse(found["keep_days"])
        self.assertFalse(found["notice_days"])
        self.assertEqual((found["group_id"], set(found["tags"])), (3, {"leave-early"}))

    def test_shows_that_must_have_ended(self):
        ended = [2, 7]
        for values, want in (((), set()), (("1",), {True}), (("1", "0"), {True, False}), (("true",), {True})):
            with self.subTest(values):
                importlib.reload(maintainerr)
                self.server.groups = [group(4, "show", [rule(ended, 2, value, 3) for value in values])]
                self.assertEqual(maintainerr.rules()["show"]["ended"], want)
        self.server.groups = [group(4, "show", [rule(ended, 3, "1", 3)])]
        self.assertEqual(maintainerr.rules()["show"]["ended"], {False}, "it is not: has ended")

    def test_a_name_in_a_rule_is_not_a_tag(self):
        self.server.groups = [group(3, "movie", film_rules() + [rule(HEARTED_BY, CONTAINS, "someone", 5)])]
        self.assertNotIn("someone", maintainerr.rules()["movie"]["tags"])

    def test_a_group_that_is_switched_off_does_not_count(self):
        off = [group(n, "movie", film_rules(days=999), active=False) for n in (1, 9)]
        self.server.groups = [off[0], *self.server.groups, off[1]]
        self.assertEqual(maintainerr.rules()["movie"]["group_id"], 3)

    def test_a_type_without_a_group_is_missing(self):
        del self.server.groups[1]
        self.assertEqual(set(maintainerr.rules()), {"movie"})

    def test_no_groups_is_not_the_same_as_no_answer(self):
        self.server.groups = []
        self.assertEqual(maintainerr.rules(), {})
        for answer in BAD_ANSWERS:
            with self.subTest(str(answer)[:60]):
                importlib.reload(maintainerr)
                self.server.broken = {("GET", "/api/rules"): answer}
                self.assertIsNone(maintainerr.rules())


# ------------------------------------------------------------------ the rule run
class RunTests(MaintainerrCase):
    def test_each_type_starts_its_own_group(self):
        self.assertIs(maintainerr.run_rules("show"), True)
        self.assertEqual(self.server.started, [4])
        self.assertIs(maintainerr.run_rules("movie"), True)
        self.assertEqual(self.server.started, [4, 3])

    def test_an_answer_without_text_is_a_start(self):
        self.server.run_answer = (201, None)
        self.assertIs(maintainerr.run_rules("movie"), True)

    def test_one_that_runs_already_is_not_a_start(self):
        """409: the next pass tries again, so it must not be hammered now."""
        self.server.run_answer = (409, {"message": "The rule group is already running"})
        self.assertIs(maintainerr.run_rules("movie"), False)
        self.assertEqual(len([c for c in self.server.calls if c.startswith("POST")]), 1)
        self.server.run_answer = (201, {"code": 1})
        self.assertIs(maintainerr.run_rules("movie"), True)

    def test_trouble_is_not_a_start(self):
        for answer in ((500, {}), (404, {"message": "unknown"}), DOWN,
                       requests.exceptions.ReadTimeout("read timeout=30")):
            with self.subTest(str(answer)[:60]):
                self.server.broken = {("POST", "/api/rules/3/execute"): answer}
                self.assertIs(maintainerr.run_rules("movie"), False)

    def test_without_a_group_nothing_is_started(self):
        del self.server.groups[1]
        self.assertIs(maintainerr.run_rules("show"), False)
        self.assertEqual([c for c in self.server.calls if c.startswith("POST")], [])

    def test_groups_that_can_not_be_read(self):
        self.server.broken = {("GET", "/api/rules"): (500, {})}
        self.assertIs(maintainerr.run_rules("movie"), False)
        self.assertEqual([c for c in self.server.calls if c.startswith("POST")], [])

    def test_a_dry_run_starts_nothing(self):
        self.setting(DRY_RUN="true")
        with patch.object(ma, "DRY_RUN", True):
            maintainerr.run_rules("movie")
        self.assertEqual([c for c in self.server.calls if c.startswith("POST")], [])


# ------------------------------------------------------------- "Leaving Soon"
class CollectionTests(MaintainerrCase):
    def test_films_go_by_tmdb_and_shows_by_tvdb(self):
        self.server.member(13, 1, size=5_000_000_000, added="2031-02-01T06:00:00.000Z")
        self.server.member(14, 2, size=7_000_000_000, added="2031-02-03T18:30:00.000Z")
        for kind, ext_id, size, added in (("movie", 10_001, 5_000_000_000, "2031-02-01T06:00:00+00:00"),
                                          ("show", 20_002, 7_000_000_000, "2031-02-03T18:30:00+00:00")):
            with self.subTest(kind):
                item, = maintainerr.collection_items(kind)
                self.assertEqual((item["ext_id"], item["size"]), (ext_id, size))
                self.assertEqual(datetime.fromisoformat(item["added_at"]), datetime.fromisoformat(added))
                self.assertIn("title", item)
                if item["title"]:  # one of the two addresses for this list has no titles
                    self.assertIn("Example Title", item["title"])

    def test_every_page(self):
        """One title that is overlooked would be deleted without the alert."""
        for n in range(1, 731):
            self.server.member(13, n)
        self.assertEqual({i["ext_id"] for i in maintainerr.collection_items("movie")},
                         set(range(10_001, 10_731)))

    def test_a_member_without_an_id_does_not_hide_the_others(self):
        self.server.member(14, 1, tvdbId=None)
        self.server.member(14, 2)
        found = maintainerr.collection_items("show")
        self.assertIn(20_002, [i["ext_id"] for i in found])
        self.assertNotIn(10_001, [i["ext_id"] for i in found], "a TMDB id is not a TVDB id")

    def test_empty_is_not_unknown(self):
        self.assertEqual(maintainerr.collection_items("movie"), [])
        self.server.member(13, 1)
        for path in ("/api/", "/api/collections/media"):
            for answer in BAD_ANSWERS:
                with self.subTest(path=path, answer=str(answer)[:60]):
                    importlib.reload(maintainerr)
                    self.server.broken = {("GET", path): answer}
                    self.assertIsNone(maintainerr.collection_items("movie"))


# ------------------------------------------------------------ Test connections
class ReportTests(MaintainerrCase):
    def report(self):
        importlib.reload(maintainerr)
        out = maintainerr.validation_report()
        for line in out:
            level, label, detail = line
            self.assertIn(level, ("ok", "info", "fail"))
            self.assertTrue(label and detail)
        return out

    def test_all_is_well(self):
        levels = [level for level, _, _ in self.report()]
        self.assertIn("ok", levels)
        self.assertNotIn("fail", levels)

    def test_no_rule_uses_the_tag(self):
        """Without that rule a low star changes nothing, and nobody would notice."""
        self.server.groups = [group(3, "movie", film_rules(leave_early=False)),
                              group(4, "show", show_rules(leave_early=False))]
        told = [level for level, label, detail in self.report() if "leave-early" in label + detail]
        self.assertTrue(told, "nothing is said about the tag leave-early")
        self.assertNotIn("ok", told)

    def test_no_answer(self):
        for answer in BAD_ANSWERS:
            with self.subTest(str(answer)[:60]):
                self.server.broken = {("GET", "/api/"): answer}
                self.assertIn("fail", [level for level, _, _ in self.report()])

    def test_it_only_reads(self):
        self.report()
        self.assertEqual([c for c in self.server.calls if not c.startswith("GET ")], [])


if __name__ == "__main__":
    unittest.main()
