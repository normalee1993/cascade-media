"""Tests for the service helpers added in v1.13.2 (media_automation.py).

A fake requests.Session stands in for the services, so the tests see exactly
what would go over the wire: method, address, time limit and how often.
"""

import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import media_automation as ma
import trakt_discovery

BASE = {
    "SONARR_URL": "http://sonarr.test:8989",
    "RADARR_URL": "http://radarr.test:7878",
    "JELLYFIN_URL": "http://jellyfin.test:8096",
    "SABNZBD_URL": "http://sab.test:8080",
    "SABNZBD_API_KEY": "sab-key-invented",
    "SONARR_HEADERS": {"X-Api-Key": "sonarr-key-invented"},
    "RADARR_HEADERS": {"X-Api-Key": "radarr-key-invented"},
    "JELLYFIN_HEADERS": {"Authorization": 'MediaBrowser Token="jf-key-invented"'},
    "DRY_RUN": False,
}


class Answer:
    """A requests.Response with only what the code reads. data=None: no body."""

    def __init__(self, status=200, data=None, headers=None):
        self.status_code = status
        self.headers = headers or {}
        self._data = data
        self.ok = status < 400
        self.content = b"" if data is None else b"{}"
        self.text = "" if data is None else str(data)

    def json(self):
        if self._data is None:
            raise requests.exceptions.JSONDecodeError("no body", "", 0)
        return self._data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.exceptions.HTTPError(f"{self.status_code} Error", response=self)


class Call:
    def __init__(self, method, url, params, kwargs):
        self.method, self.url, self.kwargs = method, url, kwargs
        self.path = urlsplit(url).path
        self.query = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
        self.query.update({k: str(v) for k, v in (params or {}).items()})
        self.timeout = kwargs.get("timeout")


class Service:
    """Answers every call with `reply(call)` (or the same answer each time) and
    writes the calls down. An exception as reply is raised."""

    def __init__(self, reply=None):
        self.calls = []
        self._reply = reply if reply is not None else Answer(200, {})

    def _do(self, method, url, params=None, **kwargs):
        call = Call(method, url, params, kwargs)
        self.calls.append(call)
        out = self._reply(call) if callable(self._reply) else self._reply
        if isinstance(out, Exception):
            raise out
        return out

    def get(self, url, **kw):
        return self._do("GET", url, **kw)

    def post(self, url, **kw):
        return self._do("POST", url, **kw)

    def put(self, url, **kw):
        return self._do("PUT", url, **kw)

    def delete(self, url, **kw):
        return self._do("DELETE", url, **kw)


class HelperCase(unittest.TestCase):
    def setUp(self):
        for name, value in BASE.items():
            p = patch.object(ma, name, value)
            p.start()
            self.addCleanup(p.stop)
        self.sleeps = []
        p = patch.object(ma.time, "sleep", side_effect=self.sleeps.append)
        p.start()
        self.addCleanup(p.stop)

    def swallow(self, fn):
        """Run fn; the outcome does not matter here, only what it did."""
        try:
            return fn()
        except requests.exceptions.RequestException as e:
            return e


# ---------------------------------------------------------------- call_policy
class CallPolicyTests(HelperCase):
    def test_outside_nothing_changed(self):
        svc = Service(Answer(500))
        with self.assertRaises(requests.exceptions.HTTPError):
            ma.sonarr_get("/x", session=svc)
        self.assertEqual([c.timeout for c in svc.calls], [30, 30, 30])
        self.assertEqual(self.sleeps, [1, 2])

    def test_one_try_with_the_short_limit(self):
        svc = Service(Answer(500))
        with ma.call_policy(60):
            with self.assertRaises(requests.exceptions.HTTPError):
                ma.sonarr_get("/x", session=svc)
        self.assertEqual(len(svc.calls), 1)
        self.assertEqual(svc.calls[0].timeout, 10)
        self.assertEqual(self.sleeps, [])

    def test_the_time_left_is_the_limit_when_it_is_shorter(self):
        svc = Service()
        with ma.call_policy(4):
            ma.sonarr_get("/x", session=svc)
        self.assertLessEqual(svc.calls[0].timeout, 4)
        self.assertGreater(svc.calls[0].timeout, 3)

    def test_own_timeout_and_retries(self):
        svc = Service(Answer(503))
        with ma.call_policy(60, timeout=3, retries=2):
            self.swallow(lambda: ma.radarr_get("/x", session=svc))
        self.assertEqual([c.timeout for c in svc.calls], [3, 3])
        self.assertEqual(self.sleeps, [])

    def test_rate_limit_does_not_wait(self):
        svc = Service(Answer(429, headers={"Retry-After": "60"}))
        with ma.call_policy(60):
            self.swallow(lambda: ma.sonarr_get("/x", session=svc))
        self.assertEqual(len(svc.calls), 1)
        self.assertEqual(self.sleeps, [])

    def test_no_connection_is_tried_once_without_waiting(self):
        svc = Service(requests.exceptions.ConnectionError("down"))
        with ma.call_policy(60):
            with self.assertRaises(requests.exceptions.ConnectionError):
                ma.jellyfin_get("/x", session=svc)
        self.assertEqual(len(svc.calls), 1)
        self.assertEqual(self.sleeps, [])

    def test_no_call_once_the_time_is_up(self):
        svc = Service()
        calls = (lambda: ma.sonarr_get("/x", session=svc), lambda: ma.radarr_put("/x", {}, session=svc),
                 lambda: ma.sonarr_delete("/x", session=svc), lambda: ma.radarr_delete("/x", session=svc),
                 lambda: ma.jellyfin_delete("/x", session=svc), lambda: ma.jellyfin_post("/x", session=svc),
                 lambda: ma.sabnzbd_api("queue", session=svc))
        with ma.call_policy(0):
            for fn in calls:
                with self.assertRaises(ma.BudgetExceeded):
                    fn()
        self.assertEqual(svc.calls, [])

    def test_time_runs_out_between_two_tries(self):
        """BudgetExceeded is a Timeout; the retry loop must not treat it as one more try."""
        def slow(call):
            time_passes()
            return requests.exceptions.ReadTimeout("slow")

        def time_passes():
            threading.Event().wait(0.05)

        svc = Service(slow)
        with ma.call_policy(0.04, retries=5):
            with self.assertRaises(requests.exceptions.Timeout):
                ma.sonarr_get("/x", session=svc)
        self.assertEqual(len(svc.calls), 1)

    def test_it_is_a_timeout_for_older_callers(self):
        self.assertTrue(issubclass(ma.BudgetExceeded, requests.exceptions.Timeout))

    def test_old_behaviour_is_back_afterwards_also_after_an_error(self):
        with self.assertRaises(RuntimeError):
            with ma.call_policy(0):
                raise RuntimeError("step failed")
        svc = Service(Answer(500))
        self.swallow(lambda: ma.sonarr_get("/x", session=svc))
        self.assertEqual([c.timeout for c in svc.calls], [30, 30, 30])

    def test_nested_keeps_the_shorter_deadline(self):
        svc = Service()
        with ma.call_policy(0):
            with ma.call_policy(60):
                with self.assertRaises(ma.BudgetExceeded):
                    ma.sonarr_get("/x", session=svc)
        with ma.call_policy(60):
            with ma.call_policy(2):
                ma.sonarr_get("/x", session=svc)
            ma.sonarr_get("/x", session=svc)
        self.assertLessEqual(svc.calls[0].timeout, 2)
        self.assertEqual(svc.calls[1].timeout, 10)  # the outer policy again
        ma.sonarr_get("/x", session=svc)
        self.assertEqual(svc.calls[2].timeout, 30)

    def test_one_thread_does_not_change_another(self):
        """The playback thread's limit must never reach a thread of the web page or the watchdog."""
        svc, outcome = Service(Answer(500)), []

        def other():
            outcome.append(self.swallow(lambda: ma.sonarr_get("/x", session=svc)))

        with ma.call_policy(0):
            t = threading.Thread(target=other)
            t.start()
            t.join(5)
        self.assertNotIsInstance(outcome[0], ma.BudgetExceeded)
        self.assertEqual([c.timeout for c in svc.calls], [30, 30, 30])

    def test_a_policy_in_another_thread_does_not_reach_this_one(self):
        inside, leave = threading.Event(), threading.Event()

        def other():
            with ma.call_policy(0):
                inside.set()
                leave.wait(5)

        t = threading.Thread(target=other)
        t.start()
        self.assertTrue(inside.wait(5))
        svc = Service()
        ma.sonarr_get("/x", session=svc)
        leave.set()
        t.join(5)
        self.assertEqual(svc.calls[0].timeout, 30)

    def test_the_second_call_of_a_redirect_is_limited_too(self):
        def reply(call):
            if call.path.endswith("/x"):
                return Answer(301, headers={"Location": "http://sonarr.test:8989/api/v3/y"})
            return Answer(200, {"ok": 1})

        svc = Service(reply)
        with ma.call_policy(60):
            self.assertEqual(ma.sonarr_get("/x", session=svc), {"ok": 1})
        self.assertEqual(len(svc.calls), 2)
        self.assertTrue(all(c.timeout <= 10 for c in svc.calls))


# ------------------------------------------------------------------- deletes
class DeleteTests(HelperCase):
    HELPERS = (("sonarr_delete", "http://sonarr.test:8989/api/v3/thing/5"),
               ("radarr_delete", "http://radarr.test:7878/api/v3/thing/5"),
               ("jellyfin_delete", "http://jellyfin.test:8096/thing/5"))

    def each(self):
        for name, url in self.HELPERS:
            with self.subTest(name):
                self.sleeps.clear()
                yield name, getattr(ma, name), url

    def test_sends_one_delete_with_the_right_key(self):
        keys = {"sonarr_delete": "sonarr-key-invented", "radarr_delete": "radarr-key-invented",
                "jellyfin_delete": "jf-key-invented"}
        for name, fn, url in self.each():
            svc = Service(Answer(200, {"done": True}))
            self.assertIsNotNone(fn("/thing/5", session=svc))
            self.assertEqual([(c.method, c.url) for c in svc.calls], [("DELETE", url)])
            self.assertIn(keys[name], str(svc.calls[0].kwargs["headers"]))
            self.assertEqual(svc.calls[0].timeout, 30)

    def test_already_gone_is_fine(self):
        for name, fn, _ in self.each():
            svc = Service(Answer(404, {"message": "NotFound"}))
            self.assertEqual(fn("/thing/5", session=svc), {})
            self.assertEqual(len(svc.calls), 1)

    def test_a_refusal_is_not_tried_again(self):
        for name, fn, _ in self.each():
            for status in (400, 401, 403, 409):
                svc = Service(Answer(status, {}))
                with self.assertRaises(requests.exceptions.HTTPError):
                    fn("/thing/5", session=svc)
                self.assertEqual(len(svc.calls), 1, status)
        self.assertEqual(self.sleeps, [])

    def test_a_service_in_trouble_is_tried_three_times(self):
        for name, fn, _ in self.each():
            for trouble in (Answer(503, {}), requests.exceptions.ConnectionError("down")):
                svc = Service(trouble)
                with self.assertRaises(requests.exceptions.RequestException):
                    fn("/thing/5", session=svc)
                self.assertEqual(len(svc.calls), 3)

    def test_inside_a_policy_once_and_short(self):
        for name, fn, _ in self.each():
            svc = Service(Answer(503, {}))
            with ma.call_policy(60, timeout=5):
                self.swallow(lambda: fn("/thing/5", session=svc))
            self.assertEqual([c.timeout for c in svc.calls], [5])
            self.assertEqual(self.sleeps, [])

    def test_dry_run_deletes_nothing_and_says_so(self):
        for name, fn, _ in self.each():
            svc = Service()
            with patch.object(ma, "DRY_RUN", True), \
                 self.assertLogs("media-automation", "INFO") as logged, \
                 patch.object(ma.requests, "delete") as real:
                fn("/thing/5", session=svc)
            self.assertEqual(svc.calls, [])
            real.assert_not_called()
            self.assertIn("DRY RUN", "\n".join(logged.output))

    def test_never_follows_a_redirect(self):
        for name, fn, url in self.each():
            svc = Service(Answer(302, headers={"Location": "http://elsewhere.test/api/v3/thing/5"}))
            with self.assertRaises(requests.exceptions.RequestException):
                fn("/thing/5", session=svc)
            for call in svc.calls:
                self.assertEqual(call.url, url)
                self.assertIs(call.kwargs.get("allow_redirects"), False)

    def test_an_answer_without_a_body_is_a_success(self):
        """Jellyfin answers a delete with 204 and nothing else."""
        for name, fn, _ in self.each():
            svc = Service(Answer(204))
            fn("/thing/5", session=svc)
            self.assertEqual(len(svc.calls), 1)

    def test_without_a_session_it_uses_requests(self):
        for name, fn, url in self.each():
            with patch.object(ma.requests, "delete", return_value=Answer(200, {})) as real:
                fn("/thing/5")
            self.assertEqual(real.call_args[0][0], url)

    def test_a_password_in_the_address_stays_out_of_the_log(self):
        with patch.object(ma, "RADARR_URL", "http://me:pw-invented@radarr.test"), \
             self.assertLogs("media-automation") as logged:
            error = self.swallow(lambda: ma.radarr_delete(
                "/thing/5", session=Service(requests.exceptions.ConnectionError(
                    "http://me:pw-invented@radarr.test/api/v3/thing/5 refused"))))
        self.assertNotIn("pw-invented", "\n".join(logged.output) + str(error))


class JellyfinTests(HelperCase):
    def test_delete_passes_parameters_and_gives_the_answer(self):
        svc = Service(Answer(200, {"deleted": 2}))
        self.assertEqual(ma.jellyfin_delete("/items", params={"ids": "a,b"}, session=svc), {"deleted": 2})
        self.assertEqual(svc.calls[0].query, {"ids": "a,b"})

    def test_post_passes_parameters_and_gives_the_answer(self):
        svc = Service(Answer(200, {"Id": "new"}))
        self.assertEqual(ma.jellyfin_post("/things", params={"name": "x"}, session=svc), {"Id": "new"})
        self.assertEqual((svc.calls[0].method, svc.calls[0].url, svc.calls[0].query),
                         ("POST", "http://jellyfin.test:8096/things", {"name": "x"}))
        self.assertIn("jf-key-invented", str(svc.calls[0].kwargs["headers"]))
        self.assertEqual(ma.jellyfin_post("/things", session=Service(Answer(404, {}))), {})

    def test_post_in_a_dry_run_sends_nothing(self):
        svc = Service()
        with patch.object(ma, "DRY_RUN", True), \
             self.assertLogs("media-automation", "INFO") as logged, \
             patch.object(ma.requests, "post") as real:
            ma.jellyfin_post("/things", session=svc)
        self.assertEqual(svc.calls, [])
        real.assert_not_called()
        self.assertIn("DRY RUN", "\n".join(logged.output))

    def test_post_errors_are_raised(self):
        with self.assertRaises(requests.exceptions.HTTPError):
            ma.jellyfin_post("/things", session=Service(Answer(401, {})))


# ------------------------------------------------------------------ arr_queue
class ArrQueueTests(HelperCase):
    def queue(self, total, broken_page=None, broken=None, claims=None):
        """A queue of `total` jobs behind the paged endpoint."""
        def reply(call):
            self.assertTrue(call.path.endswith("/api/v3/queue"), call.path)
            page, size = int(call.query.get("page", 1)), int(call.query["pageSize"])
            if page == broken_page:
                return broken
            rows = [{"id": i} for i in range(total)][(page - 1) * size: page * size]
            return Answer(200, {"page": page, "pageSize": size, "records": rows,
                                "totalRecords": total if claims is None else claims})
        return Service(reply)

    def test_reads_every_page_of_200(self):
        for app, host in (("sonarr", "sonarr.test"), ("radarr", "radarr.test")):
            svc = self.queue(450)
            rows = ma.arr_queue(app, session=svc)
            self.assertEqual([r["id"] for r in rows], list(range(450)))
            self.assertEqual([c.query["page"] for c in svc.calls], ["1", "2", "3"])
            self.assertEqual({c.query["pageSize"] for c in svc.calls}, {"200"})
            self.assertTrue(all(host in c.url for c in svc.calls))

    def test_an_empty_queue_is_a_list_not_none(self):
        self.assertEqual(ma.arr_queue("radarr", session=self.queue(0)), [])

    def test_exactly_one_full_page(self):
        self.assertEqual(len(ma.arr_queue("sonarr", session=self.queue(200))), 200)

    def test_none_when_any_page_fails(self):
        """Half a queue would look like 'the other half is finished'."""
        for page in (1, 2, 3):
            for broken in (Answer(500, {}), Answer(401, {}), Answer(200, None), Answer(200, []),
                           Answer(200, {"message": "x"}), requests.exceptions.ConnectionError("down"),
                           requests.exceptions.ReadTimeout("slow")):
                got = ma.arr_queue("sonarr", session=self.queue(450, broken_page=page, broken=broken))
                self.assertIsNone(got, (page, broken))

    def test_time_up_never_gives_half_a_queue(self):
        def reply(call):
            threading.Event().wait(0.03)
            return Answer(200, {"records": [{"id": 1}] * 200, "totalRecords": 450})

        with ma.call_policy(0.02):
            try:
                self.assertIsNone(ma.arr_queue("sonarr", session=Service(reply)))
            except ma.BudgetExceeded:
                pass

    def test_time_up_gets_through(self):
        svc = Service()
        with ma.call_policy(0):
            for app in ("sonarr", "radarr"):
                with self.assertRaises(ma.BudgetExceeded):
                    ma.arr_queue(app, session=svc)
        self.assertEqual(svc.calls, [])

    def test_a_timeout_of_the_last_call_before_the_limit_is_the_limit(self):
        def slow(call):
            threading.Event().wait(0.03)
            raise requests.exceptions.ReadTimeout("read timed out")

        with ma.call_policy(0.02), self.assertRaises(ma.BudgetExceeded):
            ma.arr_queue("radarr", session=Service(slow))
        with ma.call_policy(60):  # time left: one slow answer, like any other failed read
            self.assertIsNone(ma.arr_queue("radarr", session=Service(slow)))

    def moving(self, change):
        """A queue of 450 jobs in which `change(rows, number of the call)` happens after every call."""
        rows = [{"id": i} for i in range(450)]

        def reply(call):
            page, size = int(call.query["page"]), int(call.query["pageSize"])
            answer = Answer(200, {"records": rows[(page - 1) * size: page * size], "totalRecords": len(rows)})
            change(rows, len(svc.calls))
            return answer
        svc = Service(reply)
        return svc, rows

    def test_a_queue_that_changes_between_two_pages_is_read_again(self):
        """One finished download moves number 200 from page 2 to page 1, and nobody sees it."""
        def swap(rows, _):  # the total stays the same: only the record seen twice gives it away
            rows.insert(0, {"id": 1000})
            rows.pop()

        for name, change in (("shrinks", lambda rows, _: rows.pop(5)), ("swaps", swap),
                             ("grows", lambda rows, _: rows.append({"id": 1000}))):
            for when in (1, 2):
                with self.subTest(name, when=when):
                    svc, rows = self.moving(lambda rows, n: change(rows, n) if n == when else None)
                    got = ma.arr_queue("sonarr", session=svc)
                    self.assertEqual([r["id"] for r in got], [r["id"] for r in rows])
                    self.assertLessEqual(len(svc.calls), 6)

    def test_a_queue_that_never_stands_still_is_unknown(self):
        for name, change in (("shrinks", lambda rows, _: rows.pop(0)),
                             ("grows", lambda rows, n: rows.append({"id": 1000 + n})),
                             ("grows fast", lambda rows, n: rows.extend({"id": 1000 * n + i} for i in range(300)))):
            with self.subTest(name):
                svc, _ = self.moving(change)
                self.assertIsNone(ma.arr_queue("sonarr", session=svc))
                self.assertLessEqual(len(svc.calls), 6)

    def test_a_total_that_is_too_high_does_not_loop(self):
        """The queue shrinks while we read it."""
        svc = self.queue(210, claims=100000)
        ma.arr_queue("sonarr", session=svc)
        self.assertLessEqual(len(svc.calls), 4)


# -------------------------------------------------------------------- SABnzbd
class SabnzbdTests(HelperCase):
    def test_errors_give_none_and_hide_the_key(self):
        for trouble in (requests.exceptions.ConnectionError("http://sab.test/api?apikey=sab-key-invented"),
                        requests.exceptions.ReadTimeout("slow"), Answer(500, {}), Answer(200, None)):
            with self.assertLogs("media-automation", "ERROR") as logged:
                self.assertIsNone(ma.sabnzbd_api("queue", session=Service(trouble)))
            self.assertNotIn("sab-key-invented", "\n".join(logged.output))

    def test_time_limit_inside_and_outside_a_policy(self):
        svc = Service(Answer(200, {"queue": {}}))
        ma.sabnzbd_api("queue", session=svc)
        with ma.call_policy(60):
            ma.sabnzbd_api("queue", session=svc)
        self.assertEqual([c.timeout for c in svc.calls], [30, 10])

    def test_time_up_gets_through(self):
        """Swallowed like the other errors, the rest of the step would go on without an answer."""
        svc = Service()
        with ma.call_policy(0):
            for fn in (lambda: ma.sabnzbd_api("queue", session=svc),
                       lambda: ma.sabnzbd_get_queue(session=svc),
                       lambda: ma.sabnzbd_set_priority("nzo", 1, session=svc),
                       lambda: ma.sabnzbd_switch("nzo", 0, session=svc)):
                with self.assertRaises(ma.BudgetExceeded):
                    fn()

    def test_set_priority_needs_a_position(self):
        for data, want in (({"status": True, "position": 3}, True), ({"position": 0}, True),
                           ({"position": -1}, False), ({"status": True}, False),
                           ({"status": False, "error": "API Key Incorrect"}, False),
                           ({"position": None}, False), ({"position": "x"}, False), ([], False)):
            got = ma.sabnzbd_set_priority("nzo-1", 1, session=Service(Answer(200, data)))
            self.assertIs(got, want, data)
        self.assertIs(ma.sabnzbd_set_priority("nzo-1", 1, session=Service(Answer(500, {}))), False)

    def test_set_priority_sends_what_it_did_before(self):
        svc = Service(Answer(200, {"position": 0}))
        ma.sabnzbd_set_priority("nzo-1", 2, session=svc)
        q = svc.calls[0].query
        self.assertEqual((q["mode"], q["name"], q["value"], q["value2"]), ("queue", "priority", "nzo-1", "2"))

    def test_switch_confirms_a_position(self):
        for data, want in (({"result": {"position": 0, "priority": 1}}, True),
                           ({"result": {"position": 4, "priority": 0}}, True),
                           ({"result": {"position": -1, "priority": 0}}, False),
                           ({"status": False, "error": "x"}, False), ({"result": None}, False),
                           ({}, False), ([], False)):
            svc = Service(Answer(200, data))
            self.assertIs(ma.sabnzbd_switch("nzo-1", 4, session=svc), want, data)
        q = svc.calls[0].query
        self.assertEqual((q["mode"], q["value"], q["value2"]), ("switch", "nzo-1", "4"))
        self.assertIs(ma.sabnzbd_switch("nzo-1", 4, session=Service(Answer(500, {}))), False)

    def test_switch_in_a_dry_run_sends_nothing(self):
        svc = Service(Answer(200, {"result": {"position": 0, "priority": 1}}))
        with patch.object(ma, "DRY_RUN", True):
            ma.sabnzbd_switch("nzo-1", 0, session=svc)
        self.assertEqual(svc.calls, [])


class RaisePriorityTests(HelperCase):
    def raise_(self, slot, level, answer=None):
        svc = Service(answer or Answer(200, {"status": True, "position": 1}))
        return ma.sabnzbd_raise_priority({"nzo_id": "nzo-1", **slot}, level, session=svc), svc

    def test_raises_a_lower_job(self):
        for label, level in (("Low", 0), ("Low", 1), ("Normal", 1), ("normal", 2), ("HIGH", 2), ("low", 2)):
            got, svc = self.raise_({"priority": label, "status": "Queued"}, level)
            self.assertIs(got, True, (label, level))
            self.assertEqual([(c.query["name"], c.query["value"], c.query["value2"]) for c in svc.calls],
                             [("priority", "nzo-1", str(level))])

    def test_never_lowers_and_never_repeats(self):
        for label, level in (("Normal", 0), ("High", 0), ("High", 1), ("high", 1), ("Force", 1), ("FORCE", 2),
                             ("Repair", 1), ("Repair", 2), ("repair", 0), ("Normal", -1), ("Low", -1)):
            got, svc = self.raise_({"priority": label, "status": "Queued"}, level)
            self.assertIsNone(got, (label, level))
            self.assertEqual(svc.calls, [], (label, level))

    def test_a_paused_job_is_never_touched(self):
        """Any priority change makes SABnzbd resume it."""
        for label in ("Low", "Normal", "High", "unknown"):
            for level in (0, 1, 2):
                got, svc = self.raise_({"priority": label, "status": "Paused"}, level)
                self.assertIsNone(got)
                self.assertEqual(svc.calls, [])

    def test_unknown_label_counts_as_normal(self):
        for slot in ({"priority": "Weird"}, {"priority": None}, {"priority": ""}, {}):
            got, svc = self.raise_(slot, 0)
            self.assertIsNone(got, slot)
            self.assertEqual(svc.calls, [])
            got, svc = self.raise_(slot, 1)
            self.assertIs(got, True, slot)

    def test_failure_is_false_not_none(self):
        for answer in (Answer(200, {"position": -1}), Answer(200, {"status": False}), Answer(500, {})):
            got, svc = self.raise_({"priority": "Low", "status": "Queued"}, 1, answer)
            self.assertIs(got, False)
            self.assertEqual(len(svc.calls), 1)

    def test_dry_run_changes_nothing(self):
        with patch.object(ma, "DRY_RUN", True):
            got, svc = self.raise_({"priority": "Low", "status": "Queued"}, 1)
        self.assertEqual(svc.calls, [])


# ------------------------------------------------------------------- database
class InitDbTests(unittest.TestCase):
    def test_both_modules_create_the_newer_tables(self):
        for module in (ma, trakt_discovery):
            folder = tempfile.mkdtemp()
            self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
            path = os.path.join(folder, "media_automation.db")
            with patch.object(module, "DB_PATH", path), patch.dict(os.environ, {"DB_PATH": path}):
                conn = module.init_db()
            try:
                names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master")}
                self.assertFalse(conn.in_transaction)
            finally:
                conn.close()
            self.assertLessEqual({"app_state", "job_runs"}, names, module.__name__)


if __name__ == "__main__":
    unittest.main()
