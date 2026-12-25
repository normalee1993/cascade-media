"""Tests for the Trakt sign-in on its own address (trakt_client.py, v1.13.3) and
for everything that goes through it: discovery, its commands, the settings page.

Trakt is faked where requests hands a finished request to the network, so the
tests see what would go over the wire, and a redirect that is followed shows up
as a second request. Time is moved by hand; nobody waits. The tests about two
processes and about a stop in the middle use real processes and a small Trakt on
127.0.0.1.
"""

import ast
import contextlib
import glob
import hashlib
import http.client
import io
import json
import logging
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch
from urllib.parse import parse_qsl, urlsplit

import requests
import urllib3

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ.setdefault("DATA_DIR", "/tmp/media-automation-tests")

import alerts
import db
import trakt_client
import trakt_discovery as td
from version import VERSION
from webui import schema, trakt_auth


def invented(name):
    """Looks like a Trakt token: 64 hex digits."""
    return hashlib.sha256(f"invented {name}".encode()).hexdigest()


CLIENT_ID, CLIENT_SECRET = "client-id-invented", invented("client secret")
OLD, OLD_REFRESH = invented("old access"), invented("old refresh")
NEW, NEW_REFRESH = invented("new access"), invented("new refresh")
PAGE, PAGE_REFRESH = invented("page access"), invented("page refresh")
DEVICE = invented("device code")
SECRETS = (CLIENT_SECRET, OLD, OLD_REFRESH, NEW, NEW_REFRESH, PAGE, PAGE_REFRESH, DEVICE)

WEEK = 7 * 86400
GOOD = (200, {"access_token": NEW, "refresh_token": NEW_REFRESH, "expires_in": WEEK, "token_type": "bearer"})
FROM_PAGE = {"access_token": PAGE, "refresh_token": PAGE_REFRESH, "expires_in": WEEK}
CODE = (200, {"device_code": DEVICE, "user_code": "ABCD1234", "interval": 5, "expires_in": 600,
              "verification_url": "https://trakt.tv/activate"})
INVALID_GRANT = (400, {"error": "invalid_grant", "error_description": "The provided grant is invalid"})
INVALID_CLIENT = (401, {"error": "invalid_client", "error_description": "Client authentication failed"})
FIREWALL = (403, "<!DOCTYPE html><html><title>Attention Required!</title></html>")
MOVED = (302, "", {"Location": "https://auth.trakt.tv/elsewhere"})
TOKEN, DEVICE_CODE, DEVICE_TOKEN = "/oauth/token", "/oauth/device/code", "/oauth/device/token"


# ---- failures the way requests reports them ---------------------------------
def no_connection(reason):
    pool = urllib3.HTTPSConnectionPool("auth.trakt.tv")
    return requests.exceptions.ConnectionError(urllib3.exceptions.MaxRetryError(pool, TOKEN, reason))


def broken_off(cause):
    """The connection stood and the request was out when it broke."""
    return requests.exceptions.ConnectionError(urllib3.exceptions.ProtocolError("Connection aborted.", cause))


_wire = urllib3.connection.HTTPSConnection("auth.trakt.tv")
NEVER_SENT = {
    "refused": no_connection(urllib3.exceptions.NewConnectionError(_wire, "Connection refused")),
    "unknown name": no_connection(urllib3.exceptions.NameResolutionError(
        "auth.trakt.tv", _wire, socket.gaierror(-2, "Name or service not known"))),
    "certificate": requests.exceptions.SSLError(urllib3.exceptions.MaxRetryError(
        urllib3.HTTPSConnectionPool("auth.trakt.tv"), TOKEN, urllib3.exceptions.SSLError("certificate verify failed"))),
    "no answer to the call": requests.exceptions.ConnectTimeout("connect timeout"),
}
MAYBE_SENT = {
    "read timeout": requests.exceptions.ReadTimeout("read timeout=30"),
    "reset": broken_off(ConnectionResetError(104, "Connection reset by peer")),
    "hung up": broken_off(http.client.RemoteDisconnected("Remote end closed connection without response")),
    "half an answer": requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead"),
}


def response(status, data=None, headers=None, request=None):
    """A real requests.Response. A dict is sent as JSON, a text as a web page."""
    out = requests.Response()
    out.status_code, out.request, out.url = status, request, getattr(request, "url", None)
    page = isinstance(data, str)
    out._content = (data if page else json.dumps(data)).encode() if data is not None else b""
    out._content_consumed, out.encoding = True, "utf-8"
    out.headers.update({"Content-Type": "text/html; charset=UTF-8" if page else "application/json", **(headers or {})})
    return out


class Sent:
    """One request as it would leave the house."""

    def __init__(self, request, timeout):
        self.method, self.url, self.headers, self.timeout = request.method, request.url, request.headers, timeout
        parts = urlsplit(request.url)
        self.host, self.path = f"{parts.scheme}://{parts.netloc}", parts.path
        body = request.body or b""
        body = body.decode() if isinstance(body, bytes) else body
        try:
            self.body = json.loads(body) if body else {}
        except ValueError:
            self.body = dict(parse_qsl(body))


class FakeTrakt:
    """Answers per path; the last answer of a path repeats. An answer is
    (status, data[, headers]), an exception, or a function that returns either."""

    def __init__(self):
        self.calls = []
        self.replies = {TOKEN: [GOOD], DEVICE_CODE: [CODE], DEVICE_TOKEN: [GOOD],
                        "/users/settings": [(200, {})], "/sync/last_activities": [(200, {"all": "x"})]}
        self._real_send = requests.adapters.HTTPAdapter.send

    def send(self, adapter, request, **kwargs):
        if urlsplit(request.url).hostname == "127.0.0.1":
            return self._real_send(adapter, request, **kwargs)
        call = Sent(request, kwargs.get("timeout"))
        self.calls.append(call)
        queue = self.replies.get(call.path, [(404, None)])
        reply = queue.pop(0) if len(queue) > 1 else queue[0]
        if callable(reply) and not isinstance(reply, BaseException):
            reply = reply()
        if isinstance(reply, BaseException):
            raise reply
        return response(*reply, request=request)

    def posts(self, path=None):
        return [c for c in self.calls if c.method == "POST" and path in (None, c.path)]


class Clock:
    """Real time plus what the test added. A sleep only moves the clock."""

    def __init__(self):
        self.ahead, self.sleeps, self.on_sleep = 0.0, [], None
        self._time, self._monotonic = time.time, time.monotonic

    def time(self):
        return self._time() + self.ahead

    def monotonic(self):
        return self._monotonic() + self.ahead

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.ahead += seconds
        hook, self.on_sleep = self.on_sleep, None  # runs once
        if hook:
            hook()

    def advance(self, **kwargs):
        self.ahead += timedelta(**kwargs).total_seconds()

    def now(self, tz=None):
        return datetime.fromtimestamp(self.time(), tz)

    def patches(self, *modules):
        clock = self

        class Moved(datetime):
            @classmethod
            def now(cls, tz=None):
                return clock.now(tz)

            @classmethod
            def utcnow(cls):
                return clock.now(timezone.utc).replace(tzinfo=None)

        out = [patch.object(time, name, getattr(self, name)) for name in ("time", "monotonic", "sleep")]
        for module in modules:
            used = getattr(module, "datetime", None)
            if used is datetime:
                out.append(patch.object(module, "datetime", Moved))
            elif isinstance(used, types.ModuleType):  # `import datetime`
                out.append(patch.object(module, "datetime", types.SimpleNamespace(**{**vars(used), "datetime": Moved})))
        return out


class TraktCase(unittest.TestCase):
    """A real database file, a faked Trakt, a clock to move, every message caught."""

    move_time = True

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.path = os.path.join(self.dir, "a.db")
        self.patch(patch.dict(os.environ, {
            "DB_PATH": self.path, "TRAKT_CLIENT_ID": CLIENT_ID, "TRAKT_CLIENT_SECRET": CLIENT_SECRET,
            "DRY_RUN": "false", "ALERT_WEBHOOK_URL": "", "SMTP_HOST": "", "ALERT_EMAIL_TO": "",
            "TRAKT_DISCOVERY_TZ": "UTC", "NO_PROXY": "*"}))
        for name, value in (("DB_PATH", self.path), ("TRAKT_CLIENT_ID", CLIENT_ID),
                            ("TRAKT_CLIENT_SECRET", CLIENT_SECRET)):
            self.patch(patch.object(td, name, value, create=True))
        self.clock = Clock()
        if self.move_time:
            for p in self.clock.patches(trakt_client, db, alerts, td, trakt_auth):
                self.patch(p)
        self.trakt = FakeTrakt()
        fake = self.trakt
        self.patch(patch.object(requests.adapters.HTTPAdapter, "send",
                                lambda adapter, request, **kw: fake.send(adapter, request, **kw)))
        self.sent = []       # (subject, message)
        self.patch(patch.object(alerts, "deliver", self._deliver))
        self._forget()
        self.addCleanup(self._forget)
        self._catch_logs()
        self.conn = self.open(td.init_db)

    def _forget(self):
        """What a process remembers besides the database."""
        td._token_cache.clear()
        alerts._memory.clear()
        trakt_auth.cancel()
        trakt_auth._verify_cache.update(token=None, at=0.0, ok=None)

    def _catch_logs(self):
        self.logs, root = [], logging.getLogger()

        class Keep(logging.Handler):
            def emit(handler, record):
                self.logs.append((record.levelno, logging.Formatter().format(record)))

        before = root.handlers[:], root.level
        root.handlers[:] = [Keep()]
        root.setLevel(logging.DEBUG)
        self.addCleanup(lambda: (root.handlers.__setitem__(slice(None), before[0]), root.setLevel(before[1])))

    def _deliver(self, subject, message, *args, **kwargs):
        self.sent.append((subject, message))
        return {"webhook": (True, 204), "email": None}

    def patch(self, p):
        out = p.start()
        self.addCleanup(p.stop)
        return out

    def open(self, how=db.connect):
        conn = how()
        self.addCleanup(conn.close)
        return conn

    def tearDown(self):
        """What must hold after every single test."""
        for call in self.trakt.calls:
            if "/oauth/" in call.url:
                self.assertEqual(call.host, "https://auth.trakt.tv", "a sign-in call to another address")
        kept = [row[0] for row in self.open(lambda: sqlite3.connect(self.path)).execute("SELECT value FROM app_state")]
        for secret in SECRETS:
            for where, texts in (("log", [text for _, text in self.logs]), ("app_state", kept),
                                 ("alert", [f"{s}\n{m}" for s, m in self.sent])):
                for text in texts:
                    self.assertNotIn(secret[:12], text, f"a token or the secret is in: {where}")
        self.assertNotIn(signal.SIGTERM, signal.pthread_sigmask(signal.SIG_BLOCK, []),
                         "this process can not be stopped any more")

    # ---- the stored sign-in ----
    def store(self, access=OLD, refresh=OLD_REFRESH, conn=None, **left):
        """Tokens that end after `left`, written the way every older version did."""
        conn, now = conn or self.conn, self.clock.now(timezone.utc)
        with conn:
            conn.execute("INSERT OR REPLACE INTO trakt_tokens (id, access_token, refresh_token, expires_at, created_at) "
                         "VALUES (1, ?, ?, ?, ?)",
                         (access, refresh, (now + timedelta(**left)).isoformat(), now.isoformat()))

    def row(self):
        conn = sqlite3.connect(self.path)
        try:
            return conn.execute("SELECT access_token, refresh_token FROM trakt_tokens").fetchone()
        finally:
            conn.close()

    def get(self, conn=None):
        return trakt_client.get_token(conn or self.conn)

    @property
    def renewals(self):
        return len(self.trakt.posts(TOKEN))

    def lines(self, level=logging.INFO):
        return [text for number, text in self.logs if number >= level]


# ---------------------------------------------------------------- the requests
class RequestTests(TraktCase):
    def test_headers(self):
        plain, signed = trakt_client.headers(), trakt_client.headers(OLD)
        self.assertEqual(plain["User-Agent"], f"cascade-media/{VERSION}")
        self.assertEqual(plain["Content-Type"], "application/json")
        self.assertEqual(plain["trakt-api-version"], "2")
        self.assertEqual(plain["trakt-api-key"], CLIENT_ID)
        self.assertNotIn("Authorization", plain)
        self.assertEqual(signed, {**plain, "Authorization": f"Bearer {OLD}"})

    def test_a_client_id_saved_a_moment_ago_counts(self):
        """The settings page saves it and connects without a restart."""
        with patch.dict(os.environ, {"TRAKT_CLIENT_ID": "saved-just-now", "TRAKT_CLIENT_SECRET": ""}):
            trakt_client.auth_post(DEVICE_CODE, {})
            self.assertEqual(trakt_client.headers()["trakt-api-key"], "saved-just-now")
        self.assertEqual(self.trakt.calls[0].body, {"client_id": "saved-just-now"})

    def test_auth_post_adds_the_app(self):
        trakt_client.auth_post(DEVICE_TOKEN, {"code": DEVICE})
        call = self.trakt.calls[0]
        self.assertEqual(call.url, "https://auth.trakt.tv/oauth/device/token")
        self.assertEqual(call.body, {"code": DEVICE, "client_id": CLIENT_ID, "client_secret": CLIENT_SECRET})

    def test_a_renewal_says_what_trakt_needs(self):
        self.store(days=2)
        self.assertEqual(self.get(), NEW)
        body = self.trakt.calls[0].body
        self.assertEqual(body, {"grant_type": "refresh_token", "refresh_token": OLD_REFRESH, "client_id": CLIENT_ID,
                                "client_secret": CLIENT_SECRET, "redirect_uri": "urn:ietf:wg:oauth:2.0:oob"})

    def test_a_renewal_without_a_client_secret(self):
        self.store(days=2)
        with patch.dict(os.environ, {"TRAKT_CLIENT_SECRET": ""}):
            self.assertEqual(self.get(), NEW)
        self.assertNotIn("client_secret", self.trakt.calls[0].body)

    def sign_in_page(self):
        ok, _ = trakt_auth.start()
        if ok:
            wait_for_sign_in(self)

    def every_way(self):
        """Name -> a run that ends in calls to Trakt's sign-in."""
        def renew():
            self.store(days=2)
            self.get()

        def renew_in_discovery():
            self.store(days=2)
            td._token_cache.clear()
            td.get_valid_token(self.conn)

        def command():
            with contextlib.redirect_stdout(io.StringIO()):
                td.init_device_auth(self.conn)

        return {"renewal": (renew, [TOKEN]), "renewal in discovery": (renew_in_discovery, [TOKEN]),
                "command": (command, [DEVICE_CODE, DEVICE_TOKEN]),
                "page": (self.sign_in_page, [DEVICE_CODE, DEVICE_TOKEN])}

    def test_every_sign_in_call(self):
        for name, (run, paths) in self.every_way().items():
            with self.subTest(name):
                self.trakt.calls.clear()
                run()
                calls = self.trakt.posts()
                self.assertEqual([c.path for c in calls], paths)
                for call in calls:
                    self.assertEqual(call.host, "https://auth.trakt.tv")
                    self.assertEqual(call.headers["User-Agent"], f"cascade-media/{VERSION}")
                    self.assertEqual(call.body["client_id"], CLIENT_ID)
                    self.assertIsNotNone(call.timeout, "could wait forever")

    def test_no_redirect_is_followed(self):
        """It would carry the renewal token to wherever the answer points."""
        for name, (run, paths) in self.every_way().items():
            for path in paths:
                with self.subTest(name, moved=path):
                    self.trakt.calls.clear()
                    before = self.trakt.replies[path]
                    self.trakt.replies[path] = [MOVED, before[0]]
                    db.del_state(self.conn, "trakt:auth")
                    run()
                    self.trakt.replies[path] = before
                    self.assertTrue(self.trakt.posts(path))
                    self.assertNotIn("/elsewhere", [c.path for c in self.trakt.calls])

    def test_data_calls_stay_where_they_are(self):
        self.store(days=5)
        self.trakt.replies["/users/me/watched/shows"] = [(200, [])]
        self.assertEqual(td.trakt_get("/users/me/watched/shows", auth_required=True, conn=self.conn), [])
        call = self.trakt.calls[0]
        self.assertEqual((call.method, call.host), ("GET", "https://api.trakt.tv"))
        self.assertEqual(call.headers["User-Agent"], f"cascade-media/{VERSION}")
        self.assertEqual(call.headers["trakt-api-key"], CLIENT_ID)
        self.assertEqual(call.headers["Authorization"], f"Bearer {OLD}")


def wait_for_sign_in(test):
    """The page's sign-in runs in a thread. Its result, as the page reads it."""
    for _ in range(600):
        result = trakt_auth.status()["result"]
        if result:
            return result
        threading.Event().wait(0.005)
    test.fail("the sign-in never finished")


# ---------------------------------------------------------------- get_token
class GetTokenTests(TraktCase):
    def test_more_than_three_days_left(self):
        self.store(days=3, hours=1)
        self.assertEqual(self.get(), OLD)
        self.assertEqual(trakt_client.renew(self.conn), OLD)
        self.assertEqual(self.trakt.calls, [])

    def test_renewed_with_less_than_three_days_left(self):
        self.store(days=2, hours=23)
        self.assertEqual(self.get(), NEW)
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))
        self.assertEqual(self.get(), NEW)
        self.assertEqual(self.renewals, 1)
        self.assertEqual(self.sent, [])
        self.assertEqual(self.clock.sleeps, [], "a renewal that works has nothing to wait for")
        left = datetime.fromisoformat(trakt_client.load_tokens(self.conn)["expires_at"]) - self.clock.now(timezone.utc)
        self.assertAlmostEqual(left.total_seconds(), WEEK, delta=60)

    def test_the_next_renewal_uses_the_new_token(self):
        self.store(days=2)
        self.get()
        self.clock.advance(days=5)
        self.get()
        self.assertEqual([c.body["refresh_token"] for c in self.trakt.posts(TOKEN)], [OLD_REFRESH, NEW_REFRESH])

    def test_exactly_one_line_in_the_log(self):
        self.store(days=2)
        self.get()
        day = (self.clock.now(timezone.utc) + timedelta(seconds=WEEK)).strftime("%Y-%m-%d")
        lines = self.lines()
        self.assertEqual(len(lines), 1, lines)
        self.assertRegex(lines[0], f"Trakt sign-in renewed through auth\\.trakt\\.tv, valid until {day}")

    def test_an_expired_sign_in_can_still_be_renewed(self):
        self.store(days=-20)
        self.assertEqual(self.get(), NEW)
        self.assertEqual(self.sent, [])

    def test_never_signed_in(self):
        self.assertIsNone(self.get())
        self.clock.advance(hours=24)
        self.assertIsNone(self.get())
        self.assertEqual(self.trakt.calls, [])
        self.assertEqual(len(self.sent), 1)
        self.assertIsNotNone(db.get_state(self.conn, "alert:trakt-auth"))

    def test_a_brand_new_database(self):
        """The settings page can be opened before discovery ever ran."""
        with patch.dict(os.environ, {"DB_PATH": os.path.join(self.dir, "new", "b.db")}):
            conn = self.open()
            self.assertIsNone(trakt_client.load_tokens(conn))
            self.assertIsNone(self.get(conn))
            trakt_auth.save_tokens(FROM_PAGE)
            self.assertEqual(self.get(conn), PAGE)

    def test_the_old_token_is_used_until_it_really_ends(self):
        self.store(hours=20)
        self.trakt.replies[TOKEN] = [NEVER_SENT["refused"]]
        self.assertEqual(self.get(), OLD)
        self.clock.advance(hours=19)
        self.assertEqual(self.get(), OLD)
        self.assertEqual(self.sent, [])     # nothing is lost yet
        self.clock.advance(hours=2)
        self.assertIsNone(self.get())
        self.assertEqual(len(self.sent), 1)
        self.clock.advance(hours=24)
        self.assertIsNone(self.get())
        self.assertEqual(len(self.sent), 1, "the same trouble must not mail every night")
        # Trakt is back: works again without anybody doing anything
        self.trakt.replies[TOKEN] = [GOOD]
        self.clock.advance(hours=2)
        self.assertEqual(self.get(), NEW)

    def test_an_expired_token_is_not_handed_out_while_resting(self):
        self.store(hours=-1)
        self.trakt.replies[TOKEN] = [MAYBE_SENT["read timeout"]]
        self.assertIsNone(self.get())
        self.assertIsNone(self.get())
        self.assertEqual(self.renewals, 1)
        self.assertEqual(len(self.sent), 1)

    def test_a_dry_run_renews_too(self):
        """Otherwise a week of trying things out would end the sign-in."""
        self.store(days=2)
        with patch.dict(os.environ, {"DRY_RUN": "true"}):
            self.assertEqual(self.get(), NEW)
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))

    def test_from_another_thread(self):
        """Signals can only be handled in the main thread."""
        self.store(days=2)
        out = []

        def run():
            try:
                out.append(self.get())
            except Exception as e:  # noqa: BLE001 - the test reports it
                out.append(e)

        thread = threading.Thread(target=run)
        thread.start()
        thread.join(10)
        self.assertEqual(out, [NEW])

    def test_the_caller_has_unsaved_work(self):
        self.store(days=2)
        self.conn.execute("INSERT INTO app_state VALUES ('work', '1', 'now')")
        self.assertTrue(self.conn.in_transaction)
        self.assertEqual(self.get(), NEW)
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))
        self.assertEqual(db.get_state(self.conn, "work"), 1)


# ---------------------------------------------------------------- the table of answers
class AnswerTests(TraktCase):
    def rests(self, reply, minutes, messages=0):
        """After `reply` the old token stays in use and nothing is sent for
        `minutes`, not even by a process that starts in the meantime."""
        self.store(days=2)
        self.trakt.replies[TOKEN] = [reply, GOOD]
        self.assertEqual(self.get(), OLD)
        self.assertEqual(self.row(), (OLD, OLD_REFRESH))
        self.assertEqual(self.renewals, 1, "a renewal token must not be sent twice")
        self.assertEqual(len(self.sent), messages, self.sent)
        for wait in (0, minutes - 2):
            self.clock.advance(minutes=wait)
            self._forget()
            later = self.open()
            self.assertEqual(self.get(later), OLD)
            self.assertEqual(trakt_client.renew(later), OLD)
            self.assertEqual(self.renewals, 1, f"sent again after {wait} of {minutes} minutes")
        self.clock.advance(minutes=4)
        self.assertEqual(self.get(), NEW)
        self.assertEqual(self.renewals, 2)
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))
        self.assertFalse(db.get_state(self.conn, "trakt:auth"))

    def again(self, name, *args, **kwargs):
        """One line of the table with a clean slate."""
        with self.subTest(name):
            self._forget()
            self.trakt.calls.clear()
            self.sent.clear()
            with self.conn:
                self.conn.execute("DELETE FROM app_state")
            self.rests(*args, **kwargs)

    def test_offline(self):
        for name, error in NEVER_SENT.items():
            self.again(name, error, 60)

    def test_refused(self):
        for name, reply in (("302", MOVED), ("307", (307, "", {"Location": "https://auth.trakt.tv/elsewhere"})),
                            ("404", (404, None)), ("405", (405, "<html></html>")), ("firewall", FIREWALL),
                            ("403 without a body", (403, None))):
            self.again(name, reply, 60, messages=1)

    def test_slow_down(self):
        for name, headers, minutes in (("no header", {}, 15), ("ten minutes", {"Retry-After": "600"}, 10),
                                       ("a day", {"Retry-After": "86400"}, 60),
                                       ("a date", {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}, 15)):
            self.again(name, (429, None, headers), minutes)

    def test_rejected(self):
        for name, reply in (("401", INVALID_CLIENT),
                            ("403", (403, {"error": "forbidden", "error_description": "App is not approved"})),
                            ("400", (400, {"error": "invalid_request", "error_description": "redirect_uri is off"}))):
            self.again(name, reply, 20 * 60, messages=1)
            said = " ".join(self.sent[0])
            self.assertIn(reply[1]["error"], said)
            self.assertIn(reply[1]["error_description"], said)

    def test_the_log_has_trakts_own_reason(self):
        self.store(days=2)
        self.trakt.replies[TOKEN] = [INVALID_CLIENT]
        self.get()
        self.assertIn("invalid_client", "\n".join(self.lines(logging.WARNING)))

    def test_broken_encryption_after_sending_is_not_offline(self):
        broken = requests.exceptions.SSLError(urllib3.exceptions.SSLError(
            "[SSL: DECRYPTION_FAILED_OR_BAD_RECORD_MAC] decryption failed or bad record mac"))
        self.again("bad record", broken, 6 * 60)

    def test_the_end_is_told_although_a_milder_alert_went_out(self):
        self.store(days=2, hours=1)
        self.trakt.replies[TOKEN] = [NEVER_SENT["refused"], FIREWALL]
        for _ in range(3):
            self.get()
            self.clock.advance(hours=24)
        self.assertIsNone(self.get())
        self.assertEqual([s for s, _ in self.sent], ["The Trakt sign-in could not be renewed",
                                                     "The Trakt sign-in has ended"])
        self.sent.clear()
        self.trakt.replies[TOKEN] = [GOOD]
        self.clock.advance(hours=24)
        self.assertEqual(self.get(), NEW)
        self.assertEqual([s for s, _ in self.sent], ["Trakt is connected again"])

    def test_the_all_clear_holds_nobody_up(self):
        self.store(days=2)
        self.trakt.replies[TOKEN] = [FIREWALL, GOOD]
        self.get()
        seen = []

        def deliver(subject, message, *args, **kwargs):
            with db.lock("trakt-renew") as free:
                seen.append((subject, free, signal.SIGTERM in signal.pthread_sigmask(signal.SIG_BLOCK, [])))
            return {"webhook": (True, 204), "email": None}
        self.clock.advance(hours=2)
        with patch.object(alerts, "deliver", deliver):
            self.assertEqual(self.get(), NEW)
        self.assertEqual(seen, [("Trakt is connected again", True, False)])

    def test_an_all_clear_that_was_cut_off_follows_the_next_night(self):
        self.store(days=2)
        self.trakt.replies[TOKEN] = [FIREWALL, GOOD]
        self.get()
        self.clock.advance(hours=2)
        with patch.object(trakt_client, "_all_well", side_effect=SystemExit):  # stopped right after the save
            with self.assertRaises(SystemExit):
                self.get()
        self.clock.advance(hours=22)
        self.assertEqual([self.get(), self.get()], [NEW, NEW])
        self.assertEqual([s for s, _ in self.sent][1:], ["Trakt is connected again"])

    def test_an_odd_end_date_does_not_cost_the_sign_in(self):
        for odd in ("604800.0", "7d", 10 ** 12, [1], None):
            with self.subTest(odd=odd):
                self.trakt.calls.clear()
                self.store(days=2)
                self.trakt.replies[TOKEN] = [(200, {**GOOD[1], "expires_in": odd})]
                self.assertEqual(self.get(), NEW)
                self.assertEqual(self.row(), (NEW, NEW_REFRESH))
        self.assertEqual(self.sent, [])

    def test_unknown(self):
        for name, error in MAYBE_SENT.items():
            self.again(name, error, 6 * 60)
        for status in (500, 502, 503, 520):
            self.again(status, (status, "<html>Bad gateway</html>"), 6 * 60)
        self.again("500 with JSON", (500, {"error": "server_error"}), 6 * 60)

    def test_dead(self):
        self.store(days=2)
        self.trakt.replies[TOKEN] = [INVALID_GRANT, GOOD]
        self.assertEqual(self.get(), OLD)
        self.assertEqual(len(self.sent), 1)
        said = " ".join(self.sent[0])
        self.assertIn("Reconnect", said)
        self.assertIn("settings page", said)
        self.clock.advance(hours=30)
        self.assertEqual(self.get(), OLD)
        for _ in range(3):
            self.clock.advance(days=10)
            self._forget()
            self.assertIsNone(self.get(self.open()))
        self.assertEqual(self.renewals, 1, "a dead renewal token must never be sent again")

    def test_a_new_sign_in_starts_renewals_again(self):
        def by_client():
            trakt_client.save_tokens(self.conn, FROM_PAGE)

        def by_page():
            trakt_auth.save_tokens(FROM_PAGE)

        def by_command():
            td.save_tokens(self.conn, FROM_PAGE)

        def by_an_older_version():  # knows nothing about app_state
            self.store(PAGE, PAGE_REFRESH, days=7)

        for how in (by_client, by_page, by_command, by_an_older_version):
            with self.subTest(how.__name__):
                self.store(days=2)
                self.trakt.calls.clear()
                self.trakt.replies[TOKEN] = [INVALID_GRANT, GOOD]
                self.get()
                how()
                self.assertEqual(self.get(), PAGE)
                self.assertEqual(self.renewals, 1)
                self.clock.advance(days=5)
                self.assertEqual(self.get(), NEW)
                self.assertEqual([c.body["refresh_token"] for c in self.trakt.posts(TOKEN)], [OLD_REFRESH, PAGE_REFRESH])

    def test_a_new_sign_in_also_ends_a_pause(self):
        self.store(days=2)
        self.trakt.replies[TOKEN] = [INVALID_CLIENT, GOOD]
        self.get()
        trakt_auth.save_tokens({**FROM_PAGE, "expires_in": 2 * 86400})
        self.assertFalse(db.get_state(self.conn, "trakt:auth"))
        self.assertEqual(self.get(), NEW)

    def test_the_next_trouble_is_told_at_once(self):
        """A new sign-in ends the old alert, so its three quiet days end too."""
        self.store(days=2)
        self.trakt.replies[TOKEN] = [INVALID_GRANT]
        self.get()
        trakt_client.save_sign_in(self.conn, {**FROM_PAGE, "expires_in": 2 * 86400})
        self.assertIsNone(db.get_state(self.conn, "alert:trakt-auth"))
        self.get()
        self.assertEqual(len([m for _, m in self.sent if "Reconnect" in m]), 2)

    def test_the_same_trouble_every_night_is_one_message(self):
        self.store(days=2, hours=20)
        self.trakt.replies[TOKEN] = [FIREWALL]
        for _ in range(3):
            self._forget()
            self.assertEqual(self.get(), OLD)
            self.clock.advance(hours=24)
        self.assertEqual(self.renewals, 3)
        self.assertEqual(len(self.sent), 1)

    def test_an_answer_nobody_can_read(self):
        """Trakt says yes, but there are no tokens in it. The old ones may still count."""
        for name, reply in (("web page", (200, "<html>Welcome</html>")), ("empty", (200, None)),
                            ("other fields", (200, {"status": "ok"})), ("a list", (200, []))):
            with self.subTest(name):
                self._forget()
                with self.conn:
                    self.conn.execute("DELETE FROM app_state")
                self.trakt.calls.clear()
                self.store(days=2)
                self.trakt.replies[TOKEN] = [reply]
                self.assertEqual(self.get(), OLD)
                self.assertEqual(self.get(), OLD)
                self.assertEqual(self.row(), (OLD, OLD_REFRESH))
                self.assertEqual(self.renewals, 1)

    def test_kinds(self):
        for reply, kind in ((MOVED, "refused"), ((404, None), "refused"), ((405, None), "refused"),
                            (FIREWALL, "refused"), ((403, None), "refused"), ((429, None), "slow_down"),
                            (INVALID_GRANT, "dead"), (INVALID_CLIENT, "rejected"),
                            ((400, {"error": "invalid_request"}), "rejected"), ((403, {"error": "x"}), "rejected"),
                            ((500, None), "unknown"), ((502, "<html></html>"), "unknown"), ((503, {}), "unknown")):
            with self.subTest(reply=reply):
                got, text = trakt_client.explain(response(*reply))
                self.assertEqual(got, kind)
                self.assertTrue(text)

    def test_only_a_clear_answer_kills_the_sign_in(self):
        """'dead' asks a person to sign in again, so nothing vague may count."""
        for reply in ((400, None), (400, "<html>invalid_grant</html>"), (400, ["invalid_grant"]), (400, "text"),
                      (400, {"error": None}), (400, {"error": {"code": 1}}), (418, None)):
            with self.subTest(reply=reply):
                self.assertNotEqual(trakt_client.explain(response(*reply))[0], "dead")

    def test_an_answer_that_repeats_the_token(self):
        """tearDown looks for it in the log, the alerts and the database."""
        for status, error in ((400, "invalid_grant"), (400, "invalid_request"), (401, "invalid_client")):
            with self.subTest(error):
                with self.conn:
                    self.conn.execute("DELETE FROM app_state")
                self.store(days=2)
                said = f"refresh_token {OLD_REFRESH} of client_secret={CLIENT_SECRET} is not valid"
                reply = (status, {"error": error, "error_description": said})
                self.trakt.replies[TOKEN] = [reply]
                self.get()
                self.assertTrue(self.sent)
                text = trakt_client.explain(response(*reply))[1]
                self.assertNotIn(OLD_REFRESH, text)
                self.assertNotIn(CLIENT_SECRET, text)


class RealConnectionTests(TraktCase):
    """The failures above, once each from a real socket."""

    def listen(self, answer):
        server = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(server.close)
        self.reached = []

        def run():
            with contextlib.suppress(OSError):
                while True:
                    conn, _ = server.accept()
                    self.reached.append(1)
                    conn.recv(65536)
                    if answer:
                        conn.sendall(answer)
                    conn.close()

        threading.Thread(target=run, daemon=True).start()
        return server.getsockname()[1]

    def rests(self, url, hours):
        self.store(days=2)
        with patch.object(trakt_client, "AUTH_URL", url):
            self.assertEqual(self.get(), OLD)
        self.clock.advance(hours=hours, minutes=-2)
        self.assertEqual(self.get(), OLD)
        self.assertEqual(self.renewals, 0)
        self.clock.advance(minutes=4)
        self.assertEqual(self.get(), NEW)

    def test_nobody_listens(self):
        with socket.create_server(("127.0.0.1", 0)) as free:
            port = free.getsockname()[1]
        self.rests(f"http://127.0.0.1:{port}", 1)

    def test_no_encryption(self):
        port = self.listen(b"HTTP/1.1 400 Bad Request\r\n\r\n")
        self.rests(f"https://127.0.0.1:{port}", 6)

    def test_hangs_up_after_the_request(self):
        port = self.listen(b"")
        self.rests(f"http://127.0.0.1:{port}", 6)
        self.assertEqual(len(self.reached), 1)


# ---------------------------------------------------------------- one at a time
class LockTests(TraktCase):
    def hold(self):
        """Another process holds the lock. Returns what lets it go."""
        cm = db.lock("trakt-renew")
        self.assertTrue(cm.__enter__())
        open_ = [True]

        def let_go():
            if open_:
                open_.clear()
                cm.__exit__(None, None, None)

        self.addCleanup(let_go)
        return let_go

    def test_renewed_while_waiting(self):
        self.store(days=2)
        let_go, other = self.hold(), self.open()

        def meanwhile():
            self.store(NEW, NEW_REFRESH, conn=other, days=7)
            let_go()

        self.clock.on_sleep = meanwhile
        self.assertEqual(self.get(), NEW)
        self.assertTrue(self.clock.sleeps, "it did not wait for the lock")
        self.assertEqual(self.trakt.calls, [])

    def test_the_other_one_failed_while_we_waited(self):
        """The pause after a failure counts for whoever was next in line as well."""
        for name, reply in (("timeout", MAYBE_SENT["read timeout"]), ("dead", INVALID_GRANT)):
            with self.subTest(name):
                with self.conn:
                    self.conn.execute("DELETE FROM app_state")
                self.trakt.calls.clear()
                self.trakt.replies[TOKEN] = [reply]
                self.store(days=2)
                let_go, other = self.hold(), self.open()

                def meanwhile():
                    let_go()
                    self.assertEqual(self.get(other), OLD)

                self.clock.on_sleep = meanwhile
                self.assertEqual(self.get(), OLD)
                self.assertEqual(self.renewals, 1)

    def test_the_other_one_hangs(self):
        """After 40 seconds go on with the token we have."""
        self.store(days=2)
        let_go = self.hold()
        self.assertEqual(self.get(), OLD)
        self.assertEqual(self.trakt.calls, [])
        self.assertAlmostEqual(sum(self.clock.sleeps), 40, delta=2)
        let_go()
        self.assertEqual(self.get(), NEW)   # that was no failure of Trakt: no pause

    def test_the_page_waits_for_a_renewal(self):
        """Without it the slower one of both would overwrite the newer sign-in."""
        self.store(days=2)
        let_go, seen = self.hold(), []

        def meanwhile():
            seen.append(self.row())
            let_go()

        self.clock.on_sleep = meanwhile
        trakt_auth.save_tokens(FROM_PAGE)
        self.assertEqual(seen, [(OLD, OLD_REFRESH)], "the page saved without the lock")
        self.assertEqual(self.row(), (PAGE, PAGE_REFRESH))

    def test_the_lock_is_free_again(self):
        for name, reply in (("good", GOOD), ("error", MAYBE_SENT["reset"]), ("dead", INVALID_GRANT),
                            ("nonsense", (200, "<html></html>"))):
            with self.subTest(name):
                with self.conn:
                    self.conn.execute("DELETE FROM app_state")
                self.store(days=2)
                self.trakt.replies[TOKEN] = [reply]
                self.get()
                with db.lock("trakt-renew") as mine:
                    self.assertTrue(mine)


# ---------------------------------------------------------------- the database
class BadDisk(sqlite3.Connection):
    """Fails the next `bad` writes to the table of the tokens."""

    bad, tries = 0, 0

    def cursor(self, factory=None):
        conn = self

        class Cursor(sqlite3.Cursor):
            def execute(cur, sql, *args):
                if "trakt_tokens" in sql and re.match(r"\s*(INSERT|REPLACE|UPDATE)", sql, re.I):
                    conn.tries += 1
                    if conn.bad > 0:
                        conn.bad -= 1
                        raise sqlite3.OperationalError("disk I/O error")
                return super().execute(sql, *args)

        return super().cursor(Cursor)

    def execute(self, sql, *args):
        return self.cursor().execute(sql, *args)


class DatabaseTests(TraktCase):
    def test_read_only(self):
        """Trakt would take the renewal token and we could not keep the new one."""
        self.store(days=2)
        conn = self.open(lambda: sqlite3.connect(f"file:{self.path}?mode=ro", uri=True))
        self.assertEqual(self.get(conn), OLD)
        self.assertEqual(self.get(conn), OLD)
        self.assertEqual(self.trakt.calls, [])
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.get(), NEW)   # as soon as it can be written

    def test_busy(self):
        self.store(days=2)
        conn = self.open(lambda: db.connect(busy_ms=20))
        writer = self.open()
        writer.execute("BEGIN IMMEDIATE")
        self.assertEqual(self.get(conn), OLD)
        self.assertEqual(self.trakt.calls, [])
        writer.rollback()
        self.assertEqual(self.get(conn), NEW)

    def bad_disk(self, times):
        conn = self.open(lambda: sqlite3.connect(self.path, factory=BadDisk))
        self.store(days=2)
        conn.bad = times
        return conn

    def test_the_third_try_saves(self):
        conn = self.bad_disk(2)
        self.assertEqual(self.get(conn), NEW)
        self.assertEqual(conn.tries, 3)
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))
        self.assertEqual(self.renewals, 1)
        self.assertEqual(self.sent, [])

    def test_saving_fails_for_good(self):
        conn = self.bad_disk(99)
        self.get(conn)
        self.assertEqual(conn.tries, 3)
        self.assertEqual(self.renewals, 1)
        self.assertEqual([s for s, _ in self.sent], ["Token persistence failure"])
        self.assertTrue(0 < sum(self.clock.sleeps) <= 30, self.clock.sleeps)
        self.clock.advance(hours=24)
        self.get(self.open())
        self.assertEqual(self.renewals, 1, "the spent token was sent again")
        self.assertEqual(len(self.sent), 1)

    @unittest.skipIf(os.geteuid() == 0, "root can open every file")
    def test_a_lock_file_of_somebody_else(self):
        self.store(days=2)
        lock = os.path.join(self.dir, ".lock-trakt-renew")
        with open(lock, "w"):
            os.chmod(lock, 0)
        self.assertEqual(self.get(), OLD)
        self.assertEqual(self.renewals, 0)
        self.assertIn(".lock-trakt-renew", self.sent[0][1])
        self.store(hours=-1)
        self.assertIsNone(self.get())
        self.assertEqual(len(self.sent), 2)
        self.assertIn(".lock-trakt-renew", self.sent[1][1], "the end must name the real reason")
        trakt_auth.save_tokens(FROM_PAGE)  # the approved code can't be used again
        self.assertEqual(self.row(), (PAGE, PAGE_REFRESH))


# ---------------------------------------------------------------- real processes
class SmallTrakt:
    """Trakt on 127.0.0.1. Like the real one it takes a renewal token once, at
    the moment the request arrives. The first answer waits for `go`."""

    def __init__(self, test):
        self.got, self.arrived, self.go = [], threading.Event(), threading.Event()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.got.append((self.path, body.get("refresh_token")))
                first = len(outer.got) == 1
                status, data = GOOD if first and body.get("refresh_token") == OLD_REFRESH else INVALID_GRANT
                outer.arrived.set()
                if first:
                    outer.go.wait(5)
                raw = json.dumps(data).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True).start()
        test.addCleanup(server.server_close)
        test.addCleanup(server.shutdown)
        test.addCleanup(self.go.set)
        self.url = f"http://127.0.0.1:{server.server_address[1]}"


CHILD = """
import sys, time
import db, trakt_client
trakt_client.AUTH_URL = sys.argv[1]
conn = db.connect()
print("ready", flush=True)
sys.stdin.readline()
print(trakt_client.get_token(conn), flush=True)
time.sleep(float(sys.argv[2]))
print("still here", flush=True)
"""


class ProcessTests(TraktCase):
    move_time = False

    def start(self, server, stay=0):
        child = subprocess.Popen([sys.executable, "-c", CHILD, server.url, str(stay)], cwd=ROOT, text=True,
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.addCleanup(lambda: (child.kill(), child.communicate()) if child.returncode is None else None)
        return child

    def begin(self, child):
        self.assertEqual(child.stdout.readline().strip(), "ready", child.poll() and child.stderr.read())

    def go(self, child):
        child.stdin.write("\n")
        child.stdin.flush()

    def at_the_lock(self, child):
        """Has the lock file open: holds the lock or waits for it."""
        folder = f"/proc/{child.pid}/fd"
        for _ in range(300):
            for fd in os.listdir(folder):
                with contextlib.suppress(OSError):
                    if ".lock-trakt-renew" in os.readlink(f"{folder}/{fd}"):
                        return True
            time.sleep(0.01)
        return False

    def test_two_at_once(self):
        """Nothing but the data folder is shared. Sent twice, the token is lost."""
        self.store(days=2)
        server = SmallTrakt(self)
        both = [self.start(server), self.start(server)]
        for child in both:
            self.begin(child)
        for child in both:
            self.go(child)
        self.assertTrue(server.arrived.wait(10))
        self.assertTrue(all([self.at_the_lock(child) for child in both]))
        server.go.set()
        out = [child.communicate(timeout=10) for child in both]
        self.assertEqual([text.split()[0] for text, _ in out], [NEW, NEW], [err for _, err in out])
        self.assertEqual(server.got, [(TOKEN, OLD_REFRESH)])
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))
        for _, err in out:
            for secret in SECRETS:
                self.assertNotIn(secret, err)

    def test_stopped_during_the_call(self):
        """docker stop between Trakt's answer and the save."""
        self.store(days=2)
        server = SmallTrakt(self)
        child = self.start(server, stay=3)
        self.begin(child)
        self.go(child)
        self.assertTrue(server.arrived.wait(10))
        child.send_signal(signal.SIGTERM)
        time.sleep(0.1)
        self.assertIsNone(child.poll(), "it ended while Trakt was answering")
        server.go.set()
        out, err = child.communicate(timeout=10)
        self.assertEqual(self.row(), (NEW, NEW_REFRESH), err)
        self.assertEqual(child.returncode, -signal.SIGTERM, "the stop was swallowed")
        self.assertNotIn("still here", out)

    def test_the_scheduler_waits_for_a_renewal(self):
        """It is process 1 of the container: when it ends, the kernel kills the
        renewing process, whatever signals that one holds back."""
        self.store(days=2)
        server = SmallTrakt(self)
        child = self.start(server)
        self.begin(child)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        env = {**os.environ, "WEBHOOK_PORT": str(port), "WEBUI_PASSWORD": "", "TRAKT_DISCOVERY_ENABLED": "false",
               "FAVORITES_ENABLED": "false", "RUN_CATCHUP_ON_START": "false", "DATA_DIR": self.dir,
               **{f"{name}_URL": "" for name in ("SONARR", "RADARR", "JELLYFIN", "SABNZBD", "SEERR")}}
        scheduler = subprocess.Popen([sys.executable, "scheduler.py"], cwd=ROOT, env=env, text=True,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.addCleanup(lambda: (scheduler.kill(), scheduler.communicate()) if scheduler.returncode is None else None)
        for line in scheduler.stdout:
            if "Playback check loop started" in line:
                break
        self.go(child)
        self.assertTrue(server.arrived.wait(10))
        scheduler.send_signal(signal.SIGTERM)
        with self.assertRaises(subprocess.TimeoutExpired, msg="the scheduler ended during the renewal"):
            scheduler.wait(1.5)
        server.go.set()
        self.assertEqual(scheduler.wait(10), 0)
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))


# ---------------------------------------------------------------- discovery and its commands
class DiscoveryTests(TraktCase):
    def run_command(self, fn, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            result = fn(*args)
        return result, out.getvalue()

    def only_trakt(self):
        """validate without the other services."""
        for name in dir(td):
            if name.startswith("_probe_") and name != "_probe_trakt":
                self.patch(patch.object(td, name))

    def test_renews_and_remembers_for_this_run(self):
        self.store(days=2)
        self.assertEqual([td.get_valid_token(self.conn) for _ in range(3)], [NEW] * 3)
        self.assertEqual(self.renewals, 1)
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))

    def test_goes_on_with_the_old_token(self):
        self.store(days=2)
        self.trakt.replies[TOKEN] = [INVALID_GRANT]
        self.assertEqual(td.get_valid_token(self.conn), OLD)

    def test_one_trouble_is_one_message(self):
        """Not one from discovery and one from trakt_client, and not one a night."""
        for name, reply in (("dead", INVALID_GRANT), ("offline", NEVER_SENT["refused"]), ("no tokens", None)):
            with self.subTest(name):
                with self.conn:
                    self.conn.execute("DELETE FROM app_state")
                    self.conn.execute("DELETE FROM trakt_tokens")
                self.sent.clear()
                if reply:
                    self.store(hours=-1)
                    self.trakt.replies[TOKEN] = [reply]
                for _ in range(3):
                    self._forget()      # every night is a new process
                    self.assertIsNone(td.get_valid_token(self.conn))
                    self.assertIsNone(td.get_valid_token(self.conn))
                    self.clock.advance(hours=23)
                self.assertEqual(len(self.sent), 1, self.sent)

    def test_validate_never_renews(self):
        self.only_trakt()
        self.store(hours=30)
        ok, out = self.run_command(td.cmd_validate, self.conn)
        self.assertTrue(ok, out)
        self.assertEqual(self.trakt.posts(), [])
        self.assertEqual([c.headers["Authorization"] for c in self.trakt.calls], [f"Bearer {OLD}"])
        self.assertEqual(self.row(), (OLD, OLD_REFRESH))
        self.assertIn("Trakt", out)
        self.says_when(out)

    def says_when(self, out):
        ends = datetime.fromisoformat(trakt_client.load_tokens(self.conn)["expires_at"])
        self.assertRegex(out, rf"{ends:%Y-%m-%d}|\d+ (day|hour)", "it does not say when the sign-in ends")

    def test_validate_with_an_expired_sign_in(self):
        self.only_trakt()
        self.store(hours=-1)
        ok, out = self.run_command(td.cmd_validate, self.conn)
        self.assertFalse(ok, out)
        self.assertEqual(self.trakt.posts(), [])

    def test_status_never_renews(self):
        for hours in (30, -1):
            with self.subTest(hours=hours):
                self.store(hours=hours)
                _, out = self.run_command(td.cmd_status, self.conn)
                self.assertEqual(self.trakt.posts(), [])
                self.assertEqual(self.row(), (OLD, OLD_REFRESH))
                if hours > 0:
                    self.says_when(out)

    def test_auth_command(self):
        for secret in (CLIENT_SECRET, ""):
            with self.subTest(secret=bool(secret)), patch.dict(os.environ, {"TRAKT_CLIENT_SECRET": secret}), \
                    patch.object(td, "TRAKT_CLIENT_SECRET", secret, create=True):
                self.trakt.calls.clear()
                self.trakt.replies[DEVICE_TOKEN] = [(400, None), (429, None), GOOD]
                ok, out = self.run_command(td.cmd_reauth, self.conn)
                self.assertTrue(ok)
                self.assertIn("ABCD1234", out)
                self.assertEqual(self.row(), (NEW, NEW_REFRESH))
                polls = self.trakt.posts(DEVICE_TOKEN)
                self.assertEqual([c.body["code"] for c in polls], [DEVICE] * 3)
                self.assertEqual({c.body.get("client_secret") for c in polls}, {secret or None})

    def test_auth_without_a_client_id(self):
        with patch.dict(os.environ, {"TRAKT_CLIENT_ID": ""}), patch.object(td, "TRAKT_CLIENT_ID", "", create=True):
            ok, out = self.run_command(td.init_device_auth, self.conn)
        self.assertFalse(ok)
        self.assertEqual(self.trakt.calls, [])
        self.assertIn("https://developer.trakt.tv/apps", "\n".join([out, *self.lines()]))


# ---------------------------------------------------------------- the settings page
class PageTests(TraktCase):
    def test_connecting(self):
        self.trakt.replies[DEVICE_TOKEN] = [(400, None), GOOD]
        self.assertTrue(trakt_auth.start()[0])
        self.assertTrue(wait_for_sign_in(self)["ok"])
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))
        self.assertEqual(trakt_auth.status()["state"], "connected")
        self.assertEqual(self.get(), NEW)

    def test_connecting_without_a_client_secret(self):
        with patch.dict(os.environ, {"TRAKT_CLIENT_SECRET": ""}):
            status = trakt_auth.status()
            self.assertTrue(status["configured"])
            self.assertEqual(status["state"], "disconnected")
            self.assertTrue(trakt_auth.start()[0])
            self.assertTrue(wait_for_sign_in(self)["ok"])
        self.assertEqual(self.row(), (NEW, NEW_REFRESH))
        for call in self.trakt.posts():
            self.assertNotIn("client_secret", call.body)

    def test_no_client_id(self):
        with patch.dict(os.environ, {"TRAKT_CLIENT_ID": ""}):
            self.assertEqual(trakt_auth.status()["state"], "unconfigured")
            self.assertFalse(trakt_auth.start()[0])
        self.assertEqual(self.trakt.calls, [])

    def test_looking_never_renews(self):
        self.store(hours=30)
        self.assertEqual(trakt_auth.status()["state"], "connected")
        self.assertEqual([(c.method, c.host, c.path) for c in self.trakt.calls],
                         [("GET", "https://api.trakt.tv", "/users/settings")])
        call = self.trakt.calls[0]
        self.assertEqual(call.headers["User-Agent"], f"cascade-media/{VERSION}")
        self.assertEqual(call.headers["Authorization"], f"Bearer {OLD}")
        self.assertFalse(trakt_auth.status()["needs_reconnect"])
        self.store(hours=-1)
        self.assertEqual(trakt_auth.status()["state"], "expired")
        self.assertEqual(self.trakt.posts(), [])
        self.assertEqual(self.row(), (OLD, OLD_REFRESH))

    def test_a_firewall_is_not_a_rejected_sign_in(self):
        """'Rejected' tells the user to sign in again, which would not help."""
        self.store(days=5)
        for reply, state in ((FIREWALL, "connected"), ((403, None), "connected"), ((502, None), "connected"),
                             ((403, {"error": "forbidden"}), "rejected"), ((401, None), "rejected")):
            with self.subTest(reply=reply):
                self._forget()
                self.trakt.replies["/users/settings"] = [reply]
                self.assertEqual(trakt_auth.status()["state"], state)

    def test_a_used_up_sign_in_asks_for_a_reconnect(self):
        self.store(days=2)
        self.trakt.replies[TOKEN] = [INVALID_GRANT]
        self.get()
        self.assertTrue(trakt_auth.status()["needs_reconnect"])
        trakt_auth.save_tokens(FROM_PAGE)
        self.assertFalse(trakt_auth.status()["needs_reconnect"])

    def test_what_start_says(self):
        self.trakt.replies[DEVICE_CODE] = [FIREWALL]
        self.assertEqual(trakt_auth.start(),
                         (False, "Trakt's firewall refused the request. Try again in a few minutes."))
        self.trakt.replies[DEVICE_CODE] = [(403, {"error": "invalid_client"})]
        ok, message = trakt_auth.start()
        self.assertFalse(ok)
        self.assertIn("client ID", message)
        self.assertNotIn("firewall", message)

    def test_a_firewall_while_waiting_for_the_approval(self):
        """Waiting on or giving up are both fine; blaming the client secret is not."""
        self.trakt.replies[DEVICE_TOKEN] = [FIREWALL, GOOD]
        trakt_auth.start()
        result = wait_for_sign_in(self)
        self.assertNotIn("secret", result["message"])
        self.assertTrue(result["ok"] or "firewall" in result["message"], result)

    def test_connecting_again_ends_the_alert(self):
        self.store(days=2)
        self.trakt.replies[TOKEN] = [INVALID_GRANT]
        self.get()
        self.assertIsNotNone(db.get_state(self.conn, "alert:trakt-auth"))
        trakt_auth.start()
        self.assertTrue(wait_for_sign_in(self)["ok"])
        self.assertIsNone(db.get_state(self.conn, "alert:trakt-auth"))
        self.assertFalse(db.get_state(self.conn, "trakt:auth"))


# ---------------------------------------------------------------- the source
def read(path):
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        return f.read()


def texts(path):
    """Every text in a Python file without comments and docstrings. The parts of
    an f-string stay together: f"{BASE}/x" is read as "{BASE}/x"."""
    tree = ast.parse(read(path), path)
    skip = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)}
    out = []
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            out.append("".join(p.value if isinstance(p, ast.Constant) else "{%s}" % ast.unparse(p.value)
                               for p in node.values))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in skip:
            out.append(node.value)
    return out


class SourceTests(unittest.TestCase):
    def test_no_sign_in_call_on_the_old_address(self):
        files = glob.glob(os.path.join(ROOT, "*.py")) + glob.glob(os.path.join(ROOT, "webui", "*.py"))
        self.assertGreater(len(files), 10)
        for path in files:
            for text in texts(path):
                self.assertNotRegex(text, r"(?i)(api\.trakt\.tv|\{[\w.]*(BASE|API)_URL\})/oauth", path)

    def test_the_app_page_has_moved(self):
        for path in ("trakt_client.py", "trakt_discovery.py", "webui/trakt_auth.py", "webui/schema.py",
                     "webui/static/js/panels/trakt.js", ".env.example", "templates/cascade-media.xml", "README.md"):
            self.assertNotIn("trakt.tv/oauth/applications", read(path), path)
        self.assertIn("developer.trakt.tv/apps", schema.FIELDS["TRAKT_CLIENT_ID"]["help"])
        self.assertIn("only if your app has one", schema.FIELDS["TRAKT_CLIENT_SECRET"]["help"].lower())

    def test_the_notice_trakt_asks_for(self):
        """Only that it is there; which states show it is checked in a browser."""
        page = "".join(read(os.path.relpath(p, ROOT)) for p in glob.glob(os.path.join(ROOT, "webui", "static", "**"), recursive=True)
                       if p.endswith((".js", ".html")))
        self.assertIn("Cascade Media uses Trakt but is not endorsed or certified by Trakt", page)

    def test_the_scheduler_and_the_page_may_load_it(self):
        tree = ast.parse(read("trakt_client.py"))
        used = {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
        used |= {n.module.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
        self.assertLessEqual({m for m in used if m not in sys.stdlib_module_names},
                             {"db", "alerts", "version", "security_utils", "requests", "urllib3"})


if __name__ == "__main__":
    unittest.main()
