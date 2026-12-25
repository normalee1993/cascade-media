"""The settings page as it answers on an empty and on an invented database.

    python tests/webui_fixtures.py          what every GET route answers, as JSON
    python tests/webui_fixtures.py --page   the whole page test as one script for node:
                                            tests/js/dom.js, the answers, index.html, every script, smoke.js

The page is tested with exactly what Python sends, so the two can't drift apart.
On a computer without python and node, both run in containers:

    docker run --rm --network none --tmpfs /tmp:size=64m -v <worktree>:/code:ro -w /code \\
      --entrypoint python <image> tests/webui_fixtures.py --page | docker exec -i <any container with node> node -

Everything goes over a real loopback connection with the real password check.
"""

import base64
import collections
import contextlib
import importlib
import io
import json
import logging
import os
import re
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import BaseServer
from unittest.mock import patch
from urllib.parse import urlsplit

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import requests

import favorites
import keep
import media_automation as ma
import people
from tests import demo_data
from webui import overlay, schema, server, trakt_auth

PASSWORD = "correct-horse-demo"
KEY = "demo-key-0123456789abcdef"  # of every invented service; must never leave the server
STATIC = os.path.join(ROOT, "webui", "static")

_COMMON = {"FAVORITES_FROM_PROFILE": demo_data.PROFILES[0], "FAVORITES_TO_PROFILE": demo_data.PROFILES[1],
           "FAVORITES_JELLYFIN_USER_IDS": demo_data.ANNA, "KEEP_STAR_THRESHOLD": "8",
           "JELLYFIN_USER_IDS": f"{demo_data.ANNA},{demo_data.BEN}"}

# name -> which database (None = there is no file yet), the settings the container was started with
Scene = collections.namedtuple("Scene", "database settings")
SCENES = {
    "empty": Scene(None, {}),
    "demo": Scene("dry", {**_COMMON, "DRY_RUN": "true", "TRAKT_DISCOVERY_ENABLED": "true", "FAVORITES_ENABLED": "true",
                          "FAVORITES_DRY_RUN": "false", "KEEP_MODE": "dry-run", "QUEUE_GUARD": "dry-run",
                          "TRAKT_CLIENT_ID": "demo-client", "SEERR_USER_ID": "3"}),
    "live": Scene("live", {**_COMMON, "TRAKT_DISCOVERY_ENABLED": "true", "FAVORITES_ENABLED": "true",
                           "FAVORITES_DRY_RUN": "false", "KEEP_MODE": "on", "KEEP_MANAGE_PROFILES": "true", "QUEUE_GUARD": "on",
                           "TRAKT_CLIENT_ID": "demo-client", "HISTORY_USERS": f"{demo_data.ANNA},{demo_data.BEN}",
                           "AI_PROFILE_JELLYFIN_USER": "Anna Example", "SEERR_USER_ID": "3"}),
    # Stars were on, then switched off: some titles still carry the tag.
    "off": Scene("live", {**_COMMON, "KEEP_MODE": "off"}),
}


# ------------------------------------------------------------------ services
class Services:
    """Jellyfin and Radarr, as far as the page asks them for names."""

    def __init__(self, port=0):
        self.asked, self.status, self.garbage = [], 200, None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                path = urlsplit(self.path).path
                outer.asked.append(path)
                # Jellyfin 12 takes the key in this one form only.
                status, data = outer.status, outer.ANSWERS.get(path)
                wanted = ("Authorization", f'MediaBrowser Token="{KEY}"') if path == "/Users" else ("X-Api-Key", KEY)
                if self.headers.get(wanted[0]) != wanted[1]:
                    status, data = 401, None
                elif status == 200 and data is None:
                    status = 404
                body = json.dumps(data) if status == 200 else f"broken, and your key was {KEY}"
                if status == 200 and outer.garbage is not None:
                    body = outer.garbage
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body.encode())

            def log_message(self, *args):
                pass

        self.httpd = HTTPServer(("127.0.0.1", port), Handler)
        threading.Thread(target=self.httpd.serve_forever, args=(0.02,), daemon=True).start()

    ANSWERS = {
        # The real answer holds far more about a person than the page may know.
        "/Users": [{"Name": name, "Id": number, "LastLoginDate": "2027-01-01T20:00:00Z",
                    "Policy": {"IsAdministrator": name == "Anna Example"}}
                   for name, number in (("Anna Example", demo_data.ANNA), ("Ben Example", demo_data.BEN))],
        "/api/v3/qualityprofile": [{"id": 9 + n, "name": name, "cutoff": 19, "formatItems": [{"score": 1}]}
                                   for n, name in enumerate((*demo_data.PROFILES, "Example SD"))],
    }

    def settings(self):
        url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        return {"JELLYFIN_URL": url, "JELLYFIN_API_KEY": KEY, "RADARR_URL": url, "RADARR_API_KEY": KEY}

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


# ------------------------------------------------------------- the container
def _panel(name):
    return importlib.import_module(f"webui.{name}")


def note_poll():
    """Tell the page that a poll has just ended, as the scheduler does."""
    _panel("runs").note("poll", True, 2, "")


def _patches(folder, settings):
    """What a process started with these settings would hold in its constants."""
    env = {**settings, "DB_PATH": demo_data.path_in(folder), "WEBUI_PASSWORD": PASSWORD, "WEBUI_PORT": "0",
           "CONFIG_OVERRIDES_PATH": os.path.join(folder, "gui_settings.json")}

    def on(key, default="false"):
        return env.get(key, default) == "true"

    def names(key):
        return [part for part in env.get(key, "").split(",") if part]

    constants = {
        ma: {"DB_PATH": env["DB_PATH"], "DRY_RUN": on("DRY_RUN"), "JELLYFIN_USER_IDS": names("JELLYFIN_USER_IDS"),
             **{key: env.get(key, "") for key in ("JELLYFIN_URL", "JELLYFIN_API_KEY", "RADARR_URL", "RADARR_API_KEY",
                                                  "SONARR_URL", "SONARR_API_KEY", "SEERR_URL")},
             "RADARR_HEADERS": {"X-Api-Key": env.get("RADARR_API_KEY", "")},
             "JELLYFIN_HEADERS": ma.jellyfin_auth_headers(env.get("JELLYFIN_API_KEY", ""))},
        favorites: {"FAVORITES_ENABLED": on("FAVORITES_ENABLED"), "FAVORITES_DRY_RUN": on("FAVORITES_DRY_RUN", "true"),
                    "FAVORITES_FROM_PROFILE": env.get("FAVORITES_FROM_PROFILE", ""),
                    "FAVORITES_TO_PROFILE": env.get("FAVORITES_TO_PROFILE", ""),
                    "FAVORITES_JELLYFIN_USER_IDS": names("FAVORITES_JELLYFIN_USER_IDS") or names("JELLYFIN_USER_IDS")},
    }
    return env, constants


def _forget():
    """No memory of an earlier start: caches, noted runs, a sign-in in progress."""
    for module in (favorites, keep, people):
        module.reset_state()
    trakt_auth.cancel()
    trakt_auth._verify_cache.update(token=None, at=0.0, ok=None)
    overlay._base.clear()


class Page:
    """A browser that is signed in. `code, data = page.ask(path, body)`."""

    def __init__(self, address):
        self.base = f"http://127.0.0.1:{address[1]}"

    def raw(self, path, body=None, password=PASSWORD, headers=None, method=None):
        """(status, headers, bytes). A body that is not None makes it a POST; headers
        with the value None are left out."""
        send = {}
        if password is not None:
            send["Authorization"] = "Basic " + base64.b64encode(f"me:{password}".encode()).decode()
        if body is not None:
            send.update({"Content-Type": "application/json", server.CSRF_HEADER: "1"})
            body = body if isinstance(body, bytes) else json.dumps(body).encode()
        send.update(headers or {})
        request = urllib.request.Request(self.base + path, data=body, method=method,
                                         headers={k: v for k, v in send.items() if v is not None})
        try:
            with urllib.request.urlopen(request, timeout=20) as answer:
                return answer.status, answer.headers, answer.read()
        except urllib.error.HTTPError as e:
            return e.code, e.headers, e.read()

    def ask(self, path, body=None, **kwargs):
        code, _, answer = self.raw(path, body, **kwargs)
        return code, json.loads(answer)

    def config(self):
        return self.ask("/api/config")[1]

    def save(self, **values):
        """Save settings; '' clears one. Returns the new /api/config."""
        code, data = self.ask("/api/config", {"set": values})
        if code != 200:
            raise AssertionError(f"not saved: {data}")
        return data["config"]

    def features(self):
        return {part["id"]: part for part in self.config()["features"]}


def _only_loopback(real):
    def send(self, request, **kwargs):
        if urlsplit(request.url).hostname != "127.0.0.1":
            raise requests.exceptions.ConnectionError("no network in tests")
        return real(self, request, **kwargs)
    return send


@contextlib.contextmanager
def container(folder, settings=None):
    """The page of a container that has just started with these settings and
    nothing else in its .env. Nothing outside this computer can be reached."""
    env, constants = _patches(folder, settings or {})
    clean = {key: value for key, value in os.environ.items()
             if key not in schema.FIELDS and key not in overlay.PROTECTED_KEYS}
    with contextlib.ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ, {**clean, **env}, clear=True))
        for module, values in constants.items():
            stack.enter_context(patch.multiple(module, **values))
        stack.enter_context(patch.object(requests.adapters.HTTPAdapter, "send",
                                         _only_loopback(requests.adapters.HTTPAdapter.send)))
        stack.enter_context(patch.object(server.time, "sleep"))
        stack.enter_context(patch.object(server._Server, "serve_forever",
                                         lambda self, poll_interval=0.02: BaseServer.serve_forever(self, 0.02)))
        # What a module keeps between requests is gone after a restart, and the
        # routes have to be the ones of the fresh modules.
        fresh = [importlib.reload(_panel("runs")), importlib.reload(_panel("panels.lookup"))]
        stack.enter_context(patch.dict(server.GET_ROUTES, fresh[1].GET))
        _forget()
        overlay.apply()
        httpd = server.start()
        if httpd is None:
            raise AssertionError("server.start() did not start the page")
        stack.callback(_forget)
        stack.callback(httpd.server_close)
        stack.callback(httpd.shutdown)
        yield Page(httpd.server_address)


@contextlib.contextmanager
def scene(name, services=None, **more):
    """container() for one of SCENES, with its database and its services."""
    database, settings = SCENES[name]
    with contextlib.ExitStack() as stack:
        folder = stack.enter_context(tempfile.TemporaryDirectory())
        if database:
            demo_data.build(folder, live=database == "live")
            if services is None:
                services = Services()
                stack.callback(services.close)
        if services:
            settings = {**settings, **services.settings()}
        page = stack.enter_context(container(folder, {**settings, **more}))
        page.folder = folder
        if database:
            note_poll()
        yield page


# --------------------------------------------------------------- the answers
def answers():
    """{scene: {path: [status, data]}} of every GET route."""
    out = {}
    for name in SCENES:
        with scene(name) as page:
            out[name] = {path: list(page.ask(path)) for path in sorted(server.GET_ROUTES)}
            if name == "live":
                code, data = page.ask("/api/keep/confirm", {"fingerprint": out[name]["/api/keep"][1]["held"]["fingerprint"]})
                out["confirmed"] = {**out[name], "/api/keep/confirm": [code, data], "/api/keep": list(page.ask("/api/keep"))}
                code, data = page.ask("/api/queue/resume", {})
                out["resumed"] = {**out[name], "/api/queue/resume": [code, data], "/api/queue": list(page.ask("/api/queue"))}
    return out


def scripts():
    """The <script src> of index.html, in order."""
    return re.findall(r'<script\b[^>]*\bsrc="/?([^"]+)"', read("index.html"))


def read(name, folder=STATIC):
    with open(os.path.join(folder, name), encoding="utf-8") as f:
        return f.read()


def page_test():
    """One script for `node -`."""
    here = os.path.join(ROOT, "tests", "js")

    def constant(name, value):  # U+2028 and U+2029 end a line in older JavaScript
        return f"const {name} = {json.dumps(value)};\n"

    return "\n".join((read("dom.js", here), constant("FIXTURES", answers()), constant("PAGE", read("index.html")),
                      constant("SCRIPTS", [[name, read(name)] for name in scripts()]),
                      constant("NAMES", {key: value for key, value in vars(demo_data).items()
                                         if key.isupper() and isinstance(value, (str, tuple))}),
                      read("smoke.js", here)))


def main(argv):
    logging.disable(logging.CRITICAL)
    with contextlib.redirect_stdout(io.StringIO()):
        out = page_test() if "--page" in argv else json.dumps(answers(), indent=1)
    print(out)


if __name__ == "__main__":
    main(sys.argv)
