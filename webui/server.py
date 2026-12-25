"""Password-protected settings GUI, served from a thread of the scheduler.

Enabled only when WEBUI_PASSWORD is set (the page can show and change API
keys, so it never runs unauthenticated). Listens on WEBUI_PORT (default 9292).

  GET  /                 the page (static files live in webui/static/)
  GET  /api/config       every setting: value, where it comes from, metadata
  POST /api/config       {"set": {KEY: value}, "reset": [KEY]} -> save overrides
  POST /api/validate     run `trakt_discovery.py validate`, return its output
  POST /api/restart      restart the scheduler process in place; {"force": true}
                         also while a job of the page runs
  The routes of the panels are in webui/panels/.

The password is checked for every request, and the header and origin for every
POST, before anything looks at which address was asked for. A route is a function
that gets a Request and returns (status code, data).

Secrets are write-only: the API reports whether one is set, never its value.
"""

import base64
import hmac
import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import version

from . import features, jobs, overlay, panels, schema

log = logging.getLogger("webui")

APP_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
# In the order index.html loads them. A fixed list: no file name ever comes from a request.
JS_FILES = ("core.js", "fields.js", "page.js", "charts.js", "panels/status.js", "panels/trakt.js", "panels/keep.js", "panels/shows.js",
            "panels/queue.js", "panels/estimator.js", "panels/people.js", "main.js")
STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/app.css": ("app.css", "text/css; charset=utf-8"),
    "/logo.svg": ("logo.svg", "image/svg+xml"),
    "/tmdb.svg": ("tmdb.svg", "image/svg+xml"),
    **{f"/js/{name}": (f"js/{name}", "application/javascript; charset=utf-8") for name in JS_FILES},
}

DEFAULT_PORT = 9292
MAX_BODY = 256 * 1024
MAX_DROPPED = 8 * 1024 * 1024  # of a body that is too large; read, so the browser sees our answer
REQUEST_TIMEOUT = 30
VALIDATE_TIMEOUT = 180
# Custom header every state-changing request must carry. A cross-site page
# can't add it without a CORS preflight, which this server never approves, so
# another site can't ride the browser's saved Basic-auth login (CSRF).
CSRF_HEADER = "X-Cascade-Request"

_state_lock = threading.Lock()
_validate_lock = threading.Lock()
_restart_requested = threading.Event()
_started_at = time.time()


def _password():
    return os.environ.get("WEBUI_PASSWORD", "").strip()


def check_auth(header, password):
    """True if `header` is HTTP Basic auth whose password matches (any username)."""
    if not password or not header or not header.lower().startswith("basic "):
        return False
    try:
        decoded = base64.b64decode(header[6:].strip(), validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        return False
    _, sep, supplied = decoded.partition(":")
    if not sep:
        return False
    return hmac.compare_digest(supplied.encode("utf-8"), password.encode("utf-8"))


def same_origin(headers):
    """Reject a POST whose Origin is a different site than the Host it reached."""
    origin = headers.get("Origin")
    if not origin:
        return True  # non-browser client (curl) — the auth + CSRF header still apply
    try:
        return urlsplit(origin).netloc.lower() == (headers.get("Host") or "").lower()
    except ValueError:
        return False


class BadRequest(Exception):
    """The browser gets this message."""

    def __init__(self, message, code=400):
        super().__init__(message)
        self.code = code


class Request:
    """What a route gets: the query values and, on demand, the body."""

    def __init__(self, handler, query=""):
        self._handler = handler
        self._query = parse_qs(query, keep_blank_values=True)

    def arg(self, name, default=""):
        return (self._query.get(name) or [default])[0]

    def number(self, name, default, lo, hi):
        """A number from the query, kept between lo and hi."""
        try:
            value = float(self.arg(name, str(default)))
        except ValueError:
            value = float("nan")
        if value != value:
            raise BadRequest(f"{name} must be a number.")
        return max(lo, min(hi, value))

    def raw(self, limit):
        """The body as bytes."""
        try:
            length = int(self._handler.headers.get("Content-Length", ""))
        except ValueError:
            length = -1
        if length < 0:
            raise BadRequest("The request has no length.")
        body = self._handler.rfile
        if length > limit:
            left = min(length, MAX_DROPPED)
            try:
                while left > 0 and (chunk := body.read(min(65536, left))):
                    left -= len(chunk)
            except OSError:
                pass
            raise BadRequest(f"Too large (limit {limit // 1024} KB).", 413)
        return body.read(length)

    def json(self):
        """The body as a dict."""
        try:
            data = json.loads(self.raw(MAX_BODY).decode("utf-8") or "{}")
        except (ValueError, OSError):
            raise BadRequest("invalid request body") from None
        if not isinstance(data, dict):
            raise BadRequest("invalid request body")
        return data


def _shown(spec, text):
    """A choice as the program reads it, without spaces around it. A switch that is there but
    empty is off, whatever its default is. Those with blank="default" have their default then."""
    if spec["type"] in ("mode", "select") and text is not None:
        return next((choice for choice in spec["choices"] if choice.lower() == text.strip().lower()), text.strip())
    if spec["type"] != "bool" or text is None:
        return text
    return text.strip().lower() or (spec["default"] if spec.get("blank") == "default" else "false")


def describe_config():
    """Everything the page needs to render, with secrets masked."""
    overrides = overlay.load()
    sections = []
    for section in schema.SECTIONS:
        if not (section["fields"] or section["panels"] or section["panels_after"]):
            continue
        fields = []
        for spec in section["fields"]:
            key = spec["key"]
            base = overlay.base_value(key)
            if key in overrides:
                value, source = overrides[key], "gui"
            elif base is not None:
                value, source = base, "env"
            else:
                value, source = "", "default"
            field = {k: v for k, v in spec.items() if k not in ("pattern", "validator", "blank")}
            field["source"] = source
            field["is_set"] = bool(value.strip())
            if spec["type"] == "secret":
                field["value"] = ""
                field["env_is_set"] = bool((base or "").strip())
            else:
                field["value"] = value if source == "default" else _shown(spec, value)
                field["env_value"] = _shown(spec, base)
            fields.append(field)
        sections.append({**section, "fields": fields})
    waiting = features.waiting_keys()
    used = {section["nav"] for section in sections}
    return {
        "groups": [group for group in schema.GROUPS if group["id"] in used],
        "sections": sections,
        "features": features.states(),
        "waiting": waiting,
        "restart_pending": bool(waiting),  # ops.py reads it
        "uptime_seconds": int(time.time() - _started_at),
        "version": version.VERSION,
    }


def _effective(key, overrides):
    if key in overrides:
        return overrides[key]
    return overlay.base_value(key) or ""


def apply_changes(payload):
    """Validate and persist a {"set": {...}, "reset": [...]} request.

    Returns (errors, changed_keys). Nothing is written if anything is invalid.
    """
    to_set = payload.get("set", {})
    to_reset = payload.get("reset", [])
    if not isinstance(to_set, dict) or not isinstance(to_reset, list):
        return {"_": "Malformed request."}, []

    errors = {}
    cleaned = {}
    for key, value in to_set.items():
        spec = schema.FIELDS.get(key)
        if spec is None or spec.get("readonly") or key in overlay.PROTECTED_KEYS:
            errors[str(key)] = "This setting can't be changed here."
            continue
        if not isinstance(value, str):
            errors[key] = "Must be text."
            continue
        value = schema.normalize(spec, value)
        problem = schema.validate(spec, value)
        if problem:
            errors[key] = problem
        else:
            cleaned[key] = value
    for key in to_reset:
        if key not in schema.FIELDS:
            errors[str(key)] = "Unknown setting."
    if errors:
        return errors, []

    with _state_lock:
        before = overlay.load()
        after = dict(before)
        for key in to_reset:
            after.pop(key, None)
        after.update(cleaned)
        changed = [k for k in set(before) | set(after)
                   if _effective(k, before) != _effective(k, after)]
        errors = schema.cross_check(
            lambda k: _effective(k, after) or str(schema.FIELDS[k]["default"]), set(changed))
        if errors:
            return errors, []
        if after != before:
            overlay.save(after)
    return {}, sorted(changed)


def run_validate():
    """Run the existing `validate` command and return (ok, output)."""
    cmd = [sys.executable, "-u", os.path.join(APP_DIR, "trakt_discovery.py"), "validate"]
    try:
        proc = subprocess.run(cmd, cwd=APP_DIR, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              timeout=VALIDATE_TIMEOUT, text=True, errors="replace")
        return proc.returncode == 0, proc.stdout
    except subprocess.TimeoutExpired as e:
        partial = e.stdout or ""
        if isinstance(partial, bytes):
            partial = partial.decode("utf-8", "replace")
        return False, partial + f"\n(stopped: still running after {VALIDATE_TIMEOUT}s)"
    except OSError as e:
        return False, f"Could not run the connection test: {e}"


def _trigger_restart():
    time.sleep(0.5)  # let the HTTP response reach the browser first
    log.info("Restart requested from the web GUI")
    _restart_requested.set()
    os.kill(os.getpid(), signal.SIGTERM)  # scheduler's handler shuts down cleanly


def exec_restart_if_requested():
    """Called by the scheduler after its main loop has shut down cleanly: if the
    GUI asked for a restart, replace this process with a fresh scheduler. Keeps
    PID 1, so it works whatever the container's restart policy is."""
    if _restart_requested.is_set():
        log.info("Restarting scheduler...")
        sys.stdout.flush()
        sys.stderr.flush()
        os.execv(sys.executable, [sys.executable] + sys.argv)


# ── Routes ───────────────────────────────────────────────────────────────────
def _config(req):
    return 200, describe_config()


def _save(req):
    try:
        errors, changed = apply_changes(req.json())
    except OSError as e:
        log.error("Web GUI: could not save settings: %s", e)
        raise BadRequest(f"Could not write the settings file: {e.strerror or type(e).__name__}", 500) from None
    if errors:
        return 400, {"errors": errors}
    if changed:
        log.info("Web GUI: settings changed: %s", ", ".join(changed))
    return 200, {"changed": changed, "config": describe_config()}


def _validate(req):
    if not _validate_lock.acquire(blocking=False):
        return 409, {"error": "A connection test is already running."}
    try:
        ok, output = run_validate()
    finally:
        _validate_lock.release()
    return 200, {"ok": ok, "output": output}


def _restart(req):
    busy = jobs.running()
    if busy and req.json().get("force") is not True:
        return 409, {"error": f"Wait for this first: {', '.join(busy)}.", "running": busy}
    threading.Thread(target=_trigger_restart, daemon=True, name="webui-restart").start()
    return 202, {"status": "restarting"}


GET_ROUTES = {"/api/config": _config}
POST_ROUTES = {"/api/config": _save, "/api/validate": _validate, "/api/restart": _restart}


def _add_routes(table, extra, owner):
    """A path used twice would silently replace the first one."""
    twice = sorted(set(table) & set(extra))
    if twice:
        raise RuntimeError(f"{owner} uses a route that is taken: {', '.join(twice)}")
    table.update(extra)


for _module in panels.MODULES:
    _add_routes(GET_ROUTES, _module.GET, _module.__name__)
    _add_routes(POST_ROUTES, _module.POST, _module.__name__)


class Handler(BaseHTTPRequestHandler):
    server_version = "CascadeMedia"
    sys_version = ""
    timeout = REQUEST_TIMEOUT

    # -- plumbing ---------------------------------------------------------
    def log_message(self, format, *args):
        pass

    def _send(self, code, body, content_type, extra=None):
        try:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
            for name, value in (extra or {}).items():
                self.send_header(name, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
            pass

    def _json(self, code, data, extra=None):
        self._send(code, json.dumps(data).encode("utf-8"), "application/json", extra)

    def _authorized(self):
        if check_auth(self.headers.get("Authorization"), _password()):
            return True
        if self.headers.get("Authorization"):
            time.sleep(1)  # slow down password guessing
            log.warning("Web GUI: failed login from %s", self.client_address[0])
        self._json(401, {"error": "authentication required"},
                   {"WWW-Authenticate": 'Basic realm="Cascade Media", charset="UTF-8"'})
        return False

    # -- routes -----------------------------------------------------------
    def _dispatch(self, route):
        """Run one route. What goes wrong inside it is for the log: the path and the
        kind of error, never the query, the body or the error's own text."""
        parts = urlsplit(self.path)
        try:
            code, data = route(Request(self, parts.query))
            body = json.dumps(data).encode("utf-8")
        except BadRequest as e:
            code, body = e.code, json.dumps({"error": str(e)}).encode("utf-8")
        except Exception as e:
            frames = traceback.extract_tb(e.__traceback__)
            where = next((f for f in reversed(frames) if f.filename.startswith(APP_DIR)), frames[-1])
            log.error("Web GUI: %s failed: %s in %s, line %s", parts.path, type(e).__name__,
                      os.path.basename(where.filename), where.lineno)
            code = 500
            body = json.dumps({"error": "Something went wrong on the server. The container's log has the "
                                        "details."}).encode("utf-8")
        self._send(code, body, "application/json")

    def do_GET(self):
        if not self._authorized():
            return
        path = urlsplit(self.path).path
        if path in GET_ROUTES:
            self._dispatch(GET_ROUTES[path])
            return
        static = STATIC_FILES.get(path)
        if static is None:
            self._json(404, {"error": "not found"})
            return
        try:
            with open(os.path.join(STATIC_DIR, static[0]), "rb") as f:
                body = f.read()
        except OSError:
            self._json(500, {"error": "missing page asset"})
            return
        self._send(200, body, static[1])

    do_HEAD = do_GET

    def do_POST(self):
        if not self._authorized():
            return
        if self.headers.get(CSRF_HEADER) != "1" or not same_origin(self.headers):
            self._json(403, {"error": "cross-site request refused"})
            return
        route = POST_ROUTES.get(urlsplit(self.path).path)
        if route is None:
            self._json(404, {"error": "not found"})
            return
        self._dispatch(route)


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def start():
    """Start the GUI in a background thread. Returns the server, or None when
    disabled / unable to bind. Never raises: the GUI is optional and must not
    stop the automation from running."""
    if not _password():
        log.info("  Web GUI: disabled (set WEBUI_PASSWORD to enable it)")
        return None
    try:
        port = int(os.environ.get("WEBUI_PORT", "") or DEFAULT_PORT)
        server = _Server(("0.0.0.0", port), Handler)
    except (ValueError, OSError) as e:
        log.error(f"Web GUI failed to start: {e}")
        return None
    features.remember_running()
    threading.Thread(target=server.serve_forever, daemon=True, name="webui").start()
    log.info(f"  Web GUI: listening on port {port} (password required)")
    return server
