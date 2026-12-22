"""Password-protected settings GUI, served from a thread of the scheduler.

Enabled only when WEBUI_PASSWORD is set (the page can show and change API
keys, so it never runs unauthenticated). Listens on WEBUI_PORT (default 9292).

  GET  /                 the page (static files live in webui/static/)
  GET  /api/config       every setting: value, where it comes from, metadata
  POST /api/config       {"set": {KEY: value}, "reset": [KEY]} -> save overrides
  POST /api/validate     run `trakt_discovery.py validate`, return its output
  POST /api/restart      restart the scheduler process in place
  GET  /api/trakt        Trakt connection status (+ a sign-in code if one is pending)
  POST /api/trakt/connect, /api/trakt/cancel   start / abandon a device-code sign-in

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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from . import overlay, schema, trakt_auth

log = logging.getLogger("webui")

APP_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/app.css": ("app.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "application/javascript; charset=utf-8"),
    "/logo.svg": ("logo.svg", "image/svg+xml"),
}

DEFAULT_PORT = 9292
MAX_BODY = 256 * 1024
REQUEST_TIMEOUT = 30
VALIDATE_TIMEOUT = 180
# Custom header every state-changing request must carry. A cross-site page
# can't add it without a CORS preflight, which this server never approves, so
# another site can't ride the browser's saved Basic-auth login (CSRF).
CSRF_HEADER = "X-Cascade-Request"

_state_lock = threading.Lock()
_validate_lock = threading.Lock()
_restart_pending = [False]   # a saved change is waiting on a scheduler restart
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


def describe_config():
    """Everything the page needs to render, with secrets masked."""
    overrides = overlay.load()
    sections = []
    for section in schema.SECTIONS:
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
            field = {k: v for k, v in spec.items() if k not in ("pattern", "validator")}
            field["source"] = source
            field["is_set"] = bool(value.strip())
            if spec["type"] == "secret":
                field["value"] = ""
                field["env_is_set"] = bool((base or "").strip())
            else:
                field["value"] = value
                field["env_value"] = base
            fields.append(field)
        sections.append({"id": section["id"], "title": section["title"],
                         "intro": section["intro"], "fields": fields})
    return {
        "sections": sections,
        "restart_pending": _restart_pending[0],
        "uptime_seconds": int(time.time() - _started_at),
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
        if after != before:
            overlay.save(after)
        if any(schema.FIELDS.get(k, {}).get("restart") for k in changed):
            _restart_pending[0] = True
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

    def _read_json(self):
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            return None
        if length < 0 or length > MAX_BODY:
            return None
        try:
            data = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
        except (ValueError, UnicodeDecodeError, OSError):
            return None
        return data if isinstance(data, dict) else None

    # -- routes -----------------------------------------------------------
    def do_GET(self):
        if not self._authorized():
            return
        path = urlsplit(self.path).path
        if path == "/api/config":
            self._json(200, describe_config())
            return
        if path == "/api/trakt":
            self._json(200, trakt_auth.status())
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
        path = urlsplit(self.path).path
        if path == "/api/config":
            payload = self._read_json()
            if payload is None:
                self._json(400, {"error": "invalid request body"})
                return
            try:
                errors, changed = apply_changes(payload)
            except OSError as e:
                log.error("Web GUI: could not save settings: %s", e)
                self._json(500, {"error": f"Could not write the settings file: {e.strerror or e}"})
                return
            if errors:
                self._json(400, {"errors": errors})
                return
            if changed:
                log.info("Web GUI: settings changed: %s", ", ".join(changed))
            self._json(200, {"changed": changed, "config": describe_config()})
        elif path == "/api/validate":
            if not _validate_lock.acquire(blocking=False):
                self._json(409, {"error": "A connection test is already running."})
                return
            try:
                ok, output = run_validate()
            finally:
                _validate_lock.release()
            self._json(200, {"ok": ok, "output": output})
        elif path == "/api/trakt/connect":
            ok, message = trakt_auth.start()
            self._json(200 if ok else 400, {"ok": ok, "message": message, "trakt": trakt_auth.status()})
        elif path == "/api/trakt/cancel":
            trakt_auth.cancel()
            self._json(200, {"trakt": trakt_auth.status()})
        elif path == "/api/restart":
            self._json(202, {"status": "restarting"})
            threading.Thread(target=_trigger_restart, daemon=True, name="webui-restart").start()
        else:
            self._json(404, {"error": "not found"})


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
    threading.Thread(target=server.serve_forever, daemon=True, name="webui").start()
    log.info(f"  Web GUI: listening on port {port} (password required)")
    return server
