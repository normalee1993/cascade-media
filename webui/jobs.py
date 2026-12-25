"""Longer work the settings page starts: `python /app/<script>.py <args>`.

A process of its own, so nothing heavy runs inside the scheduler and a restart
or a mistake in it can't harm the playback loop. The child prints one JSON
object per line: {"phase": "...", "done": 3, "total": 552} while it works,
{"result": ...} or {"error": "..."} at the end. Other lines are ignored; what it
writes to stderr goes to the container's log. A child that gets `stdin` must
read all of it before it prints, or both sides can wait for each other. Each child
leads a process group of its own, so what it started itself is stopped with it
(on Cancel and at the time limit; a restart of the container's programs only ends the job itself).

The state lives in memory and ends with a restart: a job whose result is worth
keeping writes it to its own table.
"""

import json
import os
import signal
import subprocess
import sys
import threading
import time

APP_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KILL_AFTER = 10  # seconds between the polite and the hard stop

_lock = threading.Lock()
_jobs = {}   # name -> its state, see _new()
_procs = {}  # name -> the live child


def _command(args, own=False):
    command = [sys.executable, "-u", os.path.join(APP_DIR, args[0]), *args[1:]]
    # A child applies the page's settings itself, so a saved DRY_RUN=false would win there.
    # `own`: it writes nothing but our own database, and a dry run does not stop that.
    return [*command, "--dry-run"] if "--dry-run" in sys.argv[1:] and "--dry-run" not in command and not own \
        else command


def _new(label, heavy):
    return {"label": label, "heavy": heavy, "state": "running", "phase": "Starting", "done": None, "total": None,
            "started": time.time(), "seconds": 0, "result": None, "error": None, "cancelled": False}


def start(name, label, args, timeout=900, stdin=None, heavy=True, own=False):
    """Start a job. Returns (ok, message). One job per name and one heavy job in
    all run at a time, because the container has little memory. `stdin`: bytes.
    `own`: the job only writes our own database, so a dry run does not hold it back."""
    with _lock:
        busy = next((job for other, job in _jobs.items() if job["state"] == "running"
                     and (other == name or (heavy and job["heavy"]))), None)
        if busy:
            return False, f"{busy['label']} is still running. Try again when it has finished."
        job = _jobs[name] = _new(label, heavy)
    try:
        proc = subprocess.Popen(_command(args, own), cwd=APP_DIR, stdout=subprocess.PIPE, start_new_session=True,
                                stdin=subprocess.PIPE if stdin is not None else subprocess.DEVNULL)
    except OSError as e:
        _finish(name, job, None, f"Could not start: {e.strerror or type(e).__name__}")
        return False, job["error"]
    try:
        # When memory runs out the kernel should stop this child, not the scheduler.
        with open(f"/proc/{proc.pid}/oom_score_adj", "w") as f:
            f.write("500")
    except OSError:
        pass
    with _lock:
        _procs[name] = proc
        cancelled = job["cancelled"]
    if cancelled:  # pressed before there was a process to stop
        _signal(proc, signal.SIGTERM)
    threading.Thread(target=_watch, args=(name, job, proc, timeout, stdin), daemon=True, name=f"job-{name}").start()
    return True, f"{label} started."


def _signal(proc, number):
    """To the child and everything it started. The group outlives a child that has ended."""
    try:
        os.killpg(proc.pid, number)
    except OSError:
        pass


def _stop(proc):
    _signal(proc, signal.SIGTERM)
    try:
        proc.wait(KILL_AFTER)
    except subprocess.TimeoutExpired:
        pass
    _signal(proc, signal.SIGKILL)


def _watch(name, job, proc, timeout, stdin):
    """Read what the child says until it ends."""
    late = threading.Event()
    timer = threading.Timer(timeout, lambda: (late.set(), _stop(proc)))
    timer.daemon = True
    timer.start()
    result, error, answered, code = None, None, False, None
    try:
        if stdin is not None:
            try:
                proc.stdin.write(stdin)
                proc.stdin.close()
            except OSError:
                pass  # the child ended early; its exit code tells the story
        for raw in proc.stdout:
            try:
                line = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(line, dict):
                continue
            if "result" in line:
                result, answered = line["result"], True
            elif "error" in line:
                error = str(line["error"])[:500]
            else:
                with _lock:
                    job.update({key: line[key] for key in ("phase", "done", "total") if key in line})
        code = proc.wait()
    finally:
        timer.cancel()
        for pipe in (proc.stdin, proc.stdout):
            try:
                if pipe is not None:
                    pipe.close()
            except OSError:  # what the child never read
                pass
        if late.is_set():
            error = f"Stopped after {timeout} seconds."
        elif job["cancelled"]:
            error = "Stopped by you."
        elif error is None and (code != 0 or not answered):
            error = "It ended without a result. The container's log has the details."
        _finish(name, job, result, error)


def _finish(name, job, result, error):
    with _lock:
        job.update(state="error" if error else "done", result=None if error else result, error=error,
                   seconds=round(time.time() - job["started"]))
        _procs.pop(name, None)


def status(name):
    """{"state": "idle"}, or label, state ('running', 'done', 'error'), phase,
    done, total, seconds, result, error."""
    with _lock:
        job = _jobs.get(name)
        if job is None:
            return {"state": "idle"}
        seconds = round(time.time() - job["started"]) if job["state"] == "running" else job["seconds"]
        return {**{key: job[key] for key in ("label", "state", "phase", "done", "total", "result", "error")},
                "seconds": seconds}


def cancel(name):
    """Stop a running job. True if there was one."""
    with _lock:
        job, proc = _jobs.get(name), _procs.get(name)
        if job is None or job["state"] != "running":
            return False
        job["cancelled"] = True
    if proc is not None:
        threading.Thread(target=_stop, args=(proc,), daemon=True, name=f"job-stop-{name}").start()
    return True


def running():
    """The labels of all running jobs, for the restart button."""
    with _lock:
        return [job["label"] for job in _jobs.values() if job["state"] == "running"]


def live_children():
    """The processes, WITHOUT the lock: the scheduler's signal handler asks, and it
    may have interrupted the very code that holds the lock."""
    return list(_procs.values())
