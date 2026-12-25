"""Which module may import which. Read from the source, so an import hidden
inside a function counts too.

Why it matters: the scheduler runs for weeks. A module that turns settings into
constants when it is loaded would keep the values of the day it was imported.
"""

import ast
import glob
import os
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OURS = {os.path.basename(p)[:-3] for p in glob.glob(os.path.join(ROOT, "*.py"))} | {"webui"}


def imports(path):
    """{module: [line, ...]} of everything the file imports, at any depth."""
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        tree = ast.parse(f.read(), path)
    out = {}
    package = os.path.dirname(path).split(os.sep)
    for node in ast.walk(tree):
        names = []
        if isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = node.module
            if node.level:  # from . import x, from .. import x
                base = ".".join(package[:len(package) - node.level + 1] + ([node.module] if node.module else []))
            names = [base] + [f"{base}.{a.name}" for a in node.names]
        elif isinstance(node, ast.Call) and getattr(node.func, "attr", getattr(node.func, "id", "")) in (
                "import_module", "__import__"):
            names = [a.value for a in node.args if isinstance(a, ast.Constant) and isinstance(a.value, str)]
        for name in names:
            out.setdefault(name, []).append(node.lineno)
            out.setdefault(name.split(".")[0], []).append(node.lineno)
    return out


def loaded(statement, cwd=ROOT):
    """The modules in memory after `statement` in a fresh process."""
    out = subprocess.run([sys.executable, "-c", statement + "\nimport sys; print('\\n'.join(sys.modules))"],
                         cwd=cwd, capture_output=True, text=True,
                         env={**os.environ, "DB_PATH": "/nonexistent/x.db"})
    if out.returncode:
        raise AssertionError(out.stderr)
    return set(out.stdout.split())


class SourceTests(unittest.TestCase):
    WEBUI = [os.path.relpath(p, ROOT) for p in glob.glob(os.path.join(ROOT, "webui", "**", "*.py"), recursive=True)]

    def assertNever(self, path, *modules):
        found = imports(path)
        for module in modules:
            self.assertIsNone(found.get(module), f"{path} imports {module} in these lines")

    def test_the_reader_sees_every_kind_of_import(self):
        found = imports("webui/server.py")
        self.assertIn("webui.panels", found)
        self.assertIn("webui.trakt_auth", imports("webui/panels/trakt.py"))
        self.assertIn("webui.panels.trakt", imports("webui/panels/__init__.py"))
        self.assertIn("media_automation", imports("scheduler.py"))
        self.assertIn("trakt_discovery", imports("tests/test_alerts.py"))

    def test_media_automation_is_at_the_bottom(self):
        self.assertNever("media_automation.py", "scheduler", "favorites", "trakt_discovery", "keep", "trakt_ratings",
                         "maintainerr", "people", "housekeeping")

    def test_the_hearts_job_does_not_know_keep(self):
        self.assertNever("favorites.py", "keep", "trakt_ratings", "maintainerr", "people", "housekeeping")

    def test_housekeeping_is_only_ever_a_process_of_its_own(self):
        for module in OURS - {"housekeeping", "webui"}:
            self.assertNever(f"{module}.py", "housekeeping")

    def test_only_housekeeping_asks_trakt_for_stars(self):
        """The 45-second loop reads the table and never waits for Trakt."""
        for path in ("keep.py", "scheduler.py", "trakt_discovery.py"):
            with open(os.path.join(ROOT, path), encoding="utf-8") as f:
                calls = {node.attr for node in ast.walk(ast.parse(f.read())) if isinstance(node, ast.Attribute)}
            self.assertNotIn("sync", calls, path)
        self.assertNever("keep.py", "trakt_client")
        self.assertNever("people.py", "media_automation", "trakt_client")

    def test_the_scheduler_process_never_loads_discovery(self):
        files = ["scheduler.py", "favorites.py", "alerts.py", "db.py", "settings.py", "media_automation.py",
                 "trakt_client.py", "keep.py", "trakt_ratings.py", "maintainerr.py", "people.py", "housekeeping.py"]
        self.assertIn("webui/panels/keep.py", self.WEBUI)
        files += self.WEBUI
        for path in files:
            self.assertNever(path, "trakt_discovery")

    def test_the_page_loads_nothing_heavy(self):
        for path in self.WEBUI:
            self.assertNever(path, "trakt_discovery", "anthropic", "housekeeping", "scheduler")

    def test_nobody_imports_the_scheduler(self):
        for module in OURS - {"scheduler", "webui"}:
            self.assertNever(f"{module}.py", "scheduler")

    def test_alerts_needs_only_the_small_modules(self):
        # `from db import iso` is listed as "db" and "db.iso"; only webui has parts that matter.
        used = {m for m in imports("alerts.py") if m in OURS or m.startswith("webui.")}
        used = {m for m in used if not m.startswith("webui.overlay.")}
        self.assertLessEqual(used, {"security_utils", "version", "db", "webui", "webui.overlay"})

    def test_the_shared_modules_stay_small(self):
        for path, allowed in (("db.py", {"security_utils"}), ("settings.py", {"webui"}), ("version.py", set()),
                              ("security_utils.py", set()),
                              ("trakt_client.py", {"db", "alerts", "version", "security_utils"})):
            self.assertLessEqual({m.split(".")[0] for m in imports(path)} & OURS, allowed, path)

    def test_ops_needs_nothing_to_be_installed(self):
        third = {m for m in imports("ops.py")
                 if m.split(".")[0] not in sys.stdlib_module_names and m.split(".")[0] not in OURS}
        self.assertEqual(third, set())


class ProcessTests(unittest.TestCase):
    def test_a_fresh_scheduler_has_not_loaded_discovery(self):
        modules = loaded("import scheduler")
        self.assertIn("media_automation", modules)
        self.assertNotIn("trakt_discovery", modules)

    def test_a_fresh_page_has_not_loaded_anything_heavy(self):
        modules = loaded("import webui.server")
        self.assertIn("webui.panels.keep", modules)
        for heavy in ("trakt_discovery", "anthropic", "scheduler", "taste_profile"):
            self.assertNotIn(heavy, modules)

    def test_importing_does_not_touch_the_data_folder(self):
        """DB_PATH points to a folder that can not be made; an import must not care."""
        for module in ("db", "settings", "alerts", "ops", "version", "trakt_client", "trakt_ratings", "people",
                       "maintainerr", "keep", "housekeeping", "webui.server"):
            self.assertIn(module, loaded(f"import {module}"))


if __name__ == "__main__":
    unittest.main()
