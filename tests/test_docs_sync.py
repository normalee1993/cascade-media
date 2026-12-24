"""The documents must keep up with the code.

A setting is listed in five places, a table in two. webui/schema.py and the code
are the source; every other list is a copy, and in December 2026 the copies had
drifted apart: 21 settings missing in the Unraid template, 14 in
SYSTEM_DOCUMENTATION.md, four defaults that disagreed, two undocumented tables.

test_webui.py::SchemaSyncTest already compares the names in .env.example with the
schema. This file covers the README, the template, SYSTEM_DOCUMENTATION.md, the
default values and the changelog. It cannot check help texts: read those by hand.
"""

import os
import re
import sys
import unittest
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import version
from webui import schema

# Every setting a user can give the container. WEBUI_PASSWORD is not in the
# schema: the page must not be able to change its own password.
SETTINGS = set(schema.FIELDS) | {"WEBUI_PASSWORD"}

# A default that differs from webui/schema.py on purpose: {(file, key): (value, why)}.
# Keep this short. An entry that is no longer needed fails the test too.
DIFFERS = {
    (".env.example", "TRAKT_SCRIPT_TIMEOUT"):
        ("600", "the example describes AI discovery, whose AI_TIMEOUT_SECONDS=300 needs 120 seconds more"),
}


def read(name):
    with open(os.path.join(ROOT, name), encoding="utf-8") as f:
        return f.read()


def section(text, heading):
    """The part of a Markdown file from `## heading` to the next `## `."""
    match = re.search(rf"^## {re.escape(heading)}$(.*?)(?=^## |\Z)", text, flags=re.M | re.S)
    if match is None:
        raise AssertionError(f"The section '## {heading}' is gone")
    return match.group(1)


def readme_table():
    """{key: default} from the README's table of settings. A default that is
    not in backticks ("Required", "*(...)*", empty) means there is none."""
    rows = re.findall(r"^\| `([A-Z][A-Z0-9_]+)` \|([^|]*)\|",
                      section(read("README.md"), "Environment Variables"), flags=re.M)
    if len(rows) != len({key for key, _ in rows}):
        raise AssertionError("A setting is listed twice in the README table")
    return {key: (re.fullmatch(r"`(.*)`", cell.strip()) or [None, ""])[1] for key, cell in rows}


def template_variables():
    """{key: <Config> element} for the variables of the Unraid template."""
    found = {}
    for config in ET.fromstring(read("templates/cascade-media.xml")).iter("Config"):
        if config.get("Type") == "Variable":
            if config.get("Target") in found:
                raise AssertionError(f"{config.get('Target')} is in the template twice")
            found[config.get("Target")] = config
    return found


def env_example():
    """[(key, value), ...] of .env.example, commented-out settings included."""
    return re.findall(r"^#? ?([A-Z][A-Z0-9_]+)=(.*)$", read(".env.example"), flags=re.M)


def code_files():
    """Every Python file that goes into the image."""
    for folder, names in [(ROOT, os.listdir(ROOT))] + [
            (path, files) for path, _, files in os.walk(os.path.join(ROOT, "webui"))]:
        for name in sorted(names):
            if name.endswith(".py"):
                yield os.path.join(folder, name)


def tables_in_code():
    found = set()
    for path in code_files():
        with open(path, encoding="utf-8") as f:
            found |= set(re.findall(
                r"CREATE\s+(?:TEMP\s+)?(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-z_][a-z0-9_]*)\s*(?:\(|AS\b)",
                f.read()))
    return found


class SettingsAreListedEverywhere(unittest.TestCase):
    maxDiff = None

    def compare(self, listed, where):
        self.assertEqual(SETTINGS - listed, set(), f"In webui/schema.py but not in {where}")
        self.assertEqual(listed - SETTINGS, set(), f"In {where} but not in webui/schema.py")

    def test_readme_table(self):
        self.compare(set(readme_table()), "the README table")

    def test_unraid_template(self):
        self.compare(set(template_variables()), "templates/cascade-media.xml")

    def test_system_documentation_names_every_setting(self):
        text = read("SYSTEM_DOCUMENTATION.md")
        self.assertEqual({key for key in SETTINGS if f"`{key}`" not in text}, set(),
                         "Not named in SYSTEM_DOCUMENTATION.md")

    def test_env_example_lists_each_setting_once(self):
        keys = [key for key, _ in env_example()]
        self.assertEqual({key for key in keys if keys.count(key) > 1}, set(),
                         "More than once in .env.example")

    def test_template_masks_every_secret(self):
        secrets = {key for key, field in schema.FIELDS.items() if field["type"] == "secret"}
        shown = {key for key, config in template_variables().items()
                 if key in secrets | {"WEBUI_PASSWORD"} and config.get("Mask") != "true"}
        self.assertEqual(shown, set(), 'Secrets without Mask="true" in the template')


class DefaultsAgree(unittest.TestCase):
    """A default in webui/schema.py is repeated correctly wherever it is copied."""
    maxDiff = None

    def compare(self, where, values):
        wrong = {}
        for key, field in schema.FIELDS.items():
            expected = DIFFERS.get((where, key), (field["default"],))[0]
            if expected and values.get(key) != expected:
                wrong[key] = f"{values.get(key)!r}, expected {expected!r}"
        self.assertEqual(wrong, {}, f"Defaults in {where} that differ from webui/schema.py")

    def test_readme(self):
        self.compare("README.md", readme_table())

    def test_env_example(self):
        self.compare(".env.example", dict(env_example()))

    def test_unraid_template(self):
        variables = template_variables()
        self.compare("templates/cascade-media.xml",
                     {key: config.get("Default") for key, config in variables.items()})
        prefilled = {key: config.text for key, config in variables.items()
                     if (config.text or "") != config.get("Default")}
        self.assertEqual(prefilled, {}, "Template values that differ from their own Default")

    def test_exceptions_are_still_needed(self):
        for (where, key), (value, why) in DIFFERS.items():
            self.assertNotEqual(schema.FIELDS[key]["default"], value, f"{where} {key}: remove the exception")
            self.assertTrue(why)


class TablesAreDocumented(unittest.TestCase):
    def test_every_table_is_in_the_database_section(self):
        tables = tables_in_code()
        self.assertIn("app_state", tables)  # the search itself still works
        self.assertIn("trakt_tokens", tables)
        text = section(read("SYSTEM_DOCUMENTATION.md"), "Database Schema")
        self.assertEqual({t for t in tables if f"`{t}`" not in text}, set(),
                         "Created in the code but not described in SYSTEM_DOCUMENTATION.md")


class Changelog(unittest.TestCase):
    def setUp(self):
        self.text = read("CHANGELOG.md")
        self.versions = re.findall(r"^## \[v(\d+\.\d+\.\d+)\] - \d{4}-\d{2}-\d{2}$", self.text, flags=re.M)

    def test_every_version_has_a_link(self):
        headings = re.findall(r"^## \[v([^\]]+)\]", self.text, flags=re.M)
        self.assertEqual(headings, self.versions, "Use '## [vX.Y.Z] - YYYY-MM-DD'")
        links = dict(re.findall(r"^\[v([^\]]+)\]: (\S+)$", self.text, flags=re.M))
        wrong = [v for v in self.versions if not links.get(v, "").endswith(f"/releases/tag/v{v}")]
        self.assertEqual(wrong, [], "Versions without a release link at the end of CHANGELOG.md")

    def test_the_newest_version_is_the_code_version(self):
        self.assertEqual(self.versions[0], version.VERSION,
                         "version.py and the newest CHANGELOG.md section disagree")


if __name__ == "__main__":
    unittest.main()
