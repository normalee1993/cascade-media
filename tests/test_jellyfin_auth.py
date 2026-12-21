"""Jellyfin authorization header (v1.11.1).

Incident 2026-12-20: after Jellyfin was upgraded to 12.4.0 every Jellyfin call
returned 401 Unauthorized with a valid API key — watch-progress unlocks,
playback unlocks, the in-progress boost and the taste profile's Jellyfin
signals all silently stopped. Jellyfin 12 disabled the legacy X-Emby-Token
header (and ?api_key=) by default; only `Authorization: MediaBrowser
Token="..."` is accepted. These tests pin every Jellyfin call site to that form.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import media_automation  # noqa: E402
import security_utils  # noqa: E402
import taste_profile  # noqa: E402
import trakt_discovery  # noqa: E402

LEGACY = ("X-Emby-Token", "X-MediaBrowser-Token", "X-Emby-Authorization")


def _assert_modern(testcase, headers, key):
    testcase.assertEqual(headers.get("Authorization"), f'MediaBrowser Token="{key}"')
    for name in LEGACY:
        testcase.assertNotIn(name, headers)


class JellyfinAuthHelper(unittest.TestCase):
    def test_helper_builds_mediabrowser_authorization(self):
        _assert_modern(self, security_utils.jellyfin_auth_headers("abc123"), "abc123")

    def test_helper_returns_a_fresh_dict(self):
        a = security_utils.jellyfin_auth_headers("k")
        a["X"] = "y"
        self.assertNotIn("X", security_utils.jellyfin_auth_headers("k"))


class JellyfinCallSites(unittest.TestCase):
    def test_media_automation_headers(self):
        _assert_modern(self, media_automation.JELLYFIN_HEADERS, media_automation.JELLYFIN_API_KEY)
        self.assertEqual(media_automation.JELLYFIN_HEADERS.get("Content-Type"), "application/json")

    def test_media_automation_jellyfin_get_sends_them(self):
        with patch.object(media_automation, "_api_request_with_retry", return_value={}) as m:
            media_automation.jellyfin_get("/Sessions")
        self.assertIs(m.call_args[0][2], media_automation.JELLYFIN_HEADERS)

    def test_taste_profile_jellyfin_get(self):
        resp = MagicMock(status_code=200)
        resp.json.return_value = []
        with patch.object(taste_profile.requests, "get", return_value=resp) as m:
            taste_profile._jellyfin_get("http://jf:8096", "secretkey", "/Users")
        _assert_modern(self, m.call_args.kwargs["headers"], "secretkey")
        self.assertFalse(m.call_args.kwargs["allow_redirects"])

    def test_validate_probe(self):
        seen = {}

        def fake(method, url, headers, **kwargs):
            seen.setdefault("headers", headers)
            return {"ServerName": "jf", "Version": "12.4.0"}

        with patch.object(trakt_discovery, "JELLYFIN_URL", "http://jf:8096"), \
             patch.object(trakt_discovery, "JELLYFIN_API_KEY", "probekey"), \
             patch.object(trakt_discovery, "JELLYFIN_USER_IDS", [], create=True), \
             patch.object(trakt_discovery, "_api_request_with_retry", side_effect=fake), \
             patch("builtins.print"):
            trakt_discovery._probe_jellyfin({})
        _assert_modern(self, seen["headers"], "probekey")


if __name__ == "__main__":
    unittest.main()
