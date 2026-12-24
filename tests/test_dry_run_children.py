"""`scheduler.py --dry-run` must reach its child runs: each child layers the page's
settings over the environment itself, so a saved DRY_RUN=false would win there."""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import scheduler  # noqa: E402


class DryRunReachesChildren(unittest.TestCase):
    def _command(self, argv, cmd):
        with patch.object(sys, "argv", argv), \
             patch.object(scheduler.subprocess, "Popen", return_value=MagicMock(pid=0, returncode=0)) as popen:
            scheduler._run_tracked(cmd, timeout=1)
        return popen.call_args.args[0]

    def test_flag_is_passed_on_once(self):
        self.assertEqual(self._command(["scheduler.py", "--dry-run"], ["py", "x.py", "webhook", "5"]),
                         ["py", "x.py", "webhook", "5", "--dry-run"])
        self.assertEqual(self._command(["scheduler.py", "--dry-run"], ["py", "x.py", "--dry-run"]),
                         ["py", "x.py", "--dry-run"])

    def test_nothing_is_added_without_the_flag(self):
        self.assertEqual(self._command(["scheduler.py"], ["py", "x.py"]), ["py", "x.py"])


if __name__ == "__main__":
    unittest.main()
