"""Tests for db.py: the newer tables, remembered facts, run records and locks.

Everything runs against a real temp SQLite file, with two connections where the
point is that two processes can not both win.
"""

import json
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
T0 = datetime(2026, 12, 24, 3, 0, 0, tzinfo=timezone.utc)


class DbCase(unittest.TestCase):
    """A temp data folder; DB_PATH points into it."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.path = os.path.join(self.dir, "data", "media_automation.db")
        env = patch.dict(os.environ, {"DB_PATH": self.path})
        env.start()
        self.addCleanup(env.stop)

    def connect(self, **kw):
        conn = db.connect(**kw)
        self.addCleanup(conn.close)
        return conn


def names(conn):
    return {row[0] for row in conn.execute("SELECT name FROM sqlite_master")}


class SchemaTests(DbCase):
    def test_connect_creates_folder_tables_and_wal(self):
        conn = self.connect()
        for name, _ in db.SCHEMA:
            self.assertIn(name, names(conn))
        self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        self.assertFalse(conn.in_transaction)

    def test_database_is_not_world_readable(self):
        self.connect()
        self.assertEqual(stat.S_IMODE(os.stat(self.path).st_mode) & 0o007, 0)

    def test_busy_time_is_the_one_asked_for(self):
        conn = self.connect(busy_ms=5000)
        self.assertEqual(conn.execute("PRAGMA busy_timeout").fetchone()[0], 5000)

    def test_two_connections_create_the_schema_once(self):
        os.makedirs(os.path.dirname(self.path))
        # Both look before either creates: the second must be a no-op, not an error.
        first = sqlite3.connect(self.path, timeout=5, check_same_thread=False)
        second = sqlite3.connect(self.path, timeout=5, check_same_thread=False)
        self.addCleanup(first.close)
        self.addCleanup(second.close)
        start, errors = threading.Barrier(2), []

        def run(conn):
            try:
                start.wait(5)
                db.ensure_schema(conn)
            except Exception as e:  # noqa: BLE001 - the test reports it
                errors.append(e)

        threads = [threading.Thread(target=run, args=(c,)) for c in (first, second)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(errors, [])
        for conn in (first, second):
            self.assertFalse(conn.in_transaction)
            for name, _ in db.SCHEMA:
                self.assertIn(name, names(conn))

    def test_a_connection_that_looked_too_early_does_not_fail(self):
        """The loser of the race has already read 'nothing there' when it gets the lock."""
        os.makedirs(os.path.dirname(self.path))
        other = sqlite3.connect(self.path)
        self.addCleanup(other.close)

        class LooksThenWaits(sqlite3.Connection):
            def execute(self, sql, *args):
                out = super().execute(sql, *args)
                if "sqlite_master" in sql:
                    out = out.fetchall()
                    db.ensure_schema(other)  # somebody else is faster
                return out

        late = sqlite3.connect(self.path, factory=LooksThenWaits)
        self.addCleanup(late.close)
        db.ensure_schema(late)
        self.assertFalse(late.in_transaction)

    def test_second_call_writes_nothing(self):
        conn = self.connect()
        seen = []
        conn.set_trace_callback(seen.append)
        db.ensure_schema(conn)
        conn.set_trace_callback(None)
        self.assertEqual([s for s in seen if not s.lstrip().upper().startswith("SELECT")], [])

    def test_no_op_keeps_an_open_transaction_open(self):
        conn = self.connect()
        conn.execute("INSERT INTO app_state VALUES ('a', '1', 'now')")
        db.ensure_schema(conn)
        self.assertTrue(conn.in_transaction)
        conn.rollback()
        self.assertIsNone(db.get_state(conn, "a"))

    def test_old_database_keeps_its_tables_and_version(self):
        os.makedirs(os.path.dirname(self.path))
        old = sqlite3.connect(self.path)
        old.execute("CREATE TABLE unlocked_seasons (sonarr_id INTEGER, season_number INTEGER, "
                    "unlocked_by TEXT, unlocked_at TEXT, PRIMARY KEY (sonarr_id, season_number))")
        old.execute("INSERT INTO unlocked_seasons VALUES (7, 2, 'tester', '2026-01-01')")
        old.execute("PRAGMA user_version = 3")
        old.commit()
        before = dict(old.execute("SELECT name, sql FROM sqlite_master"))
        old.close()

        conn = self.connect()
        self.assertEqual(conn.execute("SELECT * FROM unlocked_seasons").fetchall(),
                         [(7, 2, "tester", "2026-01-01")])
        after = dict(conn.execute("SELECT name, sql FROM sqlite_master"))
        for name, sql in before.items():
            self.assertEqual(after[name], sql)
        # check_db_writable() reads and rewrites it; an older image relies on it.
        self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 3)

    def test_only_creating_statements(self):
        """An older image has to be able to open the file: nothing may drop or change a table."""
        for name, sql in db.SCHEMA:
            text = " ".join(sql.split()).upper()
            self.assertRegex(text, r"^CREATE (UNIQUE )?(TABLE|INDEX|VIEW) IF NOT EXISTS ")
            self.assertIn(name.upper(), text)

    def test_a_failed_create_leaves_no_half_schema(self):
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        broken = (("good", "CREATE TABLE IF NOT EXISTS good (a)"), ("bad", "CREATE TABEL bad (a)"))
        with patch.object(db, "SCHEMA", broken):
            with self.assertRaises(sqlite3.OperationalError):
                db.ensure_schema(conn)
        self.assertEqual(names(conn), set())
        self.assertFalse(conn.in_transaction)


class TimeTests(unittest.TestCase):
    def test_fixed_layout_in_utc(self):
        local = datetime(2026, 12, 24, 21, 40, 5, 999999, tzinfo=timezone(timedelta(hours=2)))
        self.assertEqual(db.iso(local), "2026-12-24T19:40:05+00:00")
        self.assertRegex(db.iso(), r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00$")

    def test_text_order_is_time_order(self):
        times = [T0 + timedelta(hours=h) for h in (0, 1, 23, 24, 24 * 40)]
        self.assertEqual(sorted(map(db.iso, times)), [db.iso(t) for t in times])


class StateTests(DbCase):
    def test_round_trip_and_default(self):
        conn = self.connect()
        self.assertIsNone(db.get_state(conn, "x"))
        self.assertEqual(db.get_state(conn, "x", {"a": 1}), {"a": 1})
        for value in ({"first": "t", "sent": 2}, [1, 2], "text", 0, False, None):
            db.set_state(conn, "x", value)
            self.assertEqual(db.get_state(conn, "x", "default"), value)
        self.assertFalse(conn.in_transaction)

    def test_another_connection_sees_it_at_once(self):
        one, two = self.connect(), self.connect()
        db.set_state(one, "x", 1)
        self.assertEqual(db.get_state(two, "x"), 1)
        self.assertTrue(db.del_state(two, "x"))
        self.assertIsNone(db.get_state(one, "x"))
        self.assertFalse(db.del_state(one, "x"))

    def test_damaged_value_gives_the_default(self):
        conn = self.connect()
        with conn:
            conn.execute("INSERT INTO app_state VALUES ('x', '{broken', 'now')")
        self.assertEqual(db.get_state(conn, "x", 5), 5)


class ClaimEveryTests(DbCase):
    def test_one_winner_across_two_connections(self):
        one, two = self.connect(), self.connect()
        self.assertTrue(db.claim_every(one, "job", 3600, now=T0))
        self.assertFalse(db.claim_every(two, "job", 3600, now=T0))
        self.assertFalse(db.claim_every(one, "job", 3600, now=T0 + timedelta(seconds=3599)))

    def test_one_winner_when_both_start_together(self):
        conns = [self.connect() for _ in range(4)]
        for round_ in range(5):
            start, wins = threading.Barrier(len(conns)), []

            def run(conn):
                start.wait(5)
                wins.append(db.claim_every(conn, f"race{round_}", 60, now=T0))

            threads = [threading.Thread(target=run, args=(c,)) for c in conns]
            for t in threads:
                t.start()
            for t in threads:
                t.join(10)
            self.assertEqual(sorted(wins), [False, False, False, True])

    def test_works_again_after_the_interval(self):
        one, two = self.connect(), self.connect()
        self.assertTrue(db.claim_every(one, "job", 3600, now=T0))
        later = T0 + timedelta(seconds=3600)
        self.assertTrue(db.claim_every(two, "job", 3600, now=later))
        # The clock starts again at the new claim, not at the first one.
        self.assertFalse(db.claim_every(one, "job", 3600, now=later + timedelta(seconds=3599)))

    def test_keys_do_not_share_a_clock(self):
        conn = self.connect()
        self.assertTrue(db.claim_every(conn, "a", 3600, now=T0))
        self.assertTrue(db.claim_every(conn, "b", 3600, now=T0))

    def test_no_transaction_left_open(self):
        conn = self.connect()
        db.claim_every(conn, "a", 60)
        db.claim_every(conn, "a", 60)
        self.assertFalse(conn.in_transaction)


class OnceTests(DbCase):
    def test_runs_once_across_connections(self):
        one, two = self.connect(), self.connect()
        calls = []
        self.assertTrue(db.once(one, "move", lambda c: calls.append(1)))
        self.assertFalse(db.once(two, "move", lambda c: calls.append(2)))
        self.assertFalse(db.once(one, "move", lambda c: calls.append(3)))
        self.assertEqual(calls, [1])

    def test_an_error_undoes_everything_and_it_can_run_again(self):
        conn, other = self.connect(), self.connect()

        def broken(c):
            c.execute("INSERT INTO app_state VALUES ('half', '1', 'now')")
            c.execute("CREATE TABLE half (a)")
            raise RuntimeError("no")

        with self.assertRaises(RuntimeError):
            db.once(conn, "move", broken)
        self.assertFalse(conn.in_transaction)
        self.assertIsNone(db.get_state(other, "half"))
        self.assertNotIn("half", names(other))

        def works(c):
            c.execute("INSERT INTO app_state VALUES ('whole', '1', 'now')")

        self.assertTrue(db.once(conn, "move", works))
        self.assertEqual(db.get_state(other, "whole"), 1)

    def test_earlier_open_work_is_not_lost_by_the_rollback(self):
        conn, other = self.connect(), self.connect()
        conn.execute("INSERT INTO app_state VALUES ('before', '1', 'now')")

        def broken(c):
            raise RuntimeError("no")

        with self.assertRaises(RuntimeError):
            db.once(conn, "move", broken)
        self.assertEqual(db.get_state(other, "before"), 1)


class JobTests(DbCase):
    def row(self, conn, run_id):
        return conn.execute("SELECT job, subject, finished_at, ok, dry_run, detail FROM job_runs "
                            "WHERE id = ?", (run_id,)).fetchone()

    def test_a_run_from_start_to_end(self):
        conn, other = self.connect(), self.connect()
        run_id = db.job_start(conn, "discovery")
        self.assertEqual(self.row(other, run_id), ("discovery", "", None, None, 0, None))
        db.job_end(conn, run_id, True, requested=4)
        job, subject, finished, ok, dry, detail = self.row(other, run_id)
        self.assertEqual((job, ok, dry, json.loads(detail)), ("discovery", 1, 0, {"requested": 4}))
        self.assertIsNotNone(finished)

    def test_failed_dry_run_without_detail(self):
        conn = self.connect()
        run_id = db.job_start(conn, "copy", subject="movie", dry_run=True)
        db.job_end(conn, run_id, False)
        job, subject, finished, ok, dry, detail = self.row(conn, run_id)
        self.assertEqual((subject, ok, dry, detail), ("movie", 0, 1, None))

    def test_notes_of_parent_and_child_come_together(self):
        parent, child = self.connect(), self.connect()
        run_id = db.job_start(parent, "discovery")
        db.job_note(child, run_id, requested=0, limit=10)
        self.assertIsNone(self.row(parent, run_id)[2])  # a note does not end the run
        db.job_note(child, run_id, requested=4)
        db.job_end(parent, run_id, False, reason="timeout")
        self.assertEqual(json.loads(self.row(child, run_id)[5]), {"requested": 4, "limit": 10, "reason": "timeout"})

    def test_an_end_without_words_keeps_the_notes(self):
        conn = self.connect()
        run_id = db.job_start(conn, "discovery")
        db.job_note(conn, run_id, requested=4)
        db.job_end(conn, run_id, True)
        self.assertEqual(json.loads(self.row(conn, run_id)[5]), {"requested": 4})

    def test_ids_are_different(self):
        conn = self.connect()
        self.assertNotEqual(db.job_start(conn, "a"), db.job_start(conn, "a"))


class LockTests(DbCase):
    def setUp(self):
        super().setUp()
        self.connect()  # makes the data folder

    def test_exclusive_between_two_file_handles(self):
        with db.lock("nightly") as mine:
            self.assertTrue(mine)
            with db.lock("nightly") as second:
                self.assertFalse(second)
            # The failed try must not have freed it.
            with db.lock("nightly") as third:
                self.assertFalse(third)
        with db.lock("nightly") as again:
            self.assertTrue(again)

    def test_other_names_are_free(self):
        with db.lock("one") as a, db.lock("two") as b:
            self.assertTrue(a and b)

    def test_freed_by_an_error(self):
        with self.assertRaises(RuntimeError):
            with db.lock("x"):
                raise RuntimeError("no")
        with db.lock("x") as mine:
            self.assertTrue(mine)

    def test_waits_until_it_is_free(self):
        holding, release = threading.Event(), threading.Event()

        def hold():
            with db.lock("x"):
                holding.set()
                release.wait(5)

        t = threading.Thread(target=hold)
        t.start()
        self.assertTrue(holding.wait(5))
        threading.Timer(0.05, release.set).start()
        with db.lock("x", wait=5) as mine:
            self.assertTrue(mine)
        t.join(5)

    def test_name_can_not_leave_the_folder(self):
        with db.lock("../../Out side") as mine:
            self.assertTrue(mine)
        self.assertEqual([n for n in os.listdir(self.dir) if n != "data"], [])
        self.assertTrue(any(n.startswith(".lock-") for n in os.listdir(os.path.dirname(self.path))))

    def test_a_dead_process_leaves_no_lock(self):
        code = "import db, os\nwith db.lock('x') as mine:\n    os._exit(7 if mine else 8)"
        self.assertEqual(subprocess.run([sys.executable, "-c", code], cwd=ROOT).returncode, 7)
        with db.lock("x") as mine:
            self.assertTrue(mine)


class PruneTests(DbCase):
    def test_old_runs_go_and_fresh_rows_stay(self):
        conn = self.connect()
        with conn:
            for days in (0, 100, 399, 401, 900):
                conn.execute("INSERT INTO job_runs (job, started_at) VALUES (?, ?)",
                             (f"d{days}", db.iso(T0 - timedelta(days=days))))
            for days in (0, 89, 91):
                conn.execute("INSERT INTO queue_guard (app, download_id, reason, first_seen, last_seen) "
                             "VALUES ('radarr', ?, 'repeat', ?, ?)",
                             (f"d{days}", db.iso(T0 - timedelta(days=200)), db.iso(T0 - timedelta(days=days))))
        db.set_state(conn, "alerts.since", db.iso(T0 - timedelta(days=900)))
        self.assertEqual(db.prune(conn, now=T0), {"job_runs": 2, "queue_guard": 1})
        self.assertEqual([r[0] for r in conn.execute("SELECT download_id FROM queue_guard ORDER BY 1")], ["d0", "d89"])
        self.assertEqual([r[0] for r in conn.execute("SELECT job FROM job_runs ORDER BY id")],
                         ["d0", "d100", "d399"])
        self.assertIsNotNone(db.get_state(conn, "alerts.since"))
        self.assertEqual(db.prune(conn, now=T0), {"job_runs": 0, "queue_guard": 0})

    def test_every_rule_names_a_table_of_the_schema(self):
        tables = {name for name, _ in db.SCHEMA}
        for table, sql, days in db.RETENTION:
            self.assertIn(table, tables)
            self.assertIn(table, sql)
            self.assertGreater(days, 0)


if __name__ == "__main__":
    unittest.main()
