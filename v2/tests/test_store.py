import sqlite3
import tempfile
import unittest
from pathlib import Path

from v2.store import Store


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "ledger.sqlite"
        self.store = Store(self.path)
        self.addCleanup(self.store.close)
        self.root = self.store.add_task("example/repo", 1, title="Root")
        self.child = self.store.add_task(
            "example/repo", 2, title="[code] Child", parent=self.root["id"],
            kind="worktree_coder",
        )

    def test_wal_foreign_keys_and_five_tables(self):
        with sqlite3.connect(self.path) as conn:
            self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            tables = {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )}
            self.assertEqual(tables, {"tasks", "runs", "github_events", "outbound_posts", "kv"})
        self.assertEqual(self.store.get_kv("schema_version"), 1)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.add_task("example/repo", 3, parent="missing", kind="host_ops")

    def test_duplicate_dispatch_and_active_run(self):
        args = {"directory": "/runs/one", "machine": "m1", "agent": "codex"}
        first = self.store.reserve_dispatch(self.child["id"], "one", "work", spawn=args)
        second = self.store.reserve_dispatch(self.child["id"], "one", "work", spawn=args)
        self.assertEqual(first, second)
        with self.assertRaises(ValueError):
            self.store.reserve_dispatch(self.child["id"], "one", "different", spawn=args)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.reserve_dispatch(self.child["id"], "two", "overlap")
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.reserve_dispatch(self.root["id"], "three", "other", spawn=args)
        self.assertEqual(len(self.store.runs()), 1)
        self.assertTrue(first["dispatch_local_id"])

    def test_event_key_dedup_survives_reopen(self):
        event = {"key": "comment:42", "repo": "example/repo", "number": 1}
        self.assertTrue(self.store.record_event(event))
        self.assertFalse(self.store.record_event(event))
        with Store(self.path) as reopened:
            self.assertFalse(reopened.record_event(event))
            self.assertEqual(len(reopened.events()), 1)

    def test_event_updates_reject_non_control_states(self):
        event = {"key": "comment:43", "repo": "example/repo", "number": 1}
        self.store.record_event(event)
        for state in ("ignore", "close", "GhError"):
            with self.subTest(state=state), self.assertRaises(ValueError):
                self.store.set_event(event, state=state)
        for state in ("waiting", "needs-human", "done"):
            self.store.set_event(event, state=state, detail="reason")
            self.assertEqual(self.store.events()[0]["state"], state)
            self.assertEqual(self.store.events()[0]["detail"], "reason")
