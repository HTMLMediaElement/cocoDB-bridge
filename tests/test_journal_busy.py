"""Owner CLI distinguishes journal contention from schema and storage errors."""
from contextlib import closing, redirect_stdout
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest import mock

from bridge import journal
from bridge.cli import main as bridge_main


class JournalBusyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.sqlite"
        self.request = Path(self.temp.name) / "request.json"
        self.request.write_text(json.dumps({"task_ref": "a/b#1"}))

    def inspect(self):
        output = io.StringIO()
        with mock.patch.dict(os.environ, {"COCODB_JOURNAL": str(self.path)}, clear=True), \
             redirect_stdout(output):
            code = bridge_main(["owner", "inspect", "--json-file", str(self.request)])
        self.assertEqual(len(output.getvalue().splitlines()), 1)
        return code, json.loads(output.getvalue())

    def test_busy_timeout_on_all_connection_modes(self):
        real_connect = sqlite3.connect
        for kwargs in ({"write": True}, {"write": False},
                       {"write": False, "writable": True}):
            with self.subTest(kwargs=kwargs), \
                 mock.patch("bridge.journal.sqlite3.connect", wraps=real_connect) as connect, \
                 closing(journal.connect(self.path, **kwargs)) as conn:
                self.assertEqual(connect.call_args.kwargs["timeout"], 10)
                self.assertEqual(conn.execute("PRAGMA busy_timeout").fetchone()[0], 10000)
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)

    def test_cli_inspect_busy_then_succeeds_after_lock_released(self):
        with closing(journal.connect(self.path, write=True)):
            pass

        class FastConnection(sqlite3.Connection):
            def execute(self, sql, *args, **kwargs):
                if sql.lower().startswith("pragma busy_timeout"):
                    sql = "PRAGMA busy_timeout = 1"
                return super().execute(sql, *args, **kwargs)

        real_connect = sqlite3.connect

        def fast_connect(*args, **kwargs):
            kwargs.update(timeout=0.001, factory=FastConnection)
            return real_connect(*args, **kwargs)

        with closing(real_connect(self.path)) as blocker:
            blocker.execute("BEGIN IMMEDIATE")
            try:
                with mock.patch("bridge.journal.sqlite3.connect", side_effect=fast_connect):
                    started = time.monotonic()
                    code, receipt = self.inspect()
                    elapsed = time.monotonic() - started
                self.assertLess(elapsed, 1)
                self.assertEqual(code, 1)
                self.assertEqual(receipt, {"status": "failed", "error_code": "journal_busy"})
            finally:
                blocker.rollback()
        code, receipt = self.inspect()
        self.assertEqual(code, 0)
        self.assertEqual(receipt["status"], "absent")

    def test_cli_contention_messages_without_sqlite_metadata(self):
        for message in ("DATABASE IS LOCKED", "database table is locked: owner_events",
                        "Database Is Busy"):
            with self.subTest(message=message):
                error = sqlite3.OperationalError(message)
                error.sqlite_errorcode = error.sqlite_errorname = None
                with mock.patch("bridge.journal.connect", side_effect=error):
                    self.assertEqual(self.inspect(),
                                     (1, {"status": "failed", "error_code": "journal_busy"}))

    def test_cli_schema_and_readonly_messages_are_schema_incompatible(self):
        for message in ("NO SUCH TABLE: owner_events", "no such column: seq",
                        "table owner_events has no column named seq",
                        "attempt to write a readonly database", "Readonly Database"):
            with self.subTest(message=message), \
                 mock.patch("bridge.journal.connect", side_effect=sqlite3.OperationalError(message)):
                self.assertEqual(self.inspect(),
                                 (3, {"status": "failed", "error_code": "schema_incompatible"}))

    def test_cli_malformed_schema_is_schema_incompatible(self):
        with closing(sqlite3.connect(self.path)) as conn:
            conn.execute("CREATE TABLE circuit_breakers (id INTEGER)")
            conn.commit()
        self.assertEqual(self.inspect(),
                         (3, {"status": "failed", "error_code": "schema_incompatible"}))

    def test_cli_corrupt_database_preserves_error_class(self):
        self.path.write_bytes(b"not a SQLite database" * 32)
        self.assertEqual(self.inspect(),
                         (1, {"status": "failed", "error_code": "DatabaseError"}))

    def test_cli_other_sqlite_errors_preserve_error_class(self):
        for error in (sqlite3.DatabaseError("database disk image is malformed"),
                      sqlite3.OperationalError("disk I/O error"),
                      sqlite3.DatabaseError("database is locked")):
            with self.subTest(error=error), \
                 mock.patch("bridge.journal.connect", side_effect=error):
                self.assertEqual(self.inspect(),
                                 (1, {"status": "failed", "error_code": type(error).__name__}))
