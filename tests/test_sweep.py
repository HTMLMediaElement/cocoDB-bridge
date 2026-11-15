import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock
from datetime import datetime, timedelta, timezone

from bridge import cli, journal, message, poll


class SweepTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.db"
        self.hold = Path(self.temp.name) / "hold.json"
        env = mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": str(Path(self.temp.name) / "key"),
            "COCODB_HUMAN": "owner", "COCODB_PROJECT_ORG": "org", "COCODB_PROJECT_NUMBER": "3"})
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        self.comments = {7: [], 11: [], 12: []}
        self.updated = datetime.now(timezone.utc).isoformat()
        self.sent = []

    def add(self, number, key):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO work_items (task_ref,work_item_id,logical_key,issue_number,title,created_at) "
                         "VALUES (?,?,?,?,?,?)", ("a/b#7", f"issue:{number}", key, number, key, 1))

    def runner(self, command, **kwargs):
        if "--method" in command:
            self.sent.append(json.loads(kwargs["input"])["body"])
            value = {"id": 100 + len(self.sent)}
        else:
            endpoint = command[2]
            number = int(endpoint.split("/")[4])
            value = [self.comments[number]] if endpoint.endswith("/comments") else {
                "state": "open", "updated_at": self.updated}
        return mock.Mock(returncode=0, stdout=json.dumps(value))

    def command(self, number, ident, text):
        stamp = datetime.now(timezone.utc).isoformat()
        self.comments[number].append({"id": ident, "body": text,
            "user": {"login": "owner", "type": "User"},
            "created_at": stamp, "updated_at": stamp})

    def test_reverse_lookup_parent_and_child_hold(self):
        self.add(11, "one")
        self.add(12, "two")
        self.command(7, 1, "@cocoDB-bot /agent park")
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}):
            events = poll.poll_commands(self.path, "a/b", 7, hold_file=self.hold, runner=self.runner)
        self.assertEqual(events[0]["work_items"], ["issue:11", "issue:12"])
        with journal.connect(self.path) as conn:
            self.assertEqual([row[0] for row in conn.execute("SELECT held FROM holds ORDER BY work_item_id")], [1, 1])
        self.assertEqual(json.loads(self.hold.read_text())["held_threads"], ["a/b#11", "a/b#12"])
        self.command(11, 2, "@cocoDB-bot /agent continue")
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}):
            poll.poll_commands(self.path, "a/b", 11, hold_file=self.hold, runner=self.runner)
        with journal.connect(self.path) as conn:
            self.assertEqual([row[0] for row in conn.execute("SELECT held FROM holds ORDER BY work_item_id")], [0, 1])
        self.assertEqual(cli.parser().parse_args(["poll-commands", "--repo", "a/b", "--issue", "11"]).task, None)

    def test_project_overwrites_and_retry_after_cursor(self):
        self.add(11, "one")
        self.command(11, 1, "@cocoDB-bot /agent park")
        with mock.patch("bridge.issue_tree.project_sync", side_effect=RuntimeError("offline")):
            poll.poll_commands(self.path, "a/b", 11, runner=self.runner)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT issue FROM project_pending").fetchone()[0], 11)
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}) as sync:
            self.assertEqual(poll.poll_commands(self.path, "a/b", 11, runner=self.runner), [])
        self.assertEqual(sync.call_args.kwargs["status"], "Paused")
        self.assertEqual(sync.call_args.kwargs["waiting_on"], "人类")
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM project_pending").fetchone())

    def test_stale_once_and_human_reply_restores_without_hold(self):
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                         ("op", "slot", "a/b#7", "issue:11", 1, "completed", "x", "m", 1, 1))
        self.updated = (datetime.now(timezone.utc) - timedelta(days=16)).isoformat()
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}) as sync:
            poll.poll_commands(self.path, "a/b", 11, runner=self.runner)
            poll.poll_commands(self.path, "a/b", 11, runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["status"], "Paused")
            self.assertEqual(len(self.sent), 1)
            self.assertTrue(message.verify(self.sent[0])["valid"])
            self.command(11, 2, "回复")
            poll.poll_commands(self.path, "a/b", 11, runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["status"], "In Progress")
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM stale_issues").fetchone())
            self.assertIsNone(conn.execute("SELECT * FROM holds").fetchone())

    def test_sweep_isolates_issues(self):
        self.add(11, "one")
        self.add(12, "two")
        with mock.patch("bridge.issue_tree.api", return_value={"state": "open"}), \
             mock.patch("bridge.poll.poll_commands", side_effect=[[], RuntimeError("broken"), []]):
            result = poll.sweep(self.path)
        self.assertEqual(len(result), 3)
        self.assertEqual(sum("error" in row for row in result), 1)

    def test_sweep_skips_closed_issue(self):
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO project_pending VALUES (?,?,?)", ("a/b", 11, "offline"))
        with mock.patch("bridge.issue_tree.api", side_effect=lambda endpoint, **_: {
                "state": "closed" if endpoint.endswith("/11") else "open"}), \
             mock.patch("bridge.poll.poll_commands", return_value=[]) as run:
            result = poll.sweep(self.path)
        self.assertEqual(result[1]["status"], "closed")
        self.assertEqual(run.call_count, 1)
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM project_pending").fetchone())
