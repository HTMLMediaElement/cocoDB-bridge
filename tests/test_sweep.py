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
        self.project = {}
        self.edits = []
        self.broken_issue = None
        self.broken_project = None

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

    def native_result(self, number, role="owner", kind="brief", confirmed=True):
        sender = mock.Mock(return_value=str(200 + number))
        if not confirmed:
            sender.side_effect = RuntimeError("uncertain delivery")
        return message.send(self.path, "a/b", number, role, kind, "成果已交付", sender=sender)

    def project_runner(self, command, **kwargs):
        if command[1] == "api":
            if command[2] == f"repos/a/b/issues/{self.broken_issue}":
                raise RuntimeError("issue unavailable")
            return self.runner(command, **kwargs)
        if "item-list" in command:
            value = {"items": list(self.project.values())}
        elif "item-add" in command:
            number = int(command[command.index("--url") + 1].rsplit("/", 1)[1])
            value = {"id": str(number), "content": {"number": number, "repository": "a/b"}}
            self.project[number] = value
        elif "field-list" in command:
            value = {"fields": [
                {"name": "Status", "id": "status", "options": [
                    {"name": name, "id": name} for name in ("In Progress", "Paused")]},
                {"name": "WaitingOn", "id": "waitingOn"},
                {"name": "NextAction", "id": "nextAction"}]}
        elif "view" in command:
            value = {"id": "PROJECT"}
        elif "item-edit" in command:
            number = int(command[command.index("--id") + 1])
            if number == self.broken_project:
                raise RuntimeError("project unavailable")
            field = command[command.index("--field-id") + 1]
            flag = "--text" if "--text" in command else "--single-select-option-id"
            value = command[command.index(flag) + 1]
            self.project[number][field] = value
            self.edits.append((number, field, value))
            value = {}
        else:
            self.fail(f"unexpected command: {command}")
        return mock.Mock(returncode=0, stdout=json.dumps(value))

    def test_sweep_finds_native_result_without_work_items_or_pending(self):
        self.native_result(7)
        result = poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(result, [{"repo": "a/b", "issue": 7, "events": []}])
        self.assertEqual(self.edits, [(7, "status", "In Progress"),
            (7, "waitingOn", "人类"), (7, "nextAction", "审阅成果")])
        self.assertEqual(self.sent, [])
        with journal.connect(self.path) as conn:
            for table in ("work_items", "operations", "project_pending"):
                self.assertEqual(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)

    def test_native_sweep_is_idempotent_and_repairs_field_drift(self):
        self.native_result(7)
        poll.sweep(self.path, runner=self.project_runner)
        self.edits.clear()
        poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(self.edits, [])
        self.project[7]["nextAction"] = "旧值"
        poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(self.edits, [(7, "nextAction", "审阅成果")])
        self.assertEqual(self.sent, [])

    def test_native_sweep_already_correct_project_never_writes(self):
        self.native_result(7)
        self.project[7] = {"id": "7", "content": {"number": 7, "repository": "a/b"},
            "status": "In Progress", "waitingOn": "人类", "nextAction": "审阅成果"}
        # The same Issue is discovered through two sources, but polled once.
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO project_pending VALUES ('a/b',7,'previous failure')")
        self.assertEqual(len(poll.sweep(self.path, runner=self.project_runner)), 1)
        self.assertEqual(self.edits, [])
        self.assertEqual(self.sent, [])
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM project_pending").fetchone())

    def test_native_sweep_excludes_unconfirmed_and_other_messages(self):
        self.native_result(7, confirmed=False)
        self.native_result(11, role="worker")
        self.native_result(12, kind="discussion")
        self.assertEqual(poll.sweep(self.path, runner=self.project_runner), [])
        self.assertEqual(self.project, {})

    def test_native_sweep_isolates_issue_read_failure(self):
        self.native_result(7)
        self.native_result(11)
        self.broken_issue = 7
        result = poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(result[0]["error"], "issue unavailable")
        self.assertEqual(result[1], {"repo": "a/b", "issue": 11, "events": []})
        self.assertEqual(self.project[11]["waitingOn"], "人类")

    def test_native_sweep_reports_project_failure_and_retries(self):
        self.native_result(7)
        self.native_result(11)
        self.broken_project = 7
        result = poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(result[0]["error"], "project unavailable")
        self.assertNotIn("error", result[1])
        self.assertEqual(self.project[11]["waitingOn"], "人类")
        self.broken_project = None
        self.edits.clear()
        result = poll.sweep(self.path, runner=self.project_runner)
        self.assertTrue(all("error" not in row for row in result))
        self.assertEqual({number for number, _, _ in self.edits}, {7})
        self.assertEqual(self.sent, [])

    def test_native_stale_sweep_posts_only_one_comment(self):
        self.native_result(7)
        self.updated = (datetime.now(timezone.utc) - timedelta(days=16)).isoformat()
        poll.sweep(self.path, runner=self.project_runner)
        self.edits.clear()
        poll.sweep(self.path, runner=self.project_runner)
        self.assertEqual(self.project[7]["status"], "Paused")
        self.assertEqual(self.edits, [])
        self.assertEqual(len(self.sent), 1)

    def test_native_result_keeps_hold_and_live_operation_priority(self):
        self.native_result(7)
        self.add(11, "one")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                         ("op", "slot", "a/b#7", "issue:11", 1, "running", "x", "m", 1, 1))
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}) as sync:
            poll.project_state(self.path, "a/b", 7, [], runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["waiting_on"], "Worker")
            self.assertIsNone(sync.call_args.kwargs["next_action"])
            journal.set_hold(self.path, "a/b#7", "issue:11", True, 1, "park")
            poll.project_state(self.path, "a/b", 7, [], runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["waiting_on"], "人类")

            self.assertEqual(sync.call_args.kwargs["status"], "Paused")

    def test_managed_worker_result_waits_for_owner_despite_live_owner_session(self):
        self.add(11, "one")
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)",
                         ("a/b#7", 1, "owner-session", "native", "owner-op", "ready", 1, None))
            for operation, item, state in (("owner-op", "owner", "running"),
                                           ("worker-op", "issue:11", "completed")):
                conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,"
                    "state,request_fingerprint,machine_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (operation, operation, "a/b#7", item, 1, state, "x", "m", 1, 10))
            # A previous progress brief cannot hand a later Worker result to the human.
            conn.execute("INSERT INTO messages_out(repo,issue,seq,role,kind,op,body_sha,comment_id,created_at) "
                         "VALUES ('a/b',7,1,'owner','brief','-','sha','1',1)")
        with mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}) as sync:
            poll.project_state(self.path, "a/b", 7, [], runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["waiting_on"], "Owner")
            self.assertEqual(sync.call_args.kwargs["next_action"], "审阅成果")
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE operations SET state='running' WHERE operation_id='worker-op'")
            poll.project_state(self.path, "a/b", 7, [], runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["waiting_on"], "Worker")
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE operations SET state='completed' WHERE operation_id='worker-op'")
                conn.execute("UPDATE messages_out SET created_at=11")
            poll.project_state(self.path, "a/b", 7, [], runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["waiting_on"], "人类")

            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE messages_out SET created_at=1")
                conn.execute("INSERT INTO owner_events(event_id,task_ref,owner_epoch,kind,payload_json,created_at,seq) "
                    "VALUES ('question','a/b#7',1,'report',?,11,1)",
                    (json.dumps({"state": "waiting", "question": "选择发布窗口？"}),))
            poll.project_state(self.path, "a/b", 7, [], runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["waiting_on"], "人类")
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE owner_events SET payload_json=?", (json.dumps({"state": "progress"}),))
            poll.project_state(self.path, "a/b", 7, [], runner=self.runner)
            self.assertEqual(sync.call_args.kwargs["waiting_on"], "Owner")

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
