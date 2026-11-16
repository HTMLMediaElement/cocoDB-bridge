import contextlib
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bridge import cli, journal, message, poll


class NativeResultTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / "journal.sqlite"
        env = mock.patch.dict(os.environ, {
            "COCODB_JOURNAL": str(self.path),
            "COCODB_HMAC_KEY_FILE": str(self.root / "key"),
            "COCODB_PROJECT_ORG": "org", "COCODB_PROJECT_NUMBER": "3",
            "COCODB_HUMAN": "human", "COCODB_SYNC_ON_FINISH": "0",
        }, clear=True)
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        self.brief = self.root / "brief.md"
        self.brief.write_text("实现完成，请审阅成果。", encoding="utf-8")
        self.comments = {7: [], 11: []}
        self.projected = {}
        self.edits = []
        self.closed = set()
        self.fail_project = False
        self.uncertain_send = False
        runner = mock.patch("bridge.issue_tree.subprocess.run", side_effect=self.runner)
        runner.start()
        self.addCleanup(runner.stop)

    def runner(self, command, **kwargs):
        code = 0
        if command[1] == "api":
            endpoint = command[2]
            number = int(endpoint.split("/")[4])
            if "--method" in command:
                self.assertEqual(command[command.index("--method") + 1], "POST")
                body = json.loads(kwargs["input"])["body"]
                self.assertTrue(message.verify(body)["valid"])
                ident = 100 + len(self.comments[number])
                stamp = datetime.now(timezone.utc).isoformat()
                self.comments[number].append({"id": ident, "body": body,
                    "user": {"login": "bot", "type": "Bot"},
                    "created_at": stamp, "updated_at": stamp})
                value = {"id": ident}
                code = 1 if self.uncertain_send else 0
            elif endpoint.endswith("/comments"):
                value = [self.comments[number]]
            else:
                value = {"state": "closed" if number in self.closed else "open",
                    "updated_at": datetime.now(timezone.utc).isoformat()}
        elif command[1:3] == ["project", "item-list"]:
            value = {"items": [{"id": f"ITEM-{number}", "content": {
                "number": number, "repository": "a/b"}} for number in (7, 11)]}
        elif command[1:3] == ["project", "field-list"]:
            value = {"fields": [
                {"name": "Status", "id": "S", "options": [
                    {"name": "In Progress", "id": "PROGRESS"},
                    {"name": "Paused", "id": "PAUSED"}]},
                {"name": "WaitingOn", "id": "W"},
                {"name": "NextAction", "id": "N"}]}
        elif command[1:3] == ["project", "view"]:
            value = {"id": "PROJECT"}
        elif command[1:3] == ["project", "item-edit"]:
            self.assertEqual(command[command.index("--project-id") + 1], "PROJECT")
            self.edits.append(command)
            item = command[command.index("--id") + 1]
            field = command[command.index("--field-id") + 1]
            flag = "--single-select-option-id" if field == "S" else "--text"
            if not self.fail_project:
                self.projected.setdefault(item, {})[field] = command[command.index(flag) + 1]
            code = 1 if self.fail_project else 0
            value = {}
        else:
            self.fail(f"unexpected command: {command}")
        return mock.Mock(returncode=code, stdout=json.dumps(value))

    def run_cli(self, *args):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = cli.main(list(map(str, args)))
        self.assertEqual(code, 0)
        return json.loads(output.getvalue())

    def send(self, role="owner", kind="brief"):
        return self.run_cli("task-message", "--repo", "a/b", "--issue", 7,
            "--role", role, "--kind", kind, "--body-file", self.brief)

    def assert_review(self):
        self.assertEqual(self.projected["ITEM-7"], {
            "S": "PROGRESS", "W": "人类", "N": "审阅成果"})

    def add_child(self):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO work_items "
                "(task_ref,work_item_id,logical_key,issue_number,title,created_at) "
                "VALUES (?,?,?,?,?,?)", ("a/b#7", "issue:11", "child", 11, "Child", 1))

    def test_owner_brief_immediate_durable_idempotent_and_poll_recomputes(self):
        result = self.send()
        self.assertEqual(result["project"]["status"], "synced")
        self.assert_review()
        with journal.connect(self.path) as conn:
            row = conn.execute("SELECT * FROM messages_out").fetchone()
            self.assertEqual((row["role"], row["kind"], row["comment_id"]),
                             ("owner", "brief", "100"))
            self.assertEqual(row["body_sha"], message.body_hash(self.brief.read_text()))
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM operations").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM work_items").fetchone()[0], 0)
        self.assertEqual(self.send()["seq"], result["seq"])
        self.assertEqual(len(self.comments[7]), 1)
        for _ in range(2):
            self.projected["ITEM-7"] = {"S": "TODO", "W": "Owner", "N": "旧值"}
            poll.poll_commands(self.path, "a/b", 7, runner=self.runner)
            self.assert_review()

    def test_sweep_discovers_parent_without_work_items_or_pending_writes(self):
        self.send()
        self.projected.clear()
        output = poll.sweep(self.path, runner=self.runner)
        self.assertEqual([(item["repo"], item["issue"]) for item in output], [("a/b", 7)])
        self.assertNotIn("error", output[0])
        self.assert_review()

    def test_sweep_deduplicates_parent_with_children(self):
        self.add_child()
        self.send()
        self.projected.clear()
        output = poll.sweep(self.path, runner=self.runner)
        self.assertEqual([item["issue"] for item in output], [7, 11])
        self.assertTrue(all("error" not in item for item in output))
        self.assert_review()
        self.assertEqual(self.projected["ITEM-11"], {"S": "PROGRESS", "W": "Owner"})

    def test_unknown_send_does_not_count_until_reconciled(self):
        self.uncertain_send = True
        result = self.send()
        self.assertEqual(result["status"], "unknown")
        self.assertNotIn("project", result)
        self.assertEqual(self.edits, [])
        # Even a remote signed comment is not a confirmed journal result yet.
        poll.poll_commands(self.path, "a/b", 7, runner=self.runner)
        self.assertEqual(self.projected["ITEM-7"], {"S": "PROGRESS", "W": "Owner"})
        self.assertEqual(poll.sweep(self.path, runner=self.runner), [])
        confirmed = self.run_cli("reconcile-comment", "--repo", "a/b", "--issue", 7,
                                 "--seq", result["seq"])
        self.assertEqual(confirmed["status"], "sent")
        poll.sweep(self.path, runner=self.runner)
        self.assert_review()
        self.assertEqual(len(self.comments[7]), 1)

    def test_unknown_send_can_be_retried_with_original_brief(self):
        self.uncertain_send = True
        first = self.send()
        self.uncertain_send = False
        again = self.send()
        self.assertEqual(again["seq"], first["seq"])
        self.assertEqual(again["status"], "sent")
        self.assert_review()

    def test_other_roles_and_discussion_do_not_register_native_result(self):
        for role, kind in (("owner", "discussion"), ("worker", "brief"),
                           ("router", "brief"), ("control", "discussion")):
            with self.subTest(role=role, kind=kind):
                self.assertNotIn("project", self.send(role, kind))
                poll.poll_commands(self.path, "a/b", 7, runner=self.runner)
                self.assertEqual(self.projected["ITEM-7"], {"S": "PROGRESS", "W": "Owner"})
        self.assertEqual(poll.sweep(self.path, runner=self.runner), [])

    def test_live_worker_and_hold_keep_precedence(self):
        self.add_child()
        journal.start_operation(self.path, {"operation_id": "op", "slot_id": "slot",
            "task_ref": "a/b#7", "work_item_id": "issue:11", "machine_id": "machine",
            "local_id": "local", "request_fingerprint": "sha"})
        self.send()
        self.assertEqual(self.projected["ITEM-7"], {"S": "PROGRESS", "W": "Worker"})
        journal.set_hold(self.path, "a/b#7", "issue:11", True, 1, "park")
        poll.poll_commands(self.path, "a/b", 7, runner=self.runner)
        self.assertEqual(self.projected["ITEM-7"]["S"], "PAUSED")
        self.assertEqual(self.projected["ITEM-7"]["W"], "人类")
        journal.set_hold(self.path, "a/b#7", "issue:11", False, 2, "continue")
        journal.finish_operation(self.path, "op", outcome="result_received")
        poll.poll_commands(self.path, "a/b", 7, runner=self.runner)
        self.assert_review()

    def test_project_failure_keeps_result_and_poll_retries_without_resending(self):
        self.fail_project = True
        result = self.send()
        self.assertEqual(result["status"], "sent")
        self.assertEqual(result["project"], {"status": "failed"})
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT issue FROM project_pending").fetchone()[0], 7)
        self.fail_project = False
        poll.poll_commands(self.path, "a/b", 7, runner=self.runner)
        self.assert_review()
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM project_pending").fetchone())
        self.assertEqual(len(self.comments[7]), 1)

    def test_unconfigured_project_retains_record_for_later_sweep(self):
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_NUMBER": ""}):
            self.assertEqual(self.send()["project"], {"status": "skipped"})
        self.assertEqual(self.edits, [])
        poll.sweep(self.path, runner=self.runner)
        self.assert_review()

    def test_closed_native_parent_is_not_overwritten(self):
        self.send()
        self.closed.add(7)
        before = len(self.edits)
        output = poll.sweep(self.path, runner=self.runner)
        self.assertEqual(output, [{"repo": "a/b", "issue": 7, "status": "closed"}])
        self.assertEqual(len(self.edits), before)
