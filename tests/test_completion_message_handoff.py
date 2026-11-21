import hashlib
import contextlib
import io
import json
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
import unittest
from unittest import mock

from bridge import handoff, hapi, journal, message
from bridge.cli import main


class NewContractTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.sqlite"
        self.key = self.root / "hmac.key"
        self.env = mock.patch.dict(os.environ, {
            "COCODB_JOURNAL": str(self.path), "COCODB_HMAC_KEY_FILE": str(self.key),
            "COCODB_HUMAN": "owner", "HAPI_ACCESS_TOKEN": "secret-access-token",
            "COCODB_SYNC_ON_FINISH": "0",
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        message.init_key()
        self.assertEqual(stat.S_IMODE(self.key.stat().st_mode), 0o600)

    def op(self, item="W"):
        values = {"operation_id": "op-" + item, "slot_id": hapi.slot_id("T", item),
                  "task_ref": "T", "work_item_id": item, "machine_id": "m",
                  "local_id": "local-" + item, "request_fingerprint": "sha"}
        return journal.start_operation(self.path, values)[0]

    def cli(self, *args):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(list(map(str, args)))
        self.assertEqual(code, 0)
        return json.loads(output.getvalue())

    def test_cli_result_message_verify_and_continue(self):
        op = self.op()
        summary = self.root / "summary.txt"
        summary.write_text("done", encoding="utf-8")
        result = self.cli("result", op["operation_id"], "--outcome", "result_received",
                          "--summary-file", summary, "--evidence-ref", "e1")
        self.assertEqual(result["state"], "completed")
        body_file = self.root / "comment.txt"
        body_file.write_text("hello", encoding="utf-8")
        posted = []
        with mock.patch("bridge.message.gh_send", side_effect=lambda *args: posted.append(args[2]) or 41):
            sent = self.cli("task-message", "--repo", "a/b", "--issue", 9,
                "--role", "owner", "--kind", "brief", "--body-file", body_file)
        self.assertEqual(sent["status"], "sent")
        body_file.write_text(posted[0], encoding="utf-8")
        self.assertTrue(self.cli("verify", "--body-file", body_file)["valid"])
        self.held("pending")
        with mock.patch("bridge.message.gh_send", return_value=42):
            continued = self.cli("continue", "T", "W", 2, "continue-event",
                "--handoff", "issue", "--repo", "a/b", "--issue", 9)
        self.assertEqual(continued["status"], "sent")

    def test_result_cancel_terminal_and_retry_slot(self):
        op = self.op()
        finished = journal.finish_operation(self.path, op["operation_id"],
            "result_received", "summary secret-safe", ["ref-1"])
        self.assertEqual(finished["state"], "completed")
        self.assertEqual(finished["outcome"], "result_received")
        self.assertEqual(finished["result_summary_sha"], hashlib.sha256(
            b"summary secret-safe").hexdigest())
        self.assertEqual(json.loads(finished["evidence_refs"]), ["ref-1"])
        self.assertIsNotNone(finished["finished_at"])
        with self.assertRaises(ValueError):
            journal.finish_operation(self.path, op["operation_id"], reason="late")
        with self.assertRaises(ValueError):
            self.op()
        successor = {"operation_id": "op-next", "slot_id": op["slot_id"],
                     "task_ref": "T", "work_item_id": "W", "machine_id": "m",
                     "local_id": "local-next", "request_fingerprint": "sha"}
        retry, created = journal.start_operation(self.path, successor, op["operation_id"])
        self.assertTrue(created)
        self.assertEqual(retry["attempt_no"], 2)
        cancelled = journal.finish_operation(self.path, retry["operation_id"], reason="stop")
        self.assertEqual(cancelled["state"], "cancelled")
        self.assertIn("原生会话可能仍在运行", cancelled["last_error"])
        with self.assertRaises(ValueError):
            journal.finish_operation(self.path, retry["operation_id"], reason="again")

    def test_migrates_old_columns(self):
        with sqlite3.connect(self.path) as conn:
            conn.execute("""CREATE TABLE held_inputs (id INTEGER PRIMARY KEY,
                session_id TEXT, task_ref TEXT, work_item_id TEXT, received_at REAL,
                hook_event TEXT, prompt_sha256 TEXT, prompt_text TEXT, control_seq INTEGER)""")
            conn.execute("""CREATE TABLE operations (operation_id TEXT PRIMARY KEY,
                slot_id TEXT, task_ref TEXT, work_item_id TEXT, attempt_no INTEGER,
                parent_operation_id TEXT, state TEXT, request_fingerprint TEXT,
                machine_id TEXT, hapi_session_id TEXT, native_session_id TEXT,
                local_id TEXT, hapi_url TEXT, last_error TEXT, created_at REAL,
                updated_at REAL)""")
        with journal.connect(self.path, write=True) as conn:
            op_cols = {row[1] for row in conn.execute("PRAGMA table_info(operations)")}
            input_cols = {row[1] for row in conn.execute("PRAGMA table_info(held_inputs)")}
        self.assertTrue({"outcome", "result_summary_sha", "evidence_refs", "finished_at"} <= op_cols)
        self.assertTrue({"delivered_at", "delivery_ref"} <= input_cols)

    def test_message_marker_sequence_retry_and_verify(self):
        sent = []
        def sender(_repo, _issue, body):
            sent.append(body)
            return len(sent) + 100
        first = message.send(self.path, "a/b", 7, "router", "brief", "hello", sender=sender)
        self.assertEqual(first["seq"], 1)
        self.assertRegex(sent[0], r"\n\n<!-- cocodb:v1 role=router kind=brief op=- seq=1 ts=\d+ sig=[0-9a-f]{64} -->$")
        self.assertEqual(message.verify(sent[0]), {"valid": True, "role": "router",
            "kind": "brief", "op": "-", "seq": 1})
        self.assertFalse(message.verify(sent[0].replace("hello", "changed"))["valid"])
        self.assertFalse(message.verify("hello")["valid"])
        old = self.key.read_bytes()
        self.key.write_bytes(b"z" * 32)
        self.assertFalse(message.verify(sent[0])["valid"])
        self.key.write_bytes(old)
        repeated = message.send(self.path, "a/b", 7, "router", "brief", "hello", sender=sender)
        self.assertEqual(repeated["seq"], 1)
        self.assertEqual(len(sent), 1)
        second = message.send(self.path, "a/b", 7, "worker", "discussion", "next", sender=sender)
        self.assertEqual(second["seq"], 2)
        self.assertEqual(len(sent), 2)

    def test_resign_preserves_marker_fields_and_rejects_bad_original(self):
        original = message.sign("旧正文", "owner", "brief", "work-item:p3", 4, 123,
                                message.read_key())
        calls = []
        def runner(command, **kwargs):
            calls.append((command, kwargs))
            if "--method" not in command:
                return mock.Mock(returncode=0, stdout=json.dumps({"body": original}))
            payload = json.loads(kwargs["input"])
            self.assertEqual(payload.get("title"), "新标题")
            self.assertTrue(message.verify(payload["body"])["valid"])
            self.assertIn("ts=123", payload["body"])
            return mock.Mock(returncode=0, stdout=json.dumps({"id": 18}))
        result = message.resign("a/b", "新正文", issue=7, title="新标题", runner=runner)
        self.assertEqual(result["signature"], message.verify(original))
        self.assertEqual(calls[1][0][2:5], ["repos/a/b/issues/7", "--method", "PATCH"])
        with mock.patch("bridge.issue_tree.api", return_value={"body": "未签名"}) as api:
            with self.assertRaisesRegex(ValueError, "valid signature"):
                message.resign("a/b", "新正文", comment_id=18)
            api.assert_called_once()
        tampered = original.replace("旧正文", "被篡改")
        with mock.patch("bridge.issue_tree.api", return_value={"body": tampered}) as api:
            with self.assertRaisesRegex(ValueError, "valid signature"):
                message.resign("a/b", "新正文", comment_id=18)
            api.assert_called_once()

    def test_resign_cli_comment_path(self):
        source = self.root / "new.md"
        source.write_text("更新后的评论", encoding="utf-8")
        original = message.sign("原评论", "worker", "discussion", "op-1", 2, 456,
                                message.read_key())
        calls = []
        def api(endpoint, method=None, payload=None, **_):
            calls.append((endpoint, method, payload))
            if method is None:
                return {"body": original, "issue_url": "https://api.github.com/repos/a/b/issues/7"}
            return {"id": 18}
        with mock.patch("bridge.issue_tree.api", side_effect=api):
            result = self.cli("resign", "--repo", "a/b", "--comment-id", 18, "--file", source)
        self.assertEqual(result["status"], "updated")
        self.assertEqual(calls[0][0], "repos/a/b/issues/comments/18")
        self.assertEqual(calls[1][1], "PATCH")
        self.assertEqual(calls[1][2].keys(), {"body"})
        self.assertEqual(result["signature"], message.verify(original))

    def test_result_project_values_and_skipped(self):
        values = {"operation_id": "op-project", "slot_id": hapi.slot_id("a/b#7", "issue:12"),
                  "task_ref": "a/b#7", "work_item_id": "issue:12", "machine_id": "m",
                  "local_id": "local-project", "request_fingerprint": "sha"}
        journal.start_operation(self.path, values)
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "", "COCODB_PROJECT_NUMBER": ""}):
            skipped = self.cli("result", "op-project", "--outcome", "result_received")
        self.assertEqual(skipped["project"], {"status": "skipped"})
        values["operation_id"] = "op-project-2"
        journal.start_operation(self.path, values, "op-project")
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "org", "COCODB_PROJECT_NUMBER": "3"}), \
             mock.patch("bridge.issue_tree.project_sync", side_effect=RuntimeError("offline")) as sync:
            result = self.cli("result", "op-project-2", "--outcome", "result_received")
        self.assertEqual(result["project"], {"status": "failed"})
        self.assertEqual(sync.call_args.kwargs["waiting_on"], "Owner")
        self.assertEqual(sync.call_args.kwargs["next_action"], "审阅成果")

    def test_message_unknown_reuses_sequence(self):
        def fail(*_):
            raise RuntimeError("secret-access-token")
        log = io.StringIO()
        with contextlib.redirect_stderr(log):
            unknown = message.send(self.path, "a/b", 4, "owner", "discussion", "body", sender=fail)
        self.assertEqual(unknown, {"status": "unknown", "seq": 1, "comment_id": None})
        sent = []
        with mock.patch("bridge.issue_tree.api", return_value=[]) as listing:
            retry = message.send(self.path, "a/b", 4, "owner", "discussion", "body",
                sender=lambda *args: sent.append(args[2]) or 45)
        listing.assert_called_once()
        self.assertEqual(retry["seq"], 1)
        self.assertEqual(len(sent), 1)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM messages_out").fetchone()[0], 1)
        raw = self.path.read_bytes().decode("latin1")
        self.assertNotIn("secret-access-token", raw)
        self.assertNotIn(self.key.read_bytes().decode("latin1"), raw)
        self.assertNotIn("secret-access-token", log.getvalue())
        self.assertNotIn(self.key.read_bytes().decode("latin1"), log.getvalue())

    def test_message_remote_success_before_local_confirmation(self):
        posted = []

        def killed_after_post(repo, issue, body):
            posted.append({"id": 45, "body": body})
            raise KeyboardInterrupt()

        with self.assertRaises(KeyboardInterrupt):
            message.send(self.path, "a/b", 4, "owner", "discussion", "body", sender=killed_after_post)
        with mock.patch("bridge.issue_tree.api", return_value=[posted]) as listing, \
             mock.patch("bridge.message.gh_send") as sender:
            result = message.send(self.path, "a/b", 4, "owner", "discussion", "body")
        listing.assert_called_once()
        sender.assert_not_called()
        self.assertEqual(result, {"status": "sent", "seq": 1, "comment_id": "45"})
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT comment_id FROM messages_out").fetchone()[0], "45")

    def test_message_failed_reconciliation_keeps_pending_without_post(self):
        message.send(self.path, "a/b", 4, "owner", "discussion", "body",
                     sender=lambda *_: (_ for _ in ()).throw(RuntimeError("offline")))
        with mock.patch("bridge.issue_tree.api", side_effect=RuntimeError("list failed")), \
             mock.patch("bridge.message.gh_send") as sender:
            result = message.send(self.path, "a/b", 4, "owner", "discussion", "body")
        sender.assert_not_called()
        self.assertEqual(result, {"status": "unknown", "seq": 1, "comment_id": None})
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT comment_id FROM messages_out").fetchone()[0])

    def test_gh_sender_uses_agent_command_and_sanitizes_failure(self):
        with mock.patch.dict(os.environ, {"COCODB_GH": "gh-test"}), \
             mock.patch("bridge.issue_tree.subprocess.run") as run:
            run.return_value.returncode = 0
            run.return_value.stdout = '{"id": 17}'
            self.assertEqual(message.gh_send("a/b", 5, "signed"), "17")
            self.assertEqual(run.call_args.args[0], ["gh-test", "api",
                "repos/a/b/issues/5/comments", "--method", "POST", "--input", "-"])
            self.assertEqual(json.loads(run.call_args.kwargs["input"]), {"body": "signed"})
            run.return_value.returncode = 1
            run.return_value.stderr = "secret-access-token"
            with self.assertRaisesRegex(RuntimeError, "GitHub comment send failed"):
                message.gh_send("a/b", 5, "signed")

    def test_human_command_parser(self):
        expected = {"action": "cancel-run", "target": "op-1"}
        self.assertEqual(message.parse_command("@COCODB-BOT /agent cancel-run op-1\nmore", "owner"), expected)
        self.assertEqual(message.parse_command("@cocoDB-bot /agent park", "owner"),
                         {"action": "park", "target": None})
        for action, target in (("continue", None), ("accept", None),
                               ("stop-ticket", "T-1")):
            suffix = "" if target is None else " " + target
            self.assertEqual(message.parse_command(
                f"@cocoDB-bot /agent {action}{suffix}", "owner"),
                {"action": action, "target": target})
        for body, author in [("> @cocoDB-bot /agent park", "owner"),
                             ("```\n@cocoDB-bot /agent park", "owner"),
                             ("`@cocoDB-bot /agent park`", "owner"),
                             ("@cocoDB-bot /agent PARK", "owner"),
                             ("@cocoDB-bot /agent park", "stranger")]:
            self.assertIsNone(message.parse_command(body, author))

    def held(self, prompt):
        journal.bind(self.path, "native", "T", "W", "managed", 0)
        journal.set_hold(self.path, "T", "W", True, 1, "park-event")
        with journal.connect(self.path, writable=True) as conn:
            binding, _ = journal.binding_and_hold(conn, "native")
            journal.record_input(conn, binding, "UserPromptSubmit", prompt, 1)
        journal.set_hold(self.path, "T", "W", False, 2, "continue-event")

    def test_continue_hapi_success_failure_and_repeat(self):
        self.held("original text")
        op = self.op()
        journal.update_operation(self.path, op["operation_id"], "running", hapi_session_id="h-1")
        class Sender:
            def __init__(self):
                self.calls = []
                self.fail = True
            def post(self, endpoint, body):
                self.calls.append((endpoint, body))
                if self.fail:
                    raise hapi.HapiError("timeout", unknown=True)
                return {"ok": True}
        sender = Sender()
        failed = handoff.deliver(self.path, "T", "W", "hapi", op["operation_id"], client=sender)
        self.assertEqual(failed["status"], "unknown")
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT delivered_at FROM held_inputs").fetchone()[0])
        sender.fail = False
        sent = handoff.deliver(self.path, "T", "W", "hapi", op["operation_id"], client=sender)
        self.assertEqual(sent["status"], "sent")
        self.assertEqual(sender.calls[0][1]["localId"], sender.calls[1][1]["localId"])
        self.assertIn("original text", sender.calls[1][1]["text"])
        self.assertIn("来源：`UserPromptSubmit`", sender.calls[1][1]["text"])
        self.assertEqual(handoff.deliver(self.path, "T", "W", "hapi", op["operation_id"], client=sender)["status"], "nothing_to_deliver")
        self.assertEqual(len(sender.calls), 2)
        with journal.connect(self.path) as conn:
            self.assertIsNotNone(conn.execute("SELECT delivered_at FROM held_inputs").fetchone()[0])

    def test_continue_issue_only_pending_and_truncation(self):
        self.held("x" * 2100)
        bodies = []
        failed = handoff.deliver(self.path, "T", "W", "issue", repo="a/b", issue=8,
            sender=lambda *_: (_ for _ in ()).throw(RuntimeError("send failed")))
        self.assertEqual(failed["status"], "unknown")
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT delivered_at FROM held_inputs").fetchone()[0])
        with mock.patch("bridge.issue_tree.api", return_value=[]):
            result = handoff.deliver(self.path, "T", "W", "issue", repo="a/b", issue=8,
                sender=lambda _, __, body: bodies.append(body) or 99)
        self.assertEqual(result["status"], "sent")
        self.assertIn("内容已截断，`sha256=", bodies[0])
        self.assertEqual(handoff.deliver(self.path, "T", "W", "issue", repo="a/b", issue=8,
            sender=lambda *_: self.fail("duplicate send"))["status"], "nothing_to_deliver")
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT delivery_ref FROM held_inputs").fetchone()[0], "issue:a/b#8:99")
        journal.set_hold(self.path, "T", "W", True, 3, "park-again")
        with journal.connect(self.path, writable=True) as conn:
            binding, _ = journal.binding_and_hold(conn, "native")
            journal.record_input(conn, binding, "UserPromptSubmit", "only new", 3)
        journal.set_hold(self.path, "T", "W", False, 4, "continue-again")
        next_bodies = []
        handoff.deliver(self.path, "T", "W", "issue", repo="a/b", issue=8,
            sender=lambda _, __, body: next_bodies.append(body) or 100)
        self.assertIn("only new", next_bodies[0])
        self.assertNotIn("内容已截断，`sha256=", next_bodies[0])


if __name__ == "__main__":
    unittest.main()
