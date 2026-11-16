import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bridge import journal, poll, message


class PollCommandsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.db"
        self.hold_file = self.root / "hold.json"
        self.key = self.root / "key"
        env = mock.patch.dict(os.environ, {
            "COCODB_HMAC_KEY_FILE": str(self.key), "COCODB_HUMAN": "owner"})
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        self.comments = []
        self.sent = []

    def comment(self, ident, body, login="owner", edited=False, kind="User"):
        self.comments.append({"id": ident, "body": body,
            "user": {"login": login, "type": kind},
            "created_at": "time", "updated_at": "later" if edited else "time"})

    def runner(self, command, **kwargs):
        if "--method" in command:
            self.sent.append(json.loads(kwargs["input"])["body"])
            body = {"id": 100 + len(self.sent)}
        else:
            body = [self.comments[:2], self.comments[2:]]
        return mock.Mock(returncode=0, stdout=json.dumps(body))

    def poll(self, **kwargs):
        return poll.poll_commands(self.path, "a/b", 7, "T", "W",
                                  self.hold_file, runner=self.runner, **kwargs)

    def hold(self):
        with journal.connect(self.path) as conn:
            return dict(conn.execute("SELECT * FROM holds").fetchone())

    def test_park_receipt_sa_file_and_repeat(self):
        self.hold_file.write_text(json.dumps({"held_tickets": ["legacy-ticket"],
                                             "held_threads": ["other/repo#9", "A/B#7"]}))
        self.comment(4, "SA outbox <!-- dsh-superagent:outbox-1 -->", login="bot")
        self.comment(5, "@cocoDB-bot /agent park")
        with mock.patch("bridge.poll.os.replace", wraps=os.replace) as replace:
            result = self.poll()
        self.assertEqual(result[-1]["status"], "applied")
        self.assertEqual(self.hold()["control_seq"], 1)
        self.assertEqual(self.hold()["source_event_id"], "gh-comment:5")
        self.assertEqual(json.loads(self.hold_file.read_text()),
                         {"held_tickets": ["legacy-ticket"], "held_threads": ["a/b#7", "other/repo#9"]})
        self.assertEqual(result[-1]["sa_thread"], "a/b#7")
        self.assertNotIn("warning", result[-1])
        self.assertIn("任务线程：`a/b#7`", self.sent[0])
        self.assertEqual(replace.call_count, 1)
        self.assertNotEqual(str(replace.call_args.args[0]), str(self.hold_file))
        self.assertTrue(message.verify(self.sent[0])["valid"])
        self.assertIn("当前轮次继续运行", self.sent[0])
        self.assertEqual(self.poll(), [])
        self.assertEqual(len(self.sent), 1)

    def test_ignore_auth_quote_edit_and_other_commands(self):
        self.comment(1, "@cocoDB-bot /agent park", login="stranger")
        self.comment(2, "> @cocoDB-bot /agent park")
        self.comment(3, "@cocoDB-bot /agent park", edited=True)
        self.comment(4, "@cocoDB-bot /agent accept")
        result = self.poll()
        self.assertEqual([entry["status"] for entry in result],
                         ["ignored", "ignored", "edited comment ignored", "not implemented in W3-a"])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT comment_id FROM command_cursors").fetchone()[0], 4)
            self.assertIsNone(conn.execute("SELECT * FROM holds").fetchone())

    def test_continue_handoff_and_monotonic_sequence(self):
        self.hold_file.write_text(json.dumps({"held_tickets": ["legacy-ticket"],
                                             "held_threads": ["other/repo#9"]}))
        self.comment(2, "@cocoDB-bot /agent park")
        self.poll()
        state = json.loads(self.hold_file.read_text())
        self.assertEqual(state["held_threads"], ["a/b#7", "other/repo#9"])
        state["held_threads"][0] = "A/B#7"
        self.hold_file.write_text(json.dumps(state))
        self.comment(3, "@cocoDB-bot /agent continue")
        with mock.patch("bridge.poll.handoff.deliver", return_value={"status": "sent"}) as deliver:
            result = self.poll(channel="issue", operation_id="op-1")
        self.assertEqual(result[0]["control_seq"], 2)
        self.assertEqual(result[0]["handoff"]["status"], "sent")
        self.assertEqual(self.hold()["held"], 0)
        self.assertEqual(json.loads(self.hold_file.read_text()),
                         {"held_tickets": ["legacy-ticket"], "held_threads": ["other/repo#9"]})
        self.assertIn("任务线程：`a/b#7`", self.sent[-1])
        deliver.assert_called_once()

    def test_park_continue_project_values_and_failure_does_not_block(self):
        self.comment(1, "@cocoDB-bot /agent park")
        self.comment(2, "@cocoDB-bot /agent continue")
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "org",
                                        "COCODB_PROJECT_NUMBER": "3",
                                        "COCODB_PROJECT_PAUSED_OPTION": "已暂停"}), \
             mock.patch("bridge.issue_tree.project_sync", side_effect=RuntimeError("offline")) as sync:
            events = self.poll()
        self.assertEqual([entry["project"] for entry in events],
                         [{"status": "failed"}, {"status": "failed"}])
        self.assertEqual([call.kwargs["status"] for call in sync.call_args_list],
                         ["Paused", "In Progress", "In Progress"])
        self.assertEqual([call.kwargs["waiting_on"] for call in sync.call_args_list],
                         ["人类", "Owner", "Owner"])
        self.assertEqual([entry["status"] for entry in events], ["applied", "applied"])

    def test_empty_poll_adds_parent_to_project(self):
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "org", "COCODB_PROJECT_NUMBER": "3"}), \
             mock.patch("bridge.issue_tree.project_sync", return_value={"status": "synced"}) as sync:
            self.assertEqual(self.poll(), [])
        self.assertEqual(sync.call_args.args[3:5], ("a/b", 7))

    def test_marker_free_thread_and_receipt_unknown_keep_hold(self):
        self.comment(1, "@cocoDB-bot /agent park")
        def failure(command, **kwargs):
            if "--method" in command:
                return mock.Mock(returncode=1, stdout="")
            return self.runner(command, **kwargs)
        result = poll.poll_commands(self.path, "a/b", 7, "T", "W",
                                    self.hold_file, runner=failure)
        self.assertNotIn("warning", result[0])
        self.assertEqual(json.loads(self.hold_file.read_text()), {"held_threads": ["a/b#7"]})
        self.assertEqual(result[0]["receipt"], "unknown")
        self.assertEqual(self.hold()["held"], 1)
        self.assertEqual(self.poll(), [])

    def test_applied_source_skips_after_cursor_write_failure(self):
        self.comment(1, "@cocoDB-bot /agent park")
        self.poll()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("DELETE FROM command_cursors")
        result = self.poll()
        self.assertEqual(result[0]["status"], "duplicate")
        self.assertEqual(self.hold()["control_seq"], 1)
        self.assertEqual(len(self.sent), 1)

    # --- Issue #24: interruption after the hold took effect -----------------
    def interrupted(self, target, exc=RuntimeError("killed")):
        self.comment(1, "@cocoDB-bot /agent park")
        with mock.patch(target, side_effect=exc), self.assertRaises(BaseException):
            self.poll()
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM command_cursors").fetchone())

    def assert_single_park_receipt(self, result):
        self.assertEqual(result[0]["control_seq"], 1)
        self.assertEqual(self.hold()["control_seq"], 1)
        self.assertEqual(self.hold()["source_event_id"], "gh-comment:1")
        self.assertEqual(json.loads(self.hold_file.read_text()), {"held_threads": ["a/b#7"]})
        self.assertEqual(len(self.sent), 1)
        self.assertIn("控制序号：`1`；来源评论：`1`", self.sent[0])
        self.assertTrue(message.verify(self.sent[0])["valid"])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM messages_out").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT comment_id FROM command_cursors").fetchone()[0], 1)
        self.assertEqual(self.poll(), [])
        self.assertEqual(len(self.sent), 1)

    def test_interrupt_before_hold_reapplies(self):
        self.interrupted("bridge.poll.journal.set_hold")
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM holds").fetchone())
        result = self.poll()
        self.assertEqual(result[0]["status"], "applied")
        self.assert_single_park_receipt(result)

    def test_interrupt_after_hold_before_sa_file_resumes(self):
        self.interrupted("bridge.poll.update_sa_hold")
        self.assertEqual(self.hold()["held"], 1)
        self.assertFalse(self.hold_file.exists())
        self.assertEqual(self.sent, [])
        result = self.poll()
        self.assertEqual(result[0]["status"], "resumed")
        self.assertEqual(result[0]["receipt"], "sent")
        self.assert_single_park_receipt(result)

    def test_interrupt_after_sa_file_before_receipt_resumes(self):
        self.interrupted("bridge.poll.message.send")
        self.assertEqual(json.loads(self.hold_file.read_text()), {"held_threads": ["a/b#7"]})
        self.assertEqual(self.sent, [])
        result = self.poll()
        self.assertEqual(result[0]["status"], "resumed")
        self.assert_single_park_receipt(result)

    def test_killed_during_receipt_send_reuses_message_seq(self):
        self.interrupted("bridge.message.gh_send", KeyboardInterrupt())
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT comment_id FROM messages_out").fetchone()[0])
        result = self.poll()
        self.assertEqual(result[0]["status"], "resumed")
        self.assert_single_park_receipt(result)

    def test_continue_interrupted_before_sa_file_resumes_handoff(self):
        self.comment(1, "@cocoDB-bot /agent park")
        self.poll()
        self.comment(2, "@cocoDB-bot /agent continue")
        with mock.patch("bridge.poll.update_sa_hold", side_effect=RuntimeError("killed")), \
             self.assertRaises(RuntimeError):
            self.poll(channel="issue", operation_id="op-1")
        self.assertEqual(self.hold()["held"], 0)
        self.assertEqual(json.loads(self.hold_file.read_text()), {"held_threads": ["a/b#7"]})
        with mock.patch("bridge.poll.handoff.deliver", return_value={"status": "sent"}) as deliver:
            result = self.poll(channel="issue", operation_id="op-1")
        self.assertEqual(result[0]["status"], "resumed")
        self.assertEqual(result[0]["control_seq"], 2)
        self.assertEqual(self.hold()["control_seq"], 2)
        self.assertEqual(json.loads(self.hold_file.read_text()), {"held_threads": []})
        deliver.assert_called_once()
        self.assertEqual(len(self.sent), 2)
        self.assertIn("已执行 `continue`；控制序号：`2`", self.sent[-1])

    def test_superseded_source_is_not_resumed(self):
        self.comment(1, "@cocoDB-bot /agent park")
        self.comment(2, "@cocoDB-bot /agent continue")
        self.poll()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("DELETE FROM command_cursors")
        self.hold_file.write_text(json.dumps({"held_threads": []}))
        result = self.poll()
        self.assertEqual([entry["status"] for entry in result], ["duplicate", "duplicate"])
        self.assertEqual(json.loads(self.hold_file.read_text()), {"held_threads": []})
        self.assertEqual(len(self.sent), 2)
