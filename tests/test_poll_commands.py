import fcntl
import json
import multiprocessing
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bridge import journal, poll, message


def hold_writer(file, thread, read_started, release, lock_started=None):
    original_read, original_flock = Path.read_text, fcntl.flock

    def read(target, *args, **kwargs):
        value = original_read(target, *args, **kwargs)
        read_started.set()
        if release is not None and not release.wait(10):
            raise RuntimeError("hold writer release timed out")
        return value

    def flock(fd, operation):
        if lock_started is not None:
            lock_started.set()
        return original_flock(fd, operation)

    with mock.patch("bridge.poll.Path.read_text", read), \
         mock.patch("bridge.poll.fcntl.flock", flock):
        poll.update_sa_hold(file, thread, True)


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

    def test_hold_file_serializes_interleaved_processes(self):
        self.hold_file.write_text(json.dumps({"held_tickets": ["legacy"], "held_threads": []}))
        ctx = multiprocessing.get_context("spawn")
        first_read, second_read, release, second_lock = [ctx.Event() for _ in range(4)]
        first = ctx.Process(target=hold_writer,
                            args=(self.hold_file, "a/b#7", first_read, release))
        second = ctx.Process(target=hold_writer,
                             args=(self.hold_file, "a/b#8", second_read, None, second_lock))
        first.start()
        try:
            self.assertTrue(first_read.wait(10))
            second.start()
            self.assertTrue(second_lock.wait(10))
            self.assertFalse(second_read.wait(0.2), "second writer read stale state without the lock")
        finally:
            release.set()
            for process in (first, second):
                if process.pid is not None:
                    process.join(10)
                    if process.is_alive():
                        process.terminate()
                        process.join(10)
        self.assertEqual((first.exitcode, second.exitcode), (0, 0))
        self.assertEqual(json.loads(self.hold_file.read_text()),
                         {"held_tickets": ["legacy"], "held_threads": ["a/b#7", "a/b#8"]})
        self.assertTrue(Path(str(self.hold_file) + ".lock").exists())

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

    def test_parent_control_includes_owner_slot_and_resumes_it(self):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO owner_slots
                (task_ref,owner_epoch,current_operation_id,status,updated_at)
                VALUES ('a/b#7',1,'owner-op','ready',1)""")
        self.comment(5, "@cocoDB-bot /agent park")
        parked = self.poll()
        self.assertIn("owner", parked[-1]["work_items"])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT held FROM holds WHERE task_ref='a/b#7' AND work_item_id='owner'").fetchone()[0], 1)
        self.comment(6, "@cocoDB-bot /agent continue")
        with mock.patch("bridge.poll.owner.resume", return_value={"status": "delivered", "receipts": []}) as resume:
            resumed = self.poll()
        self.assertEqual(resumed[-1]["owner_resume"]["status"], "delivered")
        resume.assert_called_once_with(self.path, "a/b#7")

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
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM command_cursors").fetchone())
        with mock.patch("bridge.poll.update_sa_hold", side_effect=PermissionError("read only")) as update:
            recovered = self.poll()
        update.assert_not_called()
        self.assertEqual(recovered[0]["status"], "resumed")
        self.assertEqual(recovered[0]["receipt"], "sent")
        self.assertEqual(self.hold()["control_seq"], 1)
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.poll(), [])

    def test_applied_source_skips_after_cursor_write_failure(self):
        self.comment(1, "@cocoDB-bot /agent park")
        self.poll()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("DELETE FROM command_cursors")
        with mock.patch("bridge.poll.update_sa_hold", side_effect=PermissionError("read only")) as update, \
             mock.patch("bridge.poll.handoff.deliver") as deliver:
            result = self.poll(channel="issue")
        update.assert_not_called()
        deliver.assert_not_called()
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

    def assert_single_park_receipt(self, result, cursor=1):
        self.assertEqual(result[0]["control_seq"], 1)
        self.assertEqual(self.hold()["control_seq"], 1)
        self.assertEqual(self.hold()["source_event_id"], "gh-comment:1")
        self.assertEqual(json.loads(self.hold_file.read_text()), {"held_threads": ["a/b#7"]})
        self.assertEqual(len(self.sent), 1)
        self.assertIn("控制序号：`1`；来源评论：`1`", self.sent[0])
        self.assertTrue(message.verify(self.sent[0])["valid"])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM messages_out").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT comment_id FROM command_cursors").fetchone()[0], cursor)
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
        with mock.patch("bridge.poll.update_sa_hold", side_effect=PermissionError("read only")) as update:
            result = self.poll()
        update.assert_not_called()
        self.assertEqual(result[0]["status"], "resumed")
        self.assert_single_park_receipt(result)

    def test_killed_during_receipt_send_reuses_message_seq(self):
        self.interrupted("bridge.message.gh_send", KeyboardInterrupt())
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT comment_id FROM messages_out").fetchone()[0])
        result = self.poll()
        self.assertEqual(result[0]["status"], "resumed")
        self.assert_single_park_receipt(result)

    def test_remote_receipt_success_before_local_confirmation_reconciles(self):
        self.comment(1, "@cocoDB-bot /agent park")

        def sent_then_killed(repo, issue, body, **kwargs):
            self.sent.append(body)
            self.comment(101, body, login="bot", kind="Bot")
            raise KeyboardInterrupt()

        with mock.patch("bridge.message.gh_send", side_effect=sent_then_killed), \
             self.assertRaises(KeyboardInterrupt):
            self.poll()
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT comment_id FROM messages_out").fetchone()[0])
        with mock.patch("bridge.poll.update_sa_hold", side_effect=PermissionError("read only")) as update, \
             mock.patch("bridge.message.gh_send", side_effect=AssertionError("duplicate POST")) as send:
            result = self.poll()
        update.assert_not_called()
        send.assert_not_called()
        self.assertEqual(result[0]["receipt"], "sent")
        self.assert_single_park_receipt(result, cursor=101)

    def test_unknown_receipt_does_not_skip_later_commands(self):
        self.comment(1, "@cocoDB-bot /agent park")
        self.comment(2, "@cocoDB-bot /agent continue")
        with mock.patch("bridge.message.gh_send", side_effect=RuntimeError("offline")):
            result = self.poll()
        self.assertEqual(len(result), 1)
        self.assertEqual(self.hold()["held"], 1)
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM command_cursors").fetchone())
        result = self.poll()
        self.assertEqual([event["status"] for event in result], ["resumed", "applied"])
        self.assertEqual(self.hold()["control_seq"], 2)

    def test_continue_unknown_handoff_retries_only_unfinished_step(self):
        self.comment(1, "@cocoDB-bot /agent continue")
        with mock.patch("bridge.poll.handoff.deliver", return_value={"status": "unknown"}):
            result = self.poll(channel="issue")
        self.assertEqual(result[0]["receipt"], "unknown")
        self.assertEqual(self.sent, [])
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT * FROM command_cursors").fetchone())
        with mock.patch("bridge.poll.update_sa_hold", side_effect=PermissionError("read only")) as update, \
             mock.patch("bridge.poll.handoff.deliver", return_value={"status": "sent"}) as deliver:
            result = self.poll(channel="issue")
        update.assert_not_called()
        deliver.assert_called_once()
        self.assertEqual(result[0]["receipt"], "sent")
        self.assertEqual(self.hold()["control_seq"], 1)

    def test_continue_completed_steps_are_skipped_when_receipt_missing(self):
        self.comment(1, "@cocoDB-bot /agent continue")
        with mock.patch("bridge.poll.handoff.deliver", return_value={"status": "sent"}) as first, \
             mock.patch("bridge.poll.message.send", side_effect=KeyboardInterrupt()), \
             self.assertRaises(KeyboardInterrupt):
            self.poll(channel="issue")
        first.assert_called_once()
        with mock.patch("bridge.poll.update_sa_hold", side_effect=PermissionError("read only")) as update, \
             mock.patch("bridge.poll.handoff.deliver", side_effect=AssertionError("repeated handoff")) as deliver:
            result = self.poll(channel="issue")
        update.assert_not_called()
        deliver.assert_not_called()
        self.assertEqual(result[0]["receipt"], "sent")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("DELETE FROM command_cursors")
        with mock.patch("bridge.poll.update_sa_hold") as update, \
             mock.patch("bridge.poll.handoff.deliver") as deliver:
            self.assertEqual(self.poll(channel="issue")[0]["status"], "duplicate")
        update.assert_not_called()
        deliver.assert_not_called()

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
