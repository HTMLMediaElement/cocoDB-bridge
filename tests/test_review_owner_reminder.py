import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock


from bridge import journal, message, poll, review


def plan(path, pr=5, task_ref="a/b#7", state="planned", operation_id=None,
         head="c0ffee", reviewer="sol61", kind="other"):
    """A review plan as `review prepare` leaves it; no snapshot or dispatch yet."""
    with journal.connect(path, write=True) as conn:
        conn.execute("INSERT OR REPLACE INTO reviews (repo,pr,task_ref,work_item_id,state,round,blocked,"
                     "operation_id,reviewer,family,reviewed_head,agent,created_at,updated_at) "
                     "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                     ("a/b", pr, task_ref, f"review:{pr}:r1:x", state, 1, 0, operation_id,
                      reviewer, kind, head, "dsh", 1, 1))


class ReviewReminderTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.db"
        env = mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": str(Path(self.temp.name) / "key")})
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        journal.connect(self.path, write=True).close()
        self.sent = []
        self.heads = {5: "c0ffee"}
        self.pulls = {}

    def runner(self, command, **kwargs):
        if "--method" in command:
            self.sent.append(json.loads(kwargs["input"])["body"])
            return mock.Mock(returncode=0, stdout=json.dumps({"id": 100 + len(self.sent)}))
        endpoint = command[2]
        if "/pulls/" in endpoint:
            number = int(endpoint.rsplit("/", 1)[1])
            sha = self.pulls.get(number, self.heads.get(number))
            if sha is None:
                return mock.Mock(returncode=0, stdout=json.dumps({"state": "closed"}))
            return mock.Mock(returncode=0, stdout=json.dumps(
                {"state": "open", "merged": False, "head": {"sha": sha}}))
        number = int(endpoint.split("/")[4])
        return mock.Mock(returncode=0, stdout=json.dumps([]))

    def remind(self, issue=7):
        return poll.owner_review_reminder(self.path, "a/b", issue, runner=self.runner)

    def test_a_planned_pr_asks_the_owner_to_start_its_review(self):
        plan(self.path)
        result = self.remind()
        self.assertEqual(result["status"], "sent")
        self.assertEqual(len(self.sent), 1)
        self.assertIn("PR #5", self.sent[0])
        self.assertIn("sol61", self.sent[0])
        self.assertIn("审阅由 Owner 发起", self.sent[0])

    def test_the_same_plan_is_remembered_and_not_repeated(self):
        plan(self.path)
        self.remind()
        self.assertEqual(self.remind()["status"], "already")
        self.assertEqual(len(self.sent), 1)

    def test_a_dispatched_review_is_the_workers_job_and_is_not_reminded(self):
        plan(self.path, state="dispatched", operation_id="op-1")
        self.assertEqual(self.remind()["status"], "skipped")
        self.assertEqual(self.sent, [])

    def test_a_moved_head_asks_for_a_fresh_prepare(self):
        plan(self.path)
        self.pulls[5] = "beef99"
        self.remind()
        self.assertIn("审阅快照已过期", self.sent[0])
        self.assertIn("beef99", self.sent[0])

    def test_a_closed_or_merged_pr_asks_for_nothing(self):
        plan(self.path)
        self.pulls[5] = None
        self.assertEqual(self.remind()["status"], "skipped")
        self.assertEqual(self.sent, [])

    def test_another_issues_plan_is_left_to_its_owner(self):
        plan(self.path, task_ref="a/b#9")
        self.assertEqual(self.remind(7)["status"], "skipped")
        self.assertEqual(self.remind(9)["status"], "sent")
        self.assertEqual(len(self.sent), 1)

    def test_a_failed_dispatch_is_reminded_again(self):
        plan(self.path, state="dispatch_failed")
        self.remind()
        self.assertIn("尚未派出审阅会话", self.sent[0])

    def test_the_reminder_reports_the_reviewer_the_plan_chose_without_choosing_one(self):
        plan(self.path, reviewer="deepseek", kind="openai")
        self.remind()
        self.assertIn("DeepSeek V4.1 Flash", self.sent[0])
        self.assertIn("不会替你选定审阅者", self.sent[0])

    def test_an_unreadable_pr_fails_alone_without_a_message(self):
        plan(self.path)
        def broken(command, **kwargs):
            raise RuntimeError("GitHub unavailable")
        self.assertEqual(poll.owner_review_reminder(self.path, "a/b", 7, runner=broken)["status"], "skipped")
        self.assertEqual(self.sent, [])

    def test_a_sweep_keeps_going_when_one_reminder_raises(self):
        plan(self.path)
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO work_items (task_ref,work_item_id,logical_key,issue_number,title,created_at) "
                         "VALUES ('a/b#7','issue:7','k',7,'k',1)")
        with mock.patch.object(poll, "owner_review_reminder", side_effect=RuntimeError("boom")):
            result = poll.sweep(self.path, runner=self.runner)
        self.assertEqual(self.sent, [])
        self.assertEqual(result[0]["review"], {"status": "failed", "reason": "boom"})

    def test_a_sweep_finds_an_issue_that_only_has_a_review_plan(self):
        plan(self.path)
        with mock.patch.object(poll, "poll_commands", return_value=[]):
            poll.sweep(self.path, runner=self.runner)
        self.assertEqual(len(self.sent), 1)

    def test_reviewer_labels_come_from_the_shared_table(self):
        for key in ("deepseek", "sol61"):
            self.assertIn(key, review.REVIEWERS)
