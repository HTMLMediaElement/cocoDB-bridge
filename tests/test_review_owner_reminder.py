import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import journal, message, poll, review

OPEN = "open"


def plan(path, pr=5, issue=7, state="planned", operation_id=None, head="c0ffee",
         reviewer="sol61", family="other"):
    """A review plan as `review prepare` leaves it, including the Issue its work belongs to."""
    with journal.connect(path, write=True) as conn:
        conn.execute("INSERT OR REPLACE INTO reviews (repo,pr,issue,task_ref,work_item_id,state,round,"
                     "blocked,operation_id,reviewer,family,reviewed_head,agent,created_at,updated_at) "
                     "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                     ("a/b", pr, issue, f"a/b#{pr}", f"review:{pr}:r1:x", state, 1, 0, operation_id,
                      reviewer, family, head, "dsh", 1, 1))


def operation(path, ident, state, error=None):
    """A dispatch operation in the state `review dispatch`/`review await` would leave it."""
    with journal.connect(path, write=True) as conn:
        conn.execute("INSERT OR REPLACE INTO operations (operation_id, slot_id, task_ref, work_item_id, "
                     "attempt_no, state, request_fingerprint, machine_id, local_id, last_error, "
                     "created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                     (ident, "slot-" + ident, "a/b#5", "review:5:r1:x", 1, state, "fp",
                      "machine", "cocodb-" + ident, error, 1, 1))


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
        self.comments = {}
        self.heads = {}

    def runner(self, command, **kwargs):
        if "--method" in command:
            body = json.loads(kwargs["input"])["body"]
            self.sent.append(body)
            return mock.Mock(returncode=0, stdout=json.dumps({"id": 100 + len(self.sent)}))
        endpoint = command[2]
        if endpoint.endswith("/comments"):
            return mock.Mock(returncode=0, stdout=json.dumps(self.comments.get(endpoint, [])))
        number = int(endpoint.rsplit("/", 1)[1])
        sha = self.heads.get(number, "c0ffee")
        if sha is None:
            return mock.Mock(returncode=0, stdout=json.dumps({"state": "closed", "merged": False}))
        return mock.Mock(returncode=0, stdout=json.dumps(
            {"state": OPEN, "merged": False, "head": {"sha": sha}}))

    def remind(self, issue=7):
        return poll.owner_review_reminder(self.path, "a/b", issue, runner=self.runner)

    def test_a_delivered_pr_asks_the_owner_to_dispatch_its_review(self):
        plan(self.path)
        self.assertEqual(self.remind()["status"], "sent")
        self.assertIn("PR #5", self.sent[0])
        self.assertIn("sol61", self.sent[0])
        self.assertIn("审阅由 Owner 发起", self.sent[0])
        self.assertIn("review dispatch", self.sent[0])

    def test_the_same_state_is_not_announced_twice(self):
        plan(self.path)
        self.remind()
        self.assertEqual(self.remind()["status"], "already")
        self.assertEqual(len(self.sent), 1)

    def test_the_reminder_goes_to_the_issue_the_work_belongs_to_not_the_pr(self):
        plan(self.path, pr=5, issue=60)
        self.assertEqual(self.remind(7)["status"], "skipped")
        self.assertEqual(self.sent, [])
        self.assertEqual(self.remind(60)["status"], "sent")
        self.assertEqual(len(self.sent), 1)

    def test_a_running_review_asks_nothing(self):
        plan(self.path, state="dispatched", operation_id="op-live")
        operation(self.path, "op-live", "running")
        self.assertEqual(self.remind()["status"], "skipped")
        self.assertEqual(self.sent, [])

    def test_a_dispatch_that_died_asks_for_a_fresh_prepare(self):
        plan(self.path, state="dispatch_failed", operation_id="op-dead")
        operation(self.path, "op-dead", "spawn_failed", "HTTP 404 at /api/machines/x/spawn")
        self.remind()
        self.assertIn("没有产出结论", self.sent[0])
        self.assertIn("review retry", self.sent[0])

    def test_a_failed_dispatch_without_its_operation_also_asks_for_recovery(self):
        plan(self.path, state="dispatch_failed", operation_id="op-missing")
        self.remind()
        self.assertIn("review retry", self.sent[0])

    def test_a_moved_head_asks_for_a_fresh_prepare(self):
        plan(self.path)
        self.heads[5] = "beef99"
        self.remind()
        self.assertIn("审阅快照已过期", self.sent[0])
        self.assertIn("beef99", self.sent[0])

    def test_a_finished_verdict_is_the_authors_turn_and_asks_nothing(self):
        for state in ("changes_requested", "approved", "blocked", "needs_review"):
            plan(self.path, state=state, operation_id="op-done")
            operation(self.path, "op-done", "completed")
            self.assertEqual(self.remind()["status"], "skipped", state)
        self.assertEqual(self.sent, [])

    def test_a_closed_or_merged_pr_asks_for_nothing(self):
        plan(self.path)
        self.heads[5] = None
        self.assertEqual(self.remind()["status"], "skipped")
        self.assertEqual(self.sent, [])

    def test_an_unreadable_pr_fails_alone_without_a_message(self):
        plan(self.path)
        def broken(command, **kwargs):
            raise RuntimeError("GitHub unavailable")
        self.assertEqual(poll.owner_review_reminder(self.path, "a/b", 7, runner=broken)["status"], "skipped")
        self.assertEqual(self.sent, [])

    def test_an_unconfirmed_reminder_is_recovered_before_a_new_one_is_composed(self):
        plan(self.path)
        fails = mock.Mock(side_effect=RuntimeError("uncertain delivery"))
        self.assertEqual(message.send(self.path, "a/b", 7, "owner", "discussion", "旧提醒",
                                      op="review-owner", sender=fails)["status"], "unknown")
        # The state moves on, so a newly composed text would differ from the pending one.
        self.heads[5] = "beef99"
        self.remind()
        # The pending body was retried with its own text, then the current state was announced.
        self.assertEqual(len(self.sent), 2)
        self.assertIn("旧提醒", self.sent[0])
        self.assertIn("审阅快照已过期", self.sent[1])
        self.assertEqual(self.remind()["status"], "already")

    def test_a_recovered_reminder_does_not_block_other_owner_messages(self):
        plan(self.path)
        failed = message.send(self.path, "a/b", 7, "owner", "discussion", "旧提醒", op="review-owner",
                              sender=mock.Mock(side_effect=RuntimeError("uncertain delivery")))
        self.assertEqual(failed["status"], "unknown")
        self.heads[5] = "beef99"
        self.remind()
        receipt = message.send(self.path, "a/b", 7, "owner", "brief", "简报",
                               sender=mock.Mock(return_value="999"))
        self.assertEqual(receipt["status"], "sent")

    def test_a_verdict_that_is_not_published_yet_asks_for_apply(self):
        plan(self.path, state="reviewed", operation_id="op-done")
        operation(self.path, "op-done", "completed")
        self.remind()
        self.assertIn("尚未发布", self.sent[0])
        self.assertIn("review apply", self.sent[0])

    def test_a_finished_session_without_a_review_asks_for_a_command_that_rebuilds_it(self):
        plan(self.path, state="dispatched", operation_id="op-done")
        operation(self.path, "op-done", "completed")
        self.remind()
        self.assertIn("review retry", self.sent[0])
        # That command is the one that actually clears the ended dispatch for a new plan.
        review.retry(self.path, "a/b", 5)
        self.assertIsNone(review.record(self.path, "a/b", 5)["operation_id"])

    def test_reviewer_labels_come_from_the_shared_table(self):
        for key in ("deepseek", "sol61"):
            self.assertIn(key, review.REVIEWERS)
        plan(self.path, reviewer="deepseek", family="openai")
        self.remind()
        self.assertIn("DeepSeek V4.1 Flash", self.sent[0])

    def test_the_reminder_never_picks_the_reviewer_itself(self):
        plan(self.path, reviewer="deepseek", family="openai")
        self.remind()
        self.assertIn("不会替你选定审阅者", self.sent[0])


class PrepareToSweepTests(unittest.TestCase):
    """A real `review prepare` on a worker's PR reaches the Issue that PR closes, not the PR thread."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.path = root / "journal.db"
        self.repo = root / "repo"
        self.repo.mkdir()
        (self.repo / "README.md").write_text("main\n")
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "bot@example")
        self.git("config", "user.name", "bot")
        self.git("add", ".")
        self.git("commit", "-q", "-m", "base")
        base = self.git("rev-parse", "HEAD")
        (self.repo / "README.md").write_text("main\nchange\n")
        self.git("commit", "-qam", "change")
        self.head = self.git("rev-parse", "HEAD")
        self.pull = {"number": 7, "title": "示例改动", "state": "open", "merged": False,
                     "draft": False, "mergeable": True, "mergeable_state": "clean",
                     "head": {"ref": "agent/x", "sha": self.head}, "base": {"ref": "main", "sha": base},
                     "user": {"login": "cocoDB-bot"}, "html_url": "https://example/7", "body": "PR 说明"}
        self.sent = []
        env = mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": str(root / "key")})
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        journal.connect(self.path, write=True).close()

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=str(self.repo), text=True,
                              capture_output=True, check=True).stdout.strip()

    def runner(self, command, **kwargs):
        if "--method" in command:
            self.sent.append(json.loads(kwargs["input"])["body"])
            return mock.Mock(returncode=0, stdout=json.dumps({"id": 300 + len(self.sent)}))
        endpoint = command[2]
        if endpoint.endswith("/commits"):
            body = "实现改动\n\nCloses #60\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
            return mock.Mock(returncode=0, stdout=json.dumps([{"sha": self.head, "commit": {"message": body}}]))
        if endpoint.endswith(f"/pulls/{self.pull['number']}"):
            return mock.Mock(returncode=0, stdout=json.dumps(self.pull))
        if endpoint.endswith("/comments"):
            return mock.Mock(returncode=0, stdout=json.dumps([]))
        raise AssertionError("unexpected " + " ".join(command))

    def test_a_real_prepare_records_the_issue_its_sweep_reminds(self):
        prepared = review.prepare(self.path, "HTMLMediaElement/cocoDB", 7, None, "machine-1",
                                  repository_root=self.repo, workdir=Path(self.temp.name) / "work",
                                  runner=self.runner)
        self.assertEqual(prepared["record"]["issue"], 60)
        self.assertEqual(poll.owner_review_reminder(self.path, "HTMLMediaElement/cocoDB", 7,
                                                   runner=self.runner)["status"], "skipped")
        receipt = poll.owner_review_reminder(self.path, "HTMLMediaElement/cocoDB", 60, runner=self.runner)
        self.assertEqual(receipt["status"], "sent")
        self.assertIn("PR #7", self.sent[0])

    def test_a_plan_only_issue_is_scanned_and_reminded_without_any_other_row(self):
        review.prepare(self.path, "HTMLMediaElement/cocoDB", 7, None, "machine-1",
                       repository_root=self.repo, workdir=Path(self.temp.name) / "work",
                       runner=self.runner)
        # Nothing else records Issue 60: no work item, no brief, no project row.
        issues = []
        original = self.runner
        def scanning(command, **kwargs):
            endpoint = command[2]
            if "--method" in command:
                return mock.Mock(returncode=0, stdout=json.dumps({"id": 501}))
            if endpoint.endswith("/comments"):
                return mock.Mock(returncode=0, stdout=json.dumps([]))
            if "/issues/" in endpoint:
                issues.append(int(endpoint.rsplit("/", 1)[1]))
                return mock.Mock(returncode=0, stdout=json.dumps({"state": "open"}))
            if endpoint.endswith("/pulls/7"):
                return mock.Mock(returncode=0, stdout=json.dumps(self.pull))
            return original(command, **kwargs)
        result = poll.sweep(self.path, runner=scanning)
        self.assertIn(60, issues)
        self.assertNotIn(7, issues)
        # The sweep's sender is its own mock, so the receipt is what proves the message went out.
        self.assertEqual([entry for entry in result if entry["issue"] == 60][0]["review"]["status"], "sent")

    def test_a_closing_reference_to_another_repository_is_not_taken(self):
        body = "实现改动\n\nCloses other/repo#60\n"
        with mock.patch.object(review, "pages", return_value=[{"sha": self.head, "commit": {"message": body}}]):
            self.assertIsNone(review.delivery_issue("HTMLMediaElement/cocoDB", 7, runner=self.runner))


class RetryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.db"
        journal.connect(self.path, write=True).close()
        self.work = Path(self.temp.name) / "review"

    def test_a_running_review_is_not_rebuilt(self):
        plan(self.path, state="dispatched", operation_id="op-live")
        operation(self.path, "op-live", "running")
        with self.assertRaises(review.Blocked):
            review.retry(self.path, "a/b", 5)
        self.assertEqual(review.record(self.path, "a/b", 5)["operation_id"], "op-live")

    def test_a_published_verdict_is_not_rebuilt(self):
        plan(self.path, state="changes_requested", operation_id="op-done")
        operation(self.path, "op-done", "completed")
        with self.assertRaises(ValueError):
            review.retry(self.path, "a/b", 5)
        self.assertEqual(review.record(self.path, "a/b", 5)["state"], "changes_requested")
