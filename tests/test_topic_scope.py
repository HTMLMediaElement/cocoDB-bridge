import importlib.machinery
import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bridge import journal, message, review, topic_scope

ROOT = Path(__file__).resolve().parents[1]


def load_claw():
    """Import bin/cocodb-prod-topic-wall by path: it is a script, not a module."""
    loader = importlib.machinery.SourceFileLoader("topic_wall_claw",
                                                  str(ROOT / "bin" / "cocodb-prod-topic-wall"))
    spec = importlib.util.spec_from_loader("topic_wall_claw", loader)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TopicScopeTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / "journal.sqlite"
        self.state = self.root / "state"
        self.env = mock.patch.dict(os.environ, {
            "COCODB_JOURNAL": str(self.path),
            "COCODB_HMAC_KEY_FILE": str(self.root / "key"),
            "COCODB_STATE_DIR": str(self.state),
        }, clear=False)
        self.env.start()
        self.addCleanup(self.env.stop)

    def plan(self, task_ref, pr):
        review.plan_record(self.path, {"repo": "HTMLMediaElement/cocoDB-bridge", "pr": pr,
            "task_ref": task_ref, "work_item_id": "issue:%d" % pr, "machine": "m",
            "review_path": str(self.root / "reviews" / str(pr) / "review.md")})

    def test_subject_parsing(self):
        self.assertEqual(topic_scope.subject_of("github:HTMLMediaElement/cocoDB#42"),
                         "HTMLMediaElement/cocoDB#42")
        self.assertIsNone(topic_scope.subject_of("T"))
        self.assertIsNone(topic_scope.subject_of(""))
        self.assertEqual(topic_scope.subject_of("HTMLMediaElement/cocoDB#42"),
                         "HTMLMediaElement/cocoDB#42")
        self.assertIsNone(topic_scope.subject_of("owner/name"))

    def test_bound_and_linked_prs(self):
        self.assertEqual(topic_scope.bound_prs(
            ["HTMLMediaElement/cocoDB-bridge#10", "issue:12", "review:11:r1:abc", None]),
            ["HTMLMediaElement/cocoDB-bridge#10", "HTMLMediaElement/cocoDB-bridge#11"])
        text = ("参考 https://github.com/AMD-Auto/aosp-v2000a_kernel/commit/4b74c5b8 "
                "与 https://github.com/AAA/BBB/pull/3 、 https://github.com/AAA/BBB/pulls/4。")
        self.assertEqual(topic_scope.linked_prs(text), ["AAA/BBB#3", "AAA/BBB#4"])
        self.assertEqual(topic_scope.linked_prs("没有链接"), [])

    def test_facts_comment_states_the_issue_and_its_bindings(self):
        body = topic_scope.facts_comment("HTMLMediaElement/cocoDB#42",
                                         ["HTMLMediaElement/cocoDB-bridge#10"])
        self.assertIn("### 回复范围与话题", body)
        self.assertIn("HTMLMediaElement/cocoDB#42", body)
        self.assertIn("HTMLMediaElement/cocoDB-bridge#10", body)
        self.assertIn("开发仓库的其它 PR 只是实现手段，不替代回复内容", body)
        self.assertIn(topic_scope.FACTS_MARKER, body)
        self.assertIsNone(topic_scope.facts_comment("not-a-subject", []))

    def test_wall_comment_round_trip(self):
        body = topic_scope.wall_comment(["HTMLMediaElement/cocoDB-bridge#10"])
        self.assertEqual(topic_scope.walls(body), ["HTMLMediaElement/cocoDB-bridge#10"])
        self.assertEqual(topic_scope.walls("普通回复"), [])
        self.assertIsNone(topic_scope.wall_comment([]))

    def test_state_round_trip_is_atomic_and_scoped(self):
        path = topic_scope.record_wall(self.state, "HTMLMediaElement/cocoDB#42",
                                       ["HTMLMediaElement/cocoDB-bridge#10"])
        self.assertTrue(path.is_file())
        self.assertFalse(path.with_name(path.name + ".tmp").exists())
        self.assertEqual(topic_scope.walled(self.state, "HTMLMediaElement/cocoDB#42"),
                         ["HTMLMediaElement/cocoDB-bridge#10"])
        self.assertIsNone(topic_scope.walled(self.state, "HTMLMediaElement/cocoDB#41"))
        with self.assertRaises(ValueError):
            topic_scope.record_wall(self.state, "bad", [])

    def test_active_switch(self):
        with mock.patch.dict(os.environ, {"COCODB_REPLY_SCOPE": "0"}):
            self.assertFalse(topic_scope.enabled())
        with mock.patch.dict(os.environ, {"COCODB_REPLY_SCOPE": "1"}):
            self.assertTrue(topic_scope.enabled())

    def test_wall_blocks_unrelated_development_pr(self):
        # The wall belongs to the Issue's own subject: `cocoDB#42` is walled, not `#42` of
        # another repository whose name merely starts the same way.
        topic_scope.record_wall(self.state, "HTMLMediaElement/cocoDB#42",
                                ["HTMLMediaElement/cocoDB-bridge#10"])
        task = "HTMLMediaElement/cocoDB#42"
        self.assertIsNone(topic_scope.blocked_by_wall(
            self.state, task, "HTMLMediaElement/cocoDB-bridge", 10, ("HTMLMediaElement",)))
        reason = topic_scope.blocked_by_wall(
            self.state, task, "HTMLMediaElement/cocoDB-bridge", 11, ("HTMLMediaElement",))
        self.assertIn("HTMLMediaElement/cocoDB-bridge#10", reason)
        self.assertIn("不在本 Issue 的话题内", reason)
        # Another Issue, and a repository the SA does not develop, are out of its reach.
        self.assertIsNone(topic_scope.blocked_by_wall(
            self.state, "HTMLMediaElement/cocoDB#43", "HTMLMediaElement/cocoDB-bridge", 11,
            ("HTMLMediaElement",)))
        self.assertIsNone(topic_scope.blocked_by_wall(
            self.state, task, "AMD-Auto/aosp-v2000a_kernel", 3, ("HTMLMediaElement",)))

    def test_similar_subjects_do_not_share_a_wall(self):
        topic_scope.record_wall(self.state, "owner/name#42", ["a/b#1"])
        self.assertEqual(topic_scope.walled(self.state, "owner/name#42"), ["a/b#1"])
        self.assertIsNone(topic_scope.walled(self.state, "owner/name-extra#42"))
        self.assertIsNone(topic_scope.walled(self.state, "owner/name#421"))

    def test_dispatch_and_prepare_refuse_a_walled_pr(self):
        topic_scope.record_wall(self.state, "HTMLMediaElement/cocoDB#42",
                                ["HTMLMediaElement/cocoDB-bridge#10"])
        self.plan("HTMLMediaElement/cocoDB#42", 11)  # plan of the walled Issue itself
        with self.assertRaises(review.Blocked):
            review.dispatch_review(self.path, "HTMLMediaElement/cocoDB-bridge", 11,
                                   mock.Mock(), None)
        self.assertTrue(review.prepared_wall_block(self.path, "HTMLMediaElement/cocoDB-bridge", 11))

    def test_bound_pr_may_still_be_dispatched(self):
        topic_scope.record_wall(self.state, "HTMLMediaElement/cocoDB#42",
                                ["HTMLMediaElement/cocoDB-bridge#10"])
        self.plan("HTMLMediaElement/cocoDB#42", 10)
        self.assertIsNone(review.prepared_wall_block(self.path, "HTMLMediaElement/cocoDB-bridge", 10))

    def test_unrelated_issue_keeps_full_review_access(self):
        topic_scope.record_wall(self.state, "HTMLMediaElement/cocoDB#42",
                                ["HTMLMediaElement/cocoDB-bridge#10"])
        self.plan("HTMLMediaElement/cocoDB#43", 11)
        self.assertIsNone(review.prepared_wall_block(self.path, "HTMLMediaElement/cocoDB-bridge", 11))


class ReplyScopeMessageTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / "journal.sqlite"
        env = mock.patch.dict(os.environ, {
            "COCODB_JOURNAL": str(self.path),
            "COCODB_HMAC_KEY_FILE": str(self.root / "key"),
        }, clear=False)
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO work_items (task_ref, work_item_id, logical_key, title,
                created_at) VALUES (?,?,?,?,?)""",
                ("HTMLMediaElement/cocoDB#42", None, "review:11:r1:c0ffee", "审阅", 1))
            conn.execute("""INSERT INTO work_items (task_ref, work_item_id, logical_key, title,
                created_at) VALUES (?,?,?,?,?)""",
                ("HTMLMediaElement/cocoDB#42", "HTMLMediaElement/cocoDB-bridge#10",
                 "issue:12", "子 Issue", 2))

    def test_ticket_prs_reads_review_children_and_results(self):
        self.assertEqual(message.ticket_prs(self.path, "HTMLMediaElement/cocoDB", 42),
                         ["HTMLMediaElement/cocoDB-bridge#10",
                          "HTMLMediaElement/cocoDB-bridge#11"])

    def test_reply_scope_posts_one_comment_with_the_bindings(self):
        sent = []
        with mock.patch("bridge.message.existing_reply_scope", return_value=None), \
                mock.patch("bridge.message.gh_send",
                           side_effect=lambda repo, issue, body, runner=None:
                           sent.append((repo, issue, body)) or "77"):
            result = message.reply_scope(self.path, "HTMLMediaElement/cocoDB", 42)
        self.assertEqual(result, {"status": "sent", "comment_id": "77"})
        self.assertEqual(len(sent), 1)
        self.assertIn("### 回复范围与话题", sent[0][2])
        self.assertIn("HTMLMediaElement/cocoDB-bridge#11", sent[0][2])
        self.assertIn("HTMLMediaElement/cocoDB-bridge#10", sent[0][2])

    def test_reply_scope_is_posted_once_per_issue(self):
        existing = {"id": 55, "body": topic_scope.facts_comment(
            "HTMLMediaElement/cocoDB#42",
            ["HTMLMediaElement/cocoDB-bridge#10", "HTMLMediaElement/cocoDB-bridge#11"])}
        with mock.patch("bridge.message.existing_reply_scope", return_value=existing), \
                mock.patch("bridge.message.gh_send") as send:
            result = message.reply_scope(self.path, "HTMLMediaElement/cocoDB", 42)
        self.assertEqual(result, {"status": "exists", "comment_id": "55"})
        send.assert_not_called()

    def test_reply_scope_restates_when_the_bindings_change(self):
        stale = {"id": 55, "body": topic_scope.facts_comment(
            "HTMLMediaElement/cocoDB#42", ["HTMLMediaElement/cocoDB-bridge#10"])}
        with mock.patch("bridge.message.existing_reply_scope", return_value=stale), \
                mock.patch("bridge.message.gh_send", return_value="56") as send:
            result = message.reply_scope(self.path, "HTMLMediaElement/cocoDB", 42)
        self.assertEqual(result, {"status": "sent", "comment_id": "56"})
        self.assertEqual(send.call_count, 1)

    def test_facts_bindings_round_trip(self):
        body = topic_scope.facts_comment("HTMLMediaElement/cocoDB#42", ["a/b#1", "c/d#2"])
        self.assertEqual(topic_scope.facts_bindings(body), ["a/b#1", "c/d#2"])
        self.assertEqual(topic_scope.facts_bindings("普通回复"), [])
        self.assertEqual(topic_scope.facts_bindings(""), [])

    def test_reply_scope_failure_never_raises(self):
        with mock.patch("bridge.message.existing_reply_scope", return_value=None), \
                mock.patch("bridge.message.gh_send", side_effect=RuntimeError("down")):
            result = message.reply_scope(self.path, "HTMLMediaElement/cocoDB", 42)
        self.assertEqual(result["status"], "failed")
        self.assertIn("down", result["reason"])


class ClawTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / "journal.sqlite"
        self.state = self.root / "state"
        self.env = mock.patch.dict(os.environ, {
            "COCODB_JOURNAL": str(self.path),
            "COCODB_STATE_DIR": str(self.state),
        }, clear=False)
        self.env.start()
        self.addCleanup(self.env.stop)
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO work_items (task_ref, work_item_id, logical_key, title,
                created_at) VALUES (?,?,?,?,?)""",
                ("HTMLMediaElement/cocoDB#42", None, "review:11:r1:c0ffee", "审阅", 1))
        self.comments = []
        self.posts = []

    def api(self, endpoint, method=None, payload=None, paginate=False, **kwargs):
        if method == "POST":
            self.posts.append(payload["body"])
            return {"id": 900 + len(self.posts)}
        if endpoint.endswith("/comments"):
            return [[{"id": 1, "body": body}] for body in self.comments]
        return {"body": "参考 https://github.com/HTMLMediaElement/cocoDB-bridge/pull/10"}

    def test_claw_walls_the_issue_and_announces_it_once(self):
        claw = load_claw()
        with mock.patch("bridge.issue_tree.api", side_effect=self.api), \
                mock.patch("bridge.issue_tree.pages", side_effect=lambda value:
                           [item for page in (value or []) for item in
                            (page if isinstance(page, list) else [page])]):
            receipt = claw.claw("github:HTMLMediaElement/cocoDB#42", "issue:12")
        self.assertEqual(receipt["wall"], "walled")
        self.assertEqual(receipt["comment"]["status"], "sent")
        self.assertIn("HTMLMediaElement/cocoDB-bridge#11", topic_scope.walled(
            self.state, "HTMLMediaElement/cocoDB#42"))
        self.assertEqual(len(self.posts), 1)
        self.assertIn("### 回复范围", self.posts[0])

    def test_claw_skips_when_the_issue_binds_no_pr(self):
        claw = load_claw()
        with mock.patch("bridge.issue_tree.api", side_effect=self.api):
            receipt = claw.claw("local/task", "")
        self.assertEqual(receipt["wall"], "skipped")
        self.assertIsNone(topic_scope.walled(self.state, "local/task"))

    def test_claw_does_not_repeat_an_existing_wall(self):
        claw = load_claw()
        self.comments = [topic_scope.wall_comment(["HTMLMediaElement/cocoDB-bridge#10"])]
        with mock.patch("bridge.issue_tree.api", side_effect=self.api), \
                mock.patch("bridge.issue_tree.pages", side_effect=lambda value:
                           [item for page in (value or []) for item in
                            (page if isinstance(page, list) else [page])]):
            receipt = claw.claw("github:HTMLMediaElement/cocoDB#42", "")
        self.assertEqual(receipt["comment"]["status"], "exists")
        self.assertEqual(self.posts, [])


class WorkerNoticeTests(unittest.TestCase):
    def test_worker_notice_keeps_its_200_character_budget(self):
        notice = (ROOT / "deploy" / "worker-notice.md").read_text(encoding="utf-8")
        self.assertLessEqual(len(notice), 200)
        self.assertNotIn("回复范围", notice)
