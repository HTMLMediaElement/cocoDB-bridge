import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bridge import cli, journal, message, reply_scope


REPO = "HTMLMediaElement/cocoDB"
OTHER = "HTMLMediaElement/cocoDB-bridge"


class GitHub:
    def __init__(self, responses):
        self.responses = responses
        self.calls = []

    def __call__(self, command, **kwargs):
        self.calls.append(command)
        endpoint = command[2]
        value = self.responses[endpoint]
        if isinstance(value, Exception):
            raise value
        return mock.Mock(returncode=0, stdout=json.dumps(value))


class ReferenceTests(unittest.TestCase):
    def test_urls_and_shorthand_in_appearance_order(self):
        body = ("见#42中 http://github.com/A/B/issues/3#issuecomment-1 "
                "https://github.com/C/D/pull/8/files E/F#9 #10 "
                "https://github.com/A/B/pull/11")
        self.assertEqual(reply_scope.references(body, REPO), [
            (REPO.lower(), 42), ("a/b", 3), ("c/d", 8), ("e/f", 9),
            (REPO.lower(), 10), ("a/b", 11)])

    def test_false_local_and_cross_repo_boundaries(self):
        body = ("&#123; #L10 #issuecomment-1 x#1 a_#2 a/#3 a.#4 a-#5 "
                "a&#6 #7x #8_ /A/B#9 x/A/B#10 a./A/B#11 a-/A/B#12 "
                "https://example.com/page#13 #14中 见A/B#15中")
        self.assertEqual(reply_scope.references(body, REPO), [(REPO.lower(), 14), ("a/b", 15)])

    def test_code_hides_shorthand_but_keeps_urls(self):
        body = ("```md\n#1 A/B#2 https://github.com/X/Y/pull/3\n```\n"
                "~~~\n#4 A/B#5 https://github.com/X/Y/issues/6\n~~~~\n"
                "`#7 A/B#8 https://github.com/X/Y/pull/9` "
                "``#10 ` A/B#11`` #12")
        self.assertEqual(reply_scope.references(body, REPO), [
            ("x/y", 3), ("x/y", 6), ("x/y", 9), (REPO.lower(), 12)])

    def test_unclosed_fence_hides_shorthand(self):
        self.assertEqual(reply_scope.references(
            "#1\n~~~python\n#2 A/B#3 https://github.com/A/B/issues/4", REPO),
            [(REPO.lower(), 1), ("a/b", 4)])

    def test_deduplication_is_case_insensitive(self):
        body = ("A/B#2 https://github.com/a/b/issues/2 a/B#2 "
                "#54 HTMLMediaElement/COCODB#54")
        self.assertEqual(reply_scope.references(body, REPO), [("a/b", 2), (REPO.lower(), 54)])


class ScopeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "journal.sqlite"
        self.env = mock.patch.dict(os.environ, {
            "COCODB_JOURNAL": str(self.path),
            "COCODB_JOURNAL_REGISTRY": str(self.root / "registry.json"),
            "COCODB_HMAC_KEY_FILE": str(self.root / "hmac.key"),
            "COCODB_HUMAN": "oodavy41",
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        with journal.connect(self.path, write=True):
            pass
        message.init_key()

    def context(self, issue=54, body="", title="Discussion", comments=None, targets=None):
        responses = {
            f"repos/{REPO}/issues/{issue}": {"title": title, "body": body},
            f"repos/{REPO}/issues/{issue}/comments": [comments or []],
        }
        responses.update(targets or {})
        return GitHub(responses)

    def child(self, number=55, evidence=None, task=None):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO work_items
                (task_ref,logical_key,issue_number,title,created_at,evidence_refs)
                VALUES (?,?,?,?,?,?)""", (task or f"{REPO}#54", "child", number,
                                          "Child", 1, json.dumps(evidence or [])))

    def check(self, body, runner, issue=54):
        return reply_scope.check(self.path, REPO, issue, body, runner=runner)

    def assert_no_messages(self):
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM messages_out").fetchone()[0], 0)

    def test_no_references_or_only_self_need_no_journal_or_network(self):
        runner = mock.Mock(side_effect=AssertionError("network"))
        for body in ("hello", f"#54 {REPO.upper()}#54 https://github.com/{REPO}/issues/54"):
            reply_scope.check(self.root / "absent.sqlite", REPO, 54, body, runner=runner)
        runner.assert_not_called()

    def test_children_and_evidence_need_no_network_and_read_only_journal(self):
        self.child(evidence=[f"https://github.com/{OTHER}/pull/7/files", "see #56"])
        runner = mock.Mock(side_effect=AssertionError("network"))
        with mock.patch("bridge.reply_scope.journal.connect", wraps=journal.connect) as connect:
            self.check(f"#55 #56 {OTHER}#7", runner)
        connect.assert_called_once_with(self.path)
        runner.assert_not_called()

    def test_other_tasks_children_do_not_expand_scope(self):
        self.child(task=f"{REPO}#53")
        runner = self.context(targets={f"repos/{REPO.lower()}/issues/55": {"title": "Other", "body": ""}})
        with self.assertRaisesRegex(ValueError, "^reply_scope_violation:htmlmediaelement/cocodb#55$"):
            self.check("#55", runner)

    def test_issue_42_wrong_bridge_pr_regression(self):
        runner = self.context(42, body="jetpacket discussion", comments=[
            {"user": {"login": "oodavy41"}, "body": "同样将 pr comments 贴到这里"}], targets={
            f"repos/{OTHER.lower()}/issues/10": {"title": "Bridge changes", "body": "Unrelated"},
            f"repos/{OTHER.lower()}/issues/11": {"title": "More bridge changes", "body": "Unrelated"},
        })
        with self.assertRaisesRegex(ValueError,
                "^reply_scope_violation:htmlmediaelement/cocodb-bridge#10,htmlmediaelement/cocodb-bridge#11$"):
            self.check(f"https://github.com/{OTHER}/pull/10 {OTHER}#11", runner, issue=42)
        endpoints = [call[2] for call in runner.calls]
        self.assertEqual(len(endpoints), 4)
        self.assertEqual(len(endpoints), len(set(endpoints)))

    def test_issue_body_reference_stops_before_comments(self):
        runner = self.context(body=f"See {OTHER}#10")
        self.check(f"{OTHER}#10", runner)
        self.assertEqual(len(runner.calls), 1)

    def test_issue_title_reference_is_allowed_regardless_of_author(self):
        runner = self.context(title=f"Bot-created plan for {OTHER}#10")
        self.check(f"{OTHER}#10", runner)
        self.assertEqual(len(runner.calls), 1)

    def test_human_comment_reference_and_pagination(self):
        runner = self.context(comments=[{"user": {"login": "oodavy41"}, "body": f"See {OTHER}#10"}])
        self.check(f"{OTHER}#10", runner)
        self.assertEqual(len(runner.calls), 2)
        self.assertEqual(runner.calls[1][-2:], ["--paginate", "--slurp"])

    def test_bot_and_other_human_comments_cannot_expand_scope(self):
        for user in ({"login": "cocoDB-bot", "type": "Bot"}, {"login": "other-human"},
                     {"login": "oodavy41", "type": "Bot"}):
            with self.subTest(user=user):
                runner = self.context(comments=[{"user": user, "body": f"{OTHER}#10"}], targets={
                    f"repos/{OTHER.lower()}/issues/10": {"title": "PR", "body": "No binding"}})
                with self.assertRaisesRegex(ValueError, "^reply_scope_violation:"):
                    self.check(f"{OTHER}#10", runner)

    def test_human_login_override(self):
        runner = self.context(comments=[{"user": {"login": "configured"}, "body": "#56"}])
        with mock.patch.dict(os.environ, {"COCODB_HUMAN": "configured"}):
            self.check("#56", runner)
        self.assertEqual(len(runner.calls), 2)

    def test_default_human_login(self):
        runner = self.context(comments=[{"user": {"login": "oodavy41"}, "body": "#56"}])
        with mock.patch.dict(os.environ):
            os.environ.pop("COCODB_HUMAN", None)
            self.check("#56", runner)

    def test_target_full_reference_or_url_binds_current_issue(self):
        for body in (f"Fixes {REPO}#54", f"Fixes https://github.com/{REPO}/issues/54"):
            with self.subTest(body=body):
                runner = self.context(targets={
                    f"repos/{OTHER.lower()}/issues/10": {"title": "PR", "body": body}})
                self.check(f"{OTHER}#10 {OTHER.upper()}#10", runner)
                self.assertEqual(len(runner.calls), 3)

    def test_cross_repo_bare_reference_does_not_bind(self):
        runner = self.context(targets={
            f"repos/{OTHER.lower()}/issues/10": {"title": "PR", "body": "Fixes #54"}})
        with self.assertRaisesRegex(ValueError, "^reply_scope_violation:"):
            self.check(f"{OTHER}#10", runner)

    def test_same_repo_bare_reference_binds(self):
        runner = self.context(targets={
            f"repos/{REPO.lower()}/issues/56": {"title": "Related", "body": "Fixes #54"}})
        self.check("#56", runner)

    def test_each_layer_removes_covered_references(self):
        self.child()
        runner = self.context(body="#56", comments=[
            {"user": {"login": "oodavy41"}, "body": "#57"}], targets={
            f"repos/{REPO.lower()}/issues/58": {"title": "Related", "body": "#54"}})
        self.check("#54 #55 #56 #57 #58 #58", runner)
        self.assertEqual(len(runner.calls), 3)

    def test_read_failures_are_unverified_at_each_layer(self):
        endpoints = [f"repos/{REPO}/issues/54", f"repos/{REPO}/issues/54/comments",
                     f"repos/{REPO.lower()}/issues/56"]
        for endpoint in endpoints:
            for error in (RuntimeError("offline"), ValueError("bad json"), KeyError("missing"), TypeError("bad shape")):
                with self.subTest(endpoint=endpoint, error=type(error).__name__):
                    runner = self.context(targets={endpoint: error})
                    with self.assertRaisesRegex(ValueError, "^reply_scope_unverified:htmlmediaelement/cocodb#56$"):
                        self.check("#56", runner)

    def test_malformed_github_objects_are_unverified(self):
        for endpoint, value in ((f"repos/{REPO}/issues/54", {}),
                                (f"repos/{REPO}/issues/54/comments", [[{"body": "#56"}]]),
                                (f"repos/{REPO.lower()}/issues/56", {"title": "Missing body"})):
            with self.subTest(endpoint=endpoint):
                runner = self.context(targets={endpoint: value})
                with self.assertRaisesRegex(ValueError, "^reply_scope_unverified:"):
                    self.check("#56", runner)

    def test_target_failure_identifies_current_pending_reference(self):
        runner = self.context(targets={
            f"repos/{REPO.lower()}/issues/56": {"title": "Related", "body": "#54"},
            f"repos/{REPO.lower()}/issues/57": RuntimeError("offline")})
        with self.assertRaisesRegex(ValueError, "^reply_scope_unverified:htmlmediaelement/cocodb#57$"):
            self.check("#56 #57", runner)

    def test_send_violation_does_not_send_or_record(self):
        for role in reply_scope.ROLES:
            with self.subTest(role=role):
                runner = self.context(targets={
                    f"repos/{OTHER.lower()}/issues/10": {"title": "PR", "body": ""}})
                sender = mock.Mock()
                with mock.patch("bridge.message.markdown.guarded") as guarded, \
                     mock.patch("bridge.message.usage.line") as usage, \
                     self.assertRaisesRegex(ValueError, "^reply_scope_violation:"):
                    message.send(self.path, REPO, 54, role, "brief", f"{OTHER}#10",
                                 sender=sender, runner=runner)
                sender.assert_not_called()
                guarded.assert_not_called()
                usage.assert_not_called()
                self.assert_no_messages()

    def test_send_unverified_does_not_send_or_record(self):
        sender = mock.Mock()
        runner = self.context(targets={f"repos/{REPO}/issues/54": RuntimeError("offline")})
        with self.assertRaisesRegex(ValueError, "^reply_scope_unverified:"):
            message.send(self.path, REPO, 54, "worker", "discussion", "#56", sender=sender, runner=runner)
        sender.assert_not_called()
        self.assert_no_messages()

    def test_control_sends_without_scope_network_reads(self):
        sender, runner = mock.Mock(return_value=123), mock.Mock()
        result = message.send(self.path, REPO, 54, "control", "discussion", f"{OTHER}#10",
                              sender=sender, runner=runner)
        self.assertEqual(result["status"], "sent")
        sender.assert_called_once()
        runner.assert_not_called()

    def test_owner_allowed_reference_sends_and_signs_original_body(self):
        self.child()
        sender, runner = mock.Mock(return_value=123), mock.Mock()
        with mock.patch("bridge.message.usage.line", return_value="usage #999"):
            result = message.send(self.path, REPO, 54, "owner", "brief", "see #55",
                                  sender=sender, runner=runner)
        self.assertEqual(result["status"], "sent")
        self.assertIn("see #55\n\nusage #999", sender.call_args.args[2])
        self.assertTrue(message.verify(sender.call_args.args[2])["valid"])
        runner.assert_not_called()

    def test_task_message_cli_violation(self):
        body_file = self.root / "body.md"
        body_file.write_text(f"{OTHER}#10", encoding="utf-8")
        runner = self.context(targets={f"repos/{OTHER.lower()}/issues/10": {"title": "PR", "body": ""}})
        output = io.StringIO()
        with mock.patch("bridge.issue_tree.subprocess.run", side_effect=runner), \
             mock.patch("bridge.message.gh_send") as sender, contextlib.redirect_stdout(output):
            code = cli.main(["task-message", "--repo", REPO, "--issue", "54", "--role", "worker",
                             "--kind", "discussion", "--body-file", str(body_file)])
        self.assertEqual(code, 1)
        self.assertTrue(json.loads(output.getvalue())["error_code"].startswith("reply_scope_violation:"))
        sender.assert_not_called()
        self.assert_no_messages()

    def comment_runner(self, role="worker"):
        runner = self.context(targets={
            f"repos/{OTHER.lower()}/issues/10": {"title": "PR", "body": ""},
            f"repos/{REPO}/issues/comments/18": {
                "id": 18, "body": message.sign("original", role, "discussion", "op", 1, 123, message.read_key()),
                "issue_url": f"https://api.github.com/repos/{REPO}/issues/54"}})
        return runner

    def test_resign_with_scope_path_rejects_without_patch(self):
        runner = self.comment_runner()
        with self.assertRaisesRegex(ValueError, "^reply_scope_violation:"):
            message.resign(REPO, f"{OTHER}#10", comment_id=18, runner=runner, scope_path=self.path)
        self.assertTrue(all("--method" not in call for call in runner.calls))

    def test_resign_without_scope_path_keeps_fix_links_behavior(self):
        runner = self.comment_runner()
        result = message.resign(REPO, f"{OTHER}#10", comment_id=18, runner=runner)
        self.assertEqual(result["status"], "updated")
        self.assertEqual(len(runner.calls), 2)
        self.assertIn("PATCH", runner.calls[-1])

    def test_resign_control_skips_scope_check(self):
        runner = self.comment_runner(role="control")
        result = message.resign(REPO, f"{OTHER}#10", comment_id=18, runner=runner, scope_path=self.path)
        self.assertEqual(result["status"], "updated")
        self.assertEqual(len(runner.calls), 2)

    def test_resign_issue_body_skips_scope_check(self):
        original = message.sign("original", "owner", "brief", "op", 1, 123, message.read_key())
        runner = GitHub({f"repos/{REPO}/issues/54": {"id": 54, "body": original}})
        result = message.resign(REPO, f"{OTHER}#10", issue=54, runner=runner, scope_path=self.path)
        self.assertEqual(result["status"], "updated")
        self.assertEqual(len(runner.calls), 2)

    def test_resign_cli_passes_scope_path_and_rejects(self):
        body_file = self.root / "body.md"
        body_file.write_text(f"{OTHER}#10", encoding="utf-8")
        runner, output = self.comment_runner(), io.StringIO()
        with mock.patch("bridge.issue_tree.subprocess.run", side_effect=runner), contextlib.redirect_stdout(output):
            code = cli.main(["resign", "--repo", REPO, "--comment-id", "18", "--file", str(body_file)])
        self.assertEqual(code, 1)
        self.assertTrue(json.loads(output.getvalue())["error_code"].startswith("reply_scope_violation:"))
        self.assertTrue(all("--method" not in call for call in runner.calls))


if __name__ == "__main__":
    unittest.main()
