import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import bridge_daemon, hapi, journal, review


def commit(sha, message, login="cocoDB-bot"):
    return {"sha": sha, "commit": {"message": message}, "author": {"login": login}}


class FamilyTests(unittest.TestCase):
    def test_recorded_author_family_uses_operation_evidence(self):
        with mock.patch("bridge.review.journal.operation", return_value={
                "task_ref": "o/r#7", "kind": "worker", "state": "completed",
                "resolver_evidence_json": '{"family":"openai"}'}) as lookup:
            self.assertEqual(review.recorded_author_family("journal", "o/r", "op-1"),
                             ("openai", ["operation:op-1"]))
            lookup.assert_called_once_with("journal", "op-1")

    def test_legacy_operation_without_resolver_family_requires_manual_reviewer(self):
        with mock.patch("bridge.review.journal.operation", return_value={
                "task_ref": "o/r#7", "kind": "worker", "state": "completed",
                "resolver_evidence_json": None}):
            family, evidence = review.recorded_author_family("journal", "o/r", "op-legacy")
        self.assertIsNone(family)
        self.assertIn("resolver_family:unknown", evidence)
        with self.assertRaises(review.Blocked):
            review.select_reviewer(family, None)
        self.assertEqual(review.select_reviewer(family, None, "deepseek"), "deepseek")

    def test_codex_coauthor_is_openai_family(self):
        family, evidence = review.author_family([commit("a", "实现 #1\n\nCo-Authored-By: Codex <noreply@openai.com>")])
        self.assertEqual(family, "openai")
        self.assertEqual(evidence, ["Co-Authored-By: Codex"])

    def test_claude_coauthor_is_other_family(self):
        family, _ = review.author_family([commit("a", "实现 #1\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>")])
        self.assertEqual(family, "other")

    def test_hapi_transport_trailer_is_ignored(self):
        family, evidence = review.author_family([commit(
            "a", "实现 #1\n\nvia [HAPI](https://hapi.run)\n\nCo-Authored-By: HAPI <noreply@hapi.run>\n"
                 "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>")])
        self.assertEqual(family, "other")
        self.assertEqual(evidence, ["Co-Authored-By: Claude Opus 5.5"])
        family, evidence = review.author_family([commit(
            "a", "实现 #1\n\nCo-Authored-By: HAPI <noreply@hapi.run>\nCo-Authored-By: Codex <noreply@openai.com>")])
        self.assertEqual(family, "openai")
        self.assertEqual(evidence, ["Co-Authored-By: Codex"])

    def test_sol_author_is_openai_family(self):
        family, _ = review.author_family([commit("a", "实现 #1\n\nCo-Authored-By: gpt-6.1-sol <bot@users.noreply.github.com>")])
        self.assertEqual(family, "openai")

    def test_mixed_sources_fall_back_to_declared_author(self):
        family, _ = review.author_family([commit("a", "x\n\nCo-Authored-By: Codex <a@b>"),
                                          commit("b", "y\n\nCo-Authored-By: Claude <a@b>")])
        self.assertIsNone(family)
        self.assertEqual(review.select_reviewer(family, "claude"), "sol")
        self.assertEqual(review.select_reviewer(None, "codex"), "deepseek")
        with self.assertRaises(review.Blocked):
            review.select_reviewer(None, None)

    def test_family_tokens_are_consistent_for_declared_and_commit_hints(self):
        for hint in ("solar", "resolve", "mycodex", "gptastic", "openair"):
            with self.subTest(hint=hint):
                self.assertEqual(review.declared_family(hint), "other")
                self.assertEqual(review.author_family([commit("a", "x", login=hint)])[0], "other")
        for hint in ("sol61", "gpt-6.1-sol", "codex", "openai/gpt-6.1", "amdai-sol61"):
            with self.subTest(hint=hint):
                self.assertEqual(review.declared_family(hint), "openai")
                self.assertEqual(review.author_family([commit("a", "x", login=hint)])[0], "openai")

    def test_reviewer_choice(self):
        self.assertEqual(review.select_reviewer("openai", None), "deepseek")
        self.assertEqual(review.select_reviewer("other", None), "sol")
        self.assertEqual(review.REVIEWERS["deepseek"]["role"], "crossreview_small")
        self.assertEqual(review.REVIEWERS["sol"]["role"], "code")

    def test_verdict_parsing(self):
        self.assertEqual(review.parse_verdict("- 结论：通过"), "approved")
        self.assertEqual(review.parse_verdict("结论： 有阻断意见"), "changes_requested")
        self.assertIsNone(review.parse_verdict("看起来还行"))
        self.assertIsNone(review.parse_verdict(""))


class HapiWaitTests(unittest.TestCase):
    def test_no_session_returns_immediately(self):
        for state, status in (("spawn_failed", "ended"), ("cancelled", "ended"),
                              ("spawn_unknown", "unknown"), ("intent", "unknown")):
            with self.subTest(state=state), mock.patch("bridge.hapi.journal.operation", return_value={
                    "state": state, "hapi_session_id": None, "last_error": None}), \
                    mock.patch("bridge.hapi.time.sleep") as sleep:
                client = mock.Mock()
                self.assertEqual(hapi.wait(None, "op", client, float("inf"))["status"], status)
                client.get.assert_not_called()
                sleep.assert_not_called()

    def test_running_assistant_text_is_not_a_terminal_review(self):
        with mock.patch("bridge.hapi.journal.operation", return_value={"hapi_session_id": "s"}), \
                mock.patch("bridge.hapi.inspect", return_value={"assistant_text": "working",
                                                               "completed": False}):
            client = mock.Mock()
            client.get.return_value = {"session": {"active": True, "thinking": True}}
            self.assertEqual(hapi.wait(None, "op", client, 0)["status"], "timeout")


class ReviewFlowTests(unittest.TestCase):
    PULL = {"number": 7, "title": "示例改动", "state": "open", "merged": False, "draft": False,
            "mergeable": True, "mergeable_state": "clean", "head": {"ref": "agent/x", "sha": "head1"},
            "base": {"ref": "main", "sha": "base1"}, "user": {"login": "cocoDB-bot"},
            "html_url": "https://example/7", "body": "PR 说明"}

    def setUp(self):
        patcher = mock.patch("bridge.review.owner.resolve", side_effect=lambda role, tier: {
            "runtime": "codex" if role == "code" else "dsh",
            "provider": None if role == "code" else "amdai-deepseek-v4.1-flash",
            "execution_target": "gpt-6.1-sol" if role == "code" else "DeepSeek-V4.1-Flash",
            "effort": "high", "requested_tier": tier,
            "schema_version": "model-resolution/v1"})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.db"
        self.work = self.root / "review"
        self.repo = self.root / "repo"
        self.repo.mkdir()
        (self.repo / "README.md").write_text("main\n")
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "bot@example")
        self.git("config", "user.name", "bot")
        self.git("add", ".")
        self.git("commit", "-q", "-m", "base")
        self.base_sha = self.git("rev-parse", "HEAD")
        (self.repo / "README.md").write_text("main\nchange\n")
        self.git("commit", "-qam", "change")
        self.head_sha = self.git("rev-parse", "HEAD")
        self.pull = json.loads(json.dumps(self.PULL))
        self.pull["base"]["sha"] = self.base_sha
        self.pull["head"]["sha"] = self.head_sha
        self.reviews = []
        self.merges = []
        self.calls = []
        self.review_sessions = 0

    def push_change(self):
        """Commit a new head so the prepared review becomes stale."""
        (self.repo / "README.md").write_text(f"main\nfixed {self.head_sha}\n")
        self.git("commit", "-qam", "fix review")
        self.head_sha = self.git("rev-parse", "HEAD")
        self.pull["head"]["sha"] = self.head_sha
        return self.head_sha

    def git(self, *args, check=True):
        result = subprocess.run(["git", *args], cwd=str(self.repo), text=True,
                                capture_output=True, check=False)
        if check and result.returncode:
            raise AssertionError(result.stderr)
        return result.stdout.strip()

    def runner(self, command, **kwargs):
        endpoint = command[2] if len(command) > 2 else ""
        self.calls.append(list(command))
        payload = json.loads(kwargs.get("input") or "{}")
        if endpoint.endswith("/commits"):
            return mock.Mock(returncode=0, stdout=json.dumps([[commit(
                self.head_sha, "改动\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>")]]))
        if endpoint.endswith("/reviews") and "--method" in command:
            self.reviews.append(payload)
            return mock.Mock(returncode=0, stdout=json.dumps({"id": 900 + len(self.reviews),
                                                              "state": payload["event"]}))
        if endpoint.endswith("/reviews"):
            return mock.Mock(returncode=0, stdout=json.dumps([self.reviews]))
        if endpoint.endswith("/merge"):
            self.merges.append(payload)
            self.pull["merged"] = True
            return mock.Mock(returncode=0, stdout=json.dumps({"merged": True, "sha": payload["sha"]}))
        if endpoint.endswith(f"/pulls/{self.pull['number']}"):
            return mock.Mock(returncode=0, stdout=json.dumps(self.pull))
        raise AssertionError("unexpected " + " ".join(command))

    def prepare(self, **kwargs):
        return review.prepare(self.path, "o/r", 7, None, "machine-1",
                              repository_root=self.repo, workdir=self.work,
                              runner=self.runner, **kwargs)

    def dispatch(self):
        client = mock.Mock(base="https://hapi.example", jwt="authenticated")
        self.review_sessions += 1
        client.post_with_raw.return_value = ({"type": "success", "sessionId": f"session-{self.review_sessions}"}, "{}")
        client.post.side_effect = lambda endpoint, body: (
            {"invokedLocalMessages": [{"localId": body["localIds"][0]}]}
            if endpoint.endswith("queued-state") else {"ok": True})
        return review.dispatch_review(self.path, "o/r", 7, client, "rev-1")

    def terminal_client(self, op, *, finished=True, active=True):
        client = mock.Mock()
        client.safe.side_effect = lambda text: text
        session = {'id': op['hapi_session_id'], 'active': active, 'thinking': not finished, 'backgroundTaskCount': 0}
        frames = [{'seq': 1, 'role': 'user', 'localId': op['local_id'], 'content': {'type': 'text', 'text': 'review'}}]
        if finished:
            frames.extend([
                {'seq': 2, 'content': {'role': 'agent', 'content': {'type': 'message', 'message': '审阅完成'}}},
                {'seq': 3, 'content': {'role': 'agent', 'content': {'type': 'result', 'result': '审阅完成'}}},
            ])
        client.get.side_effect = lambda endpoint: {'messages': frames} if endpoint.endswith('/messages') else {'session': session}
        return client

    def complete_review(self):
        current = review.record(self.path, 'o/r', 7)
        if current['state'] == 'planned':
            self.dispatch()
            current = review.record(self.path, 'o/r', 7)
        op = journal.operation(self.path, current['operation_id'])
        return review.await_review(self.path, 'o/r', 7, self.terminal_client(op), 0)

    def full_review(self, verdict='通过'):
        findings = '无' if verdict == '通过' else 'README.md:2 fixture blocking finding'
        return (f'# 审阅\n\n- 审阅对象：{self.head_sha} → main\n- 结论：{verdict}\n\n'
                '## 验证执行情况\nfixture verification\n'
                f'## 发现\n### 阻断\n{findings}\n### 非阻断建议\n无\n'
                '## 风险与遗留\nfixture risks\n')

    def apply(self, review_file, **kwargs):
        if review.record(self.path, "o/r", 7)["state"] in ("planned", "dispatched"):
            self.complete_review()
        return review.apply_review(self.path, "o/r", 7, review_file, **kwargs)

    def test_prepare_selects_sol_for_claude_author_and_exports_snapshots(self):
        result = self.prepare()
        self.assertEqual(result["status"], "planned")
        self.assertEqual(result["reviewer"], "Codex sol")
        self.assertEqual(result["family"], "其他族")
        prompt = (self.work / "prompt.md").read_text(encoding="utf-8")
        self.assertIn("diff -ru", prompt)
        self.assertIn("Codex sol", prompt)
        self.assertIn("不设行数上限", prompt)   # review is by design, not by line count
        self.assertIn(f"- 审阅对象：{self.head_sha} → main", prompt)
        self.assertEqual((self.work / "head/README.md").read_text(), "main\nchange\n")
        self.assertEqual((self.work / "base/README.md").read_text(), "main\n")
        record = review.record(self.path, "o/r", 7)
        self.assertEqual((record["state"], record["reviewer"], record["round"]),
                         ("planned", "sol", 1))
        self.assertEqual(record["reviewed_head"], self.head_sha)

    def test_openai_author_is_reviewed_by_deepseek(self):
        claude = self.runner

        def runner(command, **kwargs):
            if command[2].endswith("/commits"):
                return mock.Mock(returncode=0, stdout=json.dumps(
                    [[commit(self.head_sha, "改动\n\nCo-Authored-By: Codex <noreply@openai.com>")]]))
            return claude(command, **kwargs)
        self.runner = runner
        result = self.prepare()
        self.assertEqual(result["reviewer"], "DeepSeek V4.1 Flash")
        self.assertEqual(review.record(self.path, "o/r", 7)["model"],
                         '["amdai-deepseek-v4.1-flash","DeepSeek-V4.1-Flash"]')

    def test_dispatch_records_operation(self):
        self.prepare()
        client = mock.Mock(base='https://hapi.example', jwt='authenticated')
        client.post_with_raw.return_value = ({'type': 'success', 'sessionId': 'session-1'}, '{}')
        client.post.side_effect = lambda endpoint, body: ({'invokedLocalMessages': [{'localId': body['localIds'][0]}]}
            if endpoint.endswith('queued-state') else {'ok': True})
        result = review.dispatch_review(self.path, 'o/r', 7, client, 'rev-1')
        plan = review.record(self.path, 'o/r', 7)
        self.assertEqual((plan['operation_id'], plan['state']), (result['operation_id'], 'dispatched'))
        spawn = client.post_with_raw.call_args.args[1]
        self.assertEqual((spawn['agent'], spawn['model'], spawn['permissionMode']), ('codex', 'gpt-6.1-sol', 'yolo'))
        self.assertEqual(spawn['directory'], str(self.work))
        self.assertEqual(review.dispatch_review(self.path, 'o/r', 7, client, 'rev-1')['status'], 'already-dispatched')
        client.post_with_raw.assert_called_once()

    def test_await_requires_review_file_before_apply(self):
        self.prepare()
        dispatched = self.dispatch()
        op = journal.operation(self.path, dispatched['operation_id'])
        waited = review.await_review(self.path, 'o/r', 7, self.terminal_client(op), 0)
        self.assertEqual(waited['status'], 'completed')
        self.assertEqual(waited['record']['state'], 'reviewed')
        self.assertEqual(waited['assistant_text'], '审阅完成\n\nreview.md: missing')
        result = journal.operation(self.path, op['operation_id'])
        self.assertEqual((result['state'], result['outcome']), ('completed', 'result_received'))
        self.assertIsNone(review.accepted_artifact(waited['record'], result))
        (self.work / "review.md").write_text(f"- 审阅对象：{self.head_sha} → main\n- 结论：通过\n")
        with self.assertRaises(ValueError):
            review.apply_review(self.path, "o/r", 7, self.work / "review.md", runner=self.runner)
        self.assertEqual(self.complete_review()['assistant_text'], waited['assistant_text'])
        (self.work / "review.md").write_text(self.full_review())
        self.assertEqual(self.complete_review()['assistant_text'], waited['assistant_text'])
        with self.assertRaises(ValueError):
            self.apply(self.work / "review.md", runner=self.runner)
        self.assertEqual(self.reviews, [])

    def test_apply_approved_publishes_approve_review(self):
        self.prepare()
        (self.work / "review.md").write_text(self.full_review())
        record = self.apply(self.work / "review.md",
                                     runner=self.runner)
        self.assertEqual(record["state"], "approved")
        self.assertEqual(record["round"], 1)
        self.assertEqual(self.reviews[0]["event"], "APPROVE")
        self.assertEqual(self.reviews[0]["commit_id"], self.head_sha)
        self.assertIn("Codex sol", self.reviews[0]["body"])
        self.assertIn("cocodb-bridge-review:", self.reviews[0]["body"])
        # A second apply is a no-op: one review per round.
        again = self.apply(self.work / "review.md",
                                    runner=self.runner)
        self.assertEqual(again["state"], "approved")
        self.assertEqual(len(self.reviews), 1)

    def test_two_blocking_rounds_stop_the_flow(self):
        planned = self.prepare()
        Path(planned["review_file"]).write_text(self.full_review('有阻断意见'))
        first = self.apply(self.work / "review.md",
                                    runner=self.runner)
        self.assertEqual((first["state"], first["round"], first["blocked"]),
                         ("changes_requested", 1, 1))
        # The author fixed the branch: the next round is prepared on the new head,
        # with its own snapshot directory so the old verdict cannot be reused.
        new_head = self.push_change()
        second = self.prepare()
        self.assertEqual(second["round"], 2)
        self.assertNotEqual(second["directory"], str(self.work))
        self.assertFalse((Path(second["directory"]) / "review.md").exists())
        (Path(second["directory"]) / "review.md").write_text(self.full_review('有阻断意见'))
        record = self.apply(Path(second["directory"]) / "review.md",
                                     runner=self.runner)
        self.assertEqual(record["state"], "blocked")
        self.assertEqual(record["blocked"], 2)
        self.assertEqual([item["event"] for item in self.reviews],
                         ["REQUEST_CHANGES", "REQUEST_CHANGES"])
        with self.assertRaises(review.Blocked):
            self.prepare()

    def test_finish_merges_then_removes_worktree(self):
        self.prepare()
        (self.work / "review.md").write_text(self.full_review())
        self.apply(self.work / "review.md", runner=self.runner)
        branch_dir = self.root / "wt"
        self.git("worktree", "add", "-q", str(branch_dir), "-b", "agent/x", "main")
        review._update(self.path, "o/r", 7, worktree=str(branch_dir))
        with mock.patch("bridge.review.tool_root", return_value=self.repo):
            result = review.finish(self.path, "o/r", 7, runner=self.runner)
        self.assertEqual(result["state"], "merged")
        self.assertEqual(self.merges, [{"merge_method": "squash", "sha": self.head_sha}])
        self.assertEqual(result["worktree"]["status"], "removed")
        self.assertFalse(branch_dir.exists())
        self.assertEqual(review.record(self.path, "o/r", 7)["state"], "merged")

    def test_finish_refuses_unapproved_or_wrong_base(self):
        self.prepare()
        with self.assertRaises(review.Blocked):
            review.finish(self.path, "o/r", 7, runner=self.runner)
        self.assertEqual(self.merges, [])
        (self.work / "review.md").write_text(self.full_review())
        self.apply(self.work / "review.md", runner=self.runner)
        self.pull["base"]["ref"] = "release"
        with self.assertRaises(review.Blocked):
            review.finish(self.path, "o/r", 7, runner=self.runner)
        self.assertEqual(self.merges, [])

    def test_merge_failure_falls_back_and_stays_blocked(self):
        self.prepare()
        (self.work / "review.md").write_text(self.full_review())
        self.apply(self.work / "review.md", runner=self.runner)

        def failing(command, **kwargs):
            if command[2].endswith("/merge"):
                return mock.Mock(returncode=1, stdout="", stderr="denied")
            return self.runner(command, **kwargs)
        with mock.patch("bridge.review.tool_root", return_value=self.repo):
            with self.assertRaises(review.Blocked):
                review.finish(self.path, "o/r", 7, runner=failing)
        self.assertEqual(review.record(self.path, "o/r", 7)["state"], "approved")

    def test_undo_only_removes_unreviewed_plans(self):
        self.prepare()
        self.assertEqual(review.undo(self.path, "o/r", 7, "重新规划")["status"], "removed")
        self.assertIsNone(review.record(self.path, "o/r", 7))
        self.prepare()
        (self.work / "review.md").write_text(self.full_review())
        self.apply(self.work / "review.md", runner=self.runner)
        with self.assertRaises(ValueError):
            review.undo(self.path, "o/r", 7, "想重来")

    def test_status_reports_pr_and_existing_reviews(self):
        self.prepare()
        self.reviews.append({"id": 5, "state": "APPROVED",
                             "body": "跨族审阅：通过\n<!-- cocodb-bridge-review:sol61 · 第 1 轮 -->"})
        result = review.status(self.path, "o/r", runner=self.runner)
        item = result["reviews"][0]
        self.assertEqual(item["pr_state"], "open")
        self.assertNotIn("stale", item)
        self.pull["head"]["sha"] = "f" * 40
        self.assertEqual(review.status(self.path, "o/r", runner=self.runner)["reviews"][0]["stale"],
                         "PR 有新提交，已记录的评审不再适用")

    # --- regressions from the PR #8 cross-family review -------------------------

    def test_approval_does_not_carry_to_a_newer_commit(self):
        planned = self.prepare()
        Path(planned["review_file"]).write_text(self.full_review())
        self.apply(Path(planned["review_file"]), runner=self.runner)
        self.push_change()
        with self.assertRaises(review.Blocked):
            review.finish(self.path, "o/r", 7, runner=self.runner)
        self.assertEqual(self.merges, [])
        # Being approved for an old commit is not approval of the current one.
        review._update(self.path, "o/r", 7, state="reviewed")
        with self.assertRaises(review.Blocked):
            self.apply(Path("/nonexistent/review.md"),
                                runner=self.runner)

    def test_merge_requires_a_confirmed_result(self):
        planned = self.prepare()
        Path(planned["review_file"]).write_text(self.full_review())
        self.apply(Path(planned["review_file"]), runner=self.runner)
        unconfirmed = lambda command, **kwargs: mock.Mock(
            returncode=0, stdout=json.dumps({"merged": False, "message": "not yet"}))
        real = self.runner

        def runner(command, **kwargs):
            return unconfirmed(command, **kwargs) if command[2].endswith("/merge") else real(command, **kwargs)
        with self.assertRaises(review.Blocked):
            review.finish(self.path, "o/r", 7, runner=runner)
        record = review.record(self.path, "o/r", 7)
        self.assertEqual(record["state"], "approved")
        self.assertIsNone(record["worktree_status"])

    def test_verdict_must_be_exact(self):
        for text in ("- 结论：未通过", "- 结论：通过与否待确认",
                     "结论：\n- 结论：通过"):
            self.assertIsNone(review.parse_verdict(text), text)
        self.assertIsNone(review.parse_verdict("结论：通过\n结论：有阻断意见"))
        self.assertEqual(review.parse_verdict("- 结论：通过。"), "approved")
        self.assertEqual(review.parse_verdict("- 结论：有阻断意见"), "changes_requested")

    def test_bot_only_commit_needs_a_declaration(self):
        commits = [commit("a", "没有尾注", login="cocodb-bot")]
        self.assertIsNone(review.author_family(commits)[0])
        with self.assertRaises(review.Blocked):
            review.select_reviewer(None, None)
        self.assertEqual(review.select_reviewer(None, "codex"), "deepseek")
        self.assertEqual(review.select_reviewer(None, "claude"), "sol")

    def test_a_same_family_reviewer_override_is_refused(self):
        with self.assertRaises(review.Blocked):
            review.select_reviewer("openai", None, "sol")
        with self.assertRaises(review.Blocked):
            review.select_reviewer("other", None, "deepseek")
        self.assertEqual(review.select_reviewer("openai", None, "deepseek"), "deepseek")

    def test_repeat_apply_publishes_one_review_per_round(self):
        planned = self.prepare()
        Path(planned["review_file"]).write_text(self.full_review('有阻断意见'))
        first = self.apply(Path(planned["review_file"]),
                                    runner=self.runner)
        self.assertEqual(first["blocked"], 1)
        with mock.patch("bridge.review.hapi.wait") as wait:
            self.assertEqual(review.await_review(self.path, "o/r", 7, mock.Mock(), 0)["state"],
                             "changes_requested")
            wait.assert_not_called()
        self.assertEqual(self.prepare()["round"], 1)
        # The same round published again (e.g. a rerun) adopts the existing review.
        self.apply(Path(planned["review_file"]),
                            runner=self.runner)
        self.assertEqual(len(self.reviews), 1)
        self.assertEqual(first["blocked"], 1)

    def test_apply_without_dispatch_is_refused(self):
        self.prepare()
        file = self.work / "review.md"
        file.write_text("- 结论：通过\n")
        for forged_state in ("planned", "reviewed"):
            review._update(self.path, "o/r", 7, state=forged_state)
            with self.assertRaises(ValueError):
                review.apply_review(self.path, "o/r", 7, file, runner=self.runner)
        self.assertEqual(self.reviews, [])
        self.assertEqual(self.merges, [])

    def test_apply_requires_successful_current_dispatch(self):
        planned = self.prepare()
        file = Path(planned["review_file"])
        file.write_text("- 结论：通过\n")
        dispatched = self.dispatch()
        review._update(self.path, "o/r", 7, state="reviewed")
        with self.assertRaises(ValueError):
            review.apply_review(self.path, "o/r", 7, file, runner=self.runner)
        journal.finish_operation(self.path, dispatched["operation_id"], outcome="error")
        with self.assertRaises(ValueError):
            review.apply_review(self.path, "o/r", 7, file, runner=self.runner)
        self.push_change()
        fresh = self.prepare()
        fresh_file = Path(fresh["review_file"])
        fresh_file.write_text("- 结论：通过\n")
        # A successful operation from the previous preparation is still unrelated.
        journal.update_operation(self.path, dispatched["operation_id"], state="completed")
        review._update(self.path, "o/r", 7, state="reviewed", operation_id=dispatched["operation_id"])
        with self.assertRaises(ValueError):
            review.apply_review(self.path, "o/r", 7, fresh_file, runner=self.runner)
        self.assertEqual(self.reviews, [])

    def test_repeat_prepare_preserves_round_and_dispatch(self):
        first = self.prepare()
        self.assertEqual(self.prepare()["round"], 1)
        dispatched = self.dispatch()
        again = self.prepare()
        self.assertEqual(again["record"]["operation_id"], dispatched["operation_id"])
        self.push_change()
        self.assertEqual(self.prepare()["round"], 1)
        review._update(self.path, "o/r", 7, state="needs_review", review_comment_id="123")
        self.assertEqual(self.prepare()["round"], 1)
        self.push_change()
        self.assertEqual(self.prepare()["round"], 1)
        self.assertEqual(first["round"], 1)

    def test_new_head_invalidates_approved_and_merged_prepare(self):
        self.prepare()
        file = self.work / "review.md"
        file.write_text(self.full_review())
        self.apply(file, runner=self.runner)
        self.push_change()
        fresh = self.prepare()
        self.assertNotIn("already", fresh)
        self.assertEqual(fresh["record"]["state"], "planned")
        self.assertIsNone(fresh["record"]["operation_id"])
        self.assertEqual(fresh["record"]["reviewed_head"], self.head_sha)
        self.assertFalse(Path(fresh["review_file"]).exists())
        Path(fresh["review_file"]).write_text("- 结论：通过\n")
        with self.assertRaises(ValueError):
            review.apply_review(self.path, "o/r", 7, fresh["review_file"], runner=self.runner)
        review._update(self.path, "o/r", 7, state="merged")
        self.push_change()
        self.assertEqual(self.prepare()["record"]["state"], "planned")

    def test_await_timeout_or_ended_disables_apply_with_leftover_file(self):
        self.prepare()
        dispatched = self.dispatch()
        current = review.record(self.path, 'o/r', 7)
        file = Path(current['review_path'])
        file.write_text('- 结论：通过\n')
        op = journal.operation(self.path, dispatched['operation_id'])
        for active in (True, False):
            with self.subTest(active=active):
                result = review.await_review(self.path, 'o/r', 7, self.terminal_client(op, finished=False, active=active), 0)
                self.assertEqual(result['record']['state'], 'dispatched')
                self.assertEqual(result['status'], 'timeout')
                with self.assertRaises(ValueError):
                    review.apply_review(self.path, 'o/r', 7, file, runner=self.runner)
        journal.finish_operation(self.path, op['operation_id'], outcome='error', summary='confirmed failure')
        result = review.await_review(self.path, 'o/r', 7, self.terminal_client(op), 0)
        self.assertEqual(result['record']['state'], 'dispatch_failed')
        self.assertEqual(review.await_review(self.path, 'o/r', 7, mock.Mock(), 0)['state'], 'dispatch_failed')
        fresh = self.prepare()
        self.assertEqual(fresh['round'], 1)
        self.assertNotEqual(fresh['review_file'], str(file))

    def test_idle_timeout_preserves_explicit_same_round_prepare_dispatch(self):
        self.prepare()
        first = self.dispatch()
        old_plan = review.record(self.path, 'o/r', 7)
        op = journal.operation(self.path, first['operation_id'])
        progress = int(op['created_at']) + 10
        client = mock.Mock()
        session = {'id': op['hapi_session_id'], 'active': True, 'thinking': False, 'backgroundTaskCount': 0}
        frames = [{'seq': 1, 'role': 'user', 'localId': op['local_id'], 'createdAt': progress * 1000,
                   'content': {'type': 'text', 'text': 'review'}},
                  {'seq': 2, 'createdAt': progress * 1000,
                   'content': {'role': 'agent', 'content': {'type': 'tool_use'}}}]
        client.get.side_effect = lambda endpoint: {'messages': frames} if endpoint.endswith('/messages') else {'session': session}
        with mock.patch.object(hapi.time, 'time', return_value=progress + 1800):
            bridge_daemon._sweep_worker_results(self.path, client)
        failed = journal.operation(self.path, first['operation_id'])
        self.assertEqual((failed['state'], failed['outcome'], failed['last_error']),
                         ('failed', 'error', journal.REVIEW_TIMEOUT_REASON))
        fresh = self.prepare()['record']
        self.assertEqual((fresh['state'], fresh['round'], fresh['reviewed_head']), ('planned', old_plan['round'], self.head_sha))
        self.assertNotEqual(fresh['work_item_id'], old_plan['work_item_id'])
        self.assertNotEqual(fresh['review_path'], old_plan['review_path'])
        self.assertIsNone(fresh['operation_id'])
        second = journal.operation(self.path, self.dispatch()['operation_id'])
        self.assertNotEqual(second['operation_id'], op['operation_id'])
        self.assertNotEqual(second['local_id'], op['local_id'])
        self.assertNotEqual(second['hapi_session_id'], op['hapi_session_id'])
        self.assertEqual(self.dispatch()['operation_id'], second['operation_id'])
        self.assertEqual(journal.operation(self.path, op['operation_id']), failed)

    def test_snapshot_keeps_binary_files(self):
        blob = bytes(range(256)) * 4
        (self.repo / "asset.bin").write_bytes(blob)
        self.git("add", ".")
        self.git("commit", "-qm", "binary asset")
        self.pull["head"]["sha"] = self.head_sha = self.git("rev-parse", "HEAD")
        planned = self.prepare()
        self.assertEqual((Path(planned["directory"]) / "head/asset.bin").read_bytes(), blob)

    def test_remove_preserves_external_worktree_with_invisible_gitdir(self):
        target = self.root / "executor"
        self.git("worktree", "add", "-b", "agent/x", str(target), "main")
        target_admin = Path((target / ".git").read_text().strip().removeprefix("gitdir: "))
        external = self.root / "external"
        self.git("worktree", "add", "-b", "host/external", str(external), "main")
        external_admin = Path((external / ".git").read_text().strip().removeprefix("gitdir: "))
        # Model an unmounted host backpointer without removing any host files.
        invisible_gitdir = self.root / "outside-helper-namespace" / "external" / ".git"
        self.assertFalse(invisible_gitdir.exists())
        (external_admin / "gitdir").write_text(str(invisible_gitdir) + "\n")
        (external / "host-progress").write_text("keep host progress\n")
        admin_files = {p.relative_to(external_admin): p.read_bytes()
                       for p in external_admin.rglob("*") if p.is_file()}
        host_files = {p.relative_to(external): p.read_bytes()
                      for p in external.rglob("*") if p.is_file()}
        with mock.patch.object(review.subprocess, "run", wraps=subprocess.run) as run:
            result = review.remove_worktree(self.repo, str(target), branch="agent/x")
        self.assertEqual(result["status"], "removed")
        self.assertFalse(target.exists())
        self.assertFalse(target_admin.exists())
        self.assertEqual(self.git("rev-parse", "agent/x"), self.head_sha)
        self.assertTrue(external_admin.is_dir(), "removal pruned an invisible host registration")
        self.assertEqual({p.relative_to(external_admin): p.read_bytes()
                          for p in external_admin.rglob("*") if p.is_file()}, admin_files)
        self.assertEqual({p.relative_to(external): p.read_bytes()
                          for p in external.rglob("*") if p.is_file()}, host_files)
        self.assertEqual(self.git("rev-parse", "host/external"), self.head_sha)
        commands = [call.args[0] for call in run.call_args_list]
        self.assertEqual(sum("remove" in command for command in commands), 1)
        self.assertFalse(any(command[i:i + 2] == ["worktree", "prune"]
                             for command in commands for i in range(len(command) - 1)))

    def test_worktree_removal_requires_the_same_branch(self):
        other = self.root / "other"
        self.git("worktree", "add", "-q", "-b", "agent/other", str(other), "main")
        result = review.remove_worktree(self.repo, str(other), branch="agent/x")
        self.assertEqual(result["status"], "skipped")
        self.assertTrue(other.exists())
        self.git("worktree", "remove", "--force", str(other))


if __name__ == "__main__":
    unittest.main()
