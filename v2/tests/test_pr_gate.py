import io
import json
import os
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import pr_gate as gate


SHA = "a" * 40
OLD = "b" * 40
BOT = {"login": gate.BOT}
REPO = "owner/repo"
EMPTY = {"pageInfo": {"hasNextPage": False}, "nodes": []}
RUN = {"id": 17, "event": "pull_request", "head_sha": SHA,
       "display_title": "PR #3 to main draft=false",
       "status": "completed", "conclusion": "success"}


def pr():
    return {"number": 3, "user": {"id": 1}, "state": "open", "draft": False,
            "base": {"ref": "main"}, "head": {"repo": {"full_name": REPO}, "sha": SHA},
            "changed_files": 1, "mergeable": True, "mergeable_state": "clean"}


def summary(sha=SHA, **changes):
    state = {"code_review": dict(commit_sha=sha, status="completed",
                                 has_any_findings=False, has_unresolved_findings=False)}
    state["code_review"].update(changes)
    return {"user": BOT, "commit_id": SHA, "state": "COMMENTED",
            "body": f"<!-- codex-review-state:v1 {json.dumps(state)} -->\n"
                    "<summary><strong>Codex Review Summary</strong>: ✅ Completed</summary>"}


class GateTests(unittest.TestCase):
    def test_gate_workflow(self):
        workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/pr-gate.yml").read_text()
        self.assertIn("    if: github.event_name != 'workflow_dispatch' || "
                      "github.ref_name == github.event.repository.default_branch\n", workflow)
        self.assertIn("ref: ${{ github.event.repository.default_branch }}", workflow)
        self.assertIn("persist-credentials: false", workflow)
        self.assertIn("issue_comment:\n    types: [created]", workflow)
        self.assertIn("pull_request_review:\n    types: [submitted]", workflow)
        self.assertIn("CODEX_REVIEW_TOKEN: ${{ secrets.CODEX_REVIEW_TOKEN }}", workflow)
        self.assertIn("GH_TOKEN: ${{ github.token }}", workflow)
        self.assertIn("AUTO_MERGE_AUTHOR_IDS: ${{ vars.AUTO_MERGE_AUTHOR_IDS }}", workflow)

    def test_request_identity_dedup_and_edits(self):
        comment = {"id": 9, "user": {"id": 42}, "created_at": "now", "updated_at": "now",
                   "body": f"@codex review\n\n<!-- cocodb-review:{SHA} -->"}
        with patch.dict(os.environ, CODEX_REQUESTER_ID="42"), patch.object(
                gate, "api", side_effect=[{"id": 42}, comment]) as api:
            self.assertEqual(gate.request_review(REPO, 3, SHA, []), [comment])
            self.assertEqual(api.call_args.kwargs, {
                "method": "POST", "review_token": True, "body": comment["body"]})
        with patch.dict(os.environ, CODEX_REQUESTER_ID=""), patch.object(
                gate, "api", return_value={"id": 42}) as api:
            self.assertEqual(gate.request_review(REPO, 3, SHA, [comment]), [comment])
            self.assertEqual(api.call_count, 1)
            with self.assertRaises(RuntimeError):
                gate.request_review(REPO, 3, SHA, [dict(comment, updated_at="later")])
        with patch.dict(os.environ, CODEX_REQUESTER_ID="43"), patch.object(
                gate, "api", return_value={"id": 42}):
            with self.assertRaises(RuntimeError):
                gate.request_review(REPO, 3, SHA, [])

    def test_request_other_user_and_old_head_do_not_dedup(self):
        for body, user in ((f"@codex review <!-- cocodb-review:{OLD} -->", 42),
                           (f"@codex review <!-- cocodb-review:{SHA} -->", 7)):
            with patch.dict(os.environ, CODEX_REQUESTER_ID=""), patch.object(
                    gate, "api", side_effect=[{"id": 42}, {"id": 10}]) as api:
                gate.request_review(REPO, 3, SHA, [{"user": {"id": user}, "body": body}])
                self.assertEqual(api.call_args.kwargs["method"], "POST")

    def test_api_token_isolation(self):
        with patch.dict(os.environ, GH_TOKEN="test-normal", CODEX_REVIEW_TOKEN="test-review"), patch(
                "subprocess.check_output", return_value=b'{}') as run:
            gate.api("user", review_token=True)
            self.assertEqual(run.call_args.kwargs["env"]["GH_TOKEN"], "test-review")
            self.assertNotIn("test-review", run.call_args.args[0])
            gate.api("user")
            self.assertEqual(run.call_args.kwargs["env"]["GH_TOKEN"], "test-normal")
        with patch.dict(os.environ, CODEX_REVIEW_TOKEN=""), self.assertRaises(RuntimeError):
            gate.api("user", review_token=True)

    def test_api_error_omits_response_and_credentials(self):
        error = subprocess.CalledProcessError(1, ["gh"], output=b'{"status":"403","message":"private response"}')
        with patch("subprocess.check_output", side_effect=error):
            with self.assertRaisesRegex(RuntimeError, r"^GitHub API GET user failed \(HTTP 403\)$"):
                gate.api("user")

    def test_api_write_403_diagnostic_omits_response_and_credentials(self):
        # All values here are synthetic; never use the caller's credentials.
        env = {"GH_TOKEN": "fixture-normal-secret", "CODEX_REVIEW_TOKEN": "fixture-review-secret"}
        for method in ("POST", "PUT", "PATCH", "DELETE"):
            for review_token in (False, True):
                with self.subTest(method=method, review_token=review_token):
                    error = subprocess.CalledProcessError(
                        1, ["gh", "fixture-command-secret"],
                        output=json.dumps({"status": 403, "message": "fixture-private-body",
                                           **env}).encode(), stderr=b"fixture-stderr-secret")
                    with patch.dict(os.environ, env, clear=True), patch(
                            "subprocess.check_output", side_effect=error) as run:
                        with self.assertRaises(RuntimeError) as caught:
                            gate.api(f"repos/{REPO}/issues/3/comments", method=method,
                                     review_token=review_token, body="fixture-field-secret")
                    message = str(caught.exception)
                    self.assertIn(f"GitHub API {method} repos/{REPO}/issues/3/comments failed (HTTP 403)", message)
                    token_name = "CODEX_REVIEW_TOKEN" if review_token else "GH_TOKEN"
                    self.assertIn(f"write access forbidden: check repository access, {token_name} permissions", message)
                    self.assertIn("repository/organization policies", message)
                    for secret in (*env.values(), "fixture-private-body", "fixture-command-secret",
                                   "fixture-stderr-secret", "fixture-field-secret"):
                        self.assertNotIn(secret, message)
                    self.assertTrue(caught.exception.__suppress_context__)
                    self.assertEqual(run.call_args.kwargs["stderr"], subprocess.DEVNULL)

    def test_api_does_not_label_query_or_other_error_as_write_403(self):
        for method, path, status in (("POST", "graphql", 403),
                                     ("POST", "user", 401), ("PUT", "user", "private status")):
            with self.subTest(method=method, path=path, status=status):
                error = subprocess.CalledProcessError(1, ["gh"],
                    output=json.dumps({"status": status, "message": "private response"}).encode())
                with patch("subprocess.check_output", side_effect=error):
                    with self.assertRaises(RuntimeError) as caught:
                        gate.api(path, method=method)
                expected = str(status) if str(status).isdecimal() else "unknown"
                self.assertEqual(str(caught.exception),
                                 f"GitHub API {method} {path} failed (HTTP {expected})")

    def test_request_review_403_fails_gate_without_merge(self):
        def rows(path, key=None):
            if path == f"repos/{REPO}/pulls?state=open&per_page=100":
                return iter([pr()])
            if "workflows/pr-ci.yml/runs?" in path:
                return iter([RUN])
            if path.endswith("/issues/3/comments"):
                return iter([])
            if path.endswith("/17/jobs"):
                return iter([{"name": gate.JOB, "conclusion": "success"}])
            self.fail(f"Gate continued after failed review request: {path}")

        # Exercise both token identity lookup and comment creation failures through main/inspect_pr.
        for stage in ("identity", "comment"):
            with self.subTest(stage=stage):
                error = subprocess.CalledProcessError(1, ["gh"],
                    output=b'{"status":403,"message":"fixture-private-response"}',
                    stderr=b"fixture-private-stderr")
                responses = [error] if stage == "identity" else [b'{"id":42}', error]
                stdout, stderr = io.StringIO(), io.StringIO()
                with patch.dict(os.environ, {"GITHUB_REPOSITORY": REPO,
                        "AUTO_MERGE_AUTHOR_IDS": "1", "CODEX_REQUESTER_ID": "",
                        "GH_TOKEN": "fixture-normal-secret",
                        "CODEX_REVIEW_TOKEN": "fixture-review-secret"}, clear=True), patch.object(
                        gate, "rows", side_effect=rows), patch(
                        "subprocess.check_output", side_effect=[json.dumps(pr()).encode(), *responses]) as run, patch(
                        "sys.stdout", stdout), patch("sys.stderr", stderr):
                    self.assertEqual(gate.main(), 1)
                calls = [call.args[0] for call in run.call_args_list]
                self.assertEqual([args[2] for args in calls],
                                 [f"repos/{REPO}/pulls/3", "user"] +
                                 ([f"repos/{REPO}/issues/3/comments"] if stage == "comment" else []))
                message = stderr.getvalue()
                self.assertIn("::error::Gate failed for PR #3: GitHub API", message)
                self.assertIn("HTTP 403", message)
                self.assertEqual("CODEX_REVIEW_TOKEN permissions" in message, stage == "comment")
                self.assertEqual(stdout.getvalue(), "")
                for secret in ("fixture-private-response", "fixture-private-stderr",
                               "fixture-normal-secret", "fixture-review-secret"):
                    self.assertNotIn(secret, stdout.getvalue() + message)

    def test_reaction_and_veto(self):
        positive = [{"user": BOT, "content": "+1"}]
        self.assertTrue(gate.review_ok(SHA, [], [], EMPTY, positive))
        for reaction in ({"user": BOT, "content": "eyes"},
                         {"user": {"login": "other"}, "content": "+1"}):
            self.assertFalse(gate.review_ok(SHA, [], [], EMPTY, [reaction]))
        self.assertFalse(gate.review_ok(SHA, [], [summary(has_any_findings=True)], EMPTY, positive))
        self.assertFalse(gate.review_ok(SHA, [], [], dict(EMPTY, nodes=[{"isResolved": False}]), positive))
        for state in ("CHANGES_REQUESTED", "DISMISSED"):
            self.assertFalse(gate.review_ok(SHA, [], [dict(summary(), state=state,
                             user={"login": "human"})], EMPTY, positive))

    def test_author_ids(self):
        for value in ("", "   "):
            with patch.dict(os.environ, AUTO_MERGE_AUTHOR_IDS=value):
                self.assertEqual(gate.author_ids(), {"12874452", "356232242"})
        with patch.dict(os.environ, clear=True):
            self.assertEqual(gate.author_ids(), {"12874452", "356232242"})
        with patch.dict(os.environ, AUTO_MERGE_AUTHOR_IDS=" 12,34 "):
            self.assertEqual(gate.author_ids(), {"12", "34"})
        for value in ("abc", "12,", "12,-3"):
            with patch.dict(os.environ, AUTO_MERGE_AUTHOR_IDS=value):
                with self.assertRaises(ValueError):
                    gate.author_ids()

    def test_completed_and_commented(self):
        self.assertTrue(gate.review_ok(SHA, [], [summary()], EMPTY))
        approved = dict(summary(), state="APPROVED")
        self.assertTrue(gate.review_ok(SHA, [], [approved], EMPTY))
        self.assertFalse(gate.review_ok(SHA, [], [dict(approved, body="")], EMPTY))
        for review in (summary(OLD), dict(summary(), commit_id=OLD),
                       dict(summary(), user={"login": "someone"})):
            self.assertFalse(gate.review_ok(SHA, [], [review], EMPTY))
        for body in ("✅ Completed", "👍", "+1", ""):
            self.assertFalse(gate.review_ok(SHA, [], [dict(summary(), body=body)], EMPTY))
        bare = {"user": BOT, "body": f"Codex Review Summary: ✅ Completed {SHA}"}
        self.assertFalse(gate.review_ok(SHA, [bare], [], EMPTY))

    def test_current_comment(self):
        comment = {"user": BOT, "body": summary()["body"]}
        self.assertTrue(gate.review_ok(SHA, [comment], [], EMPTY))
        comment["body"] += " P1"
        self.assertFalse(gate.review_ok(SHA, [comment], [], EMPTY))

    def test_old_comment_does_not_veto(self):
        body = summary(OLD)["body"]
        for old in (body, body.replace("{", "{\n", 1)):
            self.assertIsNone(gate.review_state(old, SHA, comment=True))
            self.assertTrue(gate.review_ok(SHA, [{"user": BOT, "body": old}], [summary()], EMPTY))

    def test_malformed_current_comment_vetoes(self):
        for body in (summary()["body"].replace("{", "{\n", 1),
                     f"<!-- codex-review-state:v1 invalid --> {SHA}",
                     f"<!-- codex-review-state:v1 {{}} --> {SHA}"):
            self.assertIs(gate.review_state(body, SHA, comment=True), False)
            self.assertFalse(gate.review_ok(SHA, [{"user": BOT, "body": body}], [summary()], EMPTY))

    def test_blockers_override_positive(self):
        for body in ("P0", "![P1 Badge](url)"):
            review = {"user": BOT, "commit_id": SHA, "state": "COMMENTED", "body": body}
            self.assertFalse(gate.review_ok(SHA, [], [summary(), review], EMPTY))
        for state in ("CHANGES_REQUESTED", "DISMISSED"):
            self.assertFalse(gate.review_ok(SHA, [], [summary(), dict(summary(), state=state)], EMPTY))
        for review in (summary(has_unresolved_findings=True), summary(has_any_findings=True),
                       summary(status="pending"), summary(OLD)):
            self.assertFalse(gate.review_ok(SHA, [], [review], EMPTY))
        for threads in (dict(EMPTY, nodes=[{"isResolved": False}]),
                        dict(EMPTY, pageInfo={"hasNextPage": True})):
            self.assertFalse(gate.review_ok(SHA, [], [summary()], threads))

    def test_eligibility(self):
        for change in ({"draft": True}, {"state": "closed"}, {"user": {"id": 2}},
                       {"head": {"repo": {"full_name": "fork/repo"}}},
                       {"head": {"repo": None}}, {"base": {"ref": "v2"}},
                       {"base": {"ref": "other"}}):
            self.assertFalse(gate.eligible(dict(pr(), **change), REPO, {"1"}))

    def test_ci_identity_and_skip(self):
        for change in ({"head_sha": OLD}, {"event": "push"},
                       {"display_title": "PR #3 to main draft=true"}):
            self.assertIsNone(gate.latest_ci([dict(RUN, **change)], 3, "main", SHA))
        self.assertFalse(gate.ci_ok(RUN, [{"name": gate.JOB, "conclusion": "skipped"}]))
        self.assertFalse(gate.ci_ok(dict(RUN, conclusion="failure"), []))
        newer = dict(RUN, id=18, conclusion="failure")
        self.assertEqual(gate.latest_ci([newer, RUN], 3, "main", SHA), newer)

    def test_inline_priority_findings_and_pagination(self):
        for sha, next_page, expected in ((SHA, False, False), (OLD, False, True),
                                         (OLD, True, False)):
            threads = dict(EMPTY, nodes=[{"isResolved": True, "comments": {
                "pageInfo": {"hasNextPage": next_page},
                "nodes": [{"commit": {"oid": sha}, "body": "![P1 Badge](url)"}]}}])
            self.assertEqual(gate.review_ok(SHA, [], [summary()], threads), expected)

    def test_no_request_without_successful_ci(self):
        for run in (None, dict(RUN, status="in_progress"), dict(RUN, conclusion="failure")):
            def api(path, **kwargs):
                if path.endswith("/pulls/3"):
                    return pr()
                if "workflows/pr-ci.yml/runs?" in path:
                    return [{"workflow_runs": [run] if run else []}]
                if path.endswith("/issues/3/comments"):
                    return [[]]
                if path.endswith("/17/jobs"):
                    return [{"jobs": []}]
                self.fail(path)
            with patch.object(gate, "api", api), patch.object(gate, "request_review") as request:
                gate.inspect_pr(REPO, 3, {"1"})
                request.assert_not_called()

    def test_atomic_merge(self):
        comments = [{"id": 9, "user": {"id": 42}, "created_at": "now", "updated_at": "now",
                     "body": f"@codex review\n\n<!-- cocodb-review:{SHA} -->"}]
        writes = []
        current = pr()
        fresh = pr()
        rollup = {"state": "SUCCESS"}
        files = [{"filename": "v2/example.py"}]

        def api(path, **kwargs):
            if path == "user":
                self.assertTrue(kwargs["review_token"])
                return {"id": 42}
            if path.endswith("/comments/9/reactions"):
                return [[{"user": BOT, "content": "+1"}]]
            if path == "graphql":
                nonlocal checked
                checked = True
                node = {"headRefOid": SHA, "reviewThreads": EMPTY,
                        "commits": {"nodes": [{"commit": {"statusCheckRollup": rollup}}]}}
                return {"data": {"repository": {"pullRequest": node}}}
            if path.endswith("/pulls/3"):
                return fresh if checked else current
            if "workflows/pr-ci.yml/runs?" in path:
                return [{"workflow_runs": [RUN]}]
            if path.endswith("/17/jobs"):
                return [{"jobs": [{"name": gate.JOB, "conclusion": "success"}]}]
            if path == f"repos/{REPO}/pulls/3/files?per_page=100":
                self.assertTrue(kwargs["pages"])
                return [[], files]
            if path.endswith("/reviews"):
                return [[]]
            if path.endswith("/issues/3/comments"):
                return [comments]
            if path.endswith("/pulls/3/merge"):
                writes.append(kwargs)
                return {"merged": True}
            self.fail(path)

        with patch.object(gate, "api", api), patch.dict(os.environ, CODEX_REQUESTER_ID=""), patch("builtins.print"):
            for state, status, head in (("dirty", "SUCCESS", SHA),
                                        ("clean", "PENDING", SHA), ("clean", "SUCCESS", "c" * 40),
                                        ("clean", "SUCCESS", SHA)):
                checked = False
                fresh["mergeable_state"] = state
                fresh["head"]["sha"] = head
                rollup["state"] = status
                gate.inspect_pr(REPO, 3, {"1"})
            for files in ([{"filename": ".github/workflows/other.yml"}],
                          [{"filename": "scripts/pr_gate.py"}],
                          [{"filename": "old.yml", "previous_filename": ".github/workflows/pr-ci.yml"}],
                          []):
                checked = False
                gate.inspect_pr(REPO, 3, {"1"})
        self.assertEqual(writes, [
            {"method": "PUT", "sha": SHA, "merge_method": "merge"}])
