import json
import os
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
        self.assertNotRegex(workflow, r"(?m)^\s*(?:ref|environment):")
        self.assertNotIn("secrets.", workflow)
        self.assertNotIn("CODEX_", workflow)
        self.assertIn("GH_TOKEN: ${{ github.token }}", workflow)
        self.assertIn("AUTO_MERGE_AUTHOR_IDS: ${{ vars.AUTO_MERGE_AUTHOR_IDS }}", workflow)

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

    def test_atomic_merge(self):
        comments = [{"user": BOT, "body": summary()["body"]}]
        writes = []
        current = pr()
        fresh = pr()
        rollup = {"state": "SUCCESS"}
        files = [{"filename": "v2/example.py"}]

        def api(path, **kwargs):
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

        with patch.object(gate, "api", api), patch("builtins.print"):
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
