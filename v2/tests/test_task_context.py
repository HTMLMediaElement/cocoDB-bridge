"""Owned-directory snapshots and the actual initial Owner prompt, entirely offline."""
import json
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from v2.advisor.base import AdvisorAnswer, AdvisorTopic
from v2.advisor.hapi_agy import HapiAgyBackend
from v2.advisor.selector import AdvisorSelector
from v2.controller import Controller
from v2.github_sync import GhError, GithubSync
from v2.hapi_client import HapiClient
from v2.store import Store
from v2.task_context import OWNER_PROMPT, write_json
from v2.tests.fakes import Clock, FakeGh, FakeHub


class TaskContextTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.store = Store(self.path / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.hub, self.gh = FakeHub(self.clock), FakeGh()
        self.github = GithubSync(self.store, self.gh)
        self.core = Controller(self.store, HapiClient(self.hub), self.github, clock=self.clock,
                               task_root=self.path / "tasks", project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")["id"]
        self.gh.add_issue(1, "Root", body="Original root request")
        self.directory = Path(self.store.task(self.root)["metadata"]["task_directory"])
        self.spawn = {"directory": "/fixture/owner", "machine": "m1", "agent": "dsh",
                      "model": '["fixture-provider","fixture-model"]'}

    def package(self, directory=None):
        return json.loads(((directory or self.directory) / "context.json").read_text())

    def raw(self, number=1, directory=None):
        return json.loads(((directory or self.directory) / "raw/example/repo" / f"{number}.json").read_text())

    def child(self, number, kind="worktree_coder"):
        task = self.core.add_task("example/repo", number, parent=self.root, kind=kind, title="Child")
        self.gh.add_issue(number, task["title"], body="Original child request")
        return task["id"]

    def automatic_controller(self):
        return Controller(self.store, HapiClient(self.hub), self.github, clock=self.clock,
                          task_root=self.path / "tasks", owner_spawn={
                              "machine": "m1", "agent": "dsh", "effort": "high",
                              "model": '["amdai-deepseek-v4.1-flash","DeepSeek-V4.1-Flash"]',
                          }, project_roots_strict=False)

    def test_auto_admission_recovers_interrupted_reservation_and_waits_for_package(self):
        core = self.automatic_controller()
        core.tick(("example/repo",))  # no backfill
        self.clock.advance(2000)
        issue = self.gh.add_issue(10, "Fresh root", body="Fresh requirement")
        issue["created_at"] = datetime.fromtimestamp(self.clock() / 1000, timezone.utc).isoformat()
        with patch.object(core, "dispatch", side_effect=OSError("reservation interrupted")):
            with self.assertLogs("v2.controller", level="WARNING"):
                core.tick(("example/repo",))
        task_id = "example/repo#10"
        self.assertIsNotNone(self.store.task(task_id))
        self.assertIsNone(self.store.origin(task_id))
        self.assertEqual(self.store.events()[0]["state"], "waiting")

        directory = self.path / "tasks/example/repo/10"
        request = self.gh.request

        def unavailable(method, path, body=None):
            if path == "repos/example/repo/issues/10":
                raise GhError("fixture snapshot unavailable")
            return request(method, path, body)

        self.github.snapshot_dirty.add(task_id)
        with patch.object(self.gh, "request", side_effect=unavailable):
            core.tick()
        self.assertEqual(self.store.origin(task_id)["state"], "pending")
        self.assertFalse(any(call[1].endswith("/spawn") for call in self.hub.calls))

        native = self.hub.request

        def observed(method, path, body=None):
            if path.endswith("/spawn"):
                self.assertEqual(self.package(directory)["tasks"][0]["snapshot"]["status"], "ready")
                self.assertTrue(Path(body["directory"]).is_dir())
                self.assertEqual(body["directory"], str(directory / "runs/owner-1"))
            return native(method, path, body)

        with patch.object(self.hub, "request", side_effect=observed):
            core.tick(("example/repo",))
            core.tick(("example/repo",))
        run = self.store.origin(task_id)
        self.assertEqual(run["state"], "queued")
        self.assertIn("Fresh requirement", run["prompt"])
        self.assertIn(OWNER_PROMPT.read_text().rstrip(), run["prompt"])
        self.assertEqual(len(self.store.runs(task_id)), 1)
        self.assertEqual(len(self.store.events()), 1)
        self.assertEqual(sum(call[1].endswith("/spawn") for call in self.hub.calls), 1)

    def test_comment_admission_and_existing_unbound_root_get_one_owner(self):
        core = self.automatic_controller()
        for number, existing in ((10, False), (11, True)):
            with self.subTest(existing=existing):
                issue = self.gh.add_issue(number, "Root request", body="Original requirement")
                if existing:
                    core.add_task("example/repo", number, title=issue["title"], metadata={"admitted_by": "oodavy41"})
                task_id = f"example/repo#{number}"
                event = {"key": f"comment:{number}", "repo": "example/repo", "number": number,
                         "kind": "comment", "actor": "oodavy41", "issue_state": "open",
                         "body": "Additional instruction", "issue_snapshot": issue, "title": issue["title"],
                         "raw": {"id": 555}}
                self.store.record_event(event)
                core.tick()
                core.tick()
                self.assertFalse(self.store.record_event(event))
                run = self.store.origin(task_id)
                self.assertEqual(run["state"], "queued")
                self.assertIn("Root request", run["prompt"])
                self.assertIn("Original requirement", run["prompt"])
                self.assertIn("Additional instruction", run["prompt"])
                self.assertEqual(len(self.store.runs(task_id)), 1)
                self.assertEqual(self.hub.sessions[run["session_id"]]["modelReasoningEffort"], "high")
        self.assertEqual(sum(call[1].endswith("/spawn") for call in self.hub.calls), 2)
        # Both ack and reply are offered, ack first; the receipt is a bot reaction
        # on the triggering comment, never on a different Issue.
        self.assertIn("op='ack-", run["prompt"])
        self.assertLess(run["prompt"].index("op='ack-"), run["prompt"].index("op='reply-"))
        self.assertNotIn("COCODB_HAPI_TOKEN", run["prompt"])
        self.assertEqual({path for path, _ in self.gh.reactions},
                         {"repos/example/repo/issues/comments/555/reactions"})
        self.assertEqual({content for _, content in self.gh.reactions}, {"eyes"})

    def test_admission_reaction_is_best_effort_and_never_blocks_owner(self):
        core = self.automatic_controller()
        issue = self.gh.add_issue(20, "Root request", body="Original requirement")
        event = {"key": "comment:20", "repo": "example/repo", "number": 20, "kind": "comment",
                 "actor": "oodavy41", "issue_state": "open", "body": "Additional instruction",
                 "issue_snapshot": issue, "title": issue["title"], "raw": {"id": 777}}
        self.store.record_event(event)
        with patch.object(self.github, "react", side_effect=GhError("reaction unavailable")):
            with self.assertLogs("v2.controller", level="WARNING"):
                core.tick()
                core.tick()
        run = self.store.origin("example/repo#20")
        self.assertEqual(run["state"], "queued")
        self.assertEqual(self.store.events()[0]["state"], "waiting")

    def test_child_comment_followup_publishes_to_the_child_from_the_owner(self):
        core = self.automatic_controller()
        self.gh.add_issue(1, "Root", body="Original root request")
        child = self.child(5)
        for number, task in ((1, self.root), (5, child)):
            run = core.dispatch(task, f"owner{number}", "Seed", spawn={
                **self.spawn, "directory": f"/fixture/owner-{number}"})
            self.store.set_run(run["id"], state="spawning")
            self.store.bind_session(run["id"], f"s{number}")
            self.hub.add_session(f"s{number}", path=f"/fixture/owner-{number}", machine="m1")
            self.store.set_run(run["id"], state="settled")
        event = {"key": "comment:5", "repo": "example/repo", "number": 5, "kind": "comment",
                 "actor": "oodavy41", "issue_state": "open", "body": "Please ship it",
                 "issue_snapshot": self.gh.issues[5], "title": "Child", "raw": {"id": 901}}
        self.store.record_event(event)
        core.tick()
        prompt = next(run["prompt"] for run in self.store.runs(self.root)
                      if run["prompt"] and "op='ack-" in run["prompt"])
        # The root Owner stays the executor; the reservation targets the child so
        # the answer lands where the human asked.
        self.assertIn("owner_post(issue='example/repo#1'", prompt)
        self.assertIn("target='example/repo#5'", prompt)
        self.assertIn("op='ack-", prompt)
        self.assertLess(prompt.index("op='ack-"), prompt.index("op='reply-"))
        self.assertEqual({path for path, _ in self.gh.reactions},
                         {"repos/example/repo/issues/comments/901/reactions"})

    def test_owner_budget_and_package_precedes_initial_spawn(self):
        rules = OWNER_PROMPT.read_text()
        self.assertLessEqual(len(rules.encode("utf-8")), 1100)
        self.assertIn("v4f", rules)
        self.assertIn("指令≤800字", rules)
        self.assertIn("owner_annotate", rules)
        self.assertIn("经guard记进展,原始日志留runtime", rules)
        child = self.child(2)
        other = self.core.add_task("example/repo", 3, title="Other root")
        self.gh.add_issue(3, "Other root", body="UNRELATED_CONTEXT")
        self.gh.add_comment(1, "Original comment", ident=10)
        self.gh.add_comment(3, "Other root comment", ident=12)
        (self.directory / "README.md").write_text("Owner readme")
        (self.directory / "LOG.md").write_text("Owner log")
        run = self.core.dispatch(self.root, "owner", "Explicit remit", spawn=self.spawn)
        self.assertIn(rules.rstrip(), run["prompt"])
        self.assertIn(str(self.directory / "context.json"), run["prompt"])
        self.assertTrue(run["prompt"].endswith("Explicit remit"))
        request = self.hub.request

        def observed(method, path, body=None):
            if method == "POST" and path.endswith("/spawn"):
                self.assertEqual(self.package()["tasks"][0]["snapshot"]["status"], "ready")
                self.assertEqual(self.raw()["issue"]["body"], "Original root request")
            return request(method, path, body)

        with patch.object(self.hub, "request", side_effect=observed):
            self.core.tick()
        package = self.package()
        self.assertEqual(package["root"], self.root)
        self.assertEqual({task["id"] for task in package["tasks"]}, {self.root, child})
        self.assertEqual(package["tasks"][0]["runs"][0]["state"], "queued")
        self.assertEqual(self.raw()["issue"], self.gh.issues[1])
        self.assertEqual(self.raw()["comments"], self.gh.comments["repos/example/repo/issues/1/comments"])
        self.assertEqual(self.raw(2)["issue"], self.gh.issues[2])
        self.assertNotIn("UNRELATED_CONTEXT", (self.directory / "context.json").read_text())
        self.assertFalse((self.directory / "raw/example/repo/3.json").exists())
        other_directory = Path(other["metadata"]["task_directory"])
        self.assertEqual(self.package(other_directory)["root"], other["id"])
        self.assertEqual(self.raw(3, other_directory)["issue"]["body"], "UNRELATED_CONTEXT")
        self.assertEqual(self.raw(3, other_directory)["comments"][0]["body"], "Other root comment")
        self.assertEqual((self.directory / "README.md").read_text(), "Owner readme")
        self.assertEqual((self.directory / "LOG.md").read_text(), "Owner log")
        self.assertEqual(self.core.dispatch(self.root, "owner", "Explicit remit", spawn=self.spawn)["prompt"],
                         run["prompt"])
        self.assertEqual(len([call for call in self.hub.calls if call[1].endswith("/messages") and call[0] == "POST"]), 1)

    def test_initial_root_waits_for_authoritative_raw_snapshot(self):
        self.core.dispatch(self.root, "owner", "Explicit remit", spawn=self.spawn)
        request = self.gh.request

        def unavailable(method, path, body=None):
            if path == "repos/example/repo/issues/1":
                raise GhError("fixture unavailable")
            return request(method, path, body)

        with patch.object(self.gh, "request", side_effect=unavailable):
            self.core.tick()
        self.assertEqual(self.store.run("owner")["state"], "pending")
        self.assertIn("Context Package", self.store.run("owner")["detail"])
        self.assertEqual(self.package()["tasks"][0]["snapshot"]["status"], "pending")
        self.assertFalse(any(call[1].endswith("/spawn") for call in self.hub.calls))
        self.core.tick()
        self.assertEqual(self.store.run("owner")["state"], "queued")
        self.assertEqual(self.package()["tasks"][0]["snapshot"]["status"], "ready")

    def test_initial_root_waits_if_related_child_snapshot_is_pending(self):
        self.child(2)
        self.core.dispatch(self.root, "owner", "Explicit remit", spawn=self.spawn)
        request = self.gh.request

        def unavailable(method, path, body=None):
            if path.startswith("repos/example/repo/issues/2/comments"):
                raise GhError("fixture child comments unavailable")
            return request(method, path, body)

        with patch.object(self.gh, "request", side_effect=unavailable):
            self.core.tick()
        self.assertEqual([t["snapshot"]["status"] for t in self.package()["tasks"]], ["ready", "pending"])
        self.assertEqual(self.store.run("owner")["state"], "pending")
        self.assertFalse(any(call[1].endswith("/spawn") for call in self.hub.calls))
        self.core.tick()
        self.assertEqual(self.store.run("owner")["state"], "queued")

    def test_existing_snapshot_is_stable_and_refreshes_on_poll_observation(self):
        self.gh.add_comment(1, "Old comment", ident=10, created="2025-01-01T00:00:00Z")
        self.core.tick()
        path = self.directory / "raw/example/repo/1.json"
        manifest = self.directory / "context.json"
        mtimes = (path.stat().st_mtime_ns, manifest.stat().st_mtime_ns)
        calls = len(self.gh.calls)
        self.core.tick()
        self.assertEqual(len(self.gh.calls), calls)
        self.assertEqual((path.stat().st_mtime_ns, manifest.stat().st_mtime_ns), mtimes)
        self.core.tick(repos=["example/repo"])  # fresh baseline
        self.gh.issues[1]["body"] = "Edited request"
        self.gh.comments["repos/example/repo/issues/1/comments"][0]["body"] = "Edited comment"
        self.core.tick(repos=["example/repo"])
        self.assertEqual(self.raw()["issue"]["body"], "Edited request")
        self.assertEqual(self.raw()["comments"][0]["body"], "Edited comment")
        self.assertEqual(self.store.events(), [])  # edits are snapshots, not new input

    def test_advisor_pointer_and_raw_closed_comment_are_refreshed(self):
        child = self.child(2, "advisor")
        web = Mock()
        chat = "neon-context"
        web.start.return_value = (chat, AdvisorAnswer("Decision"))
        web.close.return_value = True
        self.core.advisors = AdvisorSelector((HapiAgyBackend(web),))
        self.core.advisor_start(child, "adv", AdvisorTopic("Topic", "Package", "Question"),
                                priority=("hapi_agy",))
        self.core.tick()
        pointer = self.package()["tasks"][1]["advisor"]
        self.assertEqual(pointer["session"], chat)
        self.assertEqual(pointer["backend"], "hapi_agy")
        self.assertFalse(pointer["stopped"])
        self.assertIn("<!-- advisor=neon", self.raw()["comments"][0]["body"])
        self.core.advisor_close(child, "runs/handoff.md")
        self.core.tick()
        pointer = self.package()["tasks"][1]["advisor"]
        self.assertTrue(pointer["stopped"])
        self.assertEqual(pointer["handoff_path"], "runs/handoff.md")
        self.assertIn("status=closed", self.raw()["comments"][0]["body"])

    def test_restart_limits_historical_reads_and_prioritizes_changed_issue(self):
        for n in range(2, 12):
            self.child(n)
        self.core.tick()
        self.github = self.core.github = GithubSync(self.store, self.gh)
        self.gh.calls.clear()
        self.github.snapshot_dirty.add("example/repo#11")
        self.gh.issues[11]["body"] = "Changed"
        self.core.tick()
        self.assertEqual(len(self.gh.calls), 6)
        self.assertEqual(self.raw(11)["issue"]["body"], "Changed")
        statuses = [row["snapshot"]["status"] for row in self.package()["tasks"]]
        self.assertEqual(statuses.count("pending"), 8)
        self.assertEqual(statuses.count("ready"), 3)
        for _ in range(4):
            self.core.tick()
        self.assertFalse(self.github.snapshot_cold)
        self.assertEqual(len(self.gh.calls), 22)
        self.assertTrue(all(t["snapshot"]["status"] == "ready" for t in self.package()["tasks"]))

    def test_restart_preflight_prioritizes_only_the_starting_owner_and_its_children(self):
        for n in range(2, 12):
            self.child(n)
        root = self.core.add_task("example/repo", 12, title="Fresh")["id"]
        self.gh.add_issue(12, "Fresh")
        self.core.add_task("example/repo", 13, title="Related", kind="host_ops", parent=root)
        self.gh.add_issue(13, "Related")
        self.core.tick()
        self.github = self.core.github = GithubSync(self.store, self.gh)
        self.gh.calls.clear()
        self.core.dispatch(root, "owner", "Work", spawn=self.spawn)
        self.core.tick()
        self.assertEqual(self.store.run("owner")["state"], "queued")
        self.assertEqual(len(self.gh.calls), 8)
        self.assertEqual(len(self.github.snapshot_cold), 9)

    def test_failed_refresh_preserves_previous_raw_and_marks_pending(self):
        self.core.tick()
        old = self.raw()
        self.github.snapshot_dirty.add(self.root)
        request = self.gh.request

        def unavailable(method, path, body=None):
            if path == "repos/example/repo/issues/1":
                raise GhError("fixture unavailable")
            return request(method, path, body)

        with patch.object(self.gh, "request", side_effect=unavailable):
            self.core.tick()
        self.assertEqual(self.raw(), old)
        snapshot = self.package()["tasks"][0]["snapshot"]
        self.assertEqual(snapshot["status"], "pending")
        self.assertEqual(snapshot["path"], "raw/example/repo/1.json")
        self.gh.issues[1]["body"] = "New request"
        self.core.tick()
        self.assertEqual(self.raw()["issue"]["body"], "New request")
        self.assertEqual(self.package()["tasks"][0]["snapshot"]["status"], "ready")

    def test_interrupted_manifest_publication_leaves_pending_not_ready(self):
        self.core.tick()
        self.gh.issues[1]["body"] = "Changed during refresh"
        self.github.snapshot_dirty.add(self.root)

        def fail_ready_manifest(path, value):
            if path.name == "context.json" and value["tasks"][0]["snapshot"]["status"] == "ready":
                raise OSError("fixture publication interrupted")
            return write_json(path, value)

        with patch("v2.task_context.write_json", side_effect=fail_ready_manifest):
            with self.assertLogs("v2.task_context", level="WARNING"):
                self.core.tick()
        self.assertEqual(self.package()["tasks"][0]["snapshot"]["status"], "pending")
        self.assertIn(self.root, self.github.snapshot_dirty)
        self.core.tick()
        self.assertEqual(self.raw()["issue"]["body"], "Changed during refresh")
        self.assertEqual(self.package()["tasks"][0]["snapshot"]["status"], "ready")

    def test_comments_failure_after_issue_read_never_claims_fresh_snapshot(self):
        self.core.tick()
        old = self.raw()
        self.gh.issues[1]["body"] = "Changed but comments unavailable"
        self.github.snapshot_dirty.add(self.root)
        request = self.gh.request

        def comments_unavailable(method, path, body=None):
            if path.startswith("repos/example/repo/issues/1/comments"):
                raise GhError("fixture comments unavailable")
            return request(method, path, body)

        with patch.object(self.gh, "request", side_effect=comments_unavailable):
            self.core.tick()
        self.assertEqual(self.raw(), old)
        self.assertEqual(self.package()["tasks"][0]["snapshot"]["status"], "pending")

    def test_raw_subdirectory_escape_never_writes_outside_task(self):
        outside = self.path / "outside"
        outside.mkdir()
        (self.directory / "raw").rmdir()
        (self.directory / "raw").symlink_to(outside, target_is_directory=True)
        with self.assertLogs("v2.task_context", level="WARNING"):
            self.core.tick()
        self.assertEqual(list(outside.iterdir()), [])
        self.assertFalse((self.directory / "context.json").exists())


    def test_snapshot_alias_cannot_overwrite_owner_document(self):
        readme = self.directory / "README.md"
        readme.write_text("Owner keeps this")
        raw = self.directory / "raw/example/repo"
        raw.mkdir(parents=True)
        (raw / "1.json").symlink_to(readme)
        with self.assertLogs("v2.task_context", level="WARNING"):
            self.core.tick()
        self.assertEqual(readme.read_text(), "Owner keeps this")
        self.assertFalse((self.directory / "context.json").exists())
