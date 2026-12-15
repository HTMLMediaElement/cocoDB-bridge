"""#178 registration, directory admission and same-directory spawn recovery."""
from concurrent.futures import ThreadPoolExecutor
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from v2.cli import main, parser
from v2.controller import Controller, RECONCILE_DEADLINE_MS
from v2.github_sync import GithubSync
from v2.hapi_client import HapiClient, HubError
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub, child_flags
from v2.workspace import (ProjectDirectoryError, parse_project_roots, resolve_project_root,
                          validate_workspace, workspace_registry)


def registered_workspace(base, project="Example", name="example"):
    db, root = base / "agents-db", base / name
    canonical = db / "projects" / project
    (canonical / "state/cursor").mkdir(parents=True)
    (canonical / "tasks").mkdir()
    for filename in ("PROJECT.md", "AGENTS.md"):
        (canonical / filename).write_text(f"# {project}\n", encoding="utf-8")
    manifest = canonical / "state/cursor/agents-env.md"
    manifest.write_text(f'---\nproject: {project}\npaths:\n  workspace: "{root}"\n'
                        'status:\n  agents_db_mounted: true\n---\n', encoding="utf-8")
    (root / ".cursor").mkdir(parents=True)
    for local, target in ((".cursor/agents-env.md", manifest), (".cursor/project", canonical),
                          ("AGENTS.md", canonical / "AGENTS.md"), ("tasks", canonical / "tasks")):
        (root / local).symlink_to(target)
    for alias in (".codex", ".claude"):
        (root / alias).symlink_to(".cursor")
    (root / "CLAUDE.md").write_text(f"@{canonical / 'AGENTS.md'}\n", encoding="utf-8")
    return db, root, canonical


class WorkspaceFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.agents_db, self.root, self.canonical = registered_workspace(self.base)
        self.clock = Clock()
        self.store = Store(self.base / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.hub, self.gh = FakeHub(self.clock), FakeGh()
        self.github = GithubSync(self.store, self.gh)
        self.core = self.controller()

    def controller(self, store=None, **options):
        store = store or self.store
        return Controller(store, HapiClient(self.hub), GithubSync(store, self.gh), clock=self.clock,
                          agents_db=self.agents_db, **options)

    def spawn(self, directory=None, **extra):
        return {"machine": "m1", "agent": "codex", "directory": str(directory or self.root), **extra}

    def root_task(self, number=1):
        task = self.core.add_task("example/repo", number, title="Root")
        self.gh.add_issue(number, "Root")
        return task["id"]


class RegistrationTests(WorkspaceFixture):
    def test_autodiscovery_and_explicit_roots_share_registration_validation(self):
        self.assertEqual(validate_workspace(self.root, agents_db=self.agents_db), ("Example", []))
        expected = {"proj:example": str(self.root)}
        self.assertEqual(workspace_registry(agents_db=self.agents_db), (expected, {}))
        for configured in ({"Example": str(self.root)}, json.dumps({"Example": str(self.root)}),
                           f"Example={self.root}", f"proj:Example={self.root}"):
            with self.subTest(configured=configured):
                self.assertEqual(workspace_registry(configured, agents_db=self.agents_db), (expected, {}))
        self.assertEqual(resolve_project_root(project="Example", agents_db=self.agents_db), str(self.root))
        self.assertEqual(resolve_project_root(issue_labels=[{"name": "proj:example"}],
                                             agents_db=self.agents_db), str(self.root))

    def test_manifest_workspace_is_compared_after_normalization(self):
        manifest = self.canonical / "state/cursor/agents-env.md"
        manifest.write_text(manifest.read_text().replace(str(self.root), str(self.root / ".." / self.root.name) + "/"))
        self.assertEqual(validate_workspace(self.root, agents_db=self.agents_db), ("Example", []))
        self.assertEqual(workspace_registry(agents_db=self.agents_db)[0], {"proj:example": str(self.root)})

    def test_each_registration_and_migration_invariant_is_enforced(self):
        cases = (("PROJECT.md", "PROJECT.md"), ("AGENTS.md", "AGENTS.md"),
                 ("root:AGENTS.md", "AGENTS.md must resolve"),
                 ("root:.cursor/project", ".cursor/project must resolve"),
                 ("root:tasks", "/tasks must resolve"),
                 ("root:.codex", "relative symlink to .cursor"),
                 ("root:.claude", "relative symlink to .cursor"),
                 ("root:CLAUDE.md", "CLAUDE.md must reference"))
        for index, (target, expected) in enumerate(cases):
            with self.subTest(target=target):
                db, root, canonical = registered_workspace(self.base / str(index))
                path = root / target[5:] if target.startswith("root:") else canonical / target
                path.unlink()
                _, failures = validate_workspace(root, agents_db=db)
                self.assertIn(expected, "; ".join(failures))
                self.assertEqual(workspace_registry({"Example": str(root)}, agents_db=db)[0], {})

    def test_registration_fields_and_canonical_manifest_target_are_required(self):
        cases = (("project: Example", "project: Wrong", "does not match"),
                 ("agents_db_mounted: true", "agents_db_mounted: false", "must be true"),
                 (str(self.root), str(self.base / "other"), "paths.workspace must normalize"))
        manifest = self.canonical / "state/cursor/agents-env.md"
        original = manifest.read_text()
        for old, new, expected in cases:
            with self.subTest(field=old):
                manifest.write_text(original.replace(old, new))
                _, failures = validate_workspace(self.root, agents_db=self.agents_db, project="Example")
                self.assertIn(expected, "; ".join(failures))
        manifest.write_text(original)
        link = self.root / ".cursor/agents-env.md"
        link.unlink()
        link.write_text(original)
        self.assertIn("agents-env.md must resolve", "; ".join(
            validate_workspace(self.root, agents_db=self.agents_db)[1]))

    def test_alias_must_be_relative_and_point_to_cursor(self):
        alias = self.root / ".codex"
        alias.unlink()
        alias.symlink_to(self.root / ".cursor")
        self.assertIn("relative symlink", "; ".join(validate_workspace(self.root, agents_db=self.agents_db)[1]))

    def test_missing_manifest_project_never_fabricates_a_normalized_canonical_path(self):
        db, root, canonical = registered_workspace(self.base / "vm", "VM_dev", "vm")
        manifest = canonical / "state/cursor/agents-env.md"
        manifest.write_text(manifest.read_text().replace("project: VM_dev\n", ""))
        core = Controller(None, None, agents_db=db, project_roots={"VM_dev": str(root)})
        with self.assertRaises(ProjectDirectoryError) as caught:
            core._check_spawn(None, self.spawn(root))
        self.assertIn("missing valid project", str(caught.exception))
        self.assertNotIn("projects/vm-dev", str(caught.exception))
        self.assertNotIn("projects/<project>", str(caught.exception))

    def test_allowlist_never_registers_an_unregistered_directory(self):
        unregistered = self.base / "unregistered"
        unregistered.mkdir()
        core = self.controller(project_roots={"Example": str(unregistered)})
        with self.assertRaises(ProjectDirectoryError) as caught:
            core._check_spawn(None, self.spawn(unregistered))
        for expected in ("missing valid project", "status.agents_db_mounted", "paths.workspace",
                         "Current legal project roots: (none)", "init-workspace", "same --op"):
            self.assertIn(expected, str(caught.exception))

    def test_errors_only_include_relevant_invalid_registration(self):
        _, other, canonical = registered_workspace(self.base, "Other", "other")
        (canonical / "PROJECT.md").unlink()
        with self.assertRaises(ProjectDirectoryError) as caught:
            self.core._check_spawn(None, self.spawn(self.root / "subdir"))
        message = str(caught.exception)
        self.assertIn(f"corresponding root: {self.root}", message)
        self.assertNotIn(str(other), message)
        with self.assertRaises(ProjectDirectoryError) as caught:
            self.core._check_spawn(None, self.spawn(other))
        self.assertIn(f"missing {canonical / 'PROJECT.md'}", str(caught.exception))

    def test_root_parser_preserves_aliases_and_rejects_conflicts(self):
        self.assertEqual(parse_project_roots("VM_dev=/fixture/vm"), {"proj:vm-dev": "/fixture/vm"})
        with self.assertRaises(ValueError):
            parse_project_roots("VM_dev=/fixture/a,VMdev=/fixture/b")
        for raw in ("Example=relative", "Example=/", "Example=/fixture/../other"):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse_project_roots(raw)


class DirectoryAdmissionTests(WorkspaceFixture):
    def test_strict_is_default_and_can_only_be_explicitly_disabled(self):
        self.assertTrue(self.core.project_roots_strict)
        with self.assertRaises(ProjectDirectoryError):
            self.core._check_spawn("worktree_coder", self.spawn(self.base / "runs/job"))
        self.controller(project_roots_strict=False)._check_spawn("worktree_coder", self.spawn("/runs/compat"))

    def test_owner_requires_exact_root_and_children_allow_descendants(self):
        self.core._check_spawn(None, self.spawn())
        subdir = self.root / "subdir"
        subdir.mkdir()
        for kind in ("worktree_coder", "host_ops", "cross_reviewer", "advisor"):
            with self.subTest(kind=kind):
                self.core._check_spawn(kind, self.spawn(subdir))
        with self.assertRaises(ProjectDirectoryError) as caught:
            self.core._check_spawn(None, self.spawn(subdir))
        self.assertIn(f"corresponding root: {self.root}", str(caught.exception))
        alias = self.base / "alias"
        alias.symlink_to(self.root)
        with self.assertRaises(ProjectDirectoryError):
            self.core._check_spawn(None, self.spawn(alias))

    def test_named_managed_container_and_git_linked_worktree(self):
        named = self.base / "example-worktrees/job"
        self.core._check_spawn("worktree_coder", self.spawn(named))
        # Real common-root pointers associate differing names such as
        # cocodb-bridge -> cocodb-worktrees, agentsdbRef -> agentsdb-worktrees.
        for index, (root_name, container) in enumerate((("cocodb-bridge", "cocodb-worktrees"),
                                                       ("agentsdbRef", "agentsdb-worktrees"))):
            with self.subTest(container=container):
                base = self.base / str(index)
                db, root, _ = registered_workspace(base, "Project", root_name)
                gitdir = root / ".git/worktrees/job"
                gitdir.mkdir(parents=True)
                (gitdir / "commondir").write_text("../..\n")
                worktree = base / container / "job"
                worktree.mkdir(parents=True)
                (worktree / ".git").write_text(f"gitdir: {gitdir}\n")
                core = Controller(None, None, agents_db=db)
                core._check_spawn("worktree_coder", self.spawn(worktree))
                core._check_spawn("cross_reviewer", self.spawn(worktree))
                with self.assertRaises(ProjectDirectoryError):
                    core._check_spawn(None, self.spawn(worktree))
                (worktree / ".git").write_text(f"gitdir: {base / 'different/.git'}\n")
                with self.assertRaises(ProjectDirectoryError):
                    core._check_spawn("worktree_coder", self.spawn(worktree))

    def test_runtime_exception_is_audited_and_unavailable_to_owner_and_coder(self):
        runtime = self.spawn(self.base / "runs/job", runtime_only=True,
                             runtime_only_actor="operator", runtime_only_source="issue:178")
        for kind in ("host_ops", "cross_reviewer", "advisor"):
            self.core._check_spawn(kind, runtime)
            for field in ("runtime_only", "runtime_only_actor", "runtime_only_source"):
                incomplete = {key: value for key, value in runtime.items() if key != field}
                with self.subTest(kind=kind, field=field), self.assertRaises(ProjectDirectoryError):
                    self.core._check_spawn(kind, incomplete)
        for kind in (None, "worktree_coder"):
            with self.subTest(kind=kind), self.assertRaises(ProjectDirectoryError):
                self.core._check_spawn(kind, runtime)
        for kind in ("host_ops", "cross_reviewer", "advisor"):
            for directory in (self.base / "unknown", self.base / "runtime/unknown"):
                with self.subTest(kind=kind, directory=directory), self.assertRaises(ProjectDirectoryError):
                    self.core._check_spawn(kind, {**runtime, "directory": str(directory)})
        HapiClient(self.hub).spawn(runtime)
        body = next(call[2] for call in self.hub.calls if call[1].endswith("/spawn"))
        self.assertFalse(any(key.startswith("runtime_only") for key in body))

    def test_runtime_classification_ignores_root_ancestors_and_allows_runtime_subdirectory(self):
        db, root, _ = registered_workspace(self.base / "run/runs/runtime", "UnderRuns", "project")
        core = Controller(None, None, agents_db=db)
        core._check_spawn(None, self.spawn(root))
        for kind in ("worktree_coder", "host_ops", "cross_reviewer", "advisor"):
            with self.subTest(kind=kind):
                core._check_spawn(kind, self.spawn(root / "runtime"))
                core._check_spawn(kind, self.spawn(root.parent / "project-worktrees/job"))
            for reserved in ("run", "runs"):
                with self.subTest(kind=kind, reserved=reserved), self.assertRaises(ProjectDirectoryError):
                    core._check_spawn(kind, self.spawn(root / reserved / "job"))
                if kind != "worktree_coder":
                    core._check_spawn(kind, self.spawn(root / reserved / "job", runtime_only=True,
                                                      runtime_only_actor="operator", runtime_only_source="issue:178"))

    def test_malformed_runtime_flag_has_actionable_directory_diagnostics(self):
        with self.assertRaises(ProjectDirectoryError) as caught:
            self.core._check_spawn("host_ops", self.spawn(runtime_only="true"))
        for expected in ("runtime_only must be a boolean", str(self.root), "init-workspace", "same --op"):
            self.assertIn(expected, str(caught.exception))

    def test_rejected_child_op_retries_same_and_corrected_request(self):
        root = self.root_task()
        request = dict(title="Fix", body="Scope", dispatch={"run_id": "child", "spawn": self.spawn(), "prompt": "Work"})
        alias = self.root / ".claude"
        alias.unlink()
        for _ in range(2):
            with self.assertRaises(ProjectDirectoryError):
                self.core.reserve_child(root, "op", "worktree_coder", **request)
            self.assertEqual(self.store.child_op("op")["state"], "rejected")
        self.assertEqual(self.gh.calls, [])
        alias.symlink_to(".cursor")
        self.assertEqual(self.core.reserve_child(root, "op", "worktree_coder", **request)["state"], "pending")
        self.core.tick()
        self.assertEqual(self.store.child_op("op")["state"], "done")
        broken = {**request, "dispatch": {**request["dispatch"], "run_id": "corrected",
                                         "spawn": self.spawn(self.base / "wrong")}}
        with self.assertRaises(ProjectDirectoryError):
            self.core.reserve_child(root, "correct-op", "worktree_coder", **broken)
        fixed = {**broken, "dispatch": {**broken["dispatch"], "spawn": self.spawn(self.root / "fixed")}}
        self.assertEqual(self.core.reserve_child(root, "correct-op", "worktree_coder", **fixed)["state"], "pending")
        self.assertEqual(self.store.child_op("correct-op")["request"]["dispatch"]["spawn"], fixed["dispatch"]["spawn"])

    def test_registration_is_rechecked_before_child_creation(self):
        root = self.root_task()
        self.core.reserve_child(root, "op", "worktree_coder", title="Fix", body="Scope",
                                dispatch={"run_id": "child", "spawn": self.spawn(), "prompt": "Work"})
        (self.root / "tasks").unlink()
        self.core.tick()
        self.assertEqual(self.store.child_op("op")["state"], "rejected")
        self.assertFalse(any(method == "POST" for method, _, _ in self.gh.calls))

    def test_label_retry_preserves_existing_child_and_dispatch_after_registration_changes(self):
        root = self.root_task()
        self.core.reserve_child(root, "op", "worktree_coder", title="Fix", body="Scope",
                                dispatch={"run_id": "child", "spawn": self.spawn(), "prompt": "Work"})
        self.gh.label_mode = "lost"
        self.core.tick()
        record = self.store.child_op("op")
        self.assertEqual(record["state"], "waiting")
        child, session = record["child"], self.store.run("child")["session_id"]
        self.assertIsNotNone(session)
        (self.root / "tasks").unlink()
        self.gh.label_mode = "ok"
        self.core.tick()
        self.assertEqual(self.store.child_op("op")["state"], "done")
        self.assertEqual(self.store.child_op("op")["child"], child)
        self.assertEqual(self.store.run("child")["session_id"], session)
        self.assertNotEqual(self.store.run("child")["state"], "needs-human")
        self.assertEqual(sum(call[1].endswith("/spawn") for call in self.hub.calls), 1)

    def test_controller_dispatch_replay_survives_registration_drift_and_checks_request_equality(self):
        root = self.root_task()
        original = self.core.dispatch(root, "owner", "Own", spawn=self.spawn())
        (self.root / "tasks").unlink()
        self.assertEqual(self.core.dispatch(root, "owner", "Own", spawn=self.spawn()), original)
        with self.assertRaisesRegex(ValueError, "run id already used for a different request"):
            self.core.dispatch(root, "owner", "Changed", spawn=self.spawn())
        with self.assertRaisesRegex(ValueError, "run id already used for a different request"):
            self.core.dispatch(root, "owner", "Own", spawn=self.spawn(self.base / "changed"))
        with self.assertRaises(ProjectDirectoryError):
            self.core.dispatch(self.root_task(2), "owner", "Own", spawn=self.spawn())

    def test_controller_child_op_replay_survives_registration_drift_and_checks_request_equality(self):
        root = self.root_task()
        request = dict(title="Fix", body="Scope", dispatch={"run_id": "child", "spawn": self.spawn(), "prompt": "Work"})
        self.core.reserve_child(root, "op", "worktree_coder", **request)
        self.core.tick()
        accepted = self.store.child_op("op")
        self.assertEqual(accepted["state"], "done")
        (self.root / "tasks").unlink()
        self.assertEqual(self.core.reserve_child(root, "op", "worktree_coder", **request), accepted)
        with self.assertRaisesRegex(ValueError, "child operation id already used for a different request"):
            self.core.reserve_child(root, "op", "worktree_coder", **{**request, "body": "Changed"})

    def test_cli_dispatch_and_child_op_exact_replays_survive_registration_drift(self):
        root = self.root_task()
        flags = ["--db", str(self.base / "ledger.sqlite"), "--agents-db", str(self.agents_db)]
        dispatch = flags + ["dispatch", root, "--run-id", "owner", "--spawn-json", json.dumps(self.spawn()),
                            "--prompt", "Own"]
        child = flags + ["child-create", root, "--op", "op", "--kind", "worktree_coder", "--title", "Fix",
                         "--run-id", "child", "--prompt", "Work",
                         *child_flags(self.base, "code", self.spawn(model="fixture")),
                         "--body", "Scope"]
        with patch("v2.cli.Gh", return_value=self.gh), contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()) as errors:
            self.assertEqual(main(dispatch), 0)
            self.assertEqual(main(child), 0)
            self.core.tick()
            accepted_run, accepted_op = self.store.run("owner"), self.store.child_op("op")
            (self.root / "tasks").unlink()
            self.assertEqual(main(dispatch), 0)
            self.assertEqual(main(child), 0)
            self.assertEqual(self.store.run("owner"), accepted_run)
            self.assertEqual(self.store.child_op("op"), accepted_op)
            self.assertEqual(main(dispatch[:-1] + ["Changed"]), 1)
            self.assertEqual(main(child[:-1] + ["Changed"]), 1)
        self.assertIn("run id already used for a different request", errors.getvalue())
        self.assertIn("child operation id already used for a different request", errors.getvalue())

    def test_lost_child_create_reconciles_created_identity_before_reporting_registration_drift(self):
        root = self.root_task()
        self.core.reserve_child(root, "op", "worktree_coder", title="Fix", body="Scope",
                                dispatch={"run_id": "child", "spawn": self.spawn(), "prompt": "Work"})
        self.gh.create_mode, self.gh.issues_mode = "lost", "lag"
        native = self.gh.request
        def hide_child_membership(method, path, body=None):
            result = native(method, path, body)
            return [] if method == "GET" and path.split("?", 1)[0].endswith("/sub_issues") else result
        with patch.object(self.gh, "request", side_effect=hide_child_membership):
            self.core.tick()
        attempted = self.store.child_op("op")
        self.assertEqual(attempted["state"], "waiting")
        self.assertTrue(attempted["create_attempted"])
        self.assertIsNone(attempted.get("child"))
        (self.root / "tasks").unlink()
        self.core.tick()
        reconciled = self.store.child_op("op")
        self.assertEqual(reconciled["state"], "needs-human")
        self.assertEqual(reconciled["child"], "example/repo#2")
        self.assertEqual(reconciled["github_issue_id"], self.gh.issues[2]["id"])
        self.assertEqual(self.store.task(reconciled["child"])["parent_id"], root)
        self.assertIn("tasks must resolve", reconciled["detail"])
        self.assertIsNone(self.store.run("child"))
        self.assertEqual(sum(method == "POST" and path.endswith("/issues") for method, path, _ in self.gh.calls), 1)
        self.assertFalse(any(path.endswith("/spawn") for _, path, _ in self.hub.calls))

    def test_cli_uses_injected_db_and_reports_rejection_before_external_writes(self):
        root = self.root_task()
        flags = ["--db", str(self.base / "ledger.sqlite"), "--agents-db", str(self.agents_db)]
        args = flags + ["child-create", root, "--op", "cli", "--kind", "worktree_coder", "--title", "Fix",
                        "--body", "Scope", "--run-id", "child", "--prompt", "Work",
                        *child_flags(self.base, "code", self.spawn(self.base / "wrong", model="fixture"))]
        with patch("v2.cli.Gh", return_value=self.gh), contextlib.redirect_stderr(io.StringIO()) as errors:
            self.assertEqual(main(args), 1)
        self.assertIn("Current legal project roots", errors.getvalue())
        self.assertIn("same --op", errors.getvalue())
        self.assertEqual(self.store.child_op("cli")["state"], "rejected")
        self.assertEqual(self.gh.calls, [])
        with patch.dict(os.environ, {"COCODB_AGENTS_DB": str(self.agents_db), "COCODB_PROJECT_ROOTS_STRICT": "1"}):
            parsed = parser().parse_args(["status"])
            self.assertEqual(parsed.agents_db, self.agents_db)
            self.assertTrue(parsed.project_roots_strict)

    def test_automatic_owner_cwd_and_visible_admission_failure_can_retry(self):
        spawn = {"machine": "m1", "agent": "codex", "model": "fixture", "effort": "high"}
        core = self.controller(task_root=self.base / "runtime", owner_spawn=spawn, owner_project_cwd=True)
        snapshot = self.gh.add_issue(1, "Root")
        event = {"repo": "example/repo", "number": 1, "key": "issue:1", "kind": "issue",
                 "actor": "oodavy41", "issue_state": "open", "title": "Root", "issue_snapshot": snapshot}
        self.store.record_event(event)
        core.tick()
        self.assertIsNone(self.store.origin("example/repo#1"))
        self.assertEqual(self.store.events()[0]["state"], "needs-human")
        post = next(post for post in self.store.posts() if post["op"].startswith("sys-admission-"))
        self.assertIn("proj:", post["body"])
        self.assertIn("评论即可重试", post["body"])
        for diagnostic in ("Issue proj: labels did not resolve", str(self.root), "same --op"):
            self.assertIn(diagnostic, self.store.task("example/repo#1")["detail"])
            self.assertNotIn(diagnostic, post["body"])
        snapshot["labels"] = ["proj:Example"]
        event = {**event, "kind": "comment", "key": "comment:2", "body": "Retry", "issue_snapshot": snapshot}
        self.store.record_event(event)
        core.tick()
        run = self.store.origin("example/repo#1")
        self.assertEqual(run["directory"], str(self.root))
        self.assertEqual(run["state"], "queued")


class SameDirectoryTests(WorkspaceFixture):
    def test_failed_pre_spawn_snapshot_releases_claim_and_allows_safe_retry(self):
        self.core.dispatch(self.root_task(), "failed", "Own", spawn=self.spawn())
        native, reads = self.hub.request, []
        def first_snapshot_fails(method, path, body=None):
            if method == "GET" and path == "/api/sessions" and not reads:
                reads.append(path)
                raise HubError("fixture session-list 503", status=503)
            return native(method, path, body)
        with patch.object(self.hub, "request", side_effect=first_snapshot_fails):
            self.core.tick()
            run = self.store.run("failed")
            self.assertEqual(run["state"], "pending")
            self.assertIsNone(run["attempted_at"])
            self.assertIsNone(run["evidence"])
            self.assertIsNone(self.store.get_kv("spawn:failed"))
            self.assertIn("pre-spawn session snapshot failed; spawn not sent: fixture session-list 503", run["detail"])
            self.assertFalse(any(method == "POST" for method, _, _ in self.hub.calls))
            self.core.dispatch(self.root_task(2), "next-owner", "Own", spawn=self.spawn())
            self.core._advance_run(self.store.run("next-owner"), lambda: {})
            self.assertEqual(self.store.run("next-owner")["state"], "queued")
            self.assertEqual(self.store.run("failed")["state"], "pending")
            self.core.tick()
        self.assertEqual(self.store.run("failed")["state"], "queued")
        self.assertNotEqual(self.store.run("failed")["session_id"], self.store.run("next-owner")["session_id"])
        self.assertEqual(sum(call[1].endswith("/spawn") for call in self.hub.calls), 2)

    def test_release_requires_unbound_spawning_run_existing_receipt_and_absent_snapshot(self):
        self.core.dispatch(self.root_task(), "owner", "Own", spawn=self.spawn())
        self.assertFalse(self.store.release_spawn("owner", detail="not started"))
        self.store.set_run("owner", state="spawning", attempted_at=self.clock())
        self.assertIsNone(self.store.spawn_receipt("owner"))
        self.assertFalse(self.store.release_spawn("owner", detail="missing receipt"))
        self.store.set_run("owner", state="pending", attempted_at=None)
        self.store.begin_spawn("owner", at=self.clock())
        self.assertIsNone(self.store.run("owner")["evidence"])
        self.assertEqual(self.store.run("owner")["state"], "spawning")
        self.assertEqual(self.store.spawn_receipt("owner"), {})
        self.store.set_spawn_receipt("owner", spawn_before_session_ids=[])
        self.assertFalse(self.store.release_spawn("owner", detail="snapshot already saved"))
        self.assertEqual(self.store.run("owner")["state"], "spawning")
        self.store.bind_session("owner", "bound")
        self.assertFalse(self.store.release_spawn("owner", detail="already bound"))
        self.assertEqual(self.store.run("owner")["session_id"], "bound")

    def test_uncertain_native_spawn_is_never_released(self):
        self.core.dispatch(self.root_task(), "owner", "Own", spawn=self.spawn())
        self.hub.spawn_mode = "lost-before"
        self.core.tick()
        run = self.store.run("owner")
        receipt = self.store.spawn_receipt("owner")
        self.assertEqual(run["state"], "needs-human")
        self.assertIn("spawn_before_session_ids", receipt)
        self.assertTrue(receipt["spawn_response_finished"])
        self.assertFalse(self.store.release_spawn("owner", detail="uncertain"))
        self.assertEqual(self.store.run("owner"), run)
        self.assertEqual(self.store.spawn_receipt("owner"), receipt)
        self.core.dispatch(self.root_task(2), "next-owner", "Own", spawn=self.spawn())
        self.core.tick()
        self.assertEqual(self.store.run("next-owner")["state"], "pending")
        self.assertEqual(sum(call[1].endswith("/spawn") for call in self.hub.calls), 1)

    def test_old_directory_index_is_removed_on_open(self):
        self.store.conn.execute("CREATE UNIQUE INDEX spawn_directory ON runs(directory) WHERE spawn IS NOT NULL")
        with Store(self.base / "ledger.sqlite") as reopened:
            indexes = {row[0] for row in reopened.conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
            self.assertNotIn("spawn_directory", indexes)

    def test_owners_and_readers_share_root_but_active_coders_do_not(self):
        for number in (1, 2):
            self.core.dispatch(self.root_task(number), f"owner-{number}", "Own", spawn=self.spawn())
        for number, kind in ((3, "cross_reviewer"), (4, "advisor"), (5, "worktree_coder"), (6, "worktree_coder")):
            child = self.core.add_task("example/repo", number, parent="example/repo#1", kind=kind)
            if number == 6:
                with self.assertRaisesRegex(ValueError, "active worktree_coder"):
                    self.core.dispatch(child["id"], "coder-6", "Code", spawn=self.spawn())
            else:
                self.core.dispatch(child["id"], f"coder-{number}", "Work", spawn=self.spawn())
        self.store.set_run("coder-5", state="settled")
        self.core.dispatch("example/repo#6", "coder-6", "Code", spawn=self.spawn())
        with self.assertRaisesRegex(ValueError, "active worktree_coder"):
            self.core.dispatch("example/repo#5", "coder-5-followup", "More code")

    def test_writer_mutex_is_transaction_safe_between_connections(self):
        root = self.root_task()
        tasks = [self.core.add_task("example/repo", n, parent=root, kind="worktree_coder")["id"] for n in (2, 3)]
        barrier = threading.Barrier(2)
        def reserve(item):
            with Store(self.base / "ledger.sqlite") as store:
                barrier.wait()
                try:
                    store.reserve_dispatch(item, "writer-" + item[-1], "Code", spawn=self.spawn())
                    return "reserved"
                except ValueError as exc:
                    return str(exc)
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(reserve, tasks))
        self.assertEqual(results.count("reserved"), 1)
        self.assertEqual(sum("active worktree_coder" in value for value in results), 1)
        self.assertEqual(len(self.store.runs()), 1)

    def test_settled_directory_reuse_excludes_old_session_on_lost_response(self):
        first = self.root_task()
        self.core.dispatch(first, "first", "Own", spawn=self.spawn())
        self.core.tick()
        self.store.set_run("first", state="settled")
        self.hub.sessions["s1"]["thinking"] = False
        self.hub.spawn_mode = "lost"
        self.core.dispatch(self.root_task(2), "second", "Own", spawn=self.spawn())
        self.core.tick()
        self.assertEqual(self.store.run("second")["session_id"], "s2")
        self.assertEqual(self.store.spawn_receipt("second")["spawn_before_session_ids"], ["s1"])
        self.assertEqual(len([call for call in self.hub.calls if call[1].endswith("/spawn")]), 2)

    def test_two_controllers_serialize_only_spawn_claim_and_never_adopt_each_other(self):
        for number in (1, 2):
            self.core.dispatch(self.root_task(number), f"owner-{number}", "Own", spawn=self.spawn())
        self.hub.add_session("preexisting", path=str(self.root))
        self.hub.spawn_mode = "lost"
        native = self.hub.request
        with Store(self.base / "ledger.sqlite") as reopened:
            other = self.controller(reopened)
            def overlapping(method, path, body=None):
                if path.endswith("/spawn"):
                    receipt = reopened.spawn_receipt("owner-1")
                    self.assertEqual(receipt["spawn_before_session_ids"], ["preexisting"])
                    # Both another pending Owner and another observer of this
                    # Owner may tick while the HTTP response is outstanding.
                    other._advance_run(reopened.run("owner-2"), lambda: {})
                    other._advance_run(reopened.run("owner-1"), lambda: {})
                    self.assertEqual(reopened.run("owner-2")["state"], "pending")
                    self.assertEqual(reopened.run("owner-1")["state"], "spawning")
                return native(method, path, body)
            with patch.object(self.hub, "request", side_effect=overlapping):
                self.core._advance_run(self.store.run("owner-1"), lambda: {})
            other._advance_run(reopened.run("owner-2"), lambda: {})
        sessions = [self.store.run(f"owner-{number}")["session_id"] for number in (1, 2)]
        self.assertEqual(len(set(sessions)), 2)
        self.assertNotIn("preexisting", sessions)
        self.assertEqual([self.store.run(f"owner-{n}")["state"] for n in (1, 2)], ["queued", "queued"])

    def test_restart_after_remote_spawn_uses_durable_snapshot_without_replay(self):
        self.core.dispatch(self.root_task(), "owner", "Own", spawn=self.spawn())
        self.hub.add_session("old", path=str(self.root))
        self.assertTrue(self.store.begin_spawn("owner", at=self.clock()))
        self.store.set_spawn_receipt("owner", spawn_before_session_ids=["old"])
        created = self.hub.add_session("created", path=str(self.root))
        created["metadata"].update(startedBy="runner", flavor="codex")
        created["createdAt"] = self.clock()
        with Store(self.base / "ledger.sqlite") as reopened:
            self.controller(reopened).tick()
            self.assertEqual(reopened.run("owner")["session_id"], "created")
            self.assertEqual(reopened.run("owner")["state"], "queued")
        self.assertFalse(any(call[1].endswith("/spawn") for call in self.hub.calls))

    def test_ambiguous_difference_blocks_next_spawn_and_adopts_nothing(self):
        for number in (1, 2):
            self.core.dispatch(self.root_task(number), f"owner-{number}", "Own", spawn=self.spawn())
        self.hub.spawn_mode = "twins"
        self.core.tick()
        self.assertEqual(self.store.run("owner-1")["state"], "needs-human")
        self.assertIsNone(self.store.run("owner-1")["session_id"])
        self.assertEqual(self.store.run("owner-2")["state"], "pending")
        self.assertIsNone(self.store.run("owner-2")["session_id"])
        self.core.tick()
        self.assertEqual(len([call for call in self.hub.calls if call[1].endswith("/spawn")]), 1)

    def test_returned_session_id_disambiguates_unrelated_new_session(self):
        self.core.dispatch(self.root_task(), "owner", "Own", spawn=self.spawn())
        native = self.hub.request
        def extra_session(method, path, body=None):
            response = native(method, path, body)
            if path.endswith("/spawn"):
                self.hub.add_session("unrelated", path=str(self.root))
            return response
        with patch.object(self.hub, "request", side_effect=extra_session):
            self.core.tick()
        self.assertEqual(self.store.run("owner")["session_id"], "s1")

    def test_stale_competing_readback_cannot_corrupt_an_already_bound_spawn(self):
        self.core.dispatch(self.root_task(), "owner", "Own", spawn=self.spawn())
        self.store.begin_spawn("owner", at=self.clock())
        self.store.set_spawn_receipt("owner", spawn_before_session_ids=[], spawn_response_finished=True)
        created = self.hub.add_session("created", path=str(self.root))
        created["metadata"].update(startedBy="runner", flavor="codex")
        created["createdAt"] = self.clock()
        stale = self.store.run("owner")
        with Store(self.base / "ledger.sqlite") as reopened:
            other = self.controller(reopened)
            self.assertTrue(self.core._resolve_spawn(stale))
            self.assertFalse(other._resolve_spawn(stale))
            self.assertEqual(reopened.run("owner")["state"], "pending")
            self.assertEqual(reopened.run("owner")["session_id"], "created")

    def test_restart_without_pre_spawn_snapshot_never_adopts_existing_session(self):
        self.core.dispatch(self.root_task(), "owner", "Own", spawn=self.spawn())
        self.store.begin_spawn("owner", at=self.clock())
        self.assertEqual(self.store.spawn_receipt("owner"), {})
        self.hub.add_session("unrelated", path=str(self.root))
        with Store(self.base / "ledger.sqlite") as reopened:
            core = self.controller(reopened)
            core.tick()
            self.assertEqual(reopened.run("owner")["state"], "spawning")
            self.assertIsNone(reopened.run("owner")["session_id"])
            self.assertIn("missing durable pre-spawn", reopened.run("owner")["detail"])
            self.core.dispatch(self.root_task(2), "next-owner", "Own", spawn=self.spawn())
            self.clock.advance(RECONCILE_DEADLINE_MS)
            core.tick()
            self.assertEqual(reopened.run("owner")["state"], "needs-human")
            self.assertIn("missing durable pre-spawn", reopened.run("owner")["detail"])
            self.assertEqual(reopened.run("next-owner")["state"], "pending")
            self.assertIsNone(reopened.run("next-owner")["session_id"])
        self.assertFalse(any(call[1].endswith("/spawn") for call in self.hub.calls))

    def test_legacy_spawn_without_receipt_needs_human_immediately(self):
        self.core.dispatch(self.root_task(), "owner", "Own", spawn=self.spawn())
        self.store.set_run("owner", state="spawning", attempted_at=self.clock())
        self.assertIsNone(self.store.spawn_receipt("owner"))
        self.core.tick()
        self.assertEqual(self.store.run("owner")["state"], "needs-human")
        self.assertIn("missing durable pre-spawn", self.store.run("owner")["detail"])
        self.assertFalse(any(call[1].endswith("/spawn") for call in self.hub.calls))
