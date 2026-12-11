import subprocess
import tempfile
import unittest
from pathlib import Path

from v2.controller import Controller
from v2.hapi_client import HapiClient
from v2.github_sync import GithubSync
from v2.reclaim import Kinds, Reclaimer
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub


class ReclaimTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name) / "repo"
        self.repo.mkdir()
        self.git("init", "-b", "main")
        self.git("-c", "user.name=Test", "-c", "user.email=test@example.org", "commit", "--allow-empty", "-m", "base")
        self.worktree = Path(self.tmp.name) / "worktree"
        self.git("worktree", "add", "-b", "run-branch", str(self.worktree))
        self.fake = FakeHub(Clock())
        self.session = self.fake.add_session(path=str(self.worktree))
        self.session.update(active=False)
        self.session["metadata"]["lifecycleState"] = "archived"
        self.origin = {
            "id": "run-1", "session_id": "s1", "directory": str(self.worktree), "machine_id": "m1",
            "stopped_at": 100, "resources": {"worktree": {
                "repo": str(self.repo), "path": str(self.worktree),
                "branch": "run-branch", "merged_into": "refs/heads/main",
            }},
        }
        self.reclaimer = Reclaimer(Kinds(), local_machine_id="m1")

    def git(self, *args):
        return subprocess.run(["git", "-C", str(self.repo), *args], check=True, capture_output=True, text=True)

    def attach_manual(self):
        store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(store.close)
        core = Controller(store, HapiClient(self.fake), clock=self.fake.clock, reclaimer=self.reclaimer, project_roots_strict=False)
        root = core.add_task("example/repo", 1)
        child = core.add_task("example/repo", 2, parent=root["id"], kind="manual_attached", title="Manual")
        core.attach_manual(child["id"], "manual1", "s1", resources=self.origin["resources"])
        return core, store, child["id"]

    def test_controller_manual_close_reclaim_uses_archived_owned_stop(self):
        core, store, task_id = self.attach_manual()
        self.assertIsNone(store.origin(task_id)["stopped_at"])
        core.close(task_id, reclaim=True)
        core.tick()
        core.tick()
        origin = store.origin(task_id)
        self.assertEqual(store.task(task_id)["state"], "closed")
        self.assertIsNotNone(origin["stopped_at"])
        self.assertEqual(origin["reclaim_result"]["state"], "reclaimed")
        self.assertFalse(self.worktree.exists())
        self.assertNotIn("run-branch", self.git("branch", "--list").stdout)
        self.assertFalse(any("/archive" in call[1] for call in self.fake.calls))

    def test_controller_manual_close_without_reclaim_retains_worktree(self):
        core, store, task_id = self.attach_manual()
        core.close(task_id)
        core.tick()
        core.tick()
        origin = store.origin(task_id)
        self.assertEqual(store.task(task_id)["state"], "closed")
        self.assertIsNone(origin["stopped_at"])
        self.assertEqual(origin["reclaim_result"]["state"], "retained")
        self.assertTrue(self.worktree.exists())
        self.assertIn("run-branch", self.git("branch", "--list").stdout)
        self.assertFalse(any("/archive" in call[1] for call in self.fake.calls))

    def test_authoritative_close_preserves_worktree_and_explicit_reclaim_retains_dirty_files(self):
        store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(store.close)
        gh = FakeGh()
        gh.add_issue(1, "Root")
        gh.add_issue(2, "Child")
        core = Controller(store, HapiClient(self.fake), GithubSync(store, gh), clock=self.fake.clock,
                          reclaimer=self.reclaimer, project_roots_strict=False)
        root = core.add_task("example/repo", 1)["id"]
        child = core.add_task("example/repo", 2, parent=root, kind="worktree_coder")["id"]
        core.dispatch(child, "writer", "Work", spawn={"agent": "codex", "machine": "m1",
                      "directory": str(self.worktree)}, resources=self.origin["resources"])
        core.tick()
        dirty = self.worktree / "dirty.txt"
        dirty.write_text("preserve local work")
        gh.close_issue(2)
        core.reconcile_issue_close(child)
        core.tick()
        self.assertEqual(store.task(child)["state"], "closed")
        self.assertIsNotNone(store.origin(child)["stopped_at"])
        self.assertIsNone(store.origin(child)["reclaim_result"])
        self.assertEqual(dirty.read_text(), "preserve local work")
        core.reclaim(child)
        core.tick()
        receipt = store.origin(child)["reclaim_result"]
        self.assertEqual(receipt["state"], "retained")
        self.assertIn("dirty", receipt["detail"])
        self.assertEqual(dirty.read_text(), "preserve local work")
        self.assertIn("run-branch", self.git("branch", "--list").stdout)

    def test_manual_default_preserves_workspace(self):
        self.assertEqual(self.reclaimer.reclaim("manual_attached", self.origin, self.session)["state"], "retained")
        self.assertTrue(self.worktree.exists())

    def test_dirty_worktree_preserves_branch_and_files(self):
        (self.worktree / "dirty.txt").write_text("not committed")
        self.assertEqual(self.reclaimer.reclaim("worktree_coder", self.origin, self.session, explicit=True)["state"], "retained")
        self.assertEqual((self.worktree / "dirty.txt").read_text(), "not committed")
        self.assertIn("run-branch", self.git("branch", "--list").stdout)

    def test_clean_worktree_only_after_verified_stop(self):
        self.session.update(active=True)
        self.assertEqual(self.reclaimer.reclaim("worktree_coder", self.origin, self.session, explicit=True)["state"], "retained")
        self.assertTrue(self.worktree.exists())
        self.session.update(active=False)
        self.assertEqual(self.reclaimer.reclaim("worktree_coder", self.origin, self.session, explicit=True)["state"], "reclaimed")
        self.assertFalse(self.worktree.exists())
        self.assertNotIn("run-branch", self.git("branch", "--list").stdout)

    def test_host_op_temp_directory_must_belong_to_run(self):
        root = Path(self.tmp.name) / "temporary"
        root.mkdir()
        directory = root / "run-1"
        directory.mkdir()
        (directory / "cocodb_run").write_text("different")
        other = root / "keep"
        other.mkdir()
        self.origin["resources"] = {"temporary_dir": str(directory)}
        reclaim = Reclaimer(Kinds(), temporary_root=root, local_machine_id="m1")
        self.assertEqual(reclaim.reclaim("host_ops", self.origin, self.session, explicit=True)["state"], "retained")
        (directory / "cocodb_run").write_text("run-1")
        self.assertEqual(reclaim.reclaim("host_ops", self.origin, self.session, explicit=True)["state"], "reclaimed")
        self.assertFalse(directory.exists())
        self.assertTrue(other.exists())

    def test_labelled_docker_cleanup_uses_only_the_run(self):
        containers = ["abc123"]
        calls = []

        def command(args):
            calls.append(args)
            if args[:2] == ["docker", "ps"]:
                self.assertIn("label=cocodb_run=run-1", args)
                return subprocess.CompletedProcess(args, 0, "\n".join(containers), "")
            if args[:2] == ["docker", "inspect"]:
                self.assertEqual(args[-1], "abc123")
                return subprocess.CompletedProcess(args, 0, "run-1\n", "")
            if args[:2] == ["docker", "rm"]:
                self.assertEqual(args, ["docker", "rm", "-f", "abc123"])
                containers.clear()
                return subprocess.CompletedProcess(args, 0, "", "")
            self.fail(f"unexpected command: {args}")

        self.origin["resources"] = {"docker": True}
        reclaimer = Reclaimer(Kinds(), local_machine_id="m1", command=command)
        self.assertEqual(reclaimer.reclaim("host_ops", self.origin, self.session, explicit=True)["state"], "reclaimed")
        self.assertEqual(len(calls), 4)
        self.assertEqual(containers, [])

    def test_other_machine_never_reclaims_local_worktree(self):
        reclaim = Reclaimer(Kinds(), local_machine_id="different-machine")
        self.assertEqual(reclaim.reclaim("worktree_coder", self.origin, self.session, explicit=True)["state"], "retained")
        self.assertTrue(self.worktree.exists())
