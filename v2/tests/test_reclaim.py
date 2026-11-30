import subprocess
import tempfile
import unittest
from pathlib import Path

from v2.reclaim import Kinds, Reclaimer
from v2.tests.fakes import Clock, FakeHub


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
