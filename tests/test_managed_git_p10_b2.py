"""Fixed slot leases, offline bundles and explicit subproject registrations."""
from contextlib import closing
import hashlib
import base64
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import unittest
from unittest import mock

from bridge import bridge_daemon as daemon, cli, daemon_client, fs_helper, journal
from test_managed_git import ManagedGitTests as _ManagedGitTests, TASK


class P10B2Tests(unittest.TestCase):
    setUp = _ManagedGitTests.setUp
    git = _ManagedGitTests.git
    helper = _ManagedGitTests.helper
    request = _ManagedGitTests.request
    acquire = _ManagedGitTests.acquire
    commit_params = _ManagedGitTests.commit_params

    def configure(self, **updates):
        config = json.loads(self.config.read_text())
        config["repos"]["test"].update(updates)
        self.config.write_text(json.dumps(config))
        return config

    def pool_config(self, slots=2):
        self.configure(kind="monorepo_pool", max_slots=slots, min_free_gb=0)

    def remote_config(self):
        remote = self.root / "remote.git"
        self.git("init", "--bare", str(remote), cwd=self.root)
        self.configure(remote_url=str(remote))
        return remote

    def assert_failed_operation(self, request_id, code):
        with closing(journal.connect(self.path)) as conn:
            row = conn.execute("SELECT * FROM git_operations WHERE request_id=?", (request_id,)).fetchone()
        self.assertEqual(row["status"], "failed")
        self.assertEqual(json.loads(row["result_json"])["error_code"], code)

    def test_pool_release_reuses_directory_and_retains_progress(self):
        self.pool_config(1)
        first = self.acquire()
        path = Path(first["worktree"])
        self.assertEqual(path, self.pool / "test/slot-1")
        self.assertEqual(path.stat().st_mode & 0o777, 0o700)
        (path / "file").write_text("progress\n")
        commit = self.request("git.commit", self.commit_params(first))["result"]
        inode = path.stat().st_ino
        released = self.request("worktree.release", {"lease_id": first["lease_id"]})
        self.assertTrue(released["result"]["branch_retained"])
        self.assertTrue(path.is_dir())
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=path), commit["new_oid"])
        self.assertEqual(subprocess.run(["git", "-C", str(path), "symbolic-ref", "--quiet", "HEAD"], capture_output=True).returncode, 1)
        real_run = fs_helper.ManagedGit.run
        calls = []
        def run(instance, cwd, *args, **kwargs):
            calls.append(args)
            return real_run(instance, cwd, *args, **kwargs)
        with mock.patch.object(fs_helper.ManagedGit, "run", new=run), mock.patch.object(fs_helper.shutil, "disk_usage", side_effect=AssertionError("reused slot checks no new allocation")):
            second = self.acquire(branch="agent/next")
        self.assertEqual(first["worktree"], second["worktree"])
        self.assertTrue(second["slot_reused"])
        self.assertEqual(path.stat().st_ino, inode)
        self.assertFalse(any(args[:2] == ("worktree", "add") for args in calls))
        self.assertEqual(self.git("rev-parse", "agent/task"), commit["new_oid"])
        self.assertEqual(self.request("worktree.release", {"lease_id": second["lease_id"]})["status"], "ok")
        resumed = self.acquire()
        self.assertTrue(resumed["resumed"])
        self.assertEqual(resumed["head_oid"], commit["new_oid"])
        self.assertEqual(resumed["previous_lease_id"], first["lease_id"])

    def test_pool_exhausted_unknown_counts_and_failed_replay(self):
        self.pool_config()
        first = self.acquire(branch="agent/one")
        second = self.acquire(branch="agent/two")
        self.assertEqual(second["slot_name"], "slot-2")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE worktree_leases SET status='unknown' WHERE lease_id=?", (first["lease_id"],))
        params = {"repo_id": "test", "branch": "agent/three", "work_item_id": "item", "request_id": "full"}
        for _ in range(2):
            self.assertEqual(self.request("worktree.acquire", params)["error_code"], "pool_exhausted")
        self.assert_failed_operation("full", "pool_exhausted")
        self.assertFalse((self.pool / "test/slot-3").exists())

    def test_standard_capacity_and_disk_defaults_overrides(self):
        self.configure(max_slots=1)
        first = self.acquire()
        response = self.request("worktree.acquire", {"repo_id": "test", "branch": "agent/full", "work_item_id": "item", "request_id": "standard-full"})
        self.assertEqual(response["error_code"], "pool_exhausted")
        self.assert_failed_operation("standard-full", "pool_exhausted")
        self.request("worktree.release", {"lease_id": first["lease_id"]})
        low = shutil._ntuple_diskusage(100, 99, 1)
        with mock.patch.object(fs_helper.shutil, "disk_usage", return_value=low):
            response = self.request("worktree.acquire", {"repo_id": "test", "branch": "agent/low", "work_item_id": "item", "request_id": "disk"})
        self.assertEqual(response["error_code"], "disk_space_low")
        self.assert_failed_operation("disk", "disk_space_low")
        self.assertFalse((self.pool / "test" / response.get("lease_id", "absent")).exists())
        config = json.loads(self.config.read_text())
        self.assertEqual(fs_helper.repo_limits(config, {"kind": "standard"})[0], 6)
        config["min_free_gb"] = 5
        self.assertEqual(fs_helper.repo_limits(config, config["repos"]["test"])[1], 5)
        config["repos"]["test"]["min_free_gb"] = 0
        self.assertEqual(fs_helper.repo_limits(config, config["repos"]["test"])[1], 0)

    def test_pool_dirty_release_and_dirty_reuse_fail_closed(self):
        self.pool_config(1)
        lease = self.acquire()
        path = Path(lease["worktree"])
        (path / "file").write_text("dirty")
        (path / "untracked").write_text("scratch")
        self.assertEqual(self.request("worktree.release", {"lease_id": lease["lease_id"]})["error_code"], "worktree_dirty")
        self.assertEqual(self.request("worktree.release", {"lease_id": lease["lease_id"], "allow_dirty": True})["status"], "ok")
        self.assertEqual((path / "file").read_text(), "base\n")
        self.assertFalse((path / "untracked").exists())
        (path / "foreign").write_text("foreign")
        response = self.request("worktree.acquire", {"repo_id": "test", "branch": "agent/next", "work_item_id": "item"})
        self.assertEqual(response["error_code"], "worktree_dirty")
        self.assertTrue((path / "foreign").exists())

    def test_pool_cross_task_retained_branch_still_denied(self):
        self.pool_config(1)
        lease = self.acquire()
        self.request("worktree.release", {"lease_id": lease["lease_id"]})
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE worktree_leases SET task_ref='org/repo#2' WHERE lease_id=?", (lease["lease_id"],))
        response = self.request("worktree.acquire", {"repo_id": "test", "branch": "agent/task", "work_item_id": "item", "request_id": "cross-task"})
        self.assertEqual(response["error_code"], "branch_denied")
        self.assert_failed_operation("cross-task", "branch_denied")

    def test_pool_release_and_reuse_never_execute_attribute_filters(self):
        self.pool_config(1)
        lease = self.acquire()
        path = Path(lease["worktree"])
        marker = self.root / "filter-executed"
        (path / ".gitattributes").write_text("* filter=pwn\n")
        result = self.request("git.commit", self.commit_params(lease, paths=[".gitattributes"]))
        self.assertEqual(result["status"], "ok", result)
        self.git("config", "extensions.worktreeConfig", "true")
        for cwd, scope in ((self.repo, "--local"), (path, "--worktree")):
            for kind in ("clean", "smudge"):
                self.git("config", scope, "filter.pwn." + kind, f"touch '{marker}'; cat", cwd=cwd)
        (path / "file").write_text("dirty\n")
        released = self.request("worktree.release", {"lease_id": lease["lease_id"], "allow_dirty": True})
        self.assertEqual(released["status"], "ok", released)
        self.assertFalse(marker.exists())
        reused = self.acquire(branch="agent/safe-reuse")
        self.assertTrue(reused["slot_reused"])
        self.assertFalse(marker.exists())

    def test_pool_reuse_detaches_at_requested_base_before_branch_creation(self):
        self.pool_config(1)
        lease = self.acquire()
        self.request("worktree.release", {"lease_id": lease["lease_id"]})
        self.git("commit", "--allow-empty", "-m", "advance main")
        advanced = self.git("rev-parse", "HEAD")
        real_run = fs_helper.ManagedGit.run
        calls = []
        def run(instance, cwd, *args, **kwargs):
            calls.append(args)
            return real_run(instance, cwd, *args, **kwargs)
        with mock.patch.object(fs_helper.ManagedGit, "run", new=run):
            fresh = self.acquire(branch="agent/advanced", base_ref=advanced)
        self.assertEqual(fresh["head_oid"], advanced)
        self.assertEqual(fresh["base_oid"], advanced)
        detached = calls.index(("checkout", "--detach", advanced))
        created = next(i for i, args in enumerate(calls) if args[:2] == ("update-ref", "--stdin"))
        self.assertLess(detached, created)
        self.request("worktree.release", {"lease_id": fresh["lease_id"]})
        stale = self.acquire(branch="agent/old-base", base_ref=self.base)
        self.assertEqual(stale["head_oid"], self.base)
        self.assertNotEqual(stale["head_oid"], advanced)

    def test_push_ref_denial_precedes_all_git_object_lookups(self):
        config = json.loads(self.config.read_text())
        managed = fs_helper.ManagedGit(config, "test")
        for branch in ("refs/tags/v1", "HEAD", "refs/remotes/origin/x"):
            with self.subTest(branch=branch), mock.patch.object(managed, "run", side_effect=AssertionError("git lookup")):
                with self.assertRaisesRegex(fs_helper.Error, "branch_denied"):
                    managed.bundle_export({"branch": branch})
            with mock.patch.object(daemon, "_git_helper", side_effect=AssertionError("helper lookup")), \
                    mock.patch.object(daemon.subprocess, "run", side_effect=AssertionError("git lookup")):
                with self.assertRaisesRegex(fs_helper.Error, "branch_denied"):
                    daemon._push_bundle({"branch": branch}, config["repos"]["test"], config)

    def test_bounded_bundle_excludes_remote_base_and_maintainer_messages(self):
        # A large base is already on the remote. Only our tiny change fits the cap.
        (self.repo / "large").write_bytes(os.urandom(100000))
        self.git("add", "large")
        self.git("commit", "-m", "Generated-by: Codex")
        base = self.git("rev-parse", "HEAD")
        remote = self.remote_config()
        self.git("push", str(remote), "main:main")
        lease = self.acquire()
        work = Path(lease["worktree"])
        (work / "file").write_text("our tiny change\n")
        committed = self.request("git.commit", self.commit_params(lease, old_oid=base))
        self.assertEqual(committed["status"], "ok", committed)
        self.configure(max_bundle_bytes=8192)
        real_export = fs_helper.ManagedGit.bundle_export
        exports = []
        def export(instance, params):
            value = real_export(instance, params)
            exports.append((params, base64.b64decode(value["bundle_base64"])))
            return value
        with mock.patch.object(fs_helper.ManagedGit, "bundle_export", new=export):
            pushed = self.request("git.push", {"lease_id": lease["lease_id"]})
        self.assertEqual(pushed["status"], "ok", pushed)
        self.assertEqual(exports[0][0]["prerequisite_oid"], base)
        self.assertIn(("-" + base).encode(), exports[0][1].split(b"\n\n", 1)[0])
        self.assertLess(len(exports[0][1]), 8192)
        self.assertEqual(self.git("rev-parse", "agent/task", cwd=remote), committed["result"]["new_oid"])

    def test_fresh_remote_fallback_and_size_check_before_bundle_creation(self):
        remote = self.remote_config()
        lease = self.acquire()
        work = Path(lease["worktree"])
        (work / "file").write_bytes(os.urandom(100000))
        commit = self.request("git.commit", self.commit_params(lease))
        self.assertEqual(commit["status"], "ok", commit)
        self.configure(max_bundle_bytes=8192)
        real_run = fs_helper.ManagedGit.run
        calls = []
        def run(instance, cwd, *args, **kwargs):
            calls.append(args)
            if args[:2] == ("bundle", "create"):
                self.fail("oversized bundle must be rejected before writing")
            return real_run(instance, cwd, *args, **kwargs)
        with mock.patch.object(fs_helper.ManagedGit, "run", new=run):
            denied = self.request("git.push", {"lease_id": lease["lease_id"]})
        self.assertEqual(denied["error_code"], "bundle_too_large", denied)
        self.assertIn(("rev-list", "--objects", "--disk-usage", "refs/heads/agent/task"), calls)
        self.assertEqual(self.git("for-each-ref", cwd=remote), "")
        self.configure(max_bundle_bytes=16777216)
        pushed = self.request("git.push", {"lease_id": lease["lease_id"]})
        self.assertEqual(pushed["status"], "ok", pushed)
        self.assertTrue(pushed["result"]["create_only"])
        self.assertEqual(self.git("rev-parse", "agent/task", cwd=remote), commit["result"]["new_oid"])

    def test_monorepo_pool_refuses_empty_remote_full_ancestry_export(self):
        remote = self.root / "empty-mono-remote.git"
        subprocess.run(["git", "init", "--bare", str(remote)], check=True, capture_output=True)
        self.configure(kind="monorepo_pool", max_slots=2, remote_url=str(remote), max_bundle_bytes=16777216)
        lease = self.acquire()
        work = Path(lease["worktree"])
        (work / "file").write_text("tiny monorepo edit\n")
        commit = self.request("git.commit", self.commit_params(lease))
        self.assertEqual(commit["status"], "ok", commit)
        with mock.patch.object(fs_helper.ManagedGit, "bundle_export", side_effect=AssertionError("must refuse before export")):
            denied = self.request("git.push", {"lease_id": lease["lease_id"]})
        self.assertEqual(denied["error_code"], "bundle_too_large", denied)
        # Once main exists on remote, bounded push succeeds with a tiny bundle.
        self.git("push", str(remote), "main:main")
        pushed = self.request("git.push", {"lease_id": lease["lease_id"]})
        self.assertEqual(pushed["status"], "ok", pushed)
        self.assertLess(pushed["result"]["size_bytes"], 4096)
        self.assertEqual(self.git("rev-parse", "agent/task", cwd=remote), commit["result"]["new_oid"])

    def test_non_ancestor_push_requires_explicit_opt_in_and_audit(self):
        remote = self.remote_config()
        lease = self.acquire()
        tree = self.git("rev-parse", "HEAD^{tree}")
        unrelated = self.git("commit-tree", tree, input="unrelated remote history\n")
        self.git("push", str(remote), unrelated + ":refs/heads/agent/task")
        params = {"lease_id": lease["lease_id"], "expected_remote_oid": unrelated}
        denied = self.request("git.push", {**params, "request_id": "non-ancestor"})
        self.assertEqual(denied["error_code"], "cas_conflict", denied)
        self.assert_failed_operation("non-ancestor", "cas_conflict")
        self.assertEqual(self.git("rev-parse", "agent/task", cwd=remote), unrelated)
        pushed = self.request("git.push", {**params, "allow_non_fast_forward": True, "request_id": "explicit-rewrite"})
        self.assertEqual(pushed["status"], "ok", pushed)
        self.assertTrue(pushed["result"]["allow_non_fast_forward"])
        self.assertEqual(self.git("rev-parse", "agent/task", cwd=remote), self.base)
        with closing(journal.connect(self.path)) as conn:
            rows = conn.execute("SELECT request_id,result_json FROM git_operations WHERE action='git.push'").fetchall()
        audits = {row["request_id"]: json.loads(row["result_json"]) for row in rows}
        self.assertFalse(audits["non-ancestor"]["allow_non_fast_forward"])
        self.assertTrue(audits["explicit-rewrite"]["allow_non_fast_forward"])

    def secondary_auth(self):
        auth = {"task_ref": TASK, "owner_epoch": 2, "hapi_session_id": "secondary", "credential": "secondary-secret"}
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO secondary_owner_slots VALUES (?,?,?,?,?,?,?,?)", (TASK, 2, "secondary", "secondary-native", "secondary-op", "ready", 1, None))
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,native_session_id,operation_id,started_at,credential_hash,slot_role,role) VALUES (?,?,?,?,?,?,?,?,?)", (TASK, 2, "secondary", "secondary-native", "secondary-op", 1, hashlib.sha256(auth["credential"].encode()).hexdigest(), "secondary_owner", "secondary_owner"))
        return auth

    def test_audit_missing_orphan_unknown_and_human_worktrees_read_only(self):
        lease = self.acquire(operation_id="worker-op")
        orphan = self.pool / "test/orphan"
        human = self.root / "human"
        self.git("worktree", "add", "--detach", str(orphan), self.base)
        self.git("worktree", "add", "--detach", str(human), self.base)
        self.git("worktree", "lock", str(lease["worktree"]))
        shutil.rmtree(lease["worktree"])
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE worktree_leases SET status='unknown' WHERE lease_id=?", (lease["lease_id"],))
        before = self.git("worktree", "list", "--porcelain")
        for auth in (self.auth, self.secondary_auth()):
            response = self.request("worktree.audit", {"repo_id": "test"}, auth)
            self.assertEqual(response["status"], "ok", response)
            result = response["result"]
            self.assertEqual([row["lease_id"] for row in result["missing_on_disk"]], [lease["lease_id"]])
            self.assertEqual([row["lease_id"] for row in result["unknown_leases"]], [lease["lease_id"]])
            self.assertEqual([row["worktree"] for row in result["orphaned_managed"]], [str(orphan)])
        self.assertEqual(self.git("worktree", "list", "--porcelain"), before)
        self.assertTrue(human.is_dir())
        self.assertTrue(orphan.is_dir())
        self.assertEqual(self.request("worktree.audit", auth=self.worker_auth)["error_code"], "worker_scope_denied")

    def test_push_real_bundle_remote_cas_and_request_replay(self):
        remote = self.remote_config()
        lease = self.acquire()
        params = {"lease_id": lease["lease_id"], "expected_head": self.base, "expected_remote_oid": "", "request_id": "push-first"}
        first = self.request("git.push", params)
        self.assertEqual(first["status"], "ok", first)
        self.assertTrue(first["result"]["pushed"])
        self.assertEqual(self.git("rev-parse", "refs/heads/agent/task", cwd=remote), self.base)
        self.assertEqual(self.git("for-each-ref", "--format=%(refname)", cwd=remote), "refs/heads/agent/task")
        with mock.patch.object(daemon, "_push_bundle", side_effect=AssertionError("replay must not push")):
            self.assertEqual(self.request("git.push", params), first)
        (Path(lease["worktree"]) / "file").write_text("updated")
        new = self.request("git.commit", self.commit_params(lease))["result"]["new_oid"]
        conflict = self.request("git.push", {"lease_id": lease["lease_id"], "expected_remote_oid": "0" * 40, "request_id": "push-conflict"})
        self.assertEqual(conflict["error_code"], "cas_conflict", conflict)
        self.assert_failed_operation("push-conflict", "cas_conflict")
        self.assertEqual(self.git("rev-parse", "refs/heads/agent/task", cwd=remote), self.base)
        self.request("worktree.release", {"lease_id": lease["lease_id"]})
        final = self.request("git.push", {"repo_id": "test", "branch": "agent/task", "expected_remote_oid": self.base})
        self.assertEqual(final["status"], "ok", final)
        self.assertEqual(self.git("rev-parse", "refs/heads/agent/task", cwd=remote), new)

    def test_push_owner_scope_protected_refs_and_no_force(self):
        self.remote_config()
        lease = self.acquire(operation_id="worker-op")
        params = {"lease_id": lease["lease_id"]}
        self.assertEqual(self.request("git.push", params, self.worker_auth)["error_code"], "worker_scope_denied")
        self.assertEqual(self.request("git.push", params, self.secondary_auth())["error_code"], "secondary_owner_forbidden")
        self.assertEqual(self.request("git.push", {**params, "force": True})["error_code"], "invalid_request")
        for branch in ("main", "master", "refs/tags/v1", "HEAD", "refs/remotes/origin/x"):
            result = self.helper("git.bundle_export", {"repo_id": "test", "branch": branch})
            self.assertEqual(result["error_code"], "branch_denied")
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE worktree_leases SET branch=? WHERE lease_id=?", (branch, lease["lease_id"]))
            self.assertEqual(self.request("git.push", params)["error_code"], "branch_denied")

    def test_bundle_size_expected_head_and_trace_guards(self):
        self.remote_config()
        lease = self.acquire()
        response = self.request("git.push", {"lease_id": lease["lease_id"], "expected_head": "1" * 40, "request_id": "bad-head"})
        self.assertEqual(response["error_code"], "cas_conflict")
        self.assert_failed_operation("bad-head", "cas_conflict")
        self.configure(max_bundle_bytes=1)
        response = self.request("git.push", {"lease_id": lease["lease_id"], "request_id": "too-large"})
        self.assertEqual(response["error_code"], "bundle_too_large")
        self.assert_failed_operation("too-large", "bundle_too_large")
        self.configure(max_bundle_bytes=16777216)
        self.git("-c", "user.name=Test User", "-c", "user.email=test@example.test", "commit", "--allow-empty", "-m", "change\n\nCo-Authored-By: Contributor <contributor@example.test>", cwd=Path(lease["worktree"]))
        response = self.request("git.push", {"lease_id": lease["lease_id"], "request_id": "trace"})
        self.assertEqual(response["error_code"], "message_denied")
        self.assert_failed_operation("trace", "message_denied")

    def test_bundle_integrity_and_unconfigured_remote(self):
        lease = self.acquire()
        response = self.request("git.push", {"lease_id": lease["lease_id"], "request_id": "no-remote"})
        self.assertEqual(response["error_code"], "push_remote_unconfigured")
        self.assert_failed_operation("no-remote", "push_remote_unconfigured")
        self.remote_config()
        config = json.loads(self.config.read_text())
        params = {"repo_id": "test", "branch": "agent/task"}
        exported = self.helper("git.bundle_export", params)["result"]
        for updates in ({"sha256": "0" * 64}, {"size_bytes": exported["size_bytes"] + 1}, {"bundle_base64": "invalid"}, {"head_oid": "invalid"}):
            with mock.patch.object(daemon, "_git_helper", return_value={**exported, **updates}):
                with self.assertRaisesRegex(daemon.Error, "bundle_invalid"):
                    daemon._push_bundle(params, config["repos"]["test"], config)
        self.configure(remote_repo="other/project", remote_url="https://github.com/unregistered/project.git")
        self.assertEqual(self.request("git.push", {"lease_id": lease["lease_id"]})["error_code"], "push_remote_unconfigured")

    def test_android_subproject_checkout_and_registered_scope(self):
        android = self.root / "android"
        sub = android / "frameworks/base"
        git_dir = android / ".repo/projects/frameworks/base.git"
        git_dir.parent.mkdir(parents=True)
        sub.parent.mkdir(parents=True)
        self.git("init", "-b", "main", "--separate-git-dir", str(git_dir), str(sub), cwd=self.root)
        self.git("-c", "user.name=Test User", "-c", "user.email=test@example.test", "commit", "--allow-empty", "-m", "initial", cwd=sub)
        self.configure(kind="android_subproject", path=str(sub), git_dir=str(git_dir))
        lease = self.acquire()
        self.assertEqual(self.request("git.status", {"lease_id": lease["lease_id"]})["status"], "ok")
        (Path(lease["worktree"]) / "new").write_text("new\n")
        response = self.request("git.commit", {"lease_id": lease["lease_id"], "paths": ["new"], "old_oid": lease["head_oid"], "message": "add file"})
        self.assertEqual(response["status"], "ok", response)
        new = response["result"]["new_oid"]
        self.assertEqual(self.request("git.update_ref", {"lease_id": lease["lease_id"], "old_oid": new, "new_oid": new})["status"], "ok")
        self.assertEqual(self.request("worktree.release", {"lease_id": lease["lease_id"]})["status"], "ok")
        self.assertEqual(self.helper("git.status", {"repo_id": "unregistered", "worktree": str(sub)})["error_code"], "unsupported_repo")
        self.configure(path=str(android / ".repo"))
        self.assertEqual(self.helper("worktree.audit", {"repo_id": "test"})["error_code"], "unsupported_repo")
        top_repo = android / ".repo"
        (top_repo / "HEAD").write_text("ref: refs/heads/main\n")
        (top_repo / "objects").mkdir()
        self.configure(path=str(sub), git_dir=str(top_repo))
        self.assertEqual(self.helper("worktree.audit", {"repo_id": "test"})["error_code"], "unsupported_repo")
        self.configure(path=str(sub), git_dir=str(android / ".repo/projects"))
        self.assertEqual(self.helper("worktree.audit", {"repo_id": "test"})["error_code"], "unsupported_repo")

    def test_v11_migration_preserves_rows_and_partial_path_uniqueness(self):
        lease = self.acquire()
        self.request("worktree.release", {"lease_id": lease["lease_id"]})
        with sqlite3.connect(self.path) as conn:
            conn.execute("DROP INDEX one_active_worktree_path")
            conn.execute("DROP INDEX one_active_git_branch")
            conn.execute("ALTER TABLE worktree_leases RENAME TO current_leases")
            definition = journal.SCHEMA.split("CREATE TABLE IF NOT EXISTS worktree_leases (")[1].split(";", 1)[0]
            definition = definition.replace("worktree_path TEXT NOT NULL,", "worktree_path TEXT NOT NULL UNIQUE,").replace(" slot_name TEXT,", "")
            conn.execute("CREATE TABLE worktree_leases (" + definition)
            columns = ",".join(row[1] for row in conn.execute("PRAGMA table_info(worktree_leases)"))
            conn.execute(f"INSERT INTO worktree_leases ({columns}) SELECT {columns} FROM current_leases")
            conn.execute("DROP TABLE current_leases")
            conn.execute("PRAGMA user_version=11")
        for _ in range(2):
            with closing(journal.connect(self.path, write=True)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
                row = dict(conn.execute("SELECT * FROM worktree_leases WHERE lease_id=?", (lease["lease_id"],)).fetchone())
                self.assertEqual(row["status"], "released")
                self.assertIsNone(row["slot_name"])
        with journal.transaction(self.path) as conn:
            row.update(lease_id="next", branch="agent/next", status="active", slot_name="slot-1")
            keys = ",".join(row)
            conn.execute(f"INSERT INTO worktree_leases ({keys}) VALUES ({','.join('?' for _ in row)})", tuple(row.values()))
            row.update(lease_id="collision", branch="agent/collision")
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(f"INSERT INTO worktree_leases ({keys}) VALUES ({','.join('?' for _ in row)})", tuple(row.values()))
        self.assertEqual(self.request("worktree.list")["status"], "ok")

    def test_v12_migration_preserves_all_quota_tables_and_rows(self):
        lease = self.acquire()
        self.request("worktree.release", {"lease_id": lease["lease_id"]})
        quota_rows = {
            "claude_usage_ledger": ("session", "message", TASK, "managed_owner", "model", 1, 2, 3, 4, 5, 6),
            "claude_quota_signals": ("source", 10, 20, 0, 30, "note"),
            "owner_quota_queue": (TASK, "{}", "reason", 1, None, "claude"),
            "owner_quota_modes": (TASK, 1, "claude"),
            "owner_tool_turns": ("session", "turn", 1, 2, 3, 4),
            "claude_quota_sampling": (1, 0, 1, None),
            "claude_session_activity": ("session", 1, 1),
        }
        with sqlite3.connect(self.path) as conn:
            for table, values in quota_rows.items():
                conn.execute(f"INSERT INTO {table} VALUES ({','.join('?' for _ in values)})", values)
            conn.execute("DROP INDEX one_active_worktree_path")
            conn.execute("DROP INDEX one_active_git_branch")
            conn.execute("ALTER TABLE worktree_leases RENAME TO current_leases")
            definition = journal.SCHEMA.split("CREATE TABLE IF NOT EXISTS worktree_leases (")[1].split(";", 1)[0]
            definition = definition.replace("worktree_path TEXT NOT NULL,", "worktree_path TEXT NOT NULL UNIQUE,").replace(" slot_name TEXT,", "")
            conn.execute("CREATE TABLE worktree_leases (" + definition)
            columns = ",".join(row[1] for row in conn.execute("PRAGMA table_info(worktree_leases)"))
            conn.execute(f"INSERT INTO worktree_leases ({columns}) SELECT {columns} FROM current_leases")
            conn.execute("DROP TABLE current_leases")
            conn.execute("PRAGMA user_version=12")
        for _ in range(2):
            with closing(journal.connect(self.path, write=True)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
                self.assertIsNotNone(conn.execute("SELECT name FROM sqlite_master WHERE name='circuit_breakers_task'").fetchone())
                for table, values in quota_rows.items():
                    self.assertEqual(tuple(conn.execute(f"SELECT * FROM {table}").fetchone()), values)
                row = conn.execute("SELECT * FROM worktree_leases WHERE lease_id=?", (lease["lease_id"],)).fetchone()
                self.assertEqual(row["status"], "released")
                self.assertIsNone(row["slot_name"])

    def test_large_bundle_reply_is_scoped_to_export_and_requests_stay_bounded(self):
        lease = self.acquire()
        (Path(lease["worktree"]) / "file").write_bytes(os.urandom(100000))
        self.assertEqual(self.request("git.commit", self.commit_params(lease))["status"], "ok")
        params = {"repo_id": "test", "branch": "agent/task"}
        exported = self.helper("git.bundle_export", params)
        reply = json.dumps(exported).encode() + b"\n"
        self.assertGreater(len(reply), daemon.MAX_REQUEST_BYTES)
        for action in ("git.bundle_export", "git.status"):
            with mock.patch.object(daemon.socket, "socket") as factory:
                connection = factory.return_value.__enter__.return_value
                connection.makefile.return_value.__enter__.return_value = io.BytesIO(reply)
                with mock.patch.dict(os.environ, {"COCODB_FS_HELPER_SOCKET": "/private/helper.sock"}):
                    if action == "git.bundle_export":
                        self.assertEqual(daemon._git_helper(action, params), exported["result"])
                    else:
                        with self.assertRaisesRegex(daemon.Error, "helper_unavailable"):
                            daemon._git_helper(action, params)
        with self.assertRaisesRegex(daemon.Error, "request_too_large"):
            daemon._git_helper("git.bundle_export", {**params, "padding": "x" * daemon.MAX_REQUEST_BYTES})
        raw = json.dumps({"schema_version": fs_helper.SCHEMA, "action": "git.bundle_export", "params": {**params, "padding": "x" * fs_helper.MAX_GIT_FRAME}}).encode()
        self.assertEqual(fs_helper.handle_request(raw, owner_root=self.root)["error_code"], "request_too_large")

    def test_push_unknown_is_not_replayed_after_remote_side_effect(self):
        remote = self.remote_config()
        lease = self.acquire()
        actual_push = daemon._push_bundle
        def interrupted(*args):
            actual_push(*args)
            raise daemon.Error("push_unknown")
        params = {"lease_id": lease["lease_id"], "request_id": "uncertain-push"}
        with mock.patch.object(daemon, "_push_bundle", side_effect=interrupted):
            self.assertEqual(self.request("git.push", params)["error_code"], "push_unknown")
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT status FROM git_operations WHERE request_id='uncertain-push'").fetchone()[0], "unknown")
        with mock.patch.object(daemon, "_push_bundle", side_effect=AssertionError("unknown must not retry")):
            self.assertEqual(self.request("git.push", params)["error_code"], "operation_pending")
        self.assertEqual(self.git("rev-parse", "refs/heads/agent/task", cwd=remote), self.base)

    def test_bundle_signatures_in_ancestor_commit_are_rejected(self):
        self.remote_config()
        lease = self.acquire()
        worktree = Path(lease["worktree"])
        self.git("commit", "--allow-empty", "-m", "Generated-by: Codex", cwd=worktree)
        self.git("commit", "--allow-empty", "-m", "ordinary follow-up", cwd=worktree)
        response = self.request("git.push", {"lease_id": lease["lease_id"]})
        self.assertEqual(response["error_code"], "message_denied")
        for message in ("Signed-off-by: Claude", "Model: Gemini", "Assisted-by: Cursor"):
            with self.assertRaisesRegex(fs_helper.Error, "message_denied"):
                fs_helper.validate_message(message)

    def test_github_uses_dedicated_core_helper_without_exporting_credentials(self):
        lease = self.acquire()
        self.configure(remote_repo="example/project")
        config = json.loads(self.config.read_text())
        params = {"repo_id": "test", "branch": "agent/task"}
        exported = self.helper("git.bundle_export", params)["result"]
        calls = []
        def execute(argv, **kwargs):
            calls.append((argv, kwargs))
            output = b""
            if "list-heads" in argv:
                output = (self.base + " refs/heads/agent/task\n").encode()
            elif "rev-parse" in argv:
                output = self.base.encode()
            return subprocess.CompletedProcess(argv, 0, output, b"")
        with mock.patch.object(daemon, "_git_helper", return_value=exported), mock.patch.object(daemon.subprocess, "run", side_effect=execute), mock.patch.dict(os.environ, {"COCODB_GH": "/private/gh-helper", "GH_CONFIG_DIR": "/private/credentials", "GH_TOKEN": "fixture-secret"}):
            result = daemon._push_bundle(params, config["repos"]["test"], config)
        push, options = calls[-1]
        self.assertIn("credential.helper=!/private/gh-helper auth git-credential", push)
        self.assertEqual(push[-2:], ["https://github.com/example/project.git", "refs/heads/agent/task:refs/heads/agent/task"])
        self.assertIn("--force-with-lease=refs/heads/agent/task:", push)
        self.assertEqual(options["env"]["GH_CONFIG_DIR"], "/private/credentials")
        self.assertNotIn("fixture-secret", json.dumps(result))
        managed = fs_helper.ManagedGit(config, "test")
        self.assertNotIn("GH_TOKEN", managed.env)
        self.assertNotIn("GH_CONFIG_DIR", managed.env)
        self.assertEqual(managed.env["GIT_ALLOW_PROTOCOL"], "file")

    def test_cli_new_actions_and_config_validation(self):
        action, params = daemon_client._arguments(["git", "push", "--lease", "lease", "--expected-head", self.base, "--expected-remote-oid", ""])
        self.assertEqual(action, "git.push")
        self.assertEqual(params["expected_head"], self.base)
        action, params = daemon_client._arguments(["worktree", "audit", "--repo", "test"])
        self.assertEqual((action, params), ("worktree.audit", {"repo_id": "test"}))
        config = json.loads(self.config.read_text())
        for values in ({"kind": "monorepo_pool"}, {"max_slots": 0}, {"max_slots": True}, {"min_free_gb": -1}, {"min_free_gb": float("nan")}, {"max_bundle_bytes": fs_helper.MAX_BUNDLE_BYTES + 1}):
            with self.assertRaises(fs_helper.Error):
                fs_helper.repo_limits(config, {**config["repos"]["test"], **values})


# Do not collect the shared fixture's original tests a second time.
del _ManagedGitTests
