"""Real local Git, task/branch authorization and private-socket regressions."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from bridge import bridge_daemon as daemon, cli, daemon_client, fs_helper, journal

ROOT = Path(__file__).resolve().parents[1]
TASK = "org/repo#1"


class ManagedGitTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="managed-git-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.pool = self.root / "pool"
        self.pool.mkdir(mode=0o700)
        self.git("init", "-b", "main", str(self.repo), cwd=self.root)
        self.git("config", "user.name", "Test User")
        self.git("config", "user.email", "test@example.test")
        (self.repo / "file").write_text("base\n")
        self.git("add", "file")
        self.git("commit", "-m", "initial")
        self.base = self.git("rev-parse", "HEAD")
        self.git("update-ref", "refs/remotes/origin/main", self.base)
        self.config = self.root / "repos.json"
        self.config.write_text(json.dumps({"worktree_root": str(self.pool), "repos": {
            "test": {"path": str(self.repo), "kind": "standard",
                     "allowed_branch_prefixes": ["agent/", "p10/"]}}}))
        self.env = mock.patch.dict(os.environ, {"COCODB_REPOS_CONFIG": str(self.config)})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.path = self.root / "journal.sqlite"
        self.auth = {"task_ref": TASK, "owner_epoch": 1, "hapi_session_id": "owner",
                     "credential": "owner-test-secret"}
        self.worker_auth = {"operation_id": "worker-op", "hapi_session_id": "worker",
                            "credential": "worker-test-secret"}
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)",
                         (TASK, 1, "owner", "native", "owner-op", "ready", 1, None))
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,native_session_id,"
                         "operation_id,started_at,credential_hash) VALUES (?,?,?,?,?,?,?)",
                         (TASK, 1, "owner", "native", "owner-op", 1,
                          hashlib.sha256(self.auth["credential"].encode()).hexdigest()))
            conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,hapi_session_id,created_at,updated_at,owner_epoch,"
                         "caller_owner_epoch,worker_credential_hash) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                         ("worker-op", "slot", TASK, "item", 1, "running", "fp", "m", "worker", 1, 1, 1, 1,
                          hashlib.sha256(self.worker_auth["credential"].encode()).hexdigest()))

    def git(self, *args, cwd=None, input=None):
        child = subprocess.run(["git", "-c", "gc.auto=0", "-c", "maintenance.auto=false",
                               "-c", "gc.worktreePruneExpire=never", "-C", str(cwd or self.repo), *args], input=input,
                               text=True, capture_output=True, shell=False)
        self.assertEqual(child.returncode, 0, child.stderr)
        return child.stdout.strip()

    def helper(self, action, params):
        return fs_helper.handle_request(json.dumps({"schema_version": fs_helper.SCHEMA,
            "action": action, "params": params}).encode(), owner_root=self.root)

    def request(self, action, params=None, auth=None):
        def helper_call(action, params):
            response = self.helper(action, params)
            if response["status"] != "ok":
                raise daemon.Error(response["error_code"])
            return response["result"]
        with mock.patch.object(daemon, "_git_helper", side_effect=helper_call):
            return daemon.handle_request(json.dumps({"schema_version": daemon_client.SCHEMA,
                "action": action, "params": params or {}, "auth": auth or self.auth}).encode(),
                "owner", path=self.path)

    def acquire(self, branch="agent/task", **extra):
        response = self.request("worktree.acquire", {"repo_id": "test", "branch": branch,
            "work_item_id": "item", "base_ref": "main", **extra})
        self.assertEqual(response["status"], "ok", response)
        return response["result"]

    def commit_params(self, lease, **extra):
        return {"lease_id": lease["lease_id"], "paths": ["file"], "old_oid": self.base,
                "message": "fix: update file", **extra}

    def test_commit_skips_hooks_filters_and_inherited_git_env(self):
        lease = self.acquire(operation_id="worker-op")
        work = Path(lease["worktree"])
        marker = self.root / "pwned"
        hook = self.repo / ".git/hooks/pre-commit"
        hook.write_text(f"#!/bin/sh\ntouch '{marker}'; exit 1\n")
        hook.chmod(0o755)
        for key in ("filter.evil.clean", "filter.evil.smudge", "filter.evil.process", "core.fsmonitor"):
            self.git("config", key, f"touch '{marker}'; exit 1")
        self.git("config", "filter.evil.required", "true")
        (work / ".gitattributes").write_text("file filter=evil\n")
        (work / "file").write_text("changed\n")
        with mock.patch.dict(os.environ, {"GIT_DIR": str(self.root / "bad"), "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": "core.hooksPath", "GIT_CONFIG_VALUE_0": str(hook.parent)}):
            response = self.request("git.commit", self.commit_params(lease), auth=self.worker_auth)
        self.assertEqual(response["status"], "ok", response)
        result = response["result"]
        self.assertEqual(result["old_oid"], self.base)
        self.assertNotEqual(result["new_oid"], self.base)
        self.assertEqual(self.git("show", "HEAD:file", cwd=work), "changed")
        self.assertFalse(marker.exists())
        self.assertTrue(result["index_refreshed"])
        with closing(journal.connect(self.path)) as conn:
            row = conn.execute("SELECT * FROM git_operations WHERE action='git.commit'").fetchone()
            self.assertEqual((row["task_ref"], row["actor_kind"], row["operation_id"], row["status"]),
                             (TASK, "worker", "worker-op", "ok"))
            self.assertNotIn(self.worker_auth["credential"], str(dict(row)))

    def test_all_helper_git_argv_disable_auto_gc_without_changing_config(self):
        for key, value in {"gc.auto": "1", "maintenance.auto": "true",
                           "gc.worktreePruneExpire": "now"}.items():
            self.git("config", key, value)
        config_path = self.repo / ".git/config"
        config_before = config_path.read_bytes()
        with mock.patch.object(fs_helper.subprocess, "run", wraps=subprocess.run) as run:
            lease = self.acquire()
            (Path(lease["worktree"]) / "file").write_text("changed\n")
            committed = self.request("git.commit", self.commit_params(lease))
            self.assertEqual(committed["status"], "ok", committed)
            released = self.request("worktree.release", {"lease_id": lease["lease_id"]})
            self.assertEqual(released["status"], "ok", released)
        self.assertEqual(config_path.read_bytes(), config_before)
        commands = [call.args[0] for call in run.call_args_list]
        self.assertTrue(any(command[-1] == "--version" for command in commands))
        self.assertTrue(any("commit-tree" in command for command in commands))
        self.assertTrue(any("remove" in command for command in commands))
        for command in commands:
            with self.subTest(argv=command):
                for setting in ("gc.auto=0", "maintenance.auto=false",
                                "gc.worktreePruneExpire=never"):
                    self.assertEqual(sum(command[i:i + 2] == ["-c", setting]
                                         for i in range(len(command) - 1)), 1)

    def test_main_master_and_unapproved_branch_are_hard_denied(self):
        for branch in ("main", "master", "other/task", "refs/tags/x", "agent/../main"):
            with self.subTest(branch=branch):
                for action in ("worktree.acquire", "git.commit", "git.update_ref"):
                    if action == "worktree.acquire":
                        params = {"repo_id": "test", "branch": branch, "lease_id": "bad"}
                    else:
                        lease = self.acquire(branch="agent/" + action.replace(".", "-"))
                        params = {"repo_id": "test", "worktree": lease["worktree"], "branch": branch,
                                  "old_oid": self.base}
                        if action == "git.update_ref":
                            params["new_oid"] = self.base
                    self.assertEqual(self.helper(action, params).get("error_code"), "branch_denied")
                    if action != "worktree.acquire":
                        self.assertEqual(self.request("worktree.release", {"lease_id": lease["lease_id"]})["status"], "ok")

    def test_update_ref_requires_matching_cas(self):
        lease = self.acquire(operation_id="worker-op")
        work = Path(lease["worktree"])
        tree = self.git("rev-parse", "HEAD^{tree}")
        new = self.git("commit-tree", tree, "-p", self.base, input="next\n")
        params = {"lease_id": lease["lease_id"], "new_oid": new}
        for old in (None, "0" * 40, new):
            response = self.request("git.update_ref", {**params, **({"old_oid": old} if old else {})}, self.worker_auth)
            self.assertEqual(response["status"], "failed")
            self.assertEqual(self.git("rev-parse", "HEAD", cwd=work), self.base)
        response = self.request("git.update_ref", {**params, "old_oid": self.base}, self.worker_auth)
        self.assertEqual(response["status"], "ok", response)
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=work), new)
        self.assertEqual(self.request("git.update_ref", {**params, "old_oid": self.base}, self.worker_auth)["error_code"], "cas_conflict")

    def test_release_removes_directory_preserves_branch_and_dirty_requires_opt_in(self):
        lease = self.acquire()
        work = Path(lease["worktree"])
        self.assertEqual(work.stat().st_mode & 0o777, 0o700)
        self.assertEqual(self.git("rev-parse", "--abbrev-ref", "HEAD", cwd=work), "agent/task")
        (work / "file").write_text("saved progress")
        committed = self.request("git.commit", self.commit_params(lease))
        self.assertEqual(committed["status"], "ok", committed)
        progress_oid = committed["result"]["new_oid"]
        (work / "file").write_text("uncommitted")
        params = {"lease_id": lease["lease_id"]}
        self.assertEqual(self.request("worktree.release", params)["error_code"], "worktree_dirty")
        response = self.request("worktree.release", {**params, "allow_dirty": True})
        self.assertEqual(response["status"], "ok", response)
        self.assertTrue(response["result"]["branch_retained"])
        self.assertFalse(work.exists())
        self.assertEqual(self.git("rev-parse", "refs/heads/agent/task"), progress_oid)
        self.assertEqual(self.git("show", "agent/task:file"), "saved progress")
        resumed = self.acquire()
        self.assertTrue(resumed["resumed"])
        self.assertEqual(resumed["head_oid"], progress_oid)
        self.assertEqual(resumed["base_oid"], progress_oid)
        self.assertEqual(resumed["previous_lease_id"], lease["lease_id"])

    def test_release_preserves_external_worktree_with_invisible_gitdir(self):
        lease = self.acquire()
        work = Path(lease["worktree"])
        managed_admin = Path(self.git("rev-parse", "--absolute-git-dir", cwd=work))
        external = self.root / "external"
        self.git("worktree", "add", "-b", "host/external", str(external), "main")
        external_admin = Path(self.git("rev-parse", "--absolute-git-dir", cwd=external))
        # Only the backpointer is invisible to the helper; host files still exist.
        invisible_gitdir = self.root / "outside-helper-namespace" / "external" / ".git"
        self.assertFalse(invisible_gitdir.exists())
        (external_admin / "gitdir").write_text(str(invisible_gitdir) + "\n")
        (external / "host-progress").write_text("keep host progress\n")
        admin_files = {p.relative_to(external_admin): p.read_bytes()
                       for p in external_admin.rglob("*") if p.is_file()}
        host_files = {p.relative_to(external): p.read_bytes()
                      for p in external.rglob("*") if p.is_file()}
        params = {"lease_id": lease["lease_id"]}
        (work / "file").write_text("dirty\n")
        with mock.patch.object(fs_helper.subprocess, "run", wraps=subprocess.run) as run:
            self.assertEqual(self.request("worktree.release", params)["error_code"], "worktree_dirty")
            self.assertTrue(managed_admin.is_dir())
            self.assertTrue(work.is_dir())
            self.assertFalse(any("remove" in call.args[0] for call in run.call_args_list))
            (work / "file").write_text("base\n")
            params["request_id"] = "release-with-external"
            released = self.request("worktree.release", params)
            self.assertEqual(released["status"], "ok", released)
            self.assertEqual(self.request("worktree.release", params), released)
        self.assertFalse(work.exists())
        self.assertFalse(managed_admin.exists())
        self.assertTrue(released["result"]["branch_retained"])
        self.assertEqual(self.git("rev-parse", "agent/task"), self.base)
        self.assertTrue(external_admin.is_dir(), "release pruned an invisible host registration")
        self.assertEqual({p.relative_to(external_admin): p.read_bytes()
                          for p in external_admin.rglob("*") if p.is_file()}, admin_files)
        self.assertEqual({p.relative_to(external): p.read_bytes()
                          for p in external.rglob("*") if p.is_file()}, host_files)
        self.assertEqual(self.git("rev-parse", "host/external"), self.base)
        commands = [call.args[0] for call in run.call_args_list]
        self.assertEqual(sum("remove" in command for command in commands), 1)
        self.assertFalse(any(command[i:i + 2] == ["worktree", "prune"]
                             for command in commands for i in range(len(command) - 1)))

    def test_worker_scope_cannot_change_task_lease_branch_or_manage_worktrees(self):
        lease = self.acquire(operation_id="worker-op")
        other = self.acquire("agent/other")
        for extra in ({"lease_id": other["lease_id"]}, {"task_ref": "org/repo#2"},
                      {"branch": "main"}, {"worktree": str(self.repo)}, {"repo_id": "other"}):
            self.assertEqual(self.request("git.commit", self.commit_params(lease, **extra), self.worker_auth)["status"], "failed")
            params = {"lease_id": lease["lease_id"], "old_oid": self.base, "new_oid": self.base, **extra}
            self.assertEqual(self.request("git.update_ref", params, self.worker_auth)["status"], "failed")
        for action in ("worktree.acquire", "worktree.release", "worktree.list"):
            self.assertEqual(self.request(action, {"lease_id": lease["lease_id"]}, self.worker_auth)["error_code"],
                             "worker_scope_denied")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE worktree_leases SET task_ref='org/repo#2' WHERE lease_id=?", (other["lease_id"],))
        self.assertEqual(self.request("git.status", {"lease_id": other["lease_id"]}, self.worker_auth)["error_code"], "task_mismatch")
        self.assertEqual(self.request("git.status", {"lease_id": lease["lease_id"]}, self.worker_auth)["status"], "ok")

    def test_helper_rejects_unregistered_roots_and_directory_symlink_escape(self):
        lease = self.acquire()
        params = {"repo_id": "test", "worktree": str(self.repo), "branch": "agent/task"}
        self.assertEqual(self.helper("git.status", params)["error_code"], "worktree_mismatch")
        self.assertEqual(self.helper("git.status", {**params, "repo_id": "unknown"})["error_code"], "unsupported_repo")
        alias = self.pool / "alias"
        alias.symlink_to(lease["worktree"], target_is_directory=True)
        self.assertEqual(self.helper("git.status", {**params, "worktree": str(alias)})["error_code"], "unsafe_directory")

    def test_helper_disconnect_persists_unknown_and_never_replays_mutation(self):
        lease = self.acquire()
        params = self.commit_params(lease, request_id="uncertain")
        frame = json.dumps({"schema_version": daemon_client.SCHEMA, "action": "git.commit",
                            "params": params, "auth": self.auth}).encode()
        with mock.patch.object(daemon, "_git_helper", side_effect=daemon.Error("helper_unavailable")) as helper:
            first = daemon.handle_request(frame, "owner", path=self.path)
            second = daemon.handle_request(frame, "owner", path=self.path)
        self.assertEqual(first["error_code"], "helper_unavailable")
        self.assertEqual(second["error_code"], "operation_pending")
        self.assertEqual(helper.call_count, 1)
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT status FROM git_operations WHERE request_id='uncertain'").fetchone()[0], "unknown")

    def test_commit_path_identity_and_expected_head_guards(self):
        lease = self.acquire()
        work = Path(lease["worktree"])
        (work / "escape").symlink_to(self.root, target_is_directory=True)
        for paths in (["../repo/file"], ["/etc/passwd"], [".git"], ["escape/repos.json"]):
            self.assertEqual(self.request("git.commit", self.commit_params(lease, paths=paths))["error_code"], "path_denied")
        (work / "file").write_text("changed")
        self.assertEqual(self.request("git.commit", self.commit_params(lease, message="Co-Authored-By: Codex"))["error_code"], "message_denied")
        self.assertEqual(self.request("git.commit", self.commit_params(lease, old_oid="0" * 40))["error_code"], "cas_conflict")
        config = json.loads(self.config.read_text())
        config["author"] = {"name": "Codex", "email": "user@example.test"}
        self.config.write_text(json.dumps(config))
        self.assertEqual(self.request("git.commit", self.commit_params(lease))["error_code"], "identity_denied")

    def test_staged_commit_and_symlink_leaf_do_not_read_external_content(self):
        lease = self.acquire()
        work = Path(lease["worktree"])
        (work / "file").write_text("staged content")
        self.git("add", "file", cwd=work)
        (work / "file").write_text("unstaged content")
        response = self.request("git.commit", self.commit_params(lease, paths=[], staged=True))
        self.assertEqual(response["status"], "ok", response)
        self.assertEqual(self.git("show", "HEAD:file", cwd=work), "staged content")
        self.assertEqual((work / "file").read_text(), "unstaged content")
        target = self.root / "private"
        target.write_text("never include this secret")
        (work / "link").symlink_to(target)
        response = self.request("git.commit", self.commit_params(lease, paths=["link"],
            old_oid=response["result"]["new_oid"]))
        self.assertEqual(response["status"], "ok", response)
        self.assertEqual(self.git("show", "HEAD:link", cwd=work), str(target))
        self.assertTrue(self.git("ls-tree", "HEAD", "link", cwd=work).startswith("120000"))

    def test_worktree_config_and_included_filter_are_disabled(self):
        self.git("config", "extensions.worktreeConfig", "true")
        lease = self.acquire()
        work = Path(lease["worktree"])
        marker = self.root / "filter-ran"
        included = self.root / "include.config"
        included.write_text(f"[filter \"included\"]\n clean = touch {marker}; cat\n required = true\n")
        self.git("config", "--worktree", "include.path", str(included), cwd=work)
        (work / ".gitattributes").write_text("file filter=included\n")
        (work / "file").write_text("safe")
        response = self.request("git.commit", self.commit_params(lease))
        self.assertEqual(response["status"], "ok", response)
        self.assertFalse(marker.exists())

    def test_request_replay_is_idempotent_and_mismatched_reuse_denied(self):
        lease = self.acquire(request_id="acquire-once")
        work = Path(lease["worktree"])
        (work / "file").write_text("once")
        params = self.commit_params(lease, request_id="commit-once")
        first = self.request("git.commit", params)
        self.assertEqual(first["status"], "ok", first)
        self.assertEqual(self.request("git.commit", params), first)
        self.assertEqual(self.request("git.commit", {**params, "message": "different"})["error_code"], "request_conflict")
        self.assertEqual(self.git("rev-list", "--count", "HEAD", cwd=work), "2")

    def test_schema_upgrade_retains_rows_and_binds_dispatched_worktree(self):
        lease = self.acquire()
        with journal.transaction(self.path) as conn:
            conn.execute("PRAGMA user_version=10")
        with closing(journal.connect(self.path, write=True)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM operations").fetchone()[0], 1)
        op, created = journal.start_operation(self.path, {"operation_id": "new-worker", "slot_id": "new-slot",
            "task_ref": TASK, "work_item_id": "item", "request_fingerprint": "new", "machine_id": "m",
            "local_id": "new", "worktree": lease["worktree"]},
            caller={"kind": "owner", **self.auth, "native_session_id": "native"})
        self.assertTrue(created)
        self.assertEqual(op["lease_id"], lease["lease_id"])

    def test_missing_worktree_root_and_unavailable_git_fail_closed_without_unknown(self):
        cfg = json.loads(self.config.read_text())
        cfg["worktree_root"] = str(self.root / "does-not-exist")
        self.config.write_text(json.dumps(cfg))
        resp = self.request("worktree.acquire", {"repo_id": "test", "branch": "agent/missing-root",
                                                 "work_item_id": "item", "request_id": "missing-root"})
        self.assertEqual(resp["error_code"], "worktree_root_missing")
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT status FROM git_operations WHERE request_id='missing-root'").fetchone()[0], "failed")
        cfg["worktree_root"] = str(self.pool)
        self.config.write_text(json.dumps(cfg))
        with mock.patch.dict(os.environ, {"COCODB_FS_HELPER_GIT": "/nonexistent/git-bin"}):
            resp2 = self.request("worktree.acquire", {"repo_id": "test", "branch": "agent/bad-git",
                                                      "work_item_id": "item", "request_id": "bad-git"})
        self.assertEqual(resp2["error_code"], "helper_git_unavailable")
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT status FROM git_operations WHERE request_id='bad-git'").fetchone()[0], "failed")
        resp3 = self.request("worktree.acquire", {"repo_id": "test", "branch": "agent/bad-base",
                                                  "work_item_id": "item", "base_ref": "does-not-exist",
                                                  "request_id": "bad-base"})
        self.assertEqual(resp3["error_code"], "invalid_base_ref")
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT status FROM git_operations WHERE request_id='bad-base'").fetchone()[0], "failed")

    def test_concurrent_branch_busy_and_cross_task_sequential_reuse_denied(self):
        lease = self.acquire(branch="agent/shared")
        dup = self.request("worktree.acquire", {"repo_id": "test", "branch": "agent/shared",
                                                "work_item_id": "item-2", "request_id": "dup-branch"})
        self.assertEqual(dup["error_code"], "branch_busy")
        with closing(journal.connect(self.path)) as conn:
            row = conn.execute("SELECT status, result_json FROM git_operations WHERE request_id='dup-branch'").fetchone()
            self.assertEqual(row["status"], "failed")
            self.assertEqual(json.loads(row["result_json"])["error_code"], "branch_busy")
        work = Path(lease["worktree"])
        (work / "file").write_text("task A secret\n")
        self.assertEqual(self.request("git.commit", self.commit_params(lease))["status"], "ok")
        self.assertEqual(self.request("worktree.release", {"lease_id": lease["lease_id"]})["status"], "ok")
        other_task = "org/repo#999"
        other_auth = {"task_ref": other_task, "owner_epoch": 1, "hapi_session_id": "owner-b",
                      "credential": "owner-b-secret"}
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)",
                         (other_task, 1, "owner-b", "native-b", "owner-b-op", "ready", 1, None))
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,native_session_id,"
                         "operation_id,started_at,credential_hash) VALUES (?,?,?,?,?,?,?)",
                         (other_task, 1, "owner-b", "native-b", "owner-b-op", 1,
                          hashlib.sha256(other_auth["credential"].encode()).hexdigest()))
        stolen = self.request("worktree.acquire", {"repo_id": "test", "branch": "agent/shared",
                                                   "work_item_id": "item-b", "request_id": "cross-task-reuse"},
                              auth=other_auth)
        self.assertEqual(stolen["error_code"], "branch_denied")
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT status FROM git_operations WHERE request_id='cross-task-reuse'").fetchone()[0], "failed")

    def test_secondary_owner_dispatched_worker_managed_git_respects_secondary_epoch(self):
        lease = self.acquire(branch="agent/secondary")
        sec_worker_auth = {"operation_id": "sec-worker-op", "hapi_session_id": "sec-worker",
                           "credential": "sec-worker-secret"}
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO secondary_owner_slots VALUES (?,?,?,?,?,?,?,?)",
                         (TASK, 2, "sec-owner", "sec-native", "sec-op", "ready", 1, None))
            conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,hapi_session_id,created_at,updated_at,owner_epoch,"
                         "caller_owner_epoch,caller_slot_role,lease_id,worker_credential_hash) "
                         "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                         ("sec-worker-op", "sec-slot", TASK, "item", 1, "running", "fp-sec", "m", "sec-worker",
                          1, 1, 2, 2, "secondary_owner", lease["lease_id"],
                          hashlib.sha256(sec_worker_auth["credential"].encode()).hexdigest()))
            conn.execute("UPDATE worktree_leases SET operation_id='sec-worker-op' WHERE lease_id=?",
                         (lease["lease_id"],))
        self.assertEqual(self.request("git.status", {"lease_id": lease["lease_id"]}, sec_worker_auth)["status"], "ok")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE secondary_owner_slots SET owner_epoch=3 WHERE task_ref=?", (TASK,))
        self.assertEqual(self.request("git.status", {"lease_id": lease["lease_id"]}, sec_worker_auth)["error_code"],
                         "worker_scope_denied")

    def test_cli_parses_explicit_paths_and_worker_auth(self):
        args = cli.parser().parse_args(["git", "commit", "--lease", "l", "--expected-head", self.base,
                                       "-m", "update", "--", "file"])
        action, params = cli.managed_arguments(args)
        self.assertEqual((action, params["paths"]), ("git.commit", ["file"]))
        self.assertEqual(daemon_client.managed_auth_from_env({"COCODB_WORKER_CREDENTIAL": "w",
            "COCODB_WORKER_OPERATION_ID": "op", "HAPI_SESSION_ID": "s"}),
            {"credential": "w", "operation_id": "op", "hapi_session_id": "s"})

    def test_real_helper_and_owner_sockets_cli_roundtrip(self):
        # Probe support first; other tests still exercise real Git without sockets.
        try:
            with socket.socket(socket.AF_UNIX) as probe:
                probe.bind(str(self.root / "probe.sock"))
        except PermissionError:
            self.skipTest("sandbox denies AF_UNIX; host socket acceptance required")
        helper_sock = self.root / "helper.sock"
        owner_sock = self.root / "owner.sock"
        runner_sock = self.root / "runner.sock"
        env = {**os.environ, "COCODB_JOURNAL": str(self.path), "COCODB_FS_HELPER_SOCKET": str(helper_sock),
               "COCODB_OWNER_BROKER_SOCKET": str(owner_sock), "COCODB_BRIDGE_DAEMON_MODE": "1",
               "COCODB_OWNER_TASK_REF": TASK, "COCODB_OWNER_EPOCH": "1", "HAPI_SESSION_ID": "owner",
               "COCODB_OWNER_CREDENTIAL": self.auth["credential"]}
        processes = []
        def stop():
            for process in reversed(processes):
                process.terminate()
                process.communicate(timeout=5)
        self.addCleanup(stop)
        for command, sock in (([str(ROOT / "bin/cocodb-fs-helper"), "--socket", str(helper_sock),
                                "--owner-root", str(self.root)], helper_sock),
                              ([str(ROOT / "bin/cocodb-bridge-daemon"), "--owner-socket", str(owner_sock),
                                "--runner-socket", str(runner_sock)], owner_sock)):
            process = subprocess.Popen([sys.executable, *command], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            processes.append(process)
            deadline = time.monotonic() + 5
            while not sock.exists() and process.poll() is None and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(sock.exists(), "socket server did not start")
        child = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "worktree", "acquire", "--repo", "test",
            "--work-item", "item", "--branch", "agent/socket", "--operation-id", "worker-op"],
            env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
        lease = json.loads(child.stdout)
        (Path(lease["worktree"]) / "file").write_text("socket update")
        worker_env = {**env, "COCODB_WORKER_CREDENTIAL": self.worker_auth["credential"],
                      "COCODB_WORKER_OPERATION_ID": "worker-op", "HAPI_SESSION_ID": "worker"}
        for key in ("COCODB_OWNER_CREDENTIAL", "COCODB_OWNER_TASK_REF", "COCODB_OWNER_EPOCH"):
            worker_env.pop(key, None)
        child = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "git", "commit", "--lease", lease["lease_id"],
            "--expected-head", self.base, "-m", "update via socket", "--", "file"], env=worker_env,
            capture_output=True, text=True, timeout=10)
        self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
        progress_oid = json.loads(child.stdout)["new_oid"]
        self.assertNotEqual(progress_oid, self.base)
        child = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "worktree", "release", "--lease", lease["lease_id"]],
            env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual(child.returncode, 0, child.stdout + child.stderr)
        self.assertFalse(Path(lease["worktree"]).exists())
        self.assertEqual(self.git("rev-parse", "agent/socket"), progress_oid)


class ManagedReviewTests(unittest.TestCase):
    """Real helper Git/filesystem; transport only is replaced, never snapshots."""
    setUp = ManagedGitTests.setUp
    git = ManagedGitTests.git
    helper = ManagedGitTests.helper
    request = ManagedGitTests.request
    acquire = ManagedGitTests.acquire

    def prepare_review(self, repo="org/code", **extra):
        from bridge import review, owner
        pull = dict(number=7, title="Fix", state="open", merged=False, head_ref="agent/task",
                    head_sha=self.base, base_ref="main", base_sha=self.base, body="Fix #1")
        resolved = dict(runtime="dsh", family="deepseek", provider="deepseek",
                        execution_target="test", effort="high")
        with mock.patch.object(review, "pr_view", return_value=pull), \
                mock.patch.object(owner, "resolve", return_value=resolved), \
                mock.patch.object(daemon.owner_broker, "_machine_id", return_value="m"), \
                mock.patch.object(review, "git", side_effect=AssertionError("core Git forbidden")), \
                mock.patch.object(review, "snapshot", side_effect=AssertionError("core snapshot forbidden")):
            return self.request("task.review", dict(command="prepare", repo=repo, pr=7,
                author_operation_id="worker-op", **extra))

    def author(self, remote="org/code", release=False):
        lease = self.acquire(operation_id="worker-op")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET state='completed',resolver_evidence_json=? WHERE operation_id='worker-op'",
                         ('{"family":"openai"}',))
        if release:
            self.assertEqual(self.request("worktree.release", {"lease_id": lease["lease_id"]})["status"], "ok")
        config = json.loads(self.config.read_text())
        if remote:
            config["repos"]["test"]["remote_repo"] = remote
        self.config.write_text(json.dumps(config))
        return lease

    def test_registered_crossrepo_released_lease_exports_real_snapshots(self):
        from bridge import review
        (self.repo / "blob").write_bytes(b"\x00\xffbinary")
        self.git("add", "blob")
        self.git("commit", "-m", "binary fixture")
        self.base = self.git("rev-parse", "HEAD")
        lease = self.author(release=True)
        with mock.patch.object(subprocess, "run", wraps=subprocess.run) as children:
            response = self.prepare_review()
        self.assertEqual(response["status"], "ok", response)
        git_calls = [call.args[0] for call in children.call_args_list if call.args[0][0] == "/usr/bin/git"]
        self.assertTrue(git_calls)
        for argv in git_calls:
            for fixed in ("gc.auto=0", "maintenance.auto=false", "gc.worktreePruneExpire=never"):
                self.assertIn(fixed, argv)
            self.assertNotIn("prune", argv)
            self.assertNotIn("fetch", argv)
        prepared = response["result"]["result"]
        self.assertEqual(prepared["record"]["task_ref"], TASK)
        self.assertFalse(Path(lease["worktree"]).exists())
        folder = Path(prepared["directory"])
        self.assertEqual((folder / "base/file").read_text(), "base\n")
        self.assertEqual((folder / "head/file").read_text(), "base\n")
        self.assertEqual((folder / "head/blob").read_bytes(), b"\x00\xffbinary")
        self.assertIn(str(folder), (folder / "prompt.md").read_text())
        self.assertEqual(self.prepare_review()["result"]["result"]["directory"], str(folder))
        # Readback must use the same registered target and task lease proof.
        current = review.record(self.path, "org/code", 7)
        actor = daemon.owner.require_owner(self.path, TASK, "review dispatch", credential=self.auth["credential"], session="owner")
        with mock.patch.object(daemon, "_git_helper", side_effect=lambda a, p: self.helper(a, p)["result"]):
            self.assertIn("跨族审阅", daemon._review_artifact(self.path, current, "prompt", actor))
            config = json.loads(self.config.read_text())
            config["repos"]["test"]["remote_repo"] = "org/foreign"
            self.config.write_text(json.dumps(config))
            with self.assertRaisesRegex(ValueError, "task_mismatch"):
                daemon._review_artifact(self.path, current, "prompt", actor)
            config["repos"]["test"]["remote_repo"] = "org/code"
            self.config.write_text(json.dumps(config))
        self.assertEqual(self.request("task.review", {"command":"status", "repo":"org/code"})["status"], "ok")

    def test_foreign_unregistered_mismatched_and_path_overrides_rejected(self):
        self.author(remote=None)
        self.assertEqual(self.prepare_review()["status"], "failed")
        self.author_config = json.loads(self.config.read_text())
        self.author_config["repos"]["test"]["remote_repo"] = "org/code"
        self.config.write_text(json.dumps(self.author_config))
        self.assertEqual(self.prepare_review(repo="org/foreign")["status"], "failed")
        self.assertEqual(self.request("task.review", {"command":"prepare", "repo":"org/code", "pr":7})["status"], "failed")
        self.assertEqual(self.prepare_review(workdir=str(self.root / "escape"))["status"], "failed")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE worktree_leases SET task_ref='org/repo#99'")
        self.assertEqual(self.prepare_review()["status"], "failed")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE worktree_leases SET task_ref=?", (TASK,))
            conn.execute("UPDATE operations SET task_ref='org/repo#99' WHERE operation_id='worker-op'")
        self.assertEqual(self.prepare_review()["status"], "failed")

    def test_helper_rejects_arbitrary_paths_and_symlink_artifact_root(self):
        self.author()
        params = dict(repo_id="test", review_id="a" * 64, base_oid=self.base,
                      head_oid=self.base, body="body", prompt="prompt")
        self.assertEqual(self.helper("review.prepare", dict(params, workdir=str(self.root)))["status"], "failed")
        (self.pool / ".reviews").symlink_to(self.root, target_is_directory=True)
        self.assertEqual(self.helper("review.prepare", params)["status"], "failed")

    def test_prepare_separate_helper_process_with_core_filesystem_writes_denied(self):
        self.author(remote="org/repo", release=True)
        owner_work = self.root / "owner"
        owner_work.mkdir()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_instances SET worktree=?", (str(owner_work),))
        def helper_process(action, params):
            code = ("import json,sys; from bridge import fs_helper; "
                    "print(json.dumps(fs_helper.handle_request(sys.stdin.buffer.read(), owner_root=sys.argv[1])))")
            child = subprocess.run([sys.executable, "-c", code, str(self.root)],
                input=json.dumps(dict(schema_version=fs_helper.SCHEMA, action=action, params=params)),
                text=True, capture_output=True, check=True)
            return json.loads(child.stdout)
        self.helper = helper_process
        # The core may update its private journal, but no artifact mkdir/write.
        with mock.patch.object(Path, "mkdir", side_effect=PermissionError("readonly core")), \
                mock.patch.object(Path, "write_text", side_effect=PermissionError("readonly core")):
            result = self.prepare_review(repo="org/repo")
        self.assertEqual(result["status"], "ok", result)
        directory = Path(result["result"]["result"]["directory"])
        self.assertEqual((directory / "head/file").read_text(), "base\n")

    def test_full_managed_state_machine_real_helper_and_registered_crossrepo(self):
        from bridge import hapi, review, message
        import test_review_daemon
        self.author(release=True)
        prepared = self.prepare_review()["result"]["result"]
        self.requests, self.finished = [], False
        self.transport = lambda *a, **k: test_review_daemon.ReviewDaemonTests.transport(self, *a, **k)
        client = hapi.Client("http://hapi.internal:3006", "private-hapi-token")
        key = self.root / "hmac.key"
        message.init_key(key)
        pull = dict(number=7, title="Fix", state="open", merged=False, head_ref="agent/task",
                    head_sha=self.base, base_ref="main", base_sha=self.base, body="Fix #1",
                    mergeable=True, mergeable_state="clean", draft=False)
        def command(action, **extra):
            response = self.request("task.review", dict(command=action, repo="org/code", pr=7, **extra))
            self.assertEqual(response["status"], "ok", response)
            self.assertEqual(response["result"]["exit_code"], 0, response)
            return response["result"]["result"]
        with mock.patch.object(daemon.owner_broker, "_client", return_value=client), \
                mock.patch.object(daemon.owner_broker, "_machine_id", return_value="m"), \
                mock.patch.object(hapi.Client, "_request", autospec=True, side_effect=self.transport), \
                mock.patch.object(review, "announce_session", return_value={"status":"sent"}), \
                mock.patch.object(review, "pr_view", return_value=pull), \
                mock.patch.object(review, "find_review", return_value=None), \
                mock.patch.object(review, "publish", return_value={"id":42}), \
                mock.patch.object(review, "merge", return_value={"sha":"merged", "method":"squash"}), \
                mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE":str(key)}):
            first = command("dispatch", contract_revision="p9-e1")
            self.assertEqual(first["operation_id"], command("dispatch", contract_revision="p9-e1")["operation_id"])
            self.assertEqual(command("await", timeout=0)["status"], "timeout")
            self.finished = True
            Path(prepared['review_file']).write_text(f'- 审阅对象：{self.base} → main\n- 结论：通过\n'
                '## 验证执行情况\nfixture verified\n## 发现\n无\n## 风险与遗留\n无\n')
            self.assertEqual(command("await", timeout=0)["record"]["state"], "reviewed")
            self.assertEqual(command("apply")["state"], "approved")
            self.assertEqual(command("finish")["state"], "merged")
        self.assertEqual(sum(path.endswith("/spawn") for _, path, _ in self.requests), 1)
