"""Dual-plane integration and zero-journal host client regressions."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import runpy
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from bridge import bridge_daemon as daemon, daemon_client as client, gate, journal, owner, owner_hook, sandbox

ROOT = Path(__file__).resolve().parents[1]
TASK = "org/repo#1"


class WorkerCredentialContract:
    def worker_operation(self, operation_id="w-op", session="worker", state="running"):
        with journal.transaction(self.path) as conn:
            conn.execute("""INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,
                request_fingerprint,machine_id,state,hapi_session_id,created_at,updated_at,attempt_no,owner_epoch)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                (operation_id, operation_id, TASK, "item", "fp", "m", state, session, 1, 1, 1, 1))

    def worker_claim_params(self, session="worker"):
        return {"hapi_session_id": session, "runner_marker": "host:worker-marker", "cwd": str(self.work),
                "allowed_worktree_roots": [str(self.work)]}

    def test_worker_claim_once_probe_and_owner_isolation(self):
        self.worker_operation()
        params = self.worker_claim_params()
        for bad, expected in (({**params, "cwd": str(self.outside)}, "worktree_mismatch"),
                              ({**params, "runner_marker": ""}, "invalid_request"),
                              ({**params, "hapi_session_id": ""}, "invalid_request")):
            self.assertEqual(self.request("wrapper.claim_worker", bad, plane="runner")["error_code"], expected)
        claimed = self.runner("wrapper.claim_worker", params)
        self.assertEqual({key: claimed[key] for key in claimed if key != "credential"},
                         {"status": "claimed", "operation_id": "w-op", "task_ref": TASK,
                          "work_item_id": "item", "owner_epoch": 1})
        self.assertEqual(len(bytes.fromhex(claimed["credential"])), 32)
        with closing(journal.connect(self.path)) as conn:
            row = conn.execute("SELECT * FROM operations WHERE operation_id='w-op'").fetchone()
            self.assertEqual(row["worker_credential_hash"], hashlib.sha256(claimed["credential"].encode()).hexdigest())
            self.assertEqual(row["worker_process_marker"], params["runner_marker"])
            self.assertGreater(row["worker_credential_issued_at"], 0)
            self.assertNotIn(claimed["credential"], str(dict(row)))
        self.assertEqual(self.request("wrapper.claim_worker", params, plane="runner")["error_code"],
                         "credential_already_claimed")
        auth = {"operation_id": "w-op", "hapi_session_id": "worker", "credential": claimed["credential"]}
        probe = client.result(self.request("worker.probe", auth=auth))
        self.assertTrue(probe["ok"])
        self.assertEqual(probe["kind"], "worker")
        self.assertNotIn(claimed["credential"], json.dumps(probe))
        # Even valid Owner metadata cannot turn the Worker secret into an Owner credential.
        for action in daemon.OWNER_ACTIONS:
            for session in ("worker", "owner-session"):
                with self.subTest(action=action, session=session):
                    response = self.request(action, auth={**self.auth, "hapi_session_id": session,
                                                          "credential": claimed["credential"]})
                    self.assertIn(response["error_code"], ("stale_owner", "owner_credential_invalid"))
        for changes in ({"credential": "wrong"}, {"hapi_session_id": "other"},
                        {"credential": self.auth["credential"]}):
            self.assertEqual(self.request("worker.probe", auth={**auth, **changes})["error_code"],
                             "worker_credential_invalid")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET state='finished' WHERE operation_id='w-op'")
        self.assertEqual(self.request("worker.probe", auth=auth)["error_code"], "stale_worker")

    def test_worker_claim_concurrent_and_marker_pinning(self):
        self.worker_operation()
        params = self.worker_claim_params()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET worker_process_marker='host:worker-marker'")
        self.assertEqual(self.request("wrapper.claim_worker", {**params, "runner_marker": "wrong"},
                                     plane="runner")["error_code"], "hapi_runner_marker_mismatch")
        with ThreadPoolExecutor(max_workers=4) as pool:
            responses = list(pool.map(lambda _: self.request("wrapper.claim_worker", params, plane="runner"), range(4)))
        self.assertEqual(sum(response["status"] == "ok" for response in responses), 1)
        self.assertEqual(sum(response.get("error_code") == "credential_already_claimed" for response in responses), 3)

    def test_worker_claim_active_and_inactive_states(self):
        for state in ("spawning", "delivering", "running"):
            self.worker_operation(state, state, state)
            self.assertEqual(self.runner("wrapper.claim_worker", self.worker_claim_params(state))["status"], "claimed")
        for state in ("intent", "spawn_unknown", "spawn_failed", "finished", "cancelled"):
            self.worker_operation(state, state, state)
            self.assertEqual(self.request("wrapper.claim_worker", self.worker_claim_params(state), plane="runner")["error_code"],
                             "stale_worker")

    def test_worker_claim_unmanaged_session_is_direct(self):
        self.assertEqual(self.runner("wrapper.claim_worker", self.worker_claim_params("ordinary")),
                         {"status": "direct"})

    def test_worker_claim_owner_session_is_direct(self):
        self.worker_operation("owner-op", "owner-session")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET work_item_id='owner' WHERE operation_id='owner-op'")
        self.assertEqual(self.runner("wrapper.claim_worker", self.worker_claim_params("owner-session")),
                         {"status": "direct"})
        with self.assertRaisesRegex(ValueError, "stale_worker"):
            owner.require_worker(self.path, "owner-op", credential="wrong", session="owner-session")

    def test_worker_claim_local_call_requires_session_and_credential(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(ValueError, "hapi_session_env_mismatch"):
                owner.claim_worker(self.path, {"hapi_session_id": "worker"})
            with self.assertRaisesRegex(ValueError, "worker_credential_required"):
                owner.require_worker(self.path, "running")

    def test_worker_failed_launch_retires_claim_and_allows_new_launch(self):
        for state in ("spawn_failed", "cancelled"):
            with self.subTest(state=state):
                self.worker_operation(state, state, "spawning")
                params = self.worker_claim_params(state)
                first = self.runner("wrapper.claim_worker", params)
                journal.update_operation(self.path, state, state, last_error="launch did not exec")
                row = journal.operation(self.path, state)
                for key in ("worker_credential_hash", "worker_credential_issued_at", "worker_process_marker"):
                    self.assertIsNone(row[key])
                self.assertEqual(self.request("wrapper.claim_worker", params, plane="runner")["error_code"],
                                 "stale_worker")
                with self.assertRaisesRegex(ValueError, "stale_worker"):
                    owner.require_worker(self.path, state, credential=first["credential"], session=state)
                # Retry through the existing lifecycle API, retaining the failed attempt as terminal.
                retry_id = state + "-retry"
                retried, created = journal.start_operation(self.path, {
                    "operation_id": retry_id, "slot_id": state, "task_ref": TASK, "work_item_id": "item",
                    "request_fingerprint": "fp", "machine_id": "m", "local_id": retry_id},
                    parent_operation_id=state,
                    caller={"kind": "owner", **self.auth, "native_session_id": "native"})
                self.assertTrue(created)
                self.assertEqual(retried["attempt_no"], 2)
                journal.update_operation(self.path, retry_id, "spawning", hapi_session_id=retry_id)
                retry_params = {**self.worker_claim_params(state + "-retry"), "runner_marker": "new-marker"}
                second = self.runner("wrapper.claim_worker", retry_params)
                self.assertNotEqual(first["credential"], second["credential"])
                with self.assertRaisesRegex(ValueError, "worker_credential_invalid"):
                    owner.require_worker(self.path, retry_id, credential=first["credential"], session=retry_id)
                owner.require_worker(self.path, retry_id, credential=second["credential"], session=retry_id)
                self.assertEqual(self.request("wrapper.claim_worker", retry_params, plane="runner")["error_code"],
                                 "credential_already_claimed")


class BridgeDaemonTests(WorkerCredentialContract, unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.sqlite"
        self.work = self.root / "work"
        self.work.mkdir()
        self.outside = self.root / "outside"
        self.outside.mkdir()
        self.owner_sock = str(self.root / "owner" / "owner.sock")
        self.runner_sock = str(self.root / "runner" / "runner.sock")
        self.pid = self.root / "daemon.pid"
        self.auth = {"task_ref": TASK, "owner_epoch": 1, "hapi_session_id": "owner-session",
                     "credential": "owner-secret-for-test"}
        with closing(journal.connect(self.path, write=True)) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)",
                (TASK, 1, "owner-session", "native", "owner-op", "ready", 1, None))
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,native_session_id,"
                         "operation_id,started_at,credential_hash,process_marker,worktree) VALUES (?,?,?,?,?,?,?,?,?)",
                         (TASK, 1, "owner-session", "native", "owner-op", 1,
                          hashlib.sha256(self.auth["credential"].encode()).hexdigest(), "host:marker", str(self.work)))
            conn.commit()
        journal.bind(self.path, "native", TASK, "owner", "managed", 1)
        self.config = self.root / "sandbox.json"
        self.config.write_text(json.dumps({"allowed_worktree_roots": [str(self.work)],
            "protected_ro": [str(ROOT)], "hidden": [str(self.path)], "host_tools": [],
            "allow_missing_host_run": True, "writable_exceptions": {},
            "home_mode": {role: "isolated" for role in ("owner", "codex_worker", "dsh_worker")},
            "worker_commands": {"codex_worker": "/bin/echo", "dsh_worker": "/bin/echo"}}))
        self.server_env = {**os.environ, "COCODB_JOURNAL": str(self.path),
                           "COCODB_SESSION_SANDBOX_CONFIG": str(self.config),
                           "COCODB_JOURNAL_REGISTRY": str(self.root / "registry.json"),
                           "COCODB_OWNER_PROBE_COMMAND": '["/bin/true"]'}
        for key in tuple(self.server_env):
            if key.startswith("COCODB_OWNER_") and key != "COCODB_OWNER_PROBE_COMMAND" or key in (
                    "COCODB_OWNER_BROKER_SOCKET", "COCODB_RUNNER_BROKER_SOCKET", "COCODB_BRIDGE_DAEMON_MODE"):
                self.server_env.pop(key)
        self.start_daemon()
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith(("COCODB_", "HAPI_"))}
        self.env.update(COCODB_OWNER_BROKER_SOCKET=self.owner_sock,
                        COCODB_RUNNER_BROKER_SOCKET=self.runner_sock,
                        COCODB_SESSION_SANDBOX_CONFIG=str(self.config), HOME=str(self.root),
                        HAPI_SESSION_ID="owner-session", COCODB_OWNER_TASK_REF=TASK,
                        COCODB_OWNER_EPOCH="1", COCODB_OWNER_CREDENTIAL=self.auth["credential"],
                        COCODB_AGENTS_RULES=str(self.config))

    def start_daemon(self):
        self.process = subprocess.Popen([sys.executable, str(ROOT / "bin/cocodb-bridge-daemon"),
            "--owner-socket", self.owner_sock, "--runner-socket", self.runner_sock,
            "--pid-file", str(self.pid)], env=self.server_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.addCleanup(self.stop_daemon)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if self.pid.exists():
                return
            if self.process.poll() is not None:
                self.fail(self.process.communicate()[1].decode())
            time.sleep(0.01)
        self.fail("daemon did not become ready")

    def stop_daemon(self):
        if self.process.poll() is None:
            self.process.terminate()
        self.process.communicate(timeout=35)

    def request(self, action, params=None, *, plane="owner", auth=None):
        return client.send(self.owner_sock if plane == "owner" else self.runner_sock,
                           action, {} if params is None else params,
                           auth=self.auth if auth is None and plane == "owner" else auth)

    def runner(self, action, params=None):
        return client.result(self.request(action, params, plane="runner"))

    def local(self, **changes):
        env = {**self.env, **changes}
        return mock.patch.dict(os.environ, env, clear=True)

    def executable(self, name, body):
        path = self.root / name
        path.write_text("#!" + sys.executable + "\n" + body)
        path.chmod(0o755)
        return str(path)



    def test_socket_modes_health_and_shutdown(self):
        for path in (self.owner_sock, self.runner_sock):
            self.assertEqual(stat.S_IMODE(Path(path).stat().st_mode), 0o660)
        self.assertEqual(stat.S_IMODE((self.root / "owner").stat().st_mode) & 0o022, 0)
        health = self.runner("health.ping")
        self.assertEqual(health, {"ok": True, "journal_schema": journal.SCHEMA_VERSION,
                                  "fs_helper": "unconfigured"})
        self.stop_daemon()
        self.assertEqual(self.process.returncode, 0)
        self.assertFalse(Path(self.owner_sock).exists())
        self.assertFalse(Path(self.runner_sock).exists())
        self.assertFalse(self.pid.exists())

    def test_health_helper_connectivity(self):
        self.stop_daemon()
        helper = str(self.root / "helper.sock")
        self.server_env["COCODB_FS_HELPER_SOCKET"] = helper
        self.start_daemon()
        self.assertEqual(self.runner("health.ping")["fs_helper"], "unavailable")
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(helper)
            listener.listen(1)
            self.assertEqual(self.runner("health.ping")["fs_helper"], "ok")

    def test_plane_separation(self):
        for action in daemon.RUNNER_ACTIONS | {"unknown"}:
            self.assertEqual(self.request(action)["error_code"], "unknown_action")
        for action in daemon.OWNER_ACTIONS | daemon.WORKER_ACTIONS | {"unknown"}:
            self.assertEqual(self.request(action, plane="runner")["error_code"], "unknown_action")

    def test_bad_and_stale_auth_on_every_owner_action(self):
        for action in daemon.OWNER_ACTIONS:
            for auth, expected in (({**self.auth, "credential": "wrong"}, "owner_credential_invalid"),
                                   ({**self.auth, "owner_epoch": 2}, "stale_owner"),
                                   ({**self.auth, "task_ref": "other/repo#2"}, "stale_owner")):
                with self.subTest(action=action, expected=expected):
                    self.assertEqual(self.request(action, auth=auth)["error_code"], expected)

    def test_concurrent_owner_probes(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            replies = list(pool.map(lambda _: self.request("owner.probe"), range(16)))
        self.assertTrue(all(reply == {"status": "ok", "result": {"ok": True, "owner_epoch": 1}}
                            for reply in replies))

    def test_managed_owner_claim_with_host_marker(self):
        self.assertTrue(self.runner("wrapper.is_managed_owner", {"hapi_session_id": "owner-session"})["managed"])
        self.assertFalse(self.runner("wrapper.is_managed_owner", {"hapi_session_id": "ordinary"})["managed"])
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_instances SET credential_hash=NULL")
        params = {"hapi_session_id": "owner-session", "runner_marker": "host:marker", "cwd": str(self.work)}
        reply = self.request("wrapper.claim_owner", {**params, "cwd": str(self.outside)}, plane="runner")
        self.assertEqual(reply["error_code"], "worktree_mismatch")
        reply = self.request("wrapper.claim_owner", {**params, "runner_marker": "bad"}, plane="runner")
        self.assertEqual(reply["error_code"], "hapi_runner_marker_mismatch")
        claimed = self.runner("wrapper.claim_owner", params)
        self.assertEqual(claimed["status"], "claimed")
        self.assertEqual(claimed["worktree"], str(self.work))
        self.auth["credential"] = claimed["credential"]
        self.assertTrue(client.result(self.request("owner.probe"))["ok"])
        self.assertEqual(self.request("wrapper.claim_owner", params, plane="runner")["error_code"],
                         "credential_already_claimed")

    def test_managed_worker_operations_bindings_spawning(self):
        params = {"session_id": "ordinary", "cwd": str(self.outside),
                  "allowed_worktree_roots": [str(self.work)]}
        self.assertFalse(self.runner("wrapper.is_managed_worker", params)["managed"])
        journal.bind(self.path, "worker", TASK, "item", "managed")
        self.assertTrue(self.runner("wrapper.is_managed_worker", {**params, "session_id": "worker"})["managed"])
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,"
                         "request_fingerprint,machine_id,state,local_id,created_at,updated_at,attempt_no) "
                         "VALUES (?,?,?,?,?,?,?,?,?,?,?)", ("w-op", "slot", TASK, "item", "fp", "m", "spawning", "local", 1, 1, 1))
        self.assertTrue(self.runner("wrapper.is_managed_worker", {**params, "cwd": str(self.work)})["managed"])
        self.assertFalse(self.runner("wrapper.is_managed_worker", params)["managed"])
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET state='running',hapi_session_id='h-worker'")
        self.assertTrue(self.runner("wrapper.is_managed_worker", {**params, "session_id": "h-worker"})["managed"])
        self.assertFalse(self.runner("wrapper.is_managed_worker", {**params, "session_id": "owner-session"})["managed"])




    def test_hook_bind_prompt_capture_ready_and_hold(self):
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET current_native_session_id=NULL,status='provisioning'")
            conn.execute("UPDATE owner_instances SET native_session_id=NULL")
        reply = self.request("hook.pre_tool_use", {"payload": {"session_id": "native", "tool_name": "Bash"}})
        self.assertEqual(client.result(reply)["hookSpecificOutput"]["permissionDecision"], "deny")
        self.assertIsNone(client.result(self.request("hook.session_start", {
            "native_session_id": "native", "hapi_session_id": "owner-session"})))
        self.assertIsNone(client.result(self.request("hook.pre_tool_use", {
            "payload": {"session_id": "native", "tool_name": "Bash"}})))
        reply = client.result(self.request("hook.user_prompt_submit", {
            "payload": {"session_id": "native", "prompt": "direct verbatim /tmp text"}}))
        self.assertEqual(reply["decision"], "block")
        with closing(journal.connect(self.path)) as conn:
            row = conn.execute("SELECT * FROM owner_inputs").fetchone()
            self.assertEqual((row["text"], row["state"]), ("direct verbatim /tmp text", "held"))
        prompt = "cocodb-owner-input:" + row["local_id"] + "\ncontrolled"
        self.assertIsNone(client.result(self.request("hook.user_prompt_submit", {
            "payload": {"session_id": "native", "prompt": prompt}})))
        journal.set_hold(self.path, TASK, "owner", True, 1, "park")
        reply = client.result(self.request("hook.user_prompt_submit", {
            "payload": {"session_id": "native", "prompt": prompt}}))
        self.assertEqual(reply["decision"], "block")

    def test_gate_decision_and_held_input(self):
        journal.bind(self.path, "w-native", TASK, "item", "managed")
        journal.set_hold(self.path, TASK, "item", True, 1, "park")
        reply = self.runner("gate.decide", {"payload": {"hook_event_name": "UserPromptSubmit",
                               "session_id": "w-native", "prompt": "held worker input"}})
        self.assertEqual(reply["decision"], "block")
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT prompt_text FROM held_inputs").fetchone()[0], "held worker input")
        self.assertIsNone(self.runner("gate.decide", {"payload": {
            "hook_event_name": "PreToolUse", "session_id": "w-native", "tool_name": "Read"}}))

    def test_task_scope_rejection_before_side_effects(self):
        frames = [("task.message", {"repo": "other/repo", "issue": 2, "kind": "brief", "body": "x"}),
                  ("task.work_item", {"command": "create", "repo": "org/repo", "parent": 2,
                    "key": "x", "title": "x", "role": "code", "body": "x"}),
                  ("task.work_item", {"command": "list", "task": "org/repo#2"}),
                  ("task.publish_md", {"task": "org/repo#2", "work_item": "item", "markdown": "x", "message": "x"}),
                  ("task.review", {"command": "prepare", "repo": "org/repo", "pr": 2, "machine": "m"}),
                  ("task.labels", {"command": "plan", "repo": "other/repo"}),
                  ("task.labels", {"command": "inherit", "repo": "org/repo", "parent": 2, "child": 3})]
        for action, params in frames:
            with self.subTest(action=action):
                self.assertEqual(self.request(action, params)["error_code"], "task_mismatch")

    def test_task_work_item_list_and_cli_forward(self):
        result = client.result(self.request("task.work_item", {"command": "list", "task": TASK}))
        self.assertEqual(result["exit_code"], 0, result)
        self.assertEqual(result["result"], [])
        output = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "work-item", "list", "--task", TASK],
            env={**self.env, "COCODB_BRIDGE_DAEMON_MODE": "1"}, capture_output=True, text=True)
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(json.loads(output.stdout), [])
        output = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "task-message", "--repo", "org/repo",
            "--issue", "2", "--kind", "brief", "--body-file", str(self.config)],
            env={**self.env, "COCODB_BRIDGE_DAEMON_MODE": "1"}, capture_output=True, text=True)
        self.assertEqual(output.returncode, 1)
        self.assertEqual(json.loads(output.stdout)["error_code"], "task_mismatch")

    def test_task_message_reply_scope_violation_through_daemon(self):
        calls = self.root / "gh-calls.jsonl"
        self.stop_daemon()
        self.server_env["COCODB_GH"] = self.executable("fake-gh", (
            "import json, sys\n"
            f"open({str(calls)!r}, 'a').write(json.dumps(sys.argv[1:]) + '\\n')\n"
            "if '--method' in sys.argv: sys.exit(9)\n"
            "if sys.argv[2].endswith('/comments'): print('[[]]')\n"
            "else: print(json.dumps({'title': 'unrelated', 'body': 'no references'}))\n"))
        self.start_daemon()
        body = self.root / "reply.md"
        body.write_text("Draft is in other/repo#9.\n", encoding="utf-8")
        output = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "task-message", "--repo", "org/repo",
            "--issue", "1", "--kind", "discussion", "--body-file", str(body)],
            env={**self.env, "COCODB_BRIDGE_DAEMON_MODE": "1"}, capture_output=True, text=True)
        self.assertEqual(output.returncode, 1, output.stderr)
        self.assertEqual(json.loads(output.stdout)["error_code"], "reply_scope_violation:other/repo#9")
        made = [json.loads(line) for line in calls.read_text(encoding="utf-8").splitlines()]
        self.assertIn(["api", "repos/other/repo/issues/9"], made)
        self.assertFalse(any("--method" in call for call in made))
        with closing(journal.connect(self.path)) as conn:
            self.assertIsNone(conn.execute("SELECT 1 FROM messages_out").fetchone())

    def test_label_dimensions_and_labels_route_through_daemon(self):
        create = daemon._parse(daemon._task_request("task.work_item", {
            "command": "create", "repo": "org/repo", "parent": 1, "key": "k", "title": "t",
            "role": "owner", "body": "x", "workspace": "/w/VM_dev", "branch": "vas3",
            "type": "sa-dev"})["argv"])
        self.assertEqual((create.workspace, create.branch, create.kind), ("/w/VM_dev", "vas3", "sa-dev"))
        request = daemon._task_request("task.labels", {"command": "apply", "repo": "org/repo",
                                                       "mapping": {"1": ["type:review"]}, "dry_run": True})
        self.assertEqual(request["argv"], ["labels", "apply", "--repo", "org/repo",
                                           "--mapping-file", "uploaded", "--dry-run"])
        self.assertEqual(json.loads(request["files"]["--mapping-file"]), {"1": ["type:review"]})
        mapping = self.root / "mapping.json"
        mapping.write_text('{"1": ["type:review"]}', encoding="utf-8")
        env = {**self.env, "COCODB_BRIDGE_DAEMON_MODE": "1"}
        sa = str(ROOT / "bin/cocodb-bridge-sa")
        # The host-side CLI refuses an Owner's real apply before any GitHub call.
        output = subprocess.run([sa, "labels", "apply", "--repo", "org/repo", "--mapping-file", str(mapping)],
                                env=env, capture_output=True, text=True)
        self.assertEqual(output.returncode, 1)
        self.assertIn("labels_apply_host_only", output.stderr)
        # In-repo apply --dry-run is accepted through the daemon plane.
        self.stop_daemon()
        self.server_env["COCODB_GH"] = self.executable("fake-gh", (
            "import json, sys\n"
            "if '--method' in sys.argv: sys.exit(9)\n"
            "if 'labels' in sys.argv[2]: print('[[]]')\n"
            "else: print(json.dumps([[{'number': 1, 'title': 't', 'labels': []}]]))\n"))
        self.start_daemon()
        output = subprocess.run([sa, "labels", "apply", "--repo", "org/repo",
                                 "--mapping-file", str(mapping), "--dry-run"],
                                env=env, capture_output=True, text=True)
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(json.loads(output.stdout)["status"], "dry-run")
        # inherit reaches the authenticated CLI, which only labels this task's work items.
        output = subprocess.run([sa, "labels", "inherit", "--repo", "org/repo", "--parent", "1",
                                 "--child", "5"], env=env, capture_output=True, text=True)
        self.assertEqual(output.returncode, 1)
        self.assertIn("task_mismatch", output.stderr)

    def test_frame_limits_and_invalid_frames(self):
        with socket.socket(socket.AF_UNIX) as conn:
            conn.connect(self.runner_sock)
            conn.sendall(b'{"schema_version":"wrong","action":"health.ping","params":{}}\n')
            self.assertEqual(json.loads(conn.recv(4096))["error_code"], "invalid_schema_version")
        with self.assertRaises(client.DaemonError):
            client.send(self.owner_sock, "owner.probe", {"text": "x" * 65536}, auth=self.auth)
        large = {"argv": ["work-item", "list", "--task", TASK], "files": {"padding": "x" * 70000}}
        # Task frames above the worker limit reach task validation.
        self.assertEqual(self.request("task.work_item", large)["error_code"], "invalid_request")
        self.assertEqual(daemon.handle_request(b"x" * 262145, "owner")["error_code"], "request_too_large")

    def test_probe_and_hook_executables_without_journal(self):
        self.assertNotIn("COCODB_JOURNAL", self.env)
        output = subprocess.run([str(ROOT / "bin/cocodb-owner-env-probe")],
                                env={**self.env, "PATH": str(ROOT / "bin") + os.pathsep + self.env.get("PATH", "")},
                                cwd=self.work, capture_output=True, text=True)
        self.assertEqual(output.returncode, 0, output.stderr)
        output = subprocess.run([str(ROOT / "bin/cocodb-owner-hook")], env=self.env, input=json.dumps({
            "hook_event_name": "PreToolUse", "session_id": "native", "tool_name": "Bash"}),
            capture_output=True, text=True)
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(output.stdout, "")
        # A configured stale journal path cannot be touched in explicit daemon mode.
        with self.local(COCODB_JOURNAL="/nonexistent/journal", COCODB_BRIDGE_DAEMON_MODE="1"), \
                mock.patch.object(journal, "connect", side_effect=AssertionError("host SQLite")):
            self.assertIsNone(owner_hook.decide({"hook_event_name": "PreToolUse", "session_id": "native"}))

    def test_hook_probe_gate_and_sa_fail_closed_without_journal(self):
        self.stop_daemon()
        with self.local(), mock.patch.object(journal, "connect", side_effect=AssertionError("host SQLite")):
            reply = owner_hook.decide({"hook_event_name": "PreToolUse", "session_id": "native"})
            self.assertEqual(reply["hookSpecificOutput"]["permissionDecisionReason"], f"{gate.HOOK_BLOCK_MARKER} {client.UNAVAILABLE}")
            self.assertEqual(gate.decide({"hook_event_name": "UserPromptSubmit", "session_id": "native"})["reason"],
                             f"{gate.HOOK_BLOCK_MARKER} {client.UNAVAILABLE}")
        output = subprocess.run([str(ROOT / "bin/cocodb-owner-env-probe")],
                                env={**self.env, "PATH": str(ROOT / "bin") + os.pathsep + self.env.get("PATH", "")},
                                cwd=self.work, capture_output=True, text=True)
        self.assertEqual(output.returncode, 1)
        self.assertIn(client.UNAVAILABLE, output.stderr)
        output = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "inspect", "op"],
            env={**self.env, "COCODB_BRIDGE_DAEMON_MODE": "1"}, capture_output=True, text=True)
        self.assertEqual(output.returncode, 1)
        self.assertEqual(json.loads(output.stdout)["error_code"], "broker_unavailable")

    def test_wrapper_daemon_mode_with_empty_writable_exceptions(self):
        wrapper = runpy.run_path(str(ROOT / "bin/cocodb-claude-wrapper"), run_name="test")
        settings = self.root / "settings.json"
        settings.write_text('{"hooks":{}}')
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_instances SET credential_hash=NULL")
        with self.local(), mock.patch("sys.argv", ["wrapper", "--settings", str(settings)]), \
                mock.patch("pathlib.Path.cwd", return_value=self.work), \
                mock.patch("bridge.owner._runner_marker", return_value="host:marker"), \
                mock.patch.object(journal, "connect", side_effect=AssertionError("host SQLite")), \
                mock.patch("os.execv", side_effect=SystemExit) as execute:
            with self.assertRaises(SystemExit):
                wrapper["main"]()
            self.assertEqual(os.environ["COCODB_BRIDGE_DAEMON_MODE"], "1")
            self.assertNotIn("COCODB_JOURNAL", os.environ)
            self.assertIn("--role", execute.call_args.args[1])
            self.assertIn("owner", execute.call_args.args[1])
            args = execute.call_args.args[1]
            merged = json.loads(Path(args[args.index("--settings") + 1]).read_text())
            self.assertIn("SessionStart", merged["hooks"])
            self.assertIn("--append-system-prompt", args)
            # Reuse the concrete claim to verify the bwrap environment contract.
            command_index = args.index("--")
            bwrap = sandbox.build_argv(self.config, "owner", self.work, args[args.index("--home") + 1],
                args[args.index("--tmp") + 1], args[command_index + 1:], environ=dict(os.environ),
                which=lambda name: sys.executable if name == "bwrap" else None)
            self.assertIn("COCODB_BRIDGE_DAEMON_MODE", bwrap)
            self.assertNotIn("COCODB_JOURNAL", bwrap)
        config = json.loads(self.config.read_text())
        config["writable_exceptions"] = {"owner": [str(self.root)]}
        self.config.write_text(json.dumps(config))
        claim = {"status": "claimed", "task_ref": TASK, "owner_epoch": 1, "worktree": str(self.work)}
        with self.local(), mock.patch("pathlib.Path.cwd", return_value=self.work):
            with self.assertRaisesRegex(ValueError, "writable_exceptions.owner"):
                wrapper["_exec_claude"]("/bin/true", [], claim)

    def test_wrapper_outage_unmanaged_passthrough_inside_refusal(self):
        self.stop_daemon()
        upstream = self.executable("claude", "import json,sys; print(json.dumps(sys.argv[1:]))\n")
        env = {key: value for key, value in self.env.items() if not key.startswith("COCODB_OWNER_")}
        env["COCODB_UPSTREAM_CLAUDE"] = upstream
        args = ["--model", "sonnet", "--literal=hello world"]
        output = subprocess.run([str(ROOT / "bin/cocodb-claude-wrapper"), *args], env=env, cwd=self.outside,
                                capture_output=True, text=True)
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(json.loads(output.stdout), args)
        for cwd, extra in ((self.work, {}), (self.outside, {"COCODB_OWNER_EPOCH": "1"})):
            output = subprocess.run([str(ROOT / "bin/cocodb-claude-wrapper"), *args], env={**env, **extra},
                                    cwd=cwd, capture_output=True, text=True)
            self.assertEqual(output.returncode, 1)
            self.assertIn(client.UNAVAILABLE, output.stderr)

    def test_worker_shims_and_gate_without_journal(self):
        env = {key: value for key, value in self.env.items() if not key.startswith("COCODB_OWNER_")}
        env["HAPI_SESSION_ID"] = "worker"
        for name in ("cocodb-codex-sandboxed", "cocodb-dsh-sandboxed"):
            session = name + "-session"
            self.worker_operation(name, session)
            shim = runpy.run_path(str(ROOT / "bin" / name), run_name="test")
            with mock.patch.dict(os.environ, {**env, "HAPI_SESSION_ID": session}, clear=True), \
                    mock.patch("pathlib.Path.cwd", return_value=self.work), \
                    mock.patch("bridge.owner._runner_marker", return_value="host:worker-marker"), \
                    mock.patch.object(sandbox.sqlite3, "connect", side_effect=AssertionError("host SQLite")), \
                    mock.patch("sys.argv", [name, "argument"]), mock.patch("os.execv", side_effect=SystemExit) as execute:
                with self.assertRaises(SystemExit):
                    shim["main"]()
                self.assertTrue(execute.call_args.args[0].endswith("cocodb-session-sandbox"))
                self.assertEqual(os.environ["COCODB_WORKER_OPERATION_ID"], name)
                self.assertEqual(os.environ["COCODB_WORKER_TASK_REF"], TASK)
                self.assertEqual(os.environ["COCODB_BRIDGE_DAEMON_MODE"], "1")
                auth = {"operation_id": name, "hapi_session_id": session,
                        "credential": os.environ["COCODB_WORKER_CREDENTIAL"]}
                self.assertTrue(client.result(self.request("worker.probe", auth=auth))["ok"])
        self.stop_daemon()
        upstream = self.executable("worker", "import json,sys; print(json.dumps(sys.argv[1:]))\n")
        for name, key in (("cocodb-codex-sandboxed", "COCODB_UPSTREAM_CODEX"),
                          ("cocodb-dsh-sandboxed", "COCODB_UPSTREAM_DSH")):
            output = subprocess.run([str(ROOT / "bin" / name), "verbatim"], env={**env, key: upstream},
                                    cwd=self.outside, capture_output=True, text=True)
            self.assertEqual(output.returncode, 0, output.stderr)
            self.assertEqual(json.loads(output.stdout), ["verbatim"])
            output = subprocess.run([str(ROOT / "bin" / name)], env={**env, key: upstream}, cwd=self.work,
                                    capture_output=True, text=True)
            self.assertEqual(output.returncode, 1)
            self.assertIn(client.UNAVAILABLE, output.stderr)
        with mock.patch.dict(os.environ, env, clear=True), mock.patch("os.getcwd", return_value=str(self.outside)):
            self.assertIsNone(gate.decide({"hook_event_name": "UserPromptSubmit", "session_id": "ordinary"}))
            pre_deny = gate.decide({"hook_event_name": "PreToolUse", "session_id": "ordinary", "cwd": str(self.work)})
            self.assertEqual(pre_deny["hookSpecificOutput"]["permissionDecision"], "deny")
        with mock.patch.dict(os.environ, env, clear=True), mock.patch("os.getcwd", return_value=str(self.work)):
            self.assertEqual(gate.decide({"hook_event_name": "UserPromptSubmit", "session_id": "ordinary"})["decision"], "block")
        with mock.patch.dict(os.environ, {**env, "COCODB_WORKER_CREDENTIAL": "worker-secret"}, clear=True), \
                mock.patch("os.getcwd", return_value=str(self.outside)):
            self.assertEqual(gate.decide({"hook_event_name": "UserPromptSubmit", "session_id": "ordinary"})["reason"],
                             f"{gate.HOOK_BLOCK_MARKER} {client.UNAVAILABLE}")
        # Runner socket directory is always auto-hidden in bwrap even if omitted from sandbox config.
        h_dir = self.outside / "h"
        t_dir = self.outside / "t"
        h_dir.mkdir(exist_ok=True)
        t_dir.mkdir(exist_ok=True)
        bwrap_argv = sandbox.build_argv(
            env["COCODB_SESSION_SANDBOX_CONFIG"], "owner", str(self.work), str(h_dir), str(t_dir),
            ["/bin/true"], environ={**env, "HOME": str(h_dir)}, which=lambda name: sys.executable if name == "bwrap" else "/bin/true",
        )
        runner_dir = str(Path(self.runner_sock).parent.resolve())
        self.assertIn(runner_dir, bwrap_argv)
        idx = bwrap_argv.index(runner_dir)
        self.assertEqual(bwrap_argv[idx - 1], "--tmpfs")

    def test_worker_payload_preserved_and_only_secrets_scrubbed(self):
        result = {"operation_id": "op", "state": "finished", "task_ref": TASK,
                  "assistant_text": "verbatim /home/cclt text " + self.auth["credential"] + " hapi-token"}
        fake = mock.Mock()
        fake.safe.side_effect = lambda text: text.replace("hapi-token", "[REDACTED]")
        raw = json.dumps({"schema_version": client.SCHEMA, "action": "worker.inspect",
                          "auth": self.auth, "params": {"operation_id": "op"}}).encode()
        with mock.patch.object(daemon.owner_broker, "_execute", return_value=result):
            response = daemon.handle_request(raw, "owner", path=self.path, client_factory=lambda: fake)
        self.assertEqual(response["result"]["assistant_text"], "verbatim /home/cclt text [REDACTED] [REDACTED]")


class WorkerCredentialUnitTests(WorkerCredentialContract, unittest.TestCase):
    """Exercise the same credential contract without requiring socket bind privileges."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.sqlite"
        self.work = self.root / "work"
        self.work.mkdir()
        self.outside = self.root / "outside"
        self.outside.mkdir()
        self.auth = {"task_ref": TASK, "owner_epoch": 1, "hapi_session_id": "owner-session",
                     "credential": "owner-secret-for-test"}
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)",
                         (TASK, 1, "owner-session", "native", "owner-op", "ready", 1, None))
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,operation_id,"
                         "started_at,credential_hash) VALUES (?,?,?,?,?,?)",
                         (TASK, 1, "owner-session", "owner-op", 1,
                          hashlib.sha256(self.auth["credential"].encode()).hexdigest()))
        env_patch = mock.patch.dict(os.environ, {}, clear=True)
        env_patch.start()
        self.addCleanup(env_patch.stop)

    def request(self, action, params=None, *, plane="owner", auth=None):
        data = {"schema_version": client.SCHEMA, "action": action, "params": params or {}}
        if plane == "owner":
            data["auth"] = self.auth if auth is None else auth
        return daemon.handle_request(json.dumps(data).encode(), plane, path=self.path)

    def runner(self, action, params=None):
        return client.result(self.request(action, params, plane="runner"))

    def test_hook_bind_existing_managed_owner_without_launch(self):
        # Same retained Owner/native identity as the socket hook regression,
        # exercised through the real hook subprocess without a socket.
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET current_native_session_id=NULL,status='provisioning'")
        params = {"native_session_id": "native", "hapi_session_id": "owner-session"}
        tool = {"payload": {"session_id": "native", "tool_name": "Bash"}}
        with mock.patch.dict(os.environ, COCODB_OWNER_PROBE_COMMAND='["/bin/true"]',
                             COCODB_JOURNAL_REGISTRY=str(self.root / "registry.json"),
                             HOME=str(self.root), PYTHONDONTWRITEBYTECODE="1"):
            self.assertEqual(self.request("hook.session_start", params)["error_code"], "owner_session_mismatch")
            journal.bind(self.path, "native", TASK, "owner", "managed", 1)
            self.assertEqual(self.request("hook.session_start", {**params, "native_session_id": "other-native"})["error_code"],
                             "owner_session_mismatch")
            self.assertEqual(client.result(self.request("hook.pre_tool_use", tool))["hookSpecificOutput"]["permissionDecision"], "deny")
            self.assertIsNone(client.result(self.request("hook.session_start", params)))
            self.assertIsNone(client.result(self.request("hook.session_start", params)))
            self.assertIsNone(client.result(self.request("hook.pre_tool_use", tool)))
            journal.set_hold(self.path, TASK, "owner", True, 1, "park")
            self.assertEqual(client.result(self.request("hook.pre_tool_use", tool))["hookSpecificOutput"]["permissionDecision"], "deny")
        with closing(journal.connect(self.path)) as conn:
            slot = owner._slot(conn, TASK)
            self.assertEqual((slot["current_native_session_id"], slot["status"]), ("native", "ready"))
            self.assertEqual(tuple(conn.execute("SELECT native_session_id,environment_probe_passed FROM owner_instances").fetchone()),
                             ("native", 1))
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM operations").fetchone()[0], 0)
            self.assertIsNone(conn.execute("SELECT 1 FROM bindings WHERE session_id='other-native'").fetchone())

    def test_owner_bind_existing_native_does_not_bypass_terminal_launch(self):
        journal.bind(self.path, "native", TASK, "owner", "managed", 1)
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET current_native_session_id=NULL,status='provisioning'")
            conn.execute("""INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,
                         request_fingerprint,machine_id,state,hapi_session_id,created_at,updated_at,attempt_no,owner_epoch,kind)
                         VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                         ("owner-op", "owner-op", TASK, "owner", "fp", "m", "completed", "owner-session", 1, 1, 1, 1, "owner"))
        with mock.patch.dict(os.environ, COCODB_OWNER_CREDENTIAL=self.auth["credential"]), \
                mock.patch.object(owner, "probe_environment", return_value=True):
            with self.assertRaisesRegex(ValueError, "stale_owner"):
                owner.bind_native(self.path, {"task_ref": TASK, "owner_epoch": 1,
                    "hapi_session_id": "owner-session", "native_session_id": "native"})
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(tuple(conn.execute("SELECT state,native_session_id,updated_at FROM operations").fetchone()),
                             ("completed", None, 1))
            self.assertIsNone(owner._slot(conn, TASK)["current_native_session_id"])

    def test_worker_marker_rejection_is_observable(self):
        self.worker_operation()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET worker_process_marker='host:worker-marker'")
        with self.assertLogs("bridge.owner", level="WARNING") as logged:
            response = self.request("wrapper.claim_worker", {**self.worker_claim_params(), "runner_marker": "wrong"},
                                    plane="runner")
        self.assertEqual(response["error_code"], "hapi_runner_marker_mismatch")
        self.assertIn("hapi_runner_marker_mismatch operation_id=w-op", logged.output[0])
        self.assertNotIn("host:worker-marker", logged.output[0])

    def test_worker_claim_spawning_window_waits_for_dispatch_session(self):
        self.worker_operation(session=None, state="spawning")
        config = self.root / "sandbox.json"
        config.write_text(json.dumps({"allowed_worktree_roots": [str(self.work)]}))
        first_direct = threading.Event()
        statuses = []

        def send(_socket, action, params):
            response = self.request(action, params, plane="runner")
            if action == "wrapper.claim_worker":
                statuses.append(client.result(response)["status"])
                if statuses[-1] == "direct":
                    first_direct.set()
            return response

        def finish_spawn():
            if not first_direct.wait(timeout=2):
                raise AssertionError("wrapper did not reach the spawning window")
            time.sleep(0.03)
            journal.update_operation(self.path, "w-op", hapi_session_id="worker")

        env = {"COCODB_RUNNER_BROKER_SOCKET": "/runner.sock", "HAPI_SESSION_ID": "worker",
               "COCODB_WORKER_CLAIM_RETRY_MS": "1000"}
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(client, "send", side_effect=send), \
                mock.patch.object(owner, "_runner_marker", return_value="host:worker-marker"):
            self.assertTrue(sandbox.managed_worker_session(config, self.work))
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(finish_spawn)
                sandbox.claim_worker_environment(config, self.work)
                future.result(timeout=2)
            owner.require_worker(self.path, "w-op", credential=os.environ["COCODB_WORKER_CREDENTIAL"],
                                 session="worker")
        self.assertEqual(statuses[0], "direct")
        self.assertEqual(statuses[-1], "claimed")
        self.assertEqual(statuses.count("claimed"), 1)
        self.assertEqual(self.request("wrapper.claim_worker", self.worker_claim_params(), plane="runner")["error_code"],
                         "credential_already_claimed")

    def test_worker_claim_spawning_window_expires_fail_closed(self):
        self.worker_operation(session=None, state="spawning")
        config = self.root / "sandbox.json"
        config.write_text(json.dumps({"allowed_worktree_roots": [str(self.work)]}))
        for retry_ms in ("0", "25"):
            with self.subTest(retry_ms=retry_ms), \
                    mock.patch.dict(os.environ, {"COCODB_RUNNER_BROKER_SOCKET": "/runner.sock",
                                                "HAPI_SESSION_ID": "worker",
                                                "COCODB_WORKER_CLAIM_RETRY_MS": retry_ms}, clear=True), \
                    mock.patch.object(client, "send", side_effect=lambda _s, a, p: self.request(a, p, plane="runner")), \
                    mock.patch.object(owner, "_runner_marker", return_value="host:worker-marker"):
                self.assertTrue(sandbox.managed_worker_session(config, self.work))
                with self.assertRaisesRegex(sandbox.SandboxError, "managed worker credential required"):
                    sandbox.claim_worker_environment(config, self.work)
                self.assertNotIn("COCODB_WORKER_CREDENTIAL", os.environ)
                self.assertIsNone(journal.operation(self.path, "w-op")["worker_credential_hash"])

    def test_worker_claim_requires_all_response_fields(self):
        config = self.root / "sandbox.json"
        config.write_text(json.dumps({"allowed_worktree_roots": [str(self.work)]}))
        claimed = {"status": "claimed", "credential": "secret", "operation_id": "w-op", "task_ref": TASK,
                   "work_item_id": "item", "owner_epoch": 1}
        for key in ("credential", "operation_id", "task_ref", "work_item_id", "owner_epoch"):
            for invalid in (None, ""):
                with self.subTest(key=key, invalid=invalid), \
                        mock.patch.dict(os.environ, {"COCODB_RUNNER_BROKER_SOCKET": "/runner.sock",
                                                    "HAPI_SESSION_ID": "worker"}, clear=True), \
                        mock.patch.object(client, "send", return_value={
                            "status": "ok", "result": {**claimed, key: invalid}}), \
                        mock.patch.object(owner, "_runner_marker", return_value="host:worker-marker"):
                    with self.assertRaisesRegex(sandbox.SandboxError, "missing or invalid " + key):
                        sandbox.claim_worker_environment(config, self.work)
                    self.assertNotIn("COCODB_WORKER_CREDENTIAL", os.environ)
            missing = {field: value for field, value in claimed.items() if field != key}
            with self.subTest(key=key, missing=True), \
                    mock.patch.dict(os.environ, {"COCODB_RUNNER_BROKER_SOCKET": "/runner.sock",
                                                "HAPI_SESSION_ID": "worker"}, clear=True), \
                    mock.patch.object(client, "send", return_value={"status": "ok", "result": missing}), \
                    mock.patch.object(owner, "_runner_marker", return_value="host:worker-marker"):
                with self.assertRaisesRegex(sandbox.SandboxError, "missing or invalid " + key):
                    sandbox.claim_worker_environment(config, self.work)

    def test_claim_prefers_daemon_worktree_roots(self):
        self.worker_operation()
        config = self.root / "sandbox.json"
        config.write_text(json.dumps({"allowed_worktree_roots": [str(self.work)]}))
        params = self.worker_claim_params()
        with mock.patch.dict(os.environ, {"COCODB_SESSION_SANDBOX_CONFIG": str(config)}):
            self.assertEqual(self.request("wrapper.claim_worker", {
                **params, "cwd": str(self.outside), "allowed_worktree_roots": [str(self.outside)]},
                plane="runner")["error_code"], "worktree_mismatch")
            del params["allowed_worktree_roots"]
            self.assertEqual(self.runner("wrapper.claim_worker", params)["status"], "claimed")

    def test_additive_v9_worker_migration_preserves_rows(self):
        self.worker_operation()
        with journal.transaction(self.path) as conn:
            for column in ("worker_credential_hash", "worker_credential_issued_at", "worker_process_marker"):
                conn.execute("ALTER TABLE operations DROP COLUMN " + column)
            conn.execute("PRAGMA user_version=9")
        for _ in range(2):
            with closing(journal.connect(self.path, write=True)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
                row = conn.execute("SELECT * FROM operations WHERE operation_id='w-op'").fetchone()
                self.assertEqual(row["hapi_session_id"], "worker")
                self.assertIsNone(row["worker_credential_hash"])
        self.assertEqual(self.runner("wrapper.claim_worker", self.worker_claim_params())["status"], "claimed")

    def test_gate_identifies_worker_credential_outside_worktrees(self):
        with mock.patch.dict(os.environ, {"COCODB_RUNNER_BROKER_SOCKET": "/unavailable/runner.sock",
                                          "COCODB_WORKER_CREDENTIAL": "worker-secret"}), \
                mock.patch.object(client, "send", side_effect=client.DaemonUnavailableError(client.UNAVAILABLE)):
            decision = gate.decide({"hook_event_name": "UserPromptSubmit", "session_id": "worker",
                                    "cwd": str(self.outside)})
        self.assertEqual(decision["reason"], f"{gate.HOOK_BLOCK_MARKER} {client.UNAVAILABLE}")

    def test_worker_shims_claim_and_preserve_unmanaged_environment(self):
        config = self.root / "sandbox.json"
        config.write_text(json.dumps({"allowed_worktree_roots": [str(self.work)],
                                     "worker_commands": {"codex_worker": "/bin/echo", "dsh_worker": "/bin/echo"}}))
        for name in ("cocodb-codex-sandboxed", "cocodb-dsh-sandboxed"):
            self.worker_operation(name, name)
            shim = runpy.run_path(str(ROOT / "bin" / name), run_name="test")
            env = {"COCODB_RUNNER_BROKER_SOCKET": "/runner.sock", "HAPI_SESSION_ID": name,
                   "COCODB_OWNER_BROKER_SOCKET": "/owner.sock", "CUSTOM_SENTINEL": "unchanged",
                   "COCODB_SESSION_SANDBOX_CONFIG": str(config)}
            def send(_socket, action, params):
                return self.request(action, params, plane="runner")
            with mock.patch.dict(os.environ, env, clear=True), \
                    mock.patch.object(client, "send", side_effect=send) as transport, \
                    mock.patch.object(owner, "_runner_marker", return_value="host:worker-marker"), \
                    mock.patch("pathlib.Path.cwd", return_value=self.work), \
                    mock.patch.object(sys, "argv", [name, "literal argument"]), \
                    mock.patch("os.execv", side_effect=SystemExit) as execute:
                with self.assertRaises(SystemExit):
                    shim["main"]()
                self.assertTrue(execute.call_args.args[0].endswith("cocodb-session-sandbox"))
                self.assertEqual(os.environ["COCODB_WORKER_OPERATION_ID"], name)
                self.assertEqual(os.environ["COCODB_WORKER_TASK_REF"], TASK)
                self.assertEqual(os.environ["CUSTOM_SENTINEL"], "unchanged")
                owner.require_worker(self.path, name, credential=os.environ["COCODB_WORKER_CREDENTIAL"], session=name)
                self.assertEqual([call.args[1] for call in transport.call_args_list],
                                 ["wrapper.is_managed_worker", "wrapper.claim_worker"])
            env["HAPI_SESSION_ID"] = "ordinary"
            with mock.patch.dict(os.environ, env, clear=True), \
                    mock.patch.object(client, "send", side_effect=send) as transport, \
                    mock.patch("pathlib.Path.cwd", return_value=self.outside), \
                    mock.patch.object(sys, "argv", [name, "literal argument"]), \
                    mock.patch("os.execv", side_effect=SystemExit) as execute:
                before = dict(os.environ)
                with self.assertRaises(SystemExit):
                    shim["main"]()
                self.assertEqual(dict(os.environ), before)
                self.assertEqual(execute.call_args.args[1][1:], ["literal argument"])
                self.assertEqual([call.args[1] for call in transport.call_args_list], ["wrapper.is_managed_worker"])


if __name__ == "__main__":
    unittest.main()
