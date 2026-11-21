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
import time
import unittest
from unittest import mock

from bridge import bridge_daemon as daemon, daemon_client as client, gate, journal, owner_hook, sandbox

ROOT = Path(__file__).resolve().parents[1]
TASK = "org/repo#1"


class BridgeDaemonTests(unittest.TestCase):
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
        for action in daemon.OWNER_ACTIONS | {"unknown"}:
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
        output = subprocess.run([str(ROOT / "bin/cocodb-owner-env-probe")], env=self.env,
                                capture_output=True, text=True)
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
            self.assertEqual(reply["hookSpecificOutput"]["permissionDecisionReason"], client.UNAVAILABLE)
            self.assertEqual(gate.decide({"hook_event_name": "UserPromptSubmit", "session_id": "native"})["reason"],
                             client.UNAVAILABLE)
        output = subprocess.run([str(ROOT / "bin/cocodb-owner-env-probe")], env=self.env,
                                capture_output=True, text=True)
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
                which=lambda name: "/usr/bin/bwrap" if name == "bwrap" else None)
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
        journal.bind(self.path, "worker", TASK, "item", "managed")
        env = {key: value for key, value in self.env.items() if not key.startswith("COCODB_OWNER_")}
        env["HAPI_SESSION_ID"] = "worker"
        for name in ("cocodb-codex-sandboxed", "cocodb-dsh-sandboxed"):
            shim = runpy.run_path(str(ROOT / "bin" / name), run_name="test")
            with mock.patch.dict(os.environ, env, clear=True), mock.patch("pathlib.Path.cwd", return_value=self.work), \
                    mock.patch.object(sandbox.sqlite3, "connect", side_effect=AssertionError("host SQLite")), \
                    mock.patch("sys.argv", [name, "argument"]), mock.patch("os.execv", side_effect=SystemExit) as execute:
                with self.assertRaises(SystemExit):
                    shim["main"]()
                self.assertTrue(execute.call_args.args[0].endswith("cocodb-session-sandbox"))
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
        # Runner socket directory is always auto-hidden in bwrap even if omitted from sandbox config.
        h_dir = self.outside / "h"
        t_dir = self.outside / "t"
        h_dir.mkdir(exist_ok=True)
        t_dir.mkdir(exist_ok=True)
        bwrap_argv = sandbox.build_argv(
            env["COCODB_SESSION_SANDBOX_CONFIG"], "owner", str(self.work), str(h_dir), str(t_dir),
            ["/bin/true"], environ={**env, "HOME": str(h_dir)}, which=lambda name: "/usr/bin/bwrap" if name == "bwrap" else "/bin/true",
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


if __name__ == "__main__":
    unittest.main()
