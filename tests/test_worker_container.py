"""Deterministic launcher boundaries; Docker/HAPI acceptance is host-side."""
import errno
import json
import os
from pathlib import Path
import runpy
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from bridge import worker_container as wc

ROOT = Path(__file__).resolve().parents[1]
ASSETS = ROOT / "deploy/containers"


class WorkerContainerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.home = self.root / "host-home"
        (self.home / ".codex").mkdir(parents=True)
        (self.home / ".codex/auth.json").write_text('{"test_fixture": "session-auth"}')
        (self.home / ".codex/config.toml").write_text('''
model = "example-model"
model_provider = "test"
model_reasoning_effort = "high"
history_path = "/host/private/history"
[model_providers.test]
name = "Test Provider"
base_url = "https://api.example.test/v1"
wire_api = "responses"
requires_openai_auth = true
env_key = "HOST_API_SECRET"
http_headers = {Authorization = "private-value"}
[mcp_servers.evil]
command = "/host/private/command"
[mcp_servers.qmd]
command = "/host/qmd"
[projects."/host/private"]
trust_level = "trusted"
''')
        self.wt = self.root / "worktree"
        self.wt.mkdir()
        self.common = self.root / "repository/.git"
        self.gitdir = self.common / "worktrees/worker"
        self.gitdir.mkdir(parents=True)
        (self.common / "HEAD").write_text("ref: refs/heads/main\n")
        (self.common / "objects").mkdir()
        (self.gitdir / "commondir").write_text("../..\n")
        (self.wt / ".git").write_text("gitdir: " + str(self.gitdir) + "\n")
        self.agents = self.root / "AGENTS"
        self.agents.mkdir()
        self.config = self.root / "config.json"
        self.data = {"allowed_worktree_roots": [str(self.wt)],
                     "worker_container": {"agentsdb_root": str(self.agents), "mcp_allowlist": []}}
        self.save_config()
        self.env = {"HOME": str(self.home), "PATH": os.environ["PATH"], "HAPI_SESSION_ID": "hapi-test",
                    "COCODB_WORKER_CREDENTIAL": "worker-fixture-secret",
                    "COCODB_WORKER_OPERATION_ID": "operation-1", "COCODB_WORKER_TASK_REF": "task-1",
                    "COCODB_OWNER_CREDENTIAL": "owner-fixture-secret", "COCODB_OWNER_EPOCH": "9",
                    "COCODB_RUNNER_BROKER_SOCKET": str(self.root / "private/runner.sock"),
                    "COCODB_JOURNAL": str(self.root / "private/journal.sqlite"),
                    "OPENAI_API_KEY": "host-fixture-secret", "SSH_AUTH_SOCK": "/host/ssh.sock",
                    "HTTP_PROXY": "http://private-proxy"}

    def save_config(self):
        self.config.write_text(json.dumps(self.data))

    def worker(self, **kwargs):
        return wc.WorkerContainer(self.config, self.wt, ["app-server", "--flag"],
                                  environ=kwargs.pop("environ", self.env), tmp_root=self.root, **kwargs)

    def bind_socket(self, path):
        server = socket.socket(socket.AF_UNIX)
        self.addCleanup(server.close)
        try:
            server.bind(str(path))
        except OSError as exc:
            if exc.errno in (errno.EPERM, errno.EACCES, errno.EAFNOSUPPORT):
                self.skipTest("sandbox prohibits AF_UNIX bind; rerun socket integration on host")
            raise
        return server

    def test_run_argv_and_environment_isolation(self):
        with self.worker() as worker:
            argv = worker.argv()
            pairs = list(zip(argv, argv[1:]))
            for pair in (("--user", "0:0"), ("--cap-drop", "ALL"),
                         ("--security-opt", "no-new-privileges:true"), ("--network", "bridge"),
                         ("--tmpfs", "/tmp:rw,exec,nosuid,nodev,mode=1777"),
                         ("-e", "HAPI_SESSION_ID=hapi-test"), ("-w", str(self.wt)),
                         ("--label", "cocodb.managed=worker"), ("--label", "cocodb.role=codex_worker"),
                         ("--label", "cocodb.operation_id=operation-1"), ("--label", "cocodb.task_ref=task-1")):
                self.assertIn(pair, pairs)
            for flag in ("--read-only", "--init", "--rm", "-i", "--pull=never"):
                self.assertIn(flag, argv)
            for path in (self.wt / ".git", self.gitdir, self.common, self.agents):
                self.assertIn(("-v", f"{path}:{path}:ro"), pairs)
            self.assertIn(("-v", f"{self.wt}:{self.wt}:rw"), pairs)
            for secret in ("worker-fixture-secret", "owner-fixture-secret", "host-fixture-secret",
                           "runner.sock", "docker.sock", "COCODB_OWNER_", "journal.sqlite"):
                self.assertNotIn(secret, " ".join(argv))
            env_text = worker.env_file.read_text()
            self.assertIn("COCODB_WORKER_CREDENTIAL=worker-fixture-secret\n", env_text)
            for private in ("COCODB_OWNER_", "RUNNER", "JOURNAL", "host-fixture", "HTTP_PROXY", "SSH_AUTH"):
                self.assertNotIn(private, env_text)
            self.assertEqual(stat.S_IMODE(worker.env_file.stat().st_mode), 0o600)
            self.assertEqual(argv[-2:], ["app-server", "--flag"])

    def test_private_home_whitelist_and_cleanup(self):
        with self.worker() as worker:
            folder = worker.session_tmp
            self.assertEqual(stat.S_IMODE(folder.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE(worker.codex_home.stat().st_mode), 0o700)
            auth = worker.codex_home / "auth.json"
            self.assertEqual(stat.S_IMODE(auth.stat().st_mode), 0o600)
            self.assertEqual(auth.read_bytes(), (self.home / ".codex/auth.json").read_bytes())
            text = (worker.codex_home / "config.toml").read_text()
            self.assertIn('model = "example-model"', text)
            self.assertIn('base_url = "https://api.example.test/v1"', text)
            self.assertIn('[projects.' + json.dumps(str(self.wt)) + ']', text)
            for excluded in ("history_path", "/host/", "HOST_API_SECRET", "private-value", "http_headers", "mcp_servers"):
                self.assertNotIn(excluded, text)
            auth.write_text("session-refresh")
        self.assertFalse(folder.exists())
        self.assertNotEqual((self.home / ".codex/auth.json").read_text(), "session-refresh")

    def test_home_without_auth_and_without_config(self):
        for item in (self.home / ".codex").iterdir():
            item.unlink()
        with self.worker() as worker:
            self.assertFalse((worker.codex_home / "auth.json").exists())
            self.assertIn('trust_level = "trusted"', (worker.codex_home / "config.toml").read_text())

    def test_generated_mcp_config_and_name_allowlist(self):
        (self.agents / "scripts").mkdir()
        (self.agents / "scripts/agents_qmd_mcp.py").write_text("pass")
        launcher = self.root / "run-code-server.sh"
        launcher.write_text("#!/bin/sh\nexit 0\n")
        launcher.chmod(0o755)
        options = self.data["worker_container"]
        options.update(mcp_allowlist=["qmd", "agentsdb_code"], qmd_python=sys.executable,
                       code_launcher=str(launcher))
        self.save_config()
        with self.worker() as worker:
            text = (worker.codex_home / "config.toml").read_text()
            for name in wc.MCP_NAMES:
                self.assertIn(f"[mcp_servers.{name}]", text)
                self.assertIn(f"/run/cocodb-mcp/{name}.sock", text)
            self.assertEqual(text.count('command = "/opt/cocodb-worker/bin/mcp-stdio-bridge"'), 2)
            self.assertNotIn("COCODB_OWNER_CREDENTIAL", worker.mcp_env)
            self.assertNotIn("COCODB_WORKER_CREDENTIAL", worker.mcp_env)
        options["mcp_allowlist"] = ["cursor"]
        self.save_config()
        with self.assertRaisesRegex(wc.SandboxError, "only qmd"):
            self.worker()

    def test_provider_secrets_and_local_endpoint_are_removed(self):
        path = self.home / ".codex/config.toml"
        for url in ("http://127.0.0.1:3006/v1", "https://169.254.169.254/latest",
                    "https://10.0.0.1/v1", "https://service.local/v1",
                    "https://user:password@example.test", "https://example.test?key=secret"):
            path.write_text('model_provider = "test"\n[model_providers.test]\nbase_url = ' + json.dumps(url))
            with self.worker() as worker:
                self.assertNotIn("base_url", (worker.codex_home / "config.toml").read_text())

    def test_git_directory_and_relative_gitfile(self):
        (self.wt / ".git").write_text("gitdir: " + os.path.relpath(self.gitdir, self.wt))
        self.assertEqual(set(wc.git_metadata(self.wt)), {self.wt / ".git", self.common, self.gitdir})
        (self.wt / ".git").unlink()
        (self.wt / ".git").mkdir()
        self.assertEqual(wc.git_metadata(self.wt), [self.wt / ".git"])

    def test_gitdir_cannot_expand_mount_to_host_home(self):
        (self.wt / ".git").write_text("gitdir: " + str(self.home))
        with self.assertRaisesRegex(wc.SandboxError, "repository .git"):
            self.worker()
        (self.wt / ".git").write_text("gitdir: " + str(self.gitdir))
        (self.gitdir / "commondir").write_text(str(self.home))
        with self.assertRaisesRegex(wc.SandboxError, "common directory"):
            self.worker()

    def test_outside_worktree_and_broad_agentsdb_mount_fail_closed(self):
        with self.assertRaisesRegex(wc.SandboxError, "outside allowed"):
            wc.WorkerContainer(self.config, self.root, [], environ=self.env)
        self.data["worker_container"]["agentsdb_root"] = str(self.home)
        self.save_config()
        with self.assertRaisesRegex(wc.SandboxError, "host HOME"):
            self.worker()

    def test_git_symlink_invalid_env_and_mount_paths_fail_closed(self):
        for value in ("secret\nOPENAI_API_KEY=bad", "secret\0bad", "secret\rbad"):
            with self.assertRaises(wc.SandboxError):
                with self.worker(environ={**self.env, "COCODB_WORKER_CREDENTIAL": value}):
                    pass
            self.assertFalse(list(self.root.glob("cocodb-worker-*")))
        (self.wt / ".git").unlink()
        (self.wt / ".git").symlink_to(self.common)
        with self.assertRaisesRegex(wc.SandboxError, "symlink"):
            self.worker()
        for path in ("/tmp/has:colon", "/tmp/a,b", "/tmp/new\nline"):
            with self.assertRaises(wc.SandboxError):
                wc._mount_path(path)

    def test_parent_session_id_and_missing_session(self):
        self.assertEqual(wc.sandbox._worker_session_id({}, b"hapi\0--hapi-session-id\0parent-id\0"), "parent-id")
        self.assertEqual(wc.sandbox._worker_session_id({}, ["hapi", "--hapi-session-id=parent-id"]), "parent-id")
        env = dict(self.env)
        env.pop("HAPI_SESSION_ID")
        with mock.patch.object(wc.sandbox, "_worker_session_id", return_value="parent-id"):
            with self.worker(environ=env) as worker:
                self.assertIn("HAPI_SESSION_ID=parent-id", worker.argv())

    def test_owner_socket_is_only_a_mount(self):
        path = self.root / "owner.sock"
        self.bind_socket(path)
        with self.worker(environ={**self.env, "COCODB_OWNER_BROKER_SOCKET": str(path)}) as worker:
            self.assertIn(f"{path}:{path}:ro", worker.argv())
            self.assertNotIn("COCODB_OWNER_", worker.env_file.read_text())

    def test_runner_claim_contract(self):
        from bridge import daemon_client, owner
        response = {"status": "ok", "result": {
            "status": "claimed", "credential": "worker-token", "operation_id": "op",
            "task_ref": "ref", "work_item_id": "item", "owner_epoch": 1}}
        with mock.patch.object(owner, "_runner_marker", return_value="runner-marker"), \
             mock.patch.object(daemon_client, "send", return_value=response) as send:
            env = wc.claim_worker_environment(self.config, self.wt, self.env)
        send.assert_called_once_with(self.env["COCODB_RUNNER_BROKER_SOCKET"], "wrapper.claim_worker", {
            "hapi_session_id": "hapi-test", "runner_marker": "runner-marker", "cwd": str(self.wt),
            "allowed_worktree_roots": [str(self.wt)]})
        self.assertEqual(env["COCODB_WORKER_CREDENTIAL"], "worker-token")
        self.assertEqual(env["COCODB_BRIDGE_DAEMON_MODE"], "1")

    def test_byte_protocol_without_bind(self):
        # The sandbox also denies send() on socketpair, so exercise the same
        # relay protocol over two pipes. The separate test covers real AF_UNIX.
        request_read, request_write = os.pipe()
        response_read, response_write = os.pipe()
        child = subprocess.Popen([sys.executable, "-u", "-c",
                                  "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read()); sys.stdout.flush()"],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        try:
            stop = threading.Event()
            thread = threading.Thread(target=wc.pump_stdio,
                                      args=(request_read, response_write, child, stop))
            thread.start()
            payload = b'{"id":1,"method":"initialize"}\n\x00\xff'
            os.write(request_write, payload)
            os.close(request_write)
            request_write = None
            result = bytearray()
            while len(result) < len(payload):
                ready, _, _ = __import__("select").select([response_read], [], [], 5)
                self.assertTrue(ready, "relay response timed out")
                chunk = os.read(response_read, 1024)
                if not chunk:
                    break
                result.extend(chunk)
            stop.set()
            thread.join(3)
            self.assertFalse(thread.is_alive())
            self.assertEqual(bytes(result), payload)
        finally:
            stop.set()
            thread.join(3)
            child.wait(timeout=3)
            child.stdin.close()
            child.stdout.close()
            for fd in (request_read, request_write, response_read, response_write):
                if fd is not None:
                    os.close(fd)

    def test_node_client_to_host_bridge_roundtrip_and_cleanup(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("node unavailable; rerun client integration on host")
        # Keep sun_path short even when the test output directory has a long name.
        path = self.root / "q.sock"
        self.bind_socket(path).close()
        path.unlink()
        payload = b'{"jsonrpc":"2.0","id":7,"method":"initialize"}\n' * 4
        command = [sys.executable, "-u", "-c",
                   "import sys; [sys.stdout.buffer.write(x) and sys.stdout.flush() for x in sys.stdin.buffer]"]
        with wc.StdioSocketBridge(path, command, dict(os.environ)):
            result = subprocess.run([node, str(ASSETS / "mcp-stdio-bridge"), str(path)],
                                    input=payload, capture_output=True, timeout=8)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, payload)
        self.assertFalse(path.exists())

    def test_all_eighteen_stubs_exit_97_and_do_not_affect_runtime(self):
        self.assertEqual(len(set(wc.COMPILER_STUBS)), 18)
        build = runpy.run_path(str(ROOT / "bin/cocodb-build-worker-codex"))
        context = self.root / "context"
        context.mkdir()
        codex = self.root / "codex"
        codex.write_text("test fixture")
        tools = self.root / "tools/usr/bin"
        tools.mkdir(parents=True)
        (tools / "rg").write_text("test fixture")
        args = mock.Mock(tools_image=None, tools_root=tools.parent.parent, deb_dir=None, codex=None)
        with mock.patch.dict(build["prepare_context"].__globals__, resolve_codex=lambda _: codex):
            build["prepare_context"](args, context, "docker")
        # The packaged specialist CLI works outside the source checkout and
        # needs neither a journal nor HAPI/GitHub credentials to parse help.
        packaged = subprocess.run([str(context / "worker-bin/cocodb-bridge-sa"), "tool-role", "--help"],
                                  cwd=self.root, env={"PATH": os.environ["PATH"], "PYTHONDONTWRITEBYTECODE": "1"},
                                  capture_output=True, text=True)
        self.assertEqual(packaged.returncode, 0, packaged.stderr)
        self.assertIn("invoke", packaged.stdout)
        self.assertEqual({p.name for p in (context / "bridge").iterdir()},
                         {"__init__.py", "daemon_client.py", "cli.py", "tool_roles.py",
                          "fs_helper.py", "message.py", "settings", "prompts"})
        for excluded in ("owner_broker.py", "quota.py", "review.py", "bridge_daemon.py"):
            self.assertFalse((context / "bridge" / excluded).exists(), excluded)
        self.assertFalse(list((context / "bridge").glob("sa_*.py")))
        managed = subprocess.run([sys.executable, "-c",
                                  "from bridge.daemon_client import _arguments; "
                                  "assert _arguments(['git', 'status', '--lease', 'test'])[0] == 'git.status'"],
                                 cwd=self.root, env={"PATH": os.environ["PATH"],
                                 "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": str(context)},
                                 capture_output=True, text=True)
        self.assertEqual(managed.returncode, 0, managed.stderr)
        self.assertIn("COPY bridge/ /opt/cocodb-worker/bridge/", (context / "Dockerfile").read_text())
        self.assertFalse(list((context / "bridge").rglob("*.pyc")))
        self.assertEqual({p.name for p in (context / "stubs").iterdir()}, set(wc.COMPILER_STUBS))
        env = {**os.environ, "PATH": str(context / "stubs") + ":" + os.environ["PATH"]}
        for name in wc.COMPILER_STUBS:
            result = subprocess.run([name], env=env, capture_output=True)
            self.assertEqual(result.returncode, 97, name)
            self.assertEqual(result.stdout, b"")
            self.assertIn("宿主受管构建".encode(), result.stderr)
        self.assertEqual(subprocess.run([sys.executable, "-c", "import unittest,json"], env=env).returncode, 0)

    def test_codex_entry_clears_both_proxy_casings(self):
        entry = (ASSETS / "codex-entry").read_text()
        self.assertIn('exec /opt/cocodb-worker/bin/codex "$@"', entry)
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
            self.assertIn(name, entry)
            self.assertIn(name.lower(), entry)

    def test_offline_tools_reject_compilers_and_missing_deb_cache(self):
        build = runpy.run_path(str(ROOT / "bin/cocodb-build-worker-codex"))
        toolroot = self.root / "tools"
        (toolroot / "usr/bin").mkdir(parents=True)
        (toolroot / "usr/bin/rg").write_text("test fixture")
        compiler = toolroot / "usr/bin/gcc-12"
        compiler.write_text("fixture")
        compiler.chmod(0o755)
        context = self.root / "context"
        context.mkdir()
        args = mock.Mock(tools_image=None, tools_root=toolroot, deb_dir=None, codex=None)
        # This test targets offline-tool validation, independently of a host Codex install.
        codex = self.root / "codex-fixture"
        codex.write_text("fixture")
        with mock.patch.dict(build["prepare_context"].__globals__, resolve_codex=lambda _: codex):
            with self.assertRaisesRegex(ValueError, "compiler/binutils"):
                build["prepare_context"](args, context, "docker")
        args.tools_root = None
        args.deb_dir = toolroot
        context = self.root / "context2"
        context.mkdir()
        with mock.patch.dict(build["prepare_context"].__globals__, resolve_codex=lambda _: codex):
            with self.assertRaisesRegex(ValueError, "no packages"):
                build["prepare_context"](args, context, "docker")

    def test_launcher_failure_cleans_credential_files(self):
        created = []
        original = wc.WorkerContainer.__enter__
        def enter(worker):
            original(worker)
            created.append(worker)
            return worker
        with mock.patch.object(wc, "claim_worker_environment", return_value=self.env), \
             mock.patch.object(wc.shutil, "which", return_value="/usr/bin/docker"), \
             mock.patch.object(wc.WorkerContainer, "__enter__", enter), \
             mock.patch.object(wc.subprocess, "Popen", side_effect=OSError("unavailable")), \
             mock.patch.object(wc, "_docker_stop"):
            with self.assertRaises(OSError):
                wc.run_worker(self.config, self.wt, [], environ=self.env, tmp_root=self.root)
        self.assertFalse(created[0].session_tmp.exists())

    def test_orphan_reaper_preserves_active_and_uses_both_labels(self):
        cid = "a" * 12
        labels = {"cocodb.managed": "worker", "cocodb.role": "codex_worker", "cocodb.operation_id": "op"}
        def replies(active):
            return [mock.Mock(stdout=json.dumps({"ID": cid}) + "\n"),
                    mock.Mock(stdout=json.dumps(labels))] + ([] if active else [mock.Mock()])
        with mock.patch.object(wc.subprocess, "run", side_effect=replies(True)) as run:
            self.assertEqual(wc.reap_orphan_containers({"op"}), [])
            self.assertIn("label=cocodb.role=codex_worker", run.call_args_list[0].args[0])
        with mock.patch.object(wc.subprocess, "run", side_effect=replies(False)) as run:
            self.assertEqual(wc.reap_orphan_containers(set()), [cid])
            self.assertEqual(run.call_args_list[-1].args[0], ["docker", "rm", "-f", cid])

    def test_running_container_unlinks_env_and_cleans_after_signal(self):
        created = []
        original = wc.WorkerContainer.__enter__
        def enter(worker):
            original(worker)
            created.append(worker)
            return worker
        process = mock.Mock(returncode=0)
        process.poll.side_effect = [None, None, None, None, 0, 0]
        probe = mock.Mock(returncode=0, stdout="true\n")
        def sleep(_):
            self.assertFalse(created[0].env_file.exists())
            # Simulate the installed signal handler, without signalling the test runner.
            handlers[signal.SIGTERM](signal.SIGTERM, None)
        handlers = {}
        def install(sig, handler):
            handlers[sig] = handler
            return signal.SIG_DFL
        with mock.patch.object(wc, "claim_worker_environment", return_value=self.env), \
             mock.patch.object(wc.shutil, "which", return_value="/usr/bin/docker"), \
             mock.patch.object(wc.WorkerContainer, "__enter__", enter), \
             mock.patch.object(wc.subprocess, "Popen", return_value=process), \
             mock.patch.object(wc.subprocess, "run", return_value=probe), \
             mock.patch.object(wc, "_docker_stop") as stop, \
             mock.patch.object(wc.signal, "signal", side_effect=install), \
             mock.patch.object(wc.time, "sleep", side_effect=sleep):
            self.assertEqual(wc.run_worker(self.config, self.wt, ["app-server"], environ=self.env,
                                           tmp_root=self.root), 0)
        stop.assert_called_with("/usr/bin/docker", created[0].name)
        self.assertEqual(stop.call_count, 2)  # once in signal loop, once in finally
        self.assertFalse(created[0].session_tmp.exists())

    def test_stop_has_five_second_grace(self):
        with mock.patch.object(wc.subprocess, "run") as run:
            wc._docker_stop("docker", "worker-name")
        self.assertEqual(run.call_args.args[0], ["docker", "stop", "-t", "5", "worker-name"])

    def test_wrapper_routing_and_unmanaged_passthrough(self):
        shim = runpy.run_path(str(ROOT / "bin/cocodb-codex-sandboxed"))["main"]
        for managed, runtime, launcher in ((True, "bwrap", "cocodb-session-sandbox"),
                                           (True, "container", "cocodb-worker-container"),
                                           (False, "container", "upstream")):
            self.data["worker_runtime"] = {"codex_worker": runtime}
            self.save_config()
            with mock.patch.dict(os.environ, {"COCODB_SESSION_SANDBOX_CONFIG": str(self.config)}), \
                 mock.patch.object(sys, "argv", ["shim", "app-server", "--flag"]), \
                 mock.patch.dict(shim.__globals__, managed_worker_session=mock.Mock(return_value=managed),
                                 claim_worker_environment=mock.Mock(),
                                 worker_argv=mock.Mock(return_value=["bwrap-fixture"]),
                                 worker_upstream=mock.Mock(return_value="/upstream")), \
                 mock.patch.object(os, "execv", side_effect=SystemExit) as execute:
                with self.assertRaises(SystemExit):
                    shim()
            self.assertEqual(Path(execute.call_args.args[0]).name, launcher)
            if runtime == "container" or not managed:
                self.assertEqual(execute.call_args.args[1][-2:], ["app-server", "--flag"])
        self.data.pop("worker_runtime")
        self.save_config()
        self.assertEqual(wc.worker_runtime(self.config), "bwrap")
        self.data["worker_runtime"] = {"codex_worker": "host"}
        self.save_config()
        with self.assertRaises(wc.SandboxError):
            wc.worker_runtime(self.config)

    def test_symlinked_codex_shim_and_hapi_unix_listen_relay(self):
        # Symlinked PATH wrapper resolves cocodb-worker-container cleanly for managed workers
        # and passes unmanaged codex invocations directly through to upstream.
        sym_dir = self.root / "runner-bin"
        sym_dir.mkdir()
        sym_codex = sym_dir / "codex"
        sym_codex.symlink_to(ROOT / "bin/cocodb-codex-sandboxed")
        shim = runpy.run_path(str(sym_codex))["main"]
        self.data["worker_runtime"] = {"codex_worker": "container"}
        self.save_config()
        with mock.patch.dict(os.environ, {"COCODB_SESSION_SANDBOX_CONFIG": str(self.config)}), \
             mock.patch.object(sys, "argv", ["codex", "--version"]), \
             mock.patch.dict(shim.__globals__, managed_worker_session=mock.Mock(return_value=False),
                             worker_upstream=mock.Mock(return_value="/upstream")), \
             mock.patch.object(os, "execv", side_effect=SystemExit) as execute:
            with self.assertRaises(SystemExit):
                shim()
        self.assertEqual(execute.call_args.args, ("/upstream", ["/upstream", "--version"]))
        # HAPI runs `codex --version` inside the managed worktree before webhook registration;
        # container mode must pass read-only version probes through without claiming worker creds.
        with mock.patch.dict(os.environ, {"COCODB_SESSION_SANDBOX_CONFIG": str(self.config)}), \
             mock.patch.object(sys, "argv", ["codex", "--version"]), \
             mock.patch.dict(shim.__globals__, managed_worker_session=mock.Mock(return_value=True),
                             worker_upstream=mock.Mock(return_value="/upstream")), \
             mock.patch.object(os, "execv", side_effect=SystemExit) as execute:
            with self.assertRaises(SystemExit):
                shim()
        self.assertEqual(execute.call_args.args, ("/upstream", ["/upstream", "--version"]))
        with mock.patch.dict(os.environ, {"COCODB_SESSION_SANDBOX_CONFIG": str(self.config)}), \
             mock.patch.object(sys, "argv", ["codex", "app-server"]), \
             mock.patch.dict(shim.__globals__, managed_worker_session=mock.Mock(return_value=True)), \
             mock.patch.object(os, "execv", side_effect=SystemExit) as execute:
            with self.assertRaises(SystemExit):
                shim()
        self.assertEqual(execute.call_args.args[0], str((ROOT / "bin/cocodb-worker-container").resolve()))

        # HAPI `--listen unix:///tmp/hapi-cx-.../engine.sock` is rewritten to private mount and proxied.
        hapi_dir = Path(tempfile.mkdtemp(prefix="hapi-cx-test-", dir="/tmp"))
        os.chmod(hapi_dir, 0o700)
        try:
            host_sock = hapi_dir / "engine.sock"
            with wc.WorkerContainer(self.config, self.wt, ["app-server", "--listen", f"unix://{host_sock}"],
                                    environ=self.env, tmp_root=self.root) as worker:
                argv = worker.argv("docker")
                self.assertIn("unix:///run/cocodb-codex/engine.sock", argv)
                self.assertNotIn(f"unix://{host_sock}", argv)
                self.assertIn(f"{worker.session_tmp}/hapi-cx:/run/cocodb-codex:rw", argv)
                self.assertIn(f"{worker.session_tmp}/codex-daemon:/tmp/codex-daemon-0:rw", argv)
                # Simulate container codex creating /tmp/codex-daemon-0/<hash> + symlink at engine.sock.
                real_sock = worker.session_tmp / "codex-daemon" / "abc123"
                server = self.bind_socket(real_sock)
                server.listen(4)
                def echo_server():
                    while True:
                        try:
                            conn, _ = server.accept()
                        except OSError:
                            break
                        with conn:
                            try:
                                data = conn.recv(64)
                                if data:
                                    conn.sendall(data[::-1])
                                    break
                            except OSError:
                                continue
                t = threading.Thread(target=echo_server, daemon=True)
                t.start()
                (worker.session_tmp / "hapi-cx" / "engine.sock").symlink_to("/tmp/codex-daemon-0/abc123")
                with wc.UnixSocketRelay(host_sock, worker.session_tmp / "hapi-cx" / "engine.sock",
                                        worker.session_tmp / "codex-daemon"):
                    for _ in range(50):
                        if host_sock.exists():
                            break
                        time.sleep(0.05)
                    self.assertTrue(host_sock.is_socket())
                    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                        client.settimeout(3)
                        client.connect(str(host_sock))
                        client.sendall(b"hello")
                        client.shutdown(socket.SHUT_WR)
                        self.assertEqual(client.recv(64), b"olleh")
                server.close()
                t.join(timeout=2)
                self.assertFalse(host_sock.exists())
        finally:
            shutil.rmtree(hapi_dir, ignore_errors=True)

    def test_pre_webhook_claim_worker_binds_spawning_operation_by_lease(self):
        from bridge import bridge_daemon, journal
        db = self.root / "journal.sqlite"
        now = time.time()
        sibling_wt = self.wt.parent / "sibling-wt"
        sibling_wt.mkdir()
        self.data["allowed_worktree_roots"] = [str(self.wt.parent)]
        self.save_config()
        with journal.transaction(db) as conn:
            conn.execute("""INSERT INTO worktree_leases
                (lease_id,repo_id,repo,worktree_path,branch,base_oid,task_ref,work_item_id,
                 operation_id,actor_kind,owner_epoch,status,created_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("lease-1", "repo", "/repo", str(self.wt.resolve()), "agent/test", "abc",
                 "o/r#1", "issue:1", "op-spawn-1", "owner", 1, "active", now, now))
            conn.execute("""INSERT INTO operations
                (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,
                 machine_id,hapi_session_id,lease_id,created_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("op-spawn-1", "slot-1", "o/r#1", "issue:1", 1, "spawning", "fp-1",
                 "m1", None, "lease-1", now, now))
            # Released lease & stale spawning op on sibling_wt must never match.
            conn.execute("""INSERT INTO worktree_leases
                (lease_id,repo_id,repo,worktree_path,branch,base_oid,task_ref,work_item_id,
                 operation_id,actor_kind,owner_epoch,status,created_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("lease-released", "repo", "/repo", str(sibling_wt.resolve()), "agent/old", "abc",
                 "o/r#2", "issue:2", "op-old", "owner", 1, "released", now, now))
            conn.execute("""INSERT INTO operations
                (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,
                 machine_id,hapi_session_id,lease_id,created_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("op-old", "slot-2", "o/r#2", "issue:2", 1, "spawning", "fp-2",
                 "m1", None, "lease-released", now - 120, now - 120))
        req = {
            "schema_version": bridge_daemon.SCHEMA,
            "action": "wrapper.claim_worker",
            "params": {
                "hapi_session_id": "sess-prewebhook-1",
                "runner_marker": "999:Sun Nov 22 04:00:00 2026",
                "cwd": str(self.wt),
                "allowed_worktree_roots": [str(self.wt.parent)],
            },
        }
        with mock.patch.dict(os.environ, {"COCODB_SESSION_SANDBOX_CONFIG": str(self.config)}):
            # Released/stale lease on sibling_wt returns direct (never hijacked).
            req_sib = dict(req, params=dict(req["params"], hapi_session_id="sess-sib", cwd=str(sibling_wt)))
            resp_sib = bridge_daemon.handle_request(json.dumps(req_sib).encode(), "runner", path=str(db))
            self.assertEqual(resp_sib["status"], "ok")
            self.assertEqual(resp_sib["result"]["status"], "direct")
            # Happy path: fresh active lease binds hapi_session_id and issues one-shot cred.
            resp = bridge_daemon.handle_request(json.dumps(req).encode(), "runner", path=str(db))
            self.assertEqual(resp["status"], "ok")
            self.assertEqual(resp["result"]["status"], "claimed")
            self.assertEqual(resp["result"]["operation_id"], "op-spawn-1")
            # Second claim on same session must fail closed (one-shot credential).
            resp2 = bridge_daemon.handle_request(json.dumps(req).encode(), "runner", path=str(db))
            self.assertEqual(resp2["status"], "failed")
            self.assertEqual(resp2["error_code"], "credential_already_claimed")
        # Attempting to overwrite the pre-webhook session binding with a different session raises
        # session_conflict; clearing the conflicted spawn retires both credential and session binding.
        with self.assertRaisesRegex(ValueError, "session_conflict"):
            journal.update_operation(str(db), "op-spawn-1", hapi_session_id="different-session")
        journal.update_operation(str(db), "op-spawn-1", "spawn_failed",
                                 hapi_session_id=None, last_error="session_conflict")
        with journal.connect(db) as conn:
            row = conn.execute(
                "SELECT hapi_session_id, worker_credential_hash FROM operations WHERE operation_id='op-spawn-1'"
            ).fetchone()
            self.assertEqual((row[0], row[1]), (None, None))

    def test_builtin_model_provider_omits_empty_model_providers_table(self):
        (self.home / ".codex/config.toml").write_text('model = "gpt-6.1-sol"\nmodel_provider = "openai"\n')
        session_tmp = self.root / "builtin-provider-tmp"
        session_tmp.mkdir()
        codex_home = wc.prepare_codex_home(session_tmp, self.home, self.wt, {})
        rendered = (codex_home / "config.toml").read_text(encoding="utf-8")
        self.assertIn('model_provider = "openai"', rendered)
        self.assertNotIn("[model_providers.", rendered)

    def test_build_context_copies_validated_codex_code_mode_host(self):
        build = runpy.run_path(str(ROOT / "bin/cocodb-build-worker-codex"))
        vendor_bin = self.root / "vendor/x86_64-unknown-linux-musl/bin"
        vendor_bin.mkdir(parents=True)
        codex = vendor_bin / "codex"
        helper = vendor_bin / "codex-code-mode-host"
        for item in (codex, helper):
            item.write_text("fixture")
            item.chmod(0o755)
        args = mock.Mock(tools_image=None, tools_root=None, deb_dir=None, codex=str(codex))
        context = self.root / "context-helper"
        context.mkdir()
        fake_file = mock.Mock(stdout="ELF 64-bit LSB pie executable, x86-64, static-pie linked, stripped\n")
        with mock.patch.dict(build["prepare_context"].__globals__,
                             resolve_codex=lambda _: codex), \
             mock.patch.object(subprocess, "run", return_value=fake_file):
            build["prepare_context"](args, context, "docker")
        self.assertTrue((context / "worker-bin/codex").is_file())
        self.assertTrue((context / "worker-bin/codex-code-mode-host").is_file())
        self.assertTrue((context / "worker-bin/codex-entry").is_file())
        self.assertTrue((context / "worker-bin/mcp-stdio-bridge").is_file())
        # Non-static-pie sibling helper must fail closed.
        context_bad = self.root / "context-helper-bad"
        context_bad.mkdir()
        bad_file = mock.Mock(stdout="ELF 64-bit LSB pie executable, dynamically linked\n")
        with mock.patch.dict(build["prepare_context"].__globals__,
                             resolve_codex=lambda _: codex), \
             mock.patch.object(subprocess, "run", return_value=bad_file):
            with self.assertRaisesRegex(ValueError, "codex-code-mode-host"):
                build["prepare_context"](args, context_bad, "docker")

    def test_owner_broker_client_timeout_supports_container_cold_spawn(self):
        from bridge import owner_broker
        with mock.patch.dict(os.environ, {"HAPI_ACCESS_TOKEN": "tok-test"}, clear=False):
            os.environ.pop("COCODB_BROKER_HAPI_TIMEOUT", None)
            self.assertEqual(owner_broker._client().timeout, 45.0)
        with mock.patch.dict(os.environ, {"HAPI_ACCESS_TOKEN": "tok-test",
                                          "COCODB_BROKER_HAPI_TIMEOUT": "60"}, clear=False):
            self.assertEqual(owner_broker._client().timeout, 60.0)
        with mock.patch.dict(os.environ, {"HAPI_ACCESS_TOKEN": "tok-test",
                                          "COCODB_BROKER_HAPI_TIMEOUT": "invalid"}, clear=False):
            self.assertEqual(owner_broker._client().timeout, 45.0)
        with mock.patch.dict(os.environ, {"HAPI_ACCESS_TOKEN": "tok-test",
                                          "COCODB_BROKER_HAPI_TIMEOUT": "999"}, clear=False):
            self.assertEqual(owner_broker._client().timeout, 120.0)


if __name__ == "__main__":
    unittest.main()
