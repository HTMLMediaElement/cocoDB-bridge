import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import unittest
from unittest import mock

from bridge import journal, owner_broker as broker

ROOT = Path(__file__).resolve().parents[1]


class FakeClient:
    def safe(self, value):
        return value.replace("host-token", "[REDACTED]")


def frame(action="inspect", params=None, credential="valid", epoch=2):
    return json.dumps({"schema_version": broker.SCHEMA, "action": action,
                       "auth": {"task_ref": "org/repo#1", "owner_epoch": epoch,
                                "hapi_session_id": "owner-session", "credential": credential},
                       "params": {} if params is None else params}).encode()


class BrokerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = str(Path(self.temp.name) / "journal.sqlite")
        journal.connect(self.path, write=True).close()
        self.client = FakeClient()
        self.owner = mock.patch.object(broker.owner, "require_owner", return_value={"kind": "owner"})
        self.require = self.owner.start()
        self.addCleanup(self.owner.stop)

    def call(self, action="inspect", params=None, **kwargs):
        return broker.handle_request(frame(action, params, **kwargs), path=self.path,
                                     client_factory=lambda: self.client)

    def test_typed_hapi_errors_survive_both_brokers_without_exception_text(self):
        from bridge import bridge_daemon, hapi
        for code in sorted(hapi.PUBLIC_ERROR_CODES):
            for daemon in (False, True):
                with self.subTest(code=code, daemon=daemon):
                    request = json.loads(frame('inspect', {'operation_id': 'op'}))
                    if daemon:
                        request.update(schema_version=bridge_daemon.SCHEMA, action='worker.inspect')
                    with mock.patch.object(broker, '_execute', side_effect=hapi.HapiError(
                            'host-token /private/path raw stderr valid', code=code)):
                        response = (bridge_daemon.handle_request(json.dumps(request).encode(), 'owner',
                                    path=self.path, client_factory=lambda: self.client) if daemon else
                                    self.call('inspect', {'operation_id': 'op'}))
                    self.assertEqual(response, {'status': 'failed', 'error_code': code, 'exit_code': 1})
        with mock.patch.object(broker, '_execute', side_effect=RuntimeError('/secret valid host-token')):
            self.assertEqual(self.call()['error_code'], 'operation_failed')

    def test_host_token_file_is_also_used_for_cli_reference_registration(self):
        from bridge import hapi
        token_file = Path(self.temp.name) / 'synthetic-settings.json'
        token_file.write_text(json.dumps({'cliApiToken': 'synthetic-host-token'}))
        with mock.patch.dict(os.environ, {'COCODB_HAPI_TOKEN_FILE': str(token_file)}, clear=True):
            client = broker._client()
            self.assertEqual(client.token, 'synthetic-host-token')
            self.assertEqual(client.cli_token, 'synthetic-host-token')
            with mock.patch.object(hapi.urllib.request, 'urlopen') as opened:
                opened.return_value.__enter__.return_value.read.return_value = b'{}'
                opened.return_value.__enter__.return_value.status = 200
                client._request('POST', '/api/sessions/register-reference', {}, authorized='cli')
            request = opened.call_args.args[0]
            self.assertEqual(request.headers['Authorization'], 'Bearer synthetic-host-token')
            self.assertNotIn('synthetic-host-token', client.safe('synthetic-host-token'))
            token_file.write_text('{}')
            with self.assertRaisesRegex(broker.BrokerError, '^hapi_token_unavailable$'):
                broker._client()

    def test_machines_is_unknown_before_authentication(self):
        self.assertEqual(self.call("machines"), {"status": "failed",
                         "error_code": "unknown_action", "exit_code": 1})
        self.require.assert_not_called()

    def test_dispatch_enforces_host_prompt_and_redacts_receipt(self):
        params = {"work_item": "issue:2", "dir": "/tmp/work",
                  "prompt": "do work", "contract_revision": "r1", "role": "code"}
        evidence = {"runtime": "codex", "execution_target": "model", "provider": "openai",
                    "effort": "high"}
        with mock.patch.dict(os.environ, {"COCODB_BROKER_MACHINE_ID": "m"}), \
             mock.patch.object(broker.owner, "resolve", return_value=evidence), \
             mock.patch.object(broker.hapi, "dispatch", return_value={
                 "state": "running", "task_ref": "org/repo#1", "work_item_id": "issue:2",
                 "operation_id": "op", "last_error": "host-token valid"}) as dispatched, \
             mock.patch.object(broker.cli, "operation_project", return_value={"status": "skipped"}), \
             mock.patch.object(broker.autoreg, "worker_operation", return_value={"status": "ok"}), \
             mock.patch.object(broker.subprocess, "run"):
            result = self.call("dispatch", params)
            prompt_path = dispatched.call_args.args[8]
        self.assertEqual(result["status"], "ok")
        self.assertNotIn("host-token", json.dumps(result))
        self.assertEqual(result["result"]["last_error"], "[REDACTED] [REDACTED]")
        self.assertEqual(result["result"]["project"], {"status": "skipped"})
        self.assertEqual(result["result"]["hapi_reference"], {"status": "ok"})
        self.assertEqual(dispatched.call_args.args[3], "m")
        self.assertFalse(Path(prompt_path).exists())
        self.assertEqual(dispatched.call_args.kwargs["caller"], {"kind": "owner"})
        with mock.patch.dict(os.environ, {"COCODB_WORKER_PROMPT_MAX": "2"}):
            self.assertEqual(self.call("dispatch", params)["error_code"], "prompt_too_large")

    def test_inspect_reconcile_and_cross_task_rejection(self):
        own = {"task_ref": "org/repo#1", "state": "running"}
        with mock.patch.object(broker.journal, "operation", return_value=own), \
             mock.patch.object(broker.hapi, "inspect", return_value={"assistant_text": "ok"}) as inspect, \
             mock.patch.object(broker.hapi, "reconcile", return_value=own) as reconcile, \
             mock.patch.object(broker.hapi, "redeliver", return_value=own) as redeliver, \
             mock.patch.object(broker.autoreg, "worker_operation", return_value={}):
            self.assertEqual(self.call("inspect", {"operation_id": "op"})["status"], "ok")
            inspect.assert_called_once()
            self.assertEqual(self.call("reconcile", {"operation_id": "op"})["status"], "ok")
            reconcile.assert_called_once()
            self.assertEqual(self.call("reconcile", {"operation_id": "op",
                                                      "redeliver_prompt": "again"})["status"], "ok")
            redeliver.assert_called_once()
            self.assertFalse(Path(redeliver.call_args.args[2]).exists())
            own["task_ref"] = "other/repo#2"
            for action in ("inspect", "reconcile"):
                self.assertEqual(self.call(action, {"operation_id": "op"})["error_code"],
                                 "operation_task_mismatch")
            self.assertEqual(inspect.call_count, 1)
            self.assertEqual(reconcile.call_count, 1)

    def test_operation_work_item_scope(self):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO work_items(task_ref,work_item_id,logical_key,title,created_at) "
                         "VALUES (?,?,?,?,?)", ("other/repo#2", "issue:2", "x", "x", 1))
            conn.commit()
        own = {"task_ref": "org/repo#1", "work_item_id": "issue:2", "state": "spawn_failed"}
        params = {"dir": "/tmp/work", "prompt": "work", "contract_revision": "r1",
                  "role": "code", "retry_operation_id": "op"}
        with mock.patch.object(broker.journal, "operation", return_value=own):
            for action, fields in (("inspect", {"operation_id": "op"}),
                                   ("reconcile", {"operation_id": "op"}),
                                   ("dispatch", params)):
                self.assertEqual(self.call(action, fields)["error_code"],
                                 "operation_task_mismatch")
            own["work_item_id"] = "owner"
            for action, fields in (("inspect", {"operation_id": "op"}),
                                   ("reconcile", {"operation_id": "op"}),
                                   ("dispatch", params)):
                self.assertEqual(self.call(action, fields)["error_code"],
                                 "operation_task_mismatch")
        self.assertEqual(self.call("dispatch", {"work_item": "owner", "dir": "/tmp/work",
                         "prompt": "work", "contract_revision": "r1", "role": "code"})
                         ["error_code"], "invalid_work_item")

    def test_invalid_frames_and_credentials(self):
        self.assertEqual(broker.handle_request(b"x" * (broker.MAX_REQUEST_BYTES + 1))
                         ["error_code"], "request_too_large")
        self.assertEqual(broker.handle_request(b"{")["error_code"], "invalid_json")
        self.assertEqual(self.call("unknown")["error_code"], "unknown_action")
        extra = json.loads(frame("machines"))
        extra["unexpected"] = True
        self.assertEqual(broker.handle_request(json.dumps(extra).encode())["error_code"],
                         "invalid_request")
        extra.pop("unexpected")
        extra["schema_version"] = "owner-broker/v2"
        self.assertEqual(broker.handle_request(json.dumps(extra).encode())["error_code"],
                         "invalid_schema_version")
        for value in ("bad", "expired"):
            self.require.side_effect = ValueError("owner_credential_invalid")
            reply = self.call(credential=value)
            self.assertEqual(reply["error_code"], "owner_credential_invalid")
            self.assertNotIn(value, json.dumps(reply))
        self.require.side_effect = ValueError("stale_owner")
        self.assertEqual(self.call(epoch=1)["error_code"], "stale_owner")

    def test_retry_scope_and_live_state(self):
        params = {"dir": "/tmp/work", "prompt": "work", "contract_revision": "r1",
                  "role": "code", "retry_operation_id": "op"}
        with mock.patch.object(broker.journal, "operation", return_value={
                "task_ref": "other/repo#2", "state": "spawn_failed"}):
            self.assertEqual(self.call("dispatch", params)["error_code"],
                             "operation_task_mismatch")
        with mock.patch.object(broker.journal, "operation", return_value={
                "task_ref": "org/repo#1", "state": "running"}):
            self.assertEqual(self.call("dispatch", params)["error_code"],
                             "retry_requires_terminal_operation")

    def test_dispatch_host_gates(self):
        params = {"work_item": "issue:2", "machine": "m", "dir": "/tmp/work",
                  "prompt": "work", "contract_revision": "r1", "role": "code"}
        with mock.patch.dict(os.environ, {"COCODB_HAPI_DISPATCH": "0"}):
            self.assertEqual(self.call("dispatch", params)["error_code"],
                             "hapi_dispatch_disabled")
        with mock.patch.dict(os.environ, {"COCODB_HAPI_CURSOR": "0"}):
            self.assertEqual(self.call("dispatch", {**params, "agent": "cursor"})
                             ["error_code"], "cursor_backend_disabled")

    def test_machine_selection_is_host_only(self):
        params = {"work_item": "issue:2", "dir": "/tmp/work", "prompt": "work",
                  "contract_revision": "r1", "role": "code"}
        evidence = {"runtime": "codex", "execution_target": "model", "provider": "openai",
                    "effort": "high"}
        operation = {"operation_id": "op", "state": "finished"}
        machines = [{"id": "m1", "active": True, "displayName": "secret-host-cclt",
                     "homeDir": "/private", "host": "host-token", "pid": 42},
                    {"id": "m2", "active": False}]
        with mock.patch.dict(os.environ, {"COCODB_BROKER_MACHINE_ID": ""}), \
             mock.patch.object(broker.hapi, "machines", return_value=machines) as listed, \
             mock.patch.object(broker.owner, "resolve", return_value=evidence), \
             mock.patch.object(broker.hapi, "dispatch", return_value=operation) as dispatched:
            reply = self.call("dispatch", params)
            self.assertEqual(reply["status"], "ok")
            self.assertEqual(dispatched.call_args.args[3], "m1")
            self.assertNotIn("secret-host-cclt", json.dumps(reply))
            listed.assert_called_once()
            self.assertEqual(self.call("dispatch", {**params, "machine": "m2"})
                             ["error_code"], "invalid_machine")
            self.assertEqual(self.call("dispatch", {**params, "machine": "m1"})
                             ["status"], "ok")
            machines[1]["active"] = True
            self.assertEqual(self.call("dispatch", params)["error_code"],
                             "machine_unavailable")
        with mock.patch.dict(os.environ, {"COCODB_BROKER_MACHINE_ID": "configured"}), \
             mock.patch.object(broker.hapi, "machines", side_effect=AssertionError("listed")), \
             mock.patch.object(broker.owner, "resolve", return_value=evidence), \
             mock.patch.object(broker.hapi, "dispatch", return_value=operation) as dispatched:
            self.assertEqual(self.call("dispatch", params)["status"], "ok")
            self.assertEqual(dispatched.call_args.args[3], "configured")
            self.assertEqual(self.call("dispatch", {**params, "machine": "other"})
                             ["error_code"], "invalid_machine")

    def test_action_receipts_preserve_business_fields_and_redact_secrets(self):
        hostname, home = socket.gethostname(), str(Path.home())
        dirty = {"operation_id": "op", "state": "spawn_failed", "task_ref": "org/repo#1",
                 "work_item_id": "issue:2", "resolved_model": hostname,
                 "last_error": "host-token valid", "machine_id": "secret-host-cclt",
                 "hapi_url": "https://secret-host-cclt", "resolver_evidence_json": "host-token",
                 "caller_owner_epoch": 2,
                 "project": {"title": "other session title"}, "hapi_reference": {"host": home},
                 "worktree": home, "dir": home, "host": "secret-host-cclt",
                 "displayName": "secret-host-cclt", "homeDir": home,
                 "workspaceRoots": [home], "token": "host-token", "credential": "valid"}
        inspect = {**dirty, "assistant_text": f"safe {hostname} {home} host-token valid",
                   "completed": False}
        params = {"work_item": "issue:2", "dir": "/tmp/work", "prompt": "work",
                  "contract_revision": "r1", "role": "code"}
        evidence = {"runtime": "codex", "execution_target": "model", "provider": "openai",
                    "effort": "high"}
        own = {"task_ref": "org/repo#1", "work_item_id": "issue:2", "state": "running"}
        with mock.patch.dict(os.environ, {"COCODB_BROKER_MACHINE_ID": "m"}), \
             mock.patch.object(broker.owner, "resolve", return_value=evidence), \
             mock.patch.object(broker.journal, "operation", return_value=own), \
             mock.patch.object(broker.hapi, "dispatch", return_value=dict(dirty)), \
             mock.patch.object(broker.hapi, "inspect", return_value=inspect), \
             mock.patch.object(broker.hapi, "reconcile", return_value=dict(dirty)), \
             mock.patch.object(broker.hapi, "redeliver", return_value=dict(dirty)):
            replies = [self.call("dispatch", params),
                       self.call("inspect", {"operation_id": "op"}),
                       self.call("reconcile", {"operation_id": "op"}),
                       self.call("reconcile", {"operation_id": "op",
                                               "redeliver_prompt": "again"})]
        for index, reply in enumerate(replies):
            self.assertIn(reply["status"], ("ok", "alert"), reply)
            result = reply["result"]
            self.assertEqual(set(result), set(inspect if index == 1 else dirty))
            self.assertEqual(result["last_error"], "[REDACTED] [REDACTED]")
            self.assertEqual(result["caller_owner_epoch"], 2)
            self.assertEqual(result["hapi_url"], "https://secret-host-cclt")
            self.assertEqual(result["resolved_model"], hostname)
            self.assertEqual(result["worktree"], home)
            self.assertEqual(result["workspaceRoots"], [home])
            self.assertEqual(result["project"], {"title": "other session title"})
            self.assertEqual(result["hapi_reference"], {"host": home})
            self.assertEqual(result["token"], "[REDACTED]")
            self.assertEqual(result["credential"], "[REDACTED]")
            serialized = json.dumps(reply)
            for secret in ("host-token", "valid"):
                self.assertNotIn(secret, serialized)
        self.assertEqual(replies[1]["result"]["assistant_text"],
                         f"safe {hostname} {home} [REDACTED] [REDACTED]")

    def test_cli_dispatch_without_machine_is_broker_only(self):
        prompt = Path(self.temp.name) / "prompt.md"
        prompt.write_text("work", encoding="utf-8")
        args = ["dispatch", "--task", "org/repo#1", "--work-item", "issue:2",
                "--dir", "/tmp/work", "--prompt-file", str(prompt),
                "--contract-revision", "r1", "--role", "code"]
        with mock.patch.dict(os.environ, {"COCODB_OWNER_TASK_REF": "org/repo#1"}):
            action, params = broker._client_args(args)
        self.assertEqual(action, "dispatch")
        self.assertNotIn("machine", params)
        env = {**os.environ, "COCODB_JOURNAL": self.path}
        direct = subprocess.run([str(ROOT / "bin/cocodb-bridge"), *args], env=env,
                                capture_output=True, text=True)
        self.assertNotEqual(direct.returncode, 0)
        self.assertIn("machine is required", direct.stderr)

    def test_client_frame_uses_owner_identity_without_hapi_token(self):
        conn = mock.MagicMock()
        conn.__enter__.return_value = conn
        conn.recv.side_effect = [b'{"status":"ok","result":[]}', b""]
        env = {"COCODB_OWNER_TASK_REF": "org/repo#1", "COCODB_OWNER_EPOCH": "2",
               "HAPI_SESSION_ID": "owner-session", "COCODB_OWNER_CREDENTIAL": "valid",
               "COCODB_HAPI_TOKEN_FILE": "/nonexistent"}
        with mock.patch.dict(os.environ, env, clear=True), \
             mock.patch.object(broker.socket, "socket", return_value=conn):
            reply, code = broker.request("/tmp/broker.sock", "inspect", {"operation_id": "op"})
        self.assertEqual(code, 0)
        self.assertEqual(reply["result"], [])
        sent = json.loads(conn.sendall.call_args.args[0])
        self.assertEqual(sent["auth"], {"task_ref": "org/repo#1", "owner_epoch": 2,
                                         "hapi_session_id": "owner-session", "credential": "valid"})

    def test_sa_client_and_local_command_without_hapi_token(self):
        env = {**os.environ, "COCODB_OWNER_BROKER_SOCKET": str(Path(self.temp.name) / "broker.sock"),
               "COCODB_OWNER_TASK_REF": "org/repo#1", "COCODB_OWNER_EPOCH": "2",
               "HAPI_SESSION_ID": "owner-session", "COCODB_OWNER_CREDENTIAL": "valid",
               "COCODB_HAPI_TOKEN_FILE": "/nonexistent", "COCODB_JOURNAL": str(Path(self.temp.name) / "journal.sqlite")}
        env["COCODB_JOURNAL_REGISTRY"] = str(Path(self.temp.name) / "registry.json")
        env.pop("HAPI_ACCESS_TOKEN", None)
        env.pop("CLI_API_TOKEN", None)
        initialized = subprocess.run([str(ROOT / "bin/cocodb-bridge"), "init-journal",
                                      "--force-empty", "--reason", "isolated broker test"],
                                     env=env, capture_output=True, text=True)
        self.assertEqual(initialized.returncode, 0, initialized.stderr)
        local = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "operations"],
                               env=env, capture_output=True, text=True)
        self.assertEqual(local.returncode, 0, local.stderr)
        self.assertEqual(json.loads(local.stdout), [])
        for command in ("owner", "adopt", "machines", "register-session",
                        "sync-native", "sweep", "poll-commands", "review"):
            denied = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), command],
                                    env=env, capture_output=True, text=True)
            self.assertEqual(denied.returncode, 1, command)
            self.assertEqual(json.loads(denied.stdout),
                             {"status": "failed", "error_code": "unknown_action"})
        sock = socket.socket(socket.AF_UNIX)
        try:
            try:
                sock.bind(env["COCODB_OWNER_BROKER_SOCKET"])
            except PermissionError:
                self.skipTest("AF_UNIX bind denied by sandbox; host must rerun socket test")
            sock.listen(1)
            received = []
            def serve_one():
                conn, _ = sock.accept()
                with conn:
                    raw = conn.recv(65536)
                    received.append(json.loads(raw))
                    conn.sendall(b'{"status":"ok","result":[]}\n')
            thread = threading.Thread(target=serve_one, daemon=True)
            thread.start()
            remote = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "inspect", "op"],
                                    env=env, capture_output=True, text=True, timeout=10)
            thread.join(5)
            self.assertEqual(remote.returncode, 0, remote.stderr)
            self.assertEqual(json.loads(remote.stdout)["result"], [])
            self.assertEqual(received[0]["action"], "inspect")
        finally:
            sock.close()

    def test_prod_loads_token_with_socket_only(self):
        token_file = Path(self.temp.name) / "fake-token.json"
        token_file.write_text('{"cliApiToken":"fake-test-token"}', encoding="utf-8")
        env = {**os.environ, "COCODB_OWNER_BROKER_SOCKET": "/tmp/unused-broker.sock",
               "COCODB_HAPI_TOKEN_FILE": str(token_file), "COCODB_JOURNAL": self.path,
               "COCODB_JOURNAL_REGISTRY": str(Path(self.temp.name) / "registry.json")}
        env.pop("COCODB_OWNER_CREDENTIAL", None)
        env.pop("HAPI_ACCESS_TOKEN", None)
        env.pop("CLI_API_TOKEN", None)
        command = [str(ROOT / "bin/cocodb-bridge-prod"), "operations"]
        loaded = subprocess.run(command, env=env, capture_output=True, text=True)
        self.assertEqual(loaded.returncode, 0, loaded.stderr)
        token_file.write_text("invalid-json", encoding="utf-8")
        missing = subprocess.run(command, env=env, capture_output=True, text=True)
        self.assertNotEqual(missing.returncode, 0)
        env["COCODB_OWNER_CREDENTIAL"] = "fake-owner-credential"
        skipped = subprocess.run(command, env=env, capture_output=True, text=True)
        self.assertEqual(skipped.returncode, 0, skipped.stderr)
