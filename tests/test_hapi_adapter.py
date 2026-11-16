import json
import contextlib
import http.client
import io
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest import mock
from urllib.error import HTTPError
from urllib.parse import urlsplit
import unittest

from bridge import journal
from bridge.cli import main


ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "bin" / "cocodb-bridge"
SECRET = "secret-access-token-never-journal"
JWT = "secret-jwt-never-journal"


class FakeHapi(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def answer(self, code, body):
        raw = json.dumps(body).encode()
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        except BrokenPipeError:
            pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        state = self.server.state
        if self.path == "/api/auth":
            state["auth"].append(body)
            return self.answer(200, {"token": JWT})
        if self.path.endswith("/spawn"):
            state["spawns"].append(body)
            if state["mode"] == "spawn_timeout":
                time.sleep(0.2)
            if state["mode"] == "spawn_error":
                return self.answer(200, {"type": "error", "message": "agent unavailable"})
            return self.answer(200, {"type": "success", "sessionId": "hapi-1"})
        if self.path.endswith("/messages/queued-state"):
            state["queued"].append(body)
            if state["mode"] == "delivery_timeout_once" and len(state["messages"]) < 2:
                return self.answer(200, {"queuedLocalIds": [], "invokedLocalMessages": []})
            return self.answer(200, {"queuedLocalIds": [], "invokedLocalMessages": [
                {"localId": body["localIds"][0], "invokedAt": 1}]})
        if self.path.endswith("/messages"):
            state["messages"].append(body)
            if state["mode"] == "delivery_timeout_once" and len(state["messages"]) == 1:
                time.sleep(0.2)
            return self.answer(200, {"ok": True})
        return self.answer(404, {})

    def do_PATCH(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        self.server.state["patches"].append((self.path, body))
        return self.answer(self.server.state.get("patch_status", 200), {"ok": True})

    def do_GET(self):
        self.server.state["gets"].append(self.path)
        state = self.server.state
        if self.path.startswith("/api/sessions/"):
            if state.get("missing_session"):
                return self.answer(404, {})
            # Session detail: HAPI registers metadata.claudeSessionId at SessionStart.
            session = {"id": "hapi-1", "metadata": {"path": "/work"}}
            if state.get("native"):
                session["metadata"]["claudeSessionId"] = state["native"]
            return self.answer(200, {"session": session})
        self.answer(200, {"sessions": [{"id": "hapi-1"}]})


class MemoryConnection:
    def __init__(self, data):
        self.data = data
        self.output = bytearray()

    def makefile(self, *_):
        return io.BytesIO(self.data)

    def sendall(self, data):
        self.output.extend(data)

    def shutdown(self, *_):
        pass

    def close(self):
        pass


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)
        self.journal = self.path / "journal.sqlite"
        self.prompt = self.path / "prompt.txt"
        self.prompt.write_text("answer OK", encoding="utf-8")
        self.state = {"mode": "success", "spawns": [], "messages": [], "queued": [], "patches": [],
                      "auth": [], "gets": [], "native": None}
        try:
            self.server = ThreadingHTTPServer(("127.0.0.1", 0), FakeHapi)
        except PermissionError:
            # Some CI sandboxes forbid all socket I/O. Exercise the same
            # http.server handler in memory, without opening a network socket.
            self.server = None
            self.base = "http://fake.local"
        else:
            self.server.daemon_threads = True
            self.server.state = self.state
            self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
            self.thread.start()
            self.addCleanup(self.server.server_close)
            self.addCleanup(self.server.shutdown)
            self.base = "http://127.0.0.1:" + str(self.server.server_port)
        self.registry = self.path / "agent-roles.json"
        self.registry.write_text(json.dumps({"version": 2, "models": {
            "m1": {"backend": "claude", "model": "claude-m1"},
            "m2": {"backend": "claude", "model": "claude-m2"}}}), encoding="utf-8")
        self.env = {**os.environ, "COCODB_JOURNAL": str(self.journal),
                    "HAPI_PUBLIC_URL": self.base + "/", "HAPI_ACCESS_TOKEN": SECRET,
                    "HAPI_HTTP_TIMEOUT": "0.05", "COCODB_SYNC_ON_FINISH": "0",
                    "COCODB_AGENT_ROLES": str(self.registry)}
        with journal.connect(self.journal, write=True) as conn:
            for task, item in (("OWNER/NAME#7", "issue:12"), ("OWNER/T2#1", "issue:5")):
                conn.execute("INSERT INTO work_items (task_ref,work_item_id,logical_key,"
                             "issue_number,title,created_at) VALUES (?,?,?,?,?,?)",
                             (task, item, item, 0, item, 1))

    def cli(self, *args, ok=True):
        if self.server is None:
            stdout, stderr = io.StringIO(), io.StringIO()
            with mock.patch.dict(os.environ, self.env, clear=True), \
                 mock.patch("urllib.request.urlopen", self.memory_urlopen), \
                 contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                try:
                    code = main(list(map(str, args)))
                except SystemExit as exc:
                    code = exc.code
            self.assertEqual(code == 0, ok, stderr.getvalue())
            return json.loads(stdout.getvalue()) if ok and stdout.getvalue() else stderr.getvalue()
        result = subprocess.run([str(CLI), *map(str, args)], env=self.env,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode == 0, ok, result.stderr)
        return json.loads(result.stdout) if ok and result.stdout else result.stderr

    def memory_urlopen(self, request, timeout):
        body = request.data or b""
        headers = {**dict(request.header_items()), "Host": "fake.local",
                   "Content-Length": str(len(body))}
        head = (f"{request.get_method()} {urlsplit(request.full_url).path} HTTP/1.1\r\n" +
                "".join(f"{key}: {value}\r\n" for key, value in headers.items()) + "\r\n")
        connection = MemoryConnection(head.encode() + body)
        started = time.monotonic()
        FakeHapi(connection, ("local", 0), SimpleNamespace(state=self.state))
        if time.monotonic() - started > timeout:
            raise TimeoutError("fake HTTP timeout")
        response = http.client.HTTPResponse(MemoryConnection(bytes(connection.output)))
        response.begin()
        if response.status >= 400:
            raise HTTPError(request.full_url, response.status, "fake HTTP error", {}, response)
        return response

    def dispatch(self, *extra):
        return self.cli("dispatch", "--task", "OWNER/NAME#7", "--work-item", "issue:12",
                        "--machine", "machine-1", "--agent", "claude", "--model", "m1",
                        "--permission-mode", "bypassPermissions", "--dir", str(self.path),
                        "--prompt-file", self.prompt, "--contract-revision", "v3",
                        "--role", "code", *extra)

    def test_success_two_step_binding_url_and_secrets(self):
        op = self.dispatch()
        self.assertEqual(op["state"], "running")
        self.assertEqual(len(self.state["spawns"]), 1)
        # 登记名 m1 解析为登记的模型值 claude-m1 后才送 HAPI。
        self.assertEqual(self.state["spawns"][0], {"directory": str(self.path),
            "agent": "claude", "model": "claude-m1", "permissionMode": "bypassPermissions"})
        self.assertEqual(self.state["messages"][0],
                         {"text": "answer OK", "localId": op["local_id"]})
        self.assertEqual(op["hapi_url"], self.base + "/sessions/hapi-1")
        self.assertEqual(self.state["patches"], [("/api/sessions/hapi-1", {"name": "[NAME#7] #12"})])
        self.assertNotIn(SECRET, self.journal.read_bytes().decode("latin1"))
        self.assertNotIn(JWT, self.journal.read_bytes().decode("latin1"))
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("SELECT mode FROM bindings WHERE session_id='hapi-1'").fetchone()[0], "managed")
        self.cli("bind-native", op["operation_id"], "native-1")
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("SELECT session_id FROM bindings").fetchone()[0], "native-1")

    def test_session_name_override_and_conflict_once(self):
        self.state["patch_status"] = 409
        op = self.dispatch("--session-name", "自定义名称" + "x" * 240)
        self.assertEqual(op["state"], "running")
        self.assertEqual(self.state["patches"], [
            ("/api/sessions/hapi-1", {"name": "自定义名称" + "x" * 240})])
        self.assertIn("HTTP 409", op["last_error"])
        self.assertEqual(len(self.state["messages"]), 1)

    def test_session_name_transport_failure_does_not_block_dispatch(self):
        self.state["patch_status"] = 503
        op = self.dispatch("--session-name", "自定义名称")
        self.assertEqual(op["state"], "running")
        self.assertIn("session_name: HTTP 503", op["last_error"])
        self.assertEqual(self.state["patches"], [("/api/sessions/hapi-1", {"name": "自定义名称"})])

    def test_spawn_business_error_terminal_and_no_repeat(self):
        self.state["mode"] = "spawn_error"
        op = self.dispatch()
        self.assertEqual(op["state"], "spawn_failed")
        self.assertIn("agent unavailable", op["last_error"])
        self.cli("operation", op["operation_id"])
        self.cli("dispatch", "--task", "OWNER/NAME#7", "--work-item", "issue:12", "--machine", "machine-1",
                 "--agent", "claude", "--model", "m1", "--permission-mode", "bypassPermissions",
                 "--dir", self.path, "--prompt-file", self.prompt, "--contract-revision", "v3",
                 "--role", "code", ok=False)
        self.assertEqual(len(self.state["spawns"]), 1)

    def test_spawn_timeout_attach_even_if_role_and_model_change(self):
        self.state["mode"] = "spawn_timeout"
        op = self.dispatch()
        self.assertEqual(op["state"], "spawn_unknown")
        attached = self.dispatch("--role", "review", "--model", "m2")
        self.assertEqual(attached["operation_id"], op["operation_id"])
        self.assertEqual(len(self.state["spawns"]), 1)
        self.assertEqual(self.cli("reconcile", op["operation_id"])["state"], "spawn_unknown")

    def test_delivery_timeout_same_local_id_redelivery(self):
        self.state["mode"] = "delivery_timeout_once"
        op = self.dispatch()
        self.assertEqual(op["state"], "delivery_unknown")
        self.assertEqual(self.dispatch()["operation_id"], op["operation_id"])
        self.assertEqual(len(self.state["spawns"]), 1)
        again = self.cli("redeliver", op["operation_id"], "--prompt-file", self.prompt)
        self.assertEqual(again["state"], "running")
        self.assertEqual([m["localId"] for m in self.state["messages"]], [op["local_id"]] * 2)

    def test_reconcile_delivery_unknown_is_read_only(self):
        self.state["mode"] = "delivery_timeout_once"
        op = self.dispatch()
        self.assertEqual(self.cli("reconcile", op["operation_id"])["state"], "delivery_unknown")
        self.assertEqual(len(self.state["messages"]), 1)

    def test_missing_permission_mode_rejected_before_spawn(self):
        self.cli("dispatch", "--task", "OWNER/NONE#9", "--work-item", "W", "--machine", "m",
                 "--agent", "claude", "--model", "m1", "--dir", self.path,
                 "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code",
                 ok=False)
        self.assertEqual(self.state["spawns"], [])

    def test_retry_only_terminal_and_records_parent(self):
        running = self.dispatch()
        self.cli("retry", running["operation_id"], ok=False)
        self.state["mode"] = "spawn_error"
        other = self.cli("dispatch", "--task", "OWNER/T2#1", "--work-item", "issue:5",
            "--machine", "machine-1", "--agent", "claude", "--model", "m1",
            "--permission-mode", "bypassPermissions", "--dir", self.path,
            "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code")
        self.assertEqual(other["state"], "spawn_failed")
        self.state["mode"] = "success"
        retry = self.cli("retry", other["operation_id"], "--agent", "claude", "--model", "m1",
            "--permission-mode", "bypassPermissions", "--dir", self.path,
            "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code")
        self.assertEqual(retry["parent_operation_id"], other["operation_id"])
        self.assertEqual(retry["attempt_no"], 2)
        self.assertEqual(retry["state"], "running")

    def adopt(self, *extra, ok=True):
        return self.cli("adopt", "--hapi-session", "hapi-1", "--task", "OWNER/T2#1",
                        "--work-item", "issue:5", *extra, ok=ok)

    def test_adopt_binds_native_without_spawn_message_or_history(self):
        self.state["native"] = "native-direct"
        op = self.adopt("--machine", "machine-direct")
        self.assertEqual(op["state"], "running")
        self.assertEqual(op["machine_id"], "machine-direct")
        self.assertEqual(op["native_session_id"], "native-direct")
        self.assertEqual(op["hapi_url"], self.base + "/sessions/hapi-1")
        self.assertEqual(self.state["patches"], [("/api/sessions/hapi-1", {"name": "[T2#1] #5"})])
        self.assertIn("adopted=1", op["last_error"])
        self.assertIsNone(op["local_id"])
        self.assertEqual(self.state["spawns"], [])
        self.assertEqual(self.state["messages"], [])
        self.assertEqual(self.state["queued"], [])
        self.assertEqual(set(self.state["gets"]), {"/api/sessions/hapi-1"})
        self.assertEqual(self.cli("status")["bindings"][0]["mode"], "managed")
        self.assertEqual(self.cli("status")["bindings"][0]["session_id"], "native-direct")

    def test_adopt_name_failure_keeps_running(self):
        self.state["patch_status"] = 409
        op = self.adopt("--session-name", "Adopted session")
        self.assertEqual(op["state"], "running")
        self.assertIn("session_name: HTTP 409", op["last_error"])
        self.assertEqual(self.state["patches"], [
            ("/api/sessions/hapi-1", {"name": "Adopted session"})])

    def test_adopt_missing_native_keeps_operation_without_managed_binding(self):
        op = self.adopt()
        self.assertEqual(op["state"], "running")
        self.assertIsNone(op["native_session_id"])
        self.assertIn("linked_history", op["warning"])
        self.assertEqual(self.cli("status")["bindings"], [])
        self.state["native"] = "native-later"
        self.assertEqual(self.cli("sync-native", op["operation_id"])["native_session_id"],
                         "native-later")

    def test_adopt_rejects_live_slot_and_allows_terminal_slot(self):
        op = self.adopt()
        self.assertIn("live operation", self.adopt(ok=False))
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM operations").fetchone()[0], 1)
        self.cli("result", op["operation_id"], "--outcome", "result_received")
        next_op = self.adopt()
        self.assertEqual(next_op["attempt_no"], 2)
        self.assertEqual(next_op["parent_operation_id"], op["operation_id"])
        self.assertEqual(next_op["state"], "running")
        self.assertEqual(self.state["spawns"], [])
        self.assertEqual(self.state["messages"], [])

    def test_adopt_missing_session_does_not_create_operation(self):
        self.state["missing_session"] = True
        self.adopt(ok=False)
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM operations").fetchone()[0], 0)
        self.assertEqual(self.state["spawns"], [])
        self.assertEqual(self.state["messages"], [])

    def test_adopt_native_lookup_transport_failure_keeps_running(self):
        from bridge import hapi, journal
        client = mock.Mock(base=self.base)
        client.get.side_effect = [{"session": {"id": "hapi-1"}},
                                  hapi.HapiError("metadata unavailable", unknown=True)]
        client.safe.side_effect = lambda text: text
        op = hapi.adopt(self.journal, "hapi-1", "T", "W", None, client)
        self.assertEqual(journal.operation(self.journal, op["operation_id"])["state"], "running")
        self.assertIn("linked_history", op["warning"])
        self.assertEqual(self.cli("status")["bindings"], [])
        client.post.assert_not_called()
        client.post_with_raw.assert_not_called()

    def test_sync_native_reads_metadata_and_rebinds(self):
        op = self.dispatch()
        # SessionStart has not run yet: the field is legitimately absent.
        self.cli("sync-native", op["operation_id"], ok=False)
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual([row[0] for row in conn.execute("SELECT session_id FROM bindings")],
                             ["hapi-1"])
        self.state["native"] = "native-9"
        synced = self.cli("sync-native", op["operation_id"])
        self.assertEqual(synced["native_session_id"], "native-9")
        self.assertEqual(synced["hapi_session_id"], "hapi-1")
        self.assertEqual(synced["state"], "running")
        self.assertEqual(synced["local_id"], op["local_id"])
        self.assertIn("/api/sessions/hapi-1", self.state["gets"])
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("SELECT session_id FROM bindings").fetchall(),
                             [("native-9",)])
            self.assertEqual(conn.execute(
                "SELECT mode FROM bindings WHERE session_id='native-9'").fetchone()[0], "managed")
        # A second sync is idempotent and stays on the same native binding.
        self.assertEqual(self.cli("sync-native", op["operation_id"])["native_session_id"],
                         "native-9")
        self.assertEqual(len(self.state["spawns"]), 1)


if __name__ == "__main__":
    unittest.main()
