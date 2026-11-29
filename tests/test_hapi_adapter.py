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

from bridge.cli import main
from bridge import hapi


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
            if state["mode"] == "auth_down":
                return self.answer(503, {})
            if state["mode"] == "auth_timeout":
                time.sleep(0.2)
            if state["mode"] == "auth_missing_jwt":
                return self.answer(200, {})
            return self.answer(200, {"token": JWT})
        if self.path.endswith("/spawn"):
            state["spawns"].append(body)
            refused = state.get("refuse_permission_modes") or ()
            if body.get("permissionMode") in refused:
                return self.answer(400, {"error": "permission mode %s is not supported by %s"
                                         % (body["permissionMode"], body.get("agent")),
                                         "code": "invalid_permission_mode"})
            if state["mode"] == "spawn_timeout":
                time.sleep(0.2)
            if state["mode"] == "spawn_error":
                return self.answer(200, {"type": "error", "message": "agent unavailable"})
            return self.answer(200, {"type": "success", "sessionId": state.get('spawn_session_id', 'hapi-1')})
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
        if self.path == "/api/machines":
            return self.answer(200, {"machines": [
                {"id": "machine-1", "active": True, "metadata": {"host": "box"}}]})
        if self.path.startswith("/api/sessions/"):
            if state.get("missing_session"):
                return self.answer(404, {})
            # Session detail: HAPI registers metadata.claudeSessionId at SessionStart.
            session = {"id": "hapi-1", "metadata": {"path": "/work"}}
            if state.get("native"):
                session["metadata"]["claudeSessionId"] = state["native"]
            return self.answer(200, {"session": session})
        self.answer(200, {"sessions": [{"id": "hapi-1"}]})


class InspectDshTests(unittest.TestCase):
    def inspect(self, events, thinking=False):
        def frame(seq, data):
            return {"seq": seq, "content": {"role": "agent", "content": {
                "type": "event", "data": {"type": "codex", "data": data}}}}
        messages = [frame(seq, data) for seq, data in enumerate(events)]
        client = mock.Mock()
        client.get.side_effect = [{"session": {"thinking": thinking}},
                                  {"messages": list(reversed(messages))}]
        client.safe.side_effect = lambda text: text.replace(SECRET, "[REDACTED]")
        with mock.patch("bridge.hapi.journal.operation", return_value={"hapi_session_id": "dsh-1"}):
            return hapi.inspect("unused", "op-1", client)

    def test_native_result_text_is_preserved_when_assistant_message_is_absent(self):
        result = self.inspect([{'type': 'result', 'result': 'formal native result'}])
        self.assertEqual(result['assistant_text'], 'formal native result')
        self.assertTrue(result['completed'])

    def test_nested_dsh_reply_and_ready(self):
        result = self.inspect([{"type": "message", "message": "摘要 " + SECRET}, {"type": "ready"}])
        self.assertEqual(result, {"operation_id": "op-1", "assistant_text": "摘要 [REDACTED]",
                                  "completed": True})

    def test_nested_dsh_text_blocks_and_malformed_payload(self):
        result = self.inspect([{"type": "message", "message": [None, {"type": "text", "text": "第一段"},
                               {"type": "tool", "text": "隐藏"}, {"type": "text", "text": "第二段"}]},
                               {"type": "message", "message": {}}, {"type": "ready"}])
        self.assertEqual(result["assistant_text"], "第一段\n第二段")
        self.assertTrue(result["completed"])

    def test_dsh_requires_ready_and_explicit_idle(self):
        for thinking in (True, None, False):
            for tail in ([], [{"type": "ready"}], [{"type": "ready"}, {"type": "user"}],
                         [{"type": "ready"}, {"type": "message", "message": "新回复"}]):
                with self.subTest(thinking=thinking, tail=tail):
                    result = self.inspect([{"type": "message", "message": "摘要"}, *tail], thinking)
                    self.assertEqual(result["completed"], thinking is False and tail == [{"type": "ready"}])

    def test_existing_assistant_result_and_string_content(self):
        client = mock.Mock()
        client.safe.side_effect = lambda text: text
        client.get.side_effect = [{"session": {"thinking": False}}, {"messages": [
            {"seq": 1, "content": json.dumps({"role": "agent", "content": {"type": "output", "data": {
                "type": "assistant", "message": {"content": [{"type": "text", "text": "原回复"}]}}}})},
            {"seq": 2, "content": {"content": {"type": "output", "data": {"type": "result"}}}},
        ]}]
        with mock.patch("bridge.hapi.journal.operation", return_value={"hapi_session_id": "claude-1"}):
            self.assertEqual(hapi.inspect("unused", "op-1", client),
                             {"operation_id": "op-1", "assistant_text": "原回复", "completed": True})

    def test_legacy_output_event_output_does_not_override_reply_or_completion(self):
        for completed in (False, True):
            for inner in ({"type": "assistant", "message": {"content": [{"type": "text", "text": "内层回复"}]}},
                          {"type": "message", "message": "内层回复"}, {"type": "ready"}):
                with self.subTest(completed=completed, inner=inner):
                    nested = {"type": "output", "data": {"type": "event", "data": {
                        "type": "output", "data": inner}}}
                    self.assertEqual(hapi.unwrap_dsh(nested), nested["data"])
                    events = [{"type": "output", "data": {"type": "assistant", "message": {
                        "content": [{"type": "text", "text": "原回复"}]}}}]
                    if completed:
                        events.append({"type": "event", "data": {"type": "result"}})
                    events.append(nested)
                    client = mock.Mock()
                    client.safe.side_effect = lambda text: text
                    client.get.side_effect = [{"session": {"thinking": False}}, {"messages": [
                        {"seq": seq, "content": {"role": "agent", "content": data}}
                        for seq, data in enumerate(events)]}]
                    with mock.patch("bridge.hapi.journal.operation", return_value={"hapi_session_id": "legacy-1"}):
                        self.assertEqual(hapi.inspect("unused", "op-1", client), {
                            "operation_id": "op-1", "assistant_text": "原回复", "completed": completed})


class StableErrorCodeTests(unittest.TestCase):
    def test_http_transport_and_json_codes_are_stable_and_validation_is_bounded(self):
        client = hapi.Client('http://fake', 'synthetic')
        client.jwt = 'synthetic-jwt'
        for status, endpoint, expected in ((400, '/spawn', 'hapi_http_4xx'),
                (503, '/spawn', 'hapi_http_5xx'), (404, '/api/sessions/session', 'hapi_session_not_found'),
                (404, '/api/sessions/session/messages', 'hapi_http_4xx')):
            error = HTTPError('http://fake', status, 'private stderr', {},
                             io.BytesIO(b'{"code":"invalid_permission_mode","field":"permissionMode","error":"secret"}'))
            with mock.patch.object(hapi.urllib.request, 'urlopen', side_effect=error):
                with self.assertRaises(hapi.HapiError) as raised:
                    client.get(endpoint)
            self.assertEqual(hapi.error_code(raised.exception), expected)
            self.assertEqual((raised.exception.http_status, raised.exception.http_method,
                              raised.exception.request_path), (status, 'GET', endpoint))
            self.assertIn('[invalid_permission_mode:permissionMode]', str(raised.exception))
            self.assertNotIn('secret', str(raised.exception))
        with mock.patch.object(hapi.urllib.request, 'urlopen', side_effect=TimeoutError('private')):
            with self.assertRaises(hapi.HapiError) as raised:
                client.get('/private')
        self.assertEqual(hapi.error_code(raised.exception), 'hapi_transport')
        with mock.patch.object(hapi.urllib.request, 'urlopen') as opened:
            opened.return_value.__enter__.return_value.read.return_value = b'invalid-json'
            opened.return_value.__enter__.return_value.status = 200
            with self.assertRaises(hapi.HapiError) as raised:
                client.get('/private')
        self.assertEqual(hapi.error_code(raised.exception), 'hapi_invalid_json')
        self.assertEqual(hapi.error_code(hapi.HapiError('arbitrary', code='/private')), 'operation_failed')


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
        self.env = {**os.environ, "COCODB_JOURNAL": str(self.journal),
                    "HAPI_PUBLIC_URL": self.base + "/", "HAPI_ACCESS_TOKEN": SECRET,
                    "HAPI_HTTP_TIMEOUT": "0.05", "COCODB_SYNC_ON_FINISH": "0"}

    def cli(self, *args, ok=True, alert=False, parse=True, expected=None):
        """alert=True expects exit 3 with the JSON receipt on stdout and a stderr alert."""
        if alert:
            expected = 3
        if self.server is None:
            stdout, stderr = io.StringIO(), io.StringIO()
            with mock.patch.dict(os.environ, self.env, clear=True), \
                 mock.patch("urllib.request.urlopen", self.memory_urlopen), \
                 contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                try:
                    code = main(list(map(str, args)))
                except SystemExit as exc:
                    code = exc.code
            out, err = stdout.getvalue(), stderr.getvalue()
        else:
            result = subprocess.run([str(CLI), *map(str, args)], env=self.env,
                                    text=True, capture_output=True)
            code, out, err = result.returncode, result.stdout, result.stderr
        if expected is not None:
            self.assertEqual(code, expected, err)
        else:
            self.assertEqual(code == 0, ok, err)
        if alert:
            self.assertIn("派发告警", err)
            self.last_stderr = err
        if not parse:
            return {"stdout": json.loads(out) if out else None, "stderr": err}
        return json.loads(out) if (ok or alert) and out else err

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

    def dispatch(self, *extra, alert=False):
        return self.cli("dispatch", "--task", "T", "--work-item", "W",
                        "--machine", "machine-1", "--agent", "claude", "--model", "m1",
                        "--permission-mode", "bypassPermissions", "--dir", str(self.path),
                        "--prompt-file", self.prompt, "--contract-revision", "v3",
                        "--role", "code", *extra, alert=alert)

    def test_success_two_step_binding_url_and_secrets(self):
        op = self.dispatch()
        self.assertEqual(op["state"], "running")
        self.assertEqual(len(self.state["spawns"]), 1)
        self.assertEqual(self.state["spawns"][0], {"directory": str(self.path),
            "agent": "claude", "model": "m1", "permissionMode": "bypassPermissions",
            "effort": "high", "startingMode": "remote"})
        self.assertEqual(self.state["messages"][0],
                         {"text": "answer OK", "localId": op["local_id"]})
        self.assertEqual(op["hapi_url"], self.base + "/sessions/hapi-1")
        self.assertEqual(self.state["patches"], [("/api/sessions/hapi-1", {"name": "[T] W"})])
        self.assertNotIn(SECRET, self.journal.read_bytes().decode("latin1"))
        self.assertNotIn(JWT, self.journal.read_bytes().decode("latin1"))
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("SELECT mode FROM bindings WHERE session_id='hapi-1'").fetchone()[0], "managed")
        self.cli("bind-native", op["operation_id"], "native-1")
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("SELECT session_id FROM bindings").fetchone()[0], "native-1")

    def fake_client(self, refused):
        """A HAPI client whose /spawn rejects one permissionMode, then accepts."""
        from bridge.hapi import HapiError
        class Client:
            base = "http://fake.local"

            def __init__(self):
                self.attempts, self.last_body = [], None

            def post_with_raw(self, path, body, allowed=()):
                self.last_body = dict(body)
                for _ in range(len(allowed) + 1):
                    self.attempts.append(dict(self.last_body))
                    if self.last_body.get("permissionMode") not in refused:
                        return {"type": "success", "sessionId": "hapi-1"}, "{}"
                    self.last_body.pop("permissionMode", None)
                raise HapiError("HTTP 400 at " + path + " [spawn-options-refused]")

            def get(self, path):
                if path.endswith("/messages"):
                    return {"messages": []}
                return {"session": {"thinking": False}}

            def post(self, path, body, timeout=None):
                if path.endswith("/messages"):
                    return {"ok": True}
                return {"queuedLocalIds": [], "invokedLocalMessages": [
                    {"localId": body["localIds"][0], "invokedAt": 1}]}

            def patch(self, path, body):
                return {}

            def safe(self, value):
                return str(value)

        return Client()

    def test_dsh_omits_unsupported_permission_mode(self):
        from bridge import hapi as hapi_module
        client = self.fake_client({"default"})
        op = hapi_module.dispatch(self.journal, "T", "W", "machine-1", "dsh", "m1",
                                  "default", str(self.path), str(self.prompt), "v3",
                                  "reviewer", client)
        self.assertEqual(op["state"], "running")
        self.assertEqual([item.get("permissionMode") for item in client.attempts],
                         [None])
        self.assertIsNone(op["last_error"])

    def test_spawn_keeps_an_accepted_permission_mode(self):
        from bridge import hapi as hapi_module
        client = self.fake_client(set())
        op = hapi_module.dispatch(self.journal, "T", "W", "machine-1", "claude", "m1",
                                  "bypassPermissions", str(self.path), str(self.prompt),
                                  "v3", "code", client)
        self.assertEqual(op["state"], "running")
        self.assertEqual([item.get("permissionMode") for item in client.attempts],
                         ["bypassPermissions"])
        self.assertIsNone(op["last_error"])

    def test_spawn_other_validation_errors_are_incompatible_and_not_retried(self):
        from bridge import hapi as hapi_module
        from bridge.hapi import HapiError
        client = self.fake_client(set())

        def refuse(path, body, allowed=()):
            raise HapiError("HTTP 400 at " + path + " [model_not_allowed]")
        client.post_with_raw = refuse
        op = hapi_module.dispatch(self.journal, "T", "W", "machine-1", "dsh", "m1",
                                  "default", str(self.path), str(self.prompt), "v3",
                                  "reviewer", client)
        self.assertEqual(op["state"], "incompatible")
        self.assertIn("model_not_allowed", op["last_error"])

    def test_session_name_override_and_conflict_once(self):
        self.state["patch_status"] = 409
        op = self.dispatch("--session-name", "custom " + "x" * 300)
        self.assertEqual(op["state"], "running")
        self.assertEqual(self.state["patches"], [
            ("/api/sessions/hapi-1", {"name": ("custom " + "x" * 300)[:255]})])
        self.assertIn("HTTP 409", op["last_error"])
        self.assertEqual(len(self.state["messages"]), 1)

    def test_session_name_transport_failure_does_not_block_dispatch(self):
        self.state["patch_status"] = 503
        op = self.dispatch("--task", "OWNER/NAME#7", "--work-item", "issue:12")
        self.assertEqual(op["state"], "running")
        self.assertIn("session_name: HTTP 503", op["last_error"])
        self.assertEqual(self.state["patches"][0][1], {"name": "[NAME#7] #12"})

    def test_spawn_business_error_terminal_and_no_repeat(self):
        self.state["mode"] = "spawn_error"
        op = self.dispatch(alert=True)
        self.assertEqual(op["state"], "spawn_failed")
        self.assertIn("retry", self.last_stderr)
        self.assertIn("agent unavailable", op["last_error"])
        self.cli("operation", op["operation_id"])
        self.cli("dispatch", "--task", "T", "--work-item", "W", "--machine", "machine-1",
                 "--agent", "claude", "--model", "m1", "--permission-mode", "bypassPermissions",
                 "--dir", self.path, "--prompt-file", self.prompt, "--contract-revision", "v3",
                 "--role", "code", ok=False)
        self.assertEqual(len(self.state["spawns"]), 1)

    def test_spawn_timeout_attach_even_if_role_and_model_change(self):
        self.state["mode"] = "spawn_timeout"
        op = self.dispatch(alert=True)
        self.assertEqual(op["state"], "spawn_unknown")
        self.assertIn("adopt", self.last_stderr)
        attached = self.dispatch("--role", "review", "--model", "m2", alert=True)
        self.assertEqual(attached["operation_id"], op["operation_id"])
        self.assertEqual(len(self.state["spawns"]), 1)
        self.assertEqual(self.cli("reconcile", op["operation_id"], alert=True)["state"],
                         "spawn_unknown")

    def test_delivery_timeout_same_local_id_redelivery(self):
        self.state["mode"] = "delivery_timeout_once"
        op = self.dispatch(alert=True)
        self.assertEqual(op["state"], "delivery_unknown")
        self.assertEqual(self.dispatch(alert=True)["operation_id"], op["operation_id"])
        self.assertEqual(len(self.state["spawns"]), 1)
        again = self.cli("redeliver", op["operation_id"], "--prompt-file", self.prompt)
        self.assertEqual(again["state"], "running")
        self.assertEqual([m["localId"] for m in self.state["messages"]], [op["local_id"]] * 2)

    def test_reconcile_delivery_unknown_is_read_only(self):
        self.state["mode"] = "delivery_timeout_once"
        op = self.dispatch(alert=True)
        self.assertEqual(self.cli("reconcile", op["operation_id"], alert=True)["state"],
                         "delivery_unknown")
        self.assertEqual(len(self.state["messages"]), 1)

    def test_missing_permission_mode_rejected_before_spawn(self):
        self.cli("dispatch", "--task", "T", "--work-item", "W", "--machine", "m",
                 "--agent", "claude", "--model", "m1", "--dir", self.path,
                 "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code",
                 ok=False)
        self.assertEqual(self.state["spawns"], [])

    def test_retry_only_terminal_and_records_parent(self):
        running = self.dispatch()
        self.cli("retry", running["operation_id"], ok=False)
        self.state["mode"] = "spawn_error"
        other = self.cli("dispatch", "--task", "T2", "--work-item", "W",
            "--machine", "machine-1", "--agent", "claude", "--model", "m1",
            "--permission-mode", "bypassPermissions", "--dir", self.path,
            "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code",
            alert=True)
        self.assertEqual(other["state"], "spawn_failed")
        self.state["mode"] = "success"
        self.assertIn("dispatch_backoff_active", self.cli("retry", other["operation_id"],
            "--agent", "claude", "--model", "m1", "--permission-mode", "bypassPermissions",
            "--dir", self.path, "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code", ok=False))
        with sqlite3.connect(self.journal) as conn:
            conn.execute("UPDATE circuit_breakers SET backoff_until=0 WHERE scope='worker_dispatch' AND task_ref='T2'")
        self.state['spawn_session_id'] = 'hapi-retry-2'
        retry = self.cli("retry", other["operation_id"], "--agent", "claude", "--model", "m1",
            "--permission-mode", "bypassPermissions", "--dir", self.path,
            "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code")
        self.assertEqual(retry["parent_operation_id"], other["operation_id"])
        self.assertEqual(retry["attempt_no"], 2)
        self.assertEqual(retry["state"], "running")

    def adopt(self, *extra, ok=True):
        return self.cli("adopt", "--hapi-session", "hapi-1", "--task", "T",
                        "--work-item", "W", *extra, ok=ok)

    def test_adopt_binds_native_without_spawn_message_or_history(self):
        self.state["native"] = "native-direct"
        op = self.adopt("--machine", "machine-direct")
        self.assertEqual(op["state"], "running")
        self.assertEqual(op["machine_id"], "machine-direct")
        self.assertEqual(op["native_session_id"], "native-direct")
        self.assertEqual(op["hapi_url"], self.base + "/sessions/hapi-1")
        self.assertEqual(self.state["patches"], [("/api/sessions/hapi-1", {"name": "[T] W"})])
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
        self.assertFalse(self.journal.exists())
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

    def test_spawn_unknown_recovers_by_cancel_then_retry_or_adopt(self):
        self.state["mode"] = "spawn_timeout"
        stuck = self.dispatch(alert=True)
        self.cli("cancel", stuck["operation_id"], "--reason", "HAPI 中未出现会话")
        self.state["mode"] = "success"
        retry = self.cli("retry", stuck["operation_id"], "--agent", "claude", "--model", "m1",
            "--permission-mode", "bypassPermissions", "--dir", self.path,
            "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code")
        self.assertEqual((retry["state"], retry["attempt_no"]), ("running", 2))
        self.assertEqual(len(self.state["spawns"]), 2)
        # The other branch: the lost spawn did create a session, so adopt it instead.
        self.state["mode"] = "spawn_timeout"
        lost = self.cli("dispatch", "--task", "T3", "--work-item", "W", "--machine", "machine-1",
            "--agent", "claude", "--model", "m1", "--permission-mode", "bypassPermissions",
            "--dir", self.path, "--prompt-file", self.prompt, "--contract-revision", "v3",
            "--role", "code", alert=True)
        self.cli("cancel", lost["operation_id"], "--reason", "HAPI 中已出现会话")
        adopted = self.cli("adopt", "--hapi-session", "hapi-1", "--task", "T3", "--work-item", "W")
        self.assertEqual((adopted["state"], adopted["parent_operation_id"]),
                         ("running", lost["operation_id"]))
        self.assertEqual(len(self.state["spawns"]), 3)

    def test_auth_failure_is_retryable_spawn_failed_without_spawn(self):
        self.state["mode"] = "auth_down"
        op = self.dispatch(alert=True)
        self.assertEqual(op["state"], "spawn_failed")
        self.assertIn("auth failed before spawn", op["last_error"])
        self.assertEqual(self.state["spawns"], [])
        self.state["mode"] = "success"
        self.assertIn("dispatch_backoff_active", self.cli("retry", op["operation_id"],
            "--agent", "claude", "--model", "m1", "--permission-mode", "bypassPermissions",
            "--dir", self.path, "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code", ok=False))
        self.assertEqual(self.state["spawns"], [])
        with sqlite3.connect(self.journal) as conn:
            conn.execute("UPDATE circuit_breakers SET backoff_until=0 WHERE scope='worker_dispatch' AND task_ref='T'")
        retry = self.cli("retry", op["operation_id"], "--agent", "claude", "--model", "m1",
            "--permission-mode", "bypassPermissions", "--dir", self.path,
            "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code")
        self.assertEqual(retry["state"], "running")
        self.assertEqual(len(self.state["spawns"]), 1)

    def test_auth_timeout_and_missing_jwt_do_not_spawn(self):
        for mode, error in (("auth_timeout", "transport failure at /api/auth"),
                            ("auth_missing_jwt", "auth response missing JWT")):
            with self.subTest(mode=mode):
                self.state["mode"] = mode
                op = self.dispatch("--task", mode, alert=True)
                self.assertEqual(op["state"], "spawn_failed")
                self.assertIsNone(op["hapi_session_id"])
                self.assertIn("auth failed before spawn: " + error, op["last_error"])
                self.assertIn("确定未 spawn", self.last_stderr)
                self.assertIn("retry", self.last_stderr)
                self.assertEqual(self.state["spawns"], [])
                self.assertEqual(self.state["messages"], [])

    def test_live_operation_attaches_before_authentication(self):
        op = self.dispatch()
        auth_count = len(self.state["auth"])
        self.state["mode"] = "auth_down"
        attached = self.dispatch("--role", "review", "--model", "m2")
        self.assertEqual(attached["operation_id"], op["operation_id"])
        self.assertEqual(len(self.state["auth"]), auth_count)
        self.assertEqual(len(self.state["spawns"]), 1)

    def test_handover_during_authentication_is_checked_before_spawn(self):
        from bridge import hapi, journal
        client = mock.Mock(base=self.base, jwt=None)

        def authenticate():
            journal.bind(self.journal, "new-owner", "T", "W", "direct", 1)
            client.jwt = JWT

        client.authenticate.side_effect = authenticate
        with self.assertRaisesRegex(ValueError, "stale owner_epoch 0 < current 1"):
            hapi.dispatch(self.journal, "T", "W", "machine-1", "claude", "m1",
                          "bypassPermissions", str(self.path), self.prompt, "v3", "code", client)
        op = hapi.operations(self.journal)[0]
        self.assertEqual(op["owner_epoch"], 0)
        self.assertEqual(op["state"], "spawn_failed")
        self.assertIsNone(op["hapi_session_id"])
        client.authenticate.assert_called_once_with()
        client.post_with_raw.assert_not_called()
        client.post.assert_not_called()

    def test_spawned_session_epoch_rejection_alert_requires_session_disposition(self):
        from bridge import hapi, journal
        client = mock.Mock(base=self.base, jwt=JWT)

        def spawn(*args):
            journal.bind(self.journal, "new-owner", "T", "W", "direct", 1)
            return {"type": "success", "sessionId": "hapi-1"}, "{}"

        client.post_with_raw.side_effect = spawn
        with self.assertRaisesRegex(ValueError, "stale owner_epoch 0 < current 1"):
            hapi.dispatch(self.journal, "T", "W", "machine-1", "claude", "m1",
                          "bypassPermissions", str(self.path), self.prompt, "v3", "code", client)
        op = hapi.operations(self.journal)[0]
        self.assertEqual(op["state"], "spawn_failed")
        self.assertEqual(op["owner_epoch"], 0)
        self.assertEqual(op["hapi_session_id"], "hapi-1")
        self.assertIn("spawned session was not sent a prompt", op["last_error"])
        self.assertIn("hapi-1", op["alert"])
        self.assertIn("epoch", op["alert"])
        self.assertIn("核实并处置", op["alert"])
        self.assertNotIn("确定未 spawn", op["alert"])
        self.assertNotIn("retry", op["alert"])
        with journal.connect(self.journal) as conn:
            self.assertEqual([row[0] for row in conn.execute("SELECT session_id FROM bindings")],
                             ["new-owner"])
        client.post_with_raw.assert_called_once()
        client.post.assert_not_called()
        client.patch.assert_not_called()

    def test_relative_directory_rejected_before_journal_or_spawn(self):
        err = self.cli("dispatch", "--task", "T", "--work-item", "W", "--machine", "m",
                       "--agent", "claude", "--model", "m1", "--permission-mode", "default",
                       "--dir", "relative/work", "--prompt-file", self.prompt,
                       "--contract-revision", "v3", "--role", "code", ok=False)
        self.assertIn("absolute", err)
        self.assertFalse(self.journal.exists())
        self.assertEqual(self.state["spawns"], [])

    def test_operations_lists_live_states_and_alerts(self):
        self.state["mode"] = "spawn_error"
        failed = self.dispatch(alert=True)
        self.state["mode"] = "success"
        running = self.cli("dispatch", "--task", "T2", "--work-item", "W",
            "--machine", "machine-1", "--agent", "claude", "--model", "m1",
            "--permission-mode", "bypassPermissions", "--dir", self.path,
            "--prompt-file", self.prompt, "--contract-revision", "v3", "--role", "code")
        listed = self.cli("operations")
        self.assertEqual([op["operation_id"] for op in listed],
                         [failed["operation_id"], running["operation_id"]])
        self.assertIn("spawn_failed", listed[0]["alert"])
        self.assertIsNone(listed[1]["alert"])
        self.assertEqual([op["operation_id"] for op in self.cli("operations", "--live")],
                         [running["operation_id"]])
        self.assertEqual([op["task_ref"] for op in self.cli("operations", "--task", "T")], ["T"])
        self.assertNotIn(SECRET, json.dumps(listed))

    def test_operations_and_machines_leave_journal_unchanged(self):
        self.dispatch()
        # Normalize pending WAL pages before comparing the main file's bytes.
        # Closing a later read connection may otherwise checkpoint them.
        with sqlite3.connect(self.journal) as conn:
            self.assertEqual(conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0], 0)

        def snapshot():
            conn = sqlite3.connect(self.journal)
            try:
                return tuple(conn.iterdump())
            finally:
                conn.close()

        before = snapshot()
        before_bytes = self.journal.read_bytes()
        for args in (("operations",), ("operations", "--live"),
                     ("operations", "--task", "T"), ("machines",)):
            with self.subTest(args=args):
                result = self.cli(*args)
                self.assertEqual(len(result), 1)
                self.assertEqual(snapshot(), before)
                self.assertEqual(self.journal.read_bytes(), before_bytes)
        self.assertIn("/api/machines", self.state["gets"])
        self.assertEqual(len(self.state["spawns"]), 1)
        self.assertEqual(len(self.state["messages"]), 1)

    def test_machines_is_read_only(self):
        from bridge import hapi
        client = mock.Mock()
        client.get.return_value = {"machines": [
            {"id": "m-1", "active": True, "metadata": {"host": "box", "displayName": "Box"}},
            {"bad": 1}]}
        self.assertEqual(hapi.machines(client), [
            {"id": "m-1", "active": True, "host": "box", "displayName": "Box"}])
        client.get.assert_called_once_with("/api/machines")
        client.post.assert_not_called()
        client.post_with_raw.assert_not_called()


if __name__ == "__main__":
    unittest.main()
