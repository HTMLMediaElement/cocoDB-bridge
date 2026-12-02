"""Exercise the native v0.34.5 wire shapes on an owned loopback HTTP/SSE stub."""
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
import unittest
from unittest.mock import patch
from urllib.request import build_opener, ProxyHandler

from v2.controller import Controller
from v2.hapi_client import HapiClient, HttpTransport, HubError, Reconciler, is_archived
from v2.tests.fakes import Clock, FakeHub


class NativeHttpTests(unittest.TestCase):
    def setUp(self):
        self.hub = FakeHub(Clock())
        self.session = self.hub.add_session(active=False)
        self.session["metadata"]["startedBy"] = "runner"
        self.overrides = {}
        self.streams = deque()
        self.wire = []
        self.auth_headers = []
        self.expected_bearer = None
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                self.dispatch()

            def do_POST(self):
                self.dispatch()

            def dispatch(self):
                size = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(size)) if size else None
                fixture.wire.append((self.command, self.path, body))
                bearer = self.headers.get("Authorization")
                fixture.auth_headers.append(bearer)
                if (self.path != "/api/auth" and fixture.expected_bearer is not None
                        and bearer != fixture.expected_bearer):
                    status, payload = 401, {"error": "fixture invalid bearer"}
                elif self.path == "/api/events?all=true":
                    status, payload = fixture.streams.popleft() if fixture.streams else (503, {})
                elif self.path in fixture.overrides:
                    status, payload = fixture.overrides[self.path]
                else:
                    try:
                        status, payload = 200, fixture.hub.request(self.command, self.path, body)
                    except HubError as exc:
                        status, payload = exc.status or 503, {"error": str(exc)}
                if status is None:
                    # Connection dies before there is any HTTP receipt.
                    self.close_connection = True
                    return
                stream = isinstance(payload, str)
                data = payload.encode() if stream else json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "text/event-stream" if stream else "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": .01})
        self.thread.start()
        self.addCleanup(self.stop_server)
        opener = build_opener(ProxyHandler({}))
        urlopen = patch("v2.hapi_client.request.urlopen", opener.open)
        urlopen.start()
        self.addCleanup(urlopen.stop)
        self.client = HapiClient(HttpTransport(f"http://127.0.0.1:{self.server.server_port}", None, timeout=2))

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(2)
        self.assertFalse(self.thread.is_alive())

    def test_optional_usage_auth_error_does_not_exchange_or_retry(self):
        self.client = HapiClient(HttpTransport(f"http://127.0.0.1:{self.server.server_port}",
                                               "fixture-access", timeout=100))
        self.expected_bearer = "Bearer fixture-jwt"
        path = "/api/usage/summary?range=7d"
        self.assertIsNone(self.client.usage_request(path))
        self.assertIsNone(self.client.usage_request(path))
        self.assertEqual(self.wire, [("GET", path, None)])

    def test_access_token_exchange_then_cached_jwt_on_native_requests(self):
        self.client = HapiClient(HttpTransport(f"http://127.0.0.1:{self.server.server_port}",
                                               "fixture-access", timeout=2))
        self.expected_bearer = "Bearer fixture-jwt-a"
        self.overrides["/api/auth"] = (200, {"token": "fixture-jwt-a"})
        self.streams.append((200, 'data: {"type":"heartbeat"}\n\n'))
        self.assertEqual(list(self.client.wakes()), [None])
        self.assertEqual(self.client.session("s1")["id"], "s1")
        self.assertEqual(self.wire, [
            ("GET", "/api/events?all=true", None),
            ("POST", "/api/auth", {"accessToken": "fixture-access"}),
            ("GET", "/api/events?all=true", None),
            ("GET", "/api/sessions/s1", None),
        ])
        self.assertEqual(self.auth_headers, ["Bearer fixture-access", None,
                                             "Bearer fixture-jwt-a", "Bearer fixture-jwt-a"])

    def test_expired_jwt_refresh_retries_original_post_once(self):
        self.client = HapiClient(HttpTransport(f"http://127.0.0.1:{self.server.server_port}",
                                               "fixture-access", timeout=2))
        self.expected_bearer = "Bearer fixture-jwt-a"
        self.overrides["/api/auth"] = (200, {"token": "fixture-jwt-a"})
        self.client.session("s1")
        # The Hub starts rejecting the previously valid JWT after expiry.
        self.expected_bearer = "Bearer fixture-jwt-b"
        self.overrides["/api/auth"] = (200, {"token": "fixture-jwt-b"})
        self.wire.clear()
        self.auth_headers.clear()
        path = "/api/sessions/s1/messages/queued-state"
        payload = {"localIds": ["fixture-input"]}
        self.client.queued_state("s1", "fixture-input")
        self.assertEqual(self.wire, [
            ("POST", path, payload),
            ("POST", "/api/auth", {"accessToken": "fixture-access"}),
            ("POST", path, payload),
        ])
        self.assertEqual(self.auth_headers, ["Bearer fixture-jwt-a", None, "Bearer fixture-jwt-b"])
        # If the refreshed JWT is also rejected, stop instead of looping.
        self.expected_bearer = "Bearer fixture-jwt-c"
        self.wire.clear()
        self.auth_headers.clear()
        with self.assertRaises(HubError) as caught:
            self.client.queued_state("s1", "fixture-input")
        self.assertEqual(caught.exception.status, 401)
        self.assertEqual(self.wire, [
            ("POST", path, payload),
            ("POST", "/api/auth", {"accessToken": "fixture-access"}),
            ("POST", path, payload),
        ])
        self.assertEqual(self.auth_headers, ["Bearer fixture-jwt-b", None, "Bearer fixture-jwt-b"])

    def test_resume_activity_queue_and_confirmed_archive_over_http(self):
        self.assertEqual(self.client.resume("s1"), {"type": "success", "sessionId": "s1"})
        self.assertTrue(self.client.session("s1")["active"])
        now = self.hub.clock
        before = self.client.message_head("s1")
        run = dict(session_id="s1", dispatch_local_id="fixture-input", attempted_at=now(),
                   before=before, state="sending", evidence=None, stable_since=None)
        self.client.send("s1", "fixture-input", "Read-only fixture question")
        self.assertEqual(self.client.queued_state("s1", "fixture-input")["queuedLocalIds"], ["fixture-input"])
        self.assertIn(("POST", "/api/sessions/s1/messages/queued-state", {"localIds": ["fixture-input"]}), self.wire)
        invoked = self.hub.invoke("s1", "fixture-input")
        self.hub.end("s1")
        activity = self.client.activity("s1", run["attempted_at"], now())
        self.assertIn(("GET", f'/api/activity?since={run["attempted_at"]}&until={now()}', None), self.wire)
        self.assertEqual(activity["id"], "s1")
        self.assertEqual(activity["turns"], [{"start": invoked, "end": now(), "endReason": "idle",
                                             "startedBy": "hub_prompt"}])
        self.assertEqual(activity["waits"], [])
        self.assertEqual(self.client.queued_state("s1", "fixture-input")["invokedLocalMessages"],
                         [{"localId": "fixture-input", "invokedAt": invoked}])
        reconciler = Reconciler(self.client)
        run.update(reconciler.observe(run, now()))
        self.assertEqual(run["state"], "invoked")
        now.advance(1000)
        run.update(reconciler.observe(run, now()))
        self.assertEqual(run["state"], "settled")
        self.assertTrue(self.client.archive("s1"))
        self.assertTrue(is_archived(self.client.session("s1")))
        self.assertIn(("POST", "/api/sessions/s1/resume", {}), self.wire)
        self.assertIn(("POST", "/api/sessions/s1/archive", {}), self.wire)

    def test_activity_window_limit_and_optional_dispatching_field(self):
        now = self.hub.clock()
        self.client.activity("s1", 0, now)
        self.assertEqual(self.wire[-1], ("GET", f"/api/activity?since={now - 31 * 86400000}&until={now}", None))
        self.hub.states["s1"].update(dispatchingLocalIds=["input"], indeterminateLocalIds=["input"])
        result = self.client.queued_state("s1", "input")
        self.assertEqual(result["dispatchingLocalIds"], ["input"])
        self.assertEqual(result["indeterminateLocalIds"], ["input"])

    def test_runner_archive_needs_cleanup_receipt_even_if_cached_archived(self):
        self.session["metadata"]["lifecycleState"] = "archived"
        path = "/api/sessions/s1/archive"
        for failure in ((409, {"code": "archive-cleanup-unconfirmed"}), (409, {}), (None, None)):
            with self.subTest(status=failure[0]):
                self.overrides[path] = failure
                self.assertFalse(self.client.archive("s1"))
                self.assertEqual(self.wire[-1], ("GET", "/api/sessions/s1", None))
        del self.overrides[path]
        self.assertTrue(self.client.archive("s1"))

    def test_archive_receipt_without_available_readback_is_unconfirmed(self):
        self.overrides["/api/sessions/s1"] = (401, {"error": "fixture authorization expired"})
        for status, body in ((409, {"code": "archive-cleanup-unconfirmed"}), (200, {"ok": True})):
            with self.subTest(status=status):
                self.overrides["/api/sessions/s1/archive"] = (status, body)
                self.assertFalse(self.client.archive("s1", require_receipt=True))

    def test_archive_cleanup_conflict_not_confirmed_even_without_runner_marker(self):
        del self.session["metadata"]["startedBy"]
        self.session["metadata"]["lifecycleState"] = "archived"
        self.overrides["/api/sessions/s1/archive"] = (409, {"code": "archive-cleanup-unconfirmed"})
        self.assertFalse(self.client.archive("s1"))
        self.overrides["/api/sessions/s1/archive"] = (409, {})
        # Legacy inactive conflict followed by exact non-runner archived readback.
        self.assertTrue(self.client.archive("s1"))

    def test_structured_resume_and_archive_errors_are_sanitized(self):
        for endpoint, status, code in (
            ("resume", 409, "resume_unavailable"),
            ("resume", 503, "no_machine_online"),
            ("archive", 503, "archive-cleanup-unavailable"),
            ("archive", 504, "archive-cleanup-timeout"),
        ):
            with self.subTest(endpoint=endpoint, status=status):
                self.overrides[f"/api/sessions/s1/{endpoint}"] = (
                    status, {"code": code, "error": "fixture private diagnostic"})
                with self.assertRaises(HubError) as caught:
                    getattr(self.client, endpoint)("s1")
                self.assertEqual(caught.exception.status, status)
                self.assertEqual(caught.exception.code, code)
                self.assertNotIn("fixture private diagnostic", str(caught.exception))

    def test_sse_reconnect_payloads_only_wake(self):
        self.streams.extend([
            (200, ': ping\n\nid: 7\ndata: {"type":"session-updated","thinking":false}\n\n'),
            (503, {"error": "Not connected"}),
            (200, 'data: {"type":"connection-changed","data":{"resume":"gap"}}\n\ndata: truncated\n'),
        ])
        self.assertEqual(list(self.client.wakes()), [None])
        with self.assertRaises(HubError) as caught:
            list(self.client.wakes())
        self.assertEqual(caught.exception.status, 503)
        self.assertEqual(list(self.client.wakes()), [None])
        self.assertEqual(self.wire, [("GET", "/api/events?all=true", None)] * 3)

    def test_controller_reconnects_and_reads_rest_after_sse_eof_and_error(self):
        self.streams.extend([
            (200, 'data: {"type":"connection-changed","data":{"resume":"gap"}}\n\n'),
            (503, {"error": "Not connected"}),
            (200, 'data: {"type":"heartbeat"}\n\n'),
        ])
        controller = Controller(None, self.client)
        reads = []
        deadline = time.monotonic() + 3

        class Done(Exception):
            pass

        def tick(_):
            reads.append(self.client.session("s1")["active"])
            if sum(path == "/api/events?all=true" for _, path, _ in self.wire) >= 3:
                raise Done
            self.assertLess(time.monotonic(), deadline, "SSE did not reconnect")

        before = set(threading.enumerate())
        try:
            with patch.object(controller, "tick", side_effect=tick), self.assertRaises(Done):
                controller.loop(interval=.02)
        finally:
            for thread in set(threading.enumerate()) - before:
                if thread.name == "hapi-sse":
                    thread.join(2)
                    self.assertFalse(thread.is_alive())
        self.assertTrue(reads)
        self.assertTrue(all(value is False for value in reads))

    def test_spawn_and_model_reasoning_effort_wire_contracts(self):
        dsh_model = '["amdai-deepseek-v4.1-flash","DeepSeek-V4.1-Flash"]'
        self.client.spawn({
            "machine": "m1", "directory": "/runs/dsh", "agent": "dsh",
            "model": dsh_model, "effort": "high", "permissionMode": "yolo", "waitForReply": True,
        })
        self.client.spawn({
            "machine": "m1", "directory": "/runs/dsh-safe", "agent": "dsh",
            "model": dsh_model, "yolo": False,
        })
        self.client.spawn({
            "machine": "m1", "directory": "/runs/codex", "agent": "codex",
            "model": "gpt-6.2-sol", "effort": "max", "waitForReply": True,
        })
        self.client.spawn({
            "machine": "m1", "directory": "/runs/claude", "agent": "claude",
            "model": "opus", "effort": "xhigh", "waitForReply": True,
        })
        spawn_bodies = [body for method, path, body in self.wire if method == "POST" and path == "/api/machines/m1/spawn"]
        self.assertEqual(spawn_bodies[0], {
            "directory": "/runs/dsh", "agent": "dsh", "model": dsh_model, "sessionType": "simple", "yolo": True,
        })
        self.assertEqual(spawn_bodies[1], {
            "directory": "/runs/dsh-safe", "agent": "dsh", "model": dsh_model, "sessionType": "simple", "yolo": False,
        })
        self.assertEqual(spawn_bodies[2], {
            "directory": "/runs/codex", "agent": "codex", "model": "gpt-6.2-sol",
            "modelReasoningEffort": "max", "permissionMode": "yolo", "sessionType": "simple",
        })
        self.assertEqual(spawn_bodies[3], {
            "directory": "/runs/claude", "agent": "claude", "model": "opus",
            "effort": "xhigh", "permissionMode": "bypassPermissions", "sessionType": "simple",
        })
        self.assertEqual(self.client.set_model_reasoning_effort("s1", "high"), {"ok": True})
        self.assertEqual(self.wire[-1], ("POST", "/api/sessions/s1/model-reasoning-effort", {"modelReasoningEffort": "high"}))
