"""Exercise the native v0.34.5 wire shapes on an owned loopback HTTP/SSE stub."""
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.request import build_opener, ProxyHandler

from v2.controller import Controller
from v2.github_sync import GithubSync
from v2.hapi_client import HapiClient, HttpTransport, HubError, Reconciler, is_archived
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub
from v2.usage import footer


class NativeHttpTests(unittest.TestCase):
    def setUp(self):
        self.hub = FakeHub(Clock())
        self.session = self.hub.add_session(active=False)
        self.session["metadata"]["startedBy"] = "runner"
        self.overrides = {}
        self.delays = {}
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
                    override = fixture.overrides[self.path]
                    status, payload = override() if callable(override) else override
                else:
                    try:
                        status, payload = 200, fixture.hub.request(self.command, self.path, body)
                    except HubError as exc:
                        status, payload = exc.status or 503, {"error": str(exc)}
                if status is None:
                    # Connection dies before there is any HTTP receipt.
                    self.close_connection = True
                    return
                time.sleep(fixture.delays.get(self.path, 0))
                stream = isinstance(payload, str)
                data = payload.encode() if stream else json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "text/event-stream" if stream else "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                try:
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass  # a timed-out optional read has already degraded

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

    def usage_store(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = Store(Path(tmp.name) / "ledger.sqlite")
        self.addCleanup(store.close)
        root = store.add_task("example/repo", 1)["id"]
        self.overrides["/api/machines/m1/agent-quotas"] = (200, {"accounts": [], "fetchedAt": self.hub.clock()})
        return store, root

    def usage_footer(self, store, task, op=None):
        return footer(store, task, self.client.usage_request, now=self.hub.clock(), op=op)

    def usage_run(self, store, task, rid, sid, agent, *, follow=False):
        if not follow:
            session = self.hub.sessions.get(sid) or self.hub.add_session(sid)
            session["metadata"]["flavor"] = agent
        spawn = None if follow else {"agent": agent, "machine": "m1", "directory": "/runs/" + rid}
        store.reserve_dispatch(task, rid, "Fixture prompt", spawn=spawn, at=self.hub.clock() - 1000)
        if not follow:
            store.set_run(rid, state="spawning")
            store.bind_session(rid, sid)
        store.set_run(rid, state="settled")

    def event(self, sid, data, payload_type="codex", *, at=None):
        return self.hub.add_message(sid, "agent", "", content={"type": payload_type, "data": data}, at=at)

    def test_task_tokens_use_native_usage_semantics_and_deduplicate_sessions(self):
        store, root = self.usage_store()
        self.usage_run(store, root, "owner", "s1", "codex")
        self.usage_run(store, root, "follow", "s1", "codex", follow=True)
        for num, agent in ((2, "claude"), (3, "agy"), (4, "dsh"), (5, "dsh")):
            child = store.add_task("example/repo", num, parent=root, kind="worktree_coder")["id"]
            self.usage_run(store, child, f"worker{num}", f"s{num}", agent)
        outside = store.add_task("example/repo", 6)["id"]
        self.usage_run(store, outside, "unrelated", "s6", "claude")
        self.event("s6", {"type": "assistant", "message": {"id": "other", "usage": {"input_tokens": 99999}}}, "output")

        first = {"inputTokens": 1000, "outputTokens": 100, "cachedInputTokens": 800}
        last = {"inputTokens": 100, "outputTokens": 10, "cachedInputTokens": 80}
        for thread, scope in (("native", "parent"), ("native", "parent"), ("child", "child")):
            self.event("s1", {"type": "token_count", "threadId": thread, "scopeRole": scope,
                              "turnId": "turn1", "info": {"total": first, "last": last}})
        self.event("s1", {"type": "token_count", "thread_id": "native", "turn_id": "turn2",
                          "info": {"total_token_usage": {"input_tokens": 1140, "output_tokens": 115,
                                                         "cached_input_tokens": 900}}})
        self.event("s1", {"type": "token_count", "threadId": "native", "turnId": "turn3",
                          "info": {"total": {"inputTokens": 30, "outputTokens": 120, "cachedInputTokens": 5},
                                   "last": {"inputTokens": 20, "outputTokens": 15, "cachedInputTokens": 4}}})
        # Whole-snapshot reset: do not combine the last input with an output
        # delta from the old cumulative baseline.
        for usage in ({"input_tokens": 10, "output_tokens": 2, "cache_read_input_tokens": 80},
                      {"input_tokens": 12, "output_tokens": 3, "cache_read_input_tokens": 90,
                       "cache_creation_input_tokens": 5}):
            self.event("s2", {"type": "assistant", "message": {"id": "provider-id", "usage": usage,
                                                             "content": "private transcript"}}, "output")
        self.event("s2", {"type": "system", "subtype": "turn_duration",
                          "resultSummary": {"usage": {"input_tokens": 9000, "output_tokens": 1000}}}, "output")
        self.event("s3", {"type": "round-summary", "summary": {"provider": "agy",
                          "agy_usage": {"input_tokens": 1000, "output_tokens": 200, "cache_read_tokens": 800}}})
        self.event("s4", {"type": "token_count", "usageSchema": "hapi.usage.v1", "inputTokenSemantics": "includes-cache",
                          "info": {"total": {"inputTokens": 100, "outputTokens": 20,
                                             "cachedInputTokens": 80, "cacheWriteInputTokens": 5}}})
        self.event("s4", {"type": "usage", "input_tokens": 30, "output_tokens": 5,
                          "cached_input_tokens": 40, "cache_write_input_tokens": 10})
        self.event("s4", {"type": "usage", "usageSchema": "hapi.usage.v1", "inputTokenSemantics": "includes-cache",
                          "inputTokens": 100, "outputTokens": 20, "cachedInputTokens": 120})
        self.event("s5", {"type": "token_count", "info": {
            "total": {"inputTokens": 0, "outputTokens": 0}, "contextTokens": 90000, "modelContextWindow": 200000}})
        text = self.usage_footer(store, root)
        self.assertIn("任务 tokens 2,735", text)
        self.assertIn("uncachedTokens 1,541", text)
        self.assertIn("HAPI 统计请求数 8", text)
        self.assertIn("会话覆盖 4/5", text)
        self.assertIn("部分", text)
        self.assertNotIn("private transcript", text)
        self.assertEqual(sum(w[1] == "/api/sessions/s1" for w in self.wire), 1)
        self.assertFalse(any(w[1].startswith("/api/sessions/s6") for w in self.wire))

    def test_manual_attach_and_reused_session_exclude_unbound_history_but_keep_baseline(self):
        store, root = self.usage_store()
        child = store.add_task("example/repo", 2, parent=root, kind="manual_attached")["id"]
        self.session["metadata"]["flavor"] = "codex"
        now = self.hub.clock()

        def count(at, input_tokens, output_tokens, cached):
            self.event("s1", {"type": "token_count", "info": {"total": {
                "inputTokens": input_tokens, "outputTokens": output_tokens, "cachedInputTokens": cached}}}, at=at)

        count(now - 500, 1000, 100, 800)
        with patch("v2.store.now_ms", return_value=now - 400):
            store.attach(child, "old", "s1", directory="/runs/one", machine_id="m1")
        count(now - 350, 1100, 110, 880)
        store.finish_close(child, stopped=True, at=now - 300)
        count(now - 250, 2000, 200, 1600)
        with patch("v2.store.now_ms", return_value=now - 200):
            store.attach(child, "new", "s1", directory="/runs/one", machine_id="m1")
        count(now - 100, 2200, 220, 1760)
        text = self.usage_footer(store, child)
        self.assertIn("任务 tokens 330", text)
        self.assertIn("uncachedTokens 90", text)
        self.assertIn("HAPI 统计请求数 2", text)
        self.assertIn("会话覆盖 1/1", text)

    def test_attach_does_not_charge_a_prompt_already_running_before_binding(self):
        store, root = self.usage_store()
        self.session["metadata"]["flavor"] = "claude"
        now = self.hub.clock()
        self.hub.add_message("s1", "user", "earlier", at=now - 500, invoked=now - 500)
        with patch("v2.store.now_ms", return_value=now - 400):
            store.attach(root, "manual", "s1", directory="/runs/one", machine_id="m1")
        self.event("s1", {"type": "assistant", "message": {"id": "old", "usage": {
            "input_tokens": 5000, "output_tokens": 10}}}, "output", at=now - 350)
        self.hub.add_message("s1", "user", "after attach", at=now - 300, invoked=now - 300)
        self.event("s1", {"type": "assistant", "message": {"id": "owned", "usage": {
            "input_tokens": 100, "output_tokens": 5}}}, "output", at=now - 100)
        text = self.usage_footer(store, root)
        self.assertIn("任务 tokens 105", text)
        self.assertIn("部分", text)

    def test_partial_history_and_external_session_do_not_count_as_zero(self):
        store, root = self.usage_store()
        self.usage_run(store, root, "owner", "s1", "claude")
        child = store.add_task("example/repo", 2, parent=root, kind="advisor")["id"]
        store.reserve_dispatch(child, "external", "Fixture prompt", spawn={
            "directory": None, "machine": None, "_advisor": {"native": False}})
        store.set_run("external", state="spawning")
        store.bind_session("external", "external-provider")
        store.set_run("external", state="settled")
        self.event("s1", {"type": "assistant", "message": {"id": "first", "usage": {
            "input_tokens": 10, "output_tokens": 5}}}, "output")
        for _ in range(1999):
            self.hub.add_message("s1", "agent", "fixture")
        self.event("s1", {"type": "assistant", "message": {"id": "last", "usage": {
            "input_tokens": 100, "output_tokens": 1}}}, "output")
        text = self.usage_footer(store, root)
        self.assertIn("任务 tokens 15", text)
        self.assertIn("会话覆盖 0/2", text)
        self.assertIn("部分", text)
        self.assertFalse(any("external-provider" in w[1] for w in self.wire))
        self.assertEqual(sum("afterAt=" in w[1] for w in self.wire), 10)

        # Rewind during this fresh scan: even the earlier page is no longer
        # a reliable transcript of the same epoch.
        original = self.hub.request
        pages = 0

        def rewind(method, path, body=None):
            nonlocal pages
            if "afterAt=" in path:
                pages += 1
                if pages == 2:
                    self.hub.epochs["s1"] += 1
            return original(method, path, body)

        with patch.object(self.hub, "request", side_effect=rewind):
            text = self.usage_footer(store, root)
        self.assertIn("任务 tokens N/A", text)
        self.assertIn("会话覆盖 0/2", text)
        self.assertIn("部分", text)

    def begin_reply(self, store, root, rid, agent, *, follow=False, sid="s1"):
        self.usage_run(store, root, rid, sid, agent, follow=follow)
        self.hub.sessions[sid]["active"] = True
        store.set_run(rid, state="sending", attempted_at=self.hub.clock(), before=self.client.message_head(sid))
        run = store.run(rid)
        self.client.send(sid, run["dispatch_local_id"], "Fixture question")
        self.hub.invoke(sid, run["dispatch_local_id"])
        return run

    def finish_reply(self, store, rid, sid="s1"):
        self.hub.end(sid)
        reconciler = Reconciler(self.client)
        store.set_run(rid, **reconciler.observe(store.run(rid), self.hub.clock()))
        self.hub.clock.advance(1000)
        store.set_run(rid, **reconciler.observe(store.run(rid), self.hub.clock()))
        self.assertEqual(store.run(rid)["state"], "settled")

    def test_consecutive_replies_use_native_turn_or_bounded_delta_and_mean(self):
        store, root = self.usage_store()
        run = self.begin_reply(store, root, "first", "codex")
        self.session["metadata"]["conversationHistoryTurns"] = {run["dispatch_local_id"]: "turn1"}

        def count(turn, input_tokens, output_tokens, cached):
            self.event("s1", {"type": "token_count", "threadId": "native", "turnId": turn,
                              "info": {"total": {"inputTokens": input_tokens, "outputTokens": output_tokens,
                                                 "cachedInputTokens": cached}}})

        count("turn1", 100, 10, 80)
        count("turn1", 150, 15, 90)
        self.finish_reply(store, "first")
        sync = GithubSync(store, FakeGh(), self.client.usage_request)
        with patch("v2.github_sync.now_ms", side_effect=self.hub.clock):
            first = sync.post("reply-first", root, "Answer one")
        self.assertIn("本轮 tokens 165 · uncachedTokens 75 · HAPI 统计请求数 2（原生）", first["body"])

        self.begin_reply(store, root, "second", "codex", follow=True)
        count("turn2", 250, 30, 150)
        count("turn2", 300, 40, 170)
        self.finish_reply(store, "second")
        with patch("v2.github_sync.now_ms", side_effect=self.hub.clock):
            second = sync.post("reply-second", root, "Answer two")
        self.assertIn("任务 tokens 340", second["body"])
        self.assertIn("本轮 tokens 175 · uncachedTokens 95 · HAPI 统计请求数 2（近似）", second["body"])
        self.assertIn("平均每回复 tokens 170（已归因 2/2", second["body"])
        self.assertIn("本轮 tokens 165", self.usage_footer(store, root, "reply-first"))
        before = len(self.wire)
        self.assertEqual(sync.sync_post("reply-first"), first)
        self.assertEqual(len(self.wire), before)

        self.begin_reply(store, root, "active", "codex", follow=True)
        count("turn3", 350, 50, 200)
        with patch("v2.github_sync.now_ms", side_effect=self.hub.clock):
            active = sync.post("reply-active", root, "Not yet finished")
        self.assertEqual(active["state"], "posted")
        self.assertIn("本轮 tokens N/A", active["body"])
        self.assertIn("平均每回复 tokens 170（已归因 2/3", active["body"])
        self.assertIn("本轮 tokens N/A", self.usage_footer(store, root, "reply-unknown"))

        # Neither a changed epoch nor a new input inserted in the old stable
        # interval can be billed to that old reply.
        self.hub.epochs["s1"] += 1
        self.assertIn("本轮 tokens N/A", self.usage_footer(store, root, "reply-first"))
        self.hub.epochs["s1"] -= 1
        invoked = store.run("second")["evidence"]["invokedAt"]
        self.hub.add_message("s1", "user", "concurrent", local_id="other-input", at=invoked, invoked=invoked)
        self.assertIn("本轮 tokens N/A", self.usage_footer(store, root, "reply-second"))

    def test_native_claude_result_summary_is_reply_only(self):
        store, root = self.usage_store()
        self.begin_reply(store, root, "owner", "claude")
        self.event("s1", {"type": "assistant", "message": {"id": "native-message",
                         "usage": {"input_tokens": 10, "output_tokens": 3, "cache_read_input_tokens": 80}}},
                   "output")
        self.event("s1", {"type": "system", "subtype": "turn_duration",
                         "resultSummary": {"usage": {"input_tokens": 20, "output_tokens": 5,
                                                     "cache_read_input_tokens": 100,
                                                     "cache_creation_input_tokens": 5}}},
                   "output")
        self.finish_reply(store, "owner")
        text = self.usage_footer(store, root, "reply-owner")
        self.assertIn("任务 tokens 93", text)
        self.assertIn("本轮 tokens 130 · uncachedTokens 30 · HAPI 统计请求数 1（原生）", text)
        self.begin_reply(store, root, "model-delta", "claude", follow=True)
        self.event("s1", {"type": "system", "subtype": "turn_duration",
                         "resultSummary": {"modelUsage": {
                             "private-model": {"inputTokens": 40, "outputTokens": 10,
                                               "cacheReadInputTokens": 50, "cacheCreationInputTokens": 5},
                             "private-submodel": {"inputTokens": 10, "outputTokens": 5}}}},
                   "output")
        self.finish_reply(store, "model-delta")
        text = self.usage_footer(store, root, "reply-model-delta")
        self.assertIn("任务 tokens 93", text)
        self.assertIn("本轮 tokens 120 · uncachedTokens 70 · HAPI 统计请求数 N/A（原生）", text)
        self.assertNotIn("private-", text)

    def test_untrusted_claude_model_usage_does_not_fall_back_to_raw_usage(self):
        store, root = self.usage_store()
        self.begin_reply(store, root, "owner", "claude")
        self.finish_reply(store, "owner")
        self.begin_reply(store, root, "resumed", "claude", follow=True)
        self.event("s1", {"type": "system", "subtype": "turn_duration",
                         "resultSummary": {"modelUsage": {"private-model": {"contextWindow": 200000}},
                                           "usage": {"input_tokens": 1000, "output_tokens": 50}}},
                   "output")
        self.finish_reply(store, "resumed")
        text = self.usage_footer(store, root, "reply-resumed")
        self.assertIn("本轮 tokens N/A · uncachedTokens N/A · HAPI 统计请求数 N/A（归因未确认）", text)
        self.assertIn("平均每回复 tokens N/A（已归因 0/1）", text)

    def test_followup_without_cumulative_baseline_never_uses_lifetime_total_as_reply(self):
        store, root = self.usage_store()
        self.begin_reply(store, root, "first", "codex")
        self.finish_reply(store, "first")
        run = self.begin_reply(store, root, "later", "codex", follow=True)
        self.session["metadata"]["conversationHistoryTurns"] = {run["dispatch_local_id"]: "later"}
        self.event("s1", {"type": "token_count", "turnId": "later",
                          "info": {"total": {"inputTokens": 1000, "outputTokens": 50}}})
        self.finish_reply(store, "later")
        text = self.usage_footer(store, root, "reply-later")
        self.assertIn("任务 tokens 1,050", text)
        self.assertIn("部分", text)
        self.assertIn("本轮 tokens N/A", text)
        self.assertIn("平均每回复 tokens N/A", text)

    def test_native_acp_and_agy_rounds_and_context_only_reply(self):
        store, root = self.usage_store()
        self.begin_reply(store, root, "owner", "dsh")
        self.event("s1", {"type": "token_count", "info": {
            "total": {"inputTokens": 0, "outputTokens": 0}, "contextTokens": 80000}})
        self.event("s1", {"type": "token_count", "usageSchema": "hapi.usage.v1", "inputTokenSemantics": "includes-cache",
                          "info": {"total": {"inputTokens": 100, "outputTokens": 5, "cachedInputTokens": 25}}})
        self.finish_reply(store, "owner")
        self.assertIn("本轮 tokens 105 · uncachedTokens 80 · HAPI 统计请求数 1（原生）",
                      self.usage_footer(store, root, "reply-owner"))

        child = store.add_task("example/repo", 2, parent=root, kind="advisor")["id"]
        self.begin_reply(store, child, "advice", "agy", sid="s2")
        self.event("s2", {"type": "round-summary", "summary": {"provider": "agy",
                          "agy_usage": {"input_tokens": 10, "output_tokens": 3, "cache_read_tokens": 7}}})
        self.finish_reply(store, "advice", "s2")
        sync = GithubSync(store, FakeGh(), self.client.usage_request)
        with patch("v2.github_sync.now_ms", side_effect=self.hub.clock):
            post = sync.post("advisor-advice", child, "Advice", target=root)
        self.assertIn("本轮 tokens 20 · uncachedTokens 13 · HAPI 统计请求数 1（原生）", post["body"])
        self.assertIn("任务 tokens 125", post["body"])
        self.assertIn("本轮 tokens N/A", self.usage_footer(store, root, "advisor-advice"))

        self.begin_reply(store, root, "context", "dsh", follow=True)
        self.event("s1", {"type": "token_count", "info": {
            "total": {"inputTokens": 0, "outputTokens": 0}, "contextTokens": 120000}})
        self.finish_reply(store, "context")
        text = self.usage_footer(store, root, "reply-context")
        self.assertIn("任务 tokens 125", text)
        self.assertIn("部分", text)
        self.assertIn("本轮 tokens N/A", text)

    def test_slow_quota_observation_cannot_hold_publication_past_budget(self):
        store, root = self.usage_store()
        store.attach(root, "owner", "s1", directory="/runs/one", machine_id="m1")
        path = "/api/machines/m1/agent-quotas"
        self.overrides["/api/usage/summary?range=7d"] = (200, {
            "totals": {"totalTokens": 501, "requests": "private detail"}, "updatedAt": self.hub.clock()})
        started, release, finished = threading.Event(), threading.Event(), threading.Event()

        def slow():
            started.set()
            release.wait(3)
            finished.set()
            return 500, {"error": "private diagnostic"}

        self.overrides[path] = slow
        sync = GithubSync(store, FakeGh(), self.client.usage_request)
        try:
            with patch("v2.usage.USAGE_FOOTER_BUDGET", .5), patch("v2.github_sync.now_ms", side_effect=self.hub.clock):
                post = sync.post("reply-owner", root, "Answer")
            self.assertTrue(started.is_set())
            self.assertFalse(finished.is_set())
            self.assertEqual(post["state"], "posted")
            self.assertIn("HAPI 7日 tokens 501 · 请求 N/A", post["body"])
            self.assertIn("timeout", post["body"])
            self.assertNotIn("private", post["body"])
            before = len(self.wire)
            self.assertEqual(sync.sync_post("reply-owner"), post)
            self.assertEqual(len(self.wire), before)
        finally:
            release.set()
            finished.wait(1)

    def test_owner_machine_quota_is_local_and_uses_same_bucket_reset(self):
        store, root = self.usage_store()
        child = store.add_task("example/repo", 2, parent=root, kind="manual_attached")["id"]
        store.attach(root, "owner", "s1", directory="/runs/one", machine_id="m1")
        store.attach(child, "child", "s2", directory="/runs/two", machine_id="m2")
        self.hub.add_session("s2", machine="m2")
        now = self.hub.clock()
        local = "/api/machines/m1/agent-quotas"
        self.overrides[local] = (200, {"fetchedAt": now, "accounts": [
            {"agent": "claude", "status": "ok", "accountLabel": "private account",
             "planLabel": "private plan", "buckets": [
                 {"window": "5h", "usedPercent": 0, "remainingPercent": 100},
                 {"window": "weekly", "usedPercent": 100, "remainingPercent": 0,
                  "resetsAt": now - 60_000}]},
            {"agent": "agy", "status": "ok", "buckets": [
                {"window": "5h", "usedPercent": 40, "group": "private group", "resetsAt": now - 120_000},
                {"window": "5h", "usedPercent": 75, "resetsAt": now + 60_000}]},
            {"agent": "codex", "status": "unauthenticated", "note": "private provider error",
             "buckets": [{"window": "5h", "usedPercent": 99}]},
        ]})
        self.overrides["/api/usage/quotas"] = (500, {"error": "other machines slow"})
        text = self.usage_footer(store, child)
        self.assertIn("Claude 5h 0% / 7d 100%", text)
        self.assertIn("agy 5h 75% (max) / 7d N/A", text)
        self.assertIn("等待更新", text)
        self.assertIn("unauthenticated", text)
        self.assertIn("dsh N/A", text)
        self.assertIn("2027-01-15 07:59 UTC", text)  # reset of Claude's selected 7d bucket
        self.assertIn("2027-01-15 08:01 UTC", text)  # reset of agy's max bucket
        self.assertNotIn("2027-01-15 07:58 UTC", text)
        self.assertNotIn("private", text)
        self.assertNotIn("99%", text)
        self.assertIn(("GET", local, None), self.wire)
        self.assertFalse(any("/api/usage/quotas" == w[1] or "/m2/agent-quotas" in w[1] for w in self.wire))

    def test_quota_fallback_for_missing_owner_machine_and_unsupported_runner(self):
        store, root = self.usage_store()
        child = store.add_task("example/repo", 2, parent=root, kind="manual_attached")["id"]
        store.attach(root, "owner", "s1", directory="/runs/one", machine_id=None)
        store.attach(child, "child", "s2", directory="/runs/two", machine_id="m2")
        self.hub.add_session("s2", machine="m2")
        local = "/api/machines/m2/agent-quotas"
        global_path = "/api/usage/quotas"
        now = self.hub.clock()
        account = {"agent": "codex", "status": "ok", "buckets": [{"window": "weekly", "usedPercent": 23}]}
        for status, rows, expected in (
            (404, [{"machineId": "other", "supported": True, "accounts": [account], "fetchedAt": now}], "unavailable"),
            (409, [{"machineId": "m2", "supported": False, "accounts": [], "fetchedAt": None}], "unsupported"),
            (500, [{"machineId": "m2", "supported": True, "accounts": [account], "fetchedAt": now - 120000}], "23%"),
        ):
            with self.subTest(expected=expected), patch("v2.hapi_client.USAGE_SUCCESS_TTL", 0), \
                    patch("v2.hapi_client.USAGE_FAILURE_TTL", 0):
                self.overrides[local] = (status, {"error": "private diagnostic",
                                                  **({"code": "runner_upgrade_required"} if status == 409 else {})})
                self.overrides[global_path] = (200, {"machines": rows})
                text = self.usage_footer(store, child)
                self.assertIn(expected, text)
                if expected != "23%":
                    self.assertNotIn("23%", text)
                else:
                    self.assertIn("快照待更新", text)
                    self.assertIn("2027-01-15 07:58 UTC", text)
                self.assertNotIn("private diagnostic", text)
        self.assertIn(("GET", local, None), self.wire)
        self.assertIn(("GET", global_path, None), self.wire)
        self.wire.clear()
        self.overrides[local] = (403, {"error": "private diagnostic"})
        with patch("v2.hapi_client.USAGE_FAILURE_TTL", 0):
            text = self.usage_footer(store, child)
        self.assertIn("auth", text)
        self.assertNotIn("23%", text)
        self.assertFalse(any(w[1] == global_path for w in self.wire))

    def test_optional_usage_refreshes_jwt_once_and_does_not_retry_403(self):
        self.client = HapiClient(HttpTransport(f"http://127.0.0.1:{self.server.server_port}",
                                               "fixture-access", timeout=100))
        self.expected_bearer = "Bearer fixture-jwt"
        path = "/api/usage/summary?range=7d"
        sample = {"totals": {"totalTokens": 10, "requests": 1}}
        self.overrides[path] = (200, sample)
        self.overrides["/api/auth"] = (200, {"token": "fixture-jwt"})
        self.assertEqual(self.client.usage_request(path), sample)
        self.assertEqual(self.client.usage_request(path), sample)
        self.assertEqual(self.wire, [("GET", path, None),
                                     ("POST", "/api/auth", {"accessToken": "fixture-access"}),
                                     ("GET", path, None)])

        quota = "/api/machines/m1/agent-quotas"
        self.expected_bearer = "Bearer fixture-fresh"
        self.overrides["/api/auth"] = (200, {"token": "fixture-fresh"})
        self.overrides[quota] = (403, {"error": "private provider detail"})
        self.wire.clear()
        self.assertEqual(self.client.usage_request(quota), "auth")
        self.assertEqual(self.client.usage_request(quota), "auth")
        self.assertEqual(self.wire, [("GET", quota, None),
                                     ("POST", "/api/auth", {"accessToken": "fixture-access"}),
                                     ("GET", quota, None)])
        self.wire.clear()
        self.overrides["/api/usage/quotas"] = (403, {})
        self.assertEqual(self.client.usage_request("/api/usage/quotas"), "auth")
        self.assertEqual(self.wire, [("GET", "/api/usage/quotas", None)])

    def test_cold_slow_usage_and_failed_cache_recovery(self):
        path = "/api/machines/m1/agent-quotas"
        sample = {"accounts": [], "fetchedAt": self.hub.clock()}
        self.overrides[path] = (200, sample)
        self.delays[path] = 2.05
        self.assertEqual(self.client.usage_request(path), sample)
        self.assertEqual(self.client.usage_request(path), sample)
        self.assertEqual(self.wire, [("GET", path, None)])

        path = "/api/usage/summary?range=7d"
        sample = {"totals": {"totalTokens": 25, "requests": 1}}
        self.overrides[path] = (200, sample)
        self.delays[path] = .2
        with patch("v2.hapi_client.USAGE_TIMEOUT", .05, create=True):
            self.assertEqual(self.client.usage_request(path), "timeout")
        del self.delays[path]
        self.assertEqual(self.client.usage_request(path), "timeout")
        with patch("v2.hapi_client.USAGE_FAILURE_TTL", 0, create=True):
            self.assertEqual(self.client.usage_request(path), sample)
        self.assertEqual(self.client.usage_request(path), sample)
        self.assertEqual(sum(w[1] == path for w in self.wire), 2)

    def test_optional_usage_retains_only_whitelisted_failure_categories(self):
        path = "/api/machines/m1/agent-quotas"
        for status, body, category in (
            (409, {"code": "runner_upgrade_required", "error": "private"}, "unsupported"),
            (500, {"error": "private"}, "http"),
            (401, {"error": "private"}, "auth"),
        ):
            with self.subTest(status=status), patch("v2.hapi_client.USAGE_FAILURE_TTL", 0, create=True):
                self.overrides[path] = (status, body)
                self.assertEqual(self.client.usage_request(path), category)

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
        controller = Controller(None, self.client, project_roots_strict=False)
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
        self.client.spawn({
            "machine": "m1", "directory": "/runs/cursor", "agent": "cursor",
            "model": "opus", "effort": "xhigh", "modelReasoningEffort": "max",
            "permissionMode": "default", "yolo": False, "waitForReply": True,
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
        self.assertEqual(spawn_bodies[4], {
            "directory": "/runs/cursor", "agent": "cursor", "model": "opus",
            "permissionMode": "yolo", "sessionType": "simple",
        })
        self.assertEqual(self.client.set_model_reasoning_effort("s1", "high"), {"ok": True})
        self.assertEqual(self.wire[-1], ("POST", "/api/sessions/s1/model-reasoning-effort", {"modelReasoningEffort": "high"}))
