"""Usage is display-only and freezes with the first outbound side effect."""
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch, call

from v2.github_sync import GhError, GithubSync
from v2.hapi_client import HapiClient, HubError, USAGE_TIMEOUT, UsageFailure
from v2.store import Store
from v2.quota import snapshot_key
from v2.tests.fakes import Clock, FakeGh, FakeHub
from v2.usage import USAGE_MARKER, footer, source_body


class UsageTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {"COCODB_HAPI_LINK_BASE": "", "COCODB_HAPI_LINKS": ""})
        env.start()
        self.addCleanup(env.stop)
        self.link_base = "http://hapi.example:3006"
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.root = self.store.add_task("example/repo", 1)["id"]
        self.child = self.store.add_task("example/repo", 2, parent=self.root, kind="host_ops")["id"]
        self.now = Clock()()
        self.gh = FakeGh()
        self.summary = {"totals": {"totalTokens": 12345, "requests": 7}, "updatedAt": self.now}
        self.quotas = {"machines": [{"machineId": "m1", "supported": True, "fetchedAt": self.now,
                                    "accounts": [
                                        {"agent": "claude", "status": "ok", "accountLabel": "private-account",
                                         "buckets": [{"window": "5h", "usedPercent": 12.5},
                                                     {"window": "weekly", "usedPercent": 20}]},
                                        {"agent": "codex", "status": "ok", "buckets": [
                                            {"window": "5h", "usedPercent": 0}, {"window": "weekly", "usedPercent": 30}]},
                                        {"agent": "agy", "status": "ok", "buckets": [
                                            {"window": "5h", "usedPercent": 25}, {"window": "5h", "usedPercent": 40},
                                            {"window": ["bad"], "usedPercent": 99}]},
                                    ]}, {"machineId": "other", "supported": True,
                                          "accounts": [{"agent": "claude", "status": "ok", "buckets": [
                                              {"window": "5h", "usedPercent": 99}]}]}]}
        self.save_snapshot()

    def save_snapshot(self, entry=None):
        self.store.set_kv(snapshot_key("m1"), {"entry": entry or self.quotas["machines"][0],
                                               "collected_at": self.now})

    def read(self, path):
        return self.summary if "summary" in path else self.quotas

    def run_fixture(self, task, rid, sid, seconds, *, spawn=True):
        spec = ({"machine": "m1", "agent": "dsh", "effort": "high", "directory": "/runs/" + rid}
                if spawn else None)
        self.store.reserve_dispatch(task, rid, "Work", spawn=spec)
        if spawn:
            self.store.set_run(rid, state="spawning")
            self.store.bind_session(rid, sid)
        start = self.now - 10000 - seconds * 2000
        self.store.set_run(rid, state="settled", evidence={"turn": {"start": start, "end": start + seconds * 1000}})

    def test_task_tree_and_native_numeric_usage_only(self):
        self.run_fixture(self.root, "owner", "s1", 2)
        self.run_fixture(self.root, "follow", "s1", 3, spawn=False)
        self.run_fixture(self.child, "worker", "s2", 5)
        other = self.store.add_task("example/repo", 3)["id"]
        self.run_fixture(other, "unrelated", "s3", 99)
        text = footer(self.store, self.child, self.read, now=self.now)
        self.assertIn("**任务用量**：Owner/子任务会话 1/1（累计） · 登记派发 3", text)
        self.assertIn("执行 host_ops dsh/high · 子 Issue #2 · 已记录回合时长 0h 0m 10s（含等待）", text)
        many = [self.store.add_task("example/repo", number, parent=self.root, kind="host_ops")["id"]
                for number in (30, 10, 20)]
        for index, task in enumerate(many):
            self.run_fixture(task, "w" + task.rsplit("#", 1)[1] + "x", f"w{index}", 1)
        ordered = footer(self.store, self.root, self.read, now=self.now)
        self.assertIn("子 Issue #2 #10 #20 等 4 个", ordered)
        root_text = footer(self.store, self.root, self.read, now=self.now)
        self.assertIn("执行 Owner dsh/high", root_text)
        self.assertIn("**当前用量**：HAPI 7日 tokens 12,345 · 请求 7", text)
        self.assertIn("Claude 5h 12.5% / 7d 20%", text)
        self.assertIn("Codex 5h 0% / 7d 30%", text)
        self.assertIn("agy 5h 40% (max) / 7d N/A", text)
        self.assertIn("dsh / kimi / cursor：HAPI 无额度支持", text)
        self.assertNotIn("private-account", text)
        self.assertNotIn("99%", text)

    def test_codex_24h_quota_reports_unshown_windows_without_status(self):
        self.run_fixture(self.root, "owner", "s1", 2)
        accounts = self.quotas["machines"][0]["accounts"]
        buckets = accounts[1]["buckets"] = [
            {"window": "24h", "usedPercent": 42}, {"window": "weekly", "usedPercent": 10},
        ]
        self.save_snapshot()
        text = footer(self.store, self.root, self.read, now=self.now)
        self.assertIn("Codex 5h N/A / 7d 10%（reset 5h N/A / 7d N/A；窗口 24h 未展示）", text)

        buckets.extend([{"window": "24h", "usedPercent": 50}, {"window": None, "usedPercent": 20},
                        {"window": "private-window", "usedPercent": 30}])
        accounts.append({"agent": "codex", "status": "error", "buckets": []})
        self.save_snapshot()
        text = footer(self.store, self.root, self.read, now=self.now)
        self.assertIn("Codex 5h N/A / 7d 10%（reset 5h N/A / 7d N/A"
                      "；窗口 24h 未展示；窗口未知未展示；窗口缺省未展示；error）", text)
        self.assertNotIn("private-window", text)

    def test_claude_error_quota_keeps_buckets_and_status(self):
        self.run_fixture(self.root, "owner", "s1", 2)
        accounts = self.quotas["machines"][0]["accounts"]
        for account in accounts:
            account["status"] = "error"
        self.save_snapshot()
        text = footer(self.store, self.root, self.read, now=self.now)
        self.assertIn("Claude 5h 12.5% / 7d 20%（reset 5h N/A / 7d N/A；error）", text)
        for label in ("Codex", "agy"):
            self.assertIn(f"{label} 5h N/A / 7d N/A（reset 5h N/A / 7d N/A；error）", text)

    def test_reservation_frozen_before_post_and_retry_ignores_changed_stats(self):
        self.run_fixture(self.root, "owner", "s1", 2)
        reader = Mock(side_effect=self.read)
        sync = GithubSync(self.store, self.gh, reader)
        source = "Answer\n\n<!-- cocodb:v2 op=reply -->"
        reserved = sync.reserve_post("reply", self.root, "Answer")
        self.assertEqual(reserved["body"], source)
        reader.assert_not_called()
        original = self.gh.request

        def observe(method, path, body=None):
            if method == "POST":
                post = self.store.post("reply")
                self.assertEqual(post["state"], "sending")
                self.assertEqual(post["body"], body["body"])
            return original(method, path, body)

        self.gh.lost_response = True
        with patch.object(self.gh, "request", side_effect=observe):
            first = sync.sync_post("reply")
        self.assertEqual(first["state"], "posted")
        self.assertEqual(source_body(first["body"], "reply"), source)
        self.assertEqual(first["body"].count(USAGE_MARKER), 1)
        self.assertTrue(first["body"].endswith("<!-- cocodb:v2 op=reply -->"))
        self.assertIn("12,345", first["body"])
        sampled = reader.call_count
        self.summary["totals"]["totalTokens"] = 987654
        self.assertEqual(sync.post("reply", self.root, "Answer"), first)
        self.assertEqual(reader.call_count, sampled)
        self.assertEqual(sum(c[0] == "POST" for c in self.gh.calls), 1)
        with self.assertRaises(ValueError):
            sync.reserve_post("reply", self.root, "Different answer")
        with self.assertRaises(ValueError):
            sync.reserve_post("reply", self.root, "Answer", target=self.child)
        with self.assertRaises(ValueError):
            sync.reserve_post("other", self.root, "Answer\n" + USAGE_MARKER)

    def test_unavailable_summary_and_malformed_quota_do_not_block_reply(self):
        self.run_fixture(self.root, "owner", "s1", 2)
        self.save_snapshot({"accounts": [
            {"agent": "codex", "status": "ok", "buckets": [{"window": "5h", "usedPercent": 10},
                                                              {"window": "weekly", "usedPercent": "bad"}]}]})

        def unavailable(path):
            if "summary" in path:
                raise HubError("fixture usage forbidden", status=403)
            return {"machines": [{"machineId": "m1", "supported": True, "accounts": [
                {"agent": "codex", "status": "ok", "buckets": [{"window": "5h", "usedPercent": 10},
                                                                  {"window": "weekly", "usedPercent": "bad"}]}]}]}

        sync = GithubSync(self.store, self.gh, unavailable)
        post = sync.post("degraded", self.root, "Answer")
        self.assertEqual(post["state"], "posted")
        self.assertIn("HAPI 7日 tokens N/A · 请求 N/A", post["body"])
        self.assertIn("Codex 5h 10% / 7d N/A", post["body"])
        self.assertIn("**任务用量**", post["body"])

    def test_unrecognized_executor_labels_never_enter_footer(self):
        child = self.store.add_task("example/repo", 9, parent=self.root, kind="private-role")["id"]
        self.store.reserve_dispatch(child, "private", "Prompt", spawn={
            "machine": "m1", "directory": "/runs/private", "agent": "private-agent", "effort": "private-effort"})
        self.store.set_run("private", state="spawning")
        self.store.bind_session("private", "s9")
        text = footer(self.store, child, self.read, now=self.now)
        self.assertIn("执行 子任务 N/A", text)
        self.assertNotIn("private", text)

    def test_old_unconfirmed_body_is_never_reformatted(self):
        reader = Mock(side_effect=AssertionError("must not resample"))
        sync = GithubSync(self.store, self.gh, reader)
        old = sync.reserve_post("legacy", self.root, "Legacy answer")
        self.store.set_post("legacy", state="sending")
        self.gh.add_comment(1, old["body"], ident=42)
        recovered = sync.sync_post("legacy")
        self.assertEqual(recovered["state"], "posted")
        self.assertEqual(recovered["body"], old["body"])
        self.assertNotIn(USAGE_MARKER, recovered["body"])
        self.assertEqual(sync.reserve_post("legacy", self.root, "Legacy answer"), recovered)
        reader.assert_not_called()
        self.assertFalse(any(c[0] == "POST" for c in self.gh.calls))

    def test_worker_sessions_configured_base_and_urls(self):
        self.run_fixture(self.root, "owner", "s1", 2)
        self.run_fixture(self.child, "worker", "worker/space ?#>", 5)
        without_links = footer(self.store, self.root, self.read, now=self.now)
        for base in (self.link_base, " " + self.link_base + "/ ", self.link_base + "/hapi/",
                     "https://hapi.example/hapi/"):
            with self.subTest(base=base):
                os.environ["COCODB_HAPI_LINK_BASE"] = base
                text = footer(self.store, self.root, self.read, now=self.now)
                self.assertEqual(text.split("\n\n**Worker sessions**", 1)[0], without_links)
                self.assertIn(f"- {self.root} (Owner): <{base.strip().rstrip('/')}/sessions/s1>", text)
                self.assertIn(f"- {self.child} (host_ops): <{base.strip().rstrip('/')}/sessions/"
                              "worker%2Fspace%20%3F%23%3E>", text)
                self.assertEqual(text.count("**Worker sessions**"), 1)

    def test_worker_sessions_require_base_and_allow_explicit_disable(self):
        self.run_fixture(self.root, "owner", "s1", 2)
        for base, enabled in ((None, ""), ("", ""), ("  ", ""), (self.link_base, "0"),
                              (self.link_base, "0 "), (self.link_base, " 0"), (self.link_base, "\t0\n")):
            with self.subTest(base=base, enabled=enabled), patch.dict(os.environ):
                os.environ.pop("COCODB_HAPI_LINK_BASE", None)
                if base is not None:
                    os.environ["COCODB_HAPI_LINK_BASE"] = base
                os.environ["COCODB_HAPI_LINKS"] = enabled
                os.environ["COCODB_HAPI_URL"] = self.link_base + "/api"
                text = footer(self.store, self.root, self.read, now=self.now)
                self.assertNotIn("Worker sessions", text)
                self.assertNotIn(self.link_base, text)

    def test_worker_sessions_other_flag_values_leave_links_enabled(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        self.run_fixture(self.root, "owner", "s1", 2)
        for enabled in (None, "", " ", "1", "false", "no", "00"):
            with self.subTest(enabled=enabled), patch.dict(os.environ):
                os.environ.pop("COCODB_HAPI_LINKS", None)
                if enabled is not None:
                    os.environ["COCODB_HAPI_LINKS"] = enabled
                text = footer(self.store, self.root, now=self.now)
                self.assertIn(f"- {self.root} (Owner): <{self.link_base}/sessions/s1>", text)

    def test_worker_sessions_invalid_bases_warn_without_blocking_publication(self):
        self.run_fixture(self.root, "owner", "s1", 2)
        sync = GithubSync(self.store, self.gh, self.read)
        bases = ("hapi.example:3006", "http://", "/", "ftp://hapi.example:3006",
                 self.link_base + "/?page=1", self.link_base + "/#fragment",
                 self.link_base + "/?", self.link_base + "/#", self.link_base + "/<!--",
                 "http://hapi.\nexample:3006", self.link_base + "\n", self.link_base + "\r",
                 self.link_base + "\n\n" + USAGE_MARKER, "http://[broken", "http://user@hapi.example:3006",
                 "http://hapi. example:3006", "http://hapi.\texample:3006")
        for index, base in enumerate(bases):
            with self.subTest(base=base):
                os.environ["COCODB_HAPI_LINK_BASE"] = base
                op = f"invalid-base-{index}"
                with self.assertLogs("v2.usage", level="WARNING") as logs:
                    post = sync.post(op, self.root, "Answer")
                self.assertEqual(logs.output, [
                    "WARNING:v2.usage:invalid COCODB_HAPI_LINK_BASE; worker session links omitted"])
                self.assertEqual(post["state"], "posted")
                self.assertIn("Owner/子任务会话 1/0", post["body"])
                self.assertIn("HAPI 7日 tokens 12,345", post["body"])
                self.assertNotIn("Worker sessions", post["body"])
                self.assertEqual(post["body"].count(USAGE_MARKER), 1)
                self.assertEqual(source_body(post["body"], op), f"Answer\n\n<!-- cocodb:v2 op={op} -->")

    def test_worker_sessions_keep_terminal_runs_and_closed_issues(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        self.run_fixture(self.root, "owner", "s1", 2)
        self.run_fixture(self.child, "worker", "s2", 5)
        self.store.set_run("worker", state="closed")
        self.store.set_task(self.root, state="closed")
        self.store.set_task(self.child, state="closed")
        text = footer(self.store, self.child, now=self.now)
        self.assertIn(f"{self.link_base}/sessions/s1", text)
        self.assertIn(f"{self.link_base}/sessions/s2", text)

    def test_worker_sessions_no_empty_block_without_bound_sessions(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        self.store.reserve_dispatch(self.child, "pending", "Work", spawn={
            "machine": "m1", "directory": "/runs/pending"})
        alone = self.store.add_task("example/repo", 99)["id"]
        for task in (self.root, self.child, alone):
            with self.subTest(task=task):
                self.assertNotIn("Worker sessions", footer(self.store, task, now=self.now))
        self.run_fixture(alone, "solo", "solo-session", 1)
        self.assertIn(f"{self.link_base}/sessions/solo-session", footer(self.store, alone, now=self.now))

    def test_worker_sessions_root_then_children_in_admission_order(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        later = [self.store.add_task("example/repo", n, parent=self.root, kind="worktree_coder")["id"]
                 for n in (30, 10)]
        other = self.store.add_task("example/repo", 99)["id"]
        other_child = self.store.add_task("example/repo", 100, parent=other, kind="host_ops")["id"]
        # Dispatch order differs from Issue admission order.
        for task, rid, sid in ((later[1], "ten", "s10"), (other, "other", "s99"),
                               (other_child, "other-child", "s100"), (self.child, "two", "s2"),
                               (later[0], "thirty", "s30"), (self.root, "owner", "s1")):
            self.run_fixture(task, rid, sid, 1)
        self.run_fixture(self.root, "follow", "s1", 1, spawn=False)
        expected = [f"- {task} ({role}): <{self.link_base}/sessions/{sid}>" for task, role, sid in (
            (self.root, "Owner", "s1"), (self.child, "host_ops", "s2"),
            (later[0], "worktree_coder", "s30"), (later[1], "worktree_coder", "s10"))]
        for task in (self.root, self.child, later[1]):
            with self.subTest(task=task):
                text = footer(self.store, task, now=self.now)
                self.assertEqual([line for line in text.splitlines() if line.startswith("- ")], expected)

    def test_worker_sessions_preserve_issue_kind(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        child = self.store.add_task("example/repo", 3, parent=self.root, kind="new_kind")["id"]
        self.run_fixture(child, "new-kind", "s3", 1)
        text = footer(self.store, self.root, now=self.now)
        self.assertIn(f"- {child} (new_kind): <{self.link_base}/sessions/s3>", text)

    def test_worker_sessions_group_generations_in_first_seen_run_order(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        self.run_fixture(self.root, "owner-old", "s9", 2)
        self.run_fixture(self.child, "worker-old", "s8", 1)
        self.run_fixture(self.root, "owner-follow", "s9", 1, spawn=False)
        for task in (self.root, self.child):
            self.store.finish_close(task, stopped=True, at=self.now)
        self.run_fixture(self.child, "worker-new", "s2", 1)
        self.run_fixture(self.root, "owner-new", "s1", 1)
        self.store.finish_close(self.root, stopped=True, at=self.now)
        self.run_fixture(self.root, "owner-reused", "s9", 1)
        expected = [
            f"- {self.root} (Owner): <{self.link_base}/sessions/s9> · <{self.link_base}/sessions/s1>",
            f"- {self.child} (host_ops): <{self.link_base}/sessions/s8> · <{self.link_base}/sessions/s2>",
        ]
        for task in (self.root, self.child):
            with self.subTest(task=task):
                text = footer(self.store, task, now=self.now)
                self.assertEqual([line for line in text.splitlines() if line.startswith("- ")], expected)

    def test_worker_sessions_reused_across_issues_remain_under_each_issue(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        self.run_fixture(self.root, "owner", "shared", 2)
        self.store.finish_close(self.root, stopped=False, at=self.now)
        self.store.attach(self.child, "reuse", "shared", directory="/runs/reuse", machine_id="m1")
        self.run_fixture(self.child, "reuse-follow", "shared", 1, spawn=False)
        text = footer(self.store, self.child, now=self.now)
        self.assertEqual([line for line in text.splitlines() if line.startswith("- ")], [
            f"- {self.root} (Owner): <{self.link_base}/sessions/shared>",
            f"- {self.child} (host_ops): <{self.link_base}/sessions/shared>",
        ])

    def test_worker_sessions_survive_missing_usage_windows_idle_and_flavor(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        self.run_fixture(self.root, "owner", "s1", 2)
        # An attached session need not declare any agent flavor or be idle.
        self.store.attach(self.child, "manual", "s2", directory="/runs/manual", machine_id="m1")
        hub = FakeHub(Clock())
        for sid in ("s1", "s2"):
            hub.add_session(sid)["thinking"] = True
        reader = HapiClient(hub).usage_request
        # Use the real binding interval so native samples see busy sessions
        # without flavor metadata, while their usage stays incomplete.
        now = max(run["created_at"] for run in self.store.runs()) + 1000
        text = footer(self.store, self.root, reader, now=now)
        self.assertIn("完整会话覆盖 0/2", text)
        self.assertIn(f"{self.link_base}/sessions/s1", text)
        self.assertIn(f"{self.link_base}/sessions/s2", text)
        self.assertTrue(any(path == "/api/sessions/s2" for _, path, _ in hub.calls))
        # Independent of _scopes, even when usage windows exclude every run.
        for failure in (None, ValueError("usage unavailable")):
            with self.subTest(failure=failure), patch("v2.usage._scopes", return_value={}, side_effect=failure):
                text = footer(self.store, self.root, reader, now=now)
                self.assertIn(f"{self.link_base}/sessions/s1", text)
                self.assertIn(f"{self.link_base}/sessions/s2", text)

    def test_worker_sessions_failure_preserves_usage_and_publication(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        self.run_fixture(self.root, "owner", "s1", 2)
        sync = GithubSync(self.store, self.gh, self.read)
        # Usage gets its ledger snapshot; the subsequent link lookup fails at the store.
        tasks = self.store.tasks()
        with patch.object(self.store, "tasks", side_effect=[tasks, OSError("lookup failed")]):
            with self.assertLogs("v2.usage", level="WARNING") as logs:
                post = sync.post("degraded-links", self.root, "Answer")
        self.assertEqual(logs.output, ["WARNING:v2.usage:worker session links omitted: lookup failed"])
        self.assertEqual(post["state"], "posted")
        self.assertIn("Owner/子任务会话 1/0", post["body"])
        self.assertIn("**回复用量**", post["body"])
        self.assertIn("HAPI 7日 tokens 12,345", post["body"])
        self.assertNotIn("Worker sessions", post["body"])

    def test_worker_sessions_freeze_on_first_send_and_retry_without_duplication(self):
        os.environ["COCODB_HAPI_LINK_BASE"] = self.link_base
        self.run_fixture(self.root, "owner", "s1", 2)
        sync = GithubSync(self.store, self.gh, self.read)
        reserved = sync.reserve_post("linked-reply", self.root, "Answer")
        self.assertNotIn("Worker sessions", reserved["body"])
        # New sessions/configuration before the first send belong in its snapshot.
        self.run_fixture(self.child, "worker", "s2", 1)
        original = self.gh.request
        published = []
        def lose_response(method, path, body=None):
            if method == "POST":
                frozen = self.store.post("linked-reply")
                self.assertEqual(frozen["state"], "sending")
                self.assertEqual(frozen["body"], body["body"])
                published.append(body["body"])
                raise GhError("response lost; readback delayed")
            return original(method, path, body)
        with patch.object(self.gh, "request", side_effect=lose_response):
            first = sync.sync_post("linked-reply")
        self.assertEqual(first["state"], "sending")
        body = first["body"]
        self.assertEqual(published, [body])
        self.assertEqual(body.count("**Worker sessions**"), 1)
        self.assertEqual(body.count(USAGE_MARKER), 1)
        self.assertLess(body.index("**当前用量**"), body.index("**Worker sessions**"))
        self.assertIn(f"{self.link_base}/sessions/s2", body)
        self.assertEqual(source_body(body, "linked-reply"), reserved["body"])
        self.assertTrue(body.endswith("<!-- cocodb:v2 op=linked-reply -->"))
        self.gh.add_comment(1, body, ident=42)
        os.environ["COCODB_HAPI_LINK_BASE"] = "http://changed.invalid"
        os.environ["COCODB_HAPI_LINKS"] = "0"
        self.summary["totals"]["totalTokens"] = 987654
        later = self.store.add_task("example/repo", 3, parent=self.root, kind="host_ops")["id"]
        self.run_fixture(later, "later", "s3", 1)
        with patch("v2.github_sync.footer", side_effect=AssertionError("must not resample")):
            recovered = sync.sync_post("linked-reply")
            self.assertEqual(sync.post("linked-reply", self.root, "Answer"), recovered)
        self.assertEqual(recovered["state"], "posted")
        self.assertEqual(recovered["body"], body)
        self.assertNotIn("/sessions/s3", body)
        self.assertFalse(any(c[0] == "POST" for c in self.gh.calls))

    def test_native_optional_read_uses_rpc_budget_and_separate_failure_cache(self):
        transport = Mock()
        transport.request.side_effect = [HubError("forbidden", status=403), self.summary]
        client = HapiClient(transport)
        summary = "/api/usage/summary?range=7d"
        self.assertEqual(client.usage_request(summary), UsageFailure.AUTH)
        self.assertEqual(client.usage_request(summary), UsageFailure.AUTH)
        self.assertEqual(client.usage_request("/api/usage/quotas"), UsageFailure.UNSUPPORTED)
        self.assertEqual(transport.request.call_args_list, [
            call("GET", summary, timeout=USAGE_TIMEOUT, auth_retry=True),
        ])
        transport.request.side_effect = [self.summary]
        with patch("v2.hapi_client.USAGE_FAILURE_TTL", 0):
            self.assertEqual(client.usage_request(summary), self.summary)
        self.assertEqual(client.usage_request(summary), self.summary)
        self.assertEqual(transport.request.call_count, 2)
