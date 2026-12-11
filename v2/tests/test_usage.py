"""Usage is display-only and freezes with the first outbound side effect."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch, call

from v2.github_sync import GithubSync
from v2.hapi_client import HapiClient, HubError, USAGE_TIMEOUT, UsageFailure
from v2.store import Store
from v2.quota import snapshot_key
from v2.tests.fakes import Clock, FakeGh
from v2.usage import USAGE_MARKER, footer, source_body


class UsageTests(unittest.TestCase):
    def setUp(self):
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
