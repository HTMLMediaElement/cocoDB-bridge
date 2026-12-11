"""Quota collection uses fake transports; footer reads never probe a runner."""
from concurrent.futures import ThreadPoolExecutor
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from v2.cli import main
from v2.hapi_client import HapiClient, HubError, USAGE_TIMEOUT, UsageFailure
from v2.quota import MIN_INTERVAL, refresh_quotas, snapshot_key
from v2.store import Store
from v2.tests.fakes import Clock
from v2.usage import footer


class QuotaTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "ledger.sqlite"
        self.clock = Clock()
        self.entry = {"fetchedAt": self.clock(), "accounts": [
            {"agent": "claude", "status": "custom_provider", "buckets": []},
            {"agent": "codex", "status": "ok", "buckets": [{"window": "5h", "usedPercent": 17}]},
            {"agent": "agy", "status": "unauthenticated", "buckets": []},
            {"agent": "dsh", "status": "ok", "buckets": [{"window": "5h", "usedPercent": 99}]},
        ]}
        self.transport = Mock()
        self.transport.request.return_value = self.entry

    def collect(self, store, **kwargs):
        return refresh_quotas(store, self.transport, "m1", clock=self.clock, notice=lambda _: None, **kwargs)

    def test_cli_warns_before_probe_and_persists_snapshot_without_controller(self):
        output, notices = io.StringIO(), io.StringIO()

        def probe(*args, **kwargs):
            self.assertIn("claude+codex+agy", notices.getvalue())
            self.assertIn("OAuth", notices.getvalue())
            self.assertIn("600", notices.getvalue())
            return self.entry

        self.transport.request.side_effect = probe
        with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": "fixture"}), \
                patch("v2.cli.HttpTransport", return_value=self.transport), \
                patch("v2.cli.Gh") as gh, patch("v2.cli.Controller") as controller, \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(notices):
            self.assertEqual(main(["--db", str(self.db), "--hub", "http://fake.invalid", "usage-refresh", "m1"]), 0)
        self.assertEqual(json.loads(output.getvalue())["backends"], ["claude", "codex", "agy"])
        self.transport.request.assert_called_once_with("GET", "/api/machines/m1/agent-quotas",
                                                       timeout=USAGE_TIMEOUT, auth_retry=True)
        gh.assert_not_called()
        controller.assert_not_called()
        with Store(self.db) as store:
            self.assertEqual(store.get_kv(snapshot_key("m1"))["entry"], self.entry)

    def test_interval_survives_restart_and_explicit_override(self):
        with Store(self.db) as store:
            self.collect(store)
        self.clock.advance(60_000)
        with Store(self.db) as store:
            with self.assertRaisesRegex(ValueError, "540 秒"):
                self.collect(store)
            self.collect(store, min_interval=60)
        self.assertEqual(self.transport.request.call_count, 2)
        self.clock.advance(MIN_INTERVAL * 1000)
        with Store(self.db) as store:
            self.collect(store)
        self.assertEqual(self.transport.request.call_count, 3)

    def test_failure_keeps_old_snapshot_and_attempt_cooldown(self):
        with Store(self.db) as store:
            self.collect(store)
        self.clock.advance(MIN_INTERVAL * 1000)
        self.transport.request.side_effect = HubError("private error", status=504)
        with Store(self.db) as store:
            with self.assertRaisesRegex(HubError, "timeout"):
                self.collect(store)
        with Store(self.db) as store:
            snapshot = store.get_kv(snapshot_key("m1"))
            self.assertEqual(snapshot["entry"], self.entry)
            self.assertEqual(snapshot["failure"], "timeout")
            self.assertNotIn("private", json.dumps(snapshot))
            with self.assertRaisesRegex(ValueError, "最小间隔"):
                self.collect(store)
        self.assertEqual(self.transport.request.call_count, 2)

    def test_first_failure_or_malformed_response_is_not_a_collected_snapshot(self):
        for response in ({}, {"accounts": None}):
            with self.subTest(response=response), Store(self.db) as store:
                self.transport.request.side_effect = None
                self.transport.request.return_value = response
                with self.assertRaisesRegex(HubError, "unsupported"):
                    self.collect(store)
                self.assertNotIn("entry", store.get_kv(snapshot_key("m1")))
                self.clock.advance(MIN_INTERVAL * 1000)

    def test_concurrent_refresh_calls_reserve_before_network(self):
        with Store(self.db):
            pass
        started, release = threading.Event(), threading.Event()

        def probe(*args, **kwargs):
            started.set()
            self.assertTrue(release.wait(3))
            return self.entry

        def collect():
            with Store(self.db) as store:
                return self.collect(store)

        self.transport.request.side_effect = probe
        with ThreadPoolExecutor(max_workers=2) as pool:
            pending = pool.submit(collect)
            try:
                self.assertTrue(started.wait(2))
                self.clock.advance(2000)
                with Store(self.db) as store, self.assertRaisesRegex(ValueError, "占用限制"):
                    self.collect(store, min_interval=1)
            finally:
                release.set()
            pending.result(timeout=3)
        self.assertEqual(self.transport.request.call_count, 1)

    def test_probe_has_one_encoded_machine_endpoint_and_no_global_fallback(self):
        self.transport.request.side_effect = HubError("not supported", status=404)
        with Store(self.db) as store, self.assertRaises(HubError):
            refresh_quotas(store, self.transport, "a/b?refresh=true", clock=self.clock, notice=lambda _: None)
        self.assertEqual(self.transport.request.call_count, 1)
        self.assertEqual(self.transport.request.call_args.args,
                         ("GET", "/api/machines/a%2Fb%3Frefresh%3Dtrue/agent-quotas"))

    def test_invalid_intervals_never_probe(self):
        with Store(self.db) as store:
            for interval in (0, -1, float("nan"), float("inf")):
                with self.subTest(interval=interval), self.assertRaises(ValueError):
                    self.collect(store, min_interval=interval)
        self.transport.request.assert_not_called()

    def test_generic_reader_rejects_quota_endpoints_even_with_refresh(self):
        for path in ("/api/machines/m1/agent-quotas", "/api/machines/m1/agent-quotas?refresh=true",
                     "/api/usage/quotas", "/api/usage/quotas/?refresh=1"):
            client = HapiClient(self.transport)  # cold client each time
            self.assertEqual(client.usage_request(path), UsageFailure.UNSUPPORTED)
        self.transport.request.assert_not_called()

    def test_cold_concurrent_footers_read_snapshot_without_quota_wire(self):
        with Store(self.db) as store:
            root = store.add_task("example/repo", 1)["id"]
            store.attach(root, "owner", "s1", machine_id="m1", directory="/runs/one")
            self.collect(store)
        self.transport.reset_mock()

        def sample(_):
            transport = Mock()
            transport.request.return_value = {"totals": {}, "updatedAt": self.clock()}
            client = HapiClient(transport)
            with Store(self.db) as store:
                text = footer(store, root, client.usage_request, now=self.clock())
            return text, transport.request.call_args_list

        with ThreadPoolExecutor(max_workers=4) as pool:
            samples = list(pool.map(sample, range(8)))
        for text, wire in samples:
            self.assertIn("Claude 5h N/A / 7d N/A", text)
            self.assertIn("custom_provider", text)
            self.assertIn("Codex 5h 17% / 7d N/A", text)
            self.assertIn("unauthenticated", text)
            self.assertIn("dsh / kimi / cursor：HAPI 无额度支持", text)
            self.assertNotIn("99%", text)
            self.assertFalse(any("quotas" in call.args[1] for call in wire))
        self.transport.request.assert_not_called()

    def test_missing_stale_and_offline_snapshots(self):
        with Store(self.db) as store:
            root = store.add_task("example/repo", 1)["id"]
            store.attach(root, "owner", "s1", machine_id="m1", directory="/runs/one")
            text = footer(store, root, now=self.clock())
            for label in ("Claude", "Codex", "agy"):
                self.assertIn(f"{label} 未采集（运行 usage-refresh 采集）", text)
            self.collect(store)
            self.clock.advance(12 * 60_000)
            text = footer(store, root, now=self.clock())
            self.assertIn("过期（12 分钟前）", text)
            self.assertIn("Codex 5h 17%", text)
            self.assertNotIn("未采集", text)
