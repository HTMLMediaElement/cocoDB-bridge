"""Owner provider failures, bounded replay and model switching; entirely offline."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from v2.controller import Controller
from v2.github_sync import GithubSync
from v2.hapi_client import HapiClient, HubError
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub

PRIMARY = '["amdai-deepseek-v4.1-flash","DeepSeek-V4.1-Flash"]'
BACKUP = '["deepseek-official","deepseek-flash"]'


class OwnerFailoverTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.clock = Clock()
        self.store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.hub, self.gh = FakeHub(self.clock), FakeGh()
        self.github = GithubSync(self.store, self.gh)
        self.core = self.controller()
        self.root = self.core.add_task("example/repo", 1, title="Root")["id"]
        self.gh.add_issue(1, "Root")
        self.core.dispatch(self.root, "owner", "User request", spawn={
            "machine": "m1", "directory": "/runs/owner", "agent": "dsh", "model": PRIMARY})
        self.core.tick()

    def controller(self):
        return Controller(self.store, HapiClient(self.hub), self.github, clock=self.clock,
                          owner_backup_model=BACKUP, project_roots_strict=False)

    def fail(self, code="connection_error", status=None, *, tool=False):
        run = self.store.run("owner")
        self.hub.invoke("s1", run["dispatch_local_id"])
        if tool:
            self.hub.add_message("s1", "agent", "", content={"type": "codex", "data": {
                "type": "tool-call", "callId": "side-effect", "name": "exec"}})
        self.hub.end("s1", reply=None)
        failure = {"code": code} if code is not None else {}
        if status is not None:
            failure["status"] = status
        self.hub.add_message("s1", "agent", "", content={"type": "codex", "data": {
            "type": "error", "message": "Provider error (fixture)", "error": failure}})
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        return self.store.run("owner")

    def sends(self):
        return [c for c in self.hub.calls if c[0] == "POST" and c[1].endswith("/messages")]

    def test_five_retries_then_sticky_official_backup_and_terminal_backup_failure(self):
        ids = [self.sends()[0][2]["localId"]]
        for attempt in range(1, 6):
            run = self.fail()
            self.assertEqual(run["state"], "pending")
            self.assertEqual(self.hub.sessions["s1"]["model"], PRIMARY)
            self.core = self.controller()  # counters survive controller restart
            self.core.tick()
            ids.append(self.sends()[-1][2]["localId"])
            self.assertEqual(len(self.sends()), attempt + 1)
        run = self.fail()
        self.assertEqual(run["state"], "pending")
        self.assertEqual(self.hub.sessions["s1"]["model"], BACKUP)
        self.core.tick()
        ids.append(self.sends()[-1][2]["localId"])
        self.assertEqual(len(set(ids)), 7)
        self.assertEqual(len(self.store.get_kv("owner-retry:owner")["failures"]), 6)
        self.assertEqual(len([c for c in self.hub.calls if c[1].endswith("/spawn")]), 1)
        self.assertEqual(self.hub.sessions["s1"]["model"], BACKUP)
        final_id = self.store.run("owner")["dispatch_local_id"]
        self.assertEqual(self.fail()["state"], "needs-human")
        self.assertEqual(self.store.run("owner")["dispatch_local_id"], final_id)
        self.assertEqual(self.store.get_kv("owner-retry:owner")["retries"], 6)
        self.core.tick()
        self.assertEqual(len(self.sends()), 7)
        posts = self.store.posts()
        self.assertEqual(len(posts), 7)  # five retries, circuit, backup failure
        self.assertTrue(all(p["op"].startswith("sys-owner-") for p in posts))
        self.assertTrue(all("当前用量" not in p["body"] for p in posts))
        self.assertTrue(all(p["state"] == "posted" for p in posts))

    def test_refusal_unknown_and_prior_tool_activity_are_never_replayed(self):
        for code, status, tool in [("policy_refusal", 503, False), ("permission_denied", None, False),
                                   ("guard_denied", None, False), ("authentication_error", 401, False),
                                   ("unknown", 503, False), (None, None, False),
                                   ("connection_error", None, True), ("connection_error", 403, False)]:
            with self.subTest(code=code, tool=tool):
                # Each case gets a separate deterministic fixture.
                if self.store.run("owner")["state"] == "needs-human":
                    self.tearDown_fixture()
                    self.setUp()
                self.assertEqual(self.fail(code, status, tool=tool)["state"], "needs-human")
                self.core.tick()
                self.assertEqual(len(self.sends()), 1)
                self.assertFalse(any(c[1].endswith("/model") for c in self.hub.calls))

    def tearDown_fixture(self):
        self.store.close()
        self.tmp.cleanup()

    def test_known_provider_status_can_retry_without_prose_classification(self):
        self.assertEqual(self.fail(None, 503)["state"], "pending")
        self.core.tick()
        self.assertEqual(len(self.sends()), 2)

    def test_default_empty_backup_stops_after_five_retries(self):
        self.core = Controller(self.store, HapiClient(self.hub), self.github,
                               clock=self.clock, project_roots_strict=False)
        self.assertEqual(self.core.owner_backup_model, "")
        for _ in range(5):
            self.assertEqual(self.fail(None, 429)["state"], "pending")
            self.core.tick()
        self.assertEqual(self.fail(None, 503)["state"], "needs-human")
        self.core.tick()
        self.assertEqual(len(self.sends()), 6)
        self.assertFalse(any(c[1].endswith("/model") for c in self.hub.calls))
        self.assertIn("未配置备用模型", self.store.post("sys-owner-stop-owner")["body"])

    def test_configured_backup_model_and_other_5xx_status(self):
        backup = '["alternate-provider","alternate-model"]'
        self.core.owner_backup_model = backup
        for _ in range(5):
            self.assertEqual(self.fail(None, 501)["state"], "pending")
            self.core.tick()
        self.assertEqual(self.fail(None, 599)["state"], "pending")
        self.assertEqual(self.hub.sessions["s1"]["model"], backup)
        self.core.tick()
        self.assertEqual(len(self.sends()), 7)
        self.assertIn("备用模型", self.store.post("sys-owner-owner-backup")["body"])

    def test_lost_send_ack_does_not_retry_or_switch_provider(self):
        self.core.tick()
        self.core.tick()
        self.assertEqual(len(self.sends()), 1)
        self.assertIsNone(self.store.get_kv("owner-retry:owner"))

    def test_interrupted_retry_reservation_uses_same_counter_and_local_id(self):
        original = self.store.set_run
        def interrupted(rid, **fields):
            if fields.get("dispatch_local_id"):
                raise SystemExit("restart before reset")
            return original(rid, **fields)
        with patch.object(self.store, "set_run", side_effect=interrupted):
            with self.assertRaises(SystemExit):
                self.fail()
        plan = self.store.get_kv("owner-retry:owner")
        self.core = self.controller()
        self.core.tick()
        self.assertEqual(self.store.run("owner")["dispatch_local_id"], plan["next_local_id"])
        self.core.tick()
        self.assertEqual(len(self.sends()), 2)
        self.assertEqual(len(self.store.posts()), 1)
        self.assertEqual(self.store.get_kv("owner-retry:owner")["retries"], 1)

    def test_model_switch_rejection_stops_without_sending_backup(self):
        for _ in range(5):
            self.fail()
            self.core.tick()
        with patch.object(self.core.hapi, "set_model", side_effect=HubError("denied", status=403)):
            self.assertEqual(self.fail()["state"], "needs-human")
        self.core.tick()
        self.assertEqual(len(self.sends()), 6)

    def test_successful_turn_does_not_schedule_replay(self):
        run = self.store.run("owner")
        self.hub.invoke("s1", run["dispatch_local_id"])
        self.hub.end("s1", reply="Done")
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        self.assertEqual(self.store.run("owner")["state"], "settled")
        self.assertEqual(len(self.sends()), 1)

    def test_child_runs_and_other_models_do_not_enter_owner_failover(self):
        child = self.core.add_task("example/repo", 2, parent=self.root, kind="host_ops")
        self.assertFalse(self.core._retry_owner({"id": "child"}, child, {}))
        self.hub.sessions["s1"]["model"] = "different-model"
        self.assertEqual(self.fail()["state"], "needs-human")
        self.assertEqual(len(self.sends()), 1)

    def test_lost_model_configuration_ack_uses_readback_without_second_switch(self):
        for _ in range(5):
            self.fail()
            self.core.tick()
        def lost(sid, model):
            self.hub.sessions[sid]["model"] = model
            raise HubError("configuration ACK lost")
        with patch.object(self.core.hapi, "set_model", side_effect=lost) as switch:
            self.assertEqual(self.fail()["state"], "pending")
            switch.assert_called_once()
        self.core.tick()
        self.assertEqual(len(self.sends()), 7)
        self.assertEqual(self.hub.sessions["s1"]["model"], BACKUP)

    def test_real_dsh_prose_only_error_is_fail_closed(self):
        run = self.store.run("owner")
        self.hub.invoke("s1", run["dispatch_local_id"])
        self.hub.end("s1", reply=None)
        self.hub.add_message("s1", "agent", "", content={"type": "codex", "data": {
            "type": "error", "message": "connection timeout HTTP 503 (prose only)"}})
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        self.assertEqual(self.store.run("owner")["state"], "needs-human")
        self.core.tick()
        self.assertEqual(len(self.sends()), 1)
        self.assertIsNone(self.store.get_kv("owner-retry:owner"))
