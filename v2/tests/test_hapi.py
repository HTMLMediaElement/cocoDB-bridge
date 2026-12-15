import unittest
from unittest.mock import patch

from v2.hapi_client import HapiClient, Reconciler
from v2.tests.fakes import Clock, FakeHub


class HapiContractTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.fake = FakeHub(self.clock)
        self.fake.add_session()
        self.client = HapiClient(self.fake)
        self.reconciler = Reconciler(self.client, settle_ms=1000)
        self.run = {
            "session_id": "s1", "dispatch_local_id": "input",
            "attempted_at": self.clock(), "before": self.client.message_head("s1"),
            "state": "sending", "evidence": None, "stable_since": None,
        }
        self.client.send("s1", "input", "Work")

    def step(self):
        self.run.update(self.reconciler.observe(self.run, self.clock()))
        return self.run["state"]

    def test_queued_invoked_background_and_two_snapshots(self):
        self.assertEqual(self.step(), "queued")
        self.clock.advance(16_000)
        self.fake.sessions["s1"]["thinking"] = False
        self.assertEqual(self.step(), "queued")  # the 15s grace is not delivery
        self.fake.invoke("s1", "input")
        self.assertEqual(self.step(), "invoked")
        self.fake.end("s1", background=1)
        self.assertEqual(self.step(), "invoked")
        self.fake.sessions["s1"]["backgroundTaskCount"] = 0
        self.assertEqual(self.step(), "invoked")
        self.assertEqual(self.step(), "invoked")  # not separated in time
        self.clock.advance(1000)
        self.assertEqual(self.step(), "settled")
        self.assertEqual(self.run["evidence"]["turn"]["endReason"], "idle")
        self.assertEqual(len(self.run["evidence"]["outputs"]), 1)

    def test_indeterminate_is_visible_not_replayed(self):
        self.fake.states["s1"].update(queuedLocalIds=[], indeterminateLocalIds=["input"])
        self.assertEqual(self.step(), "needs-human")
        self.assertIn("indeterminate", self.run["detail"])
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.fake.calls), 1)

    def test_shared_codex_dequeue_then_native_consumption_ack(self):
        session = self.fake.sessions["s1"]
        session["metadata"].update(flavor="codex", capabilities={"concurrentClients": True})
        session["thinking"] = True
        self.fake.states["s1"].update(queuedLocalIds=[], indeterminateLocalIds=["input"])
        # Native SharedCodexQueue reports unknown on dequeue before userMessage projection.
        self.assertEqual(self.step(), "sending")
        self.clock.advance(1300)
        self.fake.states["s1"].update(queuedLocalIds=["input"], indeterminateLocalIds=[])
        self.fake.invoke("s1", "input")
        self.assertEqual(self.step(), "invoked")
        self.fake.end("s1")
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "settled")
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.fake.calls), 1)

    def test_shared_codex_indeterminate_grace_is_bounded(self):
        session = self.fake.sessions["s1"]
        session["metadata"].update(flavor="codex", capabilities={"concurrentClients": True})
        session["thinking"] = True
        self.fake.states["s1"].update(queuedLocalIds=[], indeterminateLocalIds=["input"])
        self.assertEqual(self.step(), "sending")
        self.clock.advance(15_000)
        self.assertEqual(self.step(), "needs-human")
        session["active"] = False
        self.run["attempted_at"] = self.clock()
        self.assertEqual(self.step(), "needs-human")
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.fake.calls), 1)

    def test_hub_restart_window_and_readback_after_deadline(self):
        self.fake.invoke("s1", "input")
        self.fake.end("s1", reason="hub_restart", reply=None, active=False)
        self.assertEqual(self.step(), "recovering")
        self.clock.advance(599_999)
        self.assertEqual(self.step(), "recovering")
        self.clock.advance(1)
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "needs-human")

    def test_hub_restart_completed_without_new_edge(self):
        self.fake.invoke("s1", "input")
        self.fake.end("s1", reason="hub_restart")
        self.assertEqual(self.step(), "recovering")
        self.clock.advance(600_000)
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "settled")

    def test_expired_is_not_a_stop(self):
        self.fake.invoke("s1", "input")
        self.fake.end("s1", reason="expired", active=False)
        self.assertEqual(self.step(), "recovering")
        self.clock.advance(599_999)
        self.assertEqual(self.step(), "recovering")
        self.fake.sessions["s1"].update(active=True, thinking=True)
        self.fake.turns["s1"][-1].update(end=None, endReason=None)
        self.assertEqual(self.step(), "invoked")
        self.fake.end("s1")
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "settled")

    def test_inactive_expired_recovery_has_a_rest_deadline(self):
        self.fake.invoke("s1", "input")
        # A partial reply does not confirm completion of an expired inactive turn.
        self.fake.end("s1", reason="expired", active=False)
        self.clock.advance(599_999)
        self.assertEqual(self.step(), "recovering")
        self.clock.advance(1)
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "needs-human")
        self.assertIn("expired", self.run["detail"])

    def test_reopened_expired_turn_without_confirmed_output_reaches_deadline(self):
        self.fake.invoke("s1", "input")
        self.fake.end("s1", reason="expired", active=False, reply=None)
        self.assertEqual(self.step(), "recovering")
        self.clock.advance(599_999)
        # The session reconnects but REST still has only the expired turn.
        self.fake.sessions["s1"]["active"] = True
        self.assertEqual(self.step(), "recovering")
        self.clock.advance(1)
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "needs-human")

    def test_batch_or_synthetic_invoked_without_result_cannot_settle(self):
        self.fake.invoke("s1", "input")
        self.fake.end("s1", reason="session_end", active=False, reply=None)
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "needs-human")
        self.assertIn("output", self.run["detail"])

    def test_competing_user_input_is_ambiguous(self):
        self.fake.invoke("s1", "input")
        self.fake.add_message("s1", "user", "Someone else", local_id="other", invoked=self.clock())
        self.fake.end("s1")
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "needs-human")

    def test_inactive_queued_after_grace(self):
        self.fake.sessions["s1"].update(active=False, thinking=False)
        self.assertEqual(self.step(), "queued")
        self.clock.advance(15_000)
        self.assertEqual(self.step(), "needs-human")

    def test_archive_conflict_requires_archived_readback(self):
        self.fake.archive_mode = "inactive"
        self.fake.sessions["s1"]["active"] = False
        self.assertFalse(self.client.archive("s1"))
        self.fake.archive_mode = "already"
        self.assertTrue(self.client.archive("s1"))

    def test_sse_payload_is_only_a_wake(self):
        self.fake.events = ["data: {\"type\":\"session-updated\",\"thinking\":false}\n", "\n",
                            "data: {\"resume\":\"gap\"}\n", "\n"]
        self.assertEqual(list(self.client.wakes()), [None, None])
        self.assertEqual(self.fake.calls[-1], ("SSE", "/api/events?all=true", None))

    def test_open_native_wait_is_not_a_completed_turn(self):
        self.fake.invoke("s1", "input")
        self.fake.end("s1")
        self.fake.waits["s1"] = [{"start": self.clock(), "end": None, "kind": "input", "tool": "question"}]
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "invoked")
        self.assertIn("wait", self.run["detail"])

    def test_idle_ended_turn_implicitly_closes_stale_wait(self):
        self.fake.invoke("s1", "input")
        wait = {"start": self.clock(), "end": None, "kind": "input", "tool": "request_user_input"}
        self.fake.waits["s1"] = [wait]
        self.fake.end("s1")
        request = {"tool": "request_user_input", "arguments": {"isBlocking": False},
                   "createdAt": wait["start"]}
        self.fake.sessions["s1"]["agentState"] = {"requests": {"old-async": request}, "completedRequests": {}}
        self.assertLess(wait["start"], self.fake.turns["s1"][-1]["end"])
        for active in (True, False):
            with self.subTest(active=active):
                self.fake.sessions["s1"]["active"] = active
                self.run.update(evidence=None, stable_since=None)
                self.assertEqual(self.step(), "invoked")
                self.assertEqual(self.run["detail"], "first stopped-turn snapshot")
                self.clock.advance(1000)
                self.assertEqual(self.step(), "settled")
                self.assertEqual(len(self.run["evidence"]["outputs"]), 1)
                self.assertEqual(self.run["evidence"]["waits"], [wait])
                self.assertIsNone(wait["end"])
                self.assertEqual(self.fake.sessions["s1"]["agentState"]["requests"], {"old-async": request})
                self.assertEqual(self.run["evidence"]["session"]["pendingRequestIds"], [])

    def test_pending_native_request_blocks_idle_turn_even_with_stale_or_closed_wait(self):
        self.fake.invoke("s1", "input")
        self.fake.waits["s1"] = [{"start": self.clock(), "end": None,
                                   "kind": "input", "tool": "request_user_input"}]
        self.fake.end("s1")
        turn_end = self.fake.turns["s1"][-1]["end"]
        for request in (
                {"tool": "request_user_input", "arguments": {"isBlocking": True}, "createdAt": turn_end - 1},
                {"tool": "request_user_input", "arguments": {}, "createdAt": turn_end - 1},
                {"tool": "Bash", "arguments": {"isBlocking": False}, "createdAt": turn_end - 1},
                {"tool": "request_user_input", "arguments": {"isBlocking": False}},
                {"tool": "request_user_input", "arguments": {"isBlocking": False}, "createdAt": None},
                {"tool": "request_user_input", "arguments": {"isBlocking": False}, "createdAt": turn_end},
                {"tool": "request_user_input", "arguments": {"isBlocking": False}, "createdAt": turn_end + 1}):
            for active in (True, False):
                for wait_end in (None, self.clock()):
                    with self.subTest(request=request, active=active, wait_end=wait_end):
                        self.fake.sessions["s1"].update(active=active, agentState={"requests": {"pending": request}})
                        self.fake.waits["s1"][0]["end"] = wait_end
                        self.assertEqual(self.step(), "invoked")
                        self.clock.advance(1000)
                        self.assertEqual(self.step(), "invoked")
                        self.assertIn("request is still pending", self.run["detail"])
                        self.assertIsNone(self.run["stable_since"])
        self.fake.sessions["s1"]["agentState"] = {"requests": {}, "completedRequests": {
            "pending": {"tool": "Bash", "arguments": {}, "status": "approved"}}}
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "settled")

    def test_pending_request_appearing_during_readback_blocks_settlement(self):
        self.fake.invoke("s1", "input")
        self.fake.waits["s1"] = [{"start": self.clock(), "end": None,
                                   "kind": "input", "tool": "request_user_input"}]
        self.fake.end("s1")
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        messages_after = self.client.messages_after

        def pending_during_readback(*args, **kwargs):
            self.fake.sessions["s1"]["agentState"] = {"requests": {
                "new": {"tool": "request_user_input", "arguments": {"isBlocking": False},
                        "createdAt": self.clock()}}}
            return messages_after(*args, **kwargs)

        with patch.object(self.client, "messages_after", side_effect=pending_during_readback):
            self.assertEqual(self.step(), "invoked")
        self.assertEqual(self.run["detail"], "session changed during message readback")

    def test_unfinished_turn_with_open_wait_remains_invoked(self):
        self.fake.invoke("s1", "input")
        self.fake.waits["s1"] = [{"start": self.clock(), "end": None,
                                   "kind": "input", "tool": "request_user_input"}]
        # Even inactive/non-thinking session facts cannot close an unfinished turn.
        self.fake.sessions["s1"].update(active=False, thinking=False)
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "invoked")
        self.assertIn("still active", self.run["detail"])
        self.assertIsNone(self.run["stable_since"])

    def test_stale_wait_escape_requires_all_idle_end_conditions(self):
        self.fake.invoke("s1", "input")
        wait = {"start": self.clock(), "end": None, "kind": "input", "tool": "request_user_input"}
        self.fake.waits["s1"] = [wait]
        self.fake.end("s1", active=False)
        session = self.fake.sessions["s1"]
        turn = self.fake.turns["s1"][-1]
        for change in (
                {"reason": "hub_restart"}, {"reason": "expired"},
                {"reason": "session_end"}, {"reason": None},
                {"thinking": True}, {"thinking": None}, {"background": 1},
                {"wait_start": turn["end"]}, {"wait_start": turn["end"] + 1}):
            with self.subTest(**change):
                turn["endReason"] = change.get("reason", "idle")
                session.update(active=change.get("active", False), thinking=change.get("thinking", False),
                               backgroundTaskCount=change.get("background", 0))
                wait["start"] = change.get("wait_start", turn["start"])
                self.assertEqual(self.step(), "invoked")
                self.clock.advance(1000)
                self.assertEqual(self.step(), "invoked")
                self.assertIsNone(self.run["stable_since"])

    def test_history_epoch_reset_is_ambiguous(self):
        self.fake.invoke("s1", "input")
        self.fake.end("s1")
        self.fake.epochs["s1"] += 1
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "needs-human")
        self.assertIn("epoch", self.run["detail"])

    def test_synthetic_invoked_at_session_end_is_ambiguous_even_with_output(self):
        invoked = self.fake.invoke("s1", "input")
        self.fake.end("s1", reason="session_end", active=False)
        end = self.fake.turns["s1"][-1]["end"]
        self.fake.states["s1"]["invokedLocalMessages"][0]["invokedAt"] = end
        self.fake.messages["s1"][0]["invokedAt"] = end
        self.fake.messages["s1"][-1]["createdAt"] = end + 1
        self.assertGreater(end, invoked)
        self.assertEqual(self.step(), "invoked")
        self.clock.advance(1000)
        self.assertEqual(self.step(), "needs-human")
        self.assertIn("sweep", self.run["detail"])

    def test_invoked_receipt_cannot_revert_to_a_queued_input(self):
        self.fake.invoke("s1", "input")
        self.assertEqual(self.step(), "invoked")
        self.fake.states["s1"].update(queuedLocalIds=["input"], invokedLocalMessages=[])
        self.assertEqual(self.step(), "needs-human")
