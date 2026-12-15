"""Native readback across tick, process, activity and message boundaries."""
import json
import unittest
from unittest.mock import patch

from v2.advisor.routing import native_answer
from v2.controller import Controller
from v2.hapi_client import HapiClient, Reconciler
from v2.store import Store
from v2.tests.fakes import Clock, FakeHub


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.hub = FakeHub(self.clock)
        self.session = self.hub.add_session()
        self.store = Store(":memory:")
        self.addCleanup(self.store.close)
        self.task = self.store.add_task("example/repo", 1)["id"]
        self.store.reserve_dispatch(self.task, "test", "Work", spawn={
            "agent": "codex", "machine": "m1", "directory": "/runs/one"}, at=self.clock())
        self.store.begin_spawn("test", at=self.clock())
        self.store.bind_session("test", "s1")
        self.local = self.run_row()["dispatch_local_id"]

    def run_row(self):
        return self.store.run("test")

    def end(self, rows, *, competing=False, active=True):
        client = HapiClient(self.hub)
        self.hub.add_message("s1", "user", "Earlier input", local_id="past", invoked=self.clock())
        self.hub.add_message("s1", "agent", "Earlier output")
        self.store.set_run("test", state="sending", attempted_at=self.clock(), before=client.message_head("s1"))
        client.send("s1", self.local, "Work")
        self.hub.invoke("s1", self.local)
        for n in range(rows - 2):
            if competing and n == 2000:
                self.hub.add_message("s1", "user", "Update", local_id="ping-peer-1", invoked=self.clock())
            else:
                self.hub.add_message("s1", "agent", f"Progress {n}")
        self.hub.end("s1", active=active, reply="Final answer")

    def observe(self):
        # Create a fresh reader, resuming solely from the SQLite JSON at every tick.
        calls = len(self.hub.calls)
        update = Reconciler(HapiClient(self.hub)).observe(self.run_row(), self.clock())
        self.assertLessEqual(sum("afterAt=" in path for _, path, _ in self.hub.calls[calls:]), 10)
        self.store.set_run("test", **update)
        self.clock.advance(1100)
        return self.run_row()["state"]

    def test_exact_budget_includes_last_answer_without_old_input(self):
        self.end(2000)
        self.assertEqual(self.observe(), "invoked")
        self.assertEqual(self.observe(), "settled")
        evidence = self.run_row()["evidence"]
        self.assertEqual(len(evidence["message_ids"]), 2000)
        self.assertEqual(native_answer(evidence).conclusion, "Final answer")

    def test_one_more_row_preserves_two_complete_nonoverlapping_snapshots(self):
        self.end(2001, active=False)
        self.assertEqual(self.observe(), "invoked")
        self.assertIsNone(self.run_row()["stable_since"])
        self.assertEqual(self.run_row()["evidence"]["scan"]["message_count"], 2000)
        self.assertEqual(self.observe(), "invoked")
        self.assertIsNotNone(self.run_row()["stable_since"])
        self.assertEqual(self.observe(), "invoked")
        self.assertEqual(self.observe(), "settled")
        evidence = self.run_row()["evidence"]
        self.assertEqual(evidence["message_count"], 2001)
        self.assertEqual(evidence["message_ids"], [])  # no billing on partial refs
        self.assertLess(len(json.dumps(evidence)), 4096)
        self.assertEqual(native_answer(evidence).conclusion, "Final answer")
        self.assertEqual(sum("afterAt=" in path for _, path, _ in self.hub.calls), 22)

    def test_explicit_recovery_resumes_across_ticks_without_replay(self):
        self.end(4199)
        self.hub.states["s1"].update(indeterminateLocalIds=[self.local], invokedLocalMessages=[])
        self.assertEqual(self.observe(), "needs-human")
        self.assertEqual(self.run_row()["evidence"]["block_reason"], "indeterminate")
        core = Controller(self.store, HapiClient(self.hub), clock=self.clock)
        self.assertEqual(core.reconcile_run("test")["state"], "invoked")
        for _ in range(5):
            self.clock.advance(1100)
            core.tick()
        row = self.run_row()
        self.assertEqual(row["state"], "settled")
        self.assertEqual(row["evidence"]["message_count"], 4199)
        self.assertEqual(native_answer(row["evidence"]).conclusion, "Final answer")
        self.assertEqual(sum(m == "POST" and path.endswith("/messages") for m, path, _ in self.hub.calls), 1)

    def test_competing_input_on_second_budget_blocks_result(self):
        self.end(4199, competing=True)
        self.assertEqual([self.observe() for _ in range(6)], ["invoked"] * 5 + ["needs-human"])
        self.assertIn("ambiguous", self.run_row()["detail"])
        self.assertEqual(self.run_row()["evidence"]["block_reason"], "conflicting_inputs")

    def test_rewind_and_background_work_invalidate_partial_reads(self):
        self.end(2001)
        self.assertEqual(self.observe(), "invoked")
        self.session["backgroundTaskCount"] = 1
        self.assertEqual(self.observe(), "invoked")
        self.assertNotIn("scan", self.run_row()["evidence"])
        self.session["backgroundTaskCount"] = 0
        self.assertEqual(self.observe(), "invoked")
        self.hub.epochs["s1"] += 1
        self.assertEqual(self.observe(), "invoked")
        self.assertEqual(self.observe(), "needs-human")
        self.assertIn("epoch", self.run_row()["detail"])
        self.assertEqual(self.run_row()["evidence"]["block_reason"], "history_reset")

    def test_second_snapshot_includes_nonvisible_message_revisions(self):
        self.end(2001)
        self.hub.messages["s1"][501]["content"]["content"] = {
            "type": "codex", "data": {"type": "reasoning"}}
        self.observe()
        self.observe()
        self.hub.messages["s1"][501]["contentRevision"] = 2
        self.assertEqual([self.observe() for _ in range(4)], ["invoked"] * 3 + ["settled"])

    def test_head_revision_change_restarts_read_from_dispatch_cursor(self):
        self.end(2001)
        original = self.hub.request
        revision = 1

        def revision_read(method, path, body=None):
            result = original(method, path, body)
            if path.endswith("/messages?limit=1"):
                result["page"]["readThroughRevision"] = revision
            return result

        with patch.object(self.hub, "request", side_effect=revision_read):
            self.observe()
            revision = 2
            self.observe()
            self.assertEqual(self.run_row()["evidence"]["scan"]["head"]["revision"], 2)
            self.assertIsNone(self.run_row()["stable_since"])
            self.assertEqual([self.observe() for _ in range(3)], ["invoked"] * 2 + ["settled"])

    def test_premature_last_page_cannot_authorize_result(self):
        self.end(201)
        original = self.hub.request

        def truncated_read(method, path, body=None):
            result = original(method, path, body)
            if "afterAt=" in path:
                result["page"]["hasMore"] = False
            return result

        with patch.object(self.hub, "request", side_effect=truncated_read):
            self.assertEqual(self.observe(), "invoked")
            digest = self.run_row()["evidence"]["snapshot_digest"]
            self.assertEqual(self.observe(), "needs-human")
        self.assertEqual(self.run_row()["evidence"]["block_reason"], "history_invalid")
        self.assertEqual(self.run_row()["evidence"]["snapshot_digest"], digest)

    def test_live_head_advancing_behind_pinned_page_never_settles_old_reply(self):
        self.end(2001)
        for _ in range(3):
            self.observe()
        original = self.hub.request

        def racing_read(method, path, body=None):
            result = original(method, path, body)
            if "afterAt=" in path:
                self.hub.add_message("s1", "user", "New input", local_id="other", invoked=self.clock())
            return result

        with patch.object(self.hub, "request", side_effect=racing_read):
            self.assertEqual(self.observe(), "invoked")
            self.assertIsNone(self.run_row()["stable_since"])
        self.assertEqual([self.observe() for _ in range(4)], ["invoked"] * 3 + ["needs-human"])

    def test_native_shared_turn_cannot_be_owned_by_one_of_multiple_inputs(self):
        self.end(3)
        self.session["metadata"]["conversationHistoryTurns"] = {self.local: "turn1", "other": "turn1"}
        self.assertEqual(self.observe(), "invoked")
        self.assertEqual(self.observe(), "needs-human")
        self.assertEqual(self.run_row()["evidence"]["native_turn_id"], "turn1")

    def test_error_before_later_pages_prevents_successful_answer(self):
        self.end(2001)
        self.hub.messages["s1"][4]["content"]["content"] = {
            "type": "codex", "data": {"type": "error", "message": "failure"}}
        self.assertEqual([self.observe() for _ in range(4)], ["invoked"] * 3 + ["settled"])
        self.assertIsNone(native_answer(self.run_row()["evidence"]))
