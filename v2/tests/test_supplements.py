"""End-to-end offline checks across Owner, ledger, turn, lease and callback boundaries."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from v2.cli import main
from v2.controller import Controller
from v2.github_sync import GithubSync
from v2.handoff import callback_id, reconcile_delivery
from v2.hapi_client import HapiClient
from v2.owner_mcp import call
from v2.store import ActiveWriterError, Store
from v2.supplements import advance_supplements, reserve
from v2.tests.fakes import Clock, FakeGh, FakeHub, child_dispatch


class ManagedInputs(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name)
        self.db = self.path / "controller.db"
        self.clock, self.gh = Clock(), FakeGh()
        self.hub = FakeHub(self.clock)
        self.start()
        self.root = self.core.add_task("example/repo", 1, title="Root")["id"]
        self.gh.add_issue(1, "Root")
        self.spawn = child_dispatch("worker")["spawn"]
        env = patch.dict(os.environ, COCODB_V2_DB=str(self.db), COCODB_TASK_ROOT=str(self.path))
        env.start()
        self.addCleanup(env.stop)

    def start(self):
        self.s = Store(self.db)
        self.addCleanup(self.s.close)
        self.core = Controller(self.s, HapiClient(self.hub), GithubSync(self.s, self.gh),
                               clock=self.clock, task_root=self.path, project_roots_strict=False)

    def worker(self, n=2, kind="worktree_coder", rid="original"):
        self.gh.add_issue(n, "Work")
        key = self.core.add_task("example/repo", n, parent=self.root, kind=kind, title="Work")["id"]
        if rid:
            self.core.dispatch(key, rid, "initial work", spawn=self.spawn)
            self.core.tick()
        return key

    def settle(self, rid, *, extra=0):
        run = self.s.run(rid)
        sid = run["session_id"]
        self.hub.invoke(sid, run["dispatch_local_id"])
        for i in range(extra):
            self.hub.add_message(sid, "user", "direct peer input", local_id=f"peer-{i}", invoked=self.clock())
        self.hub.end(sid)
        self.core.tick()
        self.clock.advance(1100)
        self.core.tick()
        return self.s.run(rid)

    def inputs(self, sid="s1"):
        return [r["localId"] for r in self.hub.messages[sid] if r["content"]["role"] == "user"]

    def test_replacement_survives_restart_and_prevents_overtaking(self):
        key = self.worker()
        with redirect_stdout(io.StringIO()):
            self.assertEqual(main(["supplement", key, "--after-run", "original",
                                   "--run-id", "old", "--prompt", "obsolete"]), 0)
        args = dict(issue=key, parent=self.root, after_run="original", run_id="new", prompt="complete revision")
        with self.assertRaises(ValueError):
            call("owner_supplement", args)
        args.update(supersedes="old")
        row = call("owner_supplement", args)
        self.assertEqual(call("owner_supplement", args), row)
        self.assertNotIn("prompt", row)
        for change in (dict(parent="example/repo#7"), dict(prompt="different")):
            with self.assertRaises(ValueError):
                call("owner_supplement", {**args, **change})
        self.s.close()
        self.start()
        self.core.tick()
        self.assertEqual(self.inputs(), ["cocodb-v2-original"])
        self.assertEqual(self.settle("original")["state"], "settled")
        with self.assertRaisesRegex(ValueError, "waiting supplement"):
            self.core.dispatch(key, "overtake", "must wait")
        self.core.tick()
        self.core.tick()
        self.assertEqual(self.inputs(), ["cocodb-v2-original", "cocodb-v2-new"])
        self.assertEqual(self.s.run("new")["prompt"], "complete revision")
        states = call("owner_status", dict(issue=key))["supplements"]
        self.assertEqual([r["state"] for r in states], ["superseded", "reserved"])
        with self.assertRaises(ValueError):
            reserve(self.s, key, "original", "too-late", "work", supersedes="new")
        self.assertEqual(self.settle("new")["state"], "settled")

    def test_four_managed_supplements_are_distinct_inputs_and_one_generation(self):
        key = self.worker()
        rid = "original"
        for new in ("a", "b", "c", "d"):
            reserve(self.s, key, rid, new, "continue " + new)
            rid = new
        with self.assertRaises(ValueError):
            reserve(self.s, key, "original", "replacement", "drop tail", supersedes="a")
        self.s.close()
        self.start()
        self.core.tick()
        rid = "original"
        for new in ("a", "b", "c", "d"):
            self.assertEqual(self.settle(rid)["state"], "settled")
            self.core.tick()
            self.assertEqual(self.s.run(new)["origin_id"], "original")
            rid = new
        self.assertEqual(self.settle(rid)["state"], "settled")
        self.assertEqual(self.inputs(), ["cocodb-v2-" + r for r in ("original", "a", "b", "c", "d")])

    def test_direct_inputs_are_conflicts_and_do_not_unlock_or_send(self):
        for i, count in enumerate((1, 4)):
            rid = "orig" + str(i)
            self.spawn = child_dispatch(rid)["spawn"]
            key = self.worker(i + 2, rid=rid)
            reserve(self.s, key, rid, "next" + rid, "continue")
            run = self.settle(rid, extra=count)
            self.assertEqual(run["state"], "needs-human")
            self.assertEqual(run["block"]["reason"], "conflicting_inputs")
            self.assertTrue(run["writer_held"])
            self.core.tick()
            self.assertIsNone(self.s.run("next" + rid))
            self.assertEqual(len(self.inputs(run["session_id"])), 1 + count)

    def test_waiting_supplement_never_moves_to_a_new_generation(self):
        key = self.worker()
        reserve(self.s, key, "original", "late", "continue")
        self.settle("original")
        self.s.finish_close(key, stopped=True)
        self.core.dispatch(key, "another", "fresh", spawn=self.spawn)
        self.core.tick()
        self.assertIsNone(self.s.run("late"))
        self.assertEqual(self.s.get_kv("supplement:late")["state"], "cancelled")

    def test_supplement_cannot_bypass_reviewer_cap(self):
        key = self.worker(kind="cross_reviewer")
        for prior, rid in (("original", "second"), ("second", "third")):
            reserve(self.s, key, prior, rid, "next")
            self.settle(prior)
            self.core.tick()
        with self.assertRaisesRegex(ValueError, "3 turn"):
            reserve(self.s, key, "third", "fourth", "next")

    def test_owner_rotates_after_reservation_before_send(self):
        key = self.worker()
        reserve(self.s, key, "original", "late", "revision")
        self.settle("original")
        advance_supplements(self.core)
        self.assertEqual(self.s.run("late")["state"], "pending")
        self.core.dispatch(self.root, "replacement", "start", spawn=child_dispatch("root")["spawn"])
        self.core.tick()
        self.assertEqual(self.s.run("late")["state"], "closed")
        self.assertEqual(self.s.get_kv("supplement:late")["state"], "cancelled")
        self.assertEqual(self.inputs(), ["cocodb-v2-original"])

    def test_owner_supplement_alone_has_a_delivery_dependency(self):
        key = self.worker()
        self.settle("original")
        self.core.dispatch(self.root, "owner", "start", spawn=child_dispatch("root")["spawn"])
        self.core.tick()
        call("owner_supplement", dict(parent=self.root, issue=key, after_run="original",
                                      run_id="more", prompt="additional request"))
        owner = self.settle("owner")
        result = reconcile_delivery(self.core, {}, owner, "owner", self.root)
        self.assertIn("delegated", result[1])
        self.assertIsNone(self.s.run("nudge-owner"))

    def test_followup_release_requires_stop_and_preserves_result_uncertainty(self):
        key = self.worker()
        reserve(self.s, key, "original", "follow", "correction")
        self.settle("original")
        self.core.tick()
        run = self.s.run("follow")
        self.hub.invoke("s1", run["dispatch_local_id"])
        self.hub.states["s1"]["indeterminateLocalIds"] = [run["dispatch_local_id"]]
        self.hub.end("s1", active=False)
        self.core.tick()
        other = self.worker(3, rid=None)
        with self.assertRaises(ActiveWriterError):
            self.core.dispatch(other, "next", "work", spawn=self.spawn)
        self.hub.archive_mode = "already"
        with self.assertRaisesRegex(ValueError, "unconfirmed"):
            self.core.release_run("follow", "abandon")
        self.assertTrue(self.s.run("follow")["writer_held"])
        self.assertEqual(call("owner_status", dict(issue=key))["recovery_actions"]["follow"], ["release-run"])
        with self.assertRaisesRegex(ValueError, "archive pending"):
            self.core.reconcile_run("follow")
        self.hub.archive_mode = "ok"
        receipt = self.core.release_run("follow", "retry after lost archive receipt")
        self.assertEqual(receipt["evidence"]["writer_release"]["reason"], "abandon")
        self.assertEqual(receipt["block"]["resolution"], "released")
        self.assertEqual(receipt["state"], "closed")
        self.assertFalse(receipt["writer_held"])
        self.assertEqual(self.s.run("original")["stopped_at"], receipt["stopped_at"])
        with self.assertRaisesRegex(ValueError, "new generation"):
            self.core.dispatch(key, "oops", "more")
        self.core.dispatch(other, "next", "work", spawn=self.spawn)

    def test_late_spawn_recovery_never_replays_or_adopts_ambiguous_session(self):
        self.hub.spawn_mode = "lost-before"
        key = self.worker()
        self.assertEqual(self.core.status(key)["recovery_actions"]["original"], ["reconcile-spawn"])
        for sid in ("late", "twin"):
            row = self.hub.add_session(sid, path=self.spawn["directory"])
            row.update(createdAt=self.clock())
            row["metadata"].update(startedBy="runner", flavor="codex")
        with self.assertRaisesRegex(ValueError, "only eligible"):
            self.core.reconcile_spawn("original", "late")
        self.hub.sessions["twin"]["metadata"].update(startedBy="manual")
        with self.assertRaisesRegex(ValueError, "only eligible"):
            self.core.reconcile_spawn("original", "twin")
        for _ in range(2):
            self.assertEqual(self.core.reconcile_spawn("original", "late")["state"], "pending")
        self.assertEqual(self.inputs("late"), [])
        self.core.tick()
        run = self.settle("original")
        self.assertEqual(run["state"], "settled")
        self.assertEqual(run["block"]["resolution"], "reconciled")
        self.assertEqual(self.inputs("late"), ["cocodb-v2-original"])
        self.assertEqual(sum(path.endswith("/spawn") for _, path, _ in self.hub.calls), 1)

    def test_reclaim_is_generation_bound_and_independent_of_metadata(self):
        key = self.worker()
        self.s.finish_close(key, stopped=True)
        requested = self.core.reclaim(key)
        self.s.set_task(key, metadata={})
        with self.assertRaisesRegex(ValueError, "reclaim"):
            self.core.dispatch(key, "other", "other", spawn=self.spawn)
        self.assertEqual(self.s.task(key)["reclaim_request"]["origin_id"], "original")
        self.s.set_reclaim(requested, False, "retained")
        self.core.dispatch(key, "other", "other", spawn=self.spawn)
        with self.assertRaisesRegex(ValueError, "generation"):
            self.s.set_reclaim(requested, False, "stale")

    def test_pending_delegation_then_correction_delays_nudge_until_actual_callback(self):
        self.core.dispatch(self.root, "request", "question", spawn=child_dispatch("root")["spawn"])
        self.core.tick()
        self.core.reserve_child(self.root, "op", "host_ops", title="child", body="scope",
                                dispatch=child_dispatch("worker"))
        owner = self.settle("request")
        self.assertEqual(self.s.child_op("op")["source_run_id"], "request")

        def check():
            return reconcile_delivery(self.core, {}, owner, "request", self.root)
        self.assertIn("delegated", check()[1])
        key = self.s.run("worker")["task_id"]
        reserve(self.s, key, "worker", "follow", "revise")
        old = self.settle("worker")
        self.assertIn("delegated", check()[1])
        self.core.tick()
        self.assertIsNone(self.s.run(callback_id(old)))
        last = self.settle("follow")
        self.assertIn("delegated", check()[1])
        self.core.tick()
        self.assertIn("delegated", check()[1])
        self.assertIsNone(self.s.run("nudge-request"))
        self.settle(callback_id(last))
        self.assertIn("nudge reserved", check()[1])
        self.assertIsNotNone(self.s.run("nudge-request"))

    def test_idle_projection_invalidated_by_external_commit(self):
        key = self.worker()
        self.settle("original")
        self.core.tick()
        with Store(self.db) as other:
            reserve(other, key, "original", "external", "revise")
            other.set_run("original", detail="changed by another process")
        self.core.tick()
        entry = json.loads((self.path / "example/repo/1/context.json").read_text())["tasks"][1]
        self.assertEqual(entry["runs"][0]["detail"], "changed by another process")
        self.assertEqual(entry["supplements"][0]["run_id"], "external")
        self.assertNotIn("prompt", entry["supplements"][0])
