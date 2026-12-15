"""Transitions after a blocked child input, using the real reservation path."""
import unittest
from unittest.mock import patch

from v2.controller import Controller
from v2.handoff import callback_id, reconcile_callbacks
from v2.hapi_client import HapiClient
from v2.store import Store
from v2.supplements import advance_supplements, reserve
from v2.tests.fakes import Clock, FakeHub, child_dispatch


class RecoveryCallbackTests(unittest.TestCase):
    def setUp(self):
        self.store = Store(":memory:")
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.hub = FakeHub(self.clock)
        self.core = Controller(self.store, HapiClient(self.hub), clock=self.clock,
                               project_roots_strict=False)
        self.root = self.core.add_task("org/repo", 1)["id"]
        self.child = self.core.add_task("org/repo", 2, parent=self.root, kind="worktree_coder")["id"]
        self.bind_owner("owner")
        self.core.dispatch(self.child, "writer", "Code", spawn=child_dispatch("writer")["spawn"])
        self.core.tick()
        row = self.store.run("writer")
        sid = row["session_id"]
        self.hub.invoke(sid, row["dispatch_local_id"])
        self.hub.end(sid, active=False)
        self.hub.states[sid]["indeterminateLocalIds"] = [row["dispatch_local_id"]]
        self.core.tick()
        self.assertEqual(self.store.run("writer")["state"], "needs-human")

    def bind_owner(self, rid):
        sid = "session-" + rid
        self.hub.add_session(sid, path="/owner")
        self.store.attach(self.root, rid, sid, directory="/owner", machine_id="m1")
        self.store.set_run(rid, state="settled")

    def callbacks(self):
        return [r for r in self.store.runs(self.root) if r["id"].startswith("cb-")]

    def recover(self):
        with patch("v2.controller.time.sleep", side_effect=lambda secs: self.clock.advance(round(secs * 1000))):
            result = self.core.reconcile_run("writer")
        self.assertEqual(result["state"], "settled")
        return result

    def test_busy_owner_gets_recovery_exactly_once_after_warning(self):
        reconcile_callbacks(self.core)
        warning, = self.callbacks()
        self.assertIn("state: needs-human", warning["prompt"])
        recovered = self.recover()
        reconcile_callbacks(self.core)
        self.assertEqual(self.callbacks(), [warning])
        self.store.set_run(warning["id"], state="settled")
        reconcile_callbacks(self.core)
        _, update = self.callbacks()
        self.assertEqual(update["id"], callback_id(recovered))
        self.assertIn("state: settled", update["prompt"])
        self.assertIn("已恢复", update["prompt"])
        self.store.set_run(update["id"], state="settled")
        self.recover()
        # Fully notified history should not load evidence, prompts or post bodies.
        with patch.object(self.store, "run", side_effect=AssertionError("re-read old evidence")), \
                patch.object(self.store, "posts", side_effect=AssertionError("re-read all posts")):
            reconcile_callbacks(self.core)
        self.assertEqual(len(self.callbacks()), 2)

    def test_recovery_before_first_callback_sends_only_the_latest_fact(self):
        recovered = self.recover()
        reconcile_callbacks(self.core)
        update, = self.callbacks()
        self.assertEqual(update["id"], callback_id(recovered))
        self.assertIn("state: settled", update["prompt"])
        self.assertNotIn("state: needs-human", update["prompt"])

    def test_writer_release_announces_abandonment_once_without_a_delivery(self):
        reconcile_callbacks(self.core)
        self.store.set_run(self.callbacks()[0]["id"], state="settled")
        released = self.core.release_run("writer", "Superseded")
        reconcile_callbacks(self.core)
        _, update = self.callbacks()
        self.assertEqual(update["id"], callback_id(released))
        self.assertIn("已明确放弃", update["prompt"])
        self.assertIn("原交付仍未确认", update["prompt"])
        self.assertIn("delivery_path: 无", update["prompt"])
        self.store.set_run(update["id"], state="settled")
        reconcile_callbacks(self.core)
        self.assertEqual(len(self.callbacks()), 2)

    def test_supplement_replaces_previous_result_but_never_swallows_block(self):
        reserve(self.store, self.child, "writer", "next", "Correct the scope")
        reconcile_callbacks(self.core)
        warning, = self.callbacks()
        self.assertIn("state: needs-human", warning["prompt"])
        self.store.set_run(warning["id"], state="settled")
        self.recover()
        reconcile_callbacks(self.core)
        self.assertEqual(len(self.callbacks()), 1)
        advance_supplements(self.core)
        self.store.set_run("next", state="settled")
        reconcile_callbacks(self.core)
        _, update = self.callbacks()
        self.assertIn("run_id: next", update["prompt"])
        self.store.set_run(update["id"], state="settled")
        reconcile_callbacks(self.core)
        self.assertEqual(len(self.callbacks()), 2)

    def test_release_of_supplement_reports_that_input_only(self):
        reserve(self.store, self.child, "writer", "next", "Correct the scope")
        self.recover()
        advance_supplements(self.core)
        self.store.set_run("next", state="needs-human", before={"at": 1}, attempted_at=self.clock())
        released = self.core.release_run("next", "Follow-up abandoned")
        reconcile_callbacks(self.core)
        release, = self.callbacks()
        self.assertEqual(release["id"], callback_id(released))
        self.assertIn("run_id: next", release["prompt"])
        self.assertIn("已明确放弃", release["prompt"])

    def test_old_release_and_legacy_callback_are_not_replayed(self):
        reconcile_callbacks(self.core)
        self.store.set_run(self.callbacks()[0]["id"], state="settled")
        self.store.set_run("writer", state="settled", evidence={})
        reconcile_callbacks(self.core)
        self.store.set_run("writer", state="closed", evidence={"writer_release": {"reason": "historical"}})
        reconcile_callbacks(self.core)
        self.assertEqual(len(self.callbacks()), 1)

    def test_closed_child_and_replacement_child_do_not_forward_stale_result(self):
        self.recover()
        self.store.finish_close(self.child, stopped=True)
        reconcile_callbacks(self.core)
        self.core.dispatch(self.child, "replacement", "Code", spawn=child_dispatch("replacement")["spawn"])
        reconcile_callbacks(self.core)
        self.assertEqual(self.callbacks(), [])

    def test_replacement_owner_ignores_previous_run_and_operation(self):
        self.recover()
        self.store.reserve_child("op", {"parent": self.root, "kind": "worktree_coder"}, at=self.clock())
        self.store.set_child("op", state="needs-human")
        self.store.finish_close(self.root, stopped=True)
        self.bind_owner("new")
        reconcile_callbacks(self.core)
        self.assertEqual(self.callbacks(), [])

    def test_owner_rotation_at_reservation_cannot_steal_a_callback(self):
        dispatch = self.core.dispatch

        def rotate(*args, **kwargs):
            self.store.finish_close(self.root, stopped=True)
            self.bind_owner("new")
            return dispatch(*args, **kwargs)

        with patch.object(self.core, "dispatch", side_effect=rotate), self.assertLogs("v2.handoff", "WARNING"):
            reconcile_callbacks(self.core)
        reconcile_callbacks(self.core)
        self.assertEqual(self.callbacks(), [])
