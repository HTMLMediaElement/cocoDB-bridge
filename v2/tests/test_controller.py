import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from v2.controller import Controller
from v2.github_sync import GhError, GithubSync
from v2.hapi_client import HapiClient, HubError
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub
from v2.usage import USAGE_MARKER


class ControllerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "ledger.sqlite"
        self.store = Store(self.path)
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.hub = FakeHub(self.clock)
        self.gh = FakeGh()
        self.github = GithubSync(self.store, self.gh)
        self.core = Controller(self.store, HapiClient(self.hub), self.github,
                               clock=self.clock, max_child_thinking=1, project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")
        self.spawn = {"directory": "/runs/root", "machine": "m1", "agent": "codex",
                      "model": "resolved-model", "modelReasoningEffort": "max"}

    def dispatch(self, task=None, run="one", spawn=None):
        return self.core.dispatch((task or self.root)["id"], run, "Owner-decided work", spawn=spawn)

    def settle(self, run_id):
        run = self.store.run(run_id)
        self.hub.invoke(run["session_id"], run["dispatch_local_id"])
        self.hub.end(run["session_id"])
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        self.assertEqual(self.store.run(run_id)["state"], "settled")

    def test_spawn_lost_response_is_bound_once_by_unique_directory(self):
        self.hub.spawn_mode = "lost"
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.assertEqual(self.store.run("one")["session_id"], "s1")
        self.assertEqual(self.store.run("one")["state"], "queued")
        self.core.tick()
        self.assertEqual(sum("spawn" in c[1] for c in self.hub.calls), 1)
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.hub.calls), 1)
        spawn_call = next(c for c in self.hub.calls if "spawn" in c[1])
        self.assertEqual(spawn_call[2]["permissionMode"], "yolo")
        self.assertEqual(spawn_call[2]["directory"], "/runs/root")
        self.assertEqual(spawn_call[2]["modelReasoningEffort"], "max")

    def test_lost_spawn_never_adopts_concurrent_interactive_peer(self):
        self.dispatch(spawn=self.spawn)
        native = self.hub.request

        def peer_only(method, path, body=None):
            if path.endswith("/spawn"):
                peer = self.hub.add_session("peer", path=body["directory"])
                peer.update(createdAt=self.clock(), model=body["model"])
                peer["metadata"].update(flavor=body["agent"], startedBy="runner", groupLeaderId="parent")
                raise HubError("SA spawn response lost")
            return native(method, path, body)

        with patch.object(self.hub, "request", side_effect=peer_only):
            self.core.tick()
            self.core.tick()
        run = self.store.run("one")
        self.assertEqual(run["state"], "needs-human")
        self.assertIsNone(run["session_id"])
        self.assertFalse(self.hub.messages["peer"])

    def test_lost_response_binds_only_runner_alongside_peer(self):
        self.dispatch(spawn=self.spawn)
        self.store.begin_spawn("one", at=self.clock())
        self.store.set_spawn_receipt("one", spawn_before_session_ids=[], spawn_response_finished=True)
        for sid in ("peer", "managed"):
            session = self.hub.add_session(sid, path=self.spawn["directory"])
            session.update(createdAt=self.clock(), model=self.spawn["model"])
            session["metadata"].update(flavor=self.spawn["agent"], startedBy="runner")
        self.hub.sessions["peer"]["metadata"]["groupLeaderId"] = "parent"
        self.core.tick()
        self.assertEqual(self.store.run("one")["session_id"], "managed")
        self.assertEqual(self.store.run("one")["state"], "queued")
        self.assertFalse(self.hub.messages["peer"])

    def test_spawn_identity_requires_runner_details_and_fresh_matching_model(self):
        session = self.hub.add_session("candidate", path=self.spawn["directory"])
        session.update(createdAt=self.clock(), model=self.spawn["model"])
        meta = session["metadata"]
        meta.update(flavor="codex", startedBy="runner")
        summary = {"id": "candidate", "metadata": {"path": self.spawn["directory"], "machineId": "m1"}}
        matches = self.core.hapi.matches_spawn_identity
        self.assertTrue(matches(summary, self.spawn, self.clock()))
        for fields, key, value in (
            (meta, "startedBy", "terminal"), (meta, "startedBy", None),
            (meta, "flavor", "cursor"), (meta, "groupLeaderId", "parent"),
            (session, "model", "different"), (session, "createdAt", self.clock() - 1),
            (session, "createdAt", None), (session, "createdAt", str(self.clock())),
        ):
            with self.subTest(key=key, value=value), patch.dict(fields, {key: value}):
                self.assertFalse(matches(summary, self.spawn, self.clock()))

    def test_child_conversation_cap_and_generation_reset(self):
        for number, kind in enumerate(("advisor", "cross_reviewer", "worktree_coder"), 2):
            with self.subTest(kind=kind):
                child = self.core.add_task("example/repo", number, parent=self.root["id"], kind=kind)
                spec = {**self.spawn, "directory": f"/runs/{kind}"}
                for turn in range(1, 4):
                    rid = f"{kind}-{turn}"
                    args = {"spawn": spec} if turn == 1 else {}
                    self.dispatch(child, rid, **args)
                    self.core.tick()
                    self.settle(rid)
                # Every existing input remains a readback after the cap.
                for turn in range(1, 4):
                    rid = f"{kind}-{turn}"
                    args = {"spawn": spec} if turn == 1 else {}
                    self.assertEqual(self.dispatch(child, rid, **args), self.store.run(rid))
                fourth = f"{kind}-4"
                if kind == "worktree_coder":
                    self.dispatch(child, fourth)
                    self.core.tick()
                    self.settle(fourth)
                else:
                    with self.assertRaisesRegex(ValueError, "3 轮对话上限.*换代或结单"):
                        self.dispatch(child, fourth)
                    self.assertIsNone(self.store.run(fourth))
                    self.store.set_task(child["id"], state="closed")
                    self.store.set_run(f"{kind}-1", stopped_at=self.clock())
                    self.dispatch(child, f"{kind}-new", spawn={**spec, "directory": spec["directory"] + "-new"})
                    self.core.tick()
                    self.settle(f"{kind}-new")
                    self.dispatch(child, f"{kind}-new-2")
                    self.core.tick()
                    self.settle(f"{kind}-new-2")

    def test_root_owner_has_no_conversation_cap(self):
        for turn in range(1, 5):
            rid = f"root-{turn}"
            self.dispatch(run=rid, spawn=self.spawn if turn == 1 else None)
            self.core.tick()
            self.settle(rid)

    def test_ambiguous_spawn_never_retries(self):
        self.hub.spawn_mode = "twins"
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.core.tick()
        self.assertEqual(self.store.run("one")["state"], "needs-human")
        self.assertEqual(sum("spawn" in c[1] for c in self.hub.calls), 1)

    def test_restart_uses_persisted_local_id_and_snapshot(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        local_id = self.store.run("one")["dispatch_local_id"]
        self.hub.invoke("s1", local_id)
        self.hub.end("s1")
        self.core.tick()
        self.clock.advance(1000)
        with Store(self.path) as reopened:
            controller = Controller(reopened, HapiClient(self.hub), GithubSync(reopened, self.gh), clock=self.clock, project_roots_strict=False)
            controller.tick()
            self.assertEqual(reopened.run("one")["state"], "settled")
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.hub.calls), 1)

    def test_inactive_session_resume_and_manual_close_preserves_scene(self):
        child = self.core.add_task("example/repo", 2, title="Manual", parent=self.root["id"], kind="manual_attached")
        self.hub.add_session("manual", active=False)
        self.core.attach_manual(child["id"], "attach-1", "manual")
        self.assertFalse(any(c[0] == "POST" for c in self.hub.calls))
        self.dispatch(child, run="followup")
        self.core.tick()
        positions = [c[1] for c in self.hub.calls if c[0] == "POST"]
        self.assertLess(positions.index("/api/sessions/manual/resume"), positions.index("/api/sessions/manual/messages"))
        self.core.close(child["id"])
        self.core.tick()
        self.assertEqual(self.store.task(child["id"])["state"], "closed")
        self.assertEqual(self.store.run("attach-1")["state"], "closed")
        self.assertEqual(self.store.runs(child["id"], unsettled=True), [])
        self.assertTrue(self.hub.sessions["manual"]["active"])
        self.assertFalse(any("/archive" in c[1] for c in self.hub.calls))

    def test_attached_run_is_swept_until_archived_only_once(self):
        child = self.core.add_task("example/repo", 2, title="Manual", parent=self.root["id"], kind="manual_attached")
        session = self.hub.add_session("manual", path="/manual")
        self.core.attach_manual(child["id"], "manual1", "manual")
        self.assertEqual([r["id"] for r in self.store.runs(unsettled=True)], ["manual1"])
        self.core.tick()
        self.assertEqual(self.store.run("manual1")["state"], "attached")
        session["active"] = False
        session["metadata"]["lifecycleState"] = "archived"
        self.core.tick()
        origin = self.store.run("manual1")
        self.assertEqual(origin["state"], "settled")
        self.assertIsNone(origin["stopped_at"])
        self.assertEqual(self.store.runs(unsettled=True), [])
        calls = len(self.hub.calls)
        self.core.tick()
        self.assertEqual(len(self.hub.calls), calls)

    def test_resuming_run_reconciles_inactive_session_before_send(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.settle("one")
        self.hub.sessions["s1"]["active"] = False
        self.hub.resume_mode = "waiting"
        self.dispatch(run="two")
        self.core.tick()
        self.assertEqual(self.store.run("two")["state"], "resuming")
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.hub.calls), 1)
        self.hub.resume_mode = "ok"
        self.core.tick()
        self.assertEqual(self.store.run("two")["state"], "queued")
        self.core.tick()
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.hub.calls), 2)

    def test_resume_conflict_inactive_is_visible_without_another_send(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.settle("one")
        self.hub.sessions["s1"]["active"] = False
        self.hub.resume_mode = "conflict"
        self.dispatch(run="two")
        self.core.tick()
        self.assertEqual(self.store.run("two")["state"], "needs-human")
        self.core.tick()
        posts = [path for method, path, _ in self.hub.calls if method == "POST"]
        self.assertEqual(posts.count("/api/sessions/s1/resume"), 1)
        self.assertEqual(posts.count("/api/sessions/s1/messages"), 1)

    def test_resume_conflict_with_same_active_readback_can_send_once(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.settle("one")
        self.hub.sessions["s1"]["active"] = False
        self.hub.resume_mode = "conflict-active"
        self.dispatch(run="two")
        self.core.tick()
        self.assertEqual(self.store.run("two")["state"], "queued")
        self.core.tick()
        posts = [path for method, path, _ in self.hub.calls if method == "POST"]
        self.assertEqual(posts.count("/api/sessions/s1/resume"), 1)
        self.assertEqual(posts.count("/api/sessions/s1/messages"), 2)

    def test_close_conflict_is_not_stopped_and_close_does_not_reclaim(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.hub.archive_mode = "inactive"
        self.hub.sessions["s1"].update(active=False, thinking=False)
        self.core.close(self.root["id"])
        self.core.tick()
        self.assertEqual(self.store.task(self.root["id"])["state"], "closing")
        self.assertIsNone(self.store.origin(self.root["id"])["stopped_at"])
        self.hub.archive_mode = "already"
        self.core.tick()
        # A cached archived row with a 409 is not a runner stop receipt.
        self.assertEqual(self.store.task(self.root["id"])["state"], "closing")
        self.assertIsNone(self.store.origin(self.root["id"])["stopped_at"])
        self.assertEqual(self.hub.sessions["s1"]["metadata"]["lifecycleState"], "archived")
        self.hub.archive_mode = "ok"
        self.core.tick()
        origin = self.store.origin(self.root["id"])
        self.assertEqual(self.store.task(self.root["id"])["state"], "closed")
        self.assertIsNotNone(origin["stopped_at"])
        self.assertIsNone(origin["reclaim_result"])

    def test_event_admission_without_default_owner_dedup_and_followup(self):
        event = {"key": "comment:10", "repo": "example/repo", "number": 2,
                 "kind": "comment", "actor": "oodavy41", "issue_state": "open", "body": "New request"}
        self.store.record_event(event)
        self.store.record_event(event)
        self.core.tick()
        self.assertIsNotNone(self.store.task("example/repo#2"))
        self.assertEqual(len(self.store.events()), 1)
        self.assertEqual(len(self.store.runs("example/repo#2")), 0)  # no second Owner resolver
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        followup = dict(event, key="comment:11", number=1, body="More details")
        self.store.record_event(followup)
        self.core.tick()
        self.assertEqual(self.store.events()[-1]["state"], "waiting")
        self.hub.invoke("s1", self.store.run("one")["dispatch_local_id"])
        self.hub.end("s1")
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        self.core.tick()
        self.assertEqual(self.store.events()[-1]["state"], "waiting")
        self.assertEqual(len(self.store.runs(self.root["id"])), 2)
        self.settle(self.store.runs(self.root["id"])[-1]["id"])
        self.core.tick()
        self.assertEqual(self.store.events()[-1]["state"], "done")

    def test_duplicate_event_dispatch_stays_waiting_until_run_settles(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.settle("one")
        # Only the Owner's own native input slot may delay a root follow-up.
        busy = self.hub.sessions["s1"]
        busy["thinking"] = True
        self.store.record_event({"key": "comment:12", "repo": "example/repo", "number": 1,
                                 "kind": "comment", "actor": "oodavy41", "body": "Follow-up"})
        self.core.tick()
        run_id = self.store.runs(self.root["id"])[-1]["id"]
        self.assertEqual(self.store.run(run_id)["state"], "pending")
        self.assertEqual(self.store.events()[-1]["state"], "waiting")
        self.core.tick()
        self.assertEqual(self.store.run(run_id)["state"], "pending")
        self.assertEqual(self.store.events()[-1]["state"], "waiting")
        self.assertEqual(len(self.store.runs(self.root["id"])), 2)
        busy["thinking"] = False
        self.core.tick()
        self.assertEqual(self.store.run(run_id)["state"], "queued")
        self.settle(run_id)
        self.core.tick()
        self.assertEqual(self.store.events()[-1]["state"], "done")
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.hub.calls), 2)

        # A dispatch that needs attention must not be reported as done.
        self.hub.sessions["s1"]["metadata"]["path"] = "/different"
        self.store.record_event({"key": "comment:13", "repo": "example/repo", "number": 1,
                                 "kind": "comment", "actor": "oodavy41", "body": "Another follow-up"})
        self.core.tick()
        run_id = self.store.runs(self.root["id"])[-1]["id"]
        self.assertEqual(self.store.run(run_id)["state"], "needs-human")
        self.assertEqual(self.store.events()[-1]["state"], "waiting")
        self.core.tick()
        self.assertEqual(self.store.events()[-1]["state"], "needs-human")
        self.assertIn("session ownership changed", self.store.events()[-1]["detail"])

    def test_closed_issue_waits_for_inflight_reply_reconciliation(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.settle("one")
        event = {"repo": "example/repo", "number": 1, "actor": "oodavy41"}
        self.store.record_event(dict(event, key="comment:13", kind="comment", body="Please explain."))
        self.gh.add_issue(1, "Root")
        self.gh.close_issue(1)
        self.store.record_event(dict(event, key="closed:14", kind="closed", issue_state="closed"))
        self.core.tick()
        run_id = self.store.runs(self.root["id"])[-1]["id"]
        self.assertEqual(self.store.run(run_id)["state"], "queued")
        self.assertEqual([e["state"] for e in self.store.events()], ["waiting", "waiting"])
        self.assertEqual(self.store.task(self.root["id"])["state"], "open")
        self.assertFalse(any("/archive" in c[1] for c in self.hub.calls))
        self.settle(run_id)
        self.assertFalse(any("/archive" in c[1] for c in self.hub.calls))
        self.core.tick()
        self.assertEqual([e["state"] for e in self.store.events()], ["done", "done"])
        self.assertEqual(self.store.task(self.root["id"])["state"], "closed")
        self.assertTrue(any("/archive" in c[1] for c in self.hub.calls))

    def test_closed_issue_becomes_needs_human_after_reconcile_deadline(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.settle("one")
        event = {"repo": "example/repo", "number": 1, "actor": "oodavy41"}
        self.store.record_event(dict(event, key="comment:13", kind="comment", body="Please explain."))
        self.gh.add_issue(1, "Root")
        self.gh.close_issue(1)
        self.store.record_event(dict(event, key="closed:14", kind="closed", issue_state="closed"))
        self.core.tick()
        run_id = self.store.runs(self.root["id"])[-1]["id"]
        self.assertEqual(self.store.run(run_id)["state"], "queued")
        self.assertEqual([e["state"] for e in self.store.events()], ["waiting", "waiting"])
        self.assertEqual(self.store.task(self.root["id"])["state"], "open")
        self.assertFalse(any("/archive" in c[1] for c in self.hub.calls))

        self.clock.advance(16 * 60 * 1000)
        self.core.tick()
        self.assertEqual(self.store.task(self.root["id"])["state"], "closed")
        closed_event = self.store.events()[-1]
        self.assertEqual(closed_event["state"], "needs-human")
        self.assertIn("deadline", closed_event["detail"])
        self.assertTrue(any("/archive" in c[1] for c in self.hub.calls))
        self.core.tick()
        self.assertEqual([e["state"] for e in self.store.events()], ["done", "needs-human"])

    def test_event_state_uses_control_vocabulary_and_detail(self):
        event = {"repo": "example/repo", "number": 1, "kind": "comment"}
        self.store.record_event(dict(event, key="comment:15", actor="cocoDB-bot", body="Bot output"))
        self.store.record_event(dict(event, key="comment:16", actor="oodavy41",
                                     body="> <!-- advisor=neon backend=agy session=missing -->\nWhy?"))
        self.core.tick()
        ignored, unmatched = self.store.events()
        self.assertEqual(ignored["state"], "done")
        self.assertIn("bot output", ignored["detail"])
        self.assertEqual(unmatched["state"], "needs-human")
        self.assertIn("canonical advisor", unmatched["detail"])
        self.assertEqual(self.store.events(pending=True), [])
        self.assertEqual(self.store.runs(), [])

    def test_event_readback_error_is_waiting_with_reason(self):
        self.store.record_event({"repo": "example/repo", "number": 1, "key": "comment:17",
                                 "kind": "comment", "actor": "oodavy41", "body": "> Quote\nWhy?"})
        with patch.object(self.github, "comments", side_effect=GhError("comment readback unavailable")):
            self.core.tick()
        event = self.store.events()[0]
        self.assertEqual(event["state"], "waiting")
        self.assertIn("comment readback unavailable", event["detail"])
        self.assertEqual(len(self.store.events(pending=True)), 1)

    def test_closed_advisor_quote_is_sent_only_to_root_owner(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.hub.invoke("s1", self.store.run("one")["dispatch_local_id"])
        self.hub.end("s1")
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        self.gh.add_comment(1, "Advice.\n<!-- advisor=neon backend=agy session=closed-adv status=closed -->", ident=42)
        self.store.record_event({"key": "comment:42", "repo": "example/repo", "number": 1,
                                 "kind": "comment", "actor": "oodavy41", "body": "> Advice.\n\nWhy?"})
        self.core.tick()
        sent = [c for c in self.hub.calls if c[0] == "POST" and c[1].endswith("/messages")]
        self.assertEqual(len(sent), 2)
        self.assertEqual(sent[-1][1], "/api/sessions/s1/messages")
        self.assertIn("new generation", sent[-1][2]["text"])
        self.assertFalse(any("closed-adv/" in c[1] for c in self.hub.calls))

    def test_spawning_without_identity_needs_human_and_is_not_replayed(self):
        self.hub.spawn_mode = "lost-before"
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.core.tick()
        self.assertEqual(self.store.run("one")["state"], "needs-human")
        self.assertEqual(sum("spawn" in c[1] for c in self.hub.calls), 1)

    def test_review_gate_posts_result_before_archive_and_new_generation_has_new_gate(self):
        child = self.core.add_task("example/repo", 5, title="Review", parent=self.root["id"], kind="cross_reviewer")
        spec = dict(self.spawn, directory="/runs/review", agent="claude")
        self.dispatch(child, run="review", spawn=spec)
        self.core.tick()
        self.assertEqual(next(c[2] for c in self.hub.calls if "spawn" in c[1])["permissionMode"], "bypassPermissions")
        self.core.close(child["id"])
        self.core.tick()
        self.assertEqual(self.store.task(child["id"])["state"], "closing")
        self.assertFalse(any("/archive" in c[1] for c in self.hub.calls))
        self.core.close(child["id"], facts={"review_conclusion": "Standards: PASS; Spec: PASS. Test scope recorded."})
        self.core.tick()
        self.assertEqual(self.store.task(child["id"])["state"], "closed")
        self.assertIn("Standards: PASS", self.github.comments(self.root["id"])[0]["body"])
        self.assertEqual(self.store.posts()[0]["state"], "posted")
        self.dispatch(child, run="review2", spawn=dict(spec, directory="/runs/review2"))
        self.assertNotIn("close_facts", self.store.task(child["id"])["metadata"])

    def test_open_advisor_quote_then_close_marks_generation(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.hub.invoke("s1", self.store.run("one")["dispatch_local_id"])
        self.hub.end("s1")
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        child = self.core.add_task("example/repo", 6, title="Advice", parent=self.root["id"], kind="advisor")
        self.dispatch(child, run="adv", spawn=dict(self.spawn, directory="/runs/advisor", agent="agy"))
        self.core.tick()
        self.hub.invoke("s2", self.store.run("adv")["dispatch_local_id"])
        self.hub.end("s2")
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        self.gh.add_comment(1, "Answer.\n<!-- advisor=neon backend=agy session=s2 -->", ident=90)
        self.store.record_event({"key": "comment:91", "repo": "example/repo", "number": 1,
                                 "kind": "comment", "actor": "oodavy41", "body": "> Answer.\nCan you expand?"})
        self.core.tick()
        sent = [c for c in self.hub.calls if c[0] == "POST" and c[1].endswith("/messages")]
        self.assertEqual(sent[-1][1], "/api/sessions/s2/messages")
        self.core.close(child["id"], facts={"handoff_path": "task/runs/advisor-handoff.md"})
        self.core.tick()
        self.assertEqual(self.store.task(child["id"])["state"], "closed")
        self.assertIn("status=closed", self.github.comments(self.root["id"])[0]["body"])
        self.assertFalse(self.hub.sessions["s2"]["active"])

    def test_external_advisor_backend_never_sends_to_bound_hapi_session(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.settle("one")
        child = self.core.add_task("example/repo", 6, title="Advice", parent=self.root["id"], kind="advisor")
        spec = dict(self.spawn, directory="/runs/advisor", agent="agy")
        self.dispatch(child, run="adv", spawn=spec)
        # A persisted spawn whose native session identity collides with the
        # external advisor's session id must still be routed by backend.
        session = self.hub.add_session("web-7781", path=spec["directory"])
        session["metadata"].update(startedBy="runner", flavor=spec["agent"])
        session.update(createdAt=self.clock(), model=spec["model"])
        self.store.begin_spawn("adv", at=self.clock())
        self.store.set_spawn_receipt("adv", spawn_before_session_ids=[], spawn_session_id="web-7781",
                                     spawn_response_finished=True)
        self.core.tick()
        self.settle("adv")
        self.assertEqual(self.store.bound_task("web-7781")["id"], child["id"])
        for ident, backend in enumerate(("playwright", "opus_claude"), 90):
            self.gh.add_comment(1, f"Answer {backend}.\n<!-- advisor=neon backend={backend} session=web-7781 -->",
                                ident=ident)
            self.store.record_event({"key": f"comment:{ident}", "repo": "example/repo", "number": 1,
                                     "kind": "comment", "actor": "oodavy41", "body": f"> Answer {backend}.\nWhy?"})
        self.core.tick()
        self.core.tick()
        self.assertEqual([e["state"] for e in self.store.events()], ["waiting", "waiting"])
        self.assertIn("playwright", self.store.events()[0]["detail"])
        self.assertIn("opus_claude", self.store.events()[1]["detail"])
        self.assertEqual(len(self.store.runs()), 2)
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.hub.calls), 2)

    def test_explicit_manual_close_reclaim_archives_only_requested_session(self):
        child = self.core.add_task("example/repo", 7, title="Manual", parent=self.root["id"], kind="manual_attached")
        self.hub.add_session("manual", path="/manual")
        self.hub.add_session("unrelated", path="/unrelated")
        self.core.attach_manual(child["id"], "manual1", "manual")
        self.core.close(child["id"], reclaim=True)
        self.core.tick()
        self.assertTrue(self.hub.sessions["manual"]["active"])  # ordinary relation close happens first
        self.core.tick()
        self.assertFalse(self.hub.sessions["manual"]["active"])
        self.assertTrue(self.hub.sessions["unrelated"]["active"])
        self.assertEqual(self.store.origin(child["id"])["reclaim_result"]["state"], "retained")

    def test_manual_close_reclaim_waits_for_gate_before_archive(self):
        # Manual kinds can have Owner-supplied gates in an override registry.
        self.core.kinds.entries["manual_attached"]["gate"] = {"required": ["approved"]}
        child = self.core.add_task("example/repo", 7, title="Manual", parent=self.root["id"], kind="manual_attached")
        session = self.hub.add_session("manual", path="/manual")
        self.core.attach_manual(child["id"], "manual1", "manual")
        self.core.close(child["id"], reclaim=True)
        self.core.tick()
        self.assertEqual(self.store.task(child["id"])["state"], "closing")
        self.assertIsNone(self.store.origin(child["id"])["stopped_at"])
        self.assertTrue(session["active"])
        self.assertFalse(any("/archive" in call[1] for call in self.hub.calls))
        self.core.close(child["id"], facts={"approved": True})
        self.core.tick()
        self.core.tick()
        self.assertEqual(self.store.task(child["id"])["state"], "closed")
        self.assertFalse(session["active"])
        self.assertIsNotNone(self.store.origin(child["id"])["stopped_at"])

    def test_reclaim_will_not_stop_a_reopened_old_session(self):
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.core.close(self.root["id"])
        self.core.tick()
        self.hub.sessions["s1"].update(active=True)
        self.hub.sessions["s1"]["metadata"]["lifecycleState"] = "running"
        self.core.reclaim(self.root["id"])
        self.core.tick()
        self.assertTrue(self.hub.sessions["s1"]["active"])
        self.assertEqual(self.store.origin(self.root["id"])["reclaim_result"]["state"], "retained")

    def test_owner_task_directory_skeleton_shared_by_children(self):
        root_path = Path(self.tmp.name) / "tasks"
        core = Controller(self.store, HapiClient(self.hub), self.github, task_root=root_path, project_roots_strict=False)
        root = core.add_task("example/repo", 10, title="Root")
        child = core.add_task("example/repo", 11, title="Work", kind="host_ops", parent=root["id"])
        self.assertEqual(root["metadata"]["task_directory"], child["metadata"]["task_directory"])
        self.assertTrue((Path(root["metadata"]["task_directory"]) / "runs").is_dir())
        self.assertEqual(child["title"], "[ops] Work")

    def test_dsh_spawn_applies_reasoning_effort_once_and_settles(self):
        dsh_model = '["amdai-deepseek-v4.1-flash","DeepSeek-V4.1-Flash"]'
        dsh_spawn = {
            "directory": "/runs/dsh-owner", "machine": "m1", "agent": "dsh",
            "model": dsh_model, "effort": "high", "waitForReply": True,
        }
        # Hold the managed child slot while effort is applied, then free it.
        holder = self.core.add_task("example/repo", 7, parent=self.root["id"], kind="manual_attached")
        busy = self.hub.add_session("busy", path="/runs/busy")
        busy["thinking"] = True
        self.core.attach_manual(holder["id"], "busy-attach", "busy")
        child = self.core.add_task("example/repo", 8, parent=self.root["id"], kind="host_ops")
        self.dispatch(child, spawn=dsh_spawn)
        self.core.tick()
        spawn_call = next(c for c in self.hub.calls if "spawn" in c[1])
        self.assertEqual(spawn_call[2], {
            "directory": "/runs/dsh-owner", "agent": "dsh", "model": dsh_model,
            "sessionType": "simple", "yolo": True,
        })
        effort_calls = [c for c in self.hub.calls if c[1].endswith("/model-reasoning-effort")]
        self.assertEqual(len(effort_calls), 1)
        self.assertEqual(effort_calls[0][2], {"modelReasoningEffort": "high"})
        self.assertEqual(self.hub.sessions["s2"]["modelReasoningEffort"], "high")
        self.assertEqual(self.store.run("one")["state"], "pending")
        busy["thinking"] = False
        self.core.tick()
        self.assertEqual(len([c for c in self.hub.calls if c[1].endswith("/model-reasoning-effort")]), 1)
        self.settle("one")
        self.dispatch(child, run="two")
        self.core.tick()
        self.assertEqual(len([c for c in self.hub.calls if c[1].endswith("/model-reasoning-effort")]), 1)

    def test_dsh_reasoning_effort_400_parks_and_409_retries_next_tick(self):
        dsh_spawn = {
            "directory": "/runs/dsh-err", "machine": "m1", "agent": "dsh",
            "model": '["amdai-deepseek-v4.1-flash","DeepSeek-V4.1-Flash"]', "effort": "high",
        }
        self.hub.effort_mode = "409"
        self.dispatch(spawn=dsh_spawn)
        self.core.tick()
        run = self.store.run("one")
        self.assertEqual(run["state"], "pending")
        self.assertIn("effort", run["detail"])
        self.assertFalse(any(c[0] == "POST" and c[1].endswith("/messages") for c in self.hub.calls))
        self.hub.effort_mode = "ok"
        self.core.tick()
        self.assertEqual(self.store.run("one")["state"], "queued")
        self.settle("one")

        child = self.core.add_task("example/repo", 9, title="Bad effort", parent=self.root["id"], kind="host_ops")
        self.hub.effort_mode = "400"
        self.dispatch(child, run="bad-effort", spawn={**dsh_spawn, "directory": "/runs/dsh-bad"})
        self.core.tick()
        self.assertEqual(self.store.run("bad-effort")["state"], "needs-human")
        self.assertIn("rejected", self.store.run("bad-effort")["detail"])


class ChildConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.hub = FakeHub(self.clock)
        self.gh = FakeGh()
        self.core = Controller(self.store, HapiClient(self.hub), GithubSync(self.store, self.gh),
                               clock=self.clock, project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")
        self.gh.add_issue(1, "Root")

    def bind_child(self, number, *, thinking=False):
        child = self.core.add_task("example/repo", number, title="Attached",
                                   parent=self.root["id"], kind="manual_attached")
        self.gh.add_issue(number, child["title"])
        sid = f"child-{number}"
        self.hub.add_session(sid, path=f"/runs/{sid}")["thinking"] = thinking
        self.core.attach_manual(child["id"], f"attach-{number}", sid)
        return child

    def send_child(self, child):
        return self.core.dispatch(child["id"], f"run-{child['number']}", "Child work")

    def test_root_is_exempt_at_capacity(self):
        for number in range(2, 6):
            self.bind_child(number, thinking=True)
        self.core.dispatch(self.root["id"], "root-run", "Owner work",
                           spawn={"directory": "/runs/root", "machine": "m1", "agent": "codex"})
        self.core.tick()
        self.assertEqual(self.store.run("root-run")["state"], "queued")
        self.assertIsNone(self.store.post("sys-queued-root-run"))

    def test_three_managed_thinking_children_queue_once_until_capacity_frees(self):
        for number in range(2, 5):
            self.bind_child(number, thinking=True)
        child = self.bind_child(5)
        self.send_child(child)
        self.core.tick()
        self.assertEqual(self.store.run("run-5")["state"], "pending")
        self.assertIn("thinking capacity", self.store.run("run-5")["detail"])
        self.core.tick()
        replies = self.gh.comments["repos/example/repo/issues/5/comments"]
        self.assertEqual(len(replies), 1)
        body = replies[0]["body"]
        for number in range(2, 5):
            self.assertIn(f"example/repo#{number}", body)
        self.assertIn("<!-- cocodb:v2 op=sys-queued-run-5 -->", body)
        self.assertNotIn("**任务用量**", body)
        self.assertNotIn(USAGE_MARKER, body)
        self.hub.sessions["child-2"]["thinking"] = False
        self.core.tick()
        self.assertEqual(self.store.run("run-5")["state"], "queued")
        self.assertEqual(len(self.gh.comments["repos/example/repo/issues/5/comments"]), 1)

    def test_unmanaged_sessions_and_delegate_member_do_not_fill_child_slots(self):
        self.core.dispatch(self.root["id"], "root-run", "Owner work",
                           spawn={"directory": "/runs/root", "machine": "m1", "agent": "codex"})
        self.core.tick()
        root_sid = self.store.run("root-run")["session_id"]
        self.assertTrue(self.hub.sessions[root_sid]["thinking"])
        self.hub.add_session("human", path="/human")["thinking"] = True
        member = self.hub.add_session("member", path="/runs/root")
        member["metadata"]["groupLeaderId"] = root_sid
        member["thinking"] = True
        child = self.bind_child(2)
        self.send_child(child)
        self.core.tick()
        self.assertEqual(self.store.run("run-2")["state"], "queued")
        self.assertIsNone(self.store.post("sys-queued-run-2"))

    def test_one_capacity_snapshot_and_local_sends_prevent_same_tick_overshoot(self):
        for number in range(2, 6):
            self.send_child(self.bind_child(number))
        self.hub.calls.clear()
        self.core.tick()
        self.assertEqual([self.store.run(f"run-{n}")["state"] for n in range(2, 6)],
                         ["queued", "queued", "queued", "pending"])
        self.assertEqual(sum(c[:2] == ("GET", "/api/sessions") for c in self.hub.calls), 1)
        self.assertEqual(sum(c[0] == "POST" and c[1].endswith("/messages") for c in self.hub.calls), 3)
        self.assertIsNotNone(self.store.post("sys-queued-run-5"))

    def test_failed_capacity_snapshot_is_not_repeated_in_same_tick(self):
        for number in (2, 3):
            self.send_child(self.bind_child(number))
        with patch.object(self.core.hapi, "sessions", side_effect=HubError("snapshot unavailable")) as snapshot:
            self.core.tick()
            self.assertEqual(snapshot.call_count, 1)
        self.assertEqual([self.store.run(f"run-{n}")["state"] for n in (2, 3)], ["pending", "pending"])
        self.assertIsNone(self.store.post("sys-queued-run-2"))
        self.assertIsNone(self.store.post("sys-queued-run-3"))
        self.core.tick()
        self.assertEqual([self.store.run(f"run-{n}")["state"] for n in (2, 3)], ["queued", "queued"])
