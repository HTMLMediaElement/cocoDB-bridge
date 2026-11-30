import tempfile
import unittest
from pathlib import Path

from v2.controller import Controller
from v2.github_sync import GithubSync
from v2.hapi_client import HapiClient
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub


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
                               clock=self.clock, max_thinking=1)
        self.root = self.core.add_task("example/repo", 1, title="Root")
        self.spawn = {"directory": "/runs/root", "machine": "m1", "agent": "codex",
                      "model": "resolved-model", "modelReasoningEffort": "max"}

    def dispatch(self, task=None, run="one", spawn=None):
        return self.core.dispatch((task or self.root)["id"], run, "Owner-decided work", spawn=spawn)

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
            controller = Controller(reopened, HapiClient(self.hub), GithubSync(reopened, self.gh), clock=self.clock)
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
        self.assertTrue(self.hub.sessions["manual"]["active"])
        self.assertFalse(any("/archive" in c[1] for c in self.hub.calls))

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
        origin = self.store.origin(self.root["id"])
        self.assertEqual(self.store.task(self.root["id"])["state"], "closed")
        self.assertIsNotNone(origin["stopped_at"])
        self.assertIsNone(origin["reclaim_result"])

    def test_concurrency_counts_only_thinking(self):
        self.hub.add_session("busy")["thinking"] = True
        self.hub.add_session("idle1", path="/idle1")
        self.hub.add_session("idle2", path="/idle2")
        self.dispatch(spawn=self.spawn)
        self.core.tick()
        self.assertEqual(self.store.run("one")["state"], "pending")
        self.assertIn("thinking", self.store.run("one")["detail"])
        self.hub.sessions["busy"]["thinking"] = False
        self.core.tick()
        self.assertEqual(self.store.run("one")["state"], "queued")

    def test_control_event_admission_dedup_and_followup(self):
        event = {"key": "comment:10", "repo": "example/repo", "number": 2,
                 "kind": "comment", "actor": "oodavy41", "body": "/agent start"}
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
        self.assertEqual(self.store.events()[-1]["state"], "done")
        self.assertEqual(len(self.store.runs(self.root["id"])), 2)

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
        core = Controller(self.store, HapiClient(self.hub), self.github, task_root=root_path)
        root = core.add_task("example/repo", 10, title="Root")
        child = core.add_task("example/repo", 11, title="Work", kind="host_ops", parent=root["id"])
        self.assertEqual(root["metadata"]["task_directory"], child["metadata"]["task_directory"])
        self.assertTrue((Path(root["metadata"]["task_directory"]) / "runs").is_dir())
        self.assertEqual(child["title"], "[ops] Work")
