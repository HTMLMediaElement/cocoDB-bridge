"""End-to-end controller/ledger/GitHub Quote routing, with no real services."""
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from v2.advisor.base import AdvisorAnswer, AdvisorTopic, AuthRequiredError
from v2.advisor.hapi_agy import HapiAgyBackend
from v2.advisor.opus_claude import OpusClaudeBackend, OpusCursorBackend
from v2.advisor.selector import AdvisorSelector
from v2.cli import advisor_selector, main
from v2.controller import Controller
from v2.github_sync import GithubSync, advisor_metadata
from v2.hapi_client import HapiClient
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub

CHAT = "neon-fixture"
TOPIC = AdvisorTopic("Decision", "Owner package", "Choose A or B?")


class AdvisorRoutingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name) / "ledger.sqlite")
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.hub, self.gh = FakeHub(self.clock), FakeGh()
        self.github = GithubSync(self.store, self.gh)
        self.web = Mock()
        self.web.start.return_value = (CHAT, AdvisorAnswer("Initial advice", ("local evidence",)))
        self.web.reply.return_value = AdvisorAnswer("Follow-up advice")
        self.web.close.return_value = True
        self.opus = Mock()
        self.opus.start.return_value = ("opus-fixture", AdvisorAnswer("Backup advice"))
        self.opus.close.return_value = True
        self.selector = AdvisorSelector((HapiAgyBackend(self.web),
                                         OpusCursorBackend(self.opus)))
        self.core = self.controller()
        self.root = self.core.add_task("example/repo", 1, title="Root")["id"]
        self.child = self.core.add_task("example/repo", 2, title="Advice", parent=self.root,
                                       kind="advisor")["id"]

    def controller(self):
        return Controller(self.store, HapiClient(self.hub), self.github, clock=self.clock,
                          advisors=self.selector, project_roots_strict=False)

    def start(self):
        run = self.core.advisor_start(self.child, "neon-first", TOPIC, priority=("hapi_agy",))
        self.assertEqual(run["state"], "pending")
        self.web.start.assert_not_called()
        self.core.tick()
        self.assertEqual(self.store.run("neon-first")["state"], "settled")
        self.assertEqual(self.store.run("neon-first")["detail"],
                         "advisor reply correlated; Owner forwards and summarizes only")
        self.assertEqual(self.store.origin(self.child)["session_id"], CHAT)
        return self.github.comments(self.root)[0]

    def settle_native(self, run_id):
        run = self.store.run(run_id)
        self.hub.invoke(run["session_id"], run["dispatch_local_id"])
        self.hub.end(run["session_id"], reply="Native advisor decision")
        self.core.tick()
        self.clock.advance(1000)
        self.core.tick()
        self.assertEqual(self.store.run(run_id)["state"], "settled")

    def owner(self):
        self.core.dispatch(self.root, "owner", "Owner context",
                           spawn={"directory": "/runs/owner", "machine": "m1", "agent": "codex"})
        self.core.tick()
        self.settle_native("owner")

    def quote(self, key, body):
        self.store.record_event({"repo": "example/repo", "number": 1, "key": key, "kind": "comment",
                                 "actor": "oodavy41", "body": body})
        self.core.tick()
        self.core.tick()
        return self.store.events()[-1]

    def test_quote_pins_advisor_session_and_closed_quote_only_dispatches_owner(self):
        self.owner()
        original = self.start()
        self.assertEqual(advisor_metadata(original["body"]),
                         {"advisor": "neon", "backend": "hapi_agy", "session": CHAT})
        # Simulate fresh controller process after the previous turn ended.
        self.core = self.controller()
        result = self.quote("comment:50", "> Initial advice\n\nWhy?")
        self.assertEqual(result["state"], "done")
        self.web.reply.assert_called_once_with(CHAT, "Why?")
        comments = self.github.comments(self.root)
        self.assertEqual(len(comments), 2)
        self.assertIn("Follow-up advice", comments[1]["body"])
        self.assertEqual(advisor_metadata(comments[1]["body"])["session"], CHAT)
        self.assertEqual(len(self.store.runs(self.child)), 2)
        native_sends = [call for call in self.hub.calls if call[0] == "POST" and call[1].endswith("/messages")]
        self.assertEqual(len(native_sends), 1)

        self.web.close.return_value = False
        self.core.advisor_close(self.child, "task/runs/advisor-handoff.md")
        self.core.tick()
        self.assertEqual(self.store.task(self.child)["state"], "closing")
        self.assertIsNone(self.store.origin(self.child)["stopped_at"])
        self.assertTrue(all(advisor_metadata(c["body"]).get("status") != "closed"
                            for c in self.github.comments(self.root)))
        self.web.close.return_value = True
        self.core.tick()
        self.assertEqual(self.store.task(self.child)["state"], "closed")
        self.assertIsNotNone(self.store.origin(self.child)["stopped_at"])
        self.assertTrue(all(advisor_metadata(c["body"]).get("status") == "closed"
                            for c in self.github.comments(self.root)))
        event = self.quote("comment:51", "> Initial advice\n\nNew question?")
        self.assertEqual(event["state"], "waiting")
        self.assertEqual(event["task_id"], self.root)
        native_sends = [call for call in self.hub.calls if call[0] == "POST" and call[1].endswith("/messages")]
        self.assertEqual(len(native_sends), 2)
        self.assertEqual(native_sends[-1][1], "/api/sessions/s1/messages")
        self.assertIn("new generation", native_sends[-1][2]["text"])
        self.web.reply.assert_called_once()
        self.assertFalse(any("/archive" in call[1] for call in self.hub.calls))

    def test_mismatched_backend_role_session_never_routes(self):
        self.start()
        for i, (advisor, backend, sid) in enumerate((
                ("neon", "webui_playwright", CHAT), ("opus", "hapi_agy", CHAT),
                ("neon", "unknown_backend", CHAT), ("neon", "hapi_agy", "other-fixture"),
                ("neon", "agy", CHAT))):
            self.gh.add_comment(1, f"Other advice {i}\n<!-- advisor={advisor} backend={backend} session={sid} -->",
                                ident=200 + i)
            event = self.quote(f"comment:{200+i}", f"> Other advice {i}\n\nWhy?")
            self.assertEqual(event["state"], "needs-human", (advisor, backend, sid))
        self.web.reply.assert_not_called()
        self.assertEqual(len(self.store.runs(self.child)), 1)
        self.assertFalse(any(call[0] == "POST" for call in self.hub.calls))

    def test_quote_command_collision_routes_as_question_after_2b_delta(self):
        self.start()
        event = self.quote("comment:60", "> Initial advice\n\n/agent close")
        self.assertEqual(event["state"], "done")
        self.web.reply.assert_called_once_with(CHAT, "/agent close")
        self.assertEqual(self.store.task(self.root)["state"], "open")

    def test_no_replay_or_fallback_when_start_result_lost_or_auth_required(self):
        self.web.start.side_effect = AuthRequiredError("manual login", submitted=False)
        self.core.advisor_start(self.child, "auth", TOPIC, priority=("hapi_agy",))
        self.core.tick()
        self.core.tick()
        failed = self.store.run("auth")
        self.assertEqual(failed["state"], "needs-human")
        self.assertIn("auth_required", failed["detail"])
        self.assertIsNone(failed["attempted_at"])
        self.web.start.assert_called_once()
        self.assertFalse(any(c[0] == "POST" for c in self.hub.calls))
        # A known pre-send failure can be explicitly closed after handoff.
        self.core.advisor_close(self.child, "owner-handoff")
        self.core.tick()
        self.assertEqual(self.store.task(self.child)["state"], "closed")
        self.web.start.side_effect = TimeoutError("lost response")
        self.core.advisor_start(self.child, "lost", TOPIC, priority=("hapi_agy",))
        self.core.tick()
        self.core.tick()
        failed = self.store.run("lost")
        self.assertEqual(failed["state"], "needs-human")
        self.assertIsNotNone(failed["attempted_at"])
        self.assertEqual(self.web.start.call_count, 2)
        self.core.advisor_close(self.child, "owner-handoff")
        self.core.tick()
        self.assertEqual(self.store.task(self.child)["state"], "closing")
        self.opus.start.assert_not_called()

    def test_restart_after_result_write_before_binding_does_not_send_again(self):
        self.core.advisor_start(self.child, "first", TOPIC, priority=("hapi_agy",))
        with patch.object(self.store, "bind_session", side_effect=SystemExit("simulated restart")):
            with self.assertRaises(SystemExit):
                self.core.tick()
        self.assertEqual(self.store.run("first")["state"], "spawning")
        self.assertIn("advisor_reply", self.store.run("first")["evidence"])
        self.core = self.controller()
        self.core.tick()
        self.assertEqual(self.store.origin(self.child)["session_id"], CHAT)
        self.assertEqual(self.store.run("first")["state"], "settled")
        self.web.start.assert_called_once()
        self.assertEqual(len(self.github.comments(self.root)), 1)

    def test_new_generation_cannot_rebind_previous_closed_session(self):
        self.start()
        self.core.advisor_close(self.child, "handoff")
        self.core.tick()
        self.assertEqual(self.store.task(self.child)["state"], "closed")
        self.core.advisor_start(self.child, "second", TOPIC, priority=("hapi_agy",))
        self.core.tick()
        self.assertEqual(self.store.run("second")["state"], "needs-human")
        self.assertIsNone(self.store.run("second")["session_id"])
        self.assertEqual(len(self.github.comments(self.root)), 1)

    def test_default_native_and_explicit_opus_escalation(self):
        self.core.advisors = AdvisorSelector((HapiAgyBackend(None), OpusCursorBackend(None)))
        spec = {"directory": "/runs/neon-native", "machine": "m1", "agent": "agy"}
        run = self.core.advisor_start(self.child, "native", TOPIC, spawn=spec)
        self.assertEqual(run["spawn"]["_advisor"]["backend"], "hapi_agy")
        self.core.tick()
        spawn = next(call[2] for call in self.hub.calls if call[1].endswith("/spawn"))
        self.assertEqual(spawn["agent"], "agy")
        self.assertNotIn("_advisor", spawn)
        self.settle_native("native")
        comment = self.github.comments(self.root)[0]
        self.assertEqual(advisor_metadata(comment["body"])["backend"], "hapi_agy")
        self.assertIn("Native advisor decision", comment["body"])
        self.web.start.assert_not_called()
        self.opus.start.assert_not_called()
        self.core.advisor_close(self.child, "handoff")
        self.hub.archive_mode = "inactive"
        self.core.tick()
        self.assertNotIn("status=closed", self.github.comments(self.root)[0]["body"])
        self.hub.archive_mode = "already"
        self.core.tick()
        self.assertEqual(self.store.task(self.child)["state"], "closing")
        self.assertNotIn("status=closed", self.github.comments(self.root)[0]["body"])
        self.hub.archive_mode = "ok"
        self.core.tick()
        self.assertEqual(self.store.task(self.child)["state"], "closed")
        self.assertIn("status=closed", self.github.comments(self.root)[0]["body"])
        self.core.advisors = self.selector
        self.core.advisor_start(self.child, "backup", AdvisorTopic("Upgrade", "Neon handoff", "Decide?"),
                                backup=True)
        self.core.tick()
        self.opus.start.assert_called_once()
        self.assertEqual(advisor_metadata(self.github.comments(self.root)[1]["body"])["advisor"], "opus")

    def test_advisor_reply_and_dispatch_share_three_turn_cap(self):
        self.start()
        self.core.advisor_reply(self.child, "reply-two", "Why?")
        self.core.tick()
        self.core.dispatch(self.child, "dispatch-three", "Last question")
        self.core.tick()
        self.assertEqual(self.store.run("dispatch-three")["state"], "settled")
        self.assertEqual(self.core.advisor_reply(self.child, "reply-two", "Why?"),
                         self.store.run("reply-two"))
        self.assertEqual(self.core.dispatch(self.child, "dispatch-three", "Last question"),
                         self.store.run("dispatch-three"))
        for submit in (self.core.advisor_reply, self.core.dispatch):
            with self.assertRaisesRegex(ValueError, "3 轮对话上限.*换代或结单"):
                submit(self.child, "four", "One more?")
        self.assertIsNone(self.store.run("four"))
        self.assertEqual(len(self.store.runs(self.child)), 3)

    def test_native_opus_uses_cursor_and_legacy_ledger_stays_pinned(self):
        self.core.advisors = advisor_selector()
        run = self.core.advisor_start(self.child, "cursor-opus", TOPIC, backup=True,
                                     spawn={"agent": "cursor", "machine": "m1", "directory": "/runs/opus"})
        self.assertEqual(run["spawn"]["_advisor"]["backend"], "opus_cursor")
        self.core.tick()
        self.settle_native("cursor-opus")
        spawn = next(call[2] for call in self.hub.calls if call[1].endswith("/spawn"))
        self.assertEqual(spawn["agent"], "cursor")
        self.assertEqual(spawn["permissionMode"], "plan")
        self.assertNotIn("yolo", spawn)
        self.assertNotIn("effort", spawn)
        self.assertNotIn("modelReasoningEffort", spawn)
        self.assertEqual(advisor_metadata(self.github.comments(self.root)[0]["body"])["backend"], "opus_cursor")

        # A pre-upgrade ledger is read with its original backend, never migrated.
        legacy = self.core.add_task("example/repo", 3, parent=self.root, kind="advisor")["id"]
        from v2.advisor.routing import make_plan, session_for
        from v2.advisor.base import advisor_prompt
        self.store.reserve_dispatch(legacy, "legacy", advisor_prompt(TOPIC, TOPIC.question), spawn={
            "agent": "claude", "machine": "m1", "directory": "/runs/legacy",
            "_advisor": make_plan(OpusClaudeBackend(None), TOPIC)}, at=self.clock())
        self.core.tick()
        self.settle_native("legacy")
        session = session_for(self.store.origin(legacy))
        self.assertEqual(self.core.advisors.for_session(session).backend_id, "opus_claude")
        self.core.advisor_reply(legacy, "legacy-two", "Continue")
        self.core.tick()
        self.settle_native("legacy-two")
        self.assertEqual(session_for(self.store.origin(legacy)).metadata.backend, "opus_claude")


class AdvisorCliTests(unittest.TestCase):
    def test_advisor_escalate_cli_routes_to_cursor(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "ledger.sqlite")
            with Store(db) as store:
                store.add_task("example/repo", 1)
                store.add_task("example/repo", 2, parent="example/repo#1", kind="advisor")
            with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": "fixture-only"}), \
                    patch("v2.cli.HttpTransport", return_value=FakeHub(Clock())), \
                    patch("v2.cli.Gh", return_value=FakeGh()), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(["--no-project-roots-strict", "--db", db, "--hub", "http://fake.invalid", "advisor-escalate",
                                       "example/repo#2", "--run-id", "upgrade", "--subject", "Decision",
                                       "--context", "Handoff", "--question", "Choose?", "--spawn-json",
                                       json.dumps({"agent": "cursor", "machine": "m1", "directory": "/runs/opus"})]), 0)
            with Store(db) as store:
                spawn = store.run("upgrade")["spawn"]
                self.assertEqual(spawn["agent"], "cursor")
                self.assertEqual(spawn["_advisor"]["backend"], "opus_cursor")

    def test_retired_health_command_is_rejected_before_ledger_setup(self):
        with patch("v2.cli.Store") as store, contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                main(["advisor-health"])
            store.assert_not_called()

    def test_owner_cli_advisor_intents_and_tick(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "ledger.sqlite")
            with Store(db) as store:
                store.add_task("example/repo", 1, title="Root")
            web = Mock()
            web.start.return_value = (CHAT, AdvisorAnswer("Decision"))
            web.reply.return_value = AdvisorAnswer("Second")
            web.close.return_value = True
            selector = AdvisorSelector((HapiAgyBackend(web),))
            hub, gh = FakeHub(Clock()), FakeGh()
            gh.add_issue(1, "Root")
            gh.add_issue(2, "[adv] Topic")
            common = ["--db", db, "--hub", "http://fake.invalid"]
            with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": "fixture-only"}), \
                    patch("v2.cli.advisor_selector", return_value=selector), \
                    patch("v2.cli.HttpTransport", return_value=hub), patch("v2.cli.Gh", return_value=gh), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(common + ["child-attach", "example/repo#1", "example/repo#2",
                                                "--kind", "advisor", "--op", "link-advisor"]), 0)
                self.assertEqual(gh.calls, [])
                self.assertEqual(main(common + ["tick"]), 0)
                self.assertEqual(main(common + ["advisor-start", "example/repo#2", "--parent", "example/repo#1",
                                               "--title", "Topic", "--run-id", "one", "--subject", "Decision",
                                               "--context", "Owner package", "--question", "Choose?",
                                               "--priority", "hapi_agy"]), 0)
                web.start.assert_not_called()
                self.assertEqual(main(common + ["tick"]), 0)
                web.start.assert_called_once()
                self.assertEqual(main(common + ["advisor-reply", "example/repo#2", "--run-id", "two",
                                               "--question", "Why?"]), 0)
                web.reply.assert_not_called()
                self.assertEqual(main(common + ["tick"]), 0)
                web.reply.assert_called_once_with(CHAT, "Why?")
                self.assertEqual(main(common + ["advisor-close", "example/repo#2",
                                               "--handoff-path", "task/handoff"]), 0)
                web.close.assert_not_called()
                self.assertEqual(main(common + ["tick"]), 0)
                web.close.assert_called_once_with(CHAT)
            with Store(db) as store:
                self.assertEqual(store.task("example/repo#2")["state"], "closed")
                self.assertTrue(all(post["state"] == "posted" for post in store.posts()))
