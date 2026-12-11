"""Recovery and closure seams, using native-shaped offline observations."""
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from v2.cli import main
from v2.controller import Controller
from v2.github_sync import GithubSync, route_event
from v2.hapi_client import HapiClient
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub


class AutomationRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.db = self.path / "ledger.sqlite"
        self.store = Store(self.db)
        self.addCleanup(self.store.close)
        self.clock = Clock()
        sleep = patch("v2.controller.time.sleep", side_effect=lambda delay: self.clock.advance(round(delay * 1000)))
        sleep.start()
        self.addCleanup(sleep.stop)
        self.hub, self.gh = FakeHub(self.clock), FakeGh()
        self.github = GithubSync(self.store, self.gh)
        self.core = Controller(self.store, HapiClient(self.hub), self.github, clock=self.clock,
                               task_root=self.path / "tasks", project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")["id"]
        self.gh.add_issue(1, "Root")
        self.spawn = {"machine": "m1", "directory": "/runs/one", "agent": "codex"}

    def child(self, number, kind="worktree_coder"):
        task = self.core.add_task("example/repo", number, parent=self.root, kind=kind, title="Child")
        self.gh.add_issue(number, task["title"])
        return task["id"]

    def dispatch_root(self):
        self.core.dispatch(self.root, "one", "Work", spawn=self.spawn)
        self.core.tick()
        return self.store.run("one")

    def test_writer_directory_blocks_nonterminal_runs_and_releases_terminal_runs(self):
        first, second = self.child(2), self.child(3)
        self.core.dispatch(first, "one", "Work", spawn=self.spawn)
        self.store.conn.execute("CREATE UNIQUE INDEX spawn_directory ON runs(directory) WHERE spawn IS NOT NULL")
        with Store(self.db) as reopened:
            self.assertIsNone(reopened.conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND name='spawn_directory'").fetchone())
            for state in ("pending", "spawning", "needs-human", "queued", "invoked", "recovering"):
                reopened.set_run("one", state=state)
                with self.subTest(state=state), self.assertRaisesRegex(ValueError, "active worktree_coder"):
                    reopened.reserve_dispatch(second, "two", "Work", spawn=self.spawn)
            reopened.set_run("one", state="settled")
            reopened.reserve_dispatch(second, "two", "Work", spawn=self.spawn)
            reopened.finish_close(second, stopped=False)
            reopened.reserve_dispatch(self.child(4), "three", "Work", spawn=self.spawn)

    def test_child_writer_collision_recovers_same_child_after_unstarted_close(self):
        busy = self.child(2)
        self.core.dispatch(busy, "busy", "Work", spawn=self.spawn)
        self.store.set_run("busy", state="needs-human", detail="not started")
        request = dict(title="Fix", body="Scope", dispatch={
            "run_id": "child", "spawn": self.spawn, "prompt": "Code"})
        self.core.reserve_child(self.root, "writer-op", "worktree_coder", **request)
        self.core.tick()
        record = self.store.child_op("writer-op")
        self.assertEqual(record["state"], "waiting")
        child = record["child"]
        self.assertIsNone(self.store.run("child"))
        self.assertEqual(self.core.reserve_child(self.root, "writer-op", "worktree_coder", **request), record)
        self.core.close(busy)
        self.core.tick()
        self.core.tick()
        self.assertEqual(self.store.child_op("writer-op")["state"], "done")
        self.assertEqual(self.store.child_op("writer-op")["child"], child)
        self.assertEqual(self.store.run("child")["task_id"], child)
        self.assertEqual(sum(method == "POST" and path == "repos/example/repo/issues"
                             for method, path, *_ in self.gh.calls), 1)
        self.assertEqual(sum(path.endswith("/spawn") for _, path, *_ in self.hub.calls), 1)

    def test_unstarted_needs_human_reservation_closes_without_gate_or_native_io(self):
        child = self.child(2)
        self.core.dispatch(child, "one", "Work", spawn=self.spawn)
        self.store.set_run("one", state="needs-human", detail="admission rejected")
        self.core.close(child)
        self.core.tick()
        self.assertEqual(self.store.task(child)["state"], "closed")
        self.assertEqual(self.store.run("one")["state"], "closed")
        self.assertIsNone(self.store.run("one")["stopped_at"])
        self.assertEqual(self.hub.calls, [])
        self.core.dispatch(self.child(3), "two", "Work", spawn=self.spawn)

    def test_attempted_spawn_without_identity_still_cannot_close(self):
        child = self.child(2)
        self.core.dispatch(child, "one", "Work", spawn=self.spawn)
        self.store.set_run("one", state="needs-human", attempted_at=self.clock())
        self.core.close(child, facts={"published": True})
        self.core.tick()
        self.assertEqual(self.store.task(child)["state"], "closing")
        self.assertIn("spawn identity unresolved", self.store.task(child)["detail"])

    def test_reconcile_needs_human_delivery_to_completion_without_native_mutation(self):
        run = self.dispatch_root()
        self.hub.invoke(run["session_id"], run["dispatch_local_id"])
        self.hub.end(run["session_id"])
        self.store.set_run("one", state="needs-human", detail="previous delivery ambiguity")
        count = len(self.hub.calls)
        self.assertEqual(self.core.reconcile_run("one")["state"], "settled")
        self.assertEqual(self.core.reconcile_run("one")["state"], "settled")
        calls = self.hub.calls[count:]
        self.assertTrue(all(method == "GET" or path.endswith("/queued-state")
                            for method, path, *_ in calls))
        self.assertEqual(sum(path.endswith("/messages") for _, path, *_ in self.hub.calls), 1)
        self.assertIsNone(self.store.get_kv("owner-retry:one"))

    def test_reconcile_preserves_ambiguous_delivery_and_rejects_unstarted_run(self):
        self.core.dispatch(self.root, "one", "Work", spawn=self.spawn)
        with self.assertRaisesRegex(ValueError, "no native dispatched input"):
            self.core.reconcile_run("one")
        self.core.tick()
        run = self.store.run("one")
        self.hub.states[run["session_id"]]["indeterminateLocalIds"] = [run["dispatch_local_id"]]
        self.store.set_run("one", state="needs-human")
        self.assertEqual(self.core.reconcile_run("one")["state"], "needs-human")
        with self.assertRaisesRegex(ValueError, "unknown run"):
            self.core.reconcile_run("missing")

    def reconcile_racing_close(self, *, after_update):
        run = self.dispatch_root()
        self.hub.invoke(run["session_id"], run["dispatch_local_id"])
        self.hub.end(run["session_id"])
        self.store.set_run("one", state="needs-human")
        original = self.store.set_run
        raced = False

        def update(*args, **kwargs):
            nonlocal raced
            if not raced:
                raced = True
                if after_update:
                    result = original(*args, **kwargs)
                    self.store.finish_close(self.root, stopped=True)
                    return result
                self.store.finish_close(self.root, stopped=True)
            return original(*args, **kwargs)

        with patch.object(self.store, "set_run", side_effect=update):
            self.assertEqual(self.core.reconcile_run("one")["state"], "closed")
        self.assertEqual(self.store.run("one")["state"], "closed")

    def test_reconcile_preserves_close_that_wins_first_update(self):
        self.reconcile_racing_close(after_update=False)

    def test_reconcile_preserves_close_after_first_update(self):
        self.reconcile_racing_close(after_update=True)

    def test_explicit_reconcile_recovers_sticky_indeterminate_from_native_transcript(self):
        run = self.dispatch_root()
        sid, local_id = run["session_id"], run["dispatch_local_id"]
        self.hub.invoke(sid, local_id)
        self.hub.end(sid)
        self.hub.states[sid].update(indeterminateLocalIds=[local_id], invokedLocalMessages=[])
        self.core.tick()
        self.assertEqual(self.store.run("one")["state"], "needs-human")
        self.assertEqual(self.core.reconcile_run("one")["state"], "settled")
        self.assertEqual(self.hub.states[sid]["indeterminateLocalIds"], [local_id])
        self.assertEqual(sum(path.endswith("/messages") for _, path, *_ in self.hub.calls), 1)

    def test_explicit_reconcile_sticky_queue_rejects_conflicting_or_incomplete_evidence(self):
        run = self.dispatch_root()
        sid, local_id = run["session_id"], run["dispatch_local_id"]
        invocation = self.hub.invoke(sid, local_id)
        self.hub.end(sid)
        self.hub.states[sid].update(indeterminateLocalIds=[local_id], invokedLocalMessages=[])
        self.store.set_run("one", state="needs-human")
        for change in ("queued", "conflicting-invocation", "other-input", "epoch"):
            with self.subTest(change=change):
                original = json.loads(json.dumps(self.hub.states[sid]))
                self.hub.states[sid]["queuedLocalIds"] = [local_id] if change == "queued" else []
                if change == "conflicting-invocation":
                    self.hub.states[sid]["invokedLocalMessages"] = [
                        {"localId": local_id, "invokedAt": invocation + 1}]
                elif change == "other-input":
                    self.hub.add_message(sid, "user", "Other input", local_id="other", invoked=invocation)
                elif change == "epoch":
                    self.hub.epochs[sid] += 1
                self.assertEqual(self.core.reconcile_run("one")["state"], "needs-human")
                self.hub.states[sid] = original
                if change == "other-input":
                    self.hub.messages[sid].pop()

    def test_parked_recovery_does_not_claim_abort_stop_or_allow_new_generation(self):
        run = self.dispatch_root()
        sid, local_id = run["session_id"], run["dispatch_local_id"]
        self.hub.invoke(sid, local_id)
        self.hub.end(sid, active=False)
        self.hub.states[sid].update(indeterminateLocalIds=[local_id], invokedLocalMessages=[])
        self.store.set_run("one", state="needs-human", detail="native delivery is indeterminate")
        self.core.park(self.root)
        self.core.tick()
        detail = self.store.task(self.root)["detail"]
        self.assertIn("abort/turn stop unconfirmed", detail)
        count = len(self.hub.calls)
        self.assertEqual(self.core.reconcile_run("one")["state"], "settled")
        self.assertEqual(self.core.reconcile_run("one")["state"], "settled")
        self.assertEqual(self.store.task(self.root)["state"], "parked")
        self.assertEqual(self.store.task(self.root)["detail"], detail)
        self.assertIsNone(self.store.run("one")["stopped_at"])
        with self.assertRaisesRegex(ValueError, "not open for a new generation"):
            self.core.dispatch(self.root, "replacement", "Work", spawn=self.spawn)
        self.assertTrue(all(method == "GET" or path.endswith("/queued-state")
                            for method, path, *_ in self.hub.calls[count:]))
        self.assertEqual(sum(path.endswith("/spawn") for _, path, *_ in self.hub.calls), 1)
        self.assertEqual(sum(path.endswith("/messages") for _, path, *_ in self.hub.calls), 1)

    def test_cli_reconcile_uses_hapi_readback_without_send(self):
        self.dispatch_root()
        common = ["--db", str(self.db), "--hub", "http://fake.invalid", "reconcile-run", "one"]
        count = len(self.hub.calls)
        with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": "fixture-only"}), \
                patch("v2.cli.HttpTransport", return_value=self.hub), patch("v2.cli.Gh", return_value=self.gh), \
                contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(main(common), 0)
        self.assertEqual(json.loads(output.getvalue())["state"], "queued")
        self.assertTrue(all(method == "GET" or path.endswith("/queued-state")
                            for method, path, *_ in self.hub.calls[count:]))

    def test_bot_closed_existing_task_syncs_package_without_admission_or_input(self):
        for actor in ("cocoDB-bot", "app[bot]"):
            for kind in ("issue", "comment"):
                event = {"actor": actor, "actor_type": "Bot", "kind": kind, "issue_state": "open"}
                for exists in (False, True):
                    self.assertEqual(route_event(event, exists=exists).action, "ignore")
        issue = self.gh.issues[1]
        self.gh.close_issue(1, actor="cocoDB-bot")
        event = {"key": "closed:1", "repo": "example/repo", "number": 1, "kind": "closed",
                 "actor": "cocoDB-bot", "actor_type": "Bot", "issue_state": "closed"}
        self.assertEqual(route_event(event, exists=False).action, "ignore")
        self.store.record_event(event)
        self.core.tick()
        self.assertEqual(self.store.task(self.root)["state"], "closed")
        directory = Path(self.store.task(self.root)["metadata"]["task_directory"])
        package = json.loads((directory / "context.json").read_text())
        self.assertEqual(package["tasks"][0]["state"], "closed")
        raw = json.loads((directory / package["tasks"][0]["snapshot"]["path"]).read_text())
        self.assertEqual(raw["issue"]["state"], "closed")
        self.assertEqual(self.store.runs(), [])
        self.assertEqual(self.hub.calls, [])

    def test_reconcile_issue_close_repairs_done_ignored_event_without_hapi(self):
        snapshot = self.gh.close_issue(1, actor="cocoDB-bot")
        event = {"key": "closed:old", "repo": "example/repo", "number": 1, "kind": "closed",
                 "actor": "cocoDB-bot", "issue_state": "closed", "issue_snapshot": snapshot}
        self.store.record_event(event)
        self.store.set_event(event, state="done", detail="bot output is not input", task_id=self.root)
        args = ["--db", str(self.db), "--task-root", str(self.path / "tasks"),
                "reconcile-issue-close", self.root]
        with patch("v2.cli.Gh", return_value=self.gh), patch("v2.cli.HttpTransport") as transport:
            for _ in range(2):
                with contextlib.redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(main(args), 0)
                self.assertEqual(json.loads(output.getvalue())["state"], "closing")
            transport.assert_not_called()
        self.core.tick()
        self.assertEqual(self.store.task(self.root)["state"], "closed")
        package = json.loads((Path(self.store.task(self.root)["metadata"]["task_directory"]) / "context.json").read_text())
        self.assertEqual(package["tasks"][0]["state"], "closed")
        self.assertEqual(self.store.events()[0]["detail"], "bot output is not input")
        self.assertEqual(self.store.runs(), [])
        self.assertEqual(self.hub.calls, [])

    def test_stale_closed_event_and_explicit_repair_do_not_close_reopened_issue(self):
        snapshot = self.gh.close_issue(1, actor="cocoDB-bot")
        event = {"key": "closed:old", "repo": "example/repo", "number": 1, "kind": "closed",
                 "actor": "cocoDB-bot", "issue_state": "closed", "issue_snapshot": snapshot}
        self.store.record_event(event)
        self.gh.issues[1].update(state="open", closed_at=None, closed_by=None)
        self.core.tick()
        self.assertEqual(self.store.task(self.root)["state"], "open")
        self.assertEqual(self.store.events()[0]["state"], "done")
        self.assertIn("no longer closed", self.store.events()[0]["detail"])
        with self.assertRaisesRegex(ValueError, "no longer closed"):
            self.core.reconcile_issue_close(self.root)
        self.gh.close_issue(1, at="2026-12-11T01:00:00Z")
        self.core._route(event)
        self.assertEqual(self.store.task(self.root)["state"], "open")
        self.assertIn("closure changed", self.store.events()[0]["detail"])
        self.core.reconcile_issue_close(self.root)
        self.assertEqual(self.store.task(self.root)["state"], "closing")

    def test_waiting_close_event_rechecks_current_state_after_reopen(self):
        self.dispatch_root()
        snapshot = self.gh.close_issue(1)
        event = {"key": "closed:waiting", "repo": "example/repo", "number": 1, "kind": "closed",
                 "actor": "oodavy41", "issue_state": "closed", "issue_snapshot": snapshot}
        self.store.record_event(event)
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "waiting")
        self.gh.issues[1].update(state="open", closed_at=None, closed_by=None)
        self.core.tick()
        self.assertEqual(self.store.events()[0]["state"], "done")
        self.assertEqual(self.store.task(self.root)["state"], "open")
        self.assertFalse(any(path.endswith("/archive") for _, path, *_ in self.hub.calls))
        self.assertEqual(len(self.store.runs()), 1)
        self.assertEqual(sum(path.endswith("/messages") for _, path, *_ in self.hub.calls), 1)
        count = len(self.gh.calls)
        with self.assertRaisesRegex(ValueError, "unknown Issue"):
            self.core.reconcile_issue_close("example/repo#99")
        self.assertEqual(len(self.gh.calls), count)

    def test_child_create_collision_prefix_is_effective_and_idempotent(self):
        second_root = self.core.add_task("example/repo", 10, title="Other root")["id"]
        common = ["--no-project-roots-strict", "--db", str(self.db), "child-create"]
        tail = ["--op", "manual", "--kind", "manual_attached", "--title", "Human", "--body", "Scope"]
        with patch("v2.cli.Gh", return_value=self.gh):
            for root, expected in ((self.root, "manual"), (second_root, "10-manual"),
                                   (second_root, "10-manual")):
                with contextlib.redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(main(common + [root] + tail), 0)
                self.assertEqual(json.loads(output.getvalue())["op"], expected)
        self.assertEqual(len(self.store.child_ops()), 2)
        self.assertEqual(self.store.child_op("manual")["request"]["parent"], self.root)
        self.assertEqual(self.store.child_op("10-manual")["request"]["parent"], second_root)
        self.assertEqual(self.gh.calls, [])

    def test_optional_vault_hook_absent_or_disabled_is_a_noop(self):
        task = self.store.set_task(self.root, state="closed", metadata={"vault_task": "/vault/task/README.md"})
        with patch("v2.controller.CLOSE_LIFECYCLE_SCRIPT", self.path / "missing"), \
                patch("v2.controller.threading.Thread") as thread:
            self.core._vault_close_lifecycle(task)
            thread.assert_not_called()
        script = self.path / "close_task_lifecycle.py"
        script.touch()
        with patch("v2.controller.CLOSE_LIFECYCLE_SCRIPT", script), \
                patch.dict(os.environ, {"COCODB_CLOSE_LIFECYCLE": "0"}), \
                patch("v2.controller.threading.Thread") as thread:
            self.core._vault_close_lifecycle(task)
            thread.assert_not_called()
        self.assertEqual(self.store.task(self.root)["state"], "closed")

    def test_optional_vault_hook_is_nonblocking_idempotent_and_logs_failure(self):
        script = self.path / "close_task_lifecycle.py"
        script.touch()
        task = self.store.task(self.root)
        self.store.set_task(self.root, metadata={**task["metadata"], "vault_task": "/vault/task/README.md"})
        with patch("v2.controller.CLOSE_LIFECYCLE_SCRIPT", script), \
                patch.dict(os.environ, {"COCODB_CLOSE_LIFECYCLE": "1"}), \
                patch("v2.controller.threading.Thread") as thread, \
                patch("v2.controller.subprocess.run", return_value=subprocess.CompletedProcess([], 2)) as run:
            self.core.close(self.root)
            self.core.tick()
            self.assertEqual(self.store.task(self.root)["state"], "closed")
            thread.return_value.start.assert_called_once()
            run.assert_not_called()  # close did not wait for the worker
            self.core.tick()
            thread.assert_called_once()
            invoke = thread.call_args.kwargs["target"]
            with self.assertLogs("v2.controller", level="WARNING") as logs:
                invoke()
            self.assertIn("exit 2", logs.output[0])
            run.assert_called_once_with([sys.executable, str(script), "/vault/task/README.md"],
                                        capture_output=True, timeout=60, check=False)
            with patch("v2.controller.subprocess.run", side_effect=OSError("fixture")):
                with self.assertLogs("v2.controller", level="WARNING"):
                    invoke()
            self.assertEqual(self.store.task(self.root)["state"], "closed")
