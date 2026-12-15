"""Shutdown admission, generation fencing and retry costs on native-shaped fixtures."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from v2.cli import annotate
from v2.controller import Controller
from v2.github_sync import GithubSync
from v2.hapi_client import HapiClient, HubError
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub


class CloseSafetyTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "ledger.sqlite"
        self.store = Store(self.path)
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.hub, self.gh = FakeHub(self.clock), FakeGh()
        self.core = Controller(self.store, HapiClient(self.hub), GithubSync(self.store, self.gh),
                               clock=self.clock, project_roots_strict=False)
        self.root = self.core.add_task("example/repo", 1, title="Root")["id"]
        self.gh.add_issue(1, "Root")

    def bind(self, task, rid):
        spec = {"machine": "m1", "directory": "/runs/" + rid, "agent": "codex"}
        self.store.reserve_dispatch(task, rid, "Work", spawn=spec, at=self.clock())
        self.store.begin_spawn(rid, at=self.clock())
        self.store.bind_session(rid, rid)
        self.store.set_run(rid, state="settled")
        self.hub.add_session(rid, path=spec["directory"])

    def test_annotate_interleaved_with_external_close_preserves_reopen_check(self):
        self.bind(self.root, "one")
        self.gh.close_issue(1)
        with Store(self.path) as writer:
            merge = writer.patch_metadata

            def interleave(key, fields):
                # After annotate's validation and before its write transaction.
                self.core.reconcile_issue_close(key)
                return merge(key, fields)

            with patch.object(writer, "patch_metadata", side_effect=interleave):
                annotate(writer, self.root, Path("/vault/task"))
        task = self.store.task(self.root)
        self.assertEqual(task["metadata"]["github_close"]["origin_id"], "one")
        self.assertEqual(task["metadata"]["vault_task"], "/vault/task")
        self.gh.issues[1].update(state="open", closed_at=None, closed_by=None)
        self.core.tick()
        self.assertIn("no longer closed", self.store.task(self.root)["detail"])
        self.assertEqual(self.hub.calls, [])

    def test_reconciliation_and_stale_close_cannot_stop_next_generation(self):
        self.bind(self.root, "one")
        self.gh.close_issue(1)
        pending = self.core.reconcile_issue_close(self.root)
        read = self.core.github.closed_issue

        def interleave(key):
            result = read(key)
            self.store.finish_close(key, stopped=True)
            self.bind(key, "two")
            return result

        with patch.object(self.core.github, "closed_issue", side_effect=interleave):
            with self.assertRaisesRegex(ValueError, "generation changed"):
                self.core.reconcile_issue_close(self.root)
        self.core._advance_close(pending)
        self.core._finish_close(pending, stopped=True)
        self.assertEqual(self.store.task(self.root)["state"], "open")
        self.assertIsNone(self.store.run("two")["stopped_at"])
        self.assertEqual(self.hub.calls, [])

    def test_old_client_losing_provenance_cannot_turn_shutdown_into_owner_close(self):
        self.bind(self.root, "one")
        self.gh.close_issue(1)
        self.core.reconcile_issue_close(self.root)
        self.store.set_task(self.root, metadata={"vault_task": "/vault/task"})
        self.core.tick()
        self.assertIn("source unconfirmed", self.store.task(self.root)["detail"])
        self.assertEqual(self.hub.calls, [])

    def test_request_changed_during_session_read_cannot_archive_without_new_gate(self):
        child = self.core.add_task("example/repo", 2, title="Child", parent=self.root, kind="worktree_coder")["id"]
        self.gh.add_issue(2, "Child")
        self.bind(child, "two")
        self.gh.close_issue(2)
        self.core.reconcile_issue_close(child)
        read = self.core.hapi.session

        def switch_to_owner(sid):
            self.core.close(child)
            return read(sid)

        with patch.object(self.core.hapi, "session", side_effect=switch_to_owner):
            self.core.tick()
        self.core.tick()
        self.assertNotIn("/archive", "".join(path for _, path, *_ in self.hub.calls))
        self.assertIn("waiting for Owner close facts", self.store.task(child)["detail"])

    def test_upgrade_recognizes_only_identifiable_legacy_closures(self):
        self.bind(self.root, "one")
        self.gh.close_issue(1)
        self.core.reconcile_issue_close(self.root)
        old = self.core.add_task("example/repo", 2, title="Old")["id"]
        self.store.set_task(old, state="closing")
        self.store.conn.execute("ALTER TABLE tasks DROP COLUMN close_request")
        with Store(self.path) as upgraded:
            self.assertEqual(upgraded.task(self.root)["close_request"], {"source": "github", "origin_id": "one"})
            self.assertIsNone(upgraded.task(old)["close_request"])
        self.core.tick()
        self.assertEqual(self.store.task(self.root)["state"], "closed")
        self.assertIn("source unconfirmed", self.store.task(old)["detail"])
        self.core.close(old)
        self.core.tick()
        self.assertEqual(self.store.task(old)["state"], "closed")

    def test_missing_session_backoff_survives_restart_and_forced_recheck(self):
        self.core.task_root = self.path.parent / "tasks"
        for number in range(2, 13):
            key = self.core.add_task("example/repo", number, title="Child", parent=self.root,
                                     kind="worktree_coder")["id"]
            self.gh.add_issue(number, "Child")
            self.bind(key, str(number))
            self.gh.close_issue(number)
            self.core.reconcile_issue_close(key)
        self.hub.sessions.clear()
        self.core.tick()
        self.assertEqual(len(self.hub.calls), 11)
        request = self.store.task(key)["close_request"]
        self.assertEqual(request["reason"], "session_missing")
        self.hub.calls.clear()
        self.gh.calls.clear()
        for _ in range(3):
            self.clock.advance(60_000)
            self.core.tick()
        with Store(self.path) as reopened:
            Controller(reopened, HapiClient(self.hub), GithubSync(reopened, self.gh), clock=self.clock).tick()
        self.assertEqual((self.hub.calls, self.gh.calls), ([], []))
        self.clock.advance(request["next_check_at"] - self.clock())
        self.core.tick()
        self.assertEqual((len(self.hub.calls), len(self.gh.calls)), (11, 11))
        self.assertGreater(self.store.task(key)["close_request"]["delay_ms"], request["delay_ms"])
        self.assertIsNone(self.store.origin(key)["stopped_at"])
        self.assertIsNone(self.store.origin(key)["reclaim_result"])
        self.assertEqual(self.store.task(key)["state"], "closing")
        self.hub.add_session("12", path="/runs/12")
        self.core.reconcile_issue_close(key)
        self.core.tick()
        self.assertEqual(self.store.task(key)["state"], "closed")
        self.assertIsNotNone(self.store.origin(key)["stopped_at"])

    def test_transient_hub_error_does_not_imply_missing_session(self):
        self.bind(self.root, "one")
        self.core.close(self.root)
        with patch.object(self.core.hapi, "session", side_effect=HubError("offline", status=503)):
            self.core.tick()
        self.assertEqual(self.store.task(self.root)["state"], "closing")
        self.core.tick()
        self.assertEqual(self.store.task(self.root)["state"], "closed")

    def test_no_origin_must_first_drain_child_operation(self):
        child = self.core.add_task("example/repo", 2, title="Child", parent=self.root,
                                   kind="worktree_coder", metadata={"child_op": "op"})["id"]
        self.store.reserve_child("op", {"parent": self.root, "child": child})
        self.core.close(child)
        self.core._advance_close(self.store.task(child))
        self.assertEqual(self.store.task(child)["state"], "closing")
        self.store.set_child("op", state="needs-human", detail="dispatch conflict")
        self.core.tick()
        self.assertEqual(self.store.task(child)["state"], "closed")
        self.assertEqual(self.store.task(child)["metadata"]["close_facts"], {})
        self.assertEqual(self.hub.calls, [])

    def test_unconfirmed_spawn_waits_without_repeated_io(self):
        self.store.reserve_dispatch(self.root, "one", "Work", spawn={
            "machine": "m1", "directory": "/runs/one", "agent": "codex"})
        self.store.begin_spawn("one", at=self.clock())
        self.store.set_run("one", state="needs-human")
        self.gh.close_issue(1)
        self.core.reconcile_issue_close(self.root)
        self.core.tick()
        self.gh.calls.clear()
        self.core.tick()
        task = self.store.task(self.root)
        self.assertEqual(task["close_request"]["reason"], "spawn_unconfirmed")
        self.assertEqual(task["state"], "closing")
        self.assertIsNone(self.store.origin(self.root)["stopped_at"])
        self.assertEqual((self.hub.calls, self.gh.calls), ([], []))
