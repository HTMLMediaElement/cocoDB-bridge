import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from v2.cli import main
from v2.store import Store
from v2.tests.fakes import Clock, FakeGh, FakeHub


class CliTests(unittest.TestCase):
    def test_runtime_requires_explicit_provisioned_auth_before_constructing_clients(self):
        with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": ""}), \
                patch("v2.cli.Store") as store, patch("v2.cli.HttpTransport") as http, \
                patch("v2.cli.Gh") as gh, contextlib.redirect_stderr(io.StringIO()) as errors:
            with self.assertRaises(SystemExit) as caught:
                main(["--db", "/unused/ledger", "--hub", "http://fake.invalid", "tick"])
            self.assertEqual(caught.exception.code, 2)
            self.assertIn("COCODB_HAPI_TOKEN", errors.getvalue())
            store.assert_not_called()
            http.assert_not_called()
            gh.assert_not_called()

    def test_default_advisor_is_native_and_env_override_restores_webui(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            with Store(db) as store:
                root = store.add_task("example/repo", 1, title="Root")
                for number in (2, 3, 4):
                    store.add_task("example/repo", number, title="[adv] Advice", parent=root["id"], kind="advisor")
            common = ["--db", str(db), "advisor-start"]
            spawn = json.dumps({"machine": "m1", "directory": "/runs/neon", "agent": "agy"})
            def reserve(number, run, extra):
                return main(common + [f"example/repo#{number}", "--parent", "example/repo#1",
                                      "--run-id", run, "--title", "Advice", "--subject", "Decision",
                                      "--context", "Package", "--question", "Choose?"] + extra)
            with patch.dict(os.environ, {"COCODB_ADVISOR_MODE": "real", "COCODB_ADVISOR_PRIORITY": ""}), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(reserve(2, "native", ["--spawn-json", spawn]), 0)
                with patch.dict(os.environ, {"COCODB_ADVISOR_PRIORITY": "webui_playwright,hapi_agy"}):
                    self.assertEqual(reserve(3, "webui", []), 0)
                self.assertEqual(reserve(4, "web-explicit", ["--priority", "webui_playwright"]), 0)
            with Store(db) as store:
                self.assertEqual(store.run("native")["spawn"]["_advisor"]["backend"], "hapi_agy")
                for rid in ("webui", "web-explicit"):
                    self.assertEqual(store.run(rid)["spawn"]["_advisor"]["backend"], "webui_playwright")

    def test_child_create_cli_reserves_then_tick_confirms_native_parent(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            with Store(db) as store:
                store.add_task("example/repo", 1, title="Root")
            hub, gh = FakeHub(Clock()), FakeGh()
            parent = gh.add_issue(1, "Root")
            common = ["--db", str(db), "--hub", "http://fake.invalid", "--gh-config-dir", "/fixture/bot"]
            with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": "fixture-only"}), \
                    patch("v2.cli.HttpTransport", return_value=hub), patch("v2.cli.Gh", return_value=gh) as client, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main(common + ["child-create", "example/repo#1", "--op", "new-code",
                                                "--kind", "worktree_coder", "--title", "Fix",
                                                "--body", "Fixture body"]), 0)
                self.assertEqual(gh.calls, [])
                self.assertEqual(main(common + ["dispatch", "example/repo#2", "--parent", "example/repo#1",
                                                "--kind", "worktree_coder", "--title", "Fix",
                                                "--run-id", "before-link", "--prompt", "Fixture"]), 1)
                self.assertEqual(main(common + ["tick"]), 0)
                client.assert_called_with(config_dir=Path("/fixture/bot"))
            with Store(db) as store:
                op = store.child_op("new-code")
                self.assertEqual(op["state"], "done")
                self.assertEqual(store.task(op["child"])["parent_id"], "example/repo#1")
                self.assertEqual(gh.sub_issues[parent["id"]], [op["github_issue_id"]])

    def test_owner_cli_reserves_intents_and_single_tick_executes(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            with Store(db) as store:
                store.add_task("example/repo", 1, title="Explicitly admitted root")
            hub, gh = FakeHub(Clock()), FakeGh()
            common = ["--db", str(db), "--hub", "http://fake.invalid"]
            spawn = json.dumps({"machine": "m1", "directory": "/runs/root", "agent": "codex"})
            with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": "fixture-only"}), \
                    patch("v2.cli.HttpTransport", return_value=hub), patch("v2.cli.Gh", return_value=gh):
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(main(common + ["dispatch", "example/repo#1", "--run-id", "first",
                                                    "--prompt", "Resolved work", "--spawn-json", spawn]), 0)
                    self.assertEqual(main(common + ["post", "example/repo#1", "--op", "post-1", "--body", "Progress"]), 0)
                self.assertEqual(hub.calls, [])
                self.assertEqual(gh.calls, [])
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(main(common + ["tick"]), 0)
                with Store(db) as store:
                    self.assertEqual(store.run("first")["state"], "queued")
                    self.assertEqual(store.post("post-1")["state"], "posted")
                with contextlib.redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(main(["--db", str(db), "status", "example/repo#1"]), 0)
                self.assertEqual(json.loads(output.getvalue())["runs"][0]["session_id"], "s1")
