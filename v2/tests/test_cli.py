import contextlib
import io
import json
import os
import shlex
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from v2.cli import default_owner_spawn, main, parser
from v2.store import Store
from v2.quota import snapshot_key
from v2.tests.fakes import Clock, FakeGh, FakeHub, child_dispatch, child_flags
from v2.usage import source_body, USAGE_MARKER


class CliTests(unittest.TestCase):
    def test_managed_child_capacity_flag_default_and_override(self):
        self.assertEqual(parser().parse_args(["status"]).max_child_thinking, 3)
        self.assertEqual(parser().parse_args(["--max-child-thinking", "2", "status"]).max_child_thinking, 2)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parser().parse_args(["--max-thinking", "2", "status"])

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

    def test_default_owner_machine_resolves_from_environment(self):
        with patch.dict(os.environ, {f"COCODB_OWNER_{name}": "" for name in ("AGENT", "MODEL", "EFFORT", "MACHINE")}):
            self.assertIsNone(default_owner_spawn("local"))
            with patch.dict(os.environ, {"COCODB_OWNER_AGENT": "dsh", "COCODB_OWNER_MODEL": "resolved-v4f",
                                         "COCODB_OWNER_EFFORT": "high"}):
                self.assertEqual(default_owner_spawn("local"), {"agent": "dsh", "model": "resolved-v4f",
                                                                "effort": "high", "machine": "local"})
                with patch.dict(os.environ, {"COCODB_OWNER_MACHINE": "explicit"}):
                    self.assertEqual(default_owner_spawn("local")["machine"], "explicit")

    def test_auto_owner_can_reserve_marked_reply_without_runtime_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            task_root = Path(tmp) / "tasks"
            hub, gh = FakeHub(Clock()), FakeGh()
            hub.usage_summary = {"totals": {"totalTokens": 123, "requests": 4}, "updatedAt": hub.clock()}
            hub.usage_quotas = {"machines": [{"machineId": "m1", "supported": True, "fetchedAt": hub.clock(),
                                              "accounts": [{"agent": "codex", "status": "ok", "buckets": [
                                                  {"window": "5h", "usedPercent": 20}]}]}]}
            issue = gh.add_issue(90, "New issue", body="Please check the facts")
            with Store(db) as store:
                store.set_kv(snapshot_key("m1"), {"entry": hub.usage_quotas["machines"][0],
                                                   "collected_at": hub.clock()})
                store.record_event({"repo": "example/repo", "number": 90, "key": "issue:10090",
                                    "kind": "issue", "actor": "oodavy41", "issue_state": "open",
                                    "title": issue["title"], "body": issue["body"], "issue_snapshot": issue})
            env = {"COCODB_HAPI_TOKEN": "fixture-only", "COCODB_OWNER_AGENT": "dsh",
                   "COCODB_OWNER_MODEL": '["amdai-deepseek-v4.1-flash","DeepSeek-V4.1-Flash"]',
                   "COCODB_OWNER_EFFORT": "high", "COCODB_OWNER_MACHINE": "", "COCODB_LOCAL_MACHINE": "m1"}
            args = ["--no-project-roots-strict", "--db", str(db), "--hub", "http://fake.invalid", "--task-root", str(task_root), "tick"]
            with patch.dict(os.environ, env), patch("v2.cli.HttpTransport", return_value=hub), \
                    patch("v2.cli.Gh", return_value=gh), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(args), 0)
                with Store(db) as store:
                    run = store.origin("example/repo#90")
                    self.assertEqual(run["spawn"]["model"], env["COCODB_OWNER_MODEL"])
                    self.assertEqual(run["spawn"]["agent"], "dsh")
                    self.assertEqual(run["state"], "queued")
                    self.assertEqual(store.events()[0]["state"], "waiting")
                self.assertEqual(run["spawn"]["machine"], "m1")
                op = "reply-" + run["id"]
                reply = task_root / "example/repo/90/runs" / (op + ".md")
                reply.write_text("A substantive answer", encoding="utf-8")
                command = shlex.split(run["prompt"].splitlines()[-1])
                post_args = command[command.index("v2.cli") + 1:]
                self.assertEqual(post_args, ["--db", str(db), "post", "example/repo#90",
                                             "--op", op, "--body-file", str(reply)])
                # Emulate the Owner's CLI reservation; only the loop has credentials/I/O.
                native_calls = len(hub.calls)
                github_calls = len(gh.calls)
                with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": ""}):
                    self.assertEqual(main(post_args), 0)
                self.assertEqual(len(hub.calls), native_calls)
                self.assertEqual(len(gh.calls), github_calls)
                with Store(db) as store:
                    self.assertNotIn(USAGE_MARKER, store.post(op)["body"])
                self.assertEqual(main(args), 0)
                self.assertEqual(main(args), 0)
                with Store(db) as store:
                    post = store.post(op)
                    self.assertEqual(post["state"], "posted")
                    self.assertEqual(len(store.runs("example/repo#90")), 1)
                body = gh.comments["repos/example/repo/issues/90/comments"][0]["body"]
                self.assertEqual(body, post["body"])
                self.assertEqual(source_body(body, op), f"A substantive answer\n\n<!-- cocodb:v2 op={op} -->")
                self.assertIn("**任务用量**", body)
                self.assertIn("**当前用量**：HAPI 7日 tokens 123", body)
                self.assertIn("Codex 5h 20% / 7d N/A", body)
                with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": ""}):
                    self.assertEqual(main(post_args), 0)  # same source even after formatting
                self.assertEqual(sum(call[1].endswith("/comments") for call in gh.calls), 1)
                self.assertEqual(gh.reactions, [("repos/example/repo/issues/90/reactions", "eyes")])

    def test_owner_backup_configuration_is_optional_and_accepts_resolved_target(self):
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            for backup in ("", '["other","model"]'):
                with self.subTest(backup=backup), patch.dict(os.environ, {"COCODB_OWNER_BACKUP_MODEL": backup}):
                    self.assertEqual(main(["--db", str(Path(tmp) / "ledger"), "status"]), 0)

    def test_native_advisor_and_retired_backend_config_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            with Store(db) as store:
                root = store.add_task("example/repo", 1, title="Root")
                for number in (2, 3, 4):
                    store.add_task("example/repo", number, title="[adv] Advice", parent=root["id"], kind="advisor")
            common = ["--no-project-roots-strict", "--db", str(db), "advisor-start"]
            spawn = json.dumps({"machine": "m1", "directory": "/runs/neon", "agent": "agy"})
            def reserve(number, run, extra):
                return main(common + [f"example/repo#{number}", "--parent", "example/repo#1",
                                      "--run-id", run, "--title", "Advice", "--subject", "Decision",
                                      "--context", "Package", "--question", "Choose?"] + extra)
            with patch.dict(os.environ, {"COCODB_ADVISOR_PRIORITY": ""}), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(reserve(2, "native", ["--spawn-json", spawn]), 0)
                with patch.dict(os.environ, {"COCODB_ADVISOR_PRIORITY": "webui_playwright,hapi_agy"}):
                    self.assertEqual(reserve(3, "webui", []), 1)
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    reserve(4, "web-explicit", ["--priority", "webui_playwright"])
            with Store(db) as store:
                self.assertEqual(store.run("native")["spawn"]["_advisor"]["backend"], "hapi_agy")
                for rid in ("webui", "web-explicit"):
                    self.assertIsNone(store.run(rid))

    def test_child_create_cli_reserves_then_tick_confirms_native_parent(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            with Store(db) as store:
                store.add_task("example/repo", 1, title="Root")
            hub, gh = FakeHub(Clock()), FakeGh()
            parent = gh.add_issue(1, "Root")
            common = ["--no-project-roots-strict", "--db", str(db), "--hub", "http://fake.invalid", "--gh-config-dir", "/fixture/bot"]
            spec = child_dispatch("first-child")
            spec["spawn"]["model"] = "fixture"
            with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": "fixture-only"}), \
                    patch("v2.cli.HttpTransport", return_value=hub), patch("v2.cli.Gh", return_value=gh) as client, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main(common + ["child-create", "example/repo#1", "--op", "new-code",
                                                "--kind", "worktree_coder", "--title", "Fix",
                                                "--body", "Fixture body", "--run-id", spec["run_id"],
                                                *child_flags(db.parent, "code", spec["spawn"]),
                                                "--prompt", spec["prompt"]]), 0)
                self.assertEqual(gh.calls, [])
                with Store(db) as store:
                    self.assertEqual(store.child_op("new-code")["request"]["dispatch"], spec)
                    self.assertEqual(store.runs(), [])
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
                run = store.run(spec["run_id"])
                self.assertEqual((run["task_id"], run["state"], run["prompt"]),
                                 (op["child"], "queued", spec["prompt"]))

    def test_child_cli_attach_prompt_file_resources_and_optional_flags(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            prompt = Path(tmp) / "prompt.md"
            prompt.write_text("Review the fixture", encoding="utf-8")
            with Store(db) as store:
                store.add_task("example/repo", 1, title="Root")
            gh, hub = FakeGh(), FakeHub(Clock())
            gh.add_issue(1, "Root")
            gh.add_issue(2, "[rev] Review", body="Keep original")
            gh.add_issue(3, "[man] Human")
            common = ["--no-project-roots-strict", "--db", str(db), "--hub", "http://fake.invalid"]
            attach = common + ["child-attach", "example/repo#1", "example/repo#2",
                               "--kind", "cross_reviewer", "--op", "review"]
            create = common + ["child-create", "example/repo#1", "--kind", "host_ops",
                               "--op", "ops", "--title", "Ops", "--body", "Scope"]
            spec = child_dispatch("review-run")
            spec["spawn"]["model"] = "fixture"
            resources = {"temporary": {"path": "/runs/review-run"}}
            flags = ["--run-id", spec["run_id"], *child_flags(db.parent, "crossreview_large", spec["spawn"]),
                     "--prompt-file", str(prompt), "--resources-json", json.dumps(resources)]
            manual = common + ["child-attach", "example/repo#1", "example/repo#3",
                               "--kind", "manual_attached", "--op", "manual"]
            with patch.dict(os.environ, {"COCODB_HAPI_TOKEN": "fixture-only"}), \
                    patch("v2.cli.HttpTransport", return_value=hub), patch("v2.cli.Gh", return_value=gh), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                for command in (attach, create):
                    for partial in ([], ["--run-id", ""], ["--spawn-json", "{}"],
                                    ["--prompt", "Scope"], ["--prompt-file", str(prompt)],
                                    ["--resources-json", "{}"]):
                        with self.subTest(command=command[4], partial=partial):
                            self.assertEqual(main(command + partial), 1)
                    with self.assertRaises(SystemExit) as caught:
                        main(command + flags + ["--prompt", "Conflict"])
                    self.assertEqual(caught.exception.code, 2)
                self.assertEqual(main(manual + ["--resources-json", "{}"]), 1)
                self.assertEqual(main(manual), 0)
                self.assertEqual(main(attach + flags), 0)
                self.assertEqual(gh.calls, [])
                self.assertEqual(hub.calls, [])
                with Store(db) as store:
                    self.assertIsNone(store.child_op("ops"))
                    self.assertIsNone(store.child_op("manual")["request"]["dispatch"])
                    self.assertEqual(store.child_op("review")["request"]["dispatch"],
                                     {**spec, "prompt": "Review the fixture", "resources": resources})
                self.assertEqual(main(common + ["tick"]), 0)
            with Store(db) as store:
                run = store.run(spec["run_id"])
                self.assertEqual((run["task_id"], run["prompt"], run["state"]),
                                 ("example/repo#2", "Review the fixture", "queued"))
                self.assertEqual(run["resources"], resources)
                self.assertEqual(gh.issues[2]["body"], "Keep original")
                self.assertEqual(store.runs("example/repo#3"), [])

    def test_owner_cli_reserves_intents_and_single_tick_executes(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.sqlite"
            with Store(db) as store:
                store.add_task("example/repo", 1, title="Explicitly admitted root")
            hub, gh = FakeHub(Clock()), FakeGh()
            common = ["--no-project-roots-strict", "--db", str(db), "--hub", "http://fake.invalid"]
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
