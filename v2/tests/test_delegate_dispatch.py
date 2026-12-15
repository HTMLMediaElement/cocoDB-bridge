"""Resolver-result CLI and L1 spawn contracts, with only local fixture ledgers."""
import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from v2.cli import advisor_selector, main, resolved_spawn
from v2.controller import Controller
from v2.github_sync import GithubSync
from v2.store import Store
from v2.hapi_client import HapiClient
from v2.reclaim import Kinds
from v2.tests.fakes import Clock, FakeGh, FakeHub


def delegate_result(agent, target=None, **fields):
    return {"role": "code", "resolution": {"runtime": agent, "execution_target": target, **fields},
            # These fields must never override the authoritative resolution.
            "spawn_peer": {"agent": "wrong", "model": "wrong", "effort": "wrong"},
            "peer_supported": True}


class DelegateCliTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)

    def ledger(self, name, kind="worktree_coder"):
        db = self.path / (name + ".sqlite")
        with Store(db) as store:
            store.add_task("example/repo", 1, title="Root")
            store.add_task("example/repo", 2, parent="example/repo#1", kind=kind)
        return db

    def command(self, db, operation, *, run="run", kind="worktree_coder"):
        args = ["--no-project-roots-strict", "--db", str(db), operation]
        if operation == "dispatch":
            return args + ["example/repo#2", "--run-id", run, "--prompt", "Work"]
        args += ["example/repo#1"]
        if operation == "child-attach":
            args += ["example/repo#3"]
        args += ["--kind", kind, "--op", run, "--run-id", run, "--prompt", "Work"]
        if operation == "child-create":
            args += ["--title", "Work", "--body", "Scope"]
        return args

    def test_host_ops_requires_matching_resolver_role_before_reservation(self):
        flags = ["--delegate-result-file", "-", "--machine", "m1", "--directory", "/runs/ops"]
        raw = {"machine": "m1", "directory": "/runs/ops", "agent": "cursor", "model": "opus_cursor"}
        for operation in ("child-create", "child-attach"):
            db = self.ledger(operation)
            command = self.command(db, operation, kind="host_ops")
            wrong = delegate_result("cursor", "opus_cursor")
            del wrong["role"]
            for role in (None, "decide", "crossreview_large"):
                result = {**wrong, "role": role} if role else wrong
                wrapped = {"role": "host_ops", "content": [{"type": "text", "text": json.dumps(result)}]}
                with self.subTest(operation=operation, role=role), patch("sys.stdin", io.StringIO(json.dumps(wrapped))), \
                        contextlib.redirect_stderr(io.StringIO()) as errors:
                    self.assertEqual(main(command + flags), 1)
                    self.assertIn("requires delegate.resolve role", errors.getvalue())
            with contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(main(command + ["--spawn-json", json.dumps(raw)]), 1)
                self.assertIn("--delegate-result-file", errors.getvalue())
            with Store(db) as store:
                self.assertIsNone(store.child_op("run"))
            valid = delegate_result("codex", "gpt-6.3-astra", effort="medium")
            valid["role"] = "host_ops"
            with patch("sys.stdin", io.StringIO(json.dumps(valid))), patch("v2.cli.Gh", return_value=FakeGh()), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(command + flags), 0)
            with Store(db) as store:
                spawn = store.child_op("run")["request"]["dispatch"]["spawn"]
                self.assertEqual((spawn["model"], spawn["effort"]), ("gpt-6.3-astra", "medium"))

    def test_file_and_stdin_results_derive_persisted_dispatch_and_atomic_children(self):
        cases = (
            (delegate_result("codex", "exact-codex", effort="xhigh"),
             {"agent": "codex", "model": "exact-codex", "effort": "xhigh"}),
            (delegate_result("dsh", "模型", provider="fixture/provider", effort="high"),
             {"agent": "dsh", "model": '["fixture/provider","模型"]', "effort": "high"}),
            (delegate_result("agy", "exact-agy", effort="high"), {"agent": "agy", "model": "exact-agy", "effort": "high"}),
            (delegate_result("cursor", "exact-profile", effort="xhigh"),
             {"agent": "cursor", "model": "exact-profile", "effort": "xhigh"}),
            (delegate_result("claude", "exact-claude", effort="high"),
             {"agent": "claude", "model": "exact-claude", "effort": "high"}),
        )
        for operation in ("dispatch", "child-create", "child-attach"):
            for index, (result, expected) in enumerate(cases):
                with self.subTest(operation=operation, agent=expected["agent"]):
                    db = self.ledger(operation + str(index))
                    raw = json.dumps(result)
                    if index % 2:
                        raw = json.dumps({"content": [{"type": "text", "text": raw}], "isError": False})
                    source = self.path / "delegate.json"
                    source.write_text(raw, encoding="utf-8")
                    flags = ["--delegate-result-file", "-" if index % 2 else str(source),
                             "--machine", "m1", "--directory", "/runs/fixture"]
                    with patch("v2.cli.Gh", return_value=FakeGh()) as gh, \
                            patch("v2.cli.HttpTransport") as http, \
                            contextlib.redirect_stdout(io.StringIO()):
                        for _ in range(2):
                            with patch("sys.stdin", io.StringIO(raw)):
                                self.assertEqual(main(self.command(db, operation) + flags), 0)
                        http.assert_not_called()
                        self.assertEqual(gh.return_value.calls, [])
                    with Store(db) as store:
                        spec = (store.run("run")["spawn"] if operation == "dispatch" else
                                store.child_op("run")["request"]["dispatch"]["spawn"])
                        self.assertEqual(spec, {"machine": "m1", "directory": "/runs/fixture", **expected})
                        self.assertEqual(len(store.runs()), int(operation == "dispatch"))
                        self.assertEqual(len(store.child_ops()), int(operation != "dispatch"))

    def test_native_advisor_start_and_escalate_use_shared_wrapper(self):
        for operation, agent, target in (("advisor-start", "agy", "exact-agy"),
                                         ("advisor-escalate", "cursor", "exact-profile")):
            with self.subTest(operation=operation):
                db = self.ledger(operation, kind="advisor")
                args = ["--no-project-roots-strict", "--db", str(db), operation, "example/repo#2",
                        "--run-id", "advice", "--subject", "Decision", "--context", "Package",
                        "--question", "Choose?", "--delegate-result-file", "-",
                        "--machine", "m1", "--directory", "/runs/advice"]
                with patch("sys.stdin", io.StringIO(json.dumps(delegate_result(agent, target)))), \
                        patch("v2.cli.HttpTransport") as http, patch("v2.cli.Gh", return_value=FakeGh()), \
                        contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(main(args), 0)
                    http.assert_not_called()
                with Store(db) as store:
                    spawn = store.run("advice")["spawn"]
                    self.assertEqual(spawn["agent"], agent)
                    self.assertEqual(spawn["_advisor"]["native"], True)
                    self.assertEqual(spawn.get("model"), target)
                    self.assertIn("model", spawn)

    def test_bad_input_and_conflicting_flags_fail_before_opening_ledger(self):
        valid = delegate_result("codex", "exact")
        invalid = ("", "{", "null", "[]", "{}", json.dumps({"isError": True, **valid}),
                   json.dumps({"error": "not resolved", **valid}),
                   json.dumps({"content": [{"type": "text", "text": "bad JSON"}]}),
                   json.dumps({"content": []}), json.dumps(delegate_result("codex")),
                   json.dumps(delegate_result("codex", " ")),
                   json.dumps({**delegate_result("agy", resolve="failed"), "peer_supported": False}),
                   json.dumps({**delegate_result("agy", "x"), "peer_supported": False}),
                   json.dumps(delegate_result("unknown", "exact")),
                   json.dumps(delegate_result("dsh", "exact")),
                   json.dumps(delegate_result("dsh", "exact", provider=" ")),
                   json.dumps(delegate_result("agy", "")),
                   json.dumps(delegate_result("agy", resolve="unresolved")),
                   json.dumps(delegate_result("codex", "exact", effort=[])))
        for operation in ("dispatch", "child-create", "child-attach"):
            command = self.command(self.path / "unopened.sqlite", operation)
            flags = ["--delegate-result-file", "-", "--machine", "m1", "--directory", "/runs/fixture"]
            for raw in invalid:
                with self.subTest(operation=operation, raw=raw), patch("sys.stdin", io.StringIO(raw)), \
                        patch("v2.cli.Store") as store, patch("v2.cli.Gh") as gh, \
                        contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(main(command + flags), 1)
                    store.assert_not_called()
                    gh.assert_not_called()
            for extra in (["--delegate-result-file", "-"], ["--machine", "m1"],
                          ["--directory", "/runs/fixture"],
                          flags + ["--spawn-json", "{}"], flags + ["--model", "override"]):
                with self.subTest(operation=operation, flags=extra), patch("v2.cli.Store") as store, \
                        patch("sys.stdin", io.StringIO(json.dumps(valid))), \
                        contextlib.redirect_stderr(io.StringIO()):
                    if "--spawn-json" in extra or "--model" in extra:
                        with self.assertRaises(SystemExit) as caught:
                            main(command + extra)
                        self.assertEqual(caught.exception.code, 2)
                    else:
                        self.assertEqual(main(command + extra), 1)
                    store.assert_not_called()


class SpawnModelTests(unittest.TestCase):
    def test_agy_native_default_omits_model_only_for_absent_or_null_target(self):
        for omit in (True, False):
            data = delegate_result("agy", effort="high", resolve="probe")
            data.update(peer_supported=False, role="external_comms", access="read_only")
            if omit:
                del data["resolution"]["execution_target"]
            spec = resolved_spawn(data, "m1", "/runs/draft", Kinds(), "external_comms")
            hub = FakeHub(Clock())
            HapiClient(hub).spawn(spec)
            self.assertNotIn("model", spec)
            self.assertEqual(hub.calls[-1][2], dict(agent="agy", directory="/runs/draft", sessionType="simple",
                                                   effort="high", permissionMode="plan"))
        for agent in ("cursor", "claude", "codex", "dsh"):
            with self.subTest(agent=agent), self.assertRaises(ValueError):
                resolved_spawn({**delegate_result(agent), "peer_supported": False}, "m1", "/runs", Kinds())

    def test_managed_read_modes_reach_the_native_request(self):
        for agent, mode in (("cursor", "plan"), ("agy", "plan"), ("claude", "plan"),
                            ("codex", "read-only"), ("dsh", "read-only")):
            kind = "external_comms" if agent == "agy" else "cross_reviewer"
            with self.subTest(agent=agent), Store(":memory:") as store:
                clock = Clock()
                hub = FakeHub(clock)
                core = Controller(store, HapiClient(hub), clock=clock, project_roots_strict=False)
                root = core.add_task("example/repo", 1)["id"]
                child = core.add_task("example/repo", 2, parent=root, kind=kind)["id"]
                data = delegate_result(agent, "pinned", provider="provider")
                data.update(role=Kinds().get(kind)["role"], access="read_only")
                spec = resolved_spawn(data, "m1", "/runs/one", Kinds(), kind)
                core.dispatch(child, "run", "draft or review only", spawn=spec)
                core.tick()
                request, = [body for _, path, body in hub.calls if path.endswith("/spawn")]
                self.assertEqual(request["permissionMode"], mode)
                self.assertNotIn("yolo", request)
                self.assertEqual(core.store.run("run")["state"], "queued")
                if kind == "external_comms":
                    message, = [body for method, path, body in hub.calls if method == "POST" and path.endswith("/messages")]
                    self.assertIn("禁止外发", message["text"])
                with self.assertRaisesRegex(ValueError, "read-only"):
                    resolved_spawn({**data, "access": "write"}, "m1", "/runs/one", Kinds(), kind)

    def test_l1_models_on_dispatch_and_atomic_child_reservation(self):
        invalid = [None, "", " \t", 0, False, [], {}]
        cases = [(agent, {"model": model}, False) for agent in ("codex", "agy") for model in invalid]
        cases += [("dsh", fields, False) for fields in (
            {}, {"model": "plain"}, {"model": '["provider", "model"]'},
            {"model": '["provider"]'}, {"model": '["provider","model","extra"]'},
            {"model": '["provider",null]'}, {"model": '["provider",""]'},
            {"model": '[" ","model"]'}, {"model": '{"provider":"model"}'})]
        cases += [("agy", {}, True), ("codex", {}, True),
                  ("codex", {"model": '["opaque-model"]'}, True),
                  ("claude", {"model": '{"opaque":"model"}'}, True),
                  ("dsh", {"model": '["provider","model"]'}, True)]
        with tempfile.TemporaryDirectory() as tmp, Store(Path(tmp) / "ledger.sqlite") as store:
            core = Controller(store, None, GithubSync(store, FakeGh()),
                              advisors=advisor_selector(), project_roots_strict=False)
            root = core.add_task("example/repo", 1)["id"]
            for index, (agent, fields, accepted) in enumerate(cases):
                spawn = {"agent": agent, "machine": "m1", "directory": f"/runs/{index}", **fields}
                for operation in ("dispatch", "reserve_child"):
                    with self.subTest(index=index, agent=agent, fields=fields, operation=operation):
                        rid = f"{operation}-{index}"
                        child = core.add_task("example/repo", 2 + index, parent=root, kind="host_ops")["id"]
                        def reserve():
                            if operation == "dispatch":
                                return core.dispatch(child, rid, "Work", spawn=spawn)
                            return core.reserve_child(root, rid, "host_ops", title="Work", body="Scope",
                                                      dispatch={"run_id": rid, "spawn": spawn, "prompt": "Work"})
                        if accepted:
                            reserve()
                            spec = (store.run(rid)["spawn"] if operation == "dispatch" else
                                    store.child_op(rid)["request"]["dispatch"]["spawn"])
                            self.assertEqual(spec, spawn)
                        else:
                            with self.assertRaises(ValueError):
                                reserve()
                            self.assertIsNone(store.run(rid))
                            self.assertIsNone(store.child_op(rid))
