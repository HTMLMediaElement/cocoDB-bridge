import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from v2.owner_mcp import call, TOOLS
from v2.store import Store
from v2.tests.test_delegate_dispatch import delegate_result


class OwnerMcpTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "db"
        self.runs = self.db.parent / "org/repo/1/runs"
        self.root = "org/repo#1"
        env = patch.dict(os.environ, COCODB_V2_DB=str(self.db), COCODB_TASK_ROOT=tmp.name)
        env.start()
        self.addCleanup(env.stop)
        with Store(self.db) as store:
            store.add_task("org/repo", 1)
            store.add_task("org/repo", 2, parent=self.root, kind="advisor")

    def test_stdio(self):
        methods = ["initialize", "tools/list", "tools/call", "ping", "unknown"]
        data = ["{", '{"jsonrpc":"2.0","method":"notifications/initialized"}']
        data += [json.dumps(dict(jsonrpc="2.0", id=i, method=m, params={"name": "owner_status"}))
                 for i, m in enumerate(methods)]
        output = subprocess.check_output([sys.executable, "-B", "-m", "v2.owner_mcp"],
                                         input="\n".join(data), text=True)
        bad, init, listing, status, ping, unknown = map(json.loads, output.splitlines())
        self.assertEqual(bad["error"]["code"], -32700)
        self.assertIn("tools", init["result"]["capabilities"])
        self.assertEqual({t["name"] for t in listing["result"]["tools"]}, set(TOOLS))
        self.assertNotIn("spawn_peer", TOOLS)
        self.assertFalse(status["result"]["isError"])
        self.assertEqual(ping["result"], {})
        self.assertEqual(unknown["error"]["code"], -32601)

    def test_post_and_annotate(self):
        args = dict(issue=self.root, op="reply-a", body="ok", target="org/repo#2")
        self.assertEqual(call("owner_post", args)["state"], "pending")
        with self.assertRaises(ValueError):
            call("owner_post", dict(args, body="conflict"))
        self.assertEqual((self.runs / "reply-a.md").read_text(), "ok")
        self.assertEqual(call("owner_status", dict(issue=self.root))["outbound_posts"][0]["target"], args["target"])
        call("owner_annotate", dict(root=self.root, vault_task="/vault/task"))
        with Store(self.db) as store:
            self.assertEqual(store.task(self.root)["metadata"]["vault_task"], "/vault/task")

    @patch("v2.controller.validate_directory")
    def test_child(self, validate):
        spec = delegate_result("codex", "model")
        args = dict(parent=self.root, op="new", kind="worktree_coder", title="Fix", body="Goal",
                    run_id="work", machine="local", directory="/workspace", prompt="Do it", delegate_result=spec)
        with self.assertRaisesRegex(ValueError, "role"):
            call("owner_child_create", dict(args, delegate_result=dict(spec, role="host_ops")))
        self.assertFalse(self.runs.exists())
        for value in (spec, json.dumps(spec)):
            self.assertEqual(call("owner_child_create", dict(args, delegate_result=value))["state"], "pending")
        validate.assert_called()
        with Store(self.db) as store:
            self.assertEqual(store.child_op("new")["request"]["dispatch"]["spawn"]["model"], "model")
        self.assertEqual((self.runs / "child-new/prompt.md").read_text(), "Do it")

    @patch("v2.controller.validate_directory")
    def test_agy_draft_and_neon_advisor_without_injected_catalog(self, validate):
        def missing(role):
            return dict(role=role, access="read_only", peer_supported=False, model_key="neon",
                        reason="agy requires nativeModels or AGY_MODELS_FILE",
                        resolution=dict(runtime="agy", resolve="probe", execution_target=None,
                                        effort="high", evidence_level="native_alias_unresolved"))

        draft = call("owner_child_create", dict(parent=self.root, op="draft", kind="external_comms",
                     title="Draft", body="Scope", run_id="draft", machine="m", directory="/workspace",
                     prompt="Draft only", delegate_result=missing("external_comms")))
        advisor = call("owner_advisor", dict(issue="org/repo#2", action="start", run_id="neon",
                       subject="Topic", question="Q", context="C", machine="m", directory="/workspace",
                       delegate_result=missing("decide")))
        self.assertEqual((draft["state"], advisor["state"]), ("pending", "pending"))
        with Store(self.db) as store:
            child = store.child_op("draft")["request"]["dispatch"]["spawn"]
            consult = store.run("neon")["spawn"]
            self.assertEqual(consult["_advisor"]["backend"], "hapi_agy")
            for spec in (child, consult):
                self.assertNotIn("model", spec)
                self.assertEqual((spec["agent"], spec["permissionMode"], spec["effort"]), ("agy", "plan", "high"))

    @patch("v2.controller.validate_directory")
    def test_advisor(self, validate):
        args = dict(issue="org/repo#2", action="start", run_id="adv", subject="Topic", question="Q",
                    context="C", delegate_result=delegate_result("agy", "exact-agy"), machine="m", directory="/workspace")
        self.assertEqual(call("owner_advisor", args)["state"], "pending")
        with Store(self.db) as store:
            store.set_run("adv", state="spawning")
            store.bind_session("adv", "native")
            store.set_run("adv", state="settled")
        reply = dict(issue=args["issue"], action="reply", run_id="r2", question="Why?")
        self.assertEqual(call("owner_advisor", reply)["state"], "pending")
        self.assertEqual(call("owner_advisor", dict(issue=args["issue"], action="close",
                                                   handoff_path="/vault/a"))["state"], "closing")

    @patch("v2.controller.validate_directory")
    def test_escalate(self, validate):
        args = dict(issue="org/repo#2", action="escalate", run_id="adv", subject="Topic", question="Q",
                    context="C", delegate_result=delegate_result("cursor", "profile"), machine="m",
                    directory="/workspace")
        self.assertEqual(call("owner_advisor", args)["spawn"]["agent"], "cursor")
