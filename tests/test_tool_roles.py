"""Specialist tools: real journal/dispatch, fake GitHub and HAPI boundaries."""

import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import bridge_daemon as daemon, daemon_client, hapi, issue_tree, journal, message, owner, reply_scope, tool_roles

ROOT = Path(__file__).resolve().parents[1]
TASK = "org/repo#56"


class FakeHapi:
    base = "http://test.hapi"
    jwt = "test"

    def __init__(self):
        self.spawns = []
        self.prompts = []
        self.output = None

    def post_with_raw(self, endpoint, body):
        self.spawns.append(body)
        value = {"type": "success", "sessionId": f"session-{len(self.spawns)}"}
        return value, json.dumps(value)

    def post(self, endpoint, body):
        if endpoint.endswith("/messages"):
            self.prompts.append(body["text"])
        if endpoint.endswith("/queued-state"):
            return {"invokedLocalMessages": [{"localId": v} for v in body["localIds"]]}
        return {"ok": True}

    def get(self, endpoint):
        if endpoint.endswith("/messages"):
            if self.output is None:
                return {"messages": []}
            return {"messages": [
                {"seq": 1, "content": {"role": "agent", "content": {"type": "message", "message": self.output}}},
                {"seq": 2, "content": {"role": "agent", "content": {"type": "result"}}}]}
        return {"session": {"id": endpoint.rsplit('/', 1)[-1], "active": True,
                            "thinking": False, "backgroundTaskCount": 0}}

    def put(self, *_args, **_kwargs):
        return {"ok": True}

    def safe(self, value):
        return value


class ToolRoleTests(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.sqlite"
        self.auth = {"task_ref": TASK, "owner_epoch": 1, "hapi_session_id": "owner-session",
                     "credential": "owner-secret"}
        self.worker = {"operation_id": "parent-op", "hapi_session_id": "parent-session",
                       "credential": "worker-secret"}
        environment = {k: v for k, v in os.environ.items() if not k.startswith("COCODB_")}
        environment.update(COCODB_HMAC_KEY_FILE=str(self.root / "key"),
                           COCODB_BROKER_MACHINE_ID="machine", COCODB_SA_AUTOREGISTER="0")
        stack.enter_context(mock.patch.dict(os.environ, environment, clear=True))
        message.init_key()
        self.client = FakeHapi()
        self.github = []
        stack.enter_context(mock.patch.object(issue_tree, "api", side_effect=self.api))
        stack.enter_context(mock.patch("bridge.owner_broker._claude_backend", return_value="official"))
        stack.enter_context(mock.patch("bridge.owner_broker.cli.operation_project", return_value={"status": "skipped"}))
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)",
                         (TASK, 1, "owner-session", "native", "owner-op", "ready", 1, None))
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,native_session_id,"
                         "operation_id,started_at,credential_hash) VALUES (?,?,?,?,?,?,?)",
                         (TASK, 1, "owner-session", "native", "owner-op", 1,
                          hashlib.sha256(self.auth["credential"].encode()).hexdigest()))
            conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,hapi_session_id,created_at,updated_at,owner_epoch,"
                         "caller_owner_epoch,caller_hapi_session_id,worker_credential_hash) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                         ("parent-op", "parent-slot", TASK, "issue:57", 1, "running", "fp", "machine",
                          "parent-session", 1, 1, 0, 1, "owner-session",
                          hashlib.sha256(self.worker["credential"].encode()).hexdigest()))

    def api(self, endpoint, method=None, payload=None, **kwargs):
        self.github.append((endpoint, method, payload))
        if endpoint == "repos/org/repo/issues" and method == "POST":
            self.assertTrue(message.verify(payload["body"])["valid"])
            return {"id": 5800, "number": 58, "node_id": "NODE58"}
        if endpoint.endswith("/sub_issues") and method == "POST":
            self.assertEqual(payload, {"sub_issue_id": 5800})
        if endpoint == "repos/org/repo/issues/58/comments" and method == "POST":
            self.assertTrue(message.verify(payload["body"])["valid"])
            return {"id": 5801}
        return []

    def params(self, **extra):
        return {"role": "external_writer", "key": "upstream", "dir": str(self.root / "writer"),
                "repository": str(ROOT), "request": "Polish this ticket update. Read the linked discussion first.",
                "contract_revision": "r1", **extra}

    def call(self, action="tool.invoke", params=None, auth=None, plane="owner"):
        return daemon.handle_request(json.dumps({"schema_version": daemon_client.SCHEMA,
                    "action": action, "params": self.params() if params is None else params,
                    "auth": self.auth if auth is None else auth}).encode(), plane,
                    path=self.path, client_factory=lambda: self.client)

    def invoke(self, auth=None, **extra):
        result = self.call(params=self.params(**extra), auth=auth)
        self.assertEqual(result["status"], "ok", result)
        return result["result"]

    def complete(self, op, draft="fix: preserve ticket context"):
        self.client.output = json.dumps({"draft": draft, "notes": "", "references": ["README.md", "git log"]})
        return self.call("tool.inspect", {"operation_id": op}, auth=self.worker)

    def test_registry_fixed_sonnet_and_existing_routes(self):
        result = owner.resolve("external_writer", "sonnet")
        self.assertEqual((result["runtime"], result["execution_target"]), ("claude", "sonnet"))
        self.assertEqual(tool_roles.default_tier("external_writer"), "sonnet")
        for role, tier in (("code", "sol"), ("tool_user", "flash"), ("worker", "flash")):
            self.assertEqual(tool_roles.default_tier(role), tier)
        with self.assertRaisesRegex(ValueError, "tool_tier_mismatch"):
            owner.resolve("external_writer", "opus")
        with self.assertRaisesRegex(ValueError, "unsupported_tool_role"):
            tool_roles.spec("unknown")

    def test_new_registration_uses_shared_routing(self):
        config = tool_roles.spec("external_writer")
        config["revision"] = "sample/v1"
        config["result_contract"] = "sample/v1"
        config["result_field"] = "summary"
        with mock.patch.dict(tool_roles.REGISTRY, {"sample_tool": config}), \
             mock.patch.dict(tool_roles.RESULT_CONTRACTS, {"sample/v1": lambda text: {"summary": text}}):
            result = owner.resolve("sample_tool", "sonnet")
            self.assertEqual(result["role"], "sample_tool")
            self.assertEqual(result["contract_revision"], "sample/v1")
            self.assertEqual(tool_roles.default_tier("sample_tool"), "sonnet")
            self.assertEqual(tool_roles.validate_result("sample result", "sample_tool"),
                             {"summary": "sample result"})
        self.assertNotIn("sample_tool", tool_roles.REGISTRY)

    def test_owner_invokes_independent_issue_idempotently(self):
        first = self.invoke()
        again = self.invoke()
        self.assertEqual(first["operation_id"], again["operation_id"])
        self.assertEqual(first["issue_number"], 58)
        self.assertEqual(len(self.client.spawns), 1)
        self.assertEqual(len(self.github), 2)
        self.assertEqual(self.client.spawns[0]["model"], "sonnet")
        self.assertEqual(self.client.spawns[0]["permissionMode"], "bypassPermissions")
        text = self.client.prompts[0]
        for required in ("git log", "语调", "references", "Co-Authored-By", "不需要人类介入", "Read the linked discussion"):
            self.assertIn(required, text)
        self.assertNotIn("完成后提交 PR", text)

    def test_worker_gets_draft_and_can_iterate_same_issue(self):
        first = self.invoke(self.worker)
        self.assertEqual(self.invoke(self.worker)["operation_id"], first["operation_id"])
        pending = self.call("tool.inspect", {"operation_id": first["operation_id"]}, self.worker)
        self.assertFalse(pending["result"]["completed"])
        result = self.complete(first["operation_id"])
        self.assertEqual(result["result"]["draft"], "fix: preserve ticket context")
        self.assertEqual(result["result"]["issue_record"]["status"], "sent")
        with mock.patch.object(message, "send", side_effect=AssertionError("draft already posted")), \
             mock.patch.object(hapi, "inspect", side_effect=AssertionError("use stored result")):
            self.assertEqual(self.complete(first["operation_id"])["result"], result["result"])
        self.assertEqual(self.github[-1][0], "repos/org/repo/issues/58/comments")
        self.assertNotIn('"notes"', self.github[-1][2]["body"])
        self.assertEqual(journal.operation(self.path, first["operation_id"])["state"], "completed")
        self.assertEqual(self.invoke(self.worker)["operation_id"], first["operation_id"])
        self.assertEqual(len(self.client.spawns), 1)
        second = self.invoke(self.worker, request="Shorten the update using feedback in #58.",
                             retry_operation_id=first["operation_id"])
        self.assertEqual(second["attempt_no"], 2)
        self.assertEqual(second["work_item_id"], first["work_item_id"])
        self.assertEqual(len(self.github), 3)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM worker_outbox").fetchone()[0], 0)
            self.assertNotIn("worker-secret", conn.execute("SELECT evidence_refs FROM work_items").fetchone()[0])

    def test_authenticated_result_survives_hapi_loss_and_comment_ack_loss(self):
        first = self.invoke(self.worker)
        ident = first['operation_id']
        secret = 'fixture-tool-secret'
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE operations SET worker_credential_hash=? WHERE operation_id=?',
                         (hashlib.sha256(secret.encode()).hexdigest(), ident))
        auth = {'operation_id': ident, 'hapi_session_id': first['hapi_session_id'], 'credential': secret}
        invalid = self.call('worker.result', {'outcome': 'result_received', 'summary': 'not JSON'}, auth)
        self.assertEqual(invalid['error_code'], 'tool_result_invalid')
        summary = '{"draft":"Exact update","notes":"verified","references":["README.md"]}'
        self.assertEqual(self.call('worker.result', {'outcome': 'result_received', 'summary': summary}, auth)['status'], 'ok')
        self.assertEqual(self.call('worker.result', {'outcome': 'result_received', 'summary': summary}, auth)['error_code'], 'stale_worker')
        comments = []
        def lost_ack(endpoint, method=None, payload=None, **kwargs):
            if endpoint.endswith('/comments'):
                if method == 'POST':
                    comments.append({'id': 123, 'body': payload['body']})
                    raise OSError('ACK lost')
                return comments
            return self.api(endpoint, method, payload, **kwargs)
        with mock.patch.object(self.client, 'get', side_effect=hapi.HapiError('gone')), \
                mock.patch.object(issue_tree, 'api', side_effect=lost_ack):
            first_receipt = self.call('tool.inspect', {'operation_id': ident}, self.worker)['result']
            self.assertEqual(first_receipt['issue_record']['status'], 'unknown')
            unavailable = mock.Mock(side_effect=ValueError('HAPI unavailable'))
            second = daemon.handle_request(json.dumps({'schema_version': daemon_client.SCHEMA, 'action': 'tool.inspect',
                'params': {'operation_id': ident}, 'auth': self.worker}).encode(), 'owner', path=self.path,
                client_factory=unavailable)['result']
            unavailable.assert_not_called()
            self.assertEqual(second['issue_record']['status'], 'sent')
            self.assertEqual(second['draft'], 'Exact update')
            self.assertEqual(second['notes'], 'verified')
        self.assertEqual(len(comments), 1)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM worker_outbox').fetchone()[0], 0)
        with journal.transaction(self.path) as conn:
            key = 'tool-result:' + ident
            payload = json.loads(conn.execute('SELECT payload_json FROM owner_events WHERE event_id=?', (key,)).fetchone()[0])
            payload['text'] = payload['text'].replace('Exact update', 'tampered')
            conn.execute('UPDATE owner_events SET payload_json=? WHERE event_id=?', (json.dumps(payload), key))
        self.assertEqual(self.call('tool.inspect', {'operation_id': ident}, self.worker)['error_code'], 'tool_result_invalid')

    def test_native_tool_fallback_tick_stores_payload_without_issue_side_effect(self):
        first = self.invoke(self.worker)
        ident = first['operation_id']
        self.client.output = '{"draft":"Native result","notes":"fixture","references":["README.md"]}'
        before = list(self.github)
        daemon._sweep_worker_results(self.path, self.client)
        accepted = journal.operation(self.path, ident)
        self.assertEqual(accepted['state'], 'completed')
        daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(journal.operation(self.path, ident), accepted)
        self.assertEqual(self.github, before)  # Not a daemon-owned external effect.
        with mock.patch.object(self.client, 'get', side_effect=hapi.HapiError('gone')):
            result = self.call('tool.inspect', {'operation_id': ident}, self.worker)['result']
            self.assertEqual(result['draft'], 'Native result')
            self.assertEqual(result['issue_record']['status'], 'sent')
            after_receipt = list(self.github)
            daemon._sweep_worker_results(self.path, self.client)
            self.assertEqual(self.call('tool.inspect', {'operation_id': ident}, self.worker)['result'], result)
            self.assertEqual(self.github, after_receipt)

    def test_terminal_request_attaches_or_automatically_starts_next_attempt(self):
        first = self.invoke(self.worker)
        self.complete(first["operation_id"])
        attached = self.invoke(self.worker)
        self.assertEqual(attached["operation_id"], first["operation_id"])
        self.assertEqual(attached["state"], "completed")
        second = self.invoke(self.worker, request="Shorten the update.")
        self.assertEqual(second["attempt_no"], 2)
        self.assertEqual(second["parent_operation_id"], first["operation_id"])
        self.assertEqual(second["work_item_id"], first["work_item_id"])
        self.assertEqual(len(self.client.spawns), 2)
        self.assertEqual(sum(method == "POST" and endpoint == "repos/org/repo/issues"
                             for endpoint, method, _ in self.github), 1)

    def test_failed_and_cancelled_attempts_retry_without_flag(self):
        first = self.invoke(self.worker)
        journal.finish_operation(self.path, first["operation_id"], "error", "failed")
        second = self.invoke(self.worker)
        self.assertEqual(second["attempt_no"], 2)
        self.assertEqual(second["parent_operation_id"], first["operation_id"])
        journal.finish_operation(self.path, second["operation_id"], reason="cancel")
        third = self.invoke(self.worker)
        self.assertEqual(third["attempt_no"], 3)
        self.assertEqual(third["parent_operation_id"], second["operation_id"])

    def test_explicit_retry_requires_latest_id_even_for_identical_request(self):
        first = self.invoke(self.worker)
        self.complete(first["operation_id"])
        for wrong in ("missing-op", "parent-op"):
            result = self.call(params=self.params(retry_operation_id=wrong), auth=self.worker)
            self.assertEqual(result["error_code"], "tool_retry_required")
        second = self.invoke(self.worker, retry_operation_id=first["operation_id"])
        self.assertEqual(second["attempt_no"], 2)
        self.complete(second["operation_id"])
        result = self.call(params=self.params(retry_operation_id=first["operation_id"]), auth=self.worker)
        self.assertEqual(result["error_code"], "tool_retry_required")
        self.assertEqual(len(self.client.spawns), 2)

    def test_identical_params_from_another_worker_are_scope_denied(self):
        params = self.params()
        first = self.call(params=params, auth=self.worker)
        self.assertEqual(first["status"], "ok")
        other = {"operation_id": "other-parent", "hapi_session_id": "other-session",
                 "credential": "other-secret"}
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,state,"
                         "request_fingerprint,machine_id,hapi_session_id,created_at,updated_at,owner_epoch,"
                         "caller_owner_epoch,caller_hapi_session_id,worker_credential_hash) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                         (other["operation_id"], "other-slot", TASK, "issue:57", 1, "running", "fp", "machine",
                          other["hapi_session_id"], 1, 1, 0, 1, "owner-session",
                          hashlib.sha256(other["credential"].encode()).hexdigest()))
        before = len(self.github)
        with mock.patch("bridge.owner_broker._dispatch", side_effect=AssertionError("must reject before dispatch")):
            response = self.call(params=params, auth=other)
        self.assertEqual(response["error_code"], "tool_scope_denied")
        self.assertEqual(len(self.github), before)
        self.assertEqual(len(self.client.spawns), 1)

    def test_changed_live_request_or_source_cannot_hijack_tool(self):
        self.invoke(self.worker)
        for params, auth in ((self.params(request="Different draft"), self.worker), (self.params(), self.auth)):
            self.assertEqual(self.call(params=params, auth=auth)["error_code"], "tool_request_conflict")
        self.assertEqual(len(self.client.spawns), 1)

    def test_structured_registration_preserves_reply_scope(self):
        self.invoke(self.worker)
        reply_scope.check(self.path, "org/repo", 56, "See #58 for the wording.")
        with journal.connect(self.path) as conn:
            meta = tool_roles.metadata(conn, TASK, "issue:58")
        self.assertEqual(meta["role"], "external_writer")

    def test_worker_cannot_read_another_workers_or_tasks_tool(self):
        first = self.invoke(self.worker)
        with journal.transaction(self.path) as conn:
            row = conn.execute("SELECT evidence_refs FROM work_items").fetchone()
            meta = json.loads(row[0])
            meta[0]["source"]["id"] = "other-parent"
            conn.execute("UPDATE work_items SET evidence_refs=?", (json.dumps(meta),))
        result = self.call("tool.inspect", {"operation_id": first["operation_id"]}, self.worker)
        self.assertEqual(result["error_code"], "tool_scope_denied")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET task_ref='org/other#56' WHERE operation_id=?", (first["operation_id"],))
        self.assertEqual(self.call("tool.inspect", {"operation_id": first["operation_id"]}, self.worker)["status"], "failed")

    def test_uncertain_spawn_does_not_replay(self):
        with mock.patch.object(self.client, "post_with_raw", side_effect=hapi.HapiError("timeout", unknown=True)) as spawn:
            first = self.invoke(self.worker)
            again = self.invoke(self.worker)
        self.assertEqual(first["state"], "spawn_unknown")
        self.assertEqual(first["operation_id"], again["operation_id"])
        self.assertEqual(spawn.call_count, 1)
        result = self.call("tool.inspect", {"operation_id": first["operation_id"]}, self.worker)
        self.assertFalse(result["result"]["completed"])

    def test_worker_cannot_dispatch_arbitrary_role_or_override_model(self):
        for extra in ({"role": "code"}, {"model": "opus"}, {"tier": "opus"}, {"agent": "codex"}, {"task_ref": "other/repo#1"}):
            result = self.call(params=self.params(**extra), auth=self.worker)
            self.assertEqual(result["status"], "failed", result)
        self.assertFalse(self.github)
        self.assertEqual(self.call("worker.dispatch", {}, self.worker)["status"], "failed")
        self.assertEqual(self.call(auth=self.worker, plane="runner")["error_code"], "unknown_action")

    def test_authentication_precedes_external_calls(self):
        for auth in ({**self.worker, "credential": "bad"}, {**self.worker, "hapi_session_id": "wrong"},
                     {**self.auth, "credential": "bad"}, {}, {**self.worker, "task_ref": TASK}):
            result = self.call(auth=auth)
            self.assertEqual(result["status"], "failed")
        self.assertFalse(self.github)
        self.assertFalse(self.client.spawns)

    def test_stale_held_and_finished_parent_cannot_invoke(self):
        mutations = [("UPDATE owner_slots SET owner_epoch=2", "stale_owner"),
                     ("UPDATE owner_slots SET status='held'", "owner_not_ready"),
                     ("UPDATE operations SET state='completed' WHERE operation_id='parent-op'", "stale_worker")]
        for sql, code in mutations:
            with self.subTest(sql=sql):
                with journal.transaction(self.path) as conn:
                    conn.execute(sql)
                self.assertEqual(self.call(auth=self.worker)["error_code"], code)
                with journal.transaction(self.path) as conn:
                    conn.execute("UPDATE owner_slots SET owner_epoch=1,status='ready'")
                    conn.execute("UPDATE operations SET state='running' WHERE operation_id='parent-op'")
        journal.set_hold(self.path, TASK, "issue:57", True, 1, "hold-parent")
        self.assertEqual(self.call(auth=self.worker)["error_code"], "tool_parent_held")
        self.assertFalse(self.github)

    def test_disabled_dispatch_and_breaker_never_spawn(self):
        with mock.patch.dict(os.environ, {"COCODB_HAPI_DISPATCH": "0"}):
            self.assertEqual(self.call(auth=self.worker)["error_code"], "hapi_dispatch_disabled")
        self.assertFalse(self.github)
        with mock.patch("bridge.breaker.dispatch_guard", side_effect=ValueError("dispatch_circuit_open")):
            self.assertEqual(self.call(auth=self.worker)["error_code"], "dispatch_circuit_open")
        self.assertFalse(self.client.spawns)

    def test_unknown_creation_reconciles_without_duplicate(self):
        with mock.patch.object(issue_tree, "api", side_effect=RuntimeError("offline")):
            result = self.call(auth=self.worker)["result"]
            self.assertEqual(result["status"], "unknown")
            self.assertTrue(result["pending"])
            self.assertIn("issue_number", result)
        result = self.call(auth=self.worker)["result"]
        self.assertEqual(result["status"], "unknown")
        self.assertTrue(result["pending"])
        self.assertIn("issue_number", result)
        self.assertTrue(all(method != "POST" for _, method, _ in self.github))
        self.assertFalse(self.client.spawns)

    def test_result_guard_blocks_authorship_traces_and_bad_shapes(self):
        first = self.invoke(self.worker)
        result = self.complete(first["operation_id"], "Written by Claude")
        self.assertEqual(result["error_code"], "tool_result_invalid")
        self.assertEqual(journal.operation(self.path, first["operation_id"])["state"], "failed")
        for text in ("As an AI, I suggest fixing this.", "Co-Authored-By: Example", "由 AI 生成本次更新", "AI-assisted update",
                     "Generated with Cursor", "Co-Authored-By: Claude <noreply@anthropic.com>",
                     "This update was prepared using the Claude tool.", "由 Cursor 辅助生成",
                     "由 ChatGPT 协助撰写", "Drafted with DeepSeek.", "AI-powered draft",
                     "This text was assisted by an LLM."):
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, "tool_result_invalid"):
                tool_roles.validate_result(json.dumps({"draft": text, "notes": "", "references": ["README.md"]}))
        for value in ({}, {"draft": "draft", "notes": "", "references": []}, "plain text", None):
            with self.assertRaisesRegex(ValueError, "tool_result_invalid"):
                tool_roles.validate_result(json.dumps(value))
        # Domain facts about a tool are permitted without writing-process attribution.
        for text in ("Fix the model resolver's Sonnet route.", "fix: preserve ticket context",
                     "The patch fixes OpenAI API retries and documents the Claude endpoint.",
                     "Generated column types now match the model schema.",
                     "通过缓存整理请求顺序，修复超时重试。"):
            with self.subTest(clean=text):
                self.assertEqual(tool_roles.validate_result(json.dumps({
                    "draft": text, "notes": "", "references": ["README.md"]}))["draft"], text)

    def test_direct_dispatch_cannot_bypass_subissue_or_sonnet(self):
        prompt = self.root / "prompt.md"
        prompt.write_text("work")
        for model, tier in (("opus", "sonnet"), ("sonnet", "opus"), ("sonnet", "sonnet")):
            with self.assertRaises(ValueError):
                hapi.dispatch(self.path, TASK, "issue:58", "machine", "claude", model,
                              "bypassPermissions", str(self.root), prompt, "r1", "external_writer",
                              self.client, requested_tier=tier)
        self.assertFalse(self.client.spawns)

    def test_cli_uploads_request_without_credentials_in_params(self):
        request = self.root / "request.md"
        request.write_text("Polish this update")
        args = ["invoke", "--role", "external_writer", "--key", "draft", "--dir", "/writer",
                "--repository", str(ROOT), "--request-file", str(request), "--contract-revision", "r1"]
        with mock.patch.dict(os.environ, {"COCODB_OWNER_BROKER_SOCKET": "/owner.sock",
                 "COCODB_WORKER_OPERATION_ID": "parent-op", "COCODB_WORKER_CREDENTIAL": "worker-secret",
                 "HAPI_SESSION_ID": "parent-session"}), \
             mock.patch.object(daemon_client, "send", return_value={"status": "ok", "result": {}}) as send, \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(tool_roles.main(args), 0)
        self.assertEqual(send.call_args.args[1], "tool.invoke")
        self.assertEqual(send.call_args.args[2]["request"], "Polish this update")
        self.assertNotIn("worker-secret", json.dumps(send.call_args.args))
        self.assertEqual(send.call_args.kwargs["auth"], self.worker)

    def test_readonly_shell_gate_precedes_file_access(self):
        result = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "tool-role", "invoke"],
                                env={**os.environ, "COCODB_SA_READONLY": "1"}, capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout)["error_code"], "bridge_readonly")

    def test_schema_12_through_17_preserves_tables_columns_and_rows(self):
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO circuit_breakers(scope,subject_key,task_ref) VALUES ('x','y',?)", (TASK,))
            conn.execute("INSERT INTO claude_usage_ledger VALUES ('c','m',?,'managed_owner','opus',1,2,3,4,5,1)", (TASK,))
            conn.execute("INSERT INTO agy_usage_ledger VALUES ('a','m',?,'neon',1,2,3,4,10,1)", (TASK,))
        for version in (12, 13, 14, 15, 16, journal.SCHEMA_VERSION):
            with self.subTest(version=version):
                with journal.transaction(self.path) as conn:
                    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
                    before = {t: ([tuple(r) for r in conn.execute(f'PRAGMA table_info("{t}")')],
                                  [tuple(r) for r in conn.execute(f'SELECT * FROM "{t}"')]) for t in tables}
                    conn.execute(f"PRAGMA user_version={version}")
                for _ in range(2):
                    with journal.connect(self.path, write=True) as conn:
                        self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
                        self.assertEqual({r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}, set(tables))
                        for table, (columns, rows) in before.items():
                            self.assertEqual([tuple(r) for r in conn.execute(f'PRAGMA table_info("{table}")')], columns)
                            self.assertEqual([tuple(r) for r in conn.execute(f'SELECT * FROM "{table}"')], rows)


if __name__ == "__main__":
    unittest.main()
