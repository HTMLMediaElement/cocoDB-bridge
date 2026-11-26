"""Worker result authorization, durable receipts, and the sandbox client."""

from contextlib import closing, redirect_stderr, redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import bridge_daemon as daemon, daemon_client as client, hapi, journal, owner


ROOT = Path(__file__).resolve().parents[1]
TASK = "org/repo#1"


class WorkerResultBrokerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.sqlite"
        env = mock.patch.dict(os.environ, {}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.owner_auth = {"task_ref": TASK, "owner_epoch": 1, "hapi_session_id": "owner-session",
                           "credential": "test-owner-secret"}
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)",
                         (TASK, 1, "owner-session", "native", "owner-op", "ready", 1, None))
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,operation_id,"
                         "native_session_id,started_at,credential_hash) VALUES (?,?,?,?,?,?,?)",
                         (TASK, 1, "owner-session", "owner-op", "native", 1,
                          hashlib.sha256(self.owner_auth["credential"].encode()).hexdigest()))
        self.worker_a = self.worker("worker-a", state="delivering")
        self.worker_b = self.worker("worker-b")
        self.params = {"outcome": "result_received", "summary": "Completed the requested work"}
        self.hapi = mock.Mock(spec=hapi.Client)
        self.hapi.safe.side_effect = lambda value: value
        self.hapi.post.return_value = {"ok": True}
        self.factory = mock.Mock(return_value=self.hapi)

    def worker(self, operation_id, *, state="running", work_item_id=None, kind="worker"):
        session = operation_id + "-session"
        credential = "test-secret-" + operation_id
        with journal.transaction(self.path) as conn:
            conn.execute("""INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,
                request_fingerprint,machine_id,state,hapi_session_id,created_at,updated_at,attempt_no,
                owner_epoch,kind,caller_hapi_session_id,caller_owner_epoch,worker_credential_hash)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (operation_id, operation_id, TASK, work_item_id or operation_id, "fp", "machine", state,
                 session, 1, 1, 1, 1, kind, "owner-session", 1,
                 hashlib.sha256(credential.encode()).hexdigest()))
        return {"operation_id": operation_id, "hapi_session_id": session, "credential": credential}

    def request(self, params=None, *, auth=None, action="worker.result", plane="owner", client_factory=...):
        data = {"schema_version": client.SCHEMA, "action": action,
                "params": self.params if params is None else params,
                "auth": self.worker_a if auth is None else auth}
        return daemon.handle_request(json.dumps(data).encode(), plane, path=self.path,
                                     client_factory=self.factory if client_factory is ... else client_factory)

    def snapshot(self):
        with closing(journal.connect(self.path)) as conn:
            return tuple([dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                         for table in ("operations", "worker_outbox", "owner_events"))

    def outbox(self, operation_id):
        with closing(journal.connect(self.path)) as conn:
            return dict(conn.execute("SELECT * FROM worker_outbox WHERE operation_id=?", (operation_id,)).fetchone())

    def assert_denied(self, error, params=None, *, auth=None, action="worker.result", plane="owner"):
        before = self.snapshot()
        response = self.request(params, auth=auth, action=action, plane=plane)
        self.assertEqual(response, {"status": "failed", "error_code": error, "exit_code": 1})
        for secret in (self.worker_a["credential"], self.worker_b["credential"], self.owner_auth["credential"],
                       (auth or {}).get("credential")):
            if isinstance(secret, str) and secret.strip():
                self.assertNotIn(secret, json.dumps(response))
        self.assertEqual(self.snapshot(), before)
        self.factory.assert_not_called()
        self.hapi.post.assert_not_called()

    def test_own_result_commits_and_delivers(self):
        before_b = journal.operation(self.path, "worker-b")
        params = {**self.params, "operation_id": "worker-a", "evidence_refs": ["src/main.py:8"]}
        response = self.request(params)
        self.assertEqual(response["status"], "ok")
        result = response["result"]
        self.assertEqual(result, {"operation_id": "worker-a", "state": "completed", "outcome": "result_received",
                                  "owner_delivery": {"status": "queued", "local_id": "cocodb-worker-worker-a"}})
        row = journal.operation(self.path, "worker-a")
        self.assertEqual(row["state"], "completed")
        self.assertEqual(row["outcome"], "result_received")
        self.assertEqual(row["result_summary_sha"], hashlib.sha256(params["summary"].encode()).hexdigest())
        self.assertEqual(json.loads(row["evidence_refs"]), params["evidence_refs"])
        self.assertIsNone(row["worker_credential_hash"])
        outbox = self.outbox("worker-a")
        self.assertEqual(outbox["state"], "queued")
        self.assertEqual(outbox["target_hapi_session_id"], "owner-session")
        self.assertEqual(json.loads(outbox["payload_json"]),
                         {"operation_id": "worker-a", "state": "completed", "summary": params["summary"],
                          "evidence_refs": params["evidence_refs"]})
        self.factory.assert_called_once_with()
        self.hapi.post.assert_called_once_with("/api/sessions/owner-session/messages",
                {"text": outbox["payload_json"], "localId": outbox["local_id"]})
        self.assertEqual(journal.operation(self.path, "worker-b"), before_b)
        self.assertEqual(len(self.snapshot()[1]), 1)
        self.assertNotIn(self.worker_a["credential"], json.dumps(response))

    def test_params_cannot_select_another_worker(self):
        self.assert_denied("worker_scope_denied", {**self.params, "operation_id": "worker-b"})

    def test_auth_cannot_select_another_worker(self):
        self.assert_denied("worker_credential_invalid", {**self.params, "operation_id": "worker-b"},
                           auth={**self.worker_a, "operation_id": "worker-b"})

    def test_invalid_auth_is_fail_closed(self):
        missing = {key: value for key, value in self.worker_a.items() if key != "credential"}
        # Explicit worker credentials are required even if the daemon's environment has them.
        with mock.patch.dict(os.environ, {"COCODB_WORKER_CREDENTIAL": self.worker_a["credential"],
                                          "HAPI_SESSION_ID": self.worker_a["hapi_session_id"]}):
            for auth, code in ((missing, "worker_credential_required"),
                               ({**self.worker_a, "credential": ""}, "worker_credential_required"),
                               ({**self.worker_a, "credential": "incorrect-secret"}, "worker_credential_invalid"),
                               ({**self.worker_a, "hapi_session_id": "wrong-session"}, "worker_credential_invalid"),
                               ({**self.worker_a, "hapi_session_id": ""}, "invalid_auth"),
                               ({**self.worker_a, "task_ref": TASK}, "invalid_request"),
                               (self.owner_auth, "invalid_request")):
                with self.subTest(code=code):
                    self.assert_denied(code, auth=auth)

    def test_terminal_and_owner_operations_cannot_be_finished_by_worker(self):
        journal.finish_operation(self.path, "worker-a", "result_received", "Original result")
        for outcome in ("result_received", "error"):
            with self.subTest(outcome=outcome):
                self.assert_denied("stale_worker", {**self.params, "outcome": outcome})
        for item, kind in (("owner", "worker"), ("secondary_owner", "owner"), ("owner-like", "owner")):
            with self.subTest(item=item, kind=kind):
                auth = self.worker("reserved-" + item, work_item_id=item, kind=kind)
                self.assert_denied("stale_worker", auth=auth)

    def test_only_journal_outcomes_and_own_id_are_accepted(self):
        for outcome, state in journal.RESULT_STATES.items():
            with self.subTest(outcome=outcome):
                auth = self.worker("op-" + outcome)
                response = self.request({"outcome": outcome, "summary": "Report"}, auth=auth)
                self.assertEqual(response["status"], "ok")
                self.assertEqual(response["result"]["operation_id"], auth["operation_id"])
                self.assertEqual(journal.operation(self.path, auth["operation_id"])["state"], state)
                self.assertEqual(json.loads(self.outbox(auth["operation_id"])["payload_json"])["evidence_refs"], [])

    def test_tool_worker_can_report_terminal_result(self):
        # Specialist tools have worker credentials, but their delivery is via tool.inspect.
        auth = self.worker("external-writer", kind="tool")
        summary = '{"draft":"Update","notes":"","references":["README.md"]}'
        response = self.request({"outcome": "result_received", "summary": summary}, auth=auth)
        self.assertEqual(response["status"], "ok")
        self.assertEqual(response["result"]["owner_delivery"], {"status": "absent"})
        row = journal.operation(self.path, auth["operation_id"])
        self.assertEqual(row["state"], "completed")
        self.assertEqual(row["result_summary_sha"], hashlib.sha256(summary.encode()).hexdigest())
        self.assertIsNone(row["worker_credential_hash"])
        self.assertEqual(self.snapshot()[1], [])
        self.factory.assert_called_once_with()
        self.hapi.post.assert_not_called()

    def test_invalid_result_params_are_rejected_without_mutation(self):
        for field, values, error in (
                ("operation_id", ("", " ", None, 12), "worker_scope_denied"),
                ("outcome", ("failed", "blocked", "running", None, []), "invalid_outcome"),
                ("summary", ("", " \n", None, 12, "x" * (daemon.MAX_WORKER_RESULT_SUMMARY_BYTES + 1),
                             "\ud800"), "invalid_summary"),
                ("evidence_refs", ("ref", None, [1], [{}], ["ref"] * (daemon.MAX_WORKER_RESULT_EVIDENCE_REFS + 1),
                                   ["x" * (daemon.MAX_WORKER_RESULT_EVIDENCE_REF_BYTES + 1)], ["\ud800"]),
                 "invalid_evidence_refs")):
            for value in values:
                with self.subTest(field=field, error=error):
                    self.assert_denied(error, {**self.params, field: value})
        self.assert_denied("invalid_request", {**self.params, "task_ref": TASK})
        self.assert_denied("invalid_request", {"summary": "Report"})
        self.assert_denied("invalid_request", {"outcome": "result_received"})

    def test_worker_cannot_use_owner_only_actions(self):
        for action in sorted(daemon.OWNER_ACTIONS - daemon.WORKER_ACTIONS):
            with self.subTest(action=action):
                self.assert_denied("worker_scope_denied" if action in daemon.MANAGED_ACTIONS else "invalid_request",
                                   {}, action=action)
                self.assert_denied("owner_credential_invalid", {}, action=action,
                                   auth={**self.owner_auth, "credential": self.worker_a["credential"]})
        self.assert_denied("unknown_action", plane="runner")

    def test_flush_exception_keeps_committed_result(self):
        self.hapi.post.side_effect = RuntimeError("delivery failed: " + self.worker_a["credential"])
        response = self.request()
        self.assertEqual(response["status"], "ok")
        self.assertEqual(response["result"]["owner_delivery"], {"status": "pending", "reason": "operation_failed"})
        self.assertEqual(journal.operation(self.path, "worker-a")["state"], "completed")
        self.assertEqual(self.outbox("worker-a")["state"], "pending")
        self.assertNotIn(self.worker_a["credential"], json.dumps(response))

    def test_client_factory_failure_keeps_outbox_pending(self):
        self.factory.side_effect = ValueError("private token unavailable")
        response = self.request()
        self.assertEqual(response["status"], "ok")
        self.assertEqual(response["result"]["owner_delivery"]["status"], "pending")
        self.assertEqual(journal.operation(self.path, "worker-a")["state"], "completed")
        self.assertEqual(self.outbox("worker-a")["state"], "pending")
        self.assertNotIn("private token", json.dumps(response))

    def test_default_client_and_response_scrubbing(self):
        with mock.patch.object(daemon.owner_broker, "_client", return_value=self.hapi) as factory, \
                mock.patch.object(owner, "flush_worker", return_value={"status": "pending",
                                  "local_id": self.worker_a["credential"]}) as flush:
            response = self.request(client_factory=None)
        factory.assert_called_once_with()
        flush.assert_called_once_with(self.path, "worker-a", self.hapi)
        self.assertEqual(response["status"], "ok")
        self.assertEqual(response["result"]["owner_delivery"]["local_id"], "[REDACTED]")


class WorkerResultClientTests(unittest.TestCase):
    AUTH = {"operation_id": "worker-a", "hapi_session_id": "worker-a-session", "credential": "test-worker-secret"}
    ENV = {"COCODB_WORKER_OPERATION_ID": AUTH["operation_id"], "HAPI_SESSION_ID": AUTH["hapi_session_id"],
           "COCODB_WORKER_CREDENTIAL": AUTH["credential"], "COCODB_OWNER_BROKER_SOCKET": "/owner.sock",
           "COCODB_OWNER_CREDENTIAL": "test-owner-secret", "COCODB_OWNER_EPOCH": "not-an-epoch"}

    def test_worker_auth_from_env(self):
        self.assertEqual(client.worker_auth_from_env(self.ENV), self.AUTH)
        self.assertEqual(client.worker_auth_from_env({"COCODB_OWNER_CREDENTIAL": "owner-only"}),
                         {"operation_id": "", "hapi_session_id": "", "credential": ""})

    def test_client_sends_explicit_operation_id_and_evidence(self):
        args = ["worker-result", "--outcome", "result_received", "--summary", "Result",
                "--operation-id", "worker-b", "--evidence", "ref-a", "--evidence", "ref-b"]
        with mock.patch.dict(os.environ, self.ENV, clear=True), \
                mock.patch.object(client, "send", return_value={"status": "ok", "result": {"state": "completed"}}) as send, \
                redirect_stdout(io.StringIO()) as output:
            self.assertEqual(client.main(args), 0)
        send.assert_called_once_with("/owner.sock", "worker.result", {"operation_id": "worker-b", "outcome": "result_received",
                "summary": "Result", "evidence_refs": ["ref-a", "ref-b"]}, auth=self.AUTH, timeout=60)
        self.assertEqual(json.loads(output.getvalue()), {"state": "completed"})

    def test_summary_file_and_default_operation_id(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "summary.json"
            body = '{"draft":"结果","notes":"","references":["README.md"]}\n'
            path.write_text(body, encoding="utf-8")
            action, params = client._arguments(["worker-result", "--outcome", "result_received", "--summary-file", str(path)])
        self.assertEqual(action, "worker.result")
        self.assertEqual(params, {"outcome": "result_received", "summary": body, "evidence_refs": []})
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            client._arguments(["worker-result", "--outcome", "error", "--summary", "a", "--summary-file", "unused"])

    def test_wrapper_is_daemon_only_without_pythonpath(self):
        with tempfile.TemporaryDirectory() as temp:
            env = {"PATH": os.environ.get("PATH", os.defpath), "PYTHONDONTWRITEBYTECODE": "1", **self.ENV,
                   "COCODB_OWNER_BROKER_SOCKET": str(Path(temp) / "missing.sock")}
            args = [str(ROOT / "bin/cocodb-bridge-sa"), "worker-result", "--outcome", "result_received", "--summary", "Result"]
            output = subprocess.run(args, cwd=temp, env=env, capture_output=True, text=True, timeout=10)
            self.assertEqual(output.returncode, 1, output.stderr)
            self.assertEqual(json.loads(output.stdout)["error_code"], "broker_unavailable")
            output = subprocess.run(args, cwd=temp, env={**env, "COCODB_SA_READONLY": "1"},
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(output.returncode, 1, output.stderr)
            self.assertEqual(json.loads(output.stdout)["error_code"], "bridge_readonly")

    def test_external_writer_prompt_mentions_worker_result(self):
        prompt = (ROOT / "bridge/prompts/external_writer.md").read_text(encoding="utf-8")
        for text in ("worker-result", "worker.result", "COCODB_WORKER_OPERATION_ID", "COCODB_OWNER_BROKER_SOCKET"):
            self.assertIn(text, prompt)


if __name__ == "__main__":
    unittest.main()
