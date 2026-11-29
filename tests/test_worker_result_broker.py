"""Worker result authorization, durable receipts, and the sandbox client."""

from contextlib import closing, redirect_stderr, redirect_stdout
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest
from unittest import mock

from bridge import bridge_daemon as daemon, daemon_client as client, hapi, journal, message, owner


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
                owner_epoch,kind,caller_hapi_session_id,caller_owner_epoch,worker_credential_hash,local_id)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (operation_id, operation_id, TASK, work_item_id or operation_id, "fp", "machine", state,
                 session, 1, 1, 1, 1, kind, "owner-session", 1,
                 hashlib.sha256(credential.encode()).hexdigest(), "cocodb-" + operation_id))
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

    def test_reconcile_no_progress_and_late_ack_cannot_reopen_rpc_result(self):
        ident = self.worker_a['operation_id']
        before = journal.operation(self.path, ident)
        self.hapi.post.return_value = {'queuedLocalIds': [before['local_id']]}
        self.assertEqual(hapi.reconcile(self.path, ident, self.hapi), before)

        def queued_ack(endpoint, body):
            if endpoint.endswith('queued-state'):
                self.assertEqual(self.request()['status'], 'ok')
                return {'queuedLocalIds': body['localIds']}
            return {'ok': True}

        self.hapi.post.side_effect = queued_ack
        after = hapi.reconcile(self.path, ident, self.hapi)
        self.assertEqual(after['state'], 'completed')
        self.assertEqual(after['result_summary_sha'], hashlib.sha256(self.params['summary'].encode()).hexdigest())
        self.assertEqual(len(self.snapshot()[1]), 1)

    def test_two_authenticated_requests_share_exact_result_but_new_rpc_is_stale(self):
        verify = owner.require_worker
        barrier = threading.Barrier(2, timeout=5)
        def authenticate(*args, **kwargs):
            actor = verify(*args, **kwargs)
            if kwargs.get('include_operation'):
                barrier.wait()
            return actor
        with mock.patch.object(owner, 'require_worker', side_effect=authenticate), ThreadPoolExecutor(max_workers=2) as pool:
            results = [pool.submit(self.request) for _ in range(2)]
            self.assertEqual([future.result(timeout=10)['status'] for future in results], ['ok', 'ok'])
        self.assertEqual(self.request()['error_code'], 'stale_worker')
        self.assertEqual(len(self.snapshot()[1]), 1)
        self.assertEqual(len([call for call in self.hapi.post.call_args_list if call.args[0].endswith('/messages')]), 1)
        self.assertEqual(len([e for e in self.snapshot()[2] if e['kind'] == 'worker_result']), 1)

    def test_authenticated_old_caller_result_is_stale_evidence_not_successor_delivery(self):
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET owner_epoch=2,current_hapi_session_id='successor'")
        response = self.request()
        self.assertEqual(response['status'], 'ok')
        self.assertEqual(response['result']['owner_delivery']['status'], 'stale_evidence')
        self.assertEqual(journal.operation(self.path, 'worker-a')['result_summary_sha'], hapi.digest(self.params['summary']))
        self.hapi.post.assert_not_called()

    def test_legacy_inactive_native_result_is_collected_by_tick(self):
        journal.set_hold(self.path, TASK, 'worker-b', True, 1, 'park-other')
        self.hapi.get.side_effect = lambda endpoint: ({'messages': [{'seq': 1, 'content': {'role': 'agent',
            'content': {'type': 'result', 'result': 'confirmed legacy result'}}}]} if endpoint.endswith('/messages') else
            {'session': {'id': 'worker-a-session', 'active': False, 'thinking': False, 'backgroundTaskCount': 0}})
        daemon._sweep_worker_results(self.path, self.hapi)
        self.assertEqual(journal.operation(self.path, 'worker-a')['state'], 'completed')
        self.assertEqual(json.loads(self.outbox('worker-a')['payload_json'])['summary'], 'confirmed legacy result')

    def test_legacy_tick_race_and_unknown_delivery_do_not_resend(self):
        journal.set_hold(self.path, TASK, 'worker-b', True, 1, 'park-other')
        barrier = threading.Barrier(2, timeout=5)
        messages = [{'seq': 1, 'content': {'role': 'agent',
                     'content': {'type': 'result', 'result': 'confirmed legacy result'}}}]

        def observe(endpoint):
            if endpoint.endswith('/messages'):
                barrier.wait()
                return {'messages': messages}
            return {'session': {'id': 'worker-a-session', 'active': False,
                                'thinking': False, 'backgroundTaskCount': 0}}

        posts, invoked = [], False

        def post(endpoint, body):
            if endpoint.endswith('/owner-session/messages'):
                posts.append(body.copy())
                raise hapi.HapiError('result POST acknowledgement lost', unknown=True)
            self.assertTrue(endpoint.endswith('/owner-session/messages/queued-state'), endpoint)
            return ({'invokedLocalMessages': [{'localId': body['localIds'][0]}]} if invoked else
                    {'indeterminateLocalIds': body['localIds']})

        self.hapi.get.side_effect = observe
        self.hapi.post.side_effect = post
        with ThreadPoolExecutor(max_workers=2) as pool:
            ticks = [pool.submit(daemon._sweep_worker_results, self.path, self.hapi) for _ in range(2)]
            for tick in ticks:
                tick.result(timeout=10)
        accepted = journal.operation(self.path, 'worker-a')
        self.assertEqual(accepted['state'], 'completed')
        self.assertEqual(self.outbox('worker-a')['state'], 'unknown')
        self.assertEqual(len(self.snapshot()[1]), 1)
        self.assertEqual(len([event for event in self.snapshot()[2] if event['kind'] == 'worker_result']), 1)
        self.assertEqual(len(posts), 1)
        self.assertEqual(json.loads(posts[0]['text'])['summary'], 'confirmed legacy result')
        for _ in range(2):
            daemon._sweep_worker_results(self.path, self.hapi)
            owner.sweep_worker_outbox(self.path, self.hapi)
            self.assertEqual(self.outbox('worker-a')['state'], 'unknown')
        invoked = True
        owner.sweep_worker_outbox(self.path, self.hapi)
        owner.sweep_worker_outbox(self.path, self.hapi)
        self.assertEqual(self.outbox('worker-a')['state'], 'invoked')
        self.assertEqual(journal.operation(self.path, 'worker-a'), accepted)
        self.assertEqual(self.request()['error_code'], 'stale_worker')
        self.assertEqual(len(posts), 1)
        self.assertEqual(len([event for event in self.snapshot()[2] if event['kind'] == 'worker_result']), 1)

    def test_worker_delivery_serializes_until_real_invocation(self):
        posted = []
        def post(endpoint, body):
            if endpoint.endswith('/messages'):
                posted.append(body['localId'])
                return {'ok': True}
            return {'queuedLocalIds': body['localIds'], 'invokedLocalMessages': []}
        self.hapi.post.side_effect = post
        self.assertEqual(self.request()['result']['owner_delivery']['status'], 'queued')
        self.assertEqual(self.request(auth=self.worker_b)['result']['owner_delivery']['status'], 'pending')
        first, second = (self.outbox(ident) for ident in ('worker-a', 'worker-b'))
        actor = owner.require_owner(self.path, TASK, 'hook', credential=self.owner_auth['credential'],
                                    session=self.owner_auth['hapi_session_id'], expected_epoch=1, native='native')
        for prompt in (first['payload_json'] + '\n' + second['payload_json'], first['payload_json'] + ' '):
            self.assertFalse(owner.accept_worker_prompt(self.path, actor, prompt))
        for foreign in (dict(actor, hapi_session_id='other-session'), dict(actor, owner_epoch=2),
                        dict(actor, slot_role='secondary_owner')):
            self.assertFalse(owner.accept_worker_prompt(self.path, foreign, first['payload_json']))
        with self.assertRaisesRegex(ValueError, 'owner_credential_invalid'):
            owner.accept_worker_prompt(self.path, dict(actor, credential='incorrect'), first['payload_json'])
        journal.set_hold(self.path, TASK, 'owner', True, 1, 'park-fixture')
        self.assertFalse(owner.accept_worker_prompt(self.path, actor, first['payload_json']))
        journal.set_hold(self.path, TASK, 'owner', False, 2, 'continue-fixture')
        with mock.patch.object(owner, 'drain_quota_queue'), mock.patch.object(owner, 'sweep_ready_inputs'):
            daemon._owner_maintenance_tick(self.path, self.hapi)
            self.assertEqual(posted, [first['local_id']])
            self.assertEqual([self.outbox(ident)['state'] for ident in ('worker-a', 'worker-b')], ['queued', 'pending'])
            self.assertTrue(owner.accept_worker_prompt(self.path, actor, first['payload_json']))
            daemon._owner_maintenance_tick(self.path, self.hapi)
            self.assertEqual(posted, [first['local_id'], second['local_id']])
            self.assertEqual(self.outbox('worker-a')['state'], 'invoked')
            self.assertEqual(self.outbox('worker-b')['state'], 'queued')
            self.assertTrue(owner.accept_worker_prompt(self.path, actor, second['payload_json']))
            daemon._owner_maintenance_tick(self.path, self.hapi)
        self.assertEqual(posted, [first['local_id'], second['local_id']])
        self.assertEqual(self.outbox('worker-b')['state'], 'invoked')

    def test_concurrent_flush_claims_one_delivery_before_post(self):
        for ident in ('worker-a', 'worker-b'):
            journal.finish_operation(self.path, ident, 'result_received', 'fixture result')
        entered, release = threading.Event(), threading.Event()
        posted = []
        def post(endpoint, body):
            if endpoint.endswith('/queued-state'):
                return {'indeterminateLocalIds': body['localIds']}
            posted.append(body['localId'])
            entered.set()
            if not release.wait(5):
                raise AssertionError('fixture POST was not released')
            return {'ok': True}
        self.hapi.post.side_effect = post
        with ThreadPoolExecutor(max_workers=2) as threads:
            flight = threads.submit(owner.flush_worker, self.path, 'worker-a', self.hapi)
            try:
                self.assertTrue(entered.wait(5))
                self.assertEqual(owner.flush_worker(self.path, 'worker-b', self.hapi)['status'], 'pending')
                self.assertEqual(owner.flush_worker(self.path, 'worker-a', self.hapi)['status'], 'unknown')
            finally:
                release.set()
            self.assertEqual(flight.result(timeout=5)['status'], 'queued')
        self.assertEqual(posted, ['cocodb-worker-worker-a'])

    def test_indeterminate_ack_and_lookup_never_release_next_result(self):
        self.hapi.post.return_value = {}
        self.assertEqual(self.request()['result']['owner_delivery']['status'], 'unknown')
        self.assertEqual(self.request(auth=self.worker_b)['result']['owner_delivery']['status'], 'pending')
        self.hapi.post.side_effect = hapi.HapiError('fixture lookup rejected', unknown=False)
        owner.sweep_worker_outbox(self.path, self.hapi)
        self.assertEqual([self.outbox(ident)['state'] for ident in ('worker-a', 'worker-b')], ['unknown', 'pending'])
        self.assertEqual([call.args[1]['localId'] for call in self.hapi.post.call_args_list
                          if call.args[0].endswith('/messages')], ['cocodb-worker-worker-a'])

    def test_native_hook_confirmation_during_post_is_not_downgraded(self):
        actor = owner.require_owner(self.path, TASK, 'hook', credential=self.owner_auth['credential'],
                                    session=self.owner_auth['hapi_session_id'], expected_epoch=1, native='native')
        def post(endpoint, body):
            self.assertTrue(endpoint.endswith('/messages'))
            self.assertTrue(owner.accept_worker_prompt(self.path, actor, body['text']))
            return {'ok': True}
        self.hapi.post.side_effect = post
        for auth in (self.worker_a, self.worker_b):
            self.assertEqual(self.request(auth=auth)['result']['owner_delivery']['status'], 'invoked')
        self.assertEqual(self.outbox('worker-a')['state'], 'invoked')
        self.assertEqual(self.outbox('worker-b')['state'], 'invoked')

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
        with journal.transaction(self.path) as conn:
            conn.execute('INSERT INTO work_items(task_ref,work_item_id,logical_key,title,created_at,evidence_refs) VALUES (?,?,?,?,?,?)',
                         (TASK, 'external-writer', 'tool-fixture', 'tool', 1, json.dumps([{'type': 'tool-role/v1',
                          'role': 'external_writer', 'source': {'kind': 'owner', 'id': 'owner-session'}}])))
        summary = '{"draft":"Update","notes":"","references":["README.md"]}'
        response = self.request({"outcome": "result_received", "summary": summary}, auth=auth)
        self.assertEqual(response["status"], "ok")
        self.assertEqual(response["result"]["owner_delivery"], {"status": "absent"})
        row = journal.operation(self.path, auth["operation_id"])
        self.assertEqual(row["state"], "completed")
        self.assertEqual(row["result_summary_sha"], hashlib.sha256(summary.encode()).hexdigest())
        self.assertIsNone(row["worker_credential_hash"])
        self.assertEqual(self.snapshot()[1], [])
        self.factory.assert_not_called()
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


class WorkerResultNoticeTests(unittest.TestCase):
    worker = WorkerResultBrokerTests.worker
    request = WorkerResultBrokerTests.request
    snapshot = WorkerResultBrokerTests.snapshot
    outbox = WorkerResultBrokerTests.outbox

    def dispatch(self, item):
        self.hapi.base, self.hapi.jwt = 'http://fixture', 'fixture-jwt'
        self.hapi.post_with_raw.return_value = ({'type': 'success', 'sessionId': 'new-session'}, '{}')
        def post(endpoint, body):
            if endpoint.endswith('/queued-state'):
                return {'queuedLocalIds': body['localIds']}
            with journal.connect(self.path) as conn:
                receipt = hapi.result_notice_record(conn, body['localId'].removeprefix('cocodb-'))
                self.assertEqual(receipt['kind'], 'worker_result_notice_intent')
            return {'ok': True}
        self.hapi.post.side_effect = post
        resolution = {'runtime': 'codex', 'execution_target': 'model', 'provider': 'openai', 'effort': 'high'}
        with mock.patch.dict(os.environ, {'COCODB_BROKER_MACHINE_ID': 'fixture'}), \
                mock.patch.object(owner, 'resolve', return_value=resolution), \
                mock.patch.object(daemon.owner_broker.cli, 'operation_project', return_value={}), \
                mock.patch.object(daemon.owner_broker.autoreg, 'worker_operation', return_value={}), \
                mock.patch.object(daemon.owner_broker.subprocess, 'run'):
            response = self.request({'work_item': item, 'dir': str(self.path.parent), 'role': 'code',
                'prompt': 'bounded task', 'contract_revision': 'r1'}, auth=self.owner_auth, action='worker.dispatch')
        self.assertEqual(response['status'], 'ok', response)
        return response['result']

    def setUp(self):
        WorkerResultBrokerTests.setUp(self)
        # Unrelated legacy attempts are explicitly parked in these strict-S1 tests.
        for item in ('worker-a', 'worker-b'):
            journal.set_hold(self.path, TASK, item, True, 1, 'park-legacy-' + item)
        self.op = self.dispatch('issue:2')
        self.ident, self.sid = self.op['operation_id'], self.op['hapi_session_id']
        self.endpoint = hapi.session_path(self.sid)
        self.prompt, = [call.args[1] for call in self.hapi.post.call_args_list
                        if call.args[0] == self.endpoint + '/messages']
        self.hapi.post.side_effect = None
        self.hapi.post.reset_mock()
        self.session = {'id': self.sid, 'active': True, 'thinking': False, 'backgroundTaskCount': 0}
        self.user = {'seq': 1, 'role': 'user', 'localId': self.op['local_id'],
                     'content': {'type': 'text', 'text': self.prompt['text']}}
        self.messages = [self.user]
        def get(endpoint):
            self.assertIn(endpoint, (self.endpoint, self.endpoint + '/messages'))  # No legacy session reads.
            return {'messages': self.messages} if endpoint.endswith('/messages') else {'session': self.session}
        self.hapi.get.side_effect = get
        self.payload = {'operation_id': self.ident, 'outcome': 'result_received',
                        'summary': '结果 verified', 'evidence_refs': ['src/main.py:8']}

    @staticmethod
    def marker(payload):
        return 'COCODB_WORKER_RESULT ' + json.dumps(payload)

    @staticmethod
    def reply(seq, text, role='agent', codex=False):
        if codex:
            data = {'type': 'event', 'data': {'type': 'codex', 'data': {'type': 'message', 'message': text}}}
        else:
            data = {'type': 'output', 'data': {'type': 'assistant', 'message': {
                'role': 'assistant', 'content': [{'type': 'text', 'text': text}]}}}
        return {'seq': seq, 'content': {'role': role, 'content': data}}

    def codex_result_page(self, text):
        # #84's latest-page tail, with synthetic identity, message and usage.
        # HAPI omits row-level role and sessionId in this shape.
        def codex(seq, kind, **fields):
            return {'seq': seq, 'content': {'role': 'agent', 'content': {'type': 'codex', 'data': {
                'type': kind, 'id': 'fixture-event-id', 'turn_id': 'fixture-turn', **fields}}}}

        return [codex(420, 'message', message=text),
                codex(421, 'token_count', flavor='codex', info={'total_tokens': 25},
                      inputTokenSemantics='fixture', model='fixture-model', scope='fixture-scope',
                      scope_role='fixture-role', thread_id='fixture-thread', usageSchema='fixture-usage'),
                {'seq': 422, 'content': {'role': 'agent', 'content': {'type': 'event', 'data': {'type': 'ready'}}}},
                codex(423, 'turn_duration', flavor='codex', durationMs=2488641)]

    def frames(self, *items):
        ready = {'seq': 100, 'content': {'role': 'agent', 'content': {'type': 'event', 'data': {'type': 'ready'}}}}
        self.messages = [ready, *reversed(items), self.user]  # HAPI is not assumed to return chronological order.

    def tick(self):
        with mock.patch.object(owner, 'drain_quota_queue'), mock.patch.object(owner, 'sweep_ready_inputs'):
            daemon._owner_maintenance_tick(self.path, self.hapi)

    def idle_events(self):
        return [row for row in self.snapshot()[2] if row['kind'] == 'idle_without_result']

    def liveness_events(self):
        return [row for row in self.snapshot()[2] if row['kind'] == 'owner_liveness_alert']

    def signed_alert_sink(self, *, lost_response=False):
        posts = []

        def send(repo, issue, body, **_kwargs):
            self.assertEqual((repo, issue), ('org/repo', 1))
            posts.append({'id': 123 + len(posts), 'body': body})
            if lost_response:
                raise OSError('fixture lost response')
            return posts[-1]['id']

        for patch in (mock.patch.dict(os.environ, COCODB_HMAC_KEY_FILE='fixture-key'),
                      mock.patch.object(message, 'read_key', return_value=b'k' * 32),
                      mock.patch.object(message, 'gh_send', side_effect=send),
                      mock.patch('bridge.issue_tree.api', side_effect=lambda *_a, **_k: posts)):
            patch.start()
            self.addCleanup(patch.stop)
        return posts

    def assert_ignored(self, *items):
        with journal.transaction(self.path) as conn:
            conn.execute("DELETE FROM owner_events WHERE kind='idle_without_result'")
        self.frames(*items)
        before = self.snapshot()[:2]
        self.hapi.post.reset_mock()
        with mock.patch.object(journal, '_finish_operation', wraps=journal._finish_operation) as finish, \
                mock.patch.object(owner, 'flush_worker', wraps=owner.flush_worker) as flush:
            self.tick()
            events = self.idle_events()
            self.tick()
            finish.assert_not_called()
            flush.assert_not_called()
        self.assertEqual((self.snapshot()[:2], journal.operation(self.path, self.ident)['state']), (before, 'delivering'))
        self.assertEqual(events, self.idle_events())
        self.assertLessEqual(len(events), 1)
        if events:
            self.assertEqual(events[0]['event_id'], 'idle-without-result:' + self.ident)
        self.hapi.post.assert_not_called()

    def test_dispatch_notice_and_last_valid_reply_finish_and_notify_once(self):
        self.assertEqual(self.op['state'], 'delivering')
        *prefix, line = self.prompt['text'].splitlines()
        self.assertEqual(prefix, ('bounded task\n\n' + (ROOT / 'deploy/worker-notice.md').read_text().rstrip('\n')).splitlines())
        for required in ('最后一条 agent 回复', '"operation_id":"' + self.ident + '"', 'COCODB_WORKER_RESULT '):
            self.assertIn(required, line)
        with journal.connect(self.path) as conn:
            record = hapi.result_notice_record(conn, self.ident)
            self.assertEqual(json.loads(record['payload_json']), {
                'operation_id': self.ident, 'hapi_session_id': self.sid, 'local_id': self.op['local_id']})
            self.assertIsNone(hapi.result_notice_record(conn, 'worker-a'))
        before_old = [journal.operation(self.path, f'worker-{key}') for key in ('a', 'b')]
        last = self.reply(3, '完成\n' + self.marker(self.payload), codex=True)
        last['content'] = json.dumps(last['content'])
        self.frames(self.reply(2, 'not the last result'), last)
        with mock.patch.object(daemon, '_worker_result_params', wraps=daemon._worker_result_params) as validate, \
                mock.patch.object(journal, '_finish_operation', wraps=journal._finish_operation) as finish, \
                mock.patch.object(owner, 'flush_worker', wraps=owner.flush_worker) as flush, \
                mock.patch.object(owner, 'require_worker') as auth:
            for _ in range(3):
                self.tick()
            validate.assert_called_once_with(self.payload, self.ident)
            finish.assert_called_once()
            flush.assert_called_with(self.path, self.ident, self.hapi)
            auth.assert_not_called()
        result = journal.operation(self.path, self.ident)
        self.assertEqual((result['state'], result['outcome']), ('completed', 'result_received'))
        self.assertEqual(result['result_summary_sha'], hashlib.sha256(self.payload['summary'].encode()).hexdigest())
        self.assertEqual(json.loads(result['evidence_refs']), self.payload['evidence_refs'])
        outbox = self.outbox(self.ident)
        self.assertEqual(json.loads(outbox['payload_json']), dict(operation_id=self.ident, state='completed',
            summary=self.payload['summary'], evidence_refs=self.payload['evidence_refs']))
        self.assertEqual([call for call in self.hapi.post.call_args_list if call.args[0].endswith('/messages')],
            [mock.call('/api/sessions/owner-session/messages', {'text': outbox['payload_json'], 'localId': outbox['local_id']})])
        self.assertEqual((len(self.snapshot()[1]), self.idle_events()), (1, []))
        self.assertEqual([journal.operation(self.path, f'worker-{key}') for key in ('a', 'b')], before_old)

    def test_codex_result_before_token_count_and_turn_duration_is_recovered(self):
        text = self.marker(self.payload)
        self.messages = self.codex_result_page(text)
        self.assertEqual(hapi.observe_worker_result(self.hapi, self.op), (True, text))

        self.tick()
        result = journal.operation(self.path, self.ident)
        self.assertEqual((result['state'], result['outcome']), ('completed', 'result_received'))
        outbox = self.outbox(self.ident)
        self.assertEqual(json.loads(outbox['payload_json']), dict(operation_id=self.ident, state='completed',
            summary=self.payload['summary'], evidence_refs=self.payload['evidence_refs']))
        self.assertEqual((len(self.snapshot()[1]), self.idle_events()), (1, []))
        self.assertEqual([call for call in self.hapi.post.call_args_list if call.args[0].endswith('/messages')],
            [mock.call('/api/sessions/owner-session/messages', {'text': outbox['payload_json'], 'localId': outbox['local_id']})])

    def test_codex_telemetry_preserves_latest_reply_and_envelope_guards(self):
        result, usage, _, duration = self.codex_result_page(self.marker(self.payload))
        for last in (
                self.reply(422, 'later invalid reply', codex=True), self.reply(422, '', codex=True),
                {'seq': 422, 'content': {'role': 'agent', 'content': {
                    'type': 'codex', 'data': {'type': 'unknown_telemetry'}}}},
                *({'seq': 422, 'content': {'role': 'agent', 'content': {'type': kind}}}
                  for kind in ('token_count', 'turn_duration')),
                dict(usage, seq=422, role='user'), dict(usage, seq=422, sessionId='foreign'),
                dict(usage, seq=420)):
            with self.subTest(last=last):
                self.assert_ignored(result, usage, last, duration)

    def test_strict_marker_contract_remains_latest_page_only(self):
        original = self.hapi.get.side_effect
        def paged(endpoint):
            result = original(endpoint)  # The existing mock rejects any pagination query.
            if endpoint.endswith('/messages'):
                result['page'] = {'hasMore': True, 'nextBeforeAt': 1700000000000,
                                  'nextBeforeSeq': min(item['seq'] for item in self.messages)}
            return result
        self.hapi.get.side_effect = paged
        self.messages = self.codex_result_page('unfinished latest reply')
        self.tick()
        self.assertEqual(journal.operation(self.path, self.ident)['state'], 'delivering')
        self.hapi.post.assert_not_called()
        self.messages = self.codex_result_page(self.marker(self.payload))
        self.hapi.post.return_value = {'ok': True}
        self.tick()
        self.assertEqual(journal.operation(self.path, self.ident)['state'], 'completed')
        self.assertEqual(self.outbox(self.ident)['state'], 'queued')

    def test_idle_without_result_alert_is_signed_once_before_and_after_timeout(self):
        posts = self.signed_alert_sink()
        self.frames(self.reply(2, 'bare result'))
        before = self.snapshot()[:2]
        with mock.patch.object(owner.time, 'time', return_value=self.op['updated_at'] + 1):
            self.tick()
            self.tick()
        self.assertEqual(len(self.idle_events()), 1)
        events = self.liveness_events()
        self.assertEqual(len(events), 1)
        event = events[0]
        payload = json.loads(event['payload_json'])
        self.assertEqual((event['task_ref'], event['owner_epoch'], payload['status'], payload['reason']),
                         (TASK, 1, 'needs-human', 'worker_result_unresolved'))
        self.assertEqual(payload['worker'], {'operation_id': self.ident, 'state': 'delivering',
                                             'trigger': 'idle_without_result'})
        self.assertEqual(event['event_id'], owner._liveness_key(TASK, 1, 'worker_result_unresolved', self.ident))
        self.assertEqual(len(posts), 1)
        self.assertTrue(message.verify(posts[0]['body'])['valid'])
        self.assertEqual(message.verify(posts[0]['body'])['op'], event['event_id'])
        self.assertIn(self.ident, posts[0]['body'])
        self.assertIn('idle_without_result', posts[0]['body'])

        # New connections and both predicates true must not yield a new alert.
        with mock.patch.object(owner.time, 'time', return_value=self.op['updated_at'] + 1800):
            self.tick()
            self.tick()
        self.assertEqual((self.liveness_events(), len(posts)), (events, 1))
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual([tuple(row) for row in conn.execute('SELECT op,comment_id FROM messages_out')],
                             [(event['event_id'], '123')])
        self.assertEqual(self.snapshot()[:2], before)
        self.hapi.post.assert_not_called()

    def test_strict_result_delivering_timeout_uses_existing_threshold(self):
        posts = self.signed_alert_sink()
        self.messages = []  # The dispatch has not begun; only a queue receipt exists.
        self.hapi.post.return_value = {'queuedLocalIds': [self.op['local_id']]}
        before = self.snapshot()[:2]
        for age in (1799, 1800, 1801):
            with mock.patch.object(owner.time, 'time', return_value=self.op['updated_at'] + age):
                self.tick()
            self.assertEqual(len(posts), int(age >= 1800))
        event, = self.liveness_events()
        self.assertEqual(json.loads(event['payload_json'])['worker'],
                         {'operation_id': self.ident, 'state': 'delivering', 'trigger': 'delivering_timeout'})
        self.assertEqual(self.idle_events(), [])
        self.assertEqual(self.snapshot()[:2], before)
        self.assertTrue(all(call.args[0].endswith('queued-state') for call in self.hapi.post.call_args_list))

    def test_healthy_thinking_and_stale_idle_do_not_trigger_age_alert(self):
        posts = self.signed_alert_sink()
        self.frames(self.reply(2, 'in progress'))
        self.session['thinking'] = True
        with mock.patch.object(owner.time, 'time', return_value=self.op['updated_at'] + 18000):
            self.tick()
            self.tick()
        self.assertEqual((self.idle_events(), self.liveness_events(), posts), ([], [], []))
        self.hapi.post.assert_not_called()

    def test_strict_result_timeout_includes_intent_and_respects_configured_threshold(self):
        # A delivery intent also bypasses the generic timeout reconciler.
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_events SET kind='worker_result_notice_intent' WHERE kind='worker_result_notice'")
        posts = self.signed_alert_sink()
        before = self.snapshot()[:2]
        with mock.patch.dict(os.environ, COCODB_DELIVERING_TIMEOUT_SECONDS='30'):
            for age in (29, 30):
                with mock.patch.object(owner.time, 'time', return_value=self.op['updated_at'] + age):
                    owner.sweep_liveness(self.path)  # Local journal evidence, even without HAPI.
                self.assertEqual(len(self.liveness_events()), int(age == 30))
        self.assertEqual(len(posts), 1)
        self.assertEqual(json.loads(self.liveness_events()[0]['payload_json'])['worker']['trigger'], 'telemetry_unknown')
        self.assertEqual(self.snapshot()[:2], before)
        self.hapi.get.assert_not_called()
        self.hapi.post.assert_not_called()

    def test_strict_result_liveness_uses_current_secondary_caller_identity(self):
        # Primary and secondary slots have independent epoch counters. The
        # alert must not use the primary's operations as the secondary's evidence.
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO secondary_owner_slots VALUES (?,?,?,NULL,NULL,'ready',1,NULL)",
                         (TASK, 1, 'secondary-session'))
            conn.execute("UPDATE operations SET caller_slot_role='secondary_owner',caller_hapi_session_id=? "
                         "WHERE operation_id=?", ('secondary-session', self.ident))
        posts = self.signed_alert_sink()
        with mock.patch.object(owner.time, 'time', return_value=self.op['updated_at'] + 1800):
            owner.sweep_liveness(self.path)
        self.assertEqual((len(posts), len(self.liveness_events())), (1, 1))
        event = self.liveness_events()[0]
        self.assertEqual(event['owner_epoch'], 1)
        self.assertEqual(json.loads(event['payload_json'])['unknown_external']['job'], 'unknown')

    def test_strict_result_liveness_respects_current_epoch_hold_and_terminal_fences(self):
        posts = self.signed_alert_sink()
        self.frames(self.reply(2, 'bare result'))
        daemon._sweep_worker_results(self.path, self.hapi)
        self.assertEqual(len(self.idle_events()), 1)
        # Both predicates are true. Even with a historical idle audit, no new
        # alert is eligible for a held, stale, terminal or non-strict operation.
        with mock.patch.object(owner.time, 'time', return_value=self.op['updated_at'] + 1800):
            for change, restore in (
                ("INSERT INTO holds VALUES ('org/repo#1','owner',1,1,1,'park')", "DELETE FROM holds WHERE work_item_id='owner'"),
                ("INSERT INTO holds VALUES ('org/repo#1','issue:2',1,1,1,'park')", "DELETE FROM holds WHERE work_item_id='issue:2'"),
                *((f"UPDATE owner_slots SET status='{status}'", "UPDATE owner_slots SET status='ready'")
                  for status in ('held', 'stopped', 'replacing')),
                ('UPDATE owner_slots SET owner_epoch=2', 'UPDATE owner_slots SET owner_epoch=1'),
                ("UPDATE owner_slots SET current_hapi_session_id='other'", "UPDATE owner_slots SET current_hapi_session_id='owner-session'"),
                ("INSERT INTO owner_epochs VALUES ('org/repo#1','owner',2)", "DELETE FROM owner_epochs WHERE work_item_id='owner'"),
                ("UPDATE owner_epochs SET owner_epoch=1 WHERE work_item_id='issue:2'", "UPDATE owner_epochs SET owner_epoch=0 WHERE work_item_id='issue:2'"),
                ("INSERT INTO task_lifecycle(task_ref,terminal_state) VALUES ('org/repo#1','closed')", 'DELETE FROM task_lifecycle'),
                *((f"UPDATE operations SET state='{state}' WHERE work_item_id='issue:2'",
                   "UPDATE operations SET state='delivering' WHERE work_item_id='issue:2'") for state in journal.TERMINAL_STATES),
            ):
                with self.subTest(change=change):
                    with journal.transaction(self.path) as conn:
                        conn.execute(change)
                    before = self.snapshot()[:2]
                    owner.sweep_liveness(self.path)
                    self.assertEqual((self.liveness_events(), posts), ([], []))
                    self.assertEqual(self.snapshot()[:2], before)
                    with journal.transaction(self.path) as conn:
                        conn.execute(restore)
            owner.sweep_liveness(self.path)
        self.assertEqual((len(self.liveness_events()), len(posts)), (1, 1))
        self.hapi.post.assert_not_called()

    def test_strict_result_recovered_before_liveness_is_not_alerted(self):
        posts = self.signed_alert_sink()
        self.frames(self.reply(2, 'bare result'))
        daemon._sweep_worker_results(self.path, self.hapi)  # Idle audit, not yet a liveness alert.
        self.assertEqual(len(self.idle_events()), 1)
        self.messages = self.codex_result_page(self.marker(self.payload))
        with mock.patch.object(owner.time, 'time', return_value=self.op['updated_at'] + 1800):
            self.tick()  # Formal receipt wins before liveness examines the current journal.
        self.assertEqual((journal.operation(self.path, self.ident)['state'], len(self.snapshot()[1])), ('completed', 1))
        self.assertEqual((self.liveness_events(), posts), ([], []))

    def test_strict_result_replays_ambiguous_signed_alert_after_formal_result(self):
        posts = self.signed_alert_sink(lost_response=True)
        self.frames(self.reply(2, 'bare result'))
        with mock.patch.object(owner.time, 'time', return_value=self.op['updated_at'] + 1800):
            self.tick()  # Both predicates; the simulated server accepted the comment but the reply was lost.
        events = self.liveness_events()
        self.assertEqual((len(self.idle_events()), len(events), len(posts)), (1, 1, 1))
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual([tuple(row) for row in conn.execute('SELECT op,comment_id FROM messages_out')],
                             [(events[0]['event_id'], None)])

        self.messages = self.codex_result_page(self.marker(self.payload))
        self.tick()
        self.tick()  # Fresh journal connections; recover the pending signed receipt, not another POST.
        self.assertEqual((journal.operation(self.path, self.ident)['state'], len(self.snapshot()[1])), ('completed', 1))
        self.assertEqual((self.liveness_events(), len(posts)), (events, 1))
        self.assertTrue(message.verify(posts[0]['body'])['valid'])
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual([tuple(row) for row in conn.execute('SELECT op,comment_id FROM messages_out')],
                             [(events[0]['event_id'], '123')])

    def test_redeliver_reuses_dispatched_prompt_and_notice(self):
        self.hapi.post.side_effect = lambda endpoint, body: {} if endpoint.endswith('/queued-state') else {'ok': True}
        hapi.reconcile(self.path, self.ident, self.hapi)
        text, notice, _ = self.prompt['text'].rsplit('\n', 2)
        def retry(text):
            self.hapi.post.reset_mock()
            return self.request({'operation_id': self.ident, 'redeliver_prompt': text},
                                auth=self.owner_auth, action='worker.redeliver')
        for source in ('undecorated', 'decorated', 'raw broker prompt'):
            with self.subTest(source=source):
                self.assertEqual(retry('bounded task' if source == 'raw broker prompt' else text)['status'], 'alert')
                sent, = [call.args[1] for call in self.hapi.post.call_args_list if call.args[0] == self.endpoint + '/messages']
                text = sent['text']
                self.assertEqual(sent, self.prompt)
        before = self.snapshot()
        for text in ('different\n' + notice, 'x' * 2501 + '\n' + notice,
                     self.prompt['text'].replace(self.ident, 'worker-a'), self.prompt['text'] + notice + '\n'):
            with self.subTest(source=text[:40]):
                self.assertEqual(retry(text).get('error_code'), 'invalid_prompt')
                self.hapi.post.assert_not_called()
                self.assertEqual(self.snapshot(), before)

    def test_missing_wrong_duplicate_quoted_and_bare_markers(self):
        marker = self.marker(self.payload)
        for text in ('', 'done', json.dumps(self.payload), self.marker(dict(self.payload, operation_id='worker-a')),
                     marker + '\n' + marker, '> ' + marker, '    ' + marker, '`' + marker + '`',
                     '```json\n' + marker + '\n```', '~~~\n' + marker + '\n~~~',
                     marker + ' trailing', 'prefix ' + marker, marker.replace('"summary":', '"summary":"x", "summary":')):
            with self.subTest(text=text):
                self.assert_ignored(self.reply(2, text))
        self.assert_ignored()  # A ready frame alone is not a result.
        self.frames(self.reply(2, marker))
        self.tick()
        self.assertEqual((journal.operation(self.path, self.ident)['state'], len(self.idle_events())), ('completed', 0))

    def test_no_fallback_to_earlier_valid_reply(self):
        early = self.reply(2, self.marker(self.payload))
        for last in (self.reply(3, 'later invalid reply'), self.reply(3, ''),
                     {'seq': 3, 'role': 'agent', 'content': {'text': 'unsupported bare text'}},
                     {'seq': 3, 'role': 'agent', 'content': {'type': 'unknown-reply', 'text': 'not proven'}},
                     {'seq': 3, 'role': 'user', 'content': {'type': 'text', 'text': 'another turn'}}):
            with self.subTest(last=last):
                self.assert_ignored(early, last)

    def test_non_agent_output_never_supplies_result(self):
        marker = self.marker(self.payload)
        tool = self.reply(2, marker)
        tool['content']['content']['data']['message']['content'][0]['type'] = 'tool_result'
        for frame in (self.reply(2, marker, role='user'), self.reply(2, marker, role='tool'), tool,
                      {'seq': 2, 'content': self.reply(2, marker)['content']['content']},
                      {'seq': 2, 'role': 'agent', 'content': marker},
                      {'seq': 2, 'role': 'agent', 'content': {'type': 'result', 'result': marker}},
                      *({'seq': 2, 'role': 'agent', 'content': {'type': kind, 'data': {'type': 'message', 'message': marker}}}
                        for kind in ('event', 'output')),
                      dict(self.reply(2, marker), role='user'), dict(self.reply(2, marker), sessionId='foreign')):
            with self.subTest(frame=frame):
                self.assert_ignored(frame)

    def test_payload_checks_are_the_existing_worker_result_checks(self):
        for field, values in (
                ('operation_id', ('', None, 1)), ('outcome', ('failed', None, [])),
                ('summary', (' ', None, 1, '\ud800', 'x' * (daemon.MAX_WORKER_RESULT_SUMMARY_BYTES + 1))),
                ('evidence_refs', ('ref', [1], [{}], ['\ud800'], ['x'] * (daemon.MAX_WORKER_RESULT_EVIDENCE_REFS + 1),
                                   ['x' * (daemon.MAX_WORKER_RESULT_EVIDENCE_REF_BYTES + 1)]))):
            for value in values:
                with self.subTest(field=field, value=str(value)[:30]):
                    self.assert_ignored(self.reply(2, self.marker(dict(self.payload, **{field: value}))))
        for key in ('operation_id', 'outcome', 'summary'):
            self.assert_ignored(self.reply(2, self.marker({k: v for k, v in self.payload.items() if k != key})))
        self.assert_ignored(self.reply(2, self.marker(dict(self.payload, nonce='extra'))))

    def test_binding_and_legacy_isolation(self):
        marker = self.reply(2, self.marker(self.payload))
        self.session['id'] = 'wrong-session'
        self.hapi.get.reset_mock()
        self.assert_ignored(marker)
        self.assertEqual(self.idle_events(), [])
        self.assertTrue(all(call.args == (self.endpoint,) for call in self.hapi.get.call_args_list))
        self.session['id'] = self.sid
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE bindings SET work_item_id='wrong-item' WHERE session_id=?", (self.sid,))
        self.hapi.get.reset_mock()
        self.assert_ignored(marker)
        self.assertEqual(self.idle_events(), [])
        self.hapi.get.assert_not_called()
        journal.update_operation(self.path, self.ident, 'running')
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE operations SET slot_id=? WHERE operation_id=?', (hapi.slot_id(TASK, 'worker-a'), 'worker-a'))
        journal.update_operation(self.path, 'worker-a')
        self.assertEqual(self.dispatch('worker-a')['operation_id'], 'worker-a')
        self.hapi.post.assert_not_called()  # Attaching a live legacy operation does not enroll it.
        self.tick()
        self.hapi.get.assert_not_called()
        self.assertEqual(journal.operation(self.path, 'worker-a')['state'], 'delivering')

    def test_busy_resumed_and_changed_operation_are_not_finalized(self):
        self.frames(self.reply(2, self.marker(self.payload)))
        get = self.hapi.get.side_effect
        for phase in ('busy', 'resumed', 'changed'):
            with self.subTest(phase=phase):
                self.session['thinking'] = phase == 'busy'
                def raced(endpoint):
                    if endpoint.endswith('/messages') and phase == 'resumed':
                        self.session['thinking'] = True
                    if endpoint.endswith('/messages') and phase == 'changed':
                        journal.update_operation(self.path, self.ident, 'running')
                    return get(endpoint)
                self.hapi.get.side_effect = raced
                self.tick()
                self.assertEqual((journal.operation(self.path, self.ident)['state'], self.snapshot()[1], self.idle_events()),
                                 ('running' if phase == 'changed' else 'delivering', [], []))
                self.hapi.post.assert_not_called()

    def test_existing_exit_and_timeout_paths_cannot_complete_new_delivering_bare_text(self):
        self.frames(self.reply(2, 'bare result'))
        before = journal.operation(self.path, self.ident)
        self.assertEqual(hapi.finalize_worker_exit(self.path, self.ident,
            {'completed': True, 'assistant_text': 'bare result'}, {'active': False}), before)
        with journal.transaction(self.path) as conn:
            self.assertIsNotNone(conn.execute('SELECT 1 FROM bindings WHERE session_id=?', (self.sid,)).fetchone())
            conn.execute("UPDATE operations SET updated_at=? WHERE operation_id!=?", (before['updated_at'] + 100, self.ident))
        for sid in (self.sid, None):
            with journal.transaction(self.path) as conn:
                conn.execute('UPDATE operations SET hapi_session_id=? WHERE operation_id=?', (sid, self.ident))
            with mock.patch.object(hapi, '_delivery_held', wraps=hapi._delivery_held) as held:
                receipt = hapi.reconcile_delivering(self.path, self.hapi, now=before['updated_at'] + 10,
                    timeout_seconds=1, zombie_idle_seconds=1, stale_ready_seconds=10 ** 12)
                held.assert_called_once()
            self.assertEqual((receipt['converged'], receipt['skipped_held'], receipt['pending_confirmation']), ([], [], []))
            self.assertEqual([(r['operation_id'], r['error_code']) for r in receipt['skipped_error']],
                             [] if sid else [(self.ident, 'no_session')])
            self.assertEqual(receipt['alerts']['no_session']['operation_ids'], [] if sid else [self.ident])
            self.assertEqual(journal.operation(self.path, self.ident), dict(before, hapi_session_id=sid))
        self.assertEqual(self.snapshot()[1], [])
        self.hapi.get.assert_not_called()

    def test_intent_requires_delivery_evidence_then_idle_without_ready_can_finish(self):
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_events SET kind='worker_result_notice_intent' WHERE kind='worker_result_notice'")
        self.messages = [self.reply(2, self.marker(self.payload))]  # Not correlated to the intent's localId.
        self.tick()
        self.hapi.post.assert_not_called()
        self.assertEqual(journal.operation(self.path, self.ident)['state'], 'delivering')
        self.hapi.post.return_value = {'queuedLocalIds': [self.op['local_id']]}
        hapi.reconcile(self.path, self.ident, self.hapi)
        hapi.bind_native(self.path, self.ident, 'native-worker')
        self.hapi.post.reset_mock()
        self.hapi.post.return_value = {'ok': True}
        self.tick()
        self.assertEqual(journal.operation(self.path, self.ident)['state'], 'completed')
        self.hapi.post.assert_called_once()

    def test_concurrent_idle_observations_finish_and_flush_once(self):
        self.frames(self.reply(2, self.marker(self.payload)))
        get, barrier = self.hapi.get.side_effect, threading.Barrier(2, timeout=5)
        def simultaneous(endpoint):
            if endpoint.endswith('/messages'):
                barrier.wait()
            return get(endpoint)

        self.hapi.get.side_effect = simultaneous
        with mock.patch.object(journal, '_finish_operation', wraps=journal._finish_operation) as finish, \
                mock.patch.object(owner, 'flush_worker', wraps=owner.flush_worker) as flush, \
                ThreadPoolExecutor(max_workers=2) as threads:
            futures = [threads.submit(daemon._sweep_worker_results, self.path, self.hapi) for _ in range(2)]
            for future in futures:
                future.result(timeout=10)
            finish.assert_called_once()
            flush.assert_called_once()
        self.assertEqual((journal.operation(self.path, self.ident)['state'], len(self.snapshot()[1])), ('completed', 1))
        self.hapi.post.assert_called_once()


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
