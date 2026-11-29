"""Ready-input recovery against the pre-stop p10a stall journal shape."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, redirect_stdout
import hashlib
import io
import json
import os
import threading
import time
import unittest
from unittest import mock

from bridge import bridge_daemon, hapi, journal, owner, owner_hook, quota
from test_owner_e3 import brief_request, start_input
import test_p10_f3_quota as fixtures


class RecordingHapi(fixtures.FakeHapi):
    def __init__(self):
        super().__init__()
        self.input_posts = []
        self.before_message = lambda _path, _body: None

    def post(self, path, body, **kwargs):
        if path.endswith('/messages'):
            # Count requests, not deduplicated server messages.
            self.input_posts.append((path, body['localId']))
            self.before_message(path, body)
        if path.endswith('/queued-state'):
            messages = self.sessions[path.split('/')[3]]['messages']
            return {'invokedLocalMessages': [{'localId': row['localId']} for row in messages
                                             if row['localId'] in body['localIds']]}
        return super().post(path, body, **kwargs)


class ReadyInputRecoveryTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp

    @staticmethod
    def ref(number):
        return f'HTMLMediaElement/cocoDB#{number}'

    def ready_slot(self, number, epoch, started_at, ready_at, role='owner'):
        ref = self.ref(number)
        suffix = f'{number}-e{epoch}-{role}'
        sid, native, op = 'hapi-'+suffix, 'native-'+suffix, 'operation-'+suffix
        runtime = 'claude' if role == 'owner' else 'agy'
        with journal.transaction(self.path) as conn:
            conn.execute(f'INSERT INTO {journal.slot_table(role)} VALUES (?,?,?,?,?,?,?,?)',
                         (ref, epoch, sid, native, op, 'ready', ready_at, None))
            conn.execute('''INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,
                native_session_id,operation_id,started_at,role,credential_hash,environment_probe_passed,
                slot_role,runtime) VALUES (?,?,?,?,?,?,?,?,1,?,?)''',
                (ref, epoch, sid, native, op, started_at, role, 'fixture-hash', role, runtime))
            conn.execute('INSERT INTO owner_epochs VALUES (?,?,?)', (ref, role, epoch))
            conn.execute('''INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,
                attempt_no,state,request_fingerprint,machine_id,hapi_session_id,native_session_id,
                local_id,created_at,updated_at,owner_epoch,kind) VALUES (?,?,?,?,1,'running',?,?,?,?,?,?,?,?,'owner')''',
                (op, 'owner:'+suffix, ref, role, 'fixture-fingerprint', 'machine-fixture',
                 sid, native, 'bootstrap-'+suffix, started_at, ready_at, epoch))
        self.client.sessions[sid] = {'active': True, 'metadata': {'flavor': runtime},
                                     'thinking': False, 'messages': []}
        return op

    def input_row(self, number, identity, epoch, received_at, *, role='owner', local_id=None,
                  state='accepted', operation_id=None):
        ref = self.ref(number)
        request = start_input(task_ref=ref, ticket_id=f'ticket-{identity}', assignment_id=f'assign-{identity}',
                              input_id=f'input-{identity}', source_event_id=f'origin-{identity}',
                              source='control', text=f'input {identity}', machine_id='machine-fixture',
                              owner_mode='single_opus' if role == 'owner' else 'dual_opus_neon',
                              role=role, slot_role=role, runtime='claude' if role == 'owner' else 'agy',
                              tier='opus' if role == 'owner' else 'neon')
        payload_sha = hashlib.sha256(request['text'].encode()).hexdigest()
        local_id = local_id or f'cocodb-owner-input-{identity}'
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO owner_assignments(ticket_id,assignment_id,task_ref,owner_epoch,state,slot_role)
                VALUES (?,?,?,?,'authorized',?)''', (request['ticket_id'], request['assignment_id'], ref, epoch, role))
            conn.execute('''INSERT INTO owner_inputs(id,task_ref,owner_epoch,ticket_id,assignment_id,input_id,
                source,source_event_id,payload_sha256,text,local_id,state,received_at,slot_role)
                VALUES (?,?,?,?,?,?,'control',?,?,?,?,?,?,?)''',
                (identity, ref, epoch, request['ticket_id'], request['assignment_id'], request['input_id'],
                 request['source_event_id'], payload_sha, request['text'], local_id, state, received_at, role))
            conn.execute('INSERT OR IGNORE INTO owner_modes(task_ref,owner_mode,start_json) VALUES (?,?,?)',
                         (ref, request['owner_mode'], json.dumps(request)))
            if operation_id:
                conn.execute('''INSERT INTO owner_admission_intents(task_ref,slot_role,ticket_id,assignment_id,
                    input_id,request_sha256,start_json,mode,pool,state,operation_id,queued_at,claim_version,updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?,'reserved',?,?,4,?)''',
                    (ref, role, request['ticket_id'], request['assignment_id'], request['input_id'], payload_sha,
                     json.dumps(request), request['owner_mode'], request['runtime'], operation_id,
                     1795535666.09, received_at))
        return request

    def snapshot(self):
        self.client = RecordingHapi()
        # Pre-stop p10a-20261124-e0b2026, 2026-11-24T19:57:27Z:
        # retain the row IDs, epochs, ready/accepted state and ordering/times;
        # replace session/assignment IDs, credentials and business text.
        for number, identity, started, received, ready in (
                (67, 69, 1795543863.1004016, 1795543863.1005702, 1795543864.706796),
                (66, 70, 1795543868.4398973, 1795543868.4400532, 1795543870.242976)):
            op = self.ready_slot(number, 1, started, ready)
            self.input_row(number, identity, 1, received, operation_id=op)

    def inputs(self, number=None):
        with journal.connect(self.path) as conn:
            if number is None:
                return [dict(row) for row in conn.execute('SELECT * FROM owner_inputs ORDER BY id')]
            return [dict(row) for row in conn.execute('SELECT * FROM owner_inputs WHERE task_ref=? ORDER BY id',
                                                       (self.ref(number),))]

    def brief_fixture(self, number=101, epoch=1):
        if not isinstance(self.client, RecordingHapi):
            self.client = RecordingHapi()
        now = time.time() - 10
        self.ready_slot(number, epoch, now, now+1)
        self.input_row(number, number, epoch, now+0.5, state='invoked')
        ref, session, native = self.ref(number), f'hapi-{number}-e{epoch}-owner', f'native-{number}-e{epoch}-owner'
        credential = 'fixture-brief-hook'
        journal.bind(self.path, native, ref, 'owner', 'managed', epoch)
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_instances SET credential_hash=? WHERE task_ref=?',
                         (hashlib.sha256(credential.encode()).hexdigest(), ref))
        return (brief_request(ref, f'ticket-{number}', f'assign-{number}', epoch),
                dict(COCODB_OWNER_TASK_REF=ref, COCODB_OWNER_EPOCH=str(epoch), HAPI_SESSION_ID=session,
                     COCODB_OWNER_CREDENTIAL=credential), native)

    def brief_row(self, request):
        with journal.connect(self.path) as conn:
            return dict(conn.execute('SELECT * FROM owner_inputs WHERE task_ref=? AND input_id=?',
                (request['task_ref'], request['inputs'][0]['input_id'])).fetchone())

    def native_brief(self, auth, native, row):
        with mock.patch.dict(os.environ, auth):
            return owner_hook.decide(dict(hook_event_name='UserPromptSubmit', session_id=native,
                prompt='cocodb-owner-input:' + row['local_id'] + '\n' + row['text']))

    def test_native_ordinary_input_cannot_consume_a_previous_epoch(self):
        _, auth, native = self.brief_fixture(epoch=2)
        self.input_row(101, 102, 1, time.time()-20, state='queued')
        self.input_row(101, 103, 2, time.time()-1, state='queued')
        rows = {row['id']: row for row in self.inputs(101)}
        stale, current = rows[102], rows[103]
        denied = self.native_brief(auth, native, stale)
        self.assertEqual(denied['decision'], 'block')
        self.assertIn('held input', denied['reason'])
        self.assertIsNone(self.native_brief(auth, native, current))
        after = {row['id']: row for row in self.inputs(101)}
        self.assertEqual(after[102], stale)
        self.assertEqual(after[103]['state'], 'invoked')
        self.assertIsNotNone(after[103]['invoked_at'])

        # The stale-brief lookup is deliberately separate from ordinary
        # admission: a recognized old brief must not become a held copy.
        self.input_row(101, 105, 1, time.time()-20, state='unknown')
        key = 'assignment:ticket-105:e1'
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_inputs SET input_id=?, source_event_id=? WHERE id=105', (key, key))
        before = self.inputs(101)
        stale_brief = next(row for row in before if row['id'] == 105)
        self.assertIn('assignment brief fence mismatch', self.native_brief(auth, native, stale_brief)['reason'])
        self.assertEqual(self.inputs(101), before)

    def test_blocked_brief_is_terminal_at_the_json_hook_without_a_held_copy(self):
        request, auth, native = self.brief_fixture()
        receipt, = owner.deliver(self.path, request, self.client)['receipts']
        self.assertEqual(receipt['state'], 'queued')
        journal.set_hold(self.path, request['task_ref'], 'owner', True, 1, 'brief-park')
        row = self.brief_row(request)
        payload = dict(hook_event_name='UserPromptSubmit', session_id=native,
                       prompt='cocodb-owner-input:' + row['local_id'] + '\n' + row['text'])
        before = self.inputs(101)
        with mock.patch.dict(os.environ, auth), mock.patch('sys.stdin', io.StringIO(json.dumps(payload))), \
                redirect_stdout(io.StringIO()) as output, \
                mock.patch.object(owner, 'accept_worker_prompt', wraps=owner.accept_worker_prompt) as fallback:
            self.assertEqual(owner_hook.main(), 0)
            fallback.assert_not_called()
        denied = json.loads(output.getvalue())
        self.assertEqual(denied['decision'], 'block')
        self.assertIn('assignment brief blocked: owner_held', denied['reason'])
        self.assertEqual(self.inputs(101), before)
        journal.set_hold(self.path, request['task_ref'], 'owner', False, 2, 'brief-continue')
        self.assertIsNone(self.native_brief(auth, native, row))
        self.assertIn('already invoked', self.native_brief(auth, native, row)['reason'])
        self.assertEqual(len(self.inputs(101)), len(before))
        self.assertEqual(len(self.client.input_posts), 1)

    def test_daemon_tick_redelivers_both_snapshot_rows_once(self):
        self.snapshot()
        for _ in range(3):
            bridge_daemon._owner_maintenance_tick(self.path, self.client)
        self.assertCountEqual(self.client.input_posts, [
            ('/api/sessions/hapi-67-e1-owner/messages', 'cocodb-owner-input-69'),
            ('/api/sessions/hapi-66-e1-owner/messages', 'cocodb-owner-input-70')])
        self.assertEqual([row['state'] for row in self.inputs()], ['invoked', 'invoked'])
        self.assertTrue(all(row['invoked_at'] is not None for row in self.inputs()))

    def test_concurrent_ticks_and_inspect_cannot_duplicate_inflight_input(self):
        self.snapshot()
        entered, release = threading.Event(), threading.Event()

        def wait_for_other_tick(_path, body):
            if body['localId'] == 'cocodb-owner-input-69' and not entered.is_set():
                entered.set()
                if not release.wait(5):
                    raise TimeoutError('test did not release first POST')

        self.client.before_message = wait_for_other_tick
        with ThreadPoolExecutor(max_workers=2) as threads:
            first = threads.submit(owner.sweep_ready_inputs, self.path, self.client)
            try:
                self.assertTrue(entered.wait(5))
                self.assertEqual(self.inputs(67)[0]['state'], 'unknown')
                threads.submit(owner.sweep_ready_inputs, self.path, self.client).result(timeout=5)
                owner.reconcile_inputs(self.path, self.ref(67), self.client)
                self.assertEqual(self.client.input_posts.count(
                    ('/api/sessions/hapi-67-e1-owner/messages', 'cocodb-owner-input-69')), 1)
            finally:
                release.set()
            first.result(timeout=5)
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(len(self.client.input_posts), 2)
        self.assertEqual([row['state'] for row in self.inputs()], ['invoked', 'invoked'])

    def test_concurrent_brief_ensure_and_recovery_share_the_claim_and_local_id(self):
        request, _, _ = self.brief_fixture()
        entered, release = threading.Event(), threading.Event()
        def wait_for_other_ensure(_path, _body):
            entered.set()
            if not release.wait(5):
                raise TimeoutError('brief POST not released')
        self.client.before_message = wait_for_other_ensure
        with ThreadPoolExecutor(max_workers=2) as threads:
            first = threads.submit(owner.deliver, self.path, request, self.client)
            try:
                self.assertTrue(entered.wait(5))
                row = self.brief_row(request)
                self.assertEqual(row['state'], 'unknown')
                second = threads.submit(owner.deliver, self.path, request, self.client).result(timeout=5)
                self.assertEqual(second['receipts'], [owner._brief_receipt(row)])
                owner.sweep_ready_inputs(self.path, self.client)
                owner.reconcile_inputs(self.path, request['task_ref'], self.client)
                self.assertEqual(len(self.client.input_posts), 1)
            finally:
                release.set()
            receipt, = first.result(timeout=5)['receipts']
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual((receipt['local_id'], self.brief_row(request)['invoked_at']), (row['local_id'], None))
        self.assertEqual(len(self.client.input_posts), 1)

    def test_ambiguous_post_is_never_reposted_and_hook_invocation_is_not_downgraded(self):
        self.snapshot()

        def outcome(_path, body):
            if body['localId'] == 'cocodb-owner-input-69':
                raise hapi.HapiError('connection lost', unknown=True)
            # The native hook may commit invocation before the POST returns.
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE owner_inputs SET state='invoked',invoked_at=1234 WHERE local_id=?",
                             (body['localId'],))

        self.client.before_message = outcome
        for _ in range(3):
            owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(len(self.client.input_posts), 2)
        first, second = self.inputs()
        self.assertEqual((first['state'], first['invoked_at']), ('unknown', None))
        self.assertEqual((second['state'], second['invoked_at']), ('invoked', 1234))

    def test_brief_lost_ack_restart_and_native_hook_are_not_another_post_or_invocation(self):
        request, auth, native = self.brief_fixture()
        def accepted_but_ack_lost(path, body):
            # The fake transport accepted the message, but the native hook has
            # not run. Its queued-state already reports "invoked" in this seam.
            self.client.sessions[path.split('/')[3]]['messages'].append({'localId': body['localId']})
            raise hapi.HapiError('lost ACK', unknown=True)
        self.client.before_message = accepted_but_ack_lost
        receipt, = owner.deliver(self.path, request, self.client)['receipts']
        self.assertEqual((receipt['state'], receipt['invoked_at']), ('unknown', None))
        # A new ensure/reconciler (fresh journal connections) only reads the
        # original local ID; HAPI history must not claim native admission.
        for _ in range(2):
            owner.sweep_ready_inputs(self.path, self.client)
            owner.reconcile_inputs(self.path, request['task_ref'], self.client)
            readback, = owner.deliver(self.path, request, self.client)['receipts']
            self.assertEqual((readback['local_id'], readback['invoked_at']), (receipt['local_id'], None))
        row = self.brief_row(request)
        self.assertIsNone(self.native_brief(auth, native, row))
        self.assertIn('already invoked', self.native_brief(auth, native, row)['reason'])
        # The normal ticket-scoped inspect is also a durable readback path;
        # it must show this invocation without submitting another ensure.
        poll = owner.inspect(self.path, dict(task_ref=request['task_ref'], ticket_id=request['ticket_id']), self.client)
        self.assertEqual(poll['status'], 'current')
        invoked, = [delivery for delivery in poll['deliveries'] if delivery['input_id'] == row['input_id']]
        self.assertEqual(invoked['state'], 'invoked')
        self.assertIsNotNone(invoked['invoked_at'])
        self.assertEqual(invoked['local_id'], receipt['local_id'])
        self.assertEqual(owner.deliver(self.path, request, self.client)['receipts'], [invoked])
        self.assertEqual(len(self.client.input_posts), 1)
        with journal.connect(self.path) as conn:
            events = conn.execute("SELECT payload_json FROM owner_events WHERE kind='invoked' AND input_id=?",
                                  (row['input_id'],)).fetchall()
            self.assertEqual([json.loads(event[0])['evidence'] for event in events], ['native_hook'])

    def test_brief_native_hook_before_lost_ack_cannot_be_downgraded(self):
        request, auth, native = self.brief_fixture()
        def native_before_reply(_path, _body):
            row = self.brief_row(request)
            self.assertEqual(row['state'], 'unknown')
            self.assertIsNone(self.native_brief(auth, native, row))
            raise hapi.HapiError('lost ACK after native admission', unknown=True)
        self.client.before_message = native_before_reply
        receipt, = owner.deliver(self.path, request, self.client)['receipts']
        self.assertEqual(receipt['state'], 'invoked')
        self.assertIsNotNone(receipt['invoked_at'])
        self.assertEqual(owner.deliver(self.path, request, self.client)['receipts'], [receipt])
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(len(self.client.input_posts), 1)
        self.assertIn('already invoked', self.native_brief(auth, native, self.brief_row(request))['reason'])

    def test_explicit_brief_send_keeps_original_assignment_fence_after_new_same_epoch_assignment(self):
        request, _, _ = self.brief_fixture()
        # Crash after admission, before any delivery claim.
        with mock.patch.object(owner, '_deliver_one'):
            receipt, = owner.deliver(self.path, request, self.client)['receipts']
        self.assertEqual(receipt['state'], 'accepted')
        new = dict(request, assignment_id='new-same-epoch-assignment')
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_assignments SET state='ended' WHERE assignment_id=?", (request['assignment_id'],))
            owner._assign(conn, new, 1)
            slot = dict(owner._slot(conn, request['task_ref']))
        self.assertEqual(owner.deliver(self.path, new, self.client)['receipts'], [receipt])
        row = self.brief_row(request)
        self.assertEqual(owner._deliver_one(self.path, row, slot, self.client)['state'], 'accepted')
        owner.resume(self.path, request['task_ref'], self.client)
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(self.brief_row(request), row)
        with journal.connect(self.path) as conn:
            events = conn.execute("SELECT payload_json FROM owner_events WHERE kind='delivery_blocked' AND input_id=?",
                                  (row['input_id'],)).fetchall()
        self.assertEqual([json.loads(event[0])['reason'] for event in events], ['assignment_inactive'])

    def test_brief_admission_remains_readable_without_a_transport_and_daemon_recovers_once(self):
        request, _, _ = self.brief_fixture()
        with mock.patch.object(hapi, 'Client', side_effect=ValueError('fixture client unavailable')):
            receipt, = owner.deliver(self.path, request)['receipts']
            self.assertEqual(receipt['state'], 'accepted')
            self.assertEqual(owner.deliver(self.path, request)['receipts'], [receipt])
        self.assertEqual(self.client.input_posts, [])
        for _ in range(3):
            owner.sweep_ready_inputs(self.path, self.client)
        recovered, = owner.deliver(self.path, request, self.client)['receipts']
        self.assertEqual((recovered['local_id'], recovered['state'], recovered['invoked_at']), (receipt['local_id'], 'queued', None))
        self.assertEqual(len(self.client.input_posts), 1)

    def test_brief_fence_after_claim_before_post_and_at_native_hook(self):
        for number, fence in ((101, 'hold'), (103, 'replace')):
            with self.subTest(fence=fence):
                request, auth, native = self.brief_fixture(number)
                ref = request['task_ref']
                # Inject the fence after the claim transaction COMMIT, not
                # before admission or by merely manipulating the POST count.
                original, injected = journal.transaction, False
                @contextmanager
                def transaction(path):
                    nonlocal injected
                    with original(path) as conn:
                        yield conn
                    if not injected:
                        with journal.connect(path) as conn:
                            claimed = conn.execute("SELECT 1 FROM owner_inputs WHERE task_ref=? AND input_id=? AND state='unknown'",
                                                   (ref, request['inputs'][0]['input_id'])).fetchone()
                        if claimed:
                            injected = True
                            if fence == 'hold':
                                journal.set_hold(path, ref, 'owner', True, 1, 'brief-park-after-claim')
                            else:
                                owner.stop(path, dict(task_ref=ref, ticket_id=request['ticket_id'], assignment_id=request['assignment_id'],
                                                      scope='owner', reason='operator_replace'))
                with mock.patch.object(journal, 'transaction', transaction):
                    receipt, = owner.deliver(self.path, request, self.client)['receipts']
                self.assertTrue(injected)
                self.assertEqual((receipt['state'], receipt['invoked_at']), ('unknown', None))
                self.assertNotIn(receipt['local_id'], [local for _, local in self.client.input_posts])
                self.assertEqual(self.native_brief(auth, native, self.brief_row(request))['decision'], 'block')
                if fence == 'hold':
                    journal.set_hold(self.path, ref, 'owner', False, 2, 'brief-continue-after-claim')
                    owner.resume(self.path, ref, self.client)
                    self.assertEqual(owner.deliver(self.path, request, self.client)['receipts'][0]['local_id'], receipt['local_id'])
                else:
                    with self.assertRaisesRegex(ValueError, 'stale_owner_epoch'):
                        owner.deliver(self.path, request, self.client)
                owner.sweep_ready_inputs(self.path, self.client)
                self.assertEqual(self.brief_row(request)['state'], 'unknown')
                self.assertNotIn(receipt['local_id'], [local for _, local in self.client.input_posts])

    def test_brief_inflight_hold_keeps_unknown_and_blocks_hook_without_rekey(self):
        request, auth, native = self.brief_fixture()
        ref = request['task_ref']
        def hold_in_http_gap(_path, _body):
            self.assertEqual(self.brief_row(request)['state'], 'unknown')
            journal.set_hold(self.path, ref, 'owner', True, 1, 'inflight-park')
            self.assertEqual(self.native_brief(auth, native, self.brief_row(request))['decision'], 'block')
        self.client.before_message = hold_in_http_gap
        receipt, = owner.deliver(self.path, request, self.client)['receipts']
        self.assertEqual((receipt['state'], receipt['invoked_at']), ('unknown', None))
        journal.set_hold(self.path, ref, 'owner', False, 2, 'inflight-continue')
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(len(self.client.input_posts), 1)
        self.assertEqual(len(self.inputs(101)), 2)  # original control + one brief; no held copy
        # A naturally resumed native request is still the same original one.
        self.assertIsNone(self.native_brief(auth, native, self.brief_row(request)))
        self.assertIn('already invoked', self.native_brief(auth, native, self.brief_row(request))['reason'])
        self.assertEqual(len(self.client.input_posts), 1)

    def test_quota_guard_is_bounded_and_recovery_redelivers(self):
        self.snapshot()
        quota.record_signal(self.path, 'fixture-limit', limited=True, reset_at=time.time()+3600)
        before = self.inputs()
        for _ in range(8):
            owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(self.inputs(), before)
        with journal.connect(self.path) as conn:
            blocked = list(conn.execute("SELECT input_id,payload_json FROM owner_events WHERE kind='delivery_blocked'"))
        self.assertCountEqual([(row['input_id'], json.loads(row['payload_json'])['reason']) for row in blocked],
                              [('input-69', 'quota_exhausted'), ('input-70', 'quota_exhausted')])
        quota.recover_quota(self.path, 'claude', {'request_id': 'recover-66-67', 'provenance': 'confirmed'})
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(len(self.client.input_posts), 2)
        self.assertEqual([row['state'] for row in self.inputs()], ['invoked', 'invoked'])

    def test_42_historical_accepted_and_59_held_stay_untouched(self):
        self.snapshot()
        # #42 was at epoch 6 and root-held; five old accepted rows belonged to
        # e1/e3 with local IDs predating the row-ID-based prefix. Add a same-
        # epoch old-ID row and a modern-ID pre-instance row to test both cutoff gates.
        started = 1795254470.0
        self.ready_slot(42, 6, started, 1795254472.2049203)
        for identity, epoch in zip(range(10, 15), (1, 1, 3, 3, 3)):
            self.input_row(42, identity, epoch, started-60, local_id=f'cocodb-owner-inp{identity}')
        self.input_row(42, 15, 6, started+1, local_id='cocodb-owner-inp-old')
        self.input_row(42, 16, 6, started-1)
        self.ready_slot(59, 1, started, started+1)
        self.input_row(59, 68, 1, started+2, state='held')
        journal.set_hold(self.path, self.ref(42), 'owner', True, 1, 'p10-external-business-42-hold-v1')
        journal.set_hold(self.path, self.ref(59), 'owner', True, 1, 'held-59')
        historical, held = self.inputs(42), self.inputs(59)
        for seq, park in enumerate((True, False, True, False), 2):
            journal.set_hold(self.path, self.ref(42), 'owner', park, seq, f'hold-42-{seq}')
            owner.sweep_ready_inputs(self.path, self.client)
            owner.reconcile_inputs(self.path, self.ref(42), self.client)
            owner.reconcile_inputs(self.path, self.ref(59), self.client)
        self.assertEqual(self.inputs(42), historical)
        self.assertEqual(self.inputs(59), held)
        self.assertEqual(len(self.client.input_posts), 2)
        self.assertTrue(all('/hapi-6' in path for path, _ in self.client.input_posts))
        # Before ⑤-A, blocked inputs produced no audit rows. With ⑤-A they
        # must still never be delivered or changed, but produce exactly three
        # deterministic, deduplicated delivery_blocked audits.
        refs = (self.ref(42), self.ref(59))
        event_query = 'SELECT * FROM owner_events WHERE task_ref IN (?,?)'
        expected = [
            (self.ref(42), 'input-15', 6, 'owner', 'historical_input', 'cocodb-owner-inp-old'),
            (self.ref(42), 'input-16', 6, 'owner', 'historical_input', 'cocodb-owner-input-16'),
            (self.ref(59), 'input-68', 1, 'owner', 'root_held', 'cocodb-owner-input-68'),
        ]
        with journal.connect(self.path) as conn:
            events = conn.execute(event_query, refs).fetchall()
            self.assertEqual(len(events), 3)
            self.assertEqual([event['kind'] for event in events], ['delivery_blocked'] * 3)
            observed = []
            for event in events:
                payload = json.loads(event['payload_json'])
                observed.append((event['task_ref'], event['input_id'], event['owner_epoch'],
                                 payload['slot_role'], payload['reason'], payload['local_id']))
                row = conn.execute('SELECT * FROM owner_inputs WHERE task_ref=? AND input_id=?',
                                   (event['task_ref'], event['input_id'])).fetchone()
                self.assertIsNotNone(row)
                event_id = 'delivery-blocked:' + hapi.digest(json.dumps((*owner._delivery_key(row), payload['reason'])))
                self.assertEqual(event['event_id'], event_id)
            self.assertCountEqual(observed, expected)
        event_ids = {event['event_id'] for event in events}

        owner.sweep_ready_inputs(self.path, self.client)
        owner.reconcile_inputs(self.path, self.ref(42), self.client)
        owner.reconcile_inputs(self.path, self.ref(59), self.client)
        self.assertEqual(self.inputs(42), historical)
        self.assertEqual(self.inputs(59), held)
        self.assertEqual(len(self.client.input_posts), 2)
        with journal.connect(self.path) as conn:
            replayed = conn.execute(event_query, refs).fetchall()
            self.assertEqual(len(replayed), 3)
            self.assertEqual({event['event_id'] for event in replayed}, event_ids)

    def test_recovery_requires_authenticated_current_slot_and_honors_hold(self):
        self.snapshot()
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_instances SET environment_probe_passed=0 WHERE task_ref=?', (self.ref(66),))
            conn.execute("UPDATE owner_instances SET native_session_id='different' WHERE task_ref=?", (self.ref(67),))
        for number in (66, 67):
            owner.reconcile_inputs(self.path, self.ref(number), self.client)
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(self.client.input_posts, [])
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_instances SET environment_probe_passed=1 WHERE task_ref=?', (self.ref(66),))
            conn.execute("UPDATE owner_instances SET native_session_id='native-67-e1-owner' WHERE task_ref=?", (self.ref(67),))
        journal.set_hold(self.path, self.ref(67), 'owner', True, 1, 'park-67')
        self.ready_slot(71, 1, 1795543869.0, 1795543870.0, role='secondary_owner')
        self.input_row(71, 71, 1, 1795543869.1, role='secondary_owner')
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(self.inputs(67)[0]['state'], 'accepted')
        self.assertCountEqual([local for _, local in self.client.input_posts],
                              ['cocodb-owner-input-70', 'cocodb-owner-input-71'])
        journal.set_hold(self.path, self.ref(67), 'owner', False, 2, 'continue-67')
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(self.inputs(67)[0]['state'], 'invoked')


class OperatorModeResetTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    resolver = staticmethod(fixtures.QuotaTests.resolver)

    def start_ready(self, number):
        data = start_input(task_ref=ReadyInputRecoveryTests.ref(number),
                           ticket_id=f'ticket-{number}', assignment_id=f'assign-{number}',
                           input_id=f'input-{number}', source_event_id=f'origin-{number}',
                           owner_mode='single_opus', runtime='claude')
        started = owner.start(self.path, data, self.client, self.resolver)
        self.assertEqual(started['status'], 'created')
        self.bind_ready(data['task_ref'], started)
        # Match the pre-stop snapshot, with a reserved claim and no invoked input.
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_admission_intents SET claim_version=4 WHERE task_ref=?', (data['task_ref'],))
        return data, started

    def bind_ready(self, task_ref, started):
        session = started['hapi_session_id']
        claimed = owner.claim(self.path, {'hapi_session_id': session}, runner_marker=f'123:{session}')
        with mock.patch.dict('os.environ', {'COCODB_OWNER_CREDENTIAL': claimed['credential']}), \
                mock.patch.object(hapi, 'Client', return_value=self.client):
            binding = owner.bind_native(self.path, dict(task_ref=task_ref, owner_epoch=started['owner_epoch'],
                                        hapi_session_id=session, native_session_id='native-'+session))
        self.assertEqual(binding['status'], 'ready')

    def stop_owner(self, data, started, reason='operator_replace'):
        receipt = owner.stop(self.path, dict(task_ref=data['task_ref'], ticket_id=data['ticket_id'],
                             assignment_id=data['assignment_id'], scope='owner', reason=reason))
        self.assertEqual((receipt['status'], receipt['owner_epoch']), ('unknown', 2))
        # As in the snapshot audit, the journal stop commits before the
        # external stop can be confirmed. Simulate the subsequent host stop.
        self.client.sessions[started['hapi_session_id']]['active'] = False

    def reset_request(self, task_ref):
        return dict(task_ref=task_ref, expected_mode='single_opus', expected_upgraded=0,
                    to='single_neon', request_id='reset-'+task_ref, reason='operator selected Neon')

    def rows(self, table, task_ref):
        with journal.connect(self.path) as conn:
            return [dict(row) for row in conn.execute(f'SELECT * FROM {table} WHERE task_ref=?', (task_ref,))]

    def journal_state(self):
        with journal.connect(self.path) as conn:
            return tuple(conn.iterdump())

    def assert_reset_conflict(self, request):
        before = self.journal_state()
        for dry_run in (False, True):
            with self.assertRaisesRegex(ValueError, '^owner_mode_cas_conflict$'):
                owner.mode_reset(self.path, dict(request, dry_run=dry_run))
            self.assertEqual(self.journal_state(), before)

    def test_operator_replace_reset_replays_audit_and_readmits_both_snapshot_tickets(self):
        replacements = {}
        for number in (66, 67):
            data, started = self.start_ready(number)
            ref = data['task_ref']
            self.stop_owner(data, started)
            slot, = self.rows('owner_slots', ref)
            original, = self.rows('owner_admission_intents', ref)
            operation, = self.rows('operations', ref)
            old_input, = self.rows('owner_inputs', ref)
            self.assertEqual((slot['status'], slot['owner_epoch']), ('replacing', 2))
            self.assertEqual((original['state'], original['reason'], original['lease_until'],
                              original['operation_id'], original['claim_version']),
                             ('reserved', None, None, started['operation_id'], 4))
            self.assertEqual(operation['state'], 'cancelled')
            self.assertEqual((old_input['state'], old_input['invoked_at']), ('accepted', None))
            self.assertEqual(self.rows('owner_quota_queue', ref), [])
            request = self.reset_request(ref)
            before = self.journal_state()
            # A routing-label change must NOT gain the private reset exception.
            with self.assertRaisesRegex(ValueError, '^owner_mode_conflict$'):
                owner.start(self.path, dict(data, owner_mode='single_neon', runtime='agy',
                                           tier='neon', labels=['owner:neon']), self.client, self.resolver)
            self.assertEqual(self.journal_state(), before)
            self.assertEqual(owner.mode_reset(self.path, dict(request, dry_run=True))['status'], 'dry_run')
            self.assertEqual(self.journal_state(), before)
            with mock.patch.object(owner, '_mode_change_event', side_effect=RuntimeError('audit write failed')):
                with self.assertRaisesRegex(RuntimeError, 'audit write failed'):
                    owner.mode_reset(self.path, request)
            self.assertEqual(self.journal_state(), before)
            result = owner.mode_reset(self.path, request)
            self.assertEqual(result['status'], 'reset')
            self.assertEqual(owner.mode_show(self.path, {'task_ref': ref})['owner_mode'], 'single_neon')
            event_id = 'operator-mode-reset:' + hashlib.sha256((ref+'\0'+request['request_id']).encode()).hexdigest()
            self.assertEqual(result['event_id'], event_id)
            audit, = [row for row in self.rows('owner_events', ref) if row['kind'] == 'owner_mode_changed']
            control, = [row for row in self.rows('owner_control_events', ref) if row['kind'] == 'owner_mode_changed']
            self.assertEqual((audit['event_id'], control['event_id'], control['seq'], control['reason']),
                             (event_id, event_id, result['control_seq'], 'operator_reset'))
            payload = json.loads(audit['payload_json'])
            self.assertEqual((payload['request'], payload['before'], payload['after']),
                             (request, {'owner_mode': 'single_opus', 'upgraded': 0},
                              {'owner_mode': 'single_neon', 'upgraded': 0}))
            intent, = self.rows('owner_admission_intents', ref)
            self.assertEqual((intent['state'], intent['mode'], intent['pool'], intent['reason'],
                              intent['operation_id'], intent['lease_until'], intent['claim_version']),
                             ('pending', 'single_neon', 'agy', None, None, None, 5))
            self.assertEqual((owner._admission_key(intent), intent['queued_at'], intent['request_sha256']),
                             (owner._admission_key(original), original['queued_at'], original['request_sha256']))
            self.assertEqual(self.rows('owner_slots', ref), [slot])
            self.assertEqual(self.rows('operations', ref), [operation])
            self.assertEqual(self.rows('owner_inputs', ref), [old_input])
            applied = self.journal_state()
            self.assertEqual(owner.mode_reset(self.path, request), result)
            self.assertEqual(self.journal_state(), applied)
            self.assert_reset_conflict(dict(request, reason='different payload'))
            replacements[ref] = (data, started, request, result)

        promoted = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='agy')['promoted']
        self.assertCountEqual([(item['task_ref'], item['status'], item['owner_epoch'], item['owner_mode'])
                               for item in promoted], [(ref, 'created', 2, 'single_neon') for ref in replacements])
        self.assertEqual([spawn['agent'] for spawn in self.client.spawns], ['claude', 'claude', 'agy', 'agy'])
        for item in promoted:
            ref = item['task_ref']
            data, started, request, result = replacements[ref]
            self.assertEqual(item['assignment_id'], data['assignment_id']+':e2')
            self.assertNotEqual(item['operation_id'], started['operation_id'])
            slot, = self.rows('owner_slots', ref)
            intent, = self.rows('owner_admission_intents', ref)
            self.assertEqual((slot['owner_epoch'], slot['status'], slot['current_operation_id']),
                             (2, 'provisioning', item['operation_id']))
            self.assertEqual((intent['state'], intent['pool'], intent['operation_id']),
                             ('reserved', 'agy', item['operation_id']))
            self.assertEqual(self.rows('owner_quota_queue', ref), [])
            self.bind_ready(ref, item)
            owner.reconcile_inputs(self.path, ref, self.client)
            self.assertEqual(owner.snapshot(self.path, {'task_ref': ref})['status'], 'current')
            self.assertCountEqual([(row['input_id'], row['owner_epoch'], row['state'])
                                   for row in self.rows('owner_inputs', ref)],
                                  [(data['input_id'], 1, 'accepted'), (data['input_id']+':e2', 2, 'invoked')])
            before = self.journal_state()
            self.assertEqual(owner.mode_reset(self.path, request), result)
            self.assertEqual(self.journal_state(), before)
        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver, pool='agy')['promoted'], [])
        self.assertEqual(len(self.client.spawns), 4)

    def test_mode_reset_rejects_active_slots_even_with_replacement_evidence(self):
        data, started = self.start_ready(66)
        ref = data['task_ref']
        self.stop_owner(data, started)
        for status in ('provisioning', 'ready', 'draining'):
            with self.subTest(status=status):
                with journal.transaction(self.path) as conn:
                    # v21 does not persist a draining slot; exercise the
                    # fail-closed busy predicate for this state as well.
                    if status == 'draining':
                        conn.execute('PRAGMA ignore_check_constraints=ON')
                    conn.execute('UPDATE owner_slots SET status=? WHERE task_ref=?', (status, ref))
                self.assert_reset_conflict(self.reset_request(ref))
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='replacing' WHERE task_ref=?", (ref,))
            conn.execute("INSERT INTO secondary_owner_slots(task_ref,owner_epoch,status,updated_at) VALUES (?,1,'ready',?)",
                         (ref, time.time()))
        self.assert_reset_conflict(self.reset_request(ref))

    def test_mode_reset_rejects_shutdown_replacing_or_reserved(self):
        data, started = self.start_ready(66)
        ref = data['task_ref']
        self.stop_owner(data, started, reason='shutdown')
        for status, state in (('replacing', 'reserved'), ('replacing', 'cancelled'), ('stopped', 'reserved')):
            with self.subTest(status=status, state=state):
                with journal.transaction(self.path) as conn:
                    conn.execute('UPDATE owner_slots SET status=? WHERE task_ref=?', (status, ref))
                    conn.execute('UPDATE owner_admission_intents SET state=? WHERE task_ref=?', (state, ref))
                self.assert_reset_conflict(self.reset_request(ref))

    def test_mode_reset_rejects_unrelated_reservation_after_operator_replace(self):
        data, started = self.start_ready(66)
        self.stop_owner(data, started)
        with journal.transaction(self.path) as conn:
            unrelated = owner._admission_intent(conn, dict(data, assignment_id='unrelated',
                                                input_id='unrelated', source_event_id='unrelated'))
            owner._set_admission_state(conn, unrelated, 'reserved', operation_id=started['operation_id'])
        self.assert_reset_conflict(self.reset_request(data['task_ref']))

    def test_mode_reset_rejects_stale_replacement_evidence(self):
        data, started = self.start_ready(66)
        self.stop_owner(data, started)
        ref = data['task_ref']
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_slots SET owner_epoch=3 WHERE task_ref=?', (ref,))
        self.assert_reset_conflict(self.reset_request(ref))

    def test_mode_reset_replacing_without_reserved_intent(self):
        data, started = self.start_ready(66)
        self.stop_owner(data, started)
        ref = data['task_ref']
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_admission_intents SET state='cancelled' WHERE task_ref=?", (ref,))
        self.assertEqual(owner.mode_reset(self.path, self.reset_request(ref))['status'], 'reset')
        intent, = self.rows('owner_admission_intents', ref)
        self.assertEqual(intent['state'], 'cancelled')

    def test_mode_reset_never_mutates_root_held_42(self):
        data, started = self.start_ready(42)
        ref = data['task_ref']
        journal.set_hold(self.path, ref, 'owner', True, 1, 'p10-external-business-42-hold-v1')
        self.assert_reset_conflict(self.reset_request(ref))
        # Even an otherwise eligible operator replacement cannot bypass hold.
        self.stop_owner(data, started)
        self.assert_reset_conflict(self.reset_request(ref))


class ReconcileBlockedAuditTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    ref = staticmethod(ReadyInputRecoveryTests.ref)
    ready_slot = ReadyInputRecoveryTests.ready_slot
    input_row = ReadyInputRecoveryTests.input_row
    snapshot = ReadyInputRecoveryTests.snapshot
    inputs = ReadyInputRecoveryTests.inputs
    rows = OperatorModeResetTests.rows

    def assert_blocked_ticks(self, number, reason, expected_result=None):
        ref = self.ref(number)
        tables = ('owner_inputs', 'owner_admission_intents', 'holds',
                  'owner_slots', 'owner_assignments')
        before = {table: self.rows(table, ref) for table in tables}
        row, = before['owner_inputs']
        self.assertIsNone(row['invoked_at'])

        self.assertEqual(owner.reconcile_inputs(self.path, ref, self.client), expected_result)
        events = self.rows('owner_events', ref)
        blocked = [event for event in events if event['kind'] == 'delivery_blocked']
        self.assertEqual(len(blocked), 1)
        event = blocked[0]
        identity = (row['id'], ref, row['assignment_id'], row['input_id'],
                    row['owner_epoch'], row['slot_role'], reason)
        event_id = 'delivery-blocked:' + hashlib.sha256(json.dumps(identity).encode()).hexdigest()
        self.assertEqual((event['event_id'], event['owner_epoch'], event['input_id'], event['assignment_id']),
                         (event_id, row['owner_epoch'], row['input_id'], row['assignment_id']))
        self.assertEqual(json.loads(event['payload_json']),
                         {'reason': reason, 'local_id': row['local_id'], 'slot_role': row['slot_role']})

        for _ in range(4):
            self.assertEqual(owner.reconcile_inputs(self.path, ref, self.client), expected_result)
        self.assertEqual(self.rows('owner_events', ref), events)
        self.assertEqual({table: self.rows(table, ref) for table in tables}, before)
        self.assertEqual(self.client.input_posts, [])

    def test_reconcile_audits_historical_input_and_unauthenticated_slot(self):
        self.snapshot()
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_inputs SET received_at=received_at-60 WHERE task_ref=?', (self.ref(67),))
            conn.execute('UPDATE owner_instances SET environment_probe_passed=0 WHERE task_ref=?', (self.ref(66),))
        self.assert_blocked_ticks(67, 'historical_input')
        self.assert_blocked_ticks(66, 'slot_not_authenticated')
        self.assertEqual([(row['state'], row['invoked_at']) for row in self.inputs()],
                         [('accepted', None), ('accepted', None)])

        # The ready sweep uses the same audit ID when it reaches the auth guard.
        before = self.rows('owner_events', self.ref(66))
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(self.rows('owner_events', self.ref(66)), before)
        self.assertEqual(self.client.input_posts, [])

    def test_root_held_42_audit_does_not_release_or_deliver_held_input(self):
        self.client = RecordingHapi()
        started = time.time() - 10
        op = self.ready_slot(42, 6, started, started + 2)
        self.input_row(42, 42, 6, started + 1, state='held', operation_id=op)
        journal.set_hold(self.path, self.ref(42), 'owner', True, 1, 'p10-external-business-42-hold-v1')

        self.assert_blocked_ticks(42, 'root_held', {'status': 'held', 'reason': 'root_held'})
        self.assertEqual([(row['state'], row['invoked_at']) for row in self.inputs(42)], [('held', None)])
        with journal.connect(self.path) as conn:
            self.assertTrue(journal.root_held(conn, self.ref(42)))

    def test_held_input_audits_other_reconcile_short_circuits(self):
        from bridge import task_lifecycle

        self.client = RecordingHapi()
        started = time.time() - 10
        for number in (59, 60, 61):
            op = self.ready_slot(number, 1, started, started + 2)
            self.input_row(number, number, 1, started + 1, state='held', operation_id=op)
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_slots SET current_hapi_session_id=NULL WHERE task_ref=?', (self.ref(59),))
        self.assert_blocked_ticks(59, 'slot_not_ready')

        task_lifecycle.observe(self.path, self.ref(60), 'closed')
        self.assert_blocked_ticks(60, 'task_terminal', {'status': 'held', 'reason': 'task_terminal'})

        quota.record_signal(self.path, 'fixture-limit', limited=True, reset_at=time.time() + 3600)
        self.assert_blocked_ticks(61, 'quota_exhausted')
        self.assertEqual([(row['state'], row['invoked_at']) for row in self.inputs()], [('held', None)] * 3)


class DrainClaimCleanupTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    start = fixtures.QuotaTests.start
    resolver = staticmethod(fixtures.QuotaTests.resolver)
    rows = OperatorModeResetTests.rows

    def queue_head(self):
        quota.record_signal(self.path, 'operator', 99)
        self.assertEqual(self.start(65)['status'], 'quota_queued')
        quota.record_signal(self.path, 'operator', 0)
        return 'org/repo#65'

    def test_start_exception_releases_claim_and_retries_at_same_time(self):
        ref = self.queue_head()
        queue_before = self.rows('owner_quota_queue', ref)
        intent_before = self.rows('owner_admission_intents', ref)
        now = time.time()

        def fail_start(_path, request, _client, _resolver, *, drain_claim):
            self.assertEqual(request['task_ref'], ref)
            self.assertEqual(drain_claim, ('claude', now))
            self.assertEqual(self.rows('owner_quota_queue', ref)[0]['draining_at'], now)
            raise error

        with mock.patch.object(owner.time, 'time', return_value=now):
            for error in (ValueError('quota_queue_request_conflict'), RuntimeError('unexpected'), SystemExit('interrupted')):
                with self.subTest(error=type(error).__name__), mock.patch.object(owner, 'start', side_effect=fail_start):
                    with self.assertRaises(type(error)) as caught:
                        owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
                    self.assertIs(caught.exception, error)
                    self.assertEqual(self.rows('owner_quota_queue', ref), queue_before)
                    self.assertEqual(self.rows('owner_admission_intents', ref), intent_before)

            # No time has passed, let alone ADMISSION_LEASE_SECONDS.
            result = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
        self.assertEqual([(row['task_ref'], row['status']) for row in result['promoted']], [(ref, 'created')])
        self.assertEqual(self.rows('owner_quota_queue', ref), [])
        self.assertEqual(len(self.client.spawns), 1)

    def test_exception_cleanup_never_clears_a_newer_drain_claim(self):
        ref = self.queue_head()
        now = time.time()
        newer = now + owner.ADMISSION_LEASE_SECONDS + 1

        def replace_claim(_path, request, _client, _resolver, *, drain_claim):
            self.assertEqual(drain_claim, ('claude', now))
            with journal.transaction(self.path) as conn:
                conn.execute('UPDATE owner_quota_queue SET draining_at=? WHERE pool=? AND task_ref=? AND draining_at=?',
                             (newer, drain_claim[0], request['task_ref'], drain_claim[1]))
            raise RuntimeError('expired claim')

        with mock.patch.object(owner.time, 'time', return_value=now), \
                mock.patch.object(owner, 'start', side_effect=replace_claim):
            with self.assertRaisesRegex(RuntimeError, 'expired claim'):
                owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
        self.assertEqual(self.rows('owner_quota_queue', ref)[0]['draining_at'], newer)

    def test_pre_start_concurrency_cap_head_is_preserved_and_replays_fifo(self):
        ref, following = 'org/repo#65', 'org/repo#58'
        with mock.patch.dict('os.environ', COCODB_MAX_CONCURRENT_OPUS_OWNERS='2'):
            active = [self.start(number) for number in (66, 67)]
            with journal.transaction(self.path) as conn:
                for number, result in zip((66, 67), active):
                    self.assertEqual(result['status'], 'created')
                    native = f'native-{number}'
                    conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id=? WHERE task_ref=?",
                                 (native, f'org/repo#{number}'))
                    conn.execute("UPDATE owner_instances SET native_session_id=?,environment_probe_passed=1,credential_hash='fixture' WHERE hapi_session_id=?",
                                 (native, result['hapi_session_id']))
            for number in (65, 58):
                result = self.start(number)
                self.assertEqual((result['status'], result['reason']), ('quota_queued', 'concurrency_cap'))

            tables = ('owner_assignments', 'operations', 'owner_events', 'owner_quota_queue', 'owner_admission_intents')
            before = {table: self.rows(table, ref) for table in tables}
            for table in tables[:3]:
                self.assertEqual(before[table], [])
            head, = before['owner_quota_queue']
            self.assertEqual((head['reason'], head['draining_at']), ('concurrency_cap', None))
            intent, = before['owner_admission_intents']
            self.assertEqual((intent['state'], intent['reason']), ('quota_queued', 'concurrency_cap'))
            following_before = self.rows('owner_quota_queue', following)
            following_intent = self.rows('owner_admission_intents', following)
            self.assertLess(head['queued_at'], following_before[0]['queued_at'])

            for _ in range(4):
                result = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
                self.assertEqual([(row['task_ref'], row['status'], row['reason']) for row in result['promoted']],
                                 [(ref, 'quota_queued', 'concurrency_cap')])
                self.assertEqual({table: self.rows(table, ref) for table in tables}, before)
                self.assertEqual(self.rows('owner_quota_queue', following), following_before)
                self.assertEqual(self.rows('owner_admission_intents', following), following_intent)
            self.assertEqual(len(self.client.spawns), 2)

            # Normal capacity release, not a forced skip of the queue head.
            self.client.sessions[active[0]['hapi_session_id']]['active'] = False
            result = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
            self.assertEqual([row['task_ref'] for row in result['promoted'] if row['status'] == 'created'], [ref])
            self.assertEqual(self.rows('owner_quota_queue', ref), [])
            self.assertEqual(self.rows('owner_quota_queue', following), following_before)
            self.assertEqual(self.rows('owner_admission_intents', following), following_intent)
            self.assertGreater(self.rows('owner_admission_intents', ref)[0]['claim_version'], intent['claim_version'])
            self.assertEqual(len(self.client.spawns), 3)


class HotfixJournalContractSmokeTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    ref = staticmethod(ReadyInputRecoveryTests.ref)
    ready_slot = ReadyInputRecoveryTests.ready_slot

    def test_all_bridge_modules_import_and_journal_references_exist(self):
        import ast
        import importlib
        from pathlib import Path

        bridge_dir = Path(__file__).resolve().parents[1] / 'bridge'
        for path in sorted(bridge_dir.glob('*.py')):
            module_name = 'bridge' if path.stem == '__init__' else f'bridge.{path.stem}'
            with self.subTest(module=module_name):
                module = importlib.import_module(module_name)
                self.assertEqual(Path(module.__file__).resolve(), path.resolve())
                source = path.read_text(encoding='utf-8')
                for node in ast.walk(ast.parse(source, filename=str(path))):
                    if (isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name)
                            and node.value.id == 'journal'):
                        self.assertTrue(hasattr(journal, node.attr),
                                        f'{path.name}:{node.lineno}: undefined journal.{node.attr}')
        self.assertTrue(hasattr(journal, '_has_worker_result'))
        self.assertTrue(hasattr(journal, '_worker_result_payload'))

    def test_flush_worker_on_independent_tree(self):
        self.client = RecordingHapi()
        started = time.time() - 10
        self.ready_slot(101, 1, started, started + 1)
        session = 'hapi-101-e1-owner'
        operation_id = 'worker-smoke'
        local_id = 'cocodb-worker-' + operation_id
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,
                attempt_no,state,request_fingerprint,machine_id,created_at,updated_at,kind,
                caller_owner_epoch,caller_hapi_session_id)
                VALUES (?,?,?,'worker',1,'running','fp','machine-fixture',?,?,'worker',1,?)''',
                (operation_id, 'worker-smoke-slot', self.ref(101), started, started+1, session))
        # W2-ZOMBIE requires a terminal worker and its matching result payload.
        journal.finish_operation(self.path, operation_id, 'result_received', 'smoke')

        self.assertEqual(owner.flush_worker(self.path, operation_id, self.client),
                         {'status': 'queued', 'local_id': local_id})
        self.assertEqual(owner.flush_worker(self.path, operation_id, self.client),
                         {'status': 'invoked', 'local_id': local_id})
        self.assertEqual(self.client.input_posts, [(f'/api/sessions/{session}/messages', local_id)])

    def test_flush_worker_quarantines_orphan_outbox(self):
        self.client = RecordingHapi()
        started = time.time() - 10
        self.ready_slot(101, 1, started, started + 1)
        operation_id = 'worker-smoke'
        local_id = 'cocodb-worker-' + operation_id
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO worker_outbox(operation_id,task_ref,owner_epoch,
                target_hapi_session_id,local_id,state,payload_json,slot_role)
                VALUES (?,?,?,?,?,'pending',?,'owner')''',
                (operation_id, self.ref(101), 1, 'hapi-101-e1-owner', local_id,
                 json.dumps({'operation_id': operation_id, 'state': 'completed',
                             'summary': 'smoke', 'evidence_refs': []})))
        self.assertEqual(owner.flush_worker(self.path, operation_id, self.client),
                         {'status': 'stale_evidence', 'local_id': local_id})
        self.assertEqual(self.client.input_posts, [])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT state FROM worker_outbox WHERE operation_id=?',
                                          (operation_id,)).fetchone()[0], 'stale_evidence')
