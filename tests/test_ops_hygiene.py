"""Schema-20 timestamp hygiene and fail-closed delivery recovery."""
import inspect as source_inspect
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from bridge import cli, hapi, journal, quota


class OpsHygieneTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / 'journal.sqlite'
        clean = {k: v for k, v in os.environ.items() if not k.startswith(('COCODB_', 'HAPI_', 'CLI_'))}
        self.env = mock.patch.dict(os.environ, clean, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        with journal.connect(self.path, write=True) as conn:
            self.schema = list(conn.execute('SELECT name,sql FROM sqlite_master ORDER BY name'))
        self.client = mock.Mock()
        self.client.safe.side_effect = lambda value: value
        self.client.get.return_value = {'session': {'active': False, 'thinking': False}, 'messages': []}

    def op(self, ident='op', state='delivering', sid='session', updated=1, finished=None):
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO operations
                (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,
                 machine_id,created_at,updated_at,hapi_session_id,finished_at,worker_credential_hash,
                 worker_credential_issued_at,worker_process_marker)
                VALUES (?,?,'repo#1',?,1,?,'fp','machine',1,?,?,?,'test-hash',1,'test-marker')''',
                (ident, ident, ident, state, updated, sid, finished))
        return journal.operation(self.path, ident)

    def hold(self, item='owner'):
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT OR REPLACE INTO holds VALUES ('repo#1',?,1,1,1,'test-hold')", (item,))

    def audits(self, kind):
        with journal.connect(self.path) as conn:
            return [json.loads(row[0]) for row in conn.execute(
                'SELECT payload_json FROM owner_events WHERE kind=?', (kind,))]

    def converge(self, **kwargs):
        return hapi.reconcile_delivering(self.path, self.client, now=2000, **kwargs)

    def confirm(self, **kwargs):
        self.assertEqual(self.converge(**kwargs)['converged'], [])
        return hapi.reconcile_delivering(self.path, self.client, now=2060, **kwargs)

    def assert_unchanged(self, before):
        self.assertEqual(journal.operation(self.path, before['operation_id']), before)

    def test_update_all_terminal_states_preserves_timestamp_and_clears_credentials(self):
        for state in journal.TERMINAL_STATES:
            for previous in (None, 7.0):
                with self.subTest(state=state, previous=previous):
                    ident = state + str(previous)
                    self.op(ident, state='running', finished=previous)
                    with mock.patch('bridge.journal.time.time', return_value=123):
                        journal.update_operation(self.path, ident, state)
                    row = journal.operation(self.path, ident)
                    self.assertEqual(row['finished_at'], 123 if previous is None else previous)
                    self.assertTrue(all(row[key] is None for key in (
                        'worker_credential_hash', 'worker_credential_issued_at', 'worker_process_marker')))
        live = self.op('live', state='spawning')
        journal.update_operation(self.path, 'live', 'running')
        self.assertIsNone(journal.operation(self.path, 'live')['finished_at'])
        self.assertEqual(journal.operation(self.path, 'live')['worker_credential_hash'], live['worker_credential_hash'])

    def run_cli(self, *args):
        env = {k: v for k, v in os.environ.items() if not k.startswith(('COCODB_', 'HAPI_', 'CLI_'))}
        env.update(COCODB_JOURNAL=str(self.path), PYTHONDONTWRITEBYTECODE='1')
        output, error = self.root / 'cli.json', self.root / 'cli.stderr'
        with output.open('w') as out, error.open('w') as err:
            result = subprocess.run([sys.executable, str(Path(__file__).resolve().parents[1] / 'bin/cocodb-bridge'), *args], env=env, stdout=out, stderr=err)
        self.assertEqual(result.returncode, 0, error.read_text())
        return json.loads(output.read_text())

    def test_backfill_cli_dry_run_audit_and_idempotence_without_live_changes(self):
        for state in journal.TERMINAL_STATES:
            self.op(state, state, updated=42)
        self.op('preserved', 'completed', finished=7)
        live = self.op('live')
        dry = self.run_cli('backfill-finished-at', '--dry-run')
        self.assertEqual(dry['count'], len(journal.TERMINAL_STATES))
        self.assertEqual(self.audits('backfill_terminal_finished_at'), [])
        self.assertIsNone(journal.operation(self.path, 'failed')['finished_at'])
        actual = self.run_cli('backfill-finished-at', '--reason', 'repair historical timestamps')
        self.assertEqual(actual['operation_ids'], dry['operation_ids'])
        self.assertEqual(self.audits('backfill_terminal_finished_at'), [actual])
        self.assertEqual(actual['reason'], 'repair historical timestamps')
        for state in journal.TERMINAL_STATES:
            row = journal.operation(self.path, state)
            self.assertEqual((row['finished_at'], row['updated_at']), (42, 42))
        self.assertEqual(journal.operation(self.path, 'preserved')['finished_at'], 7)
        self.assert_unchanged(live)
        self.assertEqual(self.run_cli('backfill-finished-at')['count'], 0)
        self.assertEqual(len(self.audits('backfill_terminal_finished_at')), 1)
        with journal.connect(self.path) as conn:
            self.assertEqual(journal.SCHEMA_VERSION, 21)
            self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)
            self.assertEqual(list(conn.execute('SELECT name,sql FROM sqlite_master ORDER BY name')), self.schema)

    def test_backfill_audit_failure_rolls_back_and_dry_run_is_read_only(self):
        self.op(state='failed')
        with mock.patch('bridge.journal._operation_audit', side_effect=RuntimeError('audit failure')):
            with self.assertRaises(RuntimeError):
                journal.backfill_terminal_finished_at(self.path)
        self.assertIsNone(journal.operation(self.path, 'op')['finished_at'])
        with mock.patch('bridge.journal.transaction', side_effect=AssertionError('write attempted')):
            self.assertEqual(journal.backfill_terminal_finished_at(self.path, dry_run=True)['count'], 1)

    def test_timeout_configuration_precedence_and_invalid_values(self):
        self.assertEqual(hapi.delivering_timeout_seconds(), 1800)
        with mock.patch.dict(os.environ, COCODB_DELIVERING_TIMEOUT_SECONDS='60'):
            self.assertEqual(hapi.delivering_timeout_seconds(), 60)
            self.assertEqual(hapi.delivering_timeout_seconds(90), 90)
        for invalid in ('bad', '', 'nan', 'inf', '-inf', 0, -1, True):
            with self.subTest(invalid=invalid):
                with self.assertRaises(ValueError):
                    self.converge(timeout_seconds=invalid)
                with mock.patch.dict(os.environ, COCODB_DELIVERING_TIMEOUT_SECONDS=str(invalid)):
                    with self.assertRaises(ValueError):
                        self.converge()
                    self.assertEqual(hapi.delivering_timeout_seconds(5), 5)
        self.client.get.assert_not_called()

    def test_unexpired_is_unchanged_and_environment_changes_cutoff(self):
        before = self.op(updated=1950)
        self.assertEqual(self.converge()['converged'], [])
        self.client.get.assert_not_called()
        self.assert_unchanged(before)
        with mock.patch.dict(os.environ, COCODB_DELIVERING_TIMEOUT_SECONDS='40'):
            self.assertEqual(self.confirm()['converged'][0]['state'], 'unknown')

    def test_root_and_item_hold_keep_every_operation_field_and_slot_occupied(self):
        for item in ('owner', 'op'):
            with self.subTest(item=item):
                before = self.op(item + '-op')
                self.hold('owner' if item == 'owner' else before['work_item_id'])
                result = self.converge()
                self.assertIn(before['operation_id'], [row['operation_id'] for row in result['skipped_held']])
                for detail in result['skipped_held']:
                    self.assertEqual(set(detail), {'operation_id', 'task_ref', 'work_item_id', 'slot_id', 'age_seconds', 'stage'})
                    self.assertEqual(detail['stage'], 'initial')
                self.assert_unchanged(before)
                with journal.transaction(self.path) as conn:
                    with self.assertRaises(sqlite3.IntegrityError):
                        conn.execute('''INSERT INTO operations
                            (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,
                             machine_id,created_at,updated_at) VALUES ('blocked',?,'repo#1','new',1,'intent','f','m',1,1)''',
                            (before['slot_id'],))
                    conn.execute('DELETE FROM holds')
                    conn.execute('DELETE FROM operations')
        self.client.get.assert_not_called()
        self.assertEqual(self.audits('delivering_timeout'), [])

    def test_absent_and_inactive_converge_with_audit(self):
        for count, confirmation in enumerate(('absent', 'inactive'), start=1):
            with self.subTest(confirmation=confirmation):
                self.op(confirmation)
                self.client.get.side_effect = (hapi.HapiError('HTTP 404', code='hapi_session_not_found')
                                               if confirmation == 'absent' else None)
                result = self.confirm()
                audit = result['converged'][0]
                self.assertEqual((audit['state'], audit['confirmation']), ('unknown', confirmation))
                row = journal.operation(self.path, confirmation)
                self.assertEqual(row['state'], 'unknown')
                self.assertEqual(row['finished_at'], 2060)
                self.assertEqual(row['last_error'], 'delivering timeout: HAPI confirmed ' + confirmation)
                self.assertTrue(all(row[key] is None for key in (
                    'worker_credential_hash', 'worker_credential_issued_at', 'worker_process_marker')))
                self.assertEqual(len(self.audits('delivering_timeout')), count)
        self.assertEqual(len(self.audits('delivering_timeout')), 2)
        self.assertEqual(self.converge()['converged'], [])
        self.assertEqual(len(self.audits('delivering_timeout')), 2)

    def test_missing_session_keeps_every_operation_field_and_slot_occupied(self):
        for sid in (None, ''):
            with self.subTest(sid=sid):
                before = self.op('missing-' + str(sid), sid=sid)
                with mock.patch('bridge.journal.transaction', side_effect=AssertionError('write attempted')):
                    result = self.converge()
                self.assertEqual(result['converged'], [])
                self.assertIn(dict(operation_id=before['operation_id'], task_ref=before['task_ref'],
                                   work_item_id=before['work_item_id'], slot_id=before['slot_id'],
                                   age_seconds=1999, error_code='no_session'), result['skipped_error'])
                self.assert_unchanged(before)
                with journal.transaction(self.path) as conn:
                    with self.assertRaisesRegex(sqlite3.IntegrityError, 'operations.slot_id'):
                        conn.execute('''INSERT INTO operations
                            (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,
                             machine_id,created_at,updated_at) VALUES ('blocked',?,'repo#1','new',1,'intent','f','m',1,1)''',
                            (before['slot_id'],))
                self.assertEqual(self.client.mock_calls, [])
                self.assertEqual(self.audits('delivering_timeout'), [])

    def test_inactive_with_complete_assistant_result_uses_result_received_and_outbox(self):
        self.op()
        self.client.get.return_value['messages'] = [
            {'content': {'content': {'type': 'result', 'result': 'final answer'}}}]
        receipt = self.confirm()
        row = journal.operation(self.path, 'op')
        self.assertEqual((row['state'], row['outcome']), ('completed', 'result_received'))
        self.assertIsNotNone(row['finished_at'])
        self.assertEqual(receipt['converged'][0]['state'], 'completed')
        self.assertEqual(len(self.audits('delivering_timeout')), 1)
        with journal.connect(self.path) as conn:
            payload = json.loads(conn.execute('SELECT payload_json FROM worker_outbox').fetchone()[0])
            self.assertEqual(payload['summary'], 'final answer')

    def test_incomplete_assistant_and_audit_failure(self):
        before = self.op()
        with mock.patch('bridge.journal._operation_audit', side_effect=RuntimeError('audit failure')):
            with self.assertRaises(RuntimeError):
                self.converge()
        self.assert_unchanged(before)
        self.client.get.return_value['messages'] = [
            {'content': {'content': {'type': 'message', 'message': 'unfinished text'}}}]
        self.assertEqual(self.confirm()['converged'][0]['state'], 'unknown')

    def test_owner_terminal_failure_paths_also_record_timestamp(self):
        from bridge import owner
        from test_owner_e3 import FakeHapi, start_input, resolution
        client = FakeHapi()
        client.mode = 'invalid_permission'
        failed = owner.start(self.path, start_input(), client, resolution)
        self.assertIsNotNone(journal.operation(self.path, failed['operation_id'])['finished_at'])
        self.op('launch-exit', state='spawning')
        with journal.transaction(self.path) as conn:
            conn.execute("""INSERT INTO owner_slots
                (task_ref,owner_epoch,current_operation_id,current_hapi_session_id,status,updated_at)
                VALUES ('repo#1',1,'launch-exit','session','provisioning',1)""")
        with mock.patch('bridge.owner._launch_exit_detail', return_value='confirmed process exit'):
            owner._reconcile_launch_exit(self.path, 'repo#1', self.client)
        self.assertIsNotNone(journal.operation(self.path, 'launch-exit')['finished_at'])

    def test_active_ambiguous_and_hapi_errors_fail_closed(self):
        before = self.op()
        for session in ({'active': True}, {}, {'active': None}):
            self.client.get.return_value = {'session': session}
            self.assertEqual(len(self.converge()['skipped_active']), 1)
            self.assert_unchanged(before)
        for error in (hapi.HapiError('HTTP 500', code='hapi_http_5xx'), TimeoutError(),
                      hapi.HapiError('HTTP 403', code='hapi_http_4xx'), ConnectionError()):
            self.client.get.side_effect = error
            self.assertEqual(len(self.converge()['skipped_error']), 1)
            self.assert_unchanged(before)
        self.assertEqual(self.audits('delivering_timeout'), [])

    def test_zombie_active_requires_two_unchanged_samples_after_day_of_idle(self):
        now = 2_000_000_000
        before = self.op(state='running', updated=now-86400)
        self.client.get.return_value['session'] = {'active': True, 'thinking': False,
            'backgroundTaskCount': 0, 'updatedAt': (now-86400)*1000}
        first = hapi.reconcile_delivering(self.path, self.client, now=now)
        self.assertEqual(first['converged'], [])
        before['last_error'] = 'zombie_active: HAPI idle observation'
        self.assert_unchanged(before)
        early = hapi.reconcile_delivering(self.path, self.client, now=now+59)
        self.assertEqual(early['converged'], [])
        self.assert_unchanged(before)
        confirmed = hapi.reconcile_delivering(self.path, self.client, now=now+60)
        self.assertEqual(confirmed['alerts']['zombie_active']['operation_ids'], ['op'])
        self.assertEqual(confirmed['alerts']['zombie_active']['task_refs'], ['repo#1'])
        self.assertEqual(confirmed['alerts']['zombie_active']['count'], 1)
        self.assertEqual(journal.operation(self.path, 'op')['state'], 'unknown')
        self.assertEqual(journal.operation(self.path, 'op')['finished_at'], now+60)
        self.assertEqual(hapi.reconcile_delivering(self.path, self.client, now=now+120)['converged'], [])
        self.client.post.assert_not_called()
        self.assertEqual(len(self.audits('worker_unknown')), 1)

    def test_cross_table_divergence_repairs_result_and_preserves_invoked_identity(self):
        self.op('delivered', state='running')
        self.op('missing', state='running', sid='missing-session')
        self.op('live-outbox', state='running', updated=1999)
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_slots (task_ref,owner_epoch,current_hapi_session_id,status,updated_at) "
                         "VALUES ('repo#1',6,'owner-session','ready',1999)")
            conn.execute("UPDATE operations SET caller_owner_epoch=6,caller_hapi_session_id='owner-session'")
        journal.finish_operation(self.path, 'delivered', 'result_received', 'first result')
        journal.finish_operation(self.path, 'missing', 'result_received', 'saved result')
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE worker_outbox SET state='invoked',delivered_at=123 WHERE operation_id='delivered'")
            expected = dict(conn.execute("SELECT * FROM worker_outbox WHERE operation_id='delivered'").fetchone())
            conn.execute("DELETE FROM worker_outbox WHERE operation_id='missing'")
            conn.execute("INSERT INTO worker_outbox (operation_id,task_ref,owner_epoch,target_hapi_session_id,local_id,state) "
                         "VALUES ('live-outbox','repo#1',6,'owner-session','cocodb-worker-live-outbox','queued')")
        result = self.converge()
        bucket = result['alerts']['cross_table_divergence']
        self.assertEqual(set(bucket['operation_ids']), {'missing', 'live-outbox'})
        self.assertEqual(bucket['count'], 2)
        with journal.connect(self.path) as conn:
            rows = {row['operation_id']: dict(row) for row in conn.execute('SELECT * FROM worker_outbox')}
        self.assertEqual(rows['delivered'], expected)
        self.assertEqual(rows['missing']['local_id'], 'cocodb-worker-missing')
        self.assertEqual(json.loads(rows['missing']['payload_json'])['summary'], 'saved result')
        self.assertEqual(rows['live-outbox']['state'], 'stale_evidence')
        self.assertEqual(self.converge()['alerts']['cross_table_divergence']['count'], 0)
        self.client.post.assert_not_called()

    def test_zombie_samples_reset_on_progress_and_background_work(self):
        now = 2_000_000_000
        before = self.op(state='delivering', updated=now-20)
        session = {'active': True, 'thinking': False, 'backgroundTaskCount': 0, 'updatedAt': now-20}
        self.client.get.return_value['session'] = session
        def tick(offset):
            return hapi.reconcile_delivering(self.path, self.client, now=now+offset, timeout_seconds=1)
        with mock.patch.dict(os.environ, COCODB_ZOMBIE_IDLE_SECONDS='10', COCODB_RECONCILE_SAMPLE_SECONDS='3'):
            self.assertEqual(len(tick(0)['pending_confirmation']), 1)
            before['last_error'] = 'zombie_active: HAPI idle observation'
            session['backgroundTaskCount'] = 1
            self.assertEqual(tick(3)['pending_confirmation'], [])
            self.assert_unchanged(before)
            session['backgroundTaskCount'] = 0
            session['updatedAt'] = now+4
            self.assertEqual(tick(4)['converged'], [])
            self.assertEqual(len(tick(14)['pending_confirmation']), 1)
            self.assertEqual(tick(16)['converged'], [])
            self.assertEqual(tick(17)['converged'][0]['category'], 'zombie_active')

    def test_running_missing_session_is_confirmed_twice_and_aggregated(self):
        for ident in ('one', 'two'):
            self.op(ident, state='running', sid=ident)
        self.client.get.side_effect = hapi.HapiError('not found', code='hapi_session_not_found')
        first = self.converge()
        self.assertEqual(len(first['pending_confirmation']), 2)
        self.assertEqual(first['converged'], [])
        result = hapi.reconcile_delivering(self.path, self.client, now=2060)
        self.assertEqual(result['alerts']['no_session']['count'], 2)
        self.assertEqual(result['alerts']['no_session']['operation_ids'], ['one', 'two'])
        self.assertEqual(result['alerts']['no_session']['task_refs'], ['repo#1'])
        self.assertEqual([row['state'] for row in result['converged']], ['unknown', 'unknown'])

    def test_stale_ready_reclaims_only_orphans_and_preserves_root_held_42(self):
        self.op('parked', state='running')
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET task_ref='repo#42',work_item_id='owner',kind='owner',owner_epoch=6 "
                         "WHERE operation_id='parked'")
            for task, operation, updated in (('repo#1','lost',1), ('repo#2','fresh',1999),
                                              ('repo#3','assigned',1), ('repo#42','parked',1)):
                conn.execute("INSERT INTO owner_slots (task_ref,owner_epoch,current_operation_id,current_hapi_session_id,status,updated_at) "
                             "VALUES (?,6,?,'session','ready',?)", (task, operation, updated))
            conn.execute("INSERT INTO owner_instances (task_ref,owner_epoch,operation_id,started_at,hapi_session_id,credential_hash) "
                         "VALUES ('repo#1',6,'lost',1,'session','old-credential')")
            conn.execute("INSERT INTO owner_assignments (ticket_id,assignment_id,task_ref,owner_epoch,state) "
                         "VALUES ('ticket','assignment','repo#3',6,'active')")
            conn.execute("INSERT INTO holds VALUES ('repo#42','owner',1,1,1,'park')")
            conn.execute("INSERT INTO owner_admission_intents (task_ref,slot_role,ticket_id,assignment_id,input_id,request_sha256,"
                         "start_json,mode,pool,state,operation_id,queued_at,lease_until,updated_at) "
                         "VALUES ('repo#1','owner','ticket','assignment','input','sha','{}','single_opus','claude','reserved','lost',1,2,1)")
            conn.execute("INSERT INTO worktree_leases (lease_id,repo_id,repo,worktree_path,branch,task_ref,work_item_id,"
                         "operation_id,actor_kind,owner_epoch,status,created_at,updated_at) "
                         "VALUES ('orphan','repo','repo','/isolated/work','branch','repo#1','owner','lost','owner',6,'active',1,1)")
        before = journal.operation(self.path, 'parked')
        with journal.connect(self.path) as conn:
            held_slot = dict(conn.execute("SELECT * FROM owner_slots WHERE task_ref='repo#42'").fetchone())
            held = dict(conn.execute("SELECT * FROM holds WHERE task_ref='repo#42'").fetchone())
        result = self.converge(stale_ready_seconds=100)
        self.assertEqual(result['alerts']['stale_ready']['operation_ids'], ['lost'])
        self.assertEqual(result['alerts']['stale_ready']['count'], 1)
        self.assertEqual([row['operation_id'] for row in result['skipped_held']], ['parked'])
        with journal.connect(self.path) as conn:
            slots = {row['task_ref']: dict(row) for row in conn.execute('SELECT * FROM owner_slots')}
            self.assertEqual(slots['repo#1']['status'], 'stopped')
            self.assertEqual(slots['repo#2']['status'], 'ready')
            self.assertEqual(slots['repo#3']['status'], 'ready')
            self.assertEqual(slots['repo#42'], held_slot)
            self.assertEqual(dict(conn.execute("SELECT * FROM holds WHERE task_ref='repo#42'").fetchone()), held)
            instance = conn.execute("SELECT * FROM owner_instances WHERE task_ref='repo#1'").fetchone()
            self.assertIsNone(instance['credential_hash'])
            self.assertEqual(instance['ended_at'], 2000)
            intent = conn.execute("SELECT * FROM owner_admission_intents WHERE task_ref='repo#1'").fetchone()
            self.assertIsNone(intent['lease_until'])
            self.assertEqual(intent['state'], 'held')
            self.assertEqual(conn.execute("SELECT status FROM worktree_leases WHERE lease_id='orphan'").fetchone()[0], 'unknown')
            self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], 21)
        self.assert_unchanged(before)
        self.client.get.assert_not_called()
        self.assertEqual(self.converge(stale_ready_seconds=100)['alerts']['stale_ready']['count'], 0)

    def test_racing_result_new_hold_and_progress_are_not_overwritten(self):
        for change in ('terminal', 'root_hold', 'item_hold', 'progress'):
            ident = change
            self.op(ident)
            def race(endpoint):
                if change == 'terminal':
                    journal.update_operation(self.path, ident, 'completed')
                elif change == 'progress':
                    journal.update_operation(self.path, ident, 'running')
                else:
                    with journal.transaction(self.path) as conn:
                        conn.execute('UPDATE operations SET slot_id=? WHERE operation_id=?',
                                     ('raced-' + ident, ident))
                    self.hold('owner' if change == 'root_hold' else ident)
                return {'session': {'active': False, 'thinking': False}}
            self.client.get.side_effect = race
            with mock.patch('bridge.hapi.inspect', return_value={'completed': True, 'assistant_text': 'reply'}):
                receipt = self.converge()
            self.assertEqual(receipt['converged'], [])
            key = 'skipped_held' if 'hold' in change else 'skipped_changed'
            self.assertEqual(len(receipt[key]), 1)
            if 'hold' in change:
                self.assertEqual(receipt['skipped_held'][0]['stage'], 'final')
                self.assertEqual(receipt['skipped_held'][0]['slot_id'], 'raced-' + ident)
                self.assertEqual(receipt['skipped_held'][0]['age_seconds'], 1999)
            with journal.transaction(self.path) as conn:
                conn.execute('DELETE FROM holds')
                conn.execute('DELETE FROM operations')
        self.assertEqual(self.audits('delivering_timeout'), [])

    def test_timeout_cli_and_readonly_alert(self):
        before = self.op()
        with mock.patch.dict(os.environ, COCODB_JOURNAL=str(self.path)), \
             mock.patch('bridge.hapi.Client', return_value=self.client), \
             mock.patch('bridge.hapi.time.time', return_value=2000) as clock, \
             mock.patch('builtins.print') as output:
            self.assertEqual(cli.main(['reconcile-delivering', '--timeout-seconds', '50']), 0)
            self.assertEqual(json.loads(output.call_args.args[0])['converged'], [])
            clock.return_value = 2060
            self.assertEqual(cli.main(['reconcile-delivering', '--timeout-seconds', '50']), 0)
        self.assertEqual(json.loads(output.call_args.args[0])['converged'][0]['state'], 'unknown')
        before = self.op('held')
        self.hold()
        listed = hapi.operations(self.path, live=True)
        self.assertIsNone(listed[0]['alert'])  # Age alone is not a proved delivery blockage (and the task is held).
        self.assert_unchanged(before)

    def test_quota_excludes_every_shared_terminal_state_for_both_pools(self):
        for runtime, evaluator, key in (('claude', quota.evaluate_quota, 'active_opus_owners'),
                                        ('agy', quota.evaluate_agy_quota, 'active_neon_owners')):
            self.op(runtime, state='running')
            with journal.transaction(self.path) as conn:
                conn.execute('''INSERT INTO owner_slots
                    (task_ref,owner_epoch,current_operation_id,status,updated_at)
                    VALUES (?,1,?,'ready',1)''', (runtime, runtime))
                conn.execute('''INSERT INTO owner_instances
                    (task_ref,owner_epoch,operation_id,started_at,runtime) VALUES (?,1,?,1,?)''',
                    (runtime, runtime, runtime))
            self.assertEqual(evaluator(self.path, update_modes=False)[key], 1)
            for state in journal.TERMINAL_STATES:
                journal.update_operation(self.path, runtime, state)
                self.assertEqual(evaluator(self.path, update_modes=False)[key], 0, (runtime, state))
            with mock.patch.object(journal, 'TERMINAL_STATES', ('custom_terminal',)):
                journal.update_operation(self.path, runtime, 'custom_terminal')
                self.assertEqual(evaluator(self.path, update_modes=False)[key], 0)
        self.assertIn('TERMINAL_STATES', source_inspect.getsource(journal._update_operation))
        source = source_inspect.getsource(quota.active_owner_slots)
        self.assertIn('journal.TERMINAL_STATES', source)
        self.assertNotIn("o.state='spawn_failed'", source)
        for snapshot in (quota._snapshot, quota._agy_snapshot):
            source = source_inspect.getsource(snapshot)
            self.assertIn('active_owner_slots(', source)
            self.assertNotIn("o.state='spawn_failed'", source)


if __name__ == '__main__':
    unittest.main()
