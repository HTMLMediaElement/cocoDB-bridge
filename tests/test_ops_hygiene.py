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
            self.assertEqual(self.converge()['converged'][0]['state'], 'unknown')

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
                result = self.converge()
                audit = result['converged'][0]
                self.assertEqual((audit['state'], audit['confirmation']), ('unknown', confirmation))
                row = journal.operation(self.path, confirmation)
                self.assertEqual(row['state'], 'unknown')
                self.assertEqual(row['finished_at'], 2000)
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
        receipt = self.converge()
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
        self.assertEqual(self.converge()['converged'][0]['state'], 'unknown')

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
             mock.patch('builtins.print') as output:
            self.assertEqual(cli.main(['reconcile-delivering', '--timeout-seconds', '50']), 0)
        self.assertEqual(json.loads(output.call_args.args[0])['converged'][0]['state'], 'unknown')
        before = self.op('held')
        self.hold()
        listed = hapi.operations(self.path, live=True)
        self.assertIn('投递超时', listed[0]['alert'])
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
