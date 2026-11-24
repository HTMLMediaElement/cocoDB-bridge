"""Terminal task lifecycle is separate from Worker and Owner attempt outcomes."""
from contextlib import redirect_stdout
import io
import json
import os
from unittest import mock
import unittest

from bridge import bridge_daemon, cli, daemon_client, journal, owner, poll, quota, task_lifecycle
from bridge.issue_tree import api as github_api
import test_p10_f3e_owner_fallback as fixtures
from test_owner_e3 import delivered_input


class TerminalTasksTests(unittest.TestCase):
    setUp = fixtures.OwnerFallbackTests.setUp
    start = fixtures.OwnerFallbackTests.start
    resolver = staticmethod(fixtures.OwnerFallbackTests.resolver)
    actor = fixtures.OwnerFallbackTests.actor
    worker = fixtures.OwnerFallbackTests.worker
    exhaust = fixtures.OwnerFallbackTests.exhaust
    recover = fixtures.OwnerFallbackTests.recover

    def closed(self, ref='org/repo#1'):
        task_lifecycle.observe(self.path, ref, 'closed')

    def drain(self):
        return owner.drain_quota_queue(self.path, self.client, self.resolver)

    def cleanup(self, **data):
        return owner.cleanup_terminal(self.path, data or {'task_refs': ['org/repo#1']})

    def snapshot(self, tables):
        with journal.connect(self.path) as conn:
            return {table: [tuple(row) for row in conn.execute(f'SELECT * FROM {table}')]
                    for table in tables}

    def test_closed_ready_and_held_owner_intake_keeps_evidence_without_posts(self):
        for number, status in ((1, 'ready'), (2, 'held')):
            with self.subTest(status=status):
                actor = self.actor(number)
                ref = actor['task_ref']
                with journal.transaction(self.path) as conn:
                    conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id=? WHERE task_ref=?",
                                 (f'native-{number}', ref))
                owner.ingest(self.path, ref, 'github', 'before-close', 'queued', self.client)
                with journal.transaction(self.path) as conn:
                    conn.execute('UPDATE owner_slots SET status=? WHERE task_ref=?', (status, ref))
                    slot = dict(owner._slot(conn, ref))
                    row = owner._input(conn, ref, 1, None, None,
                                       delivered_input('held', event='held'), True)
                self.closed(ref)
                before = self.snapshot(('owner_slots', 'owner_inputs'))
                with mock.patch.object(self.client, 'post', wraps=self.client.post) as post, \
                        mock.patch('bridge.issue_tree.api', side_effect=RuntimeError('down')) as github:
                    direct = owner._deliver_one(self.path, row, dict(slot, status='ready'), self.client)
                    self.assertEqual(direct['reason'], 'task_terminal')
                    resumed = owner.resume(self.path, ref, self.client)
                    self.assertEqual((resumed['status'], resumed['reason']), ('held', 'task_terminal'))
                    self.assertEqual(owner.reconcile_inputs(self.path, ref, self.client)['reason'], 'task_terminal')
                    self.assertEqual(self.snapshot(('owner_slots', 'owner_inputs')), before)
                    result = owner.deliver(self.path, {'task_ref': ref, 'ticket_id': f't-{number}',
                        'assignment_id': f'a-{number}', 'inputs': [delivered_input()]}, self.client)
                    self.assertEqual((result['status'], result['reason']), ('held', 'task_terminal'))
                    self.assertEqual(result['receipts'][0]['state'], 'held')
                    ingested = owner.ingest(self.path, ref, 'github', 'after-close', 'new input', self.client)
                    self.assertEqual((ingested['status'], ingested['reason']), ('held', 'task_terminal'))
                    self.assertEqual(ingested['receipt']['state'], 'held')
                    post.assert_not_called()
                    github.assert_not_called()

    def test_worker_finishing_after_close_is_retained_without_waking_owner(self):
        actor = self.actor(ready=True)
        worker = self.worker(actor)
        self.closed()
        journal.finish_operation(self.path, worker, 'result_received', 'completed after close', ['result:1'])
        before = self.snapshot(('operations', 'worker_outbox', 'worktree_leases'))
        for state in ({'state': 'open'}, RuntimeError('down')):
            with mock.patch('bridge.issue_tree.api', side_effect=state if isinstance(state, Exception) else None,
                            return_value=state) as github, \
                    mock.patch.object(self.client, 'post', wraps=self.client.post) as post:
                result = owner.flush_worker(self.path, worker, self.client)
                self.assertEqual((result['status'], result['reason']), ('held', 'task_terminal'))
                owner.resume(self.path, actor['task_ref'], self.client)
                github.assert_not_called()
                post.assert_not_called()
        self.assertEqual(self.snapshot(('operations', 'worker_outbox', 'worktree_leases')), before)
        with journal.connect(self.path) as conn:
            payload = json.loads(conn.execute('SELECT payload_json FROM worker_outbox').fetchone()[0])
            self.assertEqual(payload['summary'], 'completed after close')
            self.assertEqual(payload['evidence_refs'], ['result:1'])
            self.assertEqual(journal.operation(self.path, worker)['state'], 'completed')

    def test_closed_fallback_worker_outbox_is_not_retargeted(self):
        actor = self.actor(neon=True, ready=True)
        worker = self.worker(actor)
        self.exhaust()
        self.drain()
        journal.finish_operation(self.path, worker, 'result_received', 'retained', ['result:1'])
        self.closed()
        before = self.snapshot(('operations', 'worker_outbox', 'owner_slots', 'secondary_owner_slots'))
        with mock.patch.object(self.client, 'post', wraps=self.client.post) as post:
            self.assertEqual(owner.flush_worker(self.path, worker, self.client)['reason'], 'task_terminal')
            post.assert_not_called()
        self.assertEqual(before, self.snapshot(('operations', 'worker_outbox', 'owner_slots', 'secondary_owner_slots')))

    def test_terminal_fallback_receipt_propagates_during_provisioning(self):
        self.actor(neon=True, ready=True)
        self.exhaust()
        with mock.patch.object(owner, '_start', side_effect=RuntimeError('interrupted')):
            with self.assertRaises(RuntimeError):
                owner._ensure_quota_fallback(self.path, 'org/repo#1', self.client, self.resolver)
        blocked = {'status': 'held', 'reason': 'task_terminal', 'task_ref': 'org/repo#1'}
        with mock.patch.object(task_lifecycle, 'gate', return_value=blocked):
            self.assertEqual(owner._ensure_quota_fallback(self.path, 'org/repo#1', self.client, self.resolver), blocked)
            self.assertEqual(self.start(neon=True), blocked)
        self.closed()
        self.assertEqual(owner._ensure_quota_fallback(self.path, 'org/repo#1', self.client, self.resolver), blocked)
        self.assertEqual(self.start(neon=True), blocked)

    def test_open_42_intake_resume_and_worker_delivery_still_execute(self):
        actor = self.actor(42, ready=True)
        worker = self.worker(actor)
        task_lifecycle.observe(self.path, actor['task_ref'], 'open')
        journal.finish_operation(self.path, worker, 'result_received', 'done')
        self.assertEqual(owner.ingest(self.path, actor['task_ref'], 'github', 'open-event',
                                     'continue', self.client)['status'], 'queued')
        self.assertEqual(owner.flush_worker(self.path, worker, self.client)['status'], 'queued')
        self.assertEqual(owner.resume(self.path, actor['task_ref'], self.client)['status'], 'delivered')

    def test_journal_terminal_blocks_drain_upgrade_and_start_without_github(self):
        self.actor(neon=True, ready=True)
        self.closed()
        self.exhaust()
        for state in ({'state': 'open'}, RuntimeError('GitHub down')):
            with mock.patch('bridge.issue_tree.api', side_effect=state if isinstance(state, Exception) else None,
                            return_value=state) as github:
                result = self.drain()
                self.assertEqual(result['held'][0]['reason'], 'task_terminal')
                self.assertEqual(self.start(neon=True)['reason'], 'task_terminal')
                self.assertEqual(owner.maybe_upgrade(self.path, 'org/repo#1', 'failed: test',
                                                    self.client, self.resolver)['reason'], 'task_terminal')
                github.assert_not_called()
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])

    def test_legacy_closed_ready_task_cannot_failover(self):
        self.actor(neon=True, ready=True)
        self.exhaust()
        with mock.patch('bridge.issue_tree.api', return_value={'state': 'closed'}) as github:
            result = self.drain()
            self.drain()
        github.assert_called_once()
        self.assertEqual(result['held'][0]['reason'], 'task_terminal')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])
        with journal.connect(self.path) as conn:
            self.assertTrue(task_lifecycle.terminal(conn, 'org/repo#1'))
            self.assertEqual(conn.execute('SELECT owner_mode FROM owner_modes').fetchone()[0], 'single_neon')

    def test_legacy_closed_queued_task_cannot_drain(self):
        self.exhaust(1800)
        self.assertEqual(self.start(neon=True)['status'], 'quota_queued')
        self.recover()
        with mock.patch('bridge.issue_tree.api', return_value={'state': 'closed'}):
            self.assertEqual(self.drain()['held'][0]['reason'], 'task_terminal')
        self.assertEqual(self.client.spawns, [])
        self.assertEqual(self.cleanup()['tasks'][0]['quota_rows_removed'], 1)
        self.assertEqual(self.cleanup()['tasks'][0]['status'], 'already_stopped')

    def test_unknown_github_is_held_and_cached_not_open_or_completed(self):
        self.actor(neon=True, ready=True)
        self.exhaust()
        with mock.patch('bridge.issue_tree.api', side_effect=RuntimeError('down')) as github:
            for _ in range(2):
                self.assertEqual(self.drain()['held'][0]['reason'], 'github_unverified')
            github.assert_called_once()
        with journal.connect(self.path) as conn:
            self.assertFalse(task_lifecycle.terminal(conn, 'org/repo#1'))
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE task_lifecycle SET verified_at=0')
        self.drain()
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])

    def test_real_github_read_path_has_timeout_and_reuses_poll_observation(self):
        with mock.patch('bridge.issue_tree.api', wraps=github_api), \
                mock.patch('bridge.task_lifecycle.subprocess.run',
                           return_value=mock.Mock(returncode=0, stdout='{"state":"closed"}')) as runner:
            self.assertEqual(task_lifecycle.gate(self.path, 'org/repo#56')['reason'], 'task_terminal')
            self.assertEqual(runner.call_args.args[0][-2:], ['api', 'repos/org/repo/issues/56'])
            self.assertEqual(runner.call_args.kwargs['timeout'], 10)
        task_lifecycle.observe(self.path, 'org/repo#42', 'open')
        with mock.patch('bridge.issue_tree.api') as api:
            self.assertIsNone(task_lifecycle.gate(self.path, 'org/repo#42'))
            api.assert_not_called()

    def test_missing_null_unknown_lifecycle_and_attempt_completion_are_not_terminal(self):
        actor = self.actor(neon=True, ready=True)
        worker = self.worker(actor)
        journal.finish_operation(self.path, worker, 'result_received', 'done')
        for value in (None, 'unknown'):
            with journal.transaction(self.path) as conn:
                conn.execute('INSERT OR REPLACE INTO task_lifecycle(task_ref,terminal_state) VALUES (?,?)',
                             ('org/repo#1', value))
                self.assertFalse(task_lifecycle.terminal(conn, 'org/repo#1'))
        self.exhaust()
        self.drain()
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        self.closed()
        with journal.connect(self.path) as conn:
            self.assertTrue(task_lifecycle.terminal(conn, 'org/repo#1'))

    def test_cancelled_owner_attempt_is_not_task_terminal(self):
        self.actor(neon=True, ready=True)
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET state='cancelled'")
        self.exhaust()
        self.drain()
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])

    def test_terminal_observed_during_resolution_prevents_spawn(self):
        self.exhaust(1800)
        self.start(neon=True)
        self.recover()
        def closing_resolver(role, tier):
            self.closed()
            return self.resolver(role, tier)
        owner.drain_quota_queue(self.path, self.client, closing_resolver)
        self.assertEqual(self.client.spawns, [])

    def test_sweep_github_failure_invalidates_cached_open(self):
        task_lifecycle.observe(self.path, 'org/repo#56', 'open')
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO project_pending VALUES ('org/repo',56,NULL)")
        with mock.patch('bridge.issue_tree.api', side_effect=RuntimeError('down')):
            self.assertIn('error', poll.sweep(self.path)[0])
        self.assertEqual(task_lifecycle.gate(self.path, 'org/repo#56')['reason'], 'github_unverified')

    def test_cleanup_fences_authority_preserves_worker_and_all_artifacts_idempotently(self):
        actor = self.actor(neon=True, ready=True)
        worker = self.worker(actor)
        journal.finish_operation(self.path, worker, 'result_received', 'done', ['artifact:fix'])
        artifact = self.root / 'worker-fix'
        artifact.write_text('preserved')
        tables = ('owner_assignments', 'worker_outbox', 'worktree_leases')
        before = self.snapshot(tables)
        with journal.connect(self.path) as conn:
            worker_before = dict(conn.execute('SELECT * FROM operations WHERE operation_id=?', (worker,)).fetchone())
        self.closed()
        result = self.cleanup()['tasks'][0]
        self.assertEqual((result['status'], result['fences'][0]['after_epoch']), ('stopped', 2))
        self.assertEqual(self.cleanup()['tasks'][0]['status'], 'already_stopped')
        self.assertEqual(before, self.snapshot(tables))
        self.assertEqual(artifact.read_text(), 'preserved')
        with journal.connect(self.path) as conn:
            self.assertEqual(dict(conn.execute('SELECT * FROM operations WHERE operation_id=?', (worker,)).fetchone()), worker_before)
            self.assertEqual(conn.execute("SELECT status FROM owner_slots").fetchone()[0], 'stopped')
            self.assertEqual(conn.execute("SELECT superseded_by_epoch FROM owner_instances").fetchone()[0], 2)
            audit = json.loads(conn.execute("SELECT payload_json FROM owner_events WHERE kind='terminal_cleanup'").fetchone()[0])
            self.assertEqual(audit['operator']['source'], 'private_control_plane')
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_events WHERE kind='terminal_cleanup'").fetchone()[0], 1)
        with self.assertRaises(ValueError):
            owner.require_owner(self.path, actor['task_ref'], 'report', credential='credential',
                                session=actor['hapi_session_id'])

    def test_scan_cleans_closed_56_preserves_open_42_and_holds_unknown(self):
        for number in (56, 42, 59):
            self.start(number, neon=True)
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='ready'")
        before = self.snapshot(('owner_slots',))['owner_slots']
        def github(endpoint, **kwargs):
            return {'state': 'closed' if endpoint.endswith('/56') else
                    'open' if endpoint.endswith('/42') else None}
        with mock.patch('bridge.issue_tree.api', side_effect=github):
            result = self.cleanup(scan=True)
        self.assertEqual({r['task_ref']: r['status'] for r in result['tasks']},
                         {'org/repo#42': 'skipped', 'org/repo#56': 'stopped', 'org/repo#59': 'held'})
        after = self.snapshot(('owner_slots',))['owner_slots']
        for ref in ('org/repo#42', 'org/repo#59'):
            self.assertEqual([row for row in before if row[0] == ref], [row for row in after if row[0] == ref])

    def test_cleanup_fences_both_roles_without_github_when_journal_terminal(self):
        owner.start(self.path, fixtures.start_input(task_ref='org/repo#1', owner_mode='dual_opus_neon'),
                    self.client, self.resolver)
        self.closed()
        with mock.patch('bridge.issue_tree.api', side_effect=RuntimeError('down')) as github:
            result = self.cleanup()['tasks'][0]
            self.assertEqual(len(result['fences']), 2)
            self.assertEqual(self.cleanup()['tasks'][0]['status'], 'already_stopped')
            github.assert_not_called()
        with journal.connect(self.path) as conn:
            for table in ('owner_slots', 'secondary_owner_slots'):
                self.assertEqual(tuple(conn.execute(f'SELECT status,owner_epoch FROM {table}').fetchone()), ('stopped', 2))

    def test_cleanup_fences_demotion_gap_and_deletes_queued_claude_takeover(self):
        self.actor(neon=True, ready=True)
        self.exhaust()
        quota.record_signal(self.path, 'claude', 70)
        self.drain()
        self.closed()
        result = self.cleanup()['tasks'][0]
        self.assertEqual(result['quota_rows_removed'], 1)
        self.assertEqual(result['fences'][0]['slot_role'], 'secondary_owner')
        quota.record_signal(self.path, 'claude', 0)
        self.drain()
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])

    def test_terminal_cli_confirms_github_closed_and_records_audit(self):
        self.start(56, neon=True)
        with mock.patch('bridge.issue_tree.api', return_value={'state': 'closed'}), \
                mock.patch('sys.stdin', io.StringIO('{"task_ref":"org/repo#56"}')), \
                redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(['owner', 'terminal', '--operator', '--json-file', '-']), 0)
        self.assertEqual(json.loads(output.getvalue())['status'], 'terminal')
        with mock.patch('sys.stdin', io.StringIO('{"task_refs":["org/repo#56"]}')), \
                redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(['owner', 'cleanup-terminal', '--operator', '--json-file', '-']), 0)
        self.assertEqual(json.loads(output.getvalue())['tasks'][0]['status'], 'stopped')
        task_lifecycle.observe(self.path, 'org/repo#56', 'open')
        with journal.connect(self.path) as conn:
            self.assertTrue(task_lifecycle.terminal(conn, 'org/repo#56'))
        for state in ({'state': 'open'}, {}):
            with mock.patch('bridge.issue_tree.api', return_value=state):
                self.assertEqual(owner.terminal(self.path, {'task_ref': 'org/repo#42'})['status'], 'held')

    def test_private_operator_auth_before_schema_writes_and_socket_planes_deny(self):
        for action in ('terminal', 'cleanup-terminal'):
            with mock.patch.dict(os.environ, COCODB_WORKER_CREDENTIAL='worker'), \
                    mock.patch.object(journal, 'connect') as connect, redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(['owner', action, '--operator', '--json-file', '-']), 1)
                connect.assert_not_called()
            for plane in ('owner', 'runner'):
                raw = json.dumps({'schema_version': daemon_client.SCHEMA,
                                  'action': 'owner.' + action.replace('-', '_'),
                                  'params': {'actor': 'operator'}, 'auth': {'actor': 'operator'}})
                self.assertEqual(bridge_daemon.handle_request(raw, plane, path=self.path)['error_code'], 'unknown_action')
        with self.assertRaisesRegex(ValueError, 'invalid_cleanup_request'):
            self.cleanup(task_refs=['org/repo#56'], actor='operator')

    def test_both_poll_closed_exits_persist_terminal_observation(self):
        with mock.patch('bridge.issue_tree.api', return_value={'state': 'closed'}):
            self.assertEqual(poll.project_state(self.path, 'org/repo', 56, [])['status'], 'closed')
            with journal.transaction(self.path) as conn:
                conn.execute("INSERT INTO project_pending VALUES ('org/repo',52,NULL)")
            self.assertEqual(poll.sweep(self.path)[0]['status'], 'closed')
        with journal.connect(self.path) as conn:
            for number in (52, 56):
                self.assertTrue(task_lifecycle.terminal(conn, f'org/repo#{number}'))

    def test_schema17_additive_migration_preserves_legacy_rows_without_inference(self):
        self.actor(neon=True, ready=True)
        tables = ('owner_slots', 'owner_instances', 'owner_assignments', 'operations')
        before = self.snapshot(tables)
        with journal.transaction(self.path) as conn:
            conn.execute('DROP TABLE task_lifecycle')
            conn.execute('PRAGMA user_version=17')
        with journal.connect(self.path, write=True) as conn:
            self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM task_lifecycle').fetchone()[0], 0)
        self.assertEqual(self.snapshot(tables), before)


if __name__ == '__main__':
    unittest.main()
