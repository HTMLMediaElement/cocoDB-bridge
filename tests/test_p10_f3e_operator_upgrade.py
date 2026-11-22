"""Private control-plane operator takeover; no model or socket service required."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import time
from unittest import mock
import unittest

from bridge import bridge_daemon, cli, core_admin, daemon_client, journal, owner, quota
import test_p10_f3e_owner_fallback as fixtures


class OperatorUpgradeTests(unittest.TestCase):
    setUp = fixtures.OwnerFallbackTests.setUp
    start = fixtures.OwnerFallbackTests.start
    resolver = staticmethod(fixtures.OwnerFallbackTests.resolver)
    actor = fixtures.OwnerFallbackTests.actor
    worker = fixtures.OwnerFallbackTests.worker
    ready = fixtures.OwnerFallbackTests.ready
    exhaust = fixtures.OwnerFallbackTests.exhaust
    recover = fixtures.OwnerFallbackTests.recover

    def request(self, **changes):
        return dict({'task_ref': 'org/repo#1', 'request_id': 'operator-59-v1',
                     'reason': 'Neon is unavailable; continue completed work', 'to': 'dual_opus_neon',
                     'handoff': {'worktree': str(self.root / 'original-worktree'),
                                 'head': 'a' * 40, 'dirty_refs': ['uncommitted:src/fix.py']}}, **changes)

    def upgrade(self, data=None):
        return owner.upgrade(self.path, data or self.request(), self.client, self.resolver)

    def test_private_os_identity_not_payload_or_flag(self):
        self.actor(neon=True, ready=True)
        for key in ('COCODB_OWNER_CREDENTIAL', 'COCODB_WORKER_CREDENTIAL', 'HAPI_SESSION_ID'):
            with self.subTest(key=key), mock.patch.dict(os.environ, {key: 'managed'}):
                with self.assertRaisesRegex(ValueError, 'operator_context_required'):
                    self.upgrade()
        self.root.chmod(0o755)
        with self.assertRaisesRegex(ValueError, 'operator_context_required'):
            self.upgrade()
        self.root.chmod(0o700)
        with mock.patch.object(core_admin.os, 'geteuid', return_value=os.geteuid() + 1):
            with self.assertRaisesRegex(ValueError, 'operator_context_required'):
                self.upgrade()
        with self.assertRaisesRegex(ValueError, 'invalid_upgrade_request'):
            self.upgrade(self.request(actor='operator'))
        link = self.root / 'journal-link'
        link.symlink_to(self.path)
        with self.assertRaisesRegex(ValueError, 'operator_context_required'):
            owner.upgrade(link, self.request(), self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])

    def test_both_socket_planes_refuse_self_declared_operator(self):
        actor = self.actor(neon=True, ready=True)
        for plane in ('owner', 'runner'):
            for auth in ({'actor': 'operator'}, dict(actor, credential='credential'),
                         {'operation_id': 'worker', 'credential': 'worker-secret'}):
                raw = json.dumps({'schema_version': daemon_client.SCHEMA, 'action': 'owner.upgrade',
                                  'params': self.request(), 'auth': auth})
                response = bridge_daemon.handle_request(raw, plane, path=self.path)
                self.assertEqual(response['error_code'], 'unknown_action')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])

    def test_success_audit_epoch_artifacts_and_explicit_handoff(self):
        actor = self.actor(neon=True, ready=True)
        worker = self.worker(actor)
        worktree = self.root / 'original-worktree'
        worktree.mkdir()
        artifact = worktree / 'fix.py'
        artifact.write_text('completed Worker artifact\n')
        journal.finish_operation(self.path, worker, 'result_received', 'completed fix', ['artifact:fix.py'])
        with journal.connect(self.path) as conn:
            before_lease = tuple(conn.execute('SELECT * FROM worktree_leases').fetchone())
            before_outbox = dict(conn.execute('SELECT * FROM worker_outbox').fetchone())
            assignment = dict(conn.execute("SELECT * FROM owner_assignments WHERE assignment_id='a-1'").fetchone())
        self.exhaust(1800)  # short exhaustion must still allow explicit operator takeover
        result = self.upgrade()
        self.assertEqual((result['status'], result['owner_epoch']), ('created', 3))
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        self.assertEqual(artifact.read_text(), 'completed Worker artifact\n')
        with self.assertRaises(ValueError):
            owner.require_owner(self.path, actor['task_ref'], 'report', credential='credential',
                                session=actor['hapi_session_id'])
        with journal.connect(self.path) as conn:
            audit = json.loads(conn.execute("SELECT payload_json FROM owner_events WHERE kind='operator_upgrade'").fetchone()[0])
            self.assertEqual((audit['before_epoch'], audit['after_epoch']), (1, 3))
            self.assertEqual(audit['operator']['source'], 'private_control_plane')
            self.assertEqual(audit['operator']['uid'], os.geteuid())
            self.assertEqual(audit['outcome'], 'created')
            self.assertEqual(tuple(conn.execute('SELECT * FROM worktree_leases').fetchone()), before_lease)
            outbox = dict(conn.execute('SELECT * FROM worker_outbox').fetchone())
            for key in ('operation_id', 'local_id', 'payload_json'):
                self.assertEqual(outbox[key], before_outbox[key])
            adopted = dict(conn.execute("SELECT * FROM owner_assignments WHERE assignment_id='a-1'").fetchone())
            for key in ('task_ref', 'ticket_id', 'assignment_id'):
                self.assertEqual(adopted[key], assignment[key])
            self.assertEqual((adopted['slot_role'], adopted['owner_epoch']), ('owner', 3))
            self.assertEqual(conn.execute("SELECT state FROM operations WHERE operation_id=?", (worker,)).fetchone()[0], 'completed')
        self.ready()
        owner.reconcile_inputs(self.path, actor['task_ref'], self.client)
        messages = self.client.sessions[result['hapi_session_id']]['messages']
        text = json.dumps(messages, ensure_ascii=False)
        for reference in (str(worktree), 'a' * 40, 'uncommitted:src/fix.py', '不要重做', 'worker-1',
                          before_outbox['local_id']):
            self.assertIn(reference, text)
        self.assertNotIn('credential', text)
        self.assertEqual(owner.flush_worker(self.path, worker, self.client)['status'], 'queued')
        self.recover()
        self.assertEqual(self.start(neon=True)['hapi_session_id'], result['hapi_session_id'])
        self.assertEqual(self.start(2, neon=True)['owner_mode'], 'single_neon')

    def test_replay_and_conflicting_request(self):
        self.actor(neon=True, ready=True)
        first = self.upgrade()
        replay = self.upgrade()
        self.assertTrue(replay.pop('duplicate'))
        self.assertEqual(replay, first)
        with self.assertRaisesRegex(ValueError, 'operator_request_conflict'):
            self.upgrade(self.request(reason='different payload'))
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_events WHERE kind='operator_upgrade'").fetchone()[0], 1)

    def test_concurrent_replay_has_one_spawn(self):
        self.actor(neon=True, ready=True)
        with ThreadPoolExecutor(max_workers=3) as pool:
            responses = list(pool.map(lambda _: self.upgrade(), range(3)))
        self.assertEqual(sum(not r.get('duplicate', False) for r in responses), 1)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])

    def test_capacity_queue_preserves_handoff_after_restart_and_recovery(self):
        self.actor(neon=True, ready=True)
        self.exhaust(1800)
        quota.record_signal(self.path, 'claude', 70)
        result = self.upgrade()
        self.assertEqual((result['status'], result['reason']), ('quota_queued', 'main_reserve'))
        self.assertEqual(self.upgrade()['status'], 'quota_queued')
        with journal.connect(self.path) as conn:
            row = conn.execute('SELECT pool,start_json FROM owner_quota_queue').fetchone()
            self.assertEqual(row['pool'], 'claude')
            self.assertIn('uncommitted:src/fix.py', row['start_json'])
            self.assertGreater(journal.current_epoch(conn, 'org/repo#1', 'owner'), 1)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])
        self.recover()
        quota.record_signal(self.path, 'claude', 0)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        self.ready()
        owner.reconcile_inputs(self.path, 'org/repo#1', self.client)
        self.assertIn('uncommitted:src/fix.py', json.dumps(self.client.sessions['session-2']['messages']))
        with journal.connect(self.path) as conn:
            audit = json.loads(conn.execute("SELECT payload_json FROM owner_events WHERE kind='operator_upgrade'").fetchone()[0])
            self.assertEqual(audit['outcome'], 'created')
            self.assertEqual(audit['after_epoch'], 3)

    def test_claude_exhausted_cannot_be_bypassed_by_operator(self):
        self.actor(neon=True, ready=True)
        quota.record_signal(self.path, 'claude', limited=True, reset_at=time.time() + 7200)
        self.assertEqual(self.upgrade()['reason'], 'five_hour_limited')
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])

    def test_clean_committed_reference_keeps_original_directory(self):
        self.actor(neon=True, ready=True)
        with journal.connect(self.path) as conn:
            original = json.loads(conn.execute('SELECT start_json FROM owner_modes').fetchone()[0])['directory']
        result = self.upgrade(self.request(handoff={'head': 'b' * 40, 'dirty_refs': []}))
        self.ready()
        owner.reconcile_inputs(self.path, 'org/repo#1', self.client)
        text = json.dumps(self.client.sessions[result['hapi_session_id']]['messages'], ensure_ascii=False)
        self.assertIn(original, text)
        self.assertIn('b' * 40, text)
        self.assertIn('不要重做', text)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])

    def test_interrupted_demotion_drains_without_restarting_worker(self):
        actor = self.actor(neon=True, ready=True)
        self.worker(actor)
        with mock.patch.object(owner, '_start', side_effect=RuntimeError('interrupted')):
            with self.assertRaisesRegex(RuntimeError, 'interrupted'):
                self.upgrade()
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        replay = self.upgrade()
        self.assertTrue(replay['duplicate'])
        self.assertEqual(replay['status'], 'created')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])

    def test_real_cli_stdin_and_auth_before_schema_write(self):
        self.actor(neon=True, ready=True)
        original = owner.upgrade
        with mock.patch.object(owner, 'upgrade', side_effect=lambda path, data: original(path, data, self.client, self.resolver)), \
                mock.patch('sys.stdin', io.StringIO(json.dumps(self.request()))), redirect_stdout(io.StringIO()) as output:
            code = cli.main(['owner', 'upgrade', '--operator', '--json-file', '-'])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(output.getvalue())['status'], 'created')
        self.root.chmod(0o755)
        with mock.patch.object(journal, 'connect') as connect, redirect_stdout(io.StringIO()) as output:
            code = cli.main(['owner', 'upgrade', '--operator', '--json-file', '-'])
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(output.getvalue())['error_code'], 'operator_context_required')
        connect.assert_not_called()

    def test_sa_shell_rejects_managed_actor_before_loading_token(self):
        self.actor(neon=True, ready=True)
        env = dict(os.environ, COCODB_WORKER_CREDENTIAL='worker',
                   COCODB_HAPI_TOKEN_FILE=str(self.root / 'missing-token'))
        result = subprocess.run([str(Path(__file__).resolve().parents[1] / 'bin/cocodb-bridge-sa'),
                                 'owner', 'upgrade', '--operator', '--json-file', '-'],
                                env=env, input=json.dumps(self.request()), text=True, capture_output=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout)['error_code'], 'operator_context_required')
        self.assertEqual(result.stderr, '')


if __name__ == '__main__':
    unittest.main()
