"""Long provider exhaustion hands ownership to Claude without restarting work."""

import hashlib
import json
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from bridge import journal, owner, quota
import test_p10_f3_quota as fixtures
from test_owner_e3 import delivered_input, start_input


class OwnerFallbackTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    start = fixtures.QuotaTests.start
    resolver = staticmethod(fixtures.QuotaTests.resolver)
    ordinary = fixtures.QuotaTests.ordinary
    actor = fixtures.QuotaTests.actor

    def exhaust(self, seconds=7200):
        quota.record_agy_signal(self.path, 'provider', limited=True, reset_at=time.time() + seconds)

    def recover(self):
        quota.recover_quota(self.path, 'agy', {'request_id': 'recovered', 'provenance': 'verified by operator'})

    def ready(self, task_ref='org/repo#1'):
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id='claude-native' WHERE task_ref=?",
                         (task_ref,))
            conn.execute("UPDATE owner_instances SET credential_hash=?,native_session_id='claude-native',environment_probe_passed=1 WHERE task_ref=? AND slot_role='owner'",
                         (hashlib.sha256(b'claude-secret').hexdigest(), task_ref))

    def worker(self, actor):
        actor = dict(actor, kind='owner', credential='credential', native_session_id='native')
        operation, _ = journal.start_operation(self.path, {
            'operation_id': 'worker-1', 'slot_id': 'worker-slot', 'task_ref': actor['task_ref'],
            'work_item_id': 'issue:51', 'request_fingerprint': 'worker-fingerprint',
            'machine_id': 'machine-1', 'local_id': 'worker-local'}, caller=actor)
        journal.update_operation(self.path, operation['operation_id'], state='running')
        with journal.transaction(self.path) as conn:
            conn.execute("""INSERT INTO worktree_leases
                (lease_id,repo_id,repo,worktree_path,branch,task_ref,work_item_id,operation_id,
                 actor_kind,owner_epoch,status,created_at,updated_at) VALUES
                ('lease-1','repo','/repo','/work/worker','worker-branch',?,'issue:51','worker-1',
                 'worker',1,'active',1,1)""", (actor['task_ref'],))
            conn.execute("UPDATE operations SET lease_id='lease-1' WHERE operation_id='worker-1'")
        return operation['operation_id']

    def test_real_limit_and_strict_one_hour_boundary(self):
        now = time.time()
        quota.record_agy_signal(self.path, 'estimate', 99, reset_at=now+7200)
        with journal.connect(self.path) as conn:
            self.assertFalse(quota.agy_long_exhausted(conn, now))
        quota.record_agy_signal(self.path, 'provider', limited=True, recorded_at=now, reset_at=now+3600)
        with journal.connect(self.path) as conn:
            self.assertFalse(quota.agy_long_exhausted(conn, now))
            self.assertTrue(quota.agy_long_exhausted(conn, now-1))
        self.assertEqual(self.start(neon=True)['owner_mode'], 'single_neon')
        self.assertEqual(self.client.spawns, [])

    def test_new_dispatch_sticky_recovery_and_new_tasks_default_again(self):
        self.exhaust()
        quota.record_signal(self.path, 'claude', 48.53)
        started = self.start(neon=True)
        self.assertEqual(started['owner_mode'], 'dual_opus_neon')
        self.assertEqual(started['status'], 'created')
        self.assertEqual(started['quota']['owner_capacity_remaining_pct'], 16.47)
        self.assertEqual(started['secondary_owner']['status'], 'suppressed')
        self.assertEqual(started['secondary_owner']['review_todo']['executor'], 'looper')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['claude'])
        self.assertEqual(self.start(neon=True)['status'], 'attached')
        self.recover()
        self.assertEqual(self.start(neon=True)['hapi_session_id'], started['hapi_session_id'])
        new = self.start(2, neon=True)
        self.assertEqual(new['owner_mode'], 'single_neon')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['claude', 'agy'])

    def test_claude_no_capacity_only_queues_claude(self):
        self.exhaust()
        quota.record_signal(self.path, 'claude', 70)
        result = self.start(neon=True)
        self.assertEqual((result['status'], result['reason']), ('quota_queued', 'main_reserve'))
        with journal.connect(self.path) as conn:
            self.assertEqual([r[0] for r in conn.execute('SELECT pool FROM owner_quota_queue')], ['claude'])
        self.assertEqual(self.client.spawns, [])
        quota.record_signal(self.path, 'claude', 0)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['claude'])

    def test_claude_exhaustion_is_never_bypassed(self):
        self.exhaust()
        quota.record_signal(self.path, 'claude', limited=True, reset_at=time.time()+7200)
        self.assertEqual(self.start(neon=True)['reason'], 'five_hour_limited')
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(self.client.spawns, [])

    def test_drain_syncs_agy_success_before_long_exhaustion_takeover(self):
        actor = self.actor(neon=True, ready=True)
        now = time.time()
        quota.record_agy_signal(self.path, 'provider', limited=True,
                                recorded_at=now-10, reset_at=now+7200)
        self.client.sessions[actor['hapi_session_id']]['messages'].append({
            'id': 'recovered-reply', 'createdAt': (now-1)*1000,
            'content': {'type': 'assistant', 'text': 'OK', 'model': 'gemini-4-neon-high',
                        'usage': {'input_tokens': 0, 'output_tokens': 1}}})
        with journal.connect(self.path) as conn:
            self.assertTrue(quota.agy_long_exhausted(conn))
        with mock.patch.object(owner, '_ensure_quota_fallback', wraps=owner._ensure_quota_fallback) as fallback:
            owner.drain_quota_queue(self.path, self.client, self.resolver)
        fallback.assert_not_called()
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])
        with journal.connect(self.path) as conn:
            self.assertFalse(quota.agy_long_exhausted(conn))
            self.assertEqual(conn.execute('SELECT owner_mode FROM owner_modes').fetchone()[0], 'single_neon')
            self.assertEqual(conn.execute('SELECT source FROM quota_recoveries').fetchone()[0], 'hapi_success')

    def test_claude_concurrency_cap_is_never_bypassed(self):
        self.start(1)
        self.start(2)
        self.exhaust()
        result = self.start(3, neon=True)
        self.assertEqual((result['status'], result['reason']), ('quota_queued', 'concurrency_cap'))
        self.assertEqual([s['agent'] for s in self.client.spawns], ['claude', 'claude'])

    def test_existing_agy_queue_moves_to_claude_and_stays_after_recovery(self):
        self.exhaust(1800)
        self.assertEqual(self.start(neon=True)['reason'], 'five_hour_limited')
        self.exhaust()
        quota.record_signal(self.path, 'claude', 70)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        with journal.connect(self.path) as conn:
            self.assertEqual([r[0] for r in conn.execute('SELECT pool FROM owner_quota_queue')], ['claude'])
        self.recover()
        quota.record_signal(self.path, 'claude', 0)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['claude'])

    def test_existing_dual_secondary_cannot_dispatch_or_wake_during_exhaustion(self):
        data = start_input(task_ref='org/repo#1', owner_mode='dual_opus_neon')
        started = owner.start(self.path, data, self.client, self.resolver)
        sid = started['secondary_owner']['hapi_session_id']
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE secondary_owner_slots SET status='ready',current_native_session_id='native'")
            conn.execute("UPDATE owner_instances SET credential_hash=?,native_session_id='native',environment_probe_passed=1 WHERE slot_role='secondary_owner'",
                         (hashlib.sha256(b'credential').hexdigest(),))
        actor = owner.require_owner(self.path, data['task_ref'], 'dispatch', credential='credential', session=sid)
        self.exhaust()
        with mock.patch.object(self.client, 'post', wraps=self.client.post) as post:
            for action in ('dispatch', 'hook', 'escalate'):
                with self.assertRaisesRegex(ValueError, 'owner_held'):
                    owner.require_owner(self.path, data['task_ref'], action, credential='credential', session=sid)
            # Also fence an actor authenticated before the provider limit arrived.
            with journal.connect(self.path) as conn:
                with self.assertRaisesRegex(ValueError, 'owner_held'):
                    journal.require_caller(conn, actor, data['task_ref'], 'dispatch')
            resumed = owner.resume(self.path, data['task_ref'], self.client)
            self.assertEqual(resumed['secondary_owner']['status'], 'suppressed')
            inspected = owner.inspect(self.path, {'task_ref': data['task_ref']}, self.client)
            self.assertEqual(inspected['secondary_status']['review_todo']['backend'], 'MCP')
            owner.drain_quota_queue(self.path, self.client, self.resolver)
            self.assertFalse([call for call in post.call_args_list if sid in call.args[0]])
        self.assertEqual(quota.evaluate_agy_quota(self.path)['active_neon_owners'], 0)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['claude', 'agy'])

    def test_concurrent_attached_triggers_only_upgrade_once(self):
        self.actor(neon=True, ready=True)
        self.exhaust()
        with ThreadPoolExecutor(max_workers=3) as workers:
            results = list(workers.map(lambda _: self.start(neon=True), range(3)))
        self.assertEqual({r['owner_mode'] for r in results}, {'dual_opus_neon'})
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_events WHERE kind='owner_upgraded'").fetchone()[0], 1)

    def test_admission_sync_can_discover_long_limit_before_neon_spawn(self):
        def discovered(*_args):
            self.exhaust()
            return quota.evaluate_agy_quota(self.path)
        with mock.patch.object(quota, 'sync_agy_usage', side_effect=discovered):
            result = self.start(neon=True)
        self.assertEqual(result['owner_mode'], 'dual_opus_neon')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['claude'])

    def test_interrupted_upgrade_is_reconciled_by_existing_drain(self):
        self.actor(neon=True, ready=True)
        self.exhaust()
        with mock.patch.object(owner, '_start', side_effect=RuntimeError('interrupted')):
            with self.assertRaisesRegex(RuntimeError, 'interrupted'):
                owner._ensure_quota_fallback(self.path, 'org/repo#1', self.client, self.resolver)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])

    def test_parked_interrupted_upgrade_defers_reconciliation(self):
        actor = self.actor(neon=True, ready=True)
        self.exhaust()
        with mock.patch.object(owner, '_start', side_effect=RuntimeError('interrupted')):
            with self.assertRaisesRegex(RuntimeError, 'interrupted'):
                owner._ensure_quota_fallback(self.path, actor['task_ref'], self.client, self.resolver)
        journal.set_hold(self.path, actor['task_ref'], 'owner', True, 1, 'park:1')
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(self.start(neon=True)['status'], 'held')
        with journal.connect(self.path) as conn:
            mode = dict(conn.execute('SELECT * FROM owner_modes').fetchone())
        self.assertEqual(owner.start(self.path, owner._upgrade_request(mode), self.client,
                                     self.resolver)['status'], 'held')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])
        journal.set_hold(self.path, actor['task_ref'], 'owner', False, 2, 'continue:2')
        for _ in range(2):
            owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])

    def test_parked_agy_queue_stays_neon_until_continue(self):
        self.exhaust(1800)
        self.assertEqual(self.start(neon=True)['status'], 'quota_queued')
        journal.set_hold(self.path, 'org/repo#1', 'owner', True, 1, 'park:1')
        self.exhaust()
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(self.start(neon=True)['status'], 'quota_queued')
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT owner_mode FROM owner_modes').fetchone()[0], 'single_neon')
            self.assertEqual(conn.execute('SELECT pool FROM owner_quota_queue').fetchone()[0], 'agy')
        self.assertEqual(self.client.spawns, [])
        journal.set_hold(self.path, 'org/repo#1', 'owner', False, 2, 'continue:2')
        for _ in range(2):
            owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['claude'])

    def test_cancelled_takeover_queue_is_not_revived(self):
        self.actor(neon=True, ready=True)
        self.exhaust()
        quota.record_signal(self.path, 'claude', 70)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        owner.stop(self.path, {'task_ref': 'org/repo#1', 'ticket_id': 't-1', 'assignment_id': 'a-1',
                              'scope': 'owner', 'reason': 'shutdown'})
        quota.record_signal(self.path, 'claude', 0)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])

    def test_explicitly_stopped_owner_is_not_revived(self):
        self.actor(neon=True, ready=True)
        owner.stop(self.path, {'task_ref': 'org/repo#1', 'ticket_id': 't-1', 'assignment_id': 'a-1',
                              'scope': 'owner', 'reason': 'shutdown'})
        self.exhaust()
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])

    def test_parked_attached_neon_defers_takeover_and_retains_new_inputs(self):
        actor = self.actor(neon=True, ready=True)
        worker_id = self.worker(actor)
        journal.set_hold(self.path, actor['task_ref'], 'owner', True, 1, 'park:1')
        self.exhaust()
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])
        self.assertIsNone(owner.maybe_upgrade(self.path, actor['task_ref'], owner.AGY_FALLBACK_REASON,
                                             self.client, self.resolver, explicit=True))
        with mock.patch.object(self.client, 'post', wraps=self.client.post) as post:
            self.assertEqual(owner.ingest(self.path, actor['task_ref'], 'github', 'parked-event',
                                         'new work', self.client)['status'], 'held')
            self.assertEqual(self.start(neon=True)['status'], 'held')
            post.assert_not_called()
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT owner_mode FROM owner_modes').fetchone()[0], 'single_neon')
            self.assertEqual(conn.execute("SELECT state FROM owner_inputs WHERE source_event_id='parked-event'").fetchone()[0], 'held')
            lease = tuple(conn.execute('SELECT * FROM worktree_leases').fetchone())
        journal.set_hold(self.path, actor['task_ref'], 'owner', False, 2, 'continue:2')
        for _ in range(2):
            owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        with journal.connect(self.path) as conn:
            self.assertEqual(tuple(conn.execute('SELECT * FROM worktree_leases').fetchone()), lease)
            self.assertEqual(conn.execute('SELECT state FROM operations WHERE operation_id=?', (worker_id,)).fetchone()[0], 'running')
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_events WHERE kind='owner_upgraded'").fetchone()[0], 1)

    def test_parked_fallback_queue_keeps_worker_lease_and_outbox_until_continue(self):
        actor = self.actor(neon=True, ready=True)
        worker_id = self.worker(actor)
        self.exhaust()
        quota.record_signal(self.path, 'claude', 70)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        journal.finish_operation(self.path, worker_id, 'result_received', 'completed work', ['evidence:1'])
        journal.set_hold(self.path, actor['task_ref'], 'owner', True, 1, 'park:1')
        with journal.connect(self.path) as conn:
            queued = dict(conn.execute('SELECT * FROM owner_quota_queue').fetchone())
            lease = tuple(conn.execute('SELECT * FROM worktree_leases').fetchone())
            outbox = dict(conn.execute('SELECT * FROM worker_outbox').fetchone())
        quota.record_signal(self.path, 'claude', 0)
        for _ in range(2):
            owner.drain_quota_queue(self.path, self.client, self.resolver)
        with mock.patch.object(self.client, 'post', wraps=self.client.post) as post:
            self.assertEqual(owner.start(self.path, json.loads(queued['start_json']), self.client,
                                         self.resolver)['status'], 'quota_queued')
            self.assertEqual(self.start(neon=True)['status'], 'quota_queued')
            self.assertEqual(owner.flush_worker(self.path, worker_id, self.client)['status'], 'held')
            post.assert_not_called()
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])
        with journal.connect(self.path) as conn:
            self.assertEqual(dict(conn.execute('SELECT * FROM owner_quota_queue').fetchone()), queued)
            self.assertEqual(tuple(conn.execute('SELECT * FROM worktree_leases').fetchone()), lease)
            self.assertEqual(dict(conn.execute('SELECT * FROM worker_outbox').fetchone()), outbox)
        journal.set_hold(self.path, actor['task_ref'], 'owner', False, 2, 'continue:2')
        for _ in range(2):
            owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        self.ready()
        owner.resume(self.path, actor['task_ref'], self.client)
        with journal.connect(self.path) as conn:
            self.assertEqual(tuple(conn.execute('SELECT * FROM worktree_leases').fetchone()), lease)
            current = dict(conn.execute('SELECT * FROM worker_outbox').fetchone())
            self.assertEqual((current['local_id'], current['payload_json']), (outbox['local_id'], outbox['payload_json']))
            self.assertEqual(conn.execute('SELECT state FROM operations WHERE operation_id=?', (worker_id,)).fetchone()[0], 'completed')

    def test_completed_worker_outbox_is_preserved_and_retargeted_once(self):
        actor = self.actor(neon=True, ready=True)
        worker_id = self.worker(actor)
        journal.finish_operation(self.path, worker_id, 'result_received', 'finished before exhaustion', ['result:1'])
        self.assertEqual(owner.flush_worker(self.path, worker_id, self.client)['status'], 'queued')
        before = self.client.sessions[actor['hapi_session_id']]['messages'][:]
        with journal.connect(self.path) as conn:
            original = dict(conn.execute('SELECT * FROM worker_outbox').fetchone())
        self.exhaust()
        with mock.patch.object(owner, 'resolve', self.resolver):
            self.assertEqual(owner.flush_worker(self.path, worker_id, self.client)['status'], 'held')
        self.ready()
        self.assertEqual(owner.flush_worker(self.path, worker_id, self.client)['status'], 'queued')
        self.assertEqual(owner.flush_worker(self.path, worker_id, self.client)['status'], 'invoked')
        self.assertEqual(self.client.sessions[actor['hapi_session_id']]['messages'], before)
        with journal.connect(self.path) as conn:
            outbox = conn.execute('SELECT * FROM worker_outbox').fetchone()
            self.assertEqual((outbox['local_id'], outbox['payload_json']), (original['local_id'], original['payload_json']))
            self.assertEqual(conn.execute("SELECT state FROM operations WHERE operation_id=?", (worker_id,)).fetchone()[0], 'completed')
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM operations WHERE kind='worker'").fetchone()[0], 1)

    def test_takeover_does_not_promote_stale_worker_evidence(self):
        actor = self.actor(neon=True, ready=True)
        worker_id = self.worker(actor)
        journal.finish_operation(self.path, worker_id, 'result_received', 'done')
        self.exhaust()
        owner._ensure_quota_fallback(self.path, actor['task_ref'], self.client, self.resolver)
        self.ready()
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE worker_outbox SET owner_epoch=0')
        with mock.patch.object(self.client, 'post', wraps=self.client.post) as post:
            self.assertEqual(owner.flush_worker(self.path, worker_id, self.client)['status'], 'stale_evidence')
            post.assert_not_called()

    def test_attached_late_owner_upgrades_once_and_preserves_worker_lease(self):
        actor = self.actor(neon=True, ready=True)
        worker_id = self.worker(actor)
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_inputs SET invoked_at=1')
            for number in range(3):
                item = delivered_input(f'old-{number}', event=f'old-{number}')
                row = owner._input(conn, actor['task_ref'], 1, 't-1', 'a-1', item, False)
                conn.execute("UPDATE owner_inputs SET invoked_at=1,state='turn_ended' WHERE id=?", (row['id'],))
            before_lease = tuple(conn.execute('SELECT * FROM worktree_leases').fetchone())
        self.exhaust()
        before = self.client.sessions[actor['hapi_session_id']]['messages'][:]
        with mock.patch.object(owner, 'resolve', self.resolver):
            owner.inspect(self.path, {'task_ref': actor['task_ref']}, self.client)
            owner.resume(self.path, actor['task_ref'], self.client)
            self.start(neon=True)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        self.assertEqual(self.client.sessions[actor['hapi_session_id']]['messages'], before)
        self.assertEqual(quota.evaluate_agy_quota(self.path)['active_neon_owners'], 0)
        with journal.connect(self.path) as conn:
            self.assertEqual(tuple(conn.execute('SELECT * FROM worktree_leases').fetchone()), before_lease)
            self.assertEqual(conn.execute("SELECT state,caller_slot_role FROM operations WHERE operation_id=?", (worker_id,)).fetchone()[:],
                             ('running', 'secondary_owner'))
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_events WHERE kind='owner_upgraded'").fetchone()[0], 1)
        self.ready()
        journal.finish_operation(self.path, worker_id, 'result_received', 'already completed', ['evidence:worker'])
        self.assertEqual(owner.flush_worker(self.path, worker_id, self.client)['status'], 'queued')
        self.assertEqual(owner.flush_worker(self.path, worker_id, self.client)['status'], 'invoked')
        with journal.connect(self.path) as conn:
            outbox = conn.execute('SELECT * FROM worker_outbox').fetchone()
            self.assertEqual(outbox['slot_role'], 'owner')
            self.assertEqual(outbox['local_id'], 'cocodb-worker-' + worker_id)
            self.assertEqual(json.loads(outbox['payload_json'])['summary'], 'already completed')
        self.assertEqual(self.client.sessions[actor['hapi_session_id']]['messages'], before)
        self.recover()
        owner.resume(self.path, actor['task_ref'], self.client)
        self.assertEqual(self.start(neon=True)['owner_mode'], 'dual_opus_neon')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])

    def test_stalled_owner_capacity_queue_keeps_inputs_and_worker_result(self):
        actor = self.actor(neon=True, ready=True)
        worker_id = self.worker(actor)
        self.exhaust()
        quota.record_signal(self.path, 'claude', 70)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        # New events are retained while the primary is waiting for Claude capacity.
        self.assertEqual(owner.ingest(self.path, actor['task_ref'], 'github', 'new-event', 'continue', self.client)['status'], 'held')
        self.assertEqual(self.start(neon=True)['status'], 'quota_queued')
        journal.finish_operation(self.path, worker_id, 'result_received', 'done', [])
        self.assertEqual(owner.flush_worker(self.path, worker_id, self.client)['status'], 'held')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])
        quota.record_signal(self.path, 'claude', 0)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.ready()
        owner.resume(self.path, actor['task_ref'], self.client)
        with journal.connect(self.path) as conn:
            event = conn.execute("SELECT slot_role,state FROM owner_inputs WHERE source_event_id='new-event'").fetchone()
            self.assertEqual(event[:], ('owner', 'queued'))
            self.assertEqual(conn.execute('SELECT slot_role FROM worker_outbox').fetchone()[0], 'owner')
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_assignments WHERE assignment_id='a-1'").fetchone()[0], 1)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])


if __name__ == '__main__':
    unittest.main()
