"""Private control-plane operator takeover; no model or socket service required."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import time
from unittest import mock
import unittest

from bridge import bridge_daemon, cli, core_admin, daemon_client, hapi, journal, owner, quota, task_lifecycle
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

    def snapshot(self, tables):
        with journal.connect(self.path) as conn:
            return {table: [tuple(row) for row in conn.execute(f'SELECT * FROM {table}')]
                    for table in tables}

    def pending_legacy_upgrade(self):
        actor = self.actor(60, neon=True, ready=True)
        worker = self.worker(actor)
        journal.finish_operation(self.path, worker, 'result_received', 'completed fix', ['evidence:fix'])
        request = self.request(task_ref=actor['task_ref'], request_id='p10-f3e-60-takeover-v1')
        with journal.transaction(self.path) as conn:
            config = json.loads(conn.execute('SELECT start_json FROM owner_modes').fetchone()[0])
            self.assertIn('input_id', config)
            config['contract_revision'] = 'p10-v1'
            conn.execute('UPDATE owner_modes SET start_json=?', (json.dumps(config),))
            conn.execute("UPDATE operations SET request_fingerprint=? WHERE task_ref=? AND kind='owner'",
                         (hashlib.sha256((actor['task_ref'] + '1p10-v1').encode()).hexdigest(), actor['task_ref']))
        with mock.patch.object(owner, '_start', side_effect=RuntimeError('interrupted')):
            with self.assertRaisesRegex(RuntimeError, 'interrupted'):
                self.upgrade(request)
        with journal.connect(self.path) as conn:
            mode = conn.execute('SELECT * FROM owner_modes').fetchone()
            self.assertEqual((mode['owner_mode'], mode['upgraded'], mode['upgrade_reason'],
                              mode['upgrade_state']), ('dual_opus_neon', 1, 'operator_upgrade', 'provisioning'))
            self.assertEqual(owner._slot(conn, actor['task_ref'], 'secondary_owner')['owner_epoch'], 1)
            self.assertIsNone(owner._slot(conn, actor['task_ref']))
            self.assertEqual(journal.current_epoch(conn, actor['task_ref'], 'owner'), 2)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_quota_queue').fetchone()[0], 0)
            audit = json.loads(conn.execute("SELECT payload_json FROM owner_events WHERE kind='operator_upgrade'").fetchone()[0])
            self.assertEqual(audit['outcome'], 'provisioning')
        return request

    def test_legacy_pending_gap_held_admits_once_then_continues_through_quota(self):
        request = self.pending_legacy_upgrade()
        ref = request['task_ref']
        journal.set_hold(self.path, ref, 'owner', True, 1, 'park:1')
        quota.record_signal(self.path, 'claude', 70)
        tables = ('secondary_owner_slots', 'owner_instances', 'owner_epochs', 'owner_assignments', 'owner_inputs',
                  'operations', 'worktree_leases', 'worker_outbox')
        before = self.snapshot(tables)
        with mock.patch.object(self.client, 'post', wraps=self.client.post) as post, \
                mock.patch.object(self.client, 'post_with_raw', wraps=self.client.post_with_raw) as spawn:
            first = self.upgrade(request)
            self.assertEqual(first['status'], 'quota_queued')
            self.assertEqual(first['reason'], 'main_reserve')
            self.assertEqual(first['quota']['owner_capacity_remaining_pct'], 0)
            self.assertTrue(first['duplicate'])
            queued = self.snapshot(('owner_quota_queue', 'owner_events', 'owner_modes'))
            self.assertEqual(self.upgrade(request), first)
            owner.drain_quota_queue(self.path, self.client, self.resolver)
            self.assertEqual(self.snapshot(tables), before)
            self.assertEqual(self.snapshot(('owner_quota_queue', 'owner_events', 'owner_modes')), queued)
            post.assert_not_called()
            spawn.assert_not_called()
        journal.set_hold(self.path, ref, 'owner', False, 2, 'continue:2')
        self.assertEqual(self.upgrade(request), first)
        self.assertEqual(self.snapshot(tables), before)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])
        quota.record_signal(self.path, 'claude', 0)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        self.assertEqual(self.upgrade(request)['status'], 'created')
        with journal.connect(self.path) as conn:
            for kind in ('operator_upgrade', 'owner_upgraded'):
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_events WHERE kind=?', (kind,)).fetchone()[0], 1)
            self.assertEqual(json.loads(conn.execute('SELECT start_json FROM owner_modes').fetchone()[0])['contract_revision'], 'p10-v1')

    def test_legacy_pending_held_without_queue_retries_after_continue(self):
        request = self.pending_legacy_upgrade()
        ref = request['task_ref']
        journal.set_hold(self.path, ref, 'owner', True, 1, 'park:1')
        with mock.patch.object(self.client, 'post', wraps=self.client.post) as post, \
                mock.patch.object(self.client, 'post_with_raw', wraps=self.client.post_with_raw) as spawn:
            result = self.upgrade(request)
            self.assertEqual((result['status'], result['reason']), ('held', 'root_held'))
            self.assertEqual(self.upgrade(request), result)
            post.assert_not_called()
            spawn.assert_not_called()
        journal.set_hold(self.path, ref, 'owner', False, 2, 'continue:2')
        quota.record_signal(self.path, 'claude', 70)
        self.assertEqual(self.upgrade(request)['reason'], 'main_reserve')
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])

    def test_pending_retry_creates_primary_and_unknown_spawn_stays_occupied(self):
        request = self.pending_legacy_upgrade()
        with mock.patch.object(self.client, 'post_with_raw', side_effect=hapi.HapiError('disconnect', unknown=True)) as spawn:
            first = self.upgrade(request)
            self.assertEqual(first['status'], 'spawn_unknown')
            self.assertEqual(self.upgrade(request), first)
            spawn.assert_called_once()
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, request['task_ref'])['status'], 'unknown')

    def test_pending_retry_creates_primary_once(self):
        request = self.pending_legacy_upgrade()
        before = self.snapshot(('worktree_leases', 'worker_outbox'))
        with journal.connect(self.path) as conn:
            original_json = conn.execute('SELECT start_json FROM owner_modes').fetchone()[0]
        first = self.upgrade(request)
        self.assertEqual(first['status'], 'created')
        self.assertTrue(first['duplicate'])
        self.assertEqual(self.upgrade(request), first)
        self.assert_revision(request['task_ref'], 'p10-v1')
        # Reconciliation updates upgrade state, but never rewrites restart identity.
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT start_json FROM owner_modes').fetchone()[0], original_json)
        for table in ('worktree_leases', 'worker_outbox'):
            self.assertEqual(self.snapshot((table,))[table], before[table])
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])

    def test_fresh_operator_upgrade_while_held_never_executes(self):
        actor = self.actor(neon=True, ready=True)
        journal.set_hold(self.path, actor['task_ref'], 'owner', True, 1, 'park:1')
        with mock.patch.object(self.client, 'post', wraps=self.client.post) as post, \
                mock.patch.object(self.client, 'post_with_raw', wraps=self.client.post_with_raw) as spawn:
            self.assertEqual(self.upgrade()['reason'], 'root_held')
            self.assertEqual(self.upgrade()['reason'], 'root_held')
            post.assert_not_called()
            spawn.assert_not_called()
        journal.set_hold(self.path, actor['task_ref'], 'owner', False, 2, 'continue:2')
        self.assertEqual(self.upgrade()['status'], 'created')

    def test_pending_legacy_gap_terminal_or_unverified_cannot_resume(self):
        request = self.pending_legacy_upgrade()
        tables = ('owner_modes', 'owner_slots', 'secondary_owner_slots', 'owner_events',
                  'owner_quota_queue', 'operations', 'worktree_leases', 'worker_outbox')
        before = self.snapshot(tables)
        task_lifecycle.observe(self.path, request['task_ref'], 'unknown')
        with mock.patch('bridge.issue_tree.api', return_value={'state': 'unknown'}):
            self.assertEqual(self.upgrade(request)['reason'], 'github_unverified')
        self.assertEqual(self.snapshot(tables), before)
        task_lifecycle.observe(self.path, request['task_ref'], 'closed')
        before = self.snapshot(tables)
        with mock.patch.object(self.client, 'post', wraps=self.client.post) as post, \
                mock.patch.object(self.client, 'post_with_raw', wraps=self.client.post_with_raw) as spawn:
            self.assertEqual(self.upgrade(request)['reason'], 'task_terminal')
            owner.drain_quota_queue(self.path, self.client, self.resolver)
            post.assert_not_called()
            spawn.assert_not_called()
        self.assertEqual(self.snapshot(tables), before)

    def test_invalid_successor_rejects_before_demotion_or_config_write(self):
        self.actor(neon=True, ready=True)
        tables = ('owner_modes', 'owner_slots', 'secondary_owner_slots', 'owner_events',
                  'owner_instances', 'owner_assignments', 'owner_inputs', 'owner_quota_queue', 'operations')
        with journal.connect(self.path) as conn:
            original = json.loads(conn.execute('SELECT start_json FROM owner_modes').fetchone()[0])
            fence = journal.current_epoch(conn, 'org/repo#1', 'owner')
        invalid = [('contract_revision', 'p10-v2', 'contract_revision_incompatible'),
                   ('input_id', None, 'input_id is required'),
                   ('assignment_id', None, 'assignment_id is required'),
                   ('machine_id', '', 'machine_id is required'),
                   ('facts_ref', [1], 'facts_ref must be string array')]
        for name, value, error in invalid:
            with self.subTest(name=name):
                config = dict(original)
                if value is None:
                    config.pop(name)
                else:
                    config[name] = value
                with journal.transaction(self.path) as conn:
                    conn.execute('UPDATE owner_modes SET start_json=?', (json.dumps(config),))
                before = self.snapshot(tables)
                with mock.patch.object(owner, '_start') as start:
                    with self.assertRaisesRegex(ValueError, error):
                        self.upgrade()
                    start.assert_not_called()
                self.assertEqual(self.snapshot(tables), before)
                with journal.connect(self.path) as conn:
                    self.assertEqual(journal.current_epoch(conn, 'org/repo#1', 'owner'), fence)

    def test_legacy_revision_starts_both_runtimes(self):
        for number, mode in ((1, 'single_opus'), (2, 'single_neon')):
            with self.subTest(mode=mode):
                data = fixtures.start_input(task_ref=f'org/repo#{number}', owner_mode=mode,
                                            assignment_id=f'alias-{number}', input_id=f'alias-{number}',
                                            contract_revision='p10-v1',
                                            tier='neon' if number == 2 else 'opus')
                self.assertEqual(owner.start(self.path, data, self.client, self.resolver)['status'], 'created')

    def revision_input(self, number, pool):
        return fixtures.start_input(task_ref=f'org/repo#{number}',
            assignment_id=f'alias-{number}', input_id=f'alias-{number}',
            source_event_id=f'alias-event-{number}', contract_revision='p10-v1',
            owner_mode='single_neon' if pool == 'agy' else 'single_opus',
            runtime=pool, tier='neon' if pool == 'agy' else 'opus', slot_role='owner')

    def assert_revision(self, ref, revision, queued=False):
        with journal.connect(self.path) as conn:
            mode = conn.execute('SELECT start_json FROM owner_modes WHERE task_ref=?', (ref,)).fetchone()
            if mode:
                self.assertEqual(json.loads(mode[0])['contract_revision'], revision)
            if queued:
                row = conn.execute('SELECT start_json FROM owner_quota_queue WHERE task_ref=?', (ref,)).fetchone()
                self.assertEqual(json.loads(row[0])['contract_revision'], revision)
            else:
                operations = conn.execute("SELECT owner_epoch,request_fingerprint FROM operations "
                                          "WHERE task_ref=? AND kind='owner' AND slot_id NOT LIKE '%:secondary'", (ref,)).fetchall()
                self.assertTrue(operations)
                for row in operations:
                    self.assertEqual(row['request_fingerprint'],
                        hashlib.sha256((ref + str(row['owner_epoch']) + revision).encode()).hexdigest())

    def test_new_alias_runtime_is_server_canonical_and_retry_stable(self):
        for number, pool in ((1, 'claude'), (2, 'agy')):
            with self.subTest(pool=pool):
                data = self.revision_input(number, pool)
                first = owner.start(self.path, data, self.client, self.resolver)
                self.assertEqual(first['status'], 'created')
                self.assert_revision(data['task_ref'], 'p9-e1')
                before = self.snapshot(('owner_modes', 'operations', 'owner_epochs'))
                for revision in ('p9-e1', 'p10-v1'):
                    retry = owner.start(self.path, dict(data, contract_revision=revision), self.client, self.resolver)
                    self.assertEqual(retry['operation_id'], first['operation_id'])
                self.assertEqual(self.snapshot(('owner_modes', 'operations', 'owner_epochs')), before)
        self.assertEqual(len(self.client.spawns), 2)

    def test_new_alias_quota_is_server_canonical_and_retry_stable(self):
        quota.record_signal(self.path, 'claude', limited=True, reset_at=time.time() + 1800)
        self.exhaust(1800)
        for number, pool in ((1, 'claude'), (2, 'agy')):
            with self.subTest(pool=pool):
                data = self.revision_input(number, pool)
                self.assertEqual(owner.start(self.path, data, self.client, self.resolver)['status'], 'quota_queued')
                self.assert_revision(data['task_ref'], 'p9-e1', queued=True)
                before = self.snapshot(('owner_modes', 'owner_quota_queue', 'operations', 'owner_epochs'))
                for revision in ('p9-e1', 'p10-v1'):
                    self.assertEqual(owner.start(self.path, dict(data, contract_revision=revision), self.client, self.resolver)['status'], 'quota_queued')
                self.assertEqual(self.snapshot(('owner_modes', 'owner_quota_queue', 'operations', 'owner_epochs')), before)
        quota.record_signal(self.path, 'claude', 0)
        self.recover()
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE claude_quota_signals SET reset_at=0 WHERE limited=1')
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        for number in (1, 2):
            self.assert_revision(f'org/repo#{number}', 'p9-e1')
        self.assertEqual(len(self.client.spawns), 2)

    def test_direct_internal_start_and_quota_admission_cannot_select_revision(self):
        for number, pool in ((1, 'claude'), (2, 'agy')):
            data = self.revision_input(number, pool)
            self.assertEqual(owner._start(self.path, data, self.client, self.resolver)['status'], 'created')
            self.assert_revision(data['task_ref'], 'p9-e1')
        quota.record_signal(self.path, 'claude', limited=True, reset_at=time.time() + 1800)
        self.exhaust(1800)
        for number, pool in ((3, 'claude'), (4, 'agy')):
            data = self.revision_input(number, pool)
            with journal.transaction(self.path) as conn:
                self.assertEqual(quota.admit(conn, data, pool)['status'], 'quota_queued')
            self.assert_revision(data['task_ref'], 'p9-e1', queued=True)
            before = self.snapshot(('owner_quota_queue',))
            with journal.transaction(self.path) as conn:
                quota.admit(conn, dict(data, contract_revision='p9-e1'), pool)
            self.assertEqual(self.snapshot(('owner_quota_queue',)), before)

    def test_unknown_revision_rejects_before_any_intake_changes(self):
        tables = ('owner_modes', 'owner_slots', 'owner_events', 'owner_quota_queue', 'operations', 'owner_epochs')
        data = dict(self.revision_input(1, 'claude'), contract_revision='p10-v2')
        before = self.snapshot(tables)
        for intake in (owner.start, owner._start):
            with self.assertRaisesRegex(ValueError, 'contract_revision_incompatible'):
                intake(self.path, data, self.client, self.resolver)
            self.assertEqual(self.snapshot(tables), before)
        with journal.transaction(self.path) as conn:
            with self.assertRaisesRegex(ValueError, 'contract_revision_incompatible'):
                quota.admit(conn, data)
        self.assertEqual(self.snapshot(tables), before)
        self.assertEqual(self.client.spawns, [])

    def assert_legacy_new_epoch(self, migration=False):
        actor = self.actor(61, ready=True)
        self.worker(actor)
        artifact = self.root / 'worker-result.py'
        artifact.write_bytes(b'completed worker result\n')
        ref = actor['task_ref']
        with journal.transaction(self.path) as conn:
            config = json.loads(conn.execute('SELECT start_json FROM owner_modes').fetchone()[0])
            config['contract_revision'] = 'p10-v1'
            conn.execute('UPDATE owner_modes SET start_json=?', (json.dumps(config),))
            conn.execute("UPDATE operations SET request_fingerprint=? WHERE kind='owner'",
                         (hashlib.sha256((ref + '1p10-v1').encode()).hexdigest(),))
        data = dict(config, runtime='claude', owner_mode='single_opus')
        stable = ('owner_modes', 'owner_instances', 'operations', 'worktree_leases', 'worker_outbox')
        before = self.snapshot(stable)
        for revision in ('p9-e1', 'p10-v1'):
            self.assertEqual(owner.start(self.path, dict(data, contract_revision=revision),
                                         self.client, self.resolver)['status'], 'attached')
        self.assertEqual(self.snapshot(stable), before)
        owner.stop(self.path, dict(task_ref=ref, ticket_id=config['ticket_id'],
            assignment_id=config['assignment_id'], scope='owner', reason='operator_replace'))
        if migration:
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE owner_slots SET status='stopped' WHERE task_ref=?", (ref,))
        old_operations = self.snapshot(('operations',))['operations']
        with journal.connect(self.path) as conn:
            old_ids = [row[0] for row in conn.execute('SELECT operation_id FROM operations')]
        replacement = dict(data, ticket_id='ticket-next', assignment_id='assignment-next',
                           input_id='input-next', source_event_id='event-next')
        if migration:
            replacement.update(migration_id='migration-next', expected_old_epoch=2)
        result = owner.start(self.path, replacement, self.client, self.resolver)
        self.assertEqual((result['status'], result['owner_epoch']), ('created', 3 if migration else 2))
        with journal.connect(self.path) as conn:
            fingerprint = conn.execute('SELECT request_fingerprint FROM operations WHERE operation_id=?',
                                       (result['operation_id'],)).fetchone()[0]
            self.assertEqual(fingerprint, hashlib.sha256(
                (ref + str(result['owner_epoch']) + 'p9-e1').encode()).hexdigest())
            self.assertEqual([tuple(conn.execute('SELECT * FROM operations WHERE operation_id=?',
                                                 (op,)).fetchone()) for op in old_ids], old_operations)
        for table in ('owner_modes', 'worktree_leases', 'worker_outbox'):
            self.assertEqual(self.snapshot((table,))[table], before[table])
        self.assertEqual(artifact.read_bytes(), b'completed worker result\n')
        self.assertEqual([spawn['agent'] for spawn in self.client.spawns], ['claude', 'claude'])

    def test_legacy_replace_new_epoch_is_canonical_without_rewriting_history(self):
        self.assert_legacy_new_epoch()

    def test_legacy_stopped_migration_new_epoch_is_canonical_without_rewriting_history(self):
        self.assert_legacy_new_epoch(migration=True)

    def test_queue_identity_uses_server_lane_and_wrong_runtime_rejects_before_writes(self):
        quota.record_signal(self.path, 'claude', 70)
        data = self.revision_input(61, 'claude')
        self.assertEqual(owner.start(self.path, data, self.client, self.resolver)['status'], 'quota_queued')
        with journal.transaction(self.path) as conn:
            queued = json.loads(conn.execute('SELECT start_json FROM owner_quota_queue').fetchone()[0])
            queued['contract_revision'] = 'p10-v1'
            conn.execute('UPDATE owner_quota_queue SET start_json=?', (json.dumps(queued),))
            unrelated = dict(queued, runtime='agy', slot_role='secondary_owner', contract_revision='p9-e1')
            conn.execute("INSERT INTO owner_quota_queue(task_ref,start_json,reason,queued_at,pool) VALUES (?,?,?,?,'agy')",
                         (data['task_ref'], json.dumps(unrelated), 'five_hour_limited', time.time()))
        tables = ('owner_modes', 'owner_quota_queue', 'owner_slots', 'secondary_owner_slots',
                  'owner_events', 'owner_instances', 'owner_epochs', 'operations', 'owner_inputs',
                  'owner_assignments', 'worktree_leases', 'worker_outbox')
        before = self.snapshot(tables)
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._service_start(conn, data)['contract_revision'], 'p10-v1')
            # The explicit internal admission pool also cannot select the unrelated row.
            with self.assertRaisesRegex(ValueError, 'owner_runtime_mismatch'):
                owner._service_start(conn, dict(data, runtime='agy'), pool='agy')
        wrong = dict(data, runtime='agy', tier='neon')
        for intake in (owner.start, owner._start):
            with self.assertRaisesRegex(ValueError, 'owner_runtime_mismatch'):
                intake(self.path, wrong, self.client, self.resolver)
            self.assertEqual(self.snapshot(tables), before)
        with journal.transaction(self.path) as conn:
            with self.assertRaisesRegex(ValueError, 'owner_runtime_mismatch'):
                quota.admit(conn, wrong, 'agy')
        # Without a mode row, the persisted primary queue still owns its lane.
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM owner_modes')
            self.assertEqual(owner._service_start(conn, data)['contract_revision'], 'p10-v1')
            with self.assertRaisesRegex(ValueError, 'owner_runtime_mismatch'):
                owner._service_start(conn, wrong)
            with self.assertRaisesRegex(ValueError, 'owner_runtime_mismatch'):
                quota.admit(conn, wrong, 'agy')
        self.assertEqual(self.snapshot(('owner_quota_queue',))['owner_quota_queue'], before['owner_quota_queue'])
        self.assertEqual(self.client.spawns, [])

    def test_durable_legacy_60_queue_replay_gates_and_recovery_keep_identity(self):
        request = self.pending_legacy_upgrade()
        ref = request['task_ref']
        quota.record_signal(self.path, 'claude', 70)
        first = self.upgrade(request)
        self.assertEqual(first['status'], 'quota_queued')
        with journal.connect(self.path) as conn:
            queued = json.loads(conn.execute('SELECT start_json FROM owner_quota_queue').fetchone()[0])
            self.assertEqual(queued['contract_revision'], 'p10-v1')
            self.assertFalse(journal.root_held(conn, ref))
            original_json = conn.execute('SELECT start_json FROM owner_modes').fetchone()[0]
            original_fingerprints = [tuple(row) for row in conn.execute(
                'SELECT operation_id,request_fingerprint FROM operations')]
        tables = ('owner_modes', 'owner_quota_queue', 'owner_events', 'owner_epochs', 'owner_slots',
                  'secondary_owner_slots', 'owner_instances', 'operations', 'worktree_leases', 'worker_outbox')
        before = self.snapshot(tables)
        with self.assertRaisesRegex(ValueError, 'owner_runtime_mismatch'):
            owner.start(self.path, dict(queued, runtime='agy', tier='neon'), self.client, self.resolver)
        self.assertEqual(self.snapshot(tables), before)
        self.assertEqual(self.upgrade(request), first)
        self.assertEqual(self.snapshot(tables), before)
        # Exhausted drain must leave the actual queued #60 shape byte-identical.
        quota.record_signal(self.path, 'claude', limited=True, reset_at=time.time() + 1800)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(self.snapshot(tables), before)
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE claude_quota_signals SET reset_at=0 WHERE limited=1')
        quota.record_signal(self.path, 'claude', 0)
        journal.set_hold(self.path, ref, 'owner', True, 1, 'park:1')
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(self.snapshot(tables), before)
        # Public aliases must select the private queue's revision while held.
        for revision in ('p9-e1', 'p10-v1'):
            retry = owner.start(self.path, dict(queued, contract_revision=revision), self.client, self.resolver)
            self.assertEqual(retry['status'], 'quota_queued')
        self.assertEqual(self.snapshot(tables), before)
        journal.set_hold(self.path, ref, 'owner', False, 2, 'continue:2')
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assert_revision(ref, 'p10-v1')
        self.assertEqual(self.upgrade(request)['status'], 'created')
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy', 'claude'])
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, ref)['owner_epoch'], 3)
            self.assertEqual(journal.current_epoch(conn, ref, 'owner'), 2)
            self.assertEqual(conn.execute('SELECT start_json FROM owner_modes').fetchone()[0], original_json)
            for operation_id, fingerprint in original_fingerprints:
                self.assertEqual(conn.execute('SELECT request_fingerprint FROM operations WHERE operation_id=?',
                                             (operation_id,)).fetchone()[0], fingerprint)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_quota_queue').fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_events WHERE kind='operator_upgrade'").fetchone()[0], 1)

    def test_durable_legacy_60_closed_queue_cannot_drain(self):
        request = self.pending_legacy_upgrade()
        quota.record_signal(self.path, 'claude', 70)
        self.assertEqual(self.upgrade(request)['status'], 'quota_queued')
        task_lifecycle.observe(self.path, request['task_ref'], 'closed')
        tables = ('owner_modes', 'owner_quota_queue', 'owner_events', 'owner_epochs', 'owner_slots',
                  'secondary_owner_slots', 'operations', 'worktree_leases', 'worker_outbox')
        before = self.snapshot(tables)
        quota.record_signal(self.path, 'claude', 0)
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(self.upgrade(request)['reason'], 'task_terminal')
        self.assertEqual(self.snapshot(tables), before)
        self.assertEqual([s['agent'] for s in self.client.spawns], ['agy'])

    def test_legacy_revision_waiting_adoption_path(self):
        # Held intake used the second historical revision equality gate.
        request = self.pending_legacy_upgrade()
        journal.set_hold(self.path, request['task_ref'], 'owner', True, 1, 'park:1')
        data = fixtures.start_input(task_ref=request['task_ref'], assignment_id='a-new', input_id='i-new',
                                    source_event_id='event-new', owner_mode='dual_opus_neon', contract_revision='p10-v1')
        self.assertEqual(owner.start(self.path, data, self.client, self.resolver)['status'], 'held')
        before = self.snapshot(('owner_modes', 'owner_events', 'owner_assignments', 'owner_inputs'))
        with self.assertRaisesRegex(ValueError, 'contract_revision_incompatible'):
            owner.start(self.path, dict(data, contract_revision='unknown'), self.client, self.resolver)
        self.assertEqual(self.snapshot(('owner_modes', 'owner_events', 'owner_assignments', 'owner_inputs')), before)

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
