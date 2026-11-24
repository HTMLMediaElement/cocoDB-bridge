"""Idle Owner routing corrections and private mode controls."""
import json
import os
from pathlib import Path
import subprocess
import time
import unittest
from unittest import mock

from bridge import fs_helper, journal, owner, owner_broker, quota
from test_owner_e3 import TASK, start_input
import test_p10_f3_quota as fixtures


ROOT = Path(__file__).resolve().parents[1]


class OwnerModeRoutingTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    resolver = staticmethod(fixtures.QuotaTests.resolver)

    def launch(self, data):
        return owner.start(self.path, data, self.client, self.resolver)

    def seed_pending(self, data):
        with mock.patch.object(owner, '_start_slot', side_effect=RuntimeError('before reservation')):
            with self.assertRaisesRegex(RuntimeError, 'before reservation'):
                self.launch(data)

    def rows(self, table):
        with journal.connect(self.path) as conn:
            return [dict(row) for row in conn.execute(f'SELECT * FROM {table}')]

    def journal_state(self):
        tables = ('owner_modes', 'owner_admission_intents', 'owner_quota_queue', 'owner_slots',
                  'secondary_owner_slots', 'holds', 'owner_epochs', 'owner_instances', 'owner_events',
                  'owner_control_events', 'owner_inputs', 'owner_assignments', 'operations', 'worktree_leases')
        return {table: self.rows(table) for table in tables}

    def seed_legacy_agy_head(self, older_head, *, mode='single_neon', role='owner'):
        second = start_input(ticket_id='ticket-2', assignment_id='assignment-2', input_id='input-2',
                             source_event_id='gh:2', owner_mode=mode, runtime='agy', tier='neon',
                             slot_role=role, role=role)
        # Simulate a persisted second head left by earlier routing, before the
        # corresponding admission intent was recorded.
        timestamp = older_head['queued_at'] + 1
        with journal.transaction(self.path) as conn:
            conn.execute("""INSERT INTO owner_quota_queue(task_ref,pool,start_json,reason,queued_at,draining_at)
                VALUES (?,'agy',?,'concurrency_cap',?,?)""", (TASK, json.dumps(second), timestamp, time.time()))
        return second, timestamp

    def assert_route(self, row, mode, pool, role='owner'):
        payload = json.loads(row['start_json'])
        self.assertEqual(row['pool'], pool)
        self.assertEqual(row.get('mode', mode), mode)
        self.assertEqual((payload['owner_mode'], payload['runtime'], payload['tier'],
                          payload['slot_role'], payload['role']),
                         (mode, pool, 'neon' if pool == 'agy' else 'opus', role, role))
        return payload

    def test_label_changes_idle_queue_pool_by_original_key(self):
        data = start_input()
        quota.record_signal(self.path, 'operator', limited=True, reset_at=time.time() + 1000)
        self.assertEqual(self.launch(data)['status'], 'quota_queued')
        old_queue, = self.rows('owner_quota_queue')
        original, = self.rows('owner_admission_intents')
        claim = ('claude', time.time())
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_quota_queue SET draining_at=?', (claim[1],))
        with mock.patch.object(journal, '_wake_owner') as wake:
            self.seed_pending(dict(data, owner_mode='single_neon', tier='neon', labels=['owner:neon']))
        wake.assert_called_once_with(self.path)
        intent, = self.rows('owner_admission_intents')
        self.assertEqual(owner._admission_key(intent), owner._admission_key(original))
        self.assertEqual((intent['request_sha256'], intent['queued_at']),
                         (original['request_sha256'], original['queued_at']))
        self.assertEqual((intent['mode'], intent['pool'], intent['state']), ('single_neon', 'agy', 'pending'))
        self.assertEqual(json.loads(intent['start_json'])['runtime'], 'agy')
        queue, = self.rows('owner_quota_queue')
        payload = self.assert_route(queue, 'single_neon', 'agy')
        self.assertEqual(owner._admission_key(payload), owner._admission_key(json.loads(old_queue['start_json'])))
        self.assertEqual((queue['queued_at'], queue['draining_at']), (old_queue['queued_at'], None))
        mode, = self.rows('owner_modes')
        self.assertEqual((mode['owner_mode'], mode['upgraded'], mode['upgrade_reason']),
                         ('single_neon', 0, 'routing_label'))
        audit, = self.rows('owner_events')
        self.assertEqual((audit['kind'], json.loads(audit['payload_json'])), (
            'owner_mode_changed', {'before': 'single_opus', 'after': 'single_neon', 'labels': ['owner:neon']}))
        control, = [event for event in owner.events(self.path, {})['events'] if event['kind'] == 'owner_mode_changed']
        self.assertEqual((control['scope'], control['task_ref'], control['reason'], control['event_id']),
                         ('task', TASK, 'routing_label', audit['event_id']))
        stale = owner.start(self.path, json.loads(old_queue['start_json']), self.client, self.resolver, drain_claim=claim)
        self.assertEqual(stale['reason'], 'stale_admission_claim')
        result = owner.drain_quota_queue(self.path, self.client, self.resolver)['promoted']
        self.assertEqual([item['status'] for item in result], ['created'])
        self.assertEqual([spawn['agent'] for spawn in self.client.spawns], ['agy'])

    def test_same_pool_change_updates_quota_replay_and_conflicting_content_rolls_back(self):
        data = start_input()
        quota.record_signal(self.path, 'operator', limited=True, reset_at=time.time() + 1000)
        self.assertEqual(self.launch(data)['status'], 'quota_queued')
        before = self.journal_state()
        previous = before['owner_quota_queue'][0]
        dual = dict(data, owner_mode='dual_opus_neon', labels=['owner:opus'])
        with self.assertRaisesRegex(ValueError, '^quota_queue_request_conflict$'):
            self.launch(dict(dual, text='different request'))
        self.assertEqual(self.journal_state(), before)
        self.assertEqual(self.launch(dual)['status'], 'quota_queued')
        queued, = self.rows('owner_quota_queue')
        self.assertEqual((queued['pool'], queued['queued_at']), ('claude', previous['queued_at']))
        self.assertEqual(json.loads(queued['start_json'])['owner_mode'], 'dual_opus_neon')
        with journal.connect(self.path) as conn:
            self.assertFalse(owner._fallback_mode(conn, TASK))
        self.assertEqual(self.client.spawns, [])

    def test_drainer_races_route_convergence_without_losing_queue_head(self):
        data = start_input()
        quota.record_signal(self.path, 'operator', limited=True, reset_at=time.time() + 1000)
        self.assertEqual(self.launch(data)['status'], 'quota_queued')
        original, = self.rows('owner_quota_queue')
        quota.recover_quota(self.path, 'claude', {'request_id': 'resume-drain', 'provenance': 'test'})
        start = owner.start
        attempts = []

        def race(path, request, client, resolver, **kwargs):
            claimed, = self.rows('owner_quota_queue')
            self.assertIsNotNone(claimed['draining_at'])
            owner.mode_reset(path, self.reset_request())
            result = start(path, request, client, resolver, **kwargs)
            attempts.append(result)
            return result

        with mock.patch.object(owner, 'start', side_effect=race):
            receipt = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
        self.assertEqual([row['reason'] for row in attempts], ['stale_admission_claim'])
        self.assertEqual(receipt['promoted'], [])
        self.assertEqual(self.client.spawns, [])
        head, = self.rows('owner_quota_queue')
        self.assertEqual((head['pool'], head['queued_at'], head['draining_at']),
                         ('agy', original['queued_at'], None))
        self.assertEqual(owner._admission_key(json.loads(head['start_json'])), owner._admission_key(data))
        promoted = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='agy')['promoted']
        self.assertEqual([row['status'] for row in promoted], ['created'])
        self.assertEqual([spawn['agent'] for spawn in self.client.spawns], ['agy'])
        self.assertEqual(self.rows('owner_quota_queue'), [])

    def test_conflict_for_active_primary_secondary_upgraded_and_reserved(self):
        data = start_input()
        self.seed_pending(data)
        for guard in ('owner_slots', 'secondary_owner_slots', 'upgraded', 'reserved'):
            with self.subTest(guard=guard):
                with journal.transaction(self.path) as conn:
                    if guard.endswith('_slots'):
                        conn.execute(f"""INSERT INTO {guard}(task_ref,owner_epoch,status,updated_at)
                            VALUES (?,1,'provisioning',?)""", (TASK, time.time()))
                    elif guard == 'upgraded':
                        conn.execute('UPDATE owner_modes SET upgraded=1')
                    else:
                        conn.execute("UPDATE owner_admission_intents SET state='reserved'")
                before = self.journal_state()
                with self.assertRaisesRegex(ValueError, '^owner_mode_conflict$'):
                    self.launch(dict(data, owner_mode='single_neon', tier='neon'))
                self.assertEqual(self.journal_state(), before)
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM owner_slots')
                    conn.execute('DELETE FROM secondary_owner_slots')
                    conn.execute('UPDATE owner_modes SET upgraded=0')
                    conn.execute("UPDATE owner_admission_intents SET state='pending'")
        self.assertEqual(self.client.spawns, [])

    def test_fallback_depends_on_upgrade_reason(self):
        self.seed_pending(start_input(owner_mode='dual_opus_neon'))
        for reason in ('routing_label', owner.AGY_FALLBACK_REASON, owner.OPERATOR_UPGRADE_REASON):
            with self.subTest(reason=reason), journal.transaction(self.path) as conn:
                conn.execute('UPDATE owner_modes SET upgraded=1,upgrade_reason=?', (reason,))
                self.assertEqual(owner._fallback_mode(conn, TASK), reason != 'routing_label')

    def reset_request(self):
        return dict(task_ref=TASK, expected_mode='single_opus', expected_upgraded=0,
                    to='single_neon', request_id='reset-1', reason='Operator selected Neon')

    def test_reset_moves_waiting_queue_atomically_and_replays_receipt(self):
        data = start_input()
        quota.record_signal(self.path, 'operator', limited=True, reset_at=time.time() + 1000)
        self.assertEqual(self.launch(data)['status'], 'quota_queued')
        before = self.journal_state()
        original_intent, = before['owner_admission_intents']
        original_queue, = before['owner_quota_queue']
        committed = []
        request = self.reset_request()
        with mock.patch.object(journal, '_wake_owner', side_effect=lambda _: committed.append(self.journal_state())) as wake:
            self.assertEqual(owner.mode_reset(self.path, dict(request, dry_run=True))['status'], 'dry_run')
            self.assertEqual(self.journal_state(), before)
            with mock.patch.object(owner, '_mode_change_event', side_effect=RuntimeError('audit write failed')):
                with self.assertRaisesRegex(RuntimeError, 'audit write failed'):
                    owner.mode_reset(self.path, request)
            self.assertEqual(self.journal_state(), before)
            wake.assert_not_called()
            receipt = owner.mode_reset(self.path, request)
            applied = self.journal_state()
            self.assertEqual(committed, [applied])
            self.assertEqual(owner.mode_reset(self.path, request), receipt)
            self.assertEqual(self.journal_state(), applied)
            wake.assert_called_once_with(self.path)
        intent, = applied['owner_admission_intents']
        queue, = applied['owner_quota_queue']
        key = owner._admission_key(data)
        self.assertEqual(owner._admission_key(self.assert_route(queue, 'single_neon', 'agy')), key)
        self.assertEqual(owner._admission_key(self.assert_route(intent, 'single_neon', 'agy')), key)
        self.assertEqual((intent['queued_at'], intent['request_sha256']),
                         (original_intent['queued_at'], original_intent['request_sha256']))
        self.assertEqual(queue['queued_at'], original_queue['queued_at'])
        audit, = applied['owner_events']
        control, = applied['owner_control_events']
        self.assertEqual((audit['event_id'], control['event_id'], control['seq']),
                         (receipt['event_id'], receipt['event_id'], receipt['control_seq']))
        promoted = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='agy')['promoted']
        self.assertEqual([item['status'] for item in promoted], ['created'])
        self.assertEqual([spawn['agent'] for spawn in self.client.spawns], ['agy'])
        self.assertEqual(self.rows('owner_quota_queue'), [])

    def test_reset_keeps_oldest_compatible_head_and_replays_other_keys(self):
        first = start_input()
        quota.record_signal(self.path, 'operator', limited=True, reset_at=time.time() + 1000)
        self.assertEqual(self.launch(first)['status'], 'quota_queued')
        older_head, = self.rows('owner_quota_queue')
        second, later_time = self.seed_legacy_agy_head(older_head)
        third = start_input(ticket_id='ticket-3', assignment_id='assignment-3', input_id='input-3', source_event_id='gh:3')
        self.seed_pending(third)
        owner.mode_reset(self.path, self.reset_request())
        head, = self.rows('owner_quota_queue')
        self.assertEqual(owner._admission_key(self.assert_route(head, 'single_neon', 'agy')), owner._admission_key(first))
        self.assertEqual((head['queued_at'], head['draining_at']), (older_head['queued_at'], None))
        intents = {owner._admission_key(row): row for row in self.rows('owner_admission_intents')}
        self.assertEqual(intents.keys(), {owner._admission_key(data) for data in (first, second, third)})
        for row in intents.values():
            self.assert_route(row, 'single_neon', 'agy')
            self.assertEqual(row['state'], 'pending')
        self.assertEqual(intents[owner._admission_key(second)]['queued_at'], later_time)
        for statuses in (['created'], ['attached', 'attached']):
            promoted = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='agy')['promoted']
            self.assertEqual([item['status'] for item in promoted], statuses)
        self.assertEqual({row['input_id'] for row in self.rows('owner_inputs')},
                         {data['input_id'] for data in (first, second, third)})
        self.assertEqual(self.rows('owner_quota_queue'), [])

    def test_label_cas_keeps_matching_head_and_replays_displaced_key(self):
        first = start_input()
        quota.record_signal(self.path, 'operator', limited=True, reset_at=time.time() + 1000)
        self.assertEqual(self.launch(first)['status'], 'quota_queued')
        older_head, = self.rows('owner_quota_queue')
        second, later_time = self.seed_legacy_agy_head(older_head)
        self.seed_pending(dict(second, labels=['owner:neon']))
        head, = self.rows('owner_quota_queue')
        self.assertEqual(owner._admission_key(self.assert_route(head, 'single_neon', 'agy')), owner._admission_key(second))
        self.assertEqual((head['queued_at'], head['draining_at']), (later_time, None))
        intents = {owner._admission_key(row): row for row in self.rows('owner_admission_intents')}
        self.assertEqual(intents.keys(), {owner._admission_key(data) for data in (first, second)})
        for row in intents.values():
            self.assert_route(row, 'single_neon', 'agy')
            self.assertEqual(row['state'], 'pending')
        self.assertEqual(intents[owner._admission_key(first)]['queued_at'], older_head['queued_at'])
        for status, data in (('created', second), ('attached', first)):
            promoted, = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='agy')['promoted']
            self.assertEqual((promoted['status'], promoted['assignment_id']), (status, data['assignment_id']))
        self.assertEqual(self.rows('owner_quota_queue'), [])

    def test_secondary_head_waits_in_single_mode_and_replays_when_dual(self):
        quota.record_signal(self.path, 'operator', limited=True, reset_at=time.time() + 1000)
        self.assertEqual(self.launch(start_input(owner_mode='dual_opus_neon'))['status'], 'quota_queued')
        older_head, = self.rows('owner_quota_queue')
        secondary, timestamp = self.seed_legacy_agy_head(older_head, mode='dual_opus_neon', role='secondary_owner')
        reset = dict(self.reset_request(), expected_mode='dual_opus_neon', to='single_opus')
        owner.mode_reset(self.path, reset)
        head, = self.rows('owner_quota_queue')
        self.assert_route(head, 'single_opus', 'claude')
        parked, = [row for row in self.rows('owner_admission_intents') if row['slot_role'] == 'secondary_owner']
        self.assert_route(parked, 'single_opus', 'agy', 'secondary_owner')
        self.assertEqual((parked['state'], parked['reason'], parked['queued_at']),
                         ('held', 'secondary_owner_requires_dual', timestamp))
        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver, pool='agy')['promoted'], [])
        self.assertEqual(self.client.spawns, [])
        owner.mode_reset(self.path, dict(reset, expected_mode='single_opus', to='dual_opus_neon', request_id='restore-dual'))
        promoted, = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='agy')['promoted']
        self.assertEqual((promoted['status'], promoted['assignment_id']), ('created', secondary['assignment_id']))

    def mode_command(self, verb, *args, data=None, **env):
        return subprocess.run([str(ROOT / 'bin/cocodb-bridge-sa'), 'owner', 'mode', verb, *args],
                              text=True, input=json.dumps(data) if data is not None else '',
                              env=dict(os.environ, COCODB_HAPI_TOKEN_FILE=str(self.root / 'missing-token'), **env),
                              capture_output=True)

    def test_cli_mode_show_reset_and_readonly_dry_run(self):
        self.seed_pending(start_input())
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_modes SET upgraded=1,upgrade_reason='operator_upgrade',upgrade_state='failed'")
            conn.execute("INSERT INTO owner_slots(task_ref,owner_epoch,status,updated_at) VALUES (?,6,'stopped',?)",
                         (TASK, time.time()))
        before = self.journal_state()
        shown = self.mode_command('show', '--task-ref', TASK, COCODB_SA_READONLY='1')
        self.assertEqual((shown.returncode, len(shown.stdout.splitlines()), shown.stderr), (0, 1, ''))
        self.assertEqual(json.loads(shown.stdout), dict(status='ok', task_ref=TASK, owner_mode='single_opus',
                                                       upgraded=1, upgrade_reason='operator_upgrade', upgrade_state='failed'))
        request = dict(self.reset_request(), expected_upgraded=1)
        dry_run = self.mode_command('reset', '--operator', '--task-ref', TASK, '--expected-mode', 'single_opus',
                                    '--expected-upgraded', '1', '--to', 'single_neon', '--request-id', request['request_id'],
                                    '--reason', request['reason'], '--dry-run')
        self.assertEqual((dry_run.returncode, len(dry_run.stdout.splitlines()), dry_run.stderr), (0, 1, ''))
        self.assertEqual(json.loads(dry_run.stdout), dict(status='dry_run', event_id=None, control_seq=None,
                         before=dict(owner_mode='single_opus', upgraded=1), after=dict(owner_mode='single_neon', upgraded=0)))
        self.assertEqual(self.journal_state(), before)
        applied = self.mode_command('reset', '--operator', '--json-file', '-', data=request)
        self.assertEqual((applied.returncode, len(applied.stdout.splitlines()), applied.stderr), (0, 1, ''))
        receipt = json.loads(applied.stdout)
        self.assertEqual((receipt['status'], receipt['before'], receipt['after']),
                         ('reset', {'owner_mode': 'single_opus', 'upgraded': 1}, {'owner_mode': 'single_neon', 'upgraded': 0}))
        audit, = self.rows('owner_events')
        control, = self.rows('owner_control_events')
        self.assertEqual((audit['kind'], audit['event_id'], control['event_id'], control['seq']),
                         ('owner_mode_changed', receipt['event_id'], receipt['event_id'], receipt['control_seq']))
        self.assertEqual(json.loads(audit['payload_json'])['request'], request)
        self.assertEqual(owner.mode_show(self.path, {'task_ref': TASK})['upgrade_state'], None)
        self.assertEqual(owner.mode_reset(self.path, request), receipt)
        self.assertEqual(len(self.rows('owner_events')), 1)
        self.assertNotIn('mode_reset', owner_broker.ACTIONS)

    def test_reset_cas_conflicts_and_wrapper_operator_boundary(self):
        self.seed_pending(start_input())
        request = self.reset_request()
        cases = (dict(request, expected_mode='dual_opus_neon'), dict(request, expected_upgraded=True))
        for case in cases:
            with self.subTest(case=case), self.assertRaisesRegex(ValueError, '^owner_mode_cas_conflict$'):
                owner.mode_reset(self.path, case)
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_admission_intents SET state='reserved'")
        with self.assertRaisesRegex(ValueError, '^owner_mode_cas_conflict$'):
            owner.mode_reset(self.path, request)
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_admission_intents SET state='pending'")
            conn.execute("INSERT INTO secondary_owner_slots(task_ref,owner_epoch,status,updated_at) VALUES (?,1,'ready',?)",
                         (TASK, time.time()))
        before = self.journal_state()
        result = self.mode_command('reset', '--operator', '--json-file', '-', data=request)
        self.assertEqual((result.returncode, json.loads(result.stdout)['error_code']), (1, 'owner_mode_cas_conflict'))
        for name, error in (('COCODB_OWNER_CREDENTIAL', 'operator_context_required'), ('COCODB_SA_READONLY', 'bridge_readonly')):
            result = self.mode_command('reset', '--operator', '--json-file', '-', data=request, **{name: '1'})
            self.assertEqual((result.returncode, json.loads(result.stdout)['error_code']), (1, error))
        self.assertEqual(self.journal_state(), before)

    def legacy_directories(self):
        legacy = self.root / 'sa-state' / 'work' / 'ticket-name'
        legacy.mkdir(parents=True)
        (legacy / 'keep').write_text('legacy artifact', encoding='utf-8')
        legacy.chmod(0o500)
        self.addCleanup(legacy.chmod, 0o700)
        formal = self.root / 'owner' / legacy.name
        formal.mkdir(parents=True)
        root = mock.patch.dict(os.environ, {'COCODB_SA_OWNER_DIRECTORY': str(formal.parent)})
        root.start()
        self.addCleanup(root.stop)
        return legacy, formal

    def test_rebuilt_directory_replaces_only_directory_identity_and_reconciles(self):
        legacy, formal = self.legacy_directories()
        data = start_input(directory=str(legacy))
        self.seed_pending(data)
        before, = self.rows('owner_admission_intents')
        rebuild = dict(data, directory=str(formal))
        self.assertEqual(fs_helper.ensure_owner_dir(formal.parent, formal.name), {'name': formal.name, 'created': False})
        for invalid in (str(legacy), '../sa-state/work/' + formal.name):
            with self.assertRaisesRegex(fs_helper.Error, '^invalid_name$'):
                fs_helper.ensure_owner_dir(formal.parent, invalid)
        with self.assertRaisesRegex(ValueError, '^quota_queue_request_conflict$'):
            self.launch(dict(rebuild, text='changed'))
        self.seed_pending(rebuild)
        intent, = self.rows('owner_admission_intents')
        self.assertEqual(owner._admission_key(intent), owner._admission_key(before))
        self.assertEqual(intent['queued_at'], before['queued_at'])
        self.assertEqual(json.loads(intent['start_json'])['directory'], str(formal))
        audit, = self.rows('owner_events')
        self.assertEqual((audit['kind'], json.loads(audit['payload_json'])),
                         ('owner_directory_normalized', {'before': str(legacy), 'after': str(formal)}))
        result = owner.drain_quota_queue(self.path, self.client, self.resolver)['promoted']
        self.assertEqual([item['status'] for item in result], ['created'])
        self.assertEqual([spawn['directory'] for spawn in self.client.spawns], [str(formal)])
        self.assertEqual(self.rows('owner_instances')[0]['worktree'], str(formal))
        self.assertEqual((legacy / 'keep').read_text(encoding='utf-8'), 'legacy artifact')
        self.assertEqual(legacy.stat().st_mode & 0o777, 0o500)

    def test_synthetic_held_42_untouched_by_routing_reset_and_legacy_rebuild(self):
        legacy, formal = self.legacy_directories()
        data = start_input(directory=str(legacy))
        self.seed_pending(data)
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_epochs VALUES (?,'owner',6)", (TASK,))
        journal.set_hold(self.path, TASK, 'owner', True, 1, 'root-held-42')
        before = self.journal_state()
        with mock.patch.object(journal, '_wake_owner') as wake, mock.patch.object(fs_helper, 'open_directory') as opened:
            for proposed in (dict(data, owner_mode='single_neon', tier='neon'), dict(data, directory=str(formal))):
                result = self.launch(proposed)
                self.assertEqual((result['status'], result['reason']), ('held', 'root_held'))
            with self.assertRaisesRegex(ValueError, '^owner_mode_cas_conflict$'):
                owner.mode_reset(self.path, self.reset_request())
            self.assertEqual(owner.snapshot(self.path, data)['status'], 'held')
            wake.assert_not_called()
            opened.assert_not_called()
        self.assertEqual(self.journal_state(), before)
        self.assertEqual(self.client.spawns, [])
