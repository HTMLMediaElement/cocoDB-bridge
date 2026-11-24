"""Bridge W1-B1 admission and control-stream contracts."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
import errno
from functools import partial
import gc
import io
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import time
import unittest
from unittest import mock

from bridge import cli, deploy, journal, owner, quota, task_lifecycle
from test_owner_e3 import TASK, start_input
import test_p10_f3_quota as fixtures


ROOT = Path(__file__).resolve().parents[1]


class OwnerAdmissionControlTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    start = fixtures.QuotaTests.start
    resolver = staticmethod(fixtures.QuotaTests.resolver)

    def intent(self, task_ref=TASK):
        with journal.connect(self.path) as conn:
            return dict(conn.execute('SELECT * FROM owner_admission_intents WHERE task_ref=?', (task_ref,)).fetchone())

    def kinds(self):
        return [row['kind'] for row in owner.events(self.path, {})['events']]

    def test_v20_checker_migrates_only_isolated_copy_and_replays(self):
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_epochs VALUES (?,'owner',6)", (TASK,))
            conn.execute('DROP TABLE owner_control_events')
            conn.execute('DROP TABLE owner_admission_intents')
            conn.execute('PRAGMA user_version=20')
        copy = Path(self.temp.name) / 'migration.sqlite'
        deploy._sqlite_backup(self.path, copy)
        checker = deploy.CommandMigrationCheck(str(ROOT / 'bin/cocodb-migration-checker'))
        schema = json.loads((ROOT / 'deploy/release-schema.json').read_text())['schema']
        self.assertEqual(schema['journal'], {'from': 20, 'to': 21, 'allowed': [[20, 21]]})
        for _ in range(2):
            checker('journal', copy, schema['journal']['to'], ROOT)
        self.assertEqual(deploy._sqlite_version(self.path, kind='journal'), 20)
        self.assertEqual(deploy._sqlite_version(copy, kind='journal'), 21)
        with sqlite3.connect(copy) as conn:
            self.assertEqual(conn.execute('SELECT * FROM owner_epochs').fetchall(), [(TASK, 'owner', 6)])
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_admission_intents').fetchone()[0], 0)
        with self.assertRaises(deploy.DeployError):
            deploy.check_migration('journal', copy, 20, ROOT)
        sa = Path(self.temp.name) / 'orchestrator.sqlite'
        with sqlite3.connect(sa) as conn:
            conn.execute('CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT)')
            conn.execute("INSERT INTO kv VALUES ('schema','11')")
        checker('sa', sa, schema['sa']['to'], ROOT)

    def test_mode_commit_crash_can_resume_by_original_key(self):
        data = start_input()
        with mock.patch.object(owner, '_start_slot', side_effect=RuntimeError('mode committed')):
            with self.assertRaisesRegex(RuntimeError, 'mode committed'):
                owner.start(self.path, data, self.client, self.resolver)
        before = self.intent()
        self.assertEqual(before['state'], 'pending')
        self.assertEqual(owner.snapshot(self.path, {'task_ref': TASK})['status'], 'absent')
        self.assertTrue(owner.snapshot(self.path, {'task_ref': TASK})['has_admission_intent'])
        self.assertEqual(self.client.spawns, [])
        with self.assertRaisesRegex(ValueError, 'quota_queue_request_conflict'):
            owner.start(self.path, dict(data, text='changed'), self.client, self.resolver)
        result = owner.start(self.path, data, self.client, self.resolver)
        after = self.intent()
        self.assertEqual((after['state'], after['queued_at'], after['operation_id']),
                         ('reserved', before['queued_at'], result['operation_id']))
        self.assertEqual(len(self.client.spawns), 1)

    def test_hold_during_admission_preserves_intent_and_never_spawns(self):
        data = start_input(extra='not a restart field')
        with mock.patch.object(quota, 'sync_claude_usage',
                               side_effect=lambda *_: journal.set_hold(self.path, TASK, 'owner', True, 6, 'park')):
            result = owner.start(self.path, data, self.client, self.resolver)
        projection = owner.snapshot(self.path, {'task_ref': TASK})
        self.assertEqual((result['status'], projection['status'], projection['control_seq']), ('held', 'held', 6))
        self.assertTrue(projection['held'])
        self.assertFalse(projection['has_active_slot'])
        self.assertEqual(self.intent()['state'], 'held')
        self.assertNotIn('extra', json.loads(self.intent()['start_json']))
        self.assertEqual(self.client.spawns, [])
        self.assertEqual([row['kind'] for row in owner.inspect(self.path, data)['events']], ['hold_set'])
        journal.set_hold(self.path, TASK, 'owner', False, 7, 'continue')
        self.assertEqual(owner.start(self.path, data, self.client, self.resolver)['status'], 'created')

    def test_hold_after_reservation_reuses_operation_on_continue(self):
        def park_then_resolve(role, tier):
            journal.set_hold(self.path, TASK, 'owner', True, 1, 'park')
            return self.resolver(role, tier)

        data = start_input()
        first = owner.start(self.path, data, self.client, park_then_resolve)
        parked = self.intent()
        self.assertEqual((first['status'], parked['state'], parked['lease_until']), ('held', 'held', None))
        self.assertEqual(self.client.spawns, [])
        journal.set_hold(self.path, TASK, 'owner', False, 2, 'continue')
        started = owner.start(self.path, data, self.client, self.resolver)
        self.assertEqual(started['operation_id'], parked['operation_id'])
        self.assertGreater(self.intent()['claim_version'], parked['claim_version'])
        self.assertEqual(len(self.client.spawns), 1)

    def test_parallel_cross_pool_reservations_obey_global_cap(self):
        with mock.patch.dict(os.environ, COCODB_OWNER_GLOBAL_MAX_CONCURRENT='1'), \
                ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(self.start, 1), executor.submit(self.start, 2, True)]
            results = [future.result() for future in futures]
        self.assertEqual(sorted(result['status'] for result in results), ['created', 'quota_queued'])
        queued_number = next(i for i, result in enumerate(results, 1) if result['status'] == 'quota_queued')
        ref = f'org/repo#{queued_number}'
        view = owner.snapshot(self.path, {'task_ref': ref})
        self.assertEqual((view['status'], view['reason'], view['has_active_slot']),
                         ('quota_queued', 'global_concurrency_cap', False))
        self.assertTrue(view['has_admission_intent'])
        self.assertEqual(len(self.client.spawns), 1)

    def test_distinct_intents_share_queue_head_and_later_attach(self):
        quota.record_signal(self.path, 'operator', 99)
        first = start_input()
        second = dict(first, ticket_id='t2', assignment_id='a2', input_id='i2', source_event_id='gh:2')
        for request in (first, second):
            self.assertEqual(owner.start(self.path, request, self.client, self.resolver)['status'], 'quota_queued')
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_admission_intents').fetchone()[0], 2)
            head = json.loads(conn.execute('SELECT start_json FROM owner_quota_queue').fetchone()[0])
            self.assertEqual(head['assignment_id'], first['assignment_id'])
        quota.record_signal(self.path, 'operator', 0)
        for _ in range(2):
            owner.drain_quota_queue(self.path, self.client, self.resolver)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_inputs').fetchone()[0], 2)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_quota_queue').fetchone()[0], 0)
        self.assertEqual(len(self.client.spawns), 1)

    def test_quota_drain_reclaims_expired_reservation(self):
        quota.record_signal(self.path, 'operator', 99)
        self.assertEqual(owner.start(self.path, start_input(), self.client, self.resolver)['status'],
                         'quota_queued')
        quota.record_signal(self.path, 'operator', 0)
        interrupted = mock.Mock(side_effect=SystemExit('after reservation'))
        with self.assertRaisesRegex(SystemExit, 'after reservation'):
            owner.drain_quota_queue(self.path, self.client, interrupted, pool='claude')
        before = self.intent()
        self.assertEqual(before['state'], 'reserved')
        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver,
                                                pool='claude')['promoted'], [])
        self.assertEqual(self.client.spawns, [])
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_admission_intents SET lease_until=0 WHERE task_ref=?', (TASK,))

        drain = partial(owner.drain_quota_queue, client=self.client, resolver=self.resolver)
        stdout = io.StringIO()
        with mock.patch.object(owner, 'drain_quota_queue', side_effect=drain), redirect_stdout(stdout):
            self.assertEqual(cli.main(['owner', 'quota', '--drain', '--pool', 'claude']), 0)
        promoted = json.loads(stdout.getvalue())['promoted']
        self.assertEqual([(row['status'], row['operation_id']) for row in promoted],
                         [('created', before['operation_id'])])
        self.assertGreater(self.intent()['claim_version'], before['claim_version'])
        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver,
                                                pool='claude')['promoted'], [])
        self.assertEqual(len(self.client.spawns), 1)

    def test_blocked_queue_head_preserves_claim_version_and_fifo(self):
        # Queue order and admission versions captured before stopping p10a:
        # #64 and #65 arrived 33 ms apart, followed by #58, #57 and #28.
        queue_order = (64, 65, 58, 57, 28)
        queued_at = (1795535659.378485, 1795535659.411584, 1795546812.0389283,
                     1795546814.5527909, 1795546818.0798736)
        refs = [f'org/repo#{number}' for number in queue_order]
        with mock.patch.dict(os.environ, COCODB_MAX_CONCURRENT_OPUS_OWNERS='2'):
            active = [self.start(number) for number in (66, 67)]
            with journal.transaction(self.path) as conn:
                for number, result in zip((66, 67), active):
                    native = f'native-{number}'
                    conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id=? WHERE task_ref=?",
                                 (native, f'org/repo#{number}'))
                    conn.execute("UPDATE owner_instances SET native_session_id=?,environment_probe_passed=1,credential_hash='fixture' WHERE hapi_session_id=?",
                                 (native, result['hapi_session_id']))
            for number in queue_order:
                result = self.start(number)
                self.assertEqual((result['status'], result['reason']), ('quota_queued', 'concurrency_cap'))
            with journal.transaction(self.path) as conn:
                for ref, at, version in zip(refs, queued_at, (154, 4, 1, 1, 1)):
                    conn.execute('UPDATE owner_quota_queue SET queued_at=? WHERE task_ref=?', (at, ref))
                    conn.execute('UPDATE owner_admission_intents SET queued_at=?,claim_version=? WHERE task_ref=?',
                                 (at, version, ref))

            before = [self.intent(ref) for ref in refs]
            for _ in range(5):
                owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
                self.assertEqual([self.intent(ref) for ref in refs], before)
            self.assertEqual(len(self.client.spawns), 2)

            for index, original in enumerate(active):
                # One existing Owner exits at a time, releasing only one slot.
                self.client.sessions[original['hapi_session_id']]['active'] = False
                result = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
                self.assertEqual([row['task_ref'] for row in result['promoted'] if row['status'] == 'created'],
                                 [refs[index]])
                self.assertGreater(self.intent(refs[index])['claim_version'], before[index]['claim_version'])
                with journal.connect(self.path) as conn:
                    self.assertEqual([row['task_ref'] for row in conn.execute(
                        'SELECT task_ref FROM owner_quota_queue ORDER BY queued_at,task_ref')], refs[index+1:])
                self.assertEqual([self.intent(ref) for ref in refs[index+1:]], before[index+1:])
            self.assertEqual(len(self.client.spawns), 4)

    def test_control_paging_and_wake_after_commit(self):
        wake = mock.MagicMock()
        wake.__enter__.return_value = wake

        def assert_committed(_):
            self.assertEqual(self.kinds(), ['hold_set'])

        wake.sendall.side_effect = assert_committed
        with mock.patch.dict(os.environ, COCODB_OWNER_WAKE_SOCK=str(self.root / 'wake.sock')), \
                mock.patch.object(journal.socket, 'socket', return_value=wake), \
                self.assertLogs(journal.__name__, level='DEBUG') as wake_log:
            self.assertTrue(journal.set_hold(self.path, TASK, 'owner', True, 1, 'park'))
            self.assertFalse(journal.set_hold(self.path, TASK, 'owner', True, 1, 'park'))
            with self.assertRaisesRegex(RuntimeError, 'rollback'):
                with journal.transaction(self.path) as conn:
                    journal.owner_control_event(conn, 'task', 'hold_released', task_ref=TASK)
                    raise RuntimeError('rollback')
            wake.setblocking.assert_called_once_with(False)
            wake.sendall.assert_called_once_with(b'{"kind":"owner_events"}\n')
        self.assertIn('Sent owner_events wake hint', wake_log.output[0])
        journal.set_hold(self.path, TASK, 'owner', False, 2, 'continue')
        quota.recover_quota(self.path, 'claude', {'request_id': 'recovery', 'provenance': 'confirmed'})
        journal.set_hold(self.path, 'org/repo#99', 'owner', True, 1, 'other')
        page = owner.events(self.path, {'after_seq': 0, 'limit': 1})
        first = page['events'][0]
        self.assertEqual((first['kind'], first['assignment_id'], first['input_id'], first['control_seq']),
                         ('hold_set', None, None, 1))
        self.assertEqual(page['next_seq'], first['seq'])
        tail = owner.events(self.path, {'after_seq': page['next_seq'], 'limit': 3})
        self.assertEqual([(event['kind'], event['task_ref']) for event in tail['events']],
                         [('hold_released', TASK), ('quota_recovered', None), ('hold_set', 'org/repo#99')])
        self.assertEqual(tail['next_seq'], page['high_water_seq'])
        with self.assertRaisesRegex(ValueError, 'invalid_owner_events_request'):
            owner.events(self.path, {'task_refs': [TASK]})
        self.assertEqual(owner.inspect(self.path, {'task_ref': TASK})['status'], 'absent')
        self.assertIn('hold_released', [event['kind'] for event in owner.inspect(self.path, {'task_ref': TASK})['events']])

    @unittest.skipUnless(hasattr(socket, 'AF_UNIX'), 'requires AF_UNIX')
    def test_sa_bridge_commit_wakes_unix_stream_listener(self):
        address = self.path.with_name('owner-wake.sock')
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            try:
                listener.bind(str(address))
            except PermissionError as exc:
                if exc.errno == errno.EPERM:
                    self.skipTest('AF_UNIX bind denied (EPERM) in this environment')
                raise
            listener.listen(1)
            listener.settimeout(5)
            result = subprocess.run(
                [str(ROOT / 'bin/cocodb-bridge-sa'), 'owner', 'quota-recover',
                 '--operator', '--pool', 'claude', '--json-file', '-'],
                env=self.env, input=json.dumps({'request_id': 'wake', 'provenance': 'confirmed'}),
                text=True, capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
            self.assertEqual(json.loads(result.stdout)['status'], 'recovered')
            connection, _ = listener.accept()
            with connection, connection.makefile('rb') as stream:
                connection.settimeout(5)
                self.assertEqual(stream.read(), b'{"kind":"owner_events"}\n')
        self.assertEqual(self.kinds(), ['quota_recovered'])

    def test_expired_claude_banner_from_catalogue_cannot_renew_itself(self):
        now = time.time()
        sid = 'old-claude'
        self.client.sessions[sid] = {'flavor': 'claude', 'active': True, 'updatedAt': now,
                                     'messages': [{'id': 'clockless', 'content': {'text': '5-hour limit reached'}}],
                                     'metadata': {'five_hour': {'limited': True}, 'seven_day': {
                                         'limited': True, 'reset_at': now+120}}}
        quota.sync_claude_usage(self.path, self.client, now=now)
        self.assertTrue(quota.evaluate_quota(self.path, now=now)['limited'])
        future = now+quota.Config.from_env().window_seconds+1
        self.client.sessions[sid]['updatedAt'] = future
        result = quota.sync_claude_usage(self.path, self.client, now=future)
        self.assertFalse(result['limited'])
        self.assertFalse(result['seven_day']['limited'])
        quota.sync_claude_usage(self.path, self.client, now=future+1)
        recoveries = [(row['kind'], row['reason'],
                       json.loads(row['event_id'].removeprefix('quota-refresh:claude:'))[0])
                      for row in owner.events(self.path, {})['events'] if row['kind'] == 'quota_recovered']
        self.assertEqual(recoveries, [('quota_recovered', 'provider_reset', 'five_hour'),
                                      ('quota_recovered', 'provider_reset', 'seven_day')])

    def test_fresh_weekly_sample_wakes_when_threshold_clears(self):
        now = time.time()
        weekly = {'utilization_pct': 99, 'reset_at': now+120}
        session = {'flavor': 'claude', 'active': True, 'updatedAt': now, 'messages': [],
                   'metadata': {'seven_day': weekly}}
        self.client.sessions['weekly'] = session
        self.assertTrue(quota.sync_claude_usage(self.path, self.client, now=now)['seven_day']['blocked'])
        weekly.update(utilization_pct=0, reset_at=now+604800)
        session['updatedAt'] = now+1
        self.assertFalse(quota.sync_claude_usage(self.path, self.client, now=now+1)['seven_day']['blocked'])
        quota.sync_claude_usage(self.path, self.client, now=now+121)
        self.assertEqual(self.kinds().count('quota_recovered'), 1)

    def test_quota_windows_sharing_reset_time_have_distinct_recovery_events(self):
        now = 2_000_000_000.0
        reset = now + 300
        weekly = {'utilization_pct': 99, 'reset_at': reset}
        session = {'flavor': 'claude', 'active': True, 'updatedAt': now, 'messages': [],
                   'metadata': {'seven_day': weekly}}
        self.client.sessions['weekly'] = session
        self.assertTrue(quota.sync_claude_usage(self.path, self.client, now=now)['seven_day']['blocked'])
        weekly.update(utilization_pct=0, reset_at=now + 604800)
        session['updatedAt'] = now + 1
        quota.sync_claude_usage(self.path, self.client, now=now + 1)
        self.assertEqual(self.kinds(), ['quota_recovered'])

        quota.record_signal(self.path, 'five-hour-limit', limited=True, reset_at=reset, recorded_at=now + 2)
        self.assertTrue(quota.sync_claude_usage(self.path, self.client, now=now + 2)['limited'])
        quota.sync_claude_usage(self.path, self.client, now=reset)
        quota.sync_claude_usage(self.path, self.client, now=reset + 1)
        self.assertEqual(self.kinds(), ['quota_recovered', 'quota_recovered'])

    def test_ready_stop_and_terminal_synthetic_42_projection(self):
        data = start_input()
        started = owner.start(self.path, data, self.client, self.resolver)
        sid = started['hapi_session_id']
        self.assertEqual(owner.snapshot(self.path, data)['status'], 'provisioning')
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_instances SET credential_hash='test' WHERE hapi_session_id=?", (sid,))
        with mock.patch.object(owner, 'require_owner'), mock.patch.object(owner, 'probe_environment', return_value=True):
            binding = dict(task_ref=TASK, owner_epoch=started['owner_epoch'], hapi_session_id=sid, native_session_id='native')
            owner.bind_native(self.path, binding)
            owner.bind_native(self.path, binding)
        self.assertEqual(owner.snapshot(self.path, data)['status'], 'current')
        journal.set_hold(self.path, TASK, 'owner', True, 9, 'park')
        self.assertEqual(owner.snapshot(self.path, data)['status'], 'held')
        owner.stop(self.path, dict(data, scope='owner', reason='shutdown'))
        task_lifecycle.observe(self.path, TASK, 'closed')
        self.assertEqual(owner.snapshot(self.path, data)['status'], 'terminal')
        self.assertEqual(self.kinds().count('owner_ready'), 1)
        self.assertEqual(self.kinds().count('capacity_available'), 1)
        self.assertIn('owner_exited', self.kinds())

    def test_sa_wrapper_reads_without_hapi_or_journal_writes(self):
        before = self.path.read_bytes()
        env = dict(os.environ, COCODB_HAPI_TOKEN_FILE=str(self.root / 'missing'),
                   COCODB_SA_READONLY='1', COCODB_SA_TASK_EXECUTOR='bridge_hapi_owner')
        for verb, request, expected in (('snapshot', {'task_ref': TASK}, 'absent'),
                                        ('events', {'after_seq': 0, 'limit': 100}, 'ok')):
            result = subprocess.run([str(ROOT / 'bin/cocodb-bridge-sa'), 'owner', verb, '--json-file', '-'],
                                    input=json.dumps(request), text=True, capture_output=True, env=env)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout)['status'], expected)
        self.assertEqual(self.path.read_bytes(), before)


class OwnerAdmissionControlFixtureIsolationTests(unittest.TestCase):
    def test_sa_wrapper_reads_during_parent_gc(self):
        # Reproduce the checkpoint timing without depending on the preceding
        # test's allocations or automatic GC thresholds.
        if gc.isenabled():
            self.addCleanup(gc.enable)
        gc.disable()
        fixtures.QuotaTests.setUp(self)
        run = subprocess.run

        def collect_then_run(*args, **kwargs):
            gc.collect()
            return run(*args, **kwargs)

        # Force collection between the original raw-byte snapshots while
        # still executing the real read-only wrapper commands.
        with mock.patch.object(subprocess, 'run', collect_then_run):
            OwnerAdmissionControlTests.test_sa_wrapper_reads_without_hapi_or_journal_writes(self)
