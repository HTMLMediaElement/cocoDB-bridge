"""Independent Claude weekly admission and early-reset recovery, with fake HAPI."""
from contextlib import redirect_stdout
import io
import json
import os
import unittest
from unittest import mock

from bridge import cli, journal, owner, quota
import test_p10_f3_quota as fixtures
from test_owner_e3 import delivered_input


class WeeklyQuotaTests(unittest.TestCase):
    NOW = 2_000_000_000.0
    start = fixtures.QuotaTests.start
    resolver = staticmethod(fixtures.QuotaTests.resolver)
    ordinary = fixtures.QuotaTests.ordinary
    reply = fixtures.IncrementalRecoveryTests.reply
    probe_client = fixtures.IncrementalRecoveryTests.probe_client
    probe = fixtures.IncrementalRecoveryTests.probe

    def setUp(self):
        clock = mock.patch('time.time', return_value=self.NOW)
        clock.start()
        self.addCleanup(clock.stop)
        fixtures.QuotaTests.setUp(self)

    def session(self, pool, messages, sid='real-call'):
        fixtures.IncrementalRecoveryTests.session(self, pool, messages, sid, managed='owner')

    def weekly(self, pct=85, limited=False, at=None, reset=None, source='weekly'):
        quota.record_signal(self.path, source, pct, reset, limited,
                            self.NOW if at is None else at, 'seven_day')

    def snapshot(self, now=None):
        return quota.evaluate_quota(self.path, now=self.NOW if now is None else now)

    def rows(self, table):
        with journal.connect(self.path) as conn:
            return [dict(row) for row in conn.execute('SELECT * FROM ' + table)]

    def assert_no_calibration(self):
        for table in ('quota_calibration_samples', 'claude_calibration_audit', 'claude_no_banner_observations'):
            self.assertEqual(self.rows(table), [], table)

    def test_weekly_text_warning_reached_and_missing_percentage(self):
        for index, (text, pct, limited) in enumerate((
                ('Claude AI usage limit warning|1795716000|76|seven_day', 76, False),
                ('Claude AI usage limit reached|1795716000|100|seven_day', 100, True),
                ('Claude AI usage limit reached|1795716000|seven_day', None, True),
                ('⚠ Claude AI usage limit warning|1795716000|76|seven_day', 76, False),
                ('⚠️ Claude AI usage limit reached|1795716000|100|seven_day', 100, True))):
            quota._signals(self.path, 'raw-source-' + str(index), {'text': text}, 1795715000)
            row = self.rows('claude_quota_signals')[-1]
            self.assertEqual((row['source'], row['note'], row['reset_at'], row['utilization_pct'], row['limited']),
                             ('raw-source-' + str(index), 'seven_day', 1795716000, pct, limited))
        self.assertEqual(len(self.rows('claude_quota_signals')), 5)
        self.assert_no_calibration()

    def test_structured_windows_keep_nested_labels_and_percentages(self):
        cases = [{'seven_day': {'utilization': .76, 'reset_at': self.NOW+100}},
                 *[{key: 'seven_day', 'utilizationPct': 76, 'resetAt': self.NOW+100}
                   for key in ('rateLimitType', 'rate_limit_type', 'window', 'type')],
                 {'seven_day': {'status': 'blocked', 'utilization': 1, 'resetsAt': self.NOW+100}},
                 {'rateLimitType': 'seven_day', 'status': 429, 'utilization_pct': 100, 'reset_at': self.NOW+100}]
        for index, value in enumerate(cases):
            quota._signals(self.path, str(index), json.dumps({'content': value}), self.NOW)
        rows = self.rows('claude_quota_signals')
        self.assertEqual(len(rows), len(cases))
        self.assertTrue(all(row['note'] == 'seven_day' and row['reset_at'] == self.NOW+100 for row in rows))
        self.assertEqual([row['utilization_pct'] for row in rows], [76]*5 + [None, 100])
        self.assertEqual([row['limited'] for row in rows], [0]*5 + [1, 1])
        self.assert_no_calibration()

    def test_structured_weekly_utilization_unit_boundaries(self):
        cases = [({'seven_day': {'utilization': 1}}, None, False),
                 ({'seven_day': {'utilization': .76}}, 76, False),
                 ({'seven_day': {'utilization': 1, 'limited': True}}, None, True),
                 ({'window': 'seven_day', 'utilizationPct': .76}, .76, False),
                 ({'seven_day': {'utilization_pct': .76}}, .76, False),
                 ({'seven_day': {'utilization_pct': 1}}, 1, False),
                 ({'seven_day': {'utilizationPct': 1}}, 1, False),
                 ({'seven_day': {'utilization': .99, 'utilizationPct': .76}}, .76, False)]
        for value, pct, limited in cases:
            with self.subTest(value=value):
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM claude_quota_signals')
                quota._signals(self.path, 'boundary', value, self.NOW)
                row, = self.rows('claude_quota_signals')
                self.assertEqual(row['utilization_pct'], pct)
                self.assertEqual(row['limited'], limited)
                weekly = self.snapshot()['seven_day']
                self.assertEqual(weekly['utilization_pct'], 100 if limited else pct or 0)
                self.assertIs(weekly['blocked'], limited)

    def test_bare_five_hour_utilization_one_keeps_existing_ratio_rule(self):
        quota._signals(self.path, 'five-hour', {'five_hour': {'utilization': 1}}, self.NOW)
        row, = self.rows('claude_quota_signals')
        self.assertEqual((row['note'], row['utilization_pct']), ('five_hour', 100))
        self.assertEqual(self.snapshot()['utilization_pct'], 100)

    def test_unknown_sibling_does_not_inherit_known_window(self):
        for window in ('five_hour', 'seven_day'):
            with self.subTest(window=window):
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM claude_quota_signals')
                quota._signals(self.path, 'siblings', {window: {'utilization_pct': 50},
                    'monthly': {'utilization_pct': 95}}, self.NOW)
                row, = self.rows('claude_quota_signals')
                self.assertEqual((row['note'], row['utilization_pct']), (window, 50))
                snap = self.snapshot()
                self.assertEqual(snap['utilization_pct'], 50 if window == 'five_hour' else 0)
                self.assertEqual(snap['seven_day']['utilization_pct'], 50 if window == 'seven_day' else 0)

    def test_mixed_structured_windows_and_weekly_hard_limit_do_not_calibrate(self):
        quota.record_messages(self.path, 'main', None, [fixtures.tokens('usage', 100)])
        quota._signals(self.path, 'both', {'five_hour': {'utilization_pct': 25},
                                         'seven_day': {'utilization_pct': 90}}, self.NOW)
        self.assertEqual(self.snapshot()['utilization_pct'], 25)
        self.weekly(100, limited=True)
        snap = self.snapshot()
        self.assertEqual(snap['utilization_pct'], 25)
        self.assertFalse(snap['limited'])
        self.assertTrue(snap['seven_day']['exhausted'])
        self.assert_no_calibration()

    def test_weekly_sync_never_attests_to_five_hour_no_banner_floor(self):
        session = self.ordinary(100)
        session['messages'].append({'id': 'weekly', 'createdAt': self.NOW*1000,
                                    'content': {'text': f'Claude AI usage limit warning|{int(self.NOW+100)}|85|seven_day'}})
        snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertEqual(snap['utilization_pct'], 10)
        self.assertEqual(snap['seven_day']['utilization_pct'], 85)
        self.assertEqual(snap['no_banner_floor'], 0)
        self.assert_no_calibration()

    def test_admission_threshold_and_hard_limit_are_independent_of_five_hour(self):
        self.weekly(84.999)
        self.assertEqual(self.start()['status'], 'created')
        self.weekly(85, at=self.NOW+1)
        queued = self.start(2)
        self.assertEqual((queued['status'], queued['reason']), ('quota_queued', 'seven_day_threshold'))
        self.assertEqual(queued['quota']['main_reserve_pct'], 35)
        self.assertFalse(queued['quota']['limited'])
        self.weekly(None, limited=True, at=self.NOW+2)
        self.assertEqual(self.start(3)['reason'], 'seven_day_limited')
        self.assertEqual(self.start(4, neon=True)['status'], 'created')

    def test_weekly_dispatch_only_preserves_inflight_delivery_and_reserve(self):
        started = self.start()
        for index, limited in enumerate((False, True)):
            self.weekly(99, limited=limited, at=self.NOW+index)
            snap = self.snapshot()
            self.assertEqual(snap['dispatch_only'], ['org/repo#1'])
            self.assertEqual(snap['owner_capacity_remaining_pct'], 65)
            with journal.connect(self.path) as conn:
                self.assertFalse(owner._quota_exhausted(conn, owner._slot(conn, 'org/repo#1')))
            result = owner.deliver(self.path, dict(task_ref='org/repo#1', ticket_id='t-1',
                assignment_id=started['assignment_id'], inputs=[delivered_input(input_id='more-'+str(index), event='more-'+str(index))]), self.client)
            self.assertEqual(result['status'], 'delivered')

    def test_weekly_warning_dispatch_threshold_and_admission(self):
        started = self.start()
        self.weekly(69.999)
        self.assertEqual(self.snapshot()['dispatch_only'], [])
        self.weekly(70, at=self.NOW+1)
        self.assertEqual(self.snapshot()['dispatch_only'], ['org/repo#1'])
        quota._signals(self.path, 'weekly', {'text':
            f'Claude AI usage limit warning|{int(self.NOW+100)}|76|seven_day'}, self.NOW+2)
        self.assertEqual(self.snapshot()['dispatch_only'], ['org/repo#1'])
        result = owner.deliver(self.path, dict(task_ref='org/repo#1', ticket_id='t-1',
            assignment_id=started['assignment_id'], inputs=[delivered_input(input_id='warning', event='warning')]), self.client)
        self.assertEqual(result['status'], 'delivered')
        self.assertEqual(self.start(2)['status'], 'created')
        self.weekly(85, at=self.NOW+3)
        self.assertEqual(set(self.snapshot()['dispatch_only']), {'org/repo#1', 'org/repo#2'})
        self.assertEqual(self.start(3)['reason'], 'seven_day_threshold')
        with mock.patch.dict(os.environ, COCODB_CLAUDE_WEEKLY_DISPATCH_ONLY_THRESHOLD_PCT='80'):
            self.weekly(76, at=self.NOW+4)
            self.assertEqual(self.snapshot()['dispatch_only'], [])

    def test_weekly_warning_dispatch_only_visible_without_active_owners(self):
        self.weekly(76)
        snap = self.snapshot()
        self.assertEqual(snap['active_opus_owners'], 0)
        self.assertIs(snap['seven_day']['dispatch_only'], True)
        self.assertIs(snap['weekly_dispatch_only'], True)
        self.assertIs(snap['seven_day']['blocked'], False)
        self.assertEqual(snap['dispatch_only'], [])
        with journal.transaction(self.path) as conn:
            self.assertIsNone(quota.admit(conn, {'task_ref': 'org/repo#1', 'owner_mode': 'single_opus'}))

    def test_weekly_below_dispatch_threshold_without_active_owners(self):
        self.weekly(69)
        snap = self.snapshot()
        self.assertEqual(snap['active_opus_owners'], 0)
        self.assertIs(snap['seven_day']['dispatch_only'], False)
        self.assertIs(snap['weekly_dispatch_only'], False)
        self.assertIs(snap['seven_day']['blocked'], False)
        self.assertEqual(snap['dispatch_only'], [])

    def test_weekly_limited_dispatch_only_visible_without_active_owners(self):
        self.weekly(None, limited=True)
        snap = self.snapshot()
        self.assertEqual(snap['active_opus_owners'], 0)
        self.assertIs(snap['seven_day']['dispatch_only'], True)
        self.assertIs(snap['weekly_dispatch_only'], True)
        self.assertIs(snap['seven_day']['blocked'], True)
        self.assertEqual(snap['dispatch_only'], [])
        with journal.transaction(self.path) as conn:
            queued = quota.admit(conn, {'task_ref': 'org/repo#1', 'owner_mode': 'single_opus'})
        self.assertEqual((queued['status'], queued['reason']), ('quota_queued', 'seven_day_limited'))

    def test_existing_concurrency_reserve_and_five_hour_rules_remain(self):
        self.weekly(76)
        self.start(1)
        self.start(2)
        self.assertEqual(self.start(3)['reason'], 'concurrency_cap')
        quota.record_signal(self.path, 'five-hour', 86)
        self.assertEqual(self.start(4)['reason'], 'pool_threshold')
        quota.record_signal(self.path, 'five-hour-hard', limited=True)
        self.assertEqual(self.start(5)['reason'], 'five_hour_limited')

    def test_weekly_warning_preserves_main_reserve_gate(self):
        self.weekly(76)
        quota.record_messages(self.path, 'old-owner', 'old#1', [fixtures.tokens('usage', 650)])
        self.assertEqual(self.start()['reason'], 'main_reserve')

    def test_explicit_and_missing_reset_boundaries(self):
        for limited in (False, True):
            with self.subTest(limited=limited):
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM claude_quota_signals')
                self.weekly(limited=limited, reset=self.NOW+800000)
                self.assertTrue(self.snapshot(self.NOW+799999)['seven_day']['blocked'])
                self.assertFalse(self.snapshot(self.NOW+800000)['seven_day']['blocked'])
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM claude_quota_signals')
                self.weekly(limited=limited)
                self.assertTrue(self.snapshot(self.NOW+604799)['seven_day']['blocked'])
                self.assertFalse(self.snapshot(self.NOW+604800)['seven_day']['blocked'])
        with mock.patch('time.time', return_value=self.NOW+604800):
            self.assertEqual(self.start()['status'], 'created')

    def test_snapshot_uses_latest_source_sample_and_has_provenance(self):
        self.weekly(90, reset=self.NOW+300)
        self.weekly(76, at=self.NOW+1, reset=self.NOW+400)
        weekly = self.snapshot()['seven_day']
        self.assertEqual(weekly, dict(utilization_pct=76, limited=False, exhausted=False,
            exhausted_until=None, reset_at=self.NOW+400, dispatch_only_threshold_pct=70, queue_threshold_pct=85,
            dispatch_only=True, blocked=False, source='weekly', recorded_at=self.NOW+1))

    def test_success_recovers_weekly_hard_limit_and_new_banner_reblocks(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        self.session('claude', [self.reply('claude')])
        snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertFalse(snap['seven_day']['blocked'])
        recovery = self.rows('quota_recoveries')[0]
        self.assertEqual((recovery['source'], recovery['window']), ('hapi_success', 'seven_day'))
        self.assert_no_calibration()
        self.assertEqual(self.start()['status'], 'created')
        self.weekly(100, limited=True)
        self.assertEqual(self.start(2)['reason'], 'seven_day_limited')

    def test_unmanaged_success_cannot_clear_weekly_hard_limit(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        fixtures.IncrementalRecoveryTests.session(
            self, 'claude', [self.reply('claude')], managed=None)
        snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertTrue(snap['seven_day']['blocked'])
        self.assertEqual(self.rows('quota_recoveries'), [])
        self.assertEqual(self.rows('claude_usage_ledger')[0]['output_tokens'], 1)

    def test_automatic_success_does_not_clear_weekly_warning(self):
        self.weekly(85, at=self.NOW-5)
        self.session('claude', [self.reply('claude')])
        snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertTrue(snap['seven_day']['blocked'])
        self.assertEqual(self.rows('quota_recoveries'), [])
        self.assertEqual(self.start()['reason'], 'seven_day_threshold')
        self.assert_no_calibration()

    def test_automatic_recovery_only_advances_the_limited_window(self):
        for source in ('hapi_success', 'hapi_probe'):
            for win, other in (('five_hour', 'seven_day'), ('seven_day', 'five_hour')):
                with self.subTest(source=source, window=win):
                    with journal.transaction(self.path) as conn:
                        conn.execute('DELETE FROM claude_quota_signals')
                        conn.execute('DELETE FROM quota_recoveries')
                        conn.execute('DELETE FROM claude_usage_ledger')
                    quota.record_signal(self.path, win, limited=True, recorded_at=self.NOW-10,
                                        reset_at=self.NOW+100, note=win)
                    if source == 'hapi_success':
                        self.session('claude', [self.reply('claude')])
                        quota.sync_claude_usage(self.path, self.client, now=self.NOW)
                        expected_id = f'hapi_success:claude:{win}:real-call:reply'
                    else:
                        self.probe('claude', self.probe_client([self.reply('claude', usage=False)]), force=True)
                        expected_id = f'hapi_probe:claude:{win}:probe-session'
                    recoveries = self.rows('quota_recoveries')
                    self.assertEqual([(row['source'], row['window'], row['request_id']) for row in recoveries],
                                     [(source, win, expected_id)])
                    with journal.connect(self.path) as conn:
                        self.assertEqual(quota._recovered_at(conn, 'claude', other), -1)
                        self.assertEqual(quota._active_signals(conn, 'claude', self.NOW, window=win), [])
                    # Older evidence in the other window must survive this recovery's cutoff.
                    quota.record_signal(self.path, other, limited=True, recorded_at=self.NOW-5,
                                        reset_at=self.NOW+100, note=other)
                    with journal.connect(self.path) as conn:
                        self.assertEqual(len(quota._active_signals(conn, 'claude', self.NOW, window=other)), 1)

    def test_success_recovers_each_window_against_its_own_latest_limit(self):
        for early, later in (('five_hour', 'seven_day'), ('seven_day', 'five_hour')):
            with self.subTest(early=early):
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM claude_quota_signals')
                    conn.execute('DELETE FROM quota_recoveries')
                    conn.execute('DELETE FROM claude_usage_ledger')
                for win, at in ((early, self.NOW-20), (later, self.NOW-5)):
                    quota.record_signal(self.path, win, limited=True, recorded_at=at,
                                        reset_at=self.NOW+100, note=win)
                self.session('claude', [self.reply('claude', at=self.NOW-10),
                                        self.reply('claude', identity='same-time', at=self.NOW-5)])
                snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
                self.assertEqual([row['window'] for row in self.rows('quota_recoveries')], [early])
                self.assertEqual(snap['limited'], later == 'five_hour')
                self.assertEqual(snap['seven_day']['limited'], later == 'seven_day')
                self.client.sessions['real-call']['messages'].append(self.reply('claude', identity='new'))
                snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
                self.assertFalse(snap['limited'])
                self.assertFalse(snap['seven_day']['limited'])
                self.assertEqual([row['window'] for row in self.rows('quota_recoveries')], [early, later])

    def test_probe_does_not_recover_another_windows_new_limit(self):
        for early, later in (('five_hour', 'seven_day'), ('seven_day', 'five_hour')):
            with self.subTest(early=early):
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM claude_quota_signals')
                    conn.execute('DELETE FROM quota_recoveries')
                quota.record_signal(self.path, early, limited=True, recorded_at=self.NOW-20,
                                    reset_at=self.NOW+100, note=early)
                client = self.probe_client()
                def response(_endpoint):
                    quota.record_signal(self.path, later, limited=True, recorded_at=self.NOW,
                                        reset_at=self.NOW+100, note=later)
                    return {'messages': [self.reply('claude', usage=False)]}
                client.get.side_effect = response
                result = self.probe('claude', client, force=True)
                self.assertEqual(result['status'], 'recovered')
                self.assertEqual([row['window'] for row in self.rows('quota_recoveries')], [early])
                self.assertEqual(result['quota']['limited'], later == 'five_hour')
                self.assertEqual(result['quota']['seven_day']['limited'], later == 'seven_day')
                with journal.connect(self.path) as conn:
                    self.assertEqual(quota._recovered_at(conn, 'claude', later), -1)
                result = quota.probe_exhausted_pool(self.path, 'claude',
                    self.probe_client([self.reply('claude', usage=False)]), machine_id='machine',
                    directory='/work', now=self.NOW+1, force=True)
                self.assertFalse(result['quota']['limited'])
                self.assertFalse(result['quota']['seven_day']['limited'])
                self.assertEqual([row['window'] for row in self.rows('quota_recoveries')], [early, later])

    def test_success_clears_hard_limit_but_preserves_ordinary_weekly_warning(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        self.weekly(85, at=self.NOW-5, source='warning')
        self.session('claude', [self.reply('claude')])
        snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertFalse(snap['seven_day']['limited'])
        self.assertTrue(snap['seven_day']['blocked'])
        self.assertEqual(snap['seven_day']['utilization_pct'], 85)
        self.assertEqual(self.start()['reason'], 'seven_day_threshold')
        self.assert_no_calibration()

    def test_probe_recovers_weekly_hard_only_and_retains_warning(self):
        self.weekly(85, at=self.NOW-5, source='warning')
        client = self.probe_client([self.reply('claude', usage=False)])
        self.assertEqual(self.probe('claude', client)['status'], 'not_exhausted')
        client.post.assert_not_called()
        self.weekly(100, limited=True, at=self.NOW-10)
        result = self.probe('claude', client)
        self.assertEqual(result['status'], 'recovered')
        self.assertFalse(result['quota']['seven_day']['limited'])
        self.assertTrue(result['quota']['seven_day']['blocked'])
        self.assertEqual(self.rows('quota_recoveries')[0]['source'], 'hapi_probe')
        self.assertEqual(self.start()['reason'], 'seven_day_threshold')
        self.assert_no_calibration()

    def test_weekly_probe_banner_stays_exhausted_without_five_hour_pollution(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        message = {'id': 'blocked', 'createdAt': self.NOW*1000, 'content': {
            'seven_day': {'status': 'blocked', 'utilization_pct': 100}}}
        result = self.probe('claude', self.probe_client([message]))
        self.assertEqual(result['status'], 'still_exhausted')
        self.assertTrue(result['quota']['seven_day']['limited'])
        self.assertFalse(result['quota']['limited'])
        self.assertEqual(self.rows('quota_recoveries'), [])
        self.assert_no_calibration()

    def test_private_operator_weekly_recovery_is_audited_and_five_hour_scoped(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        quota.record_signal(self.path, 'five-hour', limited=True, recorded_at=self.NOW-10)
        request = dict(request_id='weekly-reset', provenance='verified early provider reset')
        with mock.patch('sys.stdin', io.StringIO(json.dumps(request))), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(['owner', 'quota-recover', '--operator', '--pool', 'claude',
                                       '--window', 'seven_day', '--json-file', '-']), 0)
        snap = json.loads(output.getvalue())['quota']
        self.assertFalse(snap['seven_day']['blocked'])
        self.assertTrue(snap['limited'])
        recovery = self.rows('quota_recoveries')[0]
        self.assertEqual((recovery['source'], recovery['window']), ('operator', 'seven_day'))
        self.assertTrue(json.loads(recovery['operator_json']))

    def test_drain_retains_weekly_warning_then_promotes_after_natural_reset(self):
        self.weekly(85, reset=self.NOW+100)
        self.assertEqual(self.start()['status'], 'quota_queued')
        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')['promoted'], [])
        with mock.patch('time.time', return_value=self.NOW+100):
            result = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
        self.assertEqual(result['promoted'][0]['status'], 'created')

    def test_drain_probes_weekly_hard_exhaustion_and_promotes(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        self.assertEqual(self.start()['reason'], 'seven_day_limited')
        probe_client = self.probe_client([self.reply('claude', usage=False)])
        original_probe = quota.probe_exhausted_pool
        def probe(path, pool, client):
            return original_probe(path, pool, probe_client, machine_id='machine', directory='/work', now=self.NOW)
        with mock.patch.dict(os.environ, COCODB_QUOTA_PROBE_ENABLED='1'), \
             mock.patch('bridge.quota.probe_exhausted_pool', side_effect=probe) as probing:
            result = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
        probing.assert_called_once()
        self.assertEqual(result['promoted'][0]['status'], 'created')

    def test_drain_success_unblocks_weekly_hard_exhaustion_without_probe(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        self.assertEqual(self.start()['reason'], 'seven_day_limited')
        self.session('claude', [self.reply('claude')])
        with mock.patch.dict(os.environ, COCODB_QUOTA_PROBE_ENABLED='1'), \
             mock.patch('bridge.quota.probe_exhausted_pool') as probing:
            result = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
        probing.assert_not_called()
        self.assertEqual(result['promoted'][0]['status'], 'created')

    def test_drain_probe_recovery_keeps_weekly_warning_queued(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        self.weekly(85, at=self.NOW-5, source='warning')
        self.assertEqual(self.start()['reason'], 'seven_day_limited')
        probe_client = self.probe_client([self.reply('claude', usage=False)])
        original_probe = quota.probe_exhausted_pool
        def probe(path, pool, client):
            return original_probe(path, pool, probe_client, machine_id='machine', directory='/work', now=self.NOW)
        with mock.patch.dict(os.environ, COCODB_QUOTA_PROBE_ENABLED='1'), \
             mock.patch('bridge.quota.probe_exhausted_pool', side_effect=probe):
            result = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
        self.assertEqual(result['promoted'], [])
        self.assertEqual(result['quota']['quota_queued'], 1)
        self.assertTrue(result['quota']['seven_day']['blocked'])

    def test_weekly_config_environment_validation(self):
        self.assertEqual(quota.Config().weekly_window_seconds, 604800)
        self.assertEqual(quota.Config().weekly_dispatch_only_threshold_pct, 70)
        for name in ('weekly_queue_threshold_pct', 'weekly_dispatch_only_threshold_pct'):
            key = 'COCODB_CLAUDE_' + name.upper()
            for value in ('0', '100', '42.5'):
                with mock.patch.dict(os.environ, {key: value}):
                    self.assertEqual(getattr(quota.Config.from_env(), name), float(value))
            for value in ('-1', '101', 'nan', 'inf'):
                with mock.patch.dict(os.environ, {key: value}):
                    with self.assertRaises(ValueError):
                        quota.Config.from_env()
        for value in ('0', '-1', 'nan'):
            with mock.patch.dict(os.environ, COCODB_CLAUDE_WEEKLY_WINDOW_SECONDS=value):
                with self.assertRaises(ValueError):
                    quota.Config.from_env()


if __name__ == '__main__':
    unittest.main()
