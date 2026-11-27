"""Independent Claude weekly admission and early-reset recovery, with fake HAPI."""
from contextlib import redirect_stdout
from datetime import datetime, timezone
import io
import json
import os
import unittest
from unittest import mock

from bridge import cli, hapi, journal, owner, quota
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

    def host_session(self, messages, machine='host-machine'):
        fixtures.IncrementalRecoveryTests.session(self, 'claude', messages, 'host-main', managed=None)
        if machine is not None:
            self.client.sessions['host-main']['metadata']['machineId'] = machine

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

    def configure_statusline_file(self):
        path = self.root / 'claude-rate-limits.json'
        self.enterContext(mock.patch.dict(os.environ, COCODB_CLAUDE_RATE_LIMITS_FILE=str(path)))
        return path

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

    def test_hard_limits_stay_active_until_explicit_or_default_reset(self):
        for reset, seconds in ((self.NOW+800000, 800000), (None, 604800)):
            with self.subTest(reset=reset):
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM claude_quota_signals')
                self.weekly(limited=True, reset=reset)
                self.assertTrue(self.snapshot(self.NOW+seconds-1)['seven_day']['blocked'])
                self.assertFalse(self.snapshot(self.NOW+seconds)['seven_day']['blocked'])
        with mock.patch('time.time', return_value=self.NOW+604800):
            self.assertEqual(self.start()['status'], 'created')

    def test_aged_five_hour_hard_limit_matches_owner_admission_until_reset(self):
        reset = self.NOW+600
        quota.record_signal(self.path, 'aged-limit', limited=True,
                            recorded_at=self.NOW-1801, reset_at=reset)
        for now, expected in ((self.NOW, reset), (reset-1, reset), (reset, None)):
            with self.subTest(now=now):
                snap = self.snapshot(now)
                with journal.connect(self.path) as conn:
                    self.assertEqual(quota.exhausted_until(conn, 'claude', now), expected)
                self.assertEqual((snap['limited'], snap['exhausted_until']), (expected is not None, expected))

        with mock.patch.object(quota, 'sync_claude_usage', wraps=quota.sync_claude_usage) as sample:
            result = self.start()
            sample.assert_not_called()
        self.assertEqual((result['status'], result['reason']), ('quota_queued', 'five_hour_limited'))
        self.assertEqual(self.client.spawns, [])
        with mock.patch('time.time', return_value=reset):
            self.assertEqual(self.start()['status'], 'created')

    def test_aged_five_hour_hard_limit_matches_owner_admission_after_probe(self):
        quota.record_signal(self.path, 'aged-limit', limited=True,
                            recorded_at=self.NOW-1801, reset_at=self.NOW+600)
        self.assertEqual(self.start()['reason'], 'five_hour_limited')
        result = self.probe('claude', self.probe_client([self.reply('claude', usage=False)]))
        self.assertEqual(result['status'], 'recovered')
        with journal.connect(self.path) as conn:
            self.assertIsNone(quota.exhausted_until(conn, 'claude', self.NOW))
        snap = self.snapshot()
        self.assertEqual((snap['limited'], snap['exhausted_until']), (False, None))
        self.assertEqual(self.start()['status'], 'created')

    def test_utilization_uses_age_and_provider_reset_for_each_window(self):
        with mock.patch.dict(os.environ, COCODB_CLAUDE_SIGNAL_TTL_SECONDS='60'):
            self.weekly(99, reset=self.NOW+1000)
            quota.record_signal(self.path, 'five-hour', 94, reset_at=self.NOW+30)
            self.assertEqual(self.snapshot(self.NOW+29)['utilization_pct'], 94)
            self.assertEqual(self.snapshot(self.NOW+30)['utilization_pct'], 0)
            self.assertTrue(self.snapshot(self.NOW+59)['seven_day']['blocked'])
            self.assertFalse(self.snapshot(self.NOW+60)['seven_day']['blocked'])
            self.weekly(99, at=self.NOW+30, reset=self.NOW+1000)
            self.assertTrue(self.snapshot(self.NOW+60)['seven_day']['blocked'])
            self.weekly(20, at=self.NOW+60, reset=self.NOW+1000)
            self.assertEqual(self.snapshot(self.NOW+60)['seven_day']['utilization_pct'], 20)

    def test_resampling_does_not_reage_unchanged_catalogue_utilization(self):
        reading = {'utilization_pct': 99, 'reset_at': self.NOW+1000}
        self.client.sessions['stale'] = {'flavor': 'claude', 'updatedAt': self.NOW,
                                         'messages': [], 'metadata': {'seven_day': reading}}
        with mock.patch.dict(os.environ, COCODB_CLAUDE_SIGNAL_TTL_SECONDS='60'):
            self.assertTrue(quota.sync_claude_usage(self.path, self.client, now=self.NOW)['seven_day']['blocked'])
            self.client.sessions['stale']['updatedAt'] = self.NOW+60
            self.assertFalse(quota.sync_claude_usage(self.path, self.client, now=self.NOW+60)['seven_day']['blocked'])
            self.client.sessions['stale']['updatedAt'] = self.NOW+61
            reading['utilization_pct'] = 28
            snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW+61)
        self.assertEqual(snap['seven_day']['utilization_pct'], 28)
        self.assertEqual(len(self.rows('owner_control_events')), 1)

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

    def test_known_host_success_attests_to_both_windows_after_limit_or_reset(self):
        self.enterContext(mock.patch.dict(os.environ, COCODB_SA_HAPI_MACHINE_ID='host-machine'))
        reply = self.reply('claude')
        assistant = reply['content']
        reply['content'] = {'role': 'agent', 'content': {'type': 'output', 'data': {
            'type': 'assistant', 'message': {'model': assistant['model'], 'usage': assistant['usage'],
                                             'content': [{'type': 'text', 'text': assistant['text']}]}}}}
        for reset in (self.NOW+7200, self.NOW-2):
            with self.subTest(reset=reset):
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM claude_quota_signals')
                    conn.execute('DELETE FROM quota_recoveries')
                    conn.execute('DELETE FROM owner_control_events')
                self.weekly(100, limited=True, at=self.NOW-10, reset=reset)
                quota.record_signal(self.path, 'five-hour', limited=True, recorded_at=self.NOW-10, reset_at=reset)
                self.host_session([reply])
                snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
                self.assertFalse(snap['limited'])
                self.assertFalse(snap['seven_day']['blocked'])
                self.assertEqual([(row['source'], row['window']) for row in self.rows('quota_recoveries')],
                                 [('hapi_success', 'five_hour'), ('hapi_success', 'seven_day')])
                self.assertEqual([row['kind'] for row in self.rows('owner_control_events')], ['quota_recovered']*2)

    def test_unknown_host_or_non_assistant_usage_cannot_attest_recovery(self):
        self.enterContext(mock.patch.dict(os.environ, COCODB_SA_HAPI_MACHINE_ID='host-machine'))
        self.weekly(100, limited=True, at=self.NOW-10)
        quota.record_signal(self.path, 'five-hour', limited=True, recorded_at=self.NOW-10)
        for machine, role in ((None, 'assistant'), ('unknown-machine', 'assistant'), ('host-machine', 'system')):
            with self.subTest(machine=machine, role=role):
                reply = self.reply('claude', identity=str(machine))
                reply['content']['type'] = role
                self.host_session([reply], machine=machine)
                snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
                self.assertTrue(snap['limited'])
                self.assertTrue(snap['seven_day']['blocked'])
                self.assertEqual(self.rows('quota_recoveries'), [])
        self.assertEqual(len(self.rows('claude_usage_ledger')), 3)

    def test_post_reset_success_publishes_its_own_recovery_edge_once(self):
        self.weekly(100, limited=True, at=self.NOW-10, reset=self.NOW)
        quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.host_session([self.reply('claude', at=self.NOW+1)])
        with mock.patch.dict(os.environ, COCODB_SA_HAPI_MACHINE_ID='host-machine'):
            quota.sync_claude_usage(self.path, self.client, now=self.NOW+2)
            quota.sync_claude_usage(self.path, self.client, now=self.NOW+3)
        self.assertEqual([row['source'] for row in self.rows('quota_recoveries')], ['hapi_success'])
        self.assertEqual([(row['kind'], row['reason']) for row in self.rows('owner_control_events')],
                         [('quota_recovered', 'provider_reset'), ('quota_recovered', 'hapi_success')])

    def test_probe_and_success_attestations_for_one_episode_each_publish_once(self):
        self.weekly(limited=True, at=self.NOW-10)
        probe = self.probe('claude', self.probe_client([self.reply('claude', usage=False)]))
        self.assertEqual(probe['status'], 'recovered')
        # Independently confirmed evidence can reach the writer for the same episode.
        data = dict(request_id='hapi_success:claude:seven_day:real-call:reply',
                    session_id='real-call', msg_id='reply')
        with journal.transaction(self.path) as conn:
            self.assertIsNone(quota._write_recovery(conn, 'claude', 'seven_day', 'hapi_success', self.NOW+1, data))
            self.assertIsNotNone(quota._write_recovery(conn, 'claude', 'seven_day', 'hapi_success', self.NOW+1, data))
        recoveries = self.rows('quota_recoveries')
        self.assertEqual([(row['source'], row['window']) for row in recoveries],
                         [('hapi_probe', 'seven_day'), ('hapi_success', 'seven_day')])
        self.assertEqual(recoveries[0]['signals_json'], recoveries[1]['signals_json'])
        events = self.rows('owner_control_events')
        self.assertEqual([(row['kind'], row['reason']) for row in events],
                         [('quota_recovered', 'hapi_probe'), ('quota_recovered', 'hapi_success')])
        self.assertEqual(len({row['event_id'] for row in events}), 2)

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
                def response(endpoint):
                    if endpoint == '/api/sessions/probe-session':
                        return {'session': {'active': True}}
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

    def test_probe_reply_can_attest_after_limit_recorded_during_probe(self):
        self.weekly(limited=True, at=self.NOW-10)
        client = self.probe_client()

        def response(endpoint):
            if endpoint == '/api/sessions/probe-session':
                return {'session': {'active': True}}
            quota.record_signal(self.path, 'during-probe', limited=True, recorded_at=self.NOW+1)
            return {'messages': [self.reply('claude', at=self.NOW+2, usage=False)]}

        client.get.side_effect = response
        result = self.probe('claude', client)
        self.assertEqual(result['status'], 'recovered')
        self.assertFalse(result['quota']['limited'])
        self.assertFalse(result['quota']['seven_day']['blocked'])
        self.assertEqual([(row['window'], row['confirmed_at']) for row in self.rows('quota_recoveries')],
                         [('five_hour', self.NOW+2), ('seven_day', self.NOW+2)])
        self.assertEqual([row['kind'] for row in self.rows('owner_control_events')], ['quota_recovered']*2)

    def test_each_window_publishes_reset_while_other_window_remains_blocked(self):
        for window, other in (('five_hour', 'seven_day'), ('seven_day', 'five_hour')):
            with self.subTest(window=window):
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM claude_quota_signals')
                    conn.execute('DELETE FROM owner_control_events')
                for note, seconds in ((window, 30), (other, 600)):
                    quota.record_signal(self.path, note, limited=True, reset_at=self.NOW+seconds, note=note)
                snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW+30)
                self.assertEqual(snap['limited'], other == 'five_hour')
                self.assertEqual(snap['seven_day']['blocked'], other == 'seven_day')
                quota.sync_claude_usage(self.path, self.client, now=self.NOW+31)
                self.assertEqual([(row['kind'], row['reason']) for row in self.rows('owner_control_events')],
                                 [('quota_recovered', 'provider_reset')])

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
        message = {'id': 'blocked', 'createdAt': (self.NOW+1)*1000, 'content': {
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

    def test_drain_never_probes_exhausted_pool_without_an_eligible_candidate(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        with mock.patch.dict(os.environ, COCODB_QUOTA_PROBE_ENABLED='1'), \
             mock.patch('bridge.quota.probe_exhausted_pool') as probe:
            self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver,
                                                     pool='claude')['promoted'], [])
            probe.assert_not_called()
            self.assertEqual(self.start()['status'], 'quota_queued')
            head, = self.rows('owner_quota_queue')
            journal.set_hold(self.path, head['task_ref'], 'owner', True, 1, 'park')
            self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver,
                                                     pool='claude')['promoted'], [])
            probe.assert_not_called()
            self.assertEqual(self.rows('owner_quota_queue'), [head])
            journal.set_hold(self.path, head['task_ref'], 'owner', False, 2, 'continue')
            with mock.patch('bridge.task_lifecycle.gate', return_value={'status': 'held',
                            'reason': 'github_unverified', 'task_ref': head['task_ref']}):
                self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver,
                                                         pool='claude')['promoted'], [])
            probe.assert_not_called()
            with journal.transaction(self.path) as conn:
                conn.execute('UPDATE owner_quota_queue SET draining_at=?', (self.NOW,))
            self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver,
                                                     pool='claude')['promoted'], [])
            probe.assert_not_called()
            with journal.transaction(self.path) as conn:
                conn.execute('UPDATE owner_quota_queue SET draining_at=NULL')
            probe.return_value = {'status': 'exhausted'}
            self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver,
                                                     pool='claude')['promoted'], [])
            probe.assert_called_once_with(self.path, 'claude', self.client)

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

    def test_drain_weekly_probe_recovery_keeps_remaining_five_hour_limit_queued(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        self.assertEqual(self.start()['reason'], 'seven_day_limited')
        probe_client = self.probe_client()

        def response(endpoint):
            if endpoint == '/api/sessions/probe-session':
                return {'session': {'active': True}}
            quota.record_signal(self.path, 'five-hour-limit', limited=True, recorded_at=self.NOW)
            return {'messages': [self.reply('claude', usage=False)]}

        probe_client.get.side_effect = response
        original_probe = quota.probe_exhausted_pool

        def probe(path, pool, client):
            return original_probe(path, pool, probe_client, machine_id='machine', directory='/work', now=self.NOW)

        with mock.patch.dict(os.environ, COCODB_QUOTA_PROBE_ENABLED='1'), \
             mock.patch('bridge.quota.probe_exhausted_pool', side_effect=probe), \
             mock.patch('bridge.owner.start') as start:
            result = owner.drain_quota_queue(self.path, self.client, self.resolver, pool='claude')
        start.assert_not_called()
        self.assertEqual(result['promoted'], [])
        self.assertTrue(result['quota']['limited'])
        self.assertFalse(result['quota']['seven_day']['blocked'])

    def test_fresh_statusline_lower_usage_recovers_each_window_independently(self):
        self.weekly(99, at=self.NOW-10, reset=self.NOW+600)
        quota.record_signal(self.path, 'five-hour', limited=True, recorded_at=self.NOW-8, reset_at=self.NOW+200)
        path = self.configure_statusline_file()
        path.write_text(json.dumps({'updated_at': self.NOW, 'seven_day': {
            'used_percentage': 17, 'resets_at': self.NOW+600}}))
        snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertEqual(snap['seven_day']['utilization_pct'], 17)
        self.assertFalse(snap['seven_day']['blocked'])
        self.assertTrue(snap['limited'])
        self.assertEqual([row['kind'] for row in self.rows('owner_control_events')], ['quota_recovered'])

        updated = datetime.fromtimestamp(self.NOW+1, timezone.utc).isoformat()
        path.write_text(json.dumps({'updated_at': updated, 'five_hour': {
            'utilization': .12, 'resetsAt': self.NOW+200}}))
        # A queued or new launch can see the snapshot while a 5h hard limit blocks HAPI sampling.
        with mock.patch('time.time', return_value=self.NOW+1):
            self.assertEqual(self.start()['status'], 'created')
        snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW+2)
        self.assertEqual(snap['utilization_pct'], 12)
        self.assertFalse(snap['limited'])
        self.assertEqual(snap['seven_day']['utilization_pct'], 17)
        self.assertEqual([row['kind'] for row in self.rows('owner_control_events')], ['quota_recovered']*2)

    def test_fresh_statusline_high_usage_blocks_both_windows_and_older_snapshot_is_ignored(self):
        path = self.configure_statusline_file()
        path.write_text(json.dumps({'updated_at': self.NOW, 'five_hour': {
            'used_percentage': 94, 'resets_at': self.NOW+1000}, 'seven_day': {
            'used_percentage': 96, 'resets_at': self.NOW+2000}}))
        snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertEqual(snap['utilization_pct'], 94)
        self.assertTrue(snap['seven_day']['blocked'])
        self.assertEqual(self.start()['reason'], 'seven_day_threshold')
        path.write_text(json.dumps({'updated_at': self.NOW-1, 'seven_day': {
            'used_percentage': 0, 'resets_at': self.NOW+4000}}))
        resampled = quota.sync_claude_usage(self.path, self.client, now=self.NOW+1)
        self.assertEqual(resampled['seven_day']['utilization_pct'], 96)
        self.assertEqual(len(self.rows('claude_quota_signals')), 2)
        self.assertEqual(self.rows('owner_control_events'), [])

    def test_signal_refresh_and_probe_have_distinct_events_for_one_episode(self):
        observed, reset = self.NOW-2, self.NOW+600
        self.weekly(92, at=observed, reset=reset)
        self.assertTrue(self.snapshot(observed)['seven_day']['blocked'])
        self.weekly(3, at=self.NOW-1, reset=reset)
        quota.sync_claude_usage(self.path, self.client, now=self.NOW)

        # A late hard-limit attestation upgrades the same observation in place.
        self.weekly(100, limited=True, at=observed, reset=reset)
        self.assertTrue(self.snapshot()['seven_day']['limited'])
        result = self.probe('claude', self.probe_client([self.reply('claude', usage=False)]))
        self.assertEqual(result['status'], 'recovered')
        self.assertEqual([(row['source'], row['window']) for row in self.rows('quota_recoveries')],
                         [('hapi_probe', 'seven_day')])
        events = self.rows('owner_control_events')
        self.assertEqual([(row['kind'], row['reason']) for row in events],
                         [('quota_recovered', 'signal_refresh'), ('quota_recovered', 'hapi_probe')])
        self.assertEqual(len({row['event_id'] for row in events}), 2)

    def test_statusline_wakes_once_on_threshold_clear_and_stays_quiet_on_low_ticks(self):
        path = self.configure_statusline_file()
        for tick, (pct, blocked, wakes) in enumerate((
                (10, False, 0), (92, True, 0), (3, False, 1), (4, False, 1), (2, False, 1))):
            with self.subTest(tick=tick):
                now = self.NOW+tick
                path.write_text(json.dumps({'updated_at': now, 'seven_day': {
                    'used_percentage': pct, 'resets_at': self.NOW+600}}))
                quota.sync_claude_rate_limits(self.path, now=now)
                weekly = self.snapshot(now)['seven_day']
                self.assertEqual((weekly['utilization_pct'], weekly['blocked']), (pct, blocked))
                self.assertEqual([(row['kind'], row['reason']) for row in self.rows('owner_control_events')],
                                 [('quota_recovered', 'signal_refresh')]*wakes)

    def test_statusline_does_not_reopen_older_episodes_after_refresh(self):
        self.weekly(92, at=self.NOW-2, reset=self.NOW+300)
        self.weekly(96, at=self.NOW-1, reset=self.NOW+900)
        path = self.configure_statusline_file()
        for tick, (pct, reset) in enumerate(((10, 900), (92, 600), (3, 600), (2, 600))):
            now = self.NOW+tick
            path.write_text(json.dumps({'updated_at': now, 'seven_day': {
                'used_percentage': pct, 'resets_at': self.NOW+reset}}))
            quota.sync_claude_rate_limits(self.path, now=now)
        self.assertEqual([(row['kind'], row['reason']) for row in self.rows('owner_control_events')],
                         [('quota_recovered', 'signal_refresh'), ('quota_recovered', 'signal_refresh')])

    def test_statusline_reset_advance_replaces_old_limit_and_retains_new_utilization(self):
        self.weekly(100, limited=True, at=self.NOW-10, reset=self.NOW+600)
        path = self.configure_statusline_file()
        path.write_text(json.dumps({'updated_at': self.NOW, 'seven_day': {
            'used_percentage': 86, 'resets_at': self.NOW+7200}}))
        weekly = quota.sync_claude_usage(self.path, self.client, now=self.NOW)['seven_day']
        self.assertFalse(weekly['limited'])
        self.assertEqual(weekly['utilization_pct'], 86)
        self.assertTrue(weekly['blocked'])
        quota.sync_claude_usage(self.path, self.client, now=self.NOW+1)
        self.assertEqual([(row['kind'], row['reason']) for row in self.rows('owner_control_events')],
                         [('quota_recovered', 'provider_reset')])

    def test_statusline_recovers_both_windows_during_hapi_sampling_error(self):
        self.weekly(100, limited=True, at=self.NOW-10)
        quota.record_signal(self.path, 'five-hour', limited=True, recorded_at=self.NOW-10)
        path = self.configure_statusline_file()
        reading = {'used_percentage': 0, 'resets_at': self.NOW+600}
        path.write_text(json.dumps({'updated_at': self.NOW, 'five_hour': reading, 'seven_day': reading}))
        with mock.patch.object(self.client, 'get', side_effect=hapi.HapiError('offline')):
            snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertFalse(snap['coverage_complete'])
        self.assertEqual(snap['estimation_mode'], 'five_hour_signal_fallback')
        self.assertFalse(snap['limited'])
        self.assertFalse(snap['seven_day']['blocked'])
        self.assertEqual([row['kind'] for row in self.rows('owner_control_events')], ['quota_recovered']*2)

    def test_statusline_missing_unreadable_stale_future_and_invalid_files_are_ignored(self):
        self.weekly(100, limited=True, at=self.NOW-10, reset=self.NOW+600)
        path = self.configure_statusline_file()
        self.assertTrue(quota.sync_claude_usage(self.path, self.client, now=self.NOW)['seven_day']['limited'])
        path.mkdir()
        self.assertTrue(quota.sync_claude_usage(self.path, self.client, now=self.NOW)['seven_day']['limited'])
        path.rmdir()
        reading = {'used_percentage': 0, 'resets_at': self.NOW+600}
        for value in ('invalid-json', json.dumps({'updated_at': self.NOW, 'seven_day': {'used_percentage': True}}),
                      *[json.dumps({'updated_at': at, 'seven_day': reading})
                        for at in (self.NOW-1800, self.NOW+60, self.NOW+600)]):
            with self.subTest(value=value):
                path.write_text(value)
                self.assertTrue(quota.sync_claude_usage(self.path, self.client, now=self.NOW)['seven_day']['limited'])
        self.assertEqual(len(self.rows('claude_quota_signals')), 1)
        self.assertEqual(self.rows('owner_control_events'), [])

    def test_statusline_accepts_bounded_host_clock_skew(self):
        path = self.configure_statusline_file()
        for skew, pct in ((0.25, 10), (5.0, 20)):
            with self.subTest(skew=skew):
                observed = self.NOW+skew
                path.write_text(json.dumps({'updated_at': observed, 'five_hour': {
                    'used_percentage': pct, 'resets_at': self.NOW+600}}))
                quota.sync_claude_rate_limits(self.path, now=self.NOW)
                self.assertEqual(self.snapshot()['utilization_pct'], pct)
                self.assertEqual(self.rows('claude_quota_signals')[-1]['recorded_at'], observed)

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
        for name in ('WEEKLY_WINDOW_SECONDS', 'SIGNAL_TTL_SECONDS'):
            for value in ('0', '-1', 'nan'):
                with mock.patch.dict(os.environ, {'COCODB_CLAUDE_' + name: value}):
                    with self.assertRaises(ValueError):
                        quota.Config.from_env()


if __name__ == '__main__':
    unittest.main()
