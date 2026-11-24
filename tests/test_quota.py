"""Limit-first gates, per-episode calibration and full-pool reserves."""
import hashlib
import os
import unittest
from unittest import mock

from bridge import journal, owner, quota
import test_p10_f3_quota as fixtures


class QuotaCalibrationTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    start = fixtures.QuotaTests.start
    actor = fixtures.QuotaTests.actor
    resolver = staticmethod(fixtures.QuotaTests.resolver)
    ordinary = fixtures.QuotaTests.ordinary
    agy_ordinary = fixtures.QuotaTests.agy_ordinary
    NOW = 2_000_000_000.0
    AGY_BANNER = '\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 2h2m27s.\n'

    def api(self, pool):
        if pool == 'agy':
            return quota.record_agy_messages, quota.evaluate_agy_quota, quota._agy_signals
        return quota.record_messages, quota.evaluate_quota, quota._signals

    def test_defaults_and_environment_overrides(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(quota.Config.from_env().token_budget, 30_000_000)
            self.assertEqual(quota.AgyConfig.from_env().token_budget, 17_000_000)
            self.assertEqual(quota.AgyConfig.from_env().max_concurrent_neon_owners, 2)
        for pool in ('agy', 'claude'):
            _, evaluate, _ = self.api(pool)
            snap = evaluate(self.path, now=self.NOW)
            self.assertEqual(snap['initial_token_budget'], 1000)
            self.assertEqual(snap['token_budget'], 1000)
            self.assertIsNone(snap['calibrated_token_budget'])
            self.assertEqual(snap['calibration_samples_count'], 0)
        self.assertEqual(quota.evaluate_quota(self.path, config=quota.Config(token_budget=1234))['token_budget'], 1234)
        self.assertEqual(quota.evaluate_agy_quota(self.path, config=quota.AgyConfig(token_budget=4321))['token_budget'], 4321)

    def test_agy_live_banner_all_envelopes_and_reset_fallback(self):
        for index, kind in enumerate(('message', 'event', 'error', 'rate_limit_event')):
            quota._agy_signals(self.path, str(index), {'type': kind, 'message': self.AGY_BANNER}, self.NOW)
        quota._agy_signals(self.path, 'fallback', {'type': 'message', 'message': '⚠ usage limit reached; resets unknown'}, self.NOW)
        quota._agy_signals(self.path, 'invalid-field', {'five_hour': {'limited': True, 'reset_at': 'unknown'}}, self.NOW)
        with journal.connect(self.path) as conn:
            rows = {row['source']: row['reset_at'] for row in conn.execute('SELECT * FROM agy_quota_signals')}
        for index in range(4):
            self.assertEqual(rows[str(index)], self.NOW + 7347)
        self.assertEqual(rows['fallback'], self.NOW + 18000)
        self.assertEqual(rows['invalid-field'], self.NOW + 18000)
        snap = quota.evaluate_agy_quota(self.path, now=self.NOW)
        self.assertTrue(snap['exhausted'])
        self.assertEqual(snap['exhausted_until'], self.NOW + 18000)

    def test_claude_banner_structured_pipe_and_fallback(self):
        banners = (
            {'type': 'message', 'message': '5-hour limit reached; resets in 2h 10m'},
            {'type': 'message', 'text': "You've hit your limit · resets unknown"},
            {'type': 'error', 'message': "Request failed: You've hit your limit; resets in 1h"},
            {'type': 'event', 'text': 'Claude AI usage limit reached|2000000600|100|five_hour'},
            {'five_hour': {'status': 'limited', 'reset_at': 'not-a-date'}},
        )
        for index, value in enumerate(banners):
            quota._signals(self.path, str(index), value, self.NOW)
        with journal.connect(self.path) as conn:
            rows = {row['source']: row['reset_at'] for row in conn.execute('SELECT * FROM claude_quota_signals')}
        self.assertEqual(rows, {'0': self.NOW+7800, '1': self.NOW+18000, '2': self.NOW+3600,
                                '3': self.NOW+600, '4': self.NOW+18000})
        quota._signals(self.path, 'warning', {'text': 'Claude AI usage limit warning|2000000600|75|five_hour'}, self.NOW)
        snap = quota.evaluate_quota(self.path, now=self.NOW)
        self.assertEqual(snap['exhausted_until'], self.NOW+18000)
        self.assertTrue(snap['limited'])

    def test_normal_prose_and_user_banner_never_exhaust_pools(self):
        for pool in ('agy', 'claude'):
            record, evaluate, _ = self.api(pool)
            for index, kind in enumerate(('message', 'reasoning', 'text', 'thinking', 'tool-call-result')):
                record(self.path, 'prose-'+str(index), None, [{'id': str(index), 'createdAt': self.NOW*1000,
                    'content': {'type': kind, 'message': 'The assistant quoted "quota reached", "429", '
                        '"⚠ Individual quota reached", "5-hour limit reached", "Claude AI usage limit reached|2000000600|100|five_hour" and "You\'ve hit your limit" as examples.'}}])
            record(self.path, 'user', None, [{'id': 'user', 'createdAt': self.NOW*1000, 'role': 'user',
                'content': {'type': 'message', 'message': self.AGY_BANNER if pool == 'agy' else "You've hit your limit"}}])
            self.assertFalse(evaluate(self.path, now=self.NOW)['limited'])

    def test_short_agy_or_claude_exhaustion_syncs_without_dispatch_and_recovers(self):
        with mock.patch('time.time', return_value=self.NOW) as clock:
            for pool, number in (('claude', 1), ('agy', 11)):
                with self.subTest(pool=pool):
                    record, evaluate, _ = self.api(pool)
                    with journal.transaction(self.path) as conn:
                        conn.execute("UPDATE owner_instances SET native_session_id='native-' || hapi_session_id WHERE native_session_id IS NOT NULL")
                    actor = self.actor(number, neon=pool == 'agy', ready=True)
                    sid = actor['hapi_session_id']
                    record(self.path, 'live-'+pool, None, [{'id': 'limit', 'createdAt': self.NOW*1000,
                        'content': {'type': 'message', 'message': '⚠ Individual quota reached. Resets in 30m.' if pool == 'agy' else '5-hour limit reached; resets in 2h2m27s'}}])
                    data = {'task_ref': actor['task_ref'], 'ticket_id': f't-{number}', 'assignment_id': f'a-{number}',
                        'inputs': [{'input_id': 'later-'+pool, 'source': 'control', 'source_event_id': 'later-'+pool,
                            'text': 'continue', 'payload_sha256': hashlib.sha256(b'continue').hexdigest()}]}
                    with journal.transaction(self.path) as conn:
                        conn.execute('''INSERT INTO operations
                            (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,
                             machine_id,created_at,updated_at,kind,caller_owner_epoch,caller_hapi_session_id)
                            VALUES (?,?,?,'worker',1,'running','fp','machine',?,?,'worker',1,?)''',
                            ('worker-'+pool, 'worker-slot-'+pool, actor['task_ref'], self.NOW, self.NOW, sid))
                    journal.finish_operation(self.path, 'worker-'+pool, 'result_received', 'result')
                    with mock.patch.object(self.client, 'get', wraps=self.client.get) as get, \
                         mock.patch.object(self.client, 'post', wraps=self.client.post) as post:
                        with journal.transaction(self.path) as conn:
                            result = quota.admit(conn, {'task_ref': 'direct-'+pool, 'owner_mode': 'single_'+('neon' if pool == 'agy' else 'opus')}, pool)
                            self.assertEqual(result['reason'], 'five_hour_limited')
                            conn.execute('DELETE FROM owner_quota_queue WHERE task_ref=?', ('direct-'+pool,))
                        queued = self.start(number+1, neon=pool == 'agy')
                        self.assertEqual((queued['status'], queued['reason']), ('quota_queued', 'five_hour_limited'))
                        self.assertEqual(self.start(number, neon=pool == 'agy')['status'], 'held')
                        self.assertEqual(owner.deliver(self.path, data, self.client)['status'], 'held')
                        self.assertEqual(owner.flush_worker(self.path, 'worker-'+pool, self.client)['status'], 'held')
                        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver, pool=pool)['promoted'], [])
                        self.assertIn(mock.call('/api/sessions'), get.call_args_list)
                        post.assert_not_called()
                    until = evaluate(self.path, now=self.NOW)['exhausted_until']
                    self.assertTrue(evaluate(self.path, now=until-1)['exhausted'])
                    recovered = evaluate(self.path, now=until)
                    self.assertFalse(recovered['limited'])
                    self.assertFalse(recovered['exhausted'])
                    self.assertIsNone(recovered['exhausted_until'])
                    clock.return_value = until
                    self.assertEqual(owner.deliver(self.path, data, self.client)['status'], 'delivered')
                    self.assertEqual(owner.flush_worker(self.path, 'worker-'+pool, self.client)['status'], 'queued')
                    drained = owner.drain_quota_queue(self.path, self.client, self.resolver, pool=pool)
                    self.assertEqual(drained['promoted'][0]['status'], 'created')
                    clock.return_value = self.NOW

    def test_four_calibration_events_are_persisted_idempotent_and_latest_three(self):
        for pool in ('agy', 'claude'):
            with self.subTest(pool=pool):
                record, evaluate, _ = self.api(pool)
                samples = (5_000_000, 3_200_000, 4_000_000, 3_500_000)
                for index, count in enumerate(samples):
                    observed = self.NOW - (3-index)*20000
                    usage = fixtures.tokens('usage-'+str(index), count, observed)
                    if pool == 'agy':
                        usage['content']['content']['data']['message']['model'] = 'gemini-neon'
                    messages = [{'id': 'limit-'+str(index), 'createdAt': observed*1000,
                                 'content': {'type': 'message', 'message': self.AGY_BANNER if pool == 'agy' else '5-hour limit reached'}}, usage]
                    for _ in range(2):
                        record(self.path, 'calibration', None, messages)
                with journal.connect(self.path) as conn:
                    rows = conn.execute('SELECT * FROM quota_calibration_samples WHERE pool=? ORDER BY observed_at', (pool,)).fetchall()
                    self.assertEqual([row['window_weighted_tokens'] for row in rows], list(samples))
                    self.assertTrue(all(row['reset_at'] > row['observed_at'] for row in rows))
                    self.assertTrue(all(row['source'] == 'hapi:calibration' for row in rows))
                snap = evaluate(self.path, now=self.NOW)
                self.assertEqual(snap['calibration_samples_count'], 4)
                self.assertEqual(snap['initial_token_budget'], 1000)
                self.assertEqual(snap['calibrated_token_budget'], 2_880_000)
                self.assertEqual(snap['token_budget'], 2_880_000)

    def test_old_low_sample_is_discarded_after_three_positive_samples(self):
        for pool in ('agy', 'claude'):
            with journal.transaction(self.path) as conn:
                for index, count in enumerate((100, 3200, 4000, 3500, 0)):
                    conn.execute("""INSERT INTO quota_calibration_samples
                        (pool,source,observed_at,window_weighted_tokens) VALUES (?,?,?,?)""",
                        (pool, 'history', self.NOW+index, count))
            _, evaluate, _ = self.api(pool)
            snap = evaluate(self.path, now=self.NOW+5)
            self.assertEqual(snap['token_budget'], 4320 if pool == 'claude' else 2880)
            self.assertEqual(snap['calibration_samples_count'], 5)

    def test_cooldown_repeats_keep_first_hit_peak_and_earliest_reset(self):
        for pool in ('agy', 'claude'):
            with self.subTest(pool=pool):
                record, evaluate, _ = self.api(pool)
                signal = quota.record_agy_signal if pool == 'agy' else quota.record_signal
                def usage(identity, count, observed):
                    message = fixtures.tokens(identity, count, observed)
                    if pool == 'agy':
                        message['content']['content']['data']['message']['model'] = 'gemini-neon'
                    record(self.path, 'episode-'+pool, None, [message])

                usage('steady', 3_250_000, self.NOW-1000)
                usage('expiring', 360_000, self.NOW-17900)
                signal(self.path, 'first', limited=True, recorded_at=self.NOW, reset_at=self.NOW+7200)
                # A later sync discovers usage that rolls out during the cooldown.
                usage('backfilled', 70_000, self.NOW-17800)
                signal(self.path, 'peak', limited=True, recorded_at=self.NOW+50, reset_at=self.NOW+11200)
                signal(self.path, 'decay', limited=True, recorded_at=self.NOW+300, reset_at=self.NOW+7300)
                with journal.connect(self.path) as conn:
                    rows = conn.execute('SELECT * FROM quota_calibration_samples WHERE pool=?', (pool,)).fetchall()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]['source'], 'first')
                self.assertEqual(rows[0]['observed_at'], self.NOW)
                self.assertEqual(rows[0]['reset_at'], self.NOW+7200)
                self.assertEqual(rows[0]['window_weighted_tokens'], 3_680_000)
                snap = evaluate(self.path, now=self.NOW+300)
                self.assertEqual(snap['weighted_tokens'], 3_250_000)
                self.assertEqual(snap['token_budget'], .9*3_680_000)
                self.assertFalse(snap['budget_adjusted_upward'])

    def test_episode_reset_tolerance_is_inclusive_and_keeps_earlier_hit(self):
        for pool in ('agy', 'claude'):
            signal = quota.record_agy_signal if pool == 'agy' else quota.record_signal
            # Distinct consecutive episodes after reset must stay separate even if resets are <30m apart.
            signal(self.path, 'ep-a', limited=True, recorded_at=self.NOW, reset_at=self.NOW+600)
            signal(self.path, 'ep-a-jitter', limited=True, recorded_at=self.NOW+610, reset_at=self.NOW+650)
            signal(self.path, 'ep-a-earlier', limited=True, recorded_at=self.NOW-100, reset_at=self.NOW+590)
            signal(self.path, 'ep-b', limited=True, recorded_at=self.NOW+660, reset_at=self.NOW+1800)
            # Out-of-order backfill closest to ep-b folds into ep-b, not ep-a.
            signal(self.path, 'ep-b-earlier', limited=True, recorded_at=self.NOW+640, reset_at=self.NOW+1790)
            with journal.connect(self.path) as conn:
                rows = conn.execute('SELECT * FROM quota_calibration_samples WHERE pool=? ORDER BY observed_at', (pool,)).fetchall()
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]['observed_at'], self.NOW-100)
            self.assertEqual(rows[0]['reset_at'], self.NOW+590)
            self.assertEqual(rows[1]['observed_at'], self.NOW+640)
            self.assertEqual(rows[1]['reset_at'], self.NOW+1790)

    def test_unlimited_usage_adjusts_budget_upward_until_next_real_banner(self):
        for pool in ('agy', 'claude'):
            with self.subTest(pool=pool):
                record, evaluate, _ = self.api(pool)
                signal = quota.record_agy_signal if pool == 'agy' else quota.record_signal
                with journal.transaction(self.path) as conn:
                    conn.execute('''INSERT INTO quota_calibration_samples
                        (pool,source,observed_at,reset_at,window_weighted_tokens)
                        VALUES (?,?,?,?,?)''',
                        (pool, 'old-episode', self.NOW-45000, self.NOW-40000, 2_800_000/.9))
                for identity, count in (('at-budget', 2_800_000), ('headroom', 600_000)):
                    message = fixtures.tokens(identity, count, self.NOW)
                    if pool == 'agy':
                        message['content']['content']['data']['message']['model'] = 'gemini-neon'
                    record(self.path, 'headroom-'+pool, 'managed-owner', [message])
                    snap = evaluate(self.path, now=self.NOW)
                    self.assertEqual(snap['budget_adjusted_upward'], pool == 'claude' or identity == 'headroom')
                signal(self.path, 'warning', utilization_pct=90, recorded_at=self.NOW)
                snap = evaluate(self.path, now=self.NOW)
                self.assertFalse(snap['limited'])
                self.assertEqual(snap['token_budget'], 4_200_000 if pool == 'claude' else 3_400_000)
                self.assertEqual(snap['calibrated_token_budget'], 2_800_000)
                self.assertLessEqual(snap['utilization_pct'], 100)
                expected_pct = 3_400_000 / 4_200_000 * 100 if pool == 'claude' else 100
                self.assertEqual(snap['managed_owner_pct'], expected_pct)
                self.assertEqual(snap['per_owner_pct']['managed-owner'], expected_pct)
                self.assertEqual(snap['calibration_samples_count'], 1)
                # Continued growth past headroom cap must NOT ratchet token_budget unboundedly.
                cap_msg = fixtures.tokens('over-cap', 2_000_000, self.NOW)
                if pool == 'agy':
                    cap_msg['content']['content']['data']['message']['model'] = 'gemini-neon'
                record(self.path, 'headroom-'+pool, 'managed-owner', [cap_msg])
                capped = evaluate(self.path, now=self.NOW)
                self.assertTrue(capped['budget_adjusted_upward'])
                self.assertEqual(capped['token_budget'], 2_800_000 * quota.UPWARD_BUDGET_HEADROOM)
                self.assertGreater(capped['utilization_pct'], 100)
                # Re-sync real limit banner at 5.5M to verify downward recalibration still wins.
                message = fixtures.tokens('limit-usage', 100_000, self.NOW+1)
                if pool == 'agy':
                    message['content']['content']['data']['message']['model'] = 'gemini-neon'
                record(self.path, 'headroom-'+pool, 'managed-owner', [message])
                signal(self.path, 'real-banner', limited=True, recorded_at=self.NOW+1, reset_at=self.NOW+3600)
                snap = evaluate(self.path, now=self.NOW+1)
                self.assertTrue(snap['limited'])
                self.assertFalse(snap['budget_adjusted_upward'])
                self.assertEqual(snap['calibration_samples_count'], 2)
                self.assertEqual(snap['token_budget'], .9*min(2_800_000/.9, 5_500_000))
                with journal.connect(self.path) as conn:
                    self.assertEqual(conn.execute('SELECT window_weighted_tokens FROM quota_calibration_samples WHERE pool=? AND source=?',
                                                  (pool, 'old-episode')).fetchone()[0], 2_800_000/.9)

    def test_calibration_window_excludes_boundary_and_future_usage(self):
        for pool in ('agy', 'claude'):
            record, evaluate, signal = self.api(pool)
            for identity, count, observed in (('boundary', 1_000_000, self.NOW-18000),
                                               ('inside', 1000, self.NOW), ('future', 2_000_000, self.NOW+1)):
                usage = fixtures.tokens(identity, count, observed)
                if pool == 'agy':
                    usage['content']['content']['data']['message']['model'] = 'gemini-neon'
                record(self.path, 'bounds', None, [usage])
            signal(self.path, 'bounds', {'five_hour': {'limited': True}}, self.NOW)
            self.assertEqual(evaluate(self.path, now=self.NOW)['token_budget'], 1000 if pool == 'agy' else 900)
            signal(self.path, 'zero', {'five_hour': {'limited': True}}, self.NOW+40000)
            snap = evaluate(self.path, now=self.NOW+40000)
            self.assertEqual(snap['token_budget'], 1000 if pool == 'agy' else 900)
            self.assertEqual(snap['calibration_samples_count'], 2)

    def test_full_catalogue_calibration_includes_usage_from_later_sessions(self):
        for pool in ('agy', 'claude'):
            ordinary = self.agy_ordinary if pool == 'agy' else self.ordinary
            limit = ordinary(sid='limit-'+pool)
            limit['messages'] = [{'id': 'limit', 'createdAt': self.NOW*1000,
                'content': {'type': 'message', 'message': self.AGY_BANNER if pool == 'agy' else '5-hour limit reached'}}]
            usage = ordinary(1000, sid='usage-'+pool)
            usage['messages'][0]['createdAt'] = self.NOW*1000
            sync = quota.sync_agy_usage if pool == 'agy' else quota.sync_claude_usage
            for _ in range(2):
                snap = sync(self.path, self.client, now=self.NOW)
            self.assertEqual(snap['token_budget'], 1000 if pool == 'agy' else 900)
            self.assertEqual(snap['calibration_samples_count'], 1)

    def test_reserve_counts_full_pool_and_caps_managed_when_unmanaged_missing(self):
        with mock.patch('time.time', return_value=self.NOW):
            for pool in ('agy', 'claude'):
                record, evaluate, _ = self.api(pool)
                for missing in (False, True):
                    with self.subTest(pool=pool, missing=missing):
                        with journal.transaction(self.path) as conn:
                            conn.execute('DELETE FROM '+pool+'_usage_ledger')
                            conn.execute('INSERT OR REPLACE INTO '+pool+'_quota_sampling VALUES (1,?,?,NULL)', (int(missing), self.NOW))
                        for sid, count, task in [('managed', 650 if missing else 400, 'old-owner'), ('unmanaged', 0 if missing else 250, None)]:
                            if not count:
                                continue
                            msg = fixtures.tokens(sid, count, self.NOW)
                            if pool == 'agy':
                                msg['content']['content']['data']['message']['model'] = 'gemini-neon'
                            record(self.path, sid, task, [msg])
                        snap = evaluate(self.path, now=self.NOW)
                        self.assertEqual(snap['utilization_pct'], 65)
                        self.assertEqual(snap['managed_owner_pct'], 65 if missing else 40)
                        self.assertEqual(snap['owner_capacity_remaining_pct'], 25 if pool == 'agy' and not missing else 0)
                        with journal.transaction(self.path) as conn:
                            result = quota.admit(conn, {'task_ref': 'reserve-'+pool, 'owner_mode': 'single_'+('neon' if pool == 'agy' else 'opus')}, pool)
                            if pool == 'agy' and not missing:
                                self.assertIsNone(result)
                            else:
                                self.assertEqual(result['reason'], 'looper_reserve' if pool == 'agy' else 'main_reserve')
                            conn.execute('DELETE FROM owner_quota_queue')
