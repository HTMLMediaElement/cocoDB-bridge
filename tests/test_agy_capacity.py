"""Managed Neon admission, conservative calibration and HAPI coverage contracts."""
from datetime import datetime, timedelta, timezone
import os
import unittest
from unittest import mock

from bridge import journal, quota
import test_p10_f3_quota as fixtures


class AgyCapacityTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    start = fixtures.QuotaTests.start
    resolver = staticmethod(fixtures.QuotaTests.resolver)
    agy_ordinary = fixtures.QuotaTests.agy_ordinary
    NOW = 2_000_000_000.0

    def test_real_audit_samples_cannot_collapse_default_budget(self):
        with journal.transaction(self.path) as conn:
            before = list(conn.execute('SELECT type,name,sql FROM sqlite_master ORDER BY name'))
            for index, count in enumerate((3_687_434.5, 13_303_379.6)):
                conn.execute('''INSERT INTO quota_calibration_samples
                    (pool,source,observed_at,reset_at,window_weighted_tokens)
                    VALUES ('agy',?,?,?,?)''', (str(index), self.NOW-200+index, self.NOW-100, count))
        with mock.patch.dict(os.environ, {}, clear=True):
            config = quota.AgyConfig.from_env()
        snap = quota.evaluate_agy_quota(self.path, config=config, now=self.NOW)
        self.assertEqual(config.token_budget, 17_000_000)
        self.assertEqual(snap['calibrated_token_budget'], 17_000_000)
        self.assertEqual(snap['token_budget'], 17_000_000)
        self.assertEqual(snap['budget_floor'], 17_000_000)
        self.assertIn('19M * 0.9', snap['budget_floor_basis'])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)
            self.assertEqual(list(conn.execute('SELECT type,name,sql FROM sqlite_master ORDER BY name')), before)

    def test_configured_floor_survives_small_samples_and_real_limit(self):
        quota.record_agy_signal(self.path, 'limit', limited=True,
                                recorded_at=self.NOW, reset_at=self.NOW+100)
        # Even a positive but incomplete 5h sample cannot erase an explicit baseline.
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE quota_calibration_samples SET window_weighted_tokens=10 WHERE pool='agy'")
        snap = quota.evaluate_agy_quota(self.path, now=self.NOW)
        self.assertEqual(snap['token_budget'], 1000)
        self.assertTrue(snap['limited'])
        self.assertFalse(snap['budget_adjusted_upward'])

    def test_unmanaged_pressure_leaves_one_slot_and_queues_second_owner(self):
        with mock.patch('time.time', return_value=self.NOW):
            self.agy_ordinary(850)
            snap = quota.sync_agy_usage(self.path, self.client)
            self.assertEqual(snap['pool_utilization_pct'], 85)
            self.assertEqual(snap['managed_owner_pct'], 0)
            self.assertEqual(snap['owner_capacity_remaining_pct'], 65)
            self.assertEqual(snap['effective_max_concurrent_neon_owners'], 1)
            self.assertEqual(snap['concurrency_degradation_reason'], 'pool_utilization_gte_85')
            self.assertEqual(self.start(neon=True)['status'], 'created')
            second = self.start(2, neon=True)
            self.assertEqual((second['status'], second['reason']), ('quota_queued', 'concurrency_cap'))

    def test_soft_concurrency_boundary_and_expiry(self):
        for count, expected in ((849, 2), (850, 1), (10000, 1)):
            with self.subTest(count=count):
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM agy_usage_ledger')
                journal.record_agy_usage(self.path, 'external', str(count), None,
                                         'gemini-neon', count, observed_at=self.NOW)
                snap = quota.evaluate_agy_quota(self.path, now=self.NOW)
                self.assertEqual(snap['effective_max_concurrent_neon_owners'], expected)
                self.assertEqual(snap['concurrency_degraded'], expected == 1)
                self.assertEqual(snap['owner_capacity_remaining_pct'], 65)
        snap = quota.evaluate_agy_quota(self.path, now=self.NOW+18001)
        self.assertEqual(snap['effective_max_concurrent_neon_owners'], 2)
        self.assertIsNone(snap['concurrency_degradation_reason'])

    def test_percentage_warning_alone_never_zeroes_dispatch(self):
        with mock.patch('time.time', return_value=self.NOW):
            quota.record_agy_signal(self.path, 'warning', utilization_pct=99, recorded_at=self.NOW)
            self.assertEqual(self.start(neon=True)['status'], 'created')

    def test_real_banner_and_probe_failure_block_until_recovered(self):
        with mock.patch('time.time', return_value=self.NOW):
            quota.record_agy_signal(self.path, 'banner', limited=True, recorded_at=self.NOW-2,
                                    reset_at=self.NOW+100)
            self.assertEqual(self.start(neon=True)['reason'], 'five_hour_limited')
            quota.recover_agy(self.path, {'request_id': 'available', 'provenance': 'verified'}, now=self.NOW-1)
            with journal.transaction(self.path) as conn:
                conn.execute("INSERT INTO quota_probe_state VALUES ('agy',?,'probe_failed',NULL,'probe_timeout')", (self.NOW,))
            blocked = self.start(neon=True)
            self.assertEqual(blocked['reason'], 'probe_failed')
            self.assertEqual(blocked['quota']['probe_error'], 'probe_timeout')
            quota.recover_agy(self.path, {'request_id': 'available-again', 'provenance': 'verified'}, now=self.NOW)
            self.assertEqual(self.start(neon=True)['status'], 'created')
        self.assertFalse(quota.evaluate_agy_quota(self.path, now=self.NOW+18001)['probe_failed'])

    def test_managed_share_still_limits_admission(self):
        with mock.patch('time.time', return_value=self.NOW):
            journal.record_agy_usage(self.path, 'managed', 'usage', 'old-task',
                                     'gemini-neon', 850, observed_at=self.NOW)
            self.assertEqual(self.start(neon=True)['reason'], 'pool_threshold')

    def test_failed_probe_can_be_retried_after_banner_expires(self):
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO quota_probe_state VALUES ('agy',?,'probe_failed',NULL,'probe_timeout')", (self.NOW-1801,))
        self.assertTrue(quota.evaluate_agy_quota(self.path, now=self.NOW)['exhausted'])
        client = mock.Mock()
        client.post_with_raw.return_value = ({'type': 'success', 'sessionId': 'retry'}, '{}')
        client.post.return_value = {'ok': True}
        client.get.return_value = {'messages': [{'id': 'ok', 'role': 'assistant', 'content': 'OK'}]}
        client.get.side_effect = lambda endpoint: ({'session': {'active': True}}
            if endpoint == '/api/sessions/retry' else client.get.return_value)
        result = quota.probe_exhausted_pool(self.path, 'agy', client, machine_id='machine',
                                            directory='/work', now=self.NOW)
        self.assertEqual(result['status'], 'recovered')
        self.assertFalse(result['quota']['probe_failed'])
        self.assertFalse(result['quota']['exhausted'])

    def test_missing_requires_unmanaged_assistant_turn(self):
        sessions = {
            'empty': [],
            'user': [{'id': 'u', 'role': 'user', 'content': {'role': 'assistant', 'text': 'quoted'}}],
            'system': [{'id': 's', 'content': {'type': 'event', 'text': 'session opened'}}],
            'assistant': [{'id': 'a', 'content': {'role': 'agent', 'content': {'type': 'message', 'message': 'answer'}}}],
            'malformed-usage': [{'id': 'b', 'role': 'assistant', 'content': {'usage': {'input_tokens': -1}}}],
        }
        with mock.patch('time.time', return_value=self.NOW):
            for sid, messages in sessions.items():
                self.agy_ordinary(sid=sid)['messages'] = messages
            # A managed assistant without usage is excluded from the missing counter.
            actor = self.start(neon=True)
            self.client.sessions[actor['hapi_session_id']]['messages'].append(
                {'id': 'managed', 'role': 'assistant', 'content': 'answer'})
            snap = quota.sync_agy_usage(self.path, self.client)
            self.assertEqual(snap['missing_sessions'], 2)
            for sid in ('assistant', 'malformed-usage'):
                self.client.sessions.pop(sid)
            snap = quota.sync_agy_usage(self.path, self.client)
            self.assertEqual(snap['missing_sessions'], 0)
            self.assertTrue(snap['coverage_complete'])

    def test_bad_pagination_stays_visible_without_inventing_missing_turns(self):
        self.agy_ordinary()
        get = self.client.get
        with mock.patch.object(self.client, 'get', side_effect=lambda endpoint:
                {'messages': [], 'page': 'bad'} if '/looper/messages' in endpoint else get(endpoint)):
            snap = quota.sync_agy_usage(self.path, self.client, now=self.NOW)
        self.assertEqual(snap['missing_sessions'], 0)
        self.assertEqual(snap['sampling_error'], 'ValueError')
        self.assertFalse(snap['coverage_complete'])

    def test_updated_at_seconds_millis_numeric_strings_and_iso(self):
        old = self.NOW-18001
        iso = datetime.fromtimestamp(old, timezone.utc).isoformat()
        forms = (old, old*1000, str(old), str(old*1000), iso, iso.replace('+00:00', 'Z'),
                 iso.replace('+00:00', ''), '  '+iso+'  ',
                 datetime.fromtimestamp(old, timezone(timedelta(hours=8))).isoformat())
        for index, value in enumerate(forms):
            with self.subTest(value=value):
                self.assertEqual(quota._agy_session_updated_at(value), old)
                self.agy_ordinary(sid=str(index)).update(active=False, updatedAt=value)
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as get:
            snap = quota.sync_agy_usage(self.path, self.client, now=self.NOW)
        self.assertEqual(get.call_args_list, [mock.call('/api/sessions')])
        self.assertTrue(snap['coverage_complete'])

    def test_bad_updated_at_does_not_abort_other_sessions(self):
        with mock.patch('time.time', return_value=self.NOW):
            for index, value in enumerate((None, '', 'invalid', 'NaN', float('inf'), {}, True)):
                self.agy_ordinary(sid=str(index)).update(active=False, updatedAt=value)
            self.agy_ordinary(100, 'valid').update(active=False, updatedAt='2033-05-18T03:33:20Z')
            snap = quota.sync_agy_usage(self.path, self.client)
        self.assertEqual(snap['weighted_tokens'], 100)
        self.assertEqual(snap['missing_sessions'], 0)
        self.assertTrue(snap['coverage_complete'])

    def test_claude_snapshot_and_schema_are_unchanged_by_agy_pressure(self):
        before = quota.evaluate_quota(self.path, now=self.NOW, config=quota.Config(), update_modes=False)
        journal.record_agy_usage(self.path, 'external', 'heavy', None,
                                 'gemini-neon', 100_000_000, observed_at=self.NOW)
        quota.record_agy_signal(self.path, 'agy-limit', limited=True, recorded_at=self.NOW,
                                reset_at=self.NOW+100)
        quota.evaluate_agy_quota(self.path, now=self.NOW)
        after = quota.evaluate_quota(self.path, now=self.NOW, config=quota.Config(), update_modes=False)
        self.assertEqual(before, after)
        self.assertEqual(after['token_budget'], 30_000_000)
        self.assertEqual(after['main_reserve_pct'], 35)
        self.assertEqual(after['max_concurrent_opus_owners'], 2)
        self.assertEqual(after['queue_threshold_pct'], 85)
        self.assertEqual(after['dispatch_only_threshold_pct'], 70)
