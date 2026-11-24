"""Claude admission baseline, observed floors, coverage and private bootstrap."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import unittest
from unittest import mock

from bridge import bridge_daemon, cli, core_admin, hapi, journal, quota
import test_p10_f3_quota as fixtures


class ClaudeQuotaFloorTests(unittest.TestCase):
    setUp = fixtures.QuotaTests.setUp
    ordinary = fixtures.QuotaTests.ordinary
    NOW = 2_000_000_000.0

    def sample(self, count=1000, when=None):
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO quota_calibration_samples
                (pool,source,observed_at,reset_at,window_weighted_tokens)
                VALUES ('claude','old',?,?,?)''', (self.NOW-40000, self.NOW-30000, count/.9))

    def observe(self, count=14_600_000, when=None, source='verified'):
        with journal.transaction(self.path) as conn:
            quota._record_no_banner_observation(conn, source, self.NOW if when is None else when,
                                                count, 'test verified observation', self.NOW)

    def usage(self, count, when=None, identity='usage'):
        quota.record_messages(self.path, 'ordinary', None,
                              [fixtures.tokens(identity, count, self.NOW if when is None else when)])

    def rows(self, table):
        with journal.connect(self.path) as conn:
            return [dict(row) for row in conn.execute('SELECT * FROM ' + table)]

    def test_full_baseline_budget_and_single_normalization(self):
        self.sample(6_894_372.375)
        quota.record_messages(self.path, 'VM_dev', None,
            [fixtures.tokens('real', 14_596_129, self.NOW, cache_read_input_tokens=6)])
        snap = quota.evaluate_quota(self.path, now=self.NOW, config=quota.Config())
        self.assertEqual(snap['token_budget'], 30_000_000)
        self.assertEqual(snap['weighted_tokens'], 14_596_129.6)
        self.assertAlmostEqual(snap['utilization_pct'], 48.654)
        self.assertAlmostEqual(snap['owner_capacity_remaining_pct'], 16.3462346667)
        self.assertEqual((snap['active_opus_owners'], snap['managed_owner_pct']), (0, 0))
        self.assertEqual(snap['max_concurrent_opus_owners'], 2)
        self.assertFalse(snap['limited'])
        self.observe(100_000_000)
        self.assertEqual(quota.evaluate_quota(self.path, now=self.NOW, config=quota.Config())['token_budget'], 30_000_000)
        # Full 1.5*C is available even before observed usage reaches that cap.
        snap = quota.evaluate_quota(self.path, now=self.NOW, config=quota.Config(token_budget=1000))
        self.assertEqual(snap['token_budget'], 1.5 * 6_894_372.375)
        self.assertGreater(snap['utilization_pct'], 100)

    def test_no_calibration_uses_configured_baseline(self):
        self.usage(500)
        snap = quota.evaluate_quota(self.path, now=self.NOW)
        self.assertEqual((snap['token_budget'], snap['utilization_pct']), (1000, 50))
        self.assertIsNone(snap['calibrated_token_budget'])

    def test_contradiction_rejected_immutable_and_replay_audited_once(self):
        self.sample(20_000_000)
        self.observe()
        self.usage(6_000_000)
        for _ in range(3):
            quota.record_signal(self.path, 'banner', limited=True, recorded_at=self.NOW+1, reset_at=self.NOW+500)
        audit = self.rows('claude_calibration_audit')
        self.assertEqual(len(audit), 1)
        self.assertEqual(audit[0]['reason'], 'accounting_coverage_gap')
        self.assertEqual((audit[0]['raw_weighted_tokens'], audit[0]['no_banner_floor']), (6_000_000, 14_600_000))
        snap = quota.evaluate_quota(self.path, now=self.NOW+1)
        self.assertTrue(snap['limited'])
        self.assertEqual(snap['calibrated_token_budget'], 20_000_000)
        self.assertEqual(snap['calibration_samples_count'], 1)
        self.usage(10_000_000, identity='backfill')
        quota.record_signal(self.path, 'banner', limited=True, recorded_at=self.NOW+1, reset_at=self.NOW+500)
        self.assertEqual(self.rows('claude_calibration_audit'), audit)
        self.assertEqual(len(self.rows('quota_calibration_samples')), 1)
        self.assertFalse(quota.evaluate_quota(self.path, now=self.NOW+500)['limited'])

    def test_valid_banner_safety_floor_beats_old_min_and_episode_replay(self):
        self.sample(1000)
        self.observe()
        self.usage(15_000_000)
        for delta in (1, 1, 2):
            quota.record_signal(self.path, 'banner', limited=True, recorded_at=self.NOW+delta, reset_at=self.NOW+500)
        samples = self.rows('quota_calibration_samples')
        self.assertEqual(len(samples), 2)
        self.assertEqual(samples[-1]['observed_at'], self.NOW+1)
        self.assertEqual(samples[-1]['window_weighted_tokens'], 15_000_000)
        self.assertEqual(samples[-1]['calibration_floor'], 14_600_000)
        self.assertEqual(len(self.rows('claude_calibration_audit')), 1)
        snap = quota.evaluate_quota(self.path, now=self.NOW+2)
        self.assertEqual(snap['calibrated_token_budget'], 14_600_000)
        self.assertEqual(snap['calibration_diagnostic']['reason'], 'safety_factor_floored')
        # The accepted calibration retains its established floor after the fact expires.
        self.assertEqual(quota.evaluate_quota(self.path, now=self.NOW+18000)['calibrated_token_budget'], 14_600_000)

    def test_rejected_first_hit_then_valid_coverage_keeps_episode_identity(self):
        self.sample(6_894_372.375)
        self.observe()
        self.usage(6_000_000)
        quota.record_signal(self.path, 'first', limited=True, recorded_at=self.NOW+1, reset_at=self.NOW+500)
        self.assertEqual(quota.evaluate_quota(self.path, now=self.NOW+1)['calibrated_token_budget'], 6_894_372.375)
        self.usage(9_000_000, identity='backfill')
        quota.record_signal(self.path, 'later', limited=True, recorded_at=self.NOW+2, reset_at=self.NOW+600)
        sample = self.rows('quota_calibration_samples')[-1]
        self.assertEqual((sample['source'], sample['observed_at'], sample['reset_at']), ('first', self.NOW+1, self.NOW+500))
        self.assertEqual(sample['window_weighted_tokens'], 15_000_000)
        self.assertEqual(quota.evaluate_quota(self.path, now=self.NOW+2)['calibrated_token_budget'], 14_600_000)

    def test_five_hour_expiry_future_and_out_of_order_boundaries(self):
        self.observe(100, self.NOW-18000, 'expired')
        self.observe(300, self.NOW+1, 'future')
        self.observe(200, self.NOW-17999, 'inside')
        with journal.connect(self.path) as conn:
            self.assertEqual(quota._no_banner_floor(conn, self.NOW, 18000), 200)
            self.assertEqual(quota._no_banner_floor(conn, self.NOW-18001, 18000), 0)
            self.assertEqual(quota._no_banner_floor(conn, self.NOW+1, 18000), 300)
            self.assertEqual(quota._no_banner_floor(conn, self.NOW+18001, 18000), 0)
        self.usage(250)
        quota.record_signal(self.path, 'out-of-order', limited=True, recorded_at=self.NOW, reset_at=self.NOW+500)
        self.assertEqual(self.rows('claude_calibration_audit')[0]['reason'], 'accepted')

    def test_expired_observation_does_not_floor_a_new_episode(self):
        self.observe(1000)
        self.usage(1100)
        quota.record_signal(self.path, 'first', limited=True, recorded_at=self.NOW+1, reset_at=self.NOW+500)
        self.assertEqual(quota.evaluate_quota(self.path, now=self.NOW+1)['calibrated_token_budget'], 1000)
        self.usage(100, when=self.NOW+18001, identity='later')
        quota.record_signal(self.path, 'later', limited=True, recorded_at=self.NOW+18001, reset_at=self.NOW+19000)
        self.assertEqual(self.rows('claude_calibration_audit')[-1]['no_banner_floor'], 0)
        self.assertEqual(quota.evaluate_quota(self.path, now=self.NOW+18001)['calibrated_token_budget'], 90)

    def test_service_observation_complete_bounded_and_idempotent(self):
        session = self.ordinary(1000)
        session['messages'][0]['createdAt'] = self.NOW*1000
        session['messages'] += [fixtures.tokens('boundary', 2000, self.NOW-18000),
                                fixtures.tokens('future', 4000, self.NOW+1)]
        for _ in range(2):
            quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        rows = self.rows('claude_no_banner_observations')
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['weighted_tokens'], 1000)
        self.assertEqual(rows[0]['provenance'], 'complete_hapi_catalogue')

    def test_partial_page_and_same_batch_banner_never_create_observation(self):
        session = self.ordinary(1000)
        session['messages'][0]['createdAt'] = self.NOW*1000
        real_get = self.client.get
        def partial(endpoint):
            if endpoint.endswith('/messages'):
                return {'messages': session['messages'], 'page': {'hasMore': True}}
            return real_get(endpoint)
        with mock.patch.object(self.client, 'get', side_effect=partial):
            snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertFalse(snap['coverage_complete'])
        self.assertEqual(self.rows('claude_no_banner_observations'), [])
        session['messages'].append({'id': 'banner', 'createdAt': self.NOW*1000,
                                    'content': {'text': '5-hour limit reached'}})
        self.assertTrue(quota.sync_claude_usage(self.path, self.client, now=self.NOW)['limited'])
        self.assertEqual(self.rows('claude_no_banner_observations'), [])
        # A stale banner in this batch also cannot attest to no-banner state.
        session['messages'][-1]['createdAt'] = (self.NOW-40000)*1000
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM claude_quota_signals')
        quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertEqual(self.rows('claude_no_banner_observations'), [])

    def test_placeholder_exception_requires_all_three_conditions(self):
        cases = [('old-model-absent', 86401, [], False, 0),
                 ('old-gpt-label', 86401, [], False, 0),
                 ('boundary', 86400, [], False, 1),
                 ('recent', 100, [], False, 1),
                 ('ledger-ever', 86401, [], True, 1),
                 ('message-present', 86401, [{'id': 'm', 'createdAt': self.NOW*1000, 'content': {'text': 'hello'}}], False, 1)]
        for sid, age, messages, ledger, missing in cases:
            with self.subTest(sid=sid):
                self.client.sessions.clear()
                session = self.ordinary(sid=sid)
                session.update(updatedAt=(self.NOW-age)*1000, messages=messages)
                if sid == 'old-gpt-label':
                    session['model'] = 'gpt-sol'
                if ledger:
                    quota.record_messages(self.path, sid, None, [fixtures.tokens('old-ledger', 1, self.NOW-100000)])
                before = json.dumps(session, sort_keys=True)
                snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
                self.assertEqual(snap['missing_sessions'], missing)
                self.assertEqual(json.dumps(session, sort_keys=True), before)
                if missing:
                    self.assertIn(sid + ':usage_missing', snap['sampling_error'])

    def test_stale_empty_http_parse_and_catalogue_failures_remain_gaps(self):
        self.ordinary()['updatedAt'] = (self.NOW-100000)*1000
        real_get = self.client.get
        for response in (hapi.HapiError('unavailable'), {'messages': 'invalid'},
                         {'messages': [], 'page': 'invalid'}, {'messages': [], 'page': {'hasMore': True}}):
            def failed(endpoint):
                if endpoint.endswith('/messages'):
                    if isinstance(response, Exception):
                        raise response
                    return response
                return real_get(endpoint)
            with mock.patch.object(self.client, 'get', side_effect=failed):
                snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
            self.assertEqual(snap['missing_sessions'], 1)
            self.assertFalse(snap['coverage_complete'])
        with mock.patch.object(self.client, 'get', return_value={}):
            self.assertFalse(quota.sync_claude_usage(self.path, self.client, now=self.NOW)['coverage_complete'])
        self.assertEqual(self.rows('claude_no_banner_observations'), [])

    def test_partially_parseable_usage_does_not_establish_highwater(self):
        session = self.ordinary(1000)
        session['messages'][0]['createdAt'] = self.NOW*1000
        session['messages'].append(fixtures.tokens('invalid', -1, self.NOW))
        snap = quota.sync_claude_usage(self.path, self.client, now=self.NOW)
        self.assertFalse(snap['coverage_complete'])
        self.assertIn('session_usage_invalid', snap['sampling_error'])
        self.assertEqual(self.rows('claude_no_banner_observations'), [])
        session['messages'].append({'id': 'banner', 'createdAt': self.NOW*1000,
                                    'content': {'text': '5-hour limit reached'}})
        self.assertTrue(quota.sync_claude_usage(self.path, self.client, now=self.NOW)['limited'])

    def test_shell_auth_precedes_token_loading_and_no_socket_action(self):
        command = Path(__file__).resolve().parents[1] / 'bin/cocodb-bridge-sa'
        result = subprocess.run([str(command), 'owner', 'quota-import-observation', '--operator', '--json-file', '-'],
            env=dict(os.environ, COCODB_WORKER_CREDENTIAL='worker', COCODB_HAPI_TOKEN_FILE=str(self.root / 'missing-token')),
            input='{}', text=True, capture_output=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout)['error_code'], 'operator_context_required')
        self.assertEqual(result.stderr, '')
        self.assertNotIn('owner.quota-import-observation', bridge_daemon.OWNER_ACTIONS | bridge_daemon.WORKER_ACTIONS)

    def test_private_import_auth_bounds_provenance_conflict_and_migration(self):
        request = dict(source='operator-audit', observed_at=self.NOW-60, weighted_tokens=14_596_129.6,
                       provenance='verified readonly evidence.json')
        self.sample(1000)
        self.usage(100)
        with journal.transaction(self.path) as conn:
            conn.execute('DROP TABLE claude_no_banner_observations')
            conn.execute('DROP TABLE claude_calibration_audit')
            conn.execute('ALTER TABLE quota_calibration_samples DROP COLUMN calibration_floor')
            conn.execute('PRAGMA user_version=18')
            before = {}
            for (table,) in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").fetchall():
                columns = ','.join(row[1] for row in conn.execute('PRAGMA table_info(' + table + ')'))
                before[table] = (columns, [tuple(row) for row in conn.execute('SELECT ' + columns + ' FROM ' + table)])
        with mock.patch.dict(os.environ, HAPI_SESSION_ID='owner'):
            with self.assertRaises(core_admin.AdminError):
                quota.import_no_banner_observation(self.path, request, now=self.NOW)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], 18)
        for changes in ({'observed_at': None}, {'observed_at': self.NOW+1}, {'observed_at': self.NOW-18000},
                        {'weighted_tokens': float('nan')}, {'weighted_tokens': -1}, {'provenance': ''}):
            with self.assertRaises(ValueError):
                quota.import_no_banner_observation(self.path, dict(request, **changes), now=self.NOW)
        with mock.patch('time.time', return_value=self.NOW), mock.patch('sys.stdin', io.StringIO(json.dumps(request))), redirect_stdout(io.StringIO()):
            self.assertEqual(cli.main(['owner', 'quota-import-observation', '--operator', '--json-file', '-']), 0)
        quota.import_no_banner_observation(self.path, request, now=self.NOW)
        with self.assertRaisesRegex(ValueError, 'no_banner_observation_conflict'):
            quota.import_no_banner_observation(self.path, dict(request, weighted_tokens=123), now=self.NOW)
        rows = self.rows('claude_no_banner_observations')
        self.assertEqual(len(rows), 1)
        self.assertEqual(json.loads(rows[0]['operator_json'])['uid'], os.geteuid())
        self.assertEqual(rows[0]['provenance'], request['provenance'])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)
            for table, (columns, rows) in before.items():
                self.assertEqual([tuple(row) for row in conn.execute('SELECT ' + columns + ' FROM ' + table)], rows, table)
