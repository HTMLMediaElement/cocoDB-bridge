"""Quota admission, provider isolation, hooks and signed usage receipts."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest import mock

from bridge import bridge_daemon, cli, daemon_client, gate, hapi, journal, message, owner, owner_hook, quota, usage
from test_p10_f2_neon_owner import FakeHapi as NeonHapi
from test_owner_e3 import start_input, resolution


class FakeHapi(NeonHapi):
    def get(self, path):
        if path == '/api/sessions':
            return {'sessions': [dict(value, id=key) for key, value in self.sessions.items()]}
        return super().get(path)


def tokens(identity, count, when=None, **extra):
    return {'id': identity, 'createdAt': (when or time.time()) * 1000,
            'content': {'content': {'type': 'output', 'data': {
                'type': 'assistant', 'message': {'model': 'claude-opus-4',
                'usage': {'input_tokens': count, 'output_tokens': 0, **extra}}}}}}


class QuotaTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / 'journal.sqlite'
        self.env = {key: value for key, value in os.environ.items() if not key.startswith(('COCODB_', 'HAPI_'))}
        self.env.update(COCODB_JOURNAL=str(self.path), COCODB_CLAUDE_5H_TOKEN_BUDGET='1000', COCODB_AGY_5H_TOKEN_BUDGET='1000',
                        COCODB_OWNER_PROBE_COMMAND='["/bin/true"]',
                        COCODB_JOURNAL_REGISTRY=str(self.root / 'registry.json'))
        self.patch = mock.patch.dict(os.environ, self.env, clear=True)
        self.patch.start()
        self.addCleanup(self.patch.stop)
        github = mock.patch('bridge.task_lifecycle.issue_tree.api', return_value={'state': 'open'})
        github.start()
        self.addCleanup(github.stop)
        # Initialization commits in connect(); close now so its WAL checkpoint
        # cannot be deferred until cyclic garbage collection during a test.
        journal.connect(self.path, write=True).close()
        self.client = FakeHapi()

    def test_operator_recovery_invalidates_old_agy_banners_preserves_audit_and_is_pool_scoped(self):
        now = 2_000_000_000.0
        quota.record_agy_signal(self.path, 'old-banner', utilization_pct=100, limited=True,
                                recorded_at=now-10, reset_at=now+7200, note='real provider banner')
        quota.record_agy_signal(self.path, 'other-banner', limited=True, recorded_at=now-5, reset_at=now+9000)
        quota.record_signal(self.path, 'claude-banner', limited=True, recorded_at=now-10, reset_at=now+5000)
        # A normal operator utilization sample must not clear an exhaustion banner.
        quota.record_agy_signal(self.path, 'operator', utilization_pct=0, recorded_at=now-1)
        self.assertTrue(quota.evaluate_agy_quota(self.path, now=now)['exhausted'])
        request = {'request_id': 'verified-recovery', 'provenance': 'operator verified provider recovered'}
        recovered = quota.recover_agy(self.path, request, now=now)
        self.assertFalse(recovered['quota']['exhausted'])
        self.assertEqual(recovered['quota']['utilization_pct'], 0)
        self.assertTrue(quota.evaluate_quota(self.path, now=now)['exhausted'])
        with journal.connect(self.path) as conn:
            old = list(conn.execute('SELECT * FROM agy_quota_signals WHERE limited=1'))
            self.assertEqual(len(old), 2)
            audit = dict(conn.execute('SELECT * FROM quota_recoveries').fetchone())
            self.assertEqual(json.loads(audit['request_json']), request)
            self.assertEqual(json.loads(audit['operator_json'])['source'], 'private_control_plane')
            self.assertEqual(len(json.loads(audit['signals_json'])), 3)
        # Re-reading old transcript evidence cannot resurrect the old episode.
        quota.record_agy_signal(self.path, 'old-banner', utilization_pct=100, limited=True,
                                recorded_at=now-10, reset_at=now+7200, note='real provider banner')
        self.assertFalse(quota.evaluate_agy_quota(self.path, now=now+1)['exhausted'])
        # A genuinely new banner exhausts again, even with the same source/reset time.
        quota.record_agy_signal(self.path, 'old-banner', utilization_pct=100, limited=True,
                                recorded_at=now+2, reset_at=now+7200, note='new provider banner')
        again = quota.recover_agy(self.path, request, now=now+3)
        self.assertEqual(again['status'], 'duplicate')
        self.assertEqual(again['confirmed_at'], now)
        self.assertTrue(again['quota']['exhausted'])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 1)
        with self.assertRaisesRegex(ValueError, 'quota_recovery_conflict'):
            quota.recover_agy(self.path, dict(request, provenance='changed'), now=now+4)

    def test_readonly_legacy_agy_quota_remains_exhausted_until_operator_migration(self):
        now = 2_000_000_000.0
        quota.record_agy_signal(self.path, 'banner', limited=True, recorded_at=now-1, reset_at=now+7200)
        with journal.transaction(self.path) as conn:
            conn.execute('DROP TABLE quota_recoveries')
        self.assertTrue(quota.evaluate_agy_quota(self.path, now=now, update_modes=False)['exhausted'])
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT name FROM sqlite_master WHERE name='quota_recoveries'").fetchone())
        self.assertFalse(quota.recover_agy(self.path, {'request_id': 'migration', 'provenance': 'verified'}, now=now)['quota']['exhausted'])

    def test_quota_recovery_rejects_managed_sessions_before_any_migration(self):
        from bridge import core_admin
        with journal.transaction(self.path) as conn:
            conn.execute('DROP TABLE quota_recoveries')
        for name in ('COCODB_OWNER_CREDENTIAL', 'COCODB_WORKER_CREDENTIAL', 'HAPI_SESSION_ID'):
            with mock.patch.dict(os.environ, {name: 'managed'}):
                with self.assertRaisesRegex(core_admin.AdminError, 'operator_context_required'):
                    quota.recover_agy(self.path, {'request_id': 'denied', 'provenance': 'denied'})
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT name FROM sqlite_master WHERE name='quota_recoveries'").fetchone())
        self.assertNotIn('owner.quota_recover', bridge_daemon.OWNER_ACTIONS | bridge_daemon.WORKER_ACTIONS)

    def test_operator_recovery_cli_reads_back_without_hapi_credentials_or_calls(self):
        import subprocess
        command = Path(__file__).resolve().parents[1] / 'bin/cocodb-bridge-sa'
        now = time.time()
        quota.record_agy_signal(self.path, 'banner', limited=True, recorded_at=now-1, reset_at=now+7200)
        request = {'request_id': 'cli-recovery', 'provenance': 'operator confirmed recovered'}
        output = subprocess.run([str(command), 'owner', 'quota-recover', '--operator', '--pool', 'agy', '--json-file', '-'],
            env=dict(os.environ, COCODB_HAPI_TOKEN_FILE=str(self.root / 'nonexistent-token')),
            input=json.dumps(request), text=True, capture_output=True)
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(output.stderr, '')
        self.assertFalse(json.loads(output.stdout)['quota']['exhausted'])
        denied = subprocess.run([str(command), 'owner', 'quota-recover', '--operator', '--json-file', '-'],
            env=dict(os.environ, COCODB_WORKER_CREDENTIAL='worker'), input='{}', text=True, capture_output=True)
        self.assertEqual(denied.returncode, 1)
        self.assertEqual(json.loads(denied.stdout)['error_code'], 'operator_context_required')

    def start(self, number=1, neon=False):
        data = start_input(task_ref=f'org/repo#{number}', ticket_id=f't-{number}', assignment_id=f'a-{number}',
                           input_id=f'i-{number}', source_event_id=f'event-{number}')
        if neon:
            data.update(owner_mode='single_neon', tier='neon', runtime='agy')
        return owner.start(self.path, data, self.client, self.resolver)

    @staticmethod
    def resolver(role, tier):
        if tier == 'neon':
            return {'runtime': 'agy', 'execution_target': 'gemini-4-neon-high', 'requested_tier': 'neon'}
        return resolution(role, tier)

    def ordinary(self, count=None, sid='main-00cbb9a5'):
        self.client.sessions[sid] = {'metadata': {'flavor': 'claude'},
            'messages': [tokens('usage-main', count)] if count is not None else [], 'active': True}
        return self.client.sessions[sid]

    def actor(self, number=1, neon=False, ready=False):
        result = self.start(number, neon)
        sid = result['hapi_session_id']
        actor = {'task_ref': f'org/repo#{number}', 'hapi_session_id': sid, 'slot_role': 'owner', 'owner_epoch': 1}
        if ready:
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id='native' WHERE task_ref=?", (actor['task_ref'],))
                conn.execute("UPDATE owner_instances SET credential_hash=?,native_session_id='native',environment_probe_passed=1 WHERE hapi_session_id=?",
                             (hashlib.sha256(b'credential').hexdigest(), sid))
        return actor

    def tool(self, actor, tool, **args):
        return quota.tool_decision(self.path, actor, {'tool_name': tool, 'tool_input': args})

    @staticmethod
    def denied(result):
        return bool(result and result.get('hookSpecificOutput', {}).get('permissionDecision') == 'deny')

    def test_v10_migration_preserves_every_existing_row(self):
        self.start(neon=True)
        journal.record_agy_usage(self.path, 's', 'm', 'org/repo#1', 'gemini-4-neon-high', input_tokens=9)
        with journal.transaction(self.path) as conn:
            tables = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
                      if not row[0].startswith(('claude_', 'owner_quota_', 'owner_tool_'))]
            before = {name: [tuple(row) for row in conn.execute(f'SELECT * FROM {name}')] for name in tables}
            for name in ('claude_usage_ledger','claude_quota_signals','claude_quota_sampling','owner_quota_queue','owner_quota_modes','owner_tool_turns','claude_session_activity'):
                conn.execute(f'DROP TABLE {name}')
            conn.execute('PRAGMA user_version=10')
        with journal.connect(self.path, write=True) as conn:
            self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)
            for name, rows in before.items():
                self.assertEqual([tuple(row) for row in conn.execute(f'SELECT * FROM {name}')], rows, name)
        self.assertIsNone(usage.line(self.root / 'missing', 'task'))

    def test_normal_diy_warns_without_deny(self):
        actor = self.actor()
        for tool, args in [('Edit', {'file_path': 'bridge/x.py'}), ('Write', {}), ('Bash', {'command': 'pytest tests'})]:
            with self.subTest(tool=tool):
                result = self.tool(actor, tool, **args)
                self.assertIn('sol', result['systemMessage'])
                self.assertFalse(self.denied(result))
        quota.reset_turn(self.path, actor['hapi_session_id'])
        for _ in range(3):
            self.assertIsNone(self.tool(actor, 'Read', file_path='small.py'))
        self.assertIn('additionalContext', self.tool(actor, 'Read')['hookSpecificOutput'])
        quota.reset_turn(self.path, actor['hapi_session_id'])
        self.assertIn('systemMessage', self.tool(actor, 'Read', bytes=40961))

    def test_dispatch_only_blocks_diy_but_information_and_dispatch_stay_open(self):
        actor = self.actor()
        quota.record_signal(self.path, 'operator', 70)
        for tool, args in [('Edit', {}), ('Write', {}), ('MultiEdit', {}), ('NotebookEdit', {}),
                           ('Bash', {'command': 'pytest tests'}), ('Bash', {'command': 'python -m unittest'}),
                           ('Bash', {'command': 'sed -i s/a/b/ bridge/x.py'}),
                           ('Bash', {'command': 'echo x > bridge/x.py'}),
                           ('Bash', {'command': 'echo x | tee tests/x.py'}),
                           ('Bash', {'command': 'git diff; pytest'}),
                           ('Bash', {'command': 'cocodb-bridge worker inspect; rm bridge/x.py'})]:
            with self.subTest(tool=tool, args=args):
                self.assertTrue(self.denied(self.tool(actor, tool, **args)))
        for _ in range(3):
            self.assertIsNone(self.tool(actor, 'Read', file_path='small.py'))
        self.assertTrue(self.denied(self.tool(actor, 'Read')))
        for tool in ('mcp__qmd__search', 'mcp__agentsdb_code__code_query', 'mcp__mcpvault__read_note',
                     'mcp__obsidian-mcp-guard__read_note', 'mcp__cursor__start', 'WebSearch', 'WebFetch', 'ToolSearch'):
            self.assertIsNone(self.tool(actor, tool))
        for command in ('cocodb-bridge worker dispatch --role code', 'cocodb-bridge-sa owner report',
                        'hapi sessions', 'git diff', 'git status', 'git branch --list', 'git log -3',
                        'git show HEAD', 'git rev-parse HEAD', 'cat REVIEW.md',
                        'git diff > /tmp/review.diff', 'cocodb-bridge worker dispatch > /tmp/dispatch.json',
                        'git diff | tee /tmp/review.diff'):
            with self.subTest(command=command):
                self.assertIsNone(self.tool(actor, 'Bash', command=command))
        self.assertIsNone(self.tool(actor, 'Read', file_path='/work/DESIGN.md'))

    def test_neon_hooks_use_their_own_pool(self):
        actor = self.actor(neon=True)
        quota.record_signal(self.path, 'operator', 99, limited=True)
        self.assertFalse(self.denied(self.tool(actor, 'write_file')))
        quota.record_agy_signal(self.path, 'operator', 70)
        self.assertTrue(self.denied(self.tool(actor, 'write_file')))

    def test_hook_integrates_soft_warning_and_hard_block(self):
        actor = self.actor(ready=True)
        with mock.patch.dict(os.environ, {'COCODB_OWNER_TASK_REF': actor['task_ref'],
                  'HAPI_SESSION_ID': actor['hapi_session_id'], 'COCODB_OWNER_CREDENTIAL': 'credential'}), \
             mock.patch('bridge.owner_hook.gate.decide', return_value=None):
            payload = {'hook_event_name': 'PreToolUse', 'session_id': 'native', 'tool_name': 'Edit', 'tool_input': {}}
            self.assertIn('systemMessage', owner_hook.decide(payload))
            quota.record_signal(self.path, 'operator', 80)
            self.assertTrue(self.denied(owner_hook.decide(payload)))

    def test_all_claude_sessions_drive_70_and_85_thresholds(self):
        first = self.start()
        self.client.sessions[first['hapi_session_id']]['messages'].append(tokens('managed', 250))
        main = self.ordinary(450)
        self.client.sessions['neon-unmanaged'] = {'metadata': {'flavor': 'agy', 'model': 'gemini-4-neon-high'},
                                                  'messages': [tokens('excluded', 9000)]}
        snapshot = quota.sync_claude_usage(self.path, self.client)
        self.assertEqual(snapshot['utilization_pct'], 70)
        self.assertEqual(snapshot['managed_owner_pct'], 25)
        self.assertEqual(snapshot['main_reserve_pct'], 35)
        self.assertEqual(snapshot['owner_capacity_remaining_pct'], 0)
        self.assertEqual(snapshot['dispatch_only'], ['org/repo#1'])
        self.assertEqual(snapshot['estimation_mode'], 'all_claude_sessions')
        quota.sync_claude_usage(self.path, self.client)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM claude_usage_ledger').fetchone()[0], 2)
            row = conn.execute("SELECT task_ref,session_kind FROM claude_usage_ledger WHERE hapi_session_id='main-00cbb9a5'").fetchone()
            self.assertEqual(tuple(row), (None, 'unmanaged_claude'))
        main['messages'].append(tokens('main-more', 150))
        queued = self.start(2)
        self.assertEqual((queued['status'], queued['reason']), ('quota_queued', 'pool_threshold'))
        self.assertEqual(queued['quota']['utilization_pct'], 85)
        self.assertEqual(len(self.client.spawns), 1)
        inspected = owner.inspect(self.path, {'task_ref': 'org/repo#2'})
        self.assertEqual(inspected['status'], 'quota_queued')

    def test_per_owner_dispatch_threshold_and_window_expiry_clear_mode(self):
        actor = self.actor()
        now = time.time()
        quota.record_messages(self.path, actor['hapi_session_id'], actor['task_ref'], [tokens('owner', 300, now)])
        self.assertIn(actor['task_ref'], quota.evaluate_quota(self.path)['dispatch_only'])
        later = quota.evaluate_quota(self.path, now=now+18001)
        self.assertEqual(later['dispatch_only'], [])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT dispatch_only FROM owner_quota_modes').fetchone()[0], 0)

    def test_five_hour_signal_fallback_and_scope_receipt(self):
        main = self.ordinary()
        main['messages'].append({'id': 'limit', 'createdAt': time.time()*1000, 'content': {
            'type': 'rate_limit_event', 'rate_limit_info': {'rateLimitType': 'five_hour',
                'status': 'rejected', 'utilization': .92, 'resetsAt': time.time()+300}}})
        snapshot = quota.sync_claude_usage(self.path, self.client)
        self.assertTrue(snapshot['limited'])
        self.assertEqual(snapshot['utilization_pct'], 100)
        self.assertEqual(snapshot['estimation_mode'], 'five_hour_signal_fallback')
        self.assertIn('five_hour_signal_fallback', usage.line(self.path, 'org/repo#1'))
        self.assertIn('five_hour限流信号兜底', usage.line(self.path, 'org/repo#1'))
        self.assertEqual(self.start()['status'], 'quota_queued')
        self.assertEqual(self.start(2, neon=True)['status'], 'created')

    def test_signal_and_tokens_choose_higher_value_and_expire(self):
        self.ordinary(100)
        quota.record_signal(self.path, 'operator', 75, reset_at=time.time()+20)
        snapshot = quota.sync_claude_usage(self.path, self.client)
        self.assertEqual(snapshot['estimation_mode'], 'mixed_signal_and_tokens')
        self.assertEqual(snapshot['utilization_pct'], 75)
        self.assertEqual(quota.evaluate_quota(self.path, now=time.time()+21)['utilization_pct'], 10)

    def test_concurrency_queue_and_neon_isolation_then_drain(self):
        self.start(1)
        self.start(2)
        queued = self.start(3)
        self.assertEqual((queued['status'], queued['reason']), ('quota_queued', 'concurrency_cap'))
        self.assertEqual(self.start(3)['status'], 'quota_queued')
        neon = self.start(4, neon=True)
        self.assertEqual(neon['status'], 'created')
        quota.record_signal(self.path, 'operator', 95, limited=True)
        self.assertEqual(self.start(5, neon=True)['status'], 'created')
        self.assertEqual(quota.evaluate_quota(self.path)['active_opus_owners'], 2)
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='stopped' WHERE task_ref='org/repo#1'")
            conn.execute('DELETE FROM claude_quota_signals')
        drained = owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(drained['promoted'][0]['status'], 'created')
        self.assertEqual(drained['quota']['quota_queued'], 0)
        self.assertEqual(drained['quota']['active_opus_owners'], 2)

    def test_pool_queue_drains_after_window_expires(self):
        main = self.ordinary(900)
        self.assertEqual(self.start()['status'], 'quota_queued')
        # HAPI retains the history; old messages must not reenter the rolling window.
        main['messages'][0]['createdAt'] = (time.time()-18001)*1000
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE claude_usage_ledger SET recorded_at=?', (time.time()-18001,))
        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver)['promoted'][0]['status'], 'created')

    def test_reserve_capacity_queues_even_below_pool_threshold(self):
        quota.record_messages(self.path, 'old-owner', 'old#1', [tokens('old', 650)])
        result = self.start()
        self.assertEqual((result['status'], result['reason']), ('quota_queued', 'main_reserve'))

    def test_dual_pool_receipt_is_signed_and_provider_separate(self):
        self.ordinary(750)
        quota.sync_claude_usage(self.path, self.client)
        self.start(1, neon=True)
        journal.record_agy_usage(self.path, 'neon', 'neon-usage', 'org/repo#1', 'gemini-4-neon-high', input_tokens=123)
        key = self.root / 'key'
        key.write_bytes(b'k'*32)
        sent = []
        with mock.patch.dict(os.environ, {'COCODB_HMAC_KEY_FILE': str(key)}):
            result = message.send(self.path, 'other/repo', 2, 'owner', 'brief', '回执',
                                  sender=lambda _repo, _issue, body: sent.append(body) or '12')
            self.assertEqual(result['status'], 'sent')
            self.assertTrue(message.verify(sent[0])['valid'])
            status = [line for line in sent[0].splitlines() if line.startswith('Claude 5h全局:')]
            self.assertEqual(len(status), 1)
            self.assertIn('75%', status[0])
            self.assertIn('agy(Neon) 5h全局: 12.3%', status[0])
            self.assertIn('全Claude会话含普通HAPI会话', status[0])
        self.assertEqual(quota.evaluate_quota(self.path)['utilization_pct'], 75)

    def test_paginated_hapi_messages_include_older_usage_and_text_limit(self):
        self.ordinary()
        observed = time.time()
        pages = [
            {'messages': [tokens('page-1', 100)], 'page': {'hasMore': True, 'nextBeforeAt': 1000, 'nextBeforeSeq': 10}},
            {'messages': [tokens('page-2', 200), {'id': 'limit-text', 'createdAt': observed*1000,
                'content': {'message': {'content': [{'type': 'text',
                    'text': f'Claude AI usage limit warning|{int(observed+200)}|86|five_hour'}]}}}],
             'page': {'hasMore': False}}]
        original = self.client.get
        requested = []
        def get(endpoint):
            requested.append(endpoint)
            return pages.pop(0) if '/messages' in endpoint else original(endpoint)
        self.client.get = get
        result = quota.sync_claude_usage(self.path, self.client)
        self.assertEqual(result['weighted_tokens'], 300)
        self.assertEqual(result['utilization_pct'], 86)
        self.assertTrue(any('beforeAt=1000&beforeSeq=10' in endpoint for endpoint in requested))

    def test_invalid_pagination_is_visible_as_missing_coverage(self):
        self.ordinary()
        original = self.client.get
        self.client.get = lambda endpoint: {'messages': [], 'page': {'hasMore': True}} if '/messages' in endpoint else original(endpoint)
        result = quota.sync_claude_usage(self.path, self.client)
        self.assertEqual(result['missing_sessions'], 1)

    def test_hapi_inactive_owner_frees_concurrency_for_daemon_drain(self):
        first = self.actor(1, ready=True)
        self.start(2)
        self.assertEqual(self.start(3)['status'], 'quota_queued')
        self.client.sessions[first['hapi_session_id']]['active'] = False
        drained = owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(drained['promoted'][0]['status'], 'created')
        self.assertEqual(drained['quota']['active_opus_owners'], 2)

    def test_queued_request_cancelled_before_spawn_and_safe_restart_config(self):
        quota.record_signal(self.path, 'operator', 90)
        result = self.start()
        self.assertEqual(result['quota']['quota_queued'], 1)
        with journal.connect(self.path) as conn:
            safe = json.loads(conn.execute('SELECT start_json FROM owner_quota_queue').fetchone()[0])
        self.assertEqual(safe['input_id'], 'i-1')
        self.assertFalse(set(safe) & {'credential','token','auth'})
        stopped = owner.stop(self.path, {'task_ref': 'org/repo#1', 'ticket_id': 't-1',
            'assignment_id': 'a-1', 'scope': 'assignment', 'reason': 'ticket_ended'})
        self.assertEqual(stopped['status'], 'stopped')
        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver)['promoted'], [])
        self.assertEqual(len(self.client.spawns), 0)

    def test_hold_prevents_queued_promotion(self):
        quota.record_signal(self.path, 'operator', 90)
        self.start()
        journal.set_hold(self.path, 'org/repo#1', 'owner', True, 1, 'hold')
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM claude_quota_signals')
        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver)['promoted'], [])
        journal.set_hold(self.path, 'org/repo#1', 'owner', False, 2, 'continue')
        self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver)['promoted'][0]['status'], 'created')

    def test_weighted_cache_usage_and_result_totals_do_not_double_count(self):
        messages = [tokens('assistant', 100, output_tokens=10, cache_read_input_tokens=100, cache_creation_input_tokens=20),
                    {'id': 'result', 'content': {'type': 'result', 'usage': {'input_tokens': 10000, 'output_tokens': 10000}}}]
        quota.record_messages(self.path, 's', None, messages)
        self.assertEqual(quota.evaluate_quota(self.path)['weighted_tokens'], 185)
        self.assertEqual(quota.evaluate_quota(self.path)['token_utilization_pct'], 18.5)

    def test_large_actual_file_and_multiline_shell_mutation_are_restricted(self):
        actor = self.actor()
        quota.record_signal(self.path, 'operator', 80)
        source = self.root / 'large.py'
        source.write_text('x'*50000)
        self.assertTrue(self.denied(self.tool(actor, 'Read', file_path=str(source))))
        for command in ("python - <<'PY'\nfrom pathlib import Path\nPath('source.py').write_text('x')\nPY",
                        'sed --in-place s/a/b/ source.py', 'dd if=/dev/zero of=source.py',
                        'perl -pi -e s/a/b/ source.py', 'git branch new-branch', 'git apply patch.diff'):
            with self.subTest(command=command):
                self.assertTrue(self.denied(self.tool(actor, 'Bash', command=command)))

    def test_pending_receipt_retry_preserves_usage_line_when_pool_changes(self):
        quota.record_signal(self.path, 'operator', 75)
        key = self.root / 'key'
        key.write_bytes(b'k'*32)
        sent = []
        def unconfirmed(_repo, _issue, body):
            sent.append(body)
            raise OSError('disconnected')
        with mock.patch.dict(os.environ, {'COCODB_HMAC_KEY_FILE': str(key)}):
            result = message.send(self.path, 'other/repo', 2, 'owner', 'brief', '回执', sender=unconfirmed)
            self.assertEqual(result['status'], 'unknown')
            quota.record_signal(self.path, 'operator', 90)
            quota.record_agy_signal(self.path, 'operator', 92)
            with mock.patch('bridge.message.reconcile_comment', return_value={'status': 'unknown'}):
                retried = message.send(self.path, 'other/repo', 2, 'owner', 'brief', '回执',
                    sender=lambda _repo, _issue, body: sent.append(body) or '12')
            self.assertEqual(retried['seq'], result['seq'])
            self.assertEqual(retried['status'], 'sent')
            self.assertEqual(sent[0], sent[1])
            self.assertTrue(message.verify(sent[1])['valid'])

    def test_simultaneous_admission_never_exceeds_two_opus_slots(self):
        barrier = threading.Barrier(3)
        sync = quota.sync_claude_usage
        def synchronized(*args, **kwargs):
            result = sync(*args, **kwargs)
            barrier.wait(timeout=5)
            return result
        with mock.patch('bridge.quota.sync_claude_usage', side_effect=synchronized):
            with ThreadPoolExecutor(max_workers=3) as pool:
                results = list(pool.map(self.start, (1,2,3)))
        self.assertEqual(sorted(result['status'] for result in results), ['created','created','quota_queued'])
        self.assertEqual(len(self.client.spawns), 2)
        self.assertEqual(quota.evaluate_quota(self.path)['active_opus_owners'], 2)

    def test_controlled_new_turn_resets_review_allowance(self):
        actor = self.actor(ready=True)
        quota.record_signal(self.path, 'operator', 80)
        for _ in range(4):
            result = self.tool(actor, 'Read')
        self.assertTrue(self.denied(result))
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_inputs SET local_id='turn-local' WHERE task_ref=?", (actor['task_ref'],))
        with mock.patch.dict(os.environ, {'COCODB_OWNER_TASK_REF': actor['task_ref'],
                  'HAPI_SESSION_ID': actor['hapi_session_id'], 'COCODB_OWNER_CREDENTIAL': 'credential'}), \
             mock.patch('bridge.owner_hook.gate.decide', return_value=None):
            result = owner_hook.decide({'hook_event_name': 'UserPromptSubmit', 'session_id': 'native',
                                       'prompt': 'cocodb-owner-input:turn-local\nreview'})
        self.assertIsNone(result)
        self.assertIsNone(self.tool(actor, 'Read'))

    def test_pending_spawn_reservations_survive_initial_inactive_hapi_state(self):
        first = self.start(1)
        self.start(2)
        self.client.sessions[first['hapi_session_id']]['active'] = False
        self.assertEqual(self.start(3)['status'], 'quota_queued')
        self.assertEqual(len(self.client.spawns), 2)

    def test_dual_secondary_inspection_never_reports_dispatch_only(self):
        data = start_input(task_ref='org/repo#1', owner_mode='dual_opus_neon')
        owner.start(self.path, data, self.client, self.resolver)
        quota.record_signal(self.path, 'operator', 95)
        primary = owner.inspect(self.path, {'task_ref': 'org/repo#1'})
        secondary = owner.inspect(self.path, {'task_ref': 'org/repo#1', 'slot_role': 'secondary_owner'})
        self.assertTrue(primary['dispatch_only'])
        self.assertFalse(secondary['dispatch_only'])
        self.assertNotEqual(secondary['status'], 'quota_queued')

    def test_start_at_70_is_queued_by_full_pool_reserve(self):
        self.ordinary(700)
        result = self.start()
        self.assertEqual((result['status'], result['reason']), ('quota_queued', 'main_reserve'))
        self.assertEqual(result['quota']['owner_capacity_remaining_pct'], 0)

    def test_neon_upgrade_also_samples_full_claude_pool_before_admission(self):
        self.start(neon=True)
        self.ordinary(950)
        result = owner.maybe_upgrade(self.path, 'org/repo#1', 'review required', self.client, self.resolver, explicit=True)
        self.assertEqual(result['primary']['status'], 'quota_queued')
        self.assertEqual(len(self.client.spawns), 1)
        self.assertEqual(quota.evaluate_quota(self.path)['quota_queued'], 1)

    def test_empty_usage_and_cli_read_only_quota(self):
        self.assertIsNone(usage.line(self.path, 'org/repo#1'))
        output = io.StringIO()
        with redirect_stdout(output), mock.patch('bridge.journal.connect', wraps=journal.connect) as connections:
            self.assertEqual(cli.main(['owner','quota']), 0)
        self.assertFalse(any(call.kwargs.get('write') or call.kwargs.get('writable') for call in connections.call_args_list))
        self.assertEqual(json.loads(output.getvalue())['utilization_pct'], 0)
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(cli.main(['owner','quota','--utilization-pct','72']), 0)
        self.assertEqual(json.loads(output.getvalue())['utilization_pct'], 72)

    def test_daemon_quota_status_requires_owner_auth(self):
        actor = self.actor(ready=True)
        request = {'schema_version': daemon_client.SCHEMA, 'action': 'owner.quota_status', 'params': {},
                   'auth': {'task_ref': actor['task_ref'], 'hapi_session_id': actor['hapi_session_id'],
                            'owner_epoch': 1, 'credential': 'credential'}}
        result = bridge_daemon.handle_request(json.dumps(request).encode(), 'owner', path=self.path)
        self.assertEqual(result['status'], 'ok')
        self.assertEqual(result['result']['active_opus_owners'], 1)
        request['auth']['credential'] = 'wrong'
        self.assertEqual(bridge_daemon.handle_request(json.dumps(request).encode(), 'owner', path=self.path)['status'], 'failed')

    def test_r1_hardening_dispatch_only_unknown_tools_conservative_sampling_and_zero_lock(self):
        actor = self.actor(ready=True)
        # B2: sampling failure with no five_hour signal degrades conservatively to dispatch_only
        self.ordinary()  # ordinary session with no usage -> missing_sessions=1
        snap = quota.sync_claude_usage(self.path, self.client)
        self.assertFalse(snap['coverage_complete'])
        self.assertIn(actor['task_ref'], snap['dispatch_only'])
        # B1: curl -o, arbitrary scripts, and unknown tools are blocked in dispatch_only
        for command in ('curl -o /tmp/a https://example.com', 'python3 script.py', 'node build.js'):
            self.assertTrue(self.denied(self.tool(actor, 'Bash', command=command)), command)
        self.assertTrue(self.denied(self.tool(actor, 'CustomMutatorTool')))
        # B3: information MCP tools never open a DB write transaction and never block even if DB is locked
        with mock.patch('bridge.journal.transaction', side_effect=AssertionError('must not write')):
            self.assertIsNone(self.tool(actor, 'mcp__qmd__search', query='test'))
            self.assertIsNone(self.tool(actor, 'Bash', command='cocodb-bridge worker dispatch --role code'))
            self.assertIsNone(self.tool(actor, 'Read', file_path='/work/REVIEW.md'))
        # M2: positive clock skew on HAPI createdAt still counted inside rolling window
        future_ts = time.time() + 120
        quota.record_messages(self.path, actor['hapi_session_id'], actor['task_ref'], [tokens('skew-1', 200, future_ts)])
        self.assertGreaterEqual(quota.evaluate_quota(self.path, update_modes=False)['weighted_tokens'], 200)
        # M3: concurrent drain claim skips already-draining item
        quota.record_signal(self.path, 'operator', 90)
        self.assertEqual(self.start(2)['status'], 'quota_queued')
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM claude_quota_signals')
            conn.execute("UPDATE owner_quota_queue SET draining_at=? WHERE task_ref='org/repo#2'", (time.time(),))
        drained = owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(drained['promoted'], [])

    def agy_ordinary(self, count=None, sid='looper'):
        msg = tokens('agy-usage', count) if count is not None else None
        if msg:
            msg['content']['content']['data']['message']['model'] = 'gemini-4-neon-high'
        self.client.sessions[sid] = {'flavor': 'agy', 'model': 'gemini-4-neon-high',
                                     'messages': [msg] if msg else [], 'active': True}
        return self.client.sessions[sid]

    def test_agy_config_defaults_and_validation(self):
        with mock.patch.dict(os.environ, {'COCODB_AGY_5H_TOKEN_BUDGET': '20000000'}):
            config = quota.AgyConfig.from_env()
        self.assertEqual((config.window_seconds, config.token_budget, config.looper_reserve_pct,
                          config.max_concurrent_neon_owners, config.per_owner_budget_pct,
                          config.dispatch_only_threshold_pct, config.queue_threshold_pct),
                         (18000, 20000000, 35, 2, 30, 70, 85))
        for key, value in [('WINDOW_SECONDS', '0'), ('5H_TOKEN_BUDGET', 'nan'),
                           ('LOOPER_RESERVE_PCT', '-1'), ('PER_OWNER_BUDGET_PCT', '101'),
                           ('MAX_CONCURRENT_NEON_OWNERS', '0'), ('QUEUE_THRESHOLD_PCT', 'inf')]:
            with self.subTest(key=key), mock.patch.dict(os.environ, {'COCODB_AGY_' + key: value}):
                with self.assertRaises(ValueError):
                    quota.AgyConfig.from_env()

    def test_agy_looper_thresholds_full_sampling_and_idempotence(self):
        actor = self.actor(neon=True)
        self.agy_ordinary(700)
        self.ordinary(990)
        for _ in range(2):
            snap = quota.sync_agy_usage(self.path, self.client)
        self.assertEqual(snap['utilization_pct'], 70)
        self.assertEqual(snap['looper_reserve_pct'], 35)
        self.assertEqual(snap['weighted_tokens'], 700)
        self.assertEqual(snap['dispatch_only'], [actor['task_ref']])
        self.assertEqual(snap['active_neon_owners'], 1)
        self.agy_ordinary(150, 'ordinary-agy')
        result = self.start(2, neon=True)
        self.assertEqual((result['status'], result['reason']), ('quota_queued', 'concurrency_cap'))
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT pool FROM owner_quota_queue").fetchone()[0], 'agy')
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM agy_usage_ledger').fetchone()[0], 2)

    def test_agy_reserve_per_owner_and_weighted_window(self):
        actor = self.actor(neon=True)
        now = time.time()
        journal.record_agy_usage(self.path, actor['hapi_session_id'], 'cap', actor['task_ref'],
                                 'gemini-neon', 200, 10, 8, 100, observed_at=now+120)
        snap = quota.evaluate_agy_quota(self.path)
        self.assertEqual(snap['weighted_tokens'], 300)
        self.assertEqual(snap['per_owner_pct'][actor['task_ref']], 30)
        self.assertIn(actor['task_ref'], snap['dispatch_only'])
        journal.record_agy_usage(self.path, 'previous', 'reserve', 'old#1', 'gemini-neon', 350)
        self.assertEqual(self.start(2, neon=True)['reason'], 'looper_reserve')
        later = quota.evaluate_agy_quota(self.path, now=now+18121)
        self.assertEqual(later['weighted_tokens'], 0)
        self.assertEqual(later['dispatch_only'], [])

    def test_agy_concurrency_counts_primary_and_secondary_and_drains(self):
        self.start(neon=True)
        dual = start_input(task_ref='org/repo#2', ticket_id='t-2', assignment_id='a-2',
                           input_id='i-2', source_event_id='e-2', owner_mode='dual_opus_neon')
        result = owner.start(self.path, dual, self.client, self.resolver)
        self.assertEqual(result['secondary_owner']['status'], 'created')
        third = self.start(3, neon=True)
        self.assertEqual((third['status'], third['reason']), ('quota_queued', 'concurrency_cap'))
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='stopped' WHERE task_ref='org/repo#1'")
        drained = owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(drained['promoted'][0]['status'], 'created')
        self.assertEqual(drained['quota']['agy']['active_neon_owners'], 2)

    def test_agy_secondary_queue_and_pool_independent_drain(self):
        journal.record_agy_usage(self.path, 'managed-old', 'quota', 'old-task', 'gemini-neon', 850)
        data = start_input(owner_mode='dual_opus_neon')
        result = owner.start(self.path, data, self.client, self.resolver)
        self.assertEqual(result['status'], 'created')
        self.assertEqual(result['secondary_owner']['status'], 'quota_queued')
        quota.record_signal(self.path, 'operator', 90)
        self.assertEqual(self.start(2)['status'], 'quota_queued')
        quota.record_signal(self.path, 'operator', 0)
        drained = owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertIn('org/repo#2', [r['task_ref'] for r in drained['promoted'] if r['status'] == 'created'])
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM agy_usage_ledger')
        drained = owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(drained['quota']['agy']['quota_queued'], 0)
        self.assertEqual(quota.evaluate_agy_quota(self.path)['active_neon_owners'], 1)

    def test_agy_dispatch_only_native_tools_and_information(self):
        actor = self.actor(neon=True)
        self.assertIn('systemMessage', self.tool(actor, 'write_file', Path='code.py'))
        quota.record_agy_signal(self.path, 'operator', 70)
        for tool, args in [('write_file', {'Path': 'x.py'}), ('edit_file', {}),
                           ('run_command', {'CommandLine': 'pytest tests'})]:
            self.assertTrue(self.denied(self.tool(actor, tool, **args)))
        for command in ('qmd search quota', 'cocodb-bridge-sa worker dispatch --role code',
                        'cocodb-bridge-sa task-message', 'cocodb-bridge-sa worktree inspect', 'git diff'):
            self.assertIsNone(self.tool(actor, 'run_command', CommandLine=command))
        self.assertIsNone(self.tool(actor, 'read_file', Path='small.py'))
        self.assertIsNone(self.tool(actor, 'search_web'))
        with mock.patch('bridge.journal.transaction', side_effect=AssertionError('read only')):
            self.assertIsNone(self.tool(actor, 'mcp__qmd__search'))
            self.assertIsNone(self.tool(actor, 'read_file', Path='REVIEW.md'))
        for _ in range(3):
            result = self.tool(actor, 'read_file', Path='small.py')
        self.assertTrue(self.denied(result))

    def test_agy_secondary_hook_modes_and_pool_isolation(self):
        data = start_input(owner_mode='dual_opus_neon')
        result = owner.start(self.path, data, self.client, self.resolver)
        actor = {'task_ref': data['task_ref'], 'hapi_session_id': result['secondary_owner']['hapi_session_id'],
                 'slot_role': 'secondary_owner'}
        quota.record_agy_signal(self.path, 'operator', 75)
        self.assertTrue(self.denied(self.tool(actor, 'write_file')))
        snap = quota.evaluate_agy_quota(self.path)
        quota.evaluate_quota(self.path)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT dispatch_only FROM owner_quota_modes WHERE pool='agy'").fetchone()[0], 1)
        self.assertTrue(owner.inspect(self.path, {'task_ref': data['task_ref'], 'slot_role': 'secondary_owner'})['dispatch_only'])
        self.assertEqual(snap['active_neon_owners'], 1)

    def test_agy_sampling_failure_and_pagination_signal_order(self):
        now = 1795361290.0
        clock = mock.patch('bridge.quota.time.time', return_value=now)
        clock.start()
        self.addCleanup(clock.stop)
        actor = self.actor(neon=True)
        self.agy_ordinary()
        page1 = {'messages': [{'id': 'new', 'createdAt': now*1000,
                              'content': {'text': '429 TooManyRequests resets in 2 hours'}}],
                 'page': {'hasMore': True, 'nextBeforeAt': 1000, 'nextBeforeSeq': 1}}
        page2 = {'messages': [{'id': 'old', 'createdAt': (now-10)*1000,
                              'content': {'five_hour': {'utilization_pct': 20, 'limited': False}}}],
                 'page': {'hasMore': False}}
        get = self.client.get
        def paginated(endpoint):
            if '/looper/messages' in endpoint:
                return page2 if '?' in endpoint else page1
            return get(endpoint)
        with mock.patch.object(self.client, 'get', side_effect=paginated):
            snap = quota.sync_agy_usage(self.path, self.client)
        self.assertTrue(snap['limited'])
        with journal.connect(self.path) as conn:
            self.assertAlmostEqual(conn.execute("SELECT reset_at FROM agy_quota_signals WHERE source='hapi:looper'").fetchone()[0], now+7200)
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM agy_quota_signals')
        self.client.sessions['looper']['messages'] = [{'id': 'reply', 'role': 'assistant', 'content': 'answer'}]
        snap = quota.sync_agy_usage(self.path, self.client)
        self.assertFalse(snap['coverage_complete'])
        self.assertIn(actor['task_ref'], snap['dispatch_only'])
        with mock.patch.object(self.client, 'get', side_effect=ValueError('unavailable')):
            self.assertEqual(quota.sync_agy_usage(self.path, self.client)['sampling_error'], 'ValueError')

    def test_agy_signal_forms_and_session_scoped_uuid(self):
        now = time.time()
        for index, text in enumerate(('quota exhausted', 'rate limit', 'resets in 15 minutes',
                                      '429', 'TooManyRequests', 'usage limit')):
            quota.record_agy_messages(self.path, str(index), None,
                                     [{'id': 'error', 'createdAt': now*1000, 'content': {'text': text}}])
        self.assertTrue(quota.evaluate_agy_quota(self.path)['limited'])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM agy_quota_signals').fetchone()[0], 6)
        for sid in ('looper', 'ordinary'):
            self.agy_ordinary(100, sid)
        snap = quota.sync_agy_usage(self.path, self.client)
        self.assertEqual(snap['weighted_tokens'], 200)
        quota.sync_agy_usage(self.path, self.client)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM agy_usage_ledger').fetchone()[0], 2)

    def test_agy_user_quota_task_is_not_a_limit_signal_and_lock_reads_stay_open(self):
        actor = self.actor(neon=True)
        self.agy_ordinary()
        self.client.sessions['looper']['messages'] = [
            {'id': 'task', 'role': 'user',
             'content': {'text': 'Implement quota and rate limit protection; test 429 TooManyRequests'}},
            {'id': 'reason', 'content': {'role': 'agent', 'content': {
                'type': 'codex', 'data': {'type': 'reasoning',
                    'message': 'The live quota output shows 429 lines in MultiviewView.vue and resets in prose'}}}},
            {'id': 'reply', 'content': {'role': 'agent', 'content': {
                'type': 'codex', 'data': {'type': 'message',
                    'message': 'Quota budget is 20M weighted tokens; check line 429.'}}}},
        ]
        self.assertFalse(quota.sync_agy_usage(self.path, self.client)['limited'])
        # Real error envelope inside an assistant event still triggers limited=True.
        self.client.sessions['looper']['messages'].append(
            {'id': 'err1', 'createdAt': time.time() * 1000, 'content': {'role': 'agent', 'content': {
                'type': 'event', 'data': {'type': 'error', 'message': 'Model quota exhausted; resets in 2h 16m'}}}}
        )
        self.assertTrue(quota.sync_agy_usage(self.path, self.client)['limited'])
        with mock.patch('bridge.journal.connect', side_effect=sqlite3.OperationalError('locked')):
            self.assertIsNone(self.tool(actor, 'read_file', Path='small.py'))
            self.assertIsNone(self.tool(actor, 'mcp__qmd__search'))

    def test_agy_secondary_queued_stop_does_not_hide_or_stop_primary(self):
        journal.record_agy_usage(self.path, 'managed-old', 'quota', 'old-task', 'gemini-neon', 850)
        data = start_input(owner_mode='dual_opus_neon')
        result = owner.start(self.path, data, self.client, self.resolver)
        task_ref = data['task_ref']
        self.assertEqual(owner.inspect(self.path, {'task_ref': task_ref})['owner']['current_hapi_session_id'], result['hapi_session_id'])
        stopped = owner.stop(self.path, dict(data, scope='owner', reason='shutdown', slot_role='secondary_owner'))
        self.assertEqual(stopped['status'], 'stopped')
        self.assertEqual(quota.evaluate_quota(self.path)['active_opus_owners'], 1)
        self.assertEqual(quota.evaluate_agy_quota(self.path)['quota_queued'], 0)

    def test_agy_hook_warns_then_blocks_native_write_without_mode_writes(self):
        actor = self.actor(neon=True, ready=True)
        payload = {'hookEventName': 'PreToolUse', 'conversationId': 'native',
                   'toolCall': {'name': 'write_file', 'args': {'Path': 'code.py'}}}
        with mock.patch.dict(os.environ, {'COCODB_OWNER_TASK_REF': actor['task_ref'],
                  'HAPI_SESSION_ID': actor['hapi_session_id'], 'COCODB_OWNER_CREDENTIAL': 'credential'}), \
             mock.patch('bridge.owner_hook.gate.decide', return_value=None):
            self.assertIn('systemMessage', owner_hook.decide(payload))
            quota.record_agy_signal(self.path, 'operator', 70)
            with mock.patch('bridge.quota.evaluate_agy_quota', wraps=quota.evaluate_agy_quota) as evaluate:
                self.assertEqual(owner_hook.decide(payload)['decision'], 'deny')
                self.assertFalse(evaluate.call_args.kwargs['update_modes'])

    def test_agy_simultaneous_admission_never_exceeds_two_slots(self):
        barrier = threading.Barrier(3)
        sync = quota.sync_agy_usage
        def synchronized(*args, **kwargs):
            result = sync(*args, **kwargs)
            barrier.wait(timeout=10)
            return result
        with mock.patch('bridge.quota.sync_agy_usage', side_effect=synchronized):
            with ThreadPoolExecutor(max_workers=3) as executor:
                results = list(executor.map(lambda n: self.start(n, neon=True), (1, 2, 3)))
        self.assertEqual(sorted(result['status'] for result in results), ['created', 'created', 'quota_queued'])
        self.assertEqual(quota.evaluate_agy_quota(self.path)['active_neon_owners'], 2)

    def test_agy_pagination_metadata_failure_degrades_conservatively(self):
        actor = self.actor(neon=True)
        self.agy_ordinary()
        get = self.client.get
        for reply in ({'messages': [{}] * 200}, {'messages': [], 'page': 'bad'},
                      {'messages': [], 'page': {'hasMore': True}}):
            with self.subTest(reply=reply), mock.patch.object(self.client, 'get', side_effect=lambda endpoint:
                    reply if '/looper/messages' in endpoint else get(endpoint)):
                snap = quota.sync_agy_usage(self.path, self.client)
            self.assertFalse(snap['coverage_complete'])
            self.assertIn(actor['task_ref'], snap['dispatch_only'])

    def test_agy_structured_signals_and_compound_reset_duration(self):
        now = time.time()
        quota.record_agy_messages(self.path, 'structured', None, [{'id': 'limit', 'createdAt': now*1000,
            'content': {'rate_limit_info': {'status': 'rejected', 'utilization': .92, 'resetsAt': now+100}}}])
        self.assertTrue(quota.evaluate_agy_quota(self.path)['limited'])
        quota.record_agy_messages(self.path, 'text', None, [{'id': 'limit', 'createdAt': now*1000,
            'content': {'text': 'Quota exhausted; resets in 1h 30m'}}])
        with journal.connect(self.path) as conn:
            row = conn.execute("SELECT * FROM agy_quota_signals WHERE source='hapi:structured'").fetchone()
            self.assertEqual(row['utilization_pct'], 92)
            self.assertAlmostEqual(conn.execute("SELECT reset_at FROM agy_quota_signals WHERE source='hapi:text'").fetchone()[0], now+5400)

    def test_same_dual_task_can_queue_both_pools(self):
        quota.record_signal(self.path, 'operator', 95)
        journal.record_agy_usage(self.path, 'managed-old', 'quota', 'old-task', 'gemini-neon', 850)
        data = start_input(owner_mode='dual_opus_neon')
        self.assertEqual(owner.start(self.path, data, self.client, self.resolver)['status'], 'quota_queued')
        secondary = dict(data, slot_role='secondary_owner', role='secondary_owner', tier='neon', runtime='agy',
                         assignment_id=data['assignment_id']+':secondary', input_id=data['input_id']+':secondary',
                         source_event_id=data['source_event_id']+':secondary')
        self.assertEqual(owner.start(self.path, secondary, self.client, self.resolver)['status'], 'quota_queued')
        with journal.connect(self.path) as conn:
            self.assertEqual({row[0] for row in conn.execute('SELECT pool FROM owner_quota_queue')}, {'claude', 'agy'})
        quota.record_signal(self.path, 'operator', 0)
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM agy_usage_ledger')
        drained = owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(drained['quota']['quota_queued'], 0)
        self.assertEqual(drained['quota']['agy']['quota_queued'], 0)
        self.assertEqual(drained['quota']['agy']['active_neon_owners'], 1)

    def test_agy_cli_dual_pool_manual_and_read_only(self):
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(cli.main(['owner', 'quota', '--pool', 'agy', '--utilization-pct', '80',
                                       '--limited', '--reset-at', str(time.time()+500)]), 0)
        self.assertTrue(json.loads(output.getvalue())['limited'])
        output = io.StringIO()
        with redirect_stdout(output), mock.patch('bridge.journal.transaction', side_effect=AssertionError('read only')):
            self.assertEqual(cli.main(['owner', 'quota']), 0)
        snap = json.loads(output.getvalue())
        self.assertEqual(snap['utilization_pct'], 0)
        self.assertEqual(snap['agy']['utilization_pct'], 100)
        self.assertIn('looper保留 35%', usage.line(self.path, 'org/repo#1'))


class IncrementalRecoveryTests(unittest.TestCase):
    setUp = QuotaTests.setUp
    NOW = 2_000_000_000.0

    def limit(self, pool, *, at=None, source='provider', window='five_hour', reset=None):
        record = quota.record_agy_signal if pool == 'agy' else quota.record_signal
        record(self.path, source, limited=True, recorded_at=self.NOW-10 if at is None else at,
               reset_at=self.NOW+7200 if reset is None else reset, note=window)

    def snapshot(self, pool, now=None):
        return quota._evaluate_pool(self.path, pool, self.NOW if now is None else now)

    def sync(self, pool):
        sync = quota.sync_agy_usage if pool == 'agy' else quota.sync_claude_usage
        return sync(self.path, self.client, now=self.NOW)

    def reply(self, pool, identity='reply', at=None, *, usage=True, output=1):
        body = {'type': 'assistant', 'text': 'OK', 'model': 'gemini-4-neon-high' if pool == 'agy' else 'haiku'}
        if usage:
            body['usage'] = {'input_tokens': 0, 'output_tokens': output}
        return {'id': identity, 'createdAt': (self.NOW-1 if at is None else at)*1000, 'content': body}

    def session(self, pool, messages, sid='real-call', *, managed='owner', runtime=None):
        """Recovery fixtures are managed Owners unless explicitly testing untrusted sessions."""
        self.client.sessions[sid] = {'metadata': {'flavor': pool}, 'messages': messages}
        with journal.transaction(self.path) as conn:
            if managed in ('owner', 'secondary_owner'):
                conn.execute('''INSERT OR REPLACE INTO owner_instances
                    (task_ref,owner_epoch,hapi_session_id,operation_id,started_at,slot_role,runtime)
                    VALUES (?,1,?,?,?,?,?)''',
                    ('fixture:'+sid, sid, 'fixture:'+sid, self.NOW-20, managed, runtime or pool))
            elif managed == 'worker':
                conn.execute('''INSERT OR REPLACE INTO operations
                    (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,
                     machine_id,hapi_session_id,created_at,updated_at)
                    VALUES (?,?,?,'worker',1,'running','fixture','machine',?,?,?)''',
                    ('fixture:'+sid, 'fixture:'+sid, 'fixture:'+sid, sid, self.NOW-20, self.NOW-20))
            elif managed == 'probe':
                conn.execute('INSERT OR REPLACE INTO quota_probe_state VALUES (?,?,?,?,?)',
                             (runtime or pool, self.NOW-20, 'probe_failed', sid, None))
            elif managed is not None:
                raise ValueError('invalid fixture session kind')

    def probe_client(self, messages=None, failure=None):
        client = mock.Mock()
        client.post_with_raw.return_value = ({'type': 'success', 'sessionId': 'probe-session'}, '{}')
        client.post.return_value = {'ok': True}
        client.get.return_value = {'messages': messages or []}

        def get(endpoint):
            if endpoint == '/api/sessions/probe-session':
                return {'session': {'active': True}}
            if failure:
                raise failure
            return client.get.return_value

        client.get.side_effect = get
        return client

    def probe(self, pool, client, **kwargs):
        return quota.probe_exhausted_pool(self.path, pool, client, machine_id='machine /1',
            directory='/work/probe', now=self.NOW, timeout_seconds=2, sleep_fn=lambda _: None, **kwargs)

    def probe_http(self, *, inactive=False, errors=None, model=None):
        """v0.34.5 wire contract, including the spawn/websocket activation gap."""
        client = hapi.Client('http://hapi-fixture', 'fixture-token')
        client.jwt = 'fixture-jwt'
        calls = []
        active = not inactive
        errors = errors or {}
        if 'authenticate' in errors:
            client.jwt = None

        def urlopen(request, **_kwargs):
            nonlocal active
            path = hapi.urllib.parse.urlsplit(request.full_url).path
            method = request.get_method()
            if path == '/api/auth':
                site = 'authenticate'
            elif path.endswith('/spawn'):
                site = 'spawn'
            elif path.endswith('/archive'):
                site = 'archive'
            elif path.endswith('/messages'):
                site = 'post_message' if method == 'POST' else 'get_messages'
            else:
                self.assertEqual((method, path), ('GET', '/api/sessions/probe-session'))
                site = 'get_session'
            body = json.loads(request.data) if request.data else None
            calls.append((site, method, body))
            status = errors.get(site)
            if site == 'post_message' and not active:
                status = 409
            if status:
                raise hapi.urllib.error.HTTPError(request.full_url, status, 'private response', {},
                    io.BytesIO(b'{"error":"private credential=secret","code":"session_inactive"}'))
            if site == 'spawn':
                value = {'type': 'success', 'sessionId': 'probe-session'}
            elif site == 'get_session':
                value = {'session': {'id': 'probe-session', 'active': active}}
                active = True  # realtime connection registers after spawn returns
            elif site == 'get_messages':
                value = {'messages': [self.reply('claude', usage=False)]}
            else:
                value = {'ok': True}
            response = mock.MagicMock()
            response.__enter__.return_value = response
            response.status = 200
            response.read.return_value = json.dumps(value).encode()
            return response

        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM quota_recoveries')
        self.limit('claude')
        with mock.patch.object(hapi.urllib.request, 'urlopen', side_effect=urlopen):
            result = self.probe('claude', client, force=True, model=model)
        with journal.connect(self.path) as conn:
            state = dict(conn.execute("SELECT * FROM quota_probe_state WHERE pool='claude'").fetchone())
        return result, state, calls

    def test_probe_waits_for_active_and_uses_exact_v0345_payload(self):
        for model in (None, 'claude-haiku-4-5'):
            with self.subTest(model=model):
                result, state, calls = self.probe_http(inactive=True, model=model)
                self.assertEqual((result['status'], state['last_outcome']), ('recovered', 'recovered'))
                self.assertIsNone(state['last_error'])
                self.assertEqual(calls, [
                    ('spawn', 'POST', {'directory': '/work/probe', 'agent': 'claude', 'model': model or 'haiku',
                                       'startingMode': 'remote', 'permissionMode': 'bypassPermissions', 'effort': 'low'}),
                    ('get_session', 'GET', None), ('get_session', 'GET', None),
                    ('post_message', 'POST', {'text': 'Reply OK', 'localId': 'quota-probe:claude:probe-session'}),
                    ('get_messages', 'GET', None), ('archive', 'POST', {})])

    def test_probe_http_failures_preserve_status_and_site_without_retries(self):
        for status in (400, 401, 403, 404, 422):
            for site in ('spawn', 'get_session', 'post_message', 'get_messages', 'archive'):
                with self.subTest(status=status, site=site):
                    result, state, calls = self.probe_http(errors={site: status})
                    code = 'hapi_session_not_found' if (status, site) == (404, 'get_session') else 'hapi_http_4xx'
                    detail = f'{code}:{status}:{site}'
                    self.assertEqual(result['status'], 'recovered' if site == 'archive' else 'probe_failed')
                    self.assertEqual(result['error_code'], 'probe_stop_failed' if site == 'archive' else code)
                    self.assertEqual(result['error_detail'], detail)
                    self.assertEqual(state['last_error'], detail)
                    self.assertEqual([call[0] for call in calls].count(site), 1)
                    # Cleanup is a distinct operation, never a retry of the failed call.
                    self.assertEqual([call[0] for call in calls].count('archive'), 0 if site == 'spawn' else 1)
                    self.assertNotIn('secret', json.dumps(result))
        result, state, calls = self.probe_http(errors={'post_message': 403, 'archive': 404})
        self.assertEqual(result['error_detail'], 'hapi_http_4xx:403:post_message;hapi_http_4xx:404:archive')
        self.assertEqual(state['last_error'], result['error_detail'])
        self.assertEqual([call[0] for call in calls], ['spawn', 'get_session', 'post_message', 'archive'])
        for status in (401, 403):
            result, state, calls = self.probe_http(errors={'authenticate': status})
            self.assertEqual(result['status'], 'probe_failed')
            self.assertEqual(state['last_error'], f'hapi_http_4xx:{status}:spawn:authenticate')
            self.assertEqual([call[0] for call in calls], ['authenticate'])

    def test_failed_probe_usage_gap_does_not_hide_independent_recovery(self):
        result, _, _ = self.probe_http(errors={'post_message': 404})
        self.assertEqual(result['status'], 'probe_failed')
        # A recently archived probe without a turn is visible in the ordinary
        # Claude catalogue; it is not a credible zero-usage sample.
        sid = result['session_id']
        self.client.sessions[sid] = {'metadata': {'flavor': 'claude'}, 'active': False,
                                     'updatedAt': self.NOW, 'messages': []}
        snapshot = self.sync('claude')
        self.assertEqual(snapshot['missing_sessions'], 1)
        self.assertIn(sid + ':usage_missing', snapshot['sampling_error'])
        self.assertFalse(snapshot['coverage_complete'])
        self.assertTrue(snapshot['exhausted'])
        self.session('claude', [self.reply('claude')], sid='real-owner')
        snapshot = self.sync('claude')
        self.assertFalse(snapshot['exhausted'])
        self.assertEqual(snapshot['missing_sessions'], 1)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT source FROM quota_recoveries').fetchone()[0], 'hapi_success')
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM claude_no_banner_observations').fetchone()[0], 0)

    def test_unmanaged_success_keeps_exhaustion_but_ingests_usage_and_limits(self):
        for pool in ('agy', 'claude'):
            with self.subTest(pool=pool):
                self.limit(pool)
                sid = 'unmanaged-'+pool
                banner = {'id': 'limit', 'createdAt': (self.NOW-5)*1000,
                          'content': {'type': 'error', 'status': 429}}
                self.session(pool, [banner, self.reply(pool)], sid=sid, managed=None)
                self.assertTrue(self.sync(pool)['exhausted'])
                with journal.connect(self.path) as conn:
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 0)
                    session_column = 'session_id' if pool == 'agy' else 'hapi_session_id'
                    row = conn.execute(f'SELECT output_tokens FROM {pool}_usage_ledger WHERE {session_column}=?',
                                       (sid,)).fetchone()
                    self.assertEqual(row[0], 1)
                    signal = conn.execute(f'SELECT limited,recorded_at FROM {pool}_quota_signals WHERE source=?',
                                          ('hapi:'+sid,)).fetchone()
                    self.assertEqual(tuple(signal), (1, self.NOW-5))
                # An agy reply without usage must also fail the recovery identity check.
                self.client.sessions[sid]['messages'] = [self.reply(pool, identity='text-only', usage=False)]
                self.assertTrue(self.sync(pool)['exhausted'])
                with journal.connect(self.path) as conn:
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 0)

    def test_managed_owner_secondary_worker_and_recorded_probe_success_recover(self):
        for pool in ('agy', 'claude'):
            for managed in ('owner', 'secondary_owner', 'worker', 'probe'):
                with self.subTest(pool=pool, managed=managed):
                    self.client.sessions.clear()
                    with journal.transaction(self.path) as conn:
                        conn.execute('DELETE FROM quota_recoveries')
                    self.limit(pool)
                    sid = pool+'-'+managed
                    self.session(pool, [self.reply(pool)], sid=sid, managed=managed)
                    self.assertFalse(self.sync(pool)['exhausted'])
                    with journal.connect(self.path) as conn:
                        rows = conn.execute('SELECT pool,source,request_json FROM quota_recoveries').fetchall()
                        self.assertEqual(len(rows), 1)
                        self.assertEqual(tuple(rows[0])[:2], (pool, 'hapi_success'))
                        self.assertEqual(json.loads(rows[0]['request_json'])['session_id'], sid)
                        self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)

    def test_owner_runtime_and_probe_pool_cannot_authorize_other_pool_recovery(self):
        for pool, other in (('agy', 'claude'), ('claude', 'agy')):
            for managed in ('owner', 'secondary_owner', 'probe'):
                with self.subTest(pool=pool, managed=managed):
                    self.client.sessions.clear()
                    self.limit(pool)
                    sid = pool+'-wrong-'+managed
                    self.session(pool, [self.reply(pool)], sid=sid, managed=managed, runtime=other)
                    self.assertTrue(self.sync(pool)['exhausted'])
                    with journal.connect(self.path) as conn:
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 0)

    def test_probe_sa_fallback_explicit_environment_and_argument_precedence(self):
        fallback = {'COCODB_SA_HAPI_MACHINE_ID': 'sa-machine', 'COCODB_SA_OWNER_DIRECTORY': '/work/sa'}
        overrides = {'COCODB_QUOTA_PROBE_MACHINE_ID': 'probe-machine', 'COCODB_QUOTA_PROBE_DIR': '/work/probe'}
        cases = [
            (fallback, {}, ('sa-machine', '/work/sa')),
            ({**fallback, **overrides}, {}, ('probe-machine', '/work/probe')),
            ({**fallback, 'COCODB_QUOTA_PROBE_MACHINE_ID': 'probe-machine'}, {}, ('probe-machine', '/work/sa')),
            ({**fallback, 'COCODB_QUOTA_PROBE_DIR': '/work/probe'}, {}, ('sa-machine', '/work/probe')),
            ({**fallback, **overrides}, {'machine_id': 'arg-machine', 'directory': '/work/arg'},
             ('arg-machine', '/work/arg')),
            ({}, {}, None),
            ({'COCODB_SA_HAPI_MACHINE_ID': 'sa-machine'}, {}, None),
            ({'COCODB_SA_OWNER_DIRECTORY': '/work/sa'}, {}, None),
        ]
        for pool in ('agy', 'claude'):
            for env, args, expected in cases:
                with self.subTest(pool=pool, env=env, args=args):
                    with journal.transaction(self.path) as conn:
                        conn.execute('DELETE FROM quota_recoveries')
                    self.limit(pool)
                    client = self.probe_client([self.reply(pool, usage=False)])
                    with mock.patch.dict(os.environ, {**self.env, **env}, clear=True):
                        result = quota.probe_exhausted_pool(self.path, pool, client, now=self.NOW,
                                                           force=True, **args)
                    if expected is None:
                        self.assertEqual(result['status'], 'skipped_unconfigured')
                        self.assertEqual(client.mock_calls, [])
                    else:
                        self.assertEqual(result['status'], 'recovered')
                        endpoint, body = client.post_with_raw.call_args.args
                        self.assertEqual(endpoint, '/api/machines/'+expected[0]+'/spawn')
                        self.assertEqual(body['directory'], expected[1])

    def test_recovery_pool_and_window_isolation_all_coverage_and_conflicts(self):
        for pool in ('agy', 'claude'):
            for window in ('five_hour', 'seven_day'):
                self.limit(pool, source=window, window=window)
        for pool in ('agy', 'claude'):
            request = {'request_id': pool+'-weekly', 'provenance': 'operator verified'}
            quota.recover_quota(self.path, pool, request, window='seven_day', now=self.NOW)
            with journal.connect(self.path) as conn:
                self.assertIsNotNone(quota.exhausted_until(conn, pool, self.NOW))
                self.assertIsNone(quota.exhausted_until(conn, pool, self.NOW, 'seven_day'))
                self.assertIsNotNone(quota.exhausted_until(conn, pool, self.NOW, 'all'))
            for changed in ({'pool': 'claude' if pool == 'agy' else 'agy'}, {'window': 'five_hour'}):
                with self.assertRaisesRegex(ValueError, 'quota_recovery_conflict'):
                    quota.recover_quota(self.path, changed.get('pool', pool), request,
                                        window=changed.get('window', 'seven_day'), now=self.NOW+1)
            quota.recover_quota(self.path, pool, dict(request, request_id=pool+'-all'), now=self.NOW)
            with journal.connect(self.path) as conn:
                self.assertIsNone(quota.exhausted_until(conn, pool, self.NOW, 'all'))
            for window in ('five_hour', 'seven_day'):
                self.limit(pool, source='new-'+window, window=window, at=self.NOW+1)
                with journal.connect(self.path) as conn:
                    self.assertIsNotNone(quota.exhausted_until(conn, pool, self.NOW+2, window))

    def test_readonly_legacy_table_and_missing_tables_do_not_migrate(self):
        self.limit('agy')
        with journal.transaction(self.path) as conn:
            conn.execute('DROP TABLE quota_recoveries')
            conn.execute('CREATE TABLE agy_quota_recoveries (request_id TEXT PRIMARY KEY, confirmed_at REAL NOT NULL, '
                         'request_json TEXT NOT NULL, operator_json TEXT NOT NULL, signals_json TEXT NOT NULL)')
            conn.execute('INSERT INTO agy_quota_recoveries VALUES (?,?,?,?,?)', ('legacy', self.NOW, '{}', '{}', '[]'))
        self.assertFalse(self.snapshot('agy')['exhausted'])
        with journal.connect(self.path) as conn:
            self.assertIsNone(conn.execute("SELECT name FROM sqlite_master WHERE name='quota_recoveries'").fetchone())
            self.assertEqual(quota._recovered_at(conn, 'claude'), -1)
            self.assertEqual(quota._recovered_at(conn, 'agy', 'seven_day'), -1)

    def test_real_success_recovers_both_pools_idempotently_and_keeps_warning_and_history(self):
        for pool in ('agy', 'claude'):
            with self.subTest(pool=pool):
                self.limit(pool)
                record = quota.record_agy_signal if pool == 'agy' else quota.record_signal
                record(self.path, 'warning', utilization_pct=85, recorded_at=self.NOW-5)
                with journal.connect(self.path) as conn:
                    history = [tuple(row) for row in conn.execute('SELECT * FROM quota_calibration_samples')]
                    audit = [tuple(row) for row in conn.execute('SELECT * FROM claude_calibration_audit')]
                self.session(pool, [self.reply(pool)])
                recovered = self.sync(pool)
                self.assertFalse(recovered['exhausted'])
                self.assertEqual(recovered['utilization_pct'], 85)
                with journal.connect(self.path) as conn:
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM claude_no_banner_observations').fetchone()[0], 0)
                self.assertFalse(self.sync(pool)['exhausted'])
                with journal.connect(self.path) as conn:
                    rows = conn.execute('SELECT * FROM quota_recoveries WHERE pool=?', (pool,)).fetchall()
                    self.assertEqual(len(rows), 1)
                    request_id = (f'hapi_success:claude:five_hour:real-call:reply' if pool == 'claude'
                                  else f'hapi_success:{pool}:real-call:reply')
                    self.assertEqual(rows[0]['request_id'], request_id)
                    self.assertEqual((rows[0]['window'], rows[0]['source'], rows[0]['confirmed_at']),
                                     ('five_hour' if pool == 'claude' else 'all', 'hapi_success', self.NOW-1))
                    self.assertIsNone(rows[0]['operator_json'])
                    self.assertEqual([tuple(row) for row in conn.execute('SELECT * FROM quota_calibration_samples')], history)
                    self.assertEqual([tuple(row) for row in conn.execute('SELECT * FROM claude_calibration_audit')], audit)
                self.limit(pool, source='new', at=self.NOW)
                self.assertTrue(self.sync(pool)['exhausted'])

    def test_same_batch_new_limit_and_session_error_at_or_after_success_block_recovery(self):
        for pool in ('agy', 'claude'):
            for kind in ('limit', 'error', 'equal_error'):
                with self.subTest(pool=pool, kind=kind):
                    self.limit(pool)
                    failed = {'id': 'failure', 'createdAt': (self.NOW if kind != 'equal_error' else self.NOW-1)*1000,
                              'content': {'type': 'error', 'message': 'authentication failed'}}
                    if kind == 'limit':
                        failed['content'] = {'window': 'five_hour', 'limited': True, 'reset_at': self.NOW+7200}
                    self.session(pool, [self.reply(pool), failed])
                    self.assertTrue(self.sync(pool)['exhausted'])
                    with journal.connect(self.path) as conn:
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 0)

    def test_earlier_error_does_not_block_new_success_and_errors_are_session_scoped(self):
        for pool in ('agy', 'claude'):
            self.limit(pool)
            self.session(pool, [self.reply(pool), {'id': 'old-error', 'createdAt': (self.NOW-2)*1000,
                'content': {'type': 'error', 'message': 'old error'}}])
            self.session(pool, [{'id': 'other-error', 'createdAt': self.NOW*1000,
                'content': {'type': 'error', 'message': 'unrelated error'}}], sid='other')
            self.assertFalse(self.sync(pool)['exhausted'])

    def test_local_hook_blocks_never_attest_recovery_even_with_usage(self):
        texts = (f'⚠️ {gate.HOOK_BLOCK_MARKER} an arbitrary blocked reason',
                 '⚠ 受管 Owner 当前处于挂起状态（owner_held: agy_quota_limited）',
                 '⚠ cocodb-core bridge daemon unavailable; action blocked (fail-closed)',
                 '⚠ circuit breaker backoff; retry_after=2.000 seconds')
        blocks = ({'injectSteps': [{'errorMessage': {'userMessage': texts[0]}}]},
                  {'decision': 'block', 'reason': texts[1]},
                  {'type': 'error', 'message': texts[2]},
                  {'hookSpecificOutput': {'permissionDecision': 'deny', 'permissionDecisionReason': texts[3]}},
                  {'error': {'message': '任务已 park，等待 continue'}})
        for pool in ('agy', 'claude'):
            self.limit(pool, reset=self.NOW+142*3600)
            for index, block in enumerate(blocks):
                with self.subTest(pool=pool, block=block):
                    reply = self.reply(pool, identity=f'block-{index}')
                    reply['content'].update(block)
                    self.session(pool, [reply])
                    self.assertTrue(self.sync(pool)['exhausted'])
            reply = self.reply(pool, identity='serialized-block')
            reply['role'] = 'assistant'
            reply['content'] = json.dumps(dict(reply['content'], **blocks[0]))
            self.session(pool, [reply])
            self.assertTrue(self.sync(pool)['exhausted'])
            if pool == 'agy':
                # ACP can report a hook message without any token-usage object.
                reply = self.reply(pool, identity='acp-block', usage=False)
                reply['content'] = {'role': 'agent', 'content': {'type': 'error', 'message': texts[0]}}
                self.session(pool, [reply])
                self.assertTrue(self.sync(pool)['exhausted'])
                reply['id'] = 'acp-data-block'
                reply['content']['content'] = {'type': 'error', 'data': json.dumps([texts[0]])}
                self.session(pool, [reply])
                self.assertTrue(self.sync(pool)['exhausted'])
            with journal.connect(self.path) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries WHERE pool=?', (pool,)).fetchone()[0], 0)
            reply = self.reply(pool, identity='verified', at=self.NOW-2)
            reply['content']['text'] = texts[0] + ' is quoted from a README.'
            reply['content']['content'] = [{'type': 'tool_result', 'content': texts[0]},
                                           {'type': 'tool-call-result', 'data': {'reason': texts[1], 'error': {'message': texts[2]}}}]
            blocked = self.reply(pool, identity='late-block')
            blocked['content'].update(blocks[0])
            self.session(pool, [reply, blocked])
            self.assertFalse(self.sync(pool)['exhausted'])
            with journal.connect(self.path) as conn:
                row = conn.execute('SELECT source,request_json FROM quota_recoveries WHERE pool=?', (pool,)).fetchone()
                self.assertEqual((row['source'], json.loads(row['request_json'])['msg_id']), ('hapi_success', 'verified'))

    def test_probe_reply_quoting_hook_reason_can_recover(self):
        for pool in ('agy', 'claude'):
            self.limit(pool)
            reply = self.reply(pool, usage=False)
            reply['content']['text'] = f'任务已 park 是文档中的示例，{gate.HOOK_BLOCK_MARKER} 是引用。'
            result = self.probe(pool, self.probe_client([reply]))
            self.assertEqual(result['status'], 'recovered')
            self.assertFalse(result['quota']['exhausted'])
            self.assertIsNone(result['quota']['exhausted_until'])
            with journal.connect(self.path) as conn:
                self.assertEqual([row[0] for row in conn.execute('SELECT source FROM quota_recoveries WHERE pool=?', (pool,))],
                                 ['hapi_probe'])

    def test_probe_hook_block_is_not_recovery_evidence(self):
        for pool in ('agy', 'claude'):
            self.limit(pool)
            reply = self.reply(pool, usage=False)
            reply['content']['errorMessage'] = {'userMessage': gate.HOOK_BLOCK_MARKER + ' locally refused'}
            result = self.probe(pool, self.probe_client([reply]))
            self.assertEqual(result['status'], 'probe_failed')
            self.assertTrue(result['quota']['exhausted'])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 0)

    def test_non_success_future_and_missing_timestamp_never_recover(self):
        for pool in ('agy', 'claude'):
            for kind in ('old', 'future', 'zero', 'user', 'error'):
                with self.subTest(pool=pool, kind=kind):
                    self.limit(pool)
                    reply = self.reply(pool)
                    if kind == 'old':
                        reply['createdAt'] = (self.NOW-10)*1000
                    if kind == 'future':
                        reply['createdAt'] = (self.NOW+61)*1000
                    if kind == 'zero':
                        reply['content']['usage']['output_tokens'] = 0
                        reply['content'].pop('text')
                    if kind == 'user':
                        reply['role'] = 'user'
                    if kind == 'error':
                        reply['content']['is_error'] = True
                    self.session(pool, [reply])
                    self.assertTrue(self.sync(pool)['exhausted'])
                    # Each case has a fresh message identity so ledger dedup cannot hide it.
                    with journal.transaction(self.path) as conn:
                        conn.execute(f'DELETE FROM {pool}_usage_ledger')
            if pool == 'agy':
                reply = self.reply(pool, usage=False)
                reply.pop('createdAt')
                self.session(pool, [reply])
                self.assertTrue(self.sync(pool)['exhausted'])

    def test_agy_thinking_and_usage_less_acp_reply_recover(self):
        for kind in ('thinking', 'no_usage'):
            self.limit('agy', at=self.NOW-(10 if kind == 'thinking' else 3), source=kind)
            reply = self.reply('agy', identity=kind, usage=kind != 'no_usage', output=0,
                               at=self.NOW-(5 if kind == 'thinking' else 1))
            if kind == 'thinking':
                reply['content'].pop('text')
                reply['content']['usage'] = {'thinking_tokens': 1}
            else:
                reply['content'] = {'role': 'agent', 'content': {'type': 'codex',
                    'data': {'type': 'message', 'message': 'OK'}}}
            self.session('agy', [reply])
            self.assertFalse(self.sync('agy')['exhausted'])

    def test_zero_utilization_from_same_source_does_not_clear_exhaustion(self):
        for pool in ('agy', 'claude'):
            self.limit(pool)
            record = quota.record_agy_signal if pool == 'agy' else quota.record_signal
            record(self.path, 'provider', utilization_pct=0, recorded_at=self.NOW-1)
            self.assertTrue(self.snapshot(pool)['exhausted'])

    def test_automatic_all_window_recovery_preserves_weekly_warning(self):
        for pool in ('agy', 'claude'):
            self.limit(pool)
            self.limit(pool, source='weekly-limit', window='seven_day')
            record = quota.record_agy_signal if pool == 'agy' else quota.record_signal
            record(self.path, 'weekly-warning', utilization_pct=85, recorded_at=self.NOW-5, note='seven_day')
            self.session(pool, [self.reply(pool)])
            self.assertFalse(self.sync(pool)['exhausted'])
            with journal.connect(self.path) as conn:
                self.assertIsNone(quota.exhausted_until(conn, pool, self.NOW, 'seven_day'))
                warnings = quota._active_signals(conn, pool, self.NOW, window='seven_day')
                self.assertEqual([(row['source'], row['utilization_pct']) for row in warnings], [('weekly-warning', 85)])
            self.limit(pool, source='new-weekly', window='seven_day', at=self.NOW)
            with journal.connect(self.path) as conn:
                self.assertIsNotNone(quota.exhausted_until(conn, pool, self.NOW, 'seven_day'))

    def test_error_banner_and_incomplete_page_cannot_supply_success(self):
        for pool in ('agy', 'claude'):
            for kind in ('error_banner', 'incomplete', 'malformed_signal'):
                self.limit(pool)
                reply = self.reply(pool)
                if kind == 'error_banner':
                    reply['content']['text'] = 'API Error: 403 region ineligible'
                self.session(pool, [reply])
                self.session(pool, [], sid='other')
                if kind == 'malformed_signal':
                    self.session(pool, [{'id': 'new-limit', 'createdAt': self.NOW*1000,
                        'content': {'window': 'five_hour', 'limited': True, 'utilization_pct': 'invalid'}}], sid='other')
                original = self.client.get
                def get(endpoint):
                    result = original(endpoint)
                    if kind == 'incomplete' and endpoint.endswith('/messages'):
                        return dict(result, page={'hasMore': True})
                    return result
                with mock.patch.object(self.client, 'get', side_effect=get):
                    self.assertTrue(self.sync(pool)['exhausted'])
                with journal.transaction(self.path) as conn:
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 0)
                    conn.execute(f'DELETE FROM {pool}_usage_ledger')

    def test_probe_zero_calls_when_not_exhausted_unconfigured_or_cooldown(self):
        for pool in ('agy', 'claude'):
            client = self.probe_client()
            self.assertEqual(self.probe(pool, client)['status'], 'not_exhausted')
            self.limit(pool)
            self.assertEqual(quota.probe_exhausted_pool(self.path, pool, client, now=self.NOW)['status'], 'skipped_unconfigured')
            with journal.transaction(self.path) as conn:
                conn.execute('INSERT OR REPLACE INTO quota_probe_state VALUES (?,?,?,?,?)', (pool, self.NOW-1799, 'probe_failed', None, 'error'))
            self.assertEqual(self.probe(pool, client)['status'], 'cooldown')
            with journal.connect(self.path) as conn:
                state = tuple(conn.execute('SELECT * FROM quota_probe_state WHERE pool=?', (pool,)).fetchone())
                self.assertFalse(quota.probe_due(conn, pool, self.NOW))
                self.assertTrue(quota.probe_due(conn, pool, self.NOW+1))
                with mock.patch.dict(os.environ, COCODB_QUOTA_PROBE_INTERVAL_SECONDS='nan'):
                    self.assertFalse(quota.probe_due(conn, pool, self.NOW+1))
                    for force in (False, True):
                        result = self.probe(pool, client, force=force)
                        self.assertEqual((result['status'], result['error_detail']), ('probe_failed', 'invalid_probe_config'))
                self.assertEqual(tuple(conn.execute('SELECT * FROM quota_probe_state WHERE pool=?', (pool,)).fetchone()), state)
            self.assertEqual(client.mock_calls, [])

    def test_probe_success_force_and_environment_configuration_stop_without_owner_state(self):
        for pool in ('agy', 'claude'):
            self.limit(pool)
            record = quota.record_agy_signal if pool == 'agy' else quota.record_signal
            record(self.path, 'warning', utilization_pct=85, recorded_at=self.NOW-4)
            client = self.probe_client([self.reply(pool, usage=False)])
            with journal.connect(self.path) as conn:
                before = {table: [tuple(row) for row in conn.execute('SELECT * FROM '+table)]
                          for table in ('operations', 'owner_slots', 'owner_instances', 'worktree_leases',
                                        'quota_calibration_samples', 'claude_no_banner_observations', 'claude_calibration_audit')}
            with journal.transaction(self.path) as conn:
                conn.execute('INSERT OR REPLACE INTO quota_probe_state VALUES (?,?,?,?,?)', (pool, self.NOW, 'probe_failed', None, 'error'))
            with mock.patch.dict(os.environ, {'COCODB_QUOTA_PROBE_MACHINE_ID': 'env-machine',
                    'COCODB_QUOTA_PROBE_DIR': '/work/env', 'COCODB_'+pool.upper()+'_PROBE_MODEL':
                    'gemini-4-neon-high' if pool == 'agy' else 'haiku'}):
                result = quota.probe_exhausted_pool(self.path, pool, client, now=self.NOW, force=True)
            self.assertEqual(result['status'], 'recovered')
            self.assertFalse(result['quota']['exhausted'])
            self.assertEqual(result['quota']['utilization_pct'], 85)
            endpoint, body = client.post_with_raw.call_args.args
            self.assertEqual(endpoint, '/api/machines/env-machine/spawn')
            self.assertEqual(body['directory'], '/work/env')
            self.assertEqual(body['agent'], pool)
            self.assertEqual(body['permissionMode'], 'always-proceed' if pool == 'agy' else 'bypassPermissions')
            self.assertEqual(client.post.call_args_list[-1], mock.call('/api/sessions/probe-session/archive', {}))
            with journal.connect(self.path) as conn:
                self.assertEqual(conn.execute('SELECT last_outcome FROM quota_probe_state WHERE pool=?', (pool,)).fetchone()[0], 'recovered')
                self.assertEqual(conn.execute('SELECT source FROM quota_recoveries WHERE pool=?', (pool,)).fetchone()[0], 'hapi_probe')
                for table, rows in before.items():
                    self.assertEqual([tuple(row) for row in conn.execute('SELECT * FROM '+table)], rows, table)

    def test_probe_limit_or_429_records_new_signal_and_stops(self):
        for pool in ('agy', 'claude'):
            for content in ({'code': 429}, {'window': 'five_hour', 'limited': True, 'reset_at': self.NOW+7000}):
                self.limit(pool)
                client = self.probe_client([{'id': 'limit', 'createdAt': (self.NOW+1)*1000, 'content': content}, self.reply(pool)])
                result = self.probe(pool, client, force=True)
                self.assertEqual(result['status'], 'still_exhausted')
                self.assertTrue(result['quota']['exhausted'])
                self.assertEqual(client.post.call_args_list[-1], mock.call('/api/sessions/probe-session/archive', {}))
                with journal.connect(self.path) as conn:
                    self.assertTrue(conn.execute(f'SELECT 1 FROM {pool}_quota_signals WHERE source=? AND limited=1', ('hapi:probe-session',)).fetchone())
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 0)

    def test_probe_ignores_historical_limits_until_current_reply(self):
        history = [{'content': {'code': 429}},
                   {'createdAt': (self.NOW-1)*1000, 'content': {'code': 429}},
                   {'createdAt': self.NOW*1000, 'content': {'code': 429}}]
        for pool in ('agy', 'claude'):
            self.limit(pool)
            client = self.probe_client()
            client.get.side_effect = [{'session': {'active': True}}, {'messages': history},
                                      {'messages': history + [self.reply(pool, at=self.NOW+1, usage=False)]}]
            result = self.probe(pool, client)
            self.assertEqual(result['status'], 'recovered')
            self.assertFalse(result['quota']['exhausted'])
            with journal.connect(self.path) as conn:
                self.assertIsNone(conn.execute(f'SELECT 1 FROM {pool}_quota_signals WHERE source=?', ('hapi:probe-session',)).fetchone())

    def test_probe_stale_or_undated_429_alone_is_not_current_evidence(self):
        for pool in ('agy', 'claude'):
            self.limit(pool)
            for fields in ({}, {'createdAt': (self.NOW-1)*1000}, {'createdAt': self.NOW*1000}):
                with self.subTest(pool=pool, timestamp=fields):
                    client = self.probe_client([dict(fields, content={'code': 429})])
                    result = self.probe(pool, client, force=True)
                    self.assertEqual((result['status'], result['error_code']), ('probe_failed', 'probe_timeout'))
                    self.assertTrue(result['quota']['exhausted'])
                    with journal.connect(self.path) as conn:
                        self.assertIsNone(conn.execute(f'SELECT 1 FROM {pool}_quota_signals WHERE source=?', ('hapi:probe-session',)).fetchone())
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 0)

    def test_probe_failures_timeout_redaction_and_finally_stop(self):
        for pool in ('agy', 'claude'):
            for stage in ('spawn', 'delivery', 'transport', 'timeout', 'error_banner', 'malformed'):
                self.limit(pool)
                client = self.probe_client()
                secret = hapi.HapiError('credential=secret region denied', code='hapi_transport')
                if stage == 'spawn':
                    client.post_with_raw.side_effect = secret
                elif stage == 'delivery':
                    client.post.side_effect = [secret, {'ok': True}]
                elif stage == 'transport':
                    client.get.side_effect = secret
                elif stage == 'error_banner':
                    client.get.return_value = {'messages': [{'content': {'type': 'error', 'message': 'region denied'}}]}
                elif stage == 'malformed':
                    client.get.return_value = {'messages': None}
                result = self.probe(pool, client, force=True)
                self.assertEqual(result['status'], 'probe_failed', stage)
                self.assertTrue(result['quota']['exhausted'])
                self.assertNotIn('secret', json.dumps(result))
                if stage != 'spawn':
                    self.assertEqual(client.post.call_args_list[-1], mock.call('/api/sessions/probe-session/archive', {}))
                with journal.connect(self.path) as conn:
                    state = conn.execute('SELECT * FROM quota_probe_state WHERE pool=?', (pool,)).fetchone()
                    self.assertEqual(state['last_outcome'], 'probe_failed')
                    self.assertEqual(state['last_probe_at'], self.NOW)
                    if pool == 'agy':
                        self.assertTrue(result['quota']['probe_failed'])
                    self.assertIsNotNone(state['last_error'])
                    self.assertNotIn('secret', state['last_error'])
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM quota_recoveries').fetchone()[0], 0)

    def test_probe_stop_failure_is_recorded_without_erasing_success_evidence(self):
        self.limit('claude')
        client = self.probe_client([self.reply('claude')])
        client.post.side_effect = [{'ok': True}, hapi.HapiError('stop transport secret')]
        result = self.probe('claude', client)
        self.assertEqual(result['status'], 'recovered')
        self.assertEqual(result['error_code'], 'probe_stop_failed')

    def test_probe_ignores_user_system_reasoning_and_tool_only_messages(self):
        for pool in ('agy', 'claude'):
            self.limit(pool)
            for content in ({'role': 'user', 'text': 'OK'}, {'role': 'system', 'type': 'message', 'message': 'OK'},
                            {'role': 'assistant', 'content': [{'type': 'tool_use', 'input': {'text': 'OK'}}]},
                            {'role': 'agent', 'content': {'type': 'reasoning', 'message': 'OK'}}):
                client = self.probe_client([{'id': 'not-reply', 'content': content}])
                result = self.probe(pool, client, force=True)
                self.assertEqual(result['status'], 'probe_failed', content)
                self.assertTrue(result['quota']['exhausted'])
                self.assertEqual(result['error_code'], 'probe_timeout')

    def test_probe_explicit_model_validation_and_cooldown_expiry(self):
        self.limit('agy')
        client = self.probe_client([self.reply('agy', usage=False)])
        result = self.probe('agy', client, model='claude-opus')
        self.assertEqual(result['status'], 'probe_failed')
        client.post_with_raw.assert_not_called()
        with mock.patch.dict(os.environ, {'COCODB_QUOTA_PROBE_INTERVAL_SECONDS': '1'}):
            result = quota.probe_exhausted_pool(self.path, 'agy', client, machine_id='machine', directory='/work',
                                               now=self.NOW+1, model='gemini-4-neon-high')
        self.assertEqual(result['status'], 'recovered')

    def test_probe_wrapper_denies_managed_identity_before_loading_token(self):
        import subprocess
        command = Path(__file__).resolve().parents[1] / 'bin/cocodb-bridge-sa'
        result = subprocess.run([str(command), 'owner', 'quota-probe', '--operator', '--pool', 'agy'],
            env=dict(os.environ, COCODB_OWNER_CREDENTIAL='managed', COCODB_HAPI_TOKEN_FILE='/nonexistent'),
            text=True, capture_output=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout)['error_code'], 'operator_context_required')
        self.assertEqual(result.stderr, '')

    def test_drain_syncs_before_optional_probe_and_unblocks_queue(self):
        for pool in ('agy', 'claude'):
            for enabled, recovered_by in (('0', 'none'), ('1', 'sync'), ('1', 'probe')):
                record = quota.record_agy_signal if pool == 'agy' else quota.record_signal
                record(self.path, 'provider', limited=True, recorded_at=time.time(), reset_at=time.time()+1800)
                calls = []
                def status(path, client=None, pool='both'):
                    if client:
                        calls.append('sync')
                        if recovered_by == 'sync':
                            quota.recover_quota(path, pool, {'request_id': f'{pool}-{enabled}-{recovered_by}', 'provenance': 'test'})
                    return quota._evaluate_pool(path, pool if pool != 'both' else 'claude', time.time())
                def probe(path, name, client):
                    calls.append('probe')
                    quota.recover_quota(path, name, {'request_id': f'{pool}-{enabled}-{recovered_by}', 'provenance': 'test'})
                    return {'status': 'recovered'}
                task = pool+'-'+recovered_by
                with journal.transaction(self.path) as conn:
                    conn.execute('INSERT INTO owner_quota_queue (task_ref,start_json,reason,queued_at,pool) VALUES (?,?,?,?,?)',
                                 (task, json.dumps({'task_ref': task}), 'five_hour_limited', 1, pool))
                with mock.patch.dict(os.environ, {'COCODB_QUOTA_PROBE_ENABLED': enabled}), \
                     mock.patch('bridge.owner.quota_status', side_effect=status), \
                     mock.patch('bridge.quota.probe_exhausted_pool', side_effect=probe) as probing, \
                     mock.patch('bridge.owner.start', return_value={'status': 'created'}), \
                     mock.patch('bridge.task_lifecycle.gate', return_value=None):
                    result = owner.drain_quota_queue(self.path, self.client, pool=pool)
                self.assertEqual(calls, ['sync', 'probe'] if recovered_by == 'probe' else ['sync'])
                self.assertEqual(bool(result['promoted']), recovered_by != 'none')
                if recovered_by != 'probe':
                    probing.assert_not_called()
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM owner_quota_queue')

    def test_tick_probes_upgraded_agy_without_pending_requests_only_when_due(self):
        task = 'org/repo#1'
        self.limit('agy', at=self.NOW-2000, reset=self.NOW+142*3600)
        with journal.transaction(self.path) as conn:
            conn.execute("""INSERT INTO owner_modes (task_ref,owner_mode,upgraded,upgrade_reason,start_json)
                VALUES (?,'dual_opus_neon',1,'agy_long_exhausted','{}')""", (task,))
            conn.execute("INSERT INTO quota_probe_state VALUES ('agy',?,'still_exhausted',NULL,NULL)", (self.NOW-1799,))
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_quota_queue').fetchone()[0], 0)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_admission_intents').fetchone()[0], 0)
        probe_client = self.probe_client([{'content': {'code': 429}}])
        original = quota.probe_exhausted_pool

        def probe(path, name, client):
            probe_client.get.return_value['messages'][0]['createdAt'] = (time.time()+1)*1000
            return original(path, name, probe_client, machine_id='m', directory='/work')

        with mock.patch.dict(os.environ, COCODB_QUOTA_PROBE_ENABLED='1'), \
             mock.patch('time.time', return_value=self.NOW) as clock, \
             mock.patch.object(quota, 'probe_exhausted_pool', side_effect=probe) as probing:
            for elapsed, calls in ((0, 0), (1, 1), (31, 1), (1801, 2)):
                clock.return_value = self.NOW+elapsed
                bridge_daemon._owner_maintenance_tick(self.path, self.client)
                self.assertEqual(probing.call_count, calls)
                self.assertEqual(probe_client.post_with_raw.call_count, calls)
            clock.return_value = self.NOW+3601
            with journal.transaction(self.path) as conn:
                conn.execute('UPDATE owner_modes SET upgrade_reason=? WHERE task_ref=?', (owner.OPERATOR_UPGRADE_REASON, task))
                self.assertTrue(owner._fallback_mode(conn, task))
                self.assertTrue(quota.probe_due(conn, 'agy'))
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_quota_queue').fetchone()[0], 0)
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_admission_intents').fetchone()[0], 0)
            result = owner.drain_quota_queue(self.path, self.client, pool='agy')
            self.assertTrue(result['quota']['exhausted'])
            self.assertEqual((result['promoted'], result['held']), ([], []))
            self.assertEqual(probing.call_count, 2)
            self.assertEqual(probe_client.post_with_raw.call_count, 2)
            with journal.transaction(self.path) as conn:
                conn.execute('UPDATE owner_modes SET upgrade_reason=? WHERE task_ref=?', (owner.AGY_FALLBACK_REASON, task))
            journal.set_hold(self.path, task, 'owner', True, 1, 'park')
            bridge_daemon._owner_maintenance_tick(self.path, self.client)
            self.assertEqual(probing.call_count, 2)
            journal.set_hold(self.path, task, 'owner', False, 2, 'continue')
            for terminal in ('closed', 'completed', 'cancelled'):
                with journal.transaction(self.path) as conn:
                    conn.execute('INSERT OR REPLACE INTO task_lifecycle (task_ref,terminal_state) VALUES (?,?)', (task, terminal))
                bridge_daemon._owner_maintenance_tick(self.path, self.client)
                self.assertEqual(probing.call_count, 2)

    def test_probe_cli_private_operator_only_and_recovery_claude_window(self):
        from bridge import core_admin
        for action, params in (('quota-probe', ['--pool', 'claude', '--force', '--machine-id', 'm', '--directory', '/w', '--model', 'haiku']),
                               ('quota-recover', ['--pool', 'claude', '--window', 'seven_day', '--json-file', '-'])):
            with mock.patch('bridge.hapi.Client') as client, \
                 mock.patch.dict(os.environ, {'COCODB_WORKER_CREDENTIAL': 'managed'}), redirect_stdout(io.StringIO()) as output:
                self.assertEqual(cli.main(['owner', action, '--operator', *params]), 1)
                self.assertEqual(json.loads(output.getvalue())['error_code'], 'operator_context_required')
                client.assert_not_called()
            self.assertNotIn('owner.'+action.replace('-', '_'), bridge_daemon.OWNER_ACTIONS | bridge_daemon.WORKER_ACTIONS)
        with mock.patch('bridge.hapi.Client') as client, \
             mock.patch('bridge.quota.probe_exhausted_pool', return_value={'status': 'recovered'}) as probe, \
             redirect_stdout(io.StringIO()):
            self.assertEqual(cli.main(['owner', 'quota-probe', '--operator', '--pool', 'claude', '--force',
                                       '--machine-id', 'm', '--directory', '/w', '--model', 'haiku']), 0)
        probe.assert_called_once_with(self.path, 'claude', client.return_value, force=True, machine_id='m', directory='/w', model='haiku')
        with mock.patch('sys.stdin', io.StringIO(json.dumps({'request_id': 'weekly-cli', 'provenance': 'verified'}))), \
             redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(['owner', 'quota-recover', '--operator', '--pool', 'claude', '--window', 'seven_day', '--json-file', '-']), 0)
        self.assertEqual(json.loads(output.getvalue())['window'], 'seven_day')


if __name__ == '__main__':
    unittest.main()
