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

from bridge import bridge_daemon, cli, daemon_client, journal, message, owner, owner_hook, quota, usage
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
        self.env.update(COCODB_JOURNAL=str(self.path), COCODB_CLAUDE_5H_TOKEN_BUDGET='1000',
                        COCODB_OWNER_PROBE_COMMAND='["/bin/true"]',
                        COCODB_JOURNAL_REGISTRY=str(self.root / 'registry.json'))
        self.patch = mock.patch.dict(os.environ, self.env, clear=True)
        self.patch.start()
        self.addCleanup(self.patch.stop)
        with journal.connect(self.path, write=True):
            pass
        self.client = FakeHapi()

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

    def test_only_claude_primary_owners_have_quota_hooks(self):
        actor = self.actor(neon=True)
        quota.record_signal(self.path, 'operator', 99, limited=True)
        for tool in ('Edit', 'Write', 'Read'):
            for _ in range(5):
                self.assertIsNone(self.tool(actor, tool))
        actor['slot_role'] = 'secondary_owner'
        self.assertIsNone(self.tool(actor, 'Edit'))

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
        self.assertEqual(snapshot['owner_capacity_remaining_pct'], 40)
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
            status = [line for line in sent[0].splitlines() if line.startswith('Claude 5h:')]
            self.assertEqual(len(status), 1)
            self.assertIn('75%', status[0])
            self.assertIn('agy(Neon) 5h全局: 123 tokens', status[0])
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

    def test_start_at_70_marks_dispatch_only_immediately(self):
        self.ordinary(700)
        result = self.start()
        self.assertEqual(result['status'], 'created')
        self.assertTrue(result['dispatch_only'])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT dispatch_only FROM owner_quota_modes').fetchone()[0], 1)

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


if __name__ == '__main__':
    unittest.main()
