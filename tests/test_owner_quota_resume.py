"""Quota recovery edges resume an interrupted, current Owner exactly once."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
import json
import threading
import unittest
from unittest import mock

from bridge import bridge_daemon, hapi, journal, owner, quota, task_lifecycle
from test_owner_e3 import delivered_input
import test_p10_f3_quota as fixtures
import test_p10_sa_stall_hotfix as hotfix


class OwnerQuotaResumeTests(unittest.TestCase):
    NOW = 2_000_000_000.0
    ref = staticmethod(hotfix.ReadyInputRecoveryTests.ref)
    ready_slot = hotfix.ReadyInputRecoveryTests.ready_slot
    input_row = hotfix.ReadyInputRecoveryTests.input_row
    inputs = hotfix.ReadyInputRecoveryTests.inputs

    def setUp(self):
        fixtures.QuotaTests.setUp(self)
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.clock = stack.enter_context(mock.patch('time.time', return_value=self.NOW))
        # Pool edges use UTC wall time, while signals and inputs use Unix time.
        utc = stack.enter_context(mock.patch.object(journal, 'datetime', wraps=datetime))
        utc.now.side_effect = lambda tz: datetime.fromtimestamp(self.clock.return_value, tz)
        self.client = hotfix.RecordingHapi()

    def message(self, sid, content, *, user=False, local_id=None):
        messages = self.client.sessions[sid]['messages']
        row = {'id': f'{sid}:{len(messages)+1}', 'seq': len(messages)+1,
               'createdAt': self.clock.return_value*1000, 'role': 'user' if user else 'agent',
               'localId': local_id, 'content': {'role': 'user' if user else 'agent', 'content': content}}
        messages.append(row)

    def limit(self, sid, pool='claude', *, window='five_hour', warning=False):
        if pool == 'agy':
            content = {'type': 'message', 'message': '⚠ Individual quota reached. Resets in 60s.'}
        else:
            banner = '⚠️ ' if window == 'seven_day' else ''
            severity, pct = ('warning', 76) if warning else ('reached', 100)
            content = {'type': 'event', 'data': {'type': 'message',
                        'message': f'{banner}Claude AI usage limit {severity}|{int(self.clock.return_value+60)}|{pct}|{window}'}}
        self.message(sid, content)
        # HAPI may emit ready/result after the provider failure.
        self.message(sid, {'type': 'event', 'data': {'type': 'ready'}})

    def interrupted(self, number=58, role='owner', epoch=1, *, window='five_hour', warning=False):
        self.ready_slot(number, epoch, self.NOW-60, self.NOW-59, role=role)
        sid = f'hapi-{number}-e{epoch}-{role}'
        identity = number*10+epoch
        self.input_row(number, identity, epoch, self.NOW-30, role=role, state='turn_ended')
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_inputs SET invoked_at=?,finished_at=? WHERE id=?',
                         (self.NOW-30, self.NOW, identity))
        self.clock.return_value = self.NOW-30
        self.message(sid, {'type': 'text', 'text': '继续工作'}, user=True,
                     local_id=f'cocodb-owner-input-{identity}')
        self.clock.return_value = self.NOW-1
        self.message(sid, {'type': 'output', 'data': {'type': 'assistant',
                     'message': {'content': [{'type': 'text', 'text': '部分结果'}]}}})
        self.clock.return_value = self.NOW
        self.limit(sid, 'agy' if role == 'secondary_owner' else 'claude', window=window, warning=warning)
        return sid

    def tick(self):
        bridge_daemon._owner_maintenance_tick(self.path, self.client)

    def edges(self, pool):
        with journal.connect(self.path) as conn:
            return [dict(row) for row in conn.execute("SELECT * FROM owner_control_events "
                "WHERE kind='quota_recovered' AND pool=? ORDER BY seq", (pool,))]

    def recovery_edge(self, pool='claude'):
        with journal.transaction(self.path) as conn:
            journal.owner_control_event(conn, 'pool', 'quota_recovered', pool=pool, reason='operator')
        return self.edges(pool)[-1]

    def checks(self):
        with journal.connect(self.path) as conn:
            return [dict(row) for row in conn.execute("SELECT * FROM owner_events "
                "WHERE kind='quota_resume_checked' ORDER BY seq")]

    def reset(self, pool='claude'):
        self.clock.return_value += 61
        self.tick()
        self.assertTrue(self.edges(pool))
        self.assertEqual(self.edges(pool)[-1]['reason'], 'provider_reset')

    def restart(self):
        # Fresh client and no in-process consumer state; same SQLite and HAPI.
        previous = self.client
        self.client = hotfix.RecordingHapi()
        self.client.sessions = previous.sessions
        self.client.spawns = previous.spawns

    def assert_resume(self, sid, number=58):
        rows = self.inputs(number)
        self.assertEqual(len(rows), 2)
        original, resumed = rows
        self.assertEqual(original['state'], 'turn_ended')
        self.assertEqual(resumed['source'], 'control')
        self.assertEqual(resumed['owner_epoch'], original['owner_epoch'])
        self.assertEqual(resumed['slot_role'], original['slot_role'])
        self.assertIn('额度已恢复', resumed['text'])
        self.assertIn('Worker', resumed['text'])
        self.assertEqual(self.client.input_posts, [(hapi.session_path(sid)+'/messages', resumed['local_id'])])
        return resumed

    def test_claude_natural_reset_resumes_without_admission_or_pending_input(self):
        sid = self.interrupted()
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(self.edges('claude'), [])
        self.reset()
        resumed = self.assert_resume(sid)
        for _ in range(3):
            self.tick()
        self.assert_resume(sid)
        self.restart()
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(self.inputs()[1]['local_id'], resumed['local_id'])

    def test_secondary_uses_its_own_agy_recovery(self):
        sid = self.interrupted(role='secondary_owner', epoch=2)
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        with journal.transaction(self.path) as conn:
            journal.owner_control_event(conn, 'pool', 'quota_recovered', pool='claude', reason='operator')
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.clock.return_value += 61
        owner.sweep_quota_recovery(self.path, self.client)
        self.assertEqual(self.client.input_posts, [], 'an unrelated recovery edge cannot wake agy')
        self.tick()
        self.assertEqual(self.edges('agy')[-1]['reason'], 'provider_reset')
        self.assert_resume(sid)

    def test_weekly_limit_natural_reset(self):
        sid = self.interrupted(window='seven_day')
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.reset()
        self.assert_resume(sid)

    def test_weekly_warning_is_not_an_interrupted_turn(self):
        sid = self.interrupted(window='seven_day', warning=True)
        self.tick()
        with journal.connect(self.path) as conn:
            signals = conn.execute("SELECT utilization_pct,limited FROM claude_quota_signals "
                "WHERE source=? AND note='seven_day'", ('hapi:'+sid,)).fetchall()
            self.assertEqual([tuple(row) for row in signals], [(76, 0)])
        self.clock.return_value += 61
        self.recovery_edge()
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 1)
        self.assertEqual(json.loads(self.checks()[0]['payload_json'])['result'], 'not_interrupted')

    def test_idle_owner_checked_once_per_edge_across_ticks_and_restart(self):
        self.ready_slot(58, 1, self.NOW-60, self.NOW-59)
        sid = 'hapi-58-e1-owner'
        detail = hapi.session_path(sid)
        edge = self.recovery_edge()
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as reads:
            for _ in range(3):
                owner.sweep_quota_recovery(self.path, self.client)
                self.clock.return_value += 30
            self.assertEqual(reads.call_args_list, [mock.call(detail), mock.call(detail+'/messages')])
        check, = self.checks()
        self.assertEqual(check['event_id'], 'quota-resume-checked:' + hapi.digest(json.dumps(
            (self.ref(58), 'owner', 1, sid, edge['event_id']))))
        self.assertEqual(json.loads(check['payload_json'])['result'], 'not_interrupted')
        self.restart()
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as reads:
            owner.sweep_quota_recovery(self.path, self.client)
            reads.assert_not_called()
            self.recovery_edge()
            owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_args_list, [mock.call(detail), mock.call(detail+'/messages')])
        self.assertEqual(len(self.checks()), 2)
        self.assertEqual(self.client.input_posts, [])

    def test_overlapping_idle_checks_share_one_marker(self):
        self.ready_slot(58, 1, self.NOW-60, self.NOW-59)
        self.recovery_edge()
        detail = hapi.session_path('hapi-58-e1-owner')
        read = self.client.get
        entered, release = threading.Event(), threading.Event()

        def pause_read(endpoint):
            if endpoint == detail:
                entered.set()
                if not release.wait(5):
                    raise TimeoutError('test did not release HAPI read')
            return read(endpoint)

        with mock.patch.object(self.client, 'get', side_effect=pause_read) as reads:
            with ThreadPoolExecutor(max_workers=2) as threads:
                first = threads.submit(owner.sweep_quota_recovery, self.path, self.client)
                try:
                    self.assertTrue(entered.wait(5))
                    second = threads.submit(owner.sweep_quota_recovery, self.path, self.client)
                finally:
                    release.set()
                first.result(timeout=5)
                second.result(timeout=5)
            self.assertEqual(reads.call_args_list, [mock.call(detail), mock.call(detail+'/messages')])
        self.assertEqual(len(self.checks()), 1)

    def test_idle_check_is_scoped_to_the_current_hapi_session(self):
        self.ready_slot(58, 1, self.NOW-60, self.NOW-59)
        self.recovery_edge()
        owner.sweep_quota_recovery(self.path, self.client)
        old, new = 'hapi-58-e1-owner', 'reconnected-session'
        self.client.sessions[new] = self.client.sessions.pop(old)
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_slots SET current_hapi_session_id=?', (new,))
            conn.execute('UPDATE owner_instances SET hapi_session_id=?', (new,))
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as reads:
            owner.sweep_quota_recovery(self.path, self.client)
            owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_args_list, [mock.call(hapi.session_path(new)),
                                                   mock.call(hapi.session_path(new)+'/messages')])
        checks = self.checks()
        self.assertEqual([json.loads(row['payload_json'])['hapi_session_id'] for row in checks], [old, new])
        self.assertEqual(len({row['event_id'] for row in checks}), 2)

    def test_late_interruption_is_checked_until_a_new_recovery_edge(self):
        sid = self.interrupted()
        self.clock.return_value -= 10
        self.recovery_edge()
        self.clock.return_value += 11
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as reads:
            for _ in range(3):
                owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_count, 2)
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(json.loads(self.checks()[0]['payload_json'])['result'], 'after_recovery')
        self.clock.return_value += 61
        self.recovery_edge()
        self.clock.return_value += 1
        latest = self.recovery_edge()
        owner.sweep_quota_recovery(self.path, self.client)
        self.assert_resume(sid)
        self.assertEqual(len(self.checks()), 2)
        self.assertEqual(json.loads(self.checks()[-1]['payload_json'])['recovery_event_id'], latest['event_id'])

    def test_newer_delivered_input_supersedes_stale_interrupted_transcript(self):
        self.interrupted()
        self.clock.return_value += 1
        self.input_row(58, 900, 1, self.clock.return_value, state='invoked')
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_inputs SET invoked_at=? WHERE id=900', (self.clock.return_value,))
        self.clock.return_value += 61
        self.recovery_edge()
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as reads:
            for _ in range(3):
                owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_count, 2)
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(json.loads(self.checks()[0]['payload_json'])['result'], 'superseded_turn')

    def test_hapi_errors_retry_and_log_once_per_type_per_tick(self):
        for number, role in ((58, 'owner'), (59, 'owner'), (70, 'secondary_owner')):
            self.ready_slot(number, 1, self.NOW-60, self.NOW-59, role=role)
        self.recovery_edge()
        self.recovery_edge('agy')

        def fail(endpoint):
            if '-59-' in endpoint:
                raise ValueError('invalid session response')
            raise hapi.HapiError('unavailable')

        with mock.patch.object(self.client, 'get', side_effect=fail) as reads:
            for _ in range(2):
                with self.assertLogs('bridge.owner', level='WARNING') as logs:
                    owner.sweep_quota_recovery(self.path, self.client)
                self.assertCountEqual([record.getMessage() for record in logs.records],
                    ['quota recovery check failed: HapiError', 'quota recovery check failed: ValueError'])
            self.assertEqual(reads.call_count, 6)
        self.assertEqual(self.checks(), [])
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as reads:
            owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_count, 6)
            owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_count, 6)
        self.assertEqual(len(self.checks()), 3)

    def test_page_limit_retries_without_marking_or_waking(self):
        sid = self.interrupted()
        self.clock.return_value += 61
        self.recovery_edge()
        detail = hapi.session_path(sid)
        read = self.client.get
        transcript = self.client.sessions[sid]['messages']

        def paged_read(groups):
            endpoint = detail+'/messages'
            responses = {}
            for index, messages in enumerate(groups):
                last = messages[0]
                page = dict(hasMore=index+1 < len(groups), nextBeforeAt=last['createdAt'], nextBeforeSeq=last['seq'])
                responses[endpoint] = {'messages': messages, 'page': page}
                endpoint = (detail+'/messages?limit=200&beforeAt='+str(page['nextBeforeAt'])
                            +'&beforeSeq='+str(page['nextBeforeSeq']))
            return responses

        pages = paged_read([[row] for row in reversed(transcript)])
        with mock.patch.object(self.client, 'get', side_effect=lambda endpoint: pages[endpoint] if endpoint in pages
                               else read(endpoint)) as reads:
            for _ in range(2):
                with self.assertLogs('bridge.owner', level='WARNING'):
                    owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_args_list, [mock.call(detail),
                *(mock.call(endpoint) for endpoint in list(pages)[:3])]*2)
        self.assertEqual(self.checks(), [])
        self.assertEqual(self.client.input_posts, [])
        # A definitive result on the third page is allowed, but not a
        # fourth-page read just to identify the interrupted prompt.
        pages = paged_read([transcript[3:], transcript[1:3], transcript[:1]])
        with mock.patch.object(self.client, 'get', side_effect=lambda endpoint: pages[endpoint] if endpoint in pages
                               else read(endpoint)) as reads:
            owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_count, 4)
        self.assert_resume(sid)
        self.assertEqual(len(self.checks()), 1)

    def test_separate_tasks_do_not_share_a_recovery_input_identity(self):
        for number in (58, 70):
            self.interrupted(number)
        self.tick()
        self.reset()
        self.assertEqual(len(self.client.input_posts), 2)
        resumed = [self.inputs(number)[1] for number in (58, 70)]
        self.assertEqual(len({row['source_event_id'] for row in resumed}), 2)
        self.assertEqual({row['owner_epoch'] for row in resumed}, {1})
        self.restart()
        self.tick()
        self.assertEqual(self.client.input_posts, [])

    def test_other_recovery_reason_and_consecutive_recovery_edges_do_not_repeat_turn(self):
        sid = self.interrupted()
        self.tick()
        transcript = list(self.client.sessions[sid]['messages'])
        self.clock.return_value += 5
        quota.recover_quota(self.path, 'claude', {'request_id': 'manual-1', 'provenance': 'verified'})
        self.tick()
        self.assert_resume(sid)
        # Even if HAPI's message readback lags, the durable input prevents
        # another control POST for this same interrupted turn.
        self.client.sessions[sid]['messages'] = transcript
        self.restart()
        self.clock.return_value += 1
        quota.recover_quota(self.path, 'claude', {'request_id': 'manual-2', 'provenance': 'verified'})
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 2)

    def test_new_limit_requires_new_recovery_edge(self):
        sid = self.interrupted()
        self.tick()
        self.reset()
        self.assert_resume(sid)
        self.clock.return_value += 10
        self.limit(sid)
        self.tick()
        self.assertEqual(len(self.client.input_posts), 1)
        self.clock.return_value += 61
        owner.sweep_quota_recovery(self.path, self.client)
        self.assertEqual(len(self.client.input_posts), 1, 'the previous edge predates this interruption')
        self.tick()
        self.assertEqual(len(self.client.input_posts), 2)
        self.assertEqual(len({local_id for _, local_id in self.client.input_posts}), 2)

    def test_structured_429_on_agy_primary(self):
        sid = self.interrupted()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_instances SET runtime='agy'")
            conn.execute("UPDATE owner_modes SET owner_mode='single_neon'")
        session = self.client.sessions[sid]
        session['metadata']['flavor'] = 'agy'
        session['messages'] = session['messages'][:2]
        self.message(sid, {'type': 'error', 'code': 429, 'resetAt': self.NOW+60})
        self.message(sid, {'type': 'event', 'data': {'type': 'ready'}})
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.reset('agy')
        self.assert_resume(sid)

    def test_no_wake_until_both_claude_hard_limits_clear(self):
        sid = self.interrupted(window='seven_day')
        quota.record_signal(self.path, 'other-limit', limited=True, reset_at=self.NOW+120)
        self.tick()
        self.reset()
        self.assertEqual(self.client.input_posts, [])
        self.reset()
        self.assert_resume(sid)

    def test_concurrent_recovery_ticks_share_one_delivery_claim(self):
        sid = self.interrupted()
        self.tick()
        self.clock.return_value += 61
        quota.sync_claude_usage(self.path, self.client)
        entered, release = threading.Event(), threading.Event()

        def pause_post(_path, _body):
            entered.set()
            if not release.wait(5):
                raise TimeoutError('test did not release POST')

        self.client.before_message = pause_post
        with ThreadPoolExecutor(max_workers=2) as threads:
            first = threads.submit(owner.sweep_quota_recovery, self.path, self.client)
            try:
                self.assertTrue(entered.wait(5))
                threads.submit(owner.sweep_quota_recovery, self.path, self.client).result(timeout=5)
                threads.submit(owner.sweep_ready_inputs, self.path, self.client).result(timeout=5)
                self.assertEqual(len(self.client.input_posts), 1)
            finally:
                release.set()
            first.result(timeout=5)
        self.assert_resume(sid)

    def test_unknown_control_post_is_not_replayed_after_restart(self):
        sid = self.interrupted()
        self.tick()

        def lost_ack(_path, _body):
            raise hapi.HapiError('response lost', unknown=True)

        self.client.before_message = lost_ack
        self.reset()
        row = self.assert_resume(sid)
        self.assertEqual(row['state'], 'unknown')
        self.restart()
        for _ in range(3):
            self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(self.inputs()[1]['local_id'], row['local_id'])

    def test_terminal_task_not_resumed(self):
        self.interrupted()
        self.tick()
        task_lifecycle.observe(self.path, self.ref(58), 'closed')
        self.reset()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 1)

    def test_root_park_not_resumed(self):
        self.interrupted(role='secondary_owner', epoch=2)
        self.tick()
        journal.set_hold(self.path, self.ref(58), 'owner', True, 1, 'park')
        self.reset('agy')
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 1)

    def test_nonready_slots_not_resumed(self):
        self.interrupted()
        self.tick()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='unknown'")
        self.reset()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 1)

    def test_superseded_epoch_not_resumed(self):
        self.interrupted()
        self.tick()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_epochs SET owner_epoch=2 WHERE work_item_id='owner'")
        self.reset()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 1)

    def test_epoch_change_during_hapi_read_fences_control_creation(self):
        sid = self.interrupted()
        self.tick()
        self.clock.return_value += 61
        quota.sync_claude_usage(self.path, self.client)
        read = self.client.get

        def supersede(endpoint):
            result = read(endpoint)
            if endpoint == hapi.session_path(sid)+'/messages':
                with journal.transaction(self.path) as conn:
                    conn.execute("UPDATE owner_epochs SET owner_epoch=2 WHERE work_item_id='owner'")
            return result

        with mock.patch.object(self.client, 'get', side_effect=supersede):
            owner.sweep_quota_recovery(self.path, self.client)
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 1)

    def test_thinking_owner_not_resumed(self):
        sid = self.interrupted()
        self.tick()
        self.client.sessions[sid]['thinking'] = True
        self.reset()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 1)
        self.assertEqual(self.checks(), [])
        detail = hapi.session_path(sid)
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as reads:
            # A missing/unknown thinking value is not evidence of idleness.
            self.client.sessions[sid]['thinking'] = None
            owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_args_list, [mock.call(detail)])
            self.assertEqual(self.checks(), [])
            self.client.sessions[sid]['thinking'] = False
            owner.sweep_quota_recovery(self.path, self.client)
            self.assertEqual(reads.call_args_list, [mock.call(detail), mock.call(detail), mock.call(detail+'/messages')])
        self.assert_resume(sid)

    def test_normal_last_turn_not_resumed(self):
        sid = self.interrupted()
        self.tick()
        self.clock.return_value += 10
        self.message(sid, {'type': 'text', 'text': 'another input'}, user=True)
        self.message(sid, {'type': 'output', 'data': {'type': 'assistant',
                     'message': {'content': [{'type': 'text', 'text': '正常完成'}]}}})
        self.message(sid, {'type': 'event', 'data': {'type': 'ready'}})
        self.reset()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 1)

    def test_successful_reply_after_limit_in_same_turn_not_resumed(self):
        sid = self.interrupted()
        self.tick()
        self.clock.return_value += 10
        self.message(sid, {'type': 'output', 'data': {'type': 'assistant',
                     'message': {'content': [{'type': 'text', 'text': '重试后正常完成'}]}}})
        self.message(sid, {'type': 'event', 'data': {'type': 'ready'}})
        self.reset()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(len(self.inputs()), 1)

    def hold_input(self):
        return owner.deliver(self.path, {'task_ref': self.ref(58), 'ticket_id': 'new-ticket',
            'assignment_id': 'new-assignment', 'inputs': [delivered_input('during-limit', event='during-limit')]},
            self.client)['receipts'][0]

    def test_held_input_recovers_automatically_with_original_local_id(self):
        sid = self.interrupted()
        self.tick()
        self.clock.return_value += 1
        held = self.hold_input()
        self.assertEqual(held['state'], 'held')
        self.assertEqual(self.client.input_posts, [])
        self.clock.return_value += 61
        with journal.transaction(self.path) as conn:
            journal.owner_control_event(conn, 'pool', 'quota_recovered', pool='agy', reason='operator')
        owner.sweep_ready_inputs(self.path, self.client)
        self.assertEqual(self.client.input_posts, [])
        self.tick()
        self.assertEqual(self.client.input_posts, [(hapi.session_path(sid)+'/messages', held['local_id'])])
        self.assertEqual(len(self.inputs()), 2, 'the real input replaces the synthetic wake')
        for _ in range(3):
            self.tick()
        self.restart()
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(self.inputs()[1]['state'], 'invoked')
        self.assertEqual(self.inputs()[1]['local_id'], held['local_id'])
        self.assertEqual(self.client.spawns, [])

    def test_same_tick_prefers_held_input_even_with_uncertain_post_and_stale_transcript(self):
        sid = self.interrupted()
        self.tick()
        self.clock.return_value += 1
        held = self.hold_input()
        self.assertEqual(held['state'], 'held')
        transcript = list(self.client.sessions[sid]['messages'])

        def lost_ack(_path, _body):
            raise hapi.HapiError('response lost', unknown=True)

        self.client.before_message = lost_ack
        # This one maintenance tick creates the recovery edge, attempts the
        # real held input, and sees its uncertain claim before deciding to wake.
        self.reset()
        self.assertEqual(self.client.sessions[sid]['messages'], transcript)
        self.assertEqual(self.client.input_posts, [(hapi.session_path(sid)+'/messages', held['local_id'])])
        original, recovered = self.inputs()
        self.assertEqual((original['state'], recovered['state']), ('turn_ended', 'unknown'))
        self.assertEqual(recovered['local_id'], held['local_id'])
        self.assertEqual(self.checks(), [])
        self.tick()
        self.assertEqual(self.client.input_posts, [(hapi.session_path(sid)+'/messages', held['local_id'])])
        self.assertEqual(len(self.inputs()), 2)

    def test_pending_worker_result_uses_existing_delivery_path_not_synthetic_wake(self):
        sid = self.interrupted()
        self.tick()
        with journal.transaction(self.path) as conn:
            conn.execute("""INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,
                attempt_no,state,request_fingerprint,machine_id,created_at,updated_at,kind,
                caller_owner_epoch,caller_hapi_session_id)
                VALUES ('worker-result','worker-slot',?,'worker',1,'running','fp','fixture',?,?,'worker',1,?)""",
                (self.ref(58), self.NOW, self.NOW, sid))
        journal.finish_operation(self.path, 'worker-result', 'result_received', 'done')
        held = owner.flush_worker(self.path, 'worker-result', self.client)
        self.assertEqual(held['status'], 'held')
        self.reset()
        self.assertEqual(self.client.input_posts, [])
        first = owner.flush_worker(self.path, 'worker-result', self.client)
        second = owner.flush_worker(self.path, 'worker-result', self.client)
        self.assertEqual((first['local_id'], second['local_id']), (held['local_id'], held['local_id']))
        self.assertEqual(second['status'], 'invoked')
        self.tick()
        self.assertEqual(len(self.inputs()), 1)
        self.assertEqual(self.client.input_posts, [(hapi.session_path(sid)+'/messages', held['local_id'])])
        self.assertEqual(self.client.spawns, [])

    def test_held_ingest_recovers_automatically_with_original_local_id(self):
        sid = self.interrupted()
        self.tick()
        self.clock.return_value += 1
        held = owner.ingest(self.path, self.ref(58), 'github', 'held-event', 'new input', self.client)['receipt']
        self.assertEqual(held['state'], 'held')
        self.reset()
        self.assertEqual(self.client.input_posts, [(hapi.session_path(sid)+'/messages', held['local_id'])])
        self.assertEqual(len(self.inputs()), 2)

    def test_explicit_reconcile_already_recovers_held_input(self):
        sid = self.interrupted()
        self.tick()
        self.clock.return_value += 1
        held = self.hold_input()
        self.clock.return_value += 61
        quota.sync_claude_usage(self.path, self.client)
        for _ in range(3):
            owner.reconcile_inputs(self.path, self.ref(58), self.client)
        self.assertEqual(self.client.input_posts, [(hapi.session_path(sid)+'/messages', held['local_id'])])

    def test_root_held_input_does_not_gain_quota_recovery_authorization(self):
        self.interrupted()
        self.tick()
        journal.set_hold(self.path, self.ref(58), 'owner', True, 1, 'park')
        held = self.hold_input()
        self.assertEqual(held['state'], 'held')
        self.reset()
        journal.set_hold(self.path, self.ref(58), 'owner', False, 2, 'release')
        self.tick()
        self.assertEqual(self.client.input_posts, [])
        self.assertEqual(self.inputs()[1]['state'], 'held')

    def test_quota_held_input_waits_past_park_and_continue_if_quota_still_blocked(self):
        sid = self.interrupted()
        self.tick()
        self.clock.return_value += 1
        held = self.hold_input()
        journal.set_hold(self.path, self.ref(58), 'owner', True, 1, 'park')
        self.tick()
        journal.set_hold(self.path, self.ref(58), 'owner', False, 2, 'continue')
        owner.resume(self.path, self.ref(58), self.client)
        self.assertEqual(self.client.input_posts, [])
        self.reset()
        self.assertEqual(self.client.input_posts, [(hapi.session_path(sid)+'/messages', held['local_id'])])
