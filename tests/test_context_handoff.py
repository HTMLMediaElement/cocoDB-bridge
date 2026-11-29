"""Opus context handoff against temporary journals and a fake paginated hub."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest import mock

from bridge import bridge_daemon, context_handoff as context, gate, hapi, journal, message, owner, review, sweep, task_lifecycle

TASK = 'org/repo#42'
MODEL = 'claude-opus-4-6'


def assistant(sid, seq, context_tokens=300001, model=MODEL, **usage):
    return {'id': f'{sid}:{seq}', 'sessionId': sid, 'seq': seq, 'createdAt': time.time(),
            'content': {'role': 'agent', 'content': {'type': 'output', 'data': {
                'type': 'assistant', 'message': {'id': f'msg-{sid}-{seq}', 'role': 'assistant', 'model': model,
                    'usage': {'input_tokens': context_tokens, **usage},
                    'content': [{'type': 'text', 'text': '最近结果：工作尚未完成'}]}}}}}


class Hub:
    base = 'http://fake-hapi'
    jwt = 'fake-token'

    def __init__(self):
        self.sessions, self.rows, self.events = {}, {}, []
        self.spawns = 0
        self.summary_timeout = False
        self.spawn_unknown = False
        self.archive_unknown = False
        self.page_size = 200

    def safe(self, value):
        return value if isinstance(value, str) else json.dumps(value)

    def get(self, endpoint, timeout=None):
        if endpoint == '/api/sessions':
            return {'sessions': list(self.sessions.values())}
        parts = endpoint.split('/')
        sid = parts[3]
        if len(parts) > 4 and parts[4].startswith('messages'):
            rows = self.rows[sid]
            if 'beforeSeq=' in endpoint:
                before = int(endpoint.rsplit('beforeSeq=', 1)[1])
                rows = [row for row in rows if row['seq'] < before]
            page = rows[-self.page_size:]
            return {'messages': page, 'page': {'hasMore': len(rows) > len(page),
                'nextBeforeAt': int(page[0]['createdAt'] * 1000) if page else 0,
                'nextBeforeSeq': page[0]['seq'] if page else 0}}
        if timeout is not None and self.summary_timeout:
            raise TimeoutError('summary timed out')
        return {'session': dict(self.sessions[sid])}

    def post_with_raw(self, endpoint, body, allowed=()):
        self.spawns += 1
        self.events.append(('spawn', self.spawns))
        if self.spawn_unknown:
            raise hapi.HapiError('timeout', unknown=True)
        sid = f'session-{self.spawns}'
        self.sessions[sid] = {'id': sid, 'active': True, 'thinking': False, 'backgroundTaskCount': 0,
            'updatedAt': 1, 'metadata': {'flavor': 'claude', 'path': body['directory'], 'claudeSessionId': 'native-'+sid,
                'hostPid': 123, 'hostStartMarker': '1', 'startedBy': 'runner', 'machineId': 'machine-1'}}
        self.rows[sid] = []
        return {'type': 'success', 'sessionId': sid}, '{}'

    def patch(self, endpoint, body):
        pass

    def post(self, endpoint, body, timeout=None):
        sid = endpoint.split('/')[3]
        if endpoint.endswith('/messages/queued-state'):
            return {'invokedLocalMessages': [{'localId': local} for local in body['localIds']]}
        if endpoint.endswith('/archive'):
            self.events.append(('archive', sid))
            self.sessions[sid].update(active=False, lifecycleState='archived')
            if self.archive_unknown:
                self.archive_unknown = False
                raise hapi.HapiError('lost archive acknowledgement', unknown=True)
            return {'ok': True}
        assert endpoint.endswith('/messages'), endpoint
        self.events.append(('prompt', sid, body['localId']))
        self.rows[sid].append({'seq': len(self.rows[sid])+1, 'createdAt': time.time(), 'id': f'user-{sid}-{len(self.rows[sid])}',
            'sessionId': sid, 'localId': body['localId'], 'content': {'role': 'user', 'content': {'type': 'text', 'text': body['text']}}})
        return {'ok': True}

    def over(self, sid, tokens=300001, **kwargs):
        self.rows[sid].append(assistant(sid, len(self.rows[sid])+1, tokens, **kwargs))
        self.sessions[sid]['updatedAt'] += 1


class ContextTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / 'journal.sqlite'
        self.repo = self.root / 'repo'
        self.repo.mkdir()
        subprocess.run(['git', 'init', '-b', 'branch', str(self.repo)], check=True, capture_output=True)
        (self.repo/'file').write_text('base\n')
        for args in (('add', '.'), ('-c', 'user.name=fixture', '-c', 'user.email=fixture@example.com', 'commit', '-m', 'base')):
            subprocess.run(['git', '-C', str(self.repo), *args], check=True, capture_output=True)
        (self.repo/'file').write_text('dirty\n')
        self.key = self.root/'key'
        self.key.write_bytes(b'x'*32)
        env = mock.patch.dict(os.environ, {'COCODB_HMAC_KEY_FILE': str(self.key), 'COCODB_HAPI_DISPATCH': '1',
            'COCODB_JOURNAL': str(self.path), 'COCODB_OPUS_CONTEXT_LIMIT': '300000', 'COCODB_OPUS_CONTEXT_MAX_CONSECUTIVE': '2'})
        env.start(); self.addCleanup(env.stop)
        with journal.transaction(self.path):
            pass
        self.hub = Hub()
        p = mock.patch.object(task_lifecycle, 'gate', return_value=None)
        p.start(); self.addCleanup(p.stop)
        p = mock.patch.object(owner, '_stop_session')
        p.start(); self.stop = p; self.addCleanup(p.stop)
        self.comments = []
        def send(repo, issue, body, runner=None):
            self.comments.append((repo, issue, body))
            return str(len(self.comments))
        p = mock.patch.object(message, 'gh_send', side_effect=send)
        p.start(); self.addCleanup(p.stop)

    def worker(self, model='opus', caller=None, notice=True, parent_operation_id=None):
        return hapi.dispatch(self.path, TASK, 'issue:43', 'machine-1', 'claude', model,
            'bypassPermissions', str(self.repo), None, 'revision', 'code', self.hub,
            prompt_text='原始指令：完成子 Issue', caller=caller, result_notice=notice,
            parent_operation_id=parent_operation_id)

    def record(self, ident):
        return context._load(self.path, ident)

    def run_sweep(self):
        return context.sweep(self.path, self.hub)

    def age_handoff(self, operation_id):
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE context_handoffs SET updated_at=0 WHERE operation_id=?', (operation_id,))

    def interrupt_before_spawn(self, interrupt):
        confirm = context._confirm_spawn
        def between_checks(path, operation_id):
            op = journal.operation(path, operation_id)
            self.assertEqual(op['state'], 'intent')
            self.assertIsNone(op['hapi_session_id'])
            interrupt(op)
            return confirm(path, operation_id)
        return mock.patch.object(context, '_confirm_spawn', side_effect=between_checks)

    def test_usage_and_threshold_boundary_non_opus(self):
        row = assistant('sid', 1, 299990, cache_creation_input_tokens=5, cache_read_input_tokens=5,
                        output_tokens=1000000)
        self.assertEqual(context.reading(row)['context_tokens'], 300000)
        self.assertIsNone(context.reading(assistant('sid', 2, model='claude-sonnet-4-6')))
        self.assertIsNone(context.reading(assistant('sid', 2, cache_read_input_tokens=-1)))
        row['content']['content']['data']['type'] = 'result'
        self.assertIsNone(context.reading(row))
        op = self.worker()
        sid = op['hapi_session_id']
        self.hub.over(sid, 299990, cache_creation_input_tokens=5, cache_read_input_tokens=5, output_tokens=1000000)
        self.run_sweep()
        self.hub.over(sid, 400000, model='claude-sonnet-4-6')
        self.run_sweep()
        self.assertIsNone(self.record(op['operation_id']))
        self.assertEqual(self.hub.spawns, 1)
        self.hub.over(sid, 300001)
        self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'finished')

    def test_non_opus_session_and_other_flavor_not_rotated(self):
        op = self.worker('sonnet')
        self.hub.over(op['hapi_session_id'])
        self.run_sweep()
        self.assertIsNone(self.record(op['operation_id']))
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET resolved_model='opus' WHERE operation_id=?", (op['operation_id'],))
        self.hub.sessions[op['hapi_session_id']]['metadata']['flavor'] = 'dsh'
        self.run_sweep()
        self.assertIsNone(self.record(op['operation_id']))
        self.assertEqual(self.hub.spawns, 1)

    def test_legacy_hub_without_flavor_uses_known_claude_native_id(self):
        op = self.worker()
        sid = op['hapi_session_id']
        metadata = self.hub.sessions[sid]['metadata']
        metadata.pop('flavor')
        native = metadata.pop('claudeSessionId')
        self.hub.over(sid)
        self.run_sweep()
        self.assertIsNone(self.record(op['operation_id']))
        metadata['claudeSessionId'] = native
        self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'finished')

    def test_worker_retry_idempotent_signed_receipt_worktree_and_summary_timeout(self):
        op = self.worker()
        sid = op['hapi_session_id']
        self.hub.summary_timeout = True
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO held_inputs (session_id,task_ref,work_item_id,received_at,hook_event,prompt_sha256,prompt_text,control_seq)
                VALUES (?,?,?,?,?,?,?,?)''', ('native-'+sid, TASK, op['work_item_id'], time.time(), 'UserPromptSubmit', hapi.digest('待办消息'), '待办消息', 1))
        self.hub.over(sid)
        with self.assertLogs(context.LOG, level='WARNING') as logs:
            self.run_sweep()
        self.assertTrue(any('summary_read' in line and op['operation_id'] in line and 'TimeoutError' in line
                            for line in logs.output))
        old = journal.operation(self.path, op['operation_id'])
        record = self.record(op['operation_id'])
        self.assertEqual(record['status'], 'finished')
        packet = json.loads(record['handoff_json'])
        self.assertEqual(packet['original_instruction'], '原始指令：完成子 Issue')
        self.assertEqual(packet['summary_source'], 'code')
        self.assertIn('工作尚未完成', packet['latest_result'])
        self.assertEqual(packet['worktree']['branch'], 'branch')
        self.assertTrue(packet['worktree']['dirty'])
        self.assertEqual(len(packet['worktree']['head']), 40)
        self.assertIn('待办消息', packet['held_messages'])
        new = journal.operation(self.path, record['successor_operation_id'])
        self.assertEqual((old['state'], new['parent_operation_id'], new['attempt_no'], new['work_item_id']),
            ('cancelled', old['operation_id'], 2, old['work_item_id']))
        payload = self.hub.rows[new['hapi_session_id']][0]['content']['content']['text']
        self.assertIn(new['operation_id'], payload.split('COCODB_WORKER_RESULT ')[-1])
        self.assertEqual(payload.count('COCODB_WORKER_RESULT '), 1)
        self.assertLess(self.hub.events.index(('prompt', new['hapi_session_id'], new['local_id'])),
                        self.hub.events.index(('archive', sid)))
        self.assertEqual(self.comments[0][:2], ('org/repo', 43))
        self.assertTrue(message.verify(self.comments[0][2])['valid'])
        self.run_sweep(); self.run_sweep()
        self.assertEqual(self.hub.spawns, 2)
        self.assertEqual(len(self.comments), 1)
        with journal.connect(self.path) as conn:
            self.assertTrue(journal.context_fenced(conn, 'native-'+sid))
            self.assertFalse(journal.context_fenced(conn, 'native-'+new['hapi_session_id']))
            self.assertIsNotNone(conn.execute('SELECT delivered_at FROM held_inputs').fetchone()[0])

    def result_marker(self, op):
        sid = op['hapi_session_id']
        self.hub.over(sid)
        self.hub.rows[sid][-1]['content']['content']['data']['message']['content'] = [dict(type='text',
            text=hapi.WORKER_RESULT_MARKER + json.dumps(dict(operation_id=op['operation_id'],
                outcome='result_received', summary='已完成', evidence_refs=[])))]

    def test_unified_collector_accepts_strict_and_legacy_results_before_handoff(self):
        parent = None
        for notice in (True, False):
            with self.subTest(notice=notice):
                op = self.worker(notice=notice, parent_operation_id=parent)
                sid = op['hapi_session_id']
                if notice:
                    self.result_marker(op)
                else:
                    self.hub.over(sid)
                    self.hub.rows[sid].append({'seq': len(self.hub.rows[sid])+1, 'sessionId': sid,
                        'content': {'role': 'agent', 'content': {'type': 'result', 'result': '已完成'}}})
                    self.hub.sessions[sid]['active'] = False
                self.run_sweep()
                self.assertEqual(journal.operation(self.path, op['operation_id'])['state'], 'completed')
                self.assertIsNone(self.record(op['operation_id']))
                parent = op['operation_id']
        self.assertEqual(self.hub.spawns, 2)
        self.assertFalse(any(event[0] == 'archive' for event in self.hub.events))

    def test_result_arriving_after_registration_wins_before_fencing(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        with mock.patch.object(context, '_reserve', return_value=None):
            self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'registered')
        self.result_marker(op)
        self.run_sweep()
        self.assertEqual(journal.operation(self.path, op['operation_id'])['state'], 'completed')
        self.assertEqual(self.record(op['operation_id'])['status'], 'abandoned')
        self.assertEqual(self.hub.spawns, 1)
        with journal.connect(self.path) as conn:
            self.assertFalse(journal.context_fenced(conn, op['hapi_session_id']))

    def test_hourly_sweep_does_not_report_handoff_as_worker_completion(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        with mock.patch.object(owner, 'sweep_wake') as wake:
            records = sweep.run(self.path, client=self.hub, operations=[op], plans={})
        self.assertEqual([row['rule'] for row in records], ['context-handoff'])
        self.assertEqual(records[0]['status'], 'finished')
        wake.assert_not_called()
        self.assertEqual(len(self.comments), 1)

    def test_legacy_worker_exact_prompt_and_existing_lease(self):
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO worktree_leases (lease_id,repo_id,repo,worktree_path,branch,task_ref,
                work_item_id,actor_kind,owner_epoch,status,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                ('lease','repo-id',str(self.repo),str(self.repo),'branch',TASK,'issue:43','owner',0,'active',time.time(),time.time()))
        op = self.worker()
        self.assertEqual(op['lease_id'], 'lease')
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM context_worker_requests WHERE operation_id=?', (op['operation_id'],))
        self.hub.over(op['hapi_session_id'])
        self.run_sweep()
        record = self.record(op['operation_id'])
        self.assertEqual(record['status'], 'finished')
        self.assertEqual(json.loads(record['handoff_json'])['original_instruction'], '原始指令：完成子 Issue')
        with journal.connect(self.path) as conn:
            lease = conn.execute('SELECT * FROM worktree_leases WHERE lease_id=\'lease\'').fetchone()
        self.assertEqual(lease['operation_id'], record['successor_operation_id'])
        self.assertEqual(lease['status'], 'active')

    def test_moved_lease_is_not_reassigned_to_context_successor(self):
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO worktree_leases (lease_id,repo_id,repo,worktree_path,branch,task_ref,
                work_item_id,actor_kind,owner_epoch,status,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                ('lease','repo-id',str(self.repo),str(self.repo),'branch',TASK,'issue:43','owner',0,'active',time.time(),time.time()))
        op = self.worker()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE worktree_leases SET operation_id='other-op' WHERE lease_id='lease'")
        self.hub.over(op['hapi_session_id'])
        self.run_sweep()
        record = self.record(op['operation_id'])
        self.assertEqual((record['status'], record['reason'], record['successor_operation_id']),
                         ('needs-human', 'context_lease_mismatch', None))
        self.assertIn('context_lease_mismatch', self.comments[0][2])
        self.assertEqual(self.hub.spawns, 1)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT operation_id FROM worktree_leases WHERE lease_id='lease'").fetchone()[0],
                             'other-op')

    def test_missing_original_does_not_invent_a_remit(self):
        op = self.worker()
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM context_worker_requests WHERE operation_id=?', (op['operation_id'],))
        self.hub.rows[op['hapi_session_id']].clear()
        self.hub.over(op['hapi_session_id'])
        self.run_sweep()
        record = self.record(op['operation_id'])
        self.assertEqual((record['status'], record['reason']), ('needs-human','handoff_package_unavailable'))
        self.assertEqual(self.hub.spawns,1)

    def test_legacy_worker_missing_original_result_notice_is_rejected(self):
        op = self.worker()
        sid = op['hapi_session_id']
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM context_worker_requests WHERE operation_id=?', (op['operation_id'],))
            self.assertTrue(hapi.result_notice_record(conn, op['operation_id']))
        self.hub.rows[sid][0]['content']['content']['text'] = '原始指令：完成子 Issue'
        with journal.connect(self.path) as conn:
            with self.assertRaisesRegex(ValueError, 'original_worker_result_notice_unavailable'):
                context._worker_request(conn, op, self.hub.sessions[sid], self.hub.rows[sid])
        self.hub.over(sid)
        self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'needs-human')
        self.assertEqual(self.hub.spawns, 1)

    def test_inactive_predecessor_and_hold_gate(self):
        op = self.worker()
        sid = op['hapi_session_id']
        self.hub.over(sid)
        self.hub.sessions[sid].update(active=False,lifecycleState='stopped')
        journal.set_hold(self.path,TASK,op['work_item_id'],True,1,'park')
        self.run_sweep()
        self.assertIsNone(self.record(op['operation_id']))
        journal.set_hold(self.path,TASK,op['work_item_id'],False,2,'continue')
        self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'finished')
        with mock.patch('bridge.journal_guard.verify'):
            blocked = gate.decide({'hook_event_name':'PreToolUse','session_id':'native-'+sid,'tool_name':'Bash'})
            self.assertEqual(blocked['hookSpecificOutput']['permissionDecision'],'deny')

    def test_context_gate_fences_retiring_identity_even_with_current_binding(self):
        op = self.worker()
        sid, native = op['hapi_session_id'], 'native-'+op['hapi_session_id']
        journal.bind(self.path, native, TASK, op['work_item_id'], 'managed', op['owner_epoch'])
        self.hub.over(sid)
        with mock.patch.object(context, '_advance'):
            self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'registered')
        payload = {'hook_event_name':'PreToolUse', 'session_id':native, 'tool_name':'Read'}
        with mock.patch('bridge.journal_guard.verify'):
            self.assertIsNone(gate.decide(payload))
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE context_handoffs SET status='retiring' WHERE operation_id=?", (op['operation_id'],))
            for session_id in (sid, native):
                with journal.connect(self.path) as conn:
                    binding, hold = journal.binding_and_hold(conn, session_id)
                    self.assertFalse(journal.is_stale(conn, binding))
                    self.assertIsNone(hold)
                blocked = gate.decide(dict(payload, session_id=session_id))['hookSpecificOutput']
                self.assertEqual(blocked['permissionDecision'], 'deny')
                self.assertIn('Opus 上下文换代', blocked['permissionDecisionReason'])
                prompt = gate.decide({'hook_event_name':'UserPromptSubmit', 'session_id':session_id})
                self.assertEqual(prompt['decision'], 'block')
                self.assertIn('Opus 上下文换代', prompt['reason'])
            self.assertIsNone(gate.decide(dict(payload, session_id='unrelated')))

    def test_worker_unstarted_failure_releases_reservation_for_manual_retry(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        with mock.patch.object(hapi, 'launch_operation', side_effect=OSError('pre-spawn failure')), \
                self.assertLogs(context.LOG, level='WARNING') as logs:
            self.run_sweep()
        record = self.record(op['operation_id'])
        self.assertEqual((record['status'], record['reason']), ('needs-human', 'successor_unconfirmed'))
        successor = journal.operation(self.path, record['successor_operation_id'])
        self.assertEqual((successor['state'], successor['last_error'], successor['hapi_session_id']),
                         ('cancelled', 'context_successor_abandoned', None))
        self.assertIsNotNone(successor['finished_at'])
        self.assertTrue(any('successor_launch' in line and successor['operation_id'] in line for line in logs.output))
        self.assertEqual(self.hub.spawns, 1)
        retry = self.worker(parent_operation_id=successor['operation_id'])
        self.assertEqual((retry['state'], retry['parent_operation_id'], retry['attempt_no']),
                         ('running', successor['operation_id'], 3))
        self.run_sweep()
        self.assertEqual(self.hub.spawns, 2)
        self.assertEqual(len(self.comments), 1)

    def test_worker_park_between_spawn_checks_defers_post(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        with self.interrupt_before_spawn(lambda op: journal.set_hold(self.path, TASK, op['work_item_id'], True, 1, 'park')) as check:
            self.run_sweep()
        check.assert_called_once()
        record = self.record(op['operation_id'])
        successor = journal.operation(self.path, record['successor_operation_id'])
        self.assertEqual((record['status'], successor['state']), ('provisioning', 'intent'))
        self.assertEqual(self.hub.spawns, 1)
        self.run_sweep()
        self.assertEqual(self.hub.spawns, 1)
        journal.set_hold(self.path, TASK, op['work_item_id'], False, 2, 'continue')
        self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'finished')
        self.assertEqual(self.hub.spawns, 2)

    def test_child_close_between_spawn_checks_prevents_post(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        with self.interrupt_before_spawn(lambda _: task_lifecycle.observe(self.path, 'org/repo#43', 'closed')) as check:
            self.run_sweep()
        check.assert_called_once()
        self.assertEqual(self.hub.spawns, 1)
        self.run_sweep()
        self.assertEqual(self.hub.spawns, 1)

    def test_read_failure_is_logged_once_with_operation_identity(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        with mock.patch.object(self.hub, 'get', side_effect=OSError('private response')), \
                mock.patch.object(context.time, 'monotonic', return_value=1000), \
                self.assertLogs(context.LOG, level='WARNING') as logs:
            self.run_sweep()
            self.run_sweep()
        self.assertEqual(len(logs.output), 1)
        self.assertIn(op['operation_id'], logs.output[0])
        self.assertIn('discover_read', logs.output[0])
        self.assertIn('OSError', logs.output[0])
        self.assertNotIn('private response', logs.output[0])
        self.assertIsNone(self.record(op['operation_id']))
        self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'finished')

    def test_consecutive_successors_stop_at_two(self):
        op = self.worker()
        for count in range(3):
            self.hub.over(op['hapi_session_id'])
            self.run_sweep()
            record = self.record(op['operation_id'])
            self.assertEqual(record['consecutive'], count)
            if count < 2:
                self.assertEqual(record['status'], 'finished')
                op = journal.operation(self.path, record['successor_operation_id'])
        self.assertEqual(record['status'], 'needs-human')
        self.assertIsNone(record['successor_operation_id'])
        self.assertIn('needs-human', self.comments[-1][2])
        self.run_sweep(); self.run_sweep()
        self.assertEqual(self.hub.spawns, 3)
        self.assertEqual(len(self.comments), 3)

    def test_unknown_spawn_and_archive_are_not_replayed(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        self.hub.spawn_unknown = True
        self.run_sweep(); self.run_sweep()
        record = self.record(op['operation_id'])
        self.assertEqual(record['status'], 'provisioning')
        self.assertEqual(self.hub.spawns, 2)
        self.assertFalse(any(event[0]=='archive' for event in self.hub.events))
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE context_handoffs SET updated_at=0')
        self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'needs-human')
        # A lost acknowledgement is not proof that the remote spawn never
        # happened, so only definitely unsent intents are abandoned.
        self.assertEqual(journal.operation(self.path, record['successor_operation_id'])['state'], 'spawn_unknown')

    def test_resume_known_spawn_without_duplicate_session(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        with mock.patch.object(hapi, '_send', side_effect=RuntimeError('simulated crash before send')):
            self.run_sweep()
        record = self.record(op['operation_id'])
        successor = journal.operation(self.path,record['successor_operation_id'])
        self.assertEqual(successor['state'],'spawning')
        self.assertIsNotNone(successor['hapi_session_id'])
        self.run_sweep(); self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'],'finished')
        self.assertEqual(self.hub.spawns,2)
        self.assertEqual(sum(e[:2]==('prompt',successor['hapi_session_id']) for e in self.hub.events),1)

    def test_resume_known_spawn_rejects_conflicting_session_binding(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        with mock.patch.object(hapi, '_send', side_effect=RuntimeError('simulated crash before send')):
            self.run_sweep()
        record = self.record(op['operation_id'])
        successor = journal.operation(self.path, record['successor_operation_id'])
        sid = successor['hapi_session_id']
        journal.bind(self.path, sid, 'org/other#1', 'issue:2', 'managed')
        with self.assertRaisesRegex(ValueError, 'context_session_conflict'):
            context._resume_known_spawn(self.path, record, successor, self.hub)
        self.age_handoff(op['operation_id'])
        self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'needs-human')
        self.assertEqual(self.hub.spawns, 2)
        self.assertFalse(any(e[:2] == ('prompt', sid) for e in self.hub.events))

    def test_archive_lost_ack_readback_no_second_spawn_or_archive(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        self.hub.archive_unknown = True
        self.run_sweep(); self.run_sweep(); self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['status'], 'finished')
        self.assertEqual(self.hub.spawns, 2)
        self.assertEqual(sum(event[0]=='archive' for event in self.hub.events), 1)
        self.assertEqual(len(self.comments), 1)

    def test_retirement_timeout_never_posts_archive_again_even_with_pending_receipt(self):
        op = self.worker()
        sid = op['hapi_session_id']
        self.hub.over(sid)
        post = self.hub.post
        def unavailable(endpoint, body, timeout=None):
            if endpoint.endswith('/archive'):
                self.hub.events.append(('archive', sid))
                raise OSError('archive unavailable')
            return post(endpoint, body, timeout)
        with mock.patch.object(self.hub, 'post', side_effect=unavailable), \
                mock.patch('bridge.issue_tree.api', return_value=[]):
            self.run_sweep()
            self.assertEqual(self.record(op['operation_id'])['status'], 'retiring')
            self.age_handoff(op['operation_id'])
            with mock.patch.object(message, 'gh_send', side_effect=OSError('receipt unavailable')):
                self.run_sweep(); self.run_sweep(); self.run_sweep()
                record = self.record(op['operation_id'])
                self.assertEqual((record['status'], record['reason'], record['receipt_comment_id']),
                                 ('needs-human', 'retirement_unconfirmed', None))
            self.run_sweep()
        self.assertIsNotNone(self.record(op['operation_id'])['receipt_comment_id'])
        self.assertEqual(self.hub.events.count(('archive', sid)), 1)
        self.assertEqual(self.hub.spawns, 2)
        self.assertIn('retirement_unconfirmed', self.comments[0][2])

    def test_signed_receipt_reconciles_lost_ack(self):
        op = self.worker()
        self.hub.over(op['hapi_session_id'])
        sent = []
        def lost(repo, issue, body, runner=None):
            sent.append({'id':99,'body':body})
            raise OSError('ack lost')
        with mock.patch.object(message,'gh_send',side_effect=lost) as send, \
                mock.patch('bridge.issue_tree.api',side_effect=lambda *args, **kwargs: sent):
            self.run_sweep()
            self.assertEqual(self.record(op['operation_id'])['status'],'replaced')
            self.run_sweep(); self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['receipt_comment_id'],'99')
        self.assertEqual(self.record(op['operation_id'])['status'],'finished')
        self.assertTrue(message.verify(sent[0]['body'])['valid'])
        send.assert_called_once()
        self.assertEqual(self.hub.spawns,2)

    def test_configurable_threshold_and_replacement_cap(self):
        op = self.worker()
        with mock.patch.dict(os.environ, {'COCODB_OPUS_CONTEXT_LIMIT':'10','COCODB_OPUS_CONTEXT_MAX_CONSECUTIVE':'1'}):
            self.hub.over(op['hapi_session_id'],11)
            self.run_sweep()
            record = self.record(op['operation_id'])
            self.assertEqual(record['threshold'],10)
            successor = journal.operation(self.path,record['successor_operation_id'])
            self.hub.over(successor['hapi_session_id'],11)
            self.run_sweep()
            self.assertEqual(self.record(successor['operation_id'])['status'],'needs-human')
        self.assertEqual(self.hub.spawns,2)

    def test_pagination_and_busy_session(self):
        op = self.worker()
        sid = op['hapi_session_id']
        self.hub.page_size = 1
        self.hub.over(sid)
        self.hub.over(sid, 100)  # A later smaller response cannot hide a missed large one.
        self.hub.sessions[sid]['thinking'] = True
        self.run_sweep()
        self.assertIsNone(self.record(op['operation_id']))
        self.hub.sessions[sid]['thinking'] = False
        self.run_sweep()
        self.assertEqual(self.record(op['operation_id'])['context_tokens'], 300001)

    def create_owner(self):
        data = dict(task_ref=TASK,ticket_id='ticket',assignment_id='assignment',source_event_id='start',
            machine_id='machine-1',directory=str(self.repo),role='owner',tier='opus',contract_revision='p9-e1',
            facts_ref=[],input_id='input',text='原始 Owner 指令')
        resolver = lambda role,tier: {'runtime':'claude','execution_target':'opus','effort':'high'}
        with mock.patch('bridge.quota.sync_claude_usage'):
            result = owner.start(self.path, data, self.hub, resolver)
        self.assertEqual(result['status'], 'created')
        actor = self.bind_owner(result['hapi_session_id'], result['owner_epoch'])
        return result, actor, data

    def bind_owner(self, sid, epoch):
        claimed = owner.claim(self.path, {'hapi_session_id':sid}, runner_marker='123:1')
        with mock.patch.dict(os.environ, {'COCODB_OWNER_CREDENTIAL':claimed['credential'], 'HAPI_SESSION_ID':sid,
                                        'COCODB_OWNER_TASK_REF':TASK, 'COCODB_OWNER_EPOCH':str(epoch)}), \
                mock.patch.object(owner, 'probe_environment', return_value=True):
            owner.bind_native(self.path, {'task_ref':TASK,'hapi_session_id':sid,
                'native_session_id':'native-'+sid,'owner_epoch':epoch})
            return owner.require_owner(self.path, TASK, 'dispatch')

    def formal_review(self, actor):
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO worktree_leases (lease_id,repo_id,repo,worktree_path,branch,task_ref,
                work_item_id,actor_kind,owner_epoch,status,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                ('review-author-lease','repo-id',str(self.repo),str(self.repo),'branch',TASK,'issue:43',
                 'owner',actor['owner_epoch'],'active',time.time(),time.time()))
        author = self.worker(model='sonnet', caller=actor, notice=False)
        journal.finish_operation(self.path, author['operation_id'], 'result_received', '作者已交付')
        owner.flush_worker(self.path, author['operation_id'], self.hub)
        self.assertEqual(owner.flush_worker(self.path, author['operation_id'], self.hub)['status'], 'invoked')
        directory = self.root/'review'
        directory.mkdir()
        plan = review.plan_record(self.path, dict(repo='org/repo', pr=7, task_ref=TASK,
            work_item_id='review:7:r1:fixture', state='planned', review_path=str(directory/'review.md'),
            reviewed_head='a'*40, machine='machine-1', agent='dsh', reviewer='deepseek',
            resolver_evidence_json=json.dumps({'review_author_operation_id': author['operation_id']})))
        return hapi.dispatch(self.path, TASK, plan['work_item_id'], 'machine-1', 'dsh', 'fixture-model',
            'default', str(directory), None, 'revision', 'review', self.hub, caller=actor,
            prompt_text='审阅已固定的提交', review_plan=plan)

    def test_owner_rollover_defers_formal_review_until_original_result_is_consumed(self):
        result, actor, _ = self.create_owner()
        op = self.formal_review(actor)
        sid = op['hapi_session_id']
        self.hub.over(result['hapi_session_id'])
        self.run_sweep()
        self.assertIsNone(self.record(result['operation_id']))
        self.assertEqual(journal.operation(self.path, op['operation_id']), op)
        self.hub.over(sid, tokens=10, model='fixture-model')
        self.hub.rows[sid].append(dict(seq=len(self.hub.rows[sid])+1, sessionId=sid,
            content={'role':'agent','content':{'type':'result','result':'审阅结束'}}))
        text = ('- 审阅对象：' + 'a'*40 + ' → main\n- 结论：通过\n'
                '## 验证执行情况\nfixture checks\n## 发现\n无\n## 风险与遗留\n无\n')
        with mock.patch.object(bridge_daemon, '_observed_review_artifacts', return_value=lambda *_: text):
            bridge_daemon._sweep_worker_results(self.path, self.hub)
        accepted = journal.operation(self.path, op['operation_id'])
        self.assertEqual(accepted['state'], 'completed')
        self.assertEqual(review.record(self.path, 'org/repo', 7)['state'], 'reviewed')
        self.run_sweep()
        self.assertIsNone(self.record(result['operation_id']))  # ACK is not invocation.
        self.assertEqual(owner.flush_worker(self.path, op['operation_id'], self.hub)['status'], 'invoked')
        self.run_sweep()
        record = self.record(result['operation_id'])
        self.assertEqual(record['status'], 'provisioning')
        self.assertEqual(journal.operation(self.path, op['operation_id']), accepted)
        with journal.connect(self.path) as conn:
            self.assertIsNotNone(review._accepted_receipt(conn, review.record(self.path,'org/repo',7), accepted))
        successor = journal.operation(self.path, record['successor_operation_id'])
        self.bind_owner(successor['hapi_session_id'], successor['owner_epoch'])
        self.run_sweep()
        self.assertEqual(self.record(result['operation_id'])['status'], 'finished')
        self.assertEqual(len([e for e in self.hub.events if e[0]=='prompt' and e[2]=='cocodb-worker-'+op['operation_id']]), 1)

    def test_owner_rollover_preserves_formal_review_idle_timeout_and_no_delivery(self):
        result, actor, _ = self.create_owner()
        op = self.formal_review(actor)
        sid = op['hapi_session_id']
        self.hub.over(result['hapi_session_id'])
        self.hub.over(sid, tokens=10, model='fixture-model')
        past = time.time() - hapi.REVIEW_IDLE_TIMEOUT_SECONDS - 1
        for row in self.hub.rows[sid]:
            row['createdAt'] = past
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE operations SET created_at=?,updated_at=? WHERE operation_id=?',
                         (past,past,op['operation_id']))
        self.run_sweep()
        self.assertIsNone(self.record(result['operation_id']))
        bridge_daemon._sweep_worker_results(self.path, self.hub)
        timed_out = journal.operation(self.path, op['operation_id'])
        self.assertEqual((timed_out['state'],timed_out['last_error']), ('failed', journal.REVIEW_TIMEOUT_REASON))
        self.run_sweep()
        self.assertIsNone(self.record(result['operation_id']))  # Preserve the original alert audience.
        with mock.patch.object(owner, '_liveness_budget_waits', return_value=[]):
            owner.sweep_liveness(self.path)
        self.assertTrue(any('review_idle_timeout' in body and message.verify(body)['valid'] for _,_,body in self.comments))
        self.run_sweep()
        record = self.record(result['operation_id'])
        self.assertEqual(record['status'], 'provisioning')
        self.assertEqual(journal.operation(self.path, op['operation_id']), timed_out)
        self.assertNotIn(op['operation_id'], {row['operation_id'] for row in json.loads(record['handoff_json'])['pending_worker_results']})
        with journal.connect(self.path) as conn:
            box = conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (op['operation_id'],)).fetchone()
            self.assertEqual(box['state'], 'stale_evidence')
            self.assertIsNotNone(journal.review_timeout_record(conn, timed_out))
        self.assertEqual(owner.flush_worker(self.path, op['operation_id'], self.hub)['status'], 'stale_evidence')
        self.assertFalse(any(e[0]=='prompt' and e[2]=='cocodb-worker-'+op['operation_id'] for e in self.hub.events))

    def test_owner_unstarted_timeout_releases_slot_for_manual_replace(self):
        result, _, data = self.create_owner()
        self.hub.over(result['hapi_session_id'])
        with mock.patch.object(context, '_launch') as launch:
            self.run_sweep()
            launch.assert_called_once()
        record = self.record(result['operation_id'])
        self.assertEqual(record['status'], 'provisioning')
        self.age_handoff(result['operation_id'])
        self.run_sweep()
        record = self.record(result['operation_id'])
        self.assertEqual((record['status'], record['reason']), ('needs-human', 'successor_unconfirmed'))
        successor = journal.operation(self.path, record['successor_operation_id'])
        self.assertEqual((successor['state'], successor['last_error'], successor['hapi_session_id']),
                         ('cancelled', 'context_successor_abandoned', None))
        self.assertIsNotNone(successor['finished_at'])
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, TASK)['status'], 'stopped')
            instance = conn.execute('SELECT * FROM owner_instances WHERE operation_id=?', (successor['operation_id'],)).fetchone()
            self.assertIsNotNone(instance['ended_at'])
            self.assertIsNone(instance['credential_hash'])
            admission = conn.execute('SELECT * FROM owner_admission_intents WHERE operation_id=?', (successor['operation_id'],)).fetchone()
            self.assertEqual((admission['state'], admission['lease_until']), ('held', None))
        self.assertEqual(self.hub.spawns, 1)
        owner.stop(self.path, dict(task_ref=TASK, ticket_id=data['ticket_id'], assignment_id=data['assignment_id'],
                                  scope='owner', reason='operator_replace'))
        resolver = lambda role,tier: {'runtime':'claude','execution_target':'opus','effort':'high'}
        with mock.patch('bridge.quota.sync_claude_usage'):
            retry = owner.start(self.path, data, self.hub, resolver)
        self.assertEqual(retry['status'], 'created')
        self.assertGreater(retry['owner_epoch'], successor['owner_epoch'])
        self.bind_owner(retry['hapi_session_id'], retry['owner_epoch'])
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, TASK)['status'], 'ready')
        self.run_sweep()
        self.assertEqual(self.hub.spawns, 2)
        self.assertEqual(len(self.comments), 1)

    def test_owner_unknown_spawn_timeout_releases_slot_without_claiming_no_spawn(self):
        result, _, _ = self.create_owner()
        self.hub.over(result['hapi_session_id'])
        self.hub.spawn_unknown = True
        self.run_sweep()
        record = self.record(result['operation_id'])
        self.assertEqual(record['status'], 'provisioning')
        self.age_handoff(result['operation_id'])
        self.run_sweep(); self.run_sweep()
        self.assertEqual(self.record(result['operation_id'])['status'], 'needs-human')
        self.assertEqual(journal.operation(self.path, record['successor_operation_id'])['state'], 'spawn_unknown')
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, TASK)['status'], 'stopped')
        self.assertEqual(self.hub.spawns, 2)

    def test_owner_park_between_spawn_checks_defers_post(self):
        result, _, _ = self.create_owner()
        self.hub.over(result['hapi_session_id'])
        with self.interrupt_before_spawn(lambda _: journal.set_hold(self.path, TASK, 'owner', True, 1, 'park')) as check:
            self.run_sweep()
        check.assert_called_once()
        record = self.record(result['operation_id'])
        successor = journal.operation(self.path, record['successor_operation_id'])
        self.assertEqual((record['status'], successor['state']), ('provisioning', 'intent'))
        self.assertEqual(self.hub.spawns, 1)
        journal.set_hold(self.path, TASK, 'owner', False, 2, 'continue')
        self.run_sweep()
        successor = journal.operation(self.path, successor['operation_id'])
        self.bind_owner(successor['hapi_session_id'], successor['owner_epoch'])
        self.run_sweep()
        self.assertEqual(self.record(result['operation_id'])['status'], 'finished')
        self.assertEqual(self.hub.spawns, 2)

    def test_owner_stop_between_spawn_checks_preserves_replacement_fence(self):
        result, _, data = self.create_owner()
        self.hub.over(result['hapi_session_id'])
        stop = dict(task_ref=TASK, ticket_id=data['ticket_id'], assignment_id=data['assignment_id'],
                    scope='owner', reason='operator_replace')
        with self.interrupt_before_spawn(lambda _: owner.stop(self.path, stop)) as check:
            self.run_sweep()
        check.assert_called_once()
        record = self.record(result['operation_id'])
        self.assertEqual(record['status'], 'needs-human')
        successor = journal.operation(self.path, record['successor_operation_id'])
        self.assertEqual(successor['state'], 'cancelled')
        self.assertEqual(self.hub.spawns, 1)
        with journal.connect(self.path) as conn:
            slot = owner._slot(conn, TASK)
            self.assertEqual(slot['status'], 'replacing')
            self.assertGreater(slot['owner_epoch'], successor['owner_epoch'])

    def test_owner_epoch_handoff_preserves_assignments_and_worker_routes(self):
        result, actor, data = self.create_owner()
        old_sid, old_epoch = result['hapi_session_id'], result['owner_epoch']
        with journal.transaction(self.path) as conn:
            # One independently authorized current worker is still running.
            conn.execute('UPDATE owner_inputs SET state=\'turn_ended\',invoked_at=? WHERE input_id=\'input\'', (time.time(),))
            pending = owner._input(conn,TASK,old_epoch,'ticket','assignment',dict(input_id='next',source='github',source_event_id='next',
                text='待交接 Owner 消息',payload_sha256=hapi.digest('待交接 Owner 消息')),False)
        worker_op = self.worker(model='sonnet', caller=actor)
        self.hub.over(old_sid)
        self.run_sweep()
        record = self.record(result['operation_id'])
        self.assertEqual(record['status'], 'provisioning')
        self.assertFalse(any(event[0]=='archive' for event in self.hub.events))
        new = journal.operation(self.path, record['successor_operation_id'])
        self.assertEqual(new['owner_epoch'], old_epoch+1)
        self.assertEqual(new['parent_operation_id'], result['operation_id'])
        self.assertEqual(journal.operation(self.path, worker_op['operation_id'])['caller_owner_epoch'], new['owner_epoch'])
        with self.assertRaises(ValueError):
            owner.require_owner(self.path,TASK,'dispatch',credential=actor['credential'],session=old_sid)
        self.bind_owner(new['hapi_session_id'], new['owner_epoch'])
        self.run_sweep(); self.run_sweep()
        record = self.record(result['operation_id'])
        self.assertEqual(record['status'], 'finished')
        packet = json.loads(record['handoff_json'])
        self.assertEqual(packet['original_instruction'], '原始 Owner 指令')
        self.assertIn('待交接 Owner 消息', json.dumps(packet,ensure_ascii=False))
        with journal.connect(self.path) as conn:
            slot = owner._slot(conn,TASK)
            self.assertEqual((slot['owner_epoch'], slot['current_hapi_session_id']), (new['owner_epoch'],new['hapi_session_id']))
            assignment = conn.execute("SELECT * FROM owner_assignments WHERE assignment_id='assignment'").fetchone()
            self.assertEqual(assignment['owner_epoch'],new['owner_epoch'])
            migrated = conn.execute("SELECT * FROM owner_inputs WHERE input_id='next'").fetchone()
            self.assertEqual((migrated['owner_epoch'],migrated['local_id']), (new['owner_epoch'],pending['local_id']))
        self.assertEqual(len(self.comments),1)
        self.assertEqual(self.comments[0][:2],('org/repo',42))
        self.assertEqual(self.hub.spawns,3)

    def test_owner_handoff_preserves_worker_idle_audit_for_liveness(self):
        result, actor, _ = self.create_owner()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_inputs SET state='turn_ended',invoked_at=? WHERE input_id='input'", (time.time(),))
        with mock.patch.object(hapi, 'queued_state', return_value='delivering'):
            worker = hapi.dispatch(self.path, TASK, 'issue:43', 'machine-1', 'codex', 'fixture-model',
                'yolo', str(self.repo), None, 'revision', 'code', self.hub,
                prompt_text='等待 Worker 结果', caller=actor, result_notice=True)
        self.hub.sessions[worker['hapi_session_id']]['metadata']['flavor'] = 'codex'
        # #93 requires this exact dispatch to have actual agent/invocation
        # evidence before an idle observation can be used for liveness.
        self.hub.over(worker['hapi_session_id'], model='fixture-model')
        bridge_daemon._sweep_worker_results(self.path, self.hub)
        event_id = 'idle-without-result:' + worker['operation_id']
        with journal.connect(self.path) as conn:
            observed = dict(conn.execute('SELECT * FROM owner_events WHERE event_id=?', (event_id,)).fetchone())
            observation = hapi.observation_record(conn, journal.operation(self.path, worker['operation_id']))
            self.assertEqual(observation['status'], 'idle_without_result')
        self.assertEqual(observed['owner_epoch'], result['owner_epoch'])

        self.hub.over(result['hapi_session_id'])
        self.run_sweep()
        record = self.record(result['operation_id'])
        successor = journal.operation(self.path, record['successor_operation_id'])
        self.bind_owner(successor['hapi_session_id'], successor['owner_epoch'])
        self.run_sweep()
        self.assertEqual(self.record(result['operation_id'])['status'], 'finished')
        with journal.connect(self.path) as conn:
            self.assertEqual(dict(conn.execute('SELECT * FROM owner_events WHERE event_id=?', (event_id,)).fetchone()),
                             dict(observed, owner_epoch=successor['owner_epoch']))
            current_worker = journal.operation(self.path, worker['operation_id'])
            self.assertEqual(hapi.observation_record(conn, current_worker), dict(observation,
                identity=hapi.observation_identity(current_worker)))

        # #91 must still report the existing idle observation before the timeout,
        # using the new authorized caller rather than a stale epoch or new audit.
        with mock.patch.dict(os.environ, COCODB_DELIVERING_TIMEOUT_SECONDS='3600'), \
                mock.patch.object(owner, '_liveness_budget_waits', return_value=[]):
            owner.sweep_liveness(self.path)
            owner.sweep_liveness(self.path)
        self.assertEqual(len(self.comments), 2)  # One handoff receipt and one liveness alert.
        self.assertIn('trigger=idle_without_result', self.comments[-1][2])
        self.assertTrue(message.verify(self.comments[-1][2])['valid'])
        self.assertEqual(journal.operation(self.path, worker['operation_id'])['state'], 'delivering')

    def test_owner_consecutive_limit_fences_without_third_successor(self):
        result, _, _ = self.create_owner()
        op = journal.operation(self.path, result['operation_id'])
        for count in range(3):
            self.hub.over(op['hapi_session_id'])
            self.run_sweep()
            record = self.record(op['operation_id'])
            self.assertEqual(record['consecutive'],count)
            if count < 2:
                self.assertEqual(record['status'],'provisioning')
                new = journal.operation(self.path,record['successor_operation_id'])
                self.bind_owner(new['hapi_session_id'],new['owner_epoch'])
                self.run_sweep()
                self.assertEqual(self.record(op['operation_id'])['status'],'finished')
                op = new
        self.assertEqual(record['status'],'needs-human')
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn,TASK)['status'],'stopped')
        self.run_sweep()
        self.assertEqual(self.hub.spawns,3)
        self.assertEqual(len(self.comments),3)

    def test_maintenance_tick_calls_context_sweep(self):
        with mock.patch.object(owner, 'drain_quota_queue'), mock.patch.object(owner, 'sweep_ready_inputs'), \
                mock.patch.object(owner, 'sweep_worker_outbox'), mock.patch.object(bridge_daemon, '_sweep_worker_results'), \
                mock.patch.object(owner, 'sweep_liveness'), mock.patch.object(context, 'sweep') as tick:
            bridge_daemon._owner_maintenance_tick(self.path, self.hub)
        tick.assert_called_once_with(self.path, self.hub)

    def test_maintenance_without_client_skips_context_sweep_but_runs_liveness(self):
        context._warn_once.cache_clear()
        with mock.patch.object(owner, 'drain_quota_queue'), mock.patch.object(owner, 'sweep_ready_inputs'), \
                mock.patch.object(owner, 'sweep_worker_outbox'), mock.patch.object(bridge_daemon, '_sweep_worker_results'), \
                mock.patch.object(owner, 'sweep_liveness') as liveness, mock.patch.object(context, 'sweep') as tick, \
                mock.patch.object(bridge_daemon.owner_broker, '_client', side_effect=OSError('client unavailable')) as factory, \
                self.assertLogs(context.LOG, level='WARNING') as logs:
            bridge_daemon._owner_maintenance_tick(self.path)
        tick.assert_not_called()
        liveness.assert_called_once_with(self.path)
        self.assertEqual(factory.call_count, 5)
        self.assertTrue(any('maintenance_client' in line and 'OSError' in line for line in logs.output))

    def test_maintenance_context_sweep_oserror_is_logged_and_other_actions_continue(self):
        context._warn_once.cache_clear()
        with mock.patch.object(owner, 'drain_quota_queue'), mock.patch.object(owner, 'sweep_ready_inputs') as inputs, \
                mock.patch.object(owner, 'sweep_worker_outbox') as outbox, mock.patch.object(bridge_daemon, '_sweep_worker_results') as results, \
                mock.patch.object(owner, 'sweep_liveness') as liveness, \
                mock.patch.object(context, 'sweep', side_effect=OSError('read failed')), \
                self.assertLogs(context.LOG, level='WARNING') as logs:
            bridge_daemon._owner_maintenance_tick(self.path, self.hub)
        for action in (inputs, outbox, results):
            action.assert_called_once_with(self.path, self.hub)
        liveness.assert_called_once_with(self.path)
        self.assertTrue(any('maintenance_context_handoff' in line and 'OSError' in line for line in logs.output))


if __name__ == '__main__':
    unittest.main()
