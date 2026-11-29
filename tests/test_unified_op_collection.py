"""Logical v21 integration seams; real HAPI finality is a separate Host A/B gate."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import unittest
from unittest import mock
from urllib.parse import parse_qs, urlsplit

from bridge import bridge_daemon as daemon, daemon_client, fs_helper, hapi, journal, message, owner, review, sweep, task_lifecycle


TASK = 'org/repo#71'
HEAD = 'a' * 40


class UnifiedReviewTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / 'journal.sqlite'
        self.repo = self.root / 'repo'
        subprocess.run(['git', 'init', '-q', '-b', 'main', str(self.repo)], check=True, capture_output=True)
        self.pool = self.root / 'pool'
        self.pool.mkdir()
        config = self.root / 'repos.json'
        config.write_text(json.dumps({'worktree_root': str(self.pool), 'repos': {'repo': {
            'path': str(self.repo), 'remote_repo': 'org/repo', 'min_free_gb': 0}}}))
        key = self.root / 'key'
        key.write_bytes(b'k' * 32)
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(mock.patch.dict(os.environ, {'PATH': os.defpath, 'COCODB_REPOS_CONFIG': str(config),
            'COCODB_BROKER_MACHINE_ID': 'machine', 'COCODB_HMAC_KEY_FILE': str(key)}, clear=True))
        self.auth = {'task_ref': TASK, 'owner_epoch': 1, 'hapi_session_id': 'owner-session', 'credential': 'owner-fixture'}
        with journal.transaction(self.path) as conn:
            conn.execute('INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)', (TASK, 1, 'owner-session', 'native-owner', 'owner-op', 'ready', 1, None))
            conn.execute('INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,native_session_id,operation_id,started_at,credential_hash) '
                         'VALUES (?,?,?,?,?,?,?)', (TASK, 1, 'owner-session', 'native-owner', 'owner-op', 1, hapi.digest(self.auth['credential'])))
            conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,machine_id,created_at,updated_at,lease_id) "
                         "VALUES ('author','author',?,'issue:71',1,'completed','fp','machine',1,1,'lease')", (TASK,))
            conn.execute("INSERT INTO worktree_leases(lease_id,repo_id,repo,worktree_path,branch,task_ref,work_item_id,operation_id,actor_kind,owner_epoch,status,created_at,updated_at) "
                         "VALUES ('lease','repo',?,?,'agent/fix',?,'issue:71','author','worker',1,'active',1,1)", (str(self.repo), str(self.repo), TASK))
        item = 'review:7:r1:fixture'
        review_id = review.artifact_identity(TASK, item)
        directory = review.artifact_directory('repo', review_id)
        directory.mkdir(parents=True)
        self.file = directory / 'review.md'
        (directory / 'prompt.md').write_text('Review the isolated snapshot.', encoding='utf-8')
        review.plan_record(self.path, {'repo': 'org/repo', 'pr': 7, 'task_ref': TASK, 'work_item_id': item,
            'state': 'planned', 'review_path': str(self.file), 'reviewed_head': HEAD, 'repository_root': str(self.repo),
            'machine': 'machine', 'reviewer': 'deepseek', 'agent': 'dsh', 'model': 'fixture', 'family': 'openai',
            'effort': 'high', 'requested_tier': 'flash', 'resolver_evidence_json': json.dumps({'review_author_operation_id': 'author'})})
        self.helper_reads = []
        def helper(action, params):
            self.helper_reads.append((action, params.copy()))
            self.assertEqual((action, params['repo_id'], params['review_id']), ('review.read', 'repo', review_id))
            result = fs_helper.handle_request(json.dumps({'schema_version': fs_helper.SCHEMA, 'action': action, 'params': params}).encode(),
                                              owner_root=str(self.root), repos_config=config)
            self.assertEqual(result['status'], 'ok', result)
            return result['result']
        self.helper = helper
        self.stack.enter_context(mock.patch.object(daemon, '_git_helper', side_effect=helper))
        self.stack.enter_context(mock.patch.object(message, 'gh_send', return_value=1))
        self.stack.enter_context(mock.patch.object(review, 'pr_view', return_value={'number': 7, 'state': 'open', 'draft': False,
            'head_sha': HEAD, 'head_ref': 'agent/fix', 'base_ref': 'main', 'base_repo': 'org/repo', 'head_repo': 'org/repo'}))
        self.stack.enter_context(mock.patch.object(review, 'find_review', return_value=None))
        self.publish = self.stack.enter_context(mock.patch.object(review, 'publish', return_value={'id': 42}))
        self.client = mock.Mock(base='http://fixture', jwt='fixture', timeout=5)
        self.client.safe.side_effect = lambda value: value
        self.posts = []
        self.session = {'id': 'review-session', 'active': True, 'thinking': False, 'backgroundTaskCount': 0}
        self.frames = []
        def spawn(*_args):
            plan = review.record(self.path, 'org/repo', 7)
            op = journal.operation(self.path, plan['operation_id'])
            self.assertEqual((op['work_item_id'], op['state']), (item, 'spawning'))
            return {'type': 'success', 'sessionId': 'review-session'}, '{}'
        self.client.post_with_raw.side_effect = spawn
        def post(endpoint, body):
            if endpoint.endswith('queued-state'):
                return {'invokedLocalMessages': [{'localId': body['localIds'][0]}]}
            self.posts.append((endpoint, body.copy()))
            if endpoint.endswith('/review-session/messages'):
                self.frames = [{'seq': 1, 'role': 'user', 'localId': body['localId'], 'content': {'type': 'text', 'text': body['text']}}]
            return {'ok': True}
        self.client.post.side_effect = post
        self.client.get.side_effect = lambda endpoint: {'messages': self.frames} if endpoint.endswith('/messages') else {'session': dict(self.session, id=endpoint.rsplit('/', 1)[-1])}
        dispatched = self.command('dispatch', contract_revision='r1')
        self.ident = dispatched['operation_id']
        credential = owner.claim_worker(self.path, {'hapi_session_id': 'review-session'}, runner_marker='fixture')['credential']
        self.worker_auth = {'operation_id': self.ident, 'hapi_session_id': 'review-session', 'credential': credential}

    def request(self, action, params, auth=None):
        request = {'schema_version': daemon_client.SCHEMA, 'action': action, 'params': params, 'auth': auth or self.auth}
        return daemon.handle_request(json.dumps(request).encode(), 'owner', path=self.path, client_factory=lambda: self.client)

    def command(self, command, **params):
        result = self.request('task.review', {'command': command, 'repo': 'org/repo', 'pr': 7, **params})
        self.assertEqual(result['status'], 'ok', result)
        self.assertEqual(result['result']['exit_code'], 0, result)
        return result['result']['result']

    def report(self):
        return self.request('worker.result', {'outcome': 'result_received', 'summary': 'review finished'}, self.worker_auth)

    def complete_file(self):
        text = (f'- 审阅对象：{HEAD} → main\r\n- 结论：通过\r\n'
                '## 验证执行情况\r\nfixture checks\r\n## 发现\r\n无\r\n## 风险与遗留\r\n无\r\n')
        self.file.write_bytes(text.encode())
        seq = self.frames[-1]['seq'] + 1
        self.frames.extend([
            {'seq': seq, 'content': {'role': 'agent', 'content': {'type': 'message', 'message': 'review finished'}}},
            {'seq': seq + 1, 'content': {'role': 'agent', 'content': {'type': 'result', 'result': 'review finished'}}},
        ])
        self.session['thinking'] = False
        return text

    def boxes(self):
        with closing(journal.connect(self.path)) as conn:
            return [dict(row) for row in conn.execute('SELECT * FROM worker_outbox WHERE operation_id=?', (self.ident,))]

    def events(self, kind):
        with closing(journal.connect(self.path)) as conn:
            return [dict(row, payload=json.loads(row['payload_json'])) for row in conn.execute(
                'SELECT * FROM owner_events WHERE task_ref=? AND kind=? ORDER BY seq', (TASK, kind))]

    def observation(self):
        op = journal.operation(self.path, self.ident)
        with closing(journal.connect(self.path)) as conn:
            return hapi.observation_record(conn, op)

    def paged_get(self, endpoint):
        url = urlsplit(endpoint)
        if not url.path.endswith('/messages'):
            return {'session': dict(self.session, id=url.path.rsplit('/', 1)[-1])}
        limit, frames = 50, list(self.frames)
        if url.query:
            query = parse_qs(url.query)
            self.assertEqual(set(query), {'beforeAt', 'beforeSeq', 'limit'})
            cursor = (int(query['beforeAt'][0]), int(query['beforeSeq'][0]))
            self.assertIn(cursor, [(item['createdAt'], item['seq']) for item in frames])
            limit = int(query['limit'][0])
            frames = [item for item in frames if (item['createdAt'], item['seq']) < cursor]
        rows = sorted(frames, key=lambda item: (item['createdAt'], item['seq']), reverse=True)[:limit]
        more = len(frames) > len(rows)
        return {'sessionId': 'review-session', 'messages': rows, 'page': {'limit': limit, 'hasMore': more,
                'nextBeforeAt': rows[-1]['createdAt'] if more else None,
                'nextBeforeSeq': rows[-1]['seq'] if more else None}}

    def idle_history(self, count=2):
        # All fixture timestamps are real activity times, not the later read time;
        # equal millisecond timestamps exercise the secondary cursor as well.
        progress = int(journal.operation(self.path, self.ident)['created_at']) + 10
        self.frames[:] = [self.frames[0]] + [
            {'seq': seq, 'content': {'role': 'agent', 'content': {'type': 'tool_use'}}}
            for seq in range(2, count + 1)]
        for item in self.frames:
            item.update(sessionId='review-session', createdAt=progress * 1000)
        self.file.write_text(f'- 审阅对象：{HEAD} → main\n- 结论：通过\n')
        self.client.get.side_effect = self.paged_get
        self.client.post.reset_mock()
        message.gh_send.reset_mock()
        return progress

    def tick_at(self, when, *, liveness=False):
        with mock.patch.object(hapi.time, 'time', return_value=when):
            daemon._sweep_worker_results(self.path, self.client)
            if liveness:
                owner.sweep_liveness(self.path)

    def assert_timeout_receipt(self):
        op, plan = journal.operation(self.path, self.ident), review.record(self.path, 'org/repo', 7)
        reason = journal.REVIEW_TIMEOUT_REASON
        self.assertEqual((op['state'], op['outcome'], op['last_error']), ('failed', 'error', reason))
        self.assertEqual((plan['state'], plan['last_error']), ('dispatch_failed', reason))
        self.assertIsNone(op['worker_credential_hash'])
        audit, = self.events(reason)
        failure = journal.review_timeout_ref(op)
        self.assertEqual(audit['payload'], failure)
        self.assertEqual((audit['event_id'], audit['owner_epoch']), ('review-idle-timeout:' + self.ident, 1))
        self.assertEqual((failure['reviewed_head'], failure['round'], failure['local_id'], failure['automatic_delivery']),
                         (HEAD, 1, op['local_id'], False))
        box, = self.boxes()
        self.assertEqual(box['state'], 'stale_evidence')
        self.assertIsNone(box['delivered_at'])
        self.assertEqual(json.loads(box['payload_json'])['evidence_refs'], json.loads(op['evidence_refs']))
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(journal.review_timeout_record(conn, op), failure)
            self.assertFalse(journal._worker_target_current(conn, op, box))
            self.assertIsNotNone(journal._worker_result_payload(op, box))
        return failure

    def test_paginated_terminal_covers_exact_original_dispatch(self):
        progress = self.idle_history(189)
        text = self.complete_file()
        for item in self.frames[-2:]:
            item['createdAt'] = progress * 1000
        op = journal.operation(self.path, self.ident)
        sample = hapi.operation_observation(self.client, op)
        self.assertEqual(len(sample['messages']), 191)
        self.assertEqual(len(hapi.dispatch_frames(op, sample)), 190)
        self.assertTrue(any('beforeAt=' in call.args[0] and 'beforeSeq=142' in call.args[0]
                            for call in self.client.get.call_args_list))
        self.tick_at(progress + 1800)
        op = journal.operation(self.path, self.ident)
        plan = review.record(self.path, 'org/repo', 7)
        self.assertEqual((op['state'], plan['state']), ('completed', 'reviewed'))
        accepted = review.accepted_artifact(plan, op)
        self.assertEqual((accepted['terminal_seq'], accepted['artifact_sha256']), (191, hapi.digest(text)))
        self.assertEqual(self.events(journal.REVIEW_TIMEOUT_REASON), [])

    def test_timeout_requires_complete_exact_dispatch_and_fresh_idle(self):
        progress = self.idle_history(191)
        original = self.paged_get
        for defect in ('missing_cursor', 'missing_page', 'wrong_cursor', 'wrong_time_cursor', 'overlap', 'foreign', 'empty_continuation',
                       'wrong_local_id', 'later_user', 'duplicate_dispatch', 'unstable', 'malformed_tail'):
            with self.subTest(defect=defect):
                def get(endpoint):
                    result = original(endpoint)
                    if 'session' in result:
                        return result
                    page = result['page']
                    if page['hasMore']:
                        if defect == 'missing_cursor':
                            page.pop('nextBeforeAt')
                        elif defect == 'wrong_cursor':
                            page['nextBeforeSeq'] += 1
                        elif defect == 'wrong_time_cursor':
                            page['nextBeforeAt'] -= 1000
                        elif defect == 'later_user':
                            result['messages'][0] = dict(result['messages'][0], role='user', content={'type': 'text'})
                        elif defect == 'duplicate_dispatch':
                            result['messages'][0] = dict(self.frames[0], seq=191)
                        elif defect == 'unstable':
                            self.session['updatedAt'] = self.session.get('updatedAt', 0) + 1
                        elif defect == 'malformed_tail':
                            result['messages'][0] = dict(result['messages'][0], content='invalid-json')
                    else:
                        if defect == 'missing_page':
                            result.pop('page')
                        elif defect == 'overlap':
                            result['messages'].append(self.frames[141])
                        elif defect == 'foreign':
                            result['sessionId'] = 'another-session'
                        elif defect == 'empty_continuation':
                            result['messages'] = []
                        elif defect == 'wrong_local_id':
                            result['messages'][-1] = dict(result['messages'][-1], localId='different-dispatch')
                    return result
                self.client.get.side_effect = get
                self.tick_at(progress + 3600)
                self.assertEqual(journal.operation(self.path, self.ident)['state'], 'running')
                self.assertEqual(self.boxes(), [])
                self.assertEqual(self.events(journal.REVIEW_TIMEOUT_REASON), [])
                self.assertNotEqual(self.observation()['status'], 'idle_without_result')
        self.client.get.side_effect = original
        self.tick_at(progress + 3600)
        self.assert_timeout_receipt()

    def test_running_empty_page_is_not_review_idle_evidence(self):
        progress = self.idle_history()
        self.frames.clear()
        self.tick_at(progress + 3600)
        self.assertEqual(self.observation()['status'], 'delivery_unconfirmed')
        self.assertEqual(self.boxes(), [])

    def test_proven_incomplete_artifact_is_distinct_from_unavailable_result(self):
        progress = self.idle_history()
        incomplete = self.file.read_text()
        self.complete_file()
        for item in self.frames[-2:]:
            item['createdAt'] = progress * 1000
        self.file.write_text(incomplete)
        with mock.patch.object(daemon, '_git_helper', side_effect=OSError('helper offline')):
            self.tick_at(progress + 1800)
        self.assertEqual(self.observation()['status'], 'review_evidence_unavailable')
        self.assertEqual(self.boxes(), [])
        self.tick_at(progress + 1800)
        self.assertEqual(self.assert_timeout_receipt()['incomplete_artifact_sha256'], hapi.digest(incomplete))

    def test_unsettled_terminal_readback_keeps_result_wait_bound(self):
        progress = self.idle_history()
        self.complete_file()
        for item in self.frames[-2:]:
            item['createdAt'] = progress * 1000
        def changed_terminal(action, params):
            result = self.helper(action, params)
            self.frames[-1]['content']['content']['result'] += ' changed'
            return result
        with mock.patch.object(daemon, '_git_helper', side_effect=changed_terminal):
            for elapsed in (1800, 86399):
                self.tick_at(progress + elapsed, liveness=True)
                self.assertEqual(self.observation()['status'], 'result_wait')
                self.assertEqual(self.events('owner_liveness_alert'), [])
            self.tick_at(progress + 86400, liveness=True)
        alert, = self.events('owner_liveness_alert')
        self.assertEqual(alert['payload']['worker']['trigger'], 'result_wait')
        self.assertEqual(self.events(journal.REVIEW_TIMEOUT_REASON), [])
        self.assertEqual(self.boxes(), [])

    def test_idle_without_trusted_progress_timestamp_does_not_expire(self):
        progress = self.idle_history()
        self.frames[-1].pop('createdAt')
        self.client.get.side_effect = lambda endpoint: ({'messages': self.frames} if endpoint.endswith('/messages')
                                                        else {'session': self.session.copy()})
        self.tick_at(progress + 3600)
        self.assertEqual(self.observation()['status'], 'telemetry_unknown')
        self.assertEqual(self.boxes(), [])

    def inactive_untimestamped_turn(self):
        self.session['active'] = False
        self.frames.append({'seq': 2, 'content': {'role': 'agent', 'content': {'type': 'tool_use'}}})
        op = journal.operation(self.path, self.ident)
        self.assertEqual(self.frames[0]['localId'], op['local_id'])
        self.assertTrue(all('createdAt' not in item and 'timestamp' not in item for item in self.frames))
        sample = hapi.operation_observation(self.client, op)
        self.assertEqual(hapi.dispatch_frames(op, sample), self.frames[1:])
        self.assertIsNone(hapi._review_activity_at(op, sample, sample['sampled_at']))
        self.client.post.reset_mock()
        message.gh_send.reset_mock()
        return op

    def assert_delivery_alert(self, state, trigger, detected_at):
        alert, = self.events('owner_liveness_alert')
        self.assertEqual(alert['event_id'], owner._liveness_key(TASK, 1, 'operation_result_unresolved', self.ident))
        self.assertEqual(alert['payload']['worker'], {'operation_id': self.ident, 'state': state, 'trigger': trigger})
        self.assertEqual((alert['payload']['status'], alert['payload']['detected_at']), ('needs-human', detected_at))
        message.gh_send.assert_called_once()
        repo, issue, body = message.gh_send.call_args.args
        self.assertEqual((repo, issue), ('org/repo', 71))
        self.assertTrue(message.verify(body)['valid'])
        self.assertIn(trigger, body)
        self.assertEqual(self.events(journal.REVIEW_TIMEOUT_REASON), [])
        self.assertEqual(self.boxes(), [])
        self.assertEqual(review.record(self.path, 'org/repo', 7)['state'], 'dispatched')

    def test_inactive_untimestamped_review_preserves_delivering_timeout(self):
        hapi._delivery_state(self.path, journal.operation(self.path, self.ident), 'delivering', accepted=True)
        op = self.inactive_untimestamped_turn()
        self.assertEqual(op['state'], 'delivering')
        queued_call = mock.call('/api/sessions/review-session/messages/queued-state', {'localIds': [op['local_id']]})
        self.client.post.side_effect = None
        self.client.post.return_value = {'queuedLocalIds': [op['local_id']]}
        start = op['updated_at']
        self.tick_at(start + 1799, liveness=True)
        self.assertEqual(self.observation()['status'], 'delivery_unconfirmed')
        self.assertEqual(self.events('owner_liveness_alert'), [])
        self.client.post.assert_not_called()
        for age in (1800, 1800, 1801):
            self.tick_at(start + age, liveness=True)
            self.assertEqual(self.observation()['status'], 'delivery_blocked')
            self.assertEqual(journal.operation(self.path, self.ident), op)
            self.assert_delivery_alert('delivering', 'delivering_timeout', start + 1800)
        self.assertEqual(self.client.post.call_args_list, [queued_call] * 3)

    def test_inactive_untimestamped_running_review_preserves_unknown_liveness(self):
        op = self.inactive_untimestamped_turn()
        self.assertEqual(op['state'], 'running')
        start = op['updated_at']
        self.tick_at(start + 1799, liveness=True)
        self.assertEqual(self.observation()['status'], 'telemetry_unknown')
        self.assertEqual(self.events('owner_liveness_alert'), [])
        for age in (1800, 1801):
            self.tick_at(start + age, liveness=True)
            self.assertEqual(self.observation()['status'], 'telemetry_unknown')
            self.assertEqual(journal.operation(self.path, self.ident), op)
            self.assert_delivery_alert('running', 'telemetry_unknown', start + 1800)
        self.client.post.assert_not_called()

    def test_unassociated_delivery_unknown_review_preserves_delivering_timeout(self):
        hapi._delivery_state(self.path, journal.operation(self.path, self.ident), 'delivery_unknown')
        op = journal.operation(self.path, self.ident)
        self.assertEqual(op['state'], 'delivery_unknown')
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE reviews SET machine='other-machine' WHERE operation_id=?", (self.ident,))
            plan = conn.execute('SELECT * FROM reviews WHERE operation_id=?', (self.ident,)).fetchone()
            self.assertFalse(review._associated_review(conn, plan, op))
            self.assertTrue(hapi.managed_operation_binding(conn, op))
        dispatch = self.frames.pop()
        self.session['active'] = False
        self.client.post.reset_mock()
        message.gh_send.reset_mock()
        self.client.post.side_effect = None
        self.client.post.return_value = {'queuedLocalIds': [op['local_id']]}
        queued_call = mock.call('/api/sessions/review-session/messages/queued-state', {'localIds': [op['local_id']]})
        start = op['updated_at']
        with mock.patch.dict(os.environ, COCODB_DELIVERING_TIMEOUT_SECONDS='30'):
            self.tick_at(start + 29, liveness=True)
            self.assertEqual(self.observation()['status'], 'delivery_unconfirmed')
            self.assertEqual(self.events('owner_liveness_alert'), [])
            self.assertEqual(journal.operation(self.path, self.ident), op)
            self.client.post.assert_not_called()
            for age in (30, 30, 31):
                self.tick_at(start + age, liveness=True)
                self.assertEqual(self.observation()['status'], 'delivery_blocked')
                self.assertEqual(journal.operation(self.path, self.ident), dict(op, state='delivering'))
                self.assert_delivery_alert('delivering', 'delivering_timeout', start + 30)
            self.assertEqual(self.client.post.call_args_list, [queued_call] * 3)
            # Neither timed idle nor a valid terminal can replace the missing association.
            self.frames.extend([dispatch, {'seq': 2, 'content': {'role': 'agent', 'content': {'type': 'tool_use'}}}])
            for item in self.frames:
                item['createdAt'] = int(start + 31) * 1000
            self.tick_at(start + 3600, liveness=True)
            self.assertEqual(self.observation()['status'], 'review_identity_unresolved')
            self.assertEqual(journal.operation(self.path, self.ident), dict(op, state='delivering'))
            self.assert_delivery_alert('delivering', 'delivering_timeout', start + 30)
            self.complete_file()
            for item in self.frames[-2:]:
                item['createdAt'] = int(start + 3600) * 1000
            self.assertIsNotNone(hapi.review_terminal_evidence(op, hapi.operation_observation(self.client, op)))
            self.tick_at(start + 3601, liveness=True)
            self.assertEqual(self.observation()['status'], 'review_identity_unresolved')
            self.assertEqual(journal.operation(self.path, self.ident), dict(op, state='delivering'))
            self.assert_delivery_alert('delivering', 'delivering_timeout', start + 30)
            self.assertEqual(self.client.post.call_args_list, [queued_call] * 3)

    def test_complete_191_message_idle_timeout_boundary_and_restart(self):
        progress = self.idle_history(191)
        self.tick_at(progress + 1799, liveness=True)
        self.assertEqual(self.observation()['status'], 'idle_without_result')
        self.assertEqual(self.observation()['progress_at'], progress)
        self.assertEqual(self.boxes(), [])
        self.assertEqual(self.events('owner_liveness_alert'), [])
        self.assertFalse(review.complete_artifact(self.file.read_text(), HEAD))
        self.assertIsNone(hapi.review_terminal_evidence(journal.operation(self.path, self.ident),
                                                        hapi.operation_observation(self.client, journal.operation(self.path, self.ident))))
        self.tick_at(progress + 1800)  # Commit, then simulate restart before any alert reservation.
        failure = self.assert_timeout_receipt()
        self.assertEqual(failure['failed_at'] - failure['progress_at'], 1800)
        self.assertEqual(self.events('owner_liveness_alert'), [])
        message.gh_send.assert_not_called()
        self.client.post.assert_not_called()
        with mock.patch.object(owner.time, 'time', return_value=progress + 1801):
            owner.sweep_liveness(self.path)
            owner.sweep_liveness(self.path)
        alert, = self.events('owner_liveness_alert')
        self.assertEqual(alert['event_id'], owner._liveness_key(TASK, 1, journal.REVIEW_TIMEOUT_REASON, self.ident))
        message.gh_send.assert_called_once()
        repo, issue, body = message.gh_send.call_args.args
        self.assertEqual((repo, issue), ('org/repo', 71))
        self.assertTrue(message.verify(body)['valid'])
        self.assertIn('needs-human', body)
        self.assertIn(journal.REVIEW_TIMEOUT_REASON, body)
        self.complete_file()  # A late complete artifact/result cannot resurrect this attempt.
        self.tick_at(progress + 1802, liveness=True)
        self.assertEqual(self.command('await', timeout=0)['state'], 'dispatch_failed')
        self.assertEqual(self.report()['error_code'], 'stale_worker')
        self.assertEqual(self.assert_timeout_receipt(), failure)
        message.gh_send.assert_called_once()
        self.client.post.assert_not_called()

    def test_review_progress_uses_activity_not_backfill_poll_or_ack(self):
        progress = self.idle_history(50)
        journal.update_operation(self.path, self.ident, 'delivering')
        self.tick_at(progress + 1796)
        old = self.observation()
        # The deployed v21 collector persisted discovery time for an old page.
        with journal.transaction(self.path) as conn:
            old.pop('clock')
            old.update(progress_at=progress + 1797, message_seq=49, healthy_at=0)
            conn.execute('UPDATE owner_events SET payload_json=? WHERE event_id=?',
                         (json.dumps(old), 'op-observation:' + self.ident))
        self.frames.extend(dict(self.frames[-1], seq=seq) for seq in range(51, 192))
        with mock.patch.object(hapi.time, 'time', return_value=progress + 1798):
            hapi._delivery_state(self.path, journal.operation(self.path, self.ident), 'running', accepted=True)
        self.session['updatedAt'] = (progress + 1798) * 1000  # Session metadata/ACK isn't turn activity.
        self.assertEqual(journal.operation(self.path, self.ident)['updated_at'], progress + 1798)
        self.tick_at(progress + 1799, liveness=True)
        self.assertEqual(self.observation()['progress_at'], progress)
        self.assertEqual(self.events('owner_liveness_alert'), [])
        self.frames.append(dict(self.frames[-1], seq=192))  # New readback of old activity.
        self.tick_at(progress + 1799)
        self.assertEqual(self.observation()['progress_at'], progress)
        self.tick_at(progress + 1800)
        self.assertEqual(self.assert_timeout_receipt()['progress_at'], progress)

    def test_running_unknown_and_actual_recent_activity_do_not_idle_timeout(self):
        progress = self.idle_history()
        for telemetry in ({'thinking': True}, {'backgroundTaskCount': 1}, {'backgroundTaskCount': None},
                          {'backgroundTaskCount': False}, {'active': None}, {'thinking': None}):
            with self.subTest(telemetry=telemetry):
                self.session.update(active=True, thinking=False, backgroundTaskCount=0)
                self.session.update(telemetry)
                self.tick_at(progress + 3600)
                self.assertIn(self.observation()['status'], ('executing', 'telemetry_unknown'))
                self.assertEqual(self.boxes(), [])
        self.session.pop('backgroundTaskCount')
        self.tick_at(progress + 3600)
        self.assertEqual(self.observation()['status'], 'telemetry_unknown')
        self.session.update(active=True, thinking=False, backgroundTaskCount=0)
        self.session['lastActivityAt'] = (progress + 3700) * 1000
        self.tick_at(progress + 5499)
        self.assertEqual((self.observation()['progress_at'], self.observation()['healthy_at']),
                         (progress + 3700, progress + 3600))
        self.assertEqual(self.boxes(), [])
        self.tick_at(progress + 5500)
        self.assert_timeout_receipt()

    def test_unavailable_new_sample_cannot_reuse_historical_idle(self):
        progress = self.idle_history()
        self.tick_at(progress + 1799)
        self.assertEqual(self.observation()['status'], 'idle_without_result')
        with mock.patch.object(self.client, 'get', side_effect=hapi.HapiError('offline')):
            self.tick_at(progress + 1800)
        self.assertEqual(self.observation()['status'], 'telemetry_unknown')
        self.assertEqual(self.boxes(), [])
        self.tick_at(progress + 1800)
        self.assert_timeout_receipt()

    def test_legal_terminal_commit_wins_over_concurrent_idle_timeout(self):
        progress = self.idle_history()
        original = review.collect_result
        def race(path, current, client, **kwargs):
            self.assertIsNone(original(path, current, client, **kwargs))
            self.complete_file()
            for item in self.frames[-2:]:
                item['createdAt'] = (progress + 1800) * 1000
            winner = original(path, current, client, artifacts=kwargs['artifacts'])
            self.assertEqual(winner['state'], 'completed')
            return None
        with mock.patch.object(review, 'collect_result', side_effect=race):
            self.tick_at(progress + 1800)
        self.assertEqual(journal.operation(self.path, self.ident)['state'], 'completed')
        self.assertEqual(review.record(self.path, 'org/repo', 7)['state'], 'reviewed')
        self.assertEqual(self.events(journal.REVIEW_TIMEOUT_REASON), [])
        self.assertEqual(self.boxes()[0]['state'], 'pending')

    def test_timeout_rechecks_review_binding_and_current_caller_after_result_attempt(self):
        progress = self.idle_history()
        original = review.collect_result
        item_epoch = journal.operation(self.path, self.ident)['owner_epoch']
        for change, restore in (
                ("INSERT INTO holds VALUES ('org/repo#71','owner',1,1,1,'park')", 'DELETE FROM holds'),
                ("UPDATE owner_slots SET status='held'", "UPDATE owner_slots SET status='ready'"),
                ("UPDATE owner_slots SET owner_epoch=2,current_hapi_session_id='successor'",
                 "UPDATE owner_slots SET owner_epoch=1,current_hapi_session_id='owner-session'"),
                (f"UPDATE owner_epochs SET owner_epoch={item_epoch + 1} WHERE work_item_id LIKE 'review:%'",
                 f"UPDATE owner_epochs SET owner_epoch={item_epoch} WHERE work_item_id LIKE 'review:%'"),
                ("UPDATE bindings SET mode='linked_history' WHERE session_id='review-session'",
                 "UPDATE bindings SET mode='managed' WHERE session_id='review-session'"),
                ("UPDATE reviews SET reviewed_head='other-head'", f"UPDATE reviews SET reviewed_head='{HEAD}'"),
                ("INSERT INTO task_lifecycle(task_ref,terminal_state) VALUES ('org/repo#71','closed')", 'DELETE FROM task_lifecycle')):
            with self.subTest(change=change):
                def changed(*args, **kwargs):
                    result = original(*args, **kwargs)
                    with journal.transaction(self.path) as conn:
                        conn.execute(change)
                    return result
                with mock.patch.object(review, 'collect_result', side_effect=changed):
                    self.tick_at(progress + 1800)
                self.assertEqual(journal.operation(self.path, self.ident)['state'], 'running')
                self.assertEqual(self.boxes(), [])
                self.assertEqual(self.events(journal.REVIEW_TIMEOUT_REASON), [])
                with journal.transaction(self.path) as conn:
                    conn.execute(restore)
        self.tick_at(progress + 1800)
        self.assert_timeout_receipt()

    def test_timeout_receipt_repair_and_same_head_compensation_never_deliver(self):
        progress = self.idle_history()
        self.tick_at(progress + 1800)
        failure = self.assert_timeout_receipt()
        plan = dict(review.record(self.path, 'org/repo', 7), author_operation_id='author')
        op = journal.operation(self.path, self.ident)
        with mock.patch.object(hapi.time, 'time', return_value=progress + 1801):
            task_lifecycle.observe(self.path, TASK, 'open')
            for state in ('absent', 'pending', 'queued', 'unknown', 'failed', 'invoked', 'stale_evidence'):
                with self.subTest(state=state), journal.transaction(self.path) as conn:
                    if state == 'absent':
                        conn.execute('DELETE FROM worker_outbox WHERE operation_id=?', (self.ident,))
                    else:
                        conn.execute("UPDATE worker_outbox SET state=?,target_hapi_session_id='owner-session' WHERE operation_id=?", (state, self.ident))
                self.assertEqual(sweep.reviews(self.path, self.client, None, set(), {('org/repo', 7): plan}), [])
                self.assertIsNone(sweep.completion(self.path, op, self.client, None, set()))
                for event in (f'sweep:review:org/repo:7:{HEAD}', 'sweep:completion:' + self.ident):
                    self.assertEqual(owner.sweep_wake(self.path, TASK, event, 'duplicate', self.client)['status'], 'duplicate')
                owner.sweep_worker_outbox(self.path, self.client)
                hapi.reconcile_delivering(self.path, self.client, now=progress + 1801)
                self.assertEqual(owner.flush_worker(self.path, self.ident, self.client)['status'], 'stale_evidence')
                self.assertEqual(self.assert_timeout_receipt(), failure)
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_inputs').fetchone()[0], 0)
        self.client.post.assert_not_called()
        self.client.post_with_raw.assert_called_once()  # Only the original dispatch spawned.

    def test_already_reserved_same_head_compensation_is_fenced_after_timeout(self):
        progress = self.idle_history()
        event = f'sweep:review:org/repo:7:{HEAD}'
        with journal.transaction(self.path) as conn:
            owner._input(conn, TASK, 1, None, None, {'input_id': event, 'source': 'control',
                'source_event_id': event, 'text': 'compensation', 'payload_sha256': hapi.digest('compensation')}, False)
        self.tick_at(progress + 1800)
        owner.sweep_ready_inputs(self.path, self.client)
        with closing(journal.connect(self.path)) as conn:
            row = conn.execute('SELECT * FROM owner_inputs WHERE source_event_id=?', (event,)).fetchone()
            self.assertIsNone(row['invoked_at'])
            self.assertEqual(row['state'], 'accepted')
        blocked, = self.events('delivery_blocked')
        self.assertEqual(blocked['payload']['reason'], 'formal_review_result_outbox')
        self.client.post.assert_not_called()

    def test_timeout_alert_lost_receipt_is_only_reconciled_even_after_hold_epoch(self):
        progress = self.idle_history()
        self.tick_at(progress + 1800)
        remote, posts = [], []
        def send(repo, issue, body, **kwargs):
            posts.append({'id': 99, 'body': body})
            raise OSError('fixture lost comment acknowledgement')
        with mock.patch.object(message.gh_send, 'side_effect', send), mock.patch('bridge.issue_tree.api', side_effect=lambda *a, **kw: remote):
            owner.sweep_liveness(self.path)
            owner.sweep_liveness(self.path)
            self.assertEqual(len(posts), 1)
            self.assertTrue(message.verify(posts[0]['body'])['valid'])
            journal.set_hold(self.path, TASK, 'owner', True, 1, 'park')
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE owner_slots SET owner_epoch=2,current_hapi_session_id='successor'")
            remote.extend(posts)
            owner.sweep_liveness(self.path)
            owner.sweep_liveness(self.path)
        alert, = self.events('owner_liveness_alert')
        with closing(journal.connect(self.path)) as conn:
            receipt, = conn.execute('SELECT * FROM messages_out WHERE op=?', (alert['event_id'],)).fetchall()
            self.assertEqual(receipt['comment_id'], '99')
        self.assertEqual(len(posts), 1)
        self.client.post.assert_not_called()

    def test_timeout_alert_rechecks_identity_at_reservation_and_hold_at_send(self):
        progress = self.idle_history()
        self.tick_at(progress + 1800)
        original = message.send
        def replaced(*args, **kwargs):
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE owner_slots SET owner_epoch=2,current_hapi_session_id='successor'")
            return original(*args, **kwargs)
        with mock.patch.object(message, 'send', side_effect=replaced):
            owner.sweep_liveness(self.path)
        alert, = self.events('owner_liveness_alert')
        with journal.transaction(self.path) as conn:
            self.assertIsNone(conn.execute('SELECT 1 FROM messages_out WHERE op=?', (alert['event_id'],)).fetchone())
            conn.execute("UPDATE owner_slots SET owner_epoch=1,current_hapi_session_id='owner-session'")
        message.gh_send.assert_not_called()
        sign = message.sign
        def held(*args, **kwargs):
            result = sign(*args, **kwargs)
            journal.set_hold(self.path, TASK, 'owner', True, 1, 'park')
            return result
        with mock.patch.object(message, 'sign', side_effect=held):
            owner.sweep_liveness(self.path)
        with mock.patch.object(message, 'reconcile_comment', return_value={'status': 'unknown'}) as reconcile:
            owner.sweep_liveness(self.path)
        reconcile.assert_called_once()
        message.gh_send.assert_not_called()
        self.client.post.assert_not_called()

    def test_timeout_without_safe_audience_is_visible_without_owner_slot(self):
        progress = self.idle_history()
        self.tick_at(progress + 1800)
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM owner_slots WHERE task_ref=?', (TASK,))
        owner.sweep_liveness(self.path)
        owner.sweep_liveness(self.path)
        result = owner.inspect(self.path, {'task_ref': TASK})
        self.assertEqual(result['status'], 'absent')
        timeout, = [event for event in result['events'] if event['kind'] == journal.REVIEW_TIMEOUT_REASON]
        alert, = [event for event in result['events'] if event['kind'] == 'owner_liveness_alert']
        self.assertEqual(timeout['payload']['operation_id'], self.ident)
        self.assertTrue(alert['payload']['operator_only'])
        message.gh_send.assert_not_called()
        self.client.post.assert_not_called()

    def assert_unaccepted_review(self):
        daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.command('await', timeout=0)['status'], 'timeout')
        self.assertEqual(self.report()['error_code'], 'review_result_unproven')
        self.assertEqual(review.record(self.path, 'org/repo', 7)['state'], 'dispatched')
        self.assertIn(journal.operation(self.path, self.ident)['state'], journal.LIVE_STATES)
        self.assertEqual(self.boxes(), [])
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_events WHERE event_id=? AND kind='worker_result'",
                                          ('worker:' + self.ident,)).fetchone()[0], 0)
        self.assertEqual(self.request('task.review', {'command': 'apply', 'repo': 'org/repo', 'pr': 7})['status'], 'failed')
        self.publish.assert_not_called()

    def test_ready_and_result_without_active_turn_are_not_final(self):
        self.complete_file()
        self.frames[1]['content']['content'] = {'type': 'ready'}
        for active in (True, False):
            with self.subTest(active=active):
                self.session['active'] = active
                self.assert_unaccepted_review()

    def test_missing_background_count_is_not_final(self):
        self.complete_file()
        del self.session['backgroundTaskCount']
        self.assert_unaccepted_review()
        self.session['backgroundTaskCount'] = None
        self.assert_unaccepted_review()

    def test_terminal_turn_does_not_accept_incomplete_review(self):
        text = self.complete_file()
        for incomplete in (text.split('## 验证执行情况')[0],
                           text.replace('fixture checks', ''),
                           text.replace('fixture checks', '### 执行命令与结果')):
            with self.subTest(artifact=incomplete):
                self.file.write_bytes(incomplete.encode())
                self.assert_unaccepted_review()

    def test_terminal_turn_requires_exact_verdict(self):
        text = self.complete_file()
        for verdict in ('通过与否待确认', '通过 | 有阻断意见', '未通过', '通过\r\n- 结论：有阻断意见'):
            with self.subTest(verdict=verdict):
                self.file.write_bytes(text.replace('结论：通过', '结论：' + verdict).encode())
                self.assert_unaccepted_review()

    def test_apply_rechecks_completeness_even_for_matching_old_accepted_hash(self):
        text = self.complete_file()
        daemon._sweep_worker_results(self.path, self.client)
        # Simulate an older header-only acceptance, with consistent persisted
        # artifact SHA and receipts. Apply must still refuse to publish it.
        header = text.split('## 验证执行情况')[0]
        self.file.write_bytes(header.encode())
        op = journal.operation(self.path, self.ident)
        refs = json.loads(op['evidence_refs'])
        accepted = next(ref for ref in refs if ref['type'] == 'review-result/v1')
        accepted['artifact_sha256'] = hashlib.sha256(header.encode()).hexdigest()
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE operations SET evidence_refs=? WHERE operation_id=?',
                         (json.dumps(refs), self.ident))
            for table, key, value in (('worker_outbox', 'operation_id', self.ident),
                                      ('owner_events', 'event_id', 'worker:' + self.ident)):
                payload = json.loads(conn.execute(f'SELECT payload_json FROM {table} WHERE {key}=?', (value,)).fetchone()[0])
                payload['evidence_refs'] = refs
                conn.execute(f'UPDATE {table} SET payload_json=? WHERE {key}=?', (json.dumps(payload), value))
        before = journal.operation(self.path, self.ident)
        result = self.request('task.review', {'command': 'apply', 'repo': 'org/repo', 'pr': 7})
        self.assertEqual(result['status'], 'failed', result)
        self.assertEqual(result['error_code'], 'review_artifact_mismatch')
        self.publish.assert_not_called()
        self.assertEqual(journal.operation(self.path, self.ident), before)
        self.assertEqual(review.record(self.path, 'org/repo', 7)['state'], 'reviewed')

    def test_apply_cannot_override_a_blocking_verdict_to_approve(self):
        text = self.complete_file()
        self.file.write_bytes(text.replace('结论：通过', '结论：有阻断意见').replace('## 发现\r\n无', '## 发现\r\nfixture blocker').encode())
        self.assertEqual(self.command('await', timeout=0)['status'], 'completed')
        result = self.request('task.review', {'command': 'apply', 'repo': 'org/repo', 'pr': 7, 'verdict': 'approved'})
        self.assertEqual(result['status'], 'failed')
        self.publish.assert_not_called()
        self.assertEqual(self.command('apply')['state'], 'changes_requested')
        self.assertEqual(self.publish.call_args.args[3], 'REQUEST_CHANGES')

    def test_terminal_artifact_association_survives_readback_and_rejects_mismatch(self):
        text = self.complete_file()
        op = journal.operation(self.path, self.ident)
        terminal = hapi.review_terminal_evidence(op, hapi.operation_observation(self.client, op))
        self.assertIsNotNone(terminal)
        daemon._sweep_worker_results(self.path, self.client)
        op = journal.operation(self.path, self.ident)
        plan = review.record(self.path, 'org/repo', 7)
        accepted = review.accepted_artifact(plan, op)
        self.assertEqual((accepted['terminal_sha256'], accepted['terminal_seq']),
                         (terminal['terminal_sha256'], self.frames[-1]['seq']))
        self.assertEqual((accepted['artifact_sha256'], accepted['local_id'], accepted['reviewed_head'], accepted['round']),
                         (hashlib.sha256(text.encode()).hexdigest(), op['local_id'], HEAD, 1))
        refs = json.loads(op['evidence_refs'])
        with closing(journal.connect(self.path)) as conn:
            receipt = json.loads(conn.execute('SELECT payload_json FROM owner_events WHERE event_id=?',
                                              ('worker:' + self.ident,)).fetchone()[0])
        self.assertEqual(receipt['evidence_refs'], refs)
        self.assertEqual(json.loads(self.boxes()[0]['payload_json'])['evidence_refs'], refs)
        # Neither a different ending digest nor a different artifact with a
        # matching replacement digest in the operation belongs to that receipt.
        for key, value, readback in (
                ('terminal_sha256', 'f' * 64, text),
                ('artifact_sha256', hashlib.sha256((text + 'changed').encode()).hexdigest(), text + 'changed'),
                ('round', 2, text), ('local_id', 'other-dispatch', text)):
            with self.subTest(field=key):
                self.assertNotEqual(accepted[key], value)
                altered = [dict(ref, **{key: value}) if ref == accepted else ref for ref in refs]
                self.file.write_bytes(readback.encode())
                with journal.transaction(self.path) as conn:
                    conn.execute('UPDATE operations SET evidence_refs=? WHERE operation_id=?',
                                 (json.dumps(altered), self.ident))
                result = self.request('task.review', {'command': 'apply', 'repo': 'org/repo', 'pr': 7})
                self.assertEqual(result['status'], 'failed', result)
                self.assertEqual(result['error_code'], 'review_artifact_mismatch')
                self.assertEqual(self.command('await', timeout=0)['status'], 'timeout')
                self.publish.assert_not_called()
        self.file.write_bytes(text.encode())
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE operations SET evidence_refs=? WHERE operation_id=?',
                         (op['evidence_refs'], self.ident))
        with mock.patch.object(self.client, 'get', side_effect=hapi.HapiError('review session gone')) as read:
            self.assertEqual(self.command('await', timeout=0)['status'], 'completed')
            self.assertEqual(self.command('apply')['state'], 'approved')
            read.assert_not_called()
        self.publish.assert_called_once()

    def test_terminal_changes_while_helper_reads_do_not_accept(self):
        self.complete_file()
        old_result = self.frames[-1]['content']['content']['result']
        def helper(action, params):
            result = self.helper(action, params)
            self.frames[-1]['content']['content']['result'] = 'another terminal observation'
            return result
        with mock.patch.object(daemon, '_git_helper', side_effect=helper):
            daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.boxes(), [])
        self.assertEqual(review.record(self.path, 'org/repo', 7)['state'], 'dispatched')
        self.assertIn(journal.operation(self.path, self.ident)['state'], journal.LIVE_STATES)
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_events WHERE event_id=?',
                                          ('worker:' + self.ident,)).fetchone()[0], 0)
        self.frames[-1]['content']['content']['result'] = old_result
        self.assertEqual(self.command('await', timeout=0)['status'], 'completed')
        self.assertEqual(self.command('apply')['state'], 'approved')

    def test_pending_review_unknown_publish_is_not_replayed_by_concurrent_apply_or_retry(self):
        self.complete_file()
        self.assertEqual(self.command('await', timeout=0)['status'], 'completed')
        started, release = threading.Event(), threading.Event()
        attempts, receipts = [], []
        tag = f'DeepSeek V4.1 Flash · 第 1 轮 · {HEAD} · {self.ident}'

        def lost_ack(repo, state, body, event, runner=None):
            self.assertEqual((repo, state['head_sha'], event), ('org/repo', HEAD, 'APPROVE'))
            self.assertIn(f'<!-- cocodb-bridge-review:{tag} -->', body)
            attempts.append({'id': 42, 'body': body, 'commit_id': HEAD, 'state': 'APPROVED'})
            started.set()
            self.assertTrue(release.wait(5))
            raise RuntimeError('review publish acknowledgement lost')

        def find(repo, pr, run_tag, runner=None):
            self.assertEqual((repo, pr, run_tag), ('org/repo', 7, tag))
            return receipts[0] if receipts else None

        self.publish.side_effect = lost_ack
        apply_args = {'command': 'apply', 'repo': 'org/repo', 'pr': 7}
        with mock.patch.object(review, 'find_review', side_effect=find):
            with ThreadPoolExecutor(max_workers=2) as pool:
                first = pool.submit(self.request, 'task.review', apply_args)
                try:
                    self.assertTrue(started.wait(5))
                    self.assertEqual(review.record(self.path, 'org/repo', 7)['pending_review'], '1|APPROVE')
                    other = pool.submit(self.request, 'task.review', apply_args)
                    blocked = other.result(timeout=5)
                    self.assertEqual((blocked['status'], blocked['result']['exit_code']), ('ok', 4))
                    self.assertIn('review publication receipt is unresolved', blocked['result']['stderr'])
                finally:
                    release.set()
                self.assertEqual(first.result(timeout=10)['status'], 'failed')
            for _ in range(2):
                daemon._sweep_worker_results(self.path, self.client)
                blocked = self.request('task.review', apply_args)
                self.assertEqual((blocked['status'], blocked['result']['exit_code']), ('ok', 4))
                self.assertIn('review publication receipt is unresolved', blocked['result']['stderr'])
                self.assertEqual(review.record(self.path, 'org/repo', 7)['pending_review'], '1|APPROVE')
                self.assertEqual(review.record(self.path, 'org/repo', 7)['state'], 'reviewed')
            self.publish.assert_called_once()
            self.assertEqual(len(attempts), 1)
            receipts.append(attempts[0])
            applied = self.command('apply')
            self.assertEqual((applied['state'], applied['pending_review'], applied['review_comment_id']),
                             ('approved', None, '42'))
            self.assertEqual(self.command('apply')['state'], 'approved')
            self.publish.assert_called_once()

    def test_partial_header_then_real_interface_acceptance_and_tamper(self):
        self.file.write_text(f'- 审阅对象：{HEAD} → main\n- 结论：通过\n')
        self.frames.append({'seq': 2, 'content': {'role': 'agent', 'content': {'type': 'ready'}}})
        daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.command('await', timeout=0)['status'], 'timeout')
        self.assertEqual(self.report()['error_code'], 'review_result_unproven')
        self.assertEqual(self.boxes(), [])
        self.session['thinking'] = True
        daemon._sweep_worker_results(self.path, self.client)
        text = self.complete_file()
        daemon._sweep_worker_results(self.path, self.client)
        plan = review.record(self.path, 'org/repo', 7)
        op = journal.operation(self.path, self.ident)
        self.assertIsNone(op['native_session_id'])
        self.assertEqual((plan['state'], op['state']), ('reviewed', 'completed'))
        self.assertEqual(review.accepted_artifact(plan, op)['artifact_sha256'], hashlib.sha256(text.encode()).hexdigest())
        self.assertEqual(self.command('await', timeout=0)['status'], 'completed')
        unavailable = mock.Mock(side_effect=ValueError('HAPI unavailable'))
        response = daemon.handle_request(json.dumps({'schema_version': daemon_client.SCHEMA, 'action': 'task.review',
            'params': {'command': 'await', 'repo': 'org/repo', 'pr': 7, 'timeout': 0}, 'auth': self.auth}).encode(),
            'owner', path=self.path, client_factory=unavailable)
        self.assertEqual(response['result']['result']['status'], 'completed')
        unavailable.assert_not_called()
        self.assertEqual(self.report()['error_code'], 'stale_worker')
        self.assertEqual(len(self.boxes()), 1)
        self.file.write_bytes((text + 'tampered').encode())
        result = self.request('task.review', {'command': 'apply', 'repo': 'org/repo', 'pr': 7})
        self.assertEqual(result['error_code'], 'review_artifact_mismatch')
        self.publish.assert_not_called()
        self.file.write_bytes(text.encode())
        self.assertEqual(self.command('apply')['state'], 'approved')
        self.publish.assert_called_once()
        self.assertEqual(len([p for p in self.posts if p[0].endswith('/owner-session/messages')]), 1)

    def test_authenticated_rpc_and_await_race_commit_one_result(self):
        self.complete_file()
        barrier = threading.Barrier(2, timeout=5)
        def helper(action, params):
            result = self.helper(action, params)
            if params['field'] == 'review':
                barrier.wait()
            return result
        with mock.patch.object(daemon, '_git_helper', side_effect=helper), ThreadPoolExecutor(max_workers=2) as pool:
            rpc = pool.submit(self.report)
            awaited = pool.submit(self.command, 'await', timeout=0)
            self.assertEqual(rpc.result(timeout=10)['status'], 'ok')
            self.assertEqual(awaited.result(timeout=10)['status'], 'completed')
        daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.report()['error_code'], 'stale_worker')
        self.assertEqual(len(self.boxes()), 1)
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_events WHERE event_id=? AND kind='worker_result'", ('worker:' + self.ident,)).fetchone()[0], 1)
        self.assertEqual(len([p for p in self.posts if p[0].endswith('/owner-session/messages')]), 1)

    def test_replaced_review_cannot_fall_through_to_legacy_result(self):
        self.complete_file()
        def replace(action, params):
            value = self.helper(action, params)
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE reviews SET work_item_id='review:7:r2:replacement',operation_id=NULL,state='planned',round=2")
            return value
        with mock.patch.object(daemon, '_git_helper', side_effect=replace):
            daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.boxes(), [])
        self.assertEqual(journal.operation(self.path, self.ident)['state'], 'running')
        self.assertEqual(self.report()['error_code'], 'review_result_unproven')
        self.assertEqual(hapi.finalize_worker_exit(self.path, self.ident, {'completed': True, 'assistant_text': 'legacy'}, {'active': False})['state'], 'running')

    def test_complete_file_without_exact_terminal_turn_or_head_is_not_accepted(self):
        text = self.complete_file()
        terminal = self.frames.pop()
        self.frames.append({'seq': terminal['seq'], 'content': {'role': 'agent', 'content': {'type': 'ready'}}})
        daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.boxes(), [])
        self.frames[-1] = terminal
        local_id = self.frames[0]['localId']
        self.frames[0]['localId'] = 'other-dispatch'
        daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.boxes(), [])
        self.frames[0]['localId'] = local_id
        self.file.write_bytes(text.replace(HEAD, 'b'*40).encode())
        daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.boxes(), [])
        self.file.write_bytes(text.encode())
        daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(len(self.boxes()), 1)

    def test_old_no_notice_review_with_exact_association_enters_same_collector(self):
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM owner_events WHERE event_id=?', ('review-dispatch:' + self.ident,))
        self.complete_file()
        daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(review.record(self.path, 'org/repo', 7)['state'], 'reviewed')
        self.assertEqual(len(self.boxes()), 1)
        with closing(journal.connect(self.path)) as conn:
            self.assertIsNone(hapi.result_notice_record(conn, self.ident))

    def test_hold_and_caller_epoch_are_rechecked_after_helper_read(self):
        self.complete_file()
        def hold(action, params):
            value = self.helper(action, params)
            journal.set_hold(self.path, TASK, 'owner', True, 1, 'park')
            return value
        with mock.patch.object(daemon, '_git_helper', side_effect=hold):
            daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.boxes(), [])
        self.assertEqual(journal.operation(self.path, self.ident)['state'], 'running')
        journal.set_hold(self.path, TASK, 'owner', False, 2, 'resume')
        def replace_owner(action, params):
            value = self.helper(action, params)
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE owner_slots SET owner_epoch=2,current_hapi_session_id='successor'")
            return value
        with mock.patch.object(daemon, '_git_helper', side_effect=replace_owner):
            daemon._sweep_worker_results(self.path, self.client)
        self.assertEqual(self.boxes()[0]['state'], 'stale_evidence')
        self.assertEqual(journal.operation(self.path, self.ident)['state'], 'completed')
        self.assertFalse(any(p[0].endswith('/owner-session/messages') or p[0].endswith('/successor/messages') for p in self.posts))

    def test_formal_review_outbox_excludes_hourly_compensation_in_every_receipt_state(self):
        self.complete_file()
        daemon._sweep_worker_results(self.path, self.client)
        task_lifecycle.observe(self.path, TASK, 'open')
        plan = dict(review.record(self.path, 'org/repo', 7), author_operation_id='author')
        op = journal.operation(self.path, self.ident)
        for state in ('pending', 'unknown', 'queued', 'invoked', 'stale_evidence'):
            with self.subTest(state=state), journal.transaction(self.path) as conn:
                conn.execute('UPDATE worker_outbox SET state=? WHERE operation_id=?', (state, self.ident))
            self.assertEqual(sweep.reviews(self.path, self.client, None, set(), {('org/repo', 7): plan}), [])
            self.assertIsNone(sweep.completion(self.path, op, self.client, None, set()))
            for event in (f'sweep:review:org/repo:7:{HEAD}', 'sweep:completion:' + self.ident):
                self.assertEqual(owner.sweep_wake(self.path, TASK, event, 'duplicate', self.client)['status'], 'duplicate')
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_inputs').fetchone()[0], 0)


class UnifiedLivenessTests(unittest.TestCase):
    def test_no_slot_and_unknown_terminal_delivery_have_visible_bounded_exit(self):
        with tempfile.TemporaryDirectory() as temporary, mock.patch.dict(os.environ, {}, clear=True):
            path = Path(temporary) / 'journal.sqlite'
            with journal.transaction(path) as conn:
                for ident, ref, kind in [('tool', 'org/repo#72', 'tool'), ('legacy', 'org/repo#73', 'worker'), ('unknown', 'unresolved-task', 'unknown-kind')]:
                    conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,machine_id,created_at,updated_at,kind,owner_epoch) "
                                 "VALUES (?,?,?,?,1,'delivering','fp','machine',1,1,?,0)", (ident, ident, ref, ident, kind))
                conn.execute("INSERT INTO work_items(task_ref,work_item_id,logical_key,title,created_at) VALUES ('org/repo#72','tool','tool','tool',1)")
                conn.execute('INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)', (TASK, 1, 'owner-session', 'native', 'owner', 'ready', 1, None))
                conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,machine_id,created_at,updated_at,owner_epoch,caller_owner_epoch,caller_hapi_session_id) "
                             "VALUES ('pending','pending',?,'issue:71',1,'running','fp','machine',1,1,0,1,'owner-session')", (TASK,))
            with mock.patch.object(journal.time, 'time', return_value=1):
                journal.finish_operation(path, 'pending', 'result_received', 'known result')
            with journal.transaction(path) as conn:
                conn.execute("UPDATE worker_outbox SET state='unknown' WHERE operation_id='pending'")
            posts = []
            def signed(repo, issue, body, **kwargs):
                posts.append((repo, issue, body))
                return len(posts)
            with mock.patch.dict(os.environ, {'COCODB_HMAC_KEY_FILE': 'fixture'}), mock.patch.object(message, 'read_key', return_value=b'k'*32), \
                    mock.patch.object(message, 'gh_send', side_effect=signed), mock.patch.object(owner.time, 'time', return_value=1801):
                client = mock.Mock()
                client.post.side_effect = lambda endpoint, body: {'indeterminateLocalIds': body['localIds']}
                daemon._sweep_worker_results(path, client)
                owner.sweep_worker_outbox(path, client)
                owner.sweep_liveness(path)
                owner.sweep_liveness(path)
                self.assertTrue(all(message.verify(body)['valid'] for _, _, body in posts))
                self.assertTrue(all(call.args[0].endswith('queued-state') for call in client.post.call_args_list))
            self.assertEqual({(repo, issue) for repo, issue, _ in posts}, {('org/repo', 72), ('org/repo', 71)})
            self.assertEqual(len(posts), 2)
            rows = {row['operation_id']: row for row in hapi.operations(path)}
            self.assertEqual(rows['pending']['liveness'][0]['worker']['trigger'], 'outbox_unknown')
            self.assertEqual(rows['unknown']['liveness'][0]['status'], 'needs-human')
            self.assertTrue(rows['unknown']['liveness'][0]['operator_only'])
            self.assertEqual(rows['unknown']['liveness'][0]['worker']['trigger'], 'unsupported_operation_kind')
            self.assertTrue(owner.inspect(path, {'task_ref': 'org/repo#73'})['events'][0]['payload']['operator_only'])
            self.assertEqual(rows['legacy']['state'], 'delivering')
            self.assertEqual(rows['pending']['state'], 'completed')
