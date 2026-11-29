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
