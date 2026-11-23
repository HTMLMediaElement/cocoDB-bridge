import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from bridge import hapi, journal, message, owner, poll, review, sweep, task_lifecycle


class Client:
    def __init__(self):
        self.messages = []
        self.thinking = False
        self.unknown = False

    def get(self, endpoint):
        return {"session": {"thinking": self.thinking}}

    def post(self, endpoint, payload):
        if endpoint.endswith('/queued-state'):
            return {"invokedLocalMessages": [{"localId": payload['localIds'][0], "invokedAt": 1}],
                    "queuedLocalIds": []}
        self.messages.append((endpoint, payload))
        if self.unknown:
            raise hapi.HapiError('timeout', unknown=True)
        return {"ok": True}


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'journal.sqlite'
        env = mock.patch.dict(os.environ, {'COCODB_HMAC_KEY_FILE': str(Path(self.temp.name) / 'key')}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        with journal.connect(self.path, write=True):
            pass
        self.client = Client()
        self.posts = []
        self.remote_reviews = []
        self.head = 'a' * 40
        self.pulls = []
        self.calls = []

    def runner(self, command, **kwargs):
        endpoint = command[2]
        self.calls.append(endpoint)
        if '--method' in command:
            self.posts.append((endpoint, json.loads(kwargs['input'])['body']))
            result = {'id': len(self.posts)}
        elif endpoint.endswith('/reviews'):
            result = [self.remote_reviews]
        elif '/pulls?' in endpoint:
            result = [self.pulls]
        elif '/pulls/' in endpoint:
            result = {'number': int(endpoint.rsplit('/', 1)[1]), 'state': 'open',
                      'head': {'sha': self.head, 'ref': 'agent/fix'}, 'base': {'ref': 'main'}}
        elif endpoint.endswith('/comments'):
            result = [[]]
        elif '/issues/' in endpoint:
            result = {'state': 'open'}
        else:
            self.fail(endpoint)
        return mock.Mock(returncode=0, stdout=json.dumps(result))

    def slot(self, task='a/b#7', role='owner'):
        with journal.connect(self.path, write=True) as conn:
            conn.execute(f"INSERT INTO {journal.slot_table(role)} "
                         "(task_ref,owner_epoch,current_hapi_session_id,current_native_session_id,status,updated_at) "
                         "VALUES (?,1,?,?,'ready',1)", (task, task + role, 'native'))

    def operation(self, ident='code', task='a/b#7', outcome='result_received', state='completed', role='owner', refs=()):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO operations
                (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,machine_id,
                 created_at,updated_at,kind,outcome,caller_owner_epoch,caller_hapi_session_id,caller_slot_role,
                 resolver_evidence_json,evidence_refs,hapi_session_id,resolved_model)
                VALUES (?,?,?,?,1,?,'fp','machine',1,1,'worker',?,1,?,?,?,?,'worker-session','sol')""",
                (ident, ident, task, 'item:' + ident, state, outcome, task + role, role,
                 json.dumps({'family': 'openai', 'runtime': 'codex'}), json.dumps(list(refs))))
        if state == 'completed' and outcome == 'result_received':
            journal.recover_completed(self.path, ident)
            with journal.connect(self.path, write=True) as conn:
                conn.execute("UPDATE worker_outbox SET state='invoked' WHERE operation_id=?", (ident,))
        return journal.operation(self.path, ident)

    def plan(self, task='a/b#7', pr=23, **values):
        author_id = values.pop('author_operation_id', 'code')
        return review.plan_record(self.path, {'repo': 'a/b', 'pr': pr, 'task_ref': task,
            'resolver_evidence_json': json.dumps({'review_author_operation_id': author_id}),
            'declared_author': 'sol', 'reviewed_head': self.head, **values})

    def run_sweep(self):
        return sweep.run(self.path, runner=self.runner, client=self.client)

    def rows(self, table):
        with journal.connect(self.path) as conn:
            return [dict(row) for row in conn.execute('SELECT * FROM ' + table)]

    def test_owner_initiates_review_with_full_author_identity_once_per_head(self):
        self.slot()
        self.operation()
        self.plan()
        with mock.patch('bridge.review.prepare') as prepare, mock.patch('bridge.review.dispatch_review') as dispatch:
            self.run_sweep()
            self.run_sweep()
            self.run_sweep()
        prepare.assert_not_called()
        dispatch.assert_not_called()
        self.assertEqual(len(self.client.messages), 1)
        prompt = self.rows('owner_inputs')[0]
        payload = json.loads(prompt['text'].split('\n', 1)[1])
        self.assertEqual(payload['author_operation_id'], 'code')
        self.assertEqual(payload['declared_author'], 'sol')
        self.assertIn('bin/cocodb-bridge-sa review prepare', self.rows('owner_inputs')[0]['text'])
        self.assertIn('--author-operation-id', self.rows('owner_inputs')[0]['text'])
        self.assertEqual(payload['author_operation']['resolved_model'], 'sol')
        self.assertEqual(payload['author_operation']['caller_owner_epoch'], 1)
        self.head = 'b' * 40
        self.run_sweep()
        self.assertEqual(len(self.client.messages), 2)
        self.assertEqual(len(self.rows('owner_inputs')), 2)

    def test_unknown_review_delivery_is_reconciled_without_reposting(self):
        self.slot()
        self.operation()
        self.plan()
        self.client.unknown = True
        self.run_sweep()
        self.client.unknown = False
        self.run_sweep()
        self.assertEqual(len(self.client.messages), 1)
        self.assertEqual(self.rows('owner_inputs')[0]['state'], 'invoked')

    def test_new_head_reconciles_previous_queued_wake_before_progressing(self):
        self.slot()
        self.operation()
        self.plan()
        self.run_sweep()
        self.head = 'b' * 40
        self.run_sweep()
        self.assertEqual(len(self.client.messages), 2)
        self.assertEqual(self.rows('owner_inputs')[0]['state'], 'invoked')

    def test_head_identity_survives_owner_replacement(self):
        self.slot()
        self.operation()
        self.plan()
        self.run_sweep()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE owner_slots SET owner_epoch=2,current_hapi_session_id='new'")
        self.run_sweep()
        self.assertEqual(len(self.client.messages), 1)

    def test_legacy_plan_recovers_unambiguous_code_worker(self):
        self.slot()
        self.operation()
        self.plan(author_operation_id=None)
        self.run_sweep()
        payload = json.loads(self.rows('owner_inputs')[0]['text'].split('\n', 1)[1])
        self.assertEqual(payload['author_operation_id'], 'code')
        self.assertEqual(payload['declared_author'], 'sol')

    def test_existing_current_head_review_and_live_reviewer_are_skipped(self):
        self.slot()
        self.operation()
        self.plan(state='approved')
        self.assertEqual(self.run_sweep(), [])
        review._update(self.path, 'a/b', 23, state='dispatched', operation_id='reviewer')
        self.operation('reviewer', state='running', outcome=None)
        self.assertEqual(self.run_sweep(), [])
        self.assertEqual(self.client.messages, [])

    def test_remote_current_head_verdict_is_respected(self):
        self.slot()
        self.operation()
        self.plan()
        self.remote_reviews = [{'commit_id': self.head, 'state': 'APPROVED'}]
        self.assertEqual(self.run_sweep(), [])
        self.remote_reviews[0]['commit_id'] = 'old'
        self.run_sweep()
        self.assertEqual(len(self.client.messages), 1)

    def test_review_file_ready_without_published_verdict_wakes_owner_to_finish(self):
        self.slot()
        self.operation()
        self.plan(state='reviewed')
        self.run_sweep()
        self.run_sweep()
        self.assertEqual(len(self.client.messages), 1)
        self.assertEqual(self.rows('owner_inputs')[0]['source'], 'control')

    def test_only_explicit_same_repository_evidence_is_adopted(self):
        self.slot()
        self.operation(refs=['https://github.com/a/b/pull/23', 'https://github.com/external/business/pull/1'])
        self.run_sweep()
        self.assertEqual(len(self.client.messages), 1)
        self.assertTrue(all('external' not in endpoint for endpoint in self.calls))
        self.assertEqual(self.rows('reviews'), [])

    def test_managed_branch_association_excludes_unrelated_and_fork_prs(self):
        self.slot()
        self.operation()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO worktree_leases
                (lease_id,repo_id,repo,worktree_path,branch,task_ref,work_item_id,operation_id,
                 actor_kind,owner_epoch,status,created_at,updated_at)
                VALUES ('lease','repo','a/b','/work','agent/fix','a/b#7','item:code','code','worker',1,'active',1,1)""")
        self.pulls = [{'number': pr, 'head': {'ref': branch, 'repo': {'full_name': repo}}}
                      for pr, branch, repo in [(23, 'agent/fix', 'a/b'), (24, 'other', 'a/b'),
                                                (25, 'agent/fix', 'fork/b')]]
        result = self.run_sweep()
        self.assertEqual([row['pr'] for row in result], [23])
        self.assertEqual(len(self.client.messages), 1)

    def test_review_failure_does_not_block_other_pr(self):
        self.slot()
        self.operation()
        self.plan()
        self.plan(pr=24)
        view = review.pr_view
        with mock.patch('bridge.review.pr_view', side_effect=lambda repo, pr, **kw:
                        (_ for _ in ()).throw(RuntimeError('broken PR')) if pr == 23 else view(repo, pr, **kw)):
            result = self.run_sweep()
        self.assertEqual(result[0]['error'], 'broken PR')
        self.assertEqual(result[1]['pr'], 24)
        self.assertEqual(len(self.client.messages), 1)

    def test_missing_outbox_and_native_result_are_repaired(self):
        self.slot()
        self.operation(outcome='finished_no_report', refs=['artifact'])
        with mock.patch('bridge.hapi.inspect', return_value={'completed': True, 'assistant_text': 'delivered'}):
            result = self.run_sweep()
        op = journal.operation(self.path, 'code')
        self.assertEqual(op['outcome'], 'result_received')
        self.assertEqual(op['result_summary_sha'], hashlib.sha256(b'delivered').hexdigest())
        box = self.rows('worker_outbox')[0]
        self.assertEqual(box['state'], 'queued')
        self.assertEqual(json.loads(box['payload_json'])['summary'], 'delivered')
        self.assertEqual(json.loads(box['payload_json'])['evidence_refs'], ['artifact'])
        self.assertEqual(result[0]['delivery']['status'], 'queued')
        self.run_sweep()
        self.run_sweep()
        self.assertEqual(len(self.client.messages), 1)
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.posts[0][0], 'repos/a/b/issues/7/comments')
        self.assertTrue(message.verify(self.posts[0][1])['valid'])
        self.assertEqual(len(self.rows('owner_events')), 1)

    def test_incomplete_native_result_is_not_fabricated_and_old_epoch_is_not_retargeted(self):
        self.slot()
        self.operation(outcome='finished_no_report')
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE operations SET caller_owner_epoch=0")
        with mock.patch('bridge.hapi.inspect', return_value={'completed': False, 'assistant_text': 'still working'}):
            self.run_sweep()
            self.run_sweep()
        self.assertEqual(journal.operation(self.path, 'code')['outcome'], 'finished_no_report')
        box = self.rows('worker_outbox')[0]
        self.assertEqual(box['state'], 'stale_evidence')
        self.assertIsNone(box['target_hapi_session_id'])
        self.assertEqual(self.client.messages, [])
        self.assertEqual(self.rows('owner_inputs'), [])
        self.assertEqual(self.posts, [])
        self.assertEqual(sweep.selected_operations(self.path), [])

    def test_received_result_from_old_owner_remains_historical_evidence(self):
        self.slot()
        self.operation()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE worker_outbox SET state='stale_evidence',owner_epoch=0,target_hapi_session_id='old'")
        self.run_sweep()
        self.run_sweep()
        self.assertEqual(self.client.messages, [])
        self.assertEqual(self.posts, [])
        self.assertEqual(sweep.selected_operations(self.path), [])
        self.assertEqual(self.rows('worker_outbox')[0]['target_hapi_session_id'], 'old')

    def test_pending_failed_and_unknown_outbox_use_original_local_id(self):
        self.slot()
        self.operation()
        journal.recover_completed(self.path, 'code')
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE worker_outbox SET state='failed'")
        self.client.unknown = True
        self.run_sweep()
        self.client.unknown = False
        self.run_sweep()
        self.assertEqual(len(self.client.messages), 1)
        self.assertEqual(self.client.messages[0][1]['localId'], 'cocodb-worker-code')
        self.assertEqual(self.rows('worker_outbox')[0]['state'], 'invoked')

    def test_two_queued_results_do_not_block_each_others_reconciliation(self):
        self.slot()
        self.operation('one')
        self.operation('two')
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE worker_outbox SET state='queued'")
        self.run_sweep()
        self.assertTrue(all(row['state'] == 'invoked' for row in self.rows('worker_outbox')))
        self.assertEqual(self.client.messages, [])

    def test_reminder_dedup_survives_intervening_comments(self):
        self.slot()
        self.operation(outcome='finished_no_report')
        with mock.patch('bridge.hapi.inspect', return_value={'completed': False, 'assistant_text': None}):
            self.run_sweep()
            message.send(self.path, 'a/b', 7, 'control', 'discussion', 'other',
                         sender=lambda *args: 'other')
            self.run_sweep()
        self.assertEqual(len(self.posts), 1)
        self.assertTrue(message.verify(self.posts[0][1])['valid'])

    def test_uncertain_signed_reminder_is_reconciled_without_reposting(self):
        self.slot()
        self.operation(outcome='finished_no_report')
        def uncertain(command, **kwargs):
            if command[2].endswith('/comments') and '--method' not in command:
                comments = [{'id': index + 1, 'body': body} for index, (_, body) in enumerate(self.posts)]
                return mock.Mock(returncode=0, stdout=json.dumps([comments]))
            result = self.runner(command, **kwargs)
            if '--method' in command:
                result.returncode = 1
            return result
        with mock.patch('bridge.hapi.inspect', return_value={'completed': False, 'assistant_text': None}):
            first = sweep.run(self.path, runner=uncertain, client=self.client)
            second = sweep.run(self.path, runner=uncertain, client=self.client)
        self.assertEqual(first[0]['reminder']['status'], 'unknown')
        self.assertEqual(second[0]['reminder']['status'], 'sent')
        self.assertEqual(len(self.posts), 1)

    def test_paused_and_active_work_never_receive_compensation(self):
        self.slot()
        self.operation(outcome='finished_no_report')
        self.plan()
        for condition in ('item_hold', 'root_hold', 'owner_held', 'thinking', 'live_worker', 'live_tool', 'paused'):
            with self.subTest(condition=condition):
                with journal.connect(self.path, write=True) as conn:
                    conn.execute('DELETE FROM holds')
                    conn.execute('DELETE FROM stale_issues')
                    conn.execute("DELETE FROM operations WHERE operation_id='live'")
                    conn.execute("UPDATE owner_slots SET status='ready'")
                self.client.thinking = condition == 'thinking'
                if condition.endswith('hold'):
                    journal.set_hold(self.path, 'a/b#7', 'owner' if condition == 'root_hold' else 'item:code', True, 1, condition)
                elif condition == 'owner_held':
                    with journal.connect(self.path, write=True) as conn:
                        conn.execute("UPDATE owner_slots SET status='held'")
                elif condition in ('live_worker', 'live_tool'):
                    self.operation('live', state='running', outcome=None)
                    if condition == 'live_tool':
                        with journal.connect(self.path, write=True) as conn:
                            conn.execute("UPDATE operations SET kind='tool' WHERE operation_id='live'")
                elif condition == 'paused':
                    with journal.connect(self.path, write=True) as conn:
                        conn.execute("INSERT INTO stale_issues VALUES ('a/b',7,1)")
                with mock.patch('bridge.hapi.inspect') as inspect:
                    self.assertEqual(self.run_sweep(), [])
                    inspect.assert_not_called()
                self.assertEqual(self.rows('worker_outbox'), [])
                self.assertEqual(self.rows('owner_inputs'), [])
                self.assertEqual(self.posts, [])

    def test_secondary_owner_receives_own_review_and_worker_result(self):
        self.slot()
        self.slot(role='secondary_owner')
        self.operation(role='secondary_owner')
        self.plan()
        self.run_sweep()
        self.assertIn('secondary_owner', self.client.messages[0][0])
        self.assertEqual(self.rows('owner_inputs')[0]['slot_role'], 'secondary_owner')

    def test_operation_failure_is_isolated_and_reminder_targets_registered_child(self):
        self.slot()
        self.slot('a/b#8')
        self.operation('bad', outcome='finished_no_report')
        self.operation('good', task='a/b#8', outcome='finished_no_report')
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE operations SET evidence_refs='broken' WHERE operation_id='bad'")
            conn.execute("INSERT INTO work_items (task_ref,work_item_id,logical_key,issue_number,title,created_at) "
                         "VALUES ('a/b#8','item:good','good',11,'Good',1)")
        with mock.patch('bridge.hapi.inspect', return_value={'completed': False, 'assistant_text': None}):
            result = self.run_sweep()
        self.assertIn('error', result[0])
        self.assertEqual(result[1]['operation_id'], 'good')
        self.assertEqual(self.posts[0][0], 'repos/a/b/issues/11/comments')
        self.assertTrue(all('business' not in endpoint for endpoint in self.calls))

    def test_poll_runs_compensation_after_commands_and_skips_failed_issue_poll(self):
        self.slot()
        self.operation(outcome='finished_no_report')
        self.plan()
        with mock.patch('bridge.poll.poll_commands', side_effect=RuntimeError('poll failed')), \
             mock.patch('bridge.sweep.hapi.Client', return_value=self.client):
            result = poll.sweep(self.path, runner=self.runner)
        self.assertEqual(result[0]['error'], 'poll failed')
        self.assertEqual(self.client.messages, [])
        self.assertEqual(self.posts, [])

    def test_terminal_task_and_primary_held_block_secondary_recovery(self):
        self.slot()
        self.slot(role='secondary_owner')
        self.operation(outcome='finished_no_report', role='secondary_owner')
        self.plan()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE owner_slots SET status='held'")
        self.assertEqual(self.run_sweep(), [])
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE owner_slots SET status='ready'")
        task_lifecycle.observe(self.path, 'a/b#7', 'closed')
        with mock.patch('bridge.hapi.inspect') as inspect:
            self.assertEqual(self.run_sweep(), [])
            inspect.assert_not_called()
        self.assertEqual(self.client.messages, [])
        self.assertEqual(self.posts, [])
        self.assertEqual(owner.sweep_wake(self.path, 'a/b#7', 'test', 'text', self.client)['status'], 'held')

    def test_closed_remote_task_blocks_recovery_and_reminders(self):
        self.slot()
        self.operation(outcome='finished_no_report')
        self.plan()
        with mock.patch('bridge.task_lifecycle.issue_tree.api', return_value={'state': 'closed'}), \
             mock.patch('bridge.hapi.inspect') as inspect:
            self.assertEqual(self.run_sweep(), [])
            inspect.assert_not_called()
        self.assertEqual(self.client.messages, [])
        self.assertEqual(self.posts, [])

    def test_stale_evidence_is_not_selected_even_with_unreceived_result(self):
        self.slot()
        self.operation(outcome='finished_no_report')
        journal.recover_completed(self.path, 'code')
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE worker_outbox SET state='stale_evidence'")
        with mock.patch('bridge.hapi.inspect') as inspect, \
             mock.patch('bridge.owner.flush_worker') as flush:
            for _ in range(3):
                self.assertEqual(self.run_sweep(), [])
            self.assertIsNone(sweep.completion(self.path, journal.operation(self.path, 'code'),
                                               self.client, self.runner, ()))
            inspect.assert_not_called()
            flush.assert_not_called()
        self.assertEqual(self.posts, [])

    def test_normal_outbox_delivery_does_not_remind(self):
        self.slot()
        self.operation()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("UPDATE worker_outbox SET state='pending'")
        self.run_sweep()
        self.run_sweep()
        self.assertEqual(self.rows('worker_outbox')[0]['state'], 'invoked')
        self.assertEqual(self.posts, [])
        self.assertEqual(sweep.selected_operations(self.path), [])

    def test_missing_outbox_for_received_result_reminds_once(self):
        self.slot()
        self.operation()
        with journal.connect(self.path, write=True) as conn:
            conn.execute('DELETE FROM worker_outbox')
        self.run_sweep()
        self.run_sweep()
        self.run_sweep()
        self.assertEqual(len(self.posts), 1)

    def test_poll_does_not_scan_historical_operations_or_closed_plans(self):
        self.slot()
        self.operation(refs=['https://github.com/a/b/pull/23'])
        self.plan(state='merged')
        self.operation('old', task='a/b#90')
        self.plan(pr=24, state='closed')
        self.assertEqual(poll.sweep(self.path, runner=self.runner), [])
        self.assertEqual(self.calls, [])

    def test_poll_checks_only_current_recovery_tasks(self):
        self.slot()
        self.operation(outcome='finished_no_report')
        self.operation('old', task='a/b#90')
        with mock.patch('bridge.poll.poll_commands', return_value=[]), \
             mock.patch('bridge.sweep.hapi.Client', return_value=self.client), \
             mock.patch('bridge.hapi.inspect', return_value={'completed': False}):
            poll.sweep(self.path, runner=self.runner)
        self.assertIn('repos/a/b/issues/7', self.calls)
        self.assertNotIn('repos/a/b/issues/90', self.calls)

    def test_empty_journal_does_not_require_hapi_configuration(self):
        self.assertEqual(sweep.run(self.path), [])


class SchemaTests(unittest.TestCase):
    def test_old_review_rows_remain_readable_without_migration_then_upgrade_safely(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'old.sqlite'
            old = journal.SCHEMA.replace(' author_operation_id TEXT,', '')
            with sqlite3.connect(path) as conn:
                conn.executescript(old)
                conn.execute("INSERT INTO reviews (repo,pr,task_ref,state,round,blocked,created_at,updated_at,declared_author) "
                             "VALUES ('a/b',23,'a/b#7','planned',1,0,1,1,'sol')")
                conn.execute('PRAGMA user_version=17')
            self.assertEqual(review.record(path, 'a/b', 23)['declared_author'], 'sol')
            with journal.connect(path) as conn:
                self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], 17)
                self.assertNotIn('author_operation_id', {row[1] for row in conn.execute('PRAGMA table_info(reviews)')})
                with self.assertRaises(sqlite3.OperationalError):
                    conn.execute("UPDATE reviews SET state='approved'")
            for _ in range(2):
                with journal.connect(path, write=True) as conn:
                    self.assertEqual(conn.execute('PRAGMA user_version').fetchone()[0], journal.SCHEMA_VERSION)
            self.assertNotIn('author_operation_id', review.record(path, 'a/b', 23))
            review._update(path, 'a/b', 23, resolver_evidence_json=json.dumps({'review_author_operation_id': 'code'}))
            record = review.record(path, 'a/b', 23)
            self.assertEqual(json.loads(record['resolver_evidence_json'])['review_author_operation_id'], 'code')
            self.assertEqual(journal.SCHEMA_VERSION, 19)
