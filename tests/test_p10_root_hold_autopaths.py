"""Root hold excludes automatic recovery while formal continue remains usable."""
import os
import unittest
from unittest import mock

from bridge import hapi, journal, message, owner, poll
import test_p10_f3e_owner_fallback as fixtures
from test_p10_f3_quota import FakeHapi


class RootHoldAutomaticPathsTests(unittest.TestCase):
    setUp = fixtures.OwnerFallbackTests.setUp
    start = fixtures.OwnerFallbackTests.start
    actor = fixtures.OwnerFallbackTests.actor
    worker = fixtures.OwnerFallbackTests.worker
    ready = fixtures.OwnerFallbackTests.ready
    resolver = staticmethod(fixtures.OwnerFallbackTests.resolver)
    exhaust = fixtures.OwnerFallbackTests.exhaust

    def snapshot(self):
        tables = ('owner_slots', 'secondary_owner_slots', 'owner_instances', 'owner_epochs',
                  'owner_modes', 'owner_quota_queue', 'operations', 'worktree_leases', 'worker_outbox')
        with journal.connect(self.path) as conn:
            return {table: [dict(row) for row in conn.execute(f'SELECT * FROM {table}')]
                    for table in tables}

    def test_root_hold_blocks_all_automatic_owner_paths(self):
        for entrypoint in ('drain', 'failed_turn_upgrade', 'sweep_reconcile'):
            with self.subTest(entrypoint=entrypoint):
                self.path = self.root / (entrypoint + '.sqlite')
                self.client = FakeHapi()
                with mock.patch.dict(os.environ, {'COCODB_JOURNAL': str(self.path),
                        'COCODB_HUMAN': 'operator', 'COCODB_HMAC_KEY_FILE': str(self.root / 'key')}):
                    if not (self.root / 'key').exists():
                        message.init_key()
                    actor = self.actor(neon=True, ready=True)
                    ref, sid = actor['task_ref'], actor['hapi_session_id']
                    worker_id = self.worker(actor)
                    journal.finish_operation(self.path, worker_id, 'result_received', 'done', ['evidence:1'])
                    with journal.transaction(self.path) as conn:
                        slot = conn.execute('SELECT * FROM owner_slots').fetchone()
                        operation_id = slot['current_operation_id']
                        conn.execute("UPDATE operations SET state='running' WHERE operation_id=?", (operation_id,))
                        conn.execute("UPDATE owner_inputs SET state='queued'")
                        # Make the parent discoverable by the actual sweep.
                        conn.execute("INSERT INTO work_items(task_ref,work_item_id,logical_key,issue_number,title,created_at) VALUES (?,'owner','root',1,'root',1)", (ref,))
                    self.client.sessions[sid]['active'] = False
                    journal.set_hold(self.path, ref, 'owner', True, 1, 'park:1')
                    comments = [{'id': 10, 'body': 'Please keep the existing work',
                                 'user': {'login': 'operator', 'type': 'User'},
                                 'created_at': 'time', 'updated_at': 'time'}]

                    def api(endpoint, **kwargs):
                        return comments if endpoint.endswith('/comments') else {'state': 'open'}

                    before, spawns = self.snapshot(), list(self.client.spawns)
                    with mock.patch.object(self.client, 'post', wraps=self.client.post) as post, \
                         mock.patch('bridge.hapi.Client', return_value=self.client), \
                         mock.patch('bridge.issue_tree.api', side_effect=api):
                        if entrypoint == 'drain':
                            self.exhaust()
                            with mock.patch.object(owner, '_ensure_quota_fallback', wraps=owner._ensure_quota_fallback) as fallback:
                                self.assertEqual(owner.drain_quota_queue(self.path, self.client, self.resolver)['promoted'], [])
                                fallback.assert_not_called()
                        elif entrypoint == 'failed_turn_upgrade':
                            self.assertIsNone(owner.maybe_upgrade(self.path, ref, 'failed: owner_process_exited',
                                                                 self.client, self.resolver))
                        else:
                            swept = poll.sweep(self.path)
                            self.assertEqual(swept[0]['events'][0]['status'], 'held')
                            owner.reconcile_inputs(self.path, ref, self.client)
                            owner._reconcile_launch_exit(self.path, ref, self.client)
                            hapi.reconcile(self.path, operation_id, self.client)
                        post.assert_not_called()
                        self.assertEqual(self.client.spawns, spawns)
                        self.assertEqual(self.snapshot(), before)
                        with journal.connect(self.path) as conn:
                            self.assertTrue(journal.root_held(conn, ref))
                            if entrypoint == 'sweep_reconcile':
                                self.assertEqual(conn.execute("SELECT state FROM owner_inputs WHERE source_event_id='10'").fetchone()[0], 'held')

                        # A new authorized command uses real poll -> release -> resume.
                        comments.append({'id': 11, 'body': '@cocoDB-bot /agent continue',
                                         'user': {'login': 'operator', 'type': 'User'},
                                         'created_at': 'time', 'updated_at': 'time'})
                        with mock.patch('bridge.message.gh_send', return_value=101), \
                             mock.patch.object(owner, 'resolve', self.resolver):
                            resumed = poll.sweep(self.path)
                        with journal.connect(self.path) as conn:
                            self.assertFalse(journal.root_held(conn, ref))
                        continue_event = next(event for event in resumed[0]['events'] if event.get('action') == 'continue')
                        if entrypoint == 'drain':
                            self.assertEqual([spawn['agent'] for spawn in self.client.spawns], ['agy', 'claude'])
                            self.assertEqual(continue_event['owner_resume']['status'], 'unknown')
                            self.ready()
                            self.assertEqual(owner.resume(self.path, ref, self.client)['status'], 'delivered')
                        else:
                            self.assertEqual(continue_event['owner_resume']['status'], 'delivered', resumed)
                            self.assertTrue(post.called, 'normal delivery resumes after formal continue')
                        after = self.snapshot()
                        self.assertEqual(after['worktree_leases'], before['worktree_leases'])
                        # Takeover retargets the caller role; the completed Worker stays intact.
                        self.assertEqual({key: value for key, value in after['operations'][1].items() if key != 'caller_slot_role'},
                                         {key: value for key, value in before['operations'][1].items() if key != 'caller_slot_role'})
                        with journal.connect(self.path) as conn:
                            outbox = conn.execute('SELECT * FROM worker_outbox').fetchone()
                            self.assertEqual((outbox['local_id'], outbox['payload_json']),
                                             (before['worker_outbox'][0]['local_id'], before['worker_outbox'][0]['payload_json']))

    def test_automatic_upgrade_reasons_cannot_use_explicit_to_bypass_hold(self):
        actor = self.actor(neon=True, ready=True)
        journal.set_hold(self.path, actor['task_ref'], 'owner', True, 1, 'park:1')
        before = self.snapshot()
        for reason in (owner.AGY_FALLBACK_REASON, 'failed: spawn_failed', 'failed: owner_process_exited'):
            with self.subTest(reason=reason):
                self.assertIsNone(owner.maybe_upgrade(self.path, actor['task_ref'], reason,
                                                     self.client, self.resolver, explicit=True))
                self.assertEqual(self.snapshot(), before)

    def test_held_provisioning_launch_exit_waits_for_continue(self):
        actor = self.actor(neon=True)
        ref, sid = actor['task_ref'], actor['hapi_session_id']
        self.client.sessions[sid]['active'] = False
        self.client.sessions[sid]['messages'].append({'role': 'agent', 'content': {
            'type': 'event', 'data': {'type': 'message', 'message': 'Process exited unexpectedly 3 times in a row'}}})
        journal.set_hold(self.path, ref, 'owner', True, 1, 'park:1')
        before = self.snapshot()
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as get:
            owner._reconcile_launch_exit(self.path, ref, self.client)
            get.assert_not_called()
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        self.assertEqual(self.snapshot(), before)
        journal.set_hold(self.path, ref, 'owner', False, 2, 'continue:2')
        owner.drain_quota_queue(self.path, self.client, self.resolver)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT status FROM owner_slots').fetchone()[0], 'unknown')
            self.assertEqual(conn.execute("SELECT state FROM operations WHERE kind='owner'").fetchone()[0], 'spawn_failed')

    def test_generic_reconcile_preserves_held_stale_operation(self):
        actor = self.actor(neon=True, ready=True)
        with journal.connect(self.path) as conn:
            operation_id = conn.execute('SELECT current_operation_id FROM owner_slots').fetchone()[0]
        self.client.sessions[actor['hapi_session_id']]['active'] = False
        # The operation can predate the current epoch: root hold is task-wide.
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET state='spawn_unknown',owner_epoch=0 WHERE operation_id=?", (operation_id,))
        journal.set_hold(self.path, actor['task_ref'], 'owner', True, 1, 'park:1')
        for state in ('delivery_unknown', 'delivering', 'spawn_unknown'):
            with self.subTest(state=state):
                journal.update_operation(self.path, operation_id, state)
                before = self.snapshot()
                with mock.patch.object(self.client, 'get', wraps=self.client.get) as get, \
                     mock.patch.object(self.client, 'post', wraps=self.client.post) as post:
                    hapi.reconcile(self.path, operation_id, self.client)
                    get.assert_not_called()
                    post.assert_not_called()
                self.assertEqual(self.snapshot(), before)
        journal.set_hold(self.path, actor['task_ref'], 'owner', False, 2, 'continue:2')
        # Releasing a hold does not restore authority to the older generation.
        before = self.snapshot()
        with mock.patch.object(self.client, 'get', wraps=self.client.get) as get:
            self.assertEqual(hapi.reconcile(self.path, operation_id, self.client)['state'], 'spawn_unknown')
            get.assert_not_called()
        self.assertEqual(self.snapshot(), before)
