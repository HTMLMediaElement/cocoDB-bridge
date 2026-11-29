"""Idle worker message observations must not finalize or deliver results."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bridge import hapi, journal


class WorkerResultObservedTests(unittest.TestCase):
    NOW = 2_000_000_000
    TEXT = 'unfinished worker reply: 结果'

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'journal.sqlite'
        self.session = {'id': 'session', 'active': True, 'thinking': False,
                        'backgroundTaskCount': 0, 'updatedAt': self.NOW - 300}
        self.message = {'type': 'message', 'message': self.TEXT}
        self.messages = [{'seq': 1, 'content': {'content': self.message}}]
        self.client = mock.Mock()
        self.client.safe.side_effect = lambda value: value
        self.client.get.side_effect = {
            '/api/sessions/session': {'session': self.session},
            '/api/sessions/session/messages': {'messages': self.messages},
        }.__getitem__

    def op(self, kind='worker'):
        with journal.transaction(self.path) as conn:
            conn.execute('''INSERT INTO operations
                (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,
                 machine_id,created_at,updated_at,hapi_session_id,kind,owner_epoch,caller_owner_epoch)
                VALUES ('op','slot','repo#1',?,1,'delivering','fp','machine',?,?,'session',?,7,6)''',
                (kind, self.NOW - 300, self.NOW - 300, kind))
        return journal.operation(self.path, 'op')

    def reconcile(self, offset=0):
        return hapi.reconcile_delivering(self.path, self.client, now=self.NOW + offset,
            timeout_seconds=10, zombie_idle_seconds=120, sample_interval_seconds=60,
            stale_ready_seconds=600)

    def observations(self):
        with journal.connect(self.path) as conn:
            return [dict(row) for row in conn.execute(
                "SELECT * FROM owner_events WHERE kind='worker_result_observed'")]

    def assert_outbox_empty(self):
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM worker_outbox').fetchone()[0], 0)

    def assert_no_observation(self, before, expected_sample):
        receipt = self.reconcile()
        self.assertEqual(receipt['converged'], [])
        samples = [(row['category'], row['confirmation']) for row in receipt['pending_confirmation']]
        self.assertEqual(samples, [expected_sample] if expected_sample else [])
        if expected_sample is None:
            self.assertEqual(len(receipt['skipped_active']), 1)
        else:
            before['last_error'] = ('delivering timeout: HAPI confirmed ' + expected_sample[1]
                                    if expected_sample[0] == 'no_session' else 'zombie_active: HAPI idle observation')
        self.assertEqual(self.observations(), [])
        self.assertEqual(journal.operation(self.path, 'op'), before)
        self.assert_outbox_empty()

    def test_idle_message_observed_once_without_finishing(self):
        before = self.op()
        first = self.reconcile()
        self.assertEqual(first['converged'], [])
        self.assertEqual(first['pending_confirmation'][0]['category'], 'zombie_active')
        events = self.observations()
        self.assertEqual(len(events), 1)
        event = events[0]
        self.assertEqual(event['event_id'], 'worker-result-observed:op')
        self.assertEqual(event['task_ref'], 'repo#1')
        self.assertEqual(event['owner_epoch'], 6)
        self.assertEqual(event['created_at'], self.NOW)
        self.assertEqual(json.loads(event['payload_json']), {
            'operation_id': 'op', 'assistant_text_sha256': hashlib.sha256(self.TEXT.encode('utf-8')).hexdigest(),
            'completed': False, 'frame': 'message', 'observed_at': self.NOW,
        })
        self.assertNotIn(self.TEXT, event['payload_json'])
        before['last_error'] = 'zombie_active: HAPI idle observation'
        self.assertEqual(journal.operation(self.path, 'op'), before)
        self.assert_outbox_empty()

        replay = self.reconcile(offset=1)
        self.assertEqual(replay['converged'], [])
        self.assertEqual(len(replay['pending_confirmation']), 1)
        self.assertEqual(self.observations(), events)
        self.assertEqual(journal.operation(self.path, 'op'), before)
        self.assert_outbox_empty()

    def test_confirmed_incomplete_message_still_times_out(self):
        self.op()
        self.assertEqual(self.reconcile()['converged'], [])
        events = self.observations()
        self.assertEqual(len(events), 1)
        receipt = self.reconcile(offset=60)
        self.assertEqual([(row['state'], row['category'], row['confirmation']) for row in receipt['converged']],
                         [('unknown', 'zombie_active', 'active_idle')])
        self.assertEqual(journal.operation(self.path, 'op')['state'], 'unknown')
        self.assertEqual(self.observations(), events)
        self.assert_outbox_empty()

    def test_owner_is_not_observed(self):
        before = self.op(kind='owner')  # No current role/epoch Owner slot exists.
        receipt = self.reconcile()
        self.assertEqual(receipt['converged'], [])
        self.assertEqual(receipt['pending_confirmation'], [])
        self.assertEqual(receipt['skipped_changed'][0]['operation_id'], 'op')
        self.assertEqual(self.observations(), [])
        self.assertEqual(journal.operation(self.path, 'op'), before)
        self.assert_outbox_empty()

    def test_empty_assistant_text_is_not_observed(self):
        self.message['message'] = ''
        self.assert_no_observation(self.op(), ('zombie_active', 'active_idle'))

    def test_completed_result_is_not_observed(self):
        self.messages.append({'seq': 2, 'content': {'content': {'type': 'ready'}}})
        self.assert_no_observation(self.op(), ('zombie_active', 'active_idle'))

    def test_absent_session_is_not_observed(self):
        self.client.get.side_effect = hapi.HapiError('not found', code='hapi_session_not_found')
        self.assert_no_observation(self.op(), ('no_session', 'absent'))

    def test_inactive_session_is_not_observed(self):
        self.session['active'] = False
        self.assert_no_observation(self.op(), ('no_session', 'inactive'))

    def test_thinking_session_is_not_observed(self):
        self.session['thinking'] = True
        self.assert_no_observation(self.op(), None)
