"""Bounded operator termination, timeout diagnostics and hook error contracts."""
from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bridge import bridge_daemon, cli, core_admin, daemon_client, gate, hapi, journal, owner, owner_hook, poll, quota

TASK = 'org/repo#1'


class TerminationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'journal.sqlite'
        wake = mock.patch.object(journal, '_wake_owner')
        wake.start()
        self.addCleanup(wake.stop)
        with journal.transaction(self.path):
            pass

    def write(self, sql, args=()):
        with journal.transaction(self.path) as conn:
            conn.execute(sql, args)

    def read(self, sql, args=()):
        with journal.connect(self.path) as conn:
            return [dict(row) for row in conn.execute(sql, args)]

    def op(self, ident='op', *, task=TASK, kind='worker', role='owner', state='delivering', error='', caller=4):
        self.write('''INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,
            request_fingerprint,machine_id,created_at,updated_at,hapi_session_id,kind,owner_epoch,
            caller_owner_epoch,caller_slot_role,caller_hapi_session_id,worker_credential_hash,
            worker_credential_issued_at,worker_process_marker,last_error)
            VALUES (?,?,?,?,1,?,'fp','machine',1,1,?,?,4,?,?,'owner-session','hash',1,'marker',?)''',
            (ident, ident, task, ident, state, ident + '-session', kind, caller, role, error))
        return journal.operation(self.path, ident)

    def slot(self, *, status='ready', epoch=4, role='owner'):
        self.write(f'INSERT OR REPLACE INTO {journal.slot_table(role)} VALUES (?,?,\'owner-session\',\'native\',\'owner-op\',?,1,NULL)',
                   (TASK, epoch, status))

    def lease(self, ident='op'):
        self.write('''INSERT INTO worktree_leases (lease_id,repo_id,repo,worktree_path,branch,task_ref,
            work_item_id,operation_id,actor_kind,owner_epoch,status,created_at,updated_at)
            VALUES (?,'repo','/repo',?,?,?, ?,?,'worker',4,'active',1,1)''',
            ('lease-' + ident, str(self.path.parent / ident), 'agent/' + ident, TASK, ident, ident))

    def terminate(self, ident='op', **options):
        return journal.operator_terminate_delivering(self.path, ident,
            **dict({'target_state': 'cancelled', 'reason': 'operator request', 'now': 10}, **options))

    def test_validation_does_not_mutate(self):
        before = self.op()
        self.op('owner', kind='owner')
        for ident, options, error in [('missing', {}, 'unknown operation_id'), ('owner', {}, 'operation_not_worker'),
                ('op', {'target_state': 'running'}, 'invalid target_state'), ('op', {'reason': '  '}, 'reason'),
                ('op', {'summary': '界' * 10923}, 'invalid summary'), ('op', {'expected_task_ref': 'other'}, 'operation_task_mismatch')]:
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                self.terminate(ident, **options)
        self.assertEqual(journal.operation(self.path, 'op'), before)
        self.assertEqual(self.read('SELECT * FROM owner_events'), [])

    def test_ready_receipt_cleanup_and_idempotence_are_single_operation(self):
        self.op(); self.op('other', state='cancelled'); self.slot(); self.lease()
        self.write("UPDATE operations SET finished_at=7 WHERE operation_id='op'")
        self.write("INSERT INTO worker_outbox (operation_id,task_ref,state) VALUES ('other',?,'stale_evidence')", (TASK,))
        self.write("INSERT INTO worker_outbox (operation_id,task_ref,state) VALUES ('op',?,'stale_evidence')", (TASK,))
        self.write("INSERT INTO owner_admission_intents VALUES (?,'owner','t','a','i','fp','{}','single_opus','claude','reserved',NULL,'op',1,90,3,1)", (TASK,))
        other = self.read("SELECT * FROM worker_outbox WHERE operation_id='other'")
        check = mock.Mock(side_effect=AssertionError('must retain without checking'))
        summary = '界' * 10922 + 'xx'
        with mock.patch.object(journal, '_retire_owner_slot', side_effect=AssertionError('slot retirement')):
            result = self.terminate(summary=summary, lease_clean_checker=check)
        check.assert_not_called()
        self.assertEqual((result['status'], result['mutated'], result['owner_notification'], result['lease_action'], result['lease_id']),
                         ('terminated', True, 'queued', 'retained', 'lease-op'))
        row = journal.operation(self.path, 'op')
        self.assertEqual((row['state'], row['finished_at'], row['updated_at'], row['last_error']), ('cancelled', 7, 10, 'operator request'))
        self.assertTrue(all(row[k] is None for k in ('worker_credential_hash', 'worker_credential_issued_at', 'worker_process_marker')))
        event = self.read('SELECT * FROM owner_events')[0]
        box = self.read("SELECT * FROM worker_outbox WHERE operation_id='op'")[0]
        payload = json.loads(event['payload_json'])
        self.assertEqual((event['event_id'], event['kind'], box['state'], box['owner_epoch']), ('op-term:op', 'worker', 'pending', 4))
        self.assertEqual(payload, json.loads(box['payload_json']))
        self.assertEqual((payload['terminated_by'], payload['reason'], payload['summary'], payload['outcome']), ('operator', 'operator request', summary, 'interrupted'))
        self.assertEqual(self.read('SELECT kind FROM owner_control_events'), [{'kind': 'worker_result'}])
        self.assertEqual(self.read('SELECT state,lease_until,claim_version FROM owner_admission_intents'), [{'state': 'held', 'lease_until': None, 'claim_version': 4}])
        self.assertEqual(self.read("SELECT * FROM worker_outbox WHERE operation_id='other'"), other)
        for options, status in (({}, 'duplicate'), ({'idempotency_key': 'different'}, 'already_terminal')):
            self.assertEqual(self.terminate(**options), dict(status=status, mutated=False, operation_id='op', state='cancelled', lease_action='none'))
        self.assertEqual(journal.operation(self.path, 'op'), row)
        self.assertEqual(self.read('SELECT * FROM owner_events'), [event])

    def test_audit_failure_rolls_back_operation_and_outbox(self):
        before = self.op()
        self.slot()
        with mock.patch.object(journal, '_operation_audit', side_effect=RuntimeError('audit failed')):
            with self.assertRaisesRegex(RuntimeError, 'audit failed'):
                self.terminate()
        self.assertEqual(journal.operation(self.path, 'op'), before)
        for table in ('worker_outbox', 'owner_events', 'owner_control_events'):
            self.assertEqual(self.read('SELECT * FROM ' + table), [])

    def test_holds_explicit_override_preserves_control_rows(self):
        self.op(); self.slot(status='held')
        self.write("INSERT INTO owner_admission_intents VALUES (?,'owner','t','a','i','fp','{}','single_opus','claude','reserved',NULL,'op',1,90,3,1)", (TASK,))
        for item in ('owner', 'op'):
            self.write('INSERT INTO holds VALUES (?,?,1,2,1,?)', (TASK, item, item))
        before = self.read('SELECT * FROM holds')
        self.assertEqual(self.terminate()['status'], 'blocked_by_root_hold')
        self.write("UPDATE holds SET held=0 WHERE work_item_id='owner'")
        self.assertEqual(self.terminate()['status'], 'blocked_by_item_hold')
        self.write("UPDATE holds SET held=1 WHERE work_item_id='owner'")
        self.assertEqual(self.terminate(allow_held=True)['owner_notification'], 'deferred')
        self.assertEqual(self.read('SELECT * FROM holds'), before)
        self.assertEqual(self.read('SELECT lease_until FROM owner_admission_intents'), [{'lease_until': None}])

    def test_slot_epoch_roles_and_tool_delivery(self):
        for ident, status, epoch, expected in [('held', 'held', 4, 'deferred'), ('replacing', 'replacing', 4, 'deferred'),
                ('stopped', 'stopped', 4, 'owner_epoch_superseded'), ('new_epoch', 'ready', 5, 'owner_epoch_superseded'),
                ('ready', 'ready', 4, 'queued')]:
            with self.subTest(ident=ident):
                self.op(ident, kind='tool', role='secondary_owner', caller=None, error='prior')
                self.slot(status=status, epoch=epoch, role='secondary_owner')
                result = self.terminate(ident, target_state='completed', summary='done')
                self.assertEqual(result['owner_notification'], expected)
                self.assertEqual(journal.operation(self.path, ident)['last_error'], 'prior')
                box = self.read('SELECT * FROM worker_outbox WHERE operation_id=?', (ident,))[0]
                self.assertEqual((box['slot_role'], box['state']), ('secondary_owner', 'stale_evidence' if expected.endswith('superseded') else 'pending'))
        self.op('absent'); self.assertEqual(self.terminate('absent')['owner_notification'], 'owner_epoch_superseded')
        client = mock.Mock(); client.post.return_value = {'ok': True}
        self.assertEqual(owner.flush_worker(self.path, 'ready', client)['status'], 'queued')
        self.assertEqual(json.loads(client.post.call_args.args[1]['text'])['terminated_by'], 'operator')

    def test_deferred_slot_binds_same_epoch_and_preserves_operator_result(self):
        self.op(caller=None)
        self.slot(status='provisioning')
        self.write('UPDATE owner_slots SET current_hapi_session_id=NULL')
        self.assertEqual(self.terminate(target_state='completed', summary='operator result')['owner_notification'], 'deferred')
        client = mock.Mock(); client.post.return_value = {'ok': True}
        self.assertEqual(owner.flush_worker(self.path, 'op', client)['status'], 'held')
        client.post.assert_not_called()
        self.write("UPDATE owner_slots SET status='ready',current_hapi_session_id='owner-session'")
        self.assertEqual(owner.flush_worker(self.path, 'op', client)['status'], 'queued')
        box = self.read('SELECT * FROM worker_outbox')
        row = journal.operation(self.path, 'op')
        self.assertEqual(journal.recover_completed(self.path, 'op', 'late native result'), row)
        self.assertEqual(self.read('SELECT * FROM worker_outbox'), box)
        self.assertEqual(json.loads(box[0]['payload_json'])['summary'], 'operator result')

    def test_lease_release_checker_and_default_read_only_git(self):
        for ident, clean, expected in [('clean', True, 'released'), ('dirty', False, 'retained_dirty'), ('uncertain', OSError(), 'retained_dirty')]:
            self.op(ident); self.lease(ident)
            checker = mock.Mock(side_effect=clean) if isinstance(clean, Exception) else mock.Mock(return_value=clean)
            self.assertEqual(self.terminate(ident, release_clean_lease=True, lease_clean_checker=checker)['lease_action'], expected)
            self.assertEqual(checker.call_args.args[0]['operation_id'], ident)
            self.assertEqual(self.read('SELECT status FROM worktree_leases WHERE operation_id=?', (ident,))[0]['status'], 'released' if clean is True else 'active')
        for ident, porcelain, ahead, expected in [('default', '', '0', 'released'), ('ahead', '', '1', 'retained_dirty'), ('modified', ' M file', '0', 'retained_dirty')]:
            self.op(ident); self.lease(ident)
            replies = [str(self.path.parent / ident), 'agent/' + ident, porcelain, ahead]
            with mock.patch('bridge.journal.subprocess.run', side_effect=[mock.Mock(stdout=s) for s in replies]) as git:
                self.assertEqual(self.terminate(ident, release_clean_lease=True)['lease_action'], expected)
                self.assertEqual(git.call_args_list[2].args[0][-3:], ['status', '--porcelain', '--untracked-files=all'])
                if not porcelain:
                    self.assertEqual(git.call_args.args[0][-3:], ['rev-list', '--count', 'refs/remotes/origin/main..HEAD'])

    def test_cli_preview_and_post_commit_flush_failure(self):
        before = self.op(); self.slot(); self.lease()
        def fixture_identity(path):
            self.assertEqual(Path(path), self.path)
            return {'source': 'private_control_plane'}
        def run(*args, ident='op'):
            output = io.StringIO()
            with redirect_stdout(output), mock.patch.dict(os.environ, COCODB_JOURNAL=str(self.path)), \
                    mock.patch.object(core_admin, 'require_operator', side_effect=fixture_identity) as operator:
                self.assertEqual(cli.main(['operator', 'terminate-worker', '--operation-id', ident, '--state', 'failed', '--reason', 'reason', *args]), 0)
                operator.assert_called_once_with(self.path)
            return json.loads(output.getvalue())
        with mock.patch.object(journal, 'transaction', side_effect=AssertionError('dry run wrote')):
            preview = run('--dry-run')
        self.assertEqual((preview['state'], preview['slot']['status'], preview['lease']['status']), ('delivering', 'ready', 'active'))
        self.assertNotIn('credential', json.dumps(preview))
        self.assertEqual(journal.operation(self.path, 'op'), before)
        def fail(path, ident):
            self.assertEqual(journal.operation(path, ident)['state'], 'failed')
            raise RuntimeError('private error')
        with mock.patch.object(owner, 'flush_worker', side_effect=fail) as flush:
            result = run('--expected-task-ref', TASK, '--idempotency-key', 'manual')
            self.assertEqual(result['owner_delivery']['status'], 'pending')
            self.assertNotIn('private error', json.dumps(result))
            self.op('no-flush'); run('--no-flush', ident='no-flush')
            flush.assert_called_once_with(self.path, 'op')

    def test_cancel_run_scope_cursor_and_auth(self):
        self.op(); foreign = self.op('foreign', task='org/repo#9'); stranger = self.op('stranger'); self.slot()
        self.write("INSERT INTO work_items (task_ref,work_item_id,logical_key,issue_number,title,created_at) VALUES (?,'op','op',2,'work',1)", (TASK,))
        comments = [dict(id=i, body='@cocoDB-bot /agent cancel-run ' + ident, user={'login': login}, created_at='t', updated_at='t')
                    for i, (ident, login) in enumerate((('foreign', 'human'), ('missing', 'human'), ('stranger', 'other'), ('op', 'human')), 1)]
        with mock.patch.dict(os.environ, COCODB_HUMAN='human'), mock.patch.object(poll.issue_tree, 'api', return_value=comments), \
             mock.patch.object(poll, 'project_state'), mock.patch.object(owner, 'ingest', return_value={'status': 'ignored'}), \
             mock.patch.object(owner, 'flush_worker', return_value={'status': 'queued'}) as flush:
            results = poll.poll_commands(self.path, 'org/repo', 2)
            self.assertEqual([r['status'] for r in results], ['rejected', 'rejected', 'ignored', 'terminated'])
            self.assertEqual([r['reason'] for r in results[:2]], ['operation_task_mismatch', 'unknown operation_id'])
            self.assertEqual(poll.poll_commands(self.path, 'org/repo', 2), [])
            flush.assert_called_once_with(self.path, 'op')
        self.assertEqual(journal.operation(self.path, 'foreign'), foreign)
        self.assertEqual(journal.operation(self.path, 'stranger'), stranger)
        self.assertEqual(self.read('SELECT comment_id FROM command_cursors'), [{'comment_id': 4}])
        self.assertEqual(self.read('SELECT event_id FROM owner_events'), [{'event_id': 'gh-comment:4:op'}])

    def test_timeout_diagnostic_first_sample_existing_sample_and_completed_result(self):
        self.op('old'); self.op('partial', error='prior'); self.op('complete')
        absent = ('no_session', 'absent', 'absent', {})
        with journal.transaction(self.path) as conn:
            old = journal.operation(self.path, 'old')
            hapi._confirmed_observation(conn, old, absent, 100, 10)  # A sample written before this fix.
        def evidence(client, op, *args):
            return absent if op['operation_id'] == 'old' else ('zombie_active', 'active_idle', 'same',
                {'assistant_text': 'reply', 'completed': op['operation_id'] == 'complete'})
        with mock.patch.object(hapi, '_reconcile_evidence', side_effect=evidence):
            first = hapi.reconcile_delivering(self.path, mock.Mock(), timeout_seconds=1, sample_interval_seconds=10, now=110)
            self.assertEqual([r['operation_id'] for r in first['converged']], ['old'])
            self.assertEqual(journal.operation(self.path, 'complete')['updated_at'], 1)
            self.assertTrue(journal.operation(self.path, 'complete')['last_error'])
            self.assertEqual(journal.operation(self.path, 'partial')['last_error'], 'prior')
            second = hapi.reconcile_delivering(self.path, mock.Mock(), timeout_seconds=1, sample_interval_seconds=10, now=120)
        self.assertEqual({r['operation_id']: r['state'] for r in second['converged']}, {'complete': 'completed', 'partial': 'unknown'})
        self.assertTrue(journal.operation(self.path, 'complete')['last_error'])
        self.assertEqual(journal.operation(self.path, 'partial')['last_error'], 'prior')

    def test_owner_held_details_from_journal_through_daemon_and_hook(self):
        self.slot()
        auth = dict(task_ref=TASK, owner_epoch=4, hapi_session_id='owner-session', credential='fixture-credential')
        self.write('''INSERT INTO owner_instances (task_ref,owner_epoch,hapi_session_id,native_session_id,operation_id,
            started_at,credential_hash,runtime) VALUES (?,4,'owner-session','native','owner-op',1,?,'agy')''',
            (TASK, hashlib.sha256(auth['credential'].encode()).hexdigest()))
        self.write("INSERT INTO holds VALUES (?,'owner',1,1,1,'hold')", (TASK,))
        with self.assertRaises(owner.OwnerHeldError) as held:
            owner.require_owner(self.path, TASK, 'dispatch', credential=auth['credential'], session=auth['hapi_session_id'])
        self.assertEqual((str(held.exception), held.exception.error_detail), ('owner_held', 'root_held'))
        self.write('DELETE FROM holds')
        frame = json.dumps(dict(schema_version=daemon_client.SCHEMA, action='hook.pre_tool_use', params={}, auth=auth)).encode()
        for limited, mode, expected in [(True, None, 'agy_quota_limited'), (False, 'quota_queued', 'upgrade_queued'),
                (True, 'quota_queued', 'agy_quota_limited,upgrade_queued'), (False, 'other', 'agy_fallback_mode')]:
            self.write('DELETE FROM owner_modes')
            if mode:
                self.write("INSERT INTO owner_modes (task_ref,owner_mode,upgraded,upgrade_reason,start_json,upgrade_state) VALUES (?,'single_neon',1,'agy_long_exhausted','{}',?)", (TASK, mode))
            with mock.patch.object(quota, 'exhausted_until', return_value=limited):
                reply = bridge_daemon.handle_request(frame, 'owner', path=self.path)
            self.assertEqual(reply, dict(status='failed', exit_code=1, error_code='owner_held', error_detail=expected))
            with self.assertRaises(daemon_client.DaemonError) as err:
                daemon_client.result(reply)
            self.assertEqual((str(err.exception), err.exception.error_code, err.exception.detail), ('owner_held', 'owner_held', expected))
        for detail in ('privatefixture', 'not:safe'):
            exc = ValueError('owner_held'); exc.error_detail = detail
            with mock.patch.object(owner, 'require_owner', side_effect=exc):
                self.assertNotIn('error_detail', bridge_daemon.handle_request(frame, 'owner', path=self.path))
        with mock.patch.dict(os.environ, COCODB_JOURNAL=str(self.path), COCODB_OWNER_TASK_REF=TASK,
                             HAPI_SESSION_ID='owner-session', COCODB_OWNER_CREDENTIAL=auth['credential']), \
             mock.patch.object(quota, 'exhausted_until', return_value=True):
            decision = owner_hook.decide(dict(hook_event_name='UserPromptSubmit', session_id='native'))
        self.assertIn('owner_held: agy_quota_limited,agy_fallback_mode', decision['reason'])
        self.assertTrue(decision['reason'].startswith(gate.HOOK_BLOCK_MARKER + ' '))

    def test_hook_remote_known_errors_and_unavailable(self):
        payload = dict(hook_event_name='UserPromptSubmit', session_id='native')
        with mock.patch.dict(os.environ, COCODB_OWNER_BROKER_SOCKET='unused', COCODB_BRIDGE_DAEMON_MODE='1'):
            for code in ('owner_held', 'stale_owner', 'owner_not_ready', 'owner_native_unbound', 'owner_credential_invalid',
                         'owner_credential_required', 'secondary_owner_forbidden', 'operation_failed'):
                with mock.patch.object(daemon_client, 'send', return_value=dict(status='failed', error_code=code, error_detail='privatefixture')):
                    reason = owner_hook.decide(payload)['reason']
                self.assertNotIn('privatefixture', reason)
                self.assertTrue(reason.startswith(gate.HOOK_BLOCK_MARKER + ' '))
                self.assertIn(code if code != 'operation_failed' else '受管 Owner 身份或 journal 不可用', reason)
            with mock.patch.object(daemon_client, 'send', side_effect=daemon_client.DaemonUnavailableError('offline')):
                self.assertEqual(owner_hook.decide(payload)['reason'], f'{gate.HOOK_BLOCK_MARKER} {daemon_client.UNAVAILABLE}')
            with mock.patch.object(daemon_client, 'send', return_value=dict(status='failed', error_code='owner_held',
                                   error_detail='agy_quota_limited,upgrade_queued')):
                expected = gate.HOOK_BLOCK_MARKER + ' 受管 Owner 当前处于挂起状态（owner_held: agy_quota_limited,upgrade_queued）'
                legacy = owner_hook.decide(payload)
                self.assertEqual(legacy, {'decision': 'block', 'reason': expected})
                agy = dict(hookEventName='PreInvocation', conversationId='native')
                terminated = {'terminationBehavior': 'terminate', 'injectSteps': [{'errorMessage': {'userMessage': expected}}]}
                result = owner_hook.decide(agy)
                self.assertEqual(result, terminated)
                self.assertEqual(gate.adapt_result(agy, result), terminated)
                # The real hook's Claude block must survive the fallback conversion too.
                converted = gate.adapt_result(agy, legacy)
                self.assertEqual(converted, terminated)
                self.assertEqual(gate.adapt_result(agy, converted), terminated)
                pretool = dict(agy, hookEventName='PreToolUse')
                denied = {'decision': 'deny', 'reason': expected}
                self.assertEqual(owner_hook.decide(pretool), denied)
                decision = owner_hook.decide(dict(payload, hook_event_name='PreToolUse'))
                self.assertEqual(decision['hookSpecificOutput'], {'hookEventName': 'PreToolUse',
                    'permissionDecision': 'deny', 'permissionDecisionReason': expected})
                converted = gate.adapt_result(pretool, decision)
                self.assertEqual(converted, denied)
                self.assertEqual(gate.adapt_result(pretool, converted), denied)
