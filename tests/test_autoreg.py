import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bridge import autoreg, cli, hapi, journal

REPO = 'HTMLMediaElement/cocoDB'


def fake_client(active=False):
    client = mock.Mock(spec=hapi.Client)
    client.base = 'http://public.example:3006'
    counter = iter(range(1, 100))
    client.register.side_effect = lambda body: {'session': {
        'id': body.get('id') or f'h-{next(counter)}', 'active': active}}
    client.safe.side_effect = lambda value: value.replace('secret-token', '[REDACTED]')
    return client


class AutoRegisterTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / 'journal.sqlite'
        # Isolated journal; never inherit a real hub, token or journal from the caller.
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(('HAPI_', 'COCODB_')) and k != 'CLI_API_TOKEN'}
        env['COCODB_JOURNAL'] = str(self.path)
        patcher = mock.patch.dict(os.environ, env, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        journal.connect(self.path, write=True).close()
        self.client = fake_client()

    def cli(self, *argv, client=None):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch('bridge.hapi.Client', return_value=client or self.client), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = cli.main(list(argv))
        self.assertEqual(code, 0, err.getvalue())
        return json.loads(out.getvalue()), err.getvalue()

    def registrations(self):
        return [call.args[0] for call in self.client.register.call_args_list]

    def test_name_tag_and_truncation_keep_links(self):
        self.assertEqual(autoreg.entry_name(REPO, 19, 'worker', '执行中'),
                         '[cocoDB#19] Worker：执行中')
        self.assertEqual(autoreg.tag(REPO, 19, 'owner'), 'cocodb-sa:HTMLMediaElement/cocoDB#19:owner')
        long_name = autoreg.entry_name(REPO, 19, 'owner', '很长' * 300)
        self.assertLessEqual(autoreg.units(long_name), 255)
        self.assertTrue(long_name.startswith('[cocoDB#19] Owner：很长'))
        link = '\nhttps://github.com/a/b/issues/1'
        summary = autoreg.fit('', '摘要' * 300, link)
        self.assertLessEqual(autoreg.units(summary), 255)
        self.assertTrue(summary.endswith(link))

    def test_failure_is_warning_only_and_redacted(self):
        self.client.register.side_effect = hapi.HapiError('HTTP 500 secret-token')
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            result = autoreg.router_accepted(self.path, REPO, 15, self.client)
        self.assertEqual(result['status'], 'failed')
        self.assertIn('[REDACTED]', result['warning'])
        self.assertNotIn('secret-token', err.getvalue())
        self.assertIn('主流程继续', err.getvalue())
        # Missing HAPI configuration is also only a warning.
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(autoreg.router_accepted(self.path, REPO, 15)['status'], 'failed')

    def test_active_session_is_rejected_not_registered(self):
        client = fake_client(active=True)
        with contextlib.redirect_stderr(io.StringIO()):
            result = autoreg.router_accepted(self.path, REPO, 15, client)
        self.assertEqual(result['status'], 'failed')
        self.assertFalse(client.post_with_raw.called)

    def test_disabled_by_env(self):
        with mock.patch.dict(os.environ, {'COCODB_SA_AUTOREGISTER': '0'}):
            self.assertEqual(autoreg.router_accepted(self.path, REPO, 15, self.client),
                             {'status': 'disabled'})
        self.assertFalse(self.client.register.called)

    def test_owner_work_item_registers_router_once_and_updates_owner(self):
        body = self.root / 'body.md'
        body.write_text('子任务说明', encoding='utf-8')
        created = [{'status': 'created', 'task_ref': f'{REPO}#15', 'issue_number': n,
                    'work_item_id': f'issue:{n}'} for n in (19, 20)]
        for item, key in zip(created, ('a', 'b')):
            with mock.patch('bridge.issue_tree.create_work_item', return_value=item):
                result, _ = self.cli('work-item', 'create', '--repo', REPO, '--parent', '15',
                                     '--key', key, '--title', f'子任务{key}',
                                     '--body-file', str(body), '--role', 'owner')
        refs = result['hapi_reference']
        self.assertEqual(refs['router']['status'], 'exists')
        self.assertEqual(refs['owner']['status'], 'registered')
        tags = [body['tag'] for body in self.registrations()]
        self.assertEqual(tags, [f'cocodb-sa:{REPO}#15:router', f'cocodb-sa:{REPO}#15:owner',
                                f'cocodb-sa:{REPO}#15:owner'])
        last = self.registrations()[-1]
        self.assertEqual(last['id'], 'h-2')  # owner entry updated in place
        self.assertTrue(last['metadata']['name'].startswith('[cocoDB#15] Owner：'))
        self.assertIn('#20', last['metadata']['summary']['text'])
        self.assertIn('https://github.com/HTMLMediaElement/cocoDB/issues/20',
                      last['metadata']['summary']['text'])
        self.assertIn('只读引用', last['metadata']['host'])
        self.assertFalse(self.client.post_with_raw.called)  # no message delivery
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM bindings').fetchone()[0], 0)

    def test_router_message_registers_router(self):
        body = self.root / 'msg.md'
        body.write_text('已接单', encoding='utf-8')
        with mock.patch('bridge.message.send', return_value={'status': 'sent', 'seq': 1}):
            result, _ = self.cli('task-message', '--repo', REPO, '--issue', '15', '--role',
                                 'router', '--kind', 'brief', '--body-file', str(body))
        self.assertEqual(result['hapi_reference']['status'], 'registered')
        self.assertEqual(self.registrations()[0]['metadata']['name'],
                         '[cocoDB#15] Router：已接单，交由 Owner 切分与协调')
        with mock.patch('bridge.message.send', return_value={'status': 'sent', 'seq': 2}):
            result, _ = self.cli('task-message', '--repo', REPO, '--issue', '15', '--role',
                                 'owner', '--kind', 'brief', '--body-file', str(body))
        self.assertNotIn('hapi_reference', result)

    def operation(self, state, outcome=None):
        return {'operation_id': 'op-1', 'task_ref': f'{REPO}#15', 'work_item_id': 'issue:19',
                'state': state, 'outcome': outcome,
                'hapi_url': 'http://public.example:3006/sessions/exec-1'}

    def test_worker_dispatch_then_result_updates_same_entry(self):
        prompt = self.root / 'prompt.md'
        prompt.write_text('做事', encoding='utf-8')
        with mock.patch('bridge.hapi.dispatch', return_value=self.operation('running')), \
                mock.patch('bridge.cli.operation_project', return_value={'status': 'skipped'}):
            result, _ = self.cli('dispatch', '--task', f'{REPO}#15', '--work-item', 'issue:19',
                                 '--machine', 'm', '--agent', 'claude', '--model', 'x',
                                 '--permission-mode', 'default', '--dir', '/w',
                                 '--prompt-file', str(prompt), '--contract-revision', 'r',
                                 '--role', 'worker')
        self.assertEqual(result['hapi_reference']['status'], 'registered')
        first = self.registrations()[0]
        self.assertEqual(first['tag'], f'cocodb-sa:{REPO}#19:worker')
        self.assertEqual(first['metadata']['name'], '[cocoDB#19] Worker：HAPI 执行会话执行中')
        self.assertIn('/sessions/exec-1', first['metadata']['summary']['text'])
        done = self.operation('completed', 'result_received')
        with mock.patch('bridge.journal.finish_operation', return_value=done), \
                mock.patch('bridge.cli.finish_sync', return_value={'status': 'disabled'}), \
                mock.patch('bridge.cli.operation_project', return_value={'status': 'skipped'}):
            result, _ = self.cli('result', 'op-1', '--outcome', 'result_received')
        second = self.registrations()[1]
        self.assertEqual(second['id'], first.get('id') or 'h-1')
        self.assertIn('已完成', second['metadata']['name'])
        self.assertEqual(result['hapi_reference']['status'], 'registered')

    def test_result_succeeds_when_registration_fails(self):
        done = self.operation('completed', 'result_received')
        with mock.patch('bridge.journal.finish_operation', return_value=done), \
                mock.patch('bridge.cli.finish_sync', return_value={'status': 'disabled'}), \
                mock.patch('bridge.cli.operation_project', return_value={'status': 'skipped'}), \
                mock.patch('bridge.hapi.Client', side_effect=ValueError('HAPI_PUBLIC_URL is required')):
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                code = cli.main(['result', 'op-1', '--outcome', 'result_received'])
        self.assertEqual(code, 0)
        result = json.loads(out.getvalue())
        self.assertEqual(result['state'], 'completed')
        self.assertEqual(result['hapi_reference']['status'], 'failed')
        self.assertIn('HAPI 只读登记失败', err.getvalue())

    def test_non_issue_work_item_is_skipped(self):
        op = dict(self.operation('cancelled'), work_item_id='free-form')
        self.assertEqual(autoreg.worker_operation(self.path, op, self.client), {'status': 'skipped'})


if __name__ == '__main__':
    unittest.main()
