import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import cli, hapi, journal


class RegistryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / 'journal.sqlite'
        self.summary = self.root / 'summary.md'
        self.text = ('只读协调摘要\n[Issue](https://github.com/a/b/issues/1)\n'
                     '[成果](https://github.com/a/results/blob/main/results/1.md)\n'
                     '[评论](https://github.com/a/b/issues/1#issuecomment-2)')
        self.summary.write_text(self.text, encoding='utf-8')
        self.client = mock.Mock(spec=hapi.Client)
        self.client.base = 'http://public.example:3006'
        self.client.register.return_value = {'session': {'id': 'h-1', 'active': False}}
        self.client.safe.side_effect = str

    def register(self, role='router', name='[repo#1] Router：中文协调摘要'):
        return hapi.register_session(self.path, 'sa-1', role, name,
                                     self.summary, '/repo', self.client)

    def test_roles_metadata_assets_and_no_execution(self):
        for role in ('router', 'owner', 'worker'):
            with self.subTest(role=role):
                self.path = self.root / (role + '.sqlite')
                result = self.register(role)
                self.assertEqual(result['state'], 'linked_history')
                self.assertEqual(result['hapi_url'], 'http://public.example:3006/sessions/h-1')
                metadata = self.client.register.call_args.args[0]['metadata']
                self.assertEqual(metadata['summary']['text'], self.text)
                self.assertGreater(metadata['summary']['updatedAt'], 1)
                self.assertEqual(metadata['flavor'], 'dsh')
                self.assertEqual(metadata['path'], '/repo')
                self.assertIn('只读引用（不可对话）', metadata['host'])
                self.assertNotIn('dshSessionId', metadata)
                self.assertEqual(self.client.post.call_args.args,
                                 ('/api/sessions/h-1/scratchlist',
                                  {'entryId': 'cocodb-sa-reference',
                                   'text': '只读引用（不可对话）\n' + self.text}))
                self.assertEqual(self.client.put.call_args.args[0],
                                 '/api/sessions/h-1/scratchlist/cocodb-sa-reference')
                self.assertFalse(self.client.post_with_raw.called)
                self.assertFalse(self.client.get.called)
                with journal.connect(self.path) as conn:
                    row = dict(conn.execute('SELECT * FROM sa_sessions').fetchone())
                    self.assertEqual(row['tag'], 'sa-1')
                    self.assertEqual(row['hapi_session_id'], 'h-1')
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM bindings').fetchone()[0], 0)
                self.assertNotIn(self.text.encode(), self.path.read_bytes())

    def test_same_tag_reuses_id_and_updates_summary(self):
        self.register()
        self.summary.write_text('更新后的中文摘要 https://github.com/a/b/issues/2')
        result = self.register()
        self.assertEqual(result['summary_status'], 'updated')
        self.assertEqual(self.client.register.call_args.args[0]['id'], 'h-1')
        self.assertEqual(self.client.patch.call_args.args,
                         ('/api/sessions/h-1/summary', {'text': self.summary.read_text()}))
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM sa_sessions').fetchone()[0], 1)

    def test_invalid_summary_or_name_rejected_before_network_or_journal(self):
        for text in ('', 'English transcript', '中' * 256, '中' + '😀' * 128,
                     '中' * 1025, '中文' + ' ' * 1024):
            self.summary.write_text(text)
            with self.subTest(text=text[:20]), self.assertRaises(ValueError):
                self.register()
        self.summary.write_text('中文摘要')
        with self.assertRaises(ValueError):
            self.register(name='中' * 256)
        self.client.register.assert_not_called()
        self.assertFalse(self.path.exists())

    def test_exact_utf16_limit_and_default_cwd(self):
        self.summary.write_text('中' + '😀' * 127)
        hapi.register_session(self.path, 'sa-1', 'router', '中文摘要', self.summary,
                              None, self.client)
        self.assertEqual(self.client.register.call_args.args[0]['metadata']['path'], os.getcwd())

    def test_summary_patch_failure_reports_and_keeps_mapping(self):
        self.register()
        def patch(endpoint, body):
            if endpoint.endswith('/summary'):
                raise hapi.HapiError('HTTP 404 at summary')
        self.client.patch.side_effect = patch
        result = self.register()
        self.assertEqual(result['summary_status'], 'not_updated')
        self.assertIn('404', result['warning'])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT hapi_session_id FROM sa_sessions').fetchone()[0], 'h-1')

    def test_asset_note_failure_is_reported_and_retry_uses_same_entry(self):
        self.client.put.side_effect = hapi.HapiError('HTTP 503 at scratchlist', unknown=True)
        result = self.register()
        self.assertEqual(result['summary_status'], 'updated')
        self.assertEqual(result['asset_note_status'], 'not_updated')
        self.assertIn('503', result['asset_note_warning'])
        self.client.put.side_effect = None
        self.assertEqual(self.register()['asset_note_status'], 'updated')
        self.assertEqual(self.client.post.call_args.args[1]['entryId'], 'cocodb-sa-reference')

    def test_identity_conflict_or_active_session_rejected(self):
        self.register()
        with self.assertRaisesRegex(ValueError, 'different role'):
            self.register('worker')
        for session in ({'id': 'h-2', 'active': False}, {'id': 'h-1', 'active': True},
                        {'id': 'h-1'}, {'active': False}):
            self.client.register.return_value = {'session': session}
            with self.subTest(session=session), self.assertRaises(hapi.HapiError):
                self.register()
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT hapi_session_id FROM sa_sessions').fetchone()[0], 'h-1')

    def test_lost_response_retry_keeps_tag(self):
        self.client.register.side_effect = hapi.HapiError('transport failure', unknown=True)
        with self.assertRaises(hapi.HapiError):
            self.register()
        self.client.register.side_effect = None
        self.register()
        self.assertEqual(self.client.register.call_args.args[0]['tag'], 'sa-1')

    def test_cli_and_encoded_public_url(self):
        self.client.register.return_value = {'session': {'id': 'h /1', 'active': False}}
        output = io.StringIO()
        with mock.patch.dict(os.environ, {'COCODB_JOURNAL': str(self.path)}), \
             mock.patch('bridge.hapi.Client', return_value=self.client), \
             contextlib.redirect_stdout(output):
            self.assertEqual(cli.main(['register-session', '--tag', 'sa-1', '--role', 'router',
                                       '--name', '[repo#1] Router：中文协调摘要',
                                       '--summary-file', str(self.summary), '--path', '/repo']), 0)
        self.assertTrue(json.loads(output.getvalue())['hapi_url'].endswith('/h%20%2F1'))

    def test_cli_token_uses_direct_cli_auth_not_jwt(self):
        with mock.patch.dict(os.environ, {'CLI_API_TOKEN': 'cli-secret',
                                         'HAPI_ACCESS_TOKEN': 'access-secret'}):
            client = hapi.Client('http://isolated.example:1234')
        response = mock.MagicMock()
        response.__enter__.return_value = response
        response.status = 200
        response.read.return_value = b'{"session":{"id":"h-1","active":false}}'
        with mock.patch('urllib.request.urlopen', return_value=response) as request:
            client.register({'tag': 'sa-1', 'metadata': {}})
        sent = request.call_args.args[0]
        self.assertEqual(sent.full_url, 'http://isolated.example:1234/cli/sessions')
        self.assertEqual(sent.get_header('Authorization'), 'Bearer cli-secret')
        self.assertIsNone(client.jwt)
        self.assertEqual(client.safe('cli-secret access-secret'), '[REDACTED] [REDACTED]')
        client.cli_token = None
        with mock.patch('urllib.request.urlopen') as request, self.assertRaisesRegex(ValueError, 'CLI_API_TOKEN'):
            client.register({})
        request.assert_not_called()

    def test_sa_wrapper_routes_only_registration_to_prod(self):
        root = self.root / 'repo'
        (root / 'bin').mkdir(parents=True)
        wrapper = root / 'bin/cocodb-bridge-sa'
        wrapper.write_bytes((Path(__file__).resolve().parents[1] / 'bin/cocodb-bridge-sa').read_bytes())
        wrapper.chmod(0o700)
        prod = root / 'bin/cocodb-bridge-prod'
        prod.write_text('#!/usr/bin/env python3\nimport json,sys\nprint(json.dumps(sys.argv[1:]))\n')
        prod.chmod(0o700)
        result = subprocess.run([str(wrapper), 'register-session', '--tag', 'sa-1'],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), ['register-session', '--tag', 'sa-1'])
