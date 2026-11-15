import json
import unittest
import os
import subprocess
from pathlib import Path
from unittest import mock

from bridge import hapi, journal, message
import test_completion_message_handoff as existing


class OwnerBridgeTests(unittest.TestCase):
    setUp = existing.NewContractTests.setUp
    op = existing.NewContractTests.op
    cli = existing.NewContractTests.cli
    def test_inspect_recent_text_ready_and_no_journal_chat(self):
        op = self.op()
        journal.update_operation(self.path, op['operation_id'], hapi_session_id='h-1')
        client = mock.Mock()
        client.safe.side_effect = lambda value: value.replace('secret-access-token', '[REDACTED]')
        messages = [
            {'seq': 1, 'content': 'invalid'},
            {'seq': 2, 'content': {'content': {'type': 'output', 'data': {
                'type': 'assistant', 'message': {'content': [{'type': 'text', 'text': 'old'}]}}}}},
            {'seq': 3, 'content': json.dumps({'content': {'type': 'output', 'data': {
                'type': 'assistant', 'message': {'content': [
                    {'type': 'text', 'text': 'new secret-access-token'}, {'type': 'tool_use'}]}}}})},
            {'seq': 4, 'content': {'content': {'type': 'event', 'data': {'type': 'ready'}}}},
        ]
        client.get.side_effect = lambda endpoint: ({'session': {'thinking': False}}
            if endpoint.endswith('h-1') else {'messages': list(reversed(messages))})
        with mock.patch('bridge.hapi.Client', return_value=client):
            result = self.cli('inspect', op['operation_id'])
        self.assertEqual(result['assistant_text'], 'new [REDACTED]')
        self.assertTrue(result['completed'])
        messages.append({'seq': 5, 'content': {'role': 'user', 'content': {'type': 'text', 'text': 'next'}}})
        self.assertFalse(hapi.inspect(self.path, op['operation_id'], client)['completed'])
        self.assertNotIn(b'new secret-access-token', self.path.read_bytes())
        with self.assertRaisesRegex(ValueError, 'no HAPI'):
            hapi.inspect(self.path, self.op('empty')['operation_id'], client)

    def test_sa_wrapper_rehydrates_env_and_missing_token_fails_closed(self):
        root = self.root / 'repo'
        (root / 'bin').mkdir(parents=True)
        (root / '.g0/hapi').mkdir(parents=True)
        settings = root / '.g0/hapi/settings.json'
        settings.write_text(json.dumps({'cliApiToken': 'isolated-token'}))
        wrapper = root / 'bin/cocodb-bridge-sa'
        wrapper.write_bytes((Path(__file__).resolve().parents[1] / 'bin/cocodb-bridge-sa').read_bytes())
        wrapper.chmod(0o700)
        bridge = root / 'bin/cocodb-bridge'
        bridge.write_text('#!/usr/bin/env python3\nimport os,json,sys\nprint(json.dumps({"env": dict(os.environ), "args": sys.argv[1:]}))\n')
        bridge.chmod(0o700)
        env = {'PATH': os.environ['PATH'], 'HOME': str(self.root), 'HAPI_PUBLIC_URL': 'production'}
        result = subprocess.run([str(wrapper), 'operation', 'op-1'], env=env,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        captured = json.loads(result.stdout)
        self.assertEqual(captured['args'], ['operation', 'op-1'])
        for key, value in {'HAPI_PUBLIC_URL': 'http://127.0.0.1:33061',
            'HAPI_ACCESS_TOKEN': 'isolated-token', 'COCODB_JOURNAL': str(root / '.g0/journal.sqlite'),
            'COCODB_GH': str(root / 'bin/gh-cocodb-agent'),
            'COCODB_HMAC_KEY_FILE': '/home/cclt/.config/cocodb-bridge/hmac.key'}.items():
            self.assertEqual(captured['env'][key], value)
        settings.write_text('{}')
        failed = subprocess.run([str(wrapper), 'status'], env=env, capture_output=True, text=True)
        self.assertNotEqual(failed.returncode, 0)
        self.assertEqual(failed.stdout, '')

    def test_prod_wrapper_never_prints_token(self):
        wrapper = Path(__file__).resolve().parents[1] / 'bin/cocodb-bridge-prod'
        found = subprocess.run(['grep', '-En', r'(echo|printf).*HAPI_ACCESS_TOKEN|set -x',
                                str(wrapper)], capture_output=True, text=True)
        self.assertEqual(found.returncode, 1, found.stdout)
        self.assertIn('/home/cclt/.hapi/settings.json', wrapper.read_text())

    def test_reconcile_comment_unknown_invalid_wrong_body_then_valid(self):
        signed = []
        def uncertain(_repo, _issue, body):
            signed.append(body)
            raise RuntimeError('response lost')
        pending = message.send(self.path, 'a/b', 4, 'owner', 'brief', 'answer',
                               op='op-W', sender=uncertain)
        self.assertEqual(pending['status'], 'unknown')
        wrong = message.sign('different', 'owner', 'brief', 'op-W', 1, 1, message.read_key())
        with mock.patch('bridge.issue_tree.subprocess.run') as run:
            run.return_value.returncode = 0
            run.return_value.stdout = json.dumps([[{'id': 1, 'body': signed[0].replace('answer', 'tampered')},
                                                   {'id': 2, 'body': wrong}]])
            self.assertEqual(self.cli('reconcile-comment', '--repo', 'a/b', '--issue', 4,
                                     '--seq', 1)['status'], 'unknown')
            run.return_value.stdout = json.dumps([[], [{'id': 99, 'body': signed[0]}]])
            self.assertEqual(self.cli('reconcile-comment', '--repo', 'a/b', '--issue', 4,
                                     '--seq', 1)['comment_id'], '99')
            self.assertIn('--slurp', run.call_args.args[0])
            run.return_value.returncode = 1
            with self.assertRaisesRegex(RuntimeError, 'GitHub comment list failed'):
                message.reconcile_comment(self.path, 'a/b', 4, 1)
        self.assertEqual(message.send(self.path, 'a/b', 4, 'owner', 'brief', 'answer',
                         op='op-W', sender=lambda *_: self.fail('duplicate'))['comment_id'], '99')


class VerifyTrailingWhitespaceTests(unittest.TestCase):
    def test_verify_ignores_whitespace_after_marker_but_not_body_edits(self):
        import tempfile
        from bridge import message
        with tempfile.TemporaryDirectory() as d:
            key = os.path.join(d, "hmac.key")
            os.environ["COCODB_HMAC_KEY_FILE"] = key
            try:
                message.init_key(key)
                signed = message.sign("hello", "owner", "brief", "op1", 1, 10, message.read_key())
                self.assertTrue(message.verify(signed + "\n")["valid"])
                self.assertTrue(message.verify(signed + "\r\n  ")["valid"])
                self.assertFalse(message.verify(signed.replace("hello", "hellO"))["valid"])
            finally:
                os.environ.pop("COCODB_HMAC_KEY_FILE", None)

