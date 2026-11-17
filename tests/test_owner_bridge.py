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

    def sa_wrapper(self):
        root = self.root / 'repo'
        (root / 'bin').mkdir(parents=True)
        wrapper = root / 'bin/cocodb-bridge-sa'
        wrapper.write_bytes((Path(__file__).resolve().parents[1] / 'bin/cocodb-bridge-sa').read_bytes())
        wrapper.chmod(0o700)
        (root / 'deploy').mkdir()
        (root / 'deploy/worker-notice.md').write_bytes(
            (Path(__file__).resolve().parents[1] / 'deploy/worker-notice.md').read_bytes())
        bridge = root / 'bin/cocodb-bridge-prod'
        bridge.write_text('#!/usr/bin/env python3\nimport os,json,sys\nprint(json.dumps({"env": dict(os.environ), "args": sys.argv[1:]}))\n')
        bridge.chmod(0o700)
        # Pin the Claude backend probe so the run does not depend on host state.
        probe = root / 'backend/cursor-claude-backend'
        probe.mkdir(parents=True)
        (probe / 'backend_choice.py').write_text('def effective(root):\n    return "official"\n')
        (probe / 'runtime.py').write_text('ROOT = "."\n')
        return wrapper, {'PATH': os.environ['PATH'], 'HOME': str(self.root),
                         'COCODB_CLAUDE_BACKEND_DIR': str(probe)}

    def test_sa_wrapper_routes_all_work_to_production(self):
        wrapper, env = self.sa_wrapper()
        for command in ('operation', 'work-item', 'task-message', 'publish-md',
                        'register-session', 'poll-commands'):
            with self.subTest(command=command):
                result = subprocess.run([str(wrapper), command, 'argument'], env=env,
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(json.loads(result.stdout)['args'], [command, 'argument'])
                self.assertNotIn('.g0', result.stdout)

    def test_sa_sweep_runs_the_issue_rollup_then_the_review_catch_up(self):
        wrapper, env = self.sa_wrapper()
        settings = self.root / 'hapi-settings.json'
        settings.write_text(json.dumps({'machineId': 'machine-9'}))
        env['COCODB_HAPI_SETTINGS'] = str(settings)
        result = subprocess.run([str(wrapper), 'sweep'], env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = [json.loads(line)['args'] for line in result.stdout.splitlines() if line.strip()]
        self.assertEqual(calls[0], ['sweep'])
        self.assertEqual(calls[1][0], 'sweep-reviews')
        self.assertIn('--machine', calls[1])
        self.assertEqual(calls[1][calls[1].index('--machine') + 1], 'machine-9')
        self.assertEqual(calls[1][calls[1].index('--repo') + 1], 'HTMLMediaElement/cocoDB')

    def test_sa_sweep_skips_review_step_without_a_machine(self):
        wrapper, env = self.sa_wrapper()
        env['COCODB_HAPI_SETTINGS'] = str(self.root / 'missing.json')
        result = subprocess.run([str(wrapper), 'sweep'], env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('跳过开着的 PR 自动审阅', result.stderr)
        self.assertEqual([json.loads(line)['args'] for line in result.stdout.splitlines() if line.strip()],
                         [['sweep']])

    def test_sa_hapi_dispatch_on_by_default_and_only_zero_disables(self):
        wrapper, env = self.sa_wrapper()
        for value in (None, '', '1', 'true', '0'):
            for command in ('adopt', 'retry', 'redeliver'):
                with self.subTest(value=value, command=command):
                    current = dict(env)
                    if value is not None:
                        current['COCODB_HAPI_DISPATCH'] = value
                    result = subprocess.run([str(wrapper), command], env=current,
                                            capture_output=True, text=True)
                    if value == '0':
                        self.assertEqual(result.returncode, 2)
                        self.assertEqual(result.stdout, '')
                        self.assertIn('HAPI 派发已关闭', result.stderr)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(json.loads(result.stdout)['args'], [command])

    def test_sa_dispatch_forces_unattended_permission_mode(self):
        wrapper, env = self.sa_wrapper()
        cases = ((['--agent', 'codex', '--permission-mode', 'default'], 'yolo'),
                 (['--agent=codex', '--permission-mode=autoReview'], 'yolo'),
                 (['--agent', 'codex'], 'yolo'),
                 (['--agent', 'claude', '--permission-mode', 'default'], 'bypassPermissions'),
                 (['--agent=dsh', '--permission-mode=autoReview'], None),
                 (['--agent', 'dsh'], None))
        for args, expected in cases:
            with self.subTest(args=args):
                result = subprocess.run([str(wrapper), 'dispatch', *args], env=env,
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                passed = json.loads(result.stdout)['args']
                if expected is None:   # dsh modes are handled centrally by HAPI fallback
                    self.assertEqual(passed, ['dispatch', *args])
                else:
                    self.assertEqual(passed[-2:], ['--permission-mode', expected])
                    self.assertEqual(sum(a.startswith('--permission-mode') for a in passed), 1)

    def test_review_dispatch_leaves_permission_fallback_to_hapi(self):
        wrapper, env = self.sa_wrapper()
        for args in ([], ['--permission-mode=autoReview'],
                     ['--agent', 'dsh', '--permission-mode', 'default']):
            with self.subTest(args=args):
                result = subprocess.run([str(wrapper), 'review', 'dispatch', *args], env=env,
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(json.loads(result.stdout)['args'], ['review', 'dispatch', *args])

    def test_worker_prompt_budget_and_notice(self):
        wrapper, env = self.sa_wrapper()
        remit = self.root / 'remit.md'
        remit.write_text('目标：修复。' * 10, encoding='utf-8')
        result = subprocess.run([str(wrapper), 'dispatch', '--agent', 'dsh', '--prompt-file', str(remit)],
                                env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        passed = json.loads(result.stdout)['args']
        merged = Path(passed[passed.index('--prompt-file') + 1]).read_text(encoding='utf-8')
        self.assertTrue(merged.startswith(remit.read_text(encoding='utf-8')))
        self.assertIn('【执行环境】', merged)
        remit.write_text('长' * 2501, encoding='utf-8')
        result = subprocess.run([str(wrapper), 'dispatch', '--agent', 'dsh', '--prompt-file', str(remit)],
                                env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn('执行者指令过长', result.stderr)

    def test_prompt_text_budgets_do_not_grow(self):
        import re
        root = Path(__file__).resolve().parents[1]
        rules = re.search(r'RULES = """(.*?)"""', (root / 'bin/cocodb-sa-prod').read_text(), re.S).group(1)
        self.assertLessEqual(len(rules.encode()), 1100)  # standing Router/Owner rules
        self.assertLessEqual(len((root / 'deploy/worker-notice.md').read_text(encoding='utf-8')), 200)

    def test_sa_hapi_cursor_backend_refused_unless_enabled(self):
        wrapper, env = self.sa_wrapper()
        for args in (['--agent', 'cursor'], ['--agent=Cursor']):
            with self.subTest(args=args):
                result = subprocess.run([str(wrapper), 'dispatch', *args], env=env,
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 2)
                self.assertEqual(result.stdout, '')
                self.assertIn('Cursor 后端默认关闭', result.stderr)
        result = subprocess.run([str(wrapper), 'dispatch', '--agent', 'dsh'], env=env,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        enabled = {**env, 'COCODB_HAPI_CURSOR': '1'}
        result = subprocess.run([str(wrapper), 'dispatch', '--agent', 'cursor'], env=enabled,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_sa_readonly_smoke_skips_production_sweep(self):
        wrapper, env = self.sa_wrapper()
        env['COCODB_SA_READONLY'] = '1'
        result = subprocess.run([str(wrapper), 'sweep'], env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, '')
        self.assertIn('未调用生产入口或写入 GitHub', result.stderr)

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

