import json
import os
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest import mock


class SaProdTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / 'repo'
        source = self.root / '.g0/sa/dsh-home'
        profile = source / 'profiles/superagent'
        (profile / 'node_modules').mkdir(parents=True)
        (profile / 'package.json').write_text('{"dsh":{"profile":{"bundles":["dsh-superagent"]}}}')
        (profile / 'cordis.yml').write_text('[]\n')
        (profile / 'cordis.patch.yml').write_text('forbidden budget-probe\n')
        (source / 'cordis.patch.yml').write_text('- id: llm-pi-ai\n  config:\n    providers: {}\n')
        (source / '.credentials.yaml').write_text('never-copy-this-token')
        loaded = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'bin/cocodb-sa-prod'))
        self.prepare = loaded['prepare']
        self.context = self.prepare.__globals__
        self.context['ROOT'] = self.root
        self.context['PROD'] = self.root / 'sa-prod'

    def launch(self, overrides=None):
        with mock.patch.dict(os.environ, {'PATH': '/usr/bin', 'DSH_HOME': '/wrong',
                             'GH_TOKEN': 'ambient-token', 'NODE_OPTIONS': '--wrong'}, clear=True), \
             mock.patch.dict(os.environ, overrides or {}), \
             mock.patch('sys.argv', ['cocodb-sa-prod']), \
             mock.patch('subprocess.run') as bootstrap, \
             mock.patch('os.chdir'), mock.patch('os.execvpe') as execute:
            self.prepare()
        return bootstrap.call_args, execute.call_args

    def test_preparation_uses_clean_profile_provider_and_foreground_exec(self):
        bootstrap, execute = self.launch()
        prod = self.context['PROD']
        self.assertEqual(json.loads((prod / 'sa-hold.json').read_text()), {'held_threads': []})
        self.assertFalse((prod / 'dsh-home/.credentials.yaml').exists())
        self.assertFalse((prod / 'dsh-home/profiles/superagent/cordis.patch.yml').exists())
        self.assertTrue((prod / 'dsh-home/profiles/superagent/node_modules').is_symlink())
        patch = json.loads((prod / 'sa.patch.json').read_text())
        self.assertNotIn('probe', json.dumps(patch))
        self.assertNotIn('cursor', json.dumps(patch).lower())
        self.assertEqual(patch[1]['config']['stateDir'], str(prod / 'sa-state'))
        seed = json.loads(bootstrap.kwargs['input'])
        self.assertFalse(seed['settings']['paused'])
        self.assertEqual(seed['settings']['policy']['sources']['github']['allowed'], [{'id': 'oodavy41'}])
        self.assertEqual(seed['settings']['sources']['github']['config']['cli'], str(self.root / 'bin/gh-cocodb-agent'))
        self.assertEqual(seed['settings']['executor']['model']['model'], 'DeepSeek-V4.1-Flash')
        self.assertIn('work-item create', seed['rules'])
        self.assertIn('task-message', seed['rules'])
        self.assertIn('publish-md', seed['rules'])
        env = execute.args[2]
        self.assertEqual(env['DSH_HOME'], str(prod / 'dsh-home'))
        self.assertEqual(env['COCODB_HAPI_DISPATCH'], '1')
        self.assertEqual(env['COCODB_BRIDGE_SA'], str(self.root / 'bin/cocodb-bridge-sa'))
        self.assertEqual(env['DSH_TELEMETRY_DISABLED'], '1')
        self.assertNotIn('GH_TOKEN', env)
        self.assertNotIn('NODE_OPTIONS', env)
        self.assertIn('--no-open', execute.args[1])

    def test_restart_preserves_holds_and_rules_and_explicit_model_override(self):
        self.launch()
        prod = self.context['PROD']
        (prod / 'sa-hold.json').write_text('{"held_threads":["a/b#1"]}')
        (prod / 'AGENTS.md').write_text('preserved rules')
        self.context['MODEL'] = 'explicit-model'
        bootstrap, execute = self.launch({'COCODB_SA_MODEL': 'explicit-model', 'COCODB_HAPI_DISPATCH': '1'})
        self.assertEqual(json.loads((prod / 'sa-hold.json').read_text())['held_threads'], ['a/b#1'])
        self.assertEqual((prod / 'AGENTS.md').read_text(), 'preserved rules')
        self.assertTrue(json.loads(bootstrap.kwargs['input'])['modelOverride'])
        self.assertEqual(execute.args[2]['COCODB_HAPI_DISPATCH'], '1')

    def test_cursor_definitions_fail_closed(self):
        (self.root / '.g0/sa/dsh-home/cordis.patch.yml').write_text('providers: {cursor: {}}')
        with self.assertRaisesRegex(ValueError, 'Cursor'):
            self.launch()
