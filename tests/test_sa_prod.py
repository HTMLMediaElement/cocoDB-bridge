import json
import os
from pathlib import Path
import runpy
import shutil
import tempfile
import unittest
from unittest import mock


class SaProdTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / 'repo'
        project = Path(__file__).resolve().parents[1]
        shutil.copytree(project / 'sa-templates', self.root / 'sa-templates')
        package = self.root / 'upstream/dsh-superagent-prototype'
        (package / 'lib').mkdir(parents=True)
        (package / 'package.json').write_text('{"version":"0.1.0"}')
        (package / 'tsdown.config.ts').write_text('export default {}\n')
        (package / 'cordis.patch.yml').write_text('[]\n')
        (package / 'src').mkdir()
        (package / 'src/index.ts').write_text('export {}\n')
        (package / 'lib/index.js').write_text('export {};\n')
        generator = runpy.run_path(str(project / 'bin/cocodb-sa-build-manifest'))['write_manifest']
        generator(self.root)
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
        for name in ('AGENTS.md', 'dsh-home/AGENTS.md'):
            self.assertEqual((prod / name).read_text(encoding='utf-8'),
                             (self.root / 'sa-templates' / name).read_text(encoding='utf-8'))
        self.assertFalse((prod / 'dsh-home/.credentials.yaml').exists())
        self.assertFalse((prod / 'dsh-home/profiles/superagent/cordis.patch.yml').exists())
        bundle = prod / 'dsh-home/profiles/superagent/node_modules/dsh-superagent'
        self.assertTrue(bundle.is_symlink())
        self.assertEqual(bundle.resolve(), (self.root / 'upstream/dsh-superagent-prototype').resolve())
        patch = json.loads((prod / 'sa.patch.json').read_text())
        self.assertNotIn('probe', json.dumps(patch))
        self.assertNotIn('cursor', json.dumps(patch).lower())
        self.assertEqual(patch[1]['config']['stateDir'], str(prod / 'sa-state'))
        seed = json.loads(bootstrap.kwargs['input'])
        self.assertFalse(seed['settings']['paused'])
        self.assertEqual(seed['settings']['policy']['sources']['github']['allowed'], [{'id': 'oodavy41'}])
        self.assertEqual(seed['settings']['sources']['github']['config']['cli'], str(self.root / 'bin/gh-cocodb-agent'))
        self.assertEqual(seed['settings']['executor']['model']['model'], 'DeepSeek-V4.1-Flash')
        self.assertIn('Router 用 Flash 档', seed['rules'])
        self.assertIn('HAPI Owner', seed['rules'])
        self.assertNotIn('work-item create', seed['rules'])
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
        self.assertEqual((prod / 'AGENTS.md').read_text(), self.context['RULES'])
        self.assertTrue(json.loads(bootstrap.kwargs['input'])['modelOverride'])
        self.assertEqual(execute.args[2]['COCODB_HAPI_DISPATCH'], '1')

    def test_cursor_definitions_fail_closed(self):
        (self.root / 'sa-templates/dsh-home/cordis.patch.yml').write_text('providers: {cursor: {}}')
        with self.assertRaisesRegex(ValueError, 'Cursor'):
            self.launch()

    def test_missing_or_stale_build_manifest_fails_closed(self):
        manifest = self.root / 'sa-templates/build-manifest.json'
        manifest.unlink()
        with self.assertRaisesRegex(ValueError, '构建清单缺失'):
            self.launch()
        generator = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'bin/cocodb-sa-build-manifest'))['write_manifest']
        generator(self.root)
        (self.root / 'upstream/dsh-superagent-prototype/lib/index.js').write_text('stale output\n')
        with self.assertRaisesRegex(ValueError, '版本不匹配'):
            self.launch()
