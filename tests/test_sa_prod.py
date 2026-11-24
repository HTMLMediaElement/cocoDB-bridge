import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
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

    def test_owner_wake_socket_matches_both_bridge_wrappers(self):
        project = Path(__file__).resolve().parents[1]
        commands = self.root / 'bin'
        commands.mkdir()
        wrappers = {'cocodb-bridge-prod': ('owner', 'events'),
                    'cocodb-bridge-sa': ('owner', 'quota-recover')}
        for name in wrappers:
            shutil.copy2(project / 'bin' / name, commands / name)
        bridge = commands / 'cocodb-bridge'
        bridge.write_text('#!/bin/bash\nprintf "%s\\n" "$COCODB_OWNER_WAKE_SOCK"\n', encoding='utf-8')
        bridge.chmod(0o700)
        operator_check = commands / 'python3'
        operator_check.write_text('#!/bin/sh\nexit 0\n', encoding='utf-8')
        operator_check.chmod(0o700)

        key = 'COCODB_OWNER_WAKE_SOCK'
        custom_journal = self.root / 'custom/journal.sqlite'
        cases = (({}, '/home/cclt/soft/cocodb-bridge/state/owner-wake.sock'),
                 ({'COCODB_JOURNAL': str(custom_journal)}, str(custom_journal.with_name('owner-wake.sock'))),
                 ({key: str(self.root / 'override.sock')}, str(self.root / 'override.sock')),
                 ({key: ''}, ''))
        for overrides, expected in cases:
            with self.subTest(overrides=overrides):
                _, execute = self.launch(overrides)
                self.assertEqual(execute.args[2][key], expected)
                for name, args in wrappers.items():
                    result = subprocess.run([str(commands / name), *args],
                                            env={'PATH': f'{commands}:/usr/bin:/bin', **overrides},
                                            capture_output=True, text=True, check=True)
                    self.assertEqual(result.stdout.rstrip('\n'), expected, name)

    def test_cursor_definitions_fail_closed(self):
        (self.root / 'sa-templates/dsh-home/cordis.patch.yml').write_text('providers: {cursor: {}}')
        with self.assertRaisesRegex(ValueError, 'Cursor'):
            self.launch()

    @unittest.skipUnless(shutil.which('node'), 'Node is required for the production bootstrap')
    def test_router_prompt_migration_runs_and_preserves_existing_state(self):
        bootstrap, _ = self.launch({'COCODB_SA_TASK_EXECUTOR': 'bridge_hapi_owner'})
        source = self.root / 'upstream/dsh-superagent-prototype/src'
        (source / 'app').mkdir(exist_ok=True)
        (source.parent / 'package.json').write_text('{"type":"module"}')
        (source / 'app/store.ts').write_text('''
import fs from 'node:fs';
export class Store {
  constructor(file) { this.file = file; this.data = fs.existsSync(file) ? JSON.parse(fs.readFileSync(file)) : {}; }
  get(key) { return this.data[key]; }
  set(key, value) { this.data[key] = value; }
  saveSettings(value) { this.set('settings', value); this.set('settings.revision', 1); }
  settings() { return this.get('settings'); }
  close() { fs.writeFileSync(this.file, JSON.stringify(this.data)); }
}
''')
        (source / 'policy.ts').write_text('export const SettingsSchema = { parse: value => value };')
        (source / 'kv.ts').write_text('''export const KV = {
  settings: { revision: 'settings.revision' },
  prompts: { revision: 'prompts.revision', version: n => 'prompts.' + n }
};''')
        (source / 'app/router-contract.ts').write_text('''export function routerPrompts() {
  return { communication: 'Router intake', scope: 'Known followups', delivery: 'Owner receipts', skills: {} };
}''')
        argv = bootstrap.args[0]
        argv[0] = shutil.which('node')
        payload = json.loads(bootstrap.kwargs['input'])
        state = Path(payload['state']) / 'orchestrator.sqlite'
        state.write_text(json.dumps({'settings.revision': 1, 'settings': {
            **payload['settings'], 'paused': True}, 'prompts.revision': 1,
            'prompts.1': {'config': {'scope': 'SA starts reviewer directly'}},
            'source.cursor': 99}))
        for _ in range(2):
            result = subprocess.run(argv, cwd=self.root, input=bootstrap.kwargs['input'],
                                    capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(state.read_text())
        self.assertEqual(data['prompts.revision'], 2)
        self.assertEqual(data['source.cursor'], 99)
        self.assertTrue(data['settings']['paused'])
        for key in ('communication', 'scope', 'delivery'):
            self.assertIn('Owner 保留作者 operation', data['prompts.2']['config'][key])
            self.assertIn('不代 Owner 派发 Worker', data['prompts.2']['config'][key])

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
