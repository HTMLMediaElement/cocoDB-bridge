from collections import Counter
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest import mock

from sync import agentsdb_sync as sync


class SyncTests(unittest.TestCase):
    def test_exclude_rules_at_root_and_nested(self):
        for path in ['trial-kandev/a', 'a/trial-loopx/b', 'note_Conflict.md',
                     'a/file.orig', 'a/file.bak2026', '.obsidian/config.json',
                     'statsig-cache.json', '__pycache__/a.pyc', 'a/cache.pyc']:
            with self.subTest(path=path):
                self.assertTrue(sync.excluded(path))
        self.assertFalse(sync.excluded('knowledge/normal.md'))
        self.assertFalse(sync.excluded('trial-kandev-notes/a.md'))

    def test_only_values_replaced(self):
        cases = [
            ('TOKEN="12345678-1234-1234-1234-123456789abc" tail', 'TOKEN="[REDACTED]" tail'),
            ('ONEKVM_TOKEN=12345678-1234-1234-1234-123456789abc', 'ONEKVM_TOKEN=[REDACTED]'),
            ('CLI_API_TOKEN="synthetic-test-value-12345"', 'CLI_API_TOKEN="[REDACTED]"'),
            ('"cliApiToken": "synthetic-test-value-12345",', '"cliApiToken": "[REDACTED]",'),
            ('ANTHROPIC_AUTH_TOKEN=synthetic-test-value-12345', 'ANTHROPIC_AUTH_TOKEN=[REDACTED]'),
            ('Authorization: Bearer synthetic-test-value-12345', 'Authorization: Bearer [REDACTED]'),
            ("password='synthetic-test-value-12345'", "password='[REDACTED]'"),
            ('"api-key": "synthetic-test-value-12345"', '"api-key": "[REDACTED]"'),
        ]
        for before, after in cases:
            with self.subTest(before=before):
                counts = Counter()
                self.assertEqual(sync.redact(before, counts), after)
                self.assertEqual(sum(counts.values()), 1)

    def test_placeholders_unchanged_and_scan_clear(self):
        for value in ['$VAR', '${LONG_VARIABLE_NAME_HERE}', '<long-placeholder-name>',
                      '********************', '[REDACTED]']:
            for key in ['CLI_API_TOKEN=', 'ANTHROPIC_AUTH_TOKEN=', 'password=',
                        'Authorization: Bearer ', '"cliApiToken": "']:
                before = key + value + ('"' if key.endswith('"') else '')
                with self.subTest(before=before):
                    counts = Counter()
                    self.assertEqual(sync.redact(before, counts), before)
                    self.assertFalse(counts)
                    self.assertFalse(sync.scan({'a': ('file', before.encode(), 0o644)}, set()))

    def test_high_confidence_gate_blocks_each_family(self):
        for value in ['ghp_' + 'a' * 36, 'github_pat_' + 'a' * 36,
                      'gho_' + 'a' * 36, 'ghu_' + 'a' * 36, 'ghs_' + 'a' * 36,
                      'ghr_' + 'a' * 36, 'sk-ant-' + 'a' * 36, 'sk-' + 'a' * 32,
                      'AKIA' + 'A' * 16, '-----BEGIN RSA PRIVATE KEY-----',
                      'xoxb-' + 'a' * 20, 'eyJ' + 'a' * 12 + '.' + 'b' * 12 + '.' + 'c' * 12]:
            with self.subTest(value=value[:10]):
                self.assertTrue(sync.scan({'a': ('file', value.encode(), 0o644)}, set()))
        self.assertFalse(sync.scan({'a': ('file', b'sk-3fence-notear-task', 0o644)}, set()))

    def test_original_value_zero_occurrence_in_all_bytes(self):
        value = b'synthetic-test-value-12345'
        tree = {'binary': ('file', b'\xff\x00' + value, 0o644)}
        self.assertEqual(sync.scan(tree, {value}), {'original-value: binary': 1})
        self.assertFalse(sync.scan({'a': ('file', b'[REDACTED]', 0o644)}, {value}))

    def test_symlinks_absolute_outside_and_chain_discarded(self):
        tree = {'skills/good': ('link', b'adapted/good', 0o777),
                'abs': ('link', b'/tmp/private', 0o777),
                'outside': ('link', b'../private', 0o777),
                'chain': ('link', b'abs/child', 0o777),
                'loop': ('link', b'loop', 0o777)}
        self.assertTrue(sync.safe_link('skills/good', tree))
        for path in ['abs', 'outside', 'chain', 'loop']:
            self.assertFalse(sync.safe_link(path, tree))

    def test_missing_original_coordinate_fails_closed(self):
        with self.assertRaises(sync.GateError):
            sync.originals({})

    def test_medium_nonplaceholder_gate_blocks(self):
        tree = {'a': ('file', b'CLI_API_TOKEN=synthetic-test-value-12345', 0o644)}
        self.assertTrue(sync.scan(tree, set()))
        self.assertNotIn('synthetic-test-value', json.dumps(sync.scan(tree, set())))

    def test_references_report_excluded_targets(self):
        tree = {'dir/note.md': ('file', b'[[excluded]] [x](../excluded.md) [[normal]]', 0o644)}
        self.assertEqual(sync.references(tree, {'excluded.md'}), {'dir/note.md': 2})

    def test_dry_run_gate_failure_never_pushes(self):
        source = {'a': ('file', ('ghp_' + 'a' * 36).encode(), 0o644)}
        with mock.patch.object(sync, 'export', return_value=('a' * 40, source)), \
             mock.patch.object(sync, 'originals', return_value=set()), \
             mock.patch.object(sync, 'retained', return_value={}), \
             mock.patch.object(sync, 'push') as push, \
             mock.patch('sys.argv', ['agentsdb_sync', '--push']), \
             mock.patch('sys.stdout', new_callable=io.StringIO) as output:
            self.assertEqual(sync.main(), 1)
            self.assertEqual(json.loads(output.getvalue())['gate'], 'FAIL')
            push.assert_not_called()

    def test_export_uses_only_main_archive(self):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode='w', format=tarfile.PAX_FORMAT,
                          pax_headers={'comment': 'a' * 40}) as archive:
            item = tarfile.TarInfo('note.md')
            item.size = 3
            archive.addfile(item, io.BytesIO(b'WIP'))
        with mock.patch.object(sync, 'run', return_value=buf.getvalue()) as run:
            sha, tree = sync.export()
            self.assertEqual(sha, 'a' * 40)
            self.assertEqual(tree['note.md'][1], b'WIP')
            run.assert_called_once_with(['git', '-C', str(sync.VAULT), 'archive', 'main'])

    def test_retained_results_participate_in_gate(self):
        with tempfile.TemporaryDirectory() as temp, mock.patch.object(sync, 'MIRROR', Path(temp)):
            root = Path(temp) / 'results'
            root.mkdir()
            (root / 'bad.md').write_text('ghp_' + 'a' * 36)
            retained = sync.retained()
            self.assertIn('results/bad.md', retained)
            self.assertTrue(sync.scan(retained, set()))


if __name__ == '__main__':
    unittest.main()
