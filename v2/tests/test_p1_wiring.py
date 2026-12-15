"""P1 file delivery and runtime-to-Vault pointer contracts."""
import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest

from v2.cli import main
from v2.handoff import harvest_result, reconcile_callbacks
from v2.labels import comparable
from v2.store import Store
from v2.task_context import sync_packages
from v2.tests.fakes import FakeGh
from v2.github_sync import GithubSync


class WiringTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.folder = self.root / 'runs/r1'
        self.folder.mkdir(parents=True)
        self.run = {'id': 'r1', 'attempted_at': 2000, 'created_at': 1000}
        self.meta = {'task_directory': str(self.root)}

    def harvest(self, text):
        self.run['evidence'] = {'outputs': [{'content': {'role': 'assistant',
            'content': {'type': 'text', 'text': text}}}]}
        return harvest_result(self.run, self.meta)

    def test_substantial_file_short_reply_or_filename_skips_result(self):
        path = self.folder / 'review.md'
        path.write_text('Evidence. ' * 100)
        self.assertEqual(self.harvest('See review.md'), str(path))
        self.assertEqual(self.harvest('See review.md ' + 'extra ' * 200), str(path))
        self.assertFalse((self.folder / 'result.md').exists())

    def test_unrelated_long_file_never_hides_short_correction(self):
        (self.folder / 'review.md').write_text('Outdated. ' * 120)
        result = self.folder / 'result.md'
        self.assertEqual(self.harvest('Correction: failed. See new-review.md'), str(result))
        self.assertIn('failed', result.read_text())

    def test_normalized_text_detects_long_duplicate(self):
        text = 'A distinct evidence statement. ' * 200
        path = self.folder / 'report.md'
        path.write_text(text.replace(' ', '\n'))
        self.assertEqual(self.harvest(text), str(path))
        self.assertFalse((self.folder / 'result.md').exists())

    def test_different_answer_is_saved_without_clobber(self):
        (self.folder / 'other.md').write_text('Other evidence. ' * 100)
        text = 'Native final answer with independent conclusions. ' * 100
        result = self.folder / 'result.md'
        self.assertEqual(self.harvest(text), str(result))
        self.assertEqual(result.read_text(), text.strip() + '\n')
        self.harvest('A later answer')
        self.assertEqual(result.read_text(), text.strip() + '\n')

    def test_old_empty_and_framework_files_do_not_suppress_result(self):
        for name in ('remit.md', 'ack-plan.md', 'reply.md', 'old.md'):
            path = self.folder / name
            path.write_text('Content. ' * 100)
            if name == 'old.md':
                os.utime(path, (1, 1))
        (self.folder / 'empty.md').touch()
        self.assertEqual(self.harvest('Final answer'), str(self.folder / 'result.md'))

    def test_annotate_survives_package_sync_and_rejects_relative(self):
        db = self.root / 'ledger.sqlite'
        task_root = self.root / 'tasks'
        gh = FakeGh()
        gh.add_issue(1, 'Root')
        with Store(db) as store:
            from v2.controller import Controller
            core = Controller(store, None, GithubSync(store, gh), task_root=task_root, project_roots_strict=False)
            core.add_task('example/repo', 1, title='Root')
            sync_packages(store, core.github, task_root)
        args = ['--db', str(db), 'annotate', 'example/repo#1', '--vault-task']
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(main(args + ['/vault/task']), 0)
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(main(args + ['relative']), 1)
        with Store(db) as store:
            sync_packages(store, GithubSync(store, gh), task_root)
        package = json.loads((task_root / 'example/repo/1/context.json').read_text())
        self.assertEqual(package['vault_task'], '/vault/task')
        self.assertNotIn('readme', package)
        self.assertNotIn('log', package)

    def test_callback_contains_delivery_path_and_reconciliation_is_idempotent(self):
        self.harvest('Native delivery')
        from v2.controller import Controller
        from v2.tests.fakes import child_dispatch
        with Store(':memory:') as store:
            core = Controller(store, None, project_roots_strict=False)
            root = core.add_task("org/repo", 1)["id"]
            child = core.add_task("org/repo", 2, parent=root, kind="worktree_coder", metadata=self.meta)["id"]
            store.attach(root, "owner", "owner-session", directory="/owner", machine_id="m")
            core.dispatch(child, "r1", "Work", spawn=child_dispatch("r1")["spawn"])
            store.set_run("r1", state="settled", evidence=self.run["evidence"])
            reconcile_callbacks(core)
            callback = store.runs(root)[-1]
            self.assertIn('delivery_path: ' + str(self.folder / 'result.md'), callback["prompt"])
            store.set_run(callback["id"], state="settled")
            reconcile_callbacks(core)
            self.assertEqual(len(store.runs(root)), 2)

    def test_label_aliases_and_prompt_budget(self):
        self.assertEqual(comparable('proj:vmdev'), comparable('proj:VM_dev'))
        self.assertEqual(comparable('proj:qemuxen'), comparable('proj:qemu-xen'))
        from v2.task_context import OWNER_PROMPT
        self.assertLessEqual(len(OWNER_PROMPT.read_bytes()), 1100)
        rules = OWNER_PROMPT.read_text(encoding="utf-8")
        for route in ("resolve(role=kind.role)", "delegate_result", "mcp__cocodb_owner__*", "obsidian-mcp-guard", "[ops]/[code]",
                      "[adv](advisor/decide", "项目worker,结论原样转给人类"):
            self.assertIn(route, rules)
