import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import hapi, journal
from bridge.cli import main


class FinishSyncTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'journal.sqlite'
        self.env = mock.patch.dict(os.environ, {'COCODB_JOURNAL': str(self.path)}, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)

    def cli(self, *args):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main(list(args))
        self.assertEqual(code, 0)
        return json.loads(output.getvalue())

    def operation(self):
        values = {'operation_id': 'op-1', 'slot_id': hapi.slot_id('T', 'W'),
                  'task_ref': 'T', 'work_item_id': 'W', 'machine_id': 'm',
                  'local_id': 'local-1', 'request_fingerprint': 'sha'}
        journal.start_operation(self.path, values)

    def test_work_item_create_passes_project_and_registers_references(self):
        body = self.path.parent / "brief.txt"
        body.write_text("brief", encoding="utf-8")
        with mock.patch("bridge.cli.issue_tree.create_work_item",
                        return_value={"status": "created", "issue_number": 12}) as create, \
             mock.patch("bridge.cli.work_item_references", return_value={"owner": "registered"}) as refs:
            result = self.cli("work-item", "create", "--repo", "a/b", "--parent", "7",
                              "--key", "plan", "--title", "Plan", "--body-file", str(body),
                              "--role", "owner", "--project", "VM_dev",
                              "--branch", "agent/vas3-x", "--type", "sa-dev")
        self.assertEqual(create.call_args.kwargs,
                         {"project": "VM_dev", "own_labels": ["branch:vas3", "type:sa-dev"]})
        self.assertEqual(create.call_args.args[-2:], ("brief", "owner"))
        refs.assert_called_once()
        self.assertEqual(result["hapi_reference"], {"owner": "registered"})

    def test_result_records_terminal_state_even_when_sync_fails(self):
        self.operation()
        failed = subprocess.CompletedProcess([], 1, '{"gate":"FAIL"}', '')
        with mock.patch('bridge.cli.subprocess.run', return_value=failed) as runner:
            result = self.cli('result', 'op-1', '--outcome', 'result_received')
        self.assertEqual(result['state'], 'completed')
        self.assertEqual(result['sync']['status'], 'failed')
        self.assertEqual(journal.operation(self.path, 'op-1')['state'], 'completed')
        args, kwargs = runner.call_args
        self.assertEqual(args[0][0], 'python3')
        self.assertEqual(args[0][-1], '--if-changed')
        self.assertEqual(kwargs['timeout'], 300)

    def test_publish_triggers_after_success_and_reports_sync_failure(self):
        failed = subprocess.CompletedProcess([], 1, '{"gate":"FAIL"}', '')
        with mock.patch('bridge.cli.issue_tree.publish_md', return_value={'status': 'published'}) as publish, \
             mock.patch('bridge.cli.subprocess.run', return_value=failed) as runner:
            result = self.cli('publish-md', '--task', 'T', '--work-item', 'W',
                              '--file', 'unused.md', '--message', 'done')
        self.assertEqual(result['sync']['status'], 'failed')
        publish.assert_called_once()
        runner.assert_called_once()

    def test_publish_without_push_does_not_sync(self):
        with mock.patch('bridge.cli.issue_tree.publish_md', return_value={'status': 'local'}), \
             mock.patch('bridge.cli.subprocess.run') as runner:
            result = self.cli('publish-md', '--task', 'T', '--work-item', 'W',
                              '--file', 'unused.md', '--message', 'done')
        self.assertNotIn('sync', result)
        runner.assert_not_called()

    def test_disabled_switch_skips_both_finish_triggers(self):
        self.operation()
        with mock.patch.dict(os.environ, {'COCODB_SYNC_ON_FINISH': '0'}), \
             mock.patch('bridge.cli.issue_tree.publish_md', return_value={'status': 'published'}), \
             mock.patch('bridge.cli.subprocess.run') as runner:
            published = self.cli('publish-md', '--task', 'T', '--work-item', 'W',
                                 '--file', 'unused.md', '--message', 'done')
            result = self.cli('result', 'op-1', '--outcome', 'result_received')
        self.assertEqual(published['sync'], {'status': 'disabled'})
        self.assertEqual(result['sync'], {'status': 'disabled'})
        runner.assert_not_called()


if __name__ == '__main__':
    unittest.main()
