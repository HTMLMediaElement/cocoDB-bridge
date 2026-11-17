import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class SessionLinkTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "bin").mkdir()
        link = self.root / "bin/cocodb-session-link"
        link.write_bytes((ROOT / "bin/cocodb-session-link").read_bytes())
        link.chmod(0o700)
        self.log = self.root / "calls.jsonl"
        fake = ("#!/usr/bin/env python3\nimport json,sys\n"
                f"open({str(self.log)!r},'a').write(json.dumps(sys.argv[1:])+'\\n')\n")
        prod = self.root / "bin/cocodb-bridge-prod"
        self.body = self.root / "posted-body.md"
        prod.write_text(fake +
                        f"open({str(self.body)!r},'w').write(open(sys.argv[sys.argv.index('--body-file')+1]).read())\n" +
                        "print('{\"status\": \"sent\"}')\n")
        prod.chmod(0o700)
        gh = self.root / "gh"
        gh.write_text(fake + (
            "a=sys.argv[1:]\n"
            "if 'field-list' in a: print(json.dumps({'fields':[{'name':'执行会话','id':'F'}]}))\n"
            "elif 'item-list' in a: print(json.dumps({'items':[{'id':'I','content':{'number':19}}]}))\n"
            "elif 'view' in a: print(json.dumps({'id':'P'}))\n"))
        gh.chmod(0o700)
        self.env = {**os.environ, "COCODB_GH": str(gh)}

    def run_link(self, payload, work_item="issue:19"):
        return subprocess.run([str(self.root / "bin/cocodb-session-link"), work_item],
                              input=json.dumps(payload), env=self.env, capture_output=True, text=True)

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []

    def test_posts_signed_link_and_sets_project_field(self):
        url = "http://192.168.20.187:3006/sessions/abcdefgh-1234?view=full"
        result = self.run_link({"operation_id": "op", "hapi_url": url})
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.calls()
        message = next(c for c in calls if c and c[0] == "task-message")
        self.assertEqual(message[message.index("--issue") + 1], "19")
        self.assertEqual(message[message.index("--role") + 1], "control")
        self.assertEqual(self.body.read_text(),
                         f"执行会话：[打开 HAPI 会话 abcdefgh](<{url}>)\n\n"
                         "（HAPI 内网链接，可直接打开查看本子 Issue 的执行过程。）")
        self.assertFalse(Path(message[message.index("--body-file") + 1]).exists())
        edit = next(c for c in calls if "item-edit" in c)
        self.assertEqual(edit[edit.index("--text") + 1], url)
        self.assertEqual(edit[edit.index("--field-id") + 1], "F")

    def test_no_url_or_bad_input_is_silent(self):
        self.assertEqual(self.run_link({"operation_id": "op"}).returncode, 0)
        self.assertEqual(self.run_link({"hapi_url": "u"}, work_item="").returncode, 0)
        self.assertEqual(self.calls(), [])
