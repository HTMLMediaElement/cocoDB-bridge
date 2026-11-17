import contextlib
import copy
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import fix_links, message


class FixLinksTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        env = mock.patch.dict(os.environ, {
            "COCODB_HMAC_KEY_FILE": str(Path(self.temp.name) / "key")})
        env.start()
        self.addCleanup(env.stop)
        message.init_key()
        self.prefix = f"repos/{fix_links.REPO}/issues"
        self.signed = message.sign("会话：http://h/sessions/abc后续说明。", "worker",
                                   "discussion", "op-17", 3, 456, message.read_key())
        self.issues = [
            {"id": 100, "number": 7, "body": "入口：http://h/x（说明）", "user": {"login": "cocoDB-bot"}},
            {"id": 101, "number": 8, "body": "人类：http://h/x中文", "user": {"login": "human"}},
            {"id": 102, "number": 9, "body": self.signed, "user": {"login": "cocoDB-bot"}},
            {"id": 103, "number": 10, "body": "PR：http://h/pr中文", "user": {"login": "cocoDB-bot"},
             "pull_request": {}},
        ]
        self.comments = {
            7: [{"id": 21, "body": self.signed, "user": {"login": "cocoDB-bot"}},
                {"id": 22, "body": "人类：http://h/comment中文", "user": {"login": "human"}},
                {"id": 23, "body": "安全：<http://h/safe>", "user": {"login": "cocoDB-bot"}},
                {"id": 25, "body": "作者已删除：http://h/deleted中文", "user": None}],
            8: [{"id": 24, "body": "普通：http://h/comment。", "user": {"login": "cocoDB-bot"}}],
            9: [],
        }
        self.calls = []
        self.original = copy.deepcopy((self.issues, self.comments))

    def runner(self, command, **kwargs):
        self.calls.append((command, kwargs))
        self.assertEqual(command[1], "api")
        endpoint = command[2]
        self.assertTrue(endpoint.startswith(self.prefix))
        if endpoint == self.prefix + "?state=all&per_page=100":
            self.assertIn("--paginate", command)
            # Exercise slurped pagination, not just a flat single-page response.
            value = [self.issues[:2], self.issues[2:]]
        elif endpoint.endswith("/comments?per_page=100"):
            number = int(endpoint.split("/")[-2])
            self.assertIn("--paginate", command)
            value = [self.comments[number]]
        else:
            ident = int(endpoint.rsplit("/", 1)[-1])
            if "/comments/" in endpoint:
                value = next(c for comments in self.comments.values() for c in comments if c["id"] == ident)
            else:
                value = next(i for i in self.issues if i["number"] == ident)
            if "--method" in command:
                self.assertEqual(command[command.index("--method") + 1], "PATCH")
                self.assertEqual(value["user"]["login"], "cocoDB-bot")
                payload = json.loads(kwargs["input"])
                self.assertEqual(set(payload), {"body"})
                value.update(payload)
        return subprocess.CompletedProcess(command, 0, json.dumps(value), "")

    def test_default_dry_run_lists_changes_and_never_writes(self):
        changes = fix_links.run(runner=self.runner)
        self.assertEqual({(c["kind"], c["id"]) for c in changes},
                         {("issue", 7), ("issue", 9), ("comment", 21), ("comment", 24)})
        self.assertTrue(all(c["status"] == "planned" and c["changes"] for c in changes))
        self.assertEqual((self.issues, self.comments), self.original)
        self.assertFalse(any("--method" in command for command, _ in self.calls))
        rendered = json.dumps(changes, ensure_ascii=False)
        self.assertIn("http://h/", rendered)
        self.assertIn("<http://h/", rendered)

    def test_apply_resigns_preserving_all_metadata_and_keeps_humans(self):
        with mock.patch.object(message, "resign", wraps=message.resign) as resign:
            changes = fix_links.run(apply=True, runner=self.runner)
        self.assertEqual(resign.call_count, 2)
        self.assertTrue(all(c["status"] == "updated" for c in changes))
        for body in (self.issues[2]["body"], self.comments[7][0]["body"]):
            self.assertTrue(message.verify(body)["valid"])
            old = message.MARKER.fullmatch(self.signed)
            new = message.MARKER.fullmatch(body)
            self.assertEqual(old.groups()[1:6], new.groups()[1:6])
            self.assertNotEqual(old[7], new[7])
            self.assertIn("<http://h/sessions/abc>后续说明。", new[1])
            self.assertEqual(body.count(message.MARKER_HEAD), 1)
        self.assertEqual(self.issues[1], self.original[0][1])
        self.assertEqual(self.comments[7][1], self.original[1][7][1])
        self.assertEqual(self.issues[3], self.original[0][3])
        self.assertEqual(self.comments[8][0]["body"], "普通：<http://h/comment>。")
        self.assertEqual(fix_links.run(apply=True, runner=self.runner), [])

    def test_invalid_signature_is_skipped_not_downgraded_to_unsigned(self):
        self.comments[7][0]["body"] = self.signed.replace("sig=", "sig=f")
        changes = fix_links.run(apply=True, runner=self.runner)
        skipped = next(c for c in changes if c["id"] == 21)
        self.assertEqual(skipped["status"], "skipped")
        self.assertIn("invalid signature", skipped["reason"])
        self.assertFalse(any("--method" in command and command[2].endswith("/comments/21")
                             for command, _ in self.calls))

    def test_apply_does_not_overwrite_body_changed_after_scan(self):
        changed = "人类修订：http://h/changed中文"
        def runner(command, **kwargs):
            if command[2] == self.prefix + "/7" and "--method" not in command:
                self.issues[0]["body"] = changed
            return self.runner(command, **kwargs)
        changes = fix_links.run(apply=True, runner=runner)
        skipped = next(c for c in changes if c["kind"] == "issue" and c["id"] == 7)
        self.assertEqual(skipped["status"], "skipped")
        self.assertEqual(self.issues[0]["body"], changed)

    def test_cli_defaults_to_dry_run_apply_is_explicit(self):
        for argv, apply in (([], False), (["--apply"], True)):
            with mock.patch.object(fix_links, "run", return_value=[]) as run, \
                 contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(fix_links.main(argv), 0)
            run.assert_called_once_with(apply=apply)
            self.assertEqual(json.loads(output.getvalue())["dry_run"], not apply)
