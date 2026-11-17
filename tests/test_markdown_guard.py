import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import test_completion_message_handoff as existing
from bridge import cli, markdown, message, issue_tree, journal, review


class GuardTests(unittest.TestCase):
    def test_wraps_bare_urls_that_glue_to_following_text(self):
        cases = {
            "见 http://192.168.20.187:59487/（11-23 到期）请留意":
                "见 <http://192.168.20.187:59487/>（11-23 到期）请留意",
            "会话：http://h:3006/sessions/abc：只读调查":
                "会话：<http://h:3006/sessions/abc>：只读调查",
            "（见 https://x.y/z），继续": "（见 <https://x.y/z>），继续",
            "https://h/sessions/abc后面紧跟中文": "<https://h/sessions/abc>后面紧跟中文",
            "https://h/x。结束": "<https://h/x>。结束",
            "(https://h/a(b))继续": "(<https://h/a(b)>)继续",
            "https://h/x（解释）": "<https://h/x>（解释）",
        }
        for source, expected in cases.items():
            with self.subTest(source=source):
                self.assertEqual(markdown.guarded(source), expected)

    def test_leaves_existing_links_code_and_markers_alone(self):
        body = ("已有 [说明](https://a.b/c) 与 <http://x.y/z>、`http://code/x`，"
                "以及\n\n```\ncurl http://fenced/x\n```\n\n"
                "<!-- cocodb:v1 role=owner kind=brief op=- seq=1 ts=1 sig=" + "0" * 64 + " -->")
        self.assertEqual(markdown.guarded(body, ignore=(message.MARKER_HEAD,)), body)

    def test_trailing_prose_punctuation_stays_outside_the_link(self):
        self.assertEqual(markdown.guarded("https://e.com/p. 正常"), "<https://e.com/p>. 正常")
        self.assertEqual(markdown.guarded("https://e.com/a?q=1&r=2."),
                         "<https://e.com/a?q=1&r=2>.")
        # A closer right after the URL is excluded from the wrapped part.
        self.assertEqual(markdown.guarded("https://e.com/p)"), "<https://e.com/p>)")

    def test_mixed_prose_and_protected_spans(self):
        protected = ('[说明](https://h/a(b)) <https://h/x> '
                     '![图](http://h/img) ``curl `http://h/code` ``\n'
                     '~~~text\nhttps://h/fenced\n~~~~\n'
                     '<!-- http://h/hidden -->')
        source = "http://h/before中文 " + protected + "\nhttp://h/after。"
        expected = "<http://h/before>中文 " + protected + "\n<http://h/after>。"
        self.assertEqual(markdown.guarded(source), expected)
        self.assertEqual(markdown.guarded(expected), expected)
        self.assertEqual(markdown.found(source), ["http://h/before", "http://h/after"])
        self.assertEqual(markdown.guarded("```\nhttp://h/unclosed"),
                         "```\nhttp://h/unclosed")

    def test_idempotent(self):
        once = markdown.guarded("见 http://h/x：说明")
        self.assertEqual(markdown.guarded(once), once)


class EntryTests(unittest.TestCase):
    setUp = existing.NewContractTests.setUp
    cli = existing.NewContractTests.cli

    def test_task_message_posts_guarded_and_signed_body(self):
        posted = []
        with mock.patch("bridge.message.gh_send",
                        side_effect=lambda repo, issue, body: posted.append(body) or 51):
            sent = self.cli("task-message", "--repo", "a/b", "--issue", 7, "--role", "owner",
                            "--kind", "brief", "--body-file", self.write("会话：http://h:3006/x：说明"))
        self.assertEqual(sent["status"], "sent")
        self.assertIn("<http://h:3006/x>：说明", posted[0])
        self.assertEqual(message.verify(posted[0])["valid"], True)

    def test_create_work_item_signs_guarded_body(self):
        created = {}
        def api(endpoint, method=None, payload=None, **_):
            if endpoint == "repos/a/b/issues" and method == "POST":
                created.update(payload)
                return {"id": 1, "number": 8, "node_id": "N"}
            return {}
        with mock.patch("bridge.issue_tree.api", side_effect=api), \
             mock.patch("bridge.issue_tree._created_project", return_value={}):
            result = issue_tree.create_work_item(self.path, "a/b", 7, "k", "标题",
                                                 "链接 http://h/x：说明", "owner")
        self.assertEqual(result["status"], "created")
        self.assertIn("<http://h/x>：说明", created["body"])
        self.assertTrue(message.verify(created["body"])["valid"])

    def test_resign_guards_body(self):
        original = message.sign("旧正文", "worker", "discussion", "op-1", 2, 456,
                                message.read_key())
        payloads = []
        def api(endpoint, method=None, payload=None, **_):
            if method is None:
                return {"body": original}
            payloads.append(payload)
            return {"id": 18}
        with mock.patch("bridge.issue_tree.api", side_effect=api):
            message.resign("a/b", "会话：http://h:3006/x：说明", comment_id=18)
        self.assertIn("<http://h:3006/x>：说明", payloads[0]["body"])
        self.assertTrue(message.verify(payloads[0]["body"])["valid"])

    def test_send_and_already_sent_use_same_guarded_hash(self):
        body = "会话：http://h/session后续"
        result = message.send(self.path, "a/b", 7, "control", "discussion", body,
                              sender=lambda *args: 51)
        self.assertEqual(result["status"], "sent")
        self.assertTrue(message.already_sent(self.path, "a/b", 7, "control", "discussion", body))
        self.assertTrue(message.already_sent(self.path, "a/b", 7, "control", "discussion",
                                             markdown.guarded(body)))

    def test_publish_md_guards_brief_without_changing_source(self):
        source = self.write("# Brief\n会话：http://h/session中文\n")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO work_items
                (task_ref,logical_key,work_item_id,title,created_at)
                VALUES ('a/b#7','plan','issue:8','Plan',1)""")
        def git(root, *args):
            return str(root) if args == ("rev-parse", "--show-toplevel") else "a" * 40
        with mock.patch("bridge.issue_tree.git", side_effect=git):
            result = issue_tree.publish_md(self.path, self.root, "a/b#7", "issue:8",
                                            source, "Brief")
        self.assertIn("<http://h/session>中文", (self.root / result["path"]).read_text())
        self.assertIn("http://h/session中文", source.read_text())

    def test_review_publish_guards_body(self):
        with mock.patch("bridge.issue_tree.api", return_value={}) as api:
            review.publish("a/b", {"number": 7, "head_sha": "a" * 40},
                           "成果：https://h/result。", "COMMENT")
        self.assertEqual(api.call_args.args[2]["body"], "成果：<https://h/result>。")

    def write(self, text):
        path = Path(tempfile.mkdtemp(dir=self.root)) / "body.md"
        path.write_text(text, encoding="utf-8")
        return path
