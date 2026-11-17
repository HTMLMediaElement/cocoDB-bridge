import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge import issue_tree, journal, message


class IssueTreeTests(unittest.TestCase):
    def setUp(self):
        # Child label inheritance adds parent-label reads and a label attach to every
        # create; its own contract is covered by tests/test_labels.py.
        patcher = mock.patch.object(issue_tree, "INHERIT_LABELS", False)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.sqlite"
        self.env = mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": str(self.root / "key")})
        self.env.start()
        self.addCleanup(self.env.stop)
        message.init_key()

    @staticmethod
    def response(value, code=0):
        return subprocess.CompletedProcess([], code, json.dumps(value), "")

    def test_create_idempotent_and_attach_numeric_id(self):
        calls = []
        def runner(command, **kwargs):
            calls.append((command, kwargs))
            if command[1:3] == ["api", "repos/a/b/issues"]:
                body = json.loads(kwargs["input"])["body"]
                self.assertEqual(message.verify(body)["op"], "work-item:plan")
                return self.response({"id": 987, "number": 12, "node_id": "NODE", "body": body})
            return self.response({"number": 12})
        first = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "Plan", "brief",
                                            "owner", runner)
        again = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "Plan", "brief",
                                            "owner", runner)
        self.assertEqual(first["work_item_id"], "issue:12")
        self.assertEqual(again["issue_number"], 12)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1][0], ["gh-cocodb-agent", "api",
            "repos/a/b/issues/7/sub_issues", "--method", "POST", "--input", "-"])
        self.assertEqual(json.loads(calls[1][1]["input"]), {"sub_issue_id": 987})
        self.assertEqual(issue_tree.work_item_list(self.path, "a/b#7")[0]["logical_key"], "plan")

    def test_project_sync_add_once_resolves_option_and_caches_fields(self):
        calls = []
        added = False
        def runner(command, **kwargs):
            nonlocal added
            calls.append(command)
            if "item-list" in command:
                entries = [{"id": "ITEM", "content": {"number": 12, "repository": "a/b"}}] if added else []
                return self.response({"items": entries})
            if "item-add" in command:
                added = True
                return self.response({"id": "ITEM"})
            if "field-list" in command:
                return self.response({"fields": [
                    {"name": "Status", "id": "S", "options": [{"name": "Paused", "id": "P"}]},
                    {"name": "WaitingOn", "id": "W"}, {"name": "NextAction", "id": "N"},
                    {"name": "ContractRef", "id": "C"}]})
            if "view" in command:
                return self.response({"id": "PROJECT"})
            return self.response({})
        for _ in range(2):
            result = issue_tree.project_sync(self.path, "org", 3, "a/b", 12,
                status="Paused", waiting_on="人类", next_action="审阅成果",
                contract_ref="https://example.test/plan", runner=runner)
            self.assertEqual(result["status"], "synced")
        self.assertEqual(sum("item-add" in call for call in calls), 1)
        self.assertEqual([call[call.index("--single-select-option-id") + 1]
                          for call in calls if "--single-select-option-id" in call], ["P", "P"])
        self.assertEqual(sum("field-list" in call for call in calls), 2)
        with self.assertRaisesRegex(ValueError, "Status option"):
            issue_tree.project_sync(self.path, "org", 3, "a/b", 12,
                                    status="Unknown", runner=runner)

    def test_create_task_and_project_parent_child_failure_is_reported(self):
        calls = []
        def runner(command, **kwargs):
            calls.append((command, kwargs))
            if command[1:3] == ["api", "repos/a/b/issues"]:
                self.assertEqual(json.loads(kwargs["input"])["type"], "Task")
                return self.response({"id": 987, "number": 12, "node_id": "NODE"})
            return self.response({})
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "org", "COCODB_PROJECT_NUMBER": "3",
                                        "COCODB_CONTRACT_REF": "plan"}), \
             mock.patch("bridge.issue_tree.project_sync", side_effect=[{"status": "synced"},
                 RuntimeError("offline"), {"status": "synced"}, {"status": "synced"}]) as sync:
            first = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "Plan", "brief",
                                                "owner", runner)
            again = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "Plan", "brief",
                                                "owner", runner)
        self.assertEqual(first["project"]["parent"]["status"], "synced")
        self.assertEqual(first["project"]["child"]["status"], "failed")
        self.assertEqual(again["project"]["child"]["status"], "synced")
        self.assertEqual(sync.call_args_list[1].kwargs["contract_ref"], "plan")
        self.assertEqual(len(calls), 2)

    def test_project_unconfigured_skips_without_network(self):
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "", "COCODB_PROJECT_NUMBER": ""}), \
             mock.patch("bridge.issue_tree.project_sync") as sync:
            result = issue_tree.configured_project(self.path, "a/b", 7)
        self.assertEqual(result, {"status": "skipped"})
        sync.assert_not_called()

    def test_unknown_intent_reconciles_without_second_create(self):
        calls = []
        signed = []
        def uncertain(command, **kwargs):
            calls.append(command)
            signed.append(json.loads(kwargs["input"])["body"])
            return self.response({}, 1)
        first = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "Plan", "brief",
                                            "owner", uncertain)
        self.assertEqual(first["status"], "unknown")
        def absent(command, **kwargs):
            calls.append(command)
            return self.response([[]])
        second = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "Plan", "brief",
                                             "owner", absent)
        self.assertEqual(second["status"], "unknown")
        self.assertEqual(sum("--method" in command and "repos/a/b/issues" in command
                             for command in calls), 1)
        def found(command, **kwargs):
            calls.append(command)
            if "--method" in command:
                return self.response({"number": 12})
            if command[2].endswith("/sub_issues"):
                return self.response([[]])
            return self.response([[{"id": 987, "number": 12, "node_id": "NODE",
                                   "body": signed[0]}]])
        recovered = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "Plan", "brief",
                                                "owner", found)
        self.assertEqual(recovered["issue_number"], 12)
        self.assertEqual(sum("--method" in command and command[2] == "repos/a/b/issues"
                             for command in calls), 1)

    def test_execution_signature_and_human_fields_untouched(self):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO work_items
                (task_ref,logical_key,work_item_id,issue_number,issue_node_id,title,created_at)
                VALUES ('a/b#7','plan','issue:12',12,'NODE','Plan',1)""")
        journal.set_hold(self.path, "a/b#7", "issue:12", True, 4, "event")
        calls = []
        def runner(command, **kwargs):
            calls.append(command)
            if "field-list" in command:
                return self.response({"fields": [{"name": "Execution", "id": "FIELD"}]})
            if "view" in command:
                return self.response({"id": "PROJECT"})
            if "item-list" in command:
                return self.response({"items": []})
            if "item-add" in command:
                return self.response({"id": "ITEM"})
            return self.response({"ok": True})
        result = issue_tree.project_execution(self.path, "org", 3, "a/b", 12, True,
                                              "turn-9", runner)
        self.assertRegex(result["text"], r"^seq=4 observed_at=.*Z hold=true active_turn=turn-9 sig=[0-9a-f]{16}$")
        self.assertTrue(issue_tree.verify_execution(result["text"])["valid"])
        self.assertFalse(issue_tree.verify_execution(result["text"].replace("turn-9", "turn-8"))["valid"])
        edit = next(command for command in calls if "item-edit" in command)
        self.assertEqual(edit[edit.index("--field-id") + 1], "FIELD")
        self.assertEqual(edit[edit.index("--text") + 1], result["text"])
        self.assertFalse(any(field in command for command in calls
                             for field in ("Stage", "WaitingOn", "NextAction")))
        issue_tree.project_execution(self.path, "org", 3, "a/b", 12, True, "turn-9", runner)
        self.assertEqual(sum("field-list" in command for command in calls), 1)

    def test_execution_for_never_parked_work_item(self):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO work_items
                (task_ref,logical_key,work_item_id,issue_number,issue_node_id,title,created_at)
                VALUES ('a/b#7','fresh','issue:13',13,'NODE13','Fresh',1)""")
        def runner(command, **kwargs):
            if "field-list" in command:
                return self.response({"fields": [{"name": "Execution", "id": "FIELD"}]})
            if "view" in command:
                return self.response({"id": "PROJECT"})
            if "item-list" in command:
                return self.response({"items": []})
            if "item-add" in command:
                return self.response({"id": "ITEM"})
            return self.response({"ok": True})
        result = issue_tree.project_execution(self.path, "org", 3, "a/b", 13, False, "none", runner)
        self.assertRegex(result["text"], r"^seq=0 .* hold=false active_turn=none sig=")
        with self.assertRaises(ValueError):
            issue_tree.project_execution(self.path, "org", 3, "a/b", 13, True, "none", runner)

    def test_publish_only_target_and_record_evidence(self):
        repo = self.root / "results"
        repo.mkdir()
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True)
        (repo / "staged.txt").write_text("staged")
        subprocess.run(["git", "-C", str(repo), "add", "staged.txt"], check=True)
        source = self.root / "result.md"
        source.write_text("# Done\n")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO work_items
                (task_ref,logical_key,work_item_id,issue_number,issue_node_id,title,created_at)
                VALUES ('a/b#7','plan','issue:12',12,'NODE','Plan',1)""")
        result = issue_tree.publish_md(self.path, repo, "a/b#7", "issue:12", source, "Result")
        files = subprocess.run(["git", "-C", str(repo), "show", "--pretty=format:",
                                "--name-only", "HEAD"], capture_output=True, text=True, check=True)
        self.assertEqual(files.stdout.strip(), result["path"])
        self.assertEqual(len(result["commit_sha"]), 40)
        self.assertEqual(subprocess.run(["git", "-C", str(repo), "diff", "--cached", "--name-only"],
            capture_output=True, text=True, check=True).stdout.strip(), "staged.txt")
        self.assertEqual(issue_tree.work_item_list(self.path, "a/b#7")[0]["evidence_refs"],
                         json.dumps([result["evidence_ref"]]))

    def test_publish_rejects_non_git_directory(self):
        with self.assertRaises(RuntimeError):
            issue_tree.publish_md(self.path, self.root, "T", "W", self.root / "x.md", "x")

    def test_publish_push_uses_agent_credential_and_returns_link(self):
        repo = self.root / "assets"
        repo.mkdir()
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        subprocess.run(["git", "-C", str(repo), "remote", "add", "origin",
                        "git@github.com:OWNER/assets.git"], check=True)
        source = self.root / "result.md"
        source.write_text("# Done\n")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO work_items
                (task_ref,logical_key,work_item_id,issue_number,issue_node_id,title,created_at)
                VALUES ('OWNER/NAME#7','plan','issue:12',12,'NODE','Plan',1)""")
        original = issue_tree.git
        calls = []
        def fake_git(root, *args):
            calls.append(args)
            if "push" in args:
                return ""
            return original(root, *args)
        with mock.patch.object(issue_tree, "git", side_effect=fake_git):
            result = issue_tree.publish_md(self.path, repo, "OWNER/NAME#7", "issue:12",
                                           source, "Result", push=True)
        self.assertEqual(result["status"], "published")
        self.assertEqual(result["path"], "results/OWNER-NAME-7/issue-12.md")
        self.assertEqual(result["evidence_ref"],
                         f"git:{result['commit_sha']}:{result['path']}")
        self.assertEqual(result["url"],
                         f"https://github.com/OWNER/assets/blob/{result['commit_sha']}/{result['path']}")
        push = next(args for args in calls if "push" in args)
        self.assertEqual(push[-3:], ("push", "origin", "HEAD:main"))
        self.assertIn("credential.helper=!" + str(Path(__file__).resolve().parents[1]
                         / "bin/gh-cocodb-agent") + " auth git-credential", push)
        self.assertIn("user.name=cocoDB-bot", next(args for args in calls if "commit" in args))
        source.write_text("# Updated\n")
        calls.clear()
        with mock.patch.dict(os.environ, {"COCODB_RESULTS_REPO": str(repo)}), \
             mock.patch.object(issue_tree, "git", side_effect=fake_git):
            automatic = issue_tree.publish_md(self.path, None, "OWNER/NAME#7",
                                              "issue:12", source, "Update")
        self.assertEqual(automatic["status"], "published")
        self.assertEqual(sum("push" in args for args in calls), 1)

    def test_publish_push_failure_is_unknown_and_keeps_commit(self):
        repo = self.root / "assets"
        repo.mkdir()
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        subprocess.run(["git", "-C", str(repo), "remote", "add", "origin",
                        "https://github.com/OWNER/assets.git"], check=True)
        source = self.root / "result.md"
        source.write_text("# Done\n")
        with journal.connect(self.path, write=True) as conn:
            conn.execute("""INSERT INTO work_items
                (task_ref,logical_key,work_item_id,issue_number,issue_node_id,title,created_at)
                VALUES ('OWNER/NAME#7','plan','issue:12',12,'NODE','Plan',1)""")
        original = issue_tree.git
        def fake_git(root, *args):
            if "push" in args:
                raise RuntimeError("git command failed")
            return original(root, *args)
        with mock.patch.object(issue_tree, "git", side_effect=fake_git):
            result = issue_tree.publish_md(self.path, repo, "OWNER/NAME#7", "issue:12",
                                           source, "Result", push=True)
        self.assertEqual(result["status"], "unknown")
        self.assertEqual(original(repo, "rev-parse", "HEAD"), result["commit_sha"])
