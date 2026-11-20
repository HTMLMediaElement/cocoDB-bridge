import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock

from bridge import issue_tree, journal, message, vault_task


class FakeGuard:
    """In-memory stand-in for the obsidian-mcp-guard stdio client."""

    def __init__(self):
        self.notes = {}
        self.calls = []

    def read(self, path):
        key = str(path)
        if key not in self.notes:
            raise RuntimeError("vault read failed: not_found")
        return self.notes[key]

    def create(self, path, content):
        key = str(path)
        self.calls.append(("create_note", key))
        if key in self.notes:
            return {"status": "existing", "text": self.notes[key]}
        self.notes[key] = content
        return {"status": "created"}

    def update(self, path, content):
        key = str(path)
        self.calls.append(("update_note", key))
        if key not in self.notes:
            raise RuntimeError("vault update_note failed: not_found")
        self.notes[key] = content
        return {"status": "updated"}


class VaultTaskTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.vault = self.root / "AGENTS"
        self.project = self.vault / "projects" / "VM_dev" / "tasks" / "active"
        self.project.mkdir(parents=True)
        (self.project.parent / "paused").mkdir()
        self.env = mock.patch.dict(os.environ, {
            "COCODB_VAULT": str(self.vault),
            "COCODB_VAULT_LAUNCHER": str(self.vault / "scripts/guard.py")})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.guard = FakeGuard()

    def git(self, *args):
        return subprocess.run(["git", "-C", str(self.vault), *args], text=True,
                              capture_output=True, check=True).stdout.strip()

    def init_repo(self):
        self.git("init", "-q", "-b", "main")
        self.git("-c", "user.name=t", "-c", "user.email=t@e", "commit", "-q",
                 "--allow-empty", "-m", "root")

    def test_task_id_is_readable_and_stable(self):
        self.assertEqual(vault_task.task_id("任务目录：父 Issue 按真实归属", "HTMLMediaElement/cocoDB#27"),
                         "task-issue-i27")
        self.assertEqual(vault_task.task_id("任务目录：Goal 研究", "HTMLMediaElement/cocodb#27"),
                         "task-goal-i27")
        self.assertEqual(vault_task.task_id("Goal 2.0 research", "a/b#13"), "task-goal-2-0-research-i13")
        with self.assertRaises(ValueError):
            vault_task.task_id("x", "a/b")

    def test_project_must_exist_in_vault(self):
        self.assertEqual(vault_task.root("VM_dev"), self.project)
        for bad in ("Missing", "../VM_dev", "", "a/b", "."):
            with self.subTest(project=bad), self.assertRaises(ValueError):
                vault_task.root(bad)

    def test_create_directory_never_rewrites_existing_task(self):
        first = vault_task.ensure_task_directory("task-demo-i27", "VM_dev", "a/b#27",
                                                 "演示任务", "说明正文", guard=self.guard)
        self.assertEqual(first["status"], "created")
        path = first["path"]
        self.assertEqual(path, self.project / "task-demo-i27" / "README.md")
        text = self.guard.read(path)
        self.assertIn("id: task-demo-i27", text)
        self.assertIn("type/task, status/active", text)
        self.assertIn("父 Issue：[a/b#27](https://github.com/a/b/issues/27)", text)
        self.assertIn("说明正文", text)
        self.assertIn("## 成果链接", text)
        edited = text.replace("说明正文", "人工修改后的正文")
        self.guard.notes[str(path)] = edited
        again = vault_task.ensure_task_directory("task-demo-i27", "VM_dev", "a/b#27",
                                                 "改名后的标题", "新正文", guard=self.guard)
        self.assertEqual(again["status"], "existing")
        self.assertEqual(self.guard.read(path), edited)

    def test_unrelated_note_is_not_adopted(self):
        path = vault_task.note_path("VM_dev", "task-demo-i27")
        self.guard.notes[str(path)] = "手写笔记"
        with self.assertRaises(RuntimeError):
            vault_task.ensure_task_directory("task-demo-i27", "VM_dev", "a/b#27",
                                             "演示任务", "正文", guard=self.guard)

    def test_commit_contains_only_the_task_directory(self):
        self.init_repo()
        (self.vault / "unrelated.md").write_text("外部改动")
        created = vault_task.ensure_task_directory("task-demo-i27", "VM_dev", "a/b#27",
                                                   "演示任务", "正文", guard=self.guard)
        created["path"].parent.mkdir(parents=True)
        created["path"].write_text(self.guard.read(created["path"]))
        report = vault_task.after_commit(created["path"].parent,
                                         "task: demo",
                                         runner=lambda *a, **k: subprocess.CompletedProcess(
                                             a[0], 0, json.dumps({"status": "unchanged"}), ""))
        self.assertEqual(report["commit"]["status"], "committed")
        self.assertEqual(report["commit"]["files"],
                         ["projects/VM_dev/tasks/active/task-demo-i27/README.md"])
        before = self.git("rev-parse", "HEAD")
        self.assertEqual(self.git("status", "--porcelain").splitlines(), ["?? unrelated.md"])
        self.assertEqual(report["sync"], {"status": "unchanged"})
        self.assertEqual(report["commit"]["sha"], before)
        self.assertFalse((self.root / "state").exists())

    def test_commit_scope_must_be_a_task_directory(self):
        self.init_repo()
        with self.assertRaises(ValueError):
            vault_task.git_commit(self.vault / "projects/VM_dev", "task: x")
        with self.assertRaises(ValueError):
            vault_task.git_commit(self.vault, "task: x")

    def test_unchanged_directory_retries_sync_without_a_commit(self):
        self.init_repo()
        created = vault_task.ensure_task_directory("task-demo-i27", "VM_dev", "a/b#27",
                                                   "演示任务", "正文", guard=self.guard)
        created["path"].parent.mkdir(parents=True)
        created["path"].write_text(self.guard.read(created["path"]))
        first = vault_task.after_commit(created["path"].parent, "task: demo",
                                        runner=lambda *a, **k: subprocess.CompletedProcess(
                                            a[0], 0, '{"status": "unchanged"}', ""))
        self.assertEqual(first["commit"]["status"], "committed")
        runner = mock.Mock(return_value=subprocess.CompletedProcess(
            [], 0, '{"status": "unchanged"}', ""))
        second = vault_task.after_commit(created["path"].parent, "task: demo", runner=runner)
        self.assertEqual(second["commit"], {"status": "unchanged", "files": []})
        self.assertEqual(second["sync"], {"status": "unchanged"})
        runner.assert_called_once()

    def test_sync_failure_does_not_advance_cursor_and_can_retry(self):
        cursor = self.root / "state" / "last_sync_sha"
        cursor.parent.mkdir()
        cursor.write_text("c" * 40 + "\n")
        with mock.patch.object(vault_task, "git_commit", return_value={"status": "committed"}), \
             mock.patch("bridge.cli.finish_sync", return_value={"status": "failed"}):
            report = vault_task.after_commit(self.project, "task: demo")
        self.assertEqual(report["sync"]["status"], "failed")
        self.assertEqual(cursor.read_text().strip(), "c" * 40)
        with mock.patch.object(vault_task, "git_commit", return_value={"status": "unchanged"}), \
             mock.patch("bridge.cli.finish_sync", return_value={"status": "synced"}) as sync:
            report = vault_task.after_commit(self.project, "task: demo")
        self.assertEqual(report["sync"]["status"], "synced")
        sync.assert_called_once()

    def test_guard_create_preserves_action(self):
        for action in ("created", "overwritten"):
            with self.subTest(action=action), \
                 mock.patch.object(vault_task.Guard, "call", return_value={"ok": True, "action": action}):
                result = vault_task.ensure_task_directory("task-demo-i27", "VM_dev", "a/b#27",
                                                         "演示", "正文")
            self.assertEqual(result["status"], action)

    def test_guard_reads_unwrapped_result_envelope(self):
        guard = vault_task.Guard()
        session = mock.MagicMock()

        async def call_tool(command, arguments):
            block = mock.Mock()
            block.text = json.dumps({"result": "\n".join(["---", "id: task-demo-i27", "---", ""])})
            result = mock.Mock(content=[block], structuredContent={"result": block.text[11:-2]},
                               isError=False)
            return result

        session.call_tool = call_tool
        session.initialize = mock.AsyncMock()
        session.__aenter__ = mock.AsyncMock(return_value=session)
        session.__aexit__ = mock.AsyncMock(return_value=False)
        context = mock.MagicMock()
        context.__aenter__ = mock.AsyncMock(return_value=(mock.Mock(), mock.Mock()))
        context.__aexit__ = mock.AsyncMock(return_value=False)
        mcp = types.ModuleType("mcp")
        mcp.ClientSession = None
        mcp.StdioServerParameters = lambda **kwargs: types.SimpleNamespace(**kwargs)
        client = types.ModuleType("mcp.client")
        stdio_module = types.ModuleType("mcp.client.stdio")
        stdio_module.stdio_client = None
        mcp.client = client
        client.stdio = stdio_module
        with mock.patch.dict(sys.modules, {"mcp": mcp, "mcp.client": client,
                                           "mcp.client.stdio": stdio_module}), \
             mock.patch("mcp.ClientSession", return_value=session), \
             mock.patch("mcp.client.stdio.stdio_client", return_value=context) as stdio:
            text = guard.read(vault_task.note_path("VM_dev", "task-demo-i27"))
        self.assertIsInstance(text, str)
        self.assertIn("id: task-demo-i27", text)
        params = stdio.call_args.args[0]
        self.assertEqual(params.args, [os.environ["COCODB_VAULT_LAUNCHER"]])
        self.assertEqual(params.env["HOST_VAULT_PATH"], str(self.vault.parent))

    def test_guard_source_normalizes_path_shapes(self):
        path = self.project / "task-demo-i27" / "README.md"
        self.assertEqual(vault_task.Guard()._source(path),
                         "AGENTS/projects/VM_dev/tasks/active/task-demo-i27/README.md")
        with self.assertRaises(ValueError):
            vault_task.Guard()._source(Path("/etc/passwd"))

    def test_result_links_are_added_once(self):
        created = vault_task.ensure_task_directory("task-demo-i27", "VM_dev", "a/b#27",
                                                   "演示", "正文", guard=self.guard)
        link = "https://github.com/a/b/blob/abc/results/a_b_27/issue-12.md"
        self.assertEqual(vault_task.record_result("VM_dev", "task-demo-i27", "issue:12", link,
                                                  guard=self.guard)["status"], "updated")
        once = self.guard.read(created["path"])
        self.assertIn(f"- [issue:12]({link})", once)
        self.assertNotIn("暂无。", once)
        self.assertEqual(vault_task.record_result("VM_dev", "task-demo-i27", "issue:12", link,
                                                  guard=self.guard)["status"], "unchanged")
        self.assertEqual(self.guard.read(created["path"]), once)
        other = "- [issue:13](https://github.com/a/b/blob/abc/results/c/issue-13.md)"
        vault_task.record_result("VM_dev", "task-demo-i27", "issue:13",
                                 "https://github.com/a/b/blob/abc/results/c/issue-13.md",
                                 guard=self.guard)
        text = self.guard.read(created["path"])
        self.assertIn(other, text)
        self.assertEqual(text.count("issue:12"), 1)

    def test_record_result_requires_note_identity(self):
        created = vault_task.ensure_task_directory("task-demo-i27", "VM_dev", "a/b#27",
                                                   "演示", "正文", guard=self.guard)
        link = "https://github.com/a/b/blob/abc/results/a_b_27/issue-12.md"
        result = vault_task.record_result("VM_dev", "task-demo-i27", "issue:12", link,
                                          guard=self.guard)
        self.assertEqual(result["status"], "updated")
        self.assertIn(link, self.guard.read(created["path"]))
        self.assertEqual(vault_task.record_result("VM_dev", "task-demo-i27", "issue:12", link,
                                                  guard=self.guard)["status"], "unchanged")
        self.assertEqual(vault_task.record_result("VM_dev", "task-demo-i27", "issue:12",
                                                  "http://insecure", guard=self.guard)["status"],
                         "skipped")


class WorkItemTaskDirectoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.sqlite"
        self.vault = self.root / "AGENTS"
        (self.vault / "projects/VM_dev/tasks/active").mkdir(parents=True)
        self.env = mock.patch.dict(os.environ, {
            "COCODB_HMAC_KEY_FILE": str(self.root / "key"), "COCODB_VAULT": str(self.vault)})
        self.env.start()
        self.addCleanup(self.env.stop)
        message.init_key()
        self.guard = FakeGuard()
        self.calls = []

    def runner(self, command, **kwargs):
        self.calls.append(command)
        if command[1:3] == ["api", "repos/a/b/issues"]:
            body = json.loads(kwargs["input"])["body"]
            return subprocess.CompletedProcess([], 0, json.dumps(
                {"id": 987, "number": 12, "node_id": "N", "body": body}), "")
        return subprocess.CompletedProcess([], 0, json.dumps({"number": 12}), "")

    def create(self, project="VM_dev"):
        with mock.patch.object(vault_task, "Guard", return_value=self.guard), \
             mock.patch.object(vault_task, "after_commit",
                               return_value={"commit": {"status": "committed"}, "sync": {}}):
            return issue_tree.create_work_item(self.path, "a/b", 7, "plan", "演示任务", "说明",
                                               "owner", self.runner, project=project)

    def test_missing_project_is_refused_before_any_side_effect(self):
        with self.assertRaises(ValueError):
            self.create("NoSuchProject")
        self.assertEqual(self.calls, [])
        self.assertEqual(issue_tree.work_item_list(self.path, "a/b#7"), [])
        self.assertEqual(self.guard.calls, [])

    def test_work_item_records_one_task_directory(self):
        first = self.create()
        self.assertEqual(first["task_directory"]["directory"],
                         vault_task.task_id("演示任务", "a/b#7"))
        self.assertEqual(first["task_directory"]["status"], "created")
        note = self.vault / "projects/VM_dev/tasks/active" / first["task_directory"]["directory"] / "README.md"
        self.assertIn("id: " + first["task_directory"]["directory"], self.guard.notes[str(note)])
        row = issue_tree.work_item_list(self.path, "a/b#7")[0]
        self.assertEqual((row["project"], row["task_directory"]),
                         ("VM_dev", first["task_directory"]["directory"]))
        again = self.create()
        self.assertEqual(again["task_directory"]["directory"], first["task_directory"]["directory"])
        self.assertEqual(again["task_directory"]["status"], "already")
        self.assertEqual(set(again["task_directory"]), set(first["task_directory"]))
        self.assertEqual(again["work_item_id"], "issue:12")
        self.assertEqual([c for c in self.guard.calls if c[0] == "create_note"].__len__(), 1)

    def test_existing_directory_retries_failed_sync(self):
        self.create()
        with mock.patch.object(vault_task, "git_commit", return_value={"status": "unchanged"}), \
             mock.patch("bridge.cli.finish_sync", side_effect=[{"status": "failed"},
                                                              {"status": "synced"}]) as sync:
            failed = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "演示任务", "说明",
                                                 "owner", self.runner, project="VM_dev")
            retried = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "演示任务", "说明",
                                                  "owner", self.runner, project="VM_dev")
        self.assertEqual(failed["task_directory"]["sync"], "failed")
        self.assertEqual(retried["task_directory"]["sync"], "synced")
        self.assertEqual(sync.call_count, 2)
        self.assertEqual(len(self.guard.calls), 1)

    def test_project_cannot_change_for_an_existing_work_item(self):
        (self.vault / "projects/hapi/tasks/active").mkdir(parents=True)
        self.create("VM_dev")
        with self.assertRaises(ValueError):
            self.create("hapi")

    def test_directory_failure_keeps_the_github_work_item(self):
        with mock.patch.object(vault_task, "Guard", return_value=self.guard), \
             mock.patch.object(vault_task, "after_commit", side_effect=RuntimeError("guard down")):
            result = issue_tree.create_work_item(self.path, "a/b", 7, "plan", "演示任务", "说明",
                                                 "owner", self.runner, project="VM_dev")
        self.assertEqual(result["work_item_id"], "issue:12")
        self.assertEqual(result["task_directory"]["status"], "failed")
        self.assertEqual(issue_tree.work_item_list(self.path, "a/b#7")[0]["issue_number"], 12)


if __name__ == "__main__":
    unittest.main()
