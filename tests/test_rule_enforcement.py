"""入口校验与全局扫描：派发归属、模型白名单、停止会话、结果补登、未签名审计、中文校验。"""

import contextlib
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from unittest import mock

from bridge import checks, hapi, journal, message, poll
from bridge.cli import main


REGISTRY = {"version": 2, "models": {
    "sol61": {"backend": "dsh", "model": "gpt-6.1-sol"},
    "flash_amd": {"backend": "dsh", "model": "DeepSeek-V4.1-Flash"},
    "luna": {"backend": "codex", "model": "gpt-6-luna"},
    "opus_claude": {"backend": "claude", "model": "claude-opus-5-5"},
}}


class Base(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.sqlite"
        self.keys = Path(self.temp.name) / "key"
        self.registry = Path(self.temp.name) / "agent-roles.json"
        self.registry.write_text(json.dumps(REGISTRY), encoding="utf-8")
        env = mock.patch.dict(os.environ, {
            "COCODB_JOURNAL": str(self.path), "COCODB_HMAC_KEY_FILE": str(self.keys),
            "COCODB_AGENT_ROLES": str(self.registry), "COCODB_HUMAN": "owner",
            "COCODB_BOT": "bot", "COCODB_SYNC_ON_FINISH": "0"}, clear=True)
        env.start()
        self.addCleanup(env.stop)

    def touch_journal(self):
        journal.connect(self.path, write=True).close()

    def work_item(self, task="o/r#7", item="issue:12", number=12):
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO work_items (task_ref,work_item_id,logical_key,"
                         "issue_number,title,created_at) VALUES (?,?,?,?,?,?)",
                         (task, item, item, number, item, 1))

    def operation(self, state="delivering", session="s-1", task="o/r#7", item="issue:12"):
        values = {"operation_id": "op-1", "slot_id": hapi.slot_id(task, item),
                  "task_ref": task, "work_item_id": item, "machine_id": "m",
                  "local_id": "l-1", "request_fingerprint": "sha"}
        journal.start_operation(self.path, values)
        journal.update_operation(self.path, "op-1", state, hapi_session_id=session)
        return journal.operation(self.path, "op-1")

    def cli(self, *args, ok=True):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = main(list(map(str, args)))
        self.assertEqual(code == 0, ok, err.getvalue())
        return json.loads(out.getvalue()) if ok and out.getvalue() else err.getvalue()


class DispatchGateTests(Base):
    def test_parent_issue_required(self):
        self.work_item()
        with self.assertRaises(ValueError) as caught:
            checks.check_slot(self.path, "o/r#12", "issue:12")
        self.assertIn("o/r#7", str(caught.exception))

    def test_work_item_must_be_registered(self):
        self.work_item()
        with self.assertRaises(ValueError) as caught:
            checks.check_slot(self.path, "o/r#7", "issue:99")
        self.assertIn("issue:12", str(caught.exception))

    def test_unknown_task_lists_nothing_registered(self):
        self.touch_journal()
        with self.assertRaises(ValueError) as caught:
            checks.check_slot(self.path, "o/r#7", "issue:12")
        self.assertIn("work-item create", str(caught.exception))

    def test_model_must_match_session_type(self):
        checks.check_model("dsh", "gpt-6.1-sol")
        with self.assertRaises(ValueError) as caught:
            checks.check_model("codex", "gpt-6.1-sol")
        self.assertIn("luna", str(caught.exception))

    def test_unknown_model_lists_available(self):
        with self.assertRaises(ValueError) as caught:
            checks.check_model("dsh", "gpt-5-imaginary")
        message = str(caught.exception)
        self.assertIn("sol61", message)
        self.assertIn("flash_amd", message)

    def test_unattended_permission_mode_enforced(self):
        checks.check_permission("codex", "yolo")
        with self.assertRaises(ValueError):
            checks.check_permission("codex", "default")
        with self.assertRaises(ValueError):
            checks.check_permission("claude", "autoReview")

    def test_dsh_takes_no_explicit_permission_mode(self):
        # HAPI 对 dsh 拒绝任何显式 permissionMode；省略才是无人值守。
        checks.check_permission("dsh", None)
        with self.assertRaises(ValueError):
            checks.check_permission("dsh", "bypassPermissions")

    def test_cli_rejects_before_creating_operation(self):
        self.work_item()
        with mock.patch.dict(os.environ, {"HAPI_PUBLIC_URL": "http://hapi.local",
                                          "HAPI_ACCESS_TOKEN": "t"}):
            err = self.cli("dispatch", "--task", "o/r#7", "--work-item", "issue:99",
                           "--machine", "m", "--agent", "dsh", "--model", "sol61",
                           "--permission-mode", "yolo", "--dir", self.temp.name,
                           "--prompt-file", self.write_prompt(), "--contract-revision", "v3",
                           "--role", "code", ok=False)
        self.assertIn("issue:99", err)
        with sqlite3.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM operations").fetchone()[0], 0)

    def write_prompt(self):
        target = Path(self.temp.name) / "prompt.txt"
        target.write_text("执行任务", encoding="utf-8")
        return target


class SpeechTests(Base):
    def test_chinese_required(self):
        self.assertEqual(checks.check_text("plain english only"), "发言必须包含中文")
        self.assertIsNone(checks.check_text("中文发言"))

    def test_phase_codename_rejected(self):
        for text in ("按 P0-a 继续", "W3-a 已完成", "见 P2-A2d"):
            self.assertIn("内部阶段代号", checks.check_text(text) or "")

    def test_length_limit_only_when_asked(self):
        self.assertIsNone(checks.check_text("中文", 10))
        self.assertIn("UTF-16", checks.check_text("中文" * 10, 10) or "")

    def test_task_message_rejects_with_reason(self):
        message.init_key()
        self.touch_journal()
        body = Path(self.temp.name) / "body.md"
        body.write_text("W3-a 进展", encoding="utf-8")
        err = self.cli("task-message", "--repo", "o/r", "--issue", "7", "--role", "owner",
                       "--kind", "brief", "--body-file", body, ok=False)
        self.assertIn("内部阶段代号", err)
        with sqlite3.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM messages_out").fetchone()[0], 0)


class CancelTests(Base):
    def test_cancel_confirms_only_after_session_stopped(self):
        self.operation(state="running")
        client = mock.Mock()
        client.get.return_value = {"session": {"thinking": False, "active": False}}
        result = hapi.stop(self.path, "op-1", "人工取消", client)
        self.assertEqual(result["state"], "cancelled")
        self.assertEqual(result["cancel"], "confirmed")
        self.assertEqual([call.args[0] for call in client.post.call_args_list],
                         ["/api/sessions/s-1/abort", "/api/sessions/s-1/archive"])

    def test_cancel_unknown_keeps_slot_occupied(self):
        self.operation(state="running")
        client = mock.Mock()
        client.get.return_value = {"session": {"thinking": True}}
        result = hapi.stop(self.path, "op-1", "人工取消", client)
        self.assertEqual(result["state"], "cancel_unknown")
        self.assertEqual(journal.operation(self.path, "op-1")["state"], "cancel_unknown")
        # 名额仍被占用：同一 slot 上的新请求会关联回正在取消的 attempt，而不是新开。
        attached, created = journal.start_operation(self.path, {"operation_id": "op-2",
            "slot_id": hapi.slot_id("o/r#7", "issue:12"), "task_ref": "o/r#7",
            "work_item_id": "issue:12", "machine_id": "m", "local_id": "l-2",
            "request_fingerprint": "sha"})
        self.assertFalse(created)
        self.assertEqual(attached["operation_id"], "op-1")
        with self.assertRaises(ValueError):
            journal.start_operation(self.path, {"operation_id": "op-3",
                "slot_id": hapi.slot_id("o/r#7", "issue:12"), "task_ref": "o/r#7",
                "work_item_id": "issue:12", "machine_id": "m", "local_id": "l-3",
                "request_fingerprint": "sha"}, parent_operation_id="op-1")

    def test_abort_failure_does_not_report_cancelled(self):
        self.operation(state="running")
        client = mock.Mock()
        client.post.side_effect = hapi.HapiError("transport failure", unknown=True)
        client.get.side_effect = hapi.HapiError("transport failure", unknown=True)
        result = hapi.stop(self.path, "op-1", "人工取消", client)
        self.assertEqual(result["state"], "cancel_unknown")
        self.assertNotEqual(result["state"], "cancelled")


class ReviewFindingTests(Base):
    def test_missing_thinking_field_is_not_treated_as_stopped(self):
        self.operation(state="running")
        client = mock.Mock()
        client.get.return_value = {"session": {"id": "s-1"}}  # 没有 thinking
        result = hapi.stop(self.path, "op-1", "人工取消", client)
        self.assertEqual(result["state"], "cancel_unknown")
        self.assertNotEqual(result["state"], "cancelled")

    def test_new_comment_is_not_skipped_by_existing_cursor(self):
        self.work_item()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO command_cursors VALUES ('o/r',12,5)")
        polled = []

        def runner(command, **kwargs):
            endpoint = next((part for part in command if part.startswith("repos/")), "")
            if endpoint.endswith("/comments"):
                # 游标是 5，但最新评论已到 9：必须继续处理。
                return mock.Mock(returncode=0, stdout=json.dumps(
                    [{"id": 9, "body": "普通讨论", "user": {"login": "owner", "type": "User"},
                      "created_at": "2026-11-16T00:00:00Z",
                      "updated_at": "2026-11-16T00:00:00Z"}]))
            if "/issues/" in endpoint:
                return mock.Mock(returncode=0, stdout=json.dumps(
                    {"state": "open", "updated_at": "2026-11-16T00:00:00Z"}))
            return mock.Mock(returncode=0, stdout="[]")

        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "", "COCODB_PROJECT_NUMBER": ""}):
            with mock.patch.object(hapi.Client, "get", return_value={"sessions": []}), \
                 mock.patch("bridge.poll.poll_commands",
                            side_effect=lambda *a, **k: polled.append(a[2]) or []):
                poll.sweep(self.path, runner=runner)
        self.assertIn(12, polled)  # 有新评论的子 Issue 必须处理

    def test_no_new_comment_skips_without_polling(self):
        self.work_item()
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO command_cursors VALUES ('o/r',12,9)")
        polled = []

        def runner(command, **kwargs):
            endpoint = next((part for part in command if part.startswith("repos/")), "")
            if endpoint.endswith("/comments"):
                return mock.Mock(returncode=0, stdout=json.dumps([{"id": 9}]))
            if "/issues/" in endpoint:
                return mock.Mock(returncode=0, stdout=json.dumps(
                    {"state": "open", "updated_at": "2026-11-16T00:00:00Z"}))
            return mock.Mock(returncode=0, stdout="[]")

        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "", "COCODB_PROJECT_NUMBER": ""}):
            with mock.patch.object(hapi.Client, "get", return_value={"sessions": []}), \
                 mock.patch("bridge.poll.poll_commands",
                            side_effect=lambda *a, **k: polled.append(a[2]) or []):
                poll.sweep(self.path, runner=runner)
        self.assertNotIn(12, polled)  # 无新评论的子 Issue 不拉取


class SecondRoundFindingsTests(Base):
    def test_registry_name_resolves_to_registered_model(self):
        self.work_item()
        resolved = checks.dispatch_check(self.path, "o/r#7", "issue:12", "dsh", "sol61", None)
        self.assertEqual(resolved, "gpt-6.1-sol")

    def test_usage_limited_session_keeps_slot(self):
        self.work_item()
        self.operation(state="running")
        runner = mock.Mock(return_value=mock.Mock(returncode=0, stdout="[]"))
        registered = poll.auto_result(self.path, "o/r#7", "issue:12", ["r-12"],
                                      {"s-1": {"thinking": False, "usageLimited": True}},
                                      runner=runner)
        self.assertEqual(registered, {})
        self.assertEqual(journal.operation(self.path, "op-1")["state"], "running")

    def test_written_value_not_rewritten_for_child_pass(self):
        self.work_item()
        state = {"status": "Todo", "waitingOn": "Owner"}
        edits = []

        def runner(command, **kwargs):
            endpoint = next((part for part in command if part.startswith("repos/")), "")
            if command[1:3] == ["project", "item-list"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"items": [
                    {"id": "i7", "status": state["status"], "waitingOn": state["waitingOn"],
                     "content": {"number": 7, "repository": "o/r"}},
                    {"id": "i12", "status": state["status"], "waitingOn": state["waitingOn"],
                     "content": {"number": 12, "repository": "o/r"}}]}))
            if command[1:3] == ["project", "field-list"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"fields": [
                    {"id": "f-status", "name": "Status",
                     "options": [{"id": "o-progress", "name": "In Progress"}]},
                    {"id": "f-waiting", "name": "WaitingOn"}]}))
            if command[1:3] == ["project", "view"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"id": "P1"}))
            if command[1:3] == ["project", "item-edit"]:
                edits.append(command)
                state["status"] = "In Progress"
                return mock.Mock(returncode=0, stdout="")
            if endpoint.endswith("/comments"):
                return mock.Mock(returncode=0, stdout=json.dumps([]))
            if "/issues/" in endpoint:
                return mock.Mock(returncode=0, stdout=json.dumps(
                    {"state": "open", "updated_at": "2026-11-16T00:00:00Z"}))
            return mock.Mock(returncode=0, stdout="[]")

        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "o",
                                          "COCODB_PROJECT_NUMBER": "1"}):
            with mock.patch.object(hapi.Client, "get", return_value={"sessions": []}):
                poll.sweep(self.path, runner=runner)
        status_edits = [c for c in edits if "--single-select-option-id" in c]
        # 两个条目各写一次，不会因为缓存未更新而重复写。
        self.assertEqual(len(status_edits), 2)


class ThirdRoundFindingsTests(Base):
    def test_null_thinking_is_unknown_not_stopped(self):
        self.operation(state="running")
        client = mock.Mock()
        client.get.return_value = {"session": {"id": "s-1", "thinking": None}}
        self.assertEqual(hapi.stop(self.path, "op-1", "人工取消", client)["state"],
                         "cancel_unknown")

    def test_idle_session_without_end_evidence_keeps_slot(self):
        self.work_item()
        self.operation(state="running")
        runner = mock.Mock(return_value=mock.Mock(returncode=0, stdout="[]"))
        for session in ({"thinking": False}, {"id": "s-1"}):
            registered = poll.auto_result(self.path, "o/r#7", "issue:12", ["r-12"],
                                          {"s-1": session}, runner=runner)
            self.assertEqual(registered, {})
            self.assertEqual(journal.operation(self.path, "op-1")["state"], "running")

    def test_ended_session_is_registered_as_missing_result(self):
        self.work_item()
        self.operation(state="running")
        runner = mock.Mock(return_value=mock.Mock(returncode=0, stdout="[]"))
        registered = poll.auto_result(self.path, "o/r#7", "issue:12", ["r-12"],
                                      {"s-1": {"active": False, "thinking": False}},
                                      runner=runner)
        self.assertIn("op-1", registered)
        self.assertEqual(journal.operation(self.path, "op-1")["outcome"], "finished_no_report")

    def test_wake_parses_string_content(self):
        session_id = "s-1"
        client = mock.Mock()
        client.get.return_value = {"messages": [
            {"content": "usage limit reached; resets at 2026-11-17T00:00:00Z"}]}
        cache = mock.Mock()
        cache.sessions.return_value = {session_id: {"active": True, "thinking": False}}
        now = datetime(2026, 11, 17, 1, tzinfo=timezone.utc)
        self.touch_journal()
        woken = poll.wake_usage_limited(self.path, cache, client, now=now)
        self.assertEqual(woken, [session_id])

    def test_result_phase_resumes_from_cursor(self):
        for number in (12, 13, 14):
            self.work_item(item=f"issue:{number}", number=number)
        with journal.connect(self.path, write=True) as conn:
            conn.execute("INSERT INTO scan_state VALUES (1,0,?,0,0)",
                         (poll.PHASE + 1,))
        seen = []

        def runner(command, **kwargs):
            endpoint = next((part for part in command if part.startswith("repos/")), "")
            if endpoint.endswith("/comments"):
                return mock.Mock(returncode=0, stdout=json.dumps([{"id": 9}]))
            if "/issues/" in endpoint:
                return mock.Mock(returncode=0, stdout=json.dumps({"state": "open"}))
            return mock.Mock(returncode=0, stdout="[]")

        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "", "COCODB_PROJECT_NUMBER": ""}):
            with mock.patch.object(hapi.Client, "get", return_value={"sessions": []}), \
                 mock.patch("bridge.poll.poll_commands", return_value=[]), \
                 mock.patch("bridge.poll.auto_result",
                            side_effect=lambda p, t, w, *a, **k: seen.append(w) or {}):
                poll.sweep(self.path, runner=runner)
        # 游标停在登记阶段第 2 项之后，本轮从第 2 项继续，不从头重跑。
        self.assertEqual(seen, ["issue:13", "issue:14"])


class SweepResultTests(Base):
    def test_pr_on_branch_registers_result(self):
        self.work_item()
        self.operation()
        runner = mock.Mock(return_value=mock.Mock(returncode=0, stdout=json.dumps(
            [{"number": 42, "html_url": "https://github.com/o/r/pull/42"}])))
        registered = poll.auto_result(self.path, "o/r#7", "issue:12", ["r-ticket"],
                                      {}, runner=runner)
        self.assertIn("op-1", registered)
        self.assertEqual(journal.operation(self.path, "op-1")["state"], "completed")

    def test_finished_session_registers_result(self):
        self.work_item()
        self.operation(state="running")
        runner = mock.Mock(return_value=mock.Mock(returncode=0, stdout="[]"))
        registered = poll.auto_result(self.path, "o/r#7", "issue:12", ["r-ticket"],
                                      {"s-1": {"active": False, "thinking": False}},
                                      runner=runner)
        self.assertIn("未登记结果", registered["op-1"])
        self.assertEqual(journal.operation(self.path, "op-1")["outcome"], "finished_no_report")

    def test_running_session_is_left_alone(self):
        self.work_item()
        self.operation(state="running")
        runner = mock.Mock(return_value=mock.Mock(returncode=0, stdout="[]"))
        registered = poll.auto_result(self.path, "o/r#7", "issue:12", ["r-ticket"],
                                      {"s-1": {"active": True, "thinking": True}},
                                      runner=runner)
        self.assertEqual(registered, {})
        self.assertEqual(journal.operation(self.path, "op-1")["state"], "running")


class UnsignedAuditTests(Base):
    def test_unsigned_bot_comment_flagged(self):
        message.init_key()
        signed = message.sign("中文发言", "owner", "brief", "op", 1, 1, message.read_key())
        comments = [
            {"id": 1, "body": signed, "html_url": "u1", "user": {"login": "bot", "type": "Bot"}},
            {"id": 2, "body": "原生回复", "html_url": "u2", "user": {"login": "bot", "type": "Bot"}},
            {"id": 3, "body": "人类发言", "html_url": "u3", "user": {"login": "owner", "type": "User"}},
        ]
        found = poll.audit_unsigned(self.path, "o/r", 7, comments)
        self.assertEqual([item["comment_id"] for item in found], [2])
        with journal.connect(self.path) as conn:
            stored = json.loads(conn.execute(
                "SELECT findings FROM unsigned_comments WHERE repo='o/r' AND issue=7").fetchone()[0])
        self.assertEqual(stored[0]["url"], "u2")


class SweepCostTests(Base):
    def test_project_items_and_fields_fetched_once(self):
        for number in (11, 12, 13):
            self.work_item(item=f"issue:{number}", number=number)
        calls = []

        def runner(command, **kwargs):
            calls.append(command)
            endpoint = next((part for part in command if part.startswith("repos/")), "")
            if command[1:3] == ["project", "item-list"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"items": [
                    {"id": f"i{number}", "content": {"number": number, "repository": "o/r"}}
                    for number in (7, 11, 12, 13)]}))
            if command[1:3] == ["project", "field-list"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"fields": [
                    {"id": "f-status", "name": "Status",
                     "options": [{"id": "o-progress", "name": "In Progress"},
                                 {"id": "o-owner", "name": "Owner"},
                                 {"id": "o-worker", "name": "Worker"}]},
                    {"id": "f-waiting", "name": "WaitingOn"}]}))
            if command[1:3] == ["project", "view"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"id": "P1"}))
            if command[1:3] == ["project", "item-edit"]:
                return mock.Mock(returncode=0, stdout="")
            if endpoint.endswith("/comments"):
                return mock.Mock(returncode=0, stdout=json.dumps([]))
            if "/issues/" in endpoint:
                return mock.Mock(returncode=0, stdout=json.dumps(
                    {"state": "open", "updated_at": "2026-11-16T00:00:00Z"}))
            return mock.Mock(returncode=0, stdout="[]")

        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "o",
                                          "COCODB_PROJECT_NUMBER": "1"}):
            with mock.patch.object(hapi.Client, "get", return_value={"sessions": []}):
                poll.sweep(self.path, runner=runner)
        item_lists = [call for call in calls if call[1:3] == ["project", "item-list"]]
        fields = [call for call in calls if call[1:3] == ["project", "field-list"]]
        self.assertEqual(len(item_lists), 1)
        self.assertLessEqual(len(fields), 1)

    def test_unchanged_project_item_is_not_rewritten(self):
        self.work_item()
        edits = []
        # 第一轮远端仍是旧值，应写入；写入后第二轮目标未变，不应再写。
        state = {"status": "Todo", "waitingOn": "Owner"}

        def runner(command, **kwargs):
            endpoint = next((part for part in command if part.startswith("repos/")), "")
            if command[1:3] == ["project", "item-list"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"items": [
                    {"id": "i7", **state, "content": {"number": 7, "repository": "o/r"}},
                    {"id": "i12", **state, "content": {"number": 12, "repository": "o/r"}}]}))
            if command[1:3] == ["project", "field-list"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"fields": [
                    {"id": "f-status", "name": "Status",
                     "options": [{"id": "o-progress", "name": "In Progress"},
                                 {"id": "o-owner", "name": "Owner"}]},
                    {"id": "f-waiting", "name": "WaitingOn"}]}))
            if command[1:3] == ["project", "view"]:
                return mock.Mock(returncode=0, stdout=json.dumps({"id": "P1"}))
            if command[1:3] == ["project", "item-edit"]:
                edits.append(command)
                if "--single-select-option-id" in command:
                    index = command.index("--single-select-option-id")
                    state["status"] = {"o-progress": "In Progress"}[command[index + 1]]
                else:
                    index = command.index("--text")
                    state["waitingOn"] = command[index + 1]
                return mock.Mock(returncode=0, stdout="")
            if endpoint.endswith("/comments"):
                return mock.Mock(returncode=0, stdout=json.dumps([]))
            if "/issues/" in endpoint:
                return mock.Mock(returncode=0, stdout=json.dumps(
                    {"state": "open", "updated_at": "2026-11-16T00:00:00Z"}))
            return mock.Mock(returncode=0, stdout="[]")

        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "o",
                                          "COCODB_PROJECT_NUMBER": "1"}):
            with mock.patch.object(hapi.Client, "get", return_value={"sessions": []}):
                poll.sweep(self.path, runner=runner)
                first = len(edits)
                poll.sweep(self.path, runner=runner)
        self.assertGreater(first, 0)
        # 第二轮目标值未变：不再逐项重复写。
        self.assertEqual(len(edits), first)

    def test_issue_visited_once_even_as_parent_and_child(self):
        self.work_item()
        seen = []

        def runner(command, **kwargs):
            endpoint = next((part for part in command if part.startswith("repos/")), "")
            seen.append(endpoint)
            if "/issues/7" in endpoint:
                return mock.Mock(returncode=0, stdout=json.dumps(
                    {"state": "open", "updated_at": "2026-11-16T00:00:00Z"}))
            return mock.Mock(returncode=0, stdout="[]")

        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "", "COCODB_PROJECT_NUMBER": ""}):
            with mock.patch.object(hapi.Client, "get", return_value={"sessions": []}):
                poll.sweep(self.path, runner=runner)
        self.assertEqual(seen.count("repos/o/r/issues/7"), 1)


class BatchAndWakeTests(Base):
    def test_usage_limit_reset_parsed(self):
        text = "Claude usage limit reached. Resets at 2026-11-18T09:30:00Z"
        when = poll.next_reset(text)
        self.assertEqual(when.isoformat(), "2026-11-18T09:30:00+00:00")
        self.assertIsNone(poll.next_reset("普通输出，没有限流"))

    def test_wakes_once_after_reset(self):
        self.touch_journal()
        client = mock.Mock()
        client.get.return_value = {"messages": [{"content": {"content": {
            "text": "usage limit; resets at 2026-11-16T00:00:00Z"}}}]}
        cache = mock.Mock()
        cache.sessions.return_value = {"s1": {"active": True, "thinking": False}}
        later = __import__("datetime").datetime(
            2026, 11, 17, tzinfo=__import__("datetime").timezone.utc)
        self.assertEqual(poll.wake_usage_limited(self.path, cache, client, later), ["s1"])
        self.assertEqual(poll.wake_usage_limited(self.path, cache, client, later), [])
        self.assertEqual(len(client.post.call_args_list), 1)
        self.assertEqual(client.post.call_args_list[0].args[1]["text"], "继续")

    def test_not_woken_before_reset_or_while_running(self):
        self.touch_journal()
        client = mock.Mock()
        client.get.return_value = {"messages": [{"content": {"content": {
            "text": "resets at 2026-12-01T00:00:00Z"}}}]}
        cache = mock.Mock()
        cache.sessions.return_value = {"s1": {"active": True, "thinking": False},
                                       "s2": {"active": True, "thinking": True}}
        self.assertEqual(poll.wake_usage_limited(self.path, cache, client), [])

    def test_budget_returns_checkpoint_and_resumes(self):
        for number in (7, 8, 9):
            self.work_item(item=f"issue:{number}", number=number)

        def runner(command, **kwargs):
            endpoint = next((part for part in command if part.startswith("repos/")), "")
            if endpoint.endswith("/comments"):
                return mock.Mock(returncode=0, stdout=json.dumps([]))
            if "/issues/" in endpoint:
                return mock.Mock(returncode=0, stdout=json.dumps(
                    {"state": "open", "updated_at": "2026-11-16T00:00:00Z"}))
            return mock.Mock(returncode=0, stdout="[]")

        clock = {"t": 0.0}
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "", "COCODB_PROJECT_NUMBER": ""}):
            with mock.patch.object(hapi.Client, "get", return_value={"sessions": []}), \
                 mock.patch("bridge.poll.time.monotonic", side_effect=lambda: clock.__setitem__(
                     "t", clock["t"] + 100) or clock["t"]):
                first = poll.sweep(self.path, runner=runner, budget=150)
        self.assertLess(len(first), 3)
        with journal.connect(self.path) as conn:
            mark = conn.execute("SELECT completed,cursor FROM scan_state WHERE id=1").fetchone()
        self.assertEqual(mark["completed"], 0)
        self.assertGreater(mark["cursor"], 0)
        with mock.patch.dict(os.environ, {"COCODB_PROJECT_ORG": "", "COCODB_PROJECT_NUMBER": ""}):
            with mock.patch.object(hapi.Client, "get", return_value={"sessions": []}):
                poll.sweep(self.path, runner=runner, budget=10000)
        with journal.connect(self.path) as conn:
            done = conn.execute("SELECT completed FROM scan_state WHERE id=1").fetchone()
        self.assertEqual(done["completed"], 1)


if __name__ == "__main__":
    unittest.main()
