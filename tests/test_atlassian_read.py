import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest import mock

from bridge import atlassian, bridge_daemon as daemon, daemon_client, journal


ROOT = Path(__file__).resolve().parents[1]
SUMMARY = "## Atlassian 只读摘要（amd）\nSWDEV-123 标题\n未对 Atlassian 做任何在线写入。"


class AtlassianReadTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "bin").mkdir()
        (self.root / "deploy").mkdir()
        shutil.copy(ROOT / "deploy/worker-notice.md", self.root / "deploy/worker-notice.md")
        self.log = self.root / "calls.jsonl"
        self.responses = self.root / "responses.json"
        self.responses.write_text(json.dumps({
            "dispatch": {"stdout": '{"operation_id":"op-1"}\n'},
            "inspect": {"body": {"assistant_text": SUMMARY, "completed": True}},
            "task-message": {"body": {"status": "sent", "comment_id": "1"}},
            "result": {"body": {"state": "completed"}},
        }))
        fake = self.root / "bin/cocodb-bridge-sa"
        fake.write_text("""#!/usr/bin/env python3
import json, os, pathlib, sys
args = sys.argv[1:]
entry = {'argv': args}
for flag in ('--prompt-file', '--body-file', '--summary-file'):
    if flag in args:
        entry['text'] = pathlib.Path(args[args.index(flag) + 1]).read_text()
with open(os.environ['ATLASSIAN_TEST_LOG'], 'a') as stream:
    stream.write(json.dumps(entry) + '\\n')
path = pathlib.Path(os.environ['ATLASSIAN_TEST_RESPONSES'])
responses = json.loads(path.read_text())
response = responses[args[0]]
if isinstance(response, list):
    response = response.pop(0)
    path.write_text(json.dumps(responses))
sys.stdout.write(response.get('stdout', json.dumps(response.get('body', {}))))
sys.stderr.write(response.get('stderr', ''))
sys.exit(response.get('code', 0))
""")
        fake.chmod(0o755)
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith("COCODB_")}
        self.env.update(ATLASSIAN_TEST_LOG=str(self.log),
                        ATLASSIAN_TEST_RESPONSES=str(self.responses))
        for patch in (mock.patch.dict(os.environ, self.env, clear=True),
                      mock.patch.object(atlassian, "ROOT", self.root)):
            patch.start()
            self.addCleanup(patch.stop)

    def run_main(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = atlassian.main(list(argv))
        return code, out.getvalue(), err.getvalue()

    def read(self, *extra):
        return self.run_main("atlassian-read", "--repo", "a/b", "--issue", "52",
                             "--site", "amd", "--key", "SWDEV-123",
                             "--dir", str(self.root / "reader"), *extra)

    def report(self, *extra):
        return self.run_main("atlassian-report", "--operation-id", "op-1",
                             "--repo", "a/b", "--issue", "52", *extra)

    def response(self, action, value):
        values = json.loads(self.responses.read_text())
        values[action] = value
        self.responses.write_text(json.dumps(values))

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []

    def test_site_object_and_target_validation(self):
        self.assertEqual(atlassian.site("amd-hub"), "amdhub")
        for value in ("unknown", "https://amd.atlassian.net", "amd;true", ""):
            with self.subTest(site=value), self.assertRaises(ValueError):
                atlassian.site(value)
        for kind, keys in (("search", ["ABC-1"]), ("jira", []), ("jira", ["A-1"] * 3),
                           ("jira", ["abc-1"]), ("jira", ["A-1;true"]),
                           ("page", ["x" * 121]), ("page", ["../path"]),
                           ("jira", ["A-1\n"])):
            with self.subTest(kind=kind, keys=keys), self.assertRaises(ValueError):
                atlassian.objects(kind, keys)
        self.assertEqual(atlassian.objects("jira", ["SW_dev9-123"]), ["SW_dev9-123"])
        self.assertEqual(atlassian.objects("page", ["abc.DEF_1:2-3"]), ["abc.DEF_1:2-3"])
        for repo, issue in (("a/b/extra", 1), ("a/b\n注入", 2), ("a/b", 0)):
            with self.assertRaises(ValueError):
                atlassian.remit("amd", "jira", ["A-1"], repo, issue)

    def test_remit_exact_commands_constraints_and_no_secrets(self):
        with mock.patch.dict(os.environ, {"COCODB_ATLASSIAN_SKILL": str(self.root / "skill space"),
                                          "ATLASSIAN_TOKEN": "sentinel-secret-987"}):
            body = atlassian.remit("amd-hub", "jira", ["SWDEV-123", "ABC-2"], "a/b", 52)
        for text in ("$amd-atlassian", "EROFS/EACCES", "立即停止", "不换调用方式重试",
                     "~/.mcporter", "~/.npm", "refresh token", "不 auth/logout", "不评论",
                     "不改状态", "不建改删", "不上传", "submit/auth/logout", "不调用 gh",
                     "不在 GitHub 发言", "不换站点重试", "不用搜索", "凭据", "授权头",
                     '"updateHistory":false', "## Atlassian 只读摘要（amdhub）"):
            self.assertIn(text, body)
        self.assertNotIn("sentinel-secret-987", body)
        commands = [shlex.split(line) for line in body.splitlines()
                    if "--site amdhub" in line]
        self.assertEqual(commands[0][-1], "status")
        self.assertEqual(len(commands), 3)
        for command, key in zip(commands[1:], ("SWDEV-123", "ABC-2")):
            self.assertEqual(command[:5], [str(self.root / "skill space/scripts/amd-atlassian"),
                                         "--site", "amdhub", "call", "getJiraIssue"])
            self.assertEqual(json.loads(command[-1]), {
                "cloudId": "https://amd-hub.atlassian.net", "issueIdOrKey": key,
                "fields": ["summary", "status", "assignee", "updated", "description"],
                "updateHistory": False})
        self.assertTrue(body.endswith("未对 Atlassian 做任何在线写入。\n"))
        self.assertIn("末行必须为：未对 Atlassian 做任何在线写入。", body)

    def test_worst_case_remit_budget(self):
        notice = (ROOT / "deploy/worker-notice.md").read_text()
        for kind, keys in (("page", ["p" * 120, "q" * 120]),
                           ("jira", ["A" * 120 + "-1234567890", "B" * 120 + "-1234567890"])):
            with self.subTest(kind=kind):
                body = atlassian.remit("amdhub", kind, keys, "a/b", 52)
                self.assertLessEqual(len(body) + 2 + len(notice), 2500)
                if kind == "page":
                    self.assertIn("getConfluencePage", body)
                    self.assertIn('"pageId":', body)
                    self.assertNotIn("getJiraIssue", body)
        with self.assertRaisesRegex(ValueError, "2500"):
            atlassian.remit("amd", "jira", ["A" * 3000 + "-1"], "a/b", 52)

    def test_dispatch_arguments_defaults_and_temp_cleanup(self):
        with mock.patch.dict(os.environ, {"COCODB_CONTRACT_REF": "v1",
                                          "COCODB_OWNER_TASK_REF": "parent/repo#1"}):
            code, out, err = self.read("--machine", "machine-1")
        self.assertEqual((code, out, err), (0, '{"operation_id":"op-1"}\n', ""))
        call, = self.calls()
        args = call["argv"]
        expected_sha = hashlib.sha256(b'["amd","jira",["SWDEV-123"]]').hexdigest()[:12]
        pairs = dict(zip(args[1::2], args[2::2]))
        self.assertEqual(pairs, {"--task": "parent/repo#1", "--work-item": "atlassian:" + expected_sha,
                         "--role": "tool_user", "--tier": "flash", "--dir": str(self.root / "reader"),
                         "--prompt-file": pairs["--prompt-file"], "--contract-revision": "v1",
                         "--machine": "machine-1", "--session-name": "atlassian-read amd SWDEV-123"})
        self.assertEqual(args[0], "dispatch")
        self.assertIn("$amd-atlassian", call["text"])
        self.assertTrue((self.root / "reader").is_dir())
        self.assertFalse(Path(pairs["--prompt-file"]).exists())

    def test_prepare_only_overrides_and_default_directory(self):
        with mock.patch("pathlib.Path.cwd", return_value=self.root):
            code, out, _ = self.run_main("atlassian-read", "--repo", "a/b", "--issue", "52",
                "--site", "amd-hub", "--object", "page", "--key", "123", "--key", "456",
                "--task", "override", "--contract-revision", "explicit", "--prepare-only")
        self.assertEqual(code, 0, out)
        self.assertFalse(self.calls())
        prepared = json.loads(out)
        args = prepared["argv"]
        directory = Path(args[args.index("--dir") + 1])
        self.assertFalse(directory.exists())
        self.assertFalse(directory.parent.exists())
        self.assertEqual(directory.parent, self.root / "atlassian-read")
        self.assertEqual(args[args.index("--task") + 1], "override")
        self.assertEqual(args[args.index("--contract-revision") + 1], "explicit")
        self.assertNotIn("--machine", args)
        self.assertFalse(Path(args[args.index("--prompt-file") + 1]).exists())

    def test_dispatch_fallback_task_and_exit_passthrough(self):
        self.response("dispatch", {"stdout": '{"status":"failed"}', "stderr": "blocked\n", "code": 3})
        self.assertEqual(self.read("--contract-revision", "v1"),
                         (3, '{"status":"failed"}', "blocked\n"))
        args = self.calls()[0]["argv"]
        self.assertEqual(args[args.index("--task") + 1], "a/b#52")

    def test_invalid_input_never_dispatches(self):
        self.assertNotEqual(self.read()[0], 0)
        self.assertNotEqual(self.read("--contract-revision", "v1", "--dir", "relative")[0], 0)
        self.assertFalse(self.calls())

    def test_report_worker_and_owner_with_wrapped_inspect(self):
        for credential, wrapper in (("", None), ("owner-secret", "ok"), ("owner-secret", "alert")):
            with self.subTest(credential=bool(credential), wrapper=wrapper):
                self.log.unlink(missing_ok=True)
                reply = {"assistant_text": SUMMARY, "completed": True}
                self.response("inspect", {"body": {"status": wrapper, "result": reply} if wrapper else reply})
                with mock.patch.dict(os.environ, {"COCODB_OWNER_CREDENTIAL": credential}):
                    code, out, _ = self.report()
                self.assertEqual(code, 0, out)
                self.assertEqual(json.loads(out)["status"], "sent")
                inspected, published, finished = self.calls()
                self.assertEqual(inspected["argv"], ["inspect", "op-1"])
                args = published["argv"]
                self.assertEqual(args[:7], ["task-message", "--repo", "a/b", "--issue", "52",
                                           "--kind", "discussion"])
                if credential:
                    self.assertNotIn("--role", args)
                    self.assertNotIn("--operation-id", args)
                else:
                    self.assertEqual(args[-4:], ["--role", "worker", "--operation-id", "op-1"])
                self.assertEqual(published["text"], SUMMARY)
                self.assertEqual(finished["text"], SUMMARY)
                self.assertEqual(finished["argv"][:4], ["result", "op-1", "--outcome", "result_received"])
                self.assertFalse(Path(args[args.index("--body-file") + 1]).exists())

    def test_report_rejects_wrong_title_and_incomplete_reply(self):
        for text, completed in (("wrong title", True), (SUMMARY, False), (SUMMARY, None),
                                ("## Atlassian 只读摘要（evil）", True), ("", True), (None, True)):
            self.log.unlink(missing_ok=True)
            self.response("inspect", {"body": {"assistant_text": text, "completed": completed}})
            code, out, _ = self.report()
            self.assertNotEqual(code, 0, out)
            self.assertEqual(len(self.calls()), 1)

    def test_report_failures_preserve_inspect_or_publish_output(self):
        for action in ("inspect", "task-message"):
            for code in (0, 1):
                self.log.unlink(missing_ok=True)
                raw = '{"status":"failed","error_code":"broker_unavailable"}'
                self.response(action, {"stdout": raw, "code": code})
                result = self.report()
                self.assertEqual(result[:2], (1, raw))
                self.assertNotIn("result", [call["argv"][0] for call in self.calls()])
            self.response(action, {"body": {"assistant_text": SUMMARY, "completed": True}})

    def test_report_result_failure_is_best_effort(self):
        self.response("result", {"stdout": '{"status":"failed","error_code":"unknown_action"}', "code": 1})
        code, out, _ = self.report()
        self.assertEqual(code, 0, out)
        self.assertEqual(json.loads(out)["result"]["exit_code"], 1)
        self.assertEqual(len(self.calls()), 3)

    def test_report_requires_exact_last_nonempty_line(self):
        for ending in ("", "未对 Atlassian 做任何在线写入", "末行必须为：未对 Atlassian 做任何在线写入。",
                       " 未对 Atlassian 做任何在线写入。", "未对 Atlassian 做任何在线写入。 ",
                       "未对 Atlassian 做任何在线写入。\n后续内容"):
            with self.subTest(ending=ending):
                self.log.unlink(missing_ok=True)
                self.response("inspect", {"body": {"completed": True,
                    "assistant_text": "## Atlassian 只读摘要（amd）\nSWDEV-123\n" + ending}})
                code, out, _ = self.report()
                self.assertEqual(code, 1, out)
                self.assertIn("末行", json.loads(out)["error"])
                self.assertEqual([call["argv"][0] for call in self.calls()], ["inspect"])
        self.response("inspect", {"body": {"completed": True, "assistant_text": SUMMARY + "\n \n\n"}})
        self.assertEqual(self.report()[0], 0)

    def test_readonly_wrapper_rejects_both_entries_before_python(self):
        fake_python = self.root / "bin/python3"
        fake_python.write_text('#!/bin/sh\necho "unexpected python invocation" >&2\nexit 99\n')
        fake_python.chmod(0o755)
        for daemon_mode in ("0", "1"):
            for action in ("atlassian-read", "atlassian-report"):
                with self.subTest(daemon=daemon_mode, action=action):
                    env = {**os.environ, "COCODB_SA_READONLY": "1",
                           "COCODB_BRIDGE_DAEMON_MODE": daemon_mode,
                           "COCODB_OWNER_BROKER_SOCKET": str(self.root / "absent.sock"),
                           "COCODB_OWNER_CREDENTIAL": "fake",
                           "PATH": str(self.root / "bin") + os.pathsep + os.environ["PATH"]}
                    result = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), action],
                                            env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertEqual(result.stdout, "")
                    self.assertEqual(json.loads(result.stderr)["error_code"], "bridge_readonly")
        self.assertFalse(self.calls())

    def test_report_wait_and_timeout(self):
        self.response("inspect", [{"body": {"completed": False}},
                                  {"body": {"assistant_text": SUMMARY, "completed": True}}])
        with mock.patch("bridge.atlassian.time.sleep") as sleep:
            code, out, _ = self.report("--wait", "--interval", "0.01")
        self.assertEqual(code, 0, out)
        sleep.assert_called_once()
        self.response("inspect", {"body": {"completed": False}})
        code, out, _ = self.report("--wait", "--timeout", "0")
        self.assertNotEqual(code, 0)
        self.assertIn("超时", out)

    def test_wrapper_routes_before_broker_and_daemon(self):
        fake_python = self.root / "bin/python3"
        fake_python.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
        fake_python.chmod(0o755)
        for daemon in ("0", "1"):
            for action in ("atlassian-read", "atlassian-report"):
                with self.subTest(daemon=daemon, action=action):
                    env = {**os.environ, "COCODB_OWNER_BROKER_SOCKET": str(self.root / "absent.sock"),
                           "COCODB_OWNER_CREDENTIAL": "fake", "COCODB_BRIDGE_DAEMON_MODE": daemon,
                           "PATH": str(self.root / "bin") + os.pathsep + os.environ["PATH"]}
                    result = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), action, "--help"],
                                            env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(result.stdout.splitlines(), ["-m", "bridge.atlassian", action, "--help"])


class AtlassianDaemonReportTests(unittest.TestCase):
    """Real client/daemon routing, with only HAPI and GitHub I/O substituted."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.sqlite"
        self.sock = str(self.root / "owner.sock")
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith(("COCODB_", "HAPI_"))}
        self.env.update(COCODB_BRIDGE_DAEMON_MODE="1", COCODB_OWNER_BROKER_SOCKET=self.sock,
                        COCODB_OWNER_CREDENTIAL="owner-test", COCODB_OWNER_TASK_REF="a/b#52",
                        COCODB_OWNER_EPOCH="1", HAPI_SESSION_ID="owner-session")
        with contextlib.closing(journal.connect(self.path, write=True)) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)",
                         ("a/b#52", 1, "owner-session", "native", "owner-op", "ready", 1, None))
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,"
                         "native_session_id,operation_id,started_at,credential_hash) VALUES (?,?,?,?,?,?,?)",
                         ("a/b#52", 1, "owner-session", "native", "owner-op", 1,
                          hashlib.sha256(b"owner-test").hexdigest()))
            conn.execute("INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,"
                         "request_fingerprint,machine_id,state,local_id,created_at,updated_at,attempt_no,"
                         "hapi_session_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                         ("op-1", "slot", "a/b#52", "reader", "fp", "m", "running", "local", 1, 1, 1,
                          "reader-session"))
            conn.commit()
        hapi_client = mock.Mock()
        hapi_client.safe.side_effect = lambda text: text
        hapi_client.get.side_effect = [{"session": {"thinking": False}}, {"messages": [
            {"seq": seq, "content": {"role": "agent", "content": {"type": "event", "data": {
                "type": "codex", "data": data}}}}
            for seq, data in enumerate([{"type": "message", "message": SUMMARY}, {"type": "ready"}])]}]
        self.frames, self.replies, self.publications = [], [], []
        handler = daemon.handle_request

        def route(raw, plane):
            self.frames.append(json.loads(raw))
            reply = handler(raw, plane, path=self.path, client_factory=lambda: hapi_client)
            self.replies.append(reply)
            return reply

        def publish(argv, **kwargs):
            # _task has already parsed uploads and checked authenticated task/role scope.
            self.assertEqual(argv[2:9], ["task-message", "--repo", "a/b", "--issue", "52",
                                         "--kind", "discussion"])
            self.publications.append(Path(argv[argv.index("--body-file") + 1]).read_text())
            return subprocess.CompletedProcess(argv, 0, '{"status":"sent","comment_id":"1"}', "")

        for patch in (mock.patch.dict(os.environ, self.env, clear=True),
                      mock.patch.object(daemon, "handle_request", side_effect=route),
                      mock.patch.object(daemon, "subprocess", SimpleNamespace(run=publish)),
                      mock.patch.object(daemon.owner_broker, "_token", return_value=None)):
            patch.start()
            self.addCleanup(patch.stop)
        self.argv = ["atlassian-report", "--operation-id", "op-1", "--repo", "a/b", "--issue", "52"]

    def assert_report(self, code, output):
        self.assertEqual(code, 0, output)
        self.assertEqual(json.loads(output), {"status": "sent",
            "publication": {"status": "sent", "comment_id": "1"}, "result": {"skipped": "daemon_mode"}})
        self.assertEqual([frame["action"] for frame in self.frames], ["worker.inspect", "task.message"])
        self.assertTrue(all(reply["status"] == "ok" and "error_code" not in reply for reply in self.replies))
        self.assertEqual(self.replies[1]["result"]["exit_code"], 0)
        self.assertEqual(self.publications, [SUMMARY])
        self.assertEqual(journal.operation(self.path, "op-1")["state"], "running")

    def test_real_daemon_client_route_without_socket_bind(self):
        class Connection:
            def __enter__(conn): return conn
            def __exit__(conn, *_): pass
            def settimeout(conn, timeout): pass
            def connect(conn, path): self.assertEqual(path, self.sock)
            def sendall(conn, raw):
                conn.reply = json.dumps(daemon.handle_request(raw, "owner")).encode() + b"\n"
            def recv(conn, size): return conn.reply

        def run_client(argv, **kwargs):
            self.assertEqual(argv[0], str(ROOT / "bin/cocodb-bridge-sa"))
            output, error = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(error):
                code = daemon_client.main(argv[1:])
            return subprocess.CompletedProcess(argv, code, output.getvalue(), error.getvalue())

        output = io.StringIO()
        with mock.patch.object(daemon_client.socket, "socket", return_value=Connection()), \
                mock.patch.object(atlassian, "subprocess", SimpleNamespace(run=run_client)), \
                contextlib.redirect_stdout(output):
            code = atlassian.main(self.argv)
        self.assert_report(code, output.getvalue())

    def test_real_wrapper_and_daemon_over_unix_socket(self):
        try:
            server = daemon._Server(self.sock, daemon._Handler)
        except PermissionError:
            self.skipTest("Unix socket bind prohibited; real daemon_client route tested in memory")
        server.plane = "owner"
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            result = subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), *self.argv],
                                    env=self.env, capture_output=True, text=True, timeout=15)
            self.assert_report(result.returncode, result.stdout + result.stderr)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
