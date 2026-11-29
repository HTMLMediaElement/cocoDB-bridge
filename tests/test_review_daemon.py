"""Owner review contracts across the credential-free client and core boundary."""

import hashlib
import errno
import json
import os
from pathlib import Path
import subprocess
import socketserver
import tempfile
import threading
import unittest
from unittest import mock

from bridge import bridge_daemon as daemon, daemon_client, fs_helper, hapi, journal, message, owner, review

ROOT = Path(__file__).resolve().parents[1]
TASK = "org/repo#60"


class ReviewDaemonTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.work = self.root / "owner"
        self.work.mkdir()
        self.author_work = self.root / "worker"
        self.repo = self.root / "repo"
        def git(*args):
            subprocess.run(["git", *args], check=True, capture_output=True)
        git("init", "-b", "main", str(self.repo))
        git("-C", str(self.repo), "config", "user.name", "Test User")
        git("-C", str(self.repo), "config", "user.email", "test@example.test")
        (self.repo / "code.py").write_text("base\n")
        git("-C", str(self.repo), "add", "code.py")
        git("-C", str(self.repo), "commit", "-m", "initial")
        git("-C", str(self.repo), "worktree", "add", "-b", "agent/fix", str(self.author_work))
        self.oid = subprocess.check_output(["git", "-C", str(self.repo), "rev-parse", "HEAD"], text=True).strip()
        self.pool = self.root / "pool"
        self.pool.mkdir()
        self.config = self.root / "repos.json"
        self.config.write_text(json.dumps({"worktree_root": str(self.pool), "repos": {
            "repo": {"path": str(self.repo), "remote_repo": "org/repo", "min_free_gb": 0}}}))
        self.path = self.root / "journal.sqlite"
        self.auth = {"task_ref": TASK, "owner_epoch": 1, "hapi_session_id": "owner-session",
                     "credential": "owner-test-secret"}
        token_file = self.root / "hapi.json"
        token_file.write_text('{"cliApiToken":"private-hapi-token"}')
        key = self.root / "hmac.key"
        message.init_key(key)
        self.core_env = {"COCODB_JOURNAL": str(self.path),
            "COCODB_JOURNAL_REGISTRY": str(self.root / "registry.json"),
            "COCODB_HAPI_TOKEN_FILE": str(token_file), "COCODB_HMAC_KEY_FILE": str(key),
            "COCODB_BROKER_HAPI_URL": "http://hapi.internal:3006",
            "COCODB_REPOS_CONFIG": str(self.config), "COCODB_FS_HELPER_SOCKET": str(self.root / "helper.sock")}
        self.patch(mock.patch.dict(os.environ, self.core_env, clear=True))
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)",
                         (TASK, 1, "owner-session", "native", "owner-op", "ready", 1, None))
            conn.execute("""INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,
                native_session_id,operation_id,started_at,credential_hash,worktree)
                VALUES (?,?,?,?,?,?,?,?)""", (TASK, 1, "owner-session", "native", "owner-op", 1,
                    hashlib.sha256(self.auth["credential"].encode()).hexdigest(), str(self.work)))
            conn.execute("""INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,
                request_fingerprint,machine_id,state,created_at,updated_at,attempt_no,lease_id,resolver_evidence_json)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""", ("author-op", "author", TASK, "issue:60", "fp", "machine",
                    "completed", 1, 1, 1, "lease", '{"family":"openai"}'))
        with journal.transaction(self.path) as conn:
            conn.execute("""INSERT INTO worktree_leases(lease_id,repo_id,repo,worktree_path,branch,
                task_ref,work_item_id,actor_kind,owner_epoch,status,created_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""", ("lease", "repo", str(self.root / "repo"),
                    str(self.author_work), "agent/fix", TASK, "issue:60", "owner", 1, "active", 1, 1))
            conn.execute("UPDATE worktree_leases SET operation_id='author-op' WHERE lease_id='lease'")
        try:
            helper_server = socketserver.UnixStreamServer(str(self.root / "helper.sock"), fs_helper._Handler)
        except OSError as exc:
            if exc.errno in (errno.EPERM, errno.EACCES):
                self.skipTest('sandbox forbids AF_UNIX helper bind; rerun on host')
            raise
        helper_server.owner_root = str(self.work)
        helper_server.dir_mode = 0o750
        helper_server.repos_config = str(self.config)
        helper_thread = threading.Thread(target=helper_server.serve_forever, daemon=True)
        helper_thread.start()
        self.addCleanup(lambda: (helper_server.shutdown(), helper_server.server_close(), helper_thread.join()))
        self.pull = {"number": 7, "title": "review flow", "state": "open", "merged": False,
            "head_ref": "agent/fix", "head_sha": self.oid, "base_ref": "main", "base_sha": self.oid,
            "body": "Addresses #60", "draft": False, "mergeable": True, "mergeable_state": "clean"}
        self.patch(mock.patch.object(review, "pr_view", side_effect=lambda *a, **k: dict(self.pull)))
        self.patch(mock.patch.object(review, "snapshot", side_effect=AssertionError("core snapshot forbidden")))
        self.resolver = self.patch(mock.patch.object(owner, "resolve", side_effect=self.resolve))
        self.patch(mock.patch.object(review, "find_review", return_value=None))
        self.published = self.patch(mock.patch.object(review, "publish", return_value={"id": 42}))
        self.sent = self.patch(mock.patch.object(message, "gh_send", return_value=12))
        self.requests = []
        self.finished = False
        self.terminal = True
        self.hapi_request = self.patch(mock.patch.object(hapi.Client, "_request", autospec=True, side_effect=self.transport))
        self.socket = str(self.root / "owner.sock")
        server = daemon._Server(self.socket, daemon._Handler)
        server.plane = "owner"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close(), thread.join()))
        self.client_env = {"PATH": os.defpath, "COCODB_BRIDGE_DAEMON_MODE": "1",
            "COCODB_OWNER_BROKER_SOCKET": self.socket, "COCODB_OWNER_TASK_REF": TASK,
            "COCODB_OWNER_EPOCH": "1", "COCODB_OWNER_CREDENTIAL": self.auth["credential"],
            "HAPI_SESSION_ID": "owner-session", "HOME": str(self.work)}

    def patch(self, patcher):
        result = patcher.start()
        self.addCleanup(patcher.stop)
        return result

    def resolve(self, role, tier):
        codex = role == "code"
        return {"schema_version": "model-resolution/v1", "runtime": "codex" if codex else "dsh",
            "provider": "openai" if codex else "deepseek", "family": "openai" if codex else "deepseek",
            "requested_tier": tier, "execution_target": "sol-test" if codex else "flash-test", "effort": "high"}

    def transport(self, client, method, path, body=None, *args, **kwargs):
        self.assertEqual(client.token, "private-hapi-token")
        self.requests.append((method, path, body))
        if path == "/api/machines":
            result = {"machines": [{"id": "machine", "active": True}]}
        elif path == "/api/auth":
            result = {"token": "private-jwt"}
        elif path.endswith("/spawn"):
            result = {"type": "success", "sessionId": "review-session"}
        elif path.endswith("queued-state"):
            result = {"invokedLocalMessages": [{"localId": body["localIds"][0]}]}
        elif method == 'GET' and path.endswith('/messages'):
            prompted = [body for method, endpoint, body in self.requests if method == 'POST' and endpoint == path]
            frames = [{'seq': 1, 'role': 'user', 'localId': prompted[-1]['localId'], 'content': {'type': 'text', 'text': 'review'}}] if prompted else []
            if self.finished:
                frames.append({'seq': 2, 'content': {'role': 'agent', 'content': {'type': 'message', 'message': '审阅完成'}}})
                if getattr(self, 'terminal', True):
                    frames.append({'seq': 3, 'content': {'role': 'agent', 'content': {'type': 'result', 'result': '审阅完成'}}})
            result = {'messages': frames}
        elif method == 'GET' and '/sessions/' in path:
            result = {'session': {'id': path.rsplit('/', 1)[-1], 'active': True, 'thinking': not self.finished,
                                  'backgroundTaskCount': 0}}
        else:
            result = {"ok": True}
        return 200, result, json.dumps(result)

    def request(self, action, params=None, auth=None):
        return daemon_client.send(self.socket, action, params or {}, auth=self.auth if auth is None else auth)

    def command(self, action, **params):
        result = daemon_client.result(self.request("task.review", {"command": action, "repo": "org/repo",
            **({"pr": 7} if action != "status" else {}), **params}))
        self.assertEqual(result["exit_code"], 0, result)
        return result["result"]

    def prepare(self, **params):
        return self.command("prepare", author_operation_id="author-op", **params)

    def cli(self, *args):
        return subprocess.run([str(ROOT / "bin/cocodb-bridge-sa"), "review", *args],
            env=self.client_env, text=True, capture_output=True, check=False)

    def dispatch(self):
        return self.command("dispatch", contract_revision="p9-e1")

    def test_full_flow_via_owner_socket_and_cli_without_host_credentials(self):
        self.assertNotIn("HAPI_ACCESS_TOKEN", os.environ)
        self.assertNotIn("HAPI_PUBLIC_URL", os.environ)
        output = self.cli("prepare", "--repo", "org/repo", "--pr", "7", "--author-operation-id", "author-op")
        self.assertEqual(output.returncode, 0, output.stderr)
        prepared = json.loads(output.stdout)
        self.assertEqual(prepared["reviewer_key"], "deepseek")
        self.assertTrue(Path(prepared["directory"]).is_relative_to(self.pool / ".reviews"))
        self.assertEqual(prepared["record"]["repository_root"], str(self.repo))
        output = self.cli("dispatch", "--repo", "org/repo", "--pr", "7", "--contract-revision", "p9-e1")
        self.assertEqual(output.returncode, 0, output.stderr)
        dispatched = json.loads(output.stdout)
        op = journal.operation(self.path, dispatched["operation_id"])
        self.assertEqual(op["hapi_url"], "http://hapi.internal:3006/sessions/review-session")
        self.assertEqual(op["caller_hapi_session_id"], "owner-session")
        self.assertEqual(op["caller_owner_epoch"], 1)
        self.assertEqual(dispatched["announcement"]["status"], "sent")
        self.assertIn(op["hapi_url"], self.sent.call_args.args[2])
        self.assertTrue(message.verify(self.sent.call_args.args[2])["valid"])
        self.assertEqual(self.dispatch()["hapi_url"], op["hapi_url"])
        self.assertEqual(sum(path.endswith("/spawn") for _, path, _ in self.requests), 1)
        self.assertEqual(self.sent.call_count, 1)
        spawn = next(body for _, path, body in self.requests if path.endswith("/spawn"))
        self.assertEqual(spawn["agent"], "dsh")
        self.assertNotIn("permissionMode", spawn)
        prompt = next(body["text"] for method, path, body in self.requests
                      if method == "POST" and path.endswith("/messages"))
        self.assertIn(prepared["review_file"], prompt)
        self.assertNotIn("提交 PR", prompt)
        waited = self.command("await", timeout=0)
        self.assertEqual(waited["status"], "timeout")
        self.assertEqual(waited["record"]["state"], "dispatched")
        self.finished = True
        artifact = (f"- 审阅对象：{self.oid} → main\n- 结论：通过\n"
                    "## 验证执行情况\n验证完成\n## 发现\n无\n## 风险与遗留\n无\n")
        Path(prepared['review_file']).write_text(artifact, encoding='utf-8')
        self.assertEqual(self.command('await', timeout=0)['record']['state'], 'reviewed')
        upload = self.root / 'local-only.md'
        upload.write_text(artifact, encoding='utf-8')
        output = self.cli("apply", "--repo", "org/repo", "--pr", "7", "--review-file", str(upload))
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(json.loads(output.stdout)["state"], "approved")
        self.assertIn("验证完成", self.published.call_args.args[2])
        self.assertIn(op["hapi_url"], self.published.call_args.args[2])
        self.assertEqual(self.command("status")["reviews"][0]["hapi_url"], op["hapi_url"])
        with mock.patch.object(review, "merge", return_value={"sha": "merged", "method": "squash"}), \
                mock.patch.object(daemon, "_review_recycle", return_value={"status": "removed"}) as recycle:
            self.assertEqual(self.command("finish")["state"], "merged")
            recycle.assert_called_once()
        for secret in ("private-hapi-token", "private-jwt", self.auth["credential"]):
            self.assertNotIn(secret, output.stdout + output.stderr + prompt + self.sent.call_args.args[2])
        self.assertNotIn("COCODB_OWNER_CREDENTIAL", os.environ)

    def test_other_author_selects_codex_with_resolved_permissions(self):
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET resolver_evidence_json=? WHERE operation_id='author-op'",
                         ('{"family":"claude"}',))
        self.assertEqual(self.prepare()["reviewer_key"], "sol")
        self.dispatch()
        spawn = next(body for _, path, body in self.requests if path.endswith("/spawn"))
        self.assertEqual((spawn["agent"], spawn["permissionMode"], spawn["modelReasoningEffort"]),
                         ("codex", "yolo", "high"))

    def test_author_evidence_wins_over_declaration_and_reviewer_override(self):
        response = self.request("task.review", {"command": "prepare", "repo": "org/repo", "pr": 7,
            "author_operation_id": "author-op", "declared_author": "claude", "reviewer": "sol"})
        self.assertEqual(daemon_client.result(response)["exit_code"], 4)
        self.assertIsNone(review.record(self.path, "org/repo", 7))
        self.resolver.side_effect = lambda *args: {"runtime": "codex", "family": "openai"}
        response = self.request("task.review", {"command": "prepare", "repo": "org/repo", "pr": 7,
            "author_operation_id": "author-op"})
        self.assertEqual(response["status"], "failed")
        self.assertIsNone(review.record(self.path, "org/repo", 7))

    def test_scope_upload_schema_and_owner_permissions_fail_closed(self):
        self.prepare()
        for params in ({"command": "dispatch", "repo": "other/repo", "pr": 7, "contract_revision": "v1"},
                       {"command": "dispatch", "repo": "org/repo", "pr": 7, "contract_revision": "v1", "hapi_url": "https://evil"},
                       {"argv": ["review", "status", "--repo", "org/repo"], "files": {"--review-file": "x"}},
                       {"command": "await", "repo": "org/repo", "pr": 7, "timeout": "nan"}):
            self.assertEqual(self.request("task.review", params)["status"], "failed")
        for auth in ({**self.auth, "credential": "wrong"}, {**self.auth, "owner_epoch": 2},
                     {"operation_id": "author-op", "credential": "worker", "hapi_session_id": "worker"}):
            self.assertEqual(self.request("task.review", {}, auth)["status"], "failed")
        self.assertFalse(any(path.endswith("/spawn") for _, path, _ in self.requests))
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_instances SET slot_role='secondary_owner',role='secondary_owner'")
            conn.execute("INSERT INTO secondary_owner_slots SELECT * FROM owner_slots")
        self.assertEqual(self.request("task.review", {"command": "status", "repo": "org/repo"})["error_code"],
                         "secondary_owner_forbidden")

    def test_snapshot_paths_cannot_access_core_private_files_or_other_worktrees(self):
        escape = self.work / "escape"
        escape.symlink_to(self.root, target_is_directory=True)
        for flag, value in (("workdir", self.root), ("repository_root", self.root),
                            ("worktree", self.root), ("workdir", escape / "secret")):
            response = self.request("task.review", {"command": "prepare", "repo": "org/repo", "pr": 7,
                "author_operation_id": "author-op", flag: str(value)})
            self.assertEqual(response["error_code"], "path_denied")

    def test_prompt_budget_dispatch_switch_and_reviewer_schema(self):
        prepared = self.prepare()
        for env, expected in (({"COCODB_WORKER_PROMPT_MAX": "10"}, "prompt_too_large"),
                              ({"COCODB_WORKER_PROMPT_MAX": "bad"}, "invalid_prompt_limit"),
                              ({"COCODB_HAPI_DISPATCH": "0"}, "hapi_dispatch_disabled")):
            with mock.patch.dict(os.environ, env):
                response = self.request("task.review", {"command": "dispatch", "repo": "org/repo", "pr": 7,
                                                        "contract_revision": "v1"})
            self.assertEqual(response["error_code"], expected)
        self.assertFalse(any(path.endswith("/spawn") for _, path, _ in self.requests))
        with mock.patch.object(hapi.Client, "post_with_raw", side_effect=hapi.HapiError(
                "HTTP 400 [invalid_permission_mode:permissionMode]")) as spawn:
            result = self.dispatch()
        self.assertEqual(result["operation_state"], "incompatible")
        self.assertEqual(spawn.call_count, 1)
        self.assertEqual(review.record(self.path, "org/repo", 7)["state"], "dispatch_failed")
        self.assertLessEqual(len(Path(prepared["prompt_file"]).read_text()), 2500)

    def test_announcement_failure_is_retryable_without_another_spawn(self):
        self.prepare()
        self.sent.side_effect = OSError("offline")
        first = self.dispatch()
        self.assertEqual(first["announcement"]["status"], "unknown")
        self.sent.side_effect = None
        self.patch(mock.patch.object(message, "reconcile_comment", return_value={"status": "unknown"}))
        self.assertEqual(self.dispatch()["announcement"]["status"], "sent")
        self.assertEqual(sum(path.endswith("/spawn") for _, path, _ in self.requests), 1)

    def test_owner_revalidates_after_wait_before_recording_result(self):
        prepared = self.prepare()
        self.dispatch()
        Path(prepared["review_file"]).write_text("- 结论：通过")
        def replace(*args):
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE owner_slots SET owner_epoch=2")
            return None
        with mock.patch.object(hapi, "operation_observation", side_effect=replace):
            response = self.request("task.review", {"command": "await", "repo": "org/repo", "pr": 7})
        self.assertEqual(response["error_code"], "stale_owner")
        self.assertEqual(review.record(self.path, "org/repo", 7)["state"], "dispatched")

    def test_dispatch_is_associated_before_spawn_and_runtime_completion_does_not_accept_header(self):
        prepared = self.prepare()
        transport = self.transport
        reservations = []
        def check_reservation(client, method, path, body=None, *args, **kwargs):
            if path.endswith('/spawn'):
                current = review.record(self.path, 'org/repo', 7)
                self.assertIsNotNone(current['operation_id'])
                self.assertEqual(journal.operation(self.path, current['operation_id'])['work_item_id'],
                                 current['work_item_id'])
                reservations.append(current['operation_id'])
            return transport(client, method, path, body, *args, **kwargs)
        with mock.patch.object(self.hapi_request, 'side_effect', check_reservation):
            dispatched = self.dispatch()
        self.assertEqual(reservations, [dispatched['operation_id']])
        header = '- 结论：通过\n'
        Path(prepared['review_file']).write_text(header)
        self.assertEqual(self.command('await', timeout=0)['status'], 'timeout')
        self.finished = True  # Ordinary assistant prose/idle, no terminal frame.
        self.terminal = False
        result = self.command('await', timeout=0)
        op = journal.operation(self.path, dispatched['operation_id'])
        self.assertEqual((result['record']['state'], op['state']), ('reviewed', 'completed'))
        self.assertEqual(result['assistant_text'], '审阅完成\n\nreview.md:\n' + header)
        self.assertIsNone(review.accepted_artifact(result['record'], op))
        self.assertEqual(self.request('task.review', {'command': 'apply', 'repo': 'org/repo', 'pr': 7})['status'], 'failed')
        self.published.assert_not_called()

    def test_recycle_uses_only_the_task_branch_lease(self):
        actor = owner.require_owner(self.path, TASK, "review finish", credential=self.auth["credential"],
                                    session="owner-session")
        current = {"worktree": str(self.author_work), "repository_root": str(self.repo)}
        with mock.patch.object(daemon, "managed_git", return_value={"ok": True}) as release:
            self.assertEqual(daemon._review_recycle(self.path, current, self.pull, actor)["status"], "removed")
            release.assert_called_once_with(self.path, "worktree.release", {"lease_id": "lease"}, actor)
            release.reset_mock()
            self.assertEqual(daemon._review_recycle(self.path, {"worktree": str(self.work), "repository_root": str(self.repo)}, self.pull, actor)["status"], "skipped")
            release.assert_not_called()

    def test_sa_router_cannot_take_over_worker_or_review_dispatch(self):
        env = {"PATH": os.defpath, "COCODB_SA_TASK_EXECUTOR": "bridge_hapi_owner"}
        for entry in ("cocodb-bridge-sa", "cocodb-bridge"):
            for command in ("review", "dispatch", "retry", "adopt", "redeliver"):
                args = {"review": ["status", "--repo", "org/repo"],
                        "dispatch": ["--role", "code", "--task", TASK, "--work-item", "w", "--machine", "m", "--agent", "codex",
                            "--model", "sol", "--dir", str(self.work), "--prompt-file", "missing", "--contract-revision", "v1"],
                        "retry": ["op", "--role", "code", "--dir", str(self.work), "--prompt-file", "missing", "--contract-revision", "v1"],
                        "adopt": ["--hapi-session", "session", "--task", TASK, "--work-item", "w", "--machine", "m"],
                        "redeliver": ["op", "--prompt-file", "missing"]}[command]
                with self.subTest(entry=entry, command=command):
                    result = subprocess.run([str(ROOT / "bin" / entry), command, *args],
                        env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertIn("owner_required", result.stdout + result.stderr)

    def test_core_private_defaults_and_snapshot_symlink_boundary(self):
        with mock.patch.dict(os.environ):
            os.environ.pop("COCODB_BROKER_HAPI_URL")
            self.assertEqual(daemon.owner_broker._client().base, "http://127.0.0.1:3006")
        prepared = self.prepare()
        prompt = Path(prepared["prompt_file"])
        prompt.unlink()
        prompt.symlink_to(self.root / "hapi.json")
        response = self.request("task.review", {"command": "dispatch", "repo": "org/repo", "pr": 7,
                                                "contract_revision": "v1"})
        self.assertEqual(response["error_code"], "path_denied")
        self.assertFalse(any(path.endswith("/spawn") for _, path, _ in self.requests))

    def test_status_lists_only_the_current_owners_reviews(self):
        self.prepare()
        other = dict(review.record(self.path, "org/repo", 7), pr=8, task_ref="org/repo#61")
        review.plan_record(self.path, other)
        self.assertEqual([row["pr"] for row in self.command("status")["reviews"]], [7])
