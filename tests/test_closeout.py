"""SA closeout contracts with a temporary journal, artifacts and simulated remotes."""
from contextlib import closing, redirect_stdout
import io, json, os, tempfile, unittest
from pathlib import Path
from unittest import mock

from bridge import cli, closeout, hapi, journal, message, owner, reply_scope, task_lifecycle

REPO, ISSUE = "org/repo", 72
TASK, BASE = f"{REPO}#{ISSUE}", f"repos/{REPO}/issues/"
EP, PEER, COMMENT = BASE + str(ISSUE), BASE + "73", BASE + "comments/18"
JIRA, USAGE = "SWDEV-616811", "用量状态：固定观察值"
ITEM = {"title": "Issue", "body": ""}
ADVICE = dict(knowledge=["记录复用步骤"], rule_suggestions=["保持结果去重"], artifacts=["logs/result.json"],
              open_questions=[{"target": target, "reason": "待确认"} for target in ("new_issue", "merge_into", "wont_follow")])


class CloseoutTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path, self.exempt = self.root / "journal.sqlite", self.root / "PERMANENT-EXEMPT-SESSIONS.json"
        self.artifacts, self.projects = self.root / "artifacts", self.root / "projects"
        for project in ("VM_dev", "agentsdb-refine"):
            (self.projects / project).mkdir(parents=True)
        self.enterContext(mock.patch.dict(os.environ, {
            "COCODB_JOURNAL": str(self.path), "COCODB_HMAC_KEY_FILE": str(self.root / "hmac.key"),
            "COCODB_JOURNAL_REGISTRY": str(self.root / "registry.json"), "COCODB_GH": "test-gh",
            "COCODB_ARTIFACTS_ROOT": str(self.artifacts), "COCODB_AGENTS_PROJECTS_ROOT": str(self.projects),
            "COCODB_HAPI_EXEMPT_PATH": str(self.exempt), "COCODB_HAPI_RUNNER_CLI": "test-hapi"}, clear=True))
        journal.connect(self.path, write=True).close()
        message.init_key()
        self.comment = {"id": 18, "issue_url": f"https://api.github.com/{EP}"}
        self.responses = {EP: ITEM, EP + "/comments": [[]], EP + "/sub_issues": [[]], COMMENT: self.comment}
        self.mutation_errors = {}
        self.gh = self.enterContext(mock.patch("bridge.issue_tree.subprocess.run", side_effect=self.github))
        self.enterContext(mock.patch("bridge.hapi.urllib.request.urlopen", side_effect=AssertionError("unexpected network")))
        self.usage = self.enterContext(mock.patch("bridge.message.usage.line", return_value=USAGE))

    def github(self, argv, input=None, **kwargs):
        self.assertEqual(argv[:2], ["test-gh", "api"])
        if "--method" in argv:
            method = argv[4]
            self.assertEqual(argv[2], {"POST": EP + "/comments", "PATCH": COMMENT}[method])
            if method in self.mutation_errors:
                raise self.mutation_errors[method]
            self.comment.update(json.loads(input))
            return mock.Mock(returncode=0, stdout=json.dumps(self.comment))
        if isinstance(value := self.responses[argv[2]], Exception):
            raise value
        return mock.Mock(returncode=0, stdout=json.dumps(value))

    def writes(self):
        return [(c.args[0][4], c.args[0][2]) for c in self.gh.call_args_list if "--method" in c.args[0]]

    def check(self, text, kind="final"):
        return reply_scope.check(self.path, REPO, ISSUE, text, runner=self.gh, kind=kind)

    def send(self, **data):
        return closeout.send_closeout_comment(self.path, {"repo": REPO, "issue": ISSUE, **data}, runner=self.gh)

    def events(self, kind):
        with closing(journal.connect(self.path)) as conn:
            return [json.loads(row[0]) for row in conn.execute("SELECT payload_json FROM owner_events WHERE task_ref=? AND kind=? ORDER BY seq", (TASK, kind))]

    def posted(self):
        self.assertEqual(message.verify(body := self.comment["body"]), {"valid": True, "role": "owner", "kind": "final", "op": "-", "seq": 1})
        self.assertLessEqual(len(body.encode()), 4096)
        self.assertLessEqual(len(closeout.SA_CLOSE_RE.search(body)[1].encode()), 1024)
        return body

    def sign(self, body):
        return message.sign(body, "owner", "final", "-", 1, 123, message.read_key())

    def parsed(self, body):
        self.assertEqual((result := closeout.parse_closeout([{"body": body}]))["status"], "parsed", result)
        self.assertLessEqual(len(json.dumps(result).encode()), 512)
        return result

    def test_jira_scope_is_final_only(self):
        self.responses.update({key: dict(ITEM, labels=[{"name": "jira:" + JIRA}]) for key in (EP, PEER)})
        for kind in ("discussion", "brief"):
            with self.subTest(kind=kind), self.assertRaisesRegex(ValueError, "^reply_scope_violation:org/repo#73$"):
                self.check("#73", kind)
        self.assertEqual(self.send(open_questions=[{"target": "merge_into", "reason": "见 #73"}])["status"], "sent")

    def test_journal_parent_child_and_sibling(self):
        with journal.transaction(self.path) as conn:
            conn.executemany("INSERT INTO work_items(task_ref,logical_key,issue_number,title,created_at) VALUES (?,?,?,?,1)",
                             [(f"{REPO}#{p}", str(c), c, "Child") for p, c in ((70, 72), (70, 73), (72, 74))])
        self.check("#70 #73 #74")

    def test_github_parent_child_sibling_and_sub_issues(self):
        parent = "https://api.github.com/" + BASE + "70"
        self.responses.update({EP: dict(ITEM, parent_issue_url=parent), BASE + "70": ITEM,
            PEER: dict(ITEM, parent_issue_url="https://api.github.com/" + EP),
            BASE + "74": dict(ITEM, parent_issue_url=parent), BASE + "75": ITEM, EP + "/sub_issues": [[{"number": 75}]]})
        self.check("#70 #73 #74 #75")
        self.assertIn(EP + "/sub_issues", [c.args[0][2] for c in self.gh.call_args_list])

    def test_unrelated_reference_and_query_fail_closed(self):
        target = f"repos/{REPO}/issues/99"
        self.responses[target] = dict(ITEM, labels=[{"name": "jira:SWDEV-99"}])
        with self.assertRaisesRegex(ValueError, "^reply_scope_violation:org/repo#99$"):
            self.check("#99")
        self.gh.reset_mock()
        self.check("`#99`")
        self.gh.assert_not_called()
        for endpoint in (EP, EP + "/comments", target, EP + "/sub_issues"):
            with self.subTest(endpoint=endpoint), mock.patch.dict(self.responses, {endpoint: RuntimeError("offline")}), self.assertRaisesRegex(ValueError, "^reply_scope_unverified:org/repo#99$"):
                self.check("#99")

    def test_empty_closeout_sample(self):
        self.assertEqual(self.send(jira=[JIRA]), {"status": "sent", "seq": 1, "comment_id": "18"})
        self.assertIn("### 资产回收\n待回收\n\n### 知识采集\n无新增知识\n\n### 剩余问题\n无\n\n### rules 建议\n无", body := self.posted())
        self.assertEqual(self.parsed(body), dict(status="parsed", issue=72, jira=[JIRA], outcome="completed",
                         reclaim="pending", artifacts=[], draft=None, open_questions_top3=[]))

    def test_closeout_with_suggestions_and_draft(self):
        # Exactly 8 KiB, not just 8192 characters.
        data = dict(ADVICE, jira=[JIRA], issue_labels=["proj:VM_dev"], task_id="task-72", knowledge_draft=(draft := "知" * 2730 + "ab"))
        self.assertEqual(self.send(**data)["status"], "sent")
        relative = "projects/VM_dev/tasks/task-72/closeout/issue-72-knowledge-draft.md"
        header = json.loads(closeout.SA_CLOSE_RE.search(body := self.posted())[1])
        self.assertEqual((header["knowledge"], header["open_questions"], header["rule_suggestions"], header["draft"]), (1, 3, 1, relative))
        self.assertRegex(body, r"(?s)### 知识采集\n- 记录复用步骤.*### rules 建议\n- 保持结果去重")
        self.assertEqual(((summary := self.parsed(body))["reclaim"], summary["draft"], summary["artifacts"]), ("pending", relative, ADVICE["artifacts"]))
        self.assertEqual(summary["open_questions_top3"], [q["target"] + "：" + q["reason"] for q in ADVICE["open_questions"]])
        with self.assertRaisesRegex(ValueError, "byte limit"):
            self.send(**dict(data, knowledge_draft=draft + "x"))
        self.assertEqual((self.artifacts / relative).read_bytes(), draft.encode())

    def test_byte_limits_and_bad_headers(self):
        body = closeout.build_closeout_comment(72, artifacts=(artifacts := [c * 180 for c in "abcd"]), open_questions=ADVICE["open_questions"])
        self.assertEqual(((clipped := self.parsed(self.sign(body)))["open_questions_top3"], clipped["artifacts"]), ([], artifacts[:1]))
        for bad in (body.replace('"issue":72', '"issue":"72"'), body.replace('"issue":72', '"issue":72' + " " * 1024),
                    closeout.build_closeout_comment(72, draft="d" * 600)):
            with self.subTest(header=bad.splitlines()[0][:120]):
                self.assertTrue(message.verify(signed := self.sign(bad))["valid"])
                self.assertEqual(closeout.parse_closeout([signed])["status"], "unparsed")
        for fields, reason in ((dict(artifacts=["a" * 200] * 8), "byte limit"), (dict(rule_suggestions=["界" * 200] * 5,
                open_questions=[{"target": "new_issue", "reason": "界" * 180}] * 5), "byte limit"),
                (dict(draft="../escape"), "invalid closeout draft path"), (dict(draft=".hidden"), "invalid closeout draft path")):
            with self.assertRaisesRegex(ValueError, reason):
                closeout.build_closeout_comment(72, **fields)
        self.usage.return_value = "x" * 4096
        self.assertEqual(self.send()["status"], "warning")  # signed comment (usage and marker included)
        self.gh.assert_not_called()

    def test_send_failure_and_unknown_are_warnings(self):
        with mock.patch.object(message, "send", side_effect=RuntimeError("send failed")):
            self.assertEqual(self.send(), {"status": "warning", "reason": "send failed"})
        self.mutation_errors["POST"] = RuntimeError("transport failed")
        self.assertEqual(self.send(), {"status": "warning", "reason": "unknown", "seq": 1, "comment_id": None})
        self.assertEqual([r["status"] for r in self.events("closeout_comment_failed")], ["warning", "warning"])

    def test_cli_stdin(self):
        with mock.patch("sys.stdin", io.StringIO(json.dumps({"repo": REPO, "issue": ISSUE}))), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(["closeout-comment", "--json-file", "-"]), 0)
        self.assertEqual(json.loads(output.getvalue()), {"status": "sent", "seq": 1, "comment_id": "18"})
        self.assertEqual(self.parsed(self.posted())["issue"], ISSUE)

    def test_hdd_mapping_and_unsafe_artifact(self):
        for labels, project in ((["proj:VM_dev"], "VM_dev"), ([{"name": "proj:vmdev"}], "VM_dev"),
                                (["jira:" + JIRA], "agentsdb-refine"), (["proj:missing"], "agentsdb-refine")):
            with self.subTest(labels=labels):
                self.assertEqual(closeout.resolve_hdd_closeout_dir(labels, "task-72"), self.artifacts / "projects" / project / "tasks/task-72/closeout")
        for task_id in ("..", "a/b", ".hidden"):
            with self.subTest(task_id=task_id), self.assertRaisesRegex(ValueError, "invalid task_id"):
                closeout.resolve_hdd_closeout_dir([], task_id)
        (project := self.projects / "VM_dev").rmdir()
        project.symlink_to(self.root, target_is_directory=True)
        self.assertEqual(closeout.resolve_hdd_closeout_dir(["proj:VM_dev"], "task-72"), self.artifacts / "projects/agentsdb-refine/tasks/task-72/closeout")
        (directory := closeout.resolve_hdd_closeout_dir([], "issue-72")).mkdir(parents=True)
        (sentinel := self.root / "untouched.md").write_text("original")
        (directory / "issue-72-knowledge-draft.md").symlink_to(sentinel)
        self.assertEqual(self.send(knowledge=["draft"], knowledge_draft="replacement"), {"status": "warning", "reason": "closeout artifact is a symlink"})
        self.assertEqual(sentinel.read_text(), "original")
        self.gh.assert_not_called()

    def policy(self, *ids):
        self.exempt.write_text(json.dumps(dict(match_by="session_id", match_by_cwd_forbidden=True,
            exempt_sessions=[dict(session_id=sid, exemption_active=True, cwd=str(self.worktree)) for sid in ids])))

    def manage(self, *ids):
        self.epoch, pool, repo = len(ids), self.root / "pool", str(self.root / "repo")
        self.worktree = pool / "test/lease"
        self.worktree.mkdir(parents=True)
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)", (TASK, self.epoch, ids[-1], None, "op", "ready", 1, None))
            conn.execute("INSERT INTO owner_epochs VALUES (?,?,?)", (TASK, "owner", self.epoch))
            conn.executemany("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,operation_id,started_at) VALUES (?,?,?,'op',1)",
                             [(TASK, i, sid) for i, sid in enumerate(ids, 1)])
            conn.execute("""INSERT INTO worktree_leases(lease_id,repo_id,repo,worktree_path,branch,task_ref,work_item_id,
                actor_kind,owner_epoch,status,created_at,updated_at) VALUES ('lease','test',?,?,'agent/closeout',?,'owner','owner',?,'active',1,1)""",
                         (repo, str(self.worktree), TASK, self.epoch))
        self.enterContext(mock.patch("bridge.fs_helper.repositories", return_value={"worktree_root": str(pool), "repos": {"test": {"path": repo}}}))
        self.enterContext(mock.patch("bridge.bridge_daemon._git_helper", side_effect=self.recycle))
        self.states = {hapi.session_path(sid): dict(active=True, lifecycleState="active", cwd=str(self.worktree)) for sid in (*ids, "interactive")}
        self.calls = mock.Mock()
        self.hub, self.stop = self.calls.hub, self.calls.stop
        self.hub.get.side_effect = lambda endpoint: {"session": self.states[endpoint].copy()}
        self.hub.post.side_effect = self.archive
        self.policy()
        task_lifecycle.observe(self.path, TASK, "closed")

    def recycle(self, action, params):
        self.assertEqual((action, params["worktree"]), ("worktree.cleanup_terminal", str(self.worktree)))
        if changed := self.worktree.exists():
            self.worktree.rmdir()
        return {"changed": changed}

    def archive(self, endpoint, payload):
        self.assertEqual((endpoint.rsplit("/", 1)[-1], payload), ("archive", {}))
        self.states[endpoint.removesuffix("/archive")].update(active=False, lifecycleState="archived")
        return {}

    def cleanup(self):
        self.assertEqual((result := owner.cleanup_terminal(self.path, {"task_refs": [TASK]}, runner=self.gh, client=self.hub, stop_runner=self.stop))["status"], "ok")
        return result["tasks"][0]

    def assert_reclaimed(self):
        with closing(journal.connect(self.path)) as conn:
            self.assertTrue(task_lifecycle.terminal(conn, TASK))
            self.assertEqual(tuple(conn.execute("SELECT status,owner_epoch FROM owner_slots").fetchone()), ("stopped", self.epoch + 1))
            self.assertEqual(journal.current_epoch(conn, TASK, "owner"), self.epoch + 1)
            self.assertEqual([r[0] for r in conn.execute("SELECT DISTINCT superseded_by_epoch FROM owner_instances")], [self.epoch + 1])
            self.assertEqual(conn.execute("SELECT status FROM worktree_leases").fetchone()[0], "released")
        self.assertFalse(self.worktree.exists())
        self.assertEqual(len(self.events("terminal_cleanup")), 1)

    def test_archive_only_managed_and_stop_before_archive(self):
        self.assertEqual(closeout.archive_terminal_sessions(self.path, TASK, client=mock.Mock(), label_runner=self.gh, write_audit=True)["status"], "no_sessions")
        self.manage("active", "archived", "exempt")
        self.assertEqual(closeout.archive_terminal_sessions(self.path, TASK, label_runner=self.gh, write_audit=True)["status"], "skipped_no_client")
        self.assertEqual((self.gh.call_count, self.artifacts.exists()), (0, False))
        active, archived = hapi.session_path("active"), hapi.session_path("archived")
        self.states[archived].update(active=False, lifecycleState="archived")
        self.policy("exempt")
        self.responses[EP] = dict(ITEM, labels=[{"name": "proj:VM_dev"}])
        result = self.cleanup()["session_archive"]
        self.assertEqual((result["status"], {s["session_id"]: s["status"] for s in result["sessions"]}),
                         ("ok", {"active": "archived", "archived": "already_archived", "exempt": "exempt_skipped"}))
        self.assertEqual(self.calls.mock_calls, [mock.call.hub.get(active), mock.call.stop(
            ["test-hapi", "runner", "stop-session", "active"], capture_output=True, text=True, timeout=15, check=False),
            mock.call.hub.post(active + "/archive", {}), mock.call.hub.get(active), mock.call.hub.get(archived)])
        self.assertEqual([c.args[0][2] for c in self.gh.call_args_list], [EP])
        audit, = (self.artifacts / "projects/VM_dev/tasks/issue-72/closeout").glob("*.json")
        self.assertEqual(json.loads(audit.read_text()), result)
        self.assertLessEqual(audit.stat().st_size, closeout.MAX_AUDIT_BYTES)
        self.assertNotIn("cwd", audit.read_text())
        self.assertEqual(result["sessions"][0]["after"], {"active": False, "lifecycleState": "archived"})
        self.assertEqual(self.events("session_archive"), [result["sessions"][0]])
        self.assertEqual(self.events("session_archive_exempt"), [dict(session_id="exempt", status="exempt_skipped")])
        self.assertTrue(self.states[hapi.session_path("interactive")]["active"])
        self.assert_reclaimed()

    def test_missing_or_invalid_exemption_policy_blocks_all_archives(self):
        self.manage("a", "b")
        self.exempt.unlink()
        for n, raw in enumerate((None, "{", json.dumps(dict(match_by="session_id", match_by_cwd_forbidden=False, exempt_sessions=[]))), 1):
            with self.subTest(policy=raw):
                if raw is not None:
                    self.exempt.write_text(raw)
                result = self.cleanup()["session_archive"]
                self.assertEqual((result["status"], result["sessions"]), ("warning", []))
                self.assertEqual(len(self.events("session_archive_warning")), n)
                self.assertEqual(self.calls.mock_calls, [])
                self.assert_reclaimed()

    def test_archive_readback_unverified_does_not_undo_cleanup(self):
        self.manage("active")
        self.hub.post.side_effect = lambda *args: {}  # Hub acknowledges but still reports active
        result = self.cleanup()["session_archive"]
        self.assertEqual((result["status"], result["sessions"][0]["status"]), ("warning", "warning"))
        self.assertEqual(self.events("session_archive_warning")[0]["reason"], "archive readback unverified")
        self.hub.post.assert_called_once_with(hapi.session_path("active") + "/archive", {})
        self.assert_reclaimed()

    def start_reclaim(self):
        self.responses.update({key: dict(ITEM, labels=[{"name": "jira:" + JIRA}]) for key in (EP, PEER)})
        self.assertEqual(self.send(**dict(ADVICE, open_questions=[*ADVICE["open_questions"], {"target": "merge_into", "reason": "见 #73"}]))["status"], "sent")
        original = self.posted()
        self.manage("active")
        self.responses[EP] = self.responses[PEER] = RuntimeError("offline")
        self.gh.reset_mock()
        return original

    def assert_resign(self, reclaim):
        original = self.start_reclaim()
        if reclaim == "warn":
            self.hub.post.side_effect = RuntimeError("Hub archive failed")
        with mock.patch.object(closeout, "_write_artifact", side_effect=PermissionError("audit write failed")):
            result = self.cleanup()
        archive = result["session_archive"]
        self.assertEqual(archive["audit_warning"], {"status": "warning", "reason": "PermissionError"})
        self.assertEqual(self.events("session_archive_audit_warning"), [archive["audit_warning"]])
        self.assertEqual((result["closeout_resign"]["status"], result["closeout_resign"]["comment_id"], result["closeout_resign"]["reclaim"]), ("updated", "18", reclaim))
        self.assertEqual(self.writes(), [("PATCH", COMMENT)])
        self.assertEqual([c.args[0][2] for c in self.gh.call_args_list], [EP, COMMENT, COMMENT, COMMENT])
        before, after = message.MARKER.fullmatch(original), message.MARKER.fullmatch(updated := self.posted())
        self.assertEqual(before.groups()[1:6], after.groups()[1:6])
        summary = "终态和 Owner 栅栏已保留。\nWorktree：回收已核验。\n受管 HAPI：" + ("归档有告警" if reclaim == "warn" else "归档已核验或无需归档") + "；已核对 1 个会话，永久豁免 0。"
        self.assertEqual(after[1], before[1].replace('"reclaim":"pending"', f'"reclaim":"{reclaim}"').replace("### 资产回收\n待回收", "### 资产回收\n" + summary))
        self.assertTrue(after[1].endswith(USAGE))
        self.assertEqual(archive["status"], "warning" if reclaim == "warn" else "ok")
        self.assertEqual(archive["warnings"], self.events("session_archive_warning"))
        self.assertEqual(len(archive["warnings"]), int(reclaim == "warn"))
        for warning in archive["warnings"]:
            self.assertNotIn("audit_error", warning)
        self.assert_reclaimed()
        self.gh.reset_mock()
        if reclaim == "warn":
            self.responses[EP] = dict(ITEM, labels={"proj:VM_dev": {}})  # Non-list labels also fall back.
        self.assertEqual(self.cleanup()["closeout_resign"]["status"], "already_updated")
        self.assertEqual(len(list((self.artifacts / "projects/agentsdb-refine/tasks/issue-72/closeout").glob("*.json"))), 1)
        self.assertEqual((self.comment["body"], self.writes()), (updated, []))
        self.assert_reclaimed()

    def test_resign_ok_and_idempotent(self):
        self.assert_resign("ok")

    def test_resign_warn_when_hub_archive_fails(self):
        self.assert_resign("warn")

    def test_resign_patch_failure_does_not_undo_cleanup(self):
        original = self.start_reclaim()
        self.mutation_errors["PATCH"] = RuntimeError("patch failed")
        result = self.cleanup()
        self.assertEqual(self.events("closeout_resign_warning"), [warning := result["closeout_resign"]])
        self.assertEqual((warning["status"], warning["reason"]), ("warning", "patch failed"))
        self.assertNotIn("audit_error", warning)
        self.assertEqual(self.writes(), [("PATCH", COMMENT)])
        self.assertEqual(self.comment["body"], original)
        self.assertEqual(result["session_archive"]["sessions"][0]["status"], "archived")
        self.assertEqual(self.states[hapi.session_path("active")], dict(active=False, lifecycleState="archived", cwd=str(self.worktree)))
        self.assertEqual(len(self.events("session_archive")), 1)
        self.assert_reclaimed()
