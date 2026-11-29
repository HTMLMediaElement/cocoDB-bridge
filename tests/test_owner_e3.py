"""Frozen Owner JSON v1 receipts and epoch regression with fake HAPI/SA inputs."""
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import runpy
import tempfile
import unittest
from unittest import mock
from contextlib import redirect_stdout

from bridge import deploy, hapi, journal, owner, owner_hook, message
from bridge.cli import main as bridge_main

TASK = "HTMLMediaElement/cocoDB#42"


class FakeHapi:
    base = "http://fake.hapi"
    jwt = "fake"

    def __init__(self):
        self.spawns = []
        self.messages = []
        self.queued = []
        self.mode = "ok"
        self.session_id = "owner-session-1"
        self.turn_messages = []

    def post_with_raw(self, path, body, allowed=()):
        self.spawns.append((path, body))
        if self.mode == "spawn_unknown":
            raise hapi.HapiError("disconnect", unknown=True)
        if self.mode == "rate_limit":
            raise hapi.HapiError("HTTP 429", retry_after=5)
        if self.mode == "invalid_permission":
            raise hapi.HapiError("HTTP 400 at /spawn [invalid_permission_mode:permissionMode]")
        return {"type": "success", "sessionId": self.session_id}, "{}"

    def post(self, path, body, timeout=None):
        if path.endswith("/queued-state"):
            self.queued.append(body)
            return {"invokedLocalMessages": [{"localId": body["localIds"][0], "invokedAt": 1}],
                    "queuedLocalIds": []}
        self.messages.append((path, body))
        if self.mode == "message_unknown":
            raise hapi.HapiError("disconnect", unknown=True)
        return {"ok": True}

    def safe(self, value):
        return str(value)

    def get(self, path):
        if path.endswith("/messages"):
            return {"messages": self.turn_messages}
        return {"session": {"thinking": False, "metadata": {"hostPid": 123,
            "hostStartMarker": "1", "startedBy": "runner", "machineId": "machine-1"},
            "active": getattr(self, "active", True)}}


def resolution(role, tier):
    assert (role, tier) == ("owner", "opus")
    return {"schema_version": "model-resolution/v1", "runtime": "claude",
            "requested_tier": "opus", "execution_target": "opus", "effort": "xhigh"}


def start_input(**values):
    return {"task_ref": TASK, "ticket_id": "ticket-1", "assignment_id": "assignment-1",
            "source_event_id": "gh:1", "machine_id": "machine-1", "directory": "/work",
            "role": "owner", "tier": "opus", "contract_revision": "p9-e1",
            "facts_ref": [], "input_id": "input-1", "text": "开始 #42", **values}


def delivered_input(input_id="input-2", source="github", event="gh:2", text="继续"):
    return {"input_id": input_id, "source": source, "source_event_id": event,
            "text": text, "payload_sha256": hashlib.sha256(text.encode()).hexdigest()}


def brief_request(task_ref=TASK, ticket_id='ticket-1', assignment_id='assignment-1', epoch=1,
                  text='真实 assignment brief：执行已授权范围，验证结果后报告。'):
    key = f'assignment:{ticket_id}:e{epoch}'
    return dict(task_ref=task_ref, ticket_id=ticket_id, assignment_id=assignment_id, slot_role='owner',
                expected_owner_epoch=epoch, ensure_brief=True, inputs=[delivered_input(key, 'control', key, text)])


class OwnerContractTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.sqlite"
        self.client = FakeHapi()

    def start(self, **kwargs):
        return owner.start(self.path, start_input(**kwargs), self.client, resolution)

    def caller(self, started):
        with mock.patch.dict("os.environ", {"HAPI_SESSION_ID": started["hapi_session_id"]}), \
             mock.patch("bridge.owner._runner_marker", return_value="123:1"):
            claimed = owner.claim(self.path, {"hapi_session_id": started["hapi_session_id"]})
            return owner.require_owner(self.path, TASK, "dispatch",
                credential=claimed["credential"], session=started["hapi_session_id"])

    def replacement_history(self, epoch, assignment):
        with journal.connect(self.path) as conn:
            return {table: [dict(row) for row in conn.execute(f'SELECT * FROM {table} WHERE {where}', args)]
                    for table, where, args in (
                        ('owner_inputs', 'owner_epoch=? ORDER BY id', (epoch,)),
                        ('owner_admission_intents', 'assignment_id=? ORDER BY input_id', (assignment,)),
                        ('owner_assignments', 'owner_epoch=? ORDER BY assignment_id', (epoch,)),
                        ('owner_slots', 'owner_epoch=?', (epoch,)),
                        ('owner_instances', 'owner_epoch=?', (epoch,)),
                        ('operations', 'owner_epoch=?', (epoch,)),
                        ('owner_events', 'owner_epoch=? ORDER BY seq', (epoch,)))}

    def test_operator_replace_same_assignment_generates_epoch_identity_atomically_and_replays(self):
        first = self.start()
        self.start(input_id='input-other', source_event_id='gh:other', text='unrelated input')
        stop = dict(task_ref=TASK, ticket_id='ticket-1', assignment_id='assignment-1',
                    scope='owner', reason='operator_replace')
        owner.stop(self.path, stop)
        self.assertEqual(owner.stop(self.path, stop)['owner_epoch'], 2)
        # The persisted fence predates recovery: stop did not retire the input.
        before = self.replacement_history(1, 'assignment-1')
        original, unrelated = before['owner_inputs']
        intent, other_intent = before['owner_admission_intents']
        self.assertEqual((original['state'], original['invoked_at'], original['finished_at']), ('accepted', None, None))
        self.assertEqual((intent['state'], intent['operation_id']), ('reserved', first['operation_id']))
        self.assertEqual(before['operations'][0]['state'], 'cancelled')
        self.assertIsNotNone(before['operations'][0]['finished_at'])
        self.assertIsNotNone(before['owner_instances'][0]['ended_at'])
        self.assertEqual(before['owner_instances'][0]['superseded_by_epoch'], 2)
        self.client.session_id = 'owner-session-2'
        replacement = self.start()
        self.assertEqual(replacement['owner_epoch'], 2)
        self.assertEqual(replacement['assignment_id'], 'assignment-1:e2')
        closed = self.replacement_history(1, 'assignment-1')
        retired, still_unrelated = closed['owner_inputs']
        self.assertIsNotNone(retired['finished_at'])
        self.assertGreaterEqual(retired['finished_at'], before['operations'][0]['finished_at'])
        self.assertEqual(retired, dict(original, state='failed', finished_at=retired['finished_at']))
        self.assertEqual(still_unrelated, unrelated)
        alias, still_other = closed['owner_admission_intents']
        self.assertEqual((alias['state'], alias['reason'], alias['lease_until']), ('cancelled', 'operator_replace', None))
        for field in ('start_json', 'request_sha256', 'operation_id', 'queued_at'):
            self.assertEqual(alias[field], intent[field])
        self.assertEqual(still_other, other_intent)
        for table in ('operations', 'owner_instances'):
            self.assertEqual(closed[table], before[table])
        audit = closed['owner_events'][-1]
        self.assertEqual(closed['owner_events'][:-1], before['owner_events'])
        self.assertEqual((audit['kind'], audit['assignment_id'], audit['input_id']), ('failed', 'assignment-1', 'input-1'))
        self.assertEqual(json.loads(audit['payload_json']), dict(state='failed', local_id=original['local_id'],
            reason='operator_replace', replacement_assignment_id='assignment-1:e2', replacement_input_id='input-1:e2'))
        canonical = dict(assignment_id='assignment-1:e2', input_id='input-1:e2', source_event_id='gh:1:e2')
        successor = self.replacement_history(2, canonical['assignment_id'])
        new_input, = successor['owner_inputs']
        new_intent, = successor['owner_admission_intents']
        self.assertEqual({key: new_input[key] for key in canonical}, canonical)
        self.assertEqual((new_input['state'], new_input['invoked_at'], new_input['finished_at']), ('accepted', None, None))
        self.assertEqual((new_input['text'], new_input['payload_sha256']), (original['text'], original['payload_sha256']))
        self.assertEqual((new_intent['input_id'], new_intent['state'], new_intent['operation_id'], new_intent['queued_at']),
                         ('input-1:e2', 'reserved', replacement['operation_id'], intent['queued_at']))
        self.assertEqual({key: json.loads(new_intent['start_json'])[key] for key in canonical}, canonical)
        again = self.start()
        self.assertEqual(again['assignment_id'], replacement['assignment_id'])
        self.assertEqual(again['input']['local_id'], replacement['input']['local_id'])
        self.assertEqual(self.start(**canonical)['input']['local_id'], replacement['input']['local_id'])
        with self.assertRaisesRegex(ValueError, 'quota_queue_request_conflict'):
            self.start(text='changed payload')
        self.assertEqual(self.replacement_history(1, 'assignment-1'), closed)
        self.assertEqual(len(self.client.spawns), 2)
        # An old stop replay cannot fence the new session or delete its queued work.
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_quota_queue(task_ref,reason,start_json,queued_at,pool) VALUES (?,'test','{}',1,'agy')", (TASK,))
        self.assertEqual(owner.stop(self.path, stop)['owner_epoch'], 2)
        with journal.transaction(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_quota_queue').fetchone()[0], 1)
            conn.execute('DELETE FROM owner_quota_queue')
        with journal.connect(self.path) as conn:
            assignments = [tuple(row) for row in conn.execute(
                'SELECT assignment_id,owner_epoch,state FROM owner_assignments ORDER BY owner_epoch')]
            self.assertEqual(assignments, [('assignment-1', 1, 'ended'), ('assignment-1:e2', 2, 'authorized')])
            audits = list(conn.execute("SELECT * FROM owner_events WHERE kind='assignment_replaced'"))
            self.assertEqual(len(audits), 1)
            self.assertEqual(json.loads(audits[0]['payload_json'])['previous_assignment_id'], 'assignment-1')
            self.assertEqual(conn.execute('SELECT owner_epoch FROM owner_slots').fetchone()[0], 2)
        # A second genuine replacement advances once and keeps every predecessor ended.
        owner.stop(self.path, dict(stop, assignment_id=replacement['assignment_id']))
        self.client.session_id = 'owner-session-3'
        third = self.start(**canonical)
        self.assertEqual(third['owner_epoch'], 3)
        self.assertNotIn(third['assignment_id'], ('assignment-1', 'assignment-1:e2'))
        current = self.replacement_history(3, third['assignment_id'])
        self.assertEqual(self.start()['error_code'], 'assignment_ended')
        self.assertEqual(self.replacement_history(3, third['assignment_id']), current)
        self.assertEqual(self.replacement_history(1, 'assignment-1'), closed)
        owner.stop(self.path, dict(stop, scope='assignment', reason='ticket_ended', assignment_id=third['assignment_id']))
        ended = self.replacement_history(3, third['assignment_id'])
        self.assertEqual(ended['owner_admission_intents'][0]['state'], 'cancelled')
        self.assertEqual(self.start(**canonical)['error_code'], 'assignment_ended')
        self.assertEqual(self.replacement_history(3, third['assignment_id']), ended)
        self.assertEqual(len(self.client.spawns), 3)

    def test_replacement_replay_closes_legacy_attached_admission(self):
        self.start(input_id='input-bootstrap', source_event_id='gh:bootstrap')
        journal.set_hold(self.path, TASK, 'owner', True, 1, 'park')
        self.assertEqual(self.start()['input']['state'], 'held')
        owner.stop(self.path, dict(task_ref=TASK, ticket_id='ticket-1', assignment_id='assignment-1',
                                  scope='owner', reason='operator_replace'))
        before = self.replacement_history(1, 'assignment-1')
        self.assertEqual(self.start()['status'], 'held')
        self.assertEqual(self.replacement_history(1, 'assignment-1')['owner_inputs'], before['owner_inputs'])
        self.assertEqual(len(self.client.spawns), 1)
        journal.set_hold(self.path, TASK, 'owner', False, 2, 'continue')
        self.client.session_id = 'owner-session-2'
        canonical = dict(assignment_id='assignment-1:e2', input_id='input-1:e2', source_event_id='gh:1:e2')
        replacement = self.start(**canonical)
        # Reproduce the previous implementation's persisted admission layout in the test journal.
        with journal.transaction(self.path) as conn:
            conn.execute("DELETE FROM owner_admission_intents WHERE assignment_id='assignment-1:e2'")
            conn.execute("UPDATE owner_admission_intents SET operation_id=?,state='reserved',reason=NULL "
                         "WHERE assignment_id='assignment-1' AND input_id='input-1'", (replacement['operation_id'],))
        old = self.replacement_history(1, 'assignment-1')
        original = old['owner_inputs'][-1]
        self.assertEqual((original['state'], original['invoked_at'], original['finished_at']), ('held', None, None))
        replay = self.start()
        self.assertEqual((replay['status'], replay['operation_id'], replay['input']['local_id']),
                         ('attached', replacement['operation_id'], replacement['input']['local_id']))
        closed = self.replacement_history(1, 'assignment-1')
        retired = closed['owner_inputs'][-1]
        self.assertIsNotNone(retired['finished_at'])
        self.assertEqual(retired, dict(original, state='failed', finished_at=retired['finished_at']))
        self.assertEqual(closed['owner_inputs'][0], old['owner_inputs'][0])
        self.assertEqual(closed['owner_admission_intents'][0]['state'], 'cancelled')
        self.assertEqual(closed['owner_admission_intents'][1], old['owner_admission_intents'][1])
        successor = self.replacement_history(2, canonical['assignment_id'])
        self.assertEqual((successor['owner_admission_intents'][0]['state'],
                          successor['owner_admission_intents'][0]['operation_id']), ('reserved', replacement['operation_id']))
        self.assertEqual(self.start()['input']['local_id'], replacement['input']['local_id'])
        self.assertEqual(self.replacement_history(1, 'assignment-1'), closed)
        self.assertEqual(len(self.client.spawns), 2)

    def test_replacement_alias_uses_actual_epoch_after_rollback(self):
        self.start()
        owner.stop(self.path, dict(task_ref=TASK, ticket_id='ticket-1', assignment_id='assignment-1',
                                  scope='owner', reason='operator_replace'))
        deploy._invalidate_epochs(self.path, {(TASK, 'owner'): 1}, {(TASK, 'owner'): 3})
        self.client.session_id = 'owner-session-2'
        replacement = self.start()
        self.assertEqual((replacement['owner_epoch'], replacement['assignment_id']), (5, 'assignment-1:e5'))
        closed = self.replacement_history(1, 'assignment-1')
        self.assertEqual(closed['owner_inputs'][0]['state'], 'failed')
        self.assertEqual(closed['owner_instances'][0]['superseded_by_epoch'], 5)
        self.assertEqual(self.start()['input']['local_id'], replacement['input']['local_id'])
        self.assertEqual(self.replacement_history(1, 'assignment-1'), closed)
        self.assertEqual(len(self.client.spawns), 2)

    def test_replacement_assignment_creation_rolls_back_with_journal_transaction(self):
        self.start()
        owner.stop(self.path, dict(task_ref=TASK, ticket_id='ticket-1', assignment_id='assignment-1',
                                  scope='owner', reason='operator_replace'))
        self.client.session_id = 'owner-session-2'
        before = self.replacement_history(1, 'assignment-1')
        actual = owner._event
        def fail_audit(conn, task_ref, epoch, kind, *args, **kwargs):
            if kind == fail_kind:
                raise RuntimeError('simulated transaction failure')
            return actual(conn, task_ref, epoch, kind, *args, **kwargs)
        for fail_kind in ('assignment_replaced', 'failed'):
            with self.subTest(fail_kind=fail_kind), mock.patch('bridge.owner._event', side_effect=fail_audit):
                with self.assertRaisesRegex(RuntimeError, 'simulated'):
                    self.start()
            self.assertEqual(self.replacement_history(1, 'assignment-1'), before)
            with journal.connect(self.path) as conn:
                for table in ('owner_assignments', 'owner_inputs', 'owner_admission_intents', 'owner_instances', 'operations'):
                    self.assertEqual(conn.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0], 1)
                self.assertEqual(conn.execute('SELECT status FROM owner_slots').fetchone()[0], 'replacing')
        self.assertEqual(self.start()['assignment_id'], 'assignment-1:e2')

    def test_start_replay_and_second_ticket_share_one_session(self):
        with self.assertRaisesRegex(ValueError, "contract_revision_incompatible"):
            self.start(contract_revision="p9-e0")
        first = self.start()
        self.assertEqual(first["status"], "created")
        self.assertEqual(first["input"]["state"], "accepted")
        self.assertEqual(self.client.spawns[0], ("/api/machines/machine-1/spawn", {
            "directory": "/work", "agent": "claude", "model": "opus",
            "startingMode": "remote", "permissionMode": "bypassPermissions", "effort": "xhigh"}))
        self.assertEqual(self.client.messages[0][1]["localId"],
                         "cocodb-owner-bootstrap-" + first["operation_id"])
        same = self.start()
        self.assertEqual(same["status"], "attached")
        self.assertEqual(same["input"]["local_id"], first["input"]["local_id"])
        second = self.start(ticket_id="ticket-2", assignment_id="assignment-2",
                            source_event_id="gh:3", input_id="input-3")
        self.assertEqual(second["hapi_session_id"], first["hapi_session_id"])
        self.assertEqual(len(self.client.spawns), 1)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_assignments").fetchone()[0], 2)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_slots").fetchone()[0], 1)

    def test_legacy_journal_migrates_idempotently_without_rewriting_worker(self):
        with sqlite3.connect(self.path) as conn:
            conn.executescript("""CREATE TABLE operations (
                operation_id TEXT PRIMARY KEY,slot_id TEXT,task_ref TEXT,work_item_id TEXT,
                attempt_no INTEGER,parent_operation_id TEXT,state TEXT,request_fingerprint TEXT,
                machine_id TEXT,hapi_session_id TEXT,native_session_id TEXT,local_id TEXT,
                hapi_url TEXT,last_error TEXT,created_at REAL,updated_at REAL);
                INSERT INTO operations VALUES ('legacy','slot','a/b#1','issue:2',1,NULL,
                'running','fp','machine',NULL,NULL,'local',NULL,NULL,1,1);""")
        for _ in range(2):
            with journal.connect(self.path, write=True) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
                self.assertEqual(conn.execute("SELECT kind,caller_owner_epoch FROM operations WHERE operation_id='legacy'").fetchone()[0], "worker")
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM operations").fetchone()[0], 1)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_slots").fetchone()[0], 0)

    def test_owner_json_cli_has_one_receipt_line_and_defined_exit_codes(self):
        request = Path(self.temp.name) / "request.json"
        request.write_text(json.dumps({"task_ref": TASK}), encoding="utf-8")
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path)}):
            output = io.StringIO()
            with redirect_stdout(output):
                code = bridge_main(["owner", "inspect", "--json-file", str(request)])
            self.assertEqual(code, 0)
            self.assertEqual(len(output.getvalue().splitlines()), 1)
            self.assertEqual(json.loads(output.getvalue())["status"], "absent")
            with journal.connect(self.path) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
            output = io.StringIO()
            with redirect_stdout(output):
                code = bridge_main(["owner", "inspect", "--json-file", str(request)])
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(output.getvalue()), {"status": "absent", "owner": None,
                                                           "deliveries": [], "events": []})

    def _legacy_owner_events(self):
        with sqlite3.connect(self.path) as conn:
            conn.executescript("""CREATE TABLE owner_slots (
                task_ref TEXT PRIMARY KEY, owner_epoch INTEGER NOT NULL,
                current_hapi_session_id TEXT, current_native_session_id TEXT,
                current_operation_id TEXT, status TEXT NOT NULL,
                updated_at REAL NOT NULL, previous_session_id TEXT);
                CREATE TABLE owner_events (
                event_id TEXT PRIMARY KEY, task_ref TEXT NOT NULL,
                owner_epoch INTEGER NOT NULL, kind TEXT NOT NULL,
                input_id TEXT, assignment_id TEXT,
                payload_json TEXT NOT NULL, created_at REAL NOT NULL);
                INSERT INTO owner_slots VALUES
                    ('HTMLMediaElement/cocoDB#42',1,NULL,NULL,NULL,'provisioning',1,NULL);
                INSERT INTO owner_events VALUES
                    ('z-first','HTMLMediaElement/cocoDB#42',1,'accepted',NULL,NULL,'{}',2),
                    ('a-second','HTMLMediaElement/cocoDB#42',1,'invoked',NULL,NULL,'{}',1);
                PRAGMA user_version=0;""")

    def test_cli_inspect_migrates_legacy_owner_events_in_insert_order(self):
        self._legacy_owner_events()
        request = Path(self.temp.name) / "request.json"
        request.write_text(json.dumps({"task_ref": TASK}), encoding="utf-8")
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path)}):
            output = io.StringIO()
            with redirect_stdout(output):
                code = bridge_main(["owner", "inspect", "--json-file", str(request)])
            self.assertEqual(code, 3)  # a provisioning Owner still needs reconciliation
            receipt = json.loads(output.getvalue())
            self.assertEqual(receipt["status"], "provisioning")
            self.assertEqual([(event["event_id"], event["seq"]) for event in receipt["events"]],
                             [("z-first", 1), ("a-second", 2)])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
            self.assertEqual([row[1] for row in conn.execute("PRAGMA table_info(owner_events)")][-1], "seq")

    def test_cli_inspect_readonly_legacy_migration_is_schema_incompatible(self):
        self._legacy_owner_events()
        request = Path(self.temp.name) / "request.json"
        request.write_text(json.dumps({"task_ref": TASK}), encoding="utf-8")
        real_connect = sqlite3.connect
        def readonly_connect(*_args, **_kwargs):
            return real_connect(f"file:{self.path}?mode=ro", uri=True)
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path)}), \
             mock.patch("bridge.journal.sqlite3.connect", side_effect=readonly_connect):
            output = io.StringIO()
            with redirect_stdout(output):
                code = bridge_main(["owner", "inspect", "--json-file", str(request)])
        self.assertEqual(code, 3)
        self.assertEqual(json.loads(output.getvalue()),
                         {"status": "failed", "error_code": "schema_incompatible"})
        with sqlite3.connect(self.path) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 0)
            self.assertNotIn("seq", [row[1] for row in conn.execute("PRAGMA table_info(owner_events)")])

    def test_wrapper_preserves_hapi_forwarder_and_adds_owner_hooks(self):
        settings = Path(self.temp.name) / "hapi-settings.json"
        settings.write_text(json.dumps({"hooks": {"SessionStart": [{"matcher": "*",
            "hooks": [{"type": "command", "command": "hapi hook-forwarder"}]}]}}))
        wrapper = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                                     "bin/cocodb-claude-wrapper"), run_name="test")
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path),
                                            "HAPI_SESSION_ID": "session-1",
                                            "CLAUDE_GUARD_RUNTIME": "direct-guard-runtime.json"},
                             clear=True), \
             mock.patch("sys.argv", ["wrapper", "--settings", str(settings)]), \
             mock.patch("bridge.owner.is_managed_session", return_value=True), \
             mock.patch("bridge.owner.claim", return_value={"status": "claimed",
                 "credential": "test-secret", "task_ref": TASK, "owner_epoch": 1}), \
             mock.patch("os.execv", side_effect=RuntimeError("captured")) as executed:
            with self.assertRaisesRegex(RuntimeError, "captured"):
                wrapper["main"]()
            merged = json.loads(Path(executed.call_args.args[1][2]).read_text())
            self.assertEqual(merged["hooks"]["SessionStart"][0]["hooks"][0]["command"],
                             "hapi hook-forwarder")
            self.assertEqual(set(merged["hooks"]), {"SessionStart", "UserPromptSubmit", "PreToolUse"})
            self.assertEqual(os.environ["CLAUDE_GUARD_RUNTIME"], "direct-guard-runtime.json")
        with mock.patch.dict("os.environ", {"HAPI_SESSION_ID": ""}), \
             mock.patch("sys.argv", ["wrapper", "--model", "sonnet"]), \
             mock.patch("os.execv", side_effect=RuntimeError("direct")) as direct:
            with self.assertRaisesRegex(RuntimeError, "direct"):
                wrapper["main"]()
            self.assertEqual(direct.call_args.args[1][1:3], ["--model", "sonnet"])
            self.assertEqual(direct.call_args.args[1][-2], "--settings")

    def test_wrapper_sandbox_claimed_owner_uses_recorded_worktree(self):
        self.path.touch()
        worktree = Path(self.temp.name) / "worktree"
        worktree.mkdir()
        settings = Path(self.temp.name) / "settings.json"
        settings.write_text("{}")
        config = Path(self.temp.name) / "sandbox.json"
        config.write_text(json.dumps({"writable_exceptions": {
            "owner": [str(self.path.parent)]}, "home_mode": {"owner": "isolated"}}))
        wrapper = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                                     "bin/cocodb-claude-wrapper"), run_name="test")
        claim = {"status": "claimed", "credential": "secret", "task_ref": TASK,
                 "owner_epoch": 1, "worktree": str(worktree)}
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path),
                                             "HAPI_SESSION_ID": "session-1",
                                             "COCODB_SESSION_SANDBOX_CONFIG": str(config),
                                             "COCODB_OWNER_GUARD_RUNTIME": "owner-guard-runtime.json",
                                             "CLAUDE_GUARD_RUNTIME": "direct-guard-runtime.json"}), \
             mock.patch("pathlib.Path.cwd", return_value=worktree), \
             mock.patch("sys.argv", ["wrapper", "--settings", str(settings)]), \
             mock.patch("bridge.owner.is_managed_session", return_value=True), \
             mock.patch("bridge.owner.claim", return_value=claim), \
             mock.patch("os.execv", side_effect=RuntimeError("captured")) as executed:
            with self.assertRaisesRegex(RuntimeError, "captured"):
                wrapper["main"]()
            self.assertEqual(os.environ["CLAUDE_GUARD_RUNTIME"], "owner-guard-runtime.json")
            args = executed.call_args.args[1]
            self.assertEqual(args[args.index("--role") + 1], "owner")
            notice = (Path(__file__).resolve().parents[1] /
                      "deploy/owner-notice.md").read_text(encoding="utf-8")
            self.assertEqual(args[args.index("--append-system-prompt") + 1], notice)
            self.assertEqual(args[args.index("--worktree") + 1], str(worktree))
            self.assertTrue(args[args.index("--home") + 1].startswith(str(worktree / ".cocodb-session")))
            config.write_text(json.dumps({"writable_exceptions": {
                "owner": [str(self.path.parent)]}, "home_mode": {"owner": "real"}}))
            with self.assertRaisesRegex(RuntimeError, "captured"):
                wrapper["main"]()
            args = executed.call_args.args[1]
            self.assertEqual(args[args.index("--home") + 1], os.environ["HOME"])
            claim["worktree"] = None
            with self.assertRaisesRegex(ValueError, "Owner slot"):
                wrapper["main"]()

    def test_wrapper_claimed_owner_appends_notice_preserving_existing_prompt(self):
        root = Path(__file__).resolve().parents[1]
        wrapper = runpy.run_path(str(root / "bin/cocodb-claude-wrapper"), run_name="test")
        notice = (root / "deploy/owner-notice.md").read_text(encoding="utf-8")
        settings = Path(self.temp.name) / "settings.json"
        settings.write_text("{}")
        claim = {"status": "claimed", "credential": "test-secret", "task_ref": TASK,
                 "owner_epoch": 1}
        for daemon in (False, True):
            for extra in ([], ["--append-system-prompt", "existing prompt"],
                          ["--append-system-prompt=existing prompt"],
                          ["--", "--append-system-prompt", "literal user text"]):
                with self.subTest(daemon=daemon, extra=extra):
                    env = {"COCODB_JOURNAL": str(self.path), "HAPI_SESSION_ID": "session-1",
                           "COCODB_UPSTREAM_CLAUDE": "/fake/claude"}
                    if daemon:
                        env["COCODB_RUNNER_BROKER_SOCKET"] = "/fake/runner.sock"
                    with mock.patch.dict("os.environ", env, clear=True), \
                         mock.patch("sys.argv", ["wrapper", "--settings", str(settings), *extra]), \
                         mock.patch("bridge.owner.is_managed_session", return_value=True), \
                         mock.patch("bridge.owner.claim", return_value=claim), \
                         mock.patch("bridge.owner._runner_marker", return_value="123:1"), \
                         mock.patch("bridge.daemon_client.send"), \
                         mock.patch("bridge.daemon_client.result", side_effect=[{"managed": True}, claim]), \
                         mock.patch("os.execv", side_effect=RuntimeError("captured")) as executed:
                        with self.assertRaisesRegex(RuntimeError, "captured"):
                            wrapper["main"]()
                    args = executed.call_args.args[1]
                    if extra and extra[0].startswith("--append-system-prompt="):
                        self.assertEqual(args[3:], ["--append-system-prompt=existing prompt\n\n" + notice])
                    else:
                        self.assertEqual(args[3:5], ["--append-system-prompt",
                            ("existing prompt\n\n" if extra and extra[0] != "--" else "") + notice])
                    if extra and extra[0] == "--":
                        self.assertEqual(args[5:], extra)

    def test_wrapper_notice_requires_claim_and_existing_file(self):
        root = Path(__file__).resolve().parents[1]
        wrapper = runpy.run_path(str(root / "bin/cocodb-claude-wrapper"), run_name="test")
        argv = ["--append-system-prompt", "existing prompt"]
        for claim, exists in ((None, True), ({}, True), ({"status": "pending"}, True),
                              ({"status": "claimed"}, False)):
            with self.subTest(claim=claim, exists=exists), \
                 mock.patch.dict("os.environ", {}, clear=True), \
                 mock.patch("pathlib.Path.is_file", return_value=exists), \
                 mock.patch("os.execv", side_effect=RuntimeError("captured")) as executed:
                with self.assertRaisesRegex(RuntimeError, "captured"):
                    wrapper["_exec_claude"]("/fake/claude", argv, claim)
                executed.assert_called_once_with("/fake/claude", ["/fake/claude", *argv])

    def test_resolver_schema_and_target_are_checked(self):
        seen = []
        def fake_resolver(command, **kwargs):
            seen.append(command)
            return mock.Mock(returncode=0, stdout=json.dumps({"schema_version": "model-resolution/v1",
                "requested_tier": "opus", "runtime": "claude", "execution_target": "opus"}))
        resolved = owner.resolve("owner", "opus", runner=fake_resolver)
        self.assertEqual(resolved["execution_target"], "opus")
        self.assertEqual(seen[0][-3:], ["--target", "opus_claude", "--json"])
        with self.assertRaisesRegex(ValueError, "schema_incompatible"):
            owner.resolve("owner", "opus", runner=lambda *args, **kwargs: mock.Mock(
                returncode=0, stdout='{"schema_version":"old","requested_tier":"opus","execution_target":"opus"}'))
        with mock.patch.dict("os.environ", {"COCODB_MODEL_RESOLVER": str(self.path.parent / "absent.mjs")}):
            with self.assertRaisesRegex(ValueError, "resolver_unavailable"):
                owner.resolve("owner", "opus")

    def test_claim_requires_reserved_runner_marker_and_is_one_time(self):
        started = self.start()
        with mock.patch.dict("os.environ", {"HAPI_SESSION_ID": started["hapi_session_id"]}):
            with self.assertRaisesRegex(ValueError, "hapi_runner_marker_mismatch"):
                with mock.patch("bridge.owner._runner_marker", return_value="123:other"):
                    owner.claim(self.path, {"hapi_session_id": started["hapi_session_id"]})
            with mock.patch("bridge.owner._runner_marker", return_value="123:1"):
                claimed = owner.claim(self.path, {"hapi_session_id": started["hapi_session_id"]})
                with self.assertRaisesRegex(ValueError, "credential_already_claimed"):
                    owner.claim(self.path, {"hapi_session_id": started["hapi_session_id"]})
        with journal.connect(self.path) as conn:
            row = conn.execute("SELECT credential_hash,process_marker FROM owner_instances").fetchone()
        self.assertEqual(row["credential_hash"], hashlib.sha256(claimed["credential"].encode()).hexdigest())
        self.assertNotEqual(row["credential_hash"], claimed["credential"])
        self.assertEqual(row["process_marker"], "123:1")

    def test_wrapper_settings_validation_precedes_one_time_claim(self):
        started = self.start()
        session = started["hapi_session_id"]
        wrapper = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                                     "bin/cocodb-claude-wrapper"), run_name="test")
        settings = Path(self.temp.name) / "settings.json"
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path),
                                           "HAPI_SESSION_ID": session}, clear=True), \
             mock.patch("bridge.owner._runner_marker", return_value="123:1"), \
             mock.patch("os.execv", side_effect=RuntimeError("captured")):
            for args in ([], ["--settings", str(settings)]):
                with self.subTest(args=args), mock.patch("sys.argv", ["wrapper", *args]):
                    with self.assertRaises(ValueError):
                        wrapper["main"]()
                    with journal.connect(self.path) as conn:
                        self.assertIsNone(conn.execute("SELECT credential_hash FROM owner_instances").fetchone()[0])
            settings.write_text("not JSON")
            with mock.patch("sys.argv", ["wrapper", "--settings", str(settings)]):
                with self.assertRaises(ValueError):
                    wrapper["main"]()
            with journal.connect(self.path) as conn:
                self.assertIsNone(conn.execute("SELECT credential_hash FROM owner_instances").fetchone()[0])
            settings.write_text("{}")
            with mock.patch("sys.argv", ["wrapper", "--settings", str(settings)]):
                with self.assertRaisesRegex(RuntimeError, "captured"):
                    wrapper["main"]()
                with journal.connect(self.path) as conn:
                    self.assertIsNotNone(conn.execute("SELECT credential_hash FROM owner_instances").fetchone()[0])
                with self.assertRaisesRegex(ValueError, "credential_already_claimed"):
                    wrapper["main"]()

    def test_wrapper_unmanaged_session_uses_direct_branch(self):
        self.start()
        wrapper = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                                     "bin/cocodb-claude-wrapper"), run_name="test")
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path),
                                           "HAPI_SESSION_ID": "unmanaged"}, clear=True), \
             mock.patch("sys.argv", ["wrapper", "--model", "sonnet"]), \
             mock.patch("bridge.owner.claim") as claim, \
             mock.patch("os.execv", side_effect=RuntimeError("direct")):
            with self.assertRaisesRegex(RuntimeError, "direct"):
                wrapper["main"]()
            claim.assert_not_called()

    def test_wrapper_direct_sessions_bypass_owner_sandbox_and_guard_override(self):
        wrapper = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                                     "bin/cocodb-claude-wrapper"), run_name="test")
        upstream = "/fake/claude"
        direct_settings = str(Path(__file__).resolve().parents[1] /
                              "bridge/settings/hold-hooks.json")
        for name, session, journal_path, guard_runtime in (
                ("no session", None, str(self.path), "direct-guard-runtime.json"),
                ("no journal", "session-1", None, None),
                ("unmanaged", "unmanaged", str(self.path), "direct-guard-runtime.json")):
            with self.subTest(name=name):
                env = {"COCODB_UPSTREAM_CLAUDE": upstream,
                       "COCODB_SESSION_SANDBOX_CONFIG": "/fake/sandbox.json",
                       "COCODB_OWNER_GUARD_RUNTIME": "owner-guard-runtime.json"}
                if session is not None:
                    env["HAPI_SESSION_ID"] = session
                if journal_path is not None:
                    env["COCODB_JOURNAL"] = journal_path
                if guard_runtime is not None:
                    env["CLAUDE_GUARD_RUNTIME"] = guard_runtime
                with mock.patch.dict("os.environ", env, clear=True), \
                     mock.patch("sys.argv", ["wrapper", "--model", "sonnet",
                                             "--append-system-prompt", "direct prompt"]), \
                     mock.patch("bridge.owner.is_managed_session", return_value=False), \
                     mock.patch("bridge.owner.claim") as claim, \
                     mock.patch("os.execv", side_effect=RuntimeError("direct")) as executed:
                    with self.assertRaisesRegex(RuntimeError, "direct"):
                        wrapper["main"]()
                    executed.assert_called_once_with(upstream, [upstream, "--model", "sonnet",
                                                                "--append-system-prompt", "direct prompt",
                                                                "--settings", direct_settings])
                    claim.assert_not_called()
                    self.assertEqual(os.environ.get("CLAUDE_GUARD_RUNTIME"), guard_runtime)

    def test_wrapper_daemon_unmanaged_session_preserves_argv(self):
        wrapper = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                                     "bin/cocodb-claude-wrapper"), run_name="test")
        for extra in ([], ["--append-system-prompt", "direct prompt"]):
            argv = ["--model", "sonnet", *extra]
            with self.subTest(extra=extra), \
                 mock.patch.dict("os.environ", {"COCODB_RUNNER_BROKER_SOCKET": "/fake/runner.sock",
                                                "COCODB_UPSTREAM_CLAUDE": "/fake/claude"}, clear=True), \
                 mock.patch("sys.argv", ["wrapper", *argv]), \
                 mock.patch("bridge.daemon_client.send"), \
                 mock.patch("bridge.daemon_client.result", return_value={"managed": False}), \
                 mock.patch("bridge.owner.claim") as claim, \
                 mock.patch("os.execv", side_effect=RuntimeError("direct")) as executed:
                with self.assertRaisesRegex(RuntimeError, "direct"):
                    wrapper["main"]()
                executed.assert_called_once_with("/fake/claude", ["/fake/claude", *argv])
                claim.assert_not_called()

    def test_wrapper_sandbox_rejects_missing_or_unclaimed_owner_slot(self):
        wrapper = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                                     "bin/cocodb-claude-wrapper"), run_name="test")
        settings = Path(self.temp.name) / "settings.json"
        settings.write_text("{}")
        with mock.patch.dict("os.environ", {"COCODB_SESSION_SANDBOX_CONFIG": "/fake/sandbox.json",
                                            "COCODB_JOURNAL": str(self.path),
                                            "HAPI_SESSION_ID": "session-1"},
                             clear=True), mock.patch("os.execv") as executed:
            for claimed in (None, {}, {"status": "pending"}):
                with self.subTest(claimed=claimed):
                    with self.assertRaisesRegex(ValueError, "managed Owner slot required for sandbox"):
                        wrapper["_exec_claude"]("/fake/claude", [], claimed)
                    with mock.patch("sys.argv", ["wrapper", "--settings", str(settings)]), \
                         mock.patch("bridge.owner.is_managed_session", return_value=True), \
                         mock.patch("bridge.owner.claim", return_value=claimed) as claim:
                        with self.assertRaisesRegex(ValueError, "managed Owner slot required for sandbox"):
                            wrapper["main"]()
                        claim.assert_called_once_with(self.path, {"hapi_session_id": "session-1"})
            executed.assert_not_called()

    def test_missing_runner_marker_blocks_first_query(self):
        with mock.patch.object(self.client, "get", return_value={"session": {"metadata": {}}}):
            result = self.start()
        self.assertEqual(result["status"], "unknown")
        self.assertEqual(self.client.messages, [])
        with mock.patch.dict("os.environ", {"HAPI_SESSION_ID": result["hapi_session_id"]}):
            with self.assertRaisesRegex(ValueError, "hapi_runner_marker_mismatch"):
                with mock.patch("bridge.owner._runner_marker", return_value="123:1"):
                    owner.claim(self.path, {"hapi_session_id": result["hapi_session_id"]})

    def test_start_rejects_ended_or_mismatched_assignment(self):
        self.start()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_assignments SET state='ended' WHERE assignment_id='assignment-1'")
        with self.assertRaisesRegex(ValueError, "assignment_ended"):
            self.start()
        with self.assertRaisesRegex(ValueError, "assignment identity conflict"):
            self.start(ticket_id="ticket-other")
        self.assertEqual(len(self.client.spawns), 1)

    def test_spawn_capability_mapping_has_no_permission_fallback(self):
        self.assertEqual(hapi.spawn_body("/work", "codex", "gpt-6.1-sol", "yolo", "high"),
                         {"directory": "/work", "agent": "codex", "model": "gpt-6.1-sol",
                          "startingMode": "remote", "modelReasoningEffort": "high",
                          "permissionMode": "yolo"})
        self.assertNotIn("permissionMode", hapi.spawn_body("/work", "dsh", "model", "default"))
        with self.assertRaisesRegex(ValueError, "invalid_permission_mode"):
            hapi.spawn_body("/work", "codex", "gpt-6.1-sol", "bypassPermissions")

    def test_signed_first_receipt_uses_optional_p8_status_without_blocking(self):
        status = Path(self.temp.name) / "p8-status.json"
        status.write_text(json.dumps({"observed_at": "2026-11-19T00:00:00Z",
                                      "seven_day_percent": 36, "pause": False}))
        key = Path(self.temp.name) / "hmac.key"
        key.write_bytes(b"x" * 32)
        sent = []
        with mock.patch.dict("os.environ", {"COCODB_USAGE_STATUS_FILE": str(status),
                                            "COCODB_HMAC_KEY_FILE": str(key)}):
            result = message.send(self.path, "a/b", 9, "owner", "discussion", "接单回执",
                                  sender=lambda repo, issue, body: sent.append(body) or "12")
            self.assertEqual(result["status"], "sent")
            self.assertIn("7 日用量 36%", sent[0])
            self.assertIn("本 Issue Owner/Worker 会话 0/0", sent[0])
            self.assertTrue(message.verify(sent[0])["valid"])
            status.unlink()
            result = message.send(self.path, "a/b", 9, "owner", "brief", "阶段简报",
                                  sender=lambda repo, issue, body: sent.append(body) or "13")
            self.assertEqual(result["status"], "sent")
            self.assertNotIn("用量状态", sent[1])

    def test_delivery_idempotent_and_invoked_distinct_from_post_ok(self):
        self.start()
        # Simulate the authenticated native binding completed by the wrapper hook.
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id='native-1'")
        data = {"task_ref": TASK, "ticket_id": "ticket-1", "assignment_id": "assignment-1",
                "inputs": [delivered_input()]}
        one = owner.deliver(self.path, data, self.client)
        self.assertEqual(one["receipts"][0]["state"], "queued")
        self.assertIn("cocodb-owner-input:", self.client.messages[-1][1]["text"])
        two = owner.deliver(self.path, data, self.client)
        self.assertEqual(two["receipts"][0]["state"], "invoked")
        self.assertEqual(self.client.queued[-1], {"localIds": [one["receipts"][0]["local_id"]]})
        self.assertEqual(len(self.client.messages), 2)  # bootstrap + one input
        inspected = owner.inspect(self.path, {"task_ref": TASK})
        self.assertEqual(inspected["deliveries"][-1]["state"], "invoked")
        local_id = one["receipts"][0]["local_id"]
        self.client.turn_messages = [
            {"seq": 1, "localId": local_id, "content": {"type": "user"}},
            {"seq": 2, "content": {"type": "output", "data": {"type": "result"}}}]
        ended = owner.inspect(self.path, {"task_ref": TASK}, client=self.client)
        self.assertEqual(ended["deliveries"][-1]["state"], "turn_ended")
        self.assertEqual(ended["events"][-1]["kind"], "turn_ended")

    def test_ensure_brief_formal_deliver_readback_current_generation_and_legacy(self):
        # The HAPI launch input is an origin trigger, not the assignment text.
        started = self.start(input_id='origin:trigger', source_event_id='trigger', text='c' * 68)
        self._bind_ready_owner(started, 'native-1')
        request = brief_request()
        # Exercise the actual local owner JSON command, not a parallel writer.
        request_file = Path(self.temp.name) / 'brief.json'
        request_file.write_text(json.dumps(request))
        with mock.patch.dict(os.environ, {'COCODB_JOURNAL': str(self.path)}), \
                mock.patch('bridge.hapi.Client', return_value=self.client), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(bridge_main(['owner', 'deliver', '--json-file', str(request_file)]), 1)
            self.assertEqual(json.loads(output.getvalue())['error_code'], 'brief_ensure_flag_mismatch')
            output.seek(0)
            output.truncate()
            self.assertEqual(bridge_main(['owner', 'deliver', '--json-file', str(request_file), '--ensure-brief']), 0)
        first = json.loads(output.getvalue())
        row, = first['receipts']
        item, = request['inputs']
        self.assertEqual(first['status'], 'ensured')
        self.assertEqual({k: row[k] for k in ('task_ref', 'ticket_id', 'assignment_id', 'slot_role', 'owner_epoch')},
                         dict(task_ref=TASK, ticket_id='ticket-1', assignment_id='assignment-1', slot_role='owner', owner_epoch=1))
        self.assertEqual({k: row[k] for k in ('input_id', 'source', 'source_event_id', 'payload_sha256')},
                         {k: item[k] for k in ('input_id', 'source', 'source_event_id', 'payload_sha256')})
        self.assertEqual((row['state'], row['invoked_at'], row['finished_at']), ('queued', None, None))
        self.assertEqual(owner.deliver(self.path, request, self.client), first)
        owner.reconcile_inputs(self.path, TASK, self.client)
        self.assertIsNone(owner.deliver(self.path, request, self.client)['receipts'][0]['invoked_at'])
        # A new authorized SA assignment in the same epoch gets the old row,
        # not new text, identity, or permission to send on the old assignment.
        self.start(assignment_id='assignment-2', input_id='origin:trigger', source_event_id='trigger', text='c' * 68)
        owner.stop(self.path, dict(task_ref=TASK, ticket_id='ticket-1', assignment_id='assignment-1',
                                  scope='assignment', reason='ticket_ended'))
        again = owner.deliver(self.path, brief_request(assignment_id='assignment-2'), self.client)
        self.assertEqual(again['assignment_id'], 'assignment-2')
        self.assertEqual(again['receipts'], [row])
        self.assertEqual(sum(body['localId'] == row['local_id'] for _, body in self.client.messages), 1)
        with journal.connect(self.path) as conn:
            self.assertEqual([tuple(r) for r in conn.execute('SELECT input_id,length(text) FROM owner_inputs ORDER BY id')],
                             [('origin:trigger', 68), (item['input_id'], len(item['text']))])

        for i, legacy_key in enumerate(('assignment:legacy-0', 'assignment:legacy-1:legacy-assignment-1')):
            with self.subTest(legacy_key=legacy_key):
                ticket_id, assignment_id = f'legacy-{i}', f'legacy-assignment-{i}'
                req = brief_request(ticket_id=ticket_id, assignment_id=assignment_id)
                with journal.transaction(self.path) as conn:
                    owner._assign(conn, req, 1)
                    # The legacy source-event ID need not equal its explicit
                    # assignment input identity; neither may be rewritten.
                    old = owner._input(conn, TASK, 1, ticket_id, assignment_id,
                        delivered_input(legacy_key, 'control', f'legacy-event-{i}', req['inputs'][0]['text']), False)
                    conn.execute("UPDATE owner_inputs SET state='invoked',invoked_at=1234 WHERE id=?", (old['id'],))
                before = len(self.client.messages)
                receipt, = owner.deliver(self.path, req, self.client)['receipts']
                self.assertEqual((receipt['input_id'], receipt['source_event_id'], receipt['local_id'], receipt['invoked_at']),
                                 (legacy_key, f'legacy-event-{i}', old['local_id'], 1234))
                self.assertEqual(len(self.client.messages), before)
                req['inputs'][0] = delivered_input(req['inputs'][0]['input_id'], 'control', req['inputs'][0]['source_event_id'], 'not the old brief')
                with self.assertRaisesRegex(ValueError, 'brief input identity conflict'):
                    owner.deliver(self.path, req, self.client)

    def test_ensure_brief_rejects_both_unique_and_ownership_conflicts(self):
        started = self.start()
        self._bind_ready_owner(started, 'native-1')
        for i, conflict in enumerate(('input-key', 'source-event-key', 'split-keys', 'ticket', 'assignment', 'epoch', 'slot', 'hash',
                                      'legacy-event-key', 'legacy-assignment-key')):
            with self.subTest(conflict=conflict):
                req = brief_request(ticket_id=f'ticket-{i+2}', assignment_id=f'assignment-{i+2}')
                item, = req['inputs']
                key = item['input_id']
                with journal.transaction(self.path) as conn:
                    owner._assign(conn, req, 1)
                    ticket, assignment, epoch, role = req['ticket_id'], req['assignment_id'], 1, 'owner'
                    if conflict == 'legacy-event-key':
                        item = dict(item, input_id=f'not-a-brief-{i}', source_event_id=f'assignment:{ticket}')
                    if conflict == 'legacy-assignment-key':
                        item = dict(item, input_id=f'assignment:{ticket}:{assignment}', source_event_id=f'legacy-event-{i}')
                        assignment = 'wrong-original-assignment'
                    if conflict in ('input-key', 'split-keys'):
                        owner._input(conn, TASK, epoch, ticket, assignment,
                                     dict(item, source_event_id=f'other-event-{i}'), False)
                    if conflict in ('source-event-key', 'split-keys'):
                        owner._input(conn, TASK, epoch, ticket, assignment,
                                     dict(item, input_id=f'other-input-{i}'), False)
                    if conflict not in ('input-key', 'source-event-key', 'split-keys'):
                        if conflict == 'ticket': ticket = 'other-ticket'
                        if conflict == 'assignment': assignment = 'unauthorized'
                        if conflict == 'epoch': epoch = 2
                        if conflict == 'slot': role = 'secondary_owner'
                        if conflict == 'hash': item = delivered_input(key, 'control', key, 'different brief')
                        owner._input(conn, TASK, epoch, ticket, assignment, item, False, role)
                    before = [tuple(r) for r in conn.execute('SELECT * FROM owner_inputs ORDER BY id')]
                posts = len(self.client.messages)
                with self.assertRaisesRegex(ValueError, 'brief input identity conflict'):
                    owner.deliver(self.path, req, self.client)
                with journal.connect(self.path) as conn:
                    self.assertEqual([tuple(r) for r in conn.execute('SELECT * FROM owner_inputs ORDER BY id')], before)
                self.assertEqual(len(self.client.messages), posts)

    def test_provisioning_delivery_is_durable_and_inspect_filters_ticket(self):
        self.start()
        second = self.start(ticket_id="ticket-2", assignment_id="assignment-2",
                            source_event_id="gh:3", input_id="input-3")
        self.assertEqual(second["status"], "attached")
        result = owner.deliver(self.path, {"task_ref": TASK, "ticket_id": "ticket-2",
            "assignment_id": "assignment-2", "inputs": [delivered_input("input-4", event="gh:4")]},
            self.client)
        self.assertEqual(result["status"], "delivered")
        self.assertEqual(result["receipts"][0]["state"], "accepted")
        filtered = owner.inspect(self.path, {"task_ref": TASK, "ticket_id": "ticket-2"})
        self.assertEqual([x["input_id"] for x in filtered["deliveries"]],
                         ["input-3", "input-4"])
        self.assertEqual([(x["input_id"], x["kind"]) for x in filtered["events"] if x["input_id"]],
                         [("input-3", "accepted"), ("input-3", "delivery_blocked"),
                          ("input-4", "accepted"), ("input-4", "delivery_blocked")])
        self.assertEqual([x["payload"]["reason"] for x in filtered["events"] if x["kind"] == "delivery_blocked"],
                         ["slot_not_ready", "slot_not_ready"])
        self.assertEqual([x["seq"] for x in filtered["events"]],
                         sorted(x["seq"] for x in filtered["events"]))

    def test_inspect_cursor_uses_insert_sequence_not_event_id(self):
        self.start()
        with journal.transaction(self.path) as conn:
            epoch = conn.execute("SELECT owner_epoch FROM owner_slots WHERE task_ref=?", (TASK,)).fetchone()[0]
            for event_id in ("z-last-lexically", "a-first-lexically"):
                conn.execute("""INSERT INTO owner_events
                    (event_id,task_ref,owner_epoch,kind,payload_json,created_at,seq)
                    VALUES (?,?,?,'accepted','{}',0,(SELECT COALESCE(MAX(seq),0)+1 FROM owner_events))""",
                    (event_id, TASK, epoch))
        events = owner.inspect(self.path, {"task_ref": TASK})["events"]
        self.assertEqual([event["event_id"] for event in events[-2:]],
                         ["z-last-lexically", "a-first-lexically"])
        later = owner.inspect(self.path, {"task_ref": TASK,
                                          "since_event_id": "z-last-lexically"})["events"]
        self.assertEqual([event["event_id"] for event in later], ["a-first-lexically"])

    def test_inspect_requires_client_native_authentication_and_probe(self):
        started = self.start()
        request = {"task_ref": TASK}
        self.assertEqual(owner.inspect(self.path, request, self.client)["status"], "provisioning")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id='native-1'")
        self.assertEqual(owner.inspect(self.path, request, self.client)["status"], "provisioning")
        with mock.patch.dict("os.environ", {"HAPI_SESSION_ID": started["hapi_session_id"]}), \
             mock.patch("bridge.owner._runner_marker", return_value="123:1"):
            claimed = owner.claim(self.path, {"hapi_session_id": started["hapi_session_id"]})
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_instances SET native_session_id='native-1'")
        self.assertEqual(owner.inspect(self.path, request, self.client)["status"], "provisioning")
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_instances SET environment_probe_passed=1")
        self.assertEqual(owner.inspect(self.path, request, self.client)["status"], "current")
        self.assertEqual(owner.inspect(self.path, request)["status"], "unknown")
        self.assertTrue(claimed["credential"])

    def test_inspect_terminal_launch_exit_marks_spawn_failed_once(self):
        started = self.start()
        self.client.turn_messages = [{"seq": seq, "role": "agent", "content": {"type": "event",
            "data": {"type": "message", "message": "Process exited unexpectedly: code 1"}}}
            for seq in (2, 3)] + [{"seq": 4, "role": "agent", "content": {"type": "event",
            "data": {"type": "message", "message": "Process exited unexpectedly 3 times in a row: "
                     "Claude Code process exited with code 1. Dropping the queued message"}}}]
        result = owner.inspect(self.path, {"task_ref": TASK}, client=self.client)
        self.assertEqual(result["status"], "unknown")
        self.assertEqual(result["owner"]["status"], "unknown")
        with journal.connect(self.path) as conn:
            op = conn.execute("SELECT state,last_error FROM operations WHERE operation_id=?",
                              (started["operation_id"],)).fetchone()
        self.assertEqual((op["state"], op["last_error"]), ("spawn_failed", "owner_process_exited"))
        failed = [event for event in result["events"] if event["kind"] == "failed"]
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0]["payload"]["error_code"], "owner_process_exited")
        self.assertIn("Process exited unexpectedly", failed[0]["payload"]["detail"])
        again = owner.inspect(self.path, {"task_ref": TASK}, client=self.client)
        self.assertEqual(len([event for event in again["events"] if event["kind"] == "failed"]), 1)

    def test_inspect_single_launch_exit_retries_until_inactive(self):
        started = self.start()
        self.client.turn_messages = [{"role": "agent", "content": {"type": "event",
            "data": {"type": "message", "message": "Process exited unexpectedly: code 1"}}}]
        self.assertEqual(owner.inspect(self.path, {"task_ref": TASK}, self.client)["status"], "provisioning")
        self.client.active = False
        self.assertEqual(owner.inspect(self.path, {"task_ref": TASK}, self.client)["status"], "unknown")
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT state FROM operations WHERE operation_id=?",
                                          (started["operation_id"],)).fetchone()[0], "spawn_failed")

    def test_inspect_ready_slot_ignores_launch_exit(self):
        started = self.start()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id='native-1'")
        self.client.turn_messages = [{"role": "agent", "content": {"type": "event",
            "data": {"type": "message", "message": "Process exited unexpectedly 3 times in a row"}}}]
        owner.inspect(self.path, {"task_ref": TASK}, self.client)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT status FROM owner_slots").fetchone()[0], "ready")
            self.assertNotEqual(conn.execute("SELECT state FROM operations WHERE operation_id=?",
                                             (started["operation_id"],)).fetchone()[0], "spawn_failed")

    def test_inspect_launch_exit_lookup_failure_keeps_provisioning(self):
        self.start()
        original_get = self.client.get
        def failed_messages(path):
            if path.endswith("/messages"):
                raise hapi.HapiError("temporary disconnect", unknown=True)
            return original_get(path)
        with mock.patch.object(self.client, "get", side_effect=failed_messages):
            self.assertEqual(owner.inspect(self.path, {"task_ref": TASK}, self.client)["status"],
                             "provisioning")

    def test_cli_inspect_without_hapi_and_stale_claim_have_nonzero_receipts(self):
        started = self.start()
        request = Path(self.temp.name) / "request.json"
        request.write_text(json.dumps({"task_ref": TASK}), encoding="utf-8")
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path),
                                           "HAPI_PUBLIC_URL": "", "HAPI_ACCESS_TOKEN": "",
                                           "CLI_API_TOKEN": ""}):
            output = io.StringIO()
            with redirect_stdout(output):
                code = bridge_main(["owner", "inspect", "--json-file", str(request)])
            self.assertEqual(code, 3)
            self.assertEqual(json.loads(output.getvalue())["status"], "provisioning")
        request.write_text(json.dumps({"hapi_session_id": started["hapi_session_id"]}), encoding="utf-8")
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path),
                                           "HAPI_SESSION_ID": started["hapi_session_id"]}), \
             mock.patch("bridge.owner._runner_marker", return_value="123:1"):
            with journal.transaction(self.path) as conn:
                conn.execute("UPDATE owner_slots SET owner_epoch=owner_epoch+1")
            output = io.StringIO()
            with redirect_stdout(output):
                code = bridge_main(["owner", "claim", "--json-file", str(request)])
            self.assertEqual(code, 1)
            self.assertEqual(json.loads(output.getvalue()), {"status": "failed", "error_code": "stale_owner"})

    def test_controlled_report_projects_once_after_confirmed_message(self):
        started = self.start()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id='native-1'")
        body = Path(self.temp.name) / "body.md"
        body.write_text("阶段报告", encoding="utf-8")
        report = Path(self.temp.name) / "report.json"
        report.write_text(json.dumps({"task_ref": TASK, "ticket_id": "ticket-1",
            "assignment_id": "assignment-1", "report_id": "report-1", "state": "waiting",
            "summary": "等待用户", "question": "请确认范围"}), encoding="utf-8")
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path),
                                            "HAPI_SESSION_ID": started["hapi_session_id"]}), \
             mock.patch("bridge.owner._runner_marker", return_value="123:1"):
            claimed = owner.claim(self.path, {"hapi_session_id": started["hapi_session_id"]})
            with mock.patch.dict("os.environ", {"COCODB_OWNER_CREDENTIAL": claimed["credential"]}), \
                 mock.patch("bridge.cli.message.send", side_effect=[{"status": "unknown"},
                     {"status": "sent"}, {"status": "sent"}]):
                args = ["task-message", "--repo", "HTMLMediaElement/cocoDB", "--issue", "42",
                        "--kind", "brief", "--body-file", str(body),
                        "--report-file", str(report)]
                self.assertEqual(bridge_main([*args, "--role", "control"]), 1)
                output = io.StringIO()
                with redirect_stdout(output):
                    self.assertEqual(bridge_main(args), 0)
                self.assertNotIn("report_event", json.loads(output.getvalue()))
                for _ in range(2):
                    output = io.StringIO()
                    with redirect_stdout(output):
                        self.assertEqual(bridge_main(args), 0)
                    self.assertEqual(json.loads(output.getvalue())["report_event"]["status"], "recorded")
        events = owner.inspect(self.path, {"task_ref": TASK, "ticket_id": "ticket-1"})["events"]
        self.assertEqual([event["kind"] for event in events if event["kind"] in ("report", "attention")],
                         ["report", "attention"])
        attention = next(event for event in events if event["kind"] == "attention")
        self.assertEqual(attention["payload"]["question"], "请确认范围")
        self.assertEqual(attention["payload"]["askedBy"], "owner")

    def test_hold_preserves_input_and_blocks_send(self):
        started = self.start()
        self._bind_ready_owner(started, "native-1")
        journal.set_hold(self.path, TASK, "owner", True, 1, "park:1")
        first = self.start()
        self.assertEqual(first["status"], "held")
        self.assertEqual(first["input"], started["input"])
        result = owner.deliver(self.path, {"task_ref": TASK, "ticket_id": "ticket-1",
            "assignment_id": "assignment-1", "inputs": [delivered_input()]}, self.client)
        self.assertEqual(result["status"], "held")
        self.assertEqual(result["receipts"][0]["state"], "held")
        self.assertEqual(len(self.client.messages), 1)  # bootstrap only; no task input
        journal.set_hold(self.path, TASK, "owner", False, 2, "continue:2")
        resumed = owner.resume(self.path, TASK, self.client)
        self.assertEqual([r["state"] for r in resumed["receipts"]], ["queued", "queued"])
        self.assertEqual(len(self.client.messages), 3)
        again = owner.resume(self.path, TASK, self.client)
        self.assertEqual([r["state"] for r in again["receipts"]], ["invoked", "invoked"])
        self.assertEqual(len(self.client.messages), 3)

    def test_ensure_brief_requires_existing_assignment_current_authenticated_epoch_and_no_hold(self):
        started = self.start()
        request = brief_request()
        with self.assertRaisesRegex(ValueError, 'slot_not_ready'):
            owner.deliver(self.path, request, self.client)
        self._bind_ready_owner(started, 'native-1')
        with self.assertRaisesRegex(ValueError, 'assignment_inactive'):
            owner.deliver(self.path, brief_request(assignment_id='not-authorized'), self.client)
        with self.assertRaisesRegex(ValueError, 'stale_owner_epoch'):
            owner.deliver(self.path, brief_request(epoch=2), self.client)
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_instances SET environment_probe_passed=0')
        with self.assertRaisesRegex(ValueError, 'slot_not_authenticated'):
            owner.deliver(self.path, request, self.client)
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_instances SET environment_probe_passed=1')
        journal.set_hold(self.path, TASK, 'owner', True, 1, 'brief-park')
        with self.assertRaisesRegex(ValueError, 'owner_held'):
            owner.deliver(self.path, request, self.client)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_inputs').fetchone()[0], 1)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_assignments').fetchone()[0], 1)
        self.assertEqual(len(self.client.messages), 1)  # bootstrap only
        journal.set_hold(self.path, TASK, 'owner', False, 2, 'brief-continue')
        accepted = owner.deliver(self.path, request, self.client)
        journal.set_hold(self.path, TASK, 'owner', True, 3, 'brief-park-again')
        with self.assertRaisesRegex(ValueError, 'owner_held'):
            owner.deliver(self.path, request, self.client)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute('SELECT local_id FROM owner_inputs WHERE input_id=?',
                (request['inputs'][0]['input_id'],)).fetchone()[0], accepted['receipts'][0]['local_id'])

    def test_spawn_unknown_never_retries(self):
        self.client.mode = "spawn_unknown"
        first = self.start()
        self.assertEqual(first["status"], "spawn_unknown")
        self.client.mode = "ok"
        again = self.start()
        self.assertEqual(again["status"], "spawn_unknown")
        self.assertEqual(len(self.client.spawns), 1)

    def test_definite_429_has_retry_after_and_no_automatic_new_owner(self):
        self.client.mode = "rate_limit"
        first = self.start()
        self.assertEqual((first["status"], first["error_code"], first["retry_after"]),
                         ("failed", "rate_limited", 5))
        self.client.mode = "ok"
        again = self.start()
        self.assertEqual(again["error_code"], "explicit_replace_required")
        self.assertEqual(len(self.client.spawns), 1)

    def test_incompatible_permission_is_terminal_without_fallback(self):
        self.client.mode = "invalid_permission"
        result = self.start()
        self.assertEqual((result["status"], result["error_code"]),
                         ("failed", "invalid_permission_mode"))
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT state FROM operations WHERE operation_id=?",
                                          (result["operation_id"],)).fetchone()[0], "incompatible")
        self.assertEqual(len(self.client.spawns), 1)

    def test_client_retries_only_bounded_rate_limit_with_same_body(self):
        client = object.__new__(hapi.Client)
        bodies = []
        def request(method, path, body, **kwargs):
            bodies.append(body.copy())
            if len(bodies) == 1:
                raise hapi.HapiError("HTTP 429", retry_after=1)
            return 200, {"type": "success", "sessionId": "s"}, "{}"
        client._request = request
        with mock.patch("bridge.hapi.time.sleep") as sleep:
            response, _ = client.post_with_raw("/spawn", {"permissionMode": "yolo"})
        self.assertEqual(response["sessionId"], "s")
        self.assertEqual(bodies, [{"permissionMode": "yolo"}] * 2)
        sleep.assert_called_once_with(1)

    def test_hook_claim_binds_native_and_blocks_direct_prompt_with_held_id(self):
        started = self.start()
        with mock.patch.dict("os.environ", {"COCODB_JOURNAL": str(self.path),
                                            "HAPI_SESSION_ID": started["hapi_session_id"]}), \
             mock.patch("bridge.owner._runner_marker", return_value="123:1"):
            claimed = owner.claim(self.path, {"hapi_session_id": started["hapi_session_id"]})
            self.assertEqual(claimed["status"], "claimed")
            with mock.patch.dict("os.environ", {"COCODB_OWNER_CREDENTIAL": claimed["credential"],
                                                "COCODB_OWNER_PROBE_COMMAND": ""}):
                with self.assertRaisesRegex(ValueError, "environment_probe_failed"):
                    owner.bind_native(self.path, {"task_ref": TASK, "hapi_session_id": started["hapi_session_id"],
                                                  "native_session_id": "native-1", "owner_epoch": started["owner_epoch"]})
            with mock.patch.dict("os.environ", {"COCODB_OWNER_TASK_REF": TASK,
                                                "COCODB_OWNER_CREDENTIAL": claimed["credential"]}), \
                 mock.patch("bridge.owner.probe_environment", return_value=True):
                self.assertIsNone(owner_hook.decide({"hook_event_name": "SessionStart",
                                                     "session_id": "native-1"}))
                decision = owner_hook.decide({"hook_event_name": "UserPromptSubmit",
                                              "session_id": "native-1", "prompt": "HAPI 原文"})
                self.assertEqual(decision["decision"], "block")
                self.assertIn("held input ID hapi:", decision["reason"])
                inspected = owner.inspect(self.path, {"task_ref": TASK})
                self.assertEqual(inspected["deliveries"][-1]["source"], "hapi")
                self.assertEqual(inspected["deliveries"][-1]["state"], "held")
                github = owner.ingest(self.path, TASK, "github", "comment-99",
                                      "GitHub 跟进", self.client)
                self.assertEqual(github["status"], "queued")
                inspected = owner.inspect(self.path, {"task_ref": TASK})
                self.assertEqual([item["source"] for item in inspected["deliveries"]][-2:],
                                 ["hapi", "github"])
                self.assertEqual(inspected["owner"]["current_hapi_session_id"],
                                 started["hapi_session_id"])
                with self.assertRaisesRegex(ValueError, "credential_invalid"):
                    owner.require_owner(self.path, TASK, "dispatch", credential="wrong")

    def test_old_caller_cannot_dispatch_new_worker_or_publish_result(self):
        first = self.start()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id='native-1'")
        caller = self.caller(first)
        values = {"operation_id": "worker-1", "slot_id": "worker-slot", "task_ref": TASK,
                  "work_item_id": "issue:99", "machine_id": "machine-1", "local_id": "worker-local",
                  "request_fingerprint": "fp"}
        with self.assertRaisesRegex(ValueError, "owner_credential_invalid"):
            journal.start_operation(self.path, values, caller={k: v for k, v in caller.items()
                if k != "credential"})
        op, created = journal.start_operation(self.path, values, caller=caller)
        self.assertTrue(created)
        journal.update_operation(self.path, op["operation_id"], "running")
        owner.stop(self.path, {"task_ref": TASK, "ticket_id": "ticket-1",
                               "assignment_id": "assignment-1", "scope": "owner",
                               "reason": "operator_replace"})
        with self.assertRaisesRegex(ValueError, "stale_owner"):
            journal.start_operation(self.path, {**values, "operation_id": "worker-2",
                "slot_id": "worker-slot-2"}, caller=caller)
        prompt = Path(self.temp.name) / "worker-prompt.txt"
        prompt.write_text("do work", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "stale_owner"):
            hapi.dispatch(self.path, TASK, "issue:100", "machine-1", "codex", "gpt-6.1-sol",
                          "yolo", "/work", str(prompt), "p9", "code", self.client,
                          caller=caller, effort="high")
        journal.finish_operation(self.path, "worker-1", outcome="result_received", summary="done")
        self.assertEqual(owner.flush_worker(self.path, "worker-1", self.client)["status"],
                         "stale_evidence")
        self.assertEqual(len(self.client.spawns), 1)

    def _bind_ready_owner(self, started, native):
        claimed = owner.claim(self.path, {"hapi_session_id": started["hapi_session_id"]},
                              runner_marker="123:1")
        with mock.patch.dict("os.environ", {"COCODB_OWNER_CREDENTIAL": claimed["credential"],
                                            "COCODB_OWNER_EPOCH": str(started["owner_epoch"])}), \
             mock.patch("bridge.owner.probe_environment", return_value=True):
            bound = owner.bind_native(self.path, {"task_ref": TASK,
                "hapi_session_id": started["hapi_session_id"], "native_session_id": native,
                "owner_epoch": started["owner_epoch"]})
        self.assertEqual(bound, {"status": "ready", "owner_epoch": started["owner_epoch"]})

    def _replace_owner_across_rollback(self, reserved_epoch, expected_epoch,
                                     before_stop=None, after_stop=None):
        first = self.start()
        self.assertEqual(first["owner_epoch"], 1)
        self._bind_ready_owner(first, "native-1")
        key = (TASK, "owner")
        if before_stop is not None:
            deploy._invalidate_epochs(self.path, {key: 1}, {key: before_stop})
        stopped = owner.stop(self.path, {"task_ref": TASK, "ticket_id": "ticket-1",
            "assignment_id": "assignment-1", "scope": "owner", "reason": "operator_replace"})
        self.assertEqual(stopped["owner_epoch"], reserved_epoch)
        with journal.connect(self.path) as conn:
            slot = conn.execute("SELECT * FROM owner_slots WHERE task_ref=?", (TASK,)).fetchone()
            self.assertEqual((slot["status"], slot["owner_epoch"]), ("replacing", reserved_epoch))
            self.assertEqual(conn.execute("SELECT superseded_by_epoch FROM owner_instances WHERE task_ref=? AND owner_epoch=1",
                                          (TASK,)).fetchone()[0], reserved_epoch)
            mark = journal.current_epoch(conn, TASK, "owner")
        if after_stop is not None:
            deploy._invalidate_epochs(self.path, {key: mark}, {key: after_stop})
        replacement = {"ticket_id": "ticket-next", "assignment_id": "assignment-next",
                       "source_event_id": "gh:next", "input_id": "input-next"}
        self.client.session_id = "owner-session-2"
        if expected_epoch != reserved_epoch:
            # Conflict checks use the slot epoch supplied by stop, even when
            # rollback has forced start to allocate a higher epoch.
            with self.assertRaisesRegex(ValueError, "migration_epoch_conflict"):
                self.start(**replacement, expected_old_epoch=expected_epoch)
            with journal.connect(self.path) as conn:
                self.assertEqual(conn.execute("SELECT owner_epoch,status FROM owner_slots WHERE task_ref=?",
                                              (TASK,)).fetchone()[:], (reserved_epoch, "replacing"))
                self.assertEqual(conn.execute("SELECT superseded_by_epoch FROM owner_instances WHERE task_ref=? AND owner_epoch=1",
                                              (TASK,)).fetchone()[0], reserved_epoch)
            self.assertEqual(len(self.client.spawns), 1)
        second = self.start(**replacement, expected_old_epoch=reserved_epoch)
        self.assertEqual((second["status"], second["owner_epoch"]), ("created", expected_epoch))
        self._bind_ready_owner(second, "native-2")
        with journal.connect(self.path) as conn:
            instances = [tuple(row) for row in conn.execute("""SELECT owner_epoch,hapi_session_id,
                superseded_by_epoch FROM owner_instances WHERE task_ref=? ORDER BY owner_epoch""", (TASK,))]
            slot = conn.execute("SELECT * FROM owner_slots WHERE task_ref=?", (TASK,)).fetchone()
            operation = conn.execute("SELECT owner_epoch,state FROM operations WHERE operation_id=?",
                                     (second["operation_id"],)).fetchone()
            self.assertEqual(journal.current_epoch(conn, TASK, "owner"), expected_epoch)
            self.assertEqual((slot["owner_epoch"], slot["status"], slot["current_native_session_id"]),
                             (expected_epoch, "ready", "native-2"))
            self.assertEqual(tuple(operation), (expected_epoch, "running"))
        self.assertEqual(instances, [(1, "owner-session-1", expected_epoch),
                                     (expected_epoch, "owner-session-2", None)])
        self.assertEqual(len(self.client.spawns), 2)

    def test_owner_replace_after_rollback_uses_journal_high_water_mark(self):
        self._replace_owner_across_rollback(5, 5, before_stop=3)

    def test_owner_start_after_replace_and_rollback_skips_invalidated_epochs(self):
        self._replace_owner_across_rollback(2, 5, after_stop=3)

    def test_owner_start_skips_rollback_epoch_equal_to_reserved_epoch(self):
        self._replace_owner_across_rollback(2, 3, after_stop=1)

    def test_owner_replace_without_rollback_increments_once(self):
        self._replace_owner_across_rollback(2, 2)

    def test_single_parent_migration_keeps_old_instance_and_assignments(self):
        first = owner.start(self.path, start_input(migration_id="migration-42",
            expected_old_epoch=0, legacy_assignments=[{"ticket_id": "legacy-ticket",
                "assignment_id": "legacy-assignment"}]), self.client, resolution)
        self.assertEqual(first["owner_epoch"], 1)
        with journal.connect(self.path) as conn:
            state = conn.execute("SELECT state FROM owner_assignments WHERE assignment_id='legacy-assignment'").fetchone()[0]
            self.assertEqual(state, "waiting")
        stopped = owner.stop(self.path, {"task_ref": TASK, "ticket_id": "ticket-1",
                    "assignment_id": "assignment-1", "scope": "owner",
                    "reason": "operator_replace"})
        self.assertIn(stopped["status"], ("unknown", "stopped", "already_gone", "still_alive"))
        self.client.session_id = "owner-session-2"
        second = owner.start(self.path, start_input(ticket_id="ticket-next",
            assignment_id="assignment-next", source_event_id="gh:next",
            input_id="input-next", migration_id="migration-43", expected_old_epoch=2),
            self.client, resolution)
        self.assertEqual(second["owner_epoch"], 2)
        with journal.connect(self.path) as conn:
            instances = [tuple(row) for row in conn.execute("""SELECT owner_epoch,hapi_session_id,
                superseded_by_epoch FROM owner_instances WHERE task_ref=? ORDER BY owner_epoch""", (TASK,))]
        self.assertEqual(instances, [(1, "owner-session-1", 2), (2, "owner-session-2", None)])

    def test_worker_result_routes_to_only_its_parent_owner_and_is_acked_on_invoked(self):
        first = self.start()
        other_client = FakeHapi()
        other_client.session_id = "owner-session-2"
        owner.start(self.path, start_input(task_ref="other/repo#3", ticket_id="ticket-2",
                    assignment_id="assignment-2", source_event_id="gh:other",
                    input_id="input-other"), other_client, resolution)
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id='native-1' WHERE task_ref=?", (TASK,))
            conn.execute("UPDATE owner_slots SET status='ready',current_native_session_id='native-2' WHERE task_ref=?", ("other/repo#3",))
        caller = self.caller(first)
        values = {"operation_id": "worker-1", "slot_id": "worker-slot", "task_ref": TASK,
                  "work_item_id": "issue:99", "machine_id": "machine-1", "local_id": "worker-local",
                  "request_fingerprint": "fp"}
        journal.start_operation(self.path, values, caller=caller)
        journal.update_operation(self.path, "worker-1", "running")
        journal.finish_operation(self.path, "worker-1", outcome="result_received",
                                 summary="测试通过", evidence_refs=["results/42/report.md"])
        # A crash between finish_operation and the first send is recovered by inspect.
        owner.inspect(self.path, {"task_ref": TASK}, client=self.client)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT state FROM worker_outbox WHERE operation_id='worker-1'").fetchone()[0],
                             "queued")
        self.assertEqual(self.client.messages[-1][0], "/api/sessions/owner-session-1/messages")
        self.assertEqual(json.loads(self.client.messages[-1][1]["text"])["evidence_refs"],
                         ["results/42/report.md"])
        self.assertEqual(len(other_client.messages), 1)  # bootstrap only
        invoked = owner.flush_worker(self.path, "worker-1", self.client)
        self.assertEqual(invoked["status"], "invoked")
        self.assertEqual(len(self.client.messages), 2)
        key = Path(self.temp.name) / "hmac.key"
        key.write_bytes(b"k" * 32)
        signed = []
        with mock.patch.dict("os.environ", {"HAPI_SESSION_ID": first["hapi_session_id"],
                                            "COCODB_HMAC_KEY_FILE": str(key)}):
            with mock.patch.dict("os.environ", {"COCODB_OWNER_CREDENTIAL": caller["credential"]}):
                result = message.send(self.path, "HTMLMediaElement/cocoDB", 42, "owner", "brief",
                    "阶段成果：results/42/report.md", sender=lambda repo, issue, body:
                    signed.append(body) or "99")
        self.assertEqual(result["status"], "sent")
        with mock.patch.dict("os.environ", {"COCODB_HMAC_KEY_FILE": str(key)}):
            self.assertTrue(message.verify(signed[0])["valid"])
        self.assertIn("results/42/report.md", signed[0])


if __name__ == "__main__":
    unittest.main()
