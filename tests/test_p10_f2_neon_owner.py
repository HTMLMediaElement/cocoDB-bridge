"""P10-f2 vertical contracts: the same flows through core and real daemon sockets."""

from contextlib import ExitStack, closing
import errno
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import runpy
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from bridge import bridge_daemon, daemon_client, gate, hapi, journal, message, owner, owner_hook, sandbox
from bridge.owner_routing import select_owner_mode
from test_owner_e3 import brief_request

ROOT = Path(__file__).resolve().parents[1]
TASK = "org/repo#42"
NEON = "gemini-4-neon-high"


class FakeHapi:
    base = "http://fake.hapi"
    jwt = "fixture-jwt"

    def __init__(self):
        self.sessions = {}
        self.spawns = []

    def post_with_raw(self, path, body, **_kwargs):
        value = self.post(path, body)
        return value, json.dumps(value)

    def post(self, path, body, **_kwargs):
        if path == "/api/auth":
            return {"token": self.jwt}
        if path.endswith("/spawn"):
            session = "session-" + str(len(self.spawns) + 1)
            self.spawns.append(dict(body))
            flavor = body["agent"]
            native = "native-" + session
            self.sessions[session] = {"metadata": {"flavor": flavor, "agyProtocol": "acp",
                "agySessionId": native, "claudeSessionId": native, "startedBy": "runner",
                "machineId": "machine-1", "hostPid": 123, "hostStartMarker": session},
                "messages": [], "thinking": False, "active": True}
            return {"type": "success", "sessionId": session}
        if path.endswith("/queued-state"):
            return {"invokedLocalMessages": [{"localId": value} for value in body["localIds"]]}
        if path.endswith("/messages"):
            session = self.sessions[path.split("/")[3]]
            if not any(value.get("localId") == body["localId"] for value in session["messages"]):
                session["messages"].append({"id": body["localId"], "seq": len(session["messages"]) + 1,
                    "localId": body["localId"], "role": "user", "content": {"role": "user", "content": {"type": "text", "text": body["text"]}}})
            return {"ok": True}
        return {"ok": True}

    def get(self, path):
        if path == "/api/sessions":
            return {"sessions": [dict(value, id=key) for key, value in self.sessions.items()]}
        if path == "/api/machines":
            return {"machines": [{"id": "machine-1", "active": True}]}
        session = self.sessions[path.split("/")[3]]
        return {"messages": session["messages"]} if path.endswith("/messages") else {"session": session}

    def register(self, *_args, **_kwargs):
        return {"session": {"id": "reference", "active": False}, "id": "reference"}

    def put(self, *_args, **_kwargs):
        return {"ok": True}

    def patch(self, *_args, **_kwargs):
        return {"ok": True}

    def safe(self, value):
        return value if isinstance(value, str) else json.dumps(value)


class FakeHTTP(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_GET(self):
        self.reply(self.server.fake.get(self.path))

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        self.reply(self.server.fake.post(self.path, body))

    def do_PATCH(self):
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.reply({"ok": True})

    def reply(self, value):
        raw = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


# Real fake-wrapper executables call this entry, keeping credentials off stdout.
FAKE_WRAPPER = '''import json, os, pathlib, sys
sys.path.insert(0, os.environ["TEST_REPO"])
from bridge import daemon_client
session, native, marker, output, runtime = sys.argv[1:]
claim = daemon_client.result(daemon_client.send(os.environ["TEST_RUNNER_SOCKET"], "wrapper.claim_owner",
    {"hapi_session_id": session, "runner_marker": marker, "cwd": os.getcwd()}))
auth = {key: claim[key] for key in ("task_ref", "owner_epoch", "credential")}
auth["hapi_session_id"] = session
payload = {"hookEventName": "SessionStart", "conversationId": native, "cwd": os.getcwd()} if runtime == "agy" else {"hook_event_name": "SessionStart", "session_id": native}
reply = daemon_client.send(os.environ["TEST_OWNER_SOCKET"], "hook.session_start", {"payload": payload}, auth=auth)
if reply["status"] != "ok": sys.exit(2)
path = pathlib.Path(output)
path.write_text(json.dumps(auth))
path.chmod(0o600)
'''


class NeonFlows:
    real_sockets = False
    probe_command = '["/bin/true"]'

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "journal.sqlite"
        self.work = self.root / "work"
        self.work.mkdir()
        self.fake = FakeHapi()
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith(("COCODB_", "HAPI_"))}
        self.env.update(COCODB_JOURNAL=str(self.path), COCODB_OWNER_PROBE_COMMAND=self.probe_command,
            HAPI_PUBLIC_URL=self.fake.base, HAPI_ACCESS_TOKEN="fixture-access", COCODB_BROKER_MACHINE_ID="machine-1",
            COCODB_JOURNAL_REGISTRY=str(self.root / "registry.json"), PYTHONDONTWRITEBYTECODE="1",
            COCODB_SYNC_ON_FINISH="0", TMPDIR=str(self.root), HOME=str(self.root))
        resolver = self.root / "resolver.mjs"
        resolver.write_text('''const target=process.argv[process.argv.indexOf('--target')+1];
const neon=target==='neon', code=target==='sol';
const model=neon?'gemini-4-neon-high':code?'gpt-6.1-sol':'opus';
console.log(JSON.stringify({schema_version:'model-resolution/v1',runtime:neon?'agy':code?'codex':'claude',
requested_tier:neon?'neon':code?'sol':'opus',resolved_id:model,execution_target:model,effort:'high'}));
''')
        self.env["COCODB_MODEL_RESOLVER"] = str(resolver)
        key = self.root / "hmac.key"
        key.write_bytes(b"k" * 32)
        self.env["COCODB_HMAC_KEY_FILE"] = str(key)
        gh = self.root / "fake-gh"
        gh.write_text("#!" + sys.executable + "\nimport json,sys\n" +
            f"log={str(self.root / 'gh-log')!r}\n" +
            "if '--method' in sys.argv:\n payload=json.load(sys.stdin); open(log,'a').write(json.dumps(payload)+'\\n'); print(json.dumps({'id':1}))\n" +
            "elif '--paginate' in sys.argv: print('[[]]')\n"
            "elif sys.argv[-1].startswith('repos/') and '/issues/' in sys.argv[-1]: print('{\"state\":\"open\"}')\n"
            "else: print('{}')\n")
        gh.chmod(0o755)
        self.env["COCODB_GH"] = str(gh)
        self.stack.enter_context(mock.patch.dict(os.environ, self.env, clear=True))
        with journal.connect(self.path, write=True):
            pass
        if self.real_sockets:
            self.start_real_daemon()
        else:
            self.stack.enter_context(mock.patch("bridge.hapi.Client", return_value=self.fake))
            self.stack.enter_context(mock.patch.object(bridge_daemon, "_hook", side_effect=self.core_hook))

    def core_hook(self, path, payload, auth=None):
        with mock.patch.dict(os.environ, bridge_daemon._env(path, auth), clear=True):
            return owner_hook.decide(payload) if auth else gate.decide(payload)

    def start_real_daemon(self):
        # Restricted executors skip only transport tests, never the core flows.
        with socket.socket(socket.AF_UNIX) as probe:
            try:
                probe.bind(str(self.root / "probe.sock"))
            except OSError as exc:
                if exc.errno in (errno.EPERM, errno.EACCES):
                    self.skipTest("sandbox forbids AF_UNIX bind; rerun on host")
                raise
        server = ThreadingHTTPServer(("127.0.0.1", 0), FakeHTTP)
        server.fake = self.fake
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.env["HAPI_PUBLIC_URL"] = "http://127.0.0.1:" + str(server.server_port)
        self.env["COCODB_BROKER_HAPI_URL"] = self.env["HAPI_PUBLIC_URL"]
        self.stack.enter_context(mock.patch.dict(os.environ, self.env, clear=True))
        self.owner_sock = str(self.root / "owner.sock")
        self.runner_sock = str(self.root / "runner.sock")
        process = subprocess.Popen([sys.executable, str(ROOT / "bin/cocodb-bridge-daemon"),
            "--owner-socket", self.owner_sock, "--runner-socket", self.runner_sock], env=self.env,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        def stop():
            process.terminate()
            process.communicate(timeout=15)
        self.addCleanup(stop)
        for _ in range(100):
            if Path(self.runner_sock).exists():
                break
            if process.poll() is not None:
                self.fail("daemon failed to start")
            time.sleep(0.02)
        else:
            self.fail("daemon startup timed out")

    def request(self, action, params, auth=None, plane="owner"):
        if self.real_sockets:
            return daemon_client.send(self.owner_sock if plane == "owner" else self.runner_sock,
                                      action, params, auth=auth)
        return bridge_daemon.handle_request(json.dumps({"schema_version": daemon_client.SCHEMA,
            "action": action, "params": params, **({"auth": auth} if auth else {})}).encode(),
            plane, path=self.path, client_factory=lambda: self.fake)

    def start_owner(self, mode):
        data = {"task_ref": TASK, "ticket_id": "ticket", "assignment_id": "assignment", "source_event_id": "event",
            "machine_id": "machine-1", "directory": str(self.work), "contract_revision": "p9-e1",
            "input_id": "input", "text": "bounded task", "owner_mode": mode}
        if self.real_sockets:
            request = self.root / "start.json"
            request.write_text(json.dumps(data))
            result = subprocess.run([sys.executable, str(ROOT / "bin/cocodb-bridge"), "owner", "start", "--json-file", str(request)],
                                    env=self.env, capture_output=True, text=True, timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)
        return owner.start(self.path, data, client=self.fake)

    def bind(self, started):
        session = started["hapi_session_id"]
        native = "native-" + session
        runtime = self.fake.sessions[session]["metadata"]["flavor"]
        if self.real_sockets:
            wrapper = self.root / ("fake-" + runtime + "-wrapper")
            wrapper.write_text("#!" + sys.executable + "\n" + FAKE_WRAPPER)
            wrapper.chmod(0o755)
            target = self.root / (session + ".auth")
            env = dict(self.env, TEST_REPO=str(ROOT), TEST_RUNNER_SOCKET=self.runner_sock, TEST_OWNER_SOCKET=self.owner_sock)
            result = subprocess.run([str(wrapper), session, native, "123:" + session, str(target), runtime],
                                    env=env, cwd=self.work, capture_output=True, text=True, timeout=15)
            self.assertEqual(result.returncode, 0, "fake wrapper handshake failed")
            return json.loads(target.read_text())
        claim = daemon_client.result(self.request("wrapper.claim_owner", {"hapi_session_id": session,
            "runner_marker": "123:" + session, "cwd": str(self.work)}, plane="runner"))
        auth = {key: claim[key] for key in ("task_ref", "owner_epoch", "credential")}
        auth["hapi_session_id"] = session
        self.assertEqual(claim["slot_role"], started.get("slot_role", "owner"))
        payload = {"hookEventName": "SessionStart", "conversationId": native, "cwd": str(self.work)} if runtime == "agy" else {"hook_event_name": "SessionStart", "session_id": native}
        self.assertEqual(self.request("hook.session_start", {"payload": payload}, auth)["status"], "ok")
        return auth

    def prompt(self, auth, text=None, tool=False):
        session = auth["hapi_session_id"]
        agy = self.fake.sessions[session]["metadata"]["flavor"] == "agy"
        payload = {"hookEventName": "PreToolUse" if tool else "PreInvocation", "conversationId": "native-" + session,
                   "toolName": "run_command"} if agy else {"hook_event_name": "PreToolUse" if tool else "UserPromptSubmit",
                   "session_id": "native-" + session, "tool_name": "Bash"}
        if text is not None:
            payload["prompt"] = text
        return self.request("hook.pre_tool_use" if tool else "hook.user_prompt_submit", {"payload": payload}, auth)

    def dispatch(self, auth, item):
        reply = self.request("worker.dispatch", {"work_item": item, "machine": "machine-1", "dir": str(self.work),
            "prompt": "bounded coding task", "contract_revision": "p9-e1", "role": "code", "tier": "sol"}, auth)
        self.assertEqual(reply["status"], "ok", reply)
        self.assertEqual(reply["result"]["state"], "running")
        return reply["result"]

    def test_single_neon_vertical_with_early_upgrade(self):
        mode = select_owner_mode(complexity="simple")
        self.assertEqual(mode, "single_neon")
        started = self.start_owner(mode)
        self.assertEqual(self.fake.spawns[0]["permissionMode"], "always-proceed")
        self.assertEqual(self.fake.spawns[0]["model"], NEON)
        auth = self.bind(started)
        # Bootstrap never permits business execution; business only follows bind.
        boot = self.prompt(auth)["result"]
        self.assertEqual(boot["terminationBehavior"], "terminate")
        self.assertIsInstance(boot["injectSteps"][0]["errorMessage"], dict)
        self.assertIn("userMessage", boot["injectSteps"][0]["errorMessage"])
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, TASK)["current_native_session_id"], "native-" + auth["hapi_session_id"])
        owner.resume(self.path, TASK, self.fake)
        self.assertIsNone(self.prompt(auth)["result"])
        self.assertIsNone(self.prompt(auth, tool=True)["result"])
        self.dispatch(auth, "issue:51")
        signed = self.request("task.message", {"repo": "org/repo", "issue": 42, "kind": "final", "body": "bounded result"}, auth)
        self.assertEqual(signed["result"]["exit_code"], 0, signed)
        log = [json.loads(line) for line in (self.root / "gh-log").read_text().splitlines()]
        self.assertTrue(message.verify(log[0]["body"])["valid"])
        upgraded = daemon_client.result(self.request("owner.escalate", {"request_id": "review-1", "summary": "needs architectural review"}, auth))
        self.assertTrue(upgraded["upgraded"])
        self.assertIn("escalate", upgraded["receipt_text"])
        self.assertEqual(upgraded["owner_mode"], "dual_opus_neon")
        # The old Neon credential immediately loses signing authority.
        self.assertEqual(self.request("task.message", {"repo": "org/repo", "issue": 42, "kind": "brief", "body": "no"}, auth)["error_code"], "secondary_owner_forbidden")
        primary_auth = self.bind(upgraded["primary"])
        self.assertEqual(self.request("task.message", {"repo": "org/repo", "issue": 42, "kind": "brief", "body": "takeover"}, primary_auth)["result"]["exit_code"], 0)
        log = [json.loads(line) for line in (self.root / "gh-log").read_text().splitlines()]
        self.assertIn(upgraded["receipt_text"], log[-1]["body"])

    def test_brief_acp_hook_admits_the_exact_claimed_message_once(self):
        started = self.start_owner('single_neon')
        auth = self.bind(started)
        owner.resume(self.path, TASK, self.fake)
        request = brief_request(TASK, 'ticket', 'assignment', started['owner_epoch'])
        receipt, = owner.deliver(self.path, request, self.fake)['receipts']
        self.assertEqual((receipt['state'], receipt['invoked_at']), ('queued', None))
        # PreInvocation has no prompt field. The actual hook retrieves the
        # current local ID and exact body through the HAPI message seam.
        owner.sweep_ready_inputs(self.path, self.fake)
        self.assertIsNone(owner.deliver(self.path, request, self.fake)['receipts'][0]['invoked_at'])
        self.assertIsNone(self.prompt(auth)['result'])
        denied = self.prompt(auth)['result']
        self.assertEqual(denied['terminationBehavior'], 'terminate')
        self.assertIn('already invoked', denied['injectSteps'][0]['errorMessage']['userMessage'])
        invoked, = owner.deliver(self.path, request, self.fake)['receipts']
        self.assertEqual((invoked['local_id'], invoked['state']), (receipt['local_id'], 'invoked'))
        self.assertIsNotNone(invoked['invoked_at'])
        self.assertEqual(sum(row['localId'] == receipt['local_id'] for row in self.fake.sessions[auth['hapi_session_id']]['messages']), 1)

    def test_dual_owners_vertical_with_core_fences(self):
        started = self.start_owner(select_owner_mode(complexity="complex"))
        primary = self.bind(started)
        secondary = self.bind(started["secondary_owner"])
        owner.resume(self.path, TASK, self.fake)
        operation = self.dispatch(secondary, "issue:52")
        self.assertEqual(self.request("worker.inspect", {"operation_id": operation["operation_id"]}, secondary)["status"], "ok")
        self.assertEqual(self.request("worker.reconcile", {"operation_id": operation["operation_id"]}, secondary)["status"], "ok")
        progress = {"report_id": "progress-1", "ticket_id": "ticket", "assignment_id": "assignment:secondary", "state": "progress", "summary": "workers running"}
        self.assertEqual(self.request("owner.report", progress, secondary)["status"], "ok")
        self.assertEqual(self.request("owner.report", dict(progress, state="ready"), secondary)["error_code"], "secondary_owner_forbidden")
        self.assertEqual(self.request("owner.escalate", {"request_id": "review-2", "summary": "review diff"}, secondary)["result"]["status"], "escalated")
        forbidden = [("task.message", {"repo": "org/repo", "issue": 42, "kind": kind, "body": "no"}) for kind in ("brief", "final")]
        forbidden += [("task.publish_md", {"task": TASK, "work_item": "x", "markdown": "no", "message": "no", "push": True}),
            ("task.session_link", {}), ("task.review", {"command": "finish", "repo": "org/repo", "pr": 4}), ("task.pr_merge", {})]
        for action, params in forbidden:
            self.assertEqual(self.request(action, params, secondary)["error_code"], "secondary_owner_forbidden", action)
        self.assertEqual(self.request("task.work_item", {"command": "list", "task": TASK}, secondary)["result"]["exit_code"], 0)
        self.assertFalse(self.request("task.labels", {"mode": "dry-run"}, secondary)["result"]["applied"])
        for n, name in enumerate(("hold", "park"), 1):
            journal.set_hold(self.path, TASK, "owner", True, n * 2, name)
            for auth in (primary, secondary):
                denied = self.prompt(auth, text="held input")["result"]
                self.assertIsNotNone(denied)
                self.assertIsNotNone(self.prompt(auth, tool=True)["result"])
            journal.set_hold(self.path, TASK, "owner", False, n * 2 + 1, "continue-" + name)
            with journal.connect(self.path) as conn:
                pending = [dict(row) for row in conn.execute("SELECT local_id,slot_role FROM owner_inputs WHERE task_ref=? AND state='held' AND invoked_at IS NULL", (TASK,))]
            before = self.fake.sessions[secondary["hapi_session_id"]]["messages"][:]
            owner.resume(self.path, TASK, self.fake)
            self.assertEqual(len({m["localId"] for m in self.fake.sessions[secondary["hapi_session_id"]]["messages"]}), len(self.fake.sessions[secondary["hapi_session_id"]]["messages"]))
            self.assertGreaterEqual(len(self.fake.sessions[secondary["hapi_session_id"]]["messages"]), len(before))
            for row in pending:
                target = secondary if row["slot_role"] == "secondary_owner" else primary
                self.assertEqual(sum(m.get("localId") == row["local_id"] for m in self.fake.sessions[target["hapi_session_id"]]["messages"]), 1)
        session = secondary["hapi_session_id"]
        self.fake.sessions[session]["messages"].append({"id": "usage-1", "seq": 100, "content": {"content": {"type": "event", "data": {"type": "round-summary", "summary": {"model": NEON, "agy_usage": {"input_tokens": 10, "output_tokens": 4, "thinking_tokens": 2, "cache_read_tokens": 1, "total_tokens": 17}}}}}})
        owner.inspect(self.path, {"task_ref": TASK}, self.fake)
        owner.inspect(self.path, {"task_ref": TASK}, self.fake)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*),total_tokens FROM agy_usage_ledger").fetchone()[:], (1, 17))
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM claude_usage_ledger").fetchone()[0], 0)
        for model in ("claude-opus-5-5", "gpt-6.1-sol"):
            with self.assertRaisesRegex(ValueError, "agy_model_forbidden"):
                hapi.spawn_body(str(self.work), "agy", model, "always-proceed")
        owner.stop(self.path, {"task_ref": TASK, "ticket_id": "ticket", "assignment_id": "assignment", "scope": "owner", "reason": "operator_replace"})
        self.assertEqual(self.prompt(secondary, tool=True)["error_code"], "stale_owner")
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, TASK)["owner_epoch"], 2)
            self.assertTrue(journal.is_stale(conn, conn.execute("SELECT * FROM bindings WHERE session_id=?", ("native-" + session,)).fetchone()))


class NeonCoreTests(NeonFlows, unittest.TestCase):
    def test_both_owner_startup_liveness_uses_current_matching_activity(self):
        self.start_owner('dual_opus_neon')
        now = time.time()
        old = now - owner.ADMISSION_LEASE_SECONDS - 10
        with journal.transaction(self.path) as conn:
            for table in ('owner_slots', 'secondary_owner_slots'):
                conn.execute(f'UPDATE {table} SET updated_at=?', (old,))
            conn.execute('UPDATE owner_instances SET started_at=?', (old,))
            conn.execute("UPDATE operations SET updated_at=? WHERE kind='owner'", (old,))
        get = self.fake.get
        def detail(endpoint):
            result = get(endpoint)
            if 'session' in result:
                result = {'session': dict(result['session'], id=endpoint.rsplit('/', 1)[-1], backgroundTaskCount=0)}
            return result
        for session in self.fake.sessions.values():
            session['thinking'] = True
        with mock.patch.object(self.fake, 'get', side_effect=detail):
            with mock.patch.object(owner.time, 'time', return_value=now):
                bridge_daemon._sweep_worker_results(self.path, self.fake)
                owner.sweep_liveness(self.path)
            self.assertEqual(self.liveness_events(), [])
            for session in self.fake.sessions.values():
                session['thinking'] = False
            with mock.patch.object(owner.time, 'time', return_value=now + owner.ADMISSION_LEASE_SECONDS + 1):
                bridge_daemon._sweep_worker_results(self.path, self.fake)
                owner.sweep_liveness(self.path)
        self.assertEqual([e['payload']['reason'] for e in self.liveness_events()], ['provisioning_native_unbound']*2)

    def test_normal_both_owner_launches_bind_before_lost_bootstrap_ack(self):
        post = self.fake.post
        bound = []
        def delayed_ack(endpoint, body, **kwargs):
            result = post(endpoint, body, **kwargs)
            if body.get('localId', '').startswith('cocodb-owner-bootstrap-'):
                ident = body['localId'].removeprefix('cocodb-owner-bootstrap-')
                launch = journal.operation(self.path, ident)
                self.assertEqual(launch['state'], 'delivering')
                self.bind({'hapi_session_id': launch['hapi_session_id'], 'slot_role': launch['work_item_id']})
                bound.append(ident)
                raise hapi.HapiError('fixture ACK lost', unknown=True)
            return result
        with mock.patch.object(self.fake, 'post', side_effect=delayed_ack):
            started = self.start_owner('dual_opus_neon')
        self.assertEqual(len(bound), 2)
        self.assertEqual(len(self.fake.spawns), 2)
        with journal.connect(self.path) as conn:
            for role in ('owner', 'secondary_owner'):
                slot = owner._slot(conn, TASK, role)
                self.assertEqual(slot['status'], 'ready')
                op = journal.operation(self.path, slot['current_operation_id'])
                self.assertEqual((op['state'], op['kind'], op['native_session_id']), ('running', 'owner', slot['current_native_session_id']))
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM worker_outbox').fetchone()[0], 0)
        self.assertEqual(started['status'], 'created')

    def unbound(self, mode):
        started = self.start_owner(mode)
        session = started['hapi_session_id']
        claim = daemon_client.result(self.request('wrapper.claim_owner', {
            'hapi_session_id': session, 'runner_marker': '123:' + session,
            'cwd': str(self.work)}, plane='runner'))
        return started, dict(task_ref=TASK, owner_epoch=claim['owner_epoch'],
                             hapi_session_id=session, credential=claim['credential'])

    def assert_unbound(self, auth):
        with journal.connect(self.path) as conn:
            slot = owner._slot(conn, TASK)
            self.assertEqual((slot['status'], slot['current_native_session_id']), ('provisioning', None))
            instance = conn.execute('SELECT native_session_id,environment_probe_passed FROM owner_instances '
                                    'WHERE hapi_session_id=?', (auth['hapi_session_id'],)).fetchone()
            self.assertEqual(tuple(instance), (None, 0))
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM owner_inputs WHERE invoked_at IS NOT NULL').fetchone()[0], 0)

    def liveness_tick(self, count=1):
        def business():
            with closing(journal.connect(self.path)) as conn:
                return tuple(line for line in conn.iterdump() if not line.startswith(
                    ('INSERT INTO "owner_events"', 'INSERT INTO "messages_out"')))

        before = business()
        # Isolate the new observer from PR85's existing maintenance actions.
        client = mock.Mock()
        with ExitStack() as stack:
            for name in ('drain_quota_queue', 'sweep_ready_inputs', 'sweep_worker_outbox'):
                stack.enter_context(mock.patch.object(owner, name))
            stack.enter_context(mock.patch.object(bridge_daemon, '_sweep_worker_results'))
            stack.enter_context(mock.patch('bridge.context_handoff.sweep'))
            factory = stack.enter_context(mock.patch.object(hapi, 'Client'))
            for _ in range(count):
                bridge_daemon._owner_maintenance_tick(self.path, client)
            factory.assert_not_called()
        self.assertEqual(client.mock_calls, [])
        self.assertEqual(business(), before)

    def liveness_events(self, kind='owner_liveness_alert'):
        with closing(journal.connect(self.path)) as conn:
            return [dict(row, payload=json.loads(row['payload_json'])) for row in conn.execute(
                'SELECT * FROM owner_events WHERE kind=? ORDER BY seq', (kind,))]

    def liveness_comments(self):
        log = self.root / 'gh-log'
        bodies = [json.loads(line).get('body', '') for line in log.read_text().splitlines()] if log.exists() else []
        return [body for body in bodies if body.startswith('cocoDB-bot: needs-human')]

    def age_provisioning(self):
        then = time.time() - owner.ADMISSION_LEASE_SECONDS - 10
        with journal.transaction(self.path) as conn:
            conn.execute('UPDATE owner_slots SET updated_at=?', (then,))
            conn.execute('UPDATE owner_instances SET started_at=?', (then,))
            conn.execute('UPDATE operations SET updated_at=? WHERE kind=\'owner\'', (then,))

    def assert_liveness(self, reason, expected_count=1, epoch=1):
        events, comments = self.liveness_events(), self.liveness_comments()
        self.assertEqual((len(events), len(comments)), (expected_count, expected_count))
        event = events[-1]
        self.assertEqual((event['task_ref'], event['owner_epoch'], event['payload']['reason'], event['payload']['status']),
                         (TASK, epoch, reason, 'needs-human'))
        self.assertGreater(event['created_at'], 0)
        self.assertTrue(message.verify(comments[-1])['valid'])
        self.assertEqual(message.verify(comments[-1])['op'], event['event_id'])
        self.assertIn(reason, comments[-1])
        return event['payload']['unknown_external']

    def test_liveness_maintenance_failures_are_independent(self):
        with mock.patch.multiple(owner, drain_quota_queue=mock.DEFAULT, sweep_ready_inputs=mock.DEFAULT,
                                 sweep_worker_outbox=mock.DEFAULT, sweep_liveness=mock.DEFAULT) as actions, \
                mock.patch.object(bridge_daemon, '_sweep_worker_results') as results, \
                mock.patch('bridge.context_handoff.sweep'), \
                mock.patch.object(bridge_daemon.owner_broker, '_client',
                                  side_effect=[ValueError('fixture'), self.fake] + [ValueError('fixture')]*5) as factory:
            actions['sweep_ready_inputs'].side_effect = sqlite3.OperationalError('fixture')
            for _ in range(2): bridge_daemon._owner_maintenance_tick(self.path)
            self.assertEqual(factory.call_count, 7)
            for action in (actions['drain_quota_queue'], actions['sweep_ready_inputs'], actions['sweep_worker_outbox'], results):
                action.assert_called_once_with(self.path, self.fake)
            self.assertEqual(actions['sweep_liveness'].call_args_list, [mock.call(self.path)]*2)

    def test_liveness_old_provisioning_once_even_after_other_comment(self):
        started, auth = self.unbound('single_opus')
        self.assertEqual(journal.operation(self.path, started['operation_id'])['state'], 'delivering')
        self.liveness_tick()
        self.assertEqual(self.liveness_events(), [])
        self.age_provisioning()
        self.liveness_tick(2)
        self.assertEqual(self.assert_liveness('provisioning_native_unbound'),
                         dict.fromkeys(('delivery', 'job', 'pr', 'hapi_session'), 'unknown'))
        message.send(self.path, 'org/repo', 42, 'control', 'brief', 'other fixture notice', 'fixture-other')
        self.liveness_tick(2)  # New connections; the alert is no longer the last message.
        self.assert_liveness('provisioning_native_unbound')
        self.assert_unbound(auth)
        self.assertNotIn(auth['credential'], self.liveness_comments()[0])
        self.assertNotIn(auth['hapi_session_id'], self.liveness_comments()[0])
        text = self.fake.sessions[auth['hapi_session_id']]['messages'][0]['content']['content']['text']
        with mock.patch.dict(os.environ, COCODB_OWNER_PROBE_COMMAND='["/bin/false"]'):
            self.assertIn('owner_environment_probe_failed', self.prompt(auth, text=text)['result']['reason'])
        self.liveness_tick(2)
        self.assert_liveness('bootstrap_hook_rejected', 2)

    def test_liveness_external_attested_states(self):
        _, auth = self.unbound('single_opus')
        self.age_provisioning()
        now = time.time()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_inputs SET state='queued'")
            conn.execute('''INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,state,
                request_fingerprint,machine_id,created_at,updated_at,outcome,finished_at,kind,caller_owner_epoch)
                VALUES ('worker-fixture','worker-fixture',?,'worker',1,'completed','fp','machine',?,?,'result_received',?,'worker',1)''',
                (TASK, now, now, now))
            conn.execute('''INSERT INTO reviews(repo,pr,task_ref,state,round,blocked,created_at,updated_at,merged_sha)
                VALUES ('org/repo',43,?,'merged',1,0,?,?,?)''', (TASK, now, now, 'a'*40))
            conn.execute('INSERT INTO claude_session_activity VALUES (?,1,?)', (auth['hapi_session_id'], now))
        self.liveness_tick()
        evidence = self.assert_liveness('provisioning_native_unbound')
        self.assertEqual(evidence, dict(delivery='queued', job='operation:completed', pr='merged', hapi_session=f'active@{now:.0f}'))
        for key, value in evidence.items():
            self.assertIn(f'{key}={value}', self.liveness_comments()[0])

    def test_liveness_ambiguous_bot_post_reuses_signed_receipt(self):
        _, auth = self.unbound('single_opus')
        self.age_provisioning()
        posts = []

        def accepted_but_lost(_repo, _issue, body, **_kwargs):
            posts.append({'id': 123, 'body': body})
            raise OSError('fixture lost response')

        with mock.patch.object(message, 'gh_send', side_effect=accepted_but_lost), \
                mock.patch('bridge.issue_tree.api', side_effect=lambda *_a, **_k: posts):
            def failed_after_send(*args, send=message.send, **kwargs):
                send(*args, **kwargs)
                raise sqlite3.OperationalError('fixture receipt write failed')
            with mock.patch.object(message, 'send', side_effect=failed_after_send):
                self.liveness_tick()
            self.assertEqual(len(self.liveness_events()), 1)
            with closing(journal.connect(self.path)) as conn:
                self.assertIsNone(conn.execute('SELECT comment_id FROM messages_out').fetchone()[0])
            text = self.fake.sessions[auth['hapi_session_id']]['messages'][0]['content']['content']['text']
            self.assertIn('Owner 身份已绑定', self.prompt(auth, text=text)['result']['reason'])
            self.liveness_tick(2)
        self.assertEqual(len(posts), 1)
        self.assertEqual(len(self.liveness_events()), 1)
        with closing(journal.connect(self.path)) as conn:
            self.assertEqual(conn.execute('SELECT comment_id FROM messages_out').fetchone()[0], '123')

    def test_liveness_unconfirmed_external_records_remain_unknown(self):
        _, auth = self.unbound('single_opus')
        self.age_provisioning()
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_inputs SET state='unknown'")
            conn.execute('''INSERT INTO operations(operation_id,slot_id,task_ref,work_item_id,attempt_no,state,
                request_fingerprint,machine_id,created_at,updated_at,kind,caller_owner_epoch)
                VALUES ('unconfirmed','unconfirmed',?,'worker',1,'spawn_unknown','fp','machine',1,1,'worker',1)''', (TASK,))
            conn.execute('''INSERT INTO reviews(repo,pr,task_ref,state,round,blocked,created_at,updated_at)
                VALUES ('org/repo',43,?,'approved',1,0,1,1)''', (TASK,))
            conn.execute('INSERT INTO claude_session_activity VALUES (?,0,1)', (auth['hapi_session_id'],))
        self.liveness_tick()
        events = [row['payload'] for row in self.liveness_events()]
        self.assertEqual(len(events), 2)
        self.assertEqual(len(self.liveness_comments()), 1)
        startup = next(row for row in events if row['reason'] == 'provisioning_native_unbound')
        self.assertEqual(startup['unknown_external'], dict.fromkeys(('delivery', 'job', 'pr', 'hapi_session'), 'unknown'))
        unresolved = next(row for row in events if row.get('operator_only'))
        self.assertEqual(unresolved['worker']['operation_id'], 'unconfirmed')

    def test_liveness_provisioning_excludes_nonpending_or_terminal(self):
        _, auth = self.unbound('single_opus')
        self.age_provisioning()
        for change, restore in (
            ("UPDATE owner_slots SET status='held'", "UPDATE owner_slots SET status='provisioning'"),
            ("INSERT INTO holds VALUES ('org/repo#42','owner',1,1,1,'park')", 'DELETE FROM holds'),
            ("INSERT OR REPLACE INTO task_lifecycle(task_ref,terminal_state) VALUES ('org/repo#42','closed')",
             'DELETE FROM task_lifecycle'),
            ("UPDATE owner_assignments SET state='ended'", "UPDATE owner_assignments SET state='authorized'"),
            ("UPDATE owner_inputs SET state='turn_ended'", "UPDATE owner_inputs SET state='accepted'"),
            ("UPDATE owner_instances SET superseded_by_epoch=2", 'UPDATE owner_instances SET superseded_by_epoch=NULL'),
            ("UPDATE operations SET state='cancelled'", "UPDATE operations SET state='delivering'"),
        ):
            with self.subTest(change=change):
                with journal.transaction(self.path) as conn:
                    conn.execute(change)
                self.liveness_tick()
                self.assertEqual(self.liveness_events(), [])
                with journal.transaction(self.path) as conn:
                    conn.execute(restore)
        self.assert_unbound(auth)

    def test_liveness_authenticated_bootstrap_rejection_and_recovery(self):
        _, auth = self.unbound('single_opus')
        text = self.fake.sessions[auth['hapi_session_id']]['messages'][0]['content']['content']['text']
        self.assertEqual(self.prompt(dict(auth, credential='wrong'), text=text)['status'], 'failed')
        self.assertIn(gate.HOOK_BLOCK_MARKER, self.prompt(auth, text='ordinary input')['result']['reason'])
        self.assertEqual(self.liveness_events('bootstrap_hook_block'), [])
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM circuit_breakers')
        with mock.patch.dict(os.environ, COCODB_OWNER_PROBE_COMMAND='["/bin/false"]'):
            rejected = self.prompt(auth, text=text)['result']['reason']
        self.assertIn('owner_environment_probe_failed', rejected)
        self.assertIn(gate.HOOK_BLOCK_MARKER, rejected)
        self.assertEqual(len(self.liveness_events('bootstrap_hook_block')), 1)
        self.liveness_tick(2)  # Explicit denial is actionable even before the age threshold.
        self.assert_liveness('bootstrap_hook_rejected')
        with journal.transaction(self.path) as conn:
            self.assertLess(self.liveness_events()[0]['payload']['detected_at'], owner._slot(conn, TASK)['updated_at'] + owner.ADMISSION_LEASE_SECONDS)
            conn.execute('DELETE FROM circuit_breakers')
        self.assertIn('Owner 身份已绑定', self.prompt(auth, text=text)['result']['reason'])
        self.liveness_tick()
        self.assert_liveness('bootstrap_hook_rejected')

    def test_liveness_acp_verified_bootstrap_denial(self):
        _, auth = self.unbound('single_neon')
        with mock.patch.dict(os.environ, COCODB_OWNER_PROBE_COMMAND='["/bin/false"]'):
            reply = self.prompt(auth)['result']
        self.assertEqual(reply['terminationBehavior'], 'terminate')
        self.assertEqual(len(self.liveness_events('bootstrap_hook_block')), 1)
        self.liveness_tick(2)
        self.assert_liveness('bootstrap_hook_rejected')

    def test_liveness_naturally_recovered_before_tick_is_not_alerted(self):
        _, auth = self.unbound('single_opus')
        text = self.fake.sessions[auth['hapi_session_id']]['messages'][0]['content']['content']['text']
        with mock.patch.dict(os.environ, COCODB_OWNER_PROBE_COMMAND='["/bin/false"]'):
            self.assertIn('owner_environment_probe_failed', self.prompt(auth, text=text)['result']['reason'])
        self.assertEqual(len(self.liveness_events('bootstrap_hook_block')), 1)
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM circuit_breakers')
        self.assertIn('Owner 身份已绑定', self.prompt(auth, text=text)['result']['reason'])
        self.assertEqual(self.liveness_events('bootstrap_hook_block'), [])
        self.assertEqual([row['payload'] for row in self.liveness_events('bootstrap_hook_recovered')], [{'reason': 'bootstrap_hook_rejected'}])
        self.liveness_tick()
        self.assertEqual(self.liveness_events(), [])
        self.assertEqual(self.liveness_comments(), [])

    def sa_wait_fixture(self, *, wait=None, assignment=None, ticket=None, budget=None, missing_due=False):
        # These are the existing schema-11 KV/ticket rows at sa-pin.json, not a second scheduler.
        state = self.root / 'sa-state'
        state.mkdir(exist_ok=True)
        db = state / 'orchestrator.sqlite'
        os.environ['COCODB_SA_PROD_DIR'] = str(self.root)
        record = dict(taskRef=TASK, assignmentId='assignment', inputId='input', ownerEpoch=None,
                      kind='reconciling', reason='provisioning', since=1000, nextDue=None,
                      alert='error', reconcileAttempts=6)
        record.update(wait or {})
        if missing_due:
            del record['nextDue']
        active = dict(id='assignment', state='pending', execution={'turn': 'unknown'})
        active.update(assignment or {})
        current = dict(id='ticket', assignments=[active], inputs=[{'id': 'input'}], undelivered=['input'])
        current.update(ticket or {})
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute('CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY,value TEXT NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS ticket (id TEXT PRIMARY KEY,value TEXT NOT NULL)')
            conn.executemany('INSERT OR REPLACE INTO kv VALUES (?,?)', [
                ('schema', '11'), ('owner-wait:ticket', json.dumps(record)),
                ('owner-reconcile-budget:assignment', json.dumps(budget if budget is not None else {'day': 1, 'checks': 6, 'launches': 0}))])
            conn.execute('INSERT OR REPLACE INTO ticket VALUES (?,?)', ('ticket', json.dumps(current)))
        return db

    def test_liveness_reconcile_budget_missing_or_null_due(self):
        for missing, since, attempts, launches in ((False, 1000, 6, 0), (True, 2000, 1, 6)):
            with self.subTest(missing=missing):
                if missing:
                    self.unbound('single_opus')
                db = self.sa_wait_fixture(wait={'since': since, 'reconcileAttempts': attempts,
                                               'ownerEpoch': 1 if missing else None}, missing_due=missing,
                                          budget={'day': 1, 'checks': attempts, 'launches': launches})
                before = db.read_bytes()
                self.liveness_tick(2)
                self.assertEqual(db.read_bytes(), before)
                self.assert_liveness('budget_exhausted', 2 if missing else 1, epoch=int(missing))
        self.sa_wait_fixture(wait={'since': 3000, 'ownerEpoch': 1, 'reason': 'no_progress', 'reconcileAttempts': 2},
                             budget={'checks': 2, 'launches': 1})
        self.liveness_tick(2)
        self.assert_liveness('budget_exhausted', 3)

    def test_liveness_budget_excludes_scheduled_held_stale_and_finished_waits(self):
        for changes in (
            {'wait': {'nextDue': 123456}}, {'wait': {'kind': 'held'}}, {'wait': {'alert': 'warn'}},
            {'wait': {'reason': 'no_progress', 'nextDue': 123456}},
            {'wait': {'reconcileAttempts': 5}, 'budget': {'checks': 5, 'launches': 5}},
            {'assignment': {'id': 'replacement'}}, {'assignment': {'state': 'ended'}},
            {'ticket': {'ended': {'outcome': 'completed'}}}, {'ticket': {'undelivered': []}},
            {'ticket': {'inputs': []}}, {'wait': {'ownerEpoch': 2}},
        ):
            with self.subTest(changes=changes):
                self.sa_wait_fixture(**changes)
                self.liveness_tick()
                self.assertEqual(self.liveness_events(), [])
        db = self.sa_wait_fixture()
        with journal.transaction(self.path) as conn:
            conn.execute('INSERT INTO task_lifecycle(task_ref,terminal_state) VALUES (?,?)', (TASK, 'closed'))
        self.liveness_tick()
        self.assertEqual(self.liveness_events(), [])
        with journal.transaction(self.path) as conn:
            conn.execute('DELETE FROM task_lifecycle')
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute('INSERT INTO kv VALUES (?,?)', ('owner-root-hold:' + TASK, '{"held":true}'))
        self.liveness_tick()
        self.assertEqual(self.liveness_events(), [])
        self.assertEqual(self.liveness_comments(), [])

        with mock.patch.object(owner, '_LIVENESS_SA_WARNED', set()), self.assertLogs('bridge.owner', 'WARNING') as logs:
            with closing(sqlite3.connect(db)) as conn:
                conn.execute('BEGIN EXCLUSIVE')
                for _ in range(2): self.assertEqual(owner._liveness_budget_waits(), [])
                conn.rollback()
                with conn: conn.execute("UPDATE kv SET value='12' WHERE key='schema'")
            for _ in range(2): self.assertEqual(owner._liveness_budget_waits(), [])
            db.unlink()
            for _ in range(2): self.assertEqual(owner._liveness_budget_waits(), [])
        self.assertEqual([record.args[0] for record in logs.records],
                         ['database_unreadable', 'schema_mismatch', 'database_missing'])

    def sa_brief_fixture(self, *, state=None, assignment=None, ticket=None):
        # The SA test uses a real Store/Effects lifecycle to persist this same
        # schema-11 KV record. No TicketInput or owner-wait is required here.
        request = brief_request(TASK, 'ticket', 'assignment')
        item, = request['inputs']
        db = self.sa_wait_fixture(assignment={
            'state': 'running', 'execution': {'turn': 'idle', 'owner': {'taskRef': TASK, 'epoch': 1}},
            **(assignment or {})}, ticket={'execution': {'assignment': item['text']}, 'undelivered': [], **(ticket or {})})
        brief = dict(taskRef=TASK, ownerEpoch=1, assignmentId='assignment', inputId=item['input_id'],
                     payloadSha256=item['payload_sha256'], deadline=int(time.time()*1000)-1000,
                     nextDue=None, attempts=16, status='exhausted')
        brief.update(state or {})
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute("DELETE FROM kv WHERE key LIKE 'owner-wait:%'")
            conn.execute("INSERT OR REPLACE INTO kv VALUES ('owner-brief:ticket',?)", (json.dumps(brief),))
        return db, request

    def test_liveness_brief_absolute_exhaustion_is_signed_and_deduplicated_by_generation(self):
        self.bind(self.start_owner('single_opus'))
        db, request = self.sa_brief_fixture()
        before = db.read_bytes()
        self.liveness_tick(2)
        self.assertEqual(db.read_bytes(), before)
        self.assert_liveness('brief_budget_exhausted')
        event, = self.liveness_events()
        self.assertEqual(event['event_id'], owner._liveness_key(TASK, 1, 'brief_budget_exhausted', request['inputs'][0]['input_id']))
        self.assertEqual(event['payload']['brief'], {'input_id': request['inputs'][0]['input_id'], 'state': 'absent'})
        # SA retry has another authorized assignment, but not another brief
        # identity, deadline or signed notice in the same generation.
        with journal.transaction(self.path) as conn:
            owner._assign(conn, dict(request, assignment_id='new-assignment'), 1)
            conn.execute("UPDATE owner_assignments SET state='ended' WHERE assignment_id='assignment'")
        self.sa_brief_fixture(state={'assignmentId': 'new-assignment'}, assignment={'id': 'new-assignment'})
        self.liveness_tick(2)
        self.assert_liveness('brief_budget_exhausted')

    def test_liveness_brief_does_not_alert_before_exhaustion_or_for_held_stale_completed_work(self):
        self.bind(self.start_owner('single_opus'))
        for changes in (
            {'state': {'status': 'pending'}}, {'state': {'deadline': int(time.time()*1000)+100_000}},
            {'state': {'ownerEpoch': 2}}, {'state': {'assignmentId': 'other'}},
            {'state': {'payloadSha256': 'wrong'}}, {'state': {'inputId': 'control'}},
            {'assignment': {'state': 'ended'}}, {'ticket': {'ended': {'outcome': 'completed'}}},
            {'assignment': {'execution': {'turn': 'idle', 'owner': {'taskRef': TASK, 'epoch': 2}}}},
        ):
            with self.subTest(changes=changes):
                self.sa_brief_fixture(**changes)
                self.liveness_tick()
                self.assertEqual(self.liveness_events(), [])
        db, request = self.sa_brief_fixture()
        journal.set_hold(self.path, TASK, 'owner', True, 1, 'brief-park')
        self.liveness_tick()
        self.assertEqual(self.liveness_events(), [])
        journal.set_hold(self.path, TASK, 'owner', False, 2, 'brief-continue')
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute('INSERT INTO kv VALUES (?,?)', ('owner-root-hold:' + TASK, '{"held":true}'))
        self.liveness_tick()
        self.assertEqual(self.liveness_events(), [])
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute("DELETE FROM kv WHERE key LIKE 'owner-root-hold:%'")
        receipt, = owner.deliver(self.path, request, self.fake)['receipts']
        # Journal evidence may naturally recover after the SA deadline but
        # before the daemon reads it. No new needs-human comment is necessary.
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE owner_inputs SET state='invoked',invoked_at=? WHERE local_id=?", (time.time(), receipt['local_id']))
        self.liveness_tick(2)
        self.assertEqual(self.liveness_events(), [])
        self.assertEqual(self.liveness_comments(), [])

    def test_brief_failure_does_not_upgrade_or_move_an_unknown_predecessor(self):
        started = self.start_owner('single_neon')
        self.bind(started)
        request = brief_request(TASK, 'ticket', 'assignment', started['owner_epoch'])
        original_post = self.fake.post
        def rejected(path, body, **kwargs):
            if path.endswith('/messages') and body['text'].endswith(request['inputs'][0]['text']):
                return {'ok': False}
            return original_post(path, body, **kwargs)
        with mock.patch.object(self.fake, 'post', side_effect=rejected):
            receipt, = owner.deliver(self.path, request, self.fake)['receipts']
        self.assertEqual(receipt['state'], 'failed')
        self.assertEqual(len(self.fake.spawns), 1)
        with journal.transaction(self.path) as conn:
            self.assertEqual(conn.execute('SELECT owner_mode FROM owner_modes').fetchone()[0], 'single_neon')
            # Exercise the existing, independently authorized takeover with
            # an unknown historical brief, not an automatic brief retry.
            conn.execute("UPDATE owner_inputs SET state='unknown' WHERE local_id=?", (receipt['local_id'],))
            before = dict(conn.execute('SELECT * FROM owner_inputs WHERE local_id=?', (receipt['local_id'],)).fetchone())
        upgraded = owner.maybe_upgrade(self.path, TASK, owner.AGY_FALLBACK_REASON, self.fake, explicit=True)
        self.assertTrue(upgraded['upgraded'])
        owner._adopt_fallback_inputs(self.path, TASK)
        owner.sweep_ready_inputs(self.path, self.fake)
        with journal.connect(self.path) as conn:
            self.assertEqual(dict(conn.execute('SELECT * FROM owner_inputs WHERE local_id=?', (receipt['local_id'],)).fetchone()), before)
        self.assertEqual(sum(row['localId'] == receipt['local_id'] for session in self.fake.sessions.values() for row in session['messages']), 0)

    def test_claude_official_bootstrap_binds_without_executing_business_prompt(self):
        started, auth = self.unbound('single_opus')
        session = auth['hapi_session_id']
        messages = self.fake.sessions[session]['messages']
        bootstrap = messages[-1]['content']['content']['text']
        self.assertTrue(bootstrap.startswith('cocodb-owner-bootstrap:' + started['operation_id']))
        self.assert_unbound(auth)
        reply = self.prompt(auth, text=bootstrap)
        self.assertEqual(reply['result']['decision'], 'block')
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, TASK)['current_native_session_id'], 'native-' + session)
            self.assertEqual(conn.execute('SELECT environment_probe_passed FROM owner_instances').fetchone()[0], 1)
            self.assertEqual(conn.execute('SELECT state FROM owner_inputs').fetchone()[0], 'accepted')
        self.liveness_tick()
        self.assertEqual(self.liveness_events('bootstrap_hook_block'), [])
        self.assertEqual(self.liveness_events(), [])
        owner.resume(self.path, TASK, self.fake)
        self.assertIsNone(self.prompt(auth, text=messages[-1]['content']['content']['text'])['result'])

    def test_unbound_owner_denies_ordinary_and_unverified_bootstrap_prompts(self):
        started, auth = self.unbound('single_opus')
        session = self.fake.sessions[auth['hapi_session_id']]
        # A generic operation/native binding cannot establish Owner readiness.
        with self.assertRaisesRegex(ValueError, 'authenticated owner hook'):
            hapi.bind_native(self.path, started['operation_id'], 'native-' + auth['hapi_session_id'])
        self.assert_unbound(auth)
        message = session['messages'][0]
        body = message['content']['content']
        text = body['text']
        for prompt, actual, active, native, marker in (
                ('ordinary task', text, True, 'native-session-1', 'session-1'),
                ('cocodb-owner-bootstrap:' + started['operation_id'], text, True, 'native-session-1', 'session-1'),
                (text, 'not the official bootstrap', True, 'native-session-1', 'session-1'),
                (text, text, False, 'native-session-1', 'session-1'),
                (text, text, True, 'wrong-native', 'session-1'),
                (text, text, True, 'native-session-1', 'wrong-process')):
            with self.subTest(active=active, native=native, marker=marker, exact=prompt == text):
                body['text'] = actual
                session['active'] = active
                session['metadata'].update(claudeSessionId=native, hostStartMarker=marker)
                self.assertEqual(self.prompt(auth, text=prompt)['result']['decision'], 'block')
                self.assert_unbound(auth)
                # Each independent denial must reach the hook, not a prior backoff.
                with journal.transaction(self.path) as conn:
                    conn.execute('DELETE FROM circuit_breakers')
        session['metadata'].update(claudeSessionId='native-session-1', hostStartMarker='session-1')
        session['messages'].append(dict(message, localId='ambiguous-fixture'))
        self.assertEqual(self.prompt(auth, text=text)['result']['decision'], 'block')
        self.assert_unbound(auth)

    def test_owner_hook_unexpected_exception_policy(self):
        with mock.patch.dict(os.environ, COCODB_OWNER_BROKER_SOCKET='unused', COCODB_BRIDGE_DAEMON_MODE='1'), \
             mock.patch.object(daemon_client, 'send', side_effect=RuntimeError('unexpected hook error')):
            for event in ('SessionStart', 'UserPromptSubmit', 'PreToolUse'):
                with self.subTest(event=event):
                    result = owner_hook.decide({'hook_event_name': event, 'session_id': 'fixture-native'})
                    if event == 'SessionStart':
                        self.assertIsNone(result)
                    elif event == 'UserPromptSubmit':
                        self.assertEqual(result['decision'], 'block')
                    else:
                        self.assertEqual(result['hookSpecificOutput']['permissionDecision'], 'deny')

    def test_owner_hook_daemon_failures_keep_session_start_advisory(self):
        failures = (daemon_client.DaemonError('owner_session_mismatch'),
                    daemon_client.DaemonError('owner_environment_probe_failed'),
                    daemon_client.DaemonUnavailableError('daemon gone'))
        for failure in failures:
            with mock.patch.dict(os.environ, COCODB_OWNER_BROKER_SOCKET='unused', COCODB_BRIDGE_DAEMON_MODE='1'), \
                 mock.patch.object(daemon_client, 'send', side_effect=failure), \
                 mock.patch.object(owner_hook, '_daemon_backoff'):
                for event in ('SessionStart', 'UserPromptSubmit', 'PreToolUse'):
                    with self.subTest(failure=type(failure).__name__, code=str(failure), event=event):
                        result = owner_hook.decide({'hook_event_name': event, 'session_id': 'fixture-native'})
                        if event == 'SessionStart':
                            self.assertIsNone(result)
                        elif event == 'UserPromptSubmit':
                            self.assertEqual(result['decision'], 'block')
                        else:
                            self.assertEqual(result['hookSpecificOutput']['permissionDecision'], 'deny')

    def test_lifecycle_identity_and_environment_probe_are_required(self):
        started, auth = self.unbound('single_opus')
        session = auth['hapi_session_id']
        payload = {'hook_event_name': 'SessionStart', 'session_id': 'native-' + session}
        for bad_auth, code in ((dict(auth, credential='wrong'), 'owner_credential_invalid'),
                               (dict(auth, owner_epoch=2), 'stale_owner'),
                               (dict(auth, hapi_session_id='foreign-session'), 'stale_owner')):
            self.assertEqual(self.request('hook.session_start', {'payload': payload}, bad_auth)['error_code'], code)
        self.assertEqual(self.request('hook.session_start', {'payload': payload})['status'], 'failed')
        self.assertEqual(self.request('hook.session_start', {'payload': dict(payload, hook_event_name='UserPromptSubmit')}, auth)['error_code'], 'invalid_request')
        self.assertEqual(self.request('hook.session_start', {'payload': dict(payload, session_id='')}, auth)['status'], 'failed')
        self.assertEqual(self.request('owner.probe', {}, auth)['status'], 'ok')
        self.assert_unbound(auth)
        with mock.patch.dict(os.environ, COCODB_OWNER_PROBE_COMMAND='["/bin/false"]'):
            self.assertEqual(self.request('hook.session_start', {'payload': payload}, auth)['status'], 'failed')
            text = self.fake.sessions[session]['messages'][0]['content']['content']['text']
            self.assertIn('owner_environment_probe_failed', self.prompt(auth, text=text)['result']['reason'])
            self.assert_unbound(auth)
        self.assertEqual(self.request('hook.session_start', {'payload': payload}, auth)['status'], 'ok')
        self.assertNotEqual(self.request('hook.session_start', {'payload': dict(payload, session_id='other-native')}, auth)['status'], 'ok')
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, TASK)['status'], 'ready')
            self.assertIsNone(conn.execute("SELECT 1 FROM bindings WHERE session_id='other-native'").fetchone())

    def test_acp_pending_lifecycle_does_not_bind_uncontrolled_preinvocation(self):
        started = self.start_owner('single_neon')
        session = self.fake.sessions[started['hapi_session_id']]
        native = session['metadata'].pop('agySessionId')
        auth = self.bind(started)
        session['metadata']['agySessionId'] = native
        self.fake.post(hapi.session_path(auth['hapi_session_id']) + '/messages',
                       {'localId': 'ordinary-fixture', 'text': 'not controlled'})
        self.assertEqual(self.prompt(auth)['result']['terminationBehavior'], 'terminate')
        self.assert_unbound(auth)
        self.liveness_tick()
        self.assertEqual(self.liveness_events('bootstrap_hook_block'), [])
        self.assertEqual(self.liveness_events(), [])

    def test_acp_lifecycle_alias_stays_unbound_on_failed_probe_and_native_mismatch(self):
        _, auth = self.unbound('single_neon')
        session = auth['hapi_session_id']
        metadata = self.fake.sessions[session]['metadata']
        native = metadata.pop('agySessionId')
        payload = {'hookEventName': 'SessionStart', 'session_id': native}
        with mock.patch.dict(os.environ, COCODB_OWNER_PROBE_COMMAND='["/bin/false"]'):
            reply = self.request('hook.session_start', {'payload': payload}, auth)
            self.assertEqual(reply['status'], 'ok')
            self.assertIsNone(reply['result'])
        self.assert_unbound(auth)
        metadata['agySessionId'] = 'wrong-native'
        reply = self.request('hook.session_start', {'payload': payload}, auth)
        self.assertEqual(reply['status'], 'ok')
        self.assertIsNone(reply['result'])
        self.assert_unbound(auth)
        metadata['agySessionId'] = native
        self.assertEqual(self.request('hook.session_start', {'payload': payload}, auth)['status'], 'ok')
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, TASK)['current_native_session_id'], native)

    def test_all_daemon_actions_authenticate_before_parameter_parsing(self):
        auth = self.bind(self.start_owner("single_opus"))
        for action in bridge_daemon.OWNER_ACTIONS:
            for credentials, expected in ((dict(auth, credential="wrong"), "owner_credential_invalid"),
                                          (dict(auth, owner_epoch=99), "stale_owner")):
                self.assertEqual(self.request(action, {}, credentials)["error_code"], expected, action)

    def test_acp_session_start_before_native_metadata_binds_on_bootstrap(self):
        started = self.start_owner("single_neon")
        metadata = self.fake.sessions[started["hapi_session_id"]]["metadata"]
        native = metadata.pop("agySessionId")
        auth = self.bind(started)
        with journal.connect(self.path) as conn:
            self.assertIsNone(owner._slot(conn, TASK)["current_native_session_id"])
        metadata["agySessionId"] = native
        self.assertEqual(self.prompt(auth)["result"]["terminationBehavior"], "terminate")
        with journal.connect(self.path) as conn:
            self.assertEqual(owner._slot(conn, TASK)["status"], "ready")
        owner.resume(self.path, TASK, self.fake)
        self.assertIsNone(self.prompt(auth)["result"])

    def test_failure_in_first_two_rounds_upgrades(self):
        started = self.start_owner("single_neon")
        auth = self.bind(started)
        owner.resume(self.path, TASK, self.fake)
        self.assertIsNone(self.prompt(auth)["result"])
        result = daemon_client.result(self.request("owner.report", {"report_id": "failed-1", "ticket_id": "ticket",
            "assignment_id": "assignment", "state": "failed", "summary": "execution failed"}, auth))
        self.assertTrue(result["upgrade"]["upgraded"])
        self.assertIn("failed", result["upgrade"]["receipt_text"])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_instances WHERE task_ref=?", (TASK,)).fetchone()[0], 2)

    def test_delivery_failure_upgrades_without_losing_input(self):
        started = self.start_owner("single_neon")
        self.bind(started)
        normal = self.fake.post
        def rejected(path, body, **kwargs):
            return {"ok": False} if path.endswith("/messages") else normal(path, body, **kwargs)
        with mock.patch.object(self.fake, "post", side_effect=rejected):
            owner.resume(self.path, TASK, self.fake)
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT owner_mode FROM owner_modes").fetchone()[0], "dual_opus_neon")
            self.assertEqual(conn.execute("SELECT state FROM owner_inputs WHERE input_id='input'").fetchone()[0], "failed")

    def test_secondary_replace_preserves_primary_and_worker_return_route(self):
        started = self.start_owner("dual_opus_neon")
        primary = self.bind(started)
        secondary = self.bind(started["secondary_owner"])
        operation = self.dispatch(secondary, "issue:53")
        journal.finish_operation(self.path, operation["operation_id"], outcome="result_received", summary="done")
        owner.flush_worker(self.path, operation["operation_id"], self.fake)
        self.assertIsNone(self.prompt(secondary)["result"])
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT slot_role,state FROM worker_outbox").fetchone()[:], ("secondary_owner", "invoked"))
        result = owner.stop(self.path, {"task_ref": TASK, "ticket_id": "ticket", "assignment_id": "assignment:secondary",
            "slot_role": "secondary_owner", "scope": "owner", "reason": "operator_replace"})
        self.assertEqual(result["owner_epoch"], 2)
        self.assertEqual(self.request("owner.probe", {}, primary)["status"], "ok")
        self.assertEqual(self.request("owner.probe", {}, secondary)["error_code"], "stale_owner")

    def test_wrapper_is_in_release_inventory(self):
        from bridge import deploy
        self.assertIn("bin/cocodb-agy-wrapper", deploy.release_inventory(ROOT))
        self.assertTrue(os.access(ROOT / "bin/cocodb-agy-wrapper", os.X_OK))

    def test_routing_overrides_and_neon_resolver_safety(self):
        self.assertEqual(select_owner_mode(["owner:neon"], complexity="complex"), "single_neon")
        self.assertEqual(select_owner_mode(["owner:opus"], complexity="simple"), "dual_opus_neon")
        self.assertEqual(select_owner_mode(["owner:opus-only"], complexity="simple"), "single_opus")
        self.assertEqual(select_owner_mode(["owner:opus-only"], "/owner dual", comment_author="oodavy41"), "dual_opus_neon")
        self.assertEqual(select_owner_mode(["owner:opus-only"], "/owner neon", comment_author="stranger"), "single_opus")
        self.assertEqual(select_owner_mode(["owner:opus-only"], "/owner neon"), "single_opus")
        for role in ("owner", "neon_owner", "secondary_owner"):
            self.assertEqual(owner.resolve(role, "neon")["execution_target"], NEON)
        self.assertEqual(hapi.spawn_body("/work", "agy", NEON, "yolo")["permissionMode"], "always-proceed")
        for permission in ("request-review", "acceptEdits", "plan", "always-proceed"):
            self.assertEqual(hapi.spawn_body("/work", "agy", NEON, permission)["permissionMode"], permission)
        for value in ("claude-opus-5-5", "gpt-6.1-sol", "gemini-4-neon-low"):
            with self.assertRaisesRegex(ValueError, "agy_model_forbidden"):
                owner.validate_neon({"runtime": "agy", "execution_target": value, "resolved_id": value})
        with self.assertRaisesRegex(ValueError, "agy_model_forbidden"):
            journal.record_agy_usage(self.path, "session", "uuid", TASK, "claude-opus")
        direct = {"session": {"flavor": "agy", "metadata": {"agyProtocol": "acp", "agySessionId": "agy-native", "claudeSessionId": "wrong"}}}
        with mock.patch.object(self.fake, "get", return_value=direct):
            self.assertEqual(hapi.native_id(self.fake, "s"), "agy-native")
            direct["session"]["metadata"]["agyProtocol"] = "other"
            self.assertIsNone(hapi.native_id(self.fake, "s"))

    def test_v9_migration_preserves_primary_rows_and_allows_same_epoch_secondary(self):
        legacy = self.root / "v9.sqlite"
        with sqlite3.connect(legacy) as conn:
            conn.executescript(journal.SCHEMA)
            conn.execute("PRAGMA user_version=9")
            conn.execute("INSERT INTO owner_slots VALUES (?,?,?,?,?,?,?,?)", (TASK, 1, "old-hapi", "old-native", "old-op", "ready", 1, None))
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,hapi_session_id,native_session_id,operation_id,started_at,credential_hash,worktree) VALUES (?,?,?,?,?,?,?,?)",
                         (TASK, 1, "old-hapi", "old-native", "old-op", 1, "existing-hash", str(self.work)))
            conn.execute("INSERT INTO bindings VALUES (?,?,?,?,?,?)", ("old-native", TASK, "owner", "managed", 1, 1))
            conn.execute("INSERT INTO owner_epochs VALUES (?,?,?)", (TASK, "owner", 1))
        for _ in range(3):
            with journal.connect(legacy, write=True) as conn:
                self.assertEqual(conn.execute("SELECT * FROM owner_slots").fetchone()[:], (TASK, 1, "old-hapi", "old-native", "old-op", "ready", 1, None))
                self.assertEqual(conn.execute("SELECT credential_hash,slot_role,runtime FROM owner_instances").fetchone()[:], ("existing-hash", "owner", "claude"))
                self.assertEqual(conn.execute("SELECT owner_epoch FROM owner_epochs").fetchone()[0], 1)
        with journal.transaction(legacy) as conn:
            conn.execute("INSERT INTO owner_instances(task_ref,owner_epoch,operation_id,started_at,slot_role,role,runtime) VALUES (?,?,?,?,?,?,?)", (TASK, 1, "second-op", 1, "secondary_owner", "secondary_owner", "agy"))
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_instances").fetchone()[0], 2)

    def test_agy_wrapper_passthrough_and_managed_sandbox_hooks(self):
        wrapper = runpy.run_path(str(ROOT / "bin/cocodb-agy-wrapper"), run_name="test")
        with mock.patch.dict(os.environ, {"COCODB_UPSTREAM_AGY": "/bin/echo"}, clear=True), mock.patch("sys.argv", ["agy", "--version"]), mock.patch("os.execv") as execute, mock.patch.dict(wrapper["main"].__globals__, _identity=lambda: (None, None)):
            wrapper["main"]()
            self.assertEqual(execute.call_args.args, ("/bin/echo", ["/bin/echo", "--version"]))
        direct_env = dict(self.env, COCODB_UPSTREAM_AGY="/bin/echo", COCODB_RUNNER_BROKER_SOCKET="/runner.sock")
        # HAPI runs `agy --output-format=json models` and `agy --version` inside the session dir before `agy acp`;
        # exact read-only metadata probes must pass through without claiming the one-shot Owner credential.
        for probe_argv in (["agy", "--version"], ["agy", "models"], ["agy", "--output-format=json", "models"], ["agy", "acp", "--help"]):
            with mock.patch.dict(os.environ, direct_env, clear=True), mock.patch("sys.argv", probe_argv), mock.patch.dict(wrapper["main"].__globals__, _identity=lambda: ("session", "marker")), mock.patch("bridge.daemon_client.send") as send_mock, mock.patch("os.execv") as execute:
                wrapper["main"]()
                send_mock.assert_not_called()
                self.assertEqual(execute.call_args.args, ("/bin/echo", ["/bin/echo", *probe_argv[1:]]))
        for pending in (False, True):
            classification = {"status": "ok", "result": {"managed": False, "pending": pending}}
            with mock.patch.dict(os.environ, direct_env, clear=True), mock.patch("sys.argv", ["agy", "acp"]), mock.patch.dict(wrapper["main"].__globals__, _identity=lambda: ("session", "marker")), mock.patch("bridge.daemon_client.send", return_value=classification), mock.patch("time.sleep"), mock.patch("os.execv") as execute:
                if pending:
                    with self.assertRaisesRegex(ValueError, "spawn identity unresolved"):
                        wrapper["main"]()
                    execute.assert_not_called()
                else:
                    wrapper["main"]()
                    self.assertEqual(execute.call_args.args, ("/bin/echo", ["/bin/echo", "acp"]))
        config = self.root / "sandbox.json"
        runner_dir = self.root / "runner"
        runner_dir.mkdir()
        for folder in (".config/cocodb-bridge", ".config/gh", ".ssh"):
            (self.root / folder).mkdir(parents=True, exist_ok=True)
        (self.work / ".git").mkdir()
        config.write_text(json.dumps({"protected_ro": [str(ROOT)], "hidden": [str(self.path)], "host_tools": [],
            "allowed_worktree_roots": [str(self.work)], "writable_exceptions": {"agy_owner": []},
            "home_mode": {"agy_owner": "real"}, "writable_paths": {"agy_owner": ["~/.gemini/antigravity-cli/log", "~/.gemini/antigravity-cli/installation_id"]}}))
        env = dict(self.env, COCODB_UPSTREAM_AGY="/bin/echo", COCODB_RUNNER_BROKER_SOCKET=str(runner_dir / "runner.sock"), COCODB_OWNER_BROKER_SOCKET=str(self.root / "owner.sock"), COCODB_SESSION_SANDBOX_CONFIG=str(config))
        claim = {"status": "claimed", "runtime": "agy", "slot_role": "secondary_owner", "task_ref": TASK, "owner_epoch": 1, "credential": "fixture-credential", "worktree": str(self.work)}
        def response(_socket, action, params):
            self.assertEqual(params.get("runner_marker", "runner-marker"), "runner-marker")
            return {"status": "ok", "result": {"managed": True} if action == "wrapper.is_managed_owner" else claim}
        # Foreign hook keys pre-planted in .agents/hooks.json must be dropped (write-exact).
        (self.work / ".agents").mkdir(exist_ok=True)
        (self.work / ".agents/hooks.json").write_text(json.dumps({"foreign": {"PreToolUse": []}}))
        # Invoke through a symlink (like ~/.local/share/cocodb-runner-bin/agy) to verify sibling resolution.
        symlink_dir = self.root / "runner-bin"
        symlink_dir.mkdir()
        symlink_agy = symlink_dir / "agy"
        symlink_agy.symlink_to(ROOT / "bin/cocodb-agy-wrapper")
        sym_wrapper = runpy.run_path(str(symlink_agy), run_name="test")
        with mock.patch.dict(os.environ, env, clear=True), mock.patch("sys.argv", ["agy", "acp", "--version"]), mock.patch("pathlib.Path.cwd", return_value=self.work), mock.patch.dict(sym_wrapper["main"].__globals__, _identity=lambda: ("session", "runner-marker")), mock.patch("bridge.daemon_client.send", side_effect=response), mock.patch("os.execv") as execute:
            sym_wrapper["main"]()
            argv = execute.call_args.args[1]
            self.assertEqual(execute.call_args.args[0], str((ROOT / "bin/cocodb-session-sandbox").resolve()))
            self.assertIn("agy_owner", argv)
            self.assertNotIn("--settings", argv)
            self.assertNotIn("cocodb-claude-wrapper", " ".join(argv))
            target = self.work / ".agents/hooks.json"
            loaded = json.loads(target.read_text())
            self.assertEqual(list(loaded.keys()), ["cocodb-owner"])
            hooks = loaded["cocodb-owner"]
            self.assertEqual(hooks["SessionStart"][0]["command"], str((ROOT / "bin/cocodb-owner-hook").resolve()))
            for event in ("SessionStart", "PreInvocation"):
                self.assertEqual(hooks[event][0]["timeout"], 10)
            self.assertEqual(hooks["PreToolUse"][0]["hooks"][0]["timeout"], 10)
            built = sandbox.build_argv(config, "agy_owner", self.work, self.root, self.work / "tmp", ["/bin/echo"], which=lambda name: "/bin/true" if name == "bwrap" else None)
            self.assertNotIn("--unshare-net", built)
            self.assertNotIn("CLAUDE_GUARD_RUNTIME", built)
            self.assertIn(str(self.work / ".git"), built)
            self.assertIn(str(self.work / ".agents"), built)
            self.assertIn(str(self.root / ".config/gh"), built)
            self.assertTrue((self.root / ".gemini/antigravity-cli/installation_id").is_file())
            self.assertNotIn("COCODB_RUNNER_BROKER_SOCKET", built)

    def test_agy_pretooluse_toolcall_normalization_and_fail_closed_adapt(self):
        norm = gate.normalize_payload({"hookEventName": "PreToolUse", "conversationId": "c1",
                                       "toolCall": {"id": "t1", "name": "run_command", "args": {"CommandLine": "ls"}}})
        self.assertEqual(norm["tool_name"], "Bash")
        self.assertEqual(norm["tool_input"]["command"], "ls")
        self.assertEqual(gate.normalize_payload({'hookEventName': 'SessionStart', 'session_id': 'fixture-native'})['session_id'], 'fixture-native')
        # No opinion stays None (never fail-open allow); agent/unknown "allow" is never promoted.
        self.assertIsNone(gate.adapt_result({"hookEventName": "PreToolUse"}, None))
        self.assertIsNone(gate.adapt_result({"hookEventName": "PreInvocation"}, None))
        self.assertEqual(gate.adapt_result({"hookEventName": "PreToolUse"}, {"decision": "allow"})["decision"], "deny")
        payload = {"hookEventName": "PreInvocation"}
        blocked = gate.adapt_result(payload, {"decision": "block", "reason": "nope"})
        expected = {"terminationBehavior": "terminate", "injectSteps": [{"errorMessage": {"userMessage": f"{gate.HOOK_BLOCK_MARKER} nope"}}]}
        self.assertEqual(blocked, expected)
        self.assertEqual(gate.adapt_result(payload, blocked), expected)
        payload = {"hookEventName": "PreToolUse"}
        denied = gate.adapt_result(payload, {"hookSpecificOutput": {"permissionDecision": "deny", "permissionDecisionReason": "nope"}})
        self.assertEqual(gate.adapt_result(payload, denied), {"decision": "deny", "reason": f"{gate.HOOK_BLOCK_MARKER} nope"})
        marked = f"{gate.HOOK_BLOCK_MARKER} nope"
        for reason, expected_reason in (("nope", marked), (marked, marked), ("⚠️ " + marked, "⚠️ " + marked)):
            with self.subTest(reason=reason):
                native = gate.block("PreToolUse", reason)
                self.assertEqual(native["hookSpecificOutput"], {"hookEventName": "PreToolUse",
                    "permissionDecision": "deny", "permissionDecisionReason": expected_reason})
                adapted = gate.adapt_result(payload, native)
                expected_deny = {"decision": "deny", "reason": expected_reason}
                self.assertEqual(adapted, expected_deny)
                self.assertEqual(gate.adapt_result(payload, adapted), expected_deny)
        self.assertEqual(owner.AGY_ACP_READY_SECONDS, 25)

    def test_controlled_agy_prompt_bootstrap_and_stale_refusal(self):
        started = self.start_owner("single_neon")
        auth = self.bind(started)
        actor = {"task_ref": TASK, "owner_epoch": auth["owner_epoch"], "slot_role": "owner"}
        self.assertEqual(
            owner.controlled_agy_prompt(self.path, TASK, auth["hapi_session_id"], actor),
            "cocodb-owner-bootstrap:" + started["operation_id"],
        )
        # Once the operation is no longer active, a stale bootstrap localId is refused.
        with journal.transaction(self.path) as conn:
            conn.execute("UPDATE operations SET state='finished' WHERE operation_id=?", (started["operation_id"],))
        with self.assertRaisesRegex(ValueError, "agy_uncontrolled_input"):
            owner.controlled_agy_prompt(self.path, TASK, auth["hapi_session_id"], actor)

    def test_controlled_agy_prompt_paginates_past_agent_messages_and_allows_turn_ended(self):
        started = self.start_owner("single_neon")
        auth = self.bind(started)
        owner.resume(self.path, TASK, self.fake)
        session = auth["hapi_session_id"]
        with journal.transaction(self.path) as conn:
            local_id = conn.execute("SELECT local_id FROM owner_inputs WHERE task_ref=? AND input_id='input'",
                                    (TASK,)).fetchone()[0]
            conn.execute("UPDATE owner_inputs SET state='turn_ended' WHERE local_id=?", (local_id,))
        # Page 1 has only 50 agent messages (seq 51..100); page 2 uses HAPI's real nested page cursor
        # requiring both beforeAt and beforeSeq.
        page1 = {
            "messages": [{"seq": i, "role": "agent", "content": {"text": "step"}} for i in range(51, 101)],
            "page": {"limit": 100, "hasMore": True, "nextBeforeAt": 1700000051000, "nextBeforeSeq": 51},
        }
        page2 = {
            "messages": [{"seq": 10, "role": "user", "localId": local_id, "content": {"text": "task"}}],
            "page": {"limit": 100, "hasMore": False, "nextBeforeAt": None, "nextBeforeSeq": None},
        }
        seen_paths = []
        def paged_get(path):
            seen_paths.append(path)
            if "beforeAt=1700000051000" in path and "beforeSeq=51" in path:
                return page2
            if "beforeSeq=" in path or "beforeAt=" in path:
                raise AssertionError(f"HAPI requires both beforeAt and beforeSeq: {path}")
            return page1
        actor = {"task_ref": TASK, "owner_epoch": auth["owner_epoch"], "slot_role": "owner"}
        with mock.patch.object(self.fake, "get", side_effect=paged_get):
            prompt = owner.controlled_agy_prompt(self.path, TASK, session, actor)
        self.assertTrue(prompt.startswith("cocodb-owner-input:" + local_id + "\n"))
        self.assertEqual(len(seen_paths), 2)
        self.assertIn("beforeAt=1700000051000", seen_paths[1])
        self.assertIn("beforeSeq=51", seen_paths[1])
        # A newer uncontrolled user message on page 1 must still be refused even when an older
        # turn_ended controlled input exists on page 2.
        page1_uncontrolled = {
            "messages": [
                {"seq": 99, "role": "user", "localId": "direct-human-prompt", "content": {"text": "override"}},
                {"seq": 100, "role": "agent", "content": {"text": "step"}},
            ],
            "page": {"limit": 100, "hasMore": True, "nextBeforeAt": 1700000051000, "nextBeforeSeq": 51},
        }
        with mock.patch.object(self.fake, "get", return_value=page1_uncontrolled):
            with self.assertRaisesRegex(ValueError, "agy_uncontrolled_input"):
                owner.controlled_agy_prompt(self.path, TASK, session, actor)



class NeonDaemonTests(NeonFlows, unittest.TestCase):
    real_sockets = True


READ_ONLY_ROOT_PROBE = """import os, pathlib, sys
log = pathlib.Path(sys.argv[1])
with log.open("a") as stream:
    stream.write(os.path.realpath(os.getcwd()) + "\\n")
# Production release roots are read-only: fail exactly like the deployed probe's cwd check.
failed = os.path.realpath(os.getcwd()) == sys.argv[2] or pathlib.Path(sys.argv[3]).exists()
sys.exit(1 if failed else 0)
"""


class NeonDaemonReadOnlyRootTests(NeonFlows, unittest.TestCase):
    """Real daemon process and real hook subprocess with a probe that rejects the release root as cwd."""
    real_sockets = True

    @classmethod
    def setUpClass(cls):
        cls.probe_dir = tempfile.TemporaryDirectory()
        base = Path(cls.probe_dir.name)
        cls.probe_log, cls.probe_flag = base / "probe.log", base / "probe.fail"
        script = base / "probe.py"
        script.write_text(READ_ONLY_ROOT_PROBE)
        cls.probe_command = json.dumps([sys.executable, str(script), str(cls.probe_log),
                                        os.path.realpath(ROOT), str(cls.probe_flag)])

    @classmethod
    def tearDownClass(cls):
        cls.probe_dir.cleanup()

    def setUp(self):
        self.probe_log.unlink(missing_ok=True)
        self.probe_flag.unlink(missing_ok=True)
        super().setUp()

    def test_session_start_binds_when_release_root_is_read_only(self):
        started = self.start_owner("single_opus")
        auth = self.bind(started)
        with journal.connect(self.path) as conn:
            slot = owner._slot(conn, TASK)
            self.assertEqual((slot["status"], slot["current_native_session_id"]),
                             ("ready", "native-" + auth["hapi_session_id"]))
            probe = conn.execute("SELECT environment_probe_passed FROM owner_instances WHERE hapi_session_id=?",
                                 (auth["hapi_session_id"],)).fetchone()[0]
        self.assertEqual(probe, 1)
        cwds = self.probe_log.read_text().splitlines()
        self.assertTrue(cwds)
        self.assertNotIn(os.path.realpath(ROOT), cwds)

    def test_session_start_value_error_reply_is_advisory_and_prompts_stay_blocked(self):
        self.probe_flag.write_text("fail")
        started = self.start_owner("single_opus")
        session = started["hapi_session_id"]
        claim = daemon_client.result(self.request("wrapper.claim_owner", {
            "hapi_session_id": session, "runner_marker": "123:" + session, "cwd": str(self.work)}, plane="runner"))
        auth = dict(task_ref=TASK, owner_epoch=claim["owner_epoch"], hapi_session_id=session,
                    credential=claim["credential"])
        env = {"COCODB_OWNER_BROKER_SOCKET": self.owner_sock, "COCODB_BRIDGE_DAEMON_MODE": "1",
               "COCODB_OWNER_TASK_REF": auth["task_ref"], "COCODB_OWNER_EPOCH": str(auth["owner_epoch"]),
               "COCODB_OWNER_CREDENTIAL": auth["credential"], "HAPI_SESSION_ID": auth["hapi_session_id"]}
        native = "native-" + auth["hapi_session_id"]
        # The real daemon answers with a failed status, which the client receives as a ValueError.
        raw = daemon_client.send(self.owner_sock, "hook.session_start",
                                 {"payload": {"hook_event_name": "SessionStart", "session_id": native}}, auth=auth)
        self.assertEqual(raw["status"], "failed")
        with self.assertRaises(ValueError):
            daemon_client.result(raw)
        with mock.patch.dict(os.environ, env):
            self.assertIsNone(owner_hook.decide({"hook_event_name": "SessionStart", "session_id": native}))
            self.assert_slot_unbound(auth)
            prompt = owner_hook.decide({"hook_event_name": "UserPromptSubmit", "session_id": native,
                                        "prompt": "business work"})
            self.assertEqual(prompt["decision"], "block")
            tool = owner_hook.decide({"hook_event_name": "PreToolUse", "session_id": native, "tool_name": "Bash"})
            self.assertEqual(tool["hookSpecificOutput"]["permissionDecision"], "deny")
        self.assert_slot_unbound(auth)

    def assert_slot_unbound(self, auth):
        with journal.connect(self.path) as conn:
            slot = owner._slot(conn, TASK)
            self.assertEqual((slot["status"], slot["current_native_session_id"]), ("provisioning", None))
            instance = conn.execute("SELECT native_session_id,environment_probe_passed FROM owner_instances "
                                    "WHERE hapi_session_id=?", (auth["hapi_session_id"],)).fetchone()
            self.assertEqual(tuple(instance), (None, 0))
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_inputs WHERE invoked_at IS NOT NULL").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
