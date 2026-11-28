"""P10-f2 vertical contracts: the same flows through core and real daemon sockets."""

from contextlib import ExitStack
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
        self.env.update(COCODB_JOURNAL=str(self.path), COCODB_OWNER_PROBE_COMMAND='["/bin/true"]',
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
        owner.resume(self.path, TASK, self.fake)
        self.assertIsNone(self.prompt(auth, text=messages[-1]['content']['content']['text'])['result'])

    def test_unbound_owner_denies_ordinary_and_unverified_bootstrap_prompts(self):
        started, auth = self.unbound('single_opus')
        session = self.fake.sessions[auth['hapi_session_id']]
        # A generic operation/native binding cannot establish Owner readiness.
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

    def test_acp_lifecycle_alias_rejects_failed_probe_and_native_mismatch(self):
        _, auth = self.unbound('single_neon')
        session = auth['hapi_session_id']
        metadata = self.fake.sessions[session]['metadata']
        native = metadata.pop('agySessionId')
        payload = {'hookEventName': 'SessionStart', 'session_id': native}
        with mock.patch.dict(os.environ, COCODB_OWNER_PROBE_COMMAND='["/bin/false"]'):
            self.assertEqual(self.request('hook.session_start', {'payload': payload}, auth)['status'], 'failed')
        self.assert_unbound(auth)
        metadata['agySessionId'] = 'wrong-native'
        self.assertEqual(self.request('hook.session_start', {'payload': payload}, auth)['status'], 'failed')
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


if __name__ == "__main__":
    unittest.main()
