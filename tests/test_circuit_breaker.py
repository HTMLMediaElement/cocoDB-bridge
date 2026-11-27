"""Deterministic breaker, hook, dispatch and recovery contracts without sockets."""

import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from bridge import breaker, bridge_daemon, gate, hapi, journal, message, owner, owner_broker, owner_hook, worker_container

TASK = "org/repo#56"


class BreakerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.sqlite"
        self.env = mock.patch.dict(os.environ, {"COCODB_JOURNAL": str(self.path),
            "COCODB_JOURNAL_REGISTRY": str(Path(self.temp.name) / "registry.json")}, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        journal.connect(self.path, write=True).close()

    def failure(self, now=100, scope="owner_hook:agy", subject="s"):
        return breaker.record_failure(self.path, scope, subject, TASK, "failure", now=now)

    def test_exponential_progression_cap_and_persistent_open(self):
        with mock.patch.dict(os.environ, {"COCODB_BREAKER_THRESHOLD": "20"}):
            for index, delay in enumerate((5, 10, 20, 40, 80, 160, 300, 300)):
                result = self.failure(100 + index)
                self.assertEqual(result["retry_after"], delay)
                self.assertEqual(result["consecutive_failures"], index + 1)
        breaker.reset_task(self.path, TASK)
        for i in range(5):
            result = self.failure(100 + i)
            self.assertEqual(result["just_tripped"], i == 4)
        self.assertEqual(breaker.check(self.path, "owner_hook:agy", "s", now=99999)["state"], "open")
        self.assertFalse(self.failure(99999)["just_tripped"])

    def test_success_window_and_scope_resets(self):
        self.failure()
        self.assertEqual(self.failure(1001)["consecutive_failures"], 1)
        breaker.record_success(self.path, "owner_hook:agy", "s")
        self.assertEqual(breaker.check(self.path, "owner_hook:agy", "s")["consecutive_failures"], 0)
        self.failure(scope="worker_dispatch")
        self.failure()
        breaker.reset_task(self.path, TASK, scope="owner_hook:agy")
        self.assertEqual(breaker.check(self.path, "worker_dispatch", "s", now=100)["state"], "backoff")
        breaker.reset_task(self.path, TASK)
        self.assertEqual(breaker.check(self.path, "worker_dispatch", "s")["state"], "closed")

    def test_config_clamps_invalid_and_nonfinite_values(self):
        with mock.patch.dict(os.environ, {"COCODB_BREAKER_BASE_SECONDS": "nan",
                "COCODB_BREAKER_MAX_SECONDS": "-1", "COCODB_BREAKER_THRESHOLD": "0",
                "COCODB_BREAKER_RESET_WINDOW_SECONDS": "bad"}):
            base, maximum, threshold, window = breaker._config()
            self.assertEqual((base, maximum, threshold, window), (5.0, 5.0, 1, 900.0))
            self.assertTrue(self.failure()["just_tripped"])

    def seed_owner(self, runtime="agy", role="owner"):
        os.environ.update(COCODB_OWNER_TASK_REF=TASK, COCODB_OWNER_EPOCH="1",
                          HAPI_SESSION_ID="session", COCODB_OWNER_CREDENTIAL="credential")
        with journal.transaction(self.path) as conn:
            conn.execute(f"INSERT INTO {journal.slot_table(role)} VALUES (?,1,'session','native','op','ready',1,NULL)", (TASK,))
            conn.execute("""INSERT INTO owner_instances
                (task_ref,owner_epoch,hapi_session_id,native_session_id,operation_id,started_at,
                 credential_hash,slot_role,role,runtime) VALUES (?,1,'session','native','op',1,?,?,?,?)""",
                (TASK, hashlib.sha256(b"credential").hexdigest(), role, role, runtime))
        journal.bind(self.path, "native", TASK, role, "managed", 1)

    def subject(self, runtime="agy", event="PreInvocation", role="owner"):
        return f"owner_hook:{runtime}", f"{TASK}:{role}:1:{event}"

    def payload(self, runtime="agy", event="PreInvocation"):
        if runtime == "agy":
            return {"hookEventName": event, "conversationId": "native", "toolName": "WebSearch"}
        return {"hook_event_name": event, "session_id": "native", "tool_name": "WebSearch"}

    def test_agy_failure_trip_holds_stops_alerts_once_and_blocks_without_hapi(self):
        for reason in ("agy_input_evidence_unavailable", "agy_uncontrolled_input"):
            with self.subTest(reason=reason):
                if reason.endswith("unavailable"):
                    self.seed_owner()
                breaker.reset_task(self.path, TASK)
                with journal.transaction(self.path) as conn:
                    conn.execute("UPDATE owner_slots SET status='ready'")
                scope, subject = self.subject()
                with mock.patch("bridge.owner_hook.time.time", return_value=100) as clock, \
                     mock.patch.object(owner, "controlled_agy_prompt", side_effect=ValueError(reason)) as evidence, \
                     mock.patch.object(owner, "_stop_session") as stop, \
                     mock.patch.object(message, "send") as send, \
                     mock.patch.dict(os.environ, {"COCODB_HAPI_RUNNER_CLI": "fake-runner",
                         "COCODB_HMAC_KEY_FILE": "fake-key", "COCODB_GH": "fake-gh"}):
                    now = 100
                    for i, delay in enumerate((5, 10, 20, 40, 80)):
                        clock.return_value = now
                        self.assertIsNotNone(owner_hook.decide(self.payload()))
                        state = breaker.check(self.path, scope, subject, now=now)
                        self.assertEqual(state["consecutive_failures"], i + 1)
                        self.assertEqual(state["retry_after"], delay)
                        calls = evidence.call_count
                        self.assertIsNotNone(owner_hook.decide(self.payload()))
                        self.assertEqual(evidence.call_count, calls)
                        now += delay
                    self.assertEqual(evidence.call_count, 5)
                    self.assertEqual(stop.call_count, 1)
                    self.assertEqual(send.call_count, 1)
                    self.assertIn("cocoDB-bot", send.call_args.args[5])
                with journal.connect(self.path) as conn:
                    self.assertEqual(conn.execute("SELECT status FROM owner_slots").fetchone()[0], "held")
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM owner_events WHERE kind='circuit_breaker_tripped'").fetchone()[0],
                                     1 if reason.endswith("unavailable") else 2)

    def test_claude_prompt_and_tool_failures_have_identical_protection(self):
        self.seed_owner("claude")
        for event in ("UserPromptSubmit", "PreToolUse"):
            with self.subTest(event=event), mock.patch("bridge.owner_hook.time.time", return_value=100) as clock, \
                 mock.patch.object(owner, "require_owner", side_effect=ValueError("owner_not_ready")) as checked:
                breaker.reset_task(self.path, TASK)
                with journal.transaction(self.path) as conn:
                    conn.execute("UPDATE owner_slots SET status='ready'")
                scope, subject = self.subject("claude", event)
                now = 100
                for i in range(5):
                    clock.return_value = now
                    owner_hook.decide(self.payload("claude", event))
                    self.assertEqual(breaker.check(self.path, scope, subject, now=now)["consecutive_failures"], i + 1)
                    before = checked.call_count
                    owner_hook.decide(self.payload("claude", event))
                    self.assertEqual(checked.call_count, before)
                    now += 5 * 2 ** i
                self.assertEqual(breaker.check(self.path, scope, subject)["state"], "open")

    def test_policy_denials_do_not_count_and_allow_clears_streak(self):
        self.seed_owner("claude")
        payload = self.payload("claude", "UserPromptSubmit")
        payload["prompt"] = "cocodb-owner-bootstrap:op"
        owner_hook.decide(payload)
        scope, subject = self.subject("claude", "UserPromptSubmit")
        self.assertEqual(breaker.check(self.path, scope, subject)["consecutive_failures"], 0)
        with mock.patch.object(owner_hook.quota, "tool_decision", return_value=gate.block("PreToolUse", "dispatch_only")):
            owner_hook.decide(self.payload("claude", "PreToolUse"))
        tool_scope, tool_subject = self.subject("claude", "PreToolUse")
        self.assertEqual(breaker.check(self.path, tool_scope, tool_subject)["consecutive_failures"], 0)
        breaker.record_failure(self.path, tool_scope, tool_subject, TASK, "temporary", now=0)
        owner_hook.decide(self.payload("claude", "PreToolUse"))
        self.assertEqual(breaker.check(self.path, tool_scope, tool_subject)["consecutive_failures"], 0)
        journal.set_hold(self.path, TASK, "owner", True, 1, "park")
        owner_hook.decide(self.payload("claude", "PreToolUse"))
        self.assertEqual(breaker.check(self.path, tool_scope, tool_subject)["consecutive_failures"], 0)

    def test_expected_identity_and_unexpected_hook_errors_are_counted(self):
        self.seed_owner("claude")
        scope, subject = self.subject("claude", "PreToolUse")
        for error in (ValueError("owner_native_unbound"), ValueError("stale_owner"), RuntimeError("unexpected"), hapi.HapiError("offline")):
            with self.subTest(error=type(error).__name__):
                breaker.reset_task(self.path, TASK)
                with mock.patch.object(owner, "require_owner", side_effect=error):
                    owner_hook.decide(self.payload("claude", "PreToolUse"))
                self.assertEqual(breaker.check(self.path, scope, subject)["consecutive_failures"], 1)

    def test_agy_bootstrap_and_other_open_event_do_not_call_hapi(self):
        self.seed_owner()
        scope, subject = self.subject()
        with mock.patch.object(owner, "controlled_agy_prompt", return_value="cocodb-owner-bootstrap:op") as evidence:
            owner_hook.decide(self.payload())
            self.assertEqual(breaker.check(self.path, scope, subject)["consecutive_failures"], 0)
        with mock.patch.dict(os.environ, {"COCODB_BREAKER_THRESHOLD": "1"}):
            state = breaker.record_failure(self.path, "worker_dispatch", f"{TASK}:work", TASK, "offline")
            breaker.trip_owner(self.path, "worker_dispatch", f"{TASK}:work", TASK, "owner", 1, state, "offline")
        with mock.patch.object(owner, "controlled_agy_prompt") as evidence:
            self.assertIsNotNone(owner_hook.decide(self.payload()))
            evidence.assert_not_called()

    def test_secondary_owner_trip_fences_only_secondary_slot(self):
        self.seed_owner("agy", "secondary_owner")
        with mock.patch.dict(os.environ, {"COCODB_BREAKER_THRESHOLD": "1"}), \
             mock.patch.object(owner, "controlled_agy_prompt", side_effect=hapi.HapiError("unavailable")):
            owner_hook.decide(self.payload())
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT status FROM secondary_owner_slots").fetchone()[0], "held")

    def dispatch(self, client):
        return hapi.dispatch(self.path, TASK, "work", "machine", "codex", "model", "yolo", "/work",
                             "unused-prompt", "r1", "code", client)

    def test_worker_failures_trip_backoff_and_success_recovery(self):
        self.seed_owner("claude")
        client = mock.Mock()
        with mock.patch("bridge.breaker.time.time", return_value=100) as clock, \
             mock.patch.object(hapi, "_dispatch") as spawned, \
             mock.patch.object(message, "send") as send, \
             mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": "key", "COCODB_GH": "gh"}):
            now = 100
            for i in range(5):
                clock.return_value = now
                spawned.return_value = {"state": "spawn_failed" if i % 2 == 0 else "delivery_failed", "last_error": "refused"}
                self.dispatch(client)
                code = "dispatch_circuit_open" if i == 4 else "dispatch_backoff_active"
                with self.assertRaisesRegex(ValueError, code):
                    self.dispatch(client)
                self.assertEqual(spawned.call_count, i + 1)
                now += 5 * 2 ** i
            self.assertEqual(send.call_count, 1)
        client.assert_not_called()
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT status FROM owner_slots").fetchone()[0], "held")
        journal.set_hold(self.path, TASK, "owner", False, 1, "continue")
        self.assertEqual(breaker.check(self.path, "worker_dispatch", f"{TASK}:work")["state"], "closed")
        breaker.record_failure(self.path, "worker_dispatch", f"{TASK}:work", TASK, "old", now=0)
        with mock.patch.object(hapi, "_dispatch", return_value={"state": "running"}):
            self.dispatch(client)
        self.assertEqual(breaker.check(self.path, "worker_dispatch", f"{TASK}:work")["consecutive_failures"], 0)

    def test_broker_and_daemon_return_safe_breaker_codes_before_network(self):
        self.seed_owner("claude")
        params = {"work_item": "work", "dir": "/work", "prompt": "go", "contract_revision": "1", "role": "code"}
        auth = {"task_ref": TASK, "owner_epoch": 1, "hapi_session_id": "session", "credential": "credential"}
        for failures, expected in ((1, "dispatch_backoff_active"), (5, "dispatch_circuit_open")):
            breaker.reset_task(self.path, TASK)
            for _ in range(failures):
                breaker.record_failure(self.path, "worker_dispatch", f"{TASK}:work", TASK, "failed")
            if failures == 5:
                with journal.transaction(self.path) as conn:
                    conn.execute("UPDATE owner_slots SET status='held'")
            for module, action, schema in ((owner_broker, "dispatch", owner_broker.SCHEMA),
                    (bridge_daemon, "worker.dispatch", bridge_daemon.SCHEMA)):
                frame = json.dumps(dict(schema_version=schema, action=action, auth=auth, params=params)).encode()
                client = mock.Mock(side_effect=AssertionError("network must not be reached"))
                kwargs = {"plane": "owner"} if module is bridge_daemon else {}
                result = module.handle_request(frame, path=self.path, client_factory=client, **kwargs)
                self.assertEqual(result["error_code"], expected)
                client.assert_not_called()

    def test_alert_one_shot_signed_and_offline_safe(self):
        with mock.patch.dict(os.environ, {"COCODB_BREAKER_THRESHOLD": "1"}):
            self.failure()
        key = Path(self.temp.name) / "key"
        key.write_bytes(b"k" * 32)
        with mock.patch.dict(os.environ, {"COCODB_HMAC_KEY_FILE": str(key), "COCODB_GH": "fake"}), \
             mock.patch.object(message, "gh_send", return_value="123") as send:
            for _ in range(2):
                breaker.alert_trip(self.path, "owner_hook:agy", "s", TASK, "owner", 1, 5, "safe")
            self.assertEqual(send.call_count, 1)
            self.assertTrue(message.verify(send.call_args.args[2])["valid"])
        self.failure(subject="offline")
        with mock.patch.object(message, "send", side_effect=OSError("offline")):
            breaker.alert_trip(self.path, "owner_hook:agy", "offline", TASK, "owner", 1, 5, "safe")
        self.assertFalse(breaker.mark_alerted(self.path, "owner_hook:agy", "offline"))

    def test_daemon_client_backoff_is_opt_in_and_capped(self):
        with mock.patch.dict(os.environ, {"COCODB_HOOK_DAEMON_RETRY_SLEEP": "1", "TMPDIR": self.temp.name}), \
             mock.patch.object(tempfile, "gettempdir", return_value=self.temp.name), \
             mock.patch.object(owner_hook.time, "sleep") as sleep:
            for _ in range(5):
                owner_hook._daemon_backoff()
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 4, 5, 5])

    def test_daemon_unreachable_and_missing_identity_fail_closed(self):
        self.seed_owner()
        with mock.patch.dict(os.environ, {"COCODB_OWNER_BROKER_SOCKET": "missing.sock", "COCODB_BRIDGE_DAEMON_MODE": "1"}), \
             mock.patch.object(owner_hook.daemon_client, "send", side_effect=owner_hook.daemon_client.DaemonUnavailableError("offline")):
            result = owner_hook.decide(self.payload())
            self.assertEqual(result["terminationBehavior"], "terminate")
            self.assertTrue(result["injectSteps"][0]["errorMessage"]["userMessage"].startswith(gate.HOOK_BLOCK_MARKER + " "))
            os.environ.pop("COCODB_OWNER_TASK_REF")
            self.assertIsNotNone(owner_hook.decide(self.payload()))

    def test_real_hook_main_sleeps_only_to_cap_for_both_wire_formats(self):
        self.seed_owner()
        for runtime, event in (("agy", "PreInvocation"), ("claude", "UserPromptSubmit")):
            with self.subTest(runtime=runtime):
                scope, subject = self.subject(runtime, event)
                with journal.transaction(self.path) as conn:
                    conn.execute("UPDATE owner_instances SET runtime=?", (runtime,))
                breaker.record_failure(self.path, scope, subject, TASK, "temporary")
                with mock.patch.object(owner_hook.sys, "stdin", io.StringIO(json.dumps(self.payload(runtime, event)))), \
                     mock.patch.object(owner_hook.sys, "stdout", io.StringIO()), \
                     mock.patch.object(owner_hook.time, "sleep") as sleep, \
                     mock.patch.dict(os.environ, {"COCODB_HOOK_BACKOFF_SLEEP_CAP": "0.25"}):
                    self.assertEqual(owner_hook.main(), 0)
                    sleep.assert_called_once_with(0.25)

    def test_alert_claim_is_atomic_across_concurrent_callers(self):
        from concurrent.futures import ThreadPoolExecutor
        self.failure()
        with ThreadPoolExecutor(max_workers=4) as pool:
            winners = list(pool.map(lambda _: breaker.mark_alerted(self.path, "owner_hook:agy", "s"), range(8)))
        self.assertEqual(sum(winners), 1)

    def test_relay_socket_wait_has_deadline_and_capped_backoff(self):
        relay = worker_container.UnixSocketRelay("unused", "unused", "unused")
        now = [0.0]
        waits = []
        def advance(delay):
            waits.append(delay)
            now[0] += delay
        with mock.patch.object(worker_container, "_resolve_container_sock", return_value=None), \
             mock.patch.object(worker_container.time, "monotonic", side_effect=lambda: now[0]), \
             mock.patch.object(relay.stop_event, "wait", side_effect=advance), \
             mock.patch.dict(os.environ, {"COCODB_RELAY_CONNECT_TIMEOUT": "2"}):
            relay._run()
        self.assertEqual(waits[:4], [0.05, 0.1, 0.2, 0.4])
        self.assertLessEqual(max(waits), 0.5)
        self.assertEqual(now[0], 2.0)

    def test_controlled_prompt_allow_clears_failure(self):
        self.seed_owner("claude")
        with journal.transaction(self.path) as conn:
            row = owner._input(conn, TASK, 1, None, None, {"input_id": "i", "source": "control",
                "source_event_id": "e", "text": "go", "payload_sha256": hashlib.sha256(b"go").hexdigest()}, False)
        scope, subject = self.subject("claude", "UserPromptSubmit")
        breaker.record_failure(self.path, scope, subject, TASK, "temporary", now=0)
        payload = self.payload("claude", "UserPromptSubmit")
        payload["prompt"] = "cocodb-owner-input:" + row["local_id"] + "\ngo"
        self.assertIsNone(owner_hook.decide(payload))
        self.assertEqual(breaker.check(self.path, scope, subject)["consecutive_failures"], 0)

    def test_owner_start_new_epoch_clears_all_breakers(self):
        from test_owner_e3 import FakeHapi, resolution, start_input
        self.failure()
        self.failure(scope="worker_dispatch")
        result = owner.start(self.path, start_input(task_ref=TASK), FakeHapi(), resolution)
        self.assertEqual(result["status"], "created")
        with journal.connect(self.path) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM circuit_breakers").fetchone()[0], 0)

    def test_failed_quota_drain_keeps_claim_until_retry_interval(self):
        from bridge import task_lifecycle
        task_lifecycle.observe(self.path, TASK, 'open')
        request = json.dumps({"task_ref": TASK})
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO owner_quota_queue VALUES (?,?,'reason',1,NULL,'claude')", (TASK, request))
        for raises in (False, True):
            with self.subTest(raises=raises):
                with journal.transaction(self.path) as conn:
                    conn.execute("UPDATE owner_quota_queue SET draining_at=NULL")
                with mock.patch.object(owner, "quota_status", return_value={"exhausted": False}), \
                     mock.patch.object(owner_hook.quota, "evaluate_quota", return_value={}), \
                     mock.patch.object(owner_hook.quota, "evaluate_agy_quota", return_value={}), \
                     mock.patch.object(owner, "start", side_effect=RuntimeError("offline") if raises else None,
                                       return_value={"status": "failed", "error_code": "spawn_failed"}) as start:
                    if raises:
                        # ⑤-B releases the exact claim on exceptions, so the
                        # next drain may retry immediately and propagate its error.
                        for attempt in (1, 2):
                            with self.assertRaisesRegex(RuntimeError, '^offline$'):
                                owner.drain_quota_queue(self.path, client=mock.Mock())
                            self.assertEqual(start.call_count, attempt)
                            with journal.connect(self.path) as conn:
                                self.assertIsNone(conn.execute("SELECT draining_at FROM owner_quota_queue").fetchone()[0])
                    else:
                        owner.drain_quota_queue(self.path, client=mock.Mock())
                        owner.drain_quota_queue(self.path, client=mock.Mock())
                        self.assertEqual(start.call_count, 1)
                        with journal.connect(self.path) as conn:
                            self.assertIsNotNone(conn.execute("SELECT draining_at FROM owner_quota_queue").fetchone()[0])

    def test_migrations_are_additive_and_idempotent(self):
        self.seed_owner()
        with journal.transaction(self.path) as conn:
            conn.execute("INSERT INTO operations (operation_id,slot_id,task_ref,work_item_id,attempt_no,state,request_fingerprint,machine_id,created_at,updated_at) VALUES ('worker','slot',?,'work',1,'completed','hash','machine',1,1)", (TASK,))
            conn.execute("INSERT INTO worktree_leases (lease_id,repo_id,repo,worktree_path,branch,task_ref,work_item_id,actor_kind,owner_epoch,status,created_at,updated_at) VALUES ('lease','repo','org/repo','/work','feature',?,'work','worker',1,'active',1,1)", (TASK,))
            conn.execute("INSERT INTO claude_usage_ledger VALUES ('claude','msg',?,'managed_owner','opus',1,2,3,4,5,1)", (TASK,))
            conn.execute("INSERT INTO agy_usage_ledger VALUES ('agy','msg',?,'neon',1,2,3,4,10,1)", (TASK,))
            conn.execute("INSERT INTO claude_quota_signals VALUES ('operator',50,100,0,1,'note')")
            conn.execute("INSERT INTO agy_quota_signals VALUES ('operator',50,100,0,1,'note')")
            conn.execute("INSERT INTO owner_quota_queue VALUES (?,'{}','reason',1,NULL,'agy')", (TASK,))
        for version in (12, 13, 14, 15, 16):
            with self.subTest(version=version):
                with journal.transaction(self.path) as conn:
                    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name!='circuit_breakers'")]
                    before = {table: [tuple(r) for r in conn.execute(f'SELECT * FROM {table}')] for table in tables}
                    conn.execute("DROP TABLE circuit_breakers")
                    conn.execute(f"PRAGMA user_version={version}")
                for _ in range(2):
                    with journal.connect(self.path, write=True) as conn:
                        self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], journal.SCHEMA_VERSION)
                        for table, rows in before.items():
                            self.assertEqual([tuple(r) for r in conn.execute(f'SELECT * FROM {table}')], rows)
                        self.assertIsNotNone(conn.execute("SELECT name FROM sqlite_master WHERE name='circuit_breakers_task'").fetchone())


if __name__ == "__main__":
    unittest.main()
