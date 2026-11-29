"""Managed Claude and agy Owner hooks with durable retry protection."""

import hashlib
import json
import os
import sys
import time
import uuid

from bridge import breaker, daemon_client, gate, journal, journal_guard, owner, quota


def _failure_reason(exc):
    if isinstance(exc, daemon_client.DaemonUnavailableError):
        return daemon_client.UNAVAILABLE
    if isinstance(exc, ValueError):
        code = str(exc)
        if code == 'owner_held':
            detail = owner.safe_held_detail(getattr(exc, 'error_detail', None) or getattr(exc, 'detail', None))
            return '受管 Owner 当前处于挂起状态（owner_held' + (': ' + detail if detail else '') + '）'
        messages = {'stale_owner': '受管 Owner 会话已过期或被替换',
                    'owner_not_ready': '受管 Owner 尚未就绪',
                    'owner_native_unbound': '受管 Owner 尚未绑定原生会话',
                    'owner_bootstrap_unverified': '受管 Owner 初始化证据不匹配',
                    'owner_environment_probe_failed': '受管 Owner 环境探针未通过',
                    'owner_credential_invalid': '受管 Owner 身份凭据无效',
                    'owner_credential_required': '受管 Owner 缺少身份凭据',
                    'secondary_owner_forbidden': '副 Owner 无权执行当前操作',
                    'native_session_mismatch': '受管 Owner 原生会话不匹配'}
        if code in messages:
            return f'{messages[code]}（{code}）'
    return '受管 Owner 身份或 journal 不可用'


def _brief_prompt(path, actor, native, local, prompt):
    """Native admission is a CAS on the brief, not an HAPI POST receipt."""
    event = 'UserPromptSubmit'
    with journal.transaction(path) as conn:
        row = conn.execute('SELECT * FROM owner_inputs WHERE local_id=?', (local,)).fetchone()
        if (not row or not owner._brief_input(row) or
                (row['task_ref'], row['owner_epoch'], row['slot_role']) !=
                (actor['task_ref'], actor['owner_epoch'], actor['slot_role'])):
            return gate.block(event, 'assignment brief fence mismatch')
        if owner._brief_invoked(row) or row['state'] in ('invoked', 'turn_ended'):
            return gate.block(event, 'assignment brief already invoked')
        if (row['state'] not in ('unknown', 'queued') or
                prompt != 'cocodb-owner-input:' + local + '\n' + row['text'] or
                hashlib.sha256(row['text'].encode()).hexdigest() != row['payload_sha256']):
            return gate.block(event, 'assignment brief is not a claimed input')
        try:
            # The ordinary gate checks the journal registry and hold. Recheck
            # those and the full instance/assignment fence in the same write
            # transaction as the one-shot native admission. A held claimed
            # brief must never be copied into the generic held-input queue.
            journal_guard.verify(path, conn)
            slot, _ = owner._brief_context(conn, row)
            journal.require_caller(conn, actor, row['task_ref'], 'hook')
            if slot['current_native_session_id'] != native:
                raise ValueError('native_session_mismatch')
        except ValueError as exc:
            owner._delivery_blocked(conn, row, str(exc))
            return gate.block(event, 'assignment brief blocked: ' + str(exc))
        if not conn.execute("UPDATE owner_inputs SET state='invoked',invoked_at=? WHERE " + owner.DELIVERY_KEY +
                            " AND state IN ('unknown','queued') AND invoked_at IS NULL",
                            (time.time(), *owner._delivery_key(row))).rowcount:
            return gate.block(event, 'assignment brief already invoked')
        quota._reset_turn(conn, actor['hapi_session_id'], local)
        owner._event(conn, row['task_ref'], row['owner_epoch'], 'invoked', row['input_id'], row['assignment_id'],
                     {'state': 'invoked', 'local_id': local, 'evidence': 'native_hook'})
    return None


def _decide_unprotected(payload):
    if os.environ.get("COCODB_OWNER_BROKER_SOCKET") and (
            not os.environ.get("COCODB_JOURNAL") or
            os.environ.get("COCODB_BRIDGE_DAEMON_MODE") == "1"):
        event = payload.get("hook_event_name", "")
        actions = {"SessionStart": "session_start", "UserPromptSubmit": "user_prompt_submit",
                   "PreToolUse": "pre_tool_use"}
        if event not in actions:
            return None
        try:
            return daemon_client.result(daemon_client.send(
                os.environ["COCODB_OWNER_BROKER_SOCKET"], "hook." + actions[event],
                {"payload": payload}, auth=daemon_client.owner_auth_from_env(), timeout=10))
        except daemon_client.DaemonUnavailableError as exc:
            if event == "SessionStart":
                # Advisory only: the slot stays unbound; prompts and tools enforce identity.
                print("owner hook: " + type(exc).__name__, file=sys.stderr)
                return None
            _daemon_backoff()
            return gate.block(event, daemon_client.UNAVAILABLE)
        except (ValueError, KeyError) as exc:
            if event == "SessionStart":
                print("owner hook: " + type(exc).__name__, file=sys.stderr)
                return None
            return gate.block(event, _failure_reason(exc))
    path = journal.journal_path()
    task_ref = os.environ.get("COCODB_OWNER_TASK_REF")
    session = os.environ.get("HAPI_SESSION_ID")
    if not task_ref or not session:
        return None  # ordinary direct Claude sessions retain HAPI behavior
    event = payload.get("hook_event_name")
    native = payload.get("session_id")
    actor = owner.require_owner(path, task_ref, "hook", native=None)
    if event == "SessionStart":
        try:
            owner.bind_native(path, {"task_ref": task_ref, "hapi_session_id": session,
                                    "native_session_id": native,
                                    "owner_epoch": actor["owner_epoch"]})
            with journal.transaction(path) as conn:
                conn.execute(
                    "DELETE FROM circuit_breakers WHERE task_ref=? AND subject_key LIKE ? "
                    "AND tripped_at IS NULL",
                    (task_ref, f"{task_ref}:{actor['slot_role']}:{actor['owner_epoch']}:%"),
                )
        except ValueError as exc:
            if "hookEventName" not in payload or str(exc) != "agy_native_not_ready":
                raise
            # ACP publishes the native ID after session/new returns; the
            # bootstrap PreInvocation performs the authoritative bind.
        return None
    if not native:
        raise ValueError("owner_native_unbound")
    if event == "UserPromptSubmit" and not actor["native_session_id"]:
        prompt = payload.get("prompt")
        if prompt is None and payload.get("hookEventName") != "PreInvocation":
            raise ValueError("owner_native_unbound")
        owner.bind_bootstrap(path, actor, native, prompt)
        # Initialization is not a business invocation, even on a valid bind.
        return gate.block(event, "Owner 身份已绑定，等待受控输入")
    owner.require_owner(path, task_ref, "hook", native=native)
    if event == "UserPromptSubmit":
        prompt = payload.get("prompt")
        if prompt is None and "hookEventName" in payload:
            prompt = owner.controlled_agy_prompt(path, task_ref, session, actor)
        if prompt is None:
            prompt = ""
        if not isinstance(prompt, str):
            return gate.block(event, "Owner 输入格式错误")
        if prompt.startswith("cocodb-owner-bootstrap:"):
            return gate.block(event, "Owner 身份已绑定，等待受控输入")
        if prompt.startswith("cocodb-owner-input:"):
            local = prompt.split("\n", 1)[0].removeprefix("cocodb-owner-input:")
            with journal.connect(path) as conn:
                row = conn.execute("SELECT * FROM owner_inputs WHERE task_ref=? AND local_id=? AND owner_epoch=? AND slot_role=?",
                                   (task_ref, local, actor["owner_epoch"], actor["slot_role"])).fetchone()
                # Recognize stale briefs for a terminal fence refusal, without
                # making an out-of-scope row eligible for ordinary admission.
                brief_row = row if row is not None else conn.execute(
                    "SELECT * FROM owner_inputs WHERE local_id=? AND " + owner.BRIEF_INPUT_SQL, (local,)).fetchone()
            if brief_row and owner._brief_input(brief_row):
                return _brief_prompt(path, actor, native, local, prompt)
            if row and row["state"] in ("accepted", "queued", "unknown", "held", "invoked"):
                with journal.transaction(path) as conn:
                    if journal.root_held(conn, task_ref):
                        conn.execute("UPDATE owner_inputs SET state='held' WHERE task_ref=? AND local_id=? AND invoked_at IS NULL",
                                     (task_ref, local))
                        return gate.block(event, f"任务已 park，消息已保存为 held input ID {row[0]}")
                    conn.execute("UPDATE owner_inputs SET state='invoked',invoked_at=COALESCE(invoked_at,?) WHERE id=?", (time.time(), row["id"]))
                quota.reset_turn(path, session, local)
                return gate.decide(payload)
        if owner.accept_worker_prompt(path, actor, prompt):
            quota.reset_turn(path, session, payload.get("prompt_id"))
            return gate.decide(payload)
        # HAPI v0.34.5 direct message ID is not in this hook payload. Preserve
        # the exact text and block execution until the controlled route handles it.
        with journal.transaction(path) as conn:
            slot = owner._slot(conn, task_ref, actor["slot_role"])
            identity = uuid.uuid4().hex
            held = journal.root_held(conn, task_ref)
            row = owner._input(conn, task_ref, slot["owner_epoch"], None, None, {
                "input_id": "hapi:" + identity, "source": "hapi",
                "source_event_id": identity, "text": prompt,
                "payload_sha256": hashlib.sha256(prompt.encode()).hexdigest()}, True, actor["slot_role"])
        return gate.block(event, f"受管 Owner direct 输入已保存为 held input ID {row['input_id']}；请通过受控入口继续")
    if event == "PreToolUse":
        with journal.connect(path) as conn:
            slot = owner._slot(conn, task_ref, actor["slot_role"])
            if journal.root_held(conn, task_ref):
                return gate.block(event, "任务已 park，等待 continue")
            if not slot or slot["status"] != "ready":
                raise ValueError("owner_not_ready")
        return gate.decide(payload) or quota.tool_decision(path, actor, payload)
    return None


def _daemon_backoff():
    if os.environ.get("COCODB_HOOK_DAEMON_RETRY_SLEEP") != "1":
        return
    import tempfile
    import fcntl
    identity = os.environ.get("COCODB_OWNER_BROKER_SOCKET", "") + ":" + os.environ.get("HAPI_SESSION_ID", "")
    name = "cocodb-hook-retry-" + hashlib.sha256(identity.encode()).hexdigest()
    delay = 1.0
    try:
        fd = os.open(os.path.join(tempfile.gettempdir(), name),
                     os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "r+") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            try:
                previous = json.load(stream)
                if time.time() - previous["at"] < 30:
                    delay = min(5.0, max(1.0, previous["delay"] * 2))
            except (ValueError, KeyError, TypeError):
                pass
            stream.seek(0)
            stream.truncate()
            json.dump({"at": time.time(), "delay": delay}, stream)
    except OSError:
        pass
    time.sleep(delay)


def _decide(payload):
    remote = os.environ.get("COCODB_OWNER_BROKER_SOCKET") and (
        not os.environ.get("COCODB_JOURNAL") or os.environ.get("COCODB_BRIDGE_DAEMON_MODE") == "1")
    event = payload.get("hook_event_name", "")
    task_ref, session = os.environ.get("COCODB_OWNER_TASK_REF"), os.environ.get("HAPI_SESSION_ID")
    if not remote and (not task_ref or not session):
        return None
    if remote or event not in ("UserPromptSubmit", "PreToolUse"):
        try:
            return _decide_unprotected(payload)
        except Exception as exc:
            print("owner hook: " + type(exc).__name__, file=sys.stderr)
            return gate.block(event, _failure_reason(exc)) if event in ("UserPromptSubmit", "PreToolUse") else None
    scope = subject = None
    parked = False
    try:
        path = journal.journal_path()
        with journal.connect(path) as conn:
            instance = conn.execute("SELECT * FROM owner_instances WHERE hapi_session_id=?", (session,)).fetchone()
            role = instance["slot_role"] if instance else "owner"
            epoch = int(os.environ.get("COCODB_OWNER_EPOCH", instance["owner_epoch"] if instance else 0))
            runtime = instance["runtime"] if instance else "agy" if "hookEventName" in payload else "claude"
            parked = journal.root_held(conn, task_ref)
        scope = f"owner_hook:{runtime}"
        original_event = payload.get("hookEventName", event)
        subject = f"{task_ref}:{role}:{epoch}:{original_event}"
        state = breaker.check(path, scope, subject)
        if state["state"] == "open":
            return gate.block(event, "circuit breaker is open; Owner slot held，等待 continue 或替换 Owner")
        if state["state"] == "backoff":
            return gate.block(event, f"circuit breaker backoff; retry_after={state['retry_after']:.3f} seconds")
        with journal.connect(path) as conn:
            slot = owner._slot(conn, task_ref, role)
            tripped = conn.execute("SELECT 1 FROM circuit_breakers WHERE task_ref=? AND tripped_at IS NOT NULL", (task_ref,)).fetchone()
            if slot and slot["owner_epoch"] == epoch and slot["status"] == "held" and tripped:
                return gate.block(event, "circuit breaker is open; Owner slot held")
        result = _decide_unprotected(payload)
        if result is None or result.get("systemMessage") or result.get("hookSpecificOutput", {}).get("additionalContext"):
            breaker.record_success(path, scope, subject)
        return result
    except Exception as exc:
        print("owner hook: " + type(exc).__name__, file=sys.stderr)
        if scope and subject and not parked:
            try:
                reason = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
                state = breaker.record_failure(path, scope, subject, task_ref, reason)
                if state["just_tripped"]:
                    breaker.trip_owner(path, scope, subject, task_ref, role, epoch, state, reason, session)
                    return gate.block(event, "circuit breaker is open; Owner slot held")
            except Exception as breaker_exc:
                print("owner hook breaker: " + type(breaker_exc).__name__, file=sys.stderr)
        return gate.block(event, _failure_reason(exc))


def main():
    try:
        payload = json.load(sys.stdin)
        result = decide(payload)
        if result is not None:
            reason = result.get("reason", "") or result.get("hookSpecificOutput", {}).get("permissionDecisionReason", "")
            if not reason and result.get("injectSteps"):
                reason = result["injectSteps"][0].get("errorMessage", {}).get("userMessage", "")
            if "retry_after=" in reason:
                try:
                    retry = float(reason.split("retry_after=", 1)[1].split()[0])
                    cap = breaker._number("COCODB_HOOK_BACKOFF_SLEEP_CAP", 2.0, 0.0, 5.0)
                    time.sleep(min(retry, cap))
                except (ValueError, IndexError):
                    pass
            print(json.dumps(result, ensure_ascii=False))
        return 0
    except Exception:
        print(json.dumps(gate.block("UserPromptSubmit", "Owner hook 不可用"), ensure_ascii=False))
        return 0

def decide(payload):
    normalized = gate.normalize_payload(payload)
    result = _decide(normalized)
    return gate.adapt_result(payload, result)


if __name__ == "__main__":
    raise SystemExit(main())
