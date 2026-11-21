"""Claude hooks for a managed Owner. Direct prompts are preserved and blocked."""

import hashlib
import json
import os
import sys
import uuid

from bridge import daemon_client, gate, journal, owner


def decide(payload):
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
        except daemon_client.DaemonUnavailableError:
            return gate.block(event, daemon_client.UNAVAILABLE)
        except (ValueError, KeyError):
            return gate.block(event, "受管 Owner 身份或 journal 不可用")
    path = journal.journal_path()
    task_ref = os.environ.get("COCODB_OWNER_TASK_REF")
    session = os.environ.get("HAPI_SESSION_ID")
    if not task_ref or not session:
        return None  # ordinary direct Claude sessions retain HAPI behavior
    event = payload.get("hook_event_name")
    native = payload.get("session_id")
    try:
        actor = owner.require_owner(path, task_ref, "hook", native=None)
        if event == "SessionStart":
            owner.bind_native(path, {"task_ref": task_ref, "hapi_session_id": session,
                                    "native_session_id": native,
                                    "owner_epoch": actor["owner_epoch"]})
            return None
        if not native:
            return gate.block(event, "受管 Owner native session 未绑定")
        owner.require_owner(path, task_ref, "hook", native=native)
        if event == "UserPromptSubmit":
            prompt = payload.get("prompt", "")
            if not isinstance(prompt, str):
                return gate.block(event, "Owner 输入格式错误")
            if prompt.startswith("cocodb-owner-bootstrap:"):
                return gate.block(event, "Owner 身份已绑定，等待受控输入")
            if prompt.startswith("cocodb-owner-input:"):
                local = prompt.split("\n", 1)[0].removeprefix("cocodb-owner-input:")
                with journal.connect(path) as conn:
                    row = conn.execute("SELECT input_id FROM owner_inputs WHERE task_ref=? AND local_id=?",
                                       (task_ref, local)).fetchone()
                if row:
                    with journal.transaction(path) as conn:
                        if journal.root_held(conn, task_ref):
                            conn.execute("UPDATE owner_inputs SET state='held' WHERE task_ref=? AND local_id=?",
                                         (task_ref, local))
                            return gate.block(event, f"任务已 park，消息已保存为 held input ID {row[0]}")
                    return gate.decide(payload)
            # HAPI v0.34.5 direct message ID is not in this hook payload. Preserve
            # the exact text and block execution until the controlled route handles it.
            with journal.transaction(path) as conn:
                slot = conn.execute("SELECT owner_epoch FROM owner_slots WHERE task_ref=?",
                                    (task_ref,)).fetchone()
                identity = uuid.uuid4().hex
                held = journal.root_held(conn, task_ref)
                row = owner._input(conn, task_ref, slot[0], None, None, {
                    "input_id": "hapi:" + identity, "source": "hapi",
                    "source_event_id": identity, "text": prompt,
                    "payload_sha256": hashlib.sha256(prompt.encode()).hexdigest()}, True)
            return gate.block(event, f"受管 Owner direct 输入已保存为 held input ID {row['input_id']}；请通过受控入口继续")
        if event == "PreToolUse":
            with journal.connect(path) as conn:
                slot = conn.execute("SELECT status FROM owner_slots WHERE task_ref=?", (task_ref,)).fetchone()
                if not slot or slot[0] != "ready":
                    return gate.block(event, "Owner 尚未 ready，禁止工具调用")
            return gate.decide(payload)
        return None
    except Exception as exc:
        print("owner hook: " + type(exc).__name__, file=sys.stderr)
        if event in ("UserPromptSubmit", "PreToolUse"):
            return gate.block(event, "受管 Owner 身份或 journal 不可用")
        return None


def main():
    try:
        payload = json.load(sys.stdin)
        result = decide(payload)
        if result is not None:
            print(json.dumps(result, ensure_ascii=False))
        return 0
    except Exception:
        print(json.dumps(gate.block("UserPromptSubmit", "Owner hook 不可用"), ensure_ascii=False))
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
