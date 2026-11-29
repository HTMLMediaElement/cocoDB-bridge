"""Claude command-hook decision logic."""

import json
import os
import sys

from bridge import daemon_client, journal, journal_guard

READ_ONLY = {"Read", "Grep", "Glob", "LS", "TodoWrite", "WebSearch", "WebFetch", "read_file", "search_web"}
HOOK_BLOCK_MARKER = "[cocodb-hook-block]"


def _block_reason(reason):
    # Preserve already-marked reasons, including the existing warning prefix.
    if reason.lstrip("⚠\ufe0f \t\r\n").startswith(HOOK_BLOCK_MARKER):
        return reason
    return f"{HOOK_BLOCK_MARKER} {reason}"

def normalize_payload(payload):
    result = dict(payload)
    if "hookEventName" in payload:
        event = payload["hookEventName"]
        result["hook_event_name"] = "UserPromptSubmit" if event == "PreInvocation" else event
        result["session_id"] = payload.get("conversationId", payload.get("session_id", ""))
        tool_call = payload.get("toolCall") if isinstance(payload.get("toolCall"), dict) else {}
        result["tool_name"] = tool_call.get("name") or payload.get("toolName", payload.get("tool_name", ""))
        args = tool_call.get("args")
        if isinstance(args, dict) and payload.get("tool_input") is None:
            normalized_input = dict(args)
            if "CommandLine" in args and "command" not in normalized_input:
                normalized_input["command"] = args["CommandLine"]
            result["tool_input"] = normalized_input
    tool_names = {'run_command': 'Bash', 'read_file': 'Read', 'write_file': 'Write',
                  'edit_file': 'Edit', 'search_web': 'WebSearch'}
    result['tool_name'] = tool_names.get(result.get('tool_name'), result.get('tool_name', ''))
    args = result.get('tool_input')
    if isinstance(args, dict):
        args = dict(args)
        for source, target in (('CommandLine', 'command'), ('Path', 'file_path')):
            if source in args and target not in args:
                args[target] = args[source]
        result['tool_input'] = args
    return result


def adapt_result(payload, result):
    if result is None:
        return result
    # A broker may already have adapted the result. Preserve the full reason
    # and make the marker idempotent across both hook wire formats.
    detail = result.get("hookSpecificOutput", {})
    if result.get("terminationBehavior") == "terminate":
        for step in result.get("injectSteps", []):
            error = step.get("errorMessage", {})
            if isinstance(error.get("userMessage"), str):
                error["userMessage"] = _block_reason(error["userMessage"])
    elif result.get("decision") in ("block", "deny"):
        result["reason"] = _block_reason(result.get("reason") or "Owner invocation blocked")
    elif detail.get("permissionDecision") == "deny":
        detail["permissionDecisionReason"] = _block_reason(detail.get("permissionDecisionReason") or "Owner invocation blocked")
    if "hookEventName" not in payload:
        return result
    event = payload.get("hookEventName")
    if "terminationBehavior" in result or result.get("decision") == "deny":
        return result
    if detail.get('additionalContext') or result.get('systemMessage'):
        return result
    reason = _block_reason(result.get("reason") or detail.get("permissionDecisionReason") or "Owner invocation blocked")
    if event == "PreToolUse":
        return {"decision": "deny", "reason": reason}
    return {"terminationBehavior": "terminate", "injectSteps": [{"errorMessage": {"userMessage": reason}}]}


def denied_tool(tool):
    """Fail closed: while held, only known read-only tools (plus the env allowlist) run."""
    if not isinstance(tool, str) or not tool:
        return True
    allowed = {name.strip() for name in os.environ.get("COCODB_READONLY_TOOLS", "").split(",") if name.strip()}
    return tool not in READ_ONLY and tool not in allowed

def block(event, reason):
    reason = _block_reason(reason)
    if event == "PreToolUse":
        return {"hookSpecificOutput": {"hookEventName": "PreToolUse",
                "permissionDecision": "deny", "permissionDecisionReason": reason}}
    return {"decision": "block", "reason": reason}

def _decide(payload):
    event = payload.get("hook_event_name", "")
    if os.environ.get("COCODB_RUNNER_BROKER_SOCKET"):
        try:
            return daemon_client.result(daemon_client.send(
                os.environ["COCODB_RUNNER_BROKER_SOCKET"], "gate.decide", {"payload": payload},
                timeout=10))
        except daemon_client.DaemonUnavailableError:
            from bridge.sandbox import inside_worktree_roots
            target_cwd = payload.get("cwd") if isinstance(payload.get("cwd"), str) and payload.get("cwd") else os.getcwd()
            if os.environ.get("COCODB_WORKER_CREDENTIAL") or os.environ.get("COCODB_OWNER_CREDENTIAL") or inside_worktree_roots(
                    os.environ.get("COCODB_SESSION_SANDBOX_CONFIG"), target_cwd):
                return block(event, daemon_client.UNAVAILABLE)
            return None
        except ValueError:
            return block(event, "cocodb-core bridge daemon rejected gate request")
    session_id = payload.get("session_id", "")
    if not session_id:
        print("hold gate: missing Claude session_id; allowing unknown session", file=sys.stderr)
        return None
    try:
        path = journal.journal_path()
        with journal.connect(path) as conn:
            journal_guard.verify(path, conn)
            if event in ('UserPromptSubmit', 'PreToolUse') and journal.context_fenced(conn, session_id):
                return block(event, "Opus 上下文换代：此代会话已移交，禁止继续执行")
            binding, hold = journal.binding_and_hold(conn, session_id)
            if "hookEventName" in payload and binding and binding["mode"] == "managed" and binding["work_item_id"] in ("owner", "secondary_owner"):
                slot = conn.execute(f"SELECT * FROM {journal.slot_table(binding['work_item_id'])} WHERE task_ref=?", (binding["task_ref"],)).fetchone()
                if slot and (slot["owner_epoch"] != binding["owner_epoch"] or slot["current_native_session_id"] != session_id):
                    return block(event, "stale owner epoch")
            if binding and binding["mode"] == "managed" and journal.is_stale(conn, binding):
                if "hookEventName" in payload:
                    return block(event, "stale owner epoch")
                print(f"hold gate: session owner_epoch {binding['owner_epoch']} is stale; "
                      "not the current managed session", file=sys.stderr)
            if not binding or binding["mode"] != "managed" or not hold or not hold["held"]:
                return None
            if event == "UserPromptSubmit":
                try:
                    prompt = payload.get("prompt", "")
                    if not isinstance(prompt, str):
                        raise ValueError("prompt must be string")
                    with journal.connect(path, writable=True) as writer:
                        input_id = journal.record_input(writer, binding, event, prompt,
                                                        hold["control_seq"])
                    if input_id is None:
                        return None
                    return block(event, f"任务已 park，消息已入账 id={input_id}，等待 continue")
                except Exception as exc:
                    print(f"hold gate: input journal failed: {exc}", file=sys.stderr)
                    return block(event, "任务已 park，但消息入账失败；等待 continue 后人工核对")
            if event == "PreToolUse" and denied_tool(payload.get("tool_name", "")):
                return block(event, "任务已 park，禁止执行会改状态的工具，等待 continue")
            return None
    except Exception as exc:
        print(f"hold gate: journal unavailable: {exc}", file=sys.stderr)
        try:
            known = journal.was_managed(journal.journal_path(), session_id)
            if record := journal_guard.read_registry():
                known |= journal.was_managed(record["path"], session_id)
        except Exception as marker_exc:
            print(f"hold gate: managed index unavailable: {marker_exc}", file=sys.stderr)
            known = True
        if known and (event == "UserPromptSubmit" or
                      (event == "PreToolUse" and denied_tool(payload.get("tool_name", "")))):
            return block(event, "托管会话状态不可读取，已阻断；等待 journal 恢复")
        return None

def main():
    try:
        payload = json.load(sys.stdin)
        if not isinstance(payload, dict):
            raise ValueError("hook JSON must be object")
    except (ValueError, json.JSONDecodeError) as exc:
        print(f"hold gate: invalid hook JSON: {exc}", file=sys.stderr)
        return 0
    result = decide(payload)
    if result is not None:
        print(json.dumps(result, ensure_ascii=False))
    return 0


def decide(payload):
    normalized = normalize_payload(payload)
    result = _decide(normalized)
    return adapt_result(payload, result)


if __name__ == "__main__":
    raise SystemExit(main())
