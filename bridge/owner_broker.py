"""Narrow host-side AF_UNIX broker for authenticated Owner HAPI operations."""

import argparse
import json
import os
from pathlib import Path
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time

from bridge import autoreg, breaker, cli, hapi, journal, owner, tool_roles

SCHEMA = "owner-broker/v1"
MAX_REQUEST_BYTES = 65536
SOCKET_TIMEOUT = 30
PROCESS_TIMEOUT = 60
ACTIONS = {"dispatch", "inspect", "reconcile"}
DISPATCH_REQUIRED = {"work_item", "dir", "prompt", "contract_revision", "role"}
DISPATCH_OPTIONAL = {"machine", "tier", "agent", "model", "permission_mode", "session_name", "retry_operation_id"}


class BrokerError(ValueError):
    pass


class BrokerTimeout(BaseException):
    pass


def _object(value, fields, required=()):
    if not isinstance(value, dict) or not set(required) <= value.keys() or set(value) - fields:
        raise BrokerError("invalid_request")
    return value


def _string(value):
    return isinstance(value, str) and bool(value.strip())


def _token():
    token = os.environ.get("HAPI_ACCESS_TOKEN") or os.environ.get("CLI_API_TOKEN")
    if not token:
        path = os.environ.get("COCODB_HAPI_TOKEN_FILE", str(Path.home() / ".hapi/settings.json"))
        try:
            token = json.loads(Path(path).read_text(encoding="utf-8"))["cliApiToken"]
        except (OSError, ValueError, KeyError, TypeError):
            raise BrokerError("hapi_token_unavailable") from None
    if not _string(token):
        raise BrokerError("hapi_token_unavailable")
    return token


def _hapi_timeout():
    raw = os.environ.get("COCODB_BROKER_HAPI_TIMEOUT", "45")
    try:
        value = float(raw)
    except ValueError:
        return 45.0
    return max(5.0, min(120.0, value))


def _client():
    token = _token()
    return hapi.Client(os.environ.get("COCODB_BROKER_HAPI_URL") or
                       os.environ.get("HAPI_PUBLIC_URL") or "http://127.0.0.1:3006",
                       token, timeout=_hapi_timeout(),
                       cli_api_token=os.environ.get("CLI_API_TOKEN") or token)


def _private_prompt(text, notice=False):
    if not _string(text):
        raise BrokerError("invalid_prompt")
    if notice:
        validate_prompt(text)
        text += "\n\n" + (Path(__file__).resolve().parents[1] /
                            "deploy/worker-notice.md").read_text(encoding="utf-8") + "\n"
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", prefix="cocodb-broker-",
                                     suffix=".md", delete=False) as stream:
        stream.write(text)
        return stream.name


def validate_prompt(text):
    try:
        limit = int(os.environ.get("COCODB_WORKER_PROMPT_MAX", "2500"))
    except ValueError:
        raise BrokerError("invalid_prompt_limit") from None
    if not _string(text) or limit < 1 or len(text) > limit:
        raise BrokerError("prompt_too_large")


def _owned_operation(path, operation_id, task_ref):
    op = journal.operation(path, operation_id)
    work_item_id = op.get("work_item_id")
    if op["task_ref"] != task_ref or work_item_id in ("owner", "secondary_owner"):
        raise BrokerError("operation_task_mismatch")
    if work_item_id:
        with journal.connect(path) as conn:
            rows = conn.execute("SELECT task_ref FROM work_items WHERE work_item_id=?",
                                (work_item_id,)).fetchall()
        if any(row[0] != task_ref for row in rows):
            raise BrokerError("operation_task_mismatch")
    return op


def _machine_id(client, requested):
    configured = os.environ.get("COCODB_BROKER_MACHINE_ID")
    if configured:
        if requested is not None and requested != configured:
            raise BrokerError("invalid_machine")
        return configured
    active = [item["id"] for item in hapi.machines(client)
              if isinstance(item, dict) and item.get("active") is True and
              _string(item.get("id"))]
    if requested is not None:
        if requested not in active:
            raise BrokerError("invalid_machine")
        return requested
    if len(active) != 1:
        raise BrokerError("machine_unavailable")
    return active[0]


def _scrub(value, secrets):
    if isinstance(value, str):
        for secret in secrets:
            if secret:
                value = value.replace(secret, "[REDACTED]")
        return value
    if isinstance(value, dict):
        return {key: _scrub(item, secrets) for key, item in value.items()}
    if isinstance(value, list):
        return [_scrub(item, secrets) for item in value]
    return value


def _claude_backend():
    directory = os.environ.get("COCODB_CLAUDE_BACKEND_DIR") or \
                "/home/cclt/soft/amdAIMcp/workspaces/cursor-claude-backend"
    try:
        result = subprocess.run([sys.executable, "-c",
                                 "import backend_choice,runtime; "
                                 "print(backend_choice.effective(runtime.ROOT))"],
                                cwd=directory, capture_output=True, text=True,
                                timeout=5, check=False)
        return result.stdout.strip() if result.returncode == 0 else "unknown"
    except (OSError, subprocess.TimeoutExpired):
        return "unknown"


def dispatch_guard(path, task_ref, params):
    work_item = params.get("work_item")
    if "retry_operation_id" in params:
        previous = _owned_operation(path, params["retry_operation_id"], task_ref)
        if previous["state"] in journal.LIVE_STATES:
            raise BrokerError("retry_requires_terminal_operation")
        work_item = previous.get("work_item_id")
    if isinstance(work_item, str):
        try:
            breaker.dispatch_guard(path, task_ref, work_item)
        except ValueError as exc:
            raise BrokerError(str(exc)) from None


def _dispatch(path, auth, params, caller, client):
    dispatch_guard(path, auth["task_ref"], params)
    if "retry_operation_id" in params:
        previous = _owned_operation(path, params["retry_operation_id"], auth["task_ref"])
        if previous["state"] in journal.LIVE_STATES:
            raise BrokerError("retry_requires_terminal_operation")
        if (params.get("work_item", previous["work_item_id"]) != previous["work_item_id"] or
                params.get("machine", previous["machine_id"]) != previous["machine_id"]):
            raise BrokerError("retry_work_item_mismatch")
        params = {"work_item": previous["work_item_id"],
                  "machine": previous["machine_id"], **params}
    else:
        previous = None
    _object(params, DISPATCH_REQUIRED | DISPATCH_OPTIONAL, DISPATCH_REQUIRED)
    for name in DISPATCH_REQUIRED - {"prompt"}:
        if not _string(params[name]):
            raise BrokerError("invalid_request")
    for name in DISPATCH_OPTIONAL:
        if name in params and not _string(params[name]):
            raise BrokerError("invalid_request")
    if params["work_item"] in ("owner", "secondary_owner"):
        raise BrokerError("invalid_work_item")
    if os.environ.get("COCODB_HAPI_DISPATCH") == "0":
        raise BrokerError("hapi_dispatch_disabled")
    validate_prompt(params["prompt"])
    if str(params.get("agent", "")).lower().startswith("cursor") and \
            os.environ.get("COCODB_HAPI_CURSOR") != "1":
        raise BrokerError("cursor_backend_disabled")
    if previous is not None:
        if previous["work_item_id"] != params["work_item"]:
            raise BrokerError("retry_work_item_mismatch")
    tier = params.get("tier") or tool_roles.default_tier(params["role"])
    evidence = owner.resolve(params["role"], tier)
    agent = {"codex": "codex", "claude": "claude", "dsh": "dsh"}.get(evidence["runtime"])
    if not agent:
        raise BrokerError("resolver_runtime_incompatible")
    if agent == "claude" and os.environ.get("COCODB_HAPI_CURSOR") != "1":
        if _claude_backend() not in ("official", "amdllm"):
            raise BrokerError("cursor_backend_disabled")
    model = (json.dumps([evidence["provider"], evidence["execution_target"]],
                        separators=(",", ":")) if agent == "dsh" else evidence["execution_target"])
    permission_mode = "yolo" if agent == "codex" else \
                      "bypassPermissions" if agent == "claude" else "default"
    machine_id = _machine_id(client, params.get("machine"))
    prompt_path = _private_prompt(params["prompt"], notice=params["role"] not in tool_roles.REGISTRY)
    try:
        result = hapi.dispatch(path, auth["task_ref"], params["work_item"],
                               machine_id, agent, model, permission_mode,
                               params["dir"], prompt_path, params["contract_revision"],
                               params["role"], client,
                               None if previous is None else previous["operation_id"],
                               params.get("session_name"), caller=caller,
                               effort=evidence["effort"], requested_tier=tier,
                               resolver_evidence=evidence)
    finally:
        Path(prompt_path).unlink(missing_ok=True)
    if result["state"] in ("running", "delivering"):
        result["project"] = cli.operation_project(path, result, status="In Progress",
                                                  waiting_on="Worker")
        result["hapi_reference"] = autoreg.worker_operation(path, result, client)
    # Link publication is best effort, like the SA wrapper's existing dispatch path.
    if caller.get("kind") != "tool" and caller.get("slot_role", "owner") == "owner" and previous is None and result["state"] in ("running", "delivering"):
        try:
            subprocess.run([str(Path(__file__).resolve().parents[1] /
                                "bin/cocodb-session-link"), params["work_item"]],
                           input=json.dumps(result), text=True, capture_output=True,
                           timeout=10, check=False)
        except (OSError, subprocess.TimeoutExpired):
            pass
    return result


def _execute(path, action, auth, params, caller, client):
    task_ref = auth["task_ref"]
    if action == "dispatch":
        return _dispatch(path, auth, params, caller, client)
    if action == "inspect":
        _object(params, {"operation_id"}, {"operation_id"})
        if not _string(params["operation_id"]):
            raise BrokerError("invalid_request")
        _owned_operation(path, params["operation_id"], task_ref)
        return hapi.inspect(path, params["operation_id"], client)
    _object(params, {"operation_id", "redeliver_prompt"}, {"operation_id"})
    if not _string(params["operation_id"]) or ("redeliver_prompt" in params and
                                                not _string(params["redeliver_prompt"])):
        raise BrokerError("invalid_request")
    _owned_operation(path, params["operation_id"], task_ref)
    if "redeliver_prompt" in params:
        if os.environ.get("COCODB_HAPI_DISPATCH") == "0":
            raise BrokerError("hapi_dispatch_disabled")
        prompt_path = _private_prompt(params["redeliver_prompt"])
        try:
            result = hapi.redeliver(path, params["operation_id"], prompt_path, client)
        finally:
            Path(prompt_path).unlink(missing_ok=True)
    else:
        result = hapi.reconcile(path, params["operation_id"], client)
    if result["state"] in ("running", "delivering"):
        result["hapi_reference"] = autoreg.worker_operation(path, result, client)
    return result


def handle_request(raw_bytes, *, path=None, client_factory=None):
    """Validate and execute one complete frame without requiring a socket bind."""
    client = None
    credential = None
    try:
        if len(raw_bytes) > MAX_REQUEST_BYTES:
            raise BrokerError("request_too_large")
        try:
            data = json.loads(raw_bytes.rstrip(b"\r\n"))
        except (ValueError, UnicodeError):
            raise BrokerError("invalid_json") from None
        _object(data, {"schema_version", "action", "auth", "params"},
                {"schema_version", "action", "auth", "params"})
        if data["schema_version"] != SCHEMA:
            raise BrokerError("invalid_schema_version")
        action = data["action"]
        if not isinstance(action, str) or action not in ACTIONS:
            raise BrokerError("unknown_action")
        auth = _object(data["auth"], {"task_ref", "owner_epoch", "hapi_session_id", "credential"},
                       {"task_ref", "owner_epoch", "hapi_session_id", "credential"})
        if not all(_string(auth[key]) for key in ("task_ref", "hapi_session_id", "credential")) or \
                type(auth["owner_epoch"]) is not int or auth["owner_epoch"] < 1:
            raise BrokerError("invalid_auth")
        credential = auth["credential"]
        if not isinstance(data["params"], dict):
            raise BrokerError("invalid_request")
        path = path or journal.journal_path()
        if action == "dispatch":
            owner.require_owner(path, auth["task_ref"], "hook", credential=credential,
                                session=auth["hapi_session_id"], expected_epoch=auth["owner_epoch"])
            dispatch_guard(path, auth["task_ref"], data["params"])
        caller = owner.require_owner(path, auth["task_ref"], action,
                                     credential=credential, session=auth["hapi_session_id"],
                                     expected_epoch=auth["owner_epoch"])
        client = client_factory() if client_factory else _client()
        result = _execute(path, action, auth, data["params"], caller, client)
        warning = hapi.alert(result) if action in ("dispatch", "reconcile") else None
        response = {"status": "alert" if warning else "ok",
                    "result": result}
        if warning:
            response["warning"] = warning
            response["exit_code"] = 3
    except Exception as exc:
        # Never expose arbitrary exception text from HAPI or caller input.
        safe_codes = {"invalid_request", "invalid_json", "invalid_schema_version",
                      "unknown_action", "invalid_auth", "request_too_large",
                      "hapi_dispatch_disabled", "dispatch_circuit_open", "dispatch_backoff_active", "cursor_backend_disabled", "prompt_too_large",
                      "invalid_prompt", "invalid_prompt_limit", "operation_task_mismatch",
                      "retry_requires_terminal_operation", "retry_work_item_mismatch",
                      "resolver_runtime_incompatible", "hapi_token_unavailable",
                      "invalid_machine", "machine_unavailable", "invalid_work_item"}
        code = str(exc) if isinstance(exc, BrokerError) and str(exc) in safe_codes else \
               str(exc) if isinstance(exc, ValueError) and str(exc) in {
                   "dispatch_circuit_open", "dispatch_backoff_active",
                   "stale_owner", "owner_credential_invalid", "owner_credential_required",
                   "owner_not_ready", "owner_native_unbound", "owner_held", "secondary_owner_forbidden"} else hapi.error_code(exc)
        response = {"status": "failed", "error_code": code, "exit_code": 1}
    secrets = (credential,)
    for field in ("result", "warning"):
        if field in response:
            response[field] = _scrub(response[field], secrets)
    encoded = json.dumps(response, ensure_ascii=False, separators=(",", ":"))
    if client is not None:
        encoded = client.safe(encoded)
    decoded = json.loads(encoded)
    if 'error_code' in response:
        # Codes are fixed, allowlisted constants, not caller or provider prose.
        decoded['error_code'] = response['error_code']
    return decoded


def request(socket_path, action, params):
    """Send an Owner-authenticated frame; return (receipt, process exit code)."""
    try:
        auth = {"task_ref": os.environ["COCODB_OWNER_TASK_REF"],
                "owner_epoch": int(os.environ["COCODB_OWNER_EPOCH"]),
                "hapi_session_id": os.environ["HAPI_SESSION_ID"],
                "credential": os.environ["COCODB_OWNER_CREDENTIAL"]}
        frame = json.dumps({"schema_version": SCHEMA, "action": action,
                            "auth": auth, "params": params}, ensure_ascii=False).encode()
        if len(frame) > MAX_REQUEST_BYTES:
            return {"status": "failed", "error_code": "request_too_large"}, 1
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(SOCKET_TIMEOUT)
            conn.connect(socket_path)
            conn.sendall(frame)
            conn.shutdown(socket.SHUT_WR)
            chunks = []
            while True:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
                if sum(map(len, chunks)) > 1048576:
                    raise BrokerError("response_too_large")
        receipt = json.loads(b"".join(chunks))
        if not isinstance(receipt, dict):
            raise BrokerError("invalid_response")
        code = receipt.get("exit_code", 1 if receipt.get("status") == "failed" else
                           3 if receipt.get("status") == "alert" else 0)
        return receipt, code if code in (0, 1, 2, 3) else 1
    except (OSError, ValueError, KeyError, TypeError):
        return {"status": "failed", "error_code": "broker_unavailable"}, 1


def _client_args(argv):
    args = cli.parser().parse_args(argv)
    command = args.command
    if command not in ("dispatch", "retry", "inspect", "reconcile", "redeliver"):
        raise BrokerError("unknown_action")
    if command in ("dispatch", "retry"):
        params = {name: getattr(args, name) for name in
                  ("work_item", "machine", "dir", "contract_revision", "role", "tier",
                   "agent", "model", "permission_mode", "session_name") if
                  getattr(args, name, None) is not None}
        if command == "dispatch":
            if args.task != os.environ.get("COCODB_OWNER_TASK_REF"):
                raise BrokerError("task_mismatch")
        else:
            params["retry_operation_id"] = args.operation_id
            # Retry CLI has no work-item/machine: the host fills them from the prior op.
        params["prompt"] = Path(args.prompt_file).read_text(encoding="utf-8")
        return "dispatch", params
    params = {"operation_id": args.operation_id}
    if command == "redeliver":
        params["redeliver_prompt"] = Path(args.prompt_file).read_text(encoding="utf-8")
    return "reconcile" if command == "redeliver" else command, params


def client_main(argv):
    try:
        action, params = _client_args(argv)
        receipt, code = request(os.environ["COCODB_OWNER_BROKER_SOCKET"], action, params)
    except (OSError, ValueError, KeyError) as exc:
        receipt, code = {"status": "failed", "error_code": "invalid_client_arguments"}, 1
    print(json.dumps(receipt, ensure_ascii=False))
    return code


def serve(socket_path, pid_file=None):
    path = Path(socket_path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    if path.exists() or path.is_socket():
        if not stat.S_ISSOCK(path.lstat().st_mode):
            raise BrokerError("socket_path_occupied")
        try:
            with socket.socket(socket.AF_UNIX) as probe:
                probe.settimeout(0.2)
                probe.connect(str(path))
            raise BrokerError("broker_already_running")
        except (ConnectionRefusedError, FileNotFoundError):
            path.unlink(missing_ok=True)
    running = True
    def stop(_signal, _frame):
        nonlocal running
        running = False
    def timed_out(_signal, _frame):
        raise BrokerTimeout()
    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGINT, signal.SIGTERM)}
    previous_alarm = signal.signal(signal.SIGALRM, timed_out)
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.bind(str(path))
            os.chmod(path, 0o600)
            listener.listen(16)
            listener.settimeout(1)
            if pid_file:
                Path(pid_file).write_text(str(os.getpid()) + "\n", encoding="ascii")
            while running:
                try:
                    conn, _ = listener.accept()
                except socket.timeout:
                    continue
                with conn:
                    conn.settimeout(SOCKET_TIMEOUT)
                    raw = bytearray()
                    try:
                        deadline = time.monotonic() + SOCKET_TIMEOUT
                        while len(raw) <= MAX_REQUEST_BYTES:
                            remaining = deadline - time.monotonic()
                            if remaining <= 0:
                                raise TimeoutError("broker read timed out")
                            conn.settimeout(remaining)
                            chunk = conn.recv(min(4096, MAX_REQUEST_BYTES + 1 - len(raw)))
                            if not chunk:
                                break
                            raw.extend(chunk)
                            if b"\n" in chunk:
                                break
                        signal.setitimer(signal.ITIMER_REAL, PROCESS_TIMEOUT)
                        try:
                            reply = handle_request(bytes(raw))
                        finally:
                            signal.setitimer(signal.ITIMER_REAL, 0)
                    except (OSError, TimeoutError, BrokerTimeout):
                        reply = {"status": "failed", "error_code": "request_timeout", "exit_code": 1}
                    try:
                        conn.settimeout(SOCKET_TIMEOUT)
                        conn.sendall(json.dumps(reply, ensure_ascii=False).encode() + b"\n")
                    except OSError:
                        pass
    finally:
        path.unlink(missing_ok=True)
        if pid_file:
            Path(pid_file).unlink(missing_ok=True)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        signal.signal(signal.SIGALRM, previous_alarm)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="cocodb-owner-broker")
    parser.add_argument("--socket", default=os.environ.get("COCODB_OWNER_BROKER_SOCKET") or
                        str(Path.home() / ".local/state/cocodb-owner-broker/broker.sock"))
    parser.add_argument("--pid-file")
    args = parser.parse_args(argv)
    serve(args.socket, args.pid_file)
    return 0


if __name__ == "__main__":
    sys.exit(client_main(sys.argv[2:]) if len(sys.argv) > 1 and sys.argv[1] == "client"
             else main())
