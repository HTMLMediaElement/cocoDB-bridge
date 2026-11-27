"""Stdlib-only client for the cocodb bridge dual-plane protocol."""

import argparse
import json
import os
import socket
import sys

SCHEMA = "cocodb-bridge/v1"
UNAVAILABLE = "cocodb-core bridge daemon unavailable; action blocked (fail-closed)"


class DaemonUnavailableError(OSError):
    """The daemon cannot be reached or did not return a complete response."""


class DaemonError(ValueError):
    """The daemon rejected a request."""

    def __init__(self, code, detail=None):
        super().__init__(code)
        self.error_code = code
        self.detail = detail


def send(sock_path, action, params, *, auth=None, timeout=30.0):
    frame = {"schema_version": SCHEMA, "action": action, "params": params}
    if auth is not None:
        frame["auth"] = auth
    raw = json.dumps(frame, ensure_ascii=False).encode() + b"\n"
    maximum = 262144 if action.startswith("task.") else 65536
    if len(raw) > maximum:
        raise DaemonError("request_too_large")
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(timeout)
            conn.connect(sock_path)
            conn.sendall(raw)
            reply = bytearray()
            while b"\n" not in reply:
                chunk = conn.recv(65536)
                if not chunk:
                    raise DaemonUnavailableError(UNAVAILABLE)
                reply.extend(chunk)
            response = json.loads(reply.split(b"\n", 1)[0])
            if not isinstance(response, dict):
                raise ValueError("invalid daemon response")
            return response
    except (OSError, ValueError) as exc:
        raise DaemonUnavailableError(UNAVAILABLE) from exc


def result(response):
    if response.get("status") not in ("ok", "alert"):
        raise DaemonError(response.get("error_code", "operation_failed"), detail=response.get("error_detail"))
    return response.get("result")


def owner_auth_from_env(environ=None):
    env = os.environ if environ is None else environ
    return {"task_ref": env.get("COCODB_OWNER_TASK_REF", ""),
            "owner_epoch": int(env.get("COCODB_OWNER_EPOCH", "0")),
            "hapi_session_id": env.get("HAPI_SESSION_ID", ""),
            "credential": env.get("COCODB_OWNER_CREDENTIAL", "")}


def worker_auth_from_env(environ=None):
    env = os.environ if environ is None else environ
    return {"operation_id": env.get("COCODB_WORKER_OPERATION_ID", ""),
            "hapi_session_id": env.get("HAPI_SESSION_ID", ""),
            "credential": env.get("COCODB_WORKER_CREDENTIAL", "")}


def managed_auth_from_env(environ=None):
    env = os.environ if environ is None else environ
    if env.get("COCODB_WORKER_CREDENTIAL"):
        return worker_auth_from_env(env)
    return owner_auth_from_env(env)


def _arguments(argv):
    """Parse client actions and upload request files as text."""
    if not argv:
        raise DaemonError("invalid_client_arguments")
    command = argv[0]
    if command == "worker-result":
        parser = argparse.ArgumentParser(prog="worker-result", allow_abbrev=False)
        parser.add_argument("--operation-id")
        parser.add_argument("--outcome", required=True)
        source = parser.add_mutually_exclusive_group(required=True)
        source.add_argument("--summary")
        source.add_argument("--summary-file")
        parser.add_argument("--evidence", action="append", default=[])
        args = parser.parse_args(argv[1:])
        summary = args.summary
        if args.summary_file is not None:
            with open(args.summary_file, encoding="utf-8") as stream:
                summary = stream.read()
        params = {"outcome": args.outcome, "summary": summary, "evidence_refs": args.evidence}
        if args.operation_id is not None:
            params["operation_id"] = args.operation_id
        return "worker.result", params
    if command == "owner" and len(argv) == 4 and argv[1] in ("escalate", "report") and argv[2] == "--json-file":
        with open(argv[3], encoding="utf-8") as stream:
            return "owner." + argv[1], json.load(stream)
    if command in ("git", "worktree"):
        from bridge.cli import managed_arguments, parser
        return managed_arguments(parser(managed_only=True).parse_args(argv))
    workers = {"dispatch", "retry", "inspect", "reconcile", "redeliver"}
    tasks = {"task-message": "message", "publish-md": "publish_md",
             "work-item": "work_item", "labels": "labels", "review": "review"}
    if command not in workers and command not in tasks:
        raise DaemonError("unknown_action")
    files = {}
    forwarded = []
    file_flags = {"--prompt-file", "--body-file", "--report-file", "--file", "--review-file",
                  "--mapping-file"}
    index = 0
    while index < len(argv):
        arg = argv[index]
        flag, equal, filename = arg.partition("=")
        if flag in file_flags:
            if not equal:
                index += 1
                filename = argv[index]
            with open(filename, encoding="utf-8") as stream:
                files[flag] = stream.read()
            forwarded.extend((flag, "uploaded"))
        else:
            forwarded.append(arg)
        index += 1
    action = "worker." + ("dispatch" if command == "retry" else command) if command in workers \
        else "task." + tasks[command]
    return action, {"argv": forwarded, "files": files}


def main(argv=None):
    try:
        action, params = _arguments(sys.argv[1:] if argv is None else argv)
        if action == "worker.result":
            auth = worker_auth_from_env()
        elif action.startswith(("git.", "worktree.")):
            auth = managed_auth_from_env()
        else:
            auth = owner_auth_from_env()
        response = send(os.environ["COCODB_OWNER_BROKER_SOCKET"], action, params,
                        auth=auth,
                        timeout=300 if action == "git.push" else 120 if action.startswith(("task.", "git.", "worktree.")) else 60)
    except DaemonUnavailableError:
        response = {"status": "failed", "error_code": "broker_unavailable", "exit_code": 1}
    except (ValueError, OSError, KeyError, IndexError):
        response = {"status": "failed", "error_code": "invalid_client_arguments", "exit_code": 1}
    output = response
    if response.get("status") in ("ok", "alert"):
        output = response.get("result")
        if isinstance(output, dict) and "stdout" in output:
            sys.stdout.write(output["stdout"])
            sys.stderr.write(output.get("stderr", ""))
            return output.get("exit_code", 0)
    print(json.dumps(output, ensure_ascii=False))
    return response.get("exit_code", 0 if response.get("status") == "ok" else 1)


if __name__ == "__main__":
    sys.exit(main())
