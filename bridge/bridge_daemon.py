"""Authenticated Owner and host runner AF_UNIX JSON v1 daemon.

Existing hook/CLI entry points run in child processes with request-local envs;
threaded requests never install Owner credentials in the daemon environment.
"""

import argparse
import base64
from contextlib import closing
from functools import partial
import hashlib
import json
import math
import os
import re
from pathlib import Path
import shlex
import signal
import socket
import socketserver
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from urllib.parse import urlencode, urlsplit

from bridge import cli, gate, hapi, journal, owner, owner_broker, review, tool_roles, task_lifecycle
from bridge.daemon_client import SCHEMA

MAX_REQUEST_BYTES = 65536
MAX_TASK_BYTES = 262144
MAX_WORKER_RESULT_SUMMARY_BYTES = 32768
MAX_WORKER_RESULT_EVIDENCE_REFS = 32
MAX_WORKER_RESULT_EVIDENCE_REF_BYTES = 1024
TASK_COMMANDS = {"task.message": "task-message", "task.publish_md": "publish-md",
                 "task.work_item": "work-item", "task.labels": "labels", "task.review": "review"}
TASK_FILES = {"body": "--body-file", "report": "--report-file", "markdown": "--file",
              "review": "--review-file", "mapping": "--mapping-file"}
OWNER_ACTIONS = {"hook.session_start", "hook.user_prompt_submit", "hook.pre_tool_use",
                 "owner.quota_status", "owner.probe", "owner.report", "owner.escalate", "task.session_link", "task.pr_merge",
                 "worker.dispatch", "worker.inspect", "worker.reconcile",
                 "worker.redeliver", *TASK_COMMANDS}
RUNNER_ACTIONS = {"wrapper.is_managed_owner", "wrapper.claim_owner", "wrapper.is_managed_worker",
                  "wrapper.claim_worker", "gate.decide", "health.ping"}
TOOL_ACTIONS = {"tool.invoke", "tool.inspect"}
WORKER_ACTIONS = {"worker.probe", "worker.result"} | TOOL_ACTIONS
OWNER_ACTIONS |= TOOL_ACTIONS
GIT_ACTIONS = {"git.status", "git.commit", "git.update_ref"}
MANAGED_ACTIONS = GIT_ACTIONS | {"worktree.acquire", "worktree.release", "worktree.list", "worktree.audit", "git.push"}
OWNER_ACTIONS |= MANAGED_ACTIONS
WORKER_ACTIONS |= GIT_ACTIONS
_MANAGED_LOCK = threading.Lock()
ROOT = Path(__file__).resolve().parents[1]
Error = owner_broker.BrokerError


def _env(path, auth=None):
    env = dict(os.environ)
    for key in tuple(env):
        if key.startswith("COCODB_OWNER_") or key in (
                "COCODB_RUNNER_BROKER_SOCKET", "COCODB_BRIDGE_DAEMON_MODE", "HAPI_SESSION_ID"):
            env.pop(key)
    # The core's configured probe is trusted and must survive removal of Owner env.
    if os.environ.get("COCODB_OWNER_PROBE_COMMAND"):
        env["COCODB_OWNER_PROBE_COMMAND"] = os.environ["COCODB_OWNER_PROBE_COMMAND"]
    if "COCODB_OWNER_WAKE_SOCK" in os.environ:
        env["COCODB_OWNER_WAKE_SOCK"] = os.environ["COCODB_OWNER_WAKE_SOCK"]
    env["COCODB_JOURNAL"] = str(path)
    if auth:
        env.update(COCODB_OWNER_TASK_REF=auth["task_ref"], COCODB_OWNER_EPOCH=str(auth["owner_epoch"]),
                   HAPI_SESSION_ID=auth["hapi_session_id"], COCODB_OWNER_CREDENTIAL=auth["credential"])
    return env


def _hook(path, payload, auth=None):
    module = "owner_hook" if auth else "gate"
    code = ("import json,sys; from bridge import " + module +
            "; print(json.dumps(" + module + ".decide(json.load(sys.stdin)),ensure_ascii=False))")
    env = _env(path, auth)
    prompt = payload.get("prompt")
    if auth and ("hookEventName" in payload or
                 (payload.get("hook_event_name") == "UserPromptSubmit" and
                  isinstance(prompt, str) and prompt.startswith("cocodb-owner-bootstrap:"))):
        env.setdefault("HAPI_PUBLIC_URL", os.environ.get("COCODB_BROKER_HAPI_URL", "http://127.0.0.1:3006"))
        if not env.get("HAPI_ACCESS_TOKEN"):
            env["HAPI_ACCESS_TOKEN"] = owner_broker._token()
    # The release root is read-only in production; the hook (and the bind-time
    # environment probe it runs) gets a private writable working directory.
    env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(ROOT), env.get("PYTHONPATH"))))
    with tempfile.TemporaryDirectory(prefix="cocodb-hook-") as workdir:
        child = subprocess.run([sys.executable, "-c", code], input=json.dumps(payload),
                               text=True, capture_output=True, cwd=workdir, env=env, timeout=10)
    for line in child.stderr.splitlines():
        if line.startswith("cocodb-bridge: circuit_breaker_tripped "):
            print(line, file=sys.stderr)
    if child.returncode:
        raise Error("owner_hook_failed")
    return json.loads(child.stdout)


def _marked_hook_refusal(result):
    if not isinstance(result, dict):
        return False
    if result.get('decision') in ('block', 'deny'):
        reasons = [result.get('reason')]
    elif result.get('terminationBehavior') == 'terminate':
        reasons = [step['errorMessage'].get('userMessage') for step in result.get('injectSteps') or []
                   if isinstance(step, dict) and isinstance(step.get('errorMessage'), dict)]
    else:
        return False
    return any(isinstance(reason, str) and reason.lstrip('⚠\ufe0f \t\r\n').startswith(gate.HOOK_BLOCK_MARKER)
               for reason in reasons)


def _parse(argv):
    parser = cli.parser()
    def invalid(*_args, **_kwargs):
        raise Error("invalid_request")
    def quiet(item):
        item.error = invalid
        item.exit = invalid
        item._print_message = lambda *_args, **_kwargs: None
        for action in item._actions:
            if isinstance(action, argparse._SubParsersAction):
                for child in action.choices.values():
                    quiet(child)
    quiet(parser)
    return parser.parse_args(argv)


def _upload_args(params):
    owner_broker._object(params, {"argv", "files"}, {"argv", "files"})
    if not isinstance(params["argv"], list) or not params["argv"] or not all(
            isinstance(arg, str) for arg in params["argv"]) or not isinstance(params["files"], dict):
        raise Error("invalid_request")
    return _parse(params["argv"])


def _worker_params(action, params, auth):
    if "argv" not in params:
        return params
    args = _upload_args(params)
    expected = {"worker.dispatch": ("dispatch", "retry"), "worker.inspect": ("inspect",),
                "worker.reconcile": ("reconcile",), "worker.redeliver": ("redeliver",)}[action]
    if args.command not in expected or args.hapi_url or args.access_token:
        raise Error("invalid_request")
    if args.command in ("dispatch", "retry"):
        if args.command == "dispatch" and args.task != auth["task_ref"]:
            raise Error("task_mismatch")
        result = {name: getattr(args, name) for name in
                  ("work_item", "machine", "dir", "contract_revision", "role", "tier", "agent",
                   "model", "permission_mode", "session_name") if getattr(args, name, None) is not None}
        result["prompt"] = params["files"]["--prompt-file"]
        if args.command == "retry":
            result["retry_operation_id"] = args.operation_id
        return result
    result = {"operation_id": args.operation_id}
    if args.command == "redeliver":
        result["redeliver_prompt"] = params["files"]["--prompt-file"]
    return result


def _scope(path, action, args, auth):
    target = None
    if action == "task.message":
        target = f"{args.repo}#{args.issue}"
        if args.role not in (None, "owner"):
            raise Error("owner_role_mismatch")
        if args.operation_id:
            if journal.operation(path, args.operation_id)["task_ref"] != auth["task_ref"]:
                raise Error("task_mismatch")
    elif action == "task.work_item":
        target = args.task if args.work_command == "list" else f"{args.repo}#{args.parent}"
    elif action == "task.labels":
        # inherit writes one child of the parent; the CLI checks the child is this
        # task's work item. plan and dry runs read the task's repository; the CLI
        # refuses a real apply under an Owner credential.
        if args.labels_action == "inherit":
            target = f"{args.repo}#{args.parent}"
        elif args.repo == auth["task_ref"].rsplit("#", 1)[0]:
            target = auth["task_ref"]
    elif action == "task.publish_md":
        target = args.task
        # Refuse an ID already registered to another task, even if task was forged.
        with closing(journal.connect(path)) as conn:
            others = conn.execute("SELECT task_ref FROM work_items WHERE work_item_id=?",
                                  (args.work_item,)).fetchall()
        if any(row[0] != auth["task_ref"] for row in others):
            raise Error("task_mismatch")
    elif action == "task.review":
        if getattr(args, "access_token", None) or getattr(args, "hapi_url", None):
            raise Error("invalid_request")
        if args.review_action == "prepare":
            existing = review.record(path, args.repo, args.pr)
            if existing and existing.get("task_ref") != auth["task_ref"]:
                raise Error("task_mismatch")
            if args.author_operation_id:
                target = review.author_binding(path, args.repo, args.author_operation_id, auth)[0]["task_ref"]
            else:
                target = f"{args.repo}#{args.pr}"
        elif args.review_action == "status":
            # The daemon filters the legacy repository-wide listing to this Owner.
            if args.repo != auth["task_ref"].rsplit("#", 1)[0] and not any(
                    row["task_ref"] == auth["task_ref"] for row in review.records(path, args.repo)):
                raise Error("task_mismatch")
            target = auth["task_ref"]
        else:
            record = review.record(path, args.repo, args.pr)
            target = record.get("task_ref") if record else None
    if target != auth["task_ref"]:
        raise Error("task_mismatch")


def _task_request(action, params):
    if "argv" in params:
        return params
    command = TASK_COMMANDS[action]
    values = dict(params)
    argv = [command]
    if command in ("work-item", "labels", "review"):
        subcommand = values.pop("command", values.pop("action", None))
        if not isinstance(subcommand, str):
            raise Error("invalid_request")
        argv.append(subcommand)
    files = {}
    for name, value in values.items():
        if not isinstance(name, str):
            raise Error("invalid_request")
        if name in TASK_FILES:
            flag = TASK_FILES[name]
            files[flag] = value if isinstance(value, str) else json.dumps(value)
            argv.extend((flag, "uploaded"))
        elif name in ("push", "dry_run"):
            if type(value) is not bool:
                raise Error("invalid_request")
            if value:
                argv.append("--" + name.replace("_", "-"))
        elif isinstance(value, (str, int, float)) and not isinstance(value, bool):
            argv.extend(("--" + name.replace("_", "-"), str(value)))
        else:
            raise Error("invalid_request")
    return {"argv": argv, "files": files}


def _review_paths(path, args, auth):
    # Managed review artifacts have a fixed helper-owned location, independent
    # of an Owner/Worker worktree which may already have been released.
    if not args.author_operation_id:
        raise Error("lease_mismatch")
    _op, lease = review.author_binding(path, args.repo, args.author_operation_id, auth)
    if args.repository_root and args.repository_root != lease["repo"]:
        raise Error("path_denied")
    if args.workdir or (args.worktree and args.worktree != lease["worktree_path"]):
        raise Error("path_denied")
    args.repository_root = lease["repo"]
    args.worktree = lease["worktree_path"] if lease["status"] == "active" else None
    return lease


def _review_binding(path, current, actor):
    # Resolve readback from the persisted task/round and its author lease; never
    # forward a caller-selected path or a caller-reported repository.
    operation_id = json.loads(current["resolver_evidence_json"])["review_author_operation_id"]
    _op, lease = review.author_binding(path, current["repo"], operation_id, actor)
    review_id = review.artifact_identity(current["task_ref"], current["work_item_id"])
    directory = review.artifact_directory(lease["repo_id"], review_id)
    if current["task_ref"] != actor["task_ref"] or str(directory / "review.md") != current["review_path"]:
        raise Error("path_denied")
    return lease, review_id


def _review_artifact(path, current, field, actor):
    lease, review_id = _review_binding(path, current, actor)
    return _git_helper("review.read", {"repo_id": lease["repo_id"], "review_id": review_id,
                                       "field": field})["text"]


def _observed_review_artifacts(path, op):
    # Scope comes from the persisted review operation and author lease, never
    # a synthesized Owner credential or an arbitrary caller-provided path.
    return lambda field, current: _review_artifact(path, current, field, {'task_ref': op['task_ref']})


def _review_recycle(path, current, state, actor):
    with closing(journal.connect(path)) as conn:
        leases = [dict(row) for row in conn.execute(
            "SELECT * FROM worktree_leases WHERE task_ref=? AND branch=? AND repo=? ORDER BY created_at DESC",
            (actor["task_ref"], state["head_ref"], current["repository_root"]))]
    if current["worktree"]:
        leases = [row for row in leases if Path(row["worktree_path"]).resolve() ==
                  Path(current["worktree"]).resolve()]
    if not leases:
        return {"status": "skipped", "reason": "no task lease for the reviewed branch"}
    lease = leases[0]
    if lease["status"] == "released":
        return {"status": "removed", "path": lease["worktree_path"]}
    try:
        result = managed_git(path, "worktree.release", {"lease_id": lease["lease_id"]}, actor)
        return {"status": "removed", "path": lease["worktree_path"], "receipt": result}
    except Exception:
        return {"status": "failed", "path": lease["worktree_path"]}


def _review_task(path, args, files, auth, actor, client):
    # Only apply accepts an uploaded file. Its content is input, never a path in core.
    expected = {"--review-file"} if args.review_action == "apply" and args.review_file else set()
    if set(files) != expected or any(not isinstance(value, str) for value in files.values()):
        raise Error("invalid_request")
    action = args.review_action
    artifacts = lambda field, current: _review_artifact(path, current, field, actor)
    if action in ("dispatch", "await", "apply", "finish"):
        _review_binding(path, review.record(path, args.repo, args.pr), actor)
    if action == "prepare":
        lease = _review_paths(path, args, auth)
        args.machine = owner_broker._machine_id(client, args.machine)
        def prepare_artifacts(_action, data):
            review_id = review.artifact_identity(actor["task_ref"], data["work_item_id"])
            directory = review.artifact_directory(lease["repo_id"], review_id)
            pull = data["current"]
            result = _git_helper("review.prepare", {"repo_id": lease["repo_id"], "review_id": review_id,
                "base_oid": pull["base_sha"], "head_oid": pull["head_sha"], "body": pull["body"],
                "prompt": review.build_prompt(args.repo, pull, data["family"], data["reviewer"], directory)})
            if result["directory"] != str(directory):
                raise Error("path_denied")
            return str(directory)
        value = review.prepare(path, args.repo, args.pr, args.worktree, args.machine,
            args.declared_author, args.base_branch, args.repository_root, args.reviewer,
            args.workdir, author_operation_id=args.author_operation_id, caller=actor,
            artifacts=prepare_artifacts)
    elif action == "dispatch":
        current = review.record(path, args.repo, args.pr)
        if not current["operation_id"]:
            owner_broker._machine_id(client, current["machine"])
        value = review.dispatch_review(path, args.repo, args.pr, client,
                                       args.contract_revision, caller=actor, artifacts=artifacts)
    elif action == "await":
        if not math.isfinite(args.timeout) or not math.isfinite(args.interval) or args.timeout < 0 or args.interval < 0:
            raise Error("invalid_request")
        # A bounded poll fits the socket deadline; timeout leaves the review resumable.
        if client is not None:
            client.timeout = min(client.timeout, 5)
        value = review.await_review(path, args.repo, args.pr, client,
            time.time() + min(args.timeout, 30), min(args.interval, 5), caller=actor, artifacts=artifacts)
    elif action == "apply":
        current = review.record(path, args.repo, args.pr)
        text = artifacts('review', current) or '' if current['state'] == 'reviewed' else None
        if files and text is not None and files.get('--review-file') != text:
            raise Error('review_artifact_mismatch')
        value = review.apply_review(path, args.repo, args.pr, current["review_path"],
            {"pending": None}.get(args.verdict, args.verdict), caller=actor,
            review_text=text)
    elif action == "finish":
        value = review.finish(path, args.repo, args.pr, args.base_branch,
            tuple(args.method or ("squash", "merge", "rebase")), caller=actor,
            recycler=lambda current, state: _review_recycle(path, current, state, actor))
    elif action == "status":
        value = review.status(path, args.repo, task_ref=auth["task_ref"])
    else:
        value = review.undo(path, args.repo, args.pr, args.reason, caller=actor)
    return {"stdout": json.dumps(value, ensure_ascii=False) + "\n", "stderr": "",
            "exit_code": 0, "result": value}


def _task(path, action, params, auth):
    params = _task_request(action, params)
    args = _upload_args(params)
    command = TASK_COMMANDS[action]
    if args.command != command:
        raise Error("invalid_request")
    _scope(path, action, args, auth)
    with tempfile.TemporaryDirectory(prefix="cocodb-daemon-") as folder:
        argv = list(params["argv"])
        file_flags = set(TASK_FILES.values())
        uploaded = set()
        for index, value in enumerate(argv):
            flag, equal, _filename = value.partition("=")
            if flag in file_flags:
                text = params["files"].get(flag)
                if not isinstance(text, str):
                    raise Error("invalid_request")
                target = Path(folder) / (flag.removeprefix("--") + ".md")
                target.write_text(text, encoding="utf-8")
                uploaded.add(flag)
                if equal:
                    argv[index] = flag + "=" + str(target)
                else:
                    argv[index + 1] = str(target)
        if uploaded != params["files"].keys():
            raise Error("invalid_request")
        env = _env(path, auth)
        token = None
        try:
            token = owner_broker._token()
        except (OSError, ValueError, KeyError):
            pass
        if token:
            env.update(HAPI_ACCESS_TOKEN=token, CLI_API_TOKEN=token)
        env.setdefault("HAPI_PUBLIC_URL", os.environ.get("COCODB_BROKER_HAPI_URL") or "http://127.0.0.1:3006")
        child = subprocess.run([sys.executable, str(ROOT / "bin/cocodb-bridge"), *argv],
                               text=True, capture_output=True, env=env, cwd=ROOT, timeout=120)
        try:
            output = json.loads(child.stdout)
        except ValueError:
            output = None
        return owner_broker._scrub({"stdout": child.stdout, "stderr": child.stderr,
                "exit_code": child.returncode, "result": output}, (token,))


def _runner(path, action, params):
    if action == "wrapper.is_managed_owner":
        owner_broker._object(params, {"hapi_session_id", "cwd"}, {"hapi_session_id"})
        result = {"managed": owner.is_managed_session(path, params["hapi_session_id"])}
        if params.get("cwd"):
            worktree = str(Path(params["cwd"]).resolve())
            with closing(journal.connect(path)) as conn:
                result["pending"] = conn.execute("""SELECT 1 FROM owner_instances i
                    JOIN operations o ON o.operation_id=i.operation_id
                    WHERE i.worktree=? AND i.runtime='agy' AND i.hapi_session_id IS NULL
                    AND i.ended_at IS NULL AND o.state IN ('intent','spawning','spawn_unknown')""",
                    (worktree,)).fetchone() is not None
        return result
    if action == "wrapper.claim_owner":
        owner_broker._object(params, {"hapi_session_id", "runner_marker", "cwd"},
                             {"runner_marker"})
        if not params.get("hapi_session_id"):
            if not owner_broker._string(params.get("cwd")):
                raise Error("invalid_request")
            with closing(journal.connect(path)) as conn:
                matches = conn.execute("SELECT hapi_session_id FROM owner_instances WHERE process_marker=? AND worktree=? AND credential_hash IS NULL AND ended_at IS NULL",
                                       (params["runner_marker"], params["cwd"])).fetchall()
            if len(matches) != 1:
                raise Error("stale_owner")
            params = dict(params, hapi_session_id=matches[0][0])
        if not owner_broker._string(params["runner_marker"]):
            raise Error("invalid_request")
        # Check cwd before consuming the one-time credential.
        if params.get("cwd"):
            with closing(journal.connect(path)) as conn:
                row = conn.execute("SELECT worktree FROM owner_instances WHERE hapi_session_id=?",
                                   (params["hapi_session_id"],)).fetchone()
            if not row or not row[0] or Path(row[0]).resolve() != Path(params["cwd"]).resolve():
                raise Error("worktree_mismatch")
        return owner.claim(path, {"hapi_session_id": params["hapi_session_id"]},
                           runner_marker=params["runner_marker"])
    if action == "wrapper.is_managed_worker":
        owner_broker._object(params, {"session_id", "cwd", "allowed_worktree_roots"},
                             {"session_id", "cwd", "allowed_worktree_roots"})
        if not isinstance(params["allowed_worktree_roots"], list) or not isinstance(params["cwd"], str):
            raise Error("invalid_request")
        worktree = Path(params["cwd"]).resolve()
        inside = any(worktree == Path(root).resolve() or Path(root).resolve() in worktree.parents
                     for root in params["allowed_worktree_roots"])
        with closing(journal.connect(path)) as conn:
            session = params["session_id"]
            managed = bool(session and (conn.execute(
                "SELECT 1 FROM operations WHERE hapi_session_id=? AND work_item_id!='owner' LIMIT 1",
                (session,)).fetchone() or conn.execute(
                "SELECT 1 FROM bindings WHERE session_id=? AND work_item_id!='owner' AND mode='managed' LIMIT 1",
                (session,)).fetchone()))
            managed |= inside and conn.execute(
                "SELECT 1 FROM operations WHERE state='spawning' AND work_item_id!='owner' LIMIT 1"
            ).fetchone() is not None
        return {"managed": managed}
    if action == "wrapper.claim_worker":
        owner_broker._object(params, {"hapi_session_id", "runner_marker", "cwd", "allowed_worktree_roots"},
                             {"hapi_session_id", "runner_marker", "cwd"})
        if not all(owner_broker._string(params[key]) for key in ("hapi_session_id", "runner_marker", "cwd")) \
                or not Path(params["cwd"]).is_absolute():
            raise Error("invalid_request")
        roots = params.get("allowed_worktree_roots", [])
        if not isinstance(roots, list) or any(
                not owner_broker._string(root) or not Path(root).is_absolute() for root in roots):
            raise Error("invalid_request")
        # As with is_managed_worker, these roots come from the host wrapper's config.
        # Prefer the daemon's own configured roots when available.
        from bridge.sandbox import inside_worktree_roots
        config = os.environ.get("COCODB_SESSION_SANDBOX_CONFIG")
        if not config and not roots:
            raise Error("invalid_request")
        worktree = Path(params["cwd"]).resolve()
        inside = inside_worktree_roots(config, worktree) if config else any(
            worktree == Path(root).resolve() or Path(root).resolve() in worktree.parents for root in roots)
        if not inside:
            raise Error("worktree_mismatch")
        with closing(journal.connect(path)) as conn:
            bound = conn.execute("SELECT l.worktree_path FROM operations o JOIN worktree_leases l "
                "ON l.lease_id=o.lease_id WHERE o.hapi_session_id=?", (params["hapi_session_id"],)).fetchone()
        if bound and os.path.normpath(params["cwd"]) != bound[0]:
            raise Error("worktree_mismatch")
        return owner.claim_worker(path, {"hapi_session_id": params["hapi_session_id"]},
                                  runner_marker=params["runner_marker"], cwd=str(worktree))
    if action == "gate.decide":
        owner_broker._object(params, {"payload"}, {"payload"})
        if not isinstance(params["payload"], dict):
            raise Error("invalid_request")
        return _hook(path, params["payload"])
    owner_broker._object(params, set())
    with closing(journal.connect(path)) as conn:
        if conn.execute("PRAGMA quick_check").fetchall()[0][0] != "ok":
            raise Error("journal_corrupt")
        schema = conn.execute("PRAGMA user_version").fetchone()[0]
    helper = "unconfigured"
    if helper_path := os.environ.get("COCODB_FS_HELPER_SOCKET"):
        try:
            with socket.socket(socket.AF_UNIX) as probe:
                probe.settimeout(1)
                probe.connect(helper_path)
            helper = "ok"
        except OSError:
            helper = "unavailable"
    return {"ok": True, "journal_schema": schema, "fs_helper": helper}


def _git_helper(action, params, *, timeout=120):
    """Use the existing private helper socket, never the host runner plane."""
    from bridge.fs_helper import SCHEMA as HELPER_SCHEMA, MAX_BUNDLE_REPLY
    try:
        raw = json.dumps({"schema_version": HELPER_SCHEMA, "action": action, "params": params}).encode() + b"\n"
        if len(raw) > MAX_REQUEST_BYTES:
            raise Error("request_too_large")
        reply_limit = MAX_BUNDLE_REPLY if action == "git.bundle_export" else MAX_REQUEST_BYTES
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(timeout)
            conn.connect(os.environ["COCODB_FS_HELPER_SOCKET"])
            conn.sendall(raw)
            with conn.makefile("rb") as stream:
                reply = stream.readline(reply_limit + 1)
        if len(reply) > reply_limit or not reply.endswith(b"\n"):
            raise Error("helper_unavailable")
        response = json.loads(reply)
        if response.get("status") != "ok":
            code = response.get("error_code")
            raise Error(code if code in MANAGED_ERRORS else "managed_git_failed")
        return response["result"]
    except (OSError, KeyError, TypeError, json.JSONDecodeError):
        raise Error("helper_unavailable") from None


MANAGED_ERRORS = {"pool_exhausted", "disk_space_low", "bundle_too_large", "bundle_invalid",
    "branch_not_merged", "integration_ref_missing", "worktree_not_visible", "worktree_locked", "terminal_cleanup_failed",
    "push_remote_unconfigured", "push_failed", "push_unknown", "secondary_owner_forbidden",
    "worker_scope_denied", "lease_mismatch", "lease_inactive", "branch_denied",
    "branch_busy", "branch_mismatch", "cas_conflict", "old_oid_required_or_invalid", "invalid_new_oid",
    "worktree_dirty", "worktree_exists", "worktree_root_missing", "identity_denied", "message_denied",
    "path_denied", "explicit_paths_required", "nothing_to_commit", "invalid_base_ref", "invalid_lease",
    "invalid_repo", "unsupported_repo", "repos_unconfigured", "invalid_repos_config", "request_conflict",
    "operation_pending", "helper_unavailable", "helper_git_unavailable", "git_read_only",
    "git_permission_denied", "not_a_git_repository", "git_bad_object", "managed_git_failed",
    "git_failed", "invalid_request", "worktree_mismatch", "task_mismatch", "stale_owner", "owner_held"}


def _terminal_merge_evidence(path, lease, spec, runner=None):
    """Verify bound reviews first, then a bounded exact registry branch lookup."""
    remote = spec.get("remote_repo")
    if not isinstance(remote, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", remote):
        return {}
    from bridge import issue_tree
    api_runner = runner or partial(subprocess.run, timeout=10)

    def verified(state, expected_pr, expected_head=None):
        if not isinstance(state, dict):
            return {}
        head, base = state.get('head') or {}, state.get('base') or {}
        merged, pr_head = state.get('merge_commit_sha'), head.get('sha')
        if (type(expected_pr) is int and expected_pr > 0 and state.get('number') == expected_pr
                and state.get('merged') is True
                and head.get('ref') == lease['branch']
                and (head.get('repo') or {}).get('full_name') == remote
                and base.get('ref') == spec.get('cleanup_base_ref', 'main')
                and (base.get('repo') or {}).get('full_name') == remote
                and isinstance(pr_head, str) and re.fullmatch(r'[0-9a-f]{40}|[0-9a-f]{64}', pr_head)
                and (expected_head is None or pr_head == expected_head)
                and isinstance(merged, str) and re.fullmatch(r'[0-9a-f]{40}|[0-9a-f]{64}', merged)):
            return {'merged_oid': merged, 'pr_head': pr_head, 'pr': expected_pr}
        return {}

    with closing(journal.connect(path)) as conn:
        records = [dict(row) for row in conn.execute('''SELECT * FROM reviews
            WHERE task_ref=? AND repository_root=? AND repo=? AND state='merged'
            AND reviewed_head=? ORDER BY updated_at DESC LIMIT 10''',
            (lease['task_ref'], lease['repo'], remote, lease['new_oid']))]
    for record in records:
        try:
            if record['worktree'] != lease['worktree_path']:
                evidence = json.loads(record['resolver_evidence_json'] or '{}')
                operation_id = evidence.get('review_author_operation_id')
                with closing(journal.connect(path)) as conn:
                    bound = conn.execute('''SELECT 1 FROM operations WHERE operation_id=?
                        AND lease_id=? AND task_ref=? AND work_item_id=?''',
                        (operation_id, lease['lease_id'], lease['task_ref'], lease['work_item_id'])).fetchone()
                if not operation_id or operation_id != lease['operation_id'] or not bound:
                    continue
            state = issue_tree.api(f"repos/{remote}/pulls/{record['pr']}", runner=api_runner)
            evidence = verified(state, record['pr'], record['reviewed_head'])
            if evidence:
                return evidence
        except Exception:
            pass  # Missing or unverifiable evidence is never permission to delete.
    try:
        query = urlencode({'state': 'closed', 'head': remote.split('/')[0] + ':' + lease['branch'],
                           'base': spec.get('cleanup_base_ref', 'main'), 'per_page': 30})
        candidates = issue_tree.api(f"repos/{remote}/pulls?{query}", runner=api_runner)
        if not isinstance(candidates, list):
            return {}
        for candidate in candidates[:30]:
            if not isinstance(candidate, dict) or not candidate.get('merged_at'):
                continue
            # The list endpoint does not include `merged`; verify the exact PR
            # detail independently, including repo/ref bindings on both responses.
            if not verified({**candidate, 'merged': True}, candidate.get('number')):
                continue
            state = issue_tree.api(f"repos/{remote}/pulls/{candidate['number']}", runner=api_runner)
            evidence = verified(state, candidate['number'], candidate['head']['sha'])
            if evidence:
                return evidence
    except Exception:
        pass
    return {}


def cleanup_terminal_worktrees(path, task_ref, runner=None):
    """Private operator cleanup, serialized with all managed lease mutations."""
    from bridge.core_admin import require_operator
    from bridge.fs_helper import repositories, validate_branch
    identity = require_operator(path)
    warnings, cleaned = [], []
    with _MANAGED_LOCK:
        with closing(journal.connect(path)) as conn:
            if not task_lifecycle.terminal(conn, task_ref):
                return {'cleaned': [], 'warnings': [{'reason': 'task_unverified'}]}
            leases = [dict(row) for row in conn.execute('''SELECT * FROM worktree_leases
                WHERE task_ref=? ORDER BY created_at DESC''', (task_ref,))]
        for lease in leases:
            try:
                config = repositories()
                spec = config['repos'].get(lease['repo_id'])
                if not isinstance(spec, dict) or spec.get('path') != lease['repo']:
                    raise Error('lease_mismatch')
                validate_branch(lease['branch'], spec)
                if lease['status'] not in ('active', 'released'):
                    raise Error('lease_inactive')
                with closing(journal.connect(path)) as conn:
                    conflict = conn.execute('''SELECT 1 FROM worktree_leases WHERE lease_id!=?
                        AND repo_id=? AND ((branch=? AND task_ref!=?) OR
                        (worktree_path=? AND status IN ('intent','active','releasing','unknown')))
                        LIMIT 1''', (lease['lease_id'], lease['repo_id'], lease['branch'], task_ref,
                                     lease['worktree_path'])).fetchone()
                if conflict:
                    raise Error('lease_mismatch')
                expected = os.path.join(config['worktree_root'], lease['repo_id'],
                                        lease['slot_name'] or lease['lease_id'])
                if lease['worktree_path'] != expected:
                    raise Error('lease_mismatch')
                forwarded = {'repo_id': lease['repo_id'], 'worktree': lease['worktree_path'],
                             'branch': lease['branch'], 'released': lease['status'] == 'released',
                             'expected_head': lease['new_oid']}
                # First use local ancestry. Network evidence is needed only for squash.
                try:
                    result = _git_helper('worktree.cleanup_terminal', forwarded)
                except Error as exc:
                    if str(exc) != 'branch_not_merged':
                        raise
                    evidence = _terminal_merge_evidence(path, lease, spec, runner)
                    if not evidence:
                        raise
                    result = _git_helper('worktree.cleanup_terminal', {**forwarded,
                        'merged_oid': evidence['merged_oid'], 'pr_head': evidence['pr_head']})
                    result['merged_pr'] = {'repo': spec['remote_repo'], 'pr': evidence['pr']}
                changed = result.get('changed') or lease['status'] != 'released'
                if changed:
                    payload = {'operator': identity, 'lease_id': lease['lease_id'],
                               'worktree': lease['worktree_path'], 'branch': lease['branch'], **result}
                    with journal.transaction(path) as conn:
                        conn.execute('''UPDATE worktree_leases SET status='released',
                            released_at=COALESCE(released_at,?),updated_at=? WHERE lease_id=?''',
                            (time.time(), time.time(), lease['lease_id']))
                        owner._event(conn, task_ref, journal.current_epoch(conn, task_ref, 'owner'),
                                     'terminal_worktree_cleanup', payload=payload)
                    cleaned.append(payload)
            except Exception as exc:
                reason = str(exc) if str(exc) in MANAGED_ERRORS else 'terminal_cleanup_failed'
                message = {
                    'branch_not_merged': 'Retained: branch is not an ancestor of the registered integration branch; no trusted merged PR ancestry proof was verified.',
                    'worktree_not_visible': 'Retained: registered checkout is invisible in the helper namespace; its registration and branch are preserved.',
                    'integration_ref_missing': 'Retained: origin integration tracking ref is missing; verify the tracking ref before retrying cleanup-terminal.',
                    'worktree_dirty': 'Retained: worktree has uncommitted files; save or resolve them before retrying cleanup-terminal.',
                    'lease_mismatch': 'Retained: lease binding conflicts with the registry or another lease; inspect worktree list/audit and resolve ownership before retrying cleanup-terminal.',
                    'branch_mismatch': 'Retained: checkout branch or released pool tip differs from the lease; inspect worktree audit and its current owner before retrying cleanup-terminal.',
                    'cas_conflict': 'Cleanup incomplete: checkout HEAD changed during verification; inspect remaining worktree and branch state before retrying cleanup-terminal.',
                    'worktree_mismatch': 'Retained: checkout path or repository differs from the registered lease; verify repository configuration and worktree audit before retrying cleanup-terminal.',
                }.get(reason, 'Cleanup incomplete; preserve remaining resources, verify clean state and trusted merge evidence, then retry cleanup-terminal.')
                warning = {'lease_id': lease['lease_id'], 'worktree': lease['worktree_path'],
                           'branch': lease['branch'], 'reason': reason,
                           'message': message}
                warnings.append(warning)
                payload = json.dumps({'operator': identity, **warning})
                with journal.transaction(path) as conn:
                    if not conn.execute('''SELECT 1 FROM owner_events WHERE task_ref=?
                        AND kind='terminal_worktree_warning' AND payload_json=?''', (task_ref, payload)).fetchone():
                        owner._event(conn, task_ref, journal.current_epoch(conn, task_ref, 'owner'),
                                     'terminal_worktree_warning', payload=json.loads(payload))
    return {'cleaned': cleaned, 'warnings': warnings}


def _managed_auth(path, action, auth):
    if isinstance(auth, dict) and "operation_id" in auth:
        owner_broker._object(auth, {"operation_id", "hapi_session_id", "credential"},
                             {"operation_id", "hapi_session_id", "credential"})
        if not all(owner_broker._string(auth[key]) for key in auth):
            raise Error("invalid_auth")
        actor = owner.require_worker(path, auth["operation_id"], credential=auth["credential"],
                                     session=auth["hapi_session_id"])
        if action not in GIT_ACTIONS:
            raise Error("worker_scope_denied")
        return actor
    owner_broker._object(auth, {"task_ref", "owner_epoch", "hapi_session_id", "credential"},
                         {"task_ref", "owner_epoch", "hapi_session_id", "credential"})
    if not all(owner_broker._string(auth[key]) for key in ("task_ref", "hapi_session_id", "credential")) \
            or type(auth["owner_epoch"]) is not int or auth["owner_epoch"] < 1:
        raise Error("invalid_auth")
    return owner.require_owner(path, auth["task_ref"], "inspect" if action == "worktree.audit" else action, credential=auth["credential"],
                               session=auth["hapi_session_id"], expected_epoch=auth["owner_epoch"])


def managed_git(path, action, params, actor):
    """Authorize immutable lease bindings and journal intent before any mutation."""
    from bridge.fs_helper import repositories, validate_branch, validate_push_ref, validate_message, repo_limits
    if action == "git.push" and actor.get("slot_role") == "secondary_owner":
        raise Error("secondary_owner_forbidden")
    allowed = ({"request_id", "lease_id", "repo_id", "worktree", "branch", "task_ref"} if action != "worktree.list" else {"task_ref", "request_id"}) | {
        "git.status": set(), "git.commit": {"paths", "staged", "message", "old_oid"},
        "git.update_ref": {"old_oid", "new_oid"}, "worktree.acquire": {"base_ref", "base_oid", "work_item_id", "operation_id"},
        "worktree.release": {"allow_dirty"}, "worktree.list": set(), "worktree.audit": set(),
        "git.push": {"expected_head", "expected_remote_oid", "allow_non_fast_forward"}}[action]
    owner_broker._object(params, allowed)
    if action == "git.push" and "branch" in params and "repo_id" in params:
        config = repositories()
        validate_push_ref(params["branch"], config["repos"].get(params["repo_id"], {}))
    if params.get("task_ref", actor["task_ref"]) != actor["task_ref"]:
        raise Error("task_mismatch")
    if actor["kind"] == "worker" and action not in GIT_ACTIONS:
        raise Error("worker_scope_denied")
    with _MANAGED_LOCK:
        if action == "worktree.list":
            with closing(journal.connect(path)) as conn:
                return [dict(row) for row in conn.execute("SELECT * FROM worktree_leases WHERE task_ref=?",
                                                         (actor["task_ref"],))]
        if action == "worktree.audit":
            return _worktree_audit(path, params.get("repo_id"))
        request_id = params.get("request_id", uuid.uuid4().hex)
        if not isinstance(request_id, str) or not re_request_id(request_id):
            raise Error("invalid_request")
        fingerprint = hashlib.sha256(json.dumps({"action": action, "params": params,
            "actor": {key: actor.get(key) for key in ("kind", "task_ref", "operation_id", "owner_epoch")}},
            sort_keys=True).encode()).hexdigest()
        with journal.transaction(path) as conn:
            previous = conn.execute("SELECT * FROM git_operations WHERE request_id=?", (request_id,)).fetchone()
            if previous:
                if previous["request_sha256"] != fingerprint:
                    raise Error("request_conflict")
                if previous["status"] == "ok":
                    return json.loads(previous["result_json"])
                if previous["status"] == "failed":
                    raise Error(json.loads(previous["result_json"])["error_code"])
                raise Error("operation_pending")
            if action == "worktree.acquire":
                if not owner_broker._string(params.get("work_item_id")) or params["work_item_id"] == "owner":
                    raise Error("invalid_request")
                config = repositories()
                spec = config["repos"].get(params.get("repo_id"))
                if not isinstance(spec, dict) or spec.get("kind", "standard") not in ("standard", "monorepo_pool", "android_subproject"):
                    raise Error("unsupported_repo")
                max_slots, _, _ = repo_limits(config, spec)
                lease_id = uuid.uuid4().hex
                worktree = os.path.join(config["worktree_root"], params["repo_id"], lease_id)
                branch = validate_branch(params.get("branch"), spec)
                if "base_ref" in params and "base_oid" in params and params["base_ref"] != params["base_oid"]:
                    raise Error("invalid_request")
                operation_id = params.get("operation_id")
                if operation_id:
                    op = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
                    if not op or op["task_ref"] != actor["task_ref"] or op["work_item_id"] != params["work_item_id"] \
                            or op["lease_id"] or op["state"] not in owner.WORKER_ACTIVE_STATES or (
                            op["caller_owner_epoch"] is not None and op["caller_owner_epoch"] != actor["owner_epoch"]):
                        raise Error("lease_mismatch")
                busy_row = conn.execute(
                    "SELECT lease_id FROM worktree_leases WHERE repo_id=? AND branch=? "
                    "AND status IN ('intent','active','releasing','unknown') LIMIT 1",
                    (params["repo_id"], branch)).fetchone()
                if busy_row:
                    now = time.time()
                    conn.execute("INSERT INTO git_operations (request_id,lease_id,action,task_ref,actor_kind,operation_id,"
                        "repo,worktree,branch,old_oid,new_oid,status,request_sha256,result_json,created_at,updated_at) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (request_id, busy_row["lease_id"], action,
                        actor["task_ref"], actor["kind"], actor.get("operation_id"), spec["path"], worktree, branch,
                        None, None, "failed", fingerprint, json.dumps({"error_code": "branch_busy"}), now, now))
                    conn.commit()
                    raise Error("branch_busy")
                prev_lease_row = conn.execute(
                    "SELECT lease_id, task_ref FROM worktree_leases WHERE repo_id=? AND branch=? AND status='released' "
                    "ORDER BY released_at DESC LIMIT 1", (params["repo_id"], branch)).fetchone()
                if prev_lease_row and prev_lease_row["task_ref"] != actor["task_ref"]:
                    now = time.time()
                    conn.execute("INSERT INTO git_operations (request_id,lease_id,action,task_ref,actor_kind,operation_id,"
                        "repo,worktree,branch,old_oid,new_oid,status,request_sha256,result_json,created_at,updated_at) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (request_id, prev_lease_row["lease_id"], action,
                        actor["task_ref"], actor["kind"], actor.get("operation_id"), spec["path"], worktree, branch,
                        None, None, "failed", fingerprint, json.dumps({"error_code": "branch_denied"}), now, now))
                    conn.commit()
                    raise Error("branch_denied")
                held = conn.execute("SELECT slot_name FROM worktree_leases WHERE repo_id=? "
                    "AND status IN ('intent','active','releasing','unknown')", (params["repo_id"],)).fetchall()
                slot_name = None
                if max_slots is not None and len(held) >= max_slots:
                    now = time.time()
                    conn.execute("INSERT INTO git_operations (request_id,lease_id,action,task_ref,actor_kind,"
                        "repo,worktree,branch,status,request_sha256,result_json,created_at,updated_at) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", (request_id, lease_id, action, actor["task_ref"],
                        actor["kind"], spec["path"], worktree, branch, "failed", fingerprint,
                        json.dumps({"error_code": "pool_exhausted"}), now, now))
                    conn.commit()
                    raise Error("pool_exhausted")
                if spec.get("kind") == "monorepo_pool":
                    occupied = {row["slot_name"] for row in held}
                    slot_name = next(f"slot-{i}" for i in range(1, max_slots + 1) if f"slot-{i}" not in occupied)
                    worktree = os.path.join(config["worktree_root"], params["repo_id"], slot_name)
                previous_lease_id = prev_lease_row["lease_id"] if prev_lease_row else None
                now = time.time()
                conn.execute("INSERT INTO worktree_leases (lease_id,repo_id,repo,worktree_path,branch,previous_lease_id,slot_name,task_ref,"
                    "work_item_id,operation_id,actor_kind,owner_epoch,status,created_at,updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (lease_id, params["repo_id"], spec["path"], worktree,
                    branch, previous_lease_id, slot_name, actor["task_ref"], params["work_item_id"], operation_id, actor["kind"],
                    actor["owner_epoch"], "intent", now, now))
                lease = dict(conn.execute("SELECT * FROM worktree_leases WHERE lease_id=?", (lease_id,)).fetchone())
                forwarded = {"repo_id": lease["repo_id"], "branch": branch, "lease_id": lease_id,
                             "base_ref": params.get("base_ref", params.get("base_oid", "main"))}
                if slot_name:
                    forwarded["slot_name"] = slot_name
            else:
                if action == "git.push" and not params.get("lease_id"):
                    row = conn.execute("SELECT * FROM worktree_leases WHERE repo_id=? AND branch=? AND task_ref=? "
                        "ORDER BY created_at DESC LIMIT 1", (params.get("repo_id"), params.get("branch"), actor["task_ref"])).fetchone()
                else:
                    row = conn.execute("SELECT * FROM worktree_leases WHERE lease_id=?", (params.get("lease_id"),)).fetchone()
                if not row or row["task_ref"] != actor["task_ref"]:
                    raise Error("task_mismatch")
                lease = dict(row)
                if lease["status"] != "active" and not (action == "git.push" and lease["status"] == "released"):
                    raise Error("lease_inactive")
                if action != "git.status":
                    config = repositories()
                    spec = config["repos"].get(lease["repo_id"])
                    if not isinstance(spec, dict) or spec.get("kind", "standard") not in ("standard", "monorepo_pool", "android_subproject") \
                            or spec["path"] != lease["repo"]:
                        raise Error("lease_mismatch")
                    validate_push_ref(lease["branch"], spec)
                    if action == "git.push" and "branch" in params:
                        validate_push_ref(params["branch"], spec)
                for key, column in (("repo_id", "repo_id"), ("worktree", "worktree_path"), ("branch", "branch")):
                    if key in params and params[key] != lease[column]:
                        raise Error("lease_mismatch")
                if actor["kind"] == "worker":
                    op = conn.execute("SELECT * FROM operations WHERE operation_id=?", (actor["operation_id"],)).fetchone()
                    caller_role = op["caller_slot_role"] if op and "caller_slot_role" in op.keys() else "owner"
                    slot = conn.execute(f"SELECT * FROM {journal.slot_table(caller_role)} WHERE task_ref=?",
                                        (actor["task_ref"],)).fetchone()
                    primary_slot = conn.execute("SELECT * FROM owner_slots WHERE task_ref=?",
                                                (actor["task_ref"],)).fetchone() if caller_role == "secondary_owner" else slot
                    lease_epoch_ok = (slot is not None and slot["owner_epoch"] == lease["owner_epoch"]) or (
                        caller_role == "secondary_owner" and primary_slot is not None
                        and primary_slot["status"] == "ready" and primary_slot["owner_epoch"] == lease["owner_epoch"])
                    if not op or op["lease_id"] != lease["lease_id"] or lease["operation_id"] != actor["operation_id"] \
                            or op["work_item_id"] != lease["work_item_id"] or not slot \
                            or not lease_epoch_ok or slot["status"] != "ready" or (
                            op["caller_owner_epoch"] is not None and op["caller_owner_epoch"] != slot["owner_epoch"]):
                        raise Error("worker_scope_denied")
                    if journal.root_held(conn, actor["task_ref"]):
                        raise Error("owner_held")
                forwarded = {key: value for key, value in params.items() if key in
                             {"paths", "staged", "message", "old_oid", "new_oid", "allow_dirty", "expected_head", "expected_remote_oid", "allow_non_fast_forward"}}
                forwarded.update(repo_id=lease["repo_id"], worktree=lease["worktree_path"], branch=lease["branch"])
                if action == "git.push":
                    forwarded["base_oid"] = lease["base_oid"]
            if action == "git.commit":
                validate_message(params.get("message"))
            now = time.time()
            conn.execute("INSERT INTO git_operations (request_id,lease_id,action,task_ref,actor_kind,operation_id,"
                "repo,worktree,branch,old_oid,new_oid,status,request_sha256,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (request_id, lease["lease_id"], action, actor["task_ref"],
                actor["kind"], actor.get("operation_id"), lease["repo"], lease["worktree_path"], lease["branch"],
                params.get("old_oid"), params.get("new_oid"), "intent", fingerprint, now, now))
        try:
            value = _push_bundle(forwarded, spec, config) if action == "git.push" else _git_helper(action, forwarded)
            result = {**value, "lease_id": lease["lease_id"], "request_id": request_id}
            if action == "worktree.acquire":
                result["previous_lease_id"] = lease.get("previous_lease_id")
        except Exception as exc:
            code = str(exc) if str(exc) in MANAGED_ERRORS else "managed_git_failed"
            status = "unknown" if code in ("helper_unavailable", "git_failed", "managed_git_failed", "push_unknown") else "failed"
            now = time.time()
            with journal.transaction(path) as conn:
                conn.execute("UPDATE git_operations SET status=?,result_json=?,updated_at=? WHERE request_id=?",
                    (status, json.dumps({"error_code": code, **({"allow_non_fast_forward": params.get("allow_non_fast_forward", False)}
                        if action == "git.push" else {})}), now, request_id))
                if action == "worktree.acquire":
                    conn.execute("UPDATE worktree_leases SET status=?,updated_at=? WHERE lease_id=?",
                                 (status, now, lease["lease_id"]))
            raise Error(code) from None
        now = time.time()
        with journal.transaction(path) as conn:
            conn.execute("UPDATE git_operations SET status='ok',old_oid=?,new_oid=?,result_json=?,updated_at=? "
                "WHERE request_id=?", (result.get("old_oid"), result.get("new_oid", result.get("head_oid")),
                json.dumps(result), now, request_id))
            if action == "worktree.acquire":
                conn.execute("UPDATE worktree_leases SET status='active',base_oid=?,new_oid=?,updated_at=? WHERE lease_id=?",
                    (result["base_oid"], result["head_oid"], now, lease["lease_id"]))
                if lease["operation_id"]:
                    conn.execute("UPDATE operations SET lease_id=? WHERE operation_id=?",
                                 (lease["lease_id"], lease["operation_id"]))
            elif action == "worktree.release":
                conn.execute("UPDATE worktree_leases SET status='released',released_at=?,updated_at=?,new_oid=? WHERE lease_id=?",
                             (now, now, result["head_oid"], lease["lease_id"]))
            elif action in ("git.commit", "git.update_ref"):
                conn.execute("UPDATE worktree_leases SET old_oid=?,new_oid=?,updated_at=? WHERE lease_id=?",
                             (result["old_oid"], result["new_oid"], now, lease["lease_id"]))
        return result


AUDIT_DEADLINE_SECONDS = 90


def _worktree_audit(path, repo_id=None):
    from bridge.fs_helper import repositories
    config = repositories()
    if repo_id is not None and repo_id not in config["repos"]:
        raise Error("invalid_repo")
    selected = [repo_id] if repo_id is not None else sorted(config["repos"])
    with closing(journal.connect(path)) as conn:
        leases = [dict(row) for row in conn.execute("SELECT * FROM worktree_leases") if row["repo_id"] in selected]
    actual = []
    truncated = False
    deadline = time.monotonic() + AUDIT_DEADLINE_SECONDS
    for registered in selected:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            truncated = True
            break
        actual.extend(_git_helper("worktree.audit", {"repo_id": registered}))
    occupied = [row for row in leases if row["status"] in ("intent", "active", "releasing", "unknown")]
    actual_paths = {(row["repo_id"], row["worktree"]) for row in actual if row.get("exists_on_disk", True)}
    root = Path(config["worktree_root"])
    known_paths = {(row["repo_id"], row["worktree_path"]) for row in leases}
    orphaned = [row for row in actual if root in Path(row["worktree"]).parents
                and (row["repo_id"], row["worktree"]) not in known_paths]
    # Core cannot inspect host paths; presence comes from helper observations.
    return {"leases": leases, "actual_worktrees": actual, "orphaned_managed": orphaned,
            "missing_on_disk": [row for row in occupied if (row["repo_id"], row["worktree_path"]) not in actual_paths],
            "unknown_leases": [row for row in leases if row["status"] == "unknown"],
            "audit_truncated": truncated}


def _push_bundle(params, spec, config):
    from bridge.fs_helper import repo_limits, validate_push_ref
    branch = validate_push_ref(params["branch"], spec)
    allow_non_fast_forward = params.get("allow_non_fast_forward", False)
    if type(allow_non_fast_forward) is not bool:
        raise Error("invalid_request")
    remote_repo = spec.get("remote_repo")
    remote = spec.get("remote_url")
    github = False
    if remote is None:
        if not isinstance(remote_repo, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", remote_repo):
            raise Error("push_remote_unconfigured")
        remote = "https://github.com/" + remote_repo + ".git"
        github = True
    elif isinstance(remote, str) and remote.startswith("https://github.com/"):
        if remote != "https://github.com/" + str(remote_repo) + ".git":
            raise Error("push_remote_unconfigured")
        github = True
    elif isinstance(remote, str) and remote.startswith("https://"):
        parsed = urlsplit(remote)
        if not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise Error("push_remote_unconfigured")
    elif not isinstance(remote, str) or not (remote.startswith("/") or remote.startswith("file:///")):
        raise Error("push_remote_unconfigured")
    expected = params.get("expected_remote_oid", "")
    if not isinstance(expected, str) or (expected and not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", expected)):
        raise Error("old_oid_required_or_invalid")
    flags = ["-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false", "-c", "protocol.ext.allow=never",
             "-c", "credential.helper=", "-c", "diff.external=", "-c", "core.attributesFile=/dev/null",
             "-c", "core.pager=cat", "-c", "fetch.fsckObjects=true", "-c", "transfer.fsckObjects=true"]
    env = {"PATH": "/usr/bin:/bin", "HOME": "/nonexistent", "LC_ALL": "C", "GIT_CONFIG_NOSYSTEM": "1",
           "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_TERMINAL_PROMPT": "0", "GIT_SSH_COMMAND": "/bin/false",
           "GIT_ALLOW_PROTOCOL": "file:https", "GIT_ATTR_NOSYSTEM": "1", "TMPDIR": tempfile.gettempdir()}
    if github:
        helper = os.environ.get("COCODB_GH", str(ROOT / "bin/gh-cocodb-agent"))
        flags += ["-c", "credential.helper=!" + shlex.quote(helper) + " auth git-credential"]
        # The helper receives only its dedicated credential inputs.
        for key in ("GH_CONFIG_DIR", "COCODB_GH_TOKEN_FILE", "COCODB_GH_CONFIG", "GH_TOKEN", "GITHUB_TOKEN"):
            if key in os.environ:
                env[key] = os.environ[key]
    def run(*args, push=False, optional=False):
        try:
            result = subprocess.run(["/usr/bin/git", *flags, *args], capture_output=True, env=env, timeout=120, shell=False)
        except (OSError, subprocess.SubprocessError):
            raise Error("push_unknown" if push else "bundle_invalid") from None
        if result.returncode:
            if optional:
                return None
            if push:
                err = (result.stderr + result.stdout).lower()
                raise Error("cas_conflict" if b"stale info" in err or b"fetch first" in err else "push_failed")
            raise Error("bundle_invalid")
        return result.stdout.decode("utf-8", errors="replace").strip()
    with tempfile.TemporaryDirectory(prefix="cocodb-push-") as folder:
        bare = str(Path(folder) / "repo.git")
        bundle = Path(folder) / "branch.bundle"
        run("init", "--bare", bare)
        prerequisite = None
        fetched = set()
        for candidate in dict.fromkeys((params.get("base_oid"), expected)):
            if not candidate:
                continue
            if not isinstance(candidate, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", candidate):
                raise Error("old_oid_required_or_invalid")
            if run("-C", bare, "fetch", "--no-tags", "--", remote, candidate, optional=True) is not None:
                fetched.add(candidate)
                if prerequisite is None:
                    prerequisite = candidate
        if prerequisite is None and params.get("base_oid"):
            # Remotes without allowReachableSHA1InWant still expose protected base refs.
            for base_ref in ("refs/heads/main", "refs/heads/master"):
                if run("-C", bare, "fetch", "--no-tags", "--", remote, base_ref, optional=True) is not None:
                    if run("-C", bare, "rev-parse", "--verify", params["base_oid"] + "^{commit}", optional=True) == params["base_oid"]:
                        fetched.add(params["base_oid"])
                        prerequisite = params["base_oid"]
                        break
        if spec.get("kind") == "monorepo_pool" and not prerequisite:
            # Never export full monorepo ancestry to an empty/unprimed remote.
            raise Error("bundle_too_large")
        export_params = {key: params[key] for key in ("repo_id", "branch", "expected_head", "base_oid") if key in params}
        if prerequisite:
            export_params["prerequisite_oid"] = prerequisite
        exported = _git_helper("git.bundle_export", export_params)
        _, _, maximum = repo_limits(config, spec)
        try:
            if not isinstance(exported["head_oid"], str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", exported["head_oid"]):
                raise ValueError()
            encoded = exported["bundle_base64"]
            if not isinstance(encoded, str) or len(encoded) > ((maximum + 2) // 3) * 4:
                raise ValueError()
            payload = base64.b64decode(encoded, validate=True)
            if (type(exported["size_bytes"]) is not int or len(payload) != exported["size_bytes"]
                    or len(payload) > maximum or hashlib.sha256(payload).hexdigest() != exported["sha256"]):
                raise ValueError()
        except (KeyError, TypeError, ValueError):
            raise Error("bundle_invalid") from None
        bundle.write_bytes(payload)
        refs = run("-C", bare, "bundle", "list-heads", str(bundle)).splitlines()
        ref = "refs/heads/" + branch
        if refs != [exported["head_oid"] + " " + ref]:
            raise Error("bundle_invalid")
        run("-C", bare, "fetch", "--no-tags", str(bundle), ref + ":" + ref)
        head = run("-C", bare, "rev-parse", "--verify", ref + "^{commit}")
        if head != exported["head_oid"] or (params.get("expected_head") is not None and head != params["expected_head"]):
            raise Error("bundle_invalid")
        if expected and not allow_non_fast_forward:
            if expected not in fetched or run("-C", bare, "merge-base", "--is-ancestor", expected, head,
                                               optional=True) is None:
                raise Error("cas_conflict")
        run("-C", bare, "push", "--porcelain", "--force-with-lease=" + ref + ":" + expected,
            "--", remote, ref + ":" + ref, push=True)
    return {"branch": branch, "head_oid": head, "size_bytes": len(payload), "pushed": True,
            "allow_non_fast_forward": allow_non_fast_forward, "create_only": not bool(expected)}


def re_request_id(value):
    return 0 < len(value) <= 128 and all(char.isascii() and (char.isalnum() or char in "_-") for char in value)


def _bounded_utf8(value, maximum):
    if not isinstance(value, str):
        return False
    try:
        return len(value.encode("utf-8")) <= maximum
    except UnicodeError:
        return False


def _worker_result_params(params, operation_id):
    owner_broker._object(params, {"operation_id", "outcome", "summary", "evidence_refs"},
                         {"outcome", "summary"})
    selected = params.get("operation_id", operation_id)
    if not owner_broker._string(selected) or selected != operation_id:
        raise Error("worker_scope_denied")
    outcome = params["outcome"]
    if not isinstance(outcome, str) or outcome not in journal.RESULT_STATES:
        raise Error("invalid_outcome")
    summary = params["summary"]
    if not owner_broker._string(summary) or not _bounded_utf8(summary, MAX_WORKER_RESULT_SUMMARY_BYTES):
        raise Error("invalid_summary")
    refs = params.get("evidence_refs", [])
    if (not isinstance(refs, list) or len(refs) > MAX_WORKER_RESULT_EVIDENCE_REFS
            or not all(_bounded_utf8(ref, MAX_WORKER_RESULT_EVIDENCE_REF_BYTES) for ref in refs)):
        raise Error("invalid_evidence_refs")
    return outcome, summary, refs


def _result_marker(text, operation_id):
    if not isinstance(text, str):
        return None
    marker, fence = None, None
    for line in text.splitlines():
        match = re.match(r'^[ \t]{0,3}(`{3,}|~{3,})(.*)$', line)
        if match:
            delimiter, rest = match.groups()
            if fence is None:
                fence = delimiter
            elif delimiter.startswith(fence) and not rest.strip():
                fence = None
        if line.startswith(hapi.WORKER_RESULT_MARKER.rstrip()):
            if fence is not None or marker is not None or not line.startswith(hapi.WORKER_RESULT_MARKER):
                return None
            marker = line[len(hapi.WORKER_RESULT_MARKER):]
    if (not marker or not marker.startswith('{') or not marker.endswith('}')
            or not _bounded_utf8(marker, MAX_REQUEST_BYTES)):
        return None

    def unique_object(pairs):
        value = dict(pairs)
        if len(value) != len(pairs):
            raise ValueError('duplicate result field')
        return value

    try:
        params = json.loads(marker, object_pairs_hook=unique_object)
        if not isinstance(params, dict) or 'operation_id' not in params:
            return None
        return _worker_result_params(params, operation_id)
    except (ValueError, RecursionError):
        return None


def _collect_operation(path, op, client):
    """Observe one durable operation; accept only its own result contract."""
    ident = op['operation_id']
    with journal.connect(path) as conn:
        if op['state'] not in journal.LIVE_STATES or not journal.operation_current(conn, op, allow_stale_caller=True):
            return None
        notice = hapi.result_notice_record(conn, ident)
        is_review = journal.is_review_operation(conn, op)
        strict = notice is not None and op['kind'] == 'worker' and not is_review
        plan = conn.execute('SELECT * FROM reviews WHERE operation_id=?', (ident,)).fetchone() if is_review else None
        associated = bool(is_review and plan and plan['state'] == 'dispatched' and review._associated_review(conn, plan, op))
        bound = hapi.managed_operation_binding(conn, op)
        if op['kind'] == 'owner':
            slot = owner._slot(conn, op['task_ref'], op['work_item_id'])
            if not slot or slot['current_native_session_id'] or op['state'] == 'running':
                return None  # Owner readiness is not a worker result.
            instance = conn.execute('SELECT * FROM owner_instances WHERE task_ref=? AND owner_epoch=? AND slot_role=?',
                                    (op['task_ref'], op['owner_epoch'], op['work_item_id'])).fetchone()
            bound = bool(instance and instance['operation_id'] == ident and instance['hapi_session_id'] == op['hapi_session_id']
                         and instance['ended_at'] is None and instance['superseded_by_epoch'] is None)
        elif strict:
            bound = hapi.result_notice_bound(conn, op, allow_intent=True)
        elif not is_review and op['kind'] in ('worker', 'tool') and op['hapi_session_id']:
            # Legacy dispatches may predate managed native binding. A unique
            # persisted HAPI session still supplies the existing inactive/result
            # contract; it does not by itself prove an idle turn.
            bound = not conn.execute('SELECT 1 FROM operations WHERE hapi_session_id=? AND operation_id!=?',
                                     (op['hapi_session_id'], ident)).fetchone()
    status, last, sample = 'unbound', None, None
    if is_review and not associated and (op['kind'] != 'worker' or op['state'] not in ('delivering', 'delivery_unknown')):
        status = 'review_identity_unresolved'
    elif op['kind'] not in ('worker', 'tool', 'owner'):
        status = 'unsupported_operation_kind'
    elif bound and op['hapi_session_id']:
        try:
            sample = hapi.operation_observation(client, op, cover_dispatch=is_review)
        except (hapi.HapiError, ValueError, KeyError, TypeError, OSError):
            pass
        status, last = hapi.classify_observation(op, sample, strict=strict, review=associated)
    if strict and bound and notice['kind'] == 'worker_result_notice_intent' and sample:
        # An ACK lost after POST is resolved by the exact localId's invocation
        # or queue receipt, not by replaying the prompt.
        tail = hapi.dispatch_frames(op, sample)
        if tail and any(hapi._frame(item)[0] == 'agent' for item in tail):
            hapi._delivery_state(path, op, op['state'], result_notice=True, accepted=True)
    accepted, incomplete_artifact = None, None
    if sample and sample['stable'] and (not is_review or associated):
        session = sample['session']
        bg = session.get('backgroundTaskCount')
        idle = session.get('thinking') is False and (bg is None or type(bg) is int and bg == 0)
        if is_review and associated:
            try:
                unaccepted = {}
                accepted = review.collect_result(path, dict(plan), client,
                    artifacts=_observed_review_artifacts(path, op), sample=sample, unaccepted=unaccepted)
                if unaccepted:
                    sample, incomplete_artifact = unaccepted['sample'], unaccepted['artifact_sha256']
                    status, last = hapi.classify_observation(op, sample, review=True, artifact_incomplete=True)
            except (hapi.HapiError, review.Blocked, ValueError, KeyError, TypeError, OSError):
                status = 'review_evidence_unavailable'
        elif strict and idle and bound:
            result = _result_marker(hapi._last_result_agent_text(sample['messages'], op['hapi_session_id']), ident)
            if result is not None:
                with journal.transaction(path) as conn:
                    current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (ident,)).fetchone()
                    if (journal.same_operation(current, op) and current['state'] == op['state'] and current['state'] in journal.LIVE_STATES
                            and journal.operation_current(conn, current, allow_stale_caller=True)
                            and hapi.result_notice_bound(conn, current) and not journal.is_review_operation(conn, current)):
                        accepted = journal._finish_operation(conn, ident, *result)
        elif op['kind'] == 'tool':
            # Only the established native result contract is a fallback; its
            # issue receipt remains the original caller's responsibility.
            text = hapi.tool_terminal_text(op, sample)
            if text is not None:
                try:
                    with journal.transaction(path) as conn:
                        current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (ident,)).fetchone()
                        if (journal.same_operation(current, op) and current['state'] == op['state'] and current['state'] in journal.LIVE_STATES
                                and journal.operation_current(conn, current, allow_stale_caller=True)):
                            refs = tool_roles.result_refs(conn, current, text, json.loads(current['evidence_refs'] or '[]'))
                            accepted = journal._finish_operation(conn, ident, 'result_received', text, refs)
                except ValueError:
                    status = 'tool_result_unproven'
        elif op['kind'] == 'worker' and not strict and not is_review and session.get('active') is False:
            result = hapi._inspect_message_result(ident, session, sample['messages'], client)
            if result['completed'] and result['assistant_text']:
                accepted = hapi.finalize_worker_exit(path, ident, result, session, expected=op)
                if accepted['state'] != 'completed':
                    accepted = None
    if accepted is not None:
        if accepted['kind'] == 'worker':
            try:
                owner.flush_worker(path, ident, client)
            except Exception:
                pass  # The existing durable outbox owns delivery recovery.
        return accepted
    # Only seek additional delivery evidence when the observation leaves delivery unconfirmed.
    # queued-state is readback of the SAME localId, never another message POST.
    if (sample and status == 'delivery_unconfirmed' and op['local_id']
            and op['state'] in ('delivering', 'delivery_unknown')
            and time.time() - op['updated_at'] >= hapi.delivering_timeout_seconds()):
        try:
            queued = hapi.queued_state(client, op)
            if queued == 'delivering':
                hapi._delivery_state(path, op, queued, result_notice=strict, accepted=True)
                if is_review and op['state'] == 'delivery_unknown':
                    # A queue ACK resolves the state, not the delivery age.
                    fresh = journal.operation(path, ident)
                    if not journal.same_operation(fresh, op) or fresh['state'] != queued:
                        return None
                    op = fresh
                status = 'delivery_blocked'
            elif queued == 'running':
                hapi._delivery_state(path, op, queued, result_notice=strict, accepted=True)
                fresh = journal.operation(path, ident)
                if not journal.same_operation(fresh, op) or fresh['state'] not in journal.LIVE_STATES:
                    return None
                op = fresh
                status, last = hapi.classify_observation(op, sample, strict=strict, invoked=True, review=associated)
        except (hapi.HapiError, ValueError, TypeError):
            pass
    with journal.transaction(path) as conn:
        current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (ident,)).fetchone()
        if (not journal.same_operation(current, op) or current['state'] not in journal.LIVE_STATES
                or current['state'] != op['state'] or not journal.operation_current(conn, current, allow_stale_caller=True)):
            return None
        now = time.time()
        if is_review:
            latest = conn.execute('SELECT * FROM reviews WHERE operation_id=?', (ident,)).fetchone()
            if not associated or not journal.same_review(latest, plan) or not review.idle_timeout_current(conn, latest, current):
                # Missing review association bars all result/idle evidence,
                # but not delivery-only readback on the exact managed binding.
                if (associated or status not in ('delivery_unconfirmed', 'delivery_blocked')
                        or not hapi.managed_operation_binding(conn, current)):
                    status = 'review_identity_unresolved'
                last, sample = None, None
            observation = hapi.record_observation(conn, current, status, last, now, review=True, sample=sample)
            if observation and observation['status'] == 'idle_without_result':
                # No persisted/historical sample can terminalize a review. The
                # fresh matching turn is rechecked in the same journal transaction.
                return review.finish_idle_timeout(conn, plan, current, sample, observation, now,
                                                  incomplete_artifact=incomplete_artifact)
            return None
        hapi.record_observation(conn, current, status, last, now)
        if strict and status == 'idle_without_result' and hapi.result_notice_bound(conn, current):
            event_id = 'idle-without-result:' + ident
            if not conn.execute('SELECT 1 FROM owner_events WHERE event_id=?', (event_id,)).fetchone():
                journal._operation_audit(conn, event_id, op['task_ref'], op['caller_owner_epoch'] or op['owner_epoch'],
                    'idle_without_result', {'operation_id': ident, 'completed': False}, now)
    return None


def _sweep_worker_results(path, client):
    """One tick sweeps all actual operation types, not just strict workers."""
    with journal.connect(path) as conn:
        candidates = [dict(row) for row in conn.execute('SELECT * FROM operations WHERE state IN (' +
            ','.join('?' for _ in journal.LIVE_STATES) + ') ORDER BY operation_id', journal.LIVE_STATES)]
    for op in candidates:
        try:
            _collect_operation(path, op, client)
        except (hapi.HapiError, ValueError, KeyError, TypeError, OSError, journal.sqlite3.Error):
            continue


def handle_request(raw, plane, *, path=None, client_factory=None):
    client = None
    credential = None
    try:
        if len(raw) > MAX_TASK_BYTES:
            raise Error("request_too_large")
        try:
            data = json.loads(raw)
        except (ValueError, UnicodeError):
            raise Error("invalid_json") from None
        owner_broker._object(data, {"schema_version", "action", "params", "auth"},
                             {"schema_version", "action", "params"})
        if data["schema_version"] != SCHEMA:
            raise Error("invalid_schema_version")
        action = data["action"]
        if not isinstance(action, str):
            raise Error("unknown_action")
        if len(raw) > (MAX_TASK_BYTES if action.startswith("task.") else MAX_REQUEST_BYTES):
            raise Error("request_too_large")
        if action not in (OWNER_ACTIONS | WORKER_ACTIONS if plane == "owner" else RUNNER_ACTIONS):
            raise Error("unknown_action")
        params = data["params"]
        if not isinstance(params, dict):
            raise Error("invalid_request")
        path = path or journal.journal_path()
        if plane == "runner":
            value = _runner(path, action, params)
        elif action in MANAGED_ACTIONS:
            auth = data.get("auth")
            credential = auth.get("credential") if isinstance(auth, dict) else None
            actor = _managed_auth(path, action, auth)
            value = managed_git(path, action, params, actor)
        elif action in TOOL_ACTIONS:
            auth = data.get("auth")
            if not isinstance(auth, dict):
                raise Error("invalid_auth")
            if "operation_id" in auth:
                owner_broker._object(auth, {"operation_id", "hapi_session_id", "credential"},
                                     {"operation_id", "hapi_session_id", "credential"})
                if not all(owner_broker._string(v) for v in auth.values()):
                    raise Error("invalid_auth")
                credential = auth["credential"]
                actor = owner.require_worker(path, auth["operation_id"], credential=credential,
                                             session=auth["hapi_session_id"])
                actor["credential"] = credential
            else:
                owner_broker._object(auth, {"task_ref", "owner_epoch", "hapi_session_id", "credential"},
                                     {"task_ref", "owner_epoch", "hapi_session_id", "credential"})
                if not all(owner_broker._string(auth[k]) for k in ("task_ref", "hapi_session_id", "credential")) or type(auth["owner_epoch"]) is not int:
                    raise Error("invalid_auth")
                credential = auth["credential"]
                actor = owner.require_owner(path, auth["task_ref"], "dispatch", credential=credential,
                                            session=auth["hapi_session_id"], expected_epoch=auth["owner_epoch"])
            if action != 'tool.inspect':
                client = client_factory() if client_factory else owner_broker._client()
            value = tool_roles.execute(path, action, params, actor, client, client_factory=client_factory)
        elif action == "worker.probe":
            owner_broker._object(params, set())
            auth = owner_broker._object(data.get("auth"),
                {"operation_id", "hapi_session_id", "credential"},
                {"operation_id", "hapi_session_id", "credential"})
            if not all(owner_broker._string(auth[key]) for key in auth):
                raise Error("invalid_auth")
            credential = auth["credential"]
            actor = owner.require_worker(path, auth["operation_id"], credential=credential,
                                         session=auth["hapi_session_id"])
            value = {"ok": True, **actor}
        elif action == "worker.result":
            auth = owner_broker._object(data.get("auth"),
                {"operation_id", "hapi_session_id", "credential"},
                {"operation_id", "hapi_session_id"})
            if not owner_broker._string(auth.get("credential")):
                raise Error("worker_credential_required")
            credential = auth["credential"]
            if not all(owner_broker._string(auth[key]) for key in ("operation_id", "hapi_session_id")):
                raise Error("invalid_auth")
            actor = owner.require_worker(path, auth["operation_id"], credential=credential,
                                         session=auth["hapi_session_id"], include_operation=True)
            outcome, summary, refs = _worker_result_params(params, actor["operation_id"])
            accepted = actor['_operation']
            with journal.connect(path) as conn:
                is_review = journal.is_review_operation(conn, accepted)
                plan = conn.execute('SELECT * FROM reviews WHERE operation_id=?', (accepted['operation_id'],)).fetchone() if is_review else None
            if is_review and journal.RESULT_STATES[outcome] == 'completed':
                if not plan or outcome != 'result_received':
                    raise Error('review_result_unproven')
                current_op = journal.operation(path, accepted['operation_id'])
                if current_op['state'] in journal.LIVE_STATES:
                    client = client_factory() if client_factory else owner_broker._client()
                completed = review.collect_result(path, dict(plan), client,
                    artifacts=_observed_review_artifacts(path, accepted), expected=accepted)
                if completed is None or not journal.same_operation(completed, accepted, native_optional=True):
                    raise Error('review_result_unproven')
            else:
                with journal.transaction(path) as conn:
                    current = conn.execute('SELECT * FROM operations WHERE operation_id=?', (actor['operation_id'],)).fetchone()
                    if not journal.same_operation(current, accepted, native_optional=True):
                        raise Error('stale_worker')
                    if current['state'] in journal.TERMINAL_STATES:
                        # This request was authenticated before retirement. It may
                        # acknowledge only the same already committed result.
                        if (current['outcome'] != outcome or current['result_summary_sha'] != hapi.digest(summary)
                                or json.loads(current['evidence_refs'] or '[]') != refs):
                            raise Error('result_conflict')
                        completed = dict(current)
                    else:
                        if (current['state'] not in owner.WORKER_ACTIVE_STATES | {'delivery_unknown'} or
                                current['worker_credential_hash'] != accepted['worker_credential_hash']):
                            raise Error('stale_worker')
                        if is_review:
                            latest = conn.execute('SELECT * FROM reviews WHERE operation_id=?', (current['operation_id'],)).fetchone()
                            if not plan or not journal.same_review(latest, plan) or not review._associated_review(conn, latest, current):
                                raise Error('review_result_unproven')
                        if current['kind'] == 'tool' and journal.RESULT_STATES[outcome] == 'completed':
                            if outcome != 'result_received':
                                raise Error('tool_result_invalid')
                            refs = tool_roles.result_refs(conn, current, summary, refs)
                        # An authenticated in-flight result remains evidence after a
                        # caller handover/hold; the outbox transaction fences its audience.
                        completed = journal._finish_operation(conn, actor['operation_id'], outcome, summary, refs)
                        if is_review and latest['state'] == 'dispatched':
                            conn.execute("UPDATE reviews SET state='dispatch_failed',last_error=?,updated_at=? WHERE operation_id=?",
                                         (completed['state'], time.time(), current['operation_id']))
            value = {key: completed[key] for key in ("operation_id", "state", "outcome")}
            # The result and outbox are durable before attempting delivery.
            if completed['kind'] == 'tool':
                value['owner_delivery'] = {'status': 'absent'}
            else:
                try:
                    client = client or (client_factory() if client_factory else owner_broker._client())
                    value["owner_delivery"] = owner.flush_worker(path, actor["operation_id"], client)
                except Exception as exc:
                    value["owner_delivery"] = {"status": "pending", "reason": hapi.error_code(exc)}
        else:
            # Every Owner action retains Owner authentication, including worker.* dispatch APIs.
            auth = owner_broker._object(data.get("auth"),
                {"task_ref", "owner_epoch", "hapi_session_id", "credential"},
                {"task_ref", "owner_epoch", "hapi_session_id", "credential"})
            if not all(owner_broker._string(auth[key]) for key in
                       ("task_ref", "hapi_session_id", "credential")) or type(auth["owner_epoch"]) is not int \
                    or auth["owner_epoch"] < 1:
                raise Error("invalid_auth")
            credential = auth["credential"]
            # Authenticate before parsing action-specific arguments. Invalid
            # credentials always fail before any command preparation or I/O.
            owner.require_owner(path, auth["task_ref"], "hook", credential=credential,
                                session=auth["hapi_session_id"], expected_epoch=auth["owner_epoch"])
            verb = "hook" if action.startswith("hook.") or action == "owner.probe" else \
                action.removeprefix("worker.")
            if action == "owner.report":
                verb = "report"
            elif action == "owner.escalate":
                verb = "escalate"
            elif action == "owner.quota_status":
                verb = "inspect"
            elif action == "task.work_item":
                requested = _upload_args(_task_request(action, params))
                verb = "task.work_item." + requested.work_command
            elif action == "task.labels":
                if "mode" in params:
                    verb = "task.labels." + str(params.get("mode"))
                else:
                    requested = _upload_args(_task_request(action, params))
                    if requested.labels_action == "plan":
                        verb = "task.labels.plan"
                    elif requested.labels_action == "apply" and requested.dry_run:
                        verb = "task.labels.dry-run"
                    else:
                        verb = "task.labels." + str(requested.labels_action)
            elif action == "task.publish_md":
                requested = _upload_args(_task_request(action, params))
                configured = os.environ.get("COCODB_RESULTS_REPO")
                implicit_push = configured and (not requested.results_repo or Path(requested.results_repo).resolve() == Path(configured).resolve())
                verb = "task.publish_md" if requested.push or implicit_push else "task.publish_md.local"
            if verb == "redeliver":
                verb = "reconcile"
            if action == "worker.dispatch":
                owner_broker.dispatch_guard(path, auth["task_ref"], _worker_params(action, params, auth))
            actor = owner.require_owner(path, auth["task_ref"], verb, credential=credential,
                                        session=auth["hapi_session_id"], expected_epoch=auth["owner_epoch"])
            if action.startswith("hook."):
                owner_broker._object(params, {"payload", "native_session_id", "hapi_session_id"})
                payload = dict(params.get("payload", {}))
                event = {"hook.session_start": "SessionStart", "hook.user_prompt_submit": "UserPromptSubmit",
                         "hook.pre_tool_use": "PreToolUse"}[action]
                normalized = gate.normalize_payload(payload)
                if normalized.get("hook_event_name", event) != event or payload.get("hook_event_name", event) != event:
                    raise Error("invalid_request")
                if "hookEventName" in payload:
                    payload["hookEventName"] = "PreInvocation" if event == "UserPromptSubmit" else event
                else:
                    payload["hook_event_name"] = event
                if "native_session_id" in params:
                    if normalized.get("session_id") and normalized["session_id"] != params["native_session_id"]:
                        raise Error("owner_session_mismatch")
                    payload["conversationId" if "hookEventName" in payload else "session_id"] = params["native_session_id"]
                if params.get("hapi_session_id", auth["hapi_session_id"]) != auth["hapi_session_id"]:
                    raise Error("task_mismatch")
                value = _hook(path, payload, auth)
                if (event == 'SessionStart' or event == 'UserPromptSubmit' and isinstance(payload.get('prompt'), str)) \
                        and _marked_hook_refusal(value):
                    owner.note_bootstrap_refusal(path, actor, payload.get('prompt') if event == 'UserPromptSubmit' else None)
                if action == "hook.session_start":
                    with closing(journal.connect(path)) as conn:
                        slot = owner._slot(conn, auth["task_ref"], actor["slot_role"])
                        native = gate.normalize_payload(payload).get("session_id")
                        pending_acp = bool(value is None and slot and "hookEventName" in payload and native and
                            slot["current_native_session_id"] is None and slot["status"] in ("provisioning", "held"))
                        if not pending_acp and (not slot or not native or slot["current_native_session_id"] != native or slot["status"] not in ("ready", "held")):
                            raise Error("owner_session_mismatch")
            elif action == "owner.quota_status":
                owner_broker._object(params, {"pool"})
                value = owner.quota_status(path, pool=params.get("pool", "both"))
            elif action == "owner.probe":
                owner_broker._object(params, set())
                with closing(journal.connect(path, writable=True)) as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute("UPDATE owner_slots SET updated_at=updated_at WHERE task_ref=?", (auth["task_ref"],))
                    conn.rollback()
                value = {"ok": True, "owner_epoch": actor["owner_epoch"]}
            elif action in ("owner.report", "owner.escalate"):
                if params.get("task_ref", auth["task_ref"]) != auth["task_ref"]:
                    raise Error("task_mismatch")
                values = dict(params, task_ref=auth["task_ref"])
                if action == "owner.escalate":
                    client = client_factory() if client_factory else owner_broker._client()
                    value = owner.escalate(path, values, client=client, actor=actor)
                else:
                    if values.get("state") == "failed":
                        client = client_factory() if client_factory else owner_broker._client()
                    value = owner.report(path, values, client=client, actor=actor)
            elif action == "task.labels" and "mode" in params:
                owner_broker._object(params, {"task_ref", "mode", "labels"}, {"mode"})
                if params.get("task_ref", auth["task_ref"]) != auth["task_ref"]:
                    raise Error("task_mismatch")
                if params["mode"] not in ("plan", "dry-run"):
                    raise Error("invalid_request")
                value = {"task_ref": auth["task_ref"], "mode": params["mode"], "labels": params.get("labels", []), "applied": False}
            elif action == "task.session_link":
                owner_broker._object(params, set())
                value = {"authorized": True}
            elif action == "task.review":
                uploaded = _task_request(action, params)
                requested = _upload_args(uploaded)
                if requested.command != "review":
                    raise Error("invalid_request")
                _scope(path, action, requested, auth)
                if requested.review_action in ("prepare", "dispatch", "await"):
                    need_client = True
                    if requested.review_action == 'await':
                        plan = review.record(path, requested.repo, requested.pr)
                        if plan and plan['operation_id']:
                            need_client = journal.operation(path, plan['operation_id'])['state'] in journal.LIVE_STATES
                    if need_client:
                        client = client_factory() if client_factory else owner_broker._client()
                try:
                    value = _review_task(path, requested, uploaded["files"], auth, actor, client)
                except review.Blocked as exc:
                    value = {"stdout": "", "stderr": f"cocodb-bridge: 跨族审阅受阻：{exc}\n",
                             "exit_code": 4, "result": None}
            elif action == "task.pr_merge":
                raise Error("invalid_request")
            elif action.startswith("worker."):
                params = _worker_params(action, params, auth)
                client = client_factory() if client_factory else owner_broker._client()
                value = owner_broker._execute(path, verb, auth, params, actor, client)
            else:
                value = _task(path, action, params, auth)
        warning = hapi.alert(value) if action in ("worker.dispatch", "worker.reconcile", "worker.redeliver") else None
        response = {"status": "alert" if warning else "ok", "result": value}
        if warning:
            response.update(warning=warning, exit_code=3)
    except Exception as exc:
        safe = {"invalid_request", "invalid_json", "invalid_schema_version", "unknown_action", "invalid_auth",
                "request_too_large", "task_mismatch", "worktree_mismatch", "owner_role_mismatch", "peer_denied",
                "stale_owner", "owner_credential_invalid", "owner_credential_required", "owner_not_ready",
                "owner_native_unbound", "owner_held", "hapi_runner_ancestry_missing", "hapi_runner_marker_mismatch",
                "credential_already_claimed", "journal_corrupt", "operation_task_mismatch",
                "stale_worker", "worker_credential_invalid", "worker_credential_required",
                "worker_scope_denied", "invalid_outcome", "invalid_summary", "invalid_evidence_refs", "result_conflict",
                'review_result_unproven', 'review_identity_changed', 'review_artifact_mismatch',
                "session_conflict", "ambiguous_spawning_worker",
                "hapi_dispatch_disabled", "dispatch_circuit_open", "dispatch_backoff_active", "cursor_backend_disabled", "prompt_too_large", "invalid_prompt",
                "invalid_prompt_limit", "retry_requires_terminal_operation", "retry_work_item_mismatch",
                "resolver_runtime_incompatible", "hapi_token_unavailable", "invalid_machine", "machine_unavailable",
                "invalid_work_item", "secondary_owner_forbidden", "agy_model_forbidden", "owner_session_mismatch", "owner_hook_failed"}
        code = str(exc) if isinstance(exc, ValueError) and str(exc) in safe | MANAGED_ERRORS | tool_roles.ERRORS else hapi.error_code(exc)
        response = {"status": "failed", "error_code": code, "exit_code": 1}
        detail = owner.safe_held_detail(getattr(exc, 'error_detail', None))
        if detail:
            response['error_detail'] = detail
    secrets = [credential, *(os.environ.get(name) for name in
               ("HAPI_ACCESS_TOKEN", "CLI_API_TOKEN", "GH_TOKEN", "GITHUB_TOKEN"))]
    # Preserve claim credentials only on the host-only runner plane.
    public_code = response.get('error_code')
    response = owner_broker._scrub(response, secrets)
    if client is not None:
        response = json.loads(client.safe(json.dumps(response, ensure_ascii=False)))
    if public_code is not None:
        response['error_code'] = public_code  # Already fixed/allowlisted above.
    return response


class _Server(socketserver.ThreadingUnixStreamServer):
    request_queue_size = 64
    daemon_threads = False
    block_on_close = True


class _Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(30)
        try:
            if self.server.plane == "runner" and hasattr(socket, "SO_PEERCRED"):
                _pid, uid, _gid = struct.unpack("3i", self.connection.getsockopt(
                    socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")))
                if uid not in (0, os.getuid()):
                    raise Error("peer_denied")
            raw = self.rfile.readline(MAX_TASK_BYTES + 1)
            if len(raw) > MAX_TASK_BYTES:
                response = {"status": "failed", "error_code": "request_too_large", "exit_code": 1}
            elif not raw.endswith(b"\n"):
                response = {"status": "failed", "error_code": "invalid_frame", "exit_code": 1}
            else:
                response = handle_request(raw, self.server.plane)
            self.wfile.write(json.dumps(response, ensure_ascii=False).encode() + b"\n")
        except (OSError, ValueError):
            return


def _owner_maintenance_tick(path, client=None):
    from bridge import context_handoff
    try:
        try:
            client = client if client is not None else owner_broker._client()
        except (OSError, ValueError, hapi.HapiError, journal.sqlite3.Error) as exc:
            context_handoff._warn(None, 'maintenance_client', exc)
        for action in (owner.drain_quota_queue, context_handoff.sweep, owner.sweep_ready_inputs,
                       owner.sweep_worker_outbox, _sweep_worker_results):
            try:
                if action is context_handoff.sweep and client is None:
                    continue  # No additional credential/read failure retry for this observer.
                # Retry the same factory rather than pass an absent client into a delivery claim.
                client = client if client is not None else owner_broker._client()
                action(path, client)
            except (OSError, ValueError, hapi.HapiError, journal.sqlite3.Error) as exc:
                # Keep the independent maintenance actions running, without
                # silently discarding an observer/transport failure.
                if client is not None:
                    stage = ('maintenance_context_handoff' if action is context_handoff.sweep
                             else 'maintenance_' + getattr(action, '__name__', 'action'))
                    context_handoff._warn(None, stage, exc)
                else:
                    context_handoff._warn(None, 'maintenance_client', exc)
    finally:
        # At most one credential-free signal per tick, not one per factory attempt.
        if client is None:
            try:
                print('cocodb-bridge: owner_maintenance_client_unavailable', file=sys.stderr)
            except (OSError, ValueError):
                pass
        # Local evidence remains available even when the HAPI client cannot be created.
        try:
            owner.sweep_liveness(path)
        except Exception:
            pass


def serve(owner_socket, runner_socket, pid_file=None):
    with closing(journal.connect(journal.journal_path(), write=True)):
        pass
    if Path(owner_socket).resolve() == Path(runner_socket).resolve():
        raise Error("socket_paths_must_differ")
    servers = []
    paths = []
    stopped = threading.Event()
    previous = {sig: signal.signal(sig, lambda *_args: stopped.set()) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        for plane, filename in (("owner", owner_socket), ("runner", runner_socket)):
            path = Path(filename)
            created_parent = not path.parent.exists()
            path.parent.mkdir(parents=True, exist_ok=True)
            if created_parent:
                os.chmod(path.parent, 0o750)
            if path.exists() or path.is_socket():
                if not stat.S_ISSOCK(path.lstat().st_mode):
                    raise Error("socket_path_occupied")
                try:
                    with socket.socket(socket.AF_UNIX) as probe:
                        probe.settimeout(0.2)
                        probe.connect(str(path))
                    raise Error("daemon_already_running")
                except (ConnectionRefusedError, FileNotFoundError):
                    path.unlink(missing_ok=True)
            server = _Server(str(path), _Handler)
            servers.append(server)
            paths.append(path)
            server.plane = plane
            os.chmod(path, 0o660)
            threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True).start()
        if pid_file:
            Path(pid_file).parent.mkdir(parents=True, exist_ok=True)
            Path(pid_file).write_text(str(os.getpid()) + "\n", encoding="ascii")
        while not stopped.wait(30):
            _owner_maintenance_tick(journal.journal_path())
    finally:
        for server in servers:
            server.shutdown()
            server.server_close()
        for path in paths:
            path.unlink(missing_ok=True)
        if pid_file:
            Path(pid_file).unlink(missing_ok=True)
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="cocodb-bridge-daemon")
    parser.add_argument("--owner-socket", required=True)
    parser.add_argument("--runner-socket", required=True)
    parser.add_argument("--pid-file")
    args = parser.parse_args(argv)
    serve(args.owner_socket, args.runner_socket, args.pid_file)
    return 0
