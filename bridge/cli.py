"""Local journal control CLI. Session IDs are Claude native IDs."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from bridge import autoreg
from bridge import journal
from bridge import journal_guard
from bridge import hapi
from bridge import handoff
from bridge import message
from bridge import issue_tree
from bridge import labels
from bridge import poll
from bridge import review

def parser():
    root = argparse.ArgumentParser(prog="cocodb-bridge")
    commands = root.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init-journal")
    init.add_argument("--force-empty", action="store_true")
    init.add_argument("--reason")
    bind = commands.add_parser("bind", help="bind a Claude native session ID")
    bind.add_argument("session_id")
    bind.add_argument("task_ref")
    bind.add_argument("work_item_id")
    bind.add_argument("--mode", choices=("direct", "managed", "linked_history"), required=True)
    bind.add_argument("--owner-epoch", type=int, default=None,
                      help="default: inherit the work item's current epoch; lower values are refused")
    unbind = commands.add_parser("unbind")
    unbind.add_argument("session_id")
    for name in ("park", "continue"):
        command = commands.add_parser(name)
        command.add_argument("task_ref")
        command.add_argument("work_item_id")
        command.add_argument("control_seq", type=int)
        command.add_argument("source_event_id")
        if name == "continue":
            command.add_argument("--handoff", choices=("hapi", "issue"))
            command.add_argument("--operation-id")
            command.add_argument("--repo")
            command.add_argument("--issue", type=int)
            command.add_argument("--hapi-url")
            command.add_argument("--access-token")
    commands.add_parser("held-inputs")
    commands.add_parser("status")
    command_poll = commands.add_parser("poll-commands")
    command_poll.add_argument("--repo", required=True)
    for name in ("task", "work-item"):
        command_poll.add_argument("--" + name)
    command_poll.add_argument("--issue", type=int, required=True)
    command_poll.add_argument("--hold-file")
    command_poll.add_argument("--handoff", choices=("issue", "hapi"))
    command_poll.add_argument("--operation-id")
    commands.add_parser("sweep")
    def connection_args(command):
        command.add_argument("--hapi-url")
        command.add_argument("--access-token")

    def dispatch_args(command, first):
        if first:
            command.add_argument("--task", required=True)
            command.add_argument("--work-item", required=True)
            command.add_argument("--machine", required=True)
        else:
            command.add_argument("operation_id")
        for name in ("agent", "model", "permission-mode", "dir", "prompt-file",
                     "contract-revision", "role"):
            command.add_argument("--" + name, required=True)
        command.add_argument("--session-name")
        connection_args(command)

    register = commands.add_parser("register-session", help="register a read-only SA reference")
    for name in ("tag", "name", "summary-file"):
        register.add_argument("--" + name, required=True)
    register.add_argument("--role", choices=("router", "owner", "worker"), required=True)
    register.add_argument("--path")
    adopt = commands.add_parser("adopt", help="manage an existing direct HAPI session")
    for name in ("hapi-session", "task", "work-item"):
        adopt.add_argument("--" + name, required=True)
    adopt.add_argument("--machine")
    adopt.add_argument("--session-name")
    connection_args(adopt)
    dispatch_args(commands.add_parser("dispatch"), True)
    dispatch_args(commands.add_parser("retry"), False)
    reconcile = commands.add_parser("reconcile")
    reconcile.add_argument("operation_id")
    connection_args(reconcile)
    show = commands.add_parser("operation")
    show.add_argument("operation_id")
    listing = commands.add_parser("operations", help="list dispatch operations and alerts")
    listing.add_argument("--task")
    listing.add_argument("--live", action="store_true")
    connection_args(commands.add_parser("machines", help="list HAPI machine IDs (read-only)"))
    redeliver = commands.add_parser("redeliver", help="retry a timed-out delivery with its localId")
    redeliver.add_argument("operation_id")
    redeliver.add_argument("--prompt-file", required=True)
    connection_args(redeliver)
    native = commands.add_parser("bind-native")
    native.add_argument("operation_id")
    native.add_argument("native_session_id")
    sync = commands.add_parser("sync-native",
                               help="bind the native session ID HAPI already recorded")
    sync.add_argument("operation_id")
    connection_args(sync)
    result = commands.add_parser("result")
    result.add_argument("operation_id")
    result.add_argument("--outcome", choices=tuple(journal.RESULT_STATES), required=True)
    result.add_argument("--summary-file")
    result.add_argument("--evidence-ref", action="append", default=[])
    cancel = commands.add_parser("cancel")
    cancel.add_argument("operation_id")
    cancel.add_argument("--reason", required=True)
    commands.add_parser("init-key")
    verify = commands.add_parser("verify")
    verify.add_argument("--body-file", required=True)
    resign = commands.add_parser("resign")
    resign.add_argument("--repo", required=True)
    target = resign.add_mutually_exclusive_group(required=True)
    target.add_argument("--comment-id", type=int)
    target.add_argument("--issue", type=int)
    resign.add_argument("--file", required=True)
    resign.add_argument("--title")
    task_message = commands.add_parser("task-message")
    task_message.add_argument("--repo", required=True)
    task_message.add_argument("--issue", type=int, required=True)
    task_message.add_argument("--role", choices=message.ROLES, required=True)
    task_message.add_argument("--kind", choices=message.KINDS, required=True)
    task_message.add_argument("--body-file", required=True)
    task_message.add_argument("--operation-id")
    inspect = commands.add_parser("inspect")
    inspect.add_argument("operation_id")
    connection_args(inspect)
    comment = commands.add_parser("reconcile-comment")
    comment.add_argument("--repo", required=True)
    comment.add_argument("--issue", type=int, required=True)
    comment.add_argument("--seq", type=int, required=True)
    work_item = commands.add_parser("work-item")
    work_commands = work_item.add_subparsers(dest="work_command", required=True)
    create = work_commands.add_parser("create")
    for name in ("repo", "key", "title", "body-file", "role"):
        create.add_argument("--" + name, required=True)
    create.add_argument("--parent", type=int, required=True)
    create.add_argument("--project", help="vault project judged by the Owner")
    create.add_argument("--workspace", help="workspace path; its segment is the proj dimension")
    create.add_argument("--branch", help="branch the child works on; a fragment is branch")
    create.add_argument("--type", dest="kind", help="type dimension, e.g. sa-dev or review")
    work_commands.add_parser("list").add_argument("--task", required=True)
    tags = commands.add_parser("labels", help="Issue label spec: plan, brief table, apply, inherit")
    tag_actions = tags.add_subparsers(dest="labels_action", required=True)
    plan_args = tag_actions.add_parser("plan")
    plan_args.add_argument("--repo", required=True)
    plan_args.add_argument("--issue", type=int, help="label this Issue; without it all open Issues")
    plan_args.add_argument("--workspace")
    plan_args.add_argument("--branch")
    plan_args.add_argument("--type", dest="kind")
    plan_args.add_argument("--mapping", help="desired labels as JSON {issue: [label]} for the brief")
    plan_args.add_argument("--state", default="open", choices=("open", "closed", "all"))
    applied = tag_actions.add_parser("apply")
    applied.add_argument("--repo", required=True)
    applied.add_argument("--mapping", required=True, help="desired labels as JSON {issue: [label]}")
    applied.add_argument("--dry-run", action="store_true")
    inherited = tag_actions.add_parser("inherit")
    inherited.add_argument("--repo", required=True)
    inherited.add_argument("--parent", type=int, required=True)
    inherited.add_argument("--child", type=int, required=True)
    inherited.add_argument("--project")
    inherited.add_argument("--branch")
    inherited.add_argument("--type", dest="kind")
    inherited.add_argument("--dry-run", action="store_true")
    project = commands.add_parser("project-execution")
    for name in ("org", "repo", "active-turn"):
        project.add_argument("--" + name, required=True)
    project.add_argument("--project", type=int, required=True)
    project.add_argument("--issue", type=int, required=True)
    project.add_argument("--hold", choices=("true", "false"), required=True)
    execution = commands.add_parser("verify-execution")
    execution.add_argument("--text", required=True)
    publish = commands.add_parser("publish-md")
    publish.add_argument("--results-repo")
    publish.add_argument("--push", action="store_true")
    for name in ("task", "work-item", "file", "message"):
        publish.add_argument("--" + name, required=True)
    review_command = commands.add_parser("review", help="cross-family PR review and bot merge")
    actions = review_command.add_subparsers(dest="review_action", required=True)
    prepared = actions.add_parser("prepare")
    for name in ("repo", "machine"):
        prepared.add_argument("--" + name, required=True)
    prepared.add_argument("--pr", type=int, required=True)
    prepared.add_argument("--worktree")
    prepared.add_argument("--declared-author")
    prepared.add_argument("--reviewer", choices=("deepseek", "sol61"))
    prepared.add_argument("--base-branch", default="main")
    prepared.add_argument("--repository-root")
    prepared.add_argument("--workdir")
    started = actions.add_parser("dispatch")
    for name in ("repo", "contract-revision"):
        started.add_argument("--" + name, required=True)
    started.add_argument("--pr", type=int, required=True)
    connection_args(started)
    waiting = actions.add_parser("await")
    waiting.add_argument("--repo", required=True)
    waiting.add_argument("--pr", type=int, required=True)
    waiting.add_argument("--timeout", type=float, default=2400)
    waiting.add_argument("--interval", type=float, default=10)
    connection_args(waiting)
    applied = actions.add_parser("apply")
    applied.add_argument("--repo", required=True)
    applied.add_argument("--pr", type=int, required=True)
    applied.add_argument("--review-file")
    applied.add_argument("--verdict", choices=("approved", "changes_requested", "pending"))
    finished = actions.add_parser("finish")
    finished.add_argument("--repo", required=True)
    finished.add_argument("--pr", type=int, required=True)
    finished.add_argument("--base-branch", default="main")
    finished.add_argument("--method", action="append", choices=("squash", "merge", "rebase"))
    listed = actions.add_parser("status")
    listed.add_argument("--repo", required=True)
    rewind = actions.add_parser("undo")
    rewind.add_argument("--repo", required=True)
    rewind.add_argument("--pr", type=int, required=True)
    rewind.add_argument("--reason", required=True)
    return root

def label_mapping(text):
    """Desired labels from ``{"<issue>": ["proj:…", …]}``; JSON keys are strings."""
    try:
        return {int(issue): [str(label) for label in names]
                for issue, names in json.loads(text).items()}
    except (ValueError, AttributeError, TypeError):
        raise ValueError("label mapping must be a JSON object of issue → label list") from None


def labels_command(args):
    """Label spec actions; reads GitHub through the bridge and writes only on apply."""
    repo = args.repo
    if args.labels_action == "plan" and args.mapping:
        return plan_command(repo, label_mapping(args.mapping), args.state)
    if args.labels_action == "plan":
        listing = issue_list(repo, args.state, args.issue)
        existing = labels.repository_labels(repo)
        desired = {number: labels.compose(workspace=args.workspace or None,
                                          branch=args.branch or None, kind=args.kind or None)
                   for number in ([args.issue] if args.issue else sorted(listing))}
        return plan_command(repo, desired, args.state, listing, existing)
    if args.labels_action == "apply":
        return labels.apply(repo, label_mapping(args.mapping),
                            labels.repository_labels(repo), dry_run=args.dry_run)
    inherited = labels.inherit(labels.issue_labels(repo, args.parent),
                               project=args.project, branch=args.branch, kind=args.kind)
    if args.dry_run:
        return {"status": "dry-run", "labels": inherited}
    return {"status": "applied", "labels": labels.attach(repo, args.child, inherited)}

def plan_command(repo, desired, state, listing=None, existing=None):
    """Read-only plan for a desired mapping: what to create, attach and report."""
    listing = listing if listing is not None else issue_list(repo, state)
    existing = existing if existing is not None else labels.repository_labels(repo)
    planned = labels.plan(desired, existing)
    return {"status": "planned", "existing": existing, "desired": desired,
            "creates": planned["creates"], "adds": planned["adds"],
            "conflicts": planned["conflicts"],
            "stale_defaults": labels.stale_defaults(existing),
            "mapping": labels.mapping_markdown(desired, existing, listing),
            "summary": labels.summary(desired, existing)}

def issue_list(repo, state, issue=None):
    """Number → title for the Issues the plan covers; one Issue reads one call."""
    if issue:
        one = issue_tree.api(f"repos/{repo}/issues/{issue}", runner=subprocess.run)
        return {int(one["number"]): one.get("title", "")}
    payload = issue_tree.api(f"repos/{repo}/issues?state={state}&per_page=100",
                             paginate=True, runner=subprocess.run)
    # The issues endpoint also returns pull requests; they carry no label dimensions.
    return {int(item["number"]): item.get("title", "") for item in issue_tree.pages(payload)
            if "pull_request" not in item}

def rows(conn, query):
    return [dict(row) for row in conn.execute(query)]

def owner_epoch_rows(conn):
    try:
        return rows(conn, "SELECT * FROM owner_epochs ORDER BY task_ref,work_item_id")
    except journal.sqlite3.OperationalError:
        return []  # journal predates owner_epochs and was opened read-only

def finish_sync(runner=None):
    if os.environ.get("COCODB_SYNC_ON_FINISH") == "0":
        return {"status": "disabled"}
    runner = runner or subprocess.run
    script = Path(__file__).resolve().parents[1] / "sync/agentsdb_sync.py"
    try:
        completed = runner(["python3", str(script), "--if-changed"],
                           capture_output=True, text=True, timeout=300, check=False)
        report = json.loads(completed.stdout)
        if not isinstance(report, dict):
            raise ValueError("invalid sync output")
        if completed.returncode:
            report["status"] = "failed"
        return report
    except subprocess.TimeoutExpired:
        return {"status": "timeout"}
    except Exception:
        return {"status": "failed", "error": "sync-command-or-output"}

def operation_project(path, operation, **fields):
    task, item = operation["task_ref"], operation["work_item_id"]
    if "#" not in task or not item.startswith("issue:"):
        return {"status": "skipped"}
    try:
        return issue_tree.configured_project(path, task.rsplit("#", 1)[0],
                                             int(item.removeprefix("issue:")), **fields)
    except ValueError:
        return {"status": "skipped"}

def work_item_references(path, args, result):
    """Router intake (first time only) and Owner work-item registration; never raises."""
    try:
        total = len(issue_tree.work_item_list(path, issue_tree.task_ref(args.repo, args.parent)))
    except Exception:
        total = 1
    return {"router": autoreg.router_accepted(path, args.repo, args.parent),
            "owner": autoreg.owner_work_item(path, args.repo, args.parent,
                result["issue_number"], args.title, total)}

def main(argv=None):
    args = parser().parse_args(argv)
    try:
        if args.command == "init-key":
            print(message.init_key())
            return 0
        if args.command == "verify":
            print(json.dumps(message.verify(Path(args.body_file).read_text(encoding="utf-8"))))
            return 0
        if args.command == "resign":
            print(json.dumps(message.resign(args.repo,
                Path(args.file).read_text(encoding="utf-8"), args.comment_id,
                args.issue, args.title), ensure_ascii=False))
            return 0
        if args.command == "verify-execution":
            print(json.dumps(issue_tree.verify_execution(args.text)))
            return 0
        if args.command == "labels":
            # Labels live on GitHub only; the plan and inherit reads need no journal.
            print(json.dumps(labels_command(args), ensure_ascii=False))
            return 0
        path = journal.journal_path()
        if args.command == "init-journal":
            result = journal_guard.init_journal(path, force=args.force_empty, reason=args.reason)
            print(json.dumps(result, ensure_ascii=False))
            return 1 if result["status"] == "refused" else 0
        if args.command == "bind":
            journal.bind(path, args.session_id, args.task_ref, args.work_item_id,
                         args.mode, args.owner_epoch)
        elif args.command == "unbind":
            journal.unbind(path, args.session_id)
        elif args.command in ("park", "continue"):
            if args.command == "continue" and args.handoff:
                if args.handoff == "hapi" and not args.operation_id:
                    raise ValueError("hapi handoff requires --operation-id")
                if args.handoff == "issue" and (not args.repo or not args.issue):
                    raise ValueError("issue handoff requires --repo and --issue")
            journal.set_hold(path, args.task_ref, args.work_item_id,
                             args.command == "park", args.control_seq, args.source_event_id)
            if args.command == "continue" and args.handoff:
                client = (hapi.Client(args.hapi_url, args.access_token)
                          if args.handoff == "hapi" else None)
                print(json.dumps(handoff.deliver(path, args.task_ref, args.work_item_id,
                    args.handoff, args.operation_id, args.repo, args.issue, client),
                    ensure_ascii=False))
        elif args.command == "held-inputs":
            with journal.connect(path) as conn:
                print(json.dumps(rows(conn, "SELECT * FROM held_inputs ORDER BY id"), ensure_ascii=False))
        elif args.command == "status":
            with journal.connect(path) as conn:
                print(json.dumps({"bindings": rows(conn, "SELECT * FROM bindings ORDER BY session_id"),
                                  "holds": rows(conn, "SELECT * FROM holds ORDER BY task_ref,work_item_id"),
                                  "owner_epochs": owner_epoch_rows(conn)},
                                 ensure_ascii=False))
        elif args.command == "poll-commands":
            print(json.dumps(poll.poll_commands(path, args.repo, args.issue, args.task,
                args.work_item, args.hold_file, args.handoff, args.operation_id),
                ensure_ascii=False))
        elif args.command == "sweep":
            print(json.dumps(poll.sweep(path), ensure_ascii=False))
        elif args.command == "operation":
            print(json.dumps(journal.operation(path, args.operation_id), ensure_ascii=False))
        elif args.command == "operations":
            print(json.dumps(hapi.operations(path, args.task, args.live), ensure_ascii=False))
        elif args.command == "machines":
            print(json.dumps(hapi.machines(hapi.Client(args.hapi_url, args.access_token)),
                             ensure_ascii=False))
        elif args.command == "result":
            summary = (Path(args.summary_file).read_text(encoding="utf-8")
                       if args.summary_file else None)
            result = journal.finish_operation(path, args.operation_id,
                outcome=args.outcome, summary=summary, evidence_refs=args.evidence_ref)
            result["sync"] = finish_sync()
            result["project"] = operation_project(path, result, waiting_on="Owner",
                                                   next_action="审阅成果")
            result["hapi_reference"] = autoreg.worker_operation(path, result)
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "cancel":
            result = journal.finish_operation(path, args.operation_id, reason=args.reason)
            result["hapi_reference"] = autoreg.worker_operation(path, result)
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "task-message":
            body = Path(args.body_file).read_text(encoding="utf-8")
            result = message.send(path, args.repo, args.issue, args.role,
                args.kind, body, args.operation_id)
            if args.role == "router" and result["status"] == "sent":
                result["hapi_reference"] = autoreg.router_accepted(path, args.repo, args.issue)
            if result["status"] == "sent" and args.role == "owner" and args.kind == "brief":
                result["project"] = poll.project_state(path, args.repo, args.issue, [])
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "reconcile-comment":
            print(json.dumps(message.reconcile_comment(path, args.repo, args.issue, args.seq)))
        elif args.command == "work-item":
            if args.work_command == "list":
                result = issue_tree.work_item_list(path, args.task)
            else:
                result = issue_tree.create_work_item(path, args.repo, args.parent, args.key,
                    args.title, Path(args.body_file).read_text(encoding="utf-8"), args.role,
                    project=args.project)
                if result["status"] == "created":
                    result["hapi_reference"] = work_item_references(path, args, result)
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "project-execution":
            print(json.dumps(issue_tree.project_execution(path, args.org, args.project, args.repo,
                args.issue, args.hold == "true", args.active_turn), ensure_ascii=False))
        elif args.command == "publish-md":
            result = issue_tree.publish_md(path, args.results_repo, args.task,
                args.work_item, args.file, args.message, push=args.push)
            if result["status"] == "published":
                result["sync"] = finish_sync()
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "inspect":
            print(json.dumps(hapi.inspect(path, args.operation_id,
                hapi.Client(args.hapi_url, args.access_token)), ensure_ascii=False))
        elif args.command == "register-session":
            print(json.dumps(hapi.register_session(path, args.tag, args.role, args.name,
                args.summary_file, args.path, hapi.Client()), ensure_ascii=False))
        elif args.command == "adopt":
            print(json.dumps(hapi.adopt(path, args.hapi_session, args.task, args.work_item,
                args.machine, hapi.Client(args.hapi_url, args.access_token),
                args.session_name), ensure_ascii=False))
        elif args.command == "bind-native":
            print(json.dumps(hapi.bind_native(path, args.operation_id, args.native_session_id),
                             ensure_ascii=False))
        elif args.command in ("dispatch", "retry", "reconcile", "redeliver", "sync-native"):
            if args.command == "retry":
                previous = journal.operation(path, args.operation_id)
                if previous["state"] in journal.LIVE_STATES:
                    raise ValueError("retry requires a terminal operation")
            client = hapi.Client(args.hapi_url, args.access_token)
            if args.command in ("dispatch", "retry"):
                previous = None if args.command == "dispatch" else previous
                result = hapi.dispatch(path,
                    args.task if previous is None else previous["task_ref"],
                    args.work_item if previous is None else previous["work_item_id"],
                    args.machine if previous is None else previous["machine_id"],
                    args.agent, args.model, args.permission_mode, args.dir,
                    args.prompt_file, args.contract_revision, args.role, client,
                    None if previous is None else previous["operation_id"], args.session_name)
                if result["state"] in ("running", "delivering"):
                    result["project"] = operation_project(path, result, status="In Progress",
                                                           waiting_on="Worker")
            elif args.command == "reconcile":
                result = hapi.reconcile(path, args.operation_id, client)
            elif args.command == "sync-native":
                result = hapi.sync_native(path, args.operation_id, client)
            else:
                result = hapi.redeliver(path, args.operation_id, args.prompt_file, client)
            if (args.command in ("dispatch", "retry", "reconcile", "redeliver")
                    and result["state"] in ("running", "delivering")):
                result["hapi_reference"] = autoreg.worker_operation(path, result, client)
            print(json.dumps(result, ensure_ascii=False))
            warning = hapi.alert(result)
            if warning:
                # Keep stdout as the JSON receipt; make failure visible to callers.
                print("cocodb-bridge: " + warning, file=sys.stderr)
                return 3
        elif args.command == "review":
            if args.review_action == "prepare":
                result = review.prepare(path, args.repo, args.pr, args.worktree, args.machine,
                    args.declared_author, args.base_branch, args.repository_root,
                    args.reviewer, args.workdir)
            elif args.review_action == "dispatch":
                result = review.dispatch_review(path, args.repo, args.pr,
                    hapi.Client(args.hapi_url, args.access_token), args.contract_revision)
            elif args.review_action == "await":
                deadline = time.time() + args.timeout
                result = review.await_review(path, args.repo, args.pr,
                    hapi.Client(args.hapi_url, args.access_token), deadline, args.interval)
            elif args.review_action == "apply":
                current = review.record(path, args.repo, args.pr)
                if current is None:
                    raise ValueError("unknown review plan")
                verdict = {"pending": None}.get(args.verdict, args.verdict)
                result = review.apply_review(path, args.repo, args.pr,
                    args.review_file or current["review_path"], verdict)
            elif args.review_action == "finish":
                methods = tuple(args.method or ("squash", "merge", "rebase"))
                result = review.finish(path, args.repo, args.pr, args.base_branch, methods)
            elif args.review_action == "status":
                result = review.status(path, args.repo)
            else:
                result = review.undo(path, args.repo, args.pr, args.reason)
            print(json.dumps(result, ensure_ascii=False))
        return 0
    except review.Blocked as exc:
        print(f"cocodb-bridge: 跨族审阅受阻：{exc}", file=sys.stderr)
        return 4
    except Exception as exc:
        print(f"cocodb-bridge: {exc}", file=sys.stderr)
        return 1
