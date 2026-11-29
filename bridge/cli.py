"""Local journal control CLI. Session IDs are Claude native IDs."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

# Host services stay lazy so the managed client can be packaged on its own.
def __getattr__(name):
    if name in {"autoreg", "breaker", "journal", "journal_guard", "hapi", "handoff",
                "message", "issue_tree", "labels", "poll", "review", "owner", "closeout"}:
        import importlib
        return importlib.import_module("bridge." + name)
    raise AttributeError(name)


def parser(*, managed_only=False):
    root = argparse.ArgumentParser(prog="cocodb-bridge")
    commands = root.add_subparsers(dest="command", required=True)
    for group, names in (("git", ("status", "commit", "update-ref", "push")),
                         ("worktree", ("acquire", "release", "list", "audit"))):
        actions = commands.add_parser(group).add_subparsers(dest="managed_action", required=True)
        for name in names:
            command = actions.add_parser(name)
            command.add_argument("--task", dest="task_ref")
            command.add_argument("--request-id")
            if name not in ("acquire", "list", "audit", "push"):
                command.add_argument("--lease", "--lease-id", dest="lease_id", required=True)
            if name == "acquire":
                command.add_argument("--repo", "--repo-id", dest="repo_id", required=True)
                command.add_argument("--work-item", dest="work_item_id", required=True)
                command.add_argument("--operation-id")
                command.add_argument("--branch", required=True)
                command.add_argument("--base-ref", "--base-oid", dest="base_ref", default="main")
            elif name in ("commit", "update-ref"):
                command.add_argument("--expected-head", "--old-oid", dest="old_oid", required=True)
                if name == "commit":
                    command.add_argument("-m", "--message", required=True)
                    command.add_argument("--staged", action="store_true")
                    command.add_argument("paths", nargs="*")
                else:
                    command.add_argument("--new-oid", required=True)
            elif name == "push":
                command.add_argument("--lease", "--lease-id", dest="lease_id")
                command.add_argument("--repo", "--repo-id", dest="repo_id")
                command.add_argument("--branch")
                command.add_argument("--expected-head")
                command.add_argument("--expected-remote-oid", default="")
                command.add_argument("--allow-non-fast-forward", action="store_true")
            elif name == "audit":
                command.add_argument("--repo", "--repo-id", dest="repo_id")
            elif name == "release":
                command.add_argument("--allow-dirty", action="store_true")
    if managed_only:
        return root
    from bridge import journal, message, labels
    operator = commands.add_parser('operator').add_subparsers(dest='operator_action', required=True)
    terminate = operator.add_parser('terminate-worker', help='terminate one worker/tool operation')
    terminate.add_argument('--operation-id', required=True)
    terminate.add_argument('--state', choices=('cancelled', 'failed', 'completed'), required=True)
    terminate.add_argument('--reason', required=True)
    for name in ('summary', 'idempotency-key', 'expected-task-ref'):
        terminate.add_argument('--' + name)
    for name in ('release-clean-lease', 'allow-held', 'dry-run', 'no-flush'):
        terminate.add_argument('--' + name, action='store_true')
    owner_command = commands.add_parser("owner", help="Owner JSON v1 local command")
    owner_actions = owner_command.add_subparsers(dest="owner_action", required=True)
    for action in ("start", "deliver", "stop", "inspect", "events", "snapshot",
                   "bind-native", "claim", "escalate", "report"):
        command = owner_actions.add_parser(action)
        command.add_argument("--json-file", required=True)
        if action == 'deliver':
            # An old bridge must reject the new wire contract before it can
            # interpret the JSON as ordinary (implicitly authorizing) deliver.
            command.add_argument('--ensure-brief', action='store_true')
    for action in ('upgrade', 'terminal', 'cleanup-terminal'):
        command = owner_actions.add_parser(action, help='private control-plane operator action')
        command.add_argument('--operator', action='store_true', required=True,
                             help='explicit intent; identity comes from private journal OS access')
        command.add_argument('--json-file', required=True, help='request JSON path, or - for stdin')
    mode_actions = owner_actions.add_parser('mode').add_subparsers(dest='mode_action', required=True)
    mode_show = mode_actions.add_parser('show', help='read the persisted Owner routing mode')
    show_input = mode_show.add_mutually_exclusive_group(required=True)
    show_input.add_argument('--task-ref')
    show_input.add_argument('--json-file', help='request JSON path, or - for stdin')
    mode_reset = mode_actions.add_parser('reset', help='private operator reset of an idle Owner mode')
    mode_reset.add_argument('--operator', action='store_true', required=True,
                            help='explicit intent; identity comes from private journal OS access')
    mode_reset.add_argument('--json-file', help='request JSON path, or - for stdin')
    for option in ('task-ref', 'expected-mode', 'to', 'request-id', 'reason'):
        mode_reset.add_argument('--' + option)
    mode_reset.add_argument('--expected-upgraded', type=int, choices=(0, 1))
    mode_reset.add_argument('--dry-run', action='store_true')
    quota_command = owner_actions.add_parser("quota")
    quota_command.add_argument("--pool", choices=("claude", "agy", "both"), default="both")
    quota_command.add_argument("--sync", action="store_true")
    quota_command.add_argument("--drain", action="store_true")
    quota_command.add_argument("--utilization-pct", type=float)
    quota_command.add_argument("--limited", action="store_true")
    quota_command.add_argument("--reset-at")
    recovery = owner_actions.add_parser('quota-recover', help='private operator confirmation of quota recovery')
    recovery.add_argument('--operator', action='store_true', required=True)
    recovery.add_argument('--pool', choices=('agy', 'claude'), required=True)
    recovery.add_argument('--window', choices=('five_hour', 'seven_day', 'all'), default='all')
    recovery.add_argument('--json-file', required=True, help='request_id and recovery provenance JSON, or - for stdin')
    probe = owner_actions.add_parser('quota-probe', help='private operator HAPI recovery probe')
    probe.add_argument('--operator', action='store_true', required=True)
    probe.add_argument('--pool', choices=('agy', 'claude'), required=True)
    probe.add_argument('--force', action='store_true')
    for name in ('machine-id', 'directory', 'model'):
        probe.add_argument('--' + name)
    observation = owner_actions.add_parser('quota-import-observation', help='private verified Claude no-banner observation')
    observation.add_argument('--operator', action='store_true', required=True)
    observation.add_argument('--json-file', required=True, help='verified observation JSON path, or - for stdin')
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
            command.add_argument("--machine")
        else:
            command.add_argument("operation_id")
        for name in ("agent", "model", "permission-mode", "dir", "prompt-file",
                     "contract-revision", "role"):
            command.add_argument("--" + name, required=name not in
                                 ("agent", "model", "permission-mode"))
        command.add_argument("--tier")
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
    backfill = commands.add_parser("backfill-finished-at", help="audit and repair missing terminal timestamps")
    backfill.add_argument("--dry-run", action="store_true")
    backfill.add_argument("--reason", default="terminal timestamp hygiene")
    timeout = commands.add_parser("reconcile-delivering", help="reconcile expired delivery or running operations after HAPI confirmation")
    timeout.add_argument("--timeout-seconds", type=float)
    timeout.add_argument("--zombie-idle-seconds", type=float)
    timeout.add_argument("--sample-interval-seconds", type=float)
    timeout.add_argument("--stale-ready-seconds", type=float)
    connection_args(timeout)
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
    task_message.add_argument("--role", choices=message.ROLES)
    task_message.add_argument("--kind", choices=message.KINDS, required=True)
    task_message.add_argument("--body-file", required=True)
    task_message.add_argument("--operation-id")
    task_message.add_argument("--report-file")
    commands.add_parser("closeout-comment").add_argument("--json-file", required=True, help="request JSON path, or - for stdin")
    inspect = commands.add_parser("inspect")
    inspect.add_argument("operation_id")
    connection_args(inspect)
    comment = commands.add_parser("reconcile-comment")
    comment.add_argument("--repo", required=True)
    comment.add_argument("--issue", type=int, required=True)
    comment.add_argument("--seq", type=int, required=True)
    def label_dimensions(command):
        command.add_argument("--workspace", help="workspace path; a segment is the proj label")
        command.add_argument("--branch", help="branch name; its product token is the branch label")
        command.add_argument("--type", dest="kind", choices=labels.TYPES, help="type label")

    work_item = commands.add_parser("work-item")
    work_commands = work_item.add_subparsers(dest="work_command", required=True)
    create = work_commands.add_parser("create")
    for name in ("repo", "key", "title", "body-file", "role"):
        create.add_argument("--" + name, required=True)
    create.add_argument("--parent", type=int, required=True)
    create.add_argument("--project", help="vault project judged by the Owner")
    label_dimensions(create)
    work_commands.add_parser("list").add_argument("--task", required=True)
    label_command = commands.add_parser("labels", help="Issue label spec: plan, apply, inherit")
    label_actions = label_command.add_subparsers(dest="labels_action", required=True)
    label_plan = label_actions.add_parser("plan", help="read-only plan and brief table")
    label_plan.add_argument("--repo", required=True)
    label_source = label_plan.add_mutually_exclusive_group()
    label_source.add_argument("--issue", type=int)
    label_source.add_argument("--mapping-file", help='JSON {"<issue>": ["proj:…", …]}')
    label_plan.add_argument("--state", default="open", choices=("open", "closed", "all"))
    label_dimensions(label_plan)
    label_apply = label_actions.add_parser("apply", help="create and attach planned labels")
    label_apply.add_argument("--repo", required=True)
    label_apply.add_argument("--mapping-file", required=True)
    label_apply.add_argument("--dry-run", action="store_true")
    label_inherit = label_actions.add_parser("inherit", help="repair one child's inherited labels")
    label_inherit.add_argument("--repo", required=True)
    label_inherit.add_argument("--parent", type=int, required=True)
    label_inherit.add_argument("--child", type=int, required=True)
    label_dimensions(label_inherit)
    label_inherit.add_argument("--dry-run", action="store_true")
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
    prepared.add_argument("--repo", required=True)
    prepared.add_argument("--machine", help="daemon defaults to the configured or sole active machine")
    prepared.add_argument("--pr", type=int, required=True)
    prepared.add_argument("--worktree")
    prepared.add_argument("--declared-author")
    prepared.add_argument("--reviewer", choices=("deepseek", "sol"))
    prepared.add_argument("--author-operation-id")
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

def rows(conn, query):
    return [dict(row) for row in conn.execute(query)]

def owner_epoch_rows(conn):
    from bridge import journal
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
    from bridge import issue_tree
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
    from bridge import issue_tree, autoreg
    try:
        total = len(issue_tree.work_item_list(path, issue_tree.task_ref(args.repo, args.parent)))
    except Exception:
        total = 1
    return {"router": autoreg.router_accepted(path, args.repo, args.parent),
            "owner": autoreg.owner_work_item(path, args.repo, args.parent,
                result["issue_number"], args.title, total)}

def labels_command(args):
    """Label spec actions. ``plan`` only reads GitHub. With an Owner credential, ``inherit``
    is limited to the Owner's own work items and a real ``apply`` is refused: the batch
    write across Issues follows the signed brief and runs on the host."""
    from bridge import issue_tree, labels, journal, owner
    repo = args.repo
    issue_tree.task_ref(repo, 1)  # repository name check
    managed = bool(os.environ.get("COCODB_OWNER_CREDENTIAL"))
    if args.labels_action == "inherit":
        own = labels.compose(args.workspace, args.branch, args.kind)
        if managed:
            path, task = journal.journal_path(), issue_tree.task_ref(repo, args.parent)
            owner.require_owner(path, task, "labels inherit")
            if args.child not in {row["issue_number"] for row in issue_tree.work_item_list(path, task)}:
                raise ValueError("task_mismatch")
        return labels.inherit_to(repo, args.parent, args.child, own, dry_run=args.dry_run)
    if args.labels_action == "apply" and managed and not args.dry_run:
        raise ValueError("labels_apply_host_only")
    if args.mapping_file:
        desired = labels.load_mapping(Path(args.mapping_file).read_text(encoding="utf-8"))
        issues = labels.issue_list(repo, "all")
        unknown = sorted(set(desired) - set(issues))
        if unknown:
            # Pull requests share Issue numbers; the mapping never labels them.
            raise ValueError("label mapping names no such Issue: " + ", ".join(map(str, unknown)))
    else:
        own = labels.compose(args.workspace, args.branch, args.kind)
        issues = labels.issue_list(repo, args.state, args.issue)
        desired = {number: list(own) for number in issues}
    existing = labels.repository_labels(repo)
    current = {number: item["labels"] for number, item in issues.items()}
    if args.labels_action == "apply":
        return labels.apply(repo, desired, existing, current, dry_run=args.dry_run)
    # Stock labels count as unused only when every Issue, closed ones included, was read.
    complete = bool(args.mapping_file) or (args.issue is None and args.state == "all")
    stale = (labels.stale_defaults(existing, [name for names in current.values() for name in names])
             if complete else None)
    return {"status": "planned", "existing": existing, "desired": desired,
            **labels.plan(desired, existing, current), "stale_defaults": stale,
            "brief": labels.brief(desired, existing, issues, stale)}

def _owner_mode_input(args):
    keys = ('task_ref',) if args.mode_action == 'show' else (
        'task_ref', 'expected_mode', 'expected_upgraded', 'to', 'request_id', 'reason')
    data = {key: getattr(args, key) for key in keys if getattr(args, key) is not None}
    if args.json_file is not None:
        if data:
            raise ValueError('owner mode input must use either JSON or flags')
        data = json.loads(sys.stdin.read() if args.json_file == '-' else
                          Path(args.json_file).read_text(encoding='utf-8'))
    if not isinstance(data, dict):
        raise ValueError('owner JSON must be object')
    if args.mode_action == 'reset' and args.dry_run:
        data['dry_run'] = True
    return data


def main(argv=None):
    from bridge import (autoreg, breaker, journal, journal_guard, hapi, handoff,
                        message, issue_tree, labels, poll, review, owner)
    args = parser().parse_args(argv)
    try:
        if (os.environ.get("COCODB_SA_TASK_EXECUTOR") == "bridge_hapi_owner" and
                not os.environ.get("COCODB_OWNER_CREDENTIAL") and
                args.command in ("dispatch", "retry", "adopt", "redeliver", "review")):
            raise ValueError("owner_required")
        if args.command in ("git", "worktree"):
            from bridge import daemon_client
            action, params = managed_arguments(args)
            response = daemon_client.send(os.environ["COCODB_OWNER_BROKER_SOCKET"], action, params,
                                          auth=daemon_client.managed_auth_from_env(), timeout=300 if action == "git.push" else 120)
            print(json.dumps(response, ensure_ascii=False))
            return response.get("exit_code", 0 if response.get("status") == "ok" else 1)
        if args.command == "owner":
            try:
                if args.owner_action == 'quota-recover':
                    from bridge import quota
                    from bridge.core_admin import require_operator
                    path = journal.journal_path()
                    require_operator(path)
                    data = json.loads(sys.stdin.read() if args.json_file == '-' else Path(args.json_file).read_text(encoding='utf-8'))
                    result = quota.recover_quota(path, args.pool, data, window=args.window)
                    print(json.dumps(result, ensure_ascii=False, separators=(',', ':')))
                    return 0
                if args.owner_action == 'quota-probe':
                    from bridge import quota
                    from bridge.core_admin import require_operator
                    path = journal.journal_path()
                    require_operator(path)
                    result = quota.probe_exhausted_pool(path, args.pool, hapi.Client(), force=args.force,
                        machine_id=args.machine_id, directory=args.directory, model=args.model)
                    print(json.dumps(result, ensure_ascii=False, separators=(',', ':')))
                    return 0
                if args.owner_action == 'quota-import-observation':
                    from bridge import quota
                    from bridge.core_admin import require_operator
                    path = journal.journal_path()
                    require_operator(path)  # authenticate before reading input or changing schema
                    data = json.loads(sys.stdin.read() if args.json_file == '-' else Path(args.json_file).read_text(encoding='utf-8'))
                    result = quota.import_no_banner_observation(path, data)
                    print(json.dumps(result, ensure_ascii=False, separators=(',', ':')))
                    return 0
                if args.owner_action == "quota":
                    from bridge import quota
                    path = journal.journal_path()
                    if args.sync or args.drain or args.utilization_pct is not None or args.limited:
                        with journal.connect(path, write=True):
                            pass
                    if args.utilization_pct is not None or args.limited:
                        for pool in (('claude', 'agy') if args.pool == 'both' else (args.pool,)):
                            record = quota.record_agy_signal if pool == 'agy' else quota.record_signal
                            record(path, "operator", args.utilization_pct, args.reset_at, args.limited)
                    result = (owner.drain_quota_queue(path, pool=args.pool) if args.drain else
                              owner.quota_status(path, hapi.Client() if args.sync else None, pool=args.pool))
                    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
                    return 0
                action_name = 'mode_' + args.mode_action if args.owner_action == 'mode' else args.owner_action
                if action_name in ('upgrade', 'terminal', 'cleanup-terminal', 'mode_reset'):
                    from bridge.core_admin import require_operator
                    require_operator(journal.journal_path())  # before any schema writes
                read_only = action_name in ('events', 'snapshot', 'mode_show')
                if read_only and (os.environ.get('COCODB_OWNER_CREDENTIAL') or os.environ.get('COCODB_WORKER_CREDENTIAL')):
                    raise ValueError('operator_context_required')
                if args.owner_action == 'mode':
                    data = _owner_mode_input(args)
                else:
                    data = json.loads(sys.stdin.read() if action_name in ('upgrade', 'terminal', 'cleanup-terminal', 'events', 'snapshot') and args.json_file == '-'
                                      else Path(args.json_file).read_text(encoding="utf-8"))
                if not isinstance(data, dict):
                    raise ValueError("owner JSON must be object")
                if action_name == 'deliver' and args.ensure_brief != (data.get('ensure_brief') is True):
                    raise ValueError('brief_ensure_flag_mismatch')
                if read_only or action_name == 'mode_reset':
                    result = getattr(owner, action_name)(journal.journal_path(), data)
                    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
                    return 0
                # Legacy inspect and the mutation commands also initialize old journals.
                try:
                    with journal.connect(journal.journal_path(), write=True):
                        pass
                except journal.sqlite3.Error as exc:
                    error = str(exc).lower()
                    if isinstance(exc, journal.sqlite3.OperationalError) and any(
                            message in error for message in (
                                "database is locked", "database table is locked", "database is busy")):
                        raise ValueError("journal_busy") from exc
                    if any(message in error for message in (
                            "no such table", "no such column", "has no column named", "readonly database")):
                        raise ValueError("schema_incompatible") from exc
                    raise
                action = getattr(owner, args.owner_action.replace("-", "_"))
                if args.owner_action == "inspect" and os.environ.get("HAPI_PUBLIC_URL") and \
                        (os.environ.get("HAPI_ACCESS_TOKEN") or os.environ.get("CLI_API_TOKEN")):
                    result = action(journal.journal_path(), data, client=hapi.Client())
                else:
                    result = action(journal.journal_path(), data)
                if not isinstance(result, dict):
                    raise ValueError("invalid_owner_receipt")
            except Exception as exc:
                result = {"status": "failed", "error_code": str(exc) if isinstance(exc, ValueError)
                          else type(exc).__name__}
            print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
            return 3 if result.get("status") in ("unknown", "spawn_unknown", "provisioning") or \
                   result.get("error_code") == "schema_incompatible" else \
                   1 if result.get("status") == "failed" else 0
        if args.command == "init-key":
            print(message.init_key())
            return 0
        if args.command == "verify":
            print(json.dumps(message.verify(Path(args.body_file).read_text(encoding="utf-8"))))
            return 0
        if args.command == "resign":
            print(json.dumps(message.resign(args.repo,
                Path(args.file).read_text(encoding="utf-8"), args.comment_id,
                args.issue, args.title, scope_path=journal.journal_path()), ensure_ascii=False))
            return 0
        if args.command == "verify-execution":
            print(json.dumps(issue_tree.verify_execution(args.text)))
            return 0
        if args.command == "labels":
            # Labels live on GitHub; only an Owner's inherit consults the journal.
            print(json.dumps(labels_command(args), ensure_ascii=False))
            return 0
        path = journal.journal_path()
        if args.command == "init-journal":
            result = journal_guard.init_journal(path, force=args.force_empty, reason=args.reason)
            print(json.dumps(result, ensure_ascii=False))
            return 1 if result["status"] == "refused" else 0
        if args.command == 'operator':
            from bridge.core_admin import require_operator
            require_operator(path)
            options = dict(target_state=args.state, reason=args.reason, summary=args.summary,
                           expected_task_ref=args.expected_task_ref)
            if args.dry_run:
                result = journal.preview_operator_termination(path, args.operation_id, **options)
            else:
                result = journal.operator_terminate_delivering(path, args.operation_id, **options,
                    idempotency_key=args.idempotency_key, allow_held=args.allow_held,
                    release_clean_lease=args.release_clean_lease)
                if not args.no_flush:
                    owner.flush_operator_termination(path, result)
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "bind":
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
            if args.work_item_id == "owner" and args.command == "continue":
                print(json.dumps(owner.resume(path, args.task_ref), ensure_ascii=False))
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
        elif args.command == "backfill-finished-at":
            print(json.dumps(journal.backfill_terminal_finished_at(
                path, dry_run=args.dry_run, reason=args.reason), ensure_ascii=False))
        elif args.command == "reconcile-delivering":
            timeout = hapi.delivering_timeout_seconds(args.timeout_seconds)
            print(json.dumps(hapi.reconcile_delivering(path,
                hapi.Client(args.hapi_url, args.access_token), timeout_seconds=timeout,
                zombie_idle_seconds=args.zombie_idle_seconds, sample_interval_seconds=args.sample_interval_seconds,
                stale_ready_seconds=args.stale_ready_seconds), ensure_ascii=False))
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
            try:
                result["owner_delivery"] = owner.flush_worker(path, args.operation_id)
            except Exception as exc:
                result["owner_delivery"] = {"status": "pending", "reason": type(exc).__name__}
            result["sync"] = finish_sync()
            result["project"] = operation_project(path, result, waiting_on="Owner",
                                                   next_action="审阅成果")
            result["hapi_reference"] = autoreg.worker_operation(path, result)
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "cancel":
            result = journal.finish_operation(path, args.operation_id, reason=args.reason)
            try:
                result["owner_delivery"] = owner.flush_worker(path, args.operation_id)
            except Exception as exc:
                result["owner_delivery"] = {"status": "pending", "reason": type(exc).__name__}
            result["hapi_reference"] = autoreg.worker_operation(path, result)
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "closeout-comment":
            from bridge import closeout
            data = json.loads(sys.stdin.read() if args.json_file == '-' else Path(args.json_file).read_text(encoding="utf-8"))
            print(json.dumps(closeout.send_closeout_comment(path, data), ensure_ascii=False))
        elif args.command == "task-message":
            task_ref = f"{args.repo}#{args.issue}"
            if os.environ.get("COCODB_OWNER_CREDENTIAL"):
                owner.require_owner(path, task_ref, "task-message")
                if args.role and args.role != "owner":
                    raise ValueError("owner_role_mismatch")
                args.role = "owner"
            elif not args.role:
                raise ValueError("role is required without Owner credential")
            report_data = None
            if args.report_file:
                if args.role != "owner":
                    raise ValueError("report_file requires owner role")
                report_data = json.loads(Path(args.report_file).read_text(encoding="utf-8"))
                owner.record_report(path, task_ref, report_data, commit=False)
            body = Path(args.body_file).read_text(encoding="utf-8")
            result = message.send(path, args.repo, args.issue, args.role,
                args.kind, body, args.operation_id)
            if report_data is not None and result["status"] == "sent":
                result["report_event"] = owner.record_report(
                    path, task_ref, report_data)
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
                owner.require_if_managed(path, issue_tree.task_ref(args.repo, args.parent),
                                         "work-item create")
                result = issue_tree.create_work_item(path, args.repo, args.parent, args.key,
                    args.title, Path(args.body_file).read_text(encoding="utf-8"), args.role,
                    project=args.project,
                    own_labels=labels.compose(args.workspace, args.branch, args.kind))
                if result["status"] == "created":
                    result["hapi_reference"] = work_item_references(path, args, result)
            print(json.dumps(result, ensure_ascii=False))
        elif args.command == "project-execution":
            print(json.dumps(issue_tree.project_execution(path, args.org, args.project, args.repo,
                args.issue, args.hold == "true", args.active_turn), ensure_ascii=False))
        elif args.command == "publish-md":
            owner.require_if_managed(path, args.task, "publish-md" if args.push else "task.publish_md.local")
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
            if args.command == "dispatch" and not args.machine:
                raise ValueError("machine is required for direct dispatch")
            if args.command == "retry":
                previous = journal.operation(path, args.operation_id)
                if previous["state"] in journal.LIVE_STATES:
                    raise ValueError("retry requires a terminal operation")
            client = hapi.Client(args.hapi_url, args.access_token)
            if args.command in ("dispatch", "retry"):
                previous = None if args.command == "dispatch" else previous
                target_task = args.task if previous is None else previous["task_ref"]
                target_work_item = args.work_item if previous is None else previous["work_item_id"]
                breaker.dispatch_guard(path, target_task, target_work_item)
                caller = (owner.require_owner(path, target_task, "dispatch")
                          if os.environ.get("COCODB_OWNER_CREDENTIAL") else None)
                agent, model, permission_mode = args.agent, args.model, args.permission_mode
                effort = tier = evidence = None
                if caller:
                    from bridge import tool_roles
                    tier = args.tier or tool_roles.default_tier(args.role)
                    evidence = owner.resolve(args.role, tier)
                    agent = {"codex": "codex", "claude": "claude", "dsh": "dsh"}.get(evidence["runtime"])
                    if not agent:
                        raise ValueError("resolver_runtime_incompatible")
                    model = (json.dumps([evidence["provider"], evidence["execution_target"]],
                                        separators=(",", ":")) if agent == "dsh"
                             else evidence["execution_target"])
                    permission_mode = "yolo" if agent == "codex" else \
                                      "bypassPermissions" if agent == "claude" else "default"
                    effort = evidence["effort"]
                result = hapi.dispatch(path,
                    args.task if previous is None else previous["task_ref"],
                    args.work_item if previous is None else previous["work_item_id"],
                    args.machine if previous is None else previous["machine_id"],
                    agent, model, permission_mode, args.dir,
                    args.prompt_file, args.contract_revision, args.role, client,
                    None if previous is None else previous["operation_id"], args.session_name,
                    caller=caller, effort=effort, requested_tier=tier,
                    resolver_evidence=evidence)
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
            if os.environ.get("COCODB_OWNER_CREDENTIAL"):
                owner.require_owner(path, os.environ.get("COCODB_OWNER_TASK_REF"), "review " + args.review_action)
            if args.review_action == "prepare":
                result = review.prepare(path, args.repo, args.pr, args.worktree, args.machine,
                    args.declared_author, args.base_branch, args.repository_root,
                    args.reviewer, args.workdir, author_operation_id=args.author_operation_id)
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
        if (args.command in ("task-message", "resign") and isinstance(exc, ValueError)
                and str(exc).startswith(("reply_scope_violation:", "reply_scope_unverified:"))):
            print(json.dumps({"status": "failed", "error_code": str(exc)}, ensure_ascii=False))
        print(f"cocodb-bridge: {exc}", file=sys.stderr)
        return 1


def managed_arguments(args):
    action = args.command + "." + args.managed_action.replace("-", "_")
    params = {key: value for key, value in vars(args).items()
              if key not in ("command", "managed_action") and value is not None}
    return action, params
