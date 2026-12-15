"""Owner CLI: reserve explicit intents; one controller performs side effects."""
import argparse
import json
import logging
import os
from pathlib import Path
import sqlite3
import sys

from .advisor.base import AdvisorTopic, AdvisorUnavailableError
from .advisor.hapi_agy import HapiAgyBackend
from .advisor.opus_claude import OpusClaudeBackend, OpusCursorBackend
from .advisor.selector import AdvisorSelector, NEON_BACKENDS, NEON_PRIORITY
from .controller import Controller, OWNER_BACKUP_MODEL
from .github_sync import Gh, GhError, GithubSync
from .hapi_client import HapiClient, HttpTransport, HubError, read_mode
from .reclaim import Kinds, Reclaimer
from .quota import MIN_INTERVAL, refresh_quotas
from .store import Store, issue_key
from .supplements import reserve as reserve_supplement
from .workspace import DEFAULT_AGENTS_DB


def issue(value):
    try:
        repo, number = value.rsplit("#", 1)
        return issue_key(repo, number)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected OWNER/REPO#NUMBER") from exc


def obj(value):
    try:
        result = json.loads(value)
        if isinstance(result, dict):
            return result
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected a JSON object")


def text_flags(parser, name, *, required=True):
    group = parser.add_mutually_exclusive_group(required=required)
    group.add_argument(f"--{name}")
    group.add_argument(f"--{name}-file", type=Path)


def binding_flags(parser):
    parser.add_argument("--run-id", required=True, help="stable idempotency key")
    parser.add_argument("--parent", type=issue, help="existing root Issue for a new child")
    parser.add_argument("--kind", help="registered child kind")
    parser.add_argument("--title", help="new child Issue title")
    parser.add_argument("--project-item", help="existing GitHub Project item ID")
    parser.add_argument("--resources-json", type=obj, help="explicit origin resource ownership")


def spawn_flags(parser):
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--delegate-result-file", metavar="FILE|-",
                        help="consume the unchanged delegate.resolve JSON result (or stdin)")
    source.add_argument("--spawn-json", type=obj, help="legacy native spawn (dispatch and advisor only)")
    parser.add_argument("--machine", help="explicit HAPI machine for --delegate-result-file")
    parser.add_argument("--directory", help="prepared canonical absolute directory for --delegate-result-file")


def read_spawn(args, kinds):
    """Consume resolver fields in code, without another registry or model override."""
    if not hasattr(args, "delegate_result_file"):
        return None
    child = args.command in ("child-create", "child-attach")
    if args.delegate_result_file is None:
        if child and args.spawn_json is not None:
            raise ValueError(f"{args.command} requires --delegate-result-file instead of --spawn-json")
        if args.machine is not None or args.directory is not None:
            raise ValueError("--machine and --directory require --delegate-result-file")
        return args.spawn_json
    if not args.machine or not args.machine.strip() or not args.directory or not args.directory.strip():
        raise ValueError("--delegate-result-file requires explicit --machine and --directory")
    source = args.delegate_result_file
    result = json.loads(sys.stdin.read() if source == "-" else Path(source).read_text(encoding="utf-8"))

    return resolved_spawn(result, args.machine, args.directory, kinds, args.kind if child else None)


def resolved_spawn(result, machine, directory, kinds, kind=None):
    if not machine or not directory:
        raise ValueError("resolver requires machine and directory")

    def check_result(value):
        if (not isinstance(value, dict) or value.get("isError") or value.get("error")
                or value.get("ok") is False):
            raise ValueError("delegate.resolve returned an error or invalid result")

    check_result(result)
    if "content" in result and "resolution" not in result:
        content = result["content"]
        if (not isinstance(content, list) or len(content) != 1 or not isinstance(content[0], dict)
                or content[0].get("type") != "text" or not isinstance(content[0].get("text"), str)):
            raise ValueError("expected one JSON text block in delegate.resolve MCP result")
        result = json.loads(content[0]["text"])
        check_result(result)
    if kind is not None:
        role = kinds.get(kind)["role"]
        if not role or result.get("role") != role:
            raise ValueError(f"{kind} requires delegate.resolve role {role!r}, got {result.get('role')!r}")
    resolution = result.get("resolution")
    check_result(resolution)
    if resolution.get("resolve") in ("error", "failed", "unresolved"):
        raise ValueError("delegate.resolve model is unresolved")
    agent, target = resolution.get("runtime"), resolution.get("execution_target")
    if not isinstance(agent, str) or agent not in ("codex", "claude", "cursor", "dsh", "agy"):
        raise ValueError("delegate.resolve requires a native runtime")
    spec = {"machine": machine, "directory": directory, "agent": agent}
    # Without a machine catalog, agy leaves its native model unspecified.
    # The controller uses REST /spawn, which supports that native default.
    native_default = agent == "agy" and target is None
    if result.get("peer_supported") is False and not native_default:
        raise ValueError("delegate.resolve target unsupported; refresh native machine catalog")
    if result.get("access") == "read_only":
        spec["permissionMode"] = read_mode(agent)
    if kind and kinds.get(kind).get("access") == "read_only" and result.get("access") not in (None, "read_only"):
        raise ValueError("managed read-only kind requires a read-only resolution")
    if not native_default and (not isinstance(target, str) or not target.strip()):
        raise ValueError("delegate.resolve requires a nonempty execution_target")
    if agent == "dsh":
        provider = resolution.get("provider")
        if not isinstance(provider, str) or not provider.strip():
            raise ValueError("delegate.resolve DSH requires a nonempty provider")
        target = json.dumps([provider, target], separators=(",", ":"), ensure_ascii=False)
    if not native_default:
        spec["model"] = target
    if (effort := resolution.get("effort")) is not None:
        if not isinstance(effort, str) or not effort.strip():
            raise ValueError("delegate.resolve effort must be a nonempty string when supplied")
        spec["effort"] = effort
    return spec


def parser():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--db", default=os.getenv("COCODB_V2_DB"), help="explicit SQLite ledger path")
    args.add_argument("--hub", default=os.getenv("COCODB_HAPI_URL"), help="HAPI base URL (JWT: COCODB_HAPI_TOKEN)")
    args.add_argument("--kinds", type=Path, help="kind registry override")
    args.add_argument("--gh-config-dir", type=Path, help="isolated cocoDB-bot gh configuration")
    args.add_argument("--task-root", type=Path, default=os.getenv("COCODB_V2_TASK_ROOT"),
                      help="explicit local Owner task Context Package root")
    args.add_argument("--max-child-thinking", type=int, default=3, help="managed child thinking-turn limit")
    args.add_argument("--temporary-root", type=Path, help="exclusive root for run-labelled temporary directories")
    args.add_argument("--local-machine", default=os.getenv("COCODB_LOCAL_MACHINE"),
                      help="HAPI machine id of the local resource host")
    args.add_argument("--agents-db", type=Path, default=os.getenv("COCODB_AGENTS_DB") or DEFAULT_AGENTS_DB,
                      help="canonical AGENTSDB used to validate workspace registration and migration")
    args.add_argument("--project-roots", default=os.getenv("COCODB_PROJECT_ROOTS"),
                      help="optional project=/absolute/root allowlist; every root still requires registration")
    args.add_argument("--project-roots-strict", action=argparse.BooleanOptionalAction,
                      default=os.getenv("COCODB_PROJECT_ROOTS_STRICT", "1").lower() not in ("0", "false", "no"),
                      help="validate project directories (default: enabled; disable only for compatibility tests)")
    args.add_argument("--owner-project-cwd", action=argparse.BooleanOptionalAction,
                      default=os.getenv("COCODB_OWNER_PROJECT_CWD", "0").lower() in ("1", "true", "yes"),
                      help="resolve automatic Owner cwd from registered Issue project/workspace")
    sub = args.add_subparsers(dest="command", required=True)
    usage = sub.add_parser("usage-refresh", help="explicitly probe HAPI quotas and persist a local snapshot")
    usage.add_argument("machine", help="exact HAPI machine id")
    usage.add_argument("--min-interval", type=float, default=MIN_INTERVAL,
                       help="minimum seconds between attempts, including failures (default: 600)")
    dispatch = sub.add_parser("dispatch", help="reserve a resolved spawn or a turn on the existing session")
    dispatch.add_argument("issue", type=issue)
    binding_flags(dispatch)
    text_flags(dispatch, "prompt")
    spawn_flags(dispatch)
    supplement = sub.add_parser("supplement", help="queue the next managed worker input at a turn boundary")
    supplement.add_argument("issue", type=issue)
    supplement.add_argument("--after-run", required=True, help="latest worker run in this generation")
    supplement.add_argument("--run-id", required=True, help="stable new input id")
    supplement.add_argument("--supersedes", help="replace only this waiting supplement, before reservation")
    text_flags(supplement, "prompt")
    attach = sub.add_parser("attach-manual", help="record an existing human-created HAPI session")
    attach.add_argument("issue", type=issue)
    binding_flags(attach)
    attach.add_argument("--session", required=True)
    for name in ("child-create", "child-attach"):
        child = sub.add_parser(name, help="reserve a native sub-Issue creation or attachment")
        child.add_argument("parent", type=issue)
        child.add_argument("--op", required=True, help="stable child operation id")
        child.add_argument("--kind", required=True)
        child.add_argument("--project-item", help="existing GitHub Project item ID")
        child.add_argument("--run-id", help="stable idempotency key for atomic dispatch")
        spawn_flags(child)
        text_flags(child, "prompt", required=False)
        child.add_argument("--resources-json", type=obj, help="explicit origin resource ownership")
        if name == "child-create":
            child.add_argument("--title", required=True)
            text_flags(child, "body")
            child.add_argument("--workspace", help="project workspace; supplies the proj: label")
            child.add_argument("--branch", help="product branch; supplies the branch: label")
        else:
            child.add_argument("child", type=issue)
    backfill = sub.add_parser(
        "labels-backfill", help="re-attach the labels recorded child operations already prove")
    backfill.add_argument("--apply", action="store_true",
                          help="write the labels; without it this is a read-only plan")
    post = sub.add_parser("post", help="reserve an idempotent marked comment")
    post.add_argument("issue", type=issue)
    post.add_argument("--op", required=True)
    post.add_argument("--target", type=issue, help="optional related Issue/PR")
    text_flags(post, "body")
    close = sub.add_parser("close", help="request close without deleting resources")
    close.add_argument("issue", type=issue)
    close.add_argument("--facts-json", type=obj, help="Owner-recorded kind gate facts")
    close.add_argument("--reclaim", action="store_true", help="explicitly request resource reclamation too")
    reclaim = sub.add_parser("reclaim", help="reclaim only the closed run's verified resources")
    reclaim.add_argument("issue", type=issue)
    park = sub.add_parser("park", help="stop forwarding and request native abort")
    park.add_argument("issue", type=issue)
    for name in ("advisor-start", "advisor-escalate"):
        advisor = sub.add_parser(name, help=("reserve a Neon topic" if name == "advisor-start"
                                              else "explicit Owner escalation to Opus with handoff"))
        advisor.add_argument("issue", type=issue)
        binding_flags(advisor)
        advisor.add_argument("--subject", required=True)
        text_flags(advisor, "context")
        text_flags(advisor, "question")
        spawn_flags(advisor)
        if name == "advisor-start":
            advisor.add_argument("--priority", action="append", choices=NEON_BACKENDS,
                                 help="current Neon backend preference (repeat in order)")
            advisor.add_argument("--unavailable", action="append", default=[], choices=NEON_BACKENDS,
                                 help="known unavailable backend before reservation")
    advisor_reply = sub.add_parser("advisor-reply", help="reserve a follow-up on the bound advisor generation")
    advisor_reply.add_argument("issue", type=issue)
    advisor_reply.add_argument("--run-id", required=True)
    text_flags(advisor_reply, "question")
    advisor_close = sub.add_parser("advisor-close", help="request confirmed stop after the Owner handoff")
    advisor_close.add_argument("issue", type=issue)
    advisor_close.add_argument("--handoff-path", required=True)
    annotate = sub.add_parser("annotate", help="link the root to its Vault task")
    annotate.add_argument("root", type=issue)
    annotate.add_argument("--vault-task", required=True, type=Path)
    status = sub.add_parser("status", help="read visible ledger evidence")
    status.add_argument("issue", nargs="?", type=issue)
    reconcile = sub.add_parser("reconcile-run", help="read native run evidence without replaying input")
    reconcile.add_argument("run_id")
    recover = sub.add_parser("reconcile-spawn", help="bind one verified late spawn and allow its original dispatch")
    recover.add_argument("run_id")
    recover.add_argument("--session-id", required=True)
    release = sub.add_parser("release-run", help="abandon an inactive needs-human worktree writer")
    release.add_argument("run_id")
    release.add_argument("--reason", required=True)
    repair_close = sub.add_parser("reconcile-issue-close", help="verify current GitHub closure for one registered Issue")
    repair_close.add_argument("issue", type=issue)
    for name in ("tick", "loop"):
        worker = sub.add_parser(name, help="perform one tick" if name == "tick" else "run the single controller")
        worker.add_argument("--repo", action="append", default=[], help="explicit repository to poll")
        if name == "loop":
            worker.add_argument("--interval", type=float, default=5, help="REST fallback interval (seconds)")
    return args


def read_text(args, field):
    path = getattr(args, f"{field}_file")
    return path.read_text() if path else getattr(args, field)


def bind_issue(args, controller):
    existing = controller.store.task(args.issue)
    if existing:
        if args.parent and args.parent != existing["parent_id"] or args.kind and args.kind != existing["kind"]:
            raise ValueError("given root or kind does not match the existing Issue")
        if args.project_item:
            controller.store.patch_metadata(args.issue, {"project_item_id": args.project_item})
        return
    raise ValueError("Issue is not registered; admit the root or reserve child-create/child-attach and tick first")


def advisor_selector():
    return AdvisorSelector((HapiAgyBackend(None), OpusCursorBackend(None), OpusClaudeBackend(None)))


def default_owner_spawn(local_machine):
    spec = {field: os.getenv(f"COCODB_OWNER_{field.upper()}")
            for field in ("agent", "model", "effort", "machine")}
    if not any(spec.values()):
        return None  # Manual dispatch remains available without a default Owner.
    spec["machine"] = spec["machine"] or local_machine
    return spec


def annotate(store, root, vault_task):
    task = store.task(root)
    if task is None or task["parent_id"] or not vault_task.is_absolute():
        raise ValueError("annotate requires an existing root and an absolute Vault path")
    value = str(vault_task)
    # Only the controller projects context.json from the current ledger.
    store.patch_metadata(root, {"vault_task": value})
    return value


def main(argv=None):
    cli = parser()
    args = cli.parse_args(argv)
    if not args.db:
        cli.error("--db (or COCODB_V2_DB) is required")
    needs_hapi = args.command in ("attach-manual", "reconcile-run", "reconcile-spawn", "release-run",
                                  "tick", "loop", "usage-refresh")
    token = os.getenv("COCODB_HAPI_TOKEN") if needs_hapi else None
    if needs_hapi and not args.hub:
        cli.error("--hub (or COCODB_HAPI_URL) is required")
    if needs_hapi and not token:
        cli.error("COCODB_HAPI_TOKEN must be supplied by the authorized runtime; no credential discovery")
    if args.command == "loop" and args.interval <= 0:
        cli.error("--interval must be positive")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        kinds = Kinds(args.kinds)
        spawn = read_spawn(args, kinds)  # Parse before binding Issues or reserving any intent.
        with Store(args.db) as store:
            if args.command == "usage-refresh":
                value = refresh_quotas(store, HttpTransport(args.hub, token), args.machine,
                                       min_interval=args.min_interval,
                                       notice=lambda text: print(text, file=sys.stderr, flush=True))
                print(json.dumps(value, indent=2, ensure_ascii=False))
                return 0
            hapi = HapiClient(HttpTransport(args.hub, token)) if needs_hapi else None
            github = GithubSync(store, Gh(config_dir=args.gh_config_dir),
                                usage_reader=hapi.usage_request if hapi else None)
            controller = Controller(store, hapi, github, kinds=kinds, max_child_thinking=args.max_child_thinking,
                                    task_root=args.task_root, advisors=advisor_selector(),
                                    owner_backup_model=os.getenv("COCODB_OWNER_BACKUP_MODEL") or OWNER_BACKUP_MODEL,
                                    agents_db=args.agents_db, project_roots=args.project_roots,
                                    project_roots_strict=args.project_roots_strict,
                                    owner_project_cwd=args.owner_project_cwd,
                                    owner_spawn=default_owner_spawn(args.local_machine) if args.command in ("tick", "loop") else None,
                                    reclaimer=Reclaimer(kinds, temporary_root=args.temporary_root,
                                                        local_machine_id=args.local_machine))
            match args.command:
                case "supplement":
                    value = reserve_supplement(store, args.issue, args.after_run, args.run_id,
                                               read_text(args, "prompt"), supersedes=args.supersedes)
                case "dispatch":
                    bind_issue(args, controller)
                    value = controller.dispatch(args.issue, args.run_id, read_text(args, "prompt"),
                                                spawn=spawn, resources=args.resources_json)
                case "attach-manual":
                    bind_issue(args, controller)
                    value = controller.attach_manual(args.issue, args.run_id, args.session,
                                                     resources=args.resources_json)
                case "labels-backfill":
                    value = controller.backfill_labels(apply=args.apply)
                case "child-create" | "child-attach":
                    op = args.op
                    if args.command == "child-create":
                        old = store.child_op(op)
                        prefix = args.parent.rsplit("#", 1)[1] + "-"
                        if old and old["request"]["parent"] != args.parent and not op.startswith(prefix):
                            op = prefix + op
                    dispatch = None
                    if any(value is not None for value in (args.run_id, spawn, args.prompt,
                                                           args.prompt_file, args.resources_json)):
                        dispatch = {"run_id": args.run_id, "spawn": spawn,
                                    "prompt": read_text(args, "prompt") if (
                                        args.prompt is not None or args.prompt_file is not None) else None,
                                    "resources": args.resources_json}
                    value = controller.reserve_child(
                        args.parent, op, args.kind, title=getattr(args, "title", None),
                        body=read_text(args, "body") if args.command == "child-create" else None,
                        child=getattr(args, "child", None), project_item=args.project_item,
                        workspace=getattr(args, "workspace", None),
                        branch=getattr(args, "branch", None), dispatch=dispatch)
                case "post":
                    task = controller.status(args.issue)["tasks"][0]
                    if task["state"] == "parked":
                        raise ValueError("Issue is parked")
                    value = github.reserve_post(args.op, args.issue, read_text(args, "body"), target=args.target)
                case "advisor-start" | "advisor-escalate":
                    bind_issue(args, controller)
                    topic = AdvisorTopic(args.subject, read_text(args, "context"), read_text(args, "question"))
                    backup = args.command == "advisor-escalate"
                    priority = (getattr(args, "priority", None) or
                                (os.getenv("COCODB_ADVISOR_PRIORITY") or ",".join(NEON_PRIORITY)).split(","))
                    if any(item not in NEON_BACKENDS for item in priority):
                        raise ValueError("invalid Neon advisor priority")
                    value = controller.advisor_start(args.issue, args.run_id, topic, priority=priority,
                                                     unavailable=getattr(args, "unavailable", ()),
                                                     spawn=spawn, backup=backup)
                case "advisor-reply":
                    value = controller.advisor_reply(args.issue, args.run_id, read_text(args, "question"))
                case "advisor-close":
                    value = controller.advisor_close(args.issue, args.handoff_path)
                case "close":
                    value = controller.close(args.issue, facts=args.facts_json, reclaim=args.reclaim)
                case "reclaim":
                    value = controller.reclaim(args.issue)
                case "park":
                    value = controller.park(args.issue)
                case "annotate":
                    value = annotate(store, args.root, args.vault_task)
                case "status":
                    value = controller.status(args.issue)
                case "reconcile-run":
                    value = controller.reconcile_run(args.run_id)
                case "reconcile-spawn":
                    value = controller.reconcile_spawn(args.run_id, args.session_id)
                case "release-run":
                    value = controller.release_run(args.run_id, args.reason)
                case "reconcile-issue-close":
                    value = controller.reconcile_issue_close(args.issue)
                case "tick":
                    controller.tick(args.repo)
                    value = controller.status()
                case "loop":
                    controller.loop(args.repo, interval=args.interval)
                    return 0
            print(json.dumps(value, indent=2, ensure_ascii=False))
            return 0
    except KeyboardInterrupt:
        return 0
    except (ValueError, OSError, KeyError, sqlite3.Error, HubError, GhError, AdvisorUnavailableError) as exc:
        print(f"cocodb-v2: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
