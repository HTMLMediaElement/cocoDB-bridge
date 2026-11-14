"""Local journal control CLI. Session IDs are Claude native IDs."""

import argparse
import json
import sys

from bridge import journal
from bridge import hapi


def parser():
    root = argparse.ArgumentParser(prog="cocodb-bridge")
    commands = root.add_subparsers(dest="command", required=True)
    bind = commands.add_parser("bind", help="bind a Claude native session ID")
    bind.add_argument("session_id")
    bind.add_argument("task_ref")
    bind.add_argument("work_item_id")
    bind.add_argument("--mode", choices=("direct", "managed", "linked_history"), required=True)
    bind.add_argument("--owner-epoch", type=int, default=0)
    unbind = commands.add_parser("unbind")
    unbind.add_argument("session_id")
    for name in ("park", "continue"):
        command = commands.add_parser(name)
        command.add_argument("task_ref")
        command.add_argument("work_item_id")
        command.add_argument("control_seq", type=int)
        command.add_argument("source_event_id")
    commands.add_parser("held-inputs")
    commands.add_parser("status")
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
        connection_args(command)

    dispatch_args(commands.add_parser("dispatch"), True)
    dispatch_args(commands.add_parser("retry"), False)
    reconcile = commands.add_parser("reconcile")
    reconcile.add_argument("operation_id")
    connection_args(reconcile)
    show = commands.add_parser("operation")
    show.add_argument("operation_id")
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
    return root


def rows(conn, query):
    return [dict(row) for row in conn.execute(query)]


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        path = journal.journal_path()
        if args.command == "bind":
            journal.bind(path, args.session_id, args.task_ref, args.work_item_id,
                         args.mode, args.owner_epoch)
        elif args.command == "unbind":
            journal.unbind(path, args.session_id)
        elif args.command in ("park", "continue"):
            journal.set_hold(path, args.task_ref, args.work_item_id,
                             args.command == "park", args.control_seq, args.source_event_id)
        elif args.command == "held-inputs":
            with journal.connect(path) as conn:
                print(json.dumps(rows(conn, "SELECT * FROM held_inputs ORDER BY id"), ensure_ascii=False))
        elif args.command == "status":
            with journal.connect(path) as conn:
                print(json.dumps({"bindings": rows(conn, "SELECT * FROM bindings ORDER BY session_id"),
                                  "holds": rows(conn, "SELECT * FROM holds ORDER BY task_ref,work_item_id")},
                                 ensure_ascii=False))
        elif args.command == "operation":
            print(json.dumps(journal.operation(path, args.operation_id), ensure_ascii=False))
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
                    None if previous is None else previous["operation_id"])
            elif args.command == "reconcile":
                result = hapi.reconcile(path, args.operation_id, client)
            elif args.command == "sync-native":
                result = hapi.sync_native(path, args.operation_id, client)
            else:
                result = hapi.redeliver(path, args.operation_id, args.prompt_file, client)
            print(json.dumps(result, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"cocodb-bridge: {exc}", file=sys.stderr)
        return 1
