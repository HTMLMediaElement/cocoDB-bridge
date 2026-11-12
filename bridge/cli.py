"""Local journal control CLI. Session IDs are Claude native IDs."""

import argparse
import json
import sys

from bridge import journal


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
        return 0
    except Exception as exc:
        print(f"cocodb-bridge: {exc}", file=sys.stderr)
        return 1
