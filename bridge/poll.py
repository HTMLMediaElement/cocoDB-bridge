"""Deterministic GitHub issue control-command polling."""

import json
from functools import partial
import os
from pathlib import Path
import re
import tempfile

from bridge import handoff, hapi, issue_tree, journal, message


SA_MARKER = re.compile(r"<!--\s*dsh-superagent:([^\s>]+)")


def update_sa_hold(file, tickets, held):
    target = Path(file)
    current = set(json.loads(target.read_text(encoding="utf-8"))["held_tickets"]) if target.exists() else set()
    current = current | tickets if held else current - tickets
    fd, temporary = tempfile.mkstemp(dir=target.parent, prefix=".cocodb-hold-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            json.dump({"held_tickets": sorted(current)}, output)
        os.replace(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)


def poll_commands(path, repo, issue, task, work_item, hold_file=None,
                  channel=None, operation_id=None, runner=None):
    issue_tree.task_ref(repo, issue)
    if channel == "hapi" and not operation_id:
        raise ValueError("hapi handoff requires --operation-id")
    endpoint = f"repos/{repo}/issues/{issue}/comments"
    comments = issue_tree.pages(issue_tree.api(endpoint, paginate=True, runner=runner))
    tickets = set()
    for comment in comments:
        tickets.update(SA_MARKER.findall(comment.get("body") or ""))
    with journal.connect(path, write=True) as conn:
        row = conn.execute("SELECT comment_id FROM command_cursors WHERE repo=? AND issue=?",
                           (repo, issue)).fetchone()
        cursor = row[0] if row else 0
    results = []
    hold_file = hold_file or os.environ.get("COCODB_SA_HOLD_FILE")
    for comment in sorted(comments, key=lambda item: int(item["id"])):
        comment_id = int(comment["id"])
        if comment_id <= cursor:
            continue
        body = comment.get("body") or ""
        author = comment.get("user") or {}
        event = {"comment_id": comment_id}
        if comment.get("updated_at") != comment.get("created_at"):
            event["status"] = "edited comment ignored"
        elif author.get("type") == "Bot":
            event["status"] = "ignored"
        else:
            command = message.parse_command(body, author.get("login"))
            if command is None:
                event["status"] = "ignored"
            elif command["action"] not in ("park", "continue"):
                event["status"] = "not implemented in W3-a"
            else:
                held = command["action"] == "park"
                source = f"gh-comment:{comment_id}"
                with journal.connect(path, write=True) as conn:
                    row = conn.execute("SELECT control_seq FROM holds WHERE task_ref=? AND work_item_id=?",
                                       (task, work_item)).fetchone()
                    seq = (row[0] if row else 0) + 1
                applied = journal.set_hold(path, task, work_item, held, seq, source)
                event.update(status="applied" if applied else "duplicate", action=command["action"])
                if applied:
                    event["control_seq"] = seq
                    event["sa_tickets"] = sorted(tickets)
                    if hold_file:
                        update_sa_hold(hold_file, tickets, held)
                    if not tickets:
                        event["warning"] = "no SA ticket marker found"
                    if not held and channel:
                        client = hapi.Client() if channel == "hapi" else None
                        event["handoff"] = handoff.deliver(path, task, work_item, channel,
                            operation_id, repo, issue, client)
                    receipt = (f"已应用 {command['action']}；control_seq={seq}；"
                               f"源评论 id={comment_id}；SA tickets={sorted(tickets)}")
                    if held:
                        receipt += "。当前 turn 不被终止，后续写工具被拒，新消息入账。"
                    event["receipt"] = message.send(path, repo, issue, "control",
                        "discussion", receipt, sender=partial(message.gh_send, runner=runner))["status"]
        results.append(event)
        with journal.connect(path, write=True) as conn:
            conn.execute("INSERT INTO command_cursors VALUES (?,?,?) ON CONFLICT(repo,issue) "
                         "DO UPDATE SET comment_id=excluded.comment_id", (repo, issue, comment_id))
    return results
