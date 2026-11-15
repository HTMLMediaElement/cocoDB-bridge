"""Deterministic GitHub issue control-command polling."""

import json
from functools import partial
import os
from pathlib import Path
import tempfile

from bridge import handoff, hapi, issue_tree, journal, message


def update_sa_hold(file, thread, held):
    target = Path(file)
    state = json.loads(target.read_text(encoding="utf-8")) if target.exists() else {}
    current = {ref for ref in state.get("held_threads", []) if ref.lower() != thread.lower()}
    if held:
        current.add(thread)
    state["held_threads"] = sorted(current)
    fd, temporary = tempfile.mkstemp(dir=target.parent, prefix=".cocodb-hold-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            json.dump(state, output)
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
    issue_tree.configured_project(path, repo, issue, runner=runner)
    thread = f"{repo}#{issue}"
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
                    event["sa_thread"] = thread
                    if hold_file:
                        update_sa_hold(hold_file, thread, held)
                    if not held and channel:
                        client = hapi.Client() if channel == "hapi" else None
                        event["handoff"] = handoff.deliver(path, task, work_item, channel,
                            operation_id, repo, issue, client)
                    event["project"] = issue_tree.configured_project(path, repo, issue,
                        status=os.environ.get("COCODB_PROJECT_PAUSED_OPTION") if held else "In Progress",
                        waiting_on="人类" if held else "Owner", runner=runner)
                    receipt = (f"已执行 `{command['action']}`；控制序号：`{seq}`；"
                               f"来源评论：`{comment_id}`；任务线程：`{thread}`")
                    if held:
                        receipt += "。当前轮次继续运行；后续写入受阻，新消息已记录。"
                    event["receipt"] = message.send(path, repo, issue, "control",
                        "discussion", receipt, sender=partial(message.gh_send, runner=runner))["status"]
        results.append(event)
        with journal.connect(path, write=True) as conn:
            conn.execute("INSERT INTO command_cursors VALUES (?,?,?) ON CONFLICT(repo,issue) "
                         "DO UPDATE SET comment_id=excluded.comment_id", (repo, issue, comment_id))
    return results
