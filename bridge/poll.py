"""Deterministic GitHub issue control-command polling."""
import fcntl
import json
from functools import partial
import os
from pathlib import Path
import tempfile
from datetime import datetime, timezone
from bridge import handoff, issue_tree, journal, message, review
def targets(path, repo, issue, task=None, work_item=None):
    with journal.connect(path, write=True) as conn:
        rows = [dict(row) for row in conn.execute(
            "SELECT task_ref,work_item_id,issue_number FROM work_items "
            "WHERE task_ref LIKE ? AND issue_number=?", (f"{repo}#%", issue))]
        if rows:
            return rows
        task = task or issue_tree.task_ref(repo, issue)
        rows = [dict(row) for row in conn.execute(
            "SELECT task_ref,work_item_id,issue_number FROM work_items WHERE task_ref=? "
            "AND work_item_id IS NOT NULL", (task,))]
    return rows or ([{"task_ref": task, "work_item_id": work_item, "issue_number": issue}]
                    if task and work_item else [])

def project_state(path, repo, issue, comments, runner=None, rows=None):
    rows = targets(path, repo, issue) if rows is None else rows
    with journal.connect(path, write=True) as conn:
        held = any((conn.execute("SELECT held FROM holds WHERE task_ref=? AND work_item_id=?",
                (row["task_ref"], row["work_item_id"])).fetchone() or [0])[0] for row in rows)
        live = any(conn.execute("SELECT 1 FROM operations WHERE task_ref=? AND work_item_id=? "
                "AND state IN ('intent','spawning','spawn_unknown','delivering','delivery_unknown','running')",
                (row["task_ref"], row["work_item_id"])).fetchone() for row in rows)
        result = any(conn.execute("SELECT 1 FROM operations WHERE task_ref=? AND work_item_id=? "
                "AND state IN ('completed','failed','cancelled','spawn_failed','delivery_failed')",
                (row["task_ref"], row["work_item_id"])).fetchone() for row in rows)
        # A confirmed Owner brief is also a durable result for native SA work,
        # including parent issues without any dispatched work items.
        result = result or conn.execute("SELECT 1 FROM messages_out WHERE repo=? AND issue=? "
                "AND role='owner' AND kind='brief' AND comment_id IS NOT NULL",
                (repo, issue)).fetchone() is not None
        stale = conn.execute("SELECT human_comment_id FROM stale_issues WHERE repo=? AND issue=?",
                             (repo, issue)).fetchone()
    human = [item for item in comments if (item.get("user") or {}).get("login") ==
             os.environ.get("COCODB_HUMAN", "oodavy41")]
    latest_id = max((int(item["id"]) for item in human), default=0)
    waiting = "人类" if held or result and not live else "Worker" if live else "Owner"
    if stale and (latest_id > stale[0] or waiting != "人类"):
        with journal.connect(path, write=True) as conn:
            conn.execute("DELETE FROM stale_issues WHERE repo=? AND issue=?", (repo, issue))
        stale = None
    try:
        issue_data = issue_tree.api(f"repos/{repo}/issues/{issue}", runner=runner)
    except Exception:
        issue_data = {}
    if not isinstance(issue_data, dict):
        issue_data = {}
    if issue_data.get("state") == "closed":
        with journal.connect(path, write=True) as conn:
            conn.execute("DELETE FROM project_pending WHERE repo=? AND issue=?", (repo, issue))
        return {"status": "closed"}
    stamp = max(issue_data.get("updated_at") or issue_data.get("created_at") or "",
                max((item.get("created_at", "") for item in human), default=""))
    try:
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(stamp.replace("Z", "+00:00"))).days
    except (AttributeError, ValueError, TypeError):
        age = 0
    stale_days = int(os.environ.get("COCODB_STALE_DAYS", "14"))
    overdue = waiting == "人类" and (stale is not None or age > stale_days)
    if overdue and not stale:
        receipt = message.send(path, repo, issue, "control", "discussion",
            f"等待人类回复已超过 {stale_days} 天，已标记为暂缓。",
            sender=partial(message.gh_send, runner=runner))
        if receipt["status"] == "sent":
            with journal.connect(path, write=True) as conn:
                conn.execute("INSERT OR REPLACE INTO stale_issues VALUES (?,?,?)",
                             (repo, issue, latest_id))
    status = "Paused" if held or overdue else "In Progress"
    return issue_tree.configured_project(path, repo, issue, status=status,
        waiting_on=waiting, next_action="审阅成果" if result and not live else None,
        runner=runner)

def update_sa_hold(file, thread, held):
    target = Path(file)
    # Keep the lock inode stable across atomic replacements of the data file.
    with Path(str(target) + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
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


def command_step(path, target, ident, source, step, action):
    """Resume only an unfinished side effect of a control event."""
    key = (target, ident, source, step)
    with journal.connect(path) as conn:
        if conn.execute("SELECT 1 FROM command_steps WHERE task_ref=? AND work_item_id=? "
                        "AND source_event_id=? AND step=?", key).fetchone():
            return None
    result = action()
    if result is None or result.get("status") in ("sent", "nothing_to_deliver"):
        with journal.connect(path, write=True) as conn:
            conn.execute("INSERT OR IGNORE INTO command_steps VALUES (?,?,?,?)", key)
    return result

def poll_commands(path, repo, issue, task=None, work_item=None, hold_file=None,
                  channel=None, operation_id=None, runner=None):
    issue_tree.task_ref(repo, issue)
    if channel == "hapi" and not operation_id:
        raise ValueError("hapi handoff requires --operation-id")
    endpoint = f"repos/{repo}/issues/{issue}/comments"
    comments = issue_tree.pages(issue_tree.api(endpoint, paginate=True, runner=runner))
    thread = f"{repo}#{issue}"
    items = targets(path, repo, issue, task, work_item)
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
                applied_items, resumed_items, active_items = [], [], []
                for item in items:
                    target, ident = item["task_ref"], item["work_item_id"]
                    with journal.connect(path, write=True) as conn:
                        row = conn.execute("SELECT held,control_seq,source_event_id FROM holds "
                                           "WHERE task_ref=? AND work_item_id=?", (target, ident)).fetchone()
                        row = dict(row) if row else None
                    if journal.set_hold(path, target, ident, held,
                                        (row["control_seq"] if row else 0) + 1, source):
                        applied_items.append(ident)
                        seq = (row["control_seq"] if row else 0) + 1
                    elif (row and row["source_event_id"] == source
                          and bool(row["held"]) == held):
                        # Resume this event without incrementing its control sequence.
                        resumed_items.append(ident)
                        seq = row["control_seq"]
                    else:
                        continue
                    active_items.append(item)
                receipt = None
                if applied_items or resumed_items:
                    receipt = (f"已执行 `{command['action']}`；控制序号：`{seq}`；"
                               f"来源评论：`{comment_id}`；任务线程：`{thread}`")
                    if held:
                        receipt += "。当前轮次继续运行；后续写入受阻，新消息已记录。"
                if applied_items:
                    status = "applied"
                elif resumed_items and not message.already_sent(
                        path, repo, issue, "control", "discussion", receipt):
                    status = "resumed"
                else:
                    status = "duplicate"
                event.update(status=status, action=command["action"])
                if status != "duplicate":
                    handoff_pending = False
                    for item in active_items:
                        target, ident = item["task_ref"], item["work_item_id"]
                        child = item["issue_number"] or issue
                        if hold_file:
                            command_step(path, target, ident, source, "sa_hold",
                                partial(update_sa_hold, hold_file, f"{repo}#{child}", held))
                        if not held and channel:
                            delivered = command_step(path, target, ident, source, "handoff",
                                partial(handoff.deliver, path, target, ident, channel,
                                        operation_id, repo, child))
                            if delivered is not None:
                                event["handoff"] = delivered
                                handoff_pending |= delivered["status"] not in ("sent", "nothing_to_deliver")
                    event["control_seq"] = seq
                    event["work_items"] = applied_items or resumed_items
                    event["sa_thread"] = thread
                    event["project"] = project_state(path, repo, issue, comments, runner, items)
                    for item in items:
                        child = item["issue_number"]
                        if child and child != issue:
                            replies = issue_tree.pages(issue_tree.api(
                                f"repos/{repo}/issues/{child}/comments", paginate=True, runner=runner))
                            project_state(path, repo, child, replies, runner)
                    if handoff_pending:
                        event["receipt"] = "unknown"
                    else:
                        event["receipt"] = message.send(path, repo, issue, "control",
                            "discussion", receipt, sender=partial(message.gh_send, runner=runner),
                            runner=runner)["status"]
        results.append(event)
        if event.get("receipt") == "unknown":
            # Do not let later comments supersede this recoverable control event.
            break
        with journal.connect(path, write=True) as conn:
            conn.execute("INSERT INTO command_cursors VALUES (?,?,?) ON CONFLICT(repo,issue) "
                         "DO UPDATE SET comment_id=excluded.comment_id", (repo, issue, comment_id))
    project_state(path, repo, issue, comments, runner, items)
    with journal.connect(path, write=True) as conn:
        pending = [(row["repo"], row["issue"]) for row in conn.execute(
            "SELECT repo,issue FROM project_pending WHERE repo!=? OR issue!=?", (repo, issue))]
    for other_repo, other_issue in pending:
        try:
            other_comments = issue_tree.pages(issue_tree.api(
                f"repos/{other_repo}/issues/{other_issue}/comments", paginate=True, runner=runner))
            project_state(path, other_repo, other_issue, other_comments, runner)
        except Exception:
            continue
    return results

REVIEW_OWNER_NOTE = ("以下 PR 由执行者交付，审阅由 Owner 发起：读执行者的简报确认作者族，选择跨族审阅者，"
                    "再经 bridge review 命令派发与发布；执行器不会替你选定审阅者。")

RUNNING_OPERATION = ("intent", "spawning", "spawn_unknown", "delivering", "delivery_unknown", "running")


def journal_row(path, operation_id):
    """The dispatch operation a plan names, or None when the journal no longer has it."""
    with journal.connect(path) as conn:
        row = conn.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
    return dict(row) if row else None


def delivered_plans(path, repo, issue, runner=None):
    """The review plans of PRs whose work belongs to this Issue, newest first.

    Plans recorded before the Issue was part of the plan are attributed once, from the
    closing reference in the PR's own commits, so nothing silently stops being reminded.
    """
    with journal.connect(path) as conn:
        rows = conn.execute("SELECT * FROM reviews WHERE repo=? AND state != 'merged' ORDER BY pr DESC",
                            (repo,)).fetchall()
    found = []
    for row in rows:
        known = row["issue"] if row["issue"] is not None else review.known_issue(
            path, repo, row["pr"], runner=runner)
        if known == issue:
            found.append({**dict(row), "issue": known})
    return found


def reviewer_label(row):
    """The plan's reviewer as a person reads it, or the recorded key when it is one this build does not know."""
    return (review.REVIEWERS.get(row["reviewer"]) or {}).get("label") or row["reviewer"] or "未选定"


def pull_head(repo, pr, runner=None):
    """The head commit of an open PR, or None when it is closed, merged, or cannot be read now."""
    try:
        state = issue_tree.api(f"repos/{repo}/pulls/{pr}", runner=runner)
    except Exception:
        return None
    if not isinstance(state, dict) or state.get("merged") or state.get("state") != "open":
        return None
    return (state.get("head") or {}).get("sha") or ""


def review_outlook(path, row, head):
    """What the Owner must do about one delivered PR, or None when it is already with a reviewer."""
    if row["operation_id"]:
        operation = journal_row(path, row["operation_id"])
        # A dispatch that is over without a review is a failure to resume; one still running asks nothing.
        if operation is not None and operation["state"] in RUNNING_OPERATION:
            return None
        if row["state"] in ("approved", "merged", "changes_requested", "blocked", "needs_review"):
            return None
        if row["state"] == "reviewed":
            return (f"- PR #{row['pr']}：审阅已出结论但尚未发布（第 {row['round']} 轮，"
                    f"跨族审阅者 {reviewer_label(row)}），由 Owner 执行 `review apply`，通过后再 `review finish`")
        state = operation["state"] if operation else "记录缺失"
        error = operation.get("last_error") if operation else None
        return (f"- PR #{row['pr']}：审阅会话没有产出结论（{state}"
                f"{'：' + error if error else ''}），"
                f"跨族审阅者 {reviewer_label(row)}，需 Owner 执行 `review retry` 重建审阅并派发")
    if head != row["reviewed_head"]:
        return (f"- PR #{row['pr']}：审阅快照已过期（提交已变为 {head[:8]}），需重新 `review prepare`；"
                f"跨族审阅者 {reviewer_label(row)}")
    return (f"- PR #{row['pr']}：尚未派出审阅会话（第 {row['round']} 轮，跨族审阅者 {reviewer_label(row)}），"
            f"由 Owner 执行 `review dispatch`")


def owner_review_reminder(path, repo, issue, runner=None):
    """Tell the Owner, once per PR state, that a delivered PR awaits the review only it may start (#60).

    The PR response belongs to the Owner: it reads the worker's delivery, confirms the author
    family and picks the cross-family reviewer. The text is a function of the plans' states, so
    an unchanged state repeats nothing, and an unclear earlier send is recovered with its own
    body before a new line is composed.
    """
    message.retry_pending_send(path, repo, issue, "owner", "discussion", "review-owner",
                               sender=partial(message.gh_send, runner=runner), runner=runner)
    lines = []
    for row in delivered_plans(path, repo, issue, runner=runner):
        head = pull_head(repo, row["pr"], runner=runner)
        if head is None:
            continue
        outlook = review_outlook(path, row, head)
        if outlook:
            lines.append(outlook)
    if not lines:
        return {"status": "skipped"}
    text = REVIEW_OWNER_NOTE + "\n\n" + "\n".join(lines)
    if message.already_sent(path, repo, issue, "owner", "discussion", text, op="review-owner"):
        return {"status": "already"}
    receipt = message.send(path, repo, issue, "owner", "discussion", text, op="review-owner",
                           sender=partial(message.gh_send, runner=runner), runner=runner)
    return {"status": receipt["status"], "seq": receipt["seq"]}


def sweep(path, runner=None):
    with journal.connect(path, write=True) as conn:
        rows = conn.execute("SELECT task_ref,issue_number FROM work_items WHERE issue_number IS NOT NULL").fetchall()
        pending = conn.execute("SELECT repo,issue FROM project_pending").fetchall()
        briefs = conn.execute("SELECT DISTINCT repo,issue FROM messages_out "
            "WHERE role='owner' AND kind='brief' AND comment_id IS NOT NULL").fetchall()
        plans = conn.execute("SELECT repo,pr,issue,task_ref FROM reviews WHERE state != 'merged'").fetchall()
    refs = {(row["task_ref"].rsplit("#", 1)[0], int(row["task_ref"].rsplit("#", 1)[1]))
            for row in rows}
    refs.update((row["task_ref"].rsplit("#", 1)[0], row["issue_number"]) for row in rows)
    refs.update((row["repo"], row["issue"]) for row in pending)
    refs.update((row["repo"], row["issue"]) for row in briefs)
    # A plan dispatches under its PR number; the Issue it belongs to is what a reminder addresses.
    for row in plans:
        if row["issue"] is None:
            review.known_issue(path, row["repo"], row["pr"], runner=runner)
            with journal.connect(path) as conn:
                current = conn.execute("SELECT issue FROM reviews WHERE repo=? AND pr=?",
                                       (row["repo"], row["pr"])).fetchone()
            row = {**dict(row), "issue": current["issue"] if current else None}
        if row["issue"]:
            refs.add((row["repo"], int(row["issue"])))
    output = []
    for repo, issue in sorted(refs):
        try:
            state = issue_tree.api(f"repos/{repo}/issues/{issue}", runner=runner)
            if isinstance(state, dict) and state.get("state") == "closed":
                with journal.connect(path, write=True) as conn:
                    conn.execute("DELETE FROM project_pending WHERE repo=? AND issue=?", (repo, issue))
                output.append({"repo": repo, "issue": issue, "status": "closed"})
                continue
            entry = {"repo": repo, "issue": issue,
                     "events": poll_commands(path, repo, issue, runner=runner)}
            try:
                reminder = owner_review_reminder(path, repo, issue, runner=runner)
                if reminder["status"] not in ("skipped", "already"):
                    entry["review"] = reminder
            except Exception as exc:
                entry["review"] = {"status": "failed", "reason": str(exc)[:200]}
            with journal.connect(path, write=True) as conn:
                failure = conn.execute("SELECT error FROM project_pending WHERE repo=? AND issue=?",
                                       (repo, issue)).fetchone()
            if failure:
                entry["error"] = failure["error"]
            output.append(entry)
        except Exception as exc:
            output.append({"repo": repo, "issue": issue, "error": str(exc)})
    return output
