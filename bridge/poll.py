"""Deterministic GitHub issue control-command polling."""
import fcntl
import json
from functools import partial
import os
from pathlib import Path
import tempfile
from datetime import datetime, timezone
from bridge import hapi, handoff, issue_tree, journal, message, review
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

FINISH_NOTE = "执行者已交付但 SA 未登记结果，请 Owner 收尾：登记结果或重派执行者。"

def finish_issue(path, repo, issue, runner=None, rows=None):
    """Remind the Owner that a delivered worker result was never registered (rule 2).

    A worker reporting moves the work item to WaitingOn=Owner, so a completed
    operation without the `result_received` outcome is exactly a delivery the SA
    never closed. The reminder goes on the issue the delivery was made on, never
    on a parent issue that merely lists the same work item, and a held issue or a
    live worker keeps its own state: that result is still the Worker's.
    """
    rows = targets(path, repo, issue) if rows is None else rows
    own = [row for row in rows if row["issue_number"] == issue]
    if not own:
        return {"status": "skipped"}
    with journal.connect(path, write=True) as conn:
        live = any(conn.execute("SELECT 1 FROM operations WHERE task_ref=? AND work_item_id=? "
                    "AND state IN ('intent','spawning','spawn_unknown','delivering',"
                    "'delivery_unknown','running')", (row["task_ref"], row["work_item_id"])).fetchone()
                   for row in own)
        held = any(conn.execute("SELECT held FROM holds WHERE task_ref=? AND work_item_id=?",
                    (row["task_ref"], row["work_item_id"])).fetchone() for row in own)
        # The latest attempt decides: an older unregistered attempt that was retried
        # and closed afterwards is not still owed.
        delivered = any(
            (row := conn.execute("SELECT state,outcome FROM operations WHERE task_ref=? AND "
                "work_item_id=? ORDER BY attempt_no DESC LIMIT 1",
                (item["task_ref"], item["work_item_id"])).fetchone()) is not None
            and row[0] == "completed" and row[1] != "result_received"
            for item in own)
    if live or held or not delivered:
        return {"status": "skipped"}
    if message.already_sent(path, repo, issue, "owner", "discussion", FINISH_NOTE, op="finish"):
        return {"status": "already"}
    receipt = message.send(path, repo, issue, "owner", "discussion", FINISH_NOTE, op="finish",
                           sender=partial(message.gh_send, runner=runner), runner=runner)
    project_state(path, repo, issue, [], runner=runner, rows=rows)
    return {"status": receipt["status"], "seq": receipt["seq"]}

def review_client():
    """The HAPI client of a reviewer dispatch; None when HAPI is not configured."""
    try:
        return hapi.Client()
    except ValueError:
        return None

def sweep_reviews(path, repo, root, machine, runner=None, client=None, contract_revision=None):
    """Move every open PR that nobody reviewed one step: plan, dispatch, or apply.

    A plan is only the snapshot; `review dispatch` is what starts the reviewer in
    its own HAPI session. A reviewer that has finished leaves its review.md, and
    that verdict is published and, when it passes, merged -- all through the same
    journal-first steps the Owner uses by hand. Every step is idempotent, so the
    next hourly run only picks up the PRs that moved on, and one PR failing never
    stops the others. Errors are reported, never raised, so the scan still ends.
    """
    if not review.REPOSITORY.fullmatch(repo or ""):
        return {"status": "skipped", "reason": "repo"}
    if not machine:
        return {"status": "skipped", "reason": "machine"}
    client = client if client is not None else review_client()
    if client is None:
        return {"status": "skipped", "reason": "hapi"}
    contract = contract_revision or os.environ.get("COCODB_CONTRACT_REF")
    if not contract:
        return {"status": "skipped", "reason": "contract"}
    results = []
    try:
        pulls = review.pages(f"repos/{repo}/pulls?state=open&per_page=100", runner=runner,
                             failure="GitHub pull request list failed")
    except Exception as exc:
        return {"status": "failed", "reason": f"{type(exc).__name__}: {str(exc)[:200]}"}
    for pull in pulls:
        number = int((pull or {}).get("number") or 0)
        if not number:
            continue
        try:
            results.append(dict(pr=number, **advance_review(path, repo, number, root,
                                                           machine, client, contract, runner)))
        except review.Blocked as exc:
            # A person has to decide (author family, used-up rounds, a moved head).
            results.append({"pr": number, "status": "blocked", "reason": str(exc)[:200]})
        except Exception as exc:
            results.append({"pr": number, "status": "failed",
                            "reason": f"{type(exc).__name__}: {str(exc)[:200]}"})
    return {"status": "done", "reviews": results}

def advance_review(path, repo, pr, root, machine, client, contract_revision, runner=None):
    """One PR's next step: prepare, dispatch, apply the written review, then merge it."""
    current = review.record(path, repo, pr)
    if current is None:
        review.prepare(path, repo, pr, None, machine, repository_root=root, runner=runner)
        current = review.record(path, repo, pr)
    if current["state"] == "planned":
        review.dispatch_review(path, repo, pr, client, contract_revision)
        current = review.record(path, repo, pr)
    review_file = current["review_path"] or ""
    # Path("") is "." and always exists: only a recorded review file counts.
    if current["state"] == "dispatched" and review_file and Path(review_file).is_file():
        # The reviewer is done: publish its verdict for the recorded commit.
        review.apply_review(path, repo, pr, current["review_path"], runner=runner)
        current = review.record(path, repo, pr)
    if current["state"] == "approved":
        # The standing rule merges a passing, tested review; finish re-checks the
        # recorded commit, the base branch and mergeability itself and refuses otherwise.
        review.finish(path, repo, pr, runner=runner)
        current = review.record(path, repo, pr)
    return {"status": current["state"],
            "reviewer": (review.REVIEWERS.get(current["reviewer"]) or {}).get("label"),
            "round": current["round"]}

def sweep(path, runner=None):
    """The hourly scan: control events, stale Project state, and Owner close-up reminders.

    The review catch-up is its own step (`sweep_reviews`) so a GitHub or HAPI
    failure there cannot hide the issue rollup this one produces.
    """
    with journal.connect(path, write=True) as conn:
        rows = conn.execute("SELECT task_ref,issue_number FROM work_items WHERE issue_number IS NOT NULL").fetchall()
        pending = conn.execute("SELECT repo,issue FROM project_pending").fetchall()
        briefs = conn.execute("SELECT DISTINCT repo,issue FROM messages_out "
            "WHERE role='owner' AND kind='brief' AND comment_id IS NOT NULL").fetchall()
    refs = {(row["task_ref"].rsplit("#", 1)[0], int(row["task_ref"].rsplit("#", 1)[1]))
            for row in rows}
    refs.update((row["task_ref"].rsplit("#", 1)[0], row["issue_number"]) for row in rows)
    refs.update((row["repo"], row["issue"]) for row in pending)
    refs.update((row["repo"], row["issue"]) for row in briefs)
    output = []
    for repo, issue in sorted(refs):
        try:
            state = issue_tree.api(f"repos/{repo}/issues/{issue}", runner=runner)
            if isinstance(state, dict) and state.get("state") == "closed":
                with journal.connect(path, write=True) as conn:
                    conn.execute("DELETE FROM project_pending WHERE repo=? AND issue=?", (repo, issue))
                output.append({"repo": repo, "issue": issue, "status": "closed"})
                continue
            events = poll_commands(path, repo, issue, runner=runner)
            finish = finish_issue(path, repo, issue, runner=runner)
            entry = {"repo": repo, "issue": issue, "events": events}
            if finish["status"] != "skipped":
                entry["finish"] = finish
            with journal.connect(path, write=True) as conn:
                failure = conn.execute("SELECT error FROM project_pending WHERE repo=? AND issue=?",
                                       (repo, issue)).fetchone()
            if failure:
                entry["error"] = failure["error"]
            output.append(entry)
        except Exception as exc:
            output.append({"repo": repo, "issue": issue, "error": str(exc)})
    return output
