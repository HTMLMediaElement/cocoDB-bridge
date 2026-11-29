"""Deterministic GitHub issue control-command polling."""
import fcntl
import json
from functools import partial
import os
from pathlib import Path
import tempfile
from datetime import datetime, timezone
from bridge import handoff, issue_tree, journal, message, owner, task_lifecycle
def targets(path, repo, issue, task=None, work_item=None):
    with journal.connect(path, write=True) as conn:
        rows = [dict(row) for row in conn.execute(
            "SELECT task_ref,work_item_id,issue_number FROM work_items "
            "WHERE task_ref LIKE ? AND issue_number=?", (f"{repo}#%", issue))]
        task = task or issue_tree.task_ref(repo, issue)
        if not rows:
            rows = [dict(row) for row in conn.execute(
                "SELECT task_ref,work_item_id,issue_number FROM work_items WHERE task_ref=? "
                "AND work_item_id IS NOT NULL", (task,))]
        if not rows and task and work_item:
            rows = [{"task_ref": task, "work_item_id": work_item, "issue_number": issue}]
        # Parent Issue controls must include the logical Owner slot even when
        # the task has no child work item yet.
        if conn.execute("SELECT 1 FROM owner_slots WHERE task_ref=?", (f"{repo}#{issue}",)).fetchone():
            rows.append({"task_ref": f"{repo}#{issue}", "work_item_id": "owner",
                         "issue_number": issue})
    return rows

def project_state(path, repo, issue, comments, runner=None, rows=None):
    rows = targets(path, repo, issue) if rows is None else rows
    with journal.connect(path, write=True) as conn:
        held = any((conn.execute("SELECT held FROM holds WHERE task_ref=? AND work_item_id=?",
                (row["task_ref"], row["work_item_id"])).fetchone() or [0])[0] for row in rows)
        live = any(conn.execute("SELECT 1 FROM operations WHERE task_ref=? AND work_item_id=? "
                "AND state IN ('intent','spawning','spawn_unknown','delivering','delivery_unknown','running')",
                (row["task_ref"], row["work_item_id"])).fetchone() for row in rows
                   if row["work_item_id"] not in ("owner", "secondary_owner"))
        result = any(conn.execute("SELECT 1 FROM operations WHERE task_ref=? AND work_item_id=? "
                "AND state IN ('completed','failed','cancelled','spawn_failed','delivery_failed')",
                (row["task_ref"], row["work_item_id"])).fetchone() for row in rows)
        # A confirmed Owner brief is also a durable result for native SA work,
        # including parent issues without any dispatched work items.
        result = result or conn.execute("SELECT 1 FROM messages_out WHERE repo=? AND issue=? "
                "AND role='owner' AND kind='brief' AND comment_id IS NOT NULL",
                (repo, issue)).fetchone() is not None
        managed = any(conn.execute("SELECT 1 FROM owner_slots WHERE task_ref=?",
                                  (row["task_ref"],)).fetchone() for row in rows)
        # A newer explicit attempt supersedes the failed handoff's human wait.
        context_needs_human = any(conn.execute("""SELECT 1 FROM context_handoffs h
            JOIN operations o ON o.operation_id=COALESCE(h.successor_operation_id,h.operation_id)
            WHERE h.task_ref=? AND h.work_item_id=? AND h.status='needs-human'
            AND NOT EXISTS (SELECT 1 FROM operations n WHERE n.slot_id=o.slot_id AND n.attempt_no>o.attempt_no)""",
            (row['task_ref'], row['work_item_id'])).fetchone() for row in rows)
        human_wait = False
        if managed:
            latest_result = max((conn.execute("SELECT COALESCE(MAX(updated_at),0) FROM operations "
                "WHERE task_ref=? AND work_item_id=? AND state IN "
                "('completed','failed','cancelled','spawn_failed','delivery_failed')",
                (row["task_ref"], row["work_item_id"])).fetchone()[0] for row in rows
                if row["work_item_id"] not in ("owner", "secondary_owner")), default=0)
            brief = conn.execute("SELECT MAX(created_at) FROM messages_out WHERE repo=? AND issue=? "
                "AND role='owner' AND kind='brief' AND comment_id IS NOT NULL", (repo, issue)).fetchone()[0]
            human_wait = brief is not None and brief >= latest_result
            for row in rows:
                report = conn.execute("SELECT e.payload_json,e.created_at FROM owner_events e JOIN owner_slots s "
                    "ON s.task_ref=e.task_ref AND s.owner_epoch=e.owner_epoch WHERE e.task_ref=? "
                    "AND e.kind='report' ORDER BY e.seq DESC LIMIT 1", (row["task_ref"],)).fetchone()
                if report and report["created_at"] >= latest_result:
                    payload = json.loads(report["payload_json"])
                    human_wait |= payload.get("state") == "waiting" and bool(payload.get("question"))
        stale = conn.execute("SELECT human_comment_id FROM stale_issues WHERE repo=? AND issue=?",
                             (repo, issue)).fetchone()
    human = [item for item in comments if (item.get("user") or {}).get("login") ==
             os.environ.get("COCODB_HUMAN", "oodavy41")]
    latest_id = max((int(item["id"]) for item in human), default=0)
    waiting = ("人类" if held or context_needs_human or not live and (human_wait if managed else result)
               else "Worker" if live else "Owner")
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
    task_lifecycle.observe(path, issue_tree.task_ref(repo, issue), issue_data.get('state'))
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
        elif author.get("type") == "Bot" or message.verify(body)["valid"]:
            event["status"] = "ignored"
        else:
            command = message.parse_command(body, author.get("login"))
            if command is None:
                parents = set(item["task_ref"] for item in items)
                parents.add(thread)
                with journal.connect(path, write=True) as conn:
                    known = [ref for ref in parents if conn.execute(
                        "SELECT 1 FROM owner_slots WHERE task_ref=?", (ref,)).fetchone()]
                if len(known) == 1 and body.strip():
                    routed = owner.ingest(path, known[0], "github", str(comment_id), body)
                    event.update(status=routed["status"], owner_input=routed.get("receipt"))
                else:
                    event["status"] = "ignored"
            elif command['action'] == 'cancel-run':
                op_id = command['target']
                event['action'] = 'cancel-run'
                try:
                    row = journal.operation(path, op_id)
                    if row['task_ref'] not in {item['task_ref'] for item in items}:
                        raise ValueError('operation_task_mismatch')
                    result = journal.operator_terminate_delivering(path, op_id, target_state='cancelled',
                        reason=f"cancel-run by {author['login']}", idempotency_key=f'gh-comment:{comment_id}:{op_id}',
                        expected_task_ref=row['task_ref'])
                except ValueError as exc:
                    event.update(status='rejected', reason=str(exc))
                else:
                    event.update(owner.flush_operator_termination(path, result))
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
                        if not held and ident == "owner":
                            try:
                                owner_receipt = owner.resume(path, target)
                                event["owner_resume"] = owner_receipt
                                handoff_pending |= owner_receipt["status"] == "unknown"
                            except Exception:
                                event["owner_resume"] = {"status": "unknown"}
                                handoff_pending = True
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

def sweep(path, runner=None):
    from bridge import sweep as recovery
    recovery_output = []
    operations, plans = [], {}
    try:
        operations = recovery.selected_operations(path)
    except Exception as exc:
        recovery_output.append({'rule': 'completion', 'stage': 'selected_operations', 'error': str(exc)})
    try:
        plans = recovery.candidates(path, runner, recovery_output)
    except Exception as exc:
        recovery_output.append({'rule': 'review', 'stage': 'candidates', 'error': str(exc)})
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
    try:
        refs.update((ref.rsplit('#', 1)[0], int(ref.rsplit('#', 1)[1]))
                    for ref in recovery.task_refs(path, operations, plans))
    except Exception as exc:
        recovery_output.append({'rule': 'review', 'stage': 'task_refs', 'error': str(exc)})
    output = []
    closed = set()
    for repo, issue in sorted(refs):
        try:
            state = issue_tree.api(f"repos/{repo}/issues/{issue}", runner=runner)
            task_lifecycle.observe(path, issue_tree.task_ref(repo, issue),
                                   state.get('state') if isinstance(state, dict) else None)
            if isinstance(state, dict) and state.get("state") == "closed":
                closed.add(f'{repo}#{issue}')
                with journal.connect(path, write=True) as conn:
                    conn.execute("DELETE FROM project_pending WHERE repo=? AND issue=?", (repo, issue))
                output.append({"repo": repo, "issue": issue, "status": "closed"})
                continue
            entry = {"repo": repo, "issue": issue,
                     "events": poll_commands(path, repo, issue, runner=runner)}
            with journal.connect(path, write=True) as conn:
                failure = conn.execute("SELECT error FROM project_pending WHERE repo=? AND issue=?",
                                       (repo, issue)).fetchone()
            if failure:
                entry["error"] = failure["error"]
            output.append(entry)
        except Exception as exc:
            closed.add(f'{repo}#{issue}')
            task_lifecycle.observe(path, issue_tree.task_ref(repo, issue), None)
            output.append({"repo": repo, "issue": issue, "error": str(exc)})
    output.extend(recovery_output)
    output.extend(recovery.run(path, runner=runner, closed=closed, operations=operations, plans=plans))
    return output
