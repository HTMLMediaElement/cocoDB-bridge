"""Deterministic GitHub issue control-command polling."""
import json
from functools import partial
import os
from pathlib import Path
import re
import tempfile
import time
from datetime import datetime, timezone
from bridge import handoff, hapi, issue_tree, journal, message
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

def project_state(path, repo, issue, comments, runner=None, rows=None, cache=None):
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
        issue_data = (cache.issue_state(repo, issue) if cache
                      else issue_tree.api(f"repos/{repo}/issues/{issue}", runner=runner))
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
        waiting_on=waiting, runner=runner, cache=cache)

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

def poll_commands(path, repo, issue, task=None, work_item=None, hold_file=None,
                  channel=None, operation_id=None, runner=None, cache=None):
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
                applied_items = []
                for item in items:
                    target, ident = item["task_ref"], item["work_item_id"]
                    with journal.connect(path, write=True) as conn:
                        row = conn.execute("SELECT control_seq FROM holds WHERE task_ref=? AND work_item_id=?",
                                           (target, ident)).fetchone()
                        seq = (row[0] if row else 0) + 1
                    if journal.set_hold(path, target, ident, held, seq, source):
                        applied_items.append(ident)
                        if hold_file:
                            update_sa_hold(hold_file, f"{repo}#{item['issue_number'] or issue}", held)
                        if not held and channel:
                            client = hapi.Client() if channel == "hapi" else None
                            event["handoff"] = handoff.deliver(path, target, ident, channel,
                                operation_id, repo, item["issue_number"] or issue, client)
                applied = bool(applied_items)
                event.update(status="applied" if applied else "duplicate", action=command["action"])
                if applied:
                    event["control_seq"] = seq
                    event["work_items"] = applied_items
                    event["sa_thread"] = thread
                    event["project"] = project_state(path, repo, issue, comments, runner,
                                                     items, cache)
                    for item in items:
                        child = item["issue_number"]
                        if child and child != issue:
                            replies = issue_tree.pages(issue_tree.api(
                                f"repos/{repo}/issues/{child}/comments", paginate=True, runner=runner))
                            project_state(path, repo, child, replies, runner, cache=cache)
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
    project_state(path, repo, issue, comments, runner, items, cache)
    with journal.connect(path, write=True) as conn:
        pending = [(row["repo"], row["issue"]) for row in conn.execute(
            "SELECT repo,issue FROM project_pending WHERE repo!=? OR issue!=?", (repo, issue))]
    for other_repo, other_issue in pending:
        try:
            other_comments = issue_tree.pages(issue_tree.api(
                f"repos/{other_repo}/issues/{other_issue}/comments", paginate=True, runner=runner))
            project_state(path, other_repo, other_issue, other_comments, runner, cache=cache)
        except Exception:
            continue
    return results

def branch_name(row):
    """执行会话的默认分支名：仓库名-工作项。"""
    return row["task_ref"].rsplit("/", 1)[-1].replace("#", "-") + "-" + re.sub(
        r"[^a-z0-9]+", "-", row["work_item_id"]).strip("-")


def auto_result(path, task_ref, work_item_id, branches, sessions, runner=None):
    """结果未登记时按分支 PR 或会话结束补登，避免操作一直停在投递中。"""
    with journal.connect(path) as conn:
        ops = [dict(row) for row in conn.execute(
            "SELECT * FROM operations WHERE task_ref=? AND work_item_id=? AND state IN "
            "('delivering','delivery_unknown','running') ORDER BY attempt_no DESC",
            (task_ref, work_item_id))]
    repo = task_ref.rsplit("#", 1)[0]
    prefix = repo.split("/")[0]  # PR head 过滤要求 owner:branch
    registered = {}
    for op in ops:
        evidence = None
        for name in branches:
            found = issue_tree.api(f"repos/{repo}/pulls?head={prefix}:{name}&state=all",
                                   runner=runner)
            match = [pr for pr in found if isinstance(found, list)] if isinstance(found, list) else []
            if match:
                evidence = f"分支 {name} 已有 PR #{match[0]['number']}"
                break
        outcome = "result_received"
        if evidence is None:
            session = sessions.get(op["hapi_session_id"])
            # 限流或排队中的会话会暂时空闲，释放名额会导致恢复后出现第二个写者。
            busy = session and (session.get("thinking") or session.get("usageLimited")
                                or session.get("queued"))
            if op["hapi_session_id"] in sessions and not busy:
                # 会话结束只证明没有更多写入，不等于成果通过：按“缺结果”登记。
                evidence, outcome = "执行会话已结束但未登记结果", "finished_no_report"
        if evidence is None:
            continue
        registered[op["operation_id"]] = "已自动登记结果：" + evidence
        journal.finish_operation(path, op["operation_id"], outcome=outcome,
                                 summary="全局扫描自动登记：" + evidence,
                                 evidence_refs=[evidence])
    return registered


def audit_unsigned(path, repo, issue, comments):
    """统计本 bot 在该 Issue 下未签名的发言，标出后返回，不修改评论。"""
    login = os.environ.get("COCODB_BOT", "cocoDB-bot")
    unsigned = []
    for item in comments:
        author = item.get("user") or {}
        if author.get("login") != login or author.get("type") != "Bot":
            continue
        if not message.verify(item.get("body") or "")["valid"]:
            unsigned.append({"comment_id": int(item["id"]), "url": item.get("html_url")})
    if unsigned:
        with journal.connect(path, write=True) as conn:
            conn.execute("INSERT OR REPLACE INTO unsigned_comments VALUES (?,?,?,?)",
                         (repo, issue, json.dumps(unsigned), time.time()))
    return unsigned


USAGE_LIMIT = re.compile(r"(?:usage limit|rate limit|resets? at|恢复时间)[^\n]{0,120}?"
                         r"(\d{4}-\d{2}-\d{2}[T ][0-9]{2}:[0-9]{2}(?::[0-9]{2})?(?:Z|[+-][0-9:]{5})?)",
                         re.IGNORECASE)


def next_reset(text):
    """从会话消息里解析 usage limit 的恢复时间；解析不到返回 None。"""
    match = USAGE_LIMIT.search(text or "")
    if not match:
        return None
    try:
        when = datetime.fromisoformat(match[1].replace("Z", "+00:00").replace(" ", "T"))
    except ValueError:
        return None
    return when if when.tzinfo else when.replace(tzinfo=timezone.utc)


def wake_usage_limited(path, cache, client, now=None):
    """恢复时间已过的会话发一次“继续”；同一会话只唤醒一次。"""
    now = now or datetime.now(timezone.utc)
    woken = []
    for session_id, session in cache.sessions().items():
        if session.get("thinking") or not session.get("active"):
            continue
        with journal.connect(path) as conn:
            done = conn.execute("SELECT 1 FROM usage_wakes WHERE session_id=?",
                                (session_id,)).fetchone()
        if done:
            continue
        try:
            body = client.get(hapi.session_path(session_id) + "/messages")
        except Exception:
            continue
        resume = None
        for item in (body.get("messages", []) if isinstance(body, dict) else []):
            inner = (item.get("content") or {}).get("content")
            resume = next_reset(inner.get("text") if isinstance(inner, dict) else None) or resume
        if resume is None or resume > now:
            continue
        try:
            client.post(hapi.session_path(session_id) + "/messages",
                        {"text": "继续", "localId": "cocodb-wake-" + session_id})
        except Exception:
            continue
        with journal.connect(path, write=True) as conn:
            conn.execute("INSERT OR REPLACE INTO usage_wakes VALUES (?,?)",
                         (session_id, time.time()))
        woken.append(session_id)
    return woken


def scan_mark(path, completed, cursor, calls):
    """记录扫描进度；后两段用超过队列长度的游标表示已进入登记/唤醒阶段。"""
    with journal.connect(path, write=True) as conn:
        conn.execute("INSERT OR REPLACE INTO scan_state VALUES (1,?,?,?,?)",
                     (int(completed), cursor, calls, time.time()))


def sweep(path, runner=None, budget=None):
    """一次扫描复用 Project 条目与字段；仅为可能变化的工作项付出额外调用。

    超过预算时返回 checkpoint，下一轮从游标继续，不丢失进度。
    """
    budget = float(budget or os.environ.get("COCODB_SWEEP_BUDGET", "240"))
    started, cache = time.monotonic(), issue_tree.ProjectCache(path, runner)
    with journal.connect(path, write=True) as conn:
        rows = conn.execute("SELECT task_ref,work_item_id,issue_number FROM work_items "
                            "WHERE issue_number IS NOT NULL").fetchall()
        pending = conn.execute("SELECT repo,issue FROM project_pending").fetchall()
        cursors = {(row["repo"], row["issue"]): row["comment_id"] for row in
                   conn.execute("SELECT repo,issue,comment_id FROM command_cursors")}
        live = {(row["task_ref"], row["work_item_id"]) for row in conn.execute(
            "SELECT task_ref,work_item_id FROM operations WHERE state IN "
            "('intent','spawning','spawn_unknown','delivering','delivery_unknown','running')")}
        mark = conn.execute("SELECT completed,cursor FROM scan_state WHERE id=1").fetchone()
    # 每个 Issue 只访问一次：父 Issue 与子 Issue 共同去重，已处理完的跳过。
    refs = {(row["task_ref"].rsplit("#", 1)[0], int(row["task_ref"].rsplit("#", 1)[1])):
            (row["task_ref"], "parent") for row in rows}
    refs.update({(row["task_ref"].rsplit("#", 1)[0], row["issue_number"]):
                 (row["task_ref"], row["work_item_id"]) for row in rows})
    refs.update({(row["repo"], row["issue"]): (None, None) for row in pending})
    output, touched = [], set()

    def cursor_done(repo, issue):
        """只有确认没有新评论、也没有活跃操作时才跳过整轮拉取。"""
        if not cursors.get((repo, issue)) or any(
                slot[0].rsplit("#", 1)[0] == repo for slot in live):
            return False
        found = cache.comments(repo, issue)
        latest = max((int(item["id"]) for item in found), default=0) if found else float("inf")
        return latest <= cursors[(repo, issue)]

    def visit(repo, issue):
        key = (repo, issue)
        if key in touched:
            return {"status": "deduplicated"}
        touched.add(key)
        if cache.issue_state(repo, issue).get("state") == "closed":
            with journal.connect(path, write=True) as conn:
                conn.execute("DELETE FROM project_pending WHERE repo=? AND issue=?", (repo, issue))
            return {"status": "closed"}
        if refs[key][1] != "parent" and cursor_done(repo, issue):
            return {"status": "unchanged"}
        events = poll_commands(path, repo, issue, runner=runner, cache=cache)
        unsigned = audit_unsigned(path, repo, issue, cache.comments(repo, issue))
        return {"events": events, **({"unsigned": len(unsigned)} if unsigned else {})}

    queue = sorted(refs)
    calls = 0

    def out_of_time(cursor):
        """超时就把游标写回并停止本批；下一轮从该游标继续。"""
        if time.monotonic() - started <= budget:
            return False
        scan_mark(path, False, cursor, calls)
        return True

    if not (mark and not mark["completed"] and mark["cursor"] >= len(queue)):
        start = int(mark["cursor"] or 0) if mark and not mark["completed"] else 0
        for index, (repo, issue) in enumerate(queue[start:], start):
            if out_of_time(index):
                return output
            calls += 1
            try:
                output.append({"repo": repo, "issue": issue, **visit(repo, issue)})
            except Exception as exc:
                output.append({"repo": repo, "issue": issue, "error": str(exc)})
    # 后两段同样受预算限制：超时把游标停在 len(queue) 之外，下一轮从登记阶段续跑。
    if out_of_time(len(queue)):
        return output
    for index, row in enumerate(rows):
        slot = (row["task_ref"], row["work_item_id"])
        if out_of_time(len(queue) + 1 + index):
            return output
        try:
            registered = auto_result(path, slot[0], slot[1], [branch_name(row)],
                                     cache.sessions(), runner=runner)
            if registered:
                output.append({"task_ref": slot[0], "work_item_id": slot[1],
                               "registered": registered})
        except Exception as exc:
            output.append({"task_ref": slot[0], "work_item_id": slot[1], "error": str(exc)})
    if out_of_time(len(queue) + len(rows)):
        return output
    try:
        if woken := wake_usage_limited(path, cache, hapi.Client()):
            output.append({"woken": woken})
    except (ValueError, hapi.HapiError):
        pass  # 未配置 HAPI 时唤醒不适用，不影响扫描结果
    scan_mark(path, True, 0, calls)
    return output
