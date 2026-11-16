"""Best-effort automatic read-only HAPI registration for SuperAgent roles.

Every hook calls hapi.register_reference (linked_history only: no spawn, no
message, no keepalive). Failures never propagate: callers get a status dict and
a warning on stderr, so Router/Owner/Worker bridge commands keep working.
COCODB_SA_AUTOREGISTER=0 turns the hooks off.
"""

import os
import re
import sys

from bridge import hapi, journal

LABELS = {"router": "Router", "owner": "Owner", "worker": "Worker"}
LIMIT = 255  # HAPI name/summary limit in UTF-16 units

def enabled():
    return os.environ.get("COCODB_SA_AUTOREGISTER", "1") != "0"

def units(text):
    return len(text.encode("utf-16-le")) // 2

def fit(prefix, text, suffix=""):
    """Shorten only the free-text overview so prefix/suffix (links) stay intact."""
    while text and units(prefix + text + suffix) > LIMIT:
        text = text[:-2] + "…" if len(text) > 1 else ""
    return prefix + text + suffix

def split_repo(repo):
    match = re.fullmatch(r"([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)", repo or "")
    if not match:
        raise ValueError("invalid repo")
    return match[2]

def tag(repo, issue, role):
    return f"cocodb-sa:{repo}#{int(issue)}:{role}"

def entry_name(repo, issue, role, overview):
    return fit(f"[{split_repo(repo)}#{int(issue)}] {LABELS[role]}：", overview.strip())

def issue_url(repo, issue):
    return f"https://github.com/{repo}/issues/{int(issue)}"

def issue_of(task_ref, work_item_id):
    """(repo, issue) for an issue-backed work item, else None."""
    task = re.fullmatch(r"([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)#[1-9][0-9]*", task_ref or "")
    item = re.fullmatch(r"issue:([1-9][0-9]*)", work_item_id or "")
    return (task[1], int(item[1])) if task and item else None

def registered(path, client, repo, issue, role):
    with journal.connect(path, write=True) as conn:
        return conn.execute("SELECT 1 FROM sa_sessions WHERE hapi_base=? AND tag=?",
                            (client.base, tag(repo, issue, role))).fetchone() is not None

def failed(role, exc, safe=str):
    warning = safe(f"{type(exc).__name__}: {exc}")
    print(f"cocodb-bridge: warning: HAPI 只读登记失败（{role}），主流程继续：{warning}",
          file=sys.stderr)
    return {"status": "failed", "warning": warning}

def register(path, role, repo, issue, overview, details, links, client=None,
             only_if_absent=False):
    """Never raises. details is a short Chinese line; links are kept whole."""
    if not enabled():
        return {"status": "disabled"}
    safe = str
    try:
        client = client or hapi.Client()
        safe = client.safe
        if only_if_absent and registered(path, client, repo, issue, role):
            return {"status": "exists"}
        suffix = "".join("\n" + link for link in links)
        summary = fit("", details.strip(), suffix)
        result = hapi.register_reference(path, tag(repo, issue, role), role,
                                         entry_name(repo, issue, role, overview),
                                         summary, None, client)
        return {"status": "registered", **result}
    except Exception as exc:
        return failed(role, exc, safe)

def router_accepted(path, repo, issue, client=None, only_if_absent=True):
    """Router intake as observed by the bridge: the ticket has entered bridge work."""
    return register(path, "router", repo, issue, "已接单，交由 Owner 切分与协调",
                    "Router 已接受该需求并建立票据；本条目为只读引用，不可对话。",
                    [issue_url(repo, issue)], client, only_if_absent)

def owner_work_item(path, repo, parent, child, title, total, client=None):
    return register(path, "owner", repo, parent, f"切分与协调（已开 {total} 个子 Issue）",
                    f"Owner 最新开出子 Issue #{child}：{title}",
                    [issue_url(repo, parent), issue_url(repo, child)], client)

STATES = {"running": "执行中", "delivering": "投递中", "completed": "已完成",
          "blocked": "受阻", "failed": "失败", "cancelled": "已取消"}

def worker_operation(path, operation, client=None):
    """Worker execution created (dispatch) or finished (result/cancel)."""
    target = issue_of(operation.get("task_ref"), operation.get("work_item_id"))
    if target is None:
        return {"status": "skipped"}
    if not enabled():
        return {"status": "disabled"}
    try:
        latest = journal.latest_operation(path, hapi.slot_id(operation["task_ref"],
                                                           operation["work_item_id"]))
    except Exception as exc:
        return failed("worker", exc, client.safe if client else str)
    if latest is None or latest["operation_id"] != operation.get("operation_id"):
        return {"status": "skipped"}
    # Results are replayable, but the role tag is shared across retry attempts.
    # Only the latest attempt may update it, using current journal state and links.
    operation = latest
    repo, issue = target
    state = STATES.get(operation.get("state"), operation.get("state") or "未知")
    if operation.get("outcome"):
        state = f"{state}（{operation['outcome']}）"
    links = [issue_url(repo, issue)]
    if operation.get("hapi_url"):
        links.append(operation["hapi_url"])
    return register(path, "worker", repo, issue, f"HAPI 执行会话{state}",
                    f"Worker 执行会话{state}；操作 {operation.get('operation_id', '-')}",
                    links, client)
