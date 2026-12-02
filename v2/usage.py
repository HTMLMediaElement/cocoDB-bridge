"""Best-effort comment receipt metrics, not an accounting or admission policy."""
from datetime import datetime, timezone
import math
import sqlite3

from .hapi_client import HubError

USAGE_MARKER = "<!-- cocodb:v2 usage -->"
BOUNDARY = "\n\n" + USAGE_MARKER + "\n"


def source_body(body, op):
    """Recover the original marked reservation, including pre-footer posts."""
    marker = f"\n\n<!-- cocodb:v2 op={op} -->"
    if body.endswith(marker):
        original, sep, _ = body[:-len(marker)].partition(BOUNDARY)
        if sep:
            return original + marker
    return body


def with_footer(body, op, footer):
    marker = f"\n\n<!-- cocodb:v2 op={op} -->"
    if not body.endswith(marker) or BOUNDARY in body:
        raise ValueError("expected an unformatted marked outbound body")
    return body[:-len(marker)] + BOUNDARY + "---\n\n" + footer + marker


def _count(value):
    return f"{value:,}" if type(value) is int and value >= 0 else "N/A"


def _observed(value):
    try:
        if type(value) is int and value > 0:
            return datetime.fromtimestamp(value / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    except (OSError, OverflowError, ValueError):
        pass
    return "N/A"


def _task_usage(store, task_id, now):
    task = store.task(task_id)
    root_id = task["parent_id"] or task_id
    ids = [root_id, *(t["id"] for t in store.tasks() if t["parent_id"] == root_id)]
    runs = [r for key in ids for r in store.runs(key)]
    owners, children, turns = set(), set(), {}
    for run in runs:
        sid = run["session_id"]
        if not sid:
            continue
        (owners if run["task_id"] == root_id else children).add(sid)
        # D2's native evidence, not dispatch count or wall time since admission.
        turn = (run["evidence"] or {}).get("turn") or {}
        if not isinstance(turn, dict):
            continue
        start, end = turn.get("start"), turn.get("end")
        if type(start) is int and start >= 0 and (end is None or type(end) is int):
            end = min(now, end) if end is not None else now
            if end >= start:
                key = (sid, start)
                turns[key] = max(turns.get(key, 0), end - start)
    duration = "N/A"
    if turns:
        seconds = sum(turns.values()) // 1000
        hours, rest = divmod(seconds, 3600)
        minutes, seconds = divmod(rest, 60)
        duration = f"{hours}h {minutes}m {seconds}s"
    origin = store.origin(root_id) or store.origin(task_id) or {}
    own = store.origin(task_id) if task_id != root_id else origin
    spawn = (own or {}).get("spawn") or {}
    agent = spawn.get("agent") if isinstance(spawn.get("agent"), str) else None
    effort = spawn.get("effort") if isinstance(spawn.get("effort"), str) else None
    role = "Owner" if task["parent_id"] is None else (task["kind"] or "子任务")
    executor = "/".join(part for part in (agent, effort) if part) or "N/A"
    # Only this root's registered children, in the order they were admitted.
    numbers = sorted(t["number"] for t in store.tasks() if t["parent_id"] == root_id)
    scope = f"子 Issue {' '.join(f'#{n}' for n in numbers[:3])}"
    scope += f" 等 {len(numbers)} 个" if len(numbers) > 3 else ""
    return (f"Owner/子任务会话 {len(owners)}/{len(children)}（累计） · "
            f"登记派发 {sum(bool(r['dispatch_local_id']) for r in runs)} · "
            f"执行 {role} {executor}" + (f" · {scope}" if numbers else "") +
            f" · 已记录回合时长 {duration}（含等待） · 任务 tokens N/A", origin.get("machine_id"))


def _quota(response, machine):
    # Only numeric windows from the known Owner machine; never account names,
    # error text, group labels, inferred budgets or cross-machine totals.
    rows = response.get("machines", []) if isinstance(response, dict) else []
    entry = next((row for row in rows if isinstance(row, dict) and row.get("machineId") == machine
                  and row.get("supported") is True), {}) if isinstance(rows, list) and machine else {}
    accounts = entry.get("accounts")
    accounts = accounts if isinstance(accounts, list) else []
    fields = []
    for agent, label in (("claude", "Claude"), ("codex", "Codex"), ("agy", "agy")):
        windows = {"5h": [], "7d": []}
        for account in accounts:
            if not isinstance(account, dict) or account.get("agent") != agent or account.get("status") != "ok":
                continue
            buckets = account.get("buckets")
            for bucket in buckets if isinstance(buckets, list) else []:
                if not isinstance(bucket, dict):
                    continue
                window = "7d" if bucket.get("window") in ("weekly", "7d") else bucket.get("window")
                value = bucket.get("usedPercent")
                if (isinstance(window, str) and window in windows and type(value) in (int, float)
                        and 0 <= value <= 100 and math.isfinite(value)):
                    windows[window].append(value)
        def display(values):
            return f"{max(values):g}%" + (" (max)" if len(values) > 1 else "") if values else "N/A"
        fields.append(f"{label} 5h {display(windows['5h'])} / 7d {display(windows['7d'])}")
    return " · ".join(fields) + " · dsh N/A", _observed(entry.get("fetchedAt"))


def footer(store, task_id, read=None, *, now):
    """All observational failures degrade independently; no quota gating."""
    try:
        task, machine = _task_usage(store, task_id, now)
    except (KeyError, TypeError, ValueError, OSError, AttributeError, sqlite3.Error):
        task, machine = "N/A", None

    def get(path):
        try:
            return read(path) if read else None
        except (HubError, OSError, ValueError, TypeError, KeyError):
            return None

    summary = get("/api/usage/summary?range=7d")
    totals = summary.get("totals") if isinstance(summary, dict) else None
    totals = totals if isinstance(totals, dict) else {}
    summary_at = _observed(summary.get("updatedAt")) if isinstance(summary, dict) else "N/A"
    try:
        quotas, quota_at = _quota(get("/api/usage/quotas"), machine)
    except (TypeError, ValueError, KeyError, OverflowError):
        quotas, quota_at = _quota(None, None)
    return (f"**任务用量**：{task}\n\n"
            f"**当前用量**：HAPI 7日 tokens {_count(totals.get('totalTokens'))} · "
            f"请求 {_count(totals.get('requests'))}（观察 {summary_at}）；"
            f"本机额度 {quotas}（观察 {quota_at}）")
