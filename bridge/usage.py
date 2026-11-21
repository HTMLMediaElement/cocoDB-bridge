"""Independent quota pools and optional guard observations for signed receipts."""
import json
import os
import time
from pathlib import Path
from datetime import datetime, timezone

from bridge import journal


def _guard_line(path, task_ref):
    source = os.environ.get("COCODB_USAGE_STATUS_FILE")
    if not source:
        return None
    try:
        file = Path(source)
        status = json.loads(file.read_text(encoding="utf-8"))
        observed = status.get("observed_at") or datetime.fromtimestamp(
            file.stat().st_mtime, timezone.utc).isoformat()
        seven = status.get("seven_day_percent")
        if seven is not None and (not isinstance(seven, (float, int)) or seven < 0 or seven > 100):
            return None
        with journal.connect(path) as conn:
            owner_count = conn.execute("""SELECT COUNT(*) FROM owner_slots WHERE task_ref=?
                AND current_hapi_session_id IS NOT NULL AND status IN ('ready','held','provisioning')""",
                (task_ref,)).fetchone()[0]
            worker_count = conn.execute("""SELECT COUNT(*) FROM operations WHERE task_ref=?
                AND kind='worker' AND state IN ('spawning','spawn_unknown','delivering','delivery_unknown','running')""",
                (task_ref,)).fetchone()[0]
        return (f"用量状态（P8 guard 文件；观察 {observed}）：7 日用量 "
                f"{str(seven) + '%' if seven is not None else '未知'}；守卫 "
                f"{'暂停' if status.get('pause') else '正常'}；本 Issue Owner/Worker 会话 "
                f"{owner_count}/{worker_count}。")
    except (OSError, ValueError, TypeError, KeyError, journal.sqlite3.Error):
        return None


def line(path, task_ref):
    """Build the usage suffix before the existing receipt signing step."""
    guard = _guard_line(path, task_ref)
    try:
        from bridge import quota
        snapshot = quota.evaluate_quota(path, update_modes=False)
        cutoff = time.time() - snapshot["window_seconds"]
        with journal.connect(path) as conn:
            neon_tokens = conn.execute("SELECT COALESCE(SUM(total_tokens),0) FROM agy_usage_ledger WHERE observed_at>?", (cutoff,)).fetchone()[0]
            neon_owners = conn.execute("""SELECT COUNT(*) FROM owner_instances i
                WHERE i.runtime='agy' AND EXISTS (
                SELECT 1 FROM owner_slots s WHERE s.current_hapi_session_id=i.hapi_session_id
                AND s.status IN ('ready','held','provisioning','unknown') UNION ALL
                SELECT 1 FROM secondary_owner_slots s WHERE s.current_hapi_session_id=i.hapi_session_id
                AND s.status IN ('ready','held','provisioning','unknown'))""").fetchone()[0]
        # Empty journals keep the pre-quota optional suffix behavior.
        if not (snapshot["weighted_tokens"] or snapshot["utilization_pct"] or snapshot["active_opus_owners"] or
                snapshot["quota_queued"] or neon_tokens or neon_owners):
            return guard
        scope = {"all_claude_sessions": "全Claude会话含普通HAPI会话",
                 "five_hour_signal_fallback": "five_hour限流信号兜底",
                 "mixed_signal_and_tokens": "全Claude tokens与five_hour信号合并"}[snapshot["estimation_mode"]]
        mode = (" · dispatch_only=" + str(len(snapshot["dispatch_only"])) if snapshot["dispatch_only"] else "")
        mode += (" · quota_queued=" + str(snapshot["quota_queued"]) if snapshot["quota_queued"] else "")
        if snapshot["missing_sessions"]:
            scope += "；缺失会话=" + str(snapshot["missing_sessions"])
        dual = (f"Claude 5h: {snapshot['utilization_pct']:g}% · Opus {snapshot['active_opus_owners']}/{snapshot['max_concurrent_opus_owners']}{mode}"
                f" · {snapshot['estimation_mode']}（{scope}） | agy(Neon) 5h全局: {neon_tokens} tokens · Owners {neon_owners}")
        return (guard + " " if guard else "") + dual
    except (OSError, ValueError, TypeError, KeyError, journal.sqlite3.Error):
        return guard
