"""Independent quota pools and optional guard observations for signed receipts."""
import json
import os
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
    snapshot = neon = None
    try:
        from bridge import quota
        try:
            snapshot = quota.evaluate_quota(path, update_modes=False)
        except (OSError, ValueError, TypeError, KeyError, journal.sqlite3.Error):
            snapshot = None
        try:
            neon = quota.evaluate_agy_quota(path, update_modes=False)
        except (OSError, ValueError, TypeError, KeyError, journal.sqlite3.Error):
            neon = None
        has_claude = bool(snapshot and (snapshot["weighted_tokens"] or snapshot["utilization_pct"]
                                        or snapshot["active_opus_owners"] or snapshot["quota_queued"]))
        has_neon = bool(neon and (neon["weighted_tokens"] or neon["utilization_pct"]
                                  or neon["active_neon_owners"] or neon["quota_queued"]))
        # Empty journals keep the pre-quota optional suffix behavior.
        if not (has_claude or has_neon):
            return guard
        parts = []
        if snapshot is not None:
            try:
                scope = {"all_claude_sessions": "全Claude会话含普通HAPI会话",
                         "five_hour_signal_fallback": "five_hour限流信号兜底",
                         "mixed_signal_and_tokens": "全Claude tokens与five_hour信号合并"}[snapshot["estimation_mode"]]
                mode = (" · dispatch_only=" + str(len(snapshot["dispatch_only"])) if snapshot["dispatch_only"] else "")
                mode += (" · quota_queued=" + str(snapshot["quota_queued"]) if snapshot["quota_queued"] else "")
                if snapshot["missing_sessions"]:
                    scope += "；缺失会话=" + str(snapshot["missing_sessions"])
                parts.append(
                    f"Claude 5h全局: {snapshot['utilization_pct']:g}% · 主循环保留 {snapshot['main_reserve_pct']:g}% "
                    f"· Opus {snapshot['active_opus_owners']}/{snapshot['max_concurrent_opus_owners']}{mode}"
                    f" · {snapshot['estimation_mode']}（{scope}）"
                )
            except (TypeError, KeyError, ValueError):
                pass
        if neon is not None:
            try:
                parts.append(
                    f"agy(Neon) 5h全局: {neon['utilization_pct']:g}%"
                    f" · {neon['weighted_tokens']:g} weighted tokens · looper保留 {neon['looper_reserve_pct']:g}%"
                    f" · Neon Owners {neon['active_neon_owners']}/{neon['max_concurrent_neon_owners']}"
                    f" · dispatch_only={len(neon['dispatch_only'])} · quota_queued={neon['quota_queued']}"
                    f" · {neon['estimation_mode']} · 缺失会话={neon['missing_sessions']}"
                )
            except (TypeError, KeyError, ValueError):
                pass
        if not parts:
            return guard
        dual = " | ".join(parts)
        return (guard + " " if guard else "") + dual
    except (OSError, ValueError, TypeError, KeyError, journal.sqlite3.Error):
        return guard
