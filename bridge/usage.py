"""Optional P8 guard observation for signed Owner status lines."""
import json
import os
from pathlib import Path
from datetime import datetime, timezone

from bridge import journal


def line(path, task_ref):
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
