"""Explicit machine-wide HAPI quota collection; footer consumers only read kv."""
from http.client import HTTPException
import json
import math
import time
from urllib.parse import quote

from .hapi_client import HubError, USAGE_TIMEOUT, UsageFailure, usage_failure

QUOTA_BACKENDS = (("claude", "Claude"), ("codex", "Codex"), ("agy", "agy"))
NO_QUOTA_BACKENDS = ("dsh", "kimi", "cursor")
MIN_INTERVAL = 600  # seconds; also the snapshot freshness window
QUOTA_FRESH_MS = MIN_INTERVAL * 1000


def snapshot_key(machine):
    return "usage:quota:" + machine


def refresh_quotas(store, transport, machine, *, min_interval=MIN_INTERVAL,
                   clock=lambda: time.time_ns() // 1_000_000, notice=print):
    """The sole probe path. Reserve before I/O, including failed attempts.

    A persisted lease prevents overlapping CLI calls even when the caller
    explicitly shortens the cooldown. No transaction is held during HTTP.
    """
    if not isinstance(machine, str) or not machine.strip():
        raise ValueError("machine must be a nonempty HAPI machine id")
    if not math.isfinite(min_interval) or min_interval <= 0:
        raise ValueError("--min-interval must be positive finite seconds")
    key, started = snapshot_key(machine), clock()
    with store.transaction():
        snapshot = store.get_kv(key, {})
        last = snapshot.get("attempted_at")
        next_at = max(snapshot.get("in_flight_until", 0),
                      last + min_interval * 1000 if last is not None else 0)
        if started < next_at:
            raise ValueError(f"额度采集最小间隔/占用限制：请在 {math.ceil((next_at - started) / 1000)} 秒后重试")
        snapshot.update(attempted_at=started, in_flight_until=started + (USAGE_TIMEOUT + 1) * 1000)
        store.conn.execute("INSERT INTO kv(key,value) VALUES (?,?) "
                           "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                           (key, json.dumps(snapshot)))
    notice("即将主动采集 HAPI 额度：一次会探测 claude+codex+agy；Claude 探测可能影响 OAuth 登录态。"
           f"最小间隔 {min_interval:g} 秒；只访问指定机器，不使用全局兜底。")
    path = f"/api/machines/{quote(machine, safe='')}/agent-quotas"
    try:
        entry = transport.request("GET", path, timeout=USAGE_TIMEOUT, auth_retry=True)
        failure = None if isinstance(entry, dict) and isinstance(entry.get("accounts"), list) else UsageFailure.UNSUPPORTED
    except (HubError, OSError, HTTPException, ValueError, TypeError, KeyError) as exc:
        failure = usage_failure(exc)
    snapshot["in_flight_until"] = 0
    if failure:
        snapshot["failure"] = failure.value
    else:
        snapshot.update(entry=entry, collected_at=clock(), failure=None)
    store.set_kv(key, snapshot)
    if failure:
        raise HubError(f"HAPI 额度采集失败：{failure.value}；保留旧快照，最小间隔仍生效")
    return {"machine": machine, "collected_at": snapshot["collected_at"],
            "min_interval": min_interval, "backends": [agent for agent, _ in QUOTA_BACKENDS]}
