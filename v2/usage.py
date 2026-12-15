"""Best-effort comment receipt metrics, not an accounting or admission policy."""
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import logging
import math
import os
import re
import sqlite3
import time
from urllib.parse import quote, urlsplit

from .hapi_client import (HapiClient, UsageFailure, envelope, is_idle, message_position, session_path,
                          usage_failure, usage_history)
from .quota import NO_QUOTA_BACKENDS, QUOTA_BACKENDS, QUOTA_FRESH_MS, snapshot_key

LOG = logging.getLogger(__name__)

USAGE_MARKER = "<!-- cocodb:v2 usage -->"
BOUNDARY = "\n\n" + USAGE_MARKER + "\n"
USAGE_FOOTER_BUDGET = 26
AGENTS = frozenset({"claude", "codex", "agy", "dsh", "cursor"})
ROLES = frozenset({"worktree_coder", "host_ops", "cross_reviewer", "external_comms", "advisor", "manual_attached"})
EFFORTS = frozenset({"none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"})
QUOTA_STATES = frozenset({"custom_provider", "unauthenticated", "unavailable", "error"})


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
        if type(value) in (int, float) and value > 0 and math.isfinite(value):
            return datetime.fromtimestamp(value / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    except (OSError, OverflowError, ValueError):
        pass
    return "N/A"


def _record(value):
    return value if isinstance(value, dict) else {}


def _first_record(*values):
    return next((value for value in values if isinstance(value, dict)), None)


def _as_count(value):
    if type(value) is int and value >= 0:
        return value
    if type(value) is float and value >= 0 and math.isfinite(value):
        return math.floor(value)
    return None


def _first_count(record, *keys):
    for key in keys:
        if (value := _as_count(record.get(key))) is not None:
            return value
    return 0


CLAUDE_KEYS = (
    ("input_tokens", "inputTokens"), ("output_tokens", "outputTokens"),
    ("cache_read_input_tokens", "cacheReadTokens", "cachedInputTokens"),
    ("cache_creation_input_tokens", "cacheCreationTokens", "cacheWriteInputTokens"),
)
CLAUDE_ROUND_KEYS = (*CLAUDE_KEYS[:2], (*CLAUDE_KEYS[2], "cacheReadInputTokens"),
                     (*CLAUDE_KEYS[3], "cacheCreationInputTokens"))
GENERIC_KEYS = (
    ("inputTokens", "input_tokens"), ("outputTokens", "output_tokens"),
    ("cachedInputTokens", "cached_input_tokens", "cacheReadTokens", "cache_read_input_tokens"),
    ("cacheWriteInputTokens", "cache_write_input_tokens", "cacheCreationTokens", "cache_creation_input_tokens"),
)
AGY_KEYS = (CLAUDE_KEYS[0], CLAUDE_KEYS[1], ("cache_read_tokens", "cacheReadTokens"), ())


def _vector(usage, data, keys, *, excludes):
    """HAPI v0.36.7 usageService.ts: input includes cache reads and writes."""
    i, o, read, write = (_first_count(usage, *names) for names in keys)
    if data.get("usageSchema") == "hapi.usage.v1":
        semantics = data.get("inputTokenSemantics")
        if semantics in ("includes-cache", "excludes-cache"):
            excludes = semantics == "excludes-cache"
    return i + read + write if excludes else i, o, read, write


def _partition(counts):
    i, o, read, write = counts
    # Like the native dashboard, keep primary tokens when cache attribution
    # is impossible, without inventing a negative uncached-input count.
    return (i, o, 0, 0) if read + write > i else counts


@dataclass(frozen=True)
class _Event:
    row: dict
    key: tuple
    counts: tuple
    kind: str
    first: tuple
    turn: str = ""
    stream: tuple = None
    last: tuple = None
    unbased: bool = False
    reset_unknown: bool = False

    @property
    def position(self):
        return self.row["createdAt"], self.row["seq"]


def _agent_data(row):
    record = _record(row.get("content"))
    body = _record(record.get("content")) if record.get("role") == "agent" else {}
    return body, _record(body.get("data"))


def _parse_event(row, sid, agent, meta):
    body, data = _agent_data(row)
    pos = (row["createdAt"], row["seq"])
    if body.get("type") == "output" and data.get("type") == "assistant":
        assistant = _record(data.get("message"))
        counts = _vector(_record(assistant.get("usage")), data, CLAUDE_KEYS, excludes=True)
        provider_id = assistant.get("id")
        key = ("claude", provider_id if isinstance(provider_id, str) else row["id"])
        return _Event(row, key, counts, "claude", pos) if any(counts) else None
    if data.get("type") == "round-summary":
        summary = _record(data.get("summary"))
        if summary.get("provider") == "agy":
            counts = _vector(_record(summary.get("agy_usage")), {}, AGY_KEYS, excludes=True)
            return _Event(row, ("delta", row["id"]), counts, "agy", pos) if any(counts) else None
        return None
    if data.get("type") not in ("token_count", "usage") or data.get("hapiUsageScope") == "imported-history":
        return None
    if agent == "unknown":
        return None  # cannot distinguish a cumulative Codex total from an ACP delta

    def identity(*names, default=None):
        return next((data[name] for name in names if isinstance(data.get(name), str)), default)

    thread = identity("threadId", "thread_id")
    if (agent == "codex" and thread is None and
            (isinstance(meta.get("codexSourceSessionId"), str) or meta.get("lifecycleState") == "imported")):
        return None
    info = _first_record(data.get("info"), data)
    cumulative = _first_record(info.get("total"), info.get("total_token_usage"), info.get("totalTokenUsage")) \
        if agent == "codex" else None
    last = _first_record(info.get("last"), info.get("last_token_usage"), info.get("lastTokenUsage"),
                         info if data["type"] == "usage" else None)
    total = cumulative if cumulative is not None else (
        last if agent == "codex" else _first_record(info.get("total"), info))
    if total is None:
        return None
    local_id = row.get("localId")
    inclusive = (agent in ("codex", "kimi") or
                 (agent == "pi" and isinstance(local_id, str) and local_id.startswith("pi:")) or "model" in data)
    counts = _vector(total, data, GENERIC_KEYS, excludes=not inclusive)
    # Context-only ACP notifications have no actual processed tokens.
    if not any(counts):
        return None
    turn = identity("turnId", "turn_id", default="")
    if cumulative is not None:
        stream = (thread if thread is not None else sid, identity("scopeRole", "scope_role", default="parent"))
        key = ("cumulative", *stream, turn, *counts)
        last_counts = _vector(last, data, GENERIC_KEYS, excludes=not inclusive) if last is not None else None
        return _Event(row, key, counts, "codex", pos, turn, stream, last_counts)
    return _Event(row, ("delta", row["id"]), counts, "codex" if agent == "codex" else "acp", pos, turn)


def _events(rows, sid, agent, meta):
    # Native usageService upserts assistant updates in source-seq order but
    # retains the first identical cumulative snapshot. Delta computation is
    # then chronological, preserving baselines outside the task's interval.
    by_key = {}
    for row in sorted(rows, key=lambda row: row["seq"]):
        event = _parse_event(row, sid, agent, meta)
        if event is None:
            continue
        prior = by_key.get(event.key)
        if event.stream is None:
            by_key[event.key] = replace(event, first=prior.first) if prior else event
        elif prior is None:
            by_key[event.key] = event
    previous, fingerprints = {}, set()
    for event in sorted(by_key.values(), key=lambda event: event.position):
        counts = event.counts
        if event.stream is not None:
            baseline = previous.get(event.stream)
            reset = baseline is None or any(a < b for a, b in zip(counts, baseline))
            delta = (event.last if event.last is not None else counts) if reset else tuple(
                a - b for a, b in zip(counts, baseline))
            previous[event.stream] = counts
            fingerprint = (event.turn, counts, event.last)
            if event.turn and fingerprint in fingerprints:
                continue
            if event.turn:
                fingerprints.add(fingerprint)
            event = replace(event, unbased=baseline is None and event.last is None,
                            reset_unknown=baseline is not None and reset and event.last is None)
            counts = delta
        if any(counts):
            yield replace(event, counts=_partition(counts))


def _totals(events):
    total = uncached = requests = 0
    for event in events:
        i, o, read, _ = event.counts
        total += i + o
        uncached += max(0, i - read) + o
        requests += 1
    return total, uncached, requests


@dataclass
class _Scope:
    runs: list
    windows: list
    complete: bool


def _scopes(tasks, all_runs, runs, now):
    origins = {r["id"]: r for r in all_runs if r["session_id"] and not r["origin_id"]}
    by_session = {}
    for run in runs:
        if run["session_id"]:
            by_session.setdefault(run["session_id"], []).append(run)
    result = {}
    for sid, members in by_session.items():
        windows, complete = [], True
        bindings = [o for o in origins.values() if o["session_id"] == sid]
        for oid in dict.fromkeys(run["origin_id"] or run["id"] for run in members):
            origin = origins.get(oid)
            if not origin:
                complete = False
                continue
            spawn = _record(origin.get("spawn"))
            if _record(spawn.get("_advisor")).get("native") is False:
                complete = False
                continue  # external provider, not a HAPI session
            start = origin["created_at"]
            end = origin["stopped_at"]
            task = tasks[origin["task_id"]]
            if end is None:
                if task["origin_id"] == oid and task["state"] != "closed":
                    end = now
                else:
                    # A retained manual attachment has no persisted detach
                    # time. Do not count unowned history after its last
                    # known turn, or pretend this window is fully covered.
                    ends = [_record(_record(r.get("evidence")).get("turn")).get("end")
                            for r in members if (r["origin_id"] or r["id"]) == oid]
                    end = max((value for value in ends if type(value) is int), default=None)
                    complete = False
            if type(end) is not int:
                continue
            later = [other["created_at"] for other in bindings if other["created_at"] > start]
            if later:
                if end >= min(later):
                    complete = False
                end = min(end, min(later) - 1)
            fresh = bool(spawn) and not any(other["created_at"] < start for other in bindings)
            if start <= min(now, end):
                windows.append((start, min(now, end), fresh))
            else:
                complete = False
        result[sid] = _Scope(members, windows, complete)
    return result


@dataclass
class _SessionSample:
    rows: list
    epoch: int
    meta: dict
    agent: str
    events: list
    selected: list
    history_complete: bool
    complete: bool


def _session_sample(read, sid, scope):
    if not scope.windows:
        return None
    response = read(session_path(sid))
    session = _record(_record(response).get("session"))
    if session.get("id") != sid:
        return None
    meta = _record(session.get("metadata"))
    agent = meta.get("flavor")
    declared_flavor = isinstance(agent, str) and bool(agent)
    if not declared_flavor:
        declared = {value for run in scope.runs
                    if isinstance(value := _record(run.get("spawn")).get("agent"), str) and value}
        agent = next(iter(declared)) if len(declared) == 1 else "unknown"
    rows, epoch, history_complete = usage_history(read, sid)
    if epoch is None:
        return None
    events = list(_events(rows, sid, agent, meta))
    complete = history_complete and scope.complete and is_idle(session) and declared_flavor

    def window(at):
        return next((w for w in scope.windows if w[0] <= at <= w[1]), None)

    inputs = [message_position(row) for row in rows if envelope(row).get("role") == "user"
              and row.get("invokedAt") is not None]
    # Attaching within a prompt does not prove that its eventual result
    # belongs to the new task. Wait for a bound input before attributing that
    # ambiguous prefix, while still retaining its cumulative baseline.
    unconfirmed_prefix = {
        bound: next((pos for pos in inputs if pos[0] >= bound[0]), (bound[1], math.inf))
        for bound in scope.windows if not bound[2] and any(pos[0] < bound[0] for pos in inputs)
    }
    imported = isinstance(meta.get("codexSourceSessionId"), str) or meta.get("lifecycleState") == "imported"
    selected = []
    for event in events:
        bound = window(event.position[0])
        first = window(event.first[0])
        if bound != first:
            complete = False  # an assistant upsert straddles a binding boundary
        elif bound:
            if ((event.unbased and (not bound[2] or imported))
                    or (bound in unconfirmed_prefix and event.position <= unconfirmed_prefix[bound])):
                # The first cumulative total (or prompt) may include an
                # earlier task; do not silently include its cost.
                complete = False
            else:
                selected.append(event)
    selected_ids = {event.row["id"] for event in selected}
    for run in scope.runs:
        before = _record(run.get("before"))
        if before and before.get("epoch") != epoch:
            complete = False
        if run["dispatch_local_id"] and run["attempted_at"] is not None:
            evidence = _record(run.get("evidence"))
            ids = evidence.get("message_ids") or []
            if run["state"] != "settled" or not selected_ids.intersection(
                    item[0] for item in ids if isinstance(item, list) and item):
                complete = False
    # A known invoked input with no usage at all is not a zero-token request.
    # This also marks missing/context-only ACP turns in attached sessions.
    for index, position in enumerate(inputs):
        if window(position[0]) and not any(
                event.position > position and (index + 1 == len(inputs) or event.position < inputs[index + 1])
                for event in selected):
            complete = False
    return _SessionSample(rows, epoch, meta, agent, events, selected, history_complete, complete and bool(selected))


def _metrics(events):
    return _format_totals(_totals(events) if events else (None, None, None))


def _format_totals(totals):
    total, uncached, requests = totals
    return f"tokens {_count(total)} · uncachedTokens {_count(uncached)} · HAPI 统计请求数 {_count(requests)}"


def _claude_round(row):
    body, data = _agent_data(row)
    if body.get("type") != "output" or data.get("type") not in ("system", "result"):
        return None
    summary = _record(data.get("resultSummary"))
    if not summary:
        return None

    def actual(usage):
        return (isinstance(usage, dict) and
                all(any(_as_count(usage.get(key)) is not None for key in keys) for keys in CLAUDE_KEYS[:2]))

    # modelUsage is a per-round delta in the converter, but may have empty
    # entries before a baseline is established. Do not replace untrusted
    # model deltas with raw usage.
    models = list(_record(summary.get("modelUsage")).values())
    if models:
        if not all(actual(model) for model in models):
            return None
        counts = tuple(map(sum, zip(*(_vector(model, {}, CLAUDE_ROUND_KEYS, excludes=True) for model in models))))
    elif actual(summary.get("usage")):
        counts = _vector(summary["usage"], data, CLAUDE_ROUND_KEYS, excludes=True)
    else:
        return None
    return _partition(counts) if any(counts) else None


def _reply_usage(run, sample, now):
    if not isinstance(sample, _SessionSample) or not sample.history_complete or run["state"] != "settled":
        return None
    before = _record(run.get("before"))
    evidence = _record(run.get("evidence"))
    turn = _record(evidence.get("turn"))
    invocation, start, end = evidence.get("invokedAt"), turn.get("start"), turn.get("end")
    if (before.get("epoch") != sample.epoch or before.get("pending") or evidence.get("ambiguity")
            or not all(type(value) is int for value in (invocation, start, end))
            or not invocation <= end <= now or start > end
            or turn.get("endReason") not in ("idle", "session_end")
            or (turn["endReason"] == "session_end" and invocation == end)):
        return None
    cursor = (before.get("at"), before.get("seq"))
    if not all(type(value) is int for value in cursor):
        return None
    # The Reconciler persisted the exact stable interval, including usage
    # messages that were not visible outputs. Match its identities/revisions
    # again before charging even an approximate interval delta.
    refs = evidence.get("message_ids")
    if not isinstance(refs, list) or not refs:
        return None
    by_id = {row["id"]: row for row in sample.rows}
    if any(not isinstance(ref, list) or len(ref) != 3 or ref[0] not in by_id for ref in refs):
        return None
    upper = max(message_position(by_id[ref[0]]) for ref in refs)
    interval = [row for row in sample.rows if cursor < message_position(row) <= upper]
    if [[row["id"], row.get("contentRevision"), row.get("invokedAt")] for row in interval] != refs:
        return None
    inputs = [row for row in sample.rows if envelope(row).get("role") == "user"
              and cursor < message_position(row) <= max(upper, (end, math.inf))]
    if len(inputs) != 1 or (inputs[0].get("localId"), inputs[0].get("invokedAt")) != (
            run["dispatch_local_id"], invocation):
        return None
    input_position = message_position(inputs[0])
    if input_position > upper:
        return None
    prior_prompt = run["origin_id"] is not None or any(
        envelope(row).get("role") == "user" and message_position(row) < input_position for row in sample.rows)

    ids = {row["id"] for row in interval}
    selected_ids = {event.row["id"] for event in sample.selected}
    events = []
    for event in sample.events:
        inside = event.row["id"] in ids
        if inside != (cursor < event.first <= upper):
            return None  # an assistant update crosses the stable reply boundary
        if inside:
            if (event.first <= input_position or event.row["id"] not in selected_ids or event.reset_unknown
                    or (event.unbased and prior_prompt)):
                return None  # previous prompt, unbound baseline or unproved reset
            events.append(event)

    # Prefer an actual provider round summary, without adding it to the
    # assistant/delta events also used by the task's HAPI accounting.
    if sample.agent == "claude":
        rounds = [_claude_round(row) for row in interval if message_position(row) > input_position]
        rounds = [counts for counts in rounds if counts is not None]
        if len(rounds) == 1:
            i, o, read, _ = rounds[0]
            return (i + o, max(0, i - read) + o, len(events) if events else None), "原生"
        if len(rounds) > 1:
            return None
    if not events:
        return None
    if len(events) == 1 and events[0].kind in ("agy", "acp"):
        return _totals(events), "原生"
    if sample.agent == "codex":
        # Shared Codex persists localId -> native turnId. A matching complete
        # turn owns all its normalized deltas, not the last request or total.
        mapping = _record(sample.meta.get("conversationHistoryTurns"))
        native_turn = mapping.get(run["dispatch_local_id"])
        if isinstance(native_turn, str) and native_turn:
            if (any(key != run["dispatch_local_id"] and value == native_turn for key, value in mapping.items())
                    or any(event.turn == native_turn and event.row["id"] not in ids for event in sample.events)):
                return None
            matching = [event for event in events if event.turn == native_turn]
            if matching and all(event.turn for event in events):
                return _totals(matching), "原生"
            if any(event.turn and event.turn != native_turn for event in events):
                return None
        if len({event.turn for event in events if event.turn}) > 1:
            return None
    # With no native turn statistic, the sum of normalized events between
    # the stable cursors equals usage_after - usage_before. Baselines and
    # duplicate keys were computed for the whole transcript first.
    return _totals(events), "近似"


def _reply_metrics(store, task_id, op, runs, sessions, now):
    run_by_id = {r["id"]: r for r in runs}
    task_ids = {r["task_id"] for r in runs} | {task_id}

    def reply_op(key):
        return isinstance(key, str) and key.startswith(("reply-", "advisor-"))

    def resolve(task, key):
        run = run_by_id.get(key.split("-", 1)[1]) if reply_op(key) else None
        return run if run and run["task_id"] == task else None

    def observe(run):
        try:
            return _reply_usage(run, sessions.get(run["session_id"]), now) if run else None
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            return None

    current_run = resolve(task_id, op)
    current = observe(current_run)
    text = ("本轮 " + _format_totals(current[0]) + f"（{current[1]}）" if current else
            "本轮 " + _format_totals((None, None, None)) + "（归因未确认）")
    posts = [(post["task_id"], post["op"]) for post in store.posts()
             if post["task_id"] in task_ids and post["state"] == "posted" and reply_op(post["op"])]
    if reply_op(op):
        posts.append((task_id, op))
    counted, attributed = set(), []
    for task, key in posts:
        run = resolve(task, key)
        identity = run["id"] if run else (task, key)
        if identity in counted:
            continue
        counted.add(identity)
        result = current if run == current_run else observe(run)
        if result:
            attributed.append(result)
    mean = "N/A"
    if attributed:
        mean = f"{sum(result[0][0] for result in attributed) / len(attributed):,.1f}".removesuffix(".0")
    approx = "，含近似" if any(result[1] == "近似" for result in attributed) else ""
    return f"{text} · 平均每回复 tokens {mean}（已归因 {len(attributed)}/{len(counted)}{approx}）"


def _task_usage(store, task_id, now):
    task = store.task(task_id)
    root_id = task["parent_id"] or task_id
    tasks = {t["id"]: t for t in store.tasks()}
    ids = {root_id, *(t["id"] for t in tasks.values() if t["parent_id"] == root_id)}
    all_runs = store.runs()
    runs = [r for r in all_runs if r["task_id"] in ids]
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
    origin = store.origin(root_id) or {}
    own = store.origin(task_id) or {}
    spawn = (own or {}).get("spawn") or {}
    agent = spawn.get("agent") if isinstance(spawn.get("agent"), str) and spawn["agent"] in AGENTS else None
    effort = spawn.get("effort") if isinstance(spawn.get("effort"), str) and spawn["effort"] in EFFORTS else None
    role = "Owner" if task["parent_id"] is None else (task["kind"] if task["kind"] in ROLES else "子任务")
    executor = "/".join(part for part in (agent, effort) if part) or "N/A"
    # Only this root's registered children, in the order they were admitted.
    numbers = sorted(t["number"] for t in tasks.values() if t["parent_id"] == root_id)
    scope = f"子 Issue {' '.join(f'#{n}' for n in numbers[:3])}"
    scope += f" 等 {len(numbers)} 个" if len(numbers) > 3 else ""
    text = (f"Owner/子任务会话 {len(owners)}/{len(children)}（累计） · "
            f"登记派发 {sum(bool(r['dispatch_local_id']) for r in runs)} · "
            f"执行 {role} {executor}" + (f" · {scope}" if numbers else "") +
            f" · 已记录回合时长 {duration}（含等待）")
    return text, origin.get("machine_id") or own.get("machine_id"), runs, _scopes(tasks, all_runs, runs, now)


def _worker_sessions(store, task_id):
    """Ledger links survive terminal runs and unavailable usage observations."""
    raw_base = os.getenv("COCODB_HAPI_LINK_BASE", "")
    base = raw_base.strip()
    if not base or os.getenv("COCODB_HAPI_LINKS", "").strip() == "0":
        return ""
    try:
        parsed = urlsplit(base)
    except ValueError:
        parsed = None
    if (parsed is None or parsed.scheme not in ("http", "https") or not parsed.netloc
            or "@" in parsed.netloc or any(char.isspace() for char in parsed.netloc)
            or "\t" in raw_base
            or "?" in base or "#" in base  # Also reject empty query/fragment delimiters.
            or "<!--" in raw_base or "\n" in raw_base or "\r" in raw_base):
        LOG.warning("invalid COCODB_HAPI_LINK_BASE; worker session links omitted")
        return ""
    base = base.rstrip("/")
    task = store.task(task_id)
    root_id = task["parent_id"] or task_id
    tasks = store.tasks()  # admission order, independent of Issue number
    root = next(t for t in tasks if t["id"] == root_id)
    ordered = [root, *(t for t in tasks if t["parent_id"] == root_id)]
    by_task = {}
    for run in store.runs():
        if run["session_id"]:
            by_task.setdefault(run["task_id"], {}).setdefault(run["session_id"], None)
    lines = []
    for task in ordered:
        sessions = by_task.get(task["id"], {})
        if sessions:
            role = "Owner" if task["id"] == root_id else task["kind"]
            links = " · ".join(f"<{base}/sessions/{quote(sid, safe='')}>" for sid in sessions)
            lines.append(f"- {task['id']} ({role}): {links}")
    return "\n\n**Worker sessions**\n\n" + "\n".join(lines) if lines else ""


def _quota_entry(store, machine):
    """Local snapshot only: this function has no network reader or probe path."""
    if not isinstance(machine, str) or not machine:
        return {}, None
    snapshot = _record(store.get_kv(snapshot_key(machine)))
    entry = _record(snapshot.get("entry"))
    if not isinstance(entry.get("accounts"), list):
        return {}, snapshot.get("failure")
    # Collection time is a fallback only when the runner supplies no timestamp.
    return {**entry, "fetchedAt": entry.get("fetchedAt") or snapshot.get("collected_at")}, snapshot.get("failure")


def _quota(entry, now):
    accounts = entry.get("accounts", [])
    accounts = accounts if isinstance(accounts, list) else []
    fields = []
    for agent, label in QUOTA_BACKENDS:
        if not entry:
            fields.append(f"{label} 未采集（运行 usage-refresh 采集）")
            continue
        windows = {"5h": [], "7d": []}
        unshown = set()
        states = set()
        has_ok = False
        for account in accounts:
            if not isinstance(account, dict) or account.get("agent") != agent:
                continue
            status = account.get("status")
            if status == "ok":
                has_ok = True
            else:
                states.add(status if isinstance(status, str) and status in QUOTA_STATES else "unavailable")
                if agent != "claude":
                    continue
            buckets = account.get("buckets")
            for bucket in buckets if isinstance(buckets, list) else []:
                if not isinstance(bucket, dict):
                    continue
                window = "7d" if bucket.get("window") in ("weekly", "7d") else bucket.get("window")
                if not isinstance(window, str) or window not in windows:
                    if window is None:
                        unshown.add("缺省")
                    elif isinstance(window, str) and re.fullmatch(r"[0-9]+[dhm]", window):
                        unshown.add(f" {window} ")
                    else:
                        unshown.add("未知")
                    continue
                value = bucket.get("usedPercent")
                if type(value) in (int, float) and 0 <= value <= 100 and math.isfinite(value):
                    windows[window].append(bucket)

        def display(values):
            if not values:
                return "N/A", "N/A"
            bucket = max(values, key=lambda row: row["usedPercent"])
            value = f"{bucket['usedPercent']:g}%" + (" (max)" if len(values) > 1 else "")
            reset = _observed(bucket.get("resetsAt"))
            if reset != "N/A" and bucket["resetsAt"] <= now:
                reset += " 等待更新"
            return value, reset

        five, five_reset = display(windows["5h"])
        week, week_reset = display(windows["7d"])
        notes = "".join(f"；窗口{window}未展示" for window in sorted(unshown))
        if states or not has_ok:
            notes += f"；{'/'.join(sorted(states or {'unavailable'}))}"
        fields.append(f"{label} 5h {five} / 7d {week}（reset 5h {five_reset} / 7d {week_reset}{notes}）")
    fetched = entry.get("fetchedAt")
    observed = _observed(fetched)
    if observed != "N/A" and now - fetched > QUOTA_FRESH_MS:
        observed += f"；过期（{int((now - fetched) // 60_000)} 分钟前）"
    unsupported = " / ".join(NO_QUOTA_BACKENDS) + "：HAPI 无额度支持"
    return " · ".join([*fields, unsupported]), observed


def _sample(read, jobs):
    """Freeze only completed observations; one slow field cannot consume every
    other field's budget. Workers never touch the controller's SQLite store.
    """
    if not read:
        return {}
    deadline = time.monotonic() + USAGE_FOOTER_BUDGET
    native = isinstance(getattr(read, "__self__", None), HapiClient)

    def get(path):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return UsageFailure.TIMEOUT
        try:
            return read(path, timeout=remaining) if native else read(path)
        except Exception as exc:
            return usage_failure(exc)

    pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="cocodb-usage")
    try:
        futures = {key: pool.submit(job, get) for key, job in jobs.items()}
        wait(futures.values(), timeout=max(0, deadline - time.monotonic()))
        result = {}
        for key, future in futures.items():
            if not future.done():
                result[key] = UsageFailure.TIMEOUT
                continue
            try:
                result[key] = future.result()
            except Exception as exc:
                result[key] = usage_failure(exc)
        return result
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


def footer(store, task_id, read=None, *, now, op=None):
    """All observational failures degrade independently; no quota gating."""
    try:
        task, machine, runs, scopes = _task_usage(store, task_id, now)
    except (KeyError, TypeError, ValueError, OSError, AttributeError, sqlite3.Error):
        task, machine, runs, scopes = "N/A", None, [], {}

    jobs = {"summary": lambda get: get("/api/usage/summary?range=7d")}
    jobs.update({("session", sid): lambda get, sid=sid, scope=scope: _session_sample(get, sid, scope)
                 for sid, scope in scopes.items() if scope.windows})
    samples = _sample(read, jobs)
    sessions = {sid: samples.get(("session", sid)) for sid in scopes}
    valid = {sid: sample for sid, sample in sessions.items() if isinstance(sample, _SessionSample)}
    events = [event for sample in valid.values() for event in sample.selected]
    covered = sum(sample.complete for sample in valid.values())
    unbound = sum(not run["session_id"] for run in runs)
    coverage = f"完整会话覆盖 {covered}/{len(scopes)}"
    if unbound:
        coverage += f" · 未绑定 {unbound}"
    if covered != len(scopes) or unbound or not events:
        coverage += " · 部分"
    task += f" · 任务 {_metrics(events)}（{coverage}）"
    try:
        replies = _reply_metrics(store, task_id, op, runs, valid, now)
    except (KeyError, TypeError, ValueError, OSError, sqlite3.Error, AttributeError, OverflowError):
        replies = "本轮 tokens N/A（归因未确认） · 平均每回复 tokens N/A"
    summary = samples.get("summary")
    totals = summary.get("totals") if isinstance(summary, dict) else None
    totals = totals if isinstance(totals, dict) else {}
    summary_at = _observed(summary.get("updatedAt")) if isinstance(summary, dict) else "N/A"
    if isinstance(summary, UsageFailure):
        summary_at += f"；{summary.value}"
    try:
        entry, status = _quota_entry(store, machine)
        quotas, quota_at = _quota(entry, now)
    except (TypeError, ValueError, KeyError, OverflowError, sqlite3.Error):
        quotas, quota_at = _quota({}, now)
        status = "unavailable"
    quota_at += f"；{status}" if status else ""
    try:
        links = _worker_sessions(store, task_id)
    except Exception as exc:
        LOG.warning("worker session links omitted: %s", exc)
        links = ""  # Optional links must never discard usage or prevent a post.
    return (f"**任务用量**：{task}\n\n"
            f"**回复用量**：{replies}\n\n"
            f"**当前用量**：HAPI 7日 tokens {_count(totals.get('totalTokens'))} · "
            f"请求 {_count(totals.get('requests'))}（HAPI 统计请求数，观察 {summary_at}）；"
            f"本机额度 {quotas}（观察 {quota_at}）" + links)
