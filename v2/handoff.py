"""Mechanical Owner delivery checks, notices and child callbacks."""
from pathlib import Path

from .advisor.routing import native_answer

import hashlib
import json
import logging
import re
import sqlite3

from .github_sync import OP_MARKER, USAGE_MARKER
from .task_context import inside, task_directory
from .supplements import pending_after
from .usage import source_body

LOG = logging.getLogger(__name__)
INVISIBLE_OR_SPACE = re.compile(r"[\s\ufeff\u200b\u200c\u200d]+")


def has_content(text):
    return bool(INVISIBLE_OR_SPACE.sub("", text))


def substantive_reply(body, op):
    src = source_body(body, op)
    marker = f"\n\n<!-- cocodb:v2 op={op} -->"
    plain = src[:-len(marker)] if src.endswith(marker) else src
    return has_content(plain) and not OP_MARKER.search(plain) and USAGE_MARKER not in plain


def notice(store, github, op, task_id, target, text):
    if github is None:
        return None
    existing = store.post(op)
    return existing if existing is not None else github.reserve_post(op, task_id, text, target=target)


def _callback_key(source):
    return "cb-" + hashlib.sha256(source.encode()).hexdigest()[:32]


def _run_key(rid, state, updated):
    if updated and state == "settled":
        return _callback_key("recovered:" + rid)
    if updated and state == "closed":
        return _callback_key("released:" + rid)
    return _callback_key(rid)


def callback_id(run):
    """Keep legacy notification keys. Only explicit, recorded transitions have a second key."""
    evidence = run.get("evidence") or {}
    updated = (evidence.get("recovered_from_block") or
               (evidence.get("writer_release") or {}).get("notify_owner"))
    return _run_key(run["id"], run["state"], updated)


def _deliver_callback(controller, owner_id, origin_id, cb_id, prompt):
    try:
        controller.dispatch(owner_id, cb_id, prompt, expected_origin_id=origin_id)
    except sqlite3.IntegrityError as exc:
        if any(col in str(exc) for col in ("runs.task_id", "runs.session_id")):
            # The Owner input slot is busy. Reconsider this callback next tick.
            return
        LOG.warning("callback %s constraint failure: %s", cb_id, exc)


def harvest_result(run, metadata):
    """Keep native final text beside its run, unless an authored delivery covers it."""
    answer = native_answer(run["evidence"] or {})
    directory = metadata.get("task_directory")
    if not directory or answer is None:
        return None
    root = Path(directory).resolve()
    folder = inside(root, root / "runs" / run["id"])
    folder.mkdir(parents=True, exist_ok=True)
    result = inside(folder, folder / "result.md")
    if result.exists():
        return str(result)
    text = answer.conclusion
    dispatched = (run["attempted_at"] or run["created_at"]) / 1000
    normalized = " ".join(text.split())
    for path in sorted(folder.glob("*.md")):
        if path.name.startswith(("remit", "ack", "reply")):
            continue
        inside(folder, path)
        if not path.is_file() or path.stat().st_mtime <= dispatched or not path.stat().st_size:
            continue
        authored = path.read_text(encoding="utf-8")
        if not has_content(authored):
            continue
        if (re.search(r"(?<![\w.-])" + re.escape(path.name) + r"(?![\w.-])", text)
                or " ".join(authored.split()) == normalized):
            return str(path)
    try:
        with result.open("x", encoding="utf-8") as out:
            out.write(text + "\n")
    except FileExistsError:
        pass
    return str(result)


def _callback_candidates(store):
    # Only inspect large native evidence for undelivered results. The partial index
    # covers the second-notification predicate, including an explicit release.
    notified = {row[0] for row in store.conn.execute("SELECT id FROM runs WHERE id GLOB 'cb-*'")}
    updates = {row[0] for row in store.conn.execute(
        """SELECT id FROM runs WHERE json_extract(evidence,'$.recovered_from_block')=1
           OR json_extract(evidence,'$.writer_release.notify_owner')=1""")}
    # A replacement Owner or child generation never inherits pending callbacks.
    # Ledger insertion order distinguishes even identical millisecond timestamps.
    rows = store.conn.execute(
        """SELECT r.id, r.state, root.id, owner.id
           FROM runs r JOIN tasks t ON t.id=r.task_id
           JOIN tasks root ON root.id=t.parent_id JOIN runs owner ON owner.id=root.origin_id
           WHERE t.kind!='advisor' AND t.state!='closed' AND t.origin_id=COALESCE(r.origin_id,r.id)
             AND root.state='open' AND owner.session_id IS NOT NULL AND owner.rowid < r.rowid
             AND r.state IN ('settled','needs-human','closed') ORDER BY r.rowid""").fetchall()
    for rid, state, root, origin in rows:
        if state == "closed" and rid not in updates:
            continue
        key = _run_key(rid, state, rid in updates)
        if key not in notified:
            yield rid, state, root, origin, key


def reconcile_callbacks(controller):
    """Return terminal child evidence to the bound Owner, without a GitHub input event."""
    store = controller.store
    for rid, state, root_id, origin, cb_id in _callback_candidates(store):
        try:
            if state == "settled" and pending_after(store, rid):
                continue
            run = store.run(rid)
            if run["state"] != state or callback_id(run) != cb_id:
                continue  # a concurrent recovery changed the eligible notification
            evidence = run["evidence"] or {}
            if evidence.get("callback_owner_origin_id", origin) != origin:
                continue
            task = store.task(run["task_id"])
            if task["state"] == "closed" or task["origin_id"] != (run["origin_id"] or rid):
                continue
            metadata = task["metadata"]
            if not isinstance(metadata, dict):
                raise TypeError("callback child metadata must be an object")
            delivery = harvest_result(run, metadata) if state == "settled" else None
            posts = "\n".join(f"- op={post['op']} state={post['state']} "
                              f"comment_id={post['comment_id']} target={post['target']}"
                              for post in store.conn.execute(
                                  """SELECT op,state,comment_id,target FROM outbound_posts
                                     WHERE task_id=? ORDER BY rowid""", (task["id"],)))
            outcome = ""
            if state == "closed":
                outcome = "写者已明确放弃，已释放目录。原交付仍未确认。\n"
            elif evidence.get("recovered_from_block"):
                outcome = "本次对账已恢复，请以新结果更新原阻塞记录。\n"
            prompt = ("子 Issue 运行终态回流：\n"
                      f"child: {task['id']}\nkind: {task['kind']}\ntitle: {task['title']}\n"
                      f"run_id: {run['id']}\nstate: {run['state']}\n"
                      f"{outcome}detail: {run['detail'] or '无'}\noutbound_posts:\n{posts or '无'}\n"
                      f"task_directory: {metadata.get('task_directory') or '无'}\n"
                      f"delivery_path: {delivery or '无'}\n"
                      "只做机械核对、原样转发结论并汇总进展，不自行研判或操作。")
            _deliver_callback(controller, root_id, origin, cb_id, prompt)
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
            LOG.warning("callback reconciliation skipped: %s", exc)

    for value, in store.conn.execute(
            """SELECT value FROM kv WHERE key GLOB 'github:child:*'
               AND json_extract(value,'$.state')='needs-human' ORDER BY rowid""").fetchall():
        try:
            record = json.loads(value)
            req = record.get("request") or {}
            if not isinstance(req, dict):
                raise TypeError("child operation request must be an object")
            parent = req.get("parent")
            if not isinstance(parent, str) or not parent:
                raise ValueError("child operation parent is missing or invalid")
            root = store.task(parent)
            if root is None:
                continue
            cb_id = _callback_key("child-op:" + record["op"])
            dispatch = req.get("dispatch") or {}
            if not isinstance(dispatch, dict):
                raise TypeError("child operation dispatch must be an object")
            metadata = root["metadata"]
            if not isinstance(metadata, dict):
                raise TypeError("callback root metadata must be an object")
            origin = root["origin_id"]
            if (root["state"] != "open" or not origin
                    or record.get("callback_owner_origin_id", origin) != origin):
                continue
            owner = store.conn.execute(
                """SELECT created_at FROM runs WHERE id=? AND session_id IS NOT NULL
                   AND NOT EXISTS (SELECT 1 FROM runs WHERE id=?)""", (origin, cb_id)).fetchone()
            if not owner or ("callback_owner_origin_id" not in record and record.get("created_at", 0) < owner[0]):
                continue
            child = record.get("child")
            if child and (task := store.task(child)) and task["state"] == "closed":
                continue
            prompt = ("子 Issue 建派异常回流：\n"
                      f"op: {record['op']}\nkind: {req.get('kind')}\n"
                      f"child: {record.get('child') or req.get('child') or '未创建'}\n"
                      f"title: {req.get('title') or '无'}\n"
                      f"run_id: {dispatch.get('run_id') or '无'}\n"
                      f"state: needs-human\ndetail: {record.get('detail') or '无'}\n"
                      f"task_directory: {metadata.get('task_directory') or '无'}\n"
                      "只做机械核对、原样转发结论并汇总进展，不自行研判或操作。")
            _deliver_callback(controller, parent, origin, cb_id, prompt)
        except (ValueError, KeyError, TypeError, sqlite3.Error) as exc:
            LOG.warning("callback reconciliation skipped: %s", exc)


def pickup_reply(store, github, task_root, owner_id, key, *, target):
    try:
        directory = task_directory(task_root, owner_id)
        path = inside(directory, directory / "runs" / f"reply-{key}.md")
        if not path.exists() or path.is_symlink() or not path.is_file():
            return False
        text = path.read_text(encoding="utf-8-sig")
    except (OSError, ValueError, RuntimeError):
        return False
    if not has_content(text):
        return False
    if OP_MARKER.search(text) or USAGE_MARKER in text:
        LOG.warning("reply file %s contains an outbound marker", path)
        return False
    github.reserve_post(f"reply-{key}", owner_id, text, target=target)
    return True


def waiting_on_children(store, source, owner):
    """A foreground turn may end after delegation. Only wait for its own results."""
    pending, visited = [source], set()
    while pending:
        rid = pending.pop()
        if rid in visited:
            continue
        visited.add(rid)
        for item in store.conn.execute(
                """SELECT value FROM kv WHERE key GLOB 'supplement:*'
                   AND json_extract(value,'$.source_run_id')=?""", (rid,)):
            row = json.loads(item[0])
            if row["owner_origin_id"] != owner["origin_id"]:
                continue
            if row["state"] == "waiting":
                return True
            if row["state"] == "reserved":
                run = store.run(row["run_id"])
                if run and run["state"] != "closed" and not pending_after(store, run["id"]):
                    cb = store.run(callback_id(run))
                    if not cb or cb["state"] not in ("settled", "needs-human", "closed"):
                        return True
                    pending.append(cb["id"])
        for item in store.conn.execute(
                """SELECT value FROM kv WHERE key GLOB 'github:child:*'
                   AND json_extract(value,'$.source_run_id')=?""", (rid,)):
            record = json.loads(item[0])
            if (not isinstance(record.get("request"), dict) or record["request"].get("parent") != owner["id"]
                    or record.get("callback_owner_origin_id") != owner["origin_id"]):
                continue
            spec = record["request"].get("dispatch")
            if not isinstance(spec, dict) or not spec.get("run_id") or record["state"] == "rejected":
                continue
            child = store.task(record["child"]) if record.get("child") else None
            if child and child["state"] == "closed":
                continue
            if record["state"] == "needs-human":
                cb_id = _callback_key("child-op:" + record["op"])
            else:
                if not child:
                    return True
                if child["origin_id"] not in (None, spec["run_id"]):
                    continue
                latest = store._one("SELECT * FROM runs WHERE task_id=? ORDER BY rowid DESC LIMIT 1",
                                    (child["id"],))
                if not latest:
                    if record["state"] in ("pending", "waiting"):
                        return True
                    continue
                if latest["state"] == "closed" and not (
                        (latest["evidence"] or {}).get("writer_release") or {}).get("notify_owner"):
                    continue
                if latest["state"] == "settled" and pending_after(store, latest["id"]):
                    return True
                cb_id = callback_id(latest)
            cb = store.run(cb_id)
            if not cb or cb["state"] not in ("settled", "needs-human", "closed"):
                return True
            pending.append(cb_id)
    return False


def reconcile_delivery(controller, event, existing, key, target_issue):
    store, github, task_root = controller.store, controller.github, controller.task_root
    owner_id = existing["task_id"]
    owner_task = store.task(owner_id)
    if owner_task is None or owner_task["parent_id"] is not None or github is None or task_root is None:
        return "done", f"dispatch {existing['state']}: {existing['detail']}"
    reply_op, nudge_id = f"reply-{key}", f"nudge-{key}"
    reply = store.post(reply_op)
    if reply is not None:
        if not substantive_reply(reply["body"], reply_op):
            if owner_task["state"] != "closed":
                notice(store, github, f"sys-noreply-{key}", owner_id, target_issue,
                       f"本轮预留答复无实质内容（run `{key}`），请人工查看或回复以重试。")
            return "needs-human", f"{reply_op} has no substantive body"
        if reply["state"] == "posted":
            return "done", f"dispatch settled: {reply_op} posted"
        if reply["state"] == "needs-human":
            return "needs-human", f"{reply_op} needs-human: {reply['detail']}"
        return "waiting", f"waiting for {reply_op} publication ({reply['state']})"
    nudge = store.run(nudge_id)
    if nudge is not None and nudge["state"] not in ("settled", "closed", "needs-human"):
        return "waiting", f"delivery nudge {nudge['state']}: {nudge['detail']}"
    if pickup_reply(store, github, task_root, owner_id, key, target=target_issue):
        return "waiting", f"dispatch settled: {reply_op} picked up; awaiting publication"
    if nudge is None:
        if owner_task["origin_id"] and owner_task["origin_id"] != (existing["origin_id"] or key):
            return "needs-human", "Owner generation changed before delivery"
        if owner_task["state"] == "open" and waiting_on_children(store, key, owner_task):
            return "waiting", "delegated work or its Owner callback is still pending"
        if owner_task["state"] == "parked":
            return "waiting", "Owner parked; waiting to resume delivery check"
        origin = store.origin(owner_id)
        if owner_task["state"] == "open" and origin and origin["session_id"]:
            nudge_prompt = controller._owner_post_instruction(owner_id, key, target=target_issue, reply_only=True)
            try:
                controller.dispatch(owner_id, nudge_id, nudge_prompt, expected_origin_id=origin["id"])
            except sqlite3.IntegrityError:
                return "waiting", f"waiting for Owner session to reserve {nudge_id}"
            return "waiting", f"delivery nudge reserved: {nudge_id}"
        result = (("waiting", "waiting for Owner session to reserve delivery nudge") if owner_task["state"] == "open"
                  else ("needs-human", f"settled without {reply_op}; Owner not open"))
        message = f"本轮运行已结束但未产出答复（run `{key}`），当前 Owner 不可自动提醒，请人工查看或回复以重试。"
    else:
        result = "needs-human", f"settled without {reply_op} after {nudge_id} ({nudge['state']})"
        message = f"本轮运行已结束但仍未产出可验证答复（run `{key}` / `{nudge_id}`），请回复以重试或人工查看。"
    if owner_task["state"] != "closed":
        notice(store, github, f"sys-noreply-{key}", owner_id, target_issue, message)
    return result
