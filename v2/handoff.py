"""Mechanical Owner delivery checks, notices and child callbacks."""
from difflib import SequenceMatcher
from pathlib import Path

from .advisor.routing import native_answer

import hashlib
import logging
import re
import sqlite3

from .github_sync import OP_MARKER, USAGE_MARKER
from .task_context import inside, task_directory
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


def _deliver_callback(controller, root, cb_id, prompt):
    if root is None or root["state"] != "open":
        return
    origin = controller.store.origin(root["id"])
    if not origin or not origin["session_id"] or controller.store.run(cb_id) is not None:
        return
    try:
        controller.dispatch(root["id"], cb_id, prompt)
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
    def sample(value):
        value = " ".join(value.split()).encode("utf-8")
        return value[:4096] + value[-2048:]
    for path in sorted(folder.glob("*.md")):
        if path.name.startswith(("remit", "ack", "reply")):
            continue
        inside(folder, path)
        if not path.is_file() or path.stat().st_mtime <= dispatched or not path.stat().st_size:
            continue
        authored = path.read_text(encoding="utf-8")
        if not has_content(authored):
            continue
        if ((path.stat().st_size > 500 and (len(text.encode("utf-8")) < 500 or path.name in text))
                or SequenceMatcher(None, sample(authored), sample(text)).ratio() >= 0.75):
            return str(path)
    try:
        with result.open("x", encoding="utf-8") as out:
            out.write(text + "\n")
    except FileExistsError:
        pass
    return str(result)


def reconcile_callbacks(controller):
    """Return terminal child evidence to the bound Owner, without a GitHub input event."""
    store = controller.store
    for run in store.runs():
        try:
            if run["state"] not in ("settled", "needs-human"):
                continue
            task = store.task(run["task_id"])
            if (task is None or task["parent_id"] is None or task["state"] == "closed"
                    or task["kind"] == "advisor"):
                continue
            root = store.task(task["parent_id"])
            cb_id = "cb-" + hashlib.sha256(run["id"].encode()).hexdigest()[:32]
            metadata = task["metadata"]
            if not isinstance(metadata, dict):
                raise TypeError("callback child metadata must be an object")
            if store.run(cb_id) is not None:
                continue
            delivery = harvest_result(run, metadata)
            posts = "\n".join(f"- op={post['op']} state={post['state']} "
                              f"comment_id={post['comment_id']} target={post['target']}"
                              for post in store.posts() if post["task_id"] == task["id"])
            prompt = ("子 Issue 运行终态回流：\n"
                      f"child: {task['id']}\nkind: {task['kind']}\ntitle: {task['title']}\n"
                      f"run_id: {run['id']}\nstate: {run['state']}\n"
                      f"detail: {run['detail'] or '无'}\noutbound_posts:\n{posts or '无'}\n"
                      f"task_directory: {metadata.get('task_directory') or '无'}\n"
                      f"delivery_path: {delivery or '无'}\n"
                      "只做机械核对、原样转发结论并汇总进展，不自行研判或操作。")
            _deliver_callback(controller, root, cb_id, prompt)
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
            LOG.warning("callback reconciliation skipped: %s", exc)

    for record in store.child_ops():
        try:
            if record["state"] != "needs-human":
                continue
            req = record.get("request") or {}
            if not isinstance(req, dict):
                raise TypeError("child operation request must be an object")
            parent = req.get("parent")
            if not isinstance(parent, str) or not parent:
                raise ValueError("child operation parent is missing or invalid")
            root = store.task(parent)
            if root is None:
                continue
            cb_id = "cb-" + hashlib.sha256(f"child-op:{record['op']}".encode()).hexdigest()[:32]
            dispatch = req.get("dispatch") or {}
            if not isinstance(dispatch, dict):
                raise TypeError("child operation dispatch must be an object")
            metadata = root["metadata"]
            if not isinstance(metadata, dict):
                raise TypeError("callback root metadata must be an object")
            prompt = ("子 Issue 建派异常回流：\n"
                      f"op: {record['op']}\nkind: {req.get('kind')}\n"
                      f"child: {record.get('child') or req.get('child') or '未创建'}\n"
                      f"title: {req.get('title') or '无'}\n"
                      f"run_id: {dispatch.get('run_id') or '无'}\n"
                      f"state: needs-human\ndetail: {record.get('detail') or '无'}\n"
                      f"task_directory: {metadata.get('task_directory') or '无'}\n"
                      "只做机械核对、原样转发结论并汇总进展，不自行研判或操作。")
            _deliver_callback(controller, root, cb_id, prompt)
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
        if owner_task["state"] == "parked":
            return "waiting", "Owner parked; waiting to resume delivery check"
        origin = store.origin(owner_id)
        if owner_task["state"] == "open" and origin and origin["session_id"]:
            nudge_prompt = controller._owner_post_instruction(owner_id, key, target=target_issue, reply_only=True)
            try:
                controller.dispatch(owner_id, nudge_id, nudge_prompt)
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
