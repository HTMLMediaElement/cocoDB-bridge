"""Mechanical Owner delivery checks and notices."""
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
