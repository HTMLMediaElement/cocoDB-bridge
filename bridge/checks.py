"""纯脚本入口校验：派发归属、会话类型与模型、发言内容。

规则来自 global/agent-roles.json 与仓库规范；这里只做判定，不发评论、不改 Project。
"""

import json
import os
from pathlib import Path
import re

BACKENDS = ("claude", "codex", "dsh", "cursor")
# 与 sa-prod/AGENTS.md 一致：会话内子会话必须无人值守，不因后端不同而放宽。
# dsh 由 HAPI 拒绝任何显式 permissionMode，只有省略该字段才是无人值守运行。
UNATTENDED = {"codex": "yolo", "claude": "bypassPermissions"}
NO_PERMISSION_MODE = ("dsh",)
CHINESE = re.compile(r"[\u3400-\u9fff]")
# 内部阶段代号：P0-a、W3-a、B′-2、P2-A2d 这类编号。
CODENAME = re.compile(r"(?<![A-Za-z0-9])(?:[PWB]\d+(?:-[A-Za-z0-9]+)+|A\d+[a-z])(?![A-Za-z0-9])")
SHORT_LIMIT = 255


def registry_file():
    return Path(os.environ.get("COCODB_AGENT_ROLES",
                               "~/agentsdb/global/agent-roles.json")).expanduser()


def registry():
    try:
        data = json.loads(registry_file().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise ValueError(f"无法读取角色登记表 {registry_file()}，已拒绝派发") from None
    if not isinstance(data, dict) or not isinstance(data.get("models"), dict):
        raise ValueError("角色登记表缺少 models，已拒绝派发")
    return data


def available(data):
    return sorted(f"{key}：{item.get('backend')}/{item.get('model') or item.get('model_preset')}"
                  for key, item in data["models"].items() if isinstance(item, dict))


def models_for(data, agent):
    return [key for key, item in data["models"].items()
            if isinstance(item, dict) and item.get("backend") == agent]


def known_backend(agent):
    data = registry()
    if agent not in {item.get("backend") for item in data["models"].values() if isinstance(item, dict)}:
        raise ValueError(f"会话类型 {agent} 不在角色登记表中；可用：{', '.join(available(data))}")
    return data


def check_model(agent, model):
    """模型必须属于该会话类型的已登记条目；否则拒绝并给出可选列表。"""
    data = registry()
    keys = models_for(data, agent)
    allowed = [data["models"][key].get("model") or data["models"][key].get("model_preset")
               for key in keys]
    if model in keys or model in allowed:
        return True
    shown = ", ".join(f"{key}={data['models'][key].get('model') or data['models'][key].get('model_preset')}"
                      for key in keys) or "无"
    raise ValueError(f"会话类型 {agent} 不支持模型 {model}；可用：{shown}；"
                     f"全部登记：{', '.join(available(data))}")


def check_permission(agent, permission_mode):
    if agent in NO_PERMISSION_MODE:
        if permission_mode not in (None, "", "bypass"):
            raise ValueError(f"{agent} 执行会话由 HAPI 管理权限模式，不能显式传 "
                             f"{permission_mode}；请省略 --permission-mode")
        return
    forced = UNATTENDED.get(agent)
    if forced and permission_mode != forced:
        raise ValueError(f"{agent} 执行会话必须使用 {forced}（无人值守），收到 {permission_mode}")


def parent_ref(task_ref):
    match = re.fullmatch(r"([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)#([1-9][0-9]*)", task_ref)
    if not match:
        raise ValueError("--task 必须是工作项登记的父 Issue，如 OWNER/NAME#7")
    return match[1], int(match[2])


def check_slot(path, task_ref, work_item_id):
    """task_ref 必须是工作项登记时的父 Issue，且工作项 ID 与登记一致。"""
    from bridge import journal

    repo, parent = parent_ref(task_ref)
    item = re.fullmatch(r"issue:([1-9][0-9]*)", work_item_id)
    if not item:
        raise ValueError("--work-item 必须是工作项登记的子 Issue，如 issue:12")
    with journal.connect(path) as conn:
        rows = [dict(row) for row in conn.execute(
            "SELECT task_ref,work_item_id,issue_number FROM work_items WHERE task_ref LIKE ?",
            (f"{repo}#%",))]
    if not rows:
        raise ValueError(f"{task_ref} 没有登记任何工作项，请先用 work-item create")
    matched = [row for row in rows if row["task_ref"] == task_ref and row["work_item_id"] == work_item_id]
    if matched:
        return
    owner = [row for row in rows if row["work_item_id"] == work_item_id]
    if owner:
        raise ValueError(f"{work_item_id} 登记在父 Issue {owner[0]['task_ref']}，"
                         f"不是 {task_ref}；请改用登记的父 Issue")
    known = sorted(row["work_item_id"] for row in rows if row["work_item_id"])
    raise ValueError(f"{work_item_id} 不是 {task_ref} 登记的工作项；已登记：{', '.join(known)}")


def dispatch_check(path, task_ref, work_item_id, agent, model, permission_mode):
    """入口校验组合；任何一项不通过都整体拒绝，不产生任何派发副作用。"""
    check_slot(path, task_ref, work_item_id)
    check_model(agent, model)
    check_permission(agent, permission_mode)


def check_text(text, limit=None, chinese=True):
    """发言入口校验：中文必填、不得含内部阶段代号；返回拒绝原因。

    会话名称与标题是内部标签，只校验代号与长度，不强制中文。
    """
    text = text or ""
    if chinese and not CHINESE.search(text):
        return "发言必须包含中文"
    found = sorted(set(CODENAME.findall(text)))
    if found:
        return "发言含内部阶段代号 " + "、".join(found[:5]) + "；请用清楚的工作名称"
    if limit and len(text.encode("utf-16-le")) // 2 > limit:
        return f"发言超过 {limit} 个 UTF-16 单元上限"
    return None
