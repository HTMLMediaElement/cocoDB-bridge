"""Read-only Atlassian role: dispatch a HAPI dsh (V4.1 Flash) reader and report back.

The SuperAgent never calls Jira or Confluence itself. `atlassian-read` prepares a
fixed read-only remit, dispatches one dsh executor that loads the `amd-atlassian`
skill, and registers the Chinese summary it writes on the target Issue.

Read-only is enforced twice: the prompt forbids every online write, and the role
runs `bin/cocodb-bridge-sa atlassian-check`, which inspects this journal — any
operation running in the same work directory with a write-capable agent
(codex/claude, whose shells could call `amd-atlassian submit`) closes the gate.
The reader never runs in a read-only sandbox: refreshing an expired access token
writes `~/.mcporter/credentials.json` and the wrapper's `npm exec` needs a
writable home.
"""

from pathlib import Path
import json
import os
import re
import time
import uuid

from bridge import hapi
from bridge import issue_tree
from bridge import journal

# The role is always dsh on DeepSeek V4.1 Flash; the model is the one HAPI
# resolves from the provider definitions, so no caller selects another family.
AGENT = "dsh"
MODEL = '["amdai-deepseek-v4.1-flash","DeepSeek-V4.1-Flash"]'
MODEL_LABEL = "DeepSeek V4.1 Flash"
# dsh refuses every permissionMode, so it is dispatched without one.
PERMISSION_MODE = "default"
SITES = {
    "amd": {"url": "https://amd.atlassian.net", "profile": "amd-atlassian"},
    "amdhub": {"url": "https://amd-hub.atlassian.net", "profile": "amd-hub-atlassian"},
}
SITE_ALIASES = {"amdhub": "amdhub", "amd-hub": "amdhub", "amd": "amd"}
OBJECT_KINDS = {"jira": "getJiraIssue", "page": "getConfluencePage"}
REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
SAFE_DIRECTORY = re.compile(r"/[A-Za-z0-9_.\/-]+")
KEYS = {"jira": re.compile(r"[A-Z][A-Za-z0-9_]*-[0-9]+"),
        "page": re.compile(r"[A-Za-z0-9_.:-]{1,120}")}
BRIEF_LIMIT = 2500
KEY_LIMIT = 2
# The remit is fixed text: a caller supplies the site, the object and the keys,
# never new instructions. It stays under the 2500-character worker prompt budget,
# leaving room for the execution notice appended by bin/cocodb-bridge-sa.
REMIT_HEAD = """# Atlassian 只读读取角色（{label}）

你是本工单专用的 Atlassian 只读读取执行者（HAPI dsh 会话，{label}）。
目标：{issue_url}（{item}）；只读站点 {site}：{site_url}（profile {profile}）。
要读的对象：{objects}

## 第一步：闸门
先执行一次（只读）：`{gate}`
退出码不是 0 就停止：同一台机器上可能有正在执行的、具写权限的会话，此时不做任何在线读取，只在会话回复里写明被闸门拒绝。

## 第二步：确认站点与客户端
用 $amd-atlassian skill（`skills/amd-atlassian/SKILL.md`），只经 `scripts/amd-atlassian --site {site}` 访问。
先跑 `scripts/amd-atlassian --site {site} status`（不启动 OAuth）。token 过期照常写 `~/.mcporter/credentials.json`；不要重置或登出该 profile。

包装器已知问题（不是凭据问题，别因此 `auth`/`logout`）：`npm exec` 报 `EROFS`（`~/.npm/_cacache` 只读）时，用 `~/.npm/_npx` 中同版本 mcporter 配同一 `--config` 执行；`call` 报 `401 invalid_token` 而 `status` 正常时，用同版本 mcporter 且不加 `--no-oauth`。只换调用方式，工具、参数、站点、profile 不变；仍失败如实报告，不要自己加 `Authorization` 头或绕过 allowlist。

## 第三步：读取
`cloudId` 已与本站点对齐，不要换另一个站点的 UUID：
{commands}
核对返回确为该对象。报错如实写错误码与说明，不换站点重试，不用搜索近似替代精确读取；不读无关对象、项目或他人数据。

## 只读边界（硬性）
- 只用上述只读工具，保留 `updateHistory:false`。
- 不做任何在线写：不评论、不改状态、不建/改/移/删对象、不上传附件、不提交页面，也不运行 `submit`、`auth`、`logout`。本角色不做在线写入，逐条确认也不在本角色内发生。
- 不读取或输出任何凭据、token、cookie、授权头、回调地址；摘录原文遇到一并略去。

## 结果写入
{write_instructions}

写完后用一段中文回复：读了哪些对象、成功几个、失败几个、最重要 3 条发现。不要重复整篇摘要。
"""

GITHUB_WRITE = """把摘要全文写入 `{summary_path}`，然后只执行一次：
`{bridge} task-message --repo {repo} --issue {issue} --role worker --kind discussion --operation-id {operation} --body-file {summary_path}`
只用这个入口发言：不调用 gh、不自己拼评论、不在其他 Issue 发言。命令报错就停，把错误原文写进会话回复，不换通道重试。"""

AWAIT_WRITE = """本工作项没有 GitHub 回写权限：不发评论、不用 gh，直接把摘要写在会话回复里（按下面格式）。"""

SUMMARY_FORMAT = """## 摘要格式（{label} · 只读）
每个对象一段：`KEY 标题` / 状态与关键字段 / 最新实质进展或结论（注明时间）/ 工具返回原值的链接。失败对象单列错误码与说明，不凭印象补内容。结尾一句：未做任何在线写入。"""


def site(value):
    """Map a caller's site selector, refusing anything that is not a known site."""
    key = SITE_ALIASES.get((value or "").strip().lower())
    if key is None:
        raise ValueError("站点只能是 amd 或 amdhub")
    return key, SITES[key]


def objects(kind, keys):
    """Return [(kind, key)]; keys are the only caller-supplied content of the remit."""
    kind = (kind or "jira").strip().lower()
    if kind not in OBJECT_KINDS:
        raise ValueError("对象类型只能是 jira 或 page")
    cleaned = [item.strip() for item in (keys or []) if item and item.strip()]
    if not cleaned:
        raise ValueError("至少给一个对象编号（--key，可重复）")
    if len(cleaned) > KEY_LIMIT:
        # The remit carries one full call per object plus the standing read-only
        # guidance, and shares a 2500-character budget with the execution notice;
        # two is what fits with room to spare.
        raise ValueError(f"一次最多读取 {KEY_LIMIT} 个对象；更多对象请分批再派一次")
    for item in cleaned:
        if not KEYS[kind].fullmatch(item):
            raise ValueError(f"对象编号格式不合法：{item}")
    return [(kind, item) for item in cleaned]


def command(kind, key, site_key, site_url):
    """One exact read-only call, printed into the remit for the executor to run."""
    tool = OBJECT_KINDS[kind]
    arguments = {"cloudId": site_url}
    arguments["issueIdOrKey" if kind == "jira" else "pageId"] = key
    if kind == "jira":
        # fields keeps the answer small; updateHistory:false keeps even the read
        # from touching the issue's own "recently viewed" history.
        arguments.update(fields=["summary", "status", "assignee", "updated", "description"],
                         updateHistory=False)
    calls = f"scripts/amd-atlassian --site {site_key} call {tool}"
    return f"{calls} --args '{json.dumps(arguments, ensure_ascii=False)}'"


def check_command(directory, machine, bridge=None):
    """The gate the reader must run, in read-only mode, before its first read."""
    bridge = bridge or str(Path(__file__).resolve().parents[1] / "bin" / "cocodb-bridge-sa")
    return f"{bridge} atlassian-check --dir {directory} --machine {machine}"


def build_prompt(keys, selected, site_key, issue, repo, summary_path, bridge,
                 operation_id, directory, machine, github=True):
    """The fixed remit. Only the site, the object keys and the target Issue vary."""
    uses = sorted({command(item_kind, item_key, site_key, selected["url"])
                   for item_kind, item_key in keys})
    commands = "\n".join(f"- {use}" for use in uses)
    listed = ", ".join(key for _, key in keys)
    write = (GITHUB_WRITE if github else AWAIT_WRITE).format(
        summary_path=summary_path, bridge=bridge, repo=repo, issue=issue,
        operation=operation_id)
    gate_line = check_command(directory, machine, bridge)
    body = REMIT_HEAD.format(
        label=MODEL_LABEL, issue_url=issue_url(repo, issue), item=f"issue:{issue}",
        site=site_key, site_url=selected["url"], profile=selected["profile"],
        objects=listed, commands=commands, gate=gate_line,
        write_instructions=f"{write}\n\n" + SUMMARY_FORMAT.format(
            label=MODEL_LABEL, site=site_key, objects=listed))
    # The gate line is checked against the fixed budget like any other remit line.
    if len(body) > BRIEF_LIMIT:
        raise ValueError(f"只读 remit 超长：{len(body)} 字，上限 {BRIEF_LIMIT} 字"
                         "（对象过多时请减少 --key 后分批派发）")
    return body


def issue_url(repo, issue):
    return f"https://github.com/{repo}/issues/{int(issue)}"


def directory_for(root, repo, issue, dispatch_id):
    """Each dispatch gets its own directory, so a stale worker cannot overwrite it."""
    base = Path(root or Path(__file__).resolve().parents[1])
    return base / "state" / "atlassian" / f"{repo.rsplit('/', 1)[-1]}-{issue}-{dispatch_id}"


def prepare(path, repo, issue, kind, keys, site_value, machine, directory,
            root=None, github=True, bridge=None):
    """Write the fixed remit; nothing is dispatched and nothing goes to HAPI here.

    `keys` is the only caller-supplied text: the site, the object type and the
    object keys. Directory and operation ID are decided by this command.
    """
    if not REPOSITORY.fullmatch(repo or ""):
        raise ValueError("repo must be OWNER/NAME")
    if not isinstance(issue, int) or isinstance(issue, bool) or issue <= 0:
        raise ValueError("issue must be a positive integer")
    if not machine or not str(machine).strip():
        raise ValueError("machine is required")
    if directory and not SAFE_DIRECTORY.fullmatch(str(directory)):
        raise ValueError("dir must be an absolute path")
    site_key, selected = site(site_value)
    wanted = objects(kind, keys)
    dispatch_id = uuid.uuid4().hex[:12]
    target = Path(directory) if directory else directory_for(root, repo, issue, dispatch_id)
    target.mkdir(parents=True, exist_ok=True)
    operation_id = "atlassian-" + dispatch_id
    bridge = bridge or str(Path(__file__).resolve().parents[1] / "bin" / "cocodb-bridge-sa")
    prompt = build_prompt(wanted, selected, site_key, issue, repo,
                          target / "summary.md", bridge, operation_id, target, machine, github)
    prompt_file = target / "remit.md"
    prompt_file.write_text(prompt, encoding="utf-8")
    return {"status": "planned", "site": site_key, "site_url": selected["url"],
            "profile": selected["profile"], "objects": [key for _, key in wanted],
            "kind": wanted[0][0], "machine": machine, "directory": str(target),
            "prompt_file": str(prompt_file), "summary_file": str(target / "summary.md"),
            "operation_id": operation_id, "prompt_chars": len(prompt),
            "check_command": check_command(target, machine, bridge)}


# ---- dispatch --------------------------------------------------------------

BRIDGE = "cocodb-bridge-atlassian"


def role_keys(repo, issue):
    """Journal slot (task, work item) of this role's reader for one Issue.

    One live reader per target Issue, the same slot shape `review` uses for its
    own dispatches. A second request while a reader is live attaches to that
    operation instead of spawning again (`journal.start_operation`).
    """
    task = issue_tree.task_ref(repo, issue)
    return task, f"atlassian:{issue}"


def dispatch(path, repo, issue, prepared, client, contract_revision, session_name=None):
    """Start the reader in a HAPI dsh session and hand it the prepared remit."""
    for name, value in (("directory", prepared.get("directory")),
                        ("prompt-file", prepared.get("prompt_file")),
                        ("machine", prepared.get("machine"))):
        if not value:
            raise ValueError(f"{name} is required; prepare the remit first")
    task, item = role_keys(repo, issue)
    result = hapi.dispatch(path, task, item, prepared["machine"], AGENT, MODEL,
        PERMISSION_MODE, prepared["directory"], prepared["prompt_file"],
        contract_revision, "worker", client, session_name_override=session_name)
    # The gate reads this record to know which live operation is the reader itself;
    # without it the reader would refuse its own session.
    write_record(prepared["directory"], {
        "operation_id": result["operation_id"], "task_ref": task, "work_item_id": item,
        "machine": prepared["machine"], "site": prepared["site"],
        "objects": prepared["objects"]})
    result["role"] = BRIDGE
    result["site"] = prepared["site"]
    return result


def session_name(repo, issue, site_key, objects):
    return f"[{repo.rsplit('/', 1)[-1]}#{issue}] Atlassian 只读读取：{site_key} " \
           f"{','.join(objects)}"[:255]


def status(path, repo=None, issue=None):
    """Read-only view of this role's readers, newest first.

    A reader is recognised by its slot (`atlassian:<issue>`): operations keep no
    role column, so the slot is what distinguishes it from an Issue or review
    dispatch. Nothing is written.
    """
    with journal.connect(path) as conn:
        rows = conn.execute(
            "SELECT operation_id, task_ref, work_item_id, state, machine_id, "
            "hapi_session_id, hapi_url, last_error, created_at FROM operations "
            "ORDER BY created_at DESC").fetchall()
    result = []
    for row in rows:
        item = dict(row)
        if not re.fullmatch(r"atlassian:[1-9][0-9]*", item["work_item_id"] or ""):
            continue
        if repo and issue and item["task_ref"] != issue_tree.task_ref(repo, issue):
            continue
        if repo and not issue and not item["task_ref"].startswith(repo + "#"):
            continue
        item["alert"] = hapi.alert(item)
        result.append(item)
    return result




# ---- write gate ------------------------------------------------------------

# Only dsh sessions are trusted beside a reader: mcporter keeps a write grant on the
# same OAuth profile, so a codex/claude shell could perform the online write in the
# reader's place. The journal records neither an agent nor a directory for a worker,
# so the gate is scoped by directory: `prepare` gives every dispatch its own, and a
# reader records which one it owns (`operation.json`). A worker of another ticket
# cannot be in it, and a sibling reader owns a different one.
REVIEW_SLOT = re.compile(r"review:[1-9][0-9]*:r[0-9]+:[0-9a-f]+")
READER_SLOT = re.compile(r"atlassian:[1-9][0-9]*")


def trusted(operation):
    """An operation this journal can prove is a read-only dsh session.

    Anything else may be a codex or claude shell that could call
    `amd-atlassian submit`, so it is not trusted. Fail-closed is the point: a false
    block only delays a read, while a false pass allows an online write.
    """
    item = operation.get("work_item_id") or ""
    return READER_SLOT.fullmatch(item) is not None or REVIEW_SLOT.fullmatch(item) is not None


def dispatch_record(directory):
    """Where a reader records its operation, its directory and its neighbours."""
    return Path(directory) / "operation.json"


def write_record(directory, values):
    record = dispatch_record(directory)
    record.write_text(json.dumps(values, ensure_ascii=False), encoding="utf-8")
    return record


def latest_attempt(path, work_item_id, task_ref):
    """The newest operation of this reader's slot, so a retry keeps the gate open."""
    if not work_item_id or not task_ref:
        return None
    try:
        return journal.latest_operation(path, hapi.slot_id(task_ref, work_item_id))
    except Exception:
        return None


def thinking(client, hapi_session_id):
    """Whether a HAPI session is executing right now; unknown counts as executing."""
    if not hapi_session_id:
        return True
    try:
        session = client.get(hapi.session_path(hapi_session_id)).get("session") or {}
    except Exception:
        return True
    return session.get("thinking") is not False


def gate(path, directory, machine=None, client=None):
    """Open only when no write-capable session is executing beside the reader.

    Read-only is not a promise a prompt can keep: the OAuth profile carries write
    scopes, and a codex/claude shell could call `amd-atlassian submit`. The journal
    cannot say where a worker runs or which agent it uses, so the gate asks HAPI
    the one question it can answer — is that session executing now — and closes on
    anything it cannot classify. An idle session is not writing, so it does not
    hold the read hostage; a session this role cannot prove read-only and that is
    executing does.
    """
    if not directory:
        raise ValueError("atlassian-check 需要 --dir（读取角色的工作目录）")
    wanted = os.path.realpath(str(directory))
    try:
        own = json.loads(dispatch_record(wanted).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        own = {}
    if not own.get("operation_id"):
        raise ValueError("本目录没有 operation.json：请用 atlassian-read 派发后再读取")
    latest = latest_attempt(path, own.get("work_item_id"), own.get("task_ref"))
    if latest:
        own = {**own, "operation_id": latest["operation_id"]}
    client = client or hapi.Client()
    live, blocking = 0, []
    for op in hapi.operations(path, live=True):
        if op["state"] not in journal.LIVE_STATES:
            continue
        if machine and op["machine_id"] != machine:
            continue
        if op["operation_id"] == own["operation_id"]:
            continue
        if trusted(op):
            continue
        if not thinking(client, op["hapi_session_id"]):
            continue
        live += 1
        blocking.append({"operation_id": op["operation_id"], "state": op["state"],
                         "work_item": op["work_item_id"]})
    return {"status": "closed" if blocking else "open", "dir": wanted, "machine": machine,
            "operation": own["operation_id"], "executing": live, "blocking": blocking}
