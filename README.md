# cocodb bridge hold gate

This local gate parks Claude Code sessions bound as `managed` to a task and work item.
It records held user prompts in SQLite before blocking them. Other modes and unknown
sessions pass through. It does not start HAPI or Claude.

Set `COCODB_JOURNAL` to a writable SQLite path. Control it with:

```sh
bin/cocodb-bridge bind CLAUDE_NATIVE_SESSION_ID TASK_REF WORK_ITEM_ID --mode managed
bin/cocodb-bridge park TASK_REF WORK_ITEM_ID CONTROL_SEQ SOURCE_EVENT_ID
bin/cocodb-bridge held-inputs
bin/cocodb-bridge continue TASK_REF WORK_ITEM_ID NEXT_CONTROL_SEQ SOURCE_EVENT_ID
bin/cocodb-bridge status
bin/cocodb-bridge unbind CLAUDE_NATIVE_SESSION_ID
```

`bind` uses Claude's native `session_id`, including when a caller knows a separate
HAPI session ID. Owner handover: each work item keeps a monotonic owner epoch
(`owner_epochs`, shown by `status`). `bind --owner-epoch N` with N above the current
epoch is a handover; below it is a stale dispatch and is refused. Without
`--owner-epoch` the binding inherits the current epoch (0 for a new work item). A
managed binding whose epoch is below the current one is no longer the managed
session: the hold gate neither blocks nor records its input, and park/continue of the
work item no longer apply to it (unbinding the new owner does not revive it). HAPI
spawn inherits the current epoch; `bind-native` keeps the epoch of the operation's
original HAPI binding, so an operation dispatched before a handover is refused.
Repeated identical controls are idempotent; older or conflicting sequence numbers fail.
`held-inputs` lists retained entries; this version has no processed flag. A managed
session marker beside the journal preserves fail-closed behavior if SQLite is unreadable.
Use `COCODB_READONLY_TOOLS` (comma-separated exact MCP tool names) for read-only MCP tools.

`bin/cocodb-claude-wrapper` appends `--settings bridge/settings/hold-hooks.json` and
execs `COCODB_UPSTREAM_CLAUDE` (default `/home/cclt/.local/bin/claude-hapi-wrapper`).
The settings only add `UserPromptSubmit` and `PreToolUse` command hooks. P0-a found
HAPI's settings use `SessionStart` and `PreCompact`, so these event arrays do not
conflict. The upstream wrapper replaces, rather than appends, arrays for the same
event; adding another hook to either event needs explicit array composition.

Hook protocol assumptions: Claude Code documentation defines command-hook JSON
input fields `hook_event_name`, `session_id`, `prompt`, `tool_name`, `tool_input`,
and `cwd`; `UserPromptSubmit` blocking uses JSON `decision: block` plus `reason`,
and `PreToolUse` denial uses `hookSpecificOutput` with `hookEventName`,
`permissionDecision: deny`, and `permissionDecisionReason`. P0-c must confirm the
actual hooks fire and reject in the HAPI stream-JSON/steer path, including retries.

Known residuals: Web Terminal, already running shells/background jobs, and
non-Claude flavors are outside these hooks. If SQLite cannot record a held prompt,
the gate blocks and reports the failure on stderr; that prompt is not durable.

## GitHub task tree and results

Set `COCODB_JOURNAL` and `COCODB_HMAC_KEY_FILE`; GitHub commands use `COCODB_GH`
(default `gh-cocodb-agent`). `publish-md --push` pushes to `origin/main`.

```sh
bin/cocodb-bridge work-item create --repo OWNER/NAME --parent 7 --key plan --title Plan --body-file brief.md --role owner --project VM_dev
bin/cocodb-bridge work-item list --task 'OWNER/NAME#7'
bin/cocodb-bridge project-execution --org OWNER --project 3 --repo OWNER/NAME --issue 12 --hold true --active-turn turn-9
bin/cocodb-bridge verify-execution --text "$EXECUTION_TEXT"
bin/cocodb-bridge publish-md --results-repo /path/to/results --task 'OWNER/NAME#7' --work-item issue:12 --file result.md --message 'Publish result'
```

Every outbound body (`task-message`, `resign`, `work-item create`) is guarded before
signing: a bare absolute URL not already in a Markdown link, an autolink, a code span
or a fenced block is rewritten as `<URL>`, so GitHub's auto-link cannot swallow the
Chinese text or full-width punctuation that follows it. To audit existing content
(including a remote comment such as `repos/OWNER/NAME/issues/comments/ID`):

```sh
bin/cocodb-bridge check-links --repo OWNER/NAME --comment-id ID   # exit 1 if any
bin/cocodb-bridge check-links --repo OWNER/NAME --issue 44
```

The work item command records intent before creating an Issue. An uncertain create
returns `unknown`; rerun to reconcile by signed marker. `--project` names the
AGENTSDB project the Owner judged for this task: the bridge only checks that
`projects/<project>/tasks/active/` exists in the vault (a missing project is
refused before any Issue or journal write) and then creates the single task
directory `projects/<project>/tasks/active/task-<slug>-i<parent>/README.md`
through obsidian-mcp-guard (`scripts/obsidian_mcp_guard_launch.py`, MCP stdio;
the vault file is never written directly). Only that directory is committed
(`git commit --only`) and `sync/agentsdb_sync.py --if-changed` brings it into
cocoDB. An existing directory is adopted, never rewritten, and a later
`work-item create` keeps the same directory. `publish-md` then adds the result
link to the note's `## 成果链接` section. Without `--project` the GitHub work
item is created exactly as before and no vault task directory is made. Project execution reads
the work item's journal control state and updates only the Execution text field.
`publish-md` commits only `results/<task>/<work_item>.md` and records
`git:<sha>:<path>` evidence. Set `COCODB_RESULTS_REPO` to default the repository
and enable push; the sync pipeline retains `results/` across snapshots.
After a successful `publish-md` push or a terminal `result`, the bridge runs
`python3 sync/agentsdb_sync.py --if-changed` and includes its report in `sync`.
Set `COCODB_SYNC_ON_FINISH=0` to disable this trigger. Sync failure is reported
without changing the bridge command's success. The sync cursor is
`state/last_sync_sha`; initialize it from the already pushed vault SHA with
`printf '%s\n' 881023985a29c63ff253898dfedc372b42de96c3 > state/last_sync_sha`
before enabling the trigger. This initialization does not push.
Set `EXECUTION_TEXT` to the `text` value returned by `project-execution` to verify it.

Run `python3 -m unittest discover -s tests -v` to verify the local contract.

Poll human control comments on an Issue with `cocodb-bridge poll-commands --repo
OWNER/NAME --issue N --task T --work-item W [--hold-file F] [--handoff issue|hapi
--operation-id ID]`. Set `COCODB_HUMAN` for the authorized login. `--hold-file`
defaults to `COCODB_SA_HOLD_FILE`; park and continue update its `held_tickets`
array from SA markers in the Issue. The journal tracks each processed comment.
Continue can deliver held inputs through the selected handoff channel.

SA 原生执行完成后，负责人通过 bridge 在父 Issue 发布签名简报：

```sh
bin/cocodb-bridge task-message --repo OWNER/NAME --issue 7 \
  --role owner --kind brief --body-file /path/result-brief.md
```

设置 `COCODB_PROJECT_ORG` 和 `COCODB_PROJECT_NUMBER` 后，简报发送成功会立即
按 journal 重算父 Issue 的 Project：无活跃 operation、未暂停且未超过停滞期限时，
`Status=In Progress`、`WaitingOn=人类`、`NextAction=审阅成果`。
`messages_out` 中已确认的 `owner/brief` 评论就是成果登记记录；不要求 HAPI
operation，也不要求已创建子工作项。`poll-commands` 和 `sweep` 会据此覆盖 Project
的旧值或人工修改，包括 `NextAction`。发送结果为 `unknown` 时不视为已交付；
使用原正文重试，或经 `reconcile-comment` 确认后由 poll/sweep 重算。
其他角色或 `discussion` 评论不触发成果登记；暂停与活跃 Worker 的优先级保持不变。
HAPI 的 `dispatch` / `result` 登记接口不变。

## HAPI adapter (two-step dispatch)

Set `COCODB_JOURNAL`, `HAPI_PUBLIC_URL`, and `HAPI_ACCESS_TOKEN` (or
`CLI_API_TOKEN`). The token is exchanged at `/api/auth`; it is never stored.

```sh
bin/cocodb-bridge dispatch --task T --work-item W --machine MACHINE_ID \
  --agent claude --model MODEL --permission-mode bypassPermissions \
  --dir /absolute/workdir --prompt-file /path/prompt.txt \
  --contract-revision REVISION --role code
bin/cocodb-bridge adopt --hapi-session SESSION_ID --task T --work-item W
bin/cocodb-bridge operation OPERATION_ID
bin/cocodb-bridge reconcile OPERATION_ID
bin/cocodb-bridge redeliver OPERATION_ID --prompt-file /path/prompt.txt
bin/cocodb-bridge bind-native OPERATION_ID CLAUDE_NATIVE_SESSION_ID
```

The stable slot is `(task, work-item)`. A live operation attaches across role/model
changes; no second spawn occurs. `intent → spawning → delivering → running` is the
success path. Spawn network uncertainty becomes `spawn_unknown`; delivery uncertainty
becomes `delivery_unknown`. `reconcile` only queries HAPI and retains unknown if it
cannot prove delivery. `redeliver` explicitly resends the same localId after a
delivery timeout. A terminal `spawn_failed` or `delivery_failed` requires `retry
OPERATION_ID` with the same dispatch options except task, work-item, and machine;
retry creates a successor attempt. `bind-native` replaces the temporary HAPI-ID
binding after the caller learns Claude's native session ID.
`--dir` must be an absolute path on the HAPI machine (the Owner prepares the
worktree there before dispatch); relative paths are rejected before journaling.

派发失败告警与可观测性：`dispatch`、`retry`、`reconcile`、`redeliver` 结果为
`spawn_failed`、`spawn_unknown`、`delivery_failed`、`delivery_unknown` 时，stdout 仍输出
JSON 回执，stderr 输出中文“派发告警”及下一步操作，退出码为 **3**（成功为 0、参数或
其它错误为 1、SA 门控拒绝为 2）。`/api/auth` 失败发生在 spawn 之前，记为可直接
`retry` 的 `spawn_failed`。`spawn_unknown` 不含会话 ID，`reconcile` 无法推进：先在
HAPI 中确认会话是否出现，出现则 `cancel` 后 `adopt --hapi-session`，否则 `cancel` 后
`retry`。

```sh
bin/cocodb-bridge operations [--live] [--task T]   # 只读：列出操作及其 alert
bin/cocodb-bridge machines                         # 只读：GET /api/machines，选择 --machine
```

Dispatch and adopt name the HAPI session after the task and work item;
`--session-name` overrides the generated name. A name conflict or API failure
is recorded in the operation without stopping dispatch.

`bin/cocodb-bridge-prod` loads the local HAPI token and production paths.
`bin/cocodb-hapi-prod.env` documents the two runner environment lines needed
for the hold gate to read the same journal.

## SuperAgent 只读会话登记（B′-1）

```sh
bin/cocodb-bridge-prod register-session --tag SA_SESSION_ID --role router \
  --name '[repo#7] Router：中文协调摘要' --summary-file /path/summary.md --path /repo
# SA 侧同样可调用；SA 入口使用生产 journal/hub，默认禁止 HAPI 派发：
bin/cocodb-bridge-sa register-session --tag SA_SESSION_ID --role worker \
  --name '[repo#7] Worker：中文实现摘要' --summary-file /path/summary.md
```

角色可选 `router|owner|worker`；省略 `--path` 使用当前目录。直接调用
`bin/cocodb-bridge` 时设置 `HAPI_PUBLIC_URL`、`CLI_API_TOKEN`、`COCODB_JOURNAL`。
生产入口从 `~/.hapi/settings.json` 读取 CLI token，返回公开 3006 会话 URL。
同 namespace/tag 的登记幂等，journal 按 hub URL/tag 保存会话 ID 与角色；重跑
更新 name/summary。更新失败返回 `summary_status: not_updated` 和 warning，保留
映射供重试（不是已更新的成功回执）。同 tag 不允许改变角色。
另以固定 `cocodb-sa-reference` entry ID 写入 scratchlist 只读说明，重跑更新而不追加。
说明写入失败单独返回 `asset_note_status: not_updated` 和 `asset_note_warning`。

name 与 summary 必须包含中文概述，各不超过 **255 个 UTF-16 单元**；超限拒绝，
不截断资产链接。summary-file 只提供中文摘要与 GitHub Issue、cocoDB results 文件、
评论等 HTTP(S) 资产链接，**不要提供聊天全文**；它不是聊天同步入口。
登记不 spawn、不绑定 managed、不发送消息、不伪造 keepalive，状态为 `linked_history`；
Hub 返回 active 条目会拒绝登记。非 active 消息投递由 HAPI 返回 409。

HAPI 0.34.5 的列表元数据检索覆盖 name/summary/path 等，name 使条目不被当空壳隐藏；
active-only 过滤会排除它。详情 API 保留完整 summary 和资产 URL，Web 列表及
页头优先显示 name。详情页的 scratchlist 抽屉可展开查看/复制中文摘要与资产 URL；
**summary 和 scratchlist 均不渲染为可点击的 Markdown 正文**，不能承诺直接点击
资产链接。说明不会自动 promote 到 composer/queue，不为此造消息。

### 自动登记（Issue #19）

以下 bridge 命令成功后自动调用同一只读登记（`hapi.register_reference`），名称统一为
`[仓库名#编号] 角色：中文概述`（生产即 `[cocoDB#N] …`），tag 为
`cocodb-sa:OWNER/REPO#N:角色`，同 tag 重跑只更新原条目：

| 时机 | 触发命令 | 角色 / 编号 |
|---|---|---|
| Router 接单 | `work-item create` 首次为该父 Issue 开工单（已登记则跳过）；或 `task-message --role router` 发送成功 | router / 父 Issue |
| Owner 开工单 | `work-item create` 返回 `created` | owner / 父 Issue（摘要含最新子 Issue 链接与子 Issue 数） |
| Worker 会话创建 | `dispatch` / `retry` 进入 `running` 或 `delivering` | worker / 子 Issue（摘要含 HAPI 执行会话 URL） |
| Worker 会话结束 | `result`、`cancel` | worker / 子 Issue（更新为已完成/失败/已取消） |

输出 JSON 增加 `hapi_reference`（`registered`/`exists`/`failed`/`disabled`/`skipped`）。
登记失败（缺 HAPI 配置、网络/HTTP 错误、Hub 返回 active 等）只在 stderr 打印
`warning`，原命令结果与退出码不变。`COCODB_SA_AUTOREGISTER=0` 关闭自动登记。
概述过长时只截断中文概述，不截断链接。

仍不能在本仓库内自动化：SA 内部 DSH 执行会话（未经 HAPI dispatch）的开始/结束，以及
Router 在 DSH 上游建票据的那一刻——二者发生在 `.g0` 中的 DSH SuperAgent 上游进程内，不经
bridge 命令；需人工 `register-session` 或另行修改上游补丁并重启 SA。

## 生产常驻 SA

`bin/cocodb-sa-prod` 前台 `exec` DSH；部署目录 `sa-prod/` 已忽略，保存独立
`dsh-home`、`sa-state`、`sa-hold.json` 与中文窄规则 `AGENTS.md`。首次启动从
`.g0/sa/dsh-home` **仅复制 provider 定义和 profile 元数据**，复用其已安装的
`node_modules` 及 `upstream/dsh-superagent-prototype` 构建（含 2421c82），不复制旧
会话、凭据或 probe/budget 插件。默认监听本机 `127.0.0.1:33184`。

先确认 Node 22.22.0、本地 DSH runtime、上述 profile 依赖和 SA 工作树完整；
初始化使用 Node 的 `--experimental-transform-types` 调用现有 Store/schema。
凭据仅引用 `/home/cclt/.config/gh-cocodb-agent`、
`/home/cclt/.config/cocodb-bridge/hmac.key` 和
`/home/cclt/.config/amd-gateway-auth-proxy/proxy.env`，不内嵌 token。
GitHub source 为 `HTMLMediaElement/cocoDB`、bot `cocoDB-bot`，仅授权人类
`oodavy41`。Router 只接单，Owner 经 bridge 切分子 Issue、签名发言与
`publish-md` 发布；默认由 SA 内部 DSH 执行。事件触发 bridge `poll-commands`，
进程内每小时 `sweep`；不另装系统定时器。

宿主人工安装/启用用户级单元（本交付不执行下列安装命令）：

```sh
install -Dm644 deploy/cocodb-sa.service ~/.config/systemd/user/cocodb-sa.service
systemctl --user daemon-reload
systemctl --user enable --now cocodb-sa.service
systemctl --user status cocodb-sa.service
journalctl --user -u cocodb-sa.service -f
# 停用并取消开机启动；不删除 sa-prod 中的会话、hold 或 source cursor
systemctl --user disable --now cocodb-sa.service
```

迁移路径时修改模板的 `WorkingDirectory` 与 `ExecStart`；脱离登录会话常驻需要
宿主已启用 user linger。单元失败后 30 秒重启，正常停用通过 SIGINT 收尾。
也可直接 `bin/cocodb-sa-prod` 前台运行，Ctrl-C 停止。

默认模型为 `amdai-deepseek-v4.1-flash/DeepSeek-V4.1-Flash`；通过
`COCODB_SA_PROVIDER`、`COCODB_SA_MODEL` 覆盖（同时更新已保存的角色模型），provider
必须已在隔离定义中配置。`COCODB_SA_PORT` 可改管理端口；高级环境路径覆盖为
`COCODB_SA_NODE`、`COCODB_SA_RUNTIME`、`COCODB_SA_AUTH_ENV`。面板策略、hold、
source cursor 跨重启保留，首次默认 eval=off（仍接受显式授权请求，不主动接单）。
`COCODB_SA_START_PAUSED=1` 仅用于首次初始化时暂停执行器；随后在管理面板恢复处理。
只读前台冒烟还应设置 `COCODB_SA_READONLY=1`：此时 bridge 拒绝所有调用（包括
可能写 Project/评论的 sweep），定时器仍正常触发并记录“只读冒烟”日志。该变量只
拦截 bridge，不替代执行器暂停；已有状态必须先在面板暂停，避免原生执行器接单。

HAPI 执行者 **默认启用**：子 Issue 的实质工作由 Owner 经 `bin/cocodb-bridge-sa dispatch`
派发给生产 HAPI（claude、codex 或 dsh）。`COCODB_HAPI_DISPATCH=0` 时，`dispatch`、`adopt`、
`retry`、`redeliver` 中文拒绝并退出 2，`register-session` 只读登记不受限制。

HAPI 的 **Cursor 后端默认关闭**（计费原因）：`dispatch --agent cursor` 被拒绝；派发
`--agent claude` 前检查 HAPI Claude 当前保存的后端，不是 official/amdllm 就拒绝。设置
`COCODB_HAPI_CURSOR=1` 可重新启用。SA 自身也不配置 Cursor provider。以上开关只约束 SA
入口，不改变直接调用 `cocodb-bridge-prod` 的宿主管理行为；修改后需 daemon-reload 并重启
`cocodb-sa`，不会终止已有 HAPI 会话。

## park 对当前 turn 的语义（main review 补充）

hold 生效后，新的提示词被入账并阻断；当前正在执行的 turn 不被终止，但其后续工具调用只放行只读白名单（Read/Grep/Glob/LS/TodoWrite/WebSearch/WebFetch 及 `COCODB_READONLY_TOOLS`），其余一律拒绝（fail-closed，包括 Task/Agent 派生）。回执必须写明“当前 turn 后续写工具被拒”，不能声称当前 turn 已停止，也不能声称它照常完成。

## 跨族审阅与自动合并（PR 不需要人类批准）

作者族按提交的 `Co-Authored-By` 判定（HAPI 执行者用 bot 账号提交，git author 不可靠）：
命中 codex/openai/gpt/sol 或 openai.com 邮箱即 openai 系，由 **DeepSeek V4.1 Flash** 审阅；
其余族由 **sol61** 审阅。审阅都在 HAPI 的 **dsh** 会话里跑；`bin/cocodb-bridge-sa`
对 codex 强制 `--permission-mode yolo`、claude 强制 `bypassPermissions`，dsh 则去掉
权限模式（HAPI 对 dsh 的任何 `permissionMode` 都返回 400）。

```sh
# 1) 核实 PR、选定审阅者，导出 base/head 只读快照与提示词
bin/cocodb-bridge-sa review prepare --repo OWNER/NAME --pr 12 --machine MACHINE \
  --worktree /abs/worktree [--declared-author codex] [--reviewer sol61]
# 2) 在 HAPI dsh 会话里审阅；审阅者只写 review.md
bin/cocodb-bridge-sa review dispatch --repo OWNER/NAME --pr 12 --contract-revision rev-1
bin/cocodb-bridge-sa review await --repo OWNER/NAME --pr 12 --timeout 2400
# 3) 发布评审：结论行写“通过”或“有阻断意见”，分别变成 APPROVE / REQUEST_CHANGES
bin/cocodb-bridge-sa review apply --repo OWNER/NAME --pr 12
# 4) 审阅通过后合并，并立即回收 worktree
bin/cocodb-bridge-sa review finish --repo OWNER/NAME --pr 12
bin/cocodb-bridge-sa review status --repo OWNER/NAME
```

- 每 PR 一张 `reviews` 记录，先写 journal 再动 GitHub/HAPI，重跑只对账不重复：评审一轮只发一次，
  合并前重新读 PR，已合并不再合并，worktree 删除失败记 `worktree_status=failed`。
- `finish` 只在目标分支为 `--base-branch`（默认 `main`）、审阅 `approved`、PR 可合并时动手；
  草稿、`dirty`/`blocked`、目标分支不符一律拒绝并退出 4。
- 两轮仍“有阻断意见”即 `blocked`，不再自动审阅，需人工决定；`review undo` 只能删除尚未发布
  评审的规划行，不碰 GitHub。
- 评审绑定被审阅的提交（journal 记 `reviewed_head`）：PR 一旦有新提交，旧评审作废，
  必须重新 `review prepare`，`apply`/`finish` 都会核对，旧批准不会迁移到新提交。
- 发布评审幂等：先记发布意图，再按本轮标记 `cocodb-bridge-review:<审阅者 · 第 N 轮>`
  查找已有评审，重跑只对账不重复；合并必须拿到确认结果，未确认时停住并保留 worktree。
- 结论行只接受“通过”或“有阻断意见”两种写法，`未通过`/`通过与否` 等一律按未通过处理。
- `review prepare` 提示词要求审阅者在隔离快照里跑
  `env -u HAPI_PUBLIC_URL -u COCODB_JOURNAL python3 -m unittest discover -s tests`，不碰生产 journal 与 HAPI。

### PR 的审阅由 Owner 发起（#60）

执行者交付 PR 后，**响应 PR 的是 Owner，不是执行器**：Owner 读执行者的简报确认作者族、
选择合适的跨族审阅者，再按上面的命令派发审阅、发布结论并合并。执行器只在简报里交出 PR，
不自行决定审阅者，也不替 Owner 发布审阅结论。

- `review prepare` 会把“这份 PR 的活属于哪个 Issue”记进计划的 `issue` 列：取 PR 提交里
  的 `Closes #N`（也可写全 `Closes OWNER/REPO#N`）。提醒发到该 Issue，而不是发到 PR 线程；
  没有 close 引用的 PR 不猜归属，留给 Owner 自己认领。旧计划第一次被扫到时按同样规则补齐。
- 每小时 `sweep` 对“属于本 Issue、还没走完审阅”的计划发一条签名的 `owner/discussion` 提醒，
  按真实状态给可执行的下一步：尚未派发 → `review dispatch`；已出结论未发布 → `review apply`
  （通过后再 `review finish`）；派发过但会话已终态却没有结论 → `review retry` 重建后再派发；
  快照已过期 → 重新 `review prepare`。正在跑的操作、已有发布结论的计划、已合并或关闭的 PR
  都不提醒。提醒正文由状态决定，状态不变不重发（`messages_out` 以 `op=review-owner` 去重）。
- 扫描目标取 `reviews.issue` 而不是 `task_ref`：`task_ref` 仍是审阅派发的标识（`repo#PR号`），
  但提醒与扫描都按所属 Issue 走，所以“只有审阅计划、没有任何其它行”的 Issue 也能被扫到。
- `review retry` 只清掉“已终态且没有结论”的派发记录，让 Owner 能重新 `prepare`/`dispatch`；
  会话仍在跑或结论已发布的计划会被拒绝。
- 提醒正文会写进 `messages_out.body`：若上一次发送结果未知（`unknown`），下一次扫描先用原正文
  恢复那一次，再组当前正文，避免未确认的发件意图卡住同线程的其它消息（例如交付简报）。
- 派发审阅需要 HAPI 凭据：`bin/cocodb-bridge-sa review dispatch` 经 `bin/cocodb-bridge-prod`
  读取 `HAPI_PUBLIC_URL` 与 `~/.hapi/settings.json` 的 `cliApiToken`，调用方不必自备
  `HAPI_*`/`CLI_API_TOKEN` 环境变量。
- 会话内派发使用 `~/.hapi/settings.json` 的 `machineId`；`review prepare` 若被显式传入
  主机名之类的非 machineId 值，`/api/machines/<id>/spawn` 会返回 404，计划停在
  `dispatch_failed`，下一次 `review prepare` 会重新开始。

### SA 侧：执行者的 PR 交给 Owner（`patches/sa-owner-pr-answer.patch`）

上游 dsh-superagent 的主会话（做事的就是 Owner 这个身份）默认只当“路由 + 派发 + 转发”，
没有一处在拿到执行者的 PR 交付时告诉它“这份 PR 由你响应”。本补丁把这件事写进提示词，
而不是靠每次临时说明：

- `Ticket` 新增 `opened: number[]`：票据 opened 了哪些 PR（`bindThread(..., own=true)` 时由
  `Tickets.opened` 记录，去重、非 PR 线程忽略）。
- `prompts/handoff-owner-pr.md`（新）是主会话的“Owner 处理 PR”段：把 PR 当作执行者的交付，
  先读执行者的报告确认作者族，自己选跨族审阅者（作者族判不出就问人，不猜），经 bridge
  review 流程派发、发布结论、只合并通过审阅的提交；不自己审、不替作者改代码。
- 该段只在“确有执行者交付的 PR”时追加到主会话提示词，不占常驻字数；同时作为可覆盖的
  built-in part `runtime/handoff/owner-pr` 出现在面板里。
- 新增 `tests/owner-pull-request.spec.ts`（3 例）与 `tests/runtime.spec.ts` 一条用例。
- `prompts/handoff-owner-pr.md` 故意不含 `{` 与 `}`：提示词装配会对 built-in part 做占位符填充，
  未声明的花括号会让启动失败。

验证（在干净的上游快照上应用补丁）：

```sh
patch -p1 < patches/sa-owner-pr-answer.patch
tsc --noEmit        # 通过
vitest run          # 1248 通过；3 项既有失败（Feishu 事件消费、部署环境两条）在未打补丁的基线上同样失败
```
