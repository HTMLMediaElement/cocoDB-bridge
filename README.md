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

## 执行隔离、部署前校验与状态兼容

执行者能直接改写生产目录是自动化流程自身的缺陷：只读锁靠 `chmod`，而同用户进程可以
自己 `chmod u+w`，提示词约束更不是边界。现在三层都在流程里自动执行，不依赖监督会话事后恢复。

**执行隔离（会话沙箱，不靠 chmod）**：执行者的工具在 SA 进程内运行，所以围栏必须加在
**会话**上，而不是某个子进程的环境变量上。配置了面板 Execution 设置的 `workspaceRoots`
后，SA 把每条工单的执行会话切到 `workspace-write`：文件写入与受限 shell 调用都只能落在
该会话自己的工作目录内，写生产 bridge 树或 `upstream/` 直接被沙箱拒绝，与文件权限、
`chmod` 都无关。工单目录落在允许范围之外时启动即拒绝，不会在无隔离状态下跑。
`workspaceRoots` 默认空 = 不隔离（保持未配置实例原有行为），此时每次启动执行者都会在
日志里告警——生产必须显式配置后再重启，否则这次事故的根因仍然在。未配置 `workspaceRoots` 时，每次启动执行者
都会在日志里告警：此时它仍按继承的文件权限运行，可以写生产树，所以生产必须显式
配置后再重启。

**部署前校验（静态，不进模型）**：`bin/cocodb-prod-guard` 每次部署/重启前检查，
任一条不满足即拒绝启动并把告警发到对应 Issue：

- bridge 在 `main`、工作区干净、与 `origin/main` 一致（领先、落后、分叉都拒绝）；
- 生产 SA 源码干净，且 `HEAD` 等于构建时写入 `lib/version.js` 的提交；构建自未提交
  源码（`<sha>+dirty`）同样拒绝——那正是"跑的代码不是审过的代码"；
- 生产代码仍处于只读锁下；
- 部署命令指向本安装的 launcher。

```sh
bin/cocodb-prod-guard status                      # 只检查，异常退出 1
bin/cocodb-prod-guard verify <command...>         # 检查通过才执行命令
bin/cocodb-prod-guard start-verify                # systemd ExecStartPre 用；通过时静默
bin/cocodb-prod-guard reap --report               # 归档证据后恢复 main 并回锁
bin/cocodb-prod-guard watch --report              # 每小时巡检一次
```

`reap` 不丢工作：先归档（status、diff、未跟踪文件 tar、已部署提交）到
`../cocodb-bridge-prod-integrity/archive/`（在两棵仓库之外，否则 `git stash -u`
会把归档一起收走），执行者留在分支上的提交保存为 `rescue/<时间戳>` 分支，然后
`checkout main` + `reset --hard origin/main` 并把只读锁重新戴上。

**巡检自动化**：`deploy/prod-integrity-sweep.timer` 每小时跑一次 `watch --report`，
输出即告警正文（含发现问题、证据目录、建议命令、`COCODB_PROD_OWNER`），落在 journal。
单元本身不发布：告警由当班操作者（或另配的发布步骤）用
`bin/cocodb-bridge-sa task-message` 贴到相关 Issue——脚本刻意不自己写 GitHub。

**状态兼容**：面板设置按版本严格校验，新版本写入的字段在旧版本读到会被丢弃而不是
拒绝启动；丢弃的字段记入 `settings:unknown` 通知（显示字段名与来源版本），原值留在
`settings-unknown` 记录里（含原值与字段名），后续版本可据此恢复。目前覆盖 `settings` 与
`executor` 两层——本次事故的 `executor.sourceUrl` 正在其中；其它层级的新字段尚未纳入，
需要时按同一张表登记。这正是 11-18 那次事故的直接原因——未审阅代码写入
`executor.sourceUrl`，重启回已审阅代码后启动失败。

安装（宿主人工执行，本交付不代跑）：

```sh
install -Dm755 bin/cocodb-prod-guard ~/soft/cocodb-bridge/bin/cocodb-prod-guard
install -Dm644 deploy/cocodb-sa-verify.conf \
  ~/.config/systemd/user/cocodb-sa.service.d/verify.conf
install -Dm644 deploy/prod-integrity-sweep.service ~/.config/systemd/user/prod-integrity-sweep.service
install -Dm644 deploy/prod-integrity-sweep.timer ~/.config/systemd/user/prod-integrity-sweep.timer
systemctl --user daemon-reload
systemctl --user enable --now prod-integrity-sweep.timer
```

部署窗口内先 `export COCODB_PROD_DEPLOYING=1`（解锁、拉取、重建 SA 需要写生产树），
窗口结束去掉该变量并 `bin/cocodb-prod-guard reap` 复核；平时该变量不得存在。

SA 侧改动以补丁交付：`patches/sa-executor-prod-isolation-4a271c1144d7.patch`
（`git apply` 到 `upstream/dsh-superagent-prototype`，19 文件，+265/-23）。

部署顺序：`bin/cocodb-prod-lock unlock` → 拉取 bridge → 应用 SA 补丁并
`pnpm build`（自动写 `lib/version.js`）→ `bin/cocodb-prod-lock lock` →
`bin/cocodb-prod-guard status` 通过 → `systemctl --user restart cocodb-sa`。
面板 Execution 设置里把 `workspaceRoots` 配上岗位目录后才重启，否则执行者写不了自己的目录。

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
