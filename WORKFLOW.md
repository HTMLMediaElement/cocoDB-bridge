# cocoDB 任务工作流

## 1. 接单与身份

SA 的 DSH Flash 主会话是 Router：负责新请求准入、关联已有父 Issue 和简单问答。需要调查或实施的请求交给 HAPI Claude opus 档 Owner；已知子 Issue、PR、评论和 Worker 结果按持久关系直接投递到对应父 Issue 的 Owner。启用 `COCODB_SA_TASK_EXECUTOR=bridge_hapi_owner` 时，SA 的 `HapiOwnerExecutor` 通过 bridge 的 Owner JSON v1 接口接入；bridge 不替 SA 决定何时建 Ticket。生产是否启用须核对运行配置，不能仅凭仓库代码推断。

一个父 Issue 有一个当前 Owner 逻辑槽位。`owner_epoch` 随人工换代单调增加；Ticket/Assignment 是一段执行授权，可以多个附着同一 Owner。Worker 有独立 `work_item` 与 attempt。Owner idle 只表示当前 turn 空闲，不表示父任务完成。新 attempt 的 opus、sol 或 Flash 档位由 resolver 解析为当时的实际目标，并记录解析与运行证据；运行中的 attempt 沿用已解析目标。

## 2. Owner 生命周期与回执

SA 使用 `bin/cocodb-bridge-sa owner <动作> --json-file <请求文件>`，动作是 `start`、`deliver`、`stop`、`inspect`。请求文件传递 `task_ref` 等身份、输入 ID 和来源；`start` 还需要 Ticket/Assignment、machine、绝对目录、`role=owner`、`tier=opus` 与 `contract_revision=p9-e1`。同一父 Issue 的后续 Ticket 附着当前 Owner，不重复 spawn。`deliver` 以 `input_id`、来源事件 ID 和内容摘要去重；`inspect` 返回当前槽位、投递回执和事件游标。

服务端为新任务及无持久待处理请求的 replace/migration 新 epoch 固定使用 `contract_revision=p9-e1`，用于新 admission 的 quota 请求和 operation 身份指纹；新建 mode 也使用此版本。调用方可发送 `p9-e1` 或兼容别名 `p10-v1`，两者重试使用同一服务端身份；未知值在业务状态变更前拒绝。实际持久队列、待恢复的 operator/fallback 接管缺口及存活 epoch 重放保留私有 journal 中的原 revision；历史 mode 行本身不为后续 epoch 继承旧身份。队列 lane 从服务端 mode/slot/队列或显式内部 admission pool 解析并校验 runtime，不借用其他 pool 的身份；旧记录与指纹不改写，调用方不能覆盖既存版本。升级前先验证继任者输入；同一 operator `request_id` 可恢复已降级但尚无 primary 或 Claude 队列的 provisioning 缺口。root hold 期间仅允许 quota 排队或返回 `held`，正式 continue 后重试仍通过原有容量与终态 gate。

命令始终输出 JSON。退出码 `0` 表示命令正常返回，包括 `held`、`attached`、`delivered`、`detached` 等状态；`1` 表示 `failed`；`3` 表示 `unknown`、`spawn_unknown`、`provisioning` 或 journal schema 不兼容。必须读 JSON 的 `status`、`error_code` 和逐条 `input.state`，不能把退出码 `0` 或 Hub 接收当成 runtime 已读取、turn 完成或业务成功。

首次业务输入前须有 HAPI session ID、可信 native session ID、当前 epoch 和环境探针通过。`owner inspect` 的就绪门禁为：

| `status` | 含义与处理 |
| --- | --- |
| `current` | 当前绑定与探针通过，且使用 HAPI 对账；可继续依据输入 `invoked`/`turn_ended` 回执处理。 |
| `provisioning` | 建立会话或认证尚未完成；保留输入，不声称已读取。 |
| `unknown` | 会话、投递或对账未证实；先 inspect/对账，不重复 spawn 或重放不确定的外部动作。无 HAPI 客户端的只读 inspect 也可能返回此状态。 |
| `held` | 父任务处于 park/hold；保留输入，不启动新的 Owner 业务工作。 |

`park` 将新输入持久化并阻断当前受管会话的新提示；当前 turn 后续写工具受 hold gate 拒绝。`continue` 按原 `local_id` 投递尚未 `invoked` 的输入，重复控制不得重跑已有 Job。HAPI direct 输入若被 park，阻断回执应带 held input ID，详情可由 inspect 查看。Ticket 结束只执行 `stop` 的 `scope=assignment`/`reason=ticket_ended`，解除这份 assignment；Owner 继续服务同一父 Issue。人工换代才以 `scope=owner`/`reason=operator_replace` 停旧实例并提升 epoch。会话停止不自动结束构建或 BTM Job，未确认的外部动作仍需对账。

## 3. Worker 与成果回流

Atlassian 只读读取用 `atlassian-read` 派发 `tool_user` / `flash`，再由 `atlassian-report` 校验摘要并经 bridge 回帖；本链路不含 Atlassian 在线写路径，任何 Atlassian 在线写操作必须另行由用户逐条审阅并显式确认后执行；运维需在生产 `~/.config/cocodb-bridge/session-sandbox.json` 的 `writable_paths.dsh_worker` 同步增加 `~/.mcporter`、`~/.npm`（仓库只改示例配置）。

Opus Owner 只做理解需求与验收条件、任务拆解、派发与回收 Worker、审阅 diff/结论、对外发签名回执与决策。禁止 Owner 自己编写或修改业务/测试代码、自己跑长耗时测试、自己做大范围源码或日志读取，必须按下表下放。每回合保持简短结构化结论，不贴大段代码或完整测试日志。

| 工作 | 固定下放路由（按 resolver 解析） |
| --- | --- |
| 编码、修 bug | HAPI codex `sol`：`cocodb-bridge-sa dispatch --role code --tier sol`（必填 `--task/--work-item/--dir/--prompt-file/--contract-revision`） |
| 工具调用、机械操作、宿主操作 | codex `luna`：`--role worker --tier luna` |
| 资料收集、只读核查、简单代码 | `flash`：`--role tool_user --tier flash` |
| PR 独立复审 | Owner 经 `review` 确认作者族：OpenAI → Flash；其他 → sol |

`external_writer` 是工具类角色，固定 `sonnet`，与 Owner 协作角色分开。Owner 或 subissue Worker 经 `tool-role invoke` 建立独立写作子 Issue，`tool-role inspect` 取回结构化草稿；它只与调用 agent 交互，不需要人类参与。人类可选择在该子 Issue 提供修改意见，由调用 agent 带入下一次请求。草稿发布仍走调用方既有受控出口。命令与迭代方法见 README「专项工具角色」。

Owner 建立子工作项并派出受管 Worker。子工作项建成后自动继承父 Issue 的标签并加上自身维度，规则见 README「Issue 标签规范」；跨 Issue 批量打标签在签名简报确认后由宿主操作员执行。Worker 的 operation 完成后以 `operation_id` 进入 `worker_outbox`，按 `task_ref`、当前 HAPI session 与 `owner_epoch` 投递到对应 Owner 的稳定 `local_id`。队列确认 `invoked` 后才算 Owner 已读取；旧 epoch 的迟到结果记为 `stale_evidence`，仅保留历史证据，不自动推动新 Owner 的业务决定。网络不确定时先查 queued state；没有证据不能重复发送副作用。

Project 扫描将受管 Worker 的待审成果交给 Owner，Owner 的持续会话不计作 Worker 执行中；只有人工 hold、Owner 新的签名简报或明确的 waiting 提问才转为等待人类，旧简报不能覆盖后到的 Worker 结果。

Owner 经 bridge 受控出口发布讨论、阶段简报和最终成果。正式知识与成果应从本地 AGENTSDB/qmd 源可读取。`publish-md --push` 成功后 bridge 会尝试 AGENTSDB 同步并返回 `sync` 状态；发布者还须核对本地正文或 qmd 可访问。`sync` 失败不改变发布命令的成功状态，因此远端 GitHub 链接不能替代本地读取验收。

## 4. PR 审阅与工作树

所有 PR 的响应、跨族 reviewer 发起、修复交接与合并均由当前主 Owner 负责。SA Router 只准入、关联与投递，Worker 交回 PR、作者 operation 和验证证据后由 Owner 继续处理；双 Owner 的 secondary_owner 只汇总或向主 Owner escalate。

`review prepare` 核对 PR、被审提交和作者族，导出只读快照；`review dispatch` 启动跨族审阅；`review await` 收结果；`review apply` 发布结论；`review finish` 仅在审阅通过、目标分支和提交仍匹配、合并结果已确认后合并并回收该工作树。作者族优先取 operation 的 resolver 执行证据；当前代码在缺少该证据时仍可参考提交信息或显式声明，不能把 bot 的 Git 作者当作作者族。当前选择为 OpenAI 作者交 DSH Flash，其他作者交 Codex sol。实际模型由 resolver 为本轮 attempt 解析并登记，runtime 与模型族须匹配 reviewer。

P10-a 中 Owner 无需 `HAPI_ACCESS_TOKEN`、`CLI_API_TOKEN` 或 `HAPI_PUBLIC_URL`：保留身份、epoch、`owner.sock` 与 `COCODB_BRIDGE_DAEMON_MODE=1` 即可。`cocodb-bridge-sa review` 经 `bridge/daemon_client.py` 的 `task.review`（`cocodb-bridge/v1`）进入 `bridge/bridge_daemon.py`，core 直接执行审阅状态机，不经过生产 shell 重新加载凭据。每个阶段校验当前主 Owner、任务归属和 hold；不接受 Worker/secondary_owner 的审阅请求或请求侧 HAPI 地址/令牌。core 从 `COCODB_HAPI_TOKEN_FILE`（或受信环境）读取令牌，地址遵循 `COCODB_BROKER_HAPI_URL` → `HAPI_PUBLIC_URL` → 本机 3006；请求与回执均不含宿主令牌。`--machine` 可省略，使用配置或唯一在线机器。

Owner 应使用 `review prepare --repo <repo> --pr <n> --author-operation-id <op>` 保留父 Issue 和 code worker 上下文；无 operation 的旧入口仍按 PR 号作为 task_ref，只允许该任务 Owner 使用。默认源码取作者租约，默认快照位于 Owner 目录的 `reviews/<repo>-<pr>`，也可显式传本任务目录中的 `--repository-root`、`--workdir` 与 `--worktree`。源码、快照目录必须按相同宿主绝对路径在 core、runner 和 reviewer 可见；只读镜像内的 `/opt/cocodb` 和私有 journal 卷不能作为 reviewer 工作目录。core 校验目录、符号链接和租约归属，拒绝跨任务或私有路径。

`review dispatch` 校验生成 prompt 的 `COCODB_WORKER_PROMPT_MAX` 预算，使用独立审阅模板，不追加要求提交 PR 的 worker notice；Codex 用 yolo，DSH 沿用 backend schema，不发送不支持的 permissionMode，也不降级重试不兼容 schema。operation 记录 HAPI session ID、URL、调用者 epoch 和 resolver 证据，dispatch（含重试）及 status 回传链接，PR 收到签名的会话链接公告；公告失败可重试，不重复创建会话。`await` 在 daemon 下最多轮询 30 秒，timeout/unknown 保持 dispatched，Owner 可继续调用。`apply --review-file` 上传 UTF-8 正文，daemon 将其作为本轮输入，不使用客户端路径读取 core 文件；省略该参数时读取 reviewer 留下的文件。PR 评审正文也保留会话链接。

`finish` 确认合并后按本任务、分支和登记路径找到租约，经现有 `worktree.release`/fs-helper 回收；没有匹配租约则保留目录并返回 skipped，失败则返回 failed 供 Owner 跟进，不在只读 core 内直接修改公共 Git 数据库。旧宿主 CLI 的 worktree 回收行为保持可用。

审阅最多两轮，无阻断就结束；有阻断则修复后按变化复审。新提交使旧审阅失效。PR 仍需审阅、修复，或合并结果未确认时保留工作树；确认合并后才由 `review finish` 回收。

P10-b 受管 Git 写已替代 P9 的 Worker 可写公共 `.git` 边界。Owner 与 Worker 的工作树可写，但工作树 `.git` 指针和公共 Git 数据库强制只读，即使旧 `writable_paths` 配置要求可写也不能覆盖。`git status/diff/log` 保持可用；提交与 CAS ref 更新经 `owner.sock` 鉴权后由离线 fs-helper 执行，只能写本任务租约绑定的进度分支，禁止写 `main`/`master`。`standard` 受管工作树由 Owner 前台回收，目录移除后分支与提交继续保留；该回收不依赖 PR 合并。

core 与 fs-helper 通过 `COCODB_REPOS_CONFIG` 读取同一受信 `repos.json`（格式见 `deploy/repos.example.json`）；helper 也接受 `--repos-config`。部署时将注册表只读挂载到两容器，仅向 helper 挂载登记的仓库和 `worktree_root`，保持其原有宿主绝对路径，并提供私有 `/tmp` tmpfs。`worktree_root` 须预先创建；helper 拒绝符号链接目录。Owner 用 `worktree acquire --repo <id> --work-item <id> --branch agent/<name>` 取得租约；派发到该目录时 operation 自动绑定租约。提交使用 `git commit --lease <id> --expected-head <oid> -m '<说明>' -- <路径...>`，或显式 `--staged`；`git update-ref` 必须带 `--old-oid` 和 `--new-oid`。写操作可带稳定 `--request-id`，断连未知请求不自动重放。生产挂载、镜像构建与切换留给部署阶段。

## 5. 部署、会话保护和用量

部署只经 `bin/cocodb-deploy`：先 `plan`，再用同一受控入口 `apply`；用 `status` 查看实际版本，必要时按部署 ID `rollback`。它执行版本/构建及 schema 检查、状态备份、服务切换和失败恢复；不要把 unlock→update→lock 当成部署步骤。生产目录与运行状态只由受控部署操作处理。

`bin/cocodb-session-sandbox` 按配置把生产源码、部署入口等只读挂载到会话，并隔离部分宿主工具；这是防误操作边界，不承诺抵挡同宿主 UID 的主动绕过。凭证只走受控环境，不放进提示词、成果或日志。

宿主 `/tmp` 位于根文件系统 ext4，并非 tmpfs；构建锁由宿主 controller 持有。

用量行来自带观察时间的状态源，供监控与汇报；7 日套餐用量不是单个 Issue 的成本，会话数不是调用次数。采集失败不阻塞成果发布，不把用量作为限流条件。
