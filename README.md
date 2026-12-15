> v1 retirement (2026-12-07): `bridge/` and its dedicated launchers, units and SA assets have been removed. The supported controller is [`v2/`](v2/README.md). Legacy documentation and deployment/container examples below are retained for reference; they are not v2 startup instructions. Shared sync tooling, deployment files and Docker test scaffolding remain.

# cocoDB bridge

本仓库连接 SuperAgent（SA）、HAPI、GitHub 和本地 AGENTSDB。当前任务路径由 SA 接单、bridge 记录受管身份与投递状态、HAPI 承载 Owner 和 Worker；操作细节见 [WORKFLOW.md](WORKFLOW.md)。
SA 任务执行器通过 `COCODB_SA_TASK_EXECUTOR=bridge_hapi_owner` 选择这条路径；是否已经在生产启用须以运行配置和 `owner inspect` 为准。

## 当前角色

| 角色 | 运行位置与职责 |
| --- | --- |
| Router | SA 主会话中的 DSH Flash：新请求准入、关联已知父 Issue、直接回答简单问题。已知跟进直接交给对应 Owner。 |
| Owner | 普通 AGENTSDB home 中的 HAPI Claude opus 档：每个父 Issue 一个当前逻辑槽位，负责研讨、计划、组织 Worker、集成与发布。`owner_epoch` 标识换代，不能把一个历史 session ID 当成永久 Owner。 |
| coder / reviewer | 受管 HAPI Worker 中的 Codex sol 档承担编码和相应跨族审阅；跨族审阅也可按作者族选用 DSH Flash。 |
| bridge | 保存 assignment、operation、输入和结果的身份与回执，并执行受控派发、发布和部署接口。 |

角色表使用档位，Owner 与 Worker 的精确模型目标在启动新 attempt 时由共享 resolver 动态解析，并记录执行证据；不要把具体模型版本写进任务合同。Router 的 DSH Flash 配置由 SA 生产入口加载。

## 专项工具角色

`external_writer` 面向 upstream、commit message、ticket update 等对外文字，固定使用 Claude `sonnet` 档与 `bypassPermissions`。这是工具类 role，与 Owner 协作机制分开；Owner 和已有 subissue Worker 均可通过 daemon 的窄接口调用，无需人工介入。每个稳定键自动创建一个独立写作子 Issue；bridge 把通过校验的草稿记在该 Issue，便于保留迭代过程及人类可选的语句反馈。工具只向调用 agent 返回结果，upstream 等正式发布由调用方负责。

请求文件包含原文、受众、用途和同类文字/讨论的路径或链接。工具须先读仓库与上下文中其他人的类似内容，贴合表达形式和语调；不编造证据或测试结果，草稿排除生成过程、模型、工具与署名痕迹。返回 `draft`、内部 `notes`、实际阅读的 `references`；调用方只发布 `draft`。资料无法读取时通过内部说明回报，不等待人类。调用目录须由 agent 提前准备，与编码 worktree 分开；参考仓库只读。

```bash
bin/cocodb-bridge-sa tool-role invoke --role external_writer --key upstream-update \
  --dir /absolute/task-output/writer --repository /absolute/own-worktree \
  --request-file /absolute/task-output/request.md --contract-revision r1
bin/cocodb-bridge-sa tool-role inspect OPERATION_ID
```

相同键和相同请求会附着已有运行，包括已完成的结果。终态后修改请求，或失败、取消后重新调用，会在同一子 Issue 创建下一次 attempt；也可用 `--retry-operation-id OPERATION_ID` 显式重试最新终态 attempt。并行冲突请求被拒绝；GitHub 创建结果不确定时先对账，不重复创建子 Issue。Worker 只能查询自己发起的工具调用，不能借此调用编码角色、覆盖模型或获取 Owner 权限；暂停、换代、过期身份和断路器继续生效。结果读取后结束工具 attempt，不进入 Owner 的普通 Worker outbox。

注册配置在 `bridge/settings/tool-roles.json`，模板在 `bridge/prompts/`，路由、能力校验和结果契约在 `bridge/tool_roles.py`，专项测试在 `tests/test_tool_roles.py`。新增工具按相同结构注册和补充模板/测试，不改变 Owner 角色集合。角色使用仓库注册的模型档位别名并保存解析证据，无需修改外部 resolver。journal 保持 schema v15，角色与调用来源使用现有 `work_items.evidence_refs` 的结构化记录，operation 继续使用既有字段；v12/v13/v14/v15 的表、字段、双池配额、worktree leases 与 circuit breakers 均保留。

## 操作入口

- `bin/cocodb-bridge-sa owner start|deliver|stop|inspect --json-file <请求文件>`：SA 与 bridge 的 Owner JSON v1 接口。请求和回执字段见 [WORKFLOW.md](WORKFLOW.md)；不要把凭据放入请求文件。
- `bin/cocodb-bridge-sa operations --task <父 Issue>`：查看 Worker 与 Owner operation；`owner inspect` 查看当前槽位、输入回执和事件。
- `bin/cocodb-bridge-sa review prepare|dispatch|await|apply|finish`：由当前主 Owner 发起跨族 PR 审阅、回收结果并确认合并后回收工作树。仍需审阅或修复的工作树保留。
- `bin/cocodb-bridge-sa labels plan|apply|inherit`：Issue 标签的只读计划、按映射批量附加和单个子 Issue 的继承修复，见下文「Issue 标签规范」。
- `bin/cocodb-deploy plan|apply|status|rollback`：受控发布的单一入口。发布、备份、兼容检查、切换与恢复由该工具编排。
- `bin/cocodb-drift-check`：对当前 release 的文件清单与 SA 构建清单做周期核对；发现差异后写入 SA 全局 hold，并向配置的 Issue 报警。返回码 0 表示一致、2 表示发现漂移、1 表示检查或报警失败。
- `bin/cocodb-residue-scan`：周期只读巡检 worktree、Git ignored 容量和 VM_dev 构建残留；仅报警，不清理、不 hold。
- `python3 -m unittest discover -s tests -v`：bridge 本地测试。

Owner 新任务及无持久待处理请求的 replace/migration 新 epoch 使用服务端固定的 `p9-e1`；请求白名单接受 `p9-e1` 和 `p10-v1`，调用方别名不改变新 admission 的身份。实际持久队列、待恢复的 operator/fallback 接管缺口及存活 epoch 重放保留原 revision；历史 mode 行本身不为后续 epoch 继承旧身份。队列 lane 由服务端状态或内部 admission pool 确定；旧记录与指纹不改写，未知 revision 在业务状态变更前拒绝。

### Worktree 残留巡检

在宿主机使用 Python 3.10+、Git 和 GNU `du`。以 [deploy/residue-scan.example.json](deploy/residue-scan.example.json) 为起点，按本机实际路径和预算准备 JSON 配置（默认 `~/.config/cocodb-residue-scan/config.json`），先手动只读运行：

```bash
bin/cocodb-residue-scan --config deploy/residue-scan.example.json \
    --output "$HOME/.local/state/cocodb-residue-scan/last-scan.json"
```

- `roots` 是名称到目录的映射，示例覆盖 VM_dev 三个 worktree/构建根、`baseline_sessions`（L2 会话目录）及三个 cocoDB/AGENTSDB worktree 根；缺失根会记录 `skipped`。路径支持 `~`、环境变量，或相对配置文件的路径。可通过 `registry_repos` 补充主仓，即使某个根里的所有已登记 worktree 都已消失仍能报警。
- `source_trees` 列出需要调用 `baseline_script` 的源码树。默认脚本为 `~/dev/VM_dev/docker/scripts/baseline_overlay.py`，只调用 `residue --host-root <tree>`。旧版返回计数及最多 15 项样本时，复用其只读 `tree_residue` 枚举完整列表；脚本或源码树缺失标为 `skipped`，调用失败标为错误。
- `nested_depth`（默认 2）控制每个根的直属子目录下查找嵌套 checkout 的深度，0 关闭。`nested_allowlist` 默认 `dtc`、`meson`、`keycodemapdb`、`openclaw`、`subprojects/*`；无斜杠模式匹配目录名，有斜杠模式匹配根内相对路径或其后缀。仅抑制相应的「nested unregistered」报警，不隐藏该 checkout 或其他告警。
- `thresholds` 中 `soft_gb` / `hard_gb` 是每根 GiB 预算，`child_gb` / `max_share` 是直属子目录绝对体量与占比阈值（`max_share` 为 0–1，达到即告警）。`ignored_worktree_bytes` / `ignored_root_bytes` 限制单 checkout / 同根累计 ignored 字节，`residue_bytes` 限制单源码树构建残留字节，`session_age_days` 限制 L2 会话年龄（优先 manifest 的创建时间，缺失则按 mtime）；这些超出才报警。示例预算为 70/90 GiB、20 GiB、35%、5/20 GiB ignored、2 GiB residue 和 7 天，可按实际观测调整；0 关闭对应阈值（未配置的阈值默认 0，唯 `max_share` 默认 0.35）。CLI 同名连字符参数可覆盖。
- 容量按 apparent size 计，根/子目录采用 `du -sbx`，占比阈值只比较同一文件系统的子目录。可发现挂载为独立文件系统的 worktree，但 ignored 和 residue 只统计各自树内同一文件系统的文件及符号链接自身字节，不跟随符号链接；同一 inode 在单树内及 ignored 根累计中只计一次。不可完整计量时报告已知下界及告警。gone、gitdir_missing、dirty、nested 等仅供人工审阅。
- JSON 含 `readonly: true`、分类告警 `alerts`、`alert_counts` 及可读的 `flags`；可用 `--output` 原子保存到扫描树及 Git admin 目录之外。配置 `notify_cmd` 或 CLI `--notify-cmd '<通知命令>'` 时，每次有告警只调用一次受信通知命令，stdin 每行一条告警；默认为空。退出码 **0** 无告警（缺失项见报告）、**2** soft、**3** 达到 hard 根预算、**1** 扫描/通知/报告写入失败。

`deploy/systemd/cocodb-residue-scan.{service,timer}.tmpl` 为尚未安装的 user 单元模板：将 `@BRIDGE_ROOT@` 替换成绝对 checkout/release 路径并准备上述配置后，运维可按需启用；每天 05:20 加 15 分钟随机延迟，低 CPU/IO 优先级，报告置于 `~/.local/state/cocodb-residue-scan/`。退出 2/3 不视作 systemd 执行失败。巡检不调用清理命令、不修改注册表/refs，也不改动生产 hold 状态。

### Claude 配额诊断与已核验观测导入

Claude 无实时限额 banner 时，准入预算为 `max(COCODB_CLAUDE_5H_TOKEN_BUDGET, 1.5 * calibrated)`；
无校准时使用配置基线（默认 30M）。实耗只除以预算一次；普通 VM_dev 等非 Owner 用量仍计入统计。
真实未过期 banner 始终阻止准入，35% 预留、Owner 并发 2、B 串行及 root hold 继续生效。
AGY 配额策略保持原样。

状态行（statusline）额度文件注入已废弃，默认不启用；仅在显式设置 `COCODB_CLAUDE_RATE_LIMITS_FILE` 时读取。

完整 catalogue/page 采样并处理全部 banner 后，服务才记录无 banner 的带时间实耗观测。
新 banner 的 raw 实耗若低于此前 5h 内的最高观测，记为 `accounting_coverage_gap` 并拒绝该校准更新；
有效样本的 0.9 安全系数及最近三样本最小值均受该 floor 约束。观测本身不直接提高旧校准或预算。
窗口采用 `(observed_at - window_seconds, observed_at]`，未来观测无效；过期观测不参与新的校准。
`owner quota` 的 `no_banner_floor`、`calibration_diagnostic` 与 `sampling_error` 可用于诊断；
后者包含缺项 session ID/原因。只有成功取完消息、零消息、从无 ledger 且更新时间严格超过 24h 的占位会话免报缺项。

schema 19 增加观测与不可变校准审计表及样本 floor，不回填历史观测。部署时若有仍在 5h 内的已核验历史事实，
操作员须在私有控制面用 `bin/cocodb-bridge-sa owner quota-import-observation --operator --json-file observation.json`
（或 `--json-file -` 从 stdin）导入，JSON 字段为 `source`、`observed_at`（epoch 秒或 ISO 时间）、
`weighted_tokens`、`provenance`（原始核验证据引用）。此入口采用下述相同 OS 私有 journal 认证，
不注册 Owner/Worker socket action；拒绝未来、过期、无效数值及冲突重放，保存实际 UID、journal 身份与导入时间。
导入是操作员对历史事实的确认，不通过当前 ledger 重建历史状态。

### Operator 接管 Neon Owner

在受信本地控制平面运行 `bin/cocodb-bridge-sa owner upgrade --operator --json-file request.json`。
此入口仅将已有 `single_neon` 升为 Claude primary 的 `dual_opus_neon`，不需要旧 Owner 签名。
`--operator` 表示操作意图；身份来自操作系统授予的私有 journal 访问权限：journal 必须已经存在，
目录由当前有效 UID 所有且无 group/other 权限，文件由该 UID 所有、不可被 group/other 写入，
路径不可含符号链接，并且调用者必须能直接读写它。带 Owner/Worker 凭据或 HAPI 会话身份的调用拒绝。
Owner/Worker 的 socket 平面不注册 `owner.upgrade`，自报 actor 标签不能获得权限。
隔离部署中，只有拥有 Docker admin 访问权的操作员能通过 `docker exec` 进入 core 私有状态卷；
受管会话必须继续只有 socket 访问权，不能挂载该卷或 Docker socket。同 UID 且能直接访问私有卷的进程属于此受信控制平面。

```json
{
  "task_ref": "org/repo#59",
  "request_id": "operator-59-upgrade-v1",
  "reason": "Neon unavailable; continue existing Worker artifacts",
  "to": "dual_opus_neon",
  "handoff": {
    "worktree": "/absolute/original/worktree",
    "head": "original HEAD reference",
    "dirty_refs": ["uncommitted:src/fix.py", "worker-result:operation-id"]
  }
}
```

`handoff` 可省略，此时沿用原 worktree；HEAD 和 dirty 引用由操作员提供，bridge 不运行 git 或重新派发 Worker。
干净且已提交的 worktree 可传原 HEAD 和空 `dirty_refs`。
已有 Worker 状态、结果摘要引用与 outbox payload 的快照会进入新的 Claude 业务输入，明确继续原产物、不要重做 Worker；
身份握手完成后按原受控投递流程送达，不依赖旧 outbox 自然转送。
Claude exhausted、owner_capacity 和并发准入仍生效，无容量返回 `quota_queued`，仅进入 Claude 队列。
接管时立即推进 epoch fence，实际 successor epoch 可以跳号；Neon 保持静默，恢复后已有接管不回迁，新任务恢复默认路由。

core 容器的调用示例（从宿主读取非秘密请求 JSON，经 stdin 输入；不把旧 Owner 凭据传入）：

```bash
docker exec -i --user 1000:1000 \
  -e COCODB_HAPI_TOKEN_FILE=/tmp/cocodb-hapi-settings.json \
  -e HAPI_PUBLIC_URL=http://127.0.0.1:3006 \
  cocodb-core /opt/cocodb/bin/cocodb-bridge-sa \
  owner upgrade --operator --json-file - < request.json
```

沿用服务既有的非秘密 `COCODB_MODEL_RESOLVER` 配置及可访问的 resolver 文件；若它仅配置在服务子进程，
须为该 `docker exec` 同样传入配置值。命令读取 core 已有的 HAPI token adapter，不创建新秘密。
相同 task/request ID 和相同请求重放不重复升级或派发；不同内容复用 ID 返回 `operator_request_conflict`。
`owner_events` 中的 `operator_upgrade` 记录 OS 来源/UID、请求、前后 mode/epoch 和结果，队列 admission 或重启恢复更新同一记录。
可用 `owner inspect --json-file inspect.json`（`{"task_ref":"org/repo#59"}`）或控制平面只读查询事件核验；
`created` 表示会话已创建，业务输入仍遵守身份握手，`provisioning` 表示须等待既有对账。

router/owner/worker 经 bridge 发评论（task-message、resign）时，引用的 Issue/PR 必须是本 Issue、其子 Issue、正文或人类评论中出现的引用，或正文明确引用本 Issue 的 PR/Issue，否则拒绝（`reply_scope_violation`；无法核实时 `reply_scope_unverified`）。

双容器 Owner 的 review 全链路经 `owner.sock`，无需宿主 HAPI 凭据；作者 operation、共享快照目录、上传正文、30 秒可续轮询和租约回收见 [WORKFLOW.md §4](WORKFLOW.md#4-pr-审阅与工作树)。SA Router 的生产 Owner 模式拒绝直接派发 Worker 或 reviewer；PR 后续和修复交接由 Owner 保留原 Worker 上下文处理。

宿主操作员隔离调用 `bin/cocodb-bridge-sa` 时，可显式设置 `HAPI_PUBLIC_URL`、`COCODB_JOURNAL`、`COCODB_JOURNAL_REGISTRY`、`COCODB_HMAC_KEY_FILE`、`COCODB_GH`、`COCODB_RESULTS_REPO`、`COCODB_PROJECT_ORG`、`COCODB_PROJECT_NUMBER`、`COCODB_CONTRACT_REF` 和 `COCODB_PROJECT_PAUSED_OPTION`；`COCODB_HAPI_TOKEN_FILE` 指向含 `cliApiToken` 的 HAPI 设置 JSON。覆盖 `COCODB_JOURNAL` 为隔离路径时，必须同时将 `COCODB_JOURNAL_REGISTRY` 设为独立的绝对路径；未设置登记变量时，生产默认路径保持不变。令牌从文件读取，不在命令行传值。

会话的只读挂载旨在防误操作，不能作为同宿主 UID 的强安全边界。用量状态只监控和报告，不对任务限流。发布到远端的 Markdown 成果还须确认本地 AGENTSDB/qmd 可读取，远端推送成功本身不能证明本地检索已同步。

## Issue 标签规范

标签分三个正交维度，每个维度一个前缀，前缀后的拼写保持原样（如 `proj:VM_dev`）。规则全部在 `bridge/labels.py`，由纯脚本执行，不经 agent 判断。

| 维度 | 取值来源 | 示例 |
| --- | --- | --- |
| `proj:` | workspace 路径段：从末段向上取第一个能代表项目的段，跳过工单哈希、纯数字段和 `work`、`owner`、`worker`、`worktrees`、`*-worktrees` 等容器段，不取家目录和用户名 | `/home/cclt/dev/VM_dev/qemu-xen` → `proj:qemu-xen`；`~/soft/cocodb-worktrees/owner/<工单>` → `proj:soft` |
| `branch:` | 分支名中的产品词元：`vas`、`vasN`、`ecarx`、`eap`。分支名里没有已知产品时不加该维度，避免产生一次性标签 | `amd-temp-vas-staging` → `branch:vas`；`cosdb-vas3-dom0-20261023` → `branch:vas3` |
| `type:` | 固定集合：`sa-dev`、`review`、`regression`、`ops` | `type:sa-dev` |

新增产品词元、类型或别名，须修改 `bridge/labels.py` 并走 PR。

**同义比对**：比较时统一大小写和分隔符，并查别名表（`vmdev`→`VM_dev`、`qemuxen`→`qemu-xen`）。与已有标签同义时沿用已有拼写（`reused`）；名称相同但含义不同时（如已有 `proj-x`，期望 `proj:x`）只报告，不新建也不附加（`skipped`）。比对对象是仓库标签列表；GitHub 会保留历史任务建过的标签，所以已关闭任务的标签也在比对范围内。

**子 Issue 继承**：`work-item create` 建成子 Issue 后，先继承父 Issue 的全部标签，再加上子 Issue 自己的维度（`--workspace`、`--branch`、`--type`）；子 Issue 指定的维度会替换父 Issue 同一维度的值。标签在 Issue 建成后写入，失败只记在回执的 `labels` 字段，不影响建单。已建成的子 Issue 再次执行 `create` 不会补标签，需要时用 `labels inherit` 修复。`--project` 仍只表示 vault 项目，不生成标签。

**整理现有 Issue**：

```bash
bin/cocodb-bridge-sa labels plan --repo OWNER/REPO --state all
bin/cocodb-bridge-sa labels plan --repo OWNER/REPO --mapping-file mapping.json
bin/cocodb-bridge-sa labels apply --repo OWNER/REPO --mapping-file mapping.json --dry-run
bin/cocodb-bridge-sa labels apply --repo OWNER/REPO --mapping-file mapping.json
bin/cocodb-bridge-sa labels inherit --repo OWNER/REPO --parent 53 --child 70 --type review
```

`mapping.json` 的格式为 `{"<Issue 号>": ["proj:…", "branch:…", "type:…"]}`，由负责人按真实归属逐条判断（如导入的 #32–#48）。映射里的每个标签都必须符合上述规则，编号必须是该仓库的 Issue；PR 编号会被拒绝。`plan` 只读，输出待新建标签、逐 Issue 增补、同义冲突、未被使用的 GitHub 默认标签，以及可直接放入签名简报的 Markdown 表（`brief` 字段）。`apply` 只新建计划内的标签并逐 Issue 附加，从不删除标签，中断后可重跑。删除默认标签（如 `good first issue`）前，须先在简报中列出待删清单并获确认，再另行执行。

**Owner 与 daemon 模式**：`labels` 与 `work-item` 一样经 `owner.sock` 交给 daemon（`task.labels`）。daemon 只接受本任务所在仓库的 `plan` 和 `apply --dry-run`，以及父 Issue 为本任务的 `inherit`；`inherit` 的子 Issue 还必须是本任务登记过的工作项。带 Owner 凭据执行真实 `apply` 时返回 `labels_apply_host_only`：跨 Issue 的批量写入在签名简报确认后由宿主操作员执行。

Project 视图直接按标签筛选，无需新增 Project 字段。

## Atlassian 只读读取

本链路对 Atlassian 严格纯只读，代码不含任何 Atlassian 在线写路径：`atlassian-read` 仅调用只读工具 `getJiraIssue` / `getConfluencePage`，`atlassian-report` 仅写 GitHub Issue 与 journal；daemon 模式下 `result` 记为 `skipped: daemon_mode`。任何 Atlassian 在线写操作（评论、改状态、创建/修改/删除、上传等）均不属于本链路，必须另行由用户逐条审阅并显式确认后执行。

Owner 用 `tool_user` / `flash` 档派发读取者，固定 remit 加载 `$amd-atlassian`，精确读取 Jira 或 Confluence 对象；读取者的最终回复就是中文摘要，不直接在 GitHub 发言。支持 `amd`、`amdhub`（别名 `amd-hub`），每次最多两个编号。

```bash
bin/cocodb-bridge-sa atlassian-read --repo OWNER/REPO --issue 52 \
  --site amd --key SWDEV-123 --contract-revision p9-e1
bin/cocodb-bridge-sa atlassian-read --repo OWNER/REPO --issue 52 \
  --site amdhub --object page --key 123456 --prepare-only --contract-revision p9-e1
bin/cocodb-bridge-sa atlassian-report --operation-id OP --repo OWNER/REPO --issue 52 --wait
```

`--task` 默认取 `COCODB_OWNER_TASK_REF`，否则为 `OWNER/REPO#52`；合同修订可由 `COCODB_CONTRACT_REF` 提供。`--dir` 须为绝对路径，默认在当前目录的 `atlassian-read/<请求摘要>` 下创建；可选 `--machine`。`COCODB_ATLASSIAN_SKILL` 可覆盖技能的绝对目录。`--prepare-only` 只打印 remit 和派发参数 JSON，不创建工作目录、不派发；其中的临时 remit 文件用后删除（`COCODB_SA_READONLY=1` 时两个入口在进入 Python 前即被拒绝，`--prepare-only` 亦不例外）。

`atlassian-report` 从既有 `inspect` 读取完成的摘要，首行须为 `## Atlassian 只读摘要（amd）` 或 `## Atlassian 只读摘要（amdhub）`，非空末行须严格等于 `未对 Atlassian 做任何在线写入。`，再经 `task-message` 发布到指定 Issue。有 Owner 凭据时由 bridge 确定 Owner 身份，否则使用 worker 身份与 operation ID；非 daemon 模式下发布后尽力登记 `result`，登记失败记录在输出 JSON，不改变已发布状态。daemon 模式下 `atlassian-report` 须以带 Owner 凭据的 Owner 会话运行（无凭据时 bridge 返回 `owner_role_mismatch`），摘要以 `task-message` 发布为准，跳过不支持的登记回调，输出 `"result": {"skipped": "daemon_mode"}`，operation 状态由 daemon 侧维护。`--wait` 默认最多等待 1200 秒，每 15 秒轮询，可用 `--timeout`、`--interval` 调整。该模块不直接访问 journal，两个入口在进入 broker/daemon 回调路由前先经前置 `COCODB_SA_READONLY` shell 闸门检查，其余沿用既有回调路由。

生产 `~/.config/cocodb-bridge/session-sandbox.json` 需运维同步示例配置：在 `writable_paths.dsh_worker` 增加 `~/.mcporter`、`~/.npm`；本变更只更新仓库示例，不修改生产配置。`status` 刷新 token 及 npm 缓存需要这两个可写目录；若遇 EROFS/EACCES，读取者必须停止并报告，不换调用方式重试、不运行 `auth`/`logout`，避免 refresh token 轮换后无法保存。

P9 工作树以宿主 Git 2.34.1 的实际行为为准；宿主 `/tmp` 位于根文件系统 ext4，构建锁由宿主 controller 持有。Worker 角色的 `writable_paths` 仅可加入本任务目标仓的公共 `.git`，不得包含 `cocodb-bridge` 或 SA 生产仓；这是防误操作层。E5e 的 Git 写边界已撤回，生产控制面由 E5c 的 PR-only 与漂移检测兜底。

部署准入读取 bridge 仓库的 `sa-pin.json`（`repo`、`commit`、`tree`），要求 manifest 的 SA commit/tree 与 pin 一致。bridge commit 必须位于本地 `origin/main` 历史中，并通过 `$COCODB_GH` 查到关联的已合并 PR 和至少一名非作者的 APPROVED 审阅。`--bridge-remote`、`--bridge-branch`、`--min-approvals` 可覆盖默认值，也可设置 `COCODB_BRIDGE_REMOTE`、`COCODB_BRIDGE_BRANCH`、`COCODB_MIN_APPROVALS`。测试夹具可设置 `COCODB_TEST_FIXTURE=1` 后显式传 `--allow-unmerged-for-test`；receipt 会记录旁路标记。

周期调用 drift checker 时配置 `COCODB_CURRENT`、`COCODB_SA_HOLD_FILE`、`COCODB_DRIFT_ALERT_REPO`、`COCODB_DRIFT_ALERT_ISSUE` 与 `COCODB_GH`。当前 SA hold 消费点在 `src/executor/dsh.ts:282`；全局漂移 hold 使用其 fail-closed 格式中的 `held_threads: ["*"]`，并保留原有 hold 条目。
