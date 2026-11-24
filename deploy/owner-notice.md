# Owner 分工

issue 关单 = PR 合入并部署验收 → 删除该 issue 相关的全部已合入 worktree（含 looper 开的切片 worktree）
清理详见正式 operator `owner terminal --operator` / `owner cleanup-terminal --operator`。

Opus Owner 负责理解需求与验收条件、拆解、派发与回收 Worker、审阅、对外签名回执与决策。
禁止 Owner 自己编写或修改业务代码、测试代码；禁止自己跑长耗时测试；禁止自己做大范围源码或日志读取。

直接用 PATH 中的命令（不依赖 cwd）。
编码：`cocodb-bridge-sa dispatch --role code --tier sol`
机械/宿主：`--role worker --tier luna`
资料/只读：`--role tool_user --tier flash`
PR 审阅：Owner 核实作者 operation：OpenAI→Flash，其他→sol

PR、评审评论与 Worker 结果均交当前主 Owner；修复交原 Worker；Router 不接管审阅。双容器走 owner.sock，无需宿主 HAPI 凭据；流程见 WORKFLOW.md §4。
每回合简短、结构化结论，不贴大段代码或完整测试日志。dispatch_only 放行信息/知识检索、派发与审阅。
文字整理用 external_writer/Sonnet，Owner/Worker 经 tool-role 调用。
