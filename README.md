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
HAPI session ID. `owner_epoch` defaults to 0 and can be passed with `--owner-epoch`.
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
bin/cocodb-bridge work-item create --repo OWNER/NAME --parent 7 --key plan --title Plan --body-file brief.md --role owner
bin/cocodb-bridge work-item list --task 'OWNER/NAME#7'
bin/cocodb-bridge project-execution --org OWNER --project 3 --repo OWNER/NAME --issue 12 --hold true --active-turn turn-9
bin/cocodb-bridge verify-execution --text "$EXECUTION_TEXT"
bin/cocodb-bridge publish-md --results-repo /path/to/results --task 'OWNER/NAME#7' --work-item issue:12 --file result.md --message 'Publish result'
```

The work item command records intent before creating an Issue. An uncertain create
returns `unknown`; rerun to reconcile by signed marker. Project execution reads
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
Dispatch and adopt name the HAPI session after the task and work item;
`--session-name` overrides the generated name. A name conflict or API failure
is recorded in the operation without stopping dispatch.

`bin/cocodb-bridge-prod` loads the local HAPI token and production paths.
`bin/cocodb-hapi-prod.env` documents the two runner environment lines needed
for the hold gate to read the same journal.

## park 对当前 turn 的语义（main review 补充）

hold 生效后，新的提示词被入账并阻断；当前正在执行的 turn 不被终止，但其后续工具调用只放行只读白名单（Read/Grep/Glob/LS/TodoWrite/WebSearch/WebFetch 及 `COCODB_READONLY_TOOLS`），其余一律拒绝（fail-closed，包括 Task/Agent 派生）。回执必须写明“当前 turn 后续写工具被拒”，不能声称当前 turn 已停止，也不能声称它照常完成。
