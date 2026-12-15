# Route A v1.1 — control core and advisor integration (Slices 2B–2E)

The v2 package is the mechanical layer, not an SA router, business state
machine, role resolver, or second HAPI implementation. Python 3.10+ and the
standard library are sufficient. The production adapters are native HAPI REST
and SSE and one `gh api` outlet; tests use local substitutes.

## Run and Issue model

- One SQLite database, WAL, foreign keys, 5-second busy timeout, schema version
  stored in `kv`. The five tables are `tasks`, `runs`, `github_events`,
  `outbound_posts`, and `kv`.
- A root Issue has one current logical Owner binding. Child Issues point to
  that root and carry a registered kind/title prefix and optional Project item
  ID. Each run represents one input, or an attachment; the session's origin
  run owns the directory and resource manifest. Follow-ups reuse that origin.
- Partial unique indexes serialize unsettled inputs per task and per session,
  and enforce unique dispatch IDs and GitHub event keys. Each coder input
  acquires a machine/directory reservation in the same transaction. The
  separate `runs.writer_held` flag survives uncertainty. Confirmed quiescent
  settlement, verified archive or cancellation before work starts releases it.
  Owners and readers may share a root.
  Repeating an identical run/operation ID is a readback, not another send.
  A GitHub dispatch event stays waiting until its reserved run is terminal.
- The controller admits new open Issues and comments from `oodavy41`
  (case-insensitive), without labels, mentions or commands. The first poll
  establishes a fresh baseline; existing watermarks prevent bulk admission
  of old Issues. Other actors, bots and pull requests are ignored. Authorized
  follow-ups route via the root Owner (except deterministic advisor Quote
  routing). With a configured default Owner, admission reserves the first
  v4f run automatically, including on an admitted root still lacking an
  Owner when its next authorized open-Issue comment arrives. The controller
  uses the supplied resolved model specification, not a second role resolver.
  Observed Issue closure waits for in-flight reply reconciliation. If an
  already authorized Issue closure waits beyond 15 minutes, record
  `needs-human` with unsettled runs and advance the explicit close request;
  actual stop/archive still requires the normal confirmed readback.
  Per-Issue event history is capped at five pages (with a warning at the
  cap); closure is checked against the current Issue snapshot and confirmed
  closer, not inferred from old events.
- `--task-root` / `COCODB_V2_TASK_ROOT` configures a dedicated local Owner
  package root. Each admitted root gets `<owner>/<repo>/<number>/`, with
  `runs/`, `raw/<owner>/<repo>/<number>.json` (Issue + raw comments) and
  `context.json` (current ledger state, child, run, session, advisor and
  supplied Project pointers). Children share their root package. Raw JSON
  refreshes at first observation, on poll observations and confirmed outbound
  changes. A pending manifest is published before raw replacement, and only
  validated Issue + comment readback followed by successful manifest publication
  makes a refreshed snapshot ready. Failures preserve pending status and retry.
  The controller refreshes packages before initial Owner dispatch and after
  reconciliation, writes only mechanical JSON/skeletons, and never authors
  or overwrites README/LOG. Owner writes those via the designated vault
  guard and relays conclusions from workers, advisers and reviewers. People
  retain decisions outside the assigned remit. A ready package is refreshed
  after ledger changes, dirty snapshots and at least once per minute. Root
  starts always check their own complete package. On controller restart each
  tick refreshes up to two historical Issue snapshots in addition to changed
  Issues. Unverified snapshots stay pending. Projected runs omit prompts and
  transcripts.

## Owner interface

Provide a distinct database path (`--db` or `COCODB_V2_DB`). For native
runtime operations supply `--hub` / `COCODB_HAPI_URL` and a caller-provided
HAPI JWT via `COCODB_HAPI_TOKEN`. Native runtime commands reject missing
configuration before constructing clients; no token discovery or issuance.
The `gh` outlet defaults to `/home/cclt/.config/gh-cocodb-agent`, with
`--gh-config-dir`, `COCODB_GH_CONFIG_DIR` or `GH_CONFIG_DIR` overrides.
It does not inherit environment authentication or debug overrides; each
process confirms the canonical `cocoDB-bot` identity before its first write.

For automatic initial Owner dispatch, configure `COCODB_V2_TASK_ROOT` and
`COCODB_OWNER_AGENT`, `COCODB_OWNER_MODEL`, `COCODB_OWNER_EFFORT`, and
`COCODB_OWNER_MACHINE` (or `COCODB_LOCAL_MACHINE`). For v4f these are the
resolved `dsh`, `["provider/model","model-label"]` (JSON string), and
`medium` (the tier below this model's registry default; `low` if turns still
overrun). Without the default specification, initial dispatch stays manual.
Enable `--owner-project-cwd` / `COCODB_OWNER_PROJECT_CWD=1` to resolve the initial
Owner directory from the Issue's `proj:` label.
Strict directory admission is enabled by default; automatic Owners otherwise
still select their historical runtime directory and receive a visible
`sys-admission-*` rejection. Correct the project registration or Issue metadata
and comment on the Issue to retry admission.
For root DSH Owners on `flash_amd`, native, attributable technical errors
with recognized provider codes/statuses and no preceding text/tool activity
allow five retries after the initial attempt. Each retry has a durable distinct
local ID and one `sys-owner-*` notice. After those five retries fail, the circuit
switches the same idle session to `COCODB_OWNER_BACKUP_MODEL` when configured
(for example `["deepseek-official","deepseek-flash"]`). The default is empty:
after five retries the run stops for human review. The Issue receives a brief
warning before the configured model switch.
No new session is spawned. Refusals, unknown failures, ambiguous delivery,
turns with possible effects and backup failure stop for human review. Native
DSH errors containing only prose remain unknown; this does not classify prose
or prove provider-side availability. Switching configuration is read back before
reserving the next send. The existing D2 contract still governs delivery.

With project cwd enabled, the first run uses the resolved registered project
root; its Context Package remains under the configured task root. Without that
option it selects the task's `runs/owner-1` directory, which strict admission
rejects. Initial dispatch waits for the Context Package. Its remit contains the
Issue and triggering comment, if any.
Owner-directed turns use `owner_post` with stable operation IDs. An
`ack-<key>` plan is due within a minute for delegated or longer work.
The controller defers the final `reply-<key>` reminder while that turn's
delegations, supplements or their Owner callbacks are pending. Reply files
remain readable for existing clients. Lifecycle operations use the CLI or
a native authorized GitHub Issue close. At admission the controller
also adds a best-effort `eyes` reaction to the triggering Issue or comment as a
zero-model receipt; an unconfirmed reaction is logged and never blocks dispatch.

New outbound comments include a display-only **任务用量 / 当前用量** footer; the
task line names the acting role and its recorded `agent/effort`, so a comment
shows who executed it without opening the Context Package.
The task line uses the root and registered children in the ledger: distinct
bound sessions, dispatches, observed turn spans and normalized HAPI message
usage within binding intervals (partial coverage is marked); completed replies
use native turn usage or an explicitly approximate stable-interval delta,
and the mean includes only attributable replies.
The current line reads native `/api/usage/summary?range=7d`; passive summary
successes are cached for one minute and failures briefly. Quotas come only from
the Owner machine's persisted ledger snapshot, independently of network sampling.
The footer never requests quota endpoints, including on cold start or retries.
It shows Claude, Codex and agy separately (5h/7d used percentages, max bucket and
its reset, machine fetched time). dsh, kimi and cursor show `HAPI 无额度支持`;
no snapshot shows `未采集（运行 usage-refresh 采集）`, and snapshots older than
10 minutes show `过期（N 分钟前）` while retaining their observed values.
The footer never posts account labels or provider error text.
These observations, including HAPI's statistical
request counts, are not a billing ledger, scheduling budget or quota gate.
The full footer is frozen in the existing post body when the pending send is
claimed; retries compare the original source and read back the exact published
body with the op marker last. Previously sent/unconfirmed bodies are unchanged.

Quota collection is explicit and machine-wide:

```sh
python3 -m v2.cli --db /path/to/ledger.sqlite --hub https://hapi.example usage-refresh MACHINE_ID
# Explicitly override the default 600-second minimum (positive finite seconds):
python3 -m v2.cli --db /path/to/ledger.sqlite --hub https://hapi.example usage-refresh MACHINE_ID --min-interval 1200
```

Supply the runtime's `COCODB_HAPI_TOKEN` as for `tick`; the CLI never discovers
credentials. Use the same `--db` as the controller. Before probing, the command
prints a warning: HAPI probes **claude+codex+agy together**, and its Claude probe
can affect OAuth login state. It makes one machine quota request at
`/api/machines/:id/agent-quotas`, with no global fallback or background scheduler.
Snapshots and attempted collection times persist in SQLite `kv` under
`usage:quota:MACHINE_ID`. The default minimum is **600 seconds between attempts**,
including failures, across restarts. Concurrent calls reserve before network I/O;
an in-flight reservation also applies when the interval is explicitly shortened.
Failures return nonzero, retain the previous snapshot and keep the cooldown.
An explicit low-frequency collection still invokes the upstream active probes;
it cannot guarantee OAuth safety within HAPI itself.

Optionally set `COCODB_HAPI_LINK_BASE` to the HAPI **page** base, for example
`http://hapi.example:3006`, in the controller's `EnvironmentFile`. This adds a
**Worker sessions** block after the usage text, with
`<base>/sessions/<session_id>` links on one line per Issue: root first (Owner),
then children in ledger admission order (each Issue's kind). Distinct sessions
across generations of the same Issue share that line in run order, separated
by ` · `; a session reused by another Issue appears under each associated Issue.
Links come directly from the root and child runs, including
`settled`/`closed` runs and closed Issues, independently of usage coverage,
idle state or agent flavor. Missing usage samples do not hide recorded links.
No sessions means no empty block; link lookup failures omit the block without
blocking publication. The links freeze with the first send along with usage.
The base must have an `http` or `https` scheme and a nonempty network location,
with no query, fragment, `<!--` or newline. Surrounding whitespace and trailing
slashes are trimmed. Invalid bases log a warning and omit the block.
An unset or empty base disables links; it is never inferred from
`--hub` / `COCODB_HAPI_URL`, which configure the API address.
`COCODB_HAPI_LINKS` is stripped of surrounding whitespace; only `0` disables
the block even with a base. All other values (including unset, `false` and `no`)
leave it enabled when the base is valid.
**Public Issues expose the configured LAN address and session IDs**; configure
the page base only when that disclosure is intended. Opening a link still
requires network access to HAPI and its normal login.

`child-create`, `child-attach`, `dispatch`, `post`, `close`, `park`, and `reclaim` reserve intents in
the ledger. One `loop` performs I/O; `tick` is its one-shot equivalent.
Do not run a second controller concurrently. `attach-manual` reads the
known native session identity without spawning. `status` needs only the
ledger. All commands expose their arguments through `--help`.

Example command shapes (illustrative, not deployment instructions):

```sh
python3 -m v2.cli --help
python3 -m v2.cli --db /path/to/test-ledger.sqlite status
python3 -m v2.cli --db /path/to/test-ledger.sqlite child-create example/repo#1 \
  --op child-123 --kind worktree_coder --title 'Fix the build' --body-file /path/to/remit.md \
  --run-id child-123 --prompt-file /path/to/remit.md \
  --delegate-result-file /path/to/delegate-result.json \
  --machine resolved-machine --directory /unique/prepared/worktree
python3 -m v2.cli --db /path/to/test-ledger.sqlite child-attach example/repo#1 example/repo#3 \
  --op attach-123 --kind manual_attached
# For an already registered Issue without an active session generation:
python3 -m v2.cli --db /path/to/test-ledger.sqlite dispatch example/repo#2 \
  --parent example/repo#1 --kind worktree_coder --title 'Fix the build' \
  --project-item PROJECT_ITEM_ID --run-id run-123 --prompt-file /path/to/remit.md \
  --delegate-result-file /path/to/delegate-result.json \
  --machine resolved-machine --directory /unique/prepared/other-worktree
python3 -m v2.cli --db /path/to/test-ledger.sqlite post example/repo#2 \
  --op op-123 --body 'Progress recorded.'
python3 -m v2.cli --db /path/to/test-ledger.sqlite close example/repo#2 \
  --facts-json '{"published":true}'
python3 -m v2.cli --db /path/to/test-ledger.sqlite reclaim example/repo#2
```

A new child requires its admitted open root and registry kind. The controller
creates a prefixed Issue with a unique body marker and native parent ID, or
links an explicitly selected existing Issue whose title has the correct
prefix. Marker reconciliation reads all repository Issue pages and refuses
ambiguous or untrusted markers; only ordinary line-ending/trailing whitespace
normalization is accepted when comparing the recorded creation body. It never reparents an Issue or repeats an unknown create/link;
`status` exposes the child operation and confirmed Issue binding. A child is
registered for dispatch only after the native parent relation is read back.
Use the same op to reconcile, not a new op to retry an uncertain result.
If `child-create --op KEY` is already occupied by another root, the CLI uses
`<root-number>-KEY`; its JSON output reports that effective `op`. Repeating the
same command reads back the same reservation. An explicitly prefixed collision
still reports the existing conflict.
`child-attach` does not edit existing content or launch a session;
`attach-manual` binds the existing human HAPI session afterwards. Optional
Project item IDs are Owner-supplied pointers, not a second projection.
A new child also gets the orthogonal labels its own fields prove: `type:` from
the registered kind, `proj:` from `--workspace`, `branch:` from `--branch`.
A dimension with no field adds nothing, so omitting both flags keeps the old
behaviour. Labels are attached after the Issue exists, never removed, and only
when missing, so a repeated tick writes nothing. A failed attach leaves the
child operation `waiting` for a retry instead of withholding the Issue, and the
receipt records it. Labels never feed admission or routing: `label` events stay
ignored.
Owner dispatch first calls `delegate.resolve(role=kind.role)` and saves its
JSON result unchanged. Pass that file with `--delegate-result-file FILE`, or
pipe the unchanged JSON to `--delegate-result-file -`; both require explicit
`--machine` and an **already prepared, canonical absolute `--directory`**.
The same flags work for `child-create`, `child-attach`, `dispatch`,
`advisor-start`, and `advisor-escalate`. The CLI consumes the raw resolver
object or its MCP envelope containing one JSON text block. Code reads
`resolution.runtime`, `execution_target`, `provider`, and `effort` directly;
do not extract or hand-copy agent/model/effort into another object. DSH gets a
compact JSON `[provider, execution_target]` model string. For agy only, a
missing or null target uses the runner's native default by omitting `model`
on REST spawn, even when the static resolver lacks a catalog and reports
`peer_supported=false`. Supply the native catalog to pin a specific agy
model. Explicit resolution errors and empty strings are rejected.
Other paths require a concrete supported target. The adapter maps Codex effort,
drops Cursor spawn effort, and sets DSH effort after spawn. A read-only
resolution or read-only kind requests `plan` for Cursor, Claude and agy and
`read-only` for Codex and DSH. These are backend launch modes. The controller
does not attest OS sandboxing or retroactively change running sessions.
`child-create` and `child-attach` reject `--spawn-json`. For child dispatch,
the resolver result's top-level `role` must match the configured kind's `role`.
`--machine` and `--directory` are valid only with `--delegate-result-file`;
there is no CLI model override. Provided raw model values must be nonempty
strings; DSH requires exactly two nonempty strings in compact tuple JSON.
Root Issues must already be admitted. Use the same Issue
with a new run ID for a serialized follow-up; a new session generation requires
the previous generation to be explicitly closed. Root origin reservations prepend
the static [v4f Owner rules](prompts/v4f_owner.md) and root/Context Package
pointer to the explicit remit; ordinary follow-ups and child dispatches do
not repeat the rules. If a task root is configured, initial root dispatch
waits for its mechanical package and all related Issue snapshots. Use the same configured
task root for reservations and the controller. The unit template provides
a local runtime package root, not a deployed service. The static Owner prompt
is tested against a 1100-byte budget; the 800-character limit applies to the
explicit remit the Owner sends to a Worker. Ordinary close never removes a
workspace. `close --reclaim` additionally requests reclamation.
Reservations without a session or any startup attempt can close without kind
completion facts; an attempted spawn with unresolved identity remains visible.
Bot comments and Issue creation remain ignored, while bot closure events for
registered tasks synchronize local closure and the Context Package.

### Managed supplements

The controller is the only sender for managed inputs. Use
`owner_supplement(parent, issue, after_run, run_id, prompt[, supersedes])`
or the equivalent local command. Never send `ping_peer` or a peer receipt
into a managed conversation. HAPI still allows shared access, so conflicting
inputs observed during a turn prevent settlement.

```bash
python3 -m v2.cli --db /path/to/test-ledger.sqlite supplement example/repo#2 \
  --after-run run-123 --run-id correction-1 --prompt 'Also check restart recovery.'
python3 -m v2.cli --db /path/to/test-ledger.sqlite supplement example/repo#2 \
  --after-run run-123 --run-id correction-2 --supersedes correction-1 \
  --prompt 'Check recovery after both worker and controller restarts.'
```

Anchor each addition to the latest worker run or waiting tail. Only the
waiting tail can be replaced, using its original predecessor and the full
revised text. Reuse the same ID and text for readback. Each accepted
supplement waits for its predecessor to settle, then reserves its own normal
run atomically. `reserved` points to that run for delivery status. Owner
or child rotation invalidates pending instructions. Reviewer inputs count
toward the three-turn cap. An intermediate result with a pending correction
does not generate a final callback. Blockage remains visible.

### Closure and recovery

Close and reclaim requests live in separate columns bound to their origin.
The controller compares the current request before archive and completion.
Missing sessions and unconfirmed spawns back off from five minutes to one
hour. Expiry authorizes a readback only. Old closures with unverifiable
source require a new explicit close or fresh GitHub verification.

`reconcile-issue-close OWNER/REPO#N` verifies the current GitHub Issue identity,
closure time and closer, then reserves close for that registered task only. It
repairs previously ignored events without replaying their payloads or creating
an Owner. It needs GitHub access but no HAPI token; the controller loop performs
native stop and refreshes the Context Package. Reopened Issues are rejected;
stale events from an earlier closure cannot close a later reopen/close cycle.
The verified closure source, Issue identity, closer, close time and native run
generation are retained in task metadata and the Context Package. That external
shutdown may bypass Owner business completion facts and review publication;
it does not manufacture `published`, a review conclusion or business success.
Owner `close` keeps the kind gates. Before native stop, the loop verifies that
the same GitHub closure is still current. Session ownership, actual archive,
unresolved spawn and explicit resource reclamation keep their existing rules.
Closing a root never supplies closure evidence for its children.

Inspect `block.reason`, `block.first_at`, `writer_held` and `recovery_actions`
via `status` or `owner_status`. Old blocks retain an unknown onset. Terminal
transitions record resolution and time. Explicit recovery and abandonment
each have a separate, idempotent Owner callback key. Existing deliveries
are never bulk replayed.

`reconcile-spawn RUN_ID --session-id SID` can bind a late registration
when the operator-selected session is the sole eligible new runner against
the saved pre-spawn snapshot. It never repeats spawn. The controller can
then deliver the original pending input on the open task. Without a unique
match the reservation stays held.

`reconcile-run RUN_ID` queries native queue/session/message evidence and updates
the ledger without sending input, resuming a session or retrying a model. It can
recover an indeterminate receipt only when the bounded transcript proves the
single matching `localId` and invocation, without contradictory queue evidence.
For a completed turn it waits for the existing separated stable snapshot
(normally one second); changing evidence remains pending. It requires the same
explicit HAPI URL/token configuration as `tick`.

Use `release-run RUN_ID --reason 'why this writer is being abandoned'` with
the same HAPI configuration to abandon a `needs-human` worktree_coder origin
or a dispatched follow-up bound to that same generation. A pending release
blocks reconciliation until stop is confirmed. The owned session must be inactive,
not thinking and have zero background tasks. After native archive and stop
confirmation, the run becomes `closed` with its original delivery evidence and
an audit receipt in `evidence.writer_release`. Repeating returns that receipt.
The next tick can dispatch the waiting child on its existing Issue. This does
not establish delivery or success, close the Issue, satisfy its gates or reclaim
the worktree. Close the old Issue generation normally before starting a new
generation on it. The abandoned session cannot receive further dispatches.

After an annotated root closes, the optional
`/home/cclt/ObsNotes/cc_notes/AGENTS/scripts/close_task_lifecycle.py` hook runs
asynchronously once per root generation/Vault binding. Its minimal invocation
contract is `python3 SCRIPT /absolute/vault/task/path`; canonical note updates
and moves belong to that script through the Vault guard. A missing script is
skipped, hook failures are logged, and closure stays complete. Set
`COCODB_CLOSE_LIFECYCLE=0` to disable it (including fixture environments).

Directory admission reads `--agents-db` / `COCODB_AGENTS_DB` (default
`/home/cclt/ObsNotes/cc_notes/AGENTS`). It discovers roots from
`projects/*/state/cursor/agents-env.md`; `--project-roots` /
`COCODB_PROJECT_ROOTS` optionally restricts them with a JSON mapping or
`project=/absolute/root` pairs. Every root must have the canonical registration
manifest, mounted status, matching normalized workspace, `PROJECT.md` and
`AGENTS.md`, plus migrated `AGENTS.md`, `.cursor/project`, `tasks`, relative
`.codex`/`.claude -> .cursor` links and the canonical `CLAUDE.md` import.
An explicit allowlist cannot replace registration. Owners require the exact
registered root. Coders may use descendants or managed worktrees; ops and
readers may also use explicit runtime `run`/`runs` directories with
`runtime_only:true`, `runtime_only_actor` and `runtime_only_source` supplied.
Owners and coders have no runtime exception. A registered root's ancestors do
not classify the root as runtime, and a normal `runtime` subdirectory is allowed.
Errors identify missing invariants,
legal roots and the corresponding Owner root; repair and retry the same `--op`,
including with corrected spawn arguments. `--no-project-roots-strict` is an
explicit compatibility switch for isolated tests.

## Native reconciliation

The adapter uses the existing HAPI REST contracts. A peer receipt can add
a message to the parent and aggregate multiple inputs. It cannot prove
per-input execution. Shared Codex turn IDs help detect conflicting inputs.
The other runtimes still need evidence from the bounded transcript.
`/api/events` is only a wake; periodic REST reconciles even after a missed
event, disconnect or process restart. Every complete SSE data frame (including
the connection verdict or gap) wakes REST. Reconnects intentionally do not
persist a replay cursor, since native REST is authoritative. GitHub polling
remains periodic rather than running for every SSE wake. `queued-state` supplies exact local ID
consumption; `activity` supplies turns and waits. The message cursor and epoch
are captured **before** the send, and attempts are persisted before native
writes. A short transactional claim serializes only spawn/identity resolution
for each machine/directory. Its durable `spawn:<run-id>` receipt records the
pre-spawn session IDs. Only a new session matching the machine, directory,
flavor and model may bind. Its full HAPI record must show a runner start, no
group leader and a creation time at or after the attempt. A returned ID must
also match. Lost responses require exactly one eligible candidate. Bound
sessions retain their ID, machine and directory checks across model changes.
Owners must never use HAPI `spawn_peer`. Only the controller dispatches managed work.
An ambiguous or unconfirmed spawn is never replayed. An unresolved claim holds
subsequent spawns for operator reconciliation. Bound Owners remain concurrent. A lost send
response is reconciled by the local ID.
If the pre-spawn session-list read fails before any spawn request, the claim is
released and the run stays pending for a safe retry; its detail retains the read
error. A saved snapshot or any uncertain native spawn outcome prevents release.

A `settled` run means the native turn has stopped with attributable reply/error
evidence, not business success. This requires invocation, idle level,
zero background tasks, a related ended turn, a bounded message interval with
no competing input, and two consistent snapshots separated by at least one
second. A read budget covers ten pages of up to 200 rows. A longer interval
resumes from its SQLite cursor, retaining a digest, input count and answer
evidence. Both passes must reach the same snapshot head. Changes restart
the scan and a reset blocks settlement. Long intervals can have incomplete
usage coverage. Active questions and background work still block completion.
Indeterminate,
contradictory/ambiguous consumption, unassignable output or history reset
go visibly to `needs-human`. The 10-minute recovery window for `hub_restart`
and `expired` is anchored to the relevant REST turn end; after it elapses,
unconfirmed completion goes through the same snapshot/ambiguity checks.
The 15-second queue grace is not proof of delivery. These are native lifecycle
checks, not business timeout policies. Expiration alone is not an exit.
Transport failures and long-running warnings do not mark a run failed.
The concurrency cap counts only native `thinking`
turns, not ledger rows or idle sessions.

## Kind hooks

`kinds.json` declares prefixes, executor role/tier, gate facts and hook names.
Gate facts are supplied by Owner for the current generation, not inferred
from text. In particular:

| Kind | Close fact(s) | Closure / explicit reclamation |
| --- | --- | --- |
| worktree_coder | published; android_integrated if android; review_accepted if review_required | archive; remove only registered clean linked worktree; delete local branch only if verified merged |
| external_comms | draft | Draft only. Return the text to the Owner and archive without sending it externally. |
| host_ops | evidence_paths | archive; exact run-labelled temporary resources; verify registered children absent |
| cross_reviewer | review_conclusion | post actual conclusion to related PR / parent Issue (optional review_target), verify marker, archive |
| advisor | handoff_path | confirm provider stop or native HAPI archive, then mark canonical reply metadata status=closed |
| manual_attached | none | ordinary close only closes relation; explicit close --reclaim may archive and reclaim explicitly recorded resources |

Local resources must be registered on the origin run and belong to the
controller's configured `--local-machine`. Example resource JSON:
`{"worktree":{"repo":"/repo","path":"/unique/worktree","branch":"topic","merged_into":"refs/heads/main"}}`.
Host resources use `docker:true`, optional `child_pids`, and/or
`temporary_dir` exactly beneath the configured exclusive
`--temporary-root/<origin-run-id>`, with a `cocodb_run` ownership marker file
containing that ID. No prune, force worktree removal, baseline traversal,
image/volume deletion, or action on unrelated sessions. Native archive
readback must establish the stopped identity. Runner-owned sessions require a
successful native archive cleanup receipt as well as archived/idle/inactive
REST state; even cached archived metadata cannot turn a lost response or
`archive-cleanup-unconfirmed` into success. Native archive retries reconcile
cleanup. A legacy inactive 409 for a non-runner may be accepted only after
exact archived readback. A reopened
session, other live owner, dirty tree, unverified branch, or unresolved
resource stays visible, not silently deleted.

## Advisor Owner interface

The Owner reserves new advisor generations on a previously linked advisor child of an admitted
root. The same controller performs all I/O on its ticks; new backend preference
is pinned at reservation, and the existing run table serializes subsequent
inputs. No additional ledger tables or native HAPI lifecycle are introduced.

```sh
python3 -m v2.cli --db /path/to/test-ledger.sqlite advisor-start example/repo#2 \
  --parent example/repo#1 --title 'Choose approach' --run-id advice-1 \
  --subject 'Build decision' --context-file /path/to/context.md --question 'Which option?' \
  --delegate-result-file /path/to/neon-delegate-result.json \
  --machine resolved-machine --directory /unique/prepared/advisor
python3 -m v2.cli --db /path/to/test-ledger.sqlite advisor-reply example/repo#2 \
  --run-id advice-2 --question 'Why?'
python3 -m v2.cli --db /path/to/test-ledger.sqlite advisor-close example/repo#2 \
  --handoff-path task/runs/advisor-handoff.md
```

The configured controller processes these reservations via its existing
`tick` / `loop` (not a concurrent second controller). Neon uses `hapi_agy` with
the unchanged delegate result, including its valid omitted-model semantics.
For explicit Owner escalation use `advisor-escalate` with the Context
Package/handoff and the selected native advisor's delegate result.
Retired WebUI backend preferences are rejected; existing bindings
are never rebound to another backend. See [advisor/README.md](advisor/README.md).

Canonical advisor Quote routing uses trusted bot comments and exact
`advisor/backend/session` metadata, constrained to the current root and
bound advisor origin. A managed external reply is dispatched only to the
matching backend; native choices reuse D2. A mismatched managed binding
becomes `needs-human`, not a fallback or a native HAPI send. A confirmed
closed generation routes the question and original metadata to the root
Owner to pack a new topic, never resumes the old session. The canonical
advisor Quote takes precedence over a control-looking line in the quoted
follow-up.

An external operation with a lost result is visible `needs-human`, with no
blind replay. A result durably written before binding is reconciled from
that record. A known pre-send auth failure has no attempted external input;
the Owner may close the unstarted generation and reserve another after
login. A supplied handoff path is Owner evidence, not a claim that the
controller authored the handoff. A close with unconfirmed stop never writes
`status=closed`; pending comment readback can hold logical close even after
the provider stops.

## Offline verification

From the repository root, `bash scripts/slice_verify.sh [base_ref]` runs the host
core/advisor suites, Docker smoke, labelled-resource residue check and diff
checks. Set `COCODB_REVIEW_PATCH` to an absolute file path inside the caller's
owner task to freeze the review patch; an available canonical bloat helper adds
a compact JSON hint.

`bash deploy/release-v2.sh [--dry-run] [--skip-tests] REF` checks a clean source
tree and valid commit, creates the detached immutable checkout under
`/home/cclt/soft/cocodb-prod/<sha>`, runs core tests and installs the service
WorkingDirectory drop-in before restart/readback. `--dry-run` changes nothing;
`--skip-tests` skips the test step. Runtime workspace mappings are excluded from
the clean-source check. `COCODB_V2_PROD_ROOT` and `COCODB_V2_SYSTEMD_DIR` override
the release and drop-in directories for fixtures.

```sh
python3 -m compileall -q v2
python3 -m unittest discover -s v2/tests -t . -v
python3 -m unittest discover -s v2/advisor/tests -t . -v
python3 -m v2.cli --help
bash docker/test/run-tests.sh --smoke
```

Tests use a loopback HTTP/SSE stub with native wire shapes, fake hub and mock gh,
temporary SQLite files, and
temporary Git repositories/worktrees for the file preservation/removal
seam. Docker cleanup is tested with a command substitute and exact labels.
No production HAPI, GitHub credentials, L1 baseline, or real runtime
deployment is required.

`[adv]` Opus escalation uses the HAPI `cursor` backend; historical `opus_claude`
bindings remain readable. `[adv]`/`[rev]` child generations allow 1–3 conversation
turns (origin plus at most two continuations), counted from SQLite runs per origin.
Existing run-id replay is idempotent; tool steps within each turn are unlimited.
A fourth new turn requires closing or starting a new generation.
