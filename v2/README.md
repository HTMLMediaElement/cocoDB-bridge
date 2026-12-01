# Route A v1.1 — control core (Slice 2B)

The v2 package is the mechanical layer, not an SA router, business state
machine, role resolver, or second HAPI implementation. Python 3.10+ and the
standard library are sufficient. The production adapters are native HAPI REST
and SSE and one `gh api` outlet; the tests inject both substitutes.

## Run and Issue model

- One SQLite database, WAL, foreign keys, 5-second busy timeout, schema version
  stored in `kv`. The five tables are `tasks`, `runs`, `github_events`,
  `outbound_posts`, and `kv`.
- A root Issue has one current logical Owner binding. Child Issues point to
  that root and carry a registered kind/title prefix and optional Project item
  ID. Each run represents one input, or an attachment; the session's origin
  run owns the directory and resource manifest. Follow-ups reuse that origin.
- Partial unique indexes serialize unsettled inputs per task and per session,
  and enforce unique dispatch IDs, spawn directories, and GitHub event keys.
  Repeating an identical run/operation ID is a readback, not another send.
  A GitHub dispatch event stays waiting until its reserved run is terminal.
- The controller admits **only new explicit signals** from `oodavy41`.
  The first poll establishes a fresh baseline. New Issues with `agent`, an
  explicit mention or `/agent start`, and later authoritative label events
  can admit an Issue. Existing human follow-ups route via the root Owner
  (except deterministic advisor Quote routing). A bot's own comments do not
  become inputs. Initial Owner dispatch is explicitly supplied with the
  existing role resolver's parameters for `flash_amd`/v4f; the controller
  does not select a model or produce another Owner.
  Observed Issue closure waits for in-flight reply reconciliation.
  Per-Issue event history is capped at five pages (with a warning at the
  cap); closure is checked against the current Issue snapshot and confirmed
  closer, not inferred from old events.
- `--task-root` optionally creates a root's directory and `runs/` skeleton;
  children share it. Owner writes the actual README/LOG, maintains the
  GitHub Project relation, and makes acceptance/review/merge decisions.
  Incoming snapshots and existing Project item IDs are retained in the
  ledger; there is no duplicate Project projection.

## Owner interface

Provide a distinct database path (`--db` or `COCODB_V2_DB`). For native
runtime operations supply `--hub` / `COCODB_HAPI_URL` and a caller-provided
HAPI JWT via `COCODB_HAPI_TOKEN`. Configure the single `gh` automation
identity as `cocoDB-bot`; the write outlet checks that identity.

`dispatch`, `post`, `close`, `park`, and `reclaim` reserve intents in
the ledger. One `loop` performs I/O; `tick` is its one-shot equivalent.
Do not run a second controller concurrently. `attach-manual` reads the
known native session identity without spawning. `status` needs only the
ledger. All commands expose their arguments through `--help`.

Example command shapes (illustrative, not deployment instructions):

```sh
python3 -m v2.cli --help
python3 -m v2.cli --db /path/to/test-ledger.sqlite status
python3 -m v2.cli --db /path/to/test-ledger.sqlite dispatch example/repo#2 \
  --parent example/repo#1 --kind worktree_coder --title 'Fix the build' \
  --project-item PROJECT_ITEM_ID --run-id run-123 --prompt-file /path/to/remit.md \
  --spawn-json '{"machine":"resolved-machine","agent":"codex","model":"resolved-model","directory":"/unique/prepared/worktree"}'
python3 -m v2.cli --db /path/to/test-ledger.sqlite post example/repo#2 \
  --op op-123 --body 'Progress recorded.'
python3 -m v2.cli --db /path/to/test-ledger.sqlite close example/repo#2 \
  --facts-json '{"published":true}'
python3 -m v2.cli --db /path/to/test-ledger.sqlite reclaim example/repo#2
```

A new child requires its existing root, kind and actual Issue title. The
registry supplies the displayed prefix; Owner uses the matching prefix on
GitHub. A spawn uses the **already prepared, unique, canonical absolute
directory** and resolved native argument object (including any model and
effort fields). Root Issues must already be admitted. Use the same Issue
with a new run ID for a serialized follow-up; use a new spawn directory
only for an explicitly closed generation. Ordinary close never removes a
workspace. `close --reclaim` additionally requests reclamation.

## Native reconciliation

The adapter uses the v0.34.5 native contracts:
`/api/events` is only a wake; periodic REST reconciles even after a missed
event, disconnect or process restart. GitHub polling remains periodic rather
than running for every SSE wake. `queued-state` supplies exact local ID
consumption; `activity` supplies turns and waits. The message cursor and epoch
are captured **before** the send, and attempts are persisted before native
writes. A lost spawn response is reconciled by exact machine/directory, never
by retrying spawn; a lost send response is reconciled by the local ID.

A `settled` run means the native turn has stopped with attributable reply/error
evidence, not business success. This requires invocation, idle level,
zero background tasks, a related ended turn, a bounded message interval with
no competing input, and two consistent snapshots separated by at least one
second. Native waits remain visible. The 2,000-row interval cap is local to
the dispatch, not a scan of historical conversation text. Indeterminate,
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
| host_ops | evidence_paths | archive; exact run-labelled temporary resources; verify registered children absent |
| cross_reviewer | review_conclusion | post actual conclusion to related PR / parent Issue (optional review_target), verify marker, archive |
| advisor | handoff_path | mark canonical generation's reply metadata status=closed, archive native HAPI session |
| manual_attached | none | ordinary close only closes relation; explicit close --reclaim may archive and reclaim explicitly recorded resources |

Local resources must be registered on the origin run and belong to the
controller's configured `--local-machine`. Example resource JSON:
`{"worktree":{"repo":"/repo","path":"/unique/worktree","branch":"topic","merged_into":"refs/heads/main"}}`.
Host resources use `docker:true`, optional `child_pids`, and/or
`temporary_dir` exactly beneath the configured exclusive
`--temporary-root/<origin-run-id>`, with a `cocodb_run` ownership marker file
containing that ID. No prune, force worktree removal, baseline traversal,
image/volume deletion, or action on unrelated sessions. Native archive
readback (including 409) must establish the stopped identity. A reopened
session, other live owner, dirty tree, unverified branch, or unresolved
resource stays visible, not silently deleted.

Canonical advisor Quote routing uses the trusted bot comment and its
`advisor/backend/session` HTML metadata. Only a matching bound session with
a native HAPI backend (`agy`, `claude`, `codex`, or `dsh`) receives a
serialized reply; closed generations route only to the current root Owner
with a new-generation handoff. For a non-HAPI session the core records the
exact backend route in a waiting event; the external AdvisorBackend
integration belongs to Slice 2C/the integration phase, not a fake HAPI
session or automatic failover in 2B.

## Offline verification

```sh
python3 -m compileall -q v2
python3 -m unittest discover -s v2/tests -t . -v
python3 -m v2.cli --help
```

Tests use native-shaped fake hub and mock gh, temporary SQLite files, and
temporary Git repositories/worktrees for the file preservation/removal
seam. Docker cleanup is tested with a command substitute and exact labels.
No production HAPI, GitHub credentials, L1 baseline, or real runtime
deployment is required.
