# Terminal task guard (journal schema 18)

Task closure is explicit and independent of Worker completion or Owner attempt
cancellation. Schema 18 adds `task_lifecycle`; migration from schema 17 is additive
and leaves existing tasks unverified. It does not infer completion from historical
attempts. Deploy manifests must allow journal `[17,18]` and run the existing
isolated forward migration check before activation. There is no automatic data
cleanup during migration.

Run these commands inside the existing private control plane, with
`COCODB_JOURNAL` pointing at its private journal. The OS principal must own the
private directory and journal, exactly as for `owner upgrade`; no old Owner
credential is needed. `--operator` expresses intent, not identity. Managed
Owner/Worker environments and both socket planes cannot invoke these operations.

After the looper closes a parent Issue through its existing GitHub close path,
confirm CLOSED and durably record the task terminal state:

```sh
printf '%s\n' '{"task_ref":"org/repo#56"}' |
  cocodb-bridge-sa owner terminal --operator --json-file -
```

This command only reads GitHub; it does not close the Issue. OPEN returns held /
`github_open`; errors or missing/unknown state return held / `github_unverified`.
The looper should require `status: terminal` before treating recording as complete.
There was no unified GitHub close command in this bridge. Both existing CLOSED
observation exits (`poll.project_state` and `poll.sweep`) now also record terminal
state, including parent Issues without child work items when polled directly.

Once after deployment, clean the known closed list (replace `org/repo` with the
actual repository), or scan at most 100 legacy Owner/queue task references:

```sh
printf '%s\n' '{"task_refs":["org/repo#52","org/repo#53","org/repo#54","org/repo#56"]}' |
  cocodb-bridge-sa owner cleanup-terminal --operator --json-file -
printf '%s\n' '{"scan":true}' |
  cocodb-bridge-sa owner cleanup-terminal --operator --json-file -
```

Scan refuses more than 100 candidates before changing anything. In that case,
enumerate distinct `task_ref` values from `owner_slots`, `secondary_owner_slots`
and `owner_quota_queue` in the private journal, then pass explicit `task_refs`
batches of at most 100 to `cleanup-terminal`. Cleanup accepts journal terminal state as the primary
signal, even if GitHub later errors or says OPEN. Otherwise it freshly verifies
GitHub CLOSED, records closure, and then cleans the task. OPEN is skipped; unknown
is held. Inspect each task receipt, including held entries, even when the command
returns overall `status: ok`.

Cleanup changes stale Owner slots to stopped, advances each role's epoch fence,
ends/supersedes old Owner instances, cancels live Owner operations, and removes
that task's quota queue entries. Audit events contain the OS operator identity,
epochs, and removed queue count. Repeating cleanup causes no further fence or
audit when already clean. Worker operations, worktrees/leases, assignments,
inputs, outbox payloads and files are retained. This is journal fencing, not an
HAPI process stop; use the existing formal stop path for any still-live process.
Both roles are fenced in the same cleanup transaction; terminal guards prevent
new roles afterward. The existing audit's per-role `fences` are retained without
an additional idempotence ledger. GitHub verification records `task_terminal`;
the explicit operator command additionally records `operator_terminal`.

Delivery, resume, input reconciliation and Worker outbox flush also honor journal
terminal state without a GitHub lookup. New inputs remain held; queued/held input
evidence and Worker results/outbox payloads remain intact. Completed Workers do
not wake an Owner or retarget their outbox after task closure.

Drain checks task eligibility before takeover, provisioning reconciliation and
queue admission. Automatic upgrades and restart compensation also check it.
The GitHub secondary check uses the existing `issue_tree.api`/GH runner, with a
10-second subprocess timeout and a journal cache of OPEN/unknown observations for
30 seconds. Poll observations refresh the same cache. CLOSED is persisted as
terminal and never expires; a later OPEN does not automatically reopen the task.
Unknown verification never grants automatic takeover or marks a task completed.

The explicit closed list excludes #42. During a scan, verified OPEN #42 is skipped
without changing its Owner epoch/status or quota entries. Unknown #59/#60 remain
held and their existing root holds are retained. No issue numbers are hardcoded.
