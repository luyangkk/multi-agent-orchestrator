# Live Workflow Integration (`workflow-live-v1`)

The offline planning layer remains available without a database. The explicit
live commands add transactional registration, database-derived observations,
guarded plan reconciliation, and bounded foreground monitoring.

**None of these commands calls a model, starts a worker, approves a gate, or
accepts an outcome.** Existing mao dispatch, routing, quota, workspace, and
settlement controls retain those responsibilities.

## Register an Approved Plan

First create a normal workflow bundle. Provide assignments separately:

```json
{
  "nodes": {
    "execute": {"principal_id": "implementation-agent", "adapter": "codex"},
    "review": {"principal_id": "independent-review-agent", "adapter": "codex"}
  }
}
```

Every node needs a canonical coordinator-selected principal and adapter.
Optional `model` and `effort` fields freeze those launch settings as well. Resolve
principals through the existing registry and selection policy; arbitrary labels
are not authentication of a provider account or proof of model diversity.
The assignments must preserve author/adjudicator/reviewer independence and
independent first proposals.

```bash
mao workflow register --bundle workflow-bundle --assignments assignments.json \
  --request-id register-01 --state-dir .mao --json
```

Registration verifies the plan, node context digests, and actual brief files.
It also regenerates protected prompt text from the frozen plan: rehashing a
tampered brief and manifest is not sufficient to pass validation.
It does not execute the bundle's argv:
registration uses mao's normal task APIs inside one SQLite transaction.
An interrupted or failed registration leaves no partially registered DAG.
Repeating the same request ID and payload returns the original receipt;
changing its payload is a conflict.

Register an initial, unstarted plan. Preserve the returned run ID. Bind each
task's actual TaskSpec and workspace separately before dispatch. Profiles are
not inferred from role names, and registration grants no source-write access.
Prefer absolute approved source paths, since workers may run in isolated task
directories rather than in the coordinator's working directory.
Managed dispatches must use TaskSpec-bound outcome settlement and local adapters. Generic remains
subject to its existing unowned-launch restrictions.

## Observe Actual State

```bash
mao workflow observe --run "$RUN_ID" --state-dir .mao --json
mao workflow advance --run "$RUN_ID" --state-dir .mao --json
```

`observe` reads a consistent SQLite snapshot, returning:

- The plan and assignments stored on the managed run.
- Every active node's actual attempts, dispatch state, and known principal.
- Sealed outcome settlement references for accepted nodes.
- Gates, pending verification, and relevant task/spec identities.
- A deterministic `state_digest` for compare-and-set reconciliation.

Worker claims and receipts do not become `accepted`. Normal exit without sealed
acceptance yields an explicit verification action. A replaceable failure requires
confirmed exit, coordinator rejection, and release of the workspace claim.
Unverified exits or unreconciled claims remain protected; the controller surfaces
the existing verification/release steps rather than discarding them.

`advance` combines the projection with deterministic next-action rules. It pauses
inactive runs and surfaces gates instead of offering dispatch. A ready task still
requires context refresh, current routing/availability checks, normal approval,
and an explicit `mao worker start` by the coordinator.

`run_status` describes lifecycle; `completed` means the run is closed.
`final_acceptance` is separate: `pass`, `fail`, or `unverified`. A generic
`mao run complete` closes the run without turning a missing or failing final
check into a pass. Closed runs offer no dispatch actions.

Recorded acceptance is not a fresh filesystem or external-service readback.
When artifacts may have changed, use the existing collectors and independent
review again. Live observation does not recertify changed outputs.

## Apply a Bounded Revision

1. Obtain `observe` output and retain its `plan`, `snapshot`, and `state_digest`.
2. Generate a proposal with `workflow request`, using that plan and snapshot.
3. Compile it with `workflow revise` and write a new bundle.
4. Review the revision and assignments, then apply:

```bash
mao workflow reconcile --run "$RUN_ID" --bundle revised-bundle \
  --assignments revised-assignments.json --request-id revision-02 \
  --expected-state-digest "$STATE_DIGEST" --state-dir .mao --json
```

The controller reads the database again inside a write transaction and regenerates
the expected revision from actual state. A stale digest or a fabricated revision
is rejected. New tasks, changed pending edges/paths, retirement, run metadata, and
the idempotency receipt commit together or roll back together.

- Started nodes and their principal/adapter/model/effort assignments cannot be
  rewritten.
- Accepted work retains its original task identity.
- Confirmed failed attempts remain in the plan history and consume budget.
- Removed unstarted tasks remain as explicitly unverified, superseded records;
  they are not relabeled as successful.
- New nodes receive new task IDs. Old task history is never deleted.
- A pending node with an already prepared TaskSpec cannot be rewritten implicitly;
  use a new node identity. Its immutable contract is not silently discarded.
- Open gates must be resolved first. Out-of-band graph changes, extra tasks, or
  restarted retired tasks stop observation rather than disappearing from accounting.

Do not replay a stale compare-and-set request under a new request ID. Observe the
new state, inspect what changed, and produce the remaining revision. Same-ID
replays return the original mutation result, not a newly refreshed snapshot.

## Bounded Monitoring

```bash
mao workflow watch --run "$RUN_ID" --max-polls 10 --interval 2 \
  --state-dir .mao --json
```

This is a foreground, read-only polling loop, not a daemon or a scheduled task.
It emits only changed state summaries, omitting repeated full plans. It stops
when action is needed or the explicit poll limit is reached. It never starts
agents in the background.

## Remaining Boundary

The live layer connects planning to actual lifecycle data and can apply reviewed
revisions. Provider SDK calls and unattended worker dispatch remain intentionally
separate: they require explicit model/spend settings, site routing, quota
reservation, permission grants, and acceptance policies. No workflow command
silently supplies those approvals.

The separately authorized [`workflow run`](autonomous-workflows.md) command now
provides a bounded foreground loop for local report and explicitly granted
isolated source workflows. It requires an
exact contract-bound policy and `--execute`; the read-only and live commands
documented on this page retain their original non-launching behavior.
