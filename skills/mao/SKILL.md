---
name: mao
description: Dispatch a task to a headless agent using mao. Covers one-v1 and outcome-v2, portable TaskSpec profiles, DAG tasks, decision gates, effect readback, and independent settlement. Use for least-privilege orchestration and verifiable delivery.
license: MIT
metadata:
  capability: one-v1
  outcome_capability: one-v2
---

# mao

Drive headless local coding and research agents with the `mao` CLI (`./bin/mao`, `python3 -m mao`, or `mao` if installed). Pass `--json` on every command for machine-readable output, and `--state-dir <path>` (or `$MAO_STATE_DIR`) when not using the default `./.mao` state directory.

## L0 with one-v1

Use this short path for a single approved, local, low-risk task with a clear deliverable. The run/task/worker, routing, pool, contract, and recovery instructions below remain available for advanced work; they are not prerequisites for trying the demo.

### Check `one-v1` first

Use `mao` when it is installed, otherwise invoke the matching checkout's `/path/to/multi-agent-orchestrator/bin/mao`:

```bash
mao --version --json
```

Continue only if `capabilities` contains `one-v1`; this command does not open the state database. If `mao` is missing and no source `bin/mao` is available, ask for explicit approval before installing the matching CLI; for v0.3.1, use `uv tool install mao-orchestrator==0.3.1`, and never install silently. If `one-v1` is missing from an existing entry point, stop and give the user the matching source checkout/`bin/mao` entry point that provides it. Do not automatically upgrade, replace it, or fetch another version.

### Run the offline demo

```bash
mao dispatch one --demo --json
```

The demo needs no model call and uses a fixed local Python `generic` worker. It writes a real result and succeeded receipt to an isolated task directory; the default demo state must not reuse an existing `./.mao` unless explicitly selected. Add `--state-dir <isolated-demo-dir>` when the output should go to a known location, and read `state_dir`, `task_dir`, `result_file`, `dispatch_id`, and `next_command` from the JSON.

### Launch a real task

After the target agent binary and login are ready and the task scope and permissions are approved:

```bash
mao dispatch one --agent claude --text-file <task-text-file> --wait --json
# Or pass a short brief directly:
mao dispatch one --agent claude --text "<task, deliverable, and boundaries>" --wait --json
```

`one` runs locally. The `claude` and `agy` adapters use their built-in permission defaults. With `--agent generic`, pass a trusted local executable and arguments with `--cmd`. The supplied command runs with the caller's OS permissions and controls its own permission mode and tool access. Preflight runs before creating a run/task, so a missing binary should not leave a half-created dispatch. Apply the approval rules and decision gates below: spending, sending, deleting, widening permissions, and material direction changes require an explicit user decision.

Save `dispatch_id`, `task_id`, `run_id`, `task_dir`, `result_file`, and `state_dir`. For an uncertain/lost launch response, replay with the same `--request-id <id>`: it returns the existing dispatch and does not start a second worker. The same ID with different parameters is rejected.

### Finish only as the independent coordinator

After the worker exits, read the result and independently check the claims, then run:

```bash
mao dispatch finish "$DISPATCH_ID" \
  --notes "<what was read and which checks were independently performed>" --json
```

`--notes` is required; `--status internal-only` is optional for honest internal-only acceptance. `finish` requires an existing dispatch, an ingested `outcome=succeeded` receipt, a non-empty result file, and an exited worker. It verifies the receipt and task, releases the worker, and completes a single-task run when possible. A repeated successful `finish` is idempotent.

Never run `finish` from the dispatched worker or when `MAO_DISPATCH_ID`, `MAO_LAUNCH_TOKEN`, or `MAO_TASK_ID` is present: coordinator-only checks reject self-signing. Failed/missing receipts, missing/empty results, wrong IDs, and live workers must not be signed past.

### Recover from status, not assumptions

Inspect `status` and `next_command` even on exit 0. Without `--wait`, after a timeout, or when the response is unclear, follow `next_command` to `mao worker status` / `mao worker read` and inspect `result_file` and the logs. `timed_out`, `unverified`, or no receipt means not successful; do not run `finish` until all prerequisites are genuinely met. Preserve the same dispatch/request identity when replaying, then use the stall, receipt, and retry procedures below for root-cause recovery rather than launching duplicate workers blindly.

For a project-ready version of these rules, see [`docs/agents-snippet.md`](https://github.com/luyangkk/multi-agent-orchestrator/blob/main/docs/agents-snippet.md).

## outcome-v2 with independent settlement

Check for `one-v2` in `mao --version --json`. Keep the same state directory throughout the workflow.

```bash
mao dispatch one --protocol outcome-v2 --agent codex --profile report \
  --text-file "$BRIEF_TEXT" --request-id "$REQUEST_ID" --wait --json
```

`dispatch one` prepares a local task directory and a frozen TaskSpec. It defaults to `report` and requires an owned adapter for the writable directory. Save the dispatch ID, result path, receipt path, and `outcome_file`. The brief instructs the worker to write both its token-bound receipt and its outcome declaration. Preserve the worker's stated completion and any remaining work.

1. Confirm worker exit. Run `mao outcome ingest "$DISPATCH_ID" --json` if the worker used the declaration file. Run `mao outcome observe "$DISPATCH_ID" --json` and check that every required item was observed successfully.
2. Read the output and inspect the observed changes or JSON. Use `subject_digest` from `mao outcome show "$DISPATCH_ID" --json` to record the independent check. Use the actual reviewer identity and specify what they checked.

   ```bash
   mao outcome review "$DISPATCH_ID" --check review --subject-digest "$SUBJECT_DIGEST" \
     --reviewer "$REVIEWER_ID" --verdict pass --notes "$REVIEW_NOTES" --json
   ```

3. Read the current `candidate_seal` from `outcome show` after all reviews. Run `mao dispatch finish "$DISPATCH_ID" --seal "$CANDIDATE_SEAL" --notes "$ACCEPTANCE_NOTES" --json`. Only finish accepts the v2 delivery and releases its claim and DAG dependents. For a partial outcome, record the reason with `mao dispatch reject "$DISPATCH_ID" --reason "$REASON" --json` and plan the remaining work as a new attempt. Resolve outstanding effects and confirm exit before releasing a failed attempt's claim or retrying.

### TaskSpec profiles and effects

`mao task profile list` lists `report`, `coding`, `batch`, `review`, `ops`, `comms`, `media`, and `long-running`. Templates contain portable workspace, outcome, check, and policy data. Render a template using `mao task profile render "$PROFILE" --workspace-id "$WORKSPACE_ID"`. Set the rendered spec with `mao task spec set "$TASK_ID" --file spec.json`. Register the actual workspace and use `mao worker start --protocol outcome-v2 --workspace-id "$WORKSPACE_ID"` for a coding Git worktree or a task with explicit effects. Pin `--spec-version` when selecting an earlier version.

Declare each effect in the TaskSpec before dispatch. Plan it with `mao effect intent "$DISPATCH_ID" --effect "$EFFECT_ID" --idempotency-key "$KEY" --json`. Check the target, action, risk, and scope with the approving user before resolving its gate. Use the same key for `effect execute`, `effect readback`, and `effect reconcile`. Reconcile a lost or ambiguous response before retrying or settling. Use `effect compensate` only for a separately declared and approved compensation. Built-ins cover local mock, loopback HTTP, and a fixed sandboxed command fixture. Store references for provider credentials and keep the credential values out of specs, evidence, and logs.

## Prepare the task brief

For ambiguous or multi-step work, first check for `workflow-v1` in the CLI
capabilities. Keep clear small tasks on the existing short path; do not add a
debate by default.

### Adaptive workflow suggestions (`workflow-v1`)

- Treat offline `mao workflow` planning commands as an advisory compiler, never
  an execution or approval authority. They do not call models or change the state database.
- Freeze the user's original request, approved scope/risk, and total budget in
  an intent record. Use `workflow intake --input intent.json --json` to obtain a
  task-compilation request. As coordinator, produce a contract from that request
  and check every user requirement against its criteria. Validate with
  `workflow plan --contract contract.json --intake intake.json --json`.
- For nontrivial work, use `workflow request --contract contract.json --json`,
  produce a structured proposal, then compile it with
  `workflow plan --contract contract.json --proposal proposal.json --intake intake.json --json`.
  Choose the smallest sufficient template: direct, parallel, deliberation,
  investigation, or improvement. Only add nodes to resolve a concrete gap.
- Keep independent first proposals blind. Cross-critiques must cite evidence
  and a way to resolve disagreement. The adjudicator can request an experiment
  rather than force a vote. Bound discussion with node/call/replan budgets.
- Use `workflow bundle --plan plan.json --output-dir <new-directory> --json`
  to write inspectable task artifacts. Review its registration argv before
  creating the existing run/DAG. The bundle grants no writable paths, tools,
  model budget, or approval; apply the normal decision card, selector, gates,
  TaskSpec, and workspace rules.
- Before each dispatch, generate `workflow context --plan plan.json --node <id>
  --catalog catalog.json --snapshot snapshot.json --json`. Copy its `brief` into
  that not-yet-started task's `TASK.md` only when `ready=true`. Refresh context
  after upstream changes. Never edit a running task's brief. Pinned criteria
  cannot be silently compressed; oversized required evidence needs an explicit
  smaller faithful excerpt or a newly approved budget.
- Build complete snapshots from actual dispatch/settlement observations.
  Worker receipts alone are not `accepted`. `workflow tick` recommends ordinary
  progress without a model call; use a new planner request only when needed.
  Validate revised proposals with `workflow revise --plan ... --snapshot ...
  --proposal ... --reason ...`. Reconcile the live DAG separately; a revision
  file does not mutate running tasks. Confirm exit/effects before replacing
  failed work, and preserve original authorship including retired attempts.
- An all-accepted advisory snapshot is only a cue to inspect actual settlements.
  Reviewer nodes produce evidence; they do not self-sign or spawn an infinite
  reviewer chain. Normal independent coordinator settlement still controls
  completion. See `docs/adaptive-workflows.md` in a matching checkout.
- When `workflow-live-v1` is available, prefer `workflow register` with reviewed
  principal/adapter assignments and a request ID over manually replaying bundle
  argv. `workflow observe --run <id>` derives snapshots from actual SQLite state;
  do not fabricate accepted states from receipts. `workflow advance` recommends
  next actions without dispatching. Bind TaskSpecs/workspaces and use normal
  routing, quotas, permission gates, and dispatch separately.
- Apply managed revisions with `workflow reconcile` and the exact last observed
  `state_digest`. Stale state, open gates, protected TaskSpecs, or out-of-band
  graph changes require a fresh inspection, not a bypass. Use new identities for
  failed replacements; preserve retired authors and spent attempts. `workflow
  watch` only monitors a bounded number of times; it does not start agents.
- Ask workers to use the context's structured result format. Run `workflow
  feedback` to check criterion coverage and identify unresolved findings. Feed
  those specific findings into a bounded revision, not the entire conversation.
  Valid JSON and self-reported passes are not evidence of acceptance; reproduce
  checks independently and preserve the normal outcome-v2 settlement boundary.
- `workflow-auto-v1` adds `workflow run` only for an explicitly approved,
  contract-digest-bound policy with `--execute`. This command can spend quota and
  launch workers; never substitute it for `advance` or `watch` without approval.
  Use only allowlisted registry units and an independently trusted verifier,
  preserve command journals when resuming, and inspect the returned status.
  Local source editing requires the extra `workspace` policy, original path
  grants, immutable base commit and explicit temporary-ref approval; code is
  delivered from isolated worktrees, never automatically merged or pushed.
  A native `planner.gateway` may select an explicit OpenAI/Anthropic model and
  an environment-variable credential name. It cannot replace the independent
  verifier. No gateway silently retries, changes models or supplies credentials.
  Real-provider pilots and remote effects need separate authorization and
  evidence. See `docs/autonomous-workflows.md`.

### Materialize the approved brief

- Start or reuse a named session with `mao run create --name "<name>" --objective "<goal>" --json`.

- Create one fresh task directory per task inside the workspace the user designated for that machine, and keep every file for the task inside it.

- Write the brief to a task file (`TASK.md`) in that directory before launching anything, so the run is reproducible and the user can inspect exactly what was asked.

- Put verified baseline facts and figures into the brief yourself, with their sources, so the agent spends its budget on analysis instead of rediscovering known numbers.

- State the deliverable as a named result file with a fixed section outline, and give each section its own length budget that sums to the total limit. A single overall word limit is not enough, because agents overrun it.

- Require the agent to cite a primary source for every key figure, or to mark the figure unverified in place.

- Register each task and any DAG dependencies (cycles are rejected automatically) before launching:
  ```bash
  mao task create --run <run_id> --slug <slug> \
    --brief <task_dir>/TASK.md --task-dir <task_dir> \
    --result-file <task_dir>/result.md [--depends-on <upstream_task_id>] --json
  mao task ready --run <run_id> --json
  mao task dag <run_id> --json
  ```

## Route by evidence and reserve capacity

Treat capability as versioned data. Keep estimates for a model and task family
separate from node readiness and the quota shared by an account. Write the
acceptance checks, risk, tool and data boundaries, deadline and required
signatures into the brief first. Check permissions, context, delivery and
quality evidence, capacity and independence before comparing cost. Record why
each candidate was skipped. A cheap fallback must pass the same hard gates.
The coordinator makes these routing decisions.

### Protect independent review

- Identify principals across accounts, hosts and sessions. Record all authors,
  including the original author of a patch applied by someone else. The author
  set, lead reviewer and adjudicator must be pairwise disjoint. Preserve the
  only eligible reviewer when choosing an author. Use a predeclared reproduction
  check to resolve disputes or refer them to the independent adjudicator.
  Self-review can inform a revision but cannot sign it off.
- Freeze when a required role is unavailable. For a missing lead reviewer,
  review debt is allowed only when the contract permits deferral, risk is low,
  all checks pass and the user approves that case. Record the assigned follow-up
  reviewer and due date. Keep verification open until the review is complete.
  Never use this exception for medium or high risk, P0 or shared state.
- The scarce-pool blind-test budget defaults to zero. Only request approval if
  missing recall evidence blocks a role and real tasks cannot supply it. Each
  approval funds one blind pair, one known defect and one clean case. Protect
  required work and the adjudication reserve.

### Register the site and plan offline

1. Prepare a credential-free site file using the [registry format](https://github.com/luyangkk/multi-agent-orchestrator/blob/main/docs/general-routing.md#batch-3-registry-and-offline-selection).
   Give each versioned capability profile its dimensions and sourced priors.
   Bind each unit to that profile, one shared pool and one runtime node.
   Reuse the principal ID across accounts and machines. Importing identical
   declarations is safe. Resolve conflicting declarations with an explicit
   `registry update <kind> --file <file>` after checking dependent units.

   ```bash
   mao registry validate --file site.json --json
   mao registry import --file site.json --json
   mao registry list unit --json
   mao registry export --json > declarations.json
   ```

2. Run `mao preflight --refresh --json > local-l0.json` on each execution host.
   Check freshness and actual login separately. Supply each result under its
   declared host alias. Record independently measured node access in
   `inputs.json` under `measurements`. The snapshot intersects measured and
   declared permissions. Missing tools are denied. Advisory access cannot
   meet an enforced requirement. L0 flags alone establish no tool privileges.
3. Record dispatch evidence attributions and export posterior evidence for
   this task family, acceptance version, effort tier and execution conditions
   using `mao evidence`. For one-v1, quality counts independently verified/refuted
   first attempts within the 60-day window (`INFRA`, `QUOTA`, and `TRUNCATION`
   never deduct quality; `CONTRACT_VIOLATION` is tracked separately in
   `compliance_rate`; `internal-only` and `unverified` work are excluded).
   Review splits `defect_recall` and `clean_pass` (each attributed dimension
   requires its own `mao evidence record`, either with inline `--verdict` or
   followed by `mao evidence verdict`); delivery counts every settled
   dispatch's on-time complete receipt rate and P90 duration; pool and node
   resource signals stay separate. Multiple dimensions for one dispatch must
   repeat the same `unit_id`, `effort`, `task_family`, `role`, `mode`, and
   `deadline_seconds`; conflicting metadata is rejected, while identical
   metadata and idempotent replay remain allowed. Only in-window ledger rows
   take quality precedence, so old operational/CV/manual-quality entries do not
   hide a current independent sample; in-window fail-closed rules are unchanged.
   Never borrow evidence across effort tiers or silently merge incompatible
   quality strata or delivery availability groups.

   For outcome-v2, record the attribution with the frozen TaskSpec family.
   The accepted `finish` record supplies routing evidence when the spec
   required independent review. Worker receipts and manual `evidence verdict`
   are outside the v2 evidence path. The probe recording flow uses one-v1.

   ```bash
   mao evidence record --dispatch "$DISPATCH_ID" --unit writer \
     --task-family mechanical --role author --dimension mechanical_execution \
     --deadline-seconds 300 --json
   mao evidence stats --task-family mechanical --json
   mao evidence export --task-family mechanical --json > evidence.json
   ```

4. Put required role dimensions, risk, tools, sensitivity, permissible paths,
   deadline budget, prior authors and independence constraints in
   `requirement.json`. Only allow a patch path if an independently isolated
   executor can apply it under the same contract. Save both input files,
   the strategy and code versions, and the output for replay. Pass the
   exported evidence directly via `--evidence` (or bundle `--measurements`
   during `mao evidence export` and pass as `--inputs`):

   ```bash
   mao registry snapshot --wave-id wave-01 --preflight local=local-l0.json \
     --inputs measurements.json --evidence evidence.json --json > snapshot.json
   mao plan --requirement requirement.json --snapshot snapshot.json \
     --strategy-version routing-v1 --json > plan.json
   ```

   To evaluate planner recommendations against coordinator choices in shadow
   mode without altering plans or dispatching, record comparisons and inspect
   hit rates and disagreements:

   ```bash
   mao shadow record --plan-file plan.json --actual-path direct-write \
     --actual-role author=writer --actual-role lead_reviewer=checker \
     --task "$TASK_ID" --dispatch "$DISPATCH_ID" --task-family mechanical --json
   mao shadow outcome "$COMPARISON_ID" --outcome verified --json
   mao shadow report --task-family mechanical --json
   ```

   Include the rendered `task_spec` object in a v2 routing requirement. The
   plan records its family, profile, checks, and effect summaries. For an
   actual launch, link the dispatch when recording the comparison so its
   frozen TaskSpec can be compared. For a frozen plan, `PICK` stays null.
   Record `--actual-frozen` when the coordinator paused dispatch. V2 shadow
   outcome labels follow the recorded settlement.

   Evidence notes, `--override-reason`, and outcome notes must be sanitized:
   obvious credential assignments, bearer tokens, and private-key markers are
   rejected before persistence. Ordinary prose about token handling or
   authorization is fine; do not paste secrets into any free-form field.

5. Check `status` even on exit 0. Read `PICK` for the whole assignment,
   `NEXT` for up to three other complete plans and `SKIP` for rejected
   candidates. A `when_assigned` reason depends on that partial assignment.
   Check any unknown P90 before launch. On `frozen`, pause dispatch and
   resolve the missing role or constraint. Never substitute a shadow or
   self-review. Naming a unit cannot relax physical, safety, capacity or
   independence constraints. An `override_requires_approval` entry requests
   a separate case decision on statistics with approver, reason and expiry.
   The planner grants no exception.
6. Reserve each entry in the chosen plan's `reservations` before dispatch.
   Use one plan ID across pools. Serialize roles sharing a single unit of
   capacity. Only use `--adjudication` for an adjudication-only reservation.
   If a pool rejects the request, release earlier unused lanes and rebuild
   the snapshot. Confirm every reservation and recheck the environment,
   then start workers using the selected host, model, effort and approved
   permissions. The planner has no launch or reservation side effects.
   Reserve optional shadow work separately with spare capacity. Never wait
   for it or count it as a signature. Enforce the returned isolation deadlines.

### Sync a decision card before every dispatch

Before every local-agent dispatch (`mao worker start`, including retries),
present or send the user a compact decision card through the active
user-facing channel, and record it with the task's launch notes. The card must
cover:

- **Needs**: task category/family, risk and sensitivity, and how the delivery
  will be verified (contract, checks, independent review).
- **Choice**: execution device/host × agent adapter × model/effort × role(s) ×
  permission mode and tool grants.
- **SKIP**: key reasons alternatives were rejected, including any `frozen`
  status or required override.
- **Quota**: pool, units, wave, current usage/cap, and reserve floor or
  remaining capacity.
- **Waivers**: `none`, or each gate/statistical override/review-debt exception
  with its approver, reason and expiry.
- **Fallback**: failure handling (stop, retry, re-review or rollback) and any
  isolation deadline.

Routine low-risk dispatches may proceed after the card is synced; do not wait
for a reply. Explicit user approval **before launch** is required for large or
above-budget scarce-quota use, high-risk work, named gate waivers or
statistical overrides, and any skip-permissions or widened permission grant.
Where a `mao gate` applies, create and resolve it first; otherwise record the
per-case approver, reason and expiry with the plan evidence. The card itself
is a sync, not an approval.

### Preflight and shared pools

Run L0 on the execution node. Check `cached_at`, `from_cache`, binary path,
version and headless flags. Directory presence alone leaves login unknown.
Confirm actual permissions separately. Refresh after environment changes.

Probe in the actual dispatch channel. Never declare a tool absent or a login
broken from a different environment: a non-interactive SSH session may have a
bare `PATH` (check user install dirs such as `~/.local/bin` explicitly), and
credential stores can be session-dependent (desktop keychain locally versus
file-based tokens over SSH). Scope every report to the channel checked. When
the user says they are signed in, investigate logs for the mechanism instead of
repeating the same probe.

```bash
mao preflight --ttl 300 --json
mao preflight --refresh --json
mao pool create --id shared --max-lanes 2 --per-wave-cap 6 --json
mao pool show shared --json
mao pool reserve shared --plan-id build-01 --wave-id wave-01 --units 1 --json
# Launch once, then confirm physical exit before releasing the lanes.
mao pool release shared --plan-id build-01 --json
```

Create each pool once in the shared state directory. Explicitly reserve before
launch. Retry a lost response with the same pool, plan, wave and units. A replay
does not authorize another launch. Release frees lanes and preserves cumulative
wave usage. Use a fresh plan ID for new work. Respect `cooldown`, `lane_limit`,
`wave_cap` and `reserve_floor` in `error.details.reason`. Keep adjudication units available.

### Classify before retrying

Check `mao ledger list --dispatch <dispatch_id> --json`. Add evidence with
`mao ledger record --dispatch <dispatch_id> --class <class> --reason "<sanitized evidence>" --json`.
Only independently established **QUALITY** failures count against capability.

| Class | Coordinator action |
| --- | --- |
| `INFRA` | Stop dispatching to the affected node. Repair launch or permission problems, then retry at most once. Keep the same effort. |
| `QUOTA` | Freeze the shared pool on 429 or quota exhaustion. Set `mao pool cooldown shared --seconds 900 --json` using Retry-After when available, otherwise back off 15 then 30 minutes. Stop the wave after two failed retries. |
| `TRUNCATION` | Mark incomplete output, timeout or missing required receipt unverified. Isolate late artifacts, recover only complete delimited items and avoid automatic retries. |
| `CONTRACT_VIOLATION` | Record attributable tampering or scope overreach separately, reject and stop local fixes. An already-green baseline or later third-party edits need fresh evidence and stay unverified. |
| `QUALITY` | Record independent disproof and the failing diff. Allow one implementation fix and at most two review-fix rounds. Require new evidence each round. Reselect if the same error recurs. |

If no replacement qualifies, wait or split off independently verifiable work.

## Run an independent acceptance contract

1. **Before dispatch**, register the task and prepare a trusted check under a
   local repo or task root. Protect the test, fixtures and other acceptance
   inputs. Keep credentials, mutable logs and caches outside that tree. Write a
   UTF-8 JSON spec such as the following to `contract.json`.

   ```json
   {
     "risk": "low",
     "allow_review_debt": false,
     "protected_paths": ["acceptance.py"],
     "checks": [
       {"argv": ["python3", "acceptance.py"], "cwd": ".", "expected_exit": 0, "timeout_sec": 30}
     ]
   }
   ```

   Review the executable, arguments and dependencies first. Creation executes
   the baseline immediately. Use argv arrays and root-relative paths without
   symlinks. Keep secrets out of argv and output. Use side-effect-free checks.

   ```bash
   mao contract create --task "$TASK_ID" --root "$REPO" --spec-file contract.json --id acceptance-1 --json
   mao contract show acceptance-1 --json
   mao contract list --task "$TASK_ID" --json
   ```

2. **Inspect the baseline** and record the sealed contract ID and hash in the
   brief. A check that already passes is `vacuous`. It contributes no proof and
   incurs no violation. If every check is vacuous, or the baseline could not
   run reliably, fix the checks before dispatch. Create a fresh ID with
   `--supersedes acceptance-1` and the full revised spec. Keep the original
   version for audit. Review debt defaults to disabled. Permission to defer
   requires low risk and still needs the case-specific approval above.
3. **After the author exits**, collect the receipt and independently run the
   sealed checks from the coordinator environment. With a task-level contract,
   pass the same task's dispatch ID for an exclusive author window. If the
   dispatch already existed at creation, `create --dispatch` can seal that
   binding up front. For a shared tree with uncertain attribution, use a
   task-only contract and omit the dispatch ID.

   ```bash
   mao contract verify acceptance-1 --dispatch "$DISPATCH_ID" --json
   mao ledger list --dispatch "$DISPATCH_ID" --json
   ```

   Read `verdict`, `reasons` and the per-check evidence even when the command
   exits successfully. A demonstrated failure records `QUALITY`. Attributable
   protected-file tampering records `CONTRACT_VIOLATION`. Both are `refuted`.
   Avoid duplicate manual entries. Check the dispatch window and file times
   before relying on attribution. An unexplained edit, timeout or execution
   error without conclusive disproof leaves the result `unverified`. Resolve
   the cause and collect fresh evidence.
4. **Just before merging**, run `mao contract recheck acceptance-1 --json`.
   This recomputes the tree snapshot without running the checks. Drift records
   changed paths when available and downgrades the verdict to `unverified`.
   A drift record has no fresh check results. Follow `previous_refuted` and
   the original violation reasons before proceeding. Inspect changes and
   rerun verification. Never roll back someone else's work
   automatically. Require a current `verified` result, the receipt and all
   independent sign-offs before marking the task verified.

## one-v1 dispatch identity and receipts

- Give every dispatch a unique ID (`<YYYY-MM-DD>-<slug>-<attempt:02d>`, e.g. `2026-12-14-us-treasury-01`) via `mao dispatch create` (or automatically on `mao worker start`) and record it in the task brief and launch log. Pass `--request-id <unique_id>` on mutating calls (`run create`, `task create`, `dispatch create`, `worker start`, `gate create`, `msg send`, `msg ask`, `receipt record`) whenever retrying over a flaky connection so retries replay idempotently instead of creating duplicates (inspect with `mao request show <id>`). A retry keeps the same task directory, increments the attempt number, and names the dispatch it retries (`--retry-of <prev_dispatch_id> --changes "<what changed>"`), so stale runs can never be mistaken for the current one (`mao` treats the active dispatch as lifecycle authority: stale dispatches cannot settle an active task). After 3 consecutive infrastructure/start/timeout/unverified failures along a retry chain, `mao` trips `circuit_broken` and refuses further automatic retries until you fix the root cause and run `mao task reopen <task_id> --notes "..."` to start a fresh series.

- Require a standardized completion receipt (`worker_done` payload: `dispatch_id`, `outcome` `succeeded` / `failed`, a short `summary` of what was done, `files_changed`, and `remaining_work`). Have the agent write `<task_dir>/<dispatch_id>.receipt.json` (auto-ingested on local worker exit, or ingested via `mao receipt ingest --dispatch <dispatch_id> --file <path>`) and/or run `mao receipt record --outcome <succeeded|failed> --summary-file <path>` (reads `$MAO_DISPATCH_ID` automatically; `--write-file` also writes a Markdown or JSON copy). A failed run still owes a receipt when it can write one (explicit `outcome=failed` receipts do **not** advance the crash circuit breaker); absence of a receipt means the run is unverified, never assumed successful (`mao` marks the dispatch `unverified`, marks the task `failed`, emits an `escalation`, and refuses to mark the task `verified` without a receipt).

- Treat progress signals by type (`mao msg send` / `mao check` / `mao msg ask` / `mao task note`):
  - **Passive progress notes** (`mao task note --note "..."` or `mao dispatch note --note-file <path>`): update live status and reset the stall timer **without** sending inbox messages (cleared automatically on settlement).
  - **Questions** (`mao msg ask --question "..." [--wait|--resume <id>]`, answered via `mao msg reply <question_id> --body "..."`, listed via `mao msg questions`): tracked in first-class `pending`/`answered`/`closed` threads that auto-close when the dispatch settles. Pause that branch while waiting; keep independent tasks moving.
  - **Escalations** (`escalation`), **heartbeats** (`heartbeat`), **completion receipts** (`worker_done`), and **info** (`info`). Silence past the stall threshold (default `300s`) is itself an escalation. Prefer `--body-file`, `--question-file`, `--note-file`, and `--summary-file` for multiline payloads instead of shell quoting.

- Make decision gates explicit in the brief and enforce them in `mao`: name the points where the agent must stop and wait for the user's decision rather than guess (`spending`, `sending`, `deleting`, `permissions` [widening permissions], `direction` [choosing between materially different directions], `other`), and what it should do while waiting. Create blocking gates with `mao gate create --task <task_id> --category <cat> --question "<prompt>" [--options "approve,reject"] --json` (which marks the task `blocked` and emits an `escalation`), inspect with `mao gate list` / `mao gate show`, and once the user decides, unblock the task back into DAG readiness with `mao gate resolve <gate_id> --resolution "<choice>" --notes "<rationale>" --json`.

## Constrain the headless run

- Launch the agent non-interactively in the background via `mao worker start` with a hard timeout (`--timeout`, default `1800s`), a stall threshold (`--stall-timeout`, default `300s`), a log file in the task directory, and the least tool permissions the task needs (use `--dry-run` first when inspecting a new command):
  ```bash
  mao worker start --task <task_id> --agent <claude|agy|codex|generic> \
    --host <local|ssh-alias> [--prompt-prefix "/boost"] \
    --timeout 1800 --stall-timeout 300 [--request-id <req_id>] --json
  ```
  Use `--prompt-prefix "/boost"` (or `/spawn`, etc.) whenever a slash command must appear as the literal first token on line 1 — this keeps slash-command dispatches on the standard `agy`/`claude` adapters with full safety defaults and receipt instructions instead of falling back to `generic`. Never enable `--dangerously-skip-permissions` (or any skip-all-permissions mode) unless the user has explicitly approved it for this task (gated via `mao gate create --category permissions`). By default `claude` runs `claude -p --permission-mode dontAsk --allowedTools Read,Glob,Grep,Edit,Write` and `agy` runs `agy -p --mode accept-edits --sandbox`.

- Forbid tools that need an interactive permission prompt, such as a shell tool (`Bash`), `AskUserQuestion`, or `NotebookEdit`, unless those permissions were granted up front (`mao`'s `claude` adapter disables them via `--disallowedTools` unless explicitly overridden with `--allowed-tools` / `--allow-interactive-tools`). In headless mode an unanswerable prompt is auto-denied and can abort the whole run before any output exists. State the constraint at the very top of the brief as a positive allowlist, enumerate every alias of a forbidden tool, give absolute paths for all inputs, and require the skeleton and receipt before analysis.

- Keep single-writer channel separation, including for hand-written wrappers outside mao: the result file is written only by the worker, the receipt only at its own path, and final-message flags (such as `-o`) only to their own file. Check the wrapper before launch and confirm the files are distinct at verification. Prefer a first-class adapter only when the installed mao advertises it.

- Cap the search and fetch budget in the brief with concrete numbers, and tell the agent to stop searching once the budget is spent and write with what it has.

- Require skeleton-first incremental writing. The agent writes the full section outline to the result file immediately, then fills and saves one section at a time, so partial progress is always on disk (and keeps passive heartbeat activity moving).

- Remember that a non-interactive SSH session has no terminal and may not load the user's shell startup files. `mao worker start --host <alias>` wraps SSH with `BatchMode=yes`, `ConnectTimeout=15`, explicit `PATH` export (`--env-path` / `--binary` if custom paths are needed), `MAO_*` env vars, `cd <workdir>`, and remote + local hard timeouts; for custom commands or `generic` adapters, always use full binary paths or explicit `PATH` instead of assuming an interactive environment.

## Monitor and recover

- Check progress through `mao check` and the worker's result file and log, not by blindly waiting for the process to exit:
  ```bash
  mao check --run <run_id> --wait --timeout 60 --limit 20 --json
  mao worker status <worker_id> --json
  mao worker read <worker_id> --cursor 0 --max-bytes 65536 --json
  ```
  `mao check` automatically refreshes active worker liveness/stalls, paginates with `--limit` (`has_more`), and filters out noisy `heartbeat` messages unless `--include-heartbeats` or `--types` is passed; acknowledge handled events with `--ack <id>` (or `--auto-ack` / `mao msg ack`). `mao worker status` and `worker list` expose explicit 3-state `liveness` (`live` | `exited` | `unverifiable`) and a conditional `next_action` command. Use `--cursor <next_cursor>` on `mao worker read` to poll only newly appended log bytes. Report the machine, the channel (adapter and host), the dispatch ID, and the current state when the user asks how the work is running.

- Treat no result file, or a result file and log that stop growing for several minutes (past `--stall-timeout`, default `300s`), as a stall. Stop the run with `mao worker stop <worker_id> --reason "Stalled"` (and `mao worker release <worker_id>` once `liveness` is `exited`), narrow the scope or tighten the budget, and re-dispatch rather than waiting out the hard timeout. If a process is unreachable or intentionally left running for manual inspection, fence and settle it without pretending the OS process was terminated via `mao worker abandon <worker_id> --reason "..."` (do **not** release until the underlying process has actually exited).

- When a run aborts early, read the log (`mao worker read <worker_id>`) for the denied tool or missing permission first, then fix that one cause in the brief or the granted tools (opening a `permissions` gate if widening permissions needs user approval) before re-dispatching. A re-dispatch is a retry of the named dispatch:
  ```bash
  mao worker start --task <task_id> --agent <adapter> --host <host> \
    --retry-of <prev_dispatch_id> --changes "<what changed>" --json
  ```
  If the dispatch tripped `circuit_broken` after 3 consecutive infrastructure/start/timeout/unverified failures, inspect the failures, fix the root cause, and run `mao task reopen <task_id> --notes "<what was fixed>" --json` before starting a fresh dispatch without `--retry-of`. Reuse the task directory and its partial result file, and state in the brief what changed and what the previous attempt already established, so the agent does not redo finished work.

## Verify and report one-v1 work

- Confirm a completion receipt exists (`mao receipt show <dispatch_id> --json`, or record/ingest via `mao receipt ingest` / `mao receipt record`). Never assume an exit without a receipt succeeded.

- Read the finished result file yourself before relaying anything from it.

- Check the key figures against primary sources where practical. Label every figure you could not verify as unverified, and say plainly when a check was only internal consistency. Record the verification result in `mao` (`verified` requires an existing receipt):
  ```bash
  mao receipt verify <dispatch_id> --status <verified|internal-only|unverified> --notes "<check summary>" --json
  mao task verify <task_id> --status <verified|internal-only|unverified> --notes "<check summary>" --json
  ```

- Check the length against the limit you set, and summarize rather than forwarding an overlong report whole.

- Give your own independent judgment on the findings when the user wants an assessment, separating what you agree with, what you doubt and why.

- Release finished workers (`mao worker release <worker_id>`) and close the run when done (`mao run complete <run_id>` once all tasks settle, or `mao run stop <run_id> --stop-workers` to halt early; `mao run resume <run_id>` reopens a stopped run). Close your report by naming the machine, the execution channel, the dispatch ID, and the task directory, so the user can audit the work without asking.

## Available connectors

- Use `muse.connector_search` to find other connectors and `muse.skill_search` to find related skills.

- If nothing here fits, look on the web for a maintained API or MCP server and set it up with the Custom Connectors and MCPs skill, if installed, or build a custom connector.

## Alternatives for better results

- Run the research directly in the main session when the task is small or needs interactive judgment, and reserve local-agent dispatch for work that benefits from a separate machine or a long unattended run.

- Split a large brief into sequential dispatches (or DAG-linked tasks via `mao task create --depends-on`) with a checkpoint review or decision gate between them when one run would need an open-ended search budget.

## mao v4 semantics (2026-12-15 review-fix cycle, head de2106c, 90 tests)

- Concurrent `worker start` on the same task is fenced by an atomic claim +
  active-worker unique index: the loser gets a clean error, no duplicate agent.
- Settlement is crash-safe with stranded-worker reconciliation; orphaned-child
  timeout ingests an already-written receipt before claiming timed_out.
- Gates refuse to open on tasks with active workers; reopening a task with
  active/completed downstream dependents is blocked; `--retry-of` must name
  the current dispatch (older ancestors no longer bypass the circuit breaker);
  `check --ack` is scoped to the selected run/recipient; completed runs cannot
  be stopped/resumed; verify after reopen cannot reuse the pre-reopen receipt.
- Remote SSH workers report honest liveness (`unverifiable` when only the
  local SSH process is known dead); `worker release` on such workers needs
  `--force`. Remote `unverified` no longer auto-trips the circuit breaker
  before manual `mao receipt ingest`.
- State dir/artifacts are permission-hardened (0700/0600, O_NOFOLLOW);
  dispatch/task IDs are validated (no path traversal); `--json` covers
  argparse/OS/SQLite errors with a structured envelope; `worker start --wait`
  reports deadline expiry via exit code + `wait_timed_out` flag.

## mao v6 semantics (2026-12-15 P0 fix cycle, head df2f7cf, 131 tests)

- Dispatch IDs carry a unique launch suffix; receipts are bound to the launch
  identity and pre-existing receipt files at launch are refused (no stale
  receipt adoption across runs/state dirs).
- Receipt ingestion is malformed-input-proof: invalid UTF-8 / oversized /
  partial receipts escalate as ValidationError and can never disable hard
  timeout settlement or wedge `mao check`.
- DAG provenance: a dispatch snapshots upstream current_dispatch_id; late
  receipts after upstream reopen/add-dependency cannot complete downstream
  tasks; reopen invalidates stale downstream dispatches.
- Process lifecycle: logical settlement is separate from physical PGID exit
  (`termination_pending`/`exit_confirmed_at`); termination escalates to
  SIGKILL while any PGID member survives (local + remote Python fallback);
  remote timeout 124 / SSH 255 are `unverifiable`, not exited; starting a
  retry while the prior worker is live/unverifiable is blocked unless
  `--override-prior-worker` is passed explicitly; child launch is
  pipe-synchronized so a supervisor crash before PID claim cannot leave an
  untimed live agent.
- Cross-OS SSH: default remote log goes to local `<state_dir>/logs/`;
  remote `~/` paths are preserved for remote expansion.
- Schema migrations verify completeness and repair missing columns in place
  (v2/v4/v5 and bricked v6 DBs open without data loss);
  `mao db recover-upgrade` handles legacy duplicate-active-worker stores.
- Below-P0 items intentionally not fixed (Lu, 2026-12-15): P0-05 ambiguous
  dispatch ID prefixes, P0-07 verification-status reset on retry, P0-09
  abbreviated CLI options, P0-10 state-path symlinks, P0-11 credentials in
  generic command argv persisting in state. Guardrails: never pass secrets
  inline in generic commands; use full option names.

## mao v7 semantics (2026-12-15 routing Batch 1)

- v7 adds the failure ledger, quota pools and reservation history. Upgrade
  checks schema completeness and foreign keys before changing the version.
- L0 uses a private cache in the state directory and opens no database.
  Settlement records operational signals without changing receipt handling
  or the retry circuit breaker. Findings outside contract checks require manual entries.
- Pools use explicit transactions. Coordinators still bind workers to pools,
  apply cooldowns and manage review policy. Offline planning arrived in v9.

## mao v8 semantics (2026-12-15 routing Batch 2)

- v8 adds immutable contract versions and append-only evidence in the state DB.
  Both upgrade paths validate the schema and foreign keys before advancing the
  version. Update all clients sharing that state. Contract evidence is separate
  from the task and receipt verification fields.
- Only the coordinator creates, verifies and rechecks contracts. Worker
  environment markers block accidental writes. Anyone with the same OS
  privileges can bypass those markers or rewrite the DB and hashes. Isolate
  the coordinator and its state when processing untrusted submissions.
- Checks get a minimal environment, private temporary home, empty stdin,
  bounded combined output and a process-group timeout. They can still run
  arbitrary code with the invoking user's permissions. See the
  [contract specification and trust boundary](https://github.com/luyangkk/multi-agent-orchestrator/blob/main/docs/general-routing.md#batch-2-independent-acceptance-contracts).

## mao v9 semantics (2026-12-15 routing Batch 3)

- v9 adds registry and pool policy tables. Existing pool rows retain their
  limits, reservations and cooldowns. Missing policies default to low scarcity
  and zero reserve. Both upgrade paths validate completeness and foreign keys
  before updating the version. Upgrade all clients sharing the database.
- Use `--reserve-floor` with a wave cap to protect the last units for
  adjudication. A release returns lanes and leaves wave usage intact.
- `registry validate` and `plan` run without opening the database. Planning
  consumes a frozen snapshot. Keep its hash and verify the snapshot is still
  applicable before reserving. No active probes or workspace isolation are
  performed by planning.

## mao v10 semantics (2026-12-15 routing Batch 4)

- v10 additively adds `dispatch_evidence` and `shadow_comparisons` (plus four
  indexes). Existing v9 rows are preserved untouched; both `MaoStore` and
  `mao db recover-upgrade` validate completeness and foreign keys before
  bumping the schema version. Upgrade all clients sharing the state DB.
- `mao evidence record|verdict|list|stats|export` aggregates posterior counts
  over the rolling 60-day window from sealed `contract_evidence` (re-verifying
  SHA-256 hashes), `failure_ledger`, `receipts`, and explicit independent
  non-contract verdicts (`independent_review`, `blind_adjudication`,
  `citation_check`, `receipt`). Beta lower bounds reuse `mao.selector.beta_lower`.
  Only first attempts (`attempt = 1`, `retry_of IS NULL`) enter quality;
  `INFRA`/`QUOTA`/`TRUNCATION` never deduct quality; `CONTRACT_VIOLATION` is
  reported separately as `compliance_rate`; pool and node signals remain
  isolated from quality.
- `mao evidence export --task-family <fam>` emits Batch 3 selector-ready JSON
  validated by `validate_evidence`, directly consumable via
  `mao registry snapshot --evidence` (or `--inputs` with `--measurements`),
  and fails closed on conflicting quality strata or delivery availability
  groups (e.g. mixed `--deadline-seconds`, `--mode`, `harness`, or `model`)
  rather than merging silently.
- `mao shadow record|outcome|show|list|report` logs plan recommendations vs
  actual chosen assignments and outcomes with hit rates and disagreement lists.
  Recording is purely observational (zero dispatch, pool, or plan side effects).
  Evidence and shadow write commands are coordinator-only (worker env markers
  fail closed with `SafetyError`).

## mao v11 semantics (2026-12-15 routing Batch 5)

- v11 additively adds 7 tables (`probe_suites`, `probe_runs`, `probe_results`,
  `probe_baselines`, `probe_drift_events`, `worktrees`, `worktree_claims`) and
  8 indexes (including partial unique `idx_worktree_claims_one_active`,
  `idx_worktrees_active_path`, and unique `idx_probe_results_dispatch`). Existing
  v6–v10 rows are preserved untouched; both `MaoStore` and
  `mao db recover-upgrade` validate table/column/constraint completeness, exact
  safety index definitions (table, ordered columns, uniqueness, partial
  predicate), and foreign keys before bumping `user_version` to 11. `worker start`
  omits unused `worktree_id` from request payload hashing so v10 `--request-id`
  receipts continue to replay. Upgrade all clients sharing the DB.
- **Cheap-pool drift probes (`mao probe`)**:
  - `mao probe suite` verifies the canonical SHA-256 of the packaged v1 suite
    (`mao/data/probe-suite-v1.json`, mirrored at `probes/probe-suite-v1.json`) or
    a sealed `--suite-file` offline; tamper, hash mismatch, duplicate JSON key,
    or secret text in suite values fails closed (`SafetyError`, exit 7; CLI usage
    errors exit 2). Persisted `probe_suites.content_json` is rehashed and
    validated on every use and baseline reset.
  - `mao probe plan --unit <id>` opens existing state strictly read-only without
    creating or migrating `state.db` (failing clearly if uninitialized or
    requiring upgrade). `--as-of` is restricted to read-only previews; writes
    (`--reserve`, `probe record`) always use trusted wall-clock time inside the
    transaction (keeping `--verdict-at` separate for historical verdict time).
    Only `scarcity=low` pools are eligible by default; `medium`/`high` pools
    retain blind-test budget zero. A read-only preview still returns a payload
    without valid approval, but with `eligible=false`, `due=false` and
    `scarce_pool_requires_approval`/`approval_expired` in `reasons`; only
    `--reserve` and `probe record` raise `BlockedError`. Approval is per-run or
    per-case, never standing (`--approver`, `--approval-reason`,
    `--approval-expiry`). The frequency cap defaults to >= 7 days and is enforced
    by planning/new reservations; `probe record` rechecks scarce-pool approval
    expiry but does not apply the interval cap. Automatic case slicing first
    filters to unit-supported dimensions and optional `--dimension`, then takes
    the first `max_cases` cases in suite order. Opt-in
    `--reserve --plan-id <id>` uses `reserve_pool(..., adjudication=False)` to
    protect the adjudication reserve
    floor, requires a fresh or exact still-reserved probe run replay (never
    reusing released or unrelated `plan_id`s), and never dispatches.
  - `mao probe record` (coordinator-only) requires a distinct `dispatch_id` per
    case, validates supported unit dimensions and real receipts for
    `--verdict-source receipt`, enforces stored `probe_runs` unit/effort/pool/
    suite hash/case membership whenever a run exists, uses the shared Phase A
    60-day window-aware verdict resolver, and owns the exclusive `mode="probe"`
    attribution path in `dispatch_evidence` (late `mao evidence verdict` calls on
    probe dispatches reconcile through the same path). Retries and operational
    failures (`INFRA`/`QUOTA`/`TRUNCATION`) are excluded from quality, and repeat
    `(unit, effort, suite_version, case_id)` executions are audited with
    `is_duplicate_case=1` without inflating quality sample `n`.
  - Complete probe sets establish per-`(unit, effort, dimension, suite_version)`
    baselines (`min_drift_n` default `3`, configurable minimum `2`). Only sets
    meeting `min_drift_n` persist eval sequence, completion order and anchors;
    a complete set with `n < min_drift_n` returns `insufficient_n` without
    updating `evaluated_runs_json`, `eval_seq`, or anchors. Degraded qualifying
    sets freeze evidence as `stale` without lowering the baseline.
    Excluded/unverified attempts do not form complete sets; evaluated-run
    replays, delayed older sets, and pre-reset runs cannot lift a freeze.
    `mao registry snapshot` exposes `stale_evidence`; `mao plan` hard-skips
    stale candidates (`evidence_stale`, not bypassable by `named`). Clear via a
    later qualifying non-degraded complete set or explicit
    `mao probe reset-baseline --reason "..."` (audited in
    `probe_drift_events`).
- **Opt-in local Git worktree isolation (`mao worktree`, `worker start --worktree`)**:
  - Local non-bare Git repos only. Remote hosts and recognized remote URLs
    (`scheme://` or `user@host:path`) are rejected without echoing the raw
    value; currently a userless scp-like `host:path` falls through to local
    path validation and a missing-path `repo_not_found` error can echo the
    input, so never put credentials in `--repo`. Uses argv-only `git` (no
    shell, timeout, minimal credential-free env; note repo-local Git hooks can
    still run) and rejects `..` traversal, symlinks, non-empty targets,
    overlapping/nested worktree roots, paths inside the source repo / `.git` /
    state dir, and already-checked-out branches. Claim and launch revalidate
    no-follow path, Git registration, common directory, and branch. Remove
    revalidates path/registration/common dir but calls
    `require_branch_match=False`: a mismatch with the registered expected
    branch does not itself block removal (HEAD/registration disagreement still
    fails), while dirty, retained, and active/stale-claim gates remain. Worker
    launch pins `cwd` via an `O_DIRECTORY|O_NOFOLLOW` file descriptor
    (`os.fchdir`) across launch.
  - Enforces single-writer exclusivity atomically via `BEGIN IMMEDIATE` and
    `idx_worktree_claims_one_active`. Same-owner claims are idempotent; competing
    and stale claims reject (no silent stealing). Every bound release (matching
    owner or `--stale`, including after `mark-stale`) enforces bound worker
    liveness and exit confirmation, keeping live or unverifiable writers fenced.
  - Opt-in `mao worker start --worktree <id>` (local-only, mutually exclusive
    with a non-empty `--workdir`) atomically binds the single-writer claim with
    dispatch+worker registration; confirmed no-child `spawn_failed` (parent or
    supervisor) releases the claim in the same transaction, confirmed-exited
    `worker release` releases it, and `abandon` or uncertain exits
    (`supervisor_crashed`/`startup_timeout`/unverifiable release) mark it `stale`.
  - `mao worktree create` and `remove` persist intent states (`creating`,
    `removing`) before touching Git (blocking concurrent claims, launches, and
    retains during removal). `remove <id> --confirm` refuses active/stale claims,
    retained worktrees (`worktree retain`), and modified/untracked/ignored files
    (`--ignored`), never passes `--force`, checks actual Git refs for
    `branch_retained`, and exposes `reconcile_needed` + `mao worktree reconcile <id>`
    to recover partial Git/SQLite operations without destroying dirty checkouts.
    `mao contract create --root <worktree_path>` and `contract recheck` work
    natively on worktrees (ignoring the worktree `.git` file).
