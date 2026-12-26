---
name: mao
description: Dispatch a task to a headless agent using mao. Covers outcome-v2, portable TaskSpec profiles, DAG tasks, decision gates, effect readback, and independent settlement. Use for least-privilege orchestration and verifiable delivery.
license: MIT
metadata:
  capability: one-v2
---

# mao

Drive headless local coding and research agents with the `mao` CLI (`./bin/mao`, `python3 -m mao`, or `mao` if installed). Pass `--json` on every command for machine-readable output, and `--state-dir <path>` (or `$MAO_STATE_DIR`) when not using the default `./.mao` state directory.

## Local dispatch quickstart

Use `dispatch one` for a single approved, local task with an explicit deliverable. Check `mao --version --json` before touching state and continue only with `one-v2`. Use this source checkout for the sealed demo. The published v0.3.1 demo uses the earlier receipt flow. Ask for approval before installing or upgrading the CLI.

```bash
/path/to/multi-agent-orchestrator/bin/mao dispatch one --demo --state-dir <isolated-demo-dir> --json
```

The demo uses a fixed local Python worker and makes no model call. Save `state_dir`, `task_dir`, `result_file`, `receipt_file`, `outcome_file`, `dispatch_id`, and `next_command`. The dispatch remains `unverified` until independent settlement. Before recording a review, check that the report reads `# MAO demo result` followed by `The local worker completed the offline demo.` Follow `next_command` to inspect worker status and logs when the response is unclear. Replay uncertain launches with the same `--request-id`.

## outcome-v2 with independent settlement

Check for `one-v2` in `mao --version --json`. Keep the same state directory throughout the workflow.

```bash
mao dispatch one --protocol outcome-v2 --agent codex --profile report \
  --text-file "$BRIEF_TEXT" --request-id "$REQUEST_ID" --wait --json
```

`dispatch one` prepares a local task directory and a frozen TaskSpec. It defaults to `report` and requires an owned adapter for the writable directory. Save the dispatch ID, result path, receipt path, and `outcome_file`. The brief instructs the worker to write both its token-bound receipt and its separate outcome declaration. Keep the result, receipt, declaration and any final-message path distinct. Preserve the worker's stated completion and any remaining work.

1. Confirm worker exit. Run `mao outcome ingest "$DISPATCH_ID" --json` if the worker used the declaration file. Run `mao outcome observe "$DISPATCH_ID" --json` and check that every required item was observed successfully.
2. Read the output and inspect the observed changes or JSON. Use `subject_digest` from `mao outcome show "$DISPATCH_ID" --json` to record the independent check. Use the actual reviewer identity and specify what they checked.

   ```bash
   mao outcome review "$DISPATCH_ID" --check review --subject-digest "$SUBJECT_DIGEST" \
     --reviewer "$REVIEWER_ID" --verdict pass --notes "$REVIEW_NOTES" --json
   ```

3. Read the current `candidate_seal` from `outcome show` after all reviews. Run `mao dispatch finish "$DISPATCH_ID" --seal "$CANDIDATE_SEAL" --notes "$ACCEPTANCE_NOTES" --json`. Only finish accepts the v2 delivery and releases its claim and DAG dependents. For a partial outcome, record the reason with `mao dispatch reject "$DISPATCH_ID" --reason "$REASON" --json` and plan the remaining work as a new attempt. Resolve outstanding effects and confirm exit before releasing a failed attempt's claim or retrying.

### Managed SSH reports

For an approved report in a coordinator run/task DAG, freeze a `report` TaskSpec
with a workspace ID and use `mao dispatch ssh --task <id> --host <alias>
--remote-root <absolute-path> --agent <adapter> --request-id <id> --json`.
The host needs a verified SSH key, non-interactive login, and MAO with the
managed adapter on its PATH. Use `--remote-mao` for an explicit MAO path.
Keep the state root durable, and replay an uncertain start with the same request ID.

Use `worker status` from the coordinator and wait for confirmed exit. Ingest
and observe on the same dispatch ID, inspect `mao dispatch report <id>`, and
review the observed report. Use `dispatch finish` with the executor's current seal.
Replay an interrupted finish with the same seal and notes to record the executor's
decision in the DAG. For a failed attempt, confirm exit with `worker status`
before using `dispatch reject`. See [managed SSH dispatch](../../docs/workflows.md#managed-ssh-report-dispatch).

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
   using `mao evidence`. Attribute each dimension to a settled dispatch in
   its frozen task family. Quality uses independent reviews, first attempts,
   and the 60-day window. Operational failures and contract violations have
   separate signals. Delivery uses the confirmed worker exit and settlement.
   Never borrow evidence across effort tiers or silently merge incompatible
   quality strata or delivery availability groups.

   Use the probe-specific flow below for probe attribution.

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
statistical overrides, and widened permission grants.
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

## Coordinate multi-task runs

- Freeze a TaskSpec and register its workspace before starting each task. Use
  `mao task ready` to find tasks whose upstream dispatches have finished.
  Use `mao gate create` and `mao gate resolve` for user decisions that block
  launch. If a dispatch is prepared with `mao dispatch create`, pass its
  returned ID to `mao worker start --dispatch-id` to reuse the frozen binding.
- Start local workers with `mao worker start --task "$TASK_ID" --agent claude
  --request-id "$REQUEST_ID"`. Use `dispatch ssh` for a managed remote report.
  Set `--timeout` and `--stall-timeout` for the task. Use `--dry-run` to
  inspect the local launch, and `--prompt-prefix` for a literal slash command.
- Use `mao check --run "$RUN_ID"`, `mao worker status "$DISPATCH_ID"`, and
  local `mao worker read "$DISPATCH_ID" --cursor 0 --max-bytes 65536`.
  Passive `task note` or `dispatch note` updates the stall timer. Use `msg ask`
  and `msg reply` for decisions that need a thread. If a launch reply is lost,
  replay the same request ID with identical parameters.
- Use `outcome ingest`, `outcome observe`, and independent review after
  confirmed worker exit. Check the deliverable against the brief and record
  which claims you verified. Use `dispatch finish --seal "$CANDIDATE_SEAL"`
  to accept the attempt. Use `run complete` when all tasks in a multi-task
  run are accepted.
- For a failed or stalled attempt, stop the worker and confirm its exit.
  Reject the dispatch, release its workspace claim, and name the old attempt
  with `--retry-of` when retrying. If repeated operational failures trip the
  circuit breaker, fix the cause and use `task reopen` before starting a new
  retry series. Reconnect to an existing remote attempt before retrying if
  its exit is still unknown.

## Available connectors

- Use `muse.connector_search` to find other connectors and `muse.skill_search` to find related skills.

- If nothing here fits, look on the web for a maintained API or MCP server and set it up with the Custom Connectors and MCPs skill, if installed, or build a custom connector.

## Alternatives for better results

- Run the research directly in the main session when the task is small or needs interactive judgment, and reserve local-agent dispatch for work that benefits from a separate machine or a long unattended run.

- Split a large brief into sequential dispatches (or DAG-linked tasks via `mao task create --depends-on`) with a checkpoint review or decision gate between them when one run would need an open-ended search budget.

## Historical dispatch state

Use a fresh `--state-dir` for further execution of a run containing an old
`one-v1` dispatch. Inspect historical dispatches and receipts in their
original state directory. Existing outcome-v2 dispatches retain their
frozen TaskSpec, workspace, and settlement evidence.
