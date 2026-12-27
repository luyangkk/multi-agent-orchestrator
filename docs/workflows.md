# Dispatch and Acceptance Workflows

This guide covers the two multi-step workflows beyond the single-task quickstart in [README.md](../README.md):

1. **[Outcome Workflows](#outcome-workflows)** — Structured settlement with frozen `TaskSpec` contracts, independent observation and review, `coding` Git worktrees, the Codex `read-only` exception, and controlled external effects.
2. **[Multi-Task Coordinator Workflow](#multi-task-coordinator-workflow)** — Multi-task runs with DAG dependencies, decision gates, SSH placement, polling, receipts, verification, and retry / circuit-breaker recovery.

For all 24 top-level commands and global options, see the [CLI Command Reference](cli-reference.md). For internal state machines and schemas, see [Architecture](architecture.md). For contract compilation, model-proposed plans, and scoped context bundles, see [Adaptive Workflows](adaptive-workflows.md).

---

## Outcome Workflows

### Tier 1 Fast Path (2-Step Quick/Accept & Combined Receipt)

When `mao --version --json` includes `quick-dispatch-v1` and the task is low-risk, has no external `effects` or widened/interactive tools, and produces a single `file_set` deliverable in a writable `task_dir`, use the two-step facade instead of the 12-step atomic flow:

```bash
mao dispatch quick --agent codex --prompt "Summarize the findings in result.md." \
  --request-id report-01 --wait --json
mao dispatch accept "$DISPATCH_ID" --reviewer "$REVIEWER_ID" \
  --notes "Read result.md and verified all items" --json
```

- **Protocol modes (`--protocol` on `dispatch quick` and `worker start`)**:
  - `minimal` (default for `dispatch quick`, Option B): Worker prompt omits receipt/outcome JSON schemas, `Skeleton-first`, and `mao effect event` boilerplate. The worker writes only `result_file` and exits `0`; `outcome ingest` synthesizes the declaration after verifying normal exit and a non-empty non-symlink `result_file` inside the workspace. Hard eligibility gates reject non-`low` risk, `effects`, `allow_no_op`, non-`task_dir` workspaces, non-`file_set` outcomes, and `--allow-interactive-tools`.
  - `combined` (Option A): Worker writes one token-bound receipt JSON containing both receipt fields and `completion` + `declaration` (or shorthand `items`). `outcome ingest` reads it when no separate `.outcome.json` exists.
  - `standard` (default for `worker start`): Existing two-file protocol (separate receipt and `<dispatch_id>.outcome.json`); `mao effect event` prompt instructions are omitted automatically when the TaskSpec has no `effects`.
- **Acceptance contract bridge (`--contract <contract_id>`)**: `mao dispatch accept` verifies that the contract belongs to the dispatch's task/attempt and passes `contract recheck` with `verdict: "verified"` (refusing drift) before recording the review pass and sealing.
- For failed Tier 1 attempts, run `mao dispatch reject`, confirm exit, and escalate to the Tier 2 retry/governance path below.

### Single-Task Entry Point and 6-Step Acceptance

Check for `outcome` in `mao --version --json` before launching. Every dispatch uses a frozen TaskSpec and registered workspace.

```bash
mao run create --name "report-run" --json
mao task create --run "$RUN_ID" --slug report --brief "$TASK_DIR/TASK.md" \
  --result-file "$TASK_DIR/result.md" --json
mao task profile render report --workspace-id "$WORKSPACE_ID" > spec.json
mao task spec set "$TASK_ID" --file spec.json --json
mao workspace register "$WORKSPACE_ID" --kind task_dir --root "$TASK_DIR" --json
mao worker start --task "$TASK_ID" --agent codex --workspace-id "$WORKSPACE_ID" \
  --request-id report-01 --wait --json
```

The worker writes the result, a token-bound receipt, and the separate outcome declaration (`<dispatch_id>.outcome.json`). After the worker exits, the coordinator uses the same state directory for each step.

```bash
mao outcome ingest "$DISPATCH_ID" --json
mao outcome observe "$DISPATCH_ID" --json
mao outcome show "$DISPATCH_ID" --json
mao outcome review "$DISPATCH_ID" --check review --subject-digest "$SUBJECT_DIGEST" \
  --reviewer "$REVIEWER_ID" --verdict pass --notes "Compared the report against the source data" --json
mao outcome show "$DISPATCH_ID" --json
mao dispatch finish "$DISPATCH_ID" --seal "$CANDIDATE_SEAL" --notes "Accepted after independent review" --json
```

Use `subject_digest` from the first `outcome show` and `candidate_seal` from the second. A succeeded receipt records the worker's claim. Only `finish` accepts the outcome and unlocks downstream tasks. It releases the accepted workspace claim and attempts to complete an eligible single-task run. If `run_completed` is false after acceptance, resolve the run blocker and replay `finish` with the same seal and notes, or use `mao run complete`. Use `mao run complete` for eligible multi-task runs.

### Coding Worktrees and Explicit Workspace Flow

`mao task profile list` shows the eight portable templates. Render a TaskSpec with `mao task profile render coding --workspace-id "$WORKSPACE_ID"`, register the matching `git_worktree` workspace, and save the rendered JSON with `mao task spec set "$TASK_ID" --file spec.json`. Keep the brief in the task directory and write the deliverable and outcome declaration inside the checkout. Start with `mao worker start --workspace-id "$WORKSPACE_ID" --task "$TASK_ID" --agent codex`. For writable local launches with Codex, Claude, or agy, MAO creates `<state_dir>/protocols/<dispatch_id>/` for the token-bound receipt. The launch output reports `receipt_file`. Use this explicit workspace flow for coding and for tasks that need additional checks or effects. `mao outcome providers --json` shows the available providers.

### Managed SSH report dispatch

Configure an SSH alias with non-interactive authentication and a verified host key in `known_hosts`. Install a MAO build with managed SSH support on the execution host and make the selected agent available in its non-interactive PATH. Supply an absolute `--remote-mao` path when that PATH does not contain `mao`. Give each execution host a durable remote state root writable by its SSH account.

On the coordinator, create a ready task with a local brief and freeze a `report` TaskSpec with a workspace ID. The coordinator registers the task's local directory for its claim. The execution host creates a private workspace and state directory below the remote root for each attempt. The writable deliverable is a single non-empty UTF-8 `result.md` of at most 128 KiB.

```bash
mao task profile render report --workspace-id "$WORKSPACE_ID" > report-spec.json
mao task spec set "$TASK_ID" --file report-spec.json --json
mao dispatch ssh --task "$TASK_ID" --agent codex --host "$SSH_ALIAS" \
  --remote-root "$REMOTE_ROOT" --request-id "$REQUEST_ID" --json
mao worker status "$DISPATCH_ID" --json
```

Read the dispatch ID from the response or error details. After a lost reply, inspect it with `worker status` and replay the same `dispatch ssh` request ID with the same arguments. The coordinator records the execution identity before sending the launch. Replay requires that same executor record. The execution host supervises the worker independently of SSH and reports its confirmed exit. Use `worker stop "$DISPATCH_ID"` to stop the remote worker and verify its exit before rejecting the attempt.

After confirmed exit, ingest and observe from the coordinator. Check the report text against the task and record the independent review against the shown subject digest. Follow the [standard acceptance steps](#single-task-entry-point-and-6-step-acceptance) and read the report using `mao dispatch report "$DISPATCH_ID" --json` after observation. Run `dispatch finish` from the coordinator with the current seal. It submits the finish to the execution host, then records that same settlement and report in the coordinator's DAG. If the finish reply is lost, retry with the same seal and notes. An accepted report can be read from the coordinator without reconnecting.

This path supports ordinary run/task DAGs and the managed Claude, agy, and Codex adapters. For a host-local workflow, invoke the local outcome commands over SSH on the execution host.

### Read-Only Exception (Codex `--sandbox read-only`)

For a read-access TaskSpec launched with Codex `--sandbox read-only`, the coordinator records the declared outcome using the worker's final report and verifies it independently. A confirmed normal zero exit, the token-bound declaration, and independent outcome evidence allow `finish` without a receipt. Write-access launches use the token-bound JSON receipt.

### Codex Web Search Opt-In and Split-Role Workflows

Codex launches default to `--web-search disabled` with `sandbox_workspace_write.network_access=false`, while loading only whitelisted connection/provider settings from the caller's `CODEX_HOME/config.toml` into an ephemeral per-dispatch `CODEX_HOME`. When a task needs built-in web search, opt in explicitly with `--web-search cached|indexed|live` on `worker start`, `dispatch quick`, or `dispatch ssh` (`network_access=false` remains enforced for shell commands). For stronger isolation, split research and editing across two tasks: run the research step with `--sandbox read-only --web-search live`, then run the implementation step with `--sandbox workspace-write --web-search disabled`.

### Controlled Effects and Independent Readback

For a TaskSpec effect, a live worker with authorized state access can propose an `effect intent` using its launch token. A sandboxed worker can send the proposed effect ID and idempotency key to the coordinator to record. The coordinator resolves the approval gate and calls `effect execute` with the same idempotency key. `effect readback` gathers independent evidence and `effect reconcile` records the disposition when conclusive. Partial completion and unknown or in-flight effects block `finish`. The built-ins cover local mock, numeric-loopback HTTP, and a sandboxed fixture command. A Python caller can configure its own broker. See the [outcome lifecycle](architecture.md#310-outcome-settlement).

---

## Multi-Task Coordinator Workflow

Create each task with a brief in its own directory. Use `--depends-on "$UPSTREAM_TASK_ID"` on tasks that consume an upstream deliverable. The downstream task becomes ready when the upstream dispatch finishes with its current seal.

```bash
mao run create --name "Quarterly analysis" --json
mao task create --run "$RUN_ID" --slug analysis --brief "$TASK_DIR/TASK.md" \
  --result-file "$TASK_DIR/result.md" --json
mao task ready --run "$RUN_ID" --json
mao workspace register "$WORKSPACE_ID" --kind task_dir --root "$TASK_DIR" --json
mao task profile render report --workspace-id "$WORKSPACE_ID" > report-spec.json
mao task spec set "$TASK_ID" --file report-spec.json --json
mao worker start --task "$TASK_ID" --agent claude --request-id launch-analysis-01 --json
```

If launch requires a decision, create a blocking gate with `mao gate create --task "$TASK_ID" --category permissions --question "Approve use of the source data?" --options approve,reject`. Record the decision using `mao gate resolve "$GATE_ID" --resolution approve --notes "Approved for this task"`.

To record a dispatch before launch, use `mao dispatch create --task "$TASK_ID" --request-id "$CREATE_REQUEST_ID"`. Pass the returned `--dispatch-id` to `worker start`. The worker uses that attempt's frozen TaskSpec and workspace.

Monitor with `mao check --run "$RUN_ID"` and `mao worker status "$DISPATCH_ID"`. Follow the [acceptance steps](#single-task-entry-point-and-6-step-acceptance) after confirmed exit. Then use `mao task ready` to find newly ready tasks and `mao run complete "$RUN_ID"` after all tasks are accepted.

### Retries and stall recovery

Read local logs with `mao worker read "$DISPATCH_ID" --cursor 0 --max-bytes 65536`. Stop a stalled worker with `mao worker stop "$DISPATCH_ID"`. After confirmed exit, record `mao dispatch reject "$DISPATCH_ID" --reason "Describe the reason"` and release the attempt's workspace claim with `mao workspace release "$WORKSPACE_ID" --dispatch "$DISPATCH_ID" --generation "$GENERATION"`. Retry with `worker start --retry-of "$DISPATCH_ID" --changes "Describe the fix"`. After three consecutive operational failures, rejection trips the circuit breaker. Correct the issue and use `mao task reopen "$TASK_ID" --notes "Describe the fix"` to start a new retry series.

For a managed SSH report, stop and inspect the worker from the coordinator using the dispatch ID. If the connection drops, reconnect to the same attempt to confirm exit and settle it. SSH attempts have separate workspaces.

## See Also

- [CLI Command Reference](cli-reference.md) — Full command table and global options.
- [Architecture](architecture.md) — State machine transitions, [outcome settlement](architecture.md#310-outcome-settlement), and adapter safety boundaries.
- [Coordinator Skill](../skills/mao/SKILL.md) — Operating discipline for coordinator agents driving `mao`.
