# Workflows: outcome-v2 and Advanced one-v1

This guide covers the two multi-step workflows beyond the single-task quickstart in [README.md](../README.md):

1. **[outcome-v2 Workflows](#outcome-v2-workflows)** — Structured settlement with frozen `TaskSpec` contracts, independent observation and review, `coding` Git worktrees, the Codex `read-only` exception, and controlled external effects.
2. **[Advanced one-v1 Coordinator Workflow](#advanced-one-v1-coordinator-workflow)** — Multi-task runs with DAG dependencies, decision gates, SSH placement, polling, receipts, verification, and retry / circuit-breaker recovery.

For all 24 top-level commands and global options, see the [CLI Command Reference](cli-reference.md). For internal state machines and schemas, see [Architecture](architecture.md). For contract compilation, model-proposed plans, and scoped context bundles, see [Adaptive Workflows](adaptive-workflows.md).

---

## outcome-v2 Workflows

### Single-Task Entry Point and 6-Step Acceptance

Check for `one-v2` in `mao --version --json` before launching. This checkout uses `outcome-v2` for all `dispatch one` calls. The explicit flag below also selects it on v0.3.1.

```bash
mao dispatch one --protocol outcome-v2 --agent codex --profile report \
  --text-file task.txt --request-id report-01 --wait --json
```

This local entry point creates a task directory, registers a workspace, and freezes a TaskSpec. The default profile is `report`. The worker writes the result, a token-bound receipt, and the separate `outcome_file` described in `TASK.md`. After the worker exits, the coordinator uses the same state directory for each step.

```bash
mao outcome ingest "$DISPATCH_ID" --json
mao outcome observe "$DISPATCH_ID" --json
mao outcome show "$DISPATCH_ID" --json
mao outcome review "$DISPATCH_ID" --check review --subject-digest "$SUBJECT_DIGEST" \
  --reviewer "$REVIEWER_ID" --verdict pass --notes "Compared the report against the source data" --json
mao outcome show "$DISPATCH_ID" --json
mao dispatch finish "$DISPATCH_ID" --seal "$CANDIDATE_SEAL" --notes "Accepted after independent review" --json
```

Use `subject_digest` from the first `outcome show` and `candidate_seal` from the second. A succeeded receipt records the worker's claim. Only `finish` accepts the v2 outcome and unlocks downstream tasks. It releases the accepted workspace claim and attempts to complete an eligible single-task run. If `run_completed` is false after acceptance, resolve the run blocker and replay `finish` with the same seal and notes, or use `mao run complete`. Use `mao run complete` for eligible multi-task runs. `--demo` uses the same `report` lifecycle on this checkout, with a fixed offline worker. It returns `unverified` until independently reviewed and sealed.

### Coding Worktrees and Explicit Workspace Flow

`mao task profile list` shows the eight portable templates. Render a TaskSpec with `mao task profile render coding --workspace-id "$WORKSPACE_ID"`, register the matching `git_worktree` workspace, and save the rendered JSON with `mao task spec set "$TASK_ID" --file spec.json`. Keep the brief in the task directory and write the deliverable and outcome declaration inside the checkout. Start with `mao worker start --protocol outcome-v2 --workspace-id "$WORKSPACE_ID" --task "$TASK_ID" --agent codex`. For writable local launches with Codex, Claude, or agy, MAO creates `<state_dir>/protocols/<dispatch_id>/` for the token-bound receipt. The launch output reports `receipt_file`. Use this explicit workspace flow for coding and for tasks that need additional checks or effects. `mao outcome providers --json` shows the available providers.

### Run on a remote execution host

Use SSH to run MAO on the execution host, keeping the supervisor, workspace, observations and state directory on that host. From MAO's point of view this is a local v2 dispatch. After a disconnect, reconnect and use the same state directory and request ID to inspect or replay an uncertain start. Do not treat a lost SSH session as confirmed worker exit. This does not share a DAG across hosts; `worker start --host` has not yet been migrated to v2.

### Read-Only Exception (Codex `--sandbox read-only`)

For a read-access TaskSpec launched with Codex `--sandbox read-only`, the coordinator records the declared outcome using the worker's final report and verifies it independently. A confirmed normal zero exit, the token-bound declaration, and independent outcome evidence allow `finish` without a receipt. Write-access launches use the token-bound JSON receipt.

### Controlled Effects and Independent Readback

For a TaskSpec effect, a live worker with authorized state access can propose an `effect intent` using its launch token. A sandboxed worker can send the proposed effect ID and idempotency key to the coordinator to record. The coordinator resolves the approval gate and calls `effect execute` with the same idempotency key. `effect readback` gathers independent evidence and `effect reconcile` records the disposition when conclusive. Partial completion and unknown or in-flight effects block `finish`. The built-ins cover local mock, numeric-loopback HTTP, and a sandboxed fixture command. A Python caller can configure its own broker. See the [outcome-v2 lifecycle](architecture.md#310-outcome-v2-settlement).

---

## Advanced one-v1 Coordinator Workflow

The short `one` flow is enough for one local task. The run/task/worker workflow below adds DAG dependencies, decision gates, SSH placement, retries, and lower-level lifecycle control.

```bash
# 1. Create a run
mao run create --name "q4-treasury" --objective "Analyze Q4 US Treasury flows" --json

# 2. Create a fresh per-task directory and write the task brief before launching
mkdir -p ~/workspace/tasks/us-treasury
cat <<'EOF' > ~/workspace/tasks/us-treasury/TASK.md
# Task Brief: US Treasury Flows (2026-12-14)
- Write deliverable to: result.md (skeleton first, fill one section at a time)
- Section budgets: Summary (150w), Flows (300w), Risks (200w)
- Cite primary sources for every figure, or mark [unverified]
- Write completion receipt JSON to: <dispatch_id>.receipt.json
EOF

# 3. Register the task (with optional DAG dependencies via --depends-on)
mao task create \
  --run <run_id> \
  --slug us-treasury \
  --brief ~/workspace/tasks/us-treasury/TASK.md \
  --result-file ~/workspace/tasks/us-treasury/result.md \
  --json

mao task ready --run <run_id> --json

# 4. (Optional) Gate high-impact choices before starting work
mao gate create \
  --task <task_id> \
  --category permissions \
  --question "Approve read-only web fetch for primary Treasury TIC tables?" \
  --options "approve,reject" \
  --json

mao gate resolve <gate_id> --resolution approve --notes "User approved" --json

# 5. Launch a headless worker locally or over SSH (use --dry-run to inspect; add --prompt-prefix "/boost" for slash-command modes)
mao worker start \
  --task <task_id> \
  --agent claude \
  --host local \
  --timeout 1800 \
  --stall-timeout 300 \
  --request-id req-launch-01 \
  --json

# 6. Monitor inbox events and worker progress (refreshes liveness/stalls automatically)
mao check --run <run_id> --wait --timeout 60 --limit 20 --json
mao worker status <worker_id> --json
mao worker read <worker_id> --cursor 0 --max-bytes 65536 --json

# 7. Record or ingest the completion receipt (local workers: auto-ingested from <task_dir>/<dispatch_id>.receipt.json on exit;
#    SSH workers: retrieve the original receipt file from the remote host and ingest it — never fabricate a success receipt)
mao receipt show <dispatch_id> --json
# Or manually ingest / record if needed:
# mao receipt ingest --dispatch <dispatch_id> --file ~/workspace/tasks/us-treasury/<dispatch_id>.receipt.json --json
# mao receipt record --dispatch <dispatch_id> --outcome succeeded --summary "Done" --files-changed result.md --json

# 8. Verify after reading result.md and checking primary sources
mao receipt verify <dispatch_id> --status verified --notes "Primary TIC data checked" --json
mao task verify <task_id> --status verified --notes "Within word budget; sources confirmed" --json

# 9. Release the worker and complete (or stop) the run
mao worker release <worker_id> --json
mao run complete <run_id> --json
```

### Retries, Stall Recovery, and Circuit Breaker

If a worker stalls or aborts early, inspect logs with `mao worker read`, stop it with `mao worker stop <worker_id>` (or fence an unreachable process without killing via `mao worker abandon <worker_id>`), fix the root cause in `TASK.md` or permissions, and re-dispatch with `--retry-of <prev_dispatch_id> --changes "..."` reusing the same `task_dir`. After 3 consecutive infrastructure/start/timeout/unverified failures in a local retry chain, the dispatch trips `circuit_broken` (remote SSH attempts that stay `unverified` keep that status and block retry until the original receipt is retrieved and ingested); fix the underlying issue and run `mao task reopen <task_id> --notes "..."` before starting a fresh series.

---

## See Also

- [CLI Command Reference](cli-reference.md) — Full command table and global options.
- [Architecture](architecture.md) — State machine transitions, [outcome-v2 settlement](architecture.md#310-outcome-v2-settlement), and adapter safety boundaries.
- [Coordinator Skill](../skills/mao/SKILL.md) — Operating discipline for coordinator agents driving `mao`.
