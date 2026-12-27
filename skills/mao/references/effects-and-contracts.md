# Effects, Contracts, Worktrees, DAGs, and SSH (Tier 2)

Load this reference when running the full `outcome` lifecycle, editing Git repositories, invoking controlled external effects, running acceptance contracts, coordinating multi-task DAGs, or dispatching over managed SSH.

## Full 6-Step Outcome Dispatch

Writable outcome workspaces require a managed adapter (`claude`, `agy`, or `codex`). Keep the same `--state-dir` throughout:

```bash
mao run create --name "$RUN_NAME" --json
mao task create --run "$RUN_ID" --slug "$SLUG" --brief "$TASK_DIR/TASK.md" \
  --result-file "$TASK_DIR/result.md" --json
mao task profile render report --workspace-id "$WORKSPACE_ID" > spec.json
mao task spec set "$TASK_ID" --file spec.json --json
mao workspace register "$WORKSPACE_ID" --kind task_dir --root "$TASK_DIR" --json
mao worker start --task "$TASK_ID" --agent codex --workspace-id "$WORKSPACE_ID" \
  --request-id "$REQUEST_ID" --wait --json
```

Use `--protocol combined` on `worker start` to have the worker write a single combined receipt+outcome JSON (instead of two separate files), or `--protocol standard` for the legacy two-file protocol.

Save the dispatch ID, result path, receipt path, and outcome declaration path (`<dispatch_id>.outcome.json`). Follow `next_command` when the response is unclear; replay uncertain launches with the same `--request-id`.

1. Confirm worker exit. Run `mao outcome ingest "$DISPATCH_ID" --json` and `mao outcome observe "$DISPATCH_ID" --json`. Check every required item succeeded.
2. Read the output and inspect observed changes or JSON. Use `subject_digest` from `mao outcome show "$DISPATCH_ID" --json` to record the independent check with the actual reviewer identity:

   ```bash
   mao outcome review "$DISPATCH_ID" --check review --subject-digest "$SUBJECT_DIGEST" \
     --reviewer "$REVIEWER_ID" --verdict pass --notes "$REVIEW_NOTES" --json
   ```

3. Read the current `candidate_seal` from `mao outcome show "$DISPATCH_ID" --json` after all reviews, then settle:

   ```bash
   mao dispatch finish "$DISPATCH_ID" --seal "$CANDIDATE_SEAL" --notes "$ACCEPTANCE_NOTES" --json
   ```

   For a partial outcome, reject with `mao dispatch reject "$DISPATCH_ID" --reason "$REASON" --json`, resolve outstanding effects, confirm exit, release the workspace claim, and plan the remaining work as a new attempt.

## Managed SSH Reports

For an approved report in a coordinator run/task DAG, freeze a `report` TaskSpec with a workspace ID and run:

```bash
mao dispatch ssh --task "$TASK_ID" --host "$SSH_ALIAS" \
  --remote-root "$REMOTE_ROOT" --agent "$ADAPTER" --request-id "$REQUEST_ID" --json
```

The host needs a verified SSH key, non-interactive login, and MAO with the managed adapter on its PATH (use `--remote-mao` for an explicit path). Keep the state root durable and replay an uncertain start with the same request ID.

Use `worker status` from the coordinator to wait for confirmed exit. Ingest and observe on the same dispatch ID, inspect `mao dispatch report "$DISPATCH_ID" --json`, review against the shown `subject_digest`, and run `dispatch finish` with the executor's current seal. Replay an interrupted finish with the same seal and notes. For a failed attempt, confirm exit before `dispatch reject`. See `docs/workflows.md#managed-ssh-report-dispatch`.

## TaskSpec Profiles and Controlled Effects

`mao task profile list` lists `report`, `coding`, `batch`, `review`, `ops`, `comms`, `media`, and `long-running`. Render with `mao task profile render "$PROFILE" --workspace-id "$WORKSPACE_ID"`, set with `mao task spec set "$TASK_ID" --file spec.json`, register the matching workspace (e.g., `git_worktree` for `coding`), and launch with `mao worker start --workspace-id "$WORKSPACE_ID" --task "$TASK_ID" --agent "$ADAPTER"`. Pin `--spec-version` when selecting an earlier version.

Declare each effect in the TaskSpec before dispatch:
1. Plan with `mao effect intent "$DISPATCH_ID" --effect "$EFFECT_ID" --idempotency-key "$KEY" --json`.
2. Confirm target, action, risk, and scope with the approving user before resolving its gate.
3. Use the same key for `effect execute`, `effect readback`, and `effect reconcile`.
4. Reconcile lost or ambiguous responses before retrying or settling.
5. Use `effect compensate` only for a separately declared and approved compensation. Keep credential values out of specs, evidence, and logs.

## Independent Acceptance Contracts

1. **Before dispatch**, protect the acceptance test/inputs and write a UTF-8 JSON spec (`contract.json`):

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

   Create and run the baseline immediately:

   ```bash
   mao contract create --task "$TASK_ID" --root "$REPO" --spec-file contract.json --id acceptance-1 --json
   mao contract show acceptance-1 --json
   mao contract list --task "$TASK_ID" --json
   ```

2. **Inspect the baseline** and record the sealed contract ID and hash in the brief. A check that already passes is `vacuous` and contributes no proof; revise with `--supersedes acceptance-1` before dispatch if needed. Review debt defaults to disabled.
3. **After the author exits**, verify independently from the coordinator environment:

   ```bash
   mao contract verify acceptance-1 --dispatch "$DISPATCH_ID" --json
   mao ledger list --dispatch "$DISPATCH_ID" --json
   ```

   A demonstrated failure records `QUALITY`; attributable protected-file tampering records `CONTRACT_VIOLATION` (both `refuted`). Unexplained edits, timeouts, or errors stay `unverified`.
4. **Just before accepting/merging**, run `mao contract recheck acceptance-1 --json` to detect tree drift without rerunning checks (or pass `--contract acceptance-1` to `mao dispatch accept`). Never roll back someone else's work automatically.

## Coordinate Multi-Task Runs & Recovery

- Materialize each task brief (`TASK.md`) in a fresh task directory before launching; include verified baseline facts with sources, a named deliverable with section-level length budgets, and primary-source citation rules.
- Register tasks and DAG dependencies (`mao task create --depends-on <upstream_task_id>`); inspect with `mao task ready --run <run_id>` and `mao task dag <run_id>`.
- Pause launch decisions with `mao gate create` / `mao gate resolve`.
- Reuse a pre-created dispatch (`mao dispatch create`) via `mao worker start --dispatch-id`.
- Monitor with `mao check --run "$RUN_ID"`, `mao worker status "$DISPATCH_ID"`, and `mao worker read "$DISPATCH_ID" --cursor 0 --max-bytes 65536`. Passive `task note` / `dispatch note` updates the stall timer; use `msg ask` / `msg reply` for decision threads.
- For failed/stalled attempts: stop the worker, confirm exit, `dispatch reject`, release its workspace claim, and retry with `--retry-of`. After three consecutive operational failures trip the circuit breaker, fix the cause and use `mao task reopen` for a fresh retry series.
- Split large briefs into sequential or DAG-linked tasks with checkpoint reviews/gates when one run would need an open-ended search budget.

## Legacy Dispatch State

All dispatches use frozen TaskSpec and outcome settlement. Pre-v12 or `one-v1` state directories are refused on open; use a fresh `--state-dir`. Existing v12–v15 outcome databases upgrade in place to v16.
