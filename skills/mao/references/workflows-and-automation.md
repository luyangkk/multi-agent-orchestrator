# Adaptive, Live, and Autonomous Workflows (Tier 2)

Load this reference when using `mao workflow` (`workflow-v1`, `workflow-live-v1`, `workflow-auto-v1`), planning multi-agent DAGs, or running `workflow run --execute`.

For simple, low-risk, objective tasks that still run through `workflow`, pass `--allow-solo` (CLI) or set `"planning": {"mode": "adaptive", "allow_solo": true}` (policy) to select the single-node `solo` fast template (1 worker + 1 independent verifier call, 0 planner calls, one-way escalation out of `solo` on non-operational failure).

## Adaptive Workflow Suggestions (`workflow-v1`)

- Offline `mao workflow` planning commands are an advisory compiler, never an execution or approval authority. They do not call models or change the state database.
- Freeze the user's original request, approved scope/risk, and total budget in an intent record. Run `workflow intake --input intent.json --json` to obtain a task-compilation request. Produce a contract and verify every requirement against its criteria. Validate with `workflow plan --contract contract.json --intake intake.json --json` (pass `--allow-solo` when eligible).
- For nontrivial work, use `workflow request --contract contract.json --json`, produce a structured proposal, then compile with `workflow plan --contract contract.json --proposal proposal.json --intake intake.json --json`. Choose the smallest sufficient template: `solo` (when eligible & opted in), `direct`, `parallel`, `deliberation`, `investigation`, or `improvement`.
- Keep independent first proposals blind. Cross-critiques must cite evidence and a way to resolve disagreement. The adjudicator can request an experiment rather than force a vote. Bound discussion with node/call/replan budgets.
- Write inspectable artifacts with `workflow bundle --plan plan.json --output-dir <new-directory> --json`. Review its registration argv before creating the run/DAG; bundles grant no writable paths, tools, budget, or approval.
- Before each dispatch, generate `workflow context --plan plan.json --node <id> --catalog catalog.json --snapshot snapshot.json --json`. Copy its `brief` into that unstarted task's `TASK.md` only when `ready=true`. Never edit a running task's brief or silently compress pinned criteria.
- Build snapshots from actual dispatch/settlement observations (receipts alone are not `accepted`). `workflow tick` recommends ordinary progress without a model call. Validate revised proposals with `workflow revise --plan ... --snapshot ... --proposal ... --reason ...`. Confirm exit/effects before replacing failed work and preserve retired authors.
- Normal independent coordinator settlement controls completion; reviewer nodes produce evidence and cannot self-sign. See `docs/adaptive-workflows.md`.

## Live Workflows (`workflow-live-v1`)

- Prefer `workflow register` with reviewed principal/adapter assignments and `--request-id` over manually replaying bundle argv.
- `workflow observe --run <id>` derives snapshots from actual SQLite state; `workflow advance` recommends next actions without dispatching. Bind TaskSpecs/workspaces and use normal routing, quotas, permission gates, and dispatch separately.
- Apply managed revisions with `workflow reconcile` and the exact last observed `state_digest`. Stale state, open gates, protected TaskSpecs, or out-of-band graph changes require fresh inspection. Use new identities for failed replacements.
- `workflow watch` monitors a bounded number of times and does not start agents.
- Ask workers to use the context's structured result format and run `workflow feedback` to check criterion coverage and unresolved findings. Valid JSON and self-reported passes are not evidence of acceptance.

## Authorized Automatic Workflows (`workflow-auto-v1`)

- `workflow run --execute` requires an explicitly approved, contract-digest-bound policy. It can spend quota and launch workers; never substitute it for `advance` or `watch` without approval.
- **`solo` fast template eligibility** (all required; deterministically enforced by `select_template` and `validate_nodes`):
  - `contract.risk == "low"`
  - `contract.scope.sensitivity != "restricted"`
  - No `blocking: true` questions
  - `signals.task_type` in `("mechanical", "coding", "research")`
  - `signals.ambiguity == "low"`, `signals.coupling == "low"`, `signals.parallelizable == False`
  - `signals.verifiability == "objective"`
  - Non-operational failures (`QUALITY`, `TRUNCATION`, `CONTRACT_VIOLATION`) must escalate out of `solo` during replanning; only `INFRA`/`QUOTA` runtime reroutes may stay in `solo`.
- `solo` dispatches default to `--protocol combined` and reuse the single passing node verification as the run verification (when no source worktree delivery checkout is used), yielding **1 worker call + 1 verifier call + 0 planner calls**.
- Use only allowlisted registry units and an independently trusted verifier, preserve command journals when resuming, and inspect returned `status`.
- Local source editing requires the extra `workspace` policy, original path grants, immutable base commit, and explicit temporary-ref approval; code is delivered from isolated worktrees, never automatically merged or pushed.
- Native `planner.gateway` selects an explicit OpenAI/Anthropic model and env-var credential name; it cannot replace the independent verifier and never silently retries or switches models.
- Real-provider pilots and remote effects need separate authorization and evidence. See `docs/autonomous-workflows.md`.
