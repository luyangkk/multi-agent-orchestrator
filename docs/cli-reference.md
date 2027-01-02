# CLI Command Reference

Complete command reference for `mao` (Multi-Agent Orchestrator). For a quick start, see [README.md](../README.md); for end-to-end dispatch and settlement examples, see [Workflows](workflows.md).

## Global Options & Conventions

- **Global options** (`--json`, `--state-dir`, and `--debug` are valid before or after any subcommand):
  - `--json` — Emit machine-readable JSON output.
  - `--state-dir <path>` — Override state directory (default `$MAO_STATE_DIR` or `./.mao`, gitignored).
  - `--debug` — Re-raise unexpected errors with a full traceback.
- `mao --version --json` (top-level only) reports the CLI version and `capabilities` (`outcome`, `quick-dispatch-v1`, `workflow-v1`, `workflow-live-v1`, `workflow-auto-v1`, `workflow-solo-v1`, `workflow-optimize-v1`, `capability-eval-v1`, `workflow-learning-v1`, `workflow-shadow-v1`, `learning-dataset-v1`, `workflow-evaluation-v1`, `workflow-pricing-v1`, `workflow-fallback-v1`) without opening the state database. Note `mao task spec set|show --version` is a different, integer-valued option.
- **Idempotency**: Key mutating commands accept `--request-id <id>`. Replaying the same ID with identical parameters returns the existing dispatch/result without launching a duplicate worker; reusing the same ID with different parameters is rejected.
- **Multiline file inputs**: Commands accept `--body-file`, `--summary-file`, `--note-file`, and `--question-file` instead of inline text flags.
- **Worker environment fallbacks**: Worker-side calls fall back to `$MAO_RUN_ID`, `$MAO_TASK_ID`, and `$MAO_DISPATCH_ID` when IDs are omitted.

## Command Groups

| Group | Commands | Purpose |
| :--- | :--- | :--- |
| **`preflight`** | `mao preflight [--ttl 300] [--refresh]` | Check local CLI paths, versions, login hints and headless modes. |
| **`ledger`** | `mao ledger record\|list` | Record or query failures by class and dispatch. |
| **`pool`** | `mao pool create\|list\|show\|reserve\|release\|cooldown` | Reserve shared lanes by plan, enforce optional wave caps and set cooldowns. |
| **`contract`** | `mao contract create\|show\|list\|verify\|recheck` | Independent acceptance contracts: hash-sealed checks and protected paths, three-state verdicts with sealed evidence, vacuous-baseline marking, Tree Drift downgrade. |
| **`registry`** | `mao registry create\|update\|show\|list\|delete\|import\|validate\|export\|snapshot` | Manage routing declarations (CapabilityProfile, QuotaPool, RuntimeNode, routing units) as validated data; site-config import rejects secret-like fields. |
| **`plan`** | `mao plan --requirement <file> --snapshot <file> --strategy-version <v>` | Pure deterministic routing-plan selector over a frozen snapshot: hard-filter SKIP reasons (including `evidence_stale`), Beta evidence gates, lead-reviewer reservation, `frozen` when nothing qualifies. No I/O, no dispatch. |
| **`evidence`** | `mao evidence record\|list\|stats\|export` | Posterior 60-day evidence attribution, Beta lower-bound aggregation, and Batch 3 selector-ready export (operational failures isolated from quality). |
| **`learning`** | `mao learning status\|evaluate\|export` | [Diagnose a saved preview](workflow-learning.md#diagnose-a-cold-start) with `status --preview DIR`, [evaluate predictions](workflow-learning.md#evaluate-cross-task-predictions-offline) or export eligible JSONL with `--output FILE [--anonymize]`. |
| **`shadow`** | `mao shadow record\|outcome\|show\|list\|report\|workflow` | Compare manually recorded plans or inspect [automatic workflow observations](workflow-learning.md#evaluate-shadow-routes) with `mao shadow workflow [--run ID] [--role ROLE] [--task-family report\|coding] [--window-days N] [--details]`. |
| **`workflow`** | `mao workflow example\|templates\|scout\|optimize\|intake\|request\|plan\|validate\|snapshot\|context\|feedback\|revise\|tick\|bundle`; `register\|observe\|advance\|reconcile\|watch\|run\|benchmark` | Offline planning (pass `--allow-solo` on `plan`/`request` to opt into the single-node `solo` fast template for low-risk objective contracts), contexts, and structured feedback; opt-in transactional registration/reconciliation, read-only live-state advice, and explicit `--execute` runs/benchmarks. See [Adaptive Workflows](adaptive-workflows.md), [Live Workflows](live-workflows.md), [Autonomous Workflows](autonomous-workflows.md), and [Workflow Benchmark](workflow-benchmark.md). |
| **`probe`** | `mao probe suite\|plan\|spec\|record\|status\|list\|reset-baseline\|events` | Verify suites, plan and reserve runs, render a probe-bound report TaskSpec, record settled results, and manage drift baselines. |
| **`capability`** | `mao capability suite\|run\|matrix\|export` | [Compare local models](capability-evaluation.md) on fixed or seeded synthetic cases. Set `--pool NAME LANES UNIT_LIST` for bounded parallel trials. Only `run --execute` launches workers. |
| **`worktree`** | `mao worktree create\|list\|show\|claim\|release\|mark-stale\|retain\|remove\|reconcile` | Opt-in local Git worktree write isolation with single-writer DB claims, path/symlink hardening, safe cleanup (branch retained), and partial-operation reconciliation. |
| **`run`** | `mao run create\|list\|show\|stop\|complete\|resume` | Manage orchestration runs (`--name`, `--objective`, `--request-id`; `show` reports DAG convergence; `stop --stop-workers`, `complete [--force]`, `resume`). |
| **`task`** | `mao task create\|add-dep\|list\|show\|ready\|dag\|reopen\|note` | Manage brief-backed tasks, DAG dependencies (cycles rejected), readiness queries, explicit `reopen` (resets circuit breaker), and passive progress `note`. |
| **`dispatch`** | `mao dispatch create\|list\|show\|note\|reject\|quick\|accept` | Create or inspect dispatches (default IDs look like `<YYYY-MM-DD>-<slug>-<attempt:02d>`; always read the returned `dispatch_id`; `--retry-of`, `--changes`, `--request-id`), record passive non-mailed progress `note`s, reject a dispatch (`mao dispatch reject <id> --reason TEXT`), or use the Tier 1 fast path: `dispatch quick --agent A (--prompt TEXT \| --brief FILE) [--protocol minimal\|combined\|standard] [--web-search disabled\|cached\|indexed\|live] [--wait] [--dry-run] [--request-id ID]` and `dispatch accept <dispatch_id> --notes TEXT [--reviewer ID] [--check ID] [--contract ID]`. |
| **`dispatch ssh` / `dispatch report`** | `mao dispatch ssh --task ID --host ALIAS --remote-root PATH --agent ADAPTER --request-id ID [--web-search disabled\|cached\|indexed\|live]`; `mao dispatch report ID` | Launch a report attempt on an SSH execution host, replay a lost start, or read the observed report on the coordinator. |
| **`dispatch finish`** | `mao dispatch finish <dispatch_id> --notes TEXT --seal SHA` | Coordinator-only acceptance. `--seal` is required and must match the current `candidate_seal` from `outcome show`. |
| **`task spec` / `task profile`** | `mao task spec set\|show`, `mao task profile list\|render` | Manage immutable TaskSpec versions and render portable templates. Dispatch creation requires a frozen spec and its registered workspace. |
| **`workspace` / `outcome`** | `mao workspace register\|show\|claim\|release\|reconcile`, `mao outcome declare\|ingest\|observe\|review\|show\|providers\|merge-check\|integrate` | Bind workspace identity and collect or inspect outcome evidence. |
| **`effect`** | `mao effect intent\|execute\|readback\|reconcile\|compensate\|event\|list` | Gate, execute, and independently reconcile effects declared in a frozen TaskSpec. |
| **`worker`** | `mao worker start\|list\|status\|read\|stop\|abandon\|release` | Start local headless workers in the workspace bound by their TaskSpec (`--protocol standard\|combined\|minimal`, Codex `--sandbox` and `--web-search disabled\|cached\|indexed\|live`). Reuse a prepared attempt with `--dispatch-id`. Inspect liveness, read logs by cursor, or stop an attempt. Use `dispatch ssh` for managed remote reports. |
| **`msg`** | `mao msg send\|list\|ack\|ask\|reply\|questions` | Send/list/ack typed messages (`worker_done`, `escalation`, `question`, `heartbeat`, `info`; `--body-file`, `--thread-id`, `--reply-to`, `--limit`, `--request-id`) and manage threaded Q&A (`ask --wait/--resume`, `reply`, `questions`; auto-closed on dispatch settlement). |
| **`check`** | `mao check` | Refresh active worker liveness/stalls and read unacked messages (heartbeats excluded unless `--include-heartbeats` or `--types`; supports `--ack`, `--auto-ack`, `--limit` + `has_more`, `--wait --timeout`). |
| **`gate`** | `mao gate create\|list\|show\|resolve` | Create blocking decision gates (`spending`, `sending`, `deleting`, `permissions`, `direction`, `other`; `--request-id`) that emit an `escalation`, and resolve them to unblock tasks back into DAG readiness. |
| **`receipt`** | `mao receipt record\|ingest\|show\|list` | Record (`--summary`/`--summary-file`, `--request-id`, `$MAO_DISPATCH_ID` fallback) or ingest completion receipts from the launch path, query current and historical receipts. |
| **`request`** | `mao request show\|list` | Inspect durable idempotency receipts recorded by `--request-id` across mutating commands. |
| **`db`** | `mao db recover-upgrade` | Inspect and recover legacy SQLite schema-upgrade conflicts (duplicate active worker rows). |

## See Also

- [Workflows](workflows.md) — Single-task and multi-task coordination, coding worktrees, and managed SSH.
- [Architecture](architecture.md) — Error/exit codes, SQLite schema v16, and adapter flags.
- [General Routing](general-routing.md) — Registry, failure ledger, quota pools, and selector details.
- [Authorized Automatic Workflows](autonomous-workflows.md) — `workflow run --contract <file> --policy <file> --output-dir <dir> --execute`, bounded coordination and recovery.
- [Workflow optimization](autonomous-workflows.md#preview-and-compare-workflows) — `workflow scout --contract <file> --file <path> --role <role>` and `workflow optimize --contract <file> --policy <file> --snapshot <registry-snapshot> [--proposal <file>]` for offline handoffs and assignment previews.
- [Workflow learning](workflow-learning.md) — With `routing.learning`, `workflow optimize` reads historical outcomes from `--state-dir` in addition to the supplied registry snapshot.
- [Workflow Benchmark](workflow-benchmark.md) — `workflow benchmark --suite <file> --output-dir <dir> --execute`, independently audited comparisons with equal configured limits.
- [Offline fallback replay](workflow-benchmark.md#replay-a-fallback-offline) — `workflow benchmark --suite <file> --output-dir <dir> --replay-fallback A B --json` reads an existing matrix. Pass arm IDs in primary, fallback order. This mode cannot be combined with `--execute`.
