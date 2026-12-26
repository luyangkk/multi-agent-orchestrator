# CLI Command Reference

Complete command reference for `mao` (Multi-Agent Orchestrator). For a quick start, see [README.md](../README.md); for end-to-end `outcome-v2` and multi-step `one-v1` examples, see [Workflows](workflows.md).

## Global Options & Conventions

- **Global options** (`--json`, `--state-dir`, and `--debug` are valid before or after any subcommand):
  - `--json` — Emit machine-readable JSON output.
  - `--state-dir <path>` — Override state directory (default `$MAO_STATE_DIR` or `./.mao`, gitignored).
  - `--debug` — Re-raise unexpected errors with a full traceback.
- **Version**: `mao --version --json` (top-level only) reports the CLI version and `capabilities` such as `one-v1`, `one-v2`, and `workflow-v1` without opening the state database. Note `mao task spec set|show --version` is a different, integer-valued option.
- **Idempotency**: Key mutating commands accept `--request-id <id>`. Replaying the same ID with identical parameters returns the existing dispatch/result without launching a duplicate worker; reusing the same ID with different parameters is rejected.
- **Multiline file inputs**: Commands accept `--body-file`, `--summary-file`, `--note-file`, `--question-file` (and `--text-file` on `dispatch one`) instead of inline text flags.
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
| **`evidence`** | `mao evidence record\|verdict\|list\|stats\|export` | Posterior 60-day evidence attribution, Beta lower-bound aggregation, and Batch 3 selector-ready export (operational failures isolated from quality). |
| **`shadow`** | `mao shadow record\|outcome\|show\|list\|report` | Observational shadow comparison of planned vs actual routing choices, hit rates, and outcomes. |
| **`workflow`** | `mao workflow example\|templates\|intake\|request\|plan\|validate\|snapshot\|context\|feedback\|revise\|tick\|bundle`; `register\|observe\|advance\|reconcile\|watch` | Offline planning, contexts, and structured feedback; opt-in transactional registration/reconciliation and read-only live-state advice. No model calls, worker launch, approvals, or settlement. See [Adaptive Workflows](adaptive-workflows.md) and [Live Workflows](live-workflows.md). |
| **`probe`** | `mao probe suite\|plan\|record\|status\|list\|reset-baseline\|events` | Versioned drift probe suite verification, quota-safe cheap-pool planning, deduplicated result recording, and drift stale-freeze lifecycle. |
| **`worktree`** | `mao worktree create\|list\|show\|claim\|release\|mark-stale\|retain\|remove\|reconcile` | Opt-in local Git worktree write isolation with single-writer DB claims, path/symlink hardening, safe cleanup (branch retained), and partial-operation reconciliation. |
| **`run`** | `mao run create\|list\|show\|stop\|complete\|resume` | Manage orchestration runs (`--name`, `--objective`, `--request-id`; `show` reports DAG convergence; `stop --stop-workers`, `complete [--force]`, `resume`). |
| **`task`** | `mao task create\|add-dep\|list\|show\|ready\|dag\|verify\|reopen\|note` | Manage brief-backed tasks, DAG dependencies (cycles rejected), readiness queries, coordinator verification (`verified` \| `internal-only` \| `unverified`), explicit `reopen` (resets circuit breaker), and passive progress `note`. |
| **`dispatch`** | `mao dispatch create\|list\|show\|note\|reject` | Create or inspect dispatches (default IDs look like `<YYYY-MM-DD>-<slug>-<attempt:02d>`; the `one` path and explicit `--dispatch-id` differ — always read the returned `dispatch_id`; `--retry-of`, `--changes`, `--request-id`), record passive non-mailed progress `note`s, or reject an `outcome-v2` dispatch (`mao dispatch reject <id> --reason TEXT`). |
| **`dispatch one`** | `mao dispatch one --demo`; `mao dispatch one --agent <adapter> --text-file PATH [--protocol outcome-v2] [--profile NAME] [--wait]` | Start one local task with sealed `outcome-v2` acceptance. Uses an owned adapter and a task-directory profile. |
| **`dispatch finish`** | `mao dispatch finish <dispatch_id> --notes TEXT [--seal SHA]` | Coordinator-only acceptance. For v2, pass the current seal after observation and review. |
| **`task spec` / `task profile`** | `mao task spec set\|show`, `mao task profile list\|render` | Manage immutable TaskSpec versions and render portable templates. |
| **`workspace` / `outcome`** | `mao workspace register\|show\|claim\|release\|reconcile`, `mao outcome declare\|ingest\|observe\|review\|show\|providers\|merge-check\|integrate` | Bind workspace identity and collect or inspect outcome-v2 evidence. |
| **`effect`** | `mao effect intent\|execute\|readback\|reconcile\|compensate\|event\|list` | Gate, execute, and independently reconcile effects declared in a frozen TaskSpec. |
| **`worker`** | `mao worker start\|list\|status\|read\|stop\|abandon\|release` | Start headless `claude`/`agy`/`codex`/`generic` workers locally, or over SSH for adapters that support remote hosts (built-in `codex` is local-only) (`--agent`, `--host`, `--workdir`, `--worktree <id>` (local-only; mutually exclusive with a non-empty `--workdir`), `--prompt-prefix`, `--model`, `--effort`, `--timeout`, `--stall-timeout`, `--request-id`, `--dry-run`, `--wait`), inspect `liveness`/`next_action`, tail/cursor-read logs (`--cursor`, `--max-bytes`), `stop`, `abandon` (fence without killing), and `release`. |
| **`msg`** | `mao msg send\|list\|ack\|ask\|reply\|questions` | Send/list/ack typed messages (`worker_done`, `escalation`, `question`, `heartbeat`, `info`; `--body-file`, `--thread-id`, `--reply-to`, `--limit`, `--request-id`) and manage threaded Q&A (`ask --wait/--resume`, `reply`, `questions`; auto-closed on dispatch settlement). |
| **`check`** | `mao check` | Refresh active worker liveness/stalls and read unacked messages (heartbeats excluded unless `--include-heartbeats` or `--types`; supports `--ack`, `--auto-ack`, `--limit` + `has_more`, `--wait --timeout`). |
| **`gate`** | `mao gate create\|list\|show\|resolve` | Create blocking decision gates (`spending`, `sending`, `deleting`, `permissions`, `direction`, `other`; `--request-id`) that emit an `escalation`, and resolve them to unblock tasks back into DAG readiness. |
| **`receipt`** | `mao receipt record\|ingest\|show\|list\|verify` | Record (`--summary`/`--summary-file`, `--request-id`, `$MAO_DISPATCH_ID` fallback) or ingest completion receipts from the launch path, list/show receipts, and verify receipt sign-off. |
| **`request`** | `mao request show\|list` | Inspect durable idempotency receipts recorded by `--request-id` across mutating commands. |
| **`db`** | `mao db recover-upgrade` | Inspect and recover legacy SQLite schema-upgrade conflicts (duplicate active worker rows). |

## See Also

- [Workflows](workflows.md) — End-to-end `outcome-v2` and advanced `one-v1` coordinator examples.
- [Architecture](architecture.md) — Error/exit codes, SQLite schema v15, and adapter flags.
- [General Routing](general-routing.md) — Registry, failure ledger, quota pools, and selector details.
- [Authorized Automatic Workflows](autonomous-workflows.md) — `workflow run --contract <file> --policy <file> --output-dir <dir> --execute`, bounded coordination and recovery.
- [Workflow Benchmark](workflow-benchmark.md) — `workflow benchmark --suite <file> --output-dir <dir> --execute`, independently audited comparisons with equal configured limits.
