# Multi-Agent Orchestrator (`mao`)

[![CI](https://github.com/luyangkk/multi-agent-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/luyangkk/multi-agent-orchestrator/actions/workflows/ci.yml) [![Python 3.9+](https://img.shields.io/badge/python-3.9%2B-blue.svg)](https://www.python.org/downloads/) [![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A zero-dependency Python 3 CLI and coordinator skill for headless agent orchestration. It supports Claude Code, Antigravity CLI (`agy`), local Codex, and caller-owned `generic` commands, with DAG tasks, decision gates, and independent acceptance.

## Start here: offline demo (L0)

No installation or model API is needed for the demo. After approving the source download, copy this request to Muse or another general-purpose agent:

> After I approve downloading the source, clone https://github.com/luyangkk/multi-agent-orchestrator into a newly created directory dedicated to this trial and, without installing anything or calling any model, run `bin/mao dispatch one --demo --state-dir .mao-one-demo --json` from that checkout, writing only inside that dedicated directory (including demo state, task, and result files), and return the `result_file` path, the receipt path/outcome, and the dispatch ID; do not modify any other repository or files and leave `dispatch finish` to an independent coordinator.

The demo runs a real local `generic` worker using Python 3 and a fixed script. It creates a real `result.md` and success receipt in an isolated task directory, does not edit project source files, and does not use an existing `./.mao` database unless that state directory is explicitly selected. Read `state_dir`, `task_dir`, `result_file`, `status`, and `next_command` in the JSON output.

Before using the real dispatch path, check the capability marker:

```bash
mao --version --json
# Or, without installing, from any directory:
/path/to/multi-agent-orchestrator/bin/mao --version --json
```

The demo requires `one-v1` in the `capabilities` array. Use a matching source checkout if the installed command lacks the capability. `--version --json` works before a state database exists.

## One real dispatch with one-v1

Use `mao` below; without installation, substitute `/path/to/multi-agent-orchestrator/bin/mao`. After the agent binary is installed and logged in and the task scope and write/tool permissions are approved, a real local dispatch is one command:

```bash
mao dispatch one --agent claude --text "<clear task, deliverable, and boundaries>" --wait --json
```

Use `--text-file <path>` for a longer brief. `one` runs locally. The `claude` and `agy` adapters use their built-in permission defaults. With `--agent generic`, `--cmd` supplies an executable and arguments that run with the caller's OS permissions. The supplied command controls its own permission mode and tool access. Preflight runs before run/task creation, so a missing agent binary returns an installation/login next step without leaving a half-created dispatch. Spending, sending, deleting, widening permissions, and choosing between materially different directions still require explicit user approval.

Without `--wait`, or after a timeout, follow `next_command` and inspect worker status/logs. `timed_out`, `unverified`, or a missing receipt never mean success. Use the same `--request-id <id>` when replaying a lost response: it returns the existing dispatch and does not launch a second worker, while the same ID with different parameters is rejected.

The coordinator must independently inspect the result—not the worker, and not a process carrying worker environment markers—and then sign with `finish`:

```bash
mao dispatch finish <dispatch_id> --notes "Read <result_file>; independently checked <specific evidence>" --json
```

`--notes` is required; the default verification status is `verified`, and `--status internal-only` is available for honest internal-only acceptance. `finish` rejects a wrong ID, failed or missing receipt, missing/empty result, unconfirmed worker exit, and worker self-signing (`MAO_DISPATCH_ID`/`MAO_LAUNCH_TOKEN`/`MAO_TASK_ID`). On success it verifies the receipt/task, releases the worker, and completes a single-task run when possible; repeating `finish` after success is idempotent.

## One task with outcome-v2

Check for `one-v2` in `mao --version --json` and select the `outcome-v2` protocol explicitly.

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

Use `subject_digest` from the first `outcome show` and `candidate_seal` from the second. A succeeded receipt records the worker's claim. Only `finish` accepts the v2 outcome and unlocks downstream tasks. It releases the accepted workspace claim and attempts to complete an eligible single-task run. If `run_completed` is false after acceptance, resolve the run blocker and replay `finish` with the same seal and notes, or use `mao run complete`. Use `mao run complete` for eligible multi-task runs. `--demo` continues to use one-v1.

`mao task profile list` shows the eight portable templates. Render a TaskSpec with `mao task profile render coding --workspace-id "$WORKSPACE_ID"`, register the matching `git_worktree` workspace, and save the rendered JSON with `mao task spec set "$TASK_ID" --file spec.json`. Keep the brief in the task directory and write the deliverable and outcome declaration inside the checkout. Start with `mao worker start --protocol outcome-v2 --workspace-id "$WORKSPACE_ID" --task "$TASK_ID" --agent codex`. For writable local launches with Codex, Claude, or agy, MAO creates `<state_dir>/protocols/<dispatch_id>/` for the token-bound receipt. The launch output reports `receipt_file`. Use this explicit workspace flow for coding and for tasks that need additional checks or effects. `mao outcome providers --json` shows the available providers.

For a read-access TaskSpec launched with Codex `--sandbox read-only`, the coordinator records the declared outcome using the worker's final report and verifies it independently. A confirmed normal zero exit, the token-bound declaration, and independent outcome evidence allow `finish` without a receipt. Write-access launches use the token-bound JSON receipt.

For a TaskSpec effect, a live worker with authorized state access can propose an `effect intent` using its launch token. A sandboxed worker can send the proposed effect ID and idempotency key to the coordinator to record. The coordinator resolves the approval gate and calls `effect execute` with the same idempotency key. `effect readback` gathers independent evidence and `effect reconcile` records the disposition when conclusive. Partial completion and unknown or in-flight effects block `finish`. The built-ins cover local mock, numeric-loopback HTTP, and a sandboxed fixture command. A Python caller can configure its own broker. See the [outcome-v2 lifecycle](docs/architecture.md#310-outcome-v2-settlement).

## Install or run from source

**Run from source now — no package install required:** on macOS or Ubuntu with Python 3.9+, run `./bin/mao` from the checkout, invoke its absolute path from anywhere, or use `python3 -m mao` from the checkout:

```bash
/path/to/multi-agent-orchestrator/bin/mao --version
```

For an optional `mao` command on `PATH`, create a virtual environment instead of installing into the system Python (this avoids PEP 668 “externally managed environment” errors):

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e .
mao --version
```

**PyPI package:** install the published `mao-orchestrator` release (0.1.1) with an isolated tool installer:

```bash
uv tool install mao-orchestrator
# Or:
pipx install mao-orchestrator
```

Either installer provides the `mao` console command. To pin this release, use `mao-orchestrator==0.1.1`.

**Coordinator skill:** with Node.js >=22.20, install the skill pinned to the same release:

```bash
npx skills add luyangkk/multi-agent-orchestrator@v0.1.1 --skill dispatch-local-agents
# Add -g for a global install; omit it for a project-local install.
```

`npx` installs only the skill, not the `mao` CLI. On first use, the agent checks `mao --version --json` for `one-v1`. If the CLI is missing, it must ask for explicit approval and then install the matching CLI version, for example `uv tool install mao-orchestrator==0.1.1`; it must never install silently. An existing CLI without `one-v1` should not be auto-upgraded; use a matching source entry point or a separately approved upgrade.

## Core Features

The L0 and `one` paths above cover a single local task. The following capabilities are optional, lower-level layers for DAG orchestration, evidence-based registry/selection, acceptance contracts, shared pools, SSH hosts, and recovery.

- **Zero third-party dependencies**: Pure Python 3.9–3.12 standard library (`sqlite3` in WAL mode with foreign keys enforced, `PRAGMA user_version` schema migrations, `synchronous=NORMAL`, `busy_timeout=5000`, and `0o600` DB/WAL/SHM file hardening).
- **Orchestration model**: Named **Runs** (`create`/`complete`/`stop`/`resume` + DAG convergence), DAG **Tasks** (cycle rejection, `task reopen`), immutable **Dispatches** (`<YYYY-MM-DD>-<slug>-<attempt:02d>`, `retry_of` chains, 3-strike `circuit_broken` protection, passive `progress_note`), detached headless **Workers** (`start`/`status`/`read`/`stop`/`abandon`/`release` with 3-state `liveness` and `next_action`), typed **Messages** & threaded **Questions** (`ask`/`reply`), **Decision Gates**, **Completion Receipts**, and **`--request-id` mutation idempotency**.
- **Safe headless adapters + `--prompt-prefix`**:
  - `claude`: `claude -p` with `--permission-mode dontAsk`, conservative `--allowedTools Read,Glob,Grep,Edit,Write`, interactive/shell tools (`Bash`, `AskUserQuestion`, `NotebookEdit`) disallowed by default; `--dangerously-skip-permissions` is never added unless passed deliberately (`bypassPermissions` rejected without it).
  - `agy`: `agy -p` with `--mode accept-edits` and `--sandbox`; optional `--model`, `--effort`, `--print-timeout`, `--add-dir`; `--dangerously-skip-permissions` only when passed deliberately.
  - `codex`: local `codex exec` with typed launch options and separate final-message output.
  - `generic`: caller-owned executable/script template with `{brief}`, `{dispatch_id}`, `{task_dir}`, `{result_file}`, `{receipt_file}`, `{prompt}` substitution and `MAO_*` env vars.
  - `--prompt-prefix <text>`: prepends a slash command (e.g., `/boost`, `/spawn`) as the literal first token on line 1 (or separated by a blank line for multi-line prefixes) across all adapters so slash-command dispatches stay on standard adapters.
- **Non-interactive SSH placement**: `--host <alias>` wraps remote calls with `ssh -o BatchMode=yes -o ConnectTimeout=15`, explicit `PATH` export, `MAO_*` env vars, `cd <workdir>`, and remote + local hard timeouts (without erroneously `stat()`-ing remote result paths on the local host).
- **Atomic supervision, crash recovery & passive progress**: Persists `supervisor_pid` and enforces terminal-state immutability; recovers crashed supervisors and orphaned children past `timeout_sec`; tracks log/result growth, `mao task/dispatch note` passive progress updates (without inbox spam), and explicit `heartbeat` messages; supports cursor-based `mao worker read --cursor <bytes> --max-bytes <N>`.
- **Receipts and settlement**. one-v1 marks an attempt without a receipt unverified and raises an escalation. For outcome-v2, coordinator `finish` checks the token-bound declaration, the receipt required by the launch policy, and the observations and reviews required by the frozen TaskSpec.
- **Independent acceptance contracts**: Hash-sealed, immutable contracts (`mao contract create|show|list|verify|recheck`) bind argv-only checks (no shell, timeout, scrubbed environment) and protected-path hashes to a task/dispatch. Verdicts are three-state (`verified`/`refuted`/`unverified`) with hash-sealed evidence, vacuous-baseline detection, and Tree Drift downgrade if the tree changes after verification. The verified agent cannot sign off its own work.
- **Evidence-based routing**: A three-entity registry (CapabilityProfile × QuotaPool × RuntimeNode; `mao registry create|update|show|list|delete|import|validate|export|snapshot`) declares capabilities, quota pools, and nodes as validated data — no vendor rankings in code — and `mao plan` is a pure, deterministic selector (hard-filter SKIP reasons, Beta evidence thresholds, unique lead-reviewer reservation, honest `frozen` when no plan qualifies). It never dispatches by itself; the coordinator decides.
- **Machine-first CLI**: Every command accepts `--json` (before or after the subcommand), `--state-dir <path>` (defaults to `$MAO_STATE_DIR` or `./.mao`, gitignored), `--request-id` on key mutations, `--body-file`/`--summary-file`/`--note-file`/`--question-file` multiline file inputs, and `$MAO_RUN_ID`/`$MAO_TASK_ID`/`$MAO_DISPATCH_ID` fallbacks for worker calls.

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

# 7. Record or ingest the completion receipt (auto-ingested from <task_dir>/<dispatch_id>.receipt.json on exit)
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

If a worker stalls or aborts early, inspect logs with `mao worker read`, stop it with `mao worker stop <worker_id>` (or fence an unreachable process without killing via `mao worker abandon <worker_id>`), fix the root cause in `TASK.md` or permissions, and re-dispatch with `--retry-of <prev_dispatch_id> --changes "..."` reusing the same `task_dir`. After 3 consecutive infrastructure/start/timeout/unverified failures in a retry chain, the dispatch trips `circuit_broken`; fix the underlying issue and run `mao task reopen <task_id> --notes "..."` before starting a fresh series.

## CLI Command Reference

Global options (valid before or after any subcommand): `--json`, `--state-dir <path>` (default `$MAO_STATE_DIR` or `./.mao`), `--version`.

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
| **`probe`** | `mao probe suite\|plan\|record\|status\|list\|reset-baseline\|events` | Versioned drift probe suite verification, quota-safe cheap-pool planning, deduplicated result recording, and drift stale-freeze lifecycle. |
| **`worktree`** | `mao worktree create\|list\|show\|claim\|release\|mark-stale\|retain\|remove\|reconcile` | Opt-in local Git worktree write isolation with single-writer DB claims, path/symlink hardening, safe cleanup (branch retained), and partial-operation reconciliation. |
| **`run`** | `mao run create\|list\|show\|stop\|complete\|resume` | Manage orchestration runs (`--name`, `--objective`, `--request-id`; `show` reports DAG convergence; `stop --stop-workers`, `complete [--force]`, `resume`). |
| **`task`** | `mao task create\|add-dep\|list\|show\|ready\|dag\|verify\|reopen\|note` | Manage brief-backed tasks, DAG dependencies (cycles rejected), readiness queries, coordinator verification (`verified` \| `internal-only` \| `unverified`), explicit `reopen` (resets circuit breaker), and passive progress `note`. |
| **`dispatch`** | `mao dispatch create\|list\|show\|note` | Create or inspect dispatches (`<YYYY-MM-DD>-<slug>-<attempt:02d>`, `--retry-of`, `--changes`, `--request-id`) and record passive non-mailed progress `note`s. |
| **`dispatch one`** | `mao dispatch one --demo`; `mao dispatch one --agent <adapter> --text-file PATH [--protocol outcome-v2] [--profile NAME] [--wait]` | Start one local task. one-v2 uses an owned adapter and a task-directory profile. |
| **`dispatch finish`** | `mao dispatch finish <dispatch_id> --notes TEXT [--seal SHA]` | Coordinator-only acceptance. For v2, pass the current seal after observation and review. |
| **`task spec` / `task profile`** | `mao task spec set\|show`, `mao task profile list\|render` | Manage immutable TaskSpec versions and render portable templates. |
| **`workspace` / `outcome`** | `mao workspace register\|show\|claim\|release\|reconcile`, `mao outcome declare\|ingest\|observe\|review\|show\|providers\|merge-check\|integrate` | Bind workspace identity and collect or inspect outcome-v2 evidence. |
| **`effect`** | `mao effect intent\|execute\|readback\|reconcile\|compensate\|event\|list` | Gate, execute, and independently reconcile effects declared in a frozen TaskSpec. |
| **`worker`** | `mao worker start\|list\|status\|read\|stop\|abandon\|release` | Start headless `claude`/`agy`/`generic` workers locally or over SSH (`--agent`, `--host`, `--workdir`, `--worktree <id>` (local-only; mutually exclusive with a non-empty `--workdir`), `--prompt-prefix`, `--model`, `--effort`, `--timeout`, `--stall-timeout`, `--request-id`, `--dry-run`, `--wait`), inspect `liveness`/`next_action`, tail/cursor-read logs (`--cursor`, `--max-bytes`), `stop`, `abandon` (fence without killing), and `release`. |
| **`msg`** | `mao msg send\|list\|ack\|ask\|reply\|questions` | Send/list/ack typed messages (`worker_done`, `escalation`, `question`, `heartbeat`, `info`; `--body-file`, `--thread-id`, `--reply-to`, `--limit`, `--request-id`) and manage threaded Q&A (`ask --wait/--resume`, `reply`, `questions`; auto-closed on dispatch settlement). |
| **`check`** | `mao check` | Refresh active worker liveness/stalls and read unacked messages (heartbeats excluded unless `--include-heartbeats` or `--types`; supports `--ack`, `--auto-ack`, `--limit` + `has_more`, `--wait --timeout`). |
| **`gate`** | `mao gate create\|list\|show\|resolve` | Create blocking decision gates (`spending`, `sending`, `deleting`, `permissions`, `direction`, `other`; `--request-id`) that emit an `escalation`, and resolve them to unblock tasks back into DAG readiness. |
| **`receipt`** | `mao receipt record\|ingest\|show\|list\|verify` | Record (`--summary`/`--summary-file`, `--request-id`, `$MAO_DISPATCH_ID` fallback) or ingest completion receipts from the launch path, list/show receipts, and verify receipt sign-off. |
| **`request`** | `mao request show\|list` | Inspect durable idempotency receipts recorded by `--request-id` across mutating commands. |
| **`db`** | `mao db recover-upgrade` | Inspect and recover legacy SQLite schema-upgrade conflicts (duplicate active worker rows). |

## Architecture & Skills

- [General routing](docs/general-routing.md) — capability/quota/node model, preflight, failure ledger, quota pools, acceptance contracts, registry and selector design; see the [scarce-senior profile](profiles/scarce-senior.json) (an example site profile) and [example site settings](profiles/site-config.example.json).
- [Architecture](docs/architecture.md) — Protocol lifecycles, SQLite schema v15 and migration, the provider registry, and adapter safety boundaries.
- [Orca Gap Analysis (`docs/orca-gap-analysis.md`)](docs/orca-gap-analysis.md) — Source-level comparison against `stablyai/orca`, Tier-1 correctness fixes, Tier-2 orchestration semantics, and deliberate exclusions.
- [`docs/agents-snippet.md`](docs/agents-snippet.md) — Copyable `AGENTS.md` rules for the L0 `one`/`finish` path, including capability checks, approval boundaries, and the prohibition on worker self-signing.
- [`skills/dispatch-local-agents`](skills/dispatch-local-agents/SKILL.md) — Coordinator operating discipline for an agent driving `mao`: per-task directories, written briefs with section budgets, least-privilege headless runs, `--prompt-prefix`, dispatch IDs and retry chains, circuit breakers, completion receipts, decision gates, Q&A threads, stall recovery, and verification before reporting.

## Running Tests

```bash
python3 -m unittest discover -s tests -v
```

## Syncing the Skill

This repository is the source of truth for the skill. Consumers pull updates from here instead of editing local copies:

```bash
git pull
# then sync the skill into the agent's skill directory, e.g.
cp -r skills/dispatch-local-agents <skills-dir>/
```

## Contributing

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) and our
[Code of Conduct](CODE_OF_CONDUCT.md). For security issues, please follow
[SECURITY.md](SECURITY.md) instead of opening a public issue.

## License

[MIT](LICENSE) © 2026 Lu Yang.
