# Multi-Agent Orchestrator (`mao`)

[![CI](https://github.com/luyangkk/multi-agent-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/luyangkk/multi-agent-orchestrator/actions/workflows/ci.yml) [![PyPI](https://img.shields.io/pypi/v/mao-orchestrator.svg)](https://pypi.org/project/mao-orchestrator/) [![Python 3.9+](https://img.shields.io/badge/python-3.9%2B-blue.svg)](https://www.python.org/downloads/) [![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A zero-dependency Python 3.9+ CLI and coordinator skill for running headless coding and research agents (`claude`, `agy`, `codex`, `generic`) as tracked tasks with least-privilege permissions, durable receipts, and independent acceptance.

[Why mao](#why-mao) · [Installation](#installation) · [Quickstart](#quickstart-2-step-tier-1-fast-path) · [Core Concepts](#core-concepts) · [Key Capabilities](#key-capabilities) · [Commands](#essential-commands) · [Documentation](#documentation)

## Why mao

Invoking local coding agents ad hoc leaves loose permissions, weak audit trails, and no separation between an agent claiming success and actual verification. `mao` coordinates headless workers through a single local SQLite database—with no background daemon—while keeping acceptance strictly in the coordinator's hands.

```text
Coordinator (Human or Agent)
  │  mao dispatch / gate / check / finish (--json)
  ▼
mao CLI ◄──► .mao/state.db (SQLite) ──► Headless Workers (claude | agy | codex | generic)
                                          │  writes result + token-bound claim
                                          ▼
Trust Invariant:  Claim (Receipt) ≠ Observation ≠ Review ≠ Settlement (Coordinator finish)
```

A worker's completion receipt is only a claim—never acceptance. Workers cannot self-sign, a missing receipt leaves a dispatch `unverified` (except the explicit Codex `read-only` path), and high-risk actions (`spending`, `sending`, `deleting`, widening `permissions`, or choosing between materially different `direction`s) require explicit user approval.

## Installation

**PyPI (recommended, v0.8.1)**

```bash
uv tool install mao-orchestrator
# Or:
pipx install mao-orchestrator
mao --version --json
```

To pin this release, use `mao-orchestrator==0.8.1`. Check `mao --version --json` before using new commands (look for `workflow-fallback-v1` for offline fallback replay, `workflow-evaluation-v1` for offline evaluation, and `workflow-pricing-v1` for cost estimates). The [0.8.1 release notes](docs/release-0.8.1.md) cover headless agy reports and metering for Claude Code and agy.

**Run from source (zero install, Python 3.9+ on macOS/Ubuntu):**

```bash
/path/to/multi-agent-orchestrator/bin/mao --version --json
# Or from the checkout root:
./bin/mao --version --json
python3 -m mao --version --json
```

For an optional `mao` command on `PATH` from source, create a virtualenv (`python3 -m venv .venv && . .venv/bin/activate`) and run `python -m pip install -e .`.

**Coordinator skill (optional, Node.js >=22.20):**

```bash
# For a tagged release, match the tag to the installed CLI.
npx skills add luyangkk/multi-agent-orchestrator@v0.8.1 --skill mao
# Add -g for a global install; omit it for a project-local install.
```

`npx` installs the skill. Agents must ask for explicit approval before installing or upgrading the CLI. If an existing entry point lacks `outcome`, use a matching source checkout or a separately approved upgrade. To use the skill for the quickstart below, copy `skills/mao` from the same source checkout into your agent's skills directory.

### Upgrading dispatch state

All dispatches use frozen TaskSpec and outcome settlement. Existing schema v12–v15 outcome state directories upgrade in place to v16 (dropping the legacy `protocol` column). Legacy pre-v12 or `one-v1` state directories are refused on open and require a new `--state-dir`.

## Quickstart (2-Step Tier 1 Fast Path)

To try routing from a checkout without credentials or paid calls, run
`python3 scripts/shadow_pilot.py demo`. Expect a blocked assignment. The
disposable unit has no measured file access or quality evidence. See
[diagnosing cold starts](docs/workflow-learning.md#diagnose-a-cold-start).

For a low-risk, single-deliverable report task with no external effects or widened permissions, run the whole dispatch and settlement lifecycle in two commands:

```bash
mao dispatch quick --agent claude \
  --prompt "In result.md, sort 9, 2, 5 ascending and compute their sum. Use no external sources." \
  --request-id local-report-01 --wait --json
```

Inspect `result_file` from the JSON response (default `--protocol minimal` lets the worker write only `result.md` without separate receipt/outcome JSON files), then independently verify and accept in one step:

```bash
mao dispatch accept "$DISPATCH_ID" --reviewer "$REVIEWER_ID" \
  --notes "Read result.md and verified the sorted list and sum" --json
```

`accept` runs `ingest`, `observe`, `review`, and sealed `finish` (auto-completing a single-task run), while keeping worker self-signing blocked and drift checks enforced. Pass `--protocol combined` when a worker should write a single token-bound receipt+outcome JSON, or `--protocol standard` for the two-file protocol.

### Explicit Tier 2 Quickstart (6-Step Control)

For Git worktrees, controlled effects, custom checks, multi-task DAGs, or SSH reports, use the explicit atomic flow (see also [Workflows](docs/workflows.md)):

### 1. Create a run, task, TaskSpec, and workspace

After approving scope and permissions and preparing the agent CLI (`claude`, `agy`, or `codex`), create a task directory with a `TASK.md` brief and bind the portable `report` TaskSpec:

```bash
export MAO_STATE_DIR=.mao
TASK_DIR="$PWD/tasks/sort-sum"
mkdir -p "$TASK_DIR"
cat <<'EOF' > "$TASK_DIR/TASK.md"
In result.md, sort 9, 2, 5 ascending and compute their sum. Use no external sources.
EOF

mao run create --name "local-report" --json
mao task create --run "$RUN_ID" --slug sort-sum --brief "$TASK_DIR/TASK.md" \
  --result-file "$TASK_DIR/result.md" --json
mao task profile render report --workspace-id sort-sum > "$TASK_DIR/spec.json"
mao task spec set "$TASK_ID" --file "$TASK_DIR/spec.json" --json
mao workspace register sort-sum --kind task_dir --root "$TASK_DIR" --json
```

### 2. Launch the worker

```bash
mao worker start --task "$TASK_ID" --agent claude --workspace-id sort-sum \
  --request-id local-report-01 --wait --json
```

Writable outcome tasks require a managed adapter (`claude`, `agy`, or `codex`). Reuse the same `--request-id` after an uncertain launch. The worker writes `result.md`, a token-bound receipt, and a separate outcome declaration, leaving the dispatch `unverified`.

### 3. Independently verify and accept

Use the same state directory and returned `dispatch_id` for every step:

```bash
mao outcome ingest "$DISPATCH_ID" --json
mao outcome observe "$DISPATCH_ID" --json
mao outcome show "$DISPATCH_ID" --json
```

Inspect `result.md` and the observation before recording an independent verdict using the `subject_digest` from `outcome show`, then read the updated `candidate_seal`:

```bash
mao outcome review "$DISPATCH_ID" --check review \
  --subject-digest "$SUBJECT_DIGEST" --reviewer "$REVIEWER_ID" --verdict pass \
  --notes "Read result.md and verified the sorted list and sum" --json
mao outcome show "$DISPATCH_ID" --json
mao dispatch finish "$DISPATCH_ID" --seal "$CANDIDATE_SEAL" \
  --notes "Accepted after independent review" --json
```

The worker cannot sign off on its own dispatch. A receipt, exit 0, or `--wait` alone never accepts a result.

See [Workflows](docs/workflows.md) for Git worktrees, effects, multi-task DAGs, and managed SSH reports.

## Core Concepts

### Primitives

| Primitive | Role |
| :--- | :--- |
| **Run** | Named orchestration session tracking status and DAG convergence. |
| **Task & DAG** | Written brief (`TASK.md`), isolated task directory, deliverable path, and cycle-checked dependencies. |
| **Dispatch** | Immutable execution attempt with `retry_of` chains and circuit breaker; always read the returned `dispatch_id`. |
| **Worker** | Headless process supervised by MAO on its execution host. Local launches support `claude`, `agy`, `codex`, and `generic`. Managed SSH report launches support `claude`, `agy`, and `codex`. |
| **Decision Gate** | Explicit approval checkpoint for `spending`, `sending`, `deleting`, `permissions`, or `direction` choices. |
| **Receipt** | Worker-side completion claim (`outcome`, `summary`, `files_changed`); missing receipt = `unverified`. |
| **Settlement (`finish`)** | Coordinator-only acceptance that verifies evidence, releases workers, and unlocks downstream tasks. |

The portable `report` TaskSpec handles local written deliverables. For a Git worktree, structured output, or controlled effects, use the relevant [TaskSpec profile and workspace](docs/workflows.md).

## Key Capabilities

- **First-class adapters & least-privilege defaults.** Claude runs with interactive and shell tools disallowed by default. agy and Codex run with a sandbox. The `generic` adapter runs caller-supplied commands with the caller's OS permissions and requires a read-access TaskSpec. Use `--prompt-prefix` for supported slash commands.
- **Independent verification & acceptance contracts**: Strict boundary between claim, observation, review, and settlement; no worker self-signing; hash-sealed immutable contracts with three-state verdicts and post-check drift detection.
- **DAG orchestration, decision gates & recovery**: Cycle-rejected task DAGs, explicit approval gates for high-impact actions, retry chains with 3-strike circuit breaking, detached crash/stall recovery, passive progress notes, and `--request-id` idempotency.
- **Adaptive workflow suggestions (`workflow-v1`, source checkout)**: Contract-preserving model intake, five bounded collaboration patterns, validated model-proposed DAGs, role-local context manifests, and budgeted local replanning. Generates task bundles without launching models, changing state, or bypassing independent acceptance. See [Adaptive Workflows](docs/adaptive-workflows.md).
- **Multi-file & Git worktree delivery**: Per-task isolated directories plus opt-in local Git worktree single-writer claims, safe cleanup, and outcome merge-check previews.
- **Controlled effects with independent readback**: External side effects follow `intent → gate → execute → readback → reconcile`; partial, unknown, or in-flight effects block settlement.
- **Evidence-based routing & zero-dependency SSH runtime**: Pure Python 3.9+ standard library and SQLite with no daemon; non-interactive SSH placement; declarative capability/quota/node registry and deterministic `plan` selector (no hardcoded vendor rankings); global `--json`.

## Essential Commands

Global options `--json` and `--state-dir <path>` (default `$MAO_STATE_DIR` or `./.mao`) work before or after any subcommand.

| Command | Purpose |
| :--- | :--- |
| `mao --version --json` | Report version and capabilities (`outcome`, `quick-dispatch-v1`, `workflow-v1`, `workflow-live-v1`, `workflow-auto-v1`, `workflow-solo-v1`, `workflow-optimize-v1`, `capability-eval-v1`, `workflow-learning-v1`, `workflow-shadow-v1`, `learning-dataset-v1`, `workflow-evaluation-v1`, `workflow-pricing-v1`, `workflow-fallback-v1`) without opening state DB |
| `mao dispatch quick` / `mao dispatch accept` | Tier 1 fast path: 2-step launch and sealed acceptance for low-risk single `report` tasks (`--protocol minimal\|combined\|standard`, optional `--contract` bridge) |
| `mao workflow example\|intake\|request\|plan\|context\|revise\|tick\|bundle` | Compile advisory adaptive workflows (including opt-in `solo` via `--allow-solo`) and context packages without launching workers |
| `mao workflow register\|observe\|advance\|reconcile\|watch` | Opt-in atomic registration/replanning, database-derived status, and bounded monitoring; no automatic launch |
| `mao workflow run --execute` | Explicit contract-bound automatic planning, routed workers, independent checks and bounded repairs; see [authorized automatic workflows](docs/autonomous-workflows.md) |
| `mao workflow scout` / `mao workflow optimize` | Prepare a role-scoped file inventory and [preview evidence-ranked assignments](docs/autonomous-workflows.md#preview-and-compare-workflows) against a frozen registry snapshot (`workflow-optimize-v1`) |
| `routing.learning` in `workflow optimize` and `workflow run` | [Learn from previous workflows](docs/workflow-learning.md) in shadow or apply mode. Optional local ML predictions are advisory only. |
| `mao shadow workflow` | [Compare workflow recommendations](docs/workflow-learning.md#evaluate-shadow-routes) with real dispatches, independent outcomes, worker P90s and reported usage |
| `mao learning status [--preview DIR]`, `mao learning evaluate`, `mao learning export --output FILE [--anonymize]` | [Inspect learning data and export eligible labels](docs/workflow-learning.md#inspect-and-export-training-data) as local JSONL. Identifiers are included by default. |
| `mao workflow benchmark --execute` | Run an explicitly approved comparison matrix with equal configured limits and an independent auditor; see [workflow benchmark](docs/workflow-benchmark.md) |
| `mao workflow benchmark --replay-fallback A B` | [Replay two measured solo arms offline](docs/workflow-benchmark.md#replay-a-fallback-offline) to count how often B solved tasks that A failed and estimate the cost. Requires `workflow-fallback-v1` in the checkout or installed CLI. |
| `mao capability suite` / `run` / `matrix` / `export` | [Compare local models and effort tiers](docs/capability-evaluation.md) on the same synthetic tasks with independent JSON grading, even before registration |
| `mao preflight --json` | Check local CLI paths, versions, login hints, and headless modes |
| `mao run create` / `mao task create` / `mao task ready` | Create a run and task DAG and list dependency-ready tasks |
| `mao task profile list\|render` / `mao task spec set\|show` | Render portable TaskSpec templates and freeze task contracts |
| `mao workspace register\|show\|claim\|release\|reconcile` | Register and manage isolated workspace identity and generation claims |
| `mao worker start\|status\|read\|stop\|abandon\|release` | Launch local workers, inspect status and logs, stop or fence attempts, and release workers |
| `mao outcome declare\|ingest\|observe\|review\|show` | Collect independent observations and record required reviews |
| `mao dispatch finish <dispatch_id> --seal <sha> --notes "..." --json` | Coordinator-only sealed acceptance |
| `mao dispatch ssh` / `mao dispatch report` | Launch or replay a managed SSH report attempt and retrieve its observed report |
| `mao gate create` / `mao gate resolve` | Pause a task on a decision gate and unblock it after explicit approval |
| `mao check --run <run_id> --wait --json` | Refresh worker liveness/stalls and read unacked inbox events |

See [`docs/cli-reference.md`](docs/cli-reference.md) for all 26 top-level commands.

## Documentation

- **Workflows & CLI**
  - [Workflows (`docs/workflows.md`)](docs/workflows.md) — outcome 6-step settlement, `coding` worktrees, Codex `read-only` exception, effects, and multi-task DAG coordination and managed SSH recovery.
  - [CLI Command Reference (`docs/cli-reference.md`)](docs/cli-reference.md) — Complete reference for all 26 top-level commands, global options, idempotency, and environment fallbacks.
  - [Adaptive Workflows (`docs/adaptive-workflows.md`)](docs/adaptive-workflows.md) — Model-proposed plans, bounded replanning, context packages, and existing-DAG integration.
  - [Live Workflows (`docs/live-workflows.md`)](docs/live-workflows.md) — Database-derived snapshots, transactional revisions, and bounded foreground monitoring.
  - [Workflow Validation (`docs/workflow-validation.md`)](docs/workflow-validation.md) — Reproducible checks, fixed defects, and verification limitations.
  - [Cookbook Review (`docs/cookbook-review.md`)](docs/cookbook-review.md) — Applied orchestration/evaluation patterns and remaining improvement opportunities.
- **Architecture & Routing**
  - [Workflow learning](docs/workflow-learning.md) covers shadow comparisons, label export and offline validation.
  - [Capability evaluation](docs/capability-evaluation.md) and [workflow benchmarks](docs/workflow-benchmark.md) cover synthetic exercises, independent auditing and cost comparisons.
  - [Architecture (`docs/architecture.md`)](docs/architecture.md) — outcome lifecycle (including [outcome settlement](docs/architecture.md#310-outcome-settlement)), SQLite schema v16, provider registry, and adapter safety boundaries.
  - [General Routing (`docs/general-routing.md`)](docs/general-routing.md) — Capability/quota/node model, failure ledger, quota pools, acceptance contracts, and selector design; see example [scarce-senior profile](profiles/scarce-senior.json) and [site config](profiles/site-config.example.json).
- **Agent Integration**
  - [`docs/agents-snippet.md`](docs/agents-snippet.md) — Copyable `AGENTS.md` rules for capability checks, approval boundaries, and no self-signing.
  - [`skills/mao`](skills/mao/SKILL.md) — Coordinator operating discipline for an agent driving `mao`.

## Development & License

Run the zero-dependency test suite:

```bash
python3 -m unittest discover -s tests -v
```

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) and our [Code of Conduct](CODE_OF_CONDUCT.md). For security issues, please follow [SECURITY.md](SECURITY.md) instead of opening a public issue.

Licensed under [MIT](LICENSE) © 2026 Lu Yang.
