# Multi-Agent Orchestrator (`mao`)

[![CI](https://github.com/luyangkk/multi-agent-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/luyangkk/multi-agent-orchestrator/actions/workflows/ci.yml) [![PyPI](https://img.shields.io/pypi/v/mao-orchestrator.svg)](https://pypi.org/project/mao-orchestrator/) [![Python 3.9+](https://img.shields.io/badge/python-3.9%2B-blue.svg)](https://www.python.org/downloads/) [![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A zero-dependency Python 3.9+ CLI and coordinator skill for running headless coding and research agents (`claude`, `agy`, `codex`, `generic`) as tracked tasks with least-privilege permissions, durable receipts, and independent acceptance.

[Why mao](#why-mao) · [Installation](#installation) · [Quickstart](#quickstart-5-minutes) · [Core Concepts](#core-concepts) · [Key Capabilities](#key-capabilities) · [Commands](#essential-commands) · [Documentation](#documentation)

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

A worker's completion receipt is only a claim—never acceptance. Workers cannot self-sign, a missing receipt leaves a dispatch `unverified` (except the explicit `outcome-v2` Codex `read-only` path), and high-risk actions (`spending`, `sending`, `deleting`, widening `permissions`, or choosing between materially different `direction`s) require explicit user approval.

## Installation

**PyPI (recommended, v0.2.2):**

```bash
uv tool install mao-orchestrator
# Or:
pipx install mao-orchestrator
mao --version --json
```

To pin this release, use `mao-orchestrator==0.2.2`. Verify that `capabilities` includes `one-v1` (and `one-v2` for `outcome-v2`); `--version --json` works before any state database exists.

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
npx skills add luyangkk/multi-agent-orchestrator@v0.2.2 --skill mao
# Add -g for a global install; omit it for a project-local install.
```

`npx` installs **only** the skill, not the `mao` CLI. Agents must never silently install or auto-upgrade `mao`: if the CLI is missing, ask for explicit approval first (for example `uv tool install mao-orchestrator==0.2.2`); if an existing entry point lacks `one-v1`, stop and use a matching source checkout or a separately approved upgrade. Without Node.js, sync from source via `git pull` and copy `skills/mao` into your agent's skills directory.

## Quickstart (5 Minutes)

### 1. Run the offline demo (no API key or model call)

Run a real local Python `generic` worker in an isolated directory (substitute `./bin/mao` when running from source):

```bash
mao dispatch one --demo --state-dir .mao-one-demo --json
```

The demo writes a real `result.md` and succeeded receipt into an isolated task directory without editing project source files or touching `./.mao`. Read `state_dir`, `task_dir`, `result_file`, `dispatch_id`, `status`, and `next_command` from the JSON output. For copyable agent trial rules, see [`docs/agents-snippet.md`](docs/agents-snippet.md).

### 2. Launch your first real dispatch (`one-v1`)

After your chosen agent CLI is installed and logged in—and you have explicitly approved model usage, task scope, writable paths, and tool permissions—dispatch a self-contained task:

```bash
mao dispatch one --agent claude --wait --json \
  --text "In result.md, sort 9, 2, 5 ascending and compute their sum. Write only the required task outputs and use no external sources."
```

- **Adapters & permissions**: Use `--text-file <path>` for longer briefs, or switch `--agent` to `agy`, `codex`, or `generic`. `claude`, `agy`, and `codex` use their built-in permission/sandbox defaults; `--agent generic` with `--cmd` runs with the caller's OS permissions and controls its own permission mode and tool access.
- **Preflight & idempotency**: Preflight runs before state creation so a missing binary never leaves a half-created dispatch. Reuse `--request-id <id>` to replay an uncertain launch without spawning a second worker (reusing an ID with different parameters is rejected).
- **Timeouts & inspection**: Without `--wait` or after a timeout, follow `next_command` and inspect `mao worker status` / `mao worker read`; `timed_out`, `unverified`, or a missing receipt never mean success.

### 3. Independently verify and accept (`finish`)

In an independent coordinator session—never from a process carrying worker markers (`MAO_DISPATCH_ID`, `MAO_LAUNCH_TOKEN`, or `MAO_TASK_ID`)—inspect the receipt and `result_file`, independently check the answer, and sign off:

```bash
mao receipt show <dispatch_id> --json
mao dispatch finish <dispatch_id> \
  --notes "Read <result_file>; independently verified ascending order 2, 5, 9 and sum 16" --json
```

`--notes` is required (default status `verified`; `--status internal-only` is available when honest). `finish` rejects worker self-signing, failed or missing receipts, missing/empty results, and unconfirmed worker exit, and is idempotent once accepted.

**Need structured checks, Git worktrees, or controlled effects (`outcome-v2`)?** Check `one-v2` in `mao --version --json` and start with:

```bash
mao dispatch one --protocol outcome-v2 --agent codex --profile report --text-file task.txt --request-id report-01 --wait --json
```

See [Workflows (`docs/workflows.md`)](docs/workflows.md#outcome-v2-workflows) for the 6-step `ingest → observe → review → finish --seal` flow, `coding` worktrees, Codex `read-only` exception, and effect readback.

## Core Concepts

### Primitives

| Primitive | Role |
| :--- | :--- |
| **Run** | Named orchestration session tracking status and DAG convergence. |
| **Task & DAG** | Written brief (`TASK.md`), isolated task directory, deliverable path, and cycle-checked dependencies. |
| **Dispatch** | Immutable execution attempt with `retry_of` chains and circuit breaker; always read the returned `dispatch_id` (the `one` path and explicit `--dispatch-id` use different ID shapes). |
| **Worker** | Supervised headless process (`claude`, `agy`, `codex`, `generic`) running locally, or over SSH for the adapters that support remote hosts (built-in `codex` is local-only). |
| **Decision Gate** | Explicit approval checkpoint for `spending`, `sending`, `deleting`, `permissions`, or `direction` choices. |
| **Receipt** | Worker-side completion claim (`outcome`, `summary`, `files_changed`); missing receipt = `unverified`. |
| **Settlement (`finish`)** | Coordinator-only acceptance that verifies evidence, releases workers, and unlocks downstream tasks. |

### Choosing a Protocol: one-v1 vs outcome-v2

| Protocol | Best for | Verification model | Entry point |
| :--- | :--- | :--- | :--- |
| **`one-v1`** | Single-file research or quick local/SSH tasks | Worker receipt → independent check → `dispatch finish` | `mao dispatch one --agent ...` |
| **`outcome-v2`** | Coding, multi-file work, Git worktrees, or external effects | Frozen `TaskSpec` → `ingest` → `observe` → `review` → `finish --seal` | `mao dispatch one --protocol outcome-v2 ...` |

## Key Capabilities

- **First-class adapters & least-privilege defaults**: Built-in `claude`, `agy`, `codex`, and caller-owned `generic` adapters; per-adapter safe defaults (`claude` runs with interactive/shell tools disallowed, `agy` and `codex` run sandboxed), `--prompt-prefix` for slash commands, and explicit opt-in for permission bypasses (`generic` uses caller OS permissions).
- **Independent verification & acceptance contracts**: Strict boundary between claim, observation, review, and settlement; no worker self-signing; hash-sealed immutable contracts with three-state verdicts and post-check drift detection.
- **DAG orchestration, decision gates & recovery**: Cycle-rejected task DAGs, explicit approval gates for high-impact actions, retry chains with 3-strike circuit breaking, detached crash/stall recovery, passive progress notes, and `--request-id` idempotency.
- **Adaptive workflow suggestions (`workflow-v1`, source checkout)**: Contract-preserving model intake, five bounded collaboration patterns, validated model-proposed DAGs, role-local context manifests, and budgeted local replanning. Generates task bundles without launching models, changing state, or bypassing independent acceptance. See [Adaptive Workflows](docs/adaptive-workflows.md).
- **Multi-file & Git worktree delivery**: Per-task isolated directories plus opt-in local Git worktree single-writer claims, safe cleanup, and `outcome-v2` merge-check previews.
- **Controlled effects with independent readback**: External side effects follow `intent → gate → execute → readback → reconcile`; partial, unknown, or in-flight effects block settlement.
- **Evidence-based routing & zero-dependency SSH runtime**: Pure Python 3.9+ standard library and SQLite with no daemon; non-interactive SSH placement; declarative capability/quota/node registry and deterministic `plan` selector (no hardcoded vendor rankings); global `--json`.

## Essential Commands

Global options `--json` and `--state-dir <path>` (default `$MAO_STATE_DIR` or `./.mao`) work before or after any subcommand.

| Command | Purpose |
| :--- | :--- |
| `mao --version --json` | Report version and capabilities (`one-v1`, `one-v2`, `workflow-v1`, `workflow-live-v1`, `workflow-auto-v1`) without opening state DB |
| `mao workflow example\|intake\|request\|plan\|context\|revise\|tick\|bundle` | Compile advisory adaptive workflows and context packages without launching workers |
| `mao workflow register\|observe\|advance\|reconcile\|watch` | Opt-in atomic registration/replanning, database-derived status, and bounded monitoring; no automatic launch |
| `mao workflow run --execute` | Explicit contract-bound automatic planning, routed workers, independent checks and bounded repairs; see [authorized automatic workflows](docs/autonomous-workflows.md) |
| `mao workflow benchmark --execute` | Run an explicitly approved comparison matrix with equal configured limits and an independent auditor; see [workflow benchmark](docs/workflow-benchmark.md) |
| `mao preflight --json` | Check local CLI paths, versions, login hints, and headless modes |
| `mao dispatch one --demo --state-dir .mao-one-demo --json` | Run the zero-API offline demo with a local `generic` worker |
| `mao dispatch one --agent <adapter> --text ... --wait --json` | Run one local task (`one-v1` default; add `--protocol outcome-v2` for v2) |
| `mao dispatch finish <dispatch_id> --notes "..." --json` | Coordinator-only acceptance (add `--seal <sha>` for `outcome-v2`) |
| `mao run create` / `mao task create` / `mao task ready` | Create a multi-task DAG run and list dependency-ready tasks |
| `mao worker start\|status\|read\|stop\|abandon\|release` | Launch, inspect, tail logs, stop/fence, or release workers (SSH for supported adapters; built-in `codex` is local-only) |
| `mao gate create` / `mao gate resolve` | Pause a task on a decision gate and unblock it after explicit approval |
| `mao check --run <run_id> --wait --json` | Refresh worker liveness/stalls and read unacked inbox events |

See [`docs/cli-reference.md`](docs/cli-reference.md) for all 24 top-level commands (including `workflow`, `outcome`, `workspace`, `effect`, `worktree`, `contract`, `registry`, `plan`, `evidence`, `shadow`, `probe`, `request`, and `db`).

## Documentation

- **Workflows & CLI**
  - [Workflows (`docs/workflows.md`)](docs/workflows.md) — `outcome-v2` 6-step settlement, `coding` worktrees, Codex `read-only` exception, effects, and the 9-step advanced `one-v1` DAG/SSH/recovery workflow.
  - [CLI Command Reference (`docs/cli-reference.md`)](docs/cli-reference.md) — Complete reference for all 24 top-level commands, global options, idempotency, and environment fallbacks.
  - [Adaptive Workflows (`docs/adaptive-workflows.md`)](docs/adaptive-workflows.md) — Model-proposed plans, bounded replanning, context packages, and existing-DAG integration.
  - [Live Workflows (`docs/live-workflows.md`)](docs/live-workflows.md) — Database-derived snapshots, transactional revisions, and bounded foreground monitoring.
  - [Workflow Validation (`docs/workflow-validation.md`)](docs/workflow-validation.md) — Reproducible checks, fixed defects, and verification limitations.
  - [Cookbook Review (`docs/cookbook-review.md`)](docs/cookbook-review.md) — Applied orchestration/evaluation patterns and remaining improvement opportunities.
- **Architecture & Routing**
  - [Architecture (`docs/architecture.md`)](docs/architecture.md) — Protocol lifecycles (including [outcome-v2 settlement](docs/architecture.md#310-outcome-v2-settlement)), SQLite schema v15, provider registry, and adapter safety boundaries.
  - [General Routing (`docs/general-routing.md`)](docs/general-routing.md) — Capability/quota/node model, failure ledger, quota pools, acceptance contracts, and selector design; see example [scarce-senior profile](profiles/scarce-senior.json) and [site config](profiles/site-config.example.json).
- **Agent Integration**
  - [`docs/agents-snippet.md`](docs/agents-snippet.md) — Copyable `AGENTS.md` rules for capability checks, offline trials, approval boundaries, and no self-signing.
  - [`skills/mao`](skills/mao/SKILL.md) — Coordinator operating discipline for an agent driving `mao`.

## Development & License

Run the zero-dependency test suite:

```bash
python3 -m unittest discover -s tests -v
```

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) and our [Code of Conduct](CODE_OF_CONDUCT.md). For security issues, please follow [SECURITY.md](SECURITY.md) instead of opening a public issue.

Licensed under [MIT](LICENSE) © 2026 Lu Yang.
