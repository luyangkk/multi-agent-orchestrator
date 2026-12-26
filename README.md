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

**PyPI (recommended, v0.3.1):**

```bash
uv tool install mao-orchestrator
# Or:
pipx install mao-orchestrator
mao --version --json
```

To pin this release, use `mao-orchestrator==0.3.1`. Verify that `capabilities` includes `one-v2` before using outcome-v2. `--version --json` works before any state database exists.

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
npx skills add luyangkk/multi-agent-orchestrator@v0.3.1 --skill mao
# Add -g for a global install; omit it for a project-local install.
```

`npx` installs the skill. Agents must ask for explicit approval before installing or upgrading the CLI. If an existing entry point lacks `one-v2`, use a matching source checkout or a separately approved upgrade. To use the skill for the quickstart below, copy `skills/mao` from the same source checkout into your agent's skills directory.

### Upgrading dispatch state

All new dispatches use `outcome-v2`. Existing v2 attempts can continue and replay with their frozen TaskSpec. For runs that contain an earlier `one-v1` attempt, keep the existing state directory for inspecting its dispatches and receipts. Create a fresh run with a new `--state-dir` for further execution. Historical receipts retain their recorded status.

## Quickstart (5 Minutes)

### 1. Run the offline demo (no API key or model call)

Use this source checkout for the sealed demo. The published v0.3.1 demo uses the earlier receipt flow.

```bash
./bin/mao dispatch one --demo --state-dir .mao-one-demo --json
```

The fixed local Python worker writes `result.md`, a completion receipt, and a separate outcome declaration. It makes no model call and leaves the dispatch `unverified`. Save `state_dir`, `dispatch_id`, and `result_file` from the output.

### 2. Independently verify and accept

Use the same CLI entry point, state directory, and dispatch ID for every step (replace `mao` below with `./bin/mao` for a source run). Follow `next_command` to ingest the declaration, then observe the deliverable:

```bash
mao --state-dir "$STATE_DIR" outcome ingest "$DISPATCH_ID" --json
mao --state-dir "$STATE_DIR" outcome observe "$DISPATCH_ID" --json
mao --state-dir "$STATE_DIR" outcome show "$DISPATCH_ID" --json
```

Check the observed artifact against the task before recording an independent verdict. For the demo, check that `result.md` reads `# MAO demo result` followed by `The local worker completed the offline demo.`, and that the observation lists only that deliverable. Use the `subject_digest` from `outcome show`, then read the `candidate_seal` after review:

```bash
mao --state-dir "$STATE_DIR" outcome review "$DISPATCH_ID" --check review \
  --subject-digest "$SUBJECT_DIGEST" --reviewer "$REVIEWER_ID" --verdict pass \
  --notes "Read result.md and compared it against the expected demo report" --json
mao --state-dir "$STATE_DIR" outcome show "$DISPATCH_ID" --json
mao --state-dir "$STATE_DIR" dispatch finish "$DISPATCH_ID" --seal "$CANDIDATE_SEAL" \
  --notes "Accepted after independent review" --json
```

The worker cannot sign off on its own dispatch. A receipt, exit 0, or `--wait` alone never accepts a result.

### 3. Launch a real local task

After approving scope and permissions and preparing the agent CLI, use the same `report` workflow:

```bash
mao dispatch one --protocol outcome-v2 --agent claude --request-id local-report-01 --wait --json \
  --text "In result.md, sort 9, 2, 5 ascending and compute their sum. Use no external sources."
```

`dispatch one` defaults to `outcome-v2` on this checkout. The explicit flag also selects it on v0.3.1. Use `--text-file` for a longer brief, and `--agent agy` or `--agent codex` to use another managed adapter. Writable v2 tasks require a managed adapter. Reuse the same request ID after an uncertain launch. If the worker is still running or the wait times out, follow `next_command` to inspect its status.

See [Workflows](docs/workflows.md) for Git delivery, effects, and running on a remote execution host.

## Core Concepts

### Primitives

| Primitive | Role |
| :--- | :--- |
| **Run** | Named orchestration session tracking status and DAG convergence. |
| **Task & DAG** | Written brief (`TASK.md`), isolated task directory, deliverable path, and cycle-checked dependencies. |
| **Dispatch** | Immutable execution attempt with `retry_of` chains and circuit breaker; always read the returned `dispatch_id` (the `one` path and explicit `--dispatch-id` use different ID shapes). |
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
- **Multi-file & Git worktree delivery**: Per-task isolated directories plus opt-in local Git worktree single-writer claims, safe cleanup, and `outcome-v2` merge-check previews.
- **Controlled effects with independent readback**: External side effects follow `intent → gate → execute → readback → reconcile`; partial, unknown, or in-flight effects block settlement.
- **Evidence-based routing & zero-dependency SSH runtime**: Pure Python 3.9+ standard library and SQLite with no daemon; non-interactive SSH placement; declarative capability/quota/node registry and deterministic `plan` selector (no hardcoded vendor rankings); global `--json`.

## Essential Commands

Global options `--json` and `--state-dir <path>` (default `$MAO_STATE_DIR` or `./.mao`) work before or after any subcommand.

| Command | Purpose |
| :--- | :--- |
| `mao --version --json` | Report version and capabilities (`one-v2`, `workflow-v1`, `workflow-live-v1`, `workflow-auto-v1`) without opening state DB |
| `mao workflow example\|intake\|request\|plan\|context\|revise\|tick\|bundle` | Compile advisory adaptive workflows and context packages without launching workers |
| `mao workflow register\|observe\|advance\|reconcile\|watch` | Opt-in atomic registration/replanning, database-derived status, and bounded monitoring; no automatic launch |
| `mao workflow run --execute` | Explicit contract-bound automatic planning, routed workers, independent checks and bounded repairs; see [authorized automatic workflows](docs/autonomous-workflows.md) |
| `mao workflow benchmark --execute` | Run an explicitly approved comparison matrix with equal configured limits and an independent auditor; see [workflow benchmark](docs/workflow-benchmark.md) |
| `mao preflight --json` | Check local CLI paths, versions, login hints, and headless modes |
| `mao dispatch one --demo --state-dir .mao-one-demo --json` | Run the offline report fixture; it still requires independent acceptance |
| `mao dispatch one --agent <adapter> --text ... --wait --json` | Run one local task with a frozen TaskSpec (`report` by default) |
| `mao dispatch finish <dispatch_id> --seal <sha> --notes "..." --json` | Coordinator-only sealed acceptance |
| `mao run create` / `mao task create` / `mao task ready` | Create a multi-task DAG run and list dependency-ready tasks |
| `mao worker start\|status\|read\|stop\|abandon\|release` | Launch local workers, inspect status and logs, stop or fence attempts, and release workers |
| `mao dispatch ssh` / `mao dispatch report` | Launch or replay a managed SSH report attempt and retrieve its observed report |
| `mao gate create` / `mao gate resolve` | Pause a task on a decision gate and unblock it after explicit approval |
| `mao check --run <run_id> --wait --json` | Refresh worker liveness/stalls and read unacked inbox events |

See [`docs/cli-reference.md`](docs/cli-reference.md) for all 24 top-level commands (including `workflow`, `outcome`, `workspace`, `effect`, `worktree`, `contract`, `registry`, `plan`, `evidence`, `shadow`, `probe`, `request`, and `db`).

## Documentation

- **Workflows & CLI**
  - [Workflows (`docs/workflows.md`)](docs/workflows.md) — `outcome-v2` 6-step settlement, `coding` worktrees, Codex `read-only` exception, effects, and multi-task DAG coordination and managed SSH recovery.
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
