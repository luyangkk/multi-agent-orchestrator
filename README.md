# Multi-Agent Orchestrator (`mao`)

An Orca-aligned, zero-dependency Python 3 headless orchestration CLI and Muse skill for dispatching coding and research agents (**Claude Code**, **Antigravity CLI `agy`**, and **`generic`/Codex** templates) across local and SSH-connected macOS/Ubuntu machines — with verifiable results on the first attempt.

## Core Features

- **Zero third-party dependencies**: Pure Python 3.9+ standard library (`sqlite3` in WAL mode with foreign keys enforced and `busy_timeout=5000`).
- **Orca-aligned orchestration model**: Named **Runs**, DAG **Tasks** (with cycle rejection), immutable **Dispatches** (`<YYYY-MM-DD>-<slug>-<attempt:02d>` + `retry_of` chains), detached headless **Workers**, typed **Messages**, **Decision Gates**, and standardized **Completion Receipts**.
- **Safe headless adapters**:
  - `claude`: `claude -p` with `--permission-mode dontAsk`, conservative `--allowedTools Read,Glob,Grep,Edit,Write`, interactive/shell tools (`Bash`, `AskUserQuestion`, `NotebookEdit`) disallowed by default; `--dangerously-skip-permissions` is never added unless passed deliberately (`bypassPermissions` rejected without it).
  - `agy`: `agy -p` with `--mode accept-edits` and `--sandbox`; optional `--model`, `--effort`, `--print-timeout`, `--add-dir`; `--dangerously-skip-permissions` only when passed deliberately.
  - `generic`: custom executable/script template with `{brief}`, `{dispatch_id}`, `{task_dir}`, `{result_file}`, `{receipt_file}` substitution and `MAO_*` env vars (ready for Codex CLI or test harnesses).
- **Non-interactive SSH placement**: `--host <alias>` wraps remote calls with `ssh -o BatchMode=yes -o ConnectTimeout=15`, explicit `PATH` export, `MAO_*` env vars, `cd <workdir>`, and remote + local hard timeouts.
- **Passive + active stall supervision**: Tracks both file growth (`log_file` / `result_file`) and explicit `heartbeat` messages. `mao check` automatically refreshes active worker liveness and escalates stalls past `stall_timeout_sec` (default `300s`).
- **No receipt = unverified**: Exiting without a completion receipt marks the dispatch `unverified`, fails the task, and emits an `escalation`. Tasks cannot be marked `verified` without a receipt.
- **Machine-first CLI**: Every command accepts `--json` (before or after the subcommand) and `--state-dir <path>` (defaults to `$MAO_STATE_DIR` or `./.mao`, gitignored).

## Getting Started

No installation is required on macOS or Ubuntu with Python 3.9+:

```bash
# Run directly from the repository
./bin/mao --version
python3 -m mao --version

# Optional: editable install to put `mao` on PATH
pip install -e .
mao --version
```

## Quickstart (Muse as Coordinator)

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

# 5. Launch a headless worker locally or over SSH (use --dry-run to inspect first)
mao worker start \
  --task <task_id> \
  --agent claude \
  --host local \
  --timeout 1800 \
  --stall-timeout 300 \
  --json

# 6. Monitor inbox events and worker progress (refreshes liveness/stalls automatically)
mao check --run <run_id> --wait --timeout 60 --json
mao worker status <worker_id> --json
mao worker read <worker_id> --tail 80

# 7. Record or ingest the completion receipt (auto-ingested from <task_dir>/<dispatch_id>.receipt.json on exit)
mao receipt show <dispatch_id> --json
# Or manually ingest / record if needed:
# mao receipt ingest --dispatch <dispatch_id> --file ~/workspace/tasks/us-treasury/<dispatch_id>.receipt.json --json
# mao receipt record --dispatch <dispatch_id> --outcome succeeded --summary "Done" --files-changed result.md --json

# 8. Verify after reading result.md and checking primary sources
mao receipt verify <dispatch_id> --status verified --notes "Primary TIC data checked" --json
mao task verify <task_id> --status verified --notes "Within word budget; sources confirmed" --json

# 9. Release the worker and stop the run
mao worker release <worker_id> --json
mao run stop <run_id> --stop-workers --json
```

If a worker stalls or aborts early, inspect logs with `mao worker read`, stop it with `mao worker stop <worker_id>`, fix the root cause in `TASK.md` or permissions, and re-dispatch with `--retry-of <prev_dispatch_id> --changes "..."` reusing the same `task_dir`.

## CLI Command Reference

Global options (valid before or after any subcommand): `--json`, `--state-dir <path>` (default `$MAO_STATE_DIR` or `./.mao`), `--version`.

| Group | Commands | Purpose |
| :--- | :--- | :--- |
| **`run`** | `mao run create\|list\|show\|stop` | Manage orchestration runs (`--name`, `--objective`; `stop --stop-workers`). |
| **`task`** | `mao task create\|add-dep\|list\|show\|ready\|dag\|verify` | Manage brief-backed tasks, DAG dependencies (cycles rejected), readiness queries, and coordinator verification (`verified` \| `internal-only` \| `unverified`). |
| **`dispatch`** | `mao dispatch create\|list\|show` | Inspect or create dispatches (`<YYYY-MM-DD>-<slug>-<attempt:02d>`, `--retry-of`, `--changes`). |
| **`worker`** | `mao worker start\|list\|status\|read\|stop\|release` | Start headless `claude`/`agy`/`generic` workers locally or over SSH (`--agent`, `--host`, `--model`, `--effort`, `--timeout`, `--stall-timeout`, `--dry-run`, `--wait`), inspect logs/liveness, stop, and release. |
| **`msg`** | `mao msg send\|list\|ack` | Send, list, and acknowledge typed inbox messages (`worker_done`, `escalation`, `question`, `heartbeat`, `info`). |
| **`check`** | `mao check` | Refresh active worker liveness/stalls and read unacked messages (heartbeats excluded unless `--include-heartbeats` or `--types`; supports `--ack`, `--auto-ack`, `--wait --timeout`). |
| **`gate`** | `mao gate create\|list\|show\|resolve` | Create blocking decision gates (`spending`, `sending`, `deleting`, `permissions`, `direction`, `other`) that emit an `escalation`, and resolve them to unblock tasks back into DAG readiness. |
| **`receipt`** | `mao receipt record\|ingest\|show\|list\|verify` | Record or ingest `<task_dir>/<dispatch_id>.receipt.json` completion receipts, list/show receipts, and verify receipt sign-off. |

## Architecture & Skills

- [Architecture (`docs/architecture.md`)](docs/architecture.md) — Orca concept mapping, lifecycle state machines, SQLite schema, adapter safety model, SSH wrapper, and deliberate omissions.
- [`skills/dispatch_local_agents`](skills/dispatch_local_agents/SKILL.md) — Coordinator operating discipline for Muse driving `mao`: per-task directories, written briefs with section budgets, least-privilege headless runs, dispatch IDs and retry chains, completion receipts, decision gates, stall recovery, and verification before reporting.

## Running Tests

```bash
python3 -m unittest discover -s tests -v
```

## Syncing the Skill

This repository is the source of truth for the skill. Consumers pull updates from here instead of editing local copies:

```bash
git pull
# then sync the skill into the agent's skill directory, e.g.
cp -r skills/dispatch_local_agents <skills-dir>/
```
