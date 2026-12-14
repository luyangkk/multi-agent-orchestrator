# Architecture: Orca-Aligned Headless Orchestration (`mao`)

## 1. Design Goals & Execution Model

`multi-agent-orchestrator` (`mao`) is a zero-dependency, Python 3.9+ stdlib CLI for dispatching and supervising headless local coding and research agents across macOS and Ubuntu machines.

It is built for **Muse** (or a human operator) acting as coordinator over local workspaces and non-interactive SSH hosts, running adapters for **Claude Code (`claude`)**, **Antigravity CLI (`agy`)**, and **`generic`** command templates (such as Codex CLI or custom harnesses).

### Architectural Principles

- **Headless & SSH-first**: Every command is a short-lived CLI invocation (`./bin/mao`, `python3 -m mao`, or `mao` via editable install) with `--json` output (accepted before or after the subcommand) so coordinators can script and parse every transition cleanly.
- **Zero third-party dependencies**: Runs on stock system `python3` (3.9+) on macOS and Ubuntu with SQLite (`sqlite3`) from the Python standard library.
- **Explicit, inspectable artifacts on disk**: Every task lives in a dedicated per-task directory containing its written brief (`TASK.md`), named deliverable (`result_file`), worker log, and completion receipt (`<dispatch_id>.receipt.json`).
- **Dispatch as lifecycle authority**: Every execution attempt gets an immutable dispatch ID (`<YYYY-MM-DD>-<slug>-<attempt:02d>`). Retries link via `retry_of`; stale dispatches can never settle or overwrite a task that has moved on to a newer attempt.
- **No receipt = unverified**: A worker exiting cleanly is not enough. Without a standardized completion receipt (`worker_done`), the dispatch is marked `unverified`, the task fails, an `escalation` is emitted, and `mao` refuses to mark the task `verified`.
- **Safety by default**: Least-privilege tool grants, interactive/shell tools disabled unless explicitly granted, hard timeouts, passive + active stall detection, and explicit decision gates for high-impact actions.

### Execution Topology

```text
Coordinator (Muse / Operator)
  │  mao --json [--state-dir <path>] <subcommand>
  ▼
mao CLI  ◄────────────────────────►  <state_dir>/state.db (SQLite WAL)
  │                                  <state_dir>/specs/<worker_id>.json
  │ spawns detached local supervisor process per worker
  ▼
Worker Supervisor (local Python process)
  ├── Local placement (--host local)
  │     └── adapter cmd (claude -p / agy -p / generic) in <workdir>
  └── SSH placement (--host <alias>)
        └── ssh -o BatchMode=yes -o ConnectTimeout=15 -- <host> \
              "export PATH=... MAO_*=...; cd <workdir> && timeout <N> <adapter cmd>"
  │
  ├── streams stdout/stderr ──► <task_dir>/<dispatch_id>.log
  ├── tracks liveness & stalls ──► updates workers/messages in state.db
  └── on exit ──► auto-ingests <task_dir>/<dispatch_id>.receipt.json
                  (or marks dispatch unverified + task failed + emits escalation)
```

---

## 2. Orca Concept Mapping

`mao` adapts Orca's multi-agent orchestration primitives to a headless, CLI-driven, SSH-first runtime without a desktop app or resident daemon.

| Orca Concept | MAO Equivalent | Deliberate Differences & Why |
| :--- | :--- | :--- |
| **Run** | `runs` table (`mao run create\|list\|show\|stop`), statuses `active`, `stopped`, `completed` | Lightweight SQLite session record rather than a desktop workspace/window. Keeps all tasks, dispatches, workers, messages, gates, and receipts scoped to an auditable run ID without requiring a background service. |
| **Task + DAG** | `tasks` + `task_dependencies` tables (`mao task create\|add-dep\|list\|show\|ready\|dag\|verify`), statuses `pending` → `ready` → `dispatched` → `running` → `completed` \| `failed` \| `blocked` | Explicitly binds each task to a written `brief_path` (`TASK.md`), a fresh `task_dir`, and an optional named `result_file`, with `verification_status` (`unverified` \| `verified` \| `internal-only`). Enforces cycle rejection (`CycleError`) on creation and `add-dep` so DAG readiness is deterministic. |
| **Dispatch & `retry-of`** | `dispatches` table (`mao dispatch create\|list\|show`), ID `<YYYY-MM-DD>-<slug>-<attempt:02d>`, `retry_of`, `change_summary` | Retries intentionally reuse the same `task_dir` and partial `result_file` while recording `change_summary` of what changed (rather than discarding state in a fresh sandbox). Dispatch is strictly the lifecycle authority: stale dispatches cannot settle or mutate an active task. |
| **Worker (`start`/`read`/`stop`/`release`, placement)** | `workers` table (`mao worker start\|list\|status\|read\|stop\|release`), adapters `claude` \| `agy` \| `generic`, `host` (`local` or SSH alias) | Headless subprocesses launched via a detached per-worker supervisor and optional non-interactive SSH wrapper, rather than interactive PTY sessions. `read` tails structured log/result files; `stop` terminates cleanly; `release` retires finished workers from active supervision. |
| **Messages (`send`/`ask`/`check`, ack semantics)** | `messages` table (`mao msg send\|list\|ack`, `mao check`), typed kinds `worker_done`, `escalation`, `question`, `heartbeat`, `info` | File/SQLite-backed typed inbox addressed to `coordinator` (default) or a worker/dispatch—no live RPC push channel. `mao check` returns unacked messages, filters out `heartbeat` by default (unless `--include-heartbeats` or `--types`), supports `--ack`, `--auto-ack`, `--wait --timeout`, and refreshes worker liveness/stalls on every poll. |
| **Heartbeat & Stall Supervision** | Worker `timeout_sec` (default `1800s`), `stall_timeout_sec` (default `300s`), passive file-growth checks + active `heartbeat` messages | Combines **passive** heartbeats (byte/mtime growth of `log_file` and `result_file`) with **active** worker-emitted `heartbeat` messages so unmodified CLIs (`claude -p`, `agy -p`) are supervised reliably without custom agent SDKs. Silence past `stall_timeout_sec` marks the worker/dispatch `stalled` and emits an `escalation`. |
| **Decision Gates (`gate-create`/`resolve`/`list`)** | `gates` table (`mao gate create\|list\|show\|resolve`), categories `spending`, `sending`, `deleting`, `permissions`, `direction`, `other` | CLI-recorded approval checkpoints instead of GUI modal dialogs. Creating a gate immediately transitions the task to `blocked` and emits an `escalation` to `coordinator`; resolving it records the user's decision and returns the task to DAG readiness (`ready` if upstream dependencies are met and no other gates remain open, else `pending`). |
| **Completion Receipt (`worker_done`)** | `receipts` table (`mao receipt record\|ingest\|show\|list\|verify`) + `worker_done` message payload (`dispatch_id`, `outcome`, `summary`, `files_changed`, `remaining_work`) | Enforced via file-based auto-ingestion (`<task_dir>/<dispatch_id>.receipt.json`) or explicit `mao receipt record`. Strictly applies **no receipt = unverified**: exiting without a receipt transitions dispatch to `unverified`, task to `failed`, and raises an `escalation`. |
| **Coordinator Verification** | `mao receipt verify` + `mao task verify` (`unverified` \| `verified` \| `internal-only`) | Explicit two-step accountability separating worker completion from coordinator sign-off. A task cannot transition to `verified` without an ingested/recorded receipt, and `internal-only` distinguishes internal consistency checks from primary-source verification. |

---

## 3. Core Data Model & Lifecycle

### 3.1 Run

A **Run** is a named orchestration session (`active`, `stopped`, `completed`). All tasks, dispatches, workers, messages, gates, and receipts belong to a run. Stopping a run (`mao run stop`) marks the session `stopped` and stops/prevents further scheduling within that run.

### 3.2 Task & DAG Readiness

Each **Task** points to:
- `brief_path`: the written specification file (e.g., `<task_dir>/TASK.md`), written before launch.
- `task_dir`: a dedicated directory inside the workspace holding all task inputs, logs, and outputs.
- `result_file` (optional): the named deliverable file with a structured section outline.
- `depends_on`: zero or more upstream task IDs stored in `task_dependencies`. Adding a dependency runs cycle detection and rejects cycles with `CycleError` (exit code `4`).

**Task Status Lifecycle**:

```text
          all deps completed & no open gates
pending ─────────────────────────────────────► ready
   ▲                                             │
   │ gate resolved (deps incomplete)             │ dispatch created / worker started
   │                                             ▼
blocked ◄── gate created (from any active) ── dispatched ──► running
   │                                                           │
   │ gate resolved (all deps completed)             ┌──────────┴──────────┐
   └──────────────────────────────────────────► ready                     │
                                                                          ▼
                                                     completed (receipt: succeeded)
                                                     failed    (receipt: failed, no receipt,
                                                                timeout, or stall)
```

- **Verification Status** (`verification_status`): starts as `unverified`. After reviewing the receipt and deliverable, the coordinator sets it via `mao task verify` to `verified` (requires an existing receipt) or `internal-only` (explicitly noting only internal consistency was checked), or leaves it `unverified`.

### 3.3 Dispatch & `retry_of` Chains

A **Dispatch** represents one concrete execution attempt of a task:
- **Deterministic human-readable ID**: `<YYYY-MM-DD>-<slug>-<attempt:02d>` (e.g., `2026-12-14-us-treasury-01`, `2026-12-14-us-treasury-02`).
- **Retry chain**: retries reference the superseded dispatch via `retry_of`, reuse the task's `task_dir` (preserving partial work in `result_file`), and capture `change_summary` explaining what changed in the brief or permissions.
- **Statuses**: `created`, `running`, `completed`, `failed`, `stopped`, `stalled`, `unverified`.
- **Lifecycle authority**: Each task tracks its current active dispatch (`current_dispatch_id`). If a superseded/stale dispatch exits late, writes a late receipt, or stops, `mao` records the historical event on that old dispatch without settling or overwriting the task's current state.

### 3.4 Worker Placement, Timeout, Heartbeat & Stall Detection

A **Worker** binds a concrete headless process to a dispatch:
- **Fields**: `adapter` (`claude`, `agy`, `generic`, selected via `--agent`), `host` (`local` or SSH host alias), `workdir`, optional `model` and `effort`, `timeout_sec` (`--timeout`, default `1800`), `stall_timeout_sec` (`--stall-timeout`, default `300`), and `log_file`.
- **Statuses**: `starting`, `running`, `exited`, `stopped`, `timed_out`, `stalled`, `released`.
- **Detached supervision & dry-run**: `mao worker start` writes a transient launch spec to `<state_dir>/specs/` and spawns a detached supervisor process that manages the subprocess (local or SSH), enforces `timeout_sec`, streams output to `log_file`, updates liveness (`last_heartbeat_at`), and auto-ingests `<task_dir>/<dispatch_id>.receipt.json` on exit. Passing `--dry-run` renders and validates the full launch command without mutating state or executing.
- **Dual heartbeat & stall detection**:
  - **Passive heartbeat**: Activity timestamp advances whenever `log_file` or `result_file` grows or updates on disk.
  - **Active heartbeat**: Workers or wrappers may emit explicit `heartbeat` messages via `mao msg send`.
  - **Stall detection**: Evaluated whenever `mao check`, `mao worker status`, `mao worker list`, or `mao run show` refreshes active workers. If no activity occurs for `stall_timeout_sec`, the worker and dispatch transition to `stalled` and a deduplicated `escalation` message is emitted to `coordinator`. The worker remains alive so it can recover on renewed file growth or an explicit `heartbeat` message, hit its hard `timeout_sec`, or be terminated cleanly via `mao worker stop` (which marks the active task `failed`).
- **Inspection & cleanup**:
  - `mao worker read <worker_id|dispatch_id> [--tail 80]`: reads tail/slices of the worker's `log_file` and reports result file stats.
  - `mao worker stop <worker_id|dispatch_id> [--reason "..."]`: terminates the worker (and supervisor/SSH process group) and marks worker/dispatch `stopped`.
  - `mao worker release <worker_id|dispatch_id>`: marks a finished/stopped worker `released` (recording `released_at`) so active worker lists stay clean while preserving audit history.

### 3.5 Typed Message Inbox & `check` / Ack Semantics

All coordination events flow through a typed SQLite inbox (`messages`):
- **Kinds**: `worker_done`, `escalation`, `question`, `heartbeat`, `info`.
- **Addressing**: Defaults to `recipient = "coordinator"`, or targets a specific worker/dispatch ID.
- **Polling & acknowledgment**:
  - `mao check` refreshes active worker liveness/stalls first, then returns unacked messages for the recipient (`coordinator` by default).
  - To prevent heartbeat spam, `mao check` **excludes `heartbeat` messages by default** unless `--include-heartbeats` or an explicit `--types` filter is supplied.
  - Supports `--ack <id>...` (acknowledge specific IDs), `--auto-ack` (acknowledge returned messages atomically), and `--wait --timeout <sec>` (block until a matching unacked message arrives or the wait window expires).
  - Direct inbox operations are available via `mao msg send`, `mao msg list`, and `mao msg ack`.

### 3.6 Decision Gates

**Decision Gates** enforce explicit human-in-the-loop stops before risky or irreversible actions:
- **Categories**: `spending`, `sending`, `deleting`, `permissions`, `direction`, `other`.
- **Statuses**: `open`, `resolved`.
- `mao gate create`: creates an `open` gate, sets the associated task's status to `blocked`, and emits an `escalation` message to `coordinator`. Attempting to launch a worker for a blocked task raises `BlockedError` (exit code `6`).
- `mao gate resolve`: records the chosen decision and resolution notes, marks the gate `resolved`, and if no other open gates remain on the task, unblocks the task back into DAG readiness (`ready` if all upstream dependencies are `completed`, otherwise `pending`).

### 3.7 Completion Receipt & Verification

A **Completion Receipt** is the standardized `worker_done` contract:

```json
{
  "dispatch_id": "2026-12-14-us-treasury-01",
  "outcome": "succeeded",
  "summary": "Completed sections 1-4 with primary Treasury TIC citations.",
  "files_changed": ["result.md"],
  "remaining_work": "None"
}
```

- **Ingestion paths**:
  1. Automatic ingestion on worker exit from `<task_dir>/<dispatch_id>.receipt.json` (or manual trigger via `mao receipt ingest --dispatch <id> --file <path>`).
  2. Explicit coordinator/worker recording via `mao receipt record` (optionally exporting Markdown or JSON via `--write-file`).
- **Enforcement**:
  - Recording/ingesting a receipt emits a `worker_done` message to `coordinator` and, if the dispatch is still the task's active dispatch, transitions the dispatch/task according to `outcome` (`succeeded` → `completed`, `failed` → `failed`) and unlocks downstream DAG dependents when `completed`.
  - **No receipt = unverified**: If a worker process exits without a valid receipt file or recorded receipt, `mao` marks the dispatch `unverified`, marks the active task `failed`, and emits an `escalation` message.
  - `mao receipt verify <dispatch_id> [--status verified|internal-only|unverified]` and `mao task verify <task_id> [--status verified|internal-only|unverified]` record coordinator sign-off; `mao` refuses to mark a task `verified` unless a completion receipt exists.

### 3.8 Structured Domain Errors & Exit Codes

Defined in `mao/errors.py` (emitted as structured JSON when `--json` is passed):

| Exception | Error Code | Exit Code | Meaning |
| :--- | :--- | :---: | :--- |
| `MaoError` | `mao_error` | `1` | Generic runtime or state error |
| `ValidationError` | `validation_error` | `2` | Invalid arguments, enum values, or receipt payload |
| `NotFoundError` | `not_found` | `3` | Unknown run, task, dispatch, worker, gate, message, or receipt |
| `CycleError` | `dag_cycle` | `4` | Task dependency would introduce a cycle in the DAG |
| `ConflictError` | `conflict` | `5` | Invalid state transition or stale dispatch conflict |
| `BlockedError` | `blocked` | `6` | Operation blocked by open gate or unsatisfied DAG dependencies |
| `SafetyError` | `safety_violation` | `7` | Disallowed permission escalation (e.g., `bypassPermissions` without explicit opt-in) |

---

## 4. State Persistence Schema & Layout

### 4.1 SQLite Configuration

State is stored in a single SQLite database at `<state_dir>/state.db` with:
- `PRAGMA journal_mode = WAL;` — concurrent reader/writer safety across CLI invocations and detached worker supervisors.
- `PRAGMA foreign_keys = ON;` — referential integrity across runs, tasks, dispatches, workers, messages, gates, and receipts.
- `PRAGMA busy_timeout = 5000;` — 5-second lock wait to prevent transient `SQLITE_BUSY` failures during concurrent supervisor updates and `mao check` polls.

### 4.2 Tables & Constraints

All 8 tables in `<state_dir>/state.db` enforce the exact enums defined in `mao/models.py`:

| Table | Primary Key & Foreign Keys | Core Columns & Constraints |
| :--- | :--- | :--- |
| **`runs`** | `run_id` (PK) | `name`, `objective`, `status` `CHECK IN ('active','stopped','completed')`, `metadata_json`, `created_at`, `updated_at` |
| **`tasks`** | `task_id` (PK), `run_id` → `runs(run_id)`, `UNIQUE(run_id, slug)` | `slug`, `title`, `brief_path`, `task_dir`, `result_file`, `status` `CHECK IN ('pending','ready','dispatched','running','completed','failed','blocked')`, `pre_block_status`, `current_dispatch_id`, `verification_status` `CHECK IN ('unverified','verified','internal-only')`, `verification_notes`, `created_at`, `updated_at` |
| **`task_dependencies`** | `(task_id, depends_on_task_id)` (PK), both → `tasks(task_id)` | Self-dependencies and transitive cycles rejected before insert via DFS (`CycleError`) |
| **`dispatches`** | `dispatch_id` (PK, `<YYYY-MM-DD>-<slug>-<attempt:02d>`), `run_id` → `runs(run_id)`, `task_id` → `tasks(task_id)`, `retry_of` → `dispatches(dispatch_id)` | `attempt` (int ≥ 1), `change_summary`, `task_dir`, `brief_path`, `status` `CHECK IN ('created','running','completed','failed','stopped','stalled','unverified')`, `created_at`, `started_at`, `ended_at` |
| **`workers`** | `worker_id` (PK), `dispatch_id` (`UNIQUE`) → `dispatches(dispatch_id)`, `run_id` → `runs(run_id)`, `task_id` → `tasks(task_id)` | `adapter` `CHECK IN ('claude','agy','generic')`, `host` (default `'local'`), `workdir`, `model`, `effort`, `permission_mode`, `allowed_tools_json`, `disallowed_tools_json`, `skip_permissions`, `timeout_sec`, `stall_timeout_sec`, `command_json`, `pid`, `pgid`, `log_file`, `result_file`, `status` `CHECK IN ('starting','running','exited','stopped','timed_out','stalled','released')`, `exit_code`, `stalled_alerted`, `last_heartbeat_at`, `last_log_size`, `last_result_size`, `started_at`, `ended_at`, `released_at` |
| **`messages`** | `seq` (`INTEGER PRIMARY KEY AUTOINCREMENT`), `message_id` (`UNIQUE`), `run_id` → `runs(run_id)`, optional `task_id`/`dispatch_id` FKs | `sender`, `recipient` (default `'coordinator'`), `kind` `CHECK IN ('worker_done','escalation','question','heartbeat','info')`, `subject`, `body`, `payload_json`, `created_at`, `acked_at`, `acked_by` |
| **`gates`** | `gate_id` (PK), `run_id` → `runs(run_id)`, `task_id` → `tasks(task_id)` | `category` `CHECK IN ('spending','sending','deleting','permissions','direction','other')`, `question`, `options_json`, `status` `CHECK IN ('open','resolved')`, `resolution`, `resolved_by`, `resolution_notes`, `created_at`, `resolved_at` |
| **`receipts`** | `receipt_id` (PK), `dispatch_id` (`UNIQUE`) → `dispatches(dispatch_id)`, `run_id` → `runs(run_id)`, `task_id` → `tasks(task_id)` | `outcome` `CHECK IN ('succeeded','failed')`, `summary`, `files_changed_json`, `remaining_work`, `verification_status` `CHECK IN ('unverified','verified','internal-only')`, `verification_notes`, `created_at`, `verified_at` |

### 4.3 Directory Layout & `.gitignore` Policy

Runtime state is separated from task deliverables:

```text
<repo-or-workdir>/
├── .gitignore                        # Ignores .mao/ so runtime DBs are never committed
├── .mao/                             # Default state_dir (overridable via --state-dir or $MAO_STATE_DIR)
│   ├── state.db                      # Primary SQLite database (WAL mode)
│   ├── state.db-wal                  # SQLite write-ahead log
│   ├── state.db-shm                  # SQLite shared-memory index
│   └── specs/                        # Transient supervisor launch spec JSON files
│       └── <worker_id>.json
└── <workspace>/<task-slug>/          # Per-task fresh directory on local or remote machine
    ├── TASK.md                       # Written task brief (created before launch)
    ├── result.md                     # Named deliverable written skeleton-first
    ├── <dispatch_id>.log             # Headless worker stdout/stderr log
    └── <dispatch_id>.receipt.json    # Standardized completion receipt (auto-ingested)
```

`.gitignore` explicitly ignores `.mao/` along with Python bytecode and build artifacts so orchestration state never leaks into version control.

---

## 5. Agent Adapters & Safety Model

### 5.1 Adapter Command Templates & Least-Privilege Defaults

| Adapter | Base Invocation | Safe Defaults | Optional Parameters | Skip-Permissions Policy |
| :--- | :--- | :--- | :--- | :--- |
| **`claude`** | `claude -p` | `--permission-mode dontAsk`, `--allowedTools Read,Glob,Grep,Edit,Write`, `--disallowedTools Bash,AskUserQuestion,NotebookEdit` (unless `--allow-interactive-tools` or explicit grant), `--add-dir <task_dir>`, `--no-session-persistence` | `--model`, `--effort`, `--permission-mode`, `--allowed-tools`, `--disallowed-tools`, `--binary` | `--dangerously-skip-permissions` is **never** added unless the coordinator explicitly passes `--dangerously-skip-permissions`. Passing `--permission-mode bypassPermissions` without `--dangerously-skip-permissions` is rejected with `SafetyError` (exit code `7`). |
| **`agy`** | `agy -p` | `--mode accept-edits`, `--sandbox` (enforces terminal restrictions), `--print-timeout <N>s`, `--add-dir <task_dir>` | `--model`, `--effort`, `--permission-mode` (`plan`\|`accept-edits`\|`auto`), `--binary` | `--dangerously-skip-permissions` is **only** passed when explicitly requested by the coordinator (`bypassPermissions` without it raises `SafetyError`). |
| **`generic`** | Custom executable/script template (`--cmd` or tokens after `--`) | Substitutes `{brief}`, `{dispatch_id}`, `{task_id}`, `{task_dir}`, `{result_file}`, `{receipt_file}`, `{prompt}` placeholders and injects `MAO_*` env vars | Any adapter-specific flags in the command template (supports Codex CLI or custom test harnesses) | Never auto-injects skip flags; including `--dangerously-skip-permissions` in the template without explicit `--dangerously-skip-permissions` raises `SafetyError`. |

**Why forbid interactive tools by default?** In non-interactive headless runs, there is no TTY to answer an interactive approval prompt (`Bash`, `AskUserQuestion`, `NotebookEdit`). An unanswerable prompt is either auto-denied or causes the agent to hang/abort before writing output. Disallowing them by default makes tool boundaries explicit up front.

### 5.2 Decision Gates & Permission Boundaries

Any action that crosses a safety boundary requires an explicit decision gate (`mao gate create`) before execution:
- `spending`: paid APIs, cloud resource provisioning, purchases.
- `sending`: emails, PRs/comments to external repos, Slack/webhook notifications, deployments.
- `deleting`: removing user data, dropping tables, destructive git resets/force-pushes.
- `permissions`: granting shell (`Bash`) access, widening tool allowlists, or enabling `--dangerously-skip-permissions`.
- `direction`: choosing between materially different architectures or research scopes.
- `other`: any user-only judgment call not covered above.

### 5.3 Non-Interactive SSH Placement Wrapper

When `--host <alias>` is specified (anything other than `local`), `mao` wraps remote execution with:

```bash
ssh -o BatchMode=yes -o ConnectTimeout=15 -- <host> <remote-shell-command>
```

The remote command wrapper handles four non-interactive SSH hazards automatically:
1. **No password/TTY prompts & option-injection defense**: `BatchMode=yes` and `ConnectTimeout=15` fail fast on auth or network issues instead of hanging indefinitely, and host aliases are validated (rejecting leading `-`, whitespace, or control characters with `SafetyError`) before `-- <host>`.
2. **Explicit `PATH` export**: Non-interactive SSH shells often skip `~/.zshrc`, `~/.bashrc`, or Homebrew/nvm/uv init scripts. `mao` exports an explicit `PATH` (`/usr/local/bin:/opt/homebrew/bin:$HOME/.local/bin:/usr/bin:/bin` prepended to existing `$PATH`, overridable via `--env-path`) so `claude`, `agy`, `python3`, and `timeout` resolve reliably on macOS and Ubuntu.
3. **Structured environment & working directory**: Exports `MAO_*` environment variables (`MAO_STATE_DIR`, `MAO_RUN_ID`, `MAO_TASK_ID`, `MAO_DISPATCH_ID`, `MAO_TASK_DIR`, `MAO_BRIEF_PATH`, `MAO_RECEIPT_FILE`, `MAO_ADAPTER`, `MAO_HOST`, plus optional `MAO_RESULT_FILE` and `MAO_RETRY_OF`) and `cd`s into `<workdir>` (exiting `126` if missing) before starting the agent.
4. **Dual hard timeout enforcement**: Enforces `timeout_sec` on the remote host via `timeout -k 5` / `gtimeout -k 5` when available **and** in the local supervisor process, ensuring neither orphaned remote agent processes nor dead SSH tunnels outlive the deadline.

---

## 6. Deliberate Omissions

To keep `mao` auditable, portable, zero-dependency, and well-suited for headless SSH orchestration by Muse, the following capabilities are **intentionally excluded** from this architecture:

- **Desktop GUI, Electron shell, and interactive PTY scrollback**: Muse operates over non-interactive CLI/SSH channels. Plain log files, structured `--json` outputs, and SQLite records are easier to inspect, archive, and parse than terminal escape sequences.
- **Persistent background daemons, RPC servers, and cloud sync**: A long-lived daemon adds lifecycle management, port/socket security, and crash-recovery overhead. Per-worker detached supervisors coordinating through SQLite WAL give reliable concurrency with zero daemon footprint.
- **Mandatory Git worktrees**: Many dispatched tasks are pure research, document synthesis, or non-git workspace directories. Per-task fresh directories work universally across both research and coding tasks; callers remain free to point `workdir` at a git worktree when a coding task benefits from branch isolation.
- **Nested helper workers (worker-spawning-worker trees)**: Allowing headless workers to recursively spawn sub-workers complicates permission boundaries, cost/timeout budgets, and stall attribution. All dispatch decisions stay centralized in the coordinator via the task DAG.
- **Group addressing & broadcast messaging**: Point-to-point addressing (`coordinator` or a specific worker/dispatch) keeps message routing unambiguous and auditable without fan-out amplification.
- **PTY keystroke / interactive prompt injection**: Injecting keystrokes into running agents is brittle and obscures audit trails. If a worker hits a missing permission or unresolved choice, it surfaces an `escalation` or `question`, stops cleanly, and the coordinator either resolves a gate or issues a `retry_of` dispatch with updated brief/permissions.
