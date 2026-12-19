# Architecture: Orca-Aligned Headless Orchestration (`mao`)

## 1. Design Goals & Execution Model

`multi-agent-orchestrator` (`mao`) is a zero-dependency, Python 3.9+ stdlib CLI for dispatching and supervising headless local coding and research agents across macOS and Ubuntu machines.

It is built for **Muse** (or a human operator) acting as coordinator over local workspaces and non-interactive SSH hosts, running adapters for **Claude Code (`claude`)**, **Antigravity CLI (`agy`)**, **Codex CLI (`codex`, local only)**, and **`generic`** command templates (custom harnesses).

### Architectural Principles

- **Headless & SSH-first**: Every command is a short-lived CLI invocation (`./bin/mao`, `python3 -m mao`, or `mao` via editable install) with `--json` output (accepted before or after the subcommand, including structured JSON error envelopes for argparse usage errors, OS/SQLite failures, and domain errors) so coordinators can script and parse every transition cleanly.
- **Zero third-party dependencies**: Runs on stock system `python3` (3.9+) on macOS and Ubuntu with SQLite (`sqlite3`) from the Python standard library.
- **Explicit, inspectable artifacts on disk**: Each task binds to a written brief (`TASK.md`), a task directory (`task_dir`), an optional named deliverable (`result_file`), a worker log (`<dispatch_id>.log`), and a completion receipt (`<dispatch_id>.receipt.json`). Local paths are canonicalized to absolute paths at creation/launch so polls are cwd-independent; explicit IDs/slugs are validated against `[a-zA-Z0-9][a-zA-Z0-9._-]*` (no slashes or `..`).
- **Dispatch as lifecycle authority**: Every execution attempt gets an immutable dispatch ID (`<YYYY-MM-DD>-<slug>-<attempt:02d>`). Retries link via `retry_of`; stale dispatches can never settle or overwrite a task that has moved on to a newer attempt.
- **No required receipt = unverified**: A clean exit alone never proves success. Only an outcome-v2 Codex launch frozen as read-only may omit the receipt; it still requires a confirmed normal zero exit, an authenticated declaration, independent checks, and sealed coordinator acceptance. Any supplied receipt must validate. Otherwise (one-v1 and writable outcome-v2), a missing standardized completion receipt (`worker_done`) marks the dispatch `unverified`, fails the task, emits an `escalation`, and `mao` refuses to mark the task `verified`.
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
  │     └── adapter cmd (claude -p / agy -p / codex exec / generic) in <workdir>
  └── SSH placement (--host <alias>)
        └── ssh -o BatchMode=yes -o ConnectTimeout=15 -- <host> \
              "export PATH=... MAO_*=...; cd <workdir> && timeout <N> <adapter cmd>"
  │
  ├── streams stdout/stderr ──► <task_dir>/<dispatch_id>.log
  ├── tracks liveness & stalls ──► updates workers/messages in state.db
  └── on exit ──► auto-ingests the receipt from the launch manifest
                  (or marks dispatch unverified + task failed + emits escalation)
```

---

## 2. Orca Concept Mapping

`mao` adapts Orca's multi-agent orchestration primitives to a headless, CLI-driven, SSH-first runtime without a desktop app or resident daemon. See [`docs/orca-gap-analysis.md`](orca-gap-analysis.md) for the full source-level comparison against `stablyai/orca`.

| Orca Concept | MAO Equivalent | Deliberate Differences & Why |
| :--- | :--- | :--- |
| **Run** | `runs` table (`mao run create\|list\|show\|stop\|complete\|resume`), statuses `active`, `stopped`, `completed` | Lightweight SQLite session record with scheduling guards (stopped/completed runs reject new tasks/dispatches) and DAG convergence reporting (`empty` \| `active` \| `stuck_blocked` \| `all_done`) without requiring a background service. |
| **Task + DAG** | `tasks` + `task_dependencies` tables (`mao task create\|add-dep\|list\|show\|ready\|dag\|verify\|reopen\|note`), statuses `pending` → `ready` → `dispatched` → `running` → `completed` \| `failed` \| `blocked` | Explicitly binds each task to a written `brief_path` (`TASK.md`), a `task_dir`, and an optional named `result_file`, with `verification_status` (`unverified` \| `verified` \| `internal-only`). Enforces cycle rejection (`CycleError`), blocks adding deps to active/completed tasks, requires a receipt on the current dispatch for `task verify`, and guards `task reopen` against active/completed downstream dependents (`--cascade` for completed/failed dependents; demotes unstarted `ready` dependents). |
| **Dispatch, `retry-of` & Circuit Breaker** | `dispatches` table (`mao dispatch create\|list\|show\|note`), ID `<YYYY-MM-DD>-<slug>-<attempt:02d>`, `retry_of`, `failure_count`, `progress_note` | Retries reuse `task_dir` and partial `result_file` while recording `change_summary`. `--retry-of` is restricted to the task's current dispatch (`current_dispatch_id`) and checked against the current breaker head. Three consecutive infrastructure/start/timeout/unverified failures along a retry chain trip `circuit_broken` (blocking further retries until explicit `task reopen`), while explicit worker `outcome=failed` receipts do **not** advance the breaker. |
| **Worker (`start`/`read`/`stop`/`abandon`/`release`, liveness)** | `workers` table (`mao worker start\|list\|status\|read\|stop\|abandon\|release`), adapters `claude` \| `agy` \| `generic`, `host` (`local` or SSH alias), `--prompt-prefix` | Headless subprocesses launched via an atomic dispatch+worker start claim (`idx_workers_one_active_per_task`), a tracked detached supervisor (`supervisor_pid`), and optional non-interactive SSH wrapper. Separates `stop` (confirmed kill locally; terminates only the local SSH session for remote hosts, leaving remote liveness unverifiable unless confirmed), `abandon` (fencing without killing; supervisor detaches even on timeout), and `release` (refused while process is live, or while unverifiable without `--force`), projecting 3-state `liveness` (`live` \| `exited` \| `unverifiable`) and conditional `next_action`. Supports cursor-based incremental `worker read --cursor --max-bytes`. |
| **Messages (`send`/`ask`/`reply`/`check`, ack semantics)** | `messages` + `questions` tables (`mao msg send\|list\|ack\|ask\|reply\|questions`, `mao check`), kinds `worker_done`, `escalation`, `question`, `heartbeat`, `info` | SQLite-backed inbox with `thread_id`/`reply_to`, first-class Q&A threads (`pending`/`answered`/`closed`, `ask --wait/--resume`, single-answer conflict detection, auto-close on dispatch settlement), `--body-file` inputs, `--limit` + `has_more` pagination, run/recipient-scoped `check --ack`, and `mao check` liveness/stall refresh. |
| **Heartbeat, Passive Progress & Stall Supervision** | Worker `timeout_sec` (default `1800s`), `stall_timeout_sec` (default `300s`), file-growth checks + `task/dispatch note` + `heartbeat` messages | Combines passive file-growth heartbeats (skipping local `stat()` of remote SSH `result_file`), non-mailed passive `progress_note` updates (cleared on settlement), and active `heartbeat` messages (active workers only). Silence past `stall_timeout_sec` atomically claims `stalled` once and emits a deduplicated `escalation` (skipped once a dispatch is settled/receipted). |
| **Decision Gates (`gate-create`/`resolve`/`list`)** | `gates` table (`mao gate create\|list\|show\|resolve`), categories `spending`, `sending`, `deleting`, `permissions`, `direction`, `other` | CLI-recorded approval checkpoints that enforce allowed `--options`. Creating a gate refuses if an active supervised worker exists (`ConflictError`), blocks the task, fences `outcome=succeeded` receipts (`BlockedError`), and emits an `escalation`; resolving only unblocks `blocked` tasks (restoring `running`/`dispatched` if a nonterminal dispatch/worker owns the task, never overwriting an already-settled task) and rejects duplicate resolutions with `ConflictError` for strict auditability. |
| **Completion Receipt (`worker_done`)** | `receipts` table (`mao receipt record\|ingest\|show\|list\|verify`) + `worker_done` message payload (`dispatch_id`, `outcome`, `summary`, `files_changed`, `remaining_work`) | The supervisor auto-ingests the receipt from the launch path. `mao receipt record` also supports `--summary-file` and the `$MAO_DISPATCH_ID` fallback. one-v1 applies **no receipt = unverified** and auto-closes pending questions on receipt settlement. |
| **Coordinator Verification** | `mao receipt verify` + `mao task verify` (`unverified` \| `verified` \| `internal-only`) | Explicit two-step accountability separating worker completion from coordinator sign-off. A task cannot transition to `verified` without an ingested/recorded receipt on its current dispatch. |
| **Mutation Idempotency** | `mutation_receipts` table (`--request-id` + `mao request show\|list`) | Durable global `request_id` PK with `(method, payload_hash)` check makes CLI retries safe across flaky SSH or coordinator loops: identical replays return the cached JSON response with `replayed: true`, while payload mismatches fail with `ConflictError`. |

---

## 3. Core Data Model & Lifecycle

### 3.1 Run

A **Run** is a named orchestration session (`active`, `stopped`, `completed`). All tasks, dispatches, workers, messages, gates, questions, and receipts belong to a run.
- Stopping a run (`mao run stop [--stop-workers]`) marks an `active` run `stopped` (refusing already-`completed` runs with `ConflictError`); completing it (`mao run complete [--force]`) requires all tasks to be settled with no active workers/open gates unless `--force` is given; `mao run resume` returns a `stopped` run to `active` (`completed` is strictly terminal).
- **Scheduling guards**: `create_task`, `create_dispatch`, and `reopen_task` require `run["status"] == "active"` and raise `ConflictError` on `stopped` or `completed` runs.
- **Convergence**: `mao run show` reports `convergence` (`empty`, `active`, `stuck_blocked`, or `all_done`) and `all_succeeded`.

### 3.2 Task & DAG Readiness

Each **Task** points to:
- `brief_path`: the written specification file (e.g., `<task_dir>/TASK.md`), written before launch.
- `task_dir`: a dedicated directory inside the workspace holding all task inputs, logs, and outputs.
- `result_file` (optional): the named deliverable file with a structured section outline.
- `depends_on`: zero or more upstream task IDs stored in `task_dependencies`. Adding a dependency runs cycle detection (`CycleError`, exit code `4`) and rejects attaching dependencies to already `dispatched`, `running`, or `completed` tasks (`ConflictError`).

**Task Status Lifecycle**:

```text
          all deps completed & no open gates
pending ─────────────────────────────────────► ready ◄── task reopen (resets failure series)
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
                                                                timeout, abandon, or stop)
```

- **Explicit reopening (`mao task reopen [--cascade]`)**: Clears `current_dispatch_id` so the next dispatch starts a fresh failure series (`failure_count = 0`), resets verification to `unverified`, returns the task to `ready`/`pending`, and demotes any unstarted `ready` downstream dependents back to `pending` if reopening a previously `completed` task. Refused while a worker is active or a gate is open on the task, while any direct or transitive downstream dependent is in-flight (`dispatched`/`running` or has an active worker), or while any downstream dependent is already `completed` unless `--cascade` is passed (which also reopens/demotes `completed`/`failed` downstream dependents back to `pending`).
- **Verification Status** (`verification_status`): starts as `unverified`. After reviewing the receipt and deliverable, the coordinator sets it via `mao task verify` to `verified` (requires an existing receipt on the task's current dispatch — revoked pre-reopen receipts cannot satisfy verification) or `internal-only` (explicitly noting only internal consistency was checked), or leaves it `unverified`.

### 3.3 Dispatch, `retry_of` Chains, Circuit Breaker & Progress Notes

A **Dispatch** represents one concrete execution attempt of a task:
- **Deterministic human-readable ID**: `<YYYY-MM-DD>-<slug>-<attempt:02d>` (e.g., `2026-12-14-us-treasury-01`, `2026-12-14-us-treasury-02`).
- **Retry chain**: retries reference the superseded dispatch via `retry_of`, reuse the task's `task_dir` (preserving partial work in `result_file`), and capture `change_summary` explaining what changed in the brief or permissions.
- **Statuses**: `created`, `running`, `stalled`, `completed`, `failed`, `stopped`, `unverified`, `circuit_broken`. Terminal statuses (`completed`, `failed`, `stopped`, `unverified`, `circuit_broken`) are immutable (`claim_dispatch_terminal`).
- **Circuit breaker**: Consecutive infrastructure/start/timeout/unverified failures accumulate in `failure_count` along a `retry_of` chain. Explicit `--retry-of` is restricted to the task's current dispatch (`current_dispatch_id`) and always enforces the current chain head against the breaker (`ConflictError` for superseded or pre-reopen ancestors). Reaching `DEFAULT_CIRCUIT_BREAK_FAILURES = 3` transitions the dispatch to `circuit_broken` (or keeps a remote SSH `unverified` dispatch in `unverified` with `failure_count = 3` so manual `mao receipt ingest` remains possible) and blocks subsequent retries (`BlockedError`, exit code `6`) until a receipt is ingested or the coordinator runs `mao task reopen` (retiring the broken chain; explicit `--retry-of <circuit_broken>` stays refused). Explicit worker-reported `outcome="failed"` receipts do **not** advance the circuit breaker (and ingesting one onto an `unverified` dispatch rolls back the unverified increment and updates `last_failure` to the receipt summary).
- **Passive progress notes**: Workers or coordinators can record live progress via `mao task note` / `mao dispatch note` (`progress_note`, `progress_updated_at`), which refreshes worker heartbeats and recovers `stalled -> running` without emitting inbox mail. Progress notes clear automatically upon dispatch settlement.
- **Lifecycle authority**: Each task tracks its current active dispatch (`current_dispatch_id`). Late receipts from superseded/stale dispatches are rejected with `ConflictError` rather than recorded or settling the task; late terminal updates from superseded workers never overwrite the task's current state.

### 3.4 Worker Placement, Atomic Supervision, Abandon & Liveness

A **Worker** binds a concrete headless process to a dispatch:
- **Fields**: `adapter` (`claude`, `agy`, `codex` (local only), `generic`, selected via `--agent`), `host` (`local` or SSH host alias), `workdir`, optional `model`, `effort`, and `prompt_prefix`, `timeout_sec` (`--timeout`, default `1800`), `stall_timeout_sec` (`--stall-timeout`, default `300`), `pid`, `pgid`, `supervisor_pid`, `termination_reason`, and `log_file`.
- **Statuses**: `starting`, `running`, `stalled`, `exited`, `stopped`, `timed_out`, `abandoned`, `released`. Active statuses (`starting`, `running`, `stalled`) transition atomically via conditional `WHERE worker_id = ? AND status IN (...)` claims; terminal statuses never regress (only settling into `released` once the process has exited).
- **Detached supervision, atomic start/settlement, crash recovery & `--wait`**: `mao worker start` atomically creates the dispatch and registers the worker in a single `BEGIN IMMEDIATE` transaction (guarded by partial unique index `idx_workers_one_active_per_task`), writes a `0o600` transient launch spec (`O_CREAT|O_EXCL|O_NOFOLLOW`) to `0o700` `<state_dir>/specs/`, and spawns a tracked detached supervisor (`supervisor_pid`, self-recorded by the supervisor on entry) that enforces `timeout_sec`, streams output to a `0o600` (`O_NOFOLLOW`) `log_file`, updates liveness, and auto-ingests `<task_dir>/<dispatch_id>.receipt.json` (`O_NOFOLLOW`) on exit (local host). Terminal worker/dispatch/task/question/message settlement commits atomically (`settle_worker_and_dispatch`) before blocking `SIGTERM`/`SIGKILL` grace sleeps, and `reconcile_stranded_worker` idempotently finishes settlement for any terminal worker whose dispatch was left nonterminal. If spawning fails, `start_worker` settles immediately; if a supervisor dies mid-run or wedges in `starting` (including missing `supervisor_pid`), `refresh_worker` recovers after startup grace (`supervisor_crashed`/`startup_timeout`) and enforces hard `timeout_sec` on orphaned live children (ingesting any valid receipt file before claiming `timed_out`). On macOS (no `/proc`), `is_pid_alive` checks BSD `ps -o stat=` to detect unreaped zombies (`Z`). Passing `--dry-run` renders and validates the full launch command without mutating state. Passing `--wait` returns `settled` and `wait_timed_out` in JSON and exits with code `1` if the wait deadline expires before both worker and dispatch reach terminal states.
- **Dual heartbeat & stall detection**:
  - **Passive heartbeat**: Activity timestamp advances whenever `log_file` (or local `result_file` when `host == "local"`) grows or updates on disk, or when a passive progress note is recorded. Remote SSH workers never `stat()` `result_file` on the local filesystem.
  - **Active heartbeat**: Workers or wrappers may emit explicit `heartbeat` messages via `mao msg send` (applied only while the worker is active).
  - **Stall detection**: Evaluated whenever `mao check`, `mao worker status`, `mao worker list`, or `mao run show` refreshes active workers. Silence past `stall_timeout_sec` atomically claims `stalled` once (`claim_worker_stall`) and emits a deduplicated `escalation` (skipped once the dispatch is already settled or has a recorded receipt).
- **Inspection, liveness verdicts & cleanup**:
  - **3-state liveness & `next_action`**: `worker status` and `worker list` compute `liveness` (`live` | `exited` | `unverifiable`) and a conditional `next_action` CLI hint (never recommending `release` while a process is still live or unverifiable). For non-local SSH workers, `liveness` reports `exited` only on confirmed local exit evidence (`normal_exit` with non-signal exit code `< 128`, or pre-spawn local failure); `stopped`, `timed_out`, `abandoned`, `process_lost`, and signal/transport-error exits report `unverifiable`.
  - `mao worker read <worker_id|dispatch_id> [--tail 80 | --cursor <bytes> --max-bytes 65536]`: supports both tail reading and byte-offset incremental pagination (`cursor`, `next_cursor`, `truncated`, `byte_size`).
  - `mao worker stop <worker_id|dispatch_id> [--reason "..."]`: idempotently terminates an active local worker (including `starting` workers via `supervisor_pid`) without clobbering already-settled terminal statuses. For remote SSH workers, `stop` terminates only the local SSH session; remote exit is unverifiable unless confirmed on the remote host.
  - `mao worker abandon <worker_id|dispatch_id> [--reason "..."]`: fences and settles the worker (`abandoned`), dispatch (`failed`), task (`failed`), and pending questions **without** killing the OS/remote process (and the supervisor detaches without killing the child even if `timeout_sec` subsequently fires).
  - `mao worker release <worker_id|dispatch_id> [--force]`: marks a settled, non-live worker `released` (refusing if still active or if `pid_alive` is true, and requiring `--force` when `liveness` is `unverifiable`).

### 3.5 Typed Message Inbox, Q&A Threads & `check` / Ack Semantics

All coordination events flow through a typed SQLite inbox (`messages`) and first-class question threads (`questions`):
- **Kinds**: `worker_done`, `escalation`, `question`, `heartbeat`, `info`, with optional `thread_id` and `reply_to` links.
- **Addressing & file inputs**: Defaults to `recipient = "coordinator"`, or targets a specific worker/dispatch ID. Commands accept `--body-file`, `--question-file`, `--note-file`, and `--summary-file` (mutually exclusive with inline text flags) and fall back to `$MAO_RUN_ID`/`$MAO_TASK_ID`/`$MAO_DISPATCH_ID`.
- **Threaded Q&A (`msg ask` / `msg reply` / `msg questions`)**:
  - `mao msg ask` creates a `questions` row (`pending`) plus a `question` message (`thread_id = message_id`), optionally blocking with `--wait --timeout <sec>` and resuming cleanly without duplicating the question via `--resume <question_or_message_id>`.
  - `mao msg reply <question_id>` records the answer (`answered`), emits a threaded reply (`thread_id`/`reply_to`) to the asker, and acknowledges the original question message. Identical replays are idempotent (`duplicate: true`); conflicting second answers raise `ConflictError`.
  - Settling a dispatch (receipt, failure, timeout, stop, abandon) automatically closes any remaining `pending` questions (`closed`).
- **Polling & acknowledgment**:
  - `mao check` refreshes active worker liveness/stalls first, then returns unacked messages for the recipient (`coordinator` by default).
  - Excludes `heartbeat` messages by default unless `--include-heartbeats` or `--types` is supplied.
  - Supports `--ack <id>...` (validated all-or-nothing and scoped to the selected `--run` and `--to` recipient), `--auto-ack`, `--limit <N>` (returning `has_more`), and `--wait --timeout <sec>`.
  - Direct inbox operations are available via `mao msg send`, `mao msg list [--limit N]`, and `mao msg ack`.

### 3.6 Decision Gates

**Decision Gates** enforce explicit human-in-the-loop stops before risky or irreversible actions:
- **Categories**: `spending`, `sending`, `deleting`, `permissions`, `direction`, `other`.
- **Statuses**: `open`, `resolved`.
- `mao gate create`: refuses if an active supervised worker (`starting`/`running`/`stalled`) exists for the task (`ConflictError` — stop or settle the worker first), creates an `open` gate, sets the associated task's status to `blocked`, and emits an `escalation` message to `coordinator`. Attempting to launch a worker or record an `outcome="succeeded"` receipt for a task with open gates raises `BlockedError` (exit code `6`).
- `mao gate resolve`: records the chosen decision and resolution notes, marks the gate `resolved`, and if the task is still `blocked` with no other open gates remaining, restores `running`/`dispatched` when a nonterminal worker/dispatch still owns `current_dispatch_id`, or unblocks back into DAG readiness (`ready` if all upstream dependencies are `completed`, otherwise `pending`). Late resolution never overwrites a task that already settled to `completed` or `failed`, and re-resolving an already-resolved gate raises `ConflictError`.

### 3.7 one-v1 Completion Receipt & Verification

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
  1. Automatic ingestion on local worker exit from `<task_dir>/<dispatch_id>.receipt.json` (or manual trigger via `mao receipt ingest --dispatch <id> --file <path>`).
  2. Explicit coordinator/worker recording via `mao receipt record` (supporting `--summary-file`, `--request-id`, `$MAO_DISPATCH_ID` fallback, and `--write-file`).
- **Enforcement**:
  - Recording/ingesting a receipt emits a `worker_done` message to `coordinator`, clears passive `progress_note`, closes pending questions on that dispatch, and — if the dispatch is still the task's active, non-fenced dispatch (active or `unverified`, never `abandoned`/`stopped`/`timed_out`/`failed`/`circuit_broken` except legacy remote normal-exit `circuit_broken`, and with no open gates for `outcome="succeeded"`) — transitions the dispatch/task (`succeeded` → `completed`, `failed` → `failed`) and unlocks downstream DAG dependents when `completed`. Late receipts on superseded/stale dispatches are rejected with `ConflictError`.
  - **No receipt = unverified**: If a worker process exits without a valid receipt file or recorded receipt, `mao` marks the dispatch `unverified` (or `circuit_broken` on the 3rd consecutive failure on local hosts; remote SSH workers remain `unverified` at 3 failures so manual `mao receipt ingest` is not locked out, while retries stay blocked until receipt ingestion or `mao task reopen`), marks the active task `failed`, and emits an `escalation` message.
  - `mao receipt verify <dispatch_id> [--status verified|internal-only|unverified]` and `mao task verify <task_id> [--status verified|internal-only|unverified]` record coordinator sign-off; `mao` refuses to mark a task `verified` unless a completion receipt exists on its current dispatch.

### 3.8 Mutation Idempotency (`--request-id`)

Key mutating CLI commands (`run create`, `task create`, `dispatch create`, `worker start`, `gate create`, `msg send`, `msg ask`, `receipt record`) accept `--request-id <id>`:
- Stores `(request_id, method, payload_hash, state, response_json)` in `mutation_receipts` keyed by a single global `request_id` primary key (callers running overlapping runs should use unique or run-prefixed keys). Pure SQLite mutations commit atomically with their completed receipt in a single transaction; `worker start` checkpoints worker registration and completes the receipt immediately after spawn (before `--wait`), so interrupting `--wait` or retrying over SSH replays safely without launching duplicate workers.
- Repeating a completed request with the exact same method and input payload returns the stored JSON result with `"replayed": true` without creating duplicate runs, tasks, dispatches, workers, or messages.
- Reusing a `request_id` with a different method or payload raises `ConflictError` (`reason: "request_mismatch"`, exit code `5`).
- Inspectable via `mao request show <request_id>` and `mao request list [--limit N]`.

### 3.9 Structured Domain Errors & Exit Codes

Defined in `mao/errors.py` (emitted as structured JSON when `--json` is passed):

| Exception | Error Code | Exit Code | Meaning |
| :--- | :--- | :---: | :--- |
| `MaoError` | `mao_error` | `1` | Generic runtime or state error |
| `ValidationError` | `validation_error` | `2` | Invalid arguments, enum values, or receipt payload |
| `NotFoundError` | `not_found` | `3` | Unknown run, task, dispatch, worker, gate, message, or receipt |
| `CycleError` | `dag_cycle` | `4` | Task dependency would introduce a cycle in the DAG |
| `ConflictError` | `conflict` | `5` | Invalid state transition or stale dispatch conflict |
| `BlockedError` | `blocked` | `6` | Operation blocked by open gate or unsatisfied DAG dependencies |
| `SafetyError` | `safety_violation` | `7` | Disallowed permission escalation (e.g., `bypassPermissions` without explicit opt-in) or unsafe state-dir permissions |

In `--json` mode, CLI usage errors (`argparse`) also emit structured JSON on stderr (`code: "usage_error"`, exit `2`), and unexpected runtime failures emit `code: "io_error"` (`OSError`), `code: "database_error"` (`sqlite3.Error`), or `code: "internal_error"` (other exceptions) with exit code `1` (pass `--debug` to re-raise full tracebacks). `mao worker start --wait` emits the full JSON payload on stdout and exits `1` with `"wait_timed_out": true` / `"settled": false` if the wait deadline expires before settlement.

---

### 3.10 outcome-v2 Settlement

`dispatch one --protocol outcome-v2` is the local convenience entry point advertised by `one-v2`. It creates a private task directory, writes `TASK.md`, registers the workspace, and uses the selected TaskSpec template (`report` by default). The one-v1 default is advertised by `one-v1`. The lower-level v2 entry points, `dispatch create` and `worker start`, take an explicit workspace and TaskSpec version.

At creation, the dispatch binds its protocol, canonical TaskSpec hash and version, brief hash, workspace identity and generation, and upstream snapshot. Worker launch binds the adapter manifest. A receipt and a declaration are token-bound worker claims. A coordinator can ingest `<dispatch_id>.outcome.json` from the local workspace after confirmed worker exit. Workers with CLI and state access can use `outcome declare` directly. The receipt and declaration files are excluded from artifact collection.

Writable local Codex, Claude, and agy launches get the registered workspace and a fresh `<state_dir>/protocols/<dispatch_id>/` directory for the receipt. MAO creates the directory with mode `0700` and records the receipt path in the frozen launch manifest for supervisor ingestion and recovery. The task directory locates the task brief and does not grant any extra write access. Default supervisor logs go to `<state_dir>/logs/`. Codex's `-o` writes the final message to a separate file in coordinator-managed `specs/`. Codex workspace-write also disables its implicit `/tmp` and `$TMPDIR` write roots for v2. Use the launch output's `receipt_file` for manual inspection or ingestion, including for previously frozen launches.

1. `outcome observe` collects required artifacts from the frozen workspace. Local implementations cover file inventories, Git diffs, and structured JSON. Supported workspaces have a pre-claim baseline. The coding profile uses `git_worktree`. `outcome merge-check` previews candidate Git deliveries. `outcome integrate` rechecks a clean preview against the same target and order and returns the gate result without updating the target ref.
2. An independent coordinator records a verdict for each required check using `outcome review` and the current `subject_digest`. Changing observations, declarations, or effect disposition can change the subject. Collector drift is checked again at acceptance.
3. `dispatch finish --seal` accepts the current generation after confirmed normal zero exit, an authenticated declaration, successful observations, passing required reviews, unchanged upstream state, resolved gates, and conclusive effect disposition. With a frozen Codex `read-only` launch, the coordinator can record the declaration from the final report and the seal can bind an absent receipt. Other launches require a succeeded token-bound receipt. Any supplied receipt must pass the usual verification. Settlement seals the outcome, completes the dispatch and task, releases the worker and claim, and recomputes DAG readiness in one transaction.

The CLI attempts single-task run completion after settlement. Both calls share the CLI's outer SQLite transaction. A run-completion conflict is handled by committing acceptance with `run_completed: false`. After resolving the blocker, replay `dispatch finish` with the same seal and notes, or call `run complete`. An unexpected exception rolls back the outer transaction. The direct `finish_outcome_dispatch` store API settles the dispatch and leaves run completion to its caller.

Worker exit moves the dispatch to `unverified` while coordinator settlement remains pending. A partial outcome requires rejection and a new attempt. `dispatch reject` preserves the evidence and enables worker release after confirmed exit. `workspace release` retires the worker and advances the workspace generation after managed effects are reconciled.

The static registry exposed by `outcome providers` lists the implemented local workspace providers, collectors, check types, launcher descriptors, effect executors, and effect readback. `task profile list` and `task profile render` use packaged JSON templates for `report`, `coding`, `batch`, `review`, `ops`, `comms`, `media`, and `long-running`. A template declares workspace kind and access, outcomes, checks, and policy defaults. Runtime paths and workspace registrations come from the caller. New TaskSpec versions and offline plan inputs with a profile label must name a built-in template and meet its minimum workspace, outcome, review, and risk requirements. Existing versions with a custom profile label can still be replayed as-is or selected for a retry. To edit or plan with a custom TaskSpec, remove its `profile` field from the JSON and keep its `family` and explicit contract. Save edits as a new TaskSpec version.

#### Effects and readback

An effect intent binds the effect definition, target, action, risk, parameters, and idempotency key to the dispatch. A live worker can propose an intent with its dispatch token when it already has authorized state access. The coordinator can also record the intent while the worker runs. The effect gate allows the worker to start and blocks effect invocation until coordinator approval. `effect execute` records an in-flight event before calling the provider, then records the response or uncertainty. `effect readback` observes provider state independently. `effect reconcile` uses that evidence to settle applied or unapplied disposition. An unknown or in-flight effect blocks acceptance and can fence a retry. Compensation requires a separate frozen effect and its own gate. Confirmed application and compensation remain recorded on their original dispatches. A later attempt can apply the compensated forward effect again with a new intent, gate, and key.

A worker-reported unmediated write records an unknown disposition with no broker readback. The coordinator can reject the dispatch and release its local workspace after confirmed exit and resolution of managed effects. The unmediated record continues to fence retries of that task. Resolving the external state requires an independent investigation and a separately authorized task if further work is needed.

The default broker supplies a local mock, numeric-loopback HTTP, and a fixed Linux Bubblewrap fixture command when its sandbox is available. Python callers can supply a configured broker. Credential references resolve at provider call time. `remote_host` and `container` are workspace schema kinds awaiting built-in implementations.

#### Routing and shadow comparisons

For v2, `evidence record` attributes a dispatch to a routing unit and dimension in its frozen family. A frozen TaskSpec needs at least one required independent check for either a positive or a negative sample. A failed required review remains evidence against that attempt even after acceptance. A rejection counts against quality only when no other cause explains it. Operational failures and contract violations are classified separately. Truncation counts against delivery. An accepted `finish` supplies a positive sample for an eligible attempt with no observed failures. A dispatch contributes at most one decision per applicable denominator. Quality uses first attempts. Delivery also applies the deadline using the worker exit time. Compliance reports recorded contract violations separately. Worker receipts, declarations, and final reports are claims and provide no routing votes. The one-v1 evidence and probe workflow uses its existing sources.

An offline plan can take a `task_spec` object alongside normal routing requirements. The plan reports the dispatch protocol, canonical spec hash, family, profile, check declarations, and effect summaries. Provider parameters are represented by the spec hash. A `frozen` plan still has `PICK: null`. `shadow record` compares the planned spec against the linked dispatch's frozen spec. New shadow outcomes for linked v2 dispatches follow the settlement (`verified` when accepted, `refuted` when rejected).

## 4. State Persistence Schema & Layout

### 4.1 SQLite Configuration & Migrations

State is stored in `<state_dir>/state.db` at schema v15 with the following SQLite settings and migration rules.
- `PRAGMA journal_mode = WAL;` — concurrent reader/writer safety across CLI invocations and detached worker supervisors.
- `PRAGMA synchronous = NORMAL;` and `PRAGMA temp_store = MEMORY;` — safe WAL durability without excessive fsync overhead.
- `PRAGMA foreign_keys = ON;` — referential integrity across all tables.
- `PRAGMA busy_timeout = 5000;` — 5-second lock wait to prevent transient `SQLITE_BUSY` failures during concurrent supervisor updates and `mao check` polls.
- **Transactional migrations.** Supported legacy databases upgrade inside `BEGIN IMMEDIATE`, with schema, safety-index, and foreign-key validation before the version advances. The v11 upgrade retains existing dispatches as one-v1 and preserves their worker, receipt, and routing records. v12 introduced the outcome-v2 state, with later migrations adding launch manifests, collector baselines, and the effect execution ledger. Duplicate active-worker rows can block old upgrades. Inspect them with `mao db recover-upgrade --dry-run`. Read-only previews such as `mao probe plan` without `--reserve` use an existing database in query-only mode.
- **Filesystem & symlink hardening**: On POSIX, `state_dir` and `<state_dir>/specs/` are created/tightened to `0o700` (group/world-writable directories owned by another UID are rejected with `SafetyError`), while `state.db`/`-wal`/`-shm`, transient spec JSON files (`O_CREAT|O_EXCL|O_NOFOLLOW`), worker logs (`O_NOFOLLOW`), and CLI-written receipts (`O_NOFOLLOW`) are restricted to `0o600`. Spec, log, and receipt opens verify `S_ISREG` and refuse symlinks (`ELOOP`) rather than following targets outside the task/state directory. Existing `task_dir` permissions are left untouched.

### 4.2 Tables & Constraints

The database also holds routing, contract, probe, and worktree tables, plus the outcome-v2 TaskSpecs, workspace claims and baselines, outcomes, observations, reviews, settlements, and effect intents and events. Shadow comparisons store the optional v2 plan and actual dispatch metadata in their existing JSON payload. See [general routing](general-routing.md) for the legacy routing tables.

Core orchestration tables

| Table | Primary Key & Foreign Keys | Core Columns & Constraints |
| :--- | :--- | :--- |
| **`runs`** | `run_id` (PK) | `name`, `objective`, `status` `CHECK IN ('active','stopped','completed')`, `metadata_json`, `created_at`, `updated_at` |
| **`tasks`** | `task_id` (PK), `run_id` → `runs(run_id)`, `UNIQUE(run_id, slug)` | `slug`, `title`, `brief_path`, `task_dir`, `result_file`, `status` `CHECK IN ('pending','ready','dispatched','running','completed','failed','blocked')`, `pre_block_status`, `current_dispatch_id`, `verification_status` `CHECK IN ('unverified','verified','internal-only')`, `verification_notes`, `created_at`, `updated_at` |
| **`task_dependencies`** | `(task_id, depends_on_task_id)` (PK), both → `tasks(task_id)` | Self-dependencies and transitive cycles rejected before insert via DFS (`CycleError`) |
| **`dispatches`** | `dispatch_id` (PK, `<YYYY-MM-DD>-<slug>-<attempt:02d>`), `run_id` → `runs(run_id)`, `task_id` → `tasks(task_id)`, `retry_of` → `dispatches(dispatch_id)` | `attempt` (`CHECK(attempt >= 1)`), `change_summary`, `task_dir`, `brief_path`, `status` `CHECK IN ('created','running','completed','failed','stopped','stalled','unverified','circuit_broken')`, `failure_count` (`CHECK(failure_count >= 0)`), `last_failure`, `progress_note`, `progress_updated_at`, `created_at`, `started_at`, `ended_at` |
| **`workers`** | `worker_id` (PK), `dispatch_id` (`UNIQUE`) → `dispatches(dispatch_id)`, `run_id` → `runs(run_id)`, `task_id` → `tasks(task_id)`, partial `UNIQUE(task_id)` (`idx_workers_one_active_per_task`) while `status IN ('starting','running','stalled')` | `adapter` `CHECK IN ('claude','agy','codex','generic')`, `host` (default `'local'`), `workdir`, `model`, `effort`, `permission_mode`, `allowed_tools_json`, `disallowed_tools_json`, `skip_permissions`, `timeout_sec` (`CHECK(timeout_sec > 0)`), `stall_timeout_sec` (`CHECK(stall_timeout_sec > 0)`), `command_json`, `prompt_prefix`, `pid`, `pgid`, `supervisor_pid`, `log_file`, `result_file`, `status` `CHECK IN ('starting','running','exited','stopped','timed_out','stalled','abandoned','released')`, `termination_reason`, `exit_code`, `stalled_alerted`, `last_heartbeat_at`, `last_log_size`, `last_result_size`, `started_at`, `ended_at`, `released_at`, `created_at` |
| **`messages`** | `seq` (`INTEGER PRIMARY KEY AUTOINCREMENT`), `message_id` (`UNIQUE`), `run_id` → `runs(run_id)`, optional `task_id`/`dispatch_id` FKs | `sender`, `recipient` (default `'coordinator'`), `kind` `CHECK IN ('worker_done','escalation','question','heartbeat','info')`, `subject`, `body`, `payload_json`, `thread_id`, `reply_to`, `created_at`, `acked_at`, `acked_by` |
| **`questions`** | `question_id` (PK), `message_id` (`UNIQUE`) → `messages(message_id)`, `run_id` → `runs(run_id)`, optional `task_id`/`dispatch_id` FKs | `asker`, `recipient`, `question`, `options_json`, `status` `CHECK IN ('pending','answered','closed')`, `answer_message_id`, `answer_body`, `answered_by`, `created_at`, `answered_at`, `closed_at` |
| **`gates`** | `gate_id` (PK), `run_id` → `runs(run_id)`, `task_id` → `tasks(task_id)` | `category` `CHECK IN ('spending','sending','deleting','permissions','direction','other')`, `question`, `options_json`, `status` `CHECK IN ('open','resolved')`, `resolution`, `resolved_by`, `resolution_notes`, `created_at`, `resolved_at` |
| **`receipts`** | `receipt_id` (PK), `dispatch_id` (`UNIQUE`) → `dispatches(dispatch_id)`, `run_id` → `runs(run_id)`, `task_id` → `tasks(task_id)` | `outcome` `CHECK IN ('succeeded','failed')`, `summary`, `files_changed_json`, `remaining_work`, `verification_status` `CHECK IN ('unverified','verified','internal-only')`, `verification_notes`, `created_at`, `verified_at` |
| **`mutation_receipts`** | `request_id` (PK) | `method`, `payload_hash`, `state` `CHECK IN ('pending','completed')`, `response_json`, `created_at`, `updated_at` |

### 4.3 Directory Layout & `.gitignore` Policy

Runtime state is separated from task deliverables:

```text
<repo-or-workdir>/
├── .gitignore                        # Ignores .mao/ so runtime DBs are never committed
├── .mao/                             # Default state_dir (overridable via --state-dir or $MAO_STATE_DIR)
│   ├── state.db                      # Primary SQLite database (WAL mode)
│   ├── state.db-wal                  # SQLite write-ahead log
│   ├── state.db-shm                  # SQLite shared-memory index
│   ├── specs/                        # Transient supervisor launch specs and Codex final messages
│   ├── logs/                         # Default supervisor logs for writable local outcome-v2
│   └── protocols/<dispatch_id>/       # Private outcome-v2 receipt directory per dispatch
└── <workspace>/<task-slug>/          # Per-task fresh directory on local or remote machine
    ├── TASK.md                       # Written task brief (created before launch)
    ├── result.md                     # Named deliverable written skeleton-first
    ├── <dispatch_id>.log             # Default local one-v1 worker log
    └── <dispatch_id>.receipt.json    # one-v1 completion receipt (auto-ingested)
```

`.gitignore` explicitly ignores `.mao/` along with Python bytecode and build artifacts so orchestration state never leaks into version control.

---

## 5. Agent Adapters & Safety Model

### 5.1 Adapter Command Templates & Least-Privilege Defaults

| Adapter | Base Invocation | Safe Defaults | Optional Parameters | Skip-Permissions Policy |
| :--- | :--- | :--- | :--- | :--- |
| **`claude`** | `claude -p` | `--permission-mode dontAsk`, `--allowedTools Read,Glob,Grep,Edit,Write`, `--disallowedTools Bash,AskUserQuestion,NotebookEdit` (unless `--allow-interactive-tools` or explicit grant), `--add-dir <task_dir>`, `--no-session-persistence` | `--model`, `--effort`, `--permission-mode`, `--allowed-tools`, `--disallowed-tools`, `--allow-interactive-tools` (omits `--disallowedTools`; under default `dontAsk`, unlisted tools like `Bash` still require `--allowed-tools` or a looser `--permission-mode`), `--prompt-prefix`, `--binary` | `--dangerously-skip-permissions` is **never** added unless the coordinator explicitly passes `--dangerously-skip-permissions`. Passing `--permission-mode bypassPermissions` without `--dangerously-skip-permissions` is rejected with `SafetyError` (exit code `7`). |
| **`agy`** | `agy -p` | `--mode accept-edits`, `--sandbox` (enforces terminal restrictions), `--print-timeout <N>s`, `--add-dir <task_dir>` | `--model`, `--effort`, `--permission-mode` (`plan`\|`accept-edits`\|`auto`), `--prompt-prefix`, `--binary` | `--dangerously-skip-permissions` is **only** passed when explicitly requested by the coordinator (`bypassPermissions` without it raises `SafetyError`; with it, maps cleanly to `--mode accept-edits --dangerously-skip-permissions`). |
| **`codex`** | Local `codex exec` | Typed `workspace-write` or `read-only` sandbox, JSONL logging, separate final-message file | `--model`, `--effort`, `--binary`, `--sandbox` | Permission bypass and raw command passthrough are rejected. |
| **`generic`** | Custom executable/script template (`--cmd` or tokens after `--`) | Substitutes `{brief}`, `{dispatch_id}`, `{task_id}`, `{task_dir}`, `{result_file}`, `{receipt_file}`, `{prompt}` placeholders and injects `MAO_*` env vars | Any adapter-specific flags in the command template plus `--prompt-prefix` (prepended to `{prompt}`) | Never auto-injects skip flags; template tokens are scanned via word-boundary regex for `--dangerously-skip-permissions` (including inside `sh -c "..."` and `=true` forms) without explicit `--dangerously-skip-permissions` (`SafetyError`). This scan is a typo guardrail, **not** a sandbox boundary, since `generic` runs arbitrary coordinator-supplied commands. |

**Prompt prefixing (`--prompt-prefix`)**: Single-line prefixes (such as `/boost` or `/spawn`) are prepended with a single space (`"<prefix> <prompt>"`) so slash commands remain the literal first token on line 1; multi-line prefixes are separated by a blank line (`"<prefix>\n\n<prompt>"`). Blank/whitespace-only or NUL-containing prefixes are rejected with `ValidationError`. The chosen prefix is recorded on the worker row (`workers.prompt_prefix`) for auditability.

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
4. **Dual hard timeout enforcement**: Enforces `timeout_sec` on the remote host via `timeout -k 5`, `gtimeout -k 5`, or a zero-dependency `python3` process-group timeout fallback (logging a clear warning if none of the three is available on the remote host) **and** in the local supervisor process. Killing or losing the local SSH process does not confirm remote exit, so remote `stopped`/`timed_out`/`process_lost` workers report `liveness="unverifiable"` rather than `"exited"`.

---

## 6. Deliberate Omissions

To keep `mao` auditable, portable, zero-dependency, and well-suited for headless SSH orchestration by Muse, the following capabilities are **intentionally excluded** from this architecture:

- **Desktop GUI, Electron shell, and interactive PTY scrollback**: Muse operates over non-interactive CLI/SSH channels. Plain log files, structured `--json` outputs, and SQLite records are easier to inspect, archive, and parse than terminal escape sequences.
- **Persistent background daemons, RPC servers, and cloud sync**: A long-lived daemon adds lifecycle management, port/socket security, and crash-recovery overhead. Per-worker detached supervisors coordinating through SQLite WAL give reliable concurrency with zero daemon footprint.
- **Mandatory Git worktrees**: Many dispatched tasks are pure research, document synthesis, or non-git workspace directories. Per-task fresh directories work universally across both research and coding tasks; callers remain free to point `workdir` at a git worktree when a coding task benefits from branch isolation.
- **Nested helper workers (worker-spawning-worker trees)**: Allowing headless workers to recursively spawn sub-workers complicates permission boundaries, cost/timeout budgets, and stall attribution. All dispatch decisions stay centralized in the coordinator via the task DAG.
- **Group addressing & broadcast messaging**: Point-to-point addressing (`coordinator` or a specific worker/dispatch) keeps message routing unambiguous and auditable without fan-out amplification.
- **PTY keystroke / interactive prompt injection**: Injecting keystrokes into running agents is brittle and obscures audit trails. If a worker hits a missing permission or unresolved choice, it surfaces an `escalation` or `question`, stops cleanly, and the coordinator either resolves a gate or issues a `retry_of` dispatch with updated brief/permissions.
