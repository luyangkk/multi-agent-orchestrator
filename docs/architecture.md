# Architecture: Orca-Aligned Headless Orchestration (`mao`)

## 1. Design Goals & Execution Model

`multi-agent-orchestrator` (`mao`) is a zero-dependency, Python 3.9+ stdlib CLI for dispatching and supervising headless local coding and research agents across macOS and Ubuntu machines.

It is built for **Muse** or a human coordinator. MAO supervises **Claude Code (`claude`)**, **Antigravity CLI (`agy`)**, and **Codex CLI (`codex`)** on the local machine or on a managed SSH report execution host. Local launches also support **`generic`** command templates for custom harnesses.

### Architectural Principles

- **Headless & SSH-first**: Every command is a short-lived CLI invocation (`./bin/mao`, `python3 -m mao`, or `mao` via editable install) with `--json` output (accepted before or after the subcommand, including structured JSON error envelopes for argparse usage errors, OS/SQLite failures, and domain errors) so coordinators can script and parse every transition cleanly.
- **Zero third-party dependencies**: Runs on stock system `python3` (3.9+) on macOS and Ubuntu with SQLite (`sqlite3`) from the Python standard library.
- **Explicit, inspectable artifacts on disk**: Each task binds to a written brief (`TASK.md`), a task directory (`task_dir`), an optional named deliverable (`result_file`), a worker log (`<dispatch_id>.log`), and a completion receipt (`<dispatch_id>.receipt.json`). Local paths are canonicalized to absolute paths at creation/launch so polls are cwd-independent; explicit IDs/slugs are validated against `[a-zA-Z0-9][a-zA-Z0-9._-]*` (no slashes or `..`).
- **Dispatch as lifecycle authority**: Every execution attempt gets an immutable dispatch ID (`<YYYY-MM-DD>-<slug>-<attempt:02d>`). Retries link via `retry_of`; stale dispatches can never settle or overwrite a task that has moved on to a newer attempt.
- **Sealed acceptance**. A dispatch requires a frozen TaskSpec, a registered workspace, independently observed deliverables and reviews, and the current candidate seal. The supervisor records process exit and can ingest a token-bound receipt. A frozen read-only Codex launch may omit the receipt.

- **Safety by default**: Least-privilege tool grants, interactive/shell tools disabled unless explicitly granted, hard timeouts, passive + active stall detection, and explicit decision gates for high-impact actions.

### Execution Topology

The coordinator records dispatches and launches them through MAO. A detached supervisor on the execution host owns each worker, its process group, log, and workspace. For managed SSH reports, the coordinator persists the remote association before it sends the request. The execution host runs the same local lifecycle and returns linked evidence and settlement. The coordinator projects the resulting settlement into its own DAG.

---

## 2. Orca Concept Mapping

`mao` adapts Orca's multi-agent orchestration primitives to a headless, CLI-driven, SSH-first runtime without a desktop app or resident daemon..

| Orca Concept | MAO Equivalent | Deliberate Differences & Why |
| :--- | :--- | :--- |
| **Run** | `runs` table (`mao run create\|list\|show\|stop\|complete\|resume`), statuses `active`, `stopped`, `completed` | Lightweight SQLite session record with scheduling guards (stopped/completed runs reject new tasks/dispatches) and DAG convergence reporting (`empty` \| `active` \| `stuck_blocked` \| `all_done`) without requiring a background service. |
| **Task + DAG** | `tasks`, `task_dependencies`, and `task_specs` | Immutable TaskSpec versions describe outcomes and checks. A dependent becomes ready after the current upstream dispatch is sealed. |
| **Dispatch and retry** | `dispatches`, `retry_of`, and `outcome_settlements` | Each attempt freezes the spec, brief, workspace generation, and upstream snapshot. Rejection after repeated operational failures can trip the circuit breaker. |
| **Worker** | `workers` and the detached supervisor | An atomic worker claim and local supervisor prevent duplicate starts and manage process-group liveness, timeouts, logs, and exit confirmation. Managed SSH uses the executor’s supervisor. |
| **Messages (`send`/`ask`/`reply`/`check`, ack semantics)** | `messages` + `questions` tables (`mao msg send\|list\|ack\|ask\|reply\|questions`, `mao check`), kinds `worker_done`, `escalation`, `question`, `heartbeat`, `info` | SQLite-backed inbox with `thread_id`/`reply_to`, first-class Q&A threads (`pending`/`answered`/`closed`, `ask --wait/--resume`, single-answer conflict detection, auto-close on dispatch settlement), `--body-file` inputs, `--limit` + `has_more` pagination, run/recipient-scoped `check --ack`, and `mao check` liveness/stall refresh. |
| **Heartbeat and stall supervision** | Worker timeouts, file growth, and explicit progress | Silence can mark an active worker stalled and emit one escalation. A receipt does not change stall supervision. |
| **Decision gates** | `gates` and the coordinator inbox | Open gates block execution or settlement. Resolving a gate reevaluates readiness against upstream state. |
| **Completion receipt** | `receipts` and `mao receipt record\|ingest\|show\|list` | A token-bound worker claim recorded from the frozen launch path. |
| **Coordinator verification** | `outcome observe`, `outcome review`, and `dispatch finish` | Acceptance seals observed deliverables and their required reviews against the current attempt. |
| **Mutation Idempotency** | `mutation_receipts` table (`--request-id` + `mao request show\|list`) | Durable global `request_id` PK with `(method, payload_hash)` check makes CLI retries safe across flaky SSH or coordinator loops: identical replays return the cached JSON response with `replayed: true`, while payload mismatches fail with `ConflictError`. |

---

## 3. Core Data Model & Lifecycle

### 3.1 Run

A **Run** is a named orchestration session (`active`, `stopped`, `completed`). All tasks, dispatches, workers, messages, gates, questions, and receipts belong to a run.
- Stopping a run (`mao run stop [--stop-workers]`) marks an `active` run `stopped` (refusing already-`completed` runs with `ConflictError`); completion requires all active workers and workspace claims to settle. The `--force` option can override unfinished tasks and open gates; `mao run resume` returns a `stopped` run to `active` (`completed` is strictly terminal).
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
          upstream sealed & no open gates
pending ─────────────────────────────────────► ready ◄── task reopen (resets failure series)
   ▲                                             │
   │ gate resolved (deps incomplete)             │ dispatch created / worker started
   │                                             ▼
blocked ◄── gate created (from any active) ── dispatched ──► running
   │                                                           │
   │ gate resolved (all deps completed)             ┌──────────┴──────────┐
   └──────────────────────────────────────────► ready                     │
                                                                          ▼
                                                     completed (sealed acceptance)
                                                     failed    (coordinator rejection)
```

- **Explicit reopening (`mao task reopen [--cascade]`)**: Clears `current_dispatch_id` so the next dispatch starts a fresh failure series (`failure_count = 0`), resets verification to `unverified`, returns the task to `ready`/`pending`, and demotes any unstarted `ready` downstream dependents back to `pending` if reopening a previously `completed` task. Refused while a worker is active or a gate is open on the task, while any direct or transitive downstream dependent is in-flight (`dispatched`/`running` or has an active worker), or while any downstream dependent is already `completed` unless `--cascade` is passed (which also reopens/demotes `completed`/`failed` downstream dependents back to `pending`).
- **Verification status**. A task starts unverified. Sealed acceptance marks it verified against its current dispatch.

### 3.3 Attempts and recovery

Retry a rejected attempt with `--retry-of` set to the current attempt. Confirm worker exit and release the rejected workspace claim before starting again. Claims fence concurrent writes through stop, abandon, reconciliation, and retries. Three consecutive operational failures can trip the circuit breaker. After fixing the cause, `task reopen` starts a fresh series.

### 3.4 Worker supervision

A detached supervisor starts the worker under an atomic single-worker claim. Track terminal status and physical process exit separately. Worker status reports liveness and a next action. Use `worker read --cursor` to read a local log incrementally. `worker stop` terminates the process group and `worker abandon` fences a local attempt while preserving the running process for inspection. Release requires exit confirmation and acceptance or rejection.

The supervisor and coordinator refresh can observe log or deliverable activity, passive progress notes, and active heartbeat messages. They can claim a stall once when an active worker becomes silent.

### 3.5 Messages and questions

The inbox carries progress, escalations, and routed questions. Questions can be resumed by ID, explicitly answered, or closed by lifecycle settlement. `mao check` scopes acknowledgement to the selected run and recipient.

### 3.6 Decision gates

The coordinator creates an explicit gate before a task proceeds. A TaskSpec effect can also create an approval gate for the exact proposed action. Resolving a gate records the decision and restores the task's applicable state.

### 3.7 Worker claims

The receipt records the dispatch ID, launch token, worker-reported outcome, summary, changed files, and remaining work. It is auto-ingested from the frozen launch path on eligible local exits. Coordinate readback separately using `outcome ingest`, `outcome observe`, and `outcome review`. Only `dispatch finish` seals acceptance and propagates DAG readiness.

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

### 3.10 Outcome Settlement

Every dispatch uses frozen TaskSpec and outcome settlement. `dispatch create` freezes a saved TaskSpec and its registered workspace. `worker start` launches against a saved TaskSpec and registered workspace (or reuses an existing prepared dispatch via `--dispatch-id`). Starting an existing dispatch uses its recorded version and workspace.

At creation, the dispatch binds its canonical TaskSpec hash and version, brief hash, workspace identity and generation, and upstream snapshot. Worker launch binds the adapter manifest. A receipt and a declaration are token-bound worker claims. A coordinator can ingest `<dispatch_id>.outcome.json` from the local workspace after confirmed worker exit. Workers with CLI and state access can use `outcome declare` directly. The receipt and declaration files are excluded from artifact collection.

Writable local Codex, Claude, and agy launches get the registered workspace and a fresh `<state_dir>/protocols/<dispatch_id>/` directory for the receipt. MAO creates the directory with mode `0700` and records the receipt path in the frozen launch manifest for supervisor ingestion and recovery. The task directory locates the task brief and does not grant any extra write access. Default supervisor logs go to `<state_dir>/logs/`. Codex launches synthesize a private per-dispatch `CODEX_HOME` under `<state_dir>/codex-homes/<dispatch_id>/` (mode `0700`) containing only whitelisted connection/provider keys from the caller's source `CODEX_HOME/config.toml` (plus an `auth.json` symlink if present) along with `mcp_servers = {}`, the configured `web_search` mode (default `disabled`), and untrusted project status for `workdir`; the supervisor removes it once worker exit is confirmed. Codex's `-o` writes the final message to a separate file in coordinator-managed `specs/`. Codex workspace-write also disables its implicit `/tmp` and `$TMPDIR` write roots. Use the launch output's `receipt_file` for manual inspection or ingestion, including for previously frozen launches.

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

`evidence record` attributes a dispatch to a routing unit and dimension in its frozen family. A frozen TaskSpec needs at least one required independent check for either a positive or a negative sample. A failed required review remains evidence against that attempt even after acceptance. A rejection counts against quality only when no other cause explains it. Operational failures and contract violations are classified separately. Truncation counts against delivery. An accepted `finish` supplies a positive sample for an eligible attempt with no observed failures. A dispatch contributes at most one decision per applicable denominator. Quality uses first attempts. Delivery also applies the deadline using the worker exit time. Compliance reports recorded contract violations separately. Worker receipts, declarations, and final reports are claims and provide no routing votes.

An offline plan can take a `task_spec` object alongside normal routing requirements. The plan reports the canonical spec hash, family, profile, check declarations, and effect summaries. Provider parameters are represented by the spec hash. A `frozen` plan still has `PICK: null`. `shadow record` compares the planned spec against the linked dispatch's frozen spec. New shadow outcomes for linked dispatches follow the settlement (`verified` when accepted, `refuted` when rejected).

## 4. State Persistence Schema & Layout

### 4.1 SQLite Configuration & Migrations

State is stored in `<state_dir>/state.db` at schema v16 with the following SQLite settings and migration rules.
- `PRAGMA journal_mode = WAL;` — concurrent reader/writer safety across CLI invocations and detached worker supervisors.
- `PRAGMA synchronous = NORMAL;` and `PRAGMA temp_store = MEMORY;` — safe WAL durability without excessive fsync overhead.
- `PRAGMA foreign_keys = ON;` — referential integrity across all tables.
- `PRAGMA busy_timeout = 5000;` — 5-second lock wait to prevent transient `SQLITE_BUSY` failures during concurrent supervisor updates and `mao check` polls.
- **Transactional migrations.** Schema v12–v15 outcome databases upgrade to v16 inside `BEGIN IMMEDIATE`, rebuilding `dispatches` without the legacy `protocol` column and enforcing non-null binding columns with schema, safety-index, and foreign-key validation before the version advances. Legacy pre-v12 or `one-v1` state directories are refused on open and require a new `--state-dir`. Duplicate active-worker rows on v12+ upgrades can be inspected with `mao db recover-upgrade --dry-run`. Read-only previews such as `mao probe plan` without `--reserve` use an existing database in query-only mode.
- **Filesystem & symlink hardening**: On POSIX, `state_dir` and `<state_dir>/specs/` are created/tightened to `0o700` (group/world-writable directories owned by another UID are rejected with `SafetyError`), while `state.db`/`-wal`/`-shm`, transient spec JSON files (`O_CREAT|O_EXCL|O_NOFOLLOW`), worker logs (`O_NOFOLLOW`), and CLI-written receipts (`O_NOFOLLOW`) are restricted to `0o600`. Spec, log, and receipt opens verify `S_ISREG` and refuse symlinks (`ELOOP`) rather than following targets outside the task/state directory. Existing `task_dir` permissions are left untouched.

### 4.2 Tables & Constraints

The database also holds routing, contract, probe, and worktree tables, plus the TaskSpecs, workspace claims and baselines, outcomes, observations, reviews, settlements, and effect intents and events. Shadow comparisons store the optional plan and actual dispatch metadata in their existing JSON payload. See [general routing](general-routing.md) for the legacy routing tables.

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
│   ├── logs/                         # Default supervisor logs for writable local launches
│   ├── codex-homes/<dispatch_id>/    # Ephemeral isolated CODEX_HOME (whitelisted config.toml, cleaned on exit)
│   └── protocols/<dispatch_id>/       # Private receipt directory per dispatch
└── <workspace>/<task-slug>/          # Per-task fresh directory on local or remote machine
    ├── TASK.md                       # Written task brief (created before launch)
    ├── result.md                     # Named deliverable written skeleton-first
    ├── <dispatch_id>.log             # Supervisor log
    └── <dispatch_id>.receipt.json    # Historical receipt path
```

`.gitignore` explicitly ignores `.mao/` along with Python bytecode and build artifacts so orchestration state never leaks into version control.

---

## 5. Agent Adapters & Safety Model

### 5.1 Adapter Command Templates & Least-Privilege Defaults

| Adapter | Base Invocation | Safe Defaults | Optional Parameters | Skip-Permissions Policy |
| :--- | :--- | :--- | :--- | :--- |
| **`claude`** | `claude -p` | `--permission-mode dontAsk`, `--allowedTools Read,Glob,Grep,Edit,Write`, `--disallowedTools Bash,AskUserQuestion,NotebookEdit` (unless `--allow-interactive-tools` or explicit grant), `--add-dir <protocol_dir>`, `--no-session-persistence` | `--model`, `--effort`, `--permission-mode`, `--allowed-tools`, `--disallowed-tools`, `--allow-interactive-tools` (omits `--disallowedTools`; under default `dontAsk`, unlisted tools like `Bash` still require `--allowed-tools` or a looser `--permission-mode`), `--prompt-prefix`, `--binary` | Permission bypass is rejected. Managed launch requires an enforced mode. |
| **`agy`** | `agy -p` | `--mode accept-edits`, `--sandbox` (enforces terminal restrictions), `--print-timeout <N>s`, `--add-dir <protocol_dir>` | `--model`, `--effort`, `--permission-mode` (`plan`\|`accept-edits`\|`auto`), `--prompt-prefix`, `--binary` | Permission bypass is rejected. Managed launch requires the sandbox. |
| **`codex`** | Local `codex exec` | Typed `workspace-write` or `read-only` sandbox, isolated per-dispatch `CODEX_HOME` (whitelisted connection settings, `mcp_servers = {}`, untrusted project), `--web-search disabled`, `network_access=false`, JSONL logging, separate final-message file | `--model`, `--effort`, `--binary`, `--sandbox`, `--web-search` (`disabled`\|`cached`\|`indexed`\|`live`) | Permission bypass and raw command passthrough are rejected. |
| **`generic`** | Custom executable/script template (`--cmd` or tokens after `--`) | Substitutes `{brief}`, `{dispatch_id}`, `{task_id}`, `{task_dir}`, `{result_file}`, `{receipt_file}`, `{prompt}` placeholders and injects `MAO_*` env vars | Any adapter-specific flags in the command template plus `--prompt-prefix` (prepended to `{prompt}`) | MAO treats the command as caller-controlled. The launcher rejects known permission-bypass flags in the command. |

**Prompt prefixing (`--prompt-prefix`)**: Single-line prefixes (such as `/boost` or `/spawn`) are prepended with a single space (`"<prefix> <prompt>"`) so slash commands remain the literal first token on line 1; multi-line prefixes are separated by a blank line (`"<prefix>\n\n<prompt>"`). Blank/whitespace-only or NUL-containing prefixes are rejected with `ValidationError`. The chosen prefix is recorded on the worker row (`workers.prompt_prefix`) for auditability.

**Why forbid interactive tools by default?** In non-interactive headless runs, there is no TTY to answer an interactive approval prompt (`Bash`, `AskUserQuestion`, `NotebookEdit`). An unanswerable prompt is either auto-denied or causes the agent to hang/abort before writing output. Disallowing them by default makes tool boundaries explicit up front.

### 5.2 Decision Gates & Permission Boundaries

Any action that crosses a safety boundary requires an explicit decision gate (`mao gate create`) before execution:
- `spending`: paid APIs, cloud resource provisioning, purchases.
- `sending`: emails, PRs/comments to external repos, Slack/webhook notifications, deployments.
- `deleting`: removing user data, dropping tables, destructive git resets/force-pushes.
- `permissions`: granting shell (`Bash`) access or widening tool allowlists.
- `direction`: choosing between materially different architectures or research scopes.
- `other`: any user-only judgment call not covered above.

### 5.3 Managed SSH reports

`dispatch ssh` connects to a configured alias with batch authentication and strict host key verification. The coordinator persists the request and executor association before launch. The executor creates a per-attempt directory and a local report dispatch. Its local supervisor remains responsible for the worker when the SSH connection drops. Replays require the same remote identity and the executor’s exit confirmation. The coordinator submits a single settlement for the observed remote report and records it against its own dispatch after the executor confirms it.

## 6. Deliberate Omissions

To keep `mao` auditable, portable, zero-dependency, and well-suited for headless SSH orchestration by Muse, the following capabilities are **intentionally excluded** from this architecture:

- **Desktop GUI, Electron shell, and interactive PTY scrollback**: Muse operates over non-interactive CLI/SSH channels. Plain log files, structured `--json` outputs, and SQLite records are easier to inspect, archive, and parse than terminal escape sequences.
- **Persistent background daemons, RPC servers, and cloud sync**: A long-lived daemon adds lifecycle management, port/socket security, and crash-recovery overhead. Per-worker detached supervisors coordinating through SQLite WAL give reliable concurrency with zero daemon footprint.
- **Mandatory Git worktrees**: Many dispatched tasks are pure research, document synthesis, or non-git workspace directories. Per-task fresh directories work universally across both research and coding tasks; callers remain free to point `workdir` at a git worktree when a coding task benefits from branch isolation.
- **Nested helper workers (worker-spawning-worker trees)**: Allowing headless workers to recursively spawn sub-workers complicates permission boundaries, cost/timeout budgets, and stall attribution. All dispatch decisions stay centralized in the coordinator via the task DAG.
- **Group addressing & broadcast messaging**: Point-to-point addressing (`coordinator` or a specific worker/dispatch) keeps message routing unambiguous and auditable without fan-out amplification.
- **PTY keystroke / interactive prompt injection**: Injecting keystrokes into running agents is brittle and obscures audit trails. If a worker hits a missing permission or unresolved choice, it surfaces an `escalation` or `question`, stops cleanly, and the coordinator either resolves a gate or issues a `retry_of` dispatch with updated brief/permissions.
