# Architecture: Orca-Aligned Headless Orchestration (`mao`)

> Skeleton outline (Commit 1) — full sections populated in subsequent commits.

## 1. Design Goals & Execution Model

- Headless, SSH-first, zero-dependency Python 3 stdlib orchestration CLI (`mao` / `python3 -m mao`).
- Built for Muse dispatching local coding and research agents (Claude Code, Antigravity CLI `agy`, generic/Codex adapters) across macOS and Ubuntu machines.
- Preserves brief-file specs, least-privilege defaults, hard timeouts, skeleton-first output, decision gates, and explicit verification before reporting.

## 2. Orca Concept Mapping

<!-- Table mapping Orca concepts -> mao equivalents -> deliberate differences and why -->

## 3. Core Data Model & Lifecycle

- Run
- Task & DAG Readiness / Cycle Rejection
- Dispatch & Retry-Of Chains
- Worker Placement, Timeout, Heartbeat & Stall Detection
- Typed Message Inbox & `check` / Ack Semantics
- Decision Gates
- Completion Receipt & Verification

## 4. State Persistence Schema & Layout

- SQLite (`<state_dir>/state.db`, WAL mode, foreign keys)
- Directory layout and `.gitignore` policy

## 5. Agent Adapters & Safety Model

- `claude`, `agy`, and `generic` command templates
- Least-privilege defaults & explicit opt-in gates
- Non-interactive SSH execution wrapper

## 6. Deliberate Omissions

- Desktop GUI / Electron / PTY scrollback
- Persistent daemon / RPC / cloud backend
- Mandatory Git worktrees
- Nested helper workers
- Group addressing / interactive prompt injection
