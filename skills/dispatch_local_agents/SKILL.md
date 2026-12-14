# Dispatch Local Agents

Drive headless local coding and research agents with the `mao` CLI (`./bin/mao`, `python3 -m mao`, or `mao` if installed). Pass `--json` on every command for machine-readable output, and `--state-dir <path>` (or `$MAO_STATE_DIR`) when not using the default `./.mao` state directory.

## Prepare the task brief

- Start or reuse a named session with `mao run create --name "<name>" --objective "<goal>" --json`.

- Create one fresh task directory per task inside the workspace the user designated for that machine, and keep every file for the task inside it.

- Write the brief to a task file (`TASK.md`) in that directory before launching anything, so the run is reproducible and the user can inspect exactly what was asked.

- Put verified baseline facts and figures into the brief yourself, with their sources, so the agent spends its budget on analysis instead of rediscovering known numbers.

- State the deliverable as a named result file with a fixed section outline, and give each section its own length budget that sums to the total limit. A single overall word limit is not enough, because agents overrun it.

- Require the agent to cite a primary source for every key figure, or to mark the figure unverified in place.

- Register each task and any DAG dependencies (cycles are rejected automatically) before launching:
  ```bash
  mao task create --run <run_id> --slug <slug> \
    --brief <task_dir>/TASK.md --task-dir <task_dir> \
    --result-file <task_dir>/result.md [--depends-on <upstream_task_id>] --json
  mao task ready --run <run_id> --json
  mao task dag <run_id> --json
  ```

## Dispatch identity and receipts (adapted from Orca orchestration, 2026-12-14)

- Give every dispatch a unique ID (`<YYYY-MM-DD>-<slug>-<attempt:02d>`, e.g. `2026-12-14-us-treasury-01`) via `mao dispatch create` (or automatically on `mao worker start`) and record it in the task brief and launch log. A retry keeps the same task directory, increments the attempt number, and names the dispatch it retries (`--retry-of <prev_dispatch_id> --changes "<what changed>"`), so stale runs can never be mistaken for the current one (`mao` treats the active dispatch as lifecycle authority: stale dispatches cannot settle an active task).

- Require a standardized completion receipt (`worker_done` payload: `dispatch_id`, `outcome` `succeeded` / `failed`, a short `summary` of what was done, `files_changed`, and `remaining_work`). Have the agent write `<task_dir>/<dispatch_id>.receipt.json` (auto-ingested on worker exit, or ingested via `mao receipt ingest --dispatch <dispatch_id> --file <path>`) and/or append the receipt as the last section of the result file (or a `receipt.md` beside it; `mao receipt record --write-file ...` records and writes it). A failed run still owes a receipt when it can write one; absence of a receipt means the run is unverified, never assumed successful (`mao` marks the dispatch `unverified`, marks the task `failed`, emits an `escalation`, and refuses to mark the task `verified` without a receipt).

- Treat progress signals by type (`mao msg send` / `mao check`): `heartbeat` (result file growing, log activity, or worker-emitted heartbeat), `escalation` (blocked on a permission, missing access, or a decision only the user can make — surface it immediately instead of letting the run sit silent), `question` (a choice the brief did not settle — pause that branch, keep other work moving), `worker_done` (completion receipt), and `info`. Silence past the stall threshold (default `300s`) is itself an escalation.

- Make decision gates explicit in the brief and enforce them in `mao`: name the points where the agent must stop and wait for the user's decision rather than guess (`spending`, `sending`, `deleting`, `permissions` [widening permissions], `direction` [choosing between materially different directions], `other`), and what it should do while waiting. Create blocking gates with `mao gate create --task <task_id> --category <cat> --question "<prompt>" [--options "approve,reject"] --json` (which marks the task `blocked` and emits an `escalation`), inspect with `mao gate list` / `mao gate show`, and once the user decides, unblock the task back into DAG readiness with `mao gate resolve <gate_id> --resolution "<choice>" --notes "<rationale>" --json`.

## Constrain the headless run

- Launch the agent non-interactively in the background via `mao worker start` with a hard timeout (`--timeout`, default `1800s`), a stall threshold (`--stall-timeout`, default `300s`), a log file in the task directory, and the least tool permissions the task needs (use `--dry-run` first when inspecting a new command):
  ```bash
  mao worker start --task <task_id> --agent <claude|agy|generic> \
    --host <local|ssh-alias> --timeout 1800 --stall-timeout 300 --json
  ```
  Never enable `--dangerously-skip-permissions` (or any skip-all-permissions mode) unless the user has explicitly approved it for this task (gated via `mao gate create --category permissions`). By default `claude` runs `claude -p --permission-mode dontAsk --allowedTools Read,Glob,Grep,Edit,Write` and `agy` runs `agy -p --mode accept-edits --sandbox`.

- Forbid tools that need an interactive permission prompt, such as a shell tool (`Bash`), `AskUserQuestion`, or `NotebookEdit`, unless those permissions were granted up front (`mao`'s `claude` adapter disables them via `--disallowedTools` unless explicitly overridden with `--allowed-tools` / `--allow-interactive-tools`). In headless mode an unanswerable prompt is auto-denied and can abort the whole run before any output exists.

- Cap the search and fetch budget in the brief with concrete numbers, and tell the agent to stop searching once the budget is spent and write with what it has.

- Require skeleton-first incremental writing. The agent writes the full section outline to the result file immediately, then fills and saves one section at a time, so partial progress is always on disk (and keeps passive heartbeat activity moving).

- Remember that a non-interactive SSH session has no terminal and may not load the user's shell startup files. `mao worker start --host <alias>` wraps SSH with `BatchMode=yes`, `ConnectTimeout=15`, explicit `PATH` export (`--env-path` / `--binary` if custom paths are needed), `MAO_*` env vars, `cd <workdir>`, and remote + local hard timeouts; for custom commands or `generic` adapters, always use full binary paths or explicit `PATH` instead of assuming an interactive environment.

## Monitor and recover

- Check progress through `mao check` and the worker's result file and log, not by blindly waiting for the process to exit:
  ```bash
  mao check --run <run_id> --wait --timeout 60 --json
  mao worker status <worker_id> --json
  mao worker read <worker_id> --tail 80
  ```
  `mao check` automatically refreshes active worker liveness/stalls and filters out noisy `heartbeat` messages unless `--include-heartbeats` or `--types` is passed; acknowledge handled events with `--ack <id>` (or `--auto-ack` / `mao msg ack`). Report the machine, the channel (adapter and host), the dispatch ID, and the current state when the user asks how the work is running.

- Treat no result file, or a result file and log that stop growing for several minutes (past `--stall-timeout`, default `300s`), as a stall. Stop the run with `mao worker stop <worker_id> --reason "Stalled"` (and `mao worker release <worker_id>` once inspected), narrow the scope or tighten the budget, and re-dispatch rather than waiting out the hard timeout.

- When a run aborts early, read the log (`mao worker read <worker_id>`) for the denied tool or missing permission first, then fix that one cause in the brief or the granted tools (opening a `permissions` gate if widening permissions needs user approval) before re-dispatching. A re-dispatch is a retry of the named dispatch:
  ```bash
  mao worker start --task <task_id> --agent <adapter> --host <host> \
    --retry-of <prev_dispatch_id> --changes "<what changed>" --json
  ```
  Reuse the task directory and its partial result file, and state in the brief what changed and what the previous attempt already established, so the agent does not redo finished work.

## Verify and report

- Confirm a completion receipt exists (`mao receipt show <dispatch_id> --json`, or record/ingest via `mao receipt ingest` / `mao receipt record`). Never assume an exit without a receipt succeeded.

- Read the finished result file yourself before relaying anything from it.

- Check the key figures against primary sources where practical. Label every figure you could not verify as unverified, and say plainly when a check was only internal consistency. Record the verification result in `mao` (`verified` requires an existing receipt):
  ```bash
  mao receipt verify <dispatch_id> --status <verified|internal-only|unverified> --notes "<check summary>" --json
  mao task verify <task_id> --status <verified|internal-only|unverified> --notes "<check summary>" --json
  ```

- Check the length against the limit you set, and summarize rather than forwarding an overlong report whole.

- Give your own independent judgment on the findings when the user wants an assessment, separating what you agree with, what you doubt and why.

- Release finished workers (`mao worker release <worker_id>`) and close the run when done (`mao run stop <run_id> --stop-workers`), and close your report by naming the machine, the execution channel, the dispatch ID, and the task directory, so the user can audit the work without asking.

## Available connectors

- Use `muse.connector_search` to find other connectors and `muse.skill_search` to find related skills.

- If nothing here fits, look on the web for a maintained API or MCP server and set it up with [Custom Connectors and MCPs](/opt/muse/skills/custom-connector-setup/SKILL.md), or build a custom connector.

## Alternatives for better results

- Run the research directly in the main session when the task is small or needs interactive judgment, and reserve local-agent dispatch for work that benefits from a separate machine or a long unattended run.

- Split a large brief into sequential dispatches (or DAG-linked tasks via `mao task create --depends-on`) with a checkpoint review or decision gate between them when one run would need an open-ended search budget.
