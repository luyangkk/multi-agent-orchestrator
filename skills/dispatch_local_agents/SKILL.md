# Dispatch Local Agents

## Prepare the task brief

- Create one fresh task directory per task inside the workspace the user designated for that machine, and keep every file for the task inside it.

- Write the brief to a task file in that directory before launching anything, so the run is reproducible and the user can inspect exactly what was asked.

- Put verified baseline facts and figures into the brief yourself, with their sources, so the agent spends its budget on analysis instead of rediscovering known numbers.

- State the deliverable as a named result file with a fixed section outline, and give each section its own length budget that sums to the total limit. A single overall word limit is not enough, because agents overrun it.

- Require the agent to cite a primary source for every key figure, or to mark the figure unverified in place.

## Dispatch identity and receipts (adapted from Orca orchestration, 2026-12-14)

- Give every dispatch a unique ID (date + task slug + attempt number, e.g. `2026-12-14-us-treasury-01`) and record it in the task brief and the launch log. A retry keeps the same task directory, increments the attempt number, and names the dispatch it retries (`retry-of`), so stale runs can never be mistaken for the current one.

- Require a standardized completion receipt as the last section of the result file (or a `receipt.md` beside it): dispatch ID, outcome (`succeeded` / `failed`), a short summary of what was done and what remains, and the list of files created or modified. A failed run still owes a receipt when it can write one; absence of a receipt means the run is unverified, never assumed successful.

- Treat progress signals by type: heartbeat (result file growing or log activity), escalation (blocked on a permission, missing access, or a decision only the user can make — surface it immediately instead of letting the run sit silent), and question (a choice the brief did not settle — pause that branch, keep other work moving). Silence past the stall threshold is itself an escalation.

- Make decision gates explicit in the brief: name the points where the agent must stop and wait for the user's decision rather than guess (spending, sending, deleting, widening permissions, choosing between materially different directions), and what it should do while waiting.

## Constrain the headless run

- Launch the agent non-interactively in the background with a hard timeout, a log file in the task directory, and the least tool permissions the task needs. Never enable a skip-all-permissions mode unless the user has explicitly approved it for this task.

- Forbid tools that need an interactive permission prompt, such as a shell tool, unless those permissions were granted up front. In headless mode an unanswerable prompt is auto-denied and can abort the whole run before any output exists.

- Cap the search and fetch budget in the brief with concrete numbers, and tell the agent to stop searching once the budget is spent and write with what it has.

- Require skeleton-first incremental writing. The agent writes the full section outline to the result file immediately, then fills and saves one section at a time, so partial progress is always on disk.

- Remember that a non-interactive SSH session has no terminal and may not load the user's shell startup files. Use full binary paths or set PATH explicitly instead of assuming an interactive environment.

## Monitor and recover

- Check progress by the result file and the log, not by waiting for the process to exit. Report the machine, the channel and the current state when the user asks how the work is running.

- Treat no result file, or a result file that stops growing for several minutes, as a stall. Kill the run, narrow the scope or tighten the budget, and re-dispatch rather than waiting out the timeout.

- When a run aborts early, read the log for the denied tool or missing permission first, then fix that one cause in the brief or the granted tools before re-dispatching. A re-dispatch is a retry of the named dispatch: reuse the task directory and its partial result file, and state in the brief what changed and what the previous attempt already established, so the agent does not redo finished work.

## Verify and report

- Read the finished result file yourself before relaying anything from it.

- Check the key figures against primary sources where practical. Label every figure you could not verify as unverified, and say plainly when a check was only internal consistency.

- Check the length against the limit you set, and summarize rather than forwarding an overlong report whole.

- Give your own independent judgment on the findings when the user wants an assessment, separating what you agree with, what you doubt and why.

- Close by naming the machine, the execution channel and the task directory, so the user can audit the work without asking.

## Available connectors

- Use `muse.connector_search` to find other connectors and `muse.skill_search` to find related skills.

- If nothing here fits, look on the web for a maintained API or MCP server and set it up with [Custom Connectors and MCPs](/opt/muse/skills/custom-connector-setup/SKILL.md), or build a custom connector.

## Alternatives for better results

- Run the research directly in the main session when the task is small or needs interactive judgment, and reserve local-agent dispatch for work that benefits from a separate machine or a long unattended run.

- Split a large brief into sequential dispatches with a checkpoint review between them when one run would need an open-ended search budget.
