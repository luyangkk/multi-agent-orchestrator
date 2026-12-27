---
name: mao
description: Dispatch a task to a headless agent using mao with tiered routing. Skip mao for tiny interactive work (Tier 0), use the 2-step quick/accept path for low-risk single reports (Tier 1), and escalate to full TaskSpecs, worktrees, effects, and independent sealed acceptance for complex or risky work (Tier 2).
license: MIT
metadata:
  capability: outcome
---

# mao

Drive headless local coding and research agents with the `mao` CLI (`./bin/mao`, `python3 -m mao`, or `mao` if installed). Pass `--json` on every command and `--state-dir <path>` (or `$MAO_STATE_DIR`) when not using `./.mao`.

## 1. Choose a Tier Before Doing Anything Else

Use this deterministic routing table to match governance overhead to task risk:

| Tier | When to Use | Path | Required Overhead |
| :--- | :--- | :--- | :--- |
| **Tier 0: Skip `mao`** | Tiny, interactive, single-step work finishable in the main session with no need for isolation or durable audit trail. | Execute directly in the main session. | None. Do not initialize `.mao` or read reference docs. |
| **Tier 1: Fast Path** | Isolated/async/headless execution needed **AND ALL hold**: low risk (`low`), no external `effects`, no widened/interactive tools, single deliverable (`report`), clear brief, no shared repo edits. | 2 commands: `mao dispatch quick --wait` → `mao dispatch accept`. | Capability check (on the target host) + 1-line sync note (host if remote, agent, dir, result path). **Skip** `registry`, `plan`, `shadow`, `workflow intake`, and full 6-field Decision Card. |
| **Tier 2: Full Governance** | **ANY holds**: Git repo code edits (`git_worktree`), external `effects` (`spending`/`sending`/`deleting`), widened permissions (`Bash`), multi-task DAG, managed SSH (`dispatch ssh`), `restricted` data, `medium`/`high` risk, or ambiguous multi-agent collaboration. | Standard `outcome` lifecycle + applicable reference guide below. | Full TaskSpec, independent checks, Decision Card, and gates as required. |

If a Tier 1 assumption breaks (e.g., task fails verification, needs shell/effects, or touches shared source files), **escalate immediately to Tier 2** — never downgrade a Tier 2 task to Tier 1. The CLI enforces hard gates and rejects ineligible `minimal` launches.

---

## 2. Capability Check First

Check `mao --version --json` before touching state and continue only when `capabilities` includes `outcome`. Tier 1 (`mao dispatch quick` / `mao dispatch accept`) requires `quick-dispatch-v1` (fall back to the Tier 2 6-step flow in `references/effects-and-contracts.md` if absent), and `workflow solo` requires `workflow-solo-v1`. Ask for explicit user approval before installing or upgrading the CLI.

---

## 3. Tier 1 Fast Path (2 Commands)

Use `mao dispatch quick` to create the run, task, `report` TaskSpec, isolated `task_dir` workspace, and launch the worker in one call. Default `--protocol minimal` lets the worker write only `result.md` (zero receipt/outcome JSON tax) and exit cleanly:

```bash
mao dispatch quick --agent codex --prompt "Sort 9, 2, 5 ascending and sum them in result.md." \
  --wait --json
```

Useful flags: `--brief <TASK.md>` (instead of `--prompt`), `--dir <task_dir>`, `--result-file <path>`, `--run <run_id>`, `--protocol combined|minimal|standard`, `--request-id <id>`, `--dry-run`.

1. Inspect the returned `result_file` (and `outcome` / `worker` fields if `--wait` finished cleanly).
2. If verified, accept and seal in one step (auto-completes a single-task run):

   ```bash
   mao dispatch accept "$DISPATCH_ID" --reviewer "$REVIEWER_ID" \
     --notes "Read result.md and verified the sorted list and sum" --json
   ```

   If an acceptance contract verified the task, pass `--contract "$CONTRACT_ID"` to bridge its clean `recheck` verdict into the review notes.

3. If verification fails or scope expands, **do not force accept**: run `mao dispatch reject "$DISPATCH_ID" --reason "$REASON" --json`, confirm worker exit, and continue on the Tier 2 retry/governance path.

> **Host-local SSH**: Invoking host-local `mao dispatch quick` over an SSH shell (where the state DB, `task_dir`, and worker all reside on the target host) stays Tier 1 when all Tier 1 criteria hold: run `mao --version --json` on the target host via the same SSH channel, always pass `--request-id` (and an explicit `--state-dir` if not using a stable working directory) so replays after an SSH disconnect remain idempotent, and include the target host in the 1-line sync note. If the remote report must link into a local coordinator's multi-task DAG or cross-host settlement, escalate to Tier 2 (`mao dispatch ssh`).
>
> **Option A (`--protocol combined`)**: For tasks needing an explicit worker `launch_token` claim without maintaining two files (including `workflow solo` or custom `worker start` launches), use `--protocol combined` so the worker writes one combined receipt+outcome JSON.

---

## 4. Core Trust Invariants (All Tiers)

- **No self-signing**: If `MAO_DISPATCH_ID`, `MAO_LAUNCH_TOKEN`, or `MAO_TASK_ID` is present, never call `outcome review`, `dispatch finish`, or `dispatch accept` on your own dispatch.
- **Decision gates**: Stop and obtain explicit user approval before `spending`, `sending`, `deleting`, widening `permissions`, or choosing between materially different `direction`s.
- **Idempotency & recovery**: Pass `--request-id` on mutable launches/commands. After a lost reply or timeout, inspect `worker status` / `worker read` and replay the exact same `--request-id` rather than launching a duplicate worker.
- **Independent settlement**: Receipt, exit `0`, and `--wait` are never acceptance. Only sealed `dispatch finish` / `dispatch accept` completes a task and unlocks DAG dependents.

---

## 5. Tier 2 Reference Guides (Load Only When Needed)

Load the specific reference file matching your Tier 2 task — do not read all of them upfront:

- **Routing, Registry, Pools & Decision Cards** — Evidence-based routing (`registry`, `preflight`, `pool`, `evidence`, `plan`, `shadow`, `ledger`) and the 6-field Decision Card required before Tier 2 dispatches:
  [`references/routing-and-registry.md`](references/routing-and-registry.md)
- **Adaptive, Live & Autonomous Workflows (`workflow-v1` / `solo` / `auto-v1`)** — Contracts, `solo` single-node objective fast-path (`--allow-solo` / `allow_solo: true`), collaborative templates, `workflow register`/`observe`/`reconcile`, and `workflow run --execute`:
  [`references/workflows-and-automation.md`](references/workflows-and-automation.md)
- **Effects, Contracts, Git Worktrees, Multi-Task DAGs & Managed SSH** — Full 6-step `outcome` settlement, `coding` worktrees, Codex `read-only` exception, `effect` readback/reconcile, `contract` baselines, DAG retries, and managed SSH reports:
  [`references/effects-and-contracts.md`](references/effects-and-contracts.md)
