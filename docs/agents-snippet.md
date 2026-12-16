# Copyable `AGENTS.md` snippet

Copy the section below into the `AGENTS.md` of a project where an agent may use `mao`. The snippet is documentation only: capability checks and the demo do not edit project source files. The demo still writes mao state, task, result, and receipt files in its selected isolated directory.

## mao local dispatch (`one` / `finish`, L0)

Use `mao dispatch one` for an approved, local, low-risk task with a clear deliverable and completion receipt. Do not use it for remote SSH placement, DAG orchestration, shared-pool routing, or other advanced workflows unless the user explicitly asks for those controls and the normal mao coordinator workflow is in place.

### Capability check first

Run:

```bash
mao --version --json
# If mao is not on PATH:
/path/to/multi-agent-orchestrator/bin/mao --version --json
```

Continue only when the `capabilities` array contains `one-v1` (`--version --json` does not open the state database). If `mao` is missing and no source `bin/mao` entry point is available, ask for explicit approval before installing the matching CLI. For the pending 0.1.1 release, the post-publication command is `uv tool install mao-orchestrator==0.1.1`; never install silently. **If an existing entry point lacks `one-v1`, stop.** Tell the user that this mao entry point does not support the one-command flow and point them to a matching source checkout or `bin/mao` entry that provides it. Do not automatically upgrade, replace it, or fetch a different version.

### Demo and real dispatch

For the offline demo, use a new trial directory approved by the user rather than assuming the current repository is writable:

```bash
cd <new-approved-trial-directory>
/path/to/multi-agent-orchestrator/bin/mao dispatch one --demo --json
```

The demo uses a fixed local Python worker, makes no model call, and must not modify project source files. Return the JSON `result_file` path, task/state directories, dispatch ID, and receipt outcome to the coordinator.

For a real task, confirm the user's authorization for the agent/model, task scope, result location, writable paths, and tool/network boundaries, then run:

```bash
mao dispatch one --agent claude --text-file <approved-task-text-file> --wait --json
# A short task can use --text "<task>" instead of --text-file.
# Use --agent agy or --agent generic with the appropriate adapter options.
```

`one` runs locally. The `claude` and `agy` adapters use their built-in permission defaults. For `generic`, provide a trusted local executable and arguments with `--cmd`. The supplied command runs with the caller's OS permissions and controls its own permission mode and tool access. Stop and ask for an explicit user decision before spending, sending, deleting, widening permissions, or choosing between materially different directions. Never commit, push, or change files outside the approved scope merely because this snippet is present.

`one` creates mao state and task artifacts; it does not grant permission to modify the current repository. Any source edits must be explicitly authorized by the task and allowed by the worker's tool policy.

Inspect `status` and `next_command` even when the command exits successfully. Without `--wait`, after a timeout, or when the result is unclear, follow `next_command` and use `mao worker status` / `mao worker read` as directed. A timeout, `unverified` status, or missing receipt is not success. When replaying an uncertain launch, reuse the same `--request-id`; do not deliberately start a second worker or reuse the ID with different parameters.

### Independent finish; no self-signing

Only the independent coordinator may run:

```bash
mao dispatch finish <dispatch_id> \
  --notes "<result read and specific checks performed>" --json
```

The notes are required and must describe actual independent verification. `finish` succeeds only when the dispatch exists, a succeeded receipt is ingested, the result exists and is non-empty, and the worker has exited. It rejects failed or missing receipts, missing artifacts, and worker self-signing. If any worker marker (`MAO_DISPATCH_ID`, `MAO_LAUNCH_TOKEN`, or `MAO_TASK_ID`) is present, **do not run `finish`, `receipt verify`, or `task verify` for your own dispatch**; report back to the coordinator instead. Use `--status internal-only` only when that limited verification status is honest.
