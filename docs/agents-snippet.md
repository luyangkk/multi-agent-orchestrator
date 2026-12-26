# Copyable `AGENTS.md` snippet

Copy the section below into the `AGENTS.md` of a project where an agent may use `mao`. The snippet is documentation only: capability checks and the demo do not edit project source files. The demo still writes mao state, task, result, receipt, and outcome files in its selected isolated directory.

## mao local dispatch and sealed acceptance

Use `mao dispatch one` for an approved, local, low-risk task with a clear deliverable and completion receipt. Do not use it for remote SSH placement, DAG orchestration, shared-pool routing, or other advanced workflows unless the user explicitly asks for those controls and the normal mao coordinator workflow is in place.

### Capability check first

Run:

```bash
mao --version --json
# If mao is not on PATH:
/path/to/multi-agent-orchestrator/bin/mao --version --json
```

Continue only when `capabilities` contains `one-v2`. If `mao` is missing, use a matching source checkout or ask for explicit approval to install; never install or upgrade silently. Use this checkout for the unified demo: the published 0.2.1 CLI requires explicit `--protocol outcome-v2` for real dispatches and has an older demo.

### Demo and real dispatch

For the offline demo, use a new trial directory approved by the user rather than assuming the current repository is writable:

```bash
cd <new-approved-trial-directory>
/path/to/multi-agent-orchestrator/bin/mao dispatch one --demo --json
```

The demo uses a fixed local Python worker, makes no model call, and must not modify project source files. Return the JSON `result_file` path, task/state directories, dispatch ID, declaration path, and receipt outcome to the coordinator.

For a real task, confirm the user's authorization for the agent/model, task scope, result location, writable paths, and tool/network boundaries, then run:

```bash
mao dispatch one --agent claude --text-file <approved-task-text-file> --wait --json
# A short task can use --text "<task>" instead of --text-file.
# Use --agent agy or --agent codex with the appropriate adapter options.
```

`one` runs locally with the `report` profile by default. Use an owned adapter for writable output. Stop and ask for an explicit user decision before spending, sending, deleting, widening permissions, or choosing between materially different directions. Never commit, push, or access files outside the approved scope merely because this snippet is present.

`one` creates mao state and task artifacts; it does not grant permission to modify the current repository. Any source edits must be explicitly authorized by the task and allowed by the worker's tool policy.

Inspect `status` and `next_command` even when the command exits successfully. Without `--wait`, after a timeout, or when the result is unclear, follow `next_command` and use `mao worker status` / `mao worker read` as directed. A timeout, `unverified` status, or missing receipt is not success. When replaying an uncertain launch, reuse the same `--request-id`; do not deliberately start a second worker or reuse the ID with different parameters.

### Independent finish; no self-signing

On the same state directory, run `outcome ingest`, `outcome observe`, and `outcome show` for the dispatch. Read the deliverable and verify it independently. Record `outcome review --check review --subject-digest <digest> --reviewer <identity> --verdict pass --notes <checks>` only if the check actually passed. Read the current `candidate_seal` from a fresh `outcome show`, then run:

```bash
mao --state-dir <state_dir> dispatch finish <dispatch_id> --seal <candidate_seal> \
  --notes "<result read and specific checks performed>" --json
```

Keep receipt and declaration separate; neither is acceptance. If `MAO_DISPATCH_ID`, `MAO_LAUNCH_TOKEN`, or `MAO_TASK_ID` is present, do not run review or finish for your own dispatch. See [Workflows](https://github.com/luyangkk/multi-agent-orchestrator/blob/main/docs/workflows.md#outcome-v2-workflows).
