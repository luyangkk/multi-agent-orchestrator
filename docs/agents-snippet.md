# Copyable `AGENTS.md` snippet

Copy the section below into the `AGENTS.md` of a project where an agent may use `mao`. The snippet is documentation only: capability checks do not edit project source files.

## mao local dispatch and sealed acceptance

Use `mao` with `outcome` settlement for approved tasks with explicit deliverables, frozen TaskSpecs, and independent acceptance.

### Capability check first

Run:

```bash
mao --version --json
# If mao is not on PATH:
/path/to/multi-agent-orchestrator/bin/mao --version --json
```

Continue only when `capabilities` contains `outcome`. If `mao` is missing, use a matching source checkout or ask for explicit approval to install.

### Route by task tier

- **Tier 0 (Skip `mao`)**: Tiny, interactive, single-step work finishable directly in the main session without isolation or durable audit trail.
- **Tier 1 (Fast path)**: Low-risk, no external effects, no widened/interactive tools, single deliverable (`report`) needing isolation or async execution. Run in 2 steps:

  ```bash
  mao dispatch quick --agent claude --prompt "<task brief>" --wait --json
  # After reading result.md and independently verifying it:
  mao dispatch accept <dispatch_id> --reviewer <identity> \
    --notes "<result read and specific checks performed>" --json
  ```

  Host-local `mao dispatch quick` invoked over an SSH shell remains Tier 1 when all Tier 1 criteria hold: run `mao --version --json` on the target host, pass `--request-id`, and note the host; use Tier 2 `dispatch ssh` for cross-host coordinator DAGs.

- **Tier 2 (Full governance)**: Git repo edits (`git_worktree`), external `effects`, widened permissions (`Bash`), multi-task DAGs, managed SSH (`dispatch ssh`), `restricted` data, `medium`/`high` risk, or ambiguous multi-agent work. Use the full TaskSpec flow below.

### Run a Tier 2 local task

Confirm the user's authorization for the agent/model, task scope, result location, writable paths, and tool/network boundaries. Create a run, task, TaskSpec, and registered workspace, then start the worker:

```bash
mao run create --name "<run-name>" --json
mao task create --run <run_id> --slug <slug> --brief <task_dir>/TASK.md \
  --result-file <task_dir>/result.md --json
mao task profile render report --workspace-id <workspace_id> > spec.json
mao task spec set <task_id> --file spec.json --json
mao workspace register <workspace_id> --kind task_dir --root <task_dir> --json
mao worker start --task <task_id> --agent claude --workspace-id <workspace_id> \
  --request-id <request_id> --wait --json
```

Use `--agent agy` or `--agent codex` with the appropriate adapter options. Stop and ask for an explicit user decision before spending, sending, deleting, widening permissions, or choosing between materially different directions. Never commit, push, or access files outside the approved scope merely because this snippet is present.

Inspect `status` and `next_command` even when the command exits successfully. Without `--wait`, after a timeout, or when the result is unclear, follow `next_command` and use `mao worker status` / `mao worker read` as directed. A timeout, `unverified` status, or missing receipt is not success. When replaying an uncertain launch, reuse the same `--request-id`; do not deliberately start a second worker or reuse the ID with different parameters.

### Independent finish; no self-signing

On the same state directory, run `outcome ingest`, `outcome observe`, and `outcome show` for the dispatch. Read the deliverable and verify it independently. Record `outcome review --check review --subject-digest <digest> --reviewer <identity> --verdict pass --notes <checks>` only if the check actually passed. Read the current `candidate_seal` from a fresh `outcome show`, then run:

```bash
mao --state-dir <state_dir> dispatch finish <dispatch_id> --seal <candidate_seal> \
  --notes "<result read and specific checks performed>" --json
```

Keep receipt and declaration separate; neither is acceptance. If `MAO_DISPATCH_ID`, `MAO_LAUNCH_TOKEN`, or `MAO_TASK_ID` is present, do not run review or finish for your own dispatch. See [Workflows](https://github.com/luyangkk/multi-agent-orchestrator/blob/main/docs/workflows.md#outcome-workflows).
