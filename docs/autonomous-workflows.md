# Authorized Automatic Workflows

`mao workflow run` connects workflow plans to routing, supervised workers,
independent checks, and bounded revisions. Unlike `advance` and `watch`, this
command **can run programs, call models through an approved JSON gateway, and
spend quota**. It requires both an exact contract-bound policy and `--execute`.

This is a foreground controller, not a daemon. It supports local isolated report
workspaces, explicitly granted Git source workspaces, and native tool-free
planning gateways for OpenAI and Anthropic. Effectful operations, remote
execution, and real-model quality evaluation remain follow-up work; implementation
and offline tests are not evidence of a successful production model pilot.

## Control Loop

1. Validate the original contract and the execution grant. Blocking questions
   stop before planning, registration, or quota reservation.
2. Use the minimal `direct` template (or single-node `solo` when opted in via
   `planning.allow_solo: true` and eligible — see [Solo Fast Template](#solo-fast-template))
   for simple objectively checkable tasks without spending a planner call.
   Ambiguous, coupled, parallelizable, diagnostic, or review-driven tasks request
   a structured model proposal.
3. Compile the proposal with the existing DAG, independence, scope, acceptance,
   and budget validators. Invalid model responses never become executable plans.
4. Select only policy-allowlisted registry units using the existing routing
   capability, statistical evidence, availability, sensitivity, and quota gates.
   Bind separate author, adjudicator, reviewer, and independent checker principals.
5. Refresh role-local context from unchanged accepted artifacts. Register the
   workspace and report TaskSpec, reserve quota, and start the normal
   `WorkerManager`/outcome lifecycle. Ready independent nodes can run together
   up to the granted concurrency limit.
6. After confirmed exit, collect actual output and call the trusted independent
   verifier. Each criterion needs a verdict and concrete verification evidence
   bound to the current outcome subject. A worker's JSON `pass` is only a claim.
7. Record an independent review and seal through existing outcome APIs.
   Quality rejection preserves the failed attempt, releases the workspace only
   after rejection/exit checks, and supplies criterion feedback to the planner.
8. Apply a bounded revised graph using live compare-and-set reconciliation.
   Started work cannot be rewritten, failed nodes require replacement identities,
   retired attempts remain charged, and the contract is unchanged.
9. Re-read accepted artifacts and run a separate whole-run verifier. Only then
   call `complete_run`; never use forced completion.

Gates, unknown launches, contract violations, missing routing evidence, exhausted
budgets, and invalid verifier output stop or surface attention. They do not
silently expand permissions, waive acceptance, or substitute an unqualified model.

## Solo Fast Template

When `mao --version --json` includes `workflow-solo-v1`, simple low-risk objective
report tasks can opt into the single-node `solo` template via
`"planning": {"mode": "adaptive", "allow_solo": true}` (or
`"planning": {"mode": "fixed", "template": "solo"}`). All eight conditions are
deterministically enforced by `select_template` and `validate_nodes`:

- `contract.risk == "low"`
- `contract.scope.sensitivity != "restricted"`
- No `blocking: true` questions
- `signals.task_type` in `("mechanical", "coding", "research")`
- `signals.ambiguity == "low"`, `signals.coupling == "low"`, and `signals.parallelizable == false`
- `signals.verifiability == "objective"`

`solo` dispatches run with `protocol_mode="combined"` and (for non-worktree report
tasks) reuse the single passing node verification as the run verification,
completing in **1 worker call + 1 verifier call + 0 planner calls**. Replanning
enforces one-way escalation: non-operational failures (`QUALITY`, `TRUNCATION`,
`CONTRACT_VIOLATION`) must escalate out of `solo`; only `INFRA`/`QUOTA` runtime
reroutes may remain in `solo`.

## Invocation

```bash
mao workflow run --contract /approved/contract.json \
  --policy /approved/policy.json --output-dir /approved/session \
  --state-dir /approved/state --execute --json
```

Repeat the exact invocation to resume the same session. Inspect `status`, not just
the shell exit code: `completed`, `poll_limit`, `needs_attention`,
`needs_clarification`, `needs_approval`, and `run_verification_failed` have distinct
meanings. A poll limit does not stop an already supervised worker. Use the existing
worker stop command if cancellation is needed.

A new output directory represents an independent session with its own run and
budget accounting, even when the task contract is identical.

The policy is immutable for a session. It contains:

- `schema_version: 1` and `contract_digest`: the canonical workflow contract hash.
- `planner`: absolute executable argv, `pool_id`, `max_calls`, `timeout_sec`.
- Alternatively, `planner.gateway` selects a native planning provider instead of
  `planner.command`; the same pool, timeout and call-budget fields remain required.
- `verifier`: the same fields plus an independent `principal_id`.
- `routing.units`: registry unit IDs permitted to participate.
- `routing.roles`: every workflow role mapped to a standard routing role spec
  (`dims`, optionally `permission` and `tools`).
- `routing.inputs`: independently obtained registry `measurements` and `evidence`.
  Never fabricate measurements or pass-rate evidence to obtain a route.
- `launch`: positive `timeout_sec`, `stall_timeout_sec`, `max_parallel`,
  `max_steps`, and a nonnegative integer `poll_interval`.

Register the site and quota pools first. Both command gateways use normal pool
reservations. Worker reservations are released only after confirmed physical
exit; per-wave usage is not refunded. Planner and verifier budgets are separate
from the contract's worker-attempt budget. They are call limits, **not token or
dollar guarantees**.

Source read paths must be absolute. Nonempty source write paths require the
explicit workspace grant described below. Outputs are written only through
separately bound task workspaces. The runtime still relies on the selected
adapter's actual enforcement; declared measurements and a contract digest alone
do not create an operating-system sandbox.

## Native Planning Gateways

Replace the planner's `command` with a `gateway` object:

```json
{
  "pool_id": "planning-pool",
  "max_calls": 3,
  "timeout_sec": 90,
  "gateway": {
    "provider": "openai",
    "model": "YOUR_EXPLICIT_MODEL_ID",
    "api_key_env": "OPENAI_API_KEY",
    "max_output_tokens": 4000
  }
}
```

`provider` accepts `openai` (Responses API) or `anthropic` (Messages API).
Anthropic additionally requires an explicitly selected `api_version` in
`YYYY-MM-DD` form. Check that version and model support structured output before
running; unsupported combinations fail instead of silently switching models.
No default model is chosen.

The helper uses only the Python standard library. Both requests use a strict
proposal schema and no model tools. OpenAI requests disable response storage.
Credentials are read from the named environment variable only inside the helper;
they are never put into the policy, model input, command argv, or journal.
Endpoints are fixed HTTPS provider endpoints, and redirects are refused.

The helper runs under the same process-group timeout and byte limits as command
gateways. Refusals, incomplete/truncated replies, non-text output, HTTP errors,
and malformed JSON are not proposals. There is no hidden HTTP retry, fallback
provider, or retry of an interrupted call. Operator reconciliation is required
when the outcome is unknown.

Provider-reported input/output/cache-token counters, requested/served model IDs,
and response IDs are retained when available, including for recognized refusals
and truncation. Missing counters remain `reported: false`; they are not zero.
These records are not a dollar budget or a claim of complete worker billing.
Raw reasoning items are not retained.

Native model output is **not** an independent verifier. `verifier` still requires
a trusted command that actually checks artifacts and criteria.

## Approved Source Evidence

Add `source_evidence` to the execution policy when workers need original material
in addition to accepted upstream work. For example, both the worker and the
workflow reviewer need these two conflicting records to reconcile a budget:

```json
{
  "source_evidence": {
    "items": [
      {"id": "ledger-a", "kind": "evidence", "status": "unverified", "source": "Ledger A, row 3",
       "content": "Reported budget: 7", "priority": 100, "sensitivity": "internal"},
      {"id": "ledger-b", "kind": "evidence", "status": "unverified", "source": "Ledger B, row 5",
       "content": "Reported budget: 9", "priority": 100, "sensitivity": "internal"}
    ],
    "by_role": {"worker": ["ledger-a", "ledger-b"], "reviewer": ["ledger-a", "ledger-b"]}
  }
}
```

Only inline `fact` and `evidence` items are allowed. IDs must be unique and
cannot start with `artifact-`. Item sensitivity cannot exceed the contract's;
the catalog shares its 128-item limit with space reserved for workflow artifacts.
`source` is a provenance label, not a path or URL that mao reads. Status labels
are assertions, not proof. The policy digest binds contents, labels and role
assignments; changing any of them requires a new session directory.

The coordinator pins each role's required IDs in initial plans and revisions.
The planner receives the role-to-ID map and, on replan, failure classifications,
not policy-supplied source text or free-form rejection reasons. At dispatch an
unassigned role gets no original items via its brief. Accepted artifacts still
follow dependencies and must pass settlement checks; they may contain information
derived from sources. Missing required material or a brief that exceeds its
budget blocks dispatch rather than truncating required inputs. The independent
verifier's `artifacts` field still contains only accepted workflow artifacts.

For audit, each node's `context.json` lists included IDs, source labels, statuses
and item digests in `manifest.included`. Protect the policy and session directory:
briefs and context files contain the assigned text. Role-based brief construction
is not a filesystem or process isolation guarantee. Policies without
`source_evidence` keep the existing behavior.

## Source Workspace Grants

Add this policy field only after explicitly approving the repository and paths:

```json
{
  "workspace": {
    "kind": "git_worktree",
    "repo_path": "/approved/repository",
    "base_commit": "<full immutable commit ID>",
    "allow_temporary_refs": true
  }
}
```

The original contract must already grant reading that repository and specify
literal absolute write paths inside it. The policy does not expand those paths.
Use a session directory outside the original repository. Dirty original inputs,
unexpected HEAD changes, symlinks in approved paths, or missing/ref-mutated source
anchors require attention; the controller never resets the user's files.

Each node gets its own registered worktree and coding TaskSpec. Its input is built
from **accepted** ancestor Git deliveries, with cumulative merge checks and
unchanged-settlement readback. Failed work is not inherited. A conflicting merge
stops for an explicit decision; it is never overwritten or silently chosen.

The original absolute write paths are mapped to the same relative paths inside
the isolated checkout. Changes outside that scope or changed symlinks are
contract violations, not ordinary quality retries. The original checked-out
files and HEAD are not updated. **Temporary `codex/mao-*` refs, Git delivery refs,
objects and registered worktrees are created in the approved repository**; that
is why a separate temporary-ref grant is required.

The structured report is independently collected as a required outcome and kept
out of the source patch. Git `exclude_outcomes` may name only fixed-path required
structured outputs. Such a path cannot replace an existing source file at the
initial claim. Excluding it from Git delivery does not exclude it from collection,
the acceptance subject, or drift checks.

Before final completion, the checker receives a separate clean delivery checkout
combining all accepted source work. `source_delivery` describes that checkout and
commit; `original_updated` is false. The final checker must verify the actual
combined code, not merely individual reports. If it executes untrusted generated
code, the trusted checker is responsible for using an appropriate sandbox.
Automatic publication, push, or merging into the user's branch is not performed.

## JSON Gateways and Trust

Commands are literal coordinator-approved argv, never shell text authored by a
worker or planner. They receive one JSON object on stdin and must return one
strict UTF-8 JSON object on stdout. Duplicate keys, oversized input/output, timeout,
nonzero exit, malformed responses, and stale subjects are not successful results.
Timeout cleanup terminates the gateway process group.

The planner receives the normal `workflow request` schema plus independently
observed `failure_evidence`. It returns exactly `template`, `rationale`, `nodes`.
A command gateway may wrap a provider CLI or API; it must implement its own
explicit provider/model and credential configuration. The native gateways above
are an alternative. No credentials belong in the policy or journal. The
controller does not generate or install arbitrary gateway code.

The verifier receives either:

- `phase: node`: contract, node, criterion IDs, result/brief paths, registered
  workspace, collected evidence, feedback claims, and the exact `subject_digest`.
- `phase: run`: original contract, criterion IDs, current database observation,
  accepted artifact references, task output paths, optional source delivery
  checkout, and the exact run `subject_digest`.

It returns:

```json
{
  "subject_digest": "<copy the exact request subject>",
  "criteria": [
    {"id": "<criterion>", "verdict": "pass", "evidence": "<actual independent check>"}
  ],
  "summary": "<findings and remaining uncertainty>"
}
```

Every requested criterion must occur once. `fail` and `unverified` are valid
negative verdicts. Missing or mismatched subjects are controller/verifier errors,
not reasons to blame a worker or accept its output.

For [requirement-linked contracts](adaptive-workflows.md), each node's assigned
criteria become required `criterion-<id>` checks on its frozen TaskSpec. The
normal verifier call supplies the independent evidence for those checks. The
controller commits the passing reviews and node settlement together; it never
uses a worker's own claims to satisfy the checks. Final run verification still
checks the full contract separately.

**The verifier is trusted coordinator code.** It must reproduce tests, inspect
actual artifacts, or otherwise independently establish each condition. Merely
echoing a model's verdict is not an independent check. JSON validation proves
shape and subject identity, not semantic truth.

## Approve a Model-Proposed Revision

Initial planning uses the execution grant. During execution, a model-proposed
revision stops at a `direction` gate before it can change the plan. Inspect
`revision_approval` and compare the proposed `plan.json` in its directory with
the current plan. The gate binds the proposal, routes, assignments, and the
prior workflow state. Resolve the exact gate in the same state directory:

```sh
mao gate show "$GATE_ID" --state-dir /approved/state --json
mao gate resolve "$GATE_ID" --resolution approve --state-dir /approved/state --json
```

Use `reject` to stop that revision without starting replacement workers. Resume
with the exact same `workflow run` command and session directory. Resolving a
gate alone does not apply a revision. An approval does not carry over to a changed
proposal or state. Explicitly authorized deterministic runtime rerouting does
not open this gate.

## Recovery and Evidence

The session lock prevents concurrent controllers for the same directory.
`session.json` records policy/contract identity, command-call accounting, route
bindings, worker reservations, artifact hashes, revision recovery state, and
compact events. Individual gateway requests/responses are stored under
`commands/`; successful responses are digest-checked and reused without spending
again. An interrupted command is never blindly retried.

Registration and revision use existing idempotency receipts. Pending revisions
are recovered using their original request and state digest. The worker row and
its quota reservation commit together. If only the prepared launch journal
survives, the controller rechecks readiness before trying the same dispatch ID.
Once the worker is registered, the controller observes it instead of starting
another supervisor. It releases the lane only after exit is confirmed.

Final completion commits with a mutation receipt for the verified observation.
A journal entry alone cannot prove that completion committed. On resume, the
controller checks the current observation and rechecks accepted artifacts (and
source delivery, when present). Older completed sessions without this receipt
need operator review rather than automatic recognition as verified.

These controls are crash/replay boundaries, not a hostile-host security system.
Do not let workers modify the controller directory, checker implementation,
registry evidence, or state database. A pending external call needs explicit
operator reconciliation; deleting its journal is not a safe recovery procedure.

### Runtime Recovery

Runtime rerouting is off by default. To permit it, add this to the
contract-bound policy:

```json
{"recovery": {"max_recoveries": 1, "reroute_on": ["INFRA", "QUOTA"]}}
```

`INFRA` excludes the failed routing unit; `QUOTA` excludes its pool for the
session. Both require confirmed worker exit, rejected settlement, released
workspace, and an eligible alternative from the existing allowlist. A runtime
revision preserves accepted work and acceptance criteria, keeps failed attempts
charged, and consumes the configured recovery and replan limits without calling
the planner. Explicit stops, unconfirmed or unexplained exits, and contract
violations do not trigger rerouting. A runtime diagnostic is not a quality
verdict.

For a reproducible comparison, set
`"planning": {"mode": "fixed", "template": "direct"}` (or another explicit
template) instead of the default adaptive planning mode. Fixed planning disables
model replanning, but can still use an explicitly granted runtime recovery.
See [Workflow Benchmark](workflow-benchmark.md) for comparing both modes.

## Codex Pilot Diagnostics

Install the intended release into a virtual environment at its final path. A
venv's console script can retain the original interpreter path after a move;
reinstall into a new venv rather than relocating it. For a shell without the
console script on `PATH`, use the installed interpreter's `python -m mao`.
Pin a real model that is approved for the target account; `mao preflight` does
not prove that the account can use a requested model.

The automatic worker prompt shows the required `evidence` object shape. A
wrong shape still fails validation; correcting the format does not waive
independent acceptance. Use a fresh comparison directory when changing the
prompt instead of mixing old and new benchmark trials.

`workflow run --json` lists `worker_usage` separately from planner `model_usage`.
It records each exited Codex dispatch, including rejected attempts. The sample
contains the requested model and effort, frozen `brief_chars`, and, when the
JSONL log supplies usable counters, `completed_turns`, `input_tokens`,
`output_tokens`, and `cached_input_tokens` if all reported turns include it.
Unreadable, oversized (over 1 MiB), missing, or invalid usage reports are
marked `reported: false`; missing counters are not zero. `brief_chars` measures
only the task brief, not the full model input. These are diagnostics, not
billing evidence or a spend limit. Benchmark summaries aggregate only the
reported input and output token counts, not worker spend.

Verify file, environment and egress restrictions in the same target runtime
before connecting real credentials. A completely offline sandbox demonstrates
no network access, not an allowlist for a live model endpoint.

## Remaining Goal Work

- Effectful tasks inside explicit grants and richer merge-conflict recovery.
- Before a provider/model pilot, verify the effective launch restrictions and
  process environment for a pinned local runtime. Routing eligibility and a
  workspace path do not enforce a read allowlist. Use only approved public or
  synthetic inputs and temporary outputs for the first pilot.
- Freeze the acceptance checks and independently score a simple, a complex,
  and an injected-fault case across direct, fixed, and adaptive planning. Keep
  the auditor blind to the trial arm and controller verdict. Approve the model,
  outbound data, batch spend limit, and stopping conditions before any calls.
- Broader failure recovery beyond opt-in infrastructure/quota rerouting,
  exact usage accounting, and strategy improvements backed by independent results.
- Cross-platform execution, including Linux-only isolation checks.

The full end-to-end autonomous-orchestration goal remains active until those
requirements are implemented and verified at their actual scope.
