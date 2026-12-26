# Adaptive Workflows (`workflow-v1`)

Keep simple tasks simple, add collaboration for a stated reason, change strategy
after failure, and keep the definition of done stable.

This source checkout adds an **advisory orchestration layer**, not a second
execution engine. Its offline commands compile task contracts, validate model-proposed DAGs,
selects role-local context, produces portable task bundles, and recommends next
actions. These offline commands do not call a model, open `.mao/state.db`, launch workers, reserve
quota, approve gates, or settle outcomes. The existing coordinator and mao
execution/acceptance APIs retain those authorities. Explicit [live commands](live-workflows.md)
add transactional registration, database observations, and guarded reconciliation.

Check for `workflow-v1` in `mao --version --json`. Older installed releases may
not have it; use a matching source checkout, never silently upgrade an install.

## 1. A Small End-to-End Example

Run these commands from the checkout, replacing `./bin/mao` with your installed
entry point only if it advertises `workflow-v1`:

```bash
./bin/mao workflow example --json > contract.json
./bin/mao workflow plan --contract contract.json --json > plan.json
./bin/mao workflow validate --plan plan.json --json
./bin/mao workflow snapshot --plan plan.json --json > snapshot.json
./bin/mao workflow tick --plan plan.json --snapshot snapshot.json --json
./bin/mao workflow context --plan plan.json --node execute --json
./bin/mao workflow bundle --plan plan.json --output-dir workflow-bundle --json
```

The example is read-only with respect to project source. Review its original
request, scope, acceptance criteria, and budget before adapting it to real work.
Artifact-output access must still be explicitly approved at dispatch.

The bundle contains:

```text
workflow-bundle/
  plan.json
  manifest.json
  nodes/
    execute/TASK.md
    execute/context.json
    review/TASK.md
    review/context.json
```

`manifest.json` includes registration **argv arrays**, in dependency order, for
the existing `mao run create` and `mao task create` commands. These are not
executed. Inspect them, choose an explicit `--state-dir`, and register tasks only
when ready. The output directory must not already exist; existing files are
never overwritten. Validation happens before directory creation. A filesystem
failure can leave an incomplete directory. The final `manifest.json` is published
by atomic rename only after all artifacts and its complete JSON have been written;
an interrupted write can leave `.manifest.json.tmp` but not a completion marker.
Do not automatically retry into a partially written directory.

The initial review context is intentionally **not ready**: it has no accepted
upstream artifact. Regenerate its context immediately before its eventual
dispatch. Never launch a task just because a scaffold `TASK.md` exists.

## 2. Let the Coordinator's Model Compile the Input

Create `intent.json` with exactly these fields:

```json
{
  "request": "Inspect the parser change and identify missing regression tests. Do not edit source.",
  "scope": {
    "read_paths": ["src", "tests"],
    "write_paths": [],
    "tools": ["files"],
    "sensitivity": "internal"
  },
  "risk": "low",
  "budget": {
    "max_nodes": 12,
    "max_agent_calls": 16,
    "max_replans": 2,
    "context_chars": 24000,
    "reserved_output_chars": 4000
  }
}
```

```bash
./bin/mao workflow intake --input intent.json --json > intake.json
```

Give `system`, `intent`, and `output_example` from this request to the existing
coordinator model. Save its JSON contract as `contract.json`. This uses the
model already coordinating the session; the CLI needs no provider SDK or new
credentials. The model extracts goals, non-goals, criteria, task signals, and
blocking questions. It must copy the original request, scope, risk, and budget
exactly. The coordinator checks semantic fidelity, especially that criteria do
not omit user requirements.

```bash
./bin/mao workflow plan --contract contract.json --intake intake.json --json > plan.json
```

`--intake` checks that those four immutable fields did not drift. Intake and plan
digests detect accidental modification; they are **not signatures, authorization,
or evidence that the model's interpretation is correct**. The intake is a
coordinator-controlled record. A revised user goal or approval requires a new
explicitly reviewed contract, not a quiet plan patch.

For opt-in requirement coverage, put the coordinator-approved list in the
intake and preserve it exactly in the compiled contract. For example, these
are the additional contract fields (the rest of the contract is unchanged):

```json
{
  "requirements": [{"id": "R1", "description": "Show which changes are covered by tests."}],
  "acceptance": [{"id": "coverage", "description": "List a test or a gap for each change.",
                  "requirement_ids": ["R1"]}]
}
```

Use `workflow plan --intake` for these contracts. Each criterion must reference
at least one known requirement, and the union of those links must cover the
approved list. The coordinator still checks that each link is meaningful.

For manual outcome-v2 dispatch of a registered linked plan, preserve the base
profile checks and add a `reviewer` check with `required: true` for each
criterion assigned to the node. Use `criterion-<acceptance-id>` as its ID and
set `params` to the exact `contract_digest` from the plan and `requirement_ids`
from the criterion. Dispatch checks the selected TaskSpec version. Settlement
requires a current passing independent review for each check; a pass on the
profile's aggregate `review` alone is insufficient. Automatic execution
prepares and pins this TaskSpec and records those reviews from its normal
independent checker call. The execution policy's `contract_digest` must cover
the coordinator-approved contract, including its requirement links.

## 3. Let the Model Propose a Workflow

```bash
./bin/mao workflow templates --json
./bin/mao workflow request --contract contract.json --json > planner-request.json
```

Give the request to the coordinator model and save its proposal to
`proposal.json`. The exact output shape is:

```json
{
  "template": "direct",
  "rationale": "One execution pass and independent review are sufficient.",
  "nodes": [
    {
      "id": "execute",
      "role": "worker",
      "instruction": "Inspect the parser and tests; cite coverage gaps.",
      "depends_on": [],
      "acceptance_ids": ["criterion-1"],
      "evidence_ids": []
    },
    {
      "id": "review",
      "role": "reviewer",
      "instruction": "Independently verify the assessment against the original request.",
      "depends_on": ["execute"],
      "acceptance_ids": ["criterion-1"],
      "evidence_ids": []
    }
  ]
}
```

Replace criterion identifiers with those actually in the contract.

```bash
./bin/mao workflow plan --contract contract.json --proposal proposal.json \
  --intake intake.json --json > plan.json
```

Without `--proposal`, a deterministic baseline selects a template from the
contract's task signals. It does not pretend to infer task semantics itself.
The model may add bounded investigation nodes, specialize independent slices,
or select another supported pattern. The validator rejects cycles, missing
dependencies, orphan work, unknown fields, missing final review, incomplete
criterion coverage, excessive nodes/calls, or broken pattern invariants.

`max_agent_calls` bounds declared execution-node attempts, including retired
failed attempts. This offline layer cannot meter calls made by the external
coordinator model, retrieval, or the underlying provider. Reserve and track that
coordination overhead separately; this is not a provider billing limit.

| Template | Intended use | Structure |
| --- | --- | --- |
| `direct` | Clear, bounded work | Execute → independent review |
| `parallel` | Genuinely separable slices | Parallel workers → synthesis → review |
| `deliberation` | Ambiguous or coupled decisions | Blind proposals → cross-critiques → adjudication → execution → review |
| `investigation` | Unknown cause | Observations → hypotheses → experiment → fix → review |
| `improvement` | Explicit evaluative criteria | Draft → critique → revision → review |

Model-produced instructions still need semantic review. JSON/DAG validation does
not establish that a proposed experiment is safe or an implementation is sound.
Templates add roles, never permissions. Different role names are not proof of
different principals. The coordinator must use registry identities and the
existing selector, preserve scarce reviewers, and apply its normal decision card.

## 4. Context Is a Versioned Artifact

A catalog is `{"items": [...]}`. Each item has:

```json
{
  "id": "parser-tests",
  "kind": "evidence",
  "status": "unverified",
  "source": "tests/test_parser.py:40",
  "content": "An excerpt or faithful summary with its limitations.",
  "priority": 80,
  "sensitivity": "internal"
}
```

Allowed statuses are `verified`, `inferred`, `unverified`, and `refuted`. Labels
are supplied by the coordinator; the compiler does not turn them into proof.
Keep counterevidence and unresolved disagreements. Do not put credentials in
contracts, plans, prompts, or catalogs.

Artifacts additionally require `producer` (an upstream node ID),
`producer_digest` (the SHA-256 digest of the canonical node JSON), and
`settlement_ref` (the same independent settlement reference as the snapshot).
An artifact is usable only when the supplied snapshot marks its producer
accepted and the reference matches. Obtain these values from actual coordinator
observations, not from the worker claiming completion.

```bash
./bin/mao workflow context --plan plan.json --node review \
  --catalog catalog.json --snapshot snapshot.json --json > context.json
```

The compiler:

- Pins the original contract and node instructions; never summarizes away scope
  or acceptance.
- Requires explicitly named `evidence_ids`, and pins available direct-parent
  artifacts. Missing upstream artifacts leave `ready=false`.
- Hides artifacts from sibling/future nodes, preserving blind first proposals.
- Rejects required evidence with stale producer/settlement identity or excessive
  sensitivity.
- Adds optional evidence by priority, with deterministic ID tie-breaking.
- Records digests, provenance, status, omitted items, and retrieval references.
- Fails rather than silently truncating mandatory material.

Budgets use Unicode **characters**, not model tokens. `reserved_output_chars`
reduces the available generated-brief budget. This is an offline sizing bound,
not a guarantee about a model's tokenizer or extra harness prompt/tool overhead;
choose a conservative allowance per adapter. Sources are supplied excerpts:
there is no automatic file crawl, network retrieval, or vector database.

Each context also includes a structured result example. Use `workflow feedback
--plan plan.json --node <id> --file result.json --json` to check criterion coverage
and surface unresolved findings before requesting a revision. This validates
the feedback structure, not its truth. See the [Cookbook Review](cookbook-review.md).

## 5. Observe, Then Replan Locally

`workflow snapshot` only creates an empty snapshot for an unstarted initial
plan. Later snapshots must come from the coordinator's current observations.
The complete shape is:

```json
{
  "plan_digest": "<exact current plan_digest>",
  "source": "Coordinator readback of actual dispatch and settlement records",
  "nodes": {
    "execute": {
      "status": "accepted",
      "attempts": 1,
      "principal_id": "author-principal",
      "settlement_ref": "<actual independently sealed settlement reference>"
    },
    "review": {
      "status": "pending",
      "attempts": 0
    }
  }
}
```

Statuses are `pending`, `running`, `accepted`, `failed`, and `blocked`. Here
`blocked` describes an attempted worker; an unlaunched task waiting on a gate
remains pending and is still subject to actual mao gate checks. A receipt
status such as `completed` is deliberately not accepted here. Count every
attempt, including infrastructure failures; they consume budget even when they
are not evidence of low model quality. Classify failures using existing
`INFRA`, `QUOTA`, `TRUNCATION`, `QUALITY`, and `CONTRACT_VIOLATION` categories.

```bash
./bin/mao workflow tick --plan plan.json --snapshot snapshot.json --json
./bin/mao workflow request --contract contract.json --plan plan.json \
  --snapshot snapshot.json --json > replan-request.json
./bin/mao workflow revise --plan plan.json --snapshot snapshot.json \
  --proposal revised-proposal.json --reason "New evidence invalidates one hypothesis" \
  --json > revised-plan.json
```

Ordinary readiness transitions need no model call. A failure recommends runtime
recovery, context rebuilding, bounded replanning, or pausing according to its
class. Budget exhaustion and missing user answers stop recommendations to launch.

Revisions preserve the original contract, link to their parent digest, freeze
started node definitions and principal attribution, and preserve spent attempts.
Only pending work can be rewritten in place. Replace terminal failed/blocked
nodes with new identities; their definitions, authors, and costs stay in retired
history. Do not reuse retired IDs. Never mutate a running task's brief. Confirm
worker exit and reconcile external effects before treating a failure as terminal.

A revision file does **not** edit a live mao DAG. For a managed run, use
`workflow observe` and `workflow reconcile` as described in [Live Workflows](live-workflows.md).
For manually registered runs, reconcile with the existing guarded APIs.
Bundle registration arrays describe a fresh run, not an automatic migration.

## 6. Acceptance and Integration Boundaries

The workflow contract is planning metadata, not a replacement for outcome-v2
`TaskSpec`. At dispatch, render the appropriate profile, workspace, checks, and
effects using existing APIs. No workflow command accepts a worker's claim or
grants a filesystem/tool permission.

The reviewer node prepares evaluation evidence. Its presence does not authorize
it to call `finish`, and it must not recursively create reviewers of reviewers.
The coordinator observes artifacts, records independent reviews against current
subject digests, and seals acceptance using normal outcome APIs. High-risk work,
material direction changes, external side effects, and quota exceptions retain
their existing user gates.

Snapshots are explicit **advisory input**, not authenticated reads of SQLite.
Even an all-accepted snapshot yields `ready_for_run_verification`, never an
automatic completed run. Snapshot checks catch missing identities, broken
dependencies, reviewer/adjudicator conflicts, stale plan revisions, and budget
resets; they are not a replacement for checking actual state.

## 7. Evaluation and Next Stage

Tests cover deterministic plans, dynamic model proposals, bounded revisions,
independence including retired authors, stale contexts, mandatory information
budgets, no-DB behavior, structured CLI failures, and real registration with the
existing DAG.

Before enabling an automatic controller, compare under the same task contracts
and total budgets:

1. Existing coordination.
2. Contract/context compilation only.
3. Fixed multi-agent templates.
4. Model-proposed adaptive workflows.

Measure first-pass acceptance, false acceptance, human interventions, total
calls/cost, latency, and duplicate side effects after recovery. Test injected bad
evidence, stale artifacts, conflicting identities, exhaustion, and interrupted
operations. Do not claim quality improvements from synthetic schema tests alone.

The opt-in [live layer](live-workflows.md) now supplies consistent database
projections, transactional plan-to-run reconciliation, and bounded foreground
monitoring. Automatic model invocation and dispatch remain outside this layer.

## Design References

- [Anthropic: Building effective agents](https://www.anthropic.com/engineering/building-effective-agents):
  simple composable workflows, orchestrator–workers, and evaluator–optimizer.
- [Anthropic: Effective context engineering for AI agents](https://www.anthropic.com/research/effective-context-engineering-for-ai-agents):
  deliberate context selection, just-in-time retrieval, and durable summaries.
- [Anthropic cookbook: Orchestrator–workers](https://platform.claude.com/cookbook/patterns-agents-orchestrator-workers):
  model-driven task decomposition rather than a fixed set of subtasks.
- [Anthropic: Demystifying evals for AI agents](https://www.anthropic.com/research/demystifying-evals-for-ai-agents):
  task-level outcomes and reproducible evaluations, not just agent self-reports.
