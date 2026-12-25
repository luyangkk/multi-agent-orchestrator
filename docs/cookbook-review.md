# Claude Cookbook Review

Reference: [Claude Cookbook](https://platform.claude.com/cookbook/).
This review separates reusable design ideas from provider-specific SDK adoption.
The mao runtime remains Python 3.9+, zero-dependency, and adapter-neutral.

## Applied Ideas

| Cookbook pattern | Application in mao | Deliberate boundary |
| --- | --- | --- |
| [Orchestrator-workers](https://platform.claude.com/cookbook/patterns-agents-orchestrator-workers) | Model-generated task decomposition compiles to a validated graph rather than an arbitrary script. Managed revisions use actual state and keep started work immutable. | The model proposes; deterministic validation and the coordinator retain authority. |
| [Evaluator-optimizer](https://platform.claude.com/cookbook/patterns-agents-evaluator-optimizer) | Per-criterion structured feedback identifies which checks failed or remain unverified, supporting targeted revisions instead of repeating the original prompt. | Iterations are bounded by calls/replans. A model's self-reported pass never settles an outcome. |
| [Context engineering](https://platform.claude.com/cookbook/tool-use-context-engineering-context-engineering-tools) | Role-local context, pinned contracts, artifact references, immutable digests, and compact monitoring summaries avoid forwarding the entire conversation to every worker. | No automatic model-side memory writes or lossy compression of mandatory requirements. |
| [Tool evaluation](https://platform.claude.com/cookbook/tool-evaluation-tool-evaluation) | Malformed-input tests, realistic execution fixtures, failure injection, and independent outcome checks supplement happy-path tests. | Offline fixtures validate software behavior, not production model quality. |
| [Agent SDK observability](https://platform.claude.com/cookbook/claude-agent-sdk-02-the-observability-agent) | SQLite-derived projections distinguish execution, receipt, review, and settlement; snapshots expose gates and required operator actions. | No mandatory SDK migration, daemon, or provider credential requirement. |

The cookbook examples are useful starting points, not a reason to copy an
unbounded loop, store raw internal model reasoning, or weaken existing permission
and acceptance requirements. mao stores concise decisions, evidence, and
observable transitions.

## Structured Feedback

Each context now includes a `result_example` with:

- The node and contract digests.
- A summary and an entry for every assigned acceptance criterion.
- `pass`, `fail`, or `unverified` per criterion.
- Specific evidence sources and observations.
- Explicit blockers.

```bash
mao workflow feedback --plan plan.json --node execute \
  --file result.json --json
```

The inspector rejects missing/repeated criteria, stale node/contract identities,
and unsupported pass claims without cited evidence. It returns either
`clarify_or_revise` or `independently_verify`. It always reports
`semantically_verified=false`: checking the JSON shape does not prove a citation,
test, or conclusion is correct.

The coordinator can feed unresolved criterion IDs and notes into a bounded
revision request. An independent reviewer still reproduces the checks and uses
the normal outcome-v2 evidence and seal. This feedback path does not call models,
fetch sources, start workers, or change the database.

## Further Improvements Worth Evaluating

1. **Matched-limit benchmarks.** The [benchmark runner](workflow-benchmark.md)
   compares direct execution with context controls, fixed collaboration, and
   adaptive planning under the same configured limits. An independent auditor
   separates confirmation, false acceptance, and unknown results. A raw
   no-context baseline and live quality, spending, and intervention measurements
   are still future evaluation work.
2. **Adapter-aware usage accounting.** Prefer actual provider/harness usage data
   where available. Character sizing and node-attempt counts remain conservative
   local bounds, not exact token or billing limits. Keep planning/retrieval costs
   visible as separate overhead.
3. **A verified reusable fact store.** Store only independently checked facts with
   provenance, scope, source digest, expiry, and revocation. Never promote an
   agent's summary directly into authoritative long-term memory.
4. **Optional provider-native structured output.** Native OpenAI/Anthropic
   planning gateways now request schema-constrained proposals while retaining
   the portable CLI compiler as the authority. Unsupported models, refusals,
   truncation and malformed replies fail visibly; they never trigger a hidden
   provider switch or retry. Provider-reported planning usage is retained when
   available. Actual provider calls still require a separately authorized pilot.
5. **Opt-in dispatch automation.** The first [authorized automatic workflow
   slice](autonomous-workflows.md) now reuses live-state reconciliation, actual
   routing gates, budget reservations, normal WorkerManager launches, and
   independent acceptance for local reports and explicitly granted isolated
   source edits. Accepted source snapshots flow through cumulative merge checks
   to a separately verified delivery, without updating the original working
   files or HEAD. Effectful automation still needs its own integration.

These are recommendations, not claims of native provider integration or measured
quality improvement. Automation requires explicit execution grants; no read-only
workflow command silently calls models or spends quota.
