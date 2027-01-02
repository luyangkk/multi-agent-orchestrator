# Routing and learning improvement plan

**Status** · [0.7.0](release-0.7.0.md) implements steps 1–6 with offline verification.
[0.8.0](release-0.8.0.md) adds [offline paired fallback replay](workflow-benchmark.md#replay-a-fallback-offline)
to measure how often a second worker independently solves a first worker's failures.
[0.8.1](release-0.8.1.md) improves file-only agy launches and structured usage collection.
The live experiments in steps 7–8 remain deferred. Production gains still require an approved comparison.

## Decision

Start with a read-only diagnosis of why verified feedback is missing or too
sparse to reuse. Improve search independently. Collect compatible observations
before trying a shared predictor. Measure total spend before allowing a
policy to buy another attempt.

Keep the existing separation of responsibilities throughout these changes.

- The selector enforces measured capabilities, permissions, freshness and risk.
  The optimizer assigns eligible workers within principal, pool and call limits.
- Only the coordinator settles independent outcomes. A failure, a missing
  verdict and a failure to launch have different meanings.
- Shared estimates and ML remain optional advice, even in `apply` mode.
  Any change to the deterministic ranking rule gets a separate version and review.
- Freeze policy, features and decisions for replay. Recheck eligibility at
  launch. Resume old sessions under their original rules. Keep the Python 3.9+
  runtime free of mandatory third-party dependencies.

## Baseline before the changes

Small synthetic checks against the earlier implementation isolated four effects.
They measure code behavior only.

| Check | Result | Design consequence |
| --- | --- | --- |
| Keep the target fixed. Vary only `example_contract().request` across 50 inputs, then repeat varying only the first acceptance description. | [Learning](../mao/orchestration/learning.py) produces 1 and 50 distinct scopes respectively. Both sets produce one distinct [advisor](../mao/orchestration/advisor.py) feature vector. | Track fragmentation and feature diversity separately. A scope or CLI version change leaves the original receipts intact. |
| Fix one gate at lower bound 0.75 and threshold 0.55. Compare 5/5 and 50/50 successes. | Both yield a ranking margin of 0.30. The [selector](../mao/selector.py) computes respective lower bounds of 0.6813 and 0.9559 for those success counts. | Test a sample-size-sensitive correction. A node verdict and a per-dimension gate measure different events. |
| Give every node of the seven-node `deliberation` template the same candidates, one principal per unit, equal gates, effort and one-second P90. Use normal risk, four parallel workers, one four-lane worker pool and a separate verifier pool with ten allowed checks. | [Search](../mao/orchestration/optimizer.py) takes 4,532 steps for four candidates per node. Five and six each hit 20,000 steps for quality, balanced and economy. A feasible result exists in each case. | Optimize pruning and tie handling. Truncation leaves optimality unresolved and prevents applying a truncated feedback proposal. |
| Inspect the [capability suite](capability-evaluation.md) and [workflow benchmark](workflow-benchmark.md). | The 20 public cases cover mechanical execution, review and research. Trials run serially without production pool reservations. The workflow benchmark already supports separate auditors and rotating arms. | Extend both tools. Actual saturation, contamination, comparative quality and savings still need measurement. |

## Delivery order

Each row can be reviewed separately. P0 covers prerequisites for P1.
No row authorizes live experiments or spending.

| Priority | Change | Depends on | Exit condition |
| --- | --- | --- | --- |
| P0 · 1 | Diagnose cold starts and simplify the pilot | Existing status, preview and shadow reports | An operator can identify the first missing prerequisite without launching a model. |
| P0 · 2 | Strengthen bounded assignment and add optional family separation | Existing optimizer | Small cases match an exhaustive oracle. The five-candidate fixture completes under the unchanged cap. |
| P0 · 3 | Record comparable pre-decision context and decision time | 1 | A new record can be replayed without task text or future labels. Historical exports and sessions remain usable. |
| P0 · 4 | Compare ranking rules and shared advice offline | 3 for shared advice | Reproducible coverage, abstention and paired validation results, including an explicit insufficient-data result. |
| P1 · 5 | Normalize usage and estimate cost | Can proceed alongside 3 | Metering completeness and total estimated spend are visible per attempt and workflow. |
| P1 · 6 | Expand evaluation and run controlled comparisons | 1, 2 and 5 for cost comparisons | Reproducible independent results with equal budgets, denominators and uncertainty. |
| P2 · 7 | Trial one pre-authorized escalation | 2, 5 and 6 | Budget, crash recovery and independent acceptance pass fault injection before any opt-in live trial. |
| P2 · 8 | Consider randomized trials and off-policy evaluation | 3 and 6, separately authorized | The report declines unsupported comparisons and can recover a known effect on synthetic logged decisions. |

## 1. Make the first missing prerequisite visible

Extend [learning status](../mao/cli/learning.py) and the
[pilot helper](../scripts/shadow_pilot.py) in two small changes.

1. Add a summary to the existing read-only status command. Count distinct
   runs, exact `(scope, group)` pairs, singleton pairs, eligible rows in
   feedback-ready pairs, groups with both outcomes, distinct feature vectors
   per group and the distribution of ML validation statuses. Report the
   numerator and denominator of each rate. Use null for an empty denominator.
   Reuse [dataset](../mao/orchestration/dataset.py) eligibility and grouping.
   Do not rescan history or refit a second model for this summary.
2. Add one offline pilot preview that accepts an existing approved setup or
   uses disposable fixtures. Show capability, file permission and quality
   gate failures from the optimizer, then shadow registrations, eligible
   labels, feedback readiness and ML validation as separate stages. Use
   [shadow observations](../mao/orchestration/shadow.py) for actual voting
   abstentions. A valid model can still abstain on a single candidate. Mark
   missing instrumentation as unknown. A database alone cannot explain a
   blocked preview. A preview cannot supply training labels.

**Acceptance tests.** Cover an empty database, a blocked preview, unrecorded
dispatches, duplicate slices, missing final acceptance, 50 singleton groups,
one repeated group, a constant feature vector and missing historical metadata.
Reconcile eligible counts with JSONL under the same snapshot. Test human
and JSON output. Verify zero dispatches, network calls and production writes.
Document one reproducible preview and a separate, budgeted execution path.
Aim for a first preview or actionable blocker in two commands within three
minutes of installation. Measure this on a clean installation. Keep execution
and any paid capability trials separately authorized.

## 2. Keep search bounded and independence explicit

Add forward checking for remaining domains after principal and capacity
constraints. Compute optimistic bounds in the actual lexicographic order
for each strategy. Bound mean margin using the best remaining candidates.
Use a critical-path lower bound only when durations justify it. Preserve
stable tie order and the existing `first_fit` behavior. Compare feasible
solutions, ranks and deterministic winners against exhaustive search on
small DAGs. Include unknown durations, repeated failures, reserve floors,
shared pools, infeasible plans and forced truncation.

The worker simulator already models lane contention among selected workers.
Keep its label as worker time. Distinguish completed and running bindings
before estimating residual work. Include verifier service and shared-pool
waits only in a separately validated end-to-end estimate.

Offer opt-in family separation for specified role pairs. Enforce it across
the assignment, including frozen and retired participants, and recheck at
launch. Preserve mandatory principal independence. Fail explicitly on unknown
family or infeasibility under a strict policy. Test same-family distinct
principals, registry changes and revision replay. A family label is an
operator assertion and does not guarantee independent errors.

## 3–4. Test generalization without changing dispatch

**Capture.** Keep exact scope and group for v1 ranking and audit. Store a
versioned, allowlisted context at decision time. Start with task family,
workflow role, dimension set, coarse task signals, acceptance count, DAG
depth and optional size buckets from approved source inventory. Compute all
features before selection. [Routing](../mao/orchestration/routing.py) currently
computes initial context size after solving. A later worker brief can contain
upstream results. Exclude both until a pre-selection value can be reproduced.
Exclude paths, symbols, source text, verifier output and raw commands.

Bind a comparison to an explicit project and trust boundary, risk,
sensitivity, verifier identity and grading protocol, task family, role,
dimensions and compatible execution conditions. Keep model, effort, adapter,
profile and CLI versions attributable. Start with exact versions and timeout.
Test broader version compatibility only in a separate drift study. Unknown
historical boundaries stay in the exact path. Preserve optional pseudonymization
and add fixtures for old records, inconsistent fields and alias changes.

**Estimate.** First compare v1 against a bounded deterministic correction
using a smoothed or conservative estimate of the same node outcome. Report
the original gate margins separately. Test 0/5, 5/5, 50/50 and mixed
thresholds. Preserve minimum runs and the ±0.10 cap. Simulate changed choices
and fallback rates without assigning outcomes to unchosen candidates.

For the advisory experiment, start with one compatible parent class and
an exact subgroup. Estimate the parent rate from other runs outside that
subgroup. Shrink the local estimate toward it, reporting both sample counts.
Keep one contribution per run and target within a class. Fit any smoothing
parameters on training folds only. Compare against a training-only constant,
the exact-group predictor and then a shared regularized logistic model with
model and effort features. Keep unfamiliar or incompatible contexts visible
as abstentions. Retain the current time window during the comparison.

**Validate.** Use [rolling time splits](https://robjhyndman.com/hyndsight/tscv/)
by run. Train only on labels available strictly before the decision cutoff.
Keep a whole run in one fold. Report first-seen scopes separately from
recurring scopes. Check that changing future labels cannot alter earlier
predictions. Compare Brier loss on the same executed, graded cases and
publish coverage on all eligible cases. Include a fallback baseline on
abstentions so lower coverage cannot masquerade as improvement. Report
paired uncertainty by run or time block and break results down by risk.
Predeclare the minimum useful gain and sample requirements before a trial.
With insufficient data or an inconclusive interval, retain v1. A predictive
gain alone never authorizes a routing change.

## 5–6. Measure the whole workflow

- Extend the existing [AdapterOps](../mao/adapters.py) and
  [GatewayProviderOps](../mao/orchestration/model_gateway.py) descriptors
  with supported effort and usage capabilities as appropriate. Share parsers
  between capability trials and workflows. Test known provider fixtures,
  nested cache and reasoning counters, cumulative events, partial records
  and retries. Leave unreported usage unknown. Count inclusive totals once.
- Keep observed usage, estimated price and enforceable spend limits distinct.
  Bind estimates to a dated price schedule, currency and model identity.
  Include planner, workers, retries and verifier costs. Report incomplete
  totals and subscription usage separately. Preserve scarcity for quota
  management. Only compare costs at comparable coverage.
- Keep the public smoke cases. Add seeded, versioned multi-file and
  adjudication cases with independent graders. Separate long-context text
  from multimodal evidence. Require an appropriate isolated runner before
  executing generated code. Parallel trials need explicit concurrency and
  pool limits, resumable trial IDs and deterministic aggregation.
- Compare a pinned single worker, static routing and the candidate strategy
  on matched tasks with the same independent audit, limits and tools.
  Keep synthetic and benchmark state separate from production. Report
  attempts, unresolved outcomes, audited completion per assigned task,
  P90 elapsed time and total spend per audited success including failures.
  Publish the task mix, versions, budgets and paired intervals even for
  negative results. Treat 50 distinct tasks as a pilot milestone.

## 7–8. Limit the first live experiments

**Escalation.** Start with a low-risk, objectively checkable report and one
extra attempt. Require an explicit policy covering both routes, verifier,
scope, call and time ceilings and any enforceable cost cap. Reserve the
worst case before launching. Preserve the [revision rules](../mao/orchestration/planning.py)
that require leaving solo on quality failure. Keep runtime recovery separate.
Only a decisive independent quality failure can trigger the approved change.
Pass allowlisted failed criterion IDs. Unknown outcomes, changed permissions,
insufficient budget or a changed plan stop automatic escalation. Test crashes
before and after reservation, registration and settlement. Resume must
never duplicate an attempt. Count the first failure and final result separately.

Measure the second attempt's pass rate **on first-attempt failures**.
With 80% initial success, a 99.6% final rate requires 98% success on that
remaining 20%. A standalone 98% score does not establish that rate.

**Exploration.** Prefer a separately authorized randomized comparison between
two fully feasible workflow policies on low-risk tasks. Log the candidate
set, policy versions, assignment probabilities, realized draw and overrides
before execution. Keep the same assignment on resume. Analyze by assigned
arm including failures. Never infer a joint DAG probability by multiplying
independent node preferences.

For deterministic choices, a selected action with probability one leaves
alternatives with zero support. [Research on deficient support](https://arxiv.org/abs/2006.09438)
explains the limitation for inverse propensity weighting. Require overlap,
effective sample size and weight diagnostics before reporting off-policy
estimates. Withhold unsupported comparisons even with a fitted outcome model.

## Revisit only with evidence

| Proposal | Trigger for reconsideration |
| --- | --- |
| Four-level pooling, time decay, change detection or a new numerical solver | Compatible data exposes drift, residual calibration errors or a measured fitting bottleneck. |
| External solver or normalized SQLite projections | Benchmarks show persistent truncation or excessive end-to-end time and memory after pruning and batching. Include database copying, status, both export modes and shadow joins. Preserve receipt replay and test migration parity. |
| Free-form automatic execution, dynamic replanning or new providers | Demonstrate a specific user need with a reviewable policy preview, explicit grants and provider-specific replay guarantees. Never auto-run discovered commands or blindly retry requests with unknown outcomes. |
| Public leadership or cost-saving claims | Publish independently reproducible measurements with prespecified baselines. Treat speed and savings targets as hypotheses until measured. |
