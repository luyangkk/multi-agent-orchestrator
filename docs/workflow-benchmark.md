# Workflow Benchmark

`mao workflow benchmark` compares planning strategies on the same contract,
routing inputs, verifier, and configured limits. Each trial has its own state
database and output directory. A separate auditor checks the result to distinguish
workflow completion from independent confirmation.

To compare individual models and effort tiers before they have routing
history, start with [capability evaluation](capability-evaluation.md).

## Run a Suite

```bash
mao workflow benchmark --suite /approved/suite.json \
  --output-dir /approved/benchmark --execute --json
```

The command can launch workers, run commands, and spend model quota. `--execute`
approves the whole matrix, not just the first trial. Use offline fixtures for
smoke tests. Before a live run, approve the models, data scope, checker commands,
and total spend; per-trial call caps do not enforce a shared provider account or
dollar cap.

The suite has these fields:

| Field | Value |
| --- | --- |
| `schema_version` | `1` |
| `site` | Approved registry export (nodes, units, profiles, and quota pools) |
| `cases` | 1–8 objects with unique `id`, an existing workflow `contract`, and a contract-bound `policy` |
| `arms` | 2–5 objects with unique `id`, a `planning` override, optional routing `strategy` and optional `unit_id` for fixed solo |
| `repetitions` | 1–5 repetitions per case and arm |
| `max_runs` | Exactly `cases × arms × repetitions`, at most 40 |
| `auditor` | Absolute executable `command` argv, `pool_id` from `site`, distinct `principal_id`, and `timeout_sec` |

For example, use these `arms` to compare direct execution with its normal
context and acceptance checks, a fixed collaboration template, and adaptive
planning:

```json
[
  {"id": "direct", "planning": {"mode": "fixed", "template": "direct"}},
  {"id": "fixed-team", "planning": {"mode": "fixed", "template": "parallel"}},
  {"id": "adaptive", "planning": {"mode": "adaptive"}}
]
```

To isolate assignment quality, hold planning fixed and vary only the strategy.

```json
[
  {"id":"baseline","planning":{"mode":"fixed","template":"direct"},"strategy":"first_fit"},
  {"id":"ranked","planning":{"mode":"fixed","template":"direct"},"strategy":"quality"}
]
```

Rows include the requested strategy and per-revision decisions. Both arms
enforce pool capacity and independent acceptance. All other policy settings
come from the same case.
Choose a fixed template that fits the tasks and budget, and keep the same
[runtime recovery grant](autonomous-workflows.md#runtime-recovery) across arms
when testing planning rather than recovery. The direct arm is **not** a
no-context baseline. Arm order rotates by repetition.

### Compare a pinned model with routing

Put the reference arm first. For a low-risk, solo-eligible contract use
an approved unit with exactly one registered effort. For example,
`{"id":"single","unit_id":"writer","planning":{"mode":"fixed","template":"solo"}}`.
All original gates and the independent verifier remain active. For a
diagnostic audit, the checker must inspect the solo deliverable directly.
For a local offline rehearsal from the checkout, run
`python3 -m unittest tests.test_workflow_benchmark.BenchmarkTests.test_priced_pinned_and_routed_arms`.

The `paired` report matches trials by case and repetition. Deltas subtract
the first arm from each candidate. The primary outcome is a controller pass
confirmed by the independent auditor. Every assigned trial counts. At five
or more cases, the descriptive interval resamples case means 500 times with
a fixed seed. Repetitions stay together. Small suites are exploratory.

With [pricing](autonomous-workflows.md#usage-and-price-estimates) enabled,
include an auditor command price. The report counts priced trials and pairs.
Complete coverage is required for `mean_usd_delta`, `estimated_total_usd`
and `estimated_usd_per_confirmation`. The last metric includes the cost
of failures and is null with zero confirmations. `p90_elapsed_seconds`
uses timed controller runs only and excludes independent audit time.

## Replay a fallback offline

How often did B solve the same tasks that A failed? Check for
`workflow-fallback-v1` in `mao --version --json`. To rehearse from the checkout
with fake workers in a temporary directory, run

```sh
python3 -m unittest -v tests.test_workflow_benchmark.BenchmarkTests.test_cli_replays_verified_fallback_without_side_effects
```

For real measurements, select tasks and both arms **before** looking at
outcomes. Give each distinct task one case ID and use repetitions for repeated
attempts. Include easy tasks as well as likely failures. Use the same frozen
inputs, acceptance criteria, verifier and auditor for both arms. Keep answers
in the checkers. Start with low-risk, objectively verifiable, solo-eligible
reports such as checking a command index against a parser snapshot.

In each case policy, add `"record_evidence": true` to `routing`. Omit
`workspace` and `recovery`. Fixed planning disables adaptive replanning.
Set `contract.budget.max_replans` to zero when preparing a new suite and bind
the policy to the resulting contract digest. Use two approved units with
distinct adapter/model/effort combinations and one effort each. If the provider
reports a served model, it must match the pin. Replay rejects ambiguous
multi-model usage and different served names, including aliases. For example,
the following `arms` array with eight cases and one repetition requires
`max_runs` of 16. Each trial has its own verifier and an additional audit.

```json
[
  {"id":"A","unit_id":"worker-a","planning":{"mode":"fixed","template":"solo"}},
  {"id":"B","unit_id":"worker-b","planning":{"mode":"fixed","template":"solo"}}
]
```

Collect measurements with the separately authorized [suite run](#run-a-suite).
On the completed matrix, pass the two **arm IDs** in primary, fallback order.
Swapping them answers a different question.

```sh
mao workflow benchmark --suite /approved/suite.json \
  --output-dir /approved/benchmark --replay-fallback A B --json
```

Omit `--json` for a compact terminal table with confirmed counts, unknowns,
false acceptances, estimates and pricing coverage.

This read-only command excludes `--execute`. It checks the original suite and
directory against `benchmark.json`, verifies each recorded measurement digest
and matches by case and repetition. It reads no state databases, launches no
commands and writes no files. Keep the ledger and trial directories private.
The digests detect changes relative to the trusted ledger. The aggregate
`report.json` is unnecessary for replay. Incomplete matrices, mismatched
targets and older measurements without `first_attempt` cannot supply a
comparison. Existing suites still resume under their original grants.

### Reading the results

Each eligible measurement freezes `first_attempt` before the separate audit.
Only an independently verified rejection with an eligible first-attempt
negative label triggers B. A generic `QUALITY` event, missing evidence, a
quota failure, a timeout or a later audit failure cannot trigger it.
Confirmation requires a sealed, accepted positive label, final controller
acceptance and an audit pass. An audit failure on an accepted answer is a
false acceptance. An unavailable audit on an accepted answer remains unknown.

| Fields | Interpretation |
| --- | --- |
| `cases`, `pairs`, `trigger_cases`, `triggers` | Distinct cases and all repetitions, then the same counts for verified failures of A |
| `rescued`, `rescue_rate`, `trigger_unknown` | B confirmations divided by all triggers, including unknown B results. Zero triggers yield `no_verified_failures` and a null rate. |
| `confirmed_*`, `unknown_*`, `false_acceptances_*`, `confirmation_rate_*` | Suffixes `a`, `b` and `replay` compare A alone, B alone and A with conditional B. All assigned pairs count in each rate. |
| `unknown_reasons_*` | Counts by cause, including unstarted work, quota failures, incomplete verification and unavailable audits |
| `confirmation_rate_delta_vs_b`, `case_bootstrap_interval_95` | Replay minus B in rate units. With at least five cases, a seeded bootstrap resamples case means, keeping repetitions together. |
| `usd_a`, `usd_b`, `usd_replay`, `usd_delta_vs_b` | Workflow estimates include failures and verification. Replay sums every A and only triggered B attempts. The delta subtracts the B total. |
| `usd_experiment` | Estimated cost of both selected arms on every task, including additional benchmark audits. |
| `pricing_coverage_*`, `priced_workflows_*`, `required_workflows_*` | Fraction of required workflows with complete pricing and the corresponding counts. A missing price or counter makes the affected total and associated delta null. |

For example, if A has two confirmations and two verified failures, and B confirms one of those
failures, the rescue rate is 1/2 and replay confirms 3/4 tasks. At hypothetical
workflow prices of $0.10 for A and $1 for B, replay costs $2.40, versus $4 for
B on every task. The experiment itself costs $4.40 plus audits.

B answered independently without A's feedback. This comparison estimates
complementarity on the sampled tasks. A live revision after a quality failure
must leave solo mode and would incur additional review and scheduling costs.
Replay cannot change a route, train a production policy or authorize escalation.

## Independent Audit

The auditor must be independent of the workers and the trial's verifier. Its
principal and command must differ from the verifier's; these checks do not by
themselves prove independence. Use a trusted checker that reads the actual
outputs and runs task-specific checks, not one that echoes workflow verdicts.

The command receives JSON on stdin: `phase: benchmark_audit`, `subject_digest`,
the original `contract`, `controller_status`, `observation`, `task_outputs`
(paths and content digests when readable), and `source_delivery` when present.
It returns one JSON object on stdout:

```json
{
  "subject_digest": "<exact request subject digest>",
  "verdict": "pass",
  "evidence": "<independently reproduced check and finding>"
}
```

Valid verdicts are `pass`, `fail`, and `unverified`. A missing, malformed, or
stale audit is unknown, not a pass. If a checker runs untrusted generated code,
the checker is responsible for appropriately isolating that execution.

### Blind Report Audit

Set `auditor.mode` to `blind_report` and use a new output directory. The command
receives only `phase: benchmark_blind_report`, `subject_digest`, the original
`acceptance` entries, and `report` (the structured report's `summary` string).
Define the business payload in the acceptance criteria; for exact checks, require
JSON in `summary`. Do not include paths, arm names, or controller metadata in the
criteria or requested payload. The controller keeps its complete observation
private and checks it again after the audit.

This mode is report-only. The final reviewer must have one immediate predecessor
with a current accepted, freshly verified outcome. An ambiguous or missing report
is unaudited; the runner never scores an earlier draft or a retired attempt in its
place. `diagnostic` is still the default mode. This is a reduced-input protocol
for a trusted checker, not process isolation: the checker still runs locally and
the report text itself might reveal how it was produced.

### Offline 3×3 Rehearsal

```sh
python3 -m unittest tests.test_workflow_benchmark.BenchmarkTests.test_blind_report_pilot_matrix -v
```

The test compares fixed direct, fixed parallel, and adaptive planning using only
synthetic data and a local fake Codex on a restricted PATH. The independently
scored contracts require (1) an exact total, (2) both source records, a combined
count and explicit budget disagreement, and (3) the exact total after an injected
429 on the first logical execution branch. In the second case the amounts live in
role-approved source evidence, not the contract. Parallel workers read the ledgers;
the synthesizer combines their accepted reports without seeing the originals.
The fault case verifies one reroute, retention of the failed attempt, and replay
without extra calls. The simple adaptive case makes no planner call; the complex
case makes one. These are offline behavior checks, not model quality or spend
samples. One repetition does not measure variance.

The fake CLI asserts the actual argv and working directory; it does not enforce
an OS sandbox. A separate local `codex sandbox --permission-profile :workspace`
probe on macOS (Codex 0.178.0) permitted reading a synthetic file outside the
workspace and writing inside it, but denied writing the outside file and binding
a loopback socket. The diagnostic did not run the model or prove network egress
restrictions. Do not treat the workspace as a read allowlist or the default child
environment as sanitized. Before a live pilot, use a separately verified runtime
with only staged approved inputs, no ambient secrets, and controlled egress; pin
the model and approve outbound data, batch spend, and stop conditions separately.

### Four-Arm Collaboration Check

```sh
python3 -m unittest tests.test_workflow_benchmark.BenchmarkTests.test_four_arm_ledger_comparison_measures_reduced_wait -v
```

This offline check uses the same two synthetic ledgers, acceptance criteria,
blind auditor, and worker time limits in four arms. The legacy arm passes a plain
brief to a single-task `outcome` worker; compile-only passes a compiled task
brief to that same path, without model planning or controller orchestration. The
other arms use fixed parallel and adaptive planning through `workflow benchmark`. The four-arm
check is a test harness; the benchmark CLI still compares controller policies.

All four reports must pass the blind check. The fake worker waits four seconds
per source operation. Both collaborative arms must reduce the span from the
first source operation's start to the last one's end by at least one second
against both single-worker arms. The test prints that span. This measures actual
overlap of simulated I/O, not end-to-end speed, model quality, or spend. The
collaborative arms use four dispatches versus one; adaptive also calls the planner.

## Resume and Interpret

- `waiting` means the current trial has not finalized. If it includes a revision
  approval, inspect and resolve that gate in the returned `state_dir` first.
  Repeat the exact command with the same suite and output directory to resume
  without restarting workers or auditing before the decision. Do not delete
  journals to retry an unknown external call.
- `finished` means the matrix was recorded, not that all trials passed.
  `report.json` contains per-trial results and per-arm summaries. Reopening a
  finished suite reuses recorded measurements; it does not re-audit artifacts.
- The independently confirmed rate uses **all** recorded trials. Closure
  (`controller_completed`) and a passing final check (`controller_accepted`)
  are separate counts. A false acceptance is a controller `pass` with a
  decisive `fail` audit. Unknown audits are reported separately and excluded
  from the false-acceptance rate denominator.
- First-pass confirmation requires an audited completion without rejection or
  plan revision. Report controller time, attempts, and call counts alongside
  it. Timing interrupted mid-measurement is unknown. Attention events are not
  a count of human interventions.
- Equal configured limits do not imply equal spend. Planner token totals cover
  only reported calls. Trial rows retain available worker samples. Per-arm
  `worker_usage` sums input and output tokens only when at least one attempt
  reports both counters. Read the totals alongside `worker_usage_reports` and
  `worker_usage_unreported_attempts` (including older measurements without
  samples). Missing counters are not zero and billed cost remains unknown.

See [the validation record](workflow-validation.md) for the offline checks and
their limits.
