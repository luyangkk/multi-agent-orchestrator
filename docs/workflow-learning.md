# Learn from verified workflows

MAO can use earlier workflow outcomes when assigning the next workflow.
The deterministic optimizer still enforces model eligibility, independent
review, pool capacity, and the approved budget. An optional local logistic
regression provides a second opinion for the coordinator.

The [routing and learning plan](routing-roadmap.md) tracks implementation
and experiments that still need evidence.

## Diagnose a cold start

From a checkout, run `python3 scripts/shadow_pilot.py demo`. It uses a
temporary registry and simulated CLI metadata. No provider or installed
agent is contacted. A blocked preview with `permission`, `tool_denied:files`
and `beta_gate` is the expected outcome. The first two need measured file
access. The last needs enough independent quality observations.

For a saved pilot use the existing state and preview directory.

```sh
mao learning status --state-dir .mao/pilot --preview .mao/pilot/cold --json
```

The directory contains `contract.json`, `policy.json`, `snapshot.json` and
optionally `proposal.json`. The command reads the supplied registry snapshot
without refreshing it. Check `preview.status` even if the command exits
successfully. A blocked assignment is a diagnostic result. A malformed
input is an error. The policy controls the preview's history window.
`--window-days` controls the database-wide status and shadow counts.

1. Inspect `preview.details.skipped` and failed gates before collecting more data.
2. Check `preview.recording`, `preview.mode`, `shadow.registrations` and
   `shadow.ml_abstentions`. Zero registrations means no recorded shadow
   observations in this window. Earlier uninstrumented attempts remain unknown.
3. Check `coverage.exact_groups`, `singletons`, `both_labels` and
   `varying_features`. The last counts groups with multiple v1 feature vectors.
   `ready_fraction` divides rows in feedback-ready groups by all eligible rows,
   or returns null for an empty dataset. Inspect `needed_for_feedback` and
   `needed_for_minimum` for the feedback and ML thresholds respectively.
4. For feasible learning previews, `ranking_comparison` reruns the proposal
   using the Beta 10th percentile of node successes in place of the raw rate.
   It reuses the same frozen history, eligibility checks, thresholds and
   ±0.10 cap. `changed` is null on fallback. This experiment cannot change a
   dispatch or supply a label for the alternative.

## Start with a read-only comparison

Check for `workflow-learning-v1` in `mao --version --json`. Add these fields
to the existing `routing` object in an [automation policy](autonomous-workflows.md).
Keep the approved units, role requirements, measurements and evidence.

```json
{
  "record_evidence": true,
  "learning": {
    "mode": "shadow",
    "window_days": 60,
    "ml_advice": true
  }
}
```

Preview using a registry snapshot and the local state directory that contains
the workflow history. This command opens the database read-only and launches
no workers. Add `--proposal` if the plan requires one.

```sh
mao workflow optimize --contract contract.json --policy policy.json \
  --snapshot registry-snapshot.json --state-dir .mao --json
```

Look at `decision.learning.nodes` in the preview, or at the corresponding
entry in `decisions` from an authorized `workflow run`. Each node lists
the original choice under `baseline`, the feedback-based choice under
`proposed`, and the observations for each eligible candidate. An empty
history produces `fallback: insufficient_history`. A preview uses the
current local history, which can change before execution.

| Setting | Effect |
| --- | --- |
| `record_evidence: true` alone | Record independently graded outcomes for future sessions. Keep the baseline optimizer. |
| `learning.mode: "shadow"` | Run both assignment searches on the same eligible candidates. Use the baseline. |
| `learning.mode: "apply"` | Use the feedback-based search when available and complete. Fall back to the baseline if it is blocked or truncated. |
| `learning.ml_advice: true` | Show local predictions and validation metrics. They have no effect on either search. Defaults to false. |

Learning requires recording and supports `quality`, `balanced` and `economy`.
The `first_fit` strategy is reserved for baseline comparisons. Choose a
window of 1–60 days, default 60. To roll back, omit `learning` or return
to `shadow` in the next session. Existing sessions keep their original
policy and frozen feedback. Resume them with the same output directory.

## How MAO counts outcomes

The coordinator writes an idempotent sample in the settlement transaction.
The first decision in a live session freezes recent counts, elapsed times
and optional predictions in SQLite. Later revisions reuse that snapshot.
Readiness, quota, stale evidence and independent-review constraints are
still checked live. There is no training daemon or external inference call.

- A success requires independent node acceptance, a sealed outcome and the
  controller's final workflow acceptance. A failed final check does not
  assign blame to individual nodes.
- An explicit independent node failure can count immediately. A later
  repair cannot replace it. Unknown verdicts, operational failures, missing
  receipts, contract violations and worker claims supply no positive or
  negative labels.
- Only original attempts from the initial plan qualify. Within one run,
  only the first recorded dispatch in launch order for each matching group
  is considered. This avoids treating parallel slices or multiple required
  dimensions as independent trials.
- The comparison matches task family, task type, risk, sensitivity, acceptance
  criteria, linked requirements, verifier principal and command, and worker
  timeout. Each group also matches the workflow role, assigned criteria, required dimensions,
  unit, principal, pool, node, profile, harness, requested model, effort and
  CLI version. Unknown CLI versions and older attributions lacking this
  identity do not enter learning. A provider alias can change behind the same
  requested model name. Use stable versions and rotate the profile when needed.
- Manual evidence, synthetic capability scores and probe results can inform
  the existing eligibility checks. They do not create workflow samples.
  Keep benchmark and production state directories separate.

## How ranking changes

Counts never get added to the policy's evidence counts. The independent
eligibility checks run first. For each eligible unit and effort, `n` counts
comparable runs and `s` counts their successes. Ranking requires at least
five observations for low or normal risk, ten for high risk.

The optimizer starts with the original minimum gate margin. It moves halfway
toward the observed pass rate minus the highest required threshold, with
the change limited to 0.10 in either direction. For example, a baseline
margin of 0.20, a threshold of 0.55 and three successes in five runs yield
a ranking margin of 0.125. Inspect `base_margin` and `ranking_margin` to see
the difference. This is a ranking heuristic. It confers no new eligibility.

After the same minimum number of **successes**, the worker P90 estimate
uses their recorded durations. Until then the original estimate remains.
`reported_usage` counts samples with recognized token counters and
`mean_tokens` averages input plus output tokens over that subset. Missing
usage stays unknown. Token counts do not establish cost across providers.

## Interpret the optional ML advice

The local advisor fits L2-regularized logistic regression per group with
pre-dispatch task signals and allowed tool categories. It uses no prompt
text, result content, verifier explanations or post-execution features.

1. Require at least 32 runs. Hold out the most recent quarter by start time.
2. Train on at least 24 earlier samples whose labels were available before
   the holdout began. Require both success and failure in both sets.
3. Compare the mean squared probability error (Brier score, lower is better)
   against the training-only constant `(successes + 1) / (runs + 2)`.
4. Require at least 0.01 improvement on the holdout. Refit on all eligible
   samples using only feature values seen in the earlier training set.
   A category appearing for the first time in the holdout still produces
   `unseen_features` at prediction time.

The `ml` object reports the validation status and scores when available.
If training fails the diagnostic reports `unavailable`. A node receives
`ml_preference` only when multiple candidates all have predictions and one
has a unique highest value. This local preference does not solve constraints
across nodes. Historical assignments reflect earlier selection choices,
so validation cannot establish how an unchosen model would have performed.

## Evaluate cross-task predictions offline

Enable the extra context for future workflows by placing this object under
`routing.learning` with `routing.record_evidence` enabled.

```json
{"mode":"shadow","ml_advice":true,"analysis_project":"parser-audit-v1"}
```

Choose a stable project ID within one trust boundary. Rotate it when the
grading protocol changes, even if the verifier command remains the same.
This ID partitions the offline comparison only. Keep separate state
directories for independent deployments. Existing v1 matching, admission,
ranking and session replay retain their own rules.

```sh
mao learning evaluate --state-dir .mao/pilot --window-days 60 --json
```

Only independently graded initial assignments with recorded context can
participate. Older labels still appear in status and export. Inspect
`coverage.analysis_rows` in status and `excluded.missing_context` in evaluation.
The evaluator separates project, task family, risk, sensitivity, role,
requirements on the role, dimensions, verifier, timeouts, adapter and CLI
version. Within each class it keeps one observation per run and target.
Target identity binds the deployment, requested model and effort.

The evaluator reserves approximately the earliest fifth of decision times
for warmup. Each subsequent block uses only labels available strictly before
its first decision. Tied decisions stay together. The reference is a
training-only smoothed constant. Three predictors use the same time splits.

| Method | Prediction |
| --- | --- |
| `exact` | Smoothed success rate for this exact scope and target group. Abstains without local history. |
| `pooled` | Shrink the local rate toward the smoothed rate on other groups for this target, using a fixed weight of five. Abstains without peers. |
| `shared_ml` | L2 logistic regression across compatible targets using categorical signals, tools, target, effort and bucketed DAG depth, criteria and source counts. Requires 32 distinct training runs, both outcomes and known features. |

Compare Brier loss to `constant_brier` on the same covered rows, then check
`coverage` and `with_fallback_brier` across all scored rows. The latter
substitutes the constant for abstentions. Inspect `first_seen`, `recurring`
and `by_risk`. Positive `mean_run_gain` means lower squared error. At 30
paired runs the report includes a descriptive 95% percentile interval from
500 fixed-seed resamples of run means. Correlated tasks and overlapping
training windows can narrow this interval. No score automatically promotes
a policy. These data cover executed assignments only.

## Inspect and export training data

Look for `learning-dataset-v1` in `mao --version --json`. Point both commands
at the state directory used by `workflow run`. The repository pilot uses
`.mao/pilot`. Both commands open an existing database read-only. Neither
starts workers, publishes data, changes routing nor imports labels.

```sh
mao learning status --state-dir .mao/pilot
mao learning status --state-dir .mao/pilot --window-days 30 --json
mao learning export --state-dir .mao/pilot --output local.jsonl
mao learning export --state-dir .mao/pilot --output shared.jsonl --anonymize --json
```

The window is 1–60 days, default 60. All scopes in this database are
considered. Each command takes its own snapshot. For the same snapshot and
window the `eligible` count equals the number of exported lines. Multiple
roles can contribute labels to one run. A repeated slice in the same group
and run contributes at most one label.

**Status.** Check `runs`, `eligible`, `passed`, `failed`, `reported_usage`
and `excluded` first. Exclusions describe candidate sample receipts skipped
by learning, including duplicate slices, missing final acceptance, missing
group identity and conflicting verdicts. Attempts with no sample receipt,
such as quota failures, do not enter these counts. See `mao shadow workflow`
for all observed dispatches when shadow recording is enabled.

Each entry in `groups` identifies one comparable scope and target. It reports
successful outcomes (`s`) out of `n`, successful-worker P90 seconds, mean
tokens where reported and a local ML validation diagnostic. The
`feedback_ready` flag indicates enough runs for a statistical ranking
adjustment at the recorded risk level. This does not authorize a dispatch.
Older samples without risk metadata may show null. The ML diagnostic
uses the same historical holdout as the advisor and discards the weights.
`needed_for_minimum` is the gap to 32 runs. Reaching zero still requires
both label classes and better holdout performance. A validated group alone
cannot establish a better routing policy.

**Export.** Supply a new filename in an existing directory. MAO writes a
private file (0600) and refuses to replace existing files or links. An empty
dataset produces a zero-byte file. The CLI prints the export summary. The
file contains one JSON object per eligible observation, with no header.
MAO reads attribution in batches and writes each line to a temporary file.
It checks shadow versions, votes, actual targets and probability ranges
before publishing. An unsupported or inconsistent shadow receipt stops
the export without publishing a partial file. The destination filesystem
must support hard links.
No task text, code, logs, verifier explanations or credentials are needed
as training inputs. The exporter selects specific fields and never copies
raw receipts. Keep local files private and review any file before sharing.

| Field | Default export | With `--anonymize` |
| --- | --- | --- |
| `scope`, `group`, `run_id`, `dispatch_id`, `unit_id`, `model` | Original identifiers or stored digests | Fresh random aliases consistent within one file. A missing model stays `null` |
| Context | Adapter, CLI version when known, effort, task family, routing and workflow roles, risk, dimensions, categorical `features` | Same categories without CLI version |
| Label | `passed` from independent acceptance | Same |
| Chronology | `started` and conservative label availability `available` in Unix seconds | `started_order` and `available_order` share one ordering and preserve ties |
| Optional `analysis` | Version, boundary and target digests, frozen decision time, depth, criterion and source counts | Fresh boundary and target aliases, `decision_order` on the same time scale, counts preserved |
| Usage | `seconds`, optional `tokens` | `seconds_rounded` to the nearest second, optional `tokens_rounded` to the nearest 100 |
| Shadow data, when recorded | Executed policy, per-strategy votes, available prediction | Only `vote_matches_actual` per strategy. Null means abstention |

Each line includes `version` and `anonymized`. The optional transformation
is pseudonymization. Rare feature combinations and timing patterns can
still reveal information. Independent exports cannot be reliably joined
by their randomized identifiers. The CLI summary includes the output path
and window timestamps even when the file is pseudonymized. Pseudonymization
reads the same snapshot twice to rank timestamps. The time ranks and alias
maps grow with the number of distinct timestamps and identifiers.

## Evaluate shadow routes

When the CLI advertises `workflow-shadow-v1`, workflows with `routing.learning`
enabled automatically record observations in both `shadow` and `apply` mode.
Enable `ml_advice` to collect the third opinion. Start with the shadow
configuration above to keep assignments unchanged. No additional planner,
worker or verifier calls are made. Offline previews produce no observations.

```sh
mao shadow workflow --state-dir .mao
mao shadow workflow --role worker --task-family report --window-days 30 --json
mao shadow workflow --run "$RUN_ID" --details --json
```

This report reads a snapshot of the local database. It requires no session
directory, logs or model credentials. The default window covers dispatches
registered in the last 60 days. `--details` includes individual observations
and implies JSON. The separate `mao shadow report` command continues to summarize
manually submitted plans. Decisions from before automatic recording began
are excluded.

The coordinator records one observation inside each worker registration
transaction. It freezes the baseline assignment, the learning proposal and
the optional ML preference for that node. The unit and effort must both
match for agreement. Insufficient history, a blocked or truncated learning
search, missing ML predictions, tied predictions and disabled advice produce
abstentions. A policy fallback is never counted as a successful prediction.

| Report field | How to interpret it |
| --- | --- |
| `actual`, `by_target` | Count each worker attempt once, including recovery. `graded_pass_rate` uses only verified and refuted results. `verified_rate` uses every attempt. `p90_seconds` covers timed attempts. Token sums cover only the `usage_reported` workers, with cached input already included. |
| `final_acceptance` | Count each matching run once. Node successes need final workflow acceptance. An operational failure or unknown verdict cannot count as a refutation. |
| `strategies` | Coverage measures how often each strategy made a recommendation. Agreement compares recommendations with actual assignments. The agreed, disagreed and abstained groups show outcomes of the workers actually dispatched. |
| `pairs` | Compare two strategies only where both voted. An empty denominator gives a null rate. |
| `cohorts[].calibration` | Compare the ML probability recorded for the executed worker with the historical constant prediction on the same independently graded outcomes. Lower Brier scores mean smaller probability errors. |

### Readiness for a controlled trial

The report groups comparable decisions by task and verification scope, role,
template, strategy, routing requirements, learning configuration and candidate
identities. Each group uses the first initial-plan observation per run.
Subsequent slices and repair attempts remain in cost and outcome totals.

For each alternative, the default screening thresholds are 30 distinct runs
with both a recommendation and an independently graded outcome, at least
10 disagreements with the baseline, and at least 80% coverage of initial runs
by those graded comparisons. `cohorts[].readiness` lists missing conditions.
These are operational screening thresholds. Passing them only suggests that a
separately approved controlled comparison may be worthwhile. Agreement and
observed performance cannot establish the outcome of an unexecuted choice.
The report never changes policy or launches an experiment.

## Pilot on this repository

Run from a trusted MAO checkout. The first task checks the subcommand
lists in the CLI reference table for `capability`, `learning`, `shadow` and `workflow`.
The worker receives the lists inside its brief and writes a report in a
disposable directory. The verifier rebuilds the parser and rereads the
table locally. It checks both the missing commands and the total number
of entries cited for each source. A change to the input lists or result
invalidates the check.

Set `MODEL_ID` to a local Codex model. Add one `--target UNIT ADAPTER MODEL EFFORT`
per additional configuration, using a distinct unit ID for each. Quote agy
display names that contain spaces or parentheses. Keep the state directory
private and separate from other routing policies.

```sh
state=.mao/pilot
session=$(mktemp -d)
mkdir -m 700 -p "$state"
python3 -m mao capability suite --target pilot-codex codex "$MODEL_ID" high \
  --case edit-01 --case edit-02 --case edit-03 --case edit-04 --case edit-05 \
  --timeout 150 --json > "$session/suite.json"
python3 scripts/shadow_pilot.py site "$session/suite.json" > "$session/site.json"
python3 -m mao registry import --state-dir "$state" --file "$session/site.json"
```

To check cold-start behavior without spending quota, prepare a preview
without trial data. The optimizer should block all unmeasured units.

```sh
cold="$session/cold"
python3 scripts/shadow_pilot.py prepare "$state" "$cold"
python3 -m mao workflow optimize --state-dir "$state" --contract "$cold/contract.json" \
  --policy "$cold/policy.json" --snapshot "$cold/snapshot.json" --json
```

Retain the generated site file for exact replays. It assigns all workers
one shared principal and one lane with a one-launch cap per workflow wave.
These limits describe the pilot. Account balances and backend identities
are unknown. The [capability evaluation](capability-evaluation.md) uses a
separate budget of five CLI launches per target. Approve that expense
before running the next command.

```sh
python3 -m mao capability run --suite "$session/suite.json" \
  --output-dir "$session/trial" --execute --json
```

Preparation and preview launch no model. Preparation checks CLI paths and
versions against the trial. It credits managed report file writes only for
configurations with a sealed pass and a workspace-write adapter. The policy
grants no repository editing and assumes no shell, network or isolation
capability. The ordinary low-risk gate still applies. If preview blocks,
inspect the skipped candidates before spending more.

```sh
audit="$session/audit"
python3 scripts/shadow_pilot.py prepare "$state" "$audit" --trial "$session/trial"
python3 -m mao workflow optimize --state-dir "$state" --contract "$audit/contract.json" \
  --policy "$audit/policy.json" --snapshot "$audit/snapshot.json" --json
```

After reviewing the preview and approving one additional CLI launch, use
the fixed solo workflow. It runs one local independent check, with no model
planner or automatic retry. Keep the same output directory on resume.

```sh
python3 -m mao workflow run --state-dir "$state" --contract "$audit/contract.json" \
  --policy "$audit/policy.json" --output-dir "$session/workflow" --execute --json
python3 -m mao shadow workflow --state-dir "$state" --details --json
```

An initial abstention is expected. Count new, independent engineering work
towards readiness. Replaying an unchanged audit cannot establish generalization.

## Verify locally

```sh
python3 -m unittest -v tests.test_workflow_learning tests.test_workflow_shadow tests.test_shadow_pilot tests.test_learning_dataset
```

The integration tests use disposable CLI fixtures. They compare shadow and
apply decisions across sessions, check that a rejected final run earns no
successes, and verify that a conflicting ML preference leaves the plan,
assignments and routes identical. The regression tests use synthetic
observations with a known relationship and then reverse it in the holdout
to check that the advisor withholds unreliable predictions. Production
performance still needs evaluation on the site's own workflows.
