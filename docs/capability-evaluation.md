# Compare local models and effort tiers

Use `mao capability` to measure a local CLI configuration before it has routing
history. The coordinator runs the same short, synthetic report tasks on each
target and grades the resulting JSON locally. No model judges another model.
Use [workflow benchmark](workflow-benchmark.md) to compare entire workflows and
[probe](general-routing.md) to manage recurring drift checks and pool reservations.

## Preview and run

Generate a suite without contacting the model providers.

```bash
mao capability suite --agent codex --agent claude --agent agy \
  --case edit-05 --timeout 150 --json > suite.json
```

This example requests three worker launches. Each CLI chooses its own default
model and effort. Review the file and confirm the budget before running it.
Omitting `--case` selects all 20 cases. Three targets then require 60 launches
per repetition. `max_calls` counts worker launches. A CLI may make multiple API
requests per launch. The command uses the local accounts directly, with no MAO
production pool reservation. Follow the site's spending and quota rules.

```bash
mao capability run --suite suite.json --output-dir .mao/comparison-01 --execute --json
mao capability matrix --output-dir .mao/comparison-01 --json
```

Choose an empty, dedicated directory, with the suite file outside it. MAO uses
the directory's own `state/state.db`, a separate task directory per trial, and
the managed minimal report protocol. A session lock excludes concurrent runners.
Keep this directory private because CLI logs may contain sensitive data.
The agy launch prompt asks for built-in file tools because headless mode
can deny shell commands. A denial leaves the trial unverified. MAO keeps
the sandbox enabled and records this prompt prefix under `tools`.

Resume by running the same command with the same suite and output directory.
MAO reuses recorded workers and scores. It checks the CLI paths and versions
before starting unfinished work and refuses changes to the session identity.
A completed session can regenerate `report.json` from the database. Keep the
state directory intact. A different output directory starts a new paid run.

Each suite allows 1–8 targets, 1–5 repetitions, 1–1800 seconds per worker and
at most 240 launches. Execution is serial by default. The first target rotates by case
and repetition. The suite digest covers the built-in prompts and answer key.

## Seeded engineering exercises and concurrency

Generate a six-launch preview with two targets and one shared two-lane pool.
This command only prints the suite.

```sh
mao capability suite --agent codex --agent claude --engineering-seed 27 \
  --pool shared 2 codex,claude --meter --json
```

Use `--engineering-seed` in place of `--case`. The three exercises cover a
paired encoder and decoder change, choosing among plans with conflicting
constraints and retrieving revisions from a shuffled ledger. The answer key,
briefs and seed contribute to the digest. These tasks check JSON answers.
They cannot establish real repository-editing or multimodal ability.
The engineering suite cannot export routing evidence.

Repeat `--pool NAME LANES UNIT_LIST` for separate pools. Cover every unit
exactly once with at most eight lanes in total. Units sharing an account
should share a pool. These limits apply to the current suite only. Each batch
waits for all its workers. Resume drains registered workers first and emits
scores in original trial order. Keep limits, suite and output path unchanged.

`--meter` requests structured JSON from Claude and agy. Confirm CLI support
before authorizing a run. Codex already reports JSONL when available.
MAO 0.8.1 recognizes Claude Code's model warning and agy's native usage
report under the [same checks as workflow pricing](autonomous-workflows.md#usage-and-price-estimates).
Input totals include cache reads. Missing counts remain unknown. A report
of token use cannot turn a denied or incorrect attempt into a pass.

## Interpret the comparison

| Cases | Metric | Task |
| --- | --- | --- |
| `edit-01` through `edit-05` | `mechanical_execution` | Transform data or order tasks by prerequisites |
| Five defective `review-*` cases | `defect_recall` | Identify the faulty line and predict actual and required results |
| Five correct `review-*` cases | `clean_pass` | Recognize correct code and predict its result |
| `extract-01` through `extract-05` | `verifiable_research` | Reconcile records and identify the supporting sources |

The worker receives a brief without the answer key. The coordinator checks
the observed file changes and the SHA-256 of the answer, then compares strict
JSON values. Whitespace and object key order are immaterial. Duplicate keys,
extra fields and different array order fail. Passing answers require a sealed
outcome. The grader never executes generated code.

- `passed` and `failed` count independently graded answers. `unverified` covers
  missing or unsafe files, unexpected workspace changes, timeouts, quota
  limits and infrastructure errors. Inspect `report.json` for per-trial reasons.
  A zero exit code alone cannot earn a pass.
- `verified_rate` divides passes by all attempts. `all_repetitions_passed`
  counts distinct cases that passed every time. `quality_lower` is the
  10th percentile of a Beta(1,1) posterior using decisive first attempts only.
  It is null without such attempts. Compare the per-dimension values under
  `first_trial_by_dimension` when deciding which work to route.
- `p90_seconds` uses all measured worker durations. Check the sample count
  before comparing latency. `reported_tokens` sums input and output over the
  `usage_reported` attempts only. It is null without recognized reports.

These public tasks measure a narrow set of skills and the CLI's ability to
deliver a file under its managed permissions. They provide limited evidence
about complex repository edits, open-ended research or production reliability.

## Export quality counts for a routing preview

Use explicit model IDs to bind the results to registered local units. For
example, set `MODEL_ID` to the model declared by local unit `writer` and
check that the unit supports both effort tiers. This example previews ten
launches. Run it only with an appropriate budget.

```bash
mao capability suite --target writer codex "$MODEL_ID" low \
  --target writer codex "$MODEL_ID" high \
  --case edit-01 --case edit-02 --case edit-03 --case edit-04 --case edit-05 \
  --json > pinned.json
mao capability run --suite pinned.json --output-dir .mao/comparison-02 --execute --json
mao capability export --output-dir .mao/comparison-02 --json > synthetic.json
mao registry snapshot --wave-id comparison-02 --preflight local=local-l0.json \
  --inputs measurements.json --evidence synthetic.json --json > preview.json
```

Prepare the preflight and measurement files as described in
[General Routing](general-routing.md). Export reads the recorded scores and
the registry selected by `--state-dir`. It checks model, adapter, local host,
effort and the 60-day evidence window. Explicit model IDs describe what was
requested from the CLI. MAO cannot attest which backend served a provider alias.

Each distinct case contributes at most one first-attempt quality observation.
Unverified attempts contribute none, even if a later repetition passes.
Export provides no production delivery, cost or latency claims. It leaves
the registry, production history and active routing policy unchanged. Keep
synthetic previews separate from production history. Existing sample-size,
quality, readiness, independence and drift gates still apply.
