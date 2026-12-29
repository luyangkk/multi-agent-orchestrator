# MAO 0.7.0 release notes

MAO can compare eligible workers for a workflow, record independently
verified feedback and evaluate routing suggestions offline. The CLI still
uses Python 3.9+ with no runtime dependencies.

## Try it without a model account

From a checkout, run the following commands.

```sh
python3 -m mao --version --json
python3 scripts/shadow_pilot.py demo
python3 -m mao capability suite --agent codex --engineering-seed 27 --json
```

The demo prints three missing admission checks on a disposable registry.
The last command prints a three-launch suite. Neither starts workers.

## Changes

- [Workflow routing](autonomous-workflows.md#preview-and-compare-workflows)
  compares approved templates and assigns workers under independent review,
  quota and call constraints. Forward checking and critical-path bounds limit
  search. On the equal-score five-candidate, seven-node test, all three
  ranking strategies complete in 35 placements instead of truncating at
  20,000. This measures a synthetic search case, not elapsed time in production.
  Set `routing.different_family` for stricter reviewer separation.
- [Learning](workflow-learning.md) adds read-only diagnostics, shadow
  comparisons, optional local advice and a private JSONL export.
  `mao learning status --preview DIR` diagnoses saved inputs.
  `mao learning evaluate` compares exact, pooled and shared predictions
  when `routing.learning.analysis_project` was enabled during collection.
- [Usage and cost](autonomous-workflows.md#usage-and-price-estimates)
  distinguish reported tokens, incomplete coverage and estimated USD.
  Supply your own price schedule. No rate is bundled.
- [Capability trials](capability-evaluation.md) support fixed smoke tests,
  seeded engineering reports and bounded concurrency. [Workflow benchmarks](workflow-benchmark.md)
  can compare a pinned solo worker with multiple routing strategies under
  matched limits and an independent auditor.

## Upgrade and rollback

Existing schema v16 databases require no migration. Retain original policy,
registry snapshot, executable versions and output directories for session
replay. Finish active work on its original version before upgrading. Use a
new directory for new trials or changed grants. Never replay a paid trial
in a new directory to recover an interrupted session.

Exact historical labels remain readable. Missing context is excluded from
cross-task evaluation. To stop feedback-based assignment in new sessions,
switch to `shadow` or omit `learning`. Remove `record_evidence` as well to
stop collecting labels. Machine learning cannot change dispatch. No
automatic exploration or quality escalation is enabled.

Exported identifiers are included by default. `--anonymize` replaces
identifiers with file-local aliases and reduces timing detail. Review rare
metadata combinations before sharing. Keep session logs and state private.

## Reproduce the checks

Run the following from the checkout root. The packaging check requires a
Python environment with setuptools 77.0.3 or later and wheel support. Release assets use
GNU tar, gzip and coreutils.

```sh
python3 scripts/run-tests.py --jobs 4
work=$(mktemp -d)
python3 scripts/validate-workflow-package.py --output-dir "$work/package"
scripts/release-assets.sh 0.7.0 "$work/package"
(cd "$work/package" && sha256sum --check --strict SHA256SUMS)
```

Run the repository CI matrix before tagging. The publishing workflow
compares the tag and package versions. No offline test establishes a
production accuracy improvement, vendor bill or cost saving.
