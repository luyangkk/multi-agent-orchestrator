# MAO 0.8.0 release notes

MAO adds offline paired fallback replay (`workflow-fallback-v1`) on top of
[0.7.0](release-0.7.0.md). The CLI still uses Python 3.9+ with no runtime
dependencies.

## Try it without a model account

From a checkout, run the following commands.

```sh
python3 -m mao --version --json
python3 -m unittest -v tests.test_workflow_benchmark.BenchmarkTests.test_cli_replays_verified_fallback_without_side_effects
```

The first command reports `version: "0.8.0"` and includes
`workflow-fallback-v1` in `capabilities`. The second rehearses offline
fallback replay with fake workers in a temporary directory.

## Changes

- [Offline paired fallback replay](workflow-benchmark.md#replay-a-fallback-offline)
  adds `mao workflow benchmark --suite <file> --output-dir <dir> --replay-fallback A B [--json]`
  and capability `workflow-fallback-v1`. Eligible solo benchmark trials freeze
  `first_attempt` evidence before running independent audits. Replay requires
  pinned solo arms with `record_evidence: true` and matching `cli_version` and
  served model. It reports triggers, rescues, unknowns, false acceptances,
  confirmation rates, pricing coverage, cost deltas and case-level bootstrap
  intervals (at five or more cases). It is strictly read-only and advisory-only.
- Preserve `cli_version` on recorded worker usage during workflow execution
  (`mao/orchestration/automation.py`).
- Test reliability fix (`83cc50c`): wait past coarse filesystem mtime ticks
  before tampering a protected file in `tests/test_contracts.py`.

## Upgrade and rollback

Existing schema v16 databases require no migration. Existing benchmark suites
resume under their original grants. Older benchmark measurements without
`first_attempt` cannot be replayed with `--replay-fallback`. Replay cannot
change routing, train policies or authorize live escalation.

## Reproduce the checks

Run the following from the checkout root. The packaging check requires a
Python environment with setuptools 77.0.3 or later and wheel support. Release
assets use GNU tar, gzip and coreutils.

```sh
python3 scripts/run-tests.py --jobs 4
work=$(mktemp -d)
python3 scripts/validate-workflow-package.py --output-dir "$work/package"
scripts/release-assets.sh 0.8.0 "$work/package"
(cd "$work/package" && sha256sum --check --strict SHA256SUMS)
```

Run the repository CI matrix before tagging. The publishing workflow
compares the tag and package versions. No offline test establishes a
production accuracy improvement, vendor bill or cost saving.
