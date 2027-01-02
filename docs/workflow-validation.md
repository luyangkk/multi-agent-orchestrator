# Workflow Validation Record

## Headless reports and metering in 0.8.1

The [0.8.1 checks](release-0.8.1.md#reproduce-the-checks) exercise the
first agy tool prompt with and without shell access. Local CLI fixtures
check that a permission denial and a wrong answer retain their independent
verdicts even when both attempts report tokens. The installed-wheel check
runs these tests outside the checkout and verifies all 14 capability flags.

## Offline fallback replay in 0.8.0

Follow the [release checks](release-0.8.0.md#reproduce-the-checks) from a
clean checkout. Offline fallback replay checks synthetic and recorded paired
trials without launching models, changing routing or authorizing live
escalation.

## Routing and learning in 0.7.0

Follow the [release checks](release-0.7.0.md#reproduce-the-checks) from a
clean checkout. The [improvement plan](routing-roadmap.md) records the
pre-change fixtures. Synthetic evidence exercises the implementation and
cannot establish provider quality, real cost savings or readiness to
switch routing policies.

## Historical source and gateway checks

- Frozen source-workspace/native-gateway suite: **544 tests; 542 passed and
  2 Linux-specific tests skipped**.
- Source/native/controller/outcome focused regression: **96 tests passed**.
  Follow-up conflict/recovery/schema checks passed; the frozen full suite also
  includes the final retry-exclusion and unknown-usage regressions.
- Source distribution → wheel → isolated installation: **passed**, including
  imports of the native gateway and source workspace modules.
- Runtime dependencies remain empty. No production provider/model call was made.
- Conditions remain macOS, Python 3.9.6, outside the execution sandbox, with
  user/system Git configuration disabled for the full regression process.

## Source and Native Gateway Coverage

- Explicit source path grants, immutable base commits, separately approved
  temporary refs, and one isolated registered worktree per node.
- Independently accepted ancestor snapshots flow through cumulative merge checks
  into downstream code and a separate final delivery checkout.
- Original working files and HEAD remain unchanged; temporary refs, Git objects
  and worktree registrations are created under the explicit grant.
- Dirty original inputs, out-of-scope writes, source/ref drift, conflicting
  candidates, changed final deliveries, and disappeared initialized anchors stop
  rather than being silently overwritten or repaired.
- Failed attempts are excluded from the inputs of replacement nodes; a crash
  after checkout creation resumes without creating another checkout.
- Reports remain required independently collected outcomes but are excluded from
  code delivery. Neither an initial nor a retry exclusion may hide an original
  source file. Report drift still invalidates acceptance.
- Both native provider envelopes compile to ordinary workflow proposals.
  Structured schemas never replace local DAG/scope/budget validation.
- Credentials enter HTTP headers only, endpoints are fixed, redirects are denied,
  and response storage is disabled for OpenAI planning requests.
- Refusal, truncation, malformed responses and transport errors do not trigger
  hidden retry or provider fallback. Available provider usage is preserved;
  unavailable usage is marked unknown rather than zero.
- Native model output cannot replace the independently trusted verifier.

## Automatic Controller Baseline

- Frozen automatic-controller suite: **520 tests; 518 passed and 2 Linux-specific
  tests skipped**.
- Final targeted controller/live/routing/one suite: **83 tests passed**, including
  **22 automatic-controller tests**.
- Final source distribution → wheel → isolated installation: **passed** with
  `workflow-auto-v1`, installed command help, and controller imports.
- Runtime dependencies remain empty. All model/worker gateways in this validation
  are offline fixtures; no real provider model was called.
- Conditions: macOS, Python 3.9.6, outside the execution sandbox, with user/system
  Git configuration disabled only for the complete regression process.
- At this earlier baseline the end-to-end goal was **not complete**. Automatic
  local report workflows were validated; source-editing workflows, native
  provider integration, actual usage/quality evaluation and Linux execution
  were still open.

Evidence from this follow-on:

- `/private/tmp/mao-auto-full-final.log`
- `/private/tmp/mao-auto-final-focused.log`
- `/private/tmp/mao-workflow-auto-package-final/package-report.json`

## Automatic Controller Coverage

`workflow run --execute` is tested through actual detached supervisors, registry
selection, pool reservations, outcome collection, trusted independent checks,
sealed node settlement, and a separate whole-run check:

- All five templates, without planner overhead on simple direct tasks.
- Quality rejection followed by bounded repair and by an actual template change
  from `direct` to `improvement`, retaining the original contract and failed costs.
- Started-node identity, separate role principals, context refresh, and verified
  artifact freshness.
- Missing statistical evidence, invalid planner JSON, stale verifier subjects,
  final-check failure, explicit-grant requirements, blocking questions, and
  exhausted revision budgets.
- Worker brief/context tampering stops as a contract violation before spending on
  a verifier or planner repair.
- Exclusive controller lock; repeated calls and poll-limit continuation do not
  launch duplicate workers.
- Crash after a verifier response but before settlement does not spend another
  verifier call.
- Crash after revision commit but before route publication recovers the original
  idempotent revision.
- Independent sessions may repeat the same contract without run-ID collisions.
- A previously completed run is not accepted without the controller's final
  verification record and unchanged artifacts.

See [authorized automatic workflows](autonomous-workflows.md) for exact policy,
gateway, recovery, and trust boundaries. JSON gateway validation establishes
shape and identity, not the semantic correctness of an arbitrary checker.

## Workflow-v1 / Live-v1 Baseline

- Complete final suite: **498 tests; 496 passed and 2 Linux-specific tests skipped**.
- Workflow-focused suite: **86 tests passed**.
- Final source-distribution/wheel round trip: **passed**, including installed
  live registration, database observation, structured feedback, and all five
  templates.
- Runtime dependencies remain empty. No real provider model was called.
- Full-suite conditions: macOS, Python 3.9.6, outside the execution sandbox, with
  user/system Git configuration disabled only for the test process as documented
  below.

## Stage 1 Baseline

Validated locally on macOS with Python 3.9.6, before live-state integration:

| Check | Observed result |
| --- | --- |
| Complete suite, outside the filesystem sandbox | 472 tests; passed, with 2 platform-specific skips |
| Workflow-specific tests | 60 test methods included in the complete suite |
| Structured-input mutation coverage | 1,134 deterministic JSON shape mutations |
| Real offline execution | All five templates, using local adapter test doubles, detached supervisors, token-bound receipts, collection, review, and sealed outcome settlement |
| Negative acceptance cases | Missing receipts and failed independent checks prevent downstream readiness |
| File failures | Interrupted writes, concurrent bundle writers, existing files/symlinks, malformed/oversized input, and FIFO inputs |
| Package installation | Source distribution → wheel → fresh virtual environment; no source-checkout import and no runtime dependencies |

Platform skips were `test_linux_procfs_pins_cwd_during_path_swap` and
`test_command_executes_only_inside_verified_sandbox`: these require Linux procfs
and Linux bubblewrap, respectively. They were not presented as passing on macOS.

### Defects Fixed During Verification

- Reject invalid Unicode scalar values as validation errors, rather than leaking
  internal encoding exceptions.
- Reject surrounding whitespace in identifiers instead of silently normalizing
  some consumers but not others.
- Canonically order omitted context records so catalog ordering cannot change a
  context digest.
- Publish the completed bundle manifest by atomic rename; interrupted writes do
  not leave a false completion marker.
- Preserve dash-prefixed goals in generated registration argv.

The packaging verification helper also canonicalizes macOS temporary-directory
aliases before checking archive paths.

### Reproduction

```bash
python3 -m unittest tests.test_workflow tests.test_workflow_validation tests.test_workflow_e2e -v
python3 -m unittest discover -s tests -v
python3 scripts/validate-workflow-package.py --output-dir /absolute/new/output-directory
```

Packaging requires the declared build toolchain (`setuptools>=61` and `wheel`).
Use a temporary build environment rather than changing global Python packages.
The helper copies sources, builds an sdist, builds the wheel from that sdist,
installs without network access, and writes `package-report.json`. CI repeats
this check on its Python 3.12 jobs.

The stage-1 package report recorded Python 3.9.6, setuptools 82.0.1, all five
templates, both console/module entry points, portable TaskSpec resources, and an
empty runtime dependency list.

## Live Integration and Cookbook Feedback

The focused validation now includes 86 workflow tests covering:

- Atomic registration, rollback, idempotent replay, and compare-and-set revisions.
- Database-derived status rather than acceptance inferred from a receipt.
- Confirmed rejection and workspace release before failed work can be replaced.
- Frozen assignments, immutable started tasks, prepared TaskSpecs, gates, and
  retained author/call history.
- Bounded monitoring with duplicate-state suppression.
- Criterion coverage, stale identities, unsupported pass claims, and blockers in
  structured feedback.
- Protected prompt reconstruction, including a regression where both the brief
  and its self-reported hashes were altered coherently.
- Invalid direct dependency inputs without partial graph changes.

The rebuilt source distribution and wheel passed isolated installation checks
with both `workflow-v1` and `workflow-live-v1`. The installed CLI exercised live
registration/observation and structured feedback without launching model calls.

### Reproducible Git Environment

One ambient-environment full run encountered a temporary `.git` cleanup error in
the existing `test_create_list_show_and_clean_remove_retains_branch` test.
The same error reproduced in an archive of the unmodified `HEAD`, not just in
the working tree. Disabling user/system Git configuration for the test process
made five consecutive repetitions pass. No global Git configuration or worktree
implementation was modified.

For a repeatable full run independent of personal Git hooks/configuration:

```bash
env GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
  python3 -m unittest discover -s tests -v
```

This environmental isolation is part of the recorded test condition, not a
claim that every personal Git configuration is compatible with temporary
repository cleanup.

## Interpretation Limits

- Local test doubles are not real Claude/Codex model calls. These tests establish
  protocol and program behavior, not model answer quality or resistance to every
  possible prompt injection.
- No provider cost, token-use, or quality improvement is inferred from passing
  structural tests. Character budgets are not exact model-token budgets.
- Cross-platform CI results are only established when those jobs actually run.
  Configuring a workflow is not evidence that Ubuntu or another Python version
  has passed.
- Stage-1 snapshots are coordinator-supplied advisory records, not authenticated
  database projections. Live-state integration has separate validation.
