# General Routing: Capability, Quota, and Dispatch

This document specifies `mao`'s multi-agent capability evaluation, quota management, and deterministic dispatch architecture. All five implementation batches (Batch 1–5) are available in the CLI—covering L0 preflight, failure ledgers, shared quota pools, independent acceptance contracts, declarative registries, deterministic planning, posterior evidence aggregation, shadow recommendation comparison, cheap-pool drift probes, and local Git worktree write isolation.

The first half describes the routing model and invariants; the [Batch 1](#batch-1-l0-preflight-failure-ledger-and-quota-pools)–[Batch 5](#batch-5-cheap-pool-drift-probes-and-worktree-write-isolation) sections document the implemented CLI workflows. The coordinator remains responsible for verifying evidence, reserving resources, approving exceptions, and dispatching workers.

See also the [CLI Command Reference](cli-reference.md), [Workflows](workflows.md), and the example [scarce-senior profile](../profiles/scarce-senior.json) and [site configuration](../profiles/site-config.example.json).

## Core Principles

- **Data-driven capability evaluation**: Core contains no hardcoded vendor rankings; concrete model and instance mappings live in site configuration.
- **Contract-first dispatch**: Define the acceptance contract first, then derive feasible execution paths and select executors against it.
- **Gates before cost**: Compare cost and scarcity only after every hard gate passes.
- **No silent self-review**: Freeze a task when no independent reviewer is available rather than lowering standards or allowing self-review. Narrow deferral exceptions are defined in [Quota, Availability, and Independence](#quota-availability-and-independence).

## Architecture Layers

1. **mao Core**: Provides the adapter interface (`probe`/`dispatch`/`collect`), pure-function selector, acceptance contract runner, quota pools and concurrency lanes, circuit breaker, lineage tracking, and decision gates. The selector `plan(requirement, strategy_version, snapshot)` returns candidate DAGs, resource reservations, and selection rationales.
2. **Strategy Data**: Versioned strategy bundles holding capability priors, task-dimension mappings, path templates, evaluation suites, profile templates, and risk thresholds. Teams can share version diffs cleanly.
3. **Site Config**: Maintained per site; declares runtime nodes, account quota pools, permission red lines, sensitivity limits, and local overrides. Safe to commit to Git once sanitized.
4. **Live State**: Local runtime state (excluded from Git) holding preflight caches, pool cooldowns and active lanes, failure ledgers, posterior statistics, and lineage.

Before dispatch, these layers merge into a read-only snapshot consumed by the core. Effective permissions are always the intersection of declared site limits and measured host capabilities.

## Three Independent Entities and Stratified Statistics

Every dispatch target binds three orthogonal entities:

| Entity | Tracks |
| :--- | :--- |
| `CapabilityProfile` | Harness, model, model family, and capability dimensions |
| `QuotaPool` | Account plan, scarcity tier, concurrency cap, and cooldown state |
| `RuntimeNode` | Host, harness, permissions, tool constraints (`enforced`/`advisory`/`denied`), and headless support |

Capability indexing is bounded to six dimensions: **coupled implementation** (`coupled_implementation`), **mechanical execution** (`mechanical_execution`), **adversarial review** (`adversarial_review`), **adjudication** (`adjudication`), **verifiable research** (`verifiable_research`), and **long-context & multimodal** (`long_context_multimodal`). Adversarial review is tracked separately on **defect recall** (`defect_recall`) and **clean pass** (`clean_pass`).

Statistics are further stratified by channel and model version, role, difficulty, effort tier, and toolset. CLI version, task family, and acceptance version are retained; samples are merged only when replay confirms equivalence, with no fixed conversion multipliers.

- **Quality**: Measured strictly on independently verified first attempts. Implementation uses first-draft acceptance pass rate; lead review uses defect recall and clean pass; adjudication uses blind agreement; research uses citation support. Left unset when no ground truth exists.
- **Delivery**: Measured by on-time completion rate and P90 latency (one-v1: complete receipt; outcome-v2: settlement against worker exit). Quality evidence under matching conditions carries across hosts, whereas login status must be reconfirmed on each host.
- **Resources**: Measured by shared pool balances and cooldowns. A single plan charges each shared pool at most once.

Across the five failure classes, only independently verified `QUALITY` failures count against capability. `INFRA` is attributed to the node, `QUOTA` and `TRUNCATION` to the pool, and `CONTRACT_VIOLATION` is tracked separately as `compliance_rate`.

## Statistical Gates and Cold Start

- **Rolling Beta lower bound**: Each metric aggregates independently verified first attempts from the trailing 60 days. Given `n` trials and `s` successes, `L` is the 10th percentile of `Beta(1 + s, 1 + n - s)`. Default `(n, L)` lower bounds are `(5, 0.55)` for normal risk and `(10, 0.75)` for high risk. For reference, `4/5`, `9/10`, and `13/14` yield `L ≈ 0.490`, `0.690`, and `0.764`, respectively.
- **Priors order trials only**: Priors never enter `L`. Prior shrinkage can allow zero-sample candidates to clear a threshold prematurely (for example, `4.8 - 1/√2 ≈ 4.09`, already exceeding `3.8`).
- **Cold-start graduation**: On day one, new units may take low-risk slices with independent fallback or matched-difficulty shadow tasks, graduating to primary roles only after accumulating enough samples across waves. Solo release is disallowed.
- **Zero-cost L0 preflight & drift probes**: Local zero-cost L0 preflight is mandatory to check `PATH`, login hints, CLI versions, wrapper flags, and headless modes. Results are cached with a TTL and never inspect credentials. Cheap pools periodically re-run fixed benchmark cases to catch silent model swaps (such as `auto` routing drift) and freeze stale scores when quality degrades.
- **Scarce-pool blind-test budget**: Active blind-test budget for scarce pools defaults to zero. Only when defect recall lacks ground truth, blocks a primary role, and cannot be backfilled by real tasks may a single blind pair (one known-defect case and one defect-free case) be approved case by case. Required tasks and the adjudication reserve floor remain protected, and repeated cases never increase sample count `n`.

## Task Tagging and Selection Algorithm

1. **Task specification**: Task briefs declare task family, read/write scope, required tools, cross-module dependencies, unknown root causes, acceptance criteria (machine assertions or independent sign-off), sensitivity level, reversibility, deadline, and independence rules. Return briefs missing scope or authorization. Treat tightly coupled work, unknown root causes, or missing objective criteria as high risk.
2. **Joint path selection**: Enumerate feasible execution templates such as `direct-write` and `patch+isolated-executor`. An author without command execution permissions can deliver a patch that an executor applies while preserving original authorship. Only paths satisfying the same acceptance contract are interchangeable.
3. **Hard filtering**: Eliminate candidates that are not ready, lack required permissions, lack sufficient context, violate data-egress rules, are in cooldown, have full concurrency lanes, conflict on role independence, exceed critical-path P90 deadlines, or miss `(n, L)` statistical gates. Record the rejection reason for every elimination.
4. **Margin scoring & tie-breaking**: Compute the plan-wide minimum margin `m = min(L - threshold)`, including the on-time complete receipt rate. High-risk tasks maximize `m` first, then minimize scarce-pool usage; normal tasks minimize scarce-pool calls first, then compare `m`. Break ties by estimated duration and stable IDs. Effort tiers are selected jointly with the assignment; higher tiers require tier-specific evidence rather than linear interpolation across difficulty.
5. **Auditability & named overrides**: Persist the input snapshot, thresholds, primary pick, runner-up alternatives, and rejection reasons. Named assignments (`named`) can never bypass physical, security, resource, acceptance, or mandatory independent sign-off gates. Only statistical gates may be overridden case by case through a decision gate that records approver, reason, and expiry.

## Quota, Availability, and Independence

**Quota pools** track window, cap, used units, active reservations, reserve floor, concurrency lanes, and cooldown expiry. Plans target idempotent, single-transaction reservation across all required nodes by `plan_id`, with the reserve floor reserved exclusively for designated roles. Re-check availability when acquiring launch lanes, release unstarted reservations on cancellation, and charge the upper bound on lost contact. Use per-wave call caps when exact remaining balance is unknown.

**Availability** is grouped by harness, model, effort tier, mode, task family, and deadline. Each dispatch casts one vote; an on-time complete receipt counts as success under the same `(n, L)` gate. Startup rate and truncation rate are diagnostic only, avoiding false triggers from pool-level dual thresholds on small samples. Units below threshold may only run non-blocking shadow checks with surplus quota—isolated if no first artifact arrives within 6 minutes or no required receipt arrives within 10 minutes—so lead review is never blocked. Availability resets automatically once follow-up samples in the same group clear the gate.

**Independence** registers all authors from commit history; applying a patch on an author's behalf preserves original authorship. Principals are deduplicated across accounts, hosts, and sessions by `principal_id`. The author set, lead reviewer, and adjudicator must be pairwise disjoint, with optional cross-model-family separation. Fill the most constrained role first (MRV) so author selection reserves capacity for a unique lead reviewer, and freeze when any required role has no feasible candidate. Resolve disputes with pre-registered reproduction assertions first, or escalate to a third-party adjudicator. Isolated self-review may assist revision only and never satisfies independent sign-off.

**No-reviewer exception**: Only low-risk, all-green tasks whose contract explicitly allows deferral may proceed on review debt with case-by-case approval. Record the backstop reviewer and due date; the task cannot be marked `verified` until the debt is cleared. Medium/high-risk, P0, and shared-state tasks must freeze.

## Failure Classes and Degradation

| Class | Handling |
| :--- | :--- |
| `INFRA` | Halt dispatch on launch or permission errors and fix the environment. Retry at most once after fixing the root cause; never raise effort or swap to a stronger model to mask infrastructure faults. |
| `QUOTA` | Freeze the shared pool on HTTP 429 or rate limits. Back off per `Retry-After`, or 15 minutes then 30 minutes; stop the wave after two failed attempts. Split only into independently verifiable subtasks—never lower gates or route to unqualified units. |
| `TRUNCATION` | Mark filtered/truncated, timed-out, or missing-required-receipt dispatches `unverified`, quarantine late outputs, and forbid automatic retries. Recover complete items only along explicit delimiters. |
| `CONTRACT_VIOLATION` | Isolate attributable tampering with acceptance checks or scope violations as `refuted`, forbid local patching, and record against `compliance_rate`. If the baseline was already green or another actor modified the tree post-verification, record `unverified` and re-verify or replace assertions instead of rolling back indiscriminately. |
| `QUALITY` | Independent acceptance refutation records `refuted` and a negative quality sample with log diffs. Cap local rework at 1 implementation fix and at most 2 review-revision rounds, each with fresh evidence. Re-select if the same error recurs; if no qualified replacement exists, split into independently verifiable subtasks or wait. |

## Profiles and Site Configuration

- Profiles adjust only weights, thresholds, and infeasible-plan policies. This release includes the `scarce-senior` template; other candidate templates are `flagship-trio`, `single-agent`, `cheap-swarm`, and `compliance`.
- The [scarce-senior template](../profiles/scarce-senior.json) records default thresholds, ranking rules, and missing-role policies. The selector uses the fixed policy defined in this document; `strategy_version` identifies replay inputs and does not execute external strategy scripts. The [example site configuration](../profiles/site-config.example.json) can be imported directly into the registry. All model hints, account mappings, and node constraints are provided by the site.

## Implementation Overview and Scope

1. **Batch 1 (Implemented)** — L0 preflight, five-class failure ledger, and shared pool locks and cooldowns.
2. **Batch 2 (Implemented)** — Independent acceptance contracts and three-state verdicts, guarding against test tampering, vacuous assertions, and post-check tree drift while preserving sealed evidence bundles as quality ground truth.
3. **Batch 3 (Implemented)** — Three-entity registry, read-only snapshots, pure-function selector, and replay/concurrency invariant tests, alongside refinements to the Batch 2 runner, attribution window, ledger atomicity, and drift evidence.
4. **Batch 4 (Implemented)** — Posterior evidence aggregation and shadow recommendation comparison: computes `(n, s)` and Beta lower bound `L` per unit × dimension × task family × role over a trailing 60-day window, exports directly to the Batch 3 selector, and logs planned vs. actual choices with zero dispatch side effects.
5. **Batch 5 (Implemented)** — Cheap-pool drift probes (versioned hash-sealed benchmark suites, quota-safe planning, deduplicated evidence attribution, and drift freezing) plus local Git worktree write isolation (single-writer invariant, optional worker binding, and safe cleanup).

Capability dimensions are capped at 6 and profile templates at 5. Plugin marketplaces, online RL, black-box bandits, and automated leaderboard scraping are out of scope. The coordinator retains override authority.

## Batch 1: L0 Preflight, Failure Ledger, and Quota Pools

All commands accept `--json` and `--state-dir <dir>`. Multiple coordinator instances must share the same state directory to enforce mutual exclusion. The current database schema is v15. Supported legacy databases undergo transactional migration and validation; use `mao db recover-upgrade` for legacy upgrade conflicts. Upgrade all nodes together before migrating; older binaries refuse to open newer schema versions.

### L0 Local Preflight

```bash
mao preflight --ttl 300 --json
mao preflight --refresh --json
```

Run on each execution host. `mao preflight` resolves `claude`, `agy`, and `codex` on `PATH` and reads `--version` and `--help` inside a temporary `HOME` and working directory. It collects only version numbers and required flag support—never running paid model prompts. Config directories are checked for existence only: `login_probe.present` is a hint rather than proof of authentication, so `login_state` stays `unknown`. `headless_supported` is `true` when help output lists the required headless mode (`null` when evidence is absent), and actual tool permissions must still be verified separately. Use the built-in `--agent codex` adapter for local Codex launches (local only; no SSH placement).

Results are cached in `<state-dir>/preflight.json` without opening SQLite. `cached_at` is UTC and `from_cache` indicates whether the cache was served. Default TTL is 300 seconds; pass `0` or `--refresh` to force re-probing. Refresh after modifying `PATH`, config directories, or CLI versions.

### Failure Ledger

```bash
mao ledger record --class INFRA --reason "runner lacks execute permission" --json
mao ledger list --class INFRA --limit 20 --json
```

Both commands accept `--dispatch <existing_dispatch_id>`; queries default to the 50 most recent entries. Manual `--reason` text should contain sanitized evidence only. Terminal dispatch states and failed receipts record ledger entries within the same transaction: launch or permission errors record `INFRA`, HTTP 429 / rate limits / quota exhaustion record `QUOTA`, and timeouts or missing required receipts record `TRUNCATION`. When a required receipt is missing, `mao` inspects the trailing 4 KiB of the regular log file for more specific quota or permission signals. Settlement entries carry fixed reason codes reflecting signals available at settlement time; late receipts follow normal handling, and unknown causes are not guessed. Batch 2 contract refutations automatically log `CONTRACT_VIOLATION` or `QUALITY`, while other independent review outcomes can be recorded manually. Only verified `QUALITY` entries count against capability; the raw ledger neither computes metrics nor changes circuit-breaker or task sign-off state (see [Batch 4](#batch-4-posterior-evidence-aggregation-and-shadow-comparison) for `mao evidence`).

### Shared Quota Pools

```bash
mao pool create --id senior --max-lanes 1 --per-wave-cap 3 --scarcity high --reserve-floor 1 --json
mao pool list --json
mao pool reserve senior --plan-id plan-01 --wave-id wave-01 --units 1 --json
mao pool show senior --json
mao pool release senior --plan-id plan-01 --json
mao pool cooldown senior --seconds 900 --json
```

- Every mutation runs inside a SQLite write transaction. `plan_id` is unique within a pool: replaying with identical arguments returns the existing record with `replayed=true`, while changing `units` or `wave_id` returns a conflict. Replaying a released reservation preserves `released_at` without re-acquiring lanes; use a new `plan_id` for a subsequent reservation.
- Each unit consumes one concurrency lane (default `1`), returned on `release`. Optional `--per-wave-cap` counts cumulative reserved units in the same wave, and releasing does not refund wave consumption. Default wave ID is `default`; specify a new `--wave-id` for each wave.
- Cooldowns are specified in seconds (`0` clears immediately; expired cooldowns admit new reservations automatically). Existing plans can still be released or replayed during cooldown. Refused reservations report `error.details.reason` on stderr as `cooldown`, `lane_limit`, `wave_cap`, or `reserve_floor`.
- `scarcity` accepts `low`, `medium`, or `high` (default `low`). `reserve_floor` defaults to `0`; a non-zero floor requires `--per-wave-cap` and cannot exceed it. Standard reservations require `wave_used + units <= per_wave_cap - reserve_floor`. Only independent adjudication may pass `--adjudication` to draw up to the full wave cap (attested by the coordinator; the CLI does not authenticate roles). The reserve floor protects a fixed quota at wave end, and early adjudication calls still count toward cumulative wave usage.
- Reservations commit per pool; confirm every required pool before launching. If a later pool refuses, halt dispatch, release already-reserved lanes, refresh usage, and replan. Release lanes after workers exit and set cooldowns on rate limits. Workers do not auto-bind to pools.

## Batch 2: Independent Acceptance Contracts

### Coordinator Workflow

Before dispatching, prepare trusted acceptance scripts and a UTF-8 JSON spec file (regular file, max 1 MiB). The `contract.json` below expects `acceptance.py` in the root directory, exiting non-zero when deliverables fail and `0` when satisfied. Creating a contract runs all baseline checks immediately—review commands, scripts, and dependencies first.

```json
{
  "risk": "low",
  "allow_review_debt": false,
  "protected_paths": ["acceptance.py"],
  "checks": [
    {"argv": ["python3", "acceptance.py"], "cwd": ".", "expected_exit": 0, "timeout_sec": 30}
  ]
}
```

```bash
mao contract create --task "$TASK_ID" --root "$REPO" --spec-file contract.json --id acceptance-1 --json
mao contract show acceptance-1 --json
mao contract list --task "$TASK_ID" --json
# Dispatch and collect deliverables; confirm the worker has exited before verifying
mao contract verify acceptance-1 --dispatch "$DISPATCH_ID" --json
# Recheck on the same machine and root directory before merging
mao contract recheck acceptance-1 --json
```

- Provide at least `--task` or `--dispatch` on creation; if both are set, they must refer to the same task. Existing dispatches can be bound directly with `--dispatch` (immutable once bound). When creating a task-level contract before launching a worker, pass `verify --dispatch` to associate a same-task dispatch with that evidence run; omitting it leaves no dispatch attribution. `list` filters by creation-time binding.
- `--id` is optional. To change any field, create a replacement with `create --supersedes acceptance-1`, re-declaring `--root`, bindings, and the full spec, and re-running baseline checks. The previous contract remains with `superseded_by` pointing to the new version and no longer accepts `verify`. `show` returns the sealed contract and latest `evidence` without running checks or drift detection.
- `risk` accepts `low`, `medium`, or `high` (default `high`). `allow_review_debt` defaults to `false` and may be `true` only for `low` risk; it only signals eligibility to request deferral—tasks still require all checks green, case-by-case approval, and a recorded backstop reviewer and due date. Machine verdicts remain separate from human sign-off (`task verify`, `receipt verify`); unresolved review debt, missing receipts, or missing independent sign-off block marking a task `verified`.
- `checks` must have at least one entry. `argv` must be a non-empty string array whose first element is an executable (command strings are rejected). `expected_exit` is an integer `0`–`255` (default `0`). `timeout_sec` allows decimals in `(0, 86400]` (default `30`). `cwd` defaults to `.`. `protected_paths` defaults to `[]` and should list all acceptance scripts, tests, and critical inputs.
- `--root` is specified by the coordinator as a local repo or task directory and resolved to an absolute path on creation. `cwd` and `protected_paths` are relative to `--root`, rejecting absolute paths, `..`, symlink components, and the state directory. Directories and protected files must already exist; only regular files are accepted for `protected_paths`, and their content SHA-256 digests are sealed on creation.

### Interpreting Verdicts

Both `verify` and `recheck` exit `0` whenever a verdict is produced; automation must read `verdict` and `reasons` from the JSON output. Command errors exit non-zero with details in stderr JSON. Each `verify` executes a fresh run; use `show` to read existing verdicts.

| Condition | Verdict and Handling |
| :--- | :--- |
| Baseline already returns `expected_exit` | Check is marked `vacuous`; contributes no pass evidence and no violation. If every check is vacuous, the verdict is always `unverified`—replace with falsifiable assertions in a superseding contract. |
| At least one check flips from baseline fail to pass, all checks pass cleanly, and protected paths and tree are stable | `verified`. Continue verifying independent review, receipts, and remaining gates. |
| Protected path changed and attributable | `refuted`; logs `CONTRACT_VIOLATION` and halts local patching. |
| Protected path changed without attribution, or tree drifted during verification, or snapshot unreadable | `unverified`; records neither quality nor violation. Remaining checks are skipped when protected paths fail integrity. |
| On a trusted tree, a check that failed cleanly at baseline returns an unexpected exit code again | `refuted`; logs `QUALITY`. Definite refutation takes precedence over unknown results from other checks. |
| No definite refutation, but baseline or verification timed out, failed to launch, terminated by signal, or a baseline-green check regressed | `unverified`; fix the environment, replace assertions, or re-verify per `reasons`. |

Attribution assumes an exclusive dispatch window. Only for content changes already present before checks run, `mao` compares local file `mtime` against the dispatch window from `started_at` (falling back to `created_at`) through `ended_at` (or verification time if still active). New dispatches record microsecond creation and start timestamps; legacy second-granularity start timestamps are not attributed during their initial second. Deletions (including whole ancestor directories) use the `mtime` of the nearest reachable parent inside `--root`. Segment checks encountering a symlink or other replacement use that object's own timestamp without traversing symlinks, and never inspect outside `--root` if the root is invalid. Missing dispatches, unavailable timestamps, out-of-window edits, and changes first appearing during verification are not attributed. Because timestamps can be forged and deletion times are approximate, concurrent edits, cross-host clock skew, and coarse timestamp resolution can affect attribution; for mixed authorship or non-exclusive windows, use a task-level contract without `--dispatch` and resolve attribution separately. Each refutation writes one ledger entry in the same transaction via the Batch 1 coordinator interface (`source=manual`), storing only the contract ID and evidence hash as the reason.

### Evidence, Tree Drift, and Security Boundaries

- Schema v8 adds `contracts` and `contract_evidence`. Contract SHA-256 covers bindings, predecessor version, normalized spec, protected paths, and baseline results—recomputable by stripping `contract_hash`, `superseded_by`, and `evidence` from `show`. Evidence covers contract hash, previous evidence hash, dispatch window, per-check results, exit codes, durations, output and digest, vacuous flags, protected-path diffs, tree hash, verdict, and reasons—recomputable by stripping `evidence_hash`. Both hash the UTF-8 bytes of Python `json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)`. Reads verify the sealed contract, latest evidence, and manifest hashes, rejecting tampered records. `previous_evidence_hash` supports audit trails; normal reads do not re-hash the full historical manifest chain to avoid repeated full-history reads inside write transactions. No command exists to import verdicts or force contract conclusions.
- Snapshots cover all files under `--root` (including untracked files), recording mode and content SHA-256 by relative path; symlinks hash the target text only, and special files record mode and type without reading devices or FIFOs. Empty directories and `mtime` are excluded, as are `.mao`, `.git`, `.hg`, `.svn` at any depth and the active state directory. Keep credentials and concurrent writers out of `--root`, storing caches, logs, and temporary outputs outside the tree. `verify` compares pre-check and post-check snapshots. `recheck` recomputes only the snapshot, appending an `unverified` evidence entry with timestamp, prior hash, and changed paths on drift (unreadable snapshots also fail closed) without rolling back files or adding ledger entries. If the prior run was `refuted`, subsequent drift `reasons` retain `previous_refuted` and the original reasons (including `protected_path_violation`) so the violation remains active. Drift entries set `checks_run=false` and `checks=[]`, with `verification_evidence_hash` and `verified_at` pointing to the last actual verification. Unchanged trees return the latest record as-is; restoring prior contents still requires a new `verify`.
- Baseline and verification share a POSIX runner that re-verifies `cwd` per check, executes `argv` directly without a shell, and closes `stdin`. Only `PATH` and `LANG` are inherited; `HOME` and `TMPDIR` point to a private per-check temporary directory, and `PYTHONDONTWRITEBYTECODE=1` reduces import-induced tree drift. Secrets, tokens, and session variables are never passed to child processes. Each check runs in its own process group; on timeout, error, or normal exit, `mao` attempts `SIGKILL` across the entire group (using `waitid(WNOWAIT)` where available to kill the group before reaping the leader, or killing immediately after reaping on other platforms). Spawning detached daemons outside the process group is prohibited. Combined `stdout` and `stderr` are continuously drained with only the first 64 KiB retained; new records include `output_hash_scope=drained_stream` indicating `output_sha256` streams all read raw bytes (up to termination on timeout), whereas legacy records without this marker hash only the retained prefix, rendered with UTF-8 replacement characters. `truncated` flags overflow. Never include secrets in arguments or output.
- Executable names are checked case-insensitively with `.exe` stripped, rejecting common shells (including `ash`, `pwsh`, and `cmd`). Renamed binaries, interpreters, `env`, or `busybox` wrappers can still execute arbitrary commands. Directory-descriptor `cwd` pinning is supported only on Linux with `/proc/self/fd`; macOS and other platforms fall back to paths, leaving a replacement race between validation and child `chdir`. Maintain exclusive control over `--root` while checks run.
- Only the coordinator may invoke `create`, `verify`, and `recheck`; writes are refused whenever worker markers (`MAO_DISPATCH_ID`, `MAO_TASK_ID`, or `MAO_LAUNCH_TOKEN`) appear in the environment. This guard prevents accidental misuse—a process running as the same OS user can still strip env vars, edit SQLite, and recompute hashes, because hashes are unsigned and do not prove identity, nor do `argv`/`cwd` checks constrain an arbitrary program's filesystem, network, or subprocess access. Use a trusted `mao` installation, `PATH`, and check code; for untrusted authors, run under a separate OS account or external sandbox isolating the coordinator's database and write permissions.

## Batch 3: Registry and Offline Selection

### Preparing the Site Configuration

```bash
mao registry validate --file profiles/site-config.example.json --json
mao registry import --file profiles/site-config.example.json --json
mao registry export --json > site.json
mao registry list profile --json
mao registry show node "$NODE_ID" --json
mao registry create pool --file pool.json --json
mao registry update pool --file changed-pool.json --json
mao registry delete pool "$UNUSED_POOL_ID" --json
```

- All four entity types (`profile`, `node`, `pool`, `unit`) support `list`, `show`, `create`, `update`, and `delete`. `create` and `update` accept a single complete JSON object containing `id`, with `update` replacing the declaration by ID. Example pool file: `{"id":"shared","max_lanes":2,"per_wave_cap":6,"scarcity":"medium","reserve_floor":1}`. Site files key pools under `quota_pools` instead of an inline `id`. Updating a pool preserves active reservations, cumulative wave usage, and cooldowns, and cannot lower `max_lanes` below active usage. Referenced entities and pools with reservation history cannot be deleted.
- Follow [site-config.example.json](../profiles/site-config.example.json) as the schema reference. Top-level optional `profile` sets the site strategy label. `capability_profiles`, `runtime_nodes`, and `agents` are arrays. Each unit in `agents` binds `profile_id`, `pool_id`, `node_id`, and `principal_id`; usage and cooldowns live on the pool, and tool permissions live on the node. A unit's node and capability profile must share the same harness. Reuse `principal_id` across accounts for the same principal—never generate per-session IDs. Units may constrain `task_families`, `risks`, `require_all` (task flags that must all be present), and `author_paths`, and may declare `effort_tiers` and `require_delivery`.
- A profile's `dims` is a subset of the six dimensions: `coupled_implementation`, `mechanical_execution`, `adversarial_review`, `adjudication`, `verifiable_research`, and `long_context_multimodal`. `priors` must have exactly one entry per declared dimension, with `score` in `0`–`5`, `confidence` in `0`–`1`, `source` as a source ID, and `timestamp` as a timezone-aware ISO timestamp. IDs, host aliases, and version tags must start with an alphanumeric character, may include `.`, `-`, and `_`, and cannot contain consecutive dots (`..`).
- Import only trusted, credential-free configs. Unknown fields, secret-like field names, duplicate JSON keys, out-of-range values, and dangling references fail with a non-zero exit code and a stderr `error` object. Field-name checks cannot detect secrets disguised inside ordinary values. All routing inputs must be UTF-8 JSON regular files no larger than 1 MiB.
- `validate` checks a full site config offline. `import` merges inside a single transaction without removing omitted items: identical declarations replay cleanly, conflicts roll back (use `update` for changes), and the site strategy label remains fixed once set. `export` outputs declarations only, sorted by ID with pool defaults populated. Schema v9 adds profile, node, pool-policy, unit-binding, and site-label tables; legacy v8 pools without policy rows default to `low` scarcity and `0` reserve floor.

### Generating Replayable Inputs

```bash
# Run on each execution host and keep each output separately
mao preflight --refresh --json > local-l0.json
# On the coordinator sharing state, pass each report by host alias (--preflight is repeatable)
mao registry snapshot --wave-id wave-01 --preflight local=local-l0.json \
  --inputs inputs.json --json > snapshot.json
mao plan --requirement requirement.json --strategy-version routing-v1 \
  --snapshot snapshot.json --json > plan.json
```

Snapshot `site` and `usage` (`active_units`, `wave_used`, `cooldown_until`) come from a single consistent read. `as_of` pins the timestamp used for cooldown checks and `wave_id` selects the wave. L0 outputs are projected onto nodes by host and harness; a node is `ready` only when the binary exists, a version was read, headless support is explicitly confirmed, and the node permits it. Preflight cannot prove authentication or tool permissions—the coordinator must verify report provenance, versions, freshness, and actual runtime mode, supplying `measurements` independently. Nodes without a report are not ready.

Node `permission` is ordered `none < read < write` and tools (`files`, `shell`, `network`, `isolation`) are ordered `denied < advisory < enforced`, taking the minimum of declared and measured values for each field. Unmeasured fields default to `none` or `denied`, and non-ready nodes drop all permissions. Snapshots include `effective_nodes`, which the selector recomputes and rejects on mismatch. Maximum sensitivity is declared by the trusted site with ordering `public < internal < restricted`.

The sample `inputs.json` below uses fictional node and unit IDs to illustrate structure; replace them with site IDs and independently gathered data. Both top-level keys are optional, though missing evidence freezes planning.

```json
{
  "measurements": {
    "build-node": {"permission":"write","tools":{"files":"enforced"}},
    "check-node": {"permission":"read","tools":{"files":"enforced"}}
  },
  "evidence": {
    "writer": {"default":{"p90_seconds":300,"stats":{
      "mechanical_execution":{"n":12,"s":12},
      "delivery":{"n":12,"s":11}
    }}},
    "checker": {"default":{"p90_seconds":180,"stats":{
      "defect_recall":{"n":10,"s":9},
      "clean_pass":{"n":10,"s":10},
      "delivery":{"n":12,"s":12}
    }}}
  }
}
```

- Callers may generate this format directly using Batch 4's `mao evidence export --task-family <family>` (or pass it via `mao registry snapshot --evidence <file>`), or manually provide deduplicated 60-day independently verified summaries matching task family, version, difficulty, and acceptance conditions per [Three Independent Entities](#three-independent-entities-and-stratified-statistics) and [Statistical Gates](#statistical-gates-and-cold-start). The selector never reads the ledger directly. Unannotated `{n, s}` objects assert pre-filtered counts with `0 <= s <= n <= 1,000,000`. Quality failures increment `n` without `s`; delivery is tracked separately from on-time complete receipts. Any bucket carrying a non-empty `failure_class` (including `TRUNCATION`), `verified=false`, or `verdict` of `unverified`/`refuted` is treated as zero valid samples and cannot represent a clean summary; bare counts cannot detect invalid samples mixed inside.
- `evidence` is indexed by unit, effort tier (`default` when unstratified; provide separate entries for each declared tier), and `stats`. Every required dimension must clear its gate independently; adversarial review requires both `defect_recall` and `clean_pass` (plus any explicit overall review or matching role metric if specified). When the task or unit requires delivery—or any tier of the unit provides `delivery`—the selected tier must pass the delivery gate independently. Missing evidence counts as zero samples with no cross-tier borrowing.
- Low risk uses the normal statistical gate. Beta 10th-percentile lower bounds require `n >= 5` and `L >= 0.55` for normal/low risk, and `n >= 10` and `L >= 0.75` for high risk. Numeric values under role `dims` act as additional `L` floors, using the maximum of the risk gate and the role threshold. Priors never enter candidate filtering, ranking, or Beta calculations.

The `requirement.json` example below allows two execution paths. List only paths that satisfy the same acceptance contract, with scope, tools, flags, and sensitivity approved beforehand.

```json
{
  "task_family":"mechanical", "risk":"normal", "sensitivity":"internal",
  "deadline_seconds":600, "flags":["bounded_scope"], "require_delivery":true,
  "paths":["direct-write","patch+isolated-executor"],
  "roles":{
    "author":{"dims":{"mechanical_execution":0.55}},
    "lead_reviewer":{"dims":{"adversarial_review":0.6},"permission":"read","tools":{"files":"enforced"}}
  },
  "independence":{"authors":[],"author_families":[],"different_family":false},
  "named":{}
}
```

### Reading Plans and Reserving Quota

1. `author` and `lead_reviewer` are always required, plus `adjudicator` whenever declared. Every role requires at least `read` permission and `files=enforced` by default (`advisory` may be requested explicitly). Direct-write authors require `write`. Patch authors may be `read`-only while preserving their principal and historical authors; the paired `executor` defaults to `mechanical_execution` and requires `write` with `files`, `shell`, and `isolation` all `enforced`. `roles.executor` may set custom dimensions and requirements for the patch path only. Here `isolation=enforced` relies solely on site-declared and snapshot-verified isolation—the selector does not create sandboxes or worktrees itself (use Batch 5's optional `mao worktree create/claim` and `worker start --worktree` for Git write isolation, noting that a worktree is not a general process or network sandbox).
2. Principals must be pairwise distinct, and historical authors cannot hold other roles. `different_family=true` also requires distinct model families (`author_families` is required whenever historical authors are present). Roles are filled in MRV order (fewest remaining candidates first) with lookahead and backtracking so author selection never takes the last eligible lead reviewer. Per-unit `p90_seconds` values sum along serial paths and are checked against optional `deadline_seconds`; when any unit lacks a P90 value, only the known subtotal is checked, total duration is `null`, and the coordinator verifies timing separately.
3. When `status=planned`, `PICK` specifies the path, each role's unit and effort tier, principal, gate calculations, author set, and `reservations`. High risk maximizes minimum margin first, then minimizes high-scarcity pool units; `low`/`normal` reverse that order. Remaining ties break by total duration (unknown sorted last), stable path name, and role-sorted unit and tier IDs. `feasible_count` includes the top pick; `NEXT` lists up to three runner-up plans. `SKIP` records rejection reasons by path, role, unit, and tier—entries with `when_assigned` indicate conflicts arising only under that partial assignment, keeping one witness per class.
4. When `status=frozen`, `PICK` is empty and dispatch must stop even though the command exits `0`. Inspect `reasons` and `SKIP`, supply qualified candidates or verified measurements, and replan. The selector never approves review debt. Named constraints (e.g., `"named":{"author":"writer"}`) narrow candidates; only when a full assignment is feasible apart from the named unit's statistical gate does `overrides` list `override_requires_approval` with blank `approver`, `reason`, and `expiry` for external case-by-case approval. There is no authorization toggle in the selector, and an unapproved override cannot be dispatched or used for self-review.
5. `shadow` recommends at most one unit that missed lead-reviewer metrics while still meeting permissions, independence, and quota availability—preferring non-high-scarcity pools, then lowest prior score and stable ID. Shadow reviewers cannot sign off or block the primary path and are isolated after 360 seconds without a first artifact or 600 seconds without a receipt. Shadow units are not included in `PICK` reservations; running one requires separate reservation and isolation enforcement.
6. Call `mao pool reserve` using each entry's `wave_id`, `pool_id`, and `units` from `reservations`, reusing one `plan_id` across the plan (one call per pool; multiple serial roles sharing a pool share a single unit). Pass `--adjudication` only when `adjudication=true`. Launch workers only after all reservations succeed and role independence and host readiness are reconfirmed. `mao plan` itself neither reserves quota nor dispatches workers.
7. Save both input files, `strategy_version`, code version, and plan output. `mao.selector.plan(requirement, strategy_version, snapshot)` performs no I/O, clock reads, randomness, or input mutation. `snapshot_sha256` and `requirement_sha256` use the same canonical JSON encoding as contracts: identical inputs replay identically even with reordered object keys (array order is part of the input), whereas regenerating a snapshot changes timestamps or usage. Hashes verify replay consistency only and do not prove input authenticity or freshness.

## Batch 4: Posterior Evidence Aggregation and Shadow Comparison

> **outcome-v2 evidence:** the manual verdict examples below are one-v1. For outcome-v2, use `evidence record` with the frozen TaskSpec family and no manual verdict; at least one required independent check is necessary for a sample, settlement supplies the evidence, a receipt alone gives no vote, delivery timing uses worker exit, and a v2 shadow plan requires `--dispatch` with its outcome matching settlement.

### Attribution and Posterior Statistics

```bash
# Record routing attribution for an existing dispatch (contract verdicts, failure ledger, and receipts are aggregated automatically)
mao evidence record --dispatch "$DISPATCH_ID" --unit writer \
  --task-family mechanical --role author --dimension mechanical_execution \
  --deadline-seconds 300 --json

# Non-contract workflows (review, adjudication, research): record attribution per dimension first (verdict may be passed inline or added later via verdict)
mao evidence record --dispatch "$REVIEW_DISPATCH_ID" --unit checker \
  --task-family mechanical --role lead_reviewer --dimension defect_recall \
  --verdict verified --verdict-source independent_review --json
mao evidence record --dispatch "$REVIEW_DISPATCH_ID" --unit checker \
  --task-family mechanical --role lead_reviewer --dimension clean_pass --json
mao evidence verdict --dispatch "$REVIEW_DISPATCH_ID" \
  --dimension clean_pass --verdict verified --verdict-source independent_review --json

# Query stratified 60-day statistics (use --as-of to pin the replay timestamp)
mao evidence stats --task-family mechanical --window-days 60 --json
mao evidence list --unit writer --limit 20 --json
```

- **Quality sample rules**: Aggregates only first attempts (`attempt = 1` and `retry_of IS NULL`) inside the trailing window `[as_of - window_days, as_of]` with independent verification (`verified` counts as success, `refuted` as failure). `TRUNCATION`, `QUOTA`, and `INFRA` never penalize quality; `CONTRACT_VIOLATION` is isolated under `compliance` (`compliance_rate`, `violations`, `L`); `unverified` results, `internal-only` receipts, and retries are counted under `excluded` instead of `(n, s)`. Only in-window operational, `CONTRACT_VIOLATION`, and manual `QUALITY` ledger rows exercise this precedence—expired out-of-window rows no longer shadow current-window independent verdicts, verified receipts, or contract samples, while in-window manual `QUALITY` still defers to verified contract failures. Contract evidence SHA-256 digests are verified on read: post-check drift downgrades to `unverified`, while drift after a refutation retains `previous_refuted`.
- **Cross-dimension attribution consistency**: One `dispatch_id` may record multiple `dimension` rows provided `unit_id`, `effort`, `task_family`, `role`, `mode`, and `deadline_seconds` match; conflicts return a structured `conflict` (including `conflicting_fields` and `existing_dimension`). Replaying the same dimension is idempotent, while distinct dimensions can record independent verdicts and notes.
- **Shared lower-bound calculation**: All `L` values call `mao.selector.beta_lower(n, s)` and `BASE_GATES` directly rather than duplicating approximations (`4/5 → 0.490`, `9/10 → 0.690`, `13/14 → 0.764`).
- **Delivery and P90 latency**: One vote per dispatch (deduplicated by `dispatch_id`, including retries), grouped by `unit × effort × harness × model × mode × task_family × deadline_seconds`. A non-truncated, on-time receipt with `outcome=succeeded` counts as delivery success; `p90_seconds` computes nearest-rank P90 (`sorted[ceil(0.9 * k) - 1]`) over completed receipt durations, alongside diagnostic `startup_rate` and `truncation_rate`.
- **Resource and node signal isolation**: `resource` summarizes live pool state and in-window `QUOTA`/`TRUNCATION` counts, while `node_health` summarizes node-level `INFRA` counts—completely separate from quality metrics.

### Exporting Directly to the Batch 3 Selector

```bash
# Option 1: Merge external measurements and pass directly to registry snapshot --inputs
mao evidence export --task-family mechanical --measurements measurements.json \
  --json > inputs.json
mao registry snapshot --wave-id wave-01 --preflight local=local-l0.json \
  --inputs inputs.json --json > snapshot.json

# Option 2: Export evidence standalone and pass it via registry snapshot --evidence
mao evidence export --task-family mechanical --json > evidence.json
mao registry snapshot --wave-id wave-01 --preflight local=local-l0.json \
  --inputs measurements.json --evidence evidence.json --json > snapshot.json

mao plan --requirement requirement.json --strategy-version routing-v1 \
  --snapshot snapshot.json --json > plan.json
```

- `export` requires `--task-family`, outputs only registered units and declared `effort_tiers`, and validates results with `mao.selector.validate_evidence` before returning. If a `(unit, effort, dimension)` bucket mixes multiple roles, acceptance versions, difficulties, or CLI versions—or if `(unit, effort)` delivery samples mix multiple `deadline_seconds`, `mode`, `harness`, or `model` availability groups—`export` refuses silent merging with a conflict error; filter explicitly (e.g., `--deadline-seconds`, `--mode`).

### Shadow Recommendation Comparison

```bash
# Record planned recommendation vs. actual choice (record-only: does not modify plans, reserve pools, or dispatch)
mao shadow record --plan-file plan.json \
  --actual-path direct-write \
  --actual-role author=writer:default --actual-role lead_reviewer=checker:default \
  --task "$TASK_ID" --dispatch "$DISPATCH_ID" --task-family mechanical \
  --override-reason "coordinator matched plan" --json

# Record outcome later and generate hit-rate and disagreement reports
mao shadow outcome "$COMPARISON_ID" --outcome verified --notes "all checks passed" --json
mao shadow list --disagreements-only --json
mao shadow report --task-family mechanical --json
```

- Accepts `--actual-file <json>`, inline `--actual-path`/`--actual-role`, or `--actual-frozen`. `report` computes total comparisons, `exact_match` hit rate, `unit_match` hit rate, outcome distributions across `planned`/`frozen` and `agreed`/`disagreed`, per-role agreement rates, and the full disagreement list.
- **Security and upgrade**: Schema v10 adds only `dispatch_evidence` and `shadow_comparisons` plus 4 indexes, preserving all v9 data under integrity and foreign-key checks. `evidence record/verdict` and `shadow record/outcome` are coordinator-only (refused when worker environment variables are present). Evidence notes, shadow `override_reason`, and outcome notes reject obvious credential assignments, Bearer tokens, and private-key markers before persistence while allowing normal non-sensitive text discussing token usage or authorization flows.

## Batch 5: Cheap-Pool Drift Probes and Worktree Write Isolation

### Cheap-Pool Drift Probes (`mao probe`)

```bash
# Offline verification of the bundled probe suite (does not open the database; fails closed on tampering)
mao probe suite --json

# Plan a probe (read-only, zero side effects; only low-scarcity pools are eligible by default, minimum interval >= 7 days)
mao probe plan --unit bounded-worker --min-interval-days 7 --max-cases 3 --json

# Optional explicit pool reservation (reuses the pool transaction, never uses --adjudication, never auto-dispatches)
mao probe plan --unit bounded-worker --reserve --plan-id probe-01 --wave-id w1 --probe-run-id prun-01 --json

# Bind a probe result to a real dispatch and independent verdict (syncs attribution to Batch 4 evidence and computes drift)
mao probe record --dispatch "$DISPATCH_ID" --unit bounded-worker \
  --case mech-csv-normalize-01 --probe-run prun-01 --json

# Inspect baselines, freeze status, history, and explicit baseline resets
mao probe status --stale-only --json
mao probe list --unit bounded-worker --json
mao probe reset-baseline --unit bounded-worker --dimension mechanical_execution \
  --reason "investigated model update and accepted new baseline" --json
mao probe events --unit bounded-worker --json
```

Additional common flags: `plan --case` is repeatable (total cannot exceed `--max-cases`); `--suite-file` and `--expected-sha256` apply to `suite`, `plan`, and `record`; `list`/`events --limit` defaults to `50`; `reset-baseline --from-run` and `--clear-baseline` are mutually exclusive. See each subcommand's `--help` for remaining filters, thresholds, and defaults.

- **Versioned suite, packaging, and hash sealing**: The v1 fixed probe suite ships inside the package (`mao/data/probe-suite-v1.json`, mirrored at repo root `probes/probe-suite-v1.json`) covering `mechanical_execution`, `defect_recall`, `clean_pass`, and `verifiable_research` (3 cases per dimension, 12 total). Before loading or persisting, `mao` checks canonical SHA-256, the bundled seal hash, duplicate JSON keys, and credentials or URL credentials in free text (with safe-terminology exceptions). Persisted `probe_suites.content_json` is re-hashed on read and during `reset-baseline`. Integrity, tampering, duplicate-key, and secret checks fail closed with `SafetyError` (exit code `7`; CLI argument errors return exit code `2`).
- **Quota safety and blind-test budget**: Without `--reserve`, `probe plan` opens the existing state database strictly read-only without creating or migrating it (failing explicitly if uninitialized or pending upgrade); `--as-of` simulated clocks are permitted in read-only preview only. `probe plan --reserve` checks approval expiry and frequency caps against the trusted current clock inside the write transaction; `probe record` also checks scarce-pool approval validity against the trusted current clock without enforcing minimum-interval frequency caps—frequency caps constrain planning and new reservations only, never blocking late result recording or delayed verdicts (`--verdict-at` is stored solely as the historical verdict timestamp in `dispatch_evidence`). By default only `scarcity=low` pools can become due; `medium`/`high` scarce pools have zero default blind-test budget. Read-only previews without valid approval still return a payload with `eligible=false`, `due=false`, and `reasons` containing `scarce_pool_requires_approval` or `approval_expired`, whereas `--reserve` and `probe record` reject with `BlockedError`. Approvals must be supplied per run/case via `--approver`, `--approval-reason`, and `--approval-expiry`—never standing, and rejected once expired. The "1 defect + 1 clean" blind pair is assembled by the coordinator using explicit `--case` flags; auto-slicing filters by the unit profile's supported dimensions and optional `--dimension`, then takes the first `max_cases` cases in suite order. The default minimum interval is 7 days: early plans preview `due=false` with `frequency_cap` and `next_eligible_at`, blocking new reservations with `BlockedError` (exact replays bound to the same run are exempt). Explicit `--reserve` calls `reserve_pool(..., adjudication=False)` to protect the adjudication reserve floor and binds strictly to a new or identical unreleased probe run (rejecting released or non-probe `plan_id`s). When a `probe_runs` row exists, `probe record` enforces matching `unit_id`, `effort`, `pool_id`, `suite_sha256`, and planned case list (unreserved runs can still be recorded normally).
- **Deduplication and posterior evidence integration**: `probe record` is coordinator-only, enforces a unique `dispatch_id` per case (`idx_probe_results_dispatch`), validates unit dimension support, and checks for a real verified receipt when `--verdict-source receipt` is used. It shares the 60-day window-aware verdict resolver so expired historical failures never trigger false drift or block recovery. `mode="probe"` and `probe-*` attributions are reserved for `probe record`'s transactional path—manual `mao evidence record` cannot pre-create or modify probe attributions—and delayed `mao evidence verdict` calls reconcile deduplication and drift state through the same path. Repeated runs of the same `(unit_id, effort, suite_version, case_id)` are persisted for audit and drift comparison, flagged `is_duplicate_case=1`, and never increase quality sample count `n` (visible under `excluded.duplicate_probe`). Only first attempts count toward quality; `INFRA`, `QUOTA`, `TRUNCATION`, and `CONTRACT_VIOLATION` never penalize quality.
- **Complete probe sets and drift freezing**: A complete probe set is formed when every case of a dimension under `(unit, effort, dimension, suite_version, probe_run_id)` has a first-attempt independent quality verdict (`verified` or `refuted`). The first complete set meeting the minimum sample guardrail (default `min_drift_n = 3`, configurable floor `2`) sets the baseline. When a later complete set drops by `>= 0.20` in pass rate or `>= 0.15` in Beta lower bound `L` relative to baseline, `mao` sets `stale=1` (recording reason and timestamp) and **never automatically lowers the baseline**. Only complete sets meeting `min_drift_n` persist evaluation sequence numbers, completion order, and anchors; smaller complete sets (`n < min_drift_n`) return `status=insufficient_n` without updating `evaluated_runs_json`, `eval_seq`, or anchors. Excluded or unverified results do not form a complete set. Replaying previously evaluated runs or recording late sets older than the freeze or baseline reset never auto-clears a freeze; only a qualifying complete set produced after the freeze or an explicit coordinator `mao probe reset-baseline` clears it and logs an entry in `probe_drift_events`. `mao registry snapshot` exports `stale_evidence` in the same consistent read transaction, and `mao plan` hard-filters stale units (`SKIP` logs `evidence_stale` and `evidence_stale:<dim>`), which named overrides cannot bypass.

If the first result of a legacy v11 draft run lacks saved drift thresholds, appending cases or adding quality-eligible verdicts returns `probe_drift_policy_unknown`. Retain legacy rows for audit and collect a fresh complete probe set under a new run ID with explicit thresholds.

### Local Git Worktree Write Isolation (`mao worktree`)

```bash
# Create an isolated worktree at an explicit path outside the repository (local repos only, argv-only git)
mao worktree create --id wt-feat-1 --repo "$REPO" \
  --path "$WORKTREE_PARENT/wt-feat-1" --branch feat/isolated-1 --base HEAD --json
mao worktree list --json
mao worktree show wt-feat-1 --json

# Atomic single-writer claim and release (at most one active writer per worktree)
mao worktree claim wt-feat-1 --task "$TASK_ID" --principal alice --json
mao worktree release wt-feat-1 --task "$TASK_ID" --principal alice --json

# Optional integration with local workers (opt-in; cannot be combined with --host != local or non-empty --workdir)
mao worker start --task "$TASK_ID" --agent claude --worktree wt-feat-1 --json
# Confirm worker exit and verify before releasing (automatically releases the claim bound at start)
mao worker release "$WORKER_ID" --json

# Retain for review, safe removal, or partial-failure reconciliation (removal requires explicit --confirm; branch retained by default)
mao worktree retain wt-feat-1 --reason "keep for review" --json
mao worktree retain wt-feat-1 --clear --json
mao worktree remove wt-feat-1 --confirm --json
mao worktree reconcile wt-feat-1 --json
```

Additional common flags: `create --existing-branch` registers an existing local branch; `claim`/`release` accept `--dispatch` in place of task/principal ownership flags; `mark-stale --reason` is required, and `release --stale` also requires `--reason`; `list` supports `--status` and `--repo`.

Legacy v11 draft workers lacked a start-time claim ID. After confirming the writer has exited, run `mao worktree release` explicitly with the original owner parameters to clean up those claims.

- **Path and trust boundaries**: Supports local non-bare Git repositories only; remote hosts and URLs matching `scheme://` or `user@host:path` fail explicitly without echoing the raw URL. Note that scp-style `host:path` without `user@` is not matched by that rule and falls through to local path validation, where `repo_not_found` details echo the input string—never put credentials or sensitive hostnames in `--repo`. All `git` calls use argv arrays, no shell, a minimal credential-free environment, and timeouts; note the local-repo trust boundary that a stripped environment still permits repository-local Git hooks to execute. Before creation, `mao` verifies that the target path has no `..` traversal, no symlink escape, is not a non-empty directory, does not sit inside the source repo / `.git` / state directory, does not nest or overlap existing or registered worktrees, and uses a valid branch name not checked out elsewhere. `claim` and `worker start` re-verify no-follow paths, Git worktree registration, common dir, and branch identity. `remove` likewise re-verifies no-follow paths, registration, and common dir, with `require_branch_match=False` so a branch mismatch relative to the ledger's expected branch does not block cleanup (HEAD mismatch against Git registration is still rejected, and dirty files, retained state, and active/stale claim gates remain enforced). At `worker start`, `O_DIRECTORY|O_NOFOLLOW` file descriptors and `os.fchdir` pin the working directory.
- **Single-writer invariant and stale handling**: `BEGIN IMMEDIATE` transactions and partial unique index `idx_worktree_claims_one_active` enforce at most one active writer per worktree; same-owner replays are idempotent, competing claims fail, and release requires an exact owner match. Every worker-bound release path (including same-owner release and `--stale` release after `mark-stale`) verifies the bound worker's process/process-group liveness and exit confirmation, keeping doubtful or live writers fenced. Confirmed `spawn_failed` launches where no child process started (including supervisor internal spawn failures) release the claim in the same transaction; `mark-stale`, `worker abandon`, and unconfirmed `supervisor_crashed`/`startup_timeout` transitions explicitly mark the claim `stale`, preventing silent preemption by new writers.
- **Safe cleanup, partial-operation recovery, and acceptance contract integration**: `create` and `remove` persist intent states (`creating`/`removing`) inside `BEGIN IMMEDIATE` before invoking Git, blocking concurrent claims, worker starts, and `retain` during cleanup. `remove` requires `--confirm`, rejects retained worktrees, active/stale claims, and any modified, untracked, or gitignored files (`git status --porcelain --untracked-files=all --ignored`), never silently runs `--force`, and verifies the Git ref after removal before reporting `branch_retained`. If a Git hook fails, times out, or a trailing SQLite write fails, the ledger keeps `creating`/`removing`/`reconcile_needed` and never deletes a dirty worktree—inspect via `mao worktree show <id>` and align safely via `mao worktree reconcile <id>`. Acceptance contracts (`mao contract create --root <worktree_path>`) can target a worktree root directly: `contract_runner` snapshots consistently ignore worktree `.git` files, and `mao contract recheck` triggers Tree Drift downgrades on post-check edits inside the worktree.
- **Schema v11 upgrade**: Adds 7 probe/worktree tables and 8 indexes while retaining all v6–v10 data. Pre-upgrade validation checks full column constraints, foreign keys, and the exact table, column order, uniqueness, and partial-predicate definitions of safety-critical unique indexes. `worktree_id` is written to worker request hashes only when explicitly bound, keeping existing v10 `--request-id` requests replayable.

## Design Adjudication Summary

| Design Question | Decision | Rationale |
| :--- | :--- | :--- |
| Modeling key | Three independent entities with stratified statistics | A 5-tuple misses shared pools, whereas an 8-tuple fragments sample sizes too thinly. Samples merge only after replay confirms equivalence. |
| Statistical gates | Neutral Beta lower bound; priors for trial ordering only | Prior shrinkage can let zero-sample candidates pass prematurely. Cold start relies on independently backed slices instead. |
| Probe budget | No routine probes on scarce pools; periodic checks on cheap pools; case-by-case blind pairs | Protects scarce quota while still detecting model drift and verifying defect recall. |
| Path ranking | Minimum margin `m` | Additive utility can mask weak dimensions; minimum margin avoids manual weight tuning. |
| Availability | Grouped receipt-rate gate with non-blocking shadow checks | Pool-level dual thresholds misfire on small samples. |
| Named assignments | May override statistical gates only (with approval) | Preserves emergency flexibility while keeping safety and independent sign-off intact. |
| Failure taxonomy | Five failure classes with explicit attribution | Isolates tampering while preventing post-check tree modifications from being misclassified as violations. |
| Role assignment | Dynamic by posterior evidence | Teams or pools can automatically resume lead review once delivery and quality recover. |
| Implementation order | Preflight, ledger, and pool locks first; acceptance contracts before selector | Contains environment and quota failures first, then establishes trustworthy quality labels. |
| Unique lead reviewer | MRV ordering, lookahead, and freeze on infeasibility | Prevents author selection from consuming the last independent lead reviewer. |

## Project Defaults

1. **No-reviewer deferral**: When no independent lead reviewer is available, only low-risk tasks whose contract explicitly permits deferral and whose automated checks are all green may proceed on review debt with case-by-case approval. Record the backstop reviewer and due date; the task cannot be marked `verified` until the debt is cleared. Medium/high-risk, P0, and shared-state tasks must freeze.
2. **Scarce-pool blind-test budget**: Active blind-test budget for scarce pools defaults to zero. Only when the conditions in [Statistical Gates and Cold Start](#statistical-gates-and-cold-start) hold may a single blind pair (one known-defect case and one defect-free case) be approved case by case, protecting required tasks and the adjudication reserve floor.
3. **Local rework caps**: Local rework is capped at 1 implementation fix and at most 2 review-revision rounds. Each round must provide fresh evidence; recurring errors trigger re-selection.
