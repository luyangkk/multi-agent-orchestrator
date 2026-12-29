# Routing, Registry, Pools, and Decision Cards (Tier 2)

Load this reference for Tier 2 dispatches requiring evidence-based routing (`registry`, `evidence`, `plan`, `shadow`), shared quota pools, failure classification, or the full 6-field Decision Card. Tier 1 (`mao dispatch quick`) only requires a 1-line sync note.

## Route by Evidence and Reserve Capacity

Treat capability as versioned data. Keep estimates for a model and task family separate from node readiness and shared account quota. Write acceptance checks, risk, tool/data boundaries, deadline, and required signatures into the brief first. Check permissions, context, delivery and quality evidence, capacity, and independence before comparing cost. Record why each candidate was skipped; a cheap fallback must pass the same hard gates.

### Protect Independent Review

- Identify principals across accounts, hosts, and sessions. Record all authors (including original authors of patches applied by someone else). Author set, lead reviewer, and adjudicator must be pairwise disjoint.
- Freeze when a required role is unavailable. Review debt is allowed only when the contract permits deferral, risk is low, all checks pass, and the user approves that case (record follow-up reviewer and due date; never for medium/high risk, P0, or shared state).
- Scarce-pool blind-test budget defaults to zero unless explicitly approved for a single blind pair (one known defect, one clean case).

### Compare local configurations before registration

When `capability-eval-v1` is available, preview a synthetic comparison with `mao capability suite --agent codex --agent claude --case edit-05 --json`. Check `max_calls` against the approved budget before `capability run --execute`. Resume with the same suite and output directory. Use `capability matrix` to inspect passing, failed and unverified attempts separately. Only pinned `--target UNIT ADAPTER MODEL EFFORT` smoke configurations matching the local registry can export first-trial quality counts. Seeded engineering exercises cannot grant routing evidence. Trial pools limit a single suite and do not reserve production quota. Keep synthetic results separate from production history and use `probe` for drift checks. See `docs/capability-evaluation.md`.

### Register the Site and Plan Offline

1. Prepare a credential-free site file (`docs/general-routing.md#batch-3-registry-and-offline-selection`), validate, and import:

   ```bash
   mao registry validate --file site.json --json
   mao registry import --file site.json --json
   mao registry list unit --json
   mao registry export --json > declarations.json
   ```

2. Run `mao preflight --refresh --json > local-l0.json` on each execution host. Check freshness and actual login separately. Record independently measured node access in `measurements.json`.
3. Record dispatch evidence attributions and export posterior evidence for the task family, acceptance version, effort tier, and execution conditions:

   ```bash
   mao evidence record --dispatch "$DISPATCH_ID" --unit writer \
     --task-family mechanical --role author --dimension mechanical_execution \
     --deadline-seconds 300 --json
   mao evidence stats --task-family mechanical --json
   mao evidence export --task-family mechanical --json > evidence.json
   ```

4. Build a frozen snapshot and run the deterministic planner:

   ```bash
   mao registry snapshot --wave-id wave-01 --preflight local=local-l0.json \
     --inputs measurements.json --evidence evidence.json --json > snapshot.json
   mao plan --requirement requirement.json --snapshot snapshot.json \
     --strategy-version routing-v1 --json > plan.json
   ```

   Include the rendered `task_spec` object in the routing requirement. To compare recommendations in shadow mode without altering plans:

   ```bash
   mao shadow record --plan-file plan.json --actual-path direct-write \
     --actual-role author=writer --actual-role lead_reviewer=checker \
     --task "$TASK_ID" --dispatch "$DISPATCH_ID" --task-family mechanical --json
   mao shadow outcome "$COMPARISON_ID" --outcome verified --json
   mao shadow report --task-family mechanical --json
   ```

   Sanitize evidence notes, `--override-reason`, and outcome notes — credentials, bearer tokens, and private-key markers are rejected.

5. Check `status` even on exit 0. Read `PICK`, `NEXT`, and `SKIP`. On `frozen`, pause dispatch and resolve the missing role or constraint. Never substitute shadow or self-review.
6. Reserve each entry in `reservations` before dispatch using one plan ID across pools. Keep adjudication units available.

### Decision Card Before Every Tier 2 Dispatch

Present or send a compact decision card before every Tier 2 `mao worker start` (including retries):

- **Needs**: task family, risk/sensitivity, verification method (contract, checks, independent review).
- **Choice**: host × adapter × model/effort × role(s) × permission mode and tool grants.
- **SKIP**: key reasons alternatives were rejected (including `frozen` or override needs).
- **Quota**: pool, units, wave, current usage/cap, reserve floor.
- **Waivers**: `none`, or each gate/override/review-debt exception with approver, reason, expiry.
- **Fallback**: failure handling (stop, retry, re-review, rollback) and isolation deadline.

Routine low-risk dispatches may proceed after syncing; explicit approval **before launch** is required for above-budget scarce-quota use, high-risk work, gate waivers/overrides, and widened permission grants.

### Preflight and Shared Pools

Probe in the actual dispatch channel (non-interactive SSH may have a bare `PATH` and different credential stores).

```bash
mao preflight --ttl 300 --json
mao preflight --refresh --json
mao pool create --id shared --max-lanes 2 --per-wave-cap 6 --json
mao pool show shared --json
mao pool reserve shared --plan-id build-01 --wave-id wave-01 --units 1 --json
# Launch once, then confirm physical exit before releasing the lanes.
mao pool release shared --plan-id build-01 --json
```

Respect `cooldown`, `lane_limit`, `wave_cap`, and `reserve_floor` in `error.details.reason`.

### Classify Before Retrying

Check `mao ledger list --dispatch <dispatch_id> --json` and record evidence with `mao ledger record --dispatch <dispatch_id> --class <class> --reason "<sanitized evidence>" --json`. Only independently established **QUALITY** failures count against capability.

| Class | Coordinator action |
| :--- | :--- |
| `INFRA` | Stop dispatching to the affected node. Repair launch/permission issues, retry at most once at the same effort. |
| `QUOTA` | Freeze the shared pool on 429/exhaustion: `mao pool cooldown shared --seconds 900 --json` (15 then 30 min backoff). Stop the wave after two failed retries. |
| `TRUNCATION` | Mark incomplete output, timeout, or missing required receipt unverified. Recover only complete delimited items; avoid automatic retries. |
| `CONTRACT_VIOLATION` | Record attributable tampering/scope overreach separately, reject, and stop local fixes. |
| `QUALITY` | Record independent disproof and failing diff. Allow one implementation fix and at most two review-fix rounds; reselect if the same error recurs. |
