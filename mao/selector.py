"""Deterministic, offline path and role selection. All time and evidence are inputs."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any

from mao import outcome, task_profiles
from mao.models import FAILURE_CLASSES, wave_block
from mao.routing_data import (
    ACCESS, DIMS, DIRECT, ENFORCEMENT, PATCH, SENSITIVITY, _reject_secret_values, _reject_secrets, choices, effective_nodes,
    fields, identifier, identifiers,
    integer, number, require, timestamp, tools, validate_site,
)


ROLES = ("author", "lead_reviewer", "adjudicator", "executor")
REVIEW = ("defect_recall", "clean_pass")
METRICS = DIMS + REVIEW + ROLES + ("delivery",)
# A declared dimension describes what can be attempted. Only independent
# evidence can qualify it. No profile or effort score enters this calculation.
BASE_GATES = {"low": (5, 0.55), "normal": (5, 0.55), "high": (10, 0.75)}


def beta_lower(n: int, s: int) -> float:
    """Invert I_x(s+1,n-s+1) via the Binomial(n+1,x) upper tail."""
    integer(n, "n")
    integer(s, "s")
    require(s <= n <= 1_000_000, "Expected 0 <= s <= n <= 1000000")
    trials, first = n + 1, s + 1
    log_choose = math.lgamma(trials + 1) - math.lgamma(first + 1) - math.lgamma(trials - first + 1)
    # The 10th percentile is below the mean. From this upper bracket the
    # terms decrease, so even large near-perfect records need no factorials.
    lo, hi = 0.0, (s + 1) / (n + 2)
    for _ in range(55):
        x = (lo + hi) / 2
        term = math.exp(log_choose + first * math.log(x) + (trials - first) * math.log1p(-x))
        tail = term
        for k in range(first, trials):
            if tail >= 0.1 or term < 1e-18:
                break
            term *= (trials - k) * x / ((k + 1) * (1 - x))
            tail += term
        if tail < 0.1:
            lo = x
        else:
            hi = x
    return (lo + hi) / 2


def _requirement(req: dict) -> None:
    fields(req, ("task_family", "risk", "sensitivity", "paths", "roles"),
           ("independence", "named", "deadline_seconds", "flags", "require_delivery", "task_spec"))
    identifier(req["task_family"], "task_family")
    require(req["risk"] in tuple(BASE_GATES), "Expected low, normal or high risk")
    require(req["sensitivity"] in SENSITIVITY, "Invalid sensitivity")
    paths = req["paths"]
    choices(paths, "paths", (DIRECT, PATCH))
    identifiers(req.get("flags", []), "flags")
    require(type(req.get("require_delivery", False)) is bool, "require_delivery must be boolean")
    if "deadline_seconds" in req:
        number(req["deadline_seconds"], "deadline_seconds", 1e12)
    rules = req.get("independence", {})
    fields(rules, (), ("authors", "author_families", "different_family"))
    for key in ("authors", "author_families"):
        identifiers(rules.get(key, []), key)
    require(type(rules.get("different_family", False)) is bool, "different_family must be boolean")
    if rules.get("different_family") and rules.get("authors"):
        require(rules.get("author_families"), "Provide prior author families for family separation")
    roles = req["roles"]
    fields(roles, ("author", "lead_reviewer"), ("adjudicator", "executor"))
    if "executor" in roles:
        require(PATCH in paths, "Executor settings require the patch path")
    for spec in roles.values():
        fields(spec, ("dims",), ("permission", "tools"))
        require(spec.get("permission", "read") in ACCESS, "Invalid role permission")
        tools(spec.get("tools", {}), required=True)
        fields(spec["dims"], (), DIMS)
        require(spec["dims"], "A role must require at least one dimension")
        for threshold in spec["dims"].values():
            number(threshold, "dimension threshold")
    named = req.get("named", {})
    fields(named, (), tuple(roles) + (("executor",) if PATCH in paths else ()))
    for key in named.values():
        identifier(key, "named unit")


def _counts(stat: dict) -> tuple[int, int]:
    fields(stat, ("n", "s"), ("verified", "failure_class", "verdict"))
    n, s = stat["n"], stat["s"]
    integer(n, "n")
    integer(s, "s")
    require(s <= n <= 1_000_000, "Expected 0 <= s <= n <= 1000000")
    require(type(stat.get("verified", True)) is bool, "verified must be boolean")
    require(stat.get("failure_class") in (None, *FAILURE_CLASSES), "Invalid failure_class")
    require(stat.get("verdict") in (None, "verified", "unverified", "refuted"), "Invalid verdict")
    if (not stat.get("verified", True) or stat.get("verdict") in ("unverified", "refuted")
            or stat.get("failure_class") is not None):
        return 0, 0
    return n, s


def validate_evidence(index: dict, evidence: Any) -> None:
    """Apply the planner's evidence schema and secret-key rejection at capture time."""
    _reject_secrets(evidence)
    fields(evidence, (), tuple(index["unit"]))
    for key, tiers in evidence.items():
        fields(tiers, (), tuple(index["unit"][key].get("effort_tiers", ["default"])))
        for record in tiers.values():
            fields(record, ("stats",), ("p90_seconds",))
            if "p90_seconds" in record:
                number(record["p90_seconds"], "p90_seconds", 1e12)
            fields(record["stats"], (), METRICS)
            for stat in record["stats"].values():
                _counts(stat)


def validate_stale_evidence(index: dict, stale: Any) -> None:
    """Validate optional drift-frozen stale_evidence markers in a snapshot."""
    _reject_secrets(stale)
    fields(stale, (), tuple(index["unit"]))
    for key, tiers in stale.items():
        fields(tiers, (), tuple(index["unit"][key].get("effort_tiers", ["default"])))
        for dims in tiers.values():
            fields(dims, (), DIMS + REVIEW)
            for entry in dims.values():
                fields(entry, ("stale", "reason", "stale_since"), ("suite_version",))
                require(type(entry["stale"]) is bool, "stale must be boolean")
                require(isinstance(entry["reason"], str) and entry["reason"].strip(), "stale reason required")
                timestamp(entry["stale_since"])
                if entry.get("suite_version") is not None:
                    identifier(entry["suite_version"], "suite_version")


def _snapshot(data: dict) -> tuple[dict, dict]:
    fields(data, ("site", "as_of", "wave_id", "usage", "reports", "measurements", "evidence"),
           ("effective_nodes", "stale_evidence"))
    index = validate_site(data["site"])
    identifier(data["wave_id"], "wave_id")
    timestamp(data["as_of"])
    fields(data["usage"], tuple(index["pool"]))
    for usage in data["usage"].values():
        fields(usage, ("active_units", "wave_used", "cooldown_until"))
        integer(usage["active_units"], "active_units")
        integer(usage["wave_used"], "wave_used")
        if usage["cooldown_until"] is not None:
            timestamp(usage["cooldown_until"])
    effective = effective_nodes(index, data["reports"], data["measurements"])
    if "effective_nodes" in data:
        require(data["effective_nodes"] == effective, "Inconsistent effective permission snapshot")
    validate_evidence(index, data["evidence"])
    validate_stale_evidence(index, data.get("stale_evidence", {}))
    return index, effective


def _gates(spec: dict, role: str, record: dict, delivery: bool, base: tuple, cache: dict) -> dict:
    min_n, minimum = base
    stats = record.get("stats", {})
    required = {}
    for dim, cutoff in spec["dims"].items():
        metrics = REVIEW if dim == "adversarial_review" else (dim,)
        if dim == "adversarial_review" and dim in stats:
            metrics = (*metrics, dim)
        for metric in metrics:
            required[metric] = max(minimum, cutoff)
    if role in stats:
        required.setdefault(role, minimum)
    if delivery or "delivery" in stats:
        required["delivery"] = minimum
    gates = {}
    for metric, threshold in sorted(required.items()):
        n, s = _counts(stats.get(metric, {"n": 0, "s": 0}))
        if (n, s) not in cache:
            cache[n, s] = beta_lower(n, s)
        lower = cache[n, s]
        gates[metric] = {
            "n": n, "s": s, "L": lower, "threshold": threshold,
            "passed": n >= min_n and lower >= threshold,
        }
    return gates


def _permission(path: str, role: str, spec: dict) -> tuple[str, dict]:
    writing = role == "executor" or role == "author" and path == DIRECT
    access = max("write" if writing else "read", spec.get("permission", "read"), key=ACCESS.index)
    required = {"files": "enforced", **spec.get("tools", {})}
    if role == "executor":
        required.update(files="enforced", shell="enforced", isolation="enforced")
    return access, required


def _blocks(req: dict, path: str, role: str, spec: dict, unit: dict, profile: dict,
            node: dict, effective: dict, pool: dict, usage: dict, as_of: str) -> list:
    reasons = []
    if not effective["ready"]:
        reasons.append("not_ready")
    access, required = _permission(path, role, spec)
    if ACCESS.index(effective["permission"]) < ACCESS.index(access):
        reasons.append("permission")
    for tool, needed in sorted(required.items()):
        actual = effective["tools"][tool]
        if ENFORCEMENT.index(actual) < ENFORCEMENT.index(needed):
            reasons.append(("advisory_not_enforced:" if actual == "advisory" else "tool_denied:") + tool)
    if SENSITIVITY.index(node["sensitivity"]) < SENSITIVITY.index(req["sensitivity"]):
        reasons.append("sensitivity")
    if req["task_family"] not in unit.get("task_families", [req["task_family"]]):
        reasons.append("task_family")
    if req["risk"] not in unit.get("risks", tuple(BASE_GATES)):
        reasons.append("risk")
    if role == "author" and path not in unit.get("author_paths", (DIRECT, PATCH)):
        reasons.append("author_path")
    if set(unit.get("require_all", [])) - set(req.get("flags", [])):
        reasons.append("missing_task_flags")
    if spec["dims"].keys() - set(profile["dims"]):
        reasons.append("missing_dimension")
    if usage["cooldown_until"] and timestamp(usage["cooldown_until"]) > timestamp(as_of):
        reasons.append("cooldown")
    if usage["active_units"] >= pool["max_lanes"]:
        reasons.append("lane_full")
    wave = wave_block(pool.get("per_wave_cap"), usage["wave_used"], 1,
                      pool.get("reserve_floor", 0), role == "adjudicator")
    if wave:
        reasons.append(wave)
    rules = req.get("independence", {})
    if role != "author":
        if unit["principal_id"] in rules.get("authors", []):
            reasons.append("role_conflict")
        if rules.get("different_family") and profile["family"] in rules.get("author_families", []):
            reasons.append("family_conflict")
    return reasons


def _candidates(req: dict, path: str, index: dict, effective: dict, data: dict,
                cache: dict, skips: list, shadows: list) -> dict:
    roles = dict(req["roles"])
    if path == PATCH:
        roles.setdefault("executor", {"dims": {"mechanical_execution": 0}})
    else:
        roles.pop("executor", None)
    candidates = {}
    for role, spec in sorted(roles.items()):
        named = req.get("named", {}).get(role)
        options = []
        candidates[role] = options
        if named and named not in index["unit"]:
            skips.append({"path": path, "role": role, "unit_id": named, "reasons": ["unknown_unit"]})
        for key, unit in sorted(index["unit"].items()):
            profile = index["profile"][unit["profile_id"]]
            node = index["node"][unit["node_id"]]
            pool = index["pool"][unit["pool_id"]]
            hard = _blocks(req, path, role, spec, unit, profile, node, effective[node["id"]], pool,
                           data["usage"][pool["id"]], data["as_of"])
            tiers = data["evidence"].get(key, {})
            delivery = (req.get("require_delivery") or unit.get("require_delivery")
                        or any("delivery" in tier["stats"] for tier in tiers.values()))
            for effort in sorted(unit.get("effort_tiers", ["default"])):
                record = tiers.get(effort, {})
                p90 = record.get("p90_seconds")
                reasons = hard.copy()
                stale_dims = data.get("stale_evidence", {}).get(key, {}).get(effort, {})
                for dim in sorted(spec["dims"]):
                    check_metrics = (dim, *REVIEW) if dim == "adversarial_review" else (dim,)
                    for metric in check_metrics:
                        if stale_dims.get(metric, {}).get("stale") is True:
                            if "evidence_stale" not in reasons:
                                reasons.append("evidence_stale")
                            tag = f"evidence_stale:{metric}"
                            if tag not in reasons:
                                reasons.append(tag)
                if p90 is not None and p90 > req.get("deadline_seconds", math.inf):
                    reasons.append("deadline_p90")
                gates = _gates(spec, role, record, delivery, BASE_GATES[req["risk"]], cache)
                failed = [metric for metric, gate in gates.items() if not gate["passed"]]
                identity = {"unit_id": key, "effort": effort}
                candidate = {
                    **identity, "principal_id": unit["principal_id"], "family": profile["family"],
                    "pool_id": pool["id"], "node_id": node["id"], "profile_id": profile["id"],
                    "p90_seconds": p90, "gates": gates,
                }
                if failed and not reasons and role == "lead_reviewer":
                    prior = min(profile["priors"][dim]["score"] for dim in spec["dims"])
                    shadows.append((path, prior, candidate))
                if named and named != key:
                    reasons.append("not_named")
                if reasons or failed:
                    skip = {"path": path, "role": role, **identity, "reasons": reasons.copy()}
                    if failed:
                        skip["reasons"].append("beta_gate")
                        skip["failed_gates"] = {metric: gates[metric] for metric in failed}
                    skips.append(skip)
                # A named statistical miss participates only in feasibility
                # analysis for approval requests. It can never become a PICK.
                if not reasons and (not failed or named == key):
                    options.append(candidate)
    return candidates


def _conflict(candidate: dict, assigned: dict, req: dict, *, enforce_deadline: bool = True) -> str | None:
    other = assigned.values()
    if any(c["principal_id"] == candidate["principal_id"] for c in other):
        return "role_conflict"
    if req.get("independence", {}).get("different_family"):
        if any(c["family"] == candidate["family"] for c in other):
            return "family_conflict"
    # Shadows run off the critical path; their own isolation timeouts apply.
    if enforce_deadline and "deadline_seconds" in req:
        seconds = sum(c["p90_seconds"] or 0 for c in other) + (candidate["p90_seconds"] or 0)
        if seconds > req["deadline_seconds"]:
            return "deadline_p90"
    return None


def _assign(req: dict, path: str, choices: dict, assigned: dict, conflicts: dict):
    """Recompute remaining domains after every pick, including author lookahead."""
    if len(assigned) == len(choices):
        yield assigned
        return
    domains = {}
    for role, candidates in choices.items():
        if role in assigned:
            continue
        viable = []
        for candidate in candidates:
            reason = _conflict(candidate, assigned, req)
            if reason:
                key = (path, role, candidate["unit_id"], candidate["effort"], reason)
                # One deterministic witness per conditional rejection keeps
                # SKIP bounded even when many partial assignments overlap.
                if key not in conflicts:
                    conflicts[key] = {
                        "path": path, "role": role, "unit_id": candidate["unit_id"],
                        "effort": candidate["effort"], "reasons": [reason],
                        "when_assigned": {k: {"unit_id": c["unit_id"], "effort": c["effort"]}
                                          for k, c in sorted(assigned.items())},
                    }
            else:
                viable.append(candidate)
        domains[role] = viable
    # An empty domain prunes this branch. Backtracking preserves a unique
    # reviewer even if it shares a principal with several author units.
    role = min(domains, key=lambda k: (len(domains[k]), k))
    for candidate in domains[role]:
        yield from _assign(req, path, choices, {**assigned, role: candidate}, conflicts)


def gate_margin(candidate: dict) -> float:
    return min(gate["L"] - gate["threshold"] for gate in candidate["gates"].values())


def routing_priorities(strategy: str, margin: float, scarce: int, seconds: float | None) -> tuple:
    duration = seconds if seconds is not None else math.inf
    if strategy == "quality":
        return -margin, scarce, duration
    if strategy == "economy":
        return scarce, duration, -margin
    return scarce, -margin, duration


def _combination(path: str, assigned: dict, pools: dict, wave_id: str) -> dict:
    roles = dict(sorted(assigned.items()))
    pool_ids = sorted({c["pool_id"] for c in roles.values()})
    reservations = [
        {"pool_id": key, "wave_id": wave_id, "units": 1,
         "adjudication": all(role == "adjudicator" for role, c in roles.items() if c["pool_id"] == key)}
        for key in pool_ids
    ]
    margin = min(gate_margin(candidate) for candidate in roles.values())
    durations = [c["p90_seconds"] for c in roles.values()]
    return {
        "path": path, "roles": roles, "reservations": reservations,
        "authors": [roles["author"]["principal_id"]],
        "margin": margin, "scarce_units": sum(pools[k].get("scarcity") == "high" for k in pool_ids),
        "p90_seconds": sum(durations) if None not in durations else None,
    }


def _rank(combination: dict, high: bool) -> tuple:
    priorities = routing_priorities("quality" if high else "balanced", combination["margin"],
                                    combination["scarce_units"], combination["p90_seconds"])
    stable = tuple((role, c["unit_id"], c["effort"]) for role, c in combination["roles"].items())
    return (*priorities, combination["path"], stable)


def _shadow(req: dict, pick: dict, shadows: list, data: dict, pools: dict) -> dict | None:
    available = []
    for path, prior, candidate in shadows:
        if path != pick["path"] or _conflict(candidate, pick["roles"], req, enforce_deadline=False):
            continue
        key = candidate["pool_id"]
        pool, usage = pools[key], data["usage"][key]
        # A shadow runs separately, never spending the primary plan's unit.
        extra = int(any(res["pool_id"] == key for res in pick["reservations"]))
        if usage["active_units"] + extra >= pool["max_lanes"]:
            continue
        if wave_block(pool.get("per_wave_cap"), usage["wave_used"] + extra, 1,
                      pool.get("reserve_floor", 0), False):
            continue
        available.append((pool.get("scarcity") == "high", -prior, candidate["unit_id"],
                          candidate["effort"], candidate))
    if not available:
        return None
    return {
        **min(available, key=lambda entry: entry[:-1])[-1],
        "role": "shadow_checker", "blocking": False, "can_sign": False,
        "no_first_artifact_seconds": 360, "no_receipt_seconds": 600,
    }


from mao.canonical import sha256_digest as _hash


def plan(requirement: dict, strategy_version: str, snapshot: dict) -> dict:
    """Evaluate a frozen input without acquiring resources or reading the clock."""
    identifier(strategy_version, "strategy_version")
    _requirement(requirement)
    dispatch = {}
    if "task_spec" in requirement:
        raw, spec_sha = outcome.canonical_task_spec(requirement["task_spec"])
        spec = json.loads(raw)
        task_profiles.validate_profile(spec)
        require(spec["family"] == requirement["task_family"], "TaskSpec family must match task_family")
        min_risk = {"low": "low", "medium": "normal", "high": "high", "critical": "high"}[spec["risk"]]
        levels = tuple(BASE_GATES)
        require(levels.index(requirement["risk"]) >= levels.index(min_risk), "Routing risk is below the TaskSpec risk")
        dispatch = {"dispatch": outcome.dispatch_plan(spec, spec_sha)}
        _reject_secret_values(dispatch)
        requirement = {**requirement, "task_spec": spec}
    index, effective = _snapshot(snapshot)
    req = requirement
    min_n, minimum = BASE_GATES[req["risk"]]
    skips, shadows, best = [], [], []
    conflicts, cache, approvals = {}, {}, {}
    feasible = 0
    freezes = []
    for path in sorted(req["paths"]):
        if path == DIRECT and "executor" in req.get("named", {}):
            freezes.append({"path": path, "reason": "named_executor_requires_patch"})
            continue
        choices = _candidates(req, path, index, effective, snapshot, cache, skips, shadows)
        missing = [role for role, options in choices.items() if not options]
        if missing:
            freezes.append({"path": path, "reason": "no_candidate", "roles": missing})
            continue
        before = feasible
        for assigned in _assign(req, path, choices, {}, conflicts):
            pending = [(role, c) for role, c in assigned.items()
                       if any(not g["passed"] for g in c["gates"].values())]
            if pending:
                for role, c in pending:
                    key = (path, role, c["unit_id"], c["effort"])
                    approvals[key] = {
                        "status": "override_requires_approval", "path": path, "role": role,
                        "unit_id": c["unit_id"], "effort": c["effort"],
                        "required_fields": ["approver", "reason", "expiry"],
                        "approver": None, "reason": None, "expiry": None,
                    }
                continue
            combination = _combination(path, assigned, index["pool"], snapshot["wave_id"])
            combination["authors"] = sorted(set(combination["authors"]) |
                                            set(req.get("independence", {}).get("authors", [])))
            feasible += 1
            best.append(combination)
            best.sort(key=lambda item: _rank(item, req["risk"] == "high"))
            del best[4:]
        if feasible == before:
            reason = ("override_requires_approval" if any(k[0] == path for k in approvals)
                      else "no_joint_assignment")
            freezes.append({"path": path, "reason": reason})
    pick = best[0] if best else None
    return {
        "strategy_version": strategy_version, "snapshot_sha256": _hash(snapshot),
        "requirement_sha256": _hash(req), "gate": {"min_n": min_n, "min_L": minimum},
        "status": "planned" if pick else "frozen", "reasons": [] if pick else freezes,
        "PICK": pick, "NEXT": best[1:], "feasible_count": feasible,
        "SKIP": skips + [conflicts[k] for k in sorted(conflicts)],
        # A successful PICK needs no statistical override, including for
        # named tiers or alternate paths that were explored and rejected.
        "overrides": [] if pick else [approvals[k] for k in sorted(approvals)],
        "shadow": _shadow(req, pick, shadows, snapshot, index["pool"]) if pick else None,
        **dispatch,
    }


def workflow_candidates(requirement: dict, snapshot: dict, role: str) -> dict:
    """Reuse hard routing and evidence gates for one role in a workflow DAG."""
    _requirement(requirement)
    require(requirement["paths"] == [DIRECT], "Workflow candidates require the direct path")
    require(role in requirement["roles"], "Unknown routing role")
    index, effective = _snapshot(snapshot)
    skips, shadows = [], []
    choices = _candidates(requirement, DIRECT, index, effective, snapshot, {}, skips, shadows)
    candidates = [candidate for candidate in choices[role]
                  if all(gate["passed"] for gate in candidate["gates"].values())]
    candidates.sort(key=lambda candidate: (candidate["unit_id"], candidate["effort"]))
    return {"candidates": candidates, "skipped": [item for item in skips if item["role"] == role]}
