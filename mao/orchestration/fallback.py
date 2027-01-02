"""Descriptive replay of two independently measured, pinned solo workers."""
from __future__ import annotations

from collections import Counter, defaultdict
from decimal import Decimal
from statistics import mean

from mao.canonical import require_hex64
from mao.orchestration.evaluation import paired_interval
from mao.orchestration.schema import fields, identifier, integer, require
from mao.routing_data import number, valid_cli_version


VERSION = "workflow-fallback-v1"
UNKNOWN_REASONS = ("unverified", "not_dispatched", "no_worker", "quota", "infra", "truncation", "contract_violation")


def _check_target(row, unit_id, target):
    """Match the selected unit, actual launch and any reported usage to the pin."""
    attempt = row["first_attempt"]
    decisions = row.get("decisions")
    attempts = integer(row.get("worker_attempts"), "worker attempts", 0, 1)
    for field in ("runtime_recoveries", "retired_attempts"):
        integer(row.get(field), field, 0, 0)
    revisions = integer(row.get("revisions"), "revisions", 0, 1)
    if row["run_id"] is None:
        require(not attempts and decisions == [] and not revisions, "Invalid unregistered trial")
    else:
        identifier(row["run_id"], "run_id")
        require(isinstance(decisions, list) and len(decisions) == 1 and isinstance(decisions[0], dict),
                "Expected one pinned routing decision")
        decision = decisions[0]
        require_hex64(decision.get("plan_digest"), "plan_digest")
        integer(decision.get("revision"), "decision revision", 1, 1)
        require(decision.get("template") == "solo" and revisions == 1 and decision.get("strategy") == row["strategy"],
                "Only unrevised solo trials can be replayed")
        nodes = decision.get("nodes")
        fields(nodes, ("execute",))
        node = nodes["execute"]
        require(isinstance(node, dict) and node.get("unit_id") == unit_id
                and all(node.get(k) == v for k, v in target.items()), "Routing decision differs from pinned target")

    if attempts:
        identifier(attempt["dispatch_id"], "dispatch_id")
    else:
        require(attempt["dispatch_id"] is None and attempt["target"] is None, "Unexpected first dispatch")
    if attempt["target"] is None:
        require(attempt["outcome"] == "unknown"
                and attempt["reason"] == ("no_worker" if attempts else "not_dispatched"),
                "An unstarted worker cannot supply a verdict")
    else:
        require(attempt["target"] == target, "Worker differs from pinned target")
    usage = row.get("worker_usage")
    require(isinstance(usage, list) and len(usage) <= attempts, "Unexpected worker usage records")
    for item in usage:
        require(isinstance(item, dict) and item.get("dispatch_id") == attempt["dispatch_id"]
                and item.get("adapter") == target["adapter"] and item.get("requested_model") == target["model"]
                and (item.get("requested_effort") or "default") == target["effort"]
                and item.get("cli_version", attempt["cli_version"]) == attempt["cli_version"]
                and not item.get("multiple_models") and item.get("served_model", target["model"]) == target["model"],
                "Worker usage differs from pinned target")


def project_trial(row, unit_id, target):
    """Retain only the evidence and prices used by the paired estimator."""
    attempt = row["first_attempt"]
    fields(attempt, ("version", "dispatch_id", "target", "cli_version", "outcome", "reason"))
    integer(attempt["version"], "first-attempt version", 1, 1)
    require("run_id" in row and "audit" in row and "strategy" in row
            and row.get("final_acceptance") in ("pass", "fail", "unverified"),
            "Incomplete benchmark measurement")
    _check_target(row, unit_id, target)
    outcome = attempt["outcome"]
    if outcome != "unknown":
        require(valid_cli_version(attempt["cli_version"]), "Verified outcome requires a CLI version")
    if outcome == "accepted":
        require(attempt["reason"] == "verified_pass" and row.get("final_acceptance") == "pass"
                and row.get("controller_status") == "completed" and row.get("rejected_attempts") == 0,
                "Inconsistent first-attempt acceptance")
    elif outcome == "verified_fail":
        require(attempt["reason"] == "verified_fail" and row.get("final_acceptance") != "pass"
                and row.get("rejected_attempts") == 1, "Inconsistent first-attempt rejection")
    else:
        require(outcome == "unknown" and attempt["reason"] in UNKNOWN_REASONS, "Unsupported first-attempt evidence")
    audit = row["audit"]
    require(audit is None or isinstance(audit, dict) and audit.get("verdict") in ("pass", "fail", "unverified"),
            "Invalid recorded audit")
    verdict = audit["verdict"] if audit and audit["verdict"] != "unverified" else "unknown"
    cost = row.get("cost", {})
    require(isinstance(cost, dict) and (not cost or cost.get("currency") == "USD"), "Invalid experiment estimate")
    return {"outcome": outcome, "audit": verdict, "reason": attempt["reason"],
            "controller_accepted": row["final_acceptance"] == "pass", "workflow_usd": row["workflow_usd"],
            "experiment_usd": cost.get("estimated_total")}


def _score(side):
    fields(side, ("outcome", "audit", "workflow_usd"), ("experiment_usd", "reason", "controller_accepted"))
    require(side["outcome"] in ("accepted", "verified_fail", "unknown"), "Invalid first-attempt outcome")
    require(side["audit"] in ("pass", "fail", "unknown"), "Invalid audit classification")
    accepted = side.get("controller_accepted", side["outcome"] == "accepted")
    require(type(accepted) is bool and (side["outcome"] == "unknown" or accepted == (side["outcome"] == "accepted")),
            "Verdict conflicts with controller acceptance")
    if accepted and side["audit"] == "fail":
        return "false_acceptances"
    if side["outcome"] == "accepted":
        return "confirmed" if side["audit"] == "pass" else "unknown"
    return side["outcome"]


def _cost(values):
    known = []
    for value in values:
        if value is not None:
            number(value, "estimated USD", 10**18)
            known.append(Decimal(str(value)))
    return len(known), sum(known) if len(known) == len(values) else None


def summarize_fallback(pairs: list[dict]) -> dict:
    """Score the full matrix. Only A's verifier can trigger B, never an audit."""
    require(isinstance(pairs, list) and pairs, "Fallback replay requires matched trials")
    seen = set()
    changes = defaultdict(list)
    triggered_cases = set()
    scores = {key: Counter() for key in ("a", "b", "replay")}
    unknowns = {key: Counter() for key in scores}
    costs = {key: [] for key in (*scores, "experiment")}
    rescues = Counter()
    for pair in pairs:
        fields(pair, ("case", "trial", "A", "B"))
        case = identifier(pair["case"], "case")
        key = case, integer(pair["trial"], "trial", 0, 4)
        require(key not in seen, "Duplicate fallback pair")
        seen.add(key)
        a, b = pair["A"], pair["B"]
        first, second = _score(a), _score(b)
        trigger = a["outcome"] == "verified_fail"
        replay = second if trigger else first
        if trigger:
            triggered_cases.add(case)
            rescues[second] += 1
        for name, score, side in (("a", first, a), ("b", second, b), ("replay", replay, b if trigger else a)):
            scores[name][score] += 1
            if score == "unknown":
                reason = "audit_unavailable" if side["outcome"] == "accepted" else side.get("reason", "unverified")
                require(reason in (*UNKNOWN_REASONS, "audit_unavailable"), "Unknown failure reason")
                unknowns[name][reason] += 1
        changes[case].append(int(replay == "confirmed") - int(second == "confirmed"))
        costs["a"].append(a["workflow_usd"])
        costs["b"].append(b["workflow_usd"])
        costs["replay"].append(a["workflow_usd"])
        if trigger:
            costs["replay"].append(b["workflow_usd"])
        costs["experiment"].extend(side.get("experiment_usd") for side in (a, b))

    # The matrix has the same repetitions per case. Resample whole cases, keeping
    # repeated attempts together. Sort by case to make seeded draws order-independent.
    repetitions = 1 + max(trial for _, trial in seen)
    require(len(seen) == len(changes) * repetitions, "Unbalanced fallback repetitions")
    differences = [mean(changes[name]) for name in sorted(changes)]
    triggers = scores["a"]["verified_fail"]
    result = {
        "version": VERSION, "advisory_only": True, "status": "ok" if triggers else "no_verified_failures",
        "cases": len(changes), "pairs": len(pairs), "trigger_cases": len(triggered_cases),
        "triggers": triggers, "rescued": rescues["confirmed"], "trigger_unknown": rescues["unknown"],
        "trigger_false_acceptances": rescues["false_acceptances"],
        "rescue_rate": rescues["confirmed"] / triggers if triggers else None,
        "confirmation_rate_delta_vs_b": mean(differences),
        "case_bootstrap_interval_95": paired_interval(differences, minimum=5),
    }
    for name, counts in scores.items():
        for metric in ("confirmed", "unknown", "false_acceptances", "verified_fail"):
            result[f"{metric}_{name}"] = counts[metric]
        result[f"confirmation_rate_{name}"] = counts["confirmed"] / len(pairs)
        result[f"unknown_reasons_{name}"] = dict(sorted(unknowns[name].items()))
    totals = {}
    for name, values in costs.items():
        priced, total = _cost(values)
        result[f"priced_workflows_{name}"] = priced
        result[f"required_workflows_{name}"] = len(values)
        result[f"pricing_coverage_{name}"] = priced / len(values)
        result[f"usd_{name}"] = float(total) if total is not None else None
        totals[name] = total
    result["usd_delta_vs_b"] = (float(totals["replay"] - totals["b"])
                                if totals["replay"] is not None and totals["b"] is not None else None)
    return result
