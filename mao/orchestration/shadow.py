"""Observe workflow choices before launch and score only the executed worker."""

from __future__ import annotations

from collections import Counter, defaultdict
from itertools import combinations
import json

from mao.errors import MaoError
from mao.evidence import DEFAULT_WINDOW_DAYS, _p90, _resolve_window
from mao.models import _coordinator_only
from mao.orchestration.live import observe_workflow
from mao.orchestration.schema import digest, require
from mao.orchestration.templates import ROLES
from mao.routing_data import timestamp


VERSION = "workflow-shadow-v1"
STRATEGIES = ("baseline", "learning", "ml")
DECISIVE = ("verified", "refuted")
MIN_RUNS = 30
MIN_DIFFERENCES = 10
MIN_COVERAGE = 0.8


def _choice(route):
    return {key: route[key] for key in ("unit_id", "effort")}


def record(store, dispatch_id, plan, node, route, decision, policy, cli_version):
    """Freeze all votes inside the transaction registering the single real worker."""
    info = decision["learning"]
    name = node["id"]
    require(decision["plan_digest"] == plan["plan_digest"], "Shadow decision belongs to another plan")
    comparison = info["nodes"][name]
    options = comparison["candidates"]
    actual = _choice(route)
    chosen = next(item for item in options if _choice(item) == actual)
    fallback = info.get("fallback")
    if (comparison["proposed"] == comparison["baseline"]
            and not any(c["n"] >= info["min_runs"] for c in options)):
        fallback = fallback or "insufficient_history"
    votes = {"baseline": comparison["baseline"], "learning": None if fallback else comparison["proposed"],
             "ml": comparison.get("ml_preference")}
    abstentions = {}
    if fallback:
        abstentions["learning"] = fallback
    ml = chosen.get("ml", {})
    if votes["ml"] is None:
        abstentions["ml"] = ("disabled" if not info["ml_advice"] else "single_candidate" if len(options) == 1
                             else "tie" if all("predicted_pass" in c.get("ml", {}) for c in options)
                             else "incomplete_predictions")
    prediction = None
    if "predicted_pass" in ml:
        prediction = {"ml": ml["predicted_pass"], "constant": (chosen["s"] + 1) / (chosen["n"] + 2)}
    # Hold the choice set, eligibility rules and versions fixed for readiness checks.
    cohort = digest([VERSION, info["scope"], node["role"], plan["template"], decision["strategy"],
                     policy["routing"]["roles"][node["role"]], policy["routing"].get("criterion_dims"),
                     policy["routing"]["learning"], sorted(c.get("group", "") for c in options)])
    data = {
        "version": VERSION, "cohort": cohort, "plan_digest": plan["plan_digest"],
        "revision": plan["revision"], "node": name, "role": node["role"], "template": plan["template"],
        "task_family": "coding" if "workspace" in policy else "report", "risk": plan["contract"]["risk"],
        "mode": info["mode"], "strategy": decision["strategy"], "cli_version": cli_version,
        "actual": actual, "votes": votes, "abstentions": abstentions, "prediction": prediction,
        "executed_policy": "learning" if info["applied"] else "baseline",
    }
    store.execute_idempotent("workflow-shadow-" + dispatch_id, "workflow.shadow", data, lambda: data)


def record_usage(store, dispatch_id, usage):
    keys = ("input_tokens", "output_tokens", "cached_input_tokens", "cache_creation_input_tokens", "reasoning_tokens")
    counters = {k: usage[k] for k in keys if k in usage}
    store.execute_idempotent("workflow-usage-" + dispatch_id, "workflow.usage", counters, lambda: counters)


_OBSERVATIONS = """
SELECT d.dispatch_id, d.run_id, w.adapter, w.model, w.effort, w.started_at, w.ended_at,
       w.exit_confirmed_at, w.termination_pending, w.exit_code, w.termination_reason,
       m.created_at, m.response_json AS shadow, s.decision, o.state AS outcome_state,
       v.response_json AS verdict, u.response_json AS usage,
       (SELECT group_concat(DISTINCT failure_class) FROM failure_ledger f
        WHERE f.dispatch_id = d.dispatch_id) AS failures
FROM mutation_receipts m
JOIN dispatches d ON d.dispatch_id = substr(m.request_id, length('workflow-shadow-') + 1)
JOIN workers w ON w.dispatch_id = d.dispatch_id
LEFT JOIN outcome_settlements s ON s.dispatch_id = d.dispatch_id
LEFT JOIN outcomes o ON o.dispatch_id = d.dispatch_id
LEFT JOIN mutation_receipts v ON v.request_id = 'workflow-sample-' || d.dispatch_id
    AND v.method = 'workflow.sample' AND v.state = 'completed'
LEFT JOIN mutation_receipts u ON u.request_id = 'workflow-usage-' || d.dispatch_id
    AND u.method = 'workflow.usage' AND u.state = 'completed'
WHERE m.method = 'workflow.shadow' AND m.request_id GLOB 'workflow-shadow-*'
  AND m.state = 'completed' AND m.updated_at >= ?
"""


def _outcome(row, final):
    if not row["exit_confirmed_at"] or row["termination_pending"]:
        return "pending"
    failures = set((row["failures"] or "").split(",")) - {""}
    if "CONTRACT_VIOLATION" in failures:
        return "contract_violation"
    if row["termination_reason"] in ("stopped_by_coordinator", "stopped_by_signal", "abandoned"):
        return "cancelled"
    if failures - {"QUALITY"} or row["termination_reason"] != "normal_exit" or row["exit_code"] != 0:
        return "operational"
    if not row["verdict"] or final == "invalid":
        return "unverified"
    passed = json.loads(row["verdict"])["passed"]
    if passed and not failures and row["decision"] == "accepted" and row["outcome_state"] == "sealed":
        return "verified" if final == "pass" else "unverified"
    if not passed and "QUALITY" in failures and row["decision"] == "rejected":
        return "refuted"
    return "unverified"


def _read(store, since, now, run_id, role, task_family):
    rows, runs = [], {}
    with store._connect() as conn:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        query = _OBSERVATIONS
        params = [since.strftime("%Y-%m-%dT%H:%M:%SZ")]
        if run_id is not None:
            query += " AND d.run_id = ?"
            params.append(run_id)
        for row in conn.execute(query + " ORDER BY d.rowid", params):
            if not since <= timestamp(row["created_at"]) <= now:
                continue
            data = json.loads(row["shadow"])
            if (role and data["role"] != role) or (task_family and data["task_family"] != task_family):
                continue
            require(data["version"] == VERSION and data["actual"]["effort"] == (row["effort"] or "default"),
                    "Inconsistent workflow shadow observation")
            key = row["run_id"]
            if key not in runs:
                try:
                    # Nested store reads reuse this thread's active transaction.
                    runs[key] = observe_workflow(store, key)["final_acceptance"]
                except MaoError:
                    runs[key] = "invalid"
            duration = None
            if row["started_at"] and row["ended_at"]:
                duration = max(0.0, (timestamp(row["ended_at"]) - timestamp(row["started_at"])).total_seconds())
            rows.append({**data, "run_id": key, "dispatch_id": row["dispatch_id"], "created_at": row["created_at"],
                         "adapter": row["adapter"], "model": row["model"], "final_acceptance": runs[key],
                         "failure_classes": sorted(row["failures"].split(",")) if row["failures"] else [],
                         "outcome": _outcome(row, runs[key]), "seconds": duration,
                         "usage": json.loads(row["usage"]) if row["usage"] else None})
    return rows, runs


def _rate(numerator, denominator):
    return numerator / denominator if denominator else None


def _metrics(rows):
    outcomes = Counter(r["outcome"] for r in rows)
    verified = outcomes["verified"]
    graded = verified + outcomes["refuted"]
    usage = [r["usage"] for r in rows if r["usage"] is not None]
    seconds = [r["seconds"] for r in rows if r["seconds"] is not None]
    return {"dispatches": len(rows), "outcomes": dict(outcomes), "graded": graded,
            "verified_rate": _rate(verified, len(rows)), "graded_pass_rate": _rate(verified, graded),
            "timed": len(seconds), "p90_seconds": _p90(seconds), "usage_reported": len(usage),
            "input_tokens": sum(u["input_tokens"] for u in usage) if usage else None,
            "output_tokens": sum(u["output_tokens"] for u in usage) if usage else None}


def _strategy(rows, strategy):
    groups = defaultdict(list)
    for row in rows:
        vote = row["votes"][strategy]
        key = "abstained" if vote is None else "agreed" if vote == row["actual"] else "disagreed"
        groups[key].append(row)
    votes = len(rows) - len(groups["abstained"])
    return {"coverage": _rate(votes, len(rows)), "agreement": _rate(len(groups["agreed"]), votes),
            "abstentions": dict(Counter(r["abstentions"][strategy] for r in groups["abstained"])),
            "actual_outcomes": {k: _metrics(groups[k]) for k in ("agreed", "disagreed", "abstained")}}


def _pair(rows, left, right):
    paired = [r for r in rows if r["votes"][left] is not None and r["votes"][right] is not None]
    different = sum(r["votes"][left] != r["votes"][right] for r in paired)
    return {"paired": len(paired), "disagreements": different, "rate": _rate(different, len(paired))}


def _readiness(rows, strategy):
    # One initial decision per run and cohort. A repair cannot add another vote.
    initial = {}
    for row in rows:
        if row["revision"] == 1:
            initial.setdefault(row["run_id"], row)
    comparable = [r for r in initial.values() if r["outcome"] in DECISIVE and r["votes"][strategy] is not None]
    differences = sum(r["votes"]["baseline"] != r["votes"][strategy] for r in comparable)
    coverage = _rate(len(comparable), len(initial))
    reasons = []
    if len(comparable) < MIN_RUNS:
        reasons.append("insufficient_graded_runs")
    if differences < MIN_DIFFERENCES:
        reasons.append("insufficient_disagreements")
    if coverage is None or coverage < MIN_COVERAGE:
        reasons.append("insufficient_coverage")
    return {"initial_runs": len(initial), "graded_pairs": len(comparable), "coverage": coverage,
            "disagreements": differences, "ready_for_controlled_trial": not reasons, "reasons": reasons}


def _calibration(rows):
    pairs = [r for r in rows if r["prediction"] and r["outcome"] in DECISIVE]
    result = {"graded_predictions": len(pairs)}
    for key in ("ml", "constant"):
        loss = sum((r["prediction"][key] - (r["outcome"] == "verified")) ** 2 for r in pairs)
        result[key + "_brier"] = _rate(loss, len(pairs))
    return result


def report(store, *, window_days=DEFAULT_WINDOW_DAYS, run_id=None, role=None, task_family=None, details=False):
    _coordinator_only("Workflow shadow reporting requires a coordinator")
    require(role is None or role in ROLES, "Unknown workflow role")
    since, now, start, end = _resolve_window(window_days, None)
    rows, runs = _read(store, since, now, run_id, role, task_family)
    cohorts, targets = defaultdict(list), defaultdict(list)
    for row in rows:
        cohorts[row["cohort"]].append(row)
        targets[row["actual"]["unit_id"], row["actual"]["effort"], row["adapter"],
                row["model"], row["cli_version"]].append(row)
    groups = []
    for key, subset in sorted(cohorts.items()):
        group = {field: subset[0][field] for field in ("role", "risk", "task_family", "mode", "strategy", "template")}
        groups.append({**group, "cohort": key, "actual": _metrics(subset), "calibration": _calibration(subset),
                       "readiness": {s: _readiness(subset, s) for s in ("learning", "ml")}})
    result = {
        "version": VERSION, "since": start, "as_of": end, "window_days": window_days,
        "filters": {"run": run_id, "role": role, "task_family": task_family},
        "runs": len(runs), "final_acceptance": dict(Counter(runs.values())), "actual": _metrics(rows),
        "by_target": [{"unit_id": unit, "effort": effort, "adapter": adapter, "model": model,
                       "cli_version": version, **_metrics(samples)}
                      for (unit, effort, adapter, model, version), samples in targets.items()],
        "strategies": {s: _strategy(rows, s) for s in STRATEGIES},
        "pairs": {a + "_vs_" + b: _pair(rows, a, b) for a, b in combinations(STRATEGIES, 2)},
        "cohorts": groups, "automatic_promotion": False,
        "trial_thresholds": {"graded_runs": MIN_RUNS, "disagreements": MIN_DIFFERENCES, "coverage": MIN_COVERAGE},
        "interpretation": "Only executed workers have outcomes. Agreement cannot establish a policy improvement.",
    }
    if details:
        result["rows"] = rows
    return result
