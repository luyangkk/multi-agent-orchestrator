"""Freeze independently verified workflow feedback for the next routing decision."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import json

from mao.canonical import require_hex64
from mao.errors import BlockedError, NotFoundError, ValidationError
from mao.evidence import DEFAULT_WINDOW_DAYS, _p90
from mao.orchestration import advisor
from mao.orchestration.schema import digest, fields, identifier, integer, require
from mao.routing_data import timestamp
from mao.selector import BASE_GATES, beta_lower, gate_margin


VERSION = "workflow-learning-v1"


def validate_learning(routing):
    config = routing["learning"]
    fields(config, ("mode",), ("window_days", "ml_advice", "analysis_project"))
    if "analysis_project" in config:
        identifier(config["analysis_project"], "analysis_project")
    require(config["mode"] in ("shadow", "apply"), "Expected shadow or apply learning mode")
    require(routing.get("record_evidence") is True, "Learning requires routing.record_evidence")
    require(routing.get("strategy") != "first_fit", "first_fit is a fixed baseline")
    integer(config.get("window_days", DEFAULT_WINDOW_DAYS), "window_days", 1, DEFAULT_WINDOW_DAYS)
    require(type(config.get("ml_advice", False)) is bool, "ml_advice must be boolean")


def _scope(contract, policy):
    verifier = policy["verifier"]
    return digest([VERSION, "coding" if "workspace" in policy else "report", contract["risk"],
                   contract["signals"]["task_type"], contract["scope"]["sensitivity"],
                   contract["acceptance"], contract.get("requirements"),
                   verifier["principal_id"], verifier["command"], policy["launch"]["timeout_sec"]])


def group_id(route, profile, version, node, dimensions):
    return digest([route["unit_id"], route["effort"], route["node_id"], route["principal_id"],
                   route["pool_id"], route["profile_id"], profile["harness"], profile["model"],
                   version, node["role"], sorted(node["acceptance_ids"]), sorted(dimensions)])


def analysis_context(plan, policy, node, spec, as_of):
    """An explicit analysis boundary, separate from the production ranking key."""
    contract = plan["contract"]
    verifier = policy["verifier"]
    project = policy["routing"]["learning"]["analysis_project"]
    boundary = digest([project, "workspace" in policy, contract["risk"], contract["scope"]["sensitivity"],
                       node["role"], spec, verifier["principal_id"], verifier["command"],
                       verifier["timeout_sec"], policy["launch"]["timeout_sec"], policy["launch"]["stall_timeout_sec"]])
    parents = {item["id"]: item["depends_on"] for item in plan["nodes"]}
    frontier = {node["id"]}
    depth = 0
    while frontier:
        depth += 1
        frontier = {p for name in frontier for p in parents[name]}
    return {"version": 1, "boundary": boundary, "decision": timestamp(as_of).timestamp(),
            "depth": depth, "criteria": len(node["acceptance_ids"]), "sources": len(node["evidence_ids"])}


def record_sample(store, dispatch_id, contract, policy, launch, passed):
    """Keep decisive shadow verdicts even when a repair cannot train the router."""
    if not launch.get("learning_group") and "learning" not in policy["routing"]:
        return
    sample = {"scope": _scope(contract, policy), "group": launch.get("learning_group"),
              "features": advisor.features(contract), "passed": passed}
    if launch.get("workflow_role"):
        sample.update(workflow_role=launch["workflow_role"], cli_version=launch["cli_version"], risk=contract["risk"])
    if "analysis" in launch:
        sample["analysis"] = launch["analysis"]
    usage = launch.get("usage", {})
    if usage.get("reported"):
        sample["tokens"] = usage["input_tokens"] + usage["output_tokens"]
    store.execute_idempotent("workflow-sample-" + dispatch_id, "workflow.sample", sample, lambda: sample)


# Only the coordinator creates workflow.sample alongside a decisive verifier
# result. A manually attributed dispatch or a worker receipt alone cannot train.
_SAMPLES = """
SELECT m.response_json, d.run_id, d.dispatch_id, w.adapter, w.model, w.effort,
       w.started_at, w.ended_at, s.decision, s.created_at,
       o.state AS outcome_state, c.created_at AS completed_at,
       EXISTS (SELECT 1 FROM failure_ledger f WHERE f.dispatch_id = d.dispatch_id
               AND f.failure_class != 'QUALITY') AS operational,
       EXISTS (SELECT 1 FROM failure_ledger f WHERE f.dispatch_id = d.dispatch_id
               AND f.failure_class = 'QUALITY') AS quality_failure
FROM mutation_receipts m
JOIN dispatches d ON d.dispatch_id = substr(m.request_id, length('workflow-sample-') + 1)
JOIN workers w ON w.dispatch_id = d.dispatch_id
JOIN outcome_settlements s ON s.dispatch_id = d.dispatch_id
LEFT JOIN outcomes o ON o.dispatch_id = d.dispatch_id
LEFT JOIN mutation_receipts c ON c.request_id = 'auto-complete-' || d.run_id
    AND c.method = 'workflow.complete' AND c.state = 'completed'
WHERE m.method = 'workflow.sample' AND m.state = 'completed' AND m.updated_at >= ?
  AND d.attempt = 1 AND d.retry_of IS NULL AND w.exit_confirmed_at IS NOT NULL
  AND w.termination_reason = 'normal_exit' AND w.exit_code = 0
ORDER BY d.rowid
"""


def eligible_samples(conn, since, now, excluded, *, scope=None):
    """One label per scope, group and run, shared by training, diagnostics and export."""
    seen = set()
    for row in conn.execute(_SAMPLES, (since.strftime("%Y-%m-%dT%H:%M:%SZ"),)):
        try:
            sample = json.loads(row["response_json"])
        except (TypeError, ValueError, RecursionError):
            raise ValidationError("Invalid workflow sample JSON") from None
        require(isinstance(sample, dict) and {"scope", "group", "features", "passed"} <= sample.keys(),
                "Incomplete workflow sample")
        if scope is not None and sample["scope"] != scope:
            continue
        if sample["group"] is None:
            if scope is None:
                excluded["no_learning_group"] += 1
            continue
        require_hex64(sample["scope"], "sample scope")
        require_hex64(sample["group"], "sample group")
        require(type(sample["passed"]) is bool, "Invalid sample label")
        key = sample["scope"], sample["group"], row["run_id"]
        if key in seen:
            excluded["same_run"] += 1
            continue
        seen.add(key)
        passed = sample["passed"]
        if row["operational"] or (passed and row["quality_failure"]):
            excluded["conflicting_signal"] += 1
            continue
        if passed and (row["decision"] != "accepted" or row["outcome_state"] != "sealed"
                       or not row["completed_at"]):
            excluded["no_final_acceptance"] += 1
            continue
        if not passed and (row["decision"] != "rejected" or not row["quality_failure"]):
            excluded["conflicting_signal"] += 1
            continue
        available = timestamp(row["completed_at"] if passed else row["created_at"])
        if not since <= timestamp(row["created_at"]) <= available <= now:
            excluded["outside_window"] += 1
            continue
        started = timestamp(row["started_at"])
        duration = max(0.0, (timestamp(row["ended_at"]) - started).total_seconds())
        # Settlement time is truncated to whole seconds. Exclude a boundary
        # overlap from training if the holdout starts within that second.
        yield row, {**sample, "seconds": duration, "started": started.timestamp(),
                    "available": available.timestamp() + 1}


def _samples(store, scope, since, now):
    groups = defaultdict(list)
    excluded = Counter()
    with store._connect() as conn:
        for _, sample in eligible_samples(conn, since, now, excluded, scope=scope):
            groups[sample["group"]].append(sample)
    return groups, dict(excluded)


def metrics(rows):
    passes = [row for row in rows if row["passed"]]
    tokens = [row["tokens"] for row in rows if "tokens" in row]
    return {"n": len(rows), "s": len(passes), "p90_seconds": _p90([r["seconds"] for r in passes]),
            "reported_usage": len(tokens), "mean_tokens": sum(tokens) / len(tokens) if tokens else None}


def _summarize(rows, contract, config):
    summary = metrics(rows)
    if config.get("ml_advice"):
        try:
            summary["ml"] = advisor.advise(advisor.train(rows), contract)
        except Exception:
            # The optional diagnostic must never interrupt the verified routing path.
            summary["ml"] = {"status": "unavailable"}
    return summary


def history(store, contract, policy):
    config = policy["routing"]["learning"]
    now = datetime.now(timezone.utc)
    days = config.get("window_days", DEFAULT_WINDOW_DAYS)
    scope = _scope(contract, policy)
    groups, excluded = _samples(store, scope, now - timedelta(days=days), now)
    return {"version": VERSION, "scope": scope, "as_of": now.isoformat(), "window_days": days,
            "ml_advice": config.get("ml_advice", False),
            "min_runs": BASE_GATES[contract["risk"]][0], "excluded": excluded,
            "groups": {key: _summarize(rows, contract, config) for key, rows in groups.items()}}


def freeze(store, identity, contract, policy):
    request = "workflow-learning-" + digest(identity)
    try:
        receipt = store.get_mutation_receipt(request)
    except NotFoundError:
        # Fit outside SQLite's write lock. The session lock serializes controllers.
        summary = history(store, contract, policy)
        saved, _ = store.execute_idempotent(request, "workflow.learning", identity, lambda: summary)
    else:
        require(receipt["method"] == "workflow.learning" and receipt["state"] == "completed"
                and receipt["payload_hash"] == digest(identity), "Learning session identity changed")
        saved = receipt["response"]
    require(saved["version"] == VERSION, "Learning snapshot version changed")
    return saved


def adjusted(route, key, frozen, *, conservative=False):
    """Keep eligibility gates intact. Change ranking only, never pool costs or permissions."""
    stats = frozen["groups"].get(key, {"n": 0, "s": 0})
    result = dict(route)
    margin = gate_margin(route)
    if stats["n"] >= frozen["min_runs"]:
        threshold = max(gate["threshold"] for gate in route["gates"].values())
        rate = beta_lower(stats["n"], stats["s"]) if conservative else stats["s"] / stats["n"]
        observed = rate - threshold
        result["ranking_margin"] = margin + max(-0.1, min(0.1, (observed - margin) / 2))
        if stats["s"] >= frozen["min_runs"]:
            result["p90_seconds"] = stats["p90_seconds"]
    feedback = {**stats, "group": key, "base_margin": margin, "base_p90_seconds": route["p90_seconds"],
                "ranking_margin": result.get("ranking_margin", margin)}
    if frozen["ml_advice"] and "ml" not in feedback:
        feedback["ml"] = {"status": "insufficient_history", "runs": 0, "version": advisor.VERSION}
    return result, feedback


def compare(frozen, mode, choices, feedback, baseline, decision, solve):
    """Solve twice under identical hard constraints. ML advice is displayed only."""
    info = {k: v for k, v in frozen.items() if k != "groups"}
    info.update(mode=mode, nodes={}, applied=False)

    def identity(route):
        return {key: route[key] for key in ("unit_id", "effort")}

    proposed = baseline
    proposed_decision = decision
    ready = any("ranking_margin" in route for options in choices.values() for route in options)
    if ready:
        try:
            proposed, proposed_decision = solve(choices)
        except BlockedError:
            info["fallback"] = "search_blocked"
        else:
            if proposed_decision["truncated"]:
                info["fallback"] = "search_truncated"
            elif mode == "apply":
                info["applied"] = True
    else:
        info["fallback"] = "insufficient_history"
    for name, options in choices.items():
        candidates = [{**identity(route), **feedback[name, route["unit_id"], route["effort"]]}
                      for route in options]
        node = {"baseline": identity(baseline[name]), "proposed": identity(proposed[name]),
                "candidates": candidates}
        if len(candidates) > 1 and all("predicted_pass" in c.get("ml", {}) for c in candidates):
            ranked = sorted(candidates, key=lambda c: c["ml"]["predicted_pass"], reverse=True)
            if ranked[0]["ml"]["predicted_pass"] > ranked[1]["ml"]["predicted_pass"]:
                node["ml_preference"] = identity(ranked[0])
        info["nodes"][name] = node
    if info["applied"]:
        baseline, decision = proposed, proposed_decision
    return baseline, {**decision, "learning": info}
