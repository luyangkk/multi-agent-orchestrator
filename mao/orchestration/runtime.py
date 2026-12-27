"""Deterministic next-action advice from explicit coordinator observations."""

from __future__ import annotations

from mao.orchestration.planning import ancestors, validate_plan
from mao.orchestration.schema import (
    FAILURES, STATUSES, clone, fields, integer, require, text,
    validate_principals, validate_snapshot,
)


def initial_snapshot(plan: dict) -> dict:
    plan = validate_plan(plan)
    require(plan["revision"] == 1 and not any(plan["attempts"].values()),
            "Only an unstarted initial plan can get a blank snapshot")
    return {"plan_digest": plan["plan_digest"], "source": "Unstarted advisory plan",
            "nodes": {node["id"]: {"status": "pending", "attempts": 0} for node in plan["nodes"]}}


def next_actions(plan: dict, snapshot: dict) -> dict:
    plan = validate_plan(plan)
    snapshot = validate_snapshot(plan, snapshot)
    states = snapshot["nodes"]
    calls = sum(state["attempts"] for state in states.values()) + sum(item["attempts"] for item in plan["retired"])
    remaining = plan["contract"]["budget"]["max_agent_calls"] - calls
    result = {"advisory_only": True, "plan_digest": plan["plan_digest"], "calls_used": calls,
              "calls_remaining": remaining, "actions": [], "status": "waiting"}
    questions = [item for item in plan["contract"]["questions"] if item["blocking"]]
    if questions:
        result.update(status="needs_clarification", actions=[{"action": "ask_user", "questions": questions}])
        return result
    if all(state["status"] == "accepted" for state in states.values()):
        result.update(status="ready_for_run_verification", actions=[{"action": "verify_run",
                      "reason": "Snapshot acceptance is advisory; inspect actual sealed settlements before completing the run."}])
        return result
    required = sum(state["status"] == "pending" for state in states.values())
    if remaining < required or (remaining == 0 and any(state["status"] in ("failed", "blocked") for state in states.values())):
        result.update(status="budget_exhausted", actions=[{"action": "pause", "reason": "Insufficient budget; do not waive checks."}])
        return result
    parents = ancestors(plan["nodes"])
    failed = {name for name, state in states.items() if state["status"] in ("failed", "blocked")}
    for node in plan["nodes"]:
        name = node["id"]
        state = states[name]
        if name in failed:
            failure = state.get("failure_class")
            if failure in ("INFRA", "QUOTA"):
                action = "recover_runtime"
            elif failure == "TRUNCATION":
                action = "rebuild_context"
            elif failure == "CONTRACT_VIOLATION":
                action = "pause"
            else:
                action = "request_replan" if plan["revision"] <= plan["contract"]["budget"]["max_replans"] else "pause"
            result["actions"].append({"node": name, "action": action, "failure_class": failure,
                                      "reason": "Confirm physical exit and prior effects before any retry."})
        elif state["status"] == "pending" and not parents[name] & failed:
            if all(states[parent]["status"] == "accepted" for parent in node["depends_on"]):
                result["actions"].append({
                    "node": name, "action": "prepare_dispatch" if state.get("principal_id") else "assign_role",
                    "role": node["role"], "requires_context_refresh": True,
                    "requires_routing_and_approval": True,
                })
    if result["actions"]:
        result["status"] = "attention_required" if failed else "ready"
    return result
