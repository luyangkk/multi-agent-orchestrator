"""Deterministic next-action advice from explicit coordinator observations."""

from __future__ import annotations

from mao.orchestration.planning import ancestors, validate_plan
from mao.orchestration.schema import clone, fields, integer, require, text


STATUSES = ("pending", "running", "accepted", "failed", "blocked")
FAILURES = ("INFRA", "QUOTA", "TRUNCATION", "QUALITY", "CONTRACT_VIOLATION")


def initial_snapshot(plan: dict) -> dict:
    plan = validate_plan(plan)
    require(plan["revision"] == 1 and not any(plan["attempts"].values()),
            "Only an unstarted initial plan can get a blank snapshot")
    return {"plan_digest": plan["plan_digest"], "source": "Unstarted advisory plan",
            "nodes": {node["id"]: {"status": "pending", "attempts": 0} for node in plan["nodes"]}}


def validate_snapshot(plan: dict, snapshot: dict) -> dict:
    fields(snapshot, ("plan_digest", "source", "nodes"))
    require(snapshot["plan_digest"] == plan["plan_digest"], "Snapshot is for a different plan revision")
    text(snapshot["source"], "snapshot source")
    nodes = {node["id"]: node for node in plan["nodes"]}
    fields(snapshot["nodes"], tuple(nodes))
    for name, state in snapshot["nodes"].items():
        fields(state, ("status", "attempts"), ("principal_id", "settlement_ref", "failure_class"))
        require(state["status"] in STATUSES, "Unknown node status")
        integer(state["attempts"], "attempts", plan["attempts"][name],
                plan["contract"]["budget"]["max_agent_calls"])
        if state["status"] == "pending":
            require(state["attempts"] == 0, "An attempted node cannot become pending again")
        else:
            require(state["attempts"] >= 1, "Started nodes must account for their agent calls")
            text(state.get("principal_id"), "started node principal_id", 200)
        if "principal_id" in state:
            text(state["principal_id"], "principal_id", 200)
        if name in plan["bindings"]:
            require(state.get("principal_id") == plan["bindings"][name],
                    "A revision cannot rewrite started-node attribution")
        if state["status"] == "accepted":
            text(state.get("settlement_ref"), "independent settlement reference")
        else:
            require("settlement_ref" not in state, "Only accepted nodes can carry a settlement reference")
        if "failure_class" in state:
            require(state["status"] in ("failed", "blocked") and state["failure_class"] in FAILURES,
                    "Invalid failure classification")
    for name, state in snapshot["nodes"].items():
        if state["status"] in ("running", "accepted"):
            require(all(snapshot["nodes"][parent]["status"] == "accepted" for parent in nodes[name]["depends_on"]),
                    f"Started node {name} has unsettled dependencies")
    validate_principals(plan, {name: state.get("principal_id") for name, state in snapshot["nodes"].items()})
    calls = sum(state["attempts"] for state in snapshot["nodes"].values())
    calls += sum(record["attempts"] for record in plan["retired"])
    require(calls <= plan["contract"]["budget"]["max_agent_calls"], "Observed agent-call budget exhausted")
    return clone(snapshot)


def validate_principals(plan: dict, principals: dict[str, str | None]) -> None:
    nodes = {node["id"]: node for node in plan["nodes"]}
    contributors = {principals[name] for name, node in nodes.items()
                    if node["role"] not in ("reviewer", "adjudicator") and principals[name] is not None}
    adjudicators = {principals[name] for name, node in nodes.items()
                    if node["role"] == "adjudicator" and principals[name] is not None}
    reviewers = {principals[name] for name, node in nodes.items()
                 if node["role"] == "reviewer" and principals[name] is not None}
    for record in plan["retired"]:
        if record["node"]["role"] == "reviewer":
            reviewers.add(record["principal_id"])
        elif record["node"]["role"] == "adjudicator":
            adjudicators.add(record["principal_id"])
        else:
            contributors.add(record["principal_id"])
    require(not (contributors & adjudicators or contributors & reviewers or adjudicators & reviewers),
            "Author, adjudicator, and final reviewer principals must be independent")
    proposal_principals = [principals[name] for name, node in nodes.items()
                          if node["role"] == "proposer" and principals[name] is not None]
    require(len(set(proposal_principals)) == len(proposal_principals), "Independent proposals need distinct principals")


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
