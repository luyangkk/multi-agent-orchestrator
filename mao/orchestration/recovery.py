"""Bounded runtime recovery; suggestions never waive routing or acceptance gates."""

from __future__ import annotations

from mao.errors import BlockedError
from mao.failures import classify_failure
from mao.orchestration.schema import clone, fields, integer, require, strings


REROUTABLE = ("INFRA", "QUOTA")


def validate_recovery(config: dict, contract: dict) -> None:
    fields(config, ("max_recoveries", "reroute_on"))
    integer(config["max_recoveries"], "max_recoveries", 1, contract["budget"]["max_replans"])
    strings(config["reroute_on"], "reroute_on", minimum=1)
    require(set(config["reroute_on"]) <= set(REROUTABLE),
            "Only confirmed infrastructure or quota failures can request runtime rerouting")


def operational_failure(store, dispatch: dict) -> tuple[str, str] | None:
    worker = dispatch.get("worker")
    if not worker or not worker["exit_confirmed_at"] or worker["termination_pending"]:
        raise BlockedError("Recovery requires confirmed worker exit without pending termination")
    reason = worker["termination_reason"]
    if worker["status"] in ("stopped", "abandoned") or reason in (
        "stopped_by_coordinator", "stopped_by_signal", "abandoned",
    ):
        raise BlockedError("Explicitly stopped or abandoned work is not automatically restarted")
    failures = store.list_failures(dispatch_id=dispatch["dispatch_id"])
    if any(item["failure_class"] == "CONTRACT_VIOLATION" for item in failures):
        return "CONTRACT_VIOLATION", "A contract violation was recorded for this attempt"
    if reason in ("spawn_failed", "supervisor_crashed", "process_lost"):
        return "INFRA", "Confirmed worker runtime failure: " + reason
    if reason in ("timeout", "startup_timeout"):
        return "TRUNCATION", "Confirmed worker timeout: " + reason
    if worker["exit_code"] != 0:
        for failure in failures:
            if failure["source"] == "settlement" and failure["failure_class"] in (*REROUTABLE, "TRUNCATION"):
                return failure["failure_class"], failure["reason"]
        if not store.has_receipt(dispatch["dispatch_id"]):
            signal = classify_failure("", missing_receipt=True, log_file=worker["log_file"])
            if signal is not None and signal[0] in REROUTABLE:
                return signal
        raise BlockedError("Nonzero worker exit without a recognized runtime signal; inspect the attempt")
    if not store.has_receipt(dispatch["dispatch_id"]):
        return "TRUNCATION", "Worker exited normally without a valid protocol receipt"
    return None


def reroute_proposal(plan: dict, snapshot: dict) -> dict:
    require(not any(state["status"] == "running" for state in snapshot["nodes"].values()),
            "Do not reroute while any worker is still running")
    names = {node["id"] for node in plan["nodes"]}
    replacements = {}
    for node in plan["nodes"]:
        name = node["id"]
        if snapshot["nodes"][name]["status"] == "accepted":
            continue
        for suffix in range(128):
            candidate = f"{name[:40]}-runtime-{plan['revision'] + 1}-{suffix}"
            if candidate not in names:
                names.add(candidate)
                replacements[name] = candidate
                break
        require(name in replacements, "No bounded replacement node identity is available")
    nodes = []
    for node in plan["nodes"]:
        revised = clone(node)
        revised["id"] = replacements.get(node["id"], node["id"])
        revised["depends_on"] = [replacements.get(parent, parent) for parent in node["depends_on"]]
        nodes.append(revised)
    return {
        "template": plan["template"],
        "rationale": "Reroute confirmed runtime failures using approved alternatives; keep scope and acceptance unchanged.",
        "nodes": nodes,
    }
