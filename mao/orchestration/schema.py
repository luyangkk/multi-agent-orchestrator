"""Strict, bounded JSON contracts shared by the advisory workflow tools."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from mao.canonical import canonical_json as _canonical_json, sha256_digest as _sha256_digest
from mao.errors import ConflictError, ValidationError
from mao.models import validate_safe_id

STATUSES = ("pending", "running", "accepted", "failed", "blocked")
FAILURES = ("INFRA", "QUOTA", "TRUNCATION", "QUALITY", "CONTRACT_VIOLATION")


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValidationError(message)


def fields(value: Any, required: tuple[str, ...], optional: tuple[str, ...] = ()) -> None:
    require(isinstance(value, dict), "Expected a JSON object")
    require(all(isinstance(key, str) for key in value), "JSON object keys must be strings")
    require(set(required) <= value.keys(), f"Missing fields: {sorted(set(required) - value.keys())}")
    require(value.keys() <= set(required + optional),
            f"Unknown fields: {sorted(value.keys() - set(required + optional))}")


def text(value: Any, label: str, limit: int = 32000) -> str:
    require(isinstance(value, str) and bool(value.strip()) and "\x00" not in value,
            f"{label} must be a nonempty string without NUL")
    require(len(value) <= limit, f"{label} exceeds {limit} characters")
    return value


def integer(value: Any, label: str, minimum: int, maximum: int) -> int:
    require(type(value) is int and minimum <= value <= maximum,
            f"{label} must be an integer between {minimum} and {maximum}")
    return value


def identifier(value: Any, label: str) -> str:
    text(value, label, 128)
    require(validate_safe_id(value, label) == value, f"{label} must not contain surrounding whitespace")
    return value


def strings(value: Any, label: str, *, ids: bool = False, minimum: int = 0) -> list[str]:
    require(isinstance(value, list) and minimum <= len(value) <= 128,
            f"{label} must be a bounded list")
    for item in value:
        text(item, label)
        if ids:
            identifier(item, label)
    require(len(set(value)) == len(value), f"{label} contains duplicates")
    return value


def canonical(value: Any) -> str:
    try:
        return _canonical_json(value)
    except ValidationError as exc:
        raise ValidationError("Expected finite, JSON-serializable workflow data") from exc


def digest(value: Any) -> str:
    return _sha256_digest(value)


def clone(value: Any) -> Any:
    return json.loads(canonical(value))


def requirement_ids(requirements: Any) -> list[str]:
    require(isinstance(requirements, list) and 1 <= len(requirements) <= 32, "Require 1..32 approved requirements")
    for item in requirements:
        fields(item, ("id", "description"))
        identifier(item["id"], "requirement id")
        text(item["description"], "requirement description")
    return strings([item["id"] for item in requirements], "requirement ids", ids=True)


def validate_contract(contract: Any) -> dict:
    fields(contract, ("schema_version", "request", "goal", "non_goals", "acceptance",
                      "scope", "risk", "signals", "budget", "questions"), ("requirements",))
    require(type(contract["schema_version"]) is int and contract["schema_version"] == 1,
            "Unsupported workflow contract version")
    text(contract["request"], "request")
    text(contract["goal"], "goal")
    strings(contract["non_goals"], "non_goals")
    require(contract["risk"] in ("low", "normal", "high"), "Invalid contract risk")
    scope = contract["scope"]
    fields(scope, ("read_paths", "write_paths", "tools", "sensitivity"))
    strings(scope["read_paths"], "read_paths")
    strings(scope["write_paths"], "write_paths")
    strings(scope["tools"], "tools")
    require(set(scope["tools"]) <= {"files", "shell", "network"}, "Unknown scope tool")
    require(scope["sensitivity"] in ("public", "internal", "restricted"), "Invalid sensitivity")
    acceptance = contract["acceptance"]
    require(isinstance(acceptance, list) and 1 <= len(acceptance) <= 32, "Require 1..32 acceptance criteria")
    linked = "requirements" in contract
    approved = set(requirement_ids(contract["requirements"])) if linked else set()
    covered = set()
    for criterion in acceptance:
        fields(criterion, ("id", "description", "requirement_ids") if linked else ("id", "description"))
        identifier(criterion["id"], "acceptance id")
        text(criterion["description"], "acceptance description")
        if linked:
            covered.update(strings(criterion["requirement_ids"], "requirement links", ids=True, minimum=1))
    require(len({item["id"] for item in acceptance}) == len(acceptance), "Duplicate acceptance id")
    require(covered <= approved, f"Unknown requirement IDs: {sorted(covered - approved)}")
    require(approved <= covered, f"Approved requirements without acceptance criteria: {sorted(approved - covered)}")
    signals = contract["signals"]
    fields(signals, ("task_type", "ambiguity", "coupling", "verifiability", "parallelizable"))
    require(signals["task_type"] in ("mechanical", "coding", "research", "design", "diagnosis"),
            "Invalid task_type")
    for key in ("ambiguity", "coupling"):
        require(signals[key] in ("low", "high"), f"Invalid {key}")
    require(signals["verifiability"] in ("objective", "review"), "Invalid verifiability")
    require(type(signals["parallelizable"]) is bool, "parallelizable must be boolean")
    budget = contract["budget"]
    fields(budget, ("max_nodes", "max_agent_calls", "max_replans", "context_chars", "reserved_output_chars"))
    integer(budget["max_nodes"], "max_nodes", 2, 32)
    integer(budget["max_agent_calls"], "max_agent_calls", 2, 128)
    integer(budget["max_replans"], "max_replans", 0, 5)
    integer(budget["context_chars"], "context_chars", 2000, 200000)
    integer(budget["reserved_output_chars"], "reserved_output_chars", 256, budget["context_chars"] - 1000)
    questions = contract["questions"]
    require(isinstance(questions, list) and len(questions) <= 32, "questions must be a bounded list")
    for question in questions:
        fields(question, ("id", "question", "blocking"))
        identifier(question["id"], "question id")
        text(question["question"], "question")
        require(type(question["blocking"]) is bool, "blocking must be boolean")
    require(len({item["id"] for item in questions}) == len(questions), "Duplicate question id")
    return clone(contract)


def acceptance_check_id(criterion_id: str) -> str:
    return "criterion-" + criterion_id


def acceptance_checks(contract: dict, acceptance_ids: list[str]) -> list[dict]:
    if "requirements" not in contract:
        return []
    contract_digest = digest(contract)
    return [
        {"id": acceptance_check_id(item["id"]), "kind": "reviewer", "required": True,
         "params": {"contract_digest": contract_digest, "requirement_ids": item["requirement_ids"]}}
        for item in contract["acceptance"] if item["id"] in acceptance_ids
    ]


def managed_task_checks(managed: object, task_id: str) -> list[dict]:
    plan = managed.get("plan") if isinstance(managed, dict) else None
    contract = plan.get("contract") if isinstance(plan, dict) else None
    if not isinstance(contract, dict) or "requirements" not in contract:
        return []
    for node in plan["nodes"]:
        if managed["tasks"][node["id"]]["task_id"] == task_id:
            return acceptance_checks(contract, node["acceptance_ids"])
    raise ConflictError("Task is not an active node of the requirement-linked workflow")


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


def example_contract() -> dict:
    return {
        "schema_version": 1,
        "request": "Inspect a small Python change and report whether its tests cover the requested behavior.",
        "goal": "Produce an evidence-backed assessment without modifying source files.",
        "non_goals": ["Do not fix unrelated code or publish anything."],
        "acceptance": [
            {"id": "coverage", "description": "Map each requested behavior to a test or an explicit coverage gap."},
            {"id": "evidence", "description": "Cite file locations and distinguish observations from assumptions."},
        ],
        "scope": {"read_paths": ["."], "write_paths": [], "tools": ["files"],
                  "sensitivity": "internal"},
        "risk": "low",
        "signals": {"task_type": "coding", "ambiguity": "low", "coupling": "low",
                    "verifiability": "objective", "parallelizable": False},
        "budget": {"max_nodes": 12, "max_agent_calls": 16, "max_replans": 2,
                   "context_chars": 24000, "reserved_output_chars": 4000},
        "questions": [],
    }
