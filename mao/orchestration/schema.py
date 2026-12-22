"""Strict, bounded JSON contracts shared by the advisory workflow tools."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from mao.errors import ValidationError
from mao.models import validate_safe_id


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
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        raw.encode("utf-8")
        return raw
    except (ValueError, TypeError, RecursionError) as exc:
        raise ValidationError("Expected finite, JSON-serializable workflow data") from exc


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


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
