"""Criterion-level feedback is structured evidence for review, never acceptance."""

from __future__ import annotations

from mao.orchestration.planning import validate_plan
from mao.orchestration.schema import clone, digest, fields, identifier, require, strings, text


EVIDENCE_EXAMPLE = '{"source": "...", "observation": "..."}'


def result_example(plan: dict, node: dict) -> dict:
    return {
        "node_id": node["id"], "node_digest": digest(node), "contract_digest": plan["contract_digest"],
        "summary": "Summarize the delivered result and remaining uncertainty.",
        "criteria": [
            {"id": criterion, "verdict": "unverified", "evidence": [],
             "notes": "State the actual check, finding, and any remaining gap."}
            for criterion in node["acceptance_ids"]
        ],
        "blockers": [],
    }


def inspect_feedback(plan: dict, node_id: str, feedback: dict) -> dict:
    plan = validate_plan(plan)
    nodes = {node["id"]: node for node in plan["nodes"]}
    require(isinstance(node_id, str) and node_id in nodes, "Unknown feedback node")
    node = nodes[node_id]
    fields(feedback, ("node_id", "node_digest", "contract_digest", "summary", "criteria", "blockers"))
    require(feedback["node_id"] == node_id and feedback["node_digest"] == digest(node)
            and feedback["contract_digest"] == plan["contract_digest"], "Feedback is for a stale node or contract")
    text(feedback["summary"], "feedback summary")
    strings(feedback["blockers"], "blockers")
    criteria = feedback["criteria"]
    require(isinstance(criteria, list) and len(criteria) == len(node["acceptance_ids"]),
            "Feedback must cover every assigned criterion exactly once")
    seen, unresolved = set(), []
    for criterion in criteria:
        fields(criterion, ("id", "verdict", "evidence", "notes"))
        identifier(criterion["id"], "feedback criterion")
        require(criterion["id"] in node["acceptance_ids"] and criterion["id"] not in seen,
                "Unknown or repeated feedback criterion")
        seen.add(criterion["id"])
        require(criterion["verdict"] in ("pass", "fail", "unverified"), "Unknown criterion verdict")
        text(criterion["notes"], "criterion notes", 4000)
        require(isinstance(criterion["evidence"], list) and len(criterion["evidence"]) <= 16,
                "Criterion evidence must be a bounded list")
        require(criterion["verdict"] != "pass" or bool(criterion["evidence"]),
                "A claimed pass requires cited evidence")
        for evidence in criterion["evidence"]:
            require(isinstance(evidence, dict), f"Criterion evidence entries must be objects like {EVIDENCE_EXAMPLE}, not strings")
            fields(evidence, ("source", "observation"))
            text(evidence["source"], "evidence source", 2000)
            text(evidence["observation"], "evidence observation", 4000)
        if criterion["verdict"] != "pass":
            unresolved.append({"id": criterion["id"], "verdict": criterion["verdict"], "notes": criterion["notes"]})
    needs_revision = bool(unresolved or feedback["blockers"])
    return {
        "advisory_only": True, "node_id": node_id, "feedback_digest": digest(feedback),
        "structurally_valid": True, "semantically_verified": False, "needs_revision": needs_revision,
        "unresolved_criteria": unresolved, "blockers": clone(feedback["blockers"]),
        "next_action": "clarify_or_revise" if needs_revision else "independently_verify",
        "warning": "Source references and model verdicts are claims. Reproduce checks and use normal sealed acceptance.",
    }
