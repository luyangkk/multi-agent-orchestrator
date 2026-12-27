"""Small composable workflows; roles are responsibilities, not vendor rankings."""

from __future__ import annotations

from mao.orchestration.schema import require


ROLES = ("worker", "researcher", "proposer", "critic", "adjudicator", "synthesizer", "reviewer")
TEMPLATES = {
    "solo": [
        ("execute", "worker", [], "Complete the bounded task and provide evidence for every acceptance criterion."),
    ],
    "direct": [
        ("execute", "worker", [], "Complete the bounded task and provide evidence for every acceptance criterion."),
        ("review", "reviewer", ["execute"], "Independently inspect the result against the original acceptance criteria."),
    ],
    "parallel": [
        ("slice-a", "worker", [], "Handle the first independent slice; state its boundary and supporting evidence."),
        ("slice-b", "worker", [], "Handle a different independent slice; state its boundary and supporting evidence."),
        ("synthesize", "synthesizer", ["slice-a", "slice-b"],
         "Combine the slices, preserving contradictions and provenance; do not invent missing evidence."),
        ("review", "reviewer", ["synthesize"], "Independently verify coverage, consistency, and the combined result."),
    ],
    "deliberation": [
        ("proposal-a", "proposer", [], "Independently propose a minimal-change solution with risks and falsifiable claims."),
        ("proposal-b", "proposer", [], "Independently propose an alternative solution with tradeoffs and falsifiable claims."),
        ("critique-a", "critic", ["proposal-a", "proposal-b"],
         "Challenge proposal A using specific evidence, counterexamples, and tests that could resolve disagreement."),
        ("critique-b", "critic", ["proposal-a", "proposal-b"],
         "Challenge proposal B using specific evidence, counterexamples, and tests that could resolve disagreement."),
        ("adjudicate", "adjudicator", ["critique-a", "critique-b"],
         "Resolve disagreements using criteria and evidence, not votes. If evidence is insufficient, request an experiment."),
        ("execute", "worker", ["adjudicate"],
         "Implement the adjudicated approach within the original contract. Escalate material direction changes."),
        ("review", "reviewer", ["execute"],
         "Independently verify the actual outcome; neither debate agreement nor a worker claim proves completion."),
    ],
    "investigation": [
        ("observe", "researcher", [], "Collect reproducible observations; separate facts, assumptions, and missing evidence."),
        ("hypotheses", "proposer", ["observe"], "Produce competing falsifiable explanations and discriminating experiments."),
        ("experiment", "researcher", ["hypotheses"], "Run authorized experiments or report missing authorization; reject unsupported hypotheses."),
        ("execute", "worker", ["experiment"], "Apply only a fix justified by the observed experiment results."),
        ("review", "reviewer", ["execute"], "Independently reproduce the result and check for regressions."),
    ],
    "improvement": [
        ("draft", "worker", [], "Produce an initial result against the explicit criteria."),
        ("evaluate", "critic", ["draft"], "Identify specific failed criteria and evidence-backed improvements."),
        ("revise", "worker", ["evaluate"], "Fix the identified shortcomings without changing the acceptance criteria."),
        ("review", "reviewer", ["revise"], "Independently evaluate the revised result and stop rather than iterating without a bound."),
    ],
}


def solo_eligible(contract: dict) -> bool:
    signals = contract["signals"]
    return (
        contract["risk"] == "low"
        and contract["scope"]["sensitivity"] != "restricted"
        and not any(item["blocking"] for item in contract["questions"])
        and signals["task_type"] in ("mechanical", "coding", "research")
        and signals["ambiguity"] == "low"
        and signals["coupling"] == "low"
        and not signals["parallelizable"]
        and signals["verifiability"] == "objective"
    )


def select_template(contract: dict, *, allow_solo: bool = False) -> tuple[str, str]:
    signals = contract["signals"]
    if signals["task_type"] == "diagnosis":
        return "investigation", "Unknown causes need observations and discriminating experiments before a fix."
    if signals["task_type"] == "design" or signals["ambiguity"] == "high" or signals["coupling"] == "high":
        return "deliberation", "Ambiguous or coupled choices benefit from independent proposals and evidence-based adjudication."
    if signals["parallelizable"]:
        return "parallel", "The contract declares separable work; preserve independent slices and verify their synthesis."
    if allow_solo and solo_eligible(contract):
        return "solo", "Low-risk objective task qualifies for single-node execution with independent verification."
    return "direct", "No signal justifies extra collaboration; execute once and verify independently."


def instantiate(template: str, contract: dict) -> list[dict]:
    require(template in TEMPLATES, f"Unknown workflow template: {template}")
    criteria = [item["id"] for item in contract["acceptance"]]
    return [
        {"id": name, "role": role, "instruction": instruction, "depends_on": dependencies,
         "acceptance_ids": criteria.copy(), "evidence_ids": []}
        for name, role, dependencies, instruction in TEMPLATES[template]
    ]
