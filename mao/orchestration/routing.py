"""Map approved workflow roles and criteria to verified execution units."""

from __future__ import annotations

from mao.adapters import ADAPTERS, MANAGED_ADAPTERS
from mao.errors import BlockedError, ValidationError
from mao.orchestration import learning
from mao.orchestration.context import build_context
from mao.orchestration.live import validate_assignments
from mao.orchestration.optimizer import optimize
from mao.orchestration.planning import create_plan, validate_node
from mao.orchestration.schema import clone, digest, fields, require
from mao.orchestration.templates import instantiate, select_template
from mao.routing_data import DIRECT, validate_site
from mao.selector import workflow_candidates


EFFORTS = {name: ADAPTERS[name].efforts for name in MANAGED_ADAPTERS}


def routing_role(node):
    return {"reviewer": "lead_reviewer", "adjudicator": "adjudicator"}.get(node["role"], "author")


class WorkflowRouter:
    def __init__(self, contract, policy, history):
        self.contract = contract
        self.policy = policy
        self.history = history
        self.learning = None
        self.source_roles = policy.get("source_evidence", {}).get("by_role")

    def role_spec(self, node):
        routing = self.policy["routing"]
        spec = clone(routing["roles"][node["role"]])
        for criterion in node["acceptance_ids"]:
            overrides = routing.get("criterion_dims", {}).get(criterion, {})
            for dimension, threshold in overrides.get(node["role"], {}).items():
                spec["dims"][dimension] = max(threshold, spec["dims"].get(dimension, 0))
        return spec

    def candidates(self, node: dict, snapshot: dict, index: dict) -> list[dict]:
        specs = self.policy["routing"]["roles"]
        role = routing_role(node)
        spec = self.role_spec(node)
        requirement = {
            "task_family": "coding" if "workspace" in self.policy else "report", "risk": self.contract["risk"],
            "sensitivity": self.contract["scope"]["sensitivity"], "paths": [DIRECT],
            "roles": {"author": spec, "lead_reviewer": spec if role == "lead_reviewer" else specs["reviewer"]},
        }
        if role == "adjudicator":
            requirement["roles"]["adjudicator"] = spec
        result = workflow_candidates(requirement, snapshot, role)
        allowed = set(self.policy["routing"]["units"])
        blocked_units = {unit for attempt in self.history.get("runtime_recoveries", {}).values()
                         for unit in attempt["units"]}
        blocked_pools = {pool for attempt in self.history.get("runtime_recoveries", {}).values()
                         for pool in attempt["pools"]}
        candidates = []
        for item in result["candidates"]:
            adapter = index["profile"][item["profile_id"]]["harness"]
            if item["unit_id"] not in allowed or item["principal_id"] == self.policy["verifier"]["principal_id"]:
                continue
            if adapter not in EFFORTS or index["node"][item["node_id"]]["host"] != "local":
                continue
            if item["effort"] != "default" and item["effort"] not in EFFORTS[adapter]:
                continue
            if item["unit_id"] not in blocked_units and item["pool_id"] not in blocked_pools:
                candidates.append(item)
        if not candidates:
            raise BlockedError("No independently eligible approved routing unit",
                               details={"node": node["id"], "skipped": result["skipped"]})
        return candidates

    def assign(self, plan, snapshot, *, conservative=False):
        require(isinstance(snapshot, dict) and "site" in snapshot, "Expected a registry snapshot")
        index = validate_site(snapshot["site"])
        frozen = {name: self.history["routes"][name] for name in plan["bindings"]}
        candidates = {}
        contexts = {}
        cache = {}
        for node in plan["nodes"]:
            if node["id"] in frozen:
                continue
            if (plan["revision"] == 1 and self.learning is not None
                    and "analysis_project" in self.policy["routing"]["learning"]):
                contexts[node["id"]] = learning.analysis_context(
                    plan, self.policy, node, self.role_spec(node), self.learning["as_of"])
            key = (node["role"], digest(self.role_spec(node)))
            if key not in cache:
                cache[key] = self.candidates(node, snapshot, index)
            candidates[node["id"]] = cache[key].copy()
        spent = sum(item["purpose"] == "verifier" for item in self.history["commands"].values())
        failed_routes = {tuple(item) for item in self.history.get("failed_routes", [])}
        retired_families = {}
        if self.policy["routing"].get("different_family"):
            for prior in self.history.get("decisions", []):
                for name, item in prior["nodes"].items():
                    retired_families[prior["revision"], name] = item.get("family")
            for route in frozen.values():
                require(index["profile"].get(route["profile_id"], {}).get("family") == route["family"],
                        "Frozen assignment family changed")

        def solve(choices):
            return optimize(plan, choices, frozen, snapshot, index["pool"], self.policy, spent, failed_routes,
                            retired_families=retired_families)

        selected, decision = solve(candidates)
        if self.learning is not None:
            adjusted, feedback = {}, {}
            for node in plan["nodes"]:
                name = node["id"]
                if name in frozen:
                    continue
                adjusted[name] = []
                dimensions = self.role_spec(node)["dims"]
                for route in candidates[name]:
                    version = snapshot["reports"][route["node_id"]].get("version")
                    key = learning.group_id(route, index["profile"][route["profile_id"]], version,
                                            node, dimensions)
                    option, stats = learning.adjusted(route, key, self.learning, conservative=conservative)
                    adjusted[name].append(option)
                    feedback[name, route["unit_id"], route["effort"]] = stats
            mode = self.policy["routing"]["learning"]["mode"]
            selected, decision = learning.compare(self.learning, mode, adjusted, feedback, selected, decision, solve)
        decision.update(template=plan["template"], revision=plan["revision"], plan_digest=plan["plan_digest"])
        for name, context in contexts.items():
            decision["nodes"][name]["analysis"] = context
        if plan["revision"] == 1:
            catalog = {"items": self.policy.get("source_evidence", {}).get("items", [])}
            for name in candidates:
                context = build_context(plan, name, catalog, explicit_sources=self.source_roles is not None)
                decision["nodes"][name]["initial_context_chars"] = context["context_chars"]
        assignments = {}
        for name, candidate in selected.items():
            require(candidate["profile_id"] in index["profile"] and candidate["node_id"] in index["node"],
                    "A frozen assignment disappeared from the registry")
            profile = index["profile"][candidate["profile_id"]]
            runtime = index["node"][candidate["node_id"]]
            require(runtime["host"] == "local" and profile["harness"] in EFFORTS,
                    "Automatic workers require a supported local adapter")
            decision["nodes"][name].update(model=profile["model"], adapter=profile["harness"])
            if self.policy["routing"].get("different_family"):
                decision["nodes"][name]["family"] = candidate["family"]
            assignments[name] = {"principal_id": candidate["principal_id"], "adapter": profile["harness"],
                                 "model": profile["model"],
                                 "effort": None if candidate["effort"] == "default" else candidate["effort"]}
        return {"assignments": {"nodes": validate_assignments(plan, {"nodes": assignments})},
                "routes": selected, "decision": decision}

    def pin_sources(self, proposal: dict) -> dict:
        if self.source_roles is None:
            return proposal
        fields(proposal, ("template", "rationale", "nodes"))
        nodes = proposal["nodes"]
        require(isinstance(nodes, list) and len(nodes) <= self.contract["budget"]["max_nodes"],
                "Workflow exceeds its node budget")
        criteria = {item["id"] for item in self.contract["acceptance"]}
        pinned = []
        for node in nodes:
            validate_node(node, criteria)
            required = self.source_roles.get(node["role"], [])
            require(set(node["evidence_ids"]) <= set(required),
                    f"Node {node['id']} requests evidence not approved for its role")
            pinned.append({**node, "evidence_ids": required})
        return {**proposal, "nodes": pinned}

    def initial_plan(self, propose, proposal=None):
        planning = self.policy.get("planning", {"mode": "adaptive"})
        template, reason = select_template(self.contract, allow_solo=planning.get("allow_solo", False))
        if planning["mode"] == "fixed":
            template = planning["template"]
            reason = "Explicit fixed workflow; independent acceptance remains mandatory."
        elif template not in ("solo", "direct") or self.contract["signals"]["verifiability"] == "review":
            if propose is not None:
                proposal = propose()
            require(proposal is not None, "Supply --proposal for this adaptive workflow")
            plan = create_plan(self.contract, self.pin_sources(proposal))
            require(plan["template"] != "solo" or planning.get("allow_solo", False),
                    "Adaptive solo requires explicit opt-in")
            return plan
        require(proposal is None, "This workflow selects its template without a proposal")
        proposal = {"template": template, "rationale": reason, "nodes": instantiate(template, self.contract)}
        return create_plan(self.contract, self.pin_sources(proposal))

    def compare(self, snapshot, *, conservative=False):
        templates = self.policy["planning"]["templates"]
        preferred, reason = select_template(self.contract, allow_solo="solo" in templates)
        comparisons = []
        feasible = []
        for template in templates:
            proposal = {"template": template, "nodes": instantiate(template, self.contract),
                        "rationale": reason if template == preferred else "Policy-approved alternative plan."}
            try:
                plan = create_plan(self.contract, self.pin_sources(proposal))
                selection = self.assign(plan, snapshot, conservative=conservative)
            except (BlockedError, ValidationError) as error:
                comparisons.append({"template": template, "blocked": error.message})
                continue
            metrics = selection["decision"]
            comparisons.append({"template": template, **{key: metrics[key] for key in (
                "margin", "estimated_worker_seconds", "scarce_calls", "verifier_calls", "truncated")}})
            cost = metrics["scarce_calls"], len(plan["nodes"])
            fit = template != preferred
            quality = -metrics["margin"]
            if metrics["strategy"] == "economy":
                rank = (*cost, quality, fit)
            elif metrics["strategy"] == "balanced":
                rank = (cost[0], fit, quality, cost[1])
            else:
                rank = (quality, fit, *cost)
            seconds = metrics["estimated_worker_seconds"]
            feasible.append(((*rank, seconds if seconds is not None else float("inf"), template), plan, selection))
        if not feasible:
            raise BlockedError("No approved workflow fits the available resources", details={"plans": comparisons})
        _, plan, selection = min(feasible, key=lambda entry: entry[0])
        selection["decision"].update(preferred=preferred, alternatives=comparisons)
        return plan, selection
