"""Explicitly authorized, bounded foreground coordination using existing mao controls."""

from __future__ import annotations

import json
from pathlib import Path
import time

from mao import registry
from mao.adapters import ADAPTERS
from mao.contracts import _coordinator_only
from mao.db import MaoStore
from mao.evidence import record_evidence
from mao.errors import BlockedError, MaoError, NotFoundError, SafetyError, ValidationError
from mao.orchestration.automation_io import Journal, atomic_json, atomic_text, read_json, read_text, session_lock, worker_usage
from mao.orchestration.context import MAX_CATALOG_ITEMS, SENSITIVITY, build_context, validate_catalog, write_bundle
from mao.orchestration.feedback import EVIDENCE_EXAMPLE, inspect_feedback
from mao.orchestration import learning, metering, shadow
from mao.orchestration.live import (
    advance_workflow, final_failure_id, load_bundle, observe_workflow, reconcile_workflow,
    register_workflow, stage_revision_approval,
)
from mao.orchestration.planning import planner_request, revise_plan
from mao.orchestration.optimizer import STRATEGIES
from mao.orchestration.routing import WorkflowRouter, routing_role
from mao.orchestration.recovery import operational_failure, reroute_proposal, validate_recovery
from mao.orchestration.schema import (
    acceptance_check_id, acceptance_checks, clone, digest, fields, identifier, integer, require, strings,
    text, validate_contract,
)
from mao.orchestration.templates import ROLES, TEMPLATES, solo_eligible
from mao.preflight import preflight
from mao.routing_data import DIMS, number, validate_site
from mao.task_profiles import render_profile
from mao.worker import WorkerManager


def validate_policy(policy: dict, contract: dict) -> dict:
    fields(policy, ("schema_version", "contract_digest", "planner", "verifier", "routing", "launch"),
           ("workspace", "recovery", "planning", "source_evidence", "pricing"))
    if "pricing" in policy:
        metering.validate_prices(policy["pricing"])
    require(policy["schema_version"] == 1 and type(policy["schema_version"]) is int,
            "Unsupported automation policy version")
    # The grant covers the entire compiled contract, including any requirement links.
    require(policy["contract_digest"] == digest(contract), "Execution grant is for a different contract")
    if "source_evidence" in policy:
        sources = policy["source_evidence"]
        fields(sources, ("items", "by_role"))
        items = validate_catalog({"items": sources["items"]})
        require(len(items) + contract["budget"]["max_nodes"] <= MAX_CATALOG_ITEMS,
                "Source evidence leaves no room for accepted workflow artifacts")
        sensitivity = SENSITIVITY.index(contract["scope"]["sensitivity"])
        for item in items:
            require(item["kind"] != "artifact" and not item["id"].startswith("artifact-"),
                    "Policy source evidence cannot impersonate a settled artifact")
            require(SENSITIVITY.index(item["sensitivity"]) <= sensitivity,
                    f"Source evidence {item['id']} exceeds the contract sensitivity")
        by_role = sources["by_role"]
        fields(by_role, (), ROLES)
        known_ids = {item["id"] for item in items}
        for role, values in by_role.items():
            ids = strings(values, f"Source evidence for {role}", ids=True)
            require(set(ids) <= known_ids, f"Unknown source evidence IDs for {role}: {sorted(set(ids) - known_ids)}")
    for purpose in ("planner", "verifier"):
        config = policy[purpose]
        fields(config, ("pool_id", "max_calls", "timeout_sec"),
               ("command", "principal_id") if purpose == "verifier" else ("command", "gateway"))
        if "gateway" in config:
            from mao.orchestration.model_gateway import validate_gateway

            require("command" not in config, "Select either a native planner gateway or a command")
            validate_gateway(config["gateway"])
        else:
            strings(config.get("command"), purpose + " command")
            require(bool(config["command"]) and Path(config["command"][0]).is_absolute(),
                    "Approved commands require an absolute executable and literal argv")
        identifier(config["pool_id"], "pool_id")
        integer(config["max_calls"], "max_calls", 1, 256)
        integer(config["timeout_sec"], "timeout_sec", 1, 3600)
    identifier(policy["verifier"].get("principal_id"), "verifier principal_id")
    routing = policy["routing"]
    fields(routing, ("units", "roles", "inputs"),
           ("strategy", "criterion_dims", "record_evidence", "learning", "different_family"))
    require(type(routing.get("different_family", False)) is bool, "different_family must be boolean")
    require(routing.get("strategy", "quality") in STRATEGIES, "Unknown routing strategy")
    require(type(routing.get("record_evidence", False)) is bool, "record_evidence must be boolean")
    if "learning" in routing:
        learning.validate_learning(routing)
    overrides = routing.get("criterion_dims", {})
    fields(overrides, (), tuple(item["id"] for item in contract["acceptance"]))
    for roles in overrides.values():
        fields(roles, (), ROLES)
        for dimensions in roles.values():
            fields(dimensions, (), DIMS)
            for cutoff in dimensions.values():
                number(cutoff, "criterion threshold")
    strings(routing["units"], "routing units")
    require(bool(routing["units"]), "Approve at least one routing unit")
    for unit in routing["units"]:
        identifier(unit, "routing unit")
    fields(routing["roles"], tuple(ROLES))
    for spec in routing["roles"].values():
        fields(spec, ("dims",), ("permission", "tools"))
        fields(spec["dims"], (), DIMS)
        require(bool(spec["dims"]), "Each role requires capability dimensions")
        for cutoff in spec["dims"].values():
            number(cutoff, "role threshold")
    fields(routing["inputs"], (), ("evidence", "measurements"))
    fields(policy["launch"], ("timeout_sec", "stall_timeout_sec", "max_parallel", "max_steps", "poll_interval"))
    for key in ("timeout_sec", "stall_timeout_sec", "max_parallel", "max_steps"):
        integer(policy["launch"][key], key, 1, 3600 if key.endswith("sec") else 128)
    integer(policy["launch"]["poll_interval"], "poll_interval", 0, 60)
    require(all(Path(path).is_absolute() for path in contract["scope"]["read_paths"]),
            "Automation read paths must be absolute")
    if "workspace" in policy:
        from mao.orchestration.source_workspaces import validate_source

        validate_source(policy["workspace"], contract)
    else:
        require(not contract["scope"]["write_paths"],
                "Source-write contracts require an explicit workspace policy")
    if "recovery" in policy:
        validate_recovery(policy["recovery"], contract)
    if "planning" in policy:
        if isinstance(policy["planning"], dict) and policy["planning"].get("mode") == "compare":
            fields(policy["planning"], ("mode", "templates"))
            templates = strings(policy["planning"]["templates"], "templates", minimum=2)
            require(set(templates) <= TEMPLATES.keys(), "Unknown comparison template")
            return clone(policy)
        fields(policy["planning"], ("mode",), ("template", "allow_solo"))
        require(policy["planning"]["mode"] in ("adaptive", "fixed"), "Unknown planning mode")
        if policy["planning"]["mode"] == "fixed":
            require("allow_solo" not in policy["planning"], "allow_solo applies only to adaptive planning")
            require(isinstance(policy["planning"].get("template"), str)
                    and policy["planning"]["template"] in TEMPLATES, "Fixed planning needs an explicit template")
            if policy["planning"]["template"] == "solo":
                require(
                    solo_eligible(contract),
                    "Solo workflow requires a low-risk, objective, unambiguous, non-restricted contract",
                )
        else:
            require("template" not in policy["planning"], "Adaptive planning does not freeze a template")
            if "allow_solo" in policy["planning"]:
                require(type(policy["planning"]["allow_solo"]) is bool, "allow_solo must be a boolean")
    return clone(policy)


def preview_workflow(contract, policy, snapshot, proposal=None, *, store=None, compare_ranking=False):
    contract = validate_contract(contract)
    policy = validate_policy(policy, contract)
    require(not any(question["blocking"] for question in contract["questions"]), "Resolve blocking questions first")
    require(isinstance(snapshot, dict), "Expected a registry snapshot")
    for key in ("measurements", "evidence"):
        require(snapshot.get(key) == policy["routing"]["inputs"].get(key, {}),
                f"Snapshot {key} differs from the approved policy")
    router = WorkflowRouter(contract, policy, {"commands": {}})
    if "learning" in policy["routing"]:
        _coordinator_only("Workflow learning requires the coordinator")
        require(store is not None, "Learning preview requires a state database")
        router.learning = learning.history(store, contract, policy)
    compare = policy.get("planning", {}).get("mode") == "compare"
    if compare:
        require(proposal is None, "Template comparison does not take a proposal")
    initial = None if compare else router.initial_plan(None, proposal)

    def solve(conservative):
        if compare:
            return router.compare(snapshot, conservative=conservative)
        return initial, router.assign(initial, snapshot, conservative=conservative)

    plan, registration = solve(False)
    if compare_ranking and router.learning is not None:
        _, selection = solve(True)

        def summarize(selected):
            info = selected["decision"]["learning"]
            return {"template": selected["decision"]["template"], "fallback": info.get("fallback"),
                    "proposed": {k: v["proposed"] for k, v in info["nodes"].items()}}

        before, after = summarize(registration), summarize(selection)
        registration["ranking_comparison"] = {
            "current": before, "beta_lower": after,
            "changed": None if before["fallback"] or after["fallback"] else before != after,
        }
    return {"advisory_only": True, "plan": plan, **registration}


class Coordinator:
    def __init__(self, store: MaoStore, contract: dict, policy: dict, directory: Path):
        self.store = store
        self.contract = validate_contract(contract)
        self.policy = validate_policy(policy, self.contract)
        self.directory = directory.absolute()
        self.manager = WorkerManager(store)
        self.journal = Journal(directory, {
            "contract_digest": digest(contract), "policy_digest": digest(policy),
            "state_dir": str(store.state_dir.resolve()), "output_dir": str(self.directory),
            "wave_id": "auto-" + digest(str(self.directory))[:24],
        })
        source_evidence = self.policy.get("source_evidence")
        self.router = WorkflowRouter(self.contract, self.policy, self.journal.data)
        self.source_roles = self.router.source_roles
        self.source_catalog = {"items": source_evidence["items"] if source_evidence is not None else []}
        self.source = None
        if "workspace" in policy:
            from mao.orchestration.source_workspaces import SourceWorkspaces

            self.source = SourceWorkspaces(store, self.contract, self.policy["workspace"], self.journal)

    def _routing(self) -> tuple[dict, dict]:
        report = preflight(self.store.state_dir, ttl=30)
        snapshot = registry.snapshot(self.store, self.journal.data["identity"]["wave_id"],
                                     {"local": report}, self.policy["routing"]["inputs"])
        return snapshot, report

    def _planner(self, plan=None, snapshot=None, failures=None):
        request = planner_request(self.contract, plan, snapshot)
        request["failure_evidence"] = failures or []
        if self.source_roles is not None:
            request["required_source_ids_by_role"] = self.source_roles
            request["system"] += " The coordinator pins source IDs by role; do not request other evidence IDs."
            request["failure_evidence"] = [
                {key: event[key] for key in ("node", "dispatch_id", "failure_class")} for event in failures or []
            ]
        return self.journal.command(self.store, "planner", self.policy["planner"], request)

    def _check_source_ids(self, node: dict) -> None:
        if self.source_roles is not None:
            require(node["evidence_ids"] == self.source_roles.get(node["role"], []),
                    "Node evidence differs from the approved role mapping")

    def _load_bundle(self, directory: Path) -> dict:
        bundle = load_bundle(str(directory), lambda path: read_json(Path(path)))
        if self.source_roles is not None:
            plan = bundle["plan"]
            for node in plan["nodes"]:
                self._check_source_ids(node)
                # Draft bundles never contain settled artifacts; dispatch rebuilds against live state.
                name = node["id"]
                expected = build_context(plan, name, self.source_catalog, explicit_sources=True)
                require(bundle["tasks"][name]["brief_digest"] == digest(expected["brief"]),
                        "Bundle brief differs from the approved source evidence")
        return bundle

    def _initialize(self):
        if "learning" in self.policy["routing"]:
            self.router.learning = learning.freeze(self.store, self.journal.data["identity"],
                                                   self.contract, self.policy)
        if self.journal.data["run_id"]:
            return
        plan = self.journal.data.get("initial_plan")
        if plan is None and self.policy.get("planning", {}).get("mode") == "compare":
            snapshot, _ = self._routing()
            plan, registration = self.router.compare(snapshot)
            self.journal.data.update(initial_plan=plan, registration=registration)
            self.journal.save()
        if plan is None:
            plan = self.router.initial_plan(self._planner)
            self.journal.data["initial_plan"] = plan
            self.journal.save()
        registration = self.journal.data.get("registration")
        if registration is None:
            snapshot, _ = self._routing()
            registration = self.router.assign(plan, snapshot)
            self.journal.data["registration"] = registration
            self.journal.save()
        assignments, routes = registration["assignments"], registration["routes"]
        directory = self.directory / "initial"
        if not directory.exists():
            write_bundle(plan, self.source_catalog, str(directory), explicit_sources=self.source_roles is not None)
        bundle = self._load_bundle(directory)
        require(bundle["plan"] == plan, "Initial bundle changed")
        receipt = register_workflow(
            self.store, bundle, assignments, "auto-register-" + digest(str(self.directory)),
            run_id="auto-" + digest(self.journal.data["identity"])[:24],
        )
        self.journal.data.update(run_id=receipt["run_id"], routes=routes)
        if "decision" in registration:
            self.journal.data["decisions"] = [registration["decision"]]
        self.journal.event("registered", plan_digest=plan["plan_digest"], template=plan["template"])

    def _catalog(self, observed: dict) -> dict:
        items = []
        for node in observed["plan"]["nodes"]:
            name = node["id"]
            state = observed["snapshot"]["nodes"][name]
            if state["status"] != "accepted":
                continue
            self._check_context(observed, name)
            self.store.verify_settled_outcome(observed["details"][name]["dispatch_id"])
            path = Path(self.store.get_task(observed["details"][name]["task_id"])["result_file"])
            result = read_json(path)
            remembered = self.journal.data.get("artifacts", {}).get(name)
            require(remembered is not None and remembered["digest"] == digest(result),
                    "Accepted artifact changed or is missing from the verification journal")
            items.append({"id": "artifact-" + name, "kind": "artifact", "status": "verified",
                          "source": str(path), "content": json.dumps(result, ensure_ascii=False),
                          "priority": 100, "sensitivity": self.contract["scope"]["sensitivity"],
                          "producer": name, "producer_digest": digest(node),
                          "settlement_ref": state["settlement_ref"]})
        return {"items": items}

    def _dispatch(self, observed: dict, name: str):
        plan = observed["plan"]
        node = next(item for item in plan["nodes"] if item["id"] == name)
        task_id = observed["details"][name]["task_id"]
        task = self.store.get_task(task_id)
        route = self.journal.data["routes"][name]
        snapshot, report = self._routing()
        index = validate_site(snapshot["site"])
        eligible = self.router.candidates(node, snapshot, index)
        keys = ("unit_id", "effort", "principal_id", "pool_id", "node_id", "profile_id")
        if self.policy["routing"].get("different_family"):
            keys += ("family",)
        require(any(all(item[key] == route[key] for key in keys) for item in eligible),
                "Frozen assignment is no longer eligible; do not silently reroute it")
        assigned = observed["assignments"][name]
        profile = index["profile"][route["profile_id"]]
        require(profile["model"] == assigned["model"] and profile["harness"] == assigned["adapter"],
                "Registry model changed after assignment")
        self._check_source_ids(node)
        artifacts = self._catalog(observed)
        catalog = {"items": self.source_catalog["items"] + artifacts["items"]}
        context = build_context(plan, name, catalog, observed["snapshot"],
                                explicit_sources=self.source_roles is not None)
        require(context["ready"], "Task context is not ready")
        dispatch_id = task_id + "-auto"
        source_binding = self.source.prepare_node(observed, name) if self.source else None
        with self.store._connect(write=True):
            current = observe_workflow(self.store, observed["run_id"])
            require(current["plan"]["plan_digest"] == plan["plan_digest"]
                    and current["snapshot"]["nodes"][name]["attempts"] == 0
                    and not current["details"][name]["gates"], "Task changed before context preparation")
            atomic_json(Path(task["task_dir"]) / "context.json", context)
            atomic_text(Path(task["brief_path"]), context["brief"])
            if source_binding:
                result_path = str(Path(source_binding["root"]) / ".mao-workflow-report.json")
                if task["result_file"] != result_path:
                    self.store.revise_pending_task(task_id, brief_path=task["brief_path"], task_dir=task["task_dir"],
                                                   result_file=result_path, depends_on=task["depends_on"])
                self.store.register_workspace(task_id, "git_worktree", source_binding["root"])
                spec = render_profile("coding", task_id)
                spec["required_outcomes"][0]["params"] = {"exclude_outcomes": ["report"]}
                spec["required_outcomes"].append({
                    "id": "report", "kind": "structured", "params": {
                        "collector": "structured", "path": ".mao-workflow-report.json",
                    },
                })
            else:
                self.store.register_workspace(task_id, "task_dir", task["task_dir"])
                spec = render_profile("report", task_id)
            spec["checks"].extend(acceptance_checks(plan["contract"], node["acceptance_ids"]))
            prepared_spec = self.store.set_task_spec(task_id, spec)
        reservation = "worker-" + digest(dispatch_id)[:32]

        def reserve_worker_slot():
            # Use the worker registration transaction so no lane survives a rolled-back launch.
            claim = self.store.reserve_pool(route["pool_id"], reservation, wave_id=snapshot["wave_id"],
                                            adjudication=node["role"] == "adjudicator")
            require(claim["released_at"] is None, "Cannot launch with a released pool reservation")
            self.journal.data["workers"][dispatch_id] = {
                "pool_id": route["pool_id"], "reservation": reservation, "atomic_registration": True,
                "context_digest": digest(context), "brief_digest": digest(context["brief"]),
                "source_binding": source_binding, "spec_sha": prepared_spec["spec_sha"],
                "node_id": name, "brief_chars": context["context_chars"],
            }
            version = snapshot["reports"][route["node_id"]].get("version")
            if self.policy["routing"].get("record_evidence") and plan["revision"] == 1 and version:
                self.journal.data["workers"][dispatch_id].update(cli_version=version, workflow_role=node["role"])
                self.journal.data["workers"][dispatch_id]["learning_group"] = learning.group_id(
                    route, profile, version, node, self.router.role_spec(node)["dims"])
            if self.router.learning is not None:
                analysis = self.journal.data["decisions"][-1]["nodes"][name].get("analysis")
                if analysis and plan["revision"] == 1 and version:
                    target = digest([route[k] for k in keys] + [profile["harness"], profile["model"], version])
                    self.journal.data["workers"][dispatch_id]["analysis"] = {**analysis, "target": target}
                shadow.record(self.store, dispatch_id, plan, node, route, self.journal.data["decisions"][-1],
                              self.policy, version)
            self.journal.save()

        feedback_format = (
            f'In the structured report, each criterion uses "evidence": [{EVIDENCE_EXAMPLE}]. '
            "Use objects, not strings, and replace the example with actual source and observation. "
            "Do not invent evidence; if not verified, report unverified."
        )
        hint = ADAPTERS[assigned["adapter"]].file_only_hint
        if hint and not source_binding and self.contract["scope"]["tools"] == ["files"]:
            feedback_format = f"{hint} {feedback_format}"
        self.manager.start_worker(
            task_id, adapter=assigned["adapter"], model=assigned["model"], effort=assigned["effort"],
            binary=report["agents"][assigned["adapter"]]["path"],
            workspace_id=task_id, dispatch_id=dispatch_id, spec_version=prepared_spec["version"],
            on_before_worker_commit=reserve_worker_slot,
            structured_usage="pricing" in self.policy,
            timeout_sec=self.policy["launch"]["timeout_sec"],
            stall_timeout_sec=self.policy["launch"]["stall_timeout_sec"],
            protocol_mode="combined" if plan["template"] == "solo" else "standard",
            prompt_prefix=feedback_format + (
                "\nApproved isolated source workspace: " + json.dumps(source_binding) +
                "\nMap the original source write paths into this checkout, preserving relative paths. "
                "Never modify the original repository or Git refs/HEAD. Read your original TASK.md without changing it. "
                "Write structured feedback to the exact MAO_RESULT_FILE, not beside TASK.md. "
                "Declare 'changes' as git_diff and 'report' at '.mao-workflow-report.json'; receipts remain required."
                if source_binding else ""
            ),
        )
        self.journal.event("dispatched", node=name, dispatch_id=dispatch_id, unit_id=route["unit_id"])

    def _check_context(self, observed: dict, name: str):
        dispatch_id = observed["details"][name]["dispatch_id"]
        record = self.journal.data["workers"].get(dispatch_id)
        require(record is not None, "Dispatch has no controller launch record")
        if "requirements" in observed["plan"]["contract"] or "spec_sha" in record:
            require(record.get("spec_sha") == self.store.get_dispatch(dispatch_id)["spec_sha"],
                    "Dispatch does not use the planned TaskSpec")
        task = self.store.get_task(observed["details"][name]["task_id"])
        require(digest(read_json(Path(task["task_dir"]) / "context.json")) == record["context_digest"]
                and digest(read_text(Path(task["brief_path"]))) == record["brief_digest"],
                "Worker changed its frozen context or task brief")

    def _node_request(self, observed: dict, name: str) -> dict:
        plan = observed["plan"]
        node = next(item for item in plan["nodes"] if item["id"] == name)
        dispatch_id = observed["details"][name]["dispatch_id"]
        task = self.store.get_task(observed["details"][name]["task_id"])
        result = read_json(Path(task["result_file"]))
        feedback = inspect_feedback(plan, name, result)
        self.store.ingest_outcome(dispatch_id)
        self.store.collect_outcome(dispatch_id)
        evidence = self.store.get_outcome(dispatch_id)
        if self.source:
            self.source.check_node(name, evidence)
        return {"phase": "node", "contract": self.contract, "node": node,
                "subject_digest": evidence["subject_digest"], "criteria": node["acceptance_ids"],
                "dispatch_id": dispatch_id, "task_dir": task["task_dir"],
                "brief_path": task["brief_path"], "result_file": task["result_file"], "result_digest": digest(result),
                "workspace": self.store.get_workspace(task["task_id"]),
                "feedback": feedback, "evidence": evidence}

    def _verification(self, request: dict) -> dict:
        subject, criteria = request["subject_digest"], request["criteria"]
        response = self.journal.command(self.store, "verifier", self.policy["verifier"], request, identity={
            "phase": request["phase"], "subject_digest": subject, "criteria": criteria,
            "contract_digest": digest(self.contract), "dispatch_id": request.get("dispatch_id"),
        })
        fields(response, ("subject_digest", "criteria", "summary"))
        require(response["subject_digest"] == subject, "Verifier response belongs to another subject")
        text(response["summary"], "verification summary")
        require(isinstance(response["criteria"], list) and len(response["criteria"]) == len(criteria),
                "Verifier must cover every criterion")
        seen = set()
        for item in response["criteria"]:
            fields(item, ("id", "verdict", "evidence"))
            require(item["id"] in criteria and item["id"] not in seen, "Unknown or repeated verified criterion")
            seen.add(item["id"])
            require(item["verdict"] in ("pass", "fail", "unverified"), "Unknown verifier verdict")
            text(item["evidence"], "independent verification evidence", 4000)
        return response

    def _record_sample(self, dispatch_id, sample, *, passed):
        if not self.policy["routing"].get("record_evidence"):
            return
        for dimension in sample["dimensions"]:
            record_evidence(
                self.store, dispatch_id=dispatch_id, unit_id=sample["unit_id"], role=sample["role"],
                dimension=dimension, task_family="coding" if self.source else "report", effort=sample["effort"],
                mode="workflow", acceptance_version=digest(self.contract["acceptance"]),
                deadline_seconds=self.policy["launch"]["timeout_sec"],
            )
        learning.record_sample(self.store, dispatch_id, self.contract, self.policy,
                               self.journal.data["workers"][dispatch_id], passed)

    def _reject(self, observed: dict, name: str, reason: str, failure_class: str = "QUALITY", *, sample=None):
        dispatch_id = observed["details"][name]["dispatch_id"]
        intent = {"node": name, "task_id": observed["details"][name]["task_id"],
                  "reason": reason, "failure_class": failure_class}
        if sample:
            intent["sample"] = sample
        pending = self.journal.data.setdefault("rejections", {})
        require(dispatch_id not in pending or pending[dispatch_id]["intent"] == intent,
                "Rejection changed after it was journaled")
        pending.setdefault(dispatch_id, {"intent": intent, "completed": False})
        self.journal.save()
        self._recover_rejections()

    def _recover_rejections(self):
        for dispatch_id, record in self.journal.data.get("rejections", {}).items():
            if record["completed"]:
                continue
            intent = record["intent"]
            with self.store._connect(write=True):
                task = self.store.get_task(intent["task_id"])
                require(task["run_id"] == self.journal.data["run_id"] and task["current_dispatch_id"] == dispatch_id,
                        "Rejected task moved to another attempt; inspect before recovering")
                require(self.store.get_run(task["run_id"])["status"] == "active" and not task["open_gate_ids"],
                        "Rejection recovery requires an active run without an open task gate")
                dispatch = self.store.get_dispatch(dispatch_id)
                worker = dispatch.get("worker")
                require(worker and worker["exit_confirmed_at"] and not worker["termination_pending"],
                        "Rejection recovery requires confirmed physical exit")
                self.store.reject_dispatch(dispatch_id, reason=intent["reason"],
                                           actor=self.policy["verifier"]["principal_id"])
                failures = self.store.list_failures(dispatch_id=dispatch_id)
                if not any(item["source"] == "manual" and item["failure_class"] == intent["failure_class"]
                           and item["reason"] == intent["reason"] for item in failures):
                    self.store.record_failure(intent["failure_class"], intent["reason"], dispatch_id=dispatch_id)
                if "sample" in intent:
                    self._record_sample(dispatch_id, intent["sample"], passed=False)
            if "sample" in intent:
                sample = intent["sample"]
                failed = [sample["workflow_role"], sample["unit_id"], sample["effort"]]
                self.journal.data.setdefault("failed_routes", []).append(failed)
            self.store.release_workspace(dispatch["workspace_id"], dispatch_id, dispatch["generation"])
            record["completed"] = True
            self.journal.event("rejected", node=intent["node"], dispatch_id=dispatch_id,
                               failure_class=intent["failure_class"], reason=intent["reason"])

    def _verify_node(self, observed: dict, name: str):
        dispatch_id = observed["details"][name]["dispatch_id"]
        require(dispatch_id in self.journal.data["workers"], "Only controller-launched attempts can be auto-settled")
        try:
            self._check_context(observed, name)
        except (ValidationError, OSError) as error:
            self._reject(observed, name, str(error), "CONTRACT_VIOLATION")
            return
        failure = operational_failure(self.store, self.store.get_dispatch(dispatch_id))
        if failure is not None:
            self._reject(observed, name, failure[1], failure[0])
            return
        try:
            request = self._node_request(observed, name)
        except SafetyError as error:
            self._reject(observed, name, error.message, "CONTRACT_VIOLATION")
            return
        except (ValidationError, OSError) as error:
            self._reject(observed, name, "Invalid or missing worker evidence: " + str(error))
            return
        response = self._verification(request)
        node = next(node for node in observed["plan"]["nodes"] if node["id"] == name)
        route = self.journal.data["routes"][name]
        sample = {"unit_id": route["unit_id"], "effort": route["effort"], "role": routing_role(node),
                  "workflow_role": node["role"], "dimensions": sorted(self.router.role_spec(node)["dims"])}
        verdicts = {item["verdict"] for item in response["criteria"]}
        if verdicts != {"pass"}:
            self._reject(observed, name, json.dumps(response, ensure_ascii=False),
                         sample=sample if "fail" in verdicts else None)
            return
        actor = self.policy["verifier"]["principal_id"]
        subject = response["subject_digest"]
        with self.store._connect(write=True):
            path = Path(self.store.get_task(observed["details"][name]["task_id"])["result_file"])
            require(digest(read_json(path)) == request["result_digest"], "Worker report changed during independent review")
            self.store.review_outcome(dispatch_id, "review", subject, actor, "pass", notes=response["summary"])
            if "requirements" in self.contract:
                for item in response["criteria"]:
                    self.store.review_outcome(dispatch_id, acceptance_check_id(item["id"]), subject, actor,
                                              "pass", notes=item["evidence"])
            evidence = self.store.get_outcome(dispatch_id)
            require(bool(evidence["candidate_seal"]), "Independent review did not produce an acceptance seal")
            self.journal.data.setdefault("artifacts", {})[name] = {"digest": request["result_digest"]}
            if observed["plan"]["template"] == "solo":
                self.journal.data["solo_verification"] = {
                    "node": name, "dispatch_id": dispatch_id, "response": response,
                }
            self.journal.save()
            self.store.finish_outcome_dispatch(dispatch_id, seal=evidence["candidate_seal"], notes=response["summary"])
            self._record_sample(dispatch_id, sample, passed=True)
        self.journal.event("accepted", node=name, dispatch_id=dispatch_id, seal=evidence["candidate_seal"])

    def _replan(self, observed: dict):
        if self.policy.get("planning", {}).get("mode") in ("fixed", "compare"):
            raise BlockedError("Fixed workflow failed; no adaptive model replanning is authorized")
        plan = observed["plan"]
        if plan["revision"] > self.contract["budget"]["max_replans"]:
            raise BlockedError("Replanning budget exhausted; acceptance remains mandatory")
        failures = [event for event in self.journal.data["events"] if event["kind"] == "rejected"]
        proposal = self._planner(plan, observed["snapshot"], failures)
        return self._apply_revision(observed, proposal, "Independent verification requires a changed strategy.")

    def _recover_runtime(self, observed: dict):
        config = self.policy.get("recovery")
        failed = {name: state for name, state in observed["snapshot"]["nodes"].items() if state["status"] == "failed"}
        if config is None or any(state.get("failure_class") not in config["reroute_on"] for state in failed.values()):
            raise BlockedError("Runtime recovery is not authorized for every failed node")
        dispatches = sorted(observed["details"][name]["dispatch_id"] for name in failed)
        key = digest({"plan_digest": observed["plan"]["plan_digest"], "dispatches": dispatches})
        attempts = self.journal.data.setdefault("runtime_recoveries", {})
        if key not in attempts:
            if len(attempts) >= config["max_recoveries"]:
                raise BlockedError("Runtime recovery budget exhausted")
            units, pools = [], []
            for name, state in failed.items():
                route = self.journal.data["routes"][name]
                if state["failure_class"] == "QUOTA":
                    pools.append(route["pool_id"])
                else:
                    units.append(route["unit_id"])
            attempts[key] = {"dispatches": dispatches, "units": sorted(set(units)), "pools": sorted(set(pools)),
                             "status": "prepared"}
            self.journal.save()
        self._apply_revision(observed, reroute_proposal(observed["plan"], observed["snapshot"]),
                             "Authorized runtime reroute after confirmed exit and rejection.", recovery_key=key)

    def _apply_revision(self, observed: dict, proposal: dict, reason: str, *, recovery_key=None):
        plan = observed["plan"]
        revised = revise_plan(plan, self.router.pin_sources(proposal), observed["snapshot"], reason)
        failed = {name for name, state in observed["snapshot"]["nodes"].items() if state["status"] == "failed"}
        require(not failed & {node["id"] for node in revised["nodes"]},
                "Replanning must replace failed nodes, not repeat a failed strategy")
        snapshot, _ = self._routing()
        selection = self.router.assign(revised, snapshot)
        assignments, routes = selection["assignments"], selection["routes"]
        directory = self.directory / ("revision-" + str(revised["revision"]))
        if not directory.exists():
            artifacts = self._catalog(observed)
            catalog = {"items": self.source_catalog["items"] + artifacts["items"]}
            write_bundle(revised, catalog, str(directory), explicit_sources=self.source_roles is not None)
        bundle = self._load_bundle(directory)
        require(bundle["plan"] == revised, "Revision bundle changed")
        self.journal.data["pending_revision"] = {
            "directory": str(directory), "assignments": assignments, "routes": routes,
            "plan_digest": revised["plan_digest"], "expected_state_digest": observed["state_digest"],
            "recovery_key": recovery_key, "decision": selection["decision"],
        }
        if recovery_key is None:
            self.journal.data["pending_revision"]["approval"] = {
                "anchor": min(failed), "expected_state_digest": observed["state_digest"],
                "plan_digest": revised["plan_digest"], "bundle_digest": bundle["bundle_digest"],
                "assignments_digest": digest(assignments), "routes_digest": digest(routes),
            }
        self.journal.save()
        return self._recover_revision()

    def _recover_revision(self):
        pending = self.journal.data.get("pending_revision")
        if pending is None:
            return
        bundle = self._load_bundle(Path(pending["directory"]))
        require(bundle["plan"]["plan_digest"] == pending["plan_digest"], "Pending revision bundle changed")
        run_id = self.journal.data["run_id"]
        request_id = "auto-revise-" + pending["plan_digest"]
        approval = pending.get("approval")
        if approval is not None:
            require(approval["plan_digest"] == pending["plan_digest"]
                    and approval["expected_state_digest"] == pending["expected_state_digest"]
                    and approval["bundle_digest"] == bundle["bundle_digest"]
                    and approval["assignments_digest"] == digest(pending["assignments"])
                    and approval["routes_digest"] == digest(pending["routes"]), "Pending revision proposal changed")
            staged = stage_revision_approval(self.store, run_id, approval)
            gate = self.store.get_gate(staged["gate_id"])
            details = {**staged, "directory": pending["directory"], "plan_digest": pending["plan_digest"],
                       "assignments": pending["assignments"], "routes": pending["routes"]}
            if gate["status"] == "open":
                return self._result("needs_approval", revision_approval=details)
            if gate["resolution"] != "approve":
                return self._result("revision_rejected", revision_approval=details)
            reconcile_workflow(self.store, run_id, bundle, pending["assignments"], request_id,
                               pending["expected_state_digest"], approval_digest=staged["approval_digest"])
        else:
            if not pending.get("recovery_key"):
                # A pre-upgrade model proposal may replay a committed revision, but cannot apply a new one.
                require(self.store.get_mutation_receipt(request_id)["method"] == "workflow.reconcile",
                        "Unapplied legacy revision needs manual review")
            reconcile_workflow(self.store, run_id, bundle, pending["assignments"], request_id,
                               pending["expected_state_digest"])
        self.journal.data["routes"] = pending["routes"]
        if "decision" in pending:
            self.journal.data.setdefault("decisions", []).append(pending["decision"])
        if pending.get("recovery_key"):
            self.journal.data["runtime_recoveries"][pending["recovery_key"]]["status"] = "applied"
        del self.journal.data["pending_revision"]
        self.journal.event("replanned", revision=bundle["plan"]["revision"], rationale=bundle["plan"]["rationale"])

    def _refresh(self):
        run_id = self.journal.data["run_id"]
        self.manager.refresh_active_workers(run_id)
        if self.source:
            self.source.check_original()
        sampled = False
        for dispatch_id, reservation in self.journal.data["workers"].items():
            if reservation.get("pool_released") is True and "usage" in reservation:
                continue
            try:
                dispatch = self.store.get_dispatch(dispatch_id)
            except NotFoundError:
                if reservation.get("atomic_registration") is True:
                    # The journal survived a rolled-back registration; neither quota nor worker committed.
                    continue
                raise
            worker = dispatch.get("worker")
            if worker and worker["exit_confirmed_at"] and not worker["termination_pending"]:
                if not reservation.get("pool_released"):
                    self.store.release_pool(reservation["pool_id"], reservation["reservation"])
                    reservation["pool_released"] = True
                    reservation["adapter"] = worker["adapter"]
                    sampled = True
                if "usage" not in reservation:
                    reservation["usage"] = {
                        "dispatch_id": dispatch_id, "node_id": reservation.get("node_id"),
                        "brief_chars": reservation.get("brief_chars"),
                        "requested_model": worker["model"], "requested_effort": worker["effort"],
                        "adapter": worker["adapter"],
                        **worker_usage(worker["adapter"], Path(worker["log_file"]),
                                       structured="pricing" in self.policy, requested_model=worker["model"]),
                    }
                    if "cli_version" in reservation:
                        reservation["usage"]["cli_version"] = reservation["cli_version"]
                    if self.router.learning is not None and reservation["usage"]["reported"]:
                        shadow.record_usage(self.store, dispatch_id, reservation["usage"])
                    sampled = True
        if sampled:
            self.journal.save()

    def _waiting_for_lane(self, pool_id):
        pool = self.store.get_pool(pool_id)
        return pool["active_units"] >= pool["max_lanes"] and any(
            worker["pool_id"] == pool_id and not worker.get("pool_released")
            for worker in self.journal.data["workers"].values()
        )

    def run(self) -> dict:
        if any(question["blocking"] for question in self.contract["questions"]):
            return {"status": "needs_clarification", "questions": self.contract["questions"], "dispatches_started": 0}
        if self.source:
            self.source.prepare()
        self._initialize()
        self._recover_rejections()
        approval_result = self._recover_revision() if self.store.get_run(self.journal.data["run_id"])["status"] == "active" else None
        if approval_result is not None:
            return approval_result
        for _ in range(self.policy["launch"]["max_steps"]):
            self._refresh()
            observed = advance_workflow(self.store, self.journal.data["run_id"])
            if observed["run_status"] == "completed":
                completion = self.journal.data.get("completion")
                if observed["final_acceptance"] == "fail":
                    return self._result("closed", final_acceptance="fail")
                try:
                    receipt = self.store.get_mutation_receipt("auto-complete-" + observed["run_id"])
                except NotFoundError:
                    receipt = {}
                require(completion is not None and receipt.get("method") == "workflow.complete"
                        and receipt.get("response") == {"completion_digest": digest(completion),
                                                        "state_digest": observed["state_digest"]},
                        "Completed run lacks this controller's final independent verification of current state")
                self._catalog(observed)
                if self.source:
                    self.source.check_delivery(observed, completion["delivery"])
                return self._result("completed")
            if observed["run_status"] != "active" or observed["advice"]["status"] in (
                "needs_approval", "needs_clarification", "budget_exhausted", "paused",
            ):
                return self._result(observed["advice"]["status"], actions=observed["advice"]["actions"])
            verifications = [item for item in observed["attention"] if item["action"] == "verify_outcome"]
            if verifications:
                if self._waiting_for_lane(self.policy["verifier"]["pool_id"]):
                    time.sleep(self.policy["launch"]["poll_interval"])
                    continue
                for action in verifications:
                    self._verify_node(observed, action["node"])
                continue
            releases = [item for item in observed["attention"] if item["action"] == "release_workspace"]
            if releases:
                return self._result("needs_attention", actions=releases)
            failures = [state for state in observed["snapshot"]["nodes"].values() if state["status"] == "failed"]
            running = sum(state["status"] == "running" for state in observed["snapshot"]["nodes"].values())
            if failures and not running:
                if any(state.get("failure_class") == "CONTRACT_VIOLATION" for state in failures):
                    return self._result("needs_attention", actions=observed["advice"]["actions"])
                if any(state.get("failure_class") in ("INFRA", "QUOTA") for state in failures):
                    self._recover_runtime(observed)
                else:
                    approval_result = self._replan(observed)
                    if approval_result is not None:
                        return approval_result
                continue
            if observed["advice"]["status"] == "ready_for_run_verification":
                delivery = self.source.delivery(observed) if self.source else None
                solo_reused = None
                if (
                    observed["plan"]["template"] == "solo"
                    and len(observed["plan"]["nodes"]) == 1
                    and self.source is None
                ):
                    only_node = observed["plan"]["nodes"][0]["id"]
                    solo_v = self.journal.data.get("solo_verification")
                    if (
                        isinstance(solo_v, dict)
                        and solo_v.get("node") == only_node
                        and solo_v.get("dispatch_id") == observed["details"][only_node]["dispatch_id"]
                    ):
                        solo_reused = {**solo_v["response"], "subject_digest": observed["state_digest"]}
                if solo_reused is not None:
                    self._catalog(observed)
                    response = solo_reused
                else:
                    response = self._verification({
                        "phase": "run", "contract": self.contract, "subject_digest": observed["state_digest"],
                        "criteria": [item["id"] for item in self.contract["acceptance"]],
                        "observation": observed, "artifacts": self._catalog(observed),
                        "delivery": delivery,
                        "task_outputs": {name: {key: self.store.get_task(detail["task_id"])[key]
                                                for key in ("brief_path", "result_file")}
                                         for name, detail in observed["details"].items()},
                    })
                run_id = observed["run_id"]
                verdicts = {item["verdict"] for item in response["criteria"]}
                if verdicts != {"pass"}:
                    subject = response["subject_digest"]

                    def record_failure():
                        current = observe_workflow(self.store, run_id)
                        require(current["state_digest"] == subject, "Run changed during final verification")
                        self._catalog(current)
                        if self.source:
                            self.source.check_delivery(current, delivery)
                        return {"subject_digest": subject}

                    if "fail" in verdicts:
                        self.store.execute_idempotent(final_failure_id(run_id, subject), "workflow.final_failure",
                                                      response, record_failure)
                    return self._result("run_verification_failed", verification=response,
                                        final_acceptance="fail" if "fail" in verdicts else "unverified")
                completion = {"verification": response, "delivery": delivery}
                self.journal.data["completion"] = completion
                self.journal.save()

                def complete():
                    current = observe_workflow(self.store, run_id)
                    require(current["state_digest"] == response["subject_digest"],
                            "Run changed during final verification")
                    self._catalog(current)
                    if self.source:
                        self.source.check_delivery(current, delivery)
                    self.store.complete_run(run_id)
                    return {"completion_digest": digest(completion),
                            "state_digest": observe_workflow(self.store, run_id)["state_digest"]}

                self.store.execute_idempotent("auto-complete-" + run_id, "workflow.complete", completion, complete)
                self.journal.event("completed", verification=response)
                return self._result("completed")
            available = self.policy["launch"]["max_parallel"] - running
            for action in observed["advice"]["actions"]:
                if action["action"] == "prepare_dispatch" and available > 0 and not failures:
                    if self._waiting_for_lane(self.journal.data["routes"][action["node"]]["pool_id"]):
                        continue
                    try:
                        self._dispatch(observed, action["node"])
                    except MaoError as error:
                        dispatch_id = observed["details"][action["node"]]["task_id"] + "-auto"
                        try:
                            worker = self.store.get_dispatch(dispatch_id).get("worker")
                        except NotFoundError:
                            raise error from None
                        if not worker or not worker["exit_confirmed_at"] or worker["termination_pending"]:
                            raise
                    available -= 1
            time.sleep(self.policy["launch"]["poll_interval"])
        return self._result("poll_limit", actions=[{"action": "resume_same_session"}])

    def _result(self, status: str, **details) -> dict:
        run_id = self.journal.data["run_id"]
        run_status = self.store.get_run(run_id)["status"] if run_id else None
        result = {"status": status, "run_id": run_id, "run_status": run_status, "session": str(self.journal.path),
                "final_acceptance": "pass" if status == "completed" else "unverified",
                "events": self.journal.data["events"],
                "decisions": self.journal.data.get("decisions", []),
                "runtime_recoveries": list(self.journal.data.get("runtime_recoveries", {}).values()),
                "source_delivery": (self.journal.data.get("completion", {}).get("delivery")
                                    if status == "completed" else None),
                "model_usage": [record["usage"] for record in self.journal.data["commands"].values()
                                if "usage" in record],
                "worker_usage": [record["usage"] for record in self.journal.data["workers"].values()
                                 if "usage" in record],
                "command_calls": {purpose: sum(record["purpose"] == purpose
                                  for record in self.journal.data["commands"].values())
                                  for purpose in ("planner", "verifier")}, **details}
        if "pricing" in self.policy:
            attempts = len(self.store.list_dispatches(run_id=run_id)) if run_id else 0
            result["cost"] = metering.estimate(self.policy["pricing"], result["worker_usage"],
                                                result["model_usage"], result["command_calls"], attempts)
        return result


def run_workflow(state_dir: Path, contract: dict, policy: dict, directory: Path, *, execute: bool) -> dict:
    _coordinator_only("Automatic workflows require the coordinator")
    contract = validate_contract(contract)
    policy = validate_policy(policy, contract)
    require(execute is True, "Use --execute to explicitly authorize this policy's commands and worker launches")
    with session_lock(directory):
        coordinator = Coordinator(MaoStore(state_dir), contract, policy, directory)
        try:
            return coordinator.run()
        except MaoError as error:
            coordinator.journal.event("attention", code=error.code, message=error.message)
            return coordinator._result("needs_attention", error={"code": error.code, "message": error.message,
                                                                  "details": error.details})
