"""Opt-in database integration. No model invocation, worker launch, or acceptance."""

from __future__ import annotations

import json
import os
from pathlib import Path
import time

from mao.contracts import _coordinator_only
from mao.db import MaoStore
from mao.errors import ConflictError, NotFoundError
from mao.models import ADAPTER_NAMES, open_regular_nofollow, read_bounded_utf8_fd, utc_now_iso
from mao.orchestration.context import validate_context
from mao.orchestration.planning import ancestors, revise_plan, validate_plan
from mao.orchestration.runtime import next_actions, validate_principals, validate_snapshot
from mao.orchestration.schema import acceptance_checks, clone, digest, fields, identifier, integer, require, text


METADATA_KEY = "workflow_live_v1"


def managed_task_checks(managed: object, task_id: str) -> list[dict]:
    plan = managed.get("plan") if isinstance(managed, dict) else None
    contract = plan.get("contract") if isinstance(plan, dict) else None
    if not isinstance(contract, dict) or "requirements" not in contract:
        return []
    for node in plan["nodes"]:
        if managed["tasks"][node["id"]]["task_id"] == task_id:
            return acceptance_checks(contract, node["acceptance_ids"])
    raise ConflictError("Task is not an active node of the requirement-linked workflow")


def load_bundle(directory: str, read_json) -> dict:
    root = Path(directory).expanduser().absolute()
    require(root.is_dir() and not root.is_symlink(), "Expected a regular bundle directory")
    root = root.resolve()
    require(not (root / "nodes").is_symlink(), "Bundle nodes directory cannot be a symlink")
    plan = validate_plan(read_json(str(root / "plan.json")))
    manifest = read_json(str(root / "manifest.json"))
    require(manifest.get("advisory_only") is True and manifest.get("plan_digest") == plan["plan_digest"],
            "Bundle manifest does not match its plan")
    require(manifest.get("output_dir") == str(root), "Bundle was moved; regenerate it at its intended location")
    require(isinstance(manifest.get("tasks"), list), "Bundle must list its tasks")
    expected = {node["id"]: node for node in plan["nodes"]}
    tasks = {}
    for item in manifest["tasks"]:
        fields(item, ("node_id", "task_id", "task_dir", "context_ready", "context_digest"))
        name = identifier(item["node_id"], "bundle node")
        require(name in expected and name not in tasks, "Unknown or duplicate bundle node")
        directory_path = root / "nodes" / name
        require(not directory_path.is_symlink() and item["task_dir"] == str(directory_path),
                "Bundle task directory changed")
        context = read_json(str(directory_path / "context.json"))
        validate_context(plan, name, context)
        require(context.get("plan_digest") == plan["plan_digest"]
                and context.get("node_id") == name and context.get("node_digest") == digest(expected[name]),
                "Context belongs to another plan or node")
        checksum = digest({key: value for key, value in context.items() if key != "context_digest"})
        require(context.get("context_digest") == checksum == item["context_digest"], "Context digest mismatch")
        brief_path = directory_path / "TASK.md"
        fd = open_regular_nofollow(brief_path, os.O_RDONLY | os.O_NONBLOCK)
        brief = read_bounded_utf8_fd(fd, path=str(brief_path), max_bytes=1024 * 1024)
        require(context.get("brief") == brief, "Task brief differs from its context package")
        tasks[name] = {"task_dir": str(directory_path), "brief_digest": digest(brief)}
    require(tasks.keys() == expected.keys(), "Bundle is missing nodes")
    return {"plan": plan, "tasks": tasks, "bundle_digest": digest({"plan": plan, "tasks": tasks})}


def validate_assignments(plan: dict, assignments: dict) -> dict:
    fields(assignments, ("nodes",))
    fields(assignments["nodes"], tuple(node["id"] for node in plan["nodes"]))
    result = {}
    for name, assignment in assignments["nodes"].items():
        fields(assignment, ("principal_id", "adapter"), ("model", "effort"))
        identifier(assignment["principal_id"], "principal_id")
        require(assignment["adapter"] in ADAPTER_NAMES, "Unknown assigned adapter")
        for key in ("model", "effort"):
            if assignment.get(key) is not None:
                text(assignment[key], key, 200)
        result[name] = {key: assignment.get(key) for key in ("principal_id", "adapter", "model", "effort")}
    validate_principals(plan, {name: item["principal_id"] for name, item in result.items()})
    return result


def _ordered_nodes(plan: dict) -> list[dict]:
    lineage = ancestors(plan["nodes"])
    return sorted(plan["nodes"], key=lambda node: (len(lineage[node["id"]]), node["id"]))


def _create_task(store: MaoStore, run_id: str, node: dict, task_id: str, directory: str, task_ids: dict) -> None:
    root = Path(directory)
    store.create_task(
        run_id, node["id"], str(root / "TASK.md"), task_id=task_id, task_dir=str(root),
        result_file=str(root / "result.json"),
        depends_on=[task_ids[parent] for parent in node["depends_on"]],
    )


def register_workflow(store: MaoStore, bundle: dict, assignments: dict, request_id: str, *,
                      run_id: str | None = None) -> dict:
    _coordinator_only("Workflow registration requires the coordinator")
    plan = validate_plan(bundle["plan"])
    require(plan["revision"] == 1 and not any(plan["attempts"].values()), "Register an unstarted initial plan")
    assigned = validate_assignments(plan, assignments)
    text(request_id, "request_id", 200)
    payload = {"bundle_digest": bundle["bundle_digest"], "assignments": assigned}
    if run_id is None:
        run_id = "workflow-" + plan["plan_digest"][:16]
    else:
        identifier(run_id, "workflow run_id")
        payload["run_id"] = run_id

    def apply():
        task_ids = {node["id"]: run_id + "-" + node["id"] for node in plan["nodes"]}
        metadata = {
            "plan": plan, "assignments": assigned,
            "tasks": {name: {"task_id": task_id, "task_dir": bundle["tasks"][name]["task_dir"]}
                      for name, task_id in task_ids.items()},
            "retired": {}, "history": [{"plan_digest": plan["plan_digest"], "request_id": request_id}],
        }
        store.create_run(run_id, plan["contract"]["goal"], run_id=run_id, metadata={METADATA_KEY: metadata})
        for node in _ordered_nodes(plan):
            _create_task(store, run_id, node, task_ids[node["id"]], bundle["tasks"][node["id"]]["task_dir"], task_ids)
        return {"run_id": run_id, "plan_digest": plan["plan_digest"], "tasks": task_ids, "dispatches_started": 0}

    result, replayed = store.execute_idempotent(request_id, "workflow.register", payload, apply)
    return {**result, "replayed": replayed}


def observe_workflow(store: MaoStore, run_id: str) -> dict:
    _coordinator_only("Live workflow inspection requires the coordinator")
    with store._connect() as conn:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        run = store.get_run(run_id)
        require(METADATA_KEY in run["metadata"], "Run is not managed by workflow registration")
        managed = run["metadata"][METADATA_KEY]
        plan = validate_plan(managed["plan"])
        require(run["objective"] == plan["contract"]["goal"], "Run objective changed outside its workflow contract")
        assigned = validate_assignments(plan, {"nodes": managed["assignments"]})
        task_rows = {task["task_id"]: task for task in store.list_tasks(run_id)}
        managed_ids = {item["task_id"] for item in managed["tasks"].values()} | managed["retired"].keys()
        require(task_rows.keys() == managed_ids, "Run has missing or unmanaged tasks; reconcile manually")
        states, details, attention = {}, {}, []
        for node in plan["nodes"]:
            name = node["id"]
            binding = managed["tasks"][name]
            task = task_rows[binding["task_id"]]
            expected_parents = sorted(managed["tasks"][parent]["task_id"] for parent in node["depends_on"])
            require(task["depends_on"] == expected_parents and task["task_dir"] == binding["task_dir"],
                    "Live task paths or dependencies differ from the registered workflow")
            dispatches = store.list_dispatches(task_id=task["task_id"])
            state = {"status": "pending", "attempts": len(dispatches), "principal_id": assigned[name]["principal_id"]}
            detail = {"task_id": task["task_id"], "task_status": task["status"], "gates": task["open_gate_ids"],
                      "current_dispatch_id": task["current_dispatch_id"]}
            task_spec = conn.execute(
                "SELECT version, spec_sha FROM task_specs WHERE task_id = ? ORDER BY version DESC LIMIT 1",
                (task["task_id"],),
            ).fetchone()
            detail["task_spec"] = dict(task_spec) if task_spec is not None else None
            if task["open_gate_ids"]:
                attention.append({"node": name, "action": "resolve_gate", "gates": task["open_gate_ids"]})
            if dispatches:
                current = next((row for row in dispatches if row["dispatch_id"] == task["current_dispatch_id"]),
                               dispatches[-1])
                worker = current.get("worker")
                require(current.get("spec_sha") is not None, "Managed workflows require TaskSpec-bound dispatches")
                for previous in dispatches:
                    actual = previous.get("worker")
                    if actual is not None:
                        require(actual["host"] == "local" and all(actual.get(key) == assigned[name][key]
                                for key in ("adapter", "model", "effort")),
                                "Dispatch adapter/model/effort differs from its frozen role assignment")
                settlement = conn.execute(
                    "SELECT decision, result_json FROM outcome_settlements WHERE dispatch_id = ?",
                    (current["dispatch_id"],),
                ).fetchone()
                outcome = conn.execute("SELECT state, seal FROM outcomes WHERE dispatch_id = ?",
                                       (current["dispatch_id"],)).fetchone()
                confirmed_exit = worker is not None and worker["exit_confirmed_at"] and not worker["termination_pending"]
                active_claim = conn.execute(
                    "SELECT 1 FROM workspace_claims WHERE dispatch_id = ? AND state = 'active'",
                    (current["dispatch_id"],),
                ).fetchone() is not None
                rejected = settlement is not None and settlement["decision"] == "rejected"
                accepted = (settlement is not None and settlement["decision"] == "accepted"
                            and task["current_dispatch_id"] == current["dispatch_id"]
                            and task["status"] == "completed" and task["verification_status"] == "verified")
                if accepted:
                    record = json.loads(settlement["result_json"])
                    require(confirmed_exit and outcome is not None and outcome["state"] == "sealed"
                            and record["seal"] == outcome["seal"], "Accepted outcome lacks a consistent sealed settlement")
                    state.update(status="accepted", settlement_ref=record["seal"])
                elif confirmed_exit and rejected and not active_claim and task["status"] == "failed":
                    state["status"] = "failed"
                    failure = conn.execute(
                        "SELECT failure_class FROM failure_ledger WHERE dispatch_id = ? ORDER BY entry_id DESC LIMIT 1",
                        (current["dispatch_id"],),
                    ).fetchone()
                    if failure is not None:
                        state["failure_class"] = failure["failure_class"]
                else:
                    state["status"] = "running"
                    action = ("release_workspace" if rejected and active_claim else "verify_outcome") if confirmed_exit else "wait_for_exit"
                    attention.append({"node": name, "action": action,
                                      "dispatch_id": current["dispatch_id"]})
                detail.update(dispatch_id=current["dispatch_id"], dispatch_status=current["status"],
                              worker_status=worker["status"] if worker else None)
            else:
                require(task["status"] in ("pending", "ready", "blocked"), "An unstarted managed task was changed")
            states[name], details[name] = state, detail
        for task_id, retired in managed["retired"].items():
            require(task_rows[task_id]["status"] == "failed"
                    and len(store.list_dispatches(task_id=task_id)) == retired["attempts"]
                    and not task_rows[task_id]["open_gate_ids"], "Retired task changed after reconciliation")
        snapshot = validate_snapshot(plan, {
            "plan_digest": plan["plan_digest"], "source": "mao SQLite run " + run_id, "nodes": states,
        })
        result = {"run_id": run_id, "run_status": run["status"], "plan": plan, "snapshot": snapshot,
                  "assignments": assigned, "details": details, "attention": attention, "from_state_db": True}
        state_digest = digest(result)
        final_acceptance = "unverified"
        if run["status"] == "completed":
            try:
                receipt = store.get_mutation_receipt("auto-complete-" + run_id)
            except NotFoundError:
                receipt = {}
            if (receipt.get("method") == "workflow.complete"
                    and (receipt.get("response") or {}).get("state_digest") == state_digest):
                final_acceptance = "pass"
        if final_acceptance != "pass":
            active_digest = digest({**result, "run_status": "active"})
            try:
                receipt = store.get_mutation_receipt(final_failure_id(run_id, active_digest))
            except NotFoundError:
                receipt = {}
            if (receipt.get("method") == "workflow.final_failure"
                    and (receipt.get("response") or {}).get("subject_digest") == active_digest):
                final_acceptance = "fail"
        result.update(state_digest=state_digest, final_acceptance=final_acceptance)
        if "revision_approval" in managed:
            gate = store.get_gate(managed["revision_approval"]["gate_id"])
            result["revision_gate"] = {key: gate[key] for key in ("gate_id", "status", "resolution")}
        return result


def final_failure_id(run_id: str, subject_digest: str) -> str:
    return "auto-final-failure-" + digest({"run_id": run_id, "state_digest": subject_digest})


def advance_workflow(store: MaoStore, run_id: str) -> dict:
    observation = observe_workflow(store, run_id)
    advice = next_actions(observation["plan"], observation["snapshot"])
    gates = [item for item in observation["attention"] if item["action"] == "resolve_gate"]
    if observation["run_status"] == "completed":
        advice.update(status="closed", actions=[])
    elif observation["run_status"] != "active":
        advice.update(status="paused", actions=[{"action": "pause", "reason": "Run is not active"}])
    elif gates:
        advice.update(status="needs_approval", actions=gates)
    elif "revision_gate" in observation:
        gate = observation["revision_gate"]
        if gate["resolution"] == "approve":
            advice.update(status="revision_approved", actions=[{"action": "resume_same_session", **gate}])
        else:
            advice.update(status="revision_rejected", actions=[])
    else:
        waiting = [item for item in observation["attention"] if item["action"] in ("verify_outcome", "release_workspace")]
        advice["actions"] = waiting + advice["actions"]
        if waiting:
            advice["status"] = "needs_verification"
    return {**observation, "advice": advice, "dispatches_started": 0}


def stage_revision_approval(store: MaoStore, run_id: str, proposal: dict) -> dict:
    _coordinator_only("Workflow revision approval requires the coordinator")
    key = digest({"run_id": run_id, "proposal": proposal})
    gate_id = "direction-" + key

    def apply():
        observed = observe_workflow(store, run_id)
        require(observed["run_status"] == "active" and observed["state_digest"] == proposal["expected_state_digest"],
                "Live state changed before opening the revision gate")
        run = store.get_run(run_id)
        metadata = run["metadata"]
        managed = metadata[METADATA_KEY]
        require("revision_approval" not in managed, "Another workflow revision already requires approval")
        node = proposal["anchor"]
        detail = observed["details"][node]
        require(observed["snapshot"]["nodes"][node]["status"] == "failed", "Revision gate requires a settled failure")
        require(not any(item["action"] == "resolve_gate" for item in observed["attention"]),
                "Resolve existing gates before proposing a workflow revision")
        gate = store.create_gate(detail["task_id"], "Approve this workflow revision only: " + key,
                                 options=["approve", "reject"], category="direction", gate_id=gate_id)
        managed["revision_approval"] = {"digest": key, "gate_id": gate_id, "task_id": detail["task_id"],
                                        "proposal": proposal}
        with store._connect(write=True) as conn:
            conn.execute("UPDATE runs SET metadata_json = ? WHERE run_id = ?",
                         (json.dumps(metadata, sort_keys=True), run_id))
        return {"approval_digest": key, "gate_id": gate["gate_id"]}

    result, _ = store.execute_idempotent("auto-direction-" + key, "workflow.stage_revision", proposal, apply)
    return result


def reconcile_workflow(
    store: MaoStore, run_id: str, bundle: dict, assignments: dict, request_id: str, expected_state_digest: str,
    *, approval_digest: str | None = None,
) -> dict:
    _coordinator_only("Workflow reconciliation requires the coordinator")
    proposed = validate_plan(bundle["plan"])
    assigned = validate_assignments(proposed, assignments)
    text(request_id, "request_id", 200)
    text(expected_state_digest, "expected_state_digest", 64)
    payload = {"run_id": run_id, "bundle_digest": bundle["bundle_digest"],
               "assignments": assigned, "expected_state_digest": expected_state_digest}
    if approval_digest is not None:
        payload["approval_digest"] = approval_digest

    def apply():
        observed = observe_workflow(store, run_id)
        if observed["state_digest"] != expected_state_digest:
            raise ConflictError("Live state changed; observe again before reconciling")
        require(observed["run_status"] == "active", "Cannot revise an inactive run")
        require(not any(item["action"] == "resolve_gate" for item in observed["attention"]),
                "Resolve existing gates before revising the workflow")
        before = observed["plan"]
        expected = revise_plan(before, {key: proposed[key] for key in ("template", "rationale", "nodes")},
                               observed["snapshot"], proposed["change_reason"])
        require(expected == proposed, "Proposed revision does not match the actual database state")
        run = store.get_run(run_id)
        managed = clone(run["metadata"][METADATA_KEY])
        approval = managed.get("revision_approval")
        if approval is not None:
            staged = approval["proposal"]
            gate = store.get_gate(approval["gate_id"])
            require(approval_digest == approval["digest"] and gate["run_id"] == run_id
                    and gate["task_id"] == approval["task_id"] and gate["status"] == "resolved"
                    and gate["resolution"] == "approve" and staged["expected_state_digest"] == expected_state_digest
                    and staged["plan_digest"] == proposed["plan_digest"]
                    and staged["bundle_digest"] == bundle["bundle_digest"]
                    and staged["assignments_digest"] == digest({"nodes": assigned}),
                    "Workflow revision requires approval of this exact proposal")
            del managed["revision_approval"]
        else:
            require(approval_digest is None, "Workflow revision approval no longer applies")
        task_ids = {}
        for node in proposed["nodes"]:
            name = node["id"]
            task_ids[name] = (managed["tasks"][name]["task_id"] if name in managed["tasks"]
                              else f"{run_id}-r{proposed['revision']}-{name}")
            if name in observed["snapshot"]["nodes"] and observed["snapshot"]["nodes"][name]["attempts"]:
                require(assigned[name] == managed["assignments"][name], "Cannot reassign a started node")
        original_nodes = {node["id"]: node for node in before["nodes"]}
        next_tasks = {}
        for node in _ordered_nodes(proposed):
            name = node["id"]
            directory = bundle["tasks"][name]["task_dir"]
            if name not in managed["tasks"]:
                _create_task(store, run_id, node, task_ids[name], directory, task_ids)
                next_tasks[name] = {"task_id": task_ids[name], "task_dir": directory}
            elif node != original_nodes[name]:
                root = Path(directory)
                store.revise_pending_task(
                    task_ids[name], brief_path=str(root / "TASK.md"), task_dir=str(root),
                    result_file=str(root / "result.json"), depends_on=[task_ids[parent] for parent in node["depends_on"]],
                )
                next_tasks[name] = {"task_id": task_ids[name], "task_dir": directory}
            else:
                next_tasks[name] = managed["tasks"][name]
        for name in managed["tasks"].keys() - task_ids.keys():
            task_id = managed["tasks"][name]["task_id"]
            state = observed["snapshot"]["nodes"][name]
            if state["attempts"] == 0:
                store.retire_pending_task(task_id, reason=f"Superseded by workflow revision {proposed['revision']}")
            else:
                require(state["status"] == "failed", "Only physically exited failures can retire")
            managed["retired"][task_id] = {"node_id": name, "attempts": state["attempts"]}
        managed.update(plan=proposed, assignments=assigned, tasks=next_tasks)
        managed["history"].append({"plan_digest": proposed["plan_digest"], "request_id": request_id,
                                   "reason": proposed["change_reason"]})
        metadata = {**run["metadata"], METADATA_KEY: managed}
        with store._connect(write=True) as conn:
            conn.execute("UPDATE runs SET metadata_json = ?, updated_at = ? WHERE run_id = ?",
                         (json.dumps(metadata, sort_keys=True), utc_now_iso(), run_id))
        projection = observe_workflow(store, run_id)
        return {"run_id": run_id, "plan_digest": proposed["plan_digest"], "tasks": task_ids,
                "state_digest": projection["state_digest"], "dispatches_started": 0}

    result, replayed = store.execute_idempotent(request_id, "workflow.reconcile", payload, apply)
    return {**result, "replayed": replayed}


def watch_workflow(store: MaoStore, run_id: str, *, max_polls: int, interval_seconds: int) -> dict:
    integer(max_polls, "max_polls", 1, 100)
    integer(interval_seconds, "interval_seconds", 1, 60)
    events, previous = [], None
    for poll in range(max_polls):
        event = advance_workflow(store, run_id)
        current = (event["state_digest"], event["final_acceptance"])
        if current != previous:
            events.append({key: event[key] for key in (
                "state_digest", "snapshot", "advice", "run_status", "final_acceptance", "attention",
            )})
            previous = current
        if event["advice"]["status"] != "waiting":
            return {"events": events, "stopped": "attention_required", "dispatches_started": 0}
        if poll + 1 < max_polls:
            time.sleep(interval_seconds)
    return {"events": events, "stopped": "poll_limit", "dispatches_started": 0}
