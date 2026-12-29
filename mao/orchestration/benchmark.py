"""Explicit, resumable comparisons with equal caps and a separate outcome auditor."""

from __future__ import annotations

from collections import Counter
from pathlib import Path
import statistics
import time

from mao import registry
from mao.contracts import _coordinator_only
from mao.db import MaoStore
from mao.errors import MaoError
from mao.evidence import _p90
from mao.orchestration import metering
from mao.orchestration.evaluation import paired_interval
from mao.orchestration.automation import run_workflow, validate_policy
from mao.orchestration.automation_io import Journal, atomic_json, read_json, read_text, session_lock
from mao.orchestration.live import observe_workflow
from mao.orchestration.schema import clone, digest, fields, identifier, integer, require, strings, text, validate_contract
from mao.routing_data import validate_site


def _arm_policy(policy, arm):
    routing = policy["routing"]
    if "unit_id" in arm:
        require(arm["planning"] == {"mode": "fixed", "template": "solo"},
                "A pinned baseline requires fixed solo planning")
        require(arm["unit_id"] in routing["units"], "Pinned baseline unit must be approved")
        routing = {**routing, "units": [arm["unit_id"]]}
    if "strategy" in arm:
        routing = {**routing, "strategy": arm["strategy"]}
    return {**policy, "planning": arm["planning"], "routing": routing}


def validate_suite(suite: dict) -> dict:
    fields(suite, ("schema_version", "site", "cases", "arms", "repetitions", "max_runs", "auditor"))
    integer(suite["schema_version"], "schema_version", 1, 1)
    integer(suite["repetitions"], "repetitions", 1, 5)
    integer(suite["max_runs"], "max_runs", 1, 40)
    site = validate_site(suite["site"])
    require(isinstance(suite["cases"], list) and 1 <= len(suite["cases"]) <= 8, "Require 1..8 benchmark cases")
    require(isinstance(suite["arms"], list) and 2 <= len(suite["arms"]) <= 5, "Require 2..5 benchmark arms")
    require(len(suite["cases"]) * len(suite["arms"]) * suite["repetitions"] == suite["max_runs"],
            "max_runs must equal the entire case × arm × repetition matrix")
    auditor = suite["auditor"]
    fields(auditor, ("command", "pool_id", "principal_id", "timeout_sec"), ("mode",))
    require(auditor.get("mode", "diagnostic") in ("diagnostic", "blind_report"), "Unknown auditor mode")
    strings(auditor["command"], "auditor command", minimum=1)
    require(Path(auditor["command"][0]).is_absolute(), "Auditor executable must be absolute")
    identifier(auditor["pool_id"], "auditor pool")
    identifier(auditor["principal_id"], "auditor principal")
    integer(auditor["timeout_sec"], "auditor timeout", 1, 3600)
    require(auditor["pool_id"] in site["pool"], "Auditor pool is not in the approved site")
    require(auditor["principal_id"] not in {unit["principal_id"] for unit in site["unit"].values()},
            "Benchmark auditor must be distinct from every worker principal")
    case_ids, arm_ids = set(), set()
    for arm in suite["arms"]:
        fields(arm, ("id", "planning"), ("strategy", "unit_id"))
        if "unit_id" in arm:
            identifier(arm["unit_id"], "baseline unit")
            unit = site["unit"].get(arm["unit_id"])
            require(unit and len(unit.get("effort_tiers", ["default"])) == 1,
                    "Pinned baseline requires one registered effort")
        identifier(arm["id"], "arm id")
        require(arm["id"] not in arm_ids, "Duplicate benchmark arm")
        arm_ids.add(arm["id"])
    for case in suite["cases"]:
        fields(case, ("id", "contract", "policy"))
        identifier(case["id"], "case id")
        require(case["id"] not in case_ids, "Duplicate benchmark case")
        case_ids.add(case["id"])
        contract = validate_contract(case["contract"])
        policy = validate_policy(case["policy"], contract)
        if auditor.get("mode") == "blind_report":
            require("workspace" not in policy, "Blind audit is only for report workflows")
        require(set(policy["routing"]["units"]) <= site["unit"].keys(), "Case references an unapproved routing unit")
        require(policy["verifier"]["principal_id"] != auditor["principal_id"]
                and policy["verifier"]["command"] != auditor["command"],
                "Use a separate auditor, not the workflow's verifier command or principal")
        require(all(policy[purpose]["pool_id"] in site["pool"] for purpose in ("planner", "verifier")),
                "Case command pools must exist in the approved site")
        for arm in suite["arms"]:
            validate_policy(_arm_policy(policy, arm), contract)
    return clone(suite)


def _audit_subject(store: MaoStore, contract: dict, result: dict) -> dict:
    run_id = result.get("run_id")
    observed = observe_workflow(store, run_id) if run_id else None
    tasks = store.list_tasks(run_id) if run_id else []
    outputs = {}
    for task in tasks:
        entry = {key: task[key] for key in ("brief_path", "result_file", "status")}
        for key in ("brief_path", "result_file"):
            try:
                entry[key + "_digest"] = digest(read_text(Path(task[key])))
            except (MaoError, OSError) as error:
                entry[key + "_error"] = getattr(error, "code", type(error).__name__)
        outputs[task["task_id"]] = entry
    subject = {
        "contract": contract, "controller_status": result["status"], "observation": observed,
        "task_outputs": outputs,
        "source_delivery": result.get("source_delivery"),
    }
    return {"phase": "benchmark_audit", "subject_digest": digest(subject), **subject}


def _blind_report(store: MaoStore, subject: dict) -> dict:
    observed = subject["observation"]
    require(observed is not None, "No workflow report to audit")
    if observed["plan"].get("template") == "solo":
        require(len(observed["plan"]["nodes"]) == 1, "Blind solo audit requires one report producer")
        name = observed["plan"]["nodes"][0]["id"]
    else:
        reviewer = next(node for node in observed["plan"]["nodes"] if node["role"] == "reviewer")
        parents = reviewer["depends_on"]
        require(len(parents) == 1, "Blind audit requires one final report producer")
        name = parents[0]
    require(observed["snapshot"]["nodes"][name]["status"] == "accepted", "No accepted final report to audit")
    detail = observed["details"][name]
    store.verify_settled_outcome(detail["dispatch_id"])
    report = read_json(Path(subject["task_outputs"][detail["task_id"]]["result_file"]))
    require(isinstance(report, dict) and isinstance(report.get("summary"), str),
            "Final report is missing its summary payload")
    payload = {"acceptance": subject["contract"]["acceptance"], "report": report["summary"]}
    return {"phase": "benchmark_blind_report", "subject_digest": digest(payload), **payload}


def _validate_audit(response: dict, request: dict) -> None:
    fields(response, ("subject_digest", "verdict", "evidence"))
    require(response["subject_digest"] == request["subject_digest"], "Auditor response is for another trial")
    require(response["verdict"] in ("pass", "fail", "unverified"), "Unknown audit verdict")
    text(response["evidence"], "independent audit evidence", 16000)


def _measure(store: MaoStore, result: dict, auditor: dict, directory: Path, identity: dict) -> dict:
    subject = _audit_subject(store, identity["contract"], result)
    acceptance = result.get("final_acceptance", "pass" if result["status"] == "completed" else "unverified")
    journal = Journal(directory, {"trial_identity": digest(identity), "wave_id": "audit-" + digest(identity)[:24]})
    audit, audit_error = None, None
    try:
        request = _blind_report(store, subject) if auditor.get("mode") == "blind_report" else subject
        audit = journal.command(store, "auditor", {**auditor, "max_calls": 1}, request,
                                identity=subject if request is not subject else None)
        _validate_audit(audit, request)
        require(_audit_subject(store, identity["contract"], result)["subject_digest"] == subject["subject_digest"],
                "Trial state changed during auditing")
        if acceptance == "pass":
            for detail in subject["observation"]["details"].values():
                store.verify_settled_outcome(detail["dispatch_id"])
    except (MaoError, OSError) as error:
        audit = None
        audit_error = {"code": getattr(error, "code", "os_error"), "message": str(error)}
    dispatches = store.list_dispatches(run_id=result["run_id"]) if result.get("run_id") else []
    observation = subject["observation"]
    return {
        "controller_status": result["status"], "run_status": result.get("run_status"),
        "final_acceptance": acceptance, "audit": audit, "audit_error": audit_error,
        "worker_attempts": len(dispatches), "command_calls": result.get("command_calls", {"planner": 0, "verifier": 0}),
        "audit_calls": len(journal.data["commands"]),
        "runtime_recoveries": len(result.get("runtime_recoveries", [])),
        "revisions": observation["plan"]["revision"] if observation else 0,
        "retired_attempts": sum(item["attempts"] for item in observation["plan"]["retired"]) if observation else 0,
        "rejected_attempts": sum(event["kind"] == "rejected" for event in result.get("events", [])),
        "attention_events": sum(event["kind"] == "attention" for event in result.get("events", [])),
        "model_usage": result.get("model_usage", []), "worker_usage": result.get("worker_usage", []),
        "measurement_subject": subject["subject_digest"],
    }


def summarize(rows: list[dict], arms: list[dict]) -> dict:
    results = {}
    for arm in arms:
        cells = [row for row in rows if row["arm"] == arm["id"]]
        completed = [row for row in cells if (row.get("run_status") or row["controller_status"]) == "completed"]
        accepted = [row for row in cells if row.get("final_acceptance", "pass" if row["controller_status"] ==
                                                     "completed" else "unverified") == "pass"]
        audited = [row for row in cells if row["audit"] and row["audit"]["verdict"] != "unverified"]
        false_accepts = [row for row in accepted if row["audit"] and row["audit"]["verdict"] == "fail"]
        unknown_accepts = [row for row in accepted if not row["audit"] or row["audit"]["verdict"] == "unverified"]
        correct = [row for row in accepted if row["audit"] and row["audit"]["verdict"] == "pass"]
        elapsed = [row["elapsed_seconds"] for row in cells if row["elapsed_seconds"] is not None]
        usage = [item for row in cells for item in row["model_usage"]]
        reported = [item for item in usage if item.get("reported") is True]
        attempts = sum(row["worker_attempts"] for row in cells)
        worker_reports = [item for row in cells for item in row.get("worker_usage", []) if item.get("reported") is True]
        costs = [row["cost"]["estimated_total"] for row in cells if row.get("cost", {}).get("estimated_total") is not None]
        total = sum(costs) if costs and len(costs) == len(cells) else None
        results[arm["id"]] = {
            "trials": len(cells), "controller_completed": len(completed), "controller_accepted": len(accepted),
            "independently_confirmed": len(correct),
            "audited_trials": len(audited), "false_acceptances": len(false_accepts),
            "completed_but_unaudited": len(unknown_accepts),
            "independently_confirmed_rate": len(correct) / len(cells) if cells else None,
            "false_acceptance_rate_of_decisively_audited_completions": (
                len(false_accepts) / (len(false_accepts) + len(correct)) if false_accepts or correct else None
            ),
            "first_pass_confirmed": sum(row["revisions"] == 1 and row["rejected_attempts"] == 0 for row in correct),
            "worker_attempts": attempts,
            "planner_calls": sum(row["command_calls"]["planner"] for row in cells),
            "verifier_calls": sum(row["command_calls"]["verifier"] for row in cells),
            "audit_calls": sum(row["audit_calls"] for row in cells),
            "attention_events": sum(row["attention_events"] for row in cells),
            "actual_human_interventions": None,
            "median_elapsed_seconds": statistics.median(elapsed) if elapsed else None,
            "p90_elapsed_seconds": _p90(elapsed),
            "unresolved_audits": len(cells) - len(audited), "priced_trials": len(costs),
            "estimated_total_usd": total,
            "estimated_usd_per_confirmation": total / len(correct) if total is not None and correct else None,
            "elapsed_known_trials": len(elapsed), "statuses": dict(Counter(row["controller_status"] for row in cells)),
            "provider_reported_planner_input_tokens": sum(
                item.get("total_input_tokens", item["input_tokens"]) for item in reported) if reported else None,
            "provider_reported_planner_output_tokens": sum(item["output_tokens"] for item in reported) if reported else None,
            "planner_usage_reports": len(reported),
            "worker_usage_reports": len(worker_reports),
            "worker_usage_unreported_attempts": attempts - len(worker_reports),
            "worker_usage": ({key: sum(item[key] for item in worker_reports)
                              for key in ("input_tokens", "output_tokens")} if worker_reports else None),
            "billed_cost": None,
        }
    return results


def paired_comparisons(rows, arms):
    """Pair by case and repetition. Repetitions of a case share one bootstrap unit."""
    def confirmed(row):
        acceptance = row.get("final_acceptance", "pass" if row["controller_status"] == "completed" else "unverified")
        return int(acceptance == "pass" and (row["audit"] or {}).get("verdict") == "pass")

    baseline = arms[0]["id"]
    reference = {(r["case"], r["trial"]): r for r in rows if r["arm"] == baseline}
    comparisons = []
    for arm in arms[1:]:
        gains = {}
        costs = []
        for row in rows:
            if row["arm"] != arm["id"]:
                continue
            other = reference[row["case"], row["trial"]]
            gains.setdefault(row["case"], []).append(confirmed(row) - confirmed(other))
            a, b = (r.get("cost", {}).get("estimated_total") for r in (row, other))
            if a is not None and b is not None:
                costs.append(a - b)
        means = [statistics.mean(items) for items in gains.values()]
        comparisons.append({"baseline": baseline, "candidate": arm["id"], "cases": len(gains),
                            "pairs": len(reference), "confirmation_rate_delta": statistics.mean(means),
                            "case_bootstrap_interval_95": paired_interval(means, minimum=5),
                            "priced_pairs": len(costs),
                            "mean_usd_delta": statistics.mean(costs) if len(costs) == len(reference) else None})
    return comparisons


def run_benchmark(suite: dict, directory: Path, *, execute: bool) -> dict:
    _coordinator_only("Benchmarks require the coordinator")
    suite = validate_suite(suite)
    require(execute is True, "Use --execute to approve every trial and its independent auditor")
    directory = directory.expanduser().absolute()
    with session_lock(directory):
        path = directory / "benchmark.json"
        identity = {"suite_digest": digest(suite), "output_dir": str(directory)}
        if path.exists():
            ledger = read_json(path, max_bytes=16 * 1024 * 1024)
            require(ledger["identity"] == identity, "Benchmark suite or location changed; do not mix runs")
        else:
            ledger = {"identity": identity, "cells": {}}
            atomic_json(path, ledger)
        rows = []
        for trial in range(suite["repetitions"]):
            arms = suite["arms"][trial % len(suite["arms"]):] + suite["arms"][:trial % len(suite["arms"])]
            for case in suite["cases"]:
                for arm in arms:
                    key = digest({"case": case["id"], "arm": arm["id"], "trial": trial})[:24]
                    cell = ledger["cells"].setdefault(key, {"status": "pending", "elapsed_seconds": 0.0})
                    cell_dir = directory / key
                    cell_dir.mkdir(exist_ok=True)
                    require(not cell_dir.is_symlink(), "Benchmark trial directory cannot be a symlink")
                    if cell["status"] == "finished":
                        row = read_json(cell_dir / "measurement.json")
                        require(digest(row) == cell["measurement_digest"], "Benchmark measurement changed")
                        rows.append(row)
                        continue
                    store = MaoStore(cell_dir / "state")
                    registry.import_site(store, suite["site"])
                    if cell["status"] == "running":
                        cell["elapsed_seconds"] = None
                    policy = _arm_policy(case["policy"], arm)
                    if cell["status"] not in ("measuring",):
                        cell["status"] = "running"
                        atomic_json(path, ledger)
                        started = time.monotonic()
                        try:
                            result = run_workflow(store.state_dir, case["contract"], policy,
                                                  cell_dir / "session", execute=True)
                        except MaoError as error:
                            result = {"status": "needs_attention", "error": {"code": error.code, "message": error.message}}
                        if cell["elapsed_seconds"] is not None:
                            cell["elapsed_seconds"] += time.monotonic() - started
                        atomic_json(cell_dir / "result.json", result)
                        cell["result_digest"] = digest(result)
                        workers = store.list_workers()
                        live = any(worker["status"] in ("starting", "running", "stalled") or worker["termination_pending"]
                                   or not worker["exit_confirmed_at"] for worker in workers)
                        if result["status"] in ("poll_limit", "needs_approval") or live:
                            cell["status"] = "waiting"
                            atomic_json(path, ledger)
                            return {"status": "waiting", "trial": key, "session": str(cell_dir / "session"),
                                    "state_dir": str(store.state_dir),
                                    "revision_approval": result.get("revision_approval"),
                                    "reason": ("Resolve the gate, then resume the exact suite"
                                               if result["status"] == "needs_approval" else
                                               "Resume the exact suite; do not restart or audit live workers")}
                        cell["status"] = "measuring"
                        atomic_json(path, ledger)
                    else:
                        result = read_json(cell_dir / "result.json")
                        require(digest(result) == cell["result_digest"], "Recorded trial result changed")
                    audit_dir = cell_dir / "audit"
                    audit_dir.mkdir(exist_ok=True)
                    require(not audit_dir.is_symlink(), "Auditor journal cannot be a symlink")
                    row = {
                        "case": case["id"], "arm": arm["id"], "trial": trial,
                        "contract_digest": digest(case["contract"]),
                        "strategy": policy["routing"].get("strategy", "quality"),
                        "decisions": result.get("decisions", []),
                        "policy_comparison_digest": digest({name: value for name, value in case["policy"].items()
                                                            if name != "planning"}),
                        "elapsed_seconds": cell["elapsed_seconds"], "run_id": result.get("run_id"),
                        "result_path": str(cell_dir / "result.json"),
                        **_measure(store, result, suite["auditor"], audit_dir,
                                   {"suite": identity, "cell": key, "contract": case["contract"]}),
                    }
                    if "pricing" in policy and "cost" in result:
                        calls = {**row["command_calls"], "auditor": row["audit_calls"]}
                        row["cost"] = metering.estimate(policy["pricing"], row["worker_usage"],
                                                        row["model_usage"], calls, row["worker_attempts"])
                    atomic_json(cell_dir / "measurement.json", row)
                    cell.update(status="finished", measurement_digest=digest(row))
                    atomic_json(path, ledger)
                    rows.append(row)
        report = {
            "status": "finished", "suite_digest": identity["suite_digest"], "matched_limits": True,
            "observed_spend_equal": False, "max_runs": suite["max_runs"], "rows": rows,
            "by_arm": summarize(rows, suite["arms"]),
            "paired": paired_comparisons(rows, suite["arms"]),
            "limits": {
                "not_a_quality_claim": "Results depend on the tasks, providers and independently trusted auditor.",
                "budget": "Equal configured call/concurrency/context/time limits, not equal tokens or dollar spending.",
                "audit": "Unverified or failed audits are retained as unknown; false acceptance needs an audit failure.",
                "history": "This is a recorded experiment, not a fresh readback when reopened.",
                "baseline": "Fixed direct retains contract/context/acceptance controls; it is not a raw no-context baseline.",
            },
        }
        atomic_json(directory / "report.json", report)
        return report
