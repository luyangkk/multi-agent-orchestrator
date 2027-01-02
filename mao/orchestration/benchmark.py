"""Explicit, resumable comparisons with equal caps and a separate outcome auditor."""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import statistics
import time

from mao import registry
from mao.contracts import _coordinator_only
from mao.db import MaoStore
from mao.errors import MaoError, ValidationError
from mao.evidence import _p90
from mao.orchestration import learning, metering
from mao.orchestration.automation import run_workflow, validate_policy
from mao.orchestration.automation_io import Journal, atomic_json, read_json, read_text, session_lock
from mao.orchestration.evaluation import paired_interval
from mao.orchestration.fallback import project_trial, summarize_fallback
from mao.orchestration.live import observe_workflow
from mao.orchestration.schema import clone, digest, fields, identifier, integer, require, strings, text, validate_contract
from mao.routing_data import timestamp, validate_site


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


def _first_attempt(store, observed, dispatches, result):
    """Freeze the controller's evidence before running the held-out audit."""
    record = {"version": 1, "dispatch_id": None, "target": None, "cli_version": None,
              "outcome": "unknown", "reason": "not_dispatched"}
    if not dispatches:
        return record
    dispatch = dispatches[0]
    if len(dispatches) != 1 or dispatch["attempt"] != 1 or dispatch["retry_of"] is not None:
        return {**record, "reason": "multiple_attempts"}
    dispatch_id = dispatch["dispatch_id"]
    record["dispatch_id"] = dispatch_id
    worker = dispatch["worker"]
    if not worker:
        return {**record, "reason": "no_worker"}
    record["target"] = {"adapter": worker["adapter"], "model": worker["model"],
                        "effort": worker["effort"] or "default"}
    usage = next((item for item in result["worker_usage"] if item["dispatch_id"] == dispatch_id), {})
    record["cli_version"] = usage.get("cli_version")
    plan = observed["plan"]
    if plan["revision"] != 1 or plan["template"] != "solo" or result.get("runtime_recoveries"):
        return {**record, "reason": "revised"}
    node = plan["nodes"][0]["id"]
    require(observed["details"][node].get("dispatch_id") == dispatch_id, "Solo dispatch changed")
    state = observed["snapshot"]["nodes"][node]
    failure = state.get("failure_class")
    if failure in ("QUOTA", "INFRA", "TRUNCATION", "CONTRACT_VIOLATION"):
        return {**record, "reason": failure.lower()}
    # A trial has its own database. Include the entire attempt even after a
    # delayed resume. The later replay never consults a moving history window.
    start = timestamp(dispatch["created_at"]).replace(microsecond=0)
    with store._connect() as conn:
        for row, sample in learning.eligible_samples(conn, start, datetime.now(timezone.utc), Counter()):
            if row["run_id"] != result["run_id"] or row["dispatch_id"] != dispatch_id:
                continue
            record["cli_version"] = sample.get("cli_version", record["cli_version"])
            if (sample["passed"] and state["status"] == "accepted"
                    and observed["final_acceptance"] == result["final_acceptance"] == "pass"):
                return {**record, "outcome": "accepted", "reason": "verified_pass"}
            if not sample["passed"] and state["status"] == "failed" and failure == "QUALITY":
                return {**record, "outcome": "verified_fail", "reason": "verified_fail"}
    return {**record, "reason": "unverified"}


def _measure(store: MaoStore, result: dict, auditor: dict, directory: Path, identity: dict,
             *, capture_first=False) -> dict:
    subject = _audit_subject(store, identity["contract"], result)
    observation = subject["observation"]
    dispatches = store.list_dispatches(run_id=result["run_id"]) if result.get("run_id") else []
    extra = {}
    if capture_first:
        extra = {"suite_digest": identity["suite"]["suite_digest"],
                 "first_attempt": _first_attempt(store, observation, dispatches, result),
                 "workflow_usd": result.get("cost", {}).get("estimated_total")}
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
    return {
        **extra,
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


def _cell_key(case, arm, trial):
    return digest({"case": case["id"], "arm": arm["id"], "trial": trial})[:24]


def _comparison_digest(policy):
    return digest({name: value for name, value in policy.items() if name != "planning"})


def _read_ledger(path, identity):
    try:
        ledger = read_json(path, max_bytes=16 * 1024 * 1024)
    except OSError as error:
        raise ValidationError("Cannot read the original benchmark.json ledger") from error
    require(isinstance(ledger, dict) and ledger.get("identity") == identity,
            "Benchmark suite or location changed; do not mix runs")
    require(isinstance(ledger.get("cells"), dict), "Invalid benchmark ledger")
    return ledger


def _read_measurement(directory, cell):
    require(not directory.is_symlink(), "Benchmark trial directory cannot be a symlink")
    try:
        row = read_json(directory / "measurement.json")
    except OSError as error:
        raise ValidationError("Missing or unreadable benchmark measurement.json") from error
    require(isinstance(row, dict) and digest(row) == cell.get("measurement_digest"),
            "Benchmark measurement changed")
    return row


def _replay_targets(suite, primary, fallback):
    arms = {arm["id"]: arm for arm in suite["arms"]}
    require(primary != fallback and primary in arms and fallback in arms, "Select two distinct benchmark arms")
    site = validate_site(suite["site"])
    targets = {}
    for name in (primary, fallback):
        # validate_suite already limits pinned arms to fixed solo with one effort.
        require("unit_id" in arms[name], "Fallback replay requires two pinned fixed solo arms")
        unit = site["unit"][arms[name]["unit_id"]]
        profile = site["profile"][unit["profile_id"]]
        targets[name] = {"adapter": profile["harness"], "model": profile["model"],
                         "effort": unit.get("effort_tiers", ["default"])[0]}
    require(targets[primary] != targets[fallback], "Fallback replay requires distinct model or effort targets")
    for case in suite["cases"]:
        policy = case["policy"]
        require("workspace" not in policy and "recovery" not in policy,
                "Fallback replay requires report workflows without recovery")
        require(policy["routing"].get("record_evidence") is True, "Fallback replay requires routing.record_evidence")
    return targets


def replay_fallback(suite: dict, directory: Path, primary: str, fallback: str) -> dict:
    """Read the sealed matrix directly. Never enter the execution or resume path."""
    _coordinator_only("Benchmark replay requires the coordinator")
    suite = validate_suite(suite)
    targets = _replay_targets(suite, primary, fallback)
    directory = directory.expanduser().absolute()
    require(directory.is_dir() and not directory.is_symlink(), "Expected an existing benchmark directory")
    identity = {"suite_digest": digest(suite), "output_dir": str(directory)}
    cells = _read_ledger(directory / "benchmark.json", identity)["cells"]
    require(len(cells) == suite["max_runs"], "Expected the complete benchmark matrix")
    pairs = []
    runs, dispatches = set(), set()
    for case in suite["cases"]:
        contract_digest = digest(case["contract"])
        policy_digest = _comparison_digest(case["policy"])
        for trial in range(suite["repetitions"]):
            sides, plans = {}, set()
            for arm in suite["arms"]:
                name = arm["id"]
                key = _cell_key(case, arm, trial)
                cell = cells.get(key)
                require(isinstance(cell, dict) and cell.get("status") == "finished",
                        "Fallback replay requires a finished benchmark matrix")
                row = _read_measurement(directory / key, cell)
                strategy = arm.get("strategy", case["policy"]["routing"].get("strategy", "quality"))
                require(row.get("case") == case["id"] and row.get("arm") == name and row.get("strategy") == strategy
                        and type(row.get("trial")) is int and row["trial"] == trial
                        and row.get("contract_digest") == contract_digest
                        and row.get("policy_comparison_digest") == policy_digest,
                        "Benchmark measurement belongs to a different trial or policy")
                if name not in targets:
                    continue
                require("first_attempt" in row and "workflow_usd" in row,
                        "Measurement lacks first-attempt evidence. Legacy trials cannot be replayed")
                require(row.get("suite_digest") == identity["suite_digest"], "Benchmark measurement suite changed")
                sides[name] = project_trial(row, arm["unit_id"], targets[name])
                if row["run_id"] is not None:
                    require(row["run_id"] not in runs, "Repeated benchmark run")
                    runs.add(row["run_id"])
                    plans.add(row["decisions"][0]["plan_digest"])
                dispatch = row["first_attempt"]["dispatch_id"]
                if dispatch is not None:
                    require(dispatch not in dispatches, "Repeated benchmark dispatch")
                    dispatches.add(dispatch)
            require(len(plans) <= 1, "Paired trials used different plans")
            pairs.append({"case": case["id"], "trial": trial, "A": sides[primary], "B": sides[fallback]})
    return {"suite_digest": identity["suite_digest"], "primary": primary, "fallback": fallback,
            **summarize_fallback(pairs)}


def run_benchmark(suite: dict, directory: Path, *, execute: bool) -> dict:
    _coordinator_only("Benchmarks require the coordinator")
    suite = validate_suite(suite)
    require(execute is True, "Use --replay-fallback A B to read a finished pair or --execute to approve every trial "
                             "and its independent auditor")
    directory = directory.expanduser().absolute()
    with session_lock(directory):
        path = directory / "benchmark.json"
        identity = {"suite_digest": digest(suite), "output_dir": str(directory)}
        if path.exists():
            ledger = _read_ledger(path, identity)
        else:
            ledger = {"identity": identity, "cells": {}}
            atomic_json(path, ledger)
        rows = []
        for trial in range(suite["repetitions"]):
            arms = suite["arms"][trial % len(suite["arms"]):] + suite["arms"][:trial % len(suite["arms"])]
            for case in suite["cases"]:
                for arm in arms:
                    key = _cell_key(case, arm, trial)
                    cell = ledger["cells"].setdefault(key, {"status": "pending", "elapsed_seconds": 0.0})
                    cell_dir = directory / key
                    cell_dir.mkdir(exist_ok=True)
                    require(not cell_dir.is_symlink(), "Benchmark trial directory cannot be a symlink")
                    if cell["status"] == "finished":
                        rows.append(_read_measurement(cell_dir, cell))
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
                    capture_first = ("unit_id" in arm and policy["routing"].get("record_evidence")
                                     and "workspace" not in policy and "recovery" not in policy)
                    row = {
                        "case": case["id"], "arm": arm["id"], "trial": trial,
                        "contract_digest": digest(case["contract"]),
                        "strategy": policy["routing"].get("strategy", "quality"),
                        "decisions": result.get("decisions", []),
                        "policy_comparison_digest": _comparison_digest(case["policy"]),
                        "elapsed_seconds": cell["elapsed_seconds"], "run_id": result.get("run_id"),
                        "result_path": str(cell_dir / "result.json"),
                        **_measure(store, result, suite["auditor"], audit_dir,
                                   {"suite": identity, "cell": key, "contract": case["contract"]},
                                   capture_first=capture_first),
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
