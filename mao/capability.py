"""Paired, bounded capability trials using managed workers and independent exact grading."""

from __future__ import annotations

from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
from pathlib import Path

from mao import outcome, registry
from mao.capability_cases import CASES, SUITE_DIGEST, VERSION, brief, engineering_cases
from mao.db import MaoStore
from mao.errors import BlockedError, MaoError, NotFoundError, ValidationError
from mao.evidence import DEFAULT_WINDOW_DAYS, _p90
from mao.failures import classify_failure
from mao.models import _coordinator_only
from mao.orchestration.automation_io import atomic_json, atomic_text, read_text, session_lock, worker_usage
from mao.orchestration.routing import EFFORTS
from mao.orchestration.schema import canonical, digest, fields, identifier, integer, require, strings
from mao.preflight import preflight
from mao.routing_data import timestamp, validate_model, validate_site
from mao.selector import beta_lower, validate_evidence
from mao.task_profiles import render_profile
from mao.worker import WorkerManager


REVIEWER = "capability-exact-json-v1"
# In agy's headless mode a shell invocation can be auto-denied even for a
# simple file read. Give guidance before the first tool choice, without grants.
PROMPT_PREFIXES = {
    "agy": "Use built-in file reading and editing tools only. Do not invoke shell commands.",
}


def _catalog(suite):
    if "engineering_seed" not in suite:
        return CASES, SUITE_DIGEST
    seed = integer(suite["engineering_seed"], "engineering_seed", 0, 2**31 - 1)
    cases = engineering_cases(seed)
    return cases, digest(["engineering-v1", seed, cases, [brief(c) for c in cases.values()]])


def make_suite(agents, cases, repetitions, timeout, *, pinned=(), seed=None, pools=None, meter=False):
    targets = [{"unit_id": agent, "adapter": agent, "effort": "default"} for agent in agents]
    targets.extend({"unit_id": unit, "adapter": adapter, "model": model, "effort": effort}
                   for unit, adapter, model, effort in pinned)
    suite = {"version": VERSION, "suite_digest": SUITE_DIGEST, "targets": targets,
             "cases": cases, "repetitions": repetitions, "timeout_sec": timeout,
             "max_calls": len(targets) * len(cases) * repetitions}
    if seed is not None:
        require(not cases, "Select an engineering seed or individual smoke cases")
        suite["engineering_seed"] = seed
        tasks, suite["suite_digest"] = _catalog(suite)
        suite.update(cases=list(tasks), max_calls=len(tasks) * len(targets) * repetitions)
    if pools:
        suite["pools"] = pools
    if meter:
        suite["meter"] = True
    validate_suite(suite)
    return suite


def validate_suite(suite):
    fields(suite, ("version", "suite_digest", "targets", "cases", "repetitions", "timeout_sec", "max_calls"),
           ("engineering_seed", "pools", "meter"))
    catalog, expected = _catalog(suite)
    require(type(suite.get("meter", False)) is bool, "meter must be boolean")
    require(suite["version"] == VERSION and suite["suite_digest"] == expected,
            "Capability cases differ from the requested suite")
    cases = strings(suite["cases"], "cases", minimum=1)
    require(set(cases) <= catalog.keys(), "Unknown capability case")
    targets = suite["targets"]
    require(isinstance(targets, list) and 1 <= len(targets) <= 8, "Select 1..8 targets")
    integer(suite["repetitions"], "repetitions", 1, 5)
    integer(suite["timeout_sec"], "timeout_sec", 1, 1800)
    integer(suite["max_calls"], "max_calls", 1, 240)
    require(suite["max_calls"] == len(cases) * len(targets) * suite["repetitions"],
            "max_calls must equal the complete trial matrix")
    seen = set()
    profiles = {}
    for target in targets:
        fields(target, ("unit_id", "adapter", "effort"), ("model",))
        unit = identifier(target["unit_id"], "unit_id")
        adapter = identifier(target["adapter"], "adapter")
        require(adapter in EFFORTS, "Expected a managed local adapter")
        effort = target["effort"]
        require(effort == "default" or effort in EFFORTS[adapter], "Unsupported adapter effort")
        if "model" in target:
            require(isinstance(target["model"], str) and len(target["model"]) <= 128, "Invalid model")
            validate_model(adapter, target["model"])
        require((unit, effort) not in seen, "Duplicate unit and effort")
        seen.add((unit, effort))
        profile = adapter, target.get("model")
        require(profiles.setdefault(unit, profile) == profile, "Each unit must have one adapter and model")

    if "pools" in suite:
        pools = suite["pools"]
        require(isinstance(pools, dict) and bool(pools), "Expected nonempty trial pools")
        assigned = set()
        total = 0
        for name, spec in pools.items():
            identifier(name, "pool id")
            fields(spec, ("lanes", "units"))
            total += integer(spec["lanes"], "lanes", 1, 8)
            units = strings(spec["units"], "units", minimum=1)
            require(not assigned.intersection(units), "A target must use exactly one trial pool")
            assigned.update(units)
        require(assigned == profiles.keys() and total <= 8, "Cover each target with at most eight total lanes")


def _trials(suite):
    targets = suite["targets"]
    for trial in range(suite["repetitions"]):
        for offset, case_id in enumerate(suite["cases"]):
            start = (trial + offset) % len(targets)
            for target in targets[start:] + targets[:start]:
                key = digest([case_id, target, trial])[:24]
                yield {"dispatch_id": "eval-" + key, "case_id": case_id, "trial": trial, **target}


def _launch(store, manager, directory, cell, binary, timeout, task, meter):
    key = cell["dispatch_id"]
    root = directory / key
    prompt = brief(task)

    def prepare():
        root.mkdir(mode=0o700, exist_ok=True)
        require(not root.is_symlink(), "Trial directory cannot be a symlink")
        # A crash before the preparation transaction commits can leave just the brief.
        if not any(root.iterdir()):
            atomic_text(root / "TASK.md", prompt)
        else:
            require({path.name for path in root.iterdir()} == {"TASK.md"} and read_text(root / "TASK.md") == prompt,
                    "Unexpected files in trial directory")
        store.create_run("capability", run_id=key)
        store.create_task(key, "answer", str(root / "TASK.md"), task_id=key, task_dir=str(root),
                          result_file=str(root / "answer.json"))
        store.set_task_spec(key, render_profile("report", key))
        store.register_workspace(key, "task_dir", str(root))
        return {"brief": digest(prompt)}

    store.execute_idempotent("prepare-" + key, "capability.prepare", cell, prepare)
    require(not root.is_symlink() and read_text(root / "TASK.md") == prompt
            and {path.name for path in root.iterdir()} == {"TASK.md"}, "Trial workspace changed before launch")
    manager.start_worker(key, adapter=cell["adapter"], binary=binary, model=cell.get("model"),
                         effort=None if cell["effort"] == "default" else cell["effort"],
                         prompt_prefix=PROMPT_PREFIXES.get(cell["adapter"]),
                         dispatch_id=key, workspace_id=key, protocol_mode="minimal", timeout_sec=timeout,
                         stall_timeout_sec=timeout, wait=False, structured_usage=meter)


def _evaluate(store, cell, worker, task):
    key = cell["dispatch_id"]
    result = Path(worker["result_file"])
    if worker["exit_code"] != 0 or worker["termination_reason"] != "normal_exit" or not result.is_file():
        failure = classify_failure("", termination_reason=worker["termination_reason"],
                                   missing_receipt=True, log_file=worker["log_file"])
        reason = failure[0]
        if worker["exit_code"] and failure[1] == "missing_receipt":
            reason = "nonzero_exit"
        return "unverified", reason, None
    if result.is_symlink() or not 0 < result.stat().st_size <= 65536:
        return "unverified", "invalid_result_file", None
    if {path.name for path in result.parent.iterdir()} != {"TASK.md", result.name}:
        return "unverified", "unexpected_workspace_changes", None
    try:
        raw = read_text(result, max_bytes=65536)
    except ValidationError:
        return "unverified", "invalid_result_file", None
    store.ingest_outcome(key)
    observed = store.collect_outcome(key)["observations"][0]
    if observed["error"]:
        return "unverified", "collection_error", None
    changes = observed["payload"]["changes"]
    if len(changes) != 1 or changes[0]["path"] != result.name or changes[0]["status"] != "A":
        return "unverified", "unexpected_workspace_changes", None
    checksum = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    require(checksum == changes[0]["after"]["sha256"], "Result changed after observation")
    subject = store.get_outcome(key)["subject_digest"]
    try:
        actual = outcome.parse_json(raw)
        passed = canonical(actual) == canonical(task["answer"])
        reason = "exact_match" if passed else "answer_mismatch"
    except ValidationError:
        passed, reason = False, "invalid_json"
    verdict = "pass" if passed else "fail"
    notes = f"{VERSION} {cell['case_id']} {reason} result={checksum}"
    store.review_outcome(key, "review", subject, REVIEWER, verdict, notes=notes)
    if passed:
        seal = store.get_outcome(key)["candidate_seal"]
        require(bool(seal), "Independent check did not produce a seal")
        store.finish_outcome_dispatch(key, seal=seal, notes=notes)
    return verdict, reason, checksum


def _settle(store, cell, worker, task, meter):
    key = cell["dispatch_id"]
    require(worker["exit_confirmed_at"] and not worker["termination_pending"], "Worker exit is pending")
    require((worker["adapter"], worker["model"], worker["effort"] or "default")
            == (cell["adapter"], cell.get("model"), cell["effort"]), "Worker configuration changed")
    verdict, reason, checksum = _evaluate(store, cell, worker, task)
    if verdict != "pass":
        dispatch = store.get_dispatch(key)
        if dispatch["status"] not in ("stopped", "failed", "circuit_broken"):
            store.reject_dispatch(key, reason=reason, actor=REVIEWER)
        store.release_workspace(key, key, dispatch["generation"])
    store.complete_run(key)
    seconds = None
    if worker["started_at"] and worker["ended_at"]:
        elapsed = timestamp(worker["ended_at"]) - timestamp(worker["started_at"])
        seconds = max(0.0, elapsed.total_seconds())
    usage = worker_usage(worker["adapter"], Path(worker["log_file"]), structured=meter)
    return {**cell, "dimension": task["dimension"], "verdict": verdict,
            "reason": reason, "result_sha256": checksum, "seconds": seconds, "usage": usage}


def _batches(suite, pending):
    pools = suite.get("pools")
    if not pools:
        for cell in pending:
            yield [cell]
        return
    membership = {unit: name for name, pool in pools.items() for unit in pool["units"]}
    while pending:
        seats = {name: spec["lanes"] for name, spec in pools.items()}
        batch, remaining = [], []
        for cell in pending:
            pool = membership[cell["unit_id"]]
            if seats[pool]:
                batch.append(cell)
                seats[pool] -= 1
            else:
                remaining.append(cell)
        yield batch
        pending = remaining


def _finish(store, manager, cell, task, meter):
    key = cell["dispatch_id"]
    result = manager.wait_worker(key)
    if result["wait_timed_out"]:
        raise BlockedError("Worker exit still pending. Resume the same capability session")
    row, _ = store.execute_idempotent("score-" + key, "capability.score", cell,
                                      lambda: _settle(store, cell, result["worker"], task, meter))
    return row


def _metrics(rows):
    verdicts = Counter(row["verdict"] for row in rows)
    first = Counter(row["verdict"] for row in rows if row["trial"] == 0)
    decisive = first["pass"] + first["fail"]
    usage = [r["usage"] for r in rows if r.get("usage", {}).get("reported")]
    return {"attempts": len(rows), "passed": verdicts["pass"], "failed": verdicts["fail"],
            "usage_reported": len(usage),
            "reported_tokens": sum(u["input_tokens"] + u["output_tokens"] for u in usage) if usage else None,
            "unverified": verdicts["unverified"], "verified_rate": verdicts["pass"] / len(rows),
            "quality_lower": beta_lower(decisive, first["pass"]) if decisive else None,
            "p90_seconds": _p90([row["seconds"] for row in rows if row["seconds"] is not None])}


def matrix(suite, rows):
    output = []
    for target in suite["targets"]:
        selected = [row for row in rows if (row["unit_id"], row["effort"]) == (target["unit_id"], target["effort"])]
        dimensions = sorted({row["dimension"] for row in selected})
        stats = {dim: _metrics([row for row in selected if row["dimension"] == dim and row["trial"] == 0])
                 for dim in dimensions}
        reliable = sum(all(row["verdict"] == "pass" for row in selected if row["case_id"] == key)
                       for key in suite["cases"])
        output.append({**target, **_metrics(selected), "all_repetitions_passed": reliable,
                       "distinct_cases": len(suite["cases"]), "first_trial_by_dimension": stats})
    return output


def _report(store):
    receipt = store.get_mutation_receipt("capability-report")
    require(receipt["method"] == "capability.report" and receipt["state"] == "completed",
            "Missing capability report")
    return receipt["response"]


def read_report(directory):
    with closing(MaoStore.open_readonly(directory / "state")) as store:
        return _report(store)


def run(suite, directory, *, execute):
    _coordinator_only("Capability evaluation requires a coordinator process")
    validate_suite(suite)
    require(execute is True, "Use --execute to approve the complete capability matrix")
    directory = directory.expanduser().absolute()
    with session_lock(directory):
        state = directory / "state"
        require(not state.is_symlink() and not (state / "state.db").is_symlink(),
                "Capability state cannot be a symlink")
        if (state / "state.db").is_file():
            with closing(MaoStore.open_readonly(state)) as previous:
                previous.get_mutation_receipt("capability-session")
        else:
            require(all(p.name == "controller.lock" for p in directory.iterdir()),
                    "Use an empty output directory or resume with intact capability state")
        with closing(MaoStore(state)) as store:
            report = _run_session(store, suite, directory)
        atomic_json(directory / "report.json", report)
        return report


def _run_session(store, suite, directory):
    identity = {"suite": suite, "directory": str(directory)}
    store.execute_idempotent("capability-session", "capability.session", identity, lambda: identity)
    try:
        return _report(store)
    except NotFoundError:
        pass

    agents = preflight(store.state_dir, refresh=True)["agents"]
    tools = {}
    for target in suite["targets"]:
        adapter = target["adapter"]
        info = agents[adapter]
        require(info["binary_found"] and info["headless_supported"], f"Unavailable headless adapter: {adapter}")
        tools[adapter] = {"path": info["path"], "version": info["version"]}
        if adapter in PROMPT_PREFIXES:
            tools[adapter]["prompt_prefix"] = PROMPT_PREFIXES[adapter]
    store.execute_idempotent("capability-tools", "capability.tools", tools, lambda: tools)
    manager = WorkerManager(store)
    catalog, _ = _catalog(suite)
    cells = list(_trials(suite))
    started = {worker["dispatch_id"] for worker in store.list_workers()}
    scores = {}

    def finish(cell):
        scores[cell["dispatch_id"]] = _finish(store, manager, cell, catalog[cell["case_id"]], suite.get("meter", False))

    # Drain every previously registered worker before admitting new work on resume.
    for cell in cells:
        if cell["dispatch_id"] in started:
            finish(cell)
    for batch in _batches(suite, [c for c in cells if c["dispatch_id"] not in started]):
        for cell in batch:
            try:
                _launch(store, manager, directory, cell, tools[cell["adapter"]]["path"], suite["timeout_sec"],
                        catalog[cell["case_id"]], suite.get("meter", False))
            except (MaoError, OSError):
                if not store.list_workers(run_id=cell["dispatch_id"]):
                    raise
        for cell in batch:
            finish(cell)
    rows = [scores[cell["dispatch_id"]] for cell in cells]
    report = {"status": "finished", "suite": suite, "tools": tools, "rows": rows,
              "matrix": matrix(suite, rows)}
    store.execute_idempotent("capability-report", "capability.report", identity, lambda: report)
    return report


def _verified_matrix(store):
    report = _report(store)
    suite = report["suite"]
    validate_suite(suite)
    require("engineering_seed" not in suite, "Engineering report exercises cannot grant routing evidence")
    now = datetime.now(timezone.utc)
    since = now - timedelta(days=DEFAULT_WINDOW_DAYS)
    rows = []
    for cell in _trials(suite):
        receipt = store.get_mutation_receipt("score-" + cell["dispatch_id"])
        row = receipt["response"]
        require(receipt["method"] == "capability.score" and row and
                all(row.get(key) == value for key, value in cell.items()) and
                row["dimension"] == CASES[cell["case_id"]]["dimension"], "Score differs from suite")
        require(since <= timestamp(receipt["created_at"]) <= now, "Score outside routing evidence window")
        rows.append(row)
    require(rows == report["rows"], "Report differs from recorded scores")
    return matrix(suite, rows)


def export(directory, state_dir):
    """Export only first trials of explicitly pinned configurations matching the destination registry."""
    _coordinator_only("Capability export requires a coordinator process")
    with closing(MaoStore.open_readonly(directory / "state")) as store:
        targets = _verified_matrix(store)
    require(all(target.get("model") for target in targets), "Evidence export requires pinned models")
    with closing(MaoStore.open_readonly(state_dir)) as registry_store:
        index = validate_site(registry.export_site(registry_store))
    evidence = {}
    for target in targets:
        unit_id = target["unit_id"]
        unit = index["unit"].get(unit_id)
        require(unit, "Evidence export requires registered units")
        profile = index["profile"][unit["profile_id"]]
        require(profile["harness"] == target["adapter"] and profile["model"] == target["model"]
                and index["node"][unit["node_id"]]["host"] == "local", "Target differs from local registry")
        stats = {}
        for dim, metrics in target["first_trial_by_dimension"].items():
            count = metrics["passed"] + metrics["failed"]
            if count:
                stats[dim] = {"n": count, "s": metrics["passed"]}
        evidence.setdefault(unit_id, {})[target["effort"]] = {"stats": stats}
    validate_evidence(index, evidence)
    return {"evidence": evidence}
