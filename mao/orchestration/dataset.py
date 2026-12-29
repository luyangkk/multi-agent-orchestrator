"""Read-only diagnostics and explicit JSONL export of verified learning labels."""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import contextmanager
from itertools import islice
import os
from pathlib import Path
import secrets
import tempfile

from mao.canonical import parse_json_unique, require_hex64
from mao.errors import ConflictError, ValidationError
from mao.evidence import DEFAULT_WINDOW_DAYS, EVIDENCE_ROLES, _resolve_window
from mao.models import _coordinator_only
from mao.orchestration import advisor, learning, shadow
from mao.orchestration.routing import EFFORTS
from mao.orchestration.schema import SCOPE_TOOLS, SIGNAL_CHOICES, canonical, integer, require
from mao.orchestration.templates import ROLES
from mao.routing_data import DIMS, fields, identifier, number, valid_cli_version, validate_model
from mao.selector import BASE_GATES

VERSION = "learning-dataset-v1"

# Restrict even historical samples to the categorical vocabulary of v1.
_FEATURES = {**SIGNAL_CHOICES, "parallelizable": (True, False), "tool": SCOPE_TOOLS}
_ALLOWED = {f"{key}={value}" for key, choices in _FEATURES.items() for value in choices}


# Below SQLite's historical 999-variable limit. Keep evidence dimensions
# together without multiplying labels or changing launch order.
_BATCH_SIZE = 256
_EFFORTS = {"default"}.union(*EFFORTS.values())


def _records(conn, samples):
    while batch := list(islice(samples, _BATCH_SIZE)):
        ids = [row["dispatch_id"] for row, _ in batch]
        placeholders = ",".join("?" for _ in ids)
        evidence = defaultdict(list)
        for item in conn.execute(
            "SELECT e.dispatch_id, e.unit_id, e.task_family, e.role, e.dimension, e.cli_version, "
            "m.request_id IS NOT NULL AS has_shadow, m.response_json AS shadow FROM dispatch_evidence e "
            "LEFT JOIN mutation_receipts m ON m.request_id='workflow-shadow-' || e.dispatch_id "
            "AND m.method='workflow.shadow' AND m.state='completed' "
            f"WHERE e.mode='workflow' AND e.dispatch_id IN ({placeholders}) ORDER BY e.dispatch_id, e.dimension",
            ids,
        ):
            evidence[item["dispatch_id"]].append(item)
        for row, sample in batch:
            yield _record(row, sample, evidence[row["dispatch_id"]])


def _add_shadow(record, raw):
    """Project the versioned shadow fields only after checking their types and provenance."""
    try:
        data = parse_json_unique(raw, source_label="workflow shadow receipt")
    except (ValidationError, TypeError):
        raise ValidationError("Invalid workflow shadow receipt JSON") from None
    required = {"version", "actual", "role", "risk", "cli_version", "executed_policy", "votes", "prediction"}
    require(isinstance(data, dict) and required <= data.keys() and data["version"] == shadow.VERSION,
            "Incomplete or unsupported workflow shadow receipt")
    require(data["actual"] == {key: record[key] for key in ("unit_id", "effort")},
            "Shadow target differs from recorded dispatch")
    require(data["executed_policy"] in ("baseline", "learning"), "Invalid executed policy")
    require(data["risk"] in tuple(BASE_GATES) and data["role"] in ROLES and valid_cli_version(data["cli_version"]),
            "Invalid shadow context")
    for field, source in (("workflow_role", "role"), ("risk", "risk"), ("cli_version", "cli_version")):
        require(record[field] is None or record[field] == data[source], "Inconsistent shadow context")
        record[field] = data[source]
    fields(data["votes"], shadow.STRATEGIES)
    for vote in data["votes"].values():
        if vote is not None:
            fields(vote, ("unit_id", "effort"))
            identifier(vote["unit_id"], "shadow unit")
            require(isinstance(vote["effort"], str) and vote["effort"] in _EFFORTS, "Invalid vote effort")
    record.update(executed_policy=data["executed_policy"], votes=data["votes"])
    if data["prediction"] is not None:
        fields(data["prediction"], ("constant", "ml"))
        for score in data["prediction"].values():
            number(score, "shadow probability")
        record["prediction"] = data["prediction"]


def _record(row, sample, attribution):
    require(bool(attribution), "Missing workflow evidence for a learning sample")
    first = attribution[0]
    features = sample["features"]
    require(isinstance(features, list) and all(isinstance(f, str) and f in _ALLOWED for f in features)
            and type(sample["passed"]) is bool, "Invalid learning sample")
    adapter, effort = row["adapter"], row["effort"] or "default"
    require(adapter in EFFORTS and (effort == "default" or effort in EFFORTS[adapter]),
            "Unexpected learning target")
    identifier(first["unit_id"], "unit_id")
    if row["model"] is not None:
        validate_model(adapter, row["model"])
    require(first["task_family"] in ("report", "coding") and first["role"] in EVIDENCE_ROLES
            and all(a["dimension"] in DIMS for a in attribution),
            "Invalid learning attribution")
    record = {
        "version": VERSION, "anonymized": False, "scope": sample["scope"], "group": sample["group"],
        "run_id": row["run_id"], "dispatch_id": row["dispatch_id"], "unit_id": first["unit_id"],
        "adapter": adapter, "model": row["model"], "effort": effort,
        "cli_version": sample.get("cli_version", first["cli_version"]),
        "risk": sample.get("risk"), "workflow_role": sample.get("workflow_role"),
        "task_family": first["task_family"], "role": first["role"],
        "dimensions": [a["dimension"] for a in attribution], "features": features, "passed": sample["passed"],
        "started": sample["started"], "available": sample["available"], "seconds": sample["seconds"],
    }
    if "tokens" in sample:
        require(type(sample["tokens"]) is int and sample["tokens"] >= 0, "Invalid token count")
        record["tokens"] = sample["tokens"]
    if "analysis" in sample:
        context = sample["analysis"]
        fields(context, ("version", "boundary", "target", "decision", "depth", "criteria", "sources"))
        integer(context["version"], "analysis version", 1, 1)
        for key in ("target", "boundary"):
            require_hex64(context[key], key)
        for key in ("depth", "criteria"):
            integer(context[key], key, 1, 32)
        integer(context["sources"], "source count", 0, 1024)
        number(context["decision"], "decision time", sample["started"])
        record["analysis"] = context
    if first["has_shadow"]:
        _add_shadow(record, first["shadow"])
    require(record["cli_version"] is None or valid_cli_version(record["cli_version"]), "Invalid sample CLI version")
    require(record["risk"] is None or record["risk"] in tuple(BASE_GATES), "Unknown sample risk")
    require(record["workflow_role"] is None or record["workflow_role"] in ROLES, "Unknown workflow role")
    return record


@contextmanager
def _read(store, window_days, *, anonymize=False):
    _coordinator_only("Only a coordinator can inspect or export workflow learning data")
    integer(window_days, "window_days", 1, DEFAULT_WINDOW_DAYS)
    since, now, start, end = _resolve_window(window_days, None)
    excluded = Counter()
    result = {"version": VERSION, "window_days": window_days, "since": start, "as_of": end, "excluded": excluded}
    with store._connect() as conn:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        samples = learning.eligible_samples(conn, since, now, excluded)
        rows = _records(conn, samples)
        if anonymize:
            # Keep only timestamps on the first pass. Both passes see the same
            # snapshot, and only the second contributes to the exclusion counts.
            times = set()
            for _, sample in learning.eligible_samples(conn, since, now, Counter()):
                times.update((sample["started"], sample["available"]))
                if "analysis" in sample:
                    context = sample["analysis"]
                    require(isinstance(context, dict), "Invalid analysis context")
                    number(context.get("decision"), "decision time", sample["started"])
                    times.add(context["decision"])
            rows = _anonymize(rows, sorted(times))
        yield result, rows


def evaluate(store, *, window_days=DEFAULT_WINDOW_DAYS):
    from mao.orchestration import evaluation
    with _read(store, window_days) as (result, records):
        rows = list(records)
    return {**evaluation.evaluate(rows), "window_days": window_days, "eligible": len(rows),
            "sample_exclusions": result["excluded"], "as_of": result["as_of"]}


def status(store, *, window_days=DEFAULT_WINDOW_DAYS):
    with _read(store, window_days) as (result, records):
        rows = list(records)
    result["eligible"] = len(rows)
    groups = defaultdict(list)
    for row in rows:
        groups[row["scope"], row["group"]].append(row)
    details = []
    for key in sorted(groups):
        samples = groups[key]
        identity = {k: samples[0][k] for k in ("scope", "group", "unit_id", "adapter", "model", "effort",
                                             "task_family", "role", "dimensions")}
        for field in ("cli_version", "workflow_role", "risk"):
            identity[field] = next((r[field] for r in samples if r.get(field)), None)
        minimum = BASE_GATES[identity["risk"]][0] if identity["risk"] else None
        try:
            model = advisor.train(samples)
            ml = {k: v for k, v in model.items() if k != "weights"}
        except Exception:
            ml = {"status": "unavailable"}
        details.append({**identity, **learning.metrics(samples), "ml": ml, "feedback_min_runs": minimum,
                        "feature_vectors": len({tuple(sorted(r["features"])) for r in samples}),
                        "needed_for_feedback": max(0, minimum - len(samples)) if minimum else None,
                        "feedback_ready": len(samples) >= minimum if minimum else None,
                        "needed_for_minimum": max(0, advisor.MIN_RUNS - len(samples))})
    passed = sum(row["passed"] for row in rows)
    ready = sum(g["n"] for g in details if g["feedback_ready"])
    result["coverage"] = {
        "exact_groups": len(details), "singletons": sum(g["n"] == 1 for g in details),
        "analysis_rows": sum("analysis" in r for r in rows),
        "both_labels": sum(0 < g["s"] < g["n"] for g in details),
        "varying_features": sum(g["feature_vectors"] > 1 for g in details),
        "ready_rows": ready, "eligible_rows": len(rows),
        "ready_fraction": ready / len(rows) if rows else None,
        "unknown_risk_rows": sum(g["n"] for g in details if g["feedback_ready"] is None),
    }
    return {**result, "runs": len({r["run_id"] for r in rows}), "passed": passed,
            "failed": len(rows) - passed, "reported_usage": sum("tokens" in r for r in rows),
            "ml_min_runs": advisor.MIN_RUNS, "ml_status": dict(Counter(g["ml"]["status"] for g in details)),
            "groups": details}


def _anonymize(rows, times):
    # A fresh mapping per file retains joins within it. Rank both clocks
    # together to preserve the advisor's train/holdout separation and ties.
    aliases = {}
    ranks = {time: i for i, time in enumerate(times)}

    def alias(key, value):
        if value is None:
            return None
        if (key, value) not in aliases:
            aliases[key, value] = secrets.token_hex(16)
        return aliases[key, value]

    for row in rows:
        item = {k: row[k] for k in ("version", "adapter", "effort", "task_family", "role", "workflow_role",
                                     "risk", "dimensions", "features", "passed")}
        item.update(anonymized=True, seconds_rounded=round(row["seconds"]),
                    started_order=ranks[row["started"]], available_order=ranks[row["available"]])
        for key in ("scope", "group", "unit_id", "model", "run_id", "dispatch_id"):
            item[key] = alias(key, row[key])
        if "analysis" in row:
            context = row["analysis"]
            item["analysis"] = {k: context[k] for k in ("version", "depth", "criteria", "sources")}
            item["analysis"].update(boundary=alias("boundary", context["boundary"]),
                                    target=alias("target", context["target"]),
                                    decision_order=ranks[context["decision"]])
        if "tokens" in row:
            item["tokens_rounded"] = round(row["tokens"], -2)
        if "votes" in row:
            item["vote_matches_actual"] = {
                key: None if vote is None else (vote["unit_id"], vote["effort"]) == (row["unit_id"], row["effort"])
                for key, vote in row["votes"].items()
            }
        yield item


def export(store, output: Path, *, window_days=DEFAULT_WINDOW_DAYS, anonymize=False):
    path = output.expanduser()
    require(path.parent.is_dir(), "Export directory must already exist")
    require(path.name not in ("state.db", "state.db-wal", "state.db-shm", "state.db-journal"),
            "Choose a dataset filename separate from SQLite state")
    with _read(store, window_days, anonymize=anonymize) as (result, rows):
        count = _write_new(path, rows)
    return {**result, "eligible": count, "output": str(path), "anonymized": anonymize, "exported": count}


def _write_new(path, rows):
    count = 0
    # Link a closed, mode-0600 temporary file into place without replacing
    # any existing target (including a dangling symlink), even on a race.
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False) as tmp:
        try:
            for count, row in enumerate(rows, 1):
                tmp.write(canonical(row) + "\n")
            tmp.flush()
            os.fsync(tmp.fileno())
            tmp.close()
            os.link(tmp.name, path)
        except FileExistsError:
            raise ConflictError("Export destination already exists. Choose a new output file.") from None
        finally:
            Path(tmp.name).unlink(missing_ok=True)
    return count
