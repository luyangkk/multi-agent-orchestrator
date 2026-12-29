"""Offline rolling comparisons. Predictions here are never consumed by the router."""
from __future__ import annotations

from collections import Counter, defaultdict
from random import Random

from mao.orchestration import advisor
from mao.orchestration.schema import require

METHODS = ("exact", "pooled", "shared_ml")
MIN_PAIRED_RUNS = 30


def paired_interval(differences, *, minimum=MIN_PAIRED_RUNS):
    """Percentile bootstrap over independent units, with a fixed seed for replay."""
    n = len(differences)
    if n < minimum:
        return None
    rng = Random(2026)
    means = sorted(sum(rng.choices(differences, k=n)) / n for _ in range(500))
    return [means[12], means[487]]


def _features(row):
    context = row["analysis"]
    sizes = [f"{k}={context[k].bit_length()}" for k in ("depth", "criteria", "sources")]
    return [*row["features"], *sizes, "target=" + context["target"], "effort=" + row["effort"]]


def _fold(train, test):
    counts = Counter()
    successes = Counter()
    for row in train:
        for key in (row["analysis"]["target"], (row["analysis"]["target"], row["scope"], row["group"])):
            counts[key] += 1
            successes[key] += row["passed"]
    weights = None
    if len({r["run_id"] for r in train}) >= advisor.MIN_RUNS and len({r["passed"] for r in train}) == 2:
        weights = advisor._fit([{"features": _features(r), "passed": r["passed"]} for r in train])
    baseline = (1 + sum(row["passed"] for row in train)) / (2 + len(train))
    known_scopes = {r["scope"] for r in train}
    for row in test:
        target = row["analysis"]["target"]
        key = target, row["scope"], row["group"]
        n, s = counts[key], successes[key]
        # An exact group is nested within its target. Never count its labels twice.
        peers = counts[target] - n
        prior = (1 + successes[target] - s) / (2 + peers)
        values = _features(row)
        predictions = {
            "exact": (1 + s) / (2 + n) if n else None,
            "pooled": (s + 5 * prior) / (n + 5) if peers else None,
            "shared_ml": advisor._predict(weights, values)
            if weights and all(v in weights for v in values) else None,
        }
        yield (row["run_id"], row["risk"], row["scope"] in known_scopes, row["passed"], baseline, predictions)


def _metrics(observations):
    result = {}
    for method in METHODS:
        pairs = defaultdict(list)
        loss = reference = fallback = 0.0
        covered = 0
        for run, _, _, label, baseline, predictions in observations:
            base = (baseline - label) ** 2
            if predictions[method] is None:
                fallback += base
                continue
            error = (predictions[method] - label) ** 2
            pairs[run].append(base - error)
            loss += error
            reference += base
            fallback += error
            covered += 1
        gains = [sum(values) / len(values) for _, values in sorted(pairs.items())]
        interval = paired_interval(gains)
        result[method] = {
            "covered": covered, "eligible": len(observations), "paired_runs": len(gains),
            "coverage": covered / len(observations) if observations else None,
            "brier": loss / covered if covered else None,
            "constant_brier": reference / covered if covered else None,
            "with_fallback_brier": fallback / len(observations) if observations else None,
            "mean_run_gain": sum(gains) / len(gains) if gains else None,
            "run_gain_interval_95": interval,
            "status": "insufficient_data" if not interval else
                      "inconclusive" if interval[0] <= 0 <= interval[1] else
                      "lower_loss" if interval[0] > 0 else "higher_loss",
        }
    return result


def evaluate(rows):
    """Hold out whole runs and tied decisions. Use only labels known before each fold."""
    cohorts = defaultdict(list)
    seen = set()
    excluded = Counter()
    times = {}
    for row in rows:
        context = row.get("analysis")
        if not context or not all(row.get(k) for k in ("model", "cli_version", "workflow_role", "risk")):
            excluded["missing_context"] += 1
            continue
        run = row["run_id"]
        require(times.setdefault(run, context["decision"]) == context["decision"], "Inconsistent run cutoff")
        cohort = (context["boundary"], row["task_family"], row["workflow_role"], tuple(row["dimensions"]),
                  row["adapter"], row["cli_version"], row["risk"])
        key = (cohort, run, context["target"])
        if key in seen:
            excluded["same_run_target"] += 1
            continue
        seen.add(key)
        cohorts[cohort].append(row)
    scored = []
    folds = 0
    for group in cohorts.values():
        dates = sorted({r["analysis"]["decision"] for r in group})
        warmup = max(1, len(dates) // 5)
        cuts = dates[warmup::max(1, (len(dates) + 4) // 5)]
        for cutoff, end in zip(cuts, [*cuts[1:], float("inf")]):
            train = [r for r in group if r["analysis"]["decision"] < cutoff and r["available"] < cutoff]
            test = [r for r in group if cutoff <= r["analysis"]["decision"] < end]
            if not train:
                continue
            folds += 1
            scored.extend(_fold(train, test))
    return {
        "version": "workflow-evaluation-v1", "advisory_only": True, "excluded": dict(excluded),
        "cohorts": len(cohorts), "runs": len(times), "folds": folds, "scored": len(scored),
        "warmup_or_no_history": len(seen) - len(scored), "min_paired_runs": MIN_PAIRED_RUNS,
        "methods": _metrics(scored),
        "by_risk": {risk: _metrics([r for r in scored if r[1] == risk]) for risk in sorted({r[1] for r in scored})},
        "first_seen": _metrics([r for r in scored if not r[2]]),
        "recurring": _metrics([r for r in scored if r[2]]),
    }
