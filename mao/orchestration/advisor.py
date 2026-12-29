"""Optional contextual success estimates. No optimizer or dispatch dependencies."""

from __future__ import annotations

from collections import Counter
import math


VERSION = "logistic-v1"
MIN_RUNS = 32


def features(contract):
    """Only bounded, pre-dispatch metadata. No task text or execution results."""
    signals = contract["signals"]
    return [f"{key}={signals[key]}" for key in sorted(signals)] + [
        "tool=" + tool for tool in sorted(set(contract["scope"]["tools"]))
    ]


def _predict(weights, values):
    score = weights["bias"] + sum(weights.get(key, 0.0) for key in values)
    return 1 / (1 + math.exp(-max(-40.0, min(40.0, score))))


def _fit(rows):
    # Full-batch gradient descent on mean log loss with L2 on non-intercept
    # coefficients. Compress repeated contexts for deterministic, bounded work.
    contexts = Counter((tuple(row["features"]), row["passed"]) for row in rows)
    weights = Counter()
    for _ in range(100):
        gradient = Counter()
        for (values, label), count in contexts.items():
            error = (label - _predict(weights, values)) * count / len(rows)
            gradient["bias"] += error
            for key in values:
                gradient[key] += error
        for key, value in gradient.items():
            penalty = 0 if key == "bias" else 0.05 * weights[key]
            weights[key] += 0.4 * (value - penalty)
    return dict(weights)


def train(rows):
    """Use an out-of-time holdout and a train-only smoothed constant baseline."""
    result = {"version": VERSION, "status": "insufficient_history", "runs": len(rows)}
    if len(rows) < MIN_RUNS:
        return result
    ordered = sorted(rows, key=lambda row: row["started"])
    cutoff = ordered[-(len(rows) // 4)]["started"]
    # A long-running training job can finish after the validation period starts.
    train_rows = [r for r in ordered if r["started"] < cutoff and r["available"] < cutoff]
    test = [r for r in ordered if r["started"] >= cutoff]
    result.update(training=len(train_rows), holdout=len(test), cutoff=cutoff)
    if len(train_rows) < 24 or any(len({r["passed"] for r in part}) < 2 for part in (train_rows, test)):
        return {**result, "status": "insufficient_validation"}
    baseline = (1 + sum(r["passed"] for r in train_rows)) / (len(train_rows) + 2)
    weights = _fit(train_rows)
    loss = sum((_predict(weights, r["features"]) - r["passed"]) ** 2 for r in test) / len(test)
    reference = sum((baseline - r["passed"]) ** 2 for r in test) / len(test)
    result.update(brier=loss, baseline_brier=reference)
    if reference - loss < 0.01:
        return {**result, "status": "no_improvement"}
    # The holdout did not validate coefficients for categories first seen
    # after the cutoff. Keep the training vocabulary fixed during refit.
    refit = [{**row, "features": [key for key in row["features"] if key in weights]} for row in ordered]
    return {**result, "status": "validated", "weights": _fit(refit)}


def advise(model, contract):
    result = {k: value for k, value in model.items() if k != "weights"}
    if model["status"] == "validated":
        values = features(contract)
        if not all(key in model["weights"] for key in values):
            return {**result, "status": "unseen_features"}
        result["predicted_pass"] = _predict(model["weights"], values)
    return result
