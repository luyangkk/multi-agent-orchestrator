"""Token accounting and explicit price estimates. No billing or quota authority."""
from __future__ import annotations

from datetime import date
from decimal import Decimal

from mao.orchestration.schema import fields, integer, require, text
from mao.routing_data import number


def token_counts(usage, *, separate_cache=False):
    """Retain wire counts and expose inclusive input for cross-provider comparisons."""
    require(isinstance(usage, dict), "Invalid token usage")
    counts = {}
    for key in ("input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens",
                "cached_input_tokens", "reasoning_tokens"):
        if key in usage:
            counts[key] = integer(usage[key], key, 0, 10**12)
    for key, source, dest in (("input_tokens_details", "cached_tokens", "cached_input_tokens"),
                              ("output_tokens_details", "thinking_tokens", "reasoning_tokens"),
                              ("output_tokens_details", "reasoning_tokens", "reasoning_tokens")):
        if key in usage and usage[key] is not None:
            require(isinstance(usage[key], dict), "Invalid token details")
            if source in usage[key]:
                count = integer(usage[key][source], source, 0, 10**12)
                require(counts.setdefault(dest, count) == count, "Conflicting token counts")
    if "output_tokens" in counts:
        require(counts.get("reasoning_tokens", 0) <= counts["output_tokens"], "Invalid reasoning count")
    if "input_tokens" in counts:
        total = counts["input_tokens"]
        if separate_cache:
            total += counts.get("cache_read_input_tokens", 0) + counts.get("cache_creation_input_tokens", 0)
            if "cache_read_input_tokens" in counts:
                read = counts["cache_read_input_tokens"]
                require(counts.setdefault("cached_input_tokens", read) == read, "Conflicting cache counts")
        require(counts.get("cached_input_tokens", 0) <= total, "Invalid cache count")
        counts["total_input_tokens"] = total
    return counts


def validate_prices(prices):
    fields(prices, ("currency", "as_of", "rates"), ("commands",))
    require(prices["currency"] == "USD", "Expected USD rates")
    try:
        stamp = date.fromisoformat(text(prices["as_of"], "price date", 10))
    except ValueError:
        require(False, "Invalid price date")
    require(stamp.isoformat() == prices["as_of"], "Expected YYYY-MM-DD price date")
    require(isinstance(prices["rates"], list) and len(prices["rates"]) <= 256, "Expected up to 256 rates")
    seen = set()
    for rate in prices["rates"]:
        fields(rate, ("provider", "model", "input", "output"), ("cache_read", "cache_write"))
        identity = text(rate["provider"], "provider", 32), text(rate["model"], "model", 200)
        require(identity not in seen, "Duplicate model price")
        seen.add(identity)
        for k in rate.keys() - {"provider", "model"}:
            number(rate[k], k, 10**6)
    commands = prices.get("commands", {})
    fields(commands, (), ("planner", "verifier", "auditor"))
    for key, value in commands.items():
        number(value, key, 10**6)


def _estimate(item, rates):
    provider = item.get("provider", item.get("adapter"))
    model = item.get("served_model", item.get("requested_model"))
    rate = rates.get((provider, model))
    if (item.get("reported") is not True or not rate or item.get("multiple_models")
            or not {"input_tokens", "output_tokens"} <= item.keys()):
        return None
    total = item.get("total_input_tokens", item["input_tokens"])
    if "cache_read" in rate and "cached_input_tokens" not in item:
        return None
    if "cache_write" in rate and "cache_creation_input_tokens" not in item:
        return None
    read, write = item.get("cached_input_tokens", 0), item.get("cache_creation_input_tokens", 0)
    if total < read + write:
        return None
    amounts = {"input": total - read - write, "output": item["output_tokens"], "cache_read": read,
               "cache_write": write}
    return sum(count * Decimal(str(rate.get(key, rate["input"]))) for key, count in amounts.items()) / 10**6


def estimate(prices, workers, planners, calls, attempts):
    """A missing attempt, price, breakdown or command rate keeps the total unknown."""
    rates = {(r["provider"], r["model"]): r for r in prices["rates"]}
    fixed = prices.get("commands", {})
    items = []
    for kind, entries in (("worker", workers), ("planner", planners)):
        for entry in entries:
            value = _estimate(entry, rates)
            items.append((kind, entry.get("dispatch_id"), value))
    items.extend(("worker", None, None) for _ in range(attempts - len(workers)))
    for kind, n in calls.items():
        count = n - len(planners) if kind == "planner" else n
        items.extend((kind, None, Decimal(str(fixed[kind])) if kind in fixed else None) for _ in range(count))
    known = [v for _, _, v in items if v is not None]
    subtotal = float(sum(known))
    return {"currency": "USD", "as_of": prices["as_of"], "priced": len(known), "attempts": len(items),
            "known_subtotal": subtotal, "estimated_total": subtotal if len(known) == len(items) else None,
            "items": [{"kind": kind, "dispatch_id": key, "estimated": float(v) if v is not None else None}
                      for kind, key, v in items]}
