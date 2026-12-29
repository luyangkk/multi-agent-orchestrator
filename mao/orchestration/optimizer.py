"""Deterministic, bounded assignment of eligible workers to a workflow DAG."""

from __future__ import annotations

from collections import Counter
from functools import lru_cache
from math import inf

from mao.errors import BlockedError, ValidationError
from mao.models import wave_block
from mao.orchestration.schema import validate_principals
from mao.routing_data import timestamp
from mao.selector import gate_margin, routing_priorities


STRATEGIES = ("quality", "balanced", "economy", "first_fit")
MAX_SEARCH_STEPS = 20000


def _margin(route):
    return route["ranking_margin"] if "ranking_margin" in route else gate_margin(route)


def _worker_span(nodes, routes, lanes, parallel):
    """Simulate ready-node launches using worker P90s. Excludes verification and queue delays."""
    if any(route["p90_seconds"] is None for route in routes.values()):
        return None
    pending = [node for node in nodes if node["id"] in routes]
    done = {node["id"] for node in nodes if node["id"] not in routes}
    running = {}
    occupied = Counter()
    now = 0
    while pending or running:
        for node in pending.copy():
            if len(running) >= parallel:
                break
            name = node["id"]
            pool = routes[name]["pool_id"]
            if occupied[pool] >= lanes[pool] or not done.issuperset(node["depends_on"]):
                continue
            occupied[pool] += 1
            running[name] = now + routes[name]["p90_seconds"]
            pending.remove(node)
        now = min(running.values())
        for name, end in list(running.items()):
            if end == now:
                occupied[routes[name]["pool_id"]] -= 1
                done.add(name)
                del running[name]
    return now


def _priorities(strategy, margins, scarce, duration):
    rank = routing_priorities(strategy, min(margins), scarce, duration)
    # A weak shared reviewer can otherwise hide every difference between authors.
    mean = sum(margins) / len(margins)
    if strategy == "quality":
        return rank[0], -mean, *rank[1:]
    if strategy == "economy":
        return *rank, -mean
    return rank[0], rank[1], -mean, rank[2]


def _critical_path(nodes, choices):
    """Optimistic remaining worker time without contention. Bindings have zero residual time."""
    parents = {node["id"]: node["depends_on"] for node in nodes}

    @lru_cache(None)
    def finish(name):
        if name not in choices:
            return 0
        duration = min((r["p90_seconds"] if r["p90_seconds"] is not None else inf for r in choices[name]),
                       default=inf)
        return duration + max((finish(p) for p in parents[name]), default=0)

    return max(map(finish, choices))


def optimize(plan, choices, frozen, snapshot, pools, policy, verifier_spent, failed_routes, *, retired_families=None):
    """Search only unstarted nodes. Prior attempts already consume wave capacity."""
    if not choices:
        raise BlockedError("No unassigned workflow nodes to optimize")
    strategy = policy["routing"].get("strategy", "quality")
    if strategy == "balanced" and plan["contract"]["risk"] == "high":
        strategy = "quality"
    verifier = policy["verifier"]
    reuse = plan["template"] == "solo" and "workspace" not in policy
    checks = len(choices) + int(not reuse)
    if verifier_spent + checks > verifier["max_calls"]:
        raise BlockedError("Insufficient verifier calls for the proposed workflow", details={"required": checks})
    usage = snapshot["usage"]
    lanes = {key: pool["max_lanes"] - usage[key]["active_units"] for key, pool in pools.items()}
    counts = Counter({verifier["pool_id"]: checks})

    def capacity(pool_id, adjudication):
        pool = pools[pool_id]
        return wave_block(pool.get("per_wave_cap"), usage[pool_id]["wave_used"], counts[pool_id],
                          pool.get("reserve_floor", 0), adjudication) is None

    if verifier["pool_id"] not in pools or not capacity(verifier["pool_id"], False):
        raise BlockedError("Verifier pool cannot cover the proposed workflow")
    if lanes[verifier["pool_id"]] <= 0:
        raise BlockedError("Verifier pool has no available lane")
    cooldown = usage[verifier["pool_id"]].get("cooldown_until")
    if cooldown and timestamp(cooldown) > timestamp(snapshot["as_of"]):
        raise BlockedError("Verifier pool is in cooldown")
    roles = {node["id"]: node["role"] for node in plan["nodes"]}
    principals = {name: frozen[name]["principal_id"] if name in frozen else None for name in roles}
    separate = policy["routing"].get("different_family", False)
    if separate:
        # Apply exactly the same role partition as principal independence, including prior revisions.
        families = {name: frozen[name]["family"] if name in frozen else None for name in roles}
        retired = []
        for item in plan["retired"]:
            family = (retired_families or {}).get((item["revision"], item["node"]["id"]))
            if not family:
                raise BlockedError("Missing retired model family for strict separation")
            retired.append({**item, "principal_id": family})
        family_plan = {**plan, "retired": retired}
    names = sorted(choices, key=lambda name: (len(choices[name]), name))

    def scarce(route):
        return int(pools[route["pool_id"]].get("scarcity") == "high")

    def repeats(name, route):
        return int((roles[name], route["unit_id"], route["effort"]) in failed_routes)

    def order(name, route):
        rank = routing_priorities(strategy, _margin(route), scarce(route), route["p90_seconds"])
        return repeats(name, route), rank, route["unit_id"], route["effort"]

    if strategy != "first_fit":
        for name in names:
            choices[name].sort(key=lambda route: order(name, route))
    selected = {}
    best = None
    best_rank = None
    steps = 0
    truncated = False
    blocked = Counter()
    # A reserve floor must survive every non-adjudication call, including final
    # verification. Only a pool used exclusively by adjudicators may spend it.
    ordinary = Counter(counts)
    if any(not choices[name] for name in names):
        raise BlockedError("Empty workflow candidate domain")
    optimistic = [max(map(_margin, choices[name])) for name in names]
    earliest = _critical_path(plan["nodes"], choices)
    unavoidable = [(min(repeats(name, r) for r in choices[name]), min(map(scarce, choices[name])))
                   for name in names]

    def compatible(name, route):
        pool = route["pool_id"]
        normal = roles[name] != "adjudicator"
        counts[pool] += 1
        fits = capacity(pool, not (ordinary[pool] or normal))
        counts[pool] -= 1
        if not fits:
            return "wave_capacity"
        principals[name] = route["principal_id"]
        try:
            validate_principals(plan, principals)
        except ValidationError:
            return "independence"
        finally:
            principals[name] = None
        if separate:
            families[name] = route["family"]
            try:
                validate_principals(family_plan, families)
            except ValidationError:
                return "family_conflict"
            finally:
                families[name] = None
        return None

    def search(position, repeated, scarcity, margins):
        nonlocal steps, best, best_rank, truncated
        if position == len(names):
            span = _worker_span(plan["nodes"], selected, lanes, policy["launch"]["max_parallel"])
            rank = (repeated, *_priorities(strategy, margins, scarcity, span))
            if best_rank is None or rank < best_rank:
                best_rank = rank
                best = ({**frozen, **selected}, {
                    "strategy": strategy, "margin": min(margins), "mean_margin": sum(margins) / len(margins),
                    "scarce_calls": scarcity, "estimated_worker_seconds": span,
                    "pool_calls": {key: count for key, count in counts.items() if count},
                    "verifier_calls": checks, "repeated_failures": repeated,
                })
            return
        name = names[position]
        for route in choices[name]:
            if steps >= MAX_SEARCH_STEPS:
                truncated = True
                return
            steps += 1
            next_repeated = repeated + repeats(name, route)
            next_scarcity = scarcity + scarce(route)
            next_margins = margins + [_margin(route)]
            if best_rank is not None:
                # Every component is optimistic, even if no single assignment realizes all of them.
                # Equal ranks keep the first winner in stable traversal order.
                remaining = unavoidable[position + 1:]
                bound = (next_repeated + sum(r for r, _ in remaining),
                         *_priorities(strategy, next_margins + optimistic[position + 1:],
                                      next_scarcity + sum(s for _, s in remaining), earliest))
                if bound >= best_rank:
                    blocked["bound"] += 1
                    continue
            conflict = compatible(name, route)
            if conflict:
                blocked[conflict] += 1
                continue
            pool = route["pool_id"]
            normal = int(roles[name] != "adjudicator")
            counts[pool] += 1
            ordinary[pool] += normal
            principals[name] = route["principal_id"]
            if separate:
                families[name] = route["family"]
            if any(all(compatible(other, option) for option in choices[other]) for other in names[position + 1:]):
                blocked["empty_domain"] += 1
            else:
                selected[name] = route
                search(position + 1, next_repeated, next_scarcity, next_margins)
                del selected[name]
            if separate:
                families[name] = None
            principals[name] = None
            counts[pool] -= 1
            ordinary[pool] -= normal
            if truncated or (best and strategy == "first_fit"):
                return

    search(0, 0, 0, [])
    if best is None:
        raise BlockedError("No feasible workflow assignment found within the search budget",
                           details={"steps": steps, "truncated": truncated, "blocked": dict(blocked)})
    routes, summary = best
    summary.update(steps=steps, truncated=truncated, blocked=dict(blocked))

    def describe(route):
        return {"unit_id": route["unit_id"], "effort": route["effort"], "pool_id": route["pool_id"],
                "margin": _margin(route), "p90_seconds": route["p90_seconds"],
                "scarce": bool(scarce(route))}

    summary["nodes"] = {}
    for name, route in routes.items():
        options = choices.get(name, [])
        alternatives = [other for other in options if other is not route][:2]
        summary["nodes"][name] = {
            **describe(route), "eligible": len(options), "frozen": name in frozen,
            "alternatives": [describe(other) for other in alternatives],
        }
    return routes, summary
