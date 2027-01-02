"""Offline planning, live observations, and explicitly authorized automatic execution."""

from __future__ import annotations

from mao.orchestration.context import build_context, write_bundle
from mao.orchestration.planning import (
    create_plan, intake_request, planner_request, revise_plan, validate_intake, validate_plan,
)
from mao.orchestration.runtime import initial_snapshot, next_actions
from mao.orchestration.schema import example_contract, require
from mao.orchestration.templates import TEMPLATES


def add_parsers(subparsers, common) -> None:
    parser = subparsers.add_parser("workflow", parents=[common], help="Compile advisory workflows and scoped task contexts.")
    actions = parser.add_subparsers(dest="action", required=True)
    for name in ("example", "templates", "intake", "request", "plan", "validate", "snapshot", "context",
                 "revise", "tick", "bundle", "feedback", "register", "observe", "advance", "reconcile", "watch", "run",
                 "benchmark", "scout", "optimize"):
        command = actions.add_parser(name, parents=[common], allow_abbrev=False)
        if name == "scout":
            command.add_argument("--contract", required=True)
            command.add_argument("--file", action="append", required=True)
            command.add_argument("--role", action="append", required=True)
        if name == "optimize":
            command.add_argument("--contract", required=True)
            command.add_argument("--policy", required=True)
            command.add_argument("--snapshot", required=True)
            command.add_argument("--proposal")
        if name == "run":
            command.add_argument("--contract", required=True)
            command.add_argument("--policy", required=True)
            command.add_argument("--output-dir", required=True)
            command.add_argument("--execute", action="store_true")
        if name == "benchmark":
            command.add_argument("--suite", required=True)
            command.add_argument("--output-dir", required=True)
            mode = command.add_mutually_exclusive_group()
            mode.add_argument("--execute", action="store_true", help="Authorize the full matrix and independent audits.")
            mode.add_argument("--replay-fallback", nargs=2, metavar=("PRIMARY", "FALLBACK"),
                              help="Compare two recorded pinned solo arms offline, without launching any commands.")
        if name in ("register", "reconcile"):
            command.add_argument("--bundle", required=True)
            command.add_argument("--assignments", required=True)
            command.add_argument("--request-id", required=True)
        if name in ("observe", "advance", "reconcile", "watch"):
            command.add_argument("--run", required=True)
        if name == "reconcile":
            command.add_argument("--expected-state-digest", required=True)
        if name == "watch":
            command.add_argument("--max-polls", type=int, default=10)
            command.add_argument("--interval", type=int, default=2)
        if name == "intake":
            command.add_argument("--input", required=True)
        if name == "plan":
            command.add_argument("--intake")
        if name in ("request", "plan"):
            command.add_argument("--contract", required=True)
            command.add_argument("--allow-solo", action="store_true", default=False)
        if name in ("validate", "snapshot", "context", "revise", "tick", "bundle", "request", "feedback"):
            command.add_argument("--plan", required=name != "request")
        if name in ("context", "revise", "tick", "bundle", "request"):
            command.add_argument("--snapshot", required=name in ("revise", "tick"))
        if name in ("plan", "revise"):
            command.add_argument("--proposal", required=name == "revise")
        if name == "revise":
            command.add_argument("--reason", required=True)
        if name in ("context", "bundle"):
            command.add_argument("--catalog")
        if name in ("context", "feedback"):
            command.add_argument("--node", required=True)
        if name == "feedback":
            command.add_argument("--file", required=True)
        if name == "bundle":
            command.add_argument("--output-dir", required=True)


def fallback_summary(result):
    from mao.cli.common import _format_table

    def money(value):
        return "unknown" if value is None else f"{value:.8g}"

    primary, fallback = result["primary"], result["fallback"]
    rows = []
    for key, label in (("a", primary), ("b", fallback), ("replay", "Replay")):
        rows.append([label, f"{result['confirmed_' + key]}/{result['pairs']}",
                     f"{result['confirmation_rate_' + key]:.1%}", str(result["unknown_" + key]),
                     str(result["false_acceptances_" + key]), money(result["usd_" + key]),
                     f"{result['priced_workflows_' + key]}/{result['required_workflows_' + key]}"])
    rescue = (f"{result['rescued']}/{result['triggers']} ({result['rescue_rate']:.1%})"
              if result["triggers"] else "n/a (no verified failures)")
    return "\n".join([
        f"Offline fallback   {primary} -> {fallback}   cases={result['cases']}   pairs={result['pairs']}",
        _format_table(["Arm", "Confirmed", "Rate", "Unknown", "False accepts", "Est. USD", "Priced"], rows),
        f"Rescued {rescue}   unknown after trigger={result['trigger_unknown']}",
        f"Both arms including audits   est. USD {money(result['usd_experiment'])}",
        "Independent trials only. Replay does not authorize a live escalation.",
    ])


def handle(args, read_json, state_dir=None) -> dict:
    if args.action == "scout":
        from mao.orchestration.scouting import scout

        return scout(read_json(args.contract), args.file, args.role)
    if args.action == "optimize":
        from contextlib import closing, nullcontext
        from mao.db import MaoStore
        from mao.orchestration.automation import preview_workflow

        policy = read_json(args.policy)
        routing = policy.get("routing")
        learning = isinstance(routing, dict) and "learning" in routing
        with closing(MaoStore.open_readonly(state_dir)) if learning else nullcontext() as store:
            return preview_workflow(read_json(args.contract), policy, read_json(args.snapshot),
                                    read_json(args.proposal) if args.proposal else None, store=store)
    if args.action == "benchmark":
        from pathlib import Path
        from mao.orchestration.benchmark import replay_fallback, run_benchmark

        if args.replay_fallback:
            return replay_fallback(read_json(args.suite), Path(args.output_dir), *args.replay_fallback)
        return run_benchmark(read_json(args.suite), Path(args.output_dir), execute=args.execute)
    if args.action == "run":
        from pathlib import Path
        from mao.orchestration.automation import run_workflow

        return run_workflow(state_dir, read_json(args.contract), read_json(args.policy),
                            Path(args.output_dir), execute=args.execute)
    if args.action in ("register", "observe", "advance", "reconcile", "watch"):
        from mao.contracts import _coordinator_only
        from mao.db import MaoStore, open_store
        from mao.orchestration.live import (
            advance_workflow, load_bundle, observe_workflow, reconcile_workflow,
            register_workflow, validate_assignments, watch_workflow,
        )

        _coordinator_only("Live workflow commands require the coordinator")
        if args.action in ("register", "reconcile"):
            bundle = load_bundle(args.bundle, read_json)
            assignments = read_json(args.assignments)
            validate_assignments(bundle["plan"], assignments)
            store = open_store(state_dir)
            if args.action == "register":
                return register_workflow(store, bundle, assignments, args.request_id)
            return reconcile_workflow(store, args.run, bundle, assignments, args.request_id, args.expected_state_digest)
        store = MaoStore.open_readonly(state_dir)
        if args.action == "observe":
            return observe_workflow(store, args.run)
        if args.action == "advance":
            return advance_workflow(store, args.run)
        return watch_workflow(store, args.run, max_polls=args.max_polls, interval_seconds=args.interval)
    if args.action == "example":
        return example_contract()
    if args.action == "templates":
        return {"templates": list(TEMPLATES), "advisory_only": True}
    if args.action == "intake":
        return intake_request(read_json(args.input))
    plan = read_json(args.plan) if getattr(args, "plan", None) else None
    snapshot = read_json(args.snapshot) if getattr(args, "snapshot", None) else None
    if args.action == "request":
        return planner_request(read_json(args.contract), plan, snapshot, allow_solo=args.allow_solo)
    if args.action == "plan":
        result = create_plan(
            read_json(args.contract),
            read_json(args.proposal) if args.proposal else None,
            allow_solo=args.allow_solo,
        )
        require(args.intake or "requirements" not in result["contract"],
                "Traceable compilation requires the approved --intake")
        if args.intake:
            validate_intake(result["contract"], read_json(args.intake))
        return result
    if args.action == "validate":
        return validate_plan(plan)
    if args.action == "snapshot":
        return initial_snapshot(plan)
    if args.action == "revise":
        return revise_plan(plan, read_json(args.proposal), snapshot, args.reason)
    if args.action == "tick":
        return next_actions(plan, snapshot)
    if args.action == "feedback":
        from mao.orchestration.feedback import inspect_feedback

        return inspect_feedback(plan, args.node, read_json(args.file))
    catalog = read_json(args.catalog) if args.catalog else {"items": []}
    if args.action == "context":
        return build_context(plan, args.node, catalog, snapshot)
    return write_bundle(plan, catalog, args.output_dir, snapshot)
