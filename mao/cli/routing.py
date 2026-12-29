"""Routing, registry, evidence, shadow, probe, preflight, ledger, and pool CLI commands."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from mao import registry
from mao.cli.common import _format_table, _parse_csv_list, _print_output, _routing_file, open_cli_store
from mao.db import MaoStore
from mao.errors import ValidationError
from mao.evidence import (
    DEFAULT_WINDOW_DAYS,
    EVIDENCE_DIMENSIONS,
    EVIDENCE_ROLES,
    compute_stats,
    export_evidence,
    list_evidence,
    record_evidence,
)
from mao.models import FAILURE_CLASSES
from mao.preflight import DEFAULT_TTL, preflight
from mao.probes import (
    DEFAULT_BETA_L_DROP_THRESHOLD,
    DEFAULT_MAX_CASES,
    DEFAULT_MIN_DRIFT_N,
    DEFAULT_MIN_INTERVAL_DAYS,
    DEFAULT_PASS_RATE_DROP_THRESHOLD,
    DEFAULT_SUITE_VERSION,
    _strip_hidden_acceptance,
    get_probe_status,
    list_drift_events,
    list_probe_results,
    load_suite,
    plan_probe,
    record_probe_result,
    render_probe_spec,
    reset_probe_baseline,
)
from mao.routing_data import COLLECTION, identifier, validate_site
from mao.selector import plan
from mao.shadow import (
    PLAN_STATUSES,
    SHADOW_OUTCOMES,
    VALID_PATHS,
    comparison_report,
    list_comparisons,
    parse_actual_file,
    record_comparison,
    record_outcome,
    show_comparison,
)


def _open_store(state_dir: Path) -> MaoStore:
    return open_cli_store(state_dir)


def add_parsers(
    sub: Any, common: argparse.ArgumentParser, idempotent: argparse.ArgumentParser,
    *, only_group: str | None = None,
) -> None:
    if only_group is None or only_group == 'plan':
        p_plan = sub.add_parser("plan", parents=[common], help="Rank offline routing plans.")
        p_plan.add_argument("--requirement", required=True, help="Task requirement JSON file.")
        p_plan.add_argument("--snapshot", required=True, help="Frozen registry and evidence JSON file.")
        p_plan.add_argument("--strategy-version", required=True, help="Strategy version for replay.")

    if only_group is None or only_group == 'registry':
        p_registry = sub.add_parser("registry", parents=[common], help="Manage routing declarations.")
        registry_sub = p_registry.add_subparsers(dest="action", required=True)
        for action in ("create", "update", "show", "list", "delete", "import", "validate", "export", "snapshot"):
            command = registry_sub.add_parser(action, parents=[common], allow_abbrev=False)
            if action in ("create", "update", "show", "list", "delete"):
                command.add_argument("kind", choices=tuple(COLLECTION))
            if action in ("show", "delete"):
                command.add_argument("key")
            if action in ("create", "update", "import", "validate"):
                command.add_argument("--file", required=True, help="Entity or site JSON file.")
            if action == "snapshot":
                command.add_argument("--wave-id", default="default")
                command.add_argument("--preflight", action="append", default=[], metavar="HOST=FILE")
                command.add_argument("--inputs", help="JSON with external measurements and evidence.")
                command.add_argument("--evidence", help="Evidence JSON exported by 'mao evidence export'.")

    if only_group is None or only_group == 'evidence':
        p_evidence = sub.add_parser("evidence", parents=[common], help="Posterior evidence aggregation and export.")
        evidence_sub = p_evidence.add_subparsers(dest="action", required=True)

        p_ev_rec = evidence_sub.add_parser("record", parents=[common], allow_abbrev=False,
                                           help="Attribute a dispatch to a routing unit, dimension, task family and role.")
        p_ev_rec.add_argument("--dispatch", dest="dispatch_id", required=True, help="Existing dispatch ID.")
        p_ev_rec.add_argument("--unit", dest="unit_id", required=True, help="Routing unit ID.")
        p_ev_rec.add_argument("--task-family", required=True, help="Task family identifier.")
        p_ev_rec.add_argument("--role", choices=EVIDENCE_ROLES, required=True, help="Assigned role.")
        p_ev_rec.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, required=True, help="Capability or review metric.")
        p_ev_rec.add_argument("--effort", default=None, help="Effort tier (defaults to worker effort or 'default').")
        p_ev_rec.add_argument("--mode", default="default", help="Execution mode label (default: default).")
        p_ev_rec.add_argument("--deadline-seconds", type=float, default=None, help="Delivery deadline in seconds.")
        p_ev_rec.add_argument("--acceptance-version", default=None, help="Acceptance suite version tag.")
        p_ev_rec.add_argument("--difficulty", default=None, help="Task difficulty bucket.")
        p_ev_rec.add_argument("--cli-version", default=None, help="Observed CLI version tag.")
        p_ev_rec.add_argument("--notes", default="", help="Short non-sensitive attribution notes.")

        p_ev_list = evidence_sub.add_parser("list", parents=[common], allow_abbrev=False,
                                            help="List recorded dispatch evidence attributions.")
        p_ev_list.add_argument("--unit", dest="unit_id", default=None)
        p_ev_list.add_argument("--dispatch", dest="dispatch_id", default=None)
        p_ev_list.add_argument("--task-family", default=None)
        p_ev_list.add_argument("--role", choices=EVIDENCE_ROLES, default=None)
        p_ev_list.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
        p_ev_list.add_argument("--limit", type=int, default=50)

        p_ev_stats = evidence_sub.add_parser("stats", parents=[common], allow_abbrev=False,
                                             help="Compute windowed posterior quality, compliance, delivery and resource stats.")
        p_ev_stats.add_argument("--unit", dest="unit_id", default=None)
        p_ev_stats.add_argument("--task-family", default=None)
        p_ev_stats.add_argument("--role", choices=EVIDENCE_ROLES, default=None)
        p_ev_stats.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
        p_ev_stats.add_argument("--effort", default=None)
        p_ev_stats.add_argument("--mode", default=None)
        p_ev_stats.add_argument("--acceptance-version", default=None)
        p_ev_stats.add_argument("--difficulty", default=None)
        p_ev_stats.add_argument("--cli-version", default=None)
        p_ev_stats.add_argument("--wave-id", default="default")
        p_ev_stats.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS)
        p_ev_stats.add_argument("--as-of", default=None, help="Reference UTC ISO timestamp for replay.")

        p_ev_export = evidence_sub.add_parser("export", parents=[common], allow_abbrev=False,
                                              help="Export Batch 3 selector-ready evidence JSON for a task family.")
        p_ev_export.add_argument("--task-family", required=True)
        p_ev_export.add_argument("--role", choices=EVIDENCE_ROLES, default=None)
        p_ev_export.add_argument("--unit", dest="unit_id", default=None)
        p_ev_export.add_argument("--mode", default=None)
        p_ev_export.add_argument("--deadline-seconds", type=float, default=None)
        p_ev_export.add_argument("--acceptance-version", default=None)
        p_ev_export.add_argument("--difficulty", default=None)
        p_ev_export.add_argument("--cli-version", default=None)
        p_ev_export.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS)
        p_ev_export.add_argument("--as-of", default=None, help="Reference UTC ISO timestamp for replay.")
        p_ev_export.add_argument("--measurements", default=None,
                                 help="Optional node measurements JSON to include alongside evidence.")

    if only_group is None or only_group == 'shadow':
        p_shadow = sub.add_parser("shadow", parents=[common],
                                  help="Record and report shadow plan recommendation comparisons.")
        shadow_sub = p_shadow.add_subparsers(dest="action", required=True)

        workflow = shadow_sub.add_parser("workflow", parents=[common], allow_abbrev=False,
                                         help="Compare recorded workflow routes and verified outcomes read-only.")
        workflow.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS)
        workflow.add_argument("--run")
        workflow.add_argument("--role")
        workflow.add_argument("--task-family", choices=("report", "coding"))
        workflow.add_argument("--details", action="store_true", help="Include one row per registered worker.")

        p_sh_rec = shadow_sub.add_parser("record", parents=[common], allow_abbrev=False,
                                         help="Record a plan recommendation vs actual chosen assignment.")
        p_sh_rec.add_argument("--plan-file", required=True, help="JSON output from 'mao plan'.")
        p_sh_rec.add_argument("--actual-file", default=None, help="JSON describing actual chosen assignment.")
        p_sh_rec.add_argument("--actual-path", choices=VALID_PATHS, default=None, help="Actual execution path.")
        p_sh_rec.add_argument("--actual-role", action="append", default=[], metavar="ROLE=UNIT[:EFFORT]",
                              help="Actual role assignment (repeatable).")
        p_sh_rec.add_argument("--actual-frozen", action="store_true", default=False,
                              help="Coordinator also froze / did not dispatch.")
        p_sh_rec.add_argument("--task", dest="task_id", default=None, help="Optional existing task ID.")
        p_sh_rec.add_argument("--dispatch", dest="dispatch_id", default=None, help="Optional existing dispatch ID.")
        p_sh_rec.add_argument("--task-family", default=None, help="Task family label.")
        p_sh_rec.add_argument("--risk", choices=("low", "normal", "high"), default=None, help="Task risk level.")
        p_sh_rec.add_argument("--override-reason", default="", help="Rationale when differing from plan.")
        p_sh_rec.add_argument("--outcome", choices=SHADOW_OUTCOMES, default=None, help="Observed outcome if known.")
        p_sh_rec.add_argument("--outcome-notes", default="", help="Optional outcome notes.")
        p_sh_rec.add_argument("--id", dest="comparison_id", default=None, help="Explicit comparison ID.")

        p_sh_out = shadow_sub.add_parser("outcome", parents=[common], allow_abbrev=False,
                                         help="Record the final outcome on an existing shadow comparison.")
        p_sh_out.add_argument("comparison_id")
        p_sh_out.add_argument("--outcome", choices=SHADOW_OUTCOMES, required=True)
        p_sh_out.add_argument("--notes", default="")

        p_sh_show = shadow_sub.add_parser("show", parents=[common], allow_abbrev=False,
                                          help="Show a recorded shadow comparison.")
        p_sh_show.add_argument("comparison_id")

        p_sh_list = shadow_sub.add_parser("list", parents=[common], allow_abbrev=False,
                                          help="List recorded shadow comparisons.")
        p_sh_list.add_argument("--task-family", default=None)
        p_sh_list.add_argument("--strategy-version", default=None)
        p_sh_list.add_argument("--plan-status", choices=PLAN_STATUSES, default=None)
        p_sh_list.add_argument("--outcome", choices=SHADOW_OUTCOMES, default=None)
        p_sh_list.add_argument("--disagreements-only", action="store_true", default=False)
        p_sh_list.add_argument("--limit", type=int, default=50)

        p_sh_rep = shadow_sub.add_parser("report", parents=[common], allow_abbrev=False,
                                         help="Summarize shadow hit rate, outcome breakdown and disagreements.")
        p_sh_rep.add_argument("--task-family", default=None)
        p_sh_rep.add_argument("--strategy-version", default=None)
        p_sh_rep.add_argument("--plan-status", choices=PLAN_STATUSES, default=None)
        p_sh_rep.add_argument("--outcome", choices=SHADOW_OUTCOMES, default=None)
        p_sh_rep.add_argument("--window-days", type=int, default=None)
        p_sh_rep.add_argument("--as-of", default=None)

    # ---- probe ----
    if only_group is None or only_group == 'probe':
        p_probe = sub.add_parser("probe", parents=[common], help="Cheap-pool drift probe planning, recording, and status.")
        probe_sub = p_probe.add_subparsers(dest="action", required=True)

        p_pr_suite = probe_sub.add_parser("suite", parents=[common], allow_abbrev=False,
                                          help="Verify and inspect a versioned probe suite without opening the DB.")
        p_pr_suite.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
        p_pr_suite.add_argument("--suite-file", default=None)
        p_pr_suite.add_argument("--expected-sha256", default=None)
        p_pr_suite.add_argument("--include-acceptance", action="store_true", default=False)

        p_pr_spec = probe_sub.add_parser("spec", parents=[common], allow_abbrev=False,
                                         help="Render the report TaskSpec for a probe case.")
        p_pr_spec.add_argument("--workspace-id", required=True)
        p_pr_spec.add_argument("--unit", dest="unit_id", required=True)
        p_pr_spec.add_argument("--effort", default="default")
        p_pr_spec.add_argument("--case", dest="case_id", required=True)
        p_pr_spec.add_argument("--probe-run", dest="probe_run_id", required=True)
        p_pr_spec.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
        p_pr_spec.add_argument("--suite-file", default=None)
        p_pr_spec.add_argument("--expected-sha256", default=None)

        p_pr_plan = probe_sub.add_parser("plan", parents=[common], allow_abbrev=False,
                                         help="Check drift probe eligibility and due cases (read-only unless --reserve).")
        p_pr_plan.add_argument("--unit", dest="unit_id", required=True)
        p_pr_plan.add_argument("--effort", default=None)
        p_pr_plan.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
        p_pr_plan.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
        p_pr_plan.add_argument("--suite-file", default=None)
        p_pr_plan.add_argument("--expected-sha256", default=None)
        p_pr_plan.add_argument("--min-interval-days", type=float, default=DEFAULT_MIN_INTERVAL_DAYS)
        p_pr_plan.add_argument("--max-cases", type=int, default=DEFAULT_MAX_CASES)
        p_pr_plan.add_argument("--case", dest="case_ids", action="append", default=None)
        p_pr_plan.add_argument("--as-of", default=None)
        p_pr_plan.add_argument("--approver", default=None)
        p_pr_plan.add_argument("--approval-reason", default=None)
        p_pr_plan.add_argument("--approval-expiry", default=None)
        p_pr_plan.add_argument("--reserve", action="store_true", default=False,
                               help="Opt-in: reserve 1 pool unit via existing pool transaction (never dispatches).")
        p_pr_plan.add_argument("--plan-id", default=None)
        p_pr_plan.add_argument("--wave-id", default="default")
        p_pr_plan.add_argument("--probe-run-id", default=None)
        p_pr_plan.add_argument("--include-acceptance", action="store_true", default=False)

        p_pr_rec = probe_sub.add_parser("record", parents=[common], allow_abbrev=False,
                                        help="Record a probe case result tied to a dispatch and evaluate drift.")
        p_pr_rec.add_argument("--dispatch", dest="dispatch_id", required=True)
        p_pr_rec.add_argument("--unit", dest="unit_id", required=True)
        p_pr_rec.add_argument("--case", dest="case_id", required=True)
        p_pr_rec.add_argument("--probe-run", dest="probe_run_id", required=True)
        p_pr_rec.add_argument("--effort", default=None)
        p_pr_rec.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
        p_pr_rec.add_argument("--suite-file", default=None)
        p_pr_rec.add_argument("--expected-sha256", default=None)
        p_pr_rec.add_argument("--approver", default=None)
        p_pr_rec.add_argument("--approval-reason", default=None)
        p_pr_rec.add_argument("--approval-expiry", default=None)
        p_pr_rec.add_argument("--notes", default="")
        p_pr_rec.add_argument("--min-drift-n", type=int, default=DEFAULT_MIN_DRIFT_N)
        p_pr_rec.add_argument("--pass-rate-drop", type=float, default=DEFAULT_PASS_RATE_DROP_THRESHOLD)
        p_pr_rec.add_argument("--beta-l-drop", type=float, default=DEFAULT_BETA_L_DROP_THRESHOLD)

        p_pr_st = probe_sub.add_parser("status", parents=[common], allow_abbrev=False,
                                       help="Show probe baselines and stale freeze status.")
        p_pr_st.add_argument("--unit", dest="unit_id", default=None)
        p_pr_st.add_argument("--effort", default=None)
        p_pr_st.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
        p_pr_st.add_argument("--suite-version", default=None)
        p_pr_st.add_argument("--stale-only", action="store_true", default=False)

        p_pr_ls = probe_sub.add_parser("list", parents=[common], allow_abbrev=False,
                                       help="List recorded probe results.")
        p_pr_ls.add_argument("--unit", dest="unit_id", default=None)
        p_pr_ls.add_argument("--probe-run", dest="probe_run_id", default=None)
        p_pr_ls.add_argument("--suite-version", default=None)
        p_pr_ls.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
        p_pr_ls.add_argument("--limit", type=int, default=50)

        p_pr_rst = probe_sub.add_parser("reset-baseline", parents=[common], allow_abbrev=False,
                                        help="Explicitly reset a probe baseline and clear stale freeze with audit trail.")
        p_pr_rst.add_argument("--unit", dest="unit_id", required=True)
        p_pr_rst.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, required=True)
        p_pr_rst.add_argument("--reason", required=True)
        p_pr_rst.add_argument("--effort", default="default")
        p_pr_rst.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
        p_pr_rst.add_argument("--actor", default="coordinator")
        p_pr_rst.add_argument("--from-run", dest="from_run_id", default=None)
        p_pr_rst.add_argument("--clear-baseline", action="store_true", default=False)

        p_pr_ev = probe_sub.add_parser("events", parents=[common], allow_abbrev=False,
                                       help="List drift freeze, recovery, and baseline reset audit events.")
        p_pr_ev.add_argument("--unit", dest="unit_id", default=None)
        p_pr_ev.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
        p_pr_ev.add_argument("--suite-version", default=None)
        p_pr_ev.add_argument("--limit", type=int, default=50)

    # ---- worktree ----
    if only_group is None or only_group == 'preflight':
        p_preflight = sub.add_parser("preflight", parents=[common], help="Probe local agent CLIs.")
        p_preflight.add_argument("--refresh", action="store_true", help="Bypass the cached probes.")
        p_preflight.add_argument(
            "--ttl", type=float, default=DEFAULT_TTL, help="Cache lifetime in seconds (default: 300)."
        )

    if only_group is None or only_group == 'ledger':
        p_ledger = sub.add_parser("ledger", parents=[common], help="Record and query failure signals.")
        ledger_sub = p_ledger.add_subparsers(dest="action", required=True)
        for action in ("record", "list"):
            p_entry = ledger_sub.add_parser(action, parents=[common])
            p_entry.add_argument(
                "--class", dest="failure_class", choices=FAILURE_CLASSES, required=action == "record"
            )
            p_entry.add_argument("--dispatch", dest="dispatch_id", help="Existing dispatch ID.")
            if action == "record":
                p_entry.add_argument("--reason", required=True, help="Short, non-sensitive evidence.")
            else:
                p_entry.add_argument("--limit", type=int, default=50, help="Newest entries (default: 50).")

    if only_group is None or only_group == 'pool':
        p_pool = sub.add_parser("pool", parents=[common], help="Manage shared quota pools.")
        pool_sub = p_pool.add_subparsers(dest="action", required=True)
        p_create = pool_sub.add_parser("create", parents=[common], help="Create a quota pool.")
        p_create.add_argument("--id", dest="pool_id", required=True)
        p_create.add_argument("--max-lanes", type=int, required=True)
        p_create.add_argument("--per-wave-cap", type=int, help="Maximum cumulative units per wave.")
        p_create.add_argument("--scarcity", default="low")
        p_create.add_argument("--reserve-floor", type=int, default=0)
        pool_sub.add_parser("list", parents=[common], help="List pools and active lane counts.")
        for action in ("show", "reserve", "release", "cooldown"):
            p_action = pool_sub.add_parser(action, parents=[common])
            p_action.add_argument("pool_id")
            if action in ("reserve", "release"):
                p_action.add_argument("--plan-id", required=True)
            if action == "reserve":
                p_action.add_argument("--units", type=int, default=1, help="Lanes to reserve (default: 1).")
                p_action.add_argument("--wave-id", default="default", help="Wave name (default: default).")
                p_action.add_argument("--adjudication", action="store_true", help="Allow use of the reserve floor.")
            if action == "cooldown":
                p_action.add_argument("--seconds", required=True, type=int, help="Set cooldown, 0 to clear.")

    # ---- run ----


def _handle_preflight(args: argparse.Namespace, state_dir: Path, *, as_json: bool) -> int:
    result = preflight(state_dir, ttl=args.ttl, refresh=args.refresh)
    rows = []
    for name, agent in result["agents"].items():
        config = {True: "present", False: "absent", None: "unknown"}[agent["login_probe"]["present"]]
        support = {True: "yes", False: "no", None: "unknown"}[agent["headless_supported"]]
        rows.append([
            name, agent["path"] or "(not found)", agent["version"] or "unknown",
            agent["login_state"], config, support, agent["headless_mode"],
        ])
    table = _format_table(["AGENT", "BINARY", "VERSION", "LOGIN", "CONFIG", "HEADLESS", "MODE"], rows)
    summary = f"cached_at={result['cached_at']} from_cache={result['from_cache']} ttl={args.ttl}s"
    _print_output(result, as_json=as_json, human_text=f"{summary}\n{table}")
    return 0


def _registry_command(args: argparse.Namespace, state_dir: Path) -> dict:
    item = _routing_file(args.file) if hasattr(args, "file") else None
    if args.action == "validate":
        index = validate_site(item)
        return {"valid": True, "counts": {k: len(v) for k, v in index.items()}}
    store = _open_store(state_dir)
    if args.action == "import":
        return registry.import_site(store, item)
    if args.action == "export":
        return registry.export_site(store)
    if args.action == "snapshot":
        reports = {}
        for pair in args.preflight:
            host, _, path = pair.partition("=")
            if not path or host in reports:
                raise ValidationError("Provide --preflight HOST=FILE once per host")
            reports[identifier(host, "host")] = _routing_file(path)
        inputs = _routing_file(args.inputs) if args.inputs else {}
        if getattr(args, "evidence", None):
            if "evidence" in inputs:
                raise ValidationError("Provide evidence in either --inputs or --evidence, not both")
            ev_file = _routing_file(args.evidence)
            if "measurements" in ev_file:
                raise ValidationError(
                    "Pass a combined measurements+evidence file via --inputs instead of --evidence"
                )
            ev_payload = ev_file["evidence"] if set(ev_file.keys()) == {"evidence"} else ev_file
            inputs = dict(inputs, evidence=ev_payload)
        return registry.snapshot(store, args.wave_id, reports, inputs)
    return registry.entity(store, args.action, args.kind, key=getattr(args, "key", None), item=item)


def _parse_actual_roles(items: list[str]) -> dict[str, dict[str, str]]:
    roles: dict[str, dict[str, str]] = {}
    for entry in items:
        role, sep, rhs = entry.partition("=")
        if not sep or not role or not rhs:
            raise ValidationError(f"Expected ROLE=UNIT[:EFFORT], got {entry!r}")
        if role in roles:
            raise ValidationError(f"Duplicate --actual-role for {role!r}")
        parts = rhs.split(":")
        if len(parts) > 2 or not parts[0] or (len(parts) == 2 and not parts[1]):
            raise ValidationError(f"Expected ROLE=UNIT[:EFFORT], got {entry!r}")
        roles[role] = {"unit_id": parts[0], "effort": parts[1] if len(parts) == 2 else "default"}
    return roles


def _handle_evidence(args: argparse.Namespace, store: MaoStore, as_json: bool) -> int:
    action = args.action
    if action == "record":
        data = record_evidence(
            store,
            dispatch_id=args.dispatch_id,
            unit_id=args.unit_id,
            task_family=args.task_family,
            role=args.role,
            dimension=args.dimension,
            effort=args.effort,
            mode=args.mode,
            deadline_seconds=args.deadline_seconds,
            acceptance_version=args.acceptance_version,
            difficulty=args.difficulty,
            cli_version=args.cli_version,
            notes=args.notes,
        )
        verb = "Replayed" if data["replayed"] else "Recorded"
        summary = (
            f"{verb} evidence attribution {data['attribution_id']} "
            f"(dispatch={data['dispatch_id']}, unit={data['unit_id']}, "
            f"dim={data['dimension']}, family={data['task_family']}, role={data['role']})"
        )
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "list":
        rows = list_evidence(
            store,
            unit_id=args.unit_id,
            dispatch_id=args.dispatch_id,
            task_family=args.task_family,
            role=args.role,
            dimension=args.dimension,
            limit=args.limit,
        )
        table = _format_table(
            ["ID", "DISPATCH", "UNIT", "EFFORT", "FAMILY", "ROLE", "DIMENSION", "VERDICT"],
            [
                [
                    str(r["attribution_id"]),
                    r["dispatch_id"],
                    r["unit_id"],
                    r["effort"],
                    r["task_family"],
                    r["role"],
                    r["dimension"],
                    r["verdict"] or "-",
                ]
                for r in rows
            ],
        )
        _print_output({"attributions": rows}, as_json=as_json, human_text=table)
        return 0
    if action == "stats":
        data = compute_stats(
            store,
            unit_id=args.unit_id,
            task_family=args.task_family,
            role=args.role,
            dimension=args.dimension,
            effort=args.effort,
            mode=args.mode,
            acceptance_version=args.acceptance_version,
            difficulty=args.difficulty,
            cli_version=args.cli_version,
            wave_id=args.wave_id,
            window_days=args.window_days,
            as_of=args.as_of,
        )
        q_table = _format_table(
            ["UNIT", "EFFORT", "FAMILY", "ROLE", "DIMENSION", "S/N", "L", "ORD", "HIGH"],
            [
                [
                    q["unit_id"],
                    q["effort"],
                    q["task_family"],
                    q["role"],
                    q["dimension"],
                    f"{q['s']}/{q['n']}",
                    f"{q['L']:.3f}",
                    "pass" if q["gates"]["ordinary"]["passed"] else "fail",
                    "pass" if q["gates"]["high"]["passed"] else "fail",
                ]
                for q in data["quality"]
            ],
        )
        header = f"Window: {data['window']['since']} .. {data['window']['as_of']} ({data['window']['window_days']}d)"
        _print_output(data, as_json=as_json, human_text=f"{header}\n{q_table}")
        return 0
    if action == "export":
        measurements = _routing_file(args.measurements) if args.measurements else None
        data = export_evidence(
            store,
            task_family=args.task_family,
            role=args.role,
            unit_id=args.unit_id,
            mode=args.mode,
            deadline_seconds=args.deadline_seconds,
            acceptance_version=args.acceptance_version,
            difficulty=args.difficulty,
            cli_version=args.cli_version,
            window_days=args.window_days,
            as_of=args.as_of,
            measurements=measurements,
        )
        _print_output(data, as_json=as_json)
        return 0
    raise ValidationError(f"Unsupported evidence action: {action!r}")


def workflow_shadow_summary(report):
    def rate(value):
        return "-" if value is None else f"{value:.1%}"

    actual = report["actual"]
    header = (f"Workflow shadow   runs={report['runs']}   dispatches={actual['dispatches']}   "
              f"graded={actual['graded']}   pass among graded={rate(actual['graded_pass_rate'])}")
    if not actual["dispatches"]:
        return header + "\nNo matching observations. Enable routing.learning in a workflow policy to collect them."
    choices = _format_table(
        ["STRATEGY", "COVERAGE", "AGREEMENT", "DISAGREED", "ABSTAINED"],
        [[name, rate(rec["coverage"]), rate(rec["agreement"]),
          str(rec["actual_outcomes"]["disagreed"]["dispatches"]),
          str(rec["actual_outcomes"]["abstained"]["dispatches"])]
         for name, rec in report["strategies"].items()],
    )
    workers = _format_table(
        ["EXECUTED UNIT", "MODEL", "EFFORT", "GRADED/TOTAL", "PASS", "P90(s)", "INPUT", "OUTPUT", "USAGE N"],
        [[r["unit_id"], r["model"], r["effort"], f"{r['graded']}/{r['dispatches']}",
          rate(r["graded_pass_rate"]), *[str(r[k]) if r[k] is not None else "-"
                                       for k in ("p90_seconds", "input_tokens", "output_tokens", "usage_reported")]]
         for r in report["by_target"]],
    )
    readiness = _format_table(
        ["COHORT", "ROLE", "STRATEGY", "GRADED", "DIFFERENT", "COVERAGE", "CONTROLLED TRIAL"],
        [[group["cohort"][:12], group["role"], name, str(check["graded_pairs"]), str(check["disagreements"]),
          rate(check["coverage"]), "ready" if check["ready_for_controlled_trial"] else "hold"]
         for group in report["cohorts"] for name, check in group["readiness"].items()],
    )
    return "\n\n".join([header, choices, workers, readiness, report["interpretation"]])


def _handle_shadow(args: argparse.Namespace, store: MaoStore, as_json: bool) -> int:
    action = args.action
    if action == "record":
        plan_data = _routing_file(args.plan_file)
        has_inline = bool(args.actual_path or args.actual_role or args.actual_frozen)
        if args.actual_file and has_inline:
            raise ValidationError("Provide either --actual-file or inline --actual-* flags, not both")
        if not args.actual_file and not has_inline:
            raise ValidationError("Provide actual assignment via --actual-file, --actual-frozen, or --actual-path/--actual-role")
        if args.actual_file:
            act_path, act_roles, act_frozen = parse_actual_file(_routing_file(args.actual_file))
        else:
            act_frozen = bool(args.actual_frozen)
            act_path = args.actual_path
            act_roles = _parse_actual_roles(args.actual_role) if args.actual_role else None
        data = record_comparison(
            store,
            plan_data=plan_data,
            actual_path=act_path,
            actual_roles=act_roles,
            actual_frozen=act_frozen,
            task_id=args.task_id,
            dispatch_id=args.dispatch_id,
            task_family=args.task_family,
            risk=args.risk,
            override_reason=args.override_reason,
            outcome=args.outcome,
            outcome_notes=args.outcome_notes,
            comparison_id=args.comparison_id,
        )
        match_str = "HIT" if data["exact_match"] else f"DISAGREE ({','.join(data['disagreement_reasons'])})"
        summary = f"Recorded shadow comparison {data['comparison_id']}: {match_str}"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "outcome":
        data = record_outcome(store, args.comparison_id, outcome=args.outcome, notes=args.notes)
        verb = "Replayed" if data["replayed"] else "Recorded"
        summary = f"{verb} outcome {data['outcome']} on {data['comparison_id']}"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "show":
        data = show_comparison(store, args.comparison_id)
        _print_output(data, as_json=as_json)
        return 0
    if action == "list":
        rows = list_comparisons(
            store,
            task_family=args.task_family,
            strategy_version=args.strategy_version,
            plan_status=args.plan_status,
            outcome=args.outcome,
            disagreements_only=bool(args.disagreements_only),
            limit=args.limit,
        )
        table = _format_table(
            ["ID", "STATUS", "MATCH", "FAMILY", "OUTCOME", "REASONS"],
            [
                [
                    r["comparison_id"],
                    r["plan_status"],
                    "hit" if r["exact_match"] else "diff",
                    r["task_family"] or "-",
                    r["outcome"] or "pending",
                    ",".join(r["disagreement_reasons"]) or "-",
                ]
                for r in rows
            ],
        )
        _print_output({"comparisons": rows}, as_json=as_json, human_text=table)
        return 0
    if action == "report":
        data = comparison_report(
            store,
            task_family=args.task_family,
            strategy_version=args.strategy_version,
            plan_status=args.plan_status,
            outcome=args.outcome,
            window_days=args.window_days,
            as_of=args.as_of,
        )
        rate = f"{data['hit_rate']:.1%}" if data["hit_rate"] is not None else "n/a"
        header = (
            f"Shadow report: total={data['total']} hits={data['hits']} "
            f"disagreements={data['disagreements_count']} hit_rate={rate}"
        )
        table = _format_table(
            ["ID", "PLAN_STATUS", "FAMILY", "OUTCOME", "DISAGREEMENT"],
            [
                [
                    d["comparison_id"],
                    d["plan_status"],
                    d["task_family"] or "-",
                    d["outcome"] or "pending",
                    ",".join(d["disagreement_reasons"]),
                ]
                for d in data["disagreements"]
            ],
        )
        _print_output(data, as_json=as_json, human_text=f"{header}\n{table}")
        return 0
    raise ValidationError(f"Unsupported shadow action: {action!r}")


def _handle_probe_suite(args: argparse.Namespace, *, as_json: bool) -> int:
    suite = load_suite(
        suite_version=args.suite_version,
        suite_file=args.suite_file,
        expected_sha256=args.expected_sha256,
    )
    out = dict(suite)
    out["cases"] = [
        _strip_hidden_acceptance(c, include_acceptance=bool(args.include_acceptance))
        for c in suite["cases"]
    ]
    table = _format_table(
        ["CASE_ID", "DIMENSION", "TASK_FAMILY", "ROLE", "DIFFICULTY"],
        [[c["case_id"], c["dimension"], c["task_family"], c["role"], c["difficulty"]] for c in out["cases"]],
    )
    header = f"Probe suite {out['suite_version']} sha256={out['suite_sha256']} ({len(out['cases'])} cases)"
    _print_output(out, as_json=as_json, human_text=f"{header}\n{table}")
    return 0


def _handle_probe(args: argparse.Namespace, store: MaoStore, as_json: bool) -> int:
    action = args.action
    if action == "plan":
        data = plan_probe(
            store,
            unit_id=args.unit_id,
            effort=args.effort,
            dimension=args.dimension,
            suite_version=args.suite_version,
            suite_file=args.suite_file,
            expected_sha256=args.expected_sha256,
            min_interval_days=args.min_interval_days,
            max_cases=args.max_cases,
            case_ids=args.case_ids,
            as_of=args.as_of,
            approver=args.approver,
            approval_reason=args.approval_reason,
            approval_expiry=args.approval_expiry,
            reserve=bool(args.reserve),
            plan_id=args.plan_id,
            wave_id=args.wave_id,
            probe_run_id=args.probe_run_id,
            include_acceptance=bool(args.include_acceptance),
        )
        summary = (
            f"Probe plan unit={data['unit_id']} ({data['effort']}) eligible={data['eligible']} "
            f"due={data['due']} cases={len(data['cases'])} reserved={data['reserved']}"
        )
        if data["reasons"]:
            summary += f" reasons={','.join(data['reasons'])}"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "record":
        data = record_probe_result(
            store,
            dispatch_id=args.dispatch_id,
            unit_id=args.unit_id,
            case_id=args.case_id,
            probe_run_id=args.probe_run_id,
            effort=args.effort,
            suite_version=args.suite_version,
            suite_file=args.suite_file,
            expected_sha256=args.expected_sha256,
            approver=args.approver,
            approval_reason=args.approval_reason,
            approval_expiry=args.approval_expiry,
            notes=args.notes,
            min_drift_n=args.min_drift_n,
            pass_rate_drop_threshold=args.pass_rate_drop,
            beta_l_drop_threshold=args.beta_l_drop,
        )
        pr = data["probe_result"]
        verb = "Replayed" if data["replayed"] else "Recorded"
        summary = (
            f"{verb} probe result {pr['probe_result_id']} (run={pr['probe_run_id']}, "
            f"case={pr['case_id']}, verdict={pr['verdict']}, dup={pr['is_duplicate_case']})"
        )
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "status":
        rows = get_probe_status(
            store,
            unit_id=args.unit_id,
            effort=args.effort,
            dimension=args.dimension,
            suite_version=args.suite_version,
            stale_only=bool(args.stale_only),
        )
        table = _format_table(
            ["UNIT", "EFFORT", "DIMENSION", "SUITE", "BASE", "LATEST", "STALE", "REASON"],
            [
                [
                    r["unit_id"],
                    r["effort"],
                    r["dimension"],
                    r["suite_version"],
                    f"{r['baseline']['s']}/{r['baseline']['n']}",
                    f"{r['latest']['s']}/{r['latest']['n']}",
                    "YES" if r["stale"] else "no",
                    r["stale_reason"] or "-",
                ]
                for r in rows
            ],
        )
        _print_output({"baselines": rows}, as_json=as_json, human_text=table)
        return 0
    if action == "list":
        rows = list_probe_results(
            store,
            unit_id=args.unit_id,
            probe_run_id=args.probe_run_id,
            suite_version=args.suite_version,
            dimension=args.dimension,
            limit=args.limit,
        )
        table = _format_table(
            ["ID", "RUN", "DISPATCH", "UNIT", "CASE", "VERDICT", "DUP", "EXCLUDED"],
            [
                [
                    str(r["probe_result_id"]),
                    r["probe_run_id"],
                    r["dispatch_id"],
                    r["unit_id"],
                    r["case_id"],
                    r["verdict"],
                    "yes" if r["is_duplicate_case"] else "no",
                    r["exclusion_reason"] or "-",
                ]
                for r in rows
            ],
        )
        _print_output({"results": rows}, as_json=as_json, human_text=table)
        return 0
    if action == "reset-baseline":
        data = reset_probe_baseline(
            store,
            unit_id=args.unit_id,
            dimension=args.dimension,
            reason=args.reason,
            effort=args.effort,
            suite_version=args.suite_version,
            actor=args.actor,
            from_run_id=args.from_run_id,
            clear_baseline=bool(args.clear_baseline),
        )
        summary = (
            f"Reset probe baseline for {args.unit_id} ({args.effort}) {args.dimension} "
            f"[cleared={data['cleared']}]"
        )
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "events":
        rows = list_drift_events(
            store,
            unit_id=args.unit_id,
            dimension=args.dimension,
            suite_version=args.suite_version,
            limit=args.limit,
        )
        table = _format_table(
            ["ID", "TYPE", "UNIT", "DIMENSION", "RUN", "ACTOR", "REASON"],
            [
                [
                    str(r["event_id"]),
                    r["event_type"],
                    r["unit_id"],
                    r["dimension"],
                    r["probe_run_id"] or "-",
                    r["actor"],
                    r["reason"][:50],
                ]
                for r in rows
            ],
        )
        _print_output({"events": rows}, as_json=as_json, human_text=table)
        return 0
    raise ValidationError(f"Unsupported probe action: {action!r}")


def handle(args: argparse.Namespace, store: MaoStore, *, as_json: bool) -> int:
    group = args.group
    action = getattr(args, "action", None)
    if group == "probe":
        return _handle_probe(args, store, as_json)
    if group == "evidence":
        return _handle_evidence(args, store, as_json)
    if group == "shadow":
        return _handle_shadow(args, store, as_json)
    if group == "ledger":
        if action == "record":
            entry = store.record_failure(args.failure_class, args.reason, dispatch_id=args.dispatch_id)
            _print_output(
                entry, as_json=as_json,
                human_text=f"Recorded {entry['failure_class']} as entry {entry['entry_id']}",
            )
        else:
            entries = store.list_failures(
                failure_class=args.failure_class, dispatch_id=args.dispatch_id, limit=args.limit,
            )
            table = _format_table(
                ["ID", "CLASS", "DISPATCH", "SOURCE", "CREATED_AT", "REASON"],
                [[str(e["entry_id"]), e["failure_class"], e["dispatch_id"] or "-",
                  e["source"], e["created_at"], e["reason"]] for e in entries],
            )
            _print_output({"entries": entries}, as_json=as_json, human_text=table)
        return 0

    if group == "pool":
        if action in ("reserve", "release"):
            if action == "reserve":
                reservation = store.reserve_pool(
                    args.pool_id, args.plan_id, units=args.units, wave_id=args.wave_id,
                    adjudication=args.adjudication,
                )
            else:
                reservation = store.release_pool(args.pool_id, args.plan_id)
            state = "released" if reservation["released_at"] else "reserved"
            summary = (
                f"{reservation['pool_id']} / {reservation['plan_id']}: {state} "
                f"{reservation['units']} unit(s) in wave {reservation['wave_id']}"
            )
            if reservation["replayed"]:
                summary += " (replayed)"
            _print_output(reservation, as_json=as_json, human_text=summary)
            return 0
        if action == "list":
            pools = store.list_pools()
        elif action == "create":
            pools = [store.create_pool(
                args.pool_id, args.max_lanes, per_wave_cap=args.per_wave_cap,
                scarcity=args.scarcity, reserve_floor=args.reserve_floor,
            )]
        elif action == "cooldown":
            pools = [store.cooldown_pool(args.pool_id, args.seconds)]
        else:
            pools = [store.get_pool(args.pool_id)]
        table = _format_table(
            ["POOL", "ACTIVE", "MAX_LANES", "WAVE_CAP", "COOLDOWN_UNTIL"],
            [[p["pool_id"], str(p["active_units"]), str(p["max_lanes"]),
              str(p["per_wave_cap"] or "-"), p["cooldown_until"] or "-"] for p in pools],
        )
        _print_output({"pools": pools} if action == "list" else pools[0], as_json=as_json, human_text=table)
        return 0


    raise ValidationError(f"Unknown routing command: {group}")
