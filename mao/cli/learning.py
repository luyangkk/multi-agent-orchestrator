"""Inspect historical labels and export JSONL without launching workflows."""

from contextlib import closing
from pathlib import Path

from mao.cli.common import _format_table, _print_output
from mao.db import MaoStore
from mao.errors import BlockedError
from mao.evidence import DEFAULT_WINDOW_DAYS
from mao.orchestration import dataset, shadow
from mao.orchestration.automation import preview_workflow
from mao.orchestration.automation_io import read_json


def add_parsers(sub, common):
    parser = sub.add_parser("learning", parents=[common], help="Inspect and export verified workflow samples.")
    actions = parser.add_subparsers(dest="action", required=True)
    for action, help_text in (("status", "Show eligible labels, exclusions and per-group ML validation."),
                              ("evaluate", "Compare advisory predictors on earlier verified workflows."),
                              ("export", "Write eligible samples to a new private JSONL file.")):
        command = actions.add_parser(action, parents=[common], allow_abbrev=False, help=help_text)
        command.add_argument("--window-days", default=DEFAULT_WINDOW_DAYS, type=int,
                             help=f"Look back 1 to {DEFAULT_WINDOW_DAYS} days (default {DEFAULT_WINDOW_DAYS}).")
        if action == "status":
            command.add_argument("--preview", type=Path, metavar="DIR",
                                 help="Diagnose a saved contract, policy and snapshot without launching workers.")
        elif action == "export":
            command.add_argument("--output", required=True, type=Path, help="New JSONL file. Never overwrites.")
            command.add_argument("--anonymize", action="store_true",
                                 help="Replace identifiers, remove absolute timestamps and coarsen measurements.")


def diagnose(store, contract, policy, snapshot, proposal=None, *, window_days=DEFAULT_WINDOW_DAYS):
    result = dataset.status(store, window_days=window_days)
    observations = shadow.report(store, window_days=window_days)
    result["shadow"] = {"registrations": observations["actual"]["dispatches"],
                        "ml_abstentions": observations["strategies"]["ml"]["abstentions"]}
    try:
        preview = preview_workflow(contract, policy, snapshot, proposal, store=store, compare_ranking=True)
    except BlockedError as exc:
        result["preview"] = {"status": "blocked", "reason": exc.message, "details": exc.details}
    else:
        learning = preview["decision"].get("learning")
        result["ranking_comparison"] = preview.get("ranking_comparison")
        result["preview"] = {"status": "feasible", "recording": policy["routing"].get("record_evidence", False),
                             "mode": learning["mode"] if learning else None,
                             "fallback": learning.get("fallback") if learning else None}
    return result


def _summary(result):
    if "methods" in result:
        lines = [[name, str(report["covered"]), str(report["paired_runs"]), str(report["brier"]),
                  str(report["constant_brier"]), report["status"]] for name, report in result["methods"].items()]
        hint = ("\nNo analysis context. Set routing.learning.analysis_project for future workflows."
                if not result["runs"] else "")
        return (f"Offline only   runs={result['runs']} scored={result['scored']} folds={result['folds']}{hint}\n"
                + _format_table(["Method", "Covered", "Runs", "Brier", "Constant", "Result"], lines))
    if "exported" in result:
        mode = "pseudonymized" if result["anonymized"] else "identifiers included"
        return f"Exported {result['exported']} samples to {result['output']} ({mode})"
    excluded = ", ".join(f"{k}={v}" for k, v in sorted(result["excluded"].items())) or "none"
    text = (f"Learning   {result['window_days']} days   runs={result['runs']}   eligible={result['eligible']}   "
            f"passed={result['passed']}   failed={result['failed']}   usage_reported={result['reported_usage']}"
            f"\nExcluded   {excluded}")
    c = result["coverage"]
    text += (f"\nCoverage   groups={c['exact_groups']} singletons={c['singletons']} "
             f"both_labels={c['both_labels']} varying_features={c['varying_features']} "
             f"ready_rows={c['ready_rows']}/{c['eligible_rows']} unknown_risk_rows={c['unknown_risk_rows']} "
             f"analysis_rows={c['analysis_rows']}")
    if "preview" in result:
        p = result["preview"]
        text += f"\nShadow     registrations={result['shadow']['registrations']}"
        if p["status"] == "blocked":
            text += f"\nBlocked    {p['reason']}"
            for item in p["details"].get("skipped", []):
                text += f"\n  {item['unit_id']} {item['effort']}  " + ", ".join(item["reasons"])
        else:
            text += (f"\nFeasible   recording={p['recording']} learning={p['mode'] or 'off'} "
                     f"fallback={p['fallback'] or 'none'}")
    if not result["groups"]:
        return text + "\nNo eligible labels. Check routing.record_evidence and independent acceptance."
    rows = [[group["scope"][:8], group["group"][:8], group["unit_id"], group["model"] or "-",
             group["effort"], group["workflow_role"] or group["role"], f"{group['s']}/{group['n']}",
             str(group["p90_seconds"]) if group["p90_seconds"] is not None else "-",
             {True: "ready", False: "collecting", None: "unknown"}[group["feedback_ready"]],
             str(group["needed_for_feedback"]), str(group["needed_for_minimum"]), group["ml"]["status"]]
            for group in result["groups"]]
    headers = ["Scope", "Group", "Unit", "Model", "Effort", "Role", "Pass", "P90(s)", "Feedback",
               "To feedback", "To ML min", "ML"]
    return text + "\n" + _format_table(headers, rows)


def handle(args, state_dir, *, as_json):
    with closing(MaoStore.open_readonly(state_dir)) as store:
        if args.action == "status" and args.preview:
            proposal = args.preview / "proposal.json"
            result = diagnose(store, *(read_json(args.preview / f"{name}.json")
                                       for name in ("contract", "policy", "snapshot")),
                              read_json(proposal) if proposal.exists() else None, window_days=args.window_days)
        elif args.action == "status":
            result = dataset.status(store, window_days=args.window_days)
        elif args.action == "evaluate":
            result = dataset.evaluate(store, window_days=args.window_days)
        else:
            result = dataset.export(store, args.output, window_days=args.window_days, anonymize=args.anonymize)
    _print_output(result, as_json=as_json, human_text=None if as_json else _summary(result))
    return 0
