"""Prepare a private, report-only MAO pilot and independently check its CLI audit.

This script never starts a worker. Run capability and workflow separately.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))

from mao import capability, registry
from mao.adapters import describe_adapter
from mao.cli import _build_parser
from mao.cli.learning import diagnose
from mao.db import MaoStore
from mao.models import utc_now_iso
from mao.orchestration.automation import validate_policy
from mao.orchestration.automation_io import atomic_json, read_json
from mao.orchestration.schema import digest, example_contract, require, validate_contract
from mao.orchestration.templates import ROLES
from mao.preflight import preflight
from mao.routing_data import validate_site

GROUPS = ("capability", "learning", "shadow", "workflow")
DIM = "mechanical_execution"
POOL = "pilot-workers"
CHECK = "pilot-check"
CRITERION = "command-index"


def site_for(suite):
    capability.validate_suite(suite)
    pools = {key: {"max_lanes": 1, "per_wave_cap": 1} for key in (POOL, CHECK)}
    site = {"quota_pools": pools, "agents": [], "capability_profiles": [], "runtime_nodes": []}
    stamp = utc_now_iso()
    for target in suite["targets"]:
        unit, adapter = target["unit_id"], target["adapter"]
        require("model" in target, "Pilot targets require explicit models")
        site["capability_profiles"].append({
            "id": unit, "harness": adapter, "model": target["model"], "family": adapter, "dims": [DIM],
            "priors": {DIM: {"score": 0, "confidence": 0, "timestamp": stamp, "source": "unrated"}},
        })
        site["runtime_nodes"].append({
            "id": unit, "host": "local", "harness": adapter, "headless_ok": True, "sensitivity": "public",
            "permission": "write", "tools": {"files": "enforced"},
        })
        site["agents"].append({
            "id": unit, "node_id": unit, "profile_id": unit, "pool_id": POOL, "principal_id": "pilot-local",
            "effort_tiers": [target["effort"]], "task_families": ["report"], "risks": ["low"],
        })
    validate_site(site)
    return site


def subcommands(parser):
    return next(action.choices for action in parser._actions if isinstance(action, argparse._SubParsersAction))


def inventory():
    groups = subcommands(_build_parser())
    lines = (ROOT / "docs/cli-reference.md").read_text(encoding="utf-8").splitlines()
    result = {}
    for group in GROUPS:
        prefix = f"| **`{group}`** | "
        rows = [line[len(prefix):].split(" | ", 1)[0] for line in lines if line.startswith(prefix)]
        require(len(rows) == 1, f"Expected one command index row for {group}")
        cell = rows[0].removeprefix(f"`mao {group} ").removesuffix("`")
        names = cell.replace("`; `", r"\|").split(r"\|")
        actual = sorted(subcommands(groups[group]))
        require(all(re.fullmatch("[a-z][a-z0-9-]*", name) for name in actual + names),
                f"Unexpected command syntax for {group}")
        result[group] = {"parser": actual, "index": sorted(names)}
    return result


def contract_for(data):
    contract = example_contract()
    contract.update(
        request=(
            "Compare the MAO argparse subcommands (parser) to the Commands column in the "
            "docs/cli-reference.md Command Groups table (index). Use only the lists below. "
            "In result.json set summary to the alphabetically sorted, comma-separated list of "
            "group/subcommand entries present in parser but missing from index, or NONE if empty. "
            "No extra prose in summary. Supply exactly two criterion evidence items. Use source 'parser' "
            "and 'index', with the total number of entries across all groups for each source as its "
            "observation (decimal digits only). A pass means the audit "
            "is complete even if the table has gaps. Do not edit the documentation.\n" + json.dumps(data)
        ),
        goal="Identify missing subcommands in the CLI reference table.",
        non_goals=["Do not inspect the repository or change files outside the required report protocol."],
        acceptance=[{"id": CRITERION, "description": "Report exact missing entries and both source totals."}],
        scope={"read_paths": [], "write_paths": [], "tools": ["files"], "sensitivity": "public"},
    )
    contract["signals"]["task_type"] = "mechanical"
    contract["budget"].update(max_nodes=2, max_agent_calls=2, max_replans=0)
    return validate_contract(contract)


def verify(request):
    require(request["phase"] == "node" and request["criteria"] == [CRITERION], "Unexpected audit subject")
    data = inventory()
    result = read_json(Path(request["result_file"]))
    if contract_for(data) != request["contract"] or digest(result) != request["result_digest"]:
        verdict, evidence = "unverified", "The input inventory or result changed during the audit."
    else:
        missing = sorted(f"{group}/{name}" for group, lists in data.items()
                         for name in set(lists["parser"]) - set(lists["index"]))
        expected = ",".join(missing) or "NONE"
        actual = ",".join(item.strip() for item in result["summary"].split(","))
        counts = {key: str(sum(len(row[key]) for row in data.values())) for key in ("parser", "index")}
        criteria = result.get("criteria", [])
        citations = criteria[0]["evidence"] if len(criteria) == 1 and criteria[0]["id"] == CRITERION else []
        matched = len(citations) == 2 and {c["source"]: c["observation"] for c in citations} == counts
        verdict = "pass" if actual == expected and matched and not result["blockers"] else "fail"
        evidence = f"Recomputed missing entries {expected} and source totals {counts}."
    return {"subject_digest": request["subject_digest"], "summary": evidence,
            "criteria": [{"id": CRITERION, "verdict": verdict, "evidence": evidence}]}


def policy_for(contract, inputs, units):
    control = {"pool_id": CHECK, "max_calls": 1, "timeout_sec": 15}
    return validate_policy({
        "schema_version": 1, "contract_digest": digest(contract),
        "planning": {"mode": "fixed", "template": "solo"},
        "planner": dict(control, command=[sys.executable, "-c", "raise SystemExit(1)"]),
        "verifier": dict(control, command=[sys.executable, str(Path(__file__).resolve()), "verify"],
                         principal_id="local-cli-auditor"),
        "routing": {
            "units": units, "inputs": inputs,
            "roles": {role: {"dims": {DIM: 0.55}} for role in ROLES},
            "record_evidence": True, "learning": {"mode": "shadow", "ml_advice": True},
        },
        "launch": {"max_parallel": 1, "max_steps": 128, "poll_interval": 2,
                   "timeout_sec": 180, "stall_timeout_sec": 180},
    }, contract)


def trial_inputs(state, trial, local):
    inputs = capability.export(trial, state)
    report = capability.read_report(trial)
    measured = {}
    for target in report["suite"]["targets"]:
        adapter = target["adapter"]
        info = local["agents"][adapter]
        tool = report["tools"][adapter]
        require(all(info[k] == tool[k] for k in ("path", "version")), "CLI changed since the trials")
        # A sealed report demonstrates a managed result write in a disposable task directory.
        # Do not infer shell, network or repository isolation from it.
        descriptor = describe_adapter(adapter)
        stats = inputs["evidence"][target["unit_id"]][target["effort"]]["stats"]
        if stats.get(DIM, {}).get("s") and "workspace-write" in descriptor.capabilities:
            measured[target["unit_id"]] = {"permission": "write", "tools": {"files": "enforced"}}
    inputs["measurements"] = measured
    return inputs


def prepare(state, trial, output):
    local = preflight(state, refresh=True)
    inputs = trial_inputs(state, trial, local) if trial else {"evidence": {}, "measurements": {}}
    with closing(MaoStore.open_readonly(state)) as store:
        snapshot = registry.snapshot(store, "pilot-preview", {"local": local}, inputs)
    contract = contract_for(inventory())
    units = sorted(inputs["evidence"]) if trial else sorted(u["id"] for u in snapshot["site"]["agents"])
    policy = policy_for(contract, inputs, units)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    for key, value in (("contract", contract), ("policy", policy), ("snapshot", snapshot)):
        atomic_json(output / f"{key}.json", value)


def demo():
    """Exercise the actual cold-start gates without probing any installed CLI."""
    suite = capability.make_suite([], ["edit-05"], 1, 15, pinned=[("example", "codex", "example", "low")])
    with TemporaryDirectory() as tmp, closing(MaoStore(Path(tmp))) as store:
        registry.import_site(store, site_for(suite))
        local = {"agents": {"codex": {"binary_found": True, "headless_supported": True, "version": "1.0"}}}
        snapshot = registry.snapshot(store, "pilot-preview", {"local": local}, {})
        contract = contract_for(inventory())
        return diagnose(store, contract, policy_for(contract, {}, ["example"]), snapshot)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("site").add_argument("suite", type=Path)
    build = commands.add_parser("prepare", help="Omit --trial to inspect the cold-start gates")
    build.add_argument("state", type=Path)
    build.add_argument("output", type=Path)
    build.add_argument("--trial", type=Path)
    commands.add_parser("verify")
    commands.add_parser("demo", help="Diagnose a disposable offline cold start")
    args = parser.parse_args()
    if args.action == "demo":
        print(json.dumps(demo(), indent=2))
    elif args.action == "site":
        print(json.dumps(site_for(read_json(args.suite)), indent=2))
    elif args.action == "prepare":
        prepare(args.state, args.trial, args.output)
    else:
        print(json.dumps(verify(json.load(sys.stdin))))


if __name__ == "__main__":
    main()
