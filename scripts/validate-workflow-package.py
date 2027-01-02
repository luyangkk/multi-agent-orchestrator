"""Build an sdist, build its wheel, and smoke-test an isolated offline install."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import venv
import zipfile

import setuptools
from setuptools import build_meta


def run(command, cwd, environment, *, timeout=120):
    result = subprocess.run(command, cwd=cwd, env=environment, capture_output=True,
                            text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{command!r}\n{result.stdout}\n{result.stderr}")
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", required=True)
    args = parser.parse_args()
    source = Path(__file__).resolve().parents[1]
    output = Path(args.output_dir).resolve()
    output.mkdir(parents=True, exist_ok=False)
    smoke = output / "smoke"
    smoke.mkdir()
    environment = {key: value for key, value in os.environ.items()
                   if key != "PYTHONPATH" and not key.startswith("MAO_")}
    environment.update(PIP_NO_INDEX="1", PIP_DISABLE_PIP_VERSION_CHECK="1")
    original_cwd = Path.cwd()
    try:
        with tempfile.TemporaryDirectory(prefix="mao-wheel-source-") as temporary:
            temporary_root = Path(temporary).resolve()
            copied = temporary_root / "source"
            copied.mkdir()
            for name in ("pyproject.toml", "MANIFEST.in", "README.md", "LICENSE", ".gitignore"):
                shutil.copy2(source / name, copied / name)
            for name in ("mao", "docs", "skills", "probes", "profiles", "tests", "scripts", "bin"):
                shutil.copytree(source / name, copied / name,
                                ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.egg-info"))
            os.chdir(copied)
            sdist = output / build_meta.build_sdist(str(output))
            extracted = temporary_root / "extracted"
            extracted.mkdir()
            with tarfile.open(sdist) as archive:
                for member in archive.getmembers():
                    target = (extracted / member.name).resolve()
                    if not target.is_relative_to(extracted) or member.issym() or member.islnk():
                        raise RuntimeError("Unexpected archive member")
                archive.extractall(extracted)
            projects = list(extracted.iterdir())
            if len(projects) != 1:
                raise RuntimeError("Expected one source distribution root")
            os.chdir(projects[0])
            if not all(Path("docs", name).is_file() for name in
                       ("adaptive-workflows.md", "autonomous-workflows.md", "workflow-benchmark.md",
                        "workflow-learning.md", "capability-evaluation.md", "routing-roadmap.md",
                        "release-0.7.0.md", "release-0.8.0.md", "release-0.8.1.md")):
                raise RuntimeError("Workflow documentation is missing from the source distribution")
            if not Path("scripts/shadow_pilot.py").is_file():
                raise RuntimeError("Workflow learning pilot missing from source distribution")
            shutil.copytree("tests", smoke / "tests")
            for name in ("scripts/shadow_pilot.py", "docs/cli-reference.md"):
                target = smoke / name
                target.parent.mkdir(exist_ok=True)
                shutil.copy2(name, target)
            wheel = output / build_meta.build_wheel(str(output))
    finally:
        os.chdir(original_cwd)
    with zipfile.ZipFile(wheel) as archive:
        members = archive.namelist()
        expected = {f"mao/orchestration/{name}.py" for name in
                    ("__init__", "automation", "automation_io", "benchmark", "cli", "context", "feedback",
                     "live", "model_gateway", "planning", "recovery", "runtime", "schema", "source_workspaces", "templates")}
        expected.update({"mao/cli/learning.py", "mao/cli/capability.py", "mao/capability.py", "mao/capability_cases.py"})
        expected.update(f"mao/orchestration/{name}.py" for name in
                        ("dataset", "advisor", "evaluation", "fallback", "learning", "metering", "optimizer", "routing",
                         "scouting", "shadow"))
        if not expected <= set(members) or "mao/data/outcome-profiles.json" not in members:
            raise RuntimeError("Wheel omits workflow modules or portable profiles")
    installation = output / "installation"
    venv.EnvBuilder(with_pip=True).create(installation)
    python = installation / "bin" / "python"
    executable = installation / "bin" / "mao"
    run([str(python), "-m", "pip", "install", "--no-index", "--no-deps", str(wheel)], smoke, environment)

    def cli(*arguments):
        return json.loads(run([str(executable), *arguments, "--json"], smoke, environment))

    version = cli("--version")
    if not wheel.name.startswith(f"mao_orchestrator-{version['version']}-"):
        raise RuntimeError("Wheel and installed CLI versions disagree")
    required = {"outcome", "quick-dispatch-v1", "workflow-v1", "workflow-live-v1", "workflow-auto-v1",
                "workflow-solo-v1", "workflow-optimize-v1", "capability-eval-v1", "workflow-learning-v1",
                "workflow-shadow-v1", "learning-dataset-v1",
                "workflow-evaluation-v1", "workflow-pricing-v1", "workflow-fallback-v1"}
    missing = required.difference(version["capabilities"])
    if missing:
        raise RuntimeError(f"Installed CLI lacks required capabilities: {sorted(missing)}")
    run([str(executable), "workflow", "run", "--help"], smoke, environment)
    run([str(executable), "workflow", "benchmark", "--help"], smoke, environment)
    run([str(python), "-c", "from mao.orchestration.automation import Coordinator, run_workflow"], smoke, environment)
    run([str(python), "-c", "from mao.orchestration.model_gateway import proposal_schema; "
                          "from mao.orchestration.source_workspaces import SourceWorkspaces; "
                          "assert proposal_schema()['additionalProperties'] is False"], smoke, environment)
    if json.loads(run([str(python), "-m", "mao", "--version", "--json"], smoke, environment)) != version:
        raise RuntimeError("Module and console entry points disagree")
    contract = cli("workflow", "example")
    (smoke / "contract.json").write_text(json.dumps(contract), encoding="utf-8")
    plan = cli("workflow", "plan", "--contract", "contract.json")
    (smoke / "plan.json").write_text(json.dumps(plan), encoding="utf-8")
    cli("workflow", "validate", "--plan", "plan.json")
    snapshot = cli("workflow", "snapshot", "--plan", "plan.json")
    (smoke / "snapshot.json").write_text(json.dumps(snapshot), encoding="utf-8")
    cli("workflow", "tick", "--plan", "plan.json", "--snapshot", "snapshot.json")
    context = cli("workflow", "context", "--plan", "plan.json", "--node", "execute")
    if not context["ready"]:
        raise RuntimeError("Installed context compiler unexpectedly blocks the root task")
    (smoke / "feedback.json").write_text(json.dumps(context["result_example"]), encoding="utf-8")
    feedback = cli("workflow", "feedback", "--plan", "plan.json", "--node", "execute", "--file", "feedback.json")
    if feedback["semantically_verified"] or not feedback["needs_revision"]:
        raise RuntimeError("Feedback inspection incorrectly accepts unverified claims")
    cli("workflow", "bundle", "--plan", "plan.json", "--output-dir", "bundle")
    profiles = cli("task", "profile", "list")
    if "report" not in profiles["profiles"]:
        raise RuntimeError("Installed profile resources are unavailable")
    if (smoke / ".mao").exists():
        raise RuntimeError("Advisory commands unexpectedly created runtime state")
    assignments = {"nodes": {node["id"]: {"principal_id": "package-" + node["id"], "adapter": "codex"}
                            for node in plan["nodes"]}}
    (smoke / "assignments.json").write_text(json.dumps(assignments), encoding="utf-8")
    registration = cli("workflow", "register", "--bundle", "bundle", "--assignments", "assignments.json",
                       "--request-id", "package-register", "--state-dir", "state")
    observation = cli("workflow", "observe", "--run", registration["run_id"], "--state-dir", "state")
    if not observation["from_state_db"] or observation["snapshot"]["nodes"]["execute"]["status"] != "pending":
        raise RuntimeError("Installed live-state projection failed")
    cli("workflow", "advance", "--run", registration["run_id"], "--state-dir", "state")
    if cli("learning", "status", "--state-dir", "state")["eligible"]:
        raise RuntimeError("Unverified workflow counted as learning data")
    if cli("learning", "evaluate", "--state-dir", "state")["scored"]:
        raise RuntimeError("Unverified workflow included in offline validation")
    if cli("capability", "suite", "--agent", "codex", "--engineering-seed", "42")["max_calls"] != 3:
        raise RuntimeError("Unexpected engineering trial count")
    exported = cli("learning", "export", "--state-dir", "state", "--anonymize", "--output", "samples.jsonl")
    if not exported["anonymized"] or (smoke / "samples.jsonl").read_bytes():
        raise RuntimeError("Unexpected learning export for an unverified workflow")
    installed = json.loads(run([str(python), "-c",
        "import json, mao; from importlib.metadata import requires; "
        "print(json.dumps({'module': mao.__file__, 'dependencies': requires('mao-orchestrator')}))"],
        smoke, environment))
    if installed["dependencies"] or not Path(installed["module"]).is_relative_to(installation):
        raise RuntimeError("Package is not an isolated, zero-runtime-dependency install")
    run([str(python), "-m", "unittest",
         "tests.test_workflow_benchmark.BenchmarkTests.test_cli_runs_and_replays_offline_quota_recovery",
         "tests.test_workflow_benchmark.BenchmarkTests.test_priced_pinned_and_routed_arms",
         "tests.test_workflow_benchmark.BenchmarkTests.test_cli_replays_verified_fallback_without_side_effects",
         "tests.test_workflow_fallback",
         "tests.test_worker_usage",
         "tests.test_workflow_automation.AutomaticWorkflowTests.test_agy_file_only_reports_get_guidance_before_the_first_tool",
         "tests.test_capability.CapabilityTests.test_metering_does_not_promote_denied_or_incorrect_attempts",
         "tests.test_routing_improvements",
         "tests.test_learning_dataset.DatasetTests.test_analysis_context_is_opt_in_and_pseudonymized",
         "tests.test_capability.CapabilityTests.test_seeded_parallel_suite_and_resume",
         "-v"], smoke, environment, timeout=300)
    templates = json.loads(run([str(python), "-c",
        "import json; from mao.orchestration.schema import example_contract; "
        "from mao.orchestration.templates import TEMPLATES, instantiate; "
        "from mao.orchestration.planning import create_plan; "
        "contract=example_contract(); "
        "print(json.dumps([create_plan(contract, {'template': name, 'rationale': 'Package smoke test', "
        "'nodes': instantiate(name, contract)})['template'] for name in TEMPLATES]))"],
        smoke, environment))
    report = {
        "status": "passed", "version": version["version"], "python": sys.version.split()[0],
        "setuptools": setuptools.__version__,
        "sdist": str(sdist), "wheel": str(wheel), "installed_module": installed["module"],
        "runtime_dependencies": installed["dependencies"], "templates": templates,
        "capabilities": version["capabilities"], "source_checkout_imported": False,
        "live_registration_verified": True,
        "offline_benchmark_recovery_and_replay_verified": True,
        "offline_fallback_replay_verified": True,
    }
    (output / "package-report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
