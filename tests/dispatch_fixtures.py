"""Helpers for current outcome fixtures and snapshots of historical state."""

import json
from pathlib import Path
import shlex
import sys

from mao.adapters import render_launch_spec
from mao.models import dispatch_timestamp, utc_now_iso
from mao.task_profiles import render_profile


AUTONOMOUS_WORKFLOW = Path(__file__).resolve().parent / "fixtures" / "autonomous_workflow.py"


def write_workflow_binary(path):
    # Capability probes only need static CLI metadata. Start Python for worker calls.
    path.write_text(
        "#!/bin/sh\n"
        'case "$*" in\n'
        '  --version) echo "codex 1.0.0" ;;\n'
        '  --help|"exec --help") echo "exec --sandbox --cd --json --output-last-message '
        'workspace-write read-only --skip-git-repo-check --ignore-user-config --ignore-rules '
        '--disable --config --model" ;;\n'
        f'  *) exec {shlex.quote(sys.executable)} {shlex.quote(str(AUTONOMOUS_WORKFLOW))} "$@" ;;\n'
        "esac\n",
        encoding="utf-8",
    )
    path.chmod(0o700)


def freeze_report(store, task_id, *, read=False, family="report"):
    task = store.get_task(task_id)
    workspace_id = f"ws-{task_id}"
    spec = render_profile("report", workspace_id)
    spec["family"] = family
    if read:
        spec.pop("profile")
        spec["workspace"]["access"] = "read"
    store.register_workspace(workspace_id, "task_dir", task["task_dir"])
    return store.set_task_spec(task_id, spec)


def new_dispatch(store, task_id, *, read=False, family="report", **kwargs):
    freeze_report(store, task_id, read=read, family=family)
    return store.create_dispatch(task_id, **kwargs)


def claim_receipt(store, dispatch_id, status="succeeded", summary="Worker claim", **kwargs):
    dispatch = store.get_dispatch(dispatch_id)
    return store.record_receipt(dispatch_id, status, summary, launch_token=dispatch["launch_token"], **kwargs)


def finish_report(store, dispatch, *, verdict="pass", notes="Checked the fixture report"):
    dispatch_id = dispatch["dispatch_id"]
    receipt = store.has_receipt(dispatch_id)
    if not receipt:
        claim_receipt(store, dispatch_id)
    if not dispatch["worker"]:
        spec = store.get_task_spec(dispatch["task_id"], dispatch["spec_version"])["spec"]
        adapter = "codex" if spec["workspace"]["access"] == "read" else "claude"
        store.register_worker(
            dispatch_id, adapter=adapter, workdir=dispatch["task_dir"], command=["fixture"],
            log_file=str(store.state_dir / f"{dispatch_id}.log"), status="running",
        )
    store.claim_worker_terminal(
        dispatch_id, "exited", exit_code=0, termination_reason="normal_exit", exit_confirmed_at=utc_now_iso(),
    )
    if verdict is None:
        return store.reject_dispatch(dispatch_id, reason=notes)
    result = Path(dispatch["task_dir"]) / f"{dispatch_id}.md"
    result.write_text("# Observed fixture report\n", encoding="utf-8")
    store.declare_outcome(
        dispatch_id, "complete", {"items": [{"id": "report", "ref": result.name}]},
        launch_token=dispatch["launch_token"],
    )
    store.collect_outcome(dispatch_id)
    subject = store.get_outcome(dispatch_id)["subject_digest"]
    store.review_outcome(dispatch_id, "review", subject, "fixture-reviewer", verdict, notes=notes)
    if verdict == "fail":
        return store.reject_dispatch(dispatch_id, reason=notes)
    seal = store.get_outcome(dispatch_id)["candidate_seal"]
    return store.finish_outcome_dispatch(dispatch_id, seal=seal, notes=notes)


def generic_launch_kwargs(store, dispatch, command, *, log_file=None, timeout_sec=1800, stall_timeout_sec=300):
    launch = render_launch_spec(
        adapter="generic", brief_path=dispatch["brief_path"], dispatch_id=dispatch["dispatch_id"],
        task_id=dispatch["task_id"], run_id=dispatch["run_id"], task_dir=dispatch["task_dir"],
        workdir=dispatch["task_dir"], state_dir=str(store.state_dir), command_template=command,
        launch_token=dispatch["launch_token"], outcome_binding_hash=dispatch["launch_spec_hash"],
        timeout_sec=timeout_sec, stall_timeout_sec=stall_timeout_sec, log_file=log_file,
    )
    return {
        "adapter": "generic", "workdir": launch.workdir, "command": launch.exec_command,
        "log_file": launch.log_file, "timeout_sec": timeout_sec, "stall_timeout_sec": stall_timeout_sec,
        "launch_spec": launch,
    }
