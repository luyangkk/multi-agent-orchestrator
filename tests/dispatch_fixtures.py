"""Helpers for current outcome fixtures and snapshots of historical state."""

import json
from pathlib import Path

from mao.adapters import render_launch_spec
from mao.models import dispatch_timestamp, utc_now_iso
from mao.task_profiles import render_profile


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


def archived_dispatch(store, task_id, *, dispatch_id=None, retry_of=None, status="created"):
    """Seed historical rows without invoking the retired execution API."""
    task = store.get_task(task_id)
    with store._connect(write=True) as conn:
        attempt = conn.execute(
            "SELECT COALESCE(MAX(attempt), 0) + 1 FROM dispatches WHERE task_id = ?", (task_id,),
        ).fetchone()[0]
        dispatch_id = dispatch_id or f"archive-{task_id}-{attempt}"
        conn.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, task_dir, brief_path, "
            "status, created_at, protocol) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'one-v1')",
            (dispatch_id, task_id, task["run_id"], attempt, retry_of, task["task_dir"], task["brief_path"],
             status, dispatch_timestamp()),
        )
        conn.execute("UPDATE tasks SET current_dispatch_id = ?, status = ? WHERE task_id = ?",
                     (dispatch_id, "dispatched" if status == "created" else status, task_id))
    return store.get_dispatch(dispatch_id)


def archived_receipt(store, dispatch_id, outcome="succeeded", summary="Historical completion",
                     *, status="unverified", files_changed=()):
    now = dispatch_timestamp()
    ending = "completed" if outcome == "succeeded" else "failed"
    dispatch = store.get_dispatch(dispatch_id)
    with store._connect(write=True) as conn:
        conn.execute(
            "INSERT INTO receipts (receipt_id, dispatch_id, task_id, run_id, outcome, summary, files_changed_json, "
            "remaining_work, verification_status, created_at, verified_at) VALUES (?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)",
            (f"rcpt-{dispatch_id}", dispatch_id, dispatch["task_id"], dispatch["run_id"], outcome, summary,
             json.dumps(list(files_changed)), status, now, now if status == "verified" else None),
        )
        conn.execute("UPDATE dispatches SET status = ?, ended_at = ? WHERE dispatch_id = ?", (ending, now, dispatch_id))
        conn.execute("UPDATE tasks SET status = ?, verification_status = ? WHERE task_id = ?",
                     (ending, status, dispatch["task_id"]))
    return store.get_receipt(dispatch_id)


def archived_worker(store, dispatch_id, *, adapter="generic", host="local", status="exited"):
    dispatch = store.get_dispatch(dispatch_id)
    now = dispatch_timestamp()
    with store._connect(write=True) as conn:
        conn.execute(
            "INSERT INTO workers (worker_id, dispatch_id, task_id, run_id, adapter, host, workdir, "
            "command_json, log_file, status, created_at, timeout_sec, stall_timeout_sec) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, '[]', ?, ?, ?, 60, 30)",
            (f"wrk-{dispatch_id}", dispatch_id, dispatch["task_id"], dispatch["run_id"], adapter, host,
             dispatch["task_dir"], str(store.state_dir / f"{dispatch_id}.log"), status, now),
        )
    return store.get_worker(dispatch_id)


def archived_attribution(
    store, dispatch_id, *, unit, family, role, dimension, verdict=None, verdict_source=None,
    verdict_at=None, deadline_seconds=None, acceptance_version=None, mode="default",
):
    now = utc_now_iso()
    with store._connect(write=True) as conn:
        cursor = conn.execute(
            "INSERT INTO dispatch_evidence (dispatch_id, unit_id, task_family, role, dimension, "
            "verdict, verdict_source, verdict_at, deadline_seconds, acceptance_version, mode, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (dispatch_id, unit, family, role, dimension, verdict,
             (verdict_source or "independent_review") if verdict else None,
             (verdict_at or now) if verdict else None, deadline_seconds, acceptance_version, mode, now),
        )
        return cursor.lastrowid
