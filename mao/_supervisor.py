"""Detached background worker supervisor for mao."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from typing import Any

from mao.db import MaoStore
from mao.errors import ConflictError, MaoError
from mao.models import (
    DEFAULT_COORDINATOR_RECIPIENT,
    RECEIPT_OUTCOMES,
    TERMINAL_WORKER_STATUSES,
    _is_proc_stat_dead,
    is_pid_alive,
    utc_now_iso,
)

_POLL_INTERVAL_SEC = 0.2
_TERMINATE_GRACE_SEC = 2.0


def _safe_getpgid(pid: int) -> int:
    try:
        return os.getpgid(pid)
    except OSError:
        return pid


def _signal_target(pid: int | None, pgid: int | None, sig: int) -> bool:
    """Send signal to process group (preferred) or individual PID safely."""
    own_pid = os.getpid()
    own_pgid = os.getpgrp()
    sent = False

    if pgid is not None and pgid > 0 and pgid != own_pgid:
        try:
            os.killpg(pgid, sig)
            sent = True
        except ProcessLookupError:
            pass
        except PermissionError:
            pass
        except OSError:
            pass

    if not sent and pid is not None and pid > 0 and pid != own_pid:
        try:
            os.kill(pid, sig)
            sent = True
        except ProcessLookupError:
            pass
        except PermissionError:
            pass
        except OSError:
            pass

    return sent


def terminate_process_group(
    pid: int | None,
    pgid: int | None,
    *,
    grace_sec: float = _TERMINATE_GRACE_SEC,
    proc: subprocess.Popen[bytes] | None = None,
) -> int | None:
    """Terminate a child process group with SIGTERM, escalating to SIGKILL after grace_sec."""
    def _still_running() -> bool:
        if proc is not None:
            return proc.poll() is None
        return is_pid_alive(pid)

    if not _still_running():
        return proc.returncode if proc is not None else None

    _signal_target(pid, pgid, signal.SIGTERM)
    deadline = time.monotonic() + max(0.0, grace_sec)
    while time.monotonic() < deadline:
        if not _still_running():
            return proc.returncode if proc is not None else None
        time.sleep(min(0.05, max(0.01, deadline - time.monotonic())))

    if _still_running():
        _signal_target(pid, pgid, signal.SIGKILL)
        if proc is not None:
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                pass
        else:
            kill_deadline = time.monotonic() + 0.5
            while time.monotonic() < kill_deadline and is_pid_alive(pid):
                time.sleep(0.05)

    return proc.returncode if proc is not None else None


def mark_task_failed_if_current(
    store: MaoStore,
    *,
    task_id: str,
    dispatch_id: str,
    only_if_statuses: tuple[str, ...] | None = None,
    respect_open_gates: bool = True,
) -> bool:
    """Delegate atomic current-dispatch failure update to MaoStore."""
    return store.mark_task_failed_if_current(
        task_id,
        dispatch_id,
        only_if_statuses=only_if_statuses,
        respect_open_gates=respect_open_gates,
    )


def ingest_receipt_file_if_present(
    store: MaoStore,
    *,
    worker_id: str,
    dispatch_id: str,
    task_id: str,
    run_id: str,
    receipt_file: str | None,
) -> bool:
    """Auto-ingest a JSON receipt file on disk if valid and matching dispatch_id.

    Returns True if a receipt now exists in the store for dispatch_id.
    Emits an escalation if a receipt file is present but malformed or mismatched.
    """
    if store.has_receipt(dispatch_id):
        return True
    if not receipt_file:
        return False

    path = Path(receipt_file)
    if not path.is_file():
        return False

    def _escalate(subject: str, body: str, extra: dict[str, Any] | None = None) -> None:
        payload: dict[str, Any] = {
            "worker_id": worker_id,
            "dispatch_id": dispatch_id,
            "receipt_file": str(path),
        }
        if extra:
            payload.update(extra)
        store.send_message(
            run_id,
            "escalation",
            recipient=DEFAULT_COORDINATOR_RECIPIENT,
            sender=worker_id,
            task_id=task_id,
            dispatch_id=dispatch_id,
            subject=subject,
            body=body,
            payload=payload,
        )

    try:
        raw_text = path.read_text(encoding="utf-8")
        data = json.loads(raw_text)
    except (OSError, json.JSONDecodeError) as exc:
        _escalate(
            "Invalid completion receipt file",
            f"Could not parse JSON receipt file at {path}: {exc}",
            {"error": str(exc)},
        )
        return False

    if not isinstance(data, dict):
        _escalate(
            "Invalid completion receipt file",
            f"Receipt JSON at {path} must be a JSON object.",
        )
        return False

    file_dispatch_id = data.get("dispatch_id")
    if not isinstance(file_dispatch_id, str) or not file_dispatch_id.strip():
        _escalate(
            "Receipt missing dispatch_id",
            f"Receipt file at {path} is missing a valid 'dispatch_id' field (expected {dispatch_id!r}).",
            {"expected_dispatch_id": dispatch_id, "found_dispatch_id": file_dispatch_id},
        )
        return False
    if file_dispatch_id.strip() != dispatch_id:
        _escalate(
            "Receipt dispatch_id mismatch",
            (
                f"Refused receipt file at {path}: expected dispatch_id {dispatch_id!r}, "
                f"but found {file_dispatch_id!r}."
            ),
            {"expected_dispatch_id": dispatch_id, "found_dispatch_id": file_dispatch_id},
        )
        return False

    outcome = data.get("outcome")
    if not isinstance(outcome, str) or outcome not in RECEIPT_OUTCOMES:
        _escalate(
            "Invalid completion receipt outcome",
            f"Receipt file at {path} has invalid 'outcome': {outcome!r} (expected one of {RECEIPT_OUTCOMES}).",
            {"outcome": outcome},
        )
        return False

    summary = data.get("summary")
    if not isinstance(summary, str) or not summary.strip():
        _escalate(
            "Invalid completion receipt summary",
            f"Receipt file at {path} must include a non-empty 'summary' string.",
        )
        return False

    files_raw = data.get("files_changed", [])
    if files_raw is None:
        files_changed: list[str] = []
    elif isinstance(files_raw, list) and all(isinstance(x, str) and x.strip() for x in files_raw):
        files_changed = [x.strip() for x in files_raw]
    else:
        _escalate(
            "Invalid completion receipt files_changed",
            f"Receipt file at {path} has invalid 'files_changed': must be a list of non-empty strings.",
        )
        return False

    remaining_raw = data.get("remaining_work", "")
    if remaining_raw is None:
        remaining_work = ""
    elif isinstance(remaining_raw, str):
        remaining_work = remaining_raw
    else:
        _escalate(
            "Invalid completion receipt remaining_work",
            f"Receipt file at {path} has invalid 'remaining_work': must be a string.",
        )
        return False

    try:
        store.record_receipt(
            dispatch_id=dispatch_id,
            outcome=outcome,
            summary=summary.strip(),
            files_changed=files_changed,
            remaining_work=remaining_work,
        )
        return True
    except ConflictError as exc:
        if store.has_receipt(dispatch_id):
            return True
        _escalate(
            "Receipt auto-ingest conflict",
            f"Could not record receipt from {path}: {exc.message}",
            {"error": exc.message},
        )
        return False
    except MaoError as exc:
        _escalate(
            "Receipt auto-ingest failed",
            f"Failed to record receipt from {path}: {exc.message}",
            {"error": exc.message},
        )
        return False


def _stat_size(file_path: str | None) -> int:
    if not file_path:
        return 0
    try:
        return Path(file_path).stat().st_size
    except OSError:
        return 0


def _write_log_line(log_fh: Any, text: str) -> None:
    try:
        log_fh.write(text.encode("utf-8", errors="replace"))
        log_fh.flush()
    except OSError:
        pass


def run_supervisor(state_dir: Path, worker_id: str, spec_file: Path) -> int:
    """Load the launch spec, run and supervise the worker process, and settle state on exit."""
    raw_spec = json.loads(spec_file.read_text(encoding="utf-8"))
    try:
        spec_file.unlink()
    except OSError:
        pass

    store = MaoStore(state_dir)

    dispatch_id = str(raw_spec["dispatch_id"])
    task_id = str(raw_spec["task_id"])
    run_id = str(raw_spec["run_id"])
    host = str(raw_spec.get("host", "local"))
    workdir = str(raw_spec["workdir"])
    exec_command = [str(arg) for arg in raw_spec["exec_command"]]
    spec_env = {str(k): str(v) for k, v in (raw_spec.get("env") or {}).items()}
    log_file = str(raw_spec["log_file"])
    result_file = raw_spec.get("result_file")
    receipt_file = raw_spec.get("receipt_file")
    timeout_sec = int(raw_spec["timeout_sec"])

    log_path = Path(log_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)

    merged_env = os.environ.copy()
    merged_env.update(spec_env)

    stop_requested = False

    def _handle_stop_signal(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGTERM, _handle_stop_signal)
    signal.signal(signal.SIGINT, _handle_stop_signal)

    def _local_result_size() -> int:
        return _stat_size(result_file) if host == "local" else 0

    initial_worker = store.get_worker(worker_id)
    if initial_worker["status"] != "starting":
        return 0

    with open(log_path, "ab") as log_fh:
        try:
            proc = subprocess.Popen(
                exec_command,
                cwd=workdir if host == "local" else None,
                env=merged_env,
                stdin=subprocess.DEVNULL,
                stdout=log_fh,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        except OSError as exc:
            _write_log_line(log_fh, f"[mao supervisor] failed to start worker: {exc}\n")
            now = utc_now_iso()
            rc = 127 if isinstance(exc, FileNotFoundError) else 126
            claimed, _ = store.claim_worker_terminal(
                worker_id,
                "exited",
                exit_code=rc,
                ended_at=now,
                termination_reason="spawn_failed",
                last_log_size=_stat_size(log_file),
                last_result_size=_local_result_size(),
                allowed_from=("starting",),
            )
            if claimed:
                _, disp_after = store.claim_dispatch_terminal(
                    dispatch_id,
                    "failed",
                    ended_at=now,
                    last_failure=f"Worker failed to spawn: {exc}",
                    increment_failure=True,
                )
                mark_task_failed_if_current(store, task_id=task_id, dispatch_id=dispatch_id)
                cb_note = (
                    f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                    if disp_after["status"] == "circuit_broken"
                    else ""
                )
                store.send_message(
                    run_id,
                    "escalation",
                    recipient=DEFAULT_COORDINATOR_RECIPIENT,
                    sender=worker_id,
                    task_id=task_id,
                    dispatch_id=dispatch_id,
                    subject="Worker failed to start",
                    body=(
                        f"Worker {worker_id} (dispatch {dispatch_id}) failed to spawn: {exc}.{cb_note} "
                        f"Log: {log_file}"
                    ),
                    payload={
                        "worker_id": worker_id,
                        "dispatch_id": dispatch_id,
                        "error": str(exc),
                        "log_file": log_file,
                        "failure_count": disp_after["failure_count"],
                        "circuit_broken": disp_after["status"] == "circuit_broken",
                    },
                )
            return 1

        child_pid = proc.pid
        child_pgid = _safe_getpgid(child_pid)
        start_now = utc_now_iso()
        claimed_run, _ = store.claim_worker_running(
            worker_id,
            pid=child_pid,
            pgid=child_pgid,
            started_at=start_now,
            last_log_size=_stat_size(log_file),
            last_result_size=_local_result_size(),
        )
        if not claimed_run:
            # Worker was stopped or abandoned concurrently while spawning.
            current_before = store.get_worker(worker_id)
            if current_before["status"] == "abandoned":
                _write_log_line(
                    log_fh,
                    "[mao supervisor] worker was abandoned before start completed; detaching without terminating child.\n",
                )
                return 0
            _write_log_line(
                log_fh,
                "[mao supervisor] worker was stopped/settled before start completed; terminating child.\n",
            )
            rc = terminate_process_group(
                child_pid, child_pgid, grace_sec=_TERMINATE_GRACE_SEC, proc=proc
            )
            current_after = store.get_worker(worker_id)
            meta_updates: dict[str, Any] = {
                "last_log_size": _stat_size(log_file),
                "last_result_size": _local_result_size(),
            }
            if current_after["exit_code"] is None and rc is not None:
                meta_updates["exit_code"] = rc
            store.update_worker(worker_id, **meta_updates)
            return 0

        deadline = time.monotonic() + max(1, timeout_sec)
        timed_out = False
        timeout_receipt_ingested = False
        claimed_timeout = False
        stopped_by_signal = False

        while True:
            rc = proc.poll()
            if rc is not None:
                break

            if stop_requested:
                stopped_by_signal = True
                _write_log_line(
                    log_fh,
                    "[mao supervisor] received stop signal; terminating worker process group.\n",
                )
                rc = terminate_process_group(
                    child_pid, child_pgid, grace_sec=_TERMINATE_GRACE_SEC, proc=proc
                )
                break

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                # A worker may have finished and written its receipt, then
                # lingered (e.g. a coordinator session waiting on subagents)
                # until the hard timeout. Ingest that receipt BEFORE claiming
                # 'timed_out', since receipt recording is fenced for
                # timed_out workers.
                timeout_receipt_ingested = ingest_receipt_file_if_present(
                    store,
                    worker_id=worker_id,
                    dispatch_id=dispatch_id,
                    task_id=task_id,
                    run_id=run_id,
                    receipt_file=receipt_file if host == "local" else None,
                )
                # Atomically claim 'timed_out' before killing the child so a concurrent
                # refresh_worker cannot race it into 'exited', and a prior 'stopped'/'abandoned' wins cleanly.
                claimed_timeout, current_on_timeout = store.claim_worker_terminal(
                    worker_id,
                    "timed_out",
                    ended_at=utc_now_iso(),
                    termination_reason="timeout",
                    allowed_from=("running", "stalled"),
                )
                if not claimed_timeout and current_on_timeout["status"] == "abandoned":
                    _write_log_line(
                        log_fh,
                        "[mao supervisor] worker was abandoned; detaching on timeout without terminating child.\n",
                    )
                    return 0
                timed_out = True
                _write_log_line(
                    log_fh,
                    f"[mao supervisor] hard timeout ({timeout_sec}s) exceeded; terminating worker.\n",
                )
                rc = terminate_process_group(
                    child_pid, child_pgid, grace_sec=_TERMINATE_GRACE_SEC, proc=proc
                )
                break

            time.sleep(min(_POLL_INTERVAL_SEC, max(0.01, remaining)))

    end_now = utc_now_iso()
    final_log_size = _stat_size(log_file)
    final_result_size = _local_result_size()

    if timed_out:
        if claimed_timeout:
            store.update_worker(
                worker_id,
                exit_code=rc,
                last_log_size=final_log_size,
                last_result_size=final_result_size,
            )
            if timeout_receipt_ingested or store.has_receipt(dispatch_id):
                store.send_message(
                    run_id,
                    "escalation",
                    recipient=DEFAULT_COORDINATOR_RECIPIENT,
                    sender=worker_id,
                    task_id=task_id,
                    dispatch_id=dispatch_id,
                    subject="Worker timed out after recording receipt",
                    body=(
                        f"Worker {worker_id} (dispatch {dispatch_id}) exceeded timeout of "
                        f"{timeout_sec}s (exit_code={rc}) but had already recorded a "
                        f"completion receipt, which was ingested. Log: {log_file}"
                    ),
                    payload={
                        "worker_id": worker_id,
                        "dispatch_id": dispatch_id,
                        "timeout_sec": timeout_sec,
                        "exit_code": rc,
                        "log_file": log_file,
                    },
                )
                return 0
            _, disp_after = store.claim_dispatch_terminal(
                dispatch_id,
                "failed",
                ended_at=end_now,
                last_failure=f"Worker exceeded timeout of {timeout_sec}s",
                increment_failure=True,
            )
            mark_task_failed_if_current(store, task_id=task_id, dispatch_id=dispatch_id)
            cb_note = (
                f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                if disp_after["status"] == "circuit_broken"
                else ""
            )
            store.send_message(
                run_id,
                "escalation",
                recipient=DEFAULT_COORDINATOR_RECIPIENT,
                sender=worker_id,
                task_id=task_id,
                dispatch_id=dispatch_id,
                subject="Worker timed out",
                body=(
                    f"Worker {worker_id} (dispatch {dispatch_id}) exceeded timeout of "
                    f"{timeout_sec}s (exit_code={rc}).{cb_note} Log: {log_file}"
                ),
                payload={
                    "worker_id": worker_id,
                    "dispatch_id": dispatch_id,
                    "timeout_sec": timeout_sec,
                    "exit_code": rc,
                    "log_file": log_file,
                    "failure_count": disp_after["failure_count"],
                    "circuit_broken": disp_after["status"] == "circuit_broken",
                },
            )
        else:
            current_worker = store.get_worker(worker_id)
            updates: dict[str, Any] = {
                "last_log_size": final_log_size,
                "last_result_size": final_result_size,
            }
            if current_worker["exit_code"] is None and rc is not None:
                updates["exit_code"] = rc
            store.update_worker(worker_id, **updates)
        return 0

    current_worker = store.get_worker(worker_id)
    if current_worker["status"] in TERMINAL_WORKER_STATUSES:
        updates = {
            "last_log_size": final_log_size,
            "last_result_size": final_result_size,
        }
        if current_worker["exit_code"] is None and rc is not None:
            updates["exit_code"] = rc
        store.update_worker(worker_id, **updates)
        return 0

    if stopped_by_signal:
        claimed_stop, _ = store.claim_worker_terminal(
            worker_id,
            "stopped",
            exit_code=rc,
            ended_at=end_now,
            termination_reason="stopped_by_signal",
            last_log_size=final_log_size,
            last_result_size=final_result_size,
        )
        if claimed_stop:
            store.claim_dispatch_terminal(
                dispatch_id,
                "stopped",
                ended_at=end_now,
                last_failure="Stopped by signal",
            )
            mark_task_failed_if_current(
                store,
                task_id=task_id,
                dispatch_id=dispatch_id,
                only_if_statuses=("running", "dispatched"),
                respect_open_gates=True,
            )
        return 0

    # Normal child exit before timeout: atomically claim 'exited' FIRST so a concurrent
    # stop/abandon/timeout cannot race receipt auto-ingestion or emit spurious escalations.
    claimed_exit, current_after_exit = store.claim_worker_terminal(
        worker_id,
        "exited",
        exit_code=rc,
        ended_at=end_now,
        termination_reason="normal_exit",
        last_log_size=final_log_size,
        last_result_size=final_result_size,
    )
    if not claimed_exit:
        updates = {
            "last_log_size": final_log_size,
            "last_result_size": final_result_size,
        }
        if current_after_exit["exit_code"] is None and rc is not None:
            updates["exit_code"] = rc
        store.update_worker(worker_id, **updates)
        return 0

    has_rcpt = ingest_receipt_file_if_present(
        store,
        worker_id=worker_id,
        dispatch_id=dispatch_id,
        task_id=task_id,
        run_id=run_id,
        receipt_file=receipt_file if host == "local" else None,
    )

    if not has_rcpt:
        _, disp_after = store.claim_dispatch_terminal(
            dispatch_id,
            "unverified",
            ended_at=end_now,
            last_failure=f"Exited (code {rc}) without completion receipt",
            increment_failure=True,
        )
        mark_task_failed_if_current(store, task_id=task_id, dispatch_id=dispatch_id)
        cb_note = (
            f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
            if disp_after["status"] == "circuit_broken"
            else ""
        )
        store.send_message(
            run_id,
            "escalation",
            recipient=DEFAULT_COORDINATOR_RECIPIENT,
            sender=worker_id,
            task_id=task_id,
            dispatch_id=dispatch_id,
            subject="Worker exited without completion receipt (unverified)",
            body=(
                f"Worker {worker_id} (dispatch {dispatch_id}) exited with code {rc} "
                f"without recording a completion receipt. Dispatch marked {disp_after['status']} "
                f"and task marked failed.{cb_note} Log: {log_file}"
            ),
            payload={
                "worker_id": worker_id,
                "dispatch_id": dispatch_id,
                "exit_code": rc,
                "log_file": log_file,
                "receipt_file": receipt_file,
                "failure_count": disp_after["failure_count"],
                "circuit_broken": disp_after["status"] == "circuit_broken",
            },
        )

    return 0


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m mao._supervisor",
        description="Internal detached supervisor process for a mao worker.",
    )
    parser.add_argument("--state-dir", required=True, help="mao state directory.")
    parser.add_argument("--worker-id", required=True, help="Registered worker ID.")
    parser.add_argument("--spec-file", required=True, help="Path to JSON launch spec file.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    return run_supervisor(
        state_dir=Path(args.state_dir),
        worker_id=args.worker_id,
        spec_file=Path(args.spec_file),
    )


if __name__ == "__main__":
    raise SystemExit(main())
