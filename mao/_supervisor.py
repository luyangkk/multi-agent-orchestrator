"""Detached background worker supervisor for mao."""

from __future__ import annotations

import argparse
import errno
import json
import os
from pathlib import Path
import select
import shutil
import signal
import stat
import subprocess
import sys
import time
from typing import Any

from mao.adapters import assert_distinct_launch_paths, launch_paths
from mao.db import MaoStore
from mao.errors import ConflictError, MaoError, SafetyError, ValidationError
from mao.models import (
    ACTIVE_WORKER_STATUSES,
    DEFAULT_CIRCUIT_BREAK_FAILURES,
    DEFAULT_COORDINATOR_RECIPIENT,
    MAX_RECEIPT_FILE_BYTES,
    RECEIPT_OUTCOMES,
    TERMINAL_DISPATCH_STATUSES,
    TERMINAL_WORKER_STATUSES,
    _is_proc_stat_dead,
    canonicalize_local_path,
    ensure_private_dir,
    get_process_start_token,
    inspect_worker_process,
    is_confirmed_remote_exit,
    is_pgid_alive,
    is_pid_alive,
    list_live_pgid_pids,
    open_regular_nofollow,
    read_bounded_utf8_fd,
    dispatch_timestamp,
    utc_now_iso,
)

_POLL_INTERVAL_SEC = 0.2
_TERMINATE_GRACE_SEC = 2.0

# Pipe-synchronized pre-exec helper (P0-01): waits for positive ACK byte (b"G") from
# supervisor after (pid, pgid, process_start_token) commits to SQLite before calling
# os.execvp. On EOF (supervisor SIGKILL/OOM or lost claim), exits without executing agent.
# err_fd is marked non-inheritable (FD_CLOEXEC) so successful execve closes it atomically.
_EXEC_ACK_HELPER = (
    "import os, sys\n"
    "ack_fd = int(sys.argv[1])\n"
    "err_fd = int(sys.argv[2])\n"
    "cwd_fd = int(sys.argv[3])\n"
    "cmd = sys.argv[4:]\n"
    "try:\n"
    "    os.set_inheritable(err_fd, False)\n"
    "    if cwd_fd >= 0:\n"
    "        os.set_inheritable(cwd_fd, False)\n"
    "    data = b''\n"
    "    while not data:\n"
    "        try:\n"
    "            chunk = os.read(ack_fd, 1)\n"
    "        except InterruptedError:\n"
    "            continue\n"
    "        if not chunk:\n"
    "            os._exit(0)\n"
    "        data = chunk\n"
    "    try:\n"
    "        os.close(ack_fd)\n"
    "    except OSError:\n"
    "        pass\n"
    "    if data != b'G' or not cmd:\n"
    "        os._exit(0)\n"
    "    if cwd_fd >= 0:\n"
    "        os.fchdir(cwd_fd)\n"
    "        try:\n"
    "            os.close(cwd_fd)\n"
    "        except OSError:\n"
    "            pass\n"
    "    os.execvp(cmd[0], cmd)\n"
    "except OSError as exc:\n"
    "    try:\n"
    "        msg = f'{exc.errno or 0}:{type(exc).__name__}:{exc}'.encode('utf-8', 'replace')\n"
    "        os.write(err_fd, msg)\n"
    "    except OSError:\n"
    "        pass\n"
    "    os._exit(127 if isinstance(exc, FileNotFoundError) else 126)\n"
    "except BaseException:\n"
    "    os._exit(126)\n"
)


def _close_fd(fd: int | None) -> None:
    if fd is None:
        return
    try:
        os.close(fd)
    except OSError:
        pass


def _preflight_exec_target(
    exec_command: list[str], *, cwd: str | None, env: dict[str, str]
) -> None:
    """Validate cwd and executable before spawning the pre-exec helper so missing binaries fail before DB claim."""
    if cwd is not None:
        if not os.path.exists(cwd):
            raise FileNotFoundError(errno.ENOENT, "No such file or directory", cwd)
        if not os.path.isdir(cwd):
            raise NotADirectoryError(errno.ENOTDIR, "Not a directory", cwd)
    if not exec_command or not exec_command[0]:
        raise FileNotFoundError(errno.ENOENT, "Empty command")
    exe = exec_command[0]
    has_sep = os.sep in exe or (os.altsep is not None and os.altsep in exe)
    if has_sep:
        target = Path(exe) if os.path.isabs(exe) else (Path(cwd) / exe if cwd else Path(exe))
        if not target.exists():
            raise FileNotFoundError(errno.ENOENT, "No such file or directory", exe)
        if target.is_dir():
            raise PermissionError(errno.EACCES, "Is a directory", exe)
        if not os.access(str(target), os.X_OK):
            raise PermissionError(errno.EACCES, "Permission denied", exe)
    else:
        if shutil.which(exe, path=env.get("PATH")) is None:
            raise FileNotFoundError(errno.ENOENT, "No such file or directory", exe)


def _read_exec_err_pipe(err_r: int, *, timeout_sec: float = 5.0) -> bytes:
    """Read any OSError report from the pre-exec helper's FD_CLOEXEC error pipe."""
    chunks: list[bytes] = []
    deadline = time.monotonic() + max(0.1, timeout_sec)
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            ready, _, _ = select.select([err_r], [], [], remaining)
        except (InterruptedError, ValueError, OSError):
            break
        if not ready:
            break
        try:
            data = os.read(err_r, 4096)
        except InterruptedError:
            continue
        except OSError:
            break
        if not data:
            break
        chunks.append(data)
        if sum(len(c) for c in chunks) >= 4096:
            break
    return b"".join(chunks)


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
        if not sent:
            for member_pid in list_live_pgid_pids(pgid):
                if member_pid != own_pid:
                    try:
                        os.kill(member_pid, sig)
                        sent = True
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
    expected_start_token: str | None = None,
) -> int | None:
    """Terminate a child process group with SIGTERM, escalating to SIGKILL after grace_sec.

    Tracks all live non-zombie members of the owned PGID so that a leader exiting early
    on SIGTERM cannot hide surviving descendants from SIGKILL escalation. When called
    without an owned Popen handle and expected_start_token is provided, verifies leader
    process identity before signalling to guard against OS PID recycling.
    """
    own_pgid = os.getpgrp()
    has_owned_pgid = pgid is not None and pgid > 0 and pgid != own_pgid

    if proc is None and expected_start_token is not None and pid is not None:
        initial_info = inspect_worker_process(
            pid,
            pgid,
            expected_start_token=expected_start_token,
            check_pgid=has_owned_pgid,
        )
        if initial_info["pid_recycled"]:
            return None

    def _still_running() -> bool:
        if proc is not None:
            leader_alive = proc.poll() is None
            group_alive = is_pgid_alive(pgid) if has_owned_pgid else False
            return bool(leader_alive or group_alive)
        if expected_start_token is not None and pid is not None:
            info = inspect_worker_process(
                pid,
                pgid,
                expected_start_token=expected_start_token,
                check_pgid=has_owned_pgid,
            )
            if info["pid_recycled"]:
                return False
            return bool(info["group_alive"])
        leader_alive = is_pid_alive(pid)
        group_alive = is_pgid_alive(pgid) if has_owned_pgid else False
        return bool(leader_alive or group_alive)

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
        kill_deadline = time.monotonic() + 2.0
        while time.monotonic() < kill_deadline and _still_running():
            time.sleep(0.05)
        if proc is not None and proc.poll() is None:
            try:
                proc.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                pass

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


def local_worker_receipt_file(store: MaoStore, worker: dict[str, Any], dispatch: dict[str, Any]) -> str | None:
    if worker["host"] != "local":
        return None
    if dispatch.get("protocol") == "outcome-v2":
        launch = store.get_worker_launch_spec(worker["worker_id"])
        if launch is not None:
            return launch["receipt_file"]
    task_dir = Path(canonicalize_local_path(dispatch["task_dir"], "task_dir"))
    return str(task_dir / f"{dispatch['dispatch_id']}.receipt.json")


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
        rcpt_fd = open_regular_nofollow(path, os.O_RDONLY)
    except FileNotFoundError:
        return False
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.EINVAL, errno.EISDIR):
            _escalate(
                "Refused unsafe completion receipt file",
                f"Refused symlink or non-regular receipt file at {path}: {exc}",
                {"error": str(exc), "errno": exc.errno},
            )
            return False
        _escalate(
            "Invalid completion receipt file",
            f"Could not read JSON receipt file at {path}: {exc}",
            {"error": str(exc), "errno": exc.errno},
        )
        return False

    try:
        raw_text = read_bounded_utf8_fd(
            rcpt_fd, max_bytes=MAX_RECEIPT_FILE_BYTES, path=path
        )
        data = json.loads(raw_text)
    except ValidationError as exc:
        extra: dict[str, Any] = {"error": exc.message}
        extra.update({k: v for k, v in exc.details.items() if v is not None})
        _escalate(
            "Invalid completion receipt file",
            f"Could not read JSON receipt file at {path}: {exc.message}",
            extra,
        )
        return False
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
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

    raw_launch_token = data.get("launch_token")
    launch_token: str | None = None
    if raw_launch_token is not None:
        if not isinstance(raw_launch_token, str) or not raw_launch_token.strip():
            _escalate(
                "Invalid completion receipt launch_token",
                f"Receipt file at {path} has invalid 'launch_token': must be a non-empty string.",
            )
            return False
        launch_token = raw_launch_token.strip()

    try:
        store.record_receipt(
            dispatch_id=dispatch_id,
            outcome=outcome,
            summary=summary.strip(),
            files_changed=files_changed,
            remaining_work=remaining_work,
            launch_token=launch_token,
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
    except ValidationError as exc:
        subject = (
            "Receipt launch_token mismatch"
            if exc.details.get("reason") == "launch_token_mismatch"
            else "Receipt auto-ingest failed"
        )
        extra = {"error": exc.message}
        extra.update({k: v for k, v in exc.details.items() if v is not None})
        _escalate(
            subject,
            f"Failed to record receipt from {path}: {exc.message}",
            extra,
        )
        return False
    except MaoError as exc:
        _escalate(
            "Receipt auto-ingest failed",
            f"Failed to record receipt from {path}: {exc.message}",
            {"error": exc.message},
        )
        return False


def _stat_size(file_path: str | None, *, follow_symlinks: bool = True) -> int:
    if not file_path:
        return 0
    try:
        st = os.stat(file_path) if follow_symlinks else os.lstat(file_path)
        if not follow_symlinks and not stat.S_ISREG(st.st_mode):
            return 0
        return int(st.st_size)
    except OSError:
        return 0


def _write_log_line(log_fh: Any, text: str) -> None:
    try:
        log_fh.write(text.encode("utf-8", errors="replace"))
        log_fh.flush()
    except OSError:
        pass


def _build_unverified_escalation_kwargs(
    *,
    worker_id: str,
    dispatch_id: str,
    task_id: str,
    disp_after: dict[str, Any],
    log_file: str,
    exit_code: int | None = None,
    receipt_file: str | None = None,
    process_lost: bool = False,
    host: str = "local",
) -> dict[str, Any]:
    awaiting_remote_receipt = host != "local" and disp_after["status"] == "unverified"
    if disp_after["status"] == "circuit_broken":
        cb_note = (
            f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
        )
    elif awaiting_remote_receipt and int(disp_after["failure_count"]) >= DEFAULT_CIRCUIT_BREAK_FAILURES:
        cb_note = (
            " Remote receipt was not auto-ingested; run 'mao receipt ingest' to settle "
            "(further retries are blocked at "
            f"{disp_after['failure_count']} consecutive failures until receipt ingestion or 'mao task reopen')."
        )
    elif awaiting_remote_receipt:
        cb_note = (
            " Remote receipt was not auto-ingested; run 'mao receipt ingest' "
            "if the worker wrote a receipt on the remote host."
        )
    else:
        cb_note = ""
    if process_lost and exit_code is None:
        body = (
            f"Worker {worker_id} (dispatch {dispatch_id}) is no longer alive "
            f"and exited without recording a completion receipt. Dispatch marked "
            f"{disp_after['status']} and task marked failed.{cb_note} Log: {log_file}"
        )
    else:
        body = (
            f"Worker {worker_id} (dispatch {dispatch_id}) exited with code {exit_code} "
            f"without recording a completion receipt. Dispatch marked {disp_after['status']} "
            f"and task marked failed.{cb_note} Log: {log_file}"
        )
    payload: dict[str, Any] = {
        "worker_id": worker_id,
        "dispatch_id": dispatch_id,
        "log_file": log_file,
        "failure_count": disp_after["failure_count"],
        "circuit_broken": disp_after["status"] == "circuit_broken",
    }
    if awaiting_remote_receipt:
        payload["awaiting_remote_receipt"] = True
    if exit_code is not None:
        payload["exit_code"] = exit_code
    if receipt_file is not None:
        payload["receipt_file"] = receipt_file
    return {
        "kind": "escalation",
        "recipient": DEFAULT_COORDINATOR_RECIPIENT,
        "sender": worker_id,
        "task_id": task_id,
        "dispatch_id": dispatch_id,
        "subject": "Worker exited without completion receipt (unverified)",
        "body": body,
        "payload": payload,
    }


def settle_exited_worker(
    store: MaoStore,
    *,
    worker_id: str,
    exit_code: int | None = None,
    ended_at: str | None = None,
    termination_reason: str = "normal_exit",
    last_log_size: int | None = None,
    last_result_size: int | None = None,
    receipt_file: str | None = None,
    allowed_from: tuple[str, ...] = ACTIVE_WORKER_STATUSES,
    backfill_on_miss: bool = False,
    exit_confirmed_at: str | None = None,
) -> dict[str, Any]:
    """Atomically claim 'exited', auto-ingest receipt if present, or settle unverified."""
    now = ended_at or utc_now_iso()
    with store._connect(write=True) as conn:
        claimed_exit, worker_after = store.claim_worker_terminal(
            worker_id,
            "exited",
            exit_code=exit_code,
            ended_at=now,
            termination_reason=termination_reason,
            last_log_size=last_log_size,
            last_result_size=last_result_size,
            allowed_from=allowed_from,
            termination_pending=False,
            exit_confirmed_at=exit_confirmed_at,
        )
        dispatch_id = worker_after["dispatch_id"]
        task_id = worker_after["task_id"]
        run_id = worker_after["run_id"]
        if not claimed_exit:
            if backfill_on_miss:
                updates: dict[str, Any] = {}
                if last_log_size is not None:
                    updates["last_log_size"] = last_log_size
                if last_result_size is not None:
                    updates["last_result_size"] = last_result_size
                if worker_after["exit_code"] is None and exit_code is not None:
                    updates["exit_code"] = exit_code
                if updates:
                    worker_after = store.update_worker(worker_id, **updates)
            return {
                "claimed_exit": False,
                "worker": worker_after,
                "dispatch": store.get_dispatch(dispatch_id),
                "has_receipt": store.has_receipt(dispatch_id),
            }

        try:
            has_rcpt = ingest_receipt_file_if_present(
                store,
                worker_id=worker_id,
                dispatch_id=dispatch_id,
                task_id=task_id,
                run_id=run_id,
                receipt_file=receipt_file,
            )
        except Exception:
            has_rcpt = store.has_receipt(dispatch_id)
        if store.get_dispatch(dispatch_id).get("protocol") == "outcome-v2":
            store.mark_outcome_worker_ended(dispatch_id, now)
        elif not has_rcpt:
            process_lost = termination_reason == "process_lost"
            last_fail = (
                "Worker process exited without completion receipt"
                if process_lost and exit_code is None
                else f"Exited (code {exit_code}) without completion receipt"
            )
            claimed_disp, disp_after = store.claim_dispatch_terminal(
                dispatch_id,
                "unverified",
                ended_at=now,
                last_failure=last_fail,
                increment_failure=True,
            )
            if claimed_disp:
                mark_task_failed_if_current(store, task_id=task_id, dispatch_id=dispatch_id)
                msg_kwargs = _build_unverified_escalation_kwargs(
                    worker_id=worker_id,
                    dispatch_id=dispatch_id,
                    task_id=task_id,
                    disp_after=disp_after,
                    log_file=worker_after["log_file"],
                    exit_code=exit_code,
                    receipt_file=receipt_file,
                    process_lost=process_lost,
                    host=worker_after["host"],
                )
                store._send_message_conn(conn, run_id, **msg_kwargs)

        return {
            "claimed_exit": True,
            "worker": store.get_worker(worker_id),
            "dispatch": store.get_dispatch(dispatch_id),
            "has_receipt": has_rcpt,
        }


def reconcile_stranded_worker(
    store: MaoStore,
    worker_or_dispatch_id: str,
    *,
    stop_reason: str | None = None,
    abandon_reason: str | None = None,
) -> dict[str, Any]:
    """Idempotently finish dispatch/task/message settlement when a worker is terminal but its dispatch is not."""
    worker = store.get_worker(worker_or_dispatch_id)
    dispatch_id = worker["dispatch_id"]
    disp = store.get_dispatch(dispatch_id)
    if (
        worker["status"] not in TERMINAL_WORKER_STATUSES
        or disp["status"] in TERMINAL_DISPATCH_STATUSES
    ):
        return {"reconciled": False, "worker": worker, "dispatch": disp}

    with store._connect(write=True) as conn:
        worker = store.get_worker(worker["worker_id"])
        disp = store.get_dispatch(dispatch_id)
        if (
            worker["status"] not in TERMINAL_WORKER_STATUSES
            or disp["status"] in TERMINAL_DISPATCH_STATUSES
        ):
            return {"reconciled": False, "worker": worker, "dispatch": disp}

        worker_id = worker["worker_id"]
        task_id = worker["task_id"]
        run_id = worker["run_id"]
        now = worker.get("ended_at") or utc_now_iso()
        status = worker["status"]
        term_reason = worker.get("termination_reason")
        is_outcome_v2 = disp.get("protocol") == "outcome-v2"

        startup_failed = term_reason in ("spawn_failed", "supervisor_crashed", "startup_timeout")
        if is_outcome_v2 and (status != "exited" or startup_failed):
            store.mark_outcome_worker_ended(dispatch_id, now)
            return {"reconciled": True, "worker": worker, "dispatch": store.get_dispatch(dispatch_id)}

        effective_status = status
        if status == "released":
            if term_reason in ("stopped_by_coordinator", "stopped_by_signal", "dispatch_settled"):
                effective_status = "stopped"
            elif term_reason == "abandoned":
                effective_status = "abandoned"
            elif term_reason == "timeout":
                effective_status = "timed_out"
            else:
                effective_status = "exited"

        if effective_status == "stopped":
            reason = stop_reason or (
                "Stopped by signal"
                if term_reason == "stopped_by_signal"
                else "Stopped by coordinator"
            )
            claimed_disp, _ = store.claim_dispatch_terminal(
                dispatch_id,
                "stopped",
                ended_at=now,
                last_failure=reason,
            )
            if claimed_disp:
                mark_task_failed_if_current(
                    store,
                    task_id=task_id,
                    dispatch_id=dispatch_id,
                    only_if_statuses=("running", "dispatched"),
                    respect_open_gates=True,
                )
                if term_reason != "stopped_by_signal":
                    remote_warning = (
                        f"Stopped local SSH session for remote host {worker['host']!r}; "
                        "remote process exit is unverifiable unless confirmed on the remote host."
                        if worker["host"] != "local"
                        else None
                    )
                    msg_body = f"{reason}\nWarning: {remote_warning}" if remote_warning else reason
                    msg_payload: dict[str, Any] = {
                        "worker_id": worker_id,
                        "dispatch_id": dispatch_id,
                        "reason": reason,
                    }
                    if remote_warning:
                        msg_payload["local_only"] = True
                        msg_payload["warning"] = remote_warning
                    store._send_message_conn(
                        conn,
                        run_id,
                        "info",
                        recipient=DEFAULT_COORDINATOR_RECIPIENT,
                        sender="coordinator",
                        task_id=task_id,
                        dispatch_id=dispatch_id,
                        subject=f"Worker {worker_id} stopped",
                        body=msg_body,
                        payload=msg_payload,
                    )
        elif effective_status == "abandoned":
            reason = abandon_reason or "Abandoned by coordinator"
            warning = (
                "Dispatch fenced and settled as abandoned without terminating the underlying "
                "process; the OS or remote process may still be running."
            )
            claimed_disp, _ = store.claim_dispatch_terminal(
                dispatch_id,
                "failed",
                ended_at=now,
                last_failure=f"Abandoned: {reason}",
                increment_failure=False,
            )
            if claimed_disp:
                mark_task_failed_if_current(
                    store,
                    task_id=task_id,
                    dispatch_id=dispatch_id,
                    only_if_statuses=("running", "dispatched"),
                    respect_open_gates=True,
                )
                store._send_message_conn(
                    conn,
                    run_id,
                    "info",
                    recipient=DEFAULT_COORDINATOR_RECIPIENT,
                    sender="coordinator",
                    task_id=task_id,
                    dispatch_id=dispatch_id,
                    subject=f"Worker {worker_id} abandoned",
                    body=f"{reason}\nWarning: {warning}",
                    payload={
                        "worker_id": worker_id,
                        "dispatch_id": dispatch_id,
                        "reason": reason,
                        "warning": warning,
                    },
                )
        elif effective_status == "timed_out":
            claimed_disp, disp_after = store.claim_dispatch_terminal(
                dispatch_id,
                "failed",
                ended_at=now,
                last_failure=f"Worker exceeded timeout of {worker['timeout_sec']}s",
                increment_failure=True,
            )
            if claimed_disp:
                mark_task_failed_if_current(store, task_id=task_id, dispatch_id=dispatch_id)
                cb_note = (
                    f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                    if disp_after["status"] == "circuit_broken"
                    else ""
                )
                store._send_message_conn(
                    conn,
                    run_id,
                    "escalation",
                    recipient=DEFAULT_COORDINATOR_RECIPIENT,
                    sender=worker_id,
                    task_id=task_id,
                    dispatch_id=dispatch_id,
                    subject="Worker timed out",
                    body=(
                        f"Worker {worker_id} (dispatch {dispatch_id}) exceeded timeout of "
                        f"{worker['timeout_sec']}s.{cb_note} Log: {worker['log_file']}"
                    ),
                    payload={
                        "worker_id": worker_id,
                        "dispatch_id": dispatch_id,
                        "timeout_sec": int(worker["timeout_sec"]),
                        "log_file": worker["log_file"],
                        "failure_count": disp_after["failure_count"],
                        "circuit_broken": disp_after["status"] == "circuit_broken",
                    },
                )
        elif startup_failed:
            reason_meta = {
                "spawn_failed": ("Worker failed to spawn", "Worker failed to start"),
                "supervisor_crashed": (
                    "Worker supervisor crashed before child started",
                    "Worker supervisor crashed before start",
                ),
                "startup_timeout": (
                    "Worker timed out before supervisor started child",
                    "Worker failed to start (startup timeout)",
                ),
            }
            last_fail, subject = reason_meta[term_reason]
            claimed_disp, disp_after = store.claim_dispatch_terminal(
                dispatch_id,
                "failed",
                ended_at=now,
                last_failure=last_fail,
                increment_failure=True,
            )
            if claimed_disp:
                mark_task_failed_if_current(store, task_id=task_id, dispatch_id=dispatch_id)
                cb_note = (
                    f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                    if disp_after["status"] == "circuit_broken"
                    else ""
                )
                store._send_message_conn(
                    conn,
                    run_id,
                    "escalation",
                    recipient=DEFAULT_COORDINATOR_RECIPIENT,
                    sender=worker_id,
                    task_id=task_id,
                    dispatch_id=dispatch_id,
                    subject=subject,
                    body=(
                        f"Worker {worker_id} (dispatch {dispatch_id}): {last_fail}.{cb_note} "
                        f"Log: {worker['log_file']}"
                    ),
                    payload={
                        "worker_id": worker_id,
                        "dispatch_id": dispatch_id,
                        "termination_reason": term_reason,
                        "log_file": worker["log_file"],
                        "failure_count": disp_after["failure_count"],
                        "circuit_broken": disp_after["status"] == "circuit_broken",
                    },
                )
        else:
            receipt_file = None
            try:
                receipt_file = local_worker_receipt_file(store, worker, disp)
                has_rcpt = ingest_receipt_file_if_present(
                    store,
                    worker_id=worker_id,
                    dispatch_id=dispatch_id,
                    task_id=task_id,
                    run_id=run_id,
                    receipt_file=receipt_file,
                )
            except Exception:
                has_rcpt = store.has_receipt(dispatch_id)
            if is_outcome_v2:
                store.mark_outcome_worker_ended(dispatch_id, now)
            elif not has_rcpt:
                rc = worker.get("exit_code")
                process_lost = term_reason == "process_lost"
                last_fail = (
                    "Worker process exited without completion receipt"
                    if process_lost and rc is None
                    else f"Exited (code {rc}) without completion receipt"
                )
                claimed_disp, disp_after = store.claim_dispatch_terminal(
                    dispatch_id,
                    "unverified",
                    ended_at=now,
                    last_failure=last_fail,
                    increment_failure=True,
                )
                if claimed_disp:
                    mark_task_failed_if_current(store, task_id=task_id, dispatch_id=dispatch_id)
                    msg_kwargs = _build_unverified_escalation_kwargs(
                        worker_id=worker_id,
                        dispatch_id=dispatch_id,
                        task_id=task_id,
                        disp_after=disp_after,
                        log_file=worker["log_file"],
                        exit_code=rc,
                        receipt_file=receipt_file,
                        process_lost=process_lost,
                        host=worker["host"],
                    )
                    store._send_message_conn(conn, run_id, **msg_kwargs)

        return {
            "reconciled": True,
            "worker": store.get_worker(worker_id),
            "dispatch": store.get_dispatch(dispatch_id),
        }


def run_supervisor(state_dir: Path, worker_id: str, spec_file: Path) -> int:
    """Load the launch spec, run and supervise the worker process, and settle state on exit."""
    store = MaoStore(state_dir)
    try:
        spec_fd = open_regular_nofollow(spec_file, os.O_RDONLY)
        with os.fdopen(spec_fd, "r", encoding="utf-8") as spec_fh:
            raw_spec = json.load(spec_fh)
        frozen = store.get_worker_launch_spec(worker_id)
        if frozen is not None:
            if raw_spec != frozen or str(spec_file.absolute()) != frozen["manifest_file"]:
                raise ConflictError("Supervisor manifest does not match the frozen LaunchSpec")
            assert_distinct_launch_paths(launch_paths(frozen))
        elif store.get_worker(worker_id)["adapter"] == "codex":
            raise ConflictError("Codex worker has no frozen LaunchSpec")
    except (MaoError, OSError, ValueError) as exc:
        now = utc_now_iso()
        store.settle_worker_and_dispatch(
            worker_id, "exited", dispatch_status="failed", allowed_from=("starting",),
            exit_code=126, ended_at=now, termination_reason="spawn_failed",
            exit_confirmed_at=now, last_failure=f"Refused launch manifest: {exc}",
            increment_failure=True, release_worktree_reason="worker_spawn_failed",
        )
        return 1
    try:
        spec_file.unlink()
    except OSError:
        pass
    # Persist our own supervisor_pid immediately so a parent crash before recording
    # supervisor_pid never wedges the worker or disables crash/timeout recovery.
    store.record_supervisor_pid(worker_id, os.getpid())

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
    last_message_file = raw_spec.get("last_message_file")
    timeout_sec = int(raw_spec["timeout_sec"])
    worktree_spec = raw_spec.get("worktree") if isinstance(raw_spec.get("worktree"), dict) else None

    log_path = Path(log_file)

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

    def _backfill_worker_meta(rc_val: int | None) -> None:
        cur = store.get_worker(worker_id)
        updates: dict[str, Any] = {
            "last_log_size": _stat_size(log_file, follow_symlinks=False),
            "last_result_size": _local_result_size(),
        }
        if cur["exit_code"] is None and rc_val is not None:
            updates["exit_code"] = rc_val
        store.update_worker(worker_id, **updates)

    initial_worker = store.get_worker(worker_id)
    if initial_worker["status"] != "starting":
        if initial_worker["status"] in TERMINAL_WORKER_STATUSES:
            reconcile_stranded_worker(store, worker_id)
        return 0

    managed_logs_dir = Path(canonicalize_local_path(str(state_dir), "state_dir")) / "logs"
    try:
        if log_path.parent == managed_logs_dir:
            ensure_private_dir(log_path.parent, reject_symlink=True)
        else:
            log_path.parent.mkdir(parents=True, exist_ok=True)
        log_fd = open_regular_nofollow(
            log_path,
            os.O_WRONLY | os.O_CREAT | os.O_APPEND,
            0o600,
            harden_mode=0o600,
        )
    except (OSError, SafetyError) as exc:
        now = utc_now_iso()
        err_no = getattr(exc, "errno", None)

        def _log_open_fail_msg(
            _wrk: dict[str, Any], disp_after: dict[str, Any], _has_rcpt: bool
        ) -> dict[str, Any]:
            cb_note = (
                f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                if disp_after["status"] == "circuit_broken"
                else ""
            )
            return {
                "kind": "escalation",
                "recipient": DEFAULT_COORDINATOR_RECIPIENT,
                "sender": worker_id,
                "task_id": task_id,
                "dispatch_id": dispatch_id,
                "subject": "Worker failed to start",
                "body": (
                    f"Worker {worker_id} (dispatch {dispatch_id}) refused unsafe or unopenable "
                    f"log file {log_file}: {exc}.{cb_note}"
                ),
                "payload": {
                    "worker_id": worker_id,
                    "dispatch_id": dispatch_id,
                    "error": str(exc),
                    "errno": err_no,
                    "log_file": log_file,
                    "failure_count": disp_after["failure_count"],
                    "circuit_broken": disp_after["status"] == "circuit_broken",
                },
            }

        store.settle_worker_and_dispatch(
            worker_id,
            "exited",
            dispatch_status="failed",
            allowed_from=("starting",),
            exit_code=126,
            ended_at=now,
            termination_reason="spawn_failed",
            termination_pending=False,
            exit_confirmed_at=now,
            last_log_size=0,
            last_result_size=_local_result_size(),
            last_failure=f"Refused unsafe or unopenable log file {log_file}: {exc}",
            increment_failure=True,
            release_worktree_reason="worker_spawn_failed",
            message_builder=_log_open_fail_msg,
        )
        return 1

    with os.fdopen(log_fd, "ab") as log_fh:
        if host == "local" and receipt_file and os.path.lexists(receipt_file):
            _write_log_line(
                log_fh,
                f"[mao supervisor] refused launch: pre-existing receipt file at {receipt_file}\n",
            )
            now = utc_now_iso()

            def _preexisting_rcpt_msg(
                _wrk: dict[str, Any], disp_after: dict[str, Any], _has_rcpt: bool
            ) -> dict[str, Any]:
                cb_note = (
                    f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                    if disp_after["status"] == "circuit_broken"
                    else ""
                )
                return {
                    "kind": "escalation",
                    "recipient": DEFAULT_COORDINATOR_RECIPIENT,
                    "sender": worker_id,
                    "task_id": task_id,
                    "dispatch_id": dispatch_id,
                    "subject": "Worker failed to start",
                    "body": (
                        f"Worker {worker_id} (dispatch {dispatch_id}) refused to launch because "
                        f"receipt file {receipt_file} already exists on disk.{cb_note} Log: {log_file}"
                    ),
                    "payload": {
                        "worker_id": worker_id,
                        "dispatch_id": dispatch_id,
                        "reason": "preexisting_receipt_file",
                        "receipt_file": receipt_file,
                        "is_symlink": os.path.islink(receipt_file),
                        "log_file": log_file,
                        "failure_count": disp_after["failure_count"],
                        "circuit_broken": disp_after["status"] == "circuit_broken",
                    },
                }

            store.settle_worker_and_dispatch(
                worker_id,
                "exited",
                dispatch_status="failed",
                allowed_from=("starting",),
                exit_code=126,
                ended_at=now,
                termination_reason="spawn_failed",
                termination_pending=False,
                exit_confirmed_at=now,
                last_log_size=_stat_size(log_file, follow_symlinks=False),
                last_result_size=_local_result_size(),
                last_failure=f"Refused pre-existing receipt file {receipt_file}",
                increment_failure=True,
                release_worktree_reason="worker_spawn_failed",
                message_builder=_preexisting_rcpt_msg,
            )
            return 1

        def _settle_spawn_failure(
            err_text: str, rc_val: int, *, allowed_from: tuple[str, ...] = ("starting",)
        ) -> None:
            _write_log_line(log_fh, f"[mao supervisor] failed to start worker: {err_text}\n")
            now_sf = utc_now_iso()

            def _spawn_fail_msg(
                _wrk: dict[str, Any], disp_after: dict[str, Any], _has_rcpt: bool
            ) -> dict[str, Any]:
                cb_note = (
                    f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                    if disp_after["status"] == "circuit_broken"
                    else ""
                )
                return {
                    "kind": "escalation",
                    "recipient": DEFAULT_COORDINATOR_RECIPIENT,
                    "sender": worker_id,
                    "task_id": task_id,
                    "dispatch_id": dispatch_id,
                    "subject": "Worker failed to start",
                    "body": (
                        f"Worker {worker_id} (dispatch {dispatch_id}) failed to spawn: {err_text}.{cb_note} "
                        f"Log: {log_file}"
                    ),
                    "payload": {
                        "worker_id": worker_id,
                        "dispatch_id": dispatch_id,
                        "error": err_text,
                        "log_file": log_file,
                        "failure_count": disp_after["failure_count"],
                        "circuit_broken": disp_after["status"] == "circuit_broken",
                    },
                }

            store.settle_worker_and_dispatch(
                worker_id,
                "exited",
                dispatch_status="failed",
                allowed_from=allowed_from,
                exit_code=rc_val,
                ended_at=now_sf,
                termination_reason="spawn_failed",
                termination_pending=False,
                exit_confirmed_at=now_sf,
                last_log_size=_stat_size(log_file, follow_symlinks=False),
                last_result_size=_local_result_size(),
                last_failure=f"Worker failed to spawn: {err_text}",
                increment_failure=True,
                release_worktree_reason="worker_spawn_failed",
                message_builder=_spawn_fail_msg,
            )

        ack_r: int | None = None
        ack_w: int | None = None
        err_r: int | None = None
        err_w: int | None = None
        cwd_fd: int | None = None
        try:
            # W3: For worktree-bound local workers, revalidate checkout identity and pin the verified directory FD across launch.
            if host == "local" and worktree_spec is not None:
                from mao.worktrees import verify_worktree_identity

                ident = verify_worktree_identity(worktree_spec, require_branch_match=True)
                open_flags = (
                    os.O_RDONLY
                    | getattr(os, "O_DIRECTORY", 0)
                    | getattr(os, "O_NOFOLLOW", 0)
                )
                cwd_fd = os.open(workdir, open_flags)
                st_fd = os.fstat(cwd_fd)
                expected_dev = worktree_spec.get("dev")
                expected_ino = worktree_spec.get("ino")
                if not stat.S_ISDIR(st_fd.st_mode) or (
                    int(st_fd.st_dev),
                    int(st_fd.st_ino),
                ) != (int(ident["dev"]), int(ident["ino"])) or (
                    expected_dev is not None
                    and expected_ino is not None
                    and (int(st_fd.st_dev), int(st_fd.st_ino))
                    != (int(expected_dev), int(expected_ino))
                ):
                    raise SafetyError(
                        f"Worktree directory identity changed before worker launch: {workdir}",
                        details={"reason": "worktree_identity_changed", "workdir": workdir},
                    )
            _preflight_exec_target(
                exec_command, cwd=workdir if host == "local" else None, env=merged_env
            )
            if frozen is not None:
                assert_distinct_launch_paths(launch_paths(frozen))
            if last_message_file is not None:
                os.close(open_regular_nofollow(
                    Path(last_message_file), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600,
                ))
            ack_r, ack_w = os.pipe()
            err_r, err_w = os.pipe()
            helper_cmd = [
                sys.executable,
                "-S",
                "-c",
                _EXEC_ACK_HELPER,
                str(ack_r),
                str(err_w),
                str(cwd_fd if cwd_fd is not None else -1),
                *exec_command,
            ]
            pass_fds: tuple[int, ...] = (
                (ack_r, err_w, cwd_fd) if cwd_fd is not None else (ack_r, err_w)
            )
            proc = subprocess.Popen(
                helper_cmd,
                cwd=None if cwd_fd is not None else (workdir if host == "local" else None),
                env=merged_env,
                stdin=subprocess.DEVNULL,
                stdout=log_fh,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                pass_fds=pass_fds,
            )
        except (OSError, MaoError) as exc:
            _close_fd(ack_r)
            _close_fd(ack_w)
            _close_fd(err_r)
            _close_fd(err_w)
            _close_fd(cwd_fd)
            rc_sf = 127 if isinstance(exc, FileNotFoundError) else 126
            _settle_spawn_failure(str(exc), rc_sf, allowed_from=("starting",))
            return 1
        finally:
            _close_fd(ack_r)
            _close_fd(err_w)
            _close_fd(cwd_fd)

        child_pid = proc.pid
        child_pgid = _safe_getpgid(child_pid)
        child_start_token = get_process_start_token(child_pid)
        start_now = dispatch_timestamp()
        try:
            claimed_run, _ = store.claim_worker_running(
                worker_id,
                pid=child_pid,
                pgid=child_pgid,
                supervisor_pid=os.getpid(),
                started_at=start_now,
                last_log_size=_stat_size(log_file, follow_symlinks=False),
                last_result_size=_local_result_size(),
                process_start_token=child_start_token,
            )
        except Exception as exc:
            _close_fd(ack_w)
            _close_fd(err_r)
            _write_log_line(
                log_fh,
                (
                    f"[mao supervisor] failed to persist running claim "
                    f"({type(exc).__name__}: {exc}); terminating pre-exec helper.\n"
                ),
            )
            terminate_process_group(
                child_pid, child_pgid, grace_sec=_TERMINATE_GRACE_SEC, proc=proc
            )
            return 1

        if not claimed_run:
            # Worker was stopped, abandoned, or its dispatch settled concurrently while spawning.
            # Close ack_w without sending ACK so the helper exits without ever executing the agent.
            _close_fd(ack_w)
            _close_fd(err_r)
            current_before = store.get_worker(worker_id)
            rc = terminate_process_group(
                child_pid, child_pgid, grace_sec=_TERMINATE_GRACE_SEC, proc=proc
            )
            if current_before["status"] == "abandoned":
                reconcile_stranded_worker(store, worker_id)
                _write_log_line(
                    log_fh,
                    "[mao supervisor] worker was abandoned before child exec started; aborted pre-exec helper.\n",
                )
                return 0
            _write_log_line(
                log_fh,
                "[mao supervisor] worker was stopped/settled before start completed; aborted pre-exec helper.\n",
            )
            _backfill_worker_meta(rc)
            if not (is_pid_alive(child_pid) or is_pgid_alive(child_pgid)):
                store.confirm_worker_exit(
                    worker_id,
                    clear_termination_pending=True,
                    mark_exit_confirmed=(host == "local"),
                )
            reconcile_stranded_worker(store, worker_id)
            return 0

        # Claim committed to SQLite: release pre-exec helper to os.execvp the agent.
        try:
            assert ack_w is not None
            os.write(ack_w, b"G")
        except OSError:
            pass
        finally:
            _close_fd(ack_w)

        exec_err_bytes = _read_exec_err_pipe(err_r) if err_r is not None else b""
        _close_fd(err_r)
        if exec_err_bytes:
            terminate_process_group(
                child_pid, child_pgid, grace_sec=1.0, proc=proc
            )
            err_decoded = exec_err_bytes.decode("utf-8", errors="replace").strip()
            parts = err_decoded.split(":", 2)
            exc_type = parts[1] if len(parts) >= 2 else "OSError"
            exc_msg = parts[2] if len(parts) >= 3 else err_decoded
            rc_exec = 127 if exc_type == "FileNotFoundError" else 126
            _settle_spawn_failure(exc_msg, rc_exec, allowed_from=("starting", "running"))
            return 1

        deadline = time.monotonic() + max(1, timeout_sec)
        timed_out = False
        claimed_timeout = False
        stopped_by_signal = False

        while True:
            rc = proc.poll()
            if rc is not None:
                break

            if stop_requested:
                stopped_by_signal = True
                # Settle atomically with termination_pending=True BEFORE sleeping in
                # terminate_process_group so a SIGKILL during grace cannot strand the task
                # or open the task slot before physical PGID exit is confirmed.
                store.settle_worker_and_dispatch(
                    worker_id,
                    "stopped",
                    dispatch_status="stopped",
                    allowed_from=ACTIVE_WORKER_STATUSES,
                    ended_at=utc_now_iso(),
                    termination_reason="stopped_by_signal",
                    termination_pending=True,
                    last_failure="Stopped by signal",
                    task_only_if_statuses=("running", "dispatched"),
                    respect_open_gates=True,
                )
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
                timeout_receipt_ingested = False
                try:
                    timeout_receipt_ingested = ingest_receipt_file_if_present(
                        store,
                        worker_id=worker_id,
                        dispatch_id=dispatch_id,
                        task_id=task_id,
                        run_id=run_id,
                        receipt_file=receipt_file if host == "local" else None,
                    )
                except Exception as exc:
                    _write_log_line(
                        log_fh,
                        (
                            f"[mao supervisor] receipt auto-ingest failed before hard timeout "
                            f"({type(exc).__name__}: {exc}); continuing timeout settlement.\n"
                        ),
                    )
                    try:
                        timeout_receipt_ingested = store.has_receipt(dispatch_id)
                    except Exception:
                        timeout_receipt_ingested = False

                def _timeout_msg(
                    _wrk: dict[str, Any], disp_after: dict[str, Any], has_rcpt: bool
                ) -> dict[str, Any]:
                    if timeout_receipt_ingested or has_rcpt:
                        return {
                            "kind": "escalation",
                            "recipient": DEFAULT_COORDINATOR_RECIPIENT,
                            "sender": worker_id,
                            "task_id": task_id,
                            "dispatch_id": dispatch_id,
                            "subject": "Worker timed out after recording receipt",
                            "body": (
                                f"Worker {worker_id} (dispatch {dispatch_id}) exceeded timeout of "
                                f"{timeout_sec}s but had already recorded a completion receipt, "
                                f"which was ingested. Log: {log_file}"
                            ),
                            "payload": {
                                "worker_id": worker_id,
                                "dispatch_id": dispatch_id,
                                "timeout_sec": timeout_sec,
                                "log_file": log_file,
                            },
                        }
                    cb_note = (
                        f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                        if disp_after["status"] == "circuit_broken"
                        else ""
                    )
                    return {
                        "kind": "escalation",
                        "recipient": DEFAULT_COORDINATOR_RECIPIENT,
                        "sender": worker_id,
                        "task_id": task_id,
                        "dispatch_id": dispatch_id,
                        "subject": "Worker timed out",
                        "body": (
                            f"Worker {worker_id} (dispatch {dispatch_id}) exceeded timeout of "
                            f"{timeout_sec}s.{cb_note} Log: {log_file}"
                        ),
                        "payload": {
                            "worker_id": worker_id,
                            "dispatch_id": dispatch_id,
                            "timeout_sec": timeout_sec,
                            "log_file": log_file,
                            "failure_count": disp_after["failure_count"],
                            "circuit_broken": disp_after["status"] == "circuit_broken",
                        },
                    }

                # Atomically settle worker + dispatch + task + escalation with
                # termination_pending=True BEFORE killing the child so a crash during
                # terminate_process_group keeps the task fenced and tracked in refresh loops.
                settled_to = store.settle_worker_and_dispatch(
                    worker_id,
                    "timed_out",
                    dispatch_status="failed",
                    allowed_from=("running", "stalled"),
                    ended_at=utc_now_iso(),
                    termination_reason="timeout",
                    termination_pending=True,
                    last_failure=f"Worker exceeded timeout of {timeout_sec}s",
                    increment_failure=True,
                    skip_dispatch_if_receipt=True,
                    message_builder=_timeout_msg,
                )
                claimed_timeout = bool(settled_to["claimed_worker"])
                current_on_timeout = settled_to["worker"]
                if not claimed_timeout and current_on_timeout["status"] == "abandoned":
                    reconcile_stranded_worker(store, worker_id)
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
    final_log_size = _stat_size(log_file, follow_symlinks=False)
    final_result_size = _local_result_size()
    child_group_alive = is_pid_alive(child_pid) or is_pgid_alive(child_pgid)

    if timed_out or stopped_by_signal:
        _backfill_worker_meta(rc)
        if not child_group_alive:
            store.confirm_worker_exit(
                worker_id,
                confirmed_at=end_now,
                clear_termination_pending=True,
                mark_exit_confirmed=(host == "local"),
            )
        if not claimed_timeout:
            reconcile_stranded_worker(store, worker_id)
        return 0

    current_worker = store.get_worker(worker_id)
    if current_worker["status"] in TERMINAL_WORKER_STATUSES:
        _backfill_worker_meta(rc)
        if (
            current_worker["status"] in ("stopped", "timed_out")
            or current_worker.get("termination_pending")
        ) and current_worker["status"] != "abandoned":
            if child_group_alive:
                terminate_process_group(
                    child_pid, child_pgid, grace_sec=_TERMINATE_GRACE_SEC, proc=proc
                )
                child_group_alive = is_pid_alive(child_pid) or is_pgid_alive(child_pgid)
            if not child_group_alive:
                store.confirm_worker_exit(
                    worker_id,
                    confirmed_at=end_now,
                    clear_termination_pending=True,
                    mark_exit_confirmed=(host == "local"),
                )
        elif current_worker["status"] == "abandoned" and host == "local" and not child_group_alive:
            store.confirm_worker_exit(
                worker_id,
                confirmed_at=end_now,
                clear_termination_pending=False,
                mark_exit_confirmed=True,
            )
        reconcile_stranded_worker(store, worker_id)
        return 0

    # Normal child exit before timeout: atomically claim 'exited' + ingest receipt or settle unverified.
    if host == "local":
        exit_conf: str | None = end_now if not child_group_alive else None
    else:
        exit_conf = (
            end_now
            if is_confirmed_remote_exit(
                {"termination_reason": "normal_exit", "exit_code": rc}
            )
            else None
        )
    res = settle_exited_worker(
        store,
        worker_id=worker_id,
        exit_code=rc,
        ended_at=end_now,
        termination_reason="normal_exit",
        last_log_size=final_log_size,
        last_result_size=final_result_size,
        receipt_file=receipt_file if host == "local" else None,
        allowed_from=ACTIVE_WORKER_STATUSES,
        backfill_on_miss=True,
        exit_confirmed_at=exit_conf,
    )
    if not res["claimed_exit"]:
        reconcile_stranded_worker(store, worker_id)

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
