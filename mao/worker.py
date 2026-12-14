"""Worker lifecycle management, passive heartbeat monitoring, and stall detection for mao."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from typing import Any, Callable

from mao._supervisor import (
    ingest_receipt_file_if_present,
    is_pid_alive,
    mark_task_failed_if_current,
    terminate_process_group,
)
from mao.adapters import render_launch_spec
from mao.db import MaoStore
from mao.errors import ConflictError, ValidationError
from mao.models import (
    ACTIVE_WORKER_STATUSES,
    DEFAULT_COORDINATOR_RECIPIENT,
    DEFAULT_STALL_TIMEOUT_SEC,
    DEFAULT_TIMEOUT_SEC,
    TERMINAL_DISPATCH_STATUSES,
    TERMINAL_WORKER_STATUSES,
    utc_now_iso,
    utc_today_str,
)

_SETTLED_DISPATCH_STATUSES = TERMINAL_DISPATCH_STATUSES
_STARTUP_HANDOFF_TIMEOUT_SEC = 3.0
_STARTUP_POLL_INTERVAL_SEC = 0.05
_SUPERVISOR_FINALIZE_WAIT_SEC = 0.3
_WAIT_POLL_INTERVAL_SEC = 0.1
_STOP_GRACE_SEC = 2.0


_DEFAULT_READ_MAX_BYTES = 65536


def _utf8_expected_len(lead_byte: int) -> int:
    if lead_byte < 0x80:
        return 1
    if 0xC2 <= lead_byte <= 0xDF:
        return 2
    if 0xE0 <= lead_byte <= 0xEF:
        return 3
    if 0xF0 <= lead_byte <= 0xF4:
        return 4
    return 1


def _trim_incomplete_utf8_tail(raw: bytes) -> bytes:
    """Drop a trailing incomplete multi-byte UTF-8 sequence (1-3 bytes) at a chunk boundary."""
    n = len(raw)
    if n == 0:
        return raw
    idx = n - 1
    checked = 0
    while idx >= 0 and checked < 3 and (raw[idx] & 0xC0) == 0x80:
        idx -= 1
        checked += 1
    if idx < 0 or (raw[idx] & 0xC0) == 0x80:
        return raw
    expected = _utf8_expected_len(raw[idx])
    if expected > 1 and (n - idx) < expected:
        return raw[:idx]
    return raw


def compute_worker_liveness(
    worker: dict[str, Any], *, pid_alive: bool, sup_alive: bool
) -> str:
    """Return Orca-aligned 3-state liveness verdict: 'live', 'exited', or 'unverifiable'."""
    status = worker["status"]
    host = worker.get("host", "local")
    pid = worker.get("pid")
    sup_pid = worker.get("supervisor_pid")

    if status == "abandoned":
        if host != "local":
            return "unverifiable"
        if pid is None:
            return "unverifiable"
        return "live" if pid_alive else "exited"

    if status == "starting":
        if sup_pid is not None:
            return "live" if sup_alive else "exited"
        return "unverifiable"

    if pid is not None:
        return "live" if pid_alive else "exited"

    if status in ("exited", "stopped", "timed_out", "released"):
        return "exited"
    return "unverifiable"


def compute_worker_next_action(
    worker: dict[str, Any], *, liveness: str, pid_alive: bool
) -> list[str] | None:
    """Compute conditional next CLI command for a worker (or None when no action is owed)."""
    status = worker["status"]
    worker_id = worker["worker_id"]
    if status == "released":
        return None
    if status == "stalled":
        return ["mao", "worker", "read", worker_id]
    if status in ("exited", "stopped", "timed_out"):
        if pid_alive:
            return ["mao", "worker", "status", worker_id]
        return ["mao", "worker", "release", worker_id]
    if status == "abandoned":
        if liveness == "exited" and not pid_alive:
            return ["mao", "worker", "release", worker_id]
        return None
    if status == "running" and liveness == "live":
        return None
    if liveness == "unverifiable":
        return None
    return ["mao", "worker", "status", worker_id]


def _parse_iso_epoch(ts: str | None) -> float | None:
    """Parse an ISO-8601 UTC timestamp string into POSIX epoch seconds (Python 3.9+ safe)."""
    if not ts:
        return None
    normalized = ts.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _epoch_to_iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _stat_file(path_str: str | None) -> tuple[bool, int | None, float | None]:
    """Return (exists, size_bytes, mtime_epoch) for a file path."""
    if not path_str:
        return False, None, None
    try:
        st = Path(path_str).stat()
        return True, int(st.st_size), float(st.st_mtime)
    except OSError:
        return False, None, None


def _build_supervisor_env() -> dict[str, str]:
    """Build environment ensuring mao package is importable by python3 -m mao._supervisor."""
    env = os.environ.copy()
    repo_root = str(Path(__file__).resolve().parent.parent)
    existing = env.get("PYTHONPATH", "")
    parts = [p for p in existing.split(os.pathsep) if p] if existing else []
    if repo_root not in parts:
        parts.insert(0, repo_root)
    env["PYTHONPATH"] = os.pathsep.join(parts)
    return env


class WorkerManager:
    """Manages detached local/SSH headless workers backed by MaoStore."""

    def __init__(self, store: MaoStore) -> None:
        self.store = store
        self._spawned_supervisors: dict[str, subprocess.Popen[bytes]] = {}

    def _reap_finished_supervisors(self) -> None:
        """Poll any supervisor Popen handles launched by this manager to prevent macOS zombies."""
        for wid, proc in list(self._spawned_supervisors.items()):
            if proc.poll() is not None:
                self._spawned_supervisors.pop(wid, None)

    def start_worker(
        self,
        task_id: str,
        *,
        adapter: str,
        host: str = "local",
        workdir: str | None = None,
        model: str | None = None,
        effort: str | None = None,
        permission_mode: str | None = None,
        allowed_tools: list[str] | None = None,
        disallowed_tools: list[str] | None = None,
        allow_interactive_tools: bool = False,
        dangerously_skip_permissions: bool = False,
        timeout_sec: int = DEFAULT_TIMEOUT_SEC,
        stall_timeout_sec: int = DEFAULT_STALL_TIMEOUT_SEC,
        log_file: str | None = None,
        result_file: str | None = None,
        retry_of: str | None = None,
        change_summary: str = "",
        dispatch_id: str | None = None,
        binary: str | None = None,
        command_template: list[str] | None = None,
        env_path: str | None = None,
        prompt_prefix: str | None = None,
        wait: bool = False,
        dry_run: bool = False,
        on_worker_registered: Callable[[dict[str, Any], dict[str, Any], dict[str, Any]], None] | None = None,
    ) -> dict[str, Any]:
        """Validate safety rules, create a dispatch, and launch a supervised headless worker."""
        if not isinstance(timeout_sec, int) or isinstance(timeout_sec, bool) or timeout_sec <= 0:
            raise ValidationError(
                "timeout_sec must be a positive integer",
                details={"timeout_sec": timeout_sec},
            )
        if (
            not isinstance(stall_timeout_sec, int)
            or isinstance(stall_timeout_sec, bool)
            or stall_timeout_sec <= 0
        ):
            raise ValidationError(
                "stall_timeout_sec must be a positive integer",
                details={"stall_timeout_sec": stall_timeout_sec},
            )

        task = self.store.get_task(task_id)
        effective_workdir = (
            workdir.strip() if workdir is not None and workdir.strip() else task["task_dir"]
        )
        effective_result_file = result_file if result_file is not None else task["result_file"]
        open_gates = self.store.list_gates(task_id=task_id, status="open")

        # Validate adapter, brief existence, SSH host safety, and permission gates BEFORE
        # mutating SQLite so rejected starts never leave orphan dispatch rows.
        preview_dispatch_id = dispatch_id or f"{utc_today_str()}-{task['slug']}-preview"
        preview_spec = render_launch_spec(
            adapter=adapter,
            brief_path=task["brief_path"],
            dispatch_id=preview_dispatch_id,
            task_id=task["task_id"],
            run_id=task["run_id"],
            task_dir=task["task_dir"],
            workdir=effective_workdir,
            state_dir=str(self.store.state_dir),
            host=host,
            result_file=effective_result_file,
            retry_of=retry_of,
            change_summary=change_summary,
            model=model,
            effort=effort,
            permission_mode=permission_mode,
            allowed_tools=allowed_tools,
            disallowed_tools=disallowed_tools,
            allow_interactive_tools=allow_interactive_tools,
            dangerously_skip_permissions=dangerously_skip_permissions,
            timeout_sec=timeout_sec,
            binary=binary,
            command_template=command_template,
            env_path=env_path,
            validate_brief_exists=True,
            open_gates=open_gates,
            prompt_prefix=prompt_prefix,
        )

        if dry_run:
            return {
                "dry_run": True,
                "launch_spec": preview_spec.to_dict(),
            }

        # Refresh any existing active/stalled workers for this task and guard against live stalled workers.
        for existing in self.store.list_workers(run_id=task["run_id"]):
            if existing["task_id"] == task_id and existing["status"] in ACTIVE_WORKER_STATUSES:
                refreshed = self.refresh_worker(existing["worker_id"])
                if refreshed["worker"]["status"] in ACTIVE_WORKER_STATUSES:
                    raise ConflictError(
                        f"Task {task_id!r} already has an active or stalled worker "
                        f"({refreshed['worker']['worker_id']}, status={refreshed['worker']['status']}); "
                        f"stop it before re-dispatching.",
                        details={"worker_id": refreshed["worker"]["worker_id"]},
                    )

        dispatch = self.store.create_dispatch(
            task_id=task_id,
            retry_of=retry_of,
            change_summary=change_summary,
            dispatch_id=dispatch_id,
        )
        real_dispatch_id = dispatch["dispatch_id"]

        spec = render_launch_spec(
            adapter=adapter,
            brief_path=task["brief_path"],
            dispatch_id=real_dispatch_id,
            task_id=task["task_id"],
            run_id=task["run_id"],
            task_dir=task["task_dir"],
            workdir=effective_workdir,
            state_dir=str(self.store.state_dir),
            host=host,
            result_file=effective_result_file,
            retry_of=dispatch["retry_of"],
            change_summary=change_summary,
            model=model,
            effort=effort,
            permission_mode=permission_mode,
            allowed_tools=allowed_tools,
            disallowed_tools=disallowed_tools,
            allow_interactive_tools=allow_interactive_tools,
            dangerously_skip_permissions=dangerously_skip_permissions,
            timeout_sec=timeout_sec,
            binary=binary,
            command_template=command_template,
            env_path=env_path,
            validate_brief_exists=True,
            open_gates=open_gates,
            prompt_prefix=prompt_prefix,
        )

        effective_log_file = (
            log_file.strip()
            if log_file is not None and log_file.strip()
            else str(Path(task["task_dir"]) / f"{real_dispatch_id}.log")
        )

        worker = self.store.register_worker(
            real_dispatch_id,
            adapter=spec.adapter,
            host=spec.host,
            workdir=spec.workdir,
            model=model,
            effort=effort,
            permission_mode=spec.permission_mode,
            allowed_tools=spec.allowed_tools,
            disallowed_tools=spec.disallowed_tools,
            skip_permissions=spec.skip_permissions,
            timeout_sec=timeout_sec,
            stall_timeout_sec=stall_timeout_sec,
            command=spec.exec_command,
            prompt_prefix=spec.prompt_prefix,
            log_file=effective_log_file,
            result_file=effective_result_file,
            status="starting",
        )
        if on_worker_registered is not None:
            on_worker_registered(worker, dispatch, spec.to_dict())

        specs_dir = Path(self.store.state_dir) / "specs"
        spec_path = specs_dir / f"{worker['worker_id']}.json"

        supervisor_payload = {
            "worker_id": worker["worker_id"],
            "dispatch_id": real_dispatch_id,
            "task_id": task["task_id"],
            "run_id": task["run_id"],
            "adapter": spec.adapter,
            "host": spec.host,
            "workdir": spec.workdir,
            "exec_command": spec.exec_command,
            "env": spec.env,
            "log_file": effective_log_file,
            "result_file": effective_result_file,
            "receipt_file": spec.receipt_file,
            "timeout_sec": timeout_sec,
        }

        supervisor_cmd = [
            sys.executable,
            "-m",
            "mao._supervisor",
            "--state-dir",
            str(self.store.state_dir),
            "--worker-id",
            worker["worker_id"],
            "--spec-file",
            str(spec_path),
        ]

        try:
            specs_dir.mkdir(parents=True, exist_ok=True)
            spec_path.write_text(json.dumps(supervisor_payload, indent=2), encoding="utf-8")
            supervisor_proc = subprocess.Popen(
                supervisor_cmd,
                env=_build_supervisor_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        except Exception as exc:
            try:
                spec_path.unlink()
            except OSError:
                pass
            now = utc_now_iso()
            claimed, _ = self.store.claim_worker_terminal(
                worker["worker_id"],
                "exited",
                exit_code=126,
                ended_at=now,
                termination_reason="spawn_failed",
                allowed_from=("starting",),
            )
            if claimed:
                self.store.claim_dispatch_terminal(
                    real_dispatch_id,
                    "failed",
                    ended_at=now,
                    last_failure=f"Failed to launch supervisor: {exc}",
                    increment_failure=True,
                )
                mark_task_failed_if_current(
                    self.store, task_id=task["task_id"], dispatch_id=real_dispatch_id
                )
                self.store.send_message(
                    task["run_id"],
                    "escalation",
                    recipient=DEFAULT_COORDINATOR_RECIPIENT,
                    sender=worker["worker_id"],
                    task_id=task["task_id"],
                    dispatch_id=real_dispatch_id,
                    subject="Worker supervisor failed to launch",
                    body=(
                        f"Failed to launch supervisor for worker {worker['worker_id']} "
                        f"(dispatch {real_dispatch_id}): {exc}"
                    ),
                    payload={
                        "worker_id": worker["worker_id"],
                        "dispatch_id": real_dispatch_id,
                        "error": str(exc),
                    },
                )
            raise

        self._spawned_supervisors[worker["worker_id"]] = supervisor_proc
        worker = self.store.update_worker(
            worker["worker_id"], supervisor_pid=supervisor_proc.pid
        )

        # Wait briefly until supervisor transitions the worker out of 'starting' and records pid.
        handoff_deadline = time.monotonic() + _STARTUP_HANDOFF_TIMEOUT_SEC
        while time.monotonic() < handoff_deadline:
            worker = self.store.get_worker(worker["worker_id"])
            if worker["status"] != "starting":
                break
            if supervisor_proc.poll() is not None:
                worker = self.store.get_worker(worker["worker_id"])
                break
            time.sleep(_STARTUP_POLL_INTERVAL_SEC)

        if worker["status"] == "starting" and supervisor_proc.poll() is not None:
            try:
                spec_path.unlink()
            except OSError:
                pass
            now = utc_now_iso()
            claimed, worker = self.store.claim_worker_terminal(
                worker["worker_id"],
                "exited",
                exit_code=supervisor_proc.returncode,
                ended_at=now,
                termination_reason="supervisor_crashed",
                allowed_from=("starting",),
            )
            if claimed:
                self.store.claim_dispatch_terminal(
                    real_dispatch_id,
                    "failed",
                    ended_at=now,
                    last_failure=f"Supervisor exited with code {supervisor_proc.returncode} before starting worker",
                    increment_failure=True,
                )
                mark_task_failed_if_current(
                    self.store, task_id=task["task_id"], dispatch_id=real_dispatch_id
                )
                self.store.send_message(
                    task["run_id"],
                    "escalation",
                    recipient=DEFAULT_COORDINATOR_RECIPIENT,
                    sender=worker["worker_id"],
                    task_id=task["task_id"],
                    dispatch_id=real_dispatch_id,
                    subject="Worker supervisor exited before starting worker",
                    body=(
                        f"Supervisor for worker {worker['worker_id']} exited with code "
                        f"{supervisor_proc.returncode} before launching the child process."
                    ),
                    payload={
                        "worker_id": worker["worker_id"],
                        "dispatch_id": real_dispatch_id,
                        "exit_code": supervisor_proc.returncode,
                    },
                )

        self._reap_finished_supervisors()

        if wait:
            return self.wait_worker(
                worker["worker_id"],
                timeout_sec=timeout_sec,
                launch_spec=spec.to_dict(),
            )

        worker = self.store.get_worker(worker["worker_id"])
        dispatch = self.store.get_dispatch(real_dispatch_id)
        return {
            "dispatch": dispatch,
            "worker": worker,
            "launch_spec": spec.to_dict(),
        }

    def wait_worker(
        self,
        worker_or_dispatch_id: str,
        *,
        timeout_sec: int | None = None,
        launch_spec: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Poll refresh until both worker and dispatch reach terminal states."""
        self._reap_finished_supervisors()
        worker = self.store.get_worker(worker_or_dispatch_id)
        worker_id = worker["worker_id"]
        dispatch_id = worker["dispatch_id"]
        effective_timeout = int(timeout_sec if timeout_sec is not None else worker["timeout_sec"])

        # Wait for actual settlement, not supervisor-process exit: the supervisor
        # detaches, so its launcher can exit while the worker is still running.
        # Poll refresh until both worker and dispatch are terminal, bounded by
        # the hard timeout plus a finalize grace period.
        wait_deadline = time.monotonic() + max(1, effective_timeout) + 30
        while time.monotonic() < wait_deadline:
            self.refresh_worker(worker_id)
            worker = self.store.get_worker(worker_id)
            dispatch = self.store.get_dispatch(dispatch_id)
            if (
                worker["status"] not in ACTIVE_WORKER_STATUSES
                and dispatch["status"] in TERMINAL_DISPATCH_STATUSES
            ):
                break
            time.sleep(_WAIT_POLL_INTERVAL_SEC)

        worker = self.store.get_worker(worker_id)
        dispatch = self.store.get_dispatch(dispatch_id)
        result: dict[str, Any] = {
            "dispatch": dispatch,
            "worker": worker,
            "receipt": dispatch.get("receipt"),
        }
        if launch_spec is not None:
            result["launch_spec"] = launch_spec
        return result

    def refresh_worker(self, worker_or_dispatch_id: str) -> dict[str, Any]:
        """Inspect PID/supervisor liveness, crash/timeout recovery, passive heartbeats, and stalls."""
        self._reap_finished_supervisors()
        worker = self.store.get_worker(worker_or_dispatch_id)
        worker_id = worker["worker_id"]
        dispatch_id = worker["dispatch_id"]
        is_local = worker["host"] == "local"

        log_exists, log_size_opt, log_mtime = _stat_file(worker.get("log_file"))
        log_size = log_size_opt if log_size_opt is not None else 0
        # Never stat a remote SSH result_file path on the local filesystem.
        if is_local:
            result_exists, result_size_opt, result_mtime = _stat_file(worker.get("result_file"))
        else:
            result_exists, result_size_opt, result_mtime = False, None, None
        result_size_db = result_size_opt if result_size_opt is not None else 0

        pid_alive = is_pid_alive(worker.get("pid"))
        sup_pid = worker.get("supervisor_pid")
        sup_alive = is_pid_alive(sup_pid)
        stalled = False

        # Crash recovery: supervisor died while worker was still in 'starting'.
        if worker["status"] == "starting" and sup_pid is not None and not sup_alive:
            worker = self.store.get_worker(worker_id)
            pid_alive = is_pid_alive(worker.get("pid"))
            if worker["status"] == "starting":
                spec_path = Path(self.store.state_dir) / "specs" / f"{worker_id}.json"
                try:
                    spec_path.unlink()
                except OSError:
                    pass
                now = utc_now_iso()
                claimed, worker = self.store.claim_worker_terminal(
                    worker_id,
                    "exited",
                    ended_at=now,
                    termination_reason="supervisor_crashed",
                    last_log_size=log_size,
                    last_result_size=result_size_db,
                    allowed_from=("starting",),
                )
                if claimed:
                    self.store.claim_dispatch_terminal(
                        dispatch_id,
                        "failed",
                        ended_at=now,
                        last_failure="Worker supervisor crashed before child started",
                        increment_failure=True,
                    )
                    mark_task_failed_if_current(
                        self.store, task_id=worker["task_id"], dispatch_id=dispatch_id
                    )
                    self.store.send_message(
                        worker["run_id"],
                        "escalation",
                        recipient=DEFAULT_COORDINATOR_RECIPIENT,
                        sender=worker_id,
                        task_id=worker["task_id"],
                        dispatch_id=dispatch_id,
                        subject="Worker supervisor crashed before start",
                        body=(
                            f"Supervisor (pid={sup_pid}) for worker {worker_id} "
                            f"(dispatch {dispatch_id}) is no longer alive while worker remained "
                            f"in 'starting' state. Dispatch and task marked failed."
                        ),
                        payload={
                            "worker_id": worker_id,
                            "dispatch_id": dispatch_id,
                            "supervisor_pid": sup_pid,
                        },
                    )

        # Dead child handling: defer to live supervisor so it records exit_code & ingests receipts cleanly.
        elif (
            worker["status"] in ("running", "stalled")
            and worker.get("pid") is not None
            and not pid_alive
        ):
            if sup_pid is not None and sup_alive:
                wait_deadline = time.monotonic() + _SUPERVISOR_FINALIZE_WAIT_SEC
                while time.monotonic() < wait_deadline:
                    worker = self.store.get_worker(worker_id)
                    if worker["status"] not in ("running", "stalled"):
                        break
                    sup_alive = is_pid_alive(sup_pid)
                    if not sup_alive:
                        break
                    time.sleep(0.03)
            else:
                worker = self.store.get_worker(worker_id)
                if worker["status"] in ("running", "stalled"):
                    time.sleep(0.05)
                    worker = self.store.get_worker(worker_id)

            pid_alive = is_pid_alive(worker.get("pid"))
            sup_alive = is_pid_alive(worker.get("supervisor_pid"))

            if (
                worker["status"] in ("running", "stalled")
                and not pid_alive
                and (worker.get("supervisor_pid") is None or not sup_alive)
            ):
                now = utc_now_iso()
                # Claim 'exited' FIRST so concurrent refresh_worker calls cannot double-ingest
                # receipts or emit duplicate invalid-receipt / unverified escalations.
                claimed, worker = self.store.claim_worker_terminal(
                    worker_id,
                    "exited",
                    ended_at=now,
                    termination_reason="process_lost",
                    last_log_size=log_size,
                    last_result_size=result_size_db,
                    allowed_from=("running", "stalled"),
                )
                if claimed:
                    disp = self.store.get_dispatch(dispatch_id)
                    receipt_file = (
                        str(Path(disp["task_dir"]) / f"{dispatch_id}.receipt.json")
                        if is_local
                        else None
                    )
                    has_rcpt = ingest_receipt_file_if_present(
                        self.store,
                        worker_id=worker_id,
                        dispatch_id=dispatch_id,
                        task_id=worker["task_id"],
                        run_id=worker["run_id"],
                        receipt_file=receipt_file,
                    )
                    if not has_rcpt:
                        _, disp_after = self.store.claim_dispatch_terminal(
                            dispatch_id,
                            "unverified",
                            ended_at=now,
                            last_failure="Worker process exited without completion receipt",
                            increment_failure=True,
                        )
                        mark_task_failed_if_current(
                            self.store, task_id=worker["task_id"], dispatch_id=dispatch_id
                        )
                        cb_note = (
                            f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                            if disp_after["status"] == "circuit_broken"
                            else ""
                        )
                        self.store.send_message(
                            worker["run_id"],
                            "escalation",
                            recipient=DEFAULT_COORDINATOR_RECIPIENT,
                            sender=worker_id,
                            task_id=worker["task_id"],
                            dispatch_id=dispatch_id,
                            subject="Worker exited without completion receipt (unverified)",
                            body=(
                                f"Worker {worker_id} (dispatch {dispatch_id}) is no longer alive "
                                f"and exited without recording a completion receipt. Dispatch marked "
                                f"{disp_after['status']} and task marked failed.{cb_note} Log: {worker['log_file']}"
                            ),
                            payload={
                                "worker_id": worker_id,
                                "dispatch_id": dispatch_id,
                                "log_file": worker["log_file"],
                                "failure_count": disp_after["failure_count"],
                                "circuit_broken": disp_after["status"] == "circuit_broken",
                            },
                        )

        # Orphaned child past hard timeout (supervisor died while child kept running).
        elif (
            worker["status"] in ("running", "stalled")
            and pid_alive
            and sup_pid is not None
            and not sup_alive
            and _parse_iso_epoch(worker.get("started_at")) is not None
            and (time.time() - (_parse_iso_epoch(worker.get("started_at")) or time.time()))
            > int(worker["timeout_sec"])
        ):
            now = utc_now_iso()
            claimed_to, worker = self.store.claim_worker_terminal(
                worker_id,
                "timed_out",
                ended_at=now,
                termination_reason="timeout",
                last_log_size=log_size,
                last_result_size=result_size_db,
                allowed_from=("running", "stalled"),
            )
            if claimed_to:
                terminate_process_group(
                    worker.get("pid"),
                    worker.get("pgid"),
                    grace_sec=_STOP_GRACE_SEC,
                )
                pid_alive = is_pid_alive(worker.get("pid"))
                _, disp_after = self.store.claim_dispatch_terminal(
                    dispatch_id,
                    "failed",
                    ended_at=now,
                    last_failure=f"Worker exceeded timeout of {worker['timeout_sec']}s (recovered after supervisor exit)",
                    increment_failure=True,
                )
                mark_task_failed_if_current(
                    self.store, task_id=worker["task_id"], dispatch_id=dispatch_id
                )
                cb_note = (
                    f" Circuit breaker tripped after {disp_after['failure_count']} consecutive failures."
                    if disp_after["status"] == "circuit_broken"
                    else ""
                )
                self.store.send_message(
                    worker["run_id"],
                    "escalation",
                    recipient=DEFAULT_COORDINATOR_RECIPIENT,
                    sender=worker_id,
                    task_id=worker["task_id"],
                    dispatch_id=dispatch_id,
                    subject="Worker timed out",
                    body=(
                        f"Worker {worker_id} (dispatch {dispatch_id}) exceeded timeout of "
                        f"{worker['timeout_sec']}s after its supervisor exited and was terminated.{cb_note} "
                        f"Log: {worker['log_file']}"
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

        elif worker["status"] in ("running", "stalled"):
            now_epoch = time.time()
            last_hb_epoch = (
                _parse_iso_epoch(worker.get("last_heartbeat_at"))
                or _parse_iso_epoch(worker.get("started_at"))
                or now_epoch
            )
            started_epoch = _parse_iso_epoch(worker.get("started_at")) or last_hb_epoch

            prev_log_size = int(worker.get("last_log_size") or 0)
            prev_result_size = int(worker.get("last_result_size") or 0)

            baseline_mtime_epoch = max(last_hb_epoch, started_epoch)
            log_grew = log_exists and log_size > prev_log_size
            result_grew = (
                result_exists
                and result_size_opt is not None
                and result_size_opt > prev_result_size
            )
            log_touched = (
                log_exists
                and log_size > 0
                and log_mtime is not None
                and log_mtime >= baseline_mtime_epoch + 1.0
            )
            result_touched = (
                result_exists
                and result_mtime is not None
                and result_mtime >= baseline_mtime_epoch + 1.0
            )

            progressed = log_grew or result_grew or log_touched or result_touched
            if progressed:
                activity_mtimes: list[float] = []
                if (log_grew or log_touched) and log_mtime is not None:
                    activity_mtimes.append(log_mtime)
                if (result_grew or result_touched) and result_mtime is not None:
                    activity_mtimes.append(result_mtime)
                activity_epoch = (
                    min(now_epoch, max(activity_mtimes)) if activity_mtimes else now_epoch
                )
                hb_epoch = max(last_hb_epoch, activity_epoch)
                updates: dict[str, Any] = {
                    "last_heartbeat_at": _epoch_to_iso(hb_epoch),
                    "last_log_size": log_size,
                    "last_result_size": result_size_db,
                }
                if now_epoch - hb_epoch <= int(worker["stall_timeout_sec"]):
                    updates["stalled_alerted"] = 0
                    if worker["status"] == "stalled":
                        updates["status"] = "running"
                try:
                    worker = self.store.update_worker(
                        worker_id, allowed_from=("running", "stalled"), **updates
                    )
                    if updates.get("status") == "running":
                        disp = self.store.get_dispatch(dispatch_id)
                        if disp["status"] == "stalled":
                            self.store.update_dispatch_status(dispatch_id, "running")
                    last_hb_epoch = hb_epoch
                except ConflictError:
                    worker = self.store.get_worker(worker_id)

            if worker["status"] in ("running", "stalled"):
                # Preserve subsecond precision when a file mtime lies in the same whole second as last_hb.
                eff_hb_epoch = last_hb_epoch
                for mt in (log_mtime, result_mtime):
                    if mt is not None and last_hb_epoch <= mt < last_hb_epoch + 1.0:
                        eff_hb_epoch = max(eff_hb_epoch, mt)

                elapsed = now_epoch - eff_hb_epoch
                stall_limit = int(worker["stall_timeout_sec"])
                if elapsed > stall_limit:
                    stalled = True
                    if not worker["stalled_alerted"] or worker["status"] != "stalled":
                        newly_alerted, worker = self.store.claim_worker_stall(worker_id)
                        if newly_alerted:
                            self.store.send_message(
                                worker["run_id"],
                                "escalation",
                                recipient=DEFAULT_COORDINATOR_RECIPIENT,
                                sender=worker_id,
                                task_id=worker["task_id"],
                                dispatch_id=dispatch_id,
                                subject=f"Worker {worker_id} stalled",
                                body=(
                                    f"Worker {worker_id} (dispatch {dispatch_id}) has shown no "
                                    f"log or result activity for {int(elapsed)}s "
                                    f"(stall threshold: {stall_limit}s). Log: {worker['log_file']}"
                                ),
                                payload={
                                    "worker_id": worker_id,
                                    "dispatch_id": dispatch_id,
                                    "elapsed_sec": round(elapsed, 1),
                                    "stall_timeout_sec": stall_limit,
                                    "log_file": worker["log_file"],
                                },
                            )
                else:
                    stalled = False
                    if worker["status"] == "stalled":
                        try:
                            worker = self.store.update_worker(
                                worker_id,
                                allowed_from=("running", "stalled"),
                                status="running",
                                stalled_alerted=0,
                            )
                            disp = self.store.get_dispatch(dispatch_id)
                            if disp["status"] == "stalled":
                                self.store.update_dispatch_status(dispatch_id, "running")
                        except ConflictError:
                            worker = self.store.get_worker(worker_id)

        has_receipt = self.store.has_receipt(dispatch_id)
        self._reap_finished_supervisors()
        pid_alive = is_pid_alive(worker.get("pid"))
        sup_alive_final = is_pid_alive(worker.get("supervisor_pid"))
        liveness = compute_worker_liveness(
            worker, pid_alive=pid_alive, sup_alive=sup_alive_final
        )
        next_action = compute_worker_next_action(
            worker, liveness=liveness, pid_alive=pid_alive
        )
        return {
            "worker": worker,
            "pid_alive": pid_alive,
            "liveness": liveness,
            "next_action": next_action,
            "stalled": stalled,
            "log_size": log_size,
            "result_size": result_size_opt,
            "has_receipt": has_receipt,
        }

    def refresh_active_workers(self, run_id: str | None = None) -> list[dict[str, Any]]:
        """Refresh all starting, running, and stalled workers (optionally filtered by run_id)."""
        workers = self.store.list_workers(run_id=run_id)
        results: list[dict[str, Any]] = []
        for w in workers:
            if w["status"] in ACTIVE_WORKER_STATUSES:
                results.append(self.refresh_worker(w["worker_id"]))
        return results

    def read_worker(
        self,
        worker_or_dispatch_id: str,
        *,
        tail: int = 80,
        cursor: int | None = None,
        max_bytes: int = _DEFAULT_READ_MAX_BYTES,
    ) -> dict[str, Any]:
        """Refresh worker state and return trailing or cursor-paginated log output and result stats."""
        if not isinstance(tail, int) or isinstance(tail, bool) or tail < 0:
            raise ValidationError("tail must be a non-negative integer", details={"tail": tail})
        if cursor is not None and (not isinstance(cursor, int) or isinstance(cursor, bool) or cursor < 0):
            raise ValidationError(
                "cursor must be a non-negative byte offset", details={"cursor": cursor}
            )
        if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes <= 0:
            raise ValidationError(
                "max_bytes must be a positive integer", details={"max_bytes": max_bytes}
            )

        status_info = self.refresh_worker(worker_or_dispatch_id)
        worker = status_info["worker"]
        log_file = worker["log_file"]

        log_path = Path(log_file)
        byte_size = 0
        start_cursor = 0
        next_cursor = 0
        truncated = False
        if log_path.is_file():
            try:
                byte_size = int(log_path.stat().st_size)
                if cursor is not None:
                    start_cursor = min(cursor, byte_size)
                    with open(log_path, "rb") as fh:
                        fh.seek(start_cursor)
                        raw = fh.read(max_bytes)
                        if raw and start_cursor + len(raw) < byte_size:
                            trimmed = _trim_incomplete_utf8_tail(raw)
                            if trimmed:
                                raw = trimmed
                            else:
                                expected = _utf8_expected_len(raw[0])
                                if expected > len(raw):
                                    raw += fh.read(expected - len(raw))
                    next_cursor = start_cursor + len(raw)
                    truncated = next_cursor < byte_size
                    log_tail = raw.decode("utf-8", errors="replace")
                    log_lines = len(log_tail.splitlines())
                else:
                    content = log_path.read_text(encoding="utf-8", errors="replace")
                    lines = content.splitlines()
                    log_lines = len(lines)
                    log_tail = "\n".join(lines[-tail:]) if tail > 0 else ""
                    next_cursor = byte_size
            except OSError:
                log_lines = 0
                log_tail = ""
        else:
            log_lines = 0
            log_tail = ""

        result_file = worker.get("result_file")
        if worker["host"] == "local":
            result_exists, result_size_opt, _ = _stat_file(result_file)
        else:
            result_exists, result_size_opt = False, None

        return {
            "worker": worker,
            "liveness": status_info["liveness"],
            "log_file": log_file,
            "log_tail": log_tail,
            "log_lines": log_lines,
            "byte_size": byte_size,
            "cursor": start_cursor if cursor is not None else None,
            "next_cursor": next_cursor,
            "truncated": truncated,
            "result_file": result_file,
            "result_exists": result_exists,
            "result_size": result_size_opt,
        }

    def stop_worker(
        self,
        worker_or_dispatch_id: str,
        *,
        reason: str = "Stopped by coordinator",
    ) -> dict[str, Any]:
        """Stop an active worker process group cleanly without clobbering already-settled state."""
        self._reap_finished_supervisors()
        worker = self.store.get_worker(worker_or_dispatch_id)
        worker_id = worker["worker_id"]
        dispatch_id = worker["dispatch_id"]
        now = utc_now_iso()

        if worker["status"] in TERMINAL_WORKER_STATUSES:
            # Never overwrite an already-settled status (exited/timed_out/released/abandoned).
            if worker["status"] == "stopped" and is_pid_alive(worker.get("pid")):
                terminate_process_group(
                    worker.get("pid"),
                    worker.get("pgid"),
                    grace_sec=_STOP_GRACE_SEC,
                )
            return worker

        # Atomically claim 'stopped' BEFORE signalling processes so supervisor observes 'stopped'
        # and cannot resurrect 'starting' -> 'running' or emit an unverified escalation.
        claimed, worker = self.store.claim_worker_terminal(
            worker_id,
            "stopped",
            ended_at=worker["ended_at"] or now,
            termination_reason="stopped_by_coordinator",
            allowed_from=ACTIVE_WORKER_STATUSES,
        )
        if not claimed:
            # Worker settled concurrently (e.g. exited or timed_out); preserve its terminal status.
            return worker

        terminate_process_group(
            worker.get("pid"),
            worker.get("pgid"),
            grace_sec=_STOP_GRACE_SEC,
        )

        # If supervisor is still alive (e.g. stopped during 'starting' before child spawn), signal it.
        sup_pid = worker.get("supervisor_pid")
        if sup_pid is not None and sup_pid > 0 and sup_pid != os.getpid():
            wait_sup = time.monotonic() + 0.2
            while time.monotonic() < wait_sup and is_pid_alive(sup_pid):
                time.sleep(0.02)
            if is_pid_alive(sup_pid):
                try:
                    os.kill(sup_pid, signal.SIGTERM)
                except OSError:
                    pass

        self.store.claim_dispatch_terminal(
            dispatch_id,
            "stopped",
            ended_at=now,
            last_failure=reason,
        )

        mark_task_failed_if_current(
            self.store,
            task_id=worker["task_id"],
            dispatch_id=dispatch_id,
            only_if_statuses=("running", "dispatched"),
            respect_open_gates=True,
        )

        self.store.send_message(
            worker["run_id"],
            "info",
            recipient=DEFAULT_COORDINATOR_RECIPIENT,
            sender="coordinator",
            task_id=worker["task_id"],
            dispatch_id=dispatch_id,
            subject=f"Worker {worker_id} stopped",
            body=reason,
            payload={
                "worker_id": worker_id,
                "dispatch_id": dispatch_id,
                "reason": reason,
            },
        )

        return self.store.get_worker(worker_id)

    def abandon_worker(
        self,
        worker_or_dispatch_id: str,
        *,
        reason: str = "Abandoned by coordinator",
    ) -> dict[str, Any]:
        """Fence and settle an active worker without killing its OS process."""
        self._reap_finished_supervisors()
        worker = self.store.get_worker(worker_or_dispatch_id)
        worker_id = worker["worker_id"]
        dispatch_id = worker["dispatch_id"]
        now = utc_now_iso()
        warning = (
            "Dispatch fenced and settled as abandoned without terminating the underlying "
            "process; the OS or remote process may still be running."
        )

        if worker["status"] in TERMINAL_WORKER_STATUSES:
            return {
                "worker": worker,
                "dispatch": self.store.get_dispatch(dispatch_id),
                "already_settled": True,
                "warning": warning if worker["status"] == "abandoned" else f"Worker already settled ({worker['status']}).",
            }

        claimed, worker = self.store.claim_worker_terminal(
            worker_id,
            "abandoned",
            ended_at=worker["ended_at"] or now,
            termination_reason="abandoned",
            allowed_from=ACTIVE_WORKER_STATUSES,
        )
        if not claimed:
            return {
                "worker": worker,
                "dispatch": self.store.get_dispatch(dispatch_id),
                "already_settled": True,
                "warning": f"Worker settled concurrently ({worker['status']}).",
            }

        _, disp = self.store.claim_dispatch_terminal(
            dispatch_id,
            "failed",
            ended_at=now,
            last_failure=f"Abandoned: {reason}",
            increment_failure=False,
        )
        mark_task_failed_if_current(
            self.store,
            task_id=worker["task_id"],
            dispatch_id=dispatch_id,
            only_if_statuses=("running", "dispatched"),
            respect_open_gates=True,
        )
        self.store.send_message(
            worker["run_id"],
            "info",
            recipient=DEFAULT_COORDINATOR_RECIPIENT,
            sender="coordinator",
            task_id=worker["task_id"],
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
        return {
            "worker": self.store.get_worker(worker_id),
            "dispatch": disp,
            "already_settled": False,
            "warning": warning,
        }

    def release_worker(self, worker_or_dispatch_id: str) -> dict[str, Any]:
        """Release a settled worker handle, refusing if still active or stalled."""
        status_info = self.refresh_worker(worker_or_dispatch_id)
        worker = status_info["worker"]
        if worker["status"] in ACTIVE_WORKER_STATUSES or status_info["pid_alive"]:
            raise ConflictError(
                f"Stop active/stalled worker {worker['worker_id']!r} before releasing "
                f"(status={worker['status']!r}, pid_alive={status_info['pid_alive']})",
                details={
                    "worker_id": worker["worker_id"],
                    "status": worker["status"],
                    "pid_alive": status_info["pid_alive"],
                },
            )
        return self.store.release_worker(worker["worker_id"])
