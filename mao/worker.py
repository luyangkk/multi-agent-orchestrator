"""Worker lifecycle management, passive heartbeat monitoring, and stall detection for mao."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import threading
import time
from typing import Any, Callable

from mao._supervisor import (
    _safe_getpgid,
    ingest_receipt_file_if_present,
    is_pid_alive,
    local_worker_receipt_file,
    reconcile_stranded_worker,
    settle_exited_worker,
    terminate_process_group,
)
from mao.adapters import LaunchSpec, assert_distinct_launch_paths, launch_paths, render_launch_spec, validate_launch_requirements
from mao.db import MaoStore
from mao.errors import ConflictError, NotFoundError, ValidationError
from mao.models import (
    ACTIVE_WORKER_STATUSES,
    DEFAULT_COORDINATOR_RECIPIENT,
    DEFAULT_STALL_TIMEOUT_SEC,
    DEFAULT_STARTUP_GRACE_SEC,
    DEFAULT_TIMEOUT_SEC,
    TERMINAL_DISPATCH_STATUSES,
    TERMINAL_WORKER_STATUSES,
    canonicalize_local_path,
    compute_worker_liveness,
    ensure_private_dir,
    inspect_worker_process,
    is_confirmed_remote_exit as _is_confirmed_remote_exit,
    is_pgid_alive,
    open_regular_nofollow,
    utc_now_iso,
    utc_today_str,
    validate_safe_id,
)
from mao.worktrees import (
    claim_worktree_conn,
    get_worktree,
    verify_worktree_identity,
)

_SETTLED_DISPATCH_STATUSES = TERMINAL_DISPATCH_STATUSES
_STARTUP_HANDOFF_TIMEOUT_SEC = 3.0
_STARTUP_POLL_INTERVAL_SEC = 0.05
_STARTUP_GRACE_SEC = DEFAULT_STARTUP_GRACE_SEC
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


def _inspect_worker_for_status(worker: dict[str, Any]) -> dict[str, Any]:
    """Inspect a worker's OS process group, skipping re-probe once exit is durably confirmed."""
    if (
        worker["status"] not in ACTIVE_WORKER_STATUSES
        and not worker.get("termination_pending")
        and worker.get("exit_confirmed_at") is not None
    ):
        return {
            "leader_alive": False,
            "pgid_alive": False,
            "pgid_live_pids": [],
            "group_alive": False,
            "pid_recycled": False,
            "identity_verified": True,
        }
    return inspect_worker_process(
        worker.get("pid"),
        worker.get("pgid"),
        expected_start_token=worker.get("process_start_token"),
    )


def compute_worker_next_action(
    worker: dict[str, Any],
    *,
    liveness: str,
    pid_alive: bool,
    pgid_alive: bool | None = None,
    dispatch: dict[str, Any] | None = None,
) -> list[str] | None:
    """Compute conditional next CLI command for a worker (or None when no action is owed)."""
    status = worker["status"]
    worker_id = worker["worker_id"]
    group_alive = bool(pid_alive or (pgid_alive if pgid_alive is not None else False))
    term_pending = bool(worker.get("termination_pending"))
    if status == "released":
        return None
    if status == "stalled":
        return ["mao", "worker", "read", worker_id]
    if (
        status in TERMINAL_WORKER_STATUSES and liveness == "exited" and not group_alive and not term_pending
        and dispatch and dispatch.get("protocol") == "outcome-v2" and dispatch["status"] not in ("completed", "failed")
    ):
        if status == "exited" and worker["exit_code"] == 0 and worker["termination_reason"] == "normal_exit":
            return ["mao", "outcome", "show", worker["dispatch_id"]]
        return ["mao", "worker", "read", worker_id]
    if status in ("exited", "stopped", "timed_out"):
        if group_alive or term_pending:
            return ["mao", "worker", "status", worker_id]
        if liveness == "exited":
            return ["mao", "worker", "release", worker_id]
        return None
    if status == "abandoned":
        if liveness == "exited" and not group_alive and not term_pending:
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


def _stat_file(
    path_str: str | None, *, follow_symlinks: bool = True
) -> tuple[bool, int | None, float | None]:
    """Return (exists, size_bytes, mtime_epoch) for a file path."""
    if not path_str:
        return False, None, None
    try:
        st = os.stat(path_str) if follow_symlinks else os.lstat(path_str)
        if not follow_symlinks and not stat.S_ISREG(st.st_mode):
            return False, None, None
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


_SPAWNED_SUPERVISORS_LOCK = threading.Lock()
_SPAWNED_SUPERVISORS: dict[int, subprocess.Popen[bytes]] = {}


def _is_supervisor_handle(proc: Any) -> bool:
    """N4: Stable handle interface (positive int pid + poll() + wait()).

    Never compare against `subprocess.Popen` at runtime: callers (tests, instrumentation) may replace
    the factory with a plain callable or mock, which is not a type and would make `isinstance` raise
    *after* the supervisor has already started.
    """
    pid = getattr(proc, "pid", None)
    return (
        isinstance(pid, int)
        and not isinstance(pid, bool)
        and pid > 0
        and callable(getattr(proc, "poll", None))
        and callable(getattr(proc, "wait", None))
    )


def _track_spawned_supervisor(proc: Any) -> None:
    """Best-effort process-wide handle tracking; must never fail the launch handoff (N4)."""
    try:
        if _is_supervisor_handle(proc):
            with _SPAWNED_SUPERVISORS_LOCK:
                _SPAWNED_SUPERVISORS[int(proc.pid)] = proc
    except Exception:  # pragma: no cover - defensive; tracking is an optimization for reaping
        pass


class WorkerManager:
    """Manages detached local/SSH headless workers backed by MaoStore."""

    def __init__(self, store: MaoStore) -> None:
        self.store = store
        self._spawned_supervisors: dict[str, subprocess.Popen[bytes]] = {}

    def _reap_finished_supervisors(self) -> None:
        """Poll any supervisor Popen handles launched by this process to prevent zombies."""
        for wid, proc in list(self._spawned_supervisors.items()):
            if proc.poll() is not None:
                self._spawned_supervisors.pop(wid, None)
        with _SPAWNED_SUPERVISORS_LOCK:
            for pid, proc in list(_SPAWNED_SUPERVISORS.items()):
                if proc.poll() is not None:
                    _SPAWNED_SUPERVISORS.pop(pid, None)

    def _reap_supervisor_pid(
        self, sup_pid: int | None, *, wait_timeout: float = 0.0
    ) -> None:
        """Poll or briefly wait for a supervisor Popen handle launched by this process."""
        if sup_pid is None or sup_pid <= 0:
            return
        with _SPAWNED_SUPERVISORS_LOCK:
            proc = _SPAWNED_SUPERVISORS.get(sup_pid)
        if proc is None:
            return
        exited = proc.poll() is not None
        if not exited and wait_timeout > 0:
            try:
                proc.wait(timeout=wait_timeout)
                exited = True
            except subprocess.TimeoutExpired:
                exited = proc.poll() is not None
        if exited:
            with _SPAWNED_SUPERVISORS_LOCK:
                if _SPAWNED_SUPERVISORS.get(sup_pid) is proc:
                    _SPAWNED_SUPERVISORS.pop(sup_pid, None)
            for wid, local_proc in list(self._spawned_supervisors.items()):
                if local_proc is proc:
                    self._spawned_supervisors.pop(wid, None)

    def start_worker(
        self,
        task_id: str,
        *,
        adapter: str,
        host: str = "local",
        workdir: str | None = None,
        worktree_id: str | None = None,
        model: str | None = None,
        effort: str | None = None,
        permission_mode: str | None = None,
        sandbox: str | None = None,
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
        protocol: str = "one-v1",
        _offline_demo: bool = False,
        spec_version: int | None = None,
        workspace_id: str | None = None,
        binary: str | None = None,
        command_template: list[str] | None = None,
        env_path: str | None = None,
        prompt_prefix: str | None = None,
        wait: bool = False,
        dry_run: bool = False,
        override_prior_worker: bool = False,
        on_worker_registered: Callable[[dict[str, Any], dict[str, Any], dict[str, Any]], None] | None = None,
        on_before_worker_commit: Callable[[], None] | None = None,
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

        if dispatch_id is not None:
            dispatch_id = validate_safe_id(dispatch_id, "dispatch_id")

        binding = None
        if protocol == "outcome-v2":
            if worktree_id is not None:
                raise ValidationError("outcome-v2 binds its workspace through --workspace-id")
            if dispatch_id is not None:
                try:
                    binding = self.store.get_dispatch(dispatch_id)
                except NotFoundError:
                    pass
                else:
                    if binding.get("protocol") != protocol or binding["task_id"] != task_id:
                        raise ConflictError("Existing dispatch does not match the requested task and protocol")
            selected_workspace = workspace_id or (binding["workspace_id"] if binding else None)
            if selected_workspace is None:
                raise ValidationError("outcome-v2 worker start requires --workspace-id or an existing dispatch")
            workspace = self.store.get_workspace(selected_workspace)
            if workdir is None:
                workdir = workspace["root"]
            work_root = os.path.realpath(workdir) if host == "local" else workdir
            if (host, work_root) != (workspace["host"], workspace["root"]):
                raise ConflictError("Worker directory does not match the registered workspace")
            workdir = work_root
        elif protocol != "one-v1" or spec_version is not None or workspace_id is not None:
            raise ValidationError("Workspace and spec options require outcome-v2")

        wt_info: dict[str, Any] | None = None
        wt_identity: dict[str, Any] | None = None
        if worktree_id is not None:
            worktree_id = validate_safe_id(worktree_id, "worktree_id")
            if host != "local":
                raise ValidationError(
                    "--worktree is supported for local workers only (--host local)",
                    details={"reason": "remote_not_supported", "host": host, "worktree_id": worktree_id},
                )
            if workdir is not None and workdir.strip():
                raise ValidationError(
                    "Specify either --worktree or --workdir, not both",
                    details={"reason": "workdir_conflict", "worktree_id": worktree_id},
                )
            wt_info = get_worktree(self.store, worktree_id)
            if wt_info["status"] != "active":
                raise ConflictError(
                    f"Cannot bind worker to worktree {worktree_id!r} in status {wt_info['status']!r}",
                    details={"reason": f"worktree_{wt_info['status']}", "worktree_id": worktree_id},
                )
            # W3: Revalidate no-follow path, inode, Git registration, common directory, and branch (even for --dry-run!).
            wt_identity = verify_worktree_identity(wt_info, require_branch_match=True)
            if wt_info["stale_claim"] is not None:
                raise ConflictError(
                    f"Worktree {worktree_id!r} has an unresolved stale writer claim; release it before launching",
                    details={"reason": "stale_claim_present", "worktree_id": worktree_id},
                )
            if wt_info["active_claim"] is not None:
                raise ConflictError(
                    f"Worktree {worktree_id!r} is already claimed by another active writer",
                    details={
                        "reason": "worktree_already_claimed",
                        "worktree_id": worktree_id,
                        "active_claim": wt_info["active_claim"],
                    },
                )

        task = self.store.get_task(task_id)
        if host == "local":
            effective_brief_path = canonicalize_local_path(task["brief_path"], "brief_path")
            effective_task_dir = canonicalize_local_path(task["task_dir"], "task_dir")
            if wt_info is not None:
                effective_workdir = wt_info["worktree_path"]
            elif workdir is not None and workdir.strip():
                effective_workdir = canonicalize_local_path(workdir, "workdir")
            else:
                effective_workdir = effective_task_dir
            raw_result_file = result_file if result_file is not None else task["result_file"]
            effective_result_file = (
                canonicalize_local_path(str(raw_result_file), "result_file")
                if raw_result_file is not None and str(raw_result_file).strip()
                else raw_result_file
            )
        else:
            effective_brief_path = task["brief_path"]
            effective_task_dir = task["task_dir"]
            effective_workdir = (
                workdir.strip() if workdir is not None and workdir.strip() else task["task_dir"]
            )
            effective_result_file = result_file if result_file is not None else task["result_file"]
        open_gates = self.store.list_gates(task_id=task_id, status="open")

        worktree_spec = None
        if wt_info is not None and wt_identity is not None:
            worktree_spec = {
                **{field: wt_info[field] for field in (
                    "worktree_id", "repo_root", "git_common_dir", "worktree_path", "branch",
                )},
                "dev": wt_identity["dev"], "ino": wt_identity["ino"],
            }
        log_override = canonicalize_local_path(log_file, "log_file") if log_file and log_file.strip() else None

        def _render(disp: dict[str, Any], *, validate_brief: bool) -> LaunchSpec:
            return render_launch_spec(
                adapter=adapter, brief_path=effective_brief_path, dispatch_id=disp["dispatch_id"],
                task_id=task["task_id"], run_id=task["run_id"], task_dir=effective_task_dir,
                workdir=effective_workdir, state_dir=str(self.store.state_dir), host=host,
                result_file=effective_result_file, log_file=log_override, retry_of=disp.get("retry_of"),
                change_summary=disp.get("change_summary", change_summary), model=model, effort=effort,
                permission_mode=permission_mode, sandbox=sandbox, allowed_tools=allowed_tools,
                disallowed_tools=disallowed_tools, allow_interactive_tools=allow_interactive_tools,
                dangerously_skip_permissions=dangerously_skip_permissions, timeout_sec=timeout_sec,
                stall_timeout_sec=stall_timeout_sec, binary=binary, command_template=command_template,
                env_path=env_path, validate_brief_exists=validate_brief, open_gates=open_gates,
                prompt_prefix=prompt_prefix, launch_token=disp.get("launch_token"), protocol=protocol,
                outcome_binding_hash=disp.get("launch_spec_hash"), worktree=worktree_spec,
                _offline_demo=_offline_demo,
            )

        # Validate adapter, brief existence, SSH host safety, and permission gates BEFORE
        # mutating SQLite so rejected starts never leave orphan dispatch rows.
        preview_dispatch_id = dispatch_id or f"{utc_today_str()}-{task['slug']}-preview"
        preview_spec = _render(
            binding or {"dispatch_id": preview_dispatch_id, "retry_of": retry_of}, validate_brief=True,
        )
        if protocol == "outcome-v2":
            frozen_version = binding["spec_version"] if binding else spec_version
            task_spec = self.store.get_task_spec(task_id, frozen_version)["spec"]
            validate_launch_requirements(preview_spec.descriptor, task_spec)

        if dry_run:
            dry_out: dict[str, Any] = {
                "dry_run": True,
                "launch_spec": preview_spec.to_dict(),
            }
            if wt_info is not None:
                dry_out["worktree"] = wt_info
            return dry_out

        # Refresh any existing active/stalled, termination-pending, or stranded workers for this task.
        for existing in self.store.list_workers_needing_refresh(run_id=task["run_id"]):
            if existing["task_id"] == task_id:
                refreshed = self.refresh_worker(existing["worker_id"])
                if refreshed["worker"]["status"] in ACTIVE_WORKER_STATUSES:
                    raise ConflictError(
                        f"Task {task_id!r} already has an active or stalled worker "
                        f"({refreshed['worker']['worker_id']}, status={refreshed['worker']['status']}); "
                        f"stop it before re-dispatching.",
                        details={"worker_id": refreshed["worker"]["worker_id"]},
                    )
                if refreshed["worker"].get("termination_pending"):
                    raise ConflictError(
                        f"Task {task_id!r} has prior worker {refreshed['worker']['worker_id']!r} "
                        f"(status={refreshed['worker']['status']!r}) with termination still pending; "
                        "wait for process-group termination to finish or run 'mao worker stop' first.",
                        details={
                            "task_id": task_id,
                            "reason": "termination_pending",
                            "worker_id": refreshed["worker"]["worker_id"],
                        },
                    )

        spec_holder: list[LaunchSpec] = []

        def _build_worker_kwargs(disp: dict[str, Any]) -> dict[str, Any]:
            real_disp_id = disp["dispatch_id"]
            rendered = _render(disp, validate_brief=False)
            if host == "local" and os.path.lexists(rendered.receipt_file):
                raise ConflictError(
                    f"Refused to launch worker for dispatch {real_disp_id!r}: "
                    f"receipt file {rendered.receipt_file!r} already exists on disk; "
                    "use a unique --dispatch-id or archive/move the pre-existing receipt file first.",
                    details={
                        "dispatch_id": real_disp_id,
                        "receipt_file": rendered.receipt_file,
                        "reason": "preexisting_receipt_file",
                        "is_symlink": os.path.islink(rendered.receipt_file),
                    },
                )
            if rendered.last_message_file and os.path.lexists(rendered.last_message_file):
                raise ConflictError(f"Refused pre-existing last-message file {rendered.last_message_file!r}")
            spec_holder.append(rendered)
            return {
                "adapter": rendered.adapter,
                "host": rendered.host,
                "workdir": rendered.workdir,
                "model": model,
                "effort": effort,
                "permission_mode": rendered.permission_mode,
                "allowed_tools": rendered.allowed_tools,
                "disallowed_tools": rendered.disallowed_tools,
                "skip_permissions": rendered.skip_permissions,
                "timeout_sec": timeout_sec,
                "stall_timeout_sec": stall_timeout_sec,
                "command": rendered.exec_command,
                "prompt_prefix": rendered.prompt_prefix,
                "log_file": rendered.log_file,
                "result_file": effective_result_file,
                "status": "starting",
                "launch_spec": rendered,
            }

        def _before_commit(conn: Any, disp: dict[str, Any], wrk: dict[str, Any]) -> None:
            if worktree_id is not None:
                claim = claim_worktree_conn(
                    self.store,
                    conn,
                    worktree_id,
                    task_id=task_id,
                    dispatch_id=disp["dispatch_id"],
                )
                conn.execute(
                    "UPDATE workers SET worktree_claim_id = ? WHERE worker_id = ?",
                    (claim["claim_id"], wrk["worker_id"]),
                )
            if on_before_worker_commit is not None:
                on_before_worker_commit()

        # Atomically claim dispatch, register worker, and (if opt-in) claim worktree in one BEGIN IMMEDIATE transaction
        # so concurrent worker starts cannot launch duplicate agents or competing writers.
        dispatch, worker = self.store.start_dispatch_and_worker(
            task_id=task_id,
            build_worker_kwargs=_build_worker_kwargs,
            retry_of=retry_of,
            change_summary=change_summary,
            dispatch_id=dispatch_id,
            override_prior_worker=override_prior_worker,
            protocol=protocol,
            spec_version=spec_version,
            workspace_id=workspace_id,
            on_before_commit=_before_commit if worktree_id is not None or on_before_worker_commit else None,
        )
        real_dispatch_id = dispatch["dispatch_id"]
        spec = spec_holder[0]
        effective_log_file = spec.log_file
        if on_worker_registered is not None:
            on_worker_registered(worker, dispatch, spec.to_dict())

        spec_path = Path(spec.manifest_file)
        specs_dir = spec_path.parent
        supervisor_payload = spec.to_dict()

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

        spec_written = False
        try:
            assert_distinct_launch_paths(launch_paths(supervisor_payload))
            ensure_private_dir(specs_dir, reject_symlink=True)
            if spec.protocol == "outcome-v2" and "workspace-write" in spec.descriptor.capabilities:
                protocol_dir = Path(spec.receipt_file).parent
                ensure_private_dir(protocol_dir.parent, reject_symlink=True)
                protocol_dir.mkdir(mode=0o700)
            managed_logs_dir = Path(canonicalize_local_path(str(self.store.state_dir), "state_dir")) / "logs"
            if Path(effective_log_file).parent == managed_logs_dir:
                ensure_private_dir(managed_logs_dir, reject_symlink=True)
            spec_fd = open_regular_nofollow(
                spec_path,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
                harden_mode=0o600,
            )
            with os.fdopen(spec_fd, "w", encoding="utf-8") as spec_fh:
                spec_fh.write(json.dumps(supervisor_payload, indent=2))
            spec_written = True
            supervisor_proc = subprocess.Popen(
                supervisor_cmd,
                env=_build_supervisor_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        except Exception as exc:
            if spec_written:
                try:
                    spec_path.unlink()
                except OSError:
                    pass
            now = utc_now_iso()

            def _launch_fail_msg(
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
                    "sender": worker["worker_id"],
                    "task_id": task["task_id"],
                    "dispatch_id": real_dispatch_id,
                    "subject": "Worker supervisor failed to launch",
                    "body": (
                        f"Failed to launch supervisor for worker {worker['worker_id']} "
                        f"(dispatch {real_dispatch_id}): {exc}.{cb_note}"
                    ),
                    "payload": {
                        "worker_id": worker["worker_id"],
                        "dispatch_id": real_dispatch_id,
                        "error": str(exc),
                        "failure_count": disp_after["failure_count"],
                        "circuit_broken": disp_after["status"] == "circuit_broken",
                    },
                }

            self.store.settle_worker_and_dispatch(
                worker["worker_id"],
                "exited",
                dispatch_status="failed",
                allowed_from=("starting",),
                exit_code=126,
                ended_at=now,
                termination_reason="spawn_failed",
                termination_pending=False,
                exit_confirmed_at=now,
                last_failure=f"Failed to launch supervisor: {exc}",
                increment_failure=True,
                release_worktree_reason="worker_spawn_failed" if worktree_id is not None else None,
                message_builder=_launch_fail_msg,
            )
            raise

        self._spawned_supervisors[worker["worker_id"]] = supervisor_proc
        # N4: Persist the supervisor PID handoff first; tracking is best-effort and type-agnostic.
        worker = self.store.record_supervisor_pid(worker["worker_id"], supervisor_proc.pid)
        _track_spawned_supervisor(supervisor_proc)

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
            sup_rc = supervisor_proc.returncode

            def _early_sup_crash_msg(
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
                    "sender": worker["worker_id"],
                    "task_id": task["task_id"],
                    "dispatch_id": real_dispatch_id,
                    "subject": "Worker supervisor exited before starting worker",
                    "body": (
                        f"Supervisor for worker {worker['worker_id']} exited with code "
                        f"{sup_rc} before launching the child process.{cb_note}"
                    ),
                    "payload": {
                        "worker_id": worker["worker_id"],
                        "dispatch_id": real_dispatch_id,
                        "exit_code": sup_rc,
                        "failure_count": disp_after["failure_count"],
                        "circuit_broken": disp_after["status"] == "circuit_broken",
                    },
                }

            settled_early = self.store.settle_worker_and_dispatch(
                worker["worker_id"],
                "exited",
                dispatch_status="failed",
                allowed_from=("starting",),
                exit_code=sup_rc,
                ended_at=now,
                termination_reason="supervisor_crashed",
                termination_pending=False,
                exit_confirmed_at=None,
                last_failure=f"Supervisor exited with code {sup_rc} before starting worker",
                increment_failure=True,
                mark_worktree_stale_reason="supervisor_crashed_before_pid" if worktree_id is not None else None,
                message_builder=_early_sup_crash_msg,
            )
            worker = settled_early["worker"]

        self._reap_finished_supervisors()

        if wait:
            waited = self.wait_worker(
                worker["worker_id"],
                timeout_sec=timeout_sec,
                launch_spec=spec.to_dict(),
            )
            if worktree_id is not None:
                waited["worktree"] = get_worktree(self.store, worktree_id)
            return waited

        worker = self.store.get_worker(worker["worker_id"])
        dispatch = self.store.get_dispatch(real_dispatch_id)
        out_start: dict[str, Any] = {
            "dispatch": dispatch,
            "worker": worker,
            "launch_spec": spec.to_dict(),
        }
        if worktree_id is not None:
            out_start["worktree"] = get_worktree(self.store, worktree_id)
        return out_start

    def wait_worker(
        self,
        worker_or_dispatch_id: str,
        *,
        timeout_sec: int | None = None,
        launch_spec: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Poll refresh until worker, dispatch, and any pending local PGID termination settle."""
        self._reap_finished_supervisors()
        worker = self.store.get_worker(worker_or_dispatch_id)
        worker_id = worker["worker_id"]
        dispatch_id = worker["dispatch_id"]
        effective_timeout = int(timeout_sec if timeout_sec is not None else worker["timeout_sec"])

        # Wait for actual settlement AND completion of any pending local process-group
        # termination so callers never observe a settled timed_out/stopped worker while
        # its old process group is still alive in the grace window.
        wait_deadline = time.monotonic() + max(1, effective_timeout) + 30
        ref: dict[str, Any]
        while True:
            ref = self.refresh_worker(worker_id)
            worker = ref["worker"]
            dispatch = self.store.get_dispatch(dispatch_id)
            settled = (
                worker["status"] not in ACTIVE_WORKER_STATUSES
                and dispatch["status"] in TERMINAL_DISPATCH_STATUSES
            )
            finished_running = settled or (
                dispatch.get("protocol") == "outcome-v2" and worker["status"] in TERMINAL_WORKER_STATUSES
            )
            term_pending = bool(worker.get("termination_pending"))
            group_alive = bool(ref["pid_alive"] or ref["pgid_alive"])
            local_cleanup_pending = bool(
                worker["host"] == "local"
                and worker["status"] in ("timed_out", "stopped")
                and group_alive
                and worker.get("pid") != os.getpid()
                and worker.get("pgid") != os.getpgrp()
            )
            if finished_running and not term_pending and not local_cleanup_pending:
                break
            remaining = wait_deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(_WAIT_POLL_INTERVAL_SEC, remaining))

        worker = ref["worker"]
        dispatch = self.store.get_dispatch(dispatch_id)
        settled = (
            worker["status"] not in ACTIVE_WORKER_STATUSES
            and dispatch["status"] in TERMINAL_DISPATCH_STATUSES
            and not (dispatch.get("protocol") == "outcome-v2" and dispatch["status"] == "unverified")
        )
        term_pending = bool(worker.get("termination_pending"))
        group_alive = bool(ref["pid_alive"] or ref["pgid_alive"])
        local_cleanup_pending = bool(
            worker["host"] == "local"
            and worker["status"] in ("timed_out", "stopped")
            and group_alive
            and worker.get("pid") != os.getpid()
            and worker.get("pgid") != os.getpgrp()
        )
        done = finished_running and not term_pending and not local_cleanup_pending
        if done:
            self._reap_supervisor_pid(worker.get("supervisor_pid"), wait_timeout=1.0)
            self._reap_finished_supervisors()
        process_exited = bool(
            ref["liveness"] == "exited" and not group_alive and not term_pending
        )
        result: dict[str, Any] = {
            "dispatch": dispatch,
            "worker": worker,
            "receipt": dispatch.get("receipt"),
            "settled": settled,
            "process_exited": process_exited,
            "termination_pending": term_pending,
            "liveness": ref["liveness"],
            "wait_timed_out": not done,
        }
        if launch_spec is not None:
            result["launch_spec"] = launch_spec
        return result

    def reconcile_stranded_worker(
        self,
        worker_or_dispatch_id: str,
        *,
        stop_reason: str | None = None,
        abandon_reason: str | None = None,
    ) -> dict[str, Any]:
        """Idempotently settle any nonterminal dispatch owned by a terminal worker."""
        return reconcile_stranded_worker(
            self.store,
            worker_or_dispatch_id,
            stop_reason=stop_reason,
            abandon_reason=abandon_reason,
        )

    def refresh_worker(self, worker_or_dispatch_id: str) -> dict[str, Any]:
        """Inspect PID/supervisor liveness, crash/timeout recovery, passive heartbeats, and stalls."""
        self._reap_finished_supervisors()
        worker = self.store.get_worker(worker_or_dispatch_id)
        worker_id = worker["worker_id"]
        dispatch_id = worker["dispatch_id"]
        is_local = worker["host"] == "local"

        log_exists, log_size_opt, log_mtime = _stat_file(
            worker.get("log_file"), follow_symlinks=False
        )
        log_size = log_size_opt if log_size_opt is not None else 0
        # Never stat a remote SSH result_file path on the local filesystem.
        if is_local:
            result_exists, result_size_opt, result_mtime = _stat_file(worker.get("result_file"))
        else:
            result_exists, result_size_opt, result_mtime = False, None, None
        result_size_db = result_size_opt if result_size_opt is not None else 0

        proc_info = _inspect_worker_for_status(worker)
        pid_alive = proc_info["leader_alive"]
        pgid_alive = proc_info["pgid_alive"]
        group_alive = proc_info["group_alive"]
        sup_pid = worker.get("supervisor_pid")
        sup_alive = is_pid_alive(sup_pid)
        stalled = False

        # Crash recovery: finish settling any terminal worker whose dispatch was stranded nonterminal,
        # and finish any pending physical process-group termination (P0-02/P0-03).
        if worker["status"] in TERMINAL_WORKER_STATUSES:
            rec = reconcile_stranded_worker(self.store, worker_id)
            worker = rec["worker"]
            sup_pid = worker.get("supervisor_pid")
            sup_alive = is_pid_alive(sup_pid)
            proc_info = _inspect_worker_for_status(worker)
            pid_alive = proc_info["leader_alive"]
            pgid_alive = proc_info["pgid_alive"]
            group_alive = proc_info["group_alive"]

            if worker.get("termination_pending"):
                if worker["status"] == "abandoned":
                    # Preserve abandon's no-kill guarantee; clear stale termination_pending flag only.
                    worker = self.store.confirm_worker_exit(
                        worker_id,
                        clear_termination_pending=True,
                        mark_exit_confirmed=False,
                    )
                elif worker.get("pid") is None and worker.get("pgid") is None:
                    ended_epoch = _parse_iso_epoch(worker.get("ended_at"))
                    stale_pending = ended_epoch is not None and (
                        time.time() - ended_epoch > _STOP_GRACE_SEC + 5.0
                    )
                    if sup_pid is not None and sup_alive and stale_pending and sup_pid != os.getpid():
                        sup_pgid = _safe_getpgid(sup_pid)
                        terminate_process_group(
                            sup_pid,
                            sup_pgid if sup_pgid == sup_pid else None,
                            grace_sec=_STOP_GRACE_SEC,
                        )
                        self._reap_supervisor_pid(sup_pid, wait_timeout=0.5)
                        sup_alive = is_pid_alive(sup_pid)
                    if sup_pid is None or not sup_alive:
                        mark_conf = bool(
                            is_local
                            and worker.get("termination_reason")
                            not in ("supervisor_crashed", "startup_timeout")
                        )
                        worker = self.store.confirm_worker_exit(
                            worker_id,
                            clear_termination_pending=True,
                            mark_exit_confirmed=mark_conf,
                        )
                elif not group_alive:
                    worker = self.store.confirm_worker_exit(
                        worker_id,
                        clear_termination_pending=True,
                        mark_exit_confirmed=is_local,
                    )
                else:
                    ended_epoch = _parse_iso_epoch(worker.get("ended_at"))
                    stale_pending = ended_epoch is not None and (
                        time.time() - ended_epoch > _STOP_GRACE_SEC + 5.0
                    )
                    if (sup_pid is None or not sup_alive or stale_pending) and not proc_info[
                        "pid_recycled"
                    ]:
                        terminate_process_group(
                            worker.get("pid"),
                            worker.get("pgid"),
                            grace_sec=_STOP_GRACE_SEC,
                            expected_start_token=worker.get("process_start_token"),
                        )
                        proc_info = _inspect_worker_for_status(worker)
                        pid_alive = proc_info["leader_alive"]
                        pgid_alive = proc_info["pgid_alive"]
                        group_alive = proc_info["group_alive"]
                        if not group_alive:
                            worker = self.store.confirm_worker_exit(
                                worker_id,
                                clear_termination_pending=True,
                                mark_exit_confirmed=is_local,
                            )
            elif (
                rec["reconciled"]
                and worker["status"] == "timed_out"
                and is_local
                and group_alive
                and not proc_info["pid_recycled"]
                and (sup_pid is None or not sup_alive)
            ):
                terminate_process_group(
                    worker.get("pid"),
                    worker.get("pgid"),
                    grace_sec=_STOP_GRACE_SEC,
                    expected_start_token=worker.get("process_start_token"),
                )
                proc_info = _inspect_worker_for_status(worker)
                pid_alive = proc_info["leader_alive"]
                pgid_alive = proc_info["pgid_alive"]
                group_alive = proc_info["group_alive"]
                if not group_alive:
                    worker = self.store.confirm_worker_exit(
                        worker_id,
                        clear_termination_pending=True,
                        mark_exit_confirmed=True,
                    )
            elif worker.get("exit_confirmed_at") is None:
                cur_liveness = compute_worker_liveness(
                    worker,
                    pid_alive=pid_alive,
                    sup_alive=sup_alive,
                    pgid_alive=pgid_alive,
                )
                if cur_liveness == "exited":
                    worker = self.store.confirm_worker_exit(
                        worker_id,
                        clear_termination_pending=False,
                        mark_exit_confirmed=True,
                    )

        # Crash recovery: stuck 'starting' worker (dead supervisor, missing supervisor_pid, or hung startup).
        elif worker["status"] == "starting":
            if sup_pid is not None and not sup_alive:
                worker = self.store.get_worker(worker_id)
                if worker["status"] == "starting":
                    spec_path = Path(self.store.state_dir) / "specs" / f"{worker_id}.json"
                    try:
                        spec_path.unlink()
                    except OSError:
                        pass
                    now = utc_now_iso()

                    def _sup_crash_msg(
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
                            "task_id": worker["task_id"],
                            "dispatch_id": dispatch_id,
                            "subject": "Worker supervisor crashed before start",
                            "body": (
                                f"Supervisor (pid={sup_pid}) for worker {worker_id} "
                                f"(dispatch {dispatch_id}) is no longer alive while worker remained "
                                f"in 'starting' state. Dispatch and task marked failed.{cb_note}"
                            ),
                            "payload": {
                                "worker_id": worker_id,
                                "dispatch_id": dispatch_id,
                                "supervisor_pid": sup_pid,
                                "failure_count": disp_after["failure_count"],
                                "circuit_broken": disp_after["status"] == "circuit_broken",
                            },
                        }

                    settled = self.store.settle_worker_and_dispatch(
                        worker_id,
                        "exited",
                        dispatch_status="failed",
                        allowed_from=("starting",),
                        ended_at=now,
                        termination_reason="supervisor_crashed",
                        termination_pending=False,
                        exit_confirmed_at=None,
                        last_log_size=log_size,
                        last_result_size=result_size_db,
                        last_failure="Worker supervisor crashed before child started",
                        increment_failure=True,
                        mark_worktree_stale_reason="supervisor_crashed_before_pid",
                        message_builder=_sup_crash_msg,
                    )
                    worker = settled["worker"]
            else:
                created_epoch = _parse_iso_epoch(worker.get("created_at"))
                if created_epoch is None:
                    disp_for_start = self.store.get_dispatch(dispatch_id)
                    created_epoch = _parse_iso_epoch(disp_for_start.get("created_at"))
                if (
                    created_epoch is not None
                    and (time.time() - created_epoch) > _STARTUP_GRACE_SEC
                ):
                    worker = self.store.get_worker(worker_id)
                    if worker["status"] == "starting":
                        cur_sup_pid = worker.get("supervisor_pid")
                        cur_sup_alive = is_pid_alive(cur_sup_pid)
                        spec_path = Path(self.store.state_dir) / "specs" / f"{worker_id}.json"
                        try:
                            spec_path.unlink()
                        except OSError:
                            pass
                        now = utc_now_iso()
                        if cur_sup_pid is not None and not cur_sup_alive:
                            term_reason = "supervisor_crashed"
                            last_fail = "Worker supervisor crashed before child started"
                            subj = "Worker supervisor crashed before start"
                            body_prefix = (
                                f"Supervisor (pid={cur_sup_pid}) for worker {worker_id} "
                                f"(dispatch {dispatch_id}) is no longer alive while worker remained "
                                f"in 'starting' state. Dispatch and task marked failed."
                            )
                        else:
                            term_reason = "startup_timeout"
                            subj = "Worker failed to start (startup timeout)"
                            if cur_sup_pid is None:
                                last_fail = (
                                    f"Worker remained in 'starting' without supervisor_pid "
                                    f"for over {_STARTUP_GRACE_SEC}s"
                                )
                                body_prefix = (
                                    f"Worker {worker_id} (dispatch {dispatch_id}) remained in 'starting' "
                                    f"with no supervisor_pid past startup grace ({_STARTUP_GRACE_SEC}s). "
                                    f"Dispatch and task marked failed."
                                )
                            else:
                                last_fail = (
                                    f"Worker supervisor (pid={cur_sup_pid}) remained hung in 'starting' "
                                    f"for over {_STARTUP_GRACE_SEC}s"
                                )
                                body_prefix = (
                                    f"Supervisor (pid={cur_sup_pid}) for worker {worker_id} "
                                    f"(dispatch {dispatch_id}) remained hung in 'starting' past startup "
                                    f"grace ({_STARTUP_GRACE_SEC}s) and was terminated. Dispatch and task marked failed."
                                )

                        def _startup_grace_msg(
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
                                "task_id": worker["task_id"],
                                "dispatch_id": dispatch_id,
                                "subject": subj,
                                "body": f"{body_prefix}{cb_note}",
                                "payload": {
                                    "worker_id": worker_id,
                                    "dispatch_id": dispatch_id,
                                    "supervisor_pid": cur_sup_pid,
                                    "startup_grace_sec": _STARTUP_GRACE_SEC,
                                    "failure_count": disp_after["failure_count"],
                                    "circuit_broken": disp_after["status"] == "circuit_broken",
                                },
                            }

                        has_live_sup = bool(cur_sup_pid is not None and cur_sup_alive)
                        settled = self.store.settle_worker_and_dispatch(
                            worker_id,
                            "exited",
                            dispatch_status="failed",
                            allowed_from=("starting",),
                            ended_at=now,
                            termination_reason=term_reason,
                            termination_pending=has_live_sup,
                            exit_confirmed_at=None,
                            last_log_size=log_size,
                            last_result_size=result_size_db,
                            last_failure=last_fail,
                            increment_failure=True,
                            mark_worktree_stale_reason=f"worker_{term_reason}",
                            message_builder=_startup_grace_msg,
                        )
                        worker = settled["worker"]
                        if settled["claimed_worker"] and has_live_sup:
                            assert cur_sup_pid is not None
                            sup_pgid = _safe_getpgid(cur_sup_pid)
                            terminate_process_group(
                                cur_sup_pid,
                                sup_pgid if sup_pgid == cur_sup_pid else None,
                                grace_sec=_STOP_GRACE_SEC,
                            )
                            self._reap_supervisor_pid(cur_sup_pid, wait_timeout=0.5)
                            if not is_pid_alive(cur_sup_pid):
                                worker = self.store.confirm_worker_exit(
                                    worker_id,
                                    clear_termination_pending=True,
                                    mark_exit_confirmed=False,
                                )

        # Dead child process group handling: defer to live supervisor so it records exit_code & ingests receipts cleanly.
        elif (
            worker["status"] in ("running", "stalled")
            and worker.get("pid") is not None
            and not group_alive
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

            proc_info = _inspect_worker_for_status(worker)
            pid_alive = proc_info["leader_alive"]
            pgid_alive = proc_info["pgid_alive"]
            group_alive = proc_info["group_alive"]
            sup_alive = is_pid_alive(worker.get("supervisor_pid"))

            if (
                worker["status"] in ("running", "stalled")
                and not group_alive
                and (worker.get("supervisor_pid") is None or not sup_alive)
            ):
                disp = self.store.get_dispatch(dispatch_id)
                receipt_file = local_worker_receipt_file(self.store, worker, disp)
                now_lost = utc_now_iso()
                exited_res = settle_exited_worker(
                    self.store,
                    worker_id=worker_id,
                    ended_at=now_lost,
                    termination_reason="process_lost",
                    last_log_size=log_size,
                    last_result_size=result_size_db,
                    receipt_file=receipt_file,
                    allowed_from=("running", "stalled"),
                    exit_confirmed_at=(now_lost if is_local else None),
                )
                worker = exited_res["worker"]

        # Orphaned child/PGID past hard timeout (supervisor died or missing while child group kept running).
        elif (
            worker["status"] in ("running", "stalled")
            and group_alive
            and (sup_pid is None or not sup_alive)
            and _parse_iso_epoch(worker.get("started_at")) is not None
            and (time.time() - (_parse_iso_epoch(worker.get("started_at")) or time.time()))
            > int(worker["timeout_sec"])
        ):
            now = utc_now_iso()
            disp = self.store.get_dispatch(dispatch_id)
            # Ingest any already-written receipt BEFORE claiming 'timed_out', since
            # record_receipt fences timed_out workers. Isolate parsing/recording errors
            # so mandatory timeout settlement and process termination always run.
            timeout_receipt_ingested = False
            try:
                timeout_receipt_ingested = ingest_receipt_file_if_present(
                    self.store,
                    worker_id=worker_id,
                    dispatch_id=dispatch_id,
                    task_id=worker["task_id"],
                    run_id=worker["run_id"],
                    receipt_file=local_worker_receipt_file(self.store, worker, disp),
                )
            except Exception:
                try:
                    timeout_receipt_ingested = self.store.has_receipt(dispatch_id)
                except Exception:
                    timeout_receipt_ingested = False

            def _orphan_timeout_msg(
                _wrk: dict[str, Any], disp_after: dict[str, Any], has_rcpt: bool
            ) -> dict[str, Any]:
                if timeout_receipt_ingested or has_rcpt:
                    return {
                        "kind": "escalation",
                        "recipient": DEFAULT_COORDINATOR_RECIPIENT,
                        "sender": worker_id,
                        "task_id": worker["task_id"],
                        "dispatch_id": dispatch_id,
                        "subject": "Worker timed out after recording receipt",
                        "body": (
                            f"Worker {worker_id} (dispatch {dispatch_id}) exceeded timeout of "
                            f"{worker['timeout_sec']}s after its supervisor exited, but had already "
                            f"recorded a completion receipt, which was ingested. Log: {worker['log_file']}"
                        ),
                        "payload": {
                            "worker_id": worker_id,
                            "dispatch_id": dispatch_id,
                            "timeout_sec": int(worker["timeout_sec"]),
                            "log_file": worker["log_file"],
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
                    "task_id": worker["task_id"],
                    "dispatch_id": dispatch_id,
                    "subject": "Worker timed out",
                    "body": (
                        f"Worker {worker_id} (dispatch {dispatch_id}) exceeded timeout of "
                        f"{worker['timeout_sec']}s after its supervisor exited and was terminated.{cb_note} "
                        f"Log: {worker['log_file']}"
                    ),
                    "payload": {
                        "worker_id": worker_id,
                        "dispatch_id": dispatch_id,
                        "timeout_sec": int(worker["timeout_sec"]),
                        "log_file": worker["log_file"],
                        "failure_count": disp_after["failure_count"],
                        "circuit_broken": disp_after["status"] == "circuit_broken",
                    },
                }

            settled_to = self.store.settle_worker_and_dispatch(
                worker_id,
                "timed_out",
                dispatch_status="failed",
                allowed_from=("running", "stalled"),
                ended_at=now,
                termination_reason="timeout",
                termination_pending=True,
                last_log_size=log_size,
                last_result_size=result_size_db,
                last_failure=(
                    f"Worker exceeded timeout of {worker['timeout_sec']}s "
                    "(recovered after supervisor exit)"
                ),
                increment_failure=True,
                skip_dispatch_if_receipt=True,
                message_builder=_orphan_timeout_msg,
            )
            worker = settled_to["worker"]
            if settled_to["claimed_worker"]:
                if not proc_info["pid_recycled"]:
                    terminate_process_group(
                        worker.get("pid"),
                        worker.get("pgid"),
                        grace_sec=_STOP_GRACE_SEC,
                        expected_start_token=worker.get("process_start_token"),
                    )
                after_to = _inspect_worker_for_status(worker)
                if not after_to["group_alive"]:
                    worker = self.store.confirm_worker_exit(
                        worker_id,
                        clear_termination_pending=True,
                        mark_exit_confirmed=is_local,
                    )

        elif worker["status"] in ("running", "stalled"):
            disp_curr = self.store.get_dispatch(dispatch_id)
            dispatch_settled = (
                disp_curr["status"] in TERMINAL_DISPATCH_STATUSES
                or (disp_curr.get("protocol", "one-v1") == "one-v1" and self.store.has_receipt(dispatch_id))
            )
            if dispatch_settled:
                stalled = False
                if worker["status"] == "stalled":
                    try:
                        worker = self.store.update_worker(
                            worker_id,
                            allowed_from=("running", "stalled"),
                            status="running",
                            stalled_alerted=0,
                        )
                    except ConflictError:
                        worker = self.store.get_worker(worker_id)
            else:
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
                        stalled = worker["status"] == "stalled"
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

        dispatch = None
        if worker["status"] in TERMINAL_WORKER_STATUSES:
            reconciled = reconcile_stranded_worker(self.store, worker_id)
            worker, dispatch = reconciled["worker"], reconciled["dispatch"]

        has_receipt = self.store.has_receipt(dispatch_id)
        self._reap_finished_supervisors()
        final_info = _inspect_worker_for_status(worker)
        pid_alive = final_info["leader_alive"]
        pgid_alive = final_info["pgid_alive"]
        sup_alive_final = is_pid_alive(worker.get("supervisor_pid"))
        liveness = compute_worker_liveness(
            worker,
            pid_alive=pid_alive,
            sup_alive=sup_alive_final,
            pgid_alive=pgid_alive,
        )
        next_action = compute_worker_next_action(
            worker,
            liveness=liveness,
            pid_alive=pid_alive,
            pgid_alive=pgid_alive,
            dispatch=dispatch,
        )
        process_exited = bool(
            liveness == "exited"
            and not final_info["group_alive"]
            and not worker.get("termination_pending")
        )
        return {
            "worker": worker,
            "pid_alive": pid_alive,
            "pgid_alive": pgid_alive,
            "process_exited": process_exited,
            "liveness": liveness,
            "next_action": next_action,
            "stalled": stalled,
            "log_size": log_size,
            "result_size": result_size_opt,
            "has_receipt": has_receipt,
        }

    def refresh_active_workers(self, run_id: str | None = None) -> list[dict[str, Any]]:
        """Refresh active workers and reconcile any terminal workers with nonterminal dispatches."""
        workers = self.store.list_workers_needing_refresh(run_id=run_id)
        results: list[dict[str, Any]] = []
        for w in workers:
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
        log_lines = 0
        log_tail = ""
        try:
            log_fd = open_regular_nofollow(log_path, os.O_RDONLY)
            with os.fdopen(log_fd, "rb") as fh:
                byte_size = int(os.fstat(fh.fileno()).st_size)
                if cursor is not None:
                    start_cursor = min(cursor, byte_size)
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
                    content = fh.read().decode("utf-8", errors="replace")
                    lines = content.splitlines()
                    log_lines = len(lines)
                    log_tail = "\n".join(lines[-tail:]) if tail > 0 else ""
                    next_cursor = byte_size
        except OSError:
            byte_size = 0
            start_cursor = 0
            next_cursor = 0
            truncated = False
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
        is_remote = worker["host"] != "local"
        remote_warning = (
            f"Stopped local SSH session for remote host {worker['host']!r}; "
            "remote process exit is unverifiable unless confirmed on the remote host."
            if is_remote
            else None
        )
        now = utc_now_iso()

        def _finish_terminal_stop(target_worker: dict[str, Any]) -> dict[str, Any]:
            # Preserve abandon's no-kill contract unconditionally.
            if target_worker["status"] == "abandoned":
                return target_worker
            should_clean = (
                target_worker["status"] in ("stopped", "timed_out")
                or bool(target_worker.get("termination_pending"))
                or (
                    not is_remote
                    and target_worker["status"] == "exited"
                    and target_worker.get("exit_confirmed_at") is None
                )
            )
            if not should_clean:
                self._reap_supervisor_pid(target_worker.get("supervisor_pid"), wait_timeout=0.5)
                return target_worker

            proc_info = _inspect_worker_for_status(target_worker)
            if proc_info["group_alive"] and not proc_info["pid_recycled"]:
                terminate_process_group(
                    target_worker.get("pid"),
                    target_worker.get("pgid"),
                    grace_sec=_STOP_GRACE_SEC,
                    expected_start_token=target_worker.get("process_start_token"),
                )

            sup_pid_local = target_worker.get("supervisor_pid")
            if sup_pid_local is not None and sup_pid_local > 0 and sup_pid_local != os.getpid():
                wait_sup = time.monotonic() + 0.2
                while time.monotonic() < wait_sup and is_pid_alive(sup_pid_local):
                    self._reap_supervisor_pid(sup_pid_local)
                    time.sleep(0.02)
                self._reap_supervisor_pid(sup_pid_local)
                if is_pid_alive(sup_pid_local):
                    if target_worker.get("pid") is None and target_worker.get("pgid") is None:
                        sup_pgid = _safe_getpgid(sup_pid_local)
                        terminate_process_group(
                            sup_pid_local,
                            sup_pgid if sup_pgid == sup_pid_local else None,
                            grace_sec=_STOP_GRACE_SEC,
                        )
                    else:
                        try:
                            os.kill(sup_pid_local, signal.SIGTERM)
                        except OSError:
                            pass
                self._reap_supervisor_pid(sup_pid_local, wait_timeout=_STOP_GRACE_SEC)

            after_info = _inspect_worker_for_status(target_worker)
            sup_still_alive = is_pid_alive(sup_pid_local) if sup_pid_local is not None else False
            no_pid_waiting_sup = (
                target_worker.get("pid") is None
                and target_worker.get("pgid") is None
                and sup_still_alive
            )
            if not after_info["group_alive"] and not no_pid_waiting_sup:
                mark_conf = (
                    not is_remote
                    and target_worker.get("termination_reason")
                    not in ("supervisor_crashed", "startup_timeout")
                )
                target_worker = self.store.confirm_worker_exit(
                    worker_id,
                    clear_termination_pending=True,
                    mark_exit_confirmed=mark_conf,
                )
            return target_worker

        if worker["status"] in TERMINAL_WORKER_STATUSES:
            # Never overwrite an already-settled status (exited/timed_out/released/abandoned),
            # but finish any stranded nonterminal dispatch settlement and any lingering
            # stopped/timed_out/termination_pending process group idempotently (P0-02).
            rec = reconcile_stranded_worker(self.store, worker_id, stop_reason=reason)
            worker = _finish_terminal_stop(rec["worker"])
            final_worker = self.store.get_worker(worker_id)
            if remote_warning and final_worker["status"] == "stopped":
                final_worker["local_only"] = True
                final_worker["warning"] = remote_warning
            return final_worker

        # Atomically settle worker + dispatch + task + questions + info message with
        # termination_pending=True BEFORE signalling processes so a Ctrl-C / SIGKILL during
        # terminate_process_group cannot strand the task OR reopen it before PGID exit.
        def _stop_info_msg(
            _wrk: dict[str, Any], _disp: dict[str, Any], _has_rcpt: bool
        ) -> dict[str, Any]:
            msg_body = f"{reason}\nWarning: {remote_warning}" if remote_warning else reason
            msg_payload: dict[str, Any] = {
                "worker_id": worker_id,
                "dispatch_id": dispatch_id,
                "reason": reason,
            }
            if remote_warning:
                msg_payload["local_only"] = True
                msg_payload["warning"] = remote_warning
            return {
                "kind": "info",
                "recipient": DEFAULT_COORDINATOR_RECIPIENT,
                "sender": "coordinator",
                "task_id": worker["task_id"],
                "dispatch_id": dispatch_id,
                "subject": f"Worker {worker_id} stopped",
                "body": msg_body,
                "payload": msg_payload,
            }

        settled = self.store.settle_worker_and_dispatch(
            worker_id,
            "stopped",
            dispatch_status="stopped",
            allowed_from=ACTIVE_WORKER_STATUSES,
            ended_at=worker["ended_at"] or now,
            termination_reason="stopped_by_coordinator",
            termination_pending=True,
            exit_confirmed_at=None,
            last_failure=reason,
            task_only_if_statuses=("running", "dispatched"),
            respect_open_gates=True,
            message_builder=_stop_info_msg,
        )
        worker = settled["worker"]
        if not settled["claimed_worker"]:
            # Worker settled concurrently (e.g. exited or timed_out); preserve its terminal status,
            # reconcile its dispatch if stranded, and finish any live timed_out/stopped PGID cleanup.
            rec = reconcile_stranded_worker(self.store, worker_id, stop_reason=reason)
            _finish_terminal_stop(rec["worker"])
            final_worker = self.store.get_worker(worker_id)
            if remote_warning and final_worker["status"] == "stopped":
                final_worker["local_only"] = True
                final_worker["warning"] = remote_warning
            return final_worker

        _finish_terminal_stop(worker)
        self._reap_finished_supervisors()

        final_worker = self.store.get_worker(worker_id)
        if remote_warning and final_worker["status"] == "stopped":
            final_worker["local_only"] = True
            final_worker["warning"] = remote_warning
        return final_worker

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
            rec = reconcile_stranded_worker(self.store, worker_id, abandon_reason=reason)
            worker = rec["worker"]
            disp = rec["dispatch"]
            reconciled_abandon = bool(rec["reconciled"]) and worker["status"] == "abandoned"
            return {
                "worker": worker,
                "dispatch": disp,
                "already_settled": not reconciled_abandon,
                "warning": (
                    warning
                    if worker["status"] == "abandoned"
                    else f"Worker already settled ({worker['status']})."
                ),
            }

        def _abandon_info_msg(
            _wrk: dict[str, Any], _disp: dict[str, Any], _has_rcpt: bool
        ) -> dict[str, Any]:
            return {
                "kind": "info",
                "recipient": DEFAULT_COORDINATOR_RECIPIENT,
                "sender": "coordinator",
                "task_id": worker["task_id"],
                "dispatch_id": dispatch_id,
                "subject": f"Worker {worker_id} abandoned",
                "body": f"{reason}\nWarning: {warning}",
                "payload": {
                    "worker_id": worker_id,
                    "dispatch_id": dispatch_id,
                    "reason": reason,
                    "warning": warning,
                },
            }

        settled = self.store.settle_worker_and_dispatch(
            worker_id,
            "abandoned",
            dispatch_status="failed",
            allowed_from=ACTIVE_WORKER_STATUSES,
            ended_at=worker["ended_at"] or now,
            termination_reason="abandoned",
            last_failure=f"Abandoned: {reason}",
            increment_failure=False,
            task_only_if_statuses=("running", "dispatched"),
            respect_open_gates=True,
            mark_worktree_stale_reason=f"worker_abandoned: {reason}",
            message_builder=_abandon_info_msg,
        )
        if not settled["claimed_worker"]:
            rec = reconcile_stranded_worker(self.store, worker_id, abandon_reason=reason)
            return {
                "worker": rec["worker"],
                "dispatch": rec["dispatch"],
                "already_settled": True,
                "warning": f"Worker settled concurrently ({rec['worker']['status']}).",
            }

        return {
            "worker": settled["worker"],
            "dispatch": settled["dispatch"],
            "already_settled": False,
            "warning": warning,
        }

    def release_worker(
        self, worker_or_dispatch_id: str, *, force: bool = False
    ) -> dict[str, Any]:
        """Release a settled worker handle, refusing if active, live (PID or PGID), or unverifiable without force."""
        status_info = self.refresh_worker(worker_or_dispatch_id)
        worker = status_info["worker"]
        if worker["status"] == "released":
            return self.store.release_worker(worker["worker_id"])
        group_alive = bool(status_info["pid_alive"] or status_info["pgid_alive"])
        if (
            worker["status"] in ACTIVE_WORKER_STATUSES
            or worker.get("termination_pending")
            or group_alive
            or status_info["liveness"] == "live"
        ):
            raise ConflictError(
                f"Stop active/live worker {worker['worker_id']!r} before releasing "
                f"(status={worker['status']!r}, pid_alive={status_info['pid_alive']}, "
                f"pgid_alive={status_info['pgid_alive']}, "
                f"termination_pending={bool(worker.get('termination_pending'))})",
                details={
                    "worker_id": worker["worker_id"],
                    "status": worker["status"],
                    "pid_alive": status_info["pid_alive"],
                    "pgid_alive": status_info["pgid_alive"],
                    "termination_pending": bool(worker.get("termination_pending")),
                    "liveness": status_info["liveness"],
                },
            )
        if status_info["liveness"] == "unverifiable" and not force:
            raise ConflictError(
                f"Cannot verify exit for worker {worker['worker_id']!r} "
                f"(host={worker['host']!r}, status={worker['status']!r}, liveness='unverifiable'); "
                "confirm the remote/underlying process has exited and pass --force to release.",
                details={
                    "worker_id": worker["worker_id"],
                    "host": worker["host"],
                    "status": worker["status"],
                    "liveness": status_info["liveness"],
                    "pid_alive": status_info["pid_alive"],
                    "pgid_alive": status_info["pgid_alive"],
                },
            )
        return self.store.release_worker(
            worker["worker_id"],
            mark_exit_confirmed=(status_info["liveness"] == "exited"),
            update_worktree_claim=True,
        )
