"""Dispatches, workers, lifecycle state transitions, and receipts."""

from __future__ import annotations

from collections import deque
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import heapq
import json
import os
from pathlib import Path, PurePosixPath
import re
import secrets
import shlex
import shutil
import sqlite3
import stat
import sys
from tempfile import TemporaryDirectory
import threading
import time
from typing import Any, Callable, Iterator
import weakref

from mao import effects, outcome, outcome_git, outcome_providers, task_profiles
from mao.adapters import (
    LaunchSpec, assert_distinct_launch_paths, describe_adapter, launch_paths, validate_launch_requirements,
)
from mao.errors import (
    BlockedError,
    ConflictError,
    CycleError,
    MaoError,
    NotFoundError,
    ValidationError,
)
from mao.failures import classify_failure
from mao.models import (
    ACTIVE_WORKER_STATUSES,
    ADAPTER_NAMES,
    DEFAULT_CIRCUIT_BREAK_FAILURES,
    DEFAULT_COORDINATOR_RECIPIENT,
    DEFAULT_STALL_TIMEOUT_SEC,
    DEFAULT_TIMEOUT_SEC,
    DISPATCH_STATUSES,
    FAILURE_CLASSES,
    GATE_CATEGORIES,
    GATE_STATUSES,
    MAX_RECEIPT_FILE_BYTES,
    MESSAGE_KINDS,
    QUESTION_STATUSES,
    RECEIPT_OUTCOMES,
    RUN_STATUSES,
    SCHEMA_VERSION,
    TASK_STATUSES,
    TERMINAL_DISPATCH_STATUSES,
    TERMINAL_WORKER_STATUSES,
    WORKER_STATUSES,
    canonicalize_local_path,
    compute_worker_liveness,
    dispatch_timestamp,
    ensure_private_dir,
    get_process_start_token,
    harden_private_dir,
    inspect_worker_process,
    is_pid_alive,
    normalize_system_alias,
    normalize_task_path,
    open_regular_nofollow,
    read_bounded_utf8_fd,
    utc_now_iso,
    utc_today_str,
    validate_pool_policy,
    validate_safe_id,
    wave_block,
)
from mao.outcome import digest as _outcome_digest
from mao.outcome_files import CollectionError, read_structured, relative_paths

from mao.store.schema import (
    _ACTIVE_WORKER_STATUSES,
    _ALLOWED_WORKER_UPDATE_FIELDS,
    _DISPATCH_BINDING_COLUMNS,
    _LEGAL_DISPATCH_TRANSITIONS,
    _LEGAL_WORKER_TRANSITIONS,
    _SQLITE_IN_CHUNK,
    _deserialize_gate,
    _deserialize_message,
    _deserialize_mutation_receipt,
    _deserialize_question,
    _deserialize_receipt,
    _deserialize_run,
    _deserialize_worker,
    _format_breaker_error,
    _is_dispatch_circuit_broken,
    _require_non_empty_str,
    _require_positive_int,
    _slugify,
    _validate_dict,
    _validate_enum,
    _validate_str_list,
)


class ExecutionMixin:
    """Dispatch, worker, and completion-receipt persistence."""

    def _hydrate_dispatch(self, conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        return self._hydrate_dispatches_conn(conn, [row])[0]


    def _hydrate_dispatches_conn(
        self, conn: sqlite3.Connection, rows: list[sqlite3.Row]
    ) -> list[dict[str, Any]]:
        if not rows:
            return []
        dispatch_ids = [str(r["dispatch_id"]) for r in rows]
        retry_map: dict[str, str | None] = {
            str(r["dispatch_id"]): r["retry_of"] for r in rows
        }
        frontier = {
            str(r["retry_of"])
            for r in rows
            if r["retry_of"] is not None and str(r["retry_of"]) not in retry_map
        }
        while frontier:
            batch = sorted(frontier)
            frontier = set()
            for start in range(0, len(batch), _SQLITE_IN_CHUNK):
                chunk = batch[start : start + _SQLITE_IN_CHUNK]
                ph = ",".join("?" for _ in chunk)
                for r in conn.execute(
                    f"SELECT dispatch_id, retry_of FROM dispatches WHERE dispatch_id IN ({ph})",
                    tuple(chunk),
                ).fetchall():
                    did = str(r["dispatch_id"])
                    parent = r["retry_of"]
                    retry_map[did] = parent
                    if parent is not None and str(parent) not in retry_map:
                        frontier.add(str(parent))

        workers_by_disp: dict[str, sqlite3.Row] = {}
        receipts_by_disp: dict[str, sqlite3.Row] = {}
        for start in range(0, len(dispatch_ids), _SQLITE_IN_CHUNK):
            chunk = dispatch_ids[start : start + _SQLITE_IN_CHUNK]
            ph = ",".join("?" for _ in chunk)
            tup = tuple(chunk)
            for r in conn.execute(f"SELECT * FROM workers WHERE dispatch_id IN ({ph})", tup).fetchall():
                workers_by_disp[str(r["dispatch_id"])] = r
            for r in conn.execute(f"SELECT * FROM receipts WHERE dispatch_id IN ({ph})", tup).fetchall():
                receipts_by_disp[str(r["dispatch_id"])] = r

        hydrated: list[dict[str, Any]] = []
        for row in rows:
            dispatch_id = str(row["dispatch_id"])
            chain: list[str] = []
            seen: set[str] = set()
            curr_id: str | None = dispatch_id
            while curr_id is not None and curr_id not in seen:
                seen.add(curr_id)
                chain.append(curr_id)
                if curr_id not in retry_map:
                    break
                curr_id = retry_map[curr_id]
            chain.reverse()

            worker_row = workers_by_disp.get(dispatch_id)
            receipt_row = receipts_by_disp.get(dispatch_id)
            keys = set(row.keys())
            upstream_raw = (
                row["upstream_dispatches_json"] if "upstream_dispatches_json" in keys else None
            )
            upstream_dispatches = (
                json.loads(upstream_raw) if upstream_raw is not None else None
            )
            override_raw = (
                row["prior_worker_override_json"] if "prior_worker_override_json" in keys else None
            )
            override_details = json.loads(override_raw) if override_raw is not None else None
            binding = (
                {column: row[column] for column in _DISPATCH_BINDING_COLUMNS}
                if "spec_version" in keys
                else {}
            )
            if row["launch_spec_json"] is not None:
                binding["launch_spec_hash"] = row["launch_spec_hash"]
            hydrated.append(
                {
                    **binding,
                    "dispatch_id": dispatch_id,
                    "task_id": row["task_id"],
                    "run_id": row["run_id"],
                    "attempt": row["attempt"],
                    "retry_of": row["retry_of"],
                    "change_summary": row["change_summary"],
                    "task_dir": row["task_dir"],
                    "brief_path": row["brief_path"],
                    "status": row["status"],
                    "failure_count": int(row["failure_count"]) if "failure_count" in keys else 0,
                    "last_failure": row["last_failure"] if "last_failure" in keys else None,
                    "progress_note": row["progress_note"] if "progress_note" in keys else None,
                    "progress_updated_at": (
                        row["progress_updated_at"] if "progress_updated_at" in keys else None
                    ),
                    "launch_token": row["launch_token"] if "launch_token" in keys else None,
                    "upstream_dispatches": upstream_dispatches,
                    "prior_worker_override": (
                        bool(row["prior_worker_override"]) if "prior_worker_override" in keys else False
                    ),
                    "prior_worker_override_details": override_details,
                    "created_at": row["created_at"],
                    "started_at": row["started_at"],
                    "ended_at": row["ended_at"],
                    "retry_chain": chain,
                    "worker": _deserialize_worker(worker_row) if worker_row else None,
                    "receipt": _deserialize_receipt(receipt_row) if receipt_row else None,
                }
            )
        return hydrated


    def create_dispatch(
        self,
        task_id: str,
        *,
        retry_of: str | None = None,
        change_summary: str = "",
        dispatch_id: str | None = None,
        allow_supersede_created: bool = True,
        override_prior_worker: bool = False,
        spec_version: int | None = None,
        workspace_id: str | None = None,
    ) -> dict[str, Any]:
        if spec_version is not None:
            _require_positive_int(spec_version, "spec_version")
        if not isinstance(change_summary, str):
            raise ValidationError("change_summary must be a string")
        explicit_id = (
            validate_safe_id(dispatch_id, "dispatch_id")
            if dispatch_id is not None
            else None
        )

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            task_row = self._get_task_row(conn, task_id)
            run_row = self._get_run_row(conn, task_row["run_id"])
            if run_row["status"] != "active":
                raise ConflictError(
                    f"Cannot dispatch task {task_id!r} in {run_row['status']} run {run_row['run_id']!r}",
                    details={"run_id": run_row["run_id"], "run_status": run_row["status"]},
                )

            if task_row["status"] == "completed":
                raise ConflictError("Task is already completed")

            open_gates = self._open_gate_ids(conn, task_id)
            if open_gates or task_row["status"] == "blocked":
                raise BlockedError(
                    f"Task {task_id!r} is blocked by open gate(s)",
                    details={"open_gate_ids": open_gates},
                )

            unmet = self._unmet_dependencies(conn, task_id)
            if unmet or task_row["status"] == "pending":
                raise BlockedError(
                    f"Task {task_id!r} has unmet dependencies",
                    details={"unmet_dependencies": unmet},
                )

            managed = json.loads(run_row["metadata_json"]).get("workflow_live_v1")
            checks = []
            if isinstance(managed, dict):
                if "revision_approval" in managed:
                    raise BlockedError("Workflow revision approval must be applied before dispatch")
                from mao.orchestration.schema import managed_task_checks

                checks = managed_task_checks(managed, task_id)
            spec, workspace, task_md_sha = self._outcome_binding_conn(
                conn, task_row, spec_version, workspace_id, override_prior_worker,
            )
            if checks:
                actual = {check["id"]: check for check in json.loads(spec["spec_json"])["checks"]}
                if any(actual.get(check["id"]) != check for check in checks):
                    raise ConflictError("Frozen TaskSpec is missing required workflow acceptance checks")

            active_worker = conn.execute(
                "SELECT worker_id, dispatch_id, status FROM workers "
                "WHERE task_id = ? AND status IN ('starting', 'running', 'stalled') LIMIT 1",
                (task_id,),
            ).fetchone()
            if active_worker is not None:
                raise ConflictError(
                    f"Task {task_id!r} already has an active worker "
                    f"({active_worker['worker_id']}, status={active_worker['status']})",
                    details={"worker_id": active_worker["worker_id"]},
                )

            pending_term_rows = conn.execute(
                "SELECT worker_id, dispatch_id, status, host, pid, pgid FROM workers "
                "WHERE task_id = ? AND termination_pending = 1 ORDER BY rowid ASC",
                (task_id,),
            ).fetchall()
            if pending_term_rows:
                pending_list = [
                    {
                        "worker_id": r["worker_id"],
                        "dispatch_id": r["dispatch_id"],
                        "status": r["status"],
                        "host": r["host"],
                        "pid": r["pid"],
                        "pgid": r["pgid"],
                        "termination_pending": True,
                    }
                    for r in pending_term_rows
                ]
                first = pending_list[0]
                raise ConflictError(
                    f"Task {task_id!r} has prior worker {first['worker_id']!r} "
                    f"(status={first['status']!r}) with termination still pending; "
                    "wait for process-group termination to finish or run 'mao worker stop' / 'mao check' first.",
                    details={
                        "task_id": task_id,
                        "reason": "termination_pending",
                        "worker_id": first["worker_id"],
                        "blocking_workers": pending_list,
                    },
                )

            if not allow_supersede_created:
                existing_created = conn.execute(
                    "SELECT dispatch_id FROM dispatches "
                    "WHERE task_id = ? AND status = 'created' LIMIT 1",
                    (task_id,),
                ).fetchone()
                if existing_created is not None:
                    raise ConflictError(
                        f"Task {task_id!r} already has an unstarted dispatch "
                        f"({existing_created['dispatch_id']})",
                        details={
                            "task_id": task_id,
                            "dispatch_id": existing_created["dispatch_id"],
                        },
                    )

            max_attempt_row = conn.execute(
                "SELECT COALESCE(MAX(attempt), 0) AS max_attempt "
                "FROM dispatches WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            attempt = int(max_attempt_row["max_attempt"]) + 1

            current_dispatch_id = task_row["current_dispatch_id"]
            current_disp = None
            if current_dispatch_id is not None:
                current_disp = conn.execute(
                    "SELECT dispatch_id, status, failure_count, last_failure FROM dispatches "
                    "WHERE dispatch_id = ?",
                    (current_dispatch_id,),
                ).fetchone()

            resolved_retry_of: str | None
            inherited_failures = 0
            if retry_of is not None:
                retry_clean = _require_non_empty_str(retry_of, "retry_of")
                retry_row = conn.execute(
                    "SELECT dispatch_id, task_id, status, failure_count, last_failure "
                    "FROM dispatches WHERE dispatch_id = ?",
                    (retry_clean,),
                ).fetchone()
                if retry_row is None or retry_row["task_id"] != task_id:
                    raise ValidationError(
                        f"retry_of dispatch {retry_clean!r} does not exist for task {task_id!r}"
                    )
                if _is_dispatch_circuit_broken(retry_row):
                    raise _format_breaker_error(
                        task_id=task_id, disp_row=retry_row, retry_of=retry_clean
                    )
                if current_disp is not None and _is_dispatch_circuit_broken(current_disp):
                    raise _format_breaker_error(
                        task_id=task_id, disp_row=current_disp, retry_of=retry_clean
                    )
                if current_dispatch_id is None:
                    raise ConflictError(
                        f"Cannot retry pre-reopen dispatch {retry_clean!r} on task {task_id!r}; "
                        "omit retry_of to start a fresh series.",
                        details={
                            "task_id": task_id,
                            "retry_of": retry_clean,
                            "current_dispatch_id": None,
                        },
                    )
                if retry_clean != current_dispatch_id:
                    raise ConflictError(
                        f"Cannot retry superseded dispatch {retry_clean!r} on task {task_id!r}; "
                        f"current dispatch is {current_dispatch_id!r}.",
                        details={
                            "task_id": task_id,
                            "retry_of": retry_clean,
                            "current_dispatch_id": current_dispatch_id,
                        },
                    )
                resolved_retry_of = retry_clean
                inherited_failures = int(retry_row["failure_count"])
            elif current_disp is not None:
                if _is_dispatch_circuit_broken(current_disp):
                    raise _format_breaker_error(task_id=task_id, disp_row=current_disp)
                resolved_retry_of = current_disp["dispatch_id"]
                inherited_failures = int(current_disp["failure_count"])
            else:
                # First dispatch on task OR fresh series after explicit reopen_task().
                resolved_retry_of = None
                inherited_failures = 0

            # Every prior worker must have exited before the task runs again.
            unconfirmed_rows = conn.execute(
                "SELECT * FROM workers "
                "WHERE task_id = ? AND status NOT IN ('starting', 'running', 'stalled') "
                "AND termination_pending = 0 AND exit_confirmed_at IS NULL "
                "ORDER BY rowid ASC",
                (task_id,),
            ).fetchall()
            blocking_workers: list[dict[str, Any]] = []
            for w_row in unconfirmed_rows:
                w_obj = _deserialize_worker(w_row)
                pinfo = inspect_worker_process(
                    w_obj.get("pid"),
                    w_obj.get("pgid"),
                    expected_start_token=w_obj.get("process_start_token"),
                )
                sup_alive = is_pid_alive(w_obj.get("supervisor_pid"))
                liveness = compute_worker_liveness(
                    w_obj,
                    pid_alive=pinfo["leader_alive"],
                    sup_alive=sup_alive,
                    pgid_alive=pinfo["pgid_alive"],
                )
                if liveness == "exited":
                    conn.execute(
                        "UPDATE workers SET exit_confirmed_at = COALESCE(exit_confirmed_at, ?) "
                        "WHERE worker_id = ?",
                        (now, w_obj["worker_id"]),
                    )
                    continue
                blocking_workers.append(
                    {
                        "worker_id": w_obj["worker_id"],
                        "dispatch_id": w_obj["dispatch_id"],
                        "status": w_obj["status"],
                        "termination_reason": w_obj.get("termination_reason"),
                        "host": w_obj["host"],
                        "pid": w_obj.get("pid"),
                        "pgid": w_obj.get("pgid"),
                        "liveness": liveness,
                        "pid_alive": pinfo["leader_alive"],
                        "pgid_alive": pinfo["pgid_alive"],
                        "termination_pending": bool(w_obj.get("termination_pending")),
                    }
                )

            if blocking_workers:
                raise ConflictError(
                    f"Cannot dispatch task {task_id!r} until its prior workers have confirmed exit",
                    details={
                        "task_id": task_id,
                        "reason": "prior_worker_not_confirmed_exited",
                        "blocking_workers": blocking_workers,
                    },
                )

            if explicit_id is not None:
                if conn.execute(
                    "SELECT 1 FROM dispatches WHERE dispatch_id = ?", (explicit_id,)
                ).fetchone():
                    raise ConflictError(f"Dispatch already exists: {explicit_id}")
                final_dispatch_id = explicit_id
            else:
                base_id = f"{utc_today_str()}-{task_row['slug']}-{attempt:02d}"
                final_dispatch_id = ""
                for _ in range(32):
                    candidate = f"{base_id}-{secrets.token_hex(4)}"
                    if not conn.execute(
                        "SELECT 1 FROM dispatches WHERE dispatch_id = ?", (candidate,)
                    ).fetchone():
                        final_dispatch_id = candidate
                        break
                if not final_dispatch_id:
                    final_dispatch_id = f"{base_id}-{secrets.token_hex(6)}"

            launch_token = secrets.token_hex(16)
            upstream_snapshot = self._upstream_dispatch_snapshot_conn(conn, task_id)
            upstream_snapshot_json = json.dumps(upstream_snapshot, sort_keys=True)
            launch_spec_hash = self._outcome_launch_hash(
                final_dispatch_id, spec["spec_sha"], task_md_sha, workspace,
                self._outcome_upstream_conn(conn, task_id),
            )

            try:
                conn.execute(
                    "INSERT INTO dispatches "
                    "(dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
                    "task_dir, brief_path, status, failure_count, launch_token, "
                    "upstream_dispatches_json, prior_worker_override, prior_worker_override_json, "
                    "created_at, spec_version, spec_sha, task_md_sha, workspace_id, generation, "
                    "launch_spec_hash) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'created', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        final_dispatch_id,
                        task_id,
                        task_row["run_id"],
                        attempt,
                        resolved_retry_of,
                        change_summary,
                        task_row["task_dir"],
                        task_row["brief_path"],
                        inherited_failures,
                        launch_token,
                        upstream_snapshot_json,
                        0,
                        None,
                        dispatch_timestamp(),
                        spec["version"],
                        spec["spec_sha"],
                        task_md_sha,
                        workspace["id"],
                        workspace["generation"],
                        launch_spec_hash,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(f"Dispatch already exists: {final_dispatch_id}") from exc

            conn.execute(
                "UPDATE tasks SET current_dispatch_id = ?, status = 'dispatched', "
                "updated_at = ? WHERE task_id = ?",
                (final_dispatch_id, now, task_id),
            )
            self._claim_workspace_conn(conn, workspace, final_dispatch_id, workspace["generation"])
            conn.execute(
                "UPDATE tasks SET verification_status = 'unverified', verification_notes = NULL WHERE task_id = ?",
                (task_id,),
            )
            return self._hydrate_dispatch(
                conn, self._get_dispatch_row(conn, final_dispatch_id)
            )


    def get_dispatch(self, dispatch_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            return self._hydrate_dispatch(conn, self._get_dispatch_row(conn, dispatch_id))


    def list_dispatches(
        self, run_id: str | None = None, task_id: str | None = None
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM dispatches {where} ORDER BY created_at ASC, attempt ASC, rowid ASC",
                tuple(params),
            ).fetchall()
            return self._hydrate_dispatches_conn(conn, rows)


    def update_dispatch_status(
        self,
        dispatch_id: str,
        status: str,
        *,
        started_at: str | None = None,
        ended_at: str | None = None,
        last_failure: str | None = None,
    ) -> dict[str, Any]:
        _validate_enum(status, DISPATCH_STATUSES, "dispatch status")
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            row = self._get_dispatch_row(conn, dispatch_id)
            self._active_outcome_dispatch(conn, dispatch_id)
            if status not in ("running", "stalled", "unverified"):
                raise ConflictError("Use dispatch finish or reject to settle a dispatch")
            current_status = row["status"]
            allowed = _LEGAL_DISPATCH_TRANSITIONS.get(current_status, frozenset())
            if status not in allowed:
                raise ConflictError(
                    f"Dispatch {dispatch_id!r} cannot transition from {current_status!r} to {status!r}",
                    details={
                        "dispatch_id": dispatch_id,
                        "from_status": current_status,
                        "to_status": status,
                    },
                )
            new_started_at = (
                started_at
                if started_at is not None
                else (dispatch_timestamp() if status == "running" and row["started_at"] is None else row["started_at"])
            )
            is_terminal = status in TERMINAL_DISPATCH_STATUSES
            new_ended_at = (
                ended_at
                if ended_at is not None
                else (dispatch_timestamp() if is_terminal and row["ended_at"] is None else row["ended_at"])
            )
            new_last_failure = last_failure if last_failure is not None else row["last_failure"]
            if is_terminal:
                conn.execute(
                    "UPDATE dispatches SET status = ?, started_at = ?, ended_at = ?, "
                    "last_failure = ?, progress_note = NULL, progress_updated_at = NULL "
                    "WHERE dispatch_id = ? AND status = ?",
                    (
                        status,
                        new_started_at,
                        new_ended_at,
                        new_last_failure,
                        dispatch_id,
                        current_status,
                    ),
                )
                if current_status != status:
                    self._record_settlement_failure_conn(conn, dispatch_id, status, new_last_failure)
                self._close_questions_for_dispatch_conn(conn, dispatch_id, now=now)
            else:
                conn.execute(
                    "UPDATE dispatches SET status = ?, started_at = ?, ended_at = ?, "
                    "last_failure = ? WHERE dispatch_id = ? AND status = ?",
                    (
                        status,
                        new_started_at,
                        new_ended_at,
                        new_last_failure,
                        dispatch_id,
                        current_status,
                    ),
                )
            return self._hydrate_dispatch(conn, self._get_dispatch_row(conn, dispatch_id))


    def claim_dispatch_terminal(self, dispatch_id: str, status: str) -> tuple[bool, dict[str, Any]]:
        _validate_enum(status, TERMINAL_DISPATCH_STATUSES, "terminal dispatch status")
        with self._connect() as conn:
            self._get_dispatch_row(conn, dispatch_id)
        raise ConflictError("Use dispatch finish or reject to settle a dispatch")


    def mark_outcome_worker_ended(
        self, dispatch_id: str, ended_at: str, *, last_failure: str | None = None,
    ) -> None:
        """Close process tracking while leaving the outcome and claim open for settlement."""
        with self._connect(write=True) as conn:
            self._get_dispatch_row(conn, dispatch_id)
            worker = self._outcome_worker_row(conn, dispatch_id)
            if worker is None or worker["status"] not in TERMINAL_WORKER_STATUSES:
                return
            signal = classify_failure(
                last_failure or "", termination_reason=worker["termination_reason"],
                missing_receipt=worker["exit_code"] not in (0, None) and not self.has_receipt(dispatch_id),
                log_file=worker["log_file"],
            )
            updated = conn.execute(
                "UPDATE dispatches SET status = 'unverified', ended_at = COALESCE(ended_at, ?), "
                "failure_count = failure_count + ?, last_failure = COALESCE(?, last_failure), "
                "progress_note = NULL, progress_updated_at = NULL "
                "WHERE dispatch_id = ? "
                "AND status IN ('created', 'running', 'stalled')",
                (ended_at, int(signal is not None), last_failure or (signal[1] if signal else None), dispatch_id),
            )
            if updated.rowcount:
                if signal is not None:
                    self._insert_failure_conn(conn, dispatch_id, signal[0], "settlement", signal[1])
                self._close_questions_for_dispatch_conn(conn, dispatch_id, now=ended_at)


    def register_worker(
        self,
        dispatch_id: str,
        *,
        worker_id: str | None = None,
        adapter: str,
        host: str = "local",
        workdir: str,
        model: str | None = None,
        effort: str | None = None,
        permission_mode: str | None = None,
        allowed_tools: list[str] | None = None,
        disallowed_tools: list[str] | None = None,
        skip_permissions: bool = False,
        timeout_sec: int = DEFAULT_TIMEOUT_SEC,
        stall_timeout_sec: int = DEFAULT_STALL_TIMEOUT_SEC,
        command: list[str],
        prompt_prefix: str | None = None,
        log_file: str,
        result_file: str | None = None,
        pid: int | None = None,
        pgid: int | None = None,
        supervisor_pid: int | None = None,
        status: str = "starting",
        termination_pending: bool = False,
        exit_confirmed_at: str | None = None,
        process_start_token: str | None = None,
        launch_spec: LaunchSpec | None = None,
    ) -> dict[str, Any]:
        _validate_enum(adapter, ADAPTER_NAMES, "adapter")
        _validate_enum(status, WORKER_STATUSES, "worker status")
        if adapter == "codex" and status == "starting" and launch_spec is None:
            raise ValidationError("Starting a Codex worker requires a rendered LaunchSpec")
        host_clean = _require_non_empty_str(host, "host")
        if host_clean == "local":
            workdir_clean = canonicalize_local_path(workdir, "workdir")
            if result_file is not None and str(result_file).strip():
                result_file = canonicalize_local_path(str(result_file), "result_file")
        else:
            workdir_clean = _require_non_empty_str(workdir, "workdir")
        log_file_clean = canonicalize_local_path(log_file, "log_file")
        cmd_list = _validate_str_list(command, "command", allow_empty_items=True)
        if not cmd_list:
            raise ValidationError("command must be a non-empty list of strings")
        allowed_list = _validate_str_list(allowed_tools, "allowed_tools")
        disallowed_list = _validate_str_list(disallowed_tools, "disallowed_tools")

        if not isinstance(timeout_sec, int) or isinstance(timeout_sec, bool) or timeout_sec <= 0:
            raise ValidationError("timeout_sec must be a positive integer")
        if (
            not isinstance(stall_timeout_sec, int)
            or isinstance(stall_timeout_sec, bool)
            or stall_timeout_sec <= 0
        ):
            raise ValidationError("stall_timeout_sec must be a positive integer")

        final_worker_id = (
            f"wrk-{dispatch_id}"
            if worker_id is None
            else validate_safe_id(worker_id, "worker_id")
        )

        now = dispatch_timestamp()
        started_at = now if status == "running" else None
        last_heartbeat_at = now if status == "running" else None
        effective_start_token = process_start_token
        if (
            effective_start_token is None
            and pid is not None
            and status in _ACTIVE_WORKER_STATUSES
        ):
            effective_start_token = get_process_start_token(pid)

        with self._connect(write=True) as conn:
            dispatch_row = self._get_dispatch_row(conn, dispatch_id)
            task_row = self._get_task_row(conn, dispatch_row["task_id"])
            if host_clean != "local":
                raise ValidationError("Use dispatch ssh for managed remote report execution")

            _, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            self._assert_workspace_identity(workspace)
            if host_clean == "local":
                workdir_clean = os.path.realpath(workdir_clean)
            if (host_clean, workdir_clean) != (workspace["host"], workspace["root"]):
                raise ConflictError("Worker directory does not match the frozen workspace")
            if skip_permissions:
                raise ValidationError("Managed dispatch does not allow skipping worker permissions")
            spec = self._outcome_spec_conn(conn, dispatch_row)
            if launch_spec is not None:
                validate_launch_requirements(launch_spec.descriptor, spec)
            elif adapter in ("generic", "claude", "agy"):
                validate_launch_requirements(
                    describe_adapter(adapter, host=host_clean, permission_mode=permission_mode), spec,
                )
            if self._unmet_dependencies(conn, task_row["task_id"]) or (
                self._upstream_dispatch_snapshot_conn(conn, task_row["task_id"])
                != json.loads(dispatch_row["upstream_dispatches_json"])
            ):
                raise BlockedError("Worker start requires unchanged, completed upstream dependencies")
            self._assert_outcome_launch_binding(conn, dispatch_row, workspace)

            if dispatch_row["status"] != "created":
                raise ConflictError(
                    f"Cannot register worker for dispatch {dispatch_id!r} in status "
                    f"{dispatch_row['status']!r}",
                    details={"dispatch_id": dispatch_id, "status": dispatch_row["status"]},
                )
            if task_row["current_dispatch_id"] != dispatch_id:
                raise ConflictError(
                    f"Cannot register worker for stale dispatch {dispatch_id!r} "
                    f"(current dispatch is {task_row['current_dispatch_id']!r})",
                    details={
                        "dispatch_id": dispatch_id,
                        "current_dispatch_id": task_row["current_dispatch_id"],
                    },
                )

            if conn.execute(
                "SELECT 1 FROM workers WHERE worker_id = ? OR dispatch_id = ?",
                (final_worker_id, dispatch_id),
            ).fetchone():
                raise ConflictError(
                    f"Worker already registered for dispatch {dispatch_id!r} "
                    f"or worker_id {final_worker_id!r}"
                )

            if status in _ACTIVE_WORKER_STATUSES:
                run = self._get_run_row(conn, dispatch_row["run_id"])
                if run["status"] != "active":
                    raise ConflictError(f"Cannot start a worker in {run['status']!r} run {run['run_id']!r}")
                open_gates = self._open_gate_ids(
                    conn, dispatch_row["task_id"],
                    exclude_effects_for=dispatch_id,
                )
                if open_gates or task_row["status"] == "blocked":
                    raise BlockedError(
                        f"Cannot register active worker for task {dispatch_row['task_id']!r} "
                        "while open gate(s) exist",
                        details={
                            "task_id": dispatch_row["task_id"],
                            "dispatch_id": dispatch_id,
                            "open_gate_ids": open_gates,
                        },
                    )
                existing_active = conn.execute(
                    "SELECT worker_id, status FROM workers "
                    "WHERE task_id = ? AND status IN ('starting', 'running', 'stalled') LIMIT 1",
                    (dispatch_row["task_id"],),
                ).fetchone()
                if existing_active is not None:
                    raise ConflictError(
                        f"Task {dispatch_row['task_id']!r} already has an active worker "
                        f"({existing_active['worker_id']}, status={existing_active['status']})",
                        details={
                            "task_id": dispatch_row["task_id"],
                            "worker_id": existing_active["worker_id"],
                        },
                    )

            if launch_spec is not None:
                manifest = launch_spec.to_dict()
                spec_hash = manifest.pop("launch_spec_hash")
                expected = {
                    "worker_id": final_worker_id, "dispatch_id": dispatch_id, "adapter": adapter,
                    "task_id": task_row["task_id"], "run_id": task_row["run_id"], "host": host_clean,
                    "workdir": workdir_clean, "exec_command": cmd_list, "log_file": log_file_clean,
                    "result_file": result_file, "launch_token": dispatch_row["launch_token"],
                    "outcome_binding_hash": dispatch_row["launch_spec_hash"],
                    "timeout_sec": timeout_sec, "stall_timeout_sec": stall_timeout_sec,
                    "skip_permissions": skip_permissions,
                }
                if any(manifest[key] != value for key, value in expected.items()):
                    raise ConflictError("Worker registration does not match the rendered LaunchSpec")
                if dispatch_row["launch_spec_json"] is not None:
                    raise ConflictError("LaunchSpec is already frozen")
                if "workspace-write" in launch_spec.descriptor.capabilities:
                    task_root = Path(manifest["receipt_file"]).parent.resolve()
                    if not task_root.is_relative_to(workdir_clean):
                        self._assert_no_workspace_overlap_conn(conn, host_clean, str(task_root))
                        for occupied_worker in conn.execute(
                            "SELECT workdir FROM workers WHERE host = 'local' AND ("
                            "status IN ('starting','running','stalled') OR termination_pending = 1 "
                            "OR (pid IS NOT NULL AND exit_confirmed_at IS NULL))",
                        ):
                            if outcome.roots_overlap(str(task_root), os.path.realpath(occupied_worker["workdir"])):
                                raise ConflictError("Protocol directory overlaps an active worker's workspace")
                assert_distinct_launch_paths(
                    launch_paths(manifest), occupied=self._active_launch_paths_conn(conn),
                )
                conn.execute(
                    "UPDATE dispatches SET launch_spec_hash = ?, launch_spec_json = ? WHERE dispatch_id = ?",
                    (spec_hash, outcome.canonical_json(manifest), dispatch_id),
                )

            try:
                conn.execute(
                    "INSERT INTO workers "
                    "(worker_id, dispatch_id, task_id, run_id, adapter, host, workdir, "
                    "model, effort, permission_mode, allowed_tools_json, disallowed_tools_json, "
                    "skip_permissions, timeout_sec, stall_timeout_sec, command_json, prompt_prefix, "
                    "pid, pgid, supervisor_pid, log_file, result_file, status, last_heartbeat_at, "
                    "started_at, created_at, termination_pending, exit_confirmed_at, process_start_token) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        final_worker_id,
                        dispatch_id,
                        dispatch_row["task_id"],
                        dispatch_row["run_id"],
                        adapter,
                        host_clean,
                        workdir_clean,
                        model,
                        effort,
                        permission_mode,
                        json.dumps(allowed_list),
                        json.dumps(disallowed_list),
                        int(bool(skip_permissions)),
                        timeout_sec,
                        stall_timeout_sec,
                        json.dumps(cmd_list),
                        prompt_prefix,
                        pid,
                        pgid,
                        supervisor_pid,
                        log_file_clean,
                        result_file,
                        status,
                        last_heartbeat_at,
                        started_at,
                        now,
                        int(bool(termination_pending)),
                        exit_confirmed_at,
                        effective_start_token,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(
                    f"Worker registration conflict for task {dispatch_row['task_id']!r} / dispatch {dispatch_id!r}"
                ) from exc

            if status == "running":
                conn.execute(
                    "UPDATE dispatches SET status = 'running', "
                    "started_at = COALESCE(started_at, ?) WHERE dispatch_id = ?",
                    (now, dispatch_id),
                )
                conn.execute(
                    "UPDATE tasks SET status = 'running', updated_at = ? "
                    "WHERE task_id = ? AND current_dispatch_id = ? AND status IN ('dispatched', 'ready')",
                    (now, dispatch_row["task_id"], dispatch_id),
                )

            return _deserialize_worker(self._get_worker_row(conn, final_worker_id))


    def start_dispatch_and_worker(
        self,
        task_id: str,
        *,
        build_worker_kwargs: Callable[[dict[str, Any]], dict[str, Any]],
        retry_of: str | None = None,
        change_summary: str = "",
        dispatch_id: str | None = None,
        allow_supersede_created: bool = True,
        override_prior_worker: bool = False,
        spec_version: int | None = None,
        workspace_id: str | None = None,
        on_before_commit: Callable[[sqlite3.Connection, dict[str, Any], dict[str, Any]], None] | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Atomically create a dispatch and register its worker in one write transaction."""
        with self._connect(write=True) as conn:
            existing = None
            if dispatch_id is not None:
                self._outcome_coordinator()
                existing = conn.execute("SELECT * FROM dispatches WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
            if existing is not None:
                if (
                    existing["task_id"] != task_id
                    or (spec_version is not None and existing["spec_version"] != spec_version)
                    or (workspace_id is not None and existing["workspace_id"] != workspace_id)
                    or retry_of is not None or change_summary or override_prior_worker
                ):
                    raise ConflictError("Worker start options conflict with the existing dispatch binding")
                dispatch = self._hydrate_dispatch(conn, existing)
            else:
                dispatch = self.create_dispatch(
                    task_id=task_id,
                    retry_of=retry_of,
                    change_summary=change_summary,
                    dispatch_id=dispatch_id,
                    allow_supersede_created=allow_supersede_created,
                    override_prior_worker=override_prior_worker,
                    spec_version=spec_version,
                    workspace_id=workspace_id,
                )
            worker_kwargs = build_worker_kwargs(dispatch)
            worker = self.register_worker(dispatch["dispatch_id"], **worker_kwargs)
            dispatch = self._hydrate_dispatch(conn, self._get_dispatch_row(conn, dispatch["dispatch_id"]))
            if on_before_commit is not None:
                on_before_commit(conn, dispatch, worker)
            return dispatch, worker


    def get_worker(self, worker_or_dispatch_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            return _deserialize_worker(self._get_worker_row(conn, worker_or_dispatch_id))


    def list_workers(
        self, run_id: str | None = None, status: str | None = None
    ) -> list[dict[str, Any]]:
        if status is not None:
            _validate_enum(status, WORKER_STATUSES, "worker status")
        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM workers {where} ORDER BY rowid ASC",
                tuple(params),
            ).fetchall()
            return [_deserialize_worker(r) for r in rows]


    def list_workers_needing_refresh(self, run_id: str | None = None) -> list[dict[str, Any]]:
        """Return active workers, workers with pending termination, plus terminal workers with nonterminal dispatches."""
        clauses = [
            "(w.status IN ('starting', 'running', 'stalled') "
            "OR w.termination_pending = 1 "
            "OR d.status IN ('created', 'running', 'stalled'))"
        ]
        params: list[Any] = []
        if run_id is not None:
            clauses.append("w.run_id = ?")
            params.append(run_id)
        where = " AND ".join(clauses)
        with self._connect(write=False) as conn:
            rows = conn.execute(
                "SELECT w.* FROM workers w "
                "JOIN dispatches d ON d.dispatch_id = w.dispatch_id "
                f"WHERE {where} ORDER BY w.rowid ASC",
                tuple(params),
            ).fetchall()
            return [_deserialize_worker(r) for r in rows]


    def record_supervisor_pid(
        self, worker_or_dispatch_id: str, supervisor_pid: int
    ) -> dict[str, Any]:
        """Persist supervisor_pid if not already recorded (race-safe COALESCE)."""
        if (
            not isinstance(supervisor_pid, int)
            or isinstance(supervisor_pid, bool)
            or supervisor_pid <= 0
        ):
            raise ValidationError("supervisor_pid must be a positive integer")
        with self._connect(write=True) as conn:
            row = self._get_worker_row(conn, worker_or_dispatch_id)
            actual_worker_id = row["worker_id"]
            conn.execute(
                "UPDATE workers SET supervisor_pid = COALESCE(supervisor_pid, ?) "
                "WHERE worker_id = ?",
                (supervisor_pid, actual_worker_id),
            )
            return _deserialize_worker(self._get_worker_row(conn, actual_worker_id))


    def update_worker(
        self,
        worker_id: str,
        *,
        allowed_from: tuple[str, ...] | None = None,
        **fields: Any,
    ) -> dict[str, Any]:
        unknown = set(fields.keys()) - _ALLOWED_WORKER_UPDATE_FIELDS
        if unknown:
            raise ValidationError(
                f"Unsupported worker update field(s): {', '.join(sorted(unknown))}"
            )
        if "status" in fields:
            _validate_enum(fields["status"], WORKER_STATUSES, "worker status")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            row = self._get_worker_row(conn, worker_id)
            actual_worker_id = row["worker_id"]

            if not fields:
                return _deserialize_worker(row)

            current_status = row["status"]
            if allowed_from is not None and current_status not in allowed_from:
                raise ConflictError(
                    f"Worker {actual_worker_id!r} cannot be updated in status {current_status!r}",
                    details={
                        "worker_id": actual_worker_id,
                        "status": current_status,
                        "allowed_from": list(allowed_from),
                    },
                )
            if "status" in fields:
                target_status = fields["status"]
                allowed_targets = _LEGAL_WORKER_TRANSITIONS.get(current_status, frozenset())
                if target_status not in allowed_targets:
                    raise ConflictError(
                        f"Worker {actual_worker_id!r} cannot transition from {current_status!r} to {target_status!r}",
                        details={
                            "worker_id": actual_worker_id,
                            "from_status": current_status,
                            "to_status": target_status,
                        },
                    )

            updates: dict[str, Any] = dict(fields)
            if "stalled_alerted" in updates:
                updates["stalled_alerted"] = int(bool(updates["stalled_alerted"]))
            if "termination_pending" in updates:
                updates["termination_pending"] = int(bool(updates["termination_pending"]))
            if (
                updates.get("status") == "running"
                and "started_at" not in updates
                and row["started_at"] is None
            ):
                updates["started_at"] = now

            set_clause = ", ".join(f"{col} = ?" for col in updates)
            params = list(updates.values()) + [actual_worker_id, current_status]
            cur = conn.execute(
                f"UPDATE workers SET {set_clause} WHERE worker_id = ? AND status = ?",
                tuple(params),
            )
            if cur.rowcount != 1:
                raise ConflictError(
                    f"Worker {actual_worker_id!r} changed concurrently during update"
                )

            if updates.get("status") == "running":
                conn.execute(
                    "UPDATE dispatches SET status = 'running', "
                    "started_at = COALESCE(started_at, ?) "
                    "WHERE dispatch_id = ? AND status IN ('created', 'stalled')",
                    (dispatch_timestamp(), row["dispatch_id"]),
                )
                conn.execute(
                    "UPDATE tasks SET status = 'running', updated_at = ? "
                    "WHERE task_id = ? AND current_dispatch_id = ? "
                    "AND status IN ('dispatched', 'ready') "
                    "AND EXISTS ("
                    "  SELECT 1 FROM dispatches d "
                    "  WHERE d.dispatch_id = tasks.current_dispatch_id AND d.status = 'running'"
                    ")",
                    (now, row["task_id"], row["dispatch_id"]),
                )

            return _deserialize_worker(self._get_worker_row(conn, actual_worker_id))


    def claim_worker_running(
        self,
        worker_id: str,
        *,
        pid: int,
        pgid: int,
        supervisor_pid: int | None = None,
        started_at: str | None = None,
        last_log_size: int = 0,
        last_result_size: int = 0,
        process_start_token: str | None = None,
    ) -> tuple[bool, dict[str, Any]]:
        """Atomically transition a 'starting' worker to 'running'; returns (claimed, worker)."""
        now = started_at or dispatch_timestamp()
        with self._connect(write=True) as conn:
            row = self._get_worker_row(conn, worker_id)
            actual_worker_id = row["worker_id"]
            if row["status"] != "starting":
                return False, _deserialize_worker(row)
            disp_row = self._get_dispatch_row(conn, row["dispatch_id"])
            task_row = self._get_task_row(conn, row["task_id"])
            if (
                disp_row["status"] in TERMINAL_DISPATCH_STATUSES
                or task_row["current_dispatch_id"] != row["dispatch_id"]
            ):
                conn.execute(
                    "UPDATE workers SET status = 'stopped', ended_at = COALESCE(ended_at, ?), "
                    "termination_reason = COALESCE(termination_reason, 'dispatch_settled'), "
                    "supervisor_pid = COALESCE(supervisor_pid, ?), "
                    "termination_pending = 0 "
                    "WHERE worker_id = ? AND status = 'starting'",
                    (now, supervisor_pid, actual_worker_id),
                )
                return False, _deserialize_worker(self._get_worker_row(conn, actual_worker_id))
            if disp_row["launch_spec_json"] is not None:
                _, workspace = self._active_outcome_dispatch(conn, row["dispatch_id"])
                self._assert_workspace_identity(workspace)
                self._assert_outcome_launch_binding(conn, disp_row, workspace)
            cur = conn.execute(
                "UPDATE workers SET status = 'running', pid = ?, pgid = ?, "
                "supervisor_pid = COALESCE(supervisor_pid, ?), "
                "started_at = COALESCE(started_at, ?), last_heartbeat_at = ?, "
                "last_log_size = ?, last_result_size = ?, "
                "process_start_token = COALESCE(?, process_start_token) "
                "WHERE worker_id = ? AND status = 'starting'",
                (
                    pid,
                    pgid,
                    supervisor_pid,
                    now,
                    now,
                    last_log_size,
                    last_result_size,
                    process_start_token,
                    actual_worker_id,
                ),
            )
            claimed = cur.rowcount == 1
            if claimed:
                conn.execute(
                    "UPDATE dispatches SET status = 'running', "
                    "started_at = COALESCE(started_at, ?) "
                    "WHERE dispatch_id = ? AND status = 'created'",
                    (now, row["dispatch_id"]),
                )
                conn.execute(
                    "UPDATE tasks SET status = 'running', updated_at = ? "
                    "WHERE task_id = ? AND current_dispatch_id = ? AND status IN ('dispatched', 'ready')",
                    (now, row["task_id"], row["dispatch_id"]),
                )
            return claimed, _deserialize_worker(self._get_worker_row(conn, actual_worker_id))


    def claim_worker_stall(self, worker_id: str) -> tuple[bool, dict[str, Any]]:
        """Atomically mark a running worker stalled once; returns (newly_alerted, worker)."""
        with self._connect(write=True) as conn:
            row = self._get_worker_row(conn, worker_id)
            actual_worker_id = row["worker_id"]
            disp_row = self._get_dispatch_row(conn, row["dispatch_id"])
            if disp_row["status"] in TERMINAL_DISPATCH_STATUSES:
                return False, _deserialize_worker(row)
            cur = conn.execute(
                "UPDATE workers SET status = 'stalled', stalled_alerted = 1 "
                "WHERE worker_id = ? AND status IN ('running', 'stalled') AND stalled_alerted = 0",
                (actual_worker_id,),
            )
            claimed = cur.rowcount == 1
            if claimed:
                conn.execute(
                    "UPDATE dispatches SET status = 'stalled' "
                    "WHERE dispatch_id = ? AND status = 'running'",
                    (row["dispatch_id"],),
                )
            return claimed, _deserialize_worker(self._get_worker_row(conn, actual_worker_id))


    def claim_worker_terminal(
        self,
        worker_or_dispatch_id: str,
        status: str,
        *,
        exit_code: int | None = None,
        ended_at: str | None = None,
        termination_reason: str | None = None,
        last_log_size: int | None = None,
        last_result_size: int | None = None,
        allowed_from: tuple[str, ...] = ACTIVE_WORKER_STATUSES,
        termination_pending: bool | None = None,
        exit_confirmed_at: str | None = None,
    ) -> tuple[bool, dict[str, Any]]:
        """Atomically claim a terminal transition for a worker; returns (claimed, worker)."""
        _validate_enum(status, TERMINAL_WORKER_STATUSES, "terminal worker status")
        if not allowed_from:
            raise ValidationError("allowed_from must be non-empty")
        now = ended_at or utc_now_iso()
        with self._connect(write=True) as conn:
            row = self._get_worker_row(conn, worker_or_dispatch_id)
            actual_worker_id = row["worker_id"]
            if row["status"] not in allowed_from:
                return False, _deserialize_worker(row)

            term_pending_val = int(bool(termination_pending)) if termination_pending is not None else 0
            eff_exit_confirmed = exit_confirmed_at
            if eff_exit_confirmed is None and not term_pending_val:
                if status == "exited" and termination_reason == "spawn_failed":
                    eff_exit_confirmed = now
                elif status == "exited" and termination_reason == "normal_exit":
                    if row["host"] != "local":
                        if (
                            isinstance(exit_code, int)
                            and not isinstance(exit_code, bool)
                            and 0 <= exit_code < 128
                            and exit_code != 124
                        ):
                            eff_exit_confirmed = now
                    elif row["pid"] is None and row["pgid"] is None:
                        eff_exit_confirmed = now

            assignments = [
                "status = ?",
                "ended_at = COALESCE(ended_at, ?)",
                "termination_pending = ?",
            ]
            params: list[Any] = [status, now, term_pending_val]
            if eff_exit_confirmed is not None:
                assignments.append("exit_confirmed_at = COALESCE(exit_confirmed_at, ?)")
                params.append(eff_exit_confirmed)
            if exit_code is not None:
                assignments.append("exit_code = ?")
                params.append(exit_code)
            if termination_reason is not None:
                assignments.append("termination_reason = COALESCE(termination_reason, ?)")
                params.append(termination_reason)
            if last_log_size is not None:
                assignments.append("last_log_size = ?")
                params.append(last_log_size)
            if last_result_size is not None:
                assignments.append("last_result_size = ?")
                params.append(last_result_size)

            placeholders = ",".join("?" for _ in allowed_from)
            params.append(actual_worker_id)
            params.extend(allowed_from)
            cur = conn.execute(
                f"UPDATE workers SET {', '.join(assignments)} "
                f"WHERE worker_id = ? AND status IN ({placeholders})",
                tuple(params),
            )
            claimed = cur.rowcount == 1
            return claimed, _deserialize_worker(self._get_worker_row(conn, actual_worker_id))


    def settle_worker_and_dispatch(
        self,
        worker_or_dispatch_id: str,
        worker_status: str,
        *,
        allowed_from: tuple[str, ...] = ACTIVE_WORKER_STATUSES,
        exit_code: int | None = None,
        ended_at: str | None = None,
        termination_reason: str | None = None,
        last_log_size: int | None = None,
        last_result_size: int | None = None,
        last_failure: str | None = None,
        termination_pending: bool | None = None,
        exit_confirmed_at: str | None = None,
        message_builder: Callable[
            [dict[str, Any], dict[str, Any], bool], dict[str, Any] | None
        ]
        | None = None,
    ) -> dict[str, Any]:
        """Atomically record worker exit and preserve the attempt for independent settlement."""
        now = ended_at or utc_now_iso()
        with self._connect(write=True) as conn:
            claimed_worker, worker = self.claim_worker_terminal(
                worker_or_dispatch_id,
                worker_status,
                exit_code=exit_code,
                ended_at=now,
                termination_reason=termination_reason,
                last_log_size=last_log_size,
                last_result_size=last_result_size,
                allowed_from=allowed_from,
                termination_pending=termination_pending,
                exit_confirmed_at=exit_confirmed_at,
            )
            dispatch_id = worker["dispatch_id"]
            has_rcpt = self.has_receipt(dispatch_id)
            if not claimed_worker:
                return {
                    "claimed_worker": False,
                    "has_receipt": has_rcpt,
                    "worker": worker,
                    "dispatch": self.get_dispatch(dispatch_id),
                    "message": None,
                }

            self.mark_outcome_worker_ended(dispatch_id, now, last_failure=last_failure)
            dispatch = self.get_dispatch(dispatch_id)

            message: dict[str, Any] | None = None
            if message_builder is not None:
                msg_kwargs = message_builder(worker, dispatch, has_rcpt)
                if msg_kwargs is not None:
                    message = self._send_message_conn(conn, worker["run_id"], **msg_kwargs)

            return {
                "claimed_worker": True,
                "has_receipt": has_rcpt,
                "worker": worker,
                "dispatch": dispatch,
                "message": message,
            }


    def confirm_worker_exit(
        self,
        worker_or_dispatch_id: str,
        *,
        confirmed_at: str | None = None,
        clear_termination_pending: bool = True,
        mark_exit_confirmed: bool = True,
    ) -> dict[str, Any]:
        """Atomically clear termination_pending and/or record exit_confirmed_at on a terminal worker."""
        now = confirmed_at or utc_now_iso()
        with self._connect(write=True) as conn:
            row = self._get_worker_row(conn, worker_or_dispatch_id)
            actual_worker_id = row["worker_id"]
            if row["status"] in _ACTIVE_WORKER_STATUSES:
                return _deserialize_worker(row)
            assignments: list[str] = []
            params: list[Any] = []
            if clear_termination_pending:
                assignments.append("termination_pending = 0")
            if mark_exit_confirmed:
                assignments.append("exit_confirmed_at = COALESCE(exit_confirmed_at, ?)")
                params.append(now)
            if assignments:
                params.append(actual_worker_id)
                conn.execute(
                    f"UPDATE workers SET {', '.join(assignments)} WHERE worker_id = ?",
                    tuple(params),
                )
            return _deserialize_worker(self._get_worker_row(conn, actual_worker_id))


    def release_worker(
        self,
        worker_or_dispatch_id: str,
        *,
        mark_exit_confirmed: bool = False,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            row = self._get_worker_row(conn, worker_or_dispatch_id)
            dispatch = self._get_dispatch_row(conn, row["dispatch_id"])
            if dispatch["status"] != "completed":
                self._outcome_coordinator()
                if not conn.execute(
                    "SELECT 1 FROM outcome_settlements WHERE dispatch_id = ? AND decision = 'rejected'",
                    (dispatch["dispatch_id"],),
                ).fetchone():
                    raise ConflictError("Release workspace claims through dispatch finish or after rejection")
                self._require_outcome_worker_exit(row)
            if row["status"] in _ACTIVE_WORKER_STATUSES or bool(row["termination_pending"]):
                raise ConflictError(
                    f"Cannot release active or terminating worker {row['worker_id']!r} "
                    f"(status={row['status']!r}, termination_pending={bool(row['termination_pending'])})",
                    details={
                        "worker_id": row["worker_id"],
                        "status": row["status"],
                        "termination_pending": bool(row["termination_pending"]),
                    },
                )
            if mark_exit_confirmed:
                conn.execute(
                    "UPDATE workers SET status = 'released', released_at = COALESCE(released_at, ?), "
                    "ended_at = COALESCE(ended_at, ?), exit_confirmed_at = COALESCE(exit_confirmed_at, ?) "
                    "WHERE worker_id = ?",
                    (now, now, now, row["worker_id"]),
                )
            else:
                conn.execute(
                    "UPDATE workers SET status = 'released', released_at = COALESCE(released_at, ?), "
                    "ended_at = COALESCE(ended_at, ?) WHERE worker_id = ?",
                    (now, now, row["worker_id"]),
                )
            return _deserialize_worker(self._get_worker_row(conn, row["worker_id"]))


    def record_receipt(
        self,
        dispatch_id: str,
        outcome: str,
        summary: str,
        *,
        files_changed: list[str] | None = None,
        remaining_work: str = "",
        launch_token: str | None = None,
    ) -> dict[str, Any]:
        _validate_enum(outcome, RECEIPT_OUTCOMES, "receipt outcome")
        summary_clean = _require_non_empty_str(summary, "summary")
        files_list = _validate_str_list(files_changed, "files_changed")
        if not isinstance(remaining_work, str):
            raise ValidationError("remaining_work must be a string")
        token_clean: str | None = None
        if launch_token is not None:
            token_clean = _require_non_empty_str(launch_token, "launch_token")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            dispatch_row = self._get_dispatch_row(conn, dispatch_id)
            task_id = dispatch_row["task_id"]
            run_id = dispatch_row["run_id"]
            self._active_outcome_dispatch(conn, dispatch_id, launch_token=token_clean, authenticate_worker=True)
            if conn.execute(
                "SELECT 1 FROM receipts WHERE dispatch_id = ?", (dispatch_id,)
            ).fetchone():
                raise ConflictError("Receipt already recorded for dispatch")

            worker_row = conn.execute(
                "SELECT worker_id, host, status, termination_reason "
                "FROM workers WHERE dispatch_id = ?",
                (dispatch_id,),
            ).fetchone()

            if worker_row is not None and worker_row["status"] in (
                "stopped",
                "timed_out",
                "abandoned",
            ):
                raise ConflictError(
                    f"Cannot record receipt for {worker_row['status']} worker {worker_row['worker_id']!r}",
                    details={
                        "worker_id": worker_row["worker_id"],
                        "status": worker_row["status"],
                    },
                )

            receipt_id = f"rcpt-{dispatch_id}"
            try:
                conn.execute(
                    "INSERT INTO receipts "
                    "(receipt_id, dispatch_id, task_id, run_id, outcome, summary, "
                    "files_changed_json, remaining_work, verification_status, created_at, launch_token_sha) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'unverified', ?, ?)",
                    (
                        receipt_id,
                        dispatch_id,
                        task_id,
                        run_id,
                        outcome,
                        summary_clean,
                        json.dumps(files_list),
                        remaining_work,
                        now,
                        _outcome_digest(token_clean),
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError("Receipt already recorded for dispatch") from exc

            return {
                "receipt": _deserialize_receipt(self._get_receipt_row(conn, dispatch_id)),
                "unblocked_tasks": [],
                "message": None,
            }


    def get_receipt(self, dispatch_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            return _deserialize_receipt(self._get_receipt_row(conn, dispatch_id))


    def list_receipts(
        self, run_id: str | None = None, task_id: str | None = None
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM receipts {where} ORDER BY created_at ASC, rowid ASC",
                tuple(params),
            ).fetchall()
            return [_deserialize_receipt(r) for r in rows]


    def has_receipt(self, dispatch_id: str) -> bool:
        with self._connect(write=False) as conn:
            row = conn.execute(
                "SELECT 1 FROM receipts WHERE dispatch_id = ? LIMIT 1",
                (dispatch_id,),
            ).fetchone()
            return row is not None

