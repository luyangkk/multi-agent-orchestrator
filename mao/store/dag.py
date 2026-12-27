"""Runs, tasks, DAG dependencies, failure ledger, and quota pools."""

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
    _db_datetime,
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


class DagMixin:
    """Run, task, DAG, failure-ledger, and quota-pool persistence."""

    _POOL_QUERY = (
        "SELECT p.*, COALESCE((SELECT SUM(r.units) FROM pool_reservations r "
        "WHERE r.pool_id = p.pool_id AND r.released_at IS NULL), 0) AS active_units "
        ", COALESCE(policy.scarcity, 'low') AS scarcity, "
        "COALESCE(policy.reserve_floor, 0) AS reserve_floor, policy.account_plan "
        "FROM quota_pools p LEFT JOIN pool_policies policy ON policy.pool_id = p.pool_id"
    )

    def _hydrate_task(self, conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        return self._hydrate_tasks_conn(conn, [row])[0]


    def _hydrate_tasks_conn(
        self, conn: sqlite3.Connection, rows: list[sqlite3.Row]
    ) -> list[dict[str, Any]]:
        if not rows:
            return []
        task_ids = [str(r["task_id"]) for r in rows]
        deps_by_task: dict[str, list[str]] = {tid: [] for tid in task_ids}
        dependents_by_task: dict[str, list[str]] = {tid: [] for tid in task_ids}
        gates_by_task: dict[str, list[str]] = {tid: [] for tid in task_ids}
        latest_receipt_by_task: dict[str, sqlite3.Row] = {}
        latest_receipt_key: dict[str, tuple[int, int]] = {}
        curr_disp_ids = list({
            str(r["current_dispatch_id"]) for r in rows if r["current_dispatch_id"] is not None
        })
        progress_by_disp: dict[str, tuple[Any, Any]] = {}

        for start in range(0, len(task_ids), _SQLITE_IN_CHUNK):
            chunk = task_ids[start : start + _SQLITE_IN_CHUNK]
            ph = ",".join("?" for _ in chunk)
            tup = tuple(chunk)
            for r in conn.execute(
                f"SELECT task_id, depends_on_task_id FROM task_dependencies "
                f"WHERE task_id IN ({ph}) ORDER BY depends_on_task_id ASC",
                tup,
            ).fetchall():
                deps_by_task[str(r["task_id"])].append(r["depends_on_task_id"])
            for r in conn.execute(
                f"SELECT depends_on_task_id, task_id FROM task_dependencies "
                f"WHERE depends_on_task_id IN ({ph}) ORDER BY task_id ASC",
                tup,
            ).fetchall():
                dependents_by_task[str(r["depends_on_task_id"])].append(r["task_id"])
            for r in conn.execute(
                f"SELECT task_id, gate_id FROM gates "
                f"WHERE task_id IN ({ph}) AND status = 'open' ORDER BY created_at ASC, gate_id ASC",
                tup,
            ).fetchall():
                gates_by_task[str(r["task_id"])].append(r["gate_id"])
            for r in conn.execute(
                f"SELECT r.*, d.attempt AS _d_attempt, r.rowid AS _r_rowid FROM receipts r "
                f"JOIN dispatches d ON d.dispatch_id = r.dispatch_id "
                f"WHERE r.task_id IN ({ph})",
                tup,
            ).fetchall():
                tid = str(r["task_id"])
                key = (int(r["_d_attempt"]), int(r["_r_rowid"]))
                if tid not in latest_receipt_key or key > latest_receipt_key[tid]:
                    latest_receipt_key[tid] = key
                    latest_receipt_by_task[tid] = r

        for start in range(0, len(curr_disp_ids), _SQLITE_IN_CHUNK):
            chunk = curr_disp_ids[start : start + _SQLITE_IN_CHUNK]
            ph = ",".join("?" for _ in chunk)
            for r in conn.execute(
                f"SELECT dispatch_id, progress_note, progress_updated_at FROM dispatches "
                f"WHERE dispatch_id IN ({ph})",
                tuple(chunk),
            ).fetchall():
                progress_by_disp[str(r["dispatch_id"])] = (
                    r["progress_note"],
                    r["progress_updated_at"],
                )

        hydrated: list[dict[str, Any]] = []
        for row in rows:
            task_id = str(row["task_id"])
            curr_id = row["current_dispatch_id"]
            progress_note, progress_updated_at = (
                progress_by_disp.get(str(curr_id), (None, None))
                if curr_id is not None
                else (None, None)
            )
            receipt_row = latest_receipt_by_task.get(task_id)
            hydrated.append(
                {
                    "task_id": task_id,
                    "run_id": row["run_id"],
                    "slug": row["slug"],
                    "title": row["title"],
                    "brief_path": row["brief_path"],
                    "task_dir": row["task_dir"],
                    "result_file": row["result_file"],
                    "status": row["status"],
                    "pre_block_status": row["pre_block_status"],
                    "current_dispatch_id": curr_id,
                    "progress_note": progress_note,
                    "progress_updated_at": progress_updated_at,
                    "verification_status": row["verification_status"],
                    "verification_notes": row["verification_notes"],
                    "created_at": row["created_at"],
                    "updated_at": row["updated_at"],
                    "depends_on": deps_by_task[task_id],
                    "dependents": dependents_by_task[task_id],
                    "open_gate_ids": gates_by_task[task_id],
                    "latest_receipt": _deserialize_receipt(receipt_row) if receipt_row else None,
                }
            )
        return hydrated


    def _check_cycle_from(
        self, conn: sqlite3.Connection, task_id: str, depends_on_task_id: str
    ) -> None:
        """Raise CycleError if adding (task_id depends on depends_on_task_id) creates a cycle."""
        if task_id == depends_on_task_id:
            raise CycleError(
                f"Task {task_id!r} cannot depend on itself",
                details={"cycle": [task_id, task_id]},
            )
        # Load all dependency edges for the task's run in one query.
        adj: dict[str, list[str]] = {}
        for dep_row in conn.execute(
            "SELECT td.task_id, td.depends_on_task_id "
            "FROM task_dependencies td "
            "JOIN tasks t ON t.task_id = td.task_id "
            "WHERE t.run_id = (SELECT run_id FROM tasks WHERE task_id = ?)",
            (task_id,),
        ).fetchall():
            adj.setdefault(dep_row["task_id"], []).append(dep_row["depends_on_task_id"])
        # DFS following depends_on edges starting from depends_on_task_id;
        # if task_id is reachable, adding task_id -> depends_on_task_id closes a cycle.
        visited: set[str] = set()
        stack: list[tuple[str, list[str]]] = [
            (depends_on_task_id, [task_id, depends_on_task_id])
        ]
        while stack:
            current, path = stack.pop()
            if current in visited:
                continue
            visited.add(current)
            for nxt in adj.get(current, ()):
                if nxt == task_id:
                    raise CycleError(
                        f"Adding dependency {task_id!r} -> {depends_on_task_id!r} creates a cycle",
                        details={"cycle": path + [task_id]},
                    )
                if nxt not in visited:
                    stack.append((nxt, path + [nxt]))


    def _unmet_dependencies(self, conn: sqlite3.Connection, task_id: str) -> list[str]:
        rows = conn.execute(
            "SELECT td.depends_on_task_id "
            "FROM task_dependencies td "
            "JOIN tasks dep ON dep.task_id = td.depends_on_task_id "
            "LEFT JOIN dispatches d ON d.dispatch_id = dep.current_dispatch_id "
            "LEFT JOIN outcomes o ON o.dispatch_id = d.dispatch_id "
            "WHERE td.task_id = ? AND (dep.status != 'completed' OR dep.verification_status != 'verified' "
            "OR d.status IS NOT 'completed' OR o.state IS NOT 'sealed' OR o.seal IS NULL) "
            "ORDER BY td.depends_on_task_id ASC",
            (task_id,),
        ).fetchall()
        return [r["depends_on_task_id"] for r in rows]


    def _upstream_dispatch_snapshot_conn(
        self, conn: sqlite3.Connection, task_id: str
    ) -> dict[str, str | None]:
        """Return sorted {depends_on_task_id: current_dispatch_id} snapshot for direct dependencies."""
        rows = conn.execute(
            "SELECT td.depends_on_task_id, dep.current_dispatch_id "
            "FROM task_dependencies td "
            "JOIN tasks dep ON dep.task_id = td.depends_on_task_id "
            "WHERE td.task_id = ? "
            "ORDER BY td.depends_on_task_id ASC",
            (task_id,),
        ).fetchall()
        return {str(r["depends_on_task_id"]): r["current_dispatch_id"] for r in rows}


    def _current_dispatch_awaiting_settlement_conn(
        self, conn: sqlite3.Connection, task_row: sqlite3.Row
    ) -> sqlite3.Row | None:
        """Return the current attempt while it is active or eligible for acceptance."""
        curr_disp_id = task_row["current_dispatch_id"]
        if curr_disp_id is None:
            return None
        disp_row = conn.execute(
            "SELECT dispatch_id, task_id, status FROM dispatches WHERE dispatch_id = ?",
            (curr_disp_id,),
        ).fetchone()
        if disp_row is None:
            return None
        worker_row = conn.execute(
            "SELECT worker_id, host, status, termination_reason FROM workers WHERE dispatch_id = ?",
            (curr_disp_id,),
        ).fetchone()
        if worker_row is not None and worker_row["status"] in (
            "stopped",
            "timed_out",
            "abandoned",
        ):
            return None
        if disp_row["status"] in ("created", "running", "stalled", "unverified"):
            return disp_row
        return None


    def _open_gate_ids(
        self, conn: sqlite3.Connection, task_id: str, *, exclude_effects_for: str | None = None,
    ) -> list[str]:
        rows = conn.execute(
            "SELECT gate_id FROM gates WHERE task_id = ? AND status = 'open' "
            "AND NOT EXISTS (SELECT 1 FROM effect_intents WHERE dispatch_id = ? "
            "AND json_extract(intent_json, '$.gate_id') = gates.gate_id) "
            "ORDER BY created_at ASC, gate_id ASC",
            (task_id, exclude_effects_for),
        ).fetchall()
        return [r["gate_id"] for r in rows]


    def _downstream_dependents_conn(self, conn: sqlite3.Connection, task_id: str) -> list[str]:
        """Return all direct and transitive downstream dependent task IDs in deterministic BFS order."""
        rev_adj: dict[str, list[str]] = {}
        for r in conn.execute(
            "SELECT td.depends_on_task_id, td.task_id "
            "FROM task_dependencies td "
            "JOIN tasks t ON t.task_id = td.task_id "
            "WHERE t.run_id = (SELECT run_id FROM tasks WHERE task_id = ?) "
            "ORDER BY td.depends_on_task_id ASC, td.task_id ASC",
            (task_id,),
        ).fetchall():
            rev_adj.setdefault(r["depends_on_task_id"], []).append(r["task_id"])
        visited: set[str] = set()
        order: list[str] = []
        queue: deque[str] = deque([task_id])
        while queue:
            curr = queue.popleft()
            for dep_id in rev_adj.get(curr, ()):
                if dep_id not in visited:
                    visited.add(dep_id)
                    order.append(dep_id)
                    queue.append(dep_id)
        return order


    def _recompute_readiness_conn(self, conn: sqlite3.Connection, run_id: str) -> list[str]:
        self._get_run_row(conn, run_id)
        pending_rows = conn.execute(
            "SELECT task_id FROM tasks WHERE run_id = ? AND status = 'pending' "
            "ORDER BY created_at ASC, rowid ASC",
            (run_id,),
        ).fetchall()
        promoted: list[str] = []
        now = utc_now_iso()
        for row in pending_rows:
            tid = row["task_id"]
            if self._open_gate_ids(conn, tid):
                continue
            if self._unmet_dependencies(conn, tid):
                continue
            conn.execute(
                "UPDATE tasks SET status = 'ready', updated_at = ? WHERE task_id = ?",
                (now, tid),
            )
            promoted.append(tid)
        return promoted


    @staticmethod
    def _insert_failure_conn(
        conn: sqlite3.Connection, dispatch_id: str | None, failure_class: str,
        source: str, reason: str,
    ) -> dict[str, Any]:
        created_at = utc_now_iso()
        cur = conn.execute(
            "INSERT INTO failure_ledger (dispatch_id, failure_class, source, reason, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (dispatch_id, failure_class, source, reason, created_at),
        )
        return {
            "entry_id": cur.lastrowid, "dispatch_id": dispatch_id, "failure_class": failure_class,
            "source": source, "reason": reason, "created_at": created_at,
        }


    def _record_settlement_failure_conn(
        self, conn: sqlite3.Connection, dispatch_id: str, status: str, message: str | None,
    ) -> None:
        if status not in ("failed", "unverified", "circuit_broken"):
            return
        worker = conn.execute(
            "SELECT termination_reason, log_file FROM workers WHERE dispatch_id = ? "
            "ORDER BY rowid DESC LIMIT 1",
            (dispatch_id,),
        ).fetchone()
        signal = classify_failure(
            message or "",
            termination_reason=worker["termination_reason"] if worker else None,
            missing_receipt=status == "unverified",
            log_file=worker["log_file"] if worker else None,
        )
        if signal:
            self._insert_failure_conn(conn, dispatch_id, signal[0], "settlement", signal[1])


    def record_failure(
        self, failure_class: str, reason: str, *, dispatch_id: str | None = None
    ) -> dict[str, Any]:
        _validate_enum(failure_class, FAILURE_CLASSES, "failure class")
        reason = _require_non_empty_str(reason, "reason")
        with self._connect(write=True) as conn:
            if dispatch_id is not None:
                self._get_dispatch_row(conn, dispatch_id)
                self._outcome_coordinator()
            return self._insert_failure_conn(conn, dispatch_id, failure_class, "manual", reason)


    def list_failures(
        self, *, failure_class: str | None = None, dispatch_id: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        _require_positive_int(limit, "limit")
        clauses = []
        params = []
        if failure_class is not None:
            _validate_enum(failure_class, FAILURE_CLASSES, "failure class")
            clauses.append("failure_class = ?")
            params.append(failure_class)
        if dispatch_id is not None:
            clauses.append("dispatch_id = ?")
            params.append(dispatch_id)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self._connect() as conn:
            return [dict(row) for row in conn.execute(
                f"SELECT * FROM failure_ledger{where} ORDER BY entry_id DESC LIMIT ?",
                (*params, limit),
            )]


    def _get_pool_conn(self, conn: sqlite3.Connection, pool_id: str) -> dict[str, Any]:
        row = conn.execute(self._POOL_QUERY + " WHERE p.pool_id = ?", (pool_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"Quota pool {pool_id!r} not found")
        return dict(row)


    def create_pool(
        self, pool_id: str, max_lanes: int, *, per_wave_cap: int | None = None,
        scarcity: str = "low", reserve_floor: int = 0,
    ) -> dict[str, Any]:
        pool_id = validate_safe_id(pool_id, "pool_id")
        _require_positive_int(max_lanes, "max_lanes")
        if per_wave_cap is not None:
            _require_positive_int(per_wave_cap, "per_wave_cap")
        validate_pool_policy(scarcity, reserve_floor, per_wave_cap)
        with self._connect(write=True) as conn:
            try:
                conn.execute(
                    "INSERT INTO quota_pools (pool_id, max_lanes, per_wave_cap) VALUES (?, ?, ?)",
                    (pool_id, max_lanes, per_wave_cap),
                )
                conn.execute(
                    "INSERT INTO pool_policies (pool_id, scarcity, reserve_floor) VALUES (?, ?, ?)",
                    (pool_id, scarcity, reserve_floor),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(f"Quota pool {pool_id!r} already exists") from exc
            return self._get_pool_conn(conn, pool_id)


    def list_pools(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            return [dict(row) for row in conn.execute(self._POOL_QUERY + " ORDER BY p.pool_id")]


    def get_pool(self, pool_id: str) -> dict[str, Any]:
        with self._connect() as conn:
            return self._get_pool_conn(conn, validate_safe_id(pool_id, "pool_id"))


    def cooldown_pool(self, pool_id: str, seconds: int) -> dict[str, Any]:
        pool_id = validate_safe_id(pool_id, "pool_id")
        if type(seconds) is not int or seconds < 0:
            raise ValidationError("seconds must be a non-negative integer")
        with self._connect(write=True) as conn:
            until = None
            if seconds:
                try:
                    until = (_db_datetime().now(timezone.utc) + timedelta(seconds=seconds)).isoformat()
                except OverflowError as exc:
                    raise ValidationError("Cooldown exceeds timestamp range") from exc
            conn.execute("UPDATE quota_pools SET cooldown_until = ? WHERE pool_id = ?", (until, pool_id))
            return self._get_pool_conn(conn, pool_id)


    def reserve_pool(
        self, pool_id: str, plan_id: str, *, units: int = 1, wave_id: str = "default",
        adjudication: bool = False,
    ) -> dict[str, Any]:
        pool_id = validate_safe_id(pool_id, "pool_id")
        plan_id = validate_safe_id(plan_id, "plan_id")
        wave_id = validate_safe_id(wave_id, "wave_id")
        _require_positive_int(units, "units")
        if type(adjudication) is not bool:
            raise ValidationError("adjudication must be boolean")
        # BEGIN IMMEDIATE precedes all checks, including the idempotency lookup.
        with self._connect(write=True) as conn:
            pool = self._get_pool_conn(conn, pool_id)
            prior = conn.execute(
                "SELECT * FROM pool_reservations WHERE pool_id = ? AND plan_id = ?",
                (pool_id, plan_id),
            ).fetchone()
            if prior:
                if (prior["units"], prior["wave_id"]) != (units, wave_id):
                    raise ConflictError(
                        "Plan already reserved with different units or wave",
                        details={"pool_id": pool_id, "plan_id": plan_id},
                    )
                return dict(prior, replayed=True)

            until = pool["cooldown_until"]
            dt = _db_datetime()
            if until and dt.fromisoformat(until) > dt.now(timezone.utc):
                raise BlockedError(
                    f"Pool {pool_id!r} is cooling down until {until}",
                    details={**pool, "reason": "cooldown"},
                )
            if pool["active_units"] + units > pool["max_lanes"]:
                raise BlockedError(
                    f"Pool {pool_id!r} has insufficient free lanes",
                    details={**pool, "reason": "lane_limit", "requested_units": units},
                )
            if pool["per_wave_cap"] is not None:
                # Release returns lanes, but does not refund calls within a wave.
                used = conn.execute(
                    "SELECT COALESCE(SUM(units), 0) FROM pool_reservations "
                    "WHERE pool_id = ? AND wave_id = ?", (pool_id, wave_id),
                ).fetchone()[0]
                reason = wave_block(pool["per_wave_cap"], used, units, pool["reserve_floor"], adjudication)
                if reason:
                    raise BlockedError(
                        f"Pool {pool_id!r} has insufficient available units for wave {wave_id!r}",
                        details={**pool, "reason": reason, "wave_id": wave_id, "used": used},
                    )
            now = utc_now_iso()
            conn.execute(
                "INSERT INTO pool_reservations (pool_id, plan_id, wave_id, units, reserved_at) "
                "VALUES (?, ?, ?, ?, ?)", (pool_id, plan_id, wave_id, units, now),
            )
            return {
                "pool_id": pool_id, "plan_id": plan_id, "wave_id": wave_id, "units": units,
                "reserved_at": now, "released_at": None, "replayed": False,
            }


    def release_pool(self, pool_id: str, plan_id: str) -> dict[str, Any]:
        pool_id = validate_safe_id(pool_id, "pool_id")
        plan_id = validate_safe_id(plan_id, "plan_id")
        with self._connect(write=True) as conn:
            cur = conn.execute(
                "UPDATE pool_reservations SET released_at = ? "
                "WHERE pool_id = ? AND plan_id = ? AND released_at IS NULL",
                (utc_now_iso(), pool_id, plan_id),
            )
            row = conn.execute(
                "SELECT * FROM pool_reservations WHERE pool_id = ? AND plan_id = ?",
                (pool_id, plan_id),
            ).fetchone()
            if row is None:
                raise NotFoundError(f"No reservation for plan {plan_id!r} in pool {pool_id!r}")
            return dict(row, replayed=cur.rowcount == 0)


    def create_run(
        self,
        name: str,
        objective: str = "",
        run_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        name_clean = _require_non_empty_str(name, "name")
        if not isinstance(objective, str):
            raise ValidationError("objective must be a string")
        metadata_dict = _validate_dict(metadata, "metadata")
        explicit_id = validate_safe_id(run_id, "run_id") if run_id is not None else None

        now = utc_now_iso()
        date_compact = utc_today_str().replace("-", "")
        slug = _slugify(name_clean)

        with self._connect(write=True) as conn:
            if explicit_id is not None:
                exists = conn.execute(
                    "SELECT 1 FROM runs WHERE run_id = ?", (explicit_id,)
                ).fetchone()
                if exists is not None:
                    raise ConflictError(f"Run already exists: {explicit_id}")
                final_run_id = explicit_id
            else:
                final_run_id = ""
                for _ in range(32):
                    candidate = f"run-{date_compact}-{slug}-{secrets.token_hex(2)}"
                    exists = conn.execute(
                        "SELECT 1 FROM runs WHERE run_id = ?", (candidate,)
                    ).fetchone()
                    if exists is None:
                        final_run_id = candidate
                        break
                if not final_run_id:
                    final_run_id = f"run-{date_compact}-{slug}-{secrets.token_hex(4)}"

            try:
                conn.execute(
                    "INSERT INTO runs "
                    "(run_id, name, objective, status, metadata_json, created_at, updated_at) "
                    "VALUES (?, ?, ?, 'active', ?, ?, ?)",
                    (
                        final_run_id,
                        name_clean,
                        objective,
                        json.dumps(metadata_dict, sort_keys=True),
                        now,
                        now,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(f"Run already exists: {final_run_id}") from exc

            row = self._get_run_row(conn, final_run_id)
            return _deserialize_run(row)


    def get_run(self, run_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            return _deserialize_run(self._get_run_row(conn, run_id))


    def list_runs(self, status: str | None = None) -> list[dict[str, Any]]:
        if status is not None:
            _validate_enum(status, RUN_STATUSES, "run status")
        with self._connect(write=False) as conn:
            if status is not None:
                rows = conn.execute(
                    "SELECT * FROM runs WHERE status = ? ORDER BY created_at DESC, rowid DESC",
                    (status,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM runs ORDER BY created_at DESC, rowid DESC"
                ).fetchall()
            return [_deserialize_run(r) for r in rows]


    def show_run(self, run_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            run = _deserialize_run(self._get_run_row(conn, run_id))
            task_rows = conn.execute(
                "SELECT * FROM tasks WHERE run_id = ? ORDER BY created_at ASC, rowid ASC",
                (run_id,),
            ).fetchall()
            tasks = [self._hydrate_task(conn, r) for r in task_rows]

            task_counts: dict[str, int] = {s: 0 for s in TASK_STATUSES}
            for t in tasks:
                task_counts[t["status"]] = task_counts.get(t["status"], 0) + 1

            open_gates = conn.execute(
                "SELECT COUNT(*) AS cnt FROM gates WHERE run_id = ? AND status = 'open'",
                (run_id,),
            ).fetchone()["cnt"]
            active_workers = conn.execute(
                "SELECT COUNT(*) AS cnt FROM workers "
                "WHERE run_id = ? AND (status IN ('starting', 'running', 'stalled') OR termination_pending = 1)",
                (run_id,),
            ).fetchone()["cnt"]
            unacked_messages = conn.execute(
                "SELECT COUNT(*) AS cnt FROM messages WHERE run_id = ? AND acked_at IS NULL",
                (run_id,),
            ).fetchone()["cnt"]

            total_tasks = len(tasks)
            active_in_flight = (
                task_counts["ready"] + task_counts["dispatched"] + task_counts["running"]
            )
            if total_tasks == 0:
                convergence = "empty"
            elif active_in_flight == 0 and task_counts["pending"] == 0 and task_counts["blocked"] == 0:
                convergence = "all_done"
            elif active_in_flight == 0 and (task_counts["blocked"] > 0 or task_counts["pending"] > 0):
                convergence = "stuck_blocked"
            else:
                convergence = "active"
            all_succeeded = total_tasks > 0 and task_counts["completed"] == total_tasks

            run.update(
                {
                    "task_counts": task_counts,
                    "open_gates": int(open_gates),
                    "active_workers": int(active_workers),
                    "unacked_messages": int(unacked_messages),
                    "convergence": convergence,
                    "all_succeeded": all_succeeded,
                    "tasks": tasks,
                }
            )
            return run


    def stop_run(self, run_id: str) -> dict[str, Any]:
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            row = self._get_run_row(conn, run_id)
            if row["status"] == "completed":
                raise ConflictError(
                    f"Cannot stop completed run: {run_id}",
                    details={"run_id": run_id, "run_status": row["status"]},
                )
            conn.execute(
                "UPDATE runs SET status = 'stopped', updated_at = ? WHERE run_id = ?",
                (now, run_id),
            )
            return _deserialize_run(self._get_run_row(conn, run_id))


    def complete_run(self, run_id: str, *, force: bool = False) -> dict[str, Any]:
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            self._get_run_row(conn, run_id)
            active_workers = conn.execute(
                "SELECT COUNT(*) AS cnt FROM workers "
                "WHERE run_id = ? AND (status IN ('starting', 'running', 'stalled') OR termination_pending = 1)",
                (run_id,),
            ).fetchone()["cnt"]
            if active_workers > 0:
                raise ConflictError(
                    f"Cannot complete run {run_id!r} while {active_workers} active worker(s) exist; "
                    "stop or settle them first.",
                    details={"active_workers": int(active_workers)},
                )
            if conn.execute(
                "SELECT 1 FROM workspace_claims c JOIN dispatches d ON d.dispatch_id = c.dispatch_id "
                "WHERE d.run_id = ? AND c.state = 'active' LIMIT 1", (run_id,),
            ).fetchone():
                raise ConflictError("Cannot complete a run with an active workspace claim")
            if not force:
                unfinished = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM tasks "
                    "WHERE run_id = ? AND status NOT IN ('completed', 'failed')",
                    (run_id,),
                ).fetchone()["cnt"]
                if unfinished > 0:
                    raise ConflictError(
                        f"Cannot complete run {run_id!r} with {unfinished} unfinished task(s) "
                        "(pass force=True to override).",
                        details={"unfinished_tasks": int(unfinished)},
                    )
                open_gates = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM gates "
                    "WHERE run_id = ? AND status = 'open'",
                    (run_id,),
                ).fetchone()["cnt"]
                if open_gates > 0:
                    raise ConflictError(
                        f"Cannot complete run {run_id!r} with {open_gates} open gate(s) "
                        "(resolve them or pass force=True to override).",
                        details={"open_gates": int(open_gates)},
                    )
            conn.execute(
                "UPDATE runs SET status = 'completed', updated_at = ? WHERE run_id = ?",
                (now, run_id),
            )
            return _deserialize_run(self._get_run_row(conn, run_id))


    def resume_run(self, run_id: str) -> dict[str, Any]:
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            row = self._get_run_row(conn, run_id)
            if row["status"] == "completed":
                raise ConflictError(f"Cannot resume completed run: {run_id}")
            conn.execute(
                "UPDATE runs SET status = 'active', updated_at = ? WHERE run_id = ?",
                (now, run_id),
            )
            return _deserialize_run(self._get_run_row(conn, run_id))


    def create_task(
        self,
        run_id: str,
        slug: str,
        brief_path: str,
        *,
        title: str | None = None,
        task_dir: str | None = None,
        result_file: str | None = None,
        depends_on: list[str] | None = None,
        task_id: str | None = None,
        remote: bool = False,
    ) -> dict[str, Any]:
        slug_clean = validate_safe_id(slug, "slug")
        brief_clean = normalize_task_path(
            _require_non_empty_str(brief_path, "brief_path"), "brief_path", remote=remote
        )
        title_clean = slug_clean if title is None else _require_non_empty_str(title, "title")
        if task_dir is None or not str(task_dir).strip():
            resolved_task_dir = (
                str(PurePosixPath(brief_clean).parent)
                if remote or brief_clean.startswith("~")
                else str(Path(brief_clean).parent)
            )
        else:
            resolved_task_dir = normalize_task_path(str(task_dir), "task_dir", remote=remote)
        resolved_result_file = (
            normalize_task_path(str(result_file), "result_file", remote=remote)
            if result_file is not None and str(result_file).strip()
            else (None if result_file is None else str(result_file))
        )
        deps_raw = _validate_str_list(depends_on, "depends_on")
        deps = list(dict.fromkeys(deps_raw))

        final_task_id = (
            f"{run_id}-{slug_clean}"
            if task_id is None
            else validate_safe_id(task_id, "task_id")
        )

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            run_row = self._get_run_row(conn, run_id)
            if run_row["status"] != "active":
                raise ConflictError(
                    f"Cannot create task in {run_row['status']} run {run_id!r}",
                    details={"run_id": run_id, "run_status": run_row["status"]},
                )

            if conn.execute(
                "SELECT 1 FROM tasks WHERE task_id = ?", (final_task_id,)
            ).fetchone():
                raise ConflictError(f"Task already exists: {final_task_id}")
            if conn.execute(
                "SELECT 1 FROM tasks WHERE run_id = ? AND slug = ?",
                (run_id, slug_clean),
            ).fetchone():
                raise ConflictError(
                    f"Task with slug {slug_clean!r} already exists in run {run_id!r}"
                )

            for dep_id in deps:
                if dep_id == final_task_id:
                    raise CycleError(
                        f"Task {final_task_id!r} cannot depend on itself",
                        details={"cycle": [final_task_id, final_task_id]},
                    )
                dep_row = conn.execute(
                    "SELECT task_id, run_id, status FROM tasks WHERE task_id = ?",
                    (dep_id,),
                ).fetchone()
                if dep_row is None:
                    raise NotFoundError(f"Dependency task not found: {dep_id}")
                if dep_row["run_id"] != run_id:
                    raise ValidationError(
                        f"Dependency task {dep_id!r} belongs to run {dep_row['run_id']!r}, "
                        f"not {run_id!r}"
                    )
            initial_status = "pending" if deps else "ready"

            try:
                conn.execute(
                    "INSERT INTO tasks "
                    "(task_id, run_id, slug, title, brief_path, task_dir, result_file, "
                    "status, verification_status, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'unverified', ?, ?)",
                    (
                        final_task_id,
                        run_id,
                        slug_clean,
                        title_clean,
                        brief_clean,
                        resolved_task_dir,
                        resolved_result_file,
                        initial_status,
                        now,
                        now,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(f"Task conflict for {final_task_id!r}") from exc

            for dep_id in deps:
                self._check_cycle_from(conn, final_task_id, dep_id)
                conn.execute(
                    "INSERT OR IGNORE INTO task_dependencies (task_id, depends_on_task_id) "
                    "VALUES (?, ?)",
                    (final_task_id, dep_id),
                )

            if deps and not self._unmet_dependencies(conn, final_task_id):
                conn.execute("UPDATE tasks SET status = 'ready' WHERE task_id = ?", (final_task_id,))
            row = self._get_task_row(conn, final_task_id)
            return self._hydrate_task(conn, row)


    def add_dependency(self, task_id: str, depends_on_task_id: str) -> dict[str, Any]:
        with self._connect(write=True) as conn:
            task_row = self._get_task_row(conn, task_id)
            dep_row = self._get_task_row(conn, depends_on_task_id)
            if task_row["run_id"] != dep_row["run_id"]:
                raise ValidationError(
                    f"Tasks {task_id!r} and {depends_on_task_id!r} belong to different runs"
                )
            if task_row["status"] in ("dispatched", "running", "completed"):
                raise ConflictError(
                    f"Cannot add dependency to task {task_id!r} in status {task_row['status']!r}",
                    details={"task_id": task_id, "status": task_row["status"]},
                )
            active_worker = conn.execute(
                "SELECT worker_id, status, termination_pending FROM workers "
                "WHERE task_id = ? AND (status IN ('starting', 'running', 'stalled') OR termination_pending = 1) LIMIT 1",
                (task_id,),
            ).fetchone()
            if active_worker is not None:
                raise ConflictError(
                    f"Cannot add dependency to task {task_id!r} while worker "
                    f"{active_worker['worker_id']!r} is active or terminating "
                    f"(status={active_worker['status']!r}, termination_pending={bool(active_worker['termination_pending'])})",
                    details={
                        "task_id": task_id,
                        "worker_id": active_worker["worker_id"],
                        "worker_status": active_worker["status"],
                        "termination_pending": bool(active_worker["termination_pending"]),
                    },
                )
            open_dispatch = self._current_dispatch_awaiting_settlement_conn(conn, task_row)
            if open_dispatch is None:
                open_dispatch = conn.execute(
                    "SELECT dispatch_id, task_id, status FROM dispatches "
                    "WHERE task_id = ? AND status IN ('created', 'running', 'stalled') LIMIT 1",
                    (task_id,),
                ).fetchone()
            if open_dispatch is not None:
                raise ConflictError(
                    f"Cannot add dependency to task {task_id!r} while dispatch "
                    f"{open_dispatch['dispatch_id']!r} is {open_dispatch['status']!r} "
                    "(settle or reopen the task before modifying its dependencies).",
                    details={
                        "task_id": task_id,
                        "dispatch_id": open_dispatch["dispatch_id"],
                        "dispatch_status": open_dispatch["status"],
                    },
                )
            self._check_cycle_from(conn, task_id, depends_on_task_id)

            conn.execute(
                "INSERT OR IGNORE INTO task_dependencies (task_id, depends_on_task_id) "
                "VALUES (?, ?)",
                (task_id, depends_on_task_id),
            )
            if task_row["status"] == "ready" and self._unmet_dependencies(conn, task_id):
                conn.execute(
                    "UPDATE tasks SET status = 'pending', updated_at = ? WHERE task_id = ?",
                    (utc_now_iso(), task_id),
                )
            return self._hydrate_task(conn, self._get_task_row(conn, task_id))


    def revise_pending_task(
        self, task_id: str, *, brief_path: str, task_dir: str, result_file: str,
        depends_on: list[str],
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        brief = normalize_task_path(brief_path, "brief_path")
        directory = normalize_task_path(task_dir, "task_dir")
        result = normalize_task_path(result_file, "result_file")
        dependency_ids = list(dict.fromkeys(_validate_str_list(depends_on, "depends_on")))
        with self._connect(write=True) as conn:
            row = self._unstarted_workflow_task_conn(conn, task_id)
            if conn.execute("SELECT 1 FROM task_specs WHERE task_id = ? LIMIT 1", (task_id,)).fetchone():
                raise ConflictError("Prepared TaskSpecs are immutable; use a new node identity instead")
            for parent in dependency_ids:
                if self._get_task_row(conn, parent)["run_id"] != row["run_id"]:
                    raise ValidationError("Workflow dependencies must remain in the same run")
            conn.execute("DELETE FROM task_dependencies WHERE task_id = ?", (task_id,))
            for parent in dependency_ids:
                self._check_cycle_from(conn, task_id, parent)
                conn.execute("INSERT INTO task_dependencies(task_id, depends_on_task_id) VALUES (?, ?)",
                             (task_id, parent))
            conn.execute(
                "UPDATE tasks SET brief_path = ?, task_dir = ?, result_file = ?, status = 'pending', "
                "updated_at = ? WHERE task_id = ?", (brief, directory, result, utc_now_iso(), task_id),
            )
            self._recompute_readiness_conn(conn, row["run_id"])
            return self._hydrate_task(conn, self._get_task_row(conn, task_id))


    def _unstarted_workflow_task_conn(self, conn: sqlite3.Connection, task_id: str) -> sqlite3.Row:
        row = self._get_task_row(conn, task_id)
        if self._get_run_row(conn, row["run_id"])["status"] != "active":
            raise ConflictError("Cannot change tasks in an inactive workflow run")
        if row["status"] not in ("pending", "ready", "blocked"):
            raise ConflictError("Only unstarted workflow tasks can be changed")
        if conn.execute("SELECT 1 FROM dispatches WHERE task_id = ? LIMIT 1", (task_id,)).fetchone():
            raise ConflictError("A workflow task with dispatch history cannot be rewritten")
        if self._open_gate_ids(conn, task_id):
            raise ConflictError("Resolve task gates before changing its workflow plan")
        return row


    def retire_pending_task(self, task_id: str, *, reason: str) -> dict[str, Any]:
        self._outcome_coordinator()
        notes = _require_non_empty_str(reason, "reason")
        with self._connect(write=True) as conn:
            self._unstarted_workflow_task_conn(conn, task_id)
            conn.execute(
                "UPDATE tasks SET status = 'failed', verification_status = 'unverified', "
                "verification_notes = ?, pre_block_status = NULL, updated_at = ? WHERE task_id = ?",
                (notes, utc_now_iso(), task_id),
            )
            return self._hydrate_task(conn, self._get_task_row(conn, task_id))


    def get_task(self, task_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            return self._hydrate_task(conn, self._get_task_row(conn, task_id))


    def list_tasks(
        self, run_id: str | None = None, status: str | None = None
    ) -> list[dict[str, Any]]:
        if status is not None:
            _validate_enum(status, TASK_STATUSES, "task status")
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
                f"SELECT * FROM tasks {where} ORDER BY created_at ASC, rowid ASC",
                tuple(params),
            ).fetchall()
            return self._hydrate_tasks_conn(conn, rows)


    def ready_tasks(self, run_id: str | None = None) -> list[dict[str, Any]]:
        return self.list_tasks(run_id=run_id, status="ready")


    def get_dag(self, run_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            self._get_run_row(conn, run_id)
            task_rows = conn.execute(
                "SELECT * FROM tasks WHERE run_id = ? ORDER BY created_at ASC, task_id ASC",
                (run_id,),
            ).fetchall()
            nodes = self._hydrate_tasks_conn(conn, task_rows)
            node_ids = {n["task_id"] for n in nodes}

            edge_rows = conn.execute(
                "SELECT td.depends_on_task_id, td.task_id "
                "FROM task_dependencies td "
                "JOIN tasks t ON t.task_id = td.task_id "
                "WHERE t.run_id = ? "
                "ORDER BY td.depends_on_task_id ASC, td.task_id ASC",
                (run_id,),
            ).fetchall()
            edges: list[dict[str, str]] = []
            in_degree: dict[str, int] = {nid: 0 for nid in node_ids}
            adjacency: dict[str, list[str]] = {nid: [] for nid in node_ids}

            for er in edge_rows:
                src = er["depends_on_task_id"]
                dst = er["task_id"]
                edges.append({"from": src, "to": dst})
                if src in adjacency and dst in in_degree:
                    adjacency[src].append(dst)
                    in_degree[dst] += 1

            heap: list[str] = [nid for nid, deg in in_degree.items() if deg == 0]
            heapq.heapify(heap)
            topo: list[str] = []
            while heap:
                curr = heapq.heappop(heap)
                topo.append(curr)
                for nxt in adjacency[curr]:
                    in_degree[nxt] -= 1
                    if in_degree[nxt] == 0:
                        heapq.heappush(heap, nxt)

            if len(topo) != len(nodes):
                raise CycleError(f"Cycle detected in task DAG for run {run_id!r}")

            return {
                "run_id": run_id,
                "nodes": nodes,
                "edges": edges,
                "topological_order": topo,
            }


    def recompute_readiness(self, run_id: str) -> list[str]:
        with self._connect(write=True) as conn:
            return self._recompute_readiness_conn(conn, run_id)


    def reopen_task(
        self,
        task_id: str,
        *,
        notes: str = "",
        reopened_by: str = DEFAULT_COORDINATOR_RECIPIENT,
        cascade: bool = False,
    ) -> dict[str, Any]:
        """Explicitly reopen a failed/circuit-broken/completed task to start a fresh retry series."""
        reopened_by_clean = _require_non_empty_str(reopened_by, "reopened_by")
        if not isinstance(notes, str):
            raise ValidationError("notes must be a string")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            task_row = self._get_task_row(conn, task_id)
            run_row = self._get_run_row(conn, task_row["run_id"])
            if run_row["status"] != "active":
                raise ConflictError(
                    f"Cannot reopen task {task_id!r} in {run_row['status']} run {run_row['run_id']!r}",
                    details={"run_id": run_row["run_id"], "run_status": run_row["status"]},
                )
            if conn.execute(
                "SELECT 1 FROM workspace_claims c JOIN dispatches d ON d.dispatch_id = c.dispatch_id "
                "WHERE d.task_id = ? AND c.state = 'active'", (task_id,),
            ).fetchone():
                raise ConflictError("Settle the active dispatch and release its workspace before reopening")
            active_worker = conn.execute(
                "SELECT worker_id, status, termination_pending FROM workers "
                "WHERE task_id = ? AND (status IN ('starting', 'running', 'stalled') OR termination_pending = 1) LIMIT 1",
                (task_id,),
            ).fetchone()
            if active_worker is not None:
                raise ConflictError(
                    f"Cannot reopen task {task_id!r} while worker {active_worker['worker_id']!r} "
                    f"is active or terminating (status={active_worker['status']!r}, "
                    f"termination_pending={bool(active_worker['termination_pending'])}); stop or settle it first.",
                    details={
                        "worker_id": active_worker["worker_id"],
                        "termination_pending": bool(active_worker["termination_pending"]),
                    },
                )
            open_gates = self._open_gate_ids(conn, task_id)
            if open_gates:
                raise BlockedError(
                    f"Cannot reopen task {task_id!r} while open gate(s) exist",
                    details={"open_gate_ids": open_gates},
                )

            downstream_ids = self._downstream_dependents_conn(conn, task_id)
            dep_status: dict[str, str] = {}
            ingestable_downstream: dict[str, str] = {}
            if downstream_ids:
                placeholders = ",".join("?" for _ in downstream_ids)
                dep_rows = conn.execute(
                    f"SELECT task_id, status, current_dispatch_id FROM tasks WHERE task_id IN ({placeholders})",
                    tuple(downstream_ids),
                ).fetchall()
                dep_status = {r["task_id"]: r["status"] for r in dep_rows}
                dep_row_by_id = {r["task_id"]: r for r in dep_rows}

                active_worker_tasks = {
                    r["task_id"]
                    for r in conn.execute(
                        f"SELECT DISTINCT task_id FROM workers "
                        f"WHERE task_id IN ({placeholders}) "
                        f"AND (status IN ('starting', 'running', 'stalled') OR termination_pending = 1)",
                        tuple(downstream_ids),
                    ).fetchall()
                }
                nonterminal_dispatch_tasks = {
                    r["task_id"]
                    for r in conn.execute(
                        f"SELECT DISTINCT task_id FROM dispatches "
                        f"WHERE task_id IN ({placeholders}) "
                        f"AND status IN ('created', 'running', 'stalled')",
                        tuple(downstream_ids),
                    ).fetchall()
                }
                claimed_tasks = {
                    r["task_id"] for r in conn.execute(
                        f"SELECT d.task_id FROM dispatches d JOIN workspace_claims c ON c.dispatch_id = d.dispatch_id "
                        f"WHERE d.task_id IN ({placeholders}) AND c.state = 'active'",
                        tuple(downstream_ids),
                    )
                }
                active_dependents = [
                    did
                    for did in downstream_ids
                    if dep_status.get(did) in ("dispatched", "running")
                    or did in active_worker_tasks
                    or did in nonterminal_dispatch_tasks
                    or did in claimed_tasks
                ]
                if active_dependents:
                    raise ConflictError(
                        f"Cannot reopen task {task_id!r} while downstream dependent(s) are active: "
                        f"{', '.join(active_dependents)}; stop or settle them first.",
                        details={"task_id": task_id, "active_dependents": active_dependents},
                    )

                for did in downstream_ids:
                    d_row = dep_row_by_id.get(did)
                    if d_row is not None:
                        ing = self._current_dispatch_awaiting_settlement_conn(conn, d_row)
                        if ing is not None:
                            ingestable_downstream[did] = str(ing["dispatch_id"])

                completed_dependents = [
                    did for did in downstream_ids if dep_status.get(did) == "completed"
                ]
                if completed_dependents and not cascade:
                    raise ConflictError(
                        f"Cannot reopen task {task_id!r} while downstream dependent(s) are already "
                        f"completed: {', '.join(completed_dependents)} "
                        "(pass cascade=True / --cascade to reopen them too).",
                        details={"task_id": task_id, "completed_dependents": completed_dependents},
                    )

                if cascade:
                    cascade_open_gates: dict[str, list[str]] = {}
                    for did in downstream_ids:
                        if dep_status.get(did) in ("completed", "failed"):
                            og = self._open_gate_ids(conn, did)
                            if og:
                                cascade_open_gates[did] = og
                    if cascade_open_gates:
                        raise BlockedError(
                            f"Cannot cascade reopen from {task_id!r} while downstream dependent(s) "
                            "have open gate(s)",
                            details={
                                "task_id": task_id,
                                "downstream_open_gates": cascade_open_gates,
                            },
                        )

            new_status = "pending" if self._unmet_dependencies(conn, task_id) else "ready"
            # Retire any unstarted 'created' dispatch on this task so the reopened series starts clean.
            retired_rows = conn.execute(
                "SELECT dispatch_id FROM dispatches WHERE task_id = ? AND status = 'created'",
                (task_id,),
            ).fetchall()
            conn.execute(
                "UPDATE dispatches SET status = 'stopped', ended_at = COALESCE(ended_at, ?), "
                "progress_note = NULL, progress_updated_at = NULL "
                "WHERE task_id = ? AND status = 'created'",
                (now, task_id),
            )
            for retired in retired_rows:
                self._close_questions_for_dispatch_conn(conn, retired["dispatch_id"], now=now)
            conn.execute(
                "UPDATE tasks SET status = ?, pre_block_status = NULL, current_dispatch_id = NULL, "
                "verification_status = 'unverified', verification_notes = NULL, updated_at = ? "
                "WHERE task_id = ?",
                (new_status, now, task_id),
            )

            # Demote unstarted 'ready' dependents, invalidate any downstream ingestible
            # (e.g. unverified) dispatches so stale receipts can never settle against reopened
            # inputs, and cascade-reopen completed/failed dependents when cascade=True.
            demoted_dependents: list[str] = []
            reopened_dependents: list[str] = []
            invalidated_dependents: list[str] = []
            invalidated_dispatches: list[str] = []
            if downstream_ids:
                if cascade:
                    for did in downstream_ids:
                        st = dep_status.get(did)
                        inv_disp = ingestable_downstream.get(did)
                        if st in ("completed", "failed"):
                            conn.execute(
                                "UPDATE tasks SET status = 'pending', pre_block_status = NULL, "
                                "current_dispatch_id = NULL, verification_status = 'unverified', "
                                "verification_notes = NULL, updated_at = ? WHERE task_id = ?",
                                (now, did),
                            )
                            reopened_dependents.append(did)
                            if inv_disp is not None:
                                self._close_questions_for_dispatch_conn(conn, inv_disp, now=now)
                                invalidated_dependents.append(did)
                                invalidated_dispatches.append(inv_disp)
                        elif st == "blocked" and inv_disp is not None:
                            self._close_questions_for_dispatch_conn(conn, inv_disp, now=now)
                            conn.execute(
                                "UPDATE tasks SET pre_block_status = 'pending', "
                                "current_dispatch_id = NULL, verification_status = 'unverified', "
                                "verification_notes = NULL, updated_at = ? WHERE task_id = ?",
                                (now, did),
                            )
                            invalidated_dependents.append(did)
                            invalidated_dispatches.append(inv_disp)
                        elif st == "ready":
                            if inv_disp is not None:
                                self._close_questions_for_dispatch_conn(conn, inv_disp, now=now)
                                conn.execute(
                                    "UPDATE tasks SET status = 'pending', current_dispatch_id = NULL, "
                                    "verification_status = 'unverified', verification_notes = NULL, "
                                    "updated_at = ? WHERE task_id = ?",
                                    (now, did),
                                )
                                invalidated_dependents.append(did)
                                invalidated_dispatches.append(inv_disp)
                            else:
                                conn.execute(
                                    "UPDATE tasks SET status = 'pending', updated_at = ? "
                                    "WHERE task_id = ?",
                                    (now, did),
                                )
                            demoted_dependents.append(did)
                        elif inv_disp is not None:
                            self._close_questions_for_dispatch_conn(conn, inv_disp, now=now)
                            conn.execute(
                                "UPDATE tasks SET current_dispatch_id = NULL, "
                                "verification_status = 'unverified', verification_notes = NULL, "
                                "updated_at = ? WHERE task_id = ?",
                                (now, did),
                            )
                            invalidated_dependents.append(did)
                            invalidated_dispatches.append(inv_disp)
                else:
                    for did in downstream_ids:
                        st = dep_status.get(did)
                        inv_disp = ingestable_downstream.get(did)
                        if inv_disp is not None:
                            self._close_questions_for_dispatch_conn(conn, inv_disp, now=now)
                            if st == "blocked":
                                conn.execute(
                                    "UPDATE tasks SET pre_block_status = 'pending', "
                                    "current_dispatch_id = NULL, verification_status = 'unverified', "
                                    "verification_notes = NULL, updated_at = ? WHERE task_id = ?",
                                    (now, did),
                                )
                            else:
                                conn.execute(
                                    "UPDATE tasks SET status = 'pending', pre_block_status = NULL, "
                                    "current_dispatch_id = NULL, verification_status = 'unverified', "
                                    "verification_notes = NULL, updated_at = ? WHERE task_id = ?",
                                    (now, did),
                                )
                                if st == "ready":
                                    demoted_dependents.append(did)
                            invalidated_dependents.append(did)
                            invalidated_dispatches.append(inv_disp)
                        elif st == "ready" and self._unmet_dependencies(conn, did):
                            conn.execute(
                                "UPDATE tasks SET status = 'pending', updated_at = ? "
                                "WHERE task_id = ?",
                                (now, did),
                            )
                            demoted_dependents.append(did)

            self._send_message_conn(
                conn,
                task_row["run_id"],
                "info",
                recipient=DEFAULT_COORDINATOR_RECIPIENT,
                sender=reopened_by_clean,
                task_id=task_id,
                subject=f"Task reopened: {task_row['slug']}",
                body=notes or f"Task {task_id} reopened to {new_status} (fresh failure series).",
                payload={
                    "task_id": task_id,
                    "previous_status": task_row["status"],
                    "status": new_status,
                    "notes": notes,
                    "cascade": bool(cascade),
                    "demoted_dependents": demoted_dependents,
                    "reopened_dependents": reopened_dependents,
                    "invalidated_dependents": invalidated_dependents,
                    "invalidated_dispatches": invalidated_dispatches,
                },
            )
            return self._hydrate_task(conn, self._get_task_row(conn, task_id))


    def record_progress_note(
        self,
        *,
        dispatch_id: str | None = None,
        task_id: str | None = None,
        note: str,
    ) -> dict[str, Any]:
        """Record a passive, non-mailed progress note on an active dispatch and refresh heartbeat."""
        note_clean = _require_non_empty_str(note, "note")
        if dispatch_id is None and task_id is None:
            raise ValidationError("Provide either dispatch_id or task_id for progress note")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            if dispatch_id is None:
                assert task_id is not None
                task_row = self._get_task_row(conn, task_id)
                resolved_dispatch_id = task_row["current_dispatch_id"]
                if not resolved_dispatch_id:
                    raise ConflictError(
                        f"Task {task_id!r} has no active dispatch for progress note"
                    )
            else:
                resolved_dispatch_id = _require_non_empty_str(dispatch_id, "dispatch_id")

            disp_row = self._get_dispatch_row(conn, resolved_dispatch_id)
            if task_id is not None and disp_row["task_id"] != task_id:
                raise ValidationError(
                    f"Dispatch {resolved_dispatch_id!r} belongs to task {disp_row['task_id']!r}, "
                    f"not {task_id!r}"
                )
            if disp_row["status"] in TERMINAL_DISPATCH_STATUSES:
                raise ConflictError(
                    f"Cannot record progress note on settled dispatch {resolved_dispatch_id!r} "
                    f"(status={disp_row['status']!r})",
                    details={"dispatch_id": resolved_dispatch_id, "status": disp_row["status"]},
                )

            conn.execute(
                "UPDATE dispatches SET progress_note = ?, progress_updated_at = ?, "
                "status = CASE WHEN status = 'stalled' THEN 'running' ELSE status END "
                "WHERE dispatch_id = ?",
                (note_clean, now, resolved_dispatch_id),
            )
            conn.execute(
                "UPDATE workers SET last_heartbeat_at = ?, stalled_alerted = 0, "
                "status = CASE WHEN status = 'stalled' THEN 'running' ELSE status END "
                "WHERE dispatch_id = ? AND status IN ('running', 'stalled')",
                (now, resolved_dispatch_id),
            )
            conn.execute(
                "UPDATE tasks SET status = 'running', updated_at = ? "
                "WHERE task_id = ? AND current_dispatch_id = ? "
                "AND status IN ('dispatched', 'ready') "
                "AND EXISTS ("
                "  SELECT 1 FROM dispatches d "
                "  WHERE d.dispatch_id = tasks.current_dispatch_id AND d.status = 'running'"
                ")",
                (now, disp_row["task_id"], resolved_dispatch_id),
            )
            return self._hydrate_dispatch(conn, self._get_dispatch_row(conn, resolved_dispatch_id))

