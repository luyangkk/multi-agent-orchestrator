"""SQLite connection pooling, transactions, snapshots, and row lookups."""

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
    _VERIFIED_SCHEMA_CACHE,
    _VERIFIED_SCHEMA_LOCK,
    _MAX_VERIFIED_SCHEMA_CACHE,
    _assert_schema_version_synced,
    _build_upgrade_conflict_error,
    _harden_db_files,
    _inspect_duplicate_active_workers_conn,
    _inspect_schema_gaps_conn,
    _reject_legacy_state_conn,
    _table_exists_conn,
)


def _close_connections(conns: list[sqlite3.Connection]) -> None:
    for conn in list(conns):
        try:
            conn.close()
        except sqlite3.Error:
            pass
    conns.clear()


class ConnectionMixin:
    """Connection lifecycle, transaction/savepoint management, and core lookups."""

    def _init_conn_pool(self) -> None:
        self._tx_local = threading.local()
        self._cached_conns: list[sqlite3.Connection] = []
        self._conns_lock = threading.Lock()
        self._finalizer = weakref.finalize(self, _close_connections, self._cached_conns)


    def close(self) -> None:
        """Close all cached thread-local SQLite connections owned by this store."""
        with self._conns_lock:
            _close_connections(self._cached_conns)
        if hasattr(self._tx_local, "cached_conn"):
            self._tx_local.cached_conn = None


    def __init__(self, state_dir: str | Path) -> None:
        self.state_dir = Path(normalize_system_alias(str(state_dir)))
        ensure_private_dir(self.state_dir)
        self.db_path = self.state_dir / "state.db"
        self._readonly = False
        self._init_conn_pool()
        self._init_schema()


    @classmethod
    def open_readonly(cls, state_dir: str | Path) -> MaoStore:
        """Open an existing current-version state database strictly read-only (no creation or migration)."""
        _assert_schema_version_synced()
        resolved_dir = Path(state_dir)
        db_path = resolved_dir / "state.db"
        if not db_path.is_file():
            raise NotFoundError(
                f"State database not found: {db_path}; initialize state before running read-only previews",
                details={
                    "reason": "state_not_initialized",
                    "state_dir": str(resolved_dir),
                    "db_path": str(db_path),
                },
            )
        store = cls.__new__(cls)
        store.state_dir = resolved_dir
        store.db_path = db_path
        store._readonly = True
        store._init_conn_pool()
        conn = store._open_connection(foreign_keys=True)
        try:
            version = int(conn.execute("PRAGMA user_version").fetchone()[0])
            if version > SCHEMA_VERSION:
                raise MaoError(
                    f"Database schema version {version} is newer than supported version {SCHEMA_VERSION}",
                    details={"reason": "schema_too_new", "schema_version": version},
                )
            _reject_legacy_state_conn(conn)
            gaps = _inspect_schema_gaps_conn(conn)
            if version < SCHEMA_VERSION or not gaps["is_complete"]:
                raise MaoError(
                    f"State database at {db_path} is at schema v{version} (requires v{SCHEMA_VERSION}); "
                    "upgrade the database before running read-only previews",
                    details={
                        "reason": "upgrade_required",
                        "schema_version": version,
                        "target_schema_version": SCHEMA_VERSION,
                        **gaps,
                    },
                )
        except BaseException:
            conn.close()
            raise
        # Reuse this validated in-memory snapshot for subsequent read queries on this thread.
        store._tx_local.cached_conn = conn
        with store._conns_lock:
            store._cached_conns.append(conn)
        return store


    def _open_readonly_snapshot(self) -> sqlite3.Connection:
        """Copy a stable main file and journal, then let SQLite recover the private copy."""
        main_path = self.db_path.resolve()
        sources = [main_path.with_name(main_path.name + suffix) for suffix in ("", "-wal", "-journal")]

        def file_versions() -> dict[Path, tuple[int, int, int, int, int]]:
            versions = {}
            for path in sources:
                try:
                    st = path.stat()
                except FileNotFoundError:
                    continue
                versions[path] = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
            return versions

        # The normal read-only WAL open can create shared memory and journal files.
        # Capture the main file and valid WAL frames without opening SQLite on the source.
        for _ in range(5):
            before = file_versions()
            if main_path not in before:
                break
            with TemporaryDirectory(prefix="mao-preview-") as directory:
                private_path = Path(directory) / main_path.name
                try:
                    for source in before:
                        shutil.copyfile(source, private_path.with_name(source.name))
                except FileNotFoundError:
                    continue
                if file_versions() != before:
                    continue  # A writer committed, checkpointed, or replaced a journal during the copy.
                snapshot = sqlite3.connect(":memory:", isolation_level=None)
                try:
                    with closing(sqlite3.connect(private_path, isolation_level=None)) as private:
                        private.backup(snapshot)
                except BaseException:
                    snapshot.close()
                    raise
                return snapshot
        raise ConflictError(
            "State database changed while capturing a preview snapshot",
            details={"reason": "preview_snapshot_changed"},
        )


    def _open_connection(self, *, foreign_keys: bool = True) -> sqlite3.Connection:
        if getattr(self, "_readonly", False):
            conn = self._open_readonly_snapshot()
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout = 5000")
            conn.execute("PRAGMA query_only = ON")
            conn.execute(f"PRAGMA foreign_keys = {'ON' if foreign_keys else 'OFF'}")
            return conn
        conn = sqlite3.connect(str(self.db_path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 5000")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute("PRAGMA temp_store = MEMORY")
        conn.execute(f"PRAGMA foreign_keys = {'ON' if foreign_keys else 'OFF'}")
        return conn


    @contextmanager
    def _connect(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        if write and getattr(self, "_readonly", False):
            raise MaoError("Cannot open a write transaction on a read-only store")
        active_conn = getattr(self._tx_local, "conn", None)
        if active_conn is not None:
            active_write = bool(getattr(self._tx_local, "write", False))
            if write and not active_write:
                raise MaoError("Cannot open a write transaction inside a read-only transaction")
            if not write:
                yield active_conn
                return
            depth = int(getattr(self._tx_local, "depth", 1))
            sp_name = f"mao_sp_{depth}"
            self._tx_local.depth = depth + 1
            active_conn.execute(f"SAVEPOINT {sp_name}")
            try:
                yield active_conn
            except BaseException:
                active_conn.execute(f"ROLLBACK TO SAVEPOINT {sp_name}")
                active_conn.execute(f"RELEASE SAVEPOINT {sp_name}")
                raise
            else:
                active_conn.execute(f"RELEASE SAVEPOINT {sp_name}")
            finally:
                self._tx_local.depth = depth
            return

        cached = getattr(self._tx_local, "cached_conn", None)
        if cached is not None:
            conn = cached
            is_new = False
        else:
            conn = self._open_connection()
            is_new = True
        self._tx_local.conn = conn
        self._tx_local.write = write
        self._tx_local.depth = 1
        broken = False
        try:
            if is_new:
                self._tx_local.cached_conn = conn
                with self._conns_lock:
                    self._cached_conns.append(conn)
            if write:
                conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except sqlite3.ProgrammingError:
                broken = True
                raise
            except BaseException:
                if write and conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            else:
                if write and conn.in_transaction:
                    conn.execute("COMMIT")
        finally:
            self._tx_local.conn = None
            self._tx_local.write = False
            self._tx_local.depth = 0
            if not broken and conn.in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    broken = True
            if broken:
                self._tx_local.cached_conn = None
                with self._conns_lock:
                    if conn in self._cached_conns:
                        self._cached_conns.remove(conn)
                try:
                    conn.close()
                except sqlite3.Error:
                    pass


    def _get_run_row(self, conn: sqlite3.Connection, run_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"Run not found: {run_id}")
        return row


    def _get_task_row(self, conn: sqlite3.Connection, task_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"Task not found: {task_id}")
        return row


    def _get_dispatch_row(self, conn: sqlite3.Connection, dispatch_id: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM dispatches WHERE dispatch_id = ?", (dispatch_id,)
        ).fetchone()
        if row is None:
            raise NotFoundError(f"Dispatch not found: {dispatch_id}")
        return row


    def _get_worker_row(
        self, conn: sqlite3.Connection, worker_or_dispatch_id: str
    ) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM workers WHERE worker_id = ? OR dispatch_id = ?",
            (worker_or_dispatch_id, worker_or_dispatch_id),
        ).fetchone()
        if row is None:
            raise NotFoundError(f"Worker not found: {worker_or_dispatch_id}")
        return row


    def _get_gate_row(self, conn: sqlite3.Connection, gate_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM gates WHERE gate_id = ?", (gate_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"Gate not found: {gate_id}")
        return row


    def _get_receipt_row(self, conn: sqlite3.Connection, dispatch_id: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM receipts WHERE dispatch_id = ? OR receipt_id = ?",
            (dispatch_id, dispatch_id),
        ).fetchone()
        if row is None:
            raise NotFoundError(f"Receipt not found for dispatch: {dispatch_id}")
        return row


    def _get_question_row(
        self, conn: sqlite3.Connection, question_or_message_id: str
    ) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM questions WHERE question_id = ? OR message_id = ?",
            (question_or_message_id, question_or_message_id),
        ).fetchone()
        if row is None:
            raise NotFoundError(f"Question not found: {question_or_message_id}")
        return row


    def _close_questions_for_dispatch_conn(
        self, conn: sqlite3.Connection, dispatch_id: str, *, now: str | None = None
    ) -> list[str]:
        rows = conn.execute(
            "SELECT question_id FROM questions WHERE dispatch_id = ? AND status = 'pending'",
            (dispatch_id,),
        ).fetchall()
        if not rows:
            return []
        closed_at = now or utc_now_iso()
        conn.execute(
            "UPDATE questions SET status = 'closed', closed_at = ? "
            "WHERE dispatch_id = ? AND status = 'pending'",
            (closed_at, dispatch_id),
        )
        return [str(r["question_id"]) for r in rows]

