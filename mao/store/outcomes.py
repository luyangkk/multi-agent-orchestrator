"""TaskSpecs, workspaces, outcomes, observations, reviews, effects, and settlements."""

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


class OutcomesMixin:
    """Outcome contract, observation, review, effect, and settlement persistence."""

    @staticmethod
    def _outcome_coordinator() -> None:
        from mao.models import _coordinator_only

        _coordinator_only("This operation requires a coordinator process")


    def set_task_spec(
        self, task_id: str, spec: Any, *, version: int | None = None,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        if version is not None:
            _require_positive_int(version, "version")
        raw, sha = outcome.canonical_task_spec(spec)
        parsed = json.loads(raw)
        outcome_providers.git_exclusions(parsed)
        for item in parsed["required_outcomes"]:
            outcome_providers.collector_for(item)
        with self._connect(write=True) as conn:
            self._get_task_row(conn, task_id)
            latest = conn.execute(
                "SELECT * FROM task_specs WHERE task_id = ? ORDER BY version DESC LIMIT 1",
                (task_id,),
            ).fetchone()
            if version is None:
                if latest is not None and latest["spec_sha"] == sha:
                    return self._task_spec_dict(latest)
                version = 1 if latest is None else latest["version"] + 1
            existing = conn.execute(
                "SELECT * FROM task_specs WHERE task_id = ? AND version = ?", (task_id, version)
            ).fetchone()
            if existing is not None:
                if existing["spec_sha"] != sha:
                    raise ConflictError("TaskSpec version is immutable")
                return self._task_spec_dict(existing)
            task_profiles.validate_profile(parsed)
            conn.execute(
                "INSERT INTO task_specs (task_id, version, spec_json, spec_sha, created_at) VALUES (?, ?, ?, ?, ?)",
                (task_id, version, raw, sha, utc_now_iso()),
            )
            return self._task_spec_dict(self._task_spec_row(conn, task_id, version))


    @staticmethod
    def _task_spec_dict(row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        result["spec"] = json.loads(row["spec_json"])
        return result


    def _task_spec_row(
        self, conn: sqlite3.Connection, task_id: str, version: int | None,
    ) -> sqlite3.Row:
        if version is None:
            row = conn.execute(
                "SELECT * FROM task_specs WHERE task_id = ? ORDER BY version DESC LIMIT 1",
                (task_id,),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT * FROM task_specs WHERE task_id = ? AND version = ?", (task_id, version)
            ).fetchone()
        if row is None:
            raise NotFoundError(f"TaskSpec not found for task {task_id!r} (version={version!r})")
        return row


    def get_task_spec(self, task_id: str, version: int | None = None) -> dict[str, Any]:
        if version is not None:
            _require_positive_int(version, "version")
        with self._connect() as conn:
            return self._task_spec_dict(self._task_spec_row(conn, task_id, version))


    def _workspace_row(self, conn: sqlite3.Connection, workspace_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM workspaces WHERE id = ?", (workspace_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"Workspace not found: {workspace_id!r}")
        return row


    @staticmethod
    def _workspace_identity(root: str, host: str, identity: dict[str, Any]) -> str:
        value = dict(identity)
        if host == "local":
            value["filesystem"] = outcome.local_workspace_identity(root)
        elif not value:
            raise ValidationError("Non-local workspace registration requires provider identity")
        return outcome.canonical_json(value)


    def register_workspace(
        self, workspace_id: str, kind: str, root: str, *, host: str = "local",
        identity: dict[str, Any] | None = None, provider: str | None = None,
        provider_version: str = "1", rebind: bool = False, generation: int | None = None,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        workspace_id = validate_safe_id(workspace_id, "workspace_id")
        _validate_enum(kind, outcome.WORKSPACE_KINDS, "workspace kind")
        host = _require_non_empty_str(host, "host").lower()
        root = _require_non_empty_str(root, "root")
        if host == "local":
            root = os.path.realpath(canonicalize_local_path(root, "root"))
        else:
            path = PurePosixPath(root)
            if path.anchor != "/" or ".." in path.parts:
                raise ValidationError("Non-local workspace root must be an absolute POSIX path")
            root = str(path)
        if rebind or generation is not None:
            _require_positive_int(generation, "generation")
        provider = validate_safe_id(provider if provider is not None else kind, "provider")
        provider_version = _require_non_empty_str(provider_version, "provider_version")
        identity_json = self._workspace_identity(root, host, _validate_dict(identity, "identity"))
        binding = (kind, host, root, identity_json, provider, provider_version)
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            row = conn.execute("SELECT * FROM workspaces WHERE id = ?", (workspace_id,)).fetchone()
            if row is None:
                if rebind or generation is not None:
                    raise ConflictError("Cannot rebind an unregistered workspace")
                conn.execute(
                    "INSERT INTO workspaces (id, kind, host, root, identity_json, provider, "
                    "provider_version, created_at, updated_at, generation) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1)",
                    (workspace_id, *binding, now, now),
                )
            else:
                if generation is not None and generation != row["generation"]:
                    raise ConflictError("Workspace generation changed")
                previous = tuple(row[k] for k in (
                    "kind", "host", "root", "identity_json", "provider", "provider_version",
                ))
                if binding != previous:
                    if not rebind or conn.execute(
                        "SELECT 1 FROM workspace_claims WHERE workspace_id = ? AND state = 'active'",
                        (workspace_id,),
                    ).fetchone():
                        raise ConflictError("Workspace rebind requires its current generation and no active claim")
                    conn.execute(
                        "UPDATE workspaces SET kind = ?, host = ?, root = ?, identity_json = ?, provider = ?, "
                        "provider_version = ?, updated_at = ?, generation = generation + 1 "
                        "WHERE id = ? AND generation = ?",
                        (*binding, now, workspace_id, generation),
                    )
            return self._workspace_dict(conn, self._workspace_row(conn, workspace_id))


    @staticmethod
    def _workspace_dict(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        result["identity"] = json.loads(result.pop("identity_json"))
        result["claims"] = []
        for claim in conn.execute(
            "SELECT c.*, s.spec_json FROM workspace_claims c JOIN dispatches d USING (dispatch_id) "
            "JOIN task_specs s ON s.task_id = d.task_id AND s.version = d.spec_version "
            "WHERE c.workspace_id = ? ORDER BY c.generation", (row["id"],)
        ):
            value = dict(claim)
            value["access"] = json.loads(value.pop("spec_json"))["workspace"]["access"]
            result["claims"].append(value)
        return result


    def get_workspace(self, workspace_id: str) -> dict[str, Any]:
        with self._connect() as conn:
            return self._workspace_dict(conn, self._workspace_row(conn, workspace_id))


    def _assert_workspace_identity(self, workspace: sqlite3.Row) -> None:
        if workspace["host"] == "local":
            root = workspace["root"]
            stored = json.loads(workspace["identity_json"])
            if os.path.realpath(root) != root or self._workspace_identity(
                root, "local", stored,
            ) != workspace["identity_json"]:
                raise ConflictError("Registered workspace identity changed")


    def _assert_no_workspace_overlap_conn(
        self, conn: sqlite3.Connection, host: str, root: str, identity: dict[str, Any] | None = None,
    ) -> None:
        for other in conn.execute(
            "SELECT w.* FROM workspaces w JOIN workspace_claims c ON c.workspace_id = w.id "
            "WHERE c.state = 'active' AND w.host = ?", (host,),
        ):
            other_identity = json.loads(other["identity_json"])
            if outcome.roots_overlap(root, other["root"]) or (
                identity is not None and (
                    identity == other_identity or
                    ("filesystem" in identity and identity["filesystem"] == other_identity.get("filesystem"))
                )
            ):
                raise ConflictError(f"Workspace overlaps active claim on {other['id']!r}")
        if host == "local":
            for row in conn.execute(
                "SELECT d.*, w.workdir FROM workers w JOIN dispatches d USING (dispatch_id) "
                "WHERE w.host = 'local' AND ("
                "w.status IN ('starting','running','stalled') OR w.termination_pending = 1 "
                "OR (w.pid IS NOT NULL AND w.exit_confirmed_at IS NULL))",
            ):
                launch = self._stored_launch_spec(row)
                if launch is None or "workspace-write" not in launch["descriptor"]["capabilities"]:
                    continue
                task_root = Path(launch["receipt_file"]).parent.resolve()
                if not task_root.is_relative_to(row["workdir"]) and outcome.roots_overlap(root, str(task_root)):
                    raise ConflictError("Workspace overlaps an active worker's protocol directory")


    def _claim_workspace_conn(
        self, conn: sqlite3.Connection, workspace: sqlite3.Row, dispatch_id: str, generation: int,
    ) -> dict[str, Any]:
        workspace_id = workspace["id"]
        if generation != workspace["generation"]:
            raise ConflictError("Workspace generation changed")
        previous = conn.execute(
            "SELECT * FROM workspace_claims WHERE dispatch_id = ?", (dispatch_id,),
        ).fetchone()
        if previous is not None:
            if previous["state"] == "active" and previous["generation"] == generation and (
                previous["workspace_id"] == workspace_id
            ):
                dispatch = self._get_dispatch_row(conn, dispatch_id)
                access = self._outcome_spec_conn(conn, dispatch)["workspace"]["access"]
                return dict(previous, access=access)
            raise ConflictError("Dispatch already has a different or released workspace claim")
        self._assert_workspace_identity(workspace)
        self._assert_no_workspace_overlap_conn(
            conn, workspace["host"], workspace["root"], json.loads(workspace["identity_json"]),
        )
        for worker in conn.execute(
            "SELECT workdir FROM workers WHERE host = ? AND ("
            "status IN ('starting','running','stalled') OR termination_pending = 1 "
            "OR (pid IS NOT NULL AND exit_confirmed_at IS NULL))",
            (workspace["host"],),
        ):
            workdir = worker["workdir"]
            if workspace["host"] == "local":
                workdir = os.path.realpath(workdir)
            if outcome.roots_overlap(workspace["root"], workdir):
                raise ConflictError("Workspace overlaps an active or unconfirmed worker directory")
        if workspace["host"] == "local":
            for legacy in conn.execute(
                "SELECT w.worktree_path FROM worktrees w WHERE w.status IN ('creating','removing','reconcile_needed') "
                "OR EXISTS (SELECT 1 FROM worktree_claims c WHERE c.worktree_id = w.worktree_id "
                "AND c.status IN ('active','stale'))",
            ):
                if outcome.roots_overlap(workspace["root"], legacy["worktree_path"]):
                    raise ConflictError("Workspace overlaps an active or stale worktree claim")
        dispatch = self._get_dispatch_row(conn, dispatch_id)
        ctx = self._collector_context_conn(conn, dispatch, workspace)
        prior = self._collector_baseline_conn(conn, dispatch["retry_of"])
        ctx["prior"] = prior.get("git") if prior else None
        try:
            baseline = outcome_providers.capture(ctx)
        except CollectionError as exc:
            raise ConflictError(str(exc), details={"reason": "workspace_baseline_failed"}) from exc
        self._assert_workspace_identity(workspace)
        conn.execute(
            "INSERT INTO workspace_claims (workspace_id, dispatch_id, generation, state, claimed_at) "
            "VALUES (?, ?, ?, 'active', ?)", (workspace_id, dispatch_id, generation, utc_now_iso()),
        )
        if baseline is not None:
            conn.execute(
                "INSERT INTO workspace_baselines (dispatch_id, root, payload_json) VALUES (?, ?, ?)",
                (dispatch_id, workspace["root"], outcome.canonical_json(baseline)),
            )
        claim = conn.execute("SELECT * FROM workspace_claims WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
        return dict(claim, access=ctx["access"])


    def claim_workspace(self, workspace_id: str, dispatch_id: str, generation: int) -> dict[str, Any]:
        self._outcome_coordinator()
        _require_positive_int(generation, "generation")
        with self._connect(write=True) as conn:
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            if (workspace_id, generation) != (dispatch["workspace_id"], dispatch["generation"]):
                raise ConflictError("Workspace claim does not match the dispatch binding")
            return self._claim_workspace_conn(conn, workspace, dispatch_id, generation)


    def _release_workspace_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, now: str,
    ) -> dict[str, Any]:
        keys = (dispatch["workspace_id"], dispatch["dispatch_id"], dispatch["generation"])
        released = conn.execute(
            "UPDATE workspace_claims SET state = 'released', released_at = ? "
            "WHERE workspace_id = ? AND dispatch_id = ? AND generation = ? AND state = 'active'",
            (now, *keys),
        )
        advanced = conn.execute(
            "UPDATE workspaces SET generation = generation + 1, updated_at = ? WHERE id = ? AND generation = ?",
            (now, keys[0], keys[2]),
        )
        if released.rowcount != 1 or advanced.rowcount != 1:
            raise ConflictError("Workspace release lost its generation or claim")
        return dict(conn.execute("SELECT * FROM workspace_claims WHERE dispatch_id = ?", (keys[1],)).fetchone())


    def release_workspace(self, workspace_id: str, dispatch_id: str, generation: int) -> dict[str, Any]:
        self._outcome_coordinator()
        _require_positive_int(generation, "generation")
        with self._connect(write=True) as conn:
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            if (workspace_id, generation) != (dispatch["workspace_id"], dispatch["generation"]):
                raise ConflictError("Workspace release does not match the dispatch binding")
            claim = conn.execute(
                "SELECT * FROM workspace_claims WHERE dispatch_id = ?", (dispatch_id,),
            ).fetchone()
            if claim is not None and claim["state"] == "released":
                if (
                    self._workspace_row(conn, workspace_id)["generation"] == generation + 1
                    and self._get_task_row(conn, dispatch["task_id"])["current_dispatch_id"] == dispatch_id
                    and not conn.execute(
                        "SELECT 1 FROM workspace_claims WHERE workspace_id = ? AND state = 'active'",
                        (workspace_id,),
                    ).fetchone()
                ):
                    return dict(claim)
                raise ConflictError("Workspace release is stale")
            settlement = conn.execute(
                "SELECT decision FROM outcome_settlements WHERE dispatch_id = ?", (dispatch_id,),
            ).fetchone()
            if settlement is None or settlement["decision"] != "rejected":
                raise ConflictError("Workspace release requires a rejected dispatch or successful finish")
            worker = self._outcome_worker_row(conn, dispatch_id)
            if worker is not None:
                self._require_outcome_worker_exit(worker)
            if any(
                row["intent"].get("mode") == "managed" and self._effect_ledger_status(conn, row) == "unknown"
                for row in self._list_effects_conn(conn, dispatch_id)
            ):
                raise BlockedError("Reconcile unresolved effects before releasing the workspace")
            if worker is not None and worker["status"] != "released":
                self.release_worker(worker["worker_id"])
            return self._release_workspace_conn(conn, dispatch, utc_now_iso())


    def _active_outcome_dispatch(
        self, conn: sqlite3.Connection, dispatch_id: str, *, launch_token: str | None = None,
        authenticate_worker: bool = False, ssh_projection: bool = False,
    ) -> tuple[sqlite3.Row, sqlite3.Row]:
        dispatch = self._get_dispatch_row(conn, dispatch_id)
        if not ssh_projection and self._ssh_dispatch_link_conn(conn, dispatch_id) is not None:
            raise ConflictError("This dispatch is owned by its SSH execution host")
        if authenticate_worker:
            self._require_outcome_token(dispatch, launch_token)
        task = self._get_task_row(conn, dispatch["task_id"])
        if task["current_dispatch_id"] != dispatch_id or dispatch["status"] in (
            "completed", "failed", "stopped", "circuit_broken",
        ):
            raise ConflictError("Dispatch is stale or settled")
        workspace = self._workspace_row(conn, dispatch["workspace_id"])
        if workspace["generation"] != dispatch["generation"] or not conn.execute(
            "SELECT 1 FROM workspace_claims WHERE dispatch_id = ? AND workspace_id = ? "
            "AND generation = ? AND state = 'active'",
            (dispatch_id, workspace["id"], dispatch["generation"]),
        ).fetchone():
            raise ConflictError("Dispatch has no active workspace claim in the current generation")
        return dispatch, workspace


    @staticmethod
    def _ssh_dispatch_link_conn(conn: sqlite3.Connection, dispatch_id: str) -> dict[str, Any] | None:
        row = conn.execute(
            "SELECT response_json FROM mutation_receipts WHERE request_id = ? "
            "AND method = 'dispatch.ssh.link' AND state = 'completed'",
            (f"\x00dispatch.ssh.link:{dispatch_id}",),
        ).fetchone()
        return json.loads(row["response_json"]) if row is not None else None


    def get_ssh_dispatch_link(self, dispatch_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            link = self._ssh_dispatch_link_conn(conn, dispatch_id)
            if link is None:
                return None
            executor = conn.execute(
                "SELECT response_json FROM mutation_receipts WHERE request_id = ? "
                "AND method = 'dispatch.ssh.execution' AND state = 'completed'",
                (f"\x00dispatch.ssh.execution:{dispatch_id}",),
            ).fetchone()
            return {**link, **(json.loads(executor["response_json"]) if executor is not None else {})}


    @staticmethod
    def _require_outcome_token(dispatch: sqlite3.Row, launch_token: str | None) -> None:
        if (
            not isinstance(launch_token, str) or not launch_token.isascii()
            or not secrets.compare_digest(launch_token, dispatch["launch_token"])
        ):
            raise ValidationError(
                "A matching launch_token is required",
                details={"reason": "launch_token_required" if launch_token is None else "launch_token_mismatch"},
            )


    def _outcome_binding_conn(
        self, conn: sqlite3.Connection, task: sqlite3.Row, spec_version: int | None,
        workspace_id: str | None, override_prior_worker: bool,
    ) -> tuple[sqlite3.Row, sqlite3.Row, str]:
        task_id = task["task_id"]
        self._outcome_coordinator()
        if override_prior_worker:
            raise ValidationError("Dispatch requires confirmed prior worker exit")
        if conn.execute(
            "SELECT 1 FROM workspace_claims c JOIN dispatches d ON d.dispatch_id = c.dispatch_id "
            "WHERE d.task_id = ? AND c.state = 'active'", (task_id,),
        ).fetchone():
            raise ConflictError("Task already has a dispatch with an active workspace claim")
        spec = self._task_spec_row(conn, task_id, spec_version)
        frozen = json.loads(spec["spec_json"])
        self._assert_effect_retry_conn(conn, task, frozen)
        expected = frozen["workspace"]
        workspace = self._workspace_row(conn, workspace_id or expected["ref"])
        if workspace["kind"] != expected["kind"] or expected["ref"] not in (workspace["id"], workspace["root"]):
            raise ConflictError("Workspace registration does not match the TaskSpec workspace")
        if workspace["kind"] == "task_dir" and workspace["root"] != (
            os.path.realpath(task["task_dir"]) if workspace["host"] == "local" else task["task_dir"]
        ):
            raise ConflictError("task_dir workspace must match the task directory")
        return spec, workspace, outcome.brief_sha(task["brief_path"])


    @staticmethod
    def _outcome_upstream_conn(
        conn: sqlite3.Connection, task_id: str,
    ) -> dict[str, dict[str, Any]]:
        rows = conn.execute(
            "SELECT t.task_id, t.current_dispatch_id, r.receipt_id, r.outcome, r.summary, "
            "r.files_changed_json, r.remaining_work, o.seal "
            "FROM task_dependencies td JOIN tasks t ON t.task_id = td.depends_on_task_id "
            "LEFT JOIN receipts r ON r.dispatch_id = t.current_dispatch_id "
            "LEFT JOIN outcomes o ON o.dispatch_id = t.current_dispatch_id "
            "WHERE td.task_id = ?", (task_id,),
        )
        return {row["task_id"]: dict(row) for row in rows}


    @staticmethod
    def _outcome_launch_hash(
        dispatch_id: str, spec_sha: str, task_md_sha: str,
        workspace: sqlite3.Row, upstream: dict[str, Any],
    ) -> str:
        return outcome.digest({
            "dispatch_id": dispatch_id,
            "domain": "mao.launch",
            "spec_sha": spec_sha,
            "task_md_sha": task_md_sha,
            "workspace": {k: workspace[k] for k in (
                "id", "kind", "host", "root", "identity_json", "generation", "provider", "provider_version",
            )},
            "upstream": upstream,
        })


    def _assert_outcome_launch_binding(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, workspace: sqlite3.Row,
    ) -> None:
        brief_sha = outcome.brief_sha(dispatch["brief_path"])
        manifest = self._stored_launch_spec(dispatch)
        binding_hash = manifest["outcome_binding_hash"] if manifest else dispatch["launch_spec_hash"]
        if brief_sha != dispatch["task_md_sha"] or binding_hash != self._outcome_launch_hash(
            dispatch["dispatch_id"], dispatch["spec_sha"], brief_sha, workspace,
            self._outcome_upstream_conn(conn, dispatch["task_id"]),
        ):
            raise ConflictError("Frozen task brief or launch specification changed")


    @staticmethod
    def _stored_launch_spec(dispatch: sqlite3.Row) -> dict[str, Any] | None:
        raw = dispatch["launch_spec_json"]
        if raw is None:
            return None
        spec = outcome.parse_json(raw)
        if not isinstance(spec, dict) or outcome.digest(spec) != dispatch["launch_spec_hash"]:
            raise ConflictError("Frozen LaunchSpec hash mismatch")
        return dict(spec, launch_spec_hash=dispatch["launch_spec_hash"])


    def get_worker_launch_spec(self, worker_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            worker = self._get_worker_row(conn, worker_id)
            return self._stored_launch_spec(self._get_dispatch_row(conn, worker["dispatch_id"]))


    def _active_launch_paths_conn(self, conn: sqlite3.Connection) -> list[tuple[str, str, str]]:
        rows = conn.execute(
            "SELECT d.*, w.worker_id, w.host, w.result_file, w.log_file FROM workers w "
            "JOIN dispatches d USING (dispatch_id) "
            "WHERE w.status IN ('starting', 'running', 'stalled') OR w.termination_pending = 1"
        )
        occupied = []
        for row in rows:
            manifest = self._stored_launch_spec(row)
            if manifest is not None:
                paths = launch_paths(manifest)
            else:
                path_type = Path if row["host"] == "local" else PurePosixPath
                paths = [
                    ("log", "local", row["log_file"]),
                    ("receipt", row["host"], str(path_type(row["task_dir"]) / f"{row['dispatch_id']}.receipt.json")),
                    ("manifest", "local", str(self.state_dir.absolute() / "specs" / f"{row['worker_id']}.json")),
                ]
                if row["result_file"]:
                    paths.append(("result", row["host"], row["result_file"]))
            occupied.extend(
                (f"{row['worker_id']} {role}", host, path)
                for role, host, path in paths if role != "brief"
            )
        return occupied


    @staticmethod
    def _outcome_worker_row(conn: sqlite3.Connection, dispatch_id: str) -> sqlite3.Row | None:
        return conn.execute("SELECT * FROM workers WHERE dispatch_id = ?", (dispatch_id,)).fetchone()


    @staticmethod
    def _require_outcome_worker_exit(row: sqlite3.Row) -> None:
        worker = _deserialize_worker(row)
        process = inspect_worker_process(
            worker["pid"], worker["pgid"], expected_start_token=worker["process_start_token"],
        )
        liveness = compute_worker_liveness(
            worker, pid_alive=process["leader_alive"], pgid_alive=process["pgid_alive"],
            sup_alive=is_pid_alive(worker["supervisor_pid"]),
        )
        if (
            worker["status"] in ACTIVE_WORKER_STATUSES or worker["termination_pending"]
            or liveness != "exited" or not worker["exit_confirmed_at"]
        ):
            raise ConflictError("Outcome settlement requires a worker with confirmed exit")


    def _outcome_spec_conn(self, conn: sqlite3.Connection, dispatch: sqlite3.Row) -> dict[str, Any]:
        row = self._task_spec_row(conn, dispatch["task_id"], dispatch["spec_version"])
        spec = json.loads(row["spec_json"])
        if (
            row["spec_sha"] != dispatch["spec_sha"]
            or outcome.digest(spec) != dispatch["spec_sha"]
        ):
            raise ConflictError("Frozen TaskSpec digest changed")
        return spec


    @staticmethod
    def _outcome_row(conn: sqlite3.Connection, dispatch_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM outcomes WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
        if row is None:
            raise BlockedError("Outcome declaration is required")
        return row


    @staticmethod
    def _outcome_json_row(row: sqlite3.Row, field: str) -> dict[str, Any]:
        value = dict(row)
        value[field.removesuffix("_json")] = json.loads(value.pop(field))
        return value


    def declare_outcome(
        self, dispatch_id: str, completion: str, declaration: dict[str, Any], *, launch_token: str,
    ) -> dict[str, Any]:
        _validate_enum(completion, outcome.COMPLETIONS, "completion")
        with self._connect(write=True) as conn:
            dispatch, _ = self._active_outcome_dispatch(
                conn, dispatch_id, launch_token=launch_token, authenticate_worker=True,
            )
            worker = self._outcome_worker_row(conn, dispatch_id)
            if worker is not None and worker["status"] in ("stopped", "timed_out", "abandoned", "released"):
                raise ConflictError("Worker can no longer declare an outcome")
            spec = self._outcome_spec_conn(conn, dispatch)
            raw = outcome.canonical_declaration(declaration, spec)
            previous = conn.execute(
                "SELECT completion FROM outcomes WHERE dispatch_id = ?", (dispatch_id,),
            ).fetchone()
            if previous is not None and previous["completion"] == "partial" and completion != "partial":
                raise ConflictError("A partial outcome requires rejection and a new dispatch")
            now = utc_now_iso()
            conn.execute(
                "INSERT INTO outcomes (dispatch_id, completion, declared_json, state, revision, created_at, updated_at) "
                "VALUES (?, ?, ?, 'pending', 1, ?, ?) ON CONFLICT(dispatch_id) DO UPDATE SET "
                "completion = excluded.completion, declared_json = excluded.declared_json, state = 'pending', "
                "revision = outcomes.revision + 1, updated_at = excluded.updated_at "
                "WHERE outcomes.completion != excluded.completion OR outcomes.declared_json != excluded.declared_json",
                (dispatch_id, completion, raw, now, now),
            )
            result = self._outcome_json_row(self._outcome_row(conn, dispatch_id), "declared_json")
            if completion == "partial":
                result["effect_disposition"] = self._effect_disposition(self._effect_results_conn(conn, dispatch))
            return result


    def ingest_outcome(self, dispatch_id: str) -> dict[str, Any]:
        """Ingest an authenticated worker declaration from its local workspace."""
        self._outcome_coordinator()
        with self._connect(write=True) as conn:
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            if workspace["host"] != "local":
                raise ValidationError("Outcome file ingestion requires a local workspace")
            worker = self._outcome_worker_row(conn, dispatch_id)
            if worker is None:
                raise ConflictError("Outcome ingestion requires a worker with confirmed exit")
            self._require_outcome_worker_exit(worker)
            self._assert_workspace_identity(workspace)
            path = outcome.declaration_path(workspace["root"], dispatch_id)
            if os.path.lexists(path):
                try:
                    payload = read_structured(
                        workspace["root"], json.loads(workspace["identity_json"])["filesystem"],
                        path.name, set(), {"max_bytes": MAX_RECEIPT_FILE_BYTES},
                    )
                except CollectionError as exc:
                    raise ValidationError(f"Invalid outcome declaration file: {exc}") from exc
                envelope = outcome._object(
                    payload["value"], "outcome file", "dispatch_id launch_token completion declaration",
                )
                if envelope["dispatch_id"] != dispatch["dispatch_id"]:
                    raise ValidationError("Outcome file dispatch_id does not match the current dispatch")
                return self.declare_outcome(
                    dispatch_id, envelope["completion"], envelope["declaration"], launch_token=envelope["launch_token"],
                )

            launch = self._stored_launch_spec(dispatch)
            # Option A: combined receipt + outcome JSON written to the frozen receipt path.
            receipt_file = launch.get("receipt_file") if launch else None
            if receipt_file and os.path.lexists(receipt_file):
                try:
                    rcpt_fd = open_regular_nofollow(Path(receipt_file), os.O_RDONLY)
                    raw_text = read_bounded_utf8_fd(
                        rcpt_fd, max_bytes=MAX_RECEIPT_FILE_BYTES, path=Path(receipt_file),
                    )
                    envelope = outcome.parse_json(raw_text)
                except (OSError, ValidationError) as exc:
                    raise ValidationError(f"Invalid combined receipt/outcome file: {exc}") from exc
                if isinstance(envelope, dict) and "completion" in envelope and (
                    "declaration" in envelope or "items" in envelope
                ):
                    if envelope.get("dispatch_id") != dispatch["dispatch_id"]:
                        raise ValidationError("Combined receipt dispatch_id does not match the current dispatch")
                    token = envelope.get("launch_token")
                    if not isinstance(token, str) or not token.strip():
                        raise ValidationError("Combined receipt launch_token must be a non-empty string")
                    if "declaration" in envelope:
                        declaration = envelope["declaration"]
                    else:
                        declaration = {"items": envelope["items"]}
                        raw_summary = envelope.get("summary")
                        if isinstance(raw_summary, str) and raw_summary.strip():
                            declaration["summary"] = raw_summary.strip()
                    return self.declare_outcome(
                        dispatch_id, envelope["completion"], declaration, launch_token=token.strip(),
                    )

            # Option B: minimal single-file report implicit declaration after clean exit.
            spec = self._outcome_spec_conn(conn, dispatch)
            if self._outcome_minimal_report(dispatch, spec):
                if (
                    worker["status"] != "exited"
                    or worker["exit_code"] != 0
                    or worker["termination_reason"] != "normal_exit"
                ):
                    raise ConflictError(
                        "Minimal report implicit declaration requires a worker with normal zero exit"
                    )
                assert launch is not None
                ws_root = Path(workspace["root"]).resolve()
                result_path = Path(launch["result_file"])
                try:
                    resolved_result = result_path.resolve(strict=False)
                    rel = resolved_result.relative_to(ws_root).as_posix()
                except ValueError as exc:
                    raise ValidationError(
                        f"Minimal report result_file {result_path} is outside workspace {ws_root}"
                    ) from exc
                try:
                    res_fd = open_regular_nofollow(result_path, os.O_RDONLY)
                    try:
                        st = os.fstat(res_fd)
                    finally:
                        os.close(res_fd)
                except OSError as exc:
                    raise ValidationError(
                        f"Minimal report result_file is missing or unsafe ({result_path}): {exc}"
                    ) from exc
                if st.st_size <= 0:
                    raise ValidationError(
                        f"Minimal report result_file is empty ({result_path})"
                    )
                declaration = {
                    "summary": f"Delivered {rel}",
                    "items": [{"id": spec["required_outcomes"][0]["id"], "ref": rel}],
                }
                return self.declare_outcome(
                    dispatch_id, "complete", declaration, launch_token=dispatch["launch_token"],
                )

            raise ValidationError(
                f"Outcome declaration file not found: {path}"
            )


    @staticmethod
    def _collector_baseline_conn(conn: sqlite3.Connection, dispatch_id: str | None) -> dict[str, Any] | None:
        row = conn.execute(
            "SELECT payload_json FROM workspace_baselines WHERE dispatch_id = ?", (dispatch_id,),
        ).fetchone()
        return json.loads(row["payload_json"]) if row else None


    def _collector_scope(self) -> str:
        return outcome.digest(str(self.state_dir.resolve()))


    def _collector_context_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, workspace: sqlite3.Row,
    ) -> dict[str, Any]:
        dispatch_id, root = dispatch["dispatch_id"], workspace["root"]
        spec = self._outcome_spec_conn(conn, dispatch)
        paths = {str(self.db_path.absolute()) + suffix for suffix in ("", "-wal", "-shm", "-journal")}
        paths.add(dispatch["brief_path"])
        for row in conn.execute(
            "SELECT d.*, w.log_file FROM dispatches d LEFT JOIN workers w USING(dispatch_id) "
            "WHERE d.workspace_id = ? OR d.task_id = ?",
            (workspace["id"], dispatch["task_id"]),
        ):
            identifier = row["dispatch_id"]
            task_dir = Path(row["task_dir"])
            paths.add(str(task_dir / f"{identifier}.receipt.json"))
            if row["workspace_id"] == workspace["id"]:
                paths.add(str(outcome.declaration_path(root, identifier)))
            if row["log_file"]:
                paths.add(row["log_file"])
            manifest = self._stored_launch_spec(row)
            if manifest:
                paths.update(
                    path for role, host, path in launch_paths(manifest)
                    if host == "local" and role in ("brief", "receipt", "manifest", "last_message", "log")
                )
        receipt = conn.execute("SELECT files_changed_json FROM receipts WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
        return {
            "dispatch_id": dispatch_id, "retry_of": dispatch["retry_of"], "scope": self._collector_scope(),
            "root": root, "host": workspace["host"], "workspace_kind": workspace["kind"],
            "identity": json.loads(workspace["identity_json"]).get("filesystem"),
            "provider": workspace["provider"], "provider_version": workspace["provider_version"],
            "access": spec["workspace"]["access"], "baseline": self._collector_baseline_conn(conn, dispatch_id),
            "excluded": relative_paths(root, paths), "git_excluded": outcome_providers.git_exclusions(spec),
            "reported_paths": set(json.loads(receipt[0])) if receipt else set(),
        }


    def observe_outcome(
        self, dispatch_id: str, item_id: str, collector: str, collector_version: str,
        payload: Any, *, error: str | None = None, digest: str | None = None,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        item_id = validate_safe_id(item_id, "item_id")
        collector = validate_safe_id(collector, "collector")
        collector_version = _require_non_empty_str(collector_version, "collector_version")
        if error is not None:
            error = _require_non_empty_str(error, "error")
        actual = outcome.digest(payload)
        if digest is not None and outcome.require_digest(digest, "digest") != actual:
            raise ValidationError("Observation digest does not match its payload")
        with self._connect(write=True) as conn:
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            self._assert_workspace_identity(workspace)
            declared = self._outcome_row(conn, dispatch_id)
            items = {item["id"]: item for item in json.loads(declared["declared_json"])["items"]}
            if item_id not in items:
                raise ValidationError(f"Observation item {item_id!r} was not declared")
            spec = self._outcome_spec_conn(conn, dispatch)
            item = next(item for item in spec["required_outcomes"] if item["id"] == item_id)
            if (outcome_providers.collector_for(item, items[item_id]) is not None
                    or collector in outcome_providers.COLLECTORS or collector == effects.READBACK_COLLECTOR):
                raise ValidationError("Builtin collectors must observe the workspace directly")
            return self._append_observation_conn(conn, declared, spec, item_id, collector, collector_version, payload, error)


    def collect_outcome(
        self, dispatch_id: str, item_id: str | None = None, collector: str | None = None,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        with self._connect(write=False) as conn:
            self._active_outcome_dispatch(conn, dispatch_id)
            worker = self._outcome_worker_row(conn, dispatch_id)
            if worker is None:
                raise ConflictError("Collection requires a worker with confirmed exit")

        # Perform worker OS exit checks outside SQLite's write lock and preserve
        # ConflictError precedence over missing declaration (BlockedError).
        self._require_outcome_worker_exit(worker)

        with self._connect(write=False) as conn:
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            declared = self._outcome_row(conn, dispatch_id)
            spec = self._outcome_spec_conn(conn, dispatch)
            declared_revision = declared["revision"]
            workspace_generation = workspace["generation"]
            declared_items = {item["id"]: item for item in json.loads(declared["declared_json"])["items"]}
            ctx = self._collector_context_conn(conn, dispatch, workspace)

        try:
            self._assert_workspace_identity(workspace)
        except (ConflictError, ValidationError) as exc:
            ctx["identity_error"] = str(exc)

        pending_observations: list[tuple[str, str, str, Any, str | None]] = []
        for item in spec["required_outcomes"]:
            key = item["id"]
            if item_id is not None and key != item_id:
                continue
            provider = outcome_providers.collector_for(item, declared_items.get(key))
            if provider is None or (collector is not None and collector != provider.kind):
                if item_id is not None:
                    raise ValidationError(f"No matching built-in collector for {item_id!r}")
                continue
            payload, error = {}, None
            try:
                if key not in declared_items:
                    raise CollectionError(f"Required outcome {key!r} was omitted from the worker declaration")
                payload = outcome_providers.observe(ctx, {**item, **declared_items[key]}, provider, dry=False)
            except (CollectionError, ValidationError) as exc:
                error = str(exc)
            pending_observations.append((key, provider.kind, provider.version, payload, error))

        if not pending_observations:
            raise ValidationError("No matching built-in collector in the frozen TaskSpec")

        with self._connect(write=True) as conn:
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            declared = self._outcome_row(conn, dispatch_id)
            if declared["revision"] != declared_revision or workspace["generation"] != workspace_generation:
                raise ConflictError("Outcome declaration or workspace generation changed during collection")
            spec = self._outcome_spec_conn(conn, dispatch)
            observations = [
                self._append_observation_conn(
                    conn, declared, spec, key, kind, version, payload, error, deduplicate=True,
                )
                for key, kind, version, payload, error in pending_observations
            ]
            state = self._outcome_row(conn, dispatch_id)["state"]
            return {"dispatch_id": dispatch_id, "state": state, "observations": observations}


    def _append_observation_conn(
        self, conn: sqlite3.Connection, declared: sqlite3.Row, spec: dict[str, Any],
        item_id: str, collector: str, version: str, payload: Any, error: str | None, *, deduplicate: bool = False,
    ) -> dict[str, Any]:
        dispatch_id = declared["dispatch_id"]
        raw = outcome.canonical_json(payload)
        actual = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        now = utc_now_iso()
        latest = self._latest_observations_conn(conn, declared)
        previous = latest.get(item_id)
        if deduplicate and previous is not None and (previous["collector"], previous["collector_version"], previous["digest"],
                                     previous["error"]) == (collector, version, actual, error):
            return self._outcome_json_row(previous, "payload_json")
        cur = conn.execute(
            "INSERT INTO observations (dispatch_id, item_id, revision, collector, collector_version, "
            "digest, payload_json, error, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (dispatch_id, item_id, declared["revision"], collector, version, actual, raw, error, now),
        )
        latest = self._latest_observations_conn(conn, declared)
        items = {item["id"]: item for item in json.loads(declared["declared_json"])["items"]}
        required = {item["id"] for item in spec["required_outcomes"]}
        if any(row["error"] is not None for row in latest.values()):
            state = "collection_error"
        elif required <= latest.keys() and all(
            item.get("digest", latest[key]["digest"]) == latest[key]["digest"]
            for key, item in items.items() if key in latest
        ):
            state = "observed"
        else:
            state = "collecting"
        conn.execute("UPDATE outcomes SET state = ?, updated_at = ? WHERE dispatch_id = ?", (state, now, dispatch_id))
        row = conn.execute("SELECT * FROM observations WHERE id = ?", (cur.lastrowid,)).fetchone()
        return self._outcome_json_row(row, "payload_json")


    def _prepare_collector_drift_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, workspace: sqlite3.Row,
        declared: sqlite3.Row, spec: dict[str, Any],
    ) -> tuple[dict[str, Any], list[tuple[dict[str, Any], Any, sqlite3.Row, dict[str, Any]]]] | None:
        claims = {item["id"]: item for item in json.loads(declared["declared_json"])["items"]}
        bound = [(item, outcome_providers.collector_for(item, claims.get(item["id"]))) for item in spec["required_outcomes"]]
        if not any(provider for _, provider in bound):
            return None
        ctx = self._collector_context_conn(conn, dispatch, workspace)
        latest = self._latest_observations_conn(conn, declared)
        checks: list[tuple[dict[str, Any], Any, sqlite3.Row, dict[str, Any]]] = []
        for item, provider in bound:
            if provider is None:
                continue
            key = item["id"]
            row = latest.get(key)
            if row is None or row["error"] or key not in claims or (
                row["collector"], row["collector_version"]
            ) != (provider.kind, provider.version):
                raise BlockedError(f"Required outcome {key!r} needs a successful built-in observation")
            checks.append((item, provider, row, claims[key]))
        return ctx, checks


    @staticmethod
    def _run_collector_drift_checks(
        prepared: tuple[dict[str, Any], list[tuple[dict[str, Any], Any, sqlite3.Row, dict[str, Any]]]] | None,
    ) -> None:
        if prepared is None:
            return
        ctx, checks = prepared
        for item, provider, row, claim in checks:
            key = item["id"]
            try:
                current = outcome_providers.observe(ctx, {**item, **claim}, provider, dry=True)
            except (CollectionError, ValidationError) as exc:
                raise ConflictError(f"Outcome collection drift for {key!r}: {exc}") from exc
            if outcome.digest(current) != row["digest"]:
                raise ConflictError(f"Outcome collection drift for {key!r}")


    def _assert_collector_drift_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, workspace: sqlite3.Row,
        declared: sqlite3.Row, spec: dict[str, Any],
    ) -> None:
        prepared = self._prepare_collector_drift_conn(conn, dispatch, workspace, declared, spec)
        self._run_collector_drift_checks(prepared)


    def _merge_deliveries_conn(
        self, conn: sqlite3.Connection, dispatch_ids: list[str], *, integrate: bool,
    ) -> tuple[outcome_git.Git, list[dict[str, str]]]:
        if not dispatch_ids or len(set(dispatch_ids)) != len(dispatch_ids):
            raise ValidationError("Merge check requires distinct dispatch IDs in merge order")
        common = None
        deliveries = []
        for dispatch_id in dispatch_ids:
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            if integrate:
                task = self._get_task_row(conn, dispatch["task_id"])
                if self._open_gate_ids(conn, dispatch["task_id"]):
                    raise BlockedError(f"Integration requires resolved gates for {dispatch_id!r}")
                if task["current_dispatch_id"] != dispatch_id or dispatch["status"] != "completed":
                    raise BlockedError(f"Integration requires a current accepted outcome for {dispatch_id!r}")
            baseline = self._collector_baseline_conn(conn, dispatch_id)
            if not baseline or "git" not in baseline:
                raise BlockedError(f"No Git workspace baseline for {dispatch_id!r}")
            identity = baseline["git"]["identity"]
            binding = (identity["common_dir"], identity["common_identity"])
            if common is not None and common != binding:
                raise ValidationError("Merge check requires deliveries from the same Git repository")
            common = binding
            declared = self._outcome_row(conn, dispatch_id)
            if integrate and declared["state"] != "sealed":
                raise BlockedError(f"Integration requires a sealed outcome for {dispatch_id!r}")
            observations = self._latest_observations_conn(conn, declared)
            snapshots = {
                json.loads(row["payload_json"])["snapshot"] for row in observations.values()
                if row["collector"] == "git_diff" and row["collector_version"] == outcome_providers.COLLECTORS["git_diff"].version
                and row["error"] is None
            }
            if len(snapshots) != 1:
                raise BlockedError(f"Merge check needs a single observed Git snapshot for {dispatch_id!r}")
            deliveries.append({
                "dispatch_id": dispatch_id, "ref": outcome_git.delivery_ref(dispatch_id), "snapshot": snapshots.pop(),
            })
        common_dir, filesystem = common
        if outcome.local_workspace_identity(common_dir) != filesystem:
            raise ConflictError("Git common directory identity changed")
        return outcome_git.Git(common_dir, common=True), deliveries


    def merge_check_outcomes(self, dispatch_ids: list[str], *, target: str, integrate: bool = False) -> dict[str, Any]:
        self._outcome_coordinator()
        target = _require_non_empty_str(target, "target")
        with self._connect(write=False) as conn:
            git, deliveries = self._merge_deliveries_conn(conn, dispatch_ids, integrate=integrate)
            expected = None
            prior_raw = None
            if integrate:
                # Look up stored merge check by computing target_ref below after releasing read tx.
                prior_raw = True
        target_ref, _ = outcome_git.target_commit(git, target)
        key = outcome.digest({"repository": git.path, "target_ref": target_ref, "dispatch_ids": dispatch_ids})
        if prior_raw:
            with self._connect(write=False) as conn:
                prior = conn.execute("SELECT payload_json FROM outcome_merge_checks WHERE plan_key = ?", (key,)).fetchone()
                expected = json.loads(prior[0]) if prior else None
                if not expected or not expected["clean"]:
                    raise BlockedError("Integration requires a clean merge-check for this target and delivery order")
        result = outcome_git.merge_preview(git, target, deliveries, expected=expected)
        if result["target_ref"] != target_ref:
            raise ConflictError("Merge target changed during preflight")
        if integrate:
            if not result["clean"] or result != expected:
                raise ConflictError("Integration preflight no longer matches the checked result")
            with self._connect(write=False) as conn:
                self._merge_deliveries_conn(conn, dispatch_ids, integrate=True)
                prior = conn.execute("SELECT payload_json FROM outcome_merge_checks WHERE plan_key = ?", (key,)).fetchone()
                current_expected = json.loads(prior[0]) if prior else None
                if current_expected != expected:
                    raise ConflictError("Stored merge check changed during integration preflight")
            return {**result, "integration_gate": "passed"}
        with self._connect(write=True) as conn:
            conn.execute(
                "INSERT INTO outcome_merge_checks (plan_key, payload_json) VALUES (?, ?) "
                "ON CONFLICT(plan_key) DO UPDATE SET payload_json = excluded.payload_json",
                (key, outcome.canonical_json(result)),
            )
        return result


    def cleanup_workspace_deliveries(self, root: str, common_dir: str | None = None) -> list[str]:
        """Remove refs for a checkout whose removal has been verified by Git and the filesystem."""
        candidates: list[tuple[str, str, dict[str, Any]]] = []
        with self._connect(write=False) as conn:
            self._assert_no_workspace_overlap_conn(conn, "local", root)
            if os.path.lexists(root):
                raise ConflictError("Delivery cleanup requires a removed workspace path")
            for row in conn.execute("SELECT * FROM workspace_baselines WHERE root = ?", (root,)):
                baseline = json.loads(row["payload_json"])
                if "git" not in baseline:
                    continue
                identity = baseline["git"]["identity"]
                directory = identity["common_dir"]
                if common_dir is not None and common_dir != directory:
                    continue
                candidates.append((row["dispatch_id"], directory, identity["common_identity"]))
        removed = []
        for dispatch_id, directory, common_identity in candidates:
            if outcome.local_workspace_identity(directory) != common_identity:
                raise ConflictError("Cannot clean delivery refs from a replaced Git repository")
            git = outcome_git.Git(directory, common=True)
            if os.fsencode(root) in git.worktree_roots():
                raise ConflictError("Delivery cleanup requires Git to unregister the worktree")
            ref = outcome_git.remove_delivery(git, self._collector_scope(), dispatch_id)
            if ref:
                removed.append(ref)
        return removed


    def reconcile_workspace(self, workspace_id: str) -> dict[str, Any]:
        self._outcome_coordinator()
        with self._connect(write=False) as conn:
            workspace = self._workspace_row(conn, workspace_id)
            if workspace["provider"] != "git_worktree" or workspace["host"] != "local":
                raise ValidationError("Workspace reconcile requires a local git_worktree provider")
            root = workspace["root"]
        if os.path.lexists(root):
            self._assert_workspace_identity(workspace)
            return {"workspace_id": workspace_id, "removed_delivery_refs": [], "workspace_present": True}
        return {
            "workspace_id": workspace_id, "removed_delivery_refs": self.cleanup_workspace_deliveries(root),
            "workspace_present": False,
        }


    @staticmethod
    def _latest_observations_conn(conn: sqlite3.Connection, declared: sqlite3.Row) -> dict[str, sqlite3.Row]:
        rows = conn.execute(
            "SELECT * FROM observations WHERE dispatch_id = ? AND revision = ? AND id IN "
            "(SELECT MAX(id) FROM observations WHERE dispatch_id = ? AND revision = ? GROUP BY item_id) "
            "ORDER BY item_id",
            (declared["dispatch_id"], declared["revision"], declared["dispatch_id"], declared["revision"]),
        )
        return {row["item_id"]: row for row in rows}


    @classmethod
    def _outcome_minimal_report(
        cls, dispatch: sqlite3.Row, spec: dict[str, Any] | None = None,
    ) -> bool:
        launch = cls._stored_launch_spec(dispatch)
        if not launch or launch.get("protocol_mode") != "minimal":
            return False
        if (
            launch["adapter"] not in ("claude", "agy", "codex")
            or launch.get("skip_permissions")
            or not launch.get("result_file")
        ):
            return False
        if spec is not None:
            if (
                spec["risk"] != "low"
                or spec.get("effects")
                or spec.get("allow_no_op")
                or spec["workspace"]["kind"] != "task_dir"
                or spec["workspace"]["access"] != "write"
                or len(spec["required_outcomes"]) != 1
                or spec["required_outcomes"][0]["kind"] != "file_set"
            ):
                return False
        return True


    @classmethod
    def _outcome_receipt_optional(
        cls, dispatch: sqlite3.Row, spec: dict[str, Any] | None = None,
    ) -> bool:
        launch = cls._stored_launch_spec(dispatch)
        if launch and launch["adapter"] == "codex" and launch["descriptor"]["sandbox"] == "read-only":
            return True
        return cls._outcome_minimal_report(dispatch, spec)


    def _outcome_evidence_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, declared: sqlite3.Row,
    ) -> dict[str, Any]:
        dispatch_id = dispatch["dispatch_id"]
        observations = [
            self._outcome_json_row(row, "payload_json") for row in conn.execute(
                "SELECT * FROM observations WHERE dispatch_id = ? ORDER BY id", (dispatch_id,),
            )
        ]
        reviews = [dict(row) for row in conn.execute(
            "SELECT * FROM reviews WHERE dispatch_id = ? ORDER BY id", (dispatch_id,),
        )]
        effects = self._list_effects_conn(conn, dispatch_id)
        effect_results = self._effect_results_conn(conn, dispatch)
        disposition = self._effect_disposition(effect_results)
        subject = outcome.digest({
            "dispatch_id": dispatch_id,
            "launch_spec_hash": dispatch["launch_spec_hash"],
            "spec_sha": dispatch["spec_sha"],
            "generation": dispatch["generation"],
            "declaration": json.loads(declared["declared_json"]),
            "completion": declared["completion"],
            "revision": declared["revision"],
            "observations": observations,
            "effects": effects,
            "effect_disposition": disposition,
        })
        receipt = conn.execute("SELECT * FROM receipts WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
        spec = self._outcome_spec_conn(conn, dispatch)
        seal = None
        if receipt is not None or self._outcome_receipt_optional(dispatch, spec):
            receipt_evidence = None if receipt is None else {k: receipt[k] for k in (
                "receipt_id", "outcome", "summary", "files_changed_json", "remaining_work",
                "launch_token_sha", "created_at",
            )}
            seal = outcome.settlement_seal(
                subject, [review for review in reviews if review["subject_digest"] == subject], receipt_evidence,
            )
        return {
            "observations": observations, "reviews": reviews, "effects": effects,
            "effect_disposition": disposition, "subject_digest": subject, "candidate_seal": seal,
        }


    def get_outcome(self, dispatch_id: str) -> dict[str, Any]:
        with self._connect() as conn:
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            if self._ssh_dispatch_link_conn(conn, dispatch_id) is not None:
                settled = conn.execute(
                    "SELECT result_json FROM outcome_settlements WHERE dispatch_id = ? AND decision = 'accepted'",
                    (dispatch_id,),
                ).fetchone()
                if settled is None:
                    raise BlockedError("Read pending SSH outcome evidence from the execution host")
                return json.loads(settled["result_json"])["remote_evidence"]
            declared = self._outcome_row(conn, dispatch_id)
            return {
                **self._outcome_json_row(declared, "declared_json"),
                **self._outcome_evidence_conn(conn, dispatch, declared),
            }


    def _assert_independent_actor_conn(
        self, conn: sqlite3.Connection, dispatch_id: str, actor: str,
    ) -> None:
        worker = self._outcome_worker_row(conn, dispatch_id)
        if actor == dispatch_id or (worker is not None and actor == worker["worker_id"]):
            raise ValidationError("The author dispatch or worker cannot supply independent evidence")


    def verify_settled_outcome(self, dispatch_id: str) -> dict[str, Any]:
        """Read back a sealed outcome's local collectors without changing its settlement."""
        self._outcome_coordinator()
        with self._connect() as conn:
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            declared = self._outcome_row(conn, dispatch_id)
            settlement = conn.execute(
                "SELECT decision, result_json FROM outcome_settlements WHERE dispatch_id = ?", (dispatch_id,),
            ).fetchone()
            if declared["state"] != "sealed" or settlement is None or settlement["decision"] != "accepted":
                raise ConflictError("Fresh verification requires a sealed accepted settlement")
            if json.loads(settlement["result_json"])["seal"] != declared["seal"]:
                raise ConflictError("Settlement seal differs from the stored outcome")
            workspace = self._workspace_row(conn, dispatch["workspace_id"])
            self._assert_workspace_identity(workspace)
            self._assert_collector_drift_conn(conn, dispatch, workspace, declared,
                                             self._outcome_spec_conn(conn, dispatch))
            return {"dispatch_id": dispatch_id, "seal": declared["seal"], "local_collectors_unchanged": True}


    def review_outcome(
        self, dispatch_id: str, check_id: str, subject_digest: str,
        reviewer: str, verdict: str, *, notes: str,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        check_id = validate_safe_id(check_id, "check_id")
        reviewer = _require_non_empty_str(reviewer, "reviewer")
        _validate_enum(verdict, outcome.REVIEW_VERDICTS, "verdict")
        outcome.require_digest(subject_digest, "subject_digest")
        notes = _require_non_empty_str(notes, "notes")
        with self._connect(write=True) as conn:
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            self._assert_workspace_identity(workspace)
            self._assert_independent_actor_conn(conn, dispatch_id, reviewer)
            spec = self._outcome_spec_conn(conn, dispatch)
            check = next((check for check in spec["checks"] if check["id"] == check_id), None)
            if check is None:
                raise ValidationError(f"Review check {check_id!r} is not in the frozen TaskSpec")
            verdict, notes = outcome_providers.check(check["kind"], verdict, notes)
            declared = self._outcome_row(conn, dispatch_id)
            evidence = self._outcome_evidence_conn(conn, dispatch, declared)
            if subject_digest != evidence["subject_digest"]:
                raise ConflictError("Review subject digest is stale")
            if verdict == "pass":
                if declared["state"] != "observed":
                    raise BlockedError("Passing review requires all required outcomes to be observed")
                self._assert_collector_drift_conn(conn, dispatch, workspace, declared, spec)
            cur = conn.execute(
                "INSERT INTO reviews (dispatch_id, check_id, subject_digest, reviewer, verdict, notes, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (dispatch_id, check_id, subject_digest, reviewer, verdict, notes, utc_now_iso()),
            )
            return dict(conn.execute("SELECT * FROM reviews WHERE id = ?", (cur.lastrowid,)).fetchone())


    @staticmethod
    def _frozen_effect(spec: dict[str, Any], effect_id: str) -> dict[str, Any]:
        for effect in spec["effects"]:
            if effect["id"] == effect_id:
                return effect
        raise ValidationError("Effect is missing from the frozen TaskSpec")


    def _effect_ledger_status(self, conn: sqlite3.Connection, ledger: dict[str, Any]) -> str:
        events = ledger["events"]
        binding = ledger["intent"]
        if binding.get("mode") == "unmediated":
            return "unknown"
        start = next((event for event in events if event["state"] == "in_flight"), None)
        if start is None:
            return "not_applied"
        last = events[-1]
        result = {"confirmed": "applied", "failed": "not_applied"}.get(last["state"])
        if binding.get("mode") != "managed" or result is None or last["observation_id"] is None:
            return "unknown"
        observation = conn.execute(
            "SELECT * FROM observations WHERE id = ? AND dispatch_id = ? AND item_id = ? "
            "AND collector = ? AND error IS NULL AND id > ?",
            (last["observation_id"], ledger["dispatch_id"], f"$effect:{ledger['effect_id']}",
             effects.READBACK_COLLECTOR, start["observation_floor"]),
        ).fetchone()
        expected = {
            "idempotency_key": ledger["idempotency_key"], "intent_sha": ledger["intent_sha"],
            "args_digest": binding["args_digest"], "target": binding["target"], "action": binding["action"],
            "effect_id": ledger["effect_id"], "result": result,
            "audit_id_digest": last["event"].get("audit_id_digest"),
        }
        if (observation is not None and observation["digest"] == outcome.digest(expected)
                and json.loads(observation["payload_json"]) == expected):
            return result
        return "unknown"


    def _effect_results_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, earlier: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, dict[str, Any]]:
        if earlier is None:
            earlier = self._prior_effect_results_conn(conn, dispatch["task_id"], dispatch["attempt"])
        results = dict(earlier)
        spec = self._outcome_spec_conn(conn, dispatch)
        ledgers = {row["effect_id"]: row for row in self._list_effects_conn(conn, dispatch["dispatch_id"])}
        for effect in spec["effects"]:
            effect_id = effect["id"]
            ledger = ledgers.pop(effect_id, None)
            if effect_id in earlier and earlier[effect_id]["status"] != "not_applied":
                continue
            results[effect_id] = {
                "status": self._effect_ledger_status(conn, ledger) if ledger else "not_applied",
                "dispatch_id": dispatch["dispatch_id"], "definition_sha": outcome.digest(effect),
                "compensates": effect.get("params", {}).get("compensates"),
            }
        for effect_id, row in ledgers.items():
            results[effect_id] = {
                "status": "unknown", "dispatch_id": dispatch["dispatch_id"],
                "reported_effect_id": row["intent"].get("effect_id", effect_id),
            }
        return results


    def _prior_effect_results_conn(
        self, conn: sqlite3.Connection, task_id: str, attempt: int | None = None,
    ) -> dict[str, dict[str, Any]]:
        results: dict[str, dict[str, Any]] = {}
        for prior in conn.execute(
            "SELECT * FROM dispatches WHERE task_id = ? "
            "AND (? IS NULL OR attempt < ?) ORDER BY attempt", (task_id, attempt, attempt),
        ):
            results = self._effect_results_conn(conn, prior, results)
            # Only carry outstanding effects across attempts. The original application
            # and compensation remain independently visible in the prior attempt's ledger.
            for effect_id, result in tuple(results.items()):
                if result.get("compensates") and result["status"] == "applied":
                    results.pop(result["compensates"], None)
                    del results[effect_id]
        return results


    @staticmethod
    def _effect_disposition(results: dict[str, dict[str, Any]]) -> dict[str, list[str]]:
        disposition: dict[str, list[str]] = {state: [] for state in effects.READBACK_STATES}
        for effect_id, result in sorted(results.items()):
            disposition[result["status"]].append(effect_id)
        return disposition


    def _assert_effect_retry_conn(
        self, conn: sqlite3.Connection, task: sqlite3.Row, spec: dict[str, Any],
    ) -> None:
        earlier = self._prior_effect_results_conn(conn, task["task_id"])
        if not earlier:
            return
        if any(result["status"] == "unknown" for result in earlier.values()):
            raise BlockedError("Prior effects have an unknown disposition; reconcile before retrying")
        current = {effect["id"]: effect for effect in spec["effects"]}
        for effect_id, result in earlier.items():
            if result["status"] == "applied" and not result["compensates"] and (
                effect_id not in current or outcome.digest(current[effect_id]) != result["definition_sha"]
            ):
                raise BlockedError("Retry must preserve the definitions of already applied effects")
        partial = conn.execute(
            "SELECT d.* FROM dispatches d JOIN outcomes o USING (dispatch_id) "
            "WHERE d.task_id = ? AND o.completion = 'partial' ORDER BY d.attempt DESC LIMIT 1", (task["task_id"],),
        ).fetchone()
        if partial is not None:
            original = self._outcome_spec_conn(conn, partial)
            if not original["effects"]:
                return
            original_ids = {effect["id"] for effect in original["effects"] if not effect.get("params", {}).get("compensates")}
            current_ids = {effect["id"] for effect in current.values() if not effect.get("params", {}).get("compensates")}
            if original_ids != current_ids:
                raise BlockedError("Partial retry must preserve the original forward effect IDs")


    @staticmethod
    def _effect_rows_conn(
        conn: sqlite3.Connection, dispatch_id: str, effect_id: str,
    ) -> tuple[sqlite3.Row, sqlite3.Row | None]:
        keys = (dispatch_id, effect_id)
        intent = conn.execute(
            "SELECT * FROM effect_intents WHERE dispatch_id = ? AND effect_id = ?", keys,
        ).fetchone()
        if intent is None:
            raise NotFoundError("Effect intent not found")
        last = conn.execute(
            "SELECT * FROM effect_events WHERE dispatch_id = ? AND effect_id = ? ORDER BY id DESC LIMIT 1", keys,
        ).fetchone()
        return intent, last


    def _append_effect_event_conn(
        self, conn: sqlite3.Connection, intent: sqlite3.Row, state: str, actor: str,
        payload: dict[str, Any], *, observation_id: int | None = None, observation_floor: int | None = None,
    ) -> dict[str, Any]:
        cur = conn.execute(
            "INSERT INTO effect_events (dispatch_id, effect_id, state, actor, event_json, observation_id, "
            "observation_floor, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (intent["dispatch_id"], intent["effect_id"], state, actor, outcome.canonical_json(payload),
             observation_id, observation_floor, utc_now_iso()),
        )
        return self._outcome_json_row(conn.execute(
            "SELECT * FROM effect_events WHERE id = ?", (cur.lastrowid,),
        ).fetchone(), "event_json")


    def _insert_effect_intent_conn(
        self, conn: sqlite3.Connection, dispatch_id: str, effect_id: str, key: str, binding: dict[str, Any],
    ) -> sqlite3.Row:
        conn.execute(
            "INSERT INTO effect_intents (dispatch_id, effect_id, intent_json, intent_sha, idempotency_key, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (dispatch_id, effect_id, outcome.canonical_json(binding), outcome.digest(binding), key,
             utc_now_iso()),
        )
        return self._effect_rows_conn(conn, dispatch_id, effect_id)[0]


    def record_effect_intent(
        self, dispatch_id: str, effect_id: str, idempotency_key: str, *, expires_at: str | None = None,
        max_calls: int = 1, args_digest: str | None = None, compensates: str | None = None,
        launch_token: str | None = None,
    ) -> dict[str, Any]:
        if launch_token is None or compensates is not None:
            self._outcome_coordinator()
        effect_id = validate_safe_id(effect_id, "effect_id")
        key = effects.effect_key(idempotency_key)
        _require_positive_int(max_calls, "max_calls")
        expiry = self._effect_expiry({"expires_at": expires_at}) if expires_at is not None else None
        with self._connect(write=True) as conn:
            existing = conn.execute(
                "SELECT * FROM effect_intents WHERE idempotency_key = ? OR (dispatch_id = ? AND effect_id = ?)",
                (key, dispatch_id, effect_id),
            ).fetchall()
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            if launch_token is not None:
                self._active_outcome_dispatch(
                    conn, dispatch_id, launch_token=launch_token, authenticate_worker=True,
                )
                worker = self._outcome_worker_row(conn, dispatch_id)
                if worker is None or worker["status"] not in _ACTIVE_WORKER_STATUSES or worker["termination_pending"]:
                    raise ConflictError("A worker can propose effects only while its dispatch is active")
            spec = self._outcome_spec_conn(conn, dispatch)
            effect = self._frozen_effect(spec, effect_id)
            params = effect.get("params", {})
            binding = {
                "mode": "managed", "dispatch_id": dispatch_id, "effect_id": effect_id,
                "spec_sha": dispatch["spec_sha"], "generation": dispatch["generation"],
                "args_digest": outcome.digest(params), "definition_sha": outcome.digest(effect),
                "target": effect["target"], "action": effect["action"], "risk": effect["risk"], "kind": effect["kind"],
                "idempotency_key": key, "max_calls": max_calls, "compensates": compensates,
                "credential_ref": effects.credential_reference(params.get("credential_ref")),
            }
            if args_digest is not None and outcome.require_digest(args_digest, "args_digest") != binding["args_digest"]:
                raise ConflictError("Effect arguments changed. A fresh intent and gate are required")
            if existing:
                saved = json.loads(existing[0]["intent_json"])
                if (
                    len(existing) != 1 or any(saved.get(name) != value for name, value in binding.items())
                    or (expiry is not None and self._effect_expiry(saved) != expiry)
                ):
                    raise ConflictError("Effect intent or idempotency key already has a different binding")
                return self._outcome_json_row(existing[0], "intent_json")
            if effect["kind"] not in effects.KINDS or params.get("compensates") != compensates:
                raise ValidationError("Effect provider or compensation does not match the frozen TaskSpec")
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            self._assert_workspace_identity(workspace)
            self._assert_effect_action_conn(conn, dispatch, workspace, binding)
            now = _db_datetime().now(timezone.utc)
            expiry = expiry or now + timedelta(hours=1)
            if expiry <= now:
                raise ValidationError("Effect approval must expire in the future")
            binding.update(expires_at=expiry.astimezone(timezone.utc).isoformat(), gate_id=f"gate-effect-{secrets.token_hex(8)}")
            gate_question = (
                f"Approve effect {effect_id} ({binding['risk']}) to {binding['action']} at {binding['target']} "
                f"with key {key}, argument digest {binding['args_digest']}, expiry {binding['expires_at']}, "
                f"and call limit {max_calls}? Intent digest {outcome.digest(binding)}."
            )
            self._create_gate(
                dispatch["task_id"], gate_question, category=effects.gate_category(binding["action"]),
                options=["approve", "deny"], gate_id=binding["gate_id"], effect_dispatch_id=dispatch_id,
            )
            intent = self._insert_effect_intent_conn(conn, dispatch_id, effect_id, key, binding)
            actor = dispatch_id if launch_token is not None else "coordinator"
            self._append_effect_event_conn(conn, intent, "planned", actor, {"intent_sha": intent["intent_sha"]})
            return self._outcome_json_row(intent, "intent_json")


    def _assert_effect_action_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, workspace: sqlite3.Row, binding: dict[str, Any],
    ) -> None:
        latest = self._task_spec_row(conn, dispatch["task_id"], None)
        if latest["spec_sha"] != dispatch["spec_sha"]:
            raise ConflictError("TaskSpec changed. A fresh dispatch, intent and gate are required")
        self._assert_outcome_launch_binding(conn, dispatch, workspace)
        if (self._get_run_row(conn, dispatch["run_id"])["status"] != "active"
                or self._unmet_dependencies(conn, dispatch["task_id"])):
            raise BlockedError("Effect requires an active run and completed upstream dependencies")

        earlier = self._prior_effect_results_conn(conn, dispatch["task_id"], dispatch["attempt"])
        current = self._effect_results_conn(conn, dispatch, earlier)
        target = binding["compensates"] or binding["effect_id"]
        result = current.get(target)
        if any(item.get("reported_effect_id") in (target, binding["effect_id"]) for item in current.values()):
            raise BlockedError("The effect has a direct write report with unknown disposition")
        if binding["compensates"]:
            if not result or result["status"] != "applied":
                raise BlockedError("Compensation requires a confirmed applied effect")
            if any(
                item.get("compensates") == target and item["status"] != "not_applied"
                for item in current.values()
            ):
                raise BlockedError("Another compensation may already have taken effect")
        elif result and result["status"] != "not_applied":
            raise BlockedError("The effect is already applied or its disposition is unknown")
        elif conn.execute(
            "SELECT 1 FROM outcomes WHERE dispatch_id = ? AND completion = 'partial'", (dispatch["dispatch_id"],),
        ).fetchone():
            raise BlockedError("A partial dispatch requires a new attempt for remaining forward effects")


    def _effect_readback_dispatch_conn(
        self, conn: sqlite3.Connection, dispatch_id: str,
    ) -> tuple[sqlite3.Row, sqlite3.Row]:
        dispatch = self._get_dispatch_row(conn, dispatch_id)
        if self._get_task_row(conn, dispatch["task_id"])["current_dispatch_id"] != dispatch_id:
            raise ConflictError("Effect readback requires the current dispatch")
        if not conn.execute(
            "SELECT 1 FROM workspace_claims WHERE dispatch_id = ? AND generation = ? AND state = 'active'",
            (dispatch_id, dispatch["generation"]),
        ).fetchone():
            raise ConflictError("Effect readback requires an active workspace claim")
        workspace = self._workspace_row(conn, dispatch["workspace_id"])
        if workspace["generation"] != dispatch["generation"]:
            raise ConflictError("Effect readback requires the current workspace generation")
        return dispatch, workspace


    def effect_request(
        self, dispatch_id: str, effect_id: str, key: str, *, args_digest: str | None = None, readback: bool = False,
    ) -> tuple[effects.EffectRequest, dict[str, Any]]:
        self._outcome_coordinator()
        effect_id = validate_safe_id(effect_id, "effect_id")
        key = effects.effect_key(key)
        with self._connect() as conn:
            intent, last = self._effect_rows_conn(conn, dispatch_id, effect_id)
            binding = json.loads(intent["intent_json"])
            if binding.get("mode") != "managed":
                raise BlockedError("A broker-managed effect intent is required")
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            effect = self._frozen_effect(self._outcome_spec_conn(conn, dispatch), effect_id)
            params = effect.get("params", {})
            if (
                intent["idempotency_key"] != key or outcome.digest(binding) != intent["intent_sha"]
                or binding["definition_sha"] != outcome.digest(effect)
                or binding["args_digest"] != outcome.digest(params)
                or binding["spec_sha"] != dispatch["spec_sha"] or binding["generation"] != dispatch["generation"]
                or (args_digest is not None and outcome.require_digest(args_digest, "args_digest") != binding["args_digest"])
            ):
                raise ConflictError("Effect request has a different binding")
            if readback and last["state"] not in ("confirmed", "failed"):
                self._effect_readback_dispatch_conn(conn, dispatch_id)
            return effects.EffectRequest(
                dispatch_id, effect_id, intent["intent_sha"], key, effect["kind"], effect["target"],
                effect["action"], effect["risk"], params,
            ), self._outcome_json_row(last, "event_json")


    def _begin_effect(self, request: effects.EffectRequest) -> tuple[dict[str, Any], bool]:
        self._outcome_coordinator()
        if getattr(self._tx_local, "conn", None) is not None:
            raise ConflictError("Effect execution requires a standalone transaction")
        dispatch_id, effect_id = request.dispatch_id, request.effect_id
        with self._connect(write=True) as conn:
            current_request, last = self.effect_request(dispatch_id, effect_id, request.idempotency_key)
            if request != current_request:
                raise ConflictError("Effect request has a different binding")
            if last["state"] not in ("planned", "approved"):
                return last, False
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            self._assert_workspace_identity(workspace)
            intent, _ = self._effect_rows_conn(conn, dispatch_id, effect_id)
            binding = json.loads(intent["intent_json"])
            self._assert_effect_action_conn(conn, dispatch, workspace, binding)
            gate = self._get_gate_row(conn, binding["gate_id"])
            if (
                gate["task_id"] != dispatch["task_id"] or gate["status"] != "resolved"
                or gate["resolution"] != "approve" or self._open_gate_ids(conn, dispatch["task_id"])
            ):
                raise BlockedError("Effect requires its own resolved approval gate and no open task gates")
            self._assert_independent_actor_conn(conn, dispatch_id, gate["resolved_by"])
            if self._effect_expiry(binding) <= _db_datetime().now(timezone.utc):
                raise BlockedError("Effect approval expired")
            calls = conn.execute(
                "SELECT COUNT(*) FROM effect_events WHERE dispatch_id = ? AND effect_id = ? "
                "AND state = 'in_flight' AND observation_floor IS NOT NULL",
                (dispatch_id, effect_id),
            ).fetchone()[0]
            if calls >= binding["max_calls"]:
                raise BlockedError("Effect call limit exhausted")
            if last["state"] == "planned":
                self._append_effect_event_conn(conn, intent, "approved", gate["resolved_by"], {
                    "intent_sha": intent["intent_sha"], "gate_id": gate["gate_id"],
                    "expires_at": binding["expires_at"], "max_calls": binding["max_calls"],
                })
            floor = conn.execute("SELECT COALESCE(MAX(id), 0) FROM observations").fetchone()[0]
            return self._append_effect_event_conn(conn, intent, "in_flight", request.kind, {
                "intent_sha": request.intent_sha, "call": calls + 1,
            }, observation_floor=floor), True


    def _note_effect_response(
        self, request: effects.EffectRequest, start_id: int, reason: str, audit_sha: str | None,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        with self._connect(write=True) as conn:
            intent, last = self._effect_rows_conn(conn, request.dispatch_id, request.effect_id)
            if last["id"] != start_id or last["state"] != "in_flight":
                raise ConflictError("Effect invocation changed before recording its response")
            state = "unknown" if reason == "response_lost" else "in_flight"
            return self._append_effect_event_conn(conn, intent, state, request.kind, {
                "intent_sha": request.intent_sha, "reason": reason, "audit_id_digest": audit_sha,
            })


    def _replay_effect_readback(self, last: dict[str, Any]) -> dict[str, Any]:
        with self._connect() as conn:
            observation = conn.execute("SELECT * FROM observations WHERE id = ?", (last["observation_id"],)).fetchone()
            return dict(last, replayed=True, observation=self._outcome_json_row(observation, "payload_json"))


    def _record_effect_readback(
        self, request: effects.EffectRequest, expected_event_id: int, state: str, audit_sha: str | None, *,
        reconcile: bool,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        with self._connect(write=True) as conn:
            dispatch, _ = self._effect_readback_dispatch_conn(conn, request.dispatch_id)
            intent, last = self._effect_rows_conn(conn, request.dispatch_id, request.effect_id)
            if last["id"] != expected_event_id or last["state"] not in ("in_flight", "unknown"):
                raise ConflictError("Effect invocation changed before recording readback")
            now = utc_now_iso()
            conn.execute(
                "INSERT INTO outcomes (dispatch_id, completion, declared_json, state, revision, created_at, updated_at) "
                "VALUES (?, 'unknown', ?, 'pending', 1, ?, ?) ON CONFLICT(dispatch_id) DO NOTHING",
                (request.dispatch_id, '{"items":[]}', now, now),
            )
            spec = self._outcome_spec_conn(conn, dispatch)
            declared = self._outcome_row(conn, request.dispatch_id)
            payload = {
                **request.binding(), "effect_id": request.effect_id, "result": state, "audit_id_digest": audit_sha,
            }
            observation = self._append_observation_conn(
                conn, declared, spec, f"$effect:{request.effect_id}", effects.READBACK_COLLECTOR, "1", payload, None,
                deduplicate=True,
            )
            event = self._outcome_json_row(last, "event_json")
            if reconcile:
                next_state = {"applied": "confirmed", "not_applied": "failed", "unknown": "unknown"}[state]
                if next_state != last["state"] or last["observation_id"] != observation["id"]:
                    event = self._append_effect_event_conn(
                        conn, intent, next_state, effects.READBACK_COLLECTOR,
                        {"intent_sha": request.intent_sha, "audit_id_digest": audit_sha},
                        observation_id=observation["id"],
                    )
            return {**event, "observation": observation}


    def report_unmediated_effect(
        self, dispatch_id: str, effect_id: str, *, launch_token: str | None = None,
    ) -> dict[str, Any]:
        if launch_token is None:
            self._outcome_coordinator()
        effect_id = validate_safe_id(effect_id, "effect_id")
        with self._connect(write=True) as conn:
            dispatch, _ = self._active_outcome_dispatch(
                conn, dispatch_id, authenticate_worker=launch_token is not None, launch_token=launch_token,
            )
            spec = self._outcome_spec_conn(conn, dispatch)
            frozen = next((item for item in spec["effects"] if item["id"] == effect_id), {})
            row_id = f"$unmediated:{effect_id}"
            try:
                _, event = self._effect_rows_conn(conn, dispatch_id, row_id)
            except NotFoundError:
                intent = self._insert_effect_intent_conn(
                    conn, dispatch_id, row_id, f"$unmediated:{outcome.digest([dispatch_id, effect_id])}", {
                        "mode": "unmediated", "effect_id": effect_id, "risk": frozen.get("risk", "high"),
                        "target": frozen.get("target"), "action": frozen.get("action"),
                        "spec_sha": dispatch["spec_sha"], "generation": dispatch["generation"],
                    },
                )
                return self._append_effect_event_conn(
                    conn, intent, "unmediated", dispatch_id if launch_token is not None else "coordinator", {},
                )
            return self._outcome_json_row(event, "event_json")


    @staticmethod
    def _effect_expiry(payload: dict[str, Any]) -> datetime:
        raw = payload.get("expires_at")
        if not isinstance(raw, str):
            raise ValidationError("Effect approval requires an expires_at timestamp")
        try:
            expiry = _db_datetime().fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValidationError("Invalid effect approval expiry") from exc
        if expiry.tzinfo is None:
            raise ValidationError("Effect approval expiry requires a timezone")
        return expiry


    def record_effect_event(
        self, dispatch_id: str, effect_id: str, state: str, actor: str, *,
        payload: dict[str, Any] | None = None, observation_id: int | None = None, launch_token: str | None = None,
    ) -> dict[str, Any]:
        if state != "unmediated":
            raise ConflictError("Managed effect transitions require the broker and independent readback")
        if payload or observation_id is not None:
            raise ValidationError("Direct effect reports accept only the effect ID")
        return self.report_unmediated_effect(dispatch_id, effect_id, launch_token=launch_token)


    def _list_effects_conn(self, conn: sqlite3.Connection, dispatch_id: str) -> list[dict[str, Any]]:
        return [
            {
                **self._outcome_json_row(intent, "intent_json"),
                "events": [
                    self._outcome_json_row(event, "event_json") for event in conn.execute(
                        "SELECT * FROM effect_events WHERE dispatch_id = ? AND effect_id = ? ORDER BY id",
                        (dispatch_id, intent["effect_id"]),
                    )
                ],
            }
            for intent in conn.execute(
                "SELECT * FROM effect_intents WHERE dispatch_id = ? ORDER BY effect_id", (dispatch_id,),
            )
        ]


    def list_effects(self, dispatch_id: str) -> list[dict[str, Any]]:
        with self._connect() as conn:
            self._get_dispatch_row(conn, dispatch_id)
            return self._list_effects_conn(conn, dispatch_id)


    def _settlement_replay_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, decision: str, input_sha: str,
    ) -> dict[str, Any] | None:
        if self._get_task_row(conn, dispatch["task_id"])["current_dispatch_id"] != dispatch["dispatch_id"]:
            raise ConflictError("Settlement requires the current dispatch")
        existing = conn.execute(
            "SELECT * FROM outcome_settlements WHERE dispatch_id = ?", (dispatch["dispatch_id"],),
        ).fetchone()
        if existing is None:
            return None
        if existing["decision"] != decision or existing["input_sha"] != input_sha:
            raise ConflictError("Dispatch already settled with a different decision or input")
        return json.loads(existing["result_json"])


    @staticmethod
    def _store_outcome_settlement(
        conn: sqlite3.Connection, dispatch_id: str, decision: str, input_sha: str,
        result: dict[str, Any], now: str,
    ) -> None:
        conn.execute(
            "INSERT INTO outcome_settlements (dispatch_id, decision, input_sha, result_json, created_at) "
            "VALUES (?, ?, ?, ?, ?)", (dispatch_id, decision, input_sha, outcome.canonical_json(result), now),
        )


    def _require_outcome_evidence_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, declared: sqlite3.Row,
        spec: dict[str, Any], evidence: dict[str, Any],
    ) -> None:
        completion = declared["completion"]
        if completion != "complete" and not (completion == "no_op" and spec["allow_no_op"]):
            raise BlockedError(f"Completion {completion!r} is not eligible for finish")
        declared_items = {item["id"]: item for item in json.loads(declared["declared_json"])["items"]}
        observations = self._latest_observations_conn(conn, declared)
        for item in spec["required_outcomes"]:
            item_id = item["id"]
            observed = observations.get(item_id)
            if item_id not in declared_items or observed is None or observed["error"] is not None:
                raise BlockedError(f"Required outcome {item_id!r} needs a successful observation")
            if declared_items[item_id].get("digest", observed["digest"]) != observed["digest"]:
                raise BlockedError(f"Observation digest does not match declared outcome {item_id!r}")
        if completion == "no_op":
            if not observations:
                raise BlockedError("no_op requires independent observation of zero change")
            for observed in observations.values():
                payload = json.loads(observed["payload_json"])
                if observed["error"] is not None or not isinstance(payload, dict) or payload.get("no_change") is not True:
                    raise BlockedError("no_op requires independent observation of zero change for every outcome")
        latest_reviews = {
            review["check_id"]: review for review in evidence["reviews"]
            if review["subject_digest"] == evidence["subject_digest"]
        }
        for check in spec["checks"]:
            if not check["required"]:
                continue
            review = latest_reviews.get(check["id"])
            if review is None or review["verdict"] != "pass":
                raise BlockedError(f"Required check {check['id']!r} needs a current passing review")
            self._assert_independent_actor_conn(conn, dispatch["dispatch_id"], review["reviewer"])
        disposition = evidence["effect_disposition"]
        if disposition["unknown"]:
            raise BlockedError("Effects with unknown or in-flight disposition require independent reconciliation")
        if completion == "no_op" and (evidence["effects"] or disposition["applied"]):
            raise BlockedError("no_op cannot settle recorded effects")
        if completion == "complete":
            results = self._effect_results_conn(conn, dispatch)
            if any(result.get("compensates") and result["status"] == "applied" for result in results.values()):
                raise BlockedError("Confirmed compensation requires partial or rejected settlement")
            for effect in spec["effects"]:
                if effect.get("params", {}).get("compensates"):
                    continue
                result = results[effect["id"]]
                if result["status"] != "applied" or result["definition_sha"] != outcome.digest(effect):
                    raise BlockedError(f"Effect {effect['id']!r} lacks confirmed independent readback")


    def finish_outcome_dispatch(self, dispatch_id: str, *, seal: str, notes: str) -> dict[str, Any]:
        self._outcome_coordinator()
        notes = _require_non_empty_str(notes, "notes")
        outcome.require_digest(seal, "seal")
        input_sha = outcome.digest({"seal": seal, "notes": notes})
        with self._connect(write=False) as conn:
            # A concurrent finish can release the worker after a replay miss.
            # Pin one snapshot until _connect exits, then recheck under the
            # write lock after the OS and collector checks. Reuse a caller's transaction.
            if not conn.in_transaction:
                conn.execute("BEGIN")
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            replay = self._settlement_replay_conn(conn, dispatch, "accepted", input_sha)
            if replay is not None:
                return replay
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            task_id, run_id = dispatch["task_id"], dispatch["run_id"]
            if self._get_run_row(conn, run_id)["status"] != "active":
                raise ConflictError("Finish requires an active run")
            worker = self._outcome_worker_row(conn, dispatch_id)
            if worker is None or worker["status"] != "exited" or (
                worker["exit_code"] != 0 or worker["termination_reason"] != "normal_exit"
            ):
                raise ConflictError("Finish requires a worker with a normal zero exit")
            spec = self._outcome_spec_conn(conn, dispatch)
            receipt = conn.execute("SELECT * FROM receipts WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
            if receipt is None:
                if not self._outcome_receipt_optional(dispatch, spec):
                    raise BlockedError("Finish requires a succeeded receipt authenticated by the launch token")
            elif receipt["outcome"] != "succeeded" or receipt["launch_token_sha"] != outcome.digest(dispatch["launch_token"]):
                raise BlockedError("Finish requires a succeeded receipt authenticated by the launch token")
            if self._open_gate_ids(conn, task_id):
                raise BlockedError("Finish requires all task gates resolved")
            upstream = self._upstream_dispatch_snapshot_conn(conn, task_id)
            if self._unmet_dependencies(conn, task_id) or upstream != json.loads(dispatch["upstream_dispatches_json"]):
                raise BlockedError("Finish requires unchanged, completed upstream dependencies")
            declared = self._outcome_row(conn, dispatch_id)
            evidence = self._outcome_evidence_conn(conn, dispatch, declared)
            self._require_outcome_evidence_conn(conn, dispatch, declared, spec, evidence)
            if evidence["candidate_seal"] != seal:
                raise ConflictError("Finish seal does not match the current evidence")
            drift_checks = self._prepare_collector_drift_conn(conn, dispatch, workspace, declared, spec)
            pre_declared_rev = declared["revision"]
            pre_ws_gen = workspace["generation"]

        self._require_outcome_worker_exit(worker)
        self._assert_workspace_identity(workspace)
        with self._connect(write=False) as conn:
            self._assert_outcome_launch_binding(conn, dispatch, workspace)
        self._run_collector_drift_checks(drift_checks)

        with self._connect(write=True) as conn:
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            replay = self._settlement_replay_conn(conn, dispatch, "accepted", input_sha)
            if replay is not None:
                return replay
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            if workspace["generation"] != pre_ws_gen:
                raise ConflictError("Workspace generation changed during finish verification")
            task_id, run_id = dispatch["task_id"], dispatch["run_id"]
            if self._get_run_row(conn, run_id)["status"] != "active":
                raise ConflictError("Finish requires an active run")
            worker = self._outcome_worker_row(conn, dispatch_id)
            if worker is None or worker["status"] != "exited" or (
                worker["exit_code"] != 0 or worker["termination_reason"] != "normal_exit"
            ):
                raise ConflictError("Finish requires a worker with a normal zero exit")
            spec = self._outcome_spec_conn(conn, dispatch)
            receipt = conn.execute("SELECT * FROM receipts WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
            if receipt is None:
                if not self._outcome_receipt_optional(dispatch, spec):
                    raise BlockedError("Finish requires a succeeded receipt authenticated by the launch token")
            elif receipt["outcome"] != "succeeded" or receipt["launch_token_sha"] != outcome.digest(dispatch["launch_token"]):
                raise BlockedError("Finish requires a succeeded receipt authenticated by the launch token")
            if self._open_gate_ids(conn, task_id):
                raise BlockedError("Finish requires all task gates resolved")
            upstream = self._upstream_dispatch_snapshot_conn(conn, task_id)
            if self._unmet_dependencies(conn, task_id) or upstream != json.loads(dispatch["upstream_dispatches_json"]):
                raise BlockedError("Finish requires unchanged, completed upstream dependencies")
            self._assert_outcome_launch_binding(conn, dispatch, workspace)
            declared = self._outcome_row(conn, dispatch_id)
            if declared["revision"] != pre_declared_rev:
                raise ConflictError("Outcome declaration changed during finish verification")
            evidence = self._outcome_evidence_conn(conn, dispatch, declared)
            self._require_outcome_evidence_conn(conn, dispatch, declared, spec, evidence)
            if evidence["candidate_seal"] != seal:
                raise ConflictError("Finish seal does not match the current evidence")

            now = utc_now_iso()
            conn.execute(
                "UPDATE outcomes SET state = 'sealed', seal = ?, updated_at = ? WHERE dispatch_id = ?",
                (seal, now, dispatch_id),
            )
            result = self._complete_outcome_conn(conn, dispatch, seal, notes, now, worker_id=worker["worker_id"])
            self._store_outcome_settlement(conn, dispatch_id, "accepted", input_sha, result, now)
            return result


    def _complete_outcome_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, seal: str, notes: str, now: str,
        *, worker_id: str | None,
    ) -> dict[str, Any]:
        dispatch_id, task_id, run_id = dispatch["dispatch_id"], dispatch["task_id"], dispatch["run_id"]
        conn.execute(
            "UPDATE dispatches SET status = 'completed', ended_at = COALESCE(ended_at, ?), "
            "failure_count = 0, last_failure = NULL, "
            "progress_note = NULL, progress_updated_at = NULL WHERE dispatch_id = ?", (now, dispatch_id),
        )
        conn.execute(
            "UPDATE tasks SET status = 'completed', verification_status = 'verified', verification_notes = ?, "
            "pre_block_status = NULL, updated_at = ? WHERE task_id = ? AND current_dispatch_id = ?",
            (notes, now, task_id, dispatch_id),
        )
        conn.execute(
            "UPDATE receipts SET verification_status = 'verified', verification_notes = ?, "
            "verified_at = ? WHERE dispatch_id = ?", (notes, now, dispatch_id),
        )
        self._close_questions_for_dispatch_conn(conn, dispatch_id, now=now)
        if worker_id is not None:
            self.release_worker(worker_id)
        claim = self._release_workspace_conn(conn, dispatch, now)
        unblocked = self._recompute_readiness_conn(conn, run_id)
        message = self._send_message_conn(
            conn, run_id, "worker_done", task_id=task_id, dispatch_id=dispatch_id,
            subject="Accepted outcome", body=notes, payload={"decision": "accepted", "seal": seal},
        )
        return {
            "dispatch_id": dispatch_id, "task_id": task_id, "run_id": run_id,
            "decision": "accepted", "seal": seal, "verification_status": "verified",
            "workspace_claim": claim, "worker_released": True,
            "unblocked_tasks": unblocked, "message": message,
        }


    def reject_dispatch(
        self, dispatch_id: str, *, reason: str, actor: str = DEFAULT_COORDINATOR_RECIPIENT,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        reason = _require_non_empty_str(reason, "reason")
        actor = _require_non_empty_str(actor, "actor")
        input_sha = outcome.digest({"reason": reason, "actor": actor})
        with self._connect(write=True) as conn:
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            replay = self._settlement_replay_conn(conn, dispatch, "rejected", input_sha)
            if replay is not None:
                return replay
            self._active_outcome_dispatch(conn, dispatch_id)
            self._assert_independent_actor_conn(conn, dispatch_id, actor)
            now = utc_now_iso()
            result = self._reject_outcome_conn(conn, dispatch, reason, actor, now)
            self._store_outcome_settlement(conn, dispatch_id, "rejected", input_sha, result, now)
            return result


    def _reject_outcome_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, reason: str, actor: str, now: str,
    ) -> dict[str, Any]:
        dispatch_id = dispatch["dispatch_id"]
        task_id, run_id = dispatch["task_id"], dispatch["run_id"]
        status = "circuit_broken" if dispatch["failure_count"] >= DEFAULT_CIRCUIT_BREAK_FAILURES else "failed"
        conn.execute(
            "UPDATE dispatches SET status = ?, ended_at = COALESCE(ended_at, ?), last_failure = ?, "
            "progress_note = NULL, progress_updated_at = NULL WHERE dispatch_id = ?",
            (status, now, reason, dispatch_id),
        )
        # Keep an open gate effective while recording the rejection as the task's restored status.
        conn.execute(
            "UPDATE tasks SET status = CASE WHEN status = 'blocked' THEN 'blocked' ELSE 'failed' END, "
            "pre_block_status = CASE WHEN status = 'blocked' THEN 'failed' ELSE NULL END, "
            "verification_status = 'unverified', verification_notes = NULL, updated_at = ? "
            "WHERE task_id = ? AND current_dispatch_id = ?",
            (now, task_id, dispatch_id),
        )
        self._close_questions_for_dispatch_conn(conn, dispatch_id, now=now)
        message = self._send_message_conn(
            conn, run_id, "info", sender=actor, task_id=task_id, dispatch_id=dispatch_id,
            subject="Rejected outcome", body=reason,
            payload={"decision": "rejected", "reason": reason, "generation": dispatch["generation"]},
        )
        return {
            "dispatch_id": dispatch_id, "decision": "rejected", "reason": reason,
            "actor": actor, "message": message,
            "effect_disposition": self._effect_disposition(self._effect_results_conn(conn, dispatch)),
        }

