"""SQLite schema definitions, validation, migrations, and upgrade recovery."""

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

_SQLITE_IN_CHUNK = 500
_VERIFIED_SCHEMA_LOCK = threading.Lock()
_VERIFIED_SCHEMA_CACHE: set[tuple[str, int, int, int, int, int]] = set()
_MAX_VERIFIED_SCHEMA_CACHE = 256

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")

_ACTIVE_WORKER_STATUSES = ACTIVE_WORKER_STATUSES
_ALLOWED_WORKER_UPDATE_FIELDS = frozenset(
    {
        "pid",
        "pgid",
        "supervisor_pid",
        "status",
        "exit_code",
        "termination_reason",
        "prompt_prefix",
        "stalled_alerted",
        "last_heartbeat_at",
        "last_log_size",
        "last_result_size",
        "started_at",
        "ended_at",
        "released_at",
        "termination_pending",
        "exit_confirmed_at",
        "process_start_token",
    }
)

_LEGAL_WORKER_TRANSITIONS: dict[str, frozenset[str]] = {
    "starting": frozenset({"starting", "running", "exited", "stopped", "timed_out", "abandoned"}),
    "running": frozenset({"running", "stalled", "exited", "stopped", "timed_out", "abandoned"}),
    "stalled": frozenset({"stalled", "running", "exited", "stopped", "timed_out", "abandoned"}),
    "exited": frozenset({"exited", "released"}),
    "stopped": frozenset({"stopped", "released"}),
    "timed_out": frozenset({"timed_out", "released"}),
    "abandoned": frozenset({"abandoned", "released"}),
    "released": frozenset({"released"}),
}

_LEGAL_DISPATCH_TRANSITIONS: dict[str, frozenset[str]] = {
    "created": frozenset(
        {"created", "running", "completed", "failed", "stopped", "unverified", "circuit_broken"}
    ),
    "running": frozenset(
        {"running", "stalled", "completed", "failed", "stopped", "unverified", "circuit_broken"}
    ),
    "stalled": frozenset(
        {"stalled", "running", "completed", "failed", "stopped", "unverified", "circuit_broken"}
    ),
    "completed": frozenset({"completed"}),
    "failed": frozenset({"failed"}),
    "stopped": frozenset({"stopped"}),
    "unverified": frozenset({"unverified"}),
    "circuit_broken": frozenset({"circuit_broken"}),
}


def _db_datetime() -> type[datetime]:
    """Return mao.db.datetime so test patches on the facade apply to store mixins."""
    db_mod = sys.modules.get("mao.db")
    return getattr(db_mod, "datetime", datetime) if db_mod is not None else datetime


def _is_dispatch_circuit_broken(row: sqlite3.Row) -> bool:
    """Return True when a dispatch blocks retries under the 3-strike circuit breaker."""
    return row["status"] == "circuit_broken" or (
        row["status"] == "unverified"
        and int(row["failure_count"]) >= DEFAULT_CIRCUIT_BREAK_FAILURES
    )


def _format_breaker_error(
    *, task_id: str, disp_row: sqlite3.Row, retry_of: str | None = None
) -> BlockedError:
    disp_id = disp_row["dispatch_id"]
    fc = int(disp_row["failure_count"])
    last_err = disp_row["last_failure"] or "unknown"
    details: dict[str, Any] = {
        "task_id": task_id,
        "dispatch_id": disp_id,
        "status": disp_row["status"],
        "failure_count": fc,
        "last_failure": disp_row["last_failure"],
    }
    if retry_of is not None:
        details["retry_of"] = retry_of
    if disp_row["status"] == "unverified":
        return BlockedError(
            f"Task {task_id!r} has reached {fc} consecutive failure(s) on unverified "
            f"dispatch {disp_id!r} (last error: {last_err}); ingest its completion receipt "
            "via 'mao receipt ingest' or reopen the task explicitly before retrying.",
            details=details,
        )
    return BlockedError(
        f"Task {task_id!r} is circuit-broken on dispatch {disp_id!r} after "
        f"{fc} consecutive failure(s) (last error: {last_err}); "
        f"reopen task {task_id!r} explicitly before starting a fresh attempt.",
        details=details,
    )

_DISPATCH_BINDING_COLUMNS = (
    "spec_version", "spec_sha", "task_md_sha", "workspace_id",
    "generation", "launch_spec_hash",
)
_DISPATCHES_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS dispatches (
        dispatch_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        attempt INTEGER NOT NULL CHECK(attempt >= 1),
        retry_of TEXT REFERENCES dispatches(dispatch_id),
        change_summary TEXT NOT NULL DEFAULT '',
        task_dir TEXT NOT NULL,
        brief_path TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('created','running','completed','failed','stopped','stalled','unverified','circuit_broken')),
        failure_count INTEGER NOT NULL DEFAULT 0 CHECK(failure_count >= 0),
        last_failure TEXT,
        progress_note TEXT,
        progress_updated_at TEXT,
        created_at TEXT NOT NULL,
        started_at TEXT,
        ended_at TEXT,
        launch_token TEXT,
        upstream_dispatches_json TEXT,
        prior_worker_override INTEGER NOT NULL DEFAULT 0 CHECK(prior_worker_override IN (0, 1)),
        prior_worker_override_json TEXT,
        spec_version INTEGER CHECK(spec_version > 0),
        spec_sha TEXT CHECK(length(spec_sha) = 64),
        task_md_sha TEXT CHECK(length(task_md_sha) = 64),
        workspace_id TEXT REFERENCES workspaces(id),
        generation INTEGER CHECK(generation > 0),
        launch_spec_hash TEXT CHECK(length(launch_spec_hash) = 64),
        launch_spec_json TEXT,
        FOREIGN KEY (task_id, spec_version) REFERENCES task_specs(task_id, version),
        CHECK(spec_version IS NOT NULL AND spec_sha IS NOT NULL AND task_md_sha IS NOT NULL
              AND workspace_id IS NOT NULL AND generation IS NOT NULL AND launch_spec_hash IS NOT NULL
              AND launch_token IS NOT NULL AND upstream_dispatches_json IS NOT NULL)
    )
"""

_WORKERS_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS workers (
        worker_id TEXT PRIMARY KEY,
        dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id),
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        adapter TEXT NOT NULL CHECK(adapter IN ('claude','agy','codex','generic')),
        host TEXT NOT NULL DEFAULT 'local',
        workdir TEXT NOT NULL,
        model TEXT,
        effort TEXT,
        permission_mode TEXT,
        allowed_tools_json TEXT NOT NULL DEFAULT '[]',
        disallowed_tools_json TEXT NOT NULL DEFAULT '[]',
        skip_permissions INTEGER NOT NULL DEFAULT 0,
        timeout_sec INTEGER NOT NULL CHECK(timeout_sec > 0),
        stall_timeout_sec INTEGER NOT NULL CHECK(stall_timeout_sec > 0),
        command_json TEXT NOT NULL,
        prompt_prefix TEXT,
        pid INTEGER,
        pgid INTEGER,
        supervisor_pid INTEGER,
        log_file TEXT NOT NULL,
        result_file TEXT,
        status TEXT NOT NULL CHECK(status IN ('starting','running','exited','stopped','timed_out','stalled','released','abandoned')),
        exit_code INTEGER,
        termination_reason TEXT,
        stalled_alerted INTEGER NOT NULL DEFAULT 0,
        last_heartbeat_at TEXT,
        last_log_size INTEGER NOT NULL DEFAULT 0,
        last_result_size INTEGER NOT NULL DEFAULT 0,
        started_at TEXT,
        ended_at TEXT,
        released_at TEXT,
        created_at TEXT,
        termination_pending INTEGER NOT NULL DEFAULT 0 CHECK(termination_pending IN (0, 1)),
        exit_confirmed_at TEXT,
        process_start_token TEXT,
        worktree_claim_id INTEGER REFERENCES worktree_claims(claim_id)
    )
"""

_EFFECT_EVENTS_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS effect_events (
        id INTEGER PRIMARY KEY,
        dispatch_id TEXT NOT NULL,
        effect_id TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('planned','approved','in_flight','confirmed','failed','unknown',
                                           'unmediated','succeeded','verified')),
        actor TEXT NOT NULL,
        event_json TEXT NOT NULL,
        observation_id INTEGER REFERENCES observations(id),
        observation_floor INTEGER CHECK(observation_floor >= 0),
        created_at TEXT NOT NULL,
        FOREIGN KEY (dispatch_id, effect_id) REFERENCES effect_intents(dispatch_id, effect_id)
    )
    """

_OUTCOME_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS task_specs (
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        version INTEGER NOT NULL CHECK(version > 0),
        spec_json TEXT NOT NULL,
        spec_sha TEXT NOT NULL CHECK(length(spec_sha) = 64),
        created_at TEXT NOT NULL,
        PRIMARY KEY (task_id, version)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS workspaces (
        id TEXT PRIMARY KEY,
        kind TEXT NOT NULL CHECK(kind IN ('task_dir','existing_dir','git_worktree','remote_host','container')),
        host TEXT NOT NULL,
        root TEXT NOT NULL,
        identity_json TEXT NOT NULL,
        generation INTEGER NOT NULL CHECK(generation > 0),
        provider TEXT NOT NULL,
        provider_version TEXT NOT NULL,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS workspace_claims (
        workspace_id TEXT NOT NULL REFERENCES workspaces(id),
        dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id),
        generation INTEGER NOT NULL CHECK(generation > 0),
        state TEXT NOT NULL CHECK(state IN ('active','released')),
        claimed_at TEXT NOT NULL,
        released_at TEXT,
        CHECK((state = 'active') = (released_at IS NULL)),
        PRIMARY KEY (workspace_id, dispatch_id, generation)
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_workspace_claims_active
    ON workspace_claims(workspace_id) WHERE state = 'active'
    """,
    """
    CREATE TABLE IF NOT EXISTS workspace_baselines (
        dispatch_id TEXT PRIMARY KEY REFERENCES workspace_claims(dispatch_id),
        root TEXT NOT NULL,
        payload_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS outcome_merge_checks (
        plan_key TEXT PRIMARY KEY,
        payload_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS outcomes (
        dispatch_id TEXT PRIMARY KEY REFERENCES dispatches(dispatch_id),
        completion TEXT NOT NULL CHECK(completion IN ('complete','no_op','partial','failed','unknown')),
        declared_json TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('pending','collecting','observed','collection_error','sealed')),
        revision INTEGER NOT NULL CHECK(revision > 0),
        seal TEXT CHECK(length(seal) = 64),
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS observations (
        id INTEGER PRIMARY KEY,
        dispatch_id TEXT NOT NULL REFERENCES outcomes(dispatch_id),
        item_id TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK(revision > 0),
        collector TEXT NOT NULL,
        collector_version TEXT NOT NULL,
        digest TEXT NOT NULL CHECK(length(digest) = 64),
        payload_json TEXT NOT NULL,
        error TEXT,
        created_at TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_observations_dispatch ON observations(dispatch_id, id)",
    """
    CREATE TRIGGER IF NOT EXISTS observations_no_replace BEFORE INSERT ON observations
    WHEN EXISTS (SELECT 1 FROM observations WHERE id = NEW.id)
    BEGIN SELECT RAISE(ABORT, 'observations are append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS observations_no_update BEFORE UPDATE ON observations
    BEGIN SELECT RAISE(ABORT, 'observations are append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS observations_no_delete BEFORE DELETE ON observations
    BEGIN SELECT RAISE(ABORT, 'observations are append-only'); END
    """,
    """
    CREATE TABLE IF NOT EXISTS reviews (
        id INTEGER PRIMARY KEY,
        dispatch_id TEXT NOT NULL REFERENCES outcomes(dispatch_id),
        check_id TEXT NOT NULL,
        subject_digest TEXT NOT NULL CHECK(length(subject_digest) = 64),
        reviewer TEXT NOT NULL CHECK(reviewer != dispatch_id),
        verdict TEXT NOT NULL CHECK(verdict IN ('pass','fail','waived')),
        notes TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_reviews_dispatch ON reviews(dispatch_id, id)",
    """
    CREATE TABLE IF NOT EXISTS effect_intents (
        dispatch_id TEXT NOT NULL REFERENCES dispatches(dispatch_id),
        effect_id TEXT NOT NULL,
        intent_json TEXT NOT NULL,
        intent_sha TEXT NOT NULL CHECK(length(intent_sha) = 64),
        idempotency_key TEXT NOT NULL UNIQUE,
        created_at TEXT NOT NULL,
        PRIMARY KEY (dispatch_id, effect_id)
    )
    """,
    _EFFECT_EVENTS_TABLE_SQL,
    "CREATE INDEX IF NOT EXISTS idx_effect_events_intent ON effect_events(dispatch_id, effect_id, id)",
    """
    CREATE TABLE IF NOT EXISTS outcome_settlements (
        dispatch_id TEXT PRIMARY KEY REFERENCES dispatches(dispatch_id),
        decision TEXT NOT NULL CHECK(decision IN ('accepted','rejected')),
        input_sha TEXT NOT NULL CHECK(length(input_sha) = 64),
        result_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
)

_QUESTIONS_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS questions (
        question_id TEXT PRIMARY KEY,
        message_id TEXT NOT NULL UNIQUE REFERENCES messages(message_id),
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        task_id TEXT REFERENCES tasks(task_id),
        dispatch_id TEXT REFERENCES dispatches(dispatch_id),
        asker TEXT NOT NULL,
        recipient TEXT NOT NULL,
        question TEXT NOT NULL,
        options_json TEXT NOT NULL DEFAULT '[]',
        status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','answered','closed')),
        answer_message_id TEXT REFERENCES messages(message_id),
        answer_body TEXT,
        answered_by TEXT,
        created_at TEXT NOT NULL,
        answered_at TEXT,
        closed_at TEXT
    )
"""

_MUTATION_RECEIPTS_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS mutation_receipts (
        request_id TEXT PRIMARY KEY,
        method TEXT NOT NULL,
        payload_hash TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('pending','completed')),
        response_json TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
"""

_WORKTREES_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS worktrees (
        worktree_id TEXT PRIMARY KEY,
        repo_root TEXT NOT NULL,
        git_common_dir TEXT NOT NULL,
        worktree_path TEXT NOT NULL,
        branch TEXT NOT NULL,
        base_ref TEXT NOT NULL,
        base_commit TEXT NOT NULL,
        host TEXT NOT NULL DEFAULT 'local' CHECK(host = 'local'),
        status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('creating','active','stale','removing','removed','reconcile_needed')),
        retained INTEGER NOT NULL DEFAULT 0 CHECK(retained IN (0, 1)),
        retain_reason TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        removed_at TEXT
    )
"""

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS runs (
        run_id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        objective TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL CHECK(status IN ('active','stopped','completed')),
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS tasks (
        task_id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        slug TEXT NOT NULL,
        title TEXT NOT NULL,
        brief_path TEXT NOT NULL,
        task_dir TEXT NOT NULL,
        result_file TEXT,
        status TEXT NOT NULL CHECK(status IN ('pending','ready','dispatched','running','completed','failed','blocked')),
        pre_block_status TEXT,
        current_dispatch_id TEXT,
        verification_status TEXT NOT NULL DEFAULT 'unverified' CHECK(verification_status IN ('unverified','verified','internal-only')),
        verification_notes TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        UNIQUE(run_id, slug)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS task_dependencies (
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        depends_on_task_id TEXT NOT NULL REFERENCES tasks(task_id),
        PRIMARY KEY (task_id, depends_on_task_id)
    )
    """,
    *_OUTCOME_SCHEMA_STATEMENTS,
    _DISPATCHES_TABLE_SQL,
    _WORKERS_TABLE_SQL,
    """
    CREATE TABLE IF NOT EXISTS messages (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id TEXT NOT NULL UNIQUE,
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        task_id TEXT REFERENCES tasks(task_id),
        dispatch_id TEXT REFERENCES dispatches(dispatch_id),
        recipient TEXT NOT NULL,
        sender TEXT NOT NULL,
        kind TEXT NOT NULL CHECK(kind IN ('worker_done','escalation','question','heartbeat','info')),
        subject TEXT NOT NULL DEFAULT '',
        body TEXT NOT NULL DEFAULT '',
        payload_json TEXT NOT NULL DEFAULT '{}',
        thread_id TEXT,
        reply_to TEXT,
        created_at TEXT NOT NULL,
        acked_at TEXT,
        acked_by TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gates (
        gate_id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        category TEXT NOT NULL CHECK(category IN ('spending','sending','deleting','permissions','direction','other')),
        question TEXT NOT NULL,
        options_json TEXT NOT NULL DEFAULT '[]',
        status TEXT NOT NULL CHECK(status IN ('open','resolved')),
        resolution TEXT,
        resolved_by TEXT,
        resolution_notes TEXT,
        created_at TEXT NOT NULL,
        resolved_at TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS receipts (
        receipt_id TEXT PRIMARY KEY,
        dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id),
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        outcome TEXT NOT NULL CHECK(outcome IN ('succeeded','failed')),
        summary TEXT NOT NULL,
        files_changed_json TEXT NOT NULL DEFAULT '[]',
        remaining_work TEXT NOT NULL DEFAULT '',
        verification_status TEXT NOT NULL DEFAULT 'unverified' CHECK(verification_status IN ('unverified','verified','internal-only')),
        verification_notes TEXT,
        created_at TEXT NOT NULL,
        verified_at TEXT,
        launch_token_sha TEXT CHECK(length(launch_token_sha) = 64)
    )
    """,
    _QUESTIONS_TABLE_SQL,
    _MUTATION_RECEIPTS_TABLE_SQL,
    # v7 through v11 are additive. Both upgrade paths validate these statements
    # against the required objects below before stamping user_version.
    """
    CREATE TABLE IF NOT EXISTS failure_ledger (
        entry_id INTEGER PRIMARY KEY,
        dispatch_id TEXT REFERENCES dispatches(dispatch_id),
        failure_class TEXT NOT NULL CHECK(failure_class IN ('INFRA','QUOTA','TRUNCATION','CONTRACT_VIOLATION','QUALITY')),
        source TEXT NOT NULL CHECK(source IN ('manual','settlement','receipt')),
        reason TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS quota_pools (
        pool_id TEXT PRIMARY KEY,
        max_lanes INTEGER NOT NULL CHECK(max_lanes > 0),
        per_wave_cap INTEGER CHECK(per_wave_cap > 0),
        cooldown_until TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pool_reservations (
        pool_id TEXT NOT NULL REFERENCES quota_pools(pool_id),
        plan_id TEXT NOT NULL,
        wave_id TEXT NOT NULL,
        units INTEGER NOT NULL CHECK(units > 0),
        reserved_at TEXT NOT NULL,
        released_at TEXT,
        PRIMARY KEY (pool_id, plan_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS contracts (
        contract_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        dispatch_id TEXT REFERENCES dispatches(dispatch_id),
        supersedes TEXT UNIQUE REFERENCES contracts(contract_id),
        content_json TEXT NOT NULL,
        contract_hash TEXT NOT NULL CHECK(length(contract_hash) = 64)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS contract_evidence (
        evidence_id INTEGER PRIMARY KEY,
        contract_id TEXT NOT NULL REFERENCES contracts(contract_id),
        evidence_json TEXT NOT NULL,
        tree_json TEXT NOT NULL,
        evidence_hash TEXT NOT NULL CHECK(length(evidence_hash) = 64)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pool_policies (
        pool_id TEXT PRIMARY KEY REFERENCES quota_pools(pool_id) ON DELETE CASCADE,
        scarcity TEXT NOT NULL CHECK(scarcity IN ('low','medium','high')),
        reserve_floor INTEGER NOT NULL CHECK(reserve_floor >= 0),
        account_plan TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS capability_profiles (
        id TEXT PRIMARY KEY,
        content_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS runtime_nodes (
        id TEXT PRIMARY KEY,
        content_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS routing_units (
        id TEXT PRIMARY KEY,
        profile_id TEXT NOT NULL REFERENCES capability_profiles(id),
        node_id TEXT NOT NULL REFERENCES runtime_nodes(id),
        pool_id TEXT NOT NULL REFERENCES quota_pools(pool_id),
        content_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS routing_site (
        singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
        profile TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dispatch_evidence (
        attribution_id INTEGER PRIMARY KEY,
        dispatch_id TEXT NOT NULL REFERENCES dispatches(dispatch_id),
        unit_id TEXT NOT NULL,
        effort TEXT NOT NULL DEFAULT 'default',
        task_family TEXT NOT NULL,
        role TEXT NOT NULL CHECK(role IN ('author','lead_reviewer','adjudicator','executor','research')),
        dimension TEXT NOT NULL CHECK(dimension IN ('coupled_implementation','mechanical_execution','adversarial_review','adjudication','verifiable_research','long_context_multimodal','defect_recall','clean_pass')),
        mode TEXT NOT NULL DEFAULT 'default',
        deadline_seconds REAL CHECK(deadline_seconds IS NULL OR deadline_seconds > 0),
        acceptance_version TEXT,
        difficulty TEXT,
        cli_version TEXT,
        verdict TEXT CHECK(verdict IS NULL OR verdict IN ('verified','refuted','unverified')),
        verdict_source TEXT CHECK(verdict_source IS NULL OR verdict_source IN ('independent_review','blind_adjudication','citation_check','receipt')),
        verdict_at TEXT,
        notes TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL,
        legacy_probe_label INTEGER NOT NULL DEFAULT 0 CHECK(legacy_probe_label IN (0, 1)),
        UNIQUE(dispatch_id, dimension)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS shadow_comparisons (
        comparison_id TEXT PRIMARY KEY,
        task_id TEXT REFERENCES tasks(task_id),
        dispatch_id TEXT REFERENCES dispatches(dispatch_id),
        task_family TEXT,
        risk TEXT CHECK(risk IS NULL OR risk IN ('low','normal','high')),
        strategy_version TEXT NOT NULL,
        snapshot_sha256 TEXT NOT NULL CHECK(length(snapshot_sha256) = 64),
        requirement_sha256 TEXT NOT NULL CHECK(length(requirement_sha256) = 64),
        plan_status TEXT NOT NULL CHECK(plan_status IN ('planned','frozen')),
        recommended_path TEXT,
        recommended_roles_json TEXT NOT NULL,
        actual_path TEXT,
        actual_roles_json TEXT NOT NULL,
        exact_match INTEGER NOT NULL CHECK(exact_match IN (0, 1)),
        unit_match INTEGER NOT NULL CHECK(unit_match IN (0, 1)),
        disagreement_json TEXT NOT NULL,
        override_reason TEXT NOT NULL DEFAULT '',
        outcome TEXT CHECK(outcome IS NULL OR outcome IN ('verified','refuted','unverified','cancelled')),
        outcome_notes TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL,
        outcome_at TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS probe_suites (
        suite_version TEXT PRIMARY KEY,
        suite_sha256 TEXT NOT NULL CHECK(length(suite_sha256) = 64),
        content_json TEXT NOT NULL,
        sealed_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS probe_runs (
        probe_run_id TEXT PRIMARY KEY,
        unit_id TEXT NOT NULL,
        effort TEXT NOT NULL DEFAULT 'default',
        suite_version TEXT NOT NULL REFERENCES probe_suites(suite_version),
        suite_sha256 TEXT NOT NULL CHECK(length(suite_sha256) = 64),
        pool_id TEXT NOT NULL,
        pool_scarcity TEXT NOT NULL CHECK(pool_scarcity IN ('low','medium','high')),
        plan_id TEXT,
        wave_id TEXT,
        reserved INTEGER NOT NULL DEFAULT 0 CHECK(reserved IN (0, 1)),
        planned_cases_json TEXT NOT NULL,
        approval_scope TEXT CHECK(approval_scope IS NULL OR approval_scope IN ('per_run','per_case')),
        approver TEXT,
        approval_reason TEXT,
        approval_expiry TEXT,
        created_at TEXT NOT NULL,
        started_after_drift_event_id INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS probe_results (
        probe_result_id INTEGER PRIMARY KEY,
        probe_run_id TEXT NOT NULL,
        dispatch_id TEXT NOT NULL REFERENCES dispatches(dispatch_id),
        attribution_id INTEGER REFERENCES dispatch_evidence(attribution_id),
        unit_id TEXT NOT NULL,
        effort TEXT NOT NULL DEFAULT 'default',
        suite_version TEXT NOT NULL REFERENCES probe_suites(suite_version),
        suite_sha256 TEXT NOT NULL CHECK(length(suite_sha256) = 64),
        case_id TEXT NOT NULL,
        dimension TEXT NOT NULL CHECK(dimension IN ('coupled_implementation','mechanical_execution','adversarial_review','adjudication','verifiable_research','long_context_multimodal','defect_recall','clean_pass')),
        task_family TEXT NOT NULL,
        role TEXT NOT NULL CHECK(role IN ('author','lead_reviewer','adjudicator','executor','research')),
        verdict TEXT NOT NULL CHECK(verdict IN ('verified','refuted','unverified')),
        quality_outcome TEXT CHECK(quality_outcome IS NULL OR quality_outcome IN ('verified','refuted')),
        exclusion_reason TEXT,
        is_duplicate_case INTEGER NOT NULL DEFAULT 0 CHECK(is_duplicate_case IN (0, 1)),
        approval_scope TEXT CHECK(approval_scope IS NULL OR approval_scope IN ('per_run','per_case')),
        approver TEXT,
        approval_reason TEXT,
        approval_expiry TEXT,
        evaluated_at TEXT NOT NULL,
        created_at TEXT NOT NULL,
        drift_policy_json TEXT,
        UNIQUE(dispatch_id, case_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS probe_baselines (
        unit_id TEXT NOT NULL,
        effort TEXT NOT NULL DEFAULT 'default',
        dimension TEXT NOT NULL CHECK(dimension IN ('coupled_implementation','mechanical_execution','adversarial_review','adjudication','verifiable_research','long_context_multimodal','defect_recall','clean_pass')),
        suite_version TEXT NOT NULL REFERENCES probe_suites(suite_version),
        suite_sha256 TEXT NOT NULL CHECK(length(suite_sha256) = 64),
        baseline_run_id TEXT NOT NULL,
        baseline_n INTEGER NOT NULL CHECK(baseline_n >= 0),
        baseline_s INTEGER NOT NULL CHECK(baseline_s >= 0 AND baseline_s <= baseline_n),
        baseline_pass_rate REAL NOT NULL,
        baseline_beta_l REAL NOT NULL,
        baseline_established_at TEXT NOT NULL,
        latest_run_id TEXT NOT NULL,
        latest_n INTEGER NOT NULL CHECK(latest_n >= 0),
        latest_s INTEGER NOT NULL CHECK(latest_s >= 0 AND latest_s <= latest_n),
        latest_pass_rate REAL NOT NULL,
        latest_beta_l REAL NOT NULL,
        latest_evaluated_at TEXT NOT NULL,
        stale INTEGER NOT NULL DEFAULT 0 CHECK(stale IN (0, 1)),
        stale_reason TEXT,
        stale_since TEXT,
        eval_seq INTEGER NOT NULL DEFAULT 1 CHECK(eval_seq >= 1),
        anchor_result_id INTEGER NOT NULL DEFAULT 0 CHECK(anchor_result_id >= 0),
        stale_anchor_result_id INTEGER,
        evaluated_runs_json TEXT NOT NULL DEFAULT '[]',
        updated_at TEXT NOT NULL,
        PRIMARY KEY (unit_id, effort, dimension, suite_version)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS probe_drift_events (
        event_id INTEGER PRIMARY KEY,
        unit_id TEXT NOT NULL,
        effort TEXT NOT NULL DEFAULT 'default',
        dimension TEXT NOT NULL CHECK(dimension IN ('coupled_implementation','mechanical_execution','adversarial_review','adjudication','verifiable_research','long_context_multimodal','defect_recall','clean_pass')),
        suite_version TEXT NOT NULL REFERENCES probe_suites(suite_version),
        event_type TEXT NOT NULL CHECK(event_type IN ('baseline_established','drift_frozen','drift_cleared_by_probe','baseline_reset')),
        probe_run_id TEXT,
        actor TEXT NOT NULL DEFAULT 'coordinator',
        reason TEXT NOT NULL DEFAULT '',
        details_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL
    )
    """,
    _WORKTREES_TABLE_SQL,
    """
    CREATE TABLE IF NOT EXISTS worktree_claims (
        claim_id INTEGER PRIMARY KEY,
        worktree_id TEXT NOT NULL REFERENCES worktrees(worktree_id),
        owner_task_id TEXT REFERENCES tasks(task_id),
        owner_dispatch_id TEXT REFERENCES dispatches(dispatch_id),
        owner_principal_id TEXT,
        owner_key TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','released','stale')),
        claimed_at TEXT NOT NULL,
        released_at TEXT,
        release_reason TEXT NOT NULL DEFAULT '',
        CHECK(owner_task_id IS NOT NULL OR owner_dispatch_id IS NOT NULL OR owner_principal_id IS NOT NULL)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_probe_runs_unit ON probe_runs(unit_id, effort, suite_version, created_at)",
    "CREATE INDEX IF NOT EXISTS idx_probe_results_unit_case ON probe_results(unit_id, effort, suite_version, case_id)",
    "CREATE INDEX IF NOT EXISTS idx_probe_results_run ON probe_results(probe_run_id, unit_id, effort, dimension)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_probe_results_dispatch ON probe_results(dispatch_id)",
    "CREATE INDEX IF NOT EXISTS idx_probe_drift_events_unit ON probe_drift_events(unit_id, effort, dimension, suite_version, event_id)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_worktrees_active_path ON worktrees(worktree_path) WHERE status != 'removed'",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_worktree_claims_one_active ON worktree_claims(worktree_id) WHERE status = 'active'",
    "CREATE INDEX IF NOT EXISTS idx_worktree_claims_dispatch ON worktree_claims(owner_dispatch_id)",
    "CREATE INDEX IF NOT EXISTS idx_dispatch_evidence_dispatch ON dispatch_evidence(dispatch_id)",
    "CREATE INDEX IF NOT EXISTS idx_dispatch_evidence_bucket ON dispatch_evidence(unit_id, effort, dimension, task_family, role)",
    "CREATE INDEX IF NOT EXISTS idx_shadow_comparisons_created ON shadow_comparisons(created_at)",
    "CREATE INDEX IF NOT EXISTS idx_shadow_comparisons_task ON shadow_comparisons(task_id)",
    "CREATE INDEX IF NOT EXISTS idx_contracts_task ON contracts(task_id)",
    "CREATE INDEX IF NOT EXISTS idx_contract_evidence ON contract_evidence(contract_id, evidence_id)",
    "CREATE INDEX IF NOT EXISTS idx_failure_ledger_dispatch ON failure_ledger(dispatch_id, entry_id)",
    "CREATE INDEX IF NOT EXISTS idx_pool_active ON pool_reservations(pool_id) WHERE released_at IS NULL",
    "CREATE INDEX IF NOT EXISTS idx_pool_wave ON pool_reservations(pool_id, wave_id)",
    "CREATE INDEX IF NOT EXISTS idx_tasks_run_status ON tasks(run_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_task_deps_depends_on ON task_dependencies(depends_on_task_id)",
    "CREATE INDEX IF NOT EXISTS idx_dispatches_task ON dispatches(task_id)",
    "CREATE INDEX IF NOT EXISTS idx_dispatches_run ON dispatches(run_id)",
    "CREATE INDEX IF NOT EXISTS idx_workers_run_status ON workers(run_id, status)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_workers_one_active_per_task ON workers(task_id) WHERE status IN ('starting', 'running', 'stalled')",
    "CREATE INDEX IF NOT EXISTS idx_workers_termination_pending ON workers(run_id, termination_pending) WHERE termination_pending = 1",
    "CREATE INDEX IF NOT EXISTS idx_messages_inbox ON messages(run_id, recipient, acked_at)",
    "CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id)",
    "CREATE INDEX IF NOT EXISTS idx_gates_task_status ON gates(task_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_gates_run_status ON gates(run_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_receipts_task ON receipts(task_id)",
    "CREATE INDEX IF NOT EXISTS idx_receipts_run ON receipts(run_id)",
    "CREATE INDEX IF NOT EXISTS idx_questions_run_status ON questions(run_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_questions_dispatch_status ON questions(dispatch_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_mutation_receipts_updated ON mutation_receipts(updated_at)",
    "CREATE INDEX IF NOT EXISTS idx_workers_task_status ON workers(task_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_workers_task_termination_pending ON workers(task_id, termination_pending) WHERE termination_pending = 1",
    "CREATE INDEX IF NOT EXISTS idx_dispatches_workspace ON dispatches(workspace_id)",
    "CREATE INDEX IF NOT EXISTS idx_dispatches_task_attempt ON dispatches(task_id, attempt)",
    "CREATE INDEX IF NOT EXISTS idx_observations_dispatch_rev_item ON observations(dispatch_id, revision, item_id, id)",
    "CREATE INDEX IF NOT EXISTS idx_workspace_baselines_root ON workspace_baselines(root)",
    "CREATE INDEX IF NOT EXISTS idx_shadow_comparisons_dispatch ON shadow_comparisons(dispatch_id)",
    "CREATE INDEX IF NOT EXISTS idx_probe_runs_pool_plan ON probe_runs(pool_id, plan_id)",
)


_DB_SCHEMA_VERSION = 16

_REQUIRED_TABLE_COLUMNS: dict[str, frozenset[str]] = {
    "probe_suites": frozenset({"suite_version", "suite_sha256", "content_json", "sealed_at"}),
    "probe_runs": frozenset(
        {
            "probe_run_id",
            "unit_id",
            "effort",
            "suite_version",
            "suite_sha256",
            "pool_id",
            "pool_scarcity",
            "plan_id",
            "wave_id",
            "reserved",
            "planned_cases_json",
            "approval_scope",
            "approver",
            "approval_reason",
            "approval_expiry",
            "created_at",
            "started_after_drift_event_id",
        }
    ),
    "probe_results": frozenset(
        {
            "probe_result_id",
            "probe_run_id",
            "dispatch_id",
            "attribution_id",
            "unit_id",
            "effort",
            "suite_version",
            "suite_sha256",
            "case_id",
            "dimension",
            "task_family",
            "role",
            "verdict",
            "quality_outcome",
            "exclusion_reason",
            "is_duplicate_case",
            "approval_scope",
            "approver",
            "approval_reason",
            "approval_expiry",
            "evaluated_at",
            "created_at",
            "drift_policy_json",
        }
    ),
    "probe_baselines": frozenset(
        {
            "unit_id",
            "effort",
            "dimension",
            "suite_version",
            "suite_sha256",
            "baseline_run_id",
            "baseline_n",
            "baseline_s",
            "baseline_pass_rate",
            "baseline_beta_l",
            "baseline_established_at",
            "latest_run_id",
            "latest_n",
            "latest_s",
            "latest_pass_rate",
            "latest_beta_l",
            "latest_evaluated_at",
            "stale",
            "stale_reason",
            "stale_since",
            "eval_seq",
            "anchor_result_id",
            "stale_anchor_result_id",
            "evaluated_runs_json",
            "updated_at",
        }
    ),
    "probe_drift_events": frozenset(
        {
            "event_id",
            "unit_id",
            "effort",
            "dimension",
            "suite_version",
            "event_type",
            "probe_run_id",
            "actor",
            "reason",
            "details_json",
            "created_at",
        }
    ),
    "worktrees": frozenset(
        {
            "worktree_id",
            "repo_root",
            "git_common_dir",
            "worktree_path",
            "branch",
            "base_ref",
            "base_commit",
            "host",
            "status",
            "retained",
            "retain_reason",
            "created_at",
            "updated_at",
            "removed_at",
        }
    ),
    "worktree_claims": frozenset(
        {
            "claim_id",
            "worktree_id",
            "owner_task_id",
            "owner_dispatch_id",
            "owner_principal_id",
            "owner_key",
            "status",
            "claimed_at",
            "released_at",
            "release_reason",
        }
    ),
    "dispatch_evidence": frozenset(
        {
            "attribution_id",
            "dispatch_id",
            "unit_id",
            "effort",
            "task_family",
            "role",
            "dimension",
            "mode",
            "deadline_seconds",
            "acceptance_version",
            "difficulty",
            "cli_version",
            "verdict",
            "verdict_source",
            "verdict_at",
            "notes",
            "created_at",
            "legacy_probe_label",
        }
    ),
    "shadow_comparisons": frozenset(
        {
            "comparison_id",
            "task_id",
            "dispatch_id",
            "task_family",
            "risk",
            "strategy_version",
            "snapshot_sha256",
            "requirement_sha256",
            "plan_status",
            "recommended_path",
            "recommended_roles_json",
            "actual_path",
            "actual_roles_json",
            "exact_match",
            "unit_match",
            "disagreement_json",
            "override_reason",
            "outcome",
            "outcome_notes",
            "created_at",
            "outcome_at",
        }
    ),
    "pool_policies": frozenset({"pool_id", "scarcity", "reserve_floor", "account_plan"}),
    "capability_profiles": frozenset({"id", "content_json"}),
    "runtime_nodes": frozenset({"id", "content_json"}),
    "routing_units": frozenset({"id", "profile_id", "node_id", "pool_id", "content_json"}),
    "routing_site": frozenset({"singleton", "profile"}),
    "contracts": frozenset(
        {"contract_id", "task_id", "dispatch_id", "supersedes", "content_json", "contract_hash"}
    ),
    "contract_evidence": frozenset(
        {"evidence_id", "contract_id", "evidence_json", "tree_json", "evidence_hash"}
    ),
    "failure_ledger": frozenset(
        {"entry_id", "dispatch_id", "failure_class", "source", "reason", "created_at"}
    ),
    "quota_pools": frozenset({"pool_id", "max_lanes", "per_wave_cap", "cooldown_until"}),
    "pool_reservations": frozenset(
        {"pool_id", "plan_id", "wave_id", "units", "reserved_at", "released_at"}
    ),
    "runs": frozenset(
        {
            "run_id",
            "name",
            "objective",
            "status",
            "metadata_json",
            "created_at",
            "updated_at",
        }
    ),
    "tasks": frozenset(
        {
            "task_id",
            "run_id",
            "slug",
            "title",
            "brief_path",
            "task_dir",
            "result_file",
            "status",
            "pre_block_status",
            "current_dispatch_id",
            "verification_status",
            "verification_notes",
            "created_at",
            "updated_at",
        }
    ),
    "task_dependencies": frozenset({"task_id", "depends_on_task_id"}),
    "dispatches": frozenset(
        {
            "dispatch_id",
            "task_id",
            "run_id",
            "attempt",
            "retry_of",
            "change_summary",
            "task_dir",
            "brief_path",
            "status",
            "failure_count",
            "last_failure",
            "progress_note",
            "progress_updated_at",
            "created_at",
            "started_at",
            "ended_at",
            "launch_token",
            "upstream_dispatches_json",
            "prior_worker_override",
            "prior_worker_override_json",
        }
    ),
    "workers": frozenset(
        {
            "worker_id",
            "dispatch_id",
            "task_id",
            "run_id",
            "adapter",
            "host",
            "workdir",
            "model",
            "effort",
            "permission_mode",
            "allowed_tools_json",
            "disallowed_tools_json",
            "skip_permissions",
            "timeout_sec",
            "stall_timeout_sec",
            "command_json",
            "prompt_prefix",
            "pid",
            "pgid",
            "supervisor_pid",
            "log_file",
            "result_file",
            "status",
            "exit_code",
            "termination_reason",
            "stalled_alerted",
            "last_heartbeat_at",
            "last_log_size",
            "last_result_size",
            "started_at",
            "ended_at",
            "released_at",
            "created_at",
            "termination_pending",
            "exit_confirmed_at",
            "process_start_token",
            "worktree_claim_id",
        }
    ),
    "messages": frozenset(
        {
            "seq",
            "message_id",
            "run_id",
            "task_id",
            "dispatch_id",
            "recipient",
            "sender",
            "kind",
            "subject",
            "body",
            "payload_json",
            "thread_id",
            "reply_to",
            "created_at",
            "acked_at",
            "acked_by",
        }
    ),
    "gates": frozenset(
        {
            "gate_id",
            "run_id",
            "task_id",
            "category",
            "question",
            "options_json",
            "status",
            "resolution",
            "resolved_by",
            "resolution_notes",
            "created_at",
            "resolved_at",
        }
    ),
    "receipts": frozenset(
        {
            "receipt_id",
            "dispatch_id",
            "task_id",
            "run_id",
            "outcome",
            "summary",
            "files_changed_json",
            "remaining_work",
            "verification_status",
            "verification_notes",
            "created_at",
            "verified_at",
        }
    ),
    "questions": frozenset(
        {
            "question_id",
            "message_id",
            "run_id",
            "task_id",
            "dispatch_id",
            "asker",
            "recipient",
            "question",
            "options_json",
            "status",
            "answer_message_id",
            "answer_body",
            "answered_by",
            "created_at",
            "answered_at",
            "closed_at",
        }
    ),
    "mutation_receipts": frozenset(
        {
            "request_id",
            "method",
            "payload_hash",
            "state",
            "response_json",
            "created_at",
            "updated_at",
        }
    ),
}

_REQUIRED_TABLE_DDL_TOKENS: dict[str, tuple[str, ...]] = {
    "probe_suites": (
        "suite_version TEXT PRIMARY KEY",
        "CHECK(length(suite_sha256) = 64)",
    ),
    "probe_runs": (
        "probe_run_id TEXT PRIMARY KEY",
        "REFERENCES probe_suites(suite_version)",
        "CHECK(length(suite_sha256) = 64)",
        "CHECK(pool_scarcity IN",
        "CHECK(reserved IN (0, 1))",
        "CHECK(approval_scope IS NULL OR approval_scope IN",
    ),
    "probe_results": (
        "REFERENCES dispatches(dispatch_id)",
        "REFERENCES dispatch_evidence(attribution_id)",
        "REFERENCES probe_suites(suite_version)",
        "CHECK(length(suite_sha256) = 64)",
        "CHECK(dimension IN",
        "CHECK(role IN",
        "CHECK(verdict IN",
        "CHECK(quality_outcome IS NULL OR quality_outcome IN",
        "CHECK(is_duplicate_case IN (0, 1))",
        "UNIQUE(dispatch_id, case_id)",
    ),
    "probe_baselines": (
        "REFERENCES probe_suites(suite_version)",
        "CHECK(length(suite_sha256) = 64)",
        "CHECK(baseline_n >= 0)",
        "CHECK(baseline_s >= 0 AND baseline_s <= baseline_n)",
        "CHECK(latest_n >= 0)",
        "CHECK(latest_s >= 0 AND latest_s <= latest_n)",
        "CHECK(stale IN (0, 1))",
        "PRIMARY KEY (unit_id, effort, dimension, suite_version)",
    ),
    "probe_drift_events": (
        "REFERENCES probe_suites(suite_version)",
        "CHECK(event_type IN",
    ),
    "worktrees": (
        "worktree_id TEXT PRIMARY KEY",
        "CHECK(host = 'local')",
        "CHECK(status IN",
        "'creating'",
        "'removing'",
        "'reconcile_needed'",
        "CHECK(retained IN (0, 1))",
    ),
    "worktree_claims": (
        "REFERENCES worktrees(worktree_id)",
        "REFERENCES tasks(task_id)",
        "REFERENCES dispatches(dispatch_id)",
        "CHECK(status IN",
        "CHECK(owner_task_id IS NOT NULL OR owner_dispatch_id IS NOT NULL OR owner_principal_id IS NOT NULL)",
    ),
    "dispatch_evidence": (
        "REFERENCES dispatches(dispatch_id)",
        "CHECK(role IN",
        "CHECK(dimension IN",
        "CHECK(deadline_seconds IS NULL OR deadline_seconds > 0)",
        "CHECK(verdict IS NULL OR verdict IN",
        "CHECK(verdict_source IS NULL OR verdict_source IN",
        "UNIQUE(dispatch_id, dimension)",
    ),
    "shadow_comparisons": (
        "comparison_id TEXT PRIMARY KEY",
        "REFERENCES tasks(task_id)",
        "REFERENCES dispatches(dispatch_id)",
        "CHECK(risk IS NULL OR risk IN",
        "CHECK(length(snapshot_sha256) = 64)",
        "CHECK(length(requirement_sha256) = 64)",
        "CHECK(plan_status IN",
        "CHECK(exact_match IN (0, 1))",
        "CHECK(unit_match IN (0, 1))",
        "CHECK(outcome IS NULL OR outcome IN",
    ),
    "pool_policies": (
        "pool_id TEXT PRIMARY KEY REFERENCES quota_pools(pool_id) ON DELETE CASCADE",
        "CHECK(scarcity IN", "CHECK(reserve_floor >= 0)",
    ),
    "capability_profiles": ("id TEXT PRIMARY KEY", "content_json TEXT NOT NULL"),
    "runtime_nodes": ("id TEXT PRIMARY KEY", "content_json TEXT NOT NULL"),
    "routing_units": (
        "id TEXT PRIMARY KEY", "REFERENCES capability_profiles(id)", "REFERENCES runtime_nodes(id)",
        "REFERENCES quota_pools(pool_id)", "content_json TEXT NOT NULL",
    ),
    "routing_site": ("CHECK(singleton = 1)",),
    "contracts": (
        "contract_id TEXT PRIMARY KEY", "REFERENCES tasks(task_id)", "REFERENCES dispatches(dispatch_id)",
        "supersedes TEXT UNIQUE REFERENCES contracts(contract_id)", "CHECK(length(contract_hash) = 64)",
    ),
    "contract_evidence": (
        "evidence_id INTEGER PRIMARY KEY", "REFERENCES contracts(contract_id)", "CHECK(length(evidence_hash) = 64)",
    ),
    "failure_ledger": ("CHECK(failure_class IN",),
    "quota_pools": ("CHECK(max_lanes > 0)", "CHECK(per_wave_cap > 0)"),
    "pool_reservations": ("PRIMARY KEY (pool_id, plan_id)", "CHECK(units > 0)"),
    "dispatches": (
        "'circuit_broken'",
        "CHECK(attempt >= 1)",
        "CHECK(failure_count >= 0)",
    ),
    "workers": (
        "'abandoned'",
        "CHECK(timeout_sec > 0)",
        "CHECK(stall_timeout_sec > 0)",
    ),
}

_REQUIRED_INDEXES: frozenset[str] = frozenset(
    {
        "idx_probe_runs_unit",
        "idx_probe_results_unit_case",
        "idx_probe_results_run",
        "idx_probe_results_dispatch",
        "idx_probe_drift_events_unit",
        "idx_worktrees_active_path",
        "idx_worktree_claims_one_active",
        "idx_worktree_claims_dispatch",
        "idx_dispatch_evidence_dispatch",
        "idx_dispatch_evidence_bucket",
        "idx_shadow_comparisons_created",
        "idx_shadow_comparisons_task",
        "idx_contracts_task",
        "idx_contract_evidence",
        "idx_failure_ledger_dispatch",
        "idx_pool_active",
        "idx_pool_wave",
        "idx_tasks_run_status",
        "idx_task_deps_depends_on",
        "idx_dispatches_task",
        "idx_dispatches_run",
        "idx_workers_run_status",
        "idx_workers_one_active_per_task",
        "idx_workers_termination_pending",
        "idx_messages_inbox",
        "idx_messages_thread",
        "idx_gates_task_status",
        "idx_gates_run_status",
        "idx_receipts_task",
        "idx_receipts_run",
        "idx_questions_run_status",
        "idx_questions_dispatch_status",
        "idx_mutation_receipts_updated",
        "idx_workers_task_status",
        "idx_workers_task_termination_pending",
        "idx_dispatches_workspace",
        "idx_dispatches_task_attempt",
        "idx_observations_dispatch_rev_item",
        "idx_workspace_baselines_root",
        "idx_shadow_comparisons_dispatch",
        "idx_probe_runs_pool_plan",
    }
)

_REQUIRED_INDEX_SPECS: dict[str, dict[str, Any]] = {
    "idx_worktrees_active_path": {
        "table": "worktrees",
        "columns": ("worktree_path",),
        "unique": True,
        "partial": True,
        "where_normalized": "status!='removed'",
    },
    "idx_worktree_claims_one_active": {
        "table": "worktree_claims",
        "columns": ("worktree_id",),
        "unique": True,
        "partial": True,
        "where_normalized": "status='active'",
    },
    "idx_probe_results_dispatch": {
        "table": "probe_results",
        "columns": ("dispatch_id",),
        "unique": True,
        "partial": False,
        "where_normalized": None,
    },
    "idx_workers_one_active_per_task": {
        "table": "workers",
        "columns": ("task_id",),
        "unique": True,
        "partial": True,
        "where_normalized": "status in('starting','running','stalled')",
    },
}


_OUTCOME_REQUIRED_COLUMNS = {
    "task_specs": "task_id version spec_json spec_sha created_at",
    "workspaces": "id kind host root identity_json generation provider provider_version created_at updated_at",
    "workspace_claims": "workspace_id dispatch_id generation state claimed_at released_at",
    "workspace_baselines": "dispatch_id root payload_json",
    "outcome_merge_checks": "plan_key payload_json",
    "outcomes": "dispatch_id completion declared_json state revision seal created_at updated_at",
    "observations": "id dispatch_id item_id revision collector collector_version digest payload_json error created_at",
    "reviews": "id dispatch_id check_id subject_digest reviewer verdict notes created_at",
    "effect_intents": "dispatch_id effect_id intent_json intent_sha idempotency_key created_at",
    "effect_events": "id dispatch_id effect_id state actor event_json observation_id observation_floor created_at",
    "outcome_settlements": "dispatch_id decision input_sha result_json created_at",
}
_OUTCOME_REQUIRED_CONSTRAINTS = {
    "dispatches": ("CHECK(spec_version IS NOT NULL", "REFERENCES workspaces(id)",
                   "REFERENCES task_specs(task_id, version)"),
    "receipts": ("CHECK(length(launch_token_sha) = 64)",),
    "workers": ("CHECK(adapter IN ('claude','agy','codex','generic'))",),
    "task_specs": ("PRIMARY KEY (task_id, version)", "REFERENCES tasks(task_id)", "CHECK(length(spec_sha) = 64)"),
    "workspaces": ("CHECK(generation > 0)", "CHECK(kind IN"),
    "workspace_claims": ("REFERENCES workspaces(id)", "REFERENCES dispatches(dispatch_id)",
                         "dispatch_id TEXT NOT NULL UNIQUE", "CHECK(generation > 0)", "CHECK(state IN"),
    "workspace_baselines": ("REFERENCES workspace_claims(dispatch_id)",),
    "outcomes": ("REFERENCES dispatches(dispatch_id)", "CHECK(completion IN", "CHECK(state IN"),
    "observations": ("REFERENCES outcomes(dispatch_id)", "CHECK(length(digest) = 64)"),
    "reviews": ("REFERENCES outcomes(dispatch_id)", "CHECK(reviewer != dispatch_id)", "CHECK(verdict IN"),
    "effect_intents": ("REFERENCES dispatches(dispatch_id)", "idempotency_key TEXT NOT NULL UNIQUE",
                       "PRIMARY KEY (dispatch_id, effect_id)"),
    "effect_events": ("REFERENCES effect_intents(dispatch_id, effect_id)", "REFERENCES observations(id)",
                      "CHECK(state IN", "'planned'", "'confirmed'", "'unmediated'"),
    "outcome_settlements": ("REFERENCES dispatches(dispatch_id)", "CHECK(decision IN"),
}
_OUTCOME_REQUIRED_INDEXES = frozenset({
    "idx_workspace_claims_active", "idx_observations_dispatch", "idx_reviews_dispatch", "idx_effect_events_intent",
})
_OUTCOME_ACTIVE_INDEX_SPEC = {
    "table": "workspace_claims", "columns": ("workspace_id",), "unique": True, "partial": True,
    "where_normalized": "state='active'",
}
_OUTCOME_REQUIRED_TRIGGERS = {
    "observations_no_replace": "BEFORE INSERT ON observations",
    "observations_no_update": "BEFORE UPDATE ON observations",
    "observations_no_delete": "BEFORE DELETE ON observations",
}


_REQUIRED_TABLE_COLUMNS.update(
    (table, frozenset(cols.split())) for table, cols in _OUTCOME_REQUIRED_COLUMNS.items()
)
_REQUIRED_TABLE_COLUMNS["dispatches"] |= frozenset((*_DISPATCH_BINDING_COLUMNS, "launch_spec_json"))
_REQUIRED_TABLE_COLUMNS["receipts"] |= frozenset({"launch_token_sha"})
for _table, _tokens in _OUTCOME_REQUIRED_CONSTRAINTS.items():
    _REQUIRED_TABLE_DDL_TOKENS[_table] = _REQUIRED_TABLE_DDL_TOKENS.get(_table, ()) + _tokens
_REQUIRED_INDEXES |= _OUTCOME_REQUIRED_INDEXES
_REQUIRED_INDEX_SPECS["idx_workspace_claims_active"] = _OUTCOME_ACTIVE_INDEX_SPEC


def _normalize_index_where(sql: str) -> str | None:
    """Extract and canonicalize the WHERE predicate from a CREATE INDEX DDL string."""
    if not sql:
        return None
    # Strip single-quoted string literals when searching for the WHERE clause boundary.
    match = re.search(r"\bWHERE\b", sql, re.I)
    if match is None:
        return None
    raw_where = sql[match.end() :].strip()
    while raw_where.startswith("(") and raw_where.endswith(")"):
        # Only strip balanced outer parentheses.
        depth = 0
        balanced_outer = True
        in_str = False
        for idx, ch in enumerate(raw_where):
            if ch == "'":
                in_str = not in_str
            elif not in_str:
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0 and idx < len(raw_where) - 1:
                        balanced_outer = False
                        break
        if balanced_outer and depth == 0:
            raw_where = raw_where[1:-1].strip()
        else:
            break

    # Tokenize into single-quoted literals and SQL code chunks so literals keep exact case.
    parts = re.split(r"('(?:''|[^'])*')", raw_where)
    out: list[str] = []
    for idx, chunk in enumerate(parts):
        if idx % 2 == 1:
            out.append(chunk)
        else:
            norm = chunk.lower().replace("<>", "!=")
            norm = re.sub(r"\s+", " ", norm)
            norm = re.sub(r"\s*(!=|=|,|\(|\))\s*", r"\1", norm)
            out.append(norm)
    return "".join(out).strip()


def _validate_index_definition_conn(
    conn: sqlite3.Connection,
    index_name: str,
    actual_table: str,
    actual_sql: str,
    spec: dict[str, Any],
) -> list[str]:
    """Verify table, ordered columns, uniqueness, and partial predicate for a safety index."""
    mismatches: list[str] = []
    expected_table = spec["table"]
    if actual_table != expected_table:
        mismatches.append(f"table:{actual_table}!={expected_table}")
        return mismatches

    idx_list_rows = conn.execute(f'PRAGMA index_list("{expected_table}")').fetchall()
    meta_row = next((r for r in idx_list_rows if str(r["name"]) == index_name), None)
    if meta_row is None:
        mismatches.append("missing_in_index_list")
        return mismatches

    actual_unique = bool(meta_row["unique"])
    if actual_unique != bool(spec["unique"]):
        mismatches.append(f"unique:{actual_unique}!={bool(spec['unique'])}")

    actual_partial = bool(meta_row["partial"])
    if actual_partial != bool(spec["partial"]):
        mismatches.append(f"partial:{actual_partial}!={bool(spec['partial'])}")

    info_rows = conn.execute(f'PRAGMA index_info("{index_name}")').fetchall()
    actual_cols = tuple(str(r["name"]) for r in sorted(info_rows, key=lambda r: int(r["seqno"])))
    if actual_cols != tuple(spec["columns"]):
        mismatches.append(f"columns:{actual_cols}!={tuple(spec['columns'])}")

    actual_where = _normalize_index_where(actual_sql)
    expected_where = spec["where_normalized"]
    if actual_where != expected_where:
        mismatches.append(f"where:{actual_where!r}!={expected_where!r}")
    return mismatches


def _assert_schema_version_synced() -> None:
    """Fail closed if mao.models.SCHEMA_VERSION diverges from mao.db's implemented migrations."""
    db_mod = sys.modules.get("mao.db")
    effective_version = getattr(db_mod, "SCHEMA_VERSION", SCHEMA_VERSION) if db_mod is not None else SCHEMA_VERSION
    if effective_version != _DB_SCHEMA_VERSION:
        raise MaoError(
            f"Code schema version mismatch: mao.models.SCHEMA_VERSION={effective_version} "
            f"but mao.db implements v{_DB_SCHEMA_VERSION}; refusing to migrate or stamp user_version.",
            details={
                "models_schema_version": effective_version,
                "db_schema_version": _DB_SCHEMA_VERSION,
            },
        )


def _harden_db_files(db_path: Path) -> None:
    """Restrict state_dir to 0o700 and SQLite DB/WAL/SHM files to 0o600 on POSIX."""
    if os.name == "nt":
        return
    harden_private_dir(db_path.parent)
    for candidate in (db_path, Path(f"{db_path}-wal"), Path(f"{db_path}-shm")):
        try:
            st = os.lstat(candidate)
            if not stat.S_ISREG(st.st_mode):
                continue
            if stat.S_IMODE(st.st_mode) != 0o600:
                os.chmod(candidate, 0o600)
        except OSError:
            # Missing sidecar or network filesystem rejecting chmod; never prevent startup.
            pass


def _slugify(value: str, fallback: str = "run", max_len: int = 24) -> str:
    slug = _NON_ALNUM_RE.sub("-", value.lower()).strip("-")
    if len(slug) > max_len:
        slug = slug[:max_len].rstrip("-")
    return slug or fallback


def _require_non_empty_str(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{field_name} must be a non-empty string")
    return value.strip()


def _require_positive_int(value: Any, field_name: str) -> None:
    if type(value) is not int or not 0 < value <= 2**63 - 1:
        raise ValidationError(f"{field_name} must be a positive SQLite integer")


def _validate_str_list(
    value: list[str] | None,
    field_name: str,
    *,
    allow_empty_items: bool = False,
) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, (list, tuple)):
        raise ValidationError(f"{field_name} must be a list of strings")
    result: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise ValidationError(f"{field_name} items must be strings")
        if not allow_empty_items and not item.strip():
            raise ValidationError(f"{field_name} items must be non-empty strings")
        result.append(item)
    return result


def _validate_dict(value: dict[str, Any] | None, field_name: str) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValidationError(f"{field_name} must be a dict")
    return value


def _validate_enum(value: str, allowed: tuple[str, ...], field_name: str) -> str:
    if not isinstance(value, str) or value not in allowed:
        raise ValidationError(
            f"Invalid {field_name}: {value!r}. Expected one of: {', '.join(allowed)}"
        )
    return value


def _deserialize_run(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "run_id": row["run_id"],
        "name": row["name"],
        "objective": row["objective"],
        "status": row["status"],
        "metadata": json.loads(row["metadata_json"]),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _deserialize_worker(row: sqlite3.Row) -> dict[str, Any]:
    keys = set(row.keys())
    return {
        "worker_id": row["worker_id"],
        "dispatch_id": row["dispatch_id"],
        "task_id": row["task_id"],
        "run_id": row["run_id"],
        "adapter": row["adapter"],
        "host": row["host"],
        "workdir": row["workdir"],
        "model": row["model"],
        "effort": row["effort"],
        "permission_mode": row["permission_mode"],
        "allowed_tools": json.loads(row["allowed_tools_json"]),
        "disallowed_tools": json.loads(row["disallowed_tools_json"]),
        "skip_permissions": bool(row["skip_permissions"]),
        "timeout_sec": row["timeout_sec"],
        "stall_timeout_sec": row["stall_timeout_sec"],
        "command": json.loads(row["command_json"]),
        "prompt_prefix": row["prompt_prefix"] if "prompt_prefix" in keys else None,
        "pid": row["pid"],
        "pgid": row["pgid"],
        "supervisor_pid": row["supervisor_pid"] if "supervisor_pid" in keys else None,
        "log_file": row["log_file"],
        "result_file": row["result_file"],
        "status": row["status"],
        "exit_code": row["exit_code"],
        "termination_reason": row["termination_reason"] if "termination_reason" in keys else None,
        "stalled_alerted": bool(row["stalled_alerted"]),
        "last_heartbeat_at": row["last_heartbeat_at"],
        "last_log_size": row["last_log_size"],
        "last_result_size": row["last_result_size"],
        "started_at": row["started_at"],
        "ended_at": row["ended_at"],
        "released_at": row["released_at"],
        "created_at": row["created_at"] if "created_at" in keys else None,
        "termination_pending": (
            bool(row["termination_pending"]) if "termination_pending" in keys else False
        ),
        "exit_confirmed_at": row["exit_confirmed_at"] if "exit_confirmed_at" in keys else None,
        "process_start_token": (
            row["process_start_token"] if "process_start_token" in keys else None
        ),
    }


def _deserialize_message(row: sqlite3.Row) -> dict[str, Any]:
    keys = set(row.keys())
    return {
        "seq": row["seq"],
        "message_id": row["message_id"],
        "run_id": row["run_id"],
        "task_id": row["task_id"],
        "dispatch_id": row["dispatch_id"],
        "recipient": row["recipient"],
        "sender": row["sender"],
        "kind": row["kind"],
        "subject": row["subject"],
        "body": row["body"],
        "payload": json.loads(row["payload_json"]),
        "thread_id": row["thread_id"] if "thread_id" in keys else None,
        "reply_to": row["reply_to"] if "reply_to" in keys else None,
        "created_at": row["created_at"],
        "acked_at": row["acked_at"],
        "acked_by": row["acked_by"],
    }


def _deserialize_gate(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "gate_id": row["gate_id"],
        "run_id": row["run_id"],
        "task_id": row["task_id"],
        "category": row["category"],
        "question": row["question"],
        "options": json.loads(row["options_json"]),
        "status": row["status"],
        "resolution": row["resolution"],
        "resolved_by": row["resolved_by"],
        "resolution_notes": row["resolution_notes"],
        "created_at": row["created_at"],
        "resolved_at": row["resolved_at"],
    }


def _deserialize_receipt(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "receipt_id": row["receipt_id"],
        "dispatch_id": row["dispatch_id"],
        "task_id": row["task_id"],
        "run_id": row["run_id"],
        "outcome": row["outcome"],
        "summary": row["summary"],
        "files_changed": json.loads(row["files_changed_json"]),
        "remaining_work": row["remaining_work"],
        "verification_status": row["verification_status"],
        "verification_notes": row["verification_notes"],
        "created_at": row["created_at"],
        "verified_at": row["verified_at"],
    }


def _deserialize_question(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "question_id": row["question_id"],
        "message_id": row["message_id"],
        "run_id": row["run_id"],
        "task_id": row["task_id"],
        "dispatch_id": row["dispatch_id"],
        "asker": row["asker"],
        "recipient": row["recipient"],
        "question": row["question"],
        "options": json.loads(row["options_json"]),
        "status": row["status"],
        "answer_message_id": row["answer_message_id"],
        "answer_body": row["answer_body"],
        "answered_by": row["answered_by"],
        "created_at": row["created_at"],
        "answered_at": row["answered_at"],
        "closed_at": row["closed_at"],
    }


def _deserialize_mutation_receipt(row: sqlite3.Row) -> dict[str, Any]:
    response = (
        json.loads(row["response_json"])
        if row["state"] == "completed" and row["response_json"] is not None
        else None
    )
    return {
        "request_id": row["request_id"],
        "method": row["method"],
        "payload_hash": row["payload_hash"],
        "state": row["state"],
        "response": response,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _table_exists_conn(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def _has_index_conn(conn: sqlite3.Connection, index_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?",
        (index_name,),
    ).fetchone()
    return row is not None


def _table_columns_conn(conn: sqlite3.Connection, table: str) -> set[str]:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return {str(r["name"]) for r in rows}


def _inspect_schema_gaps_conn(conn: sqlite3.Connection) -> dict[str, Any]:
    """Read-only check of the required tables, columns, CHECK constraints, and indexes."""
    master_rows = conn.execute(
        "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE type IN ('table', 'index', 'trigger')"
    ).fetchall()
    existing_tables: dict[str, str] = {}
    existing_indexes: dict[str, tuple[str, str]] = {}
    existing_triggers: dict[str, str] = {}
    for r in master_rows:
        obj_type = str(r["type"])
        name = str(r["name"])
        if obj_type == "table":
            existing_tables[name] = str(r["sql"]) if r["sql"] is not None else ""
        elif obj_type == "index":
            existing_indexes[name] = (
                str(r["tbl_name"]) if r["tbl_name"] is not None else "",
                str(r["sql"]) if r["sql"] is not None else "",
            )

        elif obj_type == "trigger":
            existing_triggers[name] = str(r["sql"] or "")

    required_columns = _REQUIRED_TABLE_COLUMNS
    required_constraints = _REQUIRED_TABLE_DDL_TOKENS
    required_indexes = _REQUIRED_INDEXES
    index_specs = _REQUIRED_INDEX_SPECS
    missing_triggers = sorted(
        name for name, clause in _OUTCOME_REQUIRED_TRIGGERS.items()
        if clause not in existing_triggers.get(name, "")
        or "RAISE(ABORT, 'observations are append-only')" not in existing_triggers[name]
    )

    missing_tables = sorted(t for t in required_columns if t not in existing_tables)
    missing_indexes = sorted(idx for idx in required_indexes if idx not in existing_indexes)

    invalid_indexes: dict[str, list[str]] = {}
    for idx_name, spec in index_specs.items():
        if idx_name not in existing_indexes:
            continue
        actual_table, actual_sql = existing_indexes[idx_name]
        mismatches = _validate_index_definition_conn(
            conn, idx_name, actual_table, actual_sql, spec
        )
        if mismatches:
            invalid_indexes[idx_name] = mismatches

    cols_by_table: dict[str, set[str]] = {}
    if sqlite3.sqlite_version_info >= (3, 16, 0):
        for r in conn.execute(
            "SELECT m.name AS tbl, p.name AS col "
            "FROM sqlite_master m JOIN pragma_table_info(m.name) p "
            "WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite_%'"
        ).fetchall():
            cols_by_table.setdefault(str(r["tbl"]), set()).add(str(r["col"]))

    missing_columns: dict[str, list[str]] = {}
    for table, required_cols in required_columns.items():
        if table not in existing_tables:
            continue
        actual_cols = (
            cols_by_table.get(table, set())
            if sqlite3.sqlite_version_info >= (3, 16, 0)
            else _table_columns_conn(conn, table)
        )
        diff = sorted(required_cols - actual_cols)
        if diff:
            missing_columns[table] = diff

    missing_constraints: dict[str, list[str]] = {}
    for table, required_tokens in required_constraints.items():
        if table not in existing_tables:
            continue
        ddl = existing_tables[table]
        absent = [tok for tok in required_tokens if tok not in ddl]
        if table == "dispatches":
            disp_cols = (
                cols_by_table.get("dispatches", set())
                if sqlite3.sqlite_version_info >= (3, 16, 0)
                else _table_columns_conn(conn, table)
            )
            if "protocol" in disp_cols:
                absent.append("drop:protocol")
        if absent:
            missing_constraints[table] = absent

    is_complete = not (
        missing_tables
        or missing_columns
        or missing_indexes
        or invalid_indexes
        or missing_constraints
        or missing_triggers
    )
    return {
        "is_complete": is_complete,
        "missing_tables": missing_tables,
        "missing_columns": missing_columns,
        "missing_indexes": missing_indexes,
        "invalid_indexes": invalid_indexes,
        "missing_constraints": missing_constraints,
        "missing_triggers": missing_triggers,
    }


def _classify_legacy_worker_liveness(
    *,
    status: str,
    host: str,
    pid: int | None,
    supervisor_pid: int | None,
    pid_alive: bool,
    supervisor_alive: bool,
) -> tuple[str, str]:
    """Classify a legacy active worker row's liveness conservatively before retirement."""
    if pid_alive or supervisor_alive:
        return "live", "process_or_supervisor_alive"
    if host == "local":
        if pid is not None:
            return "exited", "local_pid_dead"
        if status == "starting":
            if supervisor_pid is not None:
                return "exited", "local_supervisor_dead_in_starting"
            return "exited", "local_unstarted_legacy_starting"
        return "unverifiable", "local_active_without_pid"
    if status == "starting" and supervisor_pid is not None:
        return "exited", "remote_supervisor_dead_in_starting"
    return "unverifiable", "remote_process_unverifiable"


def _inspect_duplicate_active_workers_conn(
    conn: sqlite3.Connection,
    *,
    force: bool = False,
) -> list[dict[str, Any]]:
    """Inspect tasks with >1 active worker row without executing DDL."""
    if not _table_exists_conn(conn, "workers"):
        return []

    wrk_cols = _table_columns_conn(conn, "workers")
    has_sup_pid = "supervisor_pid" in wrk_cols
    has_created_at = "created_at" in wrk_cols
    has_term_reason = "termination_reason" in wrk_cols
    has_tasks = _table_exists_conn(conn, "tasks")
    has_dispatches = _table_exists_conn(conn, "dispatches")

    task_rows = conn.execute(
        "SELECT task_id FROM workers "
        "WHERE status IN ('starting', 'running', 'stalled') "
        "GROUP BY task_id HAVING COUNT(*) > 1 "
        "ORDER BY task_id ASC"
    ).fetchall()
    if not task_rows:
        return []

    sup_expr = "w.supervisor_pid" if has_sup_pid else "NULL AS supervisor_pid"
    term_expr = "w.termination_reason" if has_term_reason else "NULL AS termination_reason"
    if has_dispatches:
        created_expr = (
            "COALESCE(w.created_at, d.created_at)" if has_created_at else "d.created_at"
        )
        disp_join = "LEFT JOIN dispatches d ON d.dispatch_id = w.dispatch_id"
        disp_cols = "d.attempt AS dispatch_attempt, d.status AS dispatch_status"
        order_by = f"COALESCE(d.attempt, 0) ASC, {created_expr} ASC, w.rowid ASC"
    else:
        created_expr = "w.created_at" if has_created_at else "w.started_at"
        disp_join = ""
        disp_cols = "NULL AS dispatch_attempt, NULL AS dispatch_status"
        order_by = f"{created_expr} ASC, w.rowid ASC"

    conflicts: list[dict[str, Any]] = []
    for task_item in task_rows:
        task_id = str(task_item["task_id"])
        task_current_disp: str | None = None
        task_run_id: str | None = None
        task_status: str | None = None
        if has_tasks:
            t_row = conn.execute(
                "SELECT run_id, status, current_dispatch_id FROM tasks WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            if t_row is not None:
                task_run_id = t_row["run_id"]
                task_status = t_row["status"]
                task_current_disp = t_row["current_dispatch_id"]

        rows = conn.execute(
            f"SELECT w.worker_id, w.dispatch_id, w.task_id, w.run_id, w.adapter, w.host, "
            f"w.status, w.pid, w.pgid, {sup_expr}, {term_expr}, w.started_at, "
            f"{created_expr} AS created_at, {disp_cols} "
            f"FROM workers w {disp_join} "
            f"WHERE w.task_id = ? AND w.status IN ('starting', 'running', 'stalled') "
            f"ORDER BY {order_by}",
            (task_id,),
        ).fetchall()

        entries: list[dict[str, Any]] = []
        for r in rows:
            pid = r["pid"]
            sup_pid = r["supervisor_pid"]
            pid_alive = is_pid_alive(pid)
            sup_alive = is_pid_alive(sup_pid)
            disp_id = str(r["dispatch_id"])
            disp_status = r["dispatch_status"]
            is_current = task_current_disp is not None and disp_id == task_current_disp
            superseded = (not is_current) or (disp_status in TERMINAL_DISPATCH_STATUSES)
            liveness, liveness_reason = _classify_legacy_worker_liveness(
                status=str(r["status"]),
                host=str(r["host"]),
                pid=pid,
                supervisor_pid=sup_pid,
                pid_alive=pid_alive,
                supervisor_alive=sup_alive,
            )
            entries.append(
                {
                    "worker_id": str(r["worker_id"]),
                    "dispatch_id": disp_id,
                    "task_id": task_id,
                    "run_id": str(r["run_id"]),
                    "adapter": str(r["adapter"]),
                    "host": str(r["host"]),
                    "status": str(r["status"]),
                    "pid": pid,
                    "pgid": r["pgid"],
                    "supervisor_pid": sup_pid,
                    "dispatch_attempt": r["dispatch_attempt"],
                    "dispatch_status": disp_status,
                    "started_at": r["started_at"],
                    "created_at": r["created_at"],
                    "is_current_dispatch": is_current,
                    "superseded": superseded,
                    "pid_alive": pid_alive,
                    "supervisor_alive": sup_alive,
                    "liveness": liveness,
                    "liveness_reason": liveness_reason,
                    "planned_action": "keep",
                    "action_reason": "",
                }
            )

        live_entries = [e for e in entries if e["liveness"] == "live"]
        unverif_entries = [e for e in entries if e["liveness"] == "unverifiable"]
        blocking_reasons: list[str] = []
        recoverable = True

        if len(live_entries) > 1:
            recoverable = False
            for e in entries:
                if e["liveness"] == "live":
                    e["planned_action"] = "blocked_live"
                    e["action_reason"] = (
                        "Live process or supervisor cannot be retired automatically; stop conflicting worker(s) first."
                    )
                elif e["liveness"] == "exited" or (force and e["liveness"] == "unverifiable"):
                    e["planned_action"] = "retire"
                    e["action_reason"] = (
                        f"Retirable conflicting row ({e['liveness_reason']})"
                    )
                else:
                    e["planned_action"] = "blocked_unverifiable"
                    e["action_reason"] = (
                        f"Unverifiable liveness ({e['liveness_reason']}); confirm exit and pass --force if retiring."
                    )
            blocking_reasons.append(
                f"Task {task_id!r} has {len(live_entries)} live active workers "
                f"({', '.join(e['worker_id'] for e in live_entries)}); stop conflicting process(es) before upgrading."
            )
        elif len(live_entries) == 1:
            survivor_id = live_entries[0]["worker_id"]
            for e in entries:
                if e["worker_id"] == survivor_id:
                    e["planned_action"] = "keep"
                    e["action_reason"] = "Live worker preserved"
                elif e["liveness"] == "exited":
                    e["planned_action"] = "retire"
                    e["action_reason"] = f"Dead conflicting row ({e['liveness_reason']})"
                elif force and e["liveness"] == "unverifiable":
                    e["planned_action"] = "retire"
                    e["action_reason"] = (
                        f"Unverifiable conflicting row retired via --force ({e['liveness_reason']})"
                    )
                else:
                    recoverable = False
                    e["planned_action"] = "blocked_unverifiable"
                    e["action_reason"] = (
                        f"Unverifiable conflicting row ({e['liveness_reason']}); confirm exit and pass --force."
                    )
            if not recoverable:
                blocked_ids = [
                    e["worker_id"] for e in entries if e["planned_action"] == "blocked_unverifiable"
                ]
                blocking_reasons.append(
                    f"Task {task_id!r} has unverifiable conflicting worker(s) ({', '.join(blocked_ids)}) "
                    f"alongside live worker {survivor_id!r}; verify exit and re-run with --force."
                )
        else:
            if len(unverif_entries) > 1 and not force:
                recoverable = False
                for e in entries:
                    if e["liveness"] == "unverifiable":
                        e["planned_action"] = "blocked_unverifiable"
                        e["action_reason"] = (
                            f"Unverifiable liveness ({e['liveness_reason']}); verify exit and pass --force."
                        )
                    else:
                        e["planned_action"] = "retire"
                        e["action_reason"] = f"Dead conflicting row ({e['liveness_reason']})"
                blocking_reasons.append(
                    f"Task {task_id!r} has {len(unverif_entries)} unverifiable active workers "
                    f"({', '.join(e['worker_id'] for e in unverif_entries)}); verify remote/process exit and re-run with --force."
                )
            elif len(unverif_entries) == 1 and not force:
                survivor_id = unverif_entries[0]["worker_id"]
                for e in entries:
                    if e["worker_id"] == survivor_id:
                        e["planned_action"] = "keep"
                        e["action_reason"] = "Single unverifiable worker preserved"
                    else:
                        e["planned_action"] = "retire"
                        e["action_reason"] = f"Dead conflicting row ({e['liveness_reason']})"
            else:
                non_superseded = [e for e in entries if not e["superseded"]]
                keep_id = non_superseded[-1]["worker_id"] if non_superseded else None
                for e in entries:
                    if keep_id is not None and e["worker_id"] == keep_id:
                        e["planned_action"] = "keep"
                        e["action_reason"] = "Current dispatch active worker preserved"
                    else:
                        e["planned_action"] = "retire"
                        if e["superseded"]:
                            e["action_reason"] = (
                                f"Superseded dead/legacy active row ({e['liveness_reason']})"
                                if e["liveness"] == "exited"
                                else f"Superseded unverifiable row retired via --force ({e['liveness_reason']})"
                            )
                        else:
                            e["action_reason"] = (
                                f"Older dead conflicting row ({e['liveness_reason']})"
                                if e["liveness"] == "exited"
                                else f"Older unverifiable row retired via --force ({e['liveness_reason']})"
                            )

        conflicts.append(
            {
                "task_id": task_id,
                "run_id": task_run_id or entries[0]["run_id"],
                "task_status": task_status,
                "current_dispatch_id": task_current_disp,
                "workers": entries,
                "recoverable": recoverable,
                "blocking_reasons": blocking_reasons,
            }
        )

    return conflicts


def _build_upgrade_conflict_error(
    state_dir: Path,
    version: int,
    conflicts: list[dict[str, Any]],
) -> ConflictError:
    conflict_summary = ", ".join(
        f"{c['task_id']} ({', '.join(w['worker_id'] for w in c['workers'])})"
        for c in conflicts[:5]
    )
    if len(conflicts) > 5:
        conflict_summary += f", ... (+{len(conflicts) - 5} more task(s))"
    total_rows = sum(len(c["workers"]) for c in conflicts)
    state_arg = f" --state-dir {shlex.quote(str(state_dir))}"
    return ConflictError(
        (
            f"Cannot upgrade database schema (v{version} -> v{SCHEMA_VERSION}): "
            f"found {len(conflicts)} task(s) with multiple active worker rows "
            f"({total_rows} row(s) total) blocking idx_workers_one_active_per_task: "
            f"{conflict_summary}. "
            f"Run `mao{state_arg} db recover-upgrade --dry-run` to inspect conflicting rows "
            f"and `mao{state_arg} db recover-upgrade` to verify process liveness, retire "
            f"dead/superseded legacy rows, and complete the schema upgrade."
        ),
        details={
            "schema_version": version,
            "target_schema_version": SCHEMA_VERSION,
            "conflict_task_count": len(conflicts),
            "conflict_worker_count": total_rows,
            "conflicts": [
                {
                    "task_id": c["task_id"],
                    "worker_ids": [w["worker_id"] for w in c["workers"]],
                }
                for c in conflicts
            ],
            "recovery_command": [
                "mao",
                "--state-dir",
                str(state_dir),
                "db",
                "recover-upgrade",
            ],
        },
    )


_CORE_TABLES = ("runs", "tasks", "dispatches", "workers", "messages", "worktrees", "probe_results")


def _reject_legacy_state_conn(conn: sqlite3.Connection) -> None:
    """Fail fast on pre-v12 databases or databases holding legacy dispatches."""
    version = int(conn.execute("PRAGMA user_version").fetchone()[0])
    has_existing_tables = any(_table_exists_conn(conn, t) for t in _CORE_TABLES)
    legacy = has_existing_tables and version < 12
    if not legacy and _table_exists_conn(conn, "dispatches"):
        cols = _table_columns_conn(conn, "dispatches")
        if "protocol" in cols:
            legacy = conn.execute(
                "SELECT 1 FROM dispatches WHERE protocol != 'outcome-v2' LIMIT 1"
            ).fetchone() is not None
        elif version < 16:
            legacy = conn.execute("SELECT 1 FROM dispatches LIMIT 1").fetchone() is not None
        elif "spec_version" in cols:
            legacy = conn.execute(
                "SELECT 1 FROM dispatches WHERE spec_version IS NULL LIMIT 1"
            ).fetchone() is not None
    if legacy:
        raise ConflictError(
            "This state directory contains legacy dispatch state. Use a new --state-dir.",
            details={"reason": "legacy_dispatch_state"},
        )


class SchemaMixin:
    """Schema initialization, migrations, and upgrade recovery."""

    def _table_columns(self, conn: sqlite3.Connection, table: str) -> set[str]:
        rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
        return {str(r["name"]) for r in rows}


    def _table_exists(self, conn: sqlite3.Connection, table: str) -> bool:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (table,),
        ).fetchone()
        return row is not None


    def _table_ddl(self, conn: sqlite3.Connection, table: str) -> str:
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
            (table,),
        ).fetchone()
        return str(row["sql"]) if row is not None and row["sql"] is not None else ""


    def _rebuild_table_preserving_columns(
        self, conn: sqlite3.Connection, table: str, create_table_sql: str
    ) -> None:
        """Rebuild a table using its target DDL while preserving every overlapping column."""
        temp_table = f"{table}_new"
        conn.execute(
            create_table_sql.replace(
                f"CREATE TABLE IF NOT EXISTS {table}",
                f"CREATE TABLE {temp_table}",
                1,
            )
        )
        old_cols = self._table_columns(conn, table)
        new_rows = conn.execute(f"PRAGMA table_info({temp_table})").fetchall()
        copy_cols = [str(r["name"]) for r in new_rows if str(r["name"]) in old_cols]
        col_list = ", ".join(copy_cols)
        conn.execute(
            f"INSERT INTO {temp_table} ({col_list}) SELECT {col_list} FROM {table}"
        )
        conn.execute(f"DROP TABLE {table}")
        conn.execute(f"ALTER TABLE {temp_table} RENAME TO {table}")


    def _run_schema_migrations(
        self,
        conn: sqlite3.Connection,
        *,
        version: int,
        has_existing_tables: bool,
        repair_schema: bool = False,
    ) -> None:
        if not has_existing_tables:
            return
        _reject_legacy_state_conn(conn)
        if self._table_exists(conn, "dispatches") and "launch_spec_json" not in self._table_columns(conn, "dispatches"):
            conn.execute("ALTER TABLE dispatches ADD COLUMN launch_spec_json TEXT")
        for table, ddl in (("dispatches", _DISPATCHES_TABLE_SQL), ("workers", _WORKERS_TABLE_SQL)):
            if not self._table_exists(conn, table):
                continue
            current = self._table_ddl(conn, table)
            if all(token in current for token in _OUTCOME_REQUIRED_CONSTRAINTS[table]) and (
                table != "dispatches"
                or (
                    set(_DISPATCH_BINDING_COLUMNS) <= self._table_columns(conn, table)
                    and "protocol" not in self._table_columns(conn, table)
                )
            ):
                continue
            definitions = conn.execute(
                "SELECT sql FROM sqlite_master WHERE tbl_name = ? "
                "AND type IN ('index', 'trigger') AND sql IS NOT NULL ORDER BY type, name",
                (table,),
            ).fetchall()
            self._rebuild_table_preserving_columns(conn, table, ddl)
            for definition in definitions:
                conn.execute(definition["sql"])
        if self._table_exists(conn, "effect_events") and "'confirmed'" not in self._table_ddl(conn, "effect_events"):
            self._rebuild_table_preserving_columns(conn, "effect_events", _EFFECT_EVENTS_TABLE_SQL)


    @classmethod
    def inspect_upgrade_conflicts(
        cls, state_dir: str | Path, *, force: bool = False
    ) -> dict[str, Any]:
        """Open an existing state database read-only (no DDL) and inspect upgrade conflicts."""
        _assert_schema_version_synced()
        resolved_dir = Path(state_dir)
        db_path = resolved_dir / "state.db"
        if not db_path.is_file():
            raise NotFoundError(
                f"State database not found: {db_path}",
                details={"state_dir": str(resolved_dir), "db_path": str(db_path)},
            )
        conn = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout = 5000")
            conn.execute("PRAGMA query_only = ON")
            version = int(conn.execute("PRAGMA user_version").fetchone()[0])
            if version > SCHEMA_VERSION:
                raise MaoError(
                    f"Database schema version {version} is newer than supported version {SCHEMA_VERSION}"
                )
            _reject_legacy_state_conn(conn)
            has_active_index = _has_index_conn(conn, "idx_workers_one_active_per_task")
            schema_gaps = _inspect_schema_gaps_conn(conn)
            conflicts = _inspect_duplicate_active_workers_conn(conn, force=force)
            probe_dispatch_dups: list[dict[str, Any]] = []
            if "dispatch_id" in _table_columns_conn(conn, "probe_results"):
                dup_rows = conn.execute(
                    "SELECT dispatch_id, COUNT(*) AS cnt FROM probe_results "
                    "GROUP BY dispatch_id HAVING COUNT(*) > 1 ORDER BY dispatch_id ASC"
                ).fetchall()
                probe_dispatch_dups = [
                    {"dispatch_id": str(r["dispatch_id"]), "count": int(r["cnt"])}
                    for r in dup_rows
                ]
            fk_blocker = None
            try:
                fk_issues = conn.execute("PRAGMA foreign_key_check").fetchall()
                if fk_issues:
                    fk_blocker = f"Foreign key violation in state database ({len(fk_issues)} row(s))."
            except sqlite3.OperationalError as exc:
                fk_blocker = f"Could not check foreign keys in state database: {exc}."
        finally:
            conn.close()

        schema_complete = bool(schema_gaps["is_complete"])
        blocking_reasons = [r for c in conflicts for r in c["blocking_reasons"]]
        for name, mismatches in schema_gaps["invalid_indexes"].items():
            if name == "idx_probe_results_dispatch" and mismatches == ["unique:False!=True"]:
                continue  # The draft shape is repairable if dispatch IDs are distinct.
            blocking_reasons.append(f"Unsupported definition for index {name}: {', '.join(mismatches)}.")
        if probe_dispatch_dups:
            blocking_reasons.append(
                f"probe_results has {len(probe_dispatch_dups)} duplicate dispatch_id(s) "
                "blocking UNIQUE idx_probe_results_dispatch rebuild."
            )
        if fk_blocker:
            blocking_reasons.append(fk_blocker)
        planned_retirements = [
            w
            for c in conflicts
            for w in c["workers"]
            if w["planned_action"] == "retire"
        ]
        planned_keeps = [
            w
            for c in conflicts
            for w in c["workers"]
            if w["planned_action"] == "keep"
        ]
        return {
            "state_dir": str(resolved_dir),
            "db_path": str(db_path),
            "schema_version": version,
            "target_schema_version": SCHEMA_VERSION,
            "has_active_worker_index": has_active_index,
            "schema_complete": schema_complete,
            "missing_tables": schema_gaps["missing_tables"],
            "missing_columns": schema_gaps["missing_columns"],
            "missing_indexes": schema_gaps["missing_indexes"],
            "invalid_indexes": schema_gaps["invalid_indexes"],
            "missing_constraints": schema_gaps["missing_constraints"],
            "missing_triggers": schema_gaps["missing_triggers"],
            "needs_upgrade": version < SCHEMA_VERSION or not has_active_index or not schema_complete,
            "already_current": (
                version == SCHEMA_VERSION
                and has_active_index
                and schema_complete
                and not conflicts
                and not blocking_reasons
            ),
            "conflict_task_count": len(conflicts),
            "conflict_worker_count": sum(len(c["workers"]) for c in conflicts),
            "recoverable": not blocking_reasons,
            "blocking_reasons": blocking_reasons,
            "planned_retirements": planned_retirements,
            "planned_keeps": planned_keeps,
            "conflicts": conflicts,
        }


    @classmethod
    def recover_upgrade(
        cls,
        state_dir: str | Path,
        *,
        dry_run: bool = False,
        force: bool = False,
    ) -> dict[str, Any]:
        """Inspect and recover legacy duplicate active worker rows, then complete schema upgrade."""
        _assert_schema_version_synced()
        pre = cls.inspect_upgrade_conflicts(state_dir, force=force)
        if dry_run:
            pre["dry_run"] = True
            pre["upgraded"] = False
            pre["retired_workers"] = []
            pre["kept_workers"] = pre["planned_keeps"]
            return pre

        if not pre["recoverable"]:
            raise ConflictError(
                "Cannot complete schema upgrade recovery automatically: "
                + " ".join(pre["blocking_reasons"]),
                details={
                    "schema_version": pre["schema_version"],
                    "target_schema_version": SCHEMA_VERSION,
                    "blocking_reasons": pre["blocking_reasons"],
                    "conflicts": pre["conflicts"],
                },
            )

        resolved_dir = Path(state_dir)
        db_path = resolved_dir / "state.db"

        helper = cls.__new__(cls)
        helper.state_dir = resolved_dir
        helper.db_path = db_path
        helper._tx_local = threading.local()

        retired_workers: list[dict[str, Any]] = []
        kept_workers: list[dict[str, Any]] = []

        conn = helper._open_connection(foreign_keys=False)
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("BEGIN IMMEDIATE")
            try:
                version = int(conn.execute("PRAGMA user_version").fetchone()[0])
                if version > SCHEMA_VERSION:
                    raise MaoError(
                        f"Database schema version {version} is newer than supported version {SCHEMA_VERSION}"
                    )
                _reject_legacy_state_conn(conn)
                has_existing_tables = any(
                    helper._table_exists(conn, t)
                    for t in (
                        "runs",
                        "tasks",
                        "dispatches",
                        "workers",
                        "messages",
                        "probe_baselines",
                        "probe_results",
                        "worktrees",
                    )
                )
                had_active_index = _has_index_conn(conn, "idx_workers_one_active_per_task")
                pre_gaps = _inspect_schema_gaps_conn(conn)
                conflicts = _inspect_duplicate_active_workers_conn(conn, force=force)

                if any(not c["recoverable"] for c in conflicts):
                    blocking = [r for c in conflicts for r in c["blocking_reasons"]]
                    raise ConflictError(
                        "Cannot complete schema upgrade recovery automatically: "
                        + " ".join(blocking),
                        details={
                            "schema_version": version,
                            "target_schema_version": SCHEMA_VERSION,
                            "blocking_reasons": blocking,
                            "conflicts": conflicts,
                        },
                    )

                if (
                    version == SCHEMA_VERSION
                    and had_active_index
                    and pre_gaps["is_complete"]
                    and not conflicts
                ):
                    conn.execute("COMMIT")
                    already_current = True
                else:
                    already_current = False
                    helper._run_schema_migrations(
                        conn,
                        version=version,
                        has_existing_tables=has_existing_tables,
                        repair_schema=not pre_gaps["is_complete"],
                    )

                    now = utc_now_iso()
                    has_questions = helper._table_exists(conn, "questions")
                    for conflict in conflicts:
                        for w in conflict["workers"]:
                            if w["planned_action"] == "keep":
                                kept_workers.append(w)
                                continue
                            if w["planned_action"] != "retire":
                                continue
                            exit_conf = now if w["liveness"] == "exited" else None
                            conn.execute(
                                "UPDATE workers SET status = 'exited', "
                                "ended_at = COALESCE(ended_at, ?), "
                                "termination_reason = COALESCE(termination_reason, 'legacy_upgrade_retired'), "
                                "termination_pending = 0, "
                                "exit_confirmed_at = COALESCE(exit_confirmed_at, ?) "
                                "WHERE worker_id = ? AND status IN ('starting', 'running', 'stalled')",
                                (now, exit_conf, w["worker_id"]),
                            )
                            disp_row = conn.execute(
                                "SELECT dispatch_id, task_id, status FROM dispatches WHERE dispatch_id = ?",
                                (w["dispatch_id"],),
                            ).fetchone()
                            if (
                                disp_row is not None
                                and disp_row["status"] not in TERMINAL_DISPATCH_STATUSES
                            ):
                                conn.execute(
                                    "UPDATE dispatches SET status = 'failed', "
                                    "ended_at = COALESCE(ended_at, ?), "
                                    "last_failure = COALESCE(last_failure, ?) "
                                    "WHERE dispatch_id = ?",
                                    (
                                        now,
                                        f"Retired conflicting legacy worker {w['worker_id']} during schema upgrade ({w['liveness_reason']})",
                                        w["dispatch_id"],
                                    ),
                                )
                                if has_questions:
                                    conn.execute(
                                        "UPDATE questions SET status = 'closed', "
                                        "closed_at = COALESCE(closed_at, ?) "
                                        "WHERE dispatch_id = ? AND status = 'pending'",
                                        (now, w["dispatch_id"]),
                                    )
                                conn.execute(
                                    "UPDATE tasks SET status = 'failed', updated_at = ? "
                                    "WHERE task_id = ? AND current_dispatch_id = ? "
                                    "AND status IN ('dispatched', 'running')",
                                    (now, w["task_id"], w["dispatch_id"]),
                                )
                            retired_workers.append(w)

                    remaining_conflicts = _inspect_duplicate_active_workers_conn(
                        conn, force=force
                    )
                    if remaining_conflicts:
                        raise _build_upgrade_conflict_error(
                            resolved_dir, version, remaining_conflicts
                        )

                    for stmt in _SCHEMA_STATEMENTS:
                        conn.execute(stmt)

                    post_gaps = _inspect_schema_gaps_conn(conn)
                    if not post_gaps["is_complete"]:
                        raise MaoError(
                            "Database schema remains incomplete after upgrade recovery",
                            details={
                                "schema_version": version,
                                "target_schema_version": SCHEMA_VERSION,
                                **post_gaps,
                            },
                        )

                    fk_issues = conn.execute("PRAGMA foreign_key_check").fetchall()
                    if fk_issues:
                        raise MaoError(
                            f"Foreign key violation after schema migration ({len(fk_issues)} row(s))"
                        )
                    conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
                    conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

        _harden_db_files(db_path)
        return {
            "state_dir": str(resolved_dir),
            "db_path": str(db_path),
            "dry_run": False,
            "previous_schema_version": version,
            "schema_version": SCHEMA_VERSION,
            "target_schema_version": SCHEMA_VERSION,
            "upgraded": not already_current,
            "already_current": already_current,
            "conflicts_resolved": len(conflicts),
            "retired_workers": retired_workers,
            "kept_workers": kept_workers,
        }


    def _init_schema(self) -> None:
        _assert_schema_version_synced()
        # Fast path: avoid acquiring a SQLite write lock (BEGIN IMMEDIATE + DDL) on every
        # CLI invocation once the database is already at SCHEMA_VERSION in WAL mode with
        # all expected tables, columns, constraints, and indexes present.
        if self.db_path.is_file():
            check_conn = self._open_connection(foreign_keys=True)
            try:
                version = int(check_conn.execute("PRAGMA user_version").fetchone()[0])
                if version > SCHEMA_VERSION:
                    raise MaoError(
                        f"Database schema version {version} is newer than supported version {SCHEMA_VERSION}"
                    )
                if version == SCHEMA_VERSION:
                    jmode = str(check_conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
                    if jmode == "wal":
                        schema_ver = int(check_conn.execute("PRAGMA schema_version").fetchone()[0])
                        try:
                            st = os.stat(self.db_path)
                            cache_key: tuple[str, int, int, int, int, int] | None = (
                                os.path.realpath(self.db_path),
                                st.st_dev,
                                st.st_ino,
                                schema_ver,
                                version,
                                SCHEMA_VERSION,
                            )
                        except OSError:
                            cache_key = None
                        if cache_key is not None:
                            with _VERIFIED_SCHEMA_LOCK:
                                if cache_key in _VERIFIED_SCHEMA_CACHE:
                                    _harden_db_files(self.db_path)
                                    return
                        _reject_legacy_state_conn(check_conn)
                        gaps = _inspect_schema_gaps_conn(check_conn)
                        if gaps["is_complete"]:
                            if cache_key is not None:
                                with _VERIFIED_SCHEMA_LOCK:
                                    if len(_VERIFIED_SCHEMA_CACHE) >= _MAX_VERIFIED_SCHEMA_CACHE:
                                        _VERIFIED_SCHEMA_CACHE.clear()
                                    _VERIFIED_SCHEMA_CACHE.add(cache_key)
                            _harden_db_files(self.db_path)
                            return
                else:
                    _reject_legacy_state_conn(check_conn)
                    if _table_exists_conn(check_conn, "workers"):
                        conflicts = _inspect_duplicate_active_workers_conn(check_conn)
                        if conflicts:
                            raise _build_upgrade_conflict_error(
                                self.state_dir, version, conflicts
                            )
            finally:
                check_conn.close()

        # Open with foreign_keys OFF so table rebuild migrations can swap referenced tables safely.
        conn = self._open_connection(foreign_keys=False)
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("BEGIN IMMEDIATE")
            try:
                version = int(conn.execute("PRAGMA user_version").fetchone()[0])
                if version > SCHEMA_VERSION:
                    raise MaoError(
                        f"Database schema version {version} is newer than supported version {SCHEMA_VERSION}"
                    )
                _reject_legacy_state_conn(conn)
                has_existing_tables = any(
                    self._table_exists(conn, t)
                    for t in (
                        "runs",
                        "tasks",
                        "dispatches",
                        "workers",
                        "messages",
                        "probe_baselines",
                        "probe_results",
                        "worktrees",
                    )
                )
                if has_existing_tables:
                    pre_gaps = _inspect_schema_gaps_conn(conn)
                    needs_migration = (version < SCHEMA_VERSION) or (not pre_gaps["is_complete"])
                    repair_schema = not pre_gaps["is_complete"]
                else:
                    needs_migration = True
                    repair_schema = False
                if needs_migration:
                    if has_existing_tables and self._table_exists(conn, "workers"):
                        conflicts = _inspect_duplicate_active_workers_conn(conn)
                        if conflicts:
                            raise _build_upgrade_conflict_error(
                                self.state_dir, version, conflicts
                            )
                    self._run_schema_migrations(
                        conn,
                        version=version,
                        has_existing_tables=has_existing_tables,
                        repair_schema=repair_schema,
                    )
                    for stmt in _SCHEMA_STATEMENTS:
                        conn.execute(stmt)
                    post_gaps = _inspect_schema_gaps_conn(conn)
                    if not post_gaps["is_complete"]:
                        raise MaoError(
                            "Database schema remains incomplete after migration",
                            details={
                                "schema_version": version,
                                "target_schema_version": SCHEMA_VERSION,
                                **post_gaps,
                            },
                        )
                    fk_issues = conn.execute("PRAGMA foreign_key_check").fetchall()
                    if fk_issues:
                        raise MaoError(
                            f"Foreign key violation after schema migration ({len(fk_issues)} row(s))"
                        )
                    if version < SCHEMA_VERSION:
                        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
                conn.execute("COMMIT")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()
        _harden_db_files(self.db_path)

