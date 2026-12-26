"""Durable SQLite state store and DAG engine for mao."""

from __future__ import annotations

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
from tempfile import TemporaryDirectory
import threading
from typing import Any, Callable, Iterator

from mao import outcome as outcome_v2
from mao import effects, outcome_git, outcome_providers, task_profiles
from mao.outcome_files import CollectionError, read_structured, relative_paths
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
    VERIFICATION_STATUSES,
    WORKER_STATUSES,
    canonicalize_local_path,
    normalize_system_alias,
    compute_worker_liveness,
    ensure_private_dir,
    get_process_start_token,
    harden_private_dir,
    inspect_worker_process,
    is_pid_alive,
    normalize_task_path,
    dispatch_timestamp,
    utc_now_iso,
    utc_today_str,
    validate_pool_policy,
    validate_safe_id,
    wave_block,
)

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

_V11_DISPATCHES_TABLE_SQL = """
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
        prior_worker_override_json TEXT
    )
"""

_V11_WORKERS_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS workers (
        worker_id TEXT PRIMARY KEY,
        dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id),
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        adapter TEXT NOT NULL CHECK(adapter IN ('claude','agy','generic')),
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

_DISPATCH_BINDING_COLUMNS = (
    "protocol", "spec_version", "spec_sha", "task_md_sha", "workspace_id",
    "generation", "launch_spec_hash",
)
_DISPATCHES_TABLE_SQL = _V11_DISPATCHES_TABLE_SQL.replace(
    "prior_worker_override_json TEXT",
    """prior_worker_override_json TEXT,
        protocol TEXT NOT NULL DEFAULT 'one-v1' CHECK(protocol IN ('one-v1','outcome-v2')),
        spec_version INTEGER CHECK(spec_version > 0),
        spec_sha TEXT CHECK(length(spec_sha) = 64),
        task_md_sha TEXT CHECK(length(task_md_sha) = 64),
        workspace_id TEXT REFERENCES workspaces(id),
        generation INTEGER CHECK(generation > 0),
        launch_spec_hash TEXT CHECK(length(launch_spec_hash) = 64),
        launch_spec_json TEXT,
        FOREIGN KEY (task_id, spec_version) REFERENCES task_specs(task_id, version),
        CHECK(protocol = 'one-v1' OR (
            spec_version IS NOT NULL AND spec_sha IS NOT NULL AND task_md_sha IS NOT NULL
            AND workspace_id IS NOT NULL AND generation IS NOT NULL AND launch_spec_hash IS NOT NULL
            AND launch_token IS NOT NULL AND upstream_dispatches_json IS NOT NULL
        ))""",
)
_WORKERS_TABLE_SQL = _V11_WORKERS_TABLE_SQL.replace(
    "'claude','agy','generic'", "'claude','agy','codex','generic'"
)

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
)


_DB_SCHEMA_VERSION = 15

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
    "dispatches": ("CHECK(protocol IN ('one-v1','outcome-v2'))", "REFERENCES workspaces(id)",
                   "REFERENCES task_specs(task_id, version)", "CHECK(protocol = 'one-v1'"),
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


_V11_REQUIRED_TABLE_COLUMNS = dict(_REQUIRED_TABLE_COLUMNS)
_V11_REQUIRED_TABLE_DDL_TOKENS = dict(_REQUIRED_TABLE_DDL_TOKENS)
_V11_REQUIRED_INDEXES = _REQUIRED_INDEXES
_V11_REQUIRED_INDEX_SPECS = dict(_REQUIRED_INDEX_SPECS)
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
    if SCHEMA_VERSION != _DB_SCHEMA_VERSION:
        raise MaoError(
            f"Code schema version mismatch: mao.models.SCHEMA_VERSION={SCHEMA_VERSION} "
            f"but mao.db implements v{_DB_SCHEMA_VERSION}; refusing to migrate or stamp user_version.",
            details={
                "models_schema_version": SCHEMA_VERSION,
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


def _inspect_schema_gaps_conn(
    conn: sqlite3.Connection, *, include_outcome: bool = True
) -> dict[str, Any]:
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

    required_columns = _REQUIRED_TABLE_COLUMNS if include_outcome else _V11_REQUIRED_TABLE_COLUMNS
    required_constraints = _REQUIRED_TABLE_DDL_TOKENS if include_outcome else _V11_REQUIRED_TABLE_DDL_TOKENS
    required_indexes = _REQUIRED_INDEXES if include_outcome else _V11_REQUIRED_INDEXES
    index_specs = _REQUIRED_INDEX_SPECS if include_outcome else _V11_REQUIRED_INDEX_SPECS
    missing_triggers = []
    if include_outcome:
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

    missing_columns: dict[str, list[str]] = {}
    for table, required_cols in required_columns.items():
        if table not in existing_tables:
            continue
        actual_cols = _table_columns_conn(conn, table)
        diff = sorted(required_cols - actual_cols)
        if diff:
            missing_columns[table] = diff

    missing_constraints: dict[str, list[str]] = {}
    for table, required_tokens in required_constraints.items():
        if table not in existing_tables:
            continue
        ddl = existing_tables[table]
        absent = [tok for tok in required_tokens if tok not in ddl]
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


class MaoStore:
    """SQLite-backed state store and DAG coordinator for mao."""

    def __init__(self, state_dir: str | Path) -> None:
        self.state_dir = Path(normalize_system_alias(str(state_dir)))
        ensure_private_dir(self.state_dir)
        self.db_path = self.state_dir / "state.db"
        self._tx_local = threading.local()
        self._readonly = False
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
        store._tx_local = threading.local()
        store._readonly = True
        conn = store._open_connection(foreign_keys=True)
        try:
            version = int(conn.execute("PRAGMA user_version").fetchone()[0])
            if version > SCHEMA_VERSION:
                raise MaoError(
                    f"Database schema version {version} is newer than supported version {SCHEMA_VERSION}",
                    details={"reason": "schema_too_new", "schema_version": version},
                )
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
        finally:
            conn.close()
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

    def _migrate_v0_to_v2(self, conn: sqlite3.Connection) -> None:
        """Upgrade a pre-versioned (v0) mao database to schema v2 without data loss."""
        if self._table_exists(conn, "dispatches"):
            disp_cols = self._table_columns(conn, "dispatches")
            disp_ddl = self._table_ddl(conn, "dispatches")
            if (
                not {"failure_count", "last_failure", "progress_note", "progress_updated_at"}.issubset(disp_cols)
                or "'circuit_broken'" not in disp_ddl
            ):
                self._rebuild_table_preserving_columns(
                    conn, "dispatches", _DISPATCHES_TABLE_SQL
                )

        if self._table_exists(conn, "workers"):
            wrk_cols = self._table_columns(conn, "workers")
            wrk_ddl = self._table_ddl(conn, "workers")
            if (
                not {"prompt_prefix", "supervisor_pid", "termination_reason"}.issubset(wrk_cols)
                or "'abandoned'" not in wrk_ddl
            ):
                self._rebuild_table_preserving_columns(
                    conn, "workers", _WORKERS_TABLE_SQL
                )

        if self._table_exists(conn, "messages"):
            msg_cols = self._table_columns(conn, "messages")
            if "thread_id" not in msg_cols:
                conn.execute("ALTER TABLE messages ADD COLUMN thread_id TEXT")
            if "reply_to" not in msg_cols:
                conn.execute("ALTER TABLE messages ADD COLUMN reply_to TEXT")

    def _migrate_v2_to_v3(
        self, conn: sqlite3.Connection, *, backfill_created_at: bool = True
    ) -> None:
        """Upgrade a schema v2 database to schema v3 without data loss."""
        if self._table_exists(conn, "workers"):
            wrk_cols = self._table_columns(conn, "workers")
            added_created_at = "created_at" not in wrk_cols
            if added_created_at:
                conn.execute("ALTER TABLE workers ADD COLUMN created_at TEXT")
            if (backfill_created_at or added_created_at) and self._table_exists(
                conn, "dispatches"
            ):
                conn.execute(
                    "UPDATE workers SET created_at = ("
                    "  SELECT d.created_at FROM dispatches d WHERE d.dispatch_id = workers.dispatch_id"
                    ") WHERE created_at IS NULL"
                )

    def _migrate_v3_to_v4(self, conn: sqlite3.Connection) -> None:
        """Upgrade a schema v3 database to schema v4 adding numeric CHECK constraints."""
        if self._table_exists(conn, "dispatches"):
            disp_ddl = self._table_ddl(conn, "dispatches")
            if "CHECK(attempt >= 1)" not in disp_ddl or "CHECK(failure_count >= 0)" not in disp_ddl:
                self._rebuild_table_preserving_columns(
                    conn, "dispatches", _DISPATCHES_TABLE_SQL
                )

        if self._table_exists(conn, "workers"):
            wrk_ddl = self._table_ddl(conn, "workers")
            if (
                "CHECK(timeout_sec > 0)" not in wrk_ddl
                or "CHECK(stall_timeout_sec > 0)" not in wrk_ddl
            ):
                self._rebuild_table_preserving_columns(
                    conn, "workers", _WORKERS_TABLE_SQL
                )

    def _migrate_v4_to_v5(self, conn: sqlite3.Connection) -> None:
        """Upgrade a schema v4 database to schema v5 adding launch_token and upstream provenance."""
        if self._table_exists(conn, "dispatches"):
            disp_cols = self._table_columns(conn, "dispatches")
            if "launch_token" not in disp_cols:
                conn.execute("ALTER TABLE dispatches ADD COLUMN launch_token TEXT")
            if "upstream_dispatches_json" not in disp_cols:
                conn.execute(
                    "ALTER TABLE dispatches ADD COLUMN upstream_dispatches_json TEXT"
                )

    def _migrate_v5_to_v6(
        self, conn: sqlite3.Connection, *, backfill_confirmed_exits: bool = True
    ) -> None:
        """Upgrade a schema v5 database to schema v6 adding termination_pending, exit_confirmed_at, process_start_token, and prior-worker overrides."""
        if self._table_exists(conn, "dispatches"):
            disp_cols = self._table_columns(conn, "dispatches")
            if "prior_worker_override" not in disp_cols:
                conn.execute(
                    "ALTER TABLE dispatches ADD COLUMN prior_worker_override "
                    "INTEGER NOT NULL DEFAULT 0 CHECK(prior_worker_override IN (0, 1))"
                )
            if "prior_worker_override_json" not in disp_cols:
                conn.execute(
                    "ALTER TABLE dispatches ADD COLUMN prior_worker_override_json TEXT"
                )

        if self._table_exists(conn, "workers"):
            wrk_cols = self._table_columns(conn, "workers")
            if "termination_pending" not in wrk_cols:
                conn.execute(
                    "ALTER TABLE workers ADD COLUMN termination_pending "
                    "INTEGER NOT NULL DEFAULT 0 CHECK(termination_pending IN (0, 1))"
                )
            added_exit_confirmed_at = "exit_confirmed_at" not in wrk_cols
            if added_exit_confirmed_at:
                conn.execute("ALTER TABLE workers ADD COLUMN exit_confirmed_at TEXT")
            if "process_start_token" not in wrk_cols:
                conn.execute("ALTER TABLE workers ADD COLUMN process_start_token TEXT")

            if backfill_confirmed_exits or added_exit_confirmed_at:
                # Backfill exit_confirmed_at strictly for unambiguously confirmed exits:
                # spawn_failed (never launched) and confirmed remote normal_exit (< 128, != 124).
                # Leave ambiguous pre-claim supervisor_crashed / startup_timeout and local/remote
                # stopped/timed_out/abandoned/124/>=128 rows NULL so live checks/guards apply.
                conn.execute(
                    "UPDATE workers SET exit_confirmed_at = COALESCE(ended_at, created_at) "
                    "WHERE exit_confirmed_at IS NULL "
                    "AND status IN ('exited', 'released') "
                    "AND termination_reason = 'spawn_failed'"
                )
                conn.execute(
                    "UPDATE workers SET exit_confirmed_at = COALESCE(ended_at, created_at) "
                    "WHERE exit_confirmed_at IS NULL "
                    "AND host != 'local' "
                    "AND status IN ('exited', 'released') "
                    "AND termination_reason = 'normal_exit' "
                    "AND exit_code IS NOT NULL AND exit_code >= 0 AND exit_code < 128 AND exit_code != 124"
                )

    def _migrate_v10_to_v11(self, conn: sqlite3.Connection, *, version: int) -> None:
        """Repair pre-release Batch 5 draft v11 tables/indexes without data loss.

        Pre-fix Batch 5 draft DBs stamped user_version = 11 may have:
        - probe_baselines missing eval_seq, anchor_result_id, stale_anchor_result_id, evaluated_runs_json
        - idx_probe_results_dispatch created as a non-unique index on probe_results(dispatch_id)
        - worktrees CHECK constraint lacking 'creating', 'removing', 'reconcile_needed'
        """
        if (
            self._table_exists(conn, "dispatch_evidence")
            and "legacy_probe_label" not in self._table_columns(conn, "dispatch_evidence")
        ):
            conn.execute(
                "ALTER TABLE dispatch_evidence ADD COLUMN legacy_probe_label "
                "INTEGER NOT NULL DEFAULT 0 CHECK(legacy_probe_label IN (0, 1))"
            )
            if version == 10:
                linked_result_guard = (
                    "AND NOT EXISTS (SELECT 1 FROM probe_results p "
                    "WHERE p.dispatch_id = dispatch_evidence.dispatch_id)"
                    if self._table_exists(conn, "probe_results")
                    else ""
                )
                conn.execute(
                    "UPDATE dispatch_evidence SET legacy_probe_label = 1 "
                    "WHERE (mode = 'probe' OR substr(acceptance_version, 1, 6) = 'probe-') "
                    + linked_result_guard
                )

        for table, column, data_type in (
            # Historical claims may already have been replaced. Preserve them for explicit release.
            ("workers", "worktree_claim_id", "INTEGER REFERENCES worktree_claims(claim_id)"),
            ("probe_runs", "started_after_drift_event_id", "INTEGER"),
            ("probe_results", "drift_policy_json", "TEXT"),
        ):
            if self._table_exists(conn, table) and column not in self._table_columns(conn, table):
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {data_type}")

        if self._table_exists(conn, "probe_baselines"):
            pb_cols = self._table_columns(conn, "probe_baselines")
            added_cols: set[str] = set()
            if "eval_seq" not in pb_cols:
                conn.execute(
                    "ALTER TABLE probe_baselines ADD COLUMN eval_seq "
                    "INTEGER NOT NULL DEFAULT 1 CHECK(eval_seq >= 1)"
                )
                added_cols.add("eval_seq")
            if "anchor_result_id" not in pb_cols:
                conn.execute(
                    "ALTER TABLE probe_baselines ADD COLUMN anchor_result_id "
                    "INTEGER NOT NULL DEFAULT 0 CHECK(anchor_result_id >= 0)"
                )
                added_cols.add("anchor_result_id")
            if "stale_anchor_result_id" not in pb_cols:
                conn.execute(
                    "ALTER TABLE probe_baselines ADD COLUMN stale_anchor_result_id INTEGER"
                )
                added_cols.add("stale_anchor_result_id")
            if "evaluated_runs_json" not in pb_cols:
                conn.execute(
                    "ALTER TABLE probe_baselines ADD COLUMN evaluated_runs_json "
                    "TEXT NOT NULL DEFAULT '[]'"
                )
                added_cols.add("evaluated_runs_json")

            if added_cols:
                has_probe_results = self._table_exists(conn, "probe_results")
                has_drift_events = self._table_exists(conn, "probe_drift_events")
                baseline_rows = conn.execute(
                    "SELECT unit_id, effort, dimension, suite_version, "
                    "baseline_run_id, latest_run_id, stale "
                    "FROM probe_baselines"
                ).fetchall()
                for brow in baseline_rows:
                    b_unit = str(brow["unit_id"])
                    b_effort = str(brow["effort"])
                    b_dim = str(brow["dimension"])
                    b_sv = str(brow["suite_version"])
                    b_base_run = str(brow["baseline_run_id"])
                    b_latest_run = str(brow["latest_run_id"])
                    b_stale = bool(brow["stale"])

                    runs: list[str] = []
                    if b_base_run:
                        runs.append(b_base_run)
                    if has_drift_events:
                        last_reset = conn.execute(
                            "SELECT MAX(event_id) AS max_id FROM probe_drift_events "
                            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ? "
                            "AND event_type = 'baseline_reset'",
                            (b_unit, b_effort, b_dim, b_sv),
                        ).fetchone()
                        after_event_id = (
                            int(last_reset["max_id"])
                            if (last_reset is not None and last_reset["max_id"] is not None)
                            else 0
                        )
                        ev_rows = conn.execute(
                            "SELECT probe_run_id FROM probe_drift_events "
                            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ? "
                            "AND event_id > ? AND probe_run_id IS NOT NULL "
                            "AND event_type IN ('baseline_established', 'drift_frozen', 'drift_cleared_by_probe') "
                            "ORDER BY event_id ASC",
                            (b_unit, b_effort, b_dim, b_sv, after_event_id),
                        ).fetchall()
                        for er in ev_rows:
                            rid = str(er["probe_run_id"])
                            if rid and rid not in runs:
                                runs.append(rid)
                    if b_latest_run and b_latest_run not in runs:
                        runs.append(b_latest_run)

                    eval_seq = max(1, len(runs))
                    anchor_result_id = 0
                    stale_anchor_result_id: int | None = None
                    if has_probe_results:
                        if runs:
                            placeholders = ",".join("?" for _ in runs)
                            max_res = conn.execute(
                                f"SELECT MAX(probe_result_id) AS max_id FROM probe_results "
                                f"WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ? "
                                f"AND probe_run_id IN ({placeholders})",
                                (b_unit, b_effort, b_dim, b_sv, *runs),
                            ).fetchone()
                            if max_res is not None and max_res["max_id"] is not None:
                                anchor_result_id = int(max_res["max_id"])
                        if b_stale:
                            stale_res = conn.execute(
                                "SELECT MAX(probe_result_id) AS max_id FROM probe_results "
                                "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ? "
                                "AND probe_run_id = ?",
                                (b_unit, b_effort, b_dim, b_sv, b_latest_run),
                            ).fetchone()
                            if stale_res is not None and stale_res["max_id"] is not None:
                                stale_anchor_result_id = int(stale_res["max_id"])
                            else:
                                stale_anchor_result_id = anchor_result_id

                    evaluated_runs_json = json.dumps(runs, sort_keys=True, separators=(",", ":"))
                    set_clauses: list[str] = []
                    params: list[Any] = []
                    if "eval_seq" in added_cols:
                        set_clauses.append("eval_seq = ?")
                        params.append(eval_seq)
                    if "anchor_result_id" in added_cols:
                        set_clauses.append("anchor_result_id = ?")
                        params.append(anchor_result_id)
                    if "stale_anchor_result_id" in added_cols:
                        set_clauses.append("stale_anchor_result_id = ?")
                        params.append(stale_anchor_result_id)
                    if "evaluated_runs_json" in added_cols:
                        set_clauses.append("evaluated_runs_json = ?")
                        params.append(evaluated_runs_json)
                    if set_clauses:
                        params.extend([b_unit, b_effort, b_dim, b_sv])
                        conn.execute(
                            f"UPDATE probe_baselines SET {', '.join(set_clauses)} "
                            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ?",
                            tuple(params),
                        )

        if self._table_exists(conn, "probe_results"):
            idx_row = conn.execute(
                "SELECT tbl_name, sql FROM sqlite_master "
                "WHERE type = 'index' AND name = 'idx_probe_results_dispatch'"
            ).fetchone()
            if idx_row is not None:
                mismatches = _validate_index_definition_conn(
                    conn,
                    "idx_probe_results_dispatch",
                    str(idx_row["tbl_name"] or ""),
                    str(idx_row["sql"] or ""),
                    _REQUIRED_INDEX_SPECS["idx_probe_results_dispatch"],
                )
                # Only repair the exact pre-release Batch 5 draft shape (non-unique index on probe_results(dispatch_id)).
                # Any wrong-table/wrong-column/partial mismatch stays untouched so post-migration validation fails closed.
                if mismatches == ["unique:False!=True"]:
                    dup_rows = conn.execute(
                        "SELECT dispatch_id, COUNT(*) AS cnt FROM probe_results "
                        "GROUP BY dispatch_id HAVING COUNT(*) > 1 "
                        "ORDER BY dispatch_id ASC"
                    ).fetchall()
                    if dup_rows:
                        dups = [
                            {"dispatch_id": str(r["dispatch_id"]), "count": int(r["cnt"])}
                            for r in dup_rows
                        ]
                        raise ConflictError(
                            f"Cannot rebuild idx_probe_results_dispatch as UNIQUE: found {len(dups)} "
                            "dispatch_id(s) with multiple probe_results rows",
                            details={
                                "reason": "duplicate_probe_result_dispatch_ids",
                                "duplicates": dups,
                            },
                        )
                    conn.execute("DROP INDEX idx_probe_results_dispatch")
                    conn.execute(
                        "CREATE UNIQUE INDEX idx_probe_results_dispatch ON probe_results(dispatch_id)"
                    )

        if self._table_exists(conn, "worktrees"):
            wt_ddl = self._table_ddl(conn, "worktrees")
            if any(tok not in wt_ddl for tok in ("'creating'", "'removing'", "'reconcile_needed'")):
                wt_idx_row = conn.execute(
                    "SELECT tbl_name, sql FROM sqlite_master "
                    "WHERE type = 'index' AND name = 'idx_worktrees_active_path'"
                ).fetchone()
                wt_idx_invalid = False
                if wt_idx_row is not None:
                    wt_idx_invalid = bool(
                        _validate_index_definition_conn(
                            conn,
                            "idx_worktrees_active_path",
                            str(wt_idx_row["tbl_name"] or ""),
                            str(wt_idx_row["sql"] or ""),
                            _REQUIRED_INDEX_SPECS["idx_worktrees_active_path"],
                        )
                    )
                if not wt_idx_invalid:
                    self._rebuild_table_preserving_columns(conn, "worktrees", _WORKTREES_TABLE_SQL)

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
        # Snapshot pre-migration column presence so table-rebuild migrations (v0->v2 / v3->v4)
        # do not mask missing columns that still require one-time data backfills.
        pre_worker_cols = (
            self._table_columns(conn, "workers")
            if self._table_exists(conn, "workers")
            else set()
        )
        need_created_at_backfill = version < 3 or (
            bool(pre_worker_cols) and "created_at" not in pre_worker_cols
        )
        need_exit_confirmed_backfill = version < 6 or (
            bool(pre_worker_cols) and "exit_confirmed_at" not in pre_worker_cols
        )

        repair_legacy = repair_schema and not _inspect_schema_gaps_conn(
            conn, include_outcome=False
        )["is_complete"]
        if repair_legacy or version < 2:
            self._migrate_v0_to_v2(conn)
        if repair_legacy or version < 3:
            self._migrate_v2_to_v3(
                conn, backfill_created_at=need_created_at_backfill
            )
        if repair_legacy or version < 4:
            self._migrate_v3_to_v4(conn)
        if repair_legacy or version < 5:
            self._migrate_v4_to_v5(conn)
        if repair_legacy or version < 6:
            self._migrate_v5_to_v6(
                conn, backfill_confirmed_exits=need_exit_confirmed_backfill
            )
        if repair_legacy or version < 11:
            self._migrate_v10_to_v11(conn, version=version)

        if repair_schema or version < 12:
            self._migrate_v11_to_v12(conn)
        if self._table_exists(conn, "dispatches") and "launch_spec_json" not in self._table_columns(conn, "dispatches"):
            conn.execute("ALTER TABLE dispatches ADD COLUMN launch_spec_json TEXT")
        if self._table_exists(conn, "effect_events") and "'confirmed'" not in self._table_ddl(conn, "effect_events"):
            self._rebuild_table_preserving_columns(conn, "effect_events", _EFFECT_EVENTS_TABLE_SQL)

    def _migrate_v11_to_v12(self, conn: sqlite3.Connection) -> None:
        if self._table_exists(conn, "receipts") and "launch_token_sha" not in self._table_columns(conn, "receipts"):
            conn.execute(
                "ALTER TABLE receipts ADD COLUMN launch_token_sha TEXT CHECK(length(launch_token_sha) = 64)"
            )
        for table, ddl in (("dispatches", _DISPATCHES_TABLE_SQL), ("workers", _WORKERS_TABLE_SQL)):
            if not self._table_exists(conn, table):
                continue
            current = self._table_ddl(conn, table)
            if all(token in current for token in _OUTCOME_REQUIRED_CONSTRAINTS[table]) and (
                table != "dispatches"
                or set(_DISPATCH_BINDING_COLUMNS) <= self._table_columns(conn, table)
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
                gaps = _inspect_schema_gaps_conn(check_conn)
                if version == SCHEMA_VERSION and gaps["is_complete"]:
                    jmode = str(check_conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
                    if jmode == "wal":
                        _harden_db_files(self.db_path)
                        return
                elif _table_exists_conn(check_conn, "workers"):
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
                pre_gaps = _inspect_schema_gaps_conn(conn)
                needs_migration = (version < SCHEMA_VERSION) or (not pre_gaps["is_complete"])
                if needs_migration:
                    if self._table_exists(conn, "workers"):
                        conflicts = _inspect_duplicate_active_workers_conn(conn)
                        if conflicts:
                            raise _build_upgrade_conflict_error(
                                self.state_dir, version, conflicts
                            )
                    self._run_schema_migrations(
                        conn,
                        version=version,
                        has_existing_tables=has_existing_tables,
                        repair_schema=not pre_gaps["is_complete"],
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

        conn = self._open_connection()
        self._tx_local.conn = conn
        self._tx_local.write = write
        self._tx_local.depth = 1
        try:
            if write:
                conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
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
            conn.close()

    # ------------------------------------------------------------------
    # Internal lookup / hydration helpers (require active connection)
    # ------------------------------------------------------------------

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

    def _hydrate_task(self, conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        task_id = row["task_id"]
        depends_on = [
            r["depends_on_task_id"]
            for r in conn.execute(
                "SELECT depends_on_task_id FROM task_dependencies "
                "WHERE task_id = ? ORDER BY depends_on_task_id ASC",
                (task_id,),
            ).fetchall()
        ]
        dependents = [
            r["task_id"]
            for r in conn.execute(
                "SELECT task_id FROM task_dependencies "
                "WHERE depends_on_task_id = ? ORDER BY task_id ASC",
                (task_id,),
            ).fetchall()
        ]
        open_gate_ids = [
            r["gate_id"]
            for r in conn.execute(
                "SELECT gate_id FROM gates "
                "WHERE task_id = ? AND status = 'open' ORDER BY created_at ASC, gate_id ASC",
                (task_id,),
            ).fetchall()
        ]
        receipt_row = conn.execute(
            "SELECT r.* FROM receipts r "
            "JOIN dispatches d ON d.dispatch_id = r.dispatch_id "
            "WHERE r.task_id = ? "
            "ORDER BY d.attempt DESC, r.rowid DESC LIMIT 1",
            (task_id,),
        ).fetchone()
        progress_note = None
        progress_updated_at = None
        if row["current_dispatch_id"] is not None:
            curr_disp = conn.execute(
                "SELECT progress_note, progress_updated_at FROM dispatches WHERE dispatch_id = ?",
                (row["current_dispatch_id"],),
            ).fetchone()
            if curr_disp is not None:
                progress_note = curr_disp["progress_note"]
                progress_updated_at = curr_disp["progress_updated_at"]
        return {
            "task_id": task_id,
            "run_id": row["run_id"],
            "slug": row["slug"],
            "title": row["title"],
            "brief_path": row["brief_path"],
            "task_dir": row["task_dir"],
            "result_file": row["result_file"],
            "status": row["status"],
            "pre_block_status": row["pre_block_status"],
            "current_dispatch_id": row["current_dispatch_id"],
            "progress_note": progress_note,
            "progress_updated_at": progress_updated_at,
            "verification_status": row["verification_status"],
            "verification_notes": row["verification_notes"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "depends_on": depends_on,
            "dependents": dependents,
            "open_gate_ids": open_gate_ids,
            "latest_receipt": _deserialize_receipt(receipt_row) if receipt_row else None,
        }

    def _hydrate_dispatch(self, conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        dispatch_id = row["dispatch_id"]
        chain: list[str] = []
        seen: set[str] = set()
        curr_id: str | None = dispatch_id
        curr_row: sqlite3.Row | None = row
        while curr_id is not None and curr_id not in seen:
            seen.add(curr_id)
            chain.append(curr_id)
            if curr_row is None:
                curr_row = conn.execute(
                    "SELECT dispatch_id, retry_of FROM dispatches WHERE dispatch_id = ?",
                    (curr_id,),
                ).fetchone()
            if curr_row is None:
                break
            curr_id = curr_row["retry_of"]
            curr_row = None
        chain.reverse()

        worker_row = conn.execute(
            "SELECT * FROM workers WHERE dispatch_id = ?", (dispatch_id,)
        ).fetchone()
        receipt_row = conn.execute(
            "SELECT * FROM receipts WHERE dispatch_id = ?", (dispatch_id,)
        ).fetchone()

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
            if "protocol" in keys and row["protocol"] == "outcome-v2" else {}
        )
        if row["launch_spec_json"] is not None:
            binding["launch_spec_hash"] = row["launch_spec_hash"]
        return {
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
            "progress_updated_at": row["progress_updated_at"] if "progress_updated_at" in keys else None,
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

    def _check_cycle_from(
        self, conn: sqlite3.Connection, task_id: str, depends_on_task_id: str
    ) -> None:
        """Raise CycleError if adding (task_id depends on depends_on_task_id) creates a cycle."""
        if task_id == depends_on_task_id:
            raise CycleError(
                f"Task {task_id!r} cannot depend on itself",
                details={"cycle": [task_id, task_id]},
            )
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
            dep_rows = conn.execute(
                "SELECT depends_on_task_id FROM task_dependencies WHERE task_id = ?",
                (current,),
            ).fetchall()
            for dep_row in dep_rows:
                nxt = dep_row["depends_on_task_id"]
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
            "WHERE td.task_id = ? AND dep.status != 'completed' "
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

    def _has_ingestable_dispatch_conn(
        self, conn: sqlite3.Connection, task_row: sqlite3.Row
    ) -> sqlite3.Row | None:
        """Return task's current dispatch row if it is active or eligible for receipt ingestion."""
        curr_disp_id = task_row["current_dispatch_id"]
        if curr_disp_id is None:
            return None
        disp_row = conn.execute(
            "SELECT dispatch_id, task_id, status FROM dispatches WHERE dispatch_id = ?",
            (curr_disp_id,),
        ).fetchone()
        if disp_row is None:
            return None
        if conn.execute(
            "SELECT 1 FROM receipts WHERE dispatch_id = ? LIMIT 1",
            (curr_disp_id,),
        ).fetchone():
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
        if (
            disp_row["status"] == "circuit_broken"
            and worker_row is not None
            and worker_row["host"] != "local"
            and worker_row["status"] in ("exited", "released")
            and worker_row["termination_reason"] == "normal_exit"
        ):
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
        visited: set[str] = set()
        order: list[str] = []
        queue: list[str] = [task_id]
        while queue:
            curr = queue.pop(0)
            rows = conn.execute(
                "SELECT task_id FROM task_dependencies "
                "WHERE depends_on_task_id = ? ORDER BY task_id ASC",
                (curr,),
            ).fetchall()
            for r in rows:
                dep_id = r["task_id"]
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

    def _send_message_conn(
        self,
        conn: sqlite3.Connection,
        run_id: str,
        kind: str,
        *,
        recipient: str = DEFAULT_COORDINATOR_RECIPIENT,
        sender: str = DEFAULT_COORDINATOR_RECIPIENT,
        task_id: str | None = None,
        dispatch_id: str | None = None,
        subject: str = "",
        body: str = "",
        payload: dict[str, Any] | None = None,
        thread_id: str | None = None,
        reply_to: str | None = None,
    ) -> dict[str, Any]:
        self._get_run_row(conn, run_id)
        _validate_enum(kind, MESSAGE_KINDS, "message kind")
        recipient_clean = _require_non_empty_str(recipient, "recipient")
        sender_clean = _require_non_empty_str(sender, "sender")
        payload_dict = _validate_dict(payload, "payload")

        if task_id is not None:
            task_row = self._get_task_row(conn, task_id)
            if task_row["run_id"] != run_id:
                raise ValidationError(
                    f"Task {task_id!r} belongs to run {task_row['run_id']!r}, not {run_id!r}"
                )
        if dispatch_id is not None:
            dispatch_row = self._get_dispatch_row(conn, dispatch_id)
            if dispatch_row["run_id"] != run_id:
                raise ValidationError(
                    f"Dispatch {dispatch_id!r} belongs to run {dispatch_row['run_id']!r}, "
                    f"not {run_id!r}"
                )
            if task_id is not None and dispatch_row["task_id"] != task_id:
                raise ValidationError(
                    f"Dispatch {dispatch_id!r} belongs to task {dispatch_row['task_id']!r}, "
                    f"not {task_id!r}"
                )

        now = utc_now_iso()
        temp_id = f"tmp-{secrets.token_hex(8)}"
        cur = conn.execute(
            "INSERT INTO messages "
            "(message_id, run_id, task_id, dispatch_id, recipient, sender, kind, "
            "subject, body, payload_json, thread_id, reply_to, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                temp_id,
                run_id,
                task_id,
                dispatch_id,
                recipient_clean,
                sender_clean,
                kind,
                str(subject),
                str(body),
                json.dumps(payload_dict, sort_keys=True),
                thread_id,
                reply_to,
                now,
            ),
        )
        seq = cur.lastrowid
        message_id = f"msg-{seq:06d}"
        conn.execute(
            "UPDATE messages SET message_id = ? WHERE seq = ?",
            (message_id, seq),
        )

        # Late heartbeats for already-settled workers must not mutate liveness timestamps.
        if kind == "heartbeat" and dispatch_id is not None:
            cur_w = conn.execute(
                "UPDATE workers SET last_heartbeat_at = ?, stalled_alerted = 0, "
                "status = CASE WHEN status = 'stalled' THEN 'running' ELSE status END "
                "WHERE dispatch_id = ? AND status IN ('running', 'stalled')",
                (now, dispatch_id),
            )
            cur_d = conn.execute(
                "UPDATE dispatches SET status = 'running' "
                "WHERE dispatch_id = ? AND status = 'stalled'",
                (dispatch_id,),
            )
            if cur_w.rowcount > 0 or cur_d.rowcount > 0:
                conn.execute(
                    "UPDATE tasks SET status = 'running', updated_at = ? "
                    "WHERE current_dispatch_id = ? AND status IN ('dispatched', 'ready') "
                    "AND EXISTS ("
                    "  SELECT 1 FROM dispatches d "
                    "  WHERE d.dispatch_id = tasks.current_dispatch_id AND d.status = 'running'"
                    ")",
                    (now, dispatch_id),
                )

        msg_row = conn.execute("SELECT * FROM messages WHERE seq = ?", (seq,)).fetchone()
        assert msg_row is not None
        return _deserialize_message(msg_row)

    def _ack_messages_conn(
        self,
        conn: sqlite3.Connection,
        message_ids: list[str],
        acked_by: str = DEFAULT_COORDINATOR_RECIPIENT,
        *,
        run_id: str | None = None,
        recipient: str | None = None,
    ) -> list[dict[str, Any]]:
        acked_by_clean = _require_non_empty_str(acked_by, "acked_by")
        scoped_run = _require_non_empty_str(run_id, "run_id") if run_id is not None else None
        scoped_recipient = (
            _require_non_empty_str(recipient, "recipient") if recipient is not None else None
        )
        ids = _validate_str_list(message_ids, "message_ids")
        if not ids:
            return []

        deduped = list(dict.fromkeys(ids))
        placeholders = ",".join("?" for _ in deduped)
        existing_rows = conn.execute(
            f"SELECT message_id, run_id, recipient FROM messages WHERE message_id IN ({placeholders})",
            tuple(deduped),
        ).fetchall()
        row_by_id = {r["message_id"]: r for r in existing_rows}
        missing = [mid for mid in deduped if mid not in row_by_id]
        if missing:
            raise NotFoundError(
                f"Message(s) not found: {', '.join(missing)}",
                details={"missing_message_ids": missing},
            )

        out_of_scope_run = [
            mid for mid in deduped if scoped_run is not None and row_by_id[mid]["run_id"] != scoped_run
        ]
        out_of_scope_recipient = [
            mid
            for mid in deduped
            if scoped_recipient is not None and row_by_id[mid]["recipient"] != scoped_recipient
        ]
        out_of_scope_set = set(out_of_scope_run) | set(out_of_scope_recipient)
        out_of_scope = [mid for mid in deduped if mid in out_of_scope_set]
        if out_of_scope:
            reasons: list[str] = []
            if out_of_scope_run:
                reasons.append(f"run_id != {scoped_run!r}")
            if out_of_scope_recipient:
                reasons.append(f"recipient != {scoped_recipient!r}")
            raise ValidationError(
                f"Message(s) outside ack scope ({', '.join(reasons)}): {', '.join(out_of_scope)}",
                details={
                    "out_of_scope_message_ids": out_of_scope,
                    "run_id": scoped_run,
                    "recipient": scoped_recipient,
                },
            )

        now = utc_now_iso()
        update_clauses = [f"message_id IN ({placeholders})", "acked_at IS NULL"]
        update_params: list[Any] = [now, acked_by_clean, *deduped]
        if scoped_run is not None:
            update_clauses.append("run_id = ?")
            update_params.append(scoped_run)
        if scoped_recipient is not None:
            update_clauses.append("recipient = ?")
            update_params.append(scoped_recipient)
        conn.execute(
            f"UPDATE messages SET acked_at = ?, acked_by = ? "
            f"WHERE {' AND '.join(update_clauses)}",
            tuple(update_params),
        )

        rows = conn.execute(
            f"SELECT * FROM messages WHERE message_id IN ({placeholders})",
            tuple(deduped),
        ).fetchall()
        by_id = {r["message_id"]: _deserialize_message(r) for r in rows}
        return [by_id[mid] for mid in deduped]

    # ------------------------------------------------------------------
    # Failure ledger
    # ------------------------------------------------------------------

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
                dispatch = self._get_dispatch_row(conn, dispatch_id)
                if dispatch["protocol"] == "outcome-v2":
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

    # ------------------------------------------------------------------
    # Quota pools
    # ------------------------------------------------------------------

    _POOL_QUERY = (
        "SELECT p.*, COALESCE((SELECT SUM(r.units) FROM pool_reservations r "
        "WHERE r.pool_id = p.pool_id AND r.released_at IS NULL), 0) AS active_units "
        ", COALESCE(policy.scarcity, 'low') AS scarcity, "
        "COALESCE(policy.reserve_floor, 0) AS reserve_floor, policy.account_plan "
        "FROM quota_pools p LEFT JOIN pool_policies policy ON policy.pool_id = p.pool_id"
    )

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
                    until = (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()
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
            if until and datetime.fromisoformat(until) > datetime.now(timezone.utc):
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

    # ------------------------------------------------------------------
    # Runs
    # ------------------------------------------------------------------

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
                raise ConflictError("Cannot complete a run with an active outcome-v2 workspace claim")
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

    # ------------------------------------------------------------------
    # Tasks & DAG
    # ------------------------------------------------------------------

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

            all_deps_completed = True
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
                if dep_row["status"] != "completed":
                    all_deps_completed = False

            initial_status = "ready" if (not deps or all_deps_completed) else "pending"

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
            ingestable_disp = self._has_ingestable_dispatch_conn(conn, task_row)
            if ingestable_disp is None:
                ingestable_disp = conn.execute(
                    "SELECT dispatch_id, task_id, status FROM dispatches "
                    "WHERE task_id = ? AND status IN ('created', 'running', 'stalled') LIMIT 1",
                    (task_id,),
                ).fetchone()
            if ingestable_disp is not None:
                raise ConflictError(
                    f"Cannot add dependency to task {task_id!r} while dispatch "
                    f"{ingestable_disp['dispatch_id']!r} is {ingestable_disp['status']!r} "
                    "(settle or reopen the task before modifying its dependencies).",
                    details={
                        "task_id": task_id,
                        "dispatch_id": ingestable_disp["dispatch_id"],
                        "dispatch_status": ingestable_disp["status"],
                    },
                )
            self._check_cycle_from(conn, task_id, depends_on_task_id)

            conn.execute(
                "INSERT OR IGNORE INTO task_dependencies (task_id, depends_on_task_id) "
                "VALUES (?, ?)",
                (task_id, depends_on_task_id),
            )
            if task_row["status"] == "ready" and dep_row["status"] != "completed":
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
            return [self._hydrate_task(conn, r) for r in rows]

    def ready_tasks(self, run_id: str | None = None) -> list[dict[str, Any]]:
        return self.list_tasks(run_id=run_id, status="ready")

    def get_dag(self, run_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            self._get_run_row(conn, run_id)
            task_rows = conn.execute(
                "SELECT * FROM tasks WHERE run_id = ? ORDER BY created_at ASC, task_id ASC",
                (run_id,),
            ).fetchall()
            nodes = [self._hydrate_task(conn, r) for r in task_rows]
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

    def verify_task(
        self, task_id: str, status: str = "verified", notes: str = ""
    ) -> dict[str, Any]:
        _validate_enum(status, VERIFICATION_STATUSES, "verification status")
        if not isinstance(notes, str):
            raise ValidationError("notes must be a string")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            task_row = self._get_task_row(conn, task_id)
            target_dispatch_id = task_row["current_dispatch_id"]

            if target_dispatch_id is not None and self._get_dispatch_row(conn, target_dispatch_id)[
                "protocol"
            ] == "outcome-v2":
                raise ConflictError("Use dispatch finish to verify an outcome-v2 task")
            if target_dispatch_id is None and conn.execute(
                "SELECT 1 FROM task_specs WHERE task_id = ? LIMIT 1", (task_id,),
            ).fetchone():
                raise ConflictError("Use dispatch finish to verify a task with a TaskSpec")

            receipt_row = None
            if target_dispatch_id is not None:
                receipt_row = conn.execute(
                    "SELECT * FROM receipts WHERE dispatch_id = ?",
                    (target_dispatch_id,),
                ).fetchone()

            if status == "verified" and receipt_row is None:
                raise ValidationError(
                    "Cannot verify task without a completion receipt on its current dispatch"
                )

            conn.execute(
                "UPDATE tasks SET verification_status = ?, verification_notes = ?, "
                "updated_at = ? WHERE task_id = ?",
                (status, notes, now, task_id),
            )
            if receipt_row is not None:
                self._update_receipt_verification_conn(conn, receipt_row, status, notes, now)

            return self._hydrate_task(conn, self._get_task_row(conn, task_id))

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
                raise ConflictError("Settle the active outcome-v2 dispatch and release its workspace before reopening")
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
                        ing = self._has_ingestable_dispatch_conn(conn, d_row)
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

    # ------------------------------------------------------------------
    # Dispatches
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # Frozen TaskSpecs and workspace ownership
    # ------------------------------------------------------------------

    @staticmethod
    def _outcome_coordinator() -> None:
        from mao.contracts import _coordinator_only

        _coordinator_only("This outcome-v2 operation requires a coordinator process")

    def set_task_spec(
        self, task_id: str, spec: Any, *, version: int | None = None,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        if version is not None:
            _require_positive_int(version, "version")
        raw, sha = outcome_v2.canonical_task_spec(spec)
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
            value["filesystem"] = outcome_v2.local_workspace_identity(root)
        elif not value:
            raise ValidationError("Non-local workspace registration requires provider identity")
        return outcome_v2.canonical_json(value)

    def register_workspace(
        self, workspace_id: str, kind: str, root: str, *, host: str = "local",
        identity: dict[str, Any] | None = None, provider: str | None = None,
        provider_version: str = "1", rebind: bool = False, generation: int | None = None,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        workspace_id = validate_safe_id(workspace_id, "workspace_id")
        _validate_enum(kind, outcome_v2.WORKSPACE_KINDS, "workspace kind")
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
            if outcome_v2.roots_overlap(root, other["root"]) or (
                identity is not None and (
                    identity == other_identity or
                    ("filesystem" in identity and identity["filesystem"] == other_identity.get("filesystem"))
                )
            ):
                raise ConflictError(f"Workspace overlaps active claim on {other['id']!r}")
        if host == "local":
            for row in conn.execute(
                "SELECT d.*, w.workdir FROM workers w JOIN dispatches d USING (dispatch_id) "
                "WHERE d.protocol = 'outcome-v2' AND w.host = 'local' AND ("
                "w.status IN ('starting','running','stalled') OR w.termination_pending = 1 "
                "OR (w.pid IS NOT NULL AND w.exit_confirmed_at IS NULL))",
            ):
                launch = self._stored_launch_spec(row)
                if launch is None or "workspace-write" not in launch["descriptor"]["capabilities"]:
                    continue
                task_root = Path(launch["receipt_file"]).parent.resolve()
                if not task_root.is_relative_to(row["workdir"]) and outcome_v2.roots_overlap(root, str(task_root)):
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
            if outcome_v2.roots_overlap(workspace["root"], workdir):
                raise ConflictError("Workspace overlaps an active or unconfirmed worker directory")
        if workspace["host"] == "local":
            for legacy in conn.execute(
                "SELECT w.worktree_path FROM worktrees w WHERE w.status IN ('creating','removing','reconcile_needed') "
                "OR EXISTS (SELECT 1 FROM worktree_claims c WHERE c.worktree_id = w.worktree_id "
                "AND c.status IN ('active','stale'))",
            ):
                if outcome_v2.roots_overlap(workspace["root"], legacy["worktree_path"]):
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
                (dispatch_id, workspace["root"], outcome_v2.canonical_json(baseline)),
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
                self.release_worker(worker["worker_id"], update_worktree_claim=True)
            return self._release_workspace_conn(conn, dispatch, utc_now_iso())

    def _active_outcome_dispatch(
        self, conn: sqlite3.Connection, dispatch_id: str, *, launch_token: str | None = None,
        authenticate_worker: bool = False,
    ) -> tuple[sqlite3.Row, sqlite3.Row]:
        dispatch = self._get_dispatch_row(conn, dispatch_id)
        if dispatch["protocol"] != "outcome-v2":
            raise ConflictError("Operation requires an outcome-v2 dispatch")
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
    def _require_outcome_token(dispatch: sqlite3.Row, launch_token: str | None) -> None:
        if (
            not isinstance(launch_token, str) or not launch_token.isascii()
            or not secrets.compare_digest(launch_token, dispatch["launch_token"])
        ):
            raise ValidationError("A matching launch_token is required for outcome-v2")

    def _outcome_binding_conn(
        self, conn: sqlite3.Connection, task: sqlite3.Row, protocol: str, spec_version: int | None,
        workspace_id: str | None, override_prior_worker: bool,
    ) -> tuple[sqlite3.Row | None, sqlite3.Row | None, str | None]:
        task_id = task["task_id"]
        if protocol == "one-v1":
            if spec_version is not None or workspace_id is not None or conn.execute(
                "SELECT 1 FROM task_specs WHERE task_id = ? LIMIT 1", (task_id,),
            ).fetchone():
                raise ConflictError("A task with a TaskSpec or workspace binding requires outcome-v2")
            return None, None, None
        self._outcome_coordinator()
        if override_prior_worker:
            raise ValidationError("outcome-v2 requires confirmed prior worker exit")
        if conn.execute(
            "SELECT 1 FROM workspace_claims c JOIN dispatches d ON d.dispatch_id = c.dispatch_id "
            "WHERE d.task_id = ? AND c.state = 'active'", (task_id,),
        ).fetchone():
            raise ConflictError("Task already has a dispatch with an active workspace claim")
        workspace = self._workspace_row(conn, _require_non_empty_str(workspace_id, "workspace_id"))
        spec = self._task_spec_row(conn, task_id, spec_version)
        frozen = json.loads(spec["spec_json"])
        self._assert_effect_retry_conn(conn, task, frozen)
        expected = frozen["workspace"]
        if workspace["kind"] != expected["kind"] or expected["ref"] not in (workspace["id"], workspace["root"]):
            raise ConflictError("Workspace registration does not match the TaskSpec workspace")
        if workspace["kind"] == "task_dir" and workspace["root"] != (
            os.path.realpath(task["task_dir"]) if workspace["host"] == "local" else task["task_dir"]
        ):
            raise ConflictError("task_dir workspace must match the task directory")
        return spec, workspace, outcome_v2.brief_sha(task["brief_path"])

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
        return outcome_v2.digest({
            "dispatch_id": dispatch_id,
            "protocol": "outcome-v2",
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
        brief_sha = outcome_v2.brief_sha(dispatch["brief_path"])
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
        spec = outcome_v2.parse_json(raw)
        if not isinstance(spec, dict) or outcome_v2.digest(spec) != dispatch["launch_spec_hash"]:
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

    def create_dispatch(
        self,
        task_id: str,
        *,
        retry_of: str | None = None,
        change_summary: str = "",
        dispatch_id: str | None = None,
        allow_supersede_created: bool = True,
        override_prior_worker: bool = False,
        protocol: str = "one-v1",
        spec_version: int | None = None,
        workspace_id: str | None = None,
    ) -> dict[str, Any]:
        _validate_enum(protocol, outcome_v2.PROTOCOLS, "protocol")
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
                from mao.orchestration.live import managed_task_checks

                checks = managed_task_checks(managed, task_id)
                if checks and protocol != "outcome-v2":
                    raise ConflictError("Requirement-linked tasks require outcome-v2")
            spec, workspace, task_md_sha = self._outcome_binding_conn(
                conn, task_row, protocol, spec_version, workspace_id, override_prior_worker,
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

            # Guard against overlapping duplicate agents: verify every prior worker on this
            # task without exit_confirmed_at is confirmed exited, or require explicit audited override.
            previously_overridden_ids: set[str] = set()
            for ov_row in conn.execute(
                "SELECT prior_worker_override_json FROM dispatches "
                "WHERE task_id = ? AND prior_worker_override = 1 "
                "AND prior_worker_override_json IS NOT NULL",
                (task_id,),
            ).fetchall():
                try:
                    ov_parsed = json.loads(ov_row["prior_worker_override_json"])
                    if isinstance(ov_parsed, dict):
                        for item in ov_parsed.get("overridden_workers") or []:
                            if isinstance(item, dict) and item.get("worker_id"):
                                previously_overridden_ids.add(str(item["worker_id"]))
                except (json.JSONDecodeError, TypeError):
                    pass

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
                if liveness == "unverifiable" and w_obj["worker_id"] in previously_overridden_ids:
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

            override_flag = 0
            override_json: str | None = None
            if blocking_workers:
                if not override_prior_worker:
                    summary_parts = [
                        f"{bw['worker_id']} (status={bw['status']}, liveness={bw['liveness']}, host={bw['host']})"
                        for bw in blocking_workers
                    ]
                    raise ConflictError(
                        f"Cannot dispatch task {task_id!r} while prior worker(s) are still live or unverifiable: "
                        f"{', '.join(summary_parts)}. "
                        "Confirm the prior process group has exited (or stop it) before retrying, "
                        "or pass --override-prior-worker to record an explicit audited override.",
                        details={
                            "task_id": task_id,
                            "reason": "prior_worker_not_confirmed_exited",
                            "blocking_workers": blocking_workers,
                        },
                    )
                override_flag = 1
                override_json = json.dumps(
                    {
                        "overridden_workers": blocking_workers,
                        "overridden_at": now,
                        "change_summary": change_summary,
                    },
                    sort_keys=True,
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
            launch_spec_hash = (
                self._outcome_launch_hash(
                    final_dispatch_id, spec["spec_sha"], task_md_sha, workspace,
                    self._outcome_upstream_conn(conn, task_id),
                )
                if spec is not None else None
            )

            # Retire any prior unstarted 'created' dispatch on this task when superseding it.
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

            try:
                conn.execute(
                    "INSERT INTO dispatches "
                    "(dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
                    "task_dir, brief_path, status, failure_count, launch_token, "
                    "upstream_dispatches_json, prior_worker_override, prior_worker_override_json, "
                    "created_at, protocol, spec_version, spec_sha, task_md_sha, workspace_id, generation, "
                    "launch_spec_hash) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'created', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
                        override_flag,
                        override_json,
                        dispatch_timestamp(),
                        protocol,
                        spec["version"] if spec is not None else None,
                        spec["spec_sha"] if spec is not None else None,
                        task_md_sha,
                        workspace_id,
                        workspace["generation"] if workspace is not None else None,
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
            if workspace is not None:
                self._claim_workspace_conn(conn, workspace, final_dispatch_id, workspace["generation"])
                conn.execute(
                    "UPDATE tasks SET verification_status = 'unverified', verification_notes = NULL WHERE task_id = ?",
                    (task_id,),
                )
            if override_flag:
                ov_desc = ", ".join(
                    f"{bw['worker_id']} ({bw['status']}/{bw['liveness']}@{bw['host']})"
                    for bw in blocking_workers
                )
                self._send_message_conn(
                    conn,
                    task_row["run_id"],
                    "info",
                    recipient=DEFAULT_COORDINATOR_RECIPIENT,
                    sender=DEFAULT_COORDINATOR_RECIPIENT,
                    task_id=task_id,
                    dispatch_id=final_dispatch_id,
                    subject=f"Prior worker liveness override: {task_row['slug']}",
                    body=(
                        f"Dispatch {final_dispatch_id} created with explicit --override-prior-worker "
                        f"while prior worker(s) were not confirmed exited: {ov_desc}."
                    ),
                    payload={
                        "reason": "prior_worker_override",
                        "dispatch_id": final_dispatch_id,
                        "task_id": task_id,
                        "overridden_workers": blocking_workers,
                        "change_summary": change_summary,
                    },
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
            return [self._hydrate_dispatch(conn, r) for r in rows]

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
            if row["protocol"] == "outcome-v2":
                self._active_outcome_dispatch(conn, dispatch_id)
                if status not in ("running", "stalled", "unverified"):
                    raise ConflictError("Use dispatch finish or reject to settle outcome-v2")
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

    def claim_dispatch_terminal(
        self,
        dispatch_id: str,
        status: str,
        *,
        ended_at: str | None = None,
        last_failure: str | None = None,
        increment_failure: bool = False,
        circuit_break_threshold: int = DEFAULT_CIRCUIT_BREAK_FAILURES,
    ) -> tuple[bool, dict[str, Any]]:
        """Atomically settle an unsettled dispatch; returns (claimed, dispatch)."""
        _validate_enum(status, TERMINAL_DISPATCH_STATUSES, "terminal dispatch status")
        now = ended_at or dispatch_timestamp()
        with self._connect(write=True) as conn:
            row = self._get_dispatch_row(conn, dispatch_id)
            if row["protocol"] == "outcome-v2":
                if status == "completed":
                    raise ConflictError("Use dispatch finish to settle outcome-v2")
                return False, self._hydrate_dispatch(conn, row)
            if row["status"] in TERMINAL_DISPATCH_STATUSES:
                return False, self._hydrate_dispatch(conn, row)
            failure_count = int(row["failure_count"])
            target_status = status
            if increment_failure:
                failure_count += 1
                if failure_count >= circuit_break_threshold:
                    # Remote SSH workers skip local receipt auto-ingestion, so an
                    # unverified exit must not auto-trip circuit_broken and lock out
                    # manual `mao receipt ingest`. Retries remain blocked by
                    # create_dispatch() until receipt ingestion or explicit reopen.
                    defer_remote_break = False
                    if status == "unverified":
                        w_row = conn.execute(
                            "SELECT host FROM workers WHERE dispatch_id = ?",
                            (dispatch_id,),
                        ).fetchone()
                        if w_row is not None and w_row["host"] != "local":
                            defer_remote_break = True
                    if not defer_remote_break:
                        target_status = "circuit_broken"
            new_last_failure = last_failure if last_failure is not None else row["last_failure"]
            cur = conn.execute(
                "UPDATE dispatches SET status = ?, ended_at = COALESCE(ended_at, ?), "
                "failure_count = ?, last_failure = ?, progress_note = NULL, progress_updated_at = NULL "
                "WHERE dispatch_id = ? AND status IN ('created', 'running', 'stalled')",
                (target_status, now, failure_count, new_last_failure, dispatch_id),
            )
            claimed = cur.rowcount == 1
            if claimed:
                # Classify the original signal even if this claim trips the breaker.
                self._record_settlement_failure_conn(conn, dispatch_id, status, new_last_failure)
                self._close_questions_for_dispatch_conn(conn, dispatch_id, now=now)
            return claimed, self._hydrate_dispatch(conn, self._get_dispatch_row(conn, dispatch_id))

    def mark_outcome_worker_ended(self, dispatch_id: str, ended_at: str) -> None:
        """Close process tracking while leaving the outcome and claim open for settlement."""
        with self._connect(write=True) as conn:
            updated = conn.execute(
                "UPDATE dispatches SET status = 'unverified', ended_at = COALESCE(ended_at, ?), "
                "progress_note = NULL, progress_updated_at = NULL "
                "WHERE dispatch_id = ? AND protocol = 'outcome-v2' "
                "AND status IN ('created', 'running', 'stalled') "
                "AND EXISTS (SELECT 1 FROM workers WHERE dispatch_id = dispatches.dispatch_id "
                "AND status IN ('exited', 'stopped', 'timed_out', 'abandoned', 'released'))",
                (ended_at, dispatch_id),
            )
            if updated.rowcount:
                self._close_questions_for_dispatch_conn(conn, dispatch_id, now=ended_at)

    # ------------------------------------------------------------------
    # Workers
    # ------------------------------------------------------------------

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

            if dispatch_row["protocol"] == "outcome-v2":
                _, workspace = self._active_outcome_dispatch(conn, dispatch_id)
                self._assert_workspace_identity(workspace)
                if host_clean == "local":
                    workdir_clean = os.path.realpath(workdir_clean)
                if (host_clean, workdir_clean) != (workspace["host"], workspace["root"]):
                    raise ConflictError("Worker directory does not match the frozen workspace")
                if skip_permissions:
                    raise ValidationError("outcome-v2 does not allow skipping worker permissions")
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
            else:
                self._assert_no_workspace_overlap_conn(
                    conn, host_clean.lower(), os.path.realpath(workdir_clean) if host_clean == "local" else workdir_clean,
                )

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
                open_gates = self._open_gate_ids(
                    conn, dispatch_row["task_id"],
                    exclude_effects_for=dispatch_id if dispatch_row["protocol"] == "outcome-v2" else None,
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
                    "protocol": dispatch_row["protocol"], "outcome_binding_hash": dispatch_row["launch_spec_hash"],
                    "timeout_sec": timeout_sec, "stall_timeout_sec": stall_timeout_sec,
                    "skip_permissions": skip_permissions,
                }
                if any(manifest[key] != value for key, value in expected.items()):
                    raise ConflictError("Worker registration does not match the rendered LaunchSpec")
                if dispatch_row["launch_spec_json"] is not None:
                    raise ConflictError("LaunchSpec is already frozen")
                if dispatch_row["protocol"] == "outcome-v2" and "workspace-write" in launch_spec.descriptor.capabilities:
                    task_root = Path(manifest["receipt_file"]).parent.resolve()
                    if not task_root.is_relative_to(workdir_clean):
                        self._assert_no_workspace_overlap_conn(conn, host_clean, str(task_root))
                        for occupied_worker in conn.execute(
                            "SELECT workdir FROM workers WHERE host = 'local' AND ("
                            "status IN ('starting','running','stalled') OR termination_pending = 1 "
                            "OR (pid IS NOT NULL AND exit_confirmed_at IS NULL))",
                        ):
                            if outcome_v2.roots_overlap(str(task_root), os.path.realpath(occupied_worker["workdir"])):
                                raise ConflictError("Protocol directory overlaps an active worker's workspace")
                assert_distinct_launch_paths(
                    launch_paths(manifest), occupied=self._active_launch_paths_conn(conn),
                )
                conn.execute(
                    "UPDATE dispatches SET launch_spec_hash = ?, launch_spec_json = ? WHERE dispatch_id = ?",
                    (spec_hash, outcome_v2.canonical_json(manifest), dispatch_id),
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
        protocol: str = "one-v1",
        spec_version: int | None = None,
        workspace_id: str | None = None,
        on_before_commit: Callable[[sqlite3.Connection, dict[str, Any], dict[str, Any]], None] | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Atomically create a dispatch and register its worker in one write transaction."""
        with self._connect(write=True) as conn:
            existing = None
            if protocol == "outcome-v2" and dispatch_id is not None:
                self._outcome_coordinator()
                existing = conn.execute("SELECT * FROM dispatches WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
            if existing is not None:
                if (
                    existing["task_id"] != task_id or existing["protocol"] != protocol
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
                    protocol=protocol,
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
            if disp_row["protocol"] == "outcome-v2" and disp_row["launch_spec_json"] is not None:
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
            has_rcpt = (
                conn.execute(
                    "SELECT 1 FROM receipts WHERE dispatch_id = ? LIMIT 1",
                    (row["dispatch_id"],),
                ).fetchone()
                is not None
            )
            if has_rcpt and disp_row["protocol"] == "one-v1":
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
        dispatch_status: str | None = None,
        allowed_from: tuple[str, ...] = ACTIVE_WORKER_STATUSES,
        exit_code: int | None = None,
        ended_at: str | None = None,
        termination_reason: str | None = None,
        last_log_size: int | None = None,
        last_result_size: int | None = None,
        last_failure: str | None = None,
        increment_failure: bool = False,
        circuit_break_threshold: int = DEFAULT_CIRCUIT_BREAK_FAILURES,
        mark_task_failed: bool = True,
        task_only_if_statuses: tuple[str, ...] | None = None,
        respect_open_gates: bool = True,
        skip_dispatch_if_receipt: bool = False,
        termination_pending: bool | None = None,
        exit_confirmed_at: str | None = None,
        release_worktree_reason: str | None = None,
        mark_worktree_stale_reason: str | None = None,
        message_builder: Callable[
            [dict[str, Any], dict[str, Any], bool], dict[str, Any] | None
        ]
        | None = None,
    ) -> dict[str, Any]:
        """Atomically settle worker, dispatch, task, questions, and optional message in one transaction."""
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
                    "claimed_dispatch": False,
                    "task_failed": False,
                    "has_receipt": has_rcpt,
                    "worker": worker,
                    "dispatch": self.get_dispatch(dispatch_id),
                    "message": None,
                }

            claimed_dispatch = False
            task_failed = False
            if dispatch_status is not None and not (skip_dispatch_if_receipt and has_rcpt):
                claimed_dispatch, dispatch = self.claim_dispatch_terminal(
                    dispatch_id,
                    dispatch_status,
                    ended_at=now,
                    last_failure=last_failure,
                    increment_failure=increment_failure,
                    circuit_break_threshold=circuit_break_threshold,
                )
                if mark_task_failed and claimed_dispatch:
                    task_failed = self.mark_task_failed_if_current(
                        worker["task_id"],
                        dispatch_id,
                        only_if_statuses=task_only_if_statuses,
                        respect_open_gates=respect_open_gates,
                    )
            else:
                dispatch = self.get_dispatch(dispatch_id)

            if release_worktree_reason is not None:
                self._update_worker_worktree_claim_conn(
                    conn, worker["worker_id"], dispatch_id, reason=release_worktree_reason, released_at=now,
                )
            elif mark_worktree_stale_reason is not None:
                self._update_worker_worktree_claim_conn(
                    conn, worker["worker_id"], dispatch_id, reason=mark_worktree_stale_reason,
                )

            message: dict[str, Any] | None = None
            if message_builder is not None:
                msg_kwargs = message_builder(worker, dispatch, has_rcpt)
                if msg_kwargs is not None:
                    message = self._send_message_conn(conn, worker["run_id"], **msg_kwargs)

            return {
                "claimed_worker": True,
                "claimed_dispatch": claimed_dispatch,
                "task_failed": task_failed,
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

    @staticmethod
    def _update_worker_worktree_claim_conn(
        conn: sqlite3.Connection,
        worker_id: str,
        dispatch_id: str,
        *,
        reason: str,
        released_at: str | None = None,
    ) -> None:
        conn.execute(
            "UPDATE worktree_claims SET status = ?, released_at = ?, release_reason = ? "
            "WHERE claim_id = (SELECT worktree_claim_id FROM workers WHERE worker_id = ?) "
            "AND owner_dispatch_id = ? AND status = 'active'",
            ("released" if released_at is not None else "stale", released_at, reason, worker_id, dispatch_id),
        )

    def release_worker(
        self,
        worker_or_dispatch_id: str,
        *,
        mark_exit_confirmed: bool = False,
        update_worktree_claim: bool = False,
    ) -> dict[str, Any]:
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            row = self._get_worker_row(conn, worker_or_dispatch_id)
            dispatch = self._get_dispatch_row(conn, row["dispatch_id"])
            if dispatch["protocol"] == "outcome-v2" and dispatch["status"] != "completed":
                self._outcome_coordinator()
                if not conn.execute(
                    "SELECT 1 FROM outcome_settlements WHERE dispatch_id = ? AND decision = 'rejected'",
                    (dispatch["dispatch_id"],),
                ).fetchone():
                    raise ConflictError("Release outcome-v2 through dispatch finish or after rejection")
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
            if update_worktree_claim and row["status"] != "released":
                self._update_worker_worktree_claim_conn(
                    conn,
                    row["worker_id"],
                    row["dispatch_id"],
                    reason="worker_released" if mark_exit_confirmed else "worker_released_unverifiable",
                    released_at=now if mark_exit_confirmed else None,
                )
            return _deserialize_worker(self._get_worker_row(conn, row["worker_id"]))

    # ------------------------------------------------------------------
    # Messages & Inbox
    # ------------------------------------------------------------------

    def send_message(
        self,
        run_id: str,
        kind: str,
        *,
        recipient: str = DEFAULT_COORDINATOR_RECIPIENT,
        sender: str = DEFAULT_COORDINATOR_RECIPIENT,
        task_id: str | None = None,
        dispatch_id: str | None = None,
        subject: str = "",
        body: str = "",
        payload: dict[str, Any] | None = None,
        thread_id: str | None = None,
        reply_to: str | None = None,
    ) -> dict[str, Any]:
        with self._connect(write=True) as conn:
            return self._send_message_conn(
                conn,
                run_id,
                kind,
                recipient=recipient,
                sender=sender,
                task_id=task_id,
                dispatch_id=dispatch_id,
                subject=subject,
                body=body,
                payload=payload,
                thread_id=thread_id,
                reply_to=reply_to,
            )

    def list_messages(
        self,
        run_id: str | None = None,
        recipient: str | None = None,
        kinds: list[str] | None = None,
        unacked_only: bool = False,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        if limit is not None and (not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0):
            raise ValidationError("limit must be a positive integer", details={"limit": limit})
        validated_kinds: list[str] | None = None
        if kinds is not None:
            validated_kinds = [
                _validate_enum(k, MESSAGE_KINDS, "message kind")
                for k in _validate_str_list(kinds, "kinds")
            ]
            if not validated_kinds:
                return []

        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if recipient is not None:
            clauses.append("recipient = ?")
            params.append(recipient)
        if validated_kinds is not None:
            placeholders = ",".join("?" for _ in validated_kinds)
            clauses.append(f"kind IN ({placeholders})")
            params.extend(validated_kinds)
        if unacked_only:
            clauses.append("acked_at IS NULL")

        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        limit_sql = ""
        if limit is not None:
            limit_sql = " LIMIT ?"
            params.append(limit)
        with self._connect(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM messages {where} ORDER BY seq ASC{limit_sql}",
                tuple(params),
            ).fetchall()
            return [_deserialize_message(r) for r in rows]

    def ack_messages(
        self,
        message_ids: list[str],
        acked_by: str = DEFAULT_COORDINATOR_RECIPIENT,
        *,
        run_id: str | None = None,
        recipient: str | None = None,
    ) -> list[dict[str, Any]]:
        with self._connect(write=True) as conn:
            return self._ack_messages_conn(
                conn,
                message_ids,
                acked_by=acked_by,
                run_id=run_id,
                recipient=recipient,
            )

    def check_inbox(
        self,
        run_id: str | None = None,
        recipient: str = DEFAULT_COORDINATOR_RECIPIENT,
        types: list[str] | None = None,
        ack_ids: list[str] | None = None,
        include_heartbeats: bool = False,
        auto_ack: bool = False,
        limit: int | None = None,
    ) -> dict[str, Any]:
        recipient_clean = _require_non_empty_str(recipient, "recipient")
        if limit is not None and (not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0):
            raise ValidationError("limit must be a positive integer", details={"limit": limit})
        validated_types: list[str] | None = None
        if types is not None:
            validated_types = [
                _validate_enum(t, MESSAGE_KINDS, "message kind")
                for t in _validate_str_list(types, "types")
            ]

        needs_write = bool(ack_ids) or bool(auto_ack)
        with self._connect(write=needs_write) as conn:
            acked_list: list[dict[str, Any]] = []
            if ack_ids:
                acked_list = self._ack_messages_conn(
                    conn,
                    ack_ids,
                    acked_by=recipient_clean,
                    run_id=run_id,
                    recipient=recipient_clean,
                )

            if validated_types is not None and not validated_types:
                return {"acked": acked_list, "messages": [], "has_more": False}

            clauses = ["recipient = ?", "acked_at IS NULL"]
            params: list[Any] = [recipient_clean]
            if run_id is not None:
                clauses.append("run_id = ?")
                params.append(run_id)
            if validated_types is not None:
                placeholders = ",".join("?" for _ in validated_types)
                clauses.append(f"kind IN ({placeholders})")
                params.extend(validated_types)
            elif not include_heartbeats:
                clauses.append("kind != 'heartbeat'")

            where = " AND ".join(clauses)
            if limit is not None:
                rows = conn.execute(
                    f"SELECT * FROM messages WHERE {where} ORDER BY seq ASC LIMIT ?",
                    tuple(params + [limit + 1]),
                ).fetchall()
                has_more = len(rows) > limit
                rows = rows[:limit]
            else:
                rows = conn.execute(
                    f"SELECT * FROM messages WHERE {where} ORDER BY seq ASC",
                    tuple(params),
                ).fetchall()
                has_more = False
            messages = [_deserialize_message(r) for r in rows]

            if auto_ack and messages:
                msg_ids = [m["message_id"] for m in messages]
                messages = self._ack_messages_conn(
                    conn,
                    msg_ids,
                    acked_by=recipient_clean,
                    run_id=run_id,
                    recipient=recipient_clean,
                )

            return {"acked": acked_list, "messages": messages, "has_more": has_more}

    # ------------------------------------------------------------------
    # First-class Question / Answer Threads
    # ------------------------------------------------------------------

    def ask_question(
        self,
        run_id: str,
        question: str,
        *,
        asker: str = "worker",
        recipient: str = DEFAULT_COORDINATOR_RECIPIENT,
        task_id: str | None = None,
        dispatch_id: str | None = None,
        options: list[str] | None = None,
    ) -> dict[str, Any]:
        question_clean = _require_non_empty_str(question, "question")
        asker_clean = _require_non_empty_str(asker, "asker")
        recipient_clean = _require_non_empty_str(recipient, "recipient")
        options_list = _validate_str_list(options, "options")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            self._get_run_row(conn, run_id)
            resolved_task_id = task_id
            if dispatch_id is not None:
                disp_row = self._get_dispatch_row(conn, dispatch_id)
                if disp_row["run_id"] != run_id:
                    raise ValidationError(
                        f"Dispatch {dispatch_id!r} belongs to run {disp_row['run_id']!r}, not {run_id!r}"
                    )
                if disp_row["status"] in TERMINAL_DISPATCH_STATUSES:
                    raise ConflictError(
                        f"Cannot ask a question on settled dispatch {dispatch_id!r} "
                        f"(status={disp_row['status']!r})",
                        details={"dispatch_id": dispatch_id, "status": disp_row["status"]},
                    )
                if resolved_task_id is None:
                    resolved_task_id = disp_row["task_id"]
                elif resolved_task_id != disp_row["task_id"]:
                    raise ValidationError(
                        f"Dispatch {dispatch_id!r} belongs to task {disp_row['task_id']!r}, not {resolved_task_id!r}"
                    )

            msg = self._send_message_conn(
                conn,
                run_id,
                "question",
                recipient=recipient_clean,
                sender=asker_clean,
                task_id=resolved_task_id,
                dispatch_id=dispatch_id,
                subject="Question",
                body=question_clean,
                payload={
                    "question": question_clean,
                    "options": options_list,
                    "task_id": resolved_task_id,
                    "dispatch_id": dispatch_id,
                },
            )
            msg_id = msg["message_id"]
            question_id = f"q-{msg_id}"
            # Self-thread the question message so replies share thread_id == question message_id.
            conn.execute(
                "UPDATE messages SET thread_id = ? WHERE message_id = ?",
                (msg_id, msg_id),
            )
            conn.execute(
                "INSERT INTO questions "
                "(question_id, message_id, run_id, task_id, dispatch_id, asker, recipient, "
                "question, options_json, status, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)",
                (
                    question_id,
                    msg_id,
                    run_id,
                    resolved_task_id,
                    dispatch_id,
                    asker_clean,
                    recipient_clean,
                    question_clean,
                    json.dumps(options_list),
                    now,
                ),
            )
            updated_msg = _deserialize_message(
                conn.execute("SELECT * FROM messages WHERE message_id = ?", (msg_id,)).fetchone()
            )
            q_dict = _deserialize_question(self._get_question_row(conn, question_id))
            return {"question": q_dict, "message": updated_msg}

    def get_question(self, question_or_message_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            return _deserialize_question(self._get_question_row(conn, question_or_message_id))

    def list_questions(
        self,
        *,
        run_id: str | None = None,
        dispatch_id: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        if status is not None:
            _validate_enum(status, QUESTION_STATUSES, "question status")
        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if dispatch_id is not None:
            clauses.append("dispatch_id = ?")
            params.append(dispatch_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM questions {where} ORDER BY created_at ASC, rowid ASC",
                tuple(params),
            ).fetchall()
            return [_deserialize_question(r) for r in rows]

    def answer_question(
        self,
        question_or_message_id: str,
        body: str,
        *,
        answered_by: str = DEFAULT_COORDINATOR_RECIPIENT,
    ) -> dict[str, Any]:
        body_clean = _require_non_empty_str(body, "body")
        answered_by_clean = _require_non_empty_str(answered_by, "answered_by")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            q_row = self._get_question_row(conn, question_or_message_id)
            if q_row["status"] == "closed":
                raise ConflictError(
                    f"Question {q_row['question_id']!r} is closed because its dispatch settled.",
                    details={"question_id": q_row["question_id"], "status": "closed"},
                )
            if q_row["status"] == "answered":
                if q_row["answer_body"] == body_clean and q_row["answer_message_id"]:
                    ans_msg = _deserialize_message(
                        conn.execute(
                            "SELECT * FROM messages WHERE message_id = ?",
                            (q_row["answer_message_id"],),
                        ).fetchone()
                    )
                    return {
                        "question": _deserialize_question(q_row),
                        "message": ans_msg,
                        "duplicate": True,
                    }
                raise ConflictError(
                    f"Question {q_row['question_id']!r} already has a different answer.",
                    details={
                        "question_id": q_row["question_id"],
                        "existing_answer": q_row["answer_body"],
                    },
                )

            # Mark original question message acked when answered.
            conn.execute(
                "UPDATE messages SET acked_at = COALESCE(acked_at, ?), "
                "acked_by = COALESCE(acked_by, ?) WHERE message_id = ?",
                (now, answered_by_clean, q_row["message_id"]),
            )
            reply_msg = self._send_message_conn(
                conn,
                q_row["run_id"],
                "info",
                recipient=q_row["asker"],
                sender=answered_by_clean,
                task_id=q_row["task_id"],
                dispatch_id=q_row["dispatch_id"],
                subject="Re: Question",
                body=body_clean,
                payload={
                    "question_id": q_row["question_id"],
                    "question_message_id": q_row["message_id"],
                    "answer": body_clean,
                },
                thread_id=q_row["message_id"],
                reply_to=q_row["message_id"],
            )
            conn.execute(
                "UPDATE questions SET status = 'answered', answer_message_id = ?, "
                "answer_body = ?, answered_by = ?, answered_at = ? "
                "WHERE question_id = ? AND status = 'pending'",
                (
                    reply_msg["message_id"],
                    body_clean,
                    answered_by_clean,
                    now,
                    q_row["question_id"],
                ),
            )
            updated_q = _deserialize_question(self._get_question_row(conn, q_row["question_id"]))
            return {"question": updated_q, "message": reply_msg, "duplicate": False}

    # ------------------------------------------------------------------
    # Gates
    # ------------------------------------------------------------------

    def create_gate(
        self,
        task_id: str,
        question: str,
        *,
        options: list[str] | None = None,
        category: str = "direction",
        gate_id: str | None = None,
    ) -> dict[str, Any]:
        return self._create_gate(task_id, question, options=options, category=category, gate_id=gate_id)

    def _create_gate(
        self,
        task_id: str,
        question: str,
        *,
        options: list[str] | None = None,
        category: str = "direction",
        gate_id: str | None = None,
        effect_dispatch_id: str | None = None,
    ) -> dict[str, Any]:
        question_clean = _require_non_empty_str(question, "question")
        _validate_enum(category, GATE_CATEGORIES, "gate category")
        options_list = _validate_str_list(options, "options")
        explicit_id = (
            validate_safe_id(gate_id, "gate_id") if gate_id is not None else None
        )

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            task_row = self._get_task_row(conn, task_id)
            if task_row["status"] == "completed":
                raise ConflictError("Cannot create gate on a completed task")
            active_worker = conn.execute(
                "SELECT worker_id, dispatch_id, status, termination_pending FROM workers "
                "WHERE task_id = ? AND (status IN ('starting', 'running', 'stalled') OR termination_pending = 1) LIMIT 1",
                (task_id,),
            ).fetchone()
            if active_worker is not None and (
                active_worker["dispatch_id"] != effect_dispatch_id or active_worker["termination_pending"]
            ):
                raise ConflictError(
                    f"Cannot create gate on task {task_id!r} while worker {active_worker['worker_id']!r} "
                    f"is active or terminating (status={active_worker['status']!r}, "
                    f"termination_pending={bool(active_worker['termination_pending'])}); stop or settle it first.",
                    details={
                        "task_id": task_id,
                        "worker_id": active_worker["worker_id"],
                        "worker_status": active_worker["status"],
                        "termination_pending": bool(active_worker["termination_pending"]),
                    },
                )

            if explicit_id is not None:
                if conn.execute(
                    "SELECT 1 FROM gates WHERE gate_id = ?", (explicit_id,)
                ).fetchone():
                    raise ConflictError(f"Gate already exists: {explicit_id}")
                final_gate_id = explicit_id
            else:
                final_gate_id = ""
                for _ in range(32):
                    candidate = f"gate-{secrets.token_hex(4)}"
                    if not conn.execute(
                        "SELECT 1 FROM gates WHERE gate_id = ?", (candidate,)
                    ).fetchone():
                        final_gate_id = candidate
                        break
                if not final_gate_id:
                    final_gate_id = f"gate-{secrets.token_hex(6)}"

            try:
                conn.execute(
                    "INSERT INTO gates "
                    "(gate_id, run_id, task_id, category, question, options_json, "
                    "status, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, 'open', ?)",
                    (
                        final_gate_id,
                        task_row["run_id"],
                        task_id,
                        category,
                        question_clean,
                        json.dumps(options_list),
                        now,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(f"Gate already exists: {final_gate_id}") from exc

            if effect_dispatch_id is None and task_row["status"] != "blocked":
                conn.execute(
                    "UPDATE tasks SET pre_block_status = ?, status = 'blocked', "
                    "updated_at = ? WHERE task_id = ?",
                    (task_row["status"], now, task_id),
                )
            elif effect_dispatch_id is None:
                conn.execute(
                    "UPDATE tasks SET updated_at = ? WHERE task_id = ?",
                    (now, task_id),
                )

            self._send_message_conn(
                conn,
                task_row["run_id"],
                "escalation",
                recipient=DEFAULT_COORDINATOR_RECIPIENT,
                sender=task_id,
                task_id=task_id,
                dispatch_id=task_row["current_dispatch_id"],
                subject=f"Gate opened ({category}): {task_row['slug']}",
                body=question_clean,
                payload={
                    "gate_id": final_gate_id,
                    "category": category,
                    "question": question_clean,
                    "options": options_list,
                },
            )

            return _deserialize_gate(self._get_gate_row(conn, final_gate_id))

    def get_gate(self, gate_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            return _deserialize_gate(self._get_gate_row(conn, gate_id))

    def list_gates(
        self,
        run_id: str | None = None,
        task_id: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        if status is not None:
            _validate_enum(status, GATE_STATUSES, "gate status")
        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM gates {where} ORDER BY created_at ASC, rowid ASC",
                tuple(params),
            ).fetchall()
            return [_deserialize_gate(r) for r in rows]

    def resolve_gate(
        self,
        gate_id: str,
        resolution: str,
        *,
        resolved_by: str = DEFAULT_COORDINATOR_RECIPIENT,
        notes: str = "",
        allow_custom: bool = False,
    ) -> dict[str, Any]:
        resolution_clean = _require_non_empty_str(resolution, "resolution")
        resolved_by_clean = _require_non_empty_str(resolved_by, "resolved_by")
        if not isinstance(notes, str):
            raise ValidationError("notes must be a string")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            gate_row = self._get_gate_row(conn, gate_id)
            if gate_row["status"] != "open":
                raise ConflictError(f"Gate is already resolved: {gate_id}")

            if conn.execute(
                "SELECT 1 FROM task_specs WHERE task_id = ? LIMIT 1", (gate_row["task_id"],),
            ).fetchone():
                self._outcome_coordinator()

            options = json.loads(gate_row["options_json"])
            if options and not allow_custom and resolution_clean not in options:
                raise ValidationError(
                    f"Resolution {resolution_clean!r} is not in allowed options {options!r}",
                    details={"options": options},
                )

            conn.execute(
                "UPDATE gates SET status = 'resolved', resolution = ?, "
                "resolved_by = ?, resolution_notes = ?, resolved_at = ? "
                "WHERE gate_id = ?",
                (resolution_clean, resolved_by_clean, notes, now, gate_id),
            )

            task_id = gate_row["task_id"]
            task_row = self._get_task_row(conn, task_id)
            remaining_open = self._open_gate_ids(conn, task_id)

            invalidated_dispatch_id: str | None = None
            if not remaining_open and task_row["status"] == "blocked":
                new_task_status: str | None = None
                curr_disp_id = task_row["current_dispatch_id"]
                unmet_deps = self._unmet_dependencies(conn, task_id)
                if curr_disp_id is not None:
                    worker_row = conn.execute(
                        "SELECT status FROM workers WHERE dispatch_id = ?",
                        (curr_disp_id,),
                    ).fetchone()
                    disp_row = conn.execute(
                        "SELECT status, upstream_dispatches_json, protocol FROM dispatches WHERE dispatch_id = ?",
                        (curr_disp_id,),
                    ).fetchone()
                    provenance_stale = False
                    if disp_row is not None and disp_row["upstream_dispatches_json"] is not None:
                        expected_up = json.loads(disp_row["upstream_dispatches_json"])
                        actual_up = self._upstream_dispatch_snapshot_conn(conn, task_id)
                        if actual_up != expected_up:
                            provenance_stale = True
                    if disp_row is not None and disp_row["protocol"] == "outcome-v2":
                        new_task_status = task_row["pre_block_status"] or "dispatched"
                    elif worker_row is not None and worker_row["status"] in ("running", "stalled"):
                        new_task_status = "running"
                    elif worker_row is not None and worker_row["status"] == "starting":
                        new_task_status = "pending" if unmet_deps else "dispatched"
                    elif disp_row is not None and disp_row["status"] in ("running", "stalled"):
                        new_task_status = "running"
                    elif disp_row is not None and disp_row["status"] == "created":
                        if unmet_deps or provenance_stale:
                            conn.execute(
                                "UPDATE dispatches SET status = 'stopped', "
                                "ended_at = COALESCE(ended_at, ?), "
                                "last_failure = COALESCE(last_failure, ?), "
                                "progress_note = NULL, progress_updated_at = NULL "
                                "WHERE dispatch_id = ? AND status = 'created'",
                                (
                                    now,
                                    "Invalidated on gate resolution due to unmet or changed upstream dependencies",
                                    curr_disp_id,
                                ),
                            )
                            self._close_questions_for_dispatch_conn(conn, curr_disp_id, now=now)
                            invalidated_dispatch_id = curr_disp_id
                            new_task_status = "pending" if unmet_deps else "ready"
                        else:
                            new_task_status = "dispatched"

                if new_task_status is None:
                    if not unmet_deps:
                        new_task_status = "ready"
                    else:
                        new_task_status = "pending"

                if invalidated_dispatch_id is not None:
                    conn.execute(
                        "UPDATE tasks SET status = ?, pre_block_status = NULL, "
                        "current_dispatch_id = NULL, updated_at = ? WHERE task_id = ?",
                        (new_task_status, now, task_id),
                    )
                else:
                    conn.execute(
                        "UPDATE tasks SET status = ?, pre_block_status = NULL, "
                        "updated_at = ? WHERE task_id = ?",
                        (new_task_status, now, task_id),
                    )
            else:
                new_task_status = task_row["status"]

            body = f"Resolution: {resolution_clean}"
            if notes:
                body = f"{body}\nNotes: {notes}"
            gate_payload: dict[str, Any] = {
                "gate_id": gate_id,
                "resolution": resolution_clean,
                "resolved_by": resolved_by_clean,
                "notes": notes,
                "task_status": new_task_status,
            }
            if invalidated_dispatch_id is not None:
                gate_payload["invalidated_dispatch_id"] = invalidated_dispatch_id
            self._send_message_conn(
                conn,
                gate_row["run_id"],
                "info",
                recipient=DEFAULT_COORDINATOR_RECIPIENT,
                sender=resolved_by_clean,
                task_id=task_id,
                dispatch_id=task_row["current_dispatch_id"],
                subject=f"Gate resolved: {gate_id}",
                body=body,
                payload=gate_payload,
            )

            updated_gate = _deserialize_gate(self._get_gate_row(conn, gate_id))
            return {"gate": updated_gate, "task_status": new_task_status}

    # ------------------------------------------------------------------
    # Receipts
    # ------------------------------------------------------------------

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
            or outcome_v2.digest(spec) != dispatch["spec_sha"]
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
        _validate_enum(completion, outcome_v2.COMPLETIONS, "completion")
        with self._connect(write=True) as conn:
            dispatch, _ = self._active_outcome_dispatch(
                conn, dispatch_id, launch_token=launch_token, authenticate_worker=True,
            )
            worker = self._outcome_worker_row(conn, dispatch_id)
            if worker is not None and worker["status"] in ("stopped", "timed_out", "abandoned", "released"):
                raise ConflictError("Worker can no longer declare an outcome")
            spec = self._outcome_spec_conn(conn, dispatch)
            raw = outcome_v2.canonical_declaration(declaration, spec)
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
            path = outcome_v2.declaration_path(workspace["root"], dispatch_id)
            try:
                payload = read_structured(
                    workspace["root"], json.loads(workspace["identity_json"])["filesystem"],
                    path.name, set(), {"max_bytes": MAX_RECEIPT_FILE_BYTES},
                )
            except CollectionError as exc:
                raise ValidationError(f"Invalid outcome declaration file: {exc}") from exc
            envelope = outcome_v2._object(
                payload["value"], "outcome file", "dispatch_id launch_token completion declaration",
            )
            if envelope["dispatch_id"] != dispatch["dispatch_id"]:
                raise ValidationError("Outcome file dispatch_id does not match the current dispatch")
            return self.declare_outcome(
                dispatch_id, envelope["completion"], envelope["declaration"], launch_token=envelope["launch_token"],
            )

    @staticmethod
    def _collector_baseline_conn(conn: sqlite3.Connection, dispatch_id: str | None) -> dict[str, Any] | None:
        row = conn.execute(
            "SELECT payload_json FROM workspace_baselines WHERE dispatch_id = ?", (dispatch_id,),
        ).fetchone()
        return json.loads(row["payload_json"]) if row else None

    def _collector_scope(self) -> str:
        return outcome_v2.digest(str(self.state_dir.resolve()))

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
                paths.add(str(outcome_v2.declaration_path(root, identifier)))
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
        actual = outcome_v2.digest(payload)
        if digest is not None and outcome_v2.require_digest(digest, "digest") != actual:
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
        with self._connect(write=True) as conn:
            dispatch, workspace = self._active_outcome_dispatch(conn, dispatch_id)
            worker = self._outcome_worker_row(conn, dispatch_id)
            if worker is None:
                raise ConflictError("Collection requires a worker with confirmed exit")
            self._require_outcome_worker_exit(worker)
            declared = self._outcome_row(conn, dispatch_id)
            spec = self._outcome_spec_conn(conn, dispatch)
            declared_items = {item["id"]: item for item in json.loads(declared["declared_json"])["items"]}
            ctx = self._collector_context_conn(conn, dispatch, workspace)
            try:
                self._assert_workspace_identity(workspace)
            except (ConflictError, ValidationError) as exc:
                ctx["identity_error"] = str(exc)
            observations = []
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
                observations.append(self._append_observation_conn(
                    conn, declared, spec, key, provider.kind, provider.version, payload, error, deduplicate=True,
                ))
            if not observations:
                raise ValidationError("No matching built-in collector in the frozen TaskSpec")
            state = self._outcome_row(conn, dispatch_id)["state"]
            return {"dispatch_id": dispatch_id, "state": state, "observations": observations}

    def _append_observation_conn(
        self, conn: sqlite3.Connection, declared: sqlite3.Row, spec: dict[str, Any],
        item_id: str, collector: str, version: str, payload: Any, error: str | None, *, deduplicate: bool = False,
    ) -> dict[str, Any]:
        dispatch_id = declared["dispatch_id"]
        raw = outcome_v2.canonical_json(payload)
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

    def _assert_collector_drift_conn(
        self, conn: sqlite3.Connection, dispatch: sqlite3.Row, workspace: sqlite3.Row,
        declared: sqlite3.Row, spec: dict[str, Any],
    ) -> None:
        claims = {item["id"]: item for item in json.loads(declared["declared_json"])["items"]}
        bound = [(item, outcome_providers.collector_for(item, claims.get(item["id"]))) for item in spec["required_outcomes"]]
        if not any(provider for _, provider in bound):
            return
        ctx = self._collector_context_conn(conn, dispatch, workspace)
        latest = self._latest_observations_conn(conn, declared)
        for item, provider in bound:
            if provider is None:
                continue
            key = item["id"]
            row = latest.get(key)
            if row is None or row["error"] or key not in claims or (
                row["collector"], row["collector_version"]
            ) != (provider.kind, provider.version):
                raise BlockedError(f"Required outcome {key!r} needs a successful built-in observation")
            try:
                current = outcome_providers.observe(ctx, {**item, **claims[key]}, provider, dry=True)
            except (CollectionError, ValidationError) as exc:
                raise ConflictError(f"Outcome collection drift for {key!r}: {exc}") from exc
            if outcome_v2.digest(current) != row["digest"]:
                raise ConflictError(f"Outcome collection drift for {key!r}")

    def _merge_deliveries_conn(
        self, conn: sqlite3.Connection, dispatch_ids: list[str], *, integrate: bool,
    ) -> tuple[outcome_git.Git, list[dict[str, str]]]:
        if not dispatch_ids or len(set(dispatch_ids)) != len(dispatch_ids):
            raise ValidationError("Merge check requires distinct dispatch IDs in merge order")
        common = None
        deliveries = []
        for dispatch_id in dispatch_ids:
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            if dispatch["protocol"] != "outcome-v2":
                raise ValidationError("Merge check requires outcome-v2 Git deliveries")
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
        if outcome_v2.local_workspace_identity(common_dir) != filesystem:
            raise ConflictError("Git common directory identity changed")
        return outcome_git.Git(common_dir, common=True), deliveries

    def merge_check_outcomes(self, dispatch_ids: list[str], *, target: str, integrate: bool = False) -> dict[str, Any]:
        self._outcome_coordinator()
        target = _require_non_empty_str(target, "target")
        with self._connect(write=True) as conn:
            git, deliveries = self._merge_deliveries_conn(conn, dispatch_ids, integrate=integrate)
            target_ref, _ = outcome_git.target_commit(git, target)
            key = outcome_v2.digest({"repository": git.path, "target_ref": target_ref, "dispatch_ids": dispatch_ids})
            expected = None
            if integrate:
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
                return {**result, "integration_gate": "passed"}
            conn.execute(
                "INSERT INTO outcome_merge_checks (plan_key, payload_json) VALUES (?, ?) "
                "ON CONFLICT(plan_key) DO UPDATE SET payload_json = excluded.payload_json",
                (key, outcome_v2.canonical_json(result)),
            )
            return result

    def cleanup_workspace_deliveries(self, root: str, common_dir: str | None = None) -> list[str]:
        """Remove refs for a checkout whose removal has been verified by Git and the filesystem."""
        removed = []
        with self._connect(write=True) as conn:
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
                if outcome_v2.local_workspace_identity(directory) != identity["common_identity"]:
                    raise ConflictError("Cannot clean delivery refs from a replaced Git repository")
                git = outcome_git.Git(directory, common=True)
                if os.fsencode(root) in git.worktree_roots():
                    raise ConflictError("Delivery cleanup requires Git to unregister the worktree")
                ref = outcome_git.remove_delivery(git, self._collector_scope(), row["dispatch_id"])
                if ref:
                    removed.append(ref)
        return removed

    def reconcile_workspace(self, workspace_id: str) -> dict[str, Any]:
        self._outcome_coordinator()
        with self._connect(write=True) as conn:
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
    def _outcome_receipt_optional(cls, dispatch: sqlite3.Row) -> bool:
        launch = cls._stored_launch_spec(dispatch)
        return bool(launch and launch["adapter"] == "codex" and launch["descriptor"]["sandbox"] == "read-only")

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
        subject = outcome_v2.digest({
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
        seal = None
        if receipt is not None or self._outcome_receipt_optional(dispatch):
            receipt_evidence = None if receipt is None else {k: receipt[k] for k in (
                "receipt_id", "outcome", "summary", "files_changed_json", "remaining_work",
                "launch_token_sha", "created_at",
            )}
            seal = outcome_v2.settlement_seal(
                subject, [review for review in reviews if review["subject_digest"] == subject], receipt_evidence,
            )
        return {
            "observations": observations, "reviews": reviews, "effects": effects,
            "effect_disposition": disposition, "subject_digest": subject, "candidate_seal": seal,
        }

    def get_outcome(self, dispatch_id: str) -> dict[str, Any]:
        with self._connect() as conn:
            dispatch = self._get_dispatch_row(conn, dispatch_id)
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
        _validate_enum(verdict, outcome_v2.REVIEW_VERDICTS, "verdict")
        outcome_v2.require_digest(subject_digest, "subject_digest")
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
        if (observation is not None and observation["digest"] == outcome_v2.digest(expected)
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
                "dispatch_id": dispatch["dispatch_id"], "definition_sha": outcome_v2.digest(effect),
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
            "SELECT * FROM dispatches WHERE task_id = ? AND protocol = 'outcome-v2' "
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
                effect_id not in current or outcome_v2.digest(current[effect_id]) != result["definition_sha"]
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
            (intent["dispatch_id"], intent["effect_id"], state, actor, outcome_v2.canonical_json(payload),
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
            (dispatch_id, effect_id, outcome_v2.canonical_json(binding), outcome_v2.digest(binding), key,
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
            if dispatch["protocol"] != "outcome-v2":
                raise ConflictError("Effect intents require an outcome-v2 dispatch")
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
                "args_digest": outcome_v2.digest(params), "definition_sha": outcome_v2.digest(effect),
                "target": effect["target"], "action": effect["action"], "risk": effect["risk"], "kind": effect["kind"],
                "idempotency_key": key, "max_calls": max_calls, "compensates": compensates,
                "credential_ref": effects.credential_reference(params.get("credential_ref")),
            }
            if args_digest is not None and outcome_v2.require_digest(args_digest, "args_digest") != binding["args_digest"]:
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
            now = datetime.now(timezone.utc)
            expiry = expiry or now + timedelta(hours=1)
            if expiry <= now:
                raise ValidationError("Effect approval must expire in the future")
            binding.update(expires_at=expiry.astimezone(timezone.utc).isoformat(), gate_id=f"gate-effect-{secrets.token_hex(8)}")
            gate_question = (
                f"Approve effect {effect_id} ({binding['risk']}) to {binding['action']} at {binding['target']} "
                f"with key {key}, argument digest {binding['args_digest']}, expiry {binding['expires_at']}, "
                f"and call limit {max_calls}? Intent digest {outcome_v2.digest(binding)}."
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
                intent["idempotency_key"] != key or outcome_v2.digest(binding) != intent["intent_sha"]
                or binding["definition_sha"] != outcome_v2.digest(effect)
                or binding["args_digest"] != outcome_v2.digest(params)
                or binding["spec_sha"] != dispatch["spec_sha"] or binding["generation"] != dispatch["generation"]
                or (args_digest is not None and outcome_v2.require_digest(args_digest, "args_digest") != binding["args_digest"])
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
            if self._effect_expiry(binding) <= datetime.now(timezone.utc):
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
                    conn, dispatch_id, row_id, f"$unmediated:{outcome_v2.digest([dispatch_id, effect_id])}", {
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
            expiry = datetime.fromisoformat(raw.replace("Z", "+00:00"))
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
        if dispatch["protocol"] != "outcome-v2":
            raise ConflictError("Operation requires an outcome-v2 dispatch")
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
            "VALUES (?, ?, ?, ?, ?)", (dispatch_id, decision, input_sha, outcome_v2.canonical_json(result), now),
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
                if result["status"] != "applied" or result["definition_sha"] != outcome_v2.digest(effect):
                    raise BlockedError(f"Effect {effect['id']!r} lacks confirmed independent readback")

    def finish_outcome_dispatch(self, dispatch_id: str, *, seal: str, notes: str) -> dict[str, Any]:
        self._outcome_coordinator()
        notes = _require_non_empty_str(notes, "notes")
        outcome_v2.require_digest(seal, "seal")
        input_sha = outcome_v2.digest({"seal": seal, "notes": notes})
        with self._connect(write=True) as conn:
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
            self._require_outcome_worker_exit(worker)
            receipt = conn.execute("SELECT * FROM receipts WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
            if receipt is None:
                if not self._outcome_receipt_optional(dispatch):
                    raise BlockedError("Finish requires a succeeded receipt authenticated by the launch token")
            elif receipt["outcome"] != "succeeded" or receipt["launch_token_sha"] != outcome_v2.digest(dispatch["launch_token"]):
                raise BlockedError("Finish requires a succeeded receipt authenticated by the launch token")
            if self._open_gate_ids(conn, task_id):
                raise BlockedError("Finish requires all task gates resolved")
            upstream = self._upstream_dispatch_snapshot_conn(conn, task_id)
            if self._unmet_dependencies(conn, task_id) or upstream != json.loads(dispatch["upstream_dispatches_json"]):
                raise BlockedError("Finish requires unchanged, completed upstream dependencies")
            self._assert_workspace_identity(workspace)
            spec = self._outcome_spec_conn(conn, dispatch)
            self._assert_outcome_launch_binding(conn, dispatch, workspace)
            declared = self._outcome_row(conn, dispatch_id)
            evidence = self._outcome_evidence_conn(conn, dispatch, declared)
            self._require_outcome_evidence_conn(conn, dispatch, declared, spec, evidence)
            if evidence["candidate_seal"] != seal:
                raise ConflictError("Finish seal does not match the current evidence")
            self._assert_collector_drift_conn(conn, dispatch, workspace, declared, spec)

            now = utc_now_iso()
            conn.execute(
                "UPDATE outcomes SET state = 'sealed', seal = ?, updated_at = ? WHERE dispatch_id = ?",
                (seal, now, dispatch_id),
            )
            conn.execute(
                "UPDATE dispatches SET status = 'completed', ended_at = COALESCE(ended_at, ?), "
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
            self.release_worker(worker["worker_id"], update_worktree_claim=True)
            claim = self._release_workspace_conn(conn, dispatch, now)
            unblocked = self._recompute_readiness_conn(conn, run_id)
            message = self._send_message_conn(
                conn, run_id, "worker_done", task_id=task_id, dispatch_id=dispatch_id,
                subject="Accepted outcome", body=notes, payload={"decision": "accepted", "seal": seal},
            )
            result = {
                "dispatch_id": dispatch_id, "task_id": task_id, "run_id": run_id,
                "decision": "accepted", "seal": seal, "verification_status": "verified",
                "workspace_claim": claim, "worker_released": True,
                "unblocked_tasks": unblocked, "message": message,
            }
            self._store_outcome_settlement(conn, dispatch_id, "accepted", input_sha, result, now)
            return result

    def reject_dispatch(
        self, dispatch_id: str, *, reason: str, actor: str = DEFAULT_COORDINATOR_RECIPIENT,
    ) -> dict[str, Any]:
        self._outcome_coordinator()
        reason = _require_non_empty_str(reason, "reason")
        actor = _require_non_empty_str(actor, "actor")
        input_sha = outcome_v2.digest({"reason": reason, "actor": actor})
        with self._connect(write=True) as conn:
            dispatch = self._get_dispatch_row(conn, dispatch_id)
            replay = self._settlement_replay_conn(conn, dispatch, "rejected", input_sha)
            if replay is not None:
                return replay
            self._active_outcome_dispatch(conn, dispatch_id)
            self._assert_independent_actor_conn(conn, dispatch_id, actor)
            task_id, run_id = dispatch["task_id"], dispatch["run_id"]
            now = utc_now_iso()
            conn.execute(
                "UPDATE dispatches SET status = 'failed', ended_at = COALESCE(ended_at, ?), last_failure = ?, "
                "progress_note = NULL, progress_updated_at = NULL WHERE dispatch_id = ?",
                (now, reason, dispatch_id),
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
            result = {
                "dispatch_id": dispatch_id, "decision": "rejected", "reason": reason,
                "actor": actor, "message": message,
                "effect_disposition": self._effect_disposition(self._effect_results_conn(conn, dispatch)),
            }
            self._store_outcome_settlement(conn, dispatch_id, "rejected", input_sha, result, now)
            return result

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
            task_row = self._get_task_row(conn, task_id)

            is_outcome_v2 = dispatch_row["protocol"] == "outcome-v2"
            if is_outcome_v2:
                self._active_outcome_dispatch(
                    conn, dispatch_id, launch_token=token_clean, authenticate_worker=True,
                )

            elif token_clean is not None:
                expected_token = (
                    dispatch_row["launch_token"]
                    if "launch_token" in dispatch_row.keys()
                    else None
                )
                if not expected_token or not secrets.compare_digest(token_clean, expected_token):
                    raise ValidationError(
                        f"Receipt launch_token mismatch for dispatch {dispatch_id!r}",
                        details={
                            "dispatch_id": dispatch_id,
                            "reason": "launch_token_mismatch",
                        },
                    )

            if dispatch_id != task_row["current_dispatch_id"]:
                raise ConflictError("Stale dispatch cannot settle task")

            if conn.execute(
                "SELECT 1 FROM receipts WHERE dispatch_id = ?", (dispatch_id,)
            ).fetchone():
                raise ConflictError("Receipt already recorded for dispatch")

            worker_row = conn.execute(
                "SELECT worker_id, host, status, termination_reason "
                "FROM workers WHERE dispatch_id = ?",
                (dispatch_id,),
            ).fetchone()

            # Enforce terminal dispatch/worker fencing: abandoned, stopped, timed_out,
            # failed, completed, and circuit_broken dispatches can never be overwritten
            # by a late receipt. Only active ('created'/'running'/'stalled') dispatches,
            # an 'unverified' dispatch awaiting manual receipt ingestion, or a legacy
            # remote normal-exit dispatch marked circuit_broken before receipt ingest
            # may record a receipt.
            allow_remote_cb_ingest = (
                dispatch_row["status"] == "circuit_broken"
                and worker_row is not None
                and worker_row["host"] != "local"
                and worker_row["status"] in ("exited", "released")
                and worker_row["termination_reason"] == "normal_exit"
            )
            if (
                dispatch_row["status"] in ("completed", "failed", "stopped", "circuit_broken")
                and not allow_remote_cb_ingest
            ):
                raise ConflictError(
                    f"Cannot record receipt for settled dispatch {dispatch_id!r} "
                    f"(status={dispatch_row['status']!r})",
                    details={"dispatch_id": dispatch_id, "status": dispatch_row["status"]},
                )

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

            if outcome == "succeeded" and not is_outcome_v2:
                open_gates = self._open_gate_ids(conn, task_id)
                if open_gates:
                    raise BlockedError(
                        f"Cannot record succeeded receipt for task {task_id!r} while open gate(s) exist",
                        details={
                            "task_id": task_id,
                            "dispatch_id": dispatch_id,
                            "open_gate_ids": open_gates,
                        },
                    )
                unmet_deps = self._unmet_dependencies(conn, task_id)
                if unmet_deps:
                    raise ConflictError(
                        f"Cannot record succeeded receipt for dispatch {dispatch_id!r} on task {task_id!r}: "
                        f"upstream dependency task(s) are not completed ({', '.join(unmet_deps)})",
                        details={
                            "task_id": task_id,
                            "dispatch_id": dispatch_id,
                            "reason": "unmet_dependencies",
                            "unmet_dependencies": unmet_deps,
                        },
                    )
                upstream_raw = (
                    dispatch_row["upstream_dispatches_json"]
                    if "upstream_dispatches_json" in dispatch_row.keys()
                    else None
                )
                if upstream_raw is not None:
                    expected_upstream = json.loads(upstream_raw)
                    actual_upstream = self._upstream_dispatch_snapshot_conn(conn, task_id)
                    if actual_upstream != expected_upstream:
                        mismatched = sorted(
                            dep_id
                            for dep_id in (set(expected_upstream) | set(actual_upstream))
                            if expected_upstream.get(dep_id) != actual_upstream.get(dep_id)
                        )
                        raise ConflictError(
                            f"Cannot record succeeded receipt for dispatch {dispatch_id!r} on task {task_id!r}: "
                            f"upstream dependency provenance changed for {', '.join(mismatched)} "
                            "(re-run this task against the updated upstream output).",
                            details={
                                "task_id": task_id,
                                "dispatch_id": dispatch_id,
                                "reason": "upstream_provenance_mismatch",
                                "expected_upstream_dispatches": expected_upstream,
                                "actual_upstream_dispatches": actual_upstream,
                                "mismatched_dependencies": mismatched,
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
                        outcome_v2.digest(token_clean) if is_outcome_v2 else None,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError("Receipt already recorded for dispatch") from exc

            if is_outcome_v2:
                return {
                    "receipt": _deserialize_receipt(self._get_receipt_row(conn, dispatch_id)),
                    "unblocked_tasks": [],
                    "message": None,
                }

            settled_status = "completed" if outcome == "succeeded" else "failed"
            if outcome == "failed":
                signal = classify_failure(summary_clean)
                if signal:
                    self._insert_failure_conn(conn, dispatch_id, signal[0], "receipt", signal[1])
            ended_at = dispatch_timestamp()
            if settled_status == "completed" and dispatch_row["status"] in (
                "unverified",
                "circuit_broken",
            ):
                conn.execute(
                    "UPDATE dispatches SET status = ?, ended_at = COALESCE(ended_at, ?), "
                    "failure_count = 0, last_failure = NULL, "
                    "progress_note = NULL, progress_updated_at = NULL "
                    "WHERE dispatch_id = ?",
                    (settled_status, ended_at, dispatch_id),
                )
            elif settled_status == "failed" and dispatch_row["status"] in (
                "unverified",
                "circuit_broken",
            ):
                # Explicit worker outcome='failed' receipts must not advance the
                # circuit breaker: roll back the unverified failure_count penalty
                # and replace the stale unverified last_failure text with the summary.
                current_fc = int(dispatch_row["failure_count"])
                inherited_fc = 0
                if dispatch_row["retry_of"] is not None:
                    parent_row = conn.execute(
                        "SELECT failure_count FROM dispatches WHERE dispatch_id = ?",
                        (dispatch_row["retry_of"],),
                    ).fetchone()
                    if parent_row is not None:
                        inherited_fc = int(parent_row["failure_count"])
                restored_fc = (
                    max(inherited_fc, current_fc - 1)
                    if current_fc > inherited_fc
                    else current_fc
                )
                conn.execute(
                    "UPDATE dispatches SET status = ?, ended_at = COALESCE(ended_at, ?), "
                    "failure_count = ?, last_failure = ?, "
                    "progress_note = NULL, progress_updated_at = NULL "
                    "WHERE dispatch_id = ?",
                    (settled_status, ended_at, restored_fc, summary_clean, dispatch_id),
                )
            else:
                conn.execute(
                    "UPDATE dispatches SET status = ?, ended_at = COALESCE(ended_at, ?), "
                    "progress_note = NULL, progress_updated_at = NULL "
                    "WHERE dispatch_id = ?",
                    (settled_status, ended_at, dispatch_id),
                )
            self._close_questions_for_dispatch_conn(conn, dispatch_id, now=now)
            conn.execute(
                "UPDATE tasks SET status = ?, pre_block_status = NULL, "
                "verification_status = 'unverified', verification_notes = NULL, "
                "updated_at = ? WHERE task_id = ?",
                (settled_status, now, task_id),
            )

            sender = worker_row["worker_id"] if worker_row is not None else dispatch_id

            msg = self._send_message_conn(
                conn,
                run_id,
                "worker_done",
                recipient=DEFAULT_COORDINATOR_RECIPIENT,
                sender=sender,
                task_id=task_id,
                dispatch_id=dispatch_id,
                subject=f"Task {task_row['slug']} {outcome}",
                body=summary_clean,
                payload={
                    "dispatch_id": dispatch_id,
                    "task_id": task_id,
                    "outcome": outcome,
                    "summary": summary_clean,
                    "files_changed": files_list,
                    "remaining_work": remaining_work,
                },
            )

            promoted = (
                self._recompute_readiness_conn(conn, run_id)
                if outcome == "succeeded"
                else []
            )
            receipt = _deserialize_receipt(self._get_receipt_row(conn, dispatch_id))
            return {
                "receipt": receipt,
                "unblocked_tasks": promoted,
                "message": msg,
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

    def _update_receipt_verification_conn(
        self, conn: sqlite3.Connection, receipt_row: sqlite3.Row, status: str, notes: str, now: str,
    ) -> None:
        from mao.probes import reconcile_probe_receipt_conn

        verified_at = now if status in ("verified", "internal-only") else None
        conn.execute(
            "UPDATE receipts SET verification_status = ?, verification_notes = ?, "
            "verified_at = ? WHERE receipt_id = ?",
            (status, notes, verified_at, receipt_row["receipt_id"]),
        )
        reconcile_probe_receipt_conn(self, conn, receipt_row["dispatch_id"])

    def verify_receipt(
        self, dispatch_id: str, status: str = "verified", notes: str = ""
    ) -> dict[str, Any]:
        _validate_enum(status, VERIFICATION_STATUSES, "verification status")
        if not isinstance(notes, str):
            raise ValidationError("notes must be a string")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            if self._get_dispatch_row(conn, dispatch_id)["protocol"] == "outcome-v2":
                raise ConflictError("Use dispatch finish to verify an outcome-v2 receipt")
            receipt_row = self._get_receipt_row(conn, dispatch_id)
            self._update_receipt_verification_conn(conn, receipt_row, status, notes, now)
            conn.execute(
                "UPDATE tasks SET verification_status = ?, verification_notes = ?, "
                "updated_at = ? WHERE task_id = ? AND current_dispatch_id = ?",
                (status, notes, now, receipt_row["task_id"], receipt_row["dispatch_id"]),
            )
            return _deserialize_receipt(
                self._get_receipt_row(conn, receipt_row["dispatch_id"])
            )

    def has_receipt(self, dispatch_id: str) -> bool:
        with self._connect(write=False) as conn:
            row = conn.execute(
                "SELECT 1 FROM receipts WHERE dispatch_id = ? LIMIT 1",
                (dispatch_id,),
            ).fetchone()
            return row is not None

    def mark_task_failed_if_current(
        self,
        task_id: str,
        dispatch_id: str,
        *,
        only_if_statuses: tuple[str, ...] | None = None,
        respect_open_gates: bool = True,
    ) -> bool:
        """Atomically mark task 'failed' if dispatch_id is still current and task is unsettled."""
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            row = conn.execute(
                "SELECT status, current_dispatch_id FROM tasks WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            if row is None:
                return False
            if row["current_dispatch_id"] != dispatch_id:
                return False
            if self._get_dispatch_row(conn, dispatch_id)["protocol"] == "outcome-v2":
                return False
            if row["status"] == "completed":
                return False
            if only_if_statuses is not None and row["status"] not in only_if_statuses:
                return False
            if respect_open_gates and self._open_gate_ids(conn, task_id):
                return False
            conn.execute(
                "UPDATE tasks SET status = 'failed', updated_at = ? WHERE task_id = ?",
                (now, task_id),
            )
            return True

    # ------------------------------------------------------------------
    # Mutation Idempotency Receipts (--request-id)
    # ------------------------------------------------------------------

    @staticmethod
    def _hash_mutation_payload(payload: dict[str, Any]) -> str:
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode(
            "utf-8"
        )
        return hashlib.sha256(encoded).hexdigest()

    def _inspect_pending_receipt_conn(
        self, conn: sqlite3.Connection, existing: sqlite3.Row
    ) -> tuple[str, dict[str, Any] | None]:
        """Inspect a 'pending' mutation receipt to detect crashed owners vs active callers.

        Returns:
          ('alive', None) if an active owner still holds the slot (or owner is unknown),
          ('recovered', response_dict) if the crashed owner already registered a worker,
          ('reclaimed', None) if the crashed owner died before side effects and the row was deleted.
        """
        raw = existing["response_json"]
        meta: dict[str, Any] = {}
        if raw:
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict):
                    meta = parsed
            except json.JSONDecodeError:
                meta = {}

        owner_pid = meta.get("_owner_pid")
        if not isinstance(owner_pid, int) or isinstance(owner_pid, bool):
            return "alive", None
        if is_pid_alive(owner_pid):
            return "alive", None

        # Owner process is dead (e.g. SIGKILL mid-flight).
        worker_id = meta.get("_worker_id")
        if isinstance(worker_id, str) and worker_id:
            w_row = conn.execute(
                "SELECT * FROM workers WHERE worker_id = ?", (worker_id,)
            ).fetchone()
            if w_row is not None:
                d_row = conn.execute(
                    "SELECT * FROM dispatches WHERE dispatch_id = ?", (w_row["dispatch_id"],)
                ).fetchone()
                if d_row is not None:
                    disp = self._hydrate_dispatch(conn, d_row)
                    recovered: dict[str, Any] = {
                        "dispatch": disp,
                        "worker": _deserialize_worker(w_row),
                        "launch_spec": meta.get("_launch_spec"),
                    }
                    now = utc_now_iso()
                    conn.execute(
                        "UPDATE mutation_receipts SET state = 'completed', response_json = ?, "
                        "updated_at = ? WHERE request_id = ?",
                        (json.dumps(recovered, sort_keys=True, default=str), now, existing["request_id"]),
                    )
                    return "recovered", recovered

        conn.execute(
            "DELETE FROM mutation_receipts WHERE request_id = ? AND state = 'pending'",
            (existing["request_id"],),
        )
        return "reclaimed", None

    def begin_mutation_receipt(
        self,
        request_id: str,
        method: str,
        payload: dict[str, Any],
        *,
        legacy_payloads: list[dict[str, Any]] | None = None,
    ) -> tuple[str, dict[str, Any] | None]:
        """Claim a mutation idempotency slot.

        Returns ('started', None) if newly claimed, or ('completed', cached_response) if
        replaying an identical completed (or crash-recovered) request. Raises ConflictError
        on payload mismatch or live concurrent duplicate.

        `legacy_payloads` lists historical encodings of the SAME logical request (e.g. a
        pre-release draft that hashed an explicit null field). They are accepted only when
        matching an existing receipt; new receipts always store the canonical `payload` hash.
        """
        req_clean = _require_non_empty_str(request_id, "request_id")
        method_clean = _require_non_empty_str(method, "method")
        payload_hash = self._hash_mutation_payload(payload)
        accepted_hashes = {payload_hash}
        for legacy in legacy_payloads or ():
            accepted_hashes.add(self._hash_mutation_payload(legacy))
        now = utc_now_iso()
        pending_meta = json.dumps({"_owner_pid": os.getpid()}, sort_keys=True)

        with self._connect(write=True) as conn:
            existing = conn.execute(
                "SELECT * FROM mutation_receipts WHERE request_id = ?", (req_clean,)
            ).fetchone()
            if existing is not None:
                if existing["method"] != method_clean or existing["payload_hash"] not in accepted_hashes:
                    raise ConflictError(
                        f"Mutation request {req_clean!r} was already used with different method or input.",
                        details={
                            "reason": "request_mismatch",
                            "request_id": req_clean,
                            "recorded_method": existing["method"],
                        },
                    )
                if existing["state"] == "completed":
                    cached = (
                        json.loads(existing["response_json"])
                        if existing["response_json"] is not None
                        else {}
                    )
                    return "completed", cached
                disp_state, recovered = self._inspect_pending_receipt_conn(conn, existing)
                if disp_state == "recovered":
                    assert recovered is not None
                    return "completed", recovered
                if disp_state == "alive":
                    raise ConflictError(
                        f"Mutation request {req_clean!r} is already in progress.",
                        details={"reason": "request_pending", "request_id": req_clean},
                    )
            conn.execute(
                "INSERT INTO mutation_receipts "
                "(request_id, method, payload_hash, state, response_json, created_at, updated_at) "
                "VALUES (?, ?, ?, 'pending', ?, ?, ?)",
                (req_clean, method_clean, payload_hash, pending_meta, now, now),
            )
            return "started", None

    def checkpoint_mutation_receipt(
        self, request_id: str, checkpoint: dict[str, Any]
    ) -> None:
        """Persist crash-recovery metadata on an in-flight 'pending' mutation receipt."""
        req_clean = _require_non_empty_str(request_id, "request_id")
        meta = dict(checkpoint)
        meta["_owner_pid"] = os.getpid()
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            conn.execute(
                "UPDATE mutation_receipts SET response_json = ?, updated_at = ? "
                "WHERE request_id = ? AND state = 'pending'",
                (json.dumps(meta, sort_keys=True, default=str), now, req_clean),
            )

    def complete_mutation_receipt(
        self, request_id: str, response: dict[str, Any]
    ) -> dict[str, Any]:
        req_clean = _require_non_empty_str(request_id, "request_id")
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            conn.execute(
                "UPDATE mutation_receipts SET state = 'completed', response_json = ?, "
                "updated_at = ? WHERE request_id = ?",
                (json.dumps(response, sort_keys=True, default=str), now, req_clean),
            )
            row = conn.execute(
                "SELECT * FROM mutation_receipts WHERE request_id = ?", (req_clean,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"Mutation request not found: {req_clean}")
            return _deserialize_mutation_receipt(row)

    def discard_mutation_receipt(self, request_id: str) -> None:
        req_clean = _require_non_empty_str(request_id, "request_id")
        with self._connect(write=True) as conn:
            conn.execute(
                "DELETE FROM mutation_receipts WHERE request_id = ? AND state = 'pending'",
                (req_clean,),
            )

    def execute_idempotent(
        self,
        request_id: str | None,
        method: str,
        payload: dict[str, Any],
        fn: Callable[[], dict[str, Any]],
        *,
        atomic: bool = True,
    ) -> tuple[dict[str, Any], bool]:
        """Run fn() once per (request_id, method, payload); replay stored JSON on repeat.

        When atomic=True (default, suitable for pure SQLite mutations), the idempotency check,
        fn() write, and completed mutation receipt commit in a single BEGIN IMMEDIATE transaction
        so crashes or SIGKILL can never leave stuck 'pending' rows or unrecorded duplicates.
        """
        if request_id is None:
            return fn(), False
        if not atomic:
            state, cached = self.begin_mutation_receipt(request_id, method, payload)
            if state == "completed":
                assert cached is not None
                return cached, True
            try:
                result = fn()
            except BaseException:
                self.discard_mutation_receipt(request_id)
                raise
            self.complete_mutation_receipt(request_id, result)
            return result, False

        req_clean = _require_non_empty_str(request_id, "request_id")
        method_clean = _require_non_empty_str(method, "method")
        payload_hash = self._hash_mutation_payload(payload)
        with self._connect(write=True) as conn:
            existing = conn.execute(
                "SELECT * FROM mutation_receipts WHERE request_id = ?", (req_clean,)
            ).fetchone()
            if existing is not None:
                if existing["method"] != method_clean or existing["payload_hash"] != payload_hash:
                    raise ConflictError(
                        f"Mutation request {req_clean!r} was already used with different method or input.",
                        details={
                            "reason": "request_mismatch",
                            "request_id": req_clean,
                            "recorded_method": existing["method"],
                        },
                    )
                if existing["state"] == "completed":
                    cached = (
                        json.loads(existing["response_json"])
                        if existing["response_json"] is not None
                        else {}
                    )
                    return cached, True
                disp_state, recovered = self._inspect_pending_receipt_conn(conn, existing)
                if disp_state == "recovered":
                    assert recovered is not None
                    return recovered, True
                if disp_state == "alive":
                    raise ConflictError(
                        f"Mutation request {req_clean!r} is already in progress.",
                        details={"reason": "request_pending", "request_id": req_clean},
                    )

            result = fn()
            now = utc_now_iso()
            conn.execute(
                "INSERT INTO mutation_receipts "
                "(request_id, method, payload_hash, state, response_json, created_at, updated_at) "
                "VALUES (?, ?, ?, 'completed', ?, ?, ?)",
                (
                    req_clean,
                    method_clean,
                    payload_hash,
                    json.dumps(result, sort_keys=True, default=str),
                    now,
                    now,
                ),
            )
            return result, False

    def get_mutation_receipt(self, request_id: str) -> dict[str, Any]:
        req_clean = _require_non_empty_str(request_id, "request_id")
        with self._connect(write=False) as conn:
            row = conn.execute(
                "SELECT * FROM mutation_receipts WHERE request_id = ?", (req_clean,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"Mutation request not found: {req_clean}")
            return _deserialize_mutation_receipt(row)

    def list_mutation_receipts(self, *, limit: int = 50) -> list[dict[str, Any]]:
        if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
            raise ValidationError("limit must be a positive integer", details={"limit": limit})
        with self._connect(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM mutation_receipts ORDER BY updated_at DESC, rowid DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [_deserialize_mutation_receipt(r) for r in rows]
