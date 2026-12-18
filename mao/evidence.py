"""Posterior evidence attribution, windowed aggregation, and Batch 3 export."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import math
import sqlite3
from typing import Any

from mao.contracts import _coordinator_only, _latest, _load_contract
from mao.db import MaoStore
from mao.errors import ConflictError, NotFoundError, ValidationError
from mao.failures import classify_failure
from mao.models import TERMINAL_DISPATCH_STATUSES, utc_now_iso
from mao.registry import _read_site
from mao.routing_data import (
    DIMS,
    _reject_secret_text,
    _reject_secrets,
    effective_nodes,
    identifier,
    integer,
    require,
    timestamp,
    validate_site,
)
from mao.selector import BASE_GATES, REVIEW, beta_lower, validate_evidence


DEFAULT_WINDOW_DAYS = 60
EVIDENCE_ROLES = ("author", "lead_reviewer", "adjudicator", "executor", "research")
EVIDENCE_DIMENSIONS = DIMS + REVIEW
VERDICTS = ("verified", "refuted", "unverified")
VERDICT_SOURCES = ("independent_review", "blind_adjudication", "citation_check", "receipt")

_ROLE_DEFAULT_SOURCE = {
    "author": "independent_review",
    "lead_reviewer": "independent_review",
    "adjudicator": "blind_adjudication",
    "executor": "independent_review",
    "research": "citation_check",
}
_CONTRACT_PRIORITY = {
    "contract_violation": 4,
    "quality_refuted": 3,
    "unverified": 2,
    "verified": 1,
}
_OPERATIONAL_FAILURE_CLASSES = ("INFRA", "QUOTA", "TRUNCATION")


def _parse_ts(value: str | None) -> datetime | None:
    if value is None:
        return None
    raw = value.removesuffix("Z") + ("+00:00" if value.endswith("Z") else "")
    instant = datetime.fromisoformat(raw)
    if instant.tzinfo is None:
        instant = instant.replace(tzinfo=timezone.utc)
    return instant.astimezone(timezone.utc)


def _iso_utc(instant: datetime) -> str:
    return instant.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _resolve_window(window_days: int, as_of: str | None) -> tuple[datetime, datetime, str, str]:
    integer(window_days, "window_days", 1)
    require(window_days <= 3650, "window_days must be between 1 and 3650")
    as_of_dt = timestamp(as_of).astimezone(timezone.utc) if as_of is not None else datetime.now(timezone.utc)
    since_dt = as_of_dt - timedelta(days=window_days)
    return since_dt, as_of_dt, _iso_utc(since_dt), _iso_utc(as_of_dt)


def _in_range(instant: datetime | None, since_dt: datetime, as_of_dt: datetime) -> bool:
    return instant is not None and since_dt <= instant <= as_of_dt


def _validate_deadline(value: Any) -> float | None:
    if value is None:
        return None
    require(
        type(value) in (int, float) and math.isfinite(value) and 0 < value <= 1e12,
        "deadline_seconds must be a finite number in (0, 1e12]",
    )
    return float(value)


def _p90(durations: list[float]) -> float | None:
    if not durations:
        return None
    ordered = sorted(durations)
    idx = max(0, math.ceil(0.9 * len(ordered)) - 1)
    return round(float(ordered[idx]), 3)


def _deserialize_attribution(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "attribution_id": row["attribution_id"],
        "dispatch_id": row["dispatch_id"],
        "unit_id": row["unit_id"],
        "effort": row["effort"],
        "task_family": row["task_family"],
        "role": row["role"],
        "dimension": row["dimension"],
        "mode": row["mode"],
        "deadline_seconds": row["deadline_seconds"],
        "acceptance_version": row["acceptance_version"],
        "difficulty": row["difficulty"],
        "cli_version": row["cli_version"],
        "verdict": row["verdict"],
        "verdict_source": row["verdict_source"],
        "verdict_at": row["verdict_at"],
        "notes": row["notes"],
        "created_at": row["created_at"],
    }


def record_evidence(
    store: MaoStore,
    *,
    dispatch_id: str,
    unit_id: str,
    task_family: str,
    role: str,
    dimension: str,
    effort: str | None = None,
    mode: str = "default",
    deadline_seconds: float | None = None,
    acceptance_version: str | None = None,
    difficulty: str | None = None,
    cli_version: str | None = None,
    verdict: str | None = None,
    verdict_source: str | None = None,
    verdict_at: str | None = None,
    notes: str = "",
    _allow_probe_mode: bool = False,
) -> dict[str, Any]:
    """Bind routing attribution (and optional independent non-contract verdict) to a dispatch."""
    _coordinator_only()
    identifier(dispatch_id, "dispatch_id")
    identifier(unit_id, "unit_id")
    identifier(task_family, "task_family")
    require(role in EVIDENCE_ROLES, f"role must be one of {', '.join(EVIDENCE_ROLES)}")
    require(dimension in EVIDENCE_DIMENSIONS, f"dimension must be one of {', '.join(EVIDENCE_DIMENSIONS)}")
    identifier(mode, "mode")
    if not _allow_probe_mode and (
        mode == "probe"
        or (isinstance(acceptance_version, str) and acceptance_version.startswith("probe-"))
    ):
        raise ConflictError(
            "Probe evidence attribution is reserved for the transactional 'mao probe record' path",
            details={"reason": "probe_mode_reserved", "dispatch_id": dispatch_id},
        )
    deadline = _validate_deadline(deadline_seconds)
    for field_name, val in (
        ("acceptance_version", acceptance_version),
        ("difficulty", difficulty),
        ("cli_version", cli_version),
    ):
        if val is not None:
            identifier(val, field_name)
    if not isinstance(notes, str):
        raise ValidationError("notes must be a string")
    _reject_secret_text(notes, "notes")

    resolved_source: str | None = None
    resolved_verdict_at: str | None = None
    explicit_verdict_at = verdict_at is not None
    if verdict is None:
        require(verdict_source is None and verdict_at is None,
                "verdict_source and verdict_at require --verdict")
    else:
        require(verdict in VERDICTS, f"verdict must be one of {', '.join(VERDICTS)}")
        resolved_source = verdict_source or _ROLE_DEFAULT_SOURCE[role]
        require(resolved_source in VERDICT_SOURCES,
                f"verdict_source must be one of {', '.join(VERDICT_SOURCES)}")
        if verdict_at is not None:
            timestamp(verdict_at)
            resolved_verdict_at = verdict_at
        else:
            resolved_verdict_at = utc_now_iso()

    with store._connect(write=True) as conn:
        dispatch = store._get_dispatch_row(conn, dispatch_id)
        if dispatch["protocol"] == "outcome-v2":
            if verdict is not None or _allow_probe_mode:
                raise ConflictError("outcome-v2 routing verdicts require independent outcome settlement")
            if task_family != store._outcome_spec_conn(conn, dispatch)["family"]:
                raise ValidationError("Evidence task_family must match the frozen TaskSpec family")
        if effort is None:
            worker_row = conn.execute(
                "SELECT effort FROM workers WHERE dispatch_id = ?", (dispatch_id,)
            ).fetchone()
            raw_effort = worker_row["effort"] if worker_row else None
            resolved_effort = raw_effort if (isinstance(raw_effort, str) and raw_effort.strip()) else "default"
        else:
            resolved_effort = effort
        identifier(resolved_effort, "effort")

        current_metadata = {
            "unit_id": unit_id,
            "effort": resolved_effort,
            "task_family": task_family,
            "role": role,
            "mode": mode,
            "deadline_seconds": deadline,
        }
        related_rows = conn.execute(
            "SELECT * FROM dispatch_evidence WHERE dispatch_id = ? AND dimension <> ? "
            "ORDER BY attribution_id ASC",
            (dispatch_id, dimension),
        ).fetchall()
        for related in related_rows:
            conflict_fields = [
                field
                for field in current_metadata
                if related[field] != current_metadata[field]
            ]
            if conflict_fields:
                raise ConflictError(
                    f"Evidence attribution for dispatch {dispatch_id!r} disagrees across dimensions "
                    f"on {', '.join(conflict_fields)}",
                    details={
                        "reason": "cross_dimension_attribution_mismatch",
                        "dispatch_id": dispatch_id,
                        "dimension": dimension,
                        "existing_dimension": related["dimension"],
                        "conflicting_fields": conflict_fields,
                    },
                )

        unit_row = conn.execute(
            "SELECT content_json FROM routing_units WHERE id = ?", (unit_id,)
        ).fetchone()
        if unit_row is not None:
            unit_data = json.loads(unit_row["content_json"])
            allowed_tiers = unit_data.get("effort_tiers", ["default"])
            require(
                resolved_effort in allowed_tiers,
                f"effort {resolved_effort!r} is not declared on unit {unit_id!r} (allowed: {', '.join(allowed_tiers)})",
            )

        probe_row = conn.execute(
            "SELECT unit_id, effort, task_family, role, dimension, suite_version, suite_sha256, case_id "
            "FROM probe_results WHERE dispatch_id = ? LIMIT 1",
            (dispatch_id,),
        ).fetchone()
        if probe_row is not None and not _allow_probe_mode:
            raise ConflictError(
                f"Dispatch {dispatch_id!r} is a recorded probe execution; manual evidence attribution "
                "cannot modify or add attributions on probe dispatches",
                details={
                    "reason": "probe_attribution_mismatch",
                    "dispatch_id": dispatch_id,
                    "case_id": probe_row["case_id"],
                },
            )

        existing = conn.execute(
            "SELECT * FROM dispatch_evidence WHERE dispatch_id = ? AND dimension = ?",
            (dispatch_id, dimension),
        ).fetchone()
        if existing is not None:
            same = (
                existing["unit_id"] == unit_id
                and existing["effort"] == resolved_effort
                and existing["task_family"] == task_family
                and existing["role"] == role
                and existing["mode"] == mode
                and existing["deadline_seconds"] == deadline
                and existing["acceptance_version"] == acceptance_version
                and existing["difficulty"] == difficulty
                and existing["cli_version"] == cli_version
                and existing["verdict"] == verdict
                and existing["verdict_source"] == resolved_source
                and existing["notes"] == notes
                and (not explicit_verdict_at or existing["verdict_at"] == resolved_verdict_at)
            )
            if not same:
                raise ConflictError(
                    f"Evidence attribution for dispatch {dispatch_id!r} and dimension {dimension!r} "
                    "already exists with different fields",
                    details={"dispatch_id": dispatch_id, "dimension": dimension},
                )
            return dict(_deserialize_attribution(existing), replayed=True)

        now = utc_now_iso()
        cur = conn.execute(
            "INSERT INTO dispatch_evidence "
            "(dispatch_id, unit_id, effort, task_family, role, dimension, mode, deadline_seconds, "
            "acceptance_version, difficulty, cli_version, verdict, verdict_source, verdict_at, notes, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                dispatch_id,
                unit_id,
                resolved_effort,
                task_family,
                role,
                dimension,
                mode,
                deadline,
                acceptance_version,
                difficulty,
                cli_version,
                verdict,
                resolved_source,
                resolved_verdict_at,
                notes,
                now,
            ),
        )
        row = conn.execute(
            "SELECT * FROM dispatch_evidence WHERE attribution_id = ?", (cur.lastrowid,)
        ).fetchone()
        assert row is not None
        return dict(_deserialize_attribution(row), replayed=False)


def _has_probe_attribution_label(row: sqlite3.Row) -> bool:
    acceptance = row["acceptance_version"]
    return not row["legacy_probe_label"] and (
        row["mode"] == "probe" or (isinstance(acceptance, str) and acceptance.startswith("probe-"))
    )


def record_verdict(
    store: MaoStore,
    *,
    dispatch_id: str,
    dimension: str,
    verdict: str,
    verdict_source: str | None = None,
    verdict_at: str | None = None,
    notes: str | None = None,
) -> dict[str, Any]:
    """Attach an independent non-contract quality verdict to an existing evidence attribution."""
    _coordinator_only()
    identifier(dispatch_id, "dispatch_id")
    require(dimension in EVIDENCE_DIMENSIONS, f"dimension must be one of {', '.join(EVIDENCE_DIMENSIONS)}")
    require(verdict in VERDICTS, f"verdict must be one of {', '.join(VERDICTS)}")
    if notes is not None:
        if not isinstance(notes, str):
            raise ValidationError("notes must be a string")
        _reject_secret_text(notes, "notes")
    if verdict_at is not None:
        timestamp(verdict_at)

    with store._connect(write=True) as conn:
        if store._get_dispatch_row(conn, dispatch_id)["protocol"] == "outcome-v2":
            raise ConflictError("outcome-v2 routing verdicts require independent outcome settlement")
        row = conn.execute(
            "SELECT * FROM dispatch_evidence WHERE dispatch_id = ? AND dimension = ?",
            (dispatch_id, dimension),
        ).fetchone()
        if row is None:
            raise NotFoundError(
                f"Evidence attribution not found for dispatch {dispatch_id!r} and dimension {dimension!r}"
            )
        resolved_source = verdict_source or _ROLE_DEFAULT_SOURCE[row["role"]]
        require(resolved_source in VERDICT_SOURCES,
                f"verdict_source must be one of {', '.join(VERDICT_SOURCES)}")
        if row["verdict"] is not None:
            same = (
                row["verdict"] == verdict
                and row["verdict_source"] == resolved_source
                and (notes is None or row["notes"] == notes)
                and (verdict_at is None or row["verdict_at"] == verdict_at)
            )
            if not same:
                raise ConflictError(
                    f"Verdict already recorded for dispatch {dispatch_id!r} and dimension {dimension!r}",
                    details={"dispatch_id": dispatch_id, "dimension": dimension},
                )
            return dict(_deserialize_attribution(row), replayed=True)

        final_at = verdict_at or utc_now_iso()
        final_notes = row["notes"] if notes is None else notes

        probe_row = conn.execute(
            "SELECT * FROM probe_results WHERE dispatch_id = ? LIMIT 1",
            (dispatch_id,),
        ).fetchone()
        if _has_probe_attribution_label(row) or probe_row is not None:
            from mao.probes import reconcile_probe_verdict_conn

            return reconcile_probe_verdict_conn(
                store,
                conn,
                attribution_row=row,
                probe_row=probe_row,
                verdict=verdict,
                verdict_source=resolved_source,
                verdict_at=final_at,
                notes=final_notes,
            )

        conn.execute(
            "UPDATE dispatch_evidence SET verdict = ?, verdict_source = ?, verdict_at = ?, notes = ? "
            "WHERE attribution_id = ?",
            (verdict, resolved_source, final_at, final_notes, row["attribution_id"]),
        )
        updated = conn.execute(
            "SELECT * FROM dispatch_evidence WHERE attribution_id = ?", (row["attribution_id"],)
        ).fetchone()
        assert updated is not None
        return dict(_deserialize_attribution(updated), replayed=False)


def list_evidence(
    store: MaoStore,
    *,
    unit_id: str | None = None,
    dispatch_id: str | None = None,
    task_family: str | None = None,
    role: str | None = None,
    dimension: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    integer(limit, "limit", 1)
    clauses: list[str] = []
    params: list[Any] = []
    if unit_id is not None:
        identifier(unit_id, "unit_id")
        clauses.append("unit_id = ?")
        params.append(unit_id)
    if dispatch_id is not None:
        identifier(dispatch_id, "dispatch_id")
        clauses.append("dispatch_id = ?")
        params.append(dispatch_id)
    if task_family is not None:
        identifier(task_family, "task_family")
        clauses.append("task_family = ?")
        params.append(task_family)
    if role is not None:
        require(role in EVIDENCE_ROLES, f"role must be one of {', '.join(EVIDENCE_ROLES)}")
        clauses.append("role = ?")
        params.append(role)
    if dimension is not None:
        require(dimension in EVIDENCE_DIMENSIONS, f"dimension must be one of {', '.join(EVIDENCE_DIMENSIONS)}")
        clauses.append("dimension = ?")
        params.append(dimension)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with store._connect() as conn:
        rows = conn.execute(
            f"SELECT * FROM dispatch_evidence{where} ORDER BY attribution_id DESC LIMIT ?",
            (*params, limit),
        ).fetchall()
        return [_deserialize_attribution(r) for r in rows]


def _classify_contract_evidence(evidence: dict[str, Any]) -> str:
    verdict = evidence.get("verdict")
    reasons = set(evidence.get("reasons") or [])
    if verdict == "refuted":
        return "contract_violation" if "protected_path_violation" in reasons else "quality_refuted"
    if verdict == "unverified" and "previous_refuted" in reasons:
        return "contract_violation" if "protected_path_violation" in reasons else "quality_refuted"
    if verdict == "verified":
        return "verified"
    return "unverified"


def _load_contract_verdicts_by_dispatch(
    conn: sqlite3.Connection, task_ids: set[str]
) -> dict[str, dict[str, Any]]:
    if not task_ids:
        return {}
    ordered_tasks = sorted(task_ids)
    placeholders = ",".join("?" for _ in ordered_tasks)
    contract_rows = conn.execute(
        f"SELECT contract_id FROM contracts WHERE task_id IN ({placeholders}) ORDER BY rowid ASC",
        tuple(ordered_tasks),
    ).fetchall()
    by_dispatch: dict[str, dict[str, Any]] = {}
    for crow in contract_rows:
        contract = _load_contract(conn, crow["contract_id"])
        latest, _ = _latest(conn, contract)
        if latest is None:
            continue
        disp_id = latest.get("dispatch_id")
        if not disp_id:
            continue
        kind = _classify_contract_evidence(latest)
        verified_at = latest.get("verified_at")
        candidate = {
            "kind": kind,
            "verified_at": verified_at,
            "contract_id": contract["contract_id"],
            "evidence_hash": latest["evidence_hash"],
        }
        existing = by_dispatch.get(disp_id)
        if existing is None:
            by_dispatch[disp_id] = candidate
            continue
        new_prio = _CONTRACT_PRIORITY[kind]
        old_prio = _CONTRACT_PRIORITY[existing["kind"]]
        if new_prio > old_prio or (
            new_prio == old_prio and (verified_at or "") >= (existing["verified_at"] or "")
        ):
            by_dispatch[disp_id] = candidate
    return by_dispatch


def _validate_filters(
    *,
    unit_id: str | None = None,
    task_family: str | None = None,
    role: str | None = None,
    dimension: str | None = None,
    effort: str | None = None,
    mode: str | None = None,
    acceptance_version: str | None = None,
    difficulty: str | None = None,
    cli_version: str | None = None,
) -> tuple[list[str], list[Any], dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    active: dict[str, Any] = {}
    for col, val in (
        ("unit_id", unit_id),
        ("task_family", task_family),
        ("effort", effort),
        ("mode", mode),
        ("acceptance_version", acceptance_version),
        ("difficulty", difficulty),
        ("cli_version", cli_version),
    ):
        if val is not None:
            identifier(val, col)
            clauses.append(f"de.{col} = ?")
            params.append(val)
            active[col] = val
    if role is not None:
        require(role in EVIDENCE_ROLES, f"role must be one of {', '.join(EVIDENCE_ROLES)}")
        clauses.append("de.role = ?")
        params.append(role)
        active["role"] = role
    if dimension is not None:
        require(dimension in EVIDENCE_DIMENSIONS, f"dimension must be one of {', '.join(EVIDENCE_DIMENSIONS)}")
        clauses.append("de.dimension = ?")
        params.append(dimension)
        active["dimension"] = dimension
    return clauses, params, active


def resolve_dispatch_quality_outcome(
    *,
    attempt: int,
    retry_of: str | None,
    ledger_entries: list[dict[str, Any]],
    contract_info: dict[str, Any] | None,
    explicit_verdict: str | None,
    explicit_verdict_at: str | None,
    attribution_created_at: str | None,
    receipt_outcome: str | None,
    receipt_verification_status: str | None,
    receipt_verified_at: str | None,
    receipt_created_at: str | None,
    dispatch_ended_at: str | None,
    dispatch_created_at: str | None,
    since_dt: datetime,
    as_of_dt: datetime,
) -> dict[str, Any]:
    """Shared Phase A window-aware quality outcome resolver used by evidence stats and probes."""
    if int(attempt) != 1 or retry_of is not None:
        return {
            "category": "retry",
            "quality_outcome": None,
            "exclusion_reason": "retry",
            "verdict": "unverified",
            "source": "none",
            "in_window_qual": False,
        }

    # Only in-window ledger events take precedence over a current independent sample.
    all_cv_entries = [e for e in ledger_entries if e["failure_class"] == "CONTRACT_VIOLATION"]
    all_op_entries = [
        e for e in ledger_entries if e["failure_class"] in ("INFRA", "QUOTA", "TRUNCATION")
    ]
    all_qual_entries = [
        e for e in ledger_entries
        if e["failure_class"] == "QUALITY" and e["source"] == "manual"
    ]
    cv_entries = [
        e for e in all_cv_entries
        if _in_range(_parse_ts(e["created_at"]), since_dt, as_of_dt)
    ]
    op_entries = [
        e for e in all_op_entries
        if _in_range(_parse_ts(e["created_at"]), since_dt, as_of_dt)
    ]
    qual_entries = [
        e for e in all_qual_entries
        if _in_range(_parse_ts(e["created_at"]), since_dt, as_of_dt)
    ]
    has_outside_ledger_precedence = bool(
        all_cv_entries or all_op_entries or all_qual_entries
    )
    in_window_qual = bool(qual_entries)

    # 1a. CONTRACT_VIOLATION -> separate compliance_rate, never deducts quality.
    if cv_entries or (contract_info and contract_info["kind"] == "contract_violation"):
        ev_ts = _parse_ts(
            contract_info["verified_at"]
            if (contract_info and contract_info["kind"] == "contract_violation")
            else cv_entries[-1]["created_at"]
        )
        if not _in_range(ev_ts, since_dt, as_of_dt):
            return {
                "category": "outside_window",
                "quality_outcome": None,
                "exclusion_reason": "outside_window",
                "verdict": "unverified",
                "source": "none",
                "in_window_qual": in_window_qual,
            }
        return {
            "category": "contract_violation",
            "quality_outcome": None,
            "exclusion_reason": "contract_violation",
            "verdict": "refuted",
            "source": "contract" if (contract_info and contract_info["kind"] == "contract_violation") else "ledger",
            "in_window_qual": in_window_qual,
        }

    # 1b. Operational failures (INFRA / QUOTA / TRUNCATION) NEVER deduct quality.
    if op_entries:
        ev_ts = _parse_ts(op_entries[-1]["created_at"])
        if not _in_range(ev_ts, since_dt, as_of_dt):
            return {
                "category": "outside_window",
                "quality_outcome": None,
                "exclusion_reason": "outside_window",
                "verdict": "unverified",
                "source": "none",
                "in_window_qual": in_window_qual,
            }
        classes = {e["failure_class"] for e in op_entries}
        op_key = "infra" if "INFRA" in classes else ("quota" if "QUOTA" in classes else "truncation")
        return {
            "category": op_key,
            "quality_outcome": None,
            "exclusion_reason": op_key,
            "verdict": "unverified",
            "source": "ledger",
            "in_window_qual": in_window_qual,
        }

    # 1c. Sealed contract verdict takes precedence when present (in-window manual QUALITY refutation fails closed).
    if contract_info is not None:
        if contract_info["kind"] == "verified" and qual_entries:
            ev_ts = _parse_ts(qual_entries[-1]["created_at"])
            if not _in_range(ev_ts, since_dt, as_of_dt):
                return {
                    "category": "outside_window",
                    "quality_outcome": None,
                    "exclusion_reason": "outside_window",
                    "verdict": "unverified",
                    "source": "none",
                    "in_window_qual": in_window_qual,
                }
            return {
                "category": "refuted",
                "quality_outcome": "refuted",
                "exclusion_reason": None,
                "verdict": "refuted",
                "source": "manual_quality_ledger",
                "in_window_qual": in_window_qual,
            }
        ev_ts = _parse_ts(contract_info["verified_at"])
        if not _in_range(ev_ts, since_dt, as_of_dt):
            return {
                "category": "outside_window",
                "quality_outcome": None,
                "exclusion_reason": "outside_window",
                "verdict": "unverified",
                "source": "none",
                "in_window_qual": in_window_qual,
            }
        if contract_info["kind"] == "verified":
            return {
                "category": "verified",
                "quality_outcome": "verified",
                "exclusion_reason": None,
                "verdict": "verified",
                "source": "contract",
                "in_window_qual": in_window_qual,
            }
        if contract_info["kind"] == "quality_refuted":
            return {
                "category": "refuted",
                "quality_outcome": "refuted",
                "exclusion_reason": None,
                "verdict": "refuted",
                "source": "contract",
                "in_window_qual": in_window_qual,
            }
        return {
            "category": "unverified",
            "quality_outcome": None,
            "exclusion_reason": "unverified",
            "verdict": "unverified",
            "source": "contract",
            "in_window_qual": in_window_qual,
        }

    # 1d. Manual QUALITY failure ledger entry (e.g. independent review refutation).
    if qual_entries:
        ev_ts = _parse_ts(qual_entries[-1]["created_at"])
        if not _in_range(ev_ts, since_dt, as_of_dt):
            return {
                "category": "outside_window",
                "quality_outcome": None,
                "exclusion_reason": "outside_window",
                "verdict": "unverified",
                "source": "none",
                "in_window_qual": in_window_qual,
            }
        return {
            "category": "refuted",
            "quality_outcome": "refuted",
            "exclusion_reason": None,
            "verdict": "refuted",
            "source": "manual_quality_ledger",
            "in_window_qual": in_window_qual,
        }

    # 1e. Explicit independent non-contract verdict (review/adjudication/research).
    if explicit_verdict is not None:
        ev_ts = _parse_ts(explicit_verdict_at or attribution_created_at)
        if not _in_range(ev_ts, since_dt, as_of_dt):
            return {
                "category": "outside_window",
                "quality_outcome": None,
                "exclusion_reason": "outside_window",
                "verdict": "unverified",
                "source": "none",
                "in_window_qual": in_window_qual,
            }
        if explicit_verdict == "verified":
            return {
                "category": "verified",
                "quality_outcome": "verified",
                "exclusion_reason": None,
                "verdict": "verified",
                "source": "explicit",
                "in_window_qual": in_window_qual,
            }
        if explicit_verdict == "refuted":
            return {
                "category": "refuted",
                "quality_outcome": "refuted",
                "exclusion_reason": None,
                "verdict": "refuted",
                "source": "explicit",
                "in_window_qual": in_window_qual,
            }
        return {
            "category": "unverified",
            "quality_outcome": None,
            "exclusion_reason": "unverified",
            "verdict": "unverified",
            "source": "explicit",
            "in_window_qual": in_window_qual,
        }

    # 1f. Verified completion receipt (independent verification only; internal-only excluded).
    if receipt_outcome is not None:
        ev_ts = _parse_ts(receipt_verified_at or receipt_created_at)
        if not _in_range(ev_ts, since_dt, as_of_dt):
            return {
                "category": "outside_window",
                "quality_outcome": None,
                "exclusion_reason": "outside_window",
                "verdict": "unverified",
                "source": "none",
                "in_window_qual": in_window_qual,
            }
        if receipt_outcome == "succeeded" and receipt_verification_status == "verified":
            return {
                "category": "verified",
                "quality_outcome": "verified",
                "exclusion_reason": None,
                "verdict": "verified",
                "source": "receipt",
                "in_window_qual": in_window_qual,
            }
        return {
            "category": "unverified",
            "quality_outcome": None,
            "exclusion_reason": "unverified",
            "verdict": "unverified",
            "source": "receipt",
            "in_window_qual": in_window_qual,
        }

    if has_outside_ledger_precedence:
        return {
            "category": "outside_window",
            "quality_outcome": None,
            "exclusion_reason": "outside_window",
            "verdict": "unverified",
            "source": "none",
            "in_window_qual": in_window_qual,
        }

    ev_ts = _parse_ts(dispatch_ended_at or dispatch_created_at)
    if not _in_range(ev_ts, since_dt, as_of_dt):
        return {
            "category": "outside_window",
            "quality_outcome": None,
            "exclusion_reason": "outside_window",
            "verdict": "unverified",
            "source": "none",
            "in_window_qual": in_window_qual,
        }
    return {
        "category": "unverified",
        "quality_outcome": None,
        "exclusion_reason": "unverified",
        "verdict": "unverified",
        "source": "none",
        "in_window_qual": in_window_qual,
    }


@dataclass(frozen=True)
class _OutcomeV2Evidence:
    quality: str
    compliant: bool | None
    delivered: bool | None
    truncated: bool


def _outcome_v2_worker_failure(row: sqlite3.Row) -> str | None:
    signal = classify_failure("", termination_reason=row["w_termination_reason"])
    if signal:
        return signal[0]
    return "TRUNCATION" if row["w_status"] == "timed_out" else None


def _outcome_v2_evidence(
    row: sqlite3.Row,
    ledger: list[dict[str, Any]],
    failed_reviews: list[sqlite3.Row],
    since: datetime,
    as_of: datetime,
) -> _OutcomeV2Evidence | None:
    spec = json.loads(row["frozen_spec_json"]) if row["frozen_spec_json"] else None
    if not spec or row["task_family"] != spec["family"]:
        return None
    required = {check["id"] for check in spec["checks"] if check["required"]}
    if not required:
        return None

    failure_times: dict[str, datetime] = {}
    for entry in ledger:
        ts = _parse_ts(entry["created_at"])
        if ts is not None and ts <= as_of:
            fclass = entry["failure_class"]
            failure_times[fclass] = max(ts, failure_times.get(fclass, ts))
    operational = next((
        fclass for fclass in _OPERATIONAL_FAILURE_CLASSES
        if _in_range(failure_times.get(fclass), since, as_of)
    ), None)
    worker_end = _parse_ts(row["w_ended_at"])
    worker_has_ended = worker_end is not None and worker_end <= as_of
    worker_failure = _outcome_v2_worker_failure(row) if worker_has_ended else None
    if operational is None and worker_failure and _in_range(worker_end, since, as_of):
        operational = worker_failure

    cancelled = worker_has_ended and (
        row["w_status"] in ("stopped", "abandoned") or row["w_termination_reason"] in (
            "stopped_by_coordinator", "stopped_by_signal", "dispatch_settled", "abandoned",
        )
    )
    abnormal_exit = worker_has_ended and (
        row["w_termination_reason"] not in (None, "normal_exit") or row["w_exit_code"] not in (None, 0)
    )
    settled_at = _parse_ts(row["settled_at"])
    accepted = row["settled_decision"] == "accepted" and row["o_state"] == "sealed"
    violation = _in_range(failure_times.get("CONTRACT_VIOLATION"), since, as_of)
    accepted_in_window = accepted and _in_range(settled_at, since, as_of)

    # Required review failures remain part of the attempt after the subject changes.
    quality_failures = [
        ts for review in failed_reviews if review["check_id"] in required
        and (ts := _parse_ts(review["created_at"])) is not None and ts <= as_of
    ]
    if _in_range(failure_times.get("QUALITY"), since, as_of):
        quality_failures.append(failure_times["QUALITY"])
    # A generic rejection may close an operational or compliance failure. Use it
    # as a quality finding only when no other cause for closing the attempt is known.
    if row["settled_decision"] == "rejected" and settled_at is not None and settled_at <= as_of:
        if not (abnormal_exit or cancelled or worker_failure or failure_times.keys() - {"QUALITY"}):
            quality_failures.append(settled_at)
    quality_failed_in_window = _in_range(max(quality_failures, default=None), since, as_of)

    if violation:
        quality = "contract_violation"
    elif operational:
        quality = operational.lower()
    elif quality_failures:
        quality = "refuted" if quality_failed_in_window else "outside_window"
    elif accepted_in_window:
        quality = "verified"
    elif failure_times or (accepted and settled_at is not None and settled_at < since):
        quality = "outside_window"
    else:
        quality = "unverified"

    compliant = None
    if violation:
        compliant = False
    elif accepted_in_window or quality_failed_in_window:
        compliant = True

    delivered = None
    truncated = operational == "TRUNCATION"
    if truncated:
        delivered = False
    elif accepted_in_window:
        delivered = True
    elif (
        abnormal_exit and _in_range(worker_end, since, as_of)
        and not (operational or cancelled or violation or quality_failed_in_window)
    ):
        delivered = False
    return _OutcomeV2Evidence(quality, compliant, delivered, truncated)


def _aggregate_internal(
    conn: sqlite3.Connection,
    *,
    unit_id: str | None = None,
    task_family: str | None = None,
    role: str | None = None,
    dimension: str | None = None,
    effort: str | None = None,
    mode: str | None = None,
    acceptance_version: str | None = None,
    difficulty: str | None = None,
    cli_version: str | None = None,
    wave_id: str = "default",
    window_days: int = DEFAULT_WINDOW_DAYS,
    as_of: str | None = None,
) -> dict[str, Any]:
    identifier(wave_id, "wave_id")
    since_dt, as_of_dt, since_iso, as_of_iso = _resolve_window(window_days, as_of)
    clauses, params, active_filters = _validate_filters(
        unit_id=unit_id,
        task_family=task_family,
        role=role,
        dimension=dimension,
        effort=effort,
        mode=mode,
        acceptance_version=acceptance_version,
        difficulty=difficulty,
        cli_version=cli_version,
    )

    if not conn.in_transaction:
        conn.execute("BEGIN")

    units_meta = {
        r["id"]: json.loads(r["content_json"])
        for r in conn.execute("SELECT id, content_json FROM routing_units")
    }
    profiles_meta = {
        r["id"]: json.loads(r["content_json"])
        for r in conn.execute("SELECT id, content_json FROM capability_profiles")
    }
    nodes_meta = {
        r["id"]: json.loads(r["content_json"])
        for r in conn.execute("SELECT id, content_json FROM runtime_nodes")
    }

    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    attr_rows = conn.execute(
        f"""
        SELECT
            de.*,
            d.task_id AS d_task_id,
            d.attempt AS d_attempt,
            d.retry_of AS d_retry_of,
            d.status AS d_status,
            d.protocol AS d_protocol,
            d.created_at AS d_created_at,
            d.started_at AS d_started_at,
            d.ended_at AS d_ended_at,
            d.launch_spec_json,
            d.launch_spec_hash,
            w.adapter AS w_adapter,
            w.host AS w_host,
            w.model AS w_model,
            w.effort AS w_effort,
            w.timeout_sec AS w_timeout_sec,
            w.status AS w_status,
            w.exit_code AS w_exit_code,
            w.termination_reason AS w_termination_reason,
            w.started_at AS w_started_at,
            w.ended_at AS w_ended_at,
            r.outcome AS r_outcome,
            r.verification_status AS r_verification_status,
            r.created_at AS r_created_at,
            r.verified_at AS r_verified_at,
            s.spec_json AS frozen_spec_json,
            o.state AS o_state,
            settled.decision AS settled_decision,
            settled.created_at AS settled_at
        FROM dispatch_evidence de
        JOIN dispatches d ON d.dispatch_id = de.dispatch_id
        LEFT JOIN workers w ON w.dispatch_id = de.dispatch_id
        LEFT JOIN receipts r ON r.dispatch_id = de.dispatch_id
        LEFT JOIN task_specs s ON s.task_id = d.task_id AND s.version = d.spec_version AND s.spec_sha = d.spec_sha
        LEFT JOIN outcomes o ON o.dispatch_id = d.dispatch_id
        LEFT JOIN outcome_settlements settled ON settled.dispatch_id = d.dispatch_id
        {where}
        ORDER BY de.attribution_id ASC
        """,
        tuple(params),
    ).fetchall()

    dispatch_ids = {r["dispatch_id"] for r in attr_rows}
    task_ids = {r["d_task_id"] for r in attr_rows if r["d_protocol"] == "one-v1"}

    contract_by_dispatch = _load_contract_verdicts_by_dispatch(conn, task_ids)

    ledger_by_dispatch: dict[str, list[dict[str, Any]]] = defaultdict(list)
    probe_by_dispatch: dict[str, dict[str, Any]] = {}
    failed_reviews: dict[str, list[sqlite3.Row]] = defaultdict(list)
    if dispatch_ids:
        ordered_disps = sorted(dispatch_ids)
        placeholders = ",".join("?" for _ in ordered_disps)
        for lrow in conn.execute(
            f"SELECT * FROM failure_ledger WHERE dispatch_id IN ({placeholders}) ORDER BY entry_id ASC",
            tuple(ordered_disps),
        ):
            ledger_by_dispatch[lrow["dispatch_id"]].append(dict(lrow))
        for review in conn.execute(
            f"SELECT dispatch_id, check_id, created_at FROM reviews "
            f"WHERE verdict = 'fail' AND dispatch_id IN ({placeholders})",
            tuple(ordered_disps),
        ):
            failed_reviews[review["dispatch_id"]].append(review)
        for prow in conn.execute(
            f"SELECT dispatch_id, unit_id, effort, suite_version, suite_sha256, case_id, dimension, "
            f"task_family, role, attribution_id, quality_outcome, exclusion_reason, is_duplicate_case "
            f"FROM probe_results WHERE dispatch_id IN ({placeholders}) ORDER BY probe_result_id ASC",
            tuple(ordered_disps),
        ):
            did_key = str(prow["dispatch_id"])
            if did_key in probe_by_dispatch:
                raise ConflictError(
                    f"Corrupt probe state: multiple probe_results rows bound to dispatch {did_key!r}",
                    details={"reason": "multiple_probe_cases_per_dispatch", "dispatch_id": did_key},
                )
            probe_by_dispatch[did_key] = dict(prow)

    v2_evidence: dict[str, _OutcomeV2Evidence | None] = {}
    for row in attr_rows:
        dispatch_id = row["dispatch_id"]
        if row["d_protocol"] == "outcome-v2" and dispatch_id not in v2_evidence:
            v2_evidence[dispatch_id] = _outcome_v2_evidence(
                row, ledger_by_dispatch.get(dispatch_id, []), failed_reviews.get(dispatch_id, []), since_dt, as_of_dt,
            )

    # --- 1. Quality aggregation (first attempts only, independently verified/refuted) ---
    quality_buckets: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}
    quality_strata: dict[tuple[str, str, str], set[tuple[str, str | None, str | None, str | None]]] = defaultdict(set)
    seen_probe_cases: set[tuple[str, str, str, str, str]] = set()

    def _linked_probe(row: sqlite3.Row) -> dict[str, Any] | None:
        probe_info = probe_by_dispatch.get(row["dispatch_id"])
        if _has_probe_attribution_label(row) and probe_info is None:
            raise ConflictError(
                f"Probe evidence attribution {row['attribution_id']} on dispatch {row['dispatch_id']!r} "
                "has no matching probe_results record",
                details={"reason": "orphan_probe_attribution", "dispatch_id": row["dispatch_id"]},
            )
        if probe_info is not None:
            if (
                probe_info["unit_id"] != row["unit_id"]
                or probe_info["effort"] != row["effort"]
                or probe_info["dimension"] != row["dimension"]
                or probe_info["task_family"] != row["task_family"]
                or probe_info["role"] != row["role"]
                or probe_info["attribution_id"] != row["attribution_id"]
                or row["legacy_probe_label"]
            ):
                raise ConflictError(
                    f"Probe evidence attribution on dispatch {row['dispatch_id']!r} disagrees with probe_results identity",
                    details={"reason": "probe_attribution_mismatch", "dispatch_id": row["dispatch_id"]},
                )
        return probe_info

    def _record_quality_sample(
        bucket: dict[str, Any], row: sqlite3.Row, probe_info: dict[str, Any] | None, *, success: bool,
    ) -> None:
        if probe_info is not None:
            pkey = (
                probe_info["unit_id"],
                probe_info["effort"],
                probe_info["suite_version"],
                probe_info["case_id"],
                probe_info["dimension"],
            )
            if int(probe_info["is_duplicate_case"]) == 1 or pkey in seen_probe_cases:
                bucket["excluded"]["duplicate_probe"] = bucket["excluded"].get("duplicate_probe", 0) + 1
                return
            seen_probe_cases.add(pkey)
        bucket["n"] += 1
        if success:
            bucket["s"] += 1
        quality_strata[(row["unit_id"], row["effort"], row["dimension"])].add(
            (row["role"], row["acceptance_version"], row["difficulty"], row["cli_version"])
        )

    def _qbucket(key: tuple[str, str, str, str, str]) -> dict[str, Any]:
        if key not in quality_buckets:
            quality_buckets[key] = {
                "n": 0,
                "s": 0,
                "excluded": {
                    "retries": 0,
                    "unverified": 0,
                    "infra": 0,
                    "quota": 0,
                    "truncation": 0,
                    "contract_violation": 0,
                    "outside_window": 0,
                },
            }
        return quality_buckets[key]

    for row in attr_rows:
        qkey = (row["unit_id"], row["effort"], row["task_family"], row["role"], row["dimension"])
        bucket = _qbucket(qkey)
        disp_id = row["dispatch_id"]
        if row["d_protocol"] == "outcome-v2":
            evidence = v2_evidence[disp_id]
            if row["d_attempt"] != 1 or row["d_retry_of"] is not None:
                bucket["excluded"]["retries"] += 1
            else:
                cat = evidence.quality if evidence else "unverified"
                if cat in ("verified", "refuted"):
                    _record_quality_sample(bucket, row, None, success=(cat == "verified"))
                else:
                    bucket["excluded"][cat] += 1
            continue

        resolved = resolve_dispatch_quality_outcome(
            attempt=int(row["d_attempt"]),
            retry_of=row["d_retry_of"],
            ledger_entries=ledger_by_dispatch.get(disp_id, []),
            contract_info=contract_by_dispatch.get(disp_id),
            explicit_verdict=row["verdict"],
            explicit_verdict_at=row["verdict_at"],
            attribution_created_at=row["created_at"],
            receipt_outcome=row["r_outcome"],
            receipt_verification_status=row["r_verification_status"],
            receipt_verified_at=row["r_verified_at"],
            receipt_created_at=row["r_created_at"],
            dispatch_ended_at=row["d_ended_at"],
            dispatch_created_at=row["d_created_at"],
            since_dt=since_dt,
            as_of_dt=as_of_dt,
        )
        probe_info = _linked_probe(row)
        cat = resolved["category"]
        if probe_info is not None and cat in ("verified", "refuted"):
            # Only a transactionally admitted probe result can contribute to quality.
            cat = probe_info["quality_outcome"] or probe_info["exclusion_reason"] or "unverified"
        if cat == "retry":
            bucket["excluded"]["retries"] += 1
        elif cat in ("verified", "refuted"):
            _record_quality_sample(bucket, row, probe_info, success=(cat == "verified"))
        else:
            bucket["excluded"][cat] += 1

    # --- 2. Compliance aggregation (deduplicated per dispatch within stratum) ---
    comp_seen: dict[tuple[str, str, str, str, str], sqlite3.Row] = {}
    for row in attr_rows:
        ckey = (row["unit_id"], row["effort"], row["task_family"], row["role"], row["dispatch_id"])
        if ckey not in comp_seen:
            comp_seen[ckey] = row

    comp_buckets: dict[tuple[str, str, str, str], dict[str, int]] = {}
    for (u_id, eff, fam, r_name, disp_id), row in comp_seen.items():
        bkey = (u_id, eff, fam, r_name)
        if row["d_protocol"] == "outcome-v2":
            evidence = v2_evidence[disp_id]
            if evidence is not None and evidence.compliant is not None:
                cb = comp_buckets.setdefault(bkey, {"n": 0, "s": 0, "violations": 0})
                cb["n"] += 1
                cb["s"] += int(evidence.compliant)
                cb["violations"] += int(not evidence.compliant)
            continue
        ledger_entries = ledger_by_dispatch.get(disp_id, [])
        contract_info = contract_by_dispatch.get(disp_id)
        cv_entries = [e for e in ledger_entries if e["failure_class"] == "CONTRACT_VIOLATION"]
        op_entries = [e for e in ledger_entries if e["failure_class"] in ("INFRA", "QUOTA", "TRUNCATION")]

        if cv_entries or (contract_info and contract_info["kind"] == "contract_violation"):
            ev_ts = _parse_ts(
                contract_info["verified_at"]
                if (contract_info and contract_info["kind"] == "contract_violation")
                else cv_entries[-1]["created_at"]
            )
            if _in_range(ev_ts, since_dt, as_of_dt):
                cb = comp_buckets.setdefault(bkey, {"n": 0, "s": 0, "violations": 0})
                cb["n"] += 1
                cb["violations"] += 1
            continue

        if op_entries and row["r_outcome"] is None and contract_info is None:
            continue

        eval_ts: datetime | None = None
        evaluated = False
        if contract_info is not None and contract_info["kind"] in ("verified", "quality_refuted"):
            evaluated = True
            eval_ts = _parse_ts(contract_info["verified_at"])
        elif row["verdict"] in ("verified", "refuted"):
            evaluated = True
            eval_ts = _parse_ts(row["verdict_at"] or row["created_at"])
        elif row["r_outcome"] is not None:
            evaluated = True
            eval_ts = _parse_ts(row["r_created_at"])
        if evaluated and _in_range(eval_ts, since_dt, as_of_dt):
            cb = comp_buckets.setdefault(bkey, {"n": 0, "s": 0, "violations": 0})
            cb["n"] += 1
            cb["s"] += 1

    # --- 3. Delivery aggregation (one vote per eligible dispatch) ---
    deliv_seen: dict[str, sqlite3.Row] = {}
    for row in attr_rows:
        if row["dispatch_id"] not in deliv_seen:
            deliv_seen[row["dispatch_id"]] = row

    deliv_buckets: dict[tuple[str, str, str, str, str, str, float | None], dict[str, Any]] = {}
    deliv_raw_by_unit_effort: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)

    for disp_id, row in deliv_seen.items():
        is_v2 = row["d_protocol"] == "outcome-v2"
        has_receipt = row["r_outcome"] is not None
        if is_v2:
            evidence = v2_evidence[disp_id]
            if evidence is None or evidence.delivered is None:
                continue
            receipt_at = _parse_ts(row["r_created_at"])
            has_receipt = receipt_at is not None and receipt_at <= as_of_dt
            delivered = evidence.delivered
            truncated = evidence.truncated
            started = row["w_termination_reason"] not in ("spawn_failed", "supervisor_crashed", "startup_timeout")
        else:
            if not has_receipt and row["d_status"] not in TERMINAL_DISPATCH_STATUSES:
                continue
            ev_ts = _parse_ts(row["d_ended_at"] or row["r_created_at"] or row["d_created_at"])
            if not _in_range(ev_ts, since_dt, as_of_dt):
                continue
            ledger_classes = {e["failure_class"] for e in ledger_by_dispatch.get(disp_id, [])}
            started = not (
                row["w_termination_reason"] in ("spawn_failed", "supervisor_crashed")
                or ("INFRA" in ledger_classes and not has_receipt)
            )
            truncated = (
                "TRUNCATION" in ledger_classes
                or row["w_status"] == "timed_out"
                or row["d_status"] == "unverified"
            )
            delivered = has_receipt and row["r_outcome"] == "succeeded" and "TRUNCATION" not in ledger_classes

        u_id = row["unit_id"]
        unit_info = units_meta.get(u_id)
        prof_info = profiles_meta.get(unit_info["profile_id"]) if unit_info else None
        harness = (prof_info["harness"] if prof_info else None) or row["w_adapter"] or "unknown"
        model = (prof_info["model"] if prof_info else None) or row["w_model"] or "unknown"
        eff_deadline = (
            float(row["deadline_seconds"])
            if row["deadline_seconds"] is not None
            else (float(row["w_timeout_sec"]) if row["w_timeout_sec"] is not None else None)
        )

        dkey = (u_id, row["effort"], harness, model, row["mode"], row["task_family"], eff_deadline)
        dbucket = deliv_buckets.setdefault(
            dkey,
            {
                "n": 0,
                "s": 0,
                "durations": [],
                "started": 0,
                "truncated": 0,
                "late": 0,
                "missing_receipt": 0,
                "failed_receipt": 0,
            },
        )
        dbucket["n"] += 1
        if started:
            dbucket["started"] += 1
        if truncated:
            dbucket["truncated"] += 1

        start_ts = _parse_ts(row["d_started_at"] or row["w_started_at"] or row["d_created_at"])
        end_ts = _parse_ts(row["w_ended_at"] if is_v2 else row["d_ended_at"] or row["r_created_at"])
        duration = max(0.0, (end_ts - start_ts).total_seconds()) if (start_ts and end_ts) else None

        succeeded_on_time = False
        if delivered:
            if duration is not None:
                dbucket["durations"].append(duration)
            if eff_deadline is None or (duration is not None and duration <= eff_deadline):
                dbucket["s"] += 1
                succeeded_on_time = True
            else:
                dbucket["late"] += 1
        elif not has_receipt and (not is_v2 or not MaoStore._outcome_receipt_optional(row)):
            dbucket["missing_receipt"] += 1
        elif has_receipt and row["r_outcome"] == "failed":
            dbucket["failed_receipt"] += 1

        deliv_raw_by_unit_effort[(u_id, row["effort"])].append(
            {
                "harness": harness,
                "model": model,
                "mode": row["mode"],
                "deadline_seconds": eff_deadline,
                "succeeded": succeeded_on_time,
                "duration": duration if delivered else None,
            }
        )

    # --- 4. Resource (pool-level) & Node health (node-level), completely separate from quality ---
    dispatch_to_unit: dict[str, str] = {}
    for row in conn.execute("SELECT dispatch_id, unit_id FROM dispatch_evidence ORDER BY attribution_id ASC"):
        dispatch_to_unit.setdefault(row["dispatch_id"], row["unit_id"])
    worker_host_adapter: dict[str, tuple[str, str]] = {}
    inferred_failures: dict[str, str] = {}
    for worker in conn.execute(
        "SELECT w.dispatch_id, w.host, w.adapter, w.status AS w_status, "
        "w.termination_reason AS w_termination_reason, w.ended_at, d.protocol "
        "FROM workers w JOIN dispatches d USING (dispatch_id)"
    ):
        disp_id = worker["dispatch_id"]
        worker_host_adapter[disp_id] = (worker["host"], worker["adapter"])
        if worker["protocol"] == "outcome-v2" and _in_range(_parse_ts(worker["ended_at"]), since_dt, as_of_dt):
            failure = _outcome_v2_worker_failure(worker)
            if failure:
                inferred_failures[disp_id] = failure

    pool_quota: dict[str, int] = defaultdict(int)
    pool_truncation: dict[str, int] = defaultdict(int)
    node_infra: dict[str, int] = defaultdict(int)
    unattributed_signals: dict[str, int] = defaultdict(int)

    def _count_resource_signal(disp_id: str | None, fclass: str) -> None:
        u_id = dispatch_to_unit.get(disp_id) if disp_id else None
        unit_info = units_meta.get(u_id) if u_id else None

        if fclass == "QUOTA":
            if unit_info is not None:
                pool_quota[unit_info["pool_id"]] += 1
            else:
                unattributed_signals["QUOTA"] += 1
        elif fclass == "TRUNCATION":
            if unit_info is not None:
                pool_truncation[unit_info["pool_id"]] += 1
            else:
                unattributed_signals["TRUNCATION"] += 1
        elif fclass == "INFRA":
            if unit_info is not None:
                node_infra[unit_info["node_id"]] += 1
            elif disp_id and disp_id in worker_host_adapter:
                host, adapter = worker_host_adapter[disp_id]
                node_infra[f"{host}:{adapter}"] += 1
            else:
                unattributed_signals["INFRA"] += 1
        elif disp_id is None:
            unattributed_signals[fclass] += 1

    for lrow in conn.execute("SELECT * FROM failure_ledger ORDER BY entry_id ASC"):
        if not _in_range(_parse_ts(lrow["created_at"]), since_dt, as_of_dt):
            continue
        disp_id = lrow["dispatch_id"]
        fclass = lrow["failure_class"]
        if disp_id is not None and fclass in _OPERATIONAL_FAILURE_CLASSES:
            inferred_failures.pop(disp_id, None)
        _count_resource_signal(disp_id, fclass)
    # Worker exits can predate operational ledger recording or have no entry at all.
    for disp_id, fclass in inferred_failures.items():
        _count_resource_signal(disp_id, fclass)

    resource_list: list[dict[str, Any]] = []
    for prow in conn.execute(MaoStore._POOL_QUERY + " ORDER BY p.pool_id ASC"):
        pid = prow["pool_id"]
        wave_used = conn.execute(
            "SELECT COALESCE(SUM(units), 0) FROM pool_reservations WHERE pool_id = ? AND wave_id = ?",
            (pid, wave_id),
        ).fetchone()[0]
        cool_until = prow["cooldown_until"]
        cooling_down = bool(cool_until and _parse_ts(cool_until) > as_of_dt)
        resource_list.append(
            {
                "pool_id": pid,
                "max_lanes": prow["max_lanes"],
                "active_units": prow["active_units"],
                "per_wave_cap": prow["per_wave_cap"],
                "wave_id": wave_id,
                "wave_used": int(wave_used),
                "scarcity": prow["scarcity"],
                "reserve_floor": prow["reserve_floor"],
                "cooldown_until": cool_until,
                "cooling_down": cooling_down,
                "quota_failures": int(pool_quota.get(pid, 0)),
                "truncation_failures": int(pool_truncation.get(pid, 0)),
            }
        )

    node_health_list: list[dict[str, Any]] = []
    seen_nodes: set[str] = set()
    for nid in sorted(nodes_meta):
        seen_nodes.add(nid)
        ninfo = nodes_meta[nid]
        node_health_list.append(
            {
                "node_id": nid,
                "host": ninfo["host"],
                "harness": ninfo["harness"],
                "infra_failures": int(node_infra.get(nid, 0)),
            }
        )
    for nid in sorted(set(node_infra) - seen_nodes):
        host, _, harness = nid.partition(":")
        node_health_list.append(
            {
                "node_id": nid,
                "host": host,
                "harness": harness or "unknown",
                "infra_failures": int(node_infra[nid]),
            }
        )

    # --- Format output sections deterministically ---
    ord_n, ord_l = BASE_GATES["normal"]
    high_n, high_l = BASE_GATES["high"]
    quality_list: list[dict[str, Any]] = []
    for (u_id, eff, fam, r_name, dim), data in sorted(quality_buckets.items()):
        n, s = data["n"], data["s"]
        lower = beta_lower(n, s)
        quality_list.append(
            {
                "unit_id": u_id,
                "effort": eff,
                "task_family": fam,
                "role": r_name,
                "dimension": dim,
                "n": n,
                "s": s,
                "L": lower,
                "gates": {
                    "ordinary": {"min_n": ord_n, "min_L": ord_l, "passed": n >= ord_n and lower >= ord_l},
                    "high": {"min_n": high_n, "min_L": high_l, "passed": n >= high_n and lower >= high_l},
                },
                "excluded": data["excluded"],
            }
        )

    compliance_list: list[dict[str, Any]] = []
    for (u_id, eff, fam, r_name), data in sorted(comp_buckets.items()):
        n, s, viol = data["n"], data["s"], data["violations"]
        compliance_list.append(
            {
                "unit_id": u_id,
                "effort": eff,
                "task_family": fam,
                "role": r_name,
                "n": n,
                "s": s,
                "violations": viol,
                "compliance_rate": (s / n) if n > 0 else None,
                "L": beta_lower(n, s),
            }
        )

    delivery_list: list[dict[str, Any]] = []
    for (u_id, eff, harness, model, m_name, fam, eff_deadline), data in sorted(
        deliv_buckets.items(),
        key=lambda item: (
            item[0][0],
            item[0][1],
            item[0][2],
            item[0][3],
            item[0][4],
            item[0][5],
            item[0][6] if item[0][6] is not None else -1.0,
        ),
    ):
        n, s = data["n"], data["s"]
        delivery_list.append(
            {
                "unit_id": u_id,
                "effort": eff,
                "harness": harness,
                "model": model,
                "mode": m_name,
                "task_family": fam,
                "deadline_seconds": eff_deadline,
                "n": n,
                "s": s,
                "rate": (s / n) if n > 0 else None,
                "L": beta_lower(n, s),
                "p90_seconds": _p90(data["durations"]),
                "diagnostics": {
                    "startup_rate": (data["started"] / n) if n > 0 else None,
                    "truncation_rate": (data["truncated"] / n) if n > 0 else None,
                    "truncated_count": data["truncated"],
                    "late_count": data["late"],
                    "missing_receipt_count": data["missing_receipt"],
                    "failed_receipt_count": data["failed_receipt"],
                    "duration_samples": len(data["durations"]),
                },
            }
        )

    return {
        "window": {"window_days": window_days, "as_of": as_of_iso, "since": since_iso},
        "filters": active_filters,
        "quality": quality_list,
        "compliance": compliance_list,
        "delivery": delivery_list,
        "resource": resource_list,
        "node_health": node_health_list,
        "unattributed_signals": dict(sorted(unattributed_signals.items())),
        "_quality_strata": quality_strata,
        "_deliv_raw_by_unit_effort": deliv_raw_by_unit_effort,
    }


def compute_stats(
    store: MaoStore,
    *,
    unit_id: str | None = None,
    task_family: str | None = None,
    role: str | None = None,
    dimension: str | None = None,
    effort: str | None = None,
    mode: str | None = None,
    acceptance_version: str | None = None,
    difficulty: str | None = None,
    cli_version: str | None = None,
    wave_id: str = "default",
    window_days: int = DEFAULT_WINDOW_DAYS,
    as_of: str | None = None,
) -> dict[str, Any]:
    """Compute stratified posterior quality, compliance, delivery, and resource statistics."""
    with store._connect() as conn:
        raw = _aggregate_internal(
            conn,
            unit_id=unit_id,
            task_family=task_family,
            role=role,
            dimension=dimension,
            effort=effort,
            mode=mode,
            acceptance_version=acceptance_version,
            difficulty=difficulty,
            cli_version=cli_version,
            wave_id=wave_id,
            window_days=window_days,
            as_of=as_of,
        )
    raw.pop("_quality_strata", None)
    raw.pop("_deliv_raw_by_unit_effort", None)
    return raw


def export_evidence(
    store: MaoStore,
    *,
    task_family: str,
    role: str | None = None,
    unit_id: str | None = None,
    mode: str | None = None,
    deadline_seconds: float | None = None,
    acceptance_version: str | None = None,
    difficulty: str | None = None,
    cli_version: str | None = None,
    window_days: int = DEFAULT_WINDOW_DAYS,
    as_of: str | None = None,
    measurements: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Export selector-ready inputs JSON (Batch 3 format) validated against the registered site."""
    identifier(task_family, "task_family")
    filter_deadline = _validate_deadline(deadline_seconds)

    with store._connect() as conn:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        site = _read_site(conn)
        index = validate_site(site)
        if unit_id is not None:
            identifier(unit_id, "unit_id")
            if unit_id not in index["unit"]:
                raise NotFoundError(f"Unknown registered routing unit: {unit_id}")

        unwrapped_measurements: dict[str, Any] | None = None
        if measurements is not None:
            _reject_secrets(measurements)
            require(isinstance(measurements, dict), "measurements must be a JSON object")
            if set(measurements.keys()) == {"measurements"} and isinstance(measurements["measurements"], dict):
                unwrapped_measurements = measurements["measurements"]
            else:
                unwrapped_measurements = measurements
            # Fail closed on unknown nodes or invalid permission/tool values.
            effective_nodes(index, {}, unwrapped_measurements)

        raw = _aggregate_internal(
            conn,
            unit_id=unit_id,
            task_family=task_family,
            role=role,
            mode=mode,
            acceptance_version=acceptance_version,
            difficulty=difficulty,
            cli_version=cli_version,
            window_days=window_days,
            as_of=as_of,
        )

    evidence: dict[str, dict[str, dict[str, Any]]] = {}
    quality_strata = raw["_quality_strata"]

    for bucket in raw["quality"]:
        u_id = bucket["unit_id"]
        eff = bucket["effort"]
        dim = bucket["dimension"]
        if u_id not in index["unit"]:
            continue
        allowed_tiers = index["unit"][u_id].get("effort_tiers", ["default"])
        if eff not in allowed_tiers:
            continue
        if bucket["n"] <= 0:
            continue
        strata = quality_strata.get((u_id, eff, dim), set())
        if len(strata) > 1:
            raise ConflictError(
                f"Cannot silently merge multiple strata for unit {u_id!r} ({eff}) dimension {dim!r}; "
                "filter explicitly by --role, --acceptance-version, --difficulty, or --cli-version",
                details={
                    "unit_id": u_id,
                    "effort": eff,
                    "dimension": dim,
                    "strata_count": len(strata),
                },
            )
        tier_rec = evidence.setdefault(u_id, {}).setdefault(eff, {"stats": {}})
        tier_rec["stats"][dim] = {"n": bucket["n"], "s": bucket["s"]}

    for (u_id, eff), samples in sorted(raw["_deliv_raw_by_unit_effort"].items()):
        if u_id not in index["unit"]:
            continue
        allowed_tiers = index["unit"][u_id].get("effort_tiers", ["default"])
        if eff not in allowed_tiers:
            continue
        filtered = [
            s for s in samples
            if filter_deadline is None or s["deadline_seconds"] == filter_deadline
        ]
        if not filtered:
            continue
        conflicts: dict[str, list[Any]] = {}
        modes = {s["mode"] for s in filtered}
        if len(modes) > 1:
            conflicts["modes"] = sorted(modes)
        deadlines = {s["deadline_seconds"] for s in filtered}
        if len(deadlines) > 1:
            conflicts["deadline_seconds"] = sorted(
                deadlines,
                key=lambda d: (d is None, 0.0 if d is None else d),
            )
        harnesses = {s["harness"] for s in filtered}
        if len(harnesses) > 1:
            conflicts["harnesses"] = sorted(harnesses)
        models = {s["model"] for s in filtered}
        if len(models) > 1:
            conflicts["models"] = sorted(models)
        if conflicts:
            hints: list[str] = []
            if "deadline_seconds" in conflicts:
                hints.append("--deadline-seconds")
            if "modes" in conflicts:
                hints.append("--mode")
            if "harnesses" in conflicts or "models" in conflicts:
                hints.append("--unit")
            hint_str = ", ".join(hints) if hints else "explicit filters"
            keys_str = ", ".join(sorted(conflicts))
            raise ConflictError(
                f"Cannot silently merge delivery across multiple availability groups ({keys_str}) "
                f"for unit {u_id!r} ({eff}); filter explicitly with {hint_str}",
                details={"unit_id": u_id, "effort": eff, **conflicts},
            )
        deliv_n = len(filtered)
        deliv_s = sum(1 for s in filtered if s["succeeded"])
        durations = [s["duration"] for s in filtered if s["duration"] is not None]
        p90 = _p90(durations)
        tier_rec = evidence.setdefault(u_id, {}).setdefault(eff, {"stats": {}})
        tier_rec["stats"]["delivery"] = {"n": deliv_n, "s": deliv_s}
        if p90 is not None:
            tier_rec["p90_seconds"] = p90

    # Sort deterministically and validate against Batch 3 selector schema.
    ordered_evidence: dict[str, dict[str, dict[str, Any]]] = {}
    for u_id in sorted(evidence):
        ordered_evidence[u_id] = {}
        for eff in sorted(evidence[u_id]):
            rec = evidence[u_id][eff]
            entry: dict[str, Any] = {"stats": dict(sorted(rec["stats"].items()))}
            if "p90_seconds" in rec:
                entry["p90_seconds"] = rec["p90_seconds"]
            ordered_evidence[u_id][eff] = entry

    validate_evidence(index, ordered_evidence)
    result: dict[str, Any] = {"evidence": ordered_evidence}
    if unwrapped_measurements is not None:
        result["measurements"] = unwrapped_measurements
    return result
