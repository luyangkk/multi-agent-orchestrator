"""Shadow recommendation comparison recording and reporting (zero dispatch side effects)."""

from __future__ import annotations

from collections import defaultdict
import json
import re
import secrets
import sqlite3
from typing import Any

from mao import outcome
from mao.outcome import dispatch_plan as _dispatch_plan
from mao.contracts import _coordinator_only
from mao.db import MaoStore
from mao.errors import ConflictError, NotFoundError, ValidationError
from mao.evidence import _in_range, _parse_ts, _resolve_window
from mao.models import utc_now_iso, validate_safe_id
from mao.routing_data import (
    DIRECT,
    PATCH,
    _reject_secret_text,
    _reject_secret_values,
    _reject_secrets,
    fields,
    identifier,
    integer,
    require,
)
from mao.canonical import require_hex64 as _validate_hex64
from mao.selector import BASE_GATES, ROLES


SHADOW_OUTCOMES = ("verified", "refuted", "unverified", "cancelled")
PLAN_STATUSES = ("planned", "frozen")
VALID_PATHS = (DIRECT, PATCH)


def _validate_role_map(raw: Any, name: str) -> dict[str, dict[str, str]]:
    require(isinstance(raw, dict) and raw, f"{name} must be a non-empty role mapping")
    normalized: dict[str, dict[str, str]] = {}
    for role, spec in sorted(raw.items()):
        require(role in ROLES, f"Invalid role {role!r} in {name}; expected one of {', '.join(ROLES)}")
        require(isinstance(spec, dict), f"Role {role!r} entry in {name} must be a JSON object")
        require("unit_id" in spec, f"Role {role!r} entry in {name} must include unit_id")
        u_id = identifier(spec["unit_id"], f"{name}.{role}.unit_id")
        eff = identifier(spec.get("effort", "default"), f"{name}.{role}.effort")
        normalized[role] = {"unit_id": u_id, "effort": eff}
    return normalized


def _validate_dispatch_plan(data: Any) -> dict[str, Any]:
    fields(data, ("spec_sha", "family", "profile", "checks", "effects"))
    _reject_secret_values(data)
    outcome.require_digest(data["spec_sha"], "dispatch.spec_sha")
    outcome._identifier(data["family"], "dispatch.family")
    if data["profile"] is not None:
        outcome._identifier(data["profile"], "dispatch.profile")
    checks = outcome._items(data["checks"], "dispatch.checks", "id kind required")
    require(all(type(check["required"]) is bool for check in checks), "dispatch.checks.required must be boolean")
    effects = outcome._items(data["effects"], "dispatch.effects", "id kind target action risk")
    for effect in effects:
        outcome._text(effect["target"], "dispatch.effects.target")
        outcome._text(effect["action"], "dispatch.effects.action")
        require(effect["risk"] in outcome.RISKS, "Invalid dispatch effect risk")
    return {**data, "checks": checks, "effects": effects}


def _validate_plan(plan_data: Any) -> dict[str, Any]:
    _reject_secrets(plan_data)
    require(isinstance(plan_data, dict), "Plan JSON must be an object")
    for required_key in ("strategy_version", "snapshot_sha256", "requirement_sha256", "status", "PICK"):
        require(required_key in plan_data, f"Plan JSON missing required field: {required_key}")
    strategy_version = identifier(plan_data["strategy_version"], "strategy_version")
    snapshot_sha256 = _validate_hex64(plan_data["snapshot_sha256"], "snapshot_sha256")
    requirement_sha256 = _validate_hex64(plan_data["requirement_sha256"], "requirement_sha256")
    status = plan_data["status"]
    require(status in PLAN_STATUSES, f"Plan status must be one of {', '.join(PLAN_STATUSES)}")
    dispatch_plan = _validate_dispatch_plan(plan_data["dispatch"]) if "dispatch" in plan_data else None
    pick = plan_data["PICK"]
    if status == "frozen":
        require(pick is None, "Frozen plan must have PICK=null")
        return {
            "strategy_version": strategy_version,
            "snapshot_sha256": snapshot_sha256,
            "requirement_sha256": requirement_sha256,
            "plan_status": status,
            "dispatch": dispatch_plan,
            "recommended_path": None,
            "recommended_roles": {},
        }
    require(isinstance(pick, dict), "Planned output must include a PICK object")
    rec_path = pick.get("path")
    require(rec_path in VALID_PATHS, f"PICK.path must be one of {', '.join(VALID_PATHS)}")
    rec_roles = _validate_role_map(pick.get("roles"), "PICK.roles")
    return {
        "strategy_version": strategy_version,
        "snapshot_sha256": snapshot_sha256,
        "requirement_sha256": requirement_sha256,
        "plan_status": status,
        "dispatch": dispatch_plan,
        "recommended_path": rec_path,
        "recommended_roles": rec_roles,
    }


def parse_actual_file(data: Any) -> tuple[str | None, dict[str, dict[str, str]], bool]:
    """Validate and extract actual chosen assignment from a JSON object."""
    _reject_secrets(data)
    fields(data, (), ("frozen", "path", "roles"))
    frozen = data.get("frozen", False)
    require(type(frozen) is bool, "actual.frozen must be boolean")
    if frozen:
        require(data.get("path") is None and not data.get("roles"),
                "actual.frozen=true cannot be combined with path or roles")
        return None, {}, True
    path = data.get("path")
    require(path in VALID_PATHS, f"actual.path must be one of {', '.join(VALID_PATHS)}")
    roles = _validate_role_map(data.get("roles"), "actual.roles")
    return path, roles, False


def _normalize_actual(
    actual_path: str | None,
    actual_roles: dict[str, dict[str, str]] | None,
    actual_frozen: bool,
) -> tuple[str | None, dict[str, dict[str, str]]]:
    if type(actual_frozen) is not bool:
        raise ValidationError("actual_frozen must be boolean")
    if actual_frozen:
        require(actual_path is None and not actual_roles,
                "Cannot combine actual_frozen with actual_path or actual_roles")
        return None, {}
    require(actual_path in VALID_PATHS, f"actual_path must be one of {', '.join(VALID_PATHS)}")
    normalized_roles = _validate_role_map(actual_roles, "actual_roles")
    return actual_path, normalized_roles


def _compare_assignments(
    plan_status: str,
    rec_path: str | None,
    rec_roles: dict[str, dict[str, str]],
    act_path: str | None,
    act_roles: dict[str, dict[str, str]],
) -> tuple[bool, bool, dict[str, Any]]:
    reasons: list[str] = []
    role_diffs: list[dict[str, Any]] = []
    if plan_status == "frozen":
        if act_path is None and not act_roles:
            return True, True, {"reasons": [], "roles": []}
        reasons.append("dispatched_while_frozen")
        for role in sorted(act_roles):
            role_diffs.append({"role": role, "recommended": None, "actual": act_roles[role]})
        return False, False, {"reasons": reasons, "roles": role_diffs}

    if act_path is None and not act_roles:
        reasons.append("froze_while_planned")
        for role in sorted(rec_roles):
            role_diffs.append({"role": role, "recommended": rec_roles[role], "actual": None})
        return False, False, {"reasons": reasons, "roles": role_diffs}

    units_equal = True
    if rec_path != act_path:
        reasons.append("path_mismatch")
        units_equal = False
    for role in sorted(set(rec_roles) | set(act_roles)):
        rec = rec_roles.get(role)
        act = act_roles.get(role)
        if rec != act:
            role_diffs.append({"role": role, "recommended": rec, "actual": act})
            if rec is None or act is None or rec["unit_id"] != act["unit_id"]:
                reasons.append(f"role_mismatch:{role}")
                units_equal = False
            else:
                reasons.append(f"effort_mismatch:{role}")
    return (not reasons), units_equal, {"reasons": reasons, "roles": role_diffs}


def _deserialize_comparison(row: sqlite3.Row) -> dict[str, Any]:
    disagreement = json.loads(row["disagreement_json"])
    return {
        "comparison_id": row["comparison_id"],
        "task_id": row["task_id"],
        "dispatch_id": row["dispatch_id"],
        "task_family": row["task_family"],
        "risk": row["risk"],
        "strategy_version": row["strategy_version"],
        "snapshot_sha256": row["snapshot_sha256"],
        "requirement_sha256": row["requirement_sha256"],
        "plan_status": row["plan_status"],
        "recommended_path": row["recommended_path"],
        "recommended_roles": json.loads(row["recommended_roles_json"]),
        "actual_path": row["actual_path"],
        "actual_roles": json.loads(row["actual_roles_json"]),
        "exact_match": bool(row["exact_match"]),
        "unit_match": bool(row["unit_match"]),
        "disagreement_reasons": disagreement.get("reasons", []),
        "disagreement_roles": disagreement.get("roles", []),
        "override_reason": row["override_reason"],
        "outcome": row["outcome"],
        "outcome_notes": row["outcome_notes"],
        "created_at": row["created_at"],
        "outcome_at": row["outcome_at"],
        **{key: disagreement[key] for key in ("recommended_dispatch", "actual_dispatch") if key in disagreement},
    }


def _validate_settled_outcome(conn: sqlite3.Connection, dispatch_id: str, outcome: str) -> None:
    settlement = conn.execute(
        "SELECT decision FROM outcome_settlements WHERE dispatch_id = ?", (dispatch_id,),
    ).fetchone()
    labels = {"accepted": "verified", "rejected": "refuted"}
    if settlement is None or labels[settlement["decision"]] != outcome:
        raise ConflictError("Shadow outcome must match the recorded settlement")


def record_comparison(
    store: MaoStore,
    *,
    plan_data: dict[str, Any],
    actual_path: str | None = None,
    actual_roles: dict[str, dict[str, str]] | None = None,
    actual_frozen: bool = False,
    task_id: str | None = None,
    dispatch_id: str | None = None,
    task_family: str | None = None,
    risk: str | None = None,
    override_reason: str = "",
    outcome: str | None = None,
    outcome_notes: str = "",
    comparison_id: str | None = None,
) -> dict[str, Any]:
    """Record a plan recommendation vs actual chosen assignment without altering plans or dispatching."""
    _coordinator_only()
    parsed_plan = _validate_plan(plan_data)
    act_path, act_roles = _normalize_actual(actual_path, actual_roles, actual_frozen)

    if task_family is not None:
        identifier(task_family, "task_family")
    if risk is not None:
        require(risk in tuple(BASE_GATES), "risk must be low, normal or high")
    if not isinstance(override_reason, str):
        raise ValidationError("override_reason must be a string")
    _reject_secret_text(override_reason, "override_reason")
    if not isinstance(outcome_notes, str):
        raise ValidationError("outcome_notes must be a string")
    _reject_secret_text(outcome_notes, "outcome_notes")
    if outcome is not None:
        require(outcome in SHADOW_OUTCOMES, f"outcome must be one of {', '.join(SHADOW_OUTCOMES)}")
    elif outcome_notes:
        raise ValidationError("outcome_notes requires --outcome")

    final_id = (
        validate_safe_id(comparison_id, "comparison_id")
        if comparison_id is not None
        else "cmp-" + secrets.token_hex(8)
    )
    exact_match, unit_match, disagreement = _compare_assignments(
        parsed_plan["plan_status"],
        parsed_plan["recommended_path"],
        parsed_plan["recommended_roles"],
        act_path,
        act_roles,
    )
    now = utc_now_iso()
    outcome_at = now if outcome is not None else None
    recommended = parsed_plan["dispatch"]
    if recommended is not None and not actual_frozen and dispatch_id is None:
        raise ValidationError("An actual dispatch ID is required to compare a task_spec plan")

    with store._connect(write=True) as conn:
        resolved_task_id = task_id
        actual = None
        if dispatch_id is not None:
            disp_row = store._get_dispatch_row(conn, dispatch_id)
            if resolved_task_id is not None and resolved_task_id != disp_row["task_id"]:
                raise ValidationError("Dispatch belongs to a different task")
            resolved_task_id = disp_row["task_id"]
            require(not actual_frozen, "A dispatch cannot be recorded as actual_frozen")
            spec = store._outcome_spec_conn(conn, disp_row)
            actual = _validate_dispatch_plan(_dispatch_plan(spec, disp_row["spec_sha"]))
            if outcome is not None:
                _validate_settled_outcome(conn, dispatch_id, outcome)
        elif resolved_task_id is not None:
            store._get_task_row(conn, resolved_task_id)
        context = recommended or actual
        if context is not None:
            require(task_family in (None, context["family"]), "Shadow task_family must match the dispatch plan family")
            task_family = context["family"]
            disagreement.update(recommended_dispatch=recommended, actual_dispatch=actual)
            if parsed_plan["plan_status"] == "planned" and not actual_frozen and recommended != actual:
                exact_match = False
                disagreement["reasons"].append("dispatch_spec_mismatch")

        try:
            conn.execute(
                "INSERT INTO shadow_comparisons "
                "(comparison_id, task_id, dispatch_id, task_family, risk, strategy_version, "
                "snapshot_sha256, requirement_sha256, plan_status, recommended_path, recommended_roles_json, "
                "actual_path, actual_roles_json, exact_match, unit_match, disagreement_json, "
                "override_reason, outcome, outcome_notes, created_at, outcome_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    final_id,
                    resolved_task_id,
                    dispatch_id,
                    task_family,
                    risk,
                    parsed_plan["strategy_version"],
                    parsed_plan["snapshot_sha256"],
                    parsed_plan["requirement_sha256"],
                    parsed_plan["plan_status"],
                    parsed_plan["recommended_path"],
                    json.dumps(parsed_plan["recommended_roles"], sort_keys=True),
                    act_path,
                    json.dumps(act_roles, sort_keys=True),
                    int(exact_match),
                    int(unit_match),
                    json.dumps(disagreement, sort_keys=True),
                    override_reason,
                    outcome,
                    outcome_notes,
                    now,
                    outcome_at,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise ConflictError(f"Shadow comparison already exists: {final_id}") from exc
        row = conn.execute(
            "SELECT * FROM shadow_comparisons WHERE comparison_id = ?", (final_id,)
        ).fetchone()
        assert row is not None
        return _deserialize_comparison(row)


def record_outcome(
    store: MaoStore,
    comparison_id: str,
    *,
    outcome: str,
    notes: str = "",
) -> dict[str, Any]:
    """Attach the observed outcome to an existing shadow comparison."""
    _coordinator_only()
    validate_safe_id(comparison_id, "comparison_id")
    require(outcome in SHADOW_OUTCOMES, f"outcome must be one of {', '.join(SHADOW_OUTCOMES)}")
    if not isinstance(notes, str):
        raise ValidationError("notes must be a string")
    _reject_secret_text(notes, "notes")

    with store._connect(write=True) as conn:
        row = conn.execute(
            "SELECT * FROM shadow_comparisons WHERE comparison_id = ?", (comparison_id,)
        ).fetchone()
        if row is None:
            raise NotFoundError(f"Shadow comparison not found: {comparison_id}")
        if row["outcome"] is not None:
            if row["outcome"] == outcome and row["outcome_notes"] == notes:
                return dict(_deserialize_comparison(row), replayed=True)
            raise ConflictError(
                f"Outcome already recorded for shadow comparison {comparison_id!r}",
                details={"comparison_id": comparison_id, "outcome": row["outcome"]},
            )
        if row["dispatch_id"] is not None:
            store._get_dispatch_row(conn, row["dispatch_id"])
            _validate_settled_outcome(conn, row["dispatch_id"], outcome)
        now = utc_now_iso()
        conn.execute(
            "UPDATE shadow_comparisons SET outcome = ?, outcome_notes = ?, outcome_at = ? "
            "WHERE comparison_id = ?",
            (outcome, notes, now, comparison_id),
        )
        updated = conn.execute(
            "SELECT * FROM shadow_comparisons WHERE comparison_id = ?", (comparison_id,)
        ).fetchone()
        assert updated is not None
        return dict(_deserialize_comparison(updated), replayed=False)


def show_comparison(store: MaoStore, comparison_id: str) -> dict[str, Any]:
    validate_safe_id(comparison_id, "comparison_id")
    with store._connect() as conn:
        row = conn.execute(
            "SELECT * FROM shadow_comparisons WHERE comparison_id = ?", (comparison_id,)
        ).fetchone()
        if row is None:
            raise NotFoundError(f"Shadow comparison not found: {comparison_id}")
        return _deserialize_comparison(row)


def _query_comparisons(
    conn: sqlite3.Connection,
    *,
    task_family: str | None = None,
    strategy_version: str | None = None,
    plan_status: str | None = None,
    outcome: str | None = None,
    disagreements_only: bool = False,
    created_after: str | None = None,
    created_before: str | None = None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if task_family is not None:
        identifier(task_family, "task_family")
        clauses.append("task_family = ?")
        params.append(task_family)
    if strategy_version is not None:
        identifier(strategy_version, "strategy_version")
        clauses.append("strategy_version = ?")
        params.append(strategy_version)
    if plan_status is not None:
        require(plan_status in PLAN_STATUSES, f"plan_status must be one of {', '.join(PLAN_STATUSES)}")
        clauses.append("plan_status = ?")
        params.append(plan_status)
    if outcome is not None:
        require(outcome in SHADOW_OUTCOMES, f"outcome must be one of {', '.join(SHADOW_OUTCOMES)}")
        clauses.append("outcome = ?")
        params.append(outcome)
    if disagreements_only:
        clauses.append("exact_match = 0")
    if created_after is not None:
        clauses.append("created_at >= ?")
        params.append(created_after)
    if created_before is not None:
        clauses.append("created_at <= ?")
        params.append(created_before)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    limit_sql = ""
    if limit is not None:
        integer(limit, "limit", 1)
        limit_sql = " LIMIT ?"
        params.append(limit)
    rows = conn.execute(
        f"SELECT * FROM shadow_comparisons{where} ORDER BY rowid DESC{limit_sql}",
        tuple(params),
    ).fetchall()
    return [_deserialize_comparison(r) for r in rows]


def list_comparisons(
    store: MaoStore,
    *,
    task_family: str | None = None,
    strategy_version: str | None = None,
    plan_status: str | None = None,
    outcome: str | None = None,
    disagreements_only: bool = False,
    limit: int = 50,
) -> list[dict[str, Any]]:
    with store._connect() as conn:
        return _query_comparisons(
            conn,
            task_family=task_family,
            strategy_version=strategy_version,
            plan_status=plan_status,
            outcome=outcome,
            disagreements_only=disagreements_only,
            limit=limit,
        )


def comparison_report(
    store: MaoStore,
    *,
    task_family: str | None = None,
    strategy_version: str | None = None,
    plan_status: str | None = None,
    outcome: str | None = None,
    window_days: int | None = None,
    as_of: str | None = None,
) -> dict[str, Any]:
    """Summarize shadow recommendation hit rates, outcome breakdowns, and disagreements."""
    window_info: dict[str, Any] | None = None
    since_dt = as_of_dt = None
    if window_days is not None or as_of is not None:
        days = window_days if window_days is not None else 60
        since_dt, as_of_dt, since_iso, as_of_iso = _resolve_window(days, as_of)
        window_info = {"window_days": days, "as_of": as_of_iso, "since": since_iso}

    created_after = None
    created_before = None
    if since_dt is not None and as_of_dt is not None:
        # Pad by 1 day so index-friendly string bounds never drop offset-formatted rows;
        # exact timestamp filtering runs below via _in_range(_parse_ts(...)).
        from datetime import timedelta

        created_after = (since_dt - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        created_before = (as_of_dt + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")

    with store._connect() as conn:
        rows = _query_comparisons(
            conn,
            task_family=task_family,
            strategy_version=strategy_version,
            plan_status=plan_status,
            outcome=outcome,
            created_after=created_after,
            created_before=created_before,
        )

    if since_dt is not None and as_of_dt is not None:
        rows = [r for r in rows if _in_range(_parse_ts(r["created_at"]), since_dt, as_of_dt)]

    total = len(rows)
    hits = sum(1 for r in rows if r["exact_match"])
    unit_hits = sum(1 for r in rows if r["unit_match"])
    disagreements = [r for r in rows if not r["exact_match"]]

    by_status: dict[str, dict[str, Any]] = {}
    for st in PLAN_STATUSES:
        subset = [r for r in rows if r["plan_status"] == st]
        st_hits = sum(1 for r in subset if r["exact_match"])
        by_status[st] = {
            "total": len(subset),
            "hits": st_hits,
            "disagreements": len(subset) - st_hits,
            "hit_rate": (st_hits / len(subset)) if subset else None,
        }

    by_outcome: dict[str, dict[str, int]] = {"agreed": defaultdict(int), "disagreed": defaultdict(int)}
    role_totals: dict[str, int] = defaultdict(int)
    role_matches: dict[str, int] = defaultdict(int)
    for r in rows:
        group_key = "agreed" if r["exact_match"] else "disagreed"
        label = r["outcome"] or "pending"
        by_outcome[group_key][label] += 1
        rec_roles = r["recommended_roles"]
        act_roles = r["actual_roles"]
        for role in sorted(set(rec_roles) | set(act_roles)):
            role_totals[role] += 1
            if rec_roles.get(role) == act_roles.get(role):
                role_matches[role] += 1

    by_role = {
        role: {
            "total": role_totals[role],
            "matches": role_matches[role],
            "match_rate": (role_matches[role] / role_totals[role]) if role_totals[role] else None,
        }
        for role in sorted(role_totals)
    }

    filters = {
        k: v
        for k, v in (
            ("task_family", task_family),
            ("strategy_version", strategy_version),
            ("plan_status", plan_status),
            ("outcome", outcome),
        )
        if v is not None
    }
    return {
        "window": window_info,
        "filters": filters,
        "total": total,
        "hits": hits,
        "unit_hits": unit_hits,
        "disagreements_count": len(disagreements),
        "hit_rate": (hits / total) if total else None,
        "unit_hit_rate": (unit_hits / total) if total else None,
        "by_plan_status": by_status,
        "by_outcome": {k: dict(sorted(v.items())) for k, v in by_outcome.items()},
        "by_role": by_role,
        "disagreements": [
            {
                "comparison_id": r["comparison_id"],
                "created_at": r["created_at"],
                "task_id": r["task_id"],
                "dispatch_id": r["dispatch_id"],
                "task_family": r["task_family"],
                "risk": r["risk"],
                "strategy_version": r["strategy_version"],
                "plan_status": r["plan_status"],
                "recommended_path": r["recommended_path"],
                "actual_path": r["actual_path"],
                "recommended_roles": r["recommended_roles"],
                "actual_roles": r["actual_roles"],
                "disagreement_reasons": r["disagreement_reasons"],
                "disagreement_roles": r["disagreement_roles"],
                "override_reason": r["override_reason"],
                "outcome": r["outcome"],
                "outcome_notes": r["outcome_notes"],
            }
            for r in disagreements
        ],
    }
