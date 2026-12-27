"""Immutable acceptance contracts and coordinator-generated evidence."""

from __future__ import annotations

from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import time
from typing import Any

from mao.canonical import canonical_json as _canonical, sha256_digest as _digest
from mao.contract_runner import protected_state, relative_path, run_check, snapshot, validate_check
from mao.db import MaoStore
from mao.errors import ConflictError, NotFoundError, SafetyError, ValidationError
from mao.models import _coordinator_only, utc_now_iso, validate_safe_id


def _prepare(root: Path, state: Path, spec: Any) -> dict[str, Any]:
    if not isinstance(spec, dict) or spec.keys() - {
        "risk", "allow_review_debt", "protected_paths", "checks"
    }:
        raise ValidationError("Expected a contract object with only supported fields")
    risk = spec.get("risk", "high")
    debt = spec.get("allow_review_debt", False)
    if risk not in ("low", "medium", "high") or type(debt) is not bool:
        raise ValidationError("Specify low, medium or high risk and boolean allow_review_debt")
    if debt and risk != "low":
        raise ValidationError("Review debt is permitted only for low risk")
    checks = spec.get("checks")
    if not isinstance(checks, list) or not checks:
        raise ValidationError("checks must be a non-empty list")
    checks = [validate_check(item, root) for item in checks]
    paths = spec.get("protected_paths", [])
    if not isinstance(paths, list):
        raise ValidationError("protected_paths must be a list")
    paths = [relative_path(name) for name in paths]
    if "." in paths or len(set(paths)) != len(paths):
        raise ValidationError("Protected paths must name distinct regular files")
    if any((root / name).is_relative_to(state) for name in paths + [c["cwd"] for c in checks]):
        raise ValidationError("The state directory cannot be used for acceptance checks")
    protected = [protected_state(root, name) for name in paths]
    if any(p["sha256"] is None for p in protected):
        raise ValidationError("Protected files must be readable regular files without symlinks")
    # Validate the whole specification before executing even the first check.
    for check in checks:
        baseline = run_check(root, check)
        check.update(baseline=baseline, vacuous=baseline["status"] == "passed")
        if any(protected_state(root, p["path"])["sha256"] != p["sha256"] for p in protected):
            raise SafetyError("Protected files changed during baseline checks")
    return {
        "root": str(root), "risk": risk, "allow_review_debt": debt,
        "checks": checks, "protected_paths": protected, "created_at": utc_now_iso(),
    }


def _load_contract(conn: sqlite3.Connection, contract_id: str) -> dict[str, Any]:
    row = conn.execute("SELECT * FROM contracts WHERE contract_id = ?", (contract_id,)).fetchone()
    if row is None:
        raise NotFoundError(f"Contract not found: {contract_id}")
    try:
        data = json.loads(row["content_json"])
        data.update({key: row[key] for key in ("contract_id", "task_id", "dispatch_id", "supersedes")})
        if _digest(data) != row["contract_hash"]:
            raise SafetyError("Contract hash mismatch")
    except (ValueError, TypeError, AttributeError, RecursionError) as exc:
        raise SafetyError("Invalid sealed contract") from exc
    successor = conn.execute(
        "SELECT contract_id FROM contracts WHERE supersedes = ?", (contract_id,)
    ).fetchone()
    return dict(data, contract_hash=row["contract_hash"], superseded_by=successor[0] if successor else None)


def _latest(conn: sqlite3.Connection, contract: dict) -> tuple[dict | None, dict | None]:
    row = conn.execute(
        "SELECT * FROM contract_evidence WHERE contract_id = ? ORDER BY evidence_id DESC LIMIT 1",
        (contract["contract_id"],),
    ).fetchone()
    if row is None:
        return None, None
    try:
        evidence = json.loads(row["evidence_json"])
        tree = json.loads(row["tree_json"])
        if (evidence["contract_hash"] != contract["contract_hash"]
                or evidence["contract_id"] != contract["contract_id"]
                or _digest(evidence) != row["evidence_hash"]
                or evidence["tree_hash"] != (_digest(tree) if tree is not None else None)):
            raise SafetyError("Evidence hash mismatch")
    except (KeyError, ValueError, TypeError, RecursionError) as exc:
        raise SafetyError("Invalid sealed evidence") from exc
    return dict(evidence, evidence_hash=row["evidence_hash"]), tree


def _binding(store: MaoStore, task_id: str | None, dispatch_id: str | None) -> tuple[str, dict | None]:
    with store._connect() as conn:
        if dispatch_id is not None:
            row = store._get_dispatch_row(conn, dispatch_id)
            if task_id is not None and task_id != row["task_id"]:
                raise ValidationError("Dispatch belongs to a different task")
            return row["task_id"], {
                "started_at": row["started_at"] or row["created_at"], "ended_at": row["ended_at"]
            }
        if task_id is None:
            raise ValidationError("Provide --task or --dispatch")
        store._get_task_row(conn, task_id)
        return task_id, None


def create_contract(
    store: MaoStore, root: str, spec: dict, *, task_id: str | None = None,
    dispatch_id: str | None = None, contract_id: str | None = None, supersedes: str | None = None,
) -> dict[str, Any]:
    _coordinator_only()
    task_id, _ = _binding(store, task_id, dispatch_id)
    if contract_id is None:
        contract_id = "contract-" + secrets.token_hex(8)
    contract_id = validate_safe_id(contract_id, "contract_id")
    with store._connect() as conn:
        if conn.execute("SELECT 1 FROM contracts WHERE contract_id = ?", (contract_id,)).fetchone():
            raise ConflictError("Contract already exists")
        if supersedes is not None:
            previous = _load_contract(conn, supersedes)
            if previous["task_id"] != task_id or previous["superseded_by"]:
                raise ConflictError("Supersede only the current version for this task")
    try:
        directory = Path(root).expanduser().resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        raise ValidationError("Invalid contract root") from exc
    if not root.strip() or not directory.is_dir():
        raise ValidationError("The contract root must be a directory")
    content = _prepare(directory, store.state_dir.resolve(), spec)
    sealed = dict(content, contract_id=contract_id, task_id=task_id,
                  dispatch_id=dispatch_id, supersedes=supersedes)
    digest = _digest(sealed)
    with store._connect(write=True) as conn:
        try:
            conn.execute(
                "INSERT INTO contracts "
                "(contract_id, task_id, dispatch_id, supersedes, content_json, contract_hash) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (contract_id, task_id, dispatch_id, supersedes, _canonical(content), digest),
            )
        except sqlite3.IntegrityError as exc:
            raise ConflictError("Contract already exists or has been superseded") from exc
    return dict(sealed, contract_hash=digest, superseded_by=None, evidence=None)


def show_contract(store: MaoStore, contract_id: str) -> dict[str, Any]:
    with store._connect() as conn:
        contract = _load_contract(conn, contract_id)
        evidence, _ = _latest(conn, contract)
        return dict(contract, evidence=evidence)


def list_contracts(store: MaoStore, task_id: str | None, dispatch_id: str | None) -> list[dict]:
    with store._connect() as conn:
        rows = conn.execute(
            "SELECT c.contract_id, c.contract_hash, c.task_id, c.dispatch_id, c.supersedes, "
            "json_extract(c.content_json, '$.risk') AS risk, "
            "json_extract(c.content_json, '$.created_at') AS created_at, "
            "s.contract_id AS superseded_by "
            "FROM contracts c "
            "LEFT JOIN contracts s ON s.supersedes = c.contract_id "
            "WHERE (? IS NULL OR c.task_id = ?) "
            "AND (? IS NULL OR c.dispatch_id = ?) ORDER BY c.rowid DESC",
            (task_id, task_id, dispatch_id, dispatch_id),
        ).fetchall()
        return [
            {
                "contract_id": r["contract_id"],
                "contract_hash": r["contract_hash"],
                "task_id": r["task_id"],
                "dispatch_id": r["dispatch_id"],
                "risk": r["risk"],
                "created_at": r["created_at"],
                "supersedes": r["supersedes"],
                "superseded_by": r["superseded_by"],
            }
            for r in rows
        ]


def _in_window(mtime_ns: int | None, window: dict | None) -> bool:
    if mtime_ns is None or window is None or mtime_ns > time.time_ns():
        return False
    try:
        start = datetime.fromisoformat(window["started_at"].replace("Z", "+00:00"))
        if "." not in window["started_at"]:
            # Legacy second-resolution starts leave that first second ambiguous.
            start += timedelta(seconds=1)
        end = window["ended_at"]
        timestamp = mtime_ns / 1_000_000_000
        return start.timestamp() <= timestamp and (
            not end or timestamp <= datetime.fromisoformat(end.replace("Z", "+00:00")).timestamp()
        )
    except (ValueError, OverflowError, OSError):
        return False


def _compare(root: Path, protected: list[dict], window: dict | None) -> list[dict]:
    comparisons = []
    for original in protected:
        current = protected_state(root, original["path"])
        changed = current["sha256"] != original["sha256"]
        comparisons.append(dict(
            current, expected_sha256=original["sha256"], changed=changed,
            attributable=changed and _in_window(current["mtime_ns"], window),
        ))
    return comparisons


def _snapshot(store: MaoStore, root: Path) -> dict | None:
    try:
        return snapshot(root, store.state_dir.resolve())
    except (OSError, RecursionError):
        return None


def _save(
    store: MaoStore, contract: dict, evidence: dict, tree: dict | None,
    failure_class: str | None = None,
) -> dict[str, Any]:
    """Publish evidence and its ledger signal together, without locking while running checks."""
    previous = contract["evidence"]
    evidence = dict(
        evidence, previous_evidence_hash=previous["evidence_hash"] if previous else None,
        tree_hash=_digest(tree) if tree is not None else None,
    )
    digest = _digest(evidence)
    with store._connect(write=True) as conn:
        current = _load_contract(conn, contract["contract_id"])
        latest, _ = _latest(conn, current)
        if (current["contract_hash"] != contract["contract_hash"]
                or current["superseded_by"] != contract["superseded_by"] or previous != latest):
            raise ConflictError("Contract or evidence changed during evaluation")
        conn.execute(
            "INSERT INTO contract_evidence (contract_id, evidence_json, tree_json, evidence_hash) "
            "VALUES (?, ?, ?, ?)",
            (contract["contract_id"], _canonical(evidence), _canonical(tree), digest),
        )
        if failure_class:
            store._insert_failure_conn(
                conn, evidence["dispatch_id"], failure_class, "manual",
                f"contract {contract['contract_id']} evidence {digest}",
            )
    return dict(evidence, evidence_hash=digest)


def _judge(
    results: list[dict], comparisons: list[dict], reasons: list[str],
) -> tuple[str, str | None]:
    if any(p["attributable"] for p in comparisons):
        reasons.append("protected_path_violation")
        return "refuted", "CONTRACT_VIOLATION"
    if any(p["changed"] for p in comparisons):
        reasons.append("protected_path_changed")
    if reasons:
        # Untrusted tests or a moving tree cannot establish a quality failure.
        return "unverified", None
    if all(r["vacuous"] for r in results):
        reasons.append("all_checks_vacuous")
    failed = False
    for i, result in enumerate(results):
        status = result["status"]
        if result["baseline_status"] not in ("passed", "failed"):
            reasons.append(f"check_{i}_baseline_{result['baseline_status']}")
        elif status == "failed" and not result["vacuous"]:
            failed = True
        if status != "passed":
            reasons.append(f"check_{i}_{status}")
    if failed:
        return "refuted", "QUALITY"
    return ("unverified" if reasons else "verified"), None


def verify_contract(store: MaoStore, contract_id: str, dispatch_id: str | None = None) -> dict:
    _coordinator_only()
    contract = show_contract(store, contract_id)
    if contract["superseded_by"]:
        raise ConflictError("Cannot verify a superseded contract")
    if contract["dispatch_id"] is not None:
        if dispatch_id is not None and contract["dispatch_id"] != dispatch_id:
            raise ValidationError("Cannot change a sealed dispatch binding")
        dispatch_id = contract["dispatch_id"]
    _, window = _binding(store, contract["task_id"], dispatch_id)
    root = Path(contract["root"])
    protected = contract["protected_paths"]
    before = _snapshot(store, root)
    comparisons = _compare(root, protected, window)
    reasons = []
    results = []
    for check in contract["checks"]:
        skip = any(p["changed"] for p in comparisons) or before is None
        result = run_check(root, check, skip=skip)
        results.append(dict(
            result, vacuous=check["vacuous"], baseline_status=check["baseline"]["status"],
        ))
        if not skip:
            # A change first seen during our own checks cannot be blamed on the author.
            comparisons = _compare(root, protected, None)
    tree = _snapshot(store, root)
    if before is None or tree is None:
        reasons.append("snapshot_error")
    elif before != tree:
        reasons.append("tree_changed_during_verification")
    verdict, failure_class = _judge(results, comparisons, reasons)
    evidence = {
        "contract_id": contract_id, "contract_hash": contract["contract_hash"],
        "task_id": contract["task_id"], "dispatch_id": dispatch_id, "dispatch_window": window,
        "verified_at": utc_now_iso(), "checks": results, "protected_paths": comparisons,
        "verdict": verdict, "reasons": reasons, "drift": None,
    }
    return _save(store, contract, evidence, tree, failure_class)


def recheck_contract(store: MaoStore, contract_id: str) -> dict:
    _coordinator_only()
    with store._connect() as conn:
        contract = _load_contract(conn, contract_id)
        previous, before = _latest(conn, contract)
    if not previous:
        raise ConflictError("Verify the contract before checking for drift")
    tree = _snapshot(store, Path(contract["root"]))
    if tree == before:
        return previous
    changed = None
    if before is not None and tree is not None:
        changed = sorted(name for name in before.keys() | tree.keys() if before.get(name) != tree.get(name))
    drift = {
        "detected_at": utc_now_iso(), "changed_paths": changed,
        "previous_tree_hash": previous["tree_hash"], "previous_verdict": previous["verdict"],
    }
    reasons = ["tree_drift" if changed else "snapshot_error"]
    if previous["verdict"] == "refuted":
        reasons.extend(["previous_refuted", *previous["reasons"]])
    elif "previous_refuted" in previous["reasons"]:
        reasons.extend(previous["reasons"][previous["reasons"].index("previous_refuted"):])
    evidence = dict(
        previous, verdict="unverified", reasons=reasons, drift=drift,
        checks=[], protected_paths=[], checks_run=False,
        verification_evidence_hash=previous.get("verification_evidence_hash", previous["evidence_hash"]),
    )
    del evidence["evidence_hash"]
    return _save(store, dict(contract, evidence=previous), evidence, tree)
