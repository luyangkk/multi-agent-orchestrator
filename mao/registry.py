"""Coordinator-side storage and snapshot assembly for offline planning."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import sqlite3

from mao.db import MaoStore
from mao.errors import ConflictError, NotFoundError
from mao.routing_data import (
    COLLECTION, effective_nodes, fields, identifier, require, validate_entity, validate_site,
)
from mao.selector import validate_evidence


_TABLES = {"profile": "capability_profiles", "node": "runtime_nodes", "unit": "routing_units"}


def _pool_config(pool: dict) -> dict:
    return {k: pool[k] for k in ("max_lanes", "per_wave_cap", "scarcity", "reserve_floor", "account_plan")
            if pool[k] is not None}


def _read_site(conn: sqlite3.Connection) -> dict:
    # _connect() doesn't issue BEGIN on reads. Take one consistent SQLite
    # snapshot for all declarations, active lanes and cumulative wave usage.
    if not conn.in_transaction:
        conn.execute("BEGIN")
    site = {}
    label = conn.execute("SELECT profile FROM routing_site").fetchone()
    if label:
        site["profile"] = label[0]
    for kind, table in _TABLES.items():
        site[COLLECTION[kind]] = [
            json.loads(row[0]) for row in conn.execute(f"SELECT content_json FROM {table} ORDER BY id")
        ]
    site["quota_pools"] = {
        row["pool_id"]: _pool_config(row)
        for row in conn.execute(MaoStore._POOL_QUERY + " ORDER BY p.pool_id")
    }
    return site


def export_site(store: MaoStore) -> dict:
    with store._connect() as conn:
        return _read_site(conn)


def _write(conn: sqlite3.Connection, kind: str, item: dict) -> None:
    key = item["id"]
    if kind == "pool":
        live = conn.execute(MaoStore._POOL_QUERY + " WHERE p.pool_id = ?", (key,)).fetchone()
        if live and item["max_lanes"] < live["active_units"]:
            raise ConflictError("Cannot reduce lanes below active usage")
        conn.execute(
            "INSERT INTO quota_pools (pool_id, max_lanes, per_wave_cap) VALUES (?, ?, ?) "
            "ON CONFLICT(pool_id) DO UPDATE SET max_lanes=excluded.max_lanes, per_wave_cap=excluded.per_wave_cap",
            (key, item["max_lanes"], item.get("per_wave_cap")),
        )
        conn.execute(
            "INSERT INTO pool_policies (pool_id, scarcity, reserve_floor, account_plan) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(pool_id) DO UPDATE SET scarcity=excluded.scarcity, "
            "reserve_floor=excluded.reserve_floor, account_plan=excluded.account_plan",
            (key, item.get("scarcity", "low"), item.get("reserve_floor", 0), item.get("account_plan")),
        )
        return
    content = json.dumps(item, sort_keys=True, allow_nan=False)
    if kind == "unit":
        conn.execute(
            "INSERT INTO routing_units (id, profile_id, node_id, pool_id, content_json) VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET profile_id=excluded.profile_id, node_id=excluded.node_id, "
            "pool_id=excluded.pool_id, content_json=excluded.content_json",
            (key, item["profile_id"], item["node_id"], item["pool_id"], content),
        )
    else:
        conn.execute(
            f"INSERT INTO {_TABLES[kind]} (id, content_json) VALUES (?, ?) "
            "ON CONFLICT(id) DO UPDATE SET content_json=excluded.content_json", (key, content),
        )


def import_site(store: MaoStore, site: dict) -> dict:
    """Atomic merge. Exact replays succeed, conflicting declarations require explicit updates."""
    incoming = validate_site(site)
    with store._connect(write=True) as conn:
        current = _read_site(conn)
        existing = validate_site(current)
        if "profile" in site:
            if current.get("profile", site["profile"]) != site["profile"]:
                raise ConflictError("Site profile already set")
            conn.execute("INSERT OR IGNORE INTO routing_site VALUES (1, ?)", (site["profile"],))
        for kind, items in incoming.items():
            for key, item in items.items():
                if key in existing[kind]:
                    if kind == "pool":
                        item = {"per_wave_cap": None, "account_plan": None, "scarcity": "low",
                                "reserve_floor": 0, **item}
                        item = {k: v for k, v in item.items() if v is not None}
                    if item != existing[kind][key]:
                        raise ConflictError(f"Different {kind} already exists. Use registry update",
                                            details={"id": key})
                else:
                    _write(conn, kind, item)
        return _read_site(conn)


def entity(store: MaoStore, action: str, kind: str, *, key: str | None = None,
           item: dict | None = None) -> dict:
    if action in ("create", "update"):
        validate_entity(kind, item)
        key = item["id"]
    elif action != "list":
        identifier(key)
    with store._connect(write=action not in ("list", "show")) as conn:
        items = validate_site(_read_site(conn))[kind]
        if action == "list":
            return {COLLECTION[kind]: list(items.values())}
        if action == "create":
            if key in items:
                raise ConflictError(f"{kind} already exists")
        elif key not in items:
            raise NotFoundError(f"Unknown {kind}")
        if action == "show":
            return items[key]
        try:
            if action == "delete":
                if kind == "pool":
                    conn.execute("DELETE FROM quota_pools WHERE pool_id = ?", (key,))
                else:
                    conn.execute(f"DELETE FROM {_TABLES[kind]} WHERE id = ?", (key,))
                return {"deleted": key}
            _write(conn, kind, item)
        except sqlite3.IntegrityError as exc:
            raise ConflictError("Check referenced entities, dependent units and reservation history") from exc
        # Revalidate existing bindings too, e.g. after changing a harness.
        return validate_site(_read_site(conn))[kind][key]


def snapshot(store: MaoStore, wave_id: str, preflights: dict, inputs: dict) -> dict:
    identifier(wave_id, "wave_id")
    fields(inputs, (), ("measurements", "evidence"))
    with store._connect() as conn:
        site = _read_site(conn)
        as_of = datetime.now(timezone.utc).isoformat()
        usage = {
            row["pool_id"]: {
                "active_units": row["active_units"], "cooldown_until": row["cooldown_until"],
                "wave_used": conn.execute(
                    "SELECT COALESCE(SUM(units), 0) FROM pool_reservations WHERE pool_id=? AND wave_id=?",
                    (row["pool_id"], wave_id),
                ).fetchone()[0],
            }
            for row in conn.execute(store._POOL_QUERY)
        }
        stale_rows = conn.execute(
            "SELECT unit_id, effort, dimension, suite_version, stale_reason, stale_since "
            "FROM probe_baselines WHERE stale = 1 "
            "ORDER BY unit_id, effort, dimension, suite_version"
        ).fetchall()
    index = validate_site(site)
    evidence = inputs.get("evidence", {})
    validate_evidence(index, evidence)
    stale_evidence: dict[str, dict[str, dict[str, object]]] = {}
    for srow in stale_rows:
        uid = srow["unit_id"]
        eff = srow["effort"]
        if uid not in index["unit"]:
            continue
        if eff not in index["unit"][uid].get("effort_tiers", ["default"]):
            continue
        dim = srow["dimension"]
        dim_map = stale_evidence.setdefault(uid, {}).setdefault(eff, {})
        if dim not in dim_map:
            dim_map[dim] = {
                "stale": True,
                "reason": srow["stale_reason"] or "probe_drift",
                "stale_since": srow["stale_since"],
                "suite_version": srow["suite_version"],
            }
    reports = {}
    for key, node in index["node"].items():
        host = preflights.get(node["host"], {})
        require(isinstance(host, dict) and isinstance(host.get("agents", {}), dict), "Invalid preflight data")
        report = host.get("agents", {}).get(node["harness"], {})
        require(isinstance(report, dict), "Invalid preflight agent")
        reports[key] = {k: report.get(k) for k in ("binary_found", "version", "headless_supported")}
    measurements = inputs.get("measurements", {})
    return {
        "site": site, "wave_id": wave_id, "as_of": as_of, "usage": usage, "reports": reports,
        "measurements": measurements, "effective_nodes": effective_nodes(index, reports, measurements),
        "evidence": evidence, "stale_evidence": stale_evidence,
    }
