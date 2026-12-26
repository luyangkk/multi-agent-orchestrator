"""Registry lifecycle, effective permissions and additive upgrade fixtures."""

from __future__ import annotations

from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path
import sqlite3
from unittest import mock

from mao import registry
from mao.db import MaoStore, _SCHEMA_STATEMENTS
from mao.errors import ConflictError, MaoError, ValidationError
from mao.models import SCHEMA_VERSION
from mao.routing_data import effective_node, validate_site
from mao.selector import plan
from tests.dispatch_fixtures import archived_dispatch, archived_receipt
from tests.test_general_routing import RoutingTest
from tests.test_selector import BUILD, JUDGE, add, pair, requirement


EXAMPLE = Path(__file__).resolve().parents[1] / "profiles" / "site-config.example.json"


class RegistryTest(RoutingTest):
    def file(self, value, name="site.json"):
        path = self.root / name
        path.write_text(json.dumps(value))
        return str(path)

    def test_site_round_trip_conflict_rollback_and_replay_preserve_live_state(self):
        site = json.loads(EXAMPLE.read_text())
        args = ("--file", str(EXAMPLE))
        self.assertTrue(self.cli("registry", "validate", *args)["valid"])
        self.assertFalse(self.state.exists())
        self.assertEqual(self.cli("registry", "import", *args), site)
        store = MaoStore(self.state)
        store.reserve_pool("senior", "first")
        store.cooldown_pool("senior", 60)
        self.assertEqual(self.cli("registry", "import", *args), site)
        self.assertEqual(self.cli("registry", "export"), site)
        self.assertTrue(store.get_pool("senior")["cooldown_until"])
        self.assertEqual(store.get_pool("senior")["active_units"], 1)
        modified = deepcopy(site)
        modified["capability_profiles"].append(dict(site["capability_profiles"][0], id="new"))
        modified["agents"][0]["principal_id"] = "different"
        with self.assertRaises(ConflictError):
            registry.import_site(store, modified)
        self.assertEqual(registry.export_site(store), site)

    def test_registry_crud_and_reference_protection(self):
        site = pair()["site"]
        items = [
            ("profile", site["capability_profiles"][0], {"family": "new"}),
            ("node", site["runtime_nodes"][0], {"host": "elsewhere"}),
            ("pool", dict(site["quota_pools"]["a"], id="a", reserve_floor=0), {"max_lanes": 2}),
            ("unit", site["agents"][0], {"principal_id": "new"}),
        ]
        for kind, item, changes in items:
            self.assertEqual(self.cli("registry", "create", kind, "--file", self.file(item)), item)
            updated = dict(item, **changes)
            self.assertEqual(self.cli("registry", "update", kind, "--file", self.file(updated)), updated)
            self.assertEqual(self.cli("registry", "show", kind, "a"), updated)
            self.assertEqual(list(self.cli("registry", "list", kind).values()), [[updated]])
        self.cli("registry", "delete", "profile", "a", code=5)
        changed = dict(items[1][1], harness="incompatible")
        self.cli("registry", "update", "node", "--file", self.file(changed), code=2)
        self.assertEqual(self.cli("registry", "show", "node", "a")["host"], "elsewhere")
        for kind, _, _ in reversed(items):
            self.assertEqual(self.cli("registry", "delete", kind, "a"), {"deleted": "a"})
            self.cli("registry", "show", kind, "a", code=3)

    def test_structured_errors_for_invalid_values_and_secret_like_keys(self):
        for name, value in (("score", 5.1), ("confidence", True), ("timestamp", "today"),
                            ("timestamp", "2026-12-15T00:00:00"), ("source", "../bad")):
            site = pair()["site"]
            site["capability_profiles"][0]["priors"][BUILD][name] = value
            with self.assertRaises(ValidationError):
                validate_site(site)
        for key, value in (("headless_ok", 1), ("permission", "root"), ("sensitivity", "unknown"),
                           ("tools", {"files": "always"}), ("id", "invalid/path"),
                           ("tools", {"api_key": "placeholder"})):
            site = pair()["site"]
            site["runtime_nodes"][0][key] = value
            error = self.cli("registry", "validate", "--file", self.file(site), code=2)
            self.assertEqual(error["code"], "validation_error")
            self.assertNotIn("placeholder", str(error))
        site = pair()["site"]
        site["quota_pools"]["a"]["reserve_floor"] = 2
        self.cli("registry", "import", "--file", self.file(site), code=2)
        self.assertEqual(self.cli("registry", "list", "pool"), {"quota_pools": []})
        site["quota_pools"]["a"].update(reserve_floor=0, scarcity="ultra")
        with self.assertRaises(ValidationError):
            validate_site(site)
        bad = self.root / "bad.json"
        bad.write_text('{"x": 1, "x": 2}')
        self.cli("registry", "validate", "--file", str(bad), code=2)

    def test_ready_and_enforcement_are_intersections(self):
        data = pair()
        node = data["site"]["runtime_nodes"][0]
        measured, report = data["measurements"]["a"], data["reports"]["a"]
        self.assertTrue(effective_node(node, report, measured)["ready"])
        for changes in ({"binary_found": False}, {"version": None}, {"headless_supported": None},
                        {"headless_supported": False}):
            effective = effective_node(node, dict(report, **changes), measured)
            self.assertFalse(effective["ready"])
            self.assertEqual(effective["permission"], "none")
        self.assertFalse(effective_node(dict(node, headless_ok=False), report, measured)["ready"])
        for level in ("advisory", "denied"):
            for left, right in ((level, "enforced"), ("enforced", level)):
                node["tools"]["files"] = left
                measured["tools"]["files"] = right
                self.assertEqual(effective_node(node, report, measured)["tools"]["files"], level)
        self.assertEqual(effective_node(node, report, {})["tools"]["files"], "denied")
        self.assertEqual(effective_node(node, report, dict(measured, permission="read"))["permission"], "read")

    def test_preflight_version_accepts_bounded_suffixes_and_rejects_unsafe_input(self):
        data = pair()
        node, measured = data["site"]["runtime_nodes"][0], data["measurements"]["a"]
        report = data["reports"]["a"]
        for version in ("1.2.3-rc1", "1.2.3-beta.2", "1.2.3+build.7"):
            with self.subTest(version=version):
                effective = effective_node(node, dict(report, version=version), measured)
                self.assertEqual(effective["version"], version)
                self.assertTrue(effective["ready"])
        for version in ("1.2.3 PRIVATE_VERSION", "1.2.3-api-key", "../../secret",
                        "1.2.3-rc 1", "1.2.3-", "1.2.3-rc1\n", "1.2.3-" + "a" * 1000, 123):
            with self.subTest(version=version):
                with self.assertRaises(ValidationError):
                    effective_node(node, dict(report, version=version), measured)

    def test_snapshot_rejects_malformed_or_secret_like_evidence(self):
        data = pair()
        store = MaoStore(self.state)
        registry.import_site(store, data["site"])
        preflights = {"local": {"agents": {"example": {
            "binary_found": True, "version": "1.2.3", "headless_supported": True,
        }}}}
        inputs = {key: data[key] for key in ("measurements", "evidence")}
        snapshot = registry.snapshot(store, "wave", preflights, inputs)
        self.assertEqual(snapshot["evidence"], data["evidence"])

        malformed = deepcopy(inputs)
        malformed["evidence"]["unknown"] = {"default": {"stats": {}}}
        with self.assertRaisesRegex(ValidationError, "Unsupported field"):
            registry.snapshot(store, "wave", preflights, malformed)

        secret = deepcopy(inputs)
        secret["evidence"]["a"]["default"]["stats"][BUILD]["api_key"] = "sentinel"
        with self.assertRaisesRegex(ValidationError, "Secret-like") as caught:
            registry.snapshot(store, "wave", preflights, secret)
        self.assertNotIn("sentinel", str(caught.exception))

    def test_preflight_cli_to_registry_to_plan_no_reservation_or_forged_permissions(self):
        data = pair()
        for item in data["site"]["runtime_nodes"] + data["site"]["capability_profiles"]:
            item["harness"] = "codex"
        self.cli("registry", "import", "--file", self.file(data["site"]))
        with mock.patch("mao.preflight._probe", return_value={
            "path": "/example/codex", "version": "1.2.3", "headless_supported": True, "config_dir_present": False,
        }):
            report = self.cli("preflight", "--refresh")
        inputs = {k: data[k] for k in ("measurements", "evidence")}
        args = ("registry", "snapshot", "--wave-id", "test", "--inputs", self.file(inputs, "input.json"))
        self.assertFalse(self.cli(*args)["effective_nodes"]["a"]["ready"])
        args += ("--preflight", "local=" + self.file(report, "l0.json"))
        snap = self.cli(*args)
        self.assertEqual(snap["effective_nodes"]["a"]["version"], "1.2.3")
        self.assertEqual(plan(requirement(), "v1", snap)["status"], "planned")
        self.assertEqual(MaoStore(self.state).get_pool("a")["active_units"], 0)
        snap["measurements"]["a"]["tools"]["files"] = "advisory"
        with self.assertRaises(ValidationError):
            plan(requirement(), "v1", snap)
        del snap["effective_nodes"]
        self.assertEqual(plan(requirement(), "v1", snap)["status"], "frozen")
        store = MaoStore(self.state)
        store.reserve_pool("a", "old", wave_id="test")
        store.release_pool("a", "old")
        snap = self.cli(*args)
        self.assertEqual(snap["usage"]["a"]["wave_used"], 1)
        self.assertEqual(snap["usage"]["a"]["active_units"], 0)
        self.assertEqual(plan(requirement(), "v1", snap)["status"], "frozen")

    def test_reserve_floor_protected_in_planner_and_transaction(self):
        data = pair()
        add(data, "judge", JUDGE)
        pools = data["site"]["quota_pools"]
        pools["a"]["reserve_floor"] = 1
        pools["judge"]["reserve_floor"] = 1
        req = requirement()
        req["roles"]["adjudicator"] = {"dims": {JUDGE: .55}}
        req["named"] = {"author": "a"}
        frozen = plan(req, "v1", data)
        self.assertEqual(frozen["status"], "frozen")
        self.assertTrue(any("reserve_floor" in row["reasons"] for row in frozen["SKIP"]))
        self.assertFalse(frozen["overrides"])
        pools["a"]["reserve_floor"] = 0
        pick = plan(req, "v1", data)["PICK"]
        self.assertEqual([p["pool_id"] for p in pick["reservations"] if p["adjudication"]], ["judge"])
        self.cli("pool", "create", "--id", "judge", "--max-lanes", "1", "--per-wave-cap", "1",
                 "--scarcity", "high", "--reserve-floor", "1")
        args = ("pool", "reserve", "judge", "--plan-id", "plan")
        self.assertEqual(self.cli(*args, code=6)["details"]["reason"], "reserve_floor")
        self.assertFalse(self.cli(*args, "--adjudication")["replayed"])
        self.assertTrue(self.cli(*args, "--adjudication")["replayed"])
        self.cli("pool", "release", "judge", "--plan-id", "plan")
        self.cli("registry", "delete", "pool", "judge", code=5)
        error = self.cli("pool", "reserve", "judge", "--plan-id", "next", "--adjudication", code=6)
        self.assertEqual(error["details"]["reason"], "wave_cap")


class MigrationTest(RoutingTest):
    def setUp(self):
        super().setUp()
        store = MaoStore(self.state)
        store.create_run("legacy", run_id="run")
        task = store.create_task("run", "legacy", "TASK.md")
        archived_dispatch(store, task["task_id"], dispatch_id="existing")
        archived_receipt(store, "existing", "succeeded", "legacy receipt")
        store.create_pool("old", 2)
        store.reserve_pool("old", "plan")
        self.copy = self.root / "copy"
        self.copy.mkdir()
        self.db = self.copy / "state.db"
        with closing(sqlite3.connect(store.db_path)) as original, closing(sqlite3.connect(self.db)) as conn:
            original.backup(conn)
            conn.executescript("""
                DROP TABLE routing_units;
                DROP TABLE routing_site;
                DROP TABLE capability_profiles;
                DROP TABLE runtime_nodes;
                DROP TABLE pool_policies;
                PRAGMA user_version=8;
            """)
            self.rows = {name: conn.execute(f"SELECT * FROM {name}").fetchall()
                         for name, in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}

    def test_upgrade_v8_copy_preserves_rows_and_defaults(self):
        for _ in range(2):
            store = MaoStore(self.copy)
            pool = store.get_pool("old")
            self.assertEqual((pool["scarcity"], pool["reserve_floor"], pool["active_units"]), ("low", 0, 1))
            self.assertTrue(store.reserve_pool("old", "plan")["replayed"])
            with closing(sqlite3.connect(self.db)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
                self.assertFalse(conn.execute("PRAGMA foreign_key_check").fetchall())
                for name, rows in self.rows.items():
                    self.assertEqual(conn.execute(f"SELECT * FROM {name}").fetchall(), rows)

    def test_v9_rollback_on_incomplete_or_invalid_foreign_keys(self):
        partial = tuple(sql for sql in _SCHEMA_STATEMENTS if "CREATE TABLE IF NOT EXISTS routing_units" not in sql)
        with mock.patch("mao.db._SCHEMA_STATEMENTS", partial), self.assertRaises(MaoError):
            MaoStore(self.copy)
        info = MaoStore.inspect_upgrade_conflicts(self.copy)
        self.assertEqual(info["schema_version"], 8)
        self.assertEqual(len(info["missing_tables"]), 5)
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("UPDATE pool_reservations SET pool_id='unknown'")
            conn.commit()
        with self.assertRaises(MaoError):
            MaoStore(self.copy)
        with closing(sqlite3.connect(self.db)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 8)
            conn.execute("UPDATE pool_reservations SET pool_id='old'")
            conn.commit()
        self.state = self.copy
        self.assertEqual(self.cli("db", "recover-upgrade")["schema_version"], SCHEMA_VERSION)
