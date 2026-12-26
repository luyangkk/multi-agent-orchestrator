"""Exercise effect settlement through coordinator commands and local providers."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timezone
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import json
import os
import secrets
import socket
from threading import Event, Thread
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from mao import effect_fixture, outcome
from mao.db import MaoStore, _EFFECT_EVENTS_TABLE_SQL
from mao.effect_providers import CommandExecutor, MockExecutor
from mao.effects import EffectBroker, EffectReadback, EffectService, audit_digest
from mao.errors import BlockedError, ConflictError, SafetyError, ValidationError
from tests.test_outcome import OutcomeFixture


class EffectTests(OutcomeFixture):
    def effect(self, effect_id="write", *, kind="mock", target="fixture", action="update", risk="low", **params):
        return {"id": effect_id, "kind": kind, "target": target, "action": action, "risk": risk, "params": params}

    def dispatch(self, *definitions, **spec):
        return self.attempt(self.spec(effects=list(definitions), **spec))

    def plan(self, dispatch, effect_id="write", key="effect:1", **kwargs):
        return self.store.record_effect_intent(dispatch["dispatch_id"], effect_id, key, **kwargs)

    def approve(self, intent, **kwargs):
        return self.store.resolve_gate(intent["intent"]["gate_id"], "approve", **kwargs)

    def test_active_worker_can_plan_an_effect_with_an_independent_gate(self):
        dispatch = self.dispatch(self.effect())
        key = dispatch["dispatch_id"]
        self.start(dispatch)
        with self.assertRaises(ConflictError):
            self.store.create_gate(self.b, "Change project direction?")
        flags = (key, "--effect", "write", "--idempotency-key", "effect:1")
        with patch.dict(os.environ, {"MAO_DISPATCH_ID": key, "MAO_LAUNCH_TOKEN": "wrong"}):
            self.cli("effect", "intent", *flags, code=2)
        service = EffectService(self.store)
        with patch.dict(os.environ, {"MAO_DISPATCH_ID": key, "MAO_LAUNCH_TOKEN": dispatch["launch_token"]}):
            intent = self.cli("effect", "intent", *flags)
            with self.assertRaises(SafetyError):
                self.approve(intent)
            with self.assertRaises(SafetyError):
                service.execute(key, "write", "effect:1")
        self.assertEqual(self.store.get_worker(key)["status"], "running")
        with self.assertRaisesRegex(BlockedError, "approval gate"):
            service.execute(key, "write", "effect:1")
        self.approve(intent)
        service.execute(key, "write", "effect:1")
        self.assertEqual(service.readback(key, "write", "effect:1", reconcile=True)["state"], "confirmed")

        other = self.attempt(self.spec(ref="other", effects=[self.effect()]), task_id=self.task("other"), work_id="other")
        self.plan(other, key="other:1")
        self.assertEqual(self.start(other)["status"], "running")

    def test_confirmed_compensation_allows_a_new_attempt_to_finish(self):
        forward = self.effect()
        undo = self.effect("undo", compensates="write")
        first = self.dispatch(forward, undo)
        key = first["dispatch_id"]
        service = EffectService(self.store)
        self.approve(self.plan(first))
        service.execute(key, "write", "effect:1")
        service.readback(key, "write", "effect:1", reconcile=True)
        self.approve(self.plan(first, "undo", "undo:1", compensates="write"))
        service.execute(key, "undo", "undo:1")
        service.readback(key, "undo", "undo:1", reconcile=True)
        self.settled_evidence(first)
        self.assert_blocked(BlockedError, lambda: self.finish(first), message="compensation")
        rejected = self.store.reject_dispatch(key, reason="compensated")
        self.assertEqual(rejected["effect_disposition"]["applied"], ["undo", "write"])
        prior_effects = self.store.list_effects(key)
        self.store.release_workspace("workspace", key, first["generation"])

        retry = self.dispatch(forward, undo)
        self.approve(self.plan(retry, key="effect:2"))
        second = retry["dispatch_id"]
        service.execute(second, "write", "effect:2")
        service.readback(second, "write", "effect:2", reconcile=True)
        self.settled_evidence(retry)
        self.assertEqual(self.finish(retry)["decision"], "accepted")
        self.assertEqual(self.store.list_effects(key), prior_effects)
        self.assertEqual(self.store.get_outcome(key)["effect_disposition"]["applied"], ["undo", "write"])

    def test_cli_readback_and_reconcile_are_separate_and_replay_is_single_call(self):
        definition = self.effect(args={"count": 1})
        dispatch = self.dispatch(definition)
        identifier = dispatch["dispatch_id"]
        flags = (identifier, "--effect", "write", "--idempotency-key", "write:fixture")
        digest = outcome.digest(definition["params"])
        intent = self.cli("effect", "intent", *flags, "--max-calls", "3", "--args-digest", digest)
        self.assertEqual(intent["intent"]["args_digest"], digest)
        self.assertEqual(intent["intent"]["spec_sha"], dispatch["spec_sha"])
        self.assertEqual(intent["intent"]["max_calls"], 3)
        self.assert_blocked(BlockedError, lambda: EffectService(self.store).execute(identifier, "write", "write:fixture"))
        self.approve(intent)
        self.settled_evidence(dispatch)
        result = self.cli("effect", "execute", *flags, "--args-digest", digest)
        self.assertEqual(result["state"], "in_flight")
        self.assertTrue(self.cli("effect", "execute", *flags)["replayed"])
        self.review(dispatch)
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="independent reconciliation")
        readback = self.cli("effect", "readback", *flags)
        self.assertEqual(readback["observation"]["payload"]["result"], "applied")
        self.assertEqual(readback["state"], "in_flight")
        reconciled = self.cli("effect", "reconcile", *flags)
        self.assertEqual(reconciled["state"], "confirmed")
        self.assertEqual(reconciled["observation_id"], readback["observation"]["id"])
        self.assertEqual(self.cli("effect", "reconcile", *flags)["observation"], readback["observation"])
        events = self.cli("effect", "list", identifier)["effects"][0]["events"]
        self.assertEqual([event["event"]["call"] for event in events if "call" in event["event"]], [1])
        self.assertEqual(len(list((self.store.state_dir / "effect-mock").iterdir())), 1)
        self.review(dispatch)
        self.assertEqual(self.finish(dispatch)["decision"], "accepted")

    def test_stale_approval_changed_args_same_key_and_expired_replay(self):
        dispatch = self.dispatch(self.effect(args={"count": 1}))
        identifier = dispatch["dispatch_id"]
        old = self.plan(dispatch)
        self.approve(old)
        service = EffectService(self.store)
        changed = self.spec(effects=[self.effect(args={"count": 2})])
        new_digest = outcome.digest(changed["effects"][0]["params"])
        self.assert_blocked(ConflictError, lambda: self.plan(dispatch, args_digest=new_digest), message="arguments changed")
        self.assert_blocked(ConflictError, lambda: service.execute(identifier, "write", "effect:1", args_digest=new_digest))
        self.store.set_task_spec(self.b, changed)
        self.assert_blocked(ConflictError, lambda: service.execute(identifier, "write", "effect:1"), message="TaskSpec changed")
        self.store.reject_dispatch(identifier, reason="arguments revised")
        self.store.release_workspace("workspace", identifier, dispatch["generation"])
        retry = self.attempt(changed)
        self.assert_blocked(ConflictError, lambda: self.plan(retry), message="different binding")
        fresh = self.plan(retry, key="effect:2", expires_at="2030-01-01T00:00:00Z", args_digest=new_digest)
        self.assertNotEqual(old["intent"]["gate_id"], fresh["intent"]["gate_id"])
        self.assert_blocked(BlockedError, lambda: service.execute(retry["dispatch_id"], "write", "effect:2"))
        self.approve(fresh)

        class AfterExpiry(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime(2030, 1, 2, tzinfo=timezone.utc)

        with patch("mao.db.datetime", AfterExpiry):
            self.assert_blocked(
                BlockedError, lambda: service.execute(retry["dispatch_id"], "write", "effect:2"), message="expired",
            )

    def test_compensation_has_a_distinct_intent_and_sending_gate(self):
        dispatch = self.dispatch(self.effect(), self.effect("undo", action="send", compensates="write"))
        identifier = dispatch["dispatch_id"]
        undo = (identifier, "--effect", "undo", "--idempotency-key", "undo:fixture")
        self.assert_blocked(BlockedError, lambda: self.plan(dispatch, "undo", "undo:fixture", compensates="write"))
        self.assert_blocked(ValidationError, lambda: self.plan(dispatch, "undo", "undo:fixture"))
        original = self.plan(dispatch)
        self.approve(original)
        service = EffectService(self.store)
        service.execute(identifier, "write", "effect:1")
        service.readback(identifier, "write", "effect:1", reconcile=True)
        compensation = self.cli("effect", "compensate", *undo, "--compensates", "write")
        self.assertNotEqual(compensation["intent"]["gate_id"], original["intent"]["gate_id"])
        self.assert_blocked(BlockedError, lambda: service.execute(identifier, "undo", "undo:fixture"), message="approval gate")
        self.assertEqual(self.approve(compensation)["gate"]["category"], "sending")
        self.cli("effect", "execute", *undo)
        self.assertEqual(self.cli("effect", "reconcile", *undo)["state"], "confirmed")
        self.settled_evidence(dispatch)
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="compensation")
        self.assertEqual(self.declare(dispatch, "partial")["effect_disposition"]["applied"], ["undo", "write"])

    def test_partial_reject_reports_all_dispositions_and_retries_only_unapplied(self):
        dispatch = self.dispatch(self.effect("first"), self.effect("remaining", response="reject"), partial_policy="retry")
        identifier = dispatch["dispatch_id"]

        class InterruptBeforeResult(MockExecutor):
            def execute(self, request):
                raise KeyboardInterrupt

        service = EffectService(self.store)
        pending = EffectService(self.store, EffectBroker({"mock": InterruptBeforeResult(self.root / "empty")}))
        self.approve(self.plan(dispatch, "first", "first:1"))
        self.approve(self.plan(dispatch, "remaining", "remaining:1"))
        service.execute(identifier, "first", "first:1")
        service.readback(identifier, "first", "first:1", reconcile=True)
        with self.assertRaises(KeyboardInterrupt):
            pending.execute(identifier, "remaining", "remaining:1")
        self.settled_evidence(dispatch, completion="partial")
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="partial")
        rejected = self.store.reject_dispatch(identifier, reason="remaining needs reconciliation")
        self.assertEqual(rejected["effect_disposition"], {"applied": ["first"], "not_applied": [], "unknown": ["remaining"]})
        def release():
            return self.store.release_workspace("workspace", identifier, dispatch["generation"])

        self.assert_blocked(BlockedError, release, message="Reconcile")
        unresolved = pending.readback(identifier, "remaining", "remaining:1", reconcile=True)
        self.assertEqual(unresolved["state"], "unknown")
        self.assert_blocked(BlockedError, release)

        class NegativeReadback(InterruptBeforeResult):
            def readback(self, request, audit_id):
                return EffectReadback(request.idempotency_key, request.intent_sha, "not_applied")

        reader = EffectService(self.store, EffectBroker({"mock": NegativeReadback(self.root / "empty")}))
        self.assertEqual(reader.readback(identifier, "remaining", "remaining:1", reconcile=True)["state"], "failed")
        current = self.store.get_outcome(identifier)["effect_disposition"]
        self.assertEqual(current, {"applied": ["first"], "not_applied": ["remaining"], "unknown": []})
        release()
        revised = self.spec(effects=[self.effect("first"), self.effect("remaining")], partial_policy="retry")
        retry = self.attempt(revised)
        self.assert_blocked(BlockedError, lambda: self.plan(retry, "first", "first:2"), message="already applied")
        self.approve(self.plan(retry, "remaining", "remaining:2"))
        retry_id = retry["dispatch_id"]
        service.execute(retry_id, "remaining", "remaining:2")
        service.readback(retry_id, "remaining", "remaining:2", reconcile=True)
        self.settled_evidence(retry)
        self.assertEqual(self.finish(retry)["unblocked_tasks"], [self.c])

    def test_unmediated_worker_report_cannot_finish_even_after_confirmed_managed_effect(self):
        dispatch = self.dispatch(self.effect(risk="high"), risk="high")
        identifier = dispatch["dispatch_id"]
        self.approve(self.plan(dispatch))
        service = EffectService(self.store)
        service.execute(identifier, "write", "effect:1")
        service.readback(identifier, "write", "effect:1", reconcile=True)
        self.settled_evidence(dispatch)
        with patch.dict(os.environ, {"MAO_DISPATCH_ID": identifier, "MAO_LAUNCH_TOKEN": dispatch["launch_token"]}):
            event = self.cli("effect", "event", identifier, "--effect", "write", "--state", "unmediated")
        self.assertEqual(event["state"], "unmediated")
        self.assertEqual(event["actor"], identifier)
        self.assertEqual(self.store.get_outcome(identifier)["effect_disposition"]["unknown"], ["$unmediated:write"])
        self.review(dispatch)
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="independent reconciliation")
        self.store.reject_dispatch(identifier, reason="direct write requires external investigation")
        claim = self.store.release_workspace("workspace", identifier, dispatch["generation"])
        self.assertEqual(claim["state"], "released")
        with self.assertRaisesRegex(BlockedError, "unknown disposition"):
            self.dispatch(self.effect(risk="high"), risk="high")

    def test_audit_digest_accepts_opaque_base64_and_path_ids(self):
        for identifier in ("+az/78==", "provider/record=="):
            self.assertEqual(audit_digest(identifier), outcome.digest(identifier))
        with self.assertRaises(ValidationError):
            audit_digest("line\nbreak")

    def test_parallel_call_and_lost_database_ack(self):
        dispatch = self.dispatch(self.effect())
        identifier = dispatch["dispatch_id"]
        self.approve(self.plan(dispatch))
        started, proceed = Event(), Event()

        class WaitingMock(MockExecutor):
            def execute(self, request):
                started.set()
                if not proceed.wait(10):
                    raise RuntimeError("test fixture did not resume")
                return super().execute(request)

        service = EffectService(self.store, EffectBroker({"mock": WaitingMock(self.root / "mock")}))
        with patch.object(self.store, "_note_effect_response", side_effect=RuntimeError("simulated database loss")):
            with ThreadPoolExecutor(1) as pool:
                invocation = pool.submit(service.execute, identifier, "write", "effect:1")
                try:
                    self.assertTrue(started.wait(10))
                    self.assertTrue(service.execute(identifier, "write", "effect:1")["replayed"])
                    with self.assertRaisesRegex(BlockedError, "already holds"):
                        service.readback(identifier, "write", "effect:1", reconcile=True)
                finally:
                    proceed.set()
                with self.assertRaisesRegex(RuntimeError, "database loss"):
                    invocation.result(timeout=10)
        self.assertEqual(service.execute(identifier, "write", "effect:1")["state"], "in_flight")
        self.assertEqual(service.readback(identifier, "write", "effect:1", reconcile=True)["state"], "confirmed")
        self.assertEqual(len(list((self.root / "mock").iterdir())), 1)

    def test_http_loopback_lost_response_audit_and_credential_reference(self):
        self.check_http_provider(loopback=True)

    def test_http_wire_fixture_lost_response_audit_and_credential_reference(self):
        self.check_http_provider(loopback=False)

    def check_http_provider(self, *, loopback):
        journal = self.root / "http-fixture"
        journal.mkdir()
        dummy = secrets.token_hex(16)
        traffic = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def authorized(self):
                return self.headers.get("Authorization") == "Bearer " + dummy

            def do_POST(self):
                if not self.authorized():
                    return self.send_error(401)
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                traffic.append(("POST", payload.pop("args")))
                effect_fixture.apply(journal, payload, "applied")
                self.connection.shutdown(socket.SHUT_RDWR)

            def do_GET(self):
                if not self.authorized():
                    return self.send_error(401)
                query = parse_qs(urlsplit(self.path).query)
                key = query["idempotency_key"][0]
                traffic.append(("GET", key))
                record = effect_fixture.read(journal, {"idempotency_key": key})
                if query.get("audit_id", [record["audit_id"]])[0] != record["audit_id"]:
                    return self.send_error(404)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(record).encode())

        class MemorySocket:
            def __init__(self, incoming=b""):
                self.incoming = incoming
                self.outgoing = BytesIO()

            def makefile(self, mode, *args):
                return BytesIO(self.incoming)

            def sendall(self, data):
                self.outgoing.write(data)

            def shutdown(self, how):
                pass

            def close(self):
                pass

        class ClientSocket(MemorySocket):
            def makefile(self, mode, *args):
                fixture = MemorySocket(self.outgoing.getvalue())
                Handler(fixture, ("127.0.0.1", 0), None)
                return BytesIO(fixture.outgoing.getvalue())

        class FixtureConnection(HTTPConnection):
            def connect(self):
                self.sock = ClientSocket()

        with ExitStack() as cleanup, patch.dict(os.environ, {"MAO_TEST_EFFECT_TOKEN": dummy}):
            if loopback:
                try:
                    server = cleanup.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Handler))
                except PermissionError as exc:
                    self.skipTest(f"Loopback sockets unavailable: {exc}")
                thread = Thread(target=server.serve_forever, daemon=True)
                thread.start()
                cleanup.callback(thread.join, 5)
                cleanup.callback(server.shutdown)
                port = server.server_port
            else:
                cleanup.enter_context(patch("mao.effect_providers.http.client.HTTPConnection", FixtureConnection))
                port = 8080
            ref = {"kind": "env", "name": "MAO_TEST_EFFECT_TOKEN"}
            definition = self.effect(kind="http", target=f"http://127.0.0.1:{port}/effect", credential_ref=ref,
                                     args={"count": 1})
            dispatch = self.dispatch(definition)
            identifier = dispatch["dispatch_id"]
            intent = self.plan(dispatch)
            self.assertEqual(intent["intent"]["credential_ref"], ref)
            self.approve(intent)
            service = EffectService(self.store)
            self.assertEqual(service.execute(identifier, "write", "effect:1")["state"], "unknown")
            self.assertTrue(service.execute(identifier, "write", "effect:1")["replayed"])
            audit = effect_fixture.read(journal, {"idempotency_key": "effect:1"})["audit_id"]
            self.assertEqual(service.readback(identifier, "write", "effect:1", audit_id="wrong", reconcile=True)["state"], "unknown")
            result = service.readback(identifier, "write", "effect:1", audit_id=audit, reconcile=True)
            self.assertEqual(result["state"], "confirmed")
            self.assertEqual(result["observation"]["payload"]["audit_id_digest"], outcome.digest(audit))
            with self.assertRaisesRegex(ConflictError, "Audit ID"):
                service.readback(identifier, "write", "effect:1", audit_id="wrong", reconcile=True)
        self.assertEqual(traffic, [("POST", {"count": 1}), ("GET", "effect:1"), ("GET", "effect:1")])
        for path in [self.store.db_path, *journal.iterdir()]:
            self.assertNotIn(dummy.encode(), path.read_bytes())
        self.assertNotIn(dummy, json.dumps(result))

    def test_http_boundary_argv_allowlist_and_gate_categories(self):
        for definition in (
            self.effect(kind="http", target="http://localhost:80/effect"),
            self.effect(kind="http", target="http://192.0.2.1:80/effect"),
            self.effect(kind="http", target="http://127.0.0.1:80/effect?x=y"),
            self.effect(kind="command", argv=["/bin/sh", "-c", "exit 0"]),
            self.effect(kind="http", target="http://127.0.0.1:80/effect", credential_ref={"kind": "file", "name": "relative"}),
        ):
            with self.subTest(definition=definition), self.assertRaises(ValidationError):
                outcome.canonical_task_spec(self.spec(effects=[definition]))
        dispatch = self.dispatch(self.effect("charge", action="charge"), self.effect("purge", action="purge"))
        spend = self.plan(dispatch, "charge", "effect:charge")
        delete = self.plan(dispatch, "purge", "effect:purge")
        self.assertEqual(self.approve(spend)["gate"]["category"], "spending")
        self.assertEqual(self.approve(delete)["gate"]["category"], "deleting")

    def test_command_executes_only_inside_verified_sandbox(self):
        dispatch = self.dispatch(self.effect(kind="command", argv=["mao-effect-fixture", "apply"],
                                             readback_argv=["mao-effect-fixture", "readback"]))
        identifier = dispatch["dispatch_id"]
        self.approve(self.plan(dispatch))
        service = EffectService(self.store)
        request, _ = self.store.effect_request(identifier, "write", "effect:1")
        with patch("mao.effect_providers.os.access", return_value=False):
            self.assert_blocked(BlockedError, lambda: service.execute(identifier, "write", "effect:1"), message="bubblewrap")
        try:
            CommandExecutor(self.root / "command-probe").prepare(request)
        except BlockedError as exc:
            self.skipTest(str(exc))
        self.assertEqual(service.execute(identifier, "write", "effect:1")["state"], "in_flight")
        self.assertEqual(service.readback(identifier, "write", "effect:1", reconcile=True)["state"], "confirmed")
        self.assertEqual(len(list((self.store.state_dir / "effect-command").iterdir())), 1)

    def test_v14_effect_rows_survive_upgrade_without_becoming_confirmed(self):
        dispatch = self.dispatch(self.effect())
        identifier = dispatch["dispatch_id"]
        definition = self.effect()
        legacy_ddl = _EFFECT_EVENTS_TABLE_SQL.replace("'planned',", "").replace("'confirmed',", "").replace("'unmediated',", "")
        with self.store._connect(write=True) as conn:
            conn.execute("DROP TABLE effect_events")
            conn.execute(legacy_ddl)
            conn.execute("CREATE INDEX idx_effect_events_intent ON effect_events(dispatch_id, effect_id, id)")
            conn.execute("ALTER TABLE dispatches ADD COLUMN protocol TEXT NOT NULL DEFAULT 'outcome-v2'")
            conn.execute("PRAGMA user_version = 14")
            row = self.store._insert_effect_intent_conn(conn, identifier, "write", "legacy:1", definition)
            self.store._append_effect_event_conn(conn, row, "approved", "operator", {})
            self.store._append_effect_event_conn(conn, row, "in_flight", "executor", {}, observation_floor=0)
            self.store._append_effect_event_conn(conn, row, "succeeded", "executor", {})
        store = MaoStore(self.store.state_dir)
        self.assertEqual([event["state"] for event in store.list_effects(identifier)[0]["events"]],
                         ["approved", "in_flight", "succeeded"])
        self.assertEqual(self.declare(dispatch, "partial")["effect_disposition"]["unknown"], ["write"])
