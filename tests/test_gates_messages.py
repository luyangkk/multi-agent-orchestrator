"""Unit tests for decision gates, typed inbox messages/acks, receipts, and verification."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError, NotFoundError, ValidationError
from mao.models import MESSAGE_KINDS


class TestDecisionGates(unittest.TestCase):
    """Decision gate blocking, dispatch prevention, options validation, and multi-gate resolution."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-gates-")
        self.tmp_dir = Path(self._tmp.name)
        self.store = MaoStore(self.tmp_dir / "state")
        self.run = self.store.create_run(name="Gate Run", run_id="run-gate")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _brief(self, slug: str) -> str:
        p = self.tmp_dir / "tasks" / slug / "TASK.md"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(f"# {slug}\n", encoding="utf-8")
        return str(p)

    def test_gate_blocks_ready_task_and_resolves_to_ready(self) -> None:
        task = self.store.create_task(self.run["run_id"], "deploy", self._brief("deploy"), task_id="T1")
        self.assertEqual(task["status"], "ready")

        gate = self.store.create_gate(
            "T1",
            "Approve external email send?",
            options=["approve", "reject"],
            category="sending",
        )
        self.assertEqual(gate["status"], "open")
        self.assertEqual(gate["options"], ["approve", "reject"])

        blocked_task = self.store.get_task("T1")
        self.assertEqual(blocked_task["status"], "blocked")
        self.assertEqual(blocked_task["pre_block_status"], "ready")
        self.assertEqual(blocked_task["open_gate_ids"], [gate["gate_id"]])

        # Emitted an escalation message
        msgs = self.store.list_messages(run_id=self.run["run_id"], kinds=["escalation"])
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0]["task_id"], "T1")
        self.assertEqual(msgs[0]["payload"]["gate_id"], gate["gate_id"])
        self.assertEqual(msgs[0]["payload"]["options"], ["approve", "reject"])

        # Dispatch prevented while blocked
        with self.assertRaises(BlockedError):
            self.store.create_dispatch("T1")

        # Invalid option rejected when allow_custom=False
        with self.assertRaises(ValidationError):
            self.store.resolve_gate(gate["gate_id"], "maybe-later")

        # Valid option unblocks back to ready and emits info message
        res = self.store.resolve_gate(
            gate["gate_id"],
            "approve",
            resolved_by="human-lead",
            notes="Reviewed copy",
        )
        self.assertEqual(res["task_status"], "ready")
        self.assertEqual(res["gate"]["status"], "resolved")
        self.assertEqual(res["gate"]["resolution"], "approve")
        self.assertEqual(res["gate"]["resolved_by"], "human-lead")
        self.assertEqual(res["gate"]["resolution_notes"], "Reviewed copy")

        unblocked = self.store.get_task("T1")
        self.assertEqual(unblocked["status"], "ready")
        self.assertEqual(unblocked["open_gate_ids"], [])

        info_msgs = self.store.list_messages(run_id=self.run["run_id"], kinds=["info"])
        self.assertEqual(len(info_msgs), 1)
        self.assertEqual(info_msgs[0]["payload"]["gate_id"], gate["gate_id"])
        self.assertEqual(info_msgs[0]["payload"]["resolution"], "approve")
        self.assertEqual(info_msgs[0]["payload"]["task_status"], "ready")

        # Double resolution rejected
        with self.assertRaises(ConflictError):
            self.store.resolve_gate(gate["gate_id"], "approve")

        # Now dispatch succeeds
        disp = self.store.create_dispatch("T1")
        self.assertEqual(disp["task_id"], "T1")

    def test_gate_on_pending_task_restores_pending_or_ready_based_on_deps(self) -> None:
        self.store.create_task(self.run["run_id"], "up", self._brief("up"), task_id="UP")
        t_down = self.store.create_task(
            self.run["run_id"], "down", self._brief("down"), depends_on=["UP"], task_id="DOWN"
        )
        self.assertEqual(t_down["status"], "pending")

        gate = self.store.create_gate(
            "DOWN",
            "Choose provider",
            options=["aws", "gcp"],
            category="spending",
        )
        blocked_down = self.store.get_task("DOWN")
        self.assertEqual(blocked_down["status"], "blocked")
        self.assertEqual(blocked_down["pre_block_status"], "pending")
        esc_msgs = self.store.list_messages(run_id=self.run["run_id"], kinds=["escalation"])
        self.assertEqual(len(esc_msgs), 1)
        self.assertEqual(esc_msgs[0]["task_id"], "DOWN")
        self.assertEqual(esc_msgs[0]["payload"]["gate_id"], gate["gate_id"])
        with self.assertRaises(BlockedError):
            self.store.create_dispatch("DOWN")

        # Custom resolution works only with allow_custom=True
        with self.assertRaises(ValidationError):
            self.store.resolve_gate(gate["gate_id"], "local-gpu")
        res = self.store.resolve_gate(gate["gate_id"], "local-gpu", allow_custom=True)
        # Upstream UP is still unfinished, so DOWN returns to pending (not ready)
        self.assertEqual(res["task_status"], "pending")
        self.assertEqual(self.store.get_task("DOWN")["status"], "pending")
        info_msgs = self.store.list_messages(run_id=self.run["run_id"], kinds=["info"])
        self.assertEqual(len(info_msgs), 1)
        self.assertEqual(info_msgs[0]["payload"]["task_status"], "pending")

        # Now open a gate on DOWN, complete UP while gated, then resolve -> goes straight to ready
        gate2 = self.store.create_gate("DOWN", "Confirm delete?", options=["yes", "no"], category="deleting")
        self.assertEqual(self.store.get_task("DOWN")["status"], "blocked")

        d_up = self.store.create_dispatch("UP")
        self.store.record_receipt(d_up["dispatch_id"], "succeeded", "UP complete")
        # Still blocked because gate2 is open
        self.assertEqual(self.store.get_task("DOWN")["status"], "blocked")

        res2 = self.store.resolve_gate(gate2["gate_id"], "yes")
        self.assertEqual(res2["task_status"], "ready")
        self.assertEqual(self.store.get_task("DOWN")["status"], "ready")

    def test_multi_gate_stays_blocked_until_all_resolved_and_completed_task_rejected(self) -> None:
        self.store.create_task(self.run["run_id"], "multi", self._brief("multi"), task_id="MULTI")
        g1 = self.store.create_gate("MULTI", "Gate 1?", options=["a", "b"])
        g2 = self.store.create_gate("MULTI", "Gate 2?", options=["x", "y"])

        t = self.store.get_task("MULTI")
        self.assertEqual(t["status"], "blocked")
        self.assertEqual(set(t["open_gate_ids"]), {g1["gate_id"], g2["gate_id"]})

        # Resolving only g1 keeps task blocked
        r1 = self.store.resolve_gate(g1["gate_id"], "a")
        self.assertEqual(r1["task_status"], "blocked")
        self.assertEqual(self.store.get_task("MULTI")["status"], "blocked")
        with self.assertRaises(BlockedError):
            self.store.create_dispatch("MULTI")

        # Resolving g2 unblocks task
        r2 = self.store.resolve_gate(g2["gate_id"], "x")
        self.assertEqual(r2["task_status"], "ready")
        self.assertEqual(self.store.get_task("MULTI")["status"], "ready")

        # Complete MULTI -> creating gate on completed task raises ConflictError
        disp = self.store.create_dispatch("MULTI")
        self.store.record_receipt(disp["dispatch_id"], "succeeded", "All done")
        with self.assertRaises(ConflictError):
            self.store.create_gate("MULTI", "Late gate?")


class TestMessagesAndInbox(unittest.TestCase):
    """All 5 message kinds, list filtering, check_inbox heartbeats, ack atomicity & idempotency."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-msgs-")
        self.tmp_dir = Path(self._tmp.name)
        self.store = MaoStore(self.tmp_dir / "state")
        self.run = self.store.create_run(name="Msg Run", run_id="run-msg")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_send_all_five_kinds_and_list_filtering(self) -> None:
        sent_by_kind: dict[str, dict] = {}
        for kind in MESSAGE_KINDS:
            msg = self.store.send_message(
                self.run["run_id"],
                kind,
                recipient="coordinator",
                sender="worker-1",
                subject=f"Subject {kind}",
                body=f"Body {kind}",
                payload={"kind_echo": kind},
            )
            self.assertEqual(msg["kind"], kind)
            self.assertEqual(msg["payload"], {"kind_echo": kind})
            self.assertIsNone(msg["acked_at"])
            sent_by_kind[kind] = msg

        # Also send to a different recipient
        other = self.store.send_message(
            self.run["run_id"],
            "question",
            recipient="reviewer",
            sender="coordinator",
            subject="Review?",
        )

        # list_messages filtering by recipient, kinds, unacked_only
        reviewer_msgs = self.store.list_messages(run_id=self.run["run_id"], recipient="reviewer")
        self.assertEqual([m["message_id"] for m in reviewer_msgs], [other["message_id"]])

        esc_q = self.store.list_messages(
            run_id=self.run["run_id"],
            recipient="coordinator",
            kinds=["escalation", "question"],
        )
        self.assertEqual(
            [m["kind"] for m in esc_q],
            ["escalation", "question"],
        )

        # Ack one message and check unacked_only
        self.store.ack_messages([sent_by_kind["info"]["message_id"]])
        unacked_coord = self.store.list_messages(
            run_id=self.run["run_id"],
            recipient="coordinator",
            unacked_only=True,
        )
        self.assertNotIn(sent_by_kind["info"]["message_id"], [m["message_id"] for m in unacked_coord])
        self.assertEqual(len(unacked_coord), 4)

    def test_check_inbox_heartbeat_filtering_persistence_ack_ids_and_auto_ack(self) -> None:
        m_done = self.store.send_message(self.run["run_id"], "worker_done", subject="Done")
        m_hb = self.store.send_message(self.run["run_id"], "heartbeat", subject="Still alive")
        m_esc = self.store.send_message(self.run["run_id"], "escalation", subject="Need input")

        # Default check_inbox excludes heartbeats
        res1 = self.store.check_inbox(run_id=self.run["run_id"])
        self.assertEqual(
            [m["message_id"] for m in res1["messages"]],
            [m_done["message_id"], m_esc["message_id"]],
        )
        self.assertEqual(res1["acked"], [])

        # Unacked messages persist across repeated check_inbox calls
        res2 = self.store.check_inbox(run_id=self.run["run_id"])
        self.assertEqual(
            [m["message_id"] for m in res2["messages"]],
            [m_done["message_id"], m_esc["message_id"]],
        )

        # include_heartbeats=True includes heartbeat alongside others
        res_inc = self.store.check_inbox(run_id=self.run["run_id"], include_heartbeats=True)
        self.assertEqual(
            [m["message_id"] for m in res_inc["messages"]],
            [m_done["message_id"], m_hb["message_id"], m_esc["message_id"]],
        )

        # Explicit types=['heartbeat'] returns only heartbeats
        res_hb_only = self.store.check_inbox(run_id=self.run["run_id"], types=["heartbeat"])
        self.assertEqual([m["message_id"] for m in res_hb_only["messages"]], [m_hb["message_id"]])

        # check_inbox(ack_ids=[...]) atomically acks prior IDs and returns remaining
        res_ack = self.store.check_inbox(
            run_id=self.run["run_id"],
            ack_ids=[m_done["message_id"]],
        )
        self.assertEqual([m["message_id"] for m in res_ack["acked"]], [m_done["message_id"]])
        self.assertIsNotNone(res_ack["acked"][0]["acked_at"])
        self.assertEqual([m["message_id"] for m in res_ack["messages"]], [m_esc["message_id"]])

        # auto_ack=True acks returned messages immediately
        res_auto = self.store.check_inbox(run_id=self.run["run_id"], auto_ack=True)
        self.assertEqual([m["message_id"] for m in res_auto["messages"]], [m_esc["message_id"]])
        self.assertIsNotNone(res_auto["messages"][0]["acked_at"])

        # Subsequent default check is empty (only unacked heartbeat remains)
        res_empty = self.store.check_inbox(run_id=self.run["run_id"])
        self.assertEqual(res_empty["messages"], [])

    def test_ack_messages_atomicity_and_idempotency(self) -> None:
        m1 = self.store.send_message(self.run["run_id"], "info", subject="One")
        m2 = self.store.send_message(self.run["run_id"], "info", subject="Two")

        # Missing ID in batch fails atomically — m1 MUST NOT be partially acked
        with self.assertRaises(NotFoundError):
            self.store.ack_messages([m1["message_id"], "msg-999999"])
        with self.assertRaises(NotFoundError):
            self.store.check_inbox(
                run_id=self.run["run_id"],
                ack_ids=[m1["message_id"], "msg-999999"],
            )

        still_unacked = self.store.list_messages(run_id=self.run["run_id"], unacked_only=True)
        self.assertEqual(
            [m["message_id"] for m in still_unacked],
            [m1["message_id"], m2["message_id"]],
        )

        # Valid ack succeeds
        acked_first = self.store.ack_messages([m1["message_id"]], acked_by="coord-a")
        self.assertEqual(len(acked_first), 1)
        first_ts = acked_first[0]["acked_at"]
        self.assertIsNotNone(first_ts)
        self.assertEqual(acked_first[0]["acked_by"], "coord-a")

        # Re-acking already-acked ID is idempotent and preserves original ack metadata
        acked_again = self.store.ack_messages([m1["message_id"]], acked_by="coord-b")
        self.assertEqual(len(acked_again), 1)
        self.assertEqual(acked_again[0]["acked_at"], first_ts)
        self.assertEqual(acked_again[0]["acked_by"], "coord-a")


class TestReceiptsAndVerification(unittest.TestCase):
    """Standardized receipt payload, worker_done event, exactly-once, stale rejection, and verification sync."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-receipts-")
        self.tmp_dir = Path(self._tmp.name)
        self.store = MaoStore(self.tmp_dir / "state")
        self.run = self.store.create_run(name="Receipt Run", run_id="run-rcpt")
        brief = self.tmp_dir / "tasks" / "work" / "TASK.md"
        brief.parent.mkdir(parents=True, exist_ok=True)
        brief.write_text("# Work\n", encoding="utf-8")
        self.task = self.store.create_task(
            self.run["run_id"], "work", str(brief), task_id="t-work"
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_verify_task_refused_without_receipt(self) -> None:
        # Before any dispatch
        with self.assertRaises(ValidationError):
            self.store.verify_task(self.task["task_id"], status="verified", notes="No proof")

        # After dispatch created but no receipt recorded
        self.store.create_dispatch(self.task["task_id"])
        with self.assertRaises(ValidationError):
            self.store.verify_task(self.task["task_id"], status="verified", notes="Still no receipt")

        # internal-only is permitted without receipt
        t_internal = self.store.verify_task(
            self.task["task_id"], status="internal-only", notes="Internal scratch"
        )
        self.assertEqual(t_internal["verification_status"], "internal-only")

    def test_receipt_payload_worker_done_exactly_once_and_stale_rejection(self) -> None:
        d1 = self.store.create_dispatch(self.task["task_id"])
        d2 = self.store.create_dispatch(self.task["task_id"], retry_of=d1["dispatch_id"])

        # Stale dispatch d1 cannot settle task
        with self.assertRaises(ConflictError):
            self.store.record_receipt(d1["dispatch_id"], "succeeded", "Stale attempt")

        res = self.store.record_receipt(
            d2["dispatch_id"],
            "succeeded",
            "Implemented feature X",
            files_changed=["src/x.py", "tests/test_x.py"],
            remaining_work="Add docs follow-up",
        )
        rcpt = res["receipt"]
        msg = res["message"]

        self.assertEqual(rcpt["dispatch_id"], d2["dispatch_id"])
        self.assertEqual(rcpt["outcome"], "succeeded")
        self.assertEqual(rcpt["summary"], "Implemented feature X")
        self.assertEqual(rcpt["files_changed"], ["src/x.py", "tests/test_x.py"])
        self.assertEqual(rcpt["remaining_work"], "Add docs follow-up")
        self.assertEqual(rcpt["verification_status"], "unverified")

        # Emitted worker_done message with standardized payload fields
        self.assertEqual(msg["kind"], "worker_done")
        self.assertEqual(msg["recipient"], "coordinator")
        self.assertEqual(msg["dispatch_id"], d2["dispatch_id"])
        payload = msg["payload"]
        self.assertEqual(payload["dispatch_id"], d2["dispatch_id"])
        self.assertEqual(payload["outcome"], "succeeded")
        self.assertEqual(payload["summary"], "Implemented feature X")
        self.assertEqual(payload["files_changed"], ["src/x.py", "tests/test_x.py"])
        self.assertEqual(payload["remaining_work"], "Add docs follow-up")

        # Exactly-once settlement per dispatch
        with self.assertRaises(ConflictError):
            self.store.record_receipt(d2["dispatch_id"], "succeeded", "Duplicate receipt")

    def test_verify_receipt_and_verify_task_stay_synchronized(self) -> None:
        disp = self.store.create_dispatch(self.task["task_id"])
        self.store.record_receipt(disp["dispatch_id"], "succeeded", "Built deliverable")

        # 1. verify_receipt -> updates both receipt and task
        r_ver = self.store.verify_receipt(
            disp["dispatch_id"], status="verified", notes="Checked against primary source"
        )
        self.assertEqual(r_ver["verification_status"], "verified")
        self.assertEqual(r_ver["verification_notes"], "Checked against primary source")
        self.assertIsNotNone(r_ver["verified_at"])

        t_after = self.store.get_task(self.task["task_id"])
        self.assertEqual(t_after["verification_status"], "verified")
        self.assertEqual(t_after["verification_notes"], "Checked against primary source")

        # 2. verify_task -> internal-only updates both task and receipt
        t_int = self.store.verify_task(
            self.task["task_id"], status="internal-only", notes="Draft only"
        )
        self.assertEqual(t_int["verification_status"], "internal-only")
        self.assertEqual(t_int["verification_notes"], "Draft only")
        r_int = self.store.get_receipt(disp["dispatch_id"])
        self.assertEqual(r_int["verification_status"], "internal-only")
        self.assertEqual(r_int["verification_notes"], "Draft only")
        self.assertIsNotNone(r_int["verified_at"])

        # 3. verify_task -> unverified clears verified_at and syncs both
        t_unv = self.store.verify_task(
            self.task["task_id"], status="unverified", notes="Needs re-check"
        )
        self.assertEqual(t_unv["verification_status"], "unverified")
        self.assertEqual(t_unv["verification_notes"], "Needs re-check")
        r_unv = self.store.get_receipt(disp["dispatch_id"])
        self.assertEqual(r_unv["verification_status"], "unverified")
        self.assertEqual(r_unv["verification_notes"], "Needs re-check")
        self.assertIsNone(r_unv["verified_at"])


if __name__ == "__main__":
    unittest.main()
