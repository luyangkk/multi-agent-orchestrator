from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from mao import registry
from mao.db import MaoStore
from mao.errors import ValidationError
from mao.orchestration.automation import run_workflow, validate_policy
from mao.orchestration.benchmark import _audit_subject, _blind_report
from mao.orchestration.planning import create_plan, revise_plan, validate_plan
from mao.orchestration.runtime import initial_snapshot
from mao.orchestration.schema import digest, example_contract
from mao.orchestration.templates import ROLES, instantiate, select_template, solo_eligible
from mao.worker import WorkerManager
from tests.test_selector import BUILD, JUDGE, REVIEW, add, empty


FIXTURE = Path(__file__).resolve().parent / "fixtures" / "autonomous_workflow.py"


class WorkflowSoloTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="mao-solo-workflow-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.store = MaoStore(self.root / "state")
        self.addCleanup(self._stop_workers)

        binary = self.root / "codex"
        binary.write_text(f"#!{sys.executable}\nimport runpy\nrunpy.run_path({str(FIXTURE)!r}, run_name='__main__')\n")
        binary.chmod(0o700)
        self.env = patch.dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ.get("PATH", ""))
        self.env.start()
        self.addCleanup(self.env.stop)

        data = empty()
        add(data, "worker-a", BUILD)
        add(data, "worker-b", BUILD)
        add(data, "reviewer", REVIEW)
        add(data, "judge", JUDGE)
        for profile in data["site"]["capability_profiles"]:
            profile["harness"] = "codex"
        for node in data["site"]["runtime_nodes"]:
            node["harness"] = "codex"
        for pool in data["site"]["quota_pools"].values():
            pool.update(max_lanes=2, per_wave_cap=64)
        data["site"]["quota_pools"]["control"] = {"max_lanes": 1, "per_wave_cap": 64, "scarcity": "low"}
        registry.import_site(self.store, data["site"])

        self.contract = example_contract()
        self.contract["scope"]["read_paths"] = [str(self.root)]
        self.contract["acceptance"] = [{"id": "digest", "description": "The summary must be the SHA-256 of TASK.md."}]
        self.policy = {
            "schema_version": 1,
            "contract_digest": digest(self.contract),
            "planner": {
                "command": [sys.executable, str(FIXTURE), "planner"],
                "pool_id": "control", "max_calls": 4, "timeout_sec": 10,
            },
            "verifier": {
                "command": [sys.executable, str(FIXTURE), "verifier"],
                "pool_id": "control", "max_calls": 32, "timeout_sec": 10,
                "principal_id": "independent-checker",
            },
            "routing": {
                "units": [item["id"] for item in data["site"]["agents"]],
                "inputs": {"measurements": data["measurements"], "evidence": data["evidence"]},
                "roles": {
                    role: {"dims": {REVIEW if role == "reviewer" else JUDGE if role == "adjudicator" else BUILD: 0.55}}
                    for role in ROLES
                },
            },
            "planning": {"mode": "adaptive", "allow_solo": True},
            "launch": {"max_parallel": 2, "max_steps": 120, "poll_interval": 0,
                       "timeout_sec": 15, "stall_timeout_sec": 10},
        }

    def _stop_workers(self) -> None:
        wm = WorkerManager(self.store)
        for worker in self.store.list_workers():
            if worker["status"] in ("starting", "running", "stalled") or worker["termination_pending"]:
                wm.stop_worker(worker["worker_id"], reason="Solo workflow test cleanup")

    def test_solo_eligibility_matrix_and_default_preserved(self) -> None:
        self.assertTrue(solo_eligible(self.contract))
        self.assertEqual(select_template(self.contract)[0], "direct")
        self.assertEqual(select_template(self.contract, allow_solo=True)[0], "solo")

        ineligible_mutations = [
            lambda c: c.update(risk="normal"),
            lambda c: c.update(risk="high"),
            lambda c: c["scope"].update(sensitivity="restricted"),
            lambda c: c["questions"].append({"id": "q1", "question": "Need approval?", "blocking": True}),
            lambda c: c["signals"].update(task_type="design"),
            lambda c: c["signals"].update(task_type="diagnosis"),
            lambda c: c["signals"].update(ambiguity="high"),
            lambda c: c["signals"].update(coupling="high"),
            lambda c: c["signals"].update(parallelizable=True),
            lambda c: c["signals"].update(verifiability="review"),
        ]
        for idx, mutate in enumerate(ineligible_mutations):
            with self.subTest(case=idx):
                bad = copy.deepcopy(self.contract)
                mutate(bad)
                self.assertFalse(solo_eligible(bad))
                self.assertNotEqual(select_template(bad, allow_solo=True)[0], "solo")
                with self.assertRaises(ValidationError):
                    create_plan(bad, {"template": "solo", "rationale": "Try solo", "nodes": instantiate("solo", bad)})

    def test_validate_solo_nodes_and_policy_rules(self) -> None:
        # Wrong role / deps / criteria / count rejected
        for kind in ("two_nodes", "wrong_role", "has_dep", "missing_criterion"):
            nodes = instantiate("solo", self.contract)
            if kind == "two_nodes":
                nodes.append(copy.deepcopy(nodes[0]))
                nodes[1]["id"] = "extra"
            elif kind == "wrong_role":
                nodes[0]["role"] = "reviewer"
            elif kind == "has_dep":
                nodes[0]["depends_on"] = ["other"]
            else:
                contract = copy.deepcopy(self.contract)
                contract["acceptance"].append({"id": "extra", "description": "Second criterion."})
                with self.assertRaises(ValidationError):
                    create_plan(contract, {"template": "solo", "rationale": "bad", "nodes": nodes})
                continue
            with self.subTest(kind=kind), self.assertRaises(ValidationError):
                create_plan(self.contract, {"template": "solo", "rationale": "bad", "nodes": nodes})

        # Fixed mode cannot set allow_solo; fixed solo requires eligible contract
        bad_policy = copy.deepcopy(self.policy)
        bad_policy["planning"] = {"mode": "fixed", "template": "direct", "allow_solo": True}
        with self.assertRaises(ValidationError):
            validate_policy(bad_policy, self.contract)

        bad_contract = copy.deepcopy(self.contract)
        bad_contract["risk"] = "high"
        bad_policy["planning"] = {"mode": "fixed", "template": "solo"}
        bad_policy["contract_digest"] = digest(bad_contract)
        with self.assertRaises(ValidationError):
            validate_policy(bad_policy, bad_contract)

    def test_revise_plan_one_way_escalation_from_solo(self) -> None:
        plan = create_plan(self.contract, allow_solo=True)
        self.assertEqual(plan["template"], "solo")
        self.assertEqual(validate_plan(plan), plan)

        # QUALITY failure cannot remain in solo
        snap_quality = initial_snapshot(plan)
        snap_quality["nodes"]["execute"] = {
            "status": "failed", "attempts": 1, "principal_id": "worker-a", "failure_class": "QUALITY",
        }
        retry_solo = {
            "template": "solo", "rationale": "Try solo again",
            "nodes": [{"id": "execute-2", "role": "worker", "instruction": "Retry solo.",
                       "depends_on": [], "acceptance_ids": ["digest"], "evidence_ids": []}],
        }
        with self.assertRaisesRegex(ValidationError, "escalate out of solo"):
            revise_plan(plan, retry_solo, snap_quality, "Quality failed")

        # Escalating to direct succeeds
        escalate_direct = {
            "template": "direct", "rationale": "Escalate after quality failure",
            "nodes": [
                {"id": "execute-2", "role": "worker", "instruction": "Repair.",
                 "depends_on": [], "acceptance_ids": ["digest"], "evidence_ids": []},
                {"id": "review-2", "role": "reviewer", "instruction": "Review.",
                 "depends_on": ["execute-2"], "acceptance_ids": ["digest"], "evidence_ids": []},
            ],
        }
        revised = revise_plan(plan, escalate_direct, snap_quality, "Escalate to direct")
        self.assertEqual(revised["template"], "direct")

        # INFRA / QUOTA runtime reroute may stay in solo
        for fc in ("INFRA", "QUOTA"):
            snap_rt = initial_snapshot(plan)
            snap_rt["nodes"]["execute"] = {
                "status": "failed", "attempts": 1, "principal_id": "worker-a", "failure_class": fc,
            }
            rerouted = revise_plan(plan, retry_solo, snap_rt, f"Reroute {fc}")
            self.assertEqual(rerouted["template"], "solo")

    def test_solo_end_to_end_one_worker_one_verifier_zero_planner_and_blind_audit(self) -> None:
        result = run_workflow(self.store.state_dir, self.contract, self.policy, self.root / "solo", execute=True)
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["command_calls"], {"planner": 0, "verifier": 1})
        self.assertEqual(len(self.store.list_dispatches(run_id=result["run_id"])), 1)
        managed = self.store.get_run(result["run_id"])["metadata"]["workflow_live_v1"]
        self.assertEqual(managed["plan"]["template"], "solo")

        # Resume is idempotent and does not invoke verifier again
        resumed = run_workflow(self.store.state_dir, self.contract, self.policy, self.root / "solo", execute=True)
        self.assertEqual(resumed["status"], "completed", resumed)
        self.assertEqual(resumed["command_calls"], {"planner": 0, "verifier": 1})

        # Blind report audit supports solo plan
        subject = _audit_subject(self.store, self.contract, result)
        blind = _blind_report(self.store, subject)
        self.assertEqual(blind["phase"], "benchmark_blind_report")
        self.assertTrue(blind["report"])

    def test_solo_quality_failure_escalates_via_planner(self) -> None:
        contract = copy.deepcopy(self.contract)
        contract["request"] += " reject-initial"
        policy = copy.deepcopy(self.policy)
        policy["planner"]["command"].append("escalate")
        policy["contract_digest"] = digest(contract)
        result = run_workflow(self.store.state_dir, contract, policy, self.root / "solo-fail", execute=True)
        self.assertEqual(result["status"], "needs_approval", result)
        self.assertEqual(result["command_calls"]["planner"], 1)
        approval = result["revision_approval"]
        plan = json.loads((Path(approval["directory"]) / "plan.json").read_text(encoding="utf-8"))
        self.assertNotEqual(plan["template"], "solo")


if __name__ == "__main__":
    unittest.main()
