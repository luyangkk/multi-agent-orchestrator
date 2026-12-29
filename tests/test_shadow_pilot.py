"""Exercise the real CLI index checker with a disposable worker and database."""
from contextlib import closing
import os
from unittest.mock import patch

from mao import capability, registry
from mao.db import MaoStore
from mao.errors import BlockedError
from mao.orchestration.automation import preview_workflow, run_workflow
from mao.orchestration.schema import digest
from mao.orchestration.shadow import report
from scripts import shadow_pilot as pilot
from tests.dispatch_fixtures import write_workflow_binary
from tests.test_general_routing import RoutingTest


class ShadowPilotTest(RoutingTest):
    def test_reference_lists_the_current_routing_commands(self):
        for group, commands in pilot.inventory().items():
            with self.subTest(group=group):
                self.assertEqual(commands["parser"], commands["index"])

    def test_verdict_is_bound_to_inventory_and_observed_result(self):
        groups = {"sample": {"parser": ["a", "b"], "index": ["b", "old"]}}
        path = self.root / "result.json"
        request = {"phase": "node", "subject_digest": "subject", "criteria": [pilot.CRITERION],
                   "contract": pilot.contract_for(groups), "result_file": str(path)}
        with patch.object(pilot, "inventory", return_value=groups):
            for answer, verdict in (("NONE", "fail"), ("sample/a,sample/b", "fail"), ("sample/a", "pass")):
                citations = [{"source": source, "observation": "2"} for source in ("index", "parser")]
                result = {"summary": answer, "blockers": [],
                          "criteria": [{"id": pilot.CRITERION, "evidence": citations}]}
                pilot.atomic_json(path, result)
                request["result_digest"] = digest(result)
                response = pilot.verify(request)
                self.assertEqual(response["criteria"][0]["verdict"], verdict)
                self.assertEqual(response["subject_digest"], "subject")
            groups["sample"]["parser"].append("new")
            self.assertEqual(pilot.verify(request)["criteria"][0]["verdict"], "unverified")
            groups["sample"]["parser"].pop()
            pilot.atomic_json(path, {"summary": "tampered"})
            self.assertEqual(pilot.verify(request)["criteria"][0]["verdict"], "unverified")
            for bad in ([], [citations[0]] * 2, [citations[0], {"source": "parser", "observation": "9"}]):
                result["criteria"][0]["evidence"] = bad
                pilot.atomic_json(path, result)
                request["result_digest"] = digest(result)
                self.assertEqual(pilot.verify(request)["criteria"][0]["verdict"], "fail")

    def test_cold_start_and_one_sealed_observation(self):
        write_workflow_binary(self.root / "codex")
        suite = capability.make_suite([], ["edit-05"], 1, 15, pinned=[("unit", "codex", "fixture", "low")])
        with patch.dict(os.environ, PATH=os.pathsep.join((str(self.root), os.defpath))):
            with closing(MaoStore(self.state)) as store:
                registry.import_site(store, pilot.site_for(suite))
            cold = self.root / "cold"
            pilot.prepare(self.state, None, cold)
            with closing(MaoStore.open_readonly(self.state)) as store:
                with self.assertRaises(BlockedError):
                    preview_workflow(pilot.read_json(cold / "contract.json"), pilot.read_json(cold / "policy.json"),
                                     pilot.read_json(cold / "snapshot.json"), store=store)
            local = pilot.preflight(self.state, refresh=True)
            info = local["agents"]["codex"]
            trial = {"tools": {"codex": info}, "suite": suite}
            stats = {pilot.DIM: {"n": 5, "s": 5}}
            evidence = {"evidence": {"unit": {"low": {"stats": stats}}}}
            with patch.object(capability, "export", return_value=evidence), \
                    patch.object(capability, "read_report", return_value=trial):
                directory = self.root / "prepared"
                pilot.prepare(self.state, self.root / "trial", directory)
            contract, policy, snapshot = [pilot.read_json(directory / (name + ".json"))
                                          for name in ("contract", "policy", "snapshot")]
            with closing(MaoStore.open_readonly(self.state)) as store:
                preview_workflow(contract, policy, snapshot, store=store)
                self.assertEqual(report(store)["runs"], 0)
                diagnosis = pilot.diagnose(store, contract, policy, snapshot)
                self.assertEqual(diagnosis["preview"]["status"], "feasible")
                self.assertIsNone(diagnosis["ranking_comparison"]["changed"])
                self.assertFalse(store.list_dispatches())
            policy["launch"]["poll_interval"] = 0
            session = self.root / "workflow"
            for _ in range(2):
                run = run_workflow(self.state, contract, policy, session, execute=True)
                self.assertEqual(run["status"], "completed", run)
                self.assertEqual(run["command_calls"], {"planner": 0, "verifier": 1})
            with closing(MaoStore.open_readonly(self.state)) as store:
                result = report(store, details=True)
                self.assertEqual(result["actual"]["outcomes"], {"verified": 1})
                self.assertEqual(result["actual"]["dispatches"], 1)
                self.assertEqual(result["runs"], 1)
