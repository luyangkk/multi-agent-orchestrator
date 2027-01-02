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
from mao.errors import BlockedError, ConflictError, ValidationError
from mao.orchestration.automation import Coordinator, run_workflow
from mao.orchestration.automation_io import MAX_JSON_BYTES, Journal, codex_log_usage, execute_json, read_json, session_lock
from mao.orchestration.schema import digest, example_contract
from mao.orchestration.templates import ROLES
from mao.worker import WorkerManager
from tests.dispatch_fixtures import AUTONOMOUS_WORKFLOW as FIXTURE, write_workflow_binary
from tests.test_selector import BUILD, REVIEW, JUDGE, add, empty


class AutomaticWorkflowTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="mao-auto-workflow-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.store = MaoStore(self.root / "state")
        self.addCleanup(self.stop_workers)
        write_workflow_binary(self.root / "codex")
        self.environment = patch.dict(os.environ, PATH=os.pathsep.join((str(self.root), os.defpath)))
        self.environment.start()
        self.addCleanup(self.environment.stop)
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
            "schema_version": 1, "contract_digest": digest(self.contract),
            "planner": {"command": [sys.executable, str(FIXTURE), "planner"], "pool_id": "control",
                        "max_calls": 4, "timeout_sec": 10},
            "verifier": {"command": [sys.executable, str(FIXTURE), "verifier"], "pool_id": "control",
                         "max_calls": 32, "timeout_sec": 10, "principal_id": "independent-checker"},
            "routing": {"units": [item["id"] for item in data["site"]["agents"]],
                        "inputs": {"measurements": data["measurements"], "evidence": data["evidence"]},
                        "roles": {role: {"dims": {REVIEW if role == "reviewer" else
                                                  JUDGE if role == "adjudicator" else BUILD: 0.55}}
                                  for role in ROLES}},
            "launch": {"max_parallel": 2, "max_steps": 120, "poll_interval": 0,
                       "timeout_sec": 15, "stall_timeout_sec": 10},
        }

    def stop_workers(self):
        manager = WorkerManager(self.store)
        for worker in self.store.list_workers():
            if worker["status"] in ("starting", "running", "stalled") or worker["termination_pending"]:
                manager.stop_worker(worker["worker_id"], reason="Automatic workflow validation cleanup")

    def run_auto(self):
        self.policy["contract_digest"] = digest(self.contract)
        return run_workflow(self.store.state_dir, self.contract, self.policy, self.root / "session", execute=True)

    def test_direct_end_to_end_without_planner_overhead(self):
        self.contract["request"] += " codex-usage-fixture"
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["command_calls"], {"planner": 0, "verifier": 3})
        self.assertEqual(len(self.store.list_dispatches()), 2)
        usage = {record["node_id"]: record for record in result["worker_usage"]}
        self.assertEqual(set(usage), {"execute", "review"})
        self.assertEqual({key: usage["execute"][key] for key in (
            "reported", "completed_turns", "input_tokens", "output_tokens", "cached_input_tokens",
        )}, {"reported": True, "completed_turns": 2, "input_tokens": 30, "output_tokens": 3,
             "cached_input_tokens": 2})
        self.assertGreater(usage["execute"]["brief_chars"], 0)
        self.assertFalse(usage["review"]["reported"])
        self.assertNotIn("input_tokens", usage["review"])
        before = copy.deepcopy(self.store.list_dispatches())
        with patch("mao.orchestration.automation.worker_usage", side_effect=AssertionError("Must not resample")):
            resumed = self.run_auto()
        self.assertEqual(resumed["status"], "completed", resumed)
        self.assertEqual(self.store.list_dispatches(), before)
        self.assertEqual(resumed["command_calls"], result["command_calls"])
        self.assertEqual(resumed["worker_usage"], result["worker_usage"])

    def test_codex_log_usage_is_bounded_and_does_not_guess_missing_counters(self):
        log = self.root / "codex.jsonl"
        zero = json.dumps({"type": "turn.completed", "usage": {"input_tokens": 0, "output_tokens": 0}})
        log.write_text(zero + "\n", encoding="utf-8")
        self.assertEqual(codex_log_usage(log), {"source": "codex_jsonl", "reported": True,
                                               "completed_turns": 1, "input_tokens": 0, "output_tokens": 0})
        for content in (
            zero + '\n{"type":"turn.completed"}\n',
            zero + '\n{"type":"turn.completed","usage":{"input_tokens":true,"output_tokens":0}}\n',
            zero + '\n{"type":"turn.failed"}\n',
            zero + '\n{"type":"turn.completed",\n',
            zero + '\n' + 'x' * MAX_JSON_BYTES,
        ):
            with self.subTest(size=len(content), prefix=content[:160]):
                log.write_text(content, encoding="utf-8")
                self.assertEqual(codex_log_usage(log), {"source": "codex_jsonl", "reported": False})
        alias = self.root / "linked.jsonl"
        alias.symlink_to(log)
        self.assertFalse(codex_log_usage(alias)["reported"])
        self.assertFalse(codex_log_usage(self.root / "missing.jsonl")["reported"])

    def test_agy_file_only_reports_get_guidance_before_the_first_tool(self):
        executable = self.root / "agy"
        executable.write_text(
            f"#!{sys.executable}\n"
            "import json, sys, runpy\n"
            "if '--version' in sys.argv: print('1.0.0')\n"
            "elif '--help' in sys.argv: print('-p --mode accept-edits --sandbox')\n"
            "else:\n"
            "    assert '--sandbox' in sys.argv and '--dangerously-skip-permissions' not in sys.argv\n"
            f"    runpy.run_path({str(FIXTURE)!r})\n"
            "    if sys.argv[1:3] == ['--output-format', 'json']:\n"
            "        print(json.dumps(dict(status='SUCCESS', conversation_id='example', usage=dict(\n"
            "            input_tokens=10, output_tokens=8, total_tokens=18, cache_read_tokens=30, thinking_tokens=6))))\n",
            encoding="utf-8",
        )
        executable.chmod(0o700)
        site = registry.export_site(self.store)
        for collection in ("capability_profiles", "runtime_nodes"):
            for entry in site[collection]:
                if entry["id"] == "worker-a":
                    entry["harness"] = "agy"
        for name, tools in (("file-only", ["files"]), ("with-shell", ["files", "shell"])):
            with self.subTest(scope=name):
                store = MaoStore(self.root / name / "state")
                self.addCleanup(store.close)
                registry.import_site(store, site)
                contract, policy = copy.deepcopy((self.contract, self.policy))
                contract["scope"]["tools"] = tools
                policy["planning"] = {"mode": "fixed", "template": "solo"}
                policy["routing"]["units"] = ["worker-a"]
                if name == "file-only":
                    policy["pricing"] = {
                        "currency": "USD", "as_of": "2027-01-01", "commands": {"verifier": 0},
                        "rates": [{"provider": "agy", "model": "worker-a", "input": 2, "output": 5, "cache_read": 1}],
                    }
                policy["contract_digest"] = digest(contract)
                report = run_workflow(store.state_dir, contract, policy, self.root / name / "session", execute=True)
                self.assertEqual(report["status"], "completed", report)
                worker, = store.list_workers()
                self.assertEqual(worker["adapter"], "agy")
                prefix = worker["prompt_prefix"]
                self.assertEqual(prefix.startswith("Use built-in file reading and editing tools only."), name == "file-only")
                self.assertEqual("Do not invoke shell commands." in prefix, name == "file-only")
                self.assertIn("each criterion uses", prefix)
                self.assertEqual(report["worker_usage"][0]["reported"], name == "file-only")
                if name == "file-only":
                    self.assertEqual(report["cost"]["estimated_total"], 0.00009)

    def test_all_collaborative_templates_complete(self):
        cases = {
            "parallel": {"parallelizable": True},
            "deliberation": {"task_type": "design"},
            "investigation": {"task_type": "diagnosis"},
            "improvement": {"verifiability": "review"},
        }
        for template, changes in cases.items():
            with self.subTest(template=template):
                contract = copy.deepcopy(self.contract)
                contract["signals"].update(changes)
                policy = copy.deepcopy(self.policy)
                if template == "improvement":
                    policy["planner"]["command"].append("improvement")
                policy["contract_digest"] = digest(contract)
                result = run_workflow(self.store.state_dir, contract, policy, self.root / template, execute=True)
                self.assertEqual(result["status"], "completed", result)
                managed = self.store.get_run(result["run_id"])["metadata"]["workflow_live_v1"]
                self.assertEqual(managed["plan"]["template"], template)
                self.assertEqual(result["command_calls"]["planner"], 1)

    def approve_test_ledgers(self):
        items = [{"id": f"ledger-{key}", "kind": "evidence", "status": "verified",
                  "source": f"file:///nonexistent/private-ledger-{key}",
                  "content": f"private-ledger-{key}: reported budget {budget}",
                  "priority": 100, "sensitivity": "internal"} for key, budget in (("a", 7), ("b", 9))]
        self.policy["source_evidence"] = {"items": items, "by_role": {"worker": ["ledger-a", "ledger-b"]}}
        self.policy["planner"]["command"].append("source-evidence")
        return items

    def test_approved_sources_reach_fixed_and_model_proposed_nodes_by_role(self):
        items = self.approve_test_ledgers()
        for fixed in (True, False):
            with self.subTest(fixed=fixed):
                contract, policy = copy.deepcopy(self.contract), copy.deepcopy(self.policy)
                if fixed:
                    policy["planning"] = {"mode": "fixed", "template": "direct"}
                    expected = {"execute": [*items], "review": []}
                    upstream = {"execute": set(), "review": {"artifact-execute"}}
                else:
                    contract["signals"]["parallelizable"] = True
                    policy["source_evidence"]["by_role"]["reviewer"] = ["ledger-a"]
                    expected = {"slice-a": items, "slice-b": items, "synthesize": [], "review": items[:1]}
                    upstream = {"slice-a": set(), "slice-b": set(),
                                "synthesize": {"artifact-slice-a", "artifact-slice-b"},
                                "review": {"artifact-slice-a", "artifact-slice-b", "artifact-synthesize"}}
                policy["contract_digest"] = digest(contract)
                directory = self.root / ("fixed" if fixed else "adaptive")
                result = run_workflow(self.store.state_dir, contract, policy, directory, execute=True)
                self.assertEqual(result["status"], "completed", result)
                self.assertEqual(result["command_calls"]["planner"], 0 if fixed else 1)
                for name, approved in expected.items():
                    context = read_json(directory / "initial" / "nodes" / name / "context.json")
                    included = {entry["id"]: entry for entry in context["manifest"]["included"]}
                    self.assertEqual(set(included), {item["id"] for item in approved} | upstream[name])
                    self.assertEqual(context["manifest"]["omitted"], [
                        entry for entry in context["manifest"]["omitted"] if entry["id"].startswith("artifact-")
                    ])
                    for item in items:
                        if item in approved:
                            self.assertIn(item["content"], context["brief"])
                            self.assertEqual(included[item["id"]]["digest"], digest(item))
                            self.assertEqual(included[item["id"]]["source"], item["source"])
                        else:
                            self.assertNotIn(item["content"], context["brief"])
                            self.assertNotIn(item["source"], context["brief"])

    def test_independent_rejection_replans_without_waiving_acceptance(self):
        self.contract["request"] += " reject-initial codex-usage-fixture"
        sources = self.approve_test_ledgers()
        pending = self.run_auto()
        self.assertEqual(pending["status"], "needs_approval", pending)
        self.assertEqual(pending["command_calls"]["planner"], 1)
        self.assertEqual(len(self.store.list_dispatches()), 1)
        original = sources[0]["content"]
        sources[0]["content"] += " changed"
        with self.assertRaisesRegex(ValidationError, "Automation policy, contract, state directory or output changed"):
            self.run_auto()
        sources[0]["content"] = original
        self.assertEqual(self.run_auto(), pending)
        approval = pending["revision_approval"]
        self.store.resolve_gate(approval["gate_id"], "approve")
        from mao.orchestration.live import load_bundle, observe_workflow, reconcile_workflow

        bundle = load_bundle(approval["directory"], lambda path: read_json(Path(path)))
        state = observe_workflow(self.store, pending["run_id"])
        with self.assertRaisesRegex(ValidationError, "approval of this exact proposal"):
            reconcile_workflow(self.store, pending["run_id"], bundle, approval["assignments"], "manual-bypass",
                               state["state_digest"])
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["command_calls"]["planner"], 1)
        managed = self.store.get_run(result["run_id"])["metadata"]["workflow_live_v1"]
        self.assertEqual(managed["plan"]["revision"], 2)
        self.assertEqual(managed["plan"]["contract"], self.contract)
        self.assertEqual(len(managed["plan"]["retired"]), 1)
        self.assertEqual(len(self.store.list_dispatches()), 3)
        repair = read_json(Path(approval["directory"]) / "nodes" / "execute-repair" / "context.json")
        self.assertEqual([entry["digest"] for entry in repair["manifest"]["included"]],
                         [digest(item) for item in sources])
        review = read_json(Path(approval["directory"]) / "nodes" / "review" / "context.json")
        self.assertEqual([entry["id"] for entry in review["manifest"]["included"]], ["artifact-execute-repair"])
        self.assertEqual(len(result["worker_usage"]), 3)
        (failed_usage,) = pending["worker_usage"]
        self.assertTrue(failed_usage["reported"])
        self.assertIn(failed_usage, result["worker_usage"])
        self.assertIn("rejected", [event["kind"] for event in result["events"]])
        self.assertIn("replanned", [event["kind"] for event in result["events"]])

    def test_source_catalog_policy_rejects_spoofed_or_unapproved_evidence(self):
        item = {"id": "ledger", "kind": "evidence", "status": "verified", "source": "fixture v1",
                "content": "synthetic original", "priority": 100, "sensitivity": "internal"}
        for items, mapping, error in (
            ([item], {"worker": ["missing"]}, "Unknown source evidence IDs"),
            ([{**item, "id": "artifact-execute"}], {}, "impersonate a settled artifact"),
            ([{**item, "kind": "artifact", "producer": "execute", "producer_digest": "0" * 64,
               "settlement_ref": "fake"}], {}, "impersonate a settled artifact"),
            ([{**item, "sensitivity": "restricted"}], {}, "exceeds the contract sensitivity"),
            ([item, item], {}, "Duplicate context item"),
            ([item], {"unknown-role": ["ledger"]}, "unknown-role"),
            ([{**item, "id": f"item-{n}"} for n in range(128)], {}, "no room for accepted workflow artifacts"),
        ):
            with self.subTest(error=error):
                self.policy["source_evidence"] = {"items": items, "by_role": mapping}
                with self.assertRaisesRegex(ValidationError, error):
                    self.run_auto()
                self.assertEqual(self.store.list_dispatches(), [])
                self.assertFalse((self.root / "session").exists())

    def test_invalid_source_proposals_never_dispatch_or_stage_an_approval(self):
        self.approve_test_ledgers()
        for replan in (False, True):
            for change, error in (("unapproved-source", "not approved for its role"),
                                  ("oversized-source-task", "required evidence exceeds the context budget")):
                with self.subTest(replan=replan, change=change):
                    contract, policy = copy.deepcopy(self.contract), copy.deepcopy(self.policy)
                    contract["budget"].update(context_chars=8000, reserved_output_chars=1000)
                    if replan:
                        contract["request"] += " reject-initial"
                    else:
                        contract["signals"]["parallelizable"] = True
                    policy["contract_digest"] = digest(contract)
                    policy["planner"]["command"].append(change)
                    before = len(self.store.list_dispatches())
                    directory = self.root / f"{replan}-{change}"
                    result = run_workflow(self.store.state_dir, contract, policy, directory, execute=True)
                    self.assertEqual(result["status"], "needs_attention", result)
                    self.assertIn(error, result["error"]["message"])
                    self.assertEqual(len(self.store.list_dispatches()) - before, int(replan))
                    self.assertNotIn("revision_approval", result)
                    self.assertFalse((directory / ("revision-2" if replan else "initial")).exists())

    def test_explicit_grant_and_contract_identity_required(self):
        with self.assertRaises(ValidationError):
            run_workflow(self.store.state_dir, self.contract, self.policy, self.root / "session", execute=False)
        self.assertEqual(self.store.list_dispatches(), [])
        self.policy["contract_digest"] = "0" * 64
        with self.assertRaises(ValidationError):
            run_workflow(self.store.state_dir, self.contract, self.policy, self.root / "session", execute=True)

    def test_rejected_revision_does_not_resume_or_dispatch(self):
        self.contract["request"] += " reject-initial"
        pending = self.run_auto()
        self.assertEqual(pending["status"], "needs_approval", pending)
        gate_id = pending["revision_approval"]["gate_id"]
        self.store.resolve_gate(gate_id, "reject")
        (failed,) = self.store.list_dispatches()
        with self.assertRaisesRegex(BlockedError, "approval must be applied"):
            self.store.create_dispatch(failed["task_id"])
        rejected = self.run_auto()
        self.assertEqual(rejected["status"], "revision_rejected", rejected)
        self.assertEqual(rejected["command_calls"], pending["command_calls"])
        self.assertEqual(self.run_auto(), rejected)
        self.assertEqual(len(self.store.list_dispatches()), 1)

    def test_revision_intent_survives_interruption_before_gate_publication(self):
        self.contract["request"] += " reject-initial"
        with patch("mao.orchestration.automation.stage_revision_approval", side_effect=RuntimeError("Interrupted")):
            with self.assertRaisesRegex(RuntimeError, "Interrupted"):
                self.run_auto()
        self.assertEqual(self.store.list_gates(), [])
        pending = self.run_auto()
        self.assertEqual(pending["status"], "needs_approval", pending)
        self.assertEqual(pending["command_calls"], {"planner": 1, "verifier": 1})
        self.assertEqual(len(self.store.list_gates()), 1)
        self.assertEqual(self.run_auto(), pending)

    def test_approval_is_not_reused_after_state_changes(self):
        self.contract["request"] += " reject-initial"
        pending = self.run_auto()
        self.assertEqual(pending["status"], "needs_approval", pending)
        self.store.resolve_gate(pending["revision_approval"]["gate_id"], "approve")
        (failed,) = self.store.list_dispatches()
        spec = self.store.get_task_spec(failed["task_id"])
        self.store.set_task_spec(failed["task_id"], spec["spec"], version=spec["version"] + 1)
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertIn("Live state changed", result["error"]["message"])
        self.assertEqual(result["command_calls"], pending["command_calls"])
        self.assertEqual(len(self.store.list_dispatches()), 1)

    def link_requirements(self):
        second = {"id": "evidence", "description": "Record how the digest was checked."}
        self.contract["acceptance"].append(second)
        self.contract["requirements"] = []
        for criterion in self.contract["acceptance"]:
            requirement_id = "request-" + criterion["id"]
            self.contract["requirements"].append({"id": requirement_id, "description": criterion["description"]})
            criterion["requirement_ids"] = [requirement_id]

    def test_linked_checks_settle_atomically_and_reuse_verifier_response(self):
        self.link_requirements()
        finish = MaoStore.finish_outcome_dispatch

        def interrupt_finish(store, *args, **kwargs):
            finish(store, *args, **kwargs)
            raise RuntimeError("Interrupted before acceptance transaction committed")

        with patch.object(MaoStore, "finish_outcome_dispatch", interrupt_finish):
            with self.assertRaisesRegex(RuntimeError, "acceptance transaction"):
                self.run_auto()
        (first,) = self.store.list_dispatches()
        self.assertEqual(self.store.get_outcome(first["dispatch_id"])["reviews"], [])
        self.assertNotEqual(first["status"], "completed")

        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(result["command_calls"], {"planner": 0, "verifier": 3})
        dispatches = self.store.list_dispatches()
        self.assertEqual(len(dispatches), 2)
        for dispatch in dispatches:
            frozen = self.store.get_task_spec(dispatch["task_id"], dispatch["spec_version"])
            self.assertEqual(frozen["spec_sha"], dispatch["spec_sha"])
            self.assertEqual({check["id"] for check in frozen["spec"]["checks"] if check["required"]},
                             {"review", "criterion-digest", "criterion-evidence"})
            evidence = self.store.get_outcome(dispatch["dispatch_id"])
            self.assertEqual(evidence["state"], "sealed")
            self.assertCountEqual([review["check_id"] for review in evidence["reviews"]],
                                  ["review", "criterion-digest", "criterion-evidence"])
            self.assertTrue(all(review["subject_digest"] == evidence["subject_digest"]
                                for review in evidence["reviews"]))
        self.assertEqual(self.run_auto()["command_calls"], result["command_calls"])

    def test_unverified_linked_criterion_prevents_automatic_settlement(self):
        self.link_requirements()
        self.policy["verifier"]["command"].append("unverified-evidence")
        self.policy["planning"] = {"mode": "fixed", "template": "direct"}
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(result["command_calls"], {"planner": 0, "verifier": 1})
        (dispatch,) = self.store.list_dispatches()
        evidence = self.store.get_outcome(dispatch["dispatch_id"])
        self.assertNotEqual(evidence["state"], "sealed")
        self.assertEqual(evidence["reviews"], [])
        self.assertTrue(any(event["kind"] == "rejected" for event in result["events"]))

    def test_blocking_questions_do_not_spend(self):
        self.contract["questions"] = [{"id": "scope", "question": "Which repository?", "blocking": True}]
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_clarification")
        self.assertEqual(self.store.list_dispatches(), [])

    def test_run_check_can_reject_after_all_nodes_pass(self):
        self.policy["verifier"]["command"].append("fail-run")
        result = self.run_auto()
        self.assertEqual(result["status"], "run_verification_failed", result)
        self.assertEqual((result["run_status"], result["final_acceptance"]), ("active", "fail"))
        self.store.complete_run(result["run_id"])
        from mao.orchestration.live import advance_workflow

        observed = advance_workflow(self.store, result["run_id"])
        self.assertEqual((observed["run_status"], observed["final_acceptance"]), ("completed", "fail"))
        self.assertEqual(observed["advice"]["actions"], [])
        closed = self.run_auto()
        self.assertEqual((closed["status"], closed["final_acceptance"]), ("closed", "fail"))

    def test_stale_verifier_is_not_a_worker_quality_failure(self):
        self.policy["verifier"]["command"].append("stale")
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(result["command_calls"]["planner"], 0)
        self.assertFalse(any(event["kind"] == "rejected" for event in result["events"]))
        self.assertEqual(self.store.get_task(self.store.list_dispatches()[0]["task_id"])["status"], "running")

    def test_model_proposal_cannot_bypass_validation(self):
        self.contract["signals"]["task_type"] = "design"
        self.policy["planner"]["command"].append("malformed")
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(self.store.list_dispatches(), [])

    def test_missing_routing_evidence_does_not_fall_back_to_unqualified_agent(self):
        self.policy["routing"]["inputs"]["evidence"] = {}
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(self.store.list_dispatches(), [])

    def test_budget_exhaustion_preserves_failed_attempt(self):
        self.contract["request"] += " reject-initial"
        self.contract["budget"]["max_replans"] = 0
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(len(self.store.list_dispatches()), 1)
        self.assertEqual(result["command_calls"]["planner"], 0)

    def test_artifact_drift_is_detected_on_resume(self):
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        task = self.store.list_tasks(result["run_id"])[0]
        Path(task["result_file"]).write_text('{"changed": true}')
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "needs_attention", resumed)
        self.assertIn("drift", resumed["error"]["message"])

    def test_final_verification_rejects_task_spec_drift_before_commit(self):
        original = Journal.save

        def change_after_verification(journal):
            original(journal)
            if journal.data.get("completion"):
                task = self.store.list_tasks(journal.data["run_id"])[0]
                current = self.store.get_task_spec(task["task_id"])
                self.store.set_task_spec(task["task_id"], current["spec"], version=current["version"] + 1)

        with patch.object(Journal, "save", change_after_verification):
            result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertIn("Run changed during final verification", result["error"]["message"])
        self.assertEqual(self.store.get_run(result["run_id"])["status"], "active")

        self.store.complete_run(result["run_id"])
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "needs_attention", resumed)
        self.assertIn("final independent verification", resumed["error"]["message"])

    def test_completed_transaction_can_resume_before_journal_event(self):
        original = Journal.event

        def crash_before_event(journal, kind, **values):
            if kind == "completed":
                raise RuntimeError("Interrupted after completion committed")
            return original(journal, kind, **values)

        with patch.object(Journal, "event", crash_before_event), self.assertRaisesRegex(RuntimeError, "completion"):
            self.run_auto()
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "completed", resumed)
        self.assertEqual(resumed["command_calls"], {"planner": 0, "verifier": 3})
        self.assertEqual(len(self.store.list_dispatches()), 2)

        task = self.store.list_tasks(resumed["run_id"])[0]
        current = self.store.get_task_spec(task["task_id"])
        self.store.set_task_spec(task["task_id"], current["spec"], version=current["version"] + 1)
        self.assertEqual(self.run_auto()["status"], "needs_attention")

    def test_changed_policy_cannot_resume_spending(self):
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        self.policy["launch"]["max_parallel"] = 1
        with self.assertRaises(ValidationError):
            self.run_auto()

    def test_exclusive_session_lock(self):
        directory = self.root / "session"
        with session_lock(directory), self.assertRaises(ConflictError):
            with session_lock(directory):
                self.fail("Second controller obtained the lock")

    def test_interrupted_command_is_not_replayed(self):
        directory = self.root / "journal"
        directory.mkdir()
        journal = Journal(directory, {"wave_id": "wave"})
        request = {"request": "bounded"}
        key = "planner-" + digest(request)
        journal.data["commands"][key] = {"purpose": "planner", "status": "started"}
        journal.save()
        with self.assertRaises(BlockedError):
            journal.command(self.store, "planner", self.policy["planner"], request)

    def test_json_gateway_rejects_timeout_and_duplicate_keys(self):
        with self.assertRaises(BlockedError):
            execute_json([sys.executable, "-c", "import time; time.sleep(3)"], {}, self.root, 1)
        with self.assertRaises(ValidationError):
            execute_json([sys.executable, "-c", """print('{"key":1,"key":2}')"""], {}, self.root, 2)

    def test_verifier_receipt_survives_crash_before_settlement(self):
        original = MaoStore.review_outcome
        interrupted = []

        def crash_once(store, *args, **kwargs):
            if not interrupted:
                interrupted.append(True)
                raise RuntimeError("Injected interruption before settlement")
            return original(store, *args, **kwargs)

        with patch.object(MaoStore, "review_outcome", crash_once), self.assertRaises(RuntimeError):
            self.run_auto()
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "completed", resumed)
        self.assertEqual(resumed["command_calls"], {"planner": 0, "verifier": 3})
        self.assertEqual(len(self.store.list_dispatches()), 2)

    def test_reconcile_commit_survives_crash_before_route_publication(self):
        from mao.orchestration.live import reconcile_workflow

        self.contract["request"] += " reject-initial"

        def crash_after_commit(*args, **kwargs):
            reconcile_workflow(*args, **kwargs)
            raise RuntimeError("Injected interruption after reconcile commit")

        pending = self.run_auto()
        self.assertEqual(pending["status"], "needs_approval", pending)
        self.store.resolve_gate(pending["revision_approval"]["gate_id"], "approve")
        with patch("mao.orchestration.automation.reconcile_workflow", crash_after_commit), self.assertRaises(RuntimeError):
            self.run_auto()
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "completed", resumed)
        self.assertEqual(resumed["command_calls"]["planner"], 1)
        self.assertEqual(len(self.store.list_dispatches()), 3)

    def test_launch_journal_written_before_registration_commit_can_replay(self):
        original = Journal.save

        def crash_after_intent(journal):
            original(journal)
            if journal.data["workers"]:
                raise RuntimeError("Interrupted before worker registration committed")

        with patch.object(Journal, "save", crash_after_intent), self.assertRaisesRegex(RuntimeError, "registration"):
            self.run_auto()
        journal = read_json(self.root / "session" / "session.json")
        dispatch_id, claim = next(iter(journal["workers"].items()))
        self.assertEqual(self.store.list_dispatches(), [])
        self.assertEqual(self.store.get_pool(claim["pool_id"])["active_units"], 0)
        with self.store._connect() as conn:
            self.assertIsNone(conn.execute("SELECT 1 FROM pool_reservations WHERE plan_id = ?",
                                           (claim["reservation"],)).fetchone())

        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "completed", resumed)
        self.assertEqual(len(self.store.list_dispatches()), 2)
        self.assertEqual(self.store.get_dispatch(dispatch_id)["attempt"], 1)
        with self.store._connect() as conn:
            rows = conn.execute("SELECT released_at FROM pool_reservations WHERE plan_id = ?",
                                (claim["reservation"],)).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertIsNotNone(rows[0]["released_at"])
        self.assertEqual(self.store.get_pool(claim["pool_id"])["active_units"], 0)

    def test_rejected_reservation_rolls_back_worker_registration(self):
        with patch.object(MaoStore, "reserve_pool", side_effect=BlockedError("quota changed during launch")):
            result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertIn("quota changed", result["error"]["message"])
        self.assertEqual(self.store.list_dispatches(), [])
        self.assertEqual(read_json(Path(result["session"]))["workers"], {})

    def test_poll_limit_does_not_duplicate_active_workers(self):
        self.policy["launch"]["max_steps"] = 1
        first = self.run_auto()
        self.assertEqual(first["status"], "poll_limit", first)
        self.assertEqual(len(self.store.list_dispatches()), 1)
        before = list(self.store.list_dispatches())
        second = self.run_auto()
        self.assertEqual(len(self.store.list_dispatches()), len(before))
        self.assertNotEqual(second["status"], "completed", second)

    def test_completed_run_requires_own_final_verification_record(self):
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        path = Path(result["session"])
        journal = read_json(path)
        del journal["completion"]
        path.write_text(json.dumps(journal))
        resumed = self.run_auto()
        self.assertEqual(resumed["status"], "needs_attention", resumed)
        self.assertIn("final independent verification", resumed["error"]["message"])

    def test_worker_cannot_replace_the_contract_before_checking(self):
        self.contract["request"] += " tamper-brief"
        result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertEqual(result["command_calls"], {"planner": 0, "verifier": 0})
        self.assertEqual(len(self.store.list_dispatches()), 1)
        rejected = [event for event in result["events"] if event["kind"] == "rejected"]
        self.assertEqual(rejected[0]["failure_class"], "CONTRACT_VIOLATION")

    def test_quality_failure_can_change_the_collaboration_template(self):
        self.contract["request"] += " reject-initial"
        self.policy["planner"]["command"].append("escalate")
        pending = self.run_auto()
        self.assertEqual(pending["status"], "needs_approval", pending)
        self.store.resolve_gate(pending["revision_approval"]["gate_id"], "approve")
        result = self.run_auto()
        self.assertEqual(result["status"], "completed", result)
        managed = self.store.get_run(result["run_id"])["metadata"]["workflow_live_v1"]
        self.assertEqual(managed["plan"]["template"], "improvement")
        self.assertEqual(managed["plan"]["revision"], 2)
        self.assertEqual(len(managed["plan"]["retired"]), 1)
        self.assertEqual(len(self.store.list_dispatches()), 5)
        self.assertEqual(result["command_calls"]["planner"], 1)

    def test_same_contract_can_run_in_a_new_independent_session(self):
        first = self.run_auto()
        self.assertEqual(first["status"], "completed", first)
        second = run_workflow(self.store.state_dir, self.contract, self.policy,
                              self.root / "another-session", execute=True)
        self.assertEqual(second["status"], "completed", second)
        self.assertNotEqual(first["run_id"], second["run_id"])
        self.assertEqual(len(self.store.list_dispatches()), 4)

    def test_native_planner_usage_is_journaled_without_credentials_or_repeat_spend(self):
        self.contract["signals"]["verifiability"] = "review"
        del self.policy["planner"]["command"]
        self.policy["planner"]["gateway"] = {
            "provider": "openai", "model": "explicit-model", "api_key_env": "MAO_FAKE_KEY",
            "max_output_tokens": 2000,
        }
        native_calls = []

        def transport(command, request, directory, timeout):
            if command[-1].endswith("model_gateway.py"):
                native_calls.append(request)
                return {"response": request["request"]["output_example"],
                        "usage": {"provider": "openai", "reported": True, "input_tokens": 100, "output_tokens": 50}}
            return execute_json(command, request, directory, timeout)

        with patch.dict(os.environ, MAO_FAKE_KEY="not-to-be-journaled"):
            with patch("mao.orchestration.automation_io.execute_json", side_effect=transport):
                result = self.run_auto()
                self.assertEqual(result["status"], "completed", result)
                resumed = self.run_auto()
        self.assertEqual(resumed["status"], "completed", resumed)
        self.assertEqual(len(native_calls), 1)
        self.assertEqual(result["model_usage"][0]["input_tokens"], 100)
        self.assertNotIn("not-to-be-journaled", Path(result["session"]).read_text())
        self.assertEqual(result["command_calls"]["planner"], 1)

    def test_native_truncation_keeps_usage_and_never_retries_automatically(self):
        self.contract["signals"]["verifiability"] = "review"
        del self.policy["planner"]["command"]
        self.policy["planner"]["gateway"] = {
            "provider": "anthropic", "model": "explicit-model", "api_key_env": "MAO_FAKE_KEY",
            "api_version": "2023-06-01", "max_output_tokens": 2000,
        }
        with patch("mao.orchestration.automation_io.execute_json", return_value={
            "error": {"code": "validation_error", "message": "Native response did not finish"},
            "usage": {"reported": True, "input_tokens": 100, "output_tokens": 2000},
        }) as transport:
            first = self.run_auto()
            second = self.run_auto()
        self.assertEqual(first["status"], "needs_attention", first)
        self.assertEqual(second["status"], "needs_attention", second)
        self.assertEqual(transport.call_count, 1)
        self.assertEqual(first["model_usage"][0]["output_tokens"], 2000)
        self.assertEqual(self.store.list_dispatches(), [])

    def test_native_timeout_records_unknown_usage_not_zero(self):
        self.contract["signals"]["verifiability"] = "review"
        del self.policy["planner"]["command"]
        self.policy["planner"]["gateway"] = {
            "provider": "openai", "model": "explicit-model", "api_key_env": "MAO_FAKE_KEY",
            "max_output_tokens": 2000,
        }
        with patch("mao.orchestration.automation_io.execute_json", side_effect=BlockedError("timeout")):
            result = self.run_auto()
        self.assertEqual(result["status"], "needs_attention", result)
        self.assertFalse(result["model_usage"][0]["reported"])
        self.assertEqual(result["model_usage"][0]["provider"], "openai")
        self.assertNotIn("input_tokens", result["model_usage"][0])
        self.assertEqual(self.store.list_dispatches(), [])


if __name__ == "__main__":
    unittest.main()
