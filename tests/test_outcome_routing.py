"""Exercise outcome-v2 profiles, settlement and routing with local fixtures."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

from mao import evidence, registry, task_profiles
from mao.db import MaoStore
from mao.errors import ConflictError, ValidationError
from mao.selector import plan
from mao.shadow import record_comparison, record_outcome, show_comparison
from mao.worktrees import create_worktree
from tests.test_general_routing import RoutingTest
from tests.test_selector import BUILD, empty, pair, requirement


FIXTURE = '''\
import json, os, sys
from pathlib import Path

result = Path(os.environ["MAO_RESULT_FILE"])
brief = Path(os.environ["MAO_BRIEF_PATH"]).read_text()
item, output = {
    "code.txt": ("changes", "fixture change\\n"),
    "result.json": ("assessment", '{"finding": "fixture"}\\n'),
    "result.md": ("report", "# Fixture report\\n"),
}[result.name]
result.write_text(output)
Path(sys.argv[sys.argv.index("-o") + 1]).write_text("fixture final message\\n")
dispatch = os.environ["MAO_DISPATCH_ID"]
claim = {"items": [{"id": item, "ref": result.name}]}
completion = "partial" if "PARTIAL" in brief else "complete"
path = Path.cwd() / (dispatch + ".outcome.json")
path.write_text(json.dumps(dict(dispatch_id=dispatch, launch_token=os.environ["MAO_LAUNCH_TOKEN"],
                                completion=completion, declaration=claim)))
receipt = {"dispatch_id": dispatch, "launch_token": os.environ["MAO_LAUNCH_TOKEN"],
           "outcome": "succeeded", "summary": "fixture claim", "files_changed": [result.name]}
Path(os.environ["MAO_RECEIPT_FILE"]).write_text(json.dumps(receipt))
'''


class OutcomeRoutingTest(RoutingTest):
    def setUp(self):
        super().setUp()
        env = {key: value for key, value in os.environ.items() if not key.startswith("MAO_")}
        scope = patch.dict(os.environ, env, clear=True)
        scope.start()
        self.addCleanup(scope.stop)
        self.store = MaoStore(self.state)
        self.binary = self.root / "fixture-codex"
        self.binary.write_text(f"#!{sys.executable}\n" + FIXTURE)
        self.binary.chmod(0o700)
        registry.import_site(self.store, pair()["site"])

    def add_downstream(self, dispatch):
        brief = self.root / f"{dispatch['dispatch_id']}.dependent.md"
        brief.write_text("Downstream fixture\n")
        return self.store.create_task(dispatch["run_id"], "dependent", str(brief),
                                      depends_on=[dispatch["task_id"]])["task_id"]

    def local_attempt(self, name, profile, *, root=None, partial=False, effects=()):
        spec = self.cli("task", "profile", "render", profile, "--workspace-id", name)
        self.store.create_run(name, run_id=name)
        task_dir = self.root / f"task-{name}"
        task_dir.mkdir()
        brief = task_dir / "TASK.md"
        brief.write_text("PARTIAL fixture\n" if partial else "Fixture task\n")
        workspace = root or task_dir
        result = workspace / ("code.txt" if profile == "coding" else "result.md")
        task = self.store.create_task(name, name, str(brief), result_file=str(result))
        spec["effects"] = list(effects)
        self.cli("task", "spec", "set", task["task_id"], "--value", json.dumps(spec))
        self.cli("workspace", "register", name, "--kind", spec["workspace"]["kind"], "--root", str(workspace))
        result = self.cli("worker", "start", "--task", task["task_id"], "--agent", "codex", "--binary",
                          str(self.binary), "--protocol", "outcome-v2", "--workspace-id", name, "--wait")
        self.assertEqual(result["worker"]["exit_code"], 0)
        self.assertEqual(self.cli("outcome", "ingest", result["dispatch"]["dispatch_id"])["state"], "pending")
        return result["dispatch"]

    def one_attempt(self, profile):
        args = ("dispatch", "one", "--protocol", "outcome-v2", "--profile", profile, "--agent", "codex",
                "--binary", str(self.binary), "--text", "Fixture task", "--wait", "--request-id", f"one-{profile}")
        result = self.cli(*args)
        self.assertEqual(result, self.cli(*args))
        self.assertEqual(result["protocol"], "outcome-v2")
        self.assertEqual(result["profile"], profile)
        self.assertIn("outcome ingest", result["next_command"])
        self.assertTrue(Path(result["result_file"]).is_file())
        self.assertTrue(Path(result["outcome_file"]).is_file())
        self.assertEqual(self.cli("outcome", "ingest", result["dispatch_id"])["state"], "pending")
        self.assertEqual(len(self.store.list_dispatches(task_id=result["task_id"])), 1)
        return result

    def coding_workspace(self):
        repo = self.root / "repo"
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        (repo / "code.txt").write_text("baseline\n")
        subprocess.run(["git", "add", "code.txt"], cwd=repo, check=True)
        subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false",
                        "commit", "-qm", "fixture baseline"], cwd=repo, check=True)
        checkout = self.root / "checkout"
        create_worktree(self.store, repo_path=str(repo), dest_path=str(checkout), branch="fixture",
                        worktree_id="fixture-checkout")
        return checkout

    def attribute(self, dispatch_id, family):
        return evidence.record_evidence(self.store, dispatch_id=dispatch_id, unit_id="a", task_family=family,
                                        role="author", dimension=BUILD)

    def routing_stats(self, family):
        return evidence.export_evidence(self.store, task_family=family)["evidence"]

    def observe_and_review(self, key, expected_collector):
        observed = self.cli("outcome", "observe", key)
        self.assertEqual(observed["state"], "observed")
        self.assertEqual(observed["observations"][0]["collector"], expected_collector)
        self.assertIsNone(observed["observations"][0]["error"])
        if expected_collector == "file_set":
            changes = observed["observations"][0]["payload"]["changes"]
            self.assertEqual([row["path"] for row in changes], ["result.md"])
        shown = self.cli("outcome", "show", key)
        self.cli("outcome", "review", key, "--check", "review", "--subject-digest", shown["subject_digest"],
                 "--reviewer", "fixture-peer", "--verdict", "pass", "--notes", "Compared fixture deliverable")
        return self.cli("outcome", "show", key)["candidate_seal"]

    def test_local_profile_matrix_requires_finish_for_dag_and_routing_evidence(self):
        for profile, collector in (("report", "file_set"), ("coding", "git_diff"), ("review", "structured")):
            with self.subTest(profile=profile):
                dispatch = (self.local_attempt("coding", profile, root=self.coding_workspace())
                            if profile == "coding" else self.one_attempt(profile))
                key = dispatch["dispatch_id"]
                downstream = self.add_downstream(dispatch)
                self.assertEqual(self.store.get_receipt(key)["verification_status"], "unverified")
                self.assertEqual(self.store.get_outcome(key)["state"], "pending")
                self.attribute(key, profile)
                with self.assertRaisesRegex(ConflictError, "independent outcome settlement"):
                    evidence.record_verdict(self.store, dispatch_id=key, dimension=BUILD, verdict="verified")
                self.assertEqual(self.routing_stats(profile), {})
                seal = self.observe_and_review(key, collector)
                self.assertEqual(self.routing_stats(profile), {})
                self.assertEqual(self.store.get_task(downstream)["status"], "pending")
                result = self.cli("dispatch", "finish", key, "--seal", seal, "--notes", "Independent fixture review")
                self.assertEqual(result["unblocked_tasks"], [downstream])
                self.assertEqual(result["workspace_claim"]["state"], "released")
                self.assertEqual(self.store.get_outcome(key)["state"], "sealed")
                stats = self.routing_stats(profile)["a"]["default"]["stats"]
                self.assertEqual(stats[BUILD], {"n": 1, "s": 1})
                self.assertEqual(stats["delivery"], {"n": 1, "s": 1})

    def test_partial_and_unknown_mock_effects_do_not_supply_routing_evidence(self):
        effect = {"id": "write", "kind": "mock", "target": "fixture", "action": "write", "risk": "low",
                  "params": {"response": "drop"}}
        for name, partial, blocked_by in (("partial", True, "Completion 'partial'"),
                                          ("unknown", False, "independent reconciliation")):
            with self.subTest(name=name):
                dispatch = self.local_attempt(name, "report", partial=partial, effects=[] if partial else [effect])
                key = dispatch["dispatch_id"]
                downstream = self.add_downstream(dispatch)
                self.attribute(key, "report")
                if not partial:
                    flags = (key, "--effect", "write", "--idempotency-key", f"fixture:{name}")
                    intent = self.cli("effect", "intent", *flags)
                    self.store.resolve_gate(intent["intent"]["gate_id"], "approve", resolved_by="coordinator")
                    self.assertEqual(self.cli("effect", "execute", *flags)["state"], "unknown")
                seal = self.observe_and_review(key, "file_set")
                error = self.cli("dispatch", "finish", key, "--seal", seal, "--notes", "fixture review", code=6)
                self.assertIn(blocked_by, error["message"])
                self.assertEqual(self.routing_stats("report"), {})
                self.assertEqual(self.store.get_task(downstream)["status"], "pending")
                self.assertEqual(self.store.get_workspace(name)["claims"][0]["state"], "active")

    def test_one_v2_wait_reports_abnormal_exit(self):
        self.binary.write_text(f"#!{sys.executable}\nraise SystemExit(23)\n")
        result = self.cli("dispatch", "one", "--protocol", "outcome-v2", "--profile", "report", "--agent", "codex",
                          "--binary", str(self.binary), "--text", "Fixture", "--wait")
        self.assertEqual(self.store.get_worker(result["dispatch_id"])["exit_code"], 23)
        self.assertEqual(result["status"], "failed")
        self.assertIn("worker read", result["next_command"])

    def test_one_v2_finish_completes_the_single_task_run(self):
        dispatch = self.one_attempt("report")
        key = dispatch["dispatch_id"]
        receipt = Path(dispatch["receipt_file"])
        self.assertEqual(receipt.parent, self.state.resolve() / "protocols" / key)
        self.assertIn(str(receipt), (Path(dispatch["task_dir"]) / "TASK.md").read_text())
        self.assertTrue(receipt.is_file())
        seal = self.observe_and_review(key, "file_set")
        args = ("dispatch", "finish", key, "--seal", seal, "--notes", "Independent fixture review")
        finished = self.cli(*args)
        self.assertEqual(self.store.get_run(dispatch["run_id"])["status"], "completed")
        self.assertTrue(finished["run_completed"])
        self.assertEqual(self.cli(*args), finished)

    def test_one_v2_finish_replays_after_run_completion_conflict(self):
        dispatch = self.one_attempt("report")
        key, run_id = dispatch["dispatch_id"], dispatch["run_id"]
        seal = self.observe_and_review(key, "file_set")
        args = ("dispatch", "finish", key, "--seal", seal, "--notes", "Independent fixture review")
        with patch.object(MaoStore, "complete_run", side_effect=RuntimeError("fixture unexpected failure")):
            self.assertEqual(self.cli(*args, code=1)["message"], "fixture unexpected failure")
        self.assertEqual(self.store.get_dispatch(key)["status"], "unverified")
        with patch.object(MaoStore, "complete_run", side_effect=ConflictError("fixture completion conflict")):
            finished = self.cli(*args)
        self.assertEqual(finished["decision"], "accepted")
        self.assertFalse(finished["run_completed"])
        self.assertEqual(self.store.get_run(run_id)["status"], "active")
        replayed = self.cli(*args)
        self.assertEqual(replayed, {**finished, "run_completed": True})
        self.assertEqual(self.store.get_run(run_id)["status"], "completed")

    def test_rejected_v2_shadow_sample_is_refuted(self):
        dispatch = self.one_attempt("report")
        key = dispatch["dispatch_id"]
        req = {**requirement(), "task_family": "report",
               "task_spec": task_profiles.render_profile("report", dispatch["task_id"])}
        picked = plan(req, "v2", pair())
        comparison = record_comparison(
            self.store, plan_data=picked, dispatch_id=key,
            actual_path=picked["PICK"]["path"], actual_roles=picked["PICK"]["roles"],
        )
        self.store.reject_dispatch(key, reason="independently rejected")
        with self.assertRaisesRegex(ConflictError, "recorded outcome-v2 settlement"):
            record_outcome(self.store, comparison["comparison_id"], outcome="unverified")
        self.assertEqual(record_outcome(self.store, comparison["comparison_id"], outcome="refuted")["outcome"], "refuted")

    def test_profiles_and_v2_plan_shadow_metadata_and_freeze(self):
        names = {"report", "coding", "batch", "review", "ops", "comms", "media", "long-running"}
        self.assertEqual(set(self.cli("task", "profile", "list")["profiles"]), names)
        for name in names:
            spec = task_profiles.render_profile(name, "fixture")
            self.assertEqual(spec["workspace"]["ref"], "fixture")
            self.assertEqual(spec["effects"], [])
            task_profiles.validate_profile(spec)
        with self.assertRaises(ValidationError):
            task_profiles.render_profile("report", "/configured/path")
        with self.assertRaisesRegex(ValidationError, "Unknown TaskSpec profile"):
            task_profiles.validate_profile({**spec, "profile": "reprot"})
        for override in ({"workspace": {"kind": "task_dir", "access": "write", "ref": "/fixture"}},
                         {"checks": [{"id": "review", "kind": "reviewer", "required": True,
                                      "params": {"argv": ["fixture"]}}]}):
            with self.assertRaises(ValidationError):
                task_profiles._validate_template("report", {**task_profiles._templates()["report"], **override})

        spec = task_profiles.render_profile("report", "planned")
        spec["effects"] = [{"id": "send", "kind": "mock", "target": "fixture", "action": "send", "risk": "low"}]
        req = {**requirement(), "task_family": "report", "task_spec": spec}
        frozen = plan(req, "v2", empty())
        self.assertIsNone(frozen["PICK"])
        self.assertEqual(frozen["dispatch"]["effects"][0]["id"], "send")
        matched = record_comparison(self.store, plan_data=frozen, actual_frozen=True)
        self.assertTrue(matched["exact_match"])
        self.assertIsNone(matched["actual_dispatch"])
        self.assertEqual(self.store.list_dispatches(), [])

        dispatch = self.local_attempt("planned", "report")
        key = dispatch["dispatch_id"]
        planned = plan(req, "v2", pair())
        roles = planned["PICK"]["roles"]
        actual = {"dispatch_id": key, "actual_path": planned["PICK"]["path"], "actual_roles": roles}
        mismatched = record_comparison(self.store, plan_data=planned, **actual)
        self.assertEqual(mismatched["disagreement_reasons"], ["dispatch_spec_mismatch"])
        self.assertEqual(mismatched["recommended_dispatch"]["profile"], "report")
        self.assertEqual(mismatched["actual_dispatch"]["checks"], spec["checks"])
        self.assertEqual(mismatched["actual_dispatch"]["effects"], [])
        picked = plan({**req, "task_spec": {**spec, "effects": []}}, "v2", pair())
        match = record_comparison(self.store, plan_data=picked, **actual)
        self.assertTrue(match["exact_match"])
        self.assertEqual(show_comparison(self.store, match["comparison_id"]), match)
        with self.assertRaisesRegex(ConflictError, "recorded outcome-v2 settlement"):
            record_outcome(self.store, match["comparison_id"], outcome="verified")
        seal = self.observe_and_review(key, "file_set")
        self.cli("dispatch", "finish", key, "--seal", seal, "--notes", "Independent fixture review")
        self.assertEqual(record_outcome(self.store, match["comparison_id"], outcome="verified")["outcome"], "verified")
