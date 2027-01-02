"""Use only disposable local adapters to exercise the benchmark through its CLI."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
import sys
from unittest.mock import patch

from mao import capability, registry
from mao.db import MaoStore
from mao.errors import ValidationError
from mao.selector import workflow_candidates
from tests.test_general_routing import RoutingTest
from tests.test_selector import EXECUTE, add, empty, requirement


class CapabilityTests(RoutingTest):
    def setUp(self):
        super().setUp()
        self.output = self.root / "results"
        self.suite = self.root / "suite.json"
        self.env = patch.dict(os.environ, PATH=os.pathsep.join((str(self.root), os.defpath)))
        self.env.start()
        self.addCleanup(self.env.stop)
        for adapter in ("codex", "claude", "agy"):
            executable = self.root / adapter
            executable.write_text(f"#!{sys.executable}\n" + r'''
import os
import sys
from pathlib import Path
if "--version" in sys.argv:
    print("1.0.0")
elif "--help" in sys.argv:
    print("exec --sandbox --cd --json --output-last-message workspace-write read-only "
          "--skip-git-repo-check --web-search --ignore-rules --disable --config --model "
          "-p --permission-mode dontAsk --mode accept-edits")
else:
    result = Path(os.environ["MAO_RESULT_FILE"])
    brief = Path(os.environ["MAO_BRIEF_PATH"]).read_text()
    assert '"waves":[["b","c"]' not in brief
    if Path(sys.argv[0]).name == "agy":
        assert "--sandbox" in sys.argv and "--dangerously-skip-permissions" not in sys.argv
        assert "Do not invoke shell commands" in sys.argv[-1]
    if "metered" in sys.argv:
        import json
        assert sys.argv[1:3] == ["--output-format", "json"]
        if Path(sys.argv[0]).name == "agy":
            print('agy: no output produced — a tool required the "command" permission that '
                  'headless mode cannot prompt for, so it was auto-denied.', file=sys.stderr, flush=True)
            print(json.dumps({"status": "SUCCESS", "conversation_id": "example", "response": "",
                              "denied_actions": [{"action": "command", "display_name": "Bash"}],
                              "usage": {"input_tokens": 10, "output_tokens": 8, "total_tokens": 18,
                                        "cache_read_tokens": 0, "thinking_tokens": 5}}))
        else:
            result.write_text('{"waves":[]}')
            print('[claude-code:unrecognized_model] {"model":"metered"}', file=sys.stderr, flush=True)
            print(json.dumps({"type": "result", "subtype": "success", "is_error": False,
                              "modelUsage": {"metered": {}},
                              "usage": {"input_tokens": 10, "output_tokens": 5, "cache_read_input_tokens": 8}}))
    elif "fixture" in sys.argv:
        import json
        answers = json.loads(Path(sys.argv[0]).with_name("answers.json").read_text())
        result.write_text(json.dumps(answers[brief]))
    elif "headless" in sys.argv:
        print('agy: a tool required the "command" permission that headless mode cannot prompt for, so it was auto-denied.')
    elif "duplicate" in sys.argv:
        result.write_text('{"waves":[],"waves":[["b","c"],["a","e"],["d"],["f"]]}')
    elif "oversize" in sys.argv:
        result.write_text('x' * 65537)
    elif "side-effect" in sys.argv:
        result.write_text('{"waves":[["b","c"],["a","e"],["d"],["f"]]}')
        (result.parent / "extra").write_text("unrequested")
    elif Path(sys.argv[0]).name == "codex":
        result.write_text('{"waves":[["b","c"],["a","e"],["d"],["f"]]}')
    elif Path(sys.argv[0]).name == "claude":
        result.write_text('{"waves":[]}')
    else:
        print("HTTP 429 rate limit exceeded")
        sys.exit(1)
''')
            executable.chmod(0o700)

    def run_suite(self, suite):
        self.suite.write_text(json.dumps(suite))
        return self.cli("capability", "run", "--suite", str(self.suite),
                        "--output-dir", str(self.output), "--execute")

    def test_metering_does_not_promote_denied_or_incorrect_attempts(self):
        suite = capability.make_suite([], ["edit-05"], 1, 15, meter=True, pinned=[
            ("a", "agy", "metered", "default"), ("b", "claude", "metered", "default"),
        ])
        report = self.run_suite(suite)
        denied, wrong = report["rows"]
        self.assertEqual((denied["verdict"], denied["reason"]), ("unverified", "INFRA"))
        self.assertEqual(wrong["verdict"], "fail")
        self.assertEqual(wrong["usage"]["served_model"], "metered")
        self.assertEqual([(m["usage_reported"], m["reported_tokens"], m["passed"]) for m in report["matrix"]],
                         [(1, 18, 0), (1, 23, 0)])
        with patch.object(capability.WorkerManager, "start_worker", side_effect=AssertionError("duplicate")):
            self.assertEqual(self.run_suite(suite), report)

    def test_agy_display_model_round_trips_without_relaxing_other_ids(self):
        name = "Orchestrator (Neon)"
        suite = capability.make_suite([], ["edit-05"], 1, 15, pinned=[("a", "agy", name, "default")])
        data = empty()
        add(data, "a", EXECUTE)
        site = data["site"]
        site["capability_profiles"][0].update(harness="agy", model=name)
        site["runtime_nodes"][0]["harness"] = "agy"
        registry.import_site(MaoStore(self.state), site)
        self.assertEqual(self.run_suite(suite)["matrix"][0]["model"], name)
        self.assertEqual(capability.export(self.output, self.state)["evidence"]["a"]["default"]["stats"], {})
        for model in (" Model", "Model --flag", "A/B", "A..B", "A\nB", "A (B);", "A (B", "A " * 100):
            with self.subTest(model=model), self.assertRaises(ValidationError):
                capability.make_suite([], ["edit-05"], 1, 15, pinned=[("a", "agy", model, "default")])
        for unit, adapter in (("a", "codex"), ("a", "claude"), (name, "agy")):
            with self.assertRaises(ValidationError):
                capability.make_suite([], ["edit-05"], 1, 15, pinned=[(unit, adapter, name, "default")])

    def test_three_adapters_and_sealed_replay(self):
        suite = self.cli("capability", "suite", "--agent", "codex", "--agent", "claude",
                         "--agent", "agy", "--case", "edit-05")
        self.assertFalse(self.state.exists())
        self.suite.write_text(json.dumps(suite))
        self.cli("capability", "run", "--suite", str(self.suite), "--output-dir", str(self.output), code=2)
        self.assertFalse(self.output.exists())
        report = self.run_suite(suite)
        self.assertEqual([item["verdict"] for item in report["rows"]], ["pass", "fail", "unverified"])
        self.assertEqual(report["rows"][2]["reason"], "QUOTA")
        self.assertIsNone(report["matrix"][2]["quality_lower"])
        self.assertEqual(report["matrix"][1]["verified_rate"], 0)
        store = MaoStore.open_readonly(self.output / "state")
        self.assertEqual(len(store.list_workers()), 3)
        self.assertEqual(store.get_outcome(report["rows"][0]["dispatch_id"])["state"], "sealed")
        (self.output / "report.json").write_text("{}")
        with patch.object(capability.WorkerManager, "start_worker", side_effect=AssertionError("duplicate")):
            self.assertEqual(self.run_suite(suite), report)
        matrix = self.cli("capability", "matrix", "--output-dir", str(self.output))
        self.assertEqual(matrix["matrix"], report["matrix"])
        self.assertFalse(self.state.exists())
        suite["timeout_sec"] += 1
        self.suite.write_text(json.dumps(suite))
        self.cli("capability", "run", "--suite", str(self.suite), "--output-dir", str(self.output),
                 "--execute", code=5)

    def test_validation_before_launch(self):
        suite = capability.make_suite(["codex"], ["edit-05"], 1, 20)
        for changes in ({"max_calls": 2}, {"version": "old"}, {"suite_digest": "x"},
                        {"cases": ["missing"]}, {"targets": [{**suite["targets"][0], "effort": "max"}]},
                        {"targets": suite["targets"] * 2, "max_calls": 2}):
            with self.assertRaises(ValidationError):
                capability.validate_suite({**suite, **changes})

    def test_interruption_after_scoring_does_not_repeat_a_call(self):
        suite = capability.make_suite(["codex"], ["edit-05"], 1, 15)
        with patch.object(capability, "matrix", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                capability.run(suite, self.output, execute=True)
        with patch.object(capability.WorkerManager, "start_worker", side_effect=AssertionError("duplicate")):
            report = self.run_suite(suite)
        self.assertEqual(report["matrix"][0]["passed"], 1)
        MaoStore(self.state).close()
        error = self.cli("capability", "export", "--output-dir", str(self.output), code=2)
        self.assertIn("pinned", error["message"])

    def test_lost_session_state_cannot_silently_relaunch(self):
        self.output.mkdir()
        (self.output / "report.json").write_text("{}")
        suite = capability.make_suite(["codex"], ["edit-05"], 1, 15)
        with self.assertRaises(ValidationError):
            capability.run(suite, self.output, execute=True)
        self.assertFalse((self.output / "state").exists())

    def test_invalid_answers_and_permission_denial_do_not_abort_other_trials(self):
        suite = self.cli("capability", "suite", "--case", "edit-05",
                         "--target", "a", "agy", "headless", "default",
                         "--target", "b", "codex", "duplicate", "low",
                         "--target", "c", "codex", "oversize", "default",
                         "--target", "d", "codex", "side-effect", "default")
        rows = self.run_suite(suite)["rows"]
        self.assertEqual([(row["verdict"], row["reason"]) for row in rows], [
            ("unverified", "INFRA"), ("fail", "invalid_json"),
            ("unverified", "invalid_result_file"), ("unverified", "unexpected_workspace_changes")])

    def test_full_suite_order_and_distinct_dimensions(self):
        suite = self.cli("capability", "suite", "--target", "a", "codex", "example", "low",
                         "--target", "a", "codex", "example", "high", "--repetitions", "2")
        cells = list(capability._trials(suite))
        self.assertEqual(suite["max_calls"], 80)
        self.assertEqual(len({c["dispatch_id"] for c in cells}), 80)
        self.assertEqual([c["effort"] for c in cells[:4]], ["low", "high", "high", "low"])
        self.assertEqual(cells[40]["effort"], "high")
        rows = [dict(c, dimension=capability.CASES[c["case_id"]]["dimension"], verdict="pass", seconds=1)
                for c in cells]
        stats = capability.matrix(suite, rows)[0]["first_trial_by_dimension"]
        self.assertEqual({d: m["attempts"] for d, m in stats.items()},
                         {EXECUTE: 5, "defect_recall": 5, "clean_pass": 5, "verifiable_research": 5})

    def test_seeded_parallel_suite_and_resume(self):
        suite = self.cli("capability", "suite", "--target", "a", "codex", "fixture", "low",
                         "--target", "b", "claude", "fixture", "high", "--engineering-seed", "27",
                         "--pool", "shared", "2", "a,b", "--meter")
        catalog, _ = capability._catalog(suite)
        (self.root / "answers.json").write_text(json.dumps({capability.brief(c): c["answer"]
                                                             for c in catalog.values()}))
        with self.assertRaises(ValidationError):
            capability.validate_suite({**suite, "engineering_seed": 28})
        with self.assertRaises(ValidationError):
            capability.validate_suite({**suite, "pools": {"one": {"lanes": 1, "units": ["a"]}}})
        cells = list(capability._trials(suite))
        self.assertEqual([len(batch) for batch in capability._batches(suite, cells)], [2, 2, 2])
        with patch.object(capability, "_finish", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                capability.run(suite, self.output, execute=True)
        report = self.run_suite(suite)
        self.assertEqual([r["dispatch_id"] for r in report["rows"]], [c["dispatch_id"] for c in cells])
        self.assertEqual([r["passed"] for r in report["matrix"]], [3, 3])
        with self.assertRaisesRegex(ValidationError, "cannot grant"):
            capability.export(self.output, self.state)

    def test_repeated_cases_do_not_inflate_routing_evidence(self):
        suite = capability.make_suite(["codex"], ["edit-05"], 2, 15)
        suite["targets"][0]["model"] = "test-model"
        data = empty()
        add(data, "codex", EXECUTE)
        site = data["site"]
        site["capability_profiles"][0].update(harness="codex", model="test-model")
        site["runtime_nodes"][0]["harness"] = "codex"
        registry.import_site(MaoStore(self.state), site)
        report = self.run_suite(suite)
        self.assertEqual(report["matrix"][0]["passed"], 2)
        self.assertEqual(report["matrix"][0]["all_repetitions_passed"], 1)
        self.assertEqual(report["matrix"][0]["quality_lower"], capability.beta_lower(1, 1))
        exported = self.cli("capability", "export", "--output-dir", str(self.output))
        self.assertEqual(exported["evidence"]["codex"]["default"]["stats"][EXECUTE], {"n": 1, "s": 1})
        with patch.object(capability, "datetime") as clock:
            clock.now.return_value = datetime.now(timezone.utc) + timedelta(days=61)
            with self.assertRaisesRegex(ValidationError, "outside routing evidence window"):
                capability.export(self.output, self.state)

    def test_five_distinct_passes_qualify_only_for_the_measured_dimension_and_risk(self):
        tasks = {key: case for key, case in capability.CASES.items() if case["dimension"] == EXECUTE}
        answers = {capability.brief(case): case["answer"] for case in tasks.values()}
        (self.root / "answers.json").write_text(json.dumps(answers))
        suite = capability.make_suite([], list(tasks), 1, 15, pinned=[("a", "codex", "fixture", "low")])
        self.run_suite(suite)
        data = empty()
        add(data, "a", EXECUTE, tiers=["low"])
        data["site"]["capability_profiles"][0].update(harness="codex", model="fixture")
        data["site"]["runtime_nodes"][0]["harness"] = "codex"
        registry.import_site(MaoStore(self.state), data["site"])
        data.update(self.cli("capability", "export", "--output-dir", str(self.output)))
        req = requirement()
        req["task_family"] = "report"
        self.assertFalse(workflow_candidates(req, data, "author")["candidates"])
        req["roles"]["author"]["dims"] = {EXECUTE: 0.55}
        picks = workflow_candidates(req, data, "author")["candidates"]
        self.assertEqual([(p["unit_id"], p["effort"]) for p in picks], [("a", "low")])
        req["risk"] = "high"
        self.assertFalse(workflow_candidates(req, data, "author")["candidates"])
