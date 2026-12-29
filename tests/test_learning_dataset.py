"""Verify exported labels against the router's historical view using local fixtures."""
from contextlib import closing, nullcontext
from datetime import datetime, timedelta, timezone
import json
import os
import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch

from mao.errors import ConflictError, SafetyError, ValidationError
from mao.orchestration import dataset, learning
from tests import test_workflow_learning as fixtures


class DatasetTests(unittest.TestCase):
    setUp = fixtures.LearningTests.setUp
    stop_workers = fixtures.LearningTests.stop_workers
    run_session = fixtures.LearningTests.run_session

    def test_analysis_context_is_opt_in_and_pseudonymized(self):
        self.routing["learning"]["analysis_project"] = "private-project"
        result = self.run_session("context")
        self.assertEqual(result["status"], "completed", result)
        self.assertEqual(self.cli("status")["coverage"]["analysis_rows"], 2)
        evaluation = self.cli("evaluate")
        self.assertEqual(evaluation["runs"], 1)
        self.assertEqual(evaluation["scored"], 0)
        path = self.root / "context.jsonl"
        self.cli("export", "--output", path)
        self.assertNotIn("private-project", path.read_text())
        raw = json.loads(path.read_text().splitlines()[0])
        masked = self.root / "anon.jsonl"
        self.cli("export", "--output", masked, "--anonymize")
        anon = json.loads(masked.read_text().splitlines()[0])
        self.assertLessEqual(anon["analysis"]["decision_order"], anon["started_order"])
        for key in ("boundary", "target", "decision"):
            self.assertNotIn(str(raw["analysis"][key]), masked.read_text())

    def cli(self, *args):
        cmd = [sys.executable, "-m", "mao", "learning", *map(str, args),
               "--json", "--state-dir", str(self.store.state_dir)]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def human(self, *args):
        return subprocess.run([sys.executable, "-m", "mao", "learning", *map(str, args),
                               "--state-dir", str(self.store.state_dir)],
                              capture_output=True, text=True, timeout=20, check=True).stdout

    def test_human_status_exports_and_optional_model_failure(self):
        self.assertIn("No eligible labels", self.human("status"))
        self.assertEqual(self.run_session("human")["status"], "completed")
        with patch.object(dataset.advisor, "train", side_effect=RuntimeError("unavailable")):
            self.assertEqual(dataset.status(self.store)["ml_status"], {"unavailable": 2})
        with self.store._connect(write=True) as conn:
            conn.execute("UPDATE workers SET model=NULL")
        report = self.human("status")
        for heading in ("eligible=2", "P90(s)", "Feedback", "insufficient_history"):
            self.assertIn(heading, report)
        plain, masked = self.root / "plain", self.root / "masked"
        self.assertIn("identifiers included", self.human("export", "--output", plain))
        self.assertIn("pseudonymized", self.human("export", "--anonymize", "--output", masked))
        for path in (plain, masked):
            self.assertEqual([json.loads(line)["model"] for line in path.read_text().splitlines()], [None, None])

    def test_invalid_shadow_metadata_cannot_be_published(self):
        self.policy["planning"]["template"] = "solo"
        self.assertEqual(self.run_session("invalid")["status"], "completed")
        with self.store._connect() as conn:
            raw = conn.execute("SELECT response_json FROM mutation_receipts WHERE method='workflow.shadow'").fetchone()[0]
        data = json.loads(raw)
        votes = dict(data["votes"], ml={"unit_id": "worker-a", "effort": "unknown"})
        bad = [None, "{", "{}", json.dumps(dict(data, votes=votes))]
        for key, value in (("version", "future"), ("executed_policy", "private text"),
                           ("cli_version", "not a version"), ("actual", None),
                           ("votes", dict(data["votes"], ml={"unit_id": "/path", "effort": "default"}))):
            bad.append(json.dumps({**data, key: value}))
        for prob in (-1, 2, True, "private", float("nan")):
            bad.append(json.dumps(dict(data, prediction={"constant": 0.1, "ml": prob})))
        target = self.root / "bad.jsonl"
        for i, invalid in enumerate(bad):
            with self.store._connect(write=True) as conn:
                conn.execute("UPDATE mutation_receipts SET response_json=? WHERE method='workflow.shadow'", (invalid,))
            with self.subTest(case=i), self.assertRaises(ValidationError):
                dataset.export(self.store, target)
            self.assertFalse(target.exists())

    def test_concurrent_metadata_change_does_not_mix_batches(self):
        self.assertEqual(self.run_session("consistent")["status"], "completed")
        project = dataset._record
        seen = []

        def change_after_first_batch(row, sample, attribution):
            if not seen:
                with closing(sqlite3.connect(self.store.db_path)) as other, other:
                    other.execute("UPDATE mutation_receipts SET response_json='{}' WHERE method='workflow.shadow'")
            seen.append(row["dispatch_id"])
            return project(row, sample, attribution)

        with patch.object(dataset, "_BATCH_SIZE", 1), patch.object(dataset, "_record", change_after_first_batch):
            self.assertEqual(dataset.status(self.store)["eligible"], 2)
        self.assertEqual(len(seen), 2)
        with self.assertRaises(ValidationError):
            dataset.status(self.store)

    def test_cli_status_export_and_pseudonyms(self):
        self.contract["request"] += " codex-usage-fixture confidential-marker"
        self.assertEqual(self.run_session("good")["status"], "completed")
        self.run_session("good")
        self.contract["request"] += " reject-initial"
        self.assertEqual(self.run_session("bad")["status"], "needs_attention")
        history = learning.history(self.store, self.contract, self.policy)
        status = self.cli("status", "--window-days", 30)
        self.assertEqual((status["eligible"], status["runs"], status["passed"], status["failed"]), (3, 2, 2, 1))
        self.assertEqual(status["ml_status"], {"insufficient_history": 2})
        # Cross a batch boundary and check the number of metadata fetches
        # without imposing a machine-specific latency threshold.
        traced = []
        with self.store._connect() as conn, patch.object(dataset, "_BATCH_SIZE", 2):
            conn.set_trace_callback(traced.append)
            try:
                batched = dataset.status(self.store, window_days=30)
            finally:
                conn.set_trace_callback(None)
        self.assertEqual(batched["groups"], status["groups"])
        self.assertEqual(sum("FROM dispatch_evidence" in query for query in traced), 2)
        for group in status["groups"]:
            self.assertEqual(group["scope"], history["scope"])
            self.assertEqual(group["feedback_min_runs"], 5)
            self.assertFalse(group["feedback_ready"])
            for field in ("s", "n", "p90_seconds", "mean_tokens", "reported_usage"):
                self.assertEqual(group[field], history["groups"][group["group"]][field])
            self.assertEqual(group["needed_for_minimum"], 32 - group["n"])
        path = self.root / "history.jsonl"
        result = self.cli("export", "--output", path)
        self.assertEqual(result["exported"], status["eligible"])
        self.assertFalse(result["anonymized"])
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        plain = [json.loads(line) for line in path.read_text().splitlines()]
        self.assertEqual(len(plain), 3)
        self.assertEqual(len({r["dispatch_id"] for r in plain}), 3)
        self.assertEqual({r["unit_id"] for r in plain}, {"worker-a", "reviewer"})
        self.assertTrue(all(r["cli_version"] == "1.0.0" for r in plain))
        self.assertTrue(all(r["votes"]["baseline"]["unit_id"] == r["unit_id"] for r in plain))
        self.assertEqual(plain[0]["tokens"], 33)
        self.assertNotIn("tokens", plain[1])
        for forbidden in ("confidential-marker", str(self.root), "independent-checker", "TASK.md"):
            self.assertNotIn(forbidden, path.read_text())
        for iteration in range(2):
            out = self.root / f"private-{iteration}.jsonl"
            self.assertTrue(self.cli("export", "--anonymize", "--output", out)["anonymized"])
            text = out.read_text()
            private = [json.loads(line) for line in text.splitlines()]
            self.assertEqual(len(private), 3)
            # The fixture's "reviewer" unit and model share a name with a
            # public workflow role. The category survives, the IDs must not.
            without_roles = json.dumps([{k: v for k, v in row.items() if k != "workflow_role"} for row in private])
            for key in ("run_id", "dispatch_id", "unit_id", "model", "group", "scope"):
                self.assertEqual(len({r[key] for r in private}), len({r[key] for r in plain}))
                for record in plain:
                    self.assertNotIn(json.dumps(record[key]), without_roles)
            for source, row in zip(plain, private):
                self.assertTrue(row["anonymized"])
                self.assertEqual(row["workflow_role"], source["workflow_role"])
                self.assertTrue(row["vote_matches_actual"]["baseline"])
                self.assertEqual(source["passed"], row["passed"])
                self.assertEqual(source["features"], row["features"])
                self.assertLess(row["started_order"], row["available_order"])
                self.assertFalse(set(row) & {"started", "available", "cli_version", "votes"})
            if iteration:
                self.assertNotEqual(last_scope, private[0]["scope"])
            last_scope = private[0]["scope"]
        self.assertEqual(len(self.store.list_dispatches()), 3)

    def test_no_final_acceptance_is_excluded_and_empty_export_is_valid(self):
        self.policy["verifier"]["command"].append("fail-run")
        self.assertEqual(self.run_session("failed")["status"], "run_verification_failed")
        self.assertEqual(dataset.status(self.store)["excluded"], {"no_final_acceptance": 2})
        output = self.root / "empty"
        self.assertEqual(dataset.export(self.store, output)["exported"], 0)
        self.assertEqual(output.read_bytes(), b"")

    def test_evidence_only_is_exported_and_respects_window(self):
        self.routing.pop("learning")
        self.assertEqual(self.run_session("evidence")["status"], "completed")
        output = self.root / "evidence.jsonl"
        self.assertEqual(dataset.export(self.store, output)["exported"], 2)
        rows = [json.loads(line) for line in output.read_text().splitlines()]
        self.assertTrue(all("votes" not in row and row["cli_version"] == "1.0.0" for row in rows))
        self.assertEqual({row["workflow_role"] for row in rows}, {"worker", "reviewer"})
        with patch("mao.evidence.datetime") as clock:
            clock.now.return_value = datetime.now(timezone.utc) + timedelta(days=2)
            self.assertEqual(dataset.status(self.store, window_days=1)["eligible"], 0)
            self.assertEqual(dataset.status(self.store, window_days=3)["eligible"], 2)

    def test_old_samples_and_unexpected_feature_text(self):
        self.routing.pop("learning")
        self.policy["planning"]["template"] = "solo"
        self.assertEqual(self.run_session("old")["status"], "completed")
        with self.store._connect(write=True) as conn:
            row = conn.execute("SELECT request_id, response_json FROM mutation_receipts "
                               "WHERE method='workflow.sample'").fetchone()
            sample = json.loads(row["response_json"])
            for key in ("workflow_role", "cli_version", "risk"):
                sample.pop(key)
            sql = "UPDATE mutation_receipts SET response_json=? WHERE request_id=?"
            conn.execute(sql, (json.dumps(sample), row["request_id"]))
        group = dataset.status(self.store)["groups"][0]
        self.assertIsNone(group["feedback_ready"])
        self.assertIsNone(group["cli_version"])
        sample["features"].append("tool=private-text")
        with self.store._connect(write=True) as conn:
            conn.execute(sql, (json.dumps(sample), row["request_id"]))
        path = self.root / "invalid.jsonl"
        with self.assertRaises(ValidationError):
            dataset.export(self.store, path, anonymize=True)
        self.assertFalse(path.exists())

    def test_non_destructive_output_and_worker_guard(self):
        path = self.root / "new"
        with patch.dict(os.environ, MAO_TASK_ID="worker"):
            with self.assertRaises(SafetyError):
                dataset.export(self.store, path)
            with self.assertRaises(SafetyError):
                dataset.status(self.store)
        for days in (0, -1, 61):
            with self.assertRaises(ValidationError):
                dataset.export(self.store, path, window_days=days)
        self.assertFalse(path.exists())
        with self.assertRaises(ValidationError):
            dataset.export(self.store, self.store.state_dir / "state.db-journal")
        with self.assertRaises(ValidationError):
            dataset.export(self.store, self.root / "missing" / "data.jsonl")
        path.write_text("preserve")
        link = self.root / "link"
        link.symlink_to(self.root / "missing")
        for target in (link, path):
            with self.assertRaises(ConflictError):
                dataset.export(self.store, target)
        self.assertTrue(link.is_symlink())
        self.assertFalse(link.exists())
        self.assertEqual(path.read_text(), "preserve")
        before = set(self.root.iterdir())
        with patch.object(dataset.os, "fsync", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                dataset.export(self.store, self.root / "partial")
        self.assertEqual(before, set(self.root.iterdir()))

    def test_failed_stream_never_publishes_partial_jsonl(self):
        path = self.root / "partial.jsonl"
        before = set(self.root.iterdir())

        def interrupted():
            yield {"version": dataset.VERSION}
            raise ValidationError("invalid next observation")

        with self.assertRaises(ValidationError):
            dataset._write_new(path, interrupted())
        self.assertEqual(before, set(self.root.iterdir()))

    def test_model_diagnostics_do_not_emit_weights(self):
        rows = [dict(row, scope="scope", group="group", seconds=1, run_id=str(i), unit_id="unit",
                     adapter="codex", model="fixture", effort="high", cli_version="1", task_family="report",
                     role="author", dimensions=["mechanical_execution"])
                for i, row in enumerate(fixtures.AdvisorTests().examples())]
        with patch.object(dataset, "_read", return_value=nullcontext(({}, rows))):
            report = dataset.status(self.store)
        self.assertEqual(report["ml_status"], {"validated": 1})
        self.assertIn("brier", report["groups"][0]["ml"])
        self.assertNotIn("weights", json.dumps(report))
