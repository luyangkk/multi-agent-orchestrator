"""File-level fixtures for the structured CLI output used by both trial runners."""
import json
from pathlib import Path
import tempfile
import unittest

from mao.orchestration.automation_io import MAX_JSON_BYTES, worker_usage
from mao.orchestration.metering import estimate


class WorkerUsageTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "worker.log"
        self.warning = '[claude-code:unrecognized_model] {"model":"alias","query_source":"cli"}\n'
        self.claude = {
            "type": "result", "subtype": "success", "is_error": False, "modelUsage": {"alias": {}},
            "usage": {"input_tokens": 10, "output_tokens": 8, "cache_read_input_tokens": 12,
                      "cache_creation_input_tokens": 3, "output_tokens_details": {"thinking_tokens": 5}},
        }
        self.agy = {
            "conversation_id": "local-example", "status": "SUCCESS", "response": "private response",
            "usage": {"input_tokens": 10, "cache_read_tokens": 30, "output_tokens": 8,
                      "thinking_tokens": 6, "total_tokens": 18},
        }

    def read(self, adapter, content, **options):
        self.path.write_text(content, encoding="utf-8")
        return worker_usage(adapter, self.path, structured=True, **options)

    def test_claude_model_warning_is_bound_to_the_result_and_requested_model(self):
        raw = self.warning + json.dumps(self.claude, indent=2)
        counted = self.read("claude", raw, requested_model="alias")
        self.assertEqual(counted, self.read("claude", json.dumps(self.claude)))
        self.assertEqual(counted, {"source": "claude_json", "reported": True, "served_model": "alias",
                                   "input_tokens": 25, "total_input_tokens": 25, "output_tokens": 8,
                                   "cached_input_tokens": 12, "cache_read_input_tokens": 12,
                                   "cache_creation_input_tokens": 3, "reasoning_tokens": 5})
        self.assertFalse(self.read("claude", raw, requested_model="other")["reported"])
        for changes in ({"type": "message"}, {"subtype": "error"}, {"is_error": True}, {"modelUsage": {}},
                        {"modelUsage": {"other": {}}}, {"modelUsage": {"alias": {}, "second": {}}}):
            with self.subTest(changes=changes):
                data = self.warning + json.dumps({**self.claude, **changes})
                self.assertFalse(self.read("claude", data)["reported"])

    def test_agy_counts_add_separate_cache_reads_once_and_include_thinking_in_output(self):
        usage = self.read("agy", json.dumps(self.agy))
        self.assertEqual(usage, {"source": "agy_json", "reported": True, "input_tokens": 40,
                                 "total_input_tokens": 40, "output_tokens": 8, "cached_input_tokens": 30,
                                 "cache_read_input_tokens": 30, "reasoning_tokens": 6})
        rate = {"provider": "agy", "model": "example", "input": 2, "output": 5, "cache_read": 1}
        prices = {"rates": [rate], "as_of": "2027-01-01"}
        workers = [{**usage, "adapter": "agy", "requested_model": "example"}]
        self.assertEqual(estimate(prices, workers, [], {}, 1)["estimated_total"], 0.00009)
        rate["cache_write"] = 2
        self.assertIsNone(estimate(prices, workers, [], {}, 1)["estimated_total"])

    def test_agy_command_denial_requires_corroborating_fields(self):
        line = ('agy: no output produced — a tool required the "command" permission that headless mode '
                'cannot prompt for, so it was auto-denied.\r\n')
        denied = {**self.agy, "response": "", "denied_actions": [{"action": "command", "display_name": "Bash"}]}
        self.assertTrue(self.read("agy", line + json.dumps(denied))["reported"])
        for changes in ({"response": "answer"}, {"denied_actions": []}, {"denied_actions": [None]},
                        {"denied_actions": [{"action": "other"}]}, {"status": "ERROR"}):
            with self.subTest(changes=changes):
                self.assertFalse(self.read("agy", line + json.dumps({**denied, **changes}))["reported"])

    def test_unrecognized_or_incomplete_logs_remain_unknown(self):
        for adapter, report in (("claude", self.claude), ("agy", self.agy)):
            raw = json.dumps(report)
            for invalid in ("info\n" + raw, raw + "\n" + raw, raw + "trailing",
                            raw.replace('"usage":', '"usage": {}, "usage":'), raw + " " * MAX_JSON_BYTES,
                            self.warning + self.warning + raw, self.warning + "{", raw[:-1]):
                with self.subTest(adapter=adapter, prefix=invalid[:25]):
                    self.assertEqual(self.read(adapter, invalid), {"source": adapter + "_json", "reported": False})
            self.path.write_text(raw, encoding="utf-8")
            self.assertFalse(worker_usage(adapter, self.path)["reported"])
        self.assertFalse(self.read("agy", self.warning + json.dumps(self.agy))["reported"])
        self.assertFalse(self.read("claude", json.dumps(self.agy))["reported"])
        for invalid in ('{"model":"alias","model":"alias"}', '{"model":"alias","query_source":true}',
                        '{"model":"alias","unexpected":0}', '{"model":"alias"} extra'):
            raw = "[claude-code:unrecognized_model] " + invalid + "\n" + json.dumps(self.claude)
            self.assertFalse(self.read("claude", raw)["reported"])
        for invalid in ({"conversation_id": ""}, {"status": "FAILURE"}, {"usage": None}):
            self.assertFalse(self.read("agy", json.dumps({**self.agy, **invalid}))["reported"])

    def test_native_agy_requires_complete_totals_and_preserves_optional_counts(self):
        for field in ("cache_read_tokens", "total_tokens", "input_tokens", "output_tokens"):
            with self.subTest(field=field):
                filtered = {k: v for k, v in self.agy["usage"].items() if k != field}
                self.assertFalse(self.read("agy", json.dumps({**self.agy, "usage": filtered}))["reported"])
        zero = dict(input_tokens=0, total_tokens=0, output_tokens=0, cache_read_tokens=0)
        result = self.read("agy", json.dumps({**self.agy, "usage": zero}))
        self.assertTrue(result["reported"])
        self.assertNotIn("reasoning_tokens", result)
        alias = self.path.with_name("alias")
        alias.symlink_to(self.path)
        self.assertFalse(worker_usage("agy", alias, structured=True)["reported"])

    def test_contradictory_or_malformed_counters_remain_unknown(self):
        for adapter, report, variants in (
            ("agy", self.agy, [{"input_tokens": True}, {"total_tokens": 48}, {"thinking_tokens": 9},
                               {"cache_read_tokens": -1}, {"cache_read_tokens": 10**12 + 1},
                               {"cached_input_tokens": 1}, {"output_tokens": "8"}]),
            ("claude", self.claude, [{"cached_input_tokens": 1}, {"reasoning_tokens": 4},
                                     {"output_tokens_details": {"thinking_tokens": True}}]),
        ):
            for fields in variants:
                with self.subTest(adapter=adapter, fields=fields):
                    data = {**report, "usage": {**report["usage"], **fields}}
                    self.assertFalse(self.read(adapter, json.dumps(data))["reported"])
