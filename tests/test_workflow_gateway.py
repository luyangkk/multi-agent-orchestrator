from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from mao.errors import BlockedError, ValidationError
from mao.orchestration.model_gateway import (
    ENDPOINTS, NoRedirect, decode, post, proposal_schema, request_payload, validate_gateway,
)
from mao.orchestration.planning import create_plan, planner_request
from mao.orchestration.schema import example_contract


class NativeGatewayTests(unittest.TestCase):
    def setUp(self):
        self.contract = example_contract()
        self.request = planner_request(self.contract)
        self.proposal = self.request["output_example"]
        self.config = {"provider": "openai", "model": "explicit-model", "api_key_env": "MAO_TEST_API_KEY",
                       "max_output_tokens": 2000}

    def body(self, provider):
        if provider == "openai":
            return {"status": "completed", "id": "response-test", "model": "explicit-model",
                    "usage": {"input_tokens": 123, "output_tokens": 45},
                    "output": [{"type": "reasoning"}, {
                        "type": "message", "role": "assistant", "status": "completed",
                        "content": [{"type": "output_text", "text": json.dumps(self.proposal)}],
                    }]}
        return {"type": "message", "role": "assistant", "stop_reason": "end_turn",
                "id": "message-test", "model": "explicit-model",
                "usage": {"input_tokens": 123, "output_tokens": 45, "cache_read_input_tokens": 10},
                "content": [{"type": "text", "text": json.dumps(self.proposal)}]}

    def test_native_schema_keeps_all_node_fields_and_disallows_extra_authority(self):
        schema = proposal_schema()
        self.assertFalse(schema["additionalProperties"])
        node = schema["properties"]["nodes"]["items"]
        self.assertFalse(node["additionalProperties"])
        self.assertEqual(set(node["required"]),
                         {"id", "role", "instruction", "depends_on", "acceptance_ids", "evidence_ids"})
        payload = request_payload(self.config, self.request)
        self.assertFalse(payload["store"])
        self.assertTrue(payload["text"]["format"]["strict"])
        self.assertNotIn("tools", payload)
        self.assertNotIn("temperature", payload)
        self.assertNotIn("api_key_env", json.dumps(payload))

    def test_both_provider_envelopes_retain_usage_and_compile_normally(self):
        for provider in ENDPOINTS:
            with self.subTest(provider=provider):
                config = dict(self.config, provider=provider)
                if provider == "anthropic":
                    config["api_version"] = "2023-06-01"
                    self.assertEqual(request_payload(config, self.request)["max_tokens"], 2000)
                validate_gateway(config)
                response = decode(config, self.body(provider))
                self.assertEqual(create_plan(self.contract, response["response"])["template"], "direct")
                self.assertEqual(response["usage"]["input_tokens"], 123)
                self.assertEqual(response["usage"]["output_tokens"], 45)
                self.assertTrue(response["usage"]["reported"])

    def test_refusal_truncation_and_nontext_are_not_success_but_keep_usage(self):
        invalid = []
        value = self.body("openai")
        value["status"] = "incomplete"
        invalid.append(("openai", value))
        value = self.body("openai")
        value["output"][1]["content"] = [{"type": "refusal", "refusal": "No"}]
        invalid.append(("openai", value))
        value = self.body("anthropic")
        value["stop_reason"] = "max_tokens"
        invalid.append(("anthropic", value))
        value = self.body("anthropic")
        value["content"] = [{"type": "tool_use", "name": "unapproved"}]
        invalid.append(("anthropic", value))
        for provider, value in invalid:
            response = decode(dict(self.config, provider=provider), value)
            self.assertIn("error", response)
            self.assertEqual(response["usage"]["input_tokens"], 123)
            self.assertNotIn("response", response)

    def test_policy_rejects_secret_values_endpoint_override_and_invalid_types(self):
        for changes in ({"provider": []}, {"api_key_env": 123}, {"api_key_env": "key with spaces"},
                        {"endpoint": "http://other.invalid"}, {"max_output_tokens": True},
                        {"provider": "anthropic"}):
            with self.subTest(changes=changes), self.assertRaises(ValidationError):
                validate_gateway(dict(self.config, **changes))

    def test_credentials_only_enter_headers_and_never_payload(self):
        class Response:
            def __enter__(inner):
                return inner

            def __exit__(inner, *args):
                pass

            def geturl(inner):
                return ENDPOINTS["openai"]

            def read(inner, maximum):
                return json.dumps(self.body("openai")).encode()

        with patch.dict(os.environ, MAO_TEST_API_KEY="private-test-secret"):
            with patch("mao.orchestration.model_gateway.build_opener") as factory:
                factory.return_value.open.return_value = Response()
                result = post(self.config, self.request, 5)
                call = factory.return_value.open.call_args
                request = call.args[0]
                self.assertEqual(request.get_header("Authorization"), "Bearer private-test-secret")
                self.assertNotIn(b"private-test-secret", request.data)
                self.assertEqual(call.kwargs["timeout"], 5)
                self.assertEqual(result["status"], "completed")

    def test_transport_failures_are_sanitized_without_retries(self):
        failures = [HTTPError(ENDPOINTS["openai"], 429, "secret body", {}, None),
                    URLError("sensitive-host/private-test-secret")]
        for failure in failures:
            with patch.dict(os.environ, MAO_TEST_API_KEY="private-test-secret"):
                with patch("mao.orchestration.model_gateway.build_opener") as factory:
                    factory.return_value.open.side_effect = failure
                    with self.assertRaises(BlockedError) as raised:
                        post(self.config, self.request, 5)
                    self.assertNotIn("secret", str(raised.exception))
                    self.assertEqual(factory.return_value.open.call_count, 1)
        with self.assertRaises(BlockedError):
            NoRedirect().redirect_request(None, None, 302, "", {}, "https://elsewhere.invalid")

    def test_gateway_subprocess_reports_missing_credentials_without_network(self):
        with tempfile.TemporaryDirectory() as directory:
            env = dict(os.environ)
            env.pop("MAO_TEST_API_KEY", None)
            result = subprocess.run(
                [sys.executable, str(Path(__file__).resolve().parents[1] /
                                     "mao/orchestration/model_gateway.py")],
                input=json.dumps({"gateway": self.config, "request": self.request, "timeout_sec": 3}),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd=directory, env=env, timeout=5,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            response = json.loads(result.stdout)
            self.assertIn("credential", response["error"]["message"])
            self.assertFalse(response["usage"]["reported"])

if __name__ == "__main__":
    unittest.main()
