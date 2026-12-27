"""Native, tool-free planning requests; credentials never enter workflow journals."""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import sys
from types import MappingProxyType
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

if __name__ == "__main__" and __package__ is None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from mao import outcome
from mao.errors import BlockedError, MaoError
from mao.orchestration.schema import canonical, clone, fields, integer, require, text
from mao.orchestration.templates import ROLES, TEMPLATES


@dataclass(frozen=True)
class GatewayProviderOps:
    """Flat provider descriptor for native planning HTTP gateways."""

    endpoint: str
    validate_config: Callable[[dict], None]
    build_payload: Callable[[dict, str, str], dict]
    build_headers: Callable[[dict, str], dict[str, str]]
    extract_text: Callable[[dict], str]


def _openai_validate(config: dict) -> None:
    require("api_version" not in config, "api_version is only supported by the Anthropic gateway")


def _anthropic_validate(config: dict) -> None:
    require(isinstance(config.get("api_version"), str)
            and re.fullmatch(r"\d{4}-\d{2}-\d{2}", config["api_version"]) is not None,
            "Anthropic planning requires an explicitly selected API version")


def _openai_payload(config: dict, system: str, data: str) -> dict:
    return {
        "model": config["model"], "instructions": system,
        "input": [{"role": "user", "content": data}], "max_output_tokens": config["max_output_tokens"],
        "store": False, "text": {"format": {
            "type": "json_schema", "name": "workflow_proposal", "strict": True, "schema": proposal_schema(),
        }},
    }


def _anthropic_payload(config: dict, system: str, data: str) -> dict:
    return {
        "model": config["model"], "system": system, "max_tokens": config["max_output_tokens"],
        "messages": [{"role": "user", "content": data}],
        "output_config": {"format": {"type": "json_schema", "schema": proposal_schema()}},
    }


def _openai_headers(_config: dict, credential: str) -> dict[str, str]:
    return {"Authorization": "Bearer " + credential}


def _anthropic_headers(config: dict, credential: str) -> dict[str, str]:
    return {"x-api-key": credential, "anthropic-version": config["api_version"]}


def _openai_extract_text(response: dict) -> str:
    require(response.get("status") == "completed", "Native planning response is incomplete or unsuccessful")
    require(isinstance(response.get("output"), list), "Native planning output is missing")
    contents = []
    for item in response["output"]:
        require(isinstance(item, dict), "Invalid native output item")
        if item.get("type") == "reasoning":
            continue
        require(item.get("type") == "message" and item.get("role") == "assistant"
                and item.get("status") == "completed", "Unexpected native output item")
        require(isinstance(item.get("content"), list), "Invalid native message content")
        contents.extend(item["content"])
    require(len(contents) == 1 and isinstance(contents[0], dict)
            and contents[0].get("type") == "output_text", "Native planning refused or returned non-text output")
    require(isinstance(contents[0].get("text"), str), "Native planning text is missing")
    return contents[0]["text"]


def _anthropic_extract_text(response: dict) -> str:
    require(response.get("stop_reason") == "end_turn", "Native planning response did not finish normally")
    require(response.get("role") == "assistant" and isinstance(response.get("content"), list),
            "Invalid native planning message")
    contents = response["content"]
    require(len(contents) == 1 and isinstance(contents[0], dict) and contents[0].get("type") == "text",
            "Native planning returned non-text output")
    require(isinstance(contents[0].get("text"), str), "Native planning text is missing")
    return contents[0]["text"]


PROVIDERS: MappingProxyType[str, GatewayProviderOps] = MappingProxyType({
    "openai": GatewayProviderOps(
        endpoint="https://api.openai.com/v1/responses",
        validate_config=_openai_validate,
        build_payload=_openai_payload,
        build_headers=_openai_headers,
        extract_text=_openai_extract_text,
    ),
    "anthropic": GatewayProviderOps(
        endpoint="https://api.anthropic.com/v1/messages",
        validate_config=_anthropic_validate,
        build_payload=_anthropic_payload,
        build_headers=_anthropic_headers,
        extract_text=_anthropic_extract_text,
    ),
})
ENDPOINTS = {name: ops.endpoint for name, ops in PROVIDERS.items()}
MAX_BYTES = 1024 * 1024


def validate_gateway(config: dict) -> dict:
    fields(config, ("provider", "model", "api_key_env", "max_output_tokens"), ("api_version",))
    require(isinstance(config["provider"], str) and config["provider"] in PROVIDERS,
            "Unsupported native planning provider")
    text(config["model"], "model", 200)
    require(isinstance(config["api_key_env"], str)
            and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", config["api_key_env"]) is not None,
            "api_key_env must name an environment variable, not contain a credential")
    integer(config["max_output_tokens"], "max_output_tokens", 256, 100000)
    PROVIDERS[config["provider"]].validate_config(config)
    return clone(config)


def proposal_schema() -> dict:
    node_properties = {
        "id": {"type": "string"}, "role": {"type": "string", "enum": list(ROLES)},
        "instruction": {"type": "string"},
        **{name: {"type": "array", "items": {"type": "string"}}
           for name in ("depends_on", "acceptance_ids", "evidence_ids")},
    }
    properties = {
        "template": {"type": "string", "enum": list(TEMPLATES)}, "rationale": {"type": "string"},
        "nodes": {"type": "array", "items": {
            "type": "object", "properties": node_properties,
            "required": list(node_properties), "additionalProperties": False,
        }},
    }
    return {"type": "object", "properties": properties, "required": list(properties), "additionalProperties": False}


def request_payload(config: dict, request: dict) -> dict:
    text(request.get("system"), "planner system")
    data = canonical({key: value for key, value in request.items() if key != "system"})
    return PROVIDERS[config["provider"]].build_payload(config, request["system"], data)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, url):
        raise BlockedError("Native planning refuses HTTP redirects")


def post(config: dict, request: dict, timeout: int) -> dict:
    credential = os.environ.get(config["api_key_env"])
    if not credential or "\r" in credential or "\n" in credential:
        raise BlockedError("Native planning credential is missing or invalid")
    payload = canonical(request_payload(config, request)).encode("utf-8")
    require(len(payload) <= MAX_BYTES, "Native planning request exceeds its byte budget")
    ops = PROVIDERS[config["provider"]]
    headers = {"Content-Type": "application/json", "Accept": "application/json",
               **ops.build_headers(config, credential)}
    operation = Request(ops.endpoint, data=payload, headers=headers, method="POST")
    try:
        with build_opener(NoRedirect()).open(operation, timeout=timeout) as response:
            require(response.geturl() == ops.endpoint, "Native planning endpoint changed")
            raw = response.read(MAX_BYTES + 1)
    except HTTPError as error:
        raise BlockedError("Native planning HTTP request failed", details={"http_status": error.code}) from None
    except (URLError, OSError, TimeoutError):
        raise BlockedError("Native planning transport failed; request outcome may be unknown") from None
    require(len(raw) <= MAX_BYTES, "Native planning response exceeds its byte budget")
    try:
        result = outcome.parse_json(raw.decode("utf-8"))
    except UnicodeError:
        raise BlockedError("Native planning response is not UTF-8 JSON") from None
    require(isinstance(result, dict), "Native planning response must be an object")
    return result


def usage_record(config: dict, response: dict) -> dict:
    usage = response.get("usage")
    result = {"provider": config["provider"], "requested_model": config["model"],
              "source": "provider_response", "reported": False}
    for key in ("id", "model"):
        value = response.get(key)
        if isinstance(value, str) and len(value) <= 200:
            result["response_id" if key == "id" else "served_model"] = value
    if not isinstance(usage, dict):
        return result
    for key in ("input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"):
        if key in usage:
            integer(usage[key], key, 0, 10**12)
            result[key] = usage[key]
    result["reported"] = "input_tokens" in result and "output_tokens" in result
    return result


def decode(config: dict, response: dict) -> dict:
    meter = usage_record(config, response)
    try:
        proposal = outcome.parse_json(PROVIDERS[config["provider"]].extract_text(response))
        fields(proposal, ("template", "rationale", "nodes"))
        return {"response": proposal, "usage": meter}
    except MaoError as error:
        return {"error": {"code": error.code, "message": error.message}, "usage": meter}


def main() -> int:
    try:
        raw = sys.stdin.buffer.read(MAX_BYTES + 1)
        require(len(raw) <= MAX_BYTES, "Native gateway input exceeds its byte budget")
        request = outcome.parse_json(raw.decode("utf-8"))
        fields(request, ("gateway", "request", "timeout_sec"))
        config = validate_gateway(request["gateway"])
        integer(request["timeout_sec"], "timeout_sec", 1, 3600)
        result = decode(config, post(config, request["request"], request["timeout_sec"]))
    except (MaoError, UnicodeError) as error:
        result = {"error": {"code": getattr(error, "code", "validation_error"),
                            "message": getattr(error, "message", "Native gateway input is not UTF-8")},
                  "usage": {"reported": False}}
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
