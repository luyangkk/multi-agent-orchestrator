"""Portable TaskSpec templates loaded from packaged JSON."""

from __future__ import annotations

from copy import deepcopy
from functools import lru_cache
from importlib.resources import files
import json
from typing import Any

from mao import outcome
from mao.errors import ValidationError


@lru_cache(maxsize=1)
def _templates() -> dict[str, Any]:
    templates = outcome.parse_json(files("mao.data").joinpath("outcome-profiles.json").read_text(encoding="utf-8"))
    for name, template in templates.items():
        _validate_template(name, template)
    return templates


def _get_template(name: str) -> dict[str, Any] | None:
    template = _templates().get(name)
    return deepcopy(template) if template is not None else None


def _validate_template(name: str, template: Any) -> None:
    outcome._identifier(name, "profile name")
    outcome._object(template, "profile template", "workspace required_outcomes checks", "allow_no_op partial_policy risk")
    outcome._object(template["workspace"], "profile workspace", "kind access")
    raw, _ = outcome.canonical_task_spec(_bind(template, name, "workspace"))
    spec = json.loads(raw)
    items = spec["required_outcomes"]
    if len(items) != 1 or not any(check["required"] for check in spec["checks"]):
        raise ValidationError("A built-in profile requires one outcome and an independent check")
    item = items[0]
    kind = item["kind"]
    expected_params = {"collector": "structured"} if kind == "structured" else {}
    if (
        kind not in ("file_set", "git_diff", "structured")
        or item.get("params", {}) != expected_params
        or any(check["kind"] not in ("reviewer", "human") or check.get("params") for check in spec["checks"])
    ):
        raise ValidationError("Profile templates may only name portable collectors and checks")


def _bind(template: dict[str, Any], name: str, workspace_ref: str) -> dict[str, Any]:
    return {
        **template, "family": name, "profile": name,
        "workspace": {**template["workspace"], "ref": workspace_ref},
    }


def list_profiles() -> list[str]:
    return sorted(_templates())


def render_profile(name: str, workspace_ref: str) -> dict[str, Any]:
    template = _get_template(name)
    if template is None:
        raise ValidationError(f"Unknown TaskSpec profile {name!r}")
    outcome._identifier(workspace_ref, "workspace ID")
    raw, _ = outcome.canonical_task_spec(_bind(template, name, workspace_ref))
    return json.loads(raw)


def validate_profile(spec: dict[str, Any]) -> None:
    """Enforce the minimum contract of a built-in label on a canonical TaskSpec."""
    name = spec.get("profile")
    if name is None:
        return
    template = _get_template(name)
    if template is None:
        raise ValidationError(f"Unknown TaskSpec profile {name!r}")
    for key, value in template["workspace"].items():
        if spec["workspace"][key] != value:
            raise ValidationError(f"Profile {name!r} requires workspace.{key}={value!r}")
    for field in ("required_outcomes", "checks"):
        by_id = {item["id"]: item for item in spec[field]}
        for expected in template[field]:
            actual = by_id.get(expected["id"], {})
            params = expected.get("params", {})
            if any(actual.get(key) != value for key, value in expected.items() if key != "params") or any(
                actual.get("params", {}).get(key) != value for key, value in params.items()
            ):
                raise ValidationError(f"Profile {name!r} requires {field} entry {expected['id']!r}")
    if outcome.RISKS.index(spec["risk"]) < outcome.RISKS.index(template.get("risk", "low")):
        raise ValidationError(f"TaskSpec risk is below profile {name!r}'s minimum")
