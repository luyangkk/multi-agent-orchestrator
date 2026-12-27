"""Static provider registration and dispatch for outcome evidence."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import PurePosixPath
from types import MappingProxyType
from typing import Any, Callable, Protocol

from mao import outcome, outcome_files as files, outcome_git as git
from mao.errors import ValidationError


class WorkspaceProvider(Protocol):
    """Captures a pre-claim workspace baseline for later outcome collection."""

    def __call__(self, ctx: dict[str, Any]) -> dict[str, Any]: ...


class OutcomeCollector(Protocol):
    """Collects deterministic evidence for a required outcome item."""

    def __call__(self, ctx: dict[str, Any], item: dict[str, Any], dry: bool) -> dict[str, Any]: ...


class CheckProvider(Protocol):
    """Validates and normalizes a check verdict and its evidence notes."""

    def __call__(self, verdict: str, notes: str) -> tuple[str, str]: ...


@dataclass(frozen=True)
class Provider:
    kind: str
    version: str
    entry: Callable[..., Any]


def _registry(**entries: Callable[..., Any]) -> MappingProxyType:
    return MappingProxyType({kind: Provider(kind, "1", entry) for kind, entry in entries.items()})


def _inventory_baseline(ctx: dict[str, Any]) -> dict[str, Any]:
    root = ctx["root"]
    excluded = set(ctx["excluded"])
    if ctx["workspace_kind"] == "existing_dir":
        status = git.existing_git_status(root, excluded)
        if status is not None and status["root"] == root:
            excluded.add(".git")
    return {"inventory": files.inventory(root, ctx["identity"], excluded, files.LIMITS)}


def _git_baseline(ctx: dict[str, Any]) -> dict[str, Any]:
    separate = sorted(set(ctx.get("git_excluded", [])))
    if separate:
        probe = git.Git(ctx["root"])
        original = (ctx["prior"] or {}).get("git", {}).get("base", "HEAD")
        for path in separate:
            if ctx["prior"] is None and os.path.lexists(os.path.join(ctx["root"], path)):
                raise files.CollectionError("Separately collected Git outputs must not replace source files")
        if probe.run("ls-tree", "-r", "-z", original, "--", *separate).stdout:
            raise files.CollectionError("Separately collected Git outputs must not replace source files")
    return {"git": git.baseline(
        ctx["root"], ctx["dispatch_id"], ctx["scope"], ctx["prior"], ctx["retry_of"],
        set(ctx["excluded"]) | set(separate),
    )}


def _attribution(ctx: dict[str, Any]) -> str:
    return "declared" if ctx["workspace_kind"] == "existing_dir" else "observed"


def _file_set(ctx: dict[str, Any], item: dict[str, Any], dry: bool) -> dict[str, Any]:
    if ctx["workspace_kind"] not in ("task_dir", "existing_dir"):
        raise files.CollectionError("file_set requires a task_dir or existing_dir workspace")
    baseline = ctx["baseline"]["inventory"]
    budget = files.limits(item.get("params", {}))
    excluded = set(ctx["excluded"])
    status = None
    if ctx["workspace_kind"] == "existing_dir":
        status = git.existing_git_status(ctx["root"], excluded)
        if status is not None and status["root"] == ctx["root"]:
            excluded.add(".git")
    before = {path: value for path, value in baseline["entries"].items() if path not in excluded}
    counts = {
        "max_entries": baseline["entry_count"] - len(baseline["entries"].keys() & excluded),
        "max_files": len(before),
        "max_bytes": sum(value["size"] for value in before.values()),
    }
    for key, value in counts.items():
        if value > budget[key]:
            raise files.CollectionError(f"Workspace baseline exceeds {key}")
    inv_cache = ctx.setdefault("_file_set_inventory_cache", {})
    cache_key = (frozenset(excluded), budget["max_entries"], budget["max_files"], budget["max_bytes"])
    if cache_key not in inv_cache:
        inv_cache[cache_key] = files.inventory(ctx["root"], ctx["identity"], excluded, budget)["entries"]
    after = inv_cache[cache_key]
    changes = files.file_changes(before, after, excluded)
    if status is not None and status != git.existing_git_status(ctx["root"], set(ctx["excluded"])):
        raise files.CollectionError("Git status changed during workspace collection")
    payload = {
        "changes": changes, "baseline_sha256": outcome.digest(before), "inventory_sha256": outcome.digest(after),
        "git_status": status, "no_change": not changes,
    }
    return _add_attribution(ctx, item, payload, changes)


def _add_attribution(
    ctx: dict[str, Any], item: dict[str, Any], payload: dict[str, Any], changes: list[dict[str, Any]],
) -> dict[str, Any]:
    reported = set()
    for path in ctx["reported_paths"] | ({item["ref"]} if item.get("ref") else set()):
        relative = os.path.relpath(path, ctx["root"]) if os.path.isabs(path) else path
        reported.add(os.path.normpath(relative))
    actual = {change["path"] for change in changes}
    return {
        **payload, "attribution": _attribution(ctx), "access": ctx["access"],
        "declared_paths": sorted(reported), "undeclared_paths": sorted(actual - reported),
        "declared_paths_without_change": sorted(reported - actual),
    }


def _git_diff(ctx: dict[str, Any], item: dict[str, Any], dry: bool) -> dict[str, Any]:
    saved = ctx["baseline"].get("git")
    if saved is None:
        raise files.CollectionError("git_diff requires a git_worktree workspace")
    if "git_diff" not in ctx:
        ctx["git_diff"] = git.collect(
            ctx["root"], saved, ctx["dispatch_id"], ctx["scope"],
            set(ctx["excluded"]) | set(ctx.get("git_excluded", [])), dry=dry,
        )
    payload = ctx["git_diff"]
    return _add_attribution(ctx, item, payload, payload["incremental"]["changes"])


def _structured(ctx: dict[str, Any], item: dict[str, Any], dry: bool) -> dict[str, Any]:
    params = item.get("params", {})
    rel = params.get("path", item.get("ref"))
    if not isinstance(rel, str) or (item.get("ref") and rel != item["ref"]):
        raise files.CollectionError("Structured collector requires a declared or configured JSON path")
    payload = files.read_structured(ctx["root"], ctx["identity"], rel, set(ctx["excluded"]), files.limits(params))
    return {**payload, "attribution": _attribution(ctx), "access": ctx["access"]}


def _recorded_verdict(verdict: str, notes: str) -> tuple[str, str]:
    if verdict not in outcome.REVIEW_VERDICTS or not notes.strip():
        raise ValidationError("Check providers require a verdict and evidence notes")
    return verdict, notes


WORKSPACES = _registry(task_dir=_inventory_baseline, existing_dir=_inventory_baseline, git_worktree=_git_baseline)
COLLECTORS = _registry(file_set=_file_set, git_diff=_git_diff, structured=_structured)
CHECKS = _registry(
    contract=_recorded_verdict, reviewer=_recorded_verdict, human=_recorded_verdict, mock=_recorded_verdict,
)


def describe() -> dict[str, list[dict[str, Any]]]:
    from mao.adapters import describe_adapter
    from mao.effects import KINDS, READBACK_COLLECTOR
    from mao.models import ADAPTER_NAMES

    registries = {"workspace": WORKSPACES, "collector": COLLECTORS, "check": CHECKS}
    descriptions = {
        category: [{"kind": entry.kind, "version": entry.version} for entry in registry.values()]
        for category, registry in registries.items()
    }
    descriptions["effect_readback"] = [{"kind": READBACK_COLLECTOR, "version": "1", "entrypoint": "effect readback"}]
    descriptions["launcher"] = [{"kind": name, **describe_adapter(name).to_dict()} for name in ADAPTER_NAMES]
    descriptions["effect_executor"] = [
        {"kind": kind, "configured_by": "caller" if kind == "broker" else "built-in fixture"} for kind in KINDS
    ]
    return descriptions


def collector_for(item: dict[str, Any], claim: dict[str, Any] | None = None) -> Provider | None:
    params = item.get("params", {})
    name = params.get("collector", item["kind"])
    if not isinstance(name, str):
        raise ValidationError("Outcome collector must be a provider name")
    if item["kind"] in COLLECTORS and name != item["kind"]:
        raise ValidationError(f"Outcome kind {item['kind']!r} fixes its built-in collector")
    if name == "structured" and "collector" not in params and not (params.get("path") or (claim or {}).get("ref")):
        # A structured TaskSpec can still receive external observations without a local JSON source.
        return None
    return COLLECTORS.get(name)


def git_exclusions(spec: dict[str, Any]) -> list[str]:
    items = {item["id"]: item for item in spec["required_outcomes"]}
    selected = None
    for item in items.values():
        requested = item.get("params", {}).get("exclude_outcomes")
        if item["kind"] != "git_diff":
            if requested is not None:
                raise ValidationError("exclude_outcomes is only supported by git_diff")
            continue
        requested = [] if requested is None else requested
        if not isinstance(requested, list) or len(requested) > 32 or any(
            not isinstance(key, str) for key in requested
        ) or len(set(requested)) != len(requested):
            raise ValidationError("exclude_outcomes must list distinct required structured outcomes")
        paths = []
        for key in requested:
            other = items.get(key, {})
            path = other.get("params", {}).get("path")
            if other.get("kind") != "structured" or not isinstance(path, str):
                raise ValidationError("Git exclusions require separately collected structured outcomes with fixed paths")
            relative = PurePosixPath(path)
            if (not relative.parts or relative.is_absolute() or ".." in relative.parts
                    or "\\" in path or "\0" in path or relative.parts[0].lower() == ".git" or str(relative) != path):
                raise ValidationError("Separately collected outcome paths must be literal workspace-relative files")
            paths.append(path)
        if selected is not None and sorted(paths) != selected:
            raise ValidationError("All Git collectors must use the same separately collected outcomes")
        selected = sorted(paths)
    return selected or []


def capture(ctx: dict[str, Any]) -> dict[str, Any] | None:
    provider = WORKSPACES.get(ctx["provider"])
    if provider is None or ctx["host"] != "local":
        return None
    if (provider.kind, provider.version) != (ctx["workspace_kind"], ctx["provider_version"]):
        raise ValidationError("Workspace provider kind or version does not match its registration")
    try:
        return provider.entry(ctx)
    except (files.CollectionError, ValidationError) as exc:
        if provider.kind == "git_worktree":
            raise
        return {"error": str(exc)}


def observe(ctx: dict[str, Any], item: dict[str, Any], provider: Provider, *, dry: bool) -> dict[str, Any]:
    if ctx.get("identity_error"):
        raise files.CollectionError(ctx["identity_error"])
    if ctx["baseline"] is None:
        raise files.CollectionError("No pre-claim collector baseline; a new dispatch is required")
    if ctx["baseline"].get("error") and provider.kind != "structured":
        raise files.CollectionError(ctx["baseline"]["error"])
    return provider.entry(ctx, item, dry)


def check(kind: str, verdict: str, notes: str) -> tuple[str, str]:
    provider = CHECKS.get(kind)
    return provider.entry(verdict, notes) if provider else (verdict, notes)
