"""Bounded local source inventory for explicit, role-scoped handoffs."""

from __future__ import annotations

import ast
import json
from pathlib import Path

from mao.errors import ValidationError
from mao.orchestration.automation_io import read_text
from mao.orchestration.schema import digest, require, strings, validate_contract
from mao.orchestration.templates import ROLES


def _python_facts(source):
    try:
        tree = ast.parse(source)
    except (SyntaxError, RecursionError, ValueError):
        return {"parsed": False}
    imports = set()
    definitions = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imports.add("." * node.level + (node.module or ""))
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            definitions.append((node.lineno, node.name))
    return {"parsed": True, "imports": sorted(imports)[:32], "symbols": sorted(definitions)[:32],
            "test_functions": sum(name.startswith("test_") for _, name in definitions),
            "truncated": len(imports) > 32 or len(definitions) > 32}


def _resolve(path):
    try:
        return path.resolve(strict=True)
    except (FileNotFoundError, NotADirectoryError, RuntimeError) as exc:
        raise ValidationError("Scouting requires existing, resolvable source paths") from exc


def scout(contract, files, roles):
    contract = validate_contract(contract)
    strings(roles, "handoff roles", minimum=1)
    require(set(roles) <= set(ROLES), "Unknown handoff role")
    require(1 <= len(files) <= 16, "Select 1..16 source files")
    scope = contract["scope"]
    require("files" in scope["tools"], "Scouting requires file access")
    roots = [_resolve(Path(path)) for path in scope["read_paths"]]
    items = []
    seen = set()
    for filename in files:
        path = Path(filename).absolute()
        require(not path.is_symlink() and path.is_file(), "Select a regular source file")
        path = _resolve(path)
        require(any(path == root or root in path.parents for root in roots), "Source outside contract read paths")
        require(path not in seen, "Duplicate source file")
        seen.add(path)
        source = read_text(path, max_bytes=256 * 1024)
        facts = {"lines": len(source.splitlines()), "text_digest": digest(source)}
        if path.suffix == ".py":
            facts.update(_python_facts(source))
        content = json.dumps(facts, ensure_ascii=False, sort_keys=True)
        require(len(content) <= 8000, "Source inventory exceeds the per-file handoff budget")
        items.append({"id": "scout-" + digest(str(path))[:20], "source": str(path), "kind": "fact",
                      "status": "unverified", "priority": 80, "sensitivity": scope["sensitivity"], "content": content})
    return {"items": items, "by_role": {role: [item["id"] for item in items] for role in roles}}
