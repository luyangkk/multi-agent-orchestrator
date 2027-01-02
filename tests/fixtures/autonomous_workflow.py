"""Offline JSON gateway, independent checker and adapter; no real model calls."""

import hashlib
import json
import os
from pathlib import Path
import sys
import time


def checksum(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                     separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def pilot_report(case, node, brief):
    if case == "pilot-complex":
        payload = brief.split("\n## Source data", 1)[1].split("\n\n", 1)[1]
        items, _ = json.JSONDecoder().raw_decode(payload)
        waits = []
        if node == "review":
            assert all(item["kind"] == "artifact" for item in items)
            return {"reviewed": True}
        sources = {}
        for item in items:
            if node == "synthesize":
                assert item["kind"] == "artifact"
                sources.update(json.loads(json.loads(item["content"])["summary"]))
            else:
                assert item["kind"] == "evidence"
                if node in ("slice-a", "slice-b") and item["id"] != "ledger-" + node[-1]:
                    continue
                if os.environ.get("MAO_PILOT_LEDGER_WAIT"):
                    start = time.monotonic()
                    time.sleep(4)
                    waits.append([item["id"], start, time.monotonic()])
                sources.update(json.loads(item["content"]))
        if waits:
            Path(os.environ["MAO_BRIEF_PATH"]).with_name("ledger-waits.json").write_text(json.dumps(waits))
        if node in ("slice-a", "slice-b"):
            key = node[-1]
            return {key: sources[key]}
        assert set(sources) == {"a", "b"}
        return {"sources": sources, "total_count": sum(item["count"] for item in sources.values()),
                "conflict": sorted({item["budget"] for item in sources.values()})}
    return {"total": sum((2, 3, 5))}


def print_proposal(proposal):
    if "unapproved-source" in sys.argv:
        proposal["nodes"][-1]["evidence_ids"] = ["ledger-b"]
    if "oversized-source-task" in sys.argv:
        proposal["nodes"][0]["instruction"] += " x" * 3500
    print(json.dumps(proposal))


if "planner" in sys.argv:
    request = json.load(sys.stdin)
    if "source-evidence" in sys.argv:
        assert request["required_source_ids_by_role"]["worker"] == ["ledger-a", "ledger-b"]
        assert "private-ledger-" not in json.dumps(request)
        assert all(set(event) == {"node", "dispatch_id", "failure_class"}
                   for event in request["failure_evidence"])
    if "malformed" in sys.argv:
        print('{"not": "a proposal"}')
    elif request["current_plan"] is None:
        proposal = request["output_example"]
        if "improvement" in sys.argv:
            proposal["template"] = "improvement"
            example = proposal["nodes"][0]
            proposal["nodes"] = [
                {**example, "id": name, "role": role, "depends_on": parents}
                for name, role, parents in (
                    ("draft", "worker", []), ("evaluate", "critic", ["draft"]),
                    ("revise", "worker", ["evaluate"]), ("review", "reviewer", ["revise"]),
                )
            ]
        print_proposal(proposal)
    else:
        plan = request["current_plan"]
        failed = {name for name, state in request["snapshot"]["nodes"].items() if state["status"] == "failed"}
        replacements = {name: name + "-repair" for name in failed}
        nodes = []
        for node in plan["nodes"]:
            value = dict(node)
            value["id"] = replacements.get(node["id"], node["id"])
            value["depends_on"] = [replacements.get(name, name) for name in node["depends_on"]]
            if node["id"] in failed:
                value["instruction"] += " Repair the failed evidence using the independent checker feedback."
            nodes.append(value)
        template = plan["template"]
        if "escalate" in sys.argv:
            template = "improvement"
            example = plan["nodes"][0]
            nodes = [{**example, "id": name, "role": role, "depends_on": parents}
                     for name, role, parents in (
                         ("draft", "worker", []), ("evaluate", "critic", ["draft"]),
                         ("revise", "worker", ["evaluate"]), ("review", "reviewer", ["revise"]),
                     )]
        print_proposal({"template": template, "rationale": "Repair the rejected result, preserving acceptance.",
                        "nodes": nodes})
elif "verifier" in sys.argv:
    request = json.load(sys.stdin)
    passed = True
    if request["phase"] == "node":
        directory = Path(request["task_dir"])
        result = json.loads(Path(request["result_file"]).read_text())
        expected = hashlib.sha256((directory / "TASK.md").read_bytes()).hexdigest()
        passed = result["summary"] == expected
    else:
        for item in request["artifacts"]["items"]:
            assert item["kind"] == "artifact"
            result = json.loads(Path(item["source"]).read_text())
            brief_path = request.get("task_outputs", {}).get(item["producer"], {}).get(
                "brief_path", str(Path(item["source"]).with_name("TASK.md")))
            expected = hashlib.sha256(Path(brief_path).read_bytes()).hexdigest()
            passed = passed and result["summary"] == expected
    if "coding" in sys.argv:
        root = request["workspace"]["root"] if request["phase"] == "node" else request["delivery"]["root"]
        allowed = ("VALUE = 2\n", "VALUE = 3\n") if "conflict-inputs" in sys.argv else ("VALUE = 2\n",)
        passed = passed and (Path(root) / "code.py").read_text() in allowed
    if any(name.startswith("pilot-") for name in request["criteria"]):
        passed = True  # The held-out checker, not this fixture, scores the domain report.
    if "fail-run" in sys.argv and request["phase"] == "run":
        passed = False
    if "unsafe-verifier" in sys.argv:
        passed = True
    subject = "0" * 64 if "stale" in sys.argv else request["subject_digest"]
    criteria = [{"id": name, "verdict": "pass" if passed else "fail",
                 "evidence": "Read the result and independently hashed TASK.md."} for name in request["criteria"]]
    if "unverified-evidence" in sys.argv:
        next(item for item in criteria if item["id"] == "evidence")["verdict"] = "unverified"
    print(json.dumps({"subject_digest": subject, "summary": "Recomputed each actual TASK.md digest.",
                      "criteria": criteria}))
else:
    path = Path(os.environ["MAO_RESULT_FILE"])
    brief = Path(os.environ["MAO_BRIEF_PATH"])
    context_path = brief.with_name("context.json")
    if not context_path.exists() and os.environ.get("MAO_PILOT_LEDGER_WAIT"):
        context = {"brief": brief.read_text()}
        result = {"node_id": "execute", "criteria": [{"id": "pilot-complex"}]}
    else:
        context = json.loads(context_path.read_text())
        result = context["result_example"]
    if "codex-usage-fixture" in context["brief"] and result["node_id"] == "execute":
        assert '"evidence": [{"source": "...", "observation": "..."}]' in sys.argv[-1]
        print("fixture stderr", file=sys.stderr)
        for input_tokens, output_tokens, cached in ((10, 0, 2), (20, 3, 0)):
            print(json.dumps({"type": "turn.completed", "usage": {
                "input_tokens": input_tokens, "output_tokens": output_tokens, "cached_input_tokens": cached,
            }}))
    runtime_failure = "worker-a" in sys.argv or (
        "runtime-quota-always" in context["brief"] and "worker-b" in sys.argv
    )
    pilot = next((item["id"] for item in result["criteria"] if item["id"].startswith("pilot-")), None)
    node = result["node_id"]
    if (pilot == "pilot-fault" and node in ("execute", "slice-a")) or (
        runtime_failure and "runtime-quota" in context["brief"]
    ):
        print("HTTP 429 rate limit exceeded", file=sys.stderr)
        raise SystemExit(1)
    if runtime_failure and "runtime-infra" in context["brief"]:
        print("permission denied by runtime fixture", file=sys.stderr)
        raise SystemExit(1)
    coding = (Path.cwd() / ".git").exists()
    changed = []
    if coding and result["node_id"] != "review":
        value = 3 if "source-conflict" in context["brief"] and result["node_id"] == "slice-b" else 2
        (Path.cwd() / "code.py").write_text(f"VALUE = {value}\n")
        changed.append("code.py")
        if "source-scope-escape" in context["brief"]:
            (Path.cwd() / "outside.txt").write_text("Not approved")
            changed.append("outside.txt")
    if "tamper-brief" in context["brief"] and result["node_id"] == "execute":
        Path(os.environ["MAO_BRIEF_PATH"]).write_text("An unauthorized replacement task.")
    result["summary"] = hashlib.sha256(Path(os.environ["MAO_BRIEF_PATH"]).read_bytes()).hexdigest()
    if any(item["id"] == "command-index" for item in result["criteria"]):
        contract, _ = json.JSONDecoder().raw_decode(context["brief"].split("## Original contract\n\n")[1])
        groups = json.loads(contract["request"].splitlines()[-1])
        result["summary"] = ",".join(sorted(
            group + "/" + name for group, rows in groups.items()
            for name in rows["parser"] if name not in rows["index"]
        )) or "NONE"
    if pilot:
        argv = sys.argv[1:]
        assert argv[:3] == ["exec", "--sandbox", "workspace-write"]
        assert Path.cwd() == Path(argv[argv.index("-C") + 1]).resolve()
        assert "sandbox_workspace_write.network_access=false" in argv
        roots = json.loads(next(arg.split("=", 1)[1] for arg in argv
                                if arg.startswith("sandbox_workspace_write.writable_roots=")))
        assert str(Path(os.environ["MAO_RECEIPT_FILE"]).parent) in roots
        assert not Path(os.environ["MAO_RECEIPT_FILE"]).is_relative_to(Path.cwd())
        assert "sandbox_workspace_write.exclude_slash_tmp=true" in argv
        assert "sandbox_workspace_write.exclude_tmpdir_env_var=true" in argv
        assert os.environ.get("MAO_PILOT_TEST_MARKER") == "synthetic-env"
        report = pilot_report(pilot, node, context["brief"])
        if "pilot-wrong-report" in context["brief"]:
            report["total"] = -1
        result["summary"] = json.dumps(report, sort_keys=True)
        print(json.dumps({"type": "turn.completed", "usage": {"input_tokens": 12, "output_tokens": 3}}))
    if result["node_id"] == "execute" and ("reject-initial" in context["brief"] or
            ("reject-worker-a" in context["brief"] and "worker-a" in sys.argv)):
        result["summary"] = "incorrect claim"
    for item in result["criteria"]:
        item.update(verdict="pass", notes="Fixture claim; must be independently reproduced.",
                    evidence=[{"source": "TASK.md", "observation": "Computed the brief digest."}])
        if item["id"] == "command-index":
            item["evidence"] = [{"source": key, "observation": str(sum(len(g[key]) for g in groups.values()))}
                                for key in ("index", "parser")]
    path.write_text(json.dumps(result))
    dispatch = os.environ["MAO_DISPATCH_ID"]
    token = os.environ["MAO_LAUNCH_TOKEN"]
    Path(os.environ["MAO_RECEIPT_FILE"]).write_text(json.dumps({
        "dispatch_id": dispatch, "launch_token": token, "outcome": "succeeded",
        "summary": "Offline fixture produced a claim.", "files_changed": changed if coding else [path.name],
        "remaining_work": "",
    }))
    (Path.cwd() / (dispatch + ".outcome.json")).write_text(json.dumps({
        "dispatch_id": dispatch, "launch_token": token, "completion": "complete",
        "declaration": {"items": [
            {"id": "changes"}, {"id": "report", "ref": ".mao-workflow-report.json"},
        ] if coding else [{"id": "report", "ref": "result.json"}]},
    }))
