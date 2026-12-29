"""Held-out deterministic checks for the digest workload, not model self-evaluation."""

import hashlib
import json
from pathlib import Path
import sys


request = json.load(sys.stdin)
if "missing-audit" in sys.argv:
    raise SystemExit(2)
if request.get("phase") == "benchmark_blind_report":
    assert set(request) == {"phase", "subject_digest", "acceptance", "report"}
    expected = {
        "pilot-simple": {"total": 10}, "pilot-fault": {"total": 10},
        "pilot-complex": {"sources": {"a": {"count": 2, "budget": 7}, "b": {"count": 3, "budget": 9}},
                          "total_count": 5, "conflict": [7, 9]},
    }
    try:
        actual = json.loads(request["report"])
    except ValueError:
        actual = None
    (criterion,) = request["acceptance"]
    print(json.dumps({"subject_digest": request["subject_digest"],
                      "verdict": "pass" if actual == expected[criterion["id"]] else "fail",
                      "evidence": "Compared the task payload with the preregistered exact answer."}))
    raise SystemExit(0)
observation = request["observation"]
verdict = "unverified"
checked = []
if observation is not None:
    plan = observation["plan"]
    if plan["template"] == "solo":
        (delivery,) = plan["nodes"]
    else:
        delivery = next(node for node in plan["nodes"] if node["role"] == "reviewer")
    ancestors = set()

    def visit(name):
        if name in ancestors:
            return
        ancestors.add(name)
        node = next(item for item in observation["plan"]["nodes"] if item["id"] == name)
        for parent in node["depends_on"]:
            visit(parent)

    visit(delivery["id"])
    passed = True
    for name in sorted(ancestors):
        task_id = observation["details"][name]["task_id"]
        output = request["task_outputs"][task_id]
        try:
            report = json.loads(Path(output["result_file"]).read_text())
            expected = hashlib.sha256(Path(output["brief_path"]).read_bytes()).hexdigest()
            passed = passed and report.get("summary") == expected
            checked.append(name)
        except (OSError, ValueError):
            passed = False
    verdict = "pass" if passed else "fail"
if "unverified-audit" in sys.argv:
    verdict = "unverified"
print(json.dumps({
    "subject_digest": request["subject_digest"], "verdict": verdict,
    "evidence": "Independently reopened task briefs/results and recomputed SHA-256 for: " + ", ".join(checked),
}))
