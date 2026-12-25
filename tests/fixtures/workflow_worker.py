"""Offline worker fixture; no model calls, network access, or repository edits."""

import hashlib
import json
import os
from pathlib import Path
import sys


result_path = Path(os.environ["MAO_RESULT_FILE"])
brief = Path(os.environ["MAO_BRIEF_PATH"]).read_bytes()
brief_digest = hashlib.sha256(brief).hexdigest()
if "--corrupt" in sys.argv:
    brief_digest = "0" * 64
result_path.write_text(json.dumps({
    "node": sys.argv[1], "brief_sha256": brief_digest, "fixture": "offline-only",
}), encoding="utf-8")
dispatch_id = os.environ["MAO_DISPATCH_ID"]
launch_token = os.environ["MAO_LAUNCH_TOKEN"]
if "--omit-receipt" not in sys.argv:
    Path(os.environ["MAO_RECEIPT_FILE"]).write_text(json.dumps({
        "dispatch_id": dispatch_id, "launch_token": launch_token, "outcome": "succeeded",
        "summary": "Offline validation fixture completed.", "files_changed": ["result.json"],
        "remaining_work": "",
    }), encoding="utf-8")
(result_path.parent / f"{dispatch_id}.outcome.json").write_text(json.dumps({
    "dispatch_id": dispatch_id, "launch_token": launch_token, "completion": "complete",
    "declaration": {"items": [{"id": "report", "ref": "result.json"}]},
}), encoding="utf-8")
