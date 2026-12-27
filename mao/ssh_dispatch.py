"""A coordinator dispatch backed by the normal outcome runtime over SSH."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import secrets
import shlex
import sqlite3
import subprocess
import tempfile
from typing import Any

from mao import outcome
from mao.adapters import CODEX_WEB_SEARCH_MODES, validate_ssh_host
from mao.db import MaoStore, open_store
from mao.errors import BlockedError, ConflictError, NotFoundError, ValidationError
from mao.models import (
    DEFAULT_STALL_TIMEOUT_SEC,
    DEFAULT_TIMEOUT_SEC,
    open_regular_nofollow,
    read_bounded_utf8_fd,
    utc_now_iso,
    validate_safe_id,
)
from mao.worker import WorkerManager


def _write_brief(
    brief: Path, text: str, result: Path, dispatch_id: str, receipt: str, spec: dict[str, Any],
    *, destination: Path | None = None,
) -> None:
    item = spec["required_outcomes"][0]
    example = outcome.canonical_json({
        "dispatch_id": dispatch_id, "completion": "complete", "launch_token": "<matching launch token>",
        "declaration": {"items": [{"id": item["id"], "ref": result.name}]},
    })
    with (destination or brief).open("x", encoding="utf-8") as file:
        file.write(
            f"# Task\n\n{text.rstrip()}\n\n"
            f"## Deliverable\n\nWrite your result to `{result}`.\n\n"
            f"## Completion receipt\n\nWrite a JSON receipt to `{receipt}` with `dispatch_id` "
            f"set to `{dispatch_id}`. Include `outcome` (`succeeded` or `failed`), `summary`, "
            "`files_changed` (list of paths), `remaining_work` (string), and the launch "
            "token supplied in the worker prompt or `MAO_LAUNCH_TOKEN`. Use the key `launch_token`.\n"
            f"\n## Outcome declaration\n\nWrite a separate JSON file to "
            f"`{outcome.declaration_path(brief.parent, dispatch_id)}` using this format for complete delivery. "
            "Use the supplied launch token and report the actual completion and items.\n\n"
            f"```json\n{example}\n```\n\nThe coordinator ingests, collects, reviews, and settles the outcome.\n"
        )
        if item["kind"] == "structured":
            file.write("\nWrite the result as a JSON object or array.\n")


_AGENTS = ("claude", "agy", "codex")
_PREPARED = "\x00dispatch.ssh.executor"
_REPORT = "result.md"
_MAX_TEXT = 128 * 1024
MAX_REQUEST = 1024 * 1024


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _read_text(path: Path) -> str:
    fd = open_regular_nofollow(path, os.O_RDONLY | os.O_NONBLOCK)
    return read_bounded_utf8_fd(fd, max_bytes=_MAX_TEXT, path=path)


def _absolute_remote_path(value: str, label: str) -> str:
    path = PurePosixPath(value)
    if path.anchor != "/" or not path.name or ".." in path.parts or any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValidationError(f"{label} requires an absolute remote path")
    return str(path)


def _check_spec(spec: dict[str, Any]) -> str:
    workspace = spec["workspace"]
    if (
        spec.get("profile") != "report" or workspace["kind"] != "task_dir" or workspace["access"] != "write"
        or spec["required_outcomes"] != [{"id": "report", "kind": "file_set"}]
        or spec["effects"] or spec["allow_no_op"] or "probe" in spec
    ):
        raise ValidationError("Managed SSH requires a writable report TaskSpec with one file-set report and no effects")
    return validate_safe_id(workspace["ref"], "portable TaskSpec workspace ID")


def _check_launch(options: dict[str, Any]) -> None:
    outcome._object(options, "SSH launch", "agent model effort timeout", "web_search")
    if options["agent"] not in _AGENTS:
        raise ValidationError("Managed SSH requires a MAO-owned adapter")
    if type(options["timeout"]) is not int or options["timeout"] <= 0:
        raise ValidationError("SSH worker timeout must be a positive integer")
    for key in ("model", "effort"):
        if options[key] is not None:
            outcome._text(options[key], key)
    if options.get("web_search") is not None:
        if options["agent"] != "codex":
            raise ValidationError("--web-search is supported by the Codex adapter")
        if options["web_search"] not in CODEX_WEB_SEARCH_MODES:
            raise ValidationError(
                f"Invalid Codex web_search {options['web_search']!r}; expected one of {', '.join(CODEX_WEB_SEARCH_MODES)}"
            )


def _check_origin(store: MaoStore, conn: sqlite3.Connection, dispatch_id: str, *, accepting: bool) -> sqlite3.Row:
    dispatch, workspace = store._active_outcome_dispatch(conn, dispatch_id, ssh_projection=True)
    if accepting:
        task_id = dispatch["task_id"]
        if store._get_run_row(conn, dispatch["run_id"])["status"] != "active":
            raise ConflictError("SSH dispatch requires an active coordinator run")
        if store._open_gate_ids(conn, task_id) or store._unmet_dependencies(conn, task_id) or (
            store._upstream_dispatch_snapshot_conn(conn, task_id) != json.loads(dispatch["upstream_dispatches_json"])
        ):
            raise BlockedError("SSH dispatch requires resolved gates and unchanged completed dependencies")
        store._assert_workspace_identity(workspace)
        store._assert_outcome_launch_binding(conn, dispatch, workspace)
    return dispatch


def start_ssh_dispatch(
    store: MaoStore, *, task_id: str, host: str, remote_root: str, request_id: str, agent: str,
    remote_mao: str = "mao", spec_version: int | None = None, model: str | None = None,
    effort: str | None = None, web_search: str | None = None, timeout: int = DEFAULT_TIMEOUT_SEC,
) -> dict[str, Any]:
    store._outcome_coordinator()
    host = validate_ssh_host(host)
    request_id = validate_safe_id(request_id, "request_id")
    remote_root = _absolute_remote_path(remote_root, "Remote state root")
    if remote_mao != "mao":
        remote_mao = _absolute_remote_path(remote_mao, "Remote MAO executable")
    options: dict[str, Any] = dict(agent=agent, model=model, effort=effort, timeout=timeout)
    if web_search is not None:
        options["web_search"] = web_search
    _check_launch(options)
    destination = dict(host=host, remote_root=remote_root, remote_mao=remote_mao)
    payload = dict(task_id=task_id, spec_version=spec_version, launch=options, **destination)

    def prepare() -> dict[str, Any]:
        with store._connect(write=True) as conn:
            task = store._get_task_row(conn, task_id)
            run = store._get_run_row(conn, task["run_id"])
            if "workflow_live_v1" in json.loads(run["metadata_json"]):
                raise ConflictError("Managed SSH currently requires a coordinator-managed run/task DAG")
            frozen = store.get_task_spec(task_id, spec_version)
            workspace_id = _check_spec(frozen["spec"])
            store.register_workspace(workspace_id, "task_dir", task["task_dir"])
            dispatch = store.create_dispatch(
                task_id, spec_version=frozen["version"], workspace_id=workspace_id,
                dispatch_id=f"ssh-{secrets.token_hex(16)}",
            )
            brief = _read_text(Path(dispatch["brief_path"]))
            if _sha(brief) != dispatch["task_md_sha"]:
                raise ConflictError("Task brief changed during SSH dispatch preparation")
            dispatch_id = dispatch["dispatch_id"]
            binding = dict(dispatch_id=dispatch_id, request_id=request_id, spec_sha=dispatch["spec_sha"],
                           brief_sha=dispatch["task_md_sha"])
            link = dict(destination, binding=binding, spec=frozen["spec"], brief=brief, launch=options)
            store.execute_idempotent(
                f"\x00dispatch.ssh.link:{dispatch_id}", "dispatch.ssh.link", binding, lambda: link,
            )
            return {"dispatch_id": dispatch_id}

    prepared, _ = store.execute_idempotent(request_id, "dispatch.ssh", payload, prepare)
    dispatch_id = prepared["dispatch_id"]
    link = store.get_ssh_dispatch_link(dispatch_id)
    assert link is not None
    with store._connect() as conn:
        dispatch = store._get_dispatch_row(conn, dispatch_id)
        if dispatch["status"] in ("completed", "failed"):
            return _exchange(link, "status")
        _check_origin(store, conn, dispatch_id, accepting=True)
    if "execution_id" not in link:
        prepared = _exchange(link, "prepare", spec=link["spec"], brief=link["brief"], launch=link["launch"])
        execution = {"execution_id": validate_safe_id(prepared.get("execution_id"), "SSH execution ID")}
        recorded, _ = store.execute_idempotent(
            f"\x00dispatch.ssh.execution:{dispatch_id}", "dispatch.ssh.execution", link["binding"], lambda: execution,
        )
        link.update(recorded)
    with store._connect(write=False) as conn:
        _check_origin(store, conn, dispatch_id, accepting=True)
    return _exchange(link, "start")


def _exchange(link: dict[str, Any], operation: str, **params: Any) -> dict[str, Any]:
    binding = link["binding"]
    command = shlex.join([link["remote_mao"], "dispatch", "ssh-executor",
                          "--remote-root", link["remote_root"], "--json"])
    argv = [
        "ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
        "-o", "ForwardAgent=no", "-o", "ClearAllForwardings=yes", "-o", "ConnectTimeout=8",
        "-o", "ControlMaster=no", "-o", "ControlPath=none", "-o", "ControlPersist=no",
        "--", link["host"], command,
    ]
    message = outcome.canonical_json(dict(
        operation=operation, binding=binding, execution_id=link.get("execution_id"), params=params,
    )).encode("utf-8")
    if len(message) > MAX_REQUEST:
        raise ValidationError("Managed SSH request exceeds its size limit")
    details = {key: binding[key] for key in ("dispatch_id", "request_id")}
    details.update(host=link["host"], operation=operation)
    try:
        process = subprocess.run(argv, input=message, capture_output=True, timeout=30, check=False)
    except (subprocess.TimeoutExpired, OSError) as exc:
        raise BlockedError("SSH reply is unavailable. Inspect or replay the same dispatch", details=details) from exc
    if process.returncode:
        if process.returncode not in (2, 5, 6, 7):
            raise BlockedError("SSH reply is unavailable. Inspect or replay the same dispatch", details=details)
        try:
            error = outcome.parse_json(process.stderr.decode("utf-8"))["error"]
        except (KeyError, TypeError, UnicodeError, ValidationError):
            raise BlockedError("SSH executor returned no usable reply", details=details) from None
        error_type = {2: ValidationError, 5: ConflictError}.get(process.returncode, BlockedError)
        raise error_type(error["message"], details=details)
    try:
        response = outcome.parse_json(process.stdout.decode("utf-8"))
    except (UnicodeError, ValidationError):
        raise BlockedError("SSH executor returned no usable reply", details=details) from None
    if (
        not isinstance(response, dict) or response.get("binding") != binding
        or not isinstance(response.get("data"), dict)
        or (link.get("execution_id") is not None and response.get("execution_id") != link["execution_id"])
    ):
        raise ConflictError("SSH response is not bound to the recorded dispatch", details=details)
    return dict(response["data"], **details)


def ssh_dispatch_operation(
    store: MaoStore, link: dict[str, Any], operation: str, **params: Any,
) -> dict[str, Any]:
    store._outcome_coordinator()
    dispatch_id = link["binding"]["dispatch_id"]
    if operation in ("report", "show"):
        with store._connect() as conn:
            settled = conn.execute(
                "SELECT result_json FROM outcome_settlements WHERE dispatch_id = ? AND decision = 'accepted'",
                (dispatch_id,),
            ).fetchone()
            if settled is not None:
                result = json.loads(settled["result_json"])
                return result["report" if operation == "report" else "remote_evidence"]
    if operation not in ("finish", "reject"):
        return _exchange(link, operation, **params)

    for key in (("notes",) if operation == "finish" else ("reason", "actor")):
        value = params.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValidationError(f"Provide non-empty {key} for SSH settlement")
        params[key] = value.strip()
    decision = "accepted" if operation == "finish" else "rejected"
    input_sha = outcome.digest(params)
    # Pre-check origin and replay under a read snapshot so the SSH RPC never holds
    # SQLite's BEGIN IMMEDIATE write lock. Re-verify everything before committing.
    with store._connect(write=False) as conn:
        dispatch = store._get_dispatch_row(conn, dispatch_id)
        replay = store._settlement_replay_conn(conn, dispatch, decision, input_sha)
        if replay is not None:
            return replay
        _check_origin(store, conn, dispatch_id, accepting=decision == "accepted")

    remote = _exchange(link, operation, **params)
    if remote.get("decision") != decision or remote.get("worker_released") is not True:
        raise ConflictError("SSH executor did not confirm settlement and worker release")
    if decision == "accepted":
        evidence = remote["evidence"]
        report = remote["report"]
        seal = params["seal"]
        if (
            remote.get("seal") != seal or evidence.get("dispatch_id") != dispatch_id
            or evidence.get("state") != "sealed" or evidence.get("seal") != seal
            or report.get("sha256") != _report_sha(evidence) or _sha(report["text"]) != report["sha256"]
        ):
            raise ConflictError("SSH result does not match the sealed report evidence")

    with store._connect(write=True) as conn:
        dispatch = store._get_dispatch_row(conn, dispatch_id)
        replay = store._settlement_replay_conn(conn, dispatch, decision, input_sha)
        if replay is not None:
            return replay
        dispatch = _check_origin(store, conn, dispatch_id, accepting=decision == "accepted")
        now = utc_now_iso()
        if decision == "accepted":
            evidence = remote["evidence"]
            report = remote["report"]
            seal = params["seal"]
            conn.execute(
                "INSERT INTO outcomes (dispatch_id, completion, declared_json, state, revision, seal, created_at, updated_at) "
                "VALUES (?, ?, ?, 'sealed', ?, ?, ?, ?)",
                (dispatch_id, evidence["completion"], outcome.canonical_json(evidence["declared"]),
                 evidence["revision"], seal, evidence["created_at"], evidence["updated_at"]),
            )
            result = store._complete_outcome_conn(conn, dispatch, seal, params["notes"], now, worker_id=None)
            result.update(remote_evidence=evidence, report=report, host=link["host"])
        else:
            result = store._reject_outcome_conn(conn, dispatch, params["reason"], params["actor"], now)
            result.update(workspace_claim=store._release_workspace_conn(conn, dispatch, now),
                          worker_released=True, host=link["host"])
        store._store_outcome_settlement(conn, dispatch_id, decision, input_sha, result, now)
        return result


def _report_sha(evidence: dict[str, Any]) -> str:
    observed = next((
        item for item in reversed(evidence["observations"])
        if item["item_id"] == "report" and item["revision"] == evidence["revision"]
    ), None)
    items = evidence["declared"]["items"]
    if (observed is None or observed["error"] is not None or len(items) != 1
            or items[0]["id"] != "report" or items[0].get("ref") != _REPORT):
        raise BlockedError("Managed SSH requires an independently observed result.md report")
    changes = observed["payload"]["changes"]
    if len(changes) != 1 or changes[0]["path"] != _REPORT:
        raise BlockedError("Managed SSH report delivery requires result.md as the sole workspace change")
    info = changes[0].get("after")
    if not info or info["type"] != "file" or info["size"] > _MAX_TEXT:
        raise BlockedError("Managed SSH requires a regular UTF-8 report within its size limit")
    return outcome.require_digest(info["sha256"], "observed report digest")


def _read_report(store: MaoStore, dispatch_id: str) -> dict[str, Any]:
    evidence = store.get_outcome(dispatch_id)
    sha = _report_sha(evidence)
    dispatch = store.get_dispatch(dispatch_id)
    text = _read_text(Path(dispatch["task_dir"]) / _REPORT)
    if not text.strip() or _sha(text) != sha:
        raise ConflictError("Report differs from the independent observation")
    return {"path": _REPORT, "sha256": sha, "text": text}


def _prepare_executor(store: MaoStore, binding: dict[str, str], params: dict[str, Any]) -> dict[str, Any]:
    outcome._object(params, "SSH start", "spec brief launch")
    raw, spec_sha = outcome.canonical_task_spec(params["spec"])
    spec = json.loads(raw)
    workspace_id = _check_spec(spec)
    brief, options = params["brief"], params["launch"]
    _check_launch(options)
    if not isinstance(brief, str) or _sha(brief) != binding["brief_sha"] or spec_sha != binding["spec_sha"]:
        raise ConflictError("SSH task brief or TaskSpec does not match the dispatch binding")
    dispatch_id = binding["dispatch_id"]
    root = store.state_dir / "task"

    def prepare() -> dict[str, Any]:
        root.mkdir(mode=0o700, exist_ok=True)
        if root.is_symlink():
            raise ConflictError("SSH execution task directory must not be a symlink")
        brief_path, result_path = root / "TASK.md", root / _REPORT
        receipt_path = store.state_dir / "protocols" / dispatch_id / f"{dispatch_id}.receipt.json"
        with tempfile.TemporaryDirectory(prefix="brief-", dir=store.state_dir) as staging:
            staged_brief = Path(staging) / "TASK.md"
            _write_brief(brief_path, brief, result_path, dispatch_id, str(receipt_path), spec,
                         destination=staged_brief)
            os.replace(staged_brief, brief_path)
        store.create_run("SSH report", run_id="ssh-run")
        task = store.create_task("ssh-run", "report", str(brief_path), result_file=str(result_path))
        store.set_task_spec(task["task_id"], spec)
        store.register_workspace(workspace_id, "task_dir", str(root))
        store.create_dispatch(task["task_id"], dispatch_id=dispatch_id, workspace_id=workspace_id)
        return {"binding": binding, "execution_id": secrets.token_hex(16), "launch": options}

    return store.execute_idempotent(
        _PREPARED, "dispatch.ssh.executor", dict(binding=binding, launch=options), prepare,
    )[0]


def _start_executor(store: MaoStore, prepared: dict[str, Any]) -> None:
    dispatch_id = prepared["binding"]["dispatch_id"]
    options = prepared["launch"]
    dispatch = store.get_dispatch(dispatch_id)
    if dispatch["worker"] is None:
        try:
            WorkerManager(store).start_worker(
                task_id=dispatch["task_id"], adapter=options["agent"], model=options["model"],
                effort=options["effort"], web_search=options.get("web_search"),
                timeout_sec=options["timeout"], stall_timeout_sec=DEFAULT_STALL_TIMEOUT_SEC,
                dispatch_id=dispatch_id, workspace_id=dispatch["workspace_id"],
            )
        except ConflictError:
            if store.get_dispatch(dispatch_id)["worker"] is None:
                raise


def _executor_operation(store: MaoStore, dispatch_id: str, operation: str, params: dict[str, Any]) -> dict[str, Any]:
    if operation == "stop":
        WorkerManager(store).stop_worker(dispatch_id, **params)
        operation = "status"
    if operation == "status":
        dispatch = store.get_dispatch(dispatch_id)
        if dispatch["worker"] is None:
            return {"status": "prepared", "worker": None}
        status = WorkerManager(store).refresh_worker(dispatch_id)
        worker = status["worker"]
        return {"status": worker["status"], "liveness": status["liveness"], "worker": {
            key: worker[key] for key in ("worker_id", "adapter", "status", "exit_code", "termination_reason",
                                         "exit_confirmed_at", "termination_pending")
        }}
    if operation == "show":
        return store.get_outcome(dispatch_id)
    if operation == "report":
        try:
            return store.get_mutation_receipt("\x00dispatch.ssh.finish")["response"]["report"]
        except NotFoundError:
            return _read_report(store, dispatch_id)
    if operation == "ingest":
        return store.ingest_outcome(dispatch_id)
    if operation == "observe":
        return store.execute_idempotent(
            params.get("request_id"), "dispatch.ssh.observe", {"dispatch_id": dispatch_id},
            lambda: store.collect_outcome(dispatch_id),
        )[0]
    if operation == "review":
        request_id = params.pop("request_id", None)
        return store.execute_idempotent(
            request_id, "dispatch.ssh.review", params, lambda: store.review_outcome(dispatch_id, **params),
        )[0]

    def settle() -> dict[str, Any]:
        if operation == "finish":
            report = _read_report(store, dispatch_id)
            result = store.finish_outcome_dispatch(dispatch_id, **params)
            return dict(result, report=report, evidence=store.get_outcome(dispatch_id))
        with store._connect(write=True) as conn:
            row = store._get_dispatch_row(conn, dispatch_id)
            worker = store._outcome_worker_row(conn, dispatch_id)
            if worker is not None:
                store._require_outcome_worker_exit(worker)
            result = store.reject_dispatch(dispatch_id, **params)
            claim = store.release_workspace(row["workspace_id"], dispatch_id, row["generation"])
            return dict(result, worker_released=True, workspace_claim=claim)

    if operation not in ("finish", "reject"):
        raise ValidationError("Unsupported managed SSH operation")
    return store.execute_idempotent(f"\x00dispatch.ssh.{operation}", f"dispatch.ssh.{operation}", params, settle)[0]


def handle_ssh_request(remote_root: str, request: Any) -> dict[str, Any]:
    MaoStore._outcome_coordinator()
    outcome._object(request, "SSH request", "operation binding execution_id params")
    operation, binding, params = request["operation"], request["binding"], request["params"]
    execution_id = request["execution_id"]
    outcome._text(operation, "SSH operation")
    outcome._object(binding, "SSH binding", "dispatch_id request_id spec_sha brief_sha")
    dispatch_id = validate_safe_id(binding["dispatch_id"], "dispatch_id")
    if binding["dispatch_id"] != dispatch_id:
        raise ValidationError("SSH dispatch ID must be canonical")
    validate_safe_id(binding["request_id"], "request_id")
    outcome.require_digest(binding["spec_sha"], "spec_sha")
    outcome.require_digest(binding["brief_sha"], "brief_sha")
    if execution_id is not None:
        validate_safe_id(execution_id, "SSH execution ID")
    if not isinstance(params, dict):
        raise ValidationError("SSH params must be an object")
    state_dir = Path(_absolute_remote_path(remote_root, "Remote state root")) / "attempts" / dispatch_id
    if state_dir.is_symlink():
        raise ConflictError("SSH attempt directory must not be a symlink")
    if operation != "prepare" and not (state_dir / "state.db").is_file():
        if operation == "status" and execution_id is None:
            return dict(binding=binding, data={"status": "not_started", "worker": None})
        raise BlockedError("Recorded SSH execution state is unavailable")
    store = open_store(state_dir)
    if operation == "prepare":
        if execution_id is not None:
            raise ConflictError("A recorded SSH execution cannot be prepared again")
        prepared = _prepare_executor(store, binding, params)
        return dict(binding=binding, data={"execution_id": prepared["execution_id"]})
    try:
        saved = store.get_mutation_receipt(_PREPARED)
    except NotFoundError:
        if operation == "status" and execution_id is None:
            return dict(binding=binding, data={"status": "not_started", "worker": None})
        raise BlockedError("Recorded SSH execution state is unavailable") from None
    prepared = saved["response"]
    if prepared["binding"] != binding:
        raise ConflictError("SSH attempt does not match the frozen request binding")
    if operation == "status" and execution_id is None:
        return dict(binding=binding, data={"status": "prepared", "worker": None})
    if prepared["execution_id"] != execution_id:
        raise ConflictError("SSH execution identity differs from the recorded attempt")
    if operation == "start":
        _start_executor(store, prepared)
        operation, params = "status", {}
    return dict(binding=binding, execution_id=execution_id, data=_executor_operation(store, dispatch_id, operation, params))
