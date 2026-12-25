"""Local single-task dispatch and coordinator sign-off."""

from __future__ import annotations

import os
import secrets
import shlex
import shutil
import sqlite3
import stat
import time
from pathlib import Path
from typing import Any

from mao._supervisor import is_pid_alive
from mao import outcome, task_profiles
from mao.adapters import render_launch_spec, validate_launch_requirements
from mao.contract_runner import _directory
from mao.contracts import _coordinator_only
from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError, NotFoundError, ValidationError
from mao.models import (
    ACTIVE_WORKER_STATUSES,
    TERMINAL_DISPATCH_STATUSES,
    canonicalize_local_path,
    compute_worker_liveness,
    ensure_private_dir,
    utc_today_str,
    validate_safe_id,
)
from mao.worker import WorkerManager, _inspect_worker_for_status

CAPABILITIES = ("one-v1", "one-v2", "workflow-v1", "workflow-live-v1", "workflow-auto-v1")
FINISH_STATUSES = ("verified", "internal-only")
_FINISH_NOTES_PLACEHOLDER = "<describe your independent verification>"

_DEMO_SCRIPT = '''\
import json
import os
from pathlib import Path

result = Path(os.environ["MAO_RESULT_FILE"])
result.write_text("# MAO demo result\\n\\nThe local worker completed the offline demo.\\n", encoding="utf-8")
receipt = {
    "dispatch_id": os.environ["MAO_DISPATCH_ID"],
    "launch_token": os.environ["MAO_LAUNCH_TOKEN"],
    "outcome": "succeeded",
    "summary": "Completed the offline MAO demo.",
    "files_changed": [result.name],
    "remaining_work": "",
}
Path(os.environ["MAO_RECEIPT_FILE"]).write_text(json.dumps(receipt) + "\\n", encoding="utf-8")
'''


def _open_store(state_dir: Path) -> MaoStore:
    deadline = time.monotonic() + 5
    while True:
        try:
            return MaoStore(state_dir)
        except sqlite3.OperationalError as exc:
            # Switching a new database to WAL can report a competing opener
            # immediately despite the connection's busy timeout.
            if str(exc) != "database is locked" or time.monotonic() >= deadline:
                raise
        time.sleep(0.05)


def _find_executable(name: str, agent: str) -> str:
    path = shutil.which(name)
    if path is not None:
        # Keep executable symlinks intact, including Python virtualenv entry points.
        return os.path.abspath(path)

    if agent in ("claude", "agy", "codex"):
        hint = f"Install the {agent} CLI or supply its executable path with --binary."
    elif agent == "demo":
        hint = "Install Python 3 and put python3 on PATH, then retry."
    else:
        hint = "Install the executable or supply its path with --cmd, then retry."
    raise ValidationError(
        f"Local executable {name!r} was not found. {hint}",
        details={"reason": "missing_binary", "agent": agent, "binary": name, "next_step": hint},
    )


def _receipt_path(task_dir: Path, dispatch_id: str) -> Path:
    return task_dir / f"{dispatch_id}.receipt.json"


def _write_brief(
    brief: Path, text: str, result: Path, dispatch_id: str, receipt: str, spec: dict[str, Any] | None,
) -> None:
    with brief.open("x", encoding="utf-8") as file:
        file.write(
            f"# Task\n\n{text.rstrip()}\n\n"
            f"## Deliverable\n\nWrite your result to `{result}`.\n\n"
            f"## Completion receipt\n\nWrite a JSON receipt to `{receipt}` with `dispatch_id` "
            f"set to `{dispatch_id}`. Include `outcome` (`succeeded` or `failed`), `summary`, "
            "`files_changed` (list of paths), `remaining_work` (string), and the launch "
            "token supplied in the worker prompt or `MAO_LAUNCH_TOKEN`. Use the key `launch_token`.\n"
        )
        if spec is not None:
            item = spec["required_outcomes"][0]
            example = outcome.canonical_json({
                "dispatch_id": dispatch_id, "completion": "complete", "launch_token": "<matching launch token>",
                "declaration": {"items": [{"id": item["id"], "ref": result.name}]},
            })
            file.write(
                f"\n## Outcome declaration\n\nWrite a separate JSON file to "
                f"`{outcome.declaration_path(brief.parent, dispatch_id)}` using this format for complete delivery. "
                "Use the supplied launch token and report the actual completion and items.\n\n"
                f"```json\n{example}\n```\n\nThe coordinator ingests, collects, reviews, and settles the outcome.\n"
            )
            if item["kind"] == "structured":
                file.write("\nWrite the result as a JSON object or array.\n")


def dispatch_one(
    state_dir: Path,
    *,
    agent: str,
    text: str,
    demo: bool,
    slug: str,
    model: str | None,
    effort: str | None,
    command: list[str] | None,
    timeout: int,
    stall_timeout: int,
    request_id: str | None,
    wait: bool,
    binary: str | None = None,
    protocol: str = "one-v1",
    profile: str | None = None,
) -> dict[str, Any]:
    slug = validate_safe_id(slug, "slug")
    if protocol not in outcome.PROTOCOLS:
        raise ValidationError(f"Unsupported dispatch protocol {protocol!r}")
    if protocol == "outcome-v2":
        _coordinator_only("Dispatch one requires a coordinator process for outcome-v2")
        if demo:
            raise ValidationError("The offline --demo uses one-v1; outcome-v2 requires an owned adapter")
        profile = profile or "report"
        template = task_profiles.render_profile(profile, "workspace")
        if template["workspace"]["kind"] != "task_dir":
            raise ValidationError("dispatch one requires a task_dir profile; use worker start for registered workspaces")
    elif profile is not None:
        raise ValidationError("--profile requires --protocol outcome-v2")
    for flag, value in (("--timeout", timeout), ("--stall-timeout", stall_timeout)):
        if not 0 < value <= 2**63 - 1:
            raise ValidationError(f"{flag} must be a positive integer within the supported range")
    if demo:
        command = ["python3", "-c", _DEMO_SCRIPT]
    elif agent == "generic":
        if binary is not None:
            raise ValidationError("--binary requires an owned adapter")
        if not command or not command[0].strip():
            raise ValidationError("The generic adapter requires a non-empty --cmd")
    elif command is not None:
        raise ValidationError("--cmd requires --agent generic")

    executable_name = command[0] if command else (binary if binary is not None else agent)
    preflight_agent = "demo" if demo else agent
    # On first use, a missing binary need not create a state database. Replays can
    # still inspect an existing dispatch if its executable has since disappeared.
    executable = None
    if request_id is None or not (state_dir / "state.db").is_file():
        executable = _find_executable(executable_name, preflight_agent)
    store = _open_store(state_dir)
    wm = WorkerManager(store)

    def _launch_options(binary: str) -> dict[str, Any]:
        return {
            "adapter": agent, "host": "local", "model": model, "effort": effort,
            "timeout_sec": timeout, "binary": binary if command is None else None,
            "command_template": [binary, *command[1:]] if command else None,
        }

    def _prepare() -> dict[str, Any]:
        binary = executable or _find_executable(executable_name, preflight_agent)
        suffix = secrets.token_hex(8)
        dispatch_id = f"{utc_today_str()}-one-{suffix}"
        run_id = f"run-{dispatch_id}"
        task_id = f"{run_id}-{slug}"
        task_dir = state_dir / "one" / f"{slug}-{suffix}"
        brief = task_dir / "TASK.md"
        spec = task_profiles.render_profile(profile, task_id) if profile is not None else None
        structured = spec is not None and spec["required_outcomes"][0]["kind"] == "structured"
        result_file = task_dir / ("result.json" if structured else "result.md")

        # Validate adapter options and permission defaults before creating any run or task.
        launch = render_launch_spec(
            **_launch_options(binary), dispatch_id=dispatch_id, task_id=task_id, run_id=run_id,
            task_dir=str(task_dir), workdir=str(task_dir), state_dir=str(state_dir),
            brief_path=str(brief), result_file=str(result_file), validate_brief_exists=False, protocol=protocol,
        )
        if spec is not None:
            validate_launch_requirements(launch.descriptor, spec)
        ensure_private_dir(task_dir.parent, reject_symlink=True)
        task_dir.mkdir(mode=0o700)
        _write_brief(brief, text, result_file, dispatch_id, launch.receipt_file, spec)
        binding = {}
        with store._connect(write=True):
            store.create_run(name=f"Dispatch one: {slug}", run_id=run_id)
            store.create_task(
                run_id, slug, str(brief), task_dir=str(task_dir), result_file=str(result_file),
            )
            if spec is not None:
                frozen = store.set_task_spec(task_id, spec)
                store.register_workspace(task_id, "task_dir", str(task_dir))
                binding = {"protocol": protocol, "spec_version": frozen["version"], "workspace_id": task_id}
        return {
            "dispatch_id": dispatch_id, "run_id": run_id, "task_id": task_id,
            "task_dir": str(task_dir), "result_file": str(result_file), "binary": binary, "binding": binding,
        }

    # Commit the task and its reserved dispatch ID together before the supervisor can start.
    # The existing unique dispatch/worker registration fences racing or interrupted starts.
    request_payload = {
        "agent": agent, "text": text, "demo": demo, "slug": slug, "model": model,
        "effort": effort, "command": None if demo else command, "timeout": timeout,
        "stall_timeout": stall_timeout, "wait": wait,
    }
    if binary is not None:
        request_payload["binary"] = binary
    if protocol == "outcome-v2":
        request_payload.update(protocol=protocol, profile=profile)
    prepared, _ = store.execute_idempotent(request_id, "dispatch.one", request_payload, _prepare)
    dispatch_id = prepared["dispatch_id"]
    try:
        dispatch = store.get_dispatch(dispatch_id)
    except NotFoundError:
        try:
            started = wm.start_worker(
                **_launch_options(prepared["binary"]), task_id=prepared["task_id"],
                dispatch_id=dispatch_id, stall_timeout_sec=stall_timeout, **prepared.get("binding", {}),
            )
        except ConflictError as exc:
            # A concurrent replay may have registered the same dispatch since our lookup.
            try:
                dispatch = store.get_dispatch(dispatch_id)
            except NotFoundError:
                raise exc from None
        else:
            dispatch = started["dispatch"]
    if dispatch["task_id"] != prepared["task_id"] or dispatch.get("protocol", "one-v1") != protocol:
        raise ConflictError(f"Dispatch {dispatch_id!r} belongs to a different task or protocol")

    waited = wm.wait_worker(dispatch_id) if wait and dispatch["worker"] else None
    if waited is not None:
        dispatch = waited["dispatch"]
    worker = dispatch["worker"]
    succeeded = (dispatch["receipt"] or {}).get("outcome") == "succeeded"
    status = dispatch["status"]
    if worker and worker["termination_reason"] == "timeout":
        status = "timed_out"
    elif protocol == "outcome-v2" and worker and status != "completed":
        if worker["status"] in ("stopped", "abandoned"):
            status = worker["status"]
        elif worker["status"] == "exited":
            if worker["exit_code"] != 0 or worker["termination_reason"] != "normal_exit":
                status = "failed"
            elif status not in TERMINAL_DISPATCH_STATUSES:
                status = "unverified"
    elif status == "completed":
        if worker and worker["status"] in ACTIVE_WORKER_STATUSES:
            status = worker["status"]
        elif not succeeded or (waited is not None and not waited["process_exited"]):
            status = "unverified"

    source_cli = Path(__file__).resolve().parent.parent / "bin" / "mao"
    cli = str(source_cli) if source_cli.is_file() else "mao"
    prefix = [cli, "--state-dir", str(state_dir)]
    if protocol == "outcome-v2" and status == "completed":
        next_command = shlex.join([*prefix, "outcome", "show", dispatch_id, "--json"])
    elif (protocol == "outcome-v2" and status == "unverified" and waited and waited["process_exited"] and succeeded
          and worker["exit_code"] == 0 and worker["termination_reason"] == "normal_exit"):
        try:
            store.get_outcome(dispatch_id)
        except BlockedError:
            next_command = shlex.join([*prefix, "outcome", "ingest", dispatch_id, "--json"])
        else:
            next_command = shlex.join([*prefix, "outcome", "observe", dispatch_id, "--json"])
    elif wait and status == "completed":
        next_command = shlex.join([
            *prefix, "dispatch", "finish", dispatch_id, "--notes", _FINISH_NOTES_PLACEHOLDER, "--json",
        ])
    else:
        failed = status in ("timed_out", "abandoned") or (status in TERMINAL_DISPATCH_STATUSES and status != "completed")
        action = "read" if failed else "status"
        next_command = shlex.join([*prefix, "worker", action, dispatch_id, "--json"])

    result = {
        "dispatch_id": dispatch_id, "run_id": prepared["run_id"], "task_id": prepared["task_id"],
        "agent": agent, "status": status, "task_dir": prepared["task_dir"],
        "result_file": prepared["result_file"],
        "receipt_file": str(_receipt_path(Path(prepared["task_dir"]), dispatch_id)),
        "state_dir": str(state_dir), "next_command": next_command,
    }
    if protocol == "outcome-v2":
        result.update(prepared["binding"], profile=profile,
                      outcome_file=str(outcome.declaration_path(prepared["task_dir"], dispatch_id)))
    if worker and (agent == "codex" or protocol == "outcome-v2"):
        spec = store.get_worker_launch_spec(worker["worker_id"])
        if spec is not None:
            result["receipt_file"] = spec["receipt_file"]
            if agent == "codex":
                result["last_message_file"] = spec["last_message_file"]
    return result


def _require_result(result_file: str | None, task_dir: str, state_dir: Path) -> None:
    message = "Finish requires an accessible, non-empty regular result file"
    details = {"result_file": result_file}
    if not result_file:
        raise ValidationError(message, details=details)
    path = Path(canonicalize_local_path(result_file, "result_file"))
    task_path = Path(canonicalize_local_path(task_dir, "task_dir"))
    managed = task_path.parent == Path(canonicalize_local_path(str(state_dir), "state_dir")) / "one"
    if managed and path != task_path / "result.md":
        raise ValidationError("Finish requires the result in its dispatch task directory", details=details)
    try:
        # Walk the stored path without resolving links. Use the same parent fd
        # for the file type check and open, even if a directory is renamed.
        with _directory(path.parent) as parent_fd:
            if managed and os.fstat(parent_fd).st_uid != os.getuid():
                raise OSError("The dispatch task directory must be owned by the current user")
            before = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
            if not stat.S_ISREG(before.st_mode):
                raise OSError("The result must be a regular file")
            fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
            try:
                opened = os.fstat(fd)
                if not stat.S_ISREG(opened.st_mode) or not os.path.samestat(before, opened):
                    raise OSError("The result changed while opening it")
            finally:
                os.close(fd)
    except OSError as exc:
        raise ValidationError(f"{message}: {exc}", details=details) from exc
    if opened.st_size <= 0:
        raise ValidationError(message, details=details)


def _require_dispatch_exit(dispatch: dict[str, Any]) -> None:
    worker = dispatch["worker"]
    if worker:
        process = _inspect_worker_for_status(worker)
        liveness = compute_worker_liveness(
            worker, pid_alive=process["leader_alive"], pgid_alive=process["pgid_alive"],
            sup_alive=is_pid_alive(worker["supervisor_pid"]),
        )
        if (
            liveness != "exited" or worker["status"] in ACTIVE_WORKER_STATUSES
            or worker["termination_pending"]
        ):
            raise ConflictError(
                "Finish requires a settled worker with confirmed exit",
                details={"worker_id": worker["worker_id"], "liveness": liveness, "status": worker["status"]},
            )
    elif dispatch["status"] != "completed" or not dispatch["ended_at"]:
        # A succeeded receipt normally supplies both values for a manual dispatch.
        raise ConflictError("Finish requires a completed dispatch with an end time when there is no worker record")


def _complete_single_task_run(store: MaoStore, run_id: str) -> bool:
    if store.get_run(run_id)["status"] == "completed":
        return True
    if len(store.list_tasks(run_id=run_id)) == 1:
        try:
            return store.complete_run(run_id)["status"] == "completed"
        except ConflictError:
            # A run-level gate can be addressed after verification.
            pass
    return False


def finish_dispatch(
    state_dir: Path, dispatch_id: str, *, status: str, notes: str, seal: str | None = None,
) -> dict[str, Any]:
    _coordinator_only("Dispatch finish requires a coordinator process")
    if status not in FINISH_STATUSES:
        raise ValidationError("Finish status must be verified or internal-only")
    if not notes.strip():
        raise ValidationError("Provide non-empty --notes with your verification evidence")
    if notes.strip() == _FINISH_NOTES_PLACEHOLDER:
        raise ValidationError("Replace the --notes placeholder with your independent verification evidence")

    store = _open_store(state_dir)
    wm = WorkerManager(store)
    # Keep sign-off checks, receipt/task verification, and release in one write transaction.
    with store._connect(write=True):
        dispatch = store.get_dispatch(dispatch_id)
        if dispatch.get("protocol") == "outcome-v2":
            if status != "verified":
                raise ValidationError("outcome-v2 finish requires verified status")
            if seal is None:
                raise ValidationError("outcome-v2 finish requires --seal from outcome show")
            finished = store.finish_outcome_dispatch(dispatch_id, seal=seal, notes=notes)
            return {**finished, "run_completed": _complete_single_task_run(store, dispatch["run_id"])}
        if seal is not None:
            raise ValidationError("--seal applies to outcome-v2 dispatches")
        task_id, run_id = dispatch["task_id"], dispatch["run_id"]
        task = store.get_task(task_id)
        receipt = dispatch["receipt"]
        if receipt is None or receipt["outcome"] != "succeeded":
            raise ConflictError("Finish requires a succeeded receipt already recorded for the dispatch")
        if task["current_dispatch_id"] != dispatch_id:
            raise ConflictError("Finish requires the current dispatch of the task")

        worker = dispatch["worker"]
        raw_result = (worker or {}).get("result_file") or task["result_file"]
        result_file = (
            canonicalize_local_path(raw_result, "result_file") if raw_result and raw_result.strip() else None
        )
        verification_status = receipt["verification_status"]
        worker_needs_release = worker is not None and worker["status"] != "released"
        # Reserve a key CLI callers cannot supply as --request-id. The marker commits
        # with sign-off so separate receipt verify / worker release calls cannot imply finish.
        finish_key = f"\x00dispatch.finish:{dispatch_id}"
        finish_state, _ = store.begin_mutation_receipt(finish_key, "dispatch.finish", {"dispatch_id": dispatch_id})
        if finish_state != "completed" or verification_status not in FINISH_STATUSES or worker_needs_release:
            _require_dispatch_exit(dispatch)
            _require_result(result_file, dispatch["task_dir"], state_dir)
            if verification_status not in FINISH_STATUSES:
                # The store verifies both the receipt and its current task in one operation.
                receipt = store.verify_receipt(dispatch_id, status=status, notes=notes)
                verification_status = receipt["verification_status"]
            if worker_needs_release:
                wm.release_worker(worker["worker_id"])
            store.complete_mutation_receipt(finish_key, {"dispatch_id": dispatch_id})

        run_completed = _complete_single_task_run(store, run_id)

    return {
        "dispatch_id": dispatch_id, "task_id": task_id, "run_id": run_id,
        "verification_status": verification_status, "worker_released": worker is not None,
        "run_completed": run_completed, "result_file": result_file,
    }
