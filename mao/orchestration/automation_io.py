"""Bounded, journaled JSON commands selected by the coordinator, never by a model."""

from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from mao import outcome
from mao.adapters import ADAPTERS
from mao.errors import BlockedError, ConflictError, MaoError, ValidationError
from mao.models import open_regular_nofollow, read_bounded_utf8_fd
from mao.orchestration.metering import token_counts
from mao.orchestration.schema import canonical, digest, fields, integer, require, text
from mao.routing_data import validate_model


MAX_JSON_BYTES = 1024 * 1024


def read_text(path: Path, *, max_bytes: int = MAX_JSON_BYTES) -> str:
    descriptor = open_regular_nofollow(path, os.O_RDONLY | os.O_NONBLOCK)
    return read_bounded_utf8_fd(descriptor, path=str(path), max_bytes=max_bytes)


def codex_log_usage(path: Path) -> dict:
    unknown = {"source": "codex_jsonl", "reported": False}
    try:
        log = read_text(path)
    except (MaoError, OSError):
        return unknown
    required = ("input_tokens", "output_tokens")
    cached = "cached_input_tokens"
    turns = 0
    totals = dict.fromkeys((*required, cached, "reasoning_tokens"), 0)
    for line in log.splitlines():
        try:
            event = outcome.parse_json(line)
        except (ValueError, RecursionError, ValidationError):
            # The log mixes JSONL with stderr; a damaged usage event is not a complete sample.
            if '"turn.completed"' in line or '"turn.failed"' in line:
                return unknown
            continue
        if not isinstance(event, dict):
            continue
        if event.get("type") == "turn.failed":
            return unknown
        if event.get("type") != "turn.completed":
            continue
        usage = event.get("usage")
        if not isinstance(usage, dict):
            return unknown
        try:
            usage = token_counts(usage)
        except ValidationError:
            return unknown
        if not all(key in usage for key in required):
            return unknown
        for key in (cached, "reasoning_tokens"):
            if key not in usage:
                totals.pop(key, None)
        for key in totals:
            totals[key] += usage[key]
        turns += 1
    return {**unknown, "reported": True, "completed_turns": turns, **totals} if turns else unknown


_CLAUDE_WARNING = "[claude-code:unrecognized_model] "
_AGY_DENIAL = ('agy: no output produced — a tool required the "command" permission that headless mode '
               'cannot prompt for, so it was auto-denied.')
_AGY_DENIAL_HELP = (' Add an allow-rule under permissions.allow in settings.json (e.g. command(<target>)). '
                    'Alternatively, re-run with --dangerously-skip-permissions to auto-approve all tools.')


def _worker_envelope(source, raw, requested_model):
    # stderr shares the log with stdout. Only remove a single known diagnostic,
    # corroborated by the result. Never scan for a JSON-looking line in prose.
    warning = None
    denied = False
    if source == "claude_json" and raw.startswith(_CLAUDE_WARNING):
        line, _, raw = raw.partition("\n")
        notice = outcome.parse_json(line[len(_CLAUDE_WARNING):])
        fields(notice, ("model",), ("query_source",))
        if "query_source" in notice:
            text(notice["query_source"], "query_source", 256)
        warning = notice["model"]
        validate_model("claude", warning)
        require(requested_model is None or requested_model == warning, "Unexpected model warning")
    elif source == "agy_json" and raw.startswith(_AGY_DENIAL):
        line, _, raw = raw.partition("\n")
        require(line.rstrip("\r") in (_AGY_DENIAL, _AGY_DENIAL + _AGY_DENIAL_HELP), "Unexpected agy diagnostic")
        denied = True

    envelope = outcome.parse_json(raw)
    require(isinstance(envelope, dict), "Expected structured worker output")
    if warning is not None:
        models = envelope.get("modelUsage")
        require(envelope.get("subtype") == "success" and envelope.get("is_error") is False
                and isinstance(models, dict) and list(models) == [warning]
                and isinstance(models[warning], dict), "Uncorroborated model warning")
    if denied:
        actions = envelope.get("denied_actions")
        require(envelope.get("response") == "" and isinstance(actions, list)
                and any(isinstance(a, dict) and a.get("action") == "command" for a in actions)
                and "status" in envelope, "Uncorroborated agy denial")
    return envelope


def _agy_counts(envelope):
    require("type" not in envelope and envelope.get("status") == "SUCCESS", "Unexpected agy result")
    text(envelope.get("conversation_id"), "conversation_id", 256)
    usage = envelope.get("usage")
    fields(usage, ("input_tokens", "output_tokens", "total_tokens", "cache_read_tokens"), ("thinking_tokens",))
    # Native agy excludes cache reads from both input and total. Thinking
    # tokens are already included in output. Validate the wire total first.
    counts = {"input_tokens": usage["input_tokens"], "output_tokens": usage["output_tokens"],
              "cache_read_input_tokens": usage["cache_read_tokens"]}
    if "thinking_tokens" in usage:
        counts["reasoning_tokens"] = usage["thinking_tokens"]
    counts = token_counts(counts, separate_cache=True)
    total = integer(usage["total_tokens"], "total_tokens", 0, 2 * 10**12)
    require(counts["input_tokens"] + counts["output_tokens"] == total, "Conflicting agy token total")
    return counts


def worker_usage(adapter, path, *, structured=False, requested_model=None):
    source = ADAPTERS[adapter].usage_format
    if source == "codex_jsonl":
        return codex_log_usage(path)
    unknown = {"source": source, "reported": False}
    # A free-form answer that resembles a usage envelope is still model output.
    if not structured or source not in ("claude_json", "agy_json"):
        return unknown
    try:
        envelope = _worker_envelope(source, read_text(path), requested_model)
        if source == "agy_json" and ("status" in envelope or "conversation_id" in envelope):
            counts = _agy_counts(envelope)
        else:
            if envelope.get("type") != "result":
                return unknown
            counts = token_counts(envelope.get("usage"), separate_cache=source == "claude_json")
        if "total_input_tokens" not in counts or "output_tokens" not in counts:
            return unknown
        counts["input_tokens"] = counts["total_input_tokens"]
        models = envelope.get("modelUsage")
        if models is not None and not isinstance(models, dict):
            return unknown
        if models and len(models) > 1:
            counts["multiple_models"] = True
        elif models:
            counts["served_model"] = next(iter(models))
            validate_model(adapter, counts["served_model"])
        return {**unknown, "reported": True, **counts}
    except (MaoError, OSError, ValueError, RecursionError):
        return unknown


def read_json(path: Path, *, max_bytes: int = MAX_JSON_BYTES) -> dict:
    return outcome.parse_json(read_text(path, max_bytes=max_bytes))


def atomic_json(path: Path, value: dict) -> None:
    atomic_text(path, canonical(value) + "\n")


def atomic_text(path: Path, value: str) -> None:
    require(not path.is_symlink(), "Automation files cannot be symlinks")
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(value)
            output.flush()
            os.fsync(output.fileno())
            output.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


@contextmanager
def session_lock(directory: Path):
    import fcntl

    directory.mkdir(parents=True, exist_ok=True)
    require(not directory.is_symlink(), "Automation directory cannot be a symlink")
    descriptor = os.open(directory / "controller.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ConflictError("Another controller owns this automation session") from None
        yield
    finally:
        os.close(descriptor)


def execute_json(command: list[str], request: dict, directory: Path, timeout: int) -> dict:
    payload = (canonical(request) + "\n").encode("utf-8")
    require(len(payload) <= MAX_JSON_BYTES, "Command request exceeds the JSON byte budget")
    with tempfile.TemporaryFile() as source, tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
        source.write(payload)
        source.seek(0)
        process = subprocess.Popen(command, cwd=directory, stdin=source, stdout=output, stderr=errors,
                                   start_new_session=True)
        deadline = time.monotonic() + timeout
        failure = None
        try:
            while True:
                if output.tell() > MAX_JSON_BYTES or errors.tell() > MAX_JSON_BYTES:
                    failure = "Command exceeded its output byte budget"
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    failure = "Command exceeded its timeout"
                    break
                try:
                    process.wait(timeout=min(0.2, max(0.01, remaining)))
                    break
                except subprocess.TimeoutExpired:
                    continue
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
        if failure:
            raise BlockedError(failure)
        require(output.tell() <= MAX_JSON_BYTES and errors.tell() <= MAX_JSON_BYTES,
                "Command exceeded its output byte budget")
        if process.returncode != 0:
            raise BlockedError("Approved JSON command failed", details={"exit_code": process.returncode})
        output.seek(0)
        try:
            result = outcome.parse_json(output.read(MAX_JSON_BYTES).decode("utf-8"))
        except (UnicodeError, ValueError) as error:
            raise ValidationError("Approved command did not return strict UTF-8 JSON") from error
        require(isinstance(result, dict), "Approved command must return a JSON object")
        return result


class Journal:
    def __init__(self, directory: Path, identity: dict):
        self.directory = directory
        self.path = directory / "session.json"
        if self.path.exists():
            self.data = read_json(self.path, max_bytes=16 * MAX_JSON_BYTES)
            require(self.data["identity"] == identity, "Automation policy, contract, state directory or output changed")
        else:
            self.data = {"identity": identity, "run_id": None, "commands": {}, "events": [], "workers": {}}
            self.save()

    def save(self):
        atomic_json(self.path, self.data)

    def event(self, kind: str, **values):
        self.data["events"].append({"kind": kind, **values})
        self.save()

    def command(self, store, purpose: str, config: dict, request: dict, *, identity: dict | None = None) -> dict:
        key = purpose + "-" + digest(request if identity is None else identity)
        record = self.data["commands"].get(key)
        if record:
            if record["status"] == "completed":
                response = read_json(self.directory / "commands" / (key + ".response.json"))
                require(digest(response) == record["response_digest"], "Journaled command response changed")
                return response
            raise BlockedError("An earlier command did not complete; inspect its journal before any retry",
                               details={"command_id": key, "status": record["status"]})
        spent = sum(item["purpose"] == purpose for item in self.data["commands"].values())
        if spent >= config["max_calls"]:
            raise BlockedError("Automation command-call budget exhausted", details={"purpose": purpose})
        reservation = "auto-" + digest({"session": self.data["identity"], "command": key})[:32]
        store.reserve_pool(config["pool_id"], reservation, wave_id=self.data["identity"]["wave_id"])
        command_recorded = False
        try:
            commands = self.directory / "commands"
            commands.mkdir(exist_ok=True)
            require(not commands.is_symlink(), "Command journal directory cannot be a symlink")
            atomic_json(commands / (key + ".request.json"), request)
            self.data["commands"][key] = {"purpose": purpose, "status": "started", "request_digest": digest(request),
                                         "reservation": reservation}
            command_recorded = True
            if "gateway" in config:
                self.data["commands"][key]["usage"] = {
                    "provider": config["gateway"]["provider"], "requested_model": config["gateway"]["model"],
                    "reported": False, "source": "unavailable",
                }
            self.save()
            if "gateway" in config:
                require(purpose == "planner", "Native model output cannot replace independent verification")
                result = execute_json(
                    [sys.executable, str(Path(__file__).with_name("model_gateway.py"))],
                    {"gateway": config["gateway"], "request": request, "timeout_sec": config["timeout_sec"]},
                    self.directory, config["timeout_sec"],
                )
                require(isinstance(result.get("usage"), dict), "Native planner usage envelope is invalid")
                self.data["commands"][key]["usage"].update(result["usage"])
                self.save()
                if "error" in result:
                    raise BlockedError("Native planner did not produce a usable proposal", details=result["error"])
                response = result["response"]
            else:
                response = execute_json(config["command"], request, self.directory, config["timeout_sec"])
        except BaseException:
            if command_recorded:
                self.data["commands"][key]["status"] = "interrupted_or_failed"
                self.save()
            raise
        finally:
            store.release_pool(config["pool_id"], reservation)
        atomic_json(commands / (key + ".response.json"), response)
        self.data["commands"][key].update(status="completed", response_digest=digest(response))
        self.save()
        return response
