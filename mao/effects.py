"""Requests and coordination for outcome-v2 effect executors."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import os
import re
from typing import Any, Iterator, Mapping, Protocol

from mao import outcome
from mao.errors import BlockedError, ConflictError, ValidationError
from mao.models import ensure_private_dir, open_regular_nofollow


KINDS = ("mock", "http", "command", "broker")
READBACK_STATES = ("applied", "not_applied", "unknown")
READBACK_COLLECTOR = "effect-readback"


def effect_key(value: Any) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,199}", value):
        raise ValidationError("Invalid effect idempotency key")
    return value


def credential_reference(value: Any) -> dict[str, str] | None:
    if value is None:
        return None
    if not isinstance(value, dict) or value.keys() != {"kind", "name"}:
        raise ValidationError("credential_ref requires kind and name")
    kind, name = value["kind"], value["name"]
    if kind not in ("env", "file", "keychain") or not isinstance(name, str) or not name or len(name) > 4096:
        raise ValidationError("Invalid credential reference")
    if kind == "file":
        if not os.path.isabs(name) or any(ord(char) < 32 for char in name):
            raise ValidationError("File credential reference requires an absolute path")
    elif not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.-]*", name):
        raise ValidationError("Invalid credential reference name")
    return value


def gate_category(action: str) -> str:
    words = set(re.findall(r"[a-z]+", action.lower()))
    if words & {"send", "sending", "email", "publish", "notify", "post", "message"}:
        return "sending"
    if words & {"spend", "spending", "pay", "purchase", "charge", "transfer"}:
        return "spending"
    if words & {"delete", "deleting", "destroy", "irreversible", "purge"}:
        return "deleting"
    return "other"


@dataclass(frozen=True)
class EffectRequest:
    dispatch_id: str
    effect_id: str
    intent_sha: str
    idempotency_key: str
    kind: str
    target: str
    action: str
    risk: str
    params: dict[str, Any]

    def binding(self) -> dict[str, str]:
        return {
            "idempotency_key": self.idempotency_key,
            "intent_sha": self.intent_sha,
            "args_digest": outcome.digest(self.params),
            "target": self.target,
            "action": self.action,
        }


@dataclass(frozen=True)
class EffectReadback:
    idempotency_key: str
    intent_sha: str
    state: str
    audit_id: str | None = None


class EffectExecutor(Protocol):
    def prepare(self, request: EffectRequest) -> None:
        """Validate local configuration before a write is claimed."""

    def execute(self, request: EffectRequest) -> str | None:
        """Apply the request and optionally return an audit reference."""

    def readback(self, request: EffectRequest, audit_id: str | None) -> EffectReadback:
        """Query independent provider state. An absent record may be inconclusive."""


class EffectBroker:
    """Route a frozen provider name to an executor supplied by the coordinator."""

    def __init__(self, executors: Mapping[str, EffectExecutor]):
        self._executors = dict(executors)

    def executor(self, request: EffectRequest) -> EffectExecutor:
        try:
            return self._executors[request.kind]
        except KeyError:
            raise ValidationError("No executor configured for the frozen effect provider") from None


def audit_digest(audit_id: Any) -> str | None:
    if audit_id is None:
        return None
    if not isinstance(audit_id, str) or not re.fullmatch(r"[A-Za-z0-9/+][A-Za-z0-9._:/+=-]{0,199}", audit_id):
        raise ValidationError("Invalid effect audit ID")
    return outcome.digest(audit_id)


class EffectService:
    def __init__(self, store: Any, broker: EffectBroker | None = None):
        self.store = store
        if broker is None:
            from mao.effect_providers import builtin_broker

            broker = builtin_broker(store.state_dir)
        self.broker = broker

    @contextmanager
    def _exclusive(self, key: str) -> Iterator[None]:
        # An open description is held across the provider call, even after SQLite commits.
        root = self.store.state_dir / "effect-locks"
        ensure_private_dir(root, reject_symlink=True)
        fd = open_regular_nofollow(root / outcome.digest(key), os.O_CREAT | os.O_RDWR, harden_mode=0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise BlockedError("The effect executor or reader already holds this key") from None
            yield
        finally:
            os.close(fd)

    def execute(
        self, dispatch_id: str, effect_id: str, key: str, *, args_digest: str | None = None,
    ) -> dict[str, Any]:
        request, last = self.store.effect_request(dispatch_id, effect_id, key, args_digest=args_digest)
        if last["state"] not in ("planned", "approved"):
            return dict(last, replayed=True)
        with self._exclusive(key):
            request, last = self.store.effect_request(dispatch_id, effect_id, key, args_digest=args_digest)
            if last["state"] not in ("planned", "approved"):
                return dict(last, replayed=True)
            executor = self.broker.executor(request)
            executor.prepare(request)
            start, claimed = self.store._begin_effect(request)
            if not claimed:
                return dict(start, replayed=True)
            try:
                audit_sha = audit_digest(executor.execute(request))
            except Exception:
                # Provider exceptions can carry credential material and cannot establish absence.
                return self.store._note_effect_response(request, start["id"], "response_lost", None)
            return self.store._note_effect_response(request, start["id"], "readback_required", audit_sha)

    def readback(
        self, dispatch_id: str, effect_id: str, key: str, *,
        audit_id: str | None = None, reconcile: bool = False,
    ) -> dict[str, Any]:
        self.store._outcome_coordinator()
        with self._exclusive(effect_key(key)):
            request, last = self.store.effect_request(dispatch_id, effect_id, key, readback=True)
            supplied_sha = audit_digest(audit_id)
            known_sha = last["event"].get("audit_id_digest")
            if known_sha and supplied_sha and known_sha != supplied_sha:
                raise ConflictError("Audit ID does not match the effect invocation")
            if last["state"] in ("confirmed", "failed"):
                if supplied_sha and supplied_sha != known_sha:
                    raise ConflictError("Audit ID is not established for this effect")
                return self.store._replay_effect_readback(last)
            if last["state"] not in ("in_flight", "unknown"):
                raise BlockedError("An effect invocation is required before readback")
            executor = self.broker.executor(request)
            try:
                evidence = executor.readback(request, audit_id)
                if (
                    evidence.idempotency_key != key or evidence.intent_sha != request.intent_sha
                    or evidence.state not in READBACK_STATES
                ):
                    raise ValueError("Readback binding mismatch")
                observed_sha = audit_digest(evidence.audit_id)
                if known_sha and observed_sha and known_sha != observed_sha:
                    raise ValueError("Readback audit ID mismatch")
                if supplied_sha and observed_sha != supplied_sha:
                    raise ValueError("Readback did not establish the requested audit ID")
                state = evidence.state
            except Exception:
                state, observed_sha = "unknown", None
            return self.store._record_effect_readback(
                request, last["id"], state, observed_sha or known_sha, reconcile=reconcile,
            )
