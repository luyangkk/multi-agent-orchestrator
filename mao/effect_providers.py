"""Built-in fixture effect providers and their I/O boundaries."""

from __future__ import annotations

from contextlib import contextmanager
import ctypes
import errno
import http.client
import ipaddress
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryFile
from types import MappingProxyType
from typing import Any, Callable, Iterator
from urllib.parse import urlencode, urlsplit

from mao import effect_fixture, outcome
from mao.effects import EffectBroker, EffectReadback, EffectRequest, credential_reference
from mao.errors import BlockedError, ValidationError
from mao.models import ensure_private_dir, open_regular_nofollow


_LIMIT = 16384
_TIMEOUT = 5
_COMMAND_ARGV = ["mao-effect-fixture", "apply"]
_READBACK_ARGV = ["mao-effect-fixture", "readback"]


def _local_http(target: str):
    try:
        url = urlsplit(target)
        if (
            url.scheme != "http" or not ipaddress.ip_address(url.hostname or "").is_loopback
            or url.port is None or url.username is not None or "?" in target or "#" in target
            or not url.path.startswith("/") or any(ord(char) <= 32 or ord(char) >= 127 for char in target)
            or url.path.startswith("//")
        ):
            raise ValueError
    except ValueError:
        raise ValidationError("HTTP effects require a numeric loopback URL, explicit port and path") from None
    return url


def _validate_mock_effect(effect: dict[str, Any]) -> frozenset[str]:
    if effect.get("params", {}).get("response", "ack") not in ("ack", "drop", "reject"):
        raise ValidationError("Invalid mock effect response mode")
    return frozenset({"args", "response"})


def _validate_http_effect(effect: dict[str, Any]) -> frozenset[str]:
    _local_http(effect["target"])
    return frozenset({"args", "credential_ref"})


def _validate_command_effect(effect: dict[str, Any]) -> frozenset[str]:
    _command_action(effect.get("params", {}))
    return frozenset({"args", "argv", "readback_argv"})


def _validate_broker_effect(_effect: dict[str, Any]) -> frozenset[str]:
    return frozenset({"args", "credential_ref"})


EFFECT_VALIDATORS: MappingProxyType[str, Callable[[dict[str, Any]], frozenset[str]]] = MappingProxyType({
    "mock": _validate_mock_effect,
    "http": _validate_http_effect,
    "command": _validate_command_effect,
    "broker": _validate_broker_effect,
})


def validate_effect(effect: dict[str, Any]) -> None:
    validator = EFFECT_VALIDATORS.get(effect["kind"])
    if validator is None:
        # Existing TaskSpecs can carry other provider names. A managed intent requires a registered kind.
        return
    allowed = validator(effect)
    params = effect.get("params", {})
    if params.keys() - allowed - {"compensates"}:
        raise ValidationError("Unsupported effect params")
    if "args" in params and not isinstance(params["args"], dict):
        raise ValidationError("Effect args must be an object")
    if "credential_ref" in params:
        credential_reference(params["credential_ref"])


def _credential(ref: dict[str, str] | None) -> str | None:
    if ref is None:
        return None
    try:
        kind, name = ref["kind"], ref["name"]
        if kind == "env":
            value = os.environ[name]
        elif kind == "file":
            fd = open_regular_nofollow(Path(name), os.O_RDONLY | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as stream:
                value = stream.read(4097).decode("ascii").rstrip("\r\n")
        else:
            result = subprocess.run(
                ["/usr/bin/security", "find-generic-password", "-s", name, "-w"],
                env={}, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                check=True, timeout=_TIMEOUT,
            )
            value = result.stdout.decode("ascii").rstrip("\r\n")
        if not value or len(value) > 4096 or any(not 32 < ord(char) < 127 for char in value):
            raise ValueError
        return value
    except (KeyError, OSError, ValueError, subprocess.SubprocessError):
        raise BlockedError("Effect credential reference is unavailable") from None


def _as_readback(record: Any, *, include_audit: bool = True) -> EffectReadback:
    return EffectReadback(
        record["idempotency_key"], record["intent_sha"], record["state"],
        record.get("audit_id") if include_audit else None,
    )


class MockExecutor:
    def __init__(self, root: Path):
        self.root = root

    def prepare(self, request: EffectRequest) -> None:
        ensure_private_dir(self.root, reject_symlink=True)

    def execute(self, request: EffectRequest) -> str:
        mode = request.params.get("response", "ack")
        record = effect_fixture.apply(
            self.root, request.binding(), "not_applied" if mode == "reject" else "applied",
        )
        if mode == "drop":
            raise TimeoutError("Fixture response dropped after apply")
        return record["audit_id"]

    def readback(self, request: EffectRequest, audit_id: str | None) -> EffectReadback:
        return _as_readback(effect_fixture.read(self.root, request.binding()))


class HttpExecutor:
    def prepare(self, request: EffectRequest) -> None:
        _local_http(request.target)
        _credential(request.params.get("credential_ref"))

    def _request(self, request: EffectRequest, method: str, audit_id: str | None = None) -> Any:
        url = _local_http(request.target)
        headers = {
            "Idempotency-Key": request.idempotency_key,
            "X-Effect-Intent": request.intent_sha,
        }
        credential = _credential(request.params.get("credential_ref"))
        if credential is not None:
            headers["Authorization"] = "Bearer " + credential
        body, path = None, url.path
        if method == "POST":
            headers["Content-Type"] = "application/json"
            body = outcome.canonical_json({**request.binding(), "args": request.params.get("args", {})})
        else:
            query = {"idempotency_key": request.idempotency_key}
            if audit_id is not None:
                if credential and credential in audit_id:
                    raise ValueError("Invalid HTTP effect audit reference")
                query["audit_id"] = audit_id
            path += "?" + urlencode(query)

        connection = http.client.HTTPConnection(url.hostname, url.port, timeout=_TIMEOUT)
        try:
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            if response.status != 200:
                raise ValueError("HTTP effect did not return a bound record")
            raw = response.read(_LIMIT + 1)
            if len(raw) > _LIMIT:
                raise ValueError("HTTP effect response exceeds the fixture limit")
            record = outcome.parse_json(raw.decode("utf-8"))
            if record["idempotency_key"] != request.idempotency_key or record["intent_sha"] != request.intent_sha:
                raise ValueError("HTTP effect response binding mismatch")
            # An endpoint may echo a credential. Keep it out of audit metadata even in hashed form.
            audit_id = record.get("audit_id")
            if credential and isinstance(audit_id, str) and credential in audit_id:
                record.pop("audit_id")
            return record
        finally:
            connection.close()

    def execute(self, request: EffectRequest) -> str | None:
        return self._request(request, "POST").get("audit_id")

    def readback(self, request: EffectRequest, audit_id: str | None) -> EffectReadback:
        return _as_readback(self._request(request, "GET", audit_id))


def _command_action(params: dict[str, Any]) -> None:
    if params.get("argv", _COMMAND_ARGV) != _COMMAND_ARGV or params.get("readback_argv", _READBACK_ARGV) != _READBACK_ARGV:
        raise ValidationError("Command effect argv must match the built-in fixture allowlist")


@contextmanager
def _command_filter(root: Path) -> Iterator[int]:
    """Deny creation of network sockets even where a network namespace is unavailable."""
    try:
        lib = ctypes.CDLL("libseccomp.so.2")
    except OSError:
        raise BlockedError("Command effects require libseccomp") from None
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_release.argtypes = [ctypes.c_void_p]
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    lib.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
    lib.seccomp_export_bpf.argtypes = [ctypes.c_void_p, ctypes.c_int]

    allow, deny = 0x7FFF0000, 0x00050000 | errno.EPERM
    ctx = lib.seccomp_init(allow)
    if not ctx:
        raise BlockedError("Cannot initialize the command effect sandbox")
    try:
        for name in (b"socket", b"socketpair", b"io_uring_setup"):
            number = lib.seccomp_syscall_resolve_name(name)
            if number < 0 or lib.seccomp_rule_add(ctx, deny, number, 0) != 0:
                raise BlockedError("Cannot restrict command effect sockets")
        with TemporaryFile(dir=root) as rules:
            if lib.seccomp_export_bpf(ctx, rules.fileno()) != 0:
                raise BlockedError("Cannot export the command effect sandbox")
            rules.seek(0)
            yield rules.fileno()
    finally:
        lib.seccomp_release(ctx)


class CommandExecutor:
    def __init__(self, root: Path):
        self.root = root

    def prepare(self, request: EffectRequest) -> None:
        _command_action(request.params)
        if not all(os.access(path, os.X_OK) for path in ("/usr/bin/bwrap", "/usr/bin/python3")):
            raise BlockedError("Command effects require Linux bubblewrap and /usr/bin/python3")
        ensure_private_dir(self.root, reject_symlink=True)
        # Verify the sandbox before claiming an invocation.
        self._run(None, "probe")

    def _run(self, request: EffectRequest | None, action: str) -> Any:
        fixture = Path(effect_fixture.__file__).resolve()
        mount_mode = "--bind" if action == "apply" else "--ro-bind"
        command = (
            ["/usr/bin/python3", "-I", "-S", "-B", "/fixture.py", action]
            if request is not None else
            ["/usr/bin/python3", "-I", "-S", "-B", "-c",
             "import errno, socket\ntry: socket.socket()\nexcept OSError as e: assert e.errno == errno.EPERM\n"
             "else: raise SystemExit(1)"]
        )
        with _command_filter(self.root) as rules:
            try:
                result = subprocess.run(
                    [
                        "/usr/bin/bwrap", "--unshare-all", "--share-net", "--die-with-parent", "--new-session",
                        "--cap-drop", "ALL", "--seccomp", str(rules), "--ro-bind", "/usr", "/usr",
                        "--symlink", "usr/lib", "/lib", "--symlink", "usr/lib64", "/lib64",
                        "--ro-bind", str(fixture), "/fixture.py", mount_mode, str(self.root), "/effect",
                        "--chdir", "/effect", "--", *command,
                    ],
                    input=outcome.canonical_json(request.binding()).encode() if request is not None else b"",
                    env={}, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, pass_fds=(rules,),
                    check=True, timeout=_TIMEOUT,
                )
            except (OSError, subprocess.SubprocessError):
                raise BlockedError("The sandboxed command effect did not return a result") from None
        return outcome.parse_json(result.stdout.decode()) if request is not None else None

    def execute(self, request: EffectRequest) -> str:
        return self._run(request, "apply")["audit_id"]

    def readback(self, request: EffectRequest, audit_id: str | None) -> EffectReadback:
        return _as_readback(self._run(request, "readback"))


def builtin_broker(state_dir: Path) -> EffectBroker:
    return EffectBroker({
        "mock": MockExecutor(state_dir / "effect-mock"),
        "http": HttpExecutor(),
        "command": CommandExecutor(state_dir / "effect-command"),
    })
