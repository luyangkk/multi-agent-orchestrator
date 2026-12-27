"""Whitelisted, isolated CODEX_HOME synthesis and cleanup (stdlib-only, Python 3.9+)."""

from __future__ import annotations

import math
import os
from pathlib import Path
import re
import shutil
from typing import Any, Mapping

from mao.errors import ConflictError, ValidationError
from mao.models import ensure_private_dir, open_regular_nofollow, read_bounded_utf8_fd


MAX_CODEX_CONFIG_BYTES = 512 * 1024
CODEX_CONNECTION_TOP_LEVEL_KEYS = (
    "model",
    "model_provider",
    "model_providers",
    "oss_provider",
    "chatgpt_base_url",
    "openai_base_url",
    "cli_auth_credentials_store",
    "forced_login_method",
    "forced_chatgpt_workspace_id",
)
CODEX_PROFILE_CONNECTION_KEYS = (
    "model",
    "model_provider",
    "oss_provider",
)

_BARE_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_HEX_RE = re.compile(r"^[0-9A-Fa-f]+$")
_ESCAPE_MAP = {
    "b": "\b",
    "t": "\t",
    "n": "\n",
    "f": "\f",
    "r": "\r",
    '"': '"',
    "\\": "\\",
}
_RENDER_ESCAPES = {
    "\\": "\\\\",
    '"': '\\"',
    "\b": "\\b",
    "\t": "\\t",
    "\n": "\\n",
    "\f": "\\f",
    "\r": "\\r",
}


def resolve_source_codex_home(env: Mapping[str, str] | None = None) -> Path:
    """Resolve the caller's source CODEX_HOME directory without mutating anything."""
    source_env = os.environ if env is None else env
    raw = (source_env.get("CODEX_HOME") or "").strip() or "~/.codex"
    return Path(os.path.abspath(os.path.expanduser(raw)))


class _TomlSubsetParser:
    """Self-contained stdlib TOML subset parser fallback for Python 3.9/3.10."""

    def __init__(self, text: str) -> None:
        self.text = text.replace("\r\n", "\n")
        self.n = len(self.text)
        self.pos = 0

    def _error(self, message: str) -> ValidationError:
        line = self.text.count("\n", 0, self.pos) + 1
        return ValidationError(f"Invalid TOML in Codex config at line {line}: {message}")

    def _peek(self, offset: int = 0) -> str:
        idx = self.pos + offset
        return self.text[idx] if idx < self.n else ""

    def _skip_ws_inline(self) -> None:
        while self.pos < self.n and self.text[self.pos] in (" ", "\t"):
            self.pos += 1

    def _skip_comment(self) -> None:
        if self._peek() == "#":
            while self.pos < self.n and self.text[self.pos] != "\n":
                self.pos += 1

    def _skip_ws_and_comments(self) -> None:
        while self.pos < self.n:
            ch = self.text[self.pos]
            if ch in (" ", "\t", "\n"):
                self.pos += 1
            elif ch == "#":
                self._skip_comment()
            else:
                break

    def _read_basic_escape(self) -> str:
        if self.pos >= self.n:
            raise self._error("unterminated escape sequence")
        esc = self.text[self.pos]
        self.pos += 1
        if esc in _ESCAPE_MAP:
            return _ESCAPE_MAP[esc]
        if esc == "u":
            hex_part = self.text[self.pos : self.pos + 4]
            if len(hex_part) != 4 or not _HEX_RE.fullmatch(hex_part):
                raise self._error("invalid \\uXXXX escape")
            self.pos += 4
            code = int(hex_part, 16)
            if 0xD800 <= code <= 0xDFFF:
                raise self._error("surrogate code point in \\uXXXX escape")
            return chr(code)
        if esc == "U":
            hex_part = self.text[self.pos : self.pos + 8]
            if len(hex_part) != 8 or not _HEX_RE.fullmatch(hex_part):
                raise self._error("invalid \\UXXXXXXXX escape")
            self.pos += 8
            code = int(hex_part, 16)
            if code > 0x10FFFF or 0xD800 <= code <= 0xDFFF:
                raise self._error("invalid code point in \\UXXXXXXXX escape")
            return chr(code)
        raise self._error(f"unknown escape sequence \\{esc}")

    def _parse_basic_string(self) -> str:
        self.pos += 1  # consume opening '"'
        out: list[str] = []
        while self.pos < self.n:
            ch = self.text[self.pos]
            if ch == '"':
                self.pos += 1
                return "".join(out)
            if ch == "\n":
                raise self._error("newline inside basic string")
            if ch == "\\":
                self.pos += 1
                out.append(self._read_basic_escape())
            else:
                out.append(ch)
                self.pos += 1
        raise self._error("unterminated basic string")

    def _parse_multiline_basic_string(self) -> str:
        self.pos += 3  # consume '"""'
        if self._peek() == "\n":
            self.pos += 1
        out: list[str] = []
        while self.pos < self.n:
            if self.text.startswith('"""', self.pos):
                # Allow up to two extra quotes immediately before closing delimiter.
                quote_run = 0
                while self._peek(quote_run) == '"':
                    quote_run += 1
                if quote_run > 5:
                    raise self._error("too many consecutive quotes in multiline basic string")
                out.append('"' * (quote_run - 3))
                self.pos += quote_run
                return "".join(out)
            ch = self.text[self.pos]
            if ch == "\\":
                self.pos += 1
                if self._peek() in (" ", "\t", "\n"):
                    save = self.pos
                    while self._peek() in (" ", "\t"):
                        self.pos += 1
                    if self._peek() == "\n":
                        while self._peek() in (" ", "\t", "\n"):
                            self.pos += 1
                        continue
                    self.pos = save
                out.append(self._read_basic_escape())
            else:
                out.append(ch)
                self.pos += 1
        raise self._error("unterminated multiline basic string")

    def _parse_literal_string(self) -> str:
        self.pos += 1  # consume opening "'"
        start = self.pos
        while self.pos < self.n:
            ch = self.text[self.pos]
            if ch == "'":
                val = self.text[start : self.pos]
                self.pos += 1
                return val
            if ch == "\n":
                raise self._error("newline inside literal string")
            self.pos += 1
        raise self._error("unterminated literal string")

    def _parse_multiline_literal_string(self) -> str:
        self.pos += 3  # consume "'''"
        if self._peek() == "\n":
            self.pos += 1
        start = self.pos
        while self.pos < self.n:
            if self.text.startswith("'''", self.pos):
                quote_run = 0
                while self._peek(quote_run) == "'":
                    quote_run += 1
                if quote_run > 5:
                    raise self._error("too many consecutive quotes in multiline literal string")
                end = self.pos + (quote_run - 3)
                self.pos += quote_run
                return self.text[start:end]
            self.pos += 1
        raise self._error("unterminated multiline literal string")

    def _parse_key_segment(self) -> str:
        self._skip_ws_inline()
        ch = self._peek()
        if ch == '"':
            if self.text.startswith('"""', self.pos):
                raise self._error("multiline string is not a valid key")
            return self._parse_basic_string()
        if ch == "'":
            if self.text.startswith("'''", self.pos):
                raise self._error("multiline string is not a valid key")
            return self._parse_literal_string()
        start = self.pos
        while self.pos < self.n and (self.text[self.pos].isalnum() or self.text[self.pos] in ("_", "-")):
            self.pos += 1
        if self.pos == start:
            raise self._error("expected key")
        return self.text[start : self.pos]

    def _parse_key_path(self) -> list[str]:
        parts = [self._parse_key_segment()]
        while True:
            self._skip_ws_inline()
            if self._peek() == ".":
                self.pos += 1
                parts.append(self._parse_key_segment())
            else:
                break
        return parts

    def _parse_array(self) -> list[Any]:
        self.pos += 1  # consume '['
        items: list[Any] = []
        while True:
            self._skip_ws_and_comments()
            if self.pos >= self.n:
                raise self._error("unterminated array")
            if self._peek() == "]":
                self.pos += 1
                return items
            items.append(self._parse_value())
            self._skip_ws_and_comments()
            ch = self._peek()
            if ch == ",":
                self.pos += 1
                continue
            if ch == "]":
                self.pos += 1
                return items
            raise self._error("expected ',' or ']' in array")

    def _parse_inline_table(self) -> dict[str, Any]:
        self.pos += 1  # consume '{'
        table: dict[str, Any] = {}
        self._skip_ws_inline()
        if self._peek() == "}":
            self.pos += 1
            return table
        while True:
            self._skip_ws_inline()
            key_path = self._parse_key_path()
            self._skip_ws_inline()
            if self._peek() != "=":
                raise self._error("expected '=' in inline table")
            self.pos += 1
            self._skip_ws_inline()
            value = self._parse_value()
            self._assign_path(table, key_path, value)
            self._skip_ws_inline()
            ch = self._peek()
            if ch == ",":
                self.pos += 1
                continue
            if ch == "}":
                self.pos += 1
                return table
            raise self._error("expected ',' or '}' in inline table")

    def _parse_scalar_token(self) -> Any:
        start = self.pos
        while self.pos < self.n and self.text[self.pos] not in (" ", "\t", "\n", "#", ",", "]", "}"):
            self.pos += 1
        token = self.text[start : self.pos]
        if not token:
            raise self._error("expected value")
        if token == "true":
            return True
        if token == "false":
            return False
        if token in ("inf", "+inf"):
            return math.inf
        if token == "-inf":
            return -math.inf
        if token in ("nan", "+nan", "-nan"):
            return math.nan
        cleaned = token.replace("_", "")
        if re.fullmatch(r"[+-]?(?:0|[1-9][0-9]*)", cleaned):
            return int(cleaned, 10)
        if re.fullmatch(r"0x[0-9A-Fa-f]+", cleaned):
            return int(cleaned, 16)
        if re.fullmatch(r"0o[0-7]+", cleaned):
            return int(cleaned, 8)
        if re.fullmatch(r"0b[01]+", cleaned):
            return int(cleaned, 2)
        if re.fullmatch(r"[+-]?(?:0|[1-9][0-9]*)(?:\.[0-9]+(?:[eE][+-]?[0-9]+)?|[eE][+-]?[0-9]+)", cleaned):
            return float(cleaned)
        # Preserve unrecognized TOML literal types (e.g., datetimes) as strings during fallback parse.
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}(?:[Tt ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:\d{2})?)?", token):
            return token
        if re.fullmatch(r"\d{2}:\d{2}:\d{2}(?:\.\d+)?", token):
            return token
        raise self._error(f"invalid value {token!r}")

    def _parse_value(self) -> Any:
        self._skip_ws_inline()
        if self.pos >= self.n:
            raise self._error("expected value")
        if self.text.startswith('"""', self.pos):
            return self._parse_multiline_basic_string()
        if self.text.startswith("'''", self.pos):
            return self._parse_multiline_literal_string()
        ch = self._peek()
        if ch == '"':
            return self._parse_basic_string()
        if ch == "'":
            return self._parse_literal_string()
        if ch == "[":
            return self._parse_array()
        if ch == "{":
            return self._parse_inline_table()
        return self._parse_scalar_token()

    def _ensure_table(self, root: dict[str, Any], path: list[str]) -> dict[str, Any]:
        cur = root
        for part in path:
            existing = cur.get(part)
            if existing is None:
                nxt: dict[str, Any] = {}
                cur[part] = nxt
                cur = nxt
            elif isinstance(existing, dict):
                cur = existing
            else:
                raise self._error(f"key {part!r} conflicts with existing non-table value")
        return cur

    def _assign_path(self, table: dict[str, Any], path: list[str], value: Any) -> None:
        cur = self._ensure_table(table, path[:-1]) if len(path) > 1 else table
        leaf = path[-1]
        if leaf in cur:
            raise self._error(f"duplicate key {leaf!r}")
        cur[leaf] = value

    def parse(self) -> dict[str, Any]:
        root: dict[str, Any] = {}
        current: dict[str, Any] | None = root
        while True:
            self._skip_ws_and_comments()
            if self.pos >= self.n:
                break
            if self._peek() == "[":
                if self._peek(1) == "[":
                    # Skip [[array_of_tables]] entries cleanly without polluting previous tables.
                    self.pos += 2
                    self._parse_key_path()
                    self._skip_ws_inline()
                    if not self.text.startswith("]]", self.pos):
                        raise self._error("expected ']]'")
                    self.pos += 2
                    self._skip_ws_inline()
                    self._skip_comment()
                    if self.pos < self.n and self._peek() != "\n":
                        raise self._error("unexpected trailing characters after table array header")
                    current = None
                else:
                    self.pos += 1
                    path = self._parse_key_path()
                    self._skip_ws_inline()
                    if self._peek() != "]":
                        raise self._error("expected ']'")
                    self.pos += 1
                    self._skip_ws_inline()
                    self._skip_comment()
                    if self.pos < self.n and self._peek() != "\n":
                        raise self._error("unexpected trailing characters after table header")
                    current = self._ensure_table(root, path)
                continue

            key_path = self._parse_key_path()
            self._skip_ws_inline()
            if self._peek() != "=":
                raise self._error("expected '=' after key")
            self.pos += 1
            value = self._parse_value()
            self._skip_ws_inline()
            self._skip_comment()
            if self.pos < self.n and self._peek() != "\n":
                raise self._error("unexpected trailing characters after value")
            if current is not None:
                self._assign_path(current, key_path, value)
        return root


def _parse_toml_fallback(text: str) -> dict[str, Any]:
    """Parse TOML using the built-in stdlib subset parser (Python 3.9/3.10 fallback)."""
    return _TomlSubsetParser(text).parse()


def parse_toml(text: str) -> dict[str, Any]:
    """Parse TOML text using tomllib (3.11+), tomli, or the stdlib subset fallback."""
    if not isinstance(text, str):
        raise ValidationError("Codex config TOML input must be a string")
    try:
        import tomllib  # type: ignore[import-not-found]
    except ImportError:
        try:
            import tomli as tomllib  # type: ignore[import-not-found,no-redef]
        except ImportError:
            return _parse_toml_fallback(text)
    try:
        parsed = tomllib.loads(text)
    except Exception as exc:
        raise ValidationError(f"Invalid TOML in Codex config: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValidationError("Codex config root must be a TOML table")
    return parsed


def _sanitize_toml_value(value: Any) -> tuple[bool, Any]:
    if isinstance(value, bool):
        return True, value
    if isinstance(value, int):
        return True, value
    if isinstance(value, float):
        if math.isfinite(value):
            return True, value
        return False, None
    if isinstance(value, str):
        return True, value
    if isinstance(value, list):
        items: list[Any] = []
        for elem in value:
            ok, cleaned = _sanitize_toml_value(elem)
            if ok:
                items.append(cleaned)
        return True, items
    if isinstance(value, Mapping):
        table: dict[str, Any] = {}
        for key, elem in value.items():
            if not isinstance(key, str):
                continue
            ok, cleaned = _sanitize_toml_value(elem)
            if ok:
                table[key] = cleaned
        return True, table
    return False, None


def extract_connection_config(source: Mapping[str, Any]) -> dict[str, Any]:
    """Extract only whitelisted connection/provider keys from a parsed Codex config."""
    extracted: dict[str, Any] = {}
    for key in CODEX_CONNECTION_TOP_LEVEL_KEYS:
        if key in source:
            ok, cleaned = _sanitize_toml_value(source[key])
            if ok:
                extracted[key] = cleaned

    profile_name = source.get("profile")
    profiles = source.get("profiles")
    if isinstance(profile_name, str) and profile_name and isinstance(profiles, Mapping):
        profile_cfg = profiles.get(profile_name)
        if isinstance(profile_cfg, Mapping):
            for key in CODEX_PROFILE_CONNECTION_KEYS:
                if key in profile_cfg:
                    ok, cleaned = _sanitize_toml_value(profile_cfg[key])
                    if ok:
                        extracted[key] = cleaned
    return extracted


def _format_toml_string(value: str) -> str:
    parts: list[str] = ['"']
    for ch in value:
        if ch in _RENDER_ESCAPES:
            parts.append(_RENDER_ESCAPES[ch])
        else:
            code = ord(ch)
            if code < 0x20 or code == 0x7F:
                parts.append(f"\\u{code:04x}")
            else:
                parts.append(ch)
    parts.append('"')
    return "".join(parts)


def _format_toml_key(key: str) -> str:
    if _BARE_KEY_RE.fullmatch(key):
        return key
    return _format_toml_string(key)


def _format_toml_inline(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValidationError(f"Non-finite float is not valid TOML: {value!r}")
        return repr(value)
    if isinstance(value, str):
        return _format_toml_string(value)
    if isinstance(value, list):
        return "[" + ", ".join(_format_toml_inline(item) for item in value) + "]"
    if isinstance(value, Mapping):
        inner = ", ".join(
            f"{_format_toml_key(str(k))} = {_format_toml_inline(v)}"
            for k, v in value.items()
        )
        return "{" + inner + "}"
    raise ValidationError(f"Unsupported TOML value type: {type(value).__name__}")


def _emit_toml_table(lines: list[str], prefix: tuple[str, ...], table: Mapping[str, Any]) -> None:
    scalars: list[tuple[str, Any]] = []
    subtables: list[tuple[str, Mapping[str, Any]]] = []
    for key, value in table.items():
        if isinstance(value, Mapping) and value:
            subtables.append((str(key), value))
        else:
            scalars.append((str(key), value))

    if prefix and (scalars or not subtables):
        if lines:
            lines.append("")
        header = ".".join(_format_toml_key(part) for part in prefix)
        lines.append(f"[{header}]")

    for key, value in scalars:
        lines.append(f"{_format_toml_key(key)} = {_format_toml_inline(value)}")

    for key, value in subtables:
        _emit_toml_table(lines, (*prefix, key), value)


def render_toml(data: Mapping[str, Any]) -> str:
    """Serialize a mapping of TOML-compatible values into canonical TOML text."""
    lines: list[str] = []
    _emit_toml_table(lines, (), data)
    return ("\n".join(lines) + "\n") if lines else ""


def build_isolated_codex_config(
    source: Mapping[str, Any], *, workdir: str, web_search: str,
) -> str:
    """Build isolated Codex config.toml preserving only connection settings and hard fences."""
    config = extract_connection_config(source)
    config["mcp_servers"] = {}
    config["web_search"] = web_search
    config["projects"] = {workdir: {"trust_level": "untrusted"}}
    return render_toml(config)


def materialize_codex_home(
    target_dir: Path, *, source_home: Path, workdir: str, web_search: str,
) -> Path:
    """Create a private per-dispatch CODEX_HOME with whitelisted config.toml and auth.json symlink."""
    ensure_private_dir(target_dir.parent, reject_symlink=True)
    if os.path.lexists(target_dir):
        raise ConflictError(f"Refused pre-existing Codex home directory: {target_dir}")
    target_dir.mkdir(mode=0o700)
    try:
        same_dir = source_home.resolve(strict=False) == target_dir.resolve(strict=False)
        parsed: dict[str, Any] = {}
        source_config = source_home / "config.toml"
        if not same_dir and source_config.is_file():
            try:
                cfg_fd = os.open(source_config, os.O_RDONLY)
            except OSError as exc:
                raise ValidationError(f"Could not read source Codex config {source_config}: {exc}") from exc
            raw_text = read_bounded_utf8_fd(
                cfg_fd, max_bytes=MAX_CODEX_CONFIG_BYTES, path=source_config,
            )
            parsed = parse_toml(raw_text)

        synthesized = build_isolated_codex_config(parsed, workdir=workdir, web_search=web_search)
        out_path = target_dir / "config.toml"
        out_fd = open_regular_nofollow(
            out_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, harden_mode=0o600,
        )
        with os.fdopen(out_fd, "w", encoding="utf-8") as fh:
            fh.write(synthesized)

        source_auth = source_home / "auth.json"
        if not same_dir and source_auth.is_file():
            (target_dir / "auth.json").symlink_to(source_auth.resolve())
    except BaseException:
        shutil.rmtree(target_dir, ignore_errors=True)
        raise
    return target_dir


def cleanup_codex_home(target_dir: Path | None, *, state_dir: Path) -> None:
    """Best-effort safe removal of a per-dispatch CODEX_HOME directory."""
    if target_dir is None:
        return
    try:
        if target_dir.is_symlink():
            return
        expected_parent = Path(state_dir).resolve(strict=False) / "codex-homes"
        if target_dir.parent.resolve(strict=False) != expected_parent:
            return
        if target_dir.is_dir():
            shutil.rmtree(target_dir, ignore_errors=True)
    except OSError:
        pass
