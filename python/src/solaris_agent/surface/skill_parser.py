"""Zero-dependency pure-stdlib Agent Skills (agentskills.io) SKILL.md parser and disk discovery."""

from collections import deque
import hashlib
import os
from pathlib import Path
import re
import stat as stat_mod
from typing import Any, Sequence

from ..definitions.skill import (
    MAX_SKILL_RESOURCES_PER_SKILL,
    DiscoveredSkill,
    ParsedSkill,
    SkillDirParseResult,
    SkillDiscoveryDiagnostic,
    SkillDiscoveryResult,
    SkillMarkdownParseResult,
    SkillResourceEntry,
    classify_skill_resource_kind,
    is_valid_skill_id,
)
from ..errors import ServiceError

DEFAULT_IGNORED_SKILL_DIRS: frozenset[str] = frozenset({
    ".git",
    "node_modules",
    "__pycache__",
    ".venv",
    "target",
})
DEFAULT_DISCOVER_MAX_DEPTH = 6
DEFAULT_DISCOVER_MAX_DIRECTORIES = 2000

_KNOWN_FRONTMATTER_KEYS: frozenset[str] = frozenset({
    "name",
    "description",
    "license",
    "compatibility",
    "metadata",
    "allowed-tools",
})

_BLOCK_SCALAR_RE = re.compile(
    r"^(?P<style>[|>])(?P<m1>[1-9]|[-+])?(?P<m2>[1-9]|[-+])?(?:\s+#.*)?$"
)
_KEY_LINE_RE = re.compile(r"^(?P<key>[^:#\s][^:]*?)\s*:(?:\s+(?P<val>.*)|\s*)$")


def _indent_of(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _has_leading_tab(line: str) -> bool:
    stripped = line.lstrip(" ")
    return stripped.startswith("\t")


def _parse_block_scalar_header(val_text: str) -> tuple[str, str, int | None] | None:
    """Return ``(style, chomp, explicit_indent)`` if ``val_text`` is a YAML block scalar indicator."""
    match = _BLOCK_SCALAR_RE.fullmatch(val_text.strip())
    if match is None:
        return None
    style = match.group("style")
    chomp = ""
    explicit_indent: int | None = None
    for part in (match.group("m1"), match.group("m2")):
        if not part:
            continue
        if part in ("-", "+"):
            if chomp:
                return None
            chomp = part
        elif part.isdigit():
            if explicit_indent is not None:
                return None
            explicit_indent = int(part)
    return style, chomp, explicit_indent


def _split_frontmatter(raw: str) -> tuple[list[str] | None, str, str | None]:
    """Extract frontmatter lines and trimmed Markdown body while honoring YAML block scalars.

    Returns ``(fm_lines, body, error_code)``. Indented ``---`` lines inside YAML block
    scalars (``|`` / ``>``) NEVER prematurely close frontmatter.
    """
    text = raw[1:] if raw.startswith("\ufeff") else raw
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    lines = text.split("\n")
    if not lines or lines[0].rstrip(" \t") != "---":
        return None, "", "missing-frontmatter"

    in_block = False
    block_parent_indent = 0
    close_idx: int | None = None

    for idx in range(1, len(lines)):
        line = lines[idx]
        if in_block:
            if not line.strip():
                continue
            if _indent_of(line) > block_parent_indent:
                continue
            in_block = False

        if _indent_of(line) == 0 and line.rstrip(" \t") in ("---", "..."):
            close_idx = idx
            break

        if not line.strip() or line.lstrip(" ").startswith("#"):
            continue
        km = _KEY_LINE_RE.match(line.lstrip(" "))
        if km is not None:
            val_part = (km.group("val") or "").strip()
            if val_part and _parse_block_scalar_header(val_part) is not None:
                in_block = True
                block_parent_indent = _indent_of(line)

    if close_idx is None:
        return None, "", "unterminated-frontmatter"

    fm_lines = lines[1:close_idx]
    body = "\n".join(lines[close_idx + 1 :]).strip()
    return fm_lines, body, None


def _consume_block_scalar(
    lines: list[str],
    start_idx: int,
    parent_indent: int,
    style: str,
    chomp: str,
    explicit_indent: int | None,
) -> tuple[str, int]:
    """Read a YAML literal (``|``) or folded (``>``) block scalar starting at ``start_idx``."""
    raw_block: list[str] = []
    idx = start_idx
    content_indent: int | None = (
        parent_indent + explicit_indent if explicit_indent is not None else None
    )

    while idx < len(lines):
        line = lines[idx]
        if not line.strip():
            raw_block.append(line)
            idx += 1
            continue
        ind = _indent_of(line)
        if ind <= parent_indent:
            break
        if content_indent is None:
            content_indent = ind
        elif ind < content_indent:
            break
        raw_block.append(line)
        idx += 1

    eff_indent = content_indent if content_indent is not None else (parent_indent + 1)
    dedented: list[str] = []
    for ln in raw_block:
        if not ln.strip():
            dedented.append(ln[eff_indent:] if len(ln) > eff_indent else "")
        else:
            dedented.append(ln[eff_indent:])

    trailing_empty = 0
    while dedented and dedented[-1] == "":
        dedented.pop()
        trailing_empty += 1

    if not dedented:
        if chomp == "+":
            return "\n" * trailing_empty, idx
        return "", idx

    if style == "|":
        content = "\n".join(dedented)
    else:
        # Folded scalar `>`: fold single newlines between normal non-indented lines into spaces,
        # preserving blank lines and more-indented lines verbatim.
        out_parts: list[str] = []
        i = 0
        n = len(dedented)
        while i < n:
            cur = dedented[i]
            if cur == "":
                blanks = 0
                while i < n and dedented[i] == "":
                    blanks += 1
                    i += 1
                out_parts.append("\n" * blanks)
                continue
            cur_more_indented = cur.startswith((" ", "\t"))
            if out_parts and not out_parts[-1].endswith("\n"):
                prev_more_indented = bool(i > 0 and dedented[i - 1].startswith((" ", "\t")))
                if cur_more_indented or prev_more_indented:
                    out_parts.append("\n")
                else:
                    out_parts.append(" ")
            out_parts.append(cur)
            i += 1
        content = "".join(out_parts)

    if chomp == "-":
        return content, idx
    if chomp == "+":
        return content + "\n" + ("\n" * trailing_empty), idx
    return content + "\n", idx


def _parse_single_quoted(text: str) -> tuple[str | None, bool]:
    """Parse YAML single-quoted scalar ``'...'`` with ``''`` escape."""
    i = 1
    n = len(text)
    buf: list[str] = []
    while i < n:
        ch = text[i]
        if ch == "'":
            if i + 1 < n and text[i + 1] == "'":
                buf.append("'")
                i += 2
                continue
            rest = text[i + 1 :].strip()
            if rest and not rest.startswith("#"):
                return None, False
            return "".join(buf), True
        buf.append(ch)
        i += 1
    return None, False


def _parse_double_quoted(text: str) -> tuple[str | None, bool]:
    """Parse YAML double-quoted scalar ``"..."`` with standard YAML/JSON escapes."""
    i = 1
    n = len(text)
    buf: list[str] = []
    simple_escapes = {
        "n": "\n",
        "r": "\r",
        "t": "\t",
        "\\": "\\",
        '"': '"',
        "/": "/",
        "b": "\b",
        "f": "\f",
        "0": "\0",
        "a": "\a",
        "v": "\v",
    }
    while i < n:
        ch = text[i]
        if ch == '"':
            rest = text[i + 1 :].strip()
            if rest and not rest.startswith("#"):
                return None, False
            return "".join(buf), True
        if ch == "\\":
            i += 1
            if i >= n:
                return None, False
            esc = text[i]
            if esc in simple_escapes:
                buf.append(simple_escapes[esc])
                i += 1
                continue
            if esc == "x" and i + 2 < n:
                hex_part = text[i + 1 : i + 3]
                try:
                    buf.append(chr(int(hex_part, 16)))
                except ValueError:
                    return None, False
                i += 3
                continue
            if esc == "u" and i + 4 < n:
                hex_part = text[i + 1 : i + 5]
                try:
                    buf.append(chr(int(hex_part, 16)))
                except ValueError:
                    return None, False
                i += 5
                continue
            if esc == "U" and i + 8 < n:
                hex_part = text[i + 1 : i + 9]
                try:
                    buf.append(chr(int(hex_part, 16)))
                except ValueError:
                    return None, False
                i += 9
                continue
            return None, False
        buf.append(ch)
        i += 1
    return None, False


def _parse_inline_scalar(raw_val: str) -> tuple[str | None, bool]:
    """Parse a YAML inline scalar value (single-quoted, double-quoted, or unquoted)."""
    val = raw_val.strip()
    if not val:
        return "", True
    if val.startswith("'"):
        return _parse_single_quoted(val)
    if val.startswith('"'):
        return _parse_double_quoted(val)
    return val, True


def _split_allowed_tools_string(text: str) -> tuple[str, ...]:
    """Split ``allowed-tools`` scalar by whitespace while keeping parenthesized arguments intact."""
    tokens: list[str] = []
    cur: list[str] = []
    paren_depth = 0
    for ch in text:
        if ch == "(":
            paren_depth += 1
            cur.append(ch)
        elif ch == ")":
            paren_depth = max(0, paren_depth - 1)
            cur.append(ch)
        elif ch.isspace() and paren_depth == 0:
            if cur:
                tokens.append("".join(cur))
                cur = []
        else:
            cur.append(ch)
    if cur:
        tokens.append("".join(cur))
    return tuple(tokens)


def _parse_flow_sequence(raw: str) -> tuple[list[str] | None, bool]:
    """Parse a 1-level YAML inline flow list ``[a, "b", Bash(git status)]``."""
    text = raw.strip()
    if not text.startswith("[") or not text.endswith("]"):
        return None, False
    inner = text[1:-1].strip()
    if not inner:
        return [], True

    items: list[str] = []
    cur: list[str] = []
    quote: str | None = None
    paren_depth = 0
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if quote is not None:
            cur.append(ch)
            if quote == '"' and ch == "\\" and i + 1 < n:
                cur.append(inner[i + 1])
                i += 2
                continue
            if quote == "'" and ch == "'" and i + 1 < n and inner[i + 1] == "'":
                cur.append("'")
                i += 2
                continue
            if ch == quote:
                quote = None
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            cur.append(ch)
        elif ch == "(":
            paren_depth += 1
            cur.append(ch)
        elif ch == ")":
            paren_depth = max(0, paren_depth - 1)
            cur.append(ch)
        elif ch in ("[", "{"):
            return None, False
        elif ch == "," and paren_depth == 0:
            raw_tok = "".join(cur).strip()
            if not raw_tok:
                return None, False
            parsed, ok = _parse_inline_scalar(raw_tok)
            if not ok or parsed is None:
                return None, False
            if parsed:
                items.append(parsed)
            cur = []
        else:
            cur.append(ch)
        i += 1
    if quote is not None:
        return None, False
    last_tok = "".join(cur).strip()
    if last_tok:
        parsed, ok = _parse_inline_scalar(last_tok)
        if not ok or parsed is None:
            return None, False
        if parsed:
            items.append(parsed)
    return items, True


def _parse_flow_mapping(raw: str) -> tuple[dict[str, str] | None, bool, bool]:
    """Parse 1-level YAML inline flow map ``{ k: v, ... }``.

    Returns ``(mapping, syntax_ok, non_scalar_value)``.
    """
    text = raw.strip()
    if not text.startswith("{") or not text.endswith("}"):
        return None, False, False
    inner = text[1:-1].strip()
    if not inner:
        return {}, True, False

    entries: list[str] = []
    cur: list[str] = []
    quote: str | None = None
    nest = 0
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if quote is not None:
            cur.append(ch)
            if quote == '"' and ch == "\\" and i + 1 < n:
                cur.append(inner[i + 1])
                i += 2
                continue
            if quote == "'" and ch == "'" and i + 1 < n and inner[i + 1] == "'":
                cur.append("'")
                i += 2
                continue
            if ch == quote:
                quote = None
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            cur.append(ch)
        elif ch in ("{", "["):
            nest += 1
            cur.append(ch)
        elif ch in ("}", "]"):
            nest = max(0, nest - 1)
            cur.append(ch)
        elif ch == "," and nest == 0:
            entries.append("".join(cur))
            cur = []
        else:
            cur.append(ch)
        i += 1
    if quote is not None or nest != 0:
        return None, False, False
    if "".join(cur).strip():
        entries.append("".join(cur))

    result: dict[str, str] = {}
    had_non_scalar = False
    for ent in entries:
        trimmed = ent.strip()
        if not trimmed:
            continue
        # Split on first unquoted colon
        colon_idx = -1
        q: str | None = None
        idx_c = 0
        tlen = len(trimmed)
        while idx_c < tlen:
            ch = trimmed[idx_c]
            if q is not None:
                if q == '"' and ch == "\\" and idx_c + 1 < tlen:
                    idx_c += 2
                    continue
                if q == "'" and ch == "'" and idx_c + 1 < tlen and trimmed[idx_c + 1] == "'":
                    idx_c += 2
                    continue
                if ch == q:
                    q = None
                idx_c += 1
                continue
            if ch in ("'", '"'):
                q = ch
            elif ch == ":":
                colon_idx = idx_c
                break
            idx_c += 1
        if colon_idx <= 0:
            return None, False, False
        raw_k = trimmed[:colon_idx].strip()
        raw_v = trimmed[colon_idx + 1 :].strip()
        k_val, k_ok = _parse_inline_scalar(raw_k)
        if not k_ok or not k_val:
            return None, False, False
        if raw_v.startswith(("{", "[")):
            had_non_scalar = True
            continue
        v_val, v_ok = _parse_inline_scalar(raw_v)
        if not v_ok or v_val is None:
            return None, False, False
        result[k_val] = v_val
    return result, True, had_non_scalar


def _is_block_seq_entry(stripped: str) -> bool:
    """True for YAML block sequence items (``-`` or ``- ...``)."""
    return stripped == "-" or (stripped.startswith("-") and len(stripped) > 1 and stripped[1].isspace())


def _consume_indented_children(
    lines: list[str],
    start_idx: int,
    parent_indent: int,
    *,
    allow_zero_indent_seq: bool = False,
) -> int:
    idx = start_idx
    while idx < len(lines):
        ln = lines[idx]
        if not ln.strip() or ln.lstrip(" ").startswith("#"):
            idx += 1
            continue
        ind = _indent_of(ln)
        if ind < parent_indent:
            break
        if ind == parent_indent:
            if allow_zero_indent_seq and _is_block_seq_entry(ln[ind:]):
                idx += 1
                continue
            break
        idx += 1
    return idx


def _parse_metadata_block(
    lines: list[str],
    start_idx: int,
    parent_indent: int,
) -> tuple[dict[str, str], int, bool, bool]:
    """Parse a 1-level indented ``metadata:`` block.

    Returns ``(mapping, next_idx, syntax_ok, had_non_scalar)``.
    """
    idx = start_idx
    result: dict[str, str] = {}
    child_indent: int | None = None
    had_non_scalar = False

    while idx < len(lines):
        ln = lines[idx]
        if not ln.strip() or ln.lstrip(" ").startswith("#"):
            idx += 1
            continue
        if _has_leading_tab(ln):
            return {}, idx, False, False
        ind = _indent_of(ln)
        if ind <= parent_indent:
            break
        if child_indent is None:
            child_indent = ind
        if ind != child_indent:
            had_non_scalar = True
            idx = _consume_indented_children(lines, idx, parent_indent)
            break

        stripped = ln[ind:]
        if stripped.startswith("- ") or stripped == "-":
            had_non_scalar = True
            idx = _consume_indented_children(lines, idx, parent_indent)
            break

        km = _KEY_LINE_RE.match(stripped)
        if km is None:
            return {}, idx, False, False
        raw_k = km.group("key").strip()
        k_val, k_ok = _parse_inline_scalar(raw_k)
        if not k_ok or not k_val:
            return {}, idx, False, False

        raw_v = (km.group("val") or "").strip()
        if not raw_v:
            # Look ahead to see if there is a nested block under this metadata key
            look = idx + 1
            while look < len(lines) and (not lines[look].strip() or lines[look].lstrip(" ").startswith("#")):
                look += 1
            if look < len(lines) and _indent_of(lines[look]) > child_indent:
                had_non_scalar = True
                idx = _consume_indented_children(lines, look, child_indent)
                continue
            result[k_val] = ""
            idx += 1
            continue

        blk = _parse_block_scalar_header(raw_v)
        if blk is not None:
            val_str, idx = _consume_block_scalar(lines, idx + 1, child_indent, blk[0], blk[1], blk[2])
            result[k_val] = val_str.rstrip("\n") if blk[1] != "+" else val_str
            continue

        if raw_v.startswith(("{", "[")):
            had_non_scalar = True
            idx += 1
            continue

        v_val, v_ok = _parse_inline_scalar(raw_v)
        if not v_ok or v_val is None:
            return {}, idx, False, False
        result[k_val] = v_val
        idx += 1

    return result, idx, True, had_non_scalar


def _parse_block_list(lines: list[str], start_idx: int, parent_indent: int) -> tuple[list[str] | None, int]:
    """Parse a YAML 1.2 block sequence (``- item``), supporting both indented and zero-indented entries."""
    idx = start_idx
    items: list[str] = []
    list_indent: int | None = None
    while idx < len(lines):
        ln = lines[idx]
        if not ln.strip() or ln.lstrip(" ").startswith("#"):
            idx += 1
            continue
        if _has_leading_tab(ln):
            return None, idx
        ind = _indent_of(ln)
        stripped = ln[ind:]
        if ind < parent_indent:
            break
        if ind == parent_indent:
            if not _is_block_seq_entry(stripped):
                break
            if list_indent is None:
                list_indent = ind
            elif ind != list_indent:
                return None, idx
        else:
            if list_indent is None:
                list_indent = ind
            elif ind != list_indent:
                return None, idx
            if not _is_block_seq_entry(stripped):
                return None, idx
        raw_item = stripped[1:].strip()
        if not raw_item:
            return None, idx
        val, ok = _parse_inline_scalar(raw_item)
        if not ok or val is None:
            return None, idx
        if val:
            items.append(val)
        idx += 1
    return items, idx


def _is_valid_agentskills_name(name: str) -> bool:
    """Validate agentskills.io ``name``: 1..64 chars, Unicode lowercase + ASCII digits + single ``-``."""
    if not (1 <= len(name) <= 64):
        return False
    if name.startswith("-") or name.endswith("-") or "--" in name:
        return False
    for ch in name:
        if ch == "-" or ("0" <= ch <= "9") or ch.islower():
            continue
        return False
    return True


def parse_skill_markdown(
    raw: str,
    *,
    validation: str = "lenient",
    expected_name: str | None = None,
    file_path: str | None = None,
) -> SkillMarkdownParseResult:
    """Pure string parser for an ``agentskills.io`` ``SKILL.md`` document (zero filesystem I/O).

    NEVER raises on malformed YAML/frontmatter; reports all issues via structured ``diagnostics``.
    """
    if validation not in ("lenient", "strict"):
        raise ServiceError("invalid-skill", 400, {"field": "validation", "validation": validation})
    if not isinstance(raw, str):
        return SkillMarkdownParseResult(
            skill=None,
            diagnostics=(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="invalid-frontmatter",
                    message="Skill markdown input must be a string.",
                    path=file_path,
                ),
            ),
        )

    strict = validation == "strict"
    sev_rule = "error" if strict else "warning"
    diagnostics: list[SkillDiscoveryDiagnostic] = []

    fm_lines, body, split_err = _split_frontmatter(raw)
    if split_err is not None or fm_lines is None:
        diagnostics.append(
            SkillDiscoveryDiagnostic(
                severity="error",
                code=split_err or "invalid-frontmatter",
                message="SKILL.md must begin with valid YAML frontmatter delimited by '---'.",
                path=file_path,
            )
        )
        return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))

    fields: dict[str, Any] = {}
    idx = 0
    n = len(fm_lines)
    while idx < n:
        line = fm_lines[idx]
        if not line.strip() or line.lstrip(" ").startswith("#"):
            idx += 1
            continue
        if _has_leading_tab(line):
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="invalid-frontmatter",
                    message="Tabs are not allowed for YAML indentation.",
                    path=file_path,
                )
            )
            return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
        ind = _indent_of(line)
        if ind != 0:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="invalid-frontmatter",
                    message=f"Unexpected indentation at top-level frontmatter line: {line!r}",
                    path=file_path,
                )
            )
            return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))

        km = _KEY_LINE_RE.match(line)
        if km is None:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="invalid-frontmatter",
                    message=f"Malformed YAML frontmatter line: {line!r}",
                    path=file_path,
                )
            )
            return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))

        key = km.group("key").strip()
        raw_val = (km.group("val") or "").strip()

        if key in fields:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity=sev_rule,  # type: ignore[arg-type]
                    code="duplicate-frontmatter-key",
                    message=f"Duplicate frontmatter key '{key}'.",
                    path=file_path,
                )
            )

        if key not in _KNOWN_FRONTMATTER_KEYS:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity=sev_rule,  # type: ignore[arg-type]
                    code="unknown-frontmatter-key",
                    message=f"Unknown frontmatter key '{key}'.",
                    path=file_path,
                )
            )
            if raw_val:
                blk = _parse_block_scalar_header(raw_val)
                if blk is not None:
                    _, idx = _consume_block_scalar(fm_lines, idx + 1, 0, blk[0], blk[1], blk[2])
                    continue
                idx += 1
            else:
                idx = _consume_indented_children(fm_lines, idx + 1, 0, allow_zero_indent_seq=True)
            fields[key] = True
            continue

        if key == "metadata":
            if raw_val:
                if raw_val.startswith("{"):
                    parsed_map, ok, had_non_scalar = _parse_flow_mapping(raw_val)
                    if not ok or parsed_map is None:
                        diagnostics.append(
                            SkillDiscoveryDiagnostic(
                                severity="error",
                                code="invalid-frontmatter",
                                message="Malformed inline metadata flow mapping.",
                                path=file_path,
                            )
                        )
                        return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
                    if had_non_scalar:
                        diagnostics.append(
                            SkillDiscoveryDiagnostic(
                                severity=sev_rule,  # type: ignore[arg-type]
                                code="invalid-metadata",
                                message="Metadata values must be scalar strings; non-scalar value rejected.",
                                path=file_path,
                            )
                        )
                    fields["metadata"] = parsed_map or None
                else:
                    diagnostics.append(
                        SkillDiscoveryDiagnostic(
                            severity=sev_rule,  # type: ignore[arg-type]
                            code="invalid-metadata",
                            message="Frontmatter 'metadata' must be a 1-level string mapping.",
                            path=file_path,
                        )
                    )
                    blk = _parse_block_scalar_header(raw_val)
                    if blk is not None:
                        _, idx = _consume_block_scalar(fm_lines, idx + 1, 0, blk[0], blk[1], blk[2])
                        continue
                idx += 1
                continue

            parsed_map, idx, ok, had_non_scalar = _parse_metadata_block(fm_lines, idx + 1, 0)
            if not ok:
                diagnostics.append(
                    SkillDiscoveryDiagnostic(
                        severity="error",
                        code="invalid-frontmatter",
                        message="Malformed YAML in frontmatter 'metadata' block.",
                        path=file_path,
                    )
                )
                return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
            if had_non_scalar:
                diagnostics.append(
                    SkillDiscoveryDiagnostic(
                        severity=sev_rule,  # type: ignore[arg-type]
                        code="invalid-metadata",
                        message="Metadata values must be scalar strings; nested/non-scalar value rejected.",
                        path=file_path,
                    )
                )
            fields["metadata"] = parsed_map or None
            continue

        if key == "allowed-tools":
            if raw_val:
                blk = _parse_block_scalar_header(raw_val)
                if blk is not None:
                    val_str, idx = _consume_block_scalar(fm_lines, idx + 1, 0, blk[0], blk[1], blk[2])
                    fields["allowed-tools"] = _split_allowed_tools_string(val_str) or None
                    continue
                if raw_val.startswith("["):
                    seq_val, ok = _parse_flow_sequence(raw_val)
                    if not ok or seq_val is None:
                        diagnostics.append(
                            SkillDiscoveryDiagnostic(
                                severity="error",
                                code="invalid-frontmatter",
                                message="Malformed inline list in 'allowed-tools'.",
                                path=file_path,
                            )
                        )
                        return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
                    fields["allowed-tools"] = tuple(seq_val) if seq_val else None
                    idx += 1
                    continue
                sval, ok = _parse_inline_scalar(raw_val)
                if not ok or sval is None:
                    diagnostics.append(
                        SkillDiscoveryDiagnostic(
                            severity="error",
                            code="invalid-frontmatter",
                            message="Malformed scalar in 'allowed-tools'.",
                            path=file_path,
                        )
                    )
                    return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
                fields["allowed-tools"] = _split_allowed_tools_string(sval) or None
                idx += 1
                continue

            look = idx + 1
            while look < n and (not fm_lines[look].strip() or fm_lines[look].lstrip(" ").startswith("#")):
                look += 1
            if look < n and (
                _indent_of(fm_lines[look]) > 0
                or _is_block_seq_entry(fm_lines[look])
            ):
                seq_val, idx = _parse_block_list(fm_lines, look, 0)
                if seq_val is None:
                    diagnostics.append(
                        SkillDiscoveryDiagnostic(
                            severity="error",
                            code="invalid-frontmatter",
                            message="Malformed YAML sequence in 'allowed-tools'.",
                            path=file_path,
                        )
                    )
                    return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
                fields["allowed-tools"] = tuple(seq_val) if seq_val else None
                continue
            fields["allowed-tools"] = None
            idx += 1
            continue

        # Scalar string keys: name, description, license, compatibility
        if raw_val:
            blk = _parse_block_scalar_header(raw_val)
            if blk is not None:
                val_str, idx = _consume_block_scalar(fm_lines, idx + 1, 0, blk[0], blk[1], blk[2])
                fields[key] = val_str.strip()
                continue
            if raw_val.startswith(("{", "[")):
                diagnostics.append(
                    SkillDiscoveryDiagnostic(
                        severity="error",
                        code="invalid-frontmatter",
                        message=f"Frontmatter field '{key}' must be a scalar string.",
                        path=file_path,
                    )
                )
                return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
            sval, ok = _parse_inline_scalar(raw_val)
            if not ok or sval is None:
                diagnostics.append(
                    SkillDiscoveryDiagnostic(
                        severity="error",
                        code="invalid-frontmatter",
                        message=f"Malformed scalar for frontmatter field '{key}'.",
                        path=file_path,
                    )
                )
                return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
            fields[key] = sval.strip()
            idx += 1
            continue

        # Empty value after ':' -> check whether unexpected nested block follows
        look = idx + 1
        while look < n and (not fm_lines[look].strip() or fm_lines[look].lstrip(" ").startswith("#")):
            look += 1
        if look < n and _indent_of(fm_lines[look]) > 0:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="invalid-frontmatter",
                    message=f"Frontmatter field '{key}' must be a scalar string, not a nested block.",
                    path=file_path,
                )
            )
            return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
        fields[key] = ""
        idx += 1

    # Field validations
    raw_desc = fields.get("description")
    if not isinstance(raw_desc, str) or not raw_desc.strip():
        diagnostics.append(
            SkillDiscoveryDiagnostic(
                severity="error",
                code="missing-description",
                message="Frontmatter 'description' is required and must be non-empty.",
                path=file_path,
            )
        )
        return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))
    description = raw_desc.strip()
    if len(description) > 1024:
        diagnostics.append(
            SkillDiscoveryDiagnostic(
                severity=sev_rule,  # type: ignore[arg-type]
                code="description-too-long",
                message="Frontmatter 'description' exceeds 1024 characters.",
                path=file_path,
            )
        )

    raw_name = fields.get("name")
    resolved_name: str | None = None
    if not isinstance(raw_name, str) or not raw_name.strip():
        diagnostics.append(
            SkillDiscoveryDiagnostic(
                severity=sev_rule,  # type: ignore[arg-type]
                code="missing-name",
                message="Frontmatter 'name' is missing.",
                path=file_path,
            )
        )
        if expected_name is not None:
            resolved_name = expected_name
    else:
        resolved_name = raw_name.strip()
        if not _is_valid_agentskills_name(resolved_name):
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity=sev_rule,  # type: ignore[arg-type]
                    code="invalid-skill-name",
                    message=f"Frontmatter 'name' ({resolved_name!r}) violates agentskills.io naming rules.",
                    path=file_path,
                )
            )
        if not resolved_name.isascii():
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="warning",
                    code="non-ascii-skill-name",
                    message=(
                        f"Skill name {resolved_name!r} contains non-ASCII characters; "
                        "Solaris SKILL_ID requires pure ASCII."
                    ),
                    path=file_path,
                )
            )
        if expected_name is not None and resolved_name != expected_name:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity=sev_rule,  # type: ignore[arg-type]
                    code="name-directory-mismatch",
                    message=f"Frontmatter name {resolved_name!r} does not match directory name {expected_name!r}.",
                    path=file_path,
                )
            )

    raw_compat = fields.get("compatibility")
    compatibility: str | None = None
    if "compatibility" in fields:
        if not isinstance(raw_compat, str) or not raw_compat.strip() or len(raw_compat.strip()) > 500:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity=sev_rule,  # type: ignore[arg-type]
                    code="invalid-compatibility",
                    message="Frontmatter 'compatibility' must be 1..500 characters when provided.",
                    path=file_path,
                )
            )
            if isinstance(raw_compat, str) and raw_compat.strip():
                compatibility = raw_compat.strip()
        else:
            compatibility = raw_compat.strip()

    raw_license = fields.get("license")
    license_val = raw_license.strip() if isinstance(raw_license, str) and raw_license.strip() else None

    metadata_val = fields.get("metadata")
    if isinstance(metadata_val, dict) and not metadata_val:
        metadata_val = None
    allowed_tools_val = fields.get("allowed-tools")

    if not body:
        diagnostics.append(
            SkillDiscoveryDiagnostic(
                severity=sev_rule,  # type: ignore[arg-type]
                code="empty-skill-body",
                message="SKILL.md body after frontmatter is empty.",
                path=file_path,
            )
        )

    if any(d.severity == "error" for d in diagnostics):
        return SkillMarkdownParseResult(skill=None, diagnostics=tuple(diagnostics))

    parsed = ParsedSkill(
        name=resolved_name,
        description=description,
        body=body,
        license=license_val,
        compatibility=compatibility,
        metadata=metadata_val,
        allowed_tools=allowed_tools_val,
    )
    return SkillMarkdownParseResult(skill=parsed, diagnostics=tuple(diagnostics))


def _enumerate_skill_resources(
    skill_dir: Path,
    *,
    max_resources: int,
    ignored_dirs: frozenset[str],
    diagnostics: list[SkillDiscoveryDiagnostic],
) -> tuple[tuple[SkillResourceEntry, ...] | None, bool]:
    """Enumerate bundled non-symlink regular files without reading their contents."""
    found: list[SkillResourceEntry] = []

    def _walk(cur: Path, rel_parts: tuple[str, ...]) -> None:
        try:
            names = sorted(os.listdir(cur))
        except OSError:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="warning",
                    code="unreadable-file",
                    message=f"Could not list skill subdirectory {cur}.",
                    path=str(cur),
                )
            )
            return
        for name in names:
            if not rel_parts and name == "SKILL.md":
                continue
            full = cur / name
            try:
                st = os.lstat(full)
            except OSError:
                continue
            if stat_mod.S_ISLNK(st.st_mode):
                diagnostics.append(
                    SkillDiscoveryDiagnostic(
                        severity="warning",
                        code="symlink-skipped",
                        message=f"Skipped symlink inside skill directory: {full}",
                        path=str(full),
                    )
                )
                continue
            if stat_mod.S_ISDIR(st.st_mode):
                if name in ignored_dirs:
                    continue
                _walk(full, (*rel_parts, name))
            elif stat_mod.S_ISREG(st.st_mode):
                rel_posix = "/".join((*rel_parts, name))
                found.append(
                    SkillResourceEntry(
                        path=rel_posix,
                        kind=classify_skill_resource_kind(rel_posix),
                        bytes=int(st.st_size),
                    )
                )

    _walk(skill_dir, ())
    found.sort(key=lambda entry: entry.path)
    truncated = len(found) > max_resources
    if truncated:
        found = found[:max_resources]
    return (tuple(found) if found else None), truncated


def parse_skill_dir(
    dir_path: str | Path,
    *,
    validation: str = "lenient",
    root_dir: str | Path | None = None,
    id_strategy: str = "relative-path",
    id_prefix: str | None = None,
    max_resources_per_skill: int = MAX_SKILL_RESOURCES_PER_SKILL,
    ignore_dirs: Sequence[str] | None = None,
) -> SkillDirParseResult:
    """Parse one ``agentskills.io`` skill directory (case-sensitive ``SKILL.md`` + resource inventory).

    Raises ``ServiceError('invalid-skill', 400)`` if ``dir_path`` does not exist, is not a directory,
    or is a symlink. Missing ``SKILL.md``, symlinked ``SKILL.md``, or frontmatter errors return
    ``SkillDirParseResult(skill=None, diagnostics=...)``.
    """
    if validation not in ("lenient", "strict"):
        raise ServiceError("invalid-skill", 400, {"field": "validation"})
    if id_strategy not in ("relative-path", "name"):
        raise ServiceError("invalid-skill", 400, {"field": "idStrategy"})
    if id_prefix is not None and not is_valid_skill_id(id_prefix):
        raise ServiceError("invalid-skill-id", 400, {"idPrefix": id_prefix})
    if type(max_resources_per_skill) is not int or max_resources_per_skill < 0:
        raise ServiceError("invalid-skill", 400, {"field": "maxResourcesPerSkill"})

    target = Path(dir_path)
    try:
        st = os.lstat(target)
    except OSError:
        raise ServiceError("invalid-skill", 400, {"path": str(target), "reason": "not-found"}) from None
    if stat_mod.S_ISLNK(st.st_mode) or not stat_mod.S_ISDIR(st.st_mode):
        raise ServiceError("invalid-skill", 400, {"path": str(target), "reason": "not-a-directory"})

    try:
        entries = os.listdir(target)
    except OSError:
        return SkillDirParseResult(
            skill=None,
            diagnostics=(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="unreadable-file",
                    message=f"Could not list directory {target}.",
                    path=str(target),
                ),
            ),
        )

    # Case-sensitive exact `"SKILL.md"` check (works even on macOS APFS / Windows NTFS)
    if "SKILL.md" not in entries:
        return SkillDirParseResult(
            skill=None,
            diagnostics=(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="missing-skill-md",
                    message=f"Directory {target} does not contain an exact 'SKILL.md' entry.",
                    path=str(target),
                ),
            ),
        )

    skill_md = target / "SKILL.md"
    try:
        md_st = os.lstat(skill_md)
    except OSError:
        return SkillDirParseResult(
            skill=None,
            diagnostics=(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="unreadable-file",
                    message=f"Could not stat {skill_md}.",
                    path=str(skill_md),
                ),
            ),
        )
    if stat_mod.S_ISLNK(md_st.st_mode):
        return SkillDirParseResult(
            skill=None,
            diagnostics=(
                SkillDiscoveryDiagnostic(
                    severity="warning",
                    code="symlink-skipped",
                    message=f"Skipped symlinked SKILL.md at {skill_md}.",
                    path=str(skill_md),
                ),
            ),
        )
    if not stat_mod.S_ISREG(md_st.st_mode):
        return SkillDirParseResult(
            skill=None,
            diagnostics=(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="unreadable-file",
                    message=f"SKILL.md at {skill_md} is not a regular file.",
                    path=str(skill_md),
                ),
            ),
        )

    try:
        raw_text = skill_md.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return SkillDirParseResult(
            skill=None,
            diagnostics=(
                SkillDiscoveryDiagnostic(
                    severity="error",
                    code="unreadable-file",
                    message=f"Could not read UTF-8 text from {skill_md}.",
                    path=str(skill_md),
                ),
            ),
        )

    parsed_res = parse_skill_markdown(
        raw_text,
        validation=validation,
        expected_name=target.name,
        file_path=str(skill_md),
    )
    diagnostics = list(parsed_res.diagnostics)
    if parsed_res.skill is None:
        return SkillDirParseResult(skill=None, diagnostics=tuple(diagnostics))

    if id_strategy == "name":
        base_id = parsed_res.skill.name or target.name
    elif root_dir is not None:
        try:
            rel = target.relative_to(Path(root_dir))
            base_id = "/".join(rel.parts) if rel.parts else target.name
        except ValueError:
            base_id = target.name
    else:
        base_id = target.name

    final_id = f"{id_prefix}/{base_id}" if id_prefix is not None else base_id
    if not is_valid_skill_id(final_id):
        diagnostics.append(
            SkillDiscoveryDiagnostic(
                severity="error",
                code="invalid-skill-id",
                message=f"Derived SKILL_ID {final_id!r} is not a valid ASCII SKILL_ID.",
                path=str(skill_md),
                skill_id=final_id,
            )
        )
        return SkillDirParseResult(skill=None, diagnostics=tuple(diagnostics))

    ignored = frozenset(ignore_dirs) if ignore_dirs is not None else DEFAULT_IGNORED_SKILL_DIRS
    resources, resources_truncated = _enumerate_skill_resources(
        target,
        max_resources=max_resources_per_skill,
        ignored_dirs=ignored,
        diagnostics=diagnostics,
    )
    body_sha = hashlib.sha256(parsed_res.skill.body.encode("utf-8")).hexdigest()

    discovered = DiscoveredSkill(
        id=final_id,
        name=parsed_res.skill.name,
        description=parsed_res.skill.description,
        when_to_use=parsed_res.skill.when_to_use,
        body=parsed_res.skill.body,
        sha256=body_sha,
        license=parsed_res.skill.license,
        compatibility=parsed_res.skill.compatibility,
        metadata=parsed_res.skill.metadata,
        allowed_tools=parsed_res.skill.allowed_tools,
        resources=resources,
        resources_truncated=resources_truncated,
        root_dir=str(root_dir) if root_dir is not None else None,
        skill_dir=str(target),
        file_path=str(skill_md),
    )
    return SkillDirParseResult(skill=discovered, diagnostics=tuple(diagnostics))


def discover_skills(
    roots: str | Path | Sequence[str | Path],
    *,
    validation: str = "lenient",
    id_strategy: str = "relative-path",
    id_prefix: str | None = None,
    on_duplicate: str = "first-wins",
    max_depth: int = DEFAULT_DISCOVER_MAX_DEPTH,
    max_directories: int = DEFAULT_DISCOVER_MAX_DIRECTORIES,
    max_resources_per_skill: int = MAX_SKILL_RESOURCES_PER_SKILL,
    ignore_dirs: Sequence[str] | None = None,
) -> SkillDiscoveryResult:
    """Discover ``agentskills.io`` skills across one or more root directories with bounded safe traversal."""
    if id_prefix is not None and not is_valid_skill_id(id_prefix):
        raise ServiceError("invalid-skill-id", 400, {"idPrefix": id_prefix})
    if validation not in ("lenient", "strict"):
        raise ServiceError("invalid-skill", 400, {"field": "validation"})
    if id_strategy not in ("relative-path", "name"):
        raise ServiceError("invalid-skill", 400, {"field": "idStrategy"})
    if on_duplicate not in ("first-wins", "last-wins", "error"):
        raise ServiceError("invalid-skill", 400, {"field": "onDuplicate"})
    if type(max_depth) is not int or max_depth < 1:
        raise ServiceError("invalid-skill", 400, {"field": "maxDepth"})
    if type(max_directories) is not int or max_directories < 1:
        raise ServiceError("invalid-skill", 400, {"field": "maxDirectories"})
    if type(max_resources_per_skill) is not int or max_resources_per_skill < 0:
        raise ServiceError("invalid-skill", 400, {"field": "maxResourcesPerSkill"})

    if isinstance(roots, (str, os.PathLike)):
        root_list = [Path(roots)]
    elif isinstance(roots, (list, tuple)):
        root_list = [Path(r) for r in roots]
    else:
        raise ServiceError("invalid-skill", 400, {"field": "roots"})

    ignored = frozenset(ignore_dirs) if ignore_dirs is not None else DEFAULT_IGNORED_SKILL_DIRS
    diagnostics: list[SkillDiscoveryDiagnostic] = []
    skills_list: list[DiscoveredSkill] = []
    seen_index_by_id: dict[str, int] = {}
    dirs_visited = 0
    dir_limit_warned = False

    for root in root_list:
        if dirs_visited >= max_directories:
            if not dir_limit_warned:
                diagnostics.append(
                    SkillDiscoveryDiagnostic(
                        severity="warning",
                        code="scan-limit-reached",
                        message=f"Reached max_directories limit ({max_directories}).",
                        path=str(root),
                    )
                )
                dir_limit_warned = True
            break

        try:
            root_st = os.lstat(root)
        except FileNotFoundError:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="warning",
                    code="root-not-found",
                    message=f"Skill root directory not found: {root}",
                    path=str(root),
                )
            )
            continue
        except OSError:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="warning",
                    code="unreadable-file",
                    message=f"Skill root directory unreadable: {root}",
                    path=str(root),
                )
            )
            continue

        if stat_mod.S_ISLNK(root_st.st_mode):
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="warning",
                    code="symlink-skipped",
                    message=f"Skipped symlinked skill root: {root}",
                    path=str(root),
                )
            )
            continue
        if not stat_mod.S_ISDIR(root_st.st_mode):
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="warning",
                    code="root-not-found",
                    message=f"Skill root is not a directory: {root}",
                    path=str(root),
                )
            )
            continue

        try:
            root_entries = sorted(os.listdir(root))
        except OSError:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="warning",
                    code="unreadable-file",
                    message=f"Could not list root directory: {root}",
                    path=str(root),
                )
            )
            continue

        if "SKILL.md" in root_entries:
            diagnostics.append(
                SkillDiscoveryDiagnostic(
                    severity="warning",
                    code="root-skill-ignored",
                    message=f"Ignored SKILL.md placed directly inside scan root {root}.",
                    path=str(root / "SKILL.md"),
                )
            )

        queue: deque[tuple[Path, int]] = deque()
        for name in root_entries:
            if name == "SKILL.md" or name in ignored:
                continue
            child = root / name
            try:
                cst = os.lstat(child)
            except OSError:
                continue
            if stat_mod.S_ISLNK(cst.st_mode):
                diagnostics.append(
                    SkillDiscoveryDiagnostic(
                        severity="warning",
                        code="symlink-skipped",
                        message=f"Skipped symlink during skill discovery: {child}",
                        path=str(child),
                    )
                )
                continue
            if stat_mod.S_ISDIR(cst.st_mode):
                queue.append((child, 1))

        while queue:
            cur_dir, depth = queue.popleft()
            if dirs_visited >= max_directories:
                if not dir_limit_warned:
                    diagnostics.append(
                        SkillDiscoveryDiagnostic(
                            severity="warning",
                            code="scan-limit-reached",
                            message=f"Reached max_directories limit ({max_directories}).",
                            path=str(cur_dir),
                        )
                    )
                    dir_limit_warned = True
                break
            dirs_visited += 1

            try:
                entries = sorted(os.listdir(cur_dir))
            except OSError:
                diagnostics.append(
                    SkillDiscoveryDiagnostic(
                        severity="warning",
                        code="unreadable-file",
                        message=f"Could not list directory: {cur_dir}",
                        path=str(cur_dir),
                    )
                )
                continue

            if "SKILL.md" in entries:
                # Stop descending once a directory directly contains SKILL.md!
                dir_res = parse_skill_dir(
                    cur_dir,
                    validation=validation,
                    root_dir=root,
                    id_strategy=id_strategy,
                    id_prefix=id_prefix,
                    max_resources_per_skill=max_resources_per_skill,
                    ignore_dirs=tuple(ignored),
                )
                if dir_res.skill is None:
                    diagnostics.extend(dir_res.diagnostics)
                    continue

                if not dir_res.skill.body.strip():
                    # In discover_skills, empty body is ALWAYS an error & skipped in BOTH modes!
                    for d in dir_res.diagnostics:
                        if d.code != "empty-skill-body":
                            diagnostics.append(d)
                    diagnostics.append(
                        SkillDiscoveryDiagnostic(
                            severity="error",
                            code="empty-skill-body",
                            message="SKILL.md body must be non-empty for server registration.",
                            path=dir_res.skill.file_path,
                            skill_id=dir_res.skill.id,
                        )
                    )
                    continue

                diagnostics.extend(dir_res.diagnostics)
                sk = dir_res.skill
                if sk.id in seen_index_by_id:
                    if on_duplicate == "first-wins":
                        diagnostics.append(
                            SkillDiscoveryDiagnostic(
                                severity="warning",
                                code="duplicate-skill-id",
                                message=f"Duplicate skill ID {sk.id!r}; keeping first discovered skill.",
                                path=sk.file_path,
                                skill_id=sk.id,
                            )
                        )
                    elif on_duplicate == "last-wins":
                        diagnostics.append(
                            SkillDiscoveryDiagnostic(
                                severity="warning",
                                code="duplicate-skill-id",
                                message=f"Duplicate skill ID {sk.id!r}; replacing with later discovered skill.",
                                path=sk.file_path,
                                skill_id=sk.id,
                            )
                        )
                        skills_list[seen_index_by_id[sk.id]] = sk
                    else:
                        diagnostics.append(
                            SkillDiscoveryDiagnostic(
                                severity="error",
                                code="duplicate-skill-id",
                                message=f"Duplicate skill ID {sk.id!r} rejected under on_duplicate='error'.",
                                path=sk.file_path,
                                skill_id=sk.id,
                            )
                        )
                    continue

                seen_index_by_id[sk.id] = len(skills_list)
                skills_list.append(sk)
                continue

            for name in entries:
                if name in ignored:
                    continue
                child = cur_dir / name
                try:
                    cst = os.lstat(child)
                except OSError:
                    continue
                if stat_mod.S_ISLNK(cst.st_mode):
                    diagnostics.append(
                        SkillDiscoveryDiagnostic(
                            severity="warning",
                            code="symlink-skipped",
                            message=f"Skipped symlink during skill discovery: {child}",
                            path=str(child),
                        )
                    )
                    continue
                if stat_mod.S_ISDIR(cst.st_mode):
                    if depth >= max_depth:
                        diagnostics.append(
                            SkillDiscoveryDiagnostic(
                                severity="warning",
                                code="scan-limit-reached",
                                message=f"Reached max_depth limit ({max_depth}) at {child}.",
                                path=str(child),
                            )
                        )
                        continue
                    queue.append((child, depth + 1))

    skills_list.sort(key=lambda s: s.id)
    return SkillDiscoveryResult(skills=tuple(skills_list), diagnostics=tuple(diagnostics))
