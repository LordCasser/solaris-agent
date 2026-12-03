"""JSON deep-copy, strict finite RFC 8259 parsing, and serialized UTF-8 byte-budget helpers."""

import json
import math
from typing import Any


def clone(value: Any) -> Any:
    """Return an independent copy of a JSON-compatible value."""
    return json.loads(json.dumps(value, ensure_ascii=False, allow_nan=False))


def sanitize_utf8(s: str) -> str:
    """Replace any unpaired UTF-16 surrogates with U+FFFD so UTF-8 encoding and JSON persistence never fail."""
    try:
        s.encode("utf-8")
        return s
    except UnicodeEncodeError:
        return "".join("\ufffd" if 0xD800 <= ord(ch) <= 0xDFFF else ch for ch in s)


def serialized_inner_json_bytes(s: str) -> int:
    """UTF-8 byte length of JSON-stringified ``s`` (ensure_ascii=False) minus surrounding quotes."""
    clean = sanitize_utf8(s)
    return len(json.dumps(clean, ensure_ascii=False).encode("utf-8")) - 2


def utf8_codepoint_prefix(s: str, max_bytes: int) -> str:
    """Return the longest UTF-8 code-point prefix of sanitized ``s`` fitting within ``max_bytes`` UTF-8 bytes."""
    if max_bytes <= 0 or not s:
        return ""
    clean = sanitize_utf8(s)
    raw = clean.encode("utf-8")
    if len(raw) <= max_bytes:
        return clean
    end = max_bytes
    while end > 0 and (raw[end] & 0xC0) == 0x80:
        end -= 1
    return raw[:end].decode("utf-8")


def serialized_prefix(s: str, max_serialized_inner_bytes: int) -> str:
    """Return the longest prefix ``p`` of sanitized ``s`` with ``serialized_inner_json_bytes(p) <= max_serialized_inner_bytes``."""
    if max_serialized_inner_bytes <= 0 or not s:
        return ""
    clean = sanitize_utf8(s)
    if serialized_inner_json_bytes(clean) <= max_serialized_inner_bytes:
        return clean
    lo = 0
    hi = min(len(clean), max_serialized_inner_bytes)
    best = 0
    while lo <= hi:
        mid = (lo + hi) // 2
        if serialized_inner_json_bytes(clean[:mid]) <= max_serialized_inner_bytes:
            best = mid
            lo = mid + 1
        else:
            hi = mid - 1
    return clean[:best]


def _reject_non_finite_constant(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant: {token}")


def all_finite_json(value: Any) -> bool:
    """Iteratively check that every numeric leaf in ``value`` is finite (rejecting NaN/Inf)."""
    stack: list[Any] = [value]
    while stack:
        cur = stack.pop()
        if isinstance(cur, float):
            if not math.isfinite(cur):
                return False
        elif isinstance(cur, dict):
            for k, v in cur.items():
                if not isinstance(k, str):
                    return False
                stack.append(v)
        elif isinstance(cur, list):
            stack.extend(cur)
    return True


def _sanitize_tree_and_check_finite(value: Any) -> tuple[bool, Any]:
    """Verify all float leaves are finite and replace any lone UTF-16 surrogates in strings."""
    if isinstance(value, float):
        return (math.isfinite(value), value)
    if isinstance(value, str):
        return (True, sanitize_utf8(value))
    if not isinstance(value, (dict, list)):
        return (True, value)

    stack: list[Any] = [value]
    while stack:
        cur = stack.pop()
        if isinstance(cur, dict):
            bad_keys: list[tuple[str, str]] = []
            for k, v in cur.items():
                if not isinstance(k, str):
                    return (False, None)
                sk = sanitize_utf8(k)
                if sk is not k:
                    bad_keys.append((k, sk))
                if isinstance(v, float):
                    if not math.isfinite(v):
                        return (False, None)
                elif isinstance(v, str):
                    sv = sanitize_utf8(v)
                    if sv is not v:
                        cur[k] = sv
                elif isinstance(v, (dict, list)):
                    stack.append(v)
            for old_k, new_k in bad_keys:
                cur[new_k] = cur.pop(old_k)
        elif isinstance(cur, list):
            for idx, item in enumerate(cur):
                if isinstance(item, float):
                    if not math.isfinite(item):
                        return (False, None)
                elif isinstance(item, str):
                    si = sanitize_utf8(item)
                    if si is not item:
                        cur[idx] = si
                elif isinstance(item, (dict, list)):
                    stack.append(item)
    return (True, value)


def parse_strict_finite_json(raw: str) -> tuple[bool, Any]:
    """Parse strict RFC 8259 JSON, rejecting NaN, Infinity, -Infinity, and overflowed exponents like 1e999."""
    try:
        parsed = json.loads(raw, parse_constant=_reject_non_finite_constant)
    except (ValueError, TypeError, RecursionError):
        return (False, None)
    return _sanitize_tree_and_check_finite(parsed)
