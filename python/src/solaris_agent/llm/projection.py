"""Shared L2 outbound wire projection helpers for all three built-in streaming protocols.

Strictly Layer 2: depends ONLY on stdlib and ``definitions.tool.LAYER7_NOTICE_NAMES``
(zero circular dependencies). Projects native ``role: "event"`` messages and trailing
Layer 7 notices deterministically onto outbound wire payloads across
``chat_completions``, ``anthropic_messages``, and ``openai_responses``.
"""

from collections.abc import Sequence
from dataclasses import dataclass
import hashlib
import json
import re
from typing import Any, Literal

from ..definitions.tool import LAYER7_NOTICE_NAMES
from ..util.json_copy import (
    all_finite_json,
    parse_strict_finite_json,
    sanitize_utf8,
    utf8_codepoint_prefix,
)

_ANTHROPIC_TOOL_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_WIRE_RAW_ARGS_MAX_BYTES = 8_192


@dataclass(frozen=True)
class RuntimeEventProjection:
    """Wire-level projection of one ``role: "event"`` message (ignoring ``meta``)."""

    kind: Literal["raw_anchor", "runtime_event"]
    text: str
    live_images: tuple[tuple[str, str], ...]


def live_image_part(part: Any) -> tuple[str, str] | None:
    """Return ``(media_type, base64_data)`` iff ``part`` is a valid live inline image."""
    if not isinstance(part, dict) or part.get("type") != "image":
        return None
    media_type = part.get("mediaType")
    data = part.get("data")
    if (
        isinstance(media_type, str)
        and len(media_type) > 0
        and isinstance(data, str)
        and len(data) > 0
    ):
        return (media_type, data)
    return None


def has_live_image_part(parts: Any) -> bool:
    """True iff ``parts`` contains at least one valid live inline image."""
    if not isinstance(parts, (list, tuple)):
        return False
    return any(live_image_part(p) is not None for p in parts)


def strip_trailing_layer7_notices(
    messages: Sequence[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[str]]:
    """Unconditionally strip trailing Layer 7 ``role: "event"`` notices in original order.

    Matches consecutive tail messages where ``role == "event"`` and
    ``event in LAYER7_NOTICE_NAMES`` (``task_board_notice`` / ``tool_changes_notice``).
    """
    durable = list(messages)
    notices_rev: list[str] = []
    while durable:
        tail = durable[-1]
        if (
            isinstance(tail, dict)
            and tail.get("role") == "event"
            and tail.get("event") in LAYER7_NOTICE_NAMES
        ):
            notice_text = tail.get("content")
            if isinstance(notice_text, str) and notice_text:
                notices_rev.append(notice_text)
            durable.pop()
        else:
            break
    notices_rev.reverse()
    return durable, notices_rev


def merge_event_text(content: Any, parts: Any) -> str:
    """Merge ``role: "event"`` ``content`` with any non-empty ``text`` blocks in ``parts`` without dropping either."""
    base = content if isinstance(content, str) else ""
    if not isinstance(parts, (list, tuple)) or not parts:
        return base
    extra_texts = [
        p["text"]
        for p in parts
        if isinstance(p, dict)
        and p.get("type") == "text"
        and isinstance(p.get("text"), str)
        and p["text"]
    ]
    if not extra_texts:
        return base
    joined = "\n".join(extra_texts)
    if not base:
        return joined
    if joined == base:
        return base
    return f"{base}\n{joined}"


def project_runtime_event(message: dict[str, Any]) -> RuntimeEventProjection:
    """Project one ``role: "event"`` message strictly from ``event``, ``content``, and live ``parts``.

    Never reads ``meta`` (index/audit only). ``compacted_context_anchor`` passes merged text
    through verbatim; all other events wrap in ``<runtime_event name="{event}">{content}</runtime_event>``.
    """
    raw_event = message.get("event")
    event_name = raw_event if isinstance(raw_event, str) and raw_event else "runtime_event"
    content = merge_event_text(message.get("content"), message.get("parts"))
    live_images = tuple(
        pair
        for p in (message.get("parts") or ())
        if (pair := live_image_part(p)) is not None
    )
    if event_name == "compacted_context_anchor":
        return RuntimeEventProjection(
            kind="raw_anchor",
            text=content,
            live_images=live_images,
        )
    return RuntimeEventProjection(
        kind="runtime_event",
        text=f'<runtime_event name="{event_name}">{content}</runtime_event>',
        live_images=live_images,
    )


def extract_assistant_text(message: dict[str, Any]) -> str:
    """Extract concatenated non-empty ``text`` blocks from an assistant message, falling back to ``content``."""
    blocks = message.get("blocks")
    if isinstance(blocks, (list, tuple)):
        chunks = [
            b["text"]
            for b in blocks
            if isinstance(b, dict)
            and b.get("type") == "text"
            and isinstance(b.get("text"), str)
            and b["text"]
        ]
        if chunks:
            return "".join(chunks)
    content = message.get("content")
    return content if isinstance(content, str) else ""


def is_same_origin_model(
    message: dict[str, Any],
    active_model_key: str | None,
    active_model_binding_hash: str | None = None,
) -> bool:
    """Single source of truth for same-origin reasoning replay across L4 and all 3 L2 protocols."""
    if not isinstance(active_model_key, str) or not active_model_key:
        return False
    msg_model = message.get("model")
    if not isinstance(msg_model, str) or not msg_model or msg_model != active_model_key:
        return False
    msg_hash = message.get("modelBindingHash")
    if (
        isinstance(msg_hash, str)
        and msg_hash
        and isinstance(active_model_binding_hash, str)
        and active_model_binding_hash
    ):
        return msg_hash == active_model_binding_hash
    return True


def _is_legal_protocol_tool_id(
    cid: str,
    protocol: Literal["anthropic-messages", "chat-completions", "openai-responses"],
) -> bool:
    if not cid:
        return False
    if protocol == "anthropic-messages":
        return len(cid) <= 64 and _ANTHROPIC_TOOL_ID_RE.fullmatch(cid) is not None
    if protocol == "chat-completions":
        return len(cid) <= 40
    return len(cid) <= 64


def build_protocol_tool_id_map(
    messages: Sequence[dict[str, Any]],
    protocol: Literal["anthropic-messages", "chat-completions", "openai-responses"],
) -> dict[str, str]:
    """Pure outbound deterministic remapping of illegal real tool IDs (0-copy fast path)."""
    real_ids_ordered: list[str] = []
    real_ids_seen: set[str] = set()
    has_illegal = False

    def _observe(cid: Any) -> None:
        nonlocal has_illegal
        if not isinstance(cid, str):
            return
        if cid not in real_ids_seen:
            real_ids_seen.add(cid)
            real_ids_ordered.append(cid)
            if not _is_legal_protocol_tool_id(cid, protocol):
                has_illegal = True

    for msg in messages:
        role = msg.get("role")
        if role == "assistant":
            for call in msg.get("toolCalls") or ():
                if isinstance(call, dict):
                    _observe(call.get("id"))
        elif role == "tool":
            _observe(msg.get("callId"))

    if not has_illegal:
        return {}

    reserved: set[str] = set(real_ids_seen)
    mapping: dict[str, str] = {}
    for cid in real_ids_ordered:
        if _is_legal_protocol_tool_id(cid, protocol):
            continue
        digest = hashlib.sha256(sanitize_utf8(cid).encode("utf-8")).hexdigest()[:24]
        base = f"tc_{digest}"
        candidate = base
        suffix = 1
        while candidate in reserved:
            candidate = f"{base}_{suffix}"
            suffix += 1
        reserved.add(candidate)
        mapping[cid] = candidate
    return mapping


def sanitize_wire_tool_arguments(raw: Any) -> str:
    """Non-destructively sanitize historical tool arguments to a valid JSON-object wire string."""
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return "{}"
        ok, parsed = parse_strict_finite_json(stripped)
        if ok:
            if isinstance(parsed, dict):
                return sanitize_utf8(raw)
            return json.dumps(
                {"_value": parsed},
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            )
        return json.dumps(
            {"_raw": utf8_codepoint_prefix(sanitize_utf8(raw), _WIRE_RAW_ARGS_MAX_BYTES)},
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
    if isinstance(raw, dict):
        if all_finite_json(raw):
            try:
                encoded = json.dumps(
                    raw, ensure_ascii=False, allow_nan=False, separators=(",", ":")
                )
                return sanitize_utf8(encoded)
            except (TypeError, ValueError):
                pass
        try:
            raw_repr = json.dumps(raw, ensure_ascii=False, allow_nan=True, separators=(",", ":"))
        except (TypeError, ValueError):
            raw_repr = str(raw)
        return json.dumps(
            {"_raw": utf8_codepoint_prefix(sanitize_utf8(raw_repr), _WIRE_RAW_ARGS_MAX_BYTES)},
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
    if raw is None:
        return "{}"
    if all_finite_json(raw):
        try:
            return json.dumps(
                {"_value": raw},
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            )
        except (TypeError, ValueError):
            pass
    return json.dumps(
        {"_raw": utf8_codepoint_prefix(sanitize_utf8(str(raw)), _WIRE_RAW_ARGS_MAX_BYTES)},
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    )


__all__ = [
    "RuntimeEventProjection",
    "build_protocol_tool_id_map",
    "extract_assistant_text",
    "has_live_image_part",
    "is_same_origin_model",
    "live_image_part",
    "project_runtime_event",
    "sanitize_wire_tool_arguments",
    "strip_trailing_layer7_notices",
]
