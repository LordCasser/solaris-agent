"""Shared L2 outbound wire projection helpers for all three built-in streaming protocols.

Strictly Layer 2: depends ONLY on stdlib and ``definitions.tool.LAYER7_NOTICE_NAMES``
(zero circular dependencies). Keeps persistent ``journal.jsonl`` paired ``synthetic: True``
storage intact while projecting transient Layer 7 notices and synthetic tool exchanges
deterministically on outbound wire payloads across ``chat_completions``,
``anthropic_messages``, and ``openai_responses``.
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
class SyntheticToolProjection:
    """Wire-level projection of one ``synthetic: True`` tool receipt."""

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
    """Unconditionally strip trailing paired Layer 7 synthetic notices in original order.

    Matches consecutive tail pairs of:
      - ``assistant`` with ``synthetic is True``, single ``toolCalls`` item whose ``name``
        is in ``LAYER7_NOTICE_NAMES`` and whose ``id`` is a non-empty string, AND
      - immediately following ``tool`` with ``synthetic is True`` and exact ``callId`` match.
    """
    durable = list(messages)
    notices_rev: list[str] = []
    while len(durable) >= 2:
        prev = durable[-2]
        tail = durable[-1]
        tcs = prev.get("toolCalls")
        if (
            prev.get("role") == "assistant"
            and prev.get("synthetic") is True
            and isinstance(tcs, (list, tuple))
            and len(tcs) == 1
            and isinstance(tcs[0], dict)
            and tcs[0].get("name") in LAYER7_NOTICE_NAMES
            and isinstance(tcs[0].get("id"), str)
            and len(tcs[0]["id"]) > 0
            and tail.get("role") == "tool"
            and tail.get("synthetic") is True
            and tail.get("callId") == tcs[0]["id"]
        ):
            notice_text = tail.get("content")
            if isinstance(notice_text, str) and notice_text:
                notices_rev.append(notice_text)
            del durable[-2:]
        else:
            break
    notices_rev.reverse()
    return durable, notices_rev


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


def record_synthetic_calls(
    tool_calls: Any,
    synthetic_calls: dict[str, tuple[str, str]],
) -> None:
    """Record every non-empty ``id -> (name, args)`` from a ``synthetic: True`` assistant."""
    if not isinstance(tool_calls, (list, tuple)):
        return
    for call in tool_calls:
        if not isinstance(call, dict):
            continue
        cid = call.get("id")
        if not isinstance(cid, str) or not cid:
            continue
        raw_name = call.get("name")
        tool_name = raw_name if isinstance(raw_name, str) and raw_name else "runtime_event"
        raw_args = call.get("arguments", "")
        if not isinstance(raw_args, str):
            raw_args = json.dumps(raw_args, ensure_ascii=False, separators=(",", ":"))
        synthetic_calls[cid] = (tool_name, raw_args)


def clear_real_tool_calls(
    tool_calls: Any,
    synthetic_calls: dict[str, tuple[str, str]],
) -> None:
    """Delete any real assistant ``tc["id"]`` from ``synthetic_calls`` to prevent stale ID hijacking."""
    if not isinstance(tool_calls, (list, tuple)):
        return
    for call in tool_calls:
        if not isinstance(call, dict):
            continue
        cid = call.get("id")
        if isinstance(cid, str) and cid:
            synthetic_calls.pop(cid, None)


def resolve_synthetic_tool_projection(
    message: dict[str, Any],
    synthetic_calls: dict[str, tuple[str, str]],
) -> SyntheticToolProjection | None:
    """Resolve and consume a synthetic ``role == 'tool'`` message into its wire user projection.

    Returns ``None`` when ``message`` is a real (non-synthetic) tool receipt whose ``callId``
    is not present in ``synthetic_calls``. Consumes matching ``callId`` via ``.pop()``.
    """
    if message.get("role") != "tool":
        return None
    call_id = message.get("callId")
    has_key = isinstance(call_id, str) and bool(call_id) and call_id in synthetic_calls
    if not has_key and message.get("synthetic") is not True:
        return None

    matched = synthetic_calls.pop(call_id, None) if has_key else None
    if matched is not None:
        tool_name, args = matched
    else:
        raw_name = message.get("name")
        tool_name = raw_name if isinstance(raw_name, str) and raw_name else "runtime_event"
        args = ""

    live_images = tuple(
        pair
        for p in (message.get("parts") or ())
        if (pair := live_image_part(p)) is not None
    )
    raw_content = message.get("content")
    content = raw_content if isinstance(raw_content, str) else ""

    if tool_name == "compacted_context_anchor":
        return SyntheticToolProjection(
            kind="raw_anchor",
            text=content,
            live_images=live_images,
        )

    args_stripped = args.strip() if isinstance(args, str) else ""
    if args_stripped and args_stripped != "{}":
        event_text = (
            f'<runtime_event name="{tool_name}">\n'
            f"<arguments>{args_stripped}</arguments>\n"
            f"<result>{content}</result>\n"
            "</runtime_event>"
        )
    else:
        event_text = f'<runtime_event name="{tool_name}">{content}</runtime_event>'

    return SyntheticToolProjection(
        kind="runtime_event",
        text=event_text,
        live_images=live_images,
    )


def is_same_origin_model(
    message: dict[str, Any],
    active_model_key: str | None,
    active_model_binding_hash: str | None = None,
) -> bool:
    """Single source of truth for same-origin reasoning replay across L4 and all 3 L2 protocols."""
    if message.get("synthetic") is True:
        return False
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
    """Pure outbound deterministic remapping of illegal real tool IDs (0-copy fast path).

    Scans ONLY real (non-synthetic) tool IDs using identical ``synthetic_calls`` tracking
    so synthetic IDs like ``synth:inbox:...`` never trigger the slow path or break KV cache.
    """
    synthetic_calls: dict[str, tuple[str, str]] = {}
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
            is_synthetic = msg.get("synthetic") is True
            tool_calls = msg.get("toolCalls") or ()
            if is_synthetic and tool_calls:
                record_synthetic_calls(tool_calls, synthetic_calls)
                continue
            if not is_synthetic and tool_calls:
                clear_real_tool_calls(tool_calls, synthetic_calls)
                for call in tool_calls:
                    if isinstance(call, dict):
                        _observe(call.get("id"))
        elif role == "tool":
            proj = resolve_synthetic_tool_projection(msg, synthetic_calls)
            if proj is not None:
                continue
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
    "SyntheticToolProjection",
    "build_protocol_tool_id_map",
    "clear_real_tool_calls",
    "extract_assistant_text",
    "has_live_image_part",
    "is_same_origin_model",
    "live_image_part",
    "record_synthetic_calls",
    "resolve_synthetic_tool_projection",
    "sanitize_wire_tool_arguments",
    "strip_trailing_layer7_notices",
]
