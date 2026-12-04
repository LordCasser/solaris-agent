"""Shared L2 outbound wire projection helpers for all three built-in streaming protocols.

Strictly Layer 2: depends ONLY on stdlib and ``definitions.tool.LAYER7_NOTICE_NAMES``
(zero circular dependencies). Keeps persistent ``journal.jsonl`` paired ``synthetic: True``
storage intact while projecting transient Layer 7 notices and synthetic tool exchanges
deterministically on outbound wire payloads across ``chat_completions``,
``anthropic_messages``, and ``openai_responses``.
"""

from collections.abc import Sequence
from dataclasses import dataclass
import json
from typing import Any, Literal

from ..definitions.tool import LAYER7_NOTICE_NAMES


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


__all__ = [
    "SyntheticToolProjection",
    "clear_real_tool_calls",
    "extract_assistant_text",
    "has_live_image_part",
    "live_image_part",
    "record_synthetic_calls",
    "resolve_synthetic_tool_projection",
    "strip_trailing_layer7_notices",
]
