"""Protocol-aware outbound input token estimation (strict L2 DAG: projection -> adapters -> estimate)."""

import json
import math
from typing import Any

from ..records.media import estimate_image_tokens
from . import anthropic_messages, chat_completions, openai_responses
from .projection import has_live_image_part, live_image_part


def _strip_live_image_parts(payload: dict[str, Any]) -> tuple[dict[str, Any], int]:
    """Strip inline base64 image parts uniformly before wire encoding and tally visual tile tokens."""
    messages = payload.get("messages") or ()
    has_live_images = any(
        isinstance(m, dict) and has_live_image_part(m.get("parts"))
        for m in messages
    )
    if not has_live_images:
        return payload, 0

    image_tokens = 0
    stripped_messages: list[dict[str, Any]] = []
    for m in messages:
        parts = m.get("parts") if isinstance(m, dict) else None
        if not has_live_image_part(parts):
            stripped_messages.append(m)
            continue
        text_chunks: list[str] = []
        for p in parts:
            if live_image_part(p) is not None:
                image_tokens += estimate_image_tokens(p)
            elif isinstance(p, dict) and p.get("type") == "text" and isinstance(p.get("text"), str):
                text_chunks.append(p["text"])
        stripped = {k: v for k, v in m.items() if k != "parts"}
        if (not isinstance(stripped.get("content"), str) or not stripped["content"]) and text_chunks:
            stripped["content"] = "".join(text_chunks)
        stripped_messages.append(stripped)

    return {**payload, "messages": stripped_messages}, image_tokens


def estimate_input_tokens(
    payload: dict[str, Any],
    provider_type: str | None = None,
) -> int:
    """Estimate outbound input tokens using the target protocol's actual wire encoding.

    Dispatches across ``"chat-completions"`` (default), ``"openai-responses"``, and
    ``"anthropic-messages"`` after uniformly stripping inline live image ``parts`` so
    Base64 bytes never pollute JSON byte estimation while protocol-specific fields
    (such as Responses ``reasoningSummary`` or Anthropic thinking/content blocks) are
    reflected accurately.
    """
    wire_payload, image_tokens = _strip_live_image_parts(payload)
    proto = provider_type if isinstance(provider_type, str) and provider_type else "chat-completions"
    if proto == "openai-responses":
        wire_obj = openai_responses._wire_input(wire_payload)
    elif proto == "anthropic-messages":
        anth_payload = (
            wire_payload
            if "maxOutputTokens" in wire_payload
            else {**wire_payload, "maxOutputTokens": 4096}
        )
        wire_obj = anthropic_messages._wire_input(anth_payload)
    else:
        wire_obj = chat_completions._wire_input(wire_payload)
    wire = json.dumps(wire_obj, ensure_ascii=False, separators=(",", ":"))
    return math.ceil(len(wire.encode("utf-8")) / 3) + image_tokens
