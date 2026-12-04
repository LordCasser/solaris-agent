"""OpenAI-compatible Chat Completions streaming protocol.

Cleanly separated into:
1. Outbound wire request encoding (``_wire_input``, ``estimate_input_tokens``)
2. Pure synchronous SSE protocol decoder (``ChatStreamDecoder``)
3. Thin async HTTP/SSE adapter (``ChatCompletions``) delegating transport and
   framing to ``.wire`` + ``.sse`` + ``.usage``.
"""

import asyncio
import base64
from collections.abc import AsyncIterator, Iterator
import json
import math
from typing import Any
from urllib.parse import urlencode, urljoin, urlsplit

from ..definitions.provider import (
    resolve_effective_provider,
    strip_model_transport_overrides,
)
from ..errors import ModelError
from ..records.media import estimate_image_tokens, image_ref_prefix
from .projection import (
    build_protocol_tool_id_map,
    clear_real_tool_calls,
    extract_assistant_text,
    has_live_image_part,
    is_same_origin_model,
    live_image_part,
    record_synthetic_calls,
    resolve_synthetic_tool_projection,
    sanitize_wire_tool_arguments,
    strip_trailing_layer7_notices,
)
from .proxy import ProxyConfig, normalize_proxy_config
from .sse import SseEvent
from .transport_diagnostics import invalid_stream_error
from .usage import UsageTally, normalize_chat_usage
from .wire import (
    MAX_TOOL_CALLS,
    STREAM_CHUNK,
    DecoderIncompleteStream,
    DecoderStreamError,
    _TOKEN_CLASSES,
    _UNBOUND,
    _add_semantic,
    _from_error_object,
    _response_error,
    _stream_error,
    _stream_limits,
    _unique_wire_entry,
    has_sse_error_frame,
    merge_tool_identity,
    open_sse_response,
    parse_json_object_frame,
    run_sse_stream,
    safe_non_negative_int,
)

# Persisted as-is by ``public_diagnostics``. The wording is fixed so a
# missing import cannot carry provider text or session material.
_AIOHTTP_DETAILS = {
    "capability": "chat-completions",
    "install": 'pip install "solaris-agent[aiohttp]"',
}

# Re-export compatibility symbols migrated to ``.wire`` so existing tests and
# callers importing them from ``chat_completions`` remain unbroken.
__compat_exports__ = (
    _TOKEN_CLASSES,
    _UNBOUND,
    _from_error_object,
    _response_error,
    _stream_error,
    _unique_wire_entry,
)


def _encode_chat_completions_tool_content(message: dict[str, Any]) -> str:
    """Render ``role: 'tool'`` content in-place without ever fabricating ``role: 'user'``."""
    raw_base = message.get("content")
    base_content = raw_base if isinstance(raw_base, str) else ""
    parts = message.get("parts")
    if not parts or "[Image omitted" in base_content:
        return base_content

    image_placeholders: list[str] = []
    text_chunks: list[str] = []
    for p in parts:
        if not isinstance(p, dict):
            continue
        if p.get("type") == "text":
            if isinstance(p.get("text"), str) and p["text"]:
                text_chunks.append(p["text"])
        elif p.get("type") == "image":
            media_type = p.get("mediaType", "application/octet-stream")
            if isinstance(p.get("bytes"), int):
                byte_len = p["bytes"]
            elif isinstance(p.get("data"), str):
                byte_len = len(base64.b64decode(p["data"]))
            else:
                byte_len = 0
            ref = p.get("artifactRef") or p.get("sha256") or image_ref_prefix(p)
            image_placeholders.append(
                f"[Image omitted in chat-completions tool result: mediaType={media_type}, bytes={byte_len}, ref={ref}]"
            )

    if not image_placeholders:
        return base_content

    if text_chunks:
        prefix = "".join(text_chunks)
    elif base_content and base_content != "[image attachment]":
        prefix = base_content
    else:
        prefix = ""

    suffix = "\n".join(image_placeholders)
    return f"{prefix}\n{suffix}" if prefix else suffix


def _encode_chat_user_blocks(message: dict[str, Any]) -> list[dict[str, Any]]:
    parts = message.get("parts")
    blocks: list[dict[str, Any]] = []
    saw_text = False
    if isinstance(parts, (list, tuple)):
        for p in parts:
            if not isinstance(p, dict):
                continue
            if p.get("type") == "text":
                t = p.get("text")
                if isinstance(t, str) and t:
                    saw_text = True
                    blocks.append({"type": "text", "text": t})
            else:
                img = live_image_part(p)
                if img is not None:
                    media_type, data = img
                    blocks.append({
                        "type": "image_url",
                        "image_url": {"url": f"data:{media_type};base64,{data}"},
                    })
    if not saw_text:
        raw_c = message.get("content")
        if isinstance(raw_c, str) and raw_c:
            blocks.insert(0, {"type": "text", "text": raw_c})
    return blocks


def _push_user_text(messages: list[dict[str, Any]], text: str) -> None:
    if messages and messages[-1].get("role") == "user":
        prev = messages[-1]["content"]
        if isinstance(prev, str):
            if prev and text:
                messages[-1]["content"] = f"{prev}\n\n{text}"
            elif text:
                messages[-1]["content"] = text
        elif isinstance(prev, list):
            if text:
                prev.append({"type": "text", "text": text})
    else:
        messages.append({"role": "user", "content": text})


def _push_user_blocks(
    messages: list[dict[str, Any]],
    blocks: list[dict[str, Any]],
) -> None:
    if not blocks:
        return
    if messages and messages[-1].get("role") == "user":
        prev = messages[-1]["content"]
        if isinstance(prev, str):
            merged: list[dict[str, Any]] = []
            if prev:
                merged.append({"type": "text", "text": prev})
            merged.extend(blocks)
            messages[-1]["content"] = merged
        elif isinstance(prev, list):
            prev.extend(blocks)
    else:
        messages.append({"role": "user", "content": list(blocks)})


def _push_chat_assistant(
    messages: list[dict[str, Any]],
    *,
    content: str,
    reasoning: str | None,
    tool_calls: list[dict[str, Any]] | None,
) -> None:
    if (
        not tool_calls
        and messages
        and messages[-1].get("role") == "assistant"
        and "tool_calls" not in messages[-1]
    ):
        prev = messages[-1]
        prev_content = prev.get("content") if isinstance(prev.get("content"), str) else ""
        if prev_content and content:
            prev["content"] = f"{prev_content}\n\n{content}"
        elif content:
            prev["content"] = content
        else:
            prev["content"] = prev_content
        if reasoning:
            prev_reasoning = prev.get("reasoning_content")
            if isinstance(prev_reasoning, str) and prev_reasoning:
                prev["reasoning_content"] = f"{prev_reasoning}\n\n{reasoning}"
            else:
                prev["reasoning_content"] = reasoning
        return

    entry: dict[str, Any] = {"role": "assistant", "content": content}
    if reasoning:
        entry["reasoning_content"] = reasoning
    if tool_calls:
        entry["tool_calls"] = tool_calls
    messages.append(entry)


def _wire_input(
    payload: dict[str, Any],
    *,
    target_model_key: str | None = None,
    target_model_binding_hash: str | None = None,
) -> dict[str, Any]:
    durable_messages, trailing_notices = strip_trailing_layer7_notices(payload["messages"])
    id_map = build_protocol_tool_id_map(durable_messages, "chat-completions")
    active_model_key = (
        payload.get("activeModelKey")
        if isinstance(payload.get("activeModelKey"), str) and payload.get("activeModelKey")
        else target_model_key
    )
    active_binding_hash = (
        payload.get("activeModelBindingHash")
        if isinstance(payload.get("activeModelBindingHash"), str)
        and payload.get("activeModelBindingHash")
        else target_model_binding_hash
    )
    messages: list[dict[str, Any]] = []
    synthetic_calls: dict[str, tuple[str, str]] = {}

    for message in durable_messages:
        role = message["role"]
        if role == "system":
            raw_c = message.get("content")
            messages.append({
                "role": "system",
                "content": raw_c if isinstance(raw_c, str) else "",
            })
            continue

        if role == "user":
            if has_live_image_part(message.get("parts")):
                blocks = _encode_chat_user_blocks(message)
                if blocks:
                    _push_user_blocks(messages, blocks)
                else:
                    raw_c = message.get("content")
                    _push_user_text(messages, raw_c if isinstance(raw_c, str) else "")
            else:
                raw_c = message.get("content")
                text = raw_c if isinstance(raw_c, str) else ""
                if not text and isinstance(message.get("parts"), (list, tuple)):
                    t_chunks = [
                        p["text"]
                        for p in message["parts"]
                        if isinstance(p, dict)
                        and p.get("type") == "text"
                        and isinstance(p.get("text"), str)
                        and p["text"]
                    ]
                    if t_chunks:
                        text = "\n".join(t_chunks)
                _push_user_text(messages, text)
            continue

        if role == "assistant":
            is_synthetic = message.get("synthetic") is True
            tool_calls = message.get("toolCalls") or ()
            if is_synthetic and tool_calls:
                record_synthetic_calls(tool_calls, synthetic_calls)
                syn_text = extract_assistant_text(message)
                if syn_text:
                    _push_chat_assistant(
                        messages,
                        content=syn_text,
                        reasoning=None,
                        tool_calls=None,
                    )
                continue

            if not is_synthetic and tool_calls:
                clear_real_tool_calls(tool_calls, synthetic_calls)

            reasoning_val: str | None = None
            if is_same_origin_model(message, active_model_key, active_binding_hash):
                reasoning = "".join(
                    block["text"]
                    for block in (message.get("blocks") or ())
                    if isinstance(block, dict)
                    and block.get("type") == "reasoning"
                    and isinstance(block.get("text"), str)
                )
                if reasoning:
                    reasoning_val = reasoning

            content = extract_assistant_text(message)
            if tool_calls:
                wire_tcs = [
                    {
                        "id": id_map.get(call["id"], call["id"]),
                        "type": "function",
                        "function": {
                            "name": call["name"],
                            "arguments": sanitize_wire_tool_arguments(call.get("arguments")),
                        },
                    }
                    for call in tool_calls
                ]
                _push_chat_assistant(
                    messages,
                    content=content,
                    reasoning=reasoning_val,
                    tool_calls=wire_tcs,
                )
            elif reasoning_val or content:
                _push_chat_assistant(
                    messages,
                    content=content,
                    reasoning=reasoning_val,
                    tool_calls=None,
                )
            continue

        if role == "tool":
            proj = resolve_synthetic_tool_projection(message, synthetic_calls)
            if proj is not None:
                if proj.kind == "raw_anchor" and has_live_image_part(message.get("parts")):
                    blocks = _encode_chat_user_blocks(message)
                    if blocks:
                        _push_user_blocks(messages, blocks)
                    else:
                        _push_user_text(messages, proj.text)
                elif proj.live_images:
                    blocks = []
                    if proj.text:
                        blocks.append({"type": "text", "text": proj.text})
                    for media_type, data in proj.live_images:
                        blocks.append({
                            "type": "image_url",
                            "image_url": {"url": f"data:{media_type};base64,{data}"},
                        })
                    _push_user_blocks(messages, blocks)
                else:
                    _push_user_text(messages, proj.text)
                continue

            raw_cid = message["callId"]
            messages.append({
                "role": "tool",
                "tool_call_id": id_map.get(raw_cid, raw_cid),
                "content": _encode_chat_completions_tool_content(message),
            })
            continue

        raw_c = message.get("content")
        messages.append({
            "role": role,
            "content": raw_c if isinstance(raw_c, str) else "",
        })

    for notice in trailing_notices:
        _push_user_text(messages, notice)

    result: dict[str, Any] = {"messages": messages}
    tools = payload.get("tools")
    if tools is not None:
        result["tools"] = [
            {
                "type": "function",
                "function": {
                    "name": tool["name"],
                    "description": tool["description"],
                    "parameters": tool["parameters"],
                },
            }
            for tool in tools
        ]
        if payload.get("toolChoice") is not None and len(tools) > 0:
            result["tool_choice"] = payload["toolChoice"]
    if payload.get("responseFormat") is not None:
        result["response_format"] = payload["responseFormat"]
    if payload.get("reasoningEffort") is not None:
        result["reasoning_effort"] = payload["reasoningEffort"]
    return result


def estimate_input_tokens(payload: dict[str, Any]) -> int:
    has_live_images = any(
        isinstance(m, dict) and has_live_image_part(m.get("parts"))
        for m in payload.get("messages", ())
    )
    if not has_live_images:
        wire = json.dumps(_wire_input(payload), ensure_ascii=False, separators=(",", ":"))
        return math.ceil(len(wire.encode("utf-8")) / 3)

    image_tokens = 0
    stripped_messages: list[dict[str, Any]] = []
    for m in payload["messages"]:
        parts = m.get("parts") if isinstance(m, dict) else None
        if not has_live_image_part(parts):
            stripped_messages.append(m)
            continue
        for p in parts:
            if live_image_part(p) is not None:
                image_tokens += estimate_image_tokens(p)
        stripped_messages.append({k: v for k, v in m.items() if k != "parts"})

    stripped_payload = {**payload, "messages": stripped_messages}
    wire = json.dumps(_wire_input(stripped_payload), ensure_ascii=False, separators=(",", ":"))
    return math.ceil(len(wire.encode("utf-8")) / 3) + image_tokens


def _map_chat_finish_reason(raw_reason: Any) -> str | None:
    """Normalize Chat Completions ``finish_reason`` with relay aliases and ``refusal``."""
    if raw_reason is None or raw_reason == "":
        return None
    if not isinstance(raw_reason, str):
        raise ModelError("unsupported-finish-reason")
    if raw_reason in ("stop", "end_turn", "stop_sequence"):
        return "stop"
    if raw_reason in ("tool_calls", "function_call", "tool_use"):
        return "tools"
    if raw_reason in ("length", "max_tokens"):
        return "length"
    if raw_reason == "refusal":
        raise ModelError("model-error", False, details={"upstream": {"type": "refusal"}})
    raise ModelError("unsupported-finish-reason")


def _extract_chat_delta_segments(delta: dict[str, Any]) -> list[tuple[str, str]]:
    """Extract ordered ``(kind, text)`` segments from one delta/message object.

    Reasoning precedes text so ``choice.message`` carrying both produces
    ``[reasoning, text]`` order. ``delta.reasoning`` is inspected ONLY when
    ``delta.reasoning_content`` is absent, ``None``, or ``""``.
    """
    segments: list[tuple[str, str]] = []

    raw_rc = delta.get("reasoning_content")
    if raw_rc is not None and not isinstance(raw_rc, str):
        raise invalid_stream_error("invalid-delta")
    if isinstance(raw_rc, str) and raw_rc:
        segments.append(("reasoning", raw_rc))
    else:
        raw_r = delta.get("reasoning")
        if raw_r is not None and not isinstance(raw_r, str):
            raise invalid_stream_error("invalid-delta")
        if isinstance(raw_r, str) and raw_r:
            segments.append(("reasoning", raw_r))

    raw_content = delta.get("content")
    if raw_content is None:
        return segments
    if isinstance(raw_content, str):
        if raw_content:
            segments.append(("text", raw_content))
        return segments
    if not isinstance(raw_content, list):
        raise invalid_stream_error("invalid-delta")

    for part in raw_content:
        if not isinstance(part, dict):
            raise invalid_stream_error("invalid-delta")
        ptype = part.get("type")
        if ptype in ("thinking", "reasoning"):
            raw_th = part.get("thinking")
            if raw_th is not None:
                if isinstance(raw_th, str):
                    if raw_th:
                        segments.append(("reasoning", raw_th))
                elif isinstance(raw_th, list):
                    for sub in raw_th:
                        if not isinstance(sub, dict):
                            raise invalid_stream_error("invalid-delta")
                        sub_t = sub.get("text")
                        if sub_t is not None:
                            if not isinstance(sub_t, str):
                                raise invalid_stream_error("invalid-delta")
                            if sub_t:
                                segments.append(("reasoning", sub_t))
                else:
                    raise invalid_stream_error("invalid-delta")
            else:
                raw_t = part.get("text")
                if raw_t is not None:
                    if not isinstance(raw_t, str):
                        raise invalid_stream_error("invalid-delta")
                    if raw_t:
                        segments.append(("reasoning", raw_t))
        elif ptype == "text":
            raw_t = part.get("text")
            if raw_t is not None:
                if not isinstance(raw_t, str):
                    raise invalid_stream_error("invalid-delta")
                if raw_t:
                    segments.append(("text", raw_t))
        # Unknown content part types are ignored per Postel contract.
    return segments


class ChatStreamDecoder:
    """Pure synchronous Chat Completions SSE protocol state machine.

    Defers final ``result`` construction to ``finish()`` at EOF so post-terminal
    errors or truncated tails never leak a premature ``result``.
    """

    def __init__(
        self,
        *,
        semantic_limit: int,
        tool_choice: str | None = None,
    ) -> None:
        self._semantic = 0
        self._semantic_limit = semantic_limit
        self._tool_choice = tool_choice
        self._text = ""
        self._blocks: list[dict[str, Any]] = []
        self._finish: str | None = None
        self._done = False
        self._saw_legacy_function_call = False
        self._calls: dict[int, dict[str, str]] = {}
        self._last_slot: int | None = None
        self._next_slot = 0
        self._tally = UsageTally()

    def _emit_segment(self, kind: str, chunk: str) -> dict[str, Any]:
        self._semantic = _add_semantic(self._semantic, chunk, self._semantic_limit)
        if kind == "text":
            self._text += chunk
        if self._blocks and self._blocks[-1]["type"] == kind:
            bidx = len(self._blocks) - 1
            self._blocks[bidx]["text"] += chunk
        else:
            bidx = len(self._blocks)
            self._blocks.append({"type": kind, "text": chunk})
        return {"type": "delta", "kind": kind, "blockIndex": bidx, "text": chunk}

    def _apply_tool_deltas(self, raw_tcs: list[Any]) -> None:
        for item in raw_tcs:
            if not isinstance(item, dict):
                raise invalid_stream_error("invalid-tool-call")
            ttype = item.get("type")
            if ttype not in (None, "", "function"):
                raise invalid_stream_error("invalid-tool-call")
            raw_id = item.get("id")
            if raw_id is not None and not isinstance(raw_id, str):
                raise invalid_stream_error("invalid-tool-call")
            raw_fn = item.get("function")
            if raw_fn is not None and not isinstance(raw_fn, dict):
                raise invalid_stream_error("invalid-tool-call")
            raw_name = raw_fn.get("name") if isinstance(raw_fn, dict) else None
            raw_args = raw_fn.get("arguments") if isinstance(raw_fn, dict) else None
            if raw_name is not None and not isinstance(raw_name, str):
                raise invalid_stream_error("invalid-tool-call")
            if raw_args is not None and not isinstance(raw_args, str):
                raise invalid_stream_error("invalid-tool-call")

            raw_slot = item.get("index")
            if raw_slot is not None:
                resolved = safe_non_negative_int(raw_slot)
                if resolved is None:
                    raise invalid_stream_error("invalid-tool-call")
            else:
                inc_id = raw_id or ""
                inc_name = raw_name or ""
                matched: int | None = None
                if inc_id:
                    for existing_slot in sorted(self._calls):
                        if self._calls[existing_slot]["id"] == inc_id:
                            matched = existing_slot
                            break
                if matched is not None:
                    resolved = matched
                elif inc_id or (
                    inc_name
                    and (
                        self._last_slot is None
                        or (
                            self._calls[self._last_slot]["name"] != ""
                            and self._calls[self._last_slot]["name"] != inc_name
                        )
                    )
                ):
                    resolved = self._next_slot
                elif self._last_slot is not None:
                    resolved = self._last_slot
                else:
                    resolved = 0

            if resolved not in self._calls:
                if len(self._calls) >= MAX_TOOL_CALLS:
                    raise invalid_stream_error("tool-call-limit")
                self._calls[resolved] = {"id": "", "name": "", "arguments": ""}
            self._last_slot = resolved
            if resolved + 1 > self._next_slot:
                self._next_slot = resolved + 1

            slot = self._calls[resolved]
            slot["id"] = merge_tool_identity(slot["id"], raw_id)
            slot["name"] = merge_tool_identity(slot["name"], raw_name)
            if raw_args:
                self._semantic = _add_semantic(self._semantic, raw_args, self._semantic_limit)
                slot["arguments"] += raw_args

    def push(self, event: SseEvent) -> Iterator[dict[str, Any]]:
        trimmed = event.data.strip()
        if not trimmed:
            return
        if self._done:
            raise invalid_stream_error("unexpected-post-terminal-output")
        if trimmed == "[DONE]":
            if self._finish is None:
                raise DecoderIncompleteStream()
            self._done = True
            return

        raw = parse_json_object_frame(event.data)
        err_hit = has_sse_error_frame(raw)
        if err_hit is not None:
            val, is_flat = err_hit
            raise DecoderStreamError(val, is_flat_envelope=is_flat)

        # Validate `choices` BEFORE extracting `usage` to avoid leaking usage on invalid frames.
        raw_choices = raw.get("choices")
        if raw_choices is None:
            choices: list[Any] = []
        elif isinstance(raw_choices, list):
            choices = raw_choices
        else:
            raise invalid_stream_error("invalid-choices")

        u_block = normalize_chat_usage(raw)
        if u_block:
            confirming = len(choices) == 0
            confirmed = self._tally.fold(u_block, confirming)
            yield {
                "type": "usage",
                "usage": dict(self._tally.usage),
                "finalFields": confirmed,
            }

        for choice in choices:
            if not isinstance(choice, dict):
                raise invalid_stream_error("invalid-choices")
            raw_idx = choice.get("index")
            if raw_idx is None:
                choice_index = 0
            else:
                choice_index = safe_non_negative_int(raw_idx)
                if choice_index is None:
                    raise invalid_stream_error("invalid-choices")
            if choice_index != 0:
                continue

            raw_delta = choice.get("delta")
            if raw_delta is not None:
                if not isinstance(raw_delta, dict):
                    raise invalid_stream_error("invalid-delta")
                delta = raw_delta
            else:
                raw_msg = choice.get("message")
                if raw_msg is not None:
                    if not isinstance(raw_msg, dict):
                        raise invalid_stream_error("invalid-delta")
                    delta = raw_msg
                else:
                    delta = {}

            raw_fc = delta.get("function_call")
            if raw_fc is not None and not isinstance(raw_fc, dict):
                raise invalid_stream_error("legacy-function-call")

            segments = _extract_chat_delta_segments(delta)

            raw_tcs = delta.get("tool_calls")
            if raw_tcs is not None and not isinstance(raw_tcs, list):
                raise invalid_stream_error("invalid-tool-call")

            mapped_reason = _map_chat_finish_reason(choice.get("finish_reason"))

            if self._finish is not None:
                has_output = bool(segments) or (raw_tcs is not None and len(raw_tcs) > 0) or (raw_fc is not None)
                if has_output or (mapped_reason is not None and mapped_reason != self._finish):
                    raise invalid_stream_error("unexpected-post-terminal-output")
                continue

            if raw_fc is not None:
                self._saw_legacy_function_call = True
            for kind, chunk in segments:
                yield self._emit_segment(kind, chunk)
            if raw_tcs is not None:
                self._apply_tool_deltas(raw_tcs)
            if mapped_reason is not None:
                self._finish = mapped_reason

    def finish(self) -> dict[str, Any]:
        if self._finish is None:
            raise DecoderIncompleteStream()

        # Check toolChoice == "none" BEFORE length truncation clearing.
        if self._tool_choice == "none" and (self._calls or self._saw_legacy_function_call):
            raise invalid_stream_error("disallowed-tool-call")

        stop = self._finish
        completed: list[dict[str, str]] = []
        if stop != "length":
            if self._saw_legacy_function_call:
                raise invalid_stream_error("legacy-function-call")
            seen_ids: set[str] = set()
            for slot_idx in sorted(self._calls):
                c = self._calls[slot_idx]
                cid, cname, cargs = c["id"], c["name"], c["arguments"]
                if not cid or not cname:
                    raise invalid_stream_error("incomplete-tool-call")
                if cid in seen_ids:
                    raise invalid_stream_error("duplicate-tool-id")
                seen_ids.add(cid)
                completed.append({
                    "id": cid,
                    "name": cname,
                    "arguments": cargs if cargs.strip() else "{}",
                })
            if stop == "stop" and completed:
                stop = "tools"
            if stop == "tools" and not completed:
                raise invalid_stream_error("empty-tool-stop")

        result: dict[str, Any] = {
            "type": "result",
            "text": self._text,
            "blocks": self._blocks,
            "stop": stop,
        }
        if completed:
            result["toolCalls"] = completed
        if self._tally.has_usage:
            result["usage"] = dict(self._tally.usage)
            result["finalFields"] = self._tally.final_fields_list()
        return result


class ChatCompletions:
    """OpenAI-compatible ``/chat/completions`` SSE streaming adapter."""

    def __init__(self, proxy: Any = None):
        self._proxy: ProxyConfig = normalize_proxy_config(proxy)
        self._session = None
        self._closing = None

    @property
    def proxy_config(self) -> ProxyConfig:
        return self._proxy

    def __repr__(self) -> str:
        return f"ChatCompletions(proxy={self._proxy!r})"

    async def __aenter__(self) -> "ChatCompletions":
        return self

    async def __aexit__(self, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None:
        await self.close()

    async def close(self):
        if self._closing is None:
            self._closing = asyncio.create_task(self._close())
        await asyncio.shield(self._closing)

    async def _close(self):
        if self._session is not None:
            await self._session.close()

    def stream(self, request: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        """Host protocol. The request is only provider, payload and secret."""
        return self._stream(request, _UNBOUND)

    async def _stream(
        self,
        request: dict[str, Any],
        entry: Any = _UNBOUND,
    ) -> AsyncIterator[dict[str, Any]]:
        if self._closing is not None:
            raise ModelError("protocol-closed")

        provider, payload, secret = request["provider"], request["payload"], request["secret"]
        if entry is _UNBOUND:
            entry = _unique_wire_entry(provider, payload.get("model"))
        if isinstance(provider, dict) and isinstance(entry, dict):
            provider = resolve_effective_provider(provider, entry)
            entry = strip_model_transport_overrides(entry)

        endpoint = provider.get("endpoint", {})
        if "url" in endpoint:
            url = endpoint["url"]
        else:
            url = urljoin(provider["baseUrl"].rstrip("/") + "/", "chat/completions")
        if query := endpoint.get("query"):
            url = urlsplit(url)._replace(query=urlencode(query)).geturl()

        headers = dict(endpoint.get("headers", {}))
        headers.update({"content-type": "application/json", "accept": "text/event-stream"})
        auth = provider["auth"]
        if auth["scheme"] == "bearer":
            headers["authorization"] = f"Bearer {secret}"
        else:
            headers[auth.get("header", "x-api-key")] = secret

        pid = provider.get("id")
        mid = (entry.get("id") if isinstance(entry, dict) else None) or payload.get("model")
        target_model_key = (
            f"{pid}/{mid}"
            if isinstance(pid, str) and pid and isinstance(mid, str) and mid
            else None
        )
        body = {
            "model": payload["model"],
            **_wire_input(payload, target_model_key=target_model_key),
            "stream": True,
            "stream_options": {"include_usage": True},
            (provider.get("outputLimitField") or "max_completion_tokens"): payload["maxOutputTokens"],
        }
        try:
            encoded_body = json.dumps(
                body, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode("utf-8")
        except (TypeError, ValueError):
            raise ModelError("invalid-request") from None

        semantic_limit, stream_limit = _stream_limits(provider, payload, entry)
        decoder = ChatStreamDecoder(
            semantic_limit=semantic_limit,
            tool_choice=payload.get("toolChoice"),
        )
        async with open_sse_response(
            owner=self,
            proxy=self._proxy,
            url=url,
            headers=headers,
            encoded_body=encoded_body,
            aiohttp_details=_AIOHTTP_DETAILS,
        ) as (response, started, stream_bytes_box):
            def _track_bytes(n: int) -> None:
                stream_bytes_box[0] = n

            async for event in run_sse_stream(
                response.content.iter_chunked(STREAM_CHUNK),
                decoder,
                stream_limit=stream_limit,
                started=started,
                on_bytes=_track_bytes,
            ):
                yield event
