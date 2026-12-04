"""Anthropic Messages streaming protocol adapter with 4-breakpoint prompt caching.

Cleanly separated into:
1. Outbound wire request encoding (``_wire_input``, ``_parse_tool_use_input``)
2. Pure synchronous SSE protocol decoder (``AnthropicStreamDecoder``)
3. Thin async HTTP/SSE adapter (``AnthropicMessages``) delegating transport and
   framing solely to ``.wire`` + ``.sse`` + ``.usage``.
"""

import asyncio
from collections.abc import AsyncIterator, Iterator
import json
from typing import Any
from urllib.parse import urlencode, urljoin, urlsplit

from ..definitions.provider import (
    resolve_effective_provider,
    strip_model_transport_overrides,
)
from ..errors import ModelError
from ..util.json_copy import (
    all_finite_json,
    parse_strict_finite_json,
    utf8_codepoint_prefix,
)
from .projection import (
    build_protocol_tool_id_map,
    clear_real_tool_calls,
    extract_assistant_text,
    has_live_image_part,
    is_same_origin_model,
    live_image_part,
    record_synthetic_calls,
    resolve_synthetic_tool_projection,
    strip_trailing_layer7_notices,
)
from .proxy import ProxyConfig, normalize_proxy_config
from .sse import SseEvent
from .transport_diagnostics import invalid_stream_error
from .usage import AnthropicUsageAccumulator, UsageTally
from .wire import (
    MAX_TOOL_CALLS,
    STREAM_CHUNK,
    DecoderIncompleteStream,
    DecoderStreamError,
    _UNBOUND,
    _add_semantic,
    _stream_limits,
    _unique_wire_entry,
    has_sse_error_frame,
    open_sse_response,
    parse_json_object_frame,
    run_sse_stream,
    safe_non_negative_int,
)

_AIOHTTP_DETAILS = {
    "capability": "anthropic-messages",
    "install": 'pip install "solaris-agent[aiohttp]"',
}
_DEFAULT_ANTHROPIC_VERSION = "2023-06-01"
_DEFAULT_THINKING_BUDGETS: dict[str, int] = {
    "minimal": 1024,
    "low": 2048,
    "medium": 4096,
    "high": 8192,
    "xhigh": 16384,
    "max": 32768,
}
_CACHEABLE_BLOCK_TYPES = frozenset({"text", "image", "tool_use", "tool_result"})
_ANTHROPIC_RAW_FALLBACK_BYTES = 8_192


def _encode_user_blocks(message: dict[str, Any]) -> list[dict[str, Any]]:
    parts = message.get("parts")
    blocks: list[dict[str, Any]] = []
    saw_text = False
    if isinstance(parts, (list, tuple)) and parts:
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
                        "type": "image",
                        "source": {
                            "type": "base64",
                            "media_type": media_type,
                            "data": data,
                        },
                    })
        if not saw_text:
            raw_c = message.get("content")
            if isinstance(raw_c, str) and raw_c:
                blocks.insert(0, {"type": "text", "text": raw_c})
        if not blocks:
            blocks.append({"type": "text", "text": " "})
        return blocks
    content = message.get("content")
    return [{"type": "text", "text": content if isinstance(content, str) and content else " "}]


def _encode_tool_result_block(
    message: dict[str, Any],
    *,
    tool_use_id: str | None = None,
) -> dict[str, Any]:
    parts = message.get("parts")
    if has_live_image_part(parts):
        tr_content: str | list[dict[str, Any]] = []
        saw_text = False
        for p in parts:
            if not isinstance(p, dict):
                continue
            if p.get("type") == "text":
                t = p.get("text")
                if isinstance(t, str) and t:
                    saw_text = True
                    tr_content.append({"type": "text", "text": t})
            else:
                img = live_image_part(p)
                if img is not None:
                    media_type, data = img
                    tr_content.append({
                        "type": "image",
                        "source": {
                            "type": "base64",
                            "media_type": media_type,
                            "data": data,
                        },
                    })
        if not saw_text:
            raw_c = message.get("content")
            if isinstance(raw_c, str) and raw_c and raw_c != "[image attachment]":
                tr_content.insert(0, {"type": "text", "text": raw_c})
    else:
        raw_c = message.get("content")
        tr_content = raw_c if isinstance(raw_c, str) else ""

    block: dict[str, Any] = {
        "type": "tool_result",
        "tool_use_id": tool_use_id if tool_use_id is not None else message["callId"],
        "content": tr_content,
    }
    if message.get("isError") is True:
        block["is_error"] = True
    return block


def _parse_tool_use_input(raw_args: Any) -> dict[str, Any]:
    if isinstance(raw_args, dict):
        if all_finite_json(raw_args):
            try:
                encoded = json.dumps(
                    raw_args, ensure_ascii=False, allow_nan=False, separators=(",", ":")
                )
                encoded.encode("utf-8")
                return dict(raw_args)
            except (TypeError, ValueError, UnicodeEncodeError):
                pass
        try:
            raw_repr = json.dumps(
                raw_args, ensure_ascii=False, allow_nan=True, separators=(",", ":")
            )
        except (TypeError, ValueError):
            raw_repr = str(raw_args)
        return {"_raw": utf8_codepoint_prefix(raw_repr, _ANTHROPIC_RAW_FALLBACK_BYTES)}
    if isinstance(raw_args, str):
        s = raw_args.strip()
        if not s:
            return {}
        ok, parsed = parse_strict_finite_json(s)
        if not ok:
            return {"_raw": utf8_codepoint_prefix(raw_args, _ANTHROPIC_RAW_FALLBACK_BYTES)}
        if isinstance(parsed, dict):
            return parsed
        return {"_value": parsed}
    return {}


def _last_cacheable_block(
    content: list[dict[str, Any]],
    max_index: int | None = None,
) -> dict[str, Any] | None:
    end = len(content) - 1 if max_index is None else min(len(content) - 1, max_index)
    for idx in range(end, -1, -1):
        b = content[idx]
        if b.get("type") in _CACHEABLE_BLOCK_TYPES:
            return b
    return None


def _wire_input(
    payload: dict[str, Any],
    entry: dict[str, Any] | None = None,
    *,
    target_model_key: str | None = None,
    target_model_binding_hash: str | None = None,
) -> dict[str, Any]:
    max_tokens = int(payload["maxOutputTokens"])
    is_sideband = payload.get("toolChoice") == "none"
    used_breakpoints = 0

    result: dict[str, Any] = {"max_tokens": max_tokens}

    # 1. Tools + Breakpoint #1 on tools[-1]
    tools = payload.get("tools")
    if tools is not None and len(tools) > 0:
        anth_tools = [
            {
                "name": tool["name"],
                "description": tool["description"],
                "input_schema": dict(tool["parameters"]),
            }
            for tool in tools
        ]
        anth_tools[-1]["cache_control"] = {"type": "ephemeral"}
        used_breakpoints += 1
        result["tools"] = anth_tools
        if payload.get("toolChoice") == "none":
            result["tool_choice"] = {"type": "none"}
        elif payload.get("toolChoice") == "auto":
            result["tool_choice"] = {"type": "auto"}

    # 2. System blocks + Breakpoint #2 on main system[0]; responseFormat appended as uncached system[1]
    sys_texts = [
        m["content"]
        for m in payload["messages"]
        if m["role"] == "system" and m.get("content")
    ]
    system_blocks: list[dict[str, Any]] = []
    if sys_texts:
        sys_block: dict[str, Any] = {
            "type": "text",
            "text": "\n\n".join(sys_texts),
        }
        if used_breakpoints < 4:
            sys_block["cache_control"] = {"type": "ephemeral"}
            used_breakpoints += 1
        system_blocks.append(sys_block)

    rf = payload.get("responseFormat")
    if isinstance(rf, dict):
        js = rf.get("json_schema") if isinstance(rf.get("json_schema"), dict) else rf
        schema = js.get("schema", rf)
        system_blocks.append({
            "type": "text",
            "text": (
                "Respond ONLY with a valid JSON object conforming strictly to this JSON Schema "
                "(no markdown code fences or extra text):\n"
                + json.dumps(schema, ensure_ascii=False, separators=(",", ":"))
            ),
        })
    if system_blocks:
        result["system"] = system_blocks

    # 3. Conversation messages: unconditionally strip trailing Layer 7 notices, build deterministic
    #    protocol tool ID map, project synthetic pairs to user, coalesce tool_results, and keep
    #    emitted_asst_signed 1-to-1.
    raw_non_sys = [m for m in payload["messages"] if m["role"] != "system"]
    non_sys, trailing_notices = strip_trailing_layer7_notices(raw_non_sys)
    id_map = build_protocol_tool_id_map(non_sys, "anthropic-messages")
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

    anth_messages: list[dict[str, Any]] = []
    emitted_asst_signed: list[bool] = []
    synthetic_calls: dict[str, tuple[str, str]] = {}
    sideband_closed_anchor: tuple[int, int] | None = None

    def _push_user_blocks(blocks: list[dict[str, Any]]) -> None:
        if not blocks:
            return
        if anth_messages and anth_messages[-1]["role"] == "user":
            anth_messages[-1]["content"].extend(blocks)
        else:
            anth_messages.append({"role": "user", "content": list(blocks)})
            emitted_asst_signed.append(True)

    def _push_assistant_blocks(blocks: list[dict[str, Any]], *, starts_signed: bool) -> None:
        if not blocks:
            return
        if anth_messages and anth_messages[-1]["role"] == "assistant":
            stripped = [
                b
                for b in blocks
                if b.get("type") not in ("thinking", "redacted_thinking")
            ]
            if stripped:
                anth_messages[-1]["content"].extend(stripped)
            # Merged assistant can never be trusted as starting with a single valid signed turn.
            emitted_asst_signed[-1] = False
        else:
            anth_messages.append({"role": "assistant", "content": list(blocks)})
            emitted_asst_signed.append(starts_signed)

    for idx, msg in enumerate(non_sys):
        is_sideband_tail = is_sideband and idx == len(non_sys) - 1 and msg["role"] == "user"
        if is_sideband_tail and anth_messages:
            sideband_closed_anchor = (len(anth_messages) - 1, len(anth_messages[-1]["content"]) - 1)

        role = msg["role"]
        if role == "tool":
            proj = resolve_synthetic_tool_projection(msg, synthetic_calls)
            if proj is not None:
                if proj.kind == "raw_anchor":
                    _push_user_blocks(_encode_user_blocks(msg))
                else:
                    u_blocks: list[dict[str, Any]] = []
                    if proj.text:
                        u_blocks.append({"type": "text", "text": proj.text})
                    for media_type, data in proj.live_images:
                        u_blocks.append({
                            "type": "image",
                            "source": {
                                "type": "base64",
                                "media_type": media_type,
                                "data": data,
                            },
                        })
                    if not u_blocks:
                        u_blocks.append({"type": "text", "text": " "})
                    _push_user_blocks(u_blocks)
                continue

            raw_cid = msg["callId"]
            tr_block = _encode_tool_result_block(msg, tool_use_id=id_map.get(raw_cid, raw_cid))
            if anth_messages and anth_messages[-1]["role"] == "user" and all(
                b.get("type") == "tool_result" for b in anth_messages[-1]["content"]
            ):
                anth_messages[-1]["content"].append(tr_block)
            elif anth_messages and anth_messages[-1]["role"] == "user":
                insert_at = 0
                while (
                    insert_at < len(anth_messages[-1]["content"])
                    and anth_messages[-1]["content"][insert_at].get("type") == "tool_result"
                ):
                    insert_at += 1
                anth_messages[-1]["content"].insert(insert_at, tr_block)
            else:
                anth_messages.append({"role": "user", "content": [tr_block]})
                emitted_asst_signed.append(True)
            continue

        if role == "user":
            _push_user_blocks(_encode_user_blocks(msg))
            continue

        if role == "assistant":
            is_synthetic = msg.get("synthetic") is True
            tool_calls = msg.get("toolCalls") or ()
            if is_synthetic and tool_calls:
                record_synthetic_calls(tool_calls, synthetic_calls)
                syn_text = extract_assistant_text(msg)
                if syn_text:
                    _push_assistant_blocks([{"type": "text", "text": syn_text}], starts_signed=False)
                continue

            if not is_synthetic and tool_calls:
                clear_real_tool_calls(tool_calls, synthetic_calls)

            a_blocks: list[dict[str, Any]] = []
            emitted_text = False
            origin_ok = is_same_origin_model(msg, active_model_key, active_binding_hash)
            for b in msg.get("blocks") or ():
                if not isinstance(b, dict):
                    continue
                btype = b.get("type")
                if btype == "reasoning":
                    if origin_ok:
                        rdata = b.get("redactedData")
                        sig = b.get("signature")
                        if isinstance(rdata, str) and rdata:
                            a_blocks.append({"type": "redacted_thinking", "data": rdata})
                        elif isinstance(sig, str) and sig:
                            a_blocks.append({
                                "type": "thinking",
                                "thinking": b.get("text", ""),
                                "signature": sig,
                            })
                elif btype == "text" and isinstance(b.get("text"), str) and b["text"]:
                    emitted_text = True
                    a_blocks.append({"type": "text", "text": b["text"]})

            if not emitted_text and isinstance(msg.get("content"), str) and msg["content"]:
                a_blocks.append({"type": "text", "text": msg["content"]})

            for call in tool_calls:
                raw_cid = call["id"]
                a_blocks.append({
                    "type": "tool_use",
                    "id": id_map.get(raw_cid, raw_cid),
                    "name": call["name"],
                    "input": _parse_tool_use_input(call.get("arguments")),
                })

            if not a_blocks:
                continue

            starts_signed = a_blocks[0].get("type") in ("thinking", "redacted_thinking")
            _push_assistant_blocks(a_blocks, starts_signed=starts_signed)

    # Guarantee outbound messages[0].role == "user"
    if not anth_messages or anth_messages[0]["role"] != "user":
        anth_messages.insert(
            0,
            {"role": "user", "content": [{"type": "text", "text": "[Conversation context]"}]},
        )
        emitted_asst_signed.insert(0, True)
        if sideband_closed_anchor is not None:
            sideband_closed_anchor = (sideband_closed_anchor[0] + 1, sideband_closed_anchor[1])

    # 4. Breakpoints #3 (and optional #4) on closed history boundary (never exceeding 4 total!)
    if anth_messages and used_breakpoints < 4:
        if is_sideband:
            if sideband_closed_anchor is not None:
                m_idx, b_idx = sideband_closed_anchor
                target = _last_cacheable_block(anth_messages[m_idx]["content"], b_idx)
                if target is not None and "cache_control" not in target:
                    target["cache_control"] = {"type": "ephemeral"}
                    used_breakpoints += 1
        else:
            if len(anth_messages) >= 2 and used_breakpoints < 4:
                prev_target = _last_cacheable_block(anth_messages[-2]["content"])
                if prev_target is not None and "cache_control" not in prev_target:
                    prev_target["cache_control"] = {"type": "ephemeral"}
                    used_breakpoints += 1
            if used_breakpoints < 4:
                last_target = _last_cacheable_block(anth_messages[-1]["content"])
                if last_target is not None and "cache_control" not in last_target:
                    last_target["cache_control"] = {"type": "ephemeral"}
                    used_breakpoints += 1

    result["messages"] = anth_messages

    # 5. Extended Thinking eligibility: scan for last PURE user message (non-empty & zero tool_result).
    last_pure_user_idx = -1
    for m_idx, m in enumerate(anth_messages):
        c_blocks = m.get("content") or ()
        if (
            m.get("role") == "user"
            and len(c_blocks) > 0
            and all(isinstance(b, dict) and b.get("type") != "tool_result" for b in c_blocks)
        ):
            last_pure_user_idx = m_idx

    tail_has_unsigned_assistant = any(
        anth_messages[i].get("role") == "assistant" and not emitted_asst_signed[i]
        for i in range(last_pure_user_idx + 1, len(anth_messages))
    )

    if trailing_notices:
        if anth_messages and anth_messages[-1]["role"] == "user":
            for notice_text in trailing_notices:
                anth_messages[-1]["content"].append({"type": "text", "text": notice_text})
        else:
            anth_messages.append({
                "role": "user",
                "content": [{"type": "text", "text": notice_text} for notice_text in trailing_notices],
            })
            emitted_asst_signed.append(True)

    effort = payload.get("reasoningEffort")
    if (
        effort is not None
        and effort != "none"
        and max_tokens >= 1025
        and not tail_has_unsigned_assistant
    ):
        custom_budgets = (entry or {}).get("thinkingBudgets") or {}
        desired = int(custom_budgets.get(effort) or _DEFAULT_THINKING_BUDGETS[effort])
        upper_bound = (max_tokens - 1024) if max_tokens >= 2048 else (max_tokens - 1)
        budget_tokens = max(1024, min(desired, upper_bound))
        result["thinking"] = {"type": "enabled", "budget_tokens": budget_tokens}

    return result


class AnthropicStreamDecoder:
    """Pure synchronous Anthropic Messages SSE protocol state machine.

    Defers final ``result`` emission until EOF ``finish()`` so post-terminal
    non-ping frames or truncated tails never leak a premature ``result``.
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
        self._slots: dict[int, dict[str, Any]] = {}
        self._calls: dict[int, dict[str, Any]] = {}
        self._tool_use_count = 0
        self._usage_acc = AnthropicUsageAccumulator()
        self._tally = UsageTally()
        self._finish: str | None = None
        self._stopped = False
        self._pending_result: dict[str, Any] | None = None

    def _close_slot(self, idx: int) -> None:
        slot = self._slots.get(idx)
        if slot is None or slot["closed"]:
            return
        slot["closed"] = True
        if slot["kind"] == "tool_use":
            call = self._calls[idx]
            if not call["saw_delta"]:
                init_json = call["initial_input_json"]
                call["arguments"] = init_json if init_json else "{}"
            elif not call["arguments"].strip():
                call["arguments"] = "{}"

    def _finalize_result(self) -> dict[str, Any]:
        # Check toolChoice == "none" BEFORE length truncation clearing.
        if self._tool_choice == "none" and self._calls:
            raise invalid_stream_error("disallowed-tool-call")

        stop = (
            self._finish
            if self._finish is not None
            else ("tools" if self._calls else "stop")
        )
        completed_calls: list[dict[str, str]] = []
        if stop != "length":
            seen_ids: set[str] = set()
            for idx in sorted(self._calls):
                c = self._calls[idx]
                cid, cname, cargs = c["id"], c["name"], c["arguments"]
                if not cid or not cname:
                    raise invalid_stream_error("incomplete-tool-call")
                if cid in seen_ids:
                    raise invalid_stream_error("duplicate-tool-id")
                seen_ids.add(cid)
                completed_calls.append({
                    "id": cid,
                    "name": cname,
                    "arguments": cargs if cargs.strip() else "{}",
                })
            if stop == "stop" and completed_calls:
                stop = "tools"
            if stop == "tools" and not completed_calls:
                raise invalid_stream_error("empty-tool-stop")

        clean_blocks = [
            b for b in self._blocks if b["type"] != "text" or b["text"]
        ]
        result_ev: dict[str, Any] = {
            "type": "result",
            "text": self._text,
            "blocks": clean_blocks,
            "stop": stop,
        }
        if completed_calls:
            result_ev["toolCalls"] = completed_calls
        if self._tally.has_usage:
            result_ev["usage"] = dict(self._tally.usage)
            result_ev["finalFields"] = self._tally.final_fields_list()
        return result_ev

    def push(self, event: SseEvent) -> Iterator[dict[str, Any]]:
        trimmed = event.data.strip()
        if not trimmed or trimmed == "[DONE]":
            return

        raw = parse_json_object_frame(event.data)
        raw_type = raw.get("type")
        trimmed_raw_type = raw_type.strip() if isinstance(raw_type, str) else ""
        if trimmed_raw_type:
            ev_type: str | None = trimmed_raw_type
        elif isinstance(event.event, str):
            ev_type = event.event.strip() or None
        else:
            ev_type = None

        # Ignore `ping` both before and after `message_stop`.
        if ev_type == "ping":
            return

        if self._stopped:
            raise invalid_stream_error("unexpected-post-terminal-output")

        err_hit = has_sse_error_frame(raw)
        if err_hit is not None:
            raise DecoderStreamError(err_hit[0], is_flat_envelope=err_hit[1])
        if ev_type == "error":
            raise DecoderStreamError(raw, is_flat_envelope=(raw.get("type") == "error"))

        if ev_type == "message_start":
            msg_obj = raw.get("message")
            if msg_obj is None:
                return
            if not isinstance(msg_obj, dict):
                raise invalid_stream_error("invalid-content-block")
            if msg_obj.get("usage") is not None:
                snap = self._usage_acc.update(msg_obj.get("usage"))
                if snap:
                    self._tally.fold(snap, False)
                    yield {
                        "type": "usage",
                        "usage": dict(self._tally.usage),
                        "finalFields": [],
                    }
            return

        if ev_type == "content_block_start":
            idx = safe_non_negative_int(raw.get("index"))
            cb = raw.get("content_block")
            if idx is None or not isinstance(cb, dict) or idx in self._slots:
                raise invalid_stream_error("invalid-content-block")
            cb_type = cb.get("type")

            if cb_type == "text":
                raw_t = cb.get("text")
                if raw_t is not None and not isinstance(raw_t, str):
                    raise invalid_stream_error("invalid-content-block")
                init_t = raw_t or ""
                if init_t:
                    self._semantic = _add_semantic(
                        self._semantic, init_t, self._semantic_limit
                    )
                    self._text += init_t
                    bpos = len(self._blocks)
                    self._blocks.append({"type": "text", "text": init_t})
                    self._slots[idx] = {"kind": "text", "closed": False, "block_pos": bpos}
                    yield {"type": "delta", "kind": "text", "blockIndex": bpos, "text": init_t}
                else:
                    self._slots[idx] = {"kind": "text", "closed": False, "block_pos": None}
            elif cb_type == "thinking":
                raw_th = cb.get("thinking")
                if raw_th is not None and not isinstance(raw_th, str):
                    raise invalid_stream_error("invalid-content-block")
                raw_sig = cb.get("signature")
                if raw_sig is not None and not isinstance(raw_sig, str):
                    raise invalid_stream_error("invalid-content-block")
                init_th = raw_th or ""
                init_sig = raw_sig or ""
                if init_th:
                    self._semantic = _add_semantic(
                        self._semantic, init_th, self._semantic_limit
                    )
                if init_sig:
                    self._semantic = _add_semantic(
                        self._semantic, init_sig, self._semantic_limit
                    )
                blk: dict[str, Any] = {"type": "reasoning", "text": init_th}
                if init_sig:
                    blk["signature"] = init_sig
                bpos = len(self._blocks)
                self._blocks.append(blk)
                self._slots[idx] = {"kind": "thinking", "closed": False, "block_pos": bpos}
                if init_th:
                    yield {
                        "type": "delta",
                        "kind": "reasoning",
                        "blockIndex": bpos,
                        "text": init_th,
                    }
            elif cb_type == "redacted_thinking":
                raw_data = cb.get("data")
                if raw_data is not None and not isinstance(raw_data, str):
                    raise invalid_stream_error("invalid-content-block")
                if raw_data:
                    self._semantic = _add_semantic(
                        self._semantic, raw_data, self._semantic_limit
                    )
                    bpos = len(self._blocks)
                    self._blocks.append(
                        {"type": "reasoning", "text": "", "redactedData": raw_data}
                    )
                    self._slots[idx] = {
                        "kind": "redacted_thinking",
                        "closed": False,
                        "block_pos": bpos,
                    }
                else:
                    self._slots[idx] = {
                        "kind": "redacted_thinking",
                        "closed": False,
                        "block_pos": None,
                    }
            elif cb_type == "tool_use":
                # 64-call cap applies ONLY to tool_use blocks (not total content blocks).
                if self._tool_use_count >= MAX_TOOL_CALLS:
                    raise invalid_stream_error("tool-call-limit")
                raw_id = cb.get("id")
                raw_name = cb.get("name")
                raw_input = cb.get("input")
                if raw_id is not None and not isinstance(raw_id, str):
                    raise invalid_stream_error("invalid-tool-call")
                if raw_name is not None and not isinstance(raw_name, str):
                    raise invalid_stream_error("invalid-tool-call")
                if raw_input is not None and not isinstance(raw_input, dict):
                    raise invalid_stream_error("invalid-tool-call")
                if isinstance(raw_input, dict) and raw_input:
                    try:
                        init_json = json.dumps(
                            raw_input,
                            ensure_ascii=False,
                            allow_nan=False,
                            separators=(",", ":"),
                        )
                    except (TypeError, ValueError, RecursionError):
                        raise invalid_stream_error("invalid-tool-call") from None
                    self._semantic = _add_semantic(
                        self._semantic, init_json, self._semantic_limit
                    )
                else:
                    init_json = ""
                self._tool_use_count += 1
                self._calls[idx] = {
                    "id": raw_id or "",
                    "name": raw_name or "",
                    "arguments": "",
                    "saw_delta": False,
                    "initial_input_json": init_json,
                }
                self._slots[idx] = {"kind": "tool_use", "closed": False, "block_pos": None}
            else:
                # Register unknown content_block.type as Ignored so its deltas are safely skipped.
                self._slots[idx] = {"kind": "ignored", "closed": False, "block_pos": None}
            return

        if ev_type == "content_block_delta":
            idx = safe_non_negative_int(raw.get("index"))
            if idx is None:
                raise invalid_stream_error("invalid-content-block")
            slot = self._slots.get(idx)
            if slot is None or slot["closed"]:
                raise invalid_stream_error("invalid-content-block")
            if slot["kind"] == "ignored":
                return
            delta = raw.get("delta")
            if delta is None:
                return
            if not isinstance(delta, dict):
                raise invalid_stream_error("invalid-content-block")
            dtype = delta.get("type")

            if dtype == "text_delta":
                if slot["kind"] != "text":
                    raise invalid_stream_error("invalid-content-block")
                t_chunk = delta.get("text")
                if t_chunk is None:
                    return
                if not isinstance(t_chunk, str):
                    raise invalid_stream_error("invalid-content-block")
                if t_chunk:
                    self._semantic = _add_semantic(
                        self._semantic, t_chunk, self._semantic_limit
                    )
                    self._text += t_chunk
                    bpos = slot["block_pos"]
                    if bpos is None:
                        bpos = len(self._blocks)
                        self._blocks.append({"type": "text", "text": t_chunk})
                        slot["block_pos"] = bpos
                    else:
                        self._blocks[bpos]["text"] += t_chunk
                    yield {"type": "delta", "kind": "text", "blockIndex": bpos, "text": t_chunk}
            elif dtype == "thinking_delta":
                if slot["kind"] != "thinking":
                    raise invalid_stream_error("invalid-content-block")
                th_chunk = delta.get("thinking")
                if th_chunk is None:
                    return
                if not isinstance(th_chunk, str):
                    raise invalid_stream_error("invalid-content-block")
                if th_chunk:
                    self._semantic = _add_semantic(
                        self._semantic, th_chunk, self._semantic_limit
                    )
                    bpos = slot["block_pos"]
                    self._blocks[bpos]["text"] += th_chunk
                    yield {
                        "type": "delta",
                        "kind": "reasoning",
                        "blockIndex": bpos,
                        "text": th_chunk,
                    }
            elif dtype == "signature_delta":
                if slot["kind"] != "thinking":
                    raise invalid_stream_error("invalid-content-block")
                sig_chunk = delta.get("signature")
                if sig_chunk is None:
                    return
                if not isinstance(sig_chunk, str):
                    raise invalid_stream_error("invalid-content-block")
                if sig_chunk:
                    self._semantic = _add_semantic(
                        self._semantic, sig_chunk, self._semantic_limit
                    )
                    bpos = slot["block_pos"]
                    self._blocks[bpos]["signature"] = (
                        self._blocks[bpos].get("signature", "") + sig_chunk
                    )
            elif dtype == "input_json_delta":
                if slot["kind"] != "tool_use":
                    raise invalid_stream_error("invalid-tool-call")
                pjson = delta.get("partial_json")
                if pjson is None:
                    return
                if not isinstance(pjson, str):
                    raise invalid_stream_error("invalid-tool-call")
                # Only non-empty partial_json flips saw_delta (empty "" preserves initial input).
                if pjson:
                    self._semantic = _add_semantic(
                        self._semantic, pjson, self._semantic_limit
                    )
                    call = self._calls[idx]
                    call["saw_delta"] = True
                    call["arguments"] += pjson
            # Unknown delta.type (e.g. citations_delta) is safely ignored.
            return

        if ev_type == "content_block_stop":
            idx = safe_non_negative_int(raw.get("index"))
            if idx is not None and idx in self._slots:
                self._close_slot(idx)
            return

        if ev_type == "message_delta":
            # Extract usage BEFORE delta stop_reason handling.
            if raw.get("usage") is not None:
                snap = self._usage_acc.update(raw.get("usage"))
                if snap:
                    self._tally.fold(snap, False)
                    yield {
                        "type": "usage",
                        "usage": dict(self._tally.usage),
                        "finalFields": [],
                    }
            delta = raw.get("delta")
            if delta is None:
                return
            if not isinstance(delta, dict):
                raise invalid_stream_error("invalid-delta")
            stop_reason = delta.get("stop_reason")
            if stop_reason is None or stop_reason == "":
                return
            if not isinstance(stop_reason, str):
                raise ModelError("unsupported-finish-reason")
            if stop_reason == "model_context_window_exceeded":
                raise ModelError("context-overflow")
            if stop_reason == "refusal":
                raise ModelError("model-error", False, details={"upstream": {"type": "refusal"}})
            if stop_reason in ("end_turn", "stop_sequence", "pause_turn", "stop"):
                self._finish = "stop"
            elif stop_reason in ("tool_use", "tool_calls"):
                self._finish = "tools"
            elif stop_reason in ("max_tokens", "length"):
                self._finish = "length"
            else:
                raise ModelError("unsupported-finish-reason")
            return

        if ev_type == "message_stop":
            # Flush all unclosed content blocks in ascending index order.
            for idx in sorted(self._slots):
                self._close_slot(idx)
            snap = self._usage_acc.snapshot()
            if snap:
                confirmed = self._tally.fold(snap, True)
                yield {
                    "type": "usage",
                    "usage": dict(self._tally.usage),
                    "finalFields": confirmed,
                }
            self._pending_result = self._finalize_result()
            self._stopped = True
            return

    def finish(self) -> dict[str, Any]:
        if not self._stopped or self._pending_result is None:
            raise DecoderIncompleteStream()
        return self._pending_result


class AnthropicMessages:
    """Anthropic ``/messages`` SSE streaming adapter."""

    def __init__(self, proxy: Any = None) -> None:
        self._proxy: ProxyConfig = normalize_proxy_config(proxy)
        self._session = None
        self._closing = None

    @property
    def proxy_config(self) -> ProxyConfig:
        return self._proxy

    def __repr__(self) -> str:
        return f"AnthropicMessages(proxy={self._proxy!r})"

    async def __aenter__(self) -> "AnthropicMessages":
        return self

    async def __aexit__(self, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None:
        await self.close()

    async def close(self) -> None:
        if self._closing is None:
            self._closing = asyncio.create_task(self._close())
        await asyncio.shield(self._closing)

    async def _close(self) -> None:
        if self._session is not None:
            await self._session.close()

    def stream(self, request: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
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
            url = urljoin(provider["baseUrl"].rstrip("/") + "/", "messages")
        if query := endpoint.get("query"):
            url = urlsplit(url)._replace(query=urlencode(query)).geturl()

        headers = dict(endpoint.get("headers", {}))
        if not any(k.lower() == "anthropic-version" for k in headers):
            headers["anthropic-version"] = _DEFAULT_ANTHROPIC_VERSION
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
        wire = _wire_input(
            payload,
            entry if isinstance(entry, dict) else None,
            target_model_key=target_model_key,
        )
        limit_field = provider.get("outputLimitField") or "max_tokens"
        if limit_field != "max_tokens":
            wire.pop("max_tokens", None)
            wire[limit_field] = payload["maxOutputTokens"]
        body = {
            "model": payload["model"],
            **wire,
            "stream": True,
        }
        try:
            encoded_body = json.dumps(
                body, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode("utf-8")
        except (TypeError, ValueError):
            raise ModelError("invalid-request") from None

        semantic_limit, stream_limit = _stream_limits(provider, payload, entry)
        decoder = AnthropicStreamDecoder(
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
