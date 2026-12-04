"""Stateless OpenAI Responses streaming protocol adapter (``store: false``).

Cleanly separated into:
1. Outbound wire request encoding (``_wire_input``)
2. Pure synchronous SSE protocol decoder (``ResponsesStreamDecoder``)
3. Thin async HTTP/SSE adapter (``OpenAIResponses``) delegating transport and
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
from .usage import UsageTally, normalize_responses_usage
from .wire import (
    MAX_TOOL_CALLS,
    STREAM_CHUNK,
    DecoderIncompleteStream,
    DecoderStreamError,
    _UNBOUND,
    _add_semantic,
    _stream_limits,
    _unique_wire_entry,
    extract_error_object,
    has_sse_error_frame,
    merge_tool_identity,
    open_sse_response,
    parse_json_object_frame,
    run_sse_stream,
    safe_non_negative_int,
)

_AIOHTTP_DETAILS = {
    "capability": "openai-responses",
    "install": 'pip install "solaris-agent[aiohttp]"',
}


def _encode_user_parts(message: dict[str, Any]) -> list[dict[str, Any]]:
    parts = message.get("parts")
    if isinstance(parts, (list, tuple)) and parts:
        out: list[dict[str, Any]] = []
        saw_text = False
        for p in parts:
            if not isinstance(p, dict):
                continue
            if p.get("type") == "text":
                t = p.get("text")
                if isinstance(t, str) and t:
                    saw_text = True
                    out.append({"type": "input_text", "text": t})
            else:
                img = live_image_part(p)
                if img is not None:
                    media_type, data = img
                    out.append({
                        "type": "input_image",
                        "image_url": f"data:{media_type};base64,{data}",
                    })
        if not saw_text:
            raw_c = message.get("content")
            if isinstance(raw_c, str) and raw_c:
                out.insert(0, {"type": "input_text", "text": raw_c})
        if out:
            return out
    raw_c = message.get("content")
    return [{"type": "input_text", "text": raw_c if isinstance(raw_c, str) else ""}]


def _push_user_parts(items: list[dict[str, Any]], parts: list[dict[str, Any]]) -> None:
    if not parts:
        return
    if (
        items
        and items[-1].get("type") == "message"
        and items[-1].get("role") == "user"
        and isinstance(items[-1].get("content"), list)
    ):
        items[-1]["content"].extend(parts)
    else:
        items.append({
            "type": "message",
            "role": "user",
            "content": list(parts),
        })


def _extract_reasoning_parts(raw_parts: Any, expected_type: str) -> str:
    if isinstance(raw_parts, str):
        return raw_parts
    if not isinstance(raw_parts, list):
        return ""
    out: list[str] = []
    for part in raw_parts:
        if isinstance(part, str):
            out.append(part)
        elif isinstance(part, dict):
            ptype = part.get("type")
            ptext = part.get("text")
            if isinstance(ptext, str) and ptype in (expected_type, None, "text"):
                out.append(ptext)
    return "".join(out)


def _encode_tool_output(message: dict[str, Any]) -> str | list[dict[str, Any]]:
    parts = message.get("parts")
    if has_live_image_part(parts):
        out: list[dict[str, Any]] = []
        saw_text = False
        for p in parts:
            if not isinstance(p, dict):
                continue
            if p.get("type") == "text":
                t = p.get("text")
                if isinstance(t, str) and t:
                    saw_text = True
                    out.append({"type": "input_text", "text": t})
            else:
                img = live_image_part(p)
                if img is not None:
                    media_type, data = img
                    out.append({
                        "type": "input_image",
                        "image_url": f"data:{media_type};base64,{data}",
                    })
        if not saw_text:
            raw_c = message.get("content")
            if isinstance(raw_c, str) and raw_c and raw_c != "[image attachment]":
                out.insert(0, {"type": "input_text", "text": raw_c})
        return out
    raw_c = message.get("content")
    return raw_c if isinstance(raw_c, str) else ""


def _wire_input(
    payload: dict[str, Any],
    *,
    target_model_key: str | None = None,
    target_model_binding_hash: str | None = None,
) -> dict[str, Any]:
    raw_messages, trailing_notices = strip_trailing_layer7_notices(payload["messages"])
    id_map = build_protocol_tool_id_map(raw_messages, "openai-responses")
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

    system_parts: list[str] = []
    items: list[dict[str, Any]] = []
    synthetic_calls: dict[str, tuple[str, str]] = {}

    for message in raw_messages:
        role = message["role"]
        if role == "system":
            content = message.get("content", "")
            if isinstance(content, str) and content:
                system_parts.append(content)
            continue

        if role == "user":
            _push_user_parts(items, _encode_user_parts(message))
            continue

        if role == "assistant":
            is_synthetic = message.get("synthetic") is True
            tool_calls = message.get("toolCalls") or ()
            if is_synthetic and tool_calls:
                record_synthetic_calls(tool_calls, synthetic_calls)
                syn_text = extract_assistant_text(message)
                if syn_text:
                    items.append({
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": syn_text}],
                    })
                continue

            if not is_synthetic and tool_calls:
                clear_real_tool_calls(tool_calls, synthetic_calls)

            blocks = message.get("blocks") or []
            emitted_text = False
            final_text = extract_assistant_text(message)
            has_tool_calls = bool(tool_calls)
            can_emit_encrypted_reasoning = bool(final_text) or has_tool_calls

            origin_ok = is_same_origin_model(message, active_model_key, active_binding_hash)
            for block in blocks:
                if not isinstance(block, dict):
                    continue
                btype = block.get("type")
                if btype == "reasoning":
                    if not origin_ok:
                        continue
                    rtext = block.get("text") if isinstance(block.get("text"), str) else ""
                    enc = block.get("encryptedContent") if isinstance(block.get("encryptedContent"), str) else ""
                    rid = block.get("reasoningId") if isinstance(block.get("reasoningId"), str) else ""
                    rsum = block.get("reasoningSummary") if isinstance(block.get("reasoningSummary"), str) else ""
                    if block.get("reasoningFormat") == "content":
                        if enc:
                            if not can_emit_encrypted_reasoning:
                                continue
                            r_item: dict[str, Any] = {
                                "type": "reasoning",
                                "summary": [{"type": "summary_text", "text": rsum}] if rsum else [],
                                "encrypted_content": enc,
                            }
                            if rid:
                                r_item["id"] = rid
                            if rtext:
                                r_item["content"] = [{"type": "reasoning_text", "text": rtext}]
                            items.append(r_item)
                        elif rtext:
                            items.append({
                                "type": "reasoning",
                                "summary": [{"type": "summary_text", "text": rsum}] if rsum else [],
                                "content": [{"type": "reasoning_text", "text": rtext}],
                            })
                    elif enc:
                        # Official OpenAI store=false: ONLY replay encrypted reasoning items when
                        # paired with a subsequent assistant message or function_call item.
                        if not can_emit_encrypted_reasoning:
                            continue
                        r_item = {
                            "type": "reasoning",
                            "summary": [{"type": "summary_text", "text": rtext}] if rtext else [],
                            "encrypted_content": enc,
                        }
                        if rid:
                            r_item["id"] = rid
                        items.append(r_item)
                elif btype == "text" and isinstance(block.get("text"), str) and block["text"]:
                    emitted_text = True
                    items.append({
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": block["text"]}],
                    })
            if not emitted_text and isinstance(message.get("content"), str) and message["content"]:
                items.append({
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": message["content"]}],
                })
            for call in tool_calls:
                raw_cid = call["id"]
                items.append({
                    "type": "function_call",
                    "call_id": id_map.get(raw_cid, raw_cid),
                    "name": call["name"],
                    "arguments": sanitize_wire_tool_arguments(call.get("arguments")),
                })
            continue

        if role == "tool":
            proj = resolve_synthetic_tool_projection(message, synthetic_calls)
            if proj is not None:
                if proj.kind == "raw_anchor":
                    _push_user_parts(items, _encode_user_parts(message))
                else:
                    parts_out: list[dict[str, Any]] = []
                    if proj.text:
                        parts_out.append({"type": "input_text", "text": proj.text})
                    for media_type, data in proj.live_images:
                        parts_out.append({
                            "type": "input_image",
                            "image_url": f"data:{media_type};base64,{data}",
                        })
                    _push_user_parts(items, parts_out)
            else:
                call_id = message.get("callId", "")
                items.append({
                    "type": "function_call_output",
                    "call_id": id_map.get(call_id, call_id),
                    "output": _encode_tool_output(message),
                })

    if trailing_notices:
        _push_user_parts(items, [{"type": "input_text", "text": n} for n in trailing_notices])

    result: dict[str, Any] = {
        "store": False,
        "input": items,
    }
    if system_parts:
        result["instructions"] = "\n\n".join(system_parts)

    tools = payload.get("tools")
    if tools is not None:
        result["tools"] = [
            {
                "type": "function",
                "name": tool["name"],
                "description": tool["description"],
                "parameters": tool["parameters"],
            }
            for tool in tools
        ]
        if payload.get("toolChoice") is not None and len(tools) > 0:
            result["tool_choice"] = payload["toolChoice"]

    effort = payload.get("reasoningEffort")
    if effort == "none":
        result["reasoning"] = {"effort": "none"}
    elif effort is not None:
        result["reasoning"] = {"effort": effort, "summary": "auto"}
        result["include"] = ["reasoning.encrypted_content"]

    rf = payload.get("responseFormat")
    if isinstance(rf, dict):
        if rf.get("type") == "json_schema":
            js = rf.get("json_schema") if isinstance(rf.get("json_schema"), dict) else rf
            result["text"] = {
                "format": {
                    "type": "json_schema",
                    "name": js.get("name", "response"),
                    "schema": js.get("schema", {}),
                    "strict": bool(js.get("strict", True)),
                }
            }
        elif rf.get("type") == "json_object":
            result["text"] = {"format": {"type": "json_object"}}

    return result


class ResponsesStreamDecoder:
    """Pure synchronous OpenAI Responses SSE protocol state machine.

    Defers final ``result`` emission until EOF ``finish()`` so post-terminal
    garbage frames or mid-line truncation never leak a premature ``result``.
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
        self._reasoning_by_out: dict[int, dict[str, Any]] = {}
        self._captured_content_parts: set[tuple[int, int]] = set()
        self._message_text_captured: set[int] = set()
        self._saw_unindexed_text_delta = False
        self._calls: dict[int, dict[str, Any]] = {}
        self._next_out_index = 0
        self._item_id_to_out: dict[str, int] = {}
        self._out_idx_to_item_id: dict[int, str] = {}
        self._tally = UsageTally()
        self._completed = False
        self._pending_result: dict[str, Any] | None = None

    def _claim_out_index(self, idx: int) -> int:
        if idx + 1 > self._next_out_index:
            self._next_out_index = idx + 1
        return idx

    def _alloc_out_index(self) -> int:
        slot = self._next_out_index
        self._next_out_index += 1
        return slot

    def _bind_item_id(self, iid: Any, out_idx: int) -> None:
        if isinstance(iid, str) and iid:
            if iid not in self._item_id_to_out and len(self._item_id_to_out) >= 512:
                raise invalid_stream_error("invalid-content-block")
            self._item_id_to_out[iid] = out_idx
            self._out_idx_to_item_id[out_idx] = iid

    def _resolve_out_index(self, raw_ev: dict[str, Any], item_id: str | None = None) -> int:
        oidx = safe_non_negative_int(raw_ev.get("output_index"))
        ev_iid = raw_ev.get("item_id")
        if oidx is not None:
            self._claim_out_index(oidx)
            self._bind_item_id(ev_iid, oidx)
            self._bind_item_id(item_id, oidx)
            return oidx
        if isinstance(ev_iid, str) and ev_iid in self._item_id_to_out:
            return self._item_id_to_out[ev_iid]
        if isinstance(item_id, str) and item_id in self._item_id_to_out:
            return self._item_id_to_out[item_id]
        id_key = (ev_iid if isinstance(ev_iid, str) and ev_iid else None) or item_id
        if id_key is not None:
            slot = self._alloc_out_index()
            self._bind_item_id(ev_iid, slot)
            self._bind_item_id(item_id, slot)
            return slot
        return self._claim_out_index(0)

    def _has_explicit_out(self, raw_ev: dict[str, Any]) -> bool:
        return (
            safe_non_negative_int(raw_ev.get("output_index")) is not None
            or (isinstance(raw_ev.get("item_id"), str) and bool(raw_ev.get("item_id")))
        )

    def _content_index(self, raw_ev: dict[str, Any]) -> int:
        cidx = safe_non_negative_int(raw_ev.get("content_index"))
        return 0 if cidx is None else cidx

    def _summary_index(self, raw_ev: dict[str, Any]) -> int:
        sidx = safe_non_negative_int(raw_ev.get("summary_index"))
        return 0 if sidx is None else sidx

    def _get_reasoning_state(self, out_idx: int) -> dict[str, Any]:
        state = self._reasoning_by_out.get(out_idx)
        if state is None:
            if len(self._reasoning_by_out) >= 128:
                raise invalid_stream_error("invalid-content-block")
            state = {
                "summary_text": "",
                "content_text": "",
                "saw_summary_parts": set(),
                "saw_content_delta": False,
                "pending_summary_separator": False,
                "reasoning_id": "",
                "encrypted_content": "",
                "block_idx": None,
            }
            self._reasoning_by_out[out_idx] = state
        return state

    def _ensure_reasoning_block(self, out_idx: int) -> int:
        state = self._get_reasoning_state(out_idx)
        if state["block_idx"] is not None:
            return state["block_idx"]
        pos = len(self._blocks)
        self._blocks.append({"type": "reasoning", "text": ""})
        state["block_idx"] = pos
        return pos

    def _append_reasoning_summary(
        self,
        out_idx: int,
        chunk: str,
        summary_idx: int | None = None,
    ) -> dict[str, Any]:
        state = self._get_reasoning_state(out_idx)
        prefix = "\n\n" if state["pending_summary_separator"] else ""
        state["pending_summary_separator"] = False
        combined = prefix + chunk
        self._semantic = _add_semantic(self._semantic, combined, self._semantic_limit)
        state["summary_text"] += combined
        if summary_idx is not None:
            state["saw_summary_parts"].add(summary_idx)
        bpos = self._ensure_reasoning_block(out_idx)
        return {"type": "delta", "kind": "reasoning", "blockIndex": bpos, "text": combined}

    def _emit_text(
        self,
        chunk: str,
        out_idx: int,
        content_idx: int | None,
        has_explicit_out: bool,
    ) -> dict[str, Any]:
        self._semantic = _add_semantic(self._semantic, chunk, self._semantic_limit)
        self._text += chunk
        self._message_text_captured.add(out_idx)
        if content_idx is not None:
            self._captured_content_parts.add((out_idx, content_idx))
        if not has_explicit_out:
            self._saw_unindexed_text_delta = True
        if self._blocks and self._blocks[-1]["type"] == "text":
            bpos = len(self._blocks) - 1
            self._blocks[bpos]["text"] += chunk
        else:
            bpos = len(self._blocks)
            self._blocks.append({"type": "text", "text": chunk})
        return {"type": "delta", "kind": "text", "blockIndex": bpos, "text": chunk}

    def _ensure_call_slot(self, out_idx: int) -> dict[str, Any]:
        slot = self._calls.get(out_idx)
        if slot is None:
            if len(self._calls) >= MAX_TOOL_CALLS:
                raise invalid_stream_error("tool-call-limit")
            slot = {
                "item_id": "",
                "call_id": "",
                "name": "",
                "arguments": "",
                "saw_delta": False,
            }
            self._calls[out_idx] = slot
        return slot

    def _merge_function_call_item(self, out_idx: int, item: dict[str, Any]) -> None:
        raw_item_id = item.get("id")
        raw_call_id = item.get("call_id")
        raw_name = item.get("name")
        raw_args = item.get("arguments")
        if raw_item_id is not None and not isinstance(raw_item_id, str):
            raise invalid_stream_error("invalid-tool-call")
        if raw_call_id is not None and not isinstance(raw_call_id, str):
            raise invalid_stream_error("invalid-tool-call")
        if raw_name is not None and not isinstance(raw_name, str):
            raise invalid_stream_error("invalid-tool-call")
        if raw_args is not None and not isinstance(raw_args, str):
            raise invalid_stream_error("invalid-tool-call")

        slot = self._ensure_call_slot(out_idx)
        slot["item_id"] = merge_tool_identity(slot["item_id"], raw_item_id)
        slot["call_id"] = merge_tool_identity(slot["call_id"], raw_call_id)
        slot["name"] = merge_tool_identity(slot["name"], raw_name)
        if raw_args and not slot["saw_delta"] and slot["arguments"] == "":
            self._semantic = _add_semantic(self._semantic, raw_args, self._semantic_limit)
            slot["arguments"] = raw_args

    def _emit_response_failed(
        self,
        resp_obj: dict[str, Any],
        raw: dict[str, Any],
    ) -> None:
        extracted = extract_error_object(resp_obj, False) or extract_error_object(raw, False)
        if extracted is not None:
            raise DecoderStreamError(extracted[0], is_flat_envelope=extracted[1])
        raise DecoderStreamError(
            None,
            is_flat_envelope=False,
            upstream_fallback="response_failed",
        )

    def _finalize_result(self, finish: str) -> dict[str, Any]:
        # Check toolChoice == "none" BEFORE length truncation clearing.
        if self._tool_choice == "none" and self._calls:
            raise invalid_stream_error("disallowed-tool-call")

        completed_calls: list[dict[str, str]] = []
        stop = finish
        if stop != "length":
            seen_ids: set[str] = set()
            for idx in sorted(self._calls):
                c = self._calls[idx]
                cid = c["call_id"] or c["item_id"]
                cname = c["name"]
                cargs = c["arguments"]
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
            if completed_calls:
                stop = "tools"
            elif stop == "tools":
                raise invalid_stream_error("empty-tool-stop")

        for state in self._reasoning_by_out.values():
            bpos = state["block_idx"]
            if bpos is None:
                continue
            rblock: dict[str, Any] = {"type": "reasoning"}
            if state["content_text"]:
                rblock["text"] = state["content_text"]
                rblock["reasoningFormat"] = "content"
                if state["summary_text"]:
                    rblock["reasoningSummary"] = state["summary_text"]
            else:
                rblock["text"] = state["summary_text"]
            if state["encrypted_content"]:
                rblock["encryptedContent"] = state["encrypted_content"]
            if state["reasoning_id"]:
                rblock["reasoningId"] = state["reasoning_id"]
            self._blocks[bpos] = rblock

        clean_blocks = [
            b
            for b in self._blocks
            if b["type"] != "reasoning"
            or b["text"]
            or b.get("encryptedContent")
            or b.get("reasoningSummary")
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
        if self._completed:
            raise invalid_stream_error("unexpected-post-terminal-output")

        raw = parse_json_object_frame(event.data)
        raw_type = raw.get("type")
        trimmed_raw_type = raw_type.strip() if isinstance(raw_type, str) else ""
        if trimmed_raw_type:
            ev_type: str | None = trimmed_raw_type
        elif isinstance(event.event, str):
            ev_type = event.event.strip() or None
        else:
            ev_type = None

        if ev_type == "response.failed":
            resp_obj = raw.get("response") if isinstance(raw.get("response"), dict) else {}
            if resp_obj.get("usage") is not None:
                u_block = normalize_responses_usage(resp_obj.get("usage"))
                if u_block:
                    confirmed = self._tally.fold(u_block, False)
                    yield {
                        "type": "usage",
                        "usage": dict(self._tally.usage),
                        "finalFields": confirmed,
                    }
            self._emit_response_failed(resp_obj, raw)

        err_hit = has_sse_error_frame(raw)
        if err_hit is not None:
            raise DecoderStreamError(err_hit[0], is_flat_envelope=err_hit[1])
        if ev_type == "error":
            raise DecoderStreamError(raw, is_flat_envelope=(raw.get("type") == "error"))

        if ev_type == "response.output_item.added":
            item = raw.get("item")
            if item is None:
                return
            if not isinstance(item, dict):
                raise invalid_stream_error("invalid-content-block")
            iid = item.get("id")
            item_id_arg = iid if isinstance(iid, str) and iid else None
            out_idx = self._resolve_out_index(raw, item_id=item_id_arg)
            self._bind_item_id(item_id_arg, out_idx)
            itype = item.get("type")
            if itype == "function_call":
                self._merge_function_call_item(out_idx, item)
            elif itype == "reasoning":
                state = self._get_reasoning_state(out_idx)
                if item_id_arg is not None:
                    state["reasoning_id"] = item_id_arg
                enc = item.get("encrypted_content")
                if isinstance(enc, str) and enc:
                    state["encrypted_content"] = enc
                    self._ensure_reasoning_block(out_idx)
            return

        if ev_type == "response.output_text.delta":
            delta_str = raw.get("delta")
            if delta_str is None:
                return
            if not isinstance(delta_str, str):
                raise invalid_stream_error("invalid-delta")
            if not delta_str:
                return
            out_idx = self._resolve_out_index(raw)
            content_idx = self._content_index(raw)
            yield self._emit_text(delta_str, out_idx, content_idx, self._has_explicit_out(raw))
            return

        if ev_type == "response.content_part.added":
            part = raw.get("part")
            if isinstance(part, dict) and part.get("type") == "output_text":
                tval = part.get("text")
                if isinstance(tval, str) and tval:
                    out_idx = self._resolve_out_index(raw)
                    content_idx = self._content_index(raw)
                    if (out_idx, content_idx) not in self._captured_content_parts:
                        yield self._emit_text(
                            tval, out_idx, content_idx, self._has_explicit_out(raw)
                        )
            return

        if ev_type == "response.output_text.done":
            tval = raw.get("text")
            if isinstance(tval, str) and tval:
                out_idx = self._resolve_out_index(raw)
                content_idx = self._content_index(raw)
                if (out_idx, content_idx) not in self._captured_content_parts:
                    yield self._emit_text(
                        tval, out_idx, content_idx, self._has_explicit_out(raw)
                    )
            return

        if ev_type == "response.content_part.done":
            part = raw.get("part")
            if isinstance(part, dict) and part.get("type") == "output_text":
                tval = part.get("text")
                if isinstance(tval, str) and tval:
                    out_idx = self._resolve_out_index(raw)
                    content_idx = self._content_index(raw)
                    if (out_idx, content_idx) not in self._captured_content_parts:
                        yield self._emit_text(
                            tval, out_idx, content_idx, self._has_explicit_out(raw)
                        )
            return

        if ev_type == "response.reasoning_summary_part.added":
            out_idx = self._resolve_out_index(raw)
            state = self._get_reasoning_state(out_idx)
            iid = raw.get("item_id")
            if not state["reasoning_id"] and isinstance(iid, str) and iid:
                state["reasoning_id"] = iid
            if state["summary_text"]:
                state["pending_summary_separator"] = True
            return

        if ev_type == "response.reasoning_summary_text.delta":
            delta_str = raw.get("delta")
            if delta_str is None:
                return
            if not isinstance(delta_str, str):
                raise invalid_stream_error("invalid-delta")
            if not delta_str:
                return
            out_idx = self._resolve_out_index(raw)
            state = self._get_reasoning_state(out_idx)
            iid = raw.get("item_id")
            if not state["reasoning_id"] and isinstance(iid, str) and iid:
                state["reasoning_id"] = iid
            yield self._append_reasoning_summary(out_idx, delta_str, self._summary_index(raw))
            return

        if ev_type == "response.reasoning_text.delta":
            delta_str = raw.get("delta")
            if delta_str is None:
                return
            if not isinstance(delta_str, str):
                raise invalid_stream_error("invalid-delta")
            if not delta_str:
                return
            out_idx = self._resolve_out_index(raw)
            state = self._get_reasoning_state(out_idx)
            iid = raw.get("item_id")
            if not state["reasoning_id"] and isinstance(iid, str) and iid:
                state["reasoning_id"] = iid
            self._semantic = _add_semantic(self._semantic, delta_str, self._semantic_limit)
            state["content_text"] += delta_str
            state["saw_content_delta"] = True
            bpos = self._ensure_reasoning_block(out_idx)
            yield {"type": "delta", "kind": "reasoning", "blockIndex": bpos, "text": delta_str}
            return

        if ev_type == "response.reasoning_summary_text.done":
            out_idx = self._resolve_out_index(raw)
            done_text = raw.get("text")
            if isinstance(done_text, str) and done_text:
                state = self._get_reasoning_state(out_idx)
                iid = raw.get("item_id")
                if not state["reasoning_id"] and isinstance(iid, str) and iid:
                    state["reasoning_id"] = iid
                sidx = self._summary_index(raw)
                if sidx not in state["saw_summary_parts"]:
                    yield self._append_reasoning_summary(out_idx, done_text, sidx)
            return

        if ev_type == "response.reasoning_text.done":
            out_idx = self._resolve_out_index(raw)
            done_text = raw.get("text")
            if isinstance(done_text, str) and done_text:
                state = self._get_reasoning_state(out_idx)
                iid = raw.get("item_id")
                if not state["reasoning_id"] and isinstance(iid, str) and iid:
                    state["reasoning_id"] = iid
                if not state["saw_content_delta"]:
                    self._semantic = _add_semantic(self._semantic, done_text, self._semantic_limit)
                    state["content_text"] += done_text
                    state["saw_content_delta"] = True
                    bpos = self._ensure_reasoning_block(out_idx)
                    yield {
                        "type": "delta",
                        "kind": "reasoning",
                        "blockIndex": bpos,
                        "text": done_text,
                    }
            return

        if ev_type == "response.function_call_arguments.delta":
            delta_str = raw.get("delta")
            if delta_str is None:
                return
            if not isinstance(delta_str, str):
                raise invalid_stream_error("invalid-tool-call")
            if not delta_str:
                return
            out_idx = self._resolve_out_index(raw)
            slot = self._ensure_call_slot(out_idx)
            ev_iid = raw.get("item_id")
            if isinstance(ev_iid, str) and ev_iid:
                slot["item_id"] = merge_tool_identity(slot["item_id"], ev_iid)
            if not slot["saw_delta"]:
                slot["saw_delta"] = True
                slot["arguments"] = ""
            self._semantic = _add_semantic(self._semantic, delta_str, self._semantic_limit)
            slot["arguments"] += delta_str
            return

        if ev_type == "response.function_call_arguments.done":
            raw_args = raw.get("arguments")
            if raw_args is not None and not isinstance(raw_args, str):
                raise invalid_stream_error("invalid-tool-call")
            raw_name = raw.get("name")
            if raw_name is not None and not isinstance(raw_name, str):
                raise invalid_stream_error("invalid-tool-call")
            out_idx = self._resolve_out_index(raw)
            slot = self._ensure_call_slot(out_idx)
            ev_iid = raw.get("item_id")
            if isinstance(ev_iid, str) and ev_iid:
                slot["item_id"] = merge_tool_identity(slot["item_id"], ev_iid)
            if raw_name:
                slot["name"] = merge_tool_identity(slot["name"], raw_name)
            if raw_args and not slot["saw_delta"] and slot["arguments"] == "":
                self._semantic = _add_semantic(self._semantic, raw_args, self._semantic_limit)
                slot["arguments"] = raw_args
            return

        if ev_type == "response.output_item.done":
            item = raw.get("item")
            if item is None:
                return
            if not isinstance(item, dict):
                raise invalid_stream_error("invalid-content-block")
            iid = item.get("id")
            item_id_arg = iid if isinstance(iid, str) and iid else None
            out_idx = self._resolve_out_index(raw, item_id=item_id_arg)
            self._bind_item_id(item_id_arg, out_idx)
            itype = item.get("type")
            if itype == "reasoning":
                enc = item.get("encrypted_content")
                has_enc = isinstance(enc, str) and bool(enc)
                summary_fallback = _extract_reasoning_parts(item.get("summary"), "summary_text")
                content_fallback = _extract_reasoning_parts(item.get("content"), "reasoning_text")
                if (
                    out_idx in self._reasoning_by_out
                    or has_enc
                    or summary_fallback
                    or content_fallback
                    or item_id_arg is not None
                ):
                    state = self._get_reasoning_state(out_idx)
                    if item_id_arg is not None:
                        state["reasoning_id"] = item_id_arg
                    if has_enc:
                        state["encrypted_content"] = enc
                        self._ensure_reasoning_block(out_idx)
                    if (
                        not state["saw_summary_parts"]
                        and not state["summary_text"]
                        and summary_fallback
                    ):
                        yield self._append_reasoning_summary(out_idx, summary_fallback)
                    if (
                        not state["saw_content_delta"]
                        and not state["content_text"]
                        and content_fallback
                    ):
                        self._semantic = _add_semantic(
                            self._semantic, content_fallback, self._semantic_limit
                        )
                        state["content_text"] = content_fallback
                        bpos = self._ensure_reasoning_block(out_idx)
                        yield {
                            "type": "delta",
                            "kind": "reasoning",
                            "blockIndex": bpos,
                            "text": content_fallback,
                        }
            elif itype == "function_call":
                self._merge_function_call_item(out_idx, item)
            elif itype == "message":
                if out_idx not in self._message_text_captured and not self._saw_unindexed_text_delta:
                    raw_content = item.get("content")
                    if isinstance(raw_content, list):
                        for c_i, cpart in enumerate(raw_content):
                            if isinstance(cpart, dict) and cpart.get("type") == "output_text":
                                tval = cpart.get("text", "")
                                if isinstance(tval, str) and tval:
                                    yield self._emit_text(tval, out_idx, c_i, True)
            return

        if ev_type in ("response.completed", "response.incomplete"):
            raw_resp = raw.get("response")
            resp_obj = raw_resp if isinstance(raw_resp, dict) else raw
            is_failed = resp_obj.get("status") == "failed"

            # 1) Extract optional usage FIRST (before status == "failed" or output fallback).
            if resp_obj.get("usage") is not None:
                u_block = normalize_responses_usage(resp_obj.get("usage"))
                if u_block:
                    confirmed = self._tally.fold(u_block, not is_failed)
                    yield {
                        "type": "usage",
                        "usage": dict(self._tally.usage),
                        "finalFields": confirmed,
                    }

            # 2) Treat `status == "failed"` inside `response.completed` identically to `response.failed`.
            if is_failed:
                self._emit_response_failed(resp_obj, raw)

            # 3) Check incomplete_details before output reconciliation.
            is_incomplete = (
                ev_type == "response.incomplete"
                or resp_obj.get("status") == "incomplete"
            )
            if is_incomplete:
                inc = resp_obj.get("incomplete_details")
                inc_reason = inc.get("reason") if isinstance(inc, dict) else None
                if inc_reason not in (None, "", "max_output_tokens"):
                    raise ModelError("unsupported-finish-reason")

            # 4) Reconcile any output items present only in terminal `response.output`.
            out_items = resp_obj.get("output")
            if isinstance(out_items, list):
                unmatched_pre_calls = set(self._calls)
                pre_item_id_to_out = dict(self._item_id_to_out)
                for idx, item in enumerate(out_items):
                    if not isinstance(item, dict):
                        continue
                    itype = item.get("type")
                    if itype == "reasoning":
                        iid = item.get("id")
                        iid_str = iid if isinstance(iid, str) and iid else None
                        if iid_str is not None and iid_str in self._item_id_to_out:
                            r_out_idx = self._item_id_to_out[iid_str]
                        else:
                            collides = (
                                idx in self._calls
                                or idx in self._message_text_captured
                                or (
                                    idx in self._out_idx_to_item_id
                                    and self._out_idx_to_item_id[idx] != iid_str
                                )
                                or (
                                    idx in self._reasoning_by_out
                                    and self._reasoning_by_out[idx]["reasoning_id"]
                                    not in ("", iid_str or "")
                                )
                            )
                            r_out_idx = (
                                self._alloc_out_index()
                                if collides
                                else self._claim_out_index(idx)
                            )
                        enc = item.get("encrypted_content")
                        has_enc = isinstance(enc, str) and bool(enc)
                        summary_fallback = _extract_reasoning_parts(
                            item.get("summary"), "summary_text"
                        )
                        content_fallback = _extract_reasoning_parts(
                            item.get("content"), "reasoning_text"
                        )
                        if (
                            r_out_idx in self._reasoning_by_out
                            or has_enc
                            or summary_fallback
                            or content_fallback
                        ):
                            state = self._get_reasoning_state(r_out_idx)
                            if iid_str is not None:
                                state["reasoning_id"] = iid_str
                                self._bind_item_id(iid_str, r_out_idx)
                            if has_enc:
                                state["encrypted_content"] = enc
                                self._ensure_reasoning_block(r_out_idx)
                            if (
                                not state["saw_summary_parts"]
                                and not state["summary_text"]
                                and summary_fallback
                            ):
                                yield self._append_reasoning_summary(
                                    r_out_idx, summary_fallback
                                )
                            if (
                                not state["saw_content_delta"]
                                and not state["content_text"]
                                and content_fallback
                            ):
                                self._semantic = _add_semantic(
                                    self._semantic, content_fallback, self._semantic_limit
                                )
                                state["content_text"] = content_fallback
                                bpos = self._ensure_reasoning_block(r_out_idx)
                                yield {
                                    "type": "delta",
                                    "kind": "reasoning",
                                    "blockIndex": bpos,
                                    "text": content_fallback,
                                }
                    elif itype == "function_call":
                        iid = item.get("id")
                        iid_str = iid if isinstance(iid, str) and iid else None
                        raw_call_id = item.get("call_id")
                        call_id_str = (
                            raw_call_id
                            if isinstance(raw_call_id, str) and raw_call_id
                            else None
                        )
                        fc_out_idx: int | None = None
                        if iid_str is not None:
                            cand = pre_item_id_to_out.get(iid_str)
                            if cand is not None and cand in unmatched_pre_calls:
                                fc_out_idx = cand
                        if fc_out_idx is None and call_id_str is not None:
                            for existing_idx in sorted(unmatched_pre_calls):
                                ex = self._calls[existing_idx]
                                if ex["call_id"] == call_id_str or (
                                    not ex["call_id"] and ex["item_id"] == call_id_str
                                ):
                                    fc_out_idx = existing_idx
                                    break
                        if (
                            fc_out_idx is None
                            and idx in unmatched_pre_calls
                            and self._calls[idx]["call_id"] in ("", call_id_str or "")
                            and self._calls[idx]["item_id"] in ("", iid_str or "")
                        ):
                            fc_out_idx = idx
                        if fc_out_idx is not None:
                            unmatched_pre_calls.discard(fc_out_idx)
                        else:
                            collides = (
                                idx in self._calls
                                or idx in self._reasoning_by_out
                                or idx in self._message_text_captured
                                or (
                                    idx in self._out_idx_to_item_id
                                    and self._out_idx_to_item_id[idx] != iid_str
                                )
                            )
                            fc_out_idx = (
                                self._alloc_out_index()
                                if collides
                                else self._claim_out_index(idx)
                            )
                        self._bind_item_id(iid_str, fc_out_idx)
                        self._merge_function_call_item(fc_out_idx, item)
                    elif itype == "message":
                        iid = item.get("id")
                        iid_str = iid if isinstance(iid, str) and iid else None
                        if iid_str is not None and iid_str in self._item_id_to_out:
                            m_out_idx = self._item_id_to_out[iid_str]
                        else:
                            collides = (
                                idx in self._calls
                                or idx in self._reasoning_by_out
                                or (
                                    idx in self._out_idx_to_item_id
                                    and self._out_idx_to_item_id[idx] != iid_str
                                )
                            )
                            m_out_idx = (
                                self._alloc_out_index()
                                if collides
                                else self._claim_out_index(idx)
                            )
                        self._bind_item_id(iid_str, m_out_idx)
                        if (
                            m_out_idx not in self._message_text_captured
                            and not self._saw_unindexed_text_delta
                        ):
                            raw_content = item.get("content")
                            if isinstance(raw_content, list):
                                for c_i, cpart in enumerate(raw_content):
                                    if (
                                        isinstance(cpart, dict)
                                        and cpart.get("type") == "output_text"
                                    ):
                                        tval = cpart.get("text", "")
                                        if isinstance(tval, str) and tval:
                                            yield self._emit_text(tval, m_out_idx, c_i, True)

            finish = "length" if is_incomplete else ("tools" if self._calls else "stop")
            self._pending_result = self._finalize_result(finish)
            self._completed = True

    def finish(self) -> dict[str, Any]:
        if not self._completed or self._pending_result is None:
            raise DecoderIncompleteStream()
        return self._pending_result


class OpenAIResponses:
    """Stateless OpenAI ``/responses`` SSE streaming adapter."""

    def __init__(self, proxy: Any = None) -> None:
        self._proxy: ProxyConfig = normalize_proxy_config(proxy)
        self._session = None
        self._closing = None

    @property
    def proxy_config(self) -> ProxyConfig:
        return self._proxy

    def __repr__(self) -> str:
        return f"OpenAIResponses(proxy={self._proxy!r})"

    async def __aenter__(self) -> "OpenAIResponses":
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
            url = urljoin(provider["baseUrl"].rstrip("/") + "/", "responses")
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
        limit_field = provider.get("outputLimitField") or "max_output_tokens"
        body = {
            "model": payload["model"],
            **_wire_input(payload, target_model_key=target_model_key),
            "stream": True,
            limit_field: payload["maxOutputTokens"],
        }
        try:
            encoded_body = json.dumps(
                body, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode("utf-8")
        except (TypeError, ValueError):
            raise ModelError("invalid-request") from None

        semantic_limit, stream_limit = _stream_limits(provider, payload, entry)
        decoder = ResponsesStreamDecoder(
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
