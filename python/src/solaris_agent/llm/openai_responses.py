"""Stateless OpenAI Responses streaming protocol adapter (``store: false``)."""

import asyncio
import codecs
from collections.abc import AsyncIterator
import json
import math
import re
import time
from typing import Any
from urllib.parse import urlencode, urljoin, urlsplit

from ..definitions.provider import (
    resolve_effective_provider,
    strip_model_transport_overrides,
)
from ..definitions.tool import LAYER7_NOTICE_NAMES
from ..errors import ModelError
from .chat_completions import (
    _FRAME_LIMIT,
    _UNBOUND,
    _add_semantic,
    _fold_usage,
    _invalid_stream,
    _is_sse_content_type,
    _non_2xx_error,
    _non_sse_error,
    _read_non_sse_body,
    _stream_error,
    _stream_limits,
    _unique_wire_entry,
    _usage_tally,
)
from .proxy import ProxyConfig, apply_proxy_request_options, normalize_proxy_config
from .transport_diagnostics import (
    incomplete_stream_details,
    parse_retry_after_ms,
    transport_error,
)

_AIOHTTP_DETAILS = {
    "capability": "openai-responses",
    "install": 'pip install "solaris-agent[aiohttp]"',
}
_MAX_SAFE_INT = 9007199254740991


def _check_usage_int(number: Any) -> int:
    if (
        isinstance(number, bool)
        or not isinstance(number, (int, float))
        or number < 0
        or number > _MAX_SAFE_INT
        or not math.isfinite(number)
        or number != math.floor(number)
    ):
        raise ModelError("invalid-usage")
    return int(number)


def _responses_usage(raw: dict[str, Any]) -> dict[str, int]:
    value: dict[str, int] = {}
    if "input_tokens" in raw:
        value["input"] = _check_usage_int(raw["input_tokens"])
    if "output_tokens" in raw:
        value["output"] = _check_usage_int(raw["output_tokens"])
    in_details = raw.get("input_tokens_details")
    out_details = raw.get("output_tokens_details")
    if isinstance(in_details, dict):
        if "cached_tokens" in in_details:
            value["cacheRead"] = _check_usage_int(in_details["cached_tokens"])
        if "cache_write_tokens" in in_details:
            value["cacheWrite"] = _check_usage_int(in_details["cache_write_tokens"])
    if isinstance(out_details, dict) and "reasoning_tokens" in out_details:
        value["reasoning"] = _check_usage_int(out_details["reasoning_tokens"])
    return value


def _encode_user_parts(message: dict[str, Any]) -> list[dict[str, Any]]:
    parts = message.get("parts")
    if parts:
        out: list[dict[str, Any]] = []
        for p in parts:
            if p.get("type") == "text":
                out.append({"type": "input_text", "text": p.get("text", "")})
            elif p.get("type") == "image" and isinstance(p.get("data"), str):
                out.append({
                    "type": "input_image",
                    "image_url": f"data:{p['mediaType']};base64,{p['data']}",
                })
        if out:
            return out
    return [{"type": "input_text", "text": message.get("content", "")}]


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


def _format_synthetic_tool_parts(
    tool_name: str,
    args: str,
    message: dict[str, Any],
) -> list[dict[str, Any]]:
    if tool_name == "compacted_context_anchor":
        return _encode_user_parts(message)
    content = message.get("content", "")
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
    out: list[dict[str, Any]] = [{"type": "input_text", "text": event_text}]
    for p in message.get("parts") or ():
        if isinstance(p, dict) and p.get("type") == "image" and isinstance(p.get("data"), str):
            out.append({
                "type": "input_image",
                "image_url": f"data:{p['mediaType']};base64,{p['data']}",
            })
    return out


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
    if parts and any(p.get("type") == "image" and isinstance(p.get("data"), str) for p in parts):
        out: list[dict[str, Any]] = []
        for p in parts:
            if p.get("type") == "text":
                out.append({"type": "input_text", "text": p.get("text", "")})
            elif p.get("type") == "image" and isinstance(p.get("data"), str):
                out.append({
                    "type": "input_image",
                    "image_url": f"data:{p['mediaType']};base64,{p['data']}",
                })
        return out
    return message.get("content", "")


def _wire_input(
    payload: dict[str, Any],
    *,
    target_model_key: str | None = None,
) -> dict[str, Any]:
    raw_messages = list(payload["messages"])
    trailing_notices_rev: list[str] = []
    while len(raw_messages) >= 2:
        prev = raw_messages[-2]
        tail = raw_messages[-1]
        tcs = prev.get("toolCalls") or ()
        if (
            prev.get("role") == "assistant"
            and prev.get("synthetic") is True
            and len(tcs) == 1
            and tcs[0].get("name") in LAYER7_NOTICE_NAMES
            and tail.get("role") == "tool"
            and tail.get("callId") == tcs[0].get("id")
        ):
            notice_text = tail.get("content", "")
            if notice_text:
                trailing_notices_rev.append(notice_text)
            raw_messages = raw_messages[:-2]
        else:
            break
    trailing_notices = list(reversed(trailing_notices_rev))

    system_parts: list[str] = []
    items: list[dict[str, Any]] = []
    synthetic_calls: dict[str, tuple[str, str]] = {}

    for message in raw_messages:
        role = message["role"]
        if role == "system":
            content = message.get("content", "")
            if content:
                system_parts.append(content)
            continue

        if role == "user":
            _push_user_parts(items, _encode_user_parts(message))
            continue

        if role == "assistant":
            is_synthetic = message.get("synthetic") is True
            tool_calls = message.get("toolCalls") or ()
            if is_synthetic and tool_calls:
                for call in tool_calls:
                    raw_args = call.get("arguments", "")
                    if not isinstance(raw_args, str):
                        raw_args = json.dumps(raw_args, ensure_ascii=False, separators=(",", ":"))
                    synthetic_calls[call["id"]] = (call["name"], raw_args)
                if message.get("content"):
                    items.append({
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": message["content"]}],
                    })
                continue

            blocks = message.get("blocks") or []
            emitted_text = False
            msg_origin = message.get("model")
            if is_synthetic:
                origin_ok = False
            elif target_model_key is not None:
                origin_ok = (
                    isinstance(msg_origin, str)
                    and msg_origin != ""
                    and msg_origin == target_model_key
                )
            else:
                origin_ok = isinstance(msg_origin, str) and msg_origin != ""
            for block in blocks:
                btype = block.get("type")
                if btype == "reasoning":
                    if not origin_ok:
                        continue
                    rtext = block.get("text") if isinstance(block.get("text"), str) else ""
                    enc = block.get("encryptedContent") if isinstance(block.get("encryptedContent"), str) else ""
                    rid = block.get("reasoningId") if isinstance(block.get("reasoningId"), str) else ""
                    rsum = block.get("reasoningSummary") if isinstance(block.get("reasoningSummary"), str) else ""
                    if block.get("reasoningFormat") == "content":
                        if rtext or enc:
                            r_item: dict[str, Any] = {
                                "type": "reasoning",
                                "summary": [{"type": "summary_text", "text": rsum}] if rsum else [],
                            }
                            if rid and enc:
                                r_item["id"] = rid
                            if rtext:
                                r_item["content"] = [{"type": "reasoning_text", "text": rtext}]
                            if enc:
                                r_item["encrypted_content"] = enc
                            items.append(r_item)
                    elif enc:
                        # Official OpenAI store=false: ONLY replay encrypted reasoning items, never emit `content`.
                        r_item = {
                            "type": "reasoning",
                            "summary": [{"type": "summary_text", "text": rtext}] if rtext else [],
                            "encrypted_content": enc,
                        }
                        if rid:
                            r_item["id"] = rid
                        items.append(r_item)
                elif btype == "text" and block.get("text"):
                    emitted_text = True
                    items.append({
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": block["text"]}],
                    })
            if not emitted_text and message.get("content"):
                items.append({
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": message["content"]}],
                })
            for call in tool_calls:
                items.append({
                    "type": "function_call",
                    "call_id": call["id"],
                    "name": call["name"],
                    "arguments": call["arguments"],
                })
            continue

        if role == "tool":
            call_id = message.get("callId", "")
            if call_id in synthetic_calls or message.get("synthetic") is True:
                if call_id in synthetic_calls:
                    tool_name, args = synthetic_calls[call_id]
                else:
                    raw_name = message.get("name")
                    tool_name = raw_name if isinstance(raw_name, str) and raw_name else "runtime_event"
                    args = ""
                _push_user_parts(items, _format_synthetic_tool_parts(tool_name, args, message))
            else:
                items.append({
                    "type": "function_call_output",
                    "call_id": call_id,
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
        try:
            import aiohttp
        except ImportError:
            raise ModelError(
                "unsupported-capability",
                details=dict(_AIOHTTP_DETAILS),
            ) from None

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
            encoded_body = json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        except (TypeError, ValueError):
            raise ModelError("invalid-request") from None

        started = time.monotonic()
        phase = "send"
        stream_bytes: int | None = None
        try:
            post_kwargs: dict[str, Any] = {
                "data": encoded_body.encode("utf-8"),
                "headers": headers,
                "allow_redirects": False,
            }
            apply_proxy_request_options(self._proxy, url, headers, post_kwargs)
            if self._session is None:
                self._session = aiohttp.ClientSession(
                    connector=aiohttp.TCPConnector(limit=0),
                    timeout=aiohttp.ClientTimeout(total=None),
                    cookie_jar=aiohttp.DummyCookieJar(),
                    trust_env=False,
                )
            async with self._session.post(url, **post_kwargs) as response:
                phase = "response"
                if response.status < 200 or response.status >= 300:
                    parsed_retry_after = (
                        parse_retry_after_ms(response.headers.get("retry-after"))
                        if response.status in (429, 503)
                        else None
                    )
                    err_obj = None
                    code = None
                    try:
                        sample = await response.content.read(8193)
                        if len(sample) <= 8192:
                            parsed_err = json.loads(sample.decode("utf-8"))
                            if isinstance(parsed_err, dict):
                                err_obj = parsed_err.get("error")
                                if isinstance(err_obj, dict):
                                    code = err_obj.get("code") or err_obj.get("type")
                    except Exception:
                        pass
                    raise _non_2xx_error(
                        response.status,
                        err_obj if isinstance(err_obj, dict) else None,
                        code if isinstance(code, str) else None,
                        started,
                        parsed_retry_after,
                    )

                if not _is_sse_content_type(response.headers.get("content-type", "")):
                    sample, truncated, nbytes = await _read_non_sse_body(response.content)
                    raise _non_sse_error(response.status, sample, truncated, started, nbytes)

                decoder = codecs.getincrementaldecoder("utf-8")("strict")
                buffer = ""
                buffer_bytes = 0
                total = 0
                stream_bytes = 0
                semantic = 0
                semantic_limit, stream_limit = _stream_limits(provider, payload, entry)

                text = ""
                blocks: list[dict[str, Any]] = []
                # output_index -> per-item reasoning accumulator
                reasoning_by_out: dict[int, dict[str, Any]] = {}
                message_text_streamed: set[int] = set()
                saw_unindexed_text_delta = False
                # output_index -> tool call dict
                calls: dict[int, dict[str, Any]] = {}
                next_out_index = 0
                item_id_to_out: dict[str, int] = {}
                out_idx_to_item_id: dict[int, str] = {}

                finish: str | None = None
                terminal_seen = False
                final_usage: dict[str, int] | None = None
                final_fields: list[str] = []
                tally = _usage_tally()

                def _claim_out_index(idx: int) -> int:
                    nonlocal next_out_index
                    if idx + 1 > next_out_index:
                        next_out_index = idx + 1
                    return idx

                def _alloc_out_index() -> int:
                    nonlocal next_out_index
                    slot = next_out_index
                    next_out_index += 1
                    return slot

                def _bind_item_id(iid: Any, out_idx: int) -> None:
                    if isinstance(iid, str) and iid:
                        if iid not in item_id_to_out and len(item_id_to_out) >= 512:
                            raise _invalid_stream()
                        item_id_to_out[iid] = out_idx
                        out_idx_to_item_id[out_idx] = iid

                def _resolve_out_index(raw_ev: dict[str, Any], item_id: str | None = None) -> int:
                    oidx = raw_ev.get("output_index")
                    ev_iid = raw_ev.get("item_id")
                    if type(oidx) is int and oidx >= 0:
                        _claim_out_index(oidx)
                        _bind_item_id(ev_iid, oidx)
                        _bind_item_id(item_id, oidx)
                        return oidx
                    if isinstance(ev_iid, str) and ev_iid in item_id_to_out:
                        return item_id_to_out[ev_iid]
                    if isinstance(item_id, str) and item_id in item_id_to_out:
                        return item_id_to_out[item_id]
                    id_key = (ev_iid if isinstance(ev_iid, str) and ev_iid else None) or item_id
                    if id_key is not None:
                        slot = _alloc_out_index()
                        _bind_item_id(ev_iid, slot)
                        _bind_item_id(item_id, slot)
                        return slot
                    return _claim_out_index(0)

                def _get_reasoning_state(out_idx: int) -> dict[str, Any]:
                    state = reasoning_by_out.get(out_idx)
                    if state is None:
                        if len(reasoning_by_out) >= 128:
                            raise _invalid_stream()
                        state = {
                            "summary_text": "",
                            "content_text": "",
                            "saw_summary_delta": False,
                            "saw_content_delta": False,
                            "reasoning_id": "",
                            "encrypted_content": "",
                            "block_idx": None,
                        }
                        reasoning_by_out[out_idx] = state
                    return state

                def _ensure_reasoning_block(out_idx: int) -> int:
                    state = _get_reasoning_state(out_idx)
                    if state["block_idx"] is not None:
                        return state["block_idx"]
                    pos = len(blocks)
                    blocks.append({"type": "reasoning", "text": ""})
                    state["block_idx"] = pos
                    return pos

                def _ensure_call_slot(out_idx: int) -> dict[str, Any]:
                    slot = calls.get(out_idx)
                    if slot is None:
                        if len(calls) >= 64:
                            raise _invalid_stream()
                        slot = {"id": "", "name": "", "arguments": "", "saw_delta": False}
                        calls[out_idx] = slot
                    return slot

                async for chunk in response.content.iter_chunked(8192):
                    total += len(chunk)
                    stream_bytes = total
                    if total > stream_limit:
                        raise ModelError("model-stream-too-large")
                    try:
                        decoded = decoder.decode(chunk, final=False)
                    except UnicodeDecodeError:
                        raise transport_error("stream-read-exception", started, {"bytes": total}) from None
                    buffer += decoded
                    buffer_bytes += len(decoded.encode("utf-8"))

                    while True:
                        match = re.search(r"\r?\n\r?\n", buffer)
                        if match is None:
                            if buffer_bytes > _FRAME_LIMIT:
                                raise ModelError("model-stream-too-large")
                            break
                        frame = buffer[: match.start()]
                        separator = buffer[match.start() : match.end()]
                        buffer = buffer[match.end() :]
                        frame_bytes = len(frame.encode("utf-8"))
                        buffer_bytes -= frame_bytes + len(separator.encode("utf-8"))
                        if frame_bytes > _FRAME_LIMIT:
                            raise ModelError("model-stream-too-large")

                        event_header: str | None = None
                        data_lines: list[str] = []
                        for line in re.split(r"\r?\n", frame):
                            if line.startswith("event:"):
                                event_header = line[6:].strip()
                            elif line.startswith("data:"):
                                data_lines.append(line[5:].removeprefix(" "))
                        if not data_lines:
                            continue
                        encoded = "\n".join(data_lines)
                        if encoded == "[DONE]":
                            continue
                        if terminal_seen:
                            raise _invalid_stream()
                        try:
                            raw = json.loads(encoded)
                        except (json.JSONDecodeError, ValueError):
                            raise _invalid_stream() from None
                        if not isinstance(raw, dict):
                            raise _invalid_stream()

                        ev_type = raw.get("type") if isinstance(raw.get("type"), str) else event_header
                        if ev_type == "error" or (
                            "error" in raw and raw["error"] not in (None, False, 0, "") and ev_type != "response.failed"
                        ):
                            raise _stream_error(raw.get("error") or raw, started, total)

                        if ev_type == "response.failed":
                            resp_obj = raw.get("response") if isinstance(raw.get("response"), dict) else {}
                            err_val = resp_obj.get("error") or raw.get("error") or {}
                            raise _stream_error(err_val, started, total)

                        if ev_type == "response.output_item.added":
                            item = raw.get("item")
                            if not isinstance(item, dict):
                                raise _invalid_stream()
                            iid = item.get("id")
                            item_id_arg = iid if isinstance(iid, str) and iid else None
                            out_idx = _resolve_out_index(raw, item_id=item_id_arg)
                            _bind_item_id(item_id_arg, out_idx)
                            itype = item.get("type")
                            if itype == "function_call":
                                if out_idx not in calls and len(calls) >= 64:
                                    raise _invalid_stream()
                                calls[out_idx] = {
                                    "id": str(item.get("call_id") or item.get("id") or ""),
                                    "name": str(item.get("name") or ""),
                                    "arguments": str(item.get("arguments") or ""),
                                    "saw_delta": False,
                                }
                            elif itype == "reasoning":
                                state = _get_reasoning_state(out_idx)
                                if item_id_arg is not None:
                                    state["reasoning_id"] = item_id_arg
                                enc = item.get("encrypted_content")
                                if isinstance(enc, str) and enc:
                                    state["encrypted_content"] = enc
                                    _ensure_reasoning_block(out_idx)
                            continue

                        if ev_type == "response.output_text.delta":
                            delta_str = raw.get("delta")
                            if not isinstance(delta_str, str):
                                raise _invalid_stream()
                            oidx_raw = raw.get("output_index")
                            ev_iid = raw.get("item_id")
                            has_explicit_out = (
                                (type(oidx_raw) is int and oidx_raw >= 0)
                                or (isinstance(ev_iid, str) and bool(ev_iid))
                            )
                            out_idx = _resolve_out_index(raw)
                            semantic = _add_semantic(semantic, delta_str, semantic_limit)
                            text += delta_str
                            if delta_str:
                                message_text_streamed.add(out_idx)
                                if not has_explicit_out:
                                    saw_unindexed_text_delta = True
                                if blocks and blocks[-1]["type"] == "text":
                                    bpos = len(blocks) - 1
                                    blocks[bpos]["text"] += delta_str
                                else:
                                    bpos = len(blocks)
                                    blocks.append({"type": "text", "text": delta_str})
                                yield {"type": "delta", "kind": "text", "blockIndex": bpos, "text": delta_str}
                            continue

                        if ev_type == "response.reasoning_summary_text.delta":
                            delta_str = raw.get("delta")
                            if not isinstance(delta_str, str):
                                raise _invalid_stream()
                            out_idx = _resolve_out_index(raw)
                            state = _get_reasoning_state(out_idx)
                            iid = raw.get("item_id")
                            if not state["reasoning_id"] and isinstance(iid, str) and iid:
                                state["reasoning_id"] = iid
                            semantic = _add_semantic(semantic, delta_str, semantic_limit)
                            if delta_str:
                                state["summary_text"] += delta_str
                                state["saw_summary_delta"] = True
                                bpos = _ensure_reasoning_block(out_idx)
                                yield {"type": "delta", "kind": "reasoning", "blockIndex": bpos, "text": delta_str}
                            continue

                        if ev_type == "response.reasoning_text.delta":
                            delta_str = raw.get("delta")
                            if not isinstance(delta_str, str):
                                raise _invalid_stream()
                            out_idx = _resolve_out_index(raw)
                            state = _get_reasoning_state(out_idx)
                            iid = raw.get("item_id")
                            if not state["reasoning_id"] and isinstance(iid, str) and iid:
                                state["reasoning_id"] = iid
                            semantic = _add_semantic(semantic, delta_str, semantic_limit)
                            if delta_str:
                                state["content_text"] += delta_str
                                state["saw_content_delta"] = True
                                bpos = _ensure_reasoning_block(out_idx)
                                yield {"type": "delta", "kind": "reasoning", "blockIndex": bpos, "text": delta_str}
                            continue

                        if ev_type == "response.reasoning_summary_text.done":
                            out_idx = _resolve_out_index(raw)
                            done_text = raw.get("text")
                            if isinstance(done_text, str) and done_text:
                                state = _get_reasoning_state(out_idx)
                                iid = raw.get("item_id")
                                if not state["reasoning_id"] and isinstance(iid, str) and iid:
                                    state["reasoning_id"] = iid
                                if not state["saw_summary_delta"]:
                                    semantic = _add_semantic(semantic, done_text, semantic_limit)
                                    state["summary_text"] += done_text
                                    bpos = _ensure_reasoning_block(out_idx)
                                    yield {"type": "delta", "kind": "reasoning", "blockIndex": bpos, "text": done_text}
                            continue

                        if ev_type == "response.reasoning_text.done":
                            out_idx = _resolve_out_index(raw)
                            done_text = raw.get("text")
                            if isinstance(done_text, str) and done_text:
                                state = _get_reasoning_state(out_idx)
                                iid = raw.get("item_id")
                                if not state["reasoning_id"] and isinstance(iid, str) and iid:
                                    state["reasoning_id"] = iid
                                if not state["saw_content_delta"]:
                                    semantic = _add_semantic(semantic, done_text, semantic_limit)
                                    state["content_text"] += done_text
                                    bpos = _ensure_reasoning_block(out_idx)
                                    yield {"type": "delta", "kind": "reasoning", "blockIndex": bpos, "text": done_text}
                            continue

                        if ev_type == "response.function_call_arguments.delta":
                            delta_str = raw.get("delta")
                            if not isinstance(delta_str, str):
                                raise _invalid_stream()
                            out_idx = _resolve_out_index(raw)
                            semantic = _add_semantic(semantic, delta_str, semantic_limit)
                            slot = _ensure_call_slot(out_idx)
                            slot["arguments"] += delta_str
                            slot["saw_delta"] = True
                            continue

                        if ev_type == "response.output_item.done":
                            item = raw.get("item")
                            if not isinstance(item, dict):
                                raise _invalid_stream()
                            iid = item.get("id")
                            item_id_arg = iid if isinstance(iid, str) and iid else None
                            out_idx = _resolve_out_index(raw, item_id=item_id_arg)
                            _bind_item_id(item_id_arg, out_idx)
                            itype = item.get("type")
                            if itype == "reasoning":
                                enc = item.get("encrypted_content")
                                has_enc = isinstance(enc, str) and bool(enc)
                                summary_fallback = _extract_reasoning_parts(item.get("summary"), "summary_text")
                                content_fallback = _extract_reasoning_parts(item.get("content"), "reasoning_text")
                                if (
                                    out_idx in reasoning_by_out
                                    or has_enc
                                    or summary_fallback
                                    or content_fallback
                                    or item_id_arg is not None
                                ):
                                    state = _get_reasoning_state(out_idx)
                                    if item_id_arg is not None:
                                        state["reasoning_id"] = item_id_arg
                                    if has_enc:
                                        state["encrypted_content"] = enc
                                        _ensure_reasoning_block(out_idx)
                                    if not state["saw_summary_delta"] and not state["summary_text"] and summary_fallback:
                                        semantic = _add_semantic(semantic, summary_fallback, semantic_limit)
                                        state["summary_text"] = summary_fallback
                                        bpos = _ensure_reasoning_block(out_idx)
                                        yield {
                                            "type": "delta",
                                            "kind": "reasoning",
                                            "blockIndex": bpos,
                                            "text": summary_fallback,
                                        }
                                    if not state["saw_content_delta"] and not state["content_text"] and content_fallback:
                                        semantic = _add_semantic(semantic, content_fallback, semantic_limit)
                                        state["content_text"] = content_fallback
                                        bpos = _ensure_reasoning_block(out_idx)
                                        yield {
                                            "type": "delta",
                                            "kind": "reasoning",
                                            "blockIndex": bpos,
                                            "text": content_fallback,
                                        }
                            elif itype == "function_call":
                                slot = _ensure_call_slot(out_idx)
                                if isinstance(item.get("call_id"), str) and item["call_id"]:
                                    slot["id"] = item["call_id"]
                                elif not slot["id"] and isinstance(item.get("id"), str):
                                    slot["id"] = item["id"]
                                if isinstance(item.get("name"), str) and item["name"]:
                                    slot["name"] = item["name"]
                                if not slot["saw_delta"] and isinstance(item.get("arguments"), str):
                                    semantic = _add_semantic(semantic, item["arguments"], semantic_limit)
                                    slot["arguments"] = item["arguments"]
                            elif itype == "message":
                                if out_idx not in message_text_streamed and not saw_unindexed_text_delta:
                                    for cpart in item.get("content") or ():
                                        if isinstance(cpart, dict) and cpart.get("type") == "output_text":
                                            tval = cpart.get("text", "")
                                            if isinstance(tval, str) and tval:
                                                message_text_streamed.add(out_idx)
                                                semantic = _add_semantic(semantic, tval, semantic_limit)
                                                text += tval
                                                if blocks and blocks[-1]["type"] == "text":
                                                    bpos = len(blocks) - 1
                                                    blocks[bpos]["text"] += tval
                                                else:
                                                    bpos = len(blocks)
                                                    blocks.append({"type": "text", "text": tval})
                                                yield {"type": "delta", "kind": "text", "blockIndex": bpos, "text": tval}
                            continue

                        if ev_type in ("response.completed", "response.incomplete"):
                            resp_obj = raw.get("response")
                            if not isinstance(resp_obj, dict):
                                raise _invalid_stream()
                            # Reconcile any output items present only in final response.output
                            out_items = resp_obj.get("output")
                            if isinstance(out_items, list):
                                pre_terminal_call_indices = set(calls)
                                for idx, item in enumerate(out_items):
                                    if not isinstance(item, dict):
                                        continue
                                    itype = item.get("type")
                                    if itype == "reasoning":
                                        iid = item.get("id")
                                        iid_str = iid if isinstance(iid, str) and iid else None
                                        if iid_str is not None and iid_str in item_id_to_out:
                                            r_out_idx = item_id_to_out[iid_str]
                                        else:
                                            collides = (
                                                idx in calls
                                                or idx in message_text_streamed
                                                or (idx in out_idx_to_item_id and out_idx_to_item_id[idx] != iid_str)
                                                or (
                                                    idx in reasoning_by_out
                                                    and reasoning_by_out[idx]["reasoning_id"] not in ("", iid_str or "")
                                                )
                                            )
                                            r_out_idx = _alloc_out_index() if collides else _claim_out_index(idx)
                                        enc = item.get("encrypted_content")
                                        has_enc = isinstance(enc, str) and bool(enc)
                                        summary_fallback = _extract_reasoning_parts(item.get("summary"), "summary_text")
                                        content_fallback = _extract_reasoning_parts(item.get("content"), "reasoning_text")
                                        if (
                                            r_out_idx in reasoning_by_out
                                            or has_enc
                                            or summary_fallback
                                            or content_fallback
                                        ):
                                            state = _get_reasoning_state(r_out_idx)
                                            if iid_str is not None:
                                                state["reasoning_id"] = iid_str
                                                _bind_item_id(iid_str, r_out_idx)
                                            if has_enc:
                                                state["encrypted_content"] = enc
                                                _ensure_reasoning_block(r_out_idx)
                                            if not state["saw_summary_delta"] and not state["summary_text"] and summary_fallback:
                                                semantic = _add_semantic(semantic, summary_fallback, semantic_limit)
                                                state["summary_text"] = summary_fallback
                                                bpos = _ensure_reasoning_block(r_out_idx)
                                                yield {
                                                    "type": "delta",
                                                    "kind": "reasoning",
                                                    "blockIndex": bpos,
                                                    "text": summary_fallback,
                                                }
                                            if not state["saw_content_delta"] and not state["content_text"] and content_fallback:
                                                semantic = _add_semantic(semantic, content_fallback, semantic_limit)
                                                state["content_text"] = content_fallback
                                                bpos = _ensure_reasoning_block(r_out_idx)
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
                                        effective_cid = (
                                            raw_call_id
                                            if isinstance(raw_call_id, str) and raw_call_id
                                            else (iid_str or "")
                                        )
                                        fc_out_idx: int | None = None
                                        if iid_str is not None and iid_str in item_id_to_out:
                                            fc_out_idx = item_id_to_out[iid_str]
                                        elif effective_cid:
                                            for existing_idx in pre_terminal_call_indices:
                                                if calls[existing_idx]["id"] == effective_cid:
                                                    fc_out_idx = existing_idx
                                                    break
                                        if fc_out_idx is None:
                                            collides = (
                                                idx in reasoning_by_out
                                                or idx in message_text_streamed
                                                or (idx in out_idx_to_item_id and out_idx_to_item_id[idx] != iid_str)
                                                or (idx in calls and calls[idx]["id"] not in ("", effective_cid))
                                            )
                                            fc_out_idx = _alloc_out_index() if collides else _claim_out_index(idx)
                                        slot = _ensure_call_slot(fc_out_idx)
                                        _bind_item_id(iid_str, fc_out_idx)
                                        if isinstance(raw_call_id, str) and raw_call_id:
                                            slot["id"] = raw_call_id
                                        elif not slot["id"] and iid_str is not None:
                                            slot["id"] = iid_str
                                        if isinstance(item.get("name"), str) and item["name"]:
                                            slot["name"] = item["name"]
                                        if (
                                            not slot["saw_delta"]
                                            and not slot["arguments"]
                                            and isinstance(item.get("arguments"), str)
                                        ):
                                            args_s = item["arguments"]
                                            if args_s:
                                                semantic = _add_semantic(semantic, args_s, semantic_limit)
                                                slot["arguments"] = args_s
                                    elif itype == "message":
                                        iid = item.get("id")
                                        iid_str = iid if isinstance(iid, str) and iid else None
                                        if iid_str is not None and iid_str in item_id_to_out:
                                            m_out_idx = item_id_to_out[iid_str]
                                        else:
                                            collides = (
                                                idx in calls
                                                or idx in reasoning_by_out
                                                or (idx in out_idx_to_item_id and out_idx_to_item_id[idx] != iid_str)
                                            )
                                            m_out_idx = _alloc_out_index() if collides else _claim_out_index(idx)
                                        _bind_item_id(iid_str, m_out_idx)
                                        if m_out_idx not in message_text_streamed and not saw_unindexed_text_delta:
                                            for cpart in item.get("content") or ():
                                                if isinstance(cpart, dict) and cpart.get("type") == "output_text":
                                                    tval = cpart.get("text", "")
                                                    if isinstance(tval, str) and tval:
                                                        message_text_streamed.add(m_out_idx)
                                                        semantic = _add_semantic(semantic, tval, semantic_limit)
                                                        text += tval
                                                        if blocks and blocks[-1]["type"] == "text":
                                                            bpos = len(blocks) - 1
                                                            blocks[bpos]["text"] += tval
                                                        else:
                                                            bpos = len(blocks)
                                                            blocks.append({"type": "text", "text": tval})
                                                        yield {
                                                            "type": "delta",
                                                            "kind": "text",
                                                            "blockIndex": bpos,
                                                            "text": tval,
                                                        }

                            if resp_obj.get("usage") is not None:
                                if not isinstance(resp_obj["usage"], dict):
                                    raise ModelError("invalid-usage")
                                u_block = _responses_usage(resp_obj["usage"])
                                tally, confirmed = _fold_usage(tally, u_block, True)
                                final_usage = tally["usage"]
                                final_fields = confirmed
                                yield {"type": "usage", "usage": final_usage, "finalFields": confirmed}

                            if ev_type == "response.incomplete" or resp_obj.get("status") == "incomplete":
                                inc = resp_obj.get("incomplete_details")
                                inc_reason = inc.get("reason") if isinstance(inc, dict) else None
                                if inc_reason not in ("max_output_tokens", None):
                                    raise ModelError("unsupported-finish-reason")
                                finish = "length"
                            else:
                                finish = "tools" if calls else "stop"
                            terminal_seen = True

                try:
                    tail = decoder.decode(b"", final=True)
                except UnicodeDecodeError:
                    raise transport_error("stream-read-exception", started, {"bytes": total}) from None
                buffer += tail
                buffer_bytes += len(tail.encode("utf-8"))
                if buffer_bytes > _FRAME_LIMIT:
                    raise ModelError("model-stream-too-large")
                if not terminal_seen or finish is None or buffer.strip():
                    raise ModelError(
                        "incomplete-stream",
                        True,
                        details=incomplete_stream_details(started, total),
                    )

                if payload.get("toolChoice") == "none" and calls:
                    raise _invalid_stream()

                completed_calls: list[dict[str, str]] = []
                if finish != "length":
                    seen_ids: set[str] = set()
                    for idx in sorted(calls):
                        c = calls[idx]
                        cid, cname, cargs = c["id"], c["name"], c["arguments"]
                        if not cid or not cname or cid in seen_ids:
                            raise _invalid_stream()
                        seen_ids.add(cid)
                        completed_calls.append({"id": cid, "name": cname, "arguments": cargs or "{}"})
                    if completed_calls:
                        finish = "tools"

                for state in reasoning_by_out.values():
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
                    blocks[bpos] = rblock

                # Drop empty reasoning blocks that carry no text, encryptedContent, or reasoningSummary
                clean_blocks = [
                    b for b in blocks
                    if b["type"] != "reasoning"
                    or b["text"]
                    or b.get("encryptedContent")
                    or b.get("reasoningSummary")
                ]
                result_ev: dict[str, Any] = {
                    "type": "result",
                    "text": text,
                    "blocks": clean_blocks,
                    "stop": finish,
                }
                if completed_calls:
                    result_ev["toolCalls"] = completed_calls
                if final_usage is not None:
                    result_ev["usage"] = final_usage
                    result_ev["finalFields"] = final_fields
                yield result_ev
        except asyncio.CancelledError:
            raise
        except ModelError:
            raise
        except Exception:
            if phase == "send":
                raise transport_error("send-exception", started) from None
            extra = None if stream_bytes is None else {"bytes": stream_bytes}
            raise transport_error("stream-read-exception", started, extra) from None
