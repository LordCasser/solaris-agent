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

from ..errors import ModelError
from .chat_completions import (
    _FRAME_LIMIT,
    _UNBOUND,
    _add_semantic,
    _fold_usage,
    _from_error_object,
    _invalid_stream,
    _non_sse_error,
    _read_non_sse_body,
    _response_error,
    _stream_error,
    _stream_limits,
    _unique_wire_entry,
    _usage_tally,
)
from .transport_diagnostics import emit_transport_diagnostic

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
        return out
    return [{"type": "input_text", "text": message.get("content", "")}]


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
    system_parts: list[str] = []
    items: list[dict[str, Any]] = []

    for message in payload["messages"]:
        role = message["role"]
        if role == "system":
            content = message.get("content", "")
            if content:
                system_parts.append(content)
            continue

        if role == "user":
            items.append({
                "type": "message",
                "role": "user",
                "content": _encode_user_parts(message),
            })
            continue

        if role == "assistant":
            blocks = message.get("blocks") or []
            emitted_text = False
            is_synthetic = message.get("synthetic") is True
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
                    # Stateless store=false: ONLY replay same-origin reasoning items carrying encryptedContent!
                    enc = block.get("encryptedContent") if origin_ok else None
                    if isinstance(enc, str) and enc:
                        summary = (
                            [{"type": "summary_text", "text": block["text"]}]
                            if block.get("text")
                            else []
                        )
                        items.append({
                            "type": "reasoning",
                            "summary": summary,
                            "encrypted_content": enc,
                        })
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
            for call in message.get("toolCalls") or ():
                items.append({
                    "type": "function_call",
                    "call_id": call["id"],
                    "name": call["name"],
                    "arguments": call["arguments"],
                })
            continue

        if role == "tool":
            items.append({
                "type": "function_call_output",
                "call_id": message["callId"],
                "output": _encode_tool_output(message),
            })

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
    if effort is not None:
        result["reasoning"] = {"effort": effort, "summary": "auto"}
        if effort != "none":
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

    def __init__(self) -> None:
        self._session = None
        self._closing = None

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

        target_model_key = (
            f"{provider['id']}/{entry['id']}"
            if isinstance(provider.get("id"), str) and isinstance(entry, dict) and isinstance(entry.get("id"), str)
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
            if self._session is None:
                self._session = aiohttp.ClientSession(
                    connector=aiohttp.TCPConnector(limit=0),
                    timeout=aiohttp.ClientTimeout(total=None),
                    cookie_jar=aiohttp.DummyCookieJar(),
                )
            async with self._session.post(
                url,
                data=encoded_body.encode("utf-8"),
                headers=headers,
                allow_redirects=False,
            ) as response:
                phase = "response"
                if response.status < 200 or response.status >= 300:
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
                    if isinstance(err_obj, dict):
                        failure = _from_error_object(response.status, err_obj, started, 0)
                    else:
                        failure = _response_error(response.status, code if isinstance(code, str) else None)
                    if failure.code == "transport":
                        emit_transport_diagnostic("http-response-5xx", started, {"status": response.status})
                    raise failure

                if "text/event-stream" not in response.headers.get("content-type", ""):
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
                # output_index -> block index in `blocks`
                reasoning_block_by_out: dict[int, int] = {}
                message_text_streamed: set[int] = set()
                # output_index -> tool call dict
                calls: dict[int, dict[str, Any]] = {}
                item_id_to_out: dict[str, int] = {}

                finish: str | None = None
                terminal_seen = False
                final_usage: dict[str, int] | None = None
                final_fields: list[str] = []
                tally = _usage_tally()

                def _resolve_out_index(raw_ev: dict[str, Any]) -> int:
                    oidx = raw_ev.get("output_index")
                    if type(oidx) is int and 0 <= oidx < 128:
                        return oidx
                    iid = raw_ev.get("item_id")
                    if isinstance(iid, str) and iid in item_id_to_out:
                        return item_id_to_out[iid]
                    return 0

                def _ensure_reasoning_block(out_idx: int) -> int:
                    if out_idx in reasoning_block_by_out:
                        return reasoning_block_by_out[out_idx]
                    pos = len(blocks)
                    blocks.append({"type": "reasoning", "text": ""})
                    reasoning_block_by_out[out_idx] = pos
                    return pos

                async for chunk in response.content.iter_chunked(8192):
                    total += len(chunk)
                    stream_bytes = total
                    if total > stream_limit:
                        raise ModelError("model-stream-too-large")
                    try:
                        decoded = decoder.decode(chunk, final=False)
                    except UnicodeDecodeError:
                        emit_transport_diagnostic("stream-read-exception", started, {"bytes": total})
                        raise ModelError("transport", True) from None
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
                            out_idx = _resolve_out_index(raw)
                            item = raw.get("item")
                            if not isinstance(item, dict):
                                raise _invalid_stream()
                            iid = item.get("id")
                            if isinstance(iid, str) and iid:
                                item_id_to_out[iid] = out_idx
                            itype = item.get("type")
                            if itype == "function_call":
                                if len(calls) >= 64 and out_idx not in calls:
                                    raise _invalid_stream()
                                calls[out_idx] = {
                                    "id": str(item.get("call_id") or item.get("id") or ""),
                                    "name": str(item.get("name") or ""),
                                    "arguments": str(item.get("arguments") or ""),
                                    "saw_delta": False,
                                }
                            elif itype == "reasoning":
                                enc = item.get("encrypted_content")
                                bpos = _ensure_reasoning_block(out_idx)
                                if isinstance(enc, str) and enc:
                                    blocks[bpos]["encryptedContent"] = enc
                            continue

                        if ev_type == "response.output_text.delta":
                            delta_str = raw.get("delta")
                            if not isinstance(delta_str, str):
                                raise _invalid_stream()
                            out_idx = _resolve_out_index(raw)
                            message_text_streamed.add(out_idx)
                            semantic = _add_semantic(semantic, delta_str, semantic_limit)
                            text += delta_str
                            if delta_str:
                                if blocks and blocks[-1]["type"] == "text":
                                    bpos = len(blocks) - 1
                                    blocks[bpos]["text"] += delta_str
                                else:
                                    bpos = len(blocks)
                                    blocks.append({"type": "text", "text": delta_str})
                                yield {"type": "delta", "kind": "text", "blockIndex": bpos, "text": delta_str}
                            continue

                        if ev_type in ("response.reasoning_summary_text.delta", "response.reasoning_text.delta"):
                            delta_str = raw.get("delta")
                            if not isinstance(delta_str, str):
                                raise _invalid_stream()
                            out_idx = _resolve_out_index(raw)
                            semantic = _add_semantic(semantic, delta_str, semantic_limit)
                            if delta_str:
                                bpos = _ensure_reasoning_block(out_idx)
                                blocks[bpos]["text"] += delta_str
                                yield {"type": "delta", "kind": "reasoning", "blockIndex": bpos, "text": delta_str}
                            continue

                        if ev_type == "response.function_call_arguments.delta":
                            delta_str = raw.get("delta")
                            if not isinstance(delta_str, str):
                                raise _invalid_stream()
                            out_idx = _resolve_out_index(raw)
                            semantic = _add_semantic(semantic, delta_str, semantic_limit)
                            slot = calls.setdefault(
                                out_idx,
                                {"id": "", "name": "", "arguments": "", "saw_delta": False},
                            )
                            slot["arguments"] += delta_str
                            slot["saw_delta"] = True
                            continue

                        if ev_type == "response.output_item.done":
                            out_idx = _resolve_out_index(raw)
                            item = raw.get("item")
                            if not isinstance(item, dict):
                                raise _invalid_stream()
                            itype = item.get("type")
                            if itype == "reasoning":
                                summary_list = item.get("summary")
                                summary_text = ""
                                if isinstance(summary_list, list):
                                    summary_text = "".join(
                                        s.get("text", "")
                                        for s in summary_list
                                        if isinstance(s, dict) and isinstance(s.get("text"), str)
                                    )
                                enc = item.get("encrypted_content")
                                if summary_text or (isinstance(enc, str) and enc) or out_idx in reasoning_block_by_out:
                                    bpos = _ensure_reasoning_block(out_idx)
                                    if not blocks[bpos]["text"] and summary_text:
                                        semantic = _add_semantic(semantic, summary_text, semantic_limit)
                                        blocks[bpos]["text"] = summary_text
                                    if isinstance(enc, str) and enc:
                                        blocks[bpos]["encryptedContent"] = enc
                            elif itype == "function_call":
                                slot = calls.setdefault(
                                    out_idx,
                                    {"id": "", "name": "", "arguments": "", "saw_delta": False},
                                )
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
                                if out_idx not in message_text_streamed:
                                    for cpart in item.get("content") or ():
                                        if isinstance(cpart, dict) and cpart.get("type") == "output_text":
                                            tval = cpart.get("text", "")
                                            if isinstance(tval, str) and tval:
                                                semantic = _add_semantic(semantic, tval, semantic_limit)
                                                text += tval
                                                if blocks and blocks[-1]["type"] == "text":
                                                    blocks[-1]["text"] += tval
                                                else:
                                                    blocks.append({"type": "text", "text": tval})
                            continue

                        if ev_type in ("response.completed", "response.incomplete"):
                            resp_obj = raw.get("response")
                            if not isinstance(resp_obj, dict):
                                raise _invalid_stream()
                            # Reconcile any output items present only in final response.output
                            out_items = resp_obj.get("output")
                            if isinstance(out_items, list):
                                for idx, item in enumerate(out_items):
                                    if not isinstance(item, dict):
                                        continue
                                    itype = item.get("type")
                                    if itype == "reasoning":
                                        enc = item.get("encrypted_content")
                                        if isinstance(enc, str) and enc:
                                            bpos = _ensure_reasoning_block(idx)
                                            blocks[bpos]["encryptedContent"] = enc
                                    elif itype == "function_call" and idx not in calls:
                                        args_s = str(item.get("arguments") or "{}")
                                        semantic = _add_semantic(semantic, args_s, semantic_limit)
                                        calls[idx] = {
                                            "id": str(item.get("call_id") or item.get("id") or ""),
                                            "name": str(item.get("name") or ""),
                                            "arguments": args_s,
                                            "saw_delta": True,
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
                    emit_transport_diagnostic("stream-read-exception", started, {"bytes": total})
                    raise ModelError("transport", True) from None
                buffer += tail
                buffer_bytes += len(tail.encode("utf-8"))
                if buffer_bytes > _FRAME_LIMIT:
                    raise ModelError("model-stream-too-large")
                if not terminal_seen or finish is None or buffer.strip():
                    raise ModelError("incomplete-stream", True)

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
                    if payload.get("toolChoice") == "none" and completed_calls:
                        raise _invalid_stream()
                    if completed_calls:
                        finish = "tools"

                # Drop empty reasoning blocks that carry neither text nor encryptedContent
                clean_blocks = [
                    b for b in blocks
                    if b["type"] != "reasoning" or b["text"] or b.get("encryptedContent")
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
                emit_transport_diagnostic("send-exception", started)
            else:
                extra = None if stream_bytes is None else {"bytes": stream_bytes}
                emit_transport_diagnostic("stream-read-exception", started, extra)
            raise ModelError("transport", True) from None
