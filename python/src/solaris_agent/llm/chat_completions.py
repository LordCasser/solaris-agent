"""OpenAI-compatible Chat Completions streaming protocol.

Copied from the archived python_old implementation (src/solaris_agent/llm.py)
with only the ModelError import path adapted; the stream parser is verified
code and is intentionally not restyled. Real calls need aiohttp installed.
"""

import codecs
import asyncio
import json
import math
import re
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import urljoin

from ..errors import ModelError


def _wire_input(payload: dict[str, Any]) -> dict[str, Any]:
    messages = []
    for message in payload["messages"]:
        role = message["role"]
        reasoning = "".join(block["text"] for block in message.get("blocks", [])
                            if block.get("type") == "reasoning")
        reasoning_field = {"reasoning_content": reasoning} if role == "assistant" and reasoning else {}
        if role == "tool":
            messages.append({"role": "tool", "tool_call_id": message["callId"], "content": message["content"]})
        elif role == "assistant" and message.get("toolCalls"):
            messages.append({
                "role": "assistant", "content": message["content"], **reasoning_field,
                "tool_calls": [{"id": call["id"], "type": "function", "function": {"name": call["name"], "arguments": call["arguments"]}} for call in message["toolCalls"]],
            })
        else:
            messages.append({"role": role, "content": message["content"], **reasoning_field})
    result: dict[str, Any] = {"messages": messages}
    if payload.get("tools") is not None:
        result["tools"] = [{"type": "function", "function": {"name": tool["name"], "description": tool["description"], "parameters": tool["parameters"]}} for tool in payload["tools"]]
    return result


def estimate_input_tokens(payload: dict[str, Any]) -> int:
    wire = json.dumps(_wire_input(payload), ensure_ascii=False, separators=(",", ":"))
    return math.ceil(len(wire.encode("utf-8")) / 3)


def _usage(raw: dict[str, Any]) -> dict[str, int]:
    value: dict[str, Any] = {}
    if "prompt_tokens" in raw:
        value["input"] = raw["prompt_tokens"]
    if "completion_tokens" in raw:
        value["output"] = raw["completion_tokens"]
    prompt_details = raw.get("prompt_tokens_details")
    completion_details = raw.get("completion_tokens_details")
    if isinstance(prompt_details, dict) and "cached_tokens" in prompt_details:
        value["cacheRead"] = prompt_details["cached_tokens"]
    if isinstance(prompt_details, dict) and "cache_write_tokens" in prompt_details:
        value["cacheWrite"] = prompt_details["cache_write_tokens"]
    if isinstance(completion_details, dict) and "reasoning_tokens" in completion_details:
        value["reasoning"] = completion_details["reasoning_tokens"]
    for key, number in list(value.items()):
        if isinstance(number, bool) or not isinstance(number, (int, float)) or number < 0 or number > 9007199254740991 or not math.isfinite(number) or number != math.floor(number):
            raise ModelError("invalid-usage")
        value[key] = int(number)
    return value


_USAGE_FIELDS = ("input", "output", "cacheRead", "cacheWrite", "reasoning")

def _usage_tally() -> dict:
    """One attempt's usage so far: the cumulative snapshot and its confirmations."""
    return {"usage": {}, "final": set()}


def _fold_usage(previous: dict, block: dict, confirming: bool) -> tuple[dict, list]:
    """Fold one wire usage block into the attempt tally.

    The cumulative snapshot updates per field (omitted fields keep their last
    observation) and the confirmation set grows only with fields the protocol's
    final usage block actually reports. The wire transcribes what the protocol
    reports; no cross-event rejection lives here.
    """
    values = {**previous["usage"], **block}
    # Only a block that carries a metric can confirm it, and only the block the
    # protocol reports as the attempt's final usage confirms anything at all.
    final_fields = ([field for field in _USAGE_FIELDS if field in block]
                    if confirming else [])
    final = previous["final"] | set(final_fields)
    return {"usage": values, "final": final}, final_fields


def _response_error(status: int, code: str | None = None) -> ModelError:
    if code in ("context_length_exceeded", "context_overflow"):
        return ModelError("context-overflow")
    if status in (401, 403):
        return ModelError("model-auth")
    if status == 429:
        return ModelError("rate-limit", True)
    if status >= 500:
        return ModelError("transport", True)
    return ModelError("invalid-request")


def _invalid_stream() -> ModelError:
    return ModelError("invalid-stream")


_MIB = 1024 * 1024
_SEMANTIC_FLOOR = _MIB
_SEMANTIC_CAP = 8 * _MIB
_TRANSPORT_FLOOR = 4 * _MIB
_TRANSPORT_CAP = 64 * _MIB
# One SSE frame stays small even when the whole stream is allowed to grow.
_FRAME_LIMIT = _MIB


def _declared_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _model_for(provider: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any] | None:
    """The model entry whose wire name is the one this request sends."""
    wire = payload.get("model")
    models = provider.get("models")
    if not isinstance(models, list):
        return None
    for model in models:
        if not isinstance(model, dict):
            continue
        name = model.get("wireModelId")
        if not isinstance(name, str) or not name:
            name = model.get("id")
        if name == wire:
            return model
    return None


def _stream_limits(provider: dict[str, Any], payload: dict[str, Any]) -> tuple[int, int]:
    """Semantic ceiling and transport ceiling for one request.

    Semantic bytes are ``min(maxOutputTokens, contextTokens) * 4``, clamped
    to 1–8 MiB, from the model entry the wire name selects. Transport bytes
    are ``max(4 MiB, semantic * 8)``, clamped to 64 MiB, unless that entry
    declares ``streamByteLimit`` — which replaces only the transport ceiling.
    A request with no matching entry falls back to the payload output cap,
    then to the floors, so a direct call still has both bounds.
    """
    model = _model_for(provider, payload) or {}
    max_output = model.get("maxOutputTokens")
    if not _declared_int(max_output):
        max_output = payload.get("maxOutputTokens")
    context = model.get("contextTokens")
    if _declared_int(max_output) and _declared_int(context):
        tokens = min(max_output, context)
    elif _declared_int(max_output):
        tokens = max_output
    elif _declared_int(context):
        tokens = context
    else:
        tokens = 0
    semantic = min(_SEMANTIC_CAP, max(_SEMANTIC_FLOOR, tokens * 4))
    override = model.get("streamByteLimit")
    if _declared_int(override):
        transport = override
    else:
        transport = min(_TRANSPORT_CAP, max(_TRANSPORT_FLOOR, semantic * 8))
    return semantic, transport


def _add_semantic(total: int, value: str, limit: int) -> int:
    """Count UTF-8 bytes of text that will enter the response, or refuse it."""
    total += len(value.encode("utf-8"))
    if total > limit:
        raise ModelError("model-output-too-large")
    return total


def _append_tool_deltas(delta: Any, calls: dict[int, dict[str, str]]) -> list[str]:
    if not isinstance(delta, list):
        raise _invalid_stream()
    arguments: list[str] = []
    for item in delta:
        if not isinstance(item, dict):
            raise _invalid_stream()
        index = item.get("index")
        if isinstance(index, bool) or not isinstance(index, (int, float)) or not math.isfinite(index) or index != math.floor(index) or index < 0 or index >= 64:
            raise _invalid_stream()
        index = int(index)
        if index not in calls and len(calls) >= 64:
            raise _invalid_stream()
        call = calls.setdefault(index, {"id": "", "name": "", "arguments": ""})
        if "id" in item:
            if not isinstance(item["id"], str):
                raise _invalid_stream()
            call["id"] += item["id"]
        if "type" in item and item["type"] != "function":
            raise _invalid_stream()
        if "function" in item:
            function = item["function"]
            if not isinstance(function, dict):
                raise _invalid_stream()
            for key in ("name", "arguments"):
                if key in function:
                    if not isinstance(function[key], str):
                        raise _invalid_stream()
                    if key == "arguments":
                        arguments.append(function[key])
                    call[key] += function[key]
    return arguments


def _complete_tool_calls(calls: dict[int, dict[str, str]]) -> list[dict[str, str]]:
    complete = [calls[index] for index in sorted(calls)]
    ids: set[str] = set()
    for call in complete:
        if not call["id"] or not call["name"] or call["id"] in ids:
            raise _invalid_stream()
        ids.add(call["id"])
    return complete


class ChatCompletions:
    def __init__(self):
        self._session = None
        self._closing = None

    async def close(self):
        if self._closing is None:
            self._closing = asyncio.create_task(self._close())
        await asyncio.shield(self._closing)

    async def _close(self):
        if self._session is not None:
            await self._session.close()

    async def stream(self, request: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        import aiohttp

        if self._closing is not None:
            raise ModelError("protocol-closed")
        provider, payload, secret = request["provider"], request["payload"], request["secret"]
        url = urljoin(provider["baseUrl"].rstrip("/") + "/", "chat/completions")
        headers = {"content-type": "application/json", "accept": "text/event-stream"}
        if provider["auth"]["scheme"] == "bearer":
            headers["authorization"] = f"Bearer {secret}"
        else:
            headers["x-api-key"] = secret
        body = {"model": payload["model"], **_wire_input(payload), "stream": True,
                "stream_options": {"include_usage": True},
                (provider.get("outputLimitField") or "max_completion_tokens"): payload["maxOutputTokens"]}
        try:
            encoded_body = json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        except (TypeError, ValueError):
            raise ModelError("invalid-request") from None

        try:
            if self._session is None:
                self._session = aiohttp.ClientSession(
                    connector=aiohttp.TCPConnector(limit=0),
                    timeout=aiohttp.ClientTimeout(total=None), cookie_jar=aiohttp.DummyCookieJar())
            async with self._session.post(url, data=encoded_body.encode("utf-8"), headers=headers, allow_redirects=False) as response:
                if response.status < 200 or response.status >= 300:
                    code = None
                    try:
                        sample = await response.content.read(8193)
                        if len(sample) <= 8192:
                            code = json.loads(sample.decode("utf-8")).get("error", {}).get("code")
                    except Exception:
                        pass
                    raise _response_error(response.status, code if isinstance(code, str) else None)
                if "text/event-stream" not in response.headers.get("content-type", ""):
                    raise ModelError("invalid-stream")

                decoder = codecs.getincrementaldecoder("utf-8")("strict")
                buffer = ""
                buffer_bytes = 0
                # Raw stream bytes and decoded response text are separate ceilings.
                total = 0
                semantic = 0
                semantic_limit, stream_limit = _stream_limits(provider, payload)
                text = ""
                blocks = []
                finish = None
                done = False
                saw_legacy_function_call = False
                calls: dict[int, dict[str, str]] = {}
                final_usage = None
                final_fields = []
                tally = _usage_tally()

                async for chunk in response.content.iter_chunked(8192):
                    total += len(chunk)
                    if total > stream_limit:
                        raise ModelError("model-stream-too-large")
                    try:
                        decoded = decoder.decode(chunk, final=False)
                    except UnicodeDecodeError:
                        raise ModelError("transport", True) from None
                    buffer += decoded
                    buffer_bytes += len(decoded.encode("utf-8"))
                    while True:
                        match = re.search(r"\r?\n\r?\n", buffer)
                        if match is None:
                            if buffer_bytes > _FRAME_LIMIT:
                                raise ModelError("model-stream-too-large")
                            break
                        frame = buffer[:match.start()]
                        separator = buffer[match.start():match.end()]
                        buffer = buffer[match.end():]
                        frame_bytes = len(frame.encode("utf-8"))
                        buffer_bytes -= frame_bytes + len(separator.encode("utf-8"))
                        if frame_bytes > _FRAME_LIMIT:
                            raise ModelError("model-stream-too-large")
                        lines = [line[5:].removeprefix(" ") for line in re.split(r"\r?\n", frame) if line.startswith("data:")]
                        if not lines:
                            continue
                        encoded = "\n".join(lines)
                        if done:
                            raise _invalid_stream()
                        if encoded == "[DONE]":
                            done = True
                            continue
                        try:
                            raw = json.loads(encoded)
                        except (json.JSONDecodeError, ValueError):
                            raise _invalid_stream() from None
                        if not isinstance(raw, dict):
                            raise _invalid_stream()
                        if "error" in raw and raw["error"] is not None and raw["error"] is not False and raw["error"] != 0 and raw["error"] != "":
                            raise ModelError("model-error")
                        choices = raw.get("choices")
                        if not isinstance(choices, list):
                            raise _invalid_stream()
                        if raw.get("usage") is not None:
                            if not isinstance(raw["usage"], dict):
                                raise ModelError("invalid-usage")
                            block = _usage(raw["usage"])
                            confirming = not choices
                            tally, confirmed = _fold_usage(tally, block, confirming)
                            final_usage = block
                            final_fields = confirmed
                            yield {"type": "usage", "usage": block, "finalFields": confirmed}
                        for choice in choices:
                            choice_index = choice.get("index") if isinstance(choice, dict) else None
                            if not isinstance(choice, dict) or isinstance(choice_index, bool) or not isinstance(choice_index, (int, float)) or choice_index != 0 or finish is not None:
                                raise _invalid_stream()
                            delta = choice.get("delta")
                            if delta is not None and not isinstance(delta, dict):
                                raise _invalid_stream()
                            delta = delta or {}
                            if "tool_calls" in delta:
                                for fragment in _append_tool_deltas(delta["tool_calls"], calls):
                                    semantic = _add_semantic(semantic, fragment, semantic_limit)
                            if "function_call" in delta:
                                if not isinstance(delta["function_call"], dict):
                                    raise _invalid_stream()
                                saw_legacy_function_call = True
                            content = delta.get("content")
                            if content is not None:
                                if not isinstance(content, str):
                                    raise _invalid_stream()
                                semantic = _add_semantic(semantic, content, semantic_limit)
                                text += content
                                if content:
                                    block_index = len(blocks)-1 if blocks and blocks[-1]["type"] == "text" else len(blocks)
                                    if block_index == len(blocks):
                                        blocks.append({"type": "text", "text": content})
                                    else:
                                        blocks[block_index]["text"] += content
                                    yield {"type": "delta", "kind": "text", "blockIndex": block_index, "text": content}
                            reasoning = delta.get("reasoning_content")
                            if reasoning is not None:
                                if not isinstance(reasoning, str):
                                    raise _invalid_stream()
                                semantic = _add_semantic(semantic, reasoning, semantic_limit)
                                if reasoning:
                                    block_index = len(blocks)-1 if blocks and blocks[-1]["type"] == "reasoning" else len(blocks)
                                    if block_index == len(blocks):
                                        blocks.append({"type": "reasoning", "text": reasoning})
                                    else:
                                        blocks[block_index]["text"] += reasoning
                                    yield {"type": "delta", "kind": "reasoning", "blockIndex": block_index, "text": reasoning}
                            reason = choice.get("finish_reason")
                            if reason is not None:
                                if reason not in ("stop", "tool_calls", "function_call", "length"):
                                    raise ModelError("unsupported-finish-reason")
                                finish = "length" if reason == "length" else "stop" if reason == "stop" else "tools"
                try:
                    tail = decoder.decode(b"", final=True)
                except UnicodeDecodeError:
                    raise ModelError("transport", True) from None
                buffer += tail
                buffer_bytes += len(tail.encode("utf-8"))
                if buffer_bytes > _FRAME_LIMIT:
                    raise ModelError("model-stream-too-large")
                # The upstream parser only dispatches complete frames; any tail is incomplete.
                if not done or not finish or buffer.strip():
                    raise ModelError("incomplete-stream", True)
                if saw_legacy_function_call and finish != "length":
                    raise _invalid_stream()
                completed = [] if finish == "length" else _complete_tool_calls(calls)
                result = {"type": "result", "text": text, "blocks": blocks,
                          "stop": finish}
                if completed:
                    result["toolCalls"] = completed
                if final_usage is not None:
                    result["usage"] = final_usage
                    result["finalFields"] = final_fields
                yield result
        except asyncio.CancelledError:
            raise
        except ModelError:
            raise
        except Exception:
            raise ModelError("transport", True) from None
