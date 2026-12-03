"""OpenAI-compatible Chat Completions streaming protocol.

The stream parser comes from the archived python_old implementation and is
intentionally not restyled. A 2xx response that is not ``text/event-stream``
is classified from a bounded JSON error body. Real calls need aiohttp,
which is an optional extra rather than a package dependency. A missing
import fails as ``unsupported-capability`` with a fixed install hint.
"""

import base64
import codecs
import asyncio
import hashlib
import json
import math
import re
import time
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import urlencode, urljoin, urlsplit

from ..definitions.provider import (
    resolve_effective_provider,
    strip_model_transport_overrides,
)
from ..errors import ModelError, ServiceError
from ..records.media import estimate_image_tokens, image_ref_prefix
from .proxy import ProxyConfig, apply_proxy_request_options, normalize_proxy_config
from .transport_diagnostics import (
    SAFE_DIAGNOSTIC_TOKEN_RE,
    incomplete_stream_details,
    parse_retry_after_ms,
    transport_error,
)

# Persisted as-is by ``public_diagnostics``. The wording is fixed so a
# missing import cannot carry provider text or session material.
_AIOHTTP_DETAILS = {
    "capability": "chat-completions",
    "install": 'pip install "solaris-agent[aiohttp]"',
}


def _encode_chat_completions_tool_content(message: dict[str, Any]) -> str:
    """Render ``role: 'tool'`` content in-place without ever fabricating ``role: 'user'``."""
    base_content = message.get("content", "")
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


def _wire_input(payload: dict[str, Any]) -> dict[str, Any]:
    messages: list[dict[str, Any]] = []
    for message in payload["messages"]:
        role = message["role"]
        reasoning = "".join(block["text"] for block in message.get("blocks", [])
                            if block.get("type") == "reasoning")
        if role == "assistant" and reasoning:
            reasoning_field: dict[str, Any] = {"reasoning_content": reasoning}
        elif role == "assistant" and message.get("synthetic") is True and message.get("toolCalls"):
            # Reasoning models (e.g. DeepSeek Reasoner) require reasoning_content on tool_calls assistants.
            reasoning_field = {"reasoning_content": ""}
        else:
            reasoning_field = {}
        if role == "tool":
            messages.append({
                "role": "tool",
                "tool_call_id": message["callId"],
                "content": _encode_chat_completions_tool_content(message),
            })
        elif role == "assistant" and message.get("toolCalls"):
            messages.append({
                "role": "assistant", "content": message["content"], **reasoning_field,
                "tool_calls": [{"id": call["id"], "type": "function", "function": {"name": call["name"], "arguments": call["arguments"]}} for call in message["toolCalls"]],
            })
        elif role == "user" and any(
            isinstance(p, dict) and p.get("type") == "image" and isinstance(p.get("data"), str)
            for p in (message.get("parts") or ())
        ):
            user_blocks: list[dict[str, Any]] = []
            for p in message["parts"]:
                if p.get("type") == "text":
                    user_blocks.append({"type": "text", "text": p.get("text", "")})
                elif p.get("type") == "image" and isinstance(p.get("data"), str):
                    user_blocks.append({
                        "type": "image_url",
                        "image_url": {"url": f"data:{p['mediaType']};base64,{p['data']}"},
                    })
            messages.append({"role": "user", "content": user_blocks})
        else:
            messages.append({"role": role, "content": message["content"], **reasoning_field})
    result: dict[str, Any] = {"messages": messages}
    tools = payload.get("tools")
    if tools is not None:
        result["tools"] = [{"type": "function", "function": {"name": tool["name"], "description": tool["description"], "parameters": tool["parameters"]}} for tool in tools]
        if payload.get("toolChoice") is not None and len(tools) > 0:
            result["tool_choice"] = payload["toolChoice"]
    if payload.get("responseFormat") is not None:
        result["response_format"] = payload["responseFormat"]
    if payload.get("reasoningEffort") is not None:
        result["reasoning_effort"] = payload["reasoningEffort"]
    return result


def estimate_input_tokens(payload: dict[str, Any]) -> int:
    has_parts = any(isinstance(m, dict) and m.get("parts") for m in payload.get("messages", ()))
    if not has_parts:
        wire = json.dumps(_wire_input(payload), ensure_ascii=False, separators=(",", ":"))
        return math.ceil(len(wire.encode("utf-8")) / 3)

    image_tokens = 0
    stripped_messages: list[dict[str, Any]] = []
    for m in payload["messages"]:
        parts = m.get("parts")
        if not parts:
            stripped_messages.append(m)
            continue
        for p in parts:
            if isinstance(p, dict) and p.get("type") == "image":
                image_tokens += estimate_image_tokens(p)
        stripped_messages.append({k: v for k, v in m.items() if k != "parts"})

    stripped_payload = {**payload, "messages": stripped_messages}
    wire = json.dumps(_wire_input(stripped_payload), ensure_ascii=False, separators=(",", ":"))
    return math.ceil(len(wire.encode("utf-8")) / 3) + image_tokens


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


_CONTEXT_OVERFLOW_CODES = frozenset((
    "context_length_exceeded",
    "context_overflow",
    "model_context_window_exceeded",
))


def _response_error(status: int, code: str | None = None) -> ModelError:
    if code in _CONTEXT_OVERFLOW_CODES:
        return ModelError("context-overflow")
    if status in (401, 403):
        return ModelError("model-auth")
    if status == 429:
        return ModelError("rate-limit", True)
    if status >= 500:
        return ModelError("transport", True)
    return ModelError("invalid-request")


def _non_2xx_error(
    status: int,
    err_obj: dict[str, Any] | None,
    code: str | None,
    started: float,
    parsed_retry_after: int | None,
) -> ModelError:
    """Classify a real non-2xx HTTP response once with bounded diagnostics and ``Retry-After``."""
    # Direct forward proxy 407 is always non-retryable invalid-request with zero details.
    if status == 407:
        return ModelError("invalid-request")
    candidates: list[Any] = [code]
    if isinstance(err_obj, dict):
        candidates.extend((err_obj.get("code"), err_obj.get("type")))
    for cand in candidates:
        if isinstance(cand, str) and cand in _CONTEXT_OVERFLOW_CODES:
            # Context-overflow override MUST attach neither retryAfterMs nor details.transport.
            return ModelError("context-overflow")
    if status in (401, 403):
        return ModelError("model-auth")
    if status == 429:
        details: dict[str, Any] = {"status": 429}
        ra = 0
        if parsed_retry_after is not None:
            ra = parsed_retry_after
            details["retryAfterMs"] = parsed_retry_after
        return ModelError("rate-limit", True, ra, details=details)
    if status >= 500:
        ra = parsed_retry_after if (status == 503 and parsed_retry_after is not None) else 0
        return transport_error("http-response-5xx", started, {"status": status}, retry_after_ms=ra)
    return ModelError("invalid-request")


def _is_sse_content_type(raw_header: str) -> bool:
    """Check strict Content-Type MIME essence (before optional ';params') is ``text/event-stream``."""
    return raw_header.split(";", 1)[0].strip().lower() == "text/event-stream"


# A 2xx non-SSE body is classified from at most this many bytes. One extra
# byte is read only to notice truncation; it is not decoded or retained.
_NON_SSE_LIMIT = 64 * 1024


async def _read_non_sse_body(stream: Any) -> tuple[bytes, bool, int]:
    """Read a 2xx non-SSE body up to the bound, accumulating across reads.

    `stream` is the aiohttp response content reader. Its `read(n)` returns
    whatever has arrived rather than `n` bytes, so a body split across packets
    only becomes one body when the reads add up. Reading stops at the bound:
    beyond the first 64KiB only one probe byte is read to notice truncation,
    that byte is dropped, and a tail past the bound is never drained.
    """
    sample = bytearray()
    while len(sample) <= _NON_SSE_LIMIT:
        chunk = await stream.read(_NON_SSE_LIMIT + 1 - len(sample))
        if not chunk:
            break
        sample += chunk
    # Bytes the protocol actually read, including the probe it is about to drop.
    nbytes = len(sample)
    truncated = nbytes > _NON_SSE_LIMIT
    # The probe byte has done its job; only the first 64KiB can be decoded.
    del sample[_NON_SSE_LIMIT:]
    return bytes(sample), truncated, nbytes


# Wire `error.code` / `error.type` tokens, in the same order `_response_error`
# consults a context code, then 401/403, then 429, then >=500. Concurrency
# conflicts share the 429 bucket: they are retryable capacity failures.
# The same table classifies a bounded non-SSE error body and one stream error
# frame, so a token means one thing in both places.
_TOKEN_CLASSES = (
    (frozenset(("context_length_exceeded", "context_overflow", "model_context_window_exceeded")), "context-overflow", False),
    (frozenset((
        "authentication_error", "permission_error", "invalid_api_key",
        "invalid_authentication", "permission_denied", "access_denied",
    )), "model-auth", False),
    (frozenset((
        "rate_limit_exceeded", "rate_limit_error", "rate_limit",
        "too_many_requests", "insufficient_quota",
        "concurrency_limit", "concurrency_limit_exceeded", "concurrency_exceeded",
        "too_many_concurrent_requests", "concurrent_requests",
        "request_concurrency_exceeded",
    )), "rate-limit", True),
    (frozenset((
        "server_error", "internal_error", "internal_server_error",
        "bad_gateway", "service_unavailable", "gateway_timeout", "upstream_error",
        "overloaded", "overloaded_error", "engine_overloaded",
    )), "transport", True),
    # Upstream uses `api_error` for a transient server fault and for a
    # deterministic content failure alike, so the token alone cannot decide
    # `retryable`: it stays unplaced and keeps only its diagnostic instead of
    # entering the transport bucket, where a retrying host would replay the
    # same failure.
    (frozenset(("api_error",)), "model-error", False),
)
# A retained diagnostic code, never a message or body fragment.
_CODE_TOKEN = SAFE_DIAGNOSTIC_TOKEN_RE


def _status_number(value: Any) -> int | None:
    """An HTTP status carried in `error.code`, not a bool or a free-form string."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and 100 <= value <= 599:
        return value
    if isinstance(value, str) and value.isdigit():
        number = int(value)
        if 100 <= number <= 599:
            return number
    return None


def _token_class(error: dict) -> tuple[str, bool] | None:
    """The bucket `error.code`, then `error.type`, names; `None` if no token does."""
    values = (error.get("code"), error.get("type"))
    for tokens, code, retryable in _TOKEN_CLASSES:
        for value in values:
            if isinstance(value, str) and value in tokens:
                return code, retryable
    return None


def _embedded_status(error: dict) -> int | None:
    """A failing HTTP status carried in `error.code`, not a bool or free-form string."""
    embedded = _status_number(error.get("code"))
    if embedded in (401, 403, 429) or (embedded is not None and embedded >= 500):
        return embedded
    return None


def _from_error_object(status: int, error: dict, started: float, nbytes: int) -> ModelError:
    """Map a parsed ``{"error":{...}}`` with the wire token table, then the status.

    A transport token and an embedded 5xx are different diagnostic sources.
    Neither is the HTTP response status, and the token text stays off the event.
    """
    placed = _token_class(error)
    if placed is not None:
        if placed[0] == "transport":
            return transport_error("non-sse-error-token", started, {"bytes": nbytes})
        if placed[0] == "model-error":
            return ModelError("model-error", False, details=_upstream_details(error))
        return ModelError(*placed)
    embedded = _embedded_status(error)
    if embedded is not None:
        failure = _response_error(embedded, None)
        if failure.code == "transport":
            return transport_error(
                "non-sse-embedded-status", started, {"bytes": nbytes, "status": embedded}
            )
        return failure
    return _response_error(status, None)


def _upstream_details(error: dict) -> dict[str, Any] | None:
    """The controlled token of a frame no bucket could place.

    Only `error.type` is retained, and only when it is a token. A gateway can
    repeat the offending request body in `error.message`, and prose cannot be
    redacted reliably, so no part of the message is copied: the token is not
    material by construction, and the classification never reads prose anyway.
    """
    token = error.get("type")
    if isinstance(token, str) and _CODE_TOKEN.fullmatch(token):
        return {"upstream": {"type": token}}
    return None


def _stream_error(value: Any, started: float, nbytes: int) -> ModelError:
    """Classify one stream frame's non-empty `error` value.

    Only an object carries something to classify, and it is read as a token:
    `error.code` before `error.type`, through the table the non-SSE body uses.
    An `error.code` naming 401/403/429/>=500 falls back to `_response_error`
    the same way that body does. Everything else — a bare string, an array, an
    empty object, a token no bucket knows — is `model-error`: the stream had
    already started, so this is an upstream failure this protocol cannot
    place, not the non-SSE shape failure `invalid-request`, and it is not
    retried. What no bucket placed keeps its `error.type` token in
    `details.upstream` so the host can still tell a known cause from an unknown
    one. A transport-bucket hit records ``sse-error-token`` in
    ``details.transport``; an embedded 5xx records ``sse-embedded-status``.
    """
    if not isinstance(value, dict):
        return ModelError("model-error")
    placed = _token_class(value)
    if placed is None:
        embedded = _embedded_status(value)
        if embedded is not None:
            failure = _response_error(embedded, None)
            if failure.code == "transport":
                return transport_error(
                    "sse-embedded-status", started, {"bytes": nbytes, "status": embedded}
                )
            return failure
        return ModelError("model-error", details=_upstream_details(value))
    code, retryable = placed
    if code == "transport":
        return transport_error("sse-error-token", started, {"bytes": nbytes})
    details = _upstream_details(value) if code == "model-error" else None
    return ModelError(code, retryable, details=details)


def _bounded_text(sample: bytes, truncated: bool) -> str | None:
    data = sample[:_NON_SSE_LIMIT]
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError as exc:
        # A cut on the bound may split the last character; anything earlier is garbage.
        if not truncated or exc.start < len(data) - 3:
            return None
        try:
            return data[:exc.start].decode("utf-8")
        except UnicodeDecodeError:
            return None


def _diagnostic_code(parsed: Any) -> str | None:
    """A short wire code already read, when the body is not an error object."""
    if not isinstance(parsed, dict):
        return None
    candidates: list[Any] = []
    error = parsed.get("error")
    if isinstance(error, str):
        candidates.append(error)
    candidates.append(parsed.get("code"))
    for item in candidates:
        if isinstance(item, str) and _CODE_TOKEN.fullmatch(item):
            return item
    return None


def _invalid_stream_seen(status: int, parsed: Any) -> ModelError:
    details: dict[str, Any] = {"status": status}
    code = _diagnostic_code(parsed)
    if code is not None:
        details["code"] = code
    return ModelError("invalid-stream", details=details)


def _non_sse_error(status: int, sample: bytes, truncated: bool,
                   started: float, nbytes: int) -> ModelError:
    """Classify a 2xx body that is not `text/event-stream`.

    The sample is the first 64KiB. One complete JSON value at the start is
    enough; bytes after that value, and the body itself, are not copied onto
    the error. Any other shape stays `invalid-stream`.
    """
    parsed = None
    text = _bounded_text(sample, truncated)
    if text is not None:
        try:
            parsed, _end = json.JSONDecoder().raw_decode(text)
        except (json.JSONDecodeError, ValueError):
            parsed = None
    if isinstance(parsed, dict):
        error = parsed.get("error")
        if isinstance(error, dict):
            return _from_error_object(status, error, started, nbytes)
    return _invalid_stream_seen(status, parsed)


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


# Direct ``stream`` has no catalog identity. ``_UNBOUND`` asks for the
# unique wire entry; an explicit entry, including None, is never replaced
# by a wire search.
_UNBOUND = object()


def _wire_name(model: dict[str, Any]) -> str | None:
    """The name this entry sends, or its id when no wire name is declared."""
    name = model.get("wireModelId")
    if isinstance(name, str) and name:
        return name
    name = model.get("id")
    if isinstance(name, str) and name:
        return name
    return None


def _unique_wire_entry(provider: dict[str, Any], wire: Any) -> dict[str, Any] | None:
    """The only entry that sends ``wire``.

    No match is the output-cap fallback. A second match is ``invalid-model``
    and is not ordered into the first item.
    """
    if not isinstance(provider, dict) or not isinstance(wire, str):
        return None
    models = provider.get("models")
    if not isinstance(models, list):
        return None
    found = None
    for model in models:
        if not isinstance(model, dict) or _wire_name(model) != wire:
            continue
        if found is not None:
            raise ServiceError("invalid-model")
        found = model
    return found


def _stream_limits(provider: dict[str, Any], payload: dict[str, Any],
                   entry: Any = _UNBOUND) -> tuple[int, int]:
    """Semantic ceiling and transport ceiling for one request.

    Semantic bytes are ``min(maxOutputTokens, contextTokens) * 4``, clamped
    to 1–8 MiB. Transport bytes are ``max(4 MiB, semantic * 8)``, clamped
    to 64 MiB, unless the selected entry declares ``streamByteLimit`` —
    which replaces only the transport ceiling. The SDK passes that entry.
    A direct call with no catalog identity uses a wire name only when
    exactly one entry sends it. No match falls back to the payload output
    cap, then to the floors. More than one match is ``invalid-model``.
    """
    if entry is _UNBOUND:
        model = _unique_wire_entry(provider, payload.get("model")) or {}
    elif isinstance(entry, dict):
        model = entry
    else:
        model = {}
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
        """Host protocol. The request is only provider, payload and secret.

        A direct call carries no catalog identity, so limits follow a wire
        name only when one entry sends it.
        """
        return self._stream(request, _UNBOUND)

    async def _stream(self, request: dict[str, Any],
                      entry: Any = _UNBOUND) -> AsyncIterator[dict[str, Any]]:
        try:
            import aiohttp
        except ImportError:
            raise ModelError(
                "unsupported-capability", details=dict(_AIOHTTP_DETAILS),
            ) from None

        if self._closing is not None:
            raise ModelError("protocol-closed")
        provider, payload, secret = request["provider"], request["payload"], request["secret"]
        # A shared wire name fails before the body is sent. An explicit entry,
        # including None, is the SDK's choice and is not replaced by a wire search.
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
        body = {"model": payload["model"], **_wire_input(payload), "stream": True,
                "stream_options": {"include_usage": True},
                (provider.get("outputLimitField") or "max_completion_tokens"): payload["maxOutputTokens"]}
        try:
            encoded_body = json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        except (TypeError, ValueError):
            raise ModelError("invalid-request") from None

        # Duration of every diagnostic is measured from this send.
        started = time.monotonic()
        # ``send`` until a response is entered; a later non-ModelError is a read.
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
                # Raw stream bytes and decoded response text are separate ceilings.
                total = 0
                stream_bytes = 0
                semantic = 0
                semantic_limit, stream_limit = _stream_limits(
                    provider, payload, entry)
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
                    stream_bytes = total
                    if total > stream_limit:
                        raise ModelError("model-stream-too-large")
                    try:
                        decoded = decoder.decode(chunk, final=False)
                    except UnicodeDecodeError:
                        raise transport_error(
                            "stream-read-exception", started, {"bytes": total}
                        ) from None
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
                            # The frame fails as a whole: its choices never
                            # enter the body, and usage already yielded stays.
                            raise _stream_error(raw["error"], started, total)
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
                    raise transport_error(
                        "stream-read-exception", started, {"bytes": total}
                    ) from None
                buffer += tail
                buffer_bytes += len(tail.encode("utf-8"))
                if buffer_bytes > _FRAME_LIMIT:
                    raise ModelError("model-stream-too-large")
                # The upstream parser only dispatches complete frames; any tail is incomplete.
                if not done or not finish or buffer.strip():
                    raise ModelError(
                        "incomplete-stream",
                        True,
                        details=incomplete_stream_details(started, total),
                    )
                if saw_legacy_function_call and finish != "length":
                    raise _invalid_stream()
                completed = [] if finish == "length" else _complete_tool_calls(calls)
                # Compatible servers end a complete tool round with stop.
                # Normalize that finish so it follows the tool_calls path.
                if finish == "stop" and completed:
                    finish = "tools"
                result = {"type": "result", "text": text, "blocks": blocks,
                          "stop": finish}
                if completed:
                    result["toolCalls"] = completed
                if final_usage is not None:
                    result["usage"] = final_usage
                    result["finalFields"] = final_fields
                yield result
        except asyncio.CancelledError:
            # Caller cancellation and a deadline both arrive as CancelledError.
            raise
        except ModelError:
            raise
        except Exception:
            if phase == "send":
                raise transport_error("send-exception", started) from None
            extra = None if stream_bytes is None else {"bytes": stream_bytes}
            raise transport_error("stream-read-exception", started, extra) from None
