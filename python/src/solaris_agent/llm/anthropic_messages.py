"""Anthropic Messages streaming protocol adapter with 4-breakpoint prompt caching."""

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
from ..util.json_copy import (
    all_finite_json,
    parse_strict_finite_json,
    utf8_codepoint_prefix,
)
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
_MAX_SAFE_INT = 9007199254740991
_CACHEABLE_BLOCK_TYPES = frozenset({"text", "image", "tool_use", "tool_result"})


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


def _update_anthropic_usage_state(state: dict[str, int | None], raw: dict[str, Any]) -> dict[str, int]:
    if "input_tokens" in raw:
        state["input_tokens"] = _check_usage_int(raw["input_tokens"])
    if "cache_read_input_tokens" in raw and raw["cache_read_input_tokens"] is not None:
        state["cache_read"] = _check_usage_int(raw["cache_read_input_tokens"])
    if "cache_creation_input_tokens" in raw and raw["cache_creation_input_tokens"] is not None:
        state["cache_write"] = _check_usage_int(raw["cache_creation_input_tokens"])
    if "output_tokens" in raw:
        state["output_tokens"] = _check_usage_int(raw["output_tokens"])

    out: dict[str, int] = {}
    if (
        state["input_tokens"] is not None
        or state["cache_read"] is not None
        or state["cache_write"] is not None
    ):
        out["input"] = (
            (state["input_tokens"] or 0)
            + (state["cache_read"] or 0)
            + (state["cache_write"] or 0)
        )
    if state["cache_read"] is not None:
        out["cacheRead"] = state["cache_read"]
    if state["cache_write"] is not None:
        out["cacheWrite"] = state["cache_write"]
    if state["output_tokens"] is not None:
        out["output"] = state["output_tokens"]
    return out


def _encode_user_blocks(message: dict[str, Any]) -> list[dict[str, Any]]:
    parts = message.get("parts")
    blocks: list[dict[str, Any]] = []
    if parts:
        for p in parts:
            if p.get("type") == "text":
                if p.get("text"):
                    blocks.append({"type": "text", "text": p["text"]})
            elif p.get("type") == "image" and isinstance(p.get("data"), str):
                blocks.append({
                    "type": "image",
                    "source": {
                        "type": "base64",
                        "media_type": p["mediaType"],
                        "data": p["data"],
                    },
                })
        if not blocks:
            blocks.append({"type": "text", "text": message.get("content") or " "})
        return blocks
    content = message.get("content", "")
    return [{"type": "text", "text": content if content else " "}]


def _encode_tool_result_block(message: dict[str, Any]) -> dict[str, Any]:
    parts = message.get("parts")
    if parts and any(p.get("type") == "image" and isinstance(p.get("data"), str) for p in parts):
        tr_content: str | list[dict[str, Any]] = []
        for p in parts:
            if p.get("type") == "text" and p.get("text"):
                tr_content.append({"type": "text", "text": p["text"]})
            elif p.get("type") == "image" and isinstance(p.get("data"), str):
                tr_content.append({
                    "type": "image",
                    "source": {
                        "type": "base64",
                        "media_type": p["mediaType"],
                        "data": p["data"],
                    },
                })
    else:
        tr_content = message.get("content", "")

    block: dict[str, Any] = {
        "type": "tool_result",
        "tool_use_id": message["callId"],
        "content": tr_content,
    }
    if message.get("isError") is True:
        block["is_error"] = True
    return block


_ANTHROPIC_RAW_FALLBACK_BYTES = 8_192


def _parse_tool_use_input(raw_args: Any) -> dict[str, Any]:
    if isinstance(raw_args, dict):
        if all_finite_json(raw_args):
            try:
                encoded = json.dumps(raw_args, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
                encoded.encode("utf-8")
                return dict(raw_args)
            except (TypeError, ValueError, UnicodeEncodeError):
                pass
        try:
            raw_repr = json.dumps(raw_args, ensure_ascii=False, allow_nan=True, separators=(",", ":"))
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


def _last_cacheable_block(content: list[dict[str, Any]], max_index: int | None = None) -> dict[str, Any] | None:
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

    # 3. Conversation messages (coalescing contiguous tool_results into user start & skipping unsigned reasoning)
    raw_non_sys = [m for m in payload["messages"] if m["role"] != "system"]
    # [P0-1] & v0.8.0: Strip ALL consecutive trailing Layer 7 synthetic notice pairs (in LAYER7_NOTICE_NAMES)
    # BEFORE building `anth_messages` so:
    # (1) unsigned synthetic `assistant` never disables Extended Thinking, and
    # (2) Breakpoint #3 stays anchored on the durable message prefix!
    trailing_notices_rev: list[str] = []
    non_sys = list(raw_non_sys)
    if not is_sideband:
        while len(non_sys) >= 2:
            penultimate = non_sys[-2]
            tail = non_sys[-1]
            tcs = penultimate.get("toolCalls") or ()
            if (
                penultimate.get("role") == "assistant"
                and penultimate.get("synthetic") is True
                and len(tcs) == 1
                and tcs[0].get("name") in LAYER7_NOTICE_NAMES
                and tail.get("role") == "tool"
                and tail.get("callId") == tcs[0].get("id")
            ):
                notice_text = tail.get("content", "")
                if notice_text:
                    trailing_notices_rev.append(notice_text)
                non_sys = non_sys[:-2]
            else:
                break
    trailing_notices = list(reversed(trailing_notices_rev))

    anth_messages: list[dict[str, Any]] = []
    # Track where the closed history ends when sideband appends a trailing ephemeral user prompt
    sideband_closed_anchor: tuple[int, int] | None = None
    has_unsigned_assistant_since_last_real_user = False

    for idx, msg in enumerate(non_sys):
        is_sideband_tail = is_sideband and idx == len(non_sys) - 1 and msg["role"] == "user"
        if is_sideband_tail and anth_messages:
            sideband_closed_anchor = (len(anth_messages) - 1, len(anth_messages[-1]["content"]) - 1)

        role = msg["role"]
        if role == "tool":
            tr_block = _encode_tool_result_block(msg)
            if anth_messages and anth_messages[-1]["role"] == "user" and all(
                b.get("type") == "tool_result" for b in anth_messages[-1]["content"]
            ):
                anth_messages[-1]["content"].append(tr_block)
            elif anth_messages and anth_messages[-1]["role"] == "user":
                # Anthropic requires tool_result blocks BEFORE any text/image blocks in a user message
                insert_at = 0
                while (
                    insert_at < len(anth_messages[-1]["content"])
                    and anth_messages[-1]["content"][insert_at].get("type") == "tool_result"
                ):
                    insert_at += 1
                anth_messages[-1]["content"].insert(insert_at, tr_block)
            else:
                anth_messages.append({"role": "user", "content": [tr_block]})
            continue

        if role == "user":
            has_unsigned_assistant_since_last_real_user = False
            u_blocks = _encode_user_blocks(msg)
            if anth_messages and anth_messages[-1]["role"] == "user":
                anth_messages[-1]["content"].extend(u_blocks)
            else:
                anth_messages.append({"role": "user", "content": u_blocks})
            continue

        if role == "assistant":
            a_blocks: list[dict[str, Any]] = []
            emitted_text = False
            is_synthetic = msg.get("synthetic") is True
            msg_origin = msg.get("model")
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
            for b in msg.get("blocks") or ():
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
                    # Unsigned or cross-model historical reasoning blocks are safely omitted!
                elif btype == "text" and b.get("text"):
                    emitted_text = True
                    a_blocks.append({"type": "text", "text": b["text"]})

            if not emitted_text and msg.get("content"):
                a_blocks.append({"type": "text", "text": msg["content"]})

            for call in msg.get("toolCalls") or ():
                a_blocks.append({
                    "type": "tool_use",
                    "id": call["id"],
                    "name": call["name"],
                    "input": _parse_tool_use_input(call.get("arguments")),
                })

            if not a_blocks:
                a_blocks.append({"type": "text", "text": " "})

            if a_blocks[0].get("type") not in ("thinking", "redacted_thinking"):
                has_unsigned_assistant_since_last_real_user = True

            if anth_messages and anth_messages[-1]["role"] == "assistant":
                anth_messages[-1]["content"].extend(a_blocks)
            else:
                anth_messages.append({"role": "assistant", "content": a_blocks})

    # P0-2(1): Guarantee outbound messages[0].role == "user"
    if not anth_messages or anth_messages[0]["role"] != "user":
        anth_messages.insert(
            0,
            {"role": "user", "content": [{"type": "text", "text": "[Conversation context]"}]},
        )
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

    # P0-2(3) & P1-3(4): Extended Thinking clamping + auto-downgrade when any trailing assistant after
    # last_real_user_idx lacks a leading signed `thinking` / `redacted_thinking` block!
    last_real_user_idx = -1
    for m_idx, m in enumerate(anth_messages):
        if m.get("role") == "user" and any(
            isinstance(b, dict) and b.get("type") != "tool_result"
            for b in (m.get("content") or ())
        ):
            last_real_user_idx = m_idx

    tail_has_unsigned_assistant = has_unsigned_assistant_since_last_real_user or any(
        m.get("role") == "assistant"
        and (
            not m.get("content")
            or m["content"][0].get("type") not in ("thinking", "redacted_thinking")
        )
        for m in anth_messages[last_real_user_idx + 1 :]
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
                # content_block index -> block position in `blocks`
                block_map: dict[int, int] = {}
                # content_block index -> tool_use accumulator
                calls: dict[int, dict[str, Any]] = {}

                usage_state: dict[str, int | None] = {
                    "input_tokens": None,
                    "cache_read": None,
                    "cache_write": None,
                    "output_tokens": None,
                }
                tally = _usage_tally()
                final_usage: dict[str, int] | None = None
                final_fields: list[str] = []
                finish: str | None = None
                message_stopped = False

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
                        if message_stopped:
                            raise _invalid_stream()
                        try:
                            raw = json.loads(encoded)
                        except (json.JSONDecodeError, ValueError):
                            raise _invalid_stream() from None
                        if not isinstance(raw, dict):
                            raise _invalid_stream()

                        ev_type = raw.get("type") if isinstance(raw.get("type"), str) else event_header
                        if ev_type == "ping":
                            continue

                        if ev_type == "error" or ("error" in raw and raw["error"] not in (None, False, 0, "")):
                            raise _stream_error(raw.get("error") or raw, started, total)

                        if ev_type == "message_start":
                            msg_obj = raw.get("message")
                            if not isinstance(msg_obj, dict):
                                raise _invalid_stream()
                            if msg_obj.get("usage") is not None:
                                if not isinstance(msg_obj["usage"], dict):
                                    raise ModelError("invalid-usage")
                                snap = _update_anthropic_usage_state(usage_state, msg_obj["usage"])
                                if snap:
                                    tally, _ = _fold_usage(tally, snap, False)
                                    final_usage = snap
                                    yield {"type": "usage", "usage": snap, "finalFields": []}
                            continue

                        if ev_type == "content_block_start":
                            idx = raw.get("index")
                            cb = raw.get("content_block")
                            if type(idx) is not int or idx < 0 or idx >= 64 or not isinstance(cb, dict):
                                raise _invalid_stream()
                            cb_type = cb.get("type")
                            if cb_type == "text":
                                init_t = cb.get("text", "")
                                if not isinstance(init_t, str):
                                    raise _invalid_stream()
                                bpos = len(blocks)
                                blocks.append({"type": "text", "text": init_t})
                                block_map[idx] = bpos
                                if init_t:
                                    semantic = _add_semantic(semantic, init_t, semantic_limit)
                                    text += init_t
                                    yield {"type": "delta", "kind": "text", "blockIndex": bpos, "text": init_t}
                            elif cb_type == "thinking":
                                init_th = cb.get("thinking", "")
                                if not isinstance(init_th, str):
                                    raise _invalid_stream()
                                blk: dict[str, Any] = {"type": "reasoning", "text": init_th}
                                if isinstance(cb.get("signature"), str) and cb["signature"]:
                                    blk["signature"] = cb["signature"]
                                bpos = len(blocks)
                                blocks.append(blk)
                                block_map[idx] = bpos
                                if init_th:
                                    semantic = _add_semantic(semantic, init_th, semantic_limit)
                                    yield {"type": "delta", "kind": "reasoning", "blockIndex": bpos, "text": init_th}
                            elif cb_type == "redacted_thinking":
                                rdata = cb.get("data", "")
                                if not isinstance(rdata, str):
                                    raise _invalid_stream()
                                if rdata:
                                    blk = {"type": "reasoning", "text": "", "redactedData": rdata}
                                    bpos = len(blocks)
                                    blocks.append(blk)
                                    block_map[idx] = bpos
                            elif cb_type == "tool_use":
                                if len(calls) >= 64 and idx not in calls:
                                    raise _invalid_stream()
                                tid = cb.get("id", "")
                                tname = cb.get("name", "")
                                if not isinstance(tid, str) or not isinstance(tname, str):
                                    raise _invalid_stream()
                                calls[idx] = {
                                    "id": tid,
                                    "name": tname,
                                    "arguments": "",
                                    "saw_delta": False,
                                    "initial_input": cb.get("input"),
                                }
                            continue

                        if ev_type == "content_block_delta":
                            idx = raw.get("index")
                            delta = raw.get("delta")
                            if type(idx) is not int or not isinstance(delta, dict):
                                raise _invalid_stream()
                            dtype = delta.get("type")
                            if dtype == "text_delta":
                                t_chunk = delta.get("text")
                                if not isinstance(t_chunk, str):
                                    raise _invalid_stream()
                                semantic = _add_semantic(semantic, t_chunk, semantic_limit)
                                text += t_chunk
                                if idx in block_map:
                                    bpos = block_map[idx]
                                    blocks[bpos]["text"] += t_chunk
                                else:
                                    bpos = len(blocks)
                                    blocks.append({"type": "text", "text": t_chunk})
                                    block_map[idx] = bpos
                                if t_chunk:
                                    yield {"type": "delta", "kind": "text", "blockIndex": bpos, "text": t_chunk}
                            elif dtype == "thinking_delta":
                                th_chunk = delta.get("thinking")
                                if not isinstance(th_chunk, str):
                                    raise _invalid_stream()
                                semantic = _add_semantic(semantic, th_chunk, semantic_limit)
                                if idx in block_map:
                                    bpos = block_map[idx]
                                    blocks[bpos]["text"] += th_chunk
                                else:
                                    bpos = len(blocks)
                                    blocks.append({"type": "reasoning", "text": th_chunk})
                                    block_map[idx] = bpos
                                if th_chunk:
                                    yield {"type": "delta", "kind": "reasoning", "blockIndex": bpos, "text": th_chunk}
                            elif dtype == "signature_delta":
                                sig_chunk = delta.get("signature")
                                if not isinstance(sig_chunk, str) or idx not in block_map:
                                    raise _invalid_stream()
                                if sig_chunk:
                                    bpos = block_map[idx]
                                    blocks[bpos]["signature"] = blocks[bpos].get("signature", "") + sig_chunk
                            elif dtype == "input_json_delta":
                                pjson = delta.get("partial_json")
                                if not isinstance(pjson, str) or idx not in calls:
                                    raise _invalid_stream()
                                semantic = _add_semantic(semantic, pjson, semantic_limit)
                                calls[idx]["arguments"] += pjson
                                calls[idx]["saw_delta"] = True
                            continue

                        if ev_type == "content_block_stop":
                            idx = raw.get("index")
                            if type(idx) is int and idx in calls:
                                slot = calls[idx]
                                if not slot["saw_delta"]:
                                    init_inp = slot.get("initial_input")
                                    if isinstance(init_inp, dict) and init_inp:
                                        s = json.dumps(init_inp, ensure_ascii=False, separators=(",", ":"))
                                        semantic = _add_semantic(semantic, s, semantic_limit)
                                        slot["arguments"] = s
                                    else:
                                        slot["arguments"] = "{}"
                                elif not slot["arguments"].strip():
                                    slot["arguments"] = "{}"
                            continue

                        if ev_type == "message_delta":
                            delta = raw.get("delta")
                            if not isinstance(delta, dict):
                                raise _invalid_stream()
                            stop_reason = delta.get("stop_reason")
                            if stop_reason is not None:
                                if stop_reason == "model_context_window_exceeded":
                                    raise ModelError("context-overflow")
                                if stop_reason in ("end_turn", "stop_sequence"):
                                    finish = "stop"
                                elif stop_reason == "tool_use":
                                    finish = "tools"
                                elif stop_reason == "max_tokens":
                                    finish = "length"
                                else:
                                    raise ModelError("unsupported-finish-reason")
                            if raw.get("usage") is not None:
                                if not isinstance(raw["usage"], dict):
                                    raise ModelError("invalid-usage")
                                snap = _update_anthropic_usage_state(usage_state, raw["usage"])
                                if snap:
                                    tally, _ = _fold_usage(tally, snap, False)
                                    final_usage = snap
                                    yield {"type": "usage", "usage": snap, "finalFields": []}
                            continue

                        if ev_type == "message_stop":
                            snap = _update_anthropic_usage_state(usage_state, {})
                            if snap:
                                tally, confirmed = _fold_usage(tally, snap, True)
                                final_usage = snap
                                final_fields = confirmed
                                yield {"type": "usage", "usage": final_usage, "finalFields": confirmed}
                            message_stopped = True
                            continue

                try:
                    tail = decoder.decode(b"", final=True)
                except UnicodeDecodeError:
                    raise transport_error("stream-read-exception", started, {"bytes": total}) from None
                buffer += tail
                buffer_bytes += len(tail.encode("utf-8"))
                if buffer_bytes > _FRAME_LIMIT:
                    raise ModelError("model-stream-too-large")
                if not message_stopped or finish is None or buffer.strip():
                    raise ModelError(
                        "incomplete-stream",
                        True,
                        details=incomplete_stream_details(started, total),
                    )

                completed_calls: list[dict[str, str]] = []
                if finish != "length":
                    seen_ids: set[str] = set()
                    for idx in sorted(calls):
                        c = calls[idx]
                        cid, cname, cargs = c["id"], c["name"], c["arguments"] or "{}"
                        if not cid or not cname or cid in seen_ids:
                            raise _invalid_stream()
                        seen_ids.add(cid)
                        completed_calls.append({"id": cid, "name": cname, "arguments": cargs})
                    if payload.get("toolChoice") == "none" and completed_calls:
                        raise _invalid_stream()
                    if finish == "stop" and completed_calls:
                        finish = "tools"

                result_ev: dict[str, Any] = {
                    "type": "result",
                    "text": text,
                    "blocks": blocks,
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
