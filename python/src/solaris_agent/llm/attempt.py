"""Single model attempt execution with streamIdleTimeoutMs watchdog, finish validation, and retry helpers."""

import asyncio
import random
import time
from typing import Any, Callable

from ..definitions.provider import (
    resolve_effective_provider,
    strip_model_transport_overrides,
)
from ..errors import ModelError
from .transport_diagnostics import (
    incomplete_stream_details,
    invalid_stream_error,
    public_diagnostics,
    stream_idle_timeout_details,
)

_FINAL_FIELD_SET_ORDER: tuple[str, ...] = ("input", "output", "cacheRead", "cacheWrite", "reasoning")
_USAGE_FIELD_SET = frozenset(_FINAL_FIELD_SET_ORDER)
_REASONING_OPTIONAL_KEYS = (
    "signature",
    "redactedData",
    "encryptedContent",
    "reasoningId",
    "reasoningFormat",
    "reasoningSummary",
)
_REASONING_FORMATS = frozenset({"content", "summary"})


def _validate_content_blocks(blocks: list[Any]) -> None:
    """Validate result content blocks match the L2 text/reasoning schema."""
    for block in blocks:
        if not isinstance(block, dict):
            raise invalid_stream_error("invalid-content-block")
        btype = block.get("type")
        if btype == "text":
            if not isinstance(block.get("text"), str):
                raise invalid_stream_error("invalid-content-block")
        elif btype == "reasoning":
            if not isinstance(block.get("text"), str):
                raise invalid_stream_error("invalid-content-block")
            for key in _REASONING_OPTIONAL_KEYS:
                if key in block and (not isinstance(block[key], str) or not block[key]):
                    raise invalid_stream_error("invalid-content-block")
            if (
                "reasoningFormat" in block
                and block["reasoningFormat"] not in _REASONING_FORMATS
            ):
                raise invalid_stream_error("invalid-content-block")
        else:
            raise invalid_stream_error("invalid-content-block")

# Strictly closed retryable model failure codes (cross-language contract).
RETRYABLE_MODEL_CODES: frozenset[str] = frozenset({
    "transport",
    "rate-limit",
    "incomplete-stream",
    "stream-idle-timeout",
})


def is_retryable_model_error(exc: BaseException) -> bool:
    """True iff ``exc`` is a ``ModelError`` with ``retryable is True`` and closed-set ``code``."""
    return (
        isinstance(exc, ModelError)
        and exc.retryable is True
        and exc.code in RETRYABLE_MODEL_CODES
    )


def compute_retry_delay_ms(
    policy: dict[str, Any],
    failed_attempt: int,
    retry_after_ms: int = 0,
    *,
    rng: Callable[[], float] | None = None,
) -> int:
    """Compute bounded equal-jitter exponential backoff honoring ``Retry-After``.

    Formula after failed attempt ``k`` (``k >= 1``):
    - ``exp_base = min(maxDelayMs, initialDelayMs * 2^(k - 1))``
    - ``jittered = 0 if exp_base == 0 else int(exp_base * (0.5 + 0.5 * random()))``
    - ``delay_ms = min(maxDelayMs, max(jittered, retry_after_ms))``
    """
    initial_delay_ms = int(policy["initialDelayMs"])
    max_delay_ms = int(policy["maxDelayMs"])
    shift = max(0, min(failed_attempt - 1, 30))
    exp_base = min(max_delay_ms, initial_delay_ms * (1 << shift))
    if exp_base <= 0:
        jittered = 0
    else:
        r = random.random() if rng is None else rng()
        jittered = int(exp_base * (0.5 + 0.5 * r))
    ra = retry_after_ms if (type(retry_after_ms) is int and retry_after_ms > 0) else 0
    return min(max_delay_ms, max(jittered, ra))


def build_attempt_retry_event(
    *,
    commit_seq: int,
    conversation_id: str,
    turn_id: str | None,
    request_ref: str,
    purpose: str,
    model: str,
    failed_attempt: int,
    next_attempt: int,
    max_attempts: int,
    delay_ms: int,
    code: str,
    had_delta: bool,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Construct the 17th WatchStream event ``attempt_retry`` with strict field hygiene."""
    sanitized = public_diagnostics(code, details)
    ev: dict[str, Any] = {
        "type": "attempt_retry",
        "commitSeq": commit_seq,
        "conversationId": conversation_id,
        "requestRef": request_ref,
        "purpose": purpose,
        "model": model,
        "failedAttempt": failed_attempt,
        "nextAttempt": next_attempt,
        "maxAttempts": max_attempts,
        "delayMs": delay_ms,
        "code": code,
        "hadDelta": bool(had_delta) if purpose == "turn" else False,
    }
    if purpose == "turn" and isinstance(turn_id, str) and turn_id:
        ev["turnId"] = turn_id
    if sanitized is not None:
        ev["details"] = sanitized
    return ev


def _normalize_final_fields(raw: Any) -> list[str]:
    if not isinstance(raw, (list, tuple)):
        return []
    seen: set[str] = set()
    out: list[str] = []
    for item in raw:
        if isinstance(item, str) and item in _USAGE_FIELD_SET and item not in seen:
            seen.add(item)
            out.append(item)
    return out


async def run_model_attempt(
    *,
    protocol: Any,
    provider: dict[str, Any],
    model_entry: dict[str, Any] | None,
    payload: dict[str, Any],
    secret: str,
    stream_idle_timeout_ms: int | None = None,
    on_event: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Stream one model attempt to completion, enforcing streamIdleTimeoutMs and stop=='tools' invariants."""
    started = time.monotonic()
    eff_provider = (
        resolve_effective_provider(provider, model_entry)
        if isinstance(model_entry, dict)
        else provider
    )
    stripped_entry = (
        strip_model_transport_overrides(model_entry)
        if isinstance(model_entry, dict)
        else model_entry
    )
    req = {"provider": eff_provider, "payload": payload, "secret": secret}
    if hasattr(protocol, "_stream"):
        stream = protocol._stream(req, stripped_entry)
    else:
        stream = protocol.stream(req)

    idle_seconds = (stream_idle_timeout_ms / 1000.0) if stream_idle_timeout_ms is not None else None
    result_event: dict[str, Any] | None = None
    last_usage: dict[str, int] = {}
    last_final_fields: list[str] = []
    aiter = stream.__aiter__()

    try:
        while True:
            try:
                if idle_seconds is not None:
                    cm = asyncio.timeout(idle_seconds)
                    try:
                        async with cm:
                            event = await aiter.__anext__()
                    except TimeoutError:
                        if cm.expired():
                            raise ModelError(
                                "stream-idle-timeout",
                                retryable=True,
                                details=stream_idle_timeout_details(stream_idle_timeout_ms, started),
                            ) from None
                        raise
                else:
                    event = await aiter.__anext__()
            except StopAsyncIteration:
                break

            if not isinstance(event, dict):
                raise invalid_stream_error("invalid-result-shape")
            etype = event.get("type")
            if etype == "delta":
                if "text" in event and not isinstance(event["text"], str):
                    raise invalid_stream_error("invalid-result-shape")
                if "kind" in event and event["kind"] not in ("text", "reasoning"):
                    raise invalid_stream_error("invalid-result-shape")
            if etype == "usage":
                if isinstance(event.get("usage"), dict):
                    last_usage = {**last_usage, **event["usage"]}
                if "finalFields" in event:
                    for field in _normalize_final_fields(event.get("finalFields")):
                        if field not in last_final_fields:
                            last_final_fields.append(field)
            if on_event is not None:
                try:
                    on_event(event)
                except Exception:
                    pass
            if etype == "result":
                result_event = event
    finally:
        aclose = getattr(stream, "aclose", None)
        if callable(aclose):
            try:
                await aclose()
            except Exception:
                pass

    if result_event is None:
        raise ModelError(
            "incomplete-stream",
            retryable=True,
            details=incomplete_stream_details(started),
        )

    stop = result_event.get("stop")
    if stop not in ("stop", "tools", "length"):
        raise invalid_stream_error("invalid-result-shape")

    raw_tool_calls = result_event.get("toolCalls")
    if raw_tool_calls is not None and not isinstance(raw_tool_calls, list):
        raise invalid_stream_error("invalid-result-shape")
    tool_calls = list(raw_tool_calls or [])
    # P0-4: stop == 'tools' MUST carry at least one declared tool call.
    if stop == "tools" and len(tool_calls) == 0:
        raise invalid_stream_error("empty-tool-stop")

    text = result_event.get("text", "")
    if not isinstance(text, str):
        raise invalid_stream_error("invalid-result-shape")
    blocks = result_event.get("blocks")
    if blocks is None:
        blocks = [{"type": "text", "text": text}] if text else []
    elif not isinstance(blocks, list):
        raise invalid_stream_error("invalid-content-block")
    else:
        _validate_content_blocks(blocks)
    usage = result_event.get("usage")
    merged_usage = {**last_usage, **(usage if isinstance(usage, dict) else {})}
    res_final_fields = _normalize_final_fields(result_event.get("finalFields"))
    ff_union = set(last_final_fields) | set(res_final_fields)
    final_fields = [f for f in _FINAL_FIELD_SET_ORDER if f in ff_union]

    out: dict[str, Any] = {
        "text": text,
        "blocks": blocks,
        "stop": stop,
        "toolCalls": tool_calls,
        "usage": merged_usage,
    }
    if final_fields:
        out["finalFields"] = final_fields
    return out
