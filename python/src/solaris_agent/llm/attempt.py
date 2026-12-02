"""Single model attempt execution with streamIdleTimeoutMs watchdog and strict finish validation."""

import asyncio
from typing import Any, Callable

from ..errors import ModelError

_USAGE_FIELD_SET = frozenset({"input", "output", "cacheRead", "cacheWrite", "reasoning"})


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
    model_entry: dict[str, Any],
    payload: dict[str, Any],
    secret: str,
    stream_idle_timeout_ms: int | None = None,
    on_event: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Stream one model attempt to completion, enforcing streamIdleTimeoutMs and stop=='tools' invariants."""
    req = {"provider": provider, "payload": payload, "secret": secret}
    if hasattr(protocol, "_stream"):
        stream = protocol._stream(req, model_entry)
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
                    event = await asyncio.wait_for(aiter.__anext__(), timeout=idle_seconds)
                else:
                    event = await aiter.__anext__()
            except StopAsyncIteration:
                break
            except TimeoutError:
                raise ModelError("stream-idle-timeout", retryable=True) from None

            if not isinstance(event, dict):
                raise ModelError("invalid-stream")
            etype = event.get("type")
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
        raise ModelError("incomplete-stream", retryable=True)

    stop = result_event.get("stop")
    if stop not in ("stop", "tools", "length"):
        raise ModelError("invalid-stream")

    tool_calls = list(result_event.get("toolCalls") or [])
    # P0-4: stop == 'tools' MUST carry at least one declared tool call.
    if stop == "tools" and len(tool_calls) == 0:
        raise ModelError("invalid-stream")

    text = result_event.get("text", "")
    if not isinstance(text, str):
        raise ModelError("invalid-stream")
    blocks = result_event.get("blocks")
    if blocks is None:
        blocks = [{"type": "text", "text": text}] if text else []
    usage = result_event.get("usage")
    merged_usage = {**last_usage, **(usage if isinstance(usage, dict) else {})}
    res_final_fields = _normalize_final_fields(result_event.get("finalFields"))
    final_fields = res_final_fields if res_final_fields else last_final_fields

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
