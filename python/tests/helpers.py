"""Shared test helpers: MockProtocol, DEFAULT_PROVIDER, and deterministic fixtures."""

import asyncio
import inspect
from typing import Any, AsyncIterator, Callable

DEFAULT_PROVIDER: dict[str, Any] = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://api.example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "prov-key"},
    "models": [
        {
            "id": "fast",
            "contextTokens": 32_000,
            "maxOutputTokens": 4_000,
            "reasoningEfforts": ["low", "medium", "high"],
        },
        {
            "id": "tiny",
            "contextTokens": 1_200,
            "maxOutputTokens": 200,
        },
        {
            "id": "alt",
            "contextTokens": 32_000,
            "maxOutputTokens": 4_000,
            "reasoningEfforts": ["low", "high"],
        },
    ],
}


class MockProtocol:
    """Scripted or dynamic async protocol double recording every wire request."""

    def __init__(self, script: list[dict[str, Any]] | Callable[[dict[str, Any]], Any] | None = None) -> None:
        self._script = script
        self._index = 0
        self.requests: list[dict[str, Any]] = []

    async def stream(self, request: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        self.requests.append(request)
        if callable(self._script):
            item = self._script(request)
            if inspect.isawaitable(item):
                item = await item
        elif isinstance(self._script, list) and self._index < len(self._script):
            item = self._script[self._index]
            self._index += 1
        else:
            item = {"text": "ok", "stop": "stop"}

        if isinstance(item, Exception):
            raise item

        delay = item.get("delay_s")
        if delay:
            await asyncio.sleep(delay)

        text = item.get("text", "")
        blocks = item.get("blocks")
        if blocks is None:
            blocks = [{"type": "text", "text": text}] if text else []
        if text:
            yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": text}
        usage = item.get("usage", {"input": 10, "output": 5})
        if usage:
            yield {"type": "usage", "usage": usage, "finalFields": list(usage.keys())}
        result: dict[str, Any] = {
            "type": "result",
            "text": text,
            "blocks": blocks,
            "stop": item.get("stop", "stop"),
            "usage": usage,
        }
        if item.get("toolCalls"):
            result["toolCalls"] = item["toolCalls"]
        yield result
