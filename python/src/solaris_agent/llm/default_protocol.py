"""Default built-in protocol router dispatching by ``provider.type``."""

from collections.abc import AsyncIterator
from typing import Any

from ..errors import ServiceError
from .anthropic_messages import AnthropicMessages
from .chat_completions import _UNBOUND, ChatCompletions
from .openai_responses import OpenAIResponses


class DefaultProtocol:
    """Unified built-in wire protocol router (``chat-completions | openai-responses | anthropic-messages``)."""

    def __init__(self) -> None:
        self._chat = ChatCompletions()
        self._responses = OpenAIResponses()
        self._anthropic = AnthropicMessages()

    def _select(self, request: dict[str, Any]) -> Any:
        provider = request.get("provider")
        ptype = provider.get("type", "chat-completions") if isinstance(provider, dict) else "chat-completions"
        if ptype == "chat-completions":
            return self._chat
        if ptype == "openai-responses":
            return self._responses
        if ptype == "anthropic-messages":
            return self._anthropic
        raise ServiceError("unsupported-provider")

    def stream(self, request: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        return self._select(request).stream(request)

    def _stream(self, request: dict[str, Any], entry: Any = _UNBOUND) -> AsyncIterator[dict[str, Any]]:
        return self._select(request)._stream(request, entry)

    async def close(self) -> None:
        await self._chat.close()
        await self._responses.close()
        await self._anthropic.close()
