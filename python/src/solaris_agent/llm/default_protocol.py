"""Default built-in protocol router dispatching by ``provider.type`` with optional proxy support."""

from collections.abc import AsyncIterator
from typing import Any

from ..errors import ServiceError
from .anthropic_messages import AnthropicMessages
from .chat_completions import _UNBOUND, ChatCompletions
from .openai_responses import OpenAIResponses
from .proxy import ProxyConfig, normalize_proxy_config


class DefaultProtocol:
    """Unified built-in wire protocol router (``chat-completions | openai-responses | anthropic-messages``)."""

    def __init__(self, proxy: Any = None) -> None:
        self._proxy: ProxyConfig = normalize_proxy_config(proxy)
        self._chat = ChatCompletions(proxy=self._proxy)
        self._responses = OpenAIResponses(proxy=self._proxy)
        self._anthropic = AnthropicMessages(proxy=self._proxy)

    @property
    def proxy_config(self) -> ProxyConfig:
        return self._proxy

    def __repr__(self) -> str:
        return f"DefaultProtocol(proxy={self._proxy!r})"

    async def __aenter__(self) -> "DefaultProtocol":
        return self

    async def __aexit__(self, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None:
        await self.close()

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
