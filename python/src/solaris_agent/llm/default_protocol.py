"""Default built-in protocol router dispatching by ``provider.type`` with optional proxy support."""

from collections.abc import AsyncIterator
from typing import Any

from ..definitions.provider import (
    resolve_effective_provider,
    strip_model_transport_overrides,
)
from ..errors import ServiceError
from .anthropic_messages import AnthropicMessages
from .chat_completions import ChatCompletions
from .openai_responses import OpenAIResponses
from .proxy import ProxyConfig, normalize_proxy_config
from .wire import _UNBOUND, _unique_wire_entry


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

    def _resolve_request(
        self,
        request: dict[str, Any],
        entry: Any,
    ) -> tuple[dict[str, Any], Any]:
        provider = request.get("provider")
        payload = request.get("payload")
        if entry is _UNBOUND:
            wire_model = payload.get("model") if isinstance(payload, dict) else None
            entry = (
                _unique_wire_entry(provider, wire_model)
                if isinstance(provider, dict)
                else None
            )
        if isinstance(provider, dict) and isinstance(entry, dict):
            eff_provider = resolve_effective_provider(provider, entry)
            stripped_entry = strip_model_transport_overrides(entry)
            return {**request, "provider": eff_provider}, stripped_entry
        return request, entry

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
        resolved_req, resolved_entry = self._resolve_request(request, _UNBOUND)
        return self._select(resolved_req)._stream(resolved_req, resolved_entry)

    def _stream(self, request: dict[str, Any], entry: Any = _UNBOUND) -> AsyncIterator[dict[str, Any]]:
        resolved_req, resolved_entry = self._resolve_request(request, entry)
        return self._select(resolved_req)._stream(resolved_req, resolved_entry)

    async def close(self) -> None:
        await self._chat.close()
        await self._responses.close()
        await self._anthropic.close()
