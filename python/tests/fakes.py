"""Shared test doubles: fake protocols, provider declaration, principal, assembly."""

import asyncio

from solaris_agent import (create_agent_server, define_generation_channel,
                           define_interactive_channel)

PROVIDER = {
    "id": "prov",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
}
PRINCIPAL = {"namespace": "test", "id": "alice"}


class FakeProtocol:
    """Injectable protocol double that counts stream dispatches."""

    def __init__(self, text="answer", error=None, stop="stop", tool_calls=None,
                 texts=None):
        self.calls = 0
        self.requests = []
        self._text = text
        self._texts = list(texts) if texts is not None else None
        self._error = error
        self._stop = stop
        self._tool_calls = tool_calls

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream(request)

    async def _stream(self, _request):
        if self._error is not None:
            raise self._error
        text = self._texts.pop(0) if self._texts else self._text
        result = {"type": "result", "text": text, "stop": self._stop}
        if self._tool_calls is not None:
            result["toolCalls"] = self._tool_calls
        yield result


class PendingProtocol:
    """Protocol double whose stream waits until the test releases or cancels it.

    `swallow_cancel` models a provider that ignores cooperative cancellation and
    still yields its result: the saved stop decision must keep winning.
    """

    def __init__(self, swallow_cancel=False, text="late"):
        self.calls = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = False
        self._swallow = swallow_cancel
        self._text = text

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        self.started.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.cancelled = True
            if not self._swallow:
                raise
        yield {"type": "result", "text": self._text, "stop": "stop"}


def make_server(data_dir, protocol, authorize=None, limits=None, sampling=None):
    """Assemble one server over the standard test generation channel."""
    channel = define_generation_channel(
        name="gen", version="1", model="prov/text", instructions="Answer briefly.",
        sampling=sampling, limits=limits,
        read_output=lambda text, _content: {"text": text.upper()})
    return create_agent_server(
        data_dir=data_dir, channels=[channel], providers=[PROVIDER],
        authorize=authorize if authorize is not None else (lambda _access: True),
        resolve_credential=lambda _principal, _ref: "secret",
        protocol=protocol)


def make_interactive_server(data_dir, protocol, authorize=None, limits=None,
                            tools=None, registered=None,
                            instructions="Chat briefly.", mcp_sources=None,
                            channels=None):
    """Assemble one server over the standard test interactive channel."""
    if channels is None:
        channels = [define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=instructions,
            limits=limits, tools=tools)]
    return create_agent_server(
        data_dir=data_dir, channels=channels, providers=[PROVIDER],
        authorize=authorize if authorize is not None else (lambda _access: True),
        resolve_credential=lambda _principal, _ref: "secret",
        protocol=protocol, registered_tools=registered, mcp_sources=mcp_sources)
