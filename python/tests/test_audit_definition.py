import asyncio
import copy

import pytest

from solaris_agent.config import define_generation_channel, validate_endpoint
from solaris_agent.errors import ModelError, ServiceError
from solaris_agent.protocol import ChatCompletions
from solaris_agent.tools import define_tool


def generation(**updates):
    config = {
        "name": "generate",
        "version": "1",
        "generate": {
            "model": {"endpoint": "model", "modelId": "test"},
            "instructions": "Generate",
            "sampling": {"maxOutputTokens": 20},
        },
        "read_output": lambda text, _input: text,
    }
    config.update(updates)
    return define_generation_channel(**config)


def test_generation_rejects_unsupported_nested_fields_and_non_string_instructions():
    with pytest.raises(ServiceError, match="unsupported-configuration"):
        generation(generate={
            "model": {"endpoint": "model", "modelId": "test", "temperature": 0},
            "instructions": "Generate",
            "sampling": {"maxOutputTokens": 20},
        })
    with pytest.raises(ServiceError, match="invalid-instructions"):
        generation(instructions=3)
    with pytest.raises(ServiceError, match="unsupported-configuration"):
        generation(tools=[])
    with pytest.raises(ServiceError, match="unsupported-configuration"):
        from solaris_agent.config import define_interactive_channel

        define_interactive_channel(name="chat", version="1", conversation={}, roles={})


def test_endpoint_rejects_unknown_fields_at_each_public_level():
    endpoint = {
        "id": "model",
        "type": "chat-completions",
        "baseUrl": "https://example.test/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "test", "contextTokens": 1000, "maxOutputTokens": 100}],
    }
    for mutate in (
        lambda value: value.update(extra=True),
        lambda value: value["auth"].update(extra=True),
        lambda value: value["models"][0].update(extra=True),
    ):
        candidate = copy.deepcopy(endpoint)
        mutate(candidate)
        with pytest.raises(ServiceError, match="unsupported-configuration"):
            validate_endpoint(candidate)
    endpoint["baseUrl"] = "https://example.test:99999/v1"
    with pytest.raises(ServiceError, match="invalid-endpoint-url"):
        validate_endpoint(endpoint)


def test_tool_preserves_model_formatter_and_rejects_invalid_sources():
    formatter = lambda value: f"answer:{value['answer']}"
    tool = define_tool(
        name="lookup",
        description="Lookup",
        parameters={"type": "object"},
        execute=lambda _args, _ctx: {"answer": 42},
        to_model=formatter,
    )
    assert tool.to_model is formatter
    with pytest.raises(ServiceError, match="invalid-tool-sources"):
        define_tool(
            name="lookup",
            description="Lookup",
            parameters={"type": "object"},
            execute=lambda _args, _ctx: None,
            sources=("source", "source"),
        )


def test_tool_validator_schema_is_independent_from_public_spec():
    tool = define_tool(
        name="lookup",
        description="Lookup",
        parameters={
            "type": "object",
            "properties": {"count": {"type": "integer"}},
            "required": ["count"],
            "additionalProperties": False,
        },
        execute=lambda _args, _ctx: {"ok": True},
    )

    tool.spec["parameters"]["properties"]["count"]["type"] = "string"
    assert tool.parse_arguments({"count": 3}) == {"count": 3}


async def _serve(body: bytes):
    async def handler(reader, writer):
        headers = await reader.readuntil(b"\r\n\r\n")
        length = next(
            (int(line.split(b":", 1)[1]) for line in headers.split(b"\r\n") if line.lower().startswith(b"content-length:")),
            0,
        )
        await reader.readexactly(length)
        writer.write(
            f"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
            + body
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    return server, f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1"


def test_protocol_preserves_empty_usage_and_rejects_empty_error_object():
    async def scenario():
        body = b'data: {"choices":[],"usage":{}}\n\ndata: {"error":[]}\n\n'
        server, url = await _serve(body)
        request = {
            "endpoint": {"baseUrl": url, "auth": {"scheme": "bearer"}},
            "payload": {"model": "test", "messages": [], "maxOutputTokens": 20},
            "secret": "secret",
        }
        protocol = ChatCompletions()
        try:
            stream = protocol.stream(request)
            usage_event = await anext(stream)
            assert usage_event == {"type": "usage", "usage": {}, "usageFinal": False}
            with pytest.raises(ModelError) as error:
                await anext(stream)
            assert error.value.code == "model-error"
        finally:
            await protocol.close()
            server.close()
            await server.wait_closed()

    asyncio.run(scenario())
