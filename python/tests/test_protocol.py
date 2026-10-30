import asyncio
import json

import pytest

from solaris_agent.errors import ModelError
from solaris_agent.protocol import ChatCompletions, estimate_input_tokens


async def serve(body, *, status=200, content_type="text/event-stream"):
    async def handler(reader, writer):
        headers = await reader.readuntil(b"\r\n\r\n")
        content_length = next((int(line.split(b":", 1)[1]) for line in headers.split(b"\r\n") if line.lower().startswith(b"content-length:")), 0)
        await reader.readexactly(content_length)
        payload = body if isinstance(body, bytes) else body.encode()
        writer.write(f"HTTP/1.1 {status} {'OK' if status == 200 else 'Error'}\r\nContent-Type: {content_type}\r\nContent-Length: {len(payload)}\r\nConnection: close\r\n\r\n".encode() + payload)
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, f"http://127.0.0.1:{port}/v1"


def request(base_url):
    return {"provider": {"baseUrl": base_url, "auth": {"scheme": "bearer"}},
            "payload": {"model": "test", "messages": [{"role": "user", "content": "hello"}], "maxOutputTokens": 20},
            "secret": "secret-value"}


async def collect(req):
    protocol = ChatCompletions()
    try:
        return [event async for event in protocol.stream(req)]
    finally:
        await protocol.close()


def test_parses_sse_usage_and_interleaved_tool_deltas():
    async def scenario():
        frames = [
            'data: {"choices":[{"index":0,"delta":{"content":"你","tool_calls":[{"index":0,"id":"call-","function":{"name":"lo","arguments":"{\\\"x\\\":"}}]},"finish_reason":null}]}\r\n\r\n',
            'data: {"choices":[],"usage":{"prompt_tokens":4,"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":1}}}\r\n\r\n',
            'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"1","function":{"name":"okup","arguments":"1}"}}]},"finish_reason":"tool_calls"}]}\r\n\r\n',
            'data: [DONE]\r\n\r\n',
        ]
        server, url = await serve("".join(frames).encode("utf-8"))
        try:
            events = await collect(request(url))
        finally:
            server.close()
            await server.wait_closed()
        assert events == [
            {"type": "delta", "kind": "text", "blockIndex": 0, "text": "你"},
            {"type": "usage", "usage": {"input": 4, "output": 2, "cacheRead": 1}, "finalFields": ["input", "output", "cacheRead"]},
            {"type": "result", "text": "你", "blocks": [{"type": "text", "text": "你"}], "stop": "tools", "toolCalls": [{"id": "call-1", "name": "lookup", "arguments": '{"x":1}'}],
             "usage": {"input": 4, "output": 2, "cacheRead": 1}, "finalFields": ["input", "output", "cacheRead"]},
        ]
    asyncio.run(scenario())


def test_reasoning_content_is_typed_ordered_and_only_assistant_history_resends_it():
    async def scenario():
        frames = [
            {"choices": [{"index": 0, "delta": {"content": "answer ", "reasoning_content": "think ",
                                                        "reasoning": "ignored", "summary": "ignored",
                                                        "signature": "opaque", "encrypted": "opaque"}, "finish_reason": None}]},
            {"choices": [{"index": 0, "delta": {"reasoning_content": "again"}, "finish_reason": None}]},
            {"choices": [{"index": 0, "delta": {"content": "done"}, "finish_reason": "stop"}]},
            {"choices": [], "usage": {"prompt_tokens": 1, "completion_tokens": 2}},
        ]
        server, url = await serve("".join("data: " + json.dumps(frame) + "\n\n" for frame in frames) + "data: [DONE]\n\n")
        try:
            events = await collect(request(url))
            assert [event for event in events if event["type"] == "delta"] == [
                {"type": "delta", "kind": "text", "blockIndex": 0, "text": "answer "},
                {"type": "delta", "kind": "reasoning", "blockIndex": 1, "text": "think "},
                {"type": "delta", "kind": "reasoning", "blockIndex": 1, "text": "again"},
                {"type": "delta", "kind": "text", "blockIndex": 2, "text": "done"},
            ]
            result = events[-1]
            assert result["text"] == "answer done"
            assert result["blocks"] == [
                {"type": "text", "text": "answer "},
                {"type": "reasoning", "text": "think again"},
                {"type": "text", "text": "done"},
            ]
        finally:
            server.close(); await server.wait_closed()

        from solaris_agent.protocol import _wire_input
        wire = _wire_input({"messages": [
            {"role": "assistant", "content": "answer done", "blocks": result["blocks"]},
            {"role": "user", "content": "next"},
        ]})
        assert wire["messages"][0] == {"role": "assistant", "content": "answer done", "reasoning_content": "think again"}
        assert "reasoning_content" not in wire["messages"][1]
    asyncio.run(scenario())

def test_rejects_malformed_sse_json_and_incomplete_tool_call():
    async def scenario():
        for frame in (
            "data: {bad json}\n\ndata: [DONE]\n\n",
            'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"lookup"}}]},"finish_reason":"tool_calls"}]}\n\ndata: [DONE]\n\n',
        ):
            server, url = await serve(frame)
            try:
                with pytest.raises(ModelError) as error:
                    await collect(request(url))
                assert error.value.code == "invalid-stream"
            finally:
                server.close()
                await server.wait_closed()
    asyncio.run(scenario())

def test_estimates_tokens_from_chat_completions_wire_json():
    payload = {"model": "test", "messages": [{"role": "assistant", "content": "", "toolCalls": [{"id": "c", "name": "lookup", "arguments": "{}"}]},
                                                {"role": "tool", "callId": "c", "content": "✓"}], "maxOutputTokens": 10,
               "tools": [{"name": "lookup", "description": "find", "parameters": {"type": "object"}}]}
    wire = {"messages": [{"role": "assistant", "content": "", "tool_calls": [{"id": "c", "type": "function", "function": {"name": "lookup", "arguments": "{}"}}]},
                         {"role": "tool", "tool_call_id": "c", "content": "✓"}],
            "tools": [{"type": "function", "function": {"name": "lookup", "description": "find", "parameters": {"type": "object"}}}]}
    encoded = json.dumps(wire, ensure_ascii=False, separators=(",", ":")).encode()
    assert estimate_input_tokens(payload) == (len(encoded) + 2) // 3


def test_only_empty_choices_usage_frame_confirms_its_own_fields_and_cache_write():
    async def scenario():
        frames = [
            {"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": 60}}},
            {"choices": [], "usage": {"prompt_tokens": 100, "completion_tokens": 20, "prompt_tokens_details": {"cache_write_tokens": 30}}},
        ]
        server, url = await serve("".join("data: "+json.dumps(frame)+"\n\n" for frame in frames)+"data: [DONE]\n\n")
        try:
            events = await collect(request(url))
            usages = [event for event in events if event["type"] == "usage"]
            assert usages[0]["finalFields"] == []
            assert usages[1]["usage"] == dict(input=100, output=20, cacheWrite=30)
            assert usages[1]["finalFields"] == ["input", "output", "cacheWrite"]
            assert events[-1]["finalFields"] == ["input", "output", "cacheWrite"]
        finally:
            server.close(); await server.wait_closed()
    asyncio.run(scenario())


@pytest.mark.parametrize("choices", [None, {}, 0])
def test_usage_is_not_emitted_before_the_frame_choices_array_is_validated(choices):
    async def scenario():
        frame = dict(usage=dict(prompt_tokens=100), choices=choices)
        server, url = await serve("data: "+json.dumps(frame)+"\n\n")
        protocol = ChatCompletions()
        observed = []
        try:
            with pytest.raises(ModelError, match="invalid-stream"):
                async for event in protocol.stream(request(url)):
                    observed.append(event)
            assert observed == []
        finally:
            await protocol.close()
            server.close(); await server.wait_closed()
    asyncio.run(scenario())
