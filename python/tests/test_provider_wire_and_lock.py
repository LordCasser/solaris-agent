"""VolumeLock contention, ChatCompletions wire encoding (synthetic reasoning_content, tool_choice), and gateway checks."""

import asyncio
from pathlib import Path
import pytest

from solaris_agent import ServiceError, create_agent_server, define_profile
from solaris_agent.llm.chat_completions import _wire_input
from .helpers import DEFAULT_PROVIDER, MockProtocol


def test_volume_lock_blocks_second_server_until_closed(tmp_path: Path):
    async def run():
        p = define_profile(id="main", instructions="Main", models={"default": "prov/fast"})
        srv1 = create_agent_server(data_dir=tmp_path, profiles=[p], providers=[DEFAULT_PROVIDER], protocol=MockProtocol())
        try:
            with pytest.raises(ServiceError) as exc:
                create_agent_server(data_dir=tmp_path, profiles=[p], providers=[DEFAULT_PROVIDER], protocol=MockProtocol())
            assert exc.value.code == "volume-already-open" and exc.value.status == 409
        finally:
            await srv1.close()

        # After close, reopening succeeds cleanly!
        srv2 = create_agent_server(data_dir=tmp_path, profiles=[p], providers=[DEFAULT_PROVIDER], protocol=MockProtocol())
        await srv2.close()

    asyncio.run(run())


def test_chat_completions_wire_synthetic_reasoning_and_tool_choice_and_response_format():
    payload = {
        "messages": [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "hi"},
            {
                "role": "assistant",
                "content": "",
                "blocks": [],
                "synthetic": True,
                "toolCalls": [{"id": "c1", "name": "conversation_consulted", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "c1", "content": '{"ok":true}', "synthetic": True},
        ],
        "tools": [{"name": "ping", "description": "Ping", "parameters": {"type": "object"}}],
        "toolChoice": "none",
        "responseFormat": {"type": "json_object"},
        "reasoningEffort": "medium",
    }
    wire = _wire_input(payload)
    # v0.17.0: synthetic tool pairs project to structured role='user' context (merged into adjacent user)
    # with ZERO undeclared synthetic tool_calls and ZERO forged reasoning_content!
    assert len(wire["messages"]) == 2
    assert wire["messages"][0] == {"role": "system", "content": "sys"}
    merged_user = wire["messages"][1]
    assert merged_user["role"] == "user"
    assert "hi" in merged_user["content"]
    assert '<runtime_event name="conversation_consulted">{"ok":true}</runtime_event>' in merged_user["content"]
    assert all("synthetic" not in m for m in wire["messages"])
    assert all("tool_calls" not in m for m in wire["messages"])
    assert all("reasoning_content" not in m for m in wire["messages"])
    assert wire["tool_choice"] == "none"
    assert wire["response_format"] == {"type": "json_object"}
    assert wire["reasoning_effort"] == "medium"

    # Empty tools MUST omit tool_choice even if toolChoice was supplied!
    wire_empty = _wire_input({"messages": [{"role": "user", "content": "hi"}], "tools": [], "toolChoice": "none"})
    assert "tool_choice" not in wire_empty
