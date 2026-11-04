import asyncio
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel, define_tool


OWNER = {"namespace": "authority", "id": "owner", "scope": "test"}
PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://invalid.test/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 100000, "maxOutputTokens": 128}],
}
ROLE = {"model": "model/text", "instructions": "Use the available tools.",
        "sampling": {"maxOutputTokens": 128}}


class Model:
    def __init__(self):
        self.payloads = []

    async def stream(self, request):
        payload = request["payload"]
        self.payloads.append(payload)
        if any(message["role"] == "tool" for message in payload["messages"]):
            yield {"type": "result", "text": "done", "stop": "stop"}
        elif payload.get("tools"):
            yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                {"id": "lookup-call", "name": "lookup", "arguments": "{}"},
            ]}
        else:
            yield {"type": "result", "text": "done", "stop": "stop"}


def test_omitted_tools_inherit_channel_and_explicit_configuration_intersects(tmp_path):
    async def scenario():
        contexts = []
        lookup = define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                             execute=lambda _, context: (contexts.append(context.copy()) or {"data": "found"}))
        outside = define_tool(name="outside", description="outside", parameters={"type": "object"},
                              execute=lambda *_: {"data": "outside"})
        model = Model()
        channel = define_interactive_channel(
            name="chat", version="1", tools=["lookup"],
            conversation={**ROLE, "tools": ["lookup", "outside"]},
        )
        core = await create_agent_server(
            data_dir=tmp_path, channels=[channel], providers=[PROVIDER],
            registered_tools=[lookup, outside], implementation_hashes={channel.name: "a" * 64 for channel in [channel]},
            authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=model,
        )
        try:
            session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
            configuration = session._stored.config["configurations"]["main"]
            assert configuration["tools"] == ["lookup"]
            branch_id = (await session.view())["branch"]["branchId"]
            await session.submit(branch_id=branch_id, request_id="run", content="task")
            assert await session.submission("run").wait() == {"status": "completed", "output": "done"}
            assert [tool["name"] for tool in model.payloads[0]["tools"]] == ["lookup"]
            assert len(contexts) == 1
            assert {key: contexts[0][key] for key in ("generation", "parentConversationId", "configurationKey")} == {
                "generation": 0, "parentConversationId": None, "configurationKey": "main",
            }
        finally:
            await core.close()
    asyncio.run(scenario())


def test_omitted_configuration_tools_inherit_but_input_empty_selection_narrows(tmp_path):
    async def scenario():
        model = Model()
        lookup = define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                             execute=lambda *_: {"data": "found"})
        channel = define_interactive_channel(
            name="chat", version="1", tools=["lookup"], conversation=ROLE,
            configuration={"conversations": {"main": {"tools": ["lookup"]}}},
        )
        core = await create_agent_server(
            data_dir=tmp_path, channels=[channel], providers=[PROVIDER], registered_tools=[lookup],
            implementation_hashes={channel.name: "b" * 64 for channel in [channel]}, authorize=lambda _: True,
            resolve_credential=lambda *_: "key", protocol=model,
        )
        try:
            session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
            assert "tools" not in session._stored.config["configurations"]["main"]
            branch_id = (await session.view())["branch"]["branchId"]
            await session.configure(values={"conversations": {"main": {"tools": []}}}, branch_id=branch_id)
            await session.submit(branch_id=branch_id, request_id="run", content="task")
            assert await session.submission("run").wait() == {"status": "completed", "output": "done"}
            assert all(not payload.get("tools") for payload in model.payloads)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_omitted_configuration_tools_are_expanded_when_conversation_is_created(tmp_path):
    async def scenario():
        model = Model()
        lookup = define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                             execute=lambda *_: {"data": "found"})
        channel = define_interactive_channel(name="chat", version="1", tools=["lookup"], conversation=ROLE)
        core = await create_agent_server(
            data_dir=tmp_path, channels=[channel], providers=[PROVIDER], registered_tools=[lookup],
            implementation_hashes={channel.name: "c" * 64 for channel in [channel]}, authorize=lambda _: True,
            resolve_credential=lambda *_: "key", protocol=model,
        )
        try:
            session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
            assert "tools" not in session._stored.config["configurations"]["main"]
            assert "lookup" in session._stored.records["conversation:main"]["tools"]
            branch_id = (await session.view())["branch"]["branchId"]
            await session.submit(branch_id=branch_id, request_id="run", content="task")
            assert await session.submission("run").wait() == {"status": "completed", "output": "done"}
            assert [tool["name"] for tool in model.payloads[0]["tools"]] == ["lookup"]
        finally:
            await core.close()
    asyncio.run(scenario())
