import asyncio
from pathlib import Path
import tempfile
from uuid import uuid4

from solaris_agent import (
    create_agent_server,
    define_generation_channel,
    define_tool,
    define_workflow_channel,
)


PROVIDER = {
    "id": "model",
    "type": "chat-completions",
    "baseUrl": "https://example.test/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "test", "contextTokens": 4096, "maxOutputTokens": 256}],
}


def test_server_copies_channel_and_tool_definitions_at_assembly():
    async def scenario():
        channel = define_generation_channel(
            name="generate",
            version="1",
            generate={
                "model": "model/test",
                "instructions": "original instructions",
                "sampling": {"maxOutputTokens": 32},
            },
            read_output=lambda text, _input: text,
        )
        tool = define_tool(
            name="lookup",
            description="Lookup",
            parameters={"type": "object", "properties": {}, "additionalProperties": False},
            execute=lambda _arguments, _context: {"data": "original"},
        )

        with tempfile.TemporaryDirectory() as directory:
            server = await create_agent_server(
                data_dir=Path(directory),
                channels=[channel],
                providers=[PROVIDER],
                registered_tools=[tool],
                implementation_hashes={channel.name: "a" * 64 for channel in [channel]},
                authorize=lambda _access: True,
                resolve_credential=lambda _owner, _ref: "secret",
            )
            try:
                channel.config["configurations"]["generate"]["instructions"] = "changed after assembly"
                tool.spec["description"] = "changed after assembly"

                session = await server.create_session(
                    channel="generate", session_id=str(uuid4()),
                    principal={"namespace": "test", "id": "user", "scope": "test"},
                )
                stored = server._sessions[("generate", session.session_id)]
                assert stored.config["configurations"]["generate"]["instructions"] == "original instructions"
                assert server._registered_tools["lookup"].spec["description"] == "Lookup"

                for name in ("channels", "providers", "tools", "sessions", "loading", "closed", "protocol"):
                    assert not hasattr(server, name)
            finally:
                await server.close()

    asyncio.run(scenario())


def test_workflow_context_exposes_business_interface_but_hides_lifecycle_state():
    async def scenario():
        async def advance(checkpoint, context):
            assert context.input == "start"
            assert isinstance(context.deadline_at, int)
            assert context.scheduled_at is None
            assert context.signal is not None
            for name in ("open", "changed", "observed", "requested", "check", "authorized", "settled", "obtain"):
                assert not hasattr(context, name)
            for name in ("request", "investigate", "save", "finish"):
                assert callable(getattr(context, name))
            await context.finish("done")

        channel = define_workflow_channel(
            name="workflow",
            version="1",
            configurations={"main": {
                "model": "model/test",
                "instructions": "test",
                "sampling": {"maxOutputTokens": 32},
            }},
            initial=lambda _value: {"step": 0},
            advance=advance,
            read_output=lambda text, _input: text,
        )
        with tempfile.TemporaryDirectory() as directory:
            server = await create_agent_server(
                data_dir=Path(directory),
                channels=[channel],
                providers=[PROVIDER],
                implementation_hashes={channel.name: "a" * 64 for channel in [channel]},
                authorize=lambda _access: True,
                resolve_credential=lambda _owner, _ref: "secret",
            )
            try:
                session = await server.create_session(
                    channel="workflow", session_id=str(uuid4()),
                    principal={"namespace": "test", "id": "user", "scope": "test"},
                )
                submission = await session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="q", content="start")
                assert await submission.wait() == {"status": "completed", "output": "done"}
            finally:
                await server.close()

    asyncio.run(scenario())
