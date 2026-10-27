import asyncio
import json
import signal
import sys

import pytest

from solaris_agent import create_agent_server, define_generation_channel


OWNER = {"namespace": "process", "id": "owner", "scope": "test"}
SESSION_ID = "11111111-1111-4111-8111-111111111111"
ENDPOINT = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}],
}


def channel():
    return define_generation_channel(
        name="text", version="1",
        generate={"model": {"endpoint": "model", "modelId": "text"},
                  "instructions": "Answer", "sampling": {"maxOutputTokens": 128}},
        read_output=lambda text, _input: {"text": text},
    )


CHILD = r'''
import asyncio
import json
import sys
from solaris_agent import create_agent_server, define_generation_channel

async def main():
    directory, phase = sys.argv[1:]
    class Model:
        async def stream(self, request):
            if phase == "accepted":
                await asyncio.Event().wait()
            yield {"type": "result", "text": "committed result", "stop": "stop"}
    channel = define_generation_channel(
        name="text", version="1",
        generate={"model": {"endpoint": "model", "modelId": "text"},
                  "instructions": "Answer", "sampling": {"maxOutputTokens": 128}},
        read_output=lambda text, _input: {"text": text})
    endpoint = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
                "auth": {"scheme": "bearer", "credentialRef": "key"},
                "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}]}
    owner = {"namespace": "process", "id": "owner", "scope": "test"}
    core = await create_agent_server(
        data_dir=directory, channels=[channel], endpoints=[endpoint], implementation_hash="a" * 64,
        authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model())
    session = await core.create_session(
        channel="text", session_id="11111111-1111-4111-8111-111111111111", principal=owner)
    receipt = await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="confirmed", content="original input")
    if phase == "completed":
        await receipt.wait()
    print(json.dumps(session._stored.input("confirmed")), flush=True)
    await asyncio.Event().wait()

asyncio.run(main())
'''


@pytest.mark.parametrize("phase", ["accepted", "completed"])
def test_confirmation_survives_sigkill_without_close(tmp_path, phase):
    async def scenario():
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-c", CHILD, str(tmp_path), phase,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            line = await asyncio.wait_for(process.stdout.readline(), 10)
            assert line, (await process.stderr.read()).decode()
            confirmed = json.loads(line)
        finally:
            if process.returncode is None:
                process.send_signal(signal.SIGKILL)
            await process.wait()
        assert process.returncode == -signal.SIGKILL

        calls = 0
        class Model:
            async def stream(self, _request):
                nonlocal calls
                calls += 1
                yield {"type": "result", "text": "recovered result", "stop": "stop"}
        core = await create_agent_server(
            data_dir=tmp_path, channels=[channel()], endpoints=[ENDPOINT], implementation_hash="a" * 64,
            authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model(),
        )
        try:
            session = await core.open_session(channel="text", session_id=SESSION_ID, principal=OWNER)
            saved = await session.find_input("confirmed")
            record = session._stored.input("confirmed")
            for key in ("submissionId", "acceptedAt", "deadlineAt", "content"):
                assert record[key] == confirmed[key]
            assert (await session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="confirmed", content="changed input")).created is False
            assert calls == 0
            if phase == "completed":
                assert saved["status"] == "completed"
                assert saved["output"] == {"text": "committed result"}
                await core.recover()
                assert calls == 0
            else:
                await session.resume()
                assert await asyncio.wait_for(session.submission("confirmed").wait(), 3) == {
                    "status": "completed", "output": {"text": "recovered result"}}
                assert calls == 1
                assert session._stored.input("confirmed")["content"] == "original input"
        finally:
            await core.close()
    asyncio.run(scenario())


ARTIFACT_CHILD = r'''
import asyncio
import json
import sys
from solaris_agent import create_agent_server, define_interactive_channel, define_tool

async def main():
    role = {"model": {"endpoint": "model", "modelId": "text"}, "instructions": "Answer", "sampling": {"maxOutputTokens": 64}, "tools": ["lookup"]}
    async def execute(*_):
        return {"data": {"body": "retained evidence " * 2000}}
    tool = define_tool(name="lookup", description="Fetch evidence", parameters={"type": "object"}, replay="safe", execute=execute)
    channel = define_interactive_channel(name="text", version="1", tools=["lookup"], conversation=role)
    endpoint = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1", "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}]}
    class Model:
        async def stream(self, request):
            if any(message["role"] == "tool" for message in request["payload"]["messages"]):
                print(json.dumps({"confirmed": "tool evidence and paired observation"}), flush=True)
                await asyncio.Event().wait()
            yield {"type": "result", "text": "", "stop": "tool_calls", "toolCalls": [{"id": "provider-call", "name": "lookup", "arguments": "{}"}]}
    core = await create_agent_server(data_dir=sys.argv[1], channels=[channel], endpoints=[endpoint], tools=[tool], implementation_hash="a" * 64, authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model())
    session = await core.create_session(channel="text", session_id="11111111-1111-4111-8111-111111111111", principal={"namespace": "process", "id": "owner", "scope": "test"})
    await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="evidence", content="retain evidence")
    await asyncio.Event().wait()
asyncio.run(main())
'''


def test_sigkill_after_artifact_and_tool_observation_preserves_pair_without_tool_replay(tmp_path):
    from solaris_agent import define_interactive_channel, define_tool
    from solaris_agent.history import read_history
    import hashlib

    async def scenario():
        process = await asyncio.create_subprocess_exec(sys.executable, "-c", ARTIFACT_CHILD, str(tmp_path),
                                                       stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            line = await asyncio.wait_for(process.stdout.readline(), 10)
            assert line, (await process.stderr.read()).decode()
            assert json.loads(line)["confirmed"] == "tool evidence and paired observation"
        finally:
            if process.returncode is None:
                process.send_signal(signal.SIGKILL)
            await process.wait()
        assert process.returncode == -signal.SIGKILL
        executions, requests = 0, 0
        async def execute(*_):
            nonlocal executions
            executions += 1
            return {"data": {"body": "must not replay"}}
        tool = define_tool(name="lookup", description="Fetch evidence", parameters={"type": "object"}, replay="safe", execute=execute)
        role = {"model": {"endpoint": "model", "modelId": "text"}, "instructions": "Answer",
                "sampling": {"maxOutputTokens": 64}, "tools": ["lookup"]}
        channel = define_interactive_channel(name="text", version="1", tools=["lookup"], conversation=role)
        class Model:
            async def stream(self, request):
                nonlocal requests
                requests += 1
                assert len([message for message in request["payload"]["messages"] if message["role"] == "tool"]) == 1
                yield {"type": "result", "text": "recovered answer", "stop": "stop"}
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], endpoints=[ENDPOINT], tools=[tool],
                                         implementation_hash="a" * 64, authorize=lambda _: True,
                                         resolve_credential=lambda *_: "key", protocol=Model())
        try:
            session = await core.open_session(channel="text", session_id=SESSION_ID, principal=OWNER)
            stored = session._stored
            call = next(value for key, value in stored.records.items() if key.startswith("call:"))
            artifact = call["evidence"]["artifact"]
            data = (stored.folder / "artifacts" / (artifact["ref"] + ".json")).read_bytes()
            assert len(data) == artifact["bytes"] and hashlib.sha256(data).hexdigest() == artifact["sha256"]
            conversation = stored.records["conversation:main"]
            messages = read_history(stored.records, {"id": conversation["id"], "count": conversation["messageCount"], "ref": conversation["historyRef"]})
            assert len([message for message in messages if message.get("callId") == "provider-call"]) == 1
            assert executions == requests == 0
            await session.resume()
            assert await asyncio.wait_for(session.submission("evidence").wait(), 3) == {"status": "completed", "output": "recovered answer"}
            assert executions == 0 and requests == 1
        finally:
            await core.close()
    asyncio.run(scenario())
