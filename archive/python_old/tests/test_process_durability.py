import asyncio
import json
import signal
import sys

import pytest

from solaris_agent import create_agent_server, define_generation_channel


OWNER = {"namespace": "process", "id": "owner", "scope": "test"}
SESSION_ID = "11111111-1111-4111-8111-111111111111"
PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}],
}


def channel():
    return define_generation_channel(
        name="text", version="1",
        generate={"model": "model/text",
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
        generate={"model": "model/text",
                  "instructions": "Answer", "sampling": {"maxOutputTokens": 128}},
        read_output=lambda text, _input: {"text": text})
    provider = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
                "auth": {"scheme": "bearer", "credentialRef": "key"},
                "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}]}
    owner = {"namespace": "process", "id": "owner", "scope": "test"}
    core = await create_agent_server(
        data_dir=directory, channels=[channel], providers=[provider], implementation_hashes={channel.name: "a" * 64 for channel in [channel]},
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
            data_dir=tmp_path, channels=[channel()], providers=[PROVIDER], implementation_hashes={channel.name: "a" * 64 for channel in [channel()]},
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
    role = {"model": "model/text", "instructions": "Answer", "sampling": {"maxOutputTokens": 64}, "tools": ["lookup"]}
    async def execute(*_):
        return {"data": {"body": "retained evidence " * 2000}}
    tool = define_tool(name="lookup", description="Fetch evidence", parameters={"type": "object"}, replay="safe", execute=execute)
    channel = define_interactive_channel(name="text", version="1", tools=["lookup"], conversation=role)
    provider = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1", "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}]}
    class Model:
        async def stream(self, request):
            if any(message["role"] == "tool" for message in request["payload"]["messages"]):
                print(json.dumps({"confirmed": "tool evidence and paired observation"}), flush=True)
                await asyncio.Event().wait()
            yield {"type": "result", "text": "", "stop": "tool_calls", "toolCalls": [{"id": "provider-call", "name": "lookup", "arguments": "{}"}]}
    core = await create_agent_server(data_dir=sys.argv[1], channels=[channel], providers=[provider], registered_tools=[tool], implementation_hashes={channel.name: "a" * 64 for channel in [channel]}, authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model())
    session = await core.create_session(channel="text", session_id="11111111-1111-4111-8111-111111111111", principal={"namespace": "process", "id": "owner", "scope": "test"})
    await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="evidence", content="retain evidence")
    await asyncio.Event().wait()
asyncio.run(main())
'''


TOOL_BATCH_CHILD = r'''
import asyncio
import json
import pathlib
import sys
from solaris_agent import create_agent_server, define_interactive_channel, define_tool

async def main():
    directory, mode = sys.argv[1:]
    marks = pathlib.Path(directory) / "markers"
    role = {"model": "model/text", "instructions": "Answer", "sampling": {"maxOutputTokens": 64}, "tools": ["lookup"]}
    async def execute(*_):
        with marks.open("a") as stream:
            stream.write("execute\n")
        return {"data": {"ok": True}}
    tool = define_tool(name="lookup", description="Fetch evidence", parameters={"type": "object"}, replay="safe", execute=execute)
    channel = define_interactive_channel(name="text", version="1", tools=["lookup"], conversation=role)
    provider = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1", "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}]}
    class Model:
        async def stream(self, request):
            messages = request["payload"]["messages"]
            has_tool = any(message["role"] == "tool" for message in messages)
            with marks.open("a") as stream:
                stream.write(("with-tools" if has_tool else "no-tools") + "\n")
            if has_tool:
                yield {"type": "result", "text": "recovered answer", "stop": "stop"}
            else:
                yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "provider-call", "name": "lookup", "arguments": "{}"}]}
    core = await create_agent_server(data_dir=directory, channels=[channel], providers=[provider], registered_tools=[tool], implementation_hashes={channel.name: "a" * 64}, authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model())
    session = await core.open_session(channel="text", session_id="11111111-1111-4111-8111-111111111111", principal={"namespace": "process", "id": "owner", "scope": "test"}) if mode == "resume" else await core.create_session(channel="text", session_id="11111111-1111-4111-8111-111111111111", principal={"namespace": "process", "id": "owner", "scope": "test"})
    if mode == "start":
        original = session._stored.journal._append
        def partial_tool_batch(data):
            if b'"call:' in data:
                with open(sys.argv[1] + "/partial", "wb") as marker:
                    marker.write(b"started")
                    marker.flush()
                original(data[:len(data)//2])
                session._stored.journal._handle.flush()
                with open(sys.argv[1] + "/partial", "ab") as marker:
                    marker.write(b"-written")
                import time
                while True:
                    time.sleep(1)
            original(data)
        session._stored.journal._append = partial_tool_batch
        await session.submit(branch_id=(await session.view())["branch"]["branchId"], request_id="evidence", content="retain evidence")
        await asyncio.Event().wait()
    else:
        await session.resume()
        receipt = await session.submission("evidence").wait()
        print(json.dumps(receipt), flush=True)
        await core.close()

asyncio.run(main())
'''


def test_sigkill_during_tool_batch_append_recovers_saved_model_result_once(tmp_path):
    async def scenario():
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-c", TOOL_BATCH_CHILD, str(tmp_path), "start",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            for _ in range(200):
                if (tmp_path / "partial").exists():
                    break
                await asyncio.sleep(0.05)
            assert (tmp_path / "partial").read_text() == "started-written"
        finally:
            if process.returncode is None:
                process.send_signal(signal.SIGKILL)
            await process.wait()
        assert process.returncode == -signal.SIGKILL

        resumed = await asyncio.create_subprocess_exec(
            sys.executable, "-c", TOOL_BATCH_CHILD, str(tmp_path), "resume",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            line = await asyncio.wait_for(resumed.stdout.readline(), 10)
            assert line, (await resumed.stderr.read()).decode()
            assert json.loads(line) == {"status": "completed", "output": "recovered answer"}
            await asyncio.wait_for(resumed.wait(), 10)
        finally:
            if resumed.returncode is None:
                resumed.kill()
                await resumed.wait()
        markers = (tmp_path / "markers").read_text().splitlines()
        assert markers.count("no-tools") == 1
        assert markers.count("with-tools") == 1
        assert markers.count("execute") == 1
    asyncio.run(scenario())


def test_sigkill_after_artifact_and_tool_observation_preserves_pair_without_tool_replay(tmp_path):
    from solaris_agent import define_interactive_channel, define_tool
    from solaris_agent.core.context import read_history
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
        role = {"model": "model/text", "instructions": "Answer",
                "sampling": {"maxOutputTokens": 64}, "tools": ["lookup"]}
        channel = define_interactive_channel(name="text", version="1", tools=["lookup"], conversation=role)
        class Model:
            async def stream(self, request):
                nonlocal requests
                requests += 1
                assert len([message for message in request["payload"]["messages"] if message["role"] == "tool"]) == 1
                yield {"type": "result", "text": "recovered answer", "stop": "stop"}
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[PROVIDER], registered_tools=[tool],
                                         implementation_hashes={channel.name: "a" * 64 for channel in [channel]}, authorize=lambda _: True,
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
