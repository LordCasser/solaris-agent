import asyncio
from functools import wraps
from uuid import uuid4

import pytest

from solaris_agent import (ServiceError, create_agent_server, define_interactive_channel,
                           define_tool)

OWNER = {"namespace": "context-budget", "id": "owner", "scope": "test"}
HASH_A, HASH_B = "a" * 64, "b" * 64
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "small", "contextTokens": 4096, "maxOutputTokens": 1024},
                       {"id": "large", "contextTokens": 16384, "maxOutputTokens": 1024}]}


def run_async(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        asyncio.run(function(*args, **kwargs))
    return wrapped


def channel(*, version="1", model="model/small", headroom=256):
    return define_interactive_channel(
        name="chat", version=version, tools=["lookup"],
        conversation={"model": model, "instructions": "Answer", "sampling": {"maxOutputTokens": 128}},
        limits={"headroomTokens": headroom},
        configuration={"conversations": {"main": {
            "model": ["model/small", "model/large"], "maxOutputTokens": {"min": 1, "max": 1024},
        }}},
    )


def lookup_tool():
    return define_tool(name="lookup", description="Lookup data.", parameters={
        "type": "object", "properties": {"query": {"type": "string"}},
        "required": ["query"], "additionalProperties": False,
    }, execute=lambda *_: {"data": {"ok": True}})


class HeldProtocol:
    def __init__(self):
        self.entered, self.release = asyncio.Event(), asyncio.Event()
        self.requests = []

    async def stream(self, request):
        self.requests.append(request)
        self.entered.set()
        await self.release.wait()
        yield {"type": "usage", "usage": {"input": 3, "output": 2}, "finalFields": ["input", "output"]}
        yield {"type": "result", "text": "done", "stop": "stop"}


class ImmediateProtocol:
    def __init__(self):
        self.requests = []

    async def stream(self, request):
        self.requests.append(request)
        yield {"type": "usage", "usage": {"input": 2, "output": 1}, "finalFields": ["input", "output"]}
        yield {"type": "result", "text": "done", "stop": "stop"}


@run_async
async def test_context_reads_frozen_running_request_estimate_and_tool_schema(tmp_path):
    protocol = HeldProtocol()
    allow_read = True

    async def authorize(access):
        return allow_read or access["action"] != "read"

    core = await create_agent_server(
        data_dir=tmp_path, channels=[channel(headroom=700)], providers=[PROVIDER], registered_tools=[lookup_tool()],
        implementation_hashes={"chat": HASH_A}, authorize=authorize,
        resolve_credential=lambda *_: "key", protocol=protocol,
    )
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    try:
        branch = (await session.view())["branch"]
        await session.configure(values={
            "conversations": {"main": {"model": "model/large", "maxOutputTokens": 300}},
        }, branch_id=branch["branchId"])
        receipt = await session.submit(branch_id=branch["branchId"], request_id="running", content="estimate this")
        await asyncio.wait_for(protocol.entered.wait(), 3)
        request = session._stored.records["request:" + session._stored.records["conversation:main"]["turn"]["request"].removeprefix("request:")]
        request_ref = request["requestRef"]
        frozen_payload = protocol.requests[0]["payload"]
        assert any(tool["name"] == "lookup" and tool["parameters"]["properties"]["query"]["type"] == "string"
                   for tool in frozen_payload["tools"])
        before_seq = session._stored.journal.seq

        context = await session.context(request_ref)
        assert set(context) == {"sessionId", "requestRef", "commitSeq", "model", "contextTokens",
                                "estimatedInputTokens", "reservedOutputTokens", "headroomTokens",
                                "remainingInputTokens"}
        assert context["model"] == "model/large"
        assert context["contextTokens"] == 16384
        assert context["estimatedInputTokens"] == request["estimatedInputTokens"]
        assert context["reservedOutputTokens"] == frozen_payload["maxOutputTokens"] == 300
        assert context["headroomTokens"] == 700
        assert context["remainingInputTokens"] == max(0, 16384 - request["estimatedInputTokens"] - 300 - 700)
        assert context["commitSeq"] == before_seq == session._stored.journal.seq
        assert len(protocol.requests) == 1

        allow_read = False
        with pytest.raises(ServiceError) as denied:
            await session.context(request_ref)
        assert denied.value.code == "forbidden"
        with pytest.raises(ServiceError) as unknown_denied:
            await session.context("unknown-ref")
        assert unknown_denied.value.code == "forbidden"
        allow_read = True

        protocol.release.set()
        assert await receipt.wait() == {"status": "completed", "output": "done"}
        usage = await session.usage(request_id="running")
        assert usage["totals"]["tokens"]["total"] == 5
        assert context["estimatedInputTokens"] != usage["totals"]["tokens"]["total"]
        with pytest.raises(ServiceError) as missing:
            await session.context("unknown-ref")
        assert (missing.value.code, missing.value.status) == ("request-not-found", 404)
        with pytest.raises(ServiceError) as invalid:
            await session.context("")
        assert invalid.value.code == "invalid-context-scope"
    finally:
        protocol.release.set()
        await core.close()


@run_async
async def test_context_uses_each_requests_original_binding_after_rebind(tmp_path):
    protocol = ImmediateProtocol()
    first_channel = channel(model="model/small", headroom=256)
    core = await create_agent_server(
        data_dir=tmp_path, channels=[first_channel], providers=[PROVIDER], registered_tools=[lookup_tool()],
        implementation_hashes={"chat": HASH_A}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=protocol,
    )
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    try:
        branch = (await session.view())["branch"]
        first = await session.submit(branch_id=branch["branchId"], request_id="before", content="old binding")
        assert (await first.wait())["status"] == "completed"
        safe_point = (await session.safe_points())["items"][-1]
        old_submission = session._stored.input("before")["submissionId"]
        old_ref = next(request["requestRef"] for key, request in session._stored.records.items()
                       if key.startswith("request:") and request["owner"].get("submissionId") == old_submission)

        core._channels["chat"] = channel(version="2", model="model/large", headroom=768)
        core._implementation_hashes["chat"] = HASH_B
        expected_head = (await session.view())["branch"]
        await session.rebind(expected_head=expected_head, implementation_hash=HASH_B)
        new_branch = (await session.view())["branch"]
        second = await session.submit(branch_id=new_branch["branchId"], request_id="after", content="new binding")
        assert (await second.wait())["status"] == "completed"
        await session.rewind(operation_id="rewind-context", point_id=safe_point["pointId"],
                             expected_head=(await session.view())["branch"])
        new_submission = session._stored.input("after")["submissionId"]
        new_ref = next(request["requestRef"] for key, request in session._stored.records.items()
                       if key.startswith("request:") and request["owner"].get("submissionId") == new_submission)

        old_context = await session.context(old_ref)
        new_context = await session.context(new_ref)
        assert (old_context["model"], old_context["contextTokens"], old_context["headroomTokens"]) == (
            "model/small", 4096, 256)
        assert (new_context["model"], new_context["contextTokens"], new_context["headroomTokens"]) == (
            "model/large", 16384, 768)
        assert old_context["requestRef"] == old_ref and new_context["requestRef"] == new_ref
        assert len(protocol.requests) == 2
        await core.close()

        reopened_protocol = ImmediateProtocol()
        reopened = await create_agent_server(
            data_dir=tmp_path, channels=[channel(version="2", model="model/large", headroom=768)],
            providers=[PROVIDER], registered_tools=[lookup_tool()], implementation_hashes={"chat": HASH_B},
            authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=reopened_protocol,
        )
        try:
            reopened_session = await reopened.open_session(channel="chat", session_id=session.session_id, principal=OWNER)
            assert await reopened_session.context(old_ref) == old_context
            assert await reopened_session.context(new_ref) == new_context
            assert reopened_protocol.requests == []
        finally:
            await reopened.close()
    finally:
        await core.close()
