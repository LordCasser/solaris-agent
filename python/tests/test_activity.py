import asyncio
from functools import wraps
import hashlib
import json
from uuid import uuid4

import pytest
from aiohttp.test_utils import TestClient, TestServer

from solaris_agent import (ServiceError, create_agent_server, define_generation_channel,
                           define_interactive_channel, define_loop_channel, define_tool,
                           define_workflow_channel)
from solaris_agent.http import create_http_app

OWNER = {"namespace": "activity", "id": "owner", "scope": "test"}
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 256}]}
SCHEMA = {"type": "object", "properties": {"result": {"type": "string"}},
          "required": ["result"], "additionalProperties": False}
ROLE = {"model": "model/text", "instructions": "CHILD", "sampling": {"maxOutputTokens": 128},
        "tools": ["lookup"], "end": SCHEMA}
MAIN = {"model": "model/text", "instructions": "PARENT", "sampling": {"maxOutputTokens": 128}}
HASH = "a" * 64


def run_async(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        asyncio.run(function(*args, **kwargs))
    return wrapped


def tool_call(name, arguments, call_id):
    return {"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": call_id, "name": name, "arguments": arguments}]}


def channel():
    return define_interactive_channel(name="chat", version="1", tools=["lookup"], conversation=MAIN,
        delegation={"targets": {"worker": ROLE}, "maxGeneration": 1, "maxChildren": 2},
        limits={"timeoutMs": 30000, "requestTimeoutMs": 30000})


class Model:
    def __init__(self):
        self.parent_stage = 0
        self.child_stage = 0
        self.requests = []

    async def stream(self, request):
        self.requests.append(request)
        messages = request["payload"]["messages"]
        if "PARENT" in messages[0]["content"]:
            self.parent_stage += 1
            if self.parent_stage == 1:
                yield tool_call("conversation_create", json.dumps(
                    {"key": "child", "target": "worker", "material": "child task"}), "create-child")
            else:
                yield {"type": "result", "text": "parent done", "stop": "stop"}
        else:
            self.child_stage += 1
            if self.child_stage == 1:
                yield tool_call("lookup", '{"query":"private query"}', "lookup-call")
            else:
                yield tool_call("end", '{"result":"done"}', "end-call")


@run_async
async def test_interactive_activity_scope_tools_and_current_read_authorization(tmp_path):
    started, release = asyncio.Event(), asyncio.Event()
    allow_read = True

    async def execute(args, _context):
        started.set()
        await release.wait()
        return {"data": {"private": args["query"]}}

    lookup = define_tool(name="lookup", description="lookup", parameters={
        "type": "object", "properties": {"query": {"type": "string"}},
        "required": ["query"], "additionalProperties": False,
    }, execute=execute)

    async def authorize(access):
        if access["action"] == "read" and access.get("tool", {}).get("name") == "lookup":
            return allow_read
        return True

    model = Model()
    core = await create_agent_server(data_dir=tmp_path, channels=[channel()], providers=[PROVIDER],
        registered_tools=[lookup], implementation_hashes={"chat": HASH}, authorize=authorize,
        resolve_credential=lambda *_: "key", protocol=model)
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    try:
        initial = await session.activity()
        root = initial["conversations"][0]
        assert set(initial) == {"sessionId", "commitSeq", "conversations", "requests"}
        assert root["parentConversationId"] is None and root["generation"] == 0
        assert root["status"] == "idle" and root["modelCalls"] == root["toolCalls"] == 0
        assert "role" not in root
        branch_id = (await session.view())["branch"]["branchId"]
        submission = await session.submit(branch_id=branch_id, request_id="run", content="start")
        await started.wait()
        running = await session.activity()
        child = next(item for item in running["conversations"] if item["parentConversationId"] == root["conversationId"])
        assert child["activity"] == "tool" and child["status"] == "working"
        assert any(request["conversationId"] == child["conversationId"] for request in running["requests"])
        scoped = await session.activity(conversation_id=child["conversationId"])
        assert [item["conversationId"] for item in scoped["conversations"]] == [child["conversationId"]]
        assert all(item["conversationId"] == child["conversationId"] for item in scoped["requests"])
        with pytest.raises(ServiceError, match="conversation-not-found"):
            await session.activity(conversation_id=str(uuid4()))

        observer = session.watch(conversation_id=child["conversationId"])
        first = await anext(observer)
        assert first["type"] == "snapshot"
        tool_event = await anext(observer)
        assert tool_event["type"] == "tool" and tool_event["status"] == "running"
        started_at = tool_event["startedAt"]
        assert type(started_at) is int and started_at > 0
        assert set(tool_event) >= {"sessionId", "commitSeq", "conversationId", "turnId", "callRef",
                                   "name", "status", "startedAt", "endedAt", "argsDigest"}
        assert tool_event["argsDigest"] == hashlib.sha256(b'{"query":"private query"}').hexdigest()
        assert not ({"arguments", "evidence", "result", "rawArguments"} & set(tool_event))

        release.set()
        assert (await submission.wait())["status"] == "completed"
        await observer.aclose()
        final = await session.activity()
        assert next(item for item in final["conversations"] if item["conversationId"] == child["conversationId"])["status"] == "completed"
        final_tools = session._activity_state()[2]
        completed_tool = next(event for event in final_tools.values() if event["name"] == "lookup")
        assert completed_tool["status"] == "completed" and completed_tool["startedAt"] == started_at
        facts = await session.tool_facts(request_id="run", conversation_id=child["conversationId"])
        lookup_fact = next(item for item in facts["items"] if item["name"] == "lookup")
        assert lookup_fact["conversationId"] == child["conversationId"]
        assert "investigationRef" not in lookup_fact
        assert (await session.read_tool_value(request_id="run", conversation_id=child["conversationId"],
            call_ref=lookup_fact["callRef"], field="evidence"))["text"] == '{"private":"private query"}'
        with pytest.raises(ServiceError, match="investigation-forbidden"):
            await session.read_tool_value(request_id="run", conversation_id=root["conversationId"],
                call_ref=lookup_fact["callRef"], field="evidence")
        with pytest.raises(ServiceError, match="invalid-fact-scope"):
            await session.tool_facts(request_id="run", conversation_id=child["conversationId"],
                                     investigation_ref="conversation:wrong")
        allow_read = False
        with pytest.raises(ServiceError, match="forbidden"):
            await session.read_tool_value(request_id="run", conversation_id=child["conversationId"],
                call_ref=lookup_fact["callRef"], field="evidence")
        with pytest.raises(ServiceError, match="forbidden"):
            await session.activity(conversation_id=child["conversationId"])
    finally:
        release.set()
        await core.close()


@run_async
async def test_tool_error_result_is_failed_in_activity(tmp_path):
    async def execute(args, _context):
        return {"data": {"private": args["query"]}, "isError": True}

    lookup = define_tool(name="lookup", description="lookup", parameters={
        "type": "object", "properties": {"query": {"type": "string"}},
        "required": ["query"], "additionalProperties": False,
    }, execute=execute)
    core = await create_agent_server(data_dir=tmp_path, channels=[channel()], providers=[PROVIDER],
        registered_tools=[lookup], implementation_hashes={"chat": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=Model())
    try:
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        branch_id = (await session.view())["branch"]["branchId"]
        await (await session.submit(branch_id=branch_id, request_id="error", content="start")).wait()
        events = session._activity_state()[2].values()
        lookup_event = next(event for event in events if event["name"] == "lookup")
        assert lookup_event["startedAt"] is not None and lookup_event["endedAt"] is not None
        assert lookup_event["status"] == "failed"
    finally:
        await core.close()


@run_async
async def test_loop_activity_projects_only_active_or_latest_round(tmp_path):
    second_started, release_second = asyncio.Event(), asyncio.Event()
    samples = 0

    class LoopModel:
        async def stream(self, _request):
            nonlocal samples
            samples += 1
            number = samples
            if number == 2:
                second_started.set()
                await release_second.wait()
            yield {"type": "result", "text": f"answer-{number}", "stop": "stop"}

    async def advance(_checkpoint, context):
        result = await context.request("task", "task", "work")
        if result["status"] == "completed":
            await context.finish(result["text"])

    loop = define_loop_channel(name="activity-loop", version="1", interval_ms=2000,
        configurations={"task": {key: ROLE[key] for key in ("model", "instructions", "sampling")}},
        initial=lambda _value: {}, advance=advance,
        read_output=lambda text, _value: {"text": text})
    core = await create_agent_server(data_dir=tmp_path, channels=[loop], providers=[PROVIDER],
        implementation_hashes={"activity-loop": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=LoopModel())
    try:
        session = await core.create_session(channel="activity-loop", session_id=str(uuid4()), principal=OWNER)
        assert (await session.activity())["requests"] == []
        first = await session.submit(request_id="first", content="round")
        assert (await first.wait())["status"] == "completed"
        first_activity = await session.activity()
        assert len(first_activity["requests"]) == 1
        first_ref = first_activity["requests"][0]["requestRef"]

        await second_started.wait()
        active_activity = await session.activity()
        assert len(active_activity["requests"]) == 1
        second_ref = active_activity["requests"][0]["requestRef"]
        assert second_ref != first_ref and active_activity["requests"][0]["status"] == "running"

        release_second.set()
        active_job = session._stored.job
        if active_job:
            await active_job
        latest_activity = await session.activity()
        assert [item["requestRef"] for item in latest_activity["requests"]] == [second_ref]
    finally:
        release_second.set()
        await core.close()


@run_async
async def test_model_request_without_attempt_is_pending(tmp_path):
    credential_requested, release_credential = asyncio.Event(), asyncio.Event()

    async def resolve_credential(*_args):
        credential_requested.set()
        await release_credential.wait()
        return "key"

    class DirectModel:
        async def stream(self, _request):
            yield {"type": "result", "text": "direct", "stop": "stop"}

    generation = define_generation_channel(name="pending", version="1",
        generate={"model": "model/text", "instructions": "answer", "sampling": {"maxOutputTokens": 128}},
        read_output=lambda text, _: text)
    core = await create_agent_server(data_dir=tmp_path, channels=[generation], providers=[PROVIDER],
        implementation_hashes={"pending": HASH}, authorize=lambda _: True,
        resolve_credential=resolve_credential, protocol=DirectModel())
    try:
        session = await core.create_session(channel="pending", session_id=str(uuid4()), principal=OWNER)
        submission = await session.submit(request_id="pending", content="hello")
        await credential_requested.wait()
        activity = await session.activity()
        assert [item["status"] for item in activity["requests"]] == ["pending"]
        release_credential.set()
        assert (await submission.wait())["status"] == "completed"
    finally:
        release_credential.set()
        await core.close()


@run_async
async def test_workflow_root_investigation_uses_main_job_for_activity(tmp_path):
    model_started, release_model = asyncio.Event(), asyncio.Event()
    started, release = asyncio.Event(), asyncio.Event()

    async def execute(_args, _context):
        started.set()
        await release.wait()
        return {"data": {"private": "result"}}

    lookup = define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                         execute=execute)

    async def advance(_checkpoint, context):
        result = await context.investigate("task", "task", "investigate")
        if result["status"] == "completed":
            await context.finish(result["candidate"]["value"]["result"])

    class HeldWorkflowModel:
        def __init__(self):
            self.child_stage = 0

        async def stream(self, request):
            if "CHILD" in request["payload"]["messages"][0]["content"]:
                self.child_stage += 1
                if self.child_stage == 1:
                    model_started.set()
                    await release_model.wait()
                    yield tool_call("lookup", "{}", "workflow-lookup")
                else:
                    yield tool_call("end", '{"result":"done"}', "workflow-end")
            else:
                yield {"type": "result", "text": "done", "stop": "stop"}

    workflow = define_workflow_channel(name="activity-workflow", version="1", tools=["lookup"],
        configurations={"task": ROLE}, initial=lambda _value: {}, advance=advance,
        read_output=lambda text, _value: {"text": text})
    core = await create_agent_server(data_dir=tmp_path, channels=[workflow], providers=[PROVIDER],
        registered_tools=[lookup], implementation_hashes={"activity-workflow": HASH},
        authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=HeldWorkflowModel())
    try:
        session = await core.create_session(channel="activity-workflow", session_id=str(uuid4()), principal=OWNER)
        branch_id = (await session.view())["branch"]["branchId"]
        submission = await session.submit(branch_id=branch_id, request_id="workflow", content="start")
        await model_started.wait()
        model_snapshot = await session.activity()
        investigation = next(item for item in model_snapshot["conversations"]
                             if item["parentConversationId"] is None)
        assert investigation["status"] == "working" and investigation["activity"] == "model"
        assert any(request["status"] == "running" and
                   request["conversationId"] == investigation["conversationId"]
                   for request in model_snapshot["requests"])
        release_model.set()
        await started.wait()
        snapshot = await session.activity()
        investigation = next(item for item in snapshot["conversations"]
                             if item["parentConversationId"] is None)
        assert investigation["status"] == "working" and investigation["activity"] == "tool"
        tool_event = next(event for event in session._activity_state()[2].values()
                          if event["name"] == "lookup")
        assert tool_event["status"] == "running"
        assert any(request["status"] == "completed" and
                   request["conversationId"] == investigation["conversationId"]
                   for request in snapshot["requests"])
        release.set()
        result = await submission.wait()
        assert result["status"] == "completed", result
        completed = await session.activity()
        investigation = next(item for item in completed["conversations"]
                             if item["conversationId"] == investigation["conversationId"])
        assert investigation["status"] == "completed"
    finally:
        release_model.set()
        release.set()
        await core.close()


@run_async
async def test_workflow_watch_reports_accepted_result_preview_clear_while_advance_waits(tmp_path):
    accepted, release_advance = asyncio.Event(), asyncio.Event()

    async def advance(_checkpoint, context):
        result = await context.request("task", "task", "work")
        if result["status"] == "completed":
            accepted.set()
            await release_advance.wait()
            await context.finish(result["text"])

    class Model:
        async def stream(self, _request):
            yield {"type": "delta", "kind": "reasoning", "text": "checking"}
            yield {"type": "result", "text": "ready", "stop": "stop"}

    workflow = define_workflow_channel(name="accepted-preview", version="1",
        configurations={"task": {key: ROLE[key] for key in ("model", "instructions", "sampling")} },
        initial=lambda _value: {}, advance=advance, read_output=lambda text, _: text)
    core = await create_agent_server(data_dir=tmp_path, channels=[workflow], providers=[PROVIDER],
        implementation_hashes={"accepted-preview": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=Model())
    try:
        session = await core.create_session(channel="accepted-preview", session_id=str(uuid4()), principal=OWNER)
        observer = session.watch()
        assert (await anext(observer))["type"] == "snapshot"
        events = []
        async def collect_clear():
            async with asyncio.timeout(5):
                while True:
                    event = await anext(observer)
                    events.append(event)
                    if (event["type"] == "activity" and not event.get("partials") and
                            any(request["status"] == "completed" for request in event["requests"])):
                        return
        collector = asyncio.create_task(collect_clear())
        branch_id = (await session.view())["branch"]["branchId"]
        submission = await session.submit(branch_id=branch_id, request_id="accepted", content="start")
        await accepted.wait()
        await collector
        stored = session._stored
        sequence = stored.journal.seq
        assert stored.partials == {}
        assert any(event["type"] == "delta" and event["delta"]["kind"] == "reasoning"
                   and event["conversationId"] is None and event["turnId"] is None for event in events)
        assert stored.journal.seq == sequence
        release_advance.set()
        assert await submission.wait() == {"status": "completed", "output": "ready"}
        await observer.aclose()
    finally:
        release_advance.set()
        await core.close()


@run_async
async def test_main_input_watch_partial_and_delta_have_exact_projection(tmp_path):
    entered, release = asyncio.Event(), asyncio.Event()

    class StreamingModel:
        async def stream(self, _request):
            yield {"type": "delta", "kind": "reasoning", "text": "thinking"}
            entered.set()
            await release.wait()
            yield {"type": "delta", "kind": "text", "text": "answer"}
            yield {"type": "result", "text": "answer", "stop": "stop"}

    core = await create_agent_server(data_dir=tmp_path, channels=[channel()], providers=[PROVIDER],
        registered_tools=[define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                                      execute=lambda *_: {"data": {}})],
        implementation_hashes={"chat": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=StreamingModel())
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    observer = None
    try:
        branch_id = (await session.view())["branch"]["branchId"]
        submission = await session.submit(branch_id=branch_id, request_id="partial", content="start")
        await entered.wait()
        observer = session.watch(request_id="partial")
        initial = await anext(observer)
        assert initial["type"] == "snapshot"
        assert "partials" not in initial
        partial = initial["partial"]
        assert set(partial) == {"turnId", "requestRef", "attempt", "messageId", "text", "blocks"}
        activity = await session.activity()
        assert set(activity["partials"][0]) == {"requestRef", "attempt", "conversationId", "turnId", "blocks"}
        release.set()
        deltas = []
        async for event in observer:
            if event["type"] == "delta":
                deltas.append(event["delta"])
        assert deltas
        assert all(set(delta) == {"turnId", "requestRef", "attempt", "messageId", "text", "kind", "blockIndex", "sequence"}
                   for delta in deltas)
        assert await submission.wait() == {"status": "completed", "output": "answer"}
    finally:
        release.set()
        if observer is not None:
            await observer.aclose()
        await core.close()


@run_async
async def test_cold_open_without_turn_keeps_root_idle(tmp_path):
    chat = channel()
    core = await create_agent_server(data_dir=tmp_path, channels=[chat], providers=[PROVIDER],
        registered_tools=[define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                                      execute=lambda *_: {"data": {}})],
        implementation_hashes={"chat": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=Model())
    session_id = str(uuid4())
    await core.create_session(channel="chat", session_id=session_id, principal=OWNER)
    await core.close()

    reopened = await create_agent_server(data_dir=tmp_path, channels=[chat], providers=[PROVIDER],
        registered_tools=[define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                                      execute=lambda *_: {"data": {}})],
        implementation_hashes={"chat": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=Model())
    try:
        session = await reopened.open_session(channel="chat", session_id=session_id, principal=OWNER)
        conversation = (await session.activity())["conversations"][0]
        assert conversation["turnId"] is None and conversation["status"] == "idle"
    finally:
        await reopened.close()


@run_async
async def test_http_activity_and_session_events_with_invalid_scope(tmp_path):
    model = Model()
    core = await create_agent_server(data_dir=tmp_path, channels=[channel()], providers=[PROVIDER],
        registered_tools=[define_tool(name="lookup", description="lookup", parameters={"type": "object"},
                                      execute=lambda *_: {"data": {}})],
        implementation_hashes={"chat": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=model)
    client = TestClient(TestServer(create_http_app(core, lambda _request: OWNER)))
    await client.start_server()
    try:
        path = f"/channels/chat/sessions/{uuid4()}"
        assert (await client.put(path, json={})).status == 201
        response = await client.get(path + "/activity")
        assert response.status == 200
        snapshot = await response.json()
        assert snapshot["conversations"] and snapshot["sessionId"] == path.rsplit("/", 1)[-1]
        bad = await client.get(path + "/activity?unexpected=1")
        assert bad.status == 400 and (await bad.json())["error"]["code"] == "invalid-activity-scope"
        bad = await client.get(path + "/events?conversationId=missing")
        assert bad.status == 404 and (await bad.json())["error"]["code"] == "conversation-not-found"
    finally:
        await client.close()
        await core.close()


@run_async
async def test_cold_attempt_without_result_is_unknown_and_direct_request_has_no_conversation(tmp_path):
    entered, release = asyncio.Event(), asyncio.Event()
    async def execute(_args, _context):
        entered.set()
        await release.wait()
        return {"data": "done"}

    held_lookup = define_tool(name="lookup", description="lookup", parameters={"type": "object"}, execute=execute)

    class HeldModel:
        def __init__(self):
            self.parent_model = Model()
        async def stream(self, request):
            if "CHILD" in request["payload"]["messages"][0]["content"]:
                yield tool_call("lookup", "{}", "held-lookup")
            else:
                async for event in self.parent_model.stream(request):
                    yield event

    core = await create_agent_server(data_dir=tmp_path, channels=[channel()], providers=[PROVIDER],
        registered_tools=[held_lookup], implementation_hashes={"chat": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=HeldModel())
    session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
    sid = session.session_id
    try:
        branch_id = (await session.view())["branch"]["branchId"]
        await session.submit(branch_id=branch_id, request_id="unknown", content="start")
        await entered.wait()
    finally:
        await core.close()
        release.set()

    reopened_model = Model()
    reopened = await create_agent_server(data_dir=tmp_path, channels=[channel()], providers=[PROVIDER],
        registered_tools=[held_lookup], implementation_hashes={"chat": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=reopened_model)
    try:
        session = await reopened.open_session(channel="chat", session_id=sid, principal=OWNER)
        activity = await session.activity()
        tools = list(session._activity_state()[2].values())
        assert any(event["name"] == "lookup" and event["status"] == "unknown" for event in tools)
        assert reopened_model.requests == []
    finally:
        await reopened.close()

    class DirectModel:
        async def stream(self, _request):
            yield {"type": "result", "text": "direct", "stop": "stop"}

    generation = define_generation_channel(name="direct", version="1",
        generate={"model": "model/text", "instructions": "answer", "sampling": {"maxOutputTokens": 128}},
        read_output=lambda text, _: text)
    core = await create_agent_server(data_dir=tmp_path / "direct", channels=[generation], providers=[PROVIDER],
        implementation_hashes={"direct": HASH}, authorize=lambda _: True,
        resolve_credential=lambda *_: "key", protocol=DirectModel())
    try:
        session = await core.create_session(channel="direct", session_id=str(uuid4()), principal=OWNER)
        await (await session.submit(request_id="request", content="hello")).wait()
        direct = await session.activity()
        assert not direct["conversations"] and direct["requests"]
        assert all(request["conversationId"] is None for request in direct["requests"])
        assert (await session.find_input("request"))["progress"]["phase"] == "completed"
    finally:
        await core.close()
