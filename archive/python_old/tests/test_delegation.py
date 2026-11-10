import asyncio
import json
from uuid import uuid4

import pytest

from solaris_agent import create_agent_server, define_interactive_channel, define_workflow_channel, define_tool, ServiceError
from solaris_agent.core import _validate
from solaris_agent.config import clone
from solaris_agent.core.storage.timeline import overlay

OWNER = {"namespace": "delegation", "id": "owner", "scope": "test"}
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://invalid.test/v1", "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 100000, "maxOutputTokens": 256}]}
SCHEMA = {"type": "object", "properties": {"result": {"type": "string"}}, "required": ["result"], "additionalProperties": False}
ROLE = {"model": "model/text", "instructions": "CHILD", "sampling": {"maxOutputTokens": 256}, "end": SCHEMA}
MAIN = {k: v for k, v in {**ROLE, "instructions": "PARENT"}.items() if k != "end"}


def call(name, args, identifier=None):
    return {"id": identifier or str(uuid4()), "name": name, "arguments": json.dumps(args)}


def response(*calls):
    return {"type": "result", "text": "", "stop": "tools", "toolCalls": list(calls)}


def receipts(payload):
    return [json.loads(m["content"]) for m in payload["messages"] if m["role"] == "tool" and m["content"].startswith("{")]


def definition(kind="interactive", targets=None, depth=1, maximum=8, tools=(), main=None):
    kwargs = dict(name="delegation", version="1", tools=tools,
                  delegation=dict(targets=targets or {"worker": ROLE}, maxGeneration=depth, maxChildren=maximum),
                  limits=dict(timeoutMs=10000, requestTimeoutMs=6000, maxModelCalls=20, maxToolCalls=40))
    if kind == "interactive":
        return define_interactive_channel(conversation=main or MAIN, **kwargs)
    async def advance(_, ctx):
        result = await ctx.investigate("parent", "parent", "root task")
        if result["status"] == "completed":
            await ctx.finish("done")
    return define_workflow_channel(configurations={"parent": main or {**ROLE, "instructions": "PARENT"}}, initial=lambda _: {}, advance=advance, read_output=lambda text, _: text, **kwargs)


async def setup(tmp_path, model, channel=None, **options):
    registered_tools = options.pop("tools", ())
    core = await create_agent_server(data_dir=tmp_path, channels=[channel or definition()], providers=[PROVIDER], implementation_hashes={channel.name: "d"*64 for channel in [channel or definition()]}, authorize=options.pop("authorize", lambda _: True), resolve_credential=lambda *_: "key", protocol=model, registered_tools=registered_tools, **options)
    handle = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
    await handle.submit(request_id="run", content="root task", branch_id=(await handle.view())["branch"]["branchId"])
    return core, handle


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(.005)


@pytest.mark.parametrize("kind", ["interactive", "workflow"])
def test_parallel_send_idle_ask_and_main_stream_isolation(tmp_path, kind):
    async def scenario():
        release = asyncio.Event()
        release_after_delta = asyncio.Event()
        started = set()
        parent_stage = 0
        requests = []
        class Model:
            async def stream(self, request):
                nonlocal parent_stage
                payload = request["payload"]
                requests.append(payload)
                if "inquiry" in payload["messages"][-2].get("content", ""):
                    assert not payload.get("tools")
                    yield {"type": "delta", "kind": "reasoning", "text": "ask reasoning"}
                    yield {"type": "result", "text": "child result verified", "stop": "stop"}
                    return
                if "PARENT" in payload["messages"][0]["content"]:
                    parent_stage += 1
                    saved = receipts(payload)
                    ids = [v["conversationId"] for v in saved if "conversationId" in v][:2]
                    if parent_stage == 1:
                        yield response(call("conversation_create", dict(key="a", target="worker", material="A")), call("conversation_create", dict(key="b", target="worker", material="B")))
                    elif parent_stage == 2:
                        await until(lambda: len(started) == 2)
                        yield response(call("conversation_message", dict(mode="send", conversationId=ids[0], content="Additional evidence")))
                    elif parent_stage == 3:
                        yield response(call("conversation_observe", dict(conversationIds=ids, wait=True)))
                    elif parent_stage == 4:
                        yield response(call("conversation_message", dict(mode="ask", conversationId=ids[0], content="What did you establish?")))
                    else:
                        assert saved[-1]["answer"] == "child result verified"
                        yield response(call("end", {"result": "done"})) if kind == "workflow" else {"type": "result", "text": "done", "stop": "stop"}
                else:
                    material = payload["messages"][1]["content"]
                    started.add(material)
                    await release.wait()
                    yield {"type": "delta", "kind": "reasoning" if material.endswith("A") else "text",
                           "text": "private child text"}
                    await release_after_delta.wait()
                    yield response(call("end", {"result": material}))
        core, handle = await setup(tmp_path, Model(), definition(kind))
        observer = handle.watch()
        try:
            assert (await anext(observer))["type"] == "snapshot"
            deltas = []
            async def collect_child_deltas():
                async with asyncio.timeout(5):
                    while len({event["conversationId"] for event in deltas}) < 2:
                        event = await anext(observer)
                        if event["type"] == "delta":
                            deltas.append(event)
            collect = asyncio.create_task(collect_child_deltas())
            await until(lambda: any(k.startswith("call:") and c["name"] == "conversation_observe" and "prepared" in c for k, c in handle._stored.records.items()))
            count = len(requests)
            await asyncio.sleep(.05)
            assert len(requests) == count
            assert parent_stage == 3
            assert core._tool_permits.semaphore._value == 4
            release.set()
            await collect
            assert {event["delta"]["kind"] for event in deltas} == {"reasoning", "text"}
            assert handle._stored.partial is None
            scoped_id = deltas[0]["conversationId"]
            sibling_id = next(event["conversationId"] for event in deltas
                              if event["conversationId"] != scoped_id)
            scoped = handle.watch(conversation_id=scoped_id)
            scoped_snapshot = await anext(scoped)
            assert [item["conversationId"] for item in scoped_snapshot["conversations"]] == [scoped_id]
            assert scoped_snapshot["partials"] and all(item["conversationId"] == scoped_id
                                                        for item in scoped_snapshot["partials"])
            assert sibling_id not in {item["conversationId"] for item in scoped_snapshot["partials"]}
            await scoped.aclose()
            release_after_delta.set()
            async with asyncio.timeout(5):
                while True:
                    event = await anext(observer)
                    if event["type"] == "delta":
                        ask = next((value for key, value in handle._stored.records.items()
                                    if key.startswith("request:") and value.get("requestRef") == event["delta"]["requestRef"]), None)
                        if ask and ask.get("purpose") == "ask":
                            assert event["delta"]["kind"] == "reasoning"
                            break
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            children = [c for k, c in handle._stored.records.items() if k.startswith("conversation:") and c.get("parent")]
            assert len(children) == 2 and all(c["turn"]["terminal"]["status"] == "completed" for c in children)
            inbox = [v for k, v in handle._stored.records.items() if k.startswith("inbox:")]
            assert len(inbox) == 1 and inbox[0]["delivery"] == "consumed"
            assert any("Additional evidence" in str(p["messages"]) for p in requests if "CHILD" in p["messages"][0]["content"])
            if kind == "interactive":
                page = await handle.messages(branch_id=(await handle.view())["branch"]["branchId"])
                assert "private child text" not in str(page)
            usage = await handle.usage(request_id="run")
            assert usage["totals"]["attempts"] == len(requests)
            assert any(group["purpose"] == "ask" for group in usage["byPurpose"])
            root = next(c for k,c in handle._stored.records.items() if k.startswith("conversation:") and not c.get("parent"))
            assert root["turn"]["modelCalls"] == parent_stage + 1
            _validate(handle._stored.records)
            child = children[0]
            invalid = []
            for field, value in (("generation", 0), ("id", str(uuid4())), ("tools", [*child["tools"], "undeclared"])):
                invalid.append(("conversation:"+child["key"], {**child, field: value}))
            deadline = clone(child)
            deadline["turn"]["deadlineAt"] += 1
            invalid.append(("conversation:"+child["key"], deadline))
            invalid.append(("inbox:"+inbox[0]["messageId"], {**inbox[0], "delivery": "pending"}))
            sequence = handle._stored.journal.seq
            for key, value in invalid:
                changes = [{"id": key, "value": value}]
                with pytest.raises(ServiceError, match="corrupt-session"):
                    _validate(overlay(handle._stored.records, changes), handle._stored.records)
                with pytest.raises(ServiceError, match="corrupt-session"):
                    handle._stored.journal._prepare(changes)
            assert handle._stored.journal.seq == sequence
        finally:
            release.set()
            release_after_delta.set()
            await observer.aclose()
            await core.close()
    asyncio.run(scenario())


def test_interactive_child_tool_facts_use_child_turn_and_identity(tmp_path):
    async def scenario():
        child_requests = 0
        class Model:
            async def stream(self, request):
                nonlocal child_requests
                system = request["payload"]["messages"][0]["content"]
                saved = receipts(request["payload"])
                if "PARENT" in system:
                    if not any("conversationId" in item for item in saved):
                        yield response(call("conversation_create", dict(key="worker", target="worker", material="child task")))
                    else:
                        yield {"type": "result", "text": "parent done", "stop": "stop"}
                else:
                    child_requests += 1
                    if child_requests == 1:
                        yield response(call("lookup", {"query": "child"}))
                    else:
                        yield response(call("end", {"result": "child done"}))

        lookup = define_tool(name="lookup", description="Lookup", parameters={"type": "object"},
                             execute=lambda args, _context: {"data": {"found": args["query"]}})
        child_role = {**ROLE, "tools": ["lookup"]}
        channel = definition(tools=["lookup"], targets={"worker": child_role})
        core = await setup(tmp_path, Model(), channel, tools=[lookup])
        # setup has already accepted the root input; wait for the parent and child to settle.
        try:
            assert await asyncio.wait_for(core[1].submission("run").wait(), 5) == {
                "status": "completed", "output": "parent done"}
            handle = core[1]
            child = next(value for key, value in handle._stored.records.items()
                         if key.startswith("conversation:") and value.get("parent"))
            facts = await handle.tool_facts(request_id="run", conversation_id=child["id"])
            assert {item["name"] for item in facts["items"]} == {"lookup", "end"}
            assert all(item["conversationId"] == child["id"] for item in facts["items"])
            assert all(item["submissionId"] == handle._stored.input("run")["submissionId"]
                       for item in facts["items"])
        finally:
            await core[0].close()
    asyncio.run(scenario())


def test_depth_is_hidden_and_child_tools_do_not_inherit_parent_selection(tmp_path):
    async def scenario():
        events = []
        contexts = []
        class Model:
            async def stream(self, request):
                p = request["payload"]
                if "PARENT" in p["messages"][0]["content"]:
                    if not receipts(p):
                        yield response(call("conversation_create", dict(key="child", target="worker", material="work")))
                    elif not any("items" in value for value in receipts(p)):
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        yield {"type": "result", "text": "done", "stop": "stop"}
                else:
                    names = [tool["name"] for tool in p.get("tools", [])]
                    assert "conversation_create" not in names
                    events.append(names)
                    if not any(m["role"] == "tool" for m in p["messages"]):
                        assert "write" in names and "read" in names
                        yield response(call("write", {}))
                    else:
                        assert "ok" in str(p["messages"])
                        yield response(call("end", {"result": "done"}))
        def execute(_arguments, context):
            contexts.append(context.copy())
            return {"data": "ok"}
        tools = [define_tool(name=name, description=name, parameters={"type": "object"}, execute=execute) for name in ("read", "write")]
        channel = definition(tools=["read", "write"], main={**MAIN, "tools": ["read"]}, targets={"worker": {**ROLE, "tools": ["read", "write"]}})
        core, handle = await setup(tmp_path, Model(), channel, tools=tools, max_concurrent_requests=1, max_concurrent_tools=1)
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            assert events
            assert len([c for k, c in handle._stored.records.items() if k.startswith("conversation:") and c.get("parent")]) == 1
            assert contexts[0]["generation"] == 1
            assert contexts[0]["parentConversationId"] == handle._stored.records["conversation:main"]["id"]
            assert contexts[0]["configurationKey"] == "delegate:worker"
        finally:
            await core.close()
    asyncio.run(scenario())


def test_recursive_child_can_ask_idle_parent_without_model_permit_deadlock(tmp_path):
    async def scenario():
        generations = set()
        class Model:
            async def stream(self, request):
                p = request["payload"]
                system = p["messages"][0]["content"]
                if "inquiry" in p["messages"][-2].get("content", ""):
                    yield {"type": "result", "text": "authorized answer", "stop": "stop"}
                    return
                saved = receipts(p)
                tools = [t["name"] for t in p.get("tools", [])]
                if "PARENT" in system:
                    if not saved:
                        yield response(call("conversation_create", dict(key="first", target="worker", material="level 1")))
                    elif not any("items" in v for v in saved):
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        yield {"type": "result", "text": "done", "stop": "stop"}
                elif "conversation_create" in tools:
                    generations.add(1)
                    parent_id = system.split("parent conversation ID is ")[1].split(".")[0]
                    if not saved:
                        yield response(call("conversation_create", dict(key="second", target="worker", material="level 2")))
                    elif not any("answer" in v for v in saved):
                        yield response(call("conversation_message", dict(mode="ask", conversationId=parent_id, content="Clarify task")))
                    elif not any("items" in v for v in saved):
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        yield response(call("end", {"result": "level 1 done"}))
                else:
                    generations.add(2)
                    assert "Delegation targets:" not in system
                    yield response(call("end", {"result": "level 2 done"}))
        core, handle = await setup(tmp_path, Model(), definition(depth=2), max_concurrent_requests=1, max_concurrent_tools=1)
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            assert generations == {1, 2}
        finally:
            await core.close()
    asyncio.run(scenario())


def test_cancel_subtree_leaves_parent_and_sibling_running(tmp_path):
    async def scenario():
        release = asyncio.Event()
        started = set()
        cancelled = asyncio.Event()
        model_calls = []
        class Model:
            async def stream(self, request):
                model_calls.append(request)
                p = request["payload"]
                if "PARENT" in p["messages"][0]["content"]:
                    saved = receipts(p)
                    ids = [v["conversationId"] for v in saved if "conversationId" in v][:2]
                    if not ids:
                        yield response(call("conversation_create", dict(key="a", target="worker", material="A")), call("conversation_create", dict(key="b", target="worker", material="B")))
                    elif not any(v.get("status") == "cancelled" for v in saved):
                        await until(lambda: len(started) == 2)
                        yield response(call("conversation_cancel", dict(conversationId=ids[0])))
                    elif not any("items" in v for v in saved):
                        cancelled.set()
                        yield response(call("conversation_observe", dict(conversationIds=[ids[1]], wait=True)))
                    else:
                        yield {"type": "result", "text": "survived", "stop": "stop"}
                else:
                    started.add(p["messages"][1]["content"])
                    await release.wait()
                    yield response(call("end", {"result": "done"}))
        channel = definition()
        model = Model()
        core, handle = await setup(tmp_path, model, channel)
        try:
            await asyncio.wait_for(cancelled.wait(), 5)
            children = [c for k, c in handle._stored.records.items() if k.startswith("conversation:") and c.get("parent")]
            assert [c["turn"].get("terminal", {}).get("status") for c in children] == ["cancelled", None]
            assert not handle._stored.input("run").get("stop")
            release.set()
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "survived"}
            children = [c for k, c in handle._stored.records.items() if k.startswith("conversation:") and c.get("parent")]
            cancelled_child = next(c for c in children if c["turn"]["terminal"]["status"] == "cancelled")
            stopped_request = next(v for k, v in handle._stored.records.items() if k.startswith("request:") and v.get("owner", {}).get("turnId") == cancelled_child["turn"]["id"])
            assert stopped_request.get("stop") and not stopped_request.get("result")
            call_count = len(model_calls)
        finally:
            release.set()
            await core.close()
        reopened = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[PROVIDER], implementation_hashes={channel.name: "d"*64 for channel in [channel]},
                                             authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=model)
        try:
            await reopened.open_session(channel="delegation", session_id=handle._stored.init["sessionId"], principal=OWNER)
            assert len(model_calls) == call_count
        finally:
            await reopened.close()
    asyncio.run(scenario())


def test_recovery_reuses_children_send_and_observation(tmp_path):
    async def scenario():
        release = asyncio.Event()
        send_done = asyncio.Event()
        resuming = False
        class Model:
            async def stream(self, request):
                nonlocal resuming
                p = request["payload"]
                if "PARENT" in p["messages"][0]["content"]:
                    saved = receipts(p)
                    if not saved:
                        yield response(call("conversation_create", dict(key="a", target="worker", material="A")))
                    elif not any(v.get("accepted") for v in saved):
                        yield response(call("conversation_message", dict(mode="send", conversationId=saved[0]["conversationId"], content="retained")))
                    elif not resuming:
                        send_done.set()
                        await asyncio.Event().wait()
                    elif "delegation-capacity" not in str(p["messages"]):
                        yield response(call("conversation_create", dict(key="b", target="worker", material="B")))
                    elif not any("items" in v for v in saved):
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        yield {"type": "result", "text": "done", "stop": "stop"}
                else:
                    await release.wait()
                    yield response(call("end", {"result": "done"}))
        channel = definition(maximum=1)
        core, handle = await setup(tmp_path, Model(), channel)
        await asyncio.wait_for(send_done.wait(), 5)
        child = next(c for k, c in handle._stored.records.items() if k.startswith("conversation:") and c.get("parent"))
        original_id = child["id"]
        session_id = handle._stored.init["sessionId"]
        await core.close()
        model = Model()
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[PROVIDER], implementation_hashes={channel.name: "d"*64 for channel in [channel]}, authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=model)
        try:
            handle = await core.open_session(channel="delegation", session_id=session_id, principal=OWNER)
            resuming = True
            await handle.resume()
            await until(lambda: any(k.startswith("call:") and c["name"] == "conversation_create" and c.get("reason") == "delegation-capacity" for k, c in handle._stored.records.items()))
            release.set()
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            children = [c for k, c in handle._stored.records.items() if k.startswith("conversation:") and c.get("parent")]
            assert len(children) == 1 and children[0]["id"] == original_id
            assert len([v for k,v in handle._stored.records.items() if k.startswith("inbox:")]) == 1
        finally:
            await core.close()
    asyncio.run(scenario())


def test_child_material_freezes_closed_sources_across_recovery(tmp_path):
    async def scenario():
        class Model:
            async def stream(self, request):
                p = request["payload"]
                if "PARENT" in p["messages"][0]["content"]:
                    saved = receipts(p)
                    if not any(m["role"] == "tool" for m in p["messages"]):
                        yield response(call("sensitive", {}))
                    elif not any("conversationId" in item for item in saved):
                        yield response(call("conversation_create", dict(key="a", target="worker", material="Use this evidence")))
                    elif not any("items" in item for item in saved):
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        yield {"type": "result", "text": "done", "stop": "stop"}
                else:
                    yield response(call("end", {"result": "done"}))

        tool = define_tool(name="sensitive", description="sensitive", parameters={"type": "object"},
                           execute=lambda *_: {"data": "evidence"})
        channel = definition(tools=["sensitive"], targets={"worker": {**ROLE, "tools": ["sensitive"]}}, main={**MAIN, "tools": ["sensitive"]})
        core, handle = await setup(tmp_path, Model(), channel, tools=[tool])
        session_id = handle._stored.init["sessionId"]
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            source = next(value for key, value in handle._stored.records.items() if key.startswith("call:") and value["name"] == "sensitive")
            child = next(value for key, value in handle._stored.records.items() if key.startswith("conversation:") and value.get("parent"))
            assert child["materialSources"] == [source["callRef"]]
        finally:
            await core.close()
        reopened = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[PROVIDER], implementation_hashes={channel.name: "d"*64 for channel in [channel]},
                                             registered_tools=[tool], authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model())
        try:
            handle = await reopened.open_session(channel="delegation", session_id=session_id, principal=OWNER)
            child = next(value for key, value in handle._stored.records.items() if key.startswith("conversation:") and value.get("parent"))
            assert child["materialSources"] == [source["callRef"]]
            _validate(handle._stored.records)
        finally:
            await reopened.close()
    asyncio.run(scenario())


def test_child_cannot_control_parent_and_failed_child_is_local(tmp_path):
    async def scenario():
        class Model:
            async def stream(self, request):
                p = request["payload"]
                system = p["messages"][0]["content"]
                saved = receipts(p)
                if "PARENT" in system:
                    if not saved:
                        yield response(call("conversation_create", dict(key="a", target="worker", material="A")), call("conversation_create", dict(key="b", target="worker", material="B")))
                    elif not any("items" in v for v in saved):
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        yield {"type": "result", "text": "parent survived", "stop": "stop"}
                elif p["messages"][1]["content"] == "A":
                    parent_id = system.split("parent conversation ID is ")[1].split(".")[0]
                    if not any(m["role"] == "tool" for m in p["messages"]):
                        yield response(call("conversation_cancel", dict(conversationId=parent_id)), call("conversation_observe", dict(conversationIds=[parent_id])))
                    else:
                        assert str(p["messages"]).count("conversation-forbidden") == 2
                        yield {"type": "result", "text": "truncated", "stop": "length"}
                else:
                    yield response(call("end", {"result": "B succeeded"}))
        core, handle = await setup(tmp_path, Model())
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "parent survived"}
            children = [c for k,c in handle._stored.records.items() if k.startswith("conversation:") and c.get("parent")]
            assert {c["turn"]["terminal"]["status"] for c in children} == {"completed", "failed"}
        finally:
            await core.close()
    asyncio.run(scenario())


def test_capacity_and_idempotent_key_do_not_create_extra_children(tmp_path):
    async def scenario():
        release = asyncio.Event()
        class Model:
            async def stream(self, request):
                p = request["payload"]
                if "PARENT" in p["messages"][0]["content"]:
                    saved = receipts(p)
                    if not saved:
                        yield response(call("conversation_create", dict(key="a", target="worker", material="A")), call("conversation_create", dict(key="a", target="worker", material="A")), call("conversation_create", dict(key="a", target="worker", material="changed")), call("conversation_create", dict(key="b", target="worker", material="B")))
                    elif not any("items" in v for v in saved):
                        assert saved[0]["conversationId"] == saved[1]["conversationId"]
                        assert "delegation-key-conflict" in str(p["messages"])
                        assert "delegation-capacity" in str(p["messages"])
                        error = next(value["error"] for value in saved
                                     if value.get("error", {}).get("code") == "delegation-capacity")
                        details = error["details"]
                        assert details["constraint"] == "capacity" and details["limit"] == details["actual"] == 1
                        assert isinstance(details["conversationId"], str)
                        release.set()
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        yield {"type": "result", "text": "done", "stop": "stop"}
                else:
                    await release.wait()
                    yield response(call("end", {"result": "done"}))
        core, handle = await setup(tmp_path, Model(), definition(maximum=1))
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            assert len([c for k,c in handle._stored.records.items() if k.startswith("conversation:") and c.get("parent")]) == 1
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


def test_system_names_and_generation_configuration_are_validated():
    for name in ("conversation_create", "conversation_observe", "conversation_cancel", "conversation_message"):
        with pytest.raises(ServiceError, match="reserved-tool-name"):
            define_tool(name=name, description=name, parameters={"type": "object"}, execute=lambda *_: {"data": None})
    for depth in (-1, True, 1.5):
        with pytest.raises(ServiceError):
            definition(depth=depth)
    with pytest.raises(ServiceError, match="missing-end-schema"):
        definition(targets={"broken": MAIN})


def test_child_material_read_uses_current_source_authorization(tmp_path):
    async def scenario():
        class Model:
            async def stream(self, request):
                payload = request["payload"]
                system = payload["messages"][0]["content"]
                saved = receipts(payload)
                if "PARENT" not in system:
                    raise AssertionError("a denied source must not start a child model call")
                if "secret evidence" not in str(payload["messages"]):
                    yield response(call("sensitive", {}))
                elif "conversation-forbidden" in str(payload["messages"]):
                    yield {"type": "result", "text": "done", "stop": "stop"}
                elif not any("conversationId" in value for value in saved):
                    yield response(call("conversation_create", dict(key="child", target="worker", material="private evidence")))
                else:
                    yield {"type": "result", "text": "done", "stop": "stop"}

        tool = define_tool(name="sensitive", description="sensitive", parameters={"type": "object"},
                           sources=["secret"], execute=lambda *_: {"data": "secret evidence"})
        channel = definition(tools=["sensitive"],
                             targets={"worker": {**ROLE, "model": "model/worker", "tools": []}},
                             main={**MAIN, "model": "model/parent", "tools": ["sensitive"]})
        provider = clone(PROVIDER)
        provider["models"] = [{**PROVIDER["models"][0], "id": model} for model in ("parent", "worker")]
        def authorize(access):
            denied = access["action"] == "read" and access.get("model") == "model/worker" and "secret" in access.get("sources", [])
            return not denied
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[provider],
                                         registered_tools=[tool], implementation_hashes={channel.name: "d"*64 for channel in [channel]},
                                         authorize=authorize, resolve_credential=lambda *_: "key", protocol=Model())
        handle = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
        await handle.submit(request_id="run", content="root task", branch_id=(await handle.view())["branch"]["branchId"])
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            create_call = next(value for key, value in handle._stored.records.items()
                               if key.startswith("call:") and value["name"] == "conversation_create")
            assert create_call["reason"] == "conversation-forbidden" and create_call["attempts"] == 0
            assert not any(key.startswith("conversation:") and value.get("parent")
                           for key, value in handle._stored.records.items())
        finally:
            await core.close()
    asyncio.run(scenario())


def test_child_send_wakes_idle_parent_with_public_origin_and_usage(tmp_path):
    async def scenario():
        sent = False
        holder = {}
        request_count = 0
        async def authorize(access):
            args = access.get("tool", {}).get("arguments", {})
            if args.get("mode") == "send":
                await until(lambda: any(k.startswith("call:") and c["name"] == "conversation_observe" and "prepared" in c for k,c in holder["handle"]._stored.records.items()))
            return True
        class Model:
            async def stream(self, request):
                nonlocal request_count, sent
                request_count += 1
                p = request["payload"]
                assert not any("senderConversationId" in m or "internalMessageId" in m for m in p["messages"])
                saved = receipts(p)
                if "PARENT" in p["messages"][0]["content"]:
                    if not saved:
                        yield response(call("conversation_create", dict(key="a", target="worker", material="A")))
                    elif not any("items" in value for value in saved):
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        assert saved[-1]["reason"] == "message"
                        assert "Internal message from conversation" in str(p["messages"])
                        assert "fresh evidence" in str(p["messages"])
                        yield {"type": "result", "text": "done", "stop": "stop"}
                elif not saved:
                    parent_id = p["messages"][0]["content"].split("parent conversation ID is ")[1].split(".")[0]
                    yield response(call("conversation_message", dict(mode="send", conversationId=parent_id, content="fresh evidence")))
                else:
                    sent = saved[-1]["accepted"]
                    yield response(call("end", {"result": "done"}))
        core, handle = await setup(tmp_path, Model(), authorize=authorize, max_concurrent_requests=1, max_concurrent_tools=1)
        holder["handle"] = handle
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            assert sent
            page = await handle.messages(branch_id=(await handle.view())["branch"]["branchId"])
            internal = [m for m in page["items"] if m.get("senderConversationId")]
            assert len(internal) == 1 and "fresh evidence" in internal[0]["content"]
            usage = await handle.usage(request_id="run")
            assert usage["totals"]["attempts"] == request_count
        finally:
            await core.close()
    asyncio.run(scenario())


def test_send_to_finished_child_rejected_without_new_inbox(tmp_path):
    async def scenario():
        class Model:
            async def stream(self, request):
                p = request["payload"]
                saved = receipts(p)
                if "PARENT" not in p["messages"][0]["content"]:
                    yield response(call("end", {"result": "done"}))
                elif not saved:
                    yield response(call("conversation_create", dict(key="a", target="worker", material="A")))
                elif not any("items" in value for value in saved):
                    yield response(call("conversation_observe", {"wait": True}))
                elif not any("target-finished" in m["content"] for m in p["messages"]):
                    yield response(call("conversation_message", dict(mode="send", conversationId=saved[0]["conversationId"], content="too late")))
                else:
                    yield {"type": "result", "text": "done", "stop": "stop"}
        core, handle = await setup(tmp_path, Model())
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            assert not any(k.startswith("inbox:") for k in handle._stored.records)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_send_rechecks_authorization_after_source_wait_before_inbox_commit(tmp_path):
    async def scenario():
        send_checks = 0
        async def authorize(access):
            nonlocal send_checks
            args = access.get("tool", {}).get("arguments", {})
            if args.get("mode") == "send":
                send_checks += 1
                return send_checks < 2
            return True

        class Model:
            async def stream(self, request):
                p = request["payload"]
                saved = receipts(p)
                if "PARENT" in p["messages"][0]["content"]:
                    if "tool-permission-denied" in str(p["messages"]):
                        yield {"type": "result", "text": "done", "stop": "stop"}
                    elif not saved:
                        yield response(call("conversation_create", dict(key="a", target="worker", material="A")))
                    elif not any("accepted" in item for item in saved):
                        yield response(call("conversation_message", dict(mode="send", conversationId=saved[0]["conversationId"], content="must not arrive")))
                    else:
                        yield {"type": "result", "text": "done", "stop": "stop"}
                else:
                    yield response(call("end", {"result": "done"}))

        core, handle = await setup(tmp_path, Model(), authorize=authorize)
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            assert send_checks >= 2
            assert not any(key.startswith("inbox:") for key in handle._stored.records)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_consume_only_commits_the_pending_snapshot_it_authorized(monkeypatch):
    from types import SimpleNamespace
    from solaris_agent.core.execution import _delegation as delegation

    async def scenario():
        entered = asyncio.Event()
        release = asyncio.Event()
        conversation = {"key": "child", "turn": {"id": "turn", "modelCalls": 0, "toolCalls": 0}}
        first = dict(messageId="first", targetKey="child", targetTurn="turn", delivery="pending",
                     senderConversationId="parent", senderKey="parent", content="first", sourceCallRefs=[])
        second = dict(messageId="second", targetKey="child", targetTurn="turn", delivery="pending",
                      senderConversationId="parent", senderKey="parent", content="second", sourceCallRefs=[])
        stored = SimpleNamespace(records={"conversation:child": conversation, "inbox:first": first}, storage=asyncio.Lock())
        committed = []
        async def check_sources(_stored, _conversation, request):
            if request["askSources"] == []:
                entered.set()
                await release.wait()
        async def active_commit(_epoch, _request_id, factory):
            changes = factory()
            committed.extend(changes)
            for item in changes:
                if item["id"].startswith("inbox:"):
                    stored.records[item["id"]] = item["value"]
            return True
        stored._active_commit = active_commit
        stored.conversation_changes = lambda _conversation, messages: [dict(id="history", value=messages)]
        monkeypatch.setattr(delegation, "check_ask_sources", check_sources)
        task = asyncio.create_task(delegation.consume(stored, "child", "request", 1))
        await entered.wait()
        stored.records["inbox:second"] = second
        release.set()
        assert await task is True
        assert stored.records["inbox:first"]["delivery"] == "consumed"
        assert stored.records["inbox:second"]["delivery"] == "pending"
        messages = next(item["value"] for item in committed if item["id"] == "history")
        assert [message["internalMessageId"] for message in messages] == ["first"]
    asyncio.run(scenario())


def test_source_refs_keep_turn_pairing_and_exclude_unclosed_batch(monkeypatch):
    from types import SimpleNamespace
    from solaris_agent.core.execution import _delegation as delegation

    history = [
        {"role": "assistant", "toolCalls": [{"id": "same"}]},
        {"role": "tool", "turnId": "old-turn", "callId": "same"},
        {"role": "assistant", "toolCalls": [{"id": "same"}]},
        {"role": "tool", "turnId": "new-turn", "callId": "same"},
    ]
    stored = SimpleNamespace(records={
        "call:old": {"callRef": "old", "conversationKey": "child", "turnId": "old-turn", "providerCallId": "same", "name": "read", "outcome": "completed", "evidence": {"data": 1}},
        "call:new": {"callRef": "new", "conversationKey": "child", "turnId": "new-turn", "providerCallId": "same", "name": "read", "outcome": "completed", "evidence": {"data": 2}},
    }, model_history=lambda _: {})
    monkeypatch.setattr(delegation, "read_history", lambda *_: history)
    child = {"key": "child", "materialSources": [], "turn": {"batch": []}}
    assert delegation.source_refs(stored, child) == ["old", "new"]
    child["turn"]["batch"] = ["new"]
    assert delegation.source_refs(stored, child) == ["old"]


def test_parent_end_waits_until_child_job_cleanup_finishes(tmp_path):
    async def scenario():
        child_terminal = asyncio.Event()
        release_cleanup = asyncio.Event()

        class Model:
            async def stream(self, request):
                p = request["payload"]
                if "PARENT" in p["messages"][0]["content"]:
                    saved = receipts(p)
                    if not saved:
                        yield response(call("conversation_create", dict(key="child", target="worker", material="work")))
                    else:
                        yield response(call("end", {"result": "parent done"}))
                else:
                    yield response(call("end", {"result": "child done"}))

        channel = definition(kind="workflow")
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[PROVIDER], implementation_hashes={channel.name: "d"*64 for channel in [channel]},
                                         authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model())
        handle = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
        stored = handle._stored
        investigate = stored.investigate
        async def hold_cleanup(key, request_id, epoch):
            result = await investigate(key, request_id, epoch)
            child = stored.records.get("conversation:"+key)
            if child and child.get("parent") and child["turn"].get("terminal"):
                child_terminal.set()
                await release_cleanup.wait()
            return result
        stored.investigate = hold_cleanup
        try:
            await handle.submit(request_id="run", content="root task", branch_id=(await handle.view())["branch"]["branchId"])
            await asyncio.wait_for(child_terminal.wait(), 5)
            child = next(item for key, item in stored.records.items() if key.startswith("conversation:") and item.get("parent"))
            parent_key = child["parent"]["key"]
            parent = stored.records["conversation:"+parent_key]
            assert not parent["turn"].get("terminal")
            assert any(key.startswith("call:") and call["name"] == "end" and call["conversationKey"] == parent_key and not call.get("outcome")
                       for key, call in stored.records.items())
            release_cleanup.set()
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            assert not stored.child_jobs
        finally:
            release_cleanup.set()
            await core.close()
    asyncio.run(scenario())


def test_child_send_and_end_ignore_unreceived_parent_private_evidence(tmp_path):
    async def scenario():
        query_done = asyncio.Event()
        holder = {}
        async def authorize(access):
            if access.get("action") == "read" and "private" in access.get("sources", []):
                return not access.get("model") or access.get("model") == "model/parent"
            return True

        class Model:
            async def stream(self, request):
                p = request["payload"]
                system = p["messages"][0]["content"]
                saved = receipts(p)
                if "PARENT" in system:
                    if "private evidence" in str(p["messages"]):
                        query_done.set()
                    if not any("conversationId" in item for item in saved):
                        yield response(call("conversation_create", dict(key="a", target="worker", material="progress")))
                    elif not any(item.get("finding") for item in saved):
                        yield response(call("sensitive", {}))
                    elif not any("items" in item for item in saved):
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        yield {"type": "result", "text": "done", "stop": "stop"}
                else:
                    await query_done.wait()
                    if not any(m["role"] == "tool" for m in p["messages"]):
                        root_id = system.split("parent conversation ID is ")[1].split(".")[0]
                        yield response(call("conversation_message", dict(mode="send", conversationId=root_id, content="child progress")))
                    else:
                        yield response(call("end", {"result": "child done"}))

        query = define_tool(name="sensitive", description="private query", parameters={"type": "object"}, sources=["private"],
                            execute=lambda *_: {"data": {"finding": "private evidence"}})
        channel = definition(tools=["sensitive"], targets={"worker": {**ROLE, "model": "model/worker"}},
                             main={**MAIN, "model": "model/parent", "tools": ["sensitive"]})
        provider = clone(PROVIDER)
        provider["models"] = [{**PROVIDER["models"][0], "id": model} for model in ("parent", "worker")]
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[provider], registered_tools=[query],
                                         implementation_hashes={channel.name: "d"*64 for channel in [channel]}, authorize=authorize, resolve_credential=lambda *_: "key",
                                         protocol=Model(), max_concurrent_requests=3)
        handle = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
        await handle.submit(request_id="run", content="root task", branch_id=(await handle.view())["branch"]["branchId"])
        holder["handle"] = handle
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            child = next(value for key, value in handle._stored.records.items() if key.startswith("conversation:") and value.get("parent"))
            assert child["materialSources"] == []
            assert any(key.startswith("inbox:") and value["content"] == "child progress" for key, value in handle._stored.records.items())
        finally:
            await core.close()
    asyncio.run(scenario())


def test_saved_ask_recovers_without_sampling_again_after_unknown_read_auth(tmp_path):
    async def scenario():
        holder = {}
        resumed = False
        asks = 0
        async def authorize(access):
            if not resumed and asks == 1 and access["action"] == "read" and access.get("model") == "model/text":
                return "unknown"
            return True
        class Model:
            async def stream(self, request):
                nonlocal asks
                p = request["payload"]
                saved = receipts(p)
                if "inquiry" in p["messages"][-2].get("content", ""):
                    asks += 1
                    yield {"type": "result", "text": "fixed answer", "stop": "stop"}
                elif "PARENT" not in p["messages"][0]["content"]:
                    if not any(m["role"] == "tool" for m in p["messages"]):
                        yield response(call("lookup", {}))
                    else:
                        yield response(call("end", {"result": "done"}))
                elif not saved:
                    yield response(call("conversation_create", dict(key="a", target="worker", material="A")))
                elif not any("items" in value for value in saved):
                    yield response(call("conversation_observe", {"wait": True}))
                elif not any("answer" in value for value in saved):
                    yield response(call("conversation_message", dict(mode="ask", conversationId=saved[0]["conversationId"], content="Summary")))
                else:
                    assert saved[-1]["answer"] == "fixed answer"
                    yield {"type": "result", "text": "done", "stop": "stop"}
        lookup = define_tool(name="lookup", description="lookup", parameters={"type": "object"}, sources=["private"], execute=lambda *_: {"data": "evidence"})
        channel = definition(tools=["lookup"], targets={"worker": {**ROLE, "tools": ["lookup"]}}, main={**MAIN, "tools": ["lookup"]})
        core, handle = await setup(tmp_path, Model(), channel, tools=[lookup], authorize=authorize)
        holder["handle"] = handle
        try:
            await until(lambda: handle._stored.blocked == "authorization-unavailable")
            assert asks == 1
            ask_request = next(value for key, value in handle._stored.records.items() if key.startswith("request:ask:"))
            assert any(handle._stored.records["call:"+ref]["name"] == "lookup" for ref in ask_request["askSources"])
            resumed = True
            await handle.resume()
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            assert asks == 1
            _validate(handle._stored.records)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_privileged_child_cannot_send_tool_evidence_to_restricted_sibling(tmp_path):
    async def scenario():
        holder = {}
        rejected = asyncio.Event()
        class Model:
            async def stream(self, request):
                p = request["payload"]
                saved = receipts(p)
                if "PARENT" in p["messages"][0]["content"]:
                    if not saved:
                        yield response(call("conversation_create", dict(key="a", target="privileged", material="A")), call("conversation_create", dict(key="b", target="restricted", material="B")))
                    elif not any("items" in item for item in saved):
                        yield response(call("conversation_observe", {"wait": True}))
                    else:
                        yield {"type": "result", "text": "done", "stop": "stop"}
                elif p["messages"][1]["content"] == "B":
                    await rejected.wait()
                    assert "secret evidence" not in str(p)
                    yield response(call("end", {"result": "isolated"}))
                elif not any(m["role"] == "tool" for m in p["messages"]):
                    yield response(call("sensitive", {}))
                elif "conversation-forbidden" not in str(p):
                    await until(lambda: any(k.startswith("conversation:") and value.get("delegationKey") == "b" for k,value in holder["handle"]._stored.records.items()))
                    receiver = next(value for k,value in holder["handle"]._stored.records.items() if k.startswith("conversation:") and value.get("delegationKey") == "b")
                    yield response(call("conversation_message", dict(mode="send", conversationId=receiver["id"], content="secret evidence")))
                else:
                    rejected.set()
                    yield response(call("end", {"result": "denied"}))
        tool = define_tool(name="sensitive", description="sensitive", parameters={"type": "object"}, sources=["secret"], execute=lambda *_: {"data": "secret evidence"})
        channel = definition(targets={"privileged": {**ROLE, "tools": ["sensitive"]}, "restricted": {**ROLE, "model": "model/worker"}}, tools=["sensitive"], main={**MAIN, "tools": ["sensitive"]})
        provider = clone(PROVIDER)
        provider["models"].append({**PROVIDER["models"][0], "id": "worker"})
        authorize = lambda access: not (access["action"] == "read" and access.get("model") == "model/worker"
                                        and access.get("tool", {}).get("name") == "sensitive")
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[provider], registered_tools=[tool],
                                         implementation_hashes={channel.name: "d"*64 for channel in [channel]}, authorize=authorize,
                                         resolve_credential=lambda *_: "key", protocol=Model())
        handle = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
        await handle.submit(request_id="run", content="root task", branch_id=(await handle.view())["branch"]["branchId"])
        holder["handle"] = handle
        try:
            assert await asyncio.wait_for(handle.submission("run").wait(), 5) == {"status": "completed", "output": "done"}
            assert rejected.is_set()
            assert not any(k.startswith("inbox:") for k in handle._stored.records)
            call_record = next(value for k,value in handle._stored.records.items() if k.startswith("call:") and value["name"] == "conversation_message")
            assert call_record["reason"] == "conversation-forbidden" and call_record["factStatus"] == "not-executed"
        finally:
            rejected.set()
            await core.close()
    asyncio.run(scenario())


def test_ask_cannot_exceed_sender_model_call_budget(tmp_path):
    async def scenario():
        class Model:
            async def stream(self, request):
                p = request["payload"]
                assert "inquiry" not in p["messages"][-2].get("content", "")
                if "PARENT" not in p["messages"][0]["content"]:
                    yield response(call("end", {"result": "done"}))
                else:
                    saved = receipts(p)
                    if not saved:
                        yield response(call("conversation_create", dict(key="a", target="worker", material="A")))
                    else:
                        yield response(call("conversation_message", dict(mode="ask", conversationId=saved[0]["conversationId"], content="Summary")))
        channel = define_interactive_channel(name="delegation", version="1", conversation=MAIN, delegation=dict(targets={"worker": ROLE}, maxGeneration=1, maxChildren=1), limits=dict(maxModelCalls=2))
        core, handle = await setup(tmp_path, Model(), channel)
        try:
            result = await asyncio.wait_for(handle.submission("run").wait(), 5)
            assert result["status"] == "failed" and result["code"] == "model-call-limit"
            message_call = next(value for k,value in handle._stored.records.items() if k.startswith("call:") and value["name"] == "conversation_message")
            assert message_call["reason"] == "model-call-limit" and message_call["attempts"] == 0
            assert not any(k.startswith("request:ask:") for k in handle._stored.records)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_shared_model_budget_is_atomic_across_parallel_children(tmp_path):
    async def scenario():
        child_started, never = asyncio.Event(), asyncio.Event()
        child_payloads = []

        class Model:
            async def stream(self, request):
                payload = request["payload"]
                if "PARENT" in payload["messages"][0]["content"]:
                    yield response(
                        call("conversation_create", dict(key="a", target="worker", material="A")),
                        call("conversation_create", dict(key="b", target="worker", material="B")),
                    )
                else:
                    child_payloads.append(payload)
                    child_started.set()
                    await never.wait()
        channel = define_interactive_channel(
            name="delegation", version="1", conversation=MAIN,
            delegation=dict(targets={"worker": ROLE}, maxGeneration=1, maxChildren=2),
            limits=dict(timeoutMs=10000, maxModelCalls=12, maxToolCalls=40),
            configuration={"limits": {"maxModelCalls": {"min": 1, "max": 12}}},
        )
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[PROVIDER],
                                         implementation_hashes={channel.name: "d"*64 for channel in [channel]}, authorize=lambda _: True,
                                         resolve_credential=lambda *_: "key", protocol=Model(), max_concurrent_requests=4)
        session = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
        branch_id = (await session.view())["branch"]["branchId"]
        await session.configure(values={"limits": {"maxModelCalls": 2}}, branch_id=branch_id)
        try:
            submitted = await session.submit(branch_id=branch_id, request_id="run", content="root")
            result = await asyncio.wait_for(submitted.wait(), 5)
            await asyncio.wait_for(child_started.wait(), 5)
            assert result == {"status": "failed", "code": "model-call-limit"}
            records = session._stored.records
            logical_requests = [value for key, value in records.items()
                                if key.startswith("request:") and value.get("owner", {}).get("submissionId") == records["input:run"]["submissionId"]
                                and not value.get("replaces")]
            assert len(logical_requests) == 2
            assert len(child_payloads) <= 1
        finally:
            never.set()
            await core.close()
    asyncio.run(scenario())


def test_child_model_budget_exhaustion_stops_waiting_parent_submission(tmp_path):
    async def scenario():
        query_executed = asyncio.Event()
        actual_queries = []

        async def query(_args, _context):
            actual_queries.append("query")
            query_executed.set()
            return {"data": "observed"}

        class Model:
            async def stream(self, request):
                payload = request["payload"]
                system = payload["messages"][0]["content"]
                if "PARENT" in system:
                    if not receipts(payload):
                        yield response(call("conversation_create", dict(key="child", target="worker", material="work")))
                    else:
                        await asyncio.wait_for(query_executed.wait(), 5)
                        yield {"type": "result", "text": "parent finished", "stop": "stop"}
                else:
                    assert "CHILD" in system
                    assert not any(message["role"] == "tool" for message in payload["messages"])
                    yield response(call("query", {}, "child-query"))

        channel = define_interactive_channel(
            name="delegation", version="1", conversation={**MAIN, "tools": ["query"]}, tools=["query"],
            delegation=dict(targets={"worker": {**ROLE, "tools": ["query"]}}, maxGeneration=1, maxChildren=1),
            limits=dict(timeoutMs=10000, maxModelCalls=8, maxToolCalls=40),
            configuration={"limits": {"maxModelCalls": {"min": 1, "max": 8}}},
        )
        query_tool = define_tool(name="query", description="Query", parameters={"type": "object"}, execute=query)
        core = await create_agent_server(
            data_dir=tmp_path, channels=[channel], providers=[PROVIDER], registered_tools=[query_tool],
            implementation_hashes={channel.name: "d"*64 for channel in [channel]}, authorize=lambda _: True, resolve_credential=lambda *_: "key",
            protocol=Model(), max_concurrent_requests=4,
        )
        session = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
        branch_id = (await session.view())["branch"]["branchId"]
        await session.configure(values={"limits": {"maxModelCalls": 3}}, branch_id=branch_id)
        try:
            result = await asyncio.wait_for(
                (await session.submit(branch_id=branch_id, request_id="run", content="root task")).wait(), 5,
            )
            assert result == {"status": "failed", "code": "model-call-limit"}
            assert actual_queries == ["query"]
            parent = session._stored.records["conversation:main"]
            child = next(value for key, value in session._stored.records.items()
                         if key.startswith("conversation:") and value.get("parent"))
            assert parent["turn"]["terminal"] == {"status": "failed", "code": "model-call-limit"}
            assert child["turn"]["terminal"] == {"status": "failed", "code": "model-call-limit"}
        finally:
            await core.close()
    asyncio.run(scenario())


def test_configured_delegate_model_skill_and_ask_survive_reopen(tmp_path):
    async def scenario():
        skill_root = tmp_path / "skills"
        skill = skill_root / "review" / "SKILL.md"
        skill.parent.mkdir(parents=True)
        skill.write_text("FROZEN_CHILD_SKILL", encoding="utf-8")
        providers = [{**PROVIDER, "models": [
            {"id": "text", "wireModelId": "old-wire", "contextTokens": 100000, "maxOutputTokens": 1024},
            {"id": "new", "wireModelId": "new-wire", "contextTokens": 100000, "maxOutputTokens": 1024},
        ]}]
        payloads = []

        class Model:
            async def stream(self, request):
                payload = request["payload"]
                payloads.append(payload)
                messages = payload["messages"]
                serialized = json.dumps(messages, ensure_ascii=False)
                system = messages[0]["content"]
                if "PARENT" in system:
                    saved = receipts(payload)
                    created = next((value for value in saved if "conversationId" in value), None)
                    if not created:
                        yield response(call("conversation_create", dict(key="review-child", target="worker", material="review task")))
                    elif not any("answer" in value for value in saved):
                        yield response(call("conversation_message", dict(mode="ask", conversationId=created["conversationId"], content="What evidence supports the result?")))
                    else:
                        yield {"type": "result", "text": "parent done", "stop": "stop"}
                elif any("Answer this inquiry only" in message.get("content", "") for message in messages):
                    assert "FROZEN_CHILD_SKILL" in serialized
                    yield {"type": "result", "text": "answer from selected child context", "stop": "stop"}
                else:
                    assert "SELECTED_CHILD_INSTRUCTIONS" in system
                    assert "FROZEN_CHILD_SKILL" in serialized
                    yield response(call("end", {"result": "child result uses selected skill"}, "child-end"))

        configuration = {
            "conversations": {"delegate:worker": {
                "instructions": {"review": {"label": "Review", "value": "SELECTED_CHILD_INSTRUCTIONS"}},
                "model": ["model/text", "model/new"],
                "maxOutputTokens": {"min": 1, "max": 512},
            }},
            "knowledge": {"directory": str(skill_root)},
        }
        channel = define_interactive_channel(
            name="delegation", version="1", conversation=MAIN,
            delegation=dict(targets={"worker": ROLE}, maxGeneration=1, maxChildren=1),
            configuration=configuration,
        )
        core = await create_agent_server(
            data_dir=tmp_path / "data", channels=[channel], providers=providers, implementation_hashes={channel.name: "d"*64 for channel in [channel]},
            authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model(),
        )
        session_id = str(uuid4())
        session = await core.create_session(channel="delegation", session_id=session_id, principal=OWNER)
        branch_id = (await session.view())["branch"]["branchId"]
        selected = {"conversations": {"delegate:worker": {
            "instructions": "review", "model": "model/new", "maxOutputTokens": 123,
        }}, "knowledge": ["review"]}
        await session.configure(values=selected, branch_id=branch_id)
        try:
            result = await asyncio.wait_for((await session.submit(branch_id=branch_id, request_id="configured-child", content="research" )).wait(), 5)
            assert result == {"status": "completed", "output": "parent done"}
            ask_payloads = [payload for payload in payloads if any("Answer this inquiry only" in message.get("content", "") for message in payload["messages"])]
            child_payloads = [payload for payload in payloads
                              if "SELECTED_CHILD_INSTRUCTIONS" in payload["messages"][0]["content"]
                              and payload not in ask_payloads]
            assert len(child_payloads) == 1 and len(ask_payloads) == 1
            assert child_payloads[0]["model"] == ask_payloads[0]["model"] == "new-wire"
            assert child_payloads[0]["maxOutputTokens"] == ask_payloads[0]["maxOutputTokens"] == 123
            assert "FROZEN_CHILD_SKILL" in json.dumps(child_payloads[0]["messages"])
            assert "FROZEN_CHILD_SKILL" in json.dumps(ask_payloads[0]["messages"])
            attempts = (await session.usage(request_id="configured-child"))["totals"]["attempts"]
            status_before = await session.find_input("configured-child")
            call_count = len(payloads)
            await core.close()

            restored_core = await create_agent_server(
                data_dir=tmp_path / "data", channels=[channel], providers=providers, implementation_hashes={channel.name: "d"*64 for channel in [channel]},
                authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model(),
            )
            try:
                restored = await restored_core.open_session(channel="delegation", session_id=session_id, principal=OWNER)
                assert await restored.find_input("configured-child") == status_before
                assert (await restored.configuration())["values"] == selected
                assert (await restored.usage(request_id="configured-child"))["totals"]["attempts"] == attempts
                assert len(payloads) == call_count
            finally:
                await restored_core.close()
        finally:
            if not core._closed:
                await core.close()
    asyncio.run(scenario())


def test_selected_max_generation_zero_hides_and_rejects_create_then_reset_restores_it(tmp_path):
    async def scenario():
        payloads = []

        class Model:
            async def stream(self, request):
                payload = request["payload"]
                payloads.append(payload)
                if len(payloads) == 1:
                    visible = [tool["name"] for tool in payload.get("tools", [])]
                    assert "conversation_create" not in visible
                    yield response(call("conversation_create", dict(key="forged", target="worker", material="work")))
                else:
                    yield {"type": "result", "text": "finished", "stop": "stop"}

        channel = define_interactive_channel(
            name="delegation", version="1", conversation=MAIN,
            delegation=dict(targets={"worker": ROLE}, maxGeneration=1, maxChildren=1),
            configuration={"delegation": {"maxGeneration": {"min": 0, "max": 1}}},
        )
        core = await create_agent_server(
            data_dir=tmp_path, channels=[channel], providers=[PROVIDER], implementation_hashes={channel.name: "d"*64 for channel in [channel]},
            authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model(),
        )
        session = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
        branch_id = (await session.view())["branch"]["branchId"]
        await session.configure(values={"delegation": {"maxGeneration": 0}}, branch_id=branch_id)
        try:
            result = await asyncio.wait_for(
                (await session.submit(branch_id=branch_id, request_id="limited", content="limited")).wait(), 5,
            )
            assert result == {"status": "completed", "output": "finished"}
            records = session._stored.records
            assert not any(key.startswith("conversation:") and value.get("parent") for key, value in records.items())
            forged = next(value for key, value in records.items() if key.startswith("call:") and value["name"] == "conversation_create")
            assert forged["reason"] == "delegation-generation-limit" and forged["attempts"] == 0
            root_id = records["conversation:main"]["id"]
            assert forged["details"] == {"constraint": "generation", "conversationId": root_id,
                                           "limit": 0, "actual": 0}

            await session.configure(values={}, branch_id=branch_id)
            restored = await asyncio.wait_for(
                (await session.submit(branch_id=branch_id, request_id="restored", content="restored")).wait(), 5,
            )
            assert restored == {"status": "completed", "output": "finished"}
            assert "conversation_create" in [tool["name"] for tool in payloads[-1]["tools"]]
        finally:
            await core.close()
    asyncio.run(scenario())


def test_shared_tool_budget_stops_whole_batch_before_any_child_is_created(tmp_path):
    async def scenario():
        class Model:
            async def stream(self, request):
                if "PARENT" in request["payload"]["messages"][0]["content"]:
                    yield response(*(call("conversation_create", dict(key=f"child-{i}", target="worker", material=f"task-{i}")) for i in range(3)))
                else:
                    pytest.fail("the over-budget tool batch must not start children")
        channel = define_interactive_channel(
            name="delegation", version="1", conversation=MAIN,
            delegation=dict(targets={"worker": ROLE}, maxGeneration=1, maxChildren=4),
            limits=dict(timeoutMs=10000, maxModelCalls=12, maxToolCalls=40),
            configuration={"limits": {"maxToolCalls": {"min": 1, "max": 40}}},
        )
        core = await create_agent_server(data_dir=tmp_path, channels=[channel], providers=[PROVIDER],
                                         implementation_hashes={channel.name: "d"*64 for channel in [channel]}, authorize=lambda _: True,
                                         resolve_credential=lambda *_: "key", protocol=Model())
        session = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=OWNER)
        branch_id = (await session.view())["branch"]["branchId"]
        await session.configure(values={"limits": {"maxToolCalls": 2}}, branch_id=branch_id)
        try:
            result = await asyncio.wait_for((await session.submit(branch_id=branch_id, request_id="run", content="root")).wait(), 5)
            assert result == {"status": "failed", "code": "tool-call-limit"}
            records = session._stored.records
            assert len([key for key in records if key.startswith("conversation:")]) == 1
            calls = [value for key, value in records.items() if key.startswith("call:")]
            assert len(calls) == 3
            assert all(value.get("outcome") == "failed" and value["attempts"] == 0 for value in calls)
            assert sum(1 for message in session._stored.journal.records.indexes.view(records["current"]["head"]).values()
                       if isinstance(message, dict) and message.get("role") == "tool") == 3
        finally:
            await core.close()
    asyncio.run(scenario())


def test_empty_targets_use_valid_unsatisfiable_create_schema():
    from jsonschema import Draft202012Validator
    from solaris_agent.core.execution._delegation import specs
    channel = define_interactive_channel(name="empty", version="1", conversation=MAIN,
                                        delegation=dict(targets={}, maxGeneration=1, maxChildren=1))
    assert channel.config["delegation"]["targets"] == {}
    schema = specs({})["conversation_create"]["parameters"]
    Draft202012Validator.check_schema(schema)
    assert schema["properties"]["target"] == {"type": "string", "not": {}}
    assert not Draft202012Validator(schema).is_valid(dict(key="child", target="worker", material="task"))
    assert specs({"worker": ROLE})["conversation_create"]["parameters"]["properties"]["target"] == {"type": "string", "enum": ["worker"]}
