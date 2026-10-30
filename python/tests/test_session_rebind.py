import asyncio
from uuid import uuid4

import pytest
from aiohttp.test_utils import TestClient, TestServer

from solaris_agent import ServiceError, create_agent_server, define_interactive_channel, define_workflow_channel
from solaris_agent.http import create_http_app

OWNER = {"namespace": "rebind", "id": "owner", "scope": "test"}
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 256}]}
ROLE = {"model": "model/text", "instructions": "answer", "sampling": {"maxOutputTokens": 64}}
HASH_A, HASH_B = "a" * 64, "b" * 64


class Model:
    def __init__(self, gate=None):
        self.gate = gate
        self.started = asyncio.Event()
        self.requests = []

    async def stream(self, request):
        self.requests.append(request)
        self.started.set()
        if self.gate:
            await self.gate.wait()
        yield {"type": "result", "text": "answer", "stop": "stop"}


def chat(version="1", instruction="answer"):
    return define_interactive_channel(name="chat", version=version,
                                      conversation={**ROLE, "instructions": instruction},
                                      limits={"timeoutMs": 60000, "requestTimeoutMs": 60000})


async def server(path, channel, implementation_hash, model):
    return await create_agent_server(data_dir=path, channels=[channel], providers=[PROVIDER],
                                     implementation_hashes={channel.name: implementation_hash},
                                     authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=model)


async def expected(session):
    return (await session.view())["branch"]


def test_rebind_changes_only_future_input_and_rewind_keeps_old_binding(tmp_path):
    async def scenario():
        sid = str(uuid4())
        first_model = Model()
        first = await server(tmp_path, chat(), HASH_A, first_model)
        session = await first.create_session(channel="chat", session_id=sid, principal=OWNER)
        start_seq = session._stored.journal.seq
        await session.submit(branch_id=(await expected(session))["branchId"], request_id="first", content="before")
        assert (await session.submission("first").wait())["status"] == "completed"
        old_messages = await session.messages()
        old_points = (await session.safe_points())["items"]
        old_conversation_id = (await session.view())["conversationId"]
        await first.close()

        second_model = Model()
        second = await server(tmp_path, chat(version="2", instruction="new default"), HASH_B, second_model)
        opened = await second.open_session(channel="chat", session_id=sid, principal=OWNER)
        assert opened._stored.journal.seq >= start_seq
        blocked_view = await opened.view()
        assert blocked_view["implementation"] == {"boundHash": HASH_A, "availableHash": HASH_B, "compatible": False}
        assert opened._stored.blocked == "recovery-required"

        before_rebind = blocked_view["branch"]
        with pytest.raises(ServiceError, match="implementation-conflict"):
            await opened.rebind(expected_head=before_rebind, implementation_hash=HASH_A)
        stale = {**before_rebind, "head": "0" * 36}
        with pytest.raises(ServiceError, match="stale-branch"):
            await opened.rebind(expected_head=stale, implementation_hash=HASH_B)
        rebound = await opened.rebind(expected_head=before_rebind, implementation_hash=HASH_B)
        assert rebound["implementation"] == {"boundHash": HASH_B, "availableHash": HASH_B, "compatible": True}
        assert rebound["conversationId"] == old_conversation_id
        assert (await opened.messages())["items"] == old_messages["items"]
        assert (await opened.find_input("first"))["contentVersion"] == "1"
        assert opened._stored.input("first").get("bindingId", "initial") == "initial"
        assert opened._stored.ready

        new_branch = rebound["branch"]
        await opened.submit(branch_id=new_branch["branchId"], request_id="second", content="after")
        assert (await opened.submission("second").wait())["status"] == "completed"
        assert opened._stored.input("second")["bindingId"] != "initial"
        assert (await opened.find_input("second"))["contentVersion"] == "2"

        # The safe point predates rebind and therefore restores the original binding pointer.
        point = next(item for item in old_points if item["kind"] == "interactive-turn")
        current = await expected(opened)
        await opened.rewind(operation_id=str(uuid4()), point_id=point["pointId"], expected_head=current)
        assert opened._stored.current_binding_id() == "initial"
        assert (await opened.view())["implementation"]["compatible"] is False
        await second.close()

    asyncio.run(scenario())


def test_rebind_rejects_in_flight_turn_without_waiting(tmp_path):
    async def scenario():
        sid = str(uuid4())
        gate = asyncio.Event()
        model = Model(gate)
        core = await server(tmp_path, chat(), HASH_A, model)
        session = await core.create_session(channel="chat", session_id=sid, principal=OWNER)
        branch_id = (await expected(session))["branchId"]
        submission = await session.submit(branch_id=branch_id, request_id="busy", content="wait")
        await model.started.wait()
        head = await expected(session)
        with pytest.raises(ServiceError) as error:
            await session.rebind(expected_head=head, implementation_hash=HASH_A)
        assert (error.value.code, error.value.status) == ("session-busy", 409)
        gate.set()
        await submission.wait()
        head = await expected(session)
        result = await session.rebind(expected_head=head, implementation_hash=HASH_A)
        assert result["implementation"]["compatible"]
        await core.close()

    asyncio.run(scenario())


def test_rebind_does_not_commit_after_session_close_during_authorization(tmp_path):
    async def scenario():
        configure_started, release_configure = asyncio.Event(), asyncio.Event()
        gate_configure = False

        async def authorize(access):
            if gate_configure and access["action"] == "configure":
                configure_started.set()
                await release_configure.wait()
            return True

        core = await create_agent_server(data_dir=tmp_path, channels=[chat()], providers=[PROVIDER],
                                         implementation_hashes={"chat": HASH_A}, authorize=authorize,
                                         resolve_credential=lambda *_: "key", protocol=Model())
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        head = await expected(session)
        original_records = set(session._stored.records)
        gate_configure = True
        pending = asyncio.create_task(session.rebind(expected_head=head, implementation_hash=HASH_A))
        await configure_started.wait()
        await session.close()
        release_configure.set()

        with pytest.raises(ServiceError) as error:
            await pending
        assert (error.value.code, error.value.status) == ("session-closed", 503)
        assert session._stored.blocked == "session-closed"
        assert not session._stored.ready
        assert session._stored.current_binding_id() == "initial"
        assert set(session._stored.records) == original_records
        await core.close()

    asyncio.run(scenario())


def test_workflow_rebind_is_unsupported(tmp_path):
    async def scenario():
        workflow = define_workflow_channel(
            name="flow", version="1", configurations={"main": ROLE}, initial=lambda _: {},
            advance=lambda _checkpoint, _context: None, read_output=lambda text, _input: text)
        core = await create_agent_server(data_dir=tmp_path, channels=[workflow], providers=[PROVIDER],
                                         implementation_hashes={"flow": HASH_A}, authorize=lambda _: True,
                                         resolve_credential=lambda *_: "key", protocol=Model())
        # No workflow input is needed to check the capability boundary.
        session = await core.create_session(channel="flow", session_id=str(uuid4()), principal=OWNER)
        with pytest.raises(ServiceError) as error:
            await session.rebind(expected_head=await expected(session), implementation_hash=HASH_A)
        assert (error.value.code, error.value.status) == ("unsupported-capability", 400)
        await core.close()

    asyncio.run(scenario())


def test_http_rebind_requires_current_configure_permission(tmp_path):
    async def scenario():
        configure = False
        core = await server(tmp_path, chat(), HASH_A, Model())
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        async def authorize(access):
            if access["action"] == "configure":
                return configure
            return True
        core._authorize = authorize
        client = TestClient(TestServer(create_http_app(
            core, lambda _request: OWNER)))
        await client.start_server()
        try:
            branch = (await session.view())["branch"]
            path = f"/channels/chat/sessions/{session.session_id}/rebind"
            response = await client.post(path, json={"expectedHead": branch, "implementationHash": HASH_A})
            assert response.status == 403
            assert (await response.json())["error"]["code"] == "forbidden"
            configure = True
            response = await client.post(path, json={"expectedHead": branch, "implementationHash": HASH_A,
                                                     "extra": True})
            assert response.status == 400
            assert (await response.json())["error"]["code"] == "invalid-rebind"
            response = await client.post(path + "?extra=1", json={"expectedHead": branch,
                                                                   "implementationHash": HASH_A})
            assert response.status == 400
            assert (await response.json())["error"]["code"] == "invalid-rebind"
            response = await client.post(path, json={"expectedHead": branch, "implementationHash": HASH_A})
            assert response.status == 200
            assert (await response.json())["implementation"]["compatible"] is True
        finally:
            await client.close()
            await core.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("allow_new", [False, True])
def test_input_authorization_rechecks_after_rebind(allow_new, tmp_path):
    async def scenario():
        old_authorization_started, release_old = asyncio.Event(), asyncio.Event()
        new_checks = []
        class AuthorizationModel(Model):
            pass
        async def authorize(access):
            if access["action"] == "execute" and access.get("model") == "model/text":
                old_authorization_started.set()
                await release_old.wait()
                return True
            if access["action"] == "execute" and access.get("model") == "model/new":
                new_checks.append(access["model"])
                return allow_new
            return True

        provider = {**PROVIDER, "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 256},
            {"id": "new", "contextTokens": 8192, "maxOutputTokens": 256},
        ]}
        old_channel = define_interactive_channel(
            name="chat", version="1", conversation={**ROLE, "model": "model/text"},
            configuration={"conversations": {"main": {"model": ["model/text", "model/new"]}}})
        model = Model()
        core = await create_agent_server(data_dir=tmp_path, channels=[old_channel], providers=[provider],
                                         implementation_hashes={"chat": HASH_A}, authorize=authorize,
                                         resolve_credential=lambda *_: "key", protocol=model)
        session = await core.create_session(channel="chat", session_id=str(uuid4()), principal=OWNER)
        branch = await expected(session)
        pending = asyncio.create_task(session.submit(branch_id=branch["branchId"], request_id="admission", content="go"))
        await old_authorization_started.wait()

        # A newly assembled deployment becomes current while the old authorization callback is pending.
        new_channel = define_interactive_channel(
            name="chat", version="2", conversation={**ROLE, "model": "model/new"},
            configuration={"conversations": {"main": {"model": ["model/text", "model/new"]}}})
        core._channels["chat"] = new_channel
        core._implementation_hashes["chat"] = HASH_B
        rebound = await session.rebind(expected_head=branch, implementation_hash=HASH_B)
        release_old.set()
        if not allow_new:
            with pytest.raises(ServiceError) as error:
                await pending
            assert error.value.code == "forbidden"
            assert await session.find_input("admission") is None
            assert model.requests == []
            assert new_checks == ["model/new"]
        else:
            submission = await pending
            assert (await submission.wait())["status"] == "completed"
            item = session._stored.input("admission")
            assert item["bindingId"] != "initial"
            assert item["configurationValues"] == {}
            assert model.requests[0]["payload"]["model"] == "new"
            assert rebound["implementation"]["compatible"]
        await core.close()

    asyncio.run(scenario())


def test_rebind_preserves_old_tool_facts_and_admits_new_binding_tools_after_cold_open(tmp_path):
    async def scenario():
        from solaris_agent import define_tool

        calls = []
        read_tools = []
        def make_tool(name, source):
            return define_tool(name=name, description=name, sources=[source], parameters={
                "type": "object", "properties": {}, "additionalProperties": False,
            }, execute=lambda *_: (calls.append(name) or {"data": f"evidence-{name}"}))
        old_tool, new_tool = make_tool("old_lookup", "old-source"), make_tool("new_lookup", "new-source")

        class ToolModel:
            def __init__(self, names):
                self.names = iter(names)
                self.requests = []
            async def stream(self, request):
                self.requests.append(request)
                tool_name = next(self.names, None)
                if tool_name:
                    yield {"type": "result", "text": "", "stop": "tool_calls", "toolCalls": [
                        {"id": f"call-{len(self.requests)}", "name": tool_name, "arguments": "{}"}]}
                else:
                    yield {"type": "result", "text": "done", "stop": "stop"}

        def tool_channel(version, tool_name):
            return define_interactive_channel(
                name="chat", version=version, tools=[tool_name],
                conversation={**ROLE, "tools": [tool_name]},
                limits={"timeoutMs": 60000, "requestTimeoutMs": 60000})

        async def authorize(access):
            if access["action"] == "read" and access.get("tool"):
                read_tools.append((access["tool"]["name"], tuple(access["sources"])))
            return True

        sid = str(uuid4())
        old_model = ToolModel(["old_lookup", None])
        first = await create_agent_server(data_dir=tmp_path, channels=[tool_channel("1", "old_lookup")],
                                          providers=[PROVIDER], registered_tools=[old_tool],
                                          implementation_hashes={"chat": HASH_A}, authorize=authorize,
                                          resolve_credential=lambda *_: "key", protocol=old_model)
        old_session = await first.create_session(channel="chat", session_id=sid, principal=OWNER)
        old_branch = (await expected(old_session))["branchId"]
        assert (await (await old_session.submit(branch_id=old_branch, request_id="old", content="old input")).wait())["status"] == "completed"
        old_call = next(value for key, value in old_session._stored.records.items()
                        if key.startswith("call:") and value["name"] == "old_lookup")
        assert old_call["evidence"]["data"] == "evidence-old_lookup"
        await first.close()

        new_model = ToolModel(["new_lookup", None])
        second = await create_agent_server(data_dir=tmp_path, channels=[tool_channel("2", "new_lookup")],
                                           providers=[PROVIDER], registered_tools=[new_tool],
                                           implementation_hashes={"chat": HASH_B}, authorize=authorize,
                                           resolve_credential=lambda *_: "key", protocol=new_model)
        session = await second.open_session(channel="chat", session_id=sid, principal=OWNER)
        before = await session.view()
        await session.rebind(expected_head=before["branch"], implementation_hash=HASH_B)
        branch_id = (await expected(session))["branchId"]
        assert (await (await session.submit(branch_id=branch_id, request_id="new", content="new input")).wait())["status"] == "completed"
        assert calls == ["old_lookup", "new_lookup"]
        assert session._stored.input("old").get("bindingId", "initial") == "initial"
        assert session._stored.input("new")["bindingId"] != "initial"
        old_conversation_id = (await session.view())["conversationId"]
        old_facts = await session.tool_facts(request_id="old", conversation_id=old_conversation_id)
        old_fact = next(item for item in old_facts["items"] if item["name"] == "old_lookup")
        assert old_fact["conversationId"] == old_conversation_id and "investigationRef" not in old_fact
        assert (await session.read_tool_value(request_id="old", conversation_id=old_conversation_id,
            call_ref=old_fact["callRef"], field="evidence"))["text"] == '"evidence-old_lookup"'
        assert len((await session.messages())["items"]) >= 6
        usage = await session.usage()
        assert usage["totals"]["attempts"] == 4
        await second.close()

        cold_model = ToolModel([])
        third = await create_agent_server(data_dir=tmp_path, channels=[tool_channel("2", "new_lookup")],
                                          providers=[PROVIDER], registered_tools=[new_tool],
                                          implementation_hashes={"chat": HASH_B}, authorize=authorize,
                                          resolve_credential=lambda *_: "key", protocol=cold_model)
        reopened = await third.open_session(channel="chat", session_id=sid, principal=OWNER)
        assert (await reopened.view())["implementation"]["compatible"]
        old_reads_before = sum(name == "old_lookup" and "old-source" in sources for name, sources in read_tools)
        await reopened.messages()
        old_reads_after = sum(name == "old_lookup" and "old-source" in sources for name, sources in read_tools)
        assert old_reads_after > old_reads_before
        assert (await reopened.usage())["totals"]["attempts"] == 4
        assert cold_model.requests == []
        assert calls == ["old_lookup", "new_lookup"]
        await third.close()

    asyncio.run(scenario())


def test_new_model_must_reauthorize_old_tool_material_before_dispatch(tmp_path):
    async def scenario():
        from solaris_agent import define_tool

        old_tool = define_tool(name="old_lookup", description="old", sources=["old-source"],
                               parameters={"type": "object", "properties": {}, "additionalProperties": False},
                               execute=lambda *_: {"data": "old evidence"})
        new_tool = define_tool(name="new_lookup", description="new", sources=["new-source"],
                               parameters={"type": "object", "properties": {}, "additionalProperties": False},
                               execute=lambda *_: {"data": "new evidence"})
        provider = {**PROVIDER, "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 256},
            {"id": "new", "contextTokens": 8192, "maxOutputTokens": 256},
        ]}
        def channel(version, model, tool):
            return define_interactive_channel(name="chat", version=version, tools=[tool],
                                              conversation={**ROLE, "model": f"model/{model}", "tools": [tool]})

        class ToolOnceModel:
            def __init__(self): self.calls = 0
            async def stream(self, request):
                self.calls += 1
                if self.calls == 1:
                    yield {"type": "result", "text": "", "stop": "tool_calls", "toolCalls": [
                        {"id": "old-call", "name": "old_lookup", "arguments": "{}"}]}
                else:
                    yield {"type": "result", "text": "old complete", "stop": "stop"}
        class RecordingModel:
            def __init__(self): self.requests = []
            async def stream(self, request):
                self.requests.append(request)
                yield {"type": "result", "text": "must not run", "stop": "stop"}

        sid = str(uuid4())
        first_model = ToolOnceModel()
        first = await create_agent_server(data_dir=tmp_path, channels=[channel("1", "text", "old_lookup")],
                                          providers=[provider], registered_tools=[old_tool],
                                          implementation_hashes={"chat": HASH_A}, authorize=lambda _: True,
                                          resolve_credential=lambda *_: "key", protocol=first_model)
        old = await first.create_session(channel="chat", session_id=sid, principal=OWNER)
        branch_id = (await expected(old))["branchId"]
        assert (await (await old.submit(branch_id=branch_id, request_id="old", content="old")).wait())["status"] == "completed"
        await first.close()

        denied = False
        checks = []
        async def authorize(access):
            nonlocal denied
            tool = access.get("tool", {})
            if (access["action"] == "read" and access.get("model") == "model/new"
                    and tool.get("name") == "old_lookup"):
                checks.append((access["model"], tuple(access["sources"])))
                if not denied:
                    denied = True
                    return False
            return True

        new_model = RecordingModel()
        second = await create_agent_server(data_dir=tmp_path, channels=[channel("2", "new", "new_lookup")],
                                           providers=[provider], registered_tools=[new_tool],
                                           implementation_hashes={"chat": HASH_B}, authorize=authorize,
                                           resolve_credential=lambda *_: "key", protocol=new_model)
        session = await second.open_session(channel="chat", session_id=sid, principal=OWNER)
        before = await session.view()
        await session.rebind(expected_head=before["branch"], implementation_hash=HASH_B)
        submission = await session.submit(branch_id=(await expected(session))["branchId"],
                                          request_id="new", content="new")
        result = await submission.wait()
        assert result == {"status": "failed", "code": "authorization-revoked"}
        assert checks and checks[0][0] == "model/new" and "old-source" in checks[0][1]
        assert denied and new_model.requests == []
        # The rejection was specific to delivery of old evidence to model/new; owner history remains readable.
        assert (await session.messages())["items"]
        await second.close()

    asyncio.run(scenario())


def test_rebind_persists_but_cold_open_waits_for_explicit_recover(tmp_path):
    async def scenario():
        sid = str(uuid4())
        first = await server(tmp_path, chat(), HASH_A, Model())
        session = await first.create_session(channel="chat", session_id=sid, principal=OWNER)
        await (await session.submit(branch_id=(await expected(session))["branchId"], request_id="before",
                                    content="before")).wait()
        await first.close()

        second = await server(tmp_path, chat(version="2"), HASH_B, Model())
        session = await second.open_session(channel="chat", session_id=sid, principal=OWNER)
        await session.rebind(expected_head=await expected(session), implementation_hash=HASH_B)
        await second.close()

        model = Model()
        third = await server(tmp_path, chat(version="2"), HASH_B, model)
        reopened = await third.open_session(channel="chat", session_id=sid, principal=OWNER)
        assert (await reopened.view())["implementation"]["compatible"]
        assert not reopened._stored.ready
        with pytest.raises(ServiceError) as error:
            await reopened.submit(branch_id=(await expected(reopened))["branchId"],
                                  request_id="after", content="after")
        assert error.value.code == "session-blocked"
        await third.recover()
        assert (await (await reopened.submit(branch_id=(await expected(reopened))["branchId"],
                                              request_id="after", content="after")).wait())["status"] == "completed"
        assert len(model.requests) == 1
        await third.close()

    asyncio.run(scenario())
