import asyncio
from copy import deepcopy
import json
import tempfile
import threading
from uuid import uuid4

import pytest
from aiohttp.test_utils import TestClient, TestServer

from solaris_agent import (ServiceError, create_agent_server, define_tool,
                           define_interactive_channel, define_workflow_channel)
from http_server import create_http_app
from solaris_agent.core import _validate
from solaris_agent.core.storage.timeline import overlay


OWNER = {"namespace": "structured-errors", "id": "owner", "scope": "test"}
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}]}
END = {"type": "object", "properties": {"result": {"type": "string"}},
       "required": ["result"], "additionalProperties": False}
ROLE = {"model": "model/text", "instructions": "Test", "sampling": {"maxOutputTokens": 64}, "end": END}


def tool_call(name, args):
    return {"id": str(uuid4()), "name": name, "arguments": json.dumps(args)}


def tool_response(*calls):
    return {"type": "result", "text": "", "stop": "tools", "toolCalls": list(calls)}


def workflow_channel(advance, *, tools=(), role=None):
    return define_workflow_channel(
        name="errors", version="1", tools=tools,
        configurations={"analysis": role or ROLE}, initial=lambda _: {}, advance=advance,
        read_output=lambda text, _: text,
    )


async def create_core(path, channel, model, *, tools=()):
    return await create_agent_server(
        data_dir=path, channels=[channel], providers=[PROVIDER], implementation_hashes={channel.name: "a" * 64 for channel in [channel]},
        authorize=lambda _: True, resolve_credential=lambda *_: "test-secret", protocol=model,
        registered_tools=tools,
    )


def test_service_error_details_are_optional_json_objects():
    assert ServiceError("legacy").details is None
    details = {"constraint": "target", "target": "worker"}
    assert ServiceError("denied", details=details).details == details
    with pytest.raises(TypeError, match="JSON object"):
        ServiceError("denied", details=["worker"])


def test_delegation_target_rejection_has_safe_constraint_details(tmp_path):
    async def scenario():
        class Model:
            def __init__(self):
                self.requests = []

            async def stream(self, request):
                self.requests.append(request)
                if len(self.requests) == 1:
                    yield tool_response(tool_call("conversation_create", {"key": "child", "target": "worker",
                                                                            "material": "work"}))
                else:
                    yield {"type": "result", "text": "done", "stop": "stop"}

        role = {key: value for key, value in {**ROLE, "instructions": "PARENT"}.items() if key != "end"}
        channel = define_interactive_channel(
            name="errors", version="1", conversation=role,
            delegation={"targets": {"worker": ROLE}, "maxGeneration": 1, "maxChildren": 1},
            configuration={"delegation": {"targets": ["worker"]}},
        )
        model = Model()
        core = await create_core(tmp_path, channel, model)
        try:
            session = await core.create_session(channel="errors", session_id=str(uuid4()), principal=OWNER)
            branch_id = (await session.view())["branch"]["branchId"]
            await session.configure(values={"delegation": {"targets": []}}, branch_id=branch_id)
            receipt = await session.submit(request_id="run", content="run", branch_id=branch_id)
            assert await asyncio.wait_for(receipt.wait(), 3) == {"status": "completed", "output": "done"}
            tool_message = next(message["content"] for message in model.requests[1]["payload"]["messages"]
                                if message["role"] == "tool")
            error = json.loads(tool_message)["error"]
            assert error["code"] == "delegation-target-not-allowed"
            assert error["details"] == {"constraint": "target", "target": "worker",
                                         "conversationId": (await session.view())["conversationId"]}
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("details", [None, {"constraint": "execution", "limit": 3}])
def test_accepted_failure_details_match_sse_poll_and_cold_read(tmp_path, details):
    async def scenario():
        async def advance(_checkpoint, _context):
            raise ServiceError("execution-denied", details=details)

        channel = workflow_channel(advance)
        core = await create_core(tmp_path, channel, type("Idle", (), {"stream": lambda *_: None})())

        async def authenticate(_request):
            return OWNER

        client = TestClient(TestServer(create_http_app(core, authenticate)))
        await client.start_server()
        session_id = str(uuid4())
        path = f"/channels/errors/sessions/{session_id}"
        try:
            created = await client.put(path, json={})
            assert created.status == 201
            branch_id = (await created.json())["branch"]["branchId"]
            accepted = await client.post(path + "/inputs", json={"requestId": "failed", "content": "run",
                                                                    "branchId": branch_id})
            assert accepted.status == 202
            assert (await accepted.json())["status"] == "accepted"

            session = await core.open_session(channel="errors", session_id=session_id, principal=OWNER)
            assert await asyncio.wait_for(session.submission("failed").wait(), 3) == {
                "status": "failed", "code": "execution-denied"}

            stream = await client.get(path + "/inputs/failed/events")
            events = []
            for block in (await stream.text()).strip().split("\n\n"):
                lines = block.splitlines()
                data = next((line[6:] for line in lines if line.startswith("data: ")), None)
                if data is not None:
                    events.append((next((line[7:] for line in lines if line.startswith("event: ")), ""),
                                   json.loads(data)))
            result = next(event for name, event in events if name == "result")
            polled = await (await client.get(path + "/inputs/failed")).json()
            expected = {"code": "execution-denied", "message": "execution-denied"}
            if details is not None:
                expected["details"] = details
            assert result["input"]["error"] == expected
            assert polled["error"] == expected
            persisted = session._stored.records["input:failed"]
            tampered_values = []
            if details is None:
                added = deepcopy(persisted)
                added["stop"]["details"] = {"constraint": "rewritten"}
                added["terminal"]["details"] = {"constraint": "rewritten"}
                tampered_values.append(added)
            else:
                changed = deepcopy(persisted)
                changed["stop"]["details"] = {"constraint": "rewritten"}
                changed["terminal"]["details"] = {"constraint": "rewritten"}
                tampered_values.append(changed)
                deleted = deepcopy(persisted)
                deleted["stop"].pop("details")
                deleted["terminal"].pop("details")
                tampered_values.append(deleted)
            for tampered in tampered_values:
                changes = [{"id": "input:failed", "value": tampered}]
                candidate = overlay(session._stored.records, changes)
                with pytest.raises(ServiceError, match="corrupt-session"):
                    _validate(candidate, session._stored.records)
                with pytest.raises(ServiceError, match="corrupt-session"):
                    session._stored.journal._prepare(changes)
        finally:
            await client.close()
            await core.close()

        cold = await create_core(tmp_path, channel, type("Idle", (), {"stream": lambda *_: None})())
        try:
            reopened = await cold.open_session(channel="errors", session_id=session_id, principal=OWNER)
            assert (await reopened.find_input("failed"))["error"] == expected
        finally:
            await cold.close()
    asyncio.run(scenario())


def test_http_preaccept_service_error_keeps_optional_details_shape():
    async def scenario():
        state = {"error": ServiceError("preflight-denied", 403, {"constraint": "target", "target": "worker"})}

        async def authenticate(_request):
            raise state["error"]

        client = TestClient(TestServer(create_http_app(None, authenticate)))
        await client.start_server()
        try:
            response = await client.get("/channels/errors/sessions")
            assert response.status == 403
            assert await response.json() == {"error": {"code": "preflight-denied", "message": "preflight-denied",
                                                        "details": {"constraint": "target", "target": "worker"}}}
            state["error"] = ServiceError("legacy-denied", 403)
            response = await client.get("/channels/errors/sessions")
            assert await response.json() == {"error": {"code": "legacy-denied", "message": "legacy-denied"}}
        finally:
            await client.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["tool-not-allowed", "callback-details", "callback-legacy"])
def test_tool_error_receipt_and_fact_keep_only_structured_details(tmp_path, mode):
    async def scenario():
        details = {"constraint": "catalog", "target": "public-index"}
        facts = []

        async def advance(_checkpoint, context):
            result = await context.investigate("report", "analysis", "task")
            if result["status"] == "completed":
                facts.extend((await context.tool_facts(result["ref"]))["items"])
                await context.finish("done")

        if mode == "tool-not-allowed":
            lookup = define_tool(name="lookup", description="Lookup", parameters={"type": "object"},
                                 execute=lambda *_: {"data": {"value": "private-result"}})
            channel = workflow_channel(advance, tools=(), role=ROLE)
            expected_code = "tool-not-allowed"
            expected_details = None
        else:
            async def execute(_args, _context):
                raise ServiceError("lookup-denied", details=None if mode == "callback-legacy" else details)
            lookup = define_tool(name="lookup", description="Lookup", parameters={"type": "object"}, execute=execute)
            channel = workflow_channel(advance, tools=["lookup"], role={**ROLE, "tools": ["lookup"]})
            expected_code = "lookup-denied"
            expected_details = None if mode == "callback-legacy" else details

        class Model:
            def __init__(self):
                self.requests = []

            async def stream(self, request):
                self.requests.append(request)
                if len(self.requests) == 1:
                    yield tool_response(tool_call("lookup", {"secretArgument": "must-not-leak"}))
                elif len(self.requests) == 2:
                    yield tool_response(tool_call("end", {"result": "done"}))
                else:
                    raise AssertionError("unexpected model sampling")

        model = Model()
        core = await create_core(tmp_path, channel, model, tools=[lookup])
        try:
            session = await core.create_session(channel="errors", session_id=str(uuid4()), principal=OWNER)
            receipt = await session.submit(request_id="run", content="run",
                                           branch_id=(await session.view())["branch"]["branchId"])
            assert await asyncio.wait_for(receipt.wait(), 3) == {"status": "completed", "output": "done"}
            facts_by_name = {fact["name"]: fact for fact in facts}
            call_fact = facts_by_name["lookup"]
            expected_outcome = "not-executed" if mode == "tool-not-allowed" else "unknown"
            assert call_fact["outcome"] == expected_outcome and call_fact["code"] == expected_code
            if mode == "tool-not-allowed":
                expected_details = call_fact["details"]
                assert expected_details == {"constraint": "conversation-tools", "tool": "lookup",
                                            "conversationId": expected_details["conversationId"],
                                            "callRef": call_fact["callRef"]}
            error_message = next(message["content"] for message in model.requests[1]["payload"]["messages"]
                                 if message["role"] == "tool" and message["content"] != "Tool response saved.")
            if expected_details is None:
                assert error_message == f"Tool error: {expected_code}."
                assert "details" not in call_fact
            else:
                error = json.loads(error_message)["error"]
                assert error == {"code": expected_code, "message": expected_code, "details": expected_details}
                assert call_fact["details"] == expected_details
                assert "must-not-leak" not in json.dumps(error)
                assert "private-result" not in json.dumps(error)
            call_key = "call:" + call_fact["callRef"]
            persisted = session._stored.records[call_key]
            tampered = deepcopy(persisted)
            if "details" in tampered:
                tampered["details"] = {"constraint": "rewritten"}
            else:
                tampered["details"] = {"constraint": "added-after-close"}
            changes = [{"id": call_key, "value": tampered}]
            candidate = overlay(session._stored.records, changes)
            with pytest.raises(ServiceError, match="corrupt-session"):
                _validate(candidate, session._stored.records)
            with pytest.raises(ServiceError, match="corrupt-session"):
                session._stored.journal._prepare(changes)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_first_cancellation_stop_cannot_be_replaced_by_late_error_details(tmp_path):
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()

        async def advance(_checkpoint, _context):
            entered.set()
            await release.wait()
            raise ServiceError("late-error", details={"constraint": "tool"})

        core = await create_core(tmp_path, workflow_channel(advance), type("Idle", (), {"stream": lambda *_: None})())
        try:
            session = await core.create_session(channel="errors", session_id=str(uuid4()), principal=OWNER)
            submission = await session.submit(request_id="run", content="run",
                                              branch_id=(await session.view())["branch"]["branchId"])
            await asyncio.wait_for(entered.wait(), 2)
            old_epoch = session._stored.epoch
            await session.cancel(branch_id=(await session.view())["branch"]["branchId"])
            release.set()
            await session._stored.save_stop("run", "failed", "late-error", old_epoch,
                                            {"constraint": "tool"})
            result = await asyncio.wait_for(submission.wait(), 2)
            view = await session.find_input("run")
            assert result == {"status": "cancelled", "code": "cancelled"}
            assert view["error"] == {"code": "cancelled", "message": "cancelled"}
            assert "details" not in view["error"]
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


def test_failed_stop_write_does_not_publish_error_details(tmp_path):
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()

        async def advance(_checkpoint, _context):
            entered.set()
            await release.wait()
            raise ServiceError("write-failed-result", details={"constraint": "tool"})

        channel = workflow_channel(advance)
        core = await create_core(tmp_path, channel, type("Idle", (), {"stream": lambda *_: None})())
        session_id = str(uuid4())
        session = await core.create_session(channel="errors", session_id=session_id, principal=OWNER)
        receipt = await session.submit(request_id="run", content="run",
                                       branch_id=(await session.view())["branch"]["branchId"])
        await asyncio.wait_for(entered.wait(), 2)

        class FailingFile:
            def __init__(self, handle):
                self.handle = handle
                self.failed = threading.Event()

            def write(self, _data):
                self.failed.set()
                raise OSError("injected stop write failure")

            def close(self):
                self.handle.close()

        writer = FailingFile(session._stored.journal._handle)
        session._stored.journal._handle = writer
        release.set()
        await asyncio.wait_for(asyncio.to_thread(writer.failed.wait, 3), 4)
        assert session._stored.journal.faulted
        assert "stop" not in session._stored.input("run")
        await core.close()

        cold = await create_core(tmp_path, channel, type("Idle", (), {"stream": lambda *_: None})())
        try:
            reopened = await cold.open_session(channel="errors", session_id=session_id, principal=OWNER)
            view = await reopened.find_input("run")
            assert view is not None and "error" not in view
            assert view["status"] != "failed"
        finally:
            await cold.close()
        assert receipt.created
    asyncio.run(scenario())
