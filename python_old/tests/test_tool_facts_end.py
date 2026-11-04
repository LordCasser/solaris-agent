import asyncio
from contextlib import nullcontext
import json
from unittest.mock import patch
from uuid import uuid4

import pytest

from solaris_agent import ServiceError, create_agent_server, define_loop_channel, define_tool, define_workflow_channel

OWNER = {"namespace": "facts", "id": "owner", "scope": "test"}
PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 100000, "maxOutputTokens": 128}]}
SCHEMA = {"type": "object", "properties": {"report": {"type": "string"}}, "required": ["report"], "additionalProperties": False}
ROLE = {"model": "model/text", "instructions": "Investigate.",
        "sampling": {"maxOutputTokens": 128}, "end": SCHEMA}


def call(name="end", args=None, identifier="end-call"):
    return {"id": identifier, "name": name, "arguments": json.dumps({"report": "candidate"} if args is None else args)}


def response(*calls):
    return {"type": "result", "text": "", "stop": "tools", "toolCalls": list(calls)}


class Model:
    def __init__(self, results):
        self.results, self.requests = results, []

    async def stream(self, request):
        self.requests.append(request)
        yield self.results[len(self.requests)-1]


def channel(role=None, advance=None, kind="workflow"):
    async def complete(_checkpoint, context):
        result = await context.investigate("analysis", "analyst", "task")
        if result["status"] == "completed":
            facts = await context.tool_facts(result["ref"])
            assert facts["items"][-1]["callRef"] == result["callRef"]
            await context.finish("accepted")
    factory = define_loop_channel if kind == "loop" else define_workflow_channel
    return factory(name="workflow", version="1", configurations={"analyst": role or ROLE},
                   tools=(role or ROLE).get("tools", []), initial=lambda _: {}, advance=advance or complete,
                   read_output=lambda text, _: text, **({"interval_ms": 60000} if kind == "loop" else {}))


async def open_core(directory, definition, model, tools=(), authorize=lambda _: True, **options):
    return await create_agent_server(data_dir=directory, channels=[definition], providers=[PROVIDER],
                                     implementation_hashes={channel.name: "d"*64 for channel in [definition]}, authorize=authorize,
                                     resolve_credential=lambda *_: "key", protocol=model, registered_tools=tools, **options)


async def session(core):
    return await core.create_session(channel="workflow", session_id=str(uuid4()), principal=OWNER)


def ref_for(handle):
    return next(k for k in handle._stored.records if k.startswith("conversation:"))


async def finish(handle):
    return await asyncio.wait_for(handle.submission("run").wait(), 3)


@pytest.mark.parametrize("kind", ["workflow", "loop"])
def test_end_is_frozen_visible_and_completes_without_extra_sampling(tmp_path, kind):
    async def scenario():
        role = {**ROLE, "tools": []}
        definition = channel(role, kind=kind)
        model = Model([response(call())])
        core = await open_core(tmp_path, definition, model)
        try:
            definition.config["configurations"]["analyst"]["end"] = {"type": "object", "required": ["changed"]}
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert await finish(handle) == {"status": "completed", "output": "accepted"}
            assert len(model.requests) == 1
            payload = model.requests[0]["payload"]
            assert payload["tools"][-1]["name"] == "end"
            assert payload["tools"][-1]["parameters"] == SCHEMA
            assert "must call end" in payload["messages"][0]["content"]
            fact, = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
            assert fact["outcome"] == "succeeded" and fact["arguments"] == {"value": {"report": "candidate"}}
            assert fact["evidence"] == fact["arguments"]
            assert fact["conversationId"] == handle._stored.records[ref_for(handle)]["id"]
            assert fact["investigationRef"] == ref_for(handle)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_fact_reads_recheck_lifecycle_after_authorization_and_before_delivery(tmp_path):
    async def scenario():
        session_id = str(uuid4())
        pause_reads = False
        entered, release = asyncio.Event(), asyncio.Event()

        async def authorize(access):
            if (pause_reads and access["action"] == "read"
                    and access.get("tool", {}).get("name") == "lookup"):
                entered.set()
                await release.wait()
                return False
            return True

        lookup = define_tool(name="lookup", description="Lookup", parameters={"type": "object"},
                             execute=lambda *_: {"data": "evidence-" + "x" * 512})
        role = {**ROLE, "tools": ["lookup"]}
        model = Model([response(call("lookup", {}, "lookup-call")), response(call())])
        core = await open_core(tmp_path, channel(role), model, [lookup], authorize,
                               max_model_output_bytes=128)
        try:
            handle = await core.create_session(channel="workflow", session_id=session_id, principal=OWNER)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"),
                                request_id="run", content="task")
            assert await finish(handle) == {"status": "completed", "output": "accepted"}
            ref = ref_for(handle)
            facts = (await handle.tool_facts(ref, request_id="run"))["items"]
            lookup_fact = next(item for item in facts if item["name"] == "lookup")
            assert "ref" in lookup_fact["evidence"]
            assert "value" in lookup_fact["arguments"]

            pause_reads = True
            reading = asyncio.create_task(handle.read_tool_value(
                ref, lookup_fact["callRef"], "evidence", request_id="run"))
            await asyncio.wait_for(entered.wait(), 3)
            await core.delete_session(channel="workflow", session_id=session_id, principal=OWNER)
            fresh = await core.create_session(channel="workflow", session_id=session_id, principal=OWNER)
            release.set()
            with pytest.raises(ServiceError, match="session-closed"):
                await reading

            for read in (
                lambda: handle.tool_facts(ref, request_id="run", until_commit=1),
                lambda: handle.read_tool_value(ref, lookup_fact["callRef"], "arguments", request_id="run"),
                lambda: handle.read_tool_value(ref, lookup_fact["callRef"], "evidence", request_id="run"),
            ):
                with pytest.raises(ServiceError, match="session-closed"):
                    await read()
            assert fresh._stored is not handle._stored
            assert not fresh._stored.records.get("call:" + lookup_fact["callRef"])
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["schema", "denied"])
def test_end_definition_and_permission_fail_explicitly(tmp_path, mode):
    async def scenario():
        role = {k: v for k, v in ROLE.items() if k != "end"} if mode == "schema" else ROLE
        model = Model([{"type": "result", "text": "I called all tools successfully", "stop": "stop"}])
        core = await open_core(tmp_path, channel(role), model,
                               authorize=lambda a: not (mode == "denied" and a.get("tool", {}).get("name") == "end"))
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            expected = "missing-end-schema" if mode == "schema" else "tool-permission-denied"
            assert await finish(handle) == {"status": "failed", "code": expected}
            assert len(model.requests) == 0
        finally:
            await core.close()
    asyncio.run(scenario())


def test_end_and_mcp_names_are_reserved():
    from solaris_agent.mcp import define_mcp_tool
    with pytest.raises(ServiceError, match="reserved-tool-name"):
        define_tool(name="end", description="override", parameters=SCHEMA, execute=lambda *_: {})
    with pytest.raises(ServiceError, match="reserved-tool-name"):
        define_mcp_tool(name="end", description="override", parameters=SCHEMA, url="https://example.invalid/mcp", tool="end")
    with pytest.raises(ServiceError, match="invalid-end-schema"):
        channel({**ROLE, "end": {"type": "object", "required": 1}})


@pytest.mark.parametrize("batch", ["mixed", "multiple", "invalid"])
def test_invalid_end_batches_pair_every_call_before_any_dispatch_and_allow_correction(tmp_path, batch):
    async def scenario():
        executions = []
        tool = define_tool(name="lookup", description="lookup", parameters={"type": "object"}, execute=lambda *_: executions.append(1))
        first = [call(args={})] if batch == "invalid" else [call(), call("lookup", {}, "lookup")] if batch == "mixed" else [call(), call(identifier="second-end")]
        model = Model([response(*first), response(call(identifier="valid-end"))])
        core = await open_core(tmp_path, channel({**ROLE, "tools": ["lookup"]}), model, [tool])
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert (await finish(handle))["status"] == "completed"
            assert executions == [] and len(model.requests) == 2
            facts = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
            rejected = [f for f in facts if f["outcome"] == "not-executed"]
            assert len(rejected) == len(first)
            assert all(f["code"] == ("invalid-tool-arguments" if batch == "invalid" else "end-exclusive-batch") for f in rejected)
            assert all("arguments" not in f for f in rejected)
            receipts = [m for m in model.requests[1]["payload"]["messages"] if m["role"] == "tool"]
            assert {m["callId"] for m in receipts} == {c["id"] for c in first}
        finally:
            await core.close()
    asyncio.run(scenario())


def test_large_values_paging_authorization_and_terminal_restart_are_read_only(tmp_path):
    async def scenario():
        granted = True
        value = {"report": "材料" * 12000}
        tool = define_tool(name="lookup", description="lookup", sources=["records"], parameters=SCHEMA,
                           execute=lambda args, _: {"data": args})
        definition = channel({**ROLE, "tools": ["lookup"]})
        model = Model([response(call("lookup", value, "lookup")), response(call(args=value))])
        def authorize(access):
            return granted or access["action"] != "read" or "records" not in access["sources"]
        core = await open_core(tmp_path, definition, model, [tool], authorize)
        handle = await session(core)
        sid = handle.session_id
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert (await finish(handle))["status"] == "completed"
            ref = ref_for(handle)
            first = await handle.tool_facts(ref, request_id="run", limit=1, max_bytes=2048)
            second = await handle.tool_facts(ref, request_id="run", cursor=first["cursor"], max_bytes=2048)
            assert "cursor" not in second and len(second["items"]) == 1
            fact = first["items"][0]
            assert "ref" in fact["arguments"] and "ref" in fact["evidence"]
            for field in ("arguments", "evidence"):
                offset, pieces = 0, []
                while True:
                    part = await handle.read_tool_value(ref, fact["callRef"], field, request_id="run", offset=offset, max_bytes=1024)
                    assert len(part["text"].encode()) <= 1024
                    pieces.append(part["text"])
                    offset = part["nextOffset"]
                    if part["done"]:
                        break
                assert json.loads("".join(pieces)) == value
            before = await handle.tool_facts(ref, request_id="run", until_commit=fact["commitSeq"])
            assert len(before["items"]) == 1
            with pytest.raises(ServiceError, match="investigation-forbidden"):
                await handle.tool_facts(ref, request_id="other")
            granted = False
            with pytest.raises(ServiceError, match="forbidden"):
                await handle.tool_facts(ref, request_id="run")
            with pytest.raises(ServiceError, match="forbidden"):
                await handle.read_tool_value(ref, fact["callRef"], "evidence", request_id="run")
            granted = True
        finally:
            await core.close()
        never_model = Model([])
        core = await open_core(tmp_path, definition, never_model, [tool], authorize)
        try:
            reopened = await core.open_session(channel="workflow", session_id=sid, principal=OWNER)
            assert await reopened.tool_facts(ref, request_id="run", until_commit=first["untilCommit"], limit=1, max_bytes=2048) == first
            assert never_model.requests == []
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("boundary", ["evidence", "receipt", "terminal", "terminal-expired", "checkpoint"])
def test_end_recovery_reuses_original_candidate_at_each_commit_boundary(tmp_path, boundary):
    async def scenario():
        from solaris_agent.core import now
        child_deadline = now() + 10000
        async def advance(checkpoint, context):
            if checkpoint:
                await context.finish("accepted")
                return
            result = await context.investigate("analysis", "analyst", "task", deadline_at=child_deadline)
            if result["status"] == "completed":
                assert result["candidate"] == {"value": {"report": "candidate"}}
                await context.save({"accepted": result["callRef"]})
        definition = channel(advance=advance)
        model = Model([response(call())])
        core = await open_core(tmp_path, definition, model)
        handle = await session(core)
        sid = handle.session_id
        stored = handle._stored
        original = stored.journal.acommit
        stopped = asyncio.Event()
        async def interrupt(changes):
            seq = await original(changes)
            hit = any((e["id"].startswith("call:") and ("evidence" in e["value"] if boundary == "evidence" else "outcome" in e["value"])) if boundary in ("evidence", "receipt") else
                      (e["id"].startswith("conversation:") and e["value"].get("turn", {}).get("terminal")) if boundary in ("terminal", "terminal-expired") else
                      (e["id"].startswith("workflow:") and e["value"].get("revision") == 1) for e in changes)
            if hit and not stopped.is_set():
                stored.ready = False
                stored.epoch += 1
                stopped.set()
            return seq
        stored.journal.acommit = interrupt
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(stopped.wait(), 3)
            assert len(model.requests) == 1
        finally:
            await core.close()
        original_call = next(v for k, v in stored.records.items() if k.startswith("call:"))
        core = await open_core(tmp_path, definition, Model([]))
        try:
            handle = await core.open_session(channel="workflow", session_id=sid, principal=OWNER)
            with patch("solaris_agent.core._state.now", return_value=child_deadline) if boundary == "terminal-expired" else nullcontext():
                await handle.resume()
                assert (await finish(handle))["status"] == "completed"
            fact, = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
            assert fact["callRef"] == original_call["callRef"] and fact["outcome"] == "succeeded"
            assert next(v for k, v in handle._stored.records.items() if k.startswith("call:"))["attempts"] == 1
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("error", [False, True])
def test_controlled_mcp_uses_the_same_committed_fact_and_end_path(tmp_path, error):
    mcp = pytest.importorskip("mcp")
    from mcp.types import CallToolResult, TextContent, Tool as McpTool
    from solaris_agent.mcp import define_mcp_tool
    from test_mcp import FakeSession, direct_async_client_patch
    async def scenario():
        FakeSession.tools = [McpTool(name="lookup", inputSchema={"type": "object"})]
        FakeSession.result = CallToolResult(content=[TextContent(text="found")], isError=error)
        tool = define_mcp_tool(name="lookup", description="lookup", parameters={"type": "object"}, url="https://example.invalid/mcp", tool="lookup")
        core = await open_core(tmp_path, channel({**ROLE, "tools": ["lookup"]}), Model([response(call("lookup", {}, "lookup")), response(call())]), [tool])
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert (await finish(handle))["status"] == "completed"
            facts = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
            lookup = next(f for f in facts if f["name"] == "lookup")
            assert lookup["outcome"] == ("failed" if error else "succeeded")
            assert lookup["isError"] is error
            assert "evidence" in lookup
        finally:
            await core.close()
    with patch.object(mcp, "ClientSession", FakeSession), direct_async_client_patch():
        asyncio.run(scenario())


def test_cancel_after_end_evidence_keeps_evidence_without_success(tmp_path):
    async def scenario():
        saved, checking = asyncio.Event(), asyncio.Event()
        async def authorize(access):
            if saved.is_set() and access["action"] == "tool" and access.get("tool", {}).get("name") == "end":
                checking.set()
                await asyncio.Event().wait()
            return True
        model = Model([response(call())])
        core = await open_core(tmp_path, channel(), model, authorize=authorize)
        handle = await session(core)
        commit = handle._stored.journal.acommit
        async def observe(changes):
            seq = await commit(changes)
            if any(e["id"].startswith("call:") and e["value"].get("evidence") for e in changes):
                saved.set()
            return seq
        handle._stored.journal.acommit = observe
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(checking.wait(), 3)
            await handle.cancel(branch_id=handle._stored.records.get("current", {}).get("branchId"), )
            assert await finish(handle) == {"status": "cancelled", "code": "cancelled"}
            fact, = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
            assert fact["outcome"] == "cancelled" and fact["code"] == "cancelled"
            assert fact["evidence"] == {"value": {"report": "candidate"}}
            assert len(model.requests) == 1
        finally:
            await core.close()
    asyncio.run(scenario())


def test_cancel_after_child_terminal_prevents_parent_adoption(tmp_path):
    async def scenario():
        child_done, release = asyncio.Event(), asyncio.Event()
        async def advance(_checkpoint, context):
            result = await context.investigate("analysis", "analyst", "task")
            if result["status"] == "completed":
                child_done.set()
                await release.wait()
                await context.finish("must not publish")
        core = await open_core(tmp_path, channel(advance=advance), Model([response(call())]))
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(child_done.wait(), 3)
            await handle.cancel(branch_id=handle._stored.records.get("current", {}).get("branchId"), )
            release.set()
            assert await finish(handle) == {"status": "cancelled", "code": "cancelled"}
            fact, = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
            assert fact["outcome"] == "succeeded"
            assert (await handle.find_input("run"))["status"] == "cancelled"
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


def test_end_candidate_survives_sigkill_before_parent_checkpoint(tmp_path):
    import signal
    import sys
    from pathlib import Path
    child = r'''
import asyncio,json,sys
from pathlib import Path
sys.path.insert(0,sys.argv[2])
from test_tool_facts_end import channel,open_core,session,Model,response,call
async def main():
    async def advance(_,context):
        result=await context.investigate("analysis","analyst","task")
        if result["status"]=="completed":
            facts=await context.tool_facts(result["ref"])
            print(json.dumps({"result":result,"facts":facts}),flush=True)
            await asyncio.Event().wait()
    core=await open_core(sys.argv[1],channel(advance=advance),Model([response(call())]))
    handle=await session(core)
    print(handle.session_id,flush=True)
    await handle.submit(branch_id=(await handle.view()).get("branch", {}).get("branchId"), request_id="run",content="task")
    await asyncio.Event().wait()
asyncio.run(main())
'''
    async def scenario():
        process = await asyncio.create_subprocess_exec(sys.executable, "-c", child, str(tmp_path), str(Path(__file__).parent),
                                                       stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            sid = (await asyncio.wait_for(process.stdout.readline(), 10)).decode().strip()
            line = await asyncio.wait_for(process.stdout.readline(), 10)
            assert line, (await process.stderr.read()).decode()
            saved = json.loads(line)
        finally:
            if process.returncode is None:
                process.send_signal(signal.SIGKILL)
            await process.wait()
        assert process.returncode == -signal.SIGKILL
        no_model = Model([])
        core = await open_core(tmp_path, channel(), no_model)
        try:
            handle = await core.open_session(channel="workflow", session_id=sid, principal=OWNER)
            assert await handle.tool_facts(saved["result"]["ref"], request_id="run", until_commit=saved["facts"]["untilCommit"]) == saved["facts"]
            assert no_model.requests == []
            await handle.resume()
            assert (await finish(handle))["status"] == "completed"
            assert no_model.requests == []
            assert saved["result"]["callRef"] == saved["facts"]["items"][0]["callRef"]
        finally:
            await core.close()
    asyncio.run(scenario())


def test_page_can_reference_inline_values_and_rejects_invalid_ranges_and_tampered_terminal(tmp_path):
    from copy import deepcopy
    from solaris_agent.core import _validate
    async def scenario():
        model = Model([response(call(args={"report": "x"*6000}))])
        core = await open_core(tmp_path, channel(), model)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert (await finish(handle))["status"] == "completed"
            ref = ref_for(handle)
            facts = await handle.tool_facts(ref, request_id="run", max_bytes=1024)
            assert len(json.dumps(facts, ensure_ascii=False, separators=(",", ":")).encode()) <= 1024
            fact, = facts["items"]
            assert "ref" in fact["arguments"] and "ref" in fact["evidence"]
            for options, code in (({"limit": 0}, "invalid-fact-range"), ({"max_bytes": 65537}, "invalid-fact-range"), ({"max_bytes": 256}, "fact-page-too-small"), ({"cursor": "invalid"}, "invalid-cursor"), ({"until_commit": facts["untilCommit"]+1}, "invalid-commit")):
                with pytest.raises(ServiceError, match=code):
                    await handle.tool_facts(ref, request_id="run", **options)
            with pytest.raises(ServiceError, match="invalid-fact-range"):
                await handle.read_tool_value(ref, fact["callRef"], "evidence", request_id="run", offset=-1)
            original = handle._stored.records
            for corruption in ("isError", "other-investigation", "missing-call", "commitSeq"):
                records = deepcopy(original)
                call_record = records["call:"+fact["callRef"]]
                if corruption == "isError":
                    call_record["evidence"]["isError"] = True
                elif corruption == "other-investigation":
                    call_record["conversationKey"] = "wrong"
                elif corruption == "missing-call":
                    del records[ref]["turn"]["terminal"]["callRef"]
                else:
                    call_record["commitSeq"] = 0
                with pytest.raises(ServiceError, match="corrupt-session"):
                    _validate(records)
        finally:
            await core.close()
    asyncio.run(scenario())


def test_end_permission_revocation_after_receipt_prevents_terminal_success(tmp_path):
    async def scenario():
        granted = True
        def authorize(access):
            return granted or access["action"] != "tool" or access.get("tool", {}).get("name") != "end"
        core = await open_core(tmp_path, channel(), Model([response(call())]), authorize=authorize)
        handle = await session(core)
        original = handle._stored.journal.acommit
        async def revoke(changes):
            nonlocal granted
            seq = await original(changes)
            if any(e["id"].startswith("call:") and e["value"].get("outcome") for e in changes):
                granted = False
            return seq
        handle._stored.journal.acommit = revoke
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert await finish(handle) == {"status": "failed", "code": "tool-permission-denied"}
            assert handle._stored.records[ref_for(handle)]["turn"]["terminal"]["status"] == "failed"
        finally:
            await core.close()
    asyncio.run(scenario())


def test_fact_read_authorizes_each_tools_own_sources(tmp_path):
    async def scenario():
        restricted = False
        tools = [define_tool(name=name, description=name, parameters={"type": "object"}, sources=[name+"-source"], execute=lambda *_: {"data": "found"}) for name in ("alpha", "beta")]
        role = {**ROLE, "tools": ["alpha", "beta"]}
        async def advance(_checkpoint, context):
            result = await context.investigate("analysis", "analyst", "task")
            if result["status"] == "completed":
                await context.finish("accepted")
        def authorize(access):
            if not restricted or access["action"] != "read":
                return True
            name = access.get("tool", {}).get("name")
            return access["sources"] == ([name+"-source"] if name in ("alpha", "beta") else [])
        core = await open_core(tmp_path, channel(role, advance), Model([response(call("alpha", {}, "a"), call("beta", {}, "b")), response(call())]), tools, authorize)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert (await finish(handle))["status"] == "completed"
            restricted = True
            page = await handle.tool_facts(ref_for(handle), request_id="run")
            assert [f["name"] for f in page["items"]] == ["alpha", "beta", "end"]
            fact = page["items"][0]
            assert (await handle.read_tool_value(ref_for(handle), fact["callRef"], "evidence", request_id="run"))["text"] == '"found"'
        finally:
            await core.close()
    asyncio.run(scenario())


def test_unknown_end_authorization_blocks_until_explicit_resume_with_original_budget(tmp_path):
    async def scenario():
        current, checked = "unknown", asyncio.Event()
        def authorize(access):
            if access["action"] == "tool" and access.get("tool", {}).get("name") == "end":
                checked.set()
                return current
            return True
        model = Model([response(call())])
        core = await open_core(tmp_path, channel(), model, authorize=authorize)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            original = handle._stored.input("run")
            await asyncio.wait_for(checked.wait(), 3)
            for _ in range(100):
                view = await handle.find_input("run")
                if view["status"] == "blocked":
                    break
                await asyncio.sleep(0)
            assert view["status"] == "blocked" and "terminal" not in handle._stored.input("run")
            assert model.requests == []
            current = True
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="different")
            assert model.requests == []
            await handle.resume()
            assert (await finish(handle))["status"] == "completed" and len(model.requests) == 1
            assert handle._stored.input("run")["deadlineAt"] == original["deadlineAt"]
            conversation = handle._stored.records[ref_for(handle)]
            assert conversation["key"] == original["submissionId"]+":analysis"
            assert conversation["turn"]["deadlineAt"] == original["deadlineAt"]
        finally:
            await core.close()
    asyncio.run(scenario())


def test_compaction_preserves_end_schema_and_system_obligation(tmp_path):
    from solaris_agent import ModelError
    async def scenario():
        main_requests, summaries = [], []
        class CompactingModel:
            async def stream(self, request):
                if request["payload"]["messages"][0]["content"].startswith("Summarize only"):
                    summaries.append(request)
                    yield {"type": "result", "text": "任务与约束\n保留任务。\n事实与证据\n工具返回材料。\n已完成动作\n已查询。\n未决问题\n无记录\n当时的工作位置\n等待结束候选。", "stop": "stop"}
                    return
                main_requests.append(request)
                count = len(main_requests)
                if count == 3:
                    raise ModelError("context-overflow")
                yield response(call("lookup", {}, f"lookup-{count}")) if count < 3 else response(call())
        tool = define_tool(name="lookup", description="lookup", parameters={"type": "object"}, execute=lambda *_: {"data": "x"*6000})
        role = {**ROLE, "tools": ["lookup"], "context": {"headroomTokens": 0, "keepRecentTokens": 500}}
        core = await open_core(tmp_path, channel(role), CompactingModel(), [tool])
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert (await finish(handle))["status"] == "completed"
            assert len(main_requests) == 4 and len(summaries) == 1
            assert "tools" not in summaries[0]["payload"]
            for request in main_requests:
                payload = request["payload"]
                assert "must call end" in payload["messages"][0]["content"]
                assert next(t for t in payload["tools"] if t["name"] == "end")["parameters"] == SCHEMA
            assert any("Historical summary" in m["content"] for m in main_requests[-1]["payload"]["messages"])
        finally:
            await core.close()
    asyncio.run(scenario())


def test_direct_request_retains_text_and_interactive_end_is_an_unknown_tool(tmp_path):
    from solaris_agent import define_interactive_channel
    async def scenario():
        async def advance(_, context):
            result = await context.request("direct", "analyst", "task")
            if result["status"] == "completed":
                await context.finish(result["text"])
        direct_model = Model([{"type": "result", "text": "direct text", "stop": "stop"}])
        core = await open_core(tmp_path/"direct", channel(advance=advance), direct_model)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert await finish(handle) == {"status": "completed", "output": "direct text"}
            assert "tools" not in direct_model.requests[0]["payload"]
        finally:
            await core.close()
        interactive = define_interactive_channel(name="workflow", version="1", conversation={k: v for k, v in ROLE.items() if k != "end"})
        model = Model([response(call()), {"type": "result", "text": "chat text", "stop": "stop"}])
        core = await open_core(tmp_path/"interactive", interactive, model)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            assert await finish(handle) == {"status": "completed", "output": "chat text"}
            assert any("tool-not-allowed" in m["content"] for m in model.requests[-1]["payload"]["messages"] if m["role"] == "tool")
        finally:
            await core.close()
    asyncio.run(scenario())


def test_child_deadline_expiring_during_final_end_authorization_wins(tmp_path):
    import time
    async def scenario():
        paired, checking, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        child_deadline = int(time.time()*1000)+500
        async def authorize(access):
            if paired.is_set() and access["action"] == "tool" and access.get("tool", {}).get("name") == "end":
                checking.set()
                await release.wait()
            return True
        async def advance(_, context):
            result = await context.investigate("analysis", "analyst", "task", deadline_at=child_deadline)
            if result["status"] == "completed":
                await context.finish("must not publish")
        core = await open_core(tmp_path, channel(advance=advance), Model([response(call())]), authorize=authorize)
        handle = await session(core)
        original = handle._stored.journal.acommit
        async def observe(changes):
            seq = await original(changes)
            if any(e["id"].startswith("call:") and e["value"].get("outcome") for e in changes):
                paired.set()
            return seq
        handle._stored.journal.acommit = observe
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(checking.wait(), 3)
            await asyncio.sleep(max(0, (child_deadline-int(time.time()*1000)+10)/1000))
            release.set()
            assert await finish(handle) == {"status": "cancelled", "code": "deadline"}
            assert handle._stored.records[ref_for(handle)]["turn"]["terminal"] == {"status": "cancelled", "code": "deadline"}
            assert handle._stored.input("run")["deadlineAt"] > child_deadline
        finally:
            release.set()
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("decision", [False, "unknown"])
def test_final_receipt_permission_denial_pairs_and_unknown_blocks_without_resampling(tmp_path, decision):
    async def scenario():
        saved, checked = asyncio.Event(), asyncio.Event()
        post_evidence_checks = 0
        restored = False
        def authorize(access):
            nonlocal post_evidence_checks
            if saved.is_set() and access["action"] == "tool" and access.get("tool", {}).get("name") == "end":
                post_evidence_checks += 1
                if post_evidence_checks >= 2 and not restored:
                    checked.set()
                    return decision
            return True
        model = Model([response(call())])
        core = await open_core(tmp_path, channel(), model, authorize=authorize)
        handle = await session(core)
        original = handle._stored.journal.acommit
        async def observe(changes):
            seq = await original(changes)
            if any(e["id"].startswith("call:") and e["value"].get("evidence") for e in changes):
                saved.set()
            return seq
        handle._stored.journal.acommit = observe
        try:
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(checked.wait(), 3)
            if decision is False:
                assert await finish(handle) == {"status": "failed", "code": "tool-permission-denied"}
                fact, = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
                assert fact["outcome"] == "failed" and fact["code"] == "tool-permission-denied" and "evidence" in fact
            else:
                for _ in range(100):
                    if (await handle.find_input("run"))["status"] == "blocked":
                        break
                    await asyncio.sleep(0)
                assert (await handle.find_input("run"))["status"] == "blocked"
                assert (await handle.tool_facts(ref_for(handle), request_id="run"))["items"] == []
                restored = True
                await handle.resume()
                assert (await finish(handle))["status"] == "completed"
            assert len(model.requests) == 1
        finally:
            await core.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("checkpoint", range(2, 9), ids=["pre-permit", "pre-bind", "post-bind", "post-attempt", "post-evidence", "pre-receipt", "pre-terminal"])
@pytest.mark.parametrize("decision", [False, "unknown"])
def test_all_end_permission_checkpoints_settle_or_block_without_orphaning_calls(tmp_path, checkpoint, decision):
    async def scenario():
        checked = asyncio.Event()
        count, restored = 0, False
        def authorize(access):
            nonlocal count
            if access["action"] == "tool" and access.get("tool", {}).get("name") == "end":
                count += 1
                if count >= checkpoint and not restored:
                    checked.set()
                    return decision
            return True
        model = Model([response(call())])
        core = await open_core(tmp_path, channel(), model, authorize=authorize)
        try:
            handle = await session(core)
            await handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="run", content="task")
            await asyncio.wait_for(checked.wait(), 3)
            if decision is False:
                assert await finish(handle) == {"status": "failed", "code": "tool-permission-denied"}
                fact, = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
                expected = "not-executed" if checkpoint < 5 else "unknown" if checkpoint == 5 else "failed" if checkpoint < 8 else "succeeded"
                assert fact["outcome"] == expected
                assert fact.get("code") == (None if checkpoint == 8 else "tool-permission-denied")
            else:
                for _ in range(100):
                    if (await handle.find_input("run"))["status"] == "blocked":
                        break
                    await asyncio.sleep(0)
                assert (await handle.find_input("run"))["status"] == "blocked"
                assert "terminal" not in handle._stored.input("run")
                restored = True
                await handle.resume()
                assert (await finish(handle))["status"] == "completed"
                fact, = (await handle.tool_facts(ref_for(handle), request_id="run"))["items"]
                assert fact["outcome"] == "succeeded"
            assert len(model.requests) == 1
        finally:
            await core.close()
    asyncio.run(scenario())
