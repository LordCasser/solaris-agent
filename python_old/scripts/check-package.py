#!/usr/bin/env python3
"""Build a wheel, install it in a clean venv, and exercise the installed SDK."""
import argparse
import json
import runpy
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import venv


ROOT = Path(__file__).resolve().parents[1]
CONSUMER = r'''
import asyncio
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from solaris_agent import (
    ServiceError, create_agent_server, define_generation_channel, define_interactive_channel,
    define_tool, define_workflow_channel,
)

error = ServiceError("tool-not-allowed", details={"constraint": "conversation-tools", "tool": "lookup"})
assert error.code == "tool-not-allowed"
assert error.details == {"constraint": "conversation-tools", "tool": "lookup"}

PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "wireModelId": "wire-test", "contextTokens": 4096, "maxOutputTokens": 512}],
}
ROLE = {"model": "model/text", "instructions": "test",
        "sampling": {"maxOutputTokens": 128}}
OWNER = {"namespace": "package-check", "id": "user", "scope": "test"}
HASH = "a" * 64

class Protocol:
    def __init__(self, streams):
        self.streams = streams
        self.calls = 0
        self.requests = []
    async def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        for event in self.streams[self.calls - 1]:
            yield event

async def server(directory, channel, protocol, tools=(), channel_hash=HASH):
    return await create_agent_server(
        data_dir=directory, channels=[channel], providers=[PROVIDER], registered_tools=tools,
        implementation_hashes={channel.name: channel_hash for channel in [channel]}, authorize=lambda _access: True,
        resolve_credential=lambda _owner, _ref: "secret", protocol=protocol,
    )

async def main():
    with tempfile.TemporaryDirectory() as directory:
        channel = define_generation_channel(
            name="generate", version="1",
            generate={"model": ROLE["model"], "instructions": "test",
                      "sampling": {"maxOutputTokens": 64}},
            read_output=lambda text, _input: {"text": text},
        )
        lock_directory = Path(directory) / "lock-consumer"
        lock_owner = await server(lock_directory, channel, Protocol([]))
        probe = r"""
import asyncio, json, sys
from solaris_agent import ServiceError, create_agent_server
async def main():
    try:
        await create_agent_server(data_dir=LOCK_DIRECTORY, channels=[], providers=[],
                                  implementation_hashes={}, authorize=lambda _: True,
                                  resolve_credential=lambda *_: "secret")
    except ServiceError as error:
        print(json.dumps({"code": error.code, "status": error.status, "details": error.details}))
    else:
        raise AssertionError("second process acquired the owned volume")
asyncio.run(main())
"""
        probe = probe.replace("LOCK_DIRECTORY", repr(str(lock_directory)))
        conflict = subprocess.run([sys.executable, "-c", probe],
                                  capture_output=True, text=True, check=True)
        assert json.loads(conflict.stdout) == {
            "code": "volume-already-open", "status": 409,
            "details": {"constraint": "storage-owner"},
        }
        await lock_owner.close()
        lock_reopened = await server(lock_directory, channel, Protocol([]))
        await lock_reopened.close()

        first_model = Protocol([[{"type": "result", "text": "saved", "stop": "stop", "usage": {"input": 100, "output": 20, "cacheRead": 90, "cacheWrite": 0, "reasoning": 5}, "finalFields": ["input", "output", "cacheRead", "cacheWrite", "reasoning"]}]])
        core = await server(directory, channel, first_model)
        session = await core.create_session(channel="generate", session_id="00000000-0000-4000-8000-000000000001", principal=OWNER)
        receipt = await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="same-request", content="first")
        assert await receipt.wait() == {"status": "completed", "output": {"text": "saved"}}
        stats = await session.usage(request_id="same-request")
        assert stats["totals"]["tokens"]["total"] == 120
        assert stats["totals"]["cache"]["hitRate"] == 0.9
        assert stats["byModel"][0]["model"] == "model/text"
        assert first_model.requests[0]["payload"]["model"] == "wire-test"
        activity = await session.activity()
        assert not activity["conversations"] and activity["requests"]
        assert all(item["conversationId"] is None for item in activity["requests"])
        response_ref = activity["requests"][0]["requestRef"]
        response = await session.response(response_ref)
        assert response["text"] == "saved" and response["blocks"] == [{"type": "text", "text": "saved"}]
        context = await session.context(response_ref)
        assert set(context) == {"sessionId", "requestRef", "commitSeq", "model", "contextTokens",
                                "estimatedInputTokens", "reservedOutputTokens", "headroomTokens",
                                "remainingInputTokens"}
        assert context["model"] == "model/text" and context["contextTokens"] == 4096
        assert context["remainingInputTokens"] == max(0, context["contextTokens"]
            - context["estimatedInputTokens"] - context["reservedOutputTokens"] - context["headroomTokens"])
        assert (await session.find_input("same-request"))["progress"]["phase"] == "completed"
        observer = session.watch()
        assert (await anext(observer))["type"] == "snapshot"
        await observer.aclose()
        await core.close()

        second_model = Protocol([])
        core = await server(directory, channel, second_model)
        session = await core.create_session(channel="generate", session_id="00000000-0000-4000-8000-000000000001", principal=OWNER)
        duplicate = await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="same-request", content="different body")
        assert not duplicate.created
        assert await duplicate.wait() == {"status": "completed", "output": {"text": "saved"}}
        assert second_model.calls == 0
        assert await session.response(response_ref) == response
        assert await session.context(response_ref) == context
        assert await session.usage(request_id="same-request") == stats
        await core.close()

        metadata_channel = define_interactive_channel(name="metadata", version="1", conversation=ROLE)
        metadata_core = await server(Path(directory) / "metadata", metadata_channel, Protocol([]))
        metadata_session_id = "00000000-0000-4000-8000-000000000009"
        metadata_first = await metadata_core.create_session(
            channel="metadata", session_id=metadata_session_id, principal=OWNER,
            metadata={"businessId": "duplicate", "nested": [None, {"label": "雪"}]},
        )
        metadata_retry = await metadata_core.create_session(
            channel="metadata", session_id=metadata_session_id, principal=OWNER,
            metadata={"businessId": "replacement"},
        )
        assert (await metadata_retry.view())["metadata"] == {
            "businessId": "duplicate", "nested": [None, {"label": "雪"}],
        }
        assert {item["sessionId"]: item for item in
                (await metadata_core.list_sessions(channel="metadata", principal=OWNER))["items"]}[
                    metadata_session_id]["metadata"] == (await metadata_first.view())["metadata"]
        await metadata_core.delete_session(channel="metadata", session_id=metadata_session_id, principal=OWNER)
        try:
            await metadata_core.open_session(channel="metadata", session_id=metadata_session_id, principal=OWNER)
        except ServiceError as error:
            assert (error.code, error.status) == ("session-not-found", 404)
        else:
            raise AssertionError("deleted session remained visible")
        metadata_fresh = await metadata_core.create_session(
            channel="metadata", session_id=metadata_session_id, principal=OWNER,
            metadata={"generation": "new"},
        )
        assert metadata_fresh.created and (await metadata_fresh.view())["metadata"] == {"generation": "new"}
        await metadata_core.close()

        wait_schema = {"type": "object", "properties": {"answer": {"type": "string"}},
                       "required": ["answer"], "additionalProperties": False}
        wait_worker = {**ROLE, "instructions": "WAIT_WORKER", "tools": [], "end": wait_schema}
        wait_main = {**ROLE, "instructions": "WAIT_MAIN", "tools": []}
        wait_channel = define_interactive_channel(
            name="wait", version="1", instructions="Contract wait.", tools=[], conversation=wait_main,
            delegation={"targets": {"worker": wait_worker}, "maxGeneration": 2, "maxChildren": 4},
        )
        release_child = asyncio.Event()
        created_receipts = []
        child_cycle_errors = []

        class WaitProtocol:
            def __init__(self):
                self.calls = 0
            async def stream(self, request):
                self.calls += 1
                payload = request["payload"]
                messages = payload["messages"]
                saved = [json.loads(message["content"]) for message in messages
                         if message["role"] == "tool" and message.get("content", "").startswith("{")]
                if "WAIT_MAIN" in messages[0]["content"]:
                    if not any("conversationId" in value and "wait" in value for value in saved):
                        yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                            {"id": "wait-create", "name": "conversation_create",
                             "arguments": json.dumps({"key": "worker", "target": "worker", "material": "inspect"})}]}
                    elif not any("items" in value for value in saved):
                        created_receipts.extend(value for value in saved if "wait" in value)
                        assert len(created_receipts) == 1
                        # Use the exact wait object returned by create, without reshaping it.
                        yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                            {"id": "wait-observe", "name": "conversation_observe",
                             "arguments": json.dumps(created_receipts[0]["wait"])}]}
                    else:
                        observed = next(value for value in reversed(saved) if "items" in value)
                        assert observed["reason"] == "completed"
                        assert observed["items"][0]["status"] == "completed"
                        yield {"type": "result", "text": "wait contract complete", "stop": "stop"}
                    return

                if not any(message["role"] == "tool" for message in messages):
                    import re
                    found = re.search(r"your parent conversation ID is ([^. ;]+)", messages[0]["content"], re.I)
                    assert found
                    await release_child.wait()
                    yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                        {"id": "wait-ancestor", "name": "conversation_observe",
                         "arguments": json.dumps({"conversationIds": [found.group(1)], "wait": True})}]}
                else:
                    error = next(value["error"] for value in saved if value.get("error"))
                    assert error["code"] == "wait-deadlock"
                    assert error["details"]["constraint"] == "wait-cycle"
                    child_cycle_errors.append(error)
                    yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                        {"id": "wait-end", "name": "end", "arguments": json.dumps({"answer": "finished"})}]}

        wait_protocol = WaitProtocol()
        wait_core = await server(Path(directory) / "wait", wait_channel, wait_protocol)
        wait_session = await wait_core.create_session(
            channel="wait", session_id="00000000-0000-4000-8000-000000000010", principal=OWNER)
        root_conversation_id = (await wait_session.activity())["conversations"][0]["conversationId"]
        events = wait_session.watch()
        assert (await anext(events))["type"] == "snapshot"
        try:
            wait_receipt = await wait_session.submit(
                branch_id=(await wait_session.view())["branch"]["branchId"],
                request_id="wait-request", content="wait test")
            async with asyncio.timeout(5):
                while True:
                    event = await anext(events)
                    if (event.get("type") == "tool" and event.get("name") == "conversation_observe"
                            and event.get("conversationId") == root_conversation_id
                            and event.get("status") == "running"):
                        assert type(event.get("startedAt")) is int
                        release_child.set()
                        break
            assert await wait_receipt.wait() == {"status": "completed", "output": "wait contract complete"}
            assert created_receipts[0]["wait"] == {
                "conversationIds": [created_receipts[0]["conversationId"]], "wait": True}
            assert len(child_cycle_errors) == 1
            assert child_cycle_errors[0]["details"]["conversationId"] == created_receipts[0]["conversationId"]
            assert child_cycle_errors[0]["details"]["targetConversationId"] == root_conversation_id
            assert wait_protocol.calls == 5
        finally:
            release_child.set()
            await events.aclose()
            await wait_core.close()

        workflow = define_workflow_channel(
            name="workflow", version="1", configurations={"main": ROLE},
            initial=lambda _value: {"step": 0},
            advance=lambda checkpoint, context: context.finish("workflow complete")
                if checkpoint["step"] else context.save({"step": 1}),
            read_output=lambda text, _input: {"text": text},
        )
        core = await server(Path(directory) / "workflow", workflow, Protocol([]))
        session = await core.create_session(channel="workflow", session_id="00000000-0000-4000-8000-000000000002", principal=OWNER)
        receipt = await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="workflow-request", content="start")
        assert await receipt.wait() == {"status": "completed", "output": {"text": "workflow complete"}}
        await core.close()

        tool_executions = 0
        def execute_tool(_args, _context):
            nonlocal tool_executions
            tool_executions += 1
            return {"data": "native tool result"}

        tool = define_tool(
            name="lookup", description="lookup",
            parameters={"type": "object", "properties": {}, "additionalProperties": False},
            execute=execute_tool,
        )
        chat = define_interactive_channel(
            name="chat", version="1", tools=["lookup"],
            conversation={**ROLE, "tools": ["lookup"]},
        )
        model = Protocol([
            [{"type": "result", "text": "", "stop": "tools",
              "toolCalls": [{"id": "call-1", "name": "lookup", "arguments": "{}"}]}],
            [{"type": "result", "text": "tool completed", "stop": "stop"}],
        ])
        core = await server(Path(directory) / "tools", chat, model, [tool])
        session = await core.create_session(channel="chat", session_id="00000000-0000-4000-8000-000000000003", principal=OWNER)
        receipt = await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="chat-request", content="run tool")
        result = await receipt.wait()
        assert result == {"status": "completed", "output": "tool completed"}, result
        assert tool_executions == 1
        assert model.calls == 2
        tool_messages = [message for message in model.requests[1]["payload"]["messages"] if message["role"] == "tool"]
        assert len(tool_messages) == 1
        assert "native tool result" in tool_messages[0]["content"]
        conversation_id = (await session.activity())["conversations"][0]["conversationId"]
        observer = session.watch(conversation_id=conversation_id)
        assert (await anext(observer))["type"] == "snapshot"
        tool_event = await anext(observer)
        assert tool_event["name"] == "lookup" and tool_event["status"] == "completed"
        assert type(tool_event["startedAt"]) is int and type(tool_event["endedAt"]) is int
        await observer.aclose()
        await core.close()

        timeline_channel = define_interactive_channel(name="timeline", version="1", conversation=ROLE)
        timeline_model = Protocol([[{"type": "result", "text": text, "stop": "stop"}] for text in ("A1", "A2", "B2")])
        core = await server(Path(directory) / "timeline", timeline_channel, timeline_model)
        session = await core.create_session(channel="timeline", session_id="00000000-0000-4000-8000-000000000005", principal=OWNER)
        a = (await session.view())["branch"]["branchId"]
        await (await session.submit(branch_id=a, request_id="A1", content="A1")).wait()
        point = (await session.safe_points())["items"][-1]
        await (await session.submit(branch_id=a, request_id="A2", content="A2")).wait()
        expected = (await session.view())["branch"]
        receipt = await session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=expected)
        await (await session.submit(branch_id=receipt["branch"]["branchId"], request_id="B2", content="B2")).wait()
        assert [m["content"] for m in timeline_model.requests[-1]["payload"]["messages"] if m["role"] == "user"] == ["A1", "B2"]
        assert [m["content"] for m in (await session.messages(branch_id=a))["items"] if m["role"] == "user"] == ["A1", "A2"]
        assert await session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=expected) == {**receipt, "created": False}
        await core.close()
        core = await server(Path(directory) / "timeline", timeline_channel, Protocol([]))
        session = await core.open_session(channel="timeline", session_id="00000000-0000-4000-8000-000000000005", principal=OWNER)
        assert [m["content"] for m in (await session.messages())["items"] if m["role"] == "user"] == ["A1", "B2"]
        await core.close()

        rebind_channel = define_interactive_channel(name="timeline", version="2", conversation=ROLE)
        core = await server(Path(directory) / "timeline", rebind_channel, Protocol([]), channel_hash="b" * 64)
        session = await core.open_session(channel="timeline", session_id="00000000-0000-4000-8000-000000000005", principal=OWNER)
        before = await session.view()
        assert before["implementation"] == {"boundHash": HASH, "availableHash": "b" * 64, "compatible": False}
        await session.rebind(expected_head=before["branch"], implementation_hash="b" * 64)
        assert (await session.view())["implementation"]["compatible"] is True
        assert [m["content"] for m in (await session.messages())["items"] if m["role"] == "user"] == ["A1", "B2"]
        await core.close()

        # Three Sentinel-shaped stages: inspect committed facts before accepting
        # each candidate, save a checkpoint, then publish the business result.
        refs = []
        async def advance_stages(checkpoint, context):
            stage = checkpoint["stage"]
            result = await context.investigate(f"stage-{stage}", "analyst", f"stage {stage}")
            if result["status"] != "completed":
                return
            facts = await context.tool_facts(result["ref"])
            assert any(f["name"] == "lookup" and f["outcome"] == "succeeded" for f in facts["items"])
            assert any(f["callRef"] == result["callRef"] and f["name"] == "end" for f in facts["items"])
            assert result["candidate"]["value"] == {"stage": stage}
            refs.append((result["ref"], facts))
            if stage < 2:
                await context.save({"stage": stage+1})
            else:
                await context.finish("three stages accepted")
        staged = define_workflow_channel(
            name="staged", version="1", tools=["lookup"],
            configurations={"analyst": {**ROLE, "tools": ["lookup"],
                    "end": {"type": "object", "properties": {"stage": {"type": "integer"}}, "required": ["stage"], "additionalProperties": False}}},
            initial=lambda _: {"stage": 0}, advance=advance_stages,
            read_output=lambda text, _: text)
        staged_model = Protocol([[{"type": "result", "text": "candidate before collecting evidence", "stop": "stop"}]] + [
            event for stage in range(3) for event in (
                [{"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": f"lookup-{stage}", "name": "lookup", "arguments": "{}"}]}],
                [{"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": f"end-{stage}", "name": "end", "arguments": '{"stage":%d}' % stage}]}],
            )
        ])
        staged_dir = Path(directory) / "staged"
        core = await server(staged_dir, staged, staged_model, [tool])
        session = await core.create_session(channel="staged", session_id="00000000-0000-4000-8000-000000000004", principal=OWNER)
        assert await (await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="stages", content="start")).wait() == {"status": "completed", "output": "three stages accepted"}
        assert staged_model.calls == 7 and tool_executions == 4 and len(refs) == 3
        assert (await session.usage())["totals"]["attempts"] == 7
        child_counts = [(await session.usage(request_id="stages", investigation_ref=ref))["totals"]["attempts"] for ref, _ in refs]
        assert sorted(child_counts) == [2, 2, 3]
        corrected = staged_model.requests[1]["payload"]["messages"]
        assert any(m["role"] == "assistant" and m["content"] == "candidate before collecting evidence" for m in corrected)
        assert len([m for m in corrected if m["role"] == "system" and m["content"].startswith("Runtime feedback:")]) == 1
        await core.close()
        no_sampling = Protocol([])
        core = await server(staged_dir, staged, no_sampling, [tool])
        session = await core.open_session(channel="staged", session_id="00000000-0000-4000-8000-000000000004", principal=OWNER)
        for ref, facts in refs:
            assert await session.tool_facts(ref, request_id="stages", until_commit=facts["untilCommit"]) == facts
        assert no_sampling.calls == 0
        await core.close()

        import importlib.util
        if importlib.util.find_spec("mcp") is not None:
            from types import SimpleNamespace
            from unittest.mock import patch
            import mcp
            from mcp.types import CallToolResult, TextContent, Tool as McpTool
            from solaris_agent.mcp import define_mcp_tool

            class ControlledSession:
                async def __aenter__(self):
                    return self
                async def __aexit__(self, *_):
                    pass
                def __init__(self, *_args, **_kwargs):
                    pass
                async def initialize(self):
                    pass
                async def list_tools(self):
                    return SimpleNamespace(tools=[McpTool(name="lookup", inputSchema={"type": "object"})])
                async def call_tool(self, name, arguments):
                    assert name == "lookup" and arguments == {}
                    return CallToolResult(content=[TextContent(text="MCP evidence")])

            async def advance_remote(_checkpoint, context):
                result = await context.investigate("remote", "analyst", "remote facts")
                if result["status"] == "completed":
                    facts = await context.tool_facts(result["ref"])
                    assert [f["outcome"] for f in facts["items"]] == ["succeeded", "succeeded"]
                    assert facts["items"][0]["evidence"]["value"]["content"][0]["text"] == "MCP evidence"
                    await context.finish("remote accepted")
            remote = define_mcp_tool(name="lookup", description="lookup", parameters={"type": "object"}, url="https://example.invalid/mcp", tool="lookup")
            remote_channel = define_workflow_channel(name="remote", version="1", tools=["lookup"], configurations={"analyst": {**ROLE, "tools": ["lookup"], "end": {"type": "object"}}}, initial=lambda _: {}, advance=advance_remote, read_output=lambda text, _: text)
            remote_model = Protocol([
                [{"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "remote-1", "name": "lookup", "arguments": "{}"}]}],
                [{"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "remote-end", "name": "end", "arguments": "{}"}]}],
            ])
            with patch.object(mcp, "ClientSession", ControlledSession):
                core = await server(Path(directory)/"remote", remote_channel, remote_model, [remote])
                session = await core.create_session(channel="remote", session_id="00000000-0000-4000-8000-000000000005", principal=OWNER)
                assert await (await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="remote", content="start")).wait() == {"status": "completed", "output": "remote accepted"}
                assert remote_model.calls == 2
                assert (await session.usage())["totals"]["attempts"] == 2
                await core.close()

asyncio.run(main())
'''


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mcp", action="store_true", help="install the MCP extra and verify its import")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="solaris-wheel-check-") as temporary:
        temporary_path = Path(temporary)
        source_dists = temporary_path / "source-dists"
        source_dists.mkdir()
        subprocess.run(
            [sys.executable, "-m", "build", "--sdist", "--outdir", str(source_dists)],
            cwd=ROOT, check=True,
        )
        source_dist, = source_dists.glob("*.tar.gz")
        wheels = temporary_path / "wheels"
        wheels.mkdir()
        subprocess.run(
            [sys.executable, "-m", "pip", "wheel", "--disable-pip-version-check", "--no-deps",
             "--wheel-dir", str(wheels), str(source_dist)],
            cwd=temporary_path, check=True,
        )
        wheel, = wheels.glob("*.whl")

        environment = temporary_path / "venv"
        venv.create(environment, with_pip=True)
        python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        requirement = f"{wheel}[mcp]" if args.mcp else str(wheel)
        child_env = os.environ.copy()
        child_env.pop("PYTHONPATH", None)
        subprocess.run([str(python), "-m", "pip", "install", "--disable-pip-version-check", requirement], env=child_env, check=True)
        if not args.mcp:
            subprocess.run(
                [str(python), "-c", "import importlib.util; assert importlib.util.find_spec('mcp') is None; import solaris_agent"],
                cwd=temporary_path, env=child_env, check=True,
            )
        subprocess.run([str(python), "-c", CONSUMER], cwd=temporary_path, env=child_env, check=True)
        configuration_runner = temporary_path / "configuration-contract-runner.py"
        configuration_runner.write_text((ROOT / "scripts" / "configuration-contract-runner.py").read_text())
        configured = subprocess.run([str(python), str(configuration_runner)], cwd=temporary_path, env=child_env, check=True, capture_output=True, text=True)
        expected = runpy.run_path(str(ROOT.parent / "scripts" / "check-configuration-contract.py"))["EXPECTED"]
        assert json.loads(configured.stdout) == expected, configured.stdout
        delegation_runner = (ROOT / "scripts" / "delegation-contract-runner.py").read_text()
        for kind in ("workflow", "interactive"):
            subprocess.run([str(python), "-c", delegation_runner], input='{"kind":"'+kind+'"}', text=True,
                           cwd=temporary_path, env=child_env, check=True)
        if args.mcp:
            subprocess.run(
                [str(python), "-c", "from solaris_agent.mcp import define_mcp_tool; assert callable(define_mcp_tool)"],
                cwd=temporary_path, env=child_env, check=True,
            )
        print(f"Installed wheel consumer passed: {wheel.name}" + (" (with MCP extra)" if args.mcp else ""))


if __name__ == "__main__":
    main()
