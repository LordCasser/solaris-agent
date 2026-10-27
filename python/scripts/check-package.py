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
import tempfile
from pathlib import Path

from solaris_agent import (
    create_agent_server, define_generation_channel, define_interactive_channel,
    define_tool, define_workflow_channel,
)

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

async def server(directory, channel, protocol, tools=()):
    return await create_agent_server(
        data_dir=directory, channels=[channel], providers=[PROVIDER], tools=tools,
        implementation_hash=HASH, authorize=lambda _access: True,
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
        await core.close()

        second_model = Protocol([])
        core = await server(directory, channel, second_model)
        session = await core.create_session(channel="generate", session_id="00000000-0000-4000-8000-000000000001", principal=OWNER)
        duplicate = await session.submit(branch_id=(await session.view()).get("branch", {}).get("branchId"), request_id="same-request", content="different body")
        assert not duplicate.created
        assert await duplicate.wait() == {"status": "completed", "output": {"text": "saved"}}
        assert second_model.calls == 0
        assert await session.usage(request_id="same-request") == stats
        await core.close()

        workflow = define_workflow_channel(
            name="workflow", version="1", roles={"main": ROLE},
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
        assert await session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=expected) == receipt
        await core.close()
        core = await server(Path(directory) / "timeline", timeline_channel, Protocol([]))
        session = await core.open_session(channel="timeline", session_id="00000000-0000-4000-8000-000000000005", principal=OWNER)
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
            roles={"analyst": {**ROLE, "tools": ["lookup"], "modelTools": ["lookup"],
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
            remote_channel = define_workflow_channel(name="remote", version="1", tools=["lookup"], roles={"analyst": {**ROLE, "tools": ["lookup"], "end": {"type": "object"}}}, initial=lambda _: {}, advance=advance_remote, read_output=lambda text, _: text)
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
