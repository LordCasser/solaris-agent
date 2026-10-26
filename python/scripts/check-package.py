#!/usr/bin/env python3
"""Build a wheel, install it in a clean venv, and exercise the installed SDK."""
import argparse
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

ENDPOINT = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 4096, "maxOutputTokens": 512}],
}
ROLE = {"model": {"endpoint": "model", "modelId": "text"}, "instructions": "test",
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
        data_dir=directory, channels=[channel], endpoints=[ENDPOINT], tools=tools,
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
        first_model = Protocol([[{"type": "result", "text": "saved", "stop": "stop"}]])
        core = await server(directory, channel, first_model)
        session = await core.create_session(channel="generate", session_id="00000000-0000-4000-8000-000000000001", principal=OWNER)
        receipt = await session.submit(request_id="same-request", content="first")
        assert await receipt.wait() == {"status": "completed", "output": {"text": "saved"}}
        await core.close()

        second_model = Protocol([])
        core = await server(directory, channel, second_model)
        session = await core.create_session(channel="generate", session_id="00000000-0000-4000-8000-000000000001", principal=OWNER)
        duplicate = await session.submit(request_id="same-request", content="different body")
        assert not duplicate.created
        assert await duplicate.wait() == {"status": "completed", "output": {"text": "saved"}}
        assert second_model.calls == 0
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
        receipt = await session.submit(request_id="workflow-request", content="start")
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
        receipt = await session.submit(request_id="chat-request", content="run tool")
        result = await receipt.wait()
        assert result == {"status": "completed", "output": "tool completed"}
        assert tool_executions == 1
        assert model.calls == 2
        tool_messages = [message for message in model.requests[1]["payload"]["messages"] if message["role"] == "tool"]
        assert len(tool_messages) == 1
        assert "native tool result" in tool_messages[0]["content"]
        await core.close()

asyncio.run(main())
'''


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mcp", action="store_true", help="install the MCP extra and verify its import")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="solaris-wheel-check-") as temporary:
        temporary_path = Path(temporary)
        wheels = temporary_path / "wheels"
        wheels.mkdir()
        subprocess.run(
            [sys.executable, "-m", "build", "--outdir", str(wheels)],
            cwd=ROOT, check=True,
        )
        wheel, = wheels.glob("*.whl")

        environment = temporary_path / "venv"
        venv.create(environment, with_pip=True)
        python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        requirement = f"{wheel}[mcp]" if args.mcp else str(wheel)
        subprocess.run([str(python), "-m", "pip", "install", "--disable-pip-version-check", requirement], check=True)
        child_env = os.environ.copy()
        child_env.pop("PYTHONPATH", None)
        if not args.mcp:
            subprocess.run(
                [str(python), "-c", "import importlib.util; assert importlib.util.find_spec('mcp') is None; import solaris_agent"],
                cwd=temporary_path, env=child_env, check=True,
            )
        subprocess.run([str(python), "-c", CONSUMER], cwd=temporary_path, env=child_env, check=True)
        if args.mcp:
            subprocess.run(
                [str(python), "-c", "from solaris_agent.mcp import define_mcp_tool; assert callable(define_mcp_tool)"],
                cwd=temporary_path, env=child_env, check=True,
            )
        print(f"Installed wheel consumer passed: {wheel.name}" + (" (with MCP extra)" if args.mcp else ""))


if __name__ == "__main__":
    main()
