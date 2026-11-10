#!/usr/bin/env python3
"""Public SDK host for the shared timeline HTTP contract fixture."""
import asyncio
import hashlib
import json
import os
import sys
from pathlib import Path
from uuid import uuid4

from aiohttp import web
from solaris_agent import create_agent_server, define_interactive_channel, define_workflow_channel, define_tool

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
from http_server import create_http_app


async def main():
    model = "fixture/contract-model"
    max_output_tokens = int(os.environ.get("SOLARIS_MAX_OUTPUT_TOKENS", "128"))
    role = dict(model=model, sampling={"maxOutputTokens": max_output_tokens}, context={"headroomTokens": 0, "keepRecentTokens": 256})
    lookup = define_tool(name="lookup", description="Look up saved evidence.", parameters={"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"], "additionalProperties": False}, execute=lambda *_: {"data": {"evidence": "saved"}})
    large = define_tool(name="large", description="Inspect a large argument.",
        parameters={"type": "object", "properties": {"blob": {"type": "string"}, "slot": {"type": "string"}},
                    "required": ["blob"], "additionalProperties": False},
        execute=lambda args, *_: {"data": {"bytes": len(args["blob"].encode("utf-8")),
                                             "sha256": hashlib.sha256(args["blob"].encode("utf-8")).hexdigest(),
                                             "slot": args.get("slot", "")}})

    def parse(value):
        if not isinstance(value, str):
            raise ValueError
        return dict(value=value, token=str(uuid4()))

    async def advance(checkpoint, context):
        if checkpoint["stage"] == 0:
            child = await context.investigate("probe", "worker", context.input["value"])
            if child["status"] != "completed":
                return
            await context.tool_facts(child["ref"])
            await context.save(dict(stage=1, initial=checkpoint["initial"], investigationRef=child["ref"]))
        else:
            facts = await context.tool_facts(checkpoint["investigationRef"])
            result = await context.request("finish", "finish", "phase-final|" + checkpoint["initial"] + "|" + context.input["token"])
            if result["status"] == "completed":
                await context.finish(json.dumps(dict(text=result["text"], initial=checkpoint["initial"], token=context.input["token"], names=[item["name"] for item in facts["items"]])))

    wait_worker = {**role, "instructions": "WAIT_WORKER", "tools": [],
                   "end": {"type": "object", "properties": {"answer": {"type": "string"}},
                           "required": ["answer"], "additionalProperties": False}}
    wait_main = {**role, "instructions": "WAIT_MAIN", "tools": []}
    channels = [
        define_interactive_channel(name="chat", version="1", instructions="Contract chat.", conversation={**role, "instructions": "Contract chat."}, limits={"timeoutMs": 60000, "requestTimeoutMs": 60000, "maxQueuedInputs": 4, "maxModelCalls": 100}),
        define_workflow_channel(name="flow", version="1", tools=["lookup"], configurations={
            "worker": {**role, "instructions": "Contract investigation.", "tools": ["lookup"], "end": {"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"], "additionalProperties": False}},
            "finish": {**role, "instructions": "Contract finish."}}, parse_input=parse,
            initial=lambda _: dict(stage=0, initial=str(uuid4())), progress=lambda cp: dict(stage=cp["stage"]), advance=advance, read_output=lambda text, _: json.loads(text), limits={"timeoutMs": 60000, "requestTimeoutMs": 60000}),
        define_interactive_channel(name="wait", version="1", instructions="Contract wait.", tools=[],
            conversation=wait_main,
            delegation={"targets": {"worker": wait_worker}, "maxGeneration": 2, "maxChildren": 4},
            limits={"timeoutMs": 60000, "requestTimeoutMs": 60000, "headroomTokens": 128,
                    "maxModelCalls": 40, "maxToolCalls": 60}),
        define_interactive_channel(name="tools", version="1", instructions="Contract large tools.",
            tools=["large"], conversation={**role, "instructions": "Contract large tools."},
            limits={"timeoutMs": 60000, "requestTimeoutMs": 60000})]
    core = await create_agent_server(data_dir=os.environ["SOLARIS_DATA_DIR"], channels=channels, registered_tools=[lookup, large],
        providers=[dict(id="fixture", type="chat-completions", baseUrl=os.environ["SOLARIS_ENDPOINT"], auth=dict(scheme="bearer", credentialRef="local"), models=[dict(id="contract-model", contextTokens=int(os.environ.get("SOLARIS_CONTEXT_TOKENS", "8192")), maxOutputTokens=max_output_tokens)])],
        implementation_hashes={channel.name: ("a"*64 if channel.name in ("wait", "tools") else os.environ.get(
            "SOLARIS_CHAT_IMPLEMENTATION_HASH" if channel.name == "chat" else "SOLARIS_FLOW_IMPLEMENTATION_HASH",
            "a"*64)) for channel in channels}, authorize=lambda _: True,
        resolve_credential=lambda *_: "local-model-key-not-a-real-secret")
    if os.environ.get("SOLARIS_RECOVER", "1") != "0":
        await core.recover()
    app = create_http_app(core, lambda request: dict(namespace="fixture", id="owner", scope="team") if request.headers.get("Authorization") == "Bearer local-contract-token-not-a-real-secret" else None)
    app.on_shutdown.append(lambda _: core.close())
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", int(os.environ["PORT"])).start()
    import signal
    stopped = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stopped.set)
    try:
        await stopped.wait()
    finally:
        await runner.cleanup()


asyncio.run(main())
