#!/usr/bin/env python3
"""Public SDK host for the shared timeline HTTP contract fixture."""
import asyncio
import json
import os
from uuid import uuid4

from aiohttp import web
from solaris_agent import create_agent_server, define_interactive_channel, define_workflow_channel, define_tool
from solaris_agent.http import create_http_app


async def main():
    model = {"endpoint": "fixture", "modelId": "contract-model"}
    role = dict(model=model, sampling={"maxOutputTokens": 128}, context={"headroomTokens": 0, "keepRecentTokens": 256})
    lookup = define_tool(name="lookup", description="Look up saved evidence.", parameters={"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"], "additionalProperties": False}, execute=lambda *_: {"data": {"evidence": "saved"}})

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

    channels = [
        define_interactive_channel(name="chat", version="1", instructions="Contract chat.", conversation={**role, "instructions": "Contract chat."}, limits={"timeoutMs": 60000, "requestTimeoutMs": 60000, "maxQueuedInputs": 4, "maxModelCalls": 100}),
        define_workflow_channel(name="flow", version="1", tools=["lookup"], roles={
            "worker": {**role, "instructions": "Contract investigation.", "tools": ["lookup"], "end": {"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"], "additionalProperties": False}},
            "finish": {**role, "instructions": "Contract finish."}}, parse_input=parse,
            initial=lambda _: dict(stage=0, initial=str(uuid4())), progress=lambda cp: dict(stage=cp["stage"]), advance=advance, read_output=lambda text, _: json.loads(text), limits={"timeoutMs": 60000, "requestTimeoutMs": 60000})]
    core = await create_agent_server(data_dir=os.environ["SOLARIS_DATA_DIR"], channels=channels, tools=[lookup],
        endpoints=[dict(id="fixture", type="chat-completions", baseUrl=os.environ["SOLARIS_ENDPOINT"], auth=dict(scheme="bearer", credentialRef="local"), models=[dict(id="contract-model", contextTokens=int(os.environ.get("SOLARIS_CONTEXT_TOKENS", "8192")), maxOutputTokens=128)])],
        implementation_hash="a"*64, authorize=lambda _: True, resolve_credential=lambda *_: "local-model-key-not-a-real-secret")
    await core.recover()
    app = create_http_app(core, lambda request: dict(namespace="fixture", id="owner", scope="team") if request.headers.get("Authorization") == "Bearer local-contract-token-not-a-real-secret" else None)
    app.on_cleanup.append(lambda _: core.close())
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
