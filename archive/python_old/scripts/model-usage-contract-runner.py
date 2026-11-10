#!/usr/bin/env python3
"""Public SDK/HTTP fixture for shared provider identity and usage cases."""
import asyncio
import json
from pathlib import Path
import sys
import tempfile

from aiohttp.test_utils import TestClient, TestServer
from solaris_agent import create_agent_server, define_workflow_channel

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
from http_server import create_http_app

OWNER = dict(namespace="fixture", id="owner", scope="team")


async def run_case(case, directory):
    steps = case["steps"]
    providers, roles = {}, {}
    for index, step in enumerate(steps):
        provider_id, model_id = step["model"].split("/", 1)
        entry = providers.setdefault(provider_id, dict(id=provider_id, type="chat-completions", baseUrl="https://example.invalid/v1",
            auth=dict(scheme="bearer", credentialRef="fixture"), models=[]))
        if not any(model["id"] == model_id for model in entry["models"]):
            entry["models"].append(dict(id=model_id, wireModelId="same-wire", contextTokens=8192, maxOutputTokens=128))
        roles[f"role{index}"] = dict(model=step["model"], instructions="Controlled fixture.", sampling=dict(maxOutputTokens=32))
    async def advance(checkpoint, context):
        index = checkpoint["index"]
        if index == len(steps):
            await context.finish("done")
            return
        result = await context.request(f"step{index}", f"role{index}", "input")
        if result["status"] == "completed":
            await context.save(dict(index=index+1))
    channel = define_workflow_channel(name="usage", version="1", configurations=roles, initial=lambda _: dict(index=0), advance=advance,
        read_output=lambda text, _: text, limits=dict(maxAttempts=1, maxTransitions=max(1, len(steps)+1)))
    wire, authorized = [], set()
    class Protocol:
        async def stream(self, request):
            index = len(wire)
            wire.append(request["payload"]["model"])
            for event in steps[index]["events"]:
                yield event
            yield dict(type="result", text="ok", stop="stop")
    def authorize(access):
        if access.get("model"):
            authorized.add(access["model"])
        return True
    core = await create_agent_server(data_dir=directory, channels=[channel], providers=list(providers.values()), implementation_hashes={channel.name: "a"*64 for channel in [channel]},
        authorize=authorize, resolve_credential=lambda *_: "fixture", protocol=Protocol())
    try:
        session = await core.create_session(channel="usage", session_id=case["id"], principal=OWNER)
        await (await session.submit(branch_id=(await session.view())["branch"]["branchId"], request_id="input", content="input")).wait()
        path = Path(directory)/"usage"/"sessions"/case["id"]/"main.jsonl"
        saved = path.read_bytes()
        usage = await session.usage()
        scoped = await session.usage(request_id="input")
        client = TestClient(TestServer(create_http_app(core, lambda _: OWNER)))
        await client.start_server()
        try:
            errors = {}
            for name, query in (("unknownQuery", "branch=x"), ("missingScope", "requestId=missing")):
                response = await client.get(f"/channels/usage/sessions/{case['id']}/usage?{query}")
                errors[name] = dict(status=response.status, code=(await response.json())["error"]["code"])
        finally:
            await client.close()
        assert path.read_bytes() == saved
    finally:
        await core.close()
    class Forbidden:
        async def stream(self, _request):
            raise AssertionError("read-only usage cannot execute")
            yield
    cold = await create_agent_server(data_dir=directory, channels=[], providers=[], implementation_hashes={channel.name: "b"*64 for channel in []},
        authorize=lambda _: True, resolve_credential=lambda *_: (_ for _ in ()).throw(AssertionError()), protocol=Forbidden())
    try:
        handle = await cold.open_session(channel="usage", session_id=case["id"], principal=OWNER)
        cold_usage = await handle.usage()
        unchanged = path.read_bytes() == saved
    finally:
        await cold.close()
    return dict(id=case["id"], usage=usage, coldUsage=cold_usage, scopeUsage=scoped, wireModels=wire,
                authorizedModels=sorted(authorized, key=lambda key: key.encode("utf-8")), errors=errors, unchanged=unchanged)


async def main():
    data = json.load(sys.stdin)
    with tempfile.TemporaryDirectory(prefix="solaris-model-usage-") as directory:
        cases = [await run_case(case, Path(directory)/str(index)) for index, case in enumerate(data["cases"])]
    print(json.dumps(dict(cases=cases), ensure_ascii=False, allow_nan=False, separators=(",", ":")))


asyncio.run(main())
