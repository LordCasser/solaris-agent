#!/usr/bin/env python3
"""Execute one shared workflow contract case using only public SDK APIs."""
import asyncio
import json
import sys
import tempfile
from uuid import uuid4

from solaris_agent import create_agent_server, define_tool, define_workflow_channel


async def run(value):
    owner = {"namespace": "contract", "id": "owner", "scope": "test"}
    model_calls, tool_executions, requests = 0, 0, []
    investigation_ref, completed = None, None

    class Model:
        async def stream(self, request):
            nonlocal model_calls
            requests.append(request)
            model_calls += 1
            yield {"type": "result", **value["responses"][model_calls-1]}

    def execute(_args, _context):
        nonlocal tool_executions
        tool_executions += 1
        if value.get("toolThrows"):
            raise RuntimeError("remote response lost")
        return value["toolResult"]

    async def advance(_checkpoint, context):
        nonlocal investigation_ref, completed
        result = await context.investigate("step", "analyst", "material")
        investigation_ref = result["ref"]
        if result["status"] == "completed":
            completed = result
            await context.finish(json.dumps(result["candidate"]["value"]))

    tool = define_tool(name="lookup", description="lookup", parameters={"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"], "additionalProperties": False}, execute=execute)
    role = {"model": "model/text", "instructions": "Investigate.",
            "sampling": {"maxOutputTokens": 128}, "tools": ["lookup"]}
    if value.get("endSchema") is not None:
        role["end"] = value["endSchema"]
    declaration = {"conversations": {"analyst": {"tools": ["lookup"]}}} if "tools" in value else None
    definition = define_workflow_channel(name="workflow", version="1", tools=["lookup"], configurations={"analyst": role}, initial=lambda _: {}, advance=advance, read_output=lambda text, _: json.loads(text), limits=value.get("limits", {}), configuration=declaration)
    provider = {"id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1", "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 100000, "maxOutputTokens": 128}]}
    def authorize(access):
        return not (value.get("denyEnd") and access["action"] == "tool" and access.get("tool", {}).get("name") == "end")
    async def open_core(directory):
        return await create_agent_server(data_dir=directory, channels=[definition], providers=[provider], registered_tools=[tool], implementation_hashes={channel.name: "f"*64 for channel in [definition]}, authorize=authorize, resolve_credential=lambda *_: "key", protocol=Model())
    with tempfile.TemporaryDirectory(prefix="solaris-workflow-contract-") as directory:
        core = await open_core(directory)
        handle = await core.create_session(channel="workflow", session_id=str(uuid4()), principal=owner)
        branch_id = (await handle.view()).get("branch", {}).get("branchId")
        if "tools" in value:
            await handle.configure(values={"conversations": {"analyst": {"tools": value["tools"]}}}, branch_id=branch_id)
        sid = handle.session_id
        try:
            result = await (await handle.submit(branch_id=branch_id, request_id="run", content="task")).wait()
            before = model_calls
            facts = await handle.tool_facts(investigation_ref, request_id="run") if investigation_ref else None
            output = dict(status=result["status"], modelCalls=model_calls, toolExecutions=tool_executions,
                          correctionHistories=[[{"role": m["role"], "content": m["content"]} for m in r["payload"]["messages"] if (m["role"] == "assistant" and not m.get("toolCalls") and m["content"].strip()) or (m["role"] == "system" and m["content"].startswith("Runtime feedback:"))] for r in requests],
                          facts=[{k: f.get(k) for k in ("name", "outcome", "code")} for f in facts["items"]] if facts else [],
                          endDeclared=bool(requests) and all(any(t["name"] == "end" and t["parameters"] == value["endSchema"] for t in r["payload"].get("tools", [])) and "must call end" in r["payload"]["messages"][0]["content"] for r in requests),
                          candidateMatchesEnd=bool(completed) and any(f["name"] == "end" and f["outcome"] == "succeeded" and f["callRef"] == completed["callRef"] for f in facts["items"]))
            if result["status"] == "completed":
                output["candidate"] = result["output"]
            else:
                output["code"] = result["code"]
        finally:
            await core.close()
        core = await open_core(directory)
        try:
            reopened = await core.open_session(channel="workflow", session_id=sid, principal=owner)
            output["reopenStable"] = not facts or await reopened.tool_facts(investigation_ref, request_id="run", until_commit=facts["untilCommit"]) == facts
            output["readModelCalls"] = model_calls-before
        finally:
            await core.close()
    return output


print(json.dumps(asyncio.run(run(json.load(sys.stdin)))))
