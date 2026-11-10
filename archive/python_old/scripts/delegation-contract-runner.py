#!/usr/bin/env python3
"""Controlled delegation contract using only public SDK definitions and receipts."""
import asyncio
import json
import sys
import tempfile
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel, define_tool, define_workflow_channel

PROVIDER = {"id": "model", "type": "chat-completions", "baseUrl": "https://invalid.test/v1", "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": name, "wireModelId": "same-wire", "contextTokens": 100000, "maxOutputTokens": 256} for name in ("parent", "worker", "narrow")]}
SCHEMA = {"type": "object", "properties": {"result": {"type": "string"}}, "required": ["result"], "additionalProperties": False}
ROLE = {"model": "model/worker", "instructions": "CHILD", "sampling": {"maxOutputTokens": 256}, "end": SCHEMA}


def call(name, arguments):
    return {"id": str(uuid4()), "name": name, "arguments": json.dumps(arguments)}


def calls(*items):
    return {"type": "result", "text": "", "stop": "tools", "toolCalls": list(items)}


async def main(kind):
    gate = asyncio.Event()
    summary = dict(status="completed", children=0, childModelCalls=0, askCalls=0, observeStatuses=[], askAnswer=None, createVisibleAtLimit=False, parallel=False)
    parent_stage = 0
    model_calls = 0
    wire_models = set()
    investigation_ref = None
    class Model:
        async def stream(self, request):
            nonlocal parent_stage, model_calls
            model_calls += 1
            p = request["payload"]
            wire_models.add(p["model"])
            yield dict(type="usage", usage=dict(input=7, output=3, cacheRead=2), finalFields=["input", "output", "cacheRead"])
            if "inquiry" in p["messages"][-2].get("content", ""):
                assert not p.get("tools")
                summary["askCalls"] += 1
                yield {"type": "result", "text": "child summary", "stop": "stop"}
            elif "PARENT" in p["messages"][0]["content"]:
                parent_stage += 1
                saved = [json.loads(m["content"]) for m in p["messages"] if m["role"] == "tool" and m["content"].startswith("{")]
                if parent_stage == 1:
                    yield calls(call("conversation_create", dict(key="a", target="worker", material="A")), call("conversation_create", dict(key="b", target="worker", material="B")))
                else:
                    created = [value["conversationId"] for value in saved if "conversationId" in value]
                    summary["children"] = len(created)
                    states = {identity: "working" for identity in created}
                    for receipt in saved:
                        states.update((item["conversationId"], item["status"]) for item in receipt.get("items", []))
                    remaining = [identity for identity in created if states[identity] == "working"]
                    if remaining:
                        yield calls(call("conversation_observe", {"conversationIds": remaining, "wait": True}))
                    elif not any("answer" in receipt for receipt in saved):
                        summary["observeStatuses"] = [states[identity] for identity in created]
                        yield calls(call("conversation_message", dict(mode="ask", conversationId=created[0], content="Summarize the result")))
                    else:
                        summary["askAnswer"] = saved[-1]["answer"]
                        yield calls(call("end", {"result": "done"})) if kind == "workflow" else {"type": "result", "text": "done", "stop": "stop"}
            else:
                summary["childModelCalls"] += 1
                summary["createVisibleAtLimit"] |= any(t["name"] == "conversation_create" for t in p.get("tools", []))
                if summary["childModelCalls"] == 2:
                    summary["parallel"] = True
                    gate.set()
                await gate.wait()
                yield calls(call("end", {"result": "child complete"}))
    options = dict(name="delegation", version="1", delegation=dict(targets={"worker": ROLE}, maxGeneration=1, maxChildren=2))
    if kind == "interactive":
        channel = define_interactive_channel(conversation={k: v for k,v in {**ROLE, "model": "model/parent", "instructions": "PARENT"}.items() if k != "end"}, **options)
    else:
        async def advance(_, context):
            nonlocal investigation_ref
            result = await context.investigate("parent", "parent", "task")
            if result["status"] == "completed":
                investigation_ref = result["ref"]
                await context.finish("done")
        channel = define_workflow_channel(configurations={"parent": {**ROLE, "model": "model/parent", "instructions": "PARENT"}}, initial=lambda _: {}, advance=advance, read_output=lambda text, _: text, **options)
    with tempfile.TemporaryDirectory() as directory:
        owner = {"namespace": "contract", "id": "owner", "scope": "test"}
        core = await create_agent_server(data_dir=directory, channels=[channel], providers=[PROVIDER], implementation_hashes={channel.name: "d"*64 for channel in [channel]}, authorize=lambda _: True, resolve_credential=lambda *_: "key", protocol=Model(), max_concurrent_requests=3)
        try:
            session = await core.create_session(channel="delegation", session_id=str(uuid4()), principal=owner)
            receipt = await session.submit(request_id="run", content="task", branch_id=(await session.view())["branch"]["branchId"])
            result = await asyncio.wait_for(receipt.wait(), 10)
            assert result["status"] == "completed", result
            summary["status"] = result["status"]
            stats = await session.usage()
            input_stats = await session.usage(request_id="run")
            comparable = lambda value: {key: item for key, item in value.items() if key != "scope"}
            investigation_matches = None
            if kind == "workflow":
                investigation_matches = comparable(await session.usage(request_id="run", investigation_ref=investigation_ref)) == comparable(input_stats)
            models = {value["model"]: value["usage"] for value in stats["byModel"]}
            asks = next(value["usage"] for value in stats["byPurpose"] if value["purpose"] == "ask")
            cache = stats["totals"]["cache"]
            summary["usage"] = dict(attemptsMatchCalls=stats["totals"]["attempts"] == model_calls,
                totalMatchesCalls=stats["totals"]["tokens"]["total"] == model_calls*10,
                inputMatchesSession=comparable(input_stats) == comparable(stats), models=sorted(models),
                workerAttempts=models["model/worker"]["attempts"], askAttempts=asks["attempts"], askTokens=asks["tokens"]["total"],
                cacheHitRate=cache["hitRate"], cacheAttemptCoverage=cache["attemptCoverage"], cacheInputCoverage=cache["inputCoverage"],
                investigationMatchesInput=investigation_matches, wireModels=sorted(wire_models))
            assert all(summary["usage"][key] for key in ("attemptsMatchCalls", "totalMatchesCalls", "inputMatchesSession"))
            assert summary["usage"]["models"] == ["model/parent", "model/worker"]
            assert summary["usage"]["workerAttempts"] == 3 and asks["attempts"] == 1 and asks["tokens"]["total"] == 10
            assert cache["hitRate"] == 2/7 and cache["attemptCoverage"] == cache["inputCoverage"] == 1
            assert investigation_matches is (True if kind == "workflow" else None)
            assert wire_models == {"same-wire"}
        finally:
            await core.close()
        journal, = Path(directory).rglob("main.jsonl")
        before = journal.read_bytes()
        class Forbidden:
            async def stream(self, _request):
                raise AssertionError("read-only usage sampled")
                yield
        def no_credential(*_args):
            raise AssertionError("read-only usage resolved credential")
        cold = await create_agent_server(data_dir=directory, channels=[], providers=[], implementation_hashes={channel.name: "e"*64 for channel in []},
                                         authorize=lambda _: True, resolve_credential=no_credential, protocol=Forbidden())
        try:
            reopened = await cold.open_session(channel="delegation", session_id=session.session_id, principal=owner)
            summary["usage"]["coldStable"] = await reopened.usage() == stats
            summary["usage"]["readOnly"] = before == journal.read_bytes()
            assert summary["usage"]["coldStable"] and summary["usage"]["readOnly"]
            print(json.dumps(summary, separators=(",", ":")))
        finally:
            await cold.close()


async def audit(mode):
    parent = {"model": "model/parent", "instructions": "PARENT", "sampling": {"maxOutputTokens": 256},
              "tools": ["query"], "end": SCHEMA}
    worker = {"model": "model/worker", "instructions": "WORKER", "sampling": {"maxOutputTokens": 256},
              "tools": ["query"], "end": SCHEMA}
    narrow = {**worker, "model": "model/narrow", "instructions": "NARROW", "tools": []}
    query = define_tool(name="query", description="Read private evidence.",
                        parameters={"type": "object", "properties": {"query": {"type": "string"}},
                                    "required": ["query"], "additionalProperties": False},
                        sources=["private"], execute=lambda *_: {"data": {"finding": "private evidence"}})
    delegation = {"targets": {"narrow": narrow, "worker": worker},
                  "maxGeneration": 1, "maxChildren": 3}
    options = dict(name="delegation", version="1", tools=["query"], delegation=delegation,
                   limits={"timeoutMs": 20_000, "maxModelCalls": 20, "maxToolCalls": 30})
    if mode == "interactive":
        channel = define_interactive_channel(conversation={k: v for k, v in parent.items() if k != "end"}, **options)
    else:
        async def advance(_, context):
            result = await context.investigate("parent", "parent", "audit")
            if result["status"] == "completed":
                await context.finish("done")
        channel = define_workflow_channel(configurations={"parent": parent}, initial=lambda _: {}, advance=advance,
                                         read_output=lambda text, _: text, **options)
    summary = dict(status="", children=0, childModelCalls=0, narrowChildModelCalls=0, askCalls=0,
                   observeStatuses=[], observeReasons=[], narrowCreateError="", narrowCreateDetails=None,
                   sendAccepted=False)
    root_stage = 0
    child_id = ""
    root_id = ""

    class Model:
        async def stream(self, request):
            nonlocal root_stage, child_id, root_id
            payload = request["payload"]
            if not payload.get("tools"):
                summary["askCalls"] += 1
                yield {"type": "result", "text": "child summary", "stop": "stop"}
                return
            system = "\n".join(m.get("content", "") for m in payload["messages"] if isinstance(m.get("content"), str))
            if "PARENT" not in system and ("WORKER" in system or "NARROW" in system):
                summary["childModelCalls"] += 1
                if "NARROW" in system:
                    summary["narrowChildModelCalls"] += 1
                messages = [json.loads(m["content"]) for m in payload["messages"] if m["role"] == "tool"]
                if not any(value.get("accepted") is True for value in messages):
                    import re
                    found = re.search(r"your parent conversation ID is ([^. ;]+)", system, re.I)
                    if found:
                        root_id = found.group(1)
                    yield calls(call("conversation_message", {"mode": "send", "conversationId": root_id,
                                                              "content": "child completed"}))
                else:
                    summary["sendAccepted"] = True
                    yield calls(call("end", {"result": "child"}))
                return
            results = [json.loads(m["content"]) for m in payload["messages"]
                       if m["role"] == "tool" and m["content"].startswith("{")]
            if root_stage in (1, 2):
                observed = next((value for value in reversed(results) if "reason" in value), {})
                if observed.get("reason"):
                    summary["observeReasons"].append(observed["reason"])
            if root_stage == 0:
                yield calls(call("conversation_observe", {"wait": False}))
            elif root_stage == 1:
                yield calls(call("conversation_observe", {"wait": True}))
            elif root_stage == 2:
                yield calls(call("query", {"query": "private"}))
            elif root_stage == 3:
                yield calls(call("conversation_create", {"key": "narrow", "target": "narrow",
                                                         "material": "private evidence"}))
            elif root_stage == 4:
                error = next((value["error"] for value in results
                              if value.get("error", {}).get("code") == "conversation-forbidden"), {})
                summary["narrowCreateError"] = error.get("code", "")
                details = error.get("details", {})
                summary["narrowCreateDetails"] = dict(
                    constraint=details.get("constraint"), sourceTool=details.get("sourceTool"),
                    hasSourceCallRef=isinstance(details.get("sourceCallRef"), str),
                    hasConversationId=isinstance(details.get("conversationId"), str))
                yield calls(call("conversation_create", {"key": "wide", "target": "worker",
                                                         "material": "private evidence"}))
            elif root_stage == 5:
                created = [value for value in results if "conversationId" in value]
                child_id = created[-1].get("conversationId", "") if created else ""
                summary["children"] = len(created)
                yield calls(call("conversation_observe", {"conversationIds": [child_id], "wait": True}))
            elif root_stage == 6:
                observed = next((value for value in reversed(results) if "reason" in value), {})
                summary["observeStatuses"].extend(item["status"] for item in observed.get("items", [])
                                                  if item["status"] == "completed")
                if not summary["observeStatuses"]:
                    root_stage -= 1
                    yield calls(call("conversation_observe", {"conversationIds": [child_id], "wait": True}))
                else:
                    yield calls(call("conversation_message", {"mode": "ask", "conversationId": child_id,
                                                              "content": "summarize the child"}))
            else:
                if mode == "workflow":
                    yield calls(call("end", {"result": "done"}))
                else:
                    yield {"type": "result", "text": "done", "stop": "stop"}
            root_stage += 1

    with tempfile.TemporaryDirectory() as directory:
        def authorize(access):
            return not (access["action"] == "read" and access.get("model") == "model/narrow"
                        and access.get("tool", {}).get("name") == "query")
        core = await create_agent_server(data_dir=directory, channels=[channel], providers=[PROVIDER], registered_tools=[query],
                                         implementation_hashes={channel.name: "b"*64 for channel in [channel]}, authorize=authorize,
                                         resolve_credential=lambda *_: "key", protocol=Model(), max_concurrent_requests=3)
        try:
            session = await core.create_session(channel="delegation", session_id=str(uuid4()),
                                                principal={"namespace": "contract", "id": "owner", "scope": "test"})
            root_id = (await session.view()).get("conversationId", "")
            receipt = await session.submit(request_id="audit", content="audit", branch_id=(await session.view())["branch"]["branchId"])
            result = await asyncio.wait_for(receipt.wait(), 10)
            summary["status"] = result["status"]
            summary["observeStatuses"].sort()
            print(json.dumps(summary, separators=(",", ":")))
        finally:
            await core.close()


if __name__ == "__main__":
    value = json.load(sys.stdin)
    if value.get("scenario") == "audit":
        assert value.get("mode") in ("workflow", "interactive")
        asyncio.run(audit(value["mode"]))
    else:
        assert value["kind"] in ("workflow", "interactive")
        asyncio.run(main(value["kind"]))
