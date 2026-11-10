#!/usr/bin/env python3
"""Public-SDK conformance runner for the shared session-configuration fixture."""
import asyncio
import json
import shutil
import sys
import tempfile
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from solaris_agent import ServiceError, create_agent_server, define_interactive_channel, define_tool


PRINCIPAL = {"namespace": "configuration-fixture", "id": "runner", "scope": "team"}
IMPLEMENTATION_HASH = "a" * 64
PROVIDER = {
    "id": "p",
    "type": "chat-completions",
    "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "fixture"},
    "models": [
        {"id": "old", "wireModelId": "old", "contextTokens": 32000, "maxOutputTokens": 8000},
        {"id": "new", "wireModelId": "new", "contextTokens": 32000, "maxOutputTokens": 8000},
    ],
}


class ControlledProtocol:
    def __init__(self):
        self.first_started = asyncio.Event()
        self.release_first = asyncio.Event()
        self.payloads = []

    async def stream(self, request):
        payload = request["payload"]
        self.payloads.append(payload)
        if len(self.payloads) == 1:
            self.first_started.set()
            await self.release_first.wait()
        yield {"type": "result", "text": "ok", "stop": "stop"}


def channel(skills_root):
    return define_interactive_channel(
        name="chat",
        version="1",
        instructions="",
        conversation={
            "model": "p/old",
            "instructions": "OLD",
            "sampling": {"maxOutputTokens": 1000},
        },
        configuration={
            "conversations": {
                "main": {
                    "instructions": {
                        "review": {"label": "Review", "value": "PRIVATE_REVIEW"},
                    },
                    "model": ["p/old", "p/new"],
                    "maxOutputTokens": {"min": 1, "max": 4000},
                },
            },
            "limits": {"timeoutMs": {"min": 1000, "max": 120000}},
            "knowledge": {"directory": str(skills_root)},
        },
    )


async def server_for(data_dir, skills_root, protocol):
    return await create_agent_server(
        data_dir=data_dir,
        channels=[channel(skills_root)],
        providers=[PROVIDER],
        implementation_hashes={channel.name: IMPLEMENTATION_HASH for channel in [channel(skills_root)]},
        authorize=lambda _access: True,
        resolve_credential=lambda _owner, _reference: "fixture-secret",
        protocol=protocol,
    )


def payload_view(payload):
    messages = payload["messages"]
    serialized = json.dumps(messages, ensure_ascii=False)
    return {
        "model": payload["model"],
        "output": payload["maxOutputTokens"],
        "review": "PRIVATE_REVIEW" in serialized,
        "skill": "PRIVATE_SKILL" in serialized,
    }


END_SCHEMA = {"type": "object", "properties": {"result": {"type": "string"}},
              "required": ["result"], "additionalProperties": False}


def tool_call(name, args, identifier):
    return {"id": identifier, "name": name, "arguments": json.dumps(args)}


def response(*calls):
    return {"type": "result", "text": "", "stop": "tools", "toolCalls": list(calls)}


def budget_channel(skills_root, *, model_calls=None, tool_calls=None, tools=()):
    worker = {"model": "p/old", "instructions": "WORKER", "sampling": {"maxOutputTokens": 1000},
              "end": END_SCHEMA, "tools": list(tools)}
    configuration = {"limits": {}}
    limits = {"timeoutMs": 120000, "maxModelCalls": 8, "maxToolCalls": 8}
    if model_calls is not None:
        configuration["limits"]["maxModelCalls"] = {"min": 1, "max": 8}
    if tool_calls is not None:
        configuration["limits"]["maxToolCalls"] = {"min": 1, "max": 8}
    return define_interactive_channel(
        name="budget", version="1", instructions="", tools=list(tools),
        conversation={"model": "p/old", "instructions": "PARENT", "sampling": {"maxOutputTokens": 1000}},
        delegation={"targets": {"worker": worker}, "maxGeneration": 1, "maxChildren": 2},
        limits=limits, configuration=configuration,
    )


async def run_budget_cases(temp):
    # The cases use fresh sessions and reopen them after terminal state to prove
    # the budget outcome is reconstructed from persisted public session data.
    model_dir = temp / "budget-model-data"
    model_skills = temp / "budget-model-skills"
    model_skills.mkdir()
    model_calls = []

    class ModelBudgetProtocol:
        async def stream(self, request):
            model_calls.append(request["payload"])
            system = request["payload"]["messages"][0]["content"]
            if "PARENT" in system:
                yield response(
                    tool_call("conversation_create", {"key": "a", "target": "worker", "material": "A"}, "create-a"),
                    tool_call("conversation_create", {"key": "b", "target": "worker", "material": "B"}, "create-b"),
                )
            else:
                yield response(tool_call("end", {"result": "done"}, "finish-child"))

    model_channel = budget_channel(model_skills, model_calls=8)
    model_server = await create_agent_server(
        data_dir=model_dir, channels=[model_channel], providers=[PROVIDER],
        implementation_hashes={channel.name: IMPLEMENTATION_HASH for channel in [model_channel]}, authorize=lambda _access: True,
        resolve_credential=lambda _owner, _reference: "fixture-secret", protocol=ModelBudgetProtocol(),
        max_concurrent_requests=4,
    )
    model_session_id = str(uuid4())
    model_session = await model_server.create_session(channel="budget", session_id=model_session_id, principal=PRINCIPAL)
    model_branch = (await model_session.view())["branch"]["branchId"]
    await model_session.configure(values={"limits": {"maxModelCalls": 2}}, branch_id=model_branch)
    model_result = await (await model_session.submit(branch_id=model_branch, request_id="model-budget", content="run")).wait()
    model_status = await model_session.find_input("model-budget")
    model_attempts = len(model_calls)
    await model_server.close()
    model_server = await create_agent_server(
        data_dir=model_dir, channels=[model_channel], providers=[PROVIDER],
        implementation_hashes={channel.name: IMPLEMENTATION_HASH for channel in [model_channel]}, authorize=lambda _access: True,
        resolve_credential=lambda _owner, _reference: "fixture-secret", protocol=ModelBudgetProtocol(),
        max_concurrent_requests=4,
    )
    restored_model = await model_server.open_session(channel="budget", session_id=model_session_id, principal=PRINCIPAL)
    restored_model_status = await restored_model.find_input("model-budget")
    restored_model_usage = await restored_model.usage(request_id="model-budget")
    model_cold_stable = (model_status == restored_model_status and model_result["status"] == "failed"
                         and model_result["code"] == "model-call-limit"
                         and restored_model_usage["totals"]["attempts"] == model_attempts
                         and model_attempts <= 2)
    await model_server.close()

    tool_dir = temp / "budget-tool-data"
    tool_skills = temp / "budget-tool-skills"
    tool_skills.mkdir()
    external_calls = 0

    async def query(_args, _context):
        nonlocal external_calls
        external_calls += 1
        return {"data": "should not execute"}

    query_tool = define_tool(name="query", description="Query external data", parameters={"type": "object"}, execute=query)
    class ToolBudgetProtocol:
        async def stream(self, request):
            system = request["payload"]["messages"][0]["content"]
            if "PARENT" in system:
                yield response(tool_call("conversation_create", {"key": "child", "target": "worker", "material": "work"}, "create-child"))
            elif "WORKER" in system:
                yield response(tool_call("query", {}, "child-query"))
            else:
                yield {"type": "result", "text": "done", "stop": "stop"}

    tool_channel = budget_channel(tool_skills, tool_calls=8, tools=["query"])
    tool_server = await create_agent_server(
        data_dir=tool_dir, channels=[tool_channel], providers=[PROVIDER], registered_tools=[query_tool],
        implementation_hashes={channel.name: IMPLEMENTATION_HASH for channel in [tool_channel]}, authorize=lambda _access: True,
        resolve_credential=lambda _owner, _reference: "fixture-secret", protocol=ToolBudgetProtocol(),
    )
    tool_session_id = str(uuid4())
    tool_session = await tool_server.create_session(channel="budget", session_id=tool_session_id, principal=PRINCIPAL)
    tool_branch = (await tool_session.view())["branch"]["branchId"]
    await tool_session.configure(values={"limits": {"maxToolCalls": 1}}, branch_id=tool_branch)
    tool_result = await (await tool_session.submit(branch_id=tool_branch, request_id="tool-budget", content="run")).wait()
    tool_status = {key: value for key, value in (await tool_session.find_input("tool-budget")).items()
                   if key != "commitSeq"}
    tool_attempts = (await tool_session.usage(request_id="tool-budget"))["totals"]["attempts"]
    await tool_server.close()
    tool_server = await create_agent_server(
        data_dir=tool_dir, channels=[tool_channel], providers=[PROVIDER], registered_tools=[query_tool],
        implementation_hashes={channel.name: IMPLEMENTATION_HASH for channel in [tool_channel]}, authorize=lambda _access: True,
        resolve_credential=lambda _owner, _reference: "fixture-secret", protocol=ToolBudgetProtocol(),
    )
    restored_tool = await tool_server.open_session(channel="budget", session_id=tool_session_id, principal=PRINCIPAL)
    restored_tool_status = {key: value for key, value in (await restored_tool.find_input("tool-budget")).items()
                            if key != "commitSeq"}
    restored_tool_usage = await restored_tool.usage(request_id="tool-budget")
    # commitSeq is a current journal watermark, and stream invocations may lag
    # a persisted attempt if a concurrent budget stop wins before stream starts.
    tool_cold_stable = (tool_status == restored_tool_status and tool_result["status"] == "failed"
                        and tool_result["code"] == "tool-call-limit" and external_calls == 0
                        and restored_tool_usage["totals"]["attempts"] == tool_attempts)
    await tool_server.close()
    return {
        "model": {"status": model_result["status"], "code": model_result.get("code"),
                  "withinLimit": model_attempts <= 2, "coldStable": model_cold_stable},
        "tool": {"status": tool_result["status"], "code": tool_result.get("code"),
                 "externalCalls": external_calls, "coldStable": tool_cold_stable},
    }


async def run_admission_race(temp, skills_root):
    data_dir = temp / "admission-race-data"
    entered, release = asyncio.Event(), asyncio.Event()
    gate_used = False
    allow_new = True
    payloads = []

    async def authorize(access):
        nonlocal gate_used
        if access["action"] == "execute" and access.get("model") == "p/old" and not gate_used:
            gate_used = True
            entered.set()
            await release.wait()
        if access["action"] == "execute" and access.get("model") == "p/new":
            return allow_new
        return True

    class RaceProtocol:
        async def stream(self, request):
            payloads.append(request["payload"])
            yield {"type": "result", "text": "latest selection", "stop": "stop"}

    race_channel = channel(skills_root)
    race_server = await create_agent_server(
        data_dir=data_dir, channels=[race_channel], providers=[PROVIDER],
        implementation_hashes={channel.name: IMPLEMENTATION_HASH for channel in [race_channel]}, authorize=authorize,
        resolve_credential=lambda _owner, _reference: "fixture-secret", protocol=RaceProtocol(),
    )
    session_id = str(uuid4())
    session = await race_server.create_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
    branch_id = (await session.view())["branch"]["branchId"]
    pending = asyncio.create_task(session.submit(branch_id=branch_id, request_id="admission-race", content="race"))
    await asyncio.wait_for(entered.wait(), 5)
    await session.configure(values={
        "conversations": {"main": {"model": "p/new", "maxOutputTokens": 2000}},
        "knowledge": ["software-engineer/archtecture"],
    }, branch_id=branch_id)
    allow_new = False
    release.set()
    denied = False
    try:
        await pending
    except ServiceError as error:
        denied = error.status == 403
    denied_before_acceptance = denied and await session.find_input("admission-race") is None and not payloads

    allow_new = True
    completed = await (await session.submit(branch_id=branch_id, request_id="admission-race", content="race")).wait()
    selected = await session.configuration()
    expected_payload = {"model": "new", "output": 2000, "review": False, "skill": True}
    latest_selection = (completed["status"] == "completed" and len(payloads) == 1
                        and payload_view(payloads[0]) == expected_payload
                        and selected["values"].get("knowledge") == ["software-engineer/archtecture"])
    attempts = (await session.usage())["totals"]["attempts"]
    await race_server.close()

    restored_server = await create_agent_server(
        data_dir=data_dir, channels=[race_channel], providers=[PROVIDER],
        implementation_hashes={channel.name: IMPLEMENTATION_HASH for channel in [race_channel]}, authorize=lambda _access: True,
        resolve_credential=lambda _owner, _reference: "fixture-secret", protocol=RaceProtocol(),
    )
    restored = await restored_server.open_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
    restored_input = await restored.find_input("admission-race")
    cold_stable = (await restored.configuration())["values"] == selected["values"]
    cold_stable &= restored_input["status"] == "completed"
    cold_stable &= (await restored.usage())["totals"]["attempts"] == attempts == len(payloads) == 1
    await restored_server.close()
    return {"deniedBeforeAcceptance": denied_before_acceptance,
            "latestSelection": latest_selection, "coldStable": cold_stable}


async def run():
    temp = Path(tempfile.mkdtemp(prefix="solaris-configuration-contract-"))
    data_dir = temp / "data"
    skills_root = temp / "skills"
    skill = skills_root / "software-engineer" / "archtecture" / "SKILL.md"
    skill.parent.mkdir(parents=True)
    skill.write_text("PRIVATE_SKILL", encoding="utf-8")
    session_id = str(uuid4())
    protocol = ControlledProtocol()
    server = await server_for(data_dir, skills_root, protocol)
    try:
        session = await server.create_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
        public = await session.configuration()
        serialized = json.dumps(public, ensure_ascii=False)
        private_hidden = all(value not in serialized for value in ("PRIVATE_REVIEW", "PRIVATE_SKILL", str(skills_root)))

        invalid_atomic = False
        try:
            await session.configure(values={"conversations": {"main": {"maxOutputTokens": 0}}},
                                    branch_id=(await session.view())["branch"]["branchId"])
        except ServiceError as error:
            invalid_atomic = error.status == 400 and error.code == "invalid-configuration"
        invalid_atomic = invalid_atomic and (await session.configuration())["values"] == {}

        branch_id = (await session.view())["branch"]["branchId"]
        first = await session.submit(branch_id=branch_id, request_id="configuration-A", content="A")
        await asyncio.wait_for(protocol.first_started.wait(), 5)
        second = await session.submit(branch_id=branch_id, request_id="configuration-B", content="B")
        await session.configure(
            values={
                "conversations": {"main": {"instructions": "review", "model": "p/new", "maxOutputTokens": 2000}},
                "limits": {"timeoutMs": 60000},
                "knowledge": ["software-engineer/archtecture"],
            },
            branch_id=branch_id,
        )
        third = await session.submit(branch_id=branch_id, request_id="configuration-C", content="C")
        protocol.release_first.set()
        statuses = await asyncio.gather(first.wait(), second.wait(), third.wait())
        payloads = [payload_view(payload) for payload in protocol.payloads]
        completed = [await session.find_input(request_id) for request_id in
                     ("configuration-A", "configuration-B", "configuration-C")]
        queued_models_frozen = [payload["model"] for payload in payloads] == ["old", "old", "new"]
        selected_values = (await session.configuration())["values"]
        await server.close()
        server = await server_for(data_dir, skills_root, ControlledProtocol())
        reopened = await server.open_session(channel="chat", session_id=session_id, principal=PRINCIPAL)
        restored_configuration = await reopened.configuration()
        restored_usage = await reopened.usage()
        cold_stable = restored_configuration["values"] == selected_values and restored_usage["totals"]["attempts"] == 3
        restored = [await reopened.find_input(request_id) for request_id in
                    ("configuration-A", "configuration-B", "configuration-C")]
        budgets = await run_budget_cases(temp)
        admission_race = await run_admission_race(temp, skills_root)
        final = {
            "skillIds": public["options"]["knowledge"],
            "privateHidden": private_hidden,
            "invalidAtomic": invalid_atomic,
            "payloads": payloads,
            "queuedModelsFrozen": queued_models_frozen,
            "coldStable": cold_stable,
            "statuses": [item["status"] for item in restored],
            "budgets": budgets,
            "admissionRace": admission_race,
        }
        print(json.dumps(final, separators=(",", ":"), ensure_ascii=False))
    finally:
        if server:
            await server.close()
        shutil.rmtree(temp, ignore_errors=True)


if __name__ == "__main__":
    asyncio.run(run())
