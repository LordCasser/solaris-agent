"""Adopted definitions stay put when the host mutates the original containers."""

import copy
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_loop_channel, define_tool,
                           define_workflow_channel)

from .fakes import PROVIDER, PRINCIPAL


END = {"type": "object", "properties": {"answer": {"type": "string"}},
       "required": ["answer"]}
FETCH = {"type": "object", "properties": {"q": {"type": "string", "enum": ["a"]}},
         "required": ["q"]}


def text_result(text):
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(name, arguments):
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": "call_0", "name": name, "arguments": arguments}]}


class ScriptProtocol:
    def __init__(self, results):
        self.requests = []
        self._results = list(results)

    def stream(self, request):
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        yield dict(self._results.pop(0))


def _advance_finish(state, ctx):
    ctx.finish({"done": True})


class AssemblyFreezeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-freeze-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def test_declared_json_is_independent_of_the_input_containers(self):
        limits = {"timeoutMs": 1000, "maxToolCalls": 2, "maxQueuedInputs": 3,
                  "maxConcurrentTools": 4}
        tools = ["fetch"]
        sampling = {"maxOutputTokens": 16}
        end = copy.deepcopy(END)
        config_sampling = {"maxOutputTokens": 11}
        config_tools = ["fetch"]
        configurations = {"main": {"model": "prov/text", "instructions": "Keep.",
                                   "sampling": config_sampling,
                                   "tools": config_tools, "end": end}}
        delegation = {"maxGeneration": 1, "maxChildren": 1, "targets": {
            "child": {"model": "prov/text", "instructions": "Child.",
                      "end": end, "sampling": config_sampling,
                      "tools": config_tools}}}
        generation = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="G",
            sampling=sampling, limits={"timeoutMs": limits["timeoutMs"]})
        interactive = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            sampling=sampling, limits=limits, tools=tools, delegation=delegation)
        workflow = define_workflow_channel(
            name="flow", version="1", execute={"configurations": configurations},
            initial=lambda content: content, advance=_advance_finish,
            delegation=delegation, limits={"maxModelCalls": 3, "maxToolCalls": 2})
        loop = define_loop_channel(
            name="tick", version="1", interval_ms=1000,
            execute={"configurations": configurations},
            initial=lambda content: content, advance=_advance_finish,
            limits={"timeoutMs": 1000, "maxModelCalls": 3})

        limits.clear()
        limits.update({"timeoutMs": 1})
        tools.append("other")
        tools[0] = "replaced"
        sampling["maxOutputTokens"] = 1
        configurations["main"]["instructions"] = "Changed."
        configurations["extra"] = {"model": "prov/text", "instructions": "No."}
        end["properties"]["answer"]["type"] = "number"
        end["properties"]["extra"] = {"type": "boolean"}
        config_sampling["maxOutputTokens"] = 1
        config_tools.append("other")

        self.assertEqual(generation.limits, {"timeoutMs": 1000})
        self.assertEqual(generation.sampling, {"maxOutputTokens": 16})
        self.assertEqual(interactive.limits, {
            "timeoutMs": 1000, "maxToolCalls": 2, "maxQueuedInputs": 3,
            "maxConcurrentTools": 4})
        self.assertEqual(interactive.tools, ["fetch"])
        self.assertEqual(interactive.sampling, {"maxOutputTokens": 16})
        child = interactive.delegation.targets["child"]
        self.assertEqual(child.instructions, "Child.")
        self.assertEqual(child.end, END)
        self.assertEqual(child.tools, ["fetch"])
        self.assertEqual(child.sampling, {"maxOutputTokens": 11})
        for channel in (workflow, loop):
            adopted = channel.execute["configurations"]
            self.assertEqual(set(adopted), {"main"})
            self.assertEqual(adopted["main"].instructions, "Keep.")
            self.assertEqual(adopted["main"].end, END)
            self.assertEqual(adopted["main"].tools, ["fetch"])
            self.assertEqual(adopted["main"].sampling, {"maxOutputTokens": 11})
        self.assertEqual(workflow.limits, {"maxModelCalls": 3, "maxToolCalls": 2})
        self.assertEqual(loop.limits, {"timeoutMs": 1000, "maxModelCalls": 3})

    def test_tool_parameters_are_independent_of_the_input_schema(self):
        nested = {"type": "string", "enum": ["a"]}
        parameters = {"type": "object", "properties": {"q": nested},
                      "required": ["q"]}
        tool = define_tool(name="fetch", description="Fetch.",
                           parameters=parameters, execute=lambda context: None)
        nested["enum"].append("b")
        nested["type"] = "number"
        parameters["properties"]["extra"] = {"type": "boolean"}
        parameters["required"].append("extra")
        self.assertEqual(tool.parameters, FETCH)

    async def test_assembly_containers_do_not_retarget_the_server(self):
        limits = {"maxToolCalls": 2}
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["fetch"], limits=limits)
        extra = define_interactive_channel(
            name="extra", version="1", model="prov/text", instructions="Other.")
        channels = [channel]
        providers = [copy.deepcopy(PROVIDER)]
        tool = define_tool(name="fetch", description="Fetch.",
                           parameters=copy.deepcopy(FETCH),
                           execute=lambda context: {"ok": True})
        registered = [tool]
        protocol = ScriptProtocol([text_result("done")])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels, providers=providers,
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=registered)
        channels.append(extra)
        providers.clear()
        registered.clear()
        registered.append(define_tool(
            name="other", description="Other.", parameters={"type": "object"},
            execute=lambda context: None))
        limits["maxToolCalls"] = 9

        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        self.assertEqual(session.view()["channel"], "chat")
        with self.assertRaises(ServiceError) as raised:
            self.server.create_session(
                channel="extra", session_id=str(uuid4()), principal=PRINCIPAL)
        self.assertEqual(raised.exception.code, "unknown-channel")
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        names = [spec["name"] for spec in protocol.requests[0]["payload"]["tools"]]
        self.assertIn("fetch", names)
        self.assertNotIn("other", names)
        fetch = next(spec for spec in protocol.requests[0]["payload"]["tools"]
                     if spec["name"] == "fetch")
        self.assertEqual(fetch["parameters"], FETCH)

    async def test_workflow_request_keeps_the_adopted_instructions(self):
        end = copy.deepcopy(END)
        configurations = {"main": {"model": "prov/text",
                                   "instructions": "Original instruction.",
                                   "tools": ["fetch"], "end": end}}
        channel = define_workflow_channel(
            name="flow", version="1", execute={"configurations": configurations},
            initial=lambda content: {}, advance=self._investigate)
        tool = define_tool(name="fetch", description="Fetch.",
                           parameters={"type": "object"},
                           execute=lambda context: {"data": "D"})
        protocol = ScriptProtocol([
            tool_result("end", '{"answer": "kept"}'),
        ])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel],
            providers=[copy.deepcopy(PROVIDER)],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[tool])
        configurations["main"]["instructions"] = "Replaced instruction."
        end["properties"]["answer"]["type"] = "number"
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "kept"}})
        system = protocol.requests[0]["payload"]["messages"][0]["content"]
        self.assertIn("Original instruction.", system)
        self.assertNotIn("Replaced instruction.", system)
        end_spec = next(spec for spec in protocol.requests[0]["payload"]["tools"]
                        if spec["name"] == "end")
        self.assertEqual(end_spec["parameters"], END)

    @staticmethod
    async def _investigate(_state, ctx):
        candidate = await ctx.investigate("lookup", "main", "material")
        ctx.finish(candidate)

    async def test_adopted_channel_and_tool_objects_ignore_later_writes(self):
        calls = {"n": 0}

        def execute(_context):
            calls["n"] += 1
            return {"n": calls["n"]}

        parameters = copy.deepcopy(FETCH)
        tool = define_tool(name="fetch", description="Fetch.",
                           parameters=parameters, execute=execute)
        interactive = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["fetch"])
        workflow = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"main": {
                "model": "prov/text", "instructions": "Probe.",
                "end": copy.deepcopy(END)}}},
            initial=lambda content: {}, advance=self._investigate_only,
            limits={"maxModelCalls": 1})
        # The workflow may consume only the first result. A following `end`
        # would complete the interactive turn, so the fetch round comes next.
        protocol = ScriptProtocol([
            text_result("no end"),
            tool_result("fetch", '{"q": "a"}'),
            text_result("done"),
        ])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[workflow, interactive],
            providers=[copy.deepcopy(PROVIDER)],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[tool])
        workflow.limits["maxModelCalls"] = 99
        interactive.tools.append("other")
        tool.parameters["properties"]["q"]["type"] = "number"
        tool.parameters["properties"]["q"]["enum"].append("z")

        bounded = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await bounded.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "failed", "code": "model-limit"})
        self.assertEqual(len(protocol.requests), 1)

        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        submitted = await session.submit(request_id="r2", content="go")
        self.assertEqual(await submitted.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(calls["n"], 1)
        payload = protocol.requests[1]["payload"]
        names = [spec["name"] for spec in payload["tools"]]
        self.assertIn("fetch", names)
        self.assertNotIn("other", names)
        fetch = next(spec for spec in payload["tools"] if spec["name"] == "fetch")
        self.assertEqual(fetch["parameters"], FETCH)

    @staticmethod
    async def _investigate_only(_state, ctx):
        await ctx.investigate("lookup", "main", "material")

    async def test_authorize_callback_stays_live(self):
        allowed = {"ok": True}

        def authorize(_access):
            return allowed["ok"]

        channel = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.")
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel],
            providers=[copy.deepcopy(PROVIDER)], authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=ScriptProtocol([text_result("done")]))
        session = self.server.create_session(
            channel="gen", session_id=str(uuid4()), principal=PRINCIPAL)
        self.assertEqual(session.view()["channel"], "gen")
        allowed["ok"] = False
        with self.assertRaises(ServiceError) as raised:
            session.view()
        self.assertEqual(raised.exception.code, "forbidden")
        allowed["ok"] = True
        self.assertEqual(session.view()["status"], "open")
