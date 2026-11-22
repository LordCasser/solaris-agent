"""Conversation tool declarations: omit, explicit empty, and explicit names.

`channel.tools` is the interactive ceiling. A workflow/loop configuration or
delegation target omits `tools` to inherit that ceiling (the whole server
registration when the channel has none), uses `[]` to disable user tools,
and intersects an explicit list with the ceiling. Unregistered names fail
assembly with `invalid-channel`. The deployment hash stays on declared
names, so a different resolved face does not move it.
"""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_mcp_tools,
                           define_tool, define_workflow_channel)
from solaris_agent.server.agent_server import _refreshed_binding
from solaris_agent.server.implementation import (implementation_descriptor,
                                                 implementation_hash)

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import Lane, RouterProtocol
from .test_mcp_tools import (McpServer, _close_when_done,
                             _install_memory_transport, _memory_factory)

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
SCHEMA = {"type": "object", "properties": {}}
INVESTIGATE = "Investigate."
CHILD = "Help the child."
_SYSTEM = {"read_artifact", "end"}


def _tool(name):
    return define_tool(name=name, description=name, parameters=SCHEMA,
                       execute=lambda _context: {})


def text_result(text):
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(*calls):
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": f"call_{index}", "name": name,
                           "arguments": arguments}
                          for index, (name, arguments) in enumerate(calls)]}


def _user_tools(request):
    """Ordinary user-tool names on one frozen request, in face order."""
    specs = request["payload"].get("tools", [])
    return [spec["name"] for spec in specs
            if spec["name"] not in _SYSTEM
            and not spec["name"].startswith("conversation_")]


class ToolDeclarationLayerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-tool-layers-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _registered(self, *names):
        return [_tool(name) for name in names]

    def _workflow(self, tools_field, *, delegation=None):
        """One investigation configuration; `tools_field` is inserted as given."""
        declared = {"model": "prov/text", "instructions": INVESTIGATE,
                    "end": END_SCHEMA}
        declared.update(tools_field)
        return define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"main": declared}},
            initial=lambda content: {}, advance=self._finish,
            delegation=delegation)

    @staticmethod
    async def _finish(_state, ctx):
        ctx.finish(await ctx.investigate("k", "main", "go"))

    def _open_workflow(self, channel, *names):
        protocol = Script([tool_result(("end", '{"answer": "ok"}'))])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=self._registered(*names))
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        return session, protocol

    async def _investigation_tools(self, tools_field, *names):
        channel = self._workflow(tools_field)
        session, protocol = self._open_workflow(channel, *names)
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "ok"}})
        return _user_tools(protocol.requests[0]), protocol.requests[0]

    def test_freeze_keeps_omit_empty_and_explicit_distinct(self):
        omitted = self._workflow({})
        empty = self._workflow({"tools": []})
        chosen = self._workflow({"tools": ["beta"]})
        configurations = (
            omitted.execute["configurations"]["main"],
            empty.execute["configurations"]["main"],
            chosen.execute["configurations"]["main"])
        self.assertIsNone(configurations[0].tools)
        self.assertEqual(configurations[1].tools, [])
        self.assertEqual(configurations[2].tools, ["beta"])
        # 冻结名单与调用方列表分离。
        names = ["beta"]
        declared = {"model": "prov/text", "instructions": INVESTIGATE,
                    "tools": names, "end": END_SCHEMA}
        channel = define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"main": declared}},
            initial=lambda content: {}, advance=self._finish)
        names.append("alpha")
        declared["tools"] = []
        self.assertEqual(channel.execute["configurations"]["main"].tools,
                         ["beta"])

    async def test_omitted_configuration_inherits_registered_tools(self):
        names, _request = await self._investigation_tools({}, "alpha", "beta")
        self.assertEqual(names, ["alpha", "beta"])
        stored = self.server._bindings["flow"][4]["main"][0]
        self.assertIsNone(stored.tools)

    async def test_explicit_empty_disables_user_tools_and_keeps_system_tools(self):
        names, request = await self._investigation_tools(
            {"tools": []}, "alpha", "beta")
        self.assertEqual(names, [])
        specs = [spec["name"] for spec in request["payload"]["tools"]]
        self.assertEqual(specs, ["read_artifact", "end"])

    async def test_explicit_list_intersects_the_inheritable_face(self):
        names, _request = await self._investigation_tools(
            {"tools": ["beta"]}, "alpha", "beta")
        self.assertEqual(names, ["beta"])

    def test_unregistered_explicit_name_is_rejected_at_assembly(self):
        channel = self._workflow({"tools": ["beta", "missing"]})
        self.assertEqual(channel.execute["configurations"]["main"].tools,
                         ["beta", "missing"])
        with self.assertRaises(ServiceError) as raised:
            self._open_workflow(channel, "alpha", "beta")
        self.assertEqual(raised.exception.code, "invalid-channel")

    async def test_delegation_target_uses_the_same_three_states(self):
        inherited = await self._child_tools({}, "alpha", "beta")
        self.assertEqual(inherited, ["alpha", "beta"])
        await self.server.close()
        self.server = None
        disabled = await self._child_tools({"tools": []}, "alpha", "beta")
        self.assertEqual(disabled, [])
        await self.server.close()
        self.server = None
        chosen = await self._child_tools({"tools": ["beta"]}, "alpha", "beta")
        self.assertEqual(chosen, ["beta"])
        await self.server.close()
        self.server = None
        channel = self._delegating({"tools": ["beta", "missing"]})
        with self.assertRaises(ServiceError) as raised:
            self._open_workflow(channel, "alpha", "beta")
        self.assertEqual(raised.exception.code, "invalid-channel")

    async def test_interactive_target_inherits_the_channel_ceiling(self):
        # channel 允许 alpha/beta,注册面另有 gamma。省略继承上限;
        # 显式 [beta, gamma] 只留 beta,不因 gamma 已注册而拒绝。
        inherited = await self._interactive_child(None, ["alpha", "beta"])
        self.assertEqual(inherited, ["alpha", "beta"])
        await self.server.close()
        self.server = None
        narrowed = await self._interactive_child(
            ["beta", "gamma"], ["alpha", "beta"])
        self.assertEqual(narrowed, ["beta"])

    async def test_interactive_channel_omit_and_empty_stay_unchanged(self):
        omitted = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=None)
        self.assertEqual(omitted.tools, [])
        protocol = Script([text_result("done")])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[omitted], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=self._registered("alpha", "beta"))
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertNotIn("tools", protocol.requests[0]["payload"])
        with self.assertRaises(ServiceError) as raised:
            define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat.", tools=[])
        self.assertEqual(raised.exception.code, "invalid-channel")

    async def test_hash_stays_on_declared_names_when_the_face_changes(self):
        channel = self._workflow({})
        session, _protocol = self._open_workflow(channel, "alpha", "beta")
        inherited = session.view()["implementation"]["availableHash"]
        face = [tool.name for tool in self.server._bindings["flow"][4]["main"][3]]
        self.assertEqual(face, ["alpha", "beta"])
        described = implementation_descriptor(
            *self.server._bindings["flow"][:6])
        self.assertIsNone(described["configurations"]["main"]["tools"])
        await self.server.close()
        self.server = None

        session, _protocol = self._open_workflow(channel, "beta", "gamma", "alpha")
        self.assertEqual(session.view()["implementation"]["availableHash"],
                         inherited)
        grown = [tool.name
                 for tool in self.server._bindings["flow"][4]["main"][3]]
        self.assertEqual(grown, ["beta", "gamma", "alpha"])
        self.assertNotEqual(grown, face)
        binding = self.server._bindings["flow"]
        refreshed = _refreshed_binding(
            binding, _registry(self._registered("gamma")))
        self.assertEqual(refreshed[-1], inherited)
        self.assertEqual([tool.name for tool in refreshed[4]["main"][3]],
                         ["gamma"])

        await self.server.close()
        self.server = None
        explicit = self._workflow({"tools": ["beta"]})
        session, _protocol = self._open_workflow(explicit, "alpha", "beta")
        named = session.view()["implementation"]["availableHash"]
        self.assertNotEqual(named, inherited)
        disabled = self._workflow({"tools": []})
        # 省略与显式空名单是两种声明,哈希也不合并。
        empty_described = implementation_descriptor(
            disabled, None, None, [], {
                "main": (disabled.execute["configurations"]["main"],
                         PROVIDER["models"][0], PROVIDER, [])}, None)
        self.assertEqual(empty_described["configurations"]["main"]["tools"], [])
        self.assertNotEqual(implementation_hash(empty_described),
                            implementation_hash(described))

    async def test_hash_keeps_omitted_empty_and_named_apart(self):
        # 同一注册面:省略继承 alpha/beta,显式 [] 无用户工具,
        # 显式 [beta] 只声明 beta。三者是三种部署声明。
        channel = self._workflow({})
        session, _protocol = self._open_workflow(channel, "alpha", "beta")
        inherited = session.view()["implementation"]["availableHash"]
        await self.server.close()
        self.server = None
        disabled = self._workflow({"tools": []})
        session, _protocol = self._open_workflow(disabled, "alpha", "beta")
        empty = session.view()["implementation"]["availableHash"]
        await self.server.close()
        self.server = None
        named = self._workflow({"tools": ["beta"]})
        session, _protocol = self._open_workflow(named, "alpha", "beta")
        chosen = session.view()["implementation"]["availableHash"]
        self.assertNotEqual(inherited, empty)
        self.assertNotEqual(inherited, chosen)
        self.assertNotEqual(empty, chosen)

    async def test_inherited_hash_survives_registry_refresh(self):
        channel = self._workflow({})
        session, _protocol = self._open_workflow(channel, "alpha", "beta")
        inherited = session.view()["implementation"]["availableHash"]
        binding = self.server._bindings["flow"]
        self.assertEqual([tool.name for tool in binding[4]["main"][3]],
                         ["alpha", "beta"])
        added = _refreshed_binding(
            binding, _registry(self._registered("beta", "gamma")))
        dropped = _refreshed_binding(
            binding, _registry(self._registered("alpha")))
        # 刷新确实换了注册面,而继承声明仍是 None,哈希不动。
        self.assertEqual([tool.name for tool in added[4]["main"][3]],
                         ["beta", "gamma"])
        self.assertEqual([tool.name for tool in dropped[4]["main"][3]],
                         ["alpha"])
        self.assertEqual(added[-1], inherited)
        self.assertEqual(dropped[-1], inherited)
        self.assertIsNone(implementation_descriptor(*added[:6])
                          ["configurations"]["main"]["tools"])

    async def test_explicit_declarations_keep_their_hash_across_refresh(self):
        for declared, expected in (({"tools": []}, []),
                                   ({"tools": ["beta"]}, ["beta"])):
            channel = self._workflow(declared)
            session, _protocol = self._open_workflow(
                channel, "alpha", "beta")
            available = session.view()["implementation"]["availableHash"]
            refreshed = _refreshed_binding(
                self.server._bindings["flow"],
                _registry(self._registered("beta")))
            self.assertEqual(refreshed[-1], available)
            self.assertEqual([tool.name for tool in refreshed[4]["main"][3]],
                             expected)
            await self.server.close()
            self.server = None

    async def test_mcp_refresh_keeps_the_inherited_hash(self):
        mcp_server = McpServer()
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        _install_memory_transport(self, _memory_factory(self, mcp_server))
        await source.connect()
        _close_when_done(self, source)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[self._workflow({})],
            providers=[PROVIDER], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=Script([]), registered_tools=self._registered("alpha"),
            mcp_sources=[source])
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        inherited = session.view()["implementation"]["availableHash"]

        def face(binding):
            return [tool.name for tool in binding[4]["main"][3]]

        self.assertEqual(face(self.server._bindings["flow"]),
                         ["alpha", "mcp_greet"])
        del mcp_server.tools["greet"]
        mcp_server.tools["farewell"] = ("Say goodbye.", SCHEMA)
        diff = await self.server.refresh_mcp_tools(source)
        self.assertEqual(diff, {"added": ["mcp_farewell"],
                                "removed": ["mcp_greet"]})
        # 注册面换了,继承声明仍是 None:部署标识与恢复门都不移动。
        self.assertEqual(face(self.server._bindings["flow"]),
                         ["alpha", "mcp_farewell"])
        implementation = session.view()["implementation"]
        self.assertEqual(implementation["availableHash"], inherited)
        self.assertTrue(implementation["compatible"])

    def _delegating(self, target_fields):
        target = {"model": "prov/text", "instructions": CHILD, "end": END_SCHEMA}
        target.update(target_fields)
        return self._workflow({}, delegation={
            "maxGeneration": 2, "maxChildren": 2, "targets": {"helper": target}})

    async def _child_tools(self, target_fields, *names):
        parent = Lane([
            tool_result(("conversation_create", json.dumps(
                {"key": "c", "target": "helper", "material": "m"}))),
            tool_result(("end", '{"answer": "ok"}')),
        ])
        child = Lane([tool_result(("end", '{"answer": "ok"}'))])
        protocol = RouterProtocol({INVESTIGATE: parent, CHILD: child})
        channel = self._delegating(target_fields)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=self._registered(*names))
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "ok"}})
        child_request = next(request for request in protocol.requests
                             if CHILD in request["payload"]["messages"][0]["content"])
        return _user_tools(child_request)

    async def _interactive_child(self, target_tools, channel_tools):
        parent = Lane([
            tool_result(("conversation_create", json.dumps(
                {"key": "c", "target": "helper", "material": "m"}))),
            text_result("done"),
        ])
        child = Lane([tool_result(("end", '{"answer": "ok"}'))])
        protocol = RouterProtocol({"Chat.": parent, CHILD: child})
        target = {"model": "prov/text", "instructions": CHILD, "end": END_SCHEMA}
        if target_tools is not None:
            target["tools"] = target_tools
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=channel_tools,
            delegation={"maxGeneration": 2, "maxChildren": 2,
                        "targets": {"helper": target}})
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol,
            registered_tools=self._registered("alpha", "beta", "gamma"))
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        child_request = next(request for request in protocol.requests
                             if CHILD in request["payload"]["messages"][0]["content"])
        return _user_tools(child_request)


class Script:
    """Protocol double yielding one scripted result per request."""

    def __init__(self, results):
        self.requests = []
        self._results = list(results)

    def stream(self, request):
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        yield dict(self._results.pop(0))


def _registry(tools):
    from solaris_agent.core.tool.registry import build_registry
    return build_registry(tools)


if __name__ == "__main__":
    unittest.main()
