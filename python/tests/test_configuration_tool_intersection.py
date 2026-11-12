"""Public configuration tools follow the assembled effective user-tool face.

The declaration-time surface can only name the tools a declaration fixes. A
conversation that omitted `tools` inherits a face only assembly resolves,
and an explicit list is narrowed by the server registry and, for an
interactive channel, by its declared ceiling. `create_agent_server` therefore
freezes each adopted channel's surface again over those effective faces: the
`tools` option stays within the face, the host default becomes the face, and
a PUT outside it stays `invalid-configuration`. The host's declarations, their
defaults and the implementation hash keep the declared names.
"""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel, define_interactive_channel,
                           define_loop_channel, define_mcp_tools, define_tool,
                           define_workflow_channel)
from solaris_agent.server.implementation import (implementation_descriptor,
                                                 implementation_hash)

from .fakes import PRINCIPAL, PROVIDER, FakeProtocol
from .test_delegation import Lane, RouterProtocol, text_result, tool_result
from .test_mcp_tools import (ECHO_SCHEMA, McpServer, _broken_factory,
                             _close_when_done, _install_memory_transport,
                             _memory_factory)

END_SCHEMA = {"type": "object", "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
CHAT = "Chat briefly."
INVESTIGATE = "Investigate."
CHILD = "Help the child."
_SYSTEM = {"read_artifact", "end"}


def _tool(name):
    return define_tool(name=name, description=name,
                       parameters={"type": "object"},
                       execute=lambda _arguments: {})


def _user_tools(request):
    """Ordinary user-tool names on one frozen request, in face order."""
    return [spec["name"] for spec in request["payload"].get("tools", [])
            if spec["name"] not in _SYSTEM
            and not spec["name"].startswith("conversation_")]


def _option_tools(view, selector):
    return view["options"]["conversations"][selector]["tools"]


def _value_tools(view, selector):
    return view["values"]["conversations"][selector]["tools"]


class ConfigurationToolIntersectionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-config-tools-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.mcp_server = McpServer()
        self.source = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _open(self, channels, *names, protocol=None):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=list(channels),
            providers=[PROVIDER], protocol=protocol,
            registered_tools=[_tool(name) for name in names],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    def _create(self, channel):
        return self.server.create_session(
            channel=channel, session_id=str(uuid4()), principal=PRINCIPAL)

    def _face(self, channel, selector):
        """The effective user-tool names one assembled binding holds."""
        binding = self.server._bindings[channel]
        if selector == "main" and binding[0].kind == "interactive":
            face = binding[3]
        elif selector.startswith("delegate:"):
            face = binding[5]["targets"][selector.split(":", 1)[1]][3]
        else:
            face = binding[4][selector][3]
        return [tool.name for tool in face]

    def _chat(self, tools, target, configuration):
        return define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=tools,
            delegation={"maxGeneration": 2, "maxChildren": 2,
                        "targets": {"helper": target}},
            configuration=configuration)

    def _flow(self, configuration, tools=None):
        declared = {"model": "prov/text", "instructions": INVESTIGATE,
                    "end": END_SCHEMA}
        if tools is not None:
            declared["tools"] = tools
        return define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {"main": declared}},
            initial=lambda content=None: {"stage": 0},
            advance=lambda checkpoint, ctx: ctx.finish("done"),
            configuration=configuration)

    @staticmethod
    def _target(tools=None):
        target = {"model": "prov/text", "instructions": CHILD,
                  "end": END_SCHEMA}
        if tools is not None:
            target["tools"] = tools
        return target

    async def test_omitted_target_tools_opens_the_inherited_face(self):
        channel = self._chat(["alpha", "beta"], self._target(), {
            "conversations": {
                "delegate:helper": {"tools": ["alpha", "beta"]},
            }})
        parent = Lane([
            tool_result(("conversation_create", json.dumps(
                {"key": "c", "target": "helper", "material": "m"}))),
            text_result("done"),
        ])
        child = Lane([tool_result(("end", '{"answer": "ok"}'))])
        protocol = RouterProtocol({CHAT: parent, CHILD: child})
        self._open([channel], "alpha", "beta", protocol=protocol)
        session = self._create("chat")
        view = session.configuration()
        self.assertEqual(_option_tools(view, "delegate:helper"),
                         ["alpha", "beta"])
        self.assertEqual(_value_tools(view, "delegate:helper"),
                         ["alpha", "beta"])
        self.assertEqual(self._face("chat", "delegate:helper"),
                         ["alpha", "beta"])

        chosen = session.configure(
            {"conversations": {"delegate:helper": {"tools": ["beta"]}}},
            branch_id=view["branchId"])
        self.assertEqual(chosen["options"], view["options"])
        self.assertEqual(_value_tools(chosen, "delegate:helper"), ["beta"])
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(
            session._journal.records["input:r1"]["selection"]["conversations"]
            ["delegate:helper"]["tools"], ["beta"])
        child_request = next(
            item for item in protocol.requests
            if CHILD in item["payload"]["messages"][0]["content"])
        self.assertEqual(_user_tools(child_request), ["beta"])

    async def test_target_declaration_is_narrowed_to_the_channel_ceiling(self):
        # target 声明 beta/gamma,channel 上限 alpha/beta:有效面只有 beta。
        channel = self._chat(["alpha", "beta"], self._target(["beta", "gamma"]),
                             {"conversations": {
                                 "delegate:helper": {"tools": ["beta", "gamma"]},
                             }})
        parent = Lane([
            tool_result(("conversation_create", json.dumps(
                {"key": "c", "target": "helper", "material": "m"}))),
            text_result("done"),
        ])
        child = Lane([tool_result(("end", '{"answer": "ok"}'))])
        protocol = RouterProtocol({CHAT: parent, CHILD: child})
        self._open([channel], "alpha", "beta", "gamma", protocol=protocol)
        session = self._create("chat")
        view = session.configuration()
        self.assertEqual(_option_tools(view, "delegate:helper"), ["beta"])
        self.assertEqual(_value_tools(view, "delegate:helper"), ["beta"])
        self.assertEqual(self._face("chat", "delegate:helper"), ["beta"])
        branch_id = view["branchId"]
        accepted = session.configure(
            {"conversations": {"delegate:helper": {"tools": ["beta"]}}},
            branch_id=branch_id)
        self.assertEqual(_value_tools(accepted, "delegate:helper"), ["beta"])
        for rejected in (["gamma"], ["alpha"]):
            with self.subTest(rejected=rejected):
                with self.assertRaises(ServiceError) as raised:
                    session.configure(
                        {"conversations": {
                            "delegate:helper": {"tools": rejected}}},
                        branch_id=branch_id)
                self.assertEqual(
                    (raised.exception.code, raised.exception.status),
                    ("invalid-configuration", 400))
        # 省略选择时固定的是有效面,不是声明的 gamma。
        fresh = self._create("chat")
        submission = await fresh.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(
            fresh._journal.records["input:r1"]["selection"]["conversations"]
            ["delegate:helper"]["tools"], ["beta"])
        child_request = next(
            item for item in protocol.requests
            if CHILD in item["payload"]["messages"][0]["content"])
        self.assertEqual(_user_tools(child_request), ["beta"])

    def test_workflow_configuration_omitting_tools_opens_the_registry(self):
        channel = self._flow({"conversations": {
            "main": {"tools": ["alpha", "beta"]}}})
        self._open([channel], "alpha", "beta")
        session = self._create("flow")
        view = session.configuration()
        self.assertEqual(_option_tools(view, "main"), ["alpha", "beta"])
        self.assertEqual(_value_tools(view, "main"), ["alpha", "beta"])
        self.assertEqual(self._face("flow", "main"), ["alpha", "beta"])
        chosen = session.configure(
            {"conversations": {"main": {"tools": ["beta"]}}},
            branch_id=view["branchId"])
        self.assertEqual(_value_tools(chosen, "main"), ["beta"])

    def test_loop_configuration_opens_the_effective_face(self):
        channel = define_loop_channel(
            name="tick", version="1", interval_ms=1000,
            execute={"configurations": {"main": {
                "model": "prov/text", "instructions": INVESTIGATE,
                "end": END_SCHEMA}}},
            initial=lambda content=None: {"stage": 0},
            advance=lambda checkpoint, ctx: ctx.finish("done"),
            configuration={"conversations": {
                "main": {"tools": ["alpha", "beta"]}}})
        self._open([channel], "alpha", "beta")
        session = self._create("tick")
        view = session.configuration()
        self.assertEqual(_option_tools(view, "main"), ["alpha", "beta"])
        self.assertEqual(_value_tools(view, "main"), ["alpha", "beta"])
        self.assertEqual(self._face("tick", "main"), ["alpha", "beta"])
        chosen = session.configure(
            {"conversations": {"main": {"tools": ["beta"]}}})
        self.assertEqual(_value_tools(chosen, "main"), ["beta"])

    def test_generation_keeps_no_tool_selector(self):
        with self.assertRaises(ServiceError) as raised:
            define_generation_channel(
                name="gen", version="1", model="prov/text", instructions="A.",
                configuration={"conversations": {
                    "generate": {"tools": ["alpha"]}}})
        self.assertEqual(raised.exception.code, "invalid-configuration")
        channel = define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="A.",
            configuration={"conversations": {
                "generate": {"model": ["prov/text"]}}})
        self._open([channel], "alpha")
        view = self._create("gen").configuration()
        self.assertEqual(view["options"]["conversations"]["generate"],
                         {"model": ["prov/text"]})
        self.assertEqual(view["values"]["conversations"]["generate"],
                         {"model": "prov/text"})

    def test_explicit_empty_opens_no_user_tools(self):
        channel = self._flow({"conversations": {"main": {"tools": []}}},
                             tools=[])
        self._open([channel], "alpha", "beta")
        session = self._create("flow")
        view = session.configuration()
        self.assertEqual(_option_tools(view, "main"), [])
        self.assertEqual(_value_tools(view, "main"), [])
        self.assertEqual(self._face("flow", "main"), [])
        path = self.data_dir / "flow" / (session.session_id + ".jsonl")
        before = path.read_bytes()
        with self.assertRaises(ServiceError) as raised:
            session.configure(
                {"conversations": {"main": {"tools": ["alpha"]}}},
                branch_id=view["branchId"])
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("invalid-configuration", 400))
        self.assertEqual(path.read_bytes(), before)

    def test_public_options_and_put_follow_the_binding_faces(self):
        channel = self._chat(["alpha", "beta"], self._target(["beta", "gamma"]),
                             {"conversations": {
                                 "main": {"tools": ["alpha"]},
                                 "delegate:helper": {"tools": ["beta", "gamma"]},
                             }})
        self._open([channel], "alpha", "beta", "gamma")
        session = self._create("chat")
        view = session.configuration()
        for selector in ("main", "delegate:helper"):
            face = self._face("chat", selector)
            options = _option_tools(view, selector)
            self.assertTrue(set(options) <= set(face))
            self.assertEqual(_value_tools(view, selector), face)
            for name in options:
                chosen = session.configure(
                    {"conversations": {selector: {"tools": [name]}}},
                    branch_id=view["branchId"])
                self.assertEqual(_value_tools(chosen, selector), [name])
            for name in set(face) - set(options):
                with self.subTest(selector=selector, closed=name):
                    with self.assertRaises(ServiceError) as raised:
                        session.configure(
                            {"conversations": {selector: {"tools": [name]}}},
                            branch_id=view["branchId"])
                    self.assertEqual(raised.exception.code,
                                     "invalid-configuration")
        # main 的宿主默认仍是 channel 上限,而配置声明只开放 alpha。
        self.assertEqual(_option_tools(view, "main"), ["alpha"])
        self.assertEqual(_value_tools(view, "main"), ["alpha", "beta"])

    async def test_public_surface_does_not_move_the_implementation_hash(self):
        surface = {"conversations": {
            "delegate:helper": {"tools": ["alpha", "beta"]}}}
        target = self._target()
        self._open([self._chat(["alpha", "beta"], target, surface)],
                   "alpha", "beta")
        opened = self._create("chat")
        with_surface = opened.view()["implementation"]["availableHash"]
        await self.server.close()
        self.server = None
        self._open([self._chat(["alpha", "beta"], target, None)],
                   "alpha", "beta")
        plain = self._create("chat")
        self.assertEqual(plain.view()["implementation"]["availableHash"],
                         with_surface)
        # 公开面不是部署标识的一部分:同一装配流程算出同一哈希。
        binding = self.server._bindings["chat"]
        self.assertEqual(binding[6],
                         implementation_hash(
                             implementation_descriptor(*binding[:6])))

    def test_assembly_uses_the_frozen_declaration(self):
        surface = {"conversations": {
            "delegate:helper": {"tools": ["alpha", "beta"]}}}
        channel = self._chat(["alpha", "beta"], self._target(), surface)
        declared = channel.configuration
        # 声明期看不到继承面:该选择器只有装配后才出现 tools 选项。
        self.assertEqual(declared["options"], {})
        self.assertEqual(declared["values"], {})
        self.assertIsNot(channel.configuration_declaration, surface)
        surface["conversations"]["delegate:helper"]["tools"] = []
        self._open([channel], "alpha", "beta")
        view = self._create("chat").configuration()
        self.assertEqual(_option_tools(view, "delegate:helper"),
                         ["alpha", "beta"])
        self.assertEqual(channel.configuration, declared)

    async def _open_mcp(self, channels):
        """Assemble one server over the in-process MCP source."""
        self.mcp_server.tools["farewell"] = ("Say goodbye.", ECHO_SCHEMA)
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        _install_memory_transport(self, _memory_factory(self, self.mcp_server))
        await source.connect()
        _close_when_done(self, source)
        self.source = source
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=list(channels),
            providers=[PROVIDER], protocol=FakeProtocol(),
            mcp_sources=[source],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server

    async def _refresh(self, remove=(), add=()):
        for name in remove:
            del self.mcp_server.tools[name]
        for name in add:
            self.mcp_server.tools[name] = ("Do it.", ECHO_SCHEMA)
        return await self.server.refresh_mcp_tools(self.source)

    def _surface(self):
        """One assembly over both a workflow and an interactive channel."""
        declared = {"conversations": {"main": {"tools": ["mcp_greet",
                                                        "mcp_farewell"]}}}
        return [self._flow(declared),
                self._chat(["mcp_greet", "mcp_farewell"], self._target(),
                           declared)]

    async def test_refresh_rebuilds_only_the_surface_of_new_sessions(self):
        await self._open_mcp(self._surface())
        old_flow = self._create("flow")
        old_chat = self._create("chat")
        before = old_flow.configuration()
        chat_before = old_chat.configuration()
        self.assertEqual(_option_tools(before, "main"),
                         ["mcp_greet", "mcp_farewell"])
        self.assertEqual(_value_tools(before, "main"),
                         ["mcp_greet", "mcp_farewell"])

        diff = await self._refresh(remove=["farewell"], add=["notify"])
        self.assertEqual(diff, {"added": ["mcp_notify"],
                                "removed": ["mcp_farewell"]})
        # 新 session 按刷新后的面重建:默认就是当前注册面,选项只留仍在
        # 面内且宿主声明过的名字。
        after = self._create("flow").configuration()
        self.assertEqual(_value_tools(after, "main"),
                         ["mcp_greet", "mcp_notify"])
        self.assertEqual(_option_tools(after, "main"), ["mcp_greet"])
        self.assertEqual(self._face("flow", "main"),
                         ["mcp_greet", "mcp_notify"])
        # interactive 的 main 以 channel 声明为上界,刷掉的 farewell 退出。
        chat_after = self._create("chat").configuration()
        self.assertEqual(_value_tools(chat_after, "main"), ["mcp_greet"])
        self.assertEqual(_option_tools(chat_after, "main"), ["mcp_greet"])
        self.assertEqual(self._face("chat", "main"), ["mcp_greet"])
        # 已有 session 保持创建时的快照,不随刷新追溯。
        self.assertEqual(old_flow.configuration(), before)
        self.assertEqual(old_chat.configuration(), chat_before)

    async def test_failed_refresh_keeps_the_committed_surface(self):
        await self._open_mcp(self._surface())
        await self._refresh(remove=["farewell"], add=["notify"])
        committed = self._create("flow").configuration()
        self.assertEqual(_value_tools(committed, "main"),
                         ["mcp_greet", "mcp_notify"])
        face = self._face("flow", "main")
        _install_memory_transport(self, _broken_factory(None))
        with self.assertRaises(ServiceError) as raised:
            await self.server.refresh_mcp_tools(self.source)
        self.assertEqual(raised.exception.code, "invalid-channel")
        self.assertEqual(self._face("flow", "main"), face)
        unchanged = self._create("flow").configuration()
        self.assertEqual(unchanged["options"], committed["options"])
        self.assertEqual(unchanged["values"], committed["values"])

    async def test_put_follows_the_refreshed_face(self):
        await self._open_mcp(self._surface())
        await self._refresh(remove=["farewell"], add=["notify"])
        session = self._create("flow")
        view = session.configuration()
        branch_id = view["branchId"]
        self.assertEqual(_value_tools(view, "main"),
                         ["mcp_greet", "mcp_notify"])
        chosen = session.configure(
            {"conversations": {"main": {"tools": ["mcp_greet"]}}},
            branch_id=branch_id)
        self.assertEqual(_value_tools(chosen, "main"), ["mcp_greet"])
        for closed in ("mcp_farewell", "mcp_notify"):
            with self.subTest(closed=closed):
                with self.assertRaises(ServiceError) as raised:
                    session.configure(
                        {"conversations": {"main": {"tools": [closed]}}},
                        branch_id=branch_id)
                self.assertEqual(
                    (raised.exception.code, raised.exception.status),
                    ("invalid-configuration", 400))
        # 默认面在接纳时固定:输入选中当前面并冻结。
        fresh = self._create("flow")
        submission = await fresh.submit(request_id="r1", content="{}")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": "done"})
        self.assertEqual(
            fresh._journal.records["input:r1"]["selection"]["conversations"]
            ["main"]["tools"], ["mcp_greet", "mcp_notify"])


if __name__ == "__main__":
    unittest.main()
