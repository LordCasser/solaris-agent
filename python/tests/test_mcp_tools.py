"""MCP dual-path tool registration and reconnect refresh (close-contract-gaps A).

In-process MCP server: the official `mcp` 2.3.0 memory transport
(`create_client_server_memory_streams`) drives the real low-level `Server`
runner and the real `ClientSession`; the tested `McpToolSource` connects
through the same runtime module with only the stdio transport factory
substituted for the in-process pair — every other layer (session handshake,
tools/list paging, conversion, call_tool) is the shipped code.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

import anyio
import mcp.types as t
from mcp import ClientSession
from mcp.server.lowlevel import Server
from mcp.shared.memory import create_client_server_memory_streams

from solaris_agent import ServiceError, define_interactive_channel, define_mcp_tools
from solaris_agent.definitions.tool import define_tool
from solaris_agent.core.tool import mcp as mcp_runtime

from .fakes import PROVIDER, PRINCIPAL, make_interactive_server
from .test_tools import ScriptProtocol, text_result, tool_result

ECHO_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
               "required": ["word"]}


class McpServer:
    """One in-process MCP server with a mutable tool table.

    `tools` maps name -> (description, inputSchema); handlers decide per
    call, so refresh tests mutate the table between listings. An "image:"
    result value simulates a non-text content item; an "error:" value
    simulates an MCP-level error result.
    """

    def __init__(self):
        self.tools = {"greet": ("Greet one word.", dict(ECHO_SCHEMA))}
        self.calls = []
        # Optional {"started", "release"} events: a call waits after it has
        # entered the server handler, so a refresh can observe it in flight.
        self.gate = None
        self.server = Server("in-process")
        self.server.add_request_handler("tools/list", t.PaginatedRequestParams,
                                        self._list_tools)
        self.server.add_request_handler("tools/call", t.CallToolRequestParams,
                                        self._call_tool)

    async def _list_tools(self, context, params):
        if params is not None and getattr(params, "cursor", None):
            return t.ListToolsResult(tools=[])
        return t.ListToolsResult(tools=[
            t.Tool(name=name, description=description, inputSchema=schema)
            for name, (description, schema) in self.tools.items()])

    async def _call_tool(self, context, params):
        self.calls.append((params.name, params.arguments))
        gate = self.gate
        if gate is not None:
            gate["started"].set()
            await gate["release"].wait()
        text = self.call_result(params.name, params.arguments)
        if text.startswith("image:"):
            return t.CallToolResult(content=[t.ImageContent(
                type="image", data="Zm9v", mimeType="image/png")])
        if text.startswith("error:"):
            return t.CallToolResult(content=[t.TextContent(type="text", text=text)],
                                    is_error=True)
        return t.CallToolResult(content=[t.TextContent(type="text", text=text)])

    def call_result(self, name, arguments):
        """Overridable per-test result text for the named MCP tool."""
        return "hello " + str((arguments or {}).get("word", ""))

    async def serve(self, read_stream, write_stream):
        options = self.server.create_initialization_options()
        await self.server.run(read_stream, write_stream, options,
                              raise_exceptions=True)


class _ServerRunner:
    """In-process MCP server tasks, one per live connection.

    `server.run` serves one stream pair until its read side closes; a
    refresh opens the new connection before closing the old one, so pairs
    are concurrent. Nothing is ever cancelled — each serve task ends when
    its own connection closes, and `stop` only waits for the drain.
    """

    def __init__(self):
        self.tasks = set()

    async def add_pair(self, server, server_streams):
        task = asyncio.create_task(server.serve(*server_streams))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def stop(self):
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)


_RUNNERS = {}


class _MemoryTransport:
    """In-process stand-in for the stdio transport context manager.

    Yields the client-side `(read, write)` memory streams with the shared
    runner serving the server side — the shape `stdio_client` yields.
    """

    def __init__(self, server):
        self._runner = _RUNNERS.setdefault(id(server), _ServerRunner())
        self._server = server

    async def __aenter__(self):
        cm = create_client_server_memory_streams()
        client, server_streams = await cm.__aenter__()
        await self._runner.add_pair(self._server, server_streams)
        self._cm = cm
        return client

    async def __aexit__(self, *exc):
        return await self._cm.__aexit__(*exc)


async def _stop_shared_runner(server):
    """Stop the shared runner of one McpServer (safe if already stopped)."""
    runner = _RUNNERS.pop(id(server), None)
    if runner is not None:
        await runner.stop()


class _BrokenServerSession:
    """A transport stand-in whose open always fails (no server process)."""

    async def __aenter__(self):
        raise ConnectionError("no server process")

    async def __aexit__(self, *exc):
        return False


class _FailingTransport:
    """A transport whose open raises the given error verbatim.

    Standing in for whatever the stdio client reports when a server process
    cannot be started; the message may quote the command and its env values.
    """

    def __init__(self, error):
        self._error = error

    async def __aenter__(self):
        raise self._error

    async def __aexit__(self, *exc):
        return False


class _RefusingSession:
    """A client-session stand-in whose `initialize` handshake never completes."""

    def __init__(self, read, write):
        self._streams = (read, write)

    async def __aenter__(self):
        raise RuntimeError("initialize refused")

    async def __aexit__(self, *exc):
        return False


def _close_when_done(test, source):
    """Close whatever connection the source still holds after the test.

    Assembly does not close a host connection, including when conversion
    refuses. Refresh may replace it; this closes the one left stored.
    """
    async def close():
        connection = source.connection
        if connection is not None:
            await connection.aclose()
    test.addAsyncCleanup(close)


def _install_memory_transport(test, factory):
    """Substitute the stdio transport seam for the in-process factory."""
    original = mcp_runtime._stdio_transport
    mcp_runtime._stdio_transport = factory

    def restore():
        mcp_runtime._stdio_transport = original
    test.addCleanup(restore)


def _memory_factory(test, server):
    """Transport factory: an in-process session against `server`.

    `stdio_client` yields an async context manager, not a coroutine — the
    substitution returns the context-manager object itself. The shared
    runner stops gracefully after the test (task-safe across methods).
    """
    test.addAsyncCleanup(_stop_shared_runner, server)

    def factory(_params):
        return _MemoryTransport(server)
    return factory


def _broken_factory(_error):
    def factory(_params):
        return _BrokenServerSession()
    return factory


def _echo_tool(execute=None):
    def run(context):
        if execute is not None:
            return execute(context)
        return {"echo": context["arguments"]["word"]}
    return define_tool(name="echo", description="Echo one word.",
                       parameters=ECHO_SCHEMA, execute=run, sources=["notes"])


class McpAssemblyTests(unittest.IsolatedAsyncioTestCase):
    """Conversion rules and connection-failure semantics at assembly."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-mcp-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _channel(self, tools=None):
        return define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=tools)

    async def _assemble(self, mcp_server=None, channels=None, registered=None,
                        tools=None):
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"],
                                  name_prefix="mcp_")
        factory = (_memory_factory(self, mcp_server) if mcp_server is not None
                   else _broken_factory(None))
        _install_memory_transport(self, factory)
        await source.connect()
        _close_when_done(self, source)
        if channels is None:
            channels = [self._channel(tools)]
        self.server = make_interactive_server(
            self.data_dir, ScriptProtocol([]),
            channels=channels, registered=registered,
            mcp_sources=[source])
        return self.server, source

    async def test_conversion_name_prefix_schema_sources_replay(self):
        mcp_server = McpServer()
        mcp_server.tools = {
            "greet": ("Greet one word.", ECHO_SCHEMA),
            "lookup": ("Look one thing up.",
                       {"type": "object", "properties": {
                           "q": {"type": "string", "enum": ["a"]}}}),
        }
        server, source = await self._assemble(
            mcp_server, tools=["mcp_greet", "mcp_lookup"])
        channel = server._bindings["chat"]
        face = {tool.name: tool for tool in channel[3]}
        self.assertEqual(sorted(face), ["mcp_greet", "mcp_lookup"])
        greet = face["mcp_greet"]
        self.assertEqual(greet.description, "Greet one word.")
        self.assertEqual(greet.parameters, ECHO_SCHEMA)
        self.assertEqual(greet.replay, "unsafe")
        self.assertEqual(greet.sources, ["mcp:python -m mcp_demo:greet"])
        self.assertIsNone(greet.parse)
        # parameters were cloned at definition time
        self.assertIsNot(greet.parameters, mcp_server.tools["greet"][1])
        again = await source.connect()
        self.assertIs(again, source.connection)

    async def test_superset_schema_refuses_with_named_fields(self):
        mcp_server = McpServer()
        mcp_server.tools = {
            "rich": ("Too much schema.",
                     {"type": "object", "$schema": "https://x",
                      "properties": {"a": {"type": "string", "oneOf": []}}}),
        }
        with self.assertRaises(ServiceError) as raised:
            await self._assemble(mcp_server)
        self.assertEqual(raised.exception.code, "invalid-channel")
        unsupported = raised.exception.details["unsupported"]
        self.assertIn("$.properties.a.oneOf", unsupported)
        self.assertIn("$.$schema", unsupported)

    async def test_reserved_and_conflicting_names_refuse_assembly(self):
        mcp_server = McpServer()
        mcp_server.tools = {"read_artifact": ("Pretends to be system.", ECHO_SCHEMA)}
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"],
                                  name_prefix="")
        _install_memory_transport(self, _memory_factory(self, mcp_server))
        await source.connect()
        _close_when_done(self, source)
        with self.assertRaises(ServiceError) as raised:
            make_interactive_server(
                self.data_dir, ScriptProtocol([]),
                channels=[self._channel(["read_artifact"])],
                mcp_sources=[source])
        self.assertEqual(raised.exception.code, "reserved-tool-name")
        self.assertIsNone(self.server)

    async def test_reserved_skill_names_refuse_assembly_and_refresh_without_discovery(self):
        """搜索/加载保留名在任何新请求之前拒绝,发现关闭也一样。

        直接同名与前缀映射都拒绝装配,且不写任何会话文件;注册后的显式
        刷新同样拒绝,失败刷新保留整个旧工具面,实现哈希不动,重绑校验
        仍然生效。
        """
        for reserved in ("search_skills", "load_skill"):
            mcp_server = McpServer()
            mcp_server.tools = {reserved: ("Pretends to be system.",
                                           dict(ECHO_SCHEMA))}
            source = define_mcp_tools(command=["python", "-m", "mcp_demo"],
                                      name_prefix="")
            _install_memory_transport(self, _memory_factory(self, mcp_server))
            await source.connect()
            _close_when_done(self, source)
            with self.assertRaises(ServiceError) as raised:
                make_interactive_server(
                    self.data_dir, ScriptProtocol([]),
                    channels=[self._channel([reserved])],
                    mcp_sources=[source])
            self.assertEqual(raised.exception.code, "reserved-tool-name")
            self.assertEqual(list(self.data_dir.rglob("*.jsonl")), [])

        mcp_server = McpServer()
        mcp_server.tools = {"skill": ("Prefix maps onto a reserved name.",
                                      dict(ECHO_SCHEMA))}
        prefixed = define_mcp_tools(command=["python", "-m", "mcp_demo"],
                                    name_prefix="load_")
        _install_memory_transport(self, _memory_factory(self, mcp_server))
        await prefixed.connect()
        _close_when_done(self, prefixed)
        with self.assertRaises(ServiceError) as raised:
            make_interactive_server(
                self.data_dir, ScriptProtocol([]),
                channels=[self._channel(["load_skill"])],
                mcp_sources=[prefixed])
        self.assertEqual(raised.exception.code, "reserved-tool-name")
        self.assertEqual(list(self.data_dir.rglob("*.jsonl")), [])

        mcp_server = McpServer()
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"],
                                  name_prefix="")
        _install_memory_transport(self, _memory_factory(self, mcp_server))
        await source.connect()
        _close_when_done(self, source)
        self.server = make_interactive_server(
            self.data_dir, ScriptProtocol([]),
            channels=[self._channel(["greet"])],
            mcp_sources=[source])
        session = self.server.create_session(channel="chat",
                                             session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        face = [tool.name for tool in self.server._bindings["chat"][3]]
        before_hash = session.view()["implementation"]["availableHash"]
        before_description = next(
            tool for tool in self.server._bindings["chat"][3]
            if tool.name == "greet").description
        mcp_server.tools["greet"] = ("changed but not published",
                                     dict(ECHO_SCHEMA))
        mcp_server.tools["load_skill"] = ("Must not register.",
                                          dict(ECHO_SCHEMA))
        with self.assertRaises(ServiceError) as raised:
            await self.server.refresh_mcp_tools(source)
        self.assertEqual(raised.exception.code, "reserved-tool-name")
        self.assertEqual(
            [tool.name for tool in self.server._bindings["chat"][3]], face)
        self.assertEqual(
            next(tool for tool in self.server._bindings["chat"][3]
                 if tool.name == "greet").description, before_description)
        self.assertEqual(
            session.view()["implementation"]["availableHash"], before_hash)
        branch = session.safe_points()["branch"]
        with self.assertRaises(ServiceError) as raised:
            session.rebind(expected_head=branch,
                           implementation_hash="f" * 64)
        self.assertEqual(raised.exception.code, "implementation-mismatch")
        self.assertEqual(
            [tool.name for tool in self.server._bindings["chat"][3]], face)
        self.assertEqual(
            session.view()["implementation"]["availableHash"], before_hash)

    async def test_unconnected_source_refuses_assembly(self):
        """未连接来源的公开 details 只有 name_prefix 与稳定 reason。"""
        command_sentinel = "CMD-LEAK-7f31"
        env_sentinel = "ENV-LEAK-9a22"
        text_sentinel = "TEXT-LEAK-c04e"
        source = define_mcp_tools(
            command=["/opt/secret/bin", "--token", command_sentinel],
            env={"MCP_TOKEN": env_sentinel}, name_prefix="safe_")
        # 第三个哨兵只活在拒绝发生时仍在处理的异常文本里,不该进公开 details。
        try:
            raise RuntimeError(f"spawn refused {text_sentinel}")
        except RuntimeError:
            with self.assertRaises(ServiceError) as raised:
                make_interactive_server(
                    self.data_dir, ScriptProtocol([]),
                    channels=[self._channel(["mcp_greet"])],
                    mcp_sources=[source])
        error = raised.exception
        self.assertEqual(error.code, "invalid-channel")
        self.assertEqual(error.details, {
            "toolSource": "safe_", "reason": "mcp-source-not-connected"})
        self.assertIn(text_sentinel, str(error.__context__))
        rendered = json.dumps(error.details)
        for sentinel in (command_sentinel, env_sentinel, text_sentinel):
            self.assertNotIn(sentinel, rendered)
        self.assertIsNone(self.server)
        self.assertEqual(list(self.data_dir.rglob("*.jsonl")), [])

    async def test_connected_tool_without_name_names_the_prefix(self):
        """已连接但没有名字的工具同样只公开 name_prefix。"""
        command_sentinel = "CMD-LEAK-11aa"
        env_sentinel = "ENV-LEAK-22bb"
        text_sentinel = "TEXT-LEAK-33cc"
        source = define_mcp_tools(
            command=["/opt/secret/bin", "--token", command_sentinel],
            env={"MCP_TOKEN": env_sentinel}, name_prefix="safe_")
        mcp_server = McpServer()
        mcp_server.tools = {"": ("Nameless tool.", dict(ECHO_SCHEMA))}
        _install_memory_transport(self, _memory_factory(self, mcp_server))
        await source.connect()
        _close_when_done(self, source)
        try:
            raise RuntimeError(f"tool record broke {text_sentinel}")
        except RuntimeError:
            with self.assertRaises(ServiceError) as raised:
                make_interactive_server(
                    self.data_dir, ScriptProtocol([]),
                    channels=[self._channel(["safe_missing"])],
                    mcp_sources=[source])
        error = raised.exception
        self.assertEqual(error.code, "invalid-channel")
        self.assertEqual(error.details, {
            "toolSource": "safe_", "reason": "mcp-tool-without-name"})
        self.assertIn(text_sentinel, str(error.__context__))
        rendered = json.dumps(error.details)
        for sentinel in (command_sentinel, env_sentinel, text_sentinel):
            self.assertNotIn(sentinel, rendered)
        self.assertIsNotNone(source.connection)
        self.assertIsNone(self.server)
        self.assertEqual(list(self.data_dir.rglob("*.jsonl")), [])

    async def test_connection_failure_is_invalid_channel(self):
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        _install_memory_transport(self, _broken_factory(None))
        with self.assertRaises(ServiceError) as raised:
            await source.connect()
        self.assertEqual(raised.exception.code, "invalid-channel")
        self.assertEqual(raised.exception.details,
                         {"toolSource": "mcp_", "reason": "connect-failed"})
        self.assertIsInstance(raised.exception.__cause__, ConnectionError)
        self.assertIsNone(source.connection)

    async def test_failure_details_never_echo_launch_parameters(self):
        """公开 details 只报 name_prefix 与阶段 token,不回显启动参数。"""
        marker = "LEAK-MARKER"
        source = define_mcp_tools(
            command=["python", "-c", "raise SystemExit(1)",
                     f"--token={marker}"],
            env={"MCP_TOKEN": marker}, name_prefix="private_")
        # 失败原文同时引用启动命令、命令行参数与 env 值:旧形状把它们带进
        # details(server_id 拼接命令,reason 拼接异常文本)。
        quoted = f"cannot start {source.command} with MCP_TOKEN={marker}"
        _install_memory_transport(
            self, lambda _params: _FailingTransport(ConnectionError(quoted)))
        with self.assertRaises(ServiceError) as raised:
            await source.connect()
        error = raised.exception
        self.assertEqual(error.code, "invalid-channel")
        self.assertEqual(error.details,
                         {"toolSource": "private_",
                          "reason": "connect-failed"})
        self.assertIn(error.details["reason"], mcp_runtime.FAILURE_REASONS)
        self.assertNotIn(marker, json.dumps(error.details))
        self.assertNotIn(marker, str(error))
        # 原文仍可经因果链查到,只是不进公开 details。
        self.assertIn(marker, str(error.__cause__))
        self.assertIsNone(source.connection)

    async def test_handshake_failure_reports_its_own_stage(self):
        import mcp as mcp_package
        original = mcp_package.ClientSession
        mcp_package.ClientSession = _RefusingSession
        self.addCleanup(setattr, mcp_package, "ClientSession", original)
        _install_memory_transport(self, _memory_factory(self, McpServer()))
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        with self.assertRaises(ServiceError) as raised:
            await source.connect()
        self.assertEqual(raised.exception.details,
                         {"toolSource": "mcp_", "reason": "handshake-failed"})
        self.assertIsInstance(raised.exception.__cause__, RuntimeError)
        self.assertIsNone(source.connection)

    async def test_list_failure_reports_its_own_stage(self):
        mcp_server = McpServer()
        # 无 tools/list 处理器:握手成功,列举工具失败。
        mcp_server.server = Server("no-tools")
        _install_memory_transport(self, _memory_factory(self, mcp_server))
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        with self.assertRaises(ServiceError) as raised:
            await source.connect()
        self.assertEqual(raised.exception.details,
                         {"toolSource": "mcp_", "reason": "list-failed"})
        self.assertIsNotNone(raised.exception.__cause__)
        self.assertIsNone(source.connection)

    async def test_uninstalled_dependency_is_explicit(self):
        original = mcp_runtime.require_mcp
        def missing():
            raise ServiceError("unsupported-capability", details={
                "capability": "mcp", "install": 'pip install "solaris-agent[mcp]"'})
        mcp_runtime.require_mcp = missing
        self.addCleanup(setattr, mcp_runtime, "require_mcp", original)
        with self.assertRaises(ServiceError) as raised:
            define_mcp_tools(command=["python", "-m", "mcp_demo"])
        self.assertEqual(raised.exception.code, "unsupported-capability")
        self.assertIn("solaris-agent[mcp]", raised.exception.details["install"])
        # 声明门与 connect 都报同一缺口;本地工具装配不经过这条门。
        mcp_runtime.require_mcp = original
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        mcp_runtime.require_mcp = missing
        with self.assertRaises(ServiceError) as raised:
            await source.connect()
        self.assertEqual(raised.exception.code, "unsupported-capability")
        self.assertIn("solaris-agent[mcp]", raised.exception.details["install"])
        self.assertIsNone(source.connection)
        local = _echo_tool()
        self.server = make_interactive_server(
            self.data_dir, ScriptProtocol([]), tools=["echo"],
            registered=[local])
        face = [tool.name for tool in self.server._bindings["chat"][3]]
        self.assertEqual(face, ["echo"])


class McpExecutionFactPathTests(unittest.IsolatedAsyncioTestCase):
    """Real tool calls ride the shared execution fact path."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-mcp-run-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.executed = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def _session(self, mcp_server, *, authorize=None, registered=None,
                       protocol=None, suffix=""):
        if self.server is not None:
            await self.server.close()
            self.server = None
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        _install_memory_transport(self, _memory_factory(self, mcp_server))
        await source.connect()
        _close_when_done(self, source)
        self.server = make_interactive_server(
            self.data_dir / (suffix or "main"), protocol, authorize=authorize,
            tools=["mcp_greet"], registered=registered,
            mcp_sources=[source])
        session = self.server.create_session(channel="chat",
                                             session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        return session

    async def _run(self, mcp_server, *, authorize=None, registered=None,
                   protocol=None, suffix=""):
        if protocol is None:
            protocol = ScriptProtocol([
                tool_result(("mcp_greet", '{"word": "world"}')),
                text_result("done")])
        session = await self._session(mcp_server, authorize=authorize,
                                      registered=registered, protocol=protocol,
                                      suffix=suffix)
        submission = await session.submit(request_id="r1", content="q")
        return session, protocol, await submission.wait()

    async def test_full_execution_fact_path(self):
        mcp_server = McpServer()
        accesses = []

        def authorize(access):
            accesses.append(access)
            return True
        session, protocol, outcome = await self._run(
            mcp_server, authorize=authorize)
        self.assertEqual(outcome["status"], "completed")
        # one execute authorization with the MCP sources and prepared args
        execute = [access for access in accesses
                   if access["action"] == "execute" and access.get("tool", {}).get("name") == "mcp_greet"]
        self.assertEqual(len(execute), 1)
        self.assertEqual(execute[0]["sources"], ["mcp:python -m mcp_demo:greet"])
        self.assertEqual(execute[0]["tool"]["arguments"], {"word": "world"})
        # the call reached the real MCP server through call_tool
        self.assertEqual(mcp_server.calls, [("greet", {"word": "world"})])
        # the model saw the text content projection
        tool_messages = [message for message in session.messages()["messages"]
                         if message["role"] == "tool"]
        self.assertEqual(tool_messages[0]["content"], "hello world")
        self.assertFalse(tool_messages[0]["isError"])
        # evidence was saved and paired: the committed call record succeeded
        changes = session._journal.records
        call = next(record for key, record in changes.items()
                    if key.startswith("call:") and record["name"] == "mcp_greet")
        self.assertEqual(call["status"], "succeeded")
        self.assertEqual(call["evidence"]["value"], "hello world")

    async def test_denial_stays_not_executed(self):
        mcp_server = McpServer()

        def authorize(access):
            # F5 semantics: tool dispatches and source reads are denied, so the
            # turn itself fails forbidden after the zero-external-call receipt.
            if access["action"] in ("execute", "read") and "tool" in access:
                return False
            return True
        session, protocol, outcome = await self._run(mcp_server, authorize=authorize)
        self.assertEqual(outcome, {"status": "failed", "code": "forbidden"})
        self.assertEqual(mcp_server.calls, [])
        call = next(record for key, record in session._journal.records.items()
                    if key.startswith("call:") and record["name"] == "mcp_greet")
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("not-executed", "forbidden"))

    async def test_mcp_error_result_and_non_text_content_fail_honestly(self):
        mcp_server = McpServer()
        mcp_server.call_result = lambda name, args: "error:boom"
        session, _protocol, outcome = await self._run(mcp_server, suffix="err")
        call = next(record for key, record in session._journal.records.items()
                    if key.startswith("call:") and record["name"] == "mcp_greet")
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("failed", "tool-failed"))
        self.assertEqual(outcome["status"], "completed")

        mcp_server2 = McpServer()
        mcp_server2.call_result = lambda name, args: "image:png"
        session, _protocol, outcome = await self._run(mcp_server2, suffix="image")
        call = next(record for key, record in session._journal.records.items()
                    if key.startswith("call:") and record["name"] == "mcp_greet")
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("failed", "invalid-tool-result"))
        self.assertEqual(outcome["status"], "completed")

    async def test_local_tools_stay_green_alongside(self):
        mcp_server = McpServer()
        executed = []
        local = define_tool(
            name="echo", description="Echo one word.", parameters=ECHO_SCHEMA,
            execute=lambda context: executed.append(context["arguments"]) or "local",
            sources=["notes"], replay="safe")
        protocol = ScriptProtocol([
            tool_result(("echo", '{"word": "hi"}')),
            tool_result(("mcp_greet", '{"word": "there"}')),
            text_result("done")])
        source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        _install_memory_transport(self, _memory_factory(self, mcp_server))
        await source.connect()
        _close_when_done(self, source)
        self.server = make_interactive_server(
            self.data_dir, protocol, tools=["echo", "mcp_greet"],
            registered=[local], mcp_sources=[source])
        session = self.server.create_session(channel="chat",
                                             session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="q")
        outcome = await submission.wait()
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(executed, [{"word": "hi"}])
        self.assertEqual(mcp_server.calls, [("greet", {"word": "there"})])


class McpRefreshTests(unittest.IsolatedAsyncioTestCase):
    """Refresh follows schema changes; failures keep the old face."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-mcp-refresh-")
        self.data_dir = Path(self._temp.name)
        self.mcp_server = McpServer()
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    async def _assemble(self, protocol=None):
        self.mcp_server.tools["farewell"] = ("Say goodbye.", ECHO_SCHEMA)
        self.source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        _install_memory_transport(self, _memory_factory(self, self.mcp_server))
        await self.source.connect()
        _close_when_done(self, self.source)
        self.server = make_interactive_server(
            self.data_dir, protocol if protocol is not None else ScriptProtocol([]),
            channels=[define_interactive_channel(
                name="chat", version="1", model="prov/text", instructions="Chat.",
                tools=["mcp_greet", "mcp_farewell"])],
            mcp_sources=[self.source])
        return self.server.create_session(channel="chat",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def test_refresh_follows_added_changed_removed_tools(self):
        protocol = ScriptProtocol([
            tool_result(("mcp_farewell", '{"word": "x"}')),
            text_result("done")])
        session = await self._assemble(protocol)
        # removed at the source: the face drops it; a call is tool-not-allowed
        del self.mcp_server.tools["farewell"]
        diff = await self.server.refresh_mcp_tools(self.source)
        self.assertEqual(diff, {"added": [], "removed": ["mcp_farewell"]})
        face = [tool.name for tool in self.server._bindings["chat"][3]]
        self.assertEqual(face, ["mcp_greet"])

        submission = await session.submit(request_id="after-refresh",
                                          content="q")
        outcome = await submission.wait()
        self.assertEqual(outcome["status"], "completed")
        call = next(record for key, record in session._journal.records.items()
                    if key.startswith("call:") and record["name"] == "mcp_farewell")
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("not-executed", "tool-not-allowed"))

        # re-added at the source: refresh re-registers it into the face
        self.mcp_server.tools["farewell"] = ("Say goodbye.", ECHO_SCHEMA)
        diff = await self.server.refresh_mcp_tools(self.source)
        self.assertEqual(diff, {"added": ["mcp_farewell"], "removed": []})
        face = [tool.name for tool in self.server._bindings["chat"][3]]
        self.assertEqual(sorted(face), ["mcp_farewell", "mcp_greet"])

        # changed schema is picked up on the refreshed face
        self.mcp_server.tools["greet"] = ("Greet differently.",
                                          {"type": "object", "properties": {
                                              "word": {"type": "string"},
                                              "shout": {"type": "boolean"}}})
        await self.server.refresh_mcp_tools(self.source)
        face = {tool.name: tool for tool in self.server._bindings["chat"][3]}
        self.assertIn("shout", face["mcp_greet"].parameters["properties"])

    async def test_refresh_failure_keeps_the_old_face(self):
        session = await self._assemble()
        self.mcp_server.tools["farewell"] = ("Say goodbye.", ECHO_SCHEMA)
        await self.server.refresh_mcp_tools(self.source)
        face_before = [tool.name for tool in self.server._bindings["chat"][3]]
        registry_before = dict(self.server._mcp)

        _install_memory_transport(self, _broken_factory(None))
        with self.assertRaises(ServiceError) as raised:
            await self.server.refresh_mcp_tools(self.source)
        self.assertEqual(raised.exception.code, "invalid-channel")
        face_after = [tool.name for tool in self.server._bindings["chat"][3]]
        self.assertEqual(face_after, face_before)
        self.assertEqual(self.server._mcp, registry_before)
        self.assertIs(self.source.connection, registry_before[id(self.source)][0])
        connection = self.server._mcp[id(self.source)][0]
        self.assertEqual(connection.server_id, "python -m mcp_demo")

    async def test_refresh_without_installed_dependency_fails_closed(self):
        session = await self._assemble()
        original = mcp_runtime.require_mcp
        def missing():
            raise ServiceError("unsupported-capability", details={
                "capability": "mcp"})
        mcp_runtime.require_mcp = missing
        self.addCleanup(setattr, mcp_runtime, "require_mcp", original)
        with self.assertRaises(ServiceError) as raised:
            await self.server.refresh_mcp_tools(self.source)
        self.assertEqual(raised.exception.code, "unsupported-capability")
        face = [tool.name for tool in self.server._bindings["chat"][3]]
        self.assertEqual(sorted(face), ["mcp_farewell", "mcp_greet"])

    async def test_unknown_source_and_closed_server_refuse(self):
        session = await self._assemble()
        with self.assertRaises(ServiceError) as raised:
            await self.server.refresh_mcp_tools(
                define_mcp_tools(command=["other", "server"]))
        self.assertEqual(raised.exception.code, "invalid-channel")
        with self.assertRaises(ServiceError) as raised:
            await self.server.refresh_mcp_tools("not-a-source")
        self.assertEqual(raised.exception.code, "invalid-tool")

    async def test_removed_source_call_executes_honestly_after_disconnect(self):
        """Scenario 断连后未刷新: the face stays; the call fails on execution."""
        protocol = ScriptProtocol([
            tool_result(("mcp_greet", '{"word": "world"}')),
            text_result("done")])
        session = await self._assemble(protocol)

        def broken_execute(context):
            raise ServiceError("tool-failed")
        connection, face = self.server._mcp[id(self.source)]
        for tool in face:
            tool.execute = broken_execute  # server process died: calls fail
        submission = await session.submit(request_id="stale", content="q")
        outcome = await submission.wait()
        # the face did not auto-change; the failure is expressed by execution
        face = [tool.name for tool in self.server._bindings["chat"][3]]
        self.assertEqual(sorted(face), ["mcp_farewell", "mcp_greet"])
        call = next(record for key, record in session._journal.records.items()
                    if key.startswith("call:") and record["name"] == "mcp_greet")
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("failed", "tool-failed"))

    async def test_refresh_drains_an_inflight_call_before_closing(self):
        """A call already inside the old connection finishes successfully."""
        release = asyncio.Event()
        self.mcp_server.gate = {"started": asyncio.Event(), "release": release}
        protocol = ScriptProtocol([
            tool_result(("mcp_greet", '{"word": "world"}')),
            text_result("done")])
        session = await self._assemble(protocol)
        old = self.source.connection
        submission = await session.submit(request_id="inflight", content="q")
        await asyncio.wait_for(self.mcp_server.gate["started"].wait(), timeout=2)
        self.assertEqual(old._inflight, 1)
        refresh_task = asyncio.create_task(
            self.server.refresh_mcp_tools(self.source))
        try:
            await self._until(
                lambda: self.source.connection is not old
                and not refresh_task.done(),
                "refresh did not stay drained on the old connection")
            self.assertEqual(old._inflight, 1)
            self.assertFalse(old._closing.is_set())
            self.assertFalse(old._task.done())
            release.set()
            diff = await refresh_task
        finally:
            release.set()
            if not refresh_task.done():
                refresh_task.cancel()
                await asyncio.gather(refresh_task, return_exceptions=True)
            if not old._task.done():
                await old.aclose()
        self.assertEqual(diff, {"added": [], "removed": []})
        self.assertIsNot(self.source.connection, old)
        self.assertTrue(old._task.done())
        outcome = await submission.wait()
        self.assertEqual(outcome["status"], "completed")
        call = next(record for key, record in session._journal.records.items()
                    if key.startswith("call:") and record["name"] == "mcp_greet")
        self.assertEqual(call["status"], "succeeded")
        self.assertEqual(call["evidence"]["value"], "hello world")
        self.assertNotIn("error", call)

    async def test_refresh_without_inflight_calls_still_replaces_the_face(self):
        await self._assemble()
        old = self.source.connection
        self.assertEqual(old._inflight, 0)
        del self.mcp_server.tools["farewell"]
        diff = await self.server.refresh_mcp_tools(self.source)
        self.assertEqual(diff, {"added": [], "removed": ["mcp_farewell"]})
        self.assertEqual(
            [tool.name for tool in self.server._bindings["chat"][3]],
            ["mcp_greet"])
        self.assertIsNot(self.source.connection, old)
        self.assertTrue(old._task.done())
        self.assertFalse(self.source.connection._task.done())

    async def test_failed_refresh_does_not_close_the_old_connection(self):
        protocol = ScriptProtocol([
            tool_result(("mcp_greet", '{"word": "world"}')),
            text_result("done")])
        session = await self._assemble(protocol)
        old = self.source.connection
        _install_memory_transport(self, _broken_factory(None))
        with self.assertRaises(ServiceError) as raised:
            await self.server.refresh_mcp_tools(self.source)
        self.assertEqual(raised.exception.code, "invalid-channel")
        self.assertIs(self.source.connection, old)
        self.assertFalse(old._closing.is_set())
        self.assertFalse(old._task.done())
        submission = await session.submit(request_id="still-open", content="q")
        outcome = await submission.wait()
        self.assertEqual(outcome["status"], "completed")
        self.assertEqual(self.mcp_server.calls, [("greet", {"word": "world"})])

    async def test_cancelled_call_tool_decrements_the_inflight_count(self):
        await self._assemble()
        connection = self.source.connection
        release = asyncio.Event()
        started = asyncio.Event()
        self.mcp_server.gate = {"started": started, "release": release}
        task = asyncio.create_task(
            connection.session.call_tool("greet", {"word": "x"}))
        try:
            await asyncio.wait_for(started.wait(), timeout=2)
            self.assertEqual(connection._inflight, 1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(connection._inflight, 0)
            await asyncio.wait_for(connection.drain(), timeout=1)
        finally:
            release.set()

    async def _until(self, predicate, message):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2
        while not predicate():
            if loop.time() >= deadline:
                raise AssertionError(message)
            await asyncio.sleep(0.01)


class McpFrozenRequestTests(unittest.IsolatedAsyncioTestCase):
    """A refresh cannot silently re-parameterize a frozen request."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-mcp-frozen-")
        self.data_dir = Path(self._temp.name)
        self.mcp_server = McpServer()
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _channel(self):
        return define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["mcp_greet"], limits={"timeoutMs": 20000})

    async def test_frozen_request_keeps_its_schema_across_refresh(self):
        self.source = define_mcp_tools(command=["python", "-m", "mcp_demo"])
        _install_memory_transport(self, _memory_factory(self, self.mcp_server))
        await self.source.connect()
        _close_when_done(self, self.source)
        protocol = ScriptProtocol([tool_result(("mcp_greet", '{"word": "one"}')),
                                   text_result("done"), text_result("later")])
        self.server = make_interactive_server(
            self.data_dir, protocol, channels=[self._channel()],
            mcp_sources=[self.source])
        session = self.server.create_session(channel="chat",
                                             session_id=str(uuid4()),
                                             principal=PRINCIPAL)
        submission = await session.submit(request_id="r1", content="q")
        # the turn is driving; refresh adds a renamed schema and a new tool
        self.mcp_server.tools["greet"] = ("Changed schema.",
                                          {"type": "object", "properties": {
                                              "word": {"type": "string"},
                                              "shout": {"type": "boolean"}}})
        self.mcp_server.tools["farewell"] = ("New tool.", ECHO_SCHEMA)
        diff = await self.server.refresh_mcp_tools(self.source)
        self.assertEqual(diff, {"added": ["mcp_farewell"], "removed": []})
        outcome = await submission.wait()
        self.assertEqual(outcome["status"], "completed")
        # the driving turn executed under the schema it froze with
        self.assertEqual(self.mcp_server.calls, [("greet", {"word": "one"})])
        def owned_requests(request_id):
            return [record for key, record in session._journal.records.items()
                    if key.startswith("request:")
                    and record["owner"]["submissionId"] == request_id]
        r1_requests = owned_requests("r1")
        self.assertTrue(r1_requests)
        for request in r1_requests:
            self.assertEqual(request["tools"][0]["parameters"], dict(ECHO_SCHEMA))
        # the NEXT turn sees the refreshed face
        submission = await session.submit(request_id="r2", content="again")
        outcome = await submission.wait()
        self.assertEqual(outcome["status"], "completed")
        r2_requests = owned_requests("r2")
        self.assertTrue(r2_requests)
        greet = next(spec for spec in r2_requests[-1]["tools"]
                     if spec["name"] == "mcp_greet")
        self.assertIn("shout", greet["parameters"]["properties"])


if __name__ == "__main__":
    unittest.main()
