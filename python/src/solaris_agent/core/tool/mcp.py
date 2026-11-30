"""MCP client runtime: the optional-dependency boundary of the stdio transport.

Every `mcp` import lives inside these functions, so the local tool path never
touches the optional dependency. `connect` is the host's explicit
pre-assembly connection (stdio client -> ClientSession handshake -> paginated
tools/list); transport failures surface in the `invalid-tool` family,
carrying only the declared `name_prefix` and one fixed stage token, and the
connection task tears its transport down. Tests substitute
`_stdio_transport` with an in-process memory transport; the production
transport is always stdio.
"""

import asyncio

from ...errors import ServiceError

_INSTALL = 'pip install "solaris-agent[mcp]"'

CONNECT_FAILED = "connect-failed"
HANDSHAKE_FAILED = "handshake-failed"
LIST_FAILED = "list-failed"

FAILURE_REASONS = frozenset({CONNECT_FAILED, HANDSHAKE_FAILED, LIST_FAILED})


def require_mcp() -> None:
    """Refuse with an explicit install hint when the optional group is absent."""
    try:
        import mcp  # noqa: F401
    except ImportError:
        raise ServiceError(
            "unsupported-capability",
            400,
            {"capability": "mcp", "install": _INSTALL},
        ) from None


def _stdio_transport(params):
    """The stdio transport factory; tests substitute this seam."""
    from mcp.client.stdio import stdio_client

    return stdio_client(params)


class McpConnection:
    """One live MCP client session over a started server process."""

    def __init__(self, source, server_id, transport, tools):
        self.source = source
        self.server_id = server_id
        self.session = None
        self.tools = tools
        self.failure_reason = None
        self._transport = transport
        self._inflight = 0
        self._idle = asyncio.Event()
        self._idle.set()
        self._ready = asyncio.Event()
        self._failed = None
        self._closing = asyncio.Event()
        self._task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        from mcp import ClientSession

        transport = self._transport
        try:
            read, write = await transport.__aenter__()
        except BaseException as error:
            self.failure_reason = CONNECT_FAILED
            self._failed = error
            self._ready.set()
            return
        session = ClientSession(read, write)
        try:
            await session.__aenter__()
            await session.initialize()
        except BaseException as error:
            self.failure_reason = HANDSHAKE_FAILED
            self._failed = error
            self._ready.set()
            try:
                await transport.__aexit__(None, None, None)
            except Exception:
                pass
            return
        self._bind_call_tool(session)
        self.session = session
        self._ready.set()
        await self._closing.wait()
        try:
            await session.__aexit__(None, None, None)
        except RuntimeError:
            pass
        try:
            await transport.__aexit__(None, None, None)
        except Exception:
            pass

    async def wait_ready(self) -> None:
        """Wait until the session is live or the opening failed."""
        await self._ready.wait()
        if self._failed is not None:
            raise self._failed

    def _bind_call_tool(self, session) -> None:
        original = session.call_tool

        async def call_tool(*args, **kwargs):
            self._inflight += 1
            self._idle.clear()
            try:
                return await original(*args, **kwargs)
            finally:
                self._inflight -= 1
                if self._inflight == 0:
                    self._idle.set()

        session.call_tool = call_tool

    async def call_tool(self, name, arguments):
        """Send one `tools/call` on this connection's live session."""
        session = self.session
        if session is None:
            raise ServiceError("tool-failed")
        return await session.call_tool(name, arguments)

    async def drain(self) -> None:
        """Wait until every in-flight `call_tool` on this connection has left."""
        while self._inflight > 0:
            self._idle.clear()
            if self._inflight == 0:
                return
            await self._idle.wait()

    async def aclose(self) -> None:
        """Signal the connection task to close, then wait for it."""
        if self._task.done():
            return
        self._closing.set()
        await asyncio.gather(self._task, return_exceptions=True)


async def _list_all_tools(session) -> list:
    """Page through the whole tools/list result set."""
    tools, cursor = [], None
    while True:
        if cursor is None:
            page = await session.list_tools()
        else:
            page = await session.list_tools(params={"cursor": cursor})
        tools.extend(page.tools)
        cursor = page.next_cursor
        if not cursor:
            return tools


async def connect(source) -> McpConnection:
    """Connect one declared source over stdio and list its tools."""
    require_mcp()
    from mcp import StdioServerParameters

    server_id = " ".join(source.command)
    params = StdioServerParameters(
        command=source.command[0],
        args=list(source.command[1:]),
        env=source.env,
    )
    connection = McpConnection(source, server_id, _stdio_transport(params), [])
    try:
        await connection.wait_ready()
        connection.tools = await _list_all_tools(connection.session)
    except ServiceError:
        await connection.aclose()
        raise
    except Exception as error:
        reason = connection.failure_reason or LIST_FAILED
        await connection.aclose()
        raise ServiceError(
            "invalid-tool",
            400,
            {"toolSource": source.name_prefix, "reason": reason},
        ) from error
    except BaseException:
        await connection.aclose()
        raise
    return connection
