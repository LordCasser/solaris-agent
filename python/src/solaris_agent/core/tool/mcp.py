"""MCP client runtime: the optional-dependency boundary of the stdio transport.

Every `mcp` import lives inside these functions, so the local tool path never
touches the optional dependency. `connect` is the host's explicit
pre-assembly connection (stdio client → ClientSession handshake → paginated
tools/list); transport failures surface in the `invalid-channel` family and
the connection task tears its transport down. Tests substitute
`_stdio_transport` with an in-process memory transport; the production
transport is always stdio.
"""

import asyncio

from ...errors import ServiceError

_INSTALL = 'pip install "solaris-agent[mcp]"'


def require_mcp() -> None:
    """Refuse with an explicit install hint when the optional group is absent."""
    try:
        import mcp  # noqa: F401
    except ImportError:
        raise ServiceError("unsupported-capability", details={
            "capability": "mcp", "install": _INSTALL}) from None


def _stdio_transport(params):
    """The stdio transport factory; tests substitute this seam.

    Returns an async context manager yielding the `(read, write)` stream
    pair the client session rides.
    """
    from mcp.client.stdio import stdio_client
    return stdio_client(params)


class McpConnection:
    """One live MCP client session over a started server process.

    The session lifecycle (transport enter, handshake, exit) runs inside this
    connection's own task, so the mcp session's anyio scopes always enter and
    exit in their owning task — regardless of which host task later closes
    the connection. Tool calls from other tasks ride the same session over
    its request streams. `tools` is the listed snapshot this connection
    answered with.
    """

    def __init__(self, source, server_id, transport, tools):
        self.source = source
        self.server_id = server_id
        self.session = None
        self.tools = tools
        self._transport = transport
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
            self._failed = error
            self._ready.set()
            return
        session = ClientSession(read, write)
        try:
            await session.__aenter__()
            await session.initialize()
        except BaseException as error:
            self._failed = error
            self._ready.set()
            try:
                await transport.__aexit__(None, None, None)
            except Exception:
                pass
            return
        self.session = session
        self._ready.set()
        await self._closing.wait()
        # Session exit stays inside this task (the anyio scopes' owner).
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
    """Connect one declared source over stdio and list its tools.

    The connection task owns the transport and session lifecycle; this
    function waits for its readiness, then lists the tools. Any transport,
    handshake or listing failure becomes an `invalid-channel` error naming
    the declared launch command; the failed connection task always tears
    its transport down, so the caller can store nothing.
    """
    require_mcp()
    from mcp import StdioServerParameters
    server_id = " ".join(source.command)
    params = StdioServerParameters(command=source.command[0],
                                   args=list(source.command[1:]),
                                   env=source.env)
    connection = McpConnection(source, server_id, _stdio_transport(params), [])
    try:
        await connection.wait_ready()
        connection.tools = await _list_all_tools(connection.session)
    except ServiceError:
        await connection.aclose()
        raise
    except Exception as error:
        # 传输、握手或列表失败即装配错误:统一落到 invalid-channel 家族并说明来源。
        await connection.aclose()
        raise ServiceError("invalid-channel", details={
            "toolSource": server_id,
            "reason": f"{type(error).__name__}: {error}"}) from error
    except BaseException:
        await connection.aclose()
        raise
    return connection
