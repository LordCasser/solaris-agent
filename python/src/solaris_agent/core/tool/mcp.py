"""MCP client runtime: the optional-dependency boundary of the stdio transport.

Every `mcp` import lives inside these functions, so the local tool path never
touches the optional dependency. `connect` is the host's explicit
pre-assembly connection (stdio client → ClientSession handshake → paginated
tools/list); transport failures surface in the `invalid-channel` family,
carrying only the declared `name_prefix` and one fixed stage token, and the
connection task tears its transport down. Tests substitute
`_stdio_transport` with an in-process memory transport; the production
transport is always stdio.

An optional submitter attestation is not a credential this module can
mint. `McpConnection.call_tool` keeps the historical `call_tool()` wire
unless the caller already holds a non-empty token; that token is placed
only in `params._meta["dev.solaris-agent/submitter-attestation"]`.
"""

import asyncio

from ...errors import ServiceError

#: `tools/call.params._meta` key for a host-issued submitter attestation.
#: Model arguments and tools/list cannot synthesize it.
SUBMITTER_ATTESTATION_META = "dev.solaris-agent/submitter-attestation"

_INSTALL = 'pip install "solaris-agent[mcp]"'

#: Stage tokens a failed opening reports in `details.reason`, in the order
#: the connection walks them. Exception text is never one of them: its
#: length and content are outside SDK control and it may quote launch
#: arguments, environment values or subprocess output. The original
#: exception stays reachable as `__cause__` of the raised error.
CONNECT_FAILED = "connect-failed"
HANDSHAKE_FAILED = "handshake-failed"
LIST_FAILED = "list-failed"

#: Every token `connect` puts in `details.reason`.
FAILURE_REASONS = frozenset({CONNECT_FAILED, HANDSHAKE_FAILED, LIST_FAILED})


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

    Each `call_tool` on the live session increments `_inflight` and the
    matching leave — return, error, or cancellation — decrements it.
    `drain` waits until the count is zero. It does not close the transport
    and does not shield the waiter, so cancelling the task that awaits it
    stops the wait. `aclose` still closes immediately and does not drain.

    `failure_reason` is the stage this connection task reached before an
    opening failure — `connect-failed` or `handshake-failed` — and `None`
    while the session is live or still opening. Listing runs after
    readiness in `connect`, so the connection itself never reports it.
    """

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

    def _bind_call_tool(self, session) -> None:
        """Count entries and exits of this session's `call_tool`.

        The execute callback looks the method up on the session, so the
        counter has to wrap that method. Listing tools is not counted.
        """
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

    async def call_tool(self, name, arguments, *, attestation=None):
        """Send one `tools/call` on this connection's live session.

        `attestation=None` is the historical wire: the client call omits
        `meta`, so this SDK does not add a submitter key. A non-empty
        string is the only accepted token and is sent as the single
        extension entry of a `RequestParamsMeta` value. Any other token
        fails before the client call, with no fallback to the plain wire.
        """
        session = self.session
        if session is None:
            raise ServiceError("tool-failed")
        if attestation is None:
            return await session.call_tool(name, arguments)
        if not isinstance(attestation, str) or attestation == "":
            raise ServiceError("submitter-attestation-failed")
        from mcp.types import RequestParamsMeta
        meta = RequestParamsMeta(**{SUBMITTER_ATTESTATION_META: attestation})
        return await session.call_tool(name, arguments, meta=meta)

    async def drain(self) -> None:
        """Wait until every in-flight `call_tool` on this connection has left.

        A call that enters after this observes zero is not covered; refresh
        closes immediately afterwards, without an await in between. This
        wait is cancellable and does not close or cancel the session.
        """
        while self._inflight > 0:
            # Clear before waiting so a leave that already set the event
            # cannot be lost, and a later leave can wake this waiter.
            self._idle.clear()
            if self._inflight == 0:
                return
            await self._idle.wait()

    async def aclose(self) -> None:
        """Signal the connection task to close, then wait for it.

        Does not drain. Callers that must keep an in-flight `call_tool`
        alive await `drain` first; a close that has to stop still returns
        once the connection task exits.
        """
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
    handshake or listing failure becomes an `invalid-channel` error whose
    details name the declared `name_prefix` and the failed stage; the
    failed connection task always tears its transport down, so the caller
    can store nothing.
    """
    require_mcp()
    from mcp import StdioServerParameters
    # 材料来源身份 `mcp:<启动命令>:<工具名>` 仍用启动命令;公开错误面只用前缀。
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
        # 传输、握手或列表失败即装配错误:统一落到 invalid-channel 家族。公开
        # details 只带声明的 name_prefix 与稳定的阶段 token——启动命令、命令行
        # 参数、env 值和子进程输出都可能含凭证或宿主不打算公开的路径,异常文本
        # 的长度与内容也不受 SDK 控制,因而不进 details,只留在 __cause__ 上。
        # `wait_ready` 只重抛连接任务记下的 opening 失败,所以此时没有阶段即
        # 表示异常来自就绪后的列举。
        reason = connection.failure_reason or LIST_FAILED
        await connection.aclose()
        raise ServiceError("invalid-channel", details={
            "toolSource": source.name_prefix,
            "reason": reason}) from error
    except BaseException:
        await connection.aclose()
        raise
    return connection
