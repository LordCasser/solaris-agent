"""Optional Streamable HTTP adapter for MCP tools."""
import asyncio
from contextlib import AsyncExitStack
import inspect
import json
import time
from urllib.parse import urlsplit

from .errors import ServiceError
from .tools import Tool, define_tool


def _remaining(context):
    milliseconds = context["deadlineAt"] - time.time_ns() // 1_000_000
    if milliseconds <= 0:
        raise ServiceError("timeout", 503)
    return milliseconds / 1000


def _schema(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _unbound(_args, _context):
    raise ServiceError("mcp-not-bound", 503)


def _assert_tool(tools, name, parameters):
    remote = next((item for item in tools if item.name == name), None)
    if remote is None:
        raise ServiceError("mcp-tool-unavailable", 503)
    try:
        if _schema(remote.input_schema) != _schema(parameters):
            raise ServiceError("mcp-tool-unavailable", 503)
    except (AttributeError, TypeError, ValueError):
        raise ServiceError("mcp-tool-unavailable", 503) from None


def define_mcp_tool(*, name, description, parameters, url, tool, credential_ref=None,
                    resolve_credential=None, replay="never", sources=(), max_model_output_bytes=None):
    """Define a JSON-schema checked tool backed by one fixed remote MCP tool."""
    if not isinstance(url, str) or not isinstance(tool, str) or not tool:
        raise ServiceError("invalid-tool")
    try:
        parsed = urlsplit(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
            raise ValueError
        parsed.port
        endpoint = parsed.geturl()
    except ValueError:
        raise ServiceError("invalid-tool") from None
    if credential_ref is not None and (not isinstance(credential_ref, str) or not credential_ref):
        raise ServiceError("invalid-auth")
    if credential_ref and not callable(resolve_credential):
        raise ServiceError("invalid-auth")

    base = define_tool(name=name, description=description, parameters=parameters,
                       execute=_unbound, replay=replay, sources=sources,
                       max_model_output_bytes=max_model_output_bytes)
    spec = {**base.spec, "mcp": {"url": endpoint, "tool": tool,
                                  **({"credentialRef": credential_ref} if credential_ref else {})}}

    async def bind(context):
        if context["signal"].is_set():
            raise ServiceError("mcp-aborted", 503)
        bearer = None
        if credential_ref:
            try:
                timeout = _remaining(context)
                value = resolve_credential(context["principal"], credential_ref)
                if inspect.isawaitable(value):
                    value = await asyncio.wait_for(value, timeout)
                if not isinstance(value, str) or not value:
                    raise ValueError
                bearer = value
            except Exception:
                if context["signal"].is_set():
                    raise ServiceError("mcp-aborted", 503) from None
                if context["deadlineAt"] <= time.time_ns() // 1_000_000:
                    raise ServiceError("timeout", 503) from None
                raise ServiceError("mcp-auth-failed", 503) from None

        import httpx2
        from mcp import ClientSession
        from mcp.client.streamable_http import streamable_http_client
        from mcp.types import CallToolResult, Implementation, ToolListChangedNotification

        invalidated = False

        async def message_handler(message):
            nonlocal invalidated
            if isinstance(message, ToolListChangedNotification):
                invalidated = True

        stack = AsyncExitStack()
        try:
            headers = {"Authorization": f"Bearer {bearer}"} if bearer else None
            timeout = httpx2.Timeout(30, read=300)
            http = httpx2.AsyncClient(headers=headers, timeout=timeout, max_redirects=0)
            await stack.enter_async_context(http)
            read_stream, write_stream = await stack.enter_async_context(
                streamable_http_client(endpoint, http_client=http)
            )
            session = ClientSession(read_stream, write_stream,
                                    client_info=Implementation(name="solaris-agent", version="0.1.0"),
                                    message_handler=message_handler)
            await stack.enter_async_context(session)
            async with asyncio.timeout(_remaining(context)):
                await session.initialize()
                listed = await session.list_tools()
                _assert_tool(listed.tools, tool, base.spec["parameters"])
        except BaseException as error:
            try:
                await stack.aclose()
            except Exception:
                pass
            if not isinstance(error, Exception):
                raise
            if isinstance(error, ServiceError) and error.code in ("mcp-tool-unavailable", "timeout", "mcp-aborted"):
                raise
            if context["signal"].is_set():
                raise ServiceError("mcp-aborted", 503) from None
            if context["deadlineAt"] <= time.time_ns() // 1_000_000:
                raise ServiceError("timeout", 503) from None
            raise ServiceError("mcp-failed", 503) from None

        closed = False

        async def close():
            nonlocal closed
            if not closed:
                closed = True
                await stack.aclose()

        async def execute(args):
            if closed or invalidated:
                raise ServiceError("mcp-connection-changed", 503)
            if context["signal"].is_set():
                raise ServiceError("mcp-aborted", 503)
            timeout = _remaining(context)
            try:
                async with asyncio.timeout(timeout):
                    parsed = base.parse_arguments(args)
                    listed = await session.list_tools()
                    if invalidated:
                        raise ServiceError("mcp-connection-changed", 503)
                    _assert_tool(listed.tools, tool, base.spec["parameters"])
                    result = await session.call_tool(tool, parsed)
            except TimeoutError:
                raise ServiceError("timeout", 503) from None
            except ServiceError:
                raise
            except Exception:
                if context["signal"].is_set():
                    raise ServiceError("mcp-aborted", 503) from None
                if context["deadlineAt"] <= time.time_ns() // 1_000_000:
                    raise ServiceError("timeout", 503) from None
                raise ServiceError("mcp-failed", 503) from None
            if invalidated:
                raise ServiceError("mcp-connection-changed", 503)
            if not isinstance(result, CallToolResult):
                raise ServiceError("mcp-invalid-result", 502)
            content = []
            for item in result.content:
                if item.type != "text" or not isinstance(item.text, str):
                    raise ServiceError("mcp-invalid-result", 502)
                content.append({"type": "text", "text": item.text})
            data = {"content": content}
            if "structured_content" in result.model_fields_set:
                data["structuredContent"] = result.structured_content
            value = {"data": data, **({"isError": True} if result.is_error else {})}
            try:
                return json.loads(json.dumps(value, ensure_ascii=False, allow_nan=False))
            except (TypeError, ValueError):
                raise ServiceError("mcp-invalid-result", 502) from None

        class BoundMcpTool:
            async def execute(self, args):
                return await execute(args)

            async def close(self):
                await close()

        return BoundMcpTool()

    return Tool(spec, base.parse_arguments, base.execute, bind=bind)
