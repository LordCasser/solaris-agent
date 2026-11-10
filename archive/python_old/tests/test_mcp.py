import asyncio
import unittest
import time
from types import SimpleNamespace
from unittest.mock import patch

try:
    import mcp
    from mcp.types import CallToolResult, ImageContent, TextContent, Tool as McpTool, ToolListChangedNotification
except ImportError:
    mcp = None

from solaris_agent.errors import ServiceError
from solaris_agent.mcp import define_mcp_tool


SCHEMA = {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"], "additionalProperties": False}


class FakeSession:
    instances = []
    tools = []
    result = None
    list_count = 0

    def __init__(self, read_stream, write_stream, *, client_info, message_handler):
        self.message_handler = message_handler
        self.closed = False
        self.__class__.instances.append(self)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        self.closed = True

    async def initialize(self):
        return None

    async def list_tools(self):
        self.__class__.list_count += 1
        return SimpleNamespace(tools=list(self.__class__.tools))

    async def call_tool(self, name, arguments):
        self.called = (name, arguments)
        return self.__class__.result


def direct_async_client_patch():
    """Patch httpx2.AsyncClient to ignore ambient proxy configuration (environment
    variables and system proxies), keeping bind tests hermetic on proxied hosts."""
    import httpx2

    class DirectAsyncClient(httpx2.AsyncClient):
        def __init__(self, **kwargs):
            super().__init__(trust_env=False, **kwargs)

    return patch.object(httpx2, "AsyncClient", DirectAsyncClient)


@unittest.skipIf(mcp is None, "install the mcp optional extra")
class McpToolTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        FakeSession.instances = []
        FakeSession.tools = [McpTool(name="lookup", inputSchema={"required": ["query"], "additionalProperties": False,
                                                                    "properties": {"query": {"type": "string"}}, "type": "object"})]
        FakeSession.result = CallToolResult(content=[TextContent(text="found")], structuredContent={"count": 1})
        FakeSession.list_count = 0
        self.session_patch = patch.object(mcp, "ClientSession", FakeSession)
        self.session_patch.start()
        self.addCleanup(self.session_patch.stop)
        self.client_patch = direct_async_client_patch()
        self.client_patch.start()
        self.addCleanup(self.client_patch.stop)
        self.context = {"principal": {"namespace": "n", "id": "i", "scope": "s"},
                        "deadlineAt": time.time_ns() // 1_000_000 + 60_000,
                        "signal": asyncio.Event()}
        self.tool = define_mcp_tool(name="lookup_remote", description="Look up records", parameters=SCHEMA,
                                    url="https://example.invalid/mcp", tool="lookup")

    async def test_bind_initialize_validate_call_and_close(self):
        bound = await self.tool.bind(self.context)
        result = await bound.execute({"query": "hello"})
        self.assertEqual(result, {"data": {"content": [{"type": "text", "text": "found"}],
                                  "structuredContent": {"count": 1}}})
        self.assertEqual(FakeSession.instances[-1].called, ("lookup", {"query": "hello"}))
        self.assertEqual(FakeSession.list_count, 2)
        await bound.close()
        self.assertTrue(FakeSession.instances[-1].closed)
        with self.assertRaises(ServiceError) as error:
            await bound.execute({"query": "later"})
        self.assertEqual(error.exception.code, "mcp-connection-changed")

    async def test_schema_mismatch_fails_bind_and_each_call(self):
        FakeSession.tools = [McpTool(name="lookup", inputSchema={"type": "object", "properties": {}})]
        with self.assertRaises(ServiceError) as error:
            await self.tool.bind(self.context)
        self.assertEqual(error.exception.code, "mcp-tool-unavailable")
        self.assertTrue(FakeSession.instances[-1].closed)

        FakeSession.tools = [McpTool(name="lookup", inputSchema=SCHEMA)]
        bound = await self.tool.bind(self.context)
        FakeSession.tools = [McpTool(name="lookup", inputSchema={"type": "object", "properties": {}})]
        with self.assertRaises(ServiceError) as error:
            await bound.execute({"query": "hello"})
        self.assertEqual(error.exception.code, "mcp-tool-unavailable")
        await bound.close()

    async def test_list_changed_notification_invalidates_binding(self):
        bound = await self.tool.bind(self.context)
        await FakeSession.instances[-1].message_handler(ToolListChangedNotification())
        with self.assertRaises(ServiceError) as error:
            await bound.execute({"query": "hello"})
        self.assertEqual(error.exception.code, "mcp-connection-changed")
        await bound.close()

    async def test_credential_is_resolved_for_the_owner_and_not_saved_in_the_spec(self):
        calls = []

        async def resolve(owner, reference):
            calls.append((owner, reference))
            return "secret-value"

        tool = define_mcp_tool(name="lookup_remote", description="Look up records", parameters=SCHEMA,
                               url="https://example.invalid/mcp", tool="lookup", credential_ref="key",
                               resolve_credential=resolve)
        bound = await tool.bind(self.context)
        self.assertEqual(calls, [(self.context["principal"], "key")])
        self.assertNotIn("secret-value", repr(tool.spec))
        await bound.close()

    async def test_non_text_result_is_rejected_and_tool_error_is_preserved(self):
        bound = await self.tool.bind(self.context)
        FakeSession.result = CallToolResult(content=[TextContent(text="ok"), ImageContent(data="aW1hZ2U=", mimeType="image/png")])
        with self.assertRaises(ServiceError) as error:
            await bound.execute({"query": "hello"})
        self.assertEqual(error.exception.code, "mcp-invalid-result")
        await bound.close()

        FakeSession.result = CallToolResult(content=[TextContent(text="denied")], isError=True)
        bound = await self.tool.bind(self.context)
        self.assertEqual(await bound.execute({"query": "hello"}),
                         {"data": {"content": [{"type": "text", "text": "denied"}]}, "isError": True})
        await bound.close()


if __name__ == "__main__":
    unittest.main()
