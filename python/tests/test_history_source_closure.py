"""History reads keep a call's frozen sources after the live tool face drops.

A registry refresh can remove a tool the log already ran. Public history and
the next model context must still present that call's original sources to the
current read check, never an empty set invented because the name is gone.
"""

import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_interactive_channel, define_tool)

from .fakes import PRINCIPAL, PROVIDER
from .test_tools import ScriptProtocol, text_result, tool_result

SECRET = "doc:secret"
TOOL = "lookup"


class HistorySourceClosureTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(
            prefix="solaris-history-sources-")
        self.data_dir = Path(self.temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self.temp.cleanup()

    def _tool(self):
        return define_tool(
            name=TOOL, description="Look up a document.",
            parameters={"type": "object",
                        "properties": {"q": {"type": "string"}},
                        "required": ["q"]},
            sources=[SECRET],
            execute=lambda context: "receipt:" + context["arguments"]["q"])

    def _open(self, protocol, authorize):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=[TOOL])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            registered_tools=[self._tool()], protocol=protocol,
            authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)

    async def _run_receipt(self, session, question):
        result = await (await session.submit(
            request_id="r1", content=question)).wait()
        self.assertEqual(result["status"], "completed", result)
        call = next(value for key, value in session._journal.records.items()
                    if key.startswith("call:") and isinstance(value, dict)
                    and value.get("name") == TOOL)
        self.assertEqual(call.get("sources"), [SECRET])
        self.assertEqual(
            session._journal.records["session"]["toolSources"][TOOL], [SECRET])
        return call

    def _drop_tool(self, session):
        """Replace the live face the way a registry refresh drops a name.

        `toolSources` in the log stays. The name must be absent from the
        definitions `_sources_for` scans, which is the bypass under test.
        """
        session.tools = [tool for tool in session.tools if tool.name != TOOL]
        names = {tool.name for tool in session._definitions()}
        self.assertNotIn(TOOL, names)

    async def test_removed_tool_history_is_not_read_with_empty_sources(self):
        asked = []
        strict = {"on": False}

        def authorize(access):
            if access.get("action") == "read" and "tool" in access:
                sources = list(access["sources"])
                asked.append((access["tool"]["name"], sources))
                if strict["on"] and sources != []:
                    return False
            return True

        protocol = ScriptProtocol([
            tool_result((TOOL, '{"q":"hidden"}')), text_result("done")])
        session = self._open(protocol, authorize)
        await self._run_receipt(session, "find the secret")
        self._drop_tool(session)
        asked.clear()
        strict["on"] = True
        with self.assertRaises(ServiceError) as raised:
            session.messages()
        self.assertIn(raised.exception.code,
                      ("forbidden", "authorization-unavailable"))
        self.assertFalse(any(name == TOOL and sources == []
                             for name, sources in asked))
        self.assertIn((TOOL, [SECRET]), asked)
        with self.assertRaises(ServiceError) as history_raised:
            session._history()
        self.assertIn(history_raised.exception.code,
                      ("forbidden", "authorization-unavailable"))

    async def test_registered_tool_history_still_asks_declared_sources(self):
        asked = []

        def authorize(access):
            if access.get("action") == "read" and "tool" in access:
                asked.append((access["tool"]["name"], list(access["sources"])))
            return True

        protocol = ScriptProtocol([
            tool_result((TOOL, '{"q":"visible"}')), text_result("done")])
        session = self._open(protocol, authorize)
        await self._run_receipt(session, "find the note")
        self.assertIn(TOOL, {tool.name for tool in session._definitions()})
        asked.clear()
        page = session.messages()
        self.assertEqual(set(page), {"messages", "nextCursor", "branchId",
                                     "head", "untilCommit"})
        self.assertIn("receipt:visible",
                      [message.get("content") for message in page["messages"]])
        self.assertIn((TOOL, [SECRET]), asked)
