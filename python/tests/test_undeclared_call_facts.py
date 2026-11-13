"""Cold tool facts name a declared sibling that never received a call record.

A serial batch commits the assistant declaration, then dispatches one call at
a time. Closing while the first host callback is still running keeps that
checkpoint: the dispatched call has a record, and a sibling the batch has not
reached does not. The public fact page still has to report that sibling as
``not-executed``. It must not invent a journal record to do so. Recovery
keeps writing the real receipt itself.
"""

import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import define_tool
from solaris_agent.session import session as session_module

from .fakes import PRINCIPAL, make_interactive_server
from .test_p0c import ScriptProtocol, text_result, tool_result

PARAMETERS = {"type": "object", "properties": {"q": {"type": "string"}},
              "required": ["q"]}
REPLAY = {"fetch": "unsafe", "peek": "safe", "scan": "unsafe"}


def _tool(name, execute, sources):
    return define_tool(name=name, description="Read one record.",
                       parameters=PARAMETERS, replay=REPLAY[name],
                       sources=sources, execute=execute)


class UndeclaredCallFactTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-undeclared-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.reads = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self._close()
        self._temp.cleanup()

    def _authorize(self, access):
        tool = access.get("tool")
        if access.get("action") == "read" and isinstance(tool, dict):
            self.reads.append(tool.get("name"))
        return True

    async def _close(self):
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            await self.server.close()
        self.server = None

    def _open(self, protocol, names, session_id, execute, *, limits=None,
              sources=None):
        self.server = make_interactive_server(
            self.data_dir, protocol, authorize=self._authorize, limits=limits,
            tools=list(names),
            registered=[_tool(name, execute, (sources or {}).get(name))
                        for name in names])
        return self.server.create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)

    async def _checkpoint(self, names, *, limits=None, sources=None):
        """Hang inside execute, then close without settling the open calls."""
        session_id = str(uuid4())
        entered = asyncio.Event()
        started = []
        width = 1 if limits is None else limits.get("maxConcurrentTools", 1)
        expected = min(width, len(names)) if width > 1 else 1

        async def execute(context):
            started.append(context["name"])
            if len(started) >= expected:
                entered.set()
            await asyncio.Event().wait()

        protocol = ScriptProtocol([
            tool_result(*[(name, '{"q": "v"}') for name in names]),
            text_result("after")])
        session = self._open(protocol, names, session_id, execute,
                             limits=limits, sources=sources)
        await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        self.assertEqual(started, list(names[:expected]))
        await self._close()
        return session_id

    async def _reopen(self, session_id, names, *, limits=None, sources=None):
        protocol = ScriptProtocol([])

        async def execute(_context):
            raise AssertionError("cold open dispatched a tool")

        return self._open(protocol, names, session_id, execute,
                          limits=limits, sources=sources)

    def _declared(self, session):
        return {call["name"]: call["callRef"]
                for message in session._messages if message["role"] == "assistant"
                for call in message.get("toolCalls", [])}

    def _page(self, session):
        return session.tool_facts(
            request_id="r1",
            conversation_id=session.conversation["conversationId"])

    def _facts(self, session):
        return {item["callRef"]: (item["status"], item.get("code"))
                for item in self._page(session)["items"]}

    def _journal(self, session_id):
        return self.data_dir / "chat" / (session_id + ".jsonl")

    async def test_serial_unsafe_then_safe_projects_the_sibling(self):
        names = ["fetch", "peek"]
        sources = {"fetch": ["ledger"], "peek": ["rates"]}
        session_id = await self._checkpoint(names, sources=sources)
        session = await self._reopen(session_id, names, sources=sources)
        refs = self._declared(session)
        before = self._journal(session_id).read_bytes()
        self.reads.clear()

        page = self._page(session)
        by_ref = {item["callRef"]: item for item in page["items"]}
        self.assertIn(refs["peek"], by_ref)
        peek = by_ref[refs["peek"]]
        fetch = by_ref[refs["fetch"]]

        self.assertEqual(fetch["status"], "unknown")
        self.assertNotIn("code", fetch)
        self.assertEqual(peek["status"], "not-executed")
        self.assertEqual(peek["name"], "peek")
        self.assertEqual(peek["turnId"], fetch["turnId"])
        self.assertEqual(set(peek),
                         {"callRef", "name", "status", "turnId", "conversationId"})
        self.assertNotIn(refs["peek"], session._calls)
        self.assertEqual(len(page["items"]), 2)
        # The dispatched call still presents its material; the sibling has
        # none, so it does not start a source read.
        self.assertIn("fetch", self.reads)
        self.assertNotIn("peek", self.reads)
        self.assertEqual(self._journal(session_id).read_bytes(), before)

    async def test_serial_unsafe_sibling_is_not_executed_too(self):
        names = ["fetch", "scan"]
        session_id = await self._checkpoint(names)
        session = await self._reopen(session_id, names)
        refs = self._declared(session)

        self.assertEqual(self._facts(session), {
            refs["fetch"]: ("unknown", None),
            refs["scan"]: ("not-executed", None)})
        self.assertNotIn(refs["scan"], session._calls)
        self.assertEqual(session._calls[refs["fetch"]]["status"], "running")

    async def test_parallel_later_group_stays_a_recorded_not_executed(self):
        names = ["fetch", "scan", "peek"]
        limits = {"maxConcurrentTools": 2}
        session_id = await self._checkpoint(names, limits=limits)
        session = await self._reopen(session_id, names, limits=limits)
        refs = self._declared(session)
        later = session._calls[refs["peek"]]

        self.assertEqual(self._facts(session), {
            refs["fetch"]: ("unknown", None),
            refs["scan"]: ("unknown", None),
            refs["peek"]: ("not-executed", None)})
        self.assertIs(later["dispatchStarted"], False)
        self.assertEqual(later["status"], "running")
        self.assertEqual(len(self._page(session)["items"]), 3)

    async def test_recovery_writes_the_sibling_receipt(self):
        names = ["fetch", "peek"]
        session_id = await self._checkpoint(names)
        session = await self._reopen(session_id, names)
        refs = self._declared(session)
        self.assertNotIn(refs["peek"], session._calls)

        self.assertTrue(session.recover())

        peek = session._calls[refs["peek"]]
        self.assertEqual(peek["status"], "not-executed")
        self.assertEqual(peek["error"]["code"], "result-unknown")
        self.assertIsNone(peek["prepared"])
        self.assertNotIn("sources", peek)
        self.assertEqual(self._facts(session), {
            refs["fetch"]: ("unknown", "result-unknown"),
            refs["peek"]: ("not-executed", "result-unknown")})
        self.assertEqual(
            [item["callRef"] for item in self._page(session)["items"]].count(
                refs["peek"]), 1)

    async def test_completed_round_matches_its_recorded_calls(self):
        names = ["fetch", "peek"]
        session_id = str(uuid4())
        counted = []

        def execute(context):
            counted.append(context["name"])
            return {"received": context["name"]}

        protocol = ScriptProtocol([
            tool_result(*[(name, '{"q": "v"}') for name in names]),
            text_result("after")])
        session = self._open(protocol, names, session_id, execute)
        submitted = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submitted.wait(),
                         {"status": "completed", "output": "after"})
        refs = self._declared(session)
        before = self._journal(session_id).read_bytes()

        page = self._page(session)
        again = self._page(session)

        self.assertEqual(page, again)
        self.assertEqual(self._journal(session_id).read_bytes(), before)
        self.assertEqual({item["callRef"] for item in page["items"]},
                         set(refs.values()))
        self.assertEqual(len(page["items"]), len(session._calls))
        self.assertEqual({item["status"] for item in page["items"]},
                         {"completed"})
        self.assertTrue(all("prepared" in item for item in page["items"]))
        self.assertEqual(counted, names)
