"""The `replay` declaration decides when a call is marked running.

`define_tool(..., replay="safe"|"unsafe")` declares whether a repeated
dispatch of the same call is externally safe. That declaration decides the
fact a crash leaves behind. Two cuts of the fsynced journal are used:

- at `dispatch.execute`'s entry, before the host callback runs;
- at the first line of the host callback, after that entry and before the
  receipt.

`unsafe` (the default) is committed `running` before the dispatch, so both
cuts reopen as a dispatched call whose outcome is unconfirmed. `safe` writes
nothing before the host callback: the earlier cut has no call fact and
recovery closes it `not-executed` with no prepared snapshot or sources. Once
the callback has been entered, both tiers leave the same shape — dispatched,
result unknown, prepared and sources kept — and `not-executed` is not used.
A stop inside that callback closes `failed`/`cancelled` and keeps the same
materials. Neither tier is dispatched again: recovery only settles what was
left, and a repeated input returns that settled result.
"""

import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import define_tool
from solaris_agent.core.tool import dispatch as dispatch_module
from solaris_agent.session import session as session_module

from .fakes import PRINCIPAL, make_interactive_server
from .test_p0c import ScriptProtocol, text_result, tool_result

PARAMETERS = {"type": "object", "properties": {"q": {"type": "string"}},
              "required": ["q"]}
INSTRUCTIONS = "Read one record at a time."
REPLAY = {"fetch": "unsafe", "peek": "safe"}


def tool(name, counted):
    """One host tool of its declared replay tier, counting its dispatches."""
    def execute(_context):
        counted.append(_context["callRef"])
        return {"received": name}
    return define_tool(name=name, description="Read one record.",
                       parameters=PARAMETERS, replay=REPLAY[name],
                       execute=execute)


class ReplayTierTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-replay-tier-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self._close()
        self._temp.cleanup()

    async def _close(self):
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            await self.server.close()
        self.server = None

    async def _cancel(self, session):
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            return await session.cancel()

    def _open(self, protocol, names, session_id, counted):
        """Assemble one interactive server declaring exactly `names`."""
        self.server = make_interactive_server(
            self.data_dir, protocol, tools=list(names),
            registered=[tool(name, counted) for name in names])
        return self.server.create_session(channel="chat", session_id=session_id,
                                          principal=PRINCIPAL)

    async def _crash_image(self, *names):
        """Run one declaration, then keep the journal as it was at dispatch.

        The cut is the fsynced prefix at `dispatch.execute`'s entry, before
        the host callback. A `safe` call has not been entered yet, so this
        prefix still has no call fact. The after-entry cut is a separate test.
        """
        session_id = str(uuid4())
        path = self.data_dir / "chat" / (session_id + ".jsonl")
        counted = []
        protocol = ScriptProtocol([tool_result(*[(name, '{"q": "v"}') for name in names]),
                                   text_result("after")])
        session = self._open(protocol, names, session_id, counted)
        images = []
        original = dispatch_module.execute

        def capture(definition, context, *, qualify=None):
            if not images:
                images.append(path.read_bytes())
            return original(definition, context, qualify=qualify)

        dispatch_module.execute = capture
        try:
            first = await session.submit(request_id="r1", content="go")
            self.assertEqual(await first.wait(),
                             {"status": "completed", "output": "after"})
        finally:
            dispatch_module.execute = original
        self.assertEqual(len(counted), len(names))
        self.assertEqual(len(images), 1)
        await self._close()
        path.write_bytes(images[0])
        return session_id

    async def _reopen(self, session_id, names):
        """Open the crash image on a server whose tools must never run."""
        counted = []
        protocol = ScriptProtocol([])
        session = self._open(protocol, names, session_id, counted)
        return session, protocol, counted

    def _declared(self, session):
        """name → callRef from the committed assistant declaration."""
        return {call["name"]: call["callRef"] for message in session._messages
                if message["role"] == "assistant"
                for call in message.get("toolCalls", [])}

    @staticmethod
    def _facts(session):
        """callRef → (public status, closing code) of the crashed input."""
        return {item["callRef"]: (item["status"], item.get("code"))
                for item in session.tool_facts(
                    request_id="r1",
                    conversation_id=session.conversation["conversationId"])["items"]}

    @staticmethod
    def _receipts(session, call_ref):
        return [message for message in session._messages
                if message["role"] == "tool" and message.get("callRef") == call_ref]

    async def _settled(self, session, protocol, counted):
        """A repeated input replays the settled result, never a dispatch."""
        replayed = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(replayed.wait(), 1),
                         {"status": "failed", "code": "result-unknown"})
        self.assertEqual((counted, protocol.calls), ([], 0))

    async def test_an_unsafe_call_left_running_reopens_with_an_unconfirmed_outcome(self):
        session_id = await self._crash_image("fetch")
        session, protocol, counted = await self._reopen(session_id, ["fetch"])
        ref = self._declared(session)["fetch"]

        self.assertEqual(session.view()["status"], "running")
        # The call was declared and marked running before the dispatch left:
        # its public fact is a dispatched call whose outcome is unconfirmed.
        self.assertEqual(self._facts(session), {ref: ("unknown", None)})
        self.assertEqual(session._calls[ref]["status"], "running")

        self.assertTrue(session.recover())
        self.assertEqual((counted, protocol.calls), ([], 0))
        self.assertEqual(self._facts(session), {ref: ("unknown", "result-unknown")})
        self.assertEqual(session._calls[ref]["status"], "failed")
        self.assertEqual(len(self._receipts(session, ref)), 1)
        self.assertFalse(session.recover())
        await self._settled(session, protocol, counted)

    async def test_a_safe_call_never_dispatched_reopens_as_not_executed(self):
        session_id = await self._crash_image("peek")
        session, protocol, counted = await self._reopen(session_id, ["peek"])
        ref = self._declared(session)["peek"]

        # Nothing was registered before the dispatch: the declaration names
        # the call, but no call fact exists yet. The public page still
        # reports that declared call as not-executed.
        self.assertNotIn(ref, session._calls)
        self.assertEqual(self._facts(session), {ref: ("not-executed", None)})

        self.assertTrue(session.recover())
        self.assertEqual((counted, protocol.calls), ([], 0))
        self.assertEqual(self._facts(session), {ref: ("not-executed", "result-unknown")})
        settled = session._calls[ref]
        self.assertEqual(settled["status"], "not-executed")
        # Not entered: nothing was prepared or sourced, and recovery must not
        # invent those materials.
        self.assertIsNone(settled["prepared"])
        self.assertNotIn("sources", settled)
        self.assertEqual(len(self._receipts(session, ref)), 1)
        self.assertFalse(session.recover())
        await self._settled(session, protocol, counted)

    async def test_a_mixed_batch_leaves_each_call_its_own_crash_fact(self):
        """One declaration, one crash: the tiers split by their own promise."""
        session_id = await self._crash_image("fetch", "peek")
        session, protocol, counted = await self._reopen(session_id, ["fetch", "peek"])
        refs = self._declared(session)

        self.assertEqual(set(refs), {"fetch", "peek"})
        self.assertEqual(self._facts(session),
                         {refs["fetch"]: ("unknown", None),
                          refs["peek"]: ("not-executed", None)})
        self.assertNotIn(refs["peek"], session._calls)

        self.assertTrue(session.recover())
        self.assertEqual((counted, protocol.calls), ([], 0))
        self.assertEqual(self._facts(session),
                         {refs["fetch"]: ("unknown", "result-unknown"),
                          refs["peek"]: ("not-executed", "result-unknown")})
        self.assertEqual([session._calls[refs[name]]["status"]
                          for name in ("fetch", "peek")],
                         ["failed", "not-executed"])
        pending = session._calls[refs["peek"]]
        self.assertIsNone(pending["prepared"])
        self.assertNotIn("sources", pending)
        for ref in refs.values():
            self.assertEqual(len(self._receipts(session, ref)), 1)
        await self._settled(session, protocol, counted)

    async def test_a_safe_call_that_entered_execute_reopens_as_dispatched(self):
        """A crash after the host callback starts leaves a dispatched call.

        The cut is the fsynced prefix at the first line of the host body:
        the dispatch fact is already durable and the receipt is not.
        """
        session_id = str(uuid4())
        path = self.data_dir / "chat" / (session_id + ".jsonl")
        counted = []
        images = []

        def execute(_context):
            counted.append(_context["callRef"])
            if not images:
                images.append(path.read_bytes())
            return {"received": "peek"}

        self.server = make_interactive_server(
            self.data_dir,
            ScriptProtocol([tool_result(("peek", '{"q": "v"}')),
                            text_result("after")]),
            tools=["peek"],
            registered=[define_tool(name="peek", description="Read one record.",
                                    parameters=PARAMETERS, sources=["rates"],
                                    replay="safe", execute=execute)])
        session = self.server.create_session(channel="chat", session_id=session_id,
                                             principal=PRINCIPAL)
        first = await session.submit(request_id="r1", content="go")
        self.assertEqual(await first.wait(),
                         {"status": "completed", "output": "after"})
        self.assertEqual(counted, [self._declared(session)["peek"]])
        self.assertEqual(len(images), 1)
        await self._close()
        path.write_bytes(images[0])

        session, protocol, counted = await self._reopen(session_id, ["peek"])
        ref = self._declared(session)["peek"]
        self.assertIn(ref, session._calls)
        record = session._calls[ref]
        self.assertEqual(record["status"], "running")
        self.assertEqual(record["prepared"], {"q": "v"})
        self.assertEqual(record["sources"], ["rates"])
        self.assertEqual(self._facts(session), {ref: ("unknown", None)})

        self.assertTrue(session.recover())
        self.assertEqual((counted, protocol.calls), ([], 0))
        settled = session._calls[ref]
        self.assertEqual(settled["status"], "failed")
        self.assertEqual(settled["error"]["code"], "result-unknown")
        self.assertEqual(settled["prepared"], {"q": "v"})
        self.assertEqual(settled["sources"], ["rates"])
        self.assertEqual(self._facts(session), {ref: ("unknown", "result-unknown")})
        self.assertNotIn("not-executed",
                         [status for status, _code in self._facts(session).values()])
        self.assertEqual(len(self._receipts(session, ref)), 1)
        self.assertFalse(session.recover())
        await self._settled(session, protocol, counted)

    async def test_a_stop_inside_a_safe_dispatch_keeps_its_closure(self):
        """A stop inside the host callback closes the call as dispatched."""
        session_id = str(uuid4())
        entered, release = asyncio.Event(), asyncio.Event()
        counted = []

        async def execute(_context):
            counted.append(_context["callRef"])
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
            return {"received": "late"}

        self.server = make_interactive_server(
            self.data_dir,
            ScriptProtocol([tool_result(("peek", '{"q": "v"}')),
                            text_result("after")]),
            tools=["peek"],
            registered=[define_tool(name="peek", description="Read one record.",
                                    parameters=PARAMETERS, sources=["rates"],
                                    replay="safe", execute=execute)])
        session = self.server.create_session(channel="chat", session_id=session_id,
                                             principal=PRINCIPAL)
        submitted = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        self.assertEqual(await self._cancel(session), {"status": "cancelled"})
        release.set()
        self.assertTrue(await session._submissions["r1"]._join(2.0))
        self.assertEqual(await submitted.wait(), {"status": "cancelled"})

        ref = self._declared(session)["peek"]
        # Entered execute: the stop closes failed/cancelled and keeps the
        # prepared snapshot and sources. The late result neither rewrites
        # that closure nor pairs a second receipt. not-executed does not appear.
        record = session._calls[ref]
        self.assertEqual(record["status"], "failed")
        self.assertEqual(record["error"]["code"], "cancelled")
        self.assertEqual(record["prepared"], {"q": "v"})
        self.assertEqual(record["sources"], ["rates"])
        self.assertEqual(self._facts(session), {ref: ("cancelled", "cancelled")})
        facts = session.tool_facts(
            request_id="r1",
            conversation_id=session.conversation["conversationId"])["items"]
        self.assertEqual([item["status"] for item in facts], ["cancelled"])
        self.assertEqual(facts[0]["prepared"], {"value": {"q": "v"}})
        self.assertNotIn("not-executed", [item["status"] for item in facts])
        self.assertEqual(len(self._receipts(session, ref)), 1)
        self.assertEqual(counted, [ref])


if __name__ == "__main__":
    unittest.main()
