"""The `replay` declaration decides when a call is marked running.

`define_tool(..., replay="safe"|"unsafe")` declares whether a repeated
dispatch of the same call is externally safe. That declaration decides the
fact a crash leaves behind, so the crash image here is the fsynced journal
read at the instant the dispatch is about to leave the process: the receipt
is not there yet. Reopening that prefix is what a crash inside the handler
leaves.

- `unsafe` (the default): the call was committed as `running` before the
  dispatch, so the reopened session reads it as a dispatched call whose
  outcome is unconfirmed.
- `safe`: nothing was committed, so the reopened call has no fact at all and
  recovery closes it as one that certainly did not run.

Neither tier is dispatched again: recovery only settles what the crash left,
and a repeated input returns that settled result. The `unsafe` shape already
held under the old implementation; the `safe` shape did not — it closed as a
dispatched, unconfirmed call — which is why the safe test is the
red-before-green evidence for this change.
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

        The cut is taken where the first call's dispatch leaves the process:
        after every pre-dispatch commit this implementation writes and before
        the host action and its receipt. A crash there leaves that prefix.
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
        # the call, but no call fact exists yet.
        self.assertNotIn(ref, session._calls)
        self.assertEqual(self._facts(session), {})

        self.assertTrue(session.recover())
        self.assertEqual((counted, protocol.calls), ([], 0))
        self.assertEqual(self._facts(session), {ref: ("not-executed", "result-unknown")})
        self.assertEqual(session._calls[ref]["status"], "not-executed")
        self.assertEqual(len(self._receipts(session, ref)), 1)
        self.assertFalse(session.recover())
        await self._settled(session, protocol, counted)

    async def test_a_mixed_batch_leaves_each_call_its_own_crash_fact(self):
        """One declaration, one crash: the tiers split by their own promise."""
        session_id = await self._crash_image("fetch", "peek")
        session, protocol, counted = await self._reopen(session_id, ["fetch", "peek"])
        refs = self._declared(session)

        self.assertEqual(set(refs), {"fetch", "peek"})
        self.assertEqual(self._facts(session), {refs["fetch"]: ("unknown", None)})
        self.assertNotIn(refs["peek"], session._calls)

        self.assertTrue(session.recover())
        self.assertEqual((counted, protocol.calls), ([], 0))
        self.assertEqual(self._facts(session),
                         {refs["fetch"]: ("unknown", "result-unknown"),
                          refs["peek"]: ("not-executed", "result-unknown")})
        self.assertEqual([session._calls[refs[name]]["status"]
                          for name in ("fetch", "peek")],
                         ["failed", "not-executed"])
        for ref in refs.values():
            self.assertEqual(len(self._receipts(session, ref)), 1)
        await self._settled(session, protocol, counted)

    async def test_a_stop_inside_a_safe_dispatch_keeps_its_closure(self):
        """A safe call has no pre-dispatch fact for a late result to rewrite."""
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
                                    parameters=PARAMETERS, replay="safe",
                                    execute=execute)])
        session = self.server.create_session(channel="chat", session_id=session_id,
                                             principal=PRINCIPAL)
        submitted = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        self.assertEqual(await self._cancel(session), {"status": "cancelled"})
        release.set()
        self.assertTrue(await session._submissions["r1"].join(2.0))
        self.assertEqual(await submitted.wait(), {"status": "cancelled"})

        ref = self._declared(session)["peek"]
        # The stop batch paired the call as never executed because nothing
        # was registered; the late result neither rewrites it nor pairs twice.
        self.assertEqual(session._calls[ref]["status"], "not-executed")
        self.assertEqual(self._facts(session), {ref: ("not-executed", "cancelled")})
        self.assertEqual(len(self._receipts(session, ref)), 1)
        self.assertEqual(counted, [ref])


if __name__ == "__main__":
    unittest.main()
