"""Different-id followUp reentry must not open a second running turn."""

import asyncio
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel
from solaris_agent.util import time as time_util

from .fakes import PendingProtocol, PRINCIPAL, PROVIDER


INNER = {"namespace": "people", "id": "owner-b"}
OUTER = {"namespace": "people", "id": "owner-a"}


class ReentrantClock:
    """Fire one synchronous callback on the next staging timestamp."""

    def __init__(self):
        self.current = datetime.fromisoformat("2026-01-01T10:00:00+00:00")
        self.callback = None

    def now(self):
        callback, self.callback = self.callback, None
        if callback is not None:
            callback()
        return self.current

    def advance(self, milliseconds):
        self.current += timedelta(milliseconds=milliseconds)


class TurnSlotReentryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-turn-slot-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.previous_clock = time_util.clock()

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await asyncio.wait_for(self.server.close(), 3)
        finally:
            time_util.use_clock(self.previous_clock)
            self.temp.cleanup()

    def submit_sync(self, session, **parameters):
        coroutine = session.submit(**parameters)
        try:
            with self.assertRaises(StopIteration) as returned:
                coroutine.send(None)
            return returned.exception.value
        finally:
            coroutine.close()

    async def test_reentered_followup_keeps_one_running_turn(self):
        protocol = PendingProtocol()
        self.server = create_agent_server(
            data_dir=self.data_dir,
            channels=[define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions="Chat.",
                limits={"timeoutMs": 5000, "maxQueuedInputs": 4})],
            providers=[PROVIDER], protocol=protocol, authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        clock = ReentrantClock()
        time_util.use_clock(clock)
        nested = []

        def admit_inner():
            clock.advance(25)
            nested.append(self.submit_sync(
                session, request_id="b", content="inner-b",
                submitter=dict(INNER)))

        clock.callback = admit_inner
        outer = await session.submit(
            request_id="a", content="outer-a", submitter=dict(OUTER))
        await asyncio.wait_for(protocol.started.wait(), 2)
        await asyncio.sleep(0)
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(len(session._turns), 1)
        self.assertEqual(session._active, "b")
        self.assertIs(session._submissions["b"], nested[0])
        self.assertIs(session._submissions["a"], outer)
        inner = session._inputs["b"]
        queued = session._inputs["a"]
        self.assertEqual(inner["status"], "accepted")
        self.assertEqual(inner["content"], "inner-b")
        self.assertEqual(inner["submitter"], INNER)
        turn = session._turns[inner["turnId"]]
        self.assertEqual(turn["requestId"], "b")
        self.assertEqual(turn["status"], "running")
        self.assertEqual(queued["status"], "queued")
        self.assertEqual(queued["content"], "outer-a")
        self.assertEqual(queued["submitter"], OUTER)
        self.assertNotIn("turnId", queued)
        self.assertEqual(queued["acceptedAt"],
                         "2026-01-01T10:00:00.025000+00:00")
        self.assertEqual(queued["deadlineAt"],
                         "2026-01-01T10:00:05.025000+00:00")
        self.assertEqual(
            [record["requestId"] for record in session._inputs.values()],
            ["b", "a"])
        self.assertEqual(
            [message["content"] for message in session._messages
             if message["role"] == "user"],
            ["inner-b"])
