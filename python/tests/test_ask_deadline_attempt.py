"""A registered ask attempt is settled when the send never reaches the stream.

`conversation_message` ask registers its pending attempt after the last host
callback and before the provider call. When the original deadline is already
reached at that point, `qualify` raises `ServiceError("deadline")` with zero
provider calls: the registered attempt must take the same failed/deadline
terminal as its input instead of staying pending. A stop that wins after
registration keeps `stop-unknown`, a live ask still succeeds with its own
usage, and a refusal before registration still writes no attempt at all.
"""

import asyncio
import json
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_loop_channel
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, PROVIDER
from .test_ask_turn_quota import AskAwareRouter, attempts_of, end_call
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child)
from .test_loop import FakeClock
from .test_workflow import END_SCHEMA, text_result

START = "2026-01-01T10:00:00+00:00"
STEP = timedelta(hours=1)


def asks_of(session) -> list:
    """The frozen ask request references of one session, in journal order."""
    return [name[len("request:"):] for name, value in session._journal.records.items()
            if name.startswith("request:") and isinstance(value, dict)
            and value.get("purpose") == "ask"]


def ask_pending(records) -> bool:
    """Whether an ask request already carries its registered pending attempt."""
    for name, value in records.items():
        if not name.startswith("request:") or not isinstance(value, dict):
            continue
        if value.get("purpose") != "ask":
            continue
        attempt = records.get("attempt:" + name[len("request:"):] + ":1")
        if isinstance(attempt, dict) and attempt.get("status") == "pending":
            return True
    return False


class AskDeadlineClock(FakeClock):
    """The loop's settable clock, stepping once the ask attempt is pending.

    The step runs inside `now()` so it lands in the synchronous window after
    the attempt's registration and before the dispatch's own `qualify`, which
    is exactly where the original deadline is re-read before the send.
    """

    def __init__(self, start=START):
        super().__init__(start)
        self.session = None
        self.step = timedelta(0)

    def now(self):
        if (self.step and self.session is not None
                and ask_pending(self.session._journal.records)):
            self.current += self.step
            self.step = timedelta(0)
        return super().now()


class AskDeadlineAttemptTests(unittest.IsolatedAsyncioTestCase):
    """Ask registration, pre-send expiry and the terminal it must leave."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-ask-deadline-")
        self.data_dir = Path(self.temp.name)
        self.servers = []
        self.previous_clock = time_util.clock()
        self.clock = AskDeadlineClock()
        time_util.use_clock(self.clock)

    async def asyncTearDown(self):
        try:
            for server in reversed(self.servers):
                await server.close()
        finally:
            time_util.use_clock(self.previous_clock)
            self.temp.cleanup()

    def channel(self, advance, limits=None):
        """One loop channel whose investigation may delegate and ask."""
        return define_loop_channel(
            name="tick", version="1", interval_ms=3600000,
            initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": PARENT_MARKER,
                "end": END_SCHEMA}}},
            delegation=DELEGATION, limits=limits)

    def open(self, channel, protocol, credential=None):
        """One loop session over the fake clock installed for this test."""
        def resolve(*_args):
            if credential is not None:
                credential()
            return "secret"

        server = create_agent_server(
            data_dir=self.data_dir / str(uuid4()), channels=[channel],
            providers=[PROVIDER], protocol=protocol,
            authorize=lambda _access: True, resolve_credential=resolve)
        self.servers.append(server)
        session = server.create_session(channel=channel.name,
                                        session_id=str(uuid4()),
                                        principal=PRINCIPAL)
        self.clock.session = session
        return session

    def lanes(self):
        """The investigation's rounds, its ask, and the target's own answer."""
        return {
            PARENT_MARKER: Lane([create_call("a"), observe_child(),
                                 message_call("ask", "status?"),
                                 end_call("done")]),
            CHILD_MARKER: Lane([end_call("found")]),
        }

    async def test_expired_after_registration_settles_the_ask_attempt(self):
        """The attempt exists, the provider is never called, both fail."""
        self.clock.step = STEP
        protocol = AskAwareRouter(self.lanes())

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        session = self.open(self.channel(advance, {"timeoutMs": 60000}), protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "deadline"})
        [reference] = asks_of(session)
        # 登记过,但派发前的期限判定把它按原编号收成失败,不是 pending。
        [attempt] = attempts_of(session, reference)
        self.assertEqual((attempt["number"], attempt["status"],
                          attempt["error"]["code"]), (1, "failed", "deadline"))
        # provider 对这次 ask 零调用;child 只有自己那轮 answer。
        self.assertEqual(protocol.asks, [])
        self.assertEqual(protocol.lanes[CHILD_MARKER].streams, 1)
        # passthrough 配对保持:调用未执行,按输入收束原因闭合。
        [call] = [value for name, value in session._journal.records.items()
                  if name.startswith("call:")
                  and value.get("name") == "conversation_message"]
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("not-executed", "deadline"))

    async def test_stop_after_registration_keeps_stop_unknown(self):
        """A stop that wins before the result settles the attempt in place."""
        gate = asyncio.Event()
        protocol = AskAwareRouter(self.lanes(), gate=gate)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        session = self.open(self.channel(advance, {"timeoutMs": 60000}), protocol)
        submission = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "cancelled"})
        gate.set()
        [reference] = asks_of(session)
        [attempt] = attempts_of(session, reference)
        self.assertEqual((attempt["status"], attempt["error"]["code"]),
                         ("failed", "stop-unknown"))

    async def test_live_ask_still_succeeds_with_its_own_usage(self):
        """An unexpired, still-authorized ask keeps its success and usage."""
        usage = {"input": 7, "output": 3}
        child = Lane([end_call("found"),
                      {**text_result("ask reply"), "usage": dict(usage)}])
        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("a"), observe_child(),
                                 message_call("ask", "status?"),
                                 end_call("done")]),
            CHILD_MARKER: child,
        })

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        session = self.open(self.channel(advance, {"timeoutMs": 60000}), protocol)
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": {"answer": "done"}})
        [reference] = asks_of(session)
        [attempt] = attempts_of(session, reference)
        self.assertEqual((attempt["status"], attempt.get("usage")),
                         ("succeeded", usage))
        self.assertEqual(child.streams, 2)
        [receipt] = [json.loads(value["content"])
                     for name, value in session._journal.records.items()
                     if name.startswith("message:") and value.get("role") == "tool"
                     and value.get("name") == "conversation_message"]
        self.assertEqual(receipt, {"answer": "ask reply"})
        [row] = [row for row in session.usage()["byPurpose"]
                 if row["purpose"] == "ask"]
        self.assertEqual((row["usage"]["attempts"],
                          row["usage"]["tokens"]["input"]["observed"],
                          row["usage"]["tokens"]["output"]["observed"]),
                         (1, usage["input"], usage["output"]))

    async def test_deadline_before_registration_writes_no_attempt(self):
        """A send refused before the pending record stays zero-attempt."""
        handle = {}
        protocol = AskAwareRouter(self.lanes(), answer="never")

        def expire():
            session = handle.get("session")
            if session is not None and asks_of(session):
                self.clock.current += STEP

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "material"))

        session = self.open(self.channel(advance, {"timeoutMs": 60000}),
                            protocol, credential=expire)
        handle["session"] = session
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "failed", "code": "deadline"})
        [reference] = asks_of(session)
        self.assertEqual(attempts_of(session, reference), [])
        self.assertEqual(protocol.asks, [])


if __name__ == "__main__":
    unittest.main()
