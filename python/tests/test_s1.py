"""S1: the turn-level cancel target and the idle wait.

Both entries are wiring, not new stop semantics: naming a turn only changes how
`cancel` resolves its target, and `when_idle` reads the busy criterion `rewind`
already uses. The tests therefore assert the committed facts — the stop batch
itself, a terminal replay, a log that does not move, and a wait that returns
instead of spinning — rather than replaying the stop rules the session-wide
cancel already covers.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_interactive_channel
from solaris_agent.session import branches

from .fakes import (FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER,
                    make_interactive_server)
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, text_result,
                              tool_result)


class GatedProtocol:
    """Protocol double holding each call until released, yielding queued texts."""

    def __init__(self, texts):
        self.calls = 0
        self._texts = list(texts)
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        self.started.set()
        await self.release.wait()
        yield {"type": "result", "text": self._texts.pop(0), "stop": "stop"}


def _execute(decision):
    """Authorize everything except execute, which follows `decision`."""

    def authorize(access):
        return decision if access["action"] == "execute" else True

    return authorize


class _InteractiveCase(unittest.IsolatedAsyncioTestCase):
    """Shared assembly and journal readers for one interactive session."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-s1-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _create(self, protocol, **assembly):
        self.server = make_interactive_server(self.data_dir, protocol, **assembly)
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _create_delegating(self, protocol):
        """Assemble the interactive channel with a child target declared."""
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=DELEGATION)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _batches(self, session):
        """The committed journal rows of one session, each as a change list."""
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line)["changes"]
                for line in path.read_text(encoding="utf-8").splitlines()]

    @staticmethod
    def _values(changes, identifier):
        return [change["value"] for change in changes if change["id"] == identifier]

    def _turn_id(self, session, request_id):
        """The turn an included input was bound to."""
        return session._journal.records["input:" + request_id]["turnId"]

    @staticmethod
    async def _until(predicate, timeout=3.0):
        """Wait for a fact a concurrent path is about to commit."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.01)
        raise AssertionError("condition not reached")


class TurnCancelTests(_InteractiveCase):
    """`cancel(turn_id=...)` resolves its target and keeps the stop batch."""

    async def test_a_named_turn_cancel_commits_the_shared_stop_batch(self):
        """The named turn is the target; the batch behind it is unchanged.

        One batch carries the stop decision naming that turn's input, the
        turn's cancelled terminal and the queued input's discard: the same
        facts a session-wide cancel writes, reached through another target.
        """
        protocol = GatedProtocol(["ignored"])
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        turn_id = self._turn_id(session, "r1")
        self.assertEqual(await session.cancel(turn_id=turn_id),
                         {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(first.wait(), 2),
                         {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(second.wait(), 2),
                         {"status": "discarded", "code": "cancelled"})
        self.assertEqual(protocol.calls, 1, "停止后不再派发模型")
        stop_batch = next(batch for batch in self._batches(session)
                          if any(change["id"] == "stop" for change in batch))
        ids = {change["id"] for change in stop_batch}
        self.assertIn("turn:" + turn_id, ids, "cancelled 终态与停止决定同批")
        self.assertIn("input:r2", ids, "排队输入丢弃与停止决定同批")
        self.assertEqual(self._values(stop_batch, "stop")[0]["requestId"], "r1",
                         "停止决定点名被停 turn 的输入")
        self.assertEqual(session._journal.records["turn:" + turn_id]["status"],
                         "cancelled")
        self.assertEqual(session._journal.records["input:r2"]["status"],
                         "discarded")

    async def test_a_named_terminal_turn_retry_returns_the_original_outcome(self):
        """A lost cancel reply is idempotent: the closed turn answers itself.

        The retry names the first turn after a second one already ran, so a
        resolution that fell through to "the latest input" would stop the new
        turn instead — the unmoved log and the second turn's terminal both rule
        that out.
        """
        protocol = FakeProtocol(texts=["answer-1", "answer-2"])
        session = self._create(protocol)
        await (await session.submit(request_id="r1", content="question-1")).wait()
        first_turn = self._turn_id(session, "r1")
        await (await session.submit(request_id="r2", content="question-2")).wait()
        committed = len(self._batches(session))
        self.assertEqual(await session.cancel(turn_id=first_turn),
                         {"status": "completed", "output": "answer-1"})
        self.assertEqual(len(self._batches(session)), committed, "重试不写记录")
        self.assertEqual(session._journal.records[
            "turn:" + self._turn_id(session, "r2")]["status"], "completed",
            "不波及之后的 turn")
        self.assertEqual(protocol.calls, 2)

    async def test_a_turn_the_main_conversation_does_not_own_is_not_a_target(self):
        """Unknown ids and child turns alike refuse with the existing 409.

        A delegated child turn sits in the same `turns` table as the main turn
        and carries its own requestId, so resolving a turn id without checking
        whose input is bound to it would stop the parent when the caller asked
        about the child.
        """
        protocol = GatedProtocol(["ignored"])
        session = self._create(protocol)
        await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        committed = len(self._batches(session))
        with self.assertRaises(ServiceError) as raised:
            await session.cancel(turn_id=str(uuid4()))
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("nothing-to-cancel", 409))
        self.assertEqual(len(self._batches(session)), committed,
                         "失败不写任何记录")
        self.assertEqual(session._journal.records[
            "turn:" + self._turn_id(session, "r1")]["status"], "running",
            "目标仍开放")
        await self.server.close()
        self.server = None
        gate = asyncio.Event()
        end = tool_result(("end", '{"answer": "ok"}'))
        parent = Lane([create_call("a"), (gate, text_result("done"))])
        child = Lane([(gate, end)])
        delegated = self._create_delegating(
            RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}))
        await delegated.submit(request_id="r1", content="go")
        await self._until(lambda: any(key.startswith("conversation:child:")
                                      for key in delegated._journal.records))
        child_key = next(key for key in delegated._journal.records
                         if key.startswith("conversation:child:"))
        child_turn = delegated._journal.records[child_key]["turnId"]
        main_turn = self._turn_id(delegated, "r1")
        self.assertIn(child_turn, delegated._turns, "child turn 也在 turns 表里")
        with self.assertRaises(ServiceError) as raised:
            await delegated.cancel(turn_id=child_turn)
        self.assertEqual(raised.exception.code, "nothing-to-cancel")
        self.assertEqual(delegated._journal.records["turn:" + main_turn]["status"],
                         "running", "主 turn 不受影响")
        self.assertNotIn("stop", delegated._journal.records)
        gate.set()


class IdleWaitTests(_InteractiveCase):
    """`when_idle()` returns on committed closure and never writes."""

    async def test_an_idle_session_returns_at_once_and_writes_nothing(self):
        session = self._create(FakeProtocol(text="answer"))
        self.assertIsNone(await asyncio.wait_for(session.when_idle(), 2))
        self.assertEqual(len(self._batches(session)), 1,
                         "空闲立即返回,日志零新增")
        await (await session.submit(request_id="r1", content="question-1")).wait()
        committed = len(self._batches(session))
        self.assertIsNone(await asyncio.wait_for(session.when_idle(), 2))
        self.assertEqual(len(self._batches(session)), committed,
                         "已收尾的会话也不写记录")

    async def test_the_wait_follows_an_in_flight_cancel_to_its_settle(self):
        """Started while a turn runs, the wait ends with the stop finalize.

        The provider swallows the cancellation, so the driving task outlives the
        stop batch; the wait returns once that task settles instead of at the
        moment the decision is saved.
        """
        protocol = PendingProtocol(swallow_cancel=True)
        session = self._create(protocol)
        await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        idle = asyncio.create_task(session.when_idle())
        await asyncio.sleep(0.01)
        self.assertFalse(idle.done(), "在途工作未结算前不返回")
        self.assertEqual(await session.cancel(), {"status": "cancelled"})
        self.assertIsNone(await asyncio.wait_for(idle, 2), "取消收尾后不挂起")
        self.assertTrue(protocol.cancelled)
        self.assertEqual(
            session._journal.records["turn:" + self._turn_id(session, "r1")]["status"],
            "cancelled", "迟到结果没有改写停止决定")

    async def test_the_wait_returns_when_remaining_facts_have_no_task(self):
        """A blocked checkpoint is open work without a task behind it.

        Its driving task already returned, and waking the checkpoint is
        `recover`'s job — an idle wait that kept recounting would spin forever,
        which is exactly what the timeout here rules out.
        """
        session = self._create(FakeProtocol(), authorize=_execute(None))
        await (await session.submit(request_id="r1", content="question-1")).wait()
        self.assertTrue(branches.has_open_work(branches.open_work(session)),
                        "blocked 仍是未收尾事实")
        self.assertIsNone(await asyncio.wait_for(session.when_idle(), 2),
                          "没有活动任务可等即返回,不重数到死循环")


if __name__ == "__main__":
    unittest.main()