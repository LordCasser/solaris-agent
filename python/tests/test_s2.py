"""S2-a: the two orthogonal cancel parameters and the preserved queue.

The stop batch is parameterized, not replaced: `scope` decides whether a
schedule's future triggers end with the round, `queue` decides what happens to
the queued next-turn inputs. The tests assert the committed facts — the stop
record carrying the choice, the queue that survives it, the head that starts
by itself, and the recovery that reads the same choice after a crash — because
that is what a restart and a late result actually see.
"""

import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_loop_channel)
from solaris_agent.session import session as session_module
from solaris_agent.session.commit import decorate_timeline
from solaris_agent.util import time as time_util

from .fakes import (FakeProtocol, PRINCIPAL, PROVIDER,
                    make_interactive_server)

LOOP_START = "2026-01-01T10:00:00+00:00"
HOUR_MS = 3600000


class LaneProtocol:
    """Protocol double whose first call is held and whose later calls answer.

    `swallow_cancel` models a provider that ignores cooperative cancellation
    and still yields a result: the saved stop decision must keep winning.
    `ignore_cancel` models one that neither settles nor yields when cancelled,
    so the stop's bounded wait expires with its attempt still pending.
    """

    def __init__(self, *, first_text="late", later_text="answer",
                 swallow_cancel=False, ignore_cancel=False):
        self.calls = 0
        self.requests = []
        self.cancelled = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self._first_text = first_text
        self._later_text = later_text
        self._swallow = swallow_cancel
        self._ignore_cancel = ignore_cancel

    def stream(self, request):
        self.calls += 1
        self.requests.append(request)
        return self._stream(self.calls == 1)

    async def _stream(self, first):
        if not first:
            yield {"type": "result", "text": self._later_text, "stop": "stop"}
            return
        self.started.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.cancelled += 1
            if not (self._swallow or self._ignore_cancel):
                raise
            if self._ignore_cancel:
                # 既不抛出也不产出:任务欠着测试解门,取消期间一直未结算。
                await self.release.wait()
        yield {"type": "result", "text": self._first_text, "stop": "stop"}


class FakeClock:
    """Injectable clock: a settable instant plus timers fired by the test."""

    def __init__(self, start=LOOP_START):
        self.current = datetime.fromisoformat(start)
        self.armed = []

    def now(self):
        return self.current

    def call_later(self, seconds, callback):
        timer = _FakeTimer(self.current + timedelta(seconds=seconds), callback)
        self.armed.append(timer)
        return timer

    def at(self, instant):
        self.current = datetime.fromisoformat(instant)

    def alive(self):
        return [timer for timer in self.armed if not timer.cancelled]

    def fire_due(self):
        live = [timer for timer in self.armed if not timer.cancelled]
        due = [timer for timer in live if timer.at <= self.current]
        self.armed = [timer for timer in self.armed if timer not in due]
        for timer in due:
            timer.callback()
        return len(due)


class _FakeTimer:
    """One armed wake-up: the test fires it once the clock reached its point."""

    def __init__(self, at, callback):
        self.at = at
        self.callback = callback
        self.cancelled = False

    def cancel(self):
        self.cancelled = True


class _Case(unittest.IsolatedAsyncioTestCase):
    """Shared assembly and journal readers."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-s2-")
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

    def _batches(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line)["changes"]
                for line in path.read_text(encoding="utf-8").splitlines()]

    def _changes(self, session):
        return [change for batch in self._batches(session) for change in batch]

    @staticmethod
    def _values(changes, identifier):
        return [change["value"] for change in changes if change["id"] == identifier]


class PreservedQueueTests(_Case):
    """`queue=preserve` keeps the queue, records the intent, and pumps it."""

    async def test_preserve_keeps_queued_inputs_and_a_late_result_cannot_win(self):
        """The choice is durable in the stop record and survives the late result.

        The provider ignores cancellation, so its result lands after the stop
        was saved; the turn keeps its cancelled terminal and the queued input
        is never dropped — neither by the stop batch nor by the finalize that
        follows the abandoned attempt.
        """
        protocol = LaneProtocol(swallow_cancel=True)
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            self.assertEqual(await asyncio.wait_for(
                session.cancel(queue="preserve"), 2), {"status": "cancelled"})
        stop_batch = next(batch for batch in self._batches(session)
                          if any(change["id"] == "stop" for change in batch))
        ids = {change["id"] for change in stop_batch}
        self.assertEqual(self._values(stop_batch, "stop")[0]["queue"], "preserve")
        self.assertNotIn("input:r2", ids, "保留的排队输入不进停止批")
        self.assertEqual(await asyncio.wait_for(first.wait(), 2),
                         {"status": "cancelled"})
        protocol.release.set()
        self.assertTrue(await first._join(2))
        self.assertEqual(await asyncio.wait_for(second.wait(), 2),
                         {"status": "completed", "output": "answer"})
        turn_id = session._journal.records["input:r1"]["turnId"]
        self.assertEqual(session._journal.records["turn:" + turn_id]["status"],
                         "cancelled", "迟到结果不得改写停止决定")
        dropped = [value for value in self._values(self._changes(session),
                                                   "input:r2")
                   if value["status"] == "discarded"]
        self.assertEqual(dropped, [], "任何收尾路径都不得丢弃已要求保留的输入")
        attempts = [change["value"] for change in self._changes(session)
                    if change["id"].startswith("attempt:")]
        self.assertEqual(attempts[0]["status"], "pending",
                         "被停 attempt 的迟到结果不得补成成功")
        self.assertEqual([attempt["status"] for attempt in attempts].count("succeeded"),
                         1, "只有保留的输入那次调用成功")

    async def test_the_preserved_head_starts_after_the_stop_returns(self):
        """The promoted head runs, and the abandoned attempt is the one written off.

        The provider never settles when cancelled, so the stop's bounded wait
        expires with the abandoned attempt still pending, and that attempt is
        recorded as stop-unknown. The promotion runs after that write, and the
        order is load-bearing: the write-off reads the globally latest pending
        attempt, so promoting first would leave the head's own attempt as the
        newest record and nothing would be written off at all.
        """
        protocol = LaneProtocol(ignore_cancel=True)
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.05):
            self.assertEqual(await session.cancel(queue="preserve"),
                             {"status": "cancelled"})
            self.assertEqual(await asyncio.wait_for(second.wait(), 2),
                             {"status": "completed", "output": "answer"})
            history = self._attempt_history(session)
            labelled = [key for key, statuses in history.items()
                        if "stop-unknown" in statuses]
            self.assertEqual(len(labelled), 1,
                             "被放弃的那次调用必须被写为 stop-unknown")
            self.assertEqual(history[labelled[0]], ["pending", "stop-unknown"],
                             "写为 stop-unknown 的是它自己的 pending 前身")
        protocol.release.set()
        self.assertTrue(await first._join(2))
        self.assertEqual(protocol.calls, 2, "保留的输入经第二次模型调用跑完")
        self.assertIn("turnId", session._journal.records["input:r2"])

    def _attempt_history(self, session) -> dict:
        """Every status written per attempt key, in commit order."""
        history = {}
        for batch in self._batches(session):
            for change in batch:
                if change["id"].startswith("attempt:"):
                    error = change["value"].get("error") or {}
                    history.setdefault(change["id"], []).append(
                        error.get("code") or change["value"]["status"])
        return history

    async def test_recovery_disposes_the_queue_by_the_persisted_choice(self):
        """Recovery reads `queue` off the stop record instead of defaulting.

        Two durable shapes reach a finalize after a crash. A stop decision
        committed while its turn is still `running` closes that turn through
        `close_turn`, which must honor the saved choice; a stop committed
        together with the cancelled turn leaves only the queue behind, which
        `recover()` promotes. Either way the preserved input stays queued.
        """
        session_id = str(uuid4())
        self._write_prefix(session_id, turn_status="running")
        self.server = make_interactive_server(self.data_dir,
                                             FakeProtocol(text="fresh"))
        session = self.server.create_session(channel="chat",
                                            session_id=session_id,
                                            principal=PRINCIPAL)
        self.assertTrue(session.recover())
        second = await session.submit(request_id="r2", content="question-2")
        self.assertEqual(await asyncio.wait_for(second.wait(), 2),
                         {"status": "completed", "output": "fresh"})
        discarded = [value for value in
                     self._values(self._changes(session), "input:r2")
                     if value["status"] == "discarded"]
        self.assertEqual(discarded, [], "收尾不得按缺省丢弃已要求保留的输入")
        await self.server.close()
        self.server = None
        reopened = str(uuid4())
        self._write_prefix(reopened, turn_status="cancelled")
        self.server = make_interactive_server(self.data_dir,
                                             FakeProtocol(text="resumed"))
        restored = self.server.create_session(channel="chat",
                                              session_id=reopened,
                                              principal=PRINCIPAL)
        self.assertTrue(restored.recover(), "崩溃在 pump 之前:恢复推进队首")
        again = await restored.submit(request_id="r2", content="question-2")
        self.assertEqual(await asyncio.wait_for(again.wait(), 2),
                         {"status": "completed", "output": "resumed"})

    async def test_a_crash_before_dispatch_keeps_the_preserved_queue(self):
        """An interrupted promotion must not re-apply the default disposal.

        The crash lands after the stop batch promoted the queue head into its
        own turn but before that turn was dispatched, so recovery closes the
        promoted turn — while the saved decision names the input it stopped.
        The choice still governs this finalize: the input queued behind the
        interrupted one is started instead of dropped.
        """
        session_id = str(uuid4())
        self._write_crash_after_promotion(session_id)
        self.server = make_interactive_server(self.data_dir,
                                             FakeProtocol(text="resumed"))
        session = self.server.create_session(channel="chat",
                                             session_id=session_id,
                                             principal=PRINCIPAL)
        self.assertTrue(session.recover())
        interrupted = await session.submit(request_id="r2", content="q2")
        self.assertEqual(
            await asyncio.wait_for(interrupted.wait(), 2),
            {"status": "failed", "code": "result-unknown"},
            "从未派发的晋升 turn 仍按既有分类收尾")
        kept = await session.submit(request_id="r3", content="q3")
        self.assertEqual(await asyncio.wait_for(kept.wait(), 2),
                         {"status": "completed", "output": "resumed"})
        discarded = [value for value in
                     self._values(self._changes(session), "input:r3")
                     if value["status"] == "discarded"]
        self.assertEqual(discarded, [], "崩溃收尾不得按缺省丢弃已要求保留的输入")

    def _write_crash_after_promotion(self, session_id) -> Path:
        """Write the journal prefix a crash right after a promotion leaves.

        The stop decision names `r1` and asks to preserve the queue. The batch
        after it promotes `r2`: its own running turn, its bound input revision
        and its user message. The crash lands before that turn was dispatched,
        so no attempt record exists for it, and `r3` is still queued behind.
        """
        conversation = {"conversationId": "c1", "messageCount": 1,
                        "key": "conversation:main"}
        at = "2026-01-01T00:00:00Z"
        batches = [
            [{"id": "session", "value": {
                "sessionId": session_id, "channel": "chat",
                "kind": "interactive", "owner": PRINCIPAL, "createdAt": at}}],
            [{"id": "conversation:main", "value": conversation},
             {"id": "message:c1:0", "value": {"index": 0, "role": "system",
                                              "content": "Chat briefly."}}],
            [{"id": "input:r1", "value": {"requestId": "r1", "content": "q1",
                                          "status": "accepted",
                                          "acceptedAt": at, "turnId": "t1"}},
             {"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
                                         "status": "running",
                                         "startedAt": at}},
             {"id": "message:c1:1", "value": {"index": 1, "role": "user",
                                              "content": "q1", "turnId": "t1"}},
             {"id": "conversation:main",
              "value": {**conversation, "messageCount": 2}}],
            [{"id": "input:r2", "value": {"requestId": "r2", "content": "q2",
                                          "status": "queued",
                                          "acceptedAt": at}}],
            [{"id": "input:r3", "value": {"requestId": "r3", "content": "q3",
                                          "status": "queued",
                                          "acceptedAt": at}}],
            [{"id": "stop", "value": {"status": "cancelled", "requestId": "r1",
                                      "requestedAt": at, "queue": "preserve"}},
             {"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
                                         "status": "cancelled",
                                         "startedAt": at, "endedAt": at}}],
            [{"id": "input:r2", "value": {"requestId": "r2", "content": "q2",
                                          "status": "accepted",
                                          "acceptedAt": at, "turnId": "t2"}},
             {"id": "turn:t2", "value": {"turnId": "t2", "requestId": "r2",
                                         "status": "running",
                                         "startedAt": at}},
             {"id": "message:c1:2", "value": {"index": 2, "role": "user",
                                              "content": "q2", "turnId": "t2"}},
             {"id": "conversation:main",
              "value": {**conversation, "messageCount": 3}}],
        ]
        return self._write_timeline_prefix(session_id, batches)

    def _write_prefix(self, session_id, *, turn_status) -> Path:
        """Write the journal prefix a crash after the stop batch leaves behind.

        The stop decision asks to preserve the queue; the queued input has no
        turn and the first input keeps its delivery state, exactly as the
        real stop batch writes them.
        """
        conversation = {"conversationId": "c1", "messageCount": 1,
                        "key": "conversation:main"}
        at = "2026-01-01T00:00:00Z"
        batches = [
            [{"id": "session", "value": {
                "sessionId": session_id, "channel": "chat",
                "kind": "interactive", "owner": PRINCIPAL, "createdAt": at}}],
            [{"id": "conversation:main", "value": conversation},
             {"id": "message:c1:0", "value": {"index": 0, "role": "system",
                                              "content": "Chat briefly."}}],
            [{"id": "input:r1", "value": {"requestId": "r1", "content": "q1",
                                          "status": "accepted",
                                          "acceptedAt": at, "turnId": "t1"}}],
            [{"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
                                         "status": turn_status,
                                         "startedAt": at}}],
            [{"id": "input:r2", "value": {"requestId": "r2", "content": "q2",
                                          "status": "queued",
                                          "acceptedAt": at}}],
            [{"id": "stop", "value": {"status": "cancelled", "requestId": "r1",
                                      "requestedAt": at, "queue": "preserve"}}],
        ]
        return self._write_timeline_prefix(session_id, batches)

    def _write_timeline_prefix(self, session_id, batches) -> Path:
        """Keep each crash window, using the current same-batch root format."""
        batches = [batches[0] + batches[1], *batches[2:]]
        records, rows = {}, []
        for seq, batch in enumerate(batches, 1):
            # Inputs use the branch binding written by current admission;
            # these crash fixtures predate that field but model today's log.
            for change in batch:
                if change["id"].startswith("input:"):
                    change["value"]["branchId"] = records["current"]["branchId"]
            changes = decorate_timeline(
                "interactive", records, seq, batch,
                "interactive-start" if seq == 1 else None)
            records.update({change["id"]: change["value"] for change in changes})
            rows.append(json.dumps({"version": 1, "seq": seq, "changes": changes},
                                   ensure_ascii=False) + "\n")
        path = self.data_dir / "chat" / (session_id + ".jsonl")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(rows), encoding="utf-8")
        return path


class LoopScopeTests(unittest.IsolatedAsyncioTestCase):
    """`scope` is observable only on a schedule: it ends future triggers or not."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-s2-loop-")
        self.data_dir = Path(self._temp.name)
        self.clock = FakeClock()
        self._previous = time_util.clock()
        time_util.use_clock(self.clock)
        self.server = None
        self.gate = asyncio.Event()
        self.entered = asyncio.Event()

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        time_util.use_clock(self._previous)
        self._temp.cleanup()

    def _channel(self):
        async def advance(checkpoint, ctx):
            self.entered.set()
            await self.gate.wait()
            ctx.finish({"round": checkpoint["state"]["question"]})

        return define_loop_channel(
            name="tick", version="1", interval_ms=HOUR_MS,
            execute={"configurations": {"ask": {"model": "prov/text",
                                                "instructions": "Ask."}}},
            initial=lambda content: {"question": content}, advance=advance)

    def _create(self):
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[self._channel()],
            providers=[PROVIDER], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=FakeProtocol())
        return self.server.create_session(channel="tick",
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    async def _wait_entered(self):
        await asyncio.wait_for(self.entered.wait(), 1)
        self.entered.clear()

    async def test_current_turn_stops_the_round_and_keeps_the_schedule(self):
        """The round is cancelled, yet the next fixed point still fires.

        Cancelling only the current round cannot end a schedule the caller
        did not ask to end, and a waiting loop has no current round at all:
        that second cancel refuses with the same code an interactive session
        uses when it has no open turn, instead of quietly stopping the timer.
        """
        session = self._create()
        submission = await session.submit(request_id="r1", content="daily")
        await self._wait_entered()
        self.assertEqual(await session.cancel(scope="current-turn"),
                         {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "cancelled"})
        view = session.view()["loop"]
        self.assertEqual(view["status"], "waiting", "调度保留")
        self.assertNotIn("stoppedAt", view)
        self.assertEqual(len(self.clock.alive()), 1, "仍有未来触发")
        self.clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(self.clock.fire_due(), 1)
        await asyncio.sleep(0)
        rounds = [record for record in session._submissions
                  if record.startswith("loop-")]
        self.assertEqual(len(rounds), 1, "下一固定点照常接纳")
        self.gate.set()
        self.assertEqual((await asyncio.wait_for(
            session._submissions[rounds[0]].wait(), 2))["status"], "completed")
        with self.assertRaises(ServiceError) as raised:
            await session.cancel(scope="current-turn")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("nothing-to-cancel", 409), "等待中的 loop 没有当前轮")

    async def test_session_scope_ends_the_future_triggers(self):
        """`scope=session` is the same batch as the default, schedule stop included."""
        session = self._create()
        submission = await session.submit(request_id="r1", content="daily")
        await self._wait_entered()
        self.assertEqual(await session.cancel(scope="session"),
                         {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "cancelled"})
        view = session.view()["loop"]
        self.assertEqual(view["status"], "stopped")
        self.assertTrue(view["stoppedAt"])
        self.assertEqual(self.clock.alive(), [], "缺省语义:未来触发全停")
        self.clock.at("2026-01-01T12:00:00+00:00")
        self.assertEqual(self.clock.fire_due(), 0)
        self.assertEqual(len(session._inputs), 1)


class ExplicitDiscardTests(_Case):
    """`queue=discard` is the default, so it writes no field of its own."""

    async def test_explicit_discard_matches_the_default(self):
        """An explicit `discard` reads like an absent field, so it is not written.

        The stop record's shape is the durable contract; writing `"discard"`
        would make two records mean the same thing, so the value that older
        records already carry by omission stays the only encoding.
        """
        protocol = LaneProtocol()
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        self.assertEqual(await session.cancel(queue="discard"),
                         {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(first.wait(), 2),
                         {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(second.wait(), 2),
                         {"status": "discarded", "code": "cancelled"})
        stop = self._values(self._changes(session), "stop")[0]
        self.assertNotIn("queue", stop, "缺省值不写字段")
        self.assertEqual(protocol.calls, 1, "丢弃后不推进队列")


class StepProtocol:
    """Protocol double that holds chosen calls and answers the others at once.

    `held` names the 1-based call numbers that wait for the test's release;
    the rest answer immediately, so one test can keep a turn open across a
    sequence of other calls.
    """

    def __init__(self, *, held, text="answer"):
        self.calls = 0
        self.held = set(held)
        self.release = asyncio.Event()
        self.waiting = [asyncio.Event() for _ in range(max(held))]
        self._text = text

    def stream(self, _request):
        self.calls += 1
        return self._stream(self.calls)

    async def _stream(self, number):
        if number in self.held:
            self.waiting[number - 1].set()
            await self.release.wait()
        yield {"type": "result", "text": self._text, "stop": "stop"}

    async def wait_call(self, number):
        """Wait until the given call is being held."""
        await asyncio.wait_for(self.waiting[number - 1].wait(), 1)


class InterruptAndSendTests(_Case):
    """S2-b: the admission and the stop decision are one journal batch."""

    async def test_the_new_input_and_the_stop_decision_share_one_batch(self):
        """One batch carries the stop, the old turn's cancelled terminal, the
        new input, and the discarded queue — minus the new input itself.

        The cascade still has to drop the inputs that were queued before the
        decision, so exclusion is not "drop nothing": the sibling admitted
        earlier is discarded and the instruction admitted in this very commit
        is not. The assertion is on the written batch, not only on the
        outcomes, because a `discard` of `x` followed by a fresh admission
        would look the same at `wait()` and only the log distinguishes them.
        """
        protocol = LaneProtocol()
        session = self._create(protocol)
        old = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        waiting = await session.submit(request_id="r2", content="question-2")
        sending = await session.interrupt_and_send(request_id="x",
                                                   content="do this",
                                                   queue="discard")
        self.assertEqual(await asyncio.wait_for(old.wait(), 2),
                         {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(waiting.wait(), 2),
                         {"status": "discarded", "code": "cancelled"})
        self.assertEqual(await asyncio.wait_for(sending.wait(), 2),
                         {"status": "completed", "output": "answer"})
        batches = [batch for batch in self._batches(session)
                   if any(change["id"] == "stop" for change in batch)]
        self.assertEqual(len(batches), 1, "一次 append:只有一个停止批")
        batch = batches[0]
        ids = {change["id"] for change in batch}
        self.assertIn("input:x", ids, "新输入的接纳与停止决定同批")
        self.assertEqual(self._values(batch, "input:x")[0]["status"], "queued")
        self.assertEqual(self._values(batch, "input:r2")[0]["status"],
                         "discarded", "先于决定排队的输入仍被本批丢弃")
        old_turn = session._journal.records["input:r1"]["turnId"]
        self.assertEqual(self._values(batch, "turn:" + old_turn)[0]["status"],
                         "cancelled")
        self.assertEqual(self._values(batch, "stop")[0]["requestId"], "r1")
        dropped = [value for value in self._values(self._changes(session), "input:x")
                   if value["status"] == "discarded"]
        self.assertEqual(dropped, [], "丢弃级联必须排除本次新接纳的输入")
        self.assertEqual(session._journal.records["input:x"]["content"], "do this")

    async def test_a_rejected_admission_saves_nothing_at_all(self):
        """Validation runs before the commit, so a refused input stops nothing.

        The proof is negative and exact: the log gains no line, the old turn is
        still running and no stop record exists. A two-commit implementation
        would have to pass the same test by undoing its first write.
        """
        protocol = LaneProtocol()
        session = self._create(protocol)
        old = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        old_turn = session._journal.records["input:r1"]["turnId"]
        before = len(self._batches(session))
        with self.assertRaises(ServiceError) as raised:
            await session.interrupt_and_send(request_id="temp", content="")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("invalid-input", 400))
        self.assertEqual(len(self._batches(session)), before, "零新增批次")
        self.assertEqual(session._journal.records["turn:" + old_turn]["status"],
                         "running", "旧 turn 保持原执行状态")
        self.assertNotIn("stop", {change["id"] for change in self._changes(session)})
        protocol.release.set()
        self.assertEqual((await asyncio.wait_for(old.wait(), 2))["status"],
                         "completed")

        await self.server.close()
        self.server = None
        protocol = LaneProtocol()
        session = self._create(protocol, limits={"maxQueuedInputs": 1})
        await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        await session.submit(request_id="r2", content="question-2")
        before = len(self._batches(session))
        with self.assertRaises(ServiceError) as raised:
            await session.interrupt_and_send(request_id="x", content="do this",
                                             queue="preserve")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("queue-full", 429))
        self.assertEqual(len(self._batches(session)), before,
                         "容量拒绝同样不留任何记录")
        self.assertNotIn("stop", {change["id"] for change in self._changes(session)})
        sender = await session.interrupt_and_send(request_id="x", content="do this",
                                                  queue="discard")
        self.assertEqual((await asyncio.wait_for(sender.wait(), 2))["status"],
                         "completed", "本批清空队列时容量不足不再成立")

    async def test_replaying_the_idempotency_key_stops_nothing_else(self):
        """A replay returns the original handle and stops nothing else.

        The replay is made while another turn is open, because that is the
        only state where "stop nothing else" is observable: a second decision
        would have a target and would cancel it. A replay that merely returned
        an idle session could pass for the wrong reason.
        """
        protocol = StepProtocol(held={1, 3})
        session = self._create(protocol)
        await session.submit(request_id="r1", content="question-1")
        await protocol.wait_call(1)
        first = await session.interrupt_and_send(request_id="x", content="do this")
        self.assertEqual(await asyncio.wait_for(first.wait(), 2),
                         {"status": "completed", "output": "answer"})
        later = await session.submit(request_id="r2", content="question-2")
        await protocol.wait_call(3)
        before = len(self._batches(session))
        again = await session.interrupt_and_send(request_id="x", content="do this")
        self.assertIs(again, first, "同幂等键返回原 Submission")
        self.assertEqual(len(self._batches(session)), before, "重放不产生批次")
        self.assertEqual(len(self._values(self._changes(session), "stop")), 1,
                         "不得产生第二个停止决定")
        kept = "turn:" + session._journal.records["input:r2"]["turnId"]
        self.assertEqual(session._journal.records[kept]["status"], "running",
                         "重放不得停掉后来那个 turn")
        protocol.release.set()
        self.assertEqual((await asyncio.wait_for(later.wait(), 2))["status"],
                         "completed")

    async def test_an_idle_conversation_degrades_to_a_plain_admission(self):
        """No open turn means nothing to interrupt, so no stop record is written.

        A decision with no target would claim a stop that never happened and
        let the late-result guards reject the new input's own result, so the
        idle shape must be the admission alone.
        """
        protocol = FakeProtocol(text="answer")
        session = self._create(protocol)
        before = len(self._batches(session))
        sending = await session.interrupt_and_send(request_id="x",
                                                  content="do this")
        self.assertEqual(await asyncio.wait_for(sending.wait(), 2),
                         {"status": "completed", "output": "answer"})
        self.assertNotIn("stop", {change["id"] for change in self._changes(session)})
        turn_id = session._journal.records["input:x"]["turnId"]
        self.assertEqual(session._journal.records["input:x"]["status"], "accepted",
                         "空闲形态直接开 turn,不经过队列")
        self.assertEqual(session._journal.records["turn:" + turn_id]["status"],
                         "completed")
        admission = self._batches(session)[before]
        self.assertIn("input:x", {change["id"] for change in admission},
                      "首开批次即接纳批:同批开 turn、写输入与用户消息")
        self.assertIn("turn:" + turn_id, {change["id"] for change in admission})
        messages = [change["value"] for change in admission
                    if change["id"].startswith("message:")]
        self.assertEqual([(value["role"], value["turnId"]) for value in messages],
                         [("user", turn_id)])


class BusinessFailureTests(_Case):
    """A saved `preserve` decision does not excuse a judged failure."""

    async def test_a_business_failure_ignores_a_live_preserve_decision(self):
        """The preserved queue is still dropped when a turn fails on its own.

        The boundary this test guards: a `queue=preserve` decision exempts
        only the turn the decision names, plus the crash finalize that reads
        it because nobody judged that turn. A committed business failure is a
        verdict of its own, so it drops the queue by default even while such a
        decision is still in force and names another input — the preserve
        choice is not a standing permission to keep every later queue.

        The decision here is live rather than replayed: the stop preserved the
        queue and immediately promoted `r2`, whose provider then refuses the
        request (`model-auth`). `r2`'s turn is therefore the one failing while
        the decision names `r1`, and `r3` waits behind it. The discard carries
        the business cause rather than `result-unknown`, which is what a
        crashed outcome would have produced.
        """
        from solaris_agent.errors import ModelError

        class _BusinessFailureProtocol:
            """First call is held for the stop; later calls refuse the request.

            `model-auth` is the provider's verdict about the request, so the
            turn it ends is closed as a business failure — not as an outcome a
            crash lost.
            """

            def __init__(self):
                self.calls = 0
                self.started = asyncio.Event()
                self.release = asyncio.Event()

            def stream(self, _request):
                self.calls += 1
                return self._stream(self.calls == 1)

            async def _stream(self, first):
                if not first:
                    raise ModelError("model-auth")
                self.started.set()
                await self.release.wait()
                yield {"type": "result", "text": "late", "stop": "stop"}

        protocol = _BusinessFailureProtocol()
        session = self._create(protocol)
        first = await session.submit(request_id="r1", content="question-1")
        await asyncio.wait_for(protocol.started.wait(), 1)
        second = await session.submit(request_id="r2", content="question-2")
        third = await session.submit(request_id="r3", content="question-3")
        with mock.patch.object(session_module, "STOP_WAIT_SECONDS", 0.5):
            self.assertEqual(await session.cancel(queue="preserve"),
                             {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(first.wait(), 2),
                         {"status": "cancelled"})
        stop = self._values(self._changes(session), "stop")[0]
        self.assertEqual((stop["requestId"], stop["queue"]), ("r1", "preserve"),
                         "前提:一条点名 r1 的保留决定仍在生效")
        self.assertEqual(await asyncio.wait_for(second.wait(), 2),
                         {"status": "failed", "code": "model-auth", "retryable": False},
                         "r2 是业务失败,不是丢失结局")
        # 先读日志再等句柄:错误实现会让 r3 被当成保留队列而派发,它的句柄
        # 于是永远不会变成 discarded;断言写在前面,失败读起来是"少了哪条
        # 记录",而不是一个等待超时。
        self.assertEqual([value["status"] for value in
                          self._values(self._changes(session), "input:r3")],
                         ["queued", "discarded"],
                         "业务失败批次必须写入 r3 的丢弃版本")
        dropped = self._values(self._changes(session), "input:r3")[-1]
        self.assertEqual(dropped["code"], "model-auth",
                         "丢弃的原因是业务失败本身,不是 result-unknown")
        self.assertEqual(protocol.calls, 2, "保留的决定不得让 r3 也被派发")
        self.assertEqual(await asyncio.wait_for(third.wait(), 2),
                         {"status": "discarded", "code": "model-auth"})


class _IdempotencyMirrorFailureTests(_Case):
    """A committed stop batch answers its own key even when the mirror fails.

    `interrupt_and_send` writes the admission and the stop decision as one
    batch, then mirrors it in memory. Python cannot promise that the mirror is
    infallible the way Rust's in-lock block can, so the journal append and the
    mirror are two steps with the new input's handle registered between them.
    These tests inject the mirror failure and prove the retry reads the
    committed batch instead of committing a second decision.
    """

    async def test_a_failed_mirror_still_answers_the_same_key_idempotently(self):
        """A retry after a mid-commit failure adds no second stop batch.

        The batch is already on disk when the mirror raises, so the instruction
        did enter and the old turn is already cancelled in the log. A retry
        that re-assembled the decision would append a second stop naming
        whichever turn happens to be open then — the state a same-key replay
        must never produce. The handle is registered before the mirror for
        exactly this: the caller still sees the failure, but the retry finds the
        original handle and stops nothing else.
        """
        protocol = StepProtocol(held={1})
        session = self._create(protocol)
        await session.submit(request_id="r1", content="question-1")
        await protocol.wait_call(1)
        registered = {}

        def failing_apply_batch(session, _batch):
            registered.update(session._submissions)
            raise RuntimeError("injected mirror failure")

        with mock.patch.object(type(session), "_apply_batch", failing_apply_batch):
            with self.assertRaises(RuntimeError):
                await session.interrupt_and_send(request_id="x", content="do this")
        self.assertEqual(len(self._values(self._changes(session), "stop")), 1,
                         "批已落盘:停止决定在失败前就已是事实")
        self.assertEqual(session._journal.records["input:x"]["content"], "do this",
                         "失败的是镜像,不是落盘:指令已经进入")

        again = await session.interrupt_and_send(request_id="x", content="do this")
        self.assertEqual(len(self._values(self._changes(session), "stop")), 1,
                         "同键重试不得写第二份停止批")
        self.assertIs(again, registered["x"],
                      "重放返回镜像失败时就已登记的那个句柄,不是新建的")


if __name__ == "__main__":
    unittest.main()