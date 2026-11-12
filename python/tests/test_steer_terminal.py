"""Unclaimed steer falls back atomically with its original main terminal."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_interactive_channel)
from solaris_agent.session import interactive
from solaris_agent.storage.journal import MAX_RECORD_BYTES
from solaris_agent.util import time as time_util

from . import test_delivery
from .fakes import FakeProtocol, PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, text_result,
                              tool_result)
from .test_interactive import GatedProtocol
from .test_steer_admission import ReentrantClock


class FailFirstProtocol(GatedProtocol):
    async def _stream(self):
        first = self.calls == 1
        self.started.set()
        await self.release.wait()
        if first:
            raise ModelError("invalid-stream")
        yield text_result(self._texts.pop(0))


class SteerTerminalTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-steer-terminal-")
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

    def create(self, protocol, *, limits=None, authorize=None, session_id=None,
               delegation=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, limits=limits, delegation=delegation)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            protocol=protocol, authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server.create_session(
            channel="chat", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def rows(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text().splitlines()]

    def snapshot(self, session):
        return (self.rows(session), dict(session._inputs), dict(session._turns),
                list(session._messages), dict(session._submissions),
                session._stop, session._active)

    async def test_cancel_discard_falls_back_without_discarding_steer(self):
        protocol = GatedProtocol(["next"])
        session = self.create(protocol)
        owner = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        followup = await session.submit(request_id="follow", content="follow")
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        admitted = dict(session._inputs["steer"])
        await session.cancel(queue="discard")
        self.assertEqual(await owner.wait(), {"status": "cancelled"})
        self.assertEqual(await followup.wait(),
                         {"status": "discarded", "code": "cancelled"})
        stop = next(row for row in self.rows(session)
                    if any(change["id"] == "stop" for change in row["changes"]))
        fallback = [change["value"] for change in stop["changes"]
                    if change["id"] == "input:steer"]
        self.assertEqual(fallback, [{**admitted, "delivery": "next-turn"}])
        self.assertFalse(any(change["id"].startswith("message:")
                             and change["value"].get("content") == "focus"
                             for change in stop["changes"]))
        protocol.release.set()
        self.assertEqual(await asyncio.wait_for(steer.wait(), 1),
                         {"status": "completed", "output": "next"})
        self.assertNotEqual(session._inputs["owner"]["turnId"],
                            session._inputs["steer"]["turnId"])

    async def test_cancel_preserve_keeps_interleaved_fifo_and_original_facts(self):
        protocol = GatedProtocol(["f1", "s1", "f2", "s2"])
        session = self.create(protocol)
        await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        submissions, admitted = [], {}
        for request_id, mode in (("f1", "followUp"), ("z-s1", "steer"),
                                 ("f2", "followUp"), ("a-s2", "steer")):
            submissions.append(await session.submit(
                request_id=request_id, content=request_id, mode=mode))
            admitted[request_id] = dict(session._inputs[request_id])
        await session.cancel(queue="preserve")
        stop = next(row for row in self.rows(session)
                    if any(change["id"] == "stop" for change in row["changes"]))
        revisions = [change for change in stop["changes"]
                     if change["id"].startswith("input:")]
        self.assertEqual(revisions, [
            {"id": "input:" + key,
             "value": {**admitted[key], "delivery": "next-turn"}}
            for key in ("z-s1", "a-s2")])
        protocol.release.set()
        for submission in submissions:
            self.assertEqual((await asyncio.wait_for(submission.wait(), 1))["status"],
                             "completed")
        self.assertEqual([turn["requestId"] for turn in session._turns.values()],
                         ["owner", "f1", "z-s1", "f2", "a-s2"])
        self.assertEqual([message["content"] for message in session._messages
                          if message["role"] == "user"],
                         ["question", "f1", "z-s1", "f2", "a-s2"])
        for key, original in admitted.items():
            for field in ("acceptedAt", "branchId", "content", "requestId"):
                self.assertEqual(session._inputs[key][field], original[field])

    async def test_business_failure_falls_back_and_advances_original_fifo(self):
        protocol = FailFirstProtocol(["first", "second"])
        session = self.create(protocol)
        owner = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        follow = await session.submit(request_id="follow", content="follow")
        first = await session.submit(request_id="z-first", content="first", mode="steer")
        second = await session.submit(request_id="a-second", content="second", mode="steer")
        protocol.release.set()
        self.assertEqual(await asyncio.wait_for(owner.wait(), 1),
                         {"status": "failed", "code": "invalid-stream", "retryable": False})
        self.assertEqual(await follow.wait(),
                         {"status": "discarded", "code": "invalid-stream"})
        for submission, output in ((first, "first"), (second, "second")):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                             {"status": "completed", "output": output})
        terminal = next(row for row in self.rows(session)
                        if any(change["id"].startswith("turn:")
                               and change["value"].get("code") == "invalid-stream"
                               for change in row["changes"]))
        self.assertEqual([change["id"] for change in terminal["changes"]
                          if change["value"].get("delivery") == "next-turn"],
                         ["input:z-first", "input:a-second"])
        self.assertEqual([turn["requestId"] for turn in session._turns.values()],
                         ["owner", "z-first", "a-second"])

    async def test_blocked_turn_stays_pending_then_resumes_the_same_turn(self):
        decisions = {"execute": None}
        protocol = FakeProtocol(text="next")
        session = self.create(protocol, authorize=lambda access:
                              decisions.get(access["action"], True))
        owner = await session.submit(request_id="owner", content="question")
        self.assertEqual(await owner.wait(),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        turn_id = session._journal.records["input:owner"]["turnId"]
        before = self.snapshot(session)
        # 阻断期间不派发:execute 不可确认时 recover 也不续行,一个字节不写。
        with self.assertRaises(ServiceError) as raised:
            session.recover()
        self.assertEqual(raised.exception.code, "authorization-unavailable")
        self.assertEqual(self.snapshot(session), before)
        self.assertEqual(protocol.calls, 0)
        # 放行后按 D5 续行原 turn:不是恒真的返回值,而是真实终态与派发。
        decisions["execute"] = True
        self.assertTrue(session.recover())
        self.assertEqual(await asyncio.wait_for(owner.wait(), 1),
                         {"status": "completed", "output": "next"})
        self.assertEqual(await asyncio.wait_for(steer.wait(), 1),
                         {"status": "completed", "output": "next"})
        self.assertEqual(session._journal.records["input:owner"]["turnId"],
                         turn_id)
        self.assertEqual(session._journal.records["input:steer"]["turnId"],
                         turn_id)
        self.assertEqual(list(session._turns), [turn_id])
        self.assertEqual(session._turns[turn_id]["status"], "completed")
        # 续行只派发一轮:待派发的 next-step 在轮首并入同一 turn,不是另起 turn。
        self.assertEqual(protocol.calls, 1)
        self.assertEqual([message["content"] for message in session._messages
                          if message["role"] == "user"], ["question", "focus"])
        self.assertEqual(
            [message["content"]
             for message in protocol.requests[0]["payload"]["messages"]
             if message["role"] == "user"], ["question", "focus"])
        self.assertEqual(session._inputs["steer"]["delivery"], "claimed")

    async def test_cold_recover_before_and_after_terminal_does_not_duplicate(self):
        for terminal_saved in (False, True):
            with self.subTest(terminal_saved=terminal_saved):
                protocol = GatedProtocol(["unused"])
                session = self.create(protocol)
                await session.submit(request_id="owner", content="question")
                await asyncio.wait_for(protocol.started.wait(), 1)
                await session.submit(request_id="steer", content="focus", mode="steer")
                admitted = dict(session._inputs["steer"])
                if terminal_saved:
                    with mock.patch.object(interactive, "pump"):
                        await session.cancel()
                await self.server.close()
                self.server = None
                cold_protocol = FakeProtocol(text="recovered")
                cold = self.create(cold_protocol, session_id=session.session_id)
                steer = await cold.submit(request_id="steer", content=None)
                before = self.rows(cold)
                self.assertEqual(cold_protocol.calls, 0)
                self.assertEqual(cold._inputs["steer"], {
                    **admitted, **({"delivery": "next-turn"} if terminal_saved else {})})
                self.assertEqual(self.rows(cold), before)
                self.assertTrue(cold.recover())
                self.assertEqual(await asyncio.wait_for(steer.wait(), 1),
                                 {"status": "completed", "output": "recovered"})
                before = self.rows(cold)
                self.assertFalse(cold.recover())
                self.assertEqual(self.rows(cold), before)
                self.assertEqual(cold_protocol.calls, 1)
                fallbacks = [change for row in before for change in row["changes"]
                             if change["id"] == "input:steer"
                             and change["value"].get("delivery") == "next-turn"
                             and change["value"]["status"] == "queued"]
                self.assertEqual(len(fallbacks), 1)
                self.assertEqual([message["content"] for message in cold._messages
                                  if message["role"] == "user"], ["question", "focus"])
                await self.server.close()
                self.server = None

    async def test_expired_fallback_keeps_deadline_without_turn_or_message(self):
        clock = ReentrantClock()
        time_util.use_clock(clock)
        protocol = GatedProtocol(["unused"])
        session = self.create(protocol, limits={"timeoutMs": 1000})
        await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        admitted = dict(session._inputs["steer"])
        clock.advance(1500)
        await session.cancel()
        self.assertEqual(await steer.wait(), {"status": "discarded", "code": "deadline"})
        self.assertEqual(session._inputs["steer"]["deadlineAt"], admitted["deadlineAt"])
        self.assertNotIn("turnId", session._inputs["steer"])
        self.assertEqual(len(session._turns), 1)
        self.assertEqual(protocol.calls, 1)
        self.assertFalse(any(message.get("content") == "focus"
                             for message in session._messages))
        stop = next(row for row in self.rows(session)
                    if any(change["id"] == "stop" for change in row["changes"]))
        self.assertIn({"id": "input:steer", "value": {
            **admitted, "delivery": "next-turn"}}, stop["changes"])

    def submit_sync(self, session, request_id):
        coroutine = session.submit(request_id=request_id, content=request_id,
                                   mode="steer")
        try:
            with self.assertRaises(StopIteration) as returned:
                coroutine.send(None)
            return returned.exception.value
        finally:
            coroutine.close()

    async def test_claimed_members_settle_together_while_pending_falls_back(self):
        first_gate, second_gate = asyncio.Event(), asyncio.Event()
        parent = Lane([(first_gate, text_result("obsolete")),
                       (second_gate, text_result("late")), text_result("next")])
        session = self.create(RouterProtocol({PARENT_MARKER: parent}))
        owner = await session.submit(request_id="owner", content="question")
        await test_delivery.DeliveryTests._eventually(lambda: parent.streams == 1)
        claimed = await session.submit(request_id="claimed", content="claimed", mode="steer")
        first_gate.set()
        await test_delivery.DeliveryTests._eventually(lambda: parent.streams == 2)
        pending = await session.submit(request_id="pending", content="pending", mode="steer")
        await session.cancel()
        for submission in (owner, claimed):
            self.assertEqual(await submission.wait(), {"status": "cancelled"})
        self.assertEqual(await asyncio.wait_for(pending.wait(), 1),
                         {"status": "completed", "output": "next"})
        self.assertEqual(session._journal.records["stop"]["requestId"], "owner")
        self.assertEqual(session._inputs["claimed"]["delivery"], "claimed")
        self.assertEqual(len(session._turns), 2)
        self.assertIsNone(claimed._task)
        self.assertTrue(owner._task.done())

    async def test_child_terminal_clock_reentry_is_in_the_same_stop_batch(self):
        parent_gate, child_gate = asyncio.Event(), asyncio.Event()
        parent = Lane([create_call("probe"), (parent_gate, text_result("late")),
                       text_result("next")])
        child = Lane([(child_gate, tool_result(("end", '{"answer":"late"}')))])
        session = self.create(RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}),
                              delegation=DELEGATION)
        await session.submit(request_id="owner", content="question")
        await test_delivery.DeliveryTests._eventually(
            lambda: parent.streams == 2 and child.streams == 1)
        clock = ReentrantClock()
        time_util.use_clock(clock)
        injected = []

        def admit():
            injected.append(self.submit_sync(session, "late-steer"))

        # The first now is the stop timestamp; the next belongs to the actual
        # working child's terminal. Fallback must select after both callbacks.
        clock.callback = lambda: setattr(clock, "callback", admit)
        await session.cancel()
        self.assertEqual(len(injected), 1)
        stop = next(row for row in self.rows(session)
                    if any(change["id"] == "stop" for change in row["changes"]))
        revisions = [change for change in stop["changes"]
                     if change["id"] == "input:late-steer"]
        self.assertEqual(len(revisions), 1)
        self.assertEqual((revisions[0]["value"]["status"],
                          revisions[0]["value"]["delivery"]), ("queued", "next-turn"))
        self.assertNotIn("turnId", revisions[0]["value"])
        self.assertEqual(await asyncio.wait_for(injected[0].wait(), 1),
                         {"status": "completed", "output": "next"})

    async def test_discard_clock_reentry_is_not_lost_or_written_twice(self):
        protocol = GatedProtocol(["next"])
        session = self.create(protocol)
        await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        await session.submit(request_id="follow", content="follow")
        clock = ReentrantClock()
        time_util.use_clock(clock)
        injected = []

        def admit():
            injected.append(self.submit_sync(session, "late-steer"))

        clock.callback = lambda: setattr(clock, "callback", admit)
        await session.cancel()
        stop = next(row for row in self.rows(session)
                    if any(change["id"] == "stop" for change in row["changes"]))
        revisions = [change["value"] for change in stop["changes"]
                     if change["id"] == "input:late-steer"]
        self.assertEqual(len(revisions), 1)
        self.assertEqual(revisions[0]["delivery"], "next-turn")
        self.assertEqual(revisions[0]["status"], "queued")
        protocol.release.set()
        self.assertEqual(await asyncio.wait_for(injected[0].wait(), 1),
                         {"status": "completed", "output": "next"})

    async def test_real_journal_refuses_stop_and_all_fallback_revisions_atomically(self):
        protocol = GatedProtocol(["unused"])
        session = self.create(protocol)
        owner = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        for key in ("s1", "s2"):
            await session.submit(request_id=key, mode="steer",
                                 content="x" * (MAX_RECORD_BYTES // 2 + 1024))
        before = self.snapshot(session)
        with self.assertRaises(ServiceError) as raised:
            await session.cancel()
        self.assertEqual(raised.exception.code, "record-too-large")
        self.assertEqual(self.snapshot(session), before)
        self.assertFalse(owner._task.done())
        self.assertFalse(owner._done.is_set())
        self.assertEqual([session._inputs[key]["delivery"] for key in ("s1", "s2")],
                         ["next-step", "next-step"])

    async def test_real_journal_refuses_interrupt_without_stop_admission_or_fallback(self):
        protocol = GatedProtocol(["unused"])
        session = self.create(protocol)
        await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        huge = "x" * (MAX_RECORD_BYTES // 2 + 1024)
        await session.submit(request_id="steer", mode="steer", content=huge)
        before = self.snapshot(session)
        with self.assertRaises(ServiceError) as raised:
            await session.interrupt_and_send(request_id="new", content=huge,
                                             queue="discard")
        self.assertEqual(raised.exception.code, "record-too-large")
        self.assertEqual(self.snapshot(session), before)

    async def test_interrupt_capacity_is_rechecked_after_staging_reentry(self):
        protocol = GatedProtocol(["old", "done"])
        session = self.create(protocol, limits={"maxQueuedInputs": 1})
        owner = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        clock = ReentrantClock()
        time_util.use_clock(clock)
        injected = []
        snapshots = []

        def admit():
            injected.append(self.submit_sync(session, "steer"))
            snapshots.append(self.snapshot(session))

        clock.callback = lambda: setattr(clock, "callback", admit)
        with self.assertRaises(ServiceError) as raised:
            await session.interrupt_and_send(request_id="new", content="new",
                                             queue="discard")
        self.assertEqual(raised.exception.code, "queue-full")
        self.assertEqual(self.snapshot(session), snapshots[0])
        self.assertNotIn("new", session._submissions)
        protocol.release.set()
        for submission in (owner, injected[0]):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                             {"status": "completed", "output": "done"})

    async def test_interrupt_discard_keeps_steer_before_new_input_within_capacity(self):
        protocol = GatedProtocol(["steer answer", "new answer"])
        session = self.create(protocol, limits={"maxQueuedInputs": 2})
        await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        follow = await session.submit(request_id="follow", content="follow")
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        new = await session.interrupt_and_send(request_id="new", content="new",
                                               queue="discard")
        self.assertEqual(await follow.wait(), {"status": "discarded", "code": "cancelled"})
        protocol.release.set()
        for submission, output in ((steer, "steer answer"), (new, "new answer")):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                             {"status": "completed", "output": output})
        self.assertEqual([turn["requestId"] for turn in session._turns.values()],
                         ["owner", "steer", "new"])
        stop = next(row for row in self.rows(session)
                    if any(change["id"] == "stop" for change in row["changes"]))
        self.assertEqual(len([change for change in stop["changes"]
                              if change["id"] == "input:steer"]), 1)
        self.assertIn("input:new", [change["id"] for change in stop["changes"]])

    async def test_interrupt_discard_counts_surviving_steer_capacity(self):
        protocol = GatedProtocol(["old", "done"])
        session = self.create(protocol, limits={"maxQueuedInputs": 1})
        owner = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 1)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        before = self.snapshot(session)
        with self.assertRaises(ServiceError) as raised:
            await session.interrupt_and_send(request_id="new", content="new",
                                             queue="discard")
        self.assertEqual(raised.exception.code, "queue-full")
        self.assertEqual(self.snapshot(session), before)
        protocol.release.set()
        expected = {"status": "completed", "output": "done"}
        for submission in (owner, steer):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 1), expected)
