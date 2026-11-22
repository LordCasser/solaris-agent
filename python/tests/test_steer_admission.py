"""External steer admission through the public Session API, without claim."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.core.conversation import inbox
from solaris_agent.core.conversation.delegation import wait_graph
from solaris_agent.storage.journal import MAX_RECORD_BYTES
from solaris_agent.util import time as time_util

from .fakes import (FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER,
                    make_interactive_server)
from .test_queue_expiry import FakeClock


class ReentrantClock(FakeClock):
    """Run one synchronous host callback at the next staging timestamp."""

    callback = None

    def now(self):
        callback, self.callback = self.callback, None
        if callback is not None:
            callback()
        return super().now()


class SteerAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-steer-")
        self.data_dir = Path(self.temp.name)
        self.server = None
        self.actions = []
        self.decisions = {}
        self.previous_clock = time_util.clock()

    async def asyncTearDown(self):
        try:
            if self.server is not None:
                await asyncio.wait_for(self.server.close(), 3)
        finally:
            time_util.use_clock(self.previous_clock)
            self.temp.cleanup()

    def authorize(self, access):
        self.actions.append(access["action"])
        return self.decisions.get(access["action"], True)

    def create(self, protocol, *, limits=None, session_id=None):
        self.server = make_interactive_server(
            self.data_dir, protocol, authorize=self.authorize, limits=limits)
        return self.session("chat", session_id=session_id)

    def session(self, channel, *, session_id=None):
        return self.server.create_session(
            channel=channel, session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def path(self, session):
        return (self.data_dir / session.channel.name
                / (session.session_id + ".jsonl"))

    def snapshot(self, session):
        return (session._journal.seq, self.path(session).read_bytes(),
                dict(session._journal.records), dict(session._inputs),
                dict(session._turns), list(session._messages),
                dict(session._submissions), session._active)

    async def rejected(self, session, code, status, **parameters):
        before = self.snapshot(session)
        with self.assertRaises(ServiceError) as raised:
            await session.submit(**parameters)
        self.assertEqual((raised.exception.code, raised.exception.status),
                         (code, status))
        self.assertEqual(self.snapshot(session), before)

    def submit_sync(self, session, **parameters):
        coroutine = session.submit(**parameters)
        try:
            with self.assertRaises(StopIteration) as returned:
                coroutine.send(None)
            return returned.exception.value
        finally:
            coroutine.close()

    async def test_busy_steer_is_durable_unbound_and_only_notifies(self):
        protocol = PendingProtocol()
        session = self.create(protocol, limits={"timeoutMs": 60000})
        original = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        turn_id = session._inputs["owner"]["turnId"]
        before = self.snapshot(session)
        waiter = asyncio.create_task(wait_graph.watch(session, None))
        await asyncio.sleep(0)
        self.assertEqual(len(session._waiters), 1)
        self.actions.clear()
        clock = FakeClock()
        time_util.use_clock(clock)
        original_notify = wait_graph.notify

        def notify_after_commit(owner):
            durable = json.loads(self.path(owner).read_text().splitlines()[-1])
            record = next(change["value"] for change in durable["changes"]
                          if change["id"] == "input:steer")
            self.assertEqual(owner._inputs["steer"], record)
            self.assertIn("steer", owner._submissions)
            original_notify(owner)

        with mock.patch.object(inbox, "deliver", wraps=inbox.deliver) as delivery:
            with mock.patch.object(wait_graph, "notify",
                                   side_effect=notify_after_commit):
                pending = await session.submit(
                    request_id="steer", content="focus", mode="steer")
        await asyncio.wait_for(waiter, 2)
        self.assertEqual(delivery.call_args.args, (inbox.NEXT_STEP,))
        self.assertNotIn("authorize", delivery.call_args.kwargs)
        record = session._journal.records["input:steer"]
        self.assertEqual(record, {
            "requestId": "steer", "content": "focus", "status": "queued",
            "acceptedAt": "2026-01-01T10:00:00+00:00",
            "deadlineAt": "2026-01-01T10:01:00+00:00",
            "branchId": session._inputs["owner"]["branchId"],
            "delivery": "next-step"})
        self.assertIs(session._submissions["steer"], pending)
        self.assertEqual(session._turns, before[4])
        self.assertEqual(session._messages, before[5])
        self.assertEqual(session.conversation["messageCount"], len(before[5]))
        self.assertEqual(session._active, "owner")
        self.assertIsNone(pending._task)
        self.assertIsNotNone(original._task)
        self.assertFalse(original._task.done())
        self.assertEqual(session._turns[turn_id]["status"], "running")
        self.assertNotIn("stop", session._journal.records)
        self.assertEqual((protocol.calls, protocol.cancelled), (1, False))
        # F12:新 ID steer 的接纳边界记录 submit 门,replay 段不再发动作。
        self.assertEqual(self.actions, ["submit"])
        for parameters, code, status in (
                ({"request_id": [], "content": "focus"},
                 "invalid-request-id", 400),
                ({"request_id": "empty", "content": ""}, "invalid-input", 400),
                ({"request_id": "bad-branch", "content": "focus",
                  "branch_id": []}, "invalid-branch-id", 400),
                ({"request_id": "stale", "content": "focus",
                  "branch_id": "other"}, "stale-branch", 409)):
            await self.rejected(session, code, status, mode="steer", **parameters)

    async def test_idle_steer_uses_the_ordinary_start_batch(self):
        protocol = FakeProtocol(text="reply")
        session = self.create(protocol)
        with mock.patch.object(inbox, "deliver", wraps=inbox.deliver) as delivery:
            submission = await session.submit(
                request_id="steer", content="question", mode="steer")
        self.assertEqual(delivery.call_args.args, (inbox.NEXT_TURN,))
        record = session._inputs["steer"]
        self.assertEqual(record["status"], "accepted")
        self.assertNotIn("delivery", record)
        self.assertNotIn("targetTurnId", record)
        batch = json.loads(self.path(session).read_text().splitlines()[-1])
        values = {change["id"]: change["value"]
                  for change in batch["changes"]}
        self.assertIn("turn:" + record["turnId"], values)
        messages = [value for key, value in values.items()
                    if key.startswith("message:")]
        self.assertEqual([(entry["role"], entry["content"], entry["turnId"])
                          for entry in messages],
                         [("user", "question", record["turnId"])])
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                         {"status": "completed", "output": "reply"})
        self.assertEqual(protocol.calls, 1)

    async def test_turn_closing_during_staging_relocates_steer_to_idle_start(self):
        protocol = PendingProtocol(text="late provider result")
        session = self.create(protocol, limits={"timeoutMs": 60000})
        original = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        owner_record = session._inputs["owner"]
        branch_id = owner_record["branchId"]
        clock = ReentrantClock()
        time_util.use_clock(clock)
        closed = []

        sampled = []

        def finish_owner():
            before = timestamps.call_count
            session._complete_turn(original, owner_record, "committed answer",
                                  assistant_text="committed answer")
            # The owner's completion reads the clock for its own terminal.
            # Those samples are not this steer's admission.
            sampled.append(timestamps.call_count - before)
            closed.append(session._journal.seq)

        clock.callback = finish_owner
        with mock.patch.object(clock, "now", wraps=clock.now) as timestamps:
            steer = await session.submit(request_id="steer", content="focus",
                                         mode="steer", branch_id=branch_id)
        self.assertEqual(len(closed), 1)
        self.assertEqual(timestamps.call_count - sampled[0], 2,
                         "relocation must reuse the staged input timestamps")
        record = session._journal.records["input:steer"]
        self.assertEqual(record["status"], "accepted")
        self.assertNotIn("delivery", record)
        self.assertEqual((record["requestId"], record["branchId"],
                          record["acceptedAt"], record["deadlineAt"]),
                         ("steer", branch_id,
                          "2026-01-01T10:00:00+00:00",
                          "2026-01-01T10:01:00+00:00"))
        self.assertNotEqual(record["turnId"], owner_record["turnId"])
        self.assertEqual(session._active, "steer")
        self.assertIsNotNone(steer._task)
        self.assertEqual(session._journal.seq, closed[0] + 1)
        self.assertEqual([entry["content"] for entry in session._messages[1:]],
                         ["question", "committed answer", "focus"])
        self.assertFalse(protocol.cancelled)
        protocol.release.set()
        self.assertTrue(await original._join(2))
        self.assertEqual(await original.wait(),
                         {"status": "completed", "output": "committed answer"})
        self.assertEqual(await asyncio.wait_for(steer.wait(), 2),
                         {"status": "completed", "output": "late provider result"})
        self.assertEqual(session._turns[owner_record["turnId"]]["output"],
                         "committed answer")

    async def test_blocked_and_cold_open_main_turn_keep_steer_pending(self):
        protocol = FakeProtocol()
        self.decisions["execute"] = None
        session = self.create(protocol)
        original = await session.submit(request_id="owner", content="question")
        self.assertEqual(await asyncio.wait_for(original.wait(), 2),
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        await session.submit(request_id="first", content="focus", mode="steer")
        self.assertEqual(session._inputs["first"]["delivery"], "next-step")
        await self.server.close()
        self.server = None
        cold = self.create(protocol, session_id=session.session_id)
        self.assertIsNone(cold._active)
        self.actions.clear()
        messages = list(cold._messages)
        await cold.submit(request_id="second", content="refine", mode="steer")
        self.assertEqual(cold._inputs["second"]["status"], "queued")
        self.assertEqual(cold._inputs["second"]["delivery"], "next-step")
        self.assertNotIn("turnId", cold._inputs["second"])
        self.assertEqual(cold._messages, messages)
        self.assertIsNone(cold._active)
        self.assertEqual((protocol.calls, self.actions), (0, ["submit"]))

    async def test_modes_kind_rejection_and_old_id_current_read(self):
        protocol = FakeProtocol()
        parsed = []

        def initial(content):
            parsed.append(content)
            return {}

        def advance(_state, ctx):
            ctx.finish("done")

        execute = {"configurations": {
            "ask": {"model": "prov/text", "instructions": "Answer."}}}
        channels = [
            define_interactive_channel(name="chat", version="1",
                                       model="prov/text", instructions="Chat."),
            define_generation_channel(name="gen", version="1",
                                      model="prov/text", instructions="Answer."),
            define_workflow_channel(name="flow", version="1", execute=execute,
                                    initial=initial, advance=advance),
            define_loop_channel(name="tick", version="1", interval_ms=3600000,
                                execute=execute, initial=initial,
                                advance=advance)]
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=channels, providers=[PROVIDER],
            protocol=protocol, authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret")
        for kind in ("chat", "gen", "flow", "tick"):
            session = self.session(kind)
            for mode in ("invalid", "followup", None, [], {}):
                await self.rejected(
                    session, "invalid-input", 400, request_id="new",
                    content=None, branch_id=[], mode=mode)
            if kind != "chat":
                await self.rejected(
                    session, "unsupported-capability", 400,
                    request_id="new", content=None, branch_id=[], mode="steer")
            original = await session.submit(
                request_id="original", content="question", mode="followUp")
            result = await asyncio.wait_for(original.wait(), 2)
            before = self.snapshot(session)
            parsed_before = list(parsed)
            calls_before = protocol.calls
            for decision, code, status in ((True, None, None),
                                           (False, "forbidden", 403),
                                           (None, "authorization-unavailable", 503)):
                self.decisions["read"] = decision
                for mode in ("invalid", "steer"):
                    self.actions.clear()
                    parameters = {"request_id": "original", "content": None,
                                  "branch_id": [], "mode": mode}
                    if code is None:
                        repeated = await session.submit(**parameters)
                        self.assertIs(repeated, original)
                        self.assertEqual(await repeated.wait(), result)
                    else:
                        await self.rejected(session, code, status, **parameters)
                    self.assertEqual(self.actions, ["read"])
                    self.assertEqual(self.snapshot(session), before)
                    self.assertEqual((parsed, protocol.calls),
                                     (parsed_before, calls_before))
                    self.assertNotIn("stop", session._journal.records)
            self.decisions.clear()

    async def test_capacity_counts_pending_and_followups_after_reentry(self):
        protocol = PendingProtocol()
        session = self.create(protocol, limits={"maxQueuedInputs": 2})
        await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        await session.submit(request_id="followup", content="later")
        clock = ReentrantClock()
        time_util.use_clock(clock)
        nested = []

        def fill_last_slot():
            nested.append(self.submit_sync(
                session, request_id="inner", content="focus", mode="steer"))

        clock.callback = fill_last_slot
        with self.assertRaises(ServiceError) as raised:
            await session.submit(request_id="outer", content="refine",
                                 mode="steer")
        self.assertEqual((raised.exception.code, raised.exception.status),
                         ("queue-full", 429))
        self.assertEqual(list(session._submissions),
                         ["owner", "followup", "inner"])
        self.assertIs(session._submissions["inner"], nested[0])
        self.assertNotIn("input:outer", session._journal.records)
        self.assertNotIn("delivery", session._inputs["followup"])
        self.assertEqual(session._inputs["inner"]["delivery"], "next-step")
        for mode in ("followUp", "steer"):
            await self.rejected(session, "queue-full", 429, request_id="full",
                                content="too late", mode=mode)
        self.assertEqual((protocol.calls, protocol.cancelled), (1, False))

    async def test_reentrant_same_id_keeps_original_and_rechecks_read(self):
        protocol = PendingProtocol()
        session = self.create(protocol)
        await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        clock = ReentrantClock()
        time_util.use_clock(clock)
        for index, (decision, code, status) in enumerate((
                (True, None, None), (False, "forbidden", 403),
                (None, "authorization-unavailable", 503))):
            request_id = f"same-{index}"
            nested = []
            committed = []

            def admit_same_id():
                nested.append(self.submit_sync(
                    session, request_id=request_id, content="inner",
                    mode="steer"))
                committed.append(self.snapshot(session))

            clock.callback = admit_same_id
            self.decisions["read"] = decision
            self.actions.clear()
            if code is None:
                result = await session.submit(request_id=request_id,
                                              content="outer", mode="steer")
                self.assertIs(result, nested[0])
            else:
                with self.assertRaises(ServiceError) as raised:
                    await session.submit(request_id=request_id,
                                         content="outer", mode="steer")
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 (code, status))
            # F12:外层新 ID 与时钟回调里嵌套的同 ID 新接纳各过一次 submit 门,
            # 外层最终沿 replay 段按当前 read 裁决。
            self.assertEqual(self.actions, ["submit", "submit", "read"])
            self.assertEqual(self.snapshot(session), committed[0])
            self.assertEqual(session._inputs[request_id]["content"], "inner")
            self.assertIs(session._submissions[request_id], nested[0])

    async def test_staging_rechecks_the_original_branch(self):
        protocol = FakeProtocol()
        session = self.create(protocol)
        clock = ReentrantClock()
        time_util.use_clock(clock)
        for index, explicit in enumerate((False, True)):
            current = dict(session._journal.records["current"])
            point = session.safe_points()["items"][0]
            committed = []

            def rewind_during_staging():
                session.rewind(operation_id=f"fork-{index}",
                               point_id=point["pointId"], expected_head=current)
                committed.append(self.snapshot(session))

            clock.callback = rewind_during_staging
            with self.assertRaises(ServiceError) as raised:
                await session.submit(
                    request_id=f"outer-{index}", content="question", mode="steer",
                    **({"branch_id": current["branchId"]} if explicit else {}))
            self.assertEqual((raised.exception.code, raised.exception.status),
                             ("stale-branch", 409))
            self.assertEqual(self.snapshot(session), committed[0])
            self.assertEqual(session._submissions, {})
            self.assertEqual(protocol.calls, 0)

    async def test_real_journal_refusal_publishes_no_input_handle_or_wakeup(self):
        protocol = PendingProtocol()
        session = self.create(protocol)
        await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        waiter = asyncio.Event()
        session._waiters.append(waiter)
        try:
            await self.rejected(
                session, "record-too-large", 413, request_id="oversized",
                content="x" * (MAX_RECORD_BYTES + 1), mode="steer")
            self.assertFalse(waiter.is_set())
            self.assertNotIn("oversized", session._inputs)
            self.assertNotIn("oversized", session._submissions)
            self.assertNotIn("input:oversized", session._journal.records)
            self.assertNotIn("stop", session._journal.records)
            self.assertEqual((protocol.calls, protocol.cancelled), (1, False))
            retry = await session.submit(request_id="oversized", content="small",
                                         mode="steer")
            self.assertIs(session._submissions["oversized"], retry)
            self.assertTrue(waiter.is_set())
            self.assertEqual(session._inputs["oversized"]["delivery"], "next-step")
        finally:
            session._waiters.remove(waiter)
