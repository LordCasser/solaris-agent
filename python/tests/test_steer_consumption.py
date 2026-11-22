"""External steer joins the original main turn at a paired step boundary."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_interactive_channel,
                           define_tool)
from solaris_agent.core.conversation.delegation import wait_graph
from solaris_agent.storage.journal import MAX_RECORD_BYTES
from solaris_agent.util import time as time_util

from . import test_delivery
from .fakes import FakeProtocol, PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_ID, PARENT_MARKER,
                              Lane, RouterProtocol, create_call, observe_child,
                              text_result, tool_result)
from .test_interactive import GatedProtocol
from .test_parallel_tools import HeldTools, INDEX_SCHEMA, ordinary_calls
from .test_queue_expiry import FakeClock
from .test_steer_admission import ReentrantClock
from .test_tools import ScriptProtocol


class SteerConsumptionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-steer-claim-")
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

    def create(self, protocol, *, limits=None, tools=(), delegation=None,
               session_id=None, authorize=None):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, limits=limits,
            tools=[tool.name for tool in tools] or None, delegation=delegation)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            registered_tools=tools, protocol=protocol,
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret")
        return self.server.create_session(
            channel="chat", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    async def until(self, predicate):
        await test_delivery.DeliveryTests._eventually(predicate)

    def rows(self, session):
        path = self.data_dir / "chat" / (session.session_id + ".jsonl")
        return [json.loads(line) for line in path.read_text().splitlines()]

    async def test_held_plain_candidate_claims_steer_and_shares_original_turn(self):
        protocol = GatedProtocol(["obsolete", "new answer"])
        session = self.create(protocol)
        original = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        original_input = dict(session._inputs["owner"])
        steer = await session.submit(request_id="steer", content="focus",
                                     mode="steer")
        admitted = dict(session._inputs["steer"])
        self.assertIsNone(steer._task)
        protocol.release.set()
        expected = {"status": "completed", "output": "new answer"}
        self.assertEqual(await asyncio.wait_for(original.wait(), 2), expected)
        self.assertEqual(await asyncio.wait_for(steer.wait(), 2), expected)
        self.assertEqual(len(session._turns), 1)
        self.assertEqual(session._inputs["owner"], original_input)
        claimed = session._inputs["steer"]
        self.assertEqual((claimed["status"], claimed["delivery"],
                          claimed["turnId"]),
                         ("accepted", "claimed", original_input["turnId"]))
        self.assertEqual(claimed["acceptedAt"], admitted["acceptedAt"])
        turn = session._turns[original_input["turnId"]]
        self.assertEqual(turn["requestId"], "owner")
        self.assertEqual(protocol.calls, 2)
        self.assertEqual([entry["content"] for entry in
                          protocol.requests[1]["payload"]["messages"][1:]],
                         ["question", "focus"])
        claim = next(row for row in self.rows(session)
                     if any(change["id"] == "input:steer"
                            and change["value"].get("delivery") == "claimed"
                            for change in row["changes"]))
        self.assertEqual([change["value"]["content"] for change in claim["changes"]
                          if change["id"].startswith("message:")], ["focus"])
        self.assertIn("conversation:main", [change["id"]
                                            for change in claim["changes"]])

    async def test_end_receipt_precedes_claim_without_reusing_its_index(self):
        gate = asyncio.Event()
        lane = Lane([(gate, tool_result(("work", '{"index":0}'))),
                     text_result("revised")])
        protocol = RouterProtocol({PARENT_MARKER: lane})
        work = define_tool(name="work", description="Work.",
                           parameters=INDEX_SCHEMA,
                           execute=lambda _ctx: {"answer": "obsolete"})
        session = self.create(protocol, tools=[work])
        original = await session.submit(request_id="owner", content="question")
        await self.until(lambda: lane.streams == 1)
        steer = await session.submit(request_id="steer", content="focus",
                                     mode="steer")
        gate.set()
        expected = {"status": "completed", "output": "revised"}
        self.assertEqual(await asyncio.wait_for(original.wait(), 2), expected)
        self.assertEqual(await asyncio.wait_for(steer.wait(), 2), expected)
        messages = session._messages
        self.assertEqual([item["role"] for item in messages],
                         ["system", "user", "assistant", "tool", "user",
                          "assistant"])
        self.assertEqual([item["index"] for item in messages], list(range(6)))
        self.assertEqual(session.conversation["messageCount"], 6)
        call = messages[2]["toolCalls"][0]
        self.assertEqual(messages[3]["callRef"], call["callRef"])
        self.assertEqual(messages[4]["content"], "focus")
        saved = session._calls[call["callRef"]]
        self.assertEqual((saved["status"], saved["evidence"]),
                         ("succeeded", {"value": {"answer": "obsolete"}}))
        self.assertEqual(protocol.calls, 2)
        self.assertEqual(len(session._turns), 1)
        self.assertEqual([item["role"] for item in
                          protocol.requests[1]["payload"]["messages"]],
                         ["system", "user", "assistant", "tool", "user"])

    async def test_expired_only_keeps_end_receipt_in_atomic_success_batch(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        gate = asyncio.Event()
        lane = Lane([(gate, text_result("kept"))])
        session = self.create(RouterProtocol({PARENT_MARKER: lane}),
                              limits={"timeoutMs": 60000})
        original = await session.submit(request_id="owner", content="question")
        await self.until(lambda: lane.streams == 1)
        clock.advance(-60000)
        stale = await session.submit(request_id="stale", content="expired", mode="steer")
        clock.advance(60000)
        gate.set()
        self.assertEqual(await asyncio.wait_for(original.wait(), 2),
                         {"status": "completed", "output": "kept"})
        self.assertEqual(await stale.wait(), {"status": "discarded", "code": "deadline"})
        terminal = self.rows(session)[-1]["changes"]
        self.assertFalse(any(change["id"].startswith("call:") for change in terminal))
        messages = [change["value"] for change in terminal
                    if change["id"].startswith("message:")]
        self.assertEqual([item.get("role") for item in messages], ["assistant"])
        self.assertTrue(any(change["id"].startswith("point:") for change in terminal))
        self.assertEqual(lane.streams, 1)

    async def test_end_waiting_for_child_pairs_before_consuming_internal_send(self):
        send_gate = asyncio.Event()

        def send_parent(request):
            parent_id = PARENT_ID.search(request["payload"]["messages"][0]["content"]).group(1)
            return tool_result(("conversation_message", json.dumps({
                "mode": "send", "conversationId": parent_id, "content": "new material"})))

        parent = Lane([create_call("probe"), text_result("obsolete"),
                       text_result("revised")])
        child = Lane([(send_gate, send_parent), tool_result(("end", '{"answer":"child"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self.create(protocol, delegation=DELEGATION)
        original = await session.submit(request_id="owner", content="question")
        await self.until(lambda: parent.streams == 2 and session._waiters)
        send_gate.set()
        self.assertEqual(await asyncio.wait_for(original.wait(), 2),
                         {"status": "completed", "output": "revised"})
        messages = session._messages
        self.assertEqual([message["role"] for message in messages],
                         ["system", "user", "assistant", "tool", "user",
                          "assistant"])
        self.assertNotIn("end", [message.get("name") for message in messages])
        self.assertIn("new material", messages[4]["content"])
        self.assertEqual([message["index"] for message in messages], list(range(6)))
        self.assertEqual(parent.streams, 3)

    async def test_parallel_batch_pairs_all_receipts_before_fifo_steers(self):
        held = HeldTools(2)
        work = define_tool(name="work", description="Work.",
                           parameters=INDEX_SCHEMA, execute=held.execute)
        protocol = ScriptProtocol([ordinary_calls(2), text_result("done")])
        session = self.create(protocol, tools=[work],
                              limits={"maxConcurrentTools": 2})
        original = await session.submit(request_id="owner", content="question")
        for started in held.started:
            await asyncio.wait_for(started.wait(), 2)
        first = await session.submit(request_id="z-first", content="first",
                                     mode="steer")
        second = await session.submit(request_id="a-second", content="second",
                                      mode="steer")
        held.release[1].set()
        await asyncio.wait_for(held.finished[1].wait(), 2)
        self.assertEqual(session._inputs["z-first"]["status"], "queued")
        self.assertEqual([item["role"] for item in session._messages],
                         ["system", "user", "assistant"])
        held.release[0].set()
        expected = {"status": "completed", "output": "done"}
        for submission in (original, first, second):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2), expected)
        self.assertEqual([item["role"] for item in session._messages],
                         ["system", "user", "assistant", "tool", "tool",
                          "user", "user", "assistant"])
        self.assertEqual([item["content"] for item in session._messages[5:7]],
                         ["first", "second"])
        calls = session._messages[2]["toolCalls"]
        self.assertEqual([item["callRef"] for item in session._messages[3:5]],
                         [call["callRef"] for call in calls])
        claims = [row for row in self.rows(session)
                  if any(change["value"].get("delivery") == "claimed"
                         for change in row["changes"])]
        self.assertEqual(len(claims), 1)
        self.assertEqual([change["id"] for change in claims[0]["changes"]
                          if change["id"].startswith("input:")],
                         ["input:z-first", "input:a-second"])
        self.assertEqual((held.order, held.peak, len(session._turns)),
                         ([0, 1], 2, 1))

    async def test_claim_does_not_reset_the_original_tool_quota(self):
        gate = asyncio.Event()
        held = HeldTools(1)
        work = define_tool(name="work", description="Work.",
                           parameters=INDEX_SCHEMA, execute=held.execute)
        lane = Lane([(gate, ordinary_calls(1)), ordinary_calls(1)])
        protocol = RouterProtocol({PARENT_MARKER: lane})
        session = self.create(protocol, tools=[work], limits={"maxToolCalls": 1})
        original = await session.submit(request_id="owner", content="question")
        await self.until(lambda: lane.streams == 1)
        steer = await session.submit(request_id="steer", content="focus",
                                     mode="steer")
        gate.set()
        await asyncio.wait_for(held.started[0].wait(), 2)
        held.release[0].set()
        expected = {"status": "failed", "code": "tool-limit"}
        for submission in (original, steer):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2), expected)
        self.assertEqual(held.order, [0])
        self.assertEqual(len(session._calls), 1)
        self.assertEqual(len(session._turns), 1)
        self.assertEqual(session._inputs["steer"]["delivery"], "claimed")

    async def test_expired_pending_is_discarded_in_the_same_valid_claim_batch(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        protocol = GatedProtocol(["obsolete", "done"])
        session = self.create(protocol, limits={"timeoutMs": 60000})
        original = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        clock.advance(-60000)
        stale = await session.submit(request_id="stale", content="expired",
                                     mode="steer")
        clock.advance(60000)
        valid = await session.submit(request_id="valid", content="focus",
                                     mode="steer")
        protocol.release.set()
        expected = {"status": "completed", "output": "done"}
        self.assertEqual(await asyncio.wait_for(original.wait(), 2), expected)
        self.assertEqual(await asyncio.wait_for(valid.wait(), 2), expected)
        self.assertEqual(await asyncio.wait_for(stale.wait(), 2),
                         {"status": "discarded", "code": "deadline"})
        self.assertNotIn("turnId", session._inputs["stale"])
        claim = next(row for row in self.rows(session)
                     if any(change["id"] == "input:valid"
                            and change["value"].get("delivery") == "claimed"
                            for change in row["changes"]))
        self.assertEqual([change["id"] for change in claim["changes"]
                          if change["id"].startswith("input:")],
                         ["input:stale", "input:valid"])
        self.assertEqual([item["content"] for item in session._messages[1:]],
                         ["question", "focus", "done"])

    async def test_expired_only_interrupt_continues_without_tightening_parent(self):
        from .test_interrupt_in_turn import HeldAnswer
        clock = FakeClock()
        time_util.use_clock(clock)
        protocol = HeldAnswer()
        session = self.create(protocol, limits={"timeoutMs": 60000})
        root = await session.submit(request_id="root", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        turn = session._inputs["root"]["turnId"]
        clock.advance(-60001)
        fix = await session.submit(request_id="fix", mode="interrupt", turn_id=turn, content="expired")
        clock.advance(60001)
        protocol.release.set()
        self.assertEqual(await asyncio.wait_for(root.wait(), 2), {"status": "completed", "output": "fresh"})
        self.assertEqual(await fix.wait(), {"status": "discarded", "code": "deadline"})
        self.assertEqual(session._inputs["fix"]["turnId"], turn)
        self.assertEqual([m["content"] for m in session._messages if m["role"] == "user"], ["question"])
        self.assertEqual(len(protocol.requests), 2)

    async def test_steers_on_both_sides_of_interrupt_keep_physical_order(self):
        from .test_interrupt_in_turn import HeldAnswer
        protocol = HeldAnswer()
        session = self.create(protocol)
        root = await session.submit(request_id="root", content="q")
        await asyncio.wait_for(protocol.started.wait(), 2)
        turn = session._inputs["root"]["turnId"]
        await session.submit(request_id="z", mode="steer", content="first")
        await session.submit(request_id="m", mode="interrupt", turn_id=turn, content="second")
        await session.submit(request_id="a", mode="steer", content="third")
        protocol.release.set()
        await asyncio.wait_for(root.wait(), 2)
        self.assertEqual([m["content"] for m in protocol.requests[1]["payload"]["messages"] if m["role"] == "user"],
                         ["q", "first", "second", "third"])

    async def test_expired_only_does_not_invalidate_the_original_candidate(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        protocol = GatedProtocol(["kept"])
        session = self.create(protocol, limits={"timeoutMs": 60000})
        original = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        clock.advance(-60000)
        stale = await session.submit(request_id="stale", content="expired", mode="steer")
        clock.advance(60000)
        protocol.release.set()
        self.assertEqual(await asyncio.wait_for(original.wait(), 2),
                         {"status": "completed", "output": "kept"})
        self.assertEqual(await asyncio.wait_for(stale.wait(), 2),
                         {"status": "discarded", "code": "deadline"})
        self.assertEqual(protocol.calls, 1)
        self.assertEqual([item["content"] for item in session._messages[1:]],
                         ["question", "kept"])

    async def test_real_claim_size_refusal_publishes_no_partial_members_or_messages(self):
        protocol = GatedProtocol(["obsolete"])
        session = self.create(protocol)
        original = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        steer = await session.submit(request_id="steer", mode="steer",
                                     content="x" * (MAX_RECORD_BYTES // 2 + 65536))
        original_append = session._append
        observed = []

        def append(changes, **options):
            claiming = any(change["value"].get("delivery") == "claimed"
                           for change in changes)
            if not claiming:
                return original_append(changes, **options)
            before = (session._journal.seq, self.rows(session), dict(session._inputs),
                      list(session._messages), dict(session.conversation))
            try:
                return original_append(changes, **options)
            except ServiceError as error:
                self.assertEqual(error.code, "record-too-large")
                self.assertEqual((session._journal.seq, self.rows(session),
                                  dict(session._inputs), list(session._messages),
                                  dict(session.conversation)), before)
                self.assertFalse(steer._done.is_set())
                self.assertIsNone(steer._task)
                observed.append(error.code)
                raise

        with mock.patch.object(session, "_append", side_effect=append):
            protocol.release.set()
            self.assertEqual(await asyncio.wait_for(original.wait(), 2),
                             {"status": "failed", "code": "record-too-large"})
        self.assertEqual(observed, ["record-too-large"])
        self.assertNotIn("turnId", session._inputs["steer"])
        self.assertEqual(len(session._messages), 2)

    async def test_claimed_inputs_share_an_execute_blocked_checkpoint(self):
        protocol = GatedProtocol(["obsolete"])
        executes = []

        def authorize(access):
            if access["action"] == "execute":
                executes.append(access)
                return True if len(executes) == 1 else None
            return True

        session = self.create(protocol, authorize=authorize)
        original = await session.submit(request_id="owner", content="question")
        await asyncio.wait_for(protocol.started.wait(), 2)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        protocol.release.set()
        for submission in (original, steer):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                             {"status": "blocked", "code": "authorization-unavailable"})
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(session._inputs["steer"]["delivery"], "claimed")
        self.assertEqual(len(session._turns), 1)

    async def test_claim_tightens_current_turn_deadline_without_changing_inputs(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        first_gate, second_gate = asyncio.Event(), asyncio.Event()
        lane = Lane([(first_gate, text_result("obsolete")),
                     (second_gate, text_result("late"))])
        protocol = RouterProtocol({PARENT_MARKER: lane})
        session = self.create(protocol, limits={"timeoutMs": 60000})
        original = await session.submit(request_id="owner", content="question")
        await self.until(lambda: lane.streams == 1)
        owner = dict(session._inputs["owner"])
        clock.advance(-1000)
        steer = await session.submit(request_id="steer", content="focus",
                                     mode="steer")
        admitted = dict(session._inputs["steer"])
        clock.advance(1000)
        first_gate.set()
        await self.until(lambda: lane.streams == 2)
        turn = session._turns[owner["turnId"]]
        self.assertEqual(turn["deadlineAt"], admitted["deadlineAt"])
        self.assertEqual(session._inputs["owner"], owner)
        self.assertEqual(session._inputs["steer"]["deadlineAt"],
                         admitted["deadlineAt"])
        self.assertEqual(session._effective_record(owner)["deadlineAt"],
                         admitted["deadlineAt"])
        clock.advance(59000)
        second_gate.set()
        expected = {"status": "failed", "code": "deadline"}
        for submission in (original, steer):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2), expected)

    async def test_parallel_wait_uses_claimed_deadline_and_rejects_late_results(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        gate = asyncio.Event()
        lane = Lane([(gate, text_result("obsolete")), ordinary_calls(3)])
        held = HeldTools(3)
        held.swallow_cancel = True
        work = define_tool(name="work", description="Work.",
                           parameters=INDEX_SCHEMA, execute=held.execute)
        session = self.create(RouterProtocol({PARENT_MARKER: lane}), tools=[work],
                              limits={"timeoutMs": 60000, "maxConcurrentTools": 2})
        original = await session.submit(request_id="owner", content="question")
        await self.until(lambda: lane.streams == 1)
        owner = dict(session._inputs["owner"])
        clock.advance(-59900)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        deadline = session._inputs["steer"]["deadlineAt"]
        clock.advance(59900)
        gate.set()
        for index in (0, 1):
            await asyncio.wait_for(held.started[index].wait(), 2)
        self.assertEqual(session._turns[owner["turnId"]]["deadlineAt"], deadline)
        self.assertEqual(session._inputs["owner"], owner)
        try:
            for submission in (original, steer):
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                                 {"status": "failed", "code": "deadline"})
            self.assertEqual(held.order, [0, 1])
            self.assertFalse(held.started[2].is_set())
            self.assertEqual([call["status"] for call in session._calls.values()],
                             ["failed", "failed", "not-executed"])
            receipts = [item for item in session._messages if item["role"] == "tool"]
            declared = next(item["toolCalls"] for item in session._messages
                            if item.get("toolCalls"))
            self.assertEqual([item["callRef"] for item in receipts],
                             [call["callRef"] for call in declared])
            before = (session._journal.seq, self.rows(session))
        finally:
            for release in held.release:
                release.set()
            await asyncio.wait_for(asyncio.gather(*held.tasks), 2)
        self.assertEqual((session._journal.seq, self.rows(session)), before)

    async def test_shared_parallel_consumer_keeps_child_owner_deadline(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        gate = asyncio.Event()
        executed = []

        def execute(context):
            executed.append(context["arguments"]["index"])
            clock.advance(60000)
            return {}

        work = define_tool(name="work", description="Work.",
                           parameters=INDEX_SCHEMA, execute=execute)
        delegation = {**DELEGATION, "targets": {"probe": {
            **DELEGATION["targets"]["probe"], "tools": ["work"]}}}
        parent = Lane([(gate, text_result("obsolete")), create_call("probe"),
                       text_result("done")])
        child = Lane([ordinary_calls(3),
                      tool_result(("end", '{"answer":"child"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self.create(protocol, tools=[work], delegation=delegation,
                              limits={"timeoutMs": 60000,
                                      "maxConcurrentTools": 2})
        original = await session.submit(request_id="owner", content="question")
        await self.until(lambda: parent.streams == 1)
        steer = await session.submit(request_id="steer", content="focus",
                                     mode="steer")
        gate.set()
        for submission in (original, steer):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                             {"status": "failed", "code": "deadline"})
        self.assertEqual(executed, [0])
        self.assertEqual(child.streams, 1)
        self.assertEqual(session._inputs["steer"]["delivery"], "claimed")

    async def test_pending_interrupts_child_join_but_not_an_admitted_observe(self):
        for observe in (False, True):
            with self.subTest(observe=observe):
                child_gate = asyncio.Event()
                results = [create_call("probe")]
                if observe:
                    results.append(observe_child())
                else:
                    results.append(text_result("obsolete"))
                results.append(text_result("revised"))
                parent = Lane(results)
                child = Lane([(child_gate, tool_result(("end", '{"answer":"child"}')))])
                protocol = RouterProtocol({PARENT_MARKER: parent,
                                           CHILD_MARKER: child})
                session = self.create(protocol, delegation=DELEGATION)
                original = await session.submit(request_id="owner", content="question")
                await self.until(lambda: parent.streams == 2 and session._waiters)
                steer = await session.submit(request_id="steer", content="focus",
                                             mode="steer")
                if observe:
                    await asyncio.sleep(0)
                    self.assertEqual(parent.streams, 2)
                    self.assertEqual(session._inputs["steer"]["status"], "queued")
                else:
                    await self.until(lambda: parent.streams == 3)
                    self.assertEqual(session._inputs["steer"]["delivery"], "claimed")
                    self.assertFalse(original._done.is_set())
                child_gate.set()
                expected = {"status": "completed", "output": "revised"}
                for submission in (original, steer):
                    self.assertEqual(await asyncio.wait_for(submission.wait(), 2), expected)
                focus = next(index for index, message in enumerate(session._messages)
                             if message.get("content") == "focus")
                if observe:
                    self.assertEqual(session._messages[focus - 1]["role"], "tool")
                    self.assertEqual(session._messages[focus - 1]["name"],
                                     "conversation_observe")
                await self.server.close()
                self.server = None

    async def test_claimed_member_cancel_uses_the_original_driver_and_stop_identity(self):
        first_gate, second_gate = asyncio.Event(), asyncio.Event()
        lane = Lane([(first_gate, text_result("obsolete")),
                     (second_gate, text_result("late"))])
        session = self.create(RouterProtocol({PARENT_MARKER: lane}))
        original = await session.submit(request_id="owner", content="question")
        await self.until(lambda: lane.streams == 1)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        first_gate.set()
        await self.until(lambda: lane.streams == 2)
        turn_id = session._inputs["steer"]["turnId"]
        self.assertEqual(await session.cancel(turn_id=turn_id), {"status": "cancelled"})
        for submission in (original, steer):
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                             {"status": "cancelled"})
        self.assertEqual(session._journal.records["stop"]["requestId"], "owner")
        self.assertTrue(original._task.done())
        self.assertIsNone(steer._task)

    async def test_cold_claimed_input_is_not_reclaimed_and_recovers_shared_result(self):
        first_gate, second_gate = asyncio.Event(), asyncio.Event()
        lane = Lane([(first_gate, text_result("obsolete")),
                     (second_gate, text_result("late"))])
        session = self.create(RouterProtocol({PARENT_MARKER: lane}))
        await session.submit(request_id="owner", content="question")
        await self.until(lambda: lane.streams == 1)
        await session.submit(request_id="steer", content="focus", mode="steer")
        first_gate.set()
        await self.until(lambda: lane.streams == 2)
        claimed = dict(session._inputs["steer"])
        await self.server.close()
        self.server = None
        protocol = FakeProtocol()
        cold = self.create(protocol, session_id=session.session_id)
        before = self.rows(cold)
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(cold._inputs["steer"], claimed)
        self.assertFalse(cold._claim_steer(cold._inputs["owner"]))
        self.assertEqual(self.rows(cold), before)
        self.server.recover()
        for request_id in ("owner", "steer"):
            submission = await cold.submit(request_id=request_id, content=None)
            self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                             {"status": "failed", "code": "result-unknown"})
        self.assertEqual([item["content"] for item in cold._messages[1:]],
                         ["question", "focus"])
        self.assertEqual(protocol.calls, 0)

    async def test_final_sync_gate_claims_input_admitted_in_completion_clock(self):
        await self._final_sync_gate(text_result("obsolete"))

    async def test_final_end_gate_claims_reentrant_input_after_its_receipt(self):
        await self._final_sync_gate(text_result("obsolete"))

    async def _final_sync_gate(self, candidate, *, tools=()):
        gate = asyncio.Event()
        lane = Lane([(gate, candidate), text_result("revised")])
        protocol = RouterProtocol({PARENT_MARKER: lane})
        session = self.create(protocol, tools=tools)
        original = await session.submit(request_id="owner", content="question")
        await self.until(lambda: lane.streams == 1)
        clock = ReentrantClock()
        time_util.use_clock(clock)
        injected = []
        original_ready = wait_graph.ready_to_finish

        def admit():
            coroutine = session.submit(request_id="steer", content="focus", mode="steer")
            try:
                coroutine.send(None)
            except StopIteration as returned:
                injected.append(returned.value)
            finally:
                coroutine.close()

        async def arm_after_async_gate(*args, **kwargs):
            result = await original_ready(*args, **kwargs)
            if not injected:
                clock.callback = admit
            return result

        with mock.patch.object(wait_graph, "ready_to_finish",
                               side_effect=arm_after_async_gate):
            gate.set()
            self.assertEqual(await asyncio.wait_for(original.wait(), 2),
                             {"status": "completed", "output": "revised"})
        self.assertEqual(len(injected), 1)
        self.assertEqual(await injected[0].wait(),
                         {"status": "completed", "output": "revised"})
        self.assertEqual((protocol.calls, len(session._turns)), (2, 1))
        if candidate.get("toolCalls"):
            messages = session._messages
            self.assertEqual([message["role"] for message in messages],
                             ["system", "user", "assistant", "tool", "user",
                              "assistant"])
            self.assertEqual([message["index"] for message in messages],
                             list(range(6)))
            self.assertEqual(session.conversation["messageCount"], 6)
            call_ref = messages[2]["toolCalls"][0]["callRef"]
            self.assertEqual(messages[3]["callRef"], call_ref)
            self.assertEqual(messages[4]["content"], "focus")
            self.assertEqual(session._calls[call_ref]["status"], "succeeded")
