"""Real input-watch message delivery: order, original prefix and group budget."""

import asyncio
import copy
import unittest

from solaris_agent import ServiceError
from solaris_agent.core.conversation import RECORD_KEY, message_key

from . import test_session_tool_facts as fact_helpers
from . import test_session_usage as helpers
from .fakes import FakeProtocol, PendingProtocol
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, observe_child,
                              text_result, tool_result)
from .test_input_projection import TwoStepProtocol
from .test_workflow import ScriptProtocol


class SessionWatchMessageTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    interactive = helpers.SessionUsageTests.interactive
    unchanged = helpers.SessionUsageTests.unchanged
    fetch = fact_helpers.SessionToolFactsTests.fetch
    submit = fact_helpers.SessionToolFactsTests.submit

    async def error(self, code, status, operation):
        with self.assertRaises(ServiceError) as caught:
            await operation
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    async def exhausted(self, observer):
        with self.assertRaises(StopAsyncIteration):
            await anext(observer)

    async def event(self, observer):
        return await asyncio.wait_for(anext(observer), 2)

    async def drain(self, observer, limit=120):
        events = []
        while True:
            self.assertLess(len(events), limit)
            event = await self.event(observer)
            events.append(event)
            if event["type"] == "result":
                return events

    def assert_groups(self, events, request_id="r1"):
        """Every message is followed by a message or its own same-seq snapshot.

        A message never carries a preview and never ends a batch: the explicit
        `partial:null` snapshot that clears an earlier draft belongs to the
        same commit group.
        """
        messages = []
        for position, event in enumerate(events):
            if event["type"] != "message":
                continue
            messages.append(event)
            self.assertEqual(set(event), {"type", "input", "message"})
            self.assertNotIn("partial", event)
            self.assertEqual(event["input"]["requestId"], request_id)
            self.assertEqual(event["message"]["turnId"], event["input"]["turnId"])
            following = events[position + 1]
            self.assertEqual(following["input"]["commitSeq"],
                             event["input"]["commitSeq"])
            if following["type"] == "message":
                continue
            self.assertEqual(following["type"], "snapshot")
            self.assertIsNone(following["partial"])
        return messages

    def committed(self, session, conversation_id):
        """One controlled legal message append plus its conversation count."""
        conversation = session.conversation
        count = conversation["messageCount"]
        turn_id = session._inputs["r1"]["turnId"]
        values = [{"index": count + offset, "role": "assistant",
                   "content": content, "turnId": turn_id}
                  for offset, content in enumerate(("first", "second"))]
        # The batch lists the later physical index first; the observer must
        # still deliver the messages in physical order.
        batch = [{"id": message_key(conversation_id, value["index"]),
                  "value": value} for value in reversed(values)]
        batch.append({"id": RECORD_KEY,
                      "value": {**conversation, "messageCount": count + 2}})
        seq = session._append(batch)
        session._apply_batch(batch)
        return seq

    async def test_tool_declaration_receipt_and_answer_keep_public_blocks(self):
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"one"}')),
            text_result("private-answer")]), tools=[self.fetch()])
        submitted = await session.submit(request_id="r1", content="private input")
        observer = session.watch(request_id="r1")
        await submitted.wait()
        await session.when_idle()
        before = self.unchanged(session)
        events = await self.drain(observer)
        self.assertEqual(events[-1]["type"], "result")
        messages = self.assert_groups(events)
        self.assertEqual([item["message"]["index"] for item in messages],
                         [2, 3, 4])
        self.assertEqual([item["message"]["role"] for item in messages],
                         ["assistant", "tool", "assistant"])
        declaration, receipt, answer = [item["message"] for item in messages]
        self.assertEqual(set(declaration), {"index", "role", "content", "turnId",
                                           "toolCalls", "blocks", "responseRef"})
        self.assertEqual((declaration["content"], declaration["blocks"]), ("", []))
        self.assertTrue(declaration["toolCalls"])
        self.assertEqual(set(receipt), {"index", "role", "content", "turnId",
                                       "callRef", "callId", "name", "isError"})
        self.assertEqual((receipt["name"], receipt["isError"]),
                         ("fetch", False))
        self.assertEqual(receipt["callRef"],
                         declaration["toolCalls"][0]["callRef"])
        self.assertEqual(receipt["content"], '{"secret": "value"}')
        self.assertEqual(set(answer), {"index", "role", "content", "turnId",
                                      "blocks", "responseRef"})
        self.assertEqual(answer["blocks"],
                         [{"type": "text", "text": "private-answer"}])
        self.assertEqual(answer["content"], "private-answer")
        # The committed prefix and the final answer share one commit group.
        terminal = events[-3:]
        self.assertEqual([item["type"] for item in terminal],
                         ["message", "snapshot", "result"])
        self.assertEqual([item["input"]["commitSeq"] for item in terminal],
                         [session._journal.seq] * 3)
        self.assertEqual(terminal[1]["input"], terminal[2]["input"])
        self.assertNotIn(1, [item["message"]["index"] for item in messages])
        self.assertEqual(self.unchanged(session), before)
        self.assertEqual(session.protocol.calls, 2)
        await self.exhausted(observer)
        self.assertFalse(session._watchers)

    async def test_completed_input_reports_only_its_snapshot_and_result(self):
        session = self.create(self.interactive(), FakeProtocol(text="answer"))
        result = await self.submit(session)
        before = self.unchanged(session)
        observer = session.watch(request_id="r1")
        events = await self.drain(observer)
        self.assertEqual([item["type"] for item in events], ["snapshot", "result"])
        self.assertEqual([item["input"]["commitSeq"] for item in events],
                         [session._journal.seq] * 2)
        self.assertIsNone(events[0]["partial"])
        self.assertEqual(events[0]["input"]["output"], result["output"])
        self.assertEqual(events[1]["input"], events[0]["input"])
        self.assertEqual(self.unchanged(session), before)
        self.assertEqual(session.protocol.calls, 1)
        await self.exhausted(observer)
        self.assertFalse(session._watchers)

    async def test_queued_claim_and_shared_steer_keep_their_own_messages(self):
        protocol = TwoStepProtocol()
        session = self.create(self.interactive(), protocol)
        owner = await session.submit(request_id="owner", content="private input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        steer = await session.submit(request_id="steer", content="focus",
                                     mode="steer")
        queued = await session.submit(request_id="queued", content="next")
        watched = session.watch(request_id="steer")
        waiting = session.watch(request_id="queued")
        for observer in (watched, waiting):
            first = await self.event(observer)
            self.assertEqual((first["type"], first["input"]["delivery"]),
                             ("snapshot", "queued"))
            self.assertIsNone(first["partial"])
        protocol.release.set()
        await asyncio.wait_for(protocol.second_started.wait(), 2)
        claimed = await self.event(watched)
        self.assertEqual((claimed["type"], claimed["input"]["delivery"],
                          claimed["message"]["role"],
                          claimed["message"]["content"]),
                         ("message", "included", "user", "focus"))
        self.assertNotIn("partial", claimed)
        protocol.second_release.set()
        for submission in (owner, steer, queued):
            await submission.wait()
        await session.when_idle()
        shared = [claimed, *await self.drain(watched)]
        messages = self.assert_groups(shared, "steer")
        self.assertEqual([item["message"]["content"] for item in messages],
                         ["focus", "answer"])
        self.assertEqual(len({item["message"]["turnId"] for item in messages}), 1)
        self.assertEqual((shared[-1]["type"], shared[-1]["input"]["status"]),
                         ("result", "completed"))
        self.assertEqual(shared[-1]["input"]["requestId"], "steer")
        promoted = await self.drain(waiting)
        queued_messages = self.assert_groups(promoted, "queued")
        # A queued input receives only the messages of its own claim and turn:
        # the earlier main-turn history is never replayed.
        self.assertEqual([item["message"]["content"] for item in queued_messages],
                         ["next", "answer"])
        self.assertEqual([item["message"]["role"] for item in queued_messages],
                         ["user", "assistant"])
        self.assertEqual((promoted[-1]["type"], promoted[-1]["input"]["status"]),
                         ("result", "completed"))
        await self.exhausted(watched)
        await self.exhausted(waiting)
        self.assertFalse(session._watchers)

    async def test_old_branch_group_is_fixed_while_the_session_moves_on(self):
        session = self.create(self.interactive(), FakeProtocol(text="first"))
        start = session.safe_points()["items"][0]
        await self.submit(session)
        branch = session.view()["branch"]
        observer = session.watch(request_id="r1")
        fixed = session._journal.seq
        snapshot = await self.event(observer)
        self.assertEqual((snapshot["type"], snapshot["input"]["commitSeq"],
                          snapshot["input"]["branchId"]),
                         ("snapshot", fixed, branch["branchId"]))
        session.rewind(operation_id="fork", point_id=start["pointId"],
                       expected_head=branch)
        await self.submit(session, "other")
        self.assertGreater(session._journal.seq, fixed)
        # The rewound sibling branch commits its own messages; the fixed group
        # still ends with its original result and never replays them.
        rest = await self.drain(observer)
        self.assertEqual([item["type"] for item in rest], ["result"])
        self.assertEqual(rest[0]["input"]["commitSeq"], fixed)
        self.assertEqual(rest[0]["input"]["branchId"], branch["branchId"])
        await self.exhausted(observer)
        self.assertFalse(session._watchers)

    async def test_child_conversation_messages_stay_out_of_the_parent_input(self):
        parent = Lane([create_call("child"), observe_child(), text_result("done")])
        child = Lane([tool_result(("end", '{"answer":"child"}'))])
        session = self.create(self.interactive(delegation=DELEGATION),
                              RouterProtocol({PARENT_MARKER: parent,
                                              CHILD_MARKER: child}))
        submitted = await session.submit(request_id="r1", content="private input")
        observer = session.watch(request_id="r1")
        await submitted.wait()
        await session.when_idle()
        messages = self.assert_groups(await self.drain(observer))
        records = session._journal.records
        conversation_id = session.conversation["conversationId"]
        child_ids = {value["conversationId"] for key, value in records.items()
                     if key.startswith("conversation:child:")}
        self.assertTrue(child_ids)
        child_messages = [value for key, value in records.items()
                          if any(key.startswith("message:" + child_id + ":")
                                 for child_id in child_ids)]
        self.assertTrue(child_messages)
        turn_id = session._inputs["r1"]["turnId"]
        public = [value for key, value in records.items()
                  if key.startswith("message:" + conversation_id + ":")
                  and value["index"] >= 1
                  and value["role"] in ("user", "assistant", "tool")]
        expected = [value["index"] for value in public
                    if value["index"] >= 2 and value["turnId"] == turn_id]
        self.assertEqual([item["message"]["index"] for item in messages], expected)
        self.assertEqual({item["message"]["turnId"] for item in messages},
                         {turn_id})
        # Every delivered message is this main conversation's committed record,
        # never a child conversation's message under the same turn.
        self.assertNotIn(turn_id, {value.get("turnId")
                                   for value in child_messages})
        for item in messages:
            record = records[message_key(conversation_id,
                                         item["message"]["index"])]
            self.assertEqual(item["message"], record)

    async def test_same_batch_messages_use_the_physical_index_order(self):
        protocol = PendingProtocol(text="answer")
        session = self.create(self.interactive(), protocol)
        submitted = await session.submit(request_id="r1", content="private input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        observer = session.watch(request_id="r1")
        first = await self.event(observer)
        self.assertEqual((first["type"], first["input"]["messageCount"]
                          if "messageCount" in first["input"] else None),
                         ("snapshot", None))
        conversation_id = session.conversation["conversationId"]
        seq = self.committed(session, conversation_id)
        events = [await self.event(observer) for _ in range(3)]
        self.assertEqual([(item["type"], item.get("message", {}).get("index"))
                          for item in events],
                         [("message", 2), ("message", 3), ("snapshot", None)])
        self.assertEqual([item["message"]["content"] for item in events[:2]],
                         ["first", "second"])
        self.assertEqual([item["input"]["commitSeq"] for item in events], [seq] * 3)
        self.assertEqual(events[2]["input"]["progress"], first["input"]["progress"])
        self.assertIsNone(events[2]["partial"])
        protocol.release.set()
        events = await self.drain(observer)
        # The turn's own settle/close batches may re-report the same unchanged
        # InputView; the committed answer still arrives as one message group.
        self.assertEqual([item["type"] for item in events[-3:]],
                         ["message", "snapshot", "result"])
        self.assertEqual(events[-3]["message"]["index"], 4)
        self.assertEqual(events[-3]["message"]["content"], "answer")
        self.assertEqual([item["input"]["commitSeq"] for item in events[-3:]],
                         [session._journal.seq] * 3)
        await submitted.wait()
        await self.exhausted(observer)
        self.assertFalse(session._watchers)

    async def test_message_prefix_material_is_rechecked_on_each_delivery(self):
        for outcome, code, status in ((False, "forbidden", 403),
                                      (None, "authorization-unavailable", 503)):
            with self.subTest(outcome=outcome):
                session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
                    tool_result(("fetch", '{"q":"one"}')),
                    text_result("private-answer")]), tools=[self.fetch()])
                submitted = await session.submit(request_id="r1",
                                                 content="private input")
                observer = session.watch(request_id="r1")
                await submitted.wait()
                await session.when_idle()
                while True:
                    event = await self.event(observer)
                    if event["type"] == "message":
                        break
                self.assertEqual(event["message"]["role"], "assistant")
                # This assistant declaration commits before its call record, so
                # neither it nor its snapshot needs the original tool source.
                snapshot = await self.event(observer)
                self.assertEqual((snapshot["type"],
                                  snapshot["input"]["commitSeq"]),
                                 ("snapshot", event["input"]["commitSeq"]))
                reads = []
                before = self.unchanged(session)

                def authorize(access):
                    reads.append(copy.deepcopy(access))
                    if access.get("sources") != ["original-source"]:
                        return True
                    return outcome

                session.authorize = authorize
                delivered = []
                with self.assertRaises(ServiceError) as caught:
                    while True:
                        delivered.append(await self.event(observer))
                self.assertEqual((caught.exception.code,
                                  caught.exception.status), (code, status))
                self.assertTrue(any(read.get("sources") == ["original-source"]
                                    for read in reads))
                self.assertTrue(all(item["type"] == "snapshot"
                                    for item in delivered))
                self.assertEqual(self.unchanged(session), before)
                await self.exhausted(observer)
                self.assertFalse(session._watchers)

    async def test_state_after_a_message_is_read_again_before_it_is_delivered(self):
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"one"}')),
            text_result("private-answer")]), tools=[self.fetch()])
        submitted = await session.submit(request_id="r1", content="private input")
        observer = session.watch(request_id="r1")
        await submitted.wait()
        await session.when_idle()
        while True:
            event = await self.event(observer)
            if event["type"] == "message" and event["message"].get("blocks"):
                break
        self.assertEqual(event["message"]["content"], "private-answer")
        before = self.unchanged(session)
        session.authorize = lambda _access: False
        # The terminal snapshot after this message re-reads current permission
        # and withholds the result that belongs to the same commit group.
        await self.error("forbidden", 403, anext(observer))
        self.assertEqual(self.unchanged(session), before)
        await self.exhausted(observer)
        self.assertFalse(session._watchers)

    async def test_aclose_between_a_message_and_its_snapshot_withholds_the_rest(self):
        protocol = PendingProtocol()
        session = self.create(self.interactive(), protocol)
        submitted = await session.submit(request_id="r1", content="private input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        observer = session.watch(request_id="r1")
        await self.event(observer)
        before = self.unchanged(session)
        self.committed(session, session.conversation["conversationId"])
        message = await self.event(observer)
        self.assertEqual(message["type"], "message")
        await observer.aclose()
        await observer.aclose()
        await self.exhausted(observer)
        self.assertEqual((observer._message_ids, observer._retained),
                         ((), 0))
        self.assertFalse(session._watchers)
        protocol.release.set()
        self.assertEqual((await submitted.wait())["status"], "completed")
        # The withheld snapshot/result never become observable, and the
        # committed business result is unchanged.
        self.assertEqual(session.find_input("r1")["status"], "completed")
        self.assertNotEqual(self.unchanged(session), before)

    async def test_notice_budget_counts_the_whole_message_group(self):
        protocol = PendingProtocol()
        session = self.create(self.interactive(), protocol)
        submitted = await session.submit(request_id="r1", content="private input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        observer = session.watch(request_id="r1")
        await self.event(observer)
        self.assertEqual(observer._retained, 0)
        self.committed(session, session.conversation["conversationId"])
        self.assertEqual((await self.event(observer))["type"], "message")
        # The current notice keeps its slot until its last item is delivered.
        self.assertEqual(observer._retained, 1)
        for number in range(31):
            session._append([{"id": "watch-marker", "value": number}])
        self.assertEqual(observer._retained, 32)
        session._append([{"id": "watch-marker", "value": "overflow"}])
        await self.error("slow-observer", 503, anext(observer))
        self.assertEqual(observer._message_ids, ())
        self.assertFalse(observer._queue)
        await self.exhausted(observer)
        self.assertFalse(session._watchers)
        # The pending message, its snapshot and the queued notices are gone;
        # committed business is untouched.
        self.assertEqual(session.find_input("r1")["status"], "working")
        protocol.release.set()
        self.assertEqual((await submitted.wait())["status"], "completed")

    async def test_reentrant_append_during_a_message_keeps_its_group_unchanged(self):
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"one"}')),
            text_result("private-answer")]), tools=[self.fetch()])
        submitted = await session.submit(request_id="r1", content="private input")
        observer = session.watch(request_id="r1")
        await submitted.wait()
        await session.when_idle()
        appended = []

        def authorize(access):
            if access.get("sources") == ["original-source"] and not appended:
                session._append([{"id": "watch-marker", "value": "reentrant"}])
                appended.append(session._journal.seq)
            return True

        session.authorize = authorize
        events = await self.drain(observer)
        self.assertTrue(appended)
        messages = self.assert_groups(events)
        self.assertEqual([item["message"]["role"] for item in messages],
                         ["assistant", "tool", "assistant"])
        # The later commit never enters the group that was already delivering.
        receipt = messages[1]
        position = events.index(receipt)
        self.assertEqual((events[position + 1]["type"],
                          events[position + 1]["input"]["commitSeq"]),
                         ("snapshot", receipt["input"]["commitSeq"]))
        self.assertTrue(all(item["input"]["commitSeq"] < appended[0]
                            for item in events[:events.index(events[-3:][0])]))
        self.assertEqual([item["type"] for item in events[-3:]],
                         ["message", "snapshot", "result"])
        await self.exhausted(observer)
        self.assertFalse(session._watchers)


if __name__ == "__main__":
    unittest.main()
