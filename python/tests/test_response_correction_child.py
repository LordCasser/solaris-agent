"""Missing-end correction retains the adopted child response."""

import asyncio
import copy
import unittest
from unittest import mock

from solaris_agent.core.conversation.delegation import child
from solaris_agent.core.tool import end as tool_end

from . import test_delegation as delegation
from . import test_workflow_invocation as invocation
from .test_response_correction_workflow import LatePlainProtocol, plain_response


class ResponseCorrectionChildTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = delegation.DelegationTests.asyncSetUp
    asyncTearDown = delegation.DelegationTests.asyncTearDown
    _create = delegation.DelegationTests._create
    _journal = delegation.DelegationTests._journal

    def create(self, event):
        parent = delegation.Lane([
            delegation.create_call("a"), delegation.observe_child(),
            delegation.text_result("done")])
        lane = delegation.Lane([
            event, delegation.tool_result(("end", '{"answer":"found"}'))])
        protocol = delegation.RouterProtocol({
            delegation.PARENT_MARKER: parent, delegation.CHILD_MARKER: lane})
        return self._create(protocol), protocol, lane

    async def test_correction_preserves_child_identity_batch_wire_and_cold(self):
        event = plain_response()
        original = copy.deepcopy(event)
        session, protocol, lane = self.create(event)
        handed = []
        remember = child._remember_plain

        def capture(carrier, result):
            with mock.patch.object(carrier, "_append", wraps=carrier._append) as append:
                remember(carrier, result)
            handed.append((result, append.call_args.args[0]))

        with mock.patch.object(child, "_remember_plain", side_effect=capture):
            outcome = await (await session.submit(request_id="r1", content="go")).wait()
        self.assertEqual(outcome, {"status": "completed", "output": "done"})
        self.assertEqual(event, original)
        self.assertEqual(lane.streams, 2)
        self.assertEqual(protocol.calls, 5)
        [carrier] = session._children.values()
        [handoff] = handed
        result, batch = handoff
        [assistant_change, feedback_change] = [
            change for change in batch if change["id"].startswith("message:")]
        assistant, feedback = assistant_change["value"], feedback_change["value"]
        self.assertEqual(assistant["responseRef"], result["responseRef"])
        self.assertEqual(assistant["content"], event["text"])
        self.assertEqual(assistant["blocks"], event["blocks"])
        self.assertIsNot(assistant["blocks"], result["blocks"])
        for block, source in zip(assistant["blocks"], result["blocks"]):
            self.assertIsNot(block, source)
        request = session._journal.records["request:" + result["responseRef"]]
        self.assertEqual(request["owner"]["conversationKey"], carrier.key)
        self.assertEqual(request["owner"]["turnId"], carrier.turn_id)
        self.assertEqual(request["historySource"]["conversationId"],
                         carrier.conversation["conversationId"])
        self.assertEqual(assistant_change["id"].split(":")[1],
                         carrier.conversation["conversationId"])
        self.assertEqual(assistant["turnId"], carrier.turn_id)
        self.assertEqual(request["result"], {
            "text": event["text"], "blocks": event["blocks"], "stop": "stop"})
        self.assertEqual(feedback, {
            "index": assistant["index"] + 1, "role": "user",
            "content": tool_end.FEEDBACK, "turnId": carrier.turn_id})
        [bump] = [change for change in batch if change["id"] == carrier.key]
        self.assertEqual(bump["value"]["messageCount"], feedback["index"] + 1)
        [row] = [row for row in self._journal(session) if any(
            change["id"] == assistant_change["id"] for change in row["changes"])]
        physical = {change["id"]: change["value"] for change in row["changes"]}
        self.assertEqual(physical[assistant_change["id"]], {
            key: value for key, value in assistant.items()
            if key not in ("content", "blocks")})
        self.assertEqual(physical[feedback_change["id"]], feedback)
        wires = [request["payload"]["messages"] for request in protocol.requests
                 if delegation.CHILD_MARKER in
                 request["payload"]["messages"][0]["content"]]
        [answer] = [message for message in wires[1]
                    if message.get("responseRef") == result["responseRef"]]
        self.assertEqual(answer["content"], event["text"])
        self.assertEqual(answer["blocks"], event["blocks"])
        self.assertEqual(wires[1][wires[1].index(answer) + 1]["content"],
                         tool_end.FEEDBACK)
        calls = list(session._calls.values())
        self.assertEqual(sorted(call["name"] for call in calls),
                         ["conversation_create", "conversation_observe", "end"])
        self.assertTrue(all(call["status"] == "succeeded" for call in calls))
        end = next(call for call in calls if call["name"] == "end")
        [declaration] = [message for message in carrier._messages
                         if message.get("toolCalls")]
        [receipt] = [message for message in carrier._messages
                     if message.get("role") == "tool"]
        self.assertEqual(declaration["toolCalls"][0]["callRef"], end["callRef"])
        self.assertEqual(receipt["callRef"], end["callRef"])
        messages = copy.deepcopy(carrier._messages)
        response = session.response(result["responseRef"])
        saved = copy.deepcopy(session._journal.records)
        before = session._journal.path.read_bytes()
        await self.server.close()
        cold_protocol = delegation.RouterProtocol({})
        cold = self._create(cold_protocol, session_id=session.session_id)
        self.assertEqual(cold._journal.records, saved)
        [cold_child] = cold._children.values()
        self.assertEqual(cold_child._messages, messages)
        self.assertEqual(cold.response(result["responseRef"]), response)
        self.assertEqual(response["blocks"], event["blocks"])
        self.assertEqual(cold_protocol.calls, 0)
        self.assertEqual(cold._journal.path.read_bytes(), before)

    async def test_missing_handoff_ref_keeps_old_text_shape(self):
        event = plain_response()
        session, protocol, _lane = self.create(event)
        remember = child._remember_plain

        def without_ref(carrier, result):
            result = dict(result)
            result.pop("responseRef")
            remember(carrier, result)

        with mock.patch.object(child, "_remember_plain", side_effect=without_ref):
            outcome = await (await session.submit(request_id="r1", content="go")).wait()
        self.assertEqual(outcome, {"status": "completed", "output": "done"})
        [carrier] = session._children.values()
        [message] = [message for message in carrier._messages
                     if message.get("content") == event["text"]]
        self.assertEqual(set(message), {"index", "role", "content", "turnId"})
        [request] = [value for key, value in session._journal.records.items()
                     if key.startswith("request:")
                     and value.get("result", {}).get("text") == event["text"]]
        self.assertEqual(request["result"]["blocks"], event["blocks"])
        self.assertEqual(protocol.calls, 5)

    async def test_length_keeps_truncated_child_without_correction(self):
        event = plain_response("length")
        session, protocol, lane = self.create(event)
        with mock.patch.object(child, "_remember_plain", wraps=child._remember_plain):
            outcome = await (await session.submit(request_id="r1", content="go")).wait()
        self.assertEqual(outcome, {"status": "completed", "output": "done"})
        [carrier] = session._children.values()
        self.assertEqual(carrier.conversation["code"], "truncated-output")
        self.assertEqual(lane.streams, 1)
        self.assertEqual(len(carrier._messages), 2)
        [request] = [value for key, value in session._journal.records.items()
                     if key.startswith("request:")
                     and value.get("owner", {}).get("conversationKey") == carrier.key]
        self.assertEqual(request["result"], {
            "text": event["text"], "blocks": event["blocks"], "stop": "length"})


class ResponseCorrectionChildInvocationTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = invocation.WorkflowInvocationTests.asyncSetUp
    asyncTearDown = invocation.WorkflowInvocationTests.asyncTearDown
    create = invocation.WorkflowInvocationTests.create

    async def test_rejected_adoption_never_enters_child_correction(self):
        lane = delegation.Lane([plain_response()])
        parent = delegation.Lane([
            delegation.create_call("child"), delegation.observe_child(),
            delegation.tool_result(("end", '{"answer":"parent"}'))])

        class Protocol:
            def stream(_self, request):
                if delegation.CHILD_MARKER in request["payload"]["messages"][0]["content"]:
                    return lane.stream(request)
                return parent.stream(request)

        rejected_result = asyncio.Event()

        async def advance(_state, ctx):
            task = asyncio.create_task(ctx.investigate("K1", "probe", "K1"))
            self.tasks.append(task)
            await rejected_result.wait()
            [carrier] = session._children.values()
            await carrier.task

        session = self.create(advance, Protocol(), delegation=delegation.DELEGATION)
        record_attempt = session._record_attempt
        rejected = []

        def reject(request_id, reference, attempt):
            request = session._journal.records["request:" + reference]
            if (attempt["status"] == "succeeded"
                    and request["owner"]["conversationKey"].startswith("conversation:child:")):
                rejected.append(reference)
                rejected_result.set()
                return False
            return record_attempt(request_id, reference, attempt)

        with mock.patch.object(session, "_record_attempt", side_effect=reject), \
                mock.patch.object(child, "_remember_plain") as remember:
            outcome = await (await session.submit(request_id="r1", content="go")).wait()
        self.assertEqual(outcome, {
            "status": "failed", "code": "invalid-workflow-call"})
        remember.assert_not_called()
        self.assertEqual(len(rejected), 1)
        self.assertNotIn("result", session._journal.records["request:" + rejected[0]])
        self.assertEqual(lane.streams, 1)
        [carrier] = session._children.values()
        self.assertEqual(len(carrier._messages), 2)

    async def test_original_invocation_revoke_or_stop_blocks_late_child_correction(self):
        for cause in ("revoke", "stop"):
            with self.subTest(cause=cause):
                finished = asyncio.Event()

                class LateChildProtocol(LatePlainProtocol):
                    async def _stream(_self, key, number):
                        try:
                            async for event in super()._stream(key, number):
                                yield event
                        finally:
                            finished.set()

                late = LateChildProtocol(count=1)
                late.swallow.add("K1")
                self.gates.extend(late.release.values())
                parent = delegation.Lane([
                    delegation.create_call("child", material="K1"),
                    (late.entered["K1"], delegation.observe_child())])

                class Protocol:
                    def stream(_self, request):
                        if delegation.CHILD_MARKER in request["payload"]["messages"][0]["content"]:
                            return late.stream(request)
                        return parent.stream(request)

                async def advance(_state, ctx):
                    task = asyncio.create_task(ctx.investigate("K1", "probe", "K1"))
                    self.tasks.append(task)
                    await late.entered["K1"].wait()
                    if cause == "stop":
                        await task

                session = self.create(advance, Protocol(), delegation=delegation.DELEGATION)
                with mock.patch.object(child, "_remember_plain") as remember:
                    submission = await session.submit(request_id="r1", content="go")
                    await asyncio.wait_for(late.entered["K1"].wait(), 1)
                    if cause == "stop":
                        await session.cancel()
                    expected = ({"status": "cancelled"} if cause == "stop" else {
                        "status": "failed", "code": "invalid-workflow-call"})
                    self.assertEqual(await asyncio.wait_for(submission.wait(), 1), expected)
                    await asyncio.wait_for(late.cancelled["K1"].wait(), 1)
                    self.assertTrue(await submission._join(1))
                    [carrier] = session._children.values()
                    before = session._journal.path.read_bytes()
                    late.release["K1"].set()
                    await asyncio.wait_for(finished.wait(), 1)
                    await asyncio.wait([carrier.task], timeout=1)
                    self.assertTrue(carrier.task.done())
                    remember.assert_not_called()
                self.assertEqual(session._journal.path.read_bytes(), before)
                self.assertEqual(len(late.requests), 1)
                self.assertEqual(len(carrier._messages), 2)
                self.assertFalse(any("result" in value for key, value in
                                     session._journal.records.items()
                                     if key.startswith("request:") and
                                     value["owner"]["conversationKey"] == carrier.key))
