"""Missing-end correction retains the adopted investigation response."""

import asyncio
import copy
import json
import unittest
from unittest import mock

from solaris_agent import create_agent_server
from solaris_agent.core.execution.workflow import investigation
from solaris_agent.core.tool import end as tool_end

from . import test_workflow_invocation as invocation
from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import ScriptProtocol, tool_result


def plain_response(stop="stop"):
    text = '汉🙂"\\\ntail'
    return {"type": "result", "text": text, "stop": stop, "blocks": [
        {"type": "reasoning", "text": "why🙂"},
        {"type": "text", "text": ""},
        {"type": "text", "text": text[:2]},
        {"type": "reasoning", "text": ""},
        {"type": "reasoning", "text": "then"},
        {"type": "text", "text": text[2:]}]}


class LatePlainProtocol(invocation.ControlledProtocol):
    async def _stream(self, key, number):
        async for _ in super()._stream(key, number):
            yield plain_response()


class ResponseCorrectionWorkflowTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = invocation.WorkflowInvocationTests.asyncSetUp
    asyncTearDown = invocation.WorkflowInvocationTests.asyncTearDown
    create = invocation.WorkflowInvocationTests.create

    async def test_workflow_loop_correction_preserves_response_batch_wire_and_cold(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                event = plain_response()
                original = copy.deepcopy(event)
                protocol = ScriptProtocol([
                    event, tool_result(("end", '{"answer":"found"}'))])
                candidates, accesses, handed = [], [], []

                async def advance(_state, ctx):
                    candidate = await ctx.investigate("lookup", "probe", "go")
                    candidates.append(candidate)
                    ctx.finish(candidate)

                def authorize(access):
                    accesses.append(copy.deepcopy(access))
                    return True

                remember = investigation.remember_plain_text

                def capture(carrier, result):
                    with mock.patch.object(carrier, "_append", wraps=carrier._append) as append:
                        remember(carrier, result)
                    handed.append((result, append.call_args.args[0]))

                session = self.create(
                    advance, protocol, kind=kind, authorize=authorize,
                    limits={"maxModelCalls": 2, "maxToolCalls": 1})
                with mock.patch.object(investigation, "remember_plain_text", side_effect=capture):
                    outcome = await (await session.submit(
                        request_id="r1", content="input")).wait()
                self.assertEqual(outcome, {
                    "status": "completed", "output": {"answer": "found"}})
                self.assertEqual(candidates, [{"answer": "found"}])
                self.assertEqual(protocol.calls, 2)
                self.assertEqual(event, original)
                [result_and_batch] = handed
                result, batch = result_and_batch
                [assistant_change, feedback_change] = [
                    change for change in batch if change["id"].startswith("message:")]
                assistant = assistant_change["value"]
                feedback = feedback_change["value"]
                self.assertEqual(assistant["responseRef"], result["responseRef"])
                self.assertEqual(assistant["content"], event["text"])
                self.assertEqual(assistant["blocks"], event["blocks"])
                self.assertIsNot(assistant["blocks"], result["blocks"])
                for block, source in zip(assistant["blocks"], result["blocks"]):
                    self.assertIsNot(block, source)
                request = session._journal.records["request:" + result["responseRef"]]
                self.assertEqual(request["result"], {
                    "text": assistant["content"], "blocks": assistant["blocks"],
                    "stop": "stop"})
                self.assertEqual(assistant["turnId"], request["owner"]["turnId"])
                self.assertEqual(assistant_change["id"].split(":")[1],
                                 request["historySource"]["conversationId"])
                self.assertEqual(feedback, {
                    "index": assistant["index"] + 1, "role": "user",
                    "content": tool_end.FEEDBACK, "turnId": assistant["turnId"]})
                rows = [json.loads(line) for line in
                        session._journal.path.read_text(encoding="utf-8").splitlines()]
                [row] = [row for row in rows if any(
                    change["id"] == assistant_change["id"] for change in row["changes"])]
                physical = {change["id"]: change["value"] for change in row["changes"]}
                self.assertEqual(physical[assistant_change["id"]], {
                    key: value for key, value in assistant.items()
                    if key not in ("content", "blocks")})
                self.assertEqual(physical[feedback_change["id"]], feedback)
                wire = protocol.requests[1]["payload"]["messages"]
                [answer] = [message for message in wire
                            if message.get("responseRef") == result["responseRef"]]
                self.assertEqual(answer["content"], event["text"])
                self.assertEqual(answer["blocks"], event["blocks"])
                self.assertEqual(wire[wire.index(answer) + 1]["content"], tool_end.FEEDBACK)
                self.assertEqual([access["tool"]["name"] for access in accesses
                                  if access["action"] == "execute" and "tool" in access],
                                 ["end"])
                self.assertEqual(len([key for key in session._journal.records
                                      if key.startswith("request:")]), 2)
                saved = copy.deepcopy(session._journal.records)
                before = session._journal.path.read_bytes()
                await self.servers[-1].close()
                cold_protocol = ScriptProtocol([])
                server = create_agent_server(
                    data_dir=session._journal.path.parent.parent,
                    channels=[session.channel], providers=[PROVIDER],
                    protocol=cold_protocol, authorize=authorize,
                    resolve_credential=lambda *_: "secret")
                self.servers.append(server)
                cold = server.create_session(channel="flow", principal=PRINCIPAL,
                                             session_id=session.session_id)
                self.assertEqual(cold._journal.records, saved)
                cold_access_start = len(accesses)
                response = cold.response(result["responseRef"])
                self.assertEqual(response["text"], event["text"])
                self.assertEqual(response["blocks"], event["blocks"])
                self.assertTrue(all(access["action"] == "read"
                                    for access in accesses[cold_access_start:]))
                self.assertEqual(cold_protocol.calls, 0)
                self.assertEqual(cold._journal.path.read_bytes(), before)

    async def test_without_handoff_ref_keeps_old_plain_message_despite_canonical_result(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "go"))

        event = plain_response()
        protocol = ScriptProtocol([
            event, tool_result(("end", '{"answer":"found"}'))])
        session = self.create(advance, protocol)
        remember = investigation.remember_plain_text

        def without_ref(carrier, result):
            original = dict(result)
            original.pop("responseRef")
            remember(carrier, original)

        with mock.patch.object(investigation, "remember_plain_text", side_effect=without_ref):
            outcome = await (await session.submit(
                request_id="r1", content="input")).wait()
        self.assertEqual(outcome, {
            "status": "completed", "output": {"answer": "found"}})
        [message] = [value for key, value in session._journal.records.items()
                     if key.startswith("message:") and value.get("role") == "assistant"
                     and value.get("content") == event["text"]]
        self.assertEqual(set(message), {"index", "role", "content", "turnId"})
        self.assertEqual(protocol.calls, 2)
        [request] = [value for key, value in session._journal.records.items()
                     if key.startswith("request:")
                     and value.get("result", {}).get("text") == event["text"]]
        self.assertEqual(request["result"]["blocks"], event["blocks"])

    async def test_bound_rejected_adoption_never_enters_correction(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                async def advance(_state, ctx):
                    await ctx.investigate("lookup", "probe", "go")

                protocol = ScriptProtocol([plain_response()])
                session = self.create(advance, protocol, kind=kind)
                record_attempt = session._record_attempt
                rejected = []

                def reject(request_id, reference, attempt):
                    if attempt["status"] == "succeeded":
                        rejected.append(reference)
                        return False
                    return record_attempt(request_id, reference, attempt)

                with mock.patch.object(session, "_record_attempt", side_effect=reject), \
                        mock.patch.object(investigation, "remember_plain_text") as remember:
                    outcome = await (await session.submit(
                        request_id="r1", content="input")).wait()
                self.assertEqual(outcome, {
                    "status": "failed", "code": "invalid-workflow-call"})
                remember.assert_not_called()
                self.assertEqual(len(rejected), 1)
                self.assertEqual(protocol.calls, 1)
                self.assertFalse(any("result" in value for key, value in
                                     session._journal.records.items()
                                     if key.startswith("request:")))

    async def test_length_keeps_truncated_output_without_correction_or_next_round(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                async def advance(_state, ctx):
                    await ctx.investigate("lookup", "probe", "go")

                event = plain_response("length")
                protocol = ScriptProtocol([event])
                session = self.create(advance, protocol, kind=kind)
                outcome = await (await session.submit(
                    request_id="r1", content="input")).wait()
                self.assertEqual(outcome, {"status": "failed", "code": "truncated-output"})
                self.assertEqual(protocol.calls, 1)
                self.assertFalse(any(value.get("role") == "assistant"
                                     or value.get("content") == tool_end.FEEDBACK
                                     for key, value in session._journal.records.items()
                                     if key.startswith("message:")))
                [request] = [value for key, value in session._journal.records.items()
                             if key.startswith("request:")]
                self.assertEqual(request["result"], {
                    "text": event["text"], "blocks": event["blocks"], "stop": "length"})

    async def test_revoked_or_stopped_invocation_cannot_write_late_correction(self):
        for kind in ("workflow", "loop"):
            for cause in ("revoke", "stop"):
                with self.subTest(kind=kind, cause=cause):
                    protocol = LatePlainProtocol(count=1)
                    protocol.swallow.add("K1")
                    self.gates.extend(protocol.release.values())
                    contexts = []

                    async def advance(_state, ctx):
                        contexts.append(ctx)
                        task = asyncio.create_task(ctx.investigate("K1", "probe", "K1"))
                        self.tasks.append(task)
                        await protocol.entered["K1"].wait()
                        if cause == "stop":
                            await task

                    session = self.create(advance, protocol, kind=kind)
                    submission = await session.submit(request_id="r1", content="input")
                    await asyncio.wait_for(protocol.entered["K1"].wait(), 1)
                    if cause == "stop":
                        await session.cancel()
                    expected = ({"status": "cancelled"} if cause == "stop" else {
                        "status": "failed", "code": "invalid-workflow-call"})
                    self.assertEqual(await asyncio.wait_for(submission.wait(), 1), expected)
                    await asyncio.wait_for(protocol.cancelled["K1"].wait(), 1)
                    self.assertTrue(contexts[0]._closed)
                    self.assertTrue(await submission._join(1))
                    before = session._journal.path.read_bytes()
                    with mock.patch.object(investigation, "remember_plain_text") as remember:
                        protocol.release["K1"].set()
                        await asyncio.wait(self.tasks[-1:], timeout=1)
                        self.assertTrue(self.tasks[-1].done())
                    remember.assert_not_called()
                    self.assertEqual(session._journal.path.read_bytes(), before)
                    self.assertEqual(len(protocol.requests), 1)
                    self.assertFalse(any("result" in value for key, value in
                                         session._journal.records.items()
                                         if key.startswith("request:")))
                    self.assertFalse(any(value.get("role") == "assistant"
                                         or value.get("content") == tool_end.FEEDBACK
                                         for key, value in session._journal.records.items()
                                         if key.startswith("message:")))
