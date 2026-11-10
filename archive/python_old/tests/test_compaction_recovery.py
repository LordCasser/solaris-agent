from solaris_agent.core.context import read_history
import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4
from unittest.mock import patch

from solaris_agent import (
    ModelError,
    create_agent_server,
    define_interactive_channel,
    define_tool,
    define_workflow_channel,
)
import solaris_agent.core.execution._model as core_module


OWNER = {"namespace": "compaction-test", "id": "owner", "scope": "team"}
HASH = "c" * 64
PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "test-key"},
    "models": [{"id": "text", "contextTokens": 5000, "maxOutputTokens": 1024}],
}
ROLE = {"model": "model/text", "instructions": "Use the supplied record.",
        "sampling": {"maxOutputTokens": 256}, "context": {"headroomTokens": 0, "keepRecentTokens": 500}}
LONG_ANSWER = "historical answer " + "x" * 3500
ROLLING_ANSWER = "historical answer " + "x" * 1000
SUMMARY = "任务与约束\n保留原范围。\n事实与证据\n历史事实。\n已完成动作\n已完成查询。\n未决问题\n无记录\n当时的工作位置\n历史建议，不构成授权。"


async def within(awaitable):
    return await asyncio.wait_for(awaitable, 2)


class Protocol:
    def __init__(self, stream):
        self.stream = stream


class RecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-compaction-recovery-")
        self.data_dir = Path(self.temp.name)
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await within(server.close())
        self.temp.cleanup()

    async def open_server(self, *, channels=None, provider=None, protocol=None, tools=(), authorize=None):
        server = await within(create_agent_server(
            data_dir=self.data_dir, channels=channels or [self.chat_channel()],
            providers=[provider or PROVIDER], implementation_hashes={channel.name: HASH for channel in channels or [self.chat_channel()]},
            authorize=authorize or (lambda _access: True), resolve_credential=lambda _owner, _ref: "test-secret",
            protocol=protocol or Protocol(self.simple_stream), registered_tools=tools,
        ))
        self.servers.append(server)
        return server

    @staticmethod
    async def simple_stream(_request):
        yield {"type": "result", "text": LONG_ANSWER, "stop": "stop"}

    @staticmethod
    def chat_channel(*, name="chat", limits=None, role=None, tools=()):
        return define_interactive_channel(name=name, version="1", conversation=role or ROLE,
                                          tools=list(tools), limits={"timeoutMs": 15000, **(limits or {})})

    async def create(self, server, channel="chat"):
        return await within(server.create_session(channel=channel, session_id=str(uuid4()), principal=OWNER))

    async def seed(self, session, count):
        for index in range(count):
            receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id=f"q{index}", content=f"question {index}; retain this exact instruction"))
            result = await within(receipt.wait())
            self.assertEqual(result["status"], "completed", {"request": index, "result": result})

    def summary_protocol(self, *, answer=LONG_ANSWER, before_summary=None):
        async def stream(request):
            if request["payload"]["messages"][0]["content"].startswith("Summarize only"):
                if before_summary:
                    await before_summary(request)
                yield {"type": "result", "text": SUMMARY, "stop": "stop"}
            else:
                yield {"type": "result", "text": answer, "stop": "stop"}
        return Protocol(stream)

    @staticmethod
    def values(records, prefix):
        return [value for key, value in records.items() if key.startswith(prefix)]

    async def test_rolling_summaries_preserve_inputs_and_closed_tool_pairs(self):
        tool = define_tool(name="lookup", description="Fetch evidence", parameters={
            "type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"],
        }, sources=["records"], replay="safe", execute=lambda _args, _context: {"data": {"fact": "verified"}})
        rolling_role = {**ROLE, "tools": ["lookup"], "context": {"headroomTokens": 0, "keepRecentTokens": 3000}}
        channel = self.chat_channel(role=rolling_role, tools=["lookup"])
        answer_requests, summaries = [], []
        tool_requested = False

        async def stream(request):
            nonlocal tool_requested
            payload = request["payload"]
            if payload["messages"][0]["content"].startswith("Summarize only"):
                summaries.append(payload)
                yield {"type": "result", "text": SUMMARY, "stop": "stop"}
                return
            answer_requests.append(payload)
            if not tool_requested:
                tool_requested = True
                yield {"type": "result", "text": "", "stop": "tools",
                       "toolCalls": [{"id": "lookup-1", "name": "lookup", "arguments": '{"key":"x"}'}]}
            else:
                yield {"type": "result", "text": ROLLING_ANSWER, "stop": "stop"}

        provider = {**PROVIDER, "models": [{"id": "text", "contextTokens": 6000, "maxOutputTokens": 1024}]}
        server = await self.open_server(channels=[channel], provider=provider, protocol=Protocol(stream), tools=[tool])
        session = await self.create(server)
        for index in range(30):
            receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id=f"q{index}", content=f"question {index}; retain this exact instruction"))
            result = await within(receipt.wait())
            self.assertEqual(result["status"], "completed", {"request": index, "result": result})
            if len(self.values(session._stored.records, "compaction:")) >= 2:
                break
        records = server._sessions[("chat", session.session_id)].records
        spans = self.values(records, "compaction:")
        self.assertGreaterEqual(len(spans), 2)
        self.assertTrue(all(span.get("replacement") for span in spans))
        self.assertTrue(all(records[f"request:{span['source']}"].get("replacedBy") == span["replacement"] for span in spans))
        self.assertGreaterEqual(len(summaries), 2)
        for span in spans:
            for request_ref in (span["summary"], span["replacement"]):
                request = records["request:" + request_ref]
                context = await within(session.context(request_ref))
                self.assertEqual(context["model"], request["model"])
                self.assertEqual(context["estimatedInputTokens"], request["estimatedInputTokens"])
                self.assertEqual(context["reservedOutputTokens"], request["payload"]["maxOutputTokens"])
                self.assertEqual(context["headroomTokens"], 0)

        latest = answer_requests[-1]["messages"]
        joined = "\n".join(message["content"] for message in latest)
        for index in range(index + 1):
            self.assertIn(f"question {index}; retain this exact instruction", joined)

        def check_pairs(messages):
            pending = set()
            for message in messages:
                if message["role"] == "assistant":
                    pending.update(call["id"] for call in message.get("toolCalls", []))
                elif message["role"] == "tool":
                    self.assertIn(message["callId"], pending)
                    pending.remove(message["callId"])
            self.assertFalse(pending)

        for payload in answer_requests:
            if not payload["messages"][0]["content"].startswith("Summarize only"):
                check_pairs(payload["messages"])
        calls = self.values(records, "call:")
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0].get("outcome"), "completed")
        assistant = next(message for message in read_history(records, {"id": records["conversation:main"]["id"], "count": records["conversation:main"]["messageCount"], "ref": records["conversation:main"]["historyRef"]}) if message.get("toolCalls"))
        tool_message = next(message for message in read_history(records, {"id": records["conversation:main"]["id"], "count": records["conversation:main"]["messageCount"], "ref": records["conversation:main"]["historyRef"]}) if message["role"] == "tool")
        self.assertEqual(assistant["toolCalls"][0]["id"], tool_message["callId"])

    async def test_inflight_summary_recovers_same_attempt_payload_and_deadline(self):
        started = asyncio.Event()
        payloads, summary_calls = [], 0

        async def stream(request):
            nonlocal summary_calls
            if request["payload"]["messages"][0]["content"].startswith("Summarize only"):
                summary_calls += 1
                payloads.append(request["payload"])
                if summary_calls == 1:
                    started.set()
                    yield {"type": "delta", "kind": "reasoning", "text": "temporary summary reasoning"}
                    await asyncio.Event().wait()
                yield {"type": "result", "text": SUMMARY, "stop": "stop"}
            else:
                yield {"type": "result", "text": LONG_ANSWER, "stop": "stop"}

        provider = {**PROVIDER, "models": [{"id": "text", "contextTokens": 5000, "maxOutputTokens": 1024}]}
        server = await self.open_server(provider=provider, protocol=Protocol(stream))
        session = await self.create(server)
        await self.seed(session, 4)
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="q4", content="question 4; retain this exact instruction"))
        await within(started.wait())
        stored = session._stored
        summary_preview = next(iter(stored.partials.values()))
        self.assertEqual(summary_preview["blocks"], [{"type": "reasoning", "text": "temporary summary reasoning"}])
        self.assertIsNotNone(summary_preview["conversationId"])
        self.assertIsNotNone(summary_preview["turnId"])
        before = stored.records.copy()
        span = next(value for key, value in before.items() if key.startswith("compaction:"))
        source = before[f"request:{span['source']}"]
        summary = before[f"request:{span['summary']}"]
        deadline = source["owner"]["deadlineAt"]
        await within(server.close())
        self.assertEqual(stored.partials, {})

        recovered = await self.open_server(provider=provider, protocol=Protocol(stream))
        handle = await within(recovered.open_session(channel="chat", session_id=session.session_id, principal=OWNER))
        await within(handle.resume())
        await within(handle.submission("q4").wait())
        records = recovered._sessions[("chat", session.session_id)].records
        attempts = [item for item in self.values(records, "attempt:") if item["requestRef"] == summary["requestRef"]]
        self.assertEqual(summary_calls, 2)
        self.assertEqual(len(attempts), 2)
        self.assertEqual(records[f"request:{span['source']}"]["owner"]["deadlineAt"], deadline)
        self.assertEqual(records[f"request:{span['summary']}"]["owner"]["deadlineAt"], deadline)
        self.assertEqual(records[f"request:{span['summary']}"]["result"]["blocks"],
                         [{"type": "text", "text": SUMMARY}])
        self.assertEqual(payloads[0], payloads[1])
        self.assertEqual(len(self.values(records, "compaction:")), 1)

    async def test_saved_summary_result_is_adopted_after_recovery_without_resampling(self):
        summary_calls = 0
        checkpoint = asyncio.Event()

        async def stream(request):
            nonlocal summary_calls
            if request["payload"]["messages"][0]["content"].startswith("Summarize only"):
                summary_calls += 1
                yield {"type": "result", "text": SUMMARY, "stop": "stop"}
            else:
                yield {"type": "result", "text": LONG_ANSWER, "stop": "stop"}

        server = await self.open_server(protocol=Protocol(stream))
        session = await self.create(server)
        await self.seed(session, 4)
        stored = session._stored
        commit = stored.journal.acommit

        async def save_candidate_then_interrupt(changes):
            seq = await commit(changes)
            if not checkpoint.is_set() and any(
                entry["id"].startswith("request:") and "result" in entry["value"]
                and entry["value"].get("purpose") == "summary" for entry in changes
            ):
                stored.ready = False
                stored.epoch += 1
                checkpoint.set()
            return seq

        stored.journal.acommit = save_candidate_then_interrupt
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="q4", content="question 4; retain this exact instruction"))
        await within(checkpoint.wait())
        await within(server.close())
        before = stored.records.copy()
        span = next(value for key, value in before.items() if key.startswith("compaction:"))
        candidate = before[f"request:{span['summary']}"]["result"]
        self.assertIsNone(span.get("replacement"))

        reopened = await self.open_server(protocol=Protocol(stream))
        handle = await within(reopened.open_session(channel="chat", session_id=session.session_id, principal=OWNER))
        await within(handle.resume())
        await within(handle.submission("q4").wait())
        after = reopened._sessions[("chat", session.session_id)].records
        self.assertEqual(summary_calls, 1)
        self.assertEqual(after[f"request:{span['summary']}"]["result"], candidate)
        self.assertTrue(after[f"compaction:{span['source']}"].get("replacement"))
        self.assertEqual(len([attempt for attempt in self.values(after, "attempt:") if attempt["requestRef"] == span["summary"]]), 1)

    async def test_cancelled_source_never_adopts_a_late_summary_candidate(self):
        summary_started, cancelled_candidate = asyncio.Event(), asyncio.Event()
        calls = 0

        async def stream(request):
            nonlocal calls
            if request["payload"]["messages"][0]["content"].startswith("Summarize only"):
                calls += 1
                summary_started.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    cancelled_candidate.set()
                    yield {"type": "result", "text": SUMMARY, "stop": "stop"}
                    return
            else:
                yield {"type": "result", "text": LONG_ANSWER, "stop": "stop"}

        server = await self.open_server(protocol=Protocol(stream))
        session = await self.create(server)
        await self.seed(session, 4)
        active = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="q4", content="question 4; retain this exact instruction"))
        await within(summary_started.wait())
        queued = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="q5", content="queued after active"))
        stored = session._stored
        span = next(value for key, value in stored.records.items() if key.startswith("compaction:"))
        turn_id = active.input["turnId"]
        result = await within(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), turn_id=turn_id))
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual(await within(queued.wait()), {"status": "discarded", "code": "cancelled"})
        await within(cancelled_candidate.wait())
        await asyncio.sleep(0)
        self.assertIsNone(stored.records[f"compaction:{span['source']}"] .get("replacement"))
        self.assertIsNone(stored.records[f"request:{span['source']}"] .get("replacedBy"))
        self.assertEqual(calls, 1)

    async def test_provider_overflow_with_no_answer_attempt_left_sends_no_summary(self):
        calls, overflow_calls, summaries = 0, 0, 0

        async def stream(request):
            nonlocal calls, overflow_calls, summaries
            if request["payload"]["messages"][0]["content"].startswith("Summarize only"):
                summaries += 1
                yield {"type": "result", "text": SUMMARY, "stop": "stop"}
            else:
                calls += 1
                if request["payload"]["messages"][-1]["content"].startswith("question overflow"):
                    overflow_calls += 1
                    raise ModelError("context-overflow")
                yield {"type": "result", "text": "short", "stop": "stop"}

        channel = self.chat_channel(limits={"maxAttempts": 1}, role={**ROLE, "sampling": {"maxOutputTokens": 128}})
        provider = {**PROVIDER, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 256}]}
        server = await self.open_server(channels=[channel], provider=provider, protocol=Protocol(stream))
        session = await self.create(server)
        await self.seed(session, 2)
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="overflow", content="question overflow"))
        self.assertEqual(await within(receipt.wait()), {"status": "failed", "code": "context-budget"})
        self.assertEqual(overflow_calls, 1)
        self.assertEqual(summaries, 0)
        self.assertEqual(self.values(session._stored.records, "compaction:"), [])

    async def test_invalid_nonshrinking_and_oversized_summary_sources_are_not_adopted(self):
        cases = ("invalid", "nonshrinking")
        for case in cases:
            summary_calls = 0
            invalid_summary = "任务与约束\n只留任务。\n事实与证据\n没有。\n已完成动作\n没有。\n未决问题\n无记录。\n工作位置\n历史。"
            large_summary = SUMMARY + "\n" + "x" * 14000

            async def stream(request):
                nonlocal summary_calls
                is_summary = request["payload"]["messages"][0]["content"].startswith("Summarize only")
                if is_summary:
                    summary_calls += 1
                    text = large_summary if case == "nonshrinking" else invalid_summary if case == "invalid" else SUMMARY
                    yield {"type": "result", "text": text, "stop": "stop"}
                else:
                    yield {"type": "result", "text": LONG_ANSWER, "stop": "stop"}

            context = 5000
            provider = {**PROVIDER, "models": [{"id": "text", "contextTokens": context, "maxOutputTokens": 1024}]}
            channel = self.chat_channel(role={**ROLE, "sampling": {"maxOutputTokens": 128}})
            server = await self.open_server(channels=[channel], provider=provider, protocol=Protocol(stream))
            session = await self.create(server)
            await self.seed(session, 4)
            await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="trigger", content="question trigger"))
            result = await within(session.submission("trigger").wait())
            self.assertEqual(result, {"status": "failed", "code": "context-budget"})
            self.assertEqual(summary_calls, 1)
            spans = self.values(session._stored.records, "compaction:")
            self.assertTrue(spans)
            self.assertTrue(all(span.get("replacement") is None for span in spans))
            await within(server.close())

    async def test_summary_source_over_budget_is_rejected_before_dispatch(self):
        summary_calls, summary_estimates = 0, 0

        async def stream(request):
            nonlocal summary_calls
            if request["payload"]["messages"][0]["content"].startswith("Summarize only"):
                summary_calls += 1
                yield {"type": "result", "text": SUMMARY, "stop": "stop"}
            else:
                yield {"type": "result", "text": LONG_ANSWER, "stop": "stop"}

        server = await self.open_server(protocol=Protocol(stream))
        session = await self.create(server)
        await self.seed(session, 4)
        previous_spans = len(self.values(session._stored.records, "compaction:"))
        actual_estimate = core_module.estimate_input_tokens

        def overbudget_summary(payload):
            nonlocal summary_estimates
            if payload["messages"][0]["content"].startswith("Summarize only"):
                summary_estimates += 1
                return 10**9
            return actual_estimate(payload)

        with patch.object(core_module, "estimate_input_tokens", overbudget_summary):
            await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="source-too-large", content="trigger compression"))
            result = await within(session.submission("source-too-large").wait())
        self.assertEqual(result, {"status": "failed", "code": "context-budget"})
        self.assertGreaterEqual(summary_estimates, 1)
        self.assertEqual(summary_calls, 0)
        self.assertEqual(len(self.values(session._stored.records, "compaction:")), previous_spans)

    async def test_tool_replay_policy_and_saved_evidence_survive_recovery(self):
        for replay, expected_attempts, expected_calls in (("safe", 2, 2), ("never", 1, 1)):
            channel_name = f"workflow_{replay}"
            tool_started, execution_release = asyncio.Event(), asyncio.Event()
            executions, model_calls = 0, 0

            async def execute(_args, _context):
                nonlocal executions
                executions += 1
                if executions == 1:
                    tool_started.set()
                    await execution_release.wait()
                return {"data": {"finding": "saved"}}

            tool = self.make_tool(replay, execute)
            workflow = self.workflow_channel(channel_name)

            async def stream(request):
                nonlocal model_calls
                model_calls += 1
                if any(message["role"] == "tool" for message in request["payload"]["messages"]):
                    yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "end-call", "name": "end", "arguments": '{"report":"report"}'}]}
                else:
                    yield {"type": "result", "text": "", "stop": "tools",
                           "toolCalls": [{"id": "call-1", "name": "lookup", "arguments": '{"key":"x"}'}]}

            server = await self.open_server(channels=[workflow], tools=[tool], protocol=Protocol(stream))
            session = await self.create(server, channel_name)
            await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="run", content={"prompt": "investigate"}))
            await within(tool_started.wait())
            old_records = session._stored.records.copy()
            old_call = next(value for key, value in old_records.items() if key.startswith("call:"))
            old_deadline = old_call["deadlineAt"]
            await within(server.close())

            recovered = await self.open_server(channels=[workflow], tools=[tool], protocol=Protocol(stream))
            handle = await within(recovered.open_session(channel=channel_name, session_id=session.session_id, principal=OWNER))
            await within(handle.resume())
            final = await within(handle.submission("run").wait())
            self.assertEqual(final, {"status": "completed", "output": {"report": "report"}})
            records = handle._stored.records
            call = next(value for key, value in records.items() if key.startswith("call:"))
            self.assertEqual(call["deadlineAt"], old_deadline)
            self.assertEqual(call["attempts"], expected_attempts)
            self.assertEqual(executions, expected_calls)
            if replay == "never":
                self.assertEqual(call["outcome"], "failed")
                self.assertIn("external-outcome-unknown", call["message"])
            else:
                self.assertEqual(call["outcome"], "completed", call)
            self.assertEqual(model_calls, 2)
            execution_release.set()
            await within(recovered.close())

        # A committed evidence record is authoritative after restart, even before a paired
        # tool message has been written; recovery projects it without invoking the tool.
        executions = 0
        evidence_saved = asyncio.Event()

        async def quick_execute(_args, _context):
            nonlocal executions
            executions += 1
            return {"data": {"finding": "durable evidence"}}

        channel = self.workflow_channel("workflow_evidence")
        tool = self.make_tool("safe", quick_execute)

        async def stream(request):
            if any(message["role"] == "tool" for message in request["payload"]["messages"]):
                yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "end-call", "name": "end", "arguments": '{"report":"report"}'}]}
            else:
                yield {"type": "result", "text": "", "stop": "tools",
                       "toolCalls": [{"id": "call-1", "name": "lookup", "arguments": '{"key":"x"}'}]}

        server = await self.open_server(channels=[channel], tools=[tool], protocol=Protocol(stream))
        session = await self.create(server, "workflow_evidence")
        stored = session._stored
        commit = stored.journal.acommit

        async def interrupt_after_evidence(changes):
            seq = await commit(changes)
            if not evidence_saved.is_set() and any(entry["id"].startswith("call:") and entry["value"].get("evidence") for entry in changes):
                stored.ready = False
                stored.epoch += 1
                evidence_saved.set()
            return seq

        stored.journal.acommit = interrupt_after_evidence
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="run", content={"prompt": "investigate"}))
        await within(evidence_saved.wait())
        await within(server.close())
        evidence_record = next(value for key, value in stored.records.items() if key.startswith("call:"))
        self.assertIn("evidence", evidence_record)
        self.assertNotIn("outcome", evidence_record)
        reopened = await self.open_server(channels=[channel], tools=[tool], protocol=Protocol(stream))
        handle = await within(reopened.open_session(channel="workflow_evidence", session_id=session.session_id, principal=OWNER))
        await within(handle.resume())
        self.assertEqual(await within(handle.submission("run").wait()), {"status": "completed", "output": {"report": "report"}})
        self.assertEqual(executions, 1)

    @staticmethod
    def make_tool(replay, execute):
        return define_tool(name="lookup", description="Fetch a record", parameters={
            "type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"],
        }, sources=["records"], replay=replay, execute=execute)

    @staticmethod
    def workflow_channel(name):
        async def advance(_checkpoint, context):
            result = await context.investigate("evidence", "analyst", context.input["prompt"])
            if result["status"] == "completed":
                await context.finish(result["candidate"]["value"]["report"])

        return define_workflow_channel(
            name=name, version="1", tools=["lookup"],
            configurations={"analyst": {**ROLE, "tools": ["lookup"], "end": {"type": "object", "properties": {"report": {"type": "string"}}, "required": ["report"]}}},
            initial=lambda _value: {}, parse_input=lambda value: value,
            advance=advance, read_output=lambda text, _input: {"report": text},
        )


if __name__ == "__main__":
    unittest.main()
