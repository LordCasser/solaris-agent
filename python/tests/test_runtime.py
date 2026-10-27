import asyncio
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (
    ModelError,
    ServiceError,
    create_agent_server,
    define_generation_channel,
    define_interactive_channel,
    define_loop_channel,
    define_tool,
    define_workflow_channel,
)
from solaris_agent.history import read_payload


OWNER = {"namespace": "runtime-test", "id": "alice", "scope": "team"}
HASH = "a" * 64
ENDPOINT = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "test-key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 1024}],
}
ROLE = {"model": {"endpoint": "model", "modelId": "text"}, "instructions": "Use supplied evidence.",
        "sampling": {"maxOutputTokens": 256}}


async def within(awaitable):
    return await asyncio.wait_for(awaitable, 2)


class Protocol:
    def __init__(self, stream):
        self._stream = stream

    def stream(self, request):
        return self._stream(request)


def immediate(text="answer", stop="stop", tool_calls=None):
    async def stream(_request):
        yield {"type": "result", "text": text, "stop": stop, **({"toolCalls": tool_calls} if tool_calls is not None else {})}
    return Protocol(stream)


def generation(*, read_output=None, limits=None):
    def parse(value):
        return value
    return define_generation_channel(
        name="generate", version="1", limits=limits or {},
        generate={"model": ROLE["model"], "instructions": "Generate.", "sampling": {"maxOutputTokens": 128}},
        parse_input=parse,
        render_input=lambda value: value["prompt"],
        read_output=read_output or (lambda text, _value: {"text": text}),
    )


def chat(*, limits=None, tools=(), conversation=None):
    return define_interactive_channel(name="chat", version="1", tools=list(tools), limits=limits or {},
                                      conversation=conversation or ROLE)


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-runtime-")
        self.data_dir = Path(self._temp.name)
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await within(server.close())
        self._temp.cleanup()

    async def open_server(self, *, channels=None, endpoints=None, protocol=None, authorize=None, tools=(), data_dir=None):
        server = await within(create_agent_server(
            data_dir=data_dir or self.data_dir,
            channels=channels or [generation()],
            endpoints=endpoints or [ENDPOINT], implementation_hash=HASH,
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _owner, _ref: "test-secret",
            protocol=protocol or immediate(), tools=tools,
        ))
        self.servers.append(server)
        return server

    async def create(self, server, channel="generate"):
        return await within(server.create_session(channel=channel, session_id=str(uuid4()), principal=OWNER))

    async def finish(self, receipt):
        return await within(receipt.wait())

    async def test_generation_idempotency_conflict_and_output_validation(self):
        calls = 0

        async def stream(_request):
            nonlocal calls
            calls += 1
            yield {"type": "result", "text": "validated", "stop": "stop"}

        server = await self.open_server(channels=[generation(read_output=lambda _text, _input: (_ for _ in ()).throw(ValueError()))],
                                        protocol=Protocol(stream))
        session = await self.create(server)
        first = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="same", content={"prompt": "one"}))
        result = await self.finish(first)
        self.assertEqual(result, {"status": "failed", "code": "invalid-output"})
        duplicate = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="same", content={"prompt": "different"}))
        self.assertFalse(duplicate.created)
        self.assertEqual((await within(session.find_input("same")))["error"]["code"], "invalid-output")
        self.assertEqual(calls, 1)
        with self.assertRaises(ServiceError) as error:
            await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="new", content={"prompt": "two"}))
        self.assertEqual(error.exception.code, "input-limit")

    async def test_close_reopen_requires_explicit_recovery_and_reuses_frozen_request(self):
        started = asyncio.Event()

        async def stalled(request):
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise
            yield {"type": "result", "text": request["payload"]["messages"][-1]["content"], "stop": "stop"}

        channel = generation()
        server = await self.open_server(channels=[channel], protocol=Protocol(stalled))
        session = await self.create(server)
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="recover", content={"prompt": "frozen prompt"}))
        await within(started.wait())
        await within(server.close())
        reopened_protocol = immediate("recovered")
        reopened = await self.open_server(channels=[generation()], protocol=reopened_protocol)
        handle = await within(reopened.open_session(channel="generate", session_id=session.session_id, principal=OWNER))
        self.assertEqual((await within(handle.find_input("recover")))["status"], "blocked")
        await within(handle.resume())
        self.assertEqual(await self.finish(handle.submission("recover")), {"status": "completed", "output": {"text": "recovered"}})

    async def test_late_generation_result_after_cancel_is_ignored(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def ignoring_cancel(_request):
            started.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
            yield {"type": "result", "text": "late", "stop": "stop"}

        server = await self.open_server(protocol=Protocol(ignoring_cancel))
        session = await self.create(server)
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="cancel", content={"prompt": "work"}))
        await within(started.wait())
        aborting = asyncio.create_task(session.abort(branch_id=session._stored.records.get("current", {}).get("branchId"), ))
        stored = server._sessions[("generate", session.session_id)]
        await within(stored.signal.wait())
        release.set()
        self.assertEqual((await within(aborting))["status"], "cancelled")
        self.assertEqual(await self.finish(receipt), {"status": "cancelled", "code": "cancelled"})
        self.assertEqual((await within(session.find_input("cancel")))["error"]["code"], "cancelled")

    async def test_unknown_authorization_blocks_until_explicit_resume(self):
        authorization = {"value": True}
        started, release = asyncio.Event(), asyncio.Event()
        calls = 0

        async def stream(_request):
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            yield {"type": "result", "text": "saved", "stop": "stop"}

        server = await self.open_server(authorize=lambda access: authorization["value"] if access["action"] == "execute" else True,
                                        protocol=Protocol(stream))
        session = await self.create(server)
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="blocked", content={"prompt": "task"}))
        await within(started.wait())
        authorization["value"] = "unknown"
        release.set()
        for _ in range(100):
            view = await within(session.find_input("blocked"))
            if view["status"] == "blocked":
                break
            await within(asyncio.sleep(0.01))
        self.assertEqual(view["status"], "blocked")
        authorization["value"] = True
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="blocked", content={"prompt": "changed"}))
        self.assertEqual(calls, 1)
        await within(session.resume())
        self.assertEqual(await self.finish(session.submission("blocked")), {"status": "completed", "output": {"text": "saved"}})
        self.assertEqual(calls, 1)

    async def test_workflow_tool_pairing_checkpoint_and_recovery(self):
        evidence_started, checkpoint_saved = asyncio.Event(), asyncio.Event()
        gate = asyncio.Event()
        tool_calls = 0
        model_calls = []

        tool = define_tool(name="lookup", description="Look up evidence.",
                           parameters={"type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"]},
                           replay="safe", sources=["records"], execute=lambda _args, _context: {"data": {"finding": "observed"}})

        async def advance(checkpoint, context):
            if checkpoint["phase"] == 0:
                result = await context.investigate("evidence", "analyst", context.input["prompt"])
                if result["status"] == "completed":
                    await context.save({"phase": 1, "evidence": result["candidate"]["value"]["report"]})
                    checkpoint_saved.set()
                    await gate.wait()
            else:
                result = await context.request("report", "reporter", checkpoint["evidence"])
                if result["status"] == "completed":
                    await context.finish(result["text"])

        workflow = define_workflow_channel(
            name="workflow", version="1", tools=["lookup"],
            roles={"analyst": {**ROLE, "tools": ["lookup"], "end": {"type": "object", "properties": {"report": {"type": "string"}}, "required": ["report"]}}, "reporter": ROLE},
            initial=lambda _value: {"phase": 0}, progress=lambda cp: {"phase": cp["phase"]},
            parse_input=lambda value: value,
            advance=advance, read_output=lambda text, _input: {"report": text},
        )

        async def stream(request):
            nonlocal tool_calls
            model_calls.append(request)
            payload = request["payload"]
            if payload.get("tools"):
                if any(message["role"] == "tool" for message in payload["messages"]):
                    yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "end-call", "name": "end", "arguments": '{"report":"finding confirmed"}'}]}
                else:
                    tool_calls += 1
                    evidence_started.set()
                    yield {"type": "result", "text": "", "stop": "tools",
                           "toolCalls": [{"id": "provider-call", "name": "lookup", "arguments": '{"key":"x"}'}]}
            else:
                yield {"type": "result", "text": "final report", "stop": "stop"}

        server = await self.open_server(channels=[workflow], tools=[tool], protocol=Protocol(stream))
        session = await self.create(server, "workflow")
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="run", content={"prompt": "investigate this"}))
        await within(evidence_started.wait())
        await within(checkpoint_saved.wait())
        await within(server.close())
        gate.set()

        reopened = await self.open_server(channels=[workflow], tools=[tool], protocol=Protocol(stream))
        handle = await within(reopened.open_session(channel="workflow", session_id=session.session_id, principal=OWNER))
        await within(reopened.recover())
        self.assertEqual(await self.finish(handle.submission("run")), {"status": "completed", "output": {"report": "final report"}})
        self.assertEqual(tool_calls, 1)
        self.assertTrue(any(request["payload"].get("tools") for request in model_calls))
        stored = reopened._sessions[("workflow", session.session_id)]
        conversation = next(value for key, value in stored.records.items() if key.startswith("conversation:"))
        from solaris_agent.history import read_history
        history = read_history(stored.records, {"id": conversation["id"], "count": conversation["messageCount"], "ref": conversation["historyRef"]})
        assistant = next(message for message in history if message.get("toolCalls"))
        tool_message = next(message for message in history if message["role"] == "tool")
        self.assertEqual(assistant["toolCalls"][0]["id"], "provider-call")
        self.assertEqual(tool_message["callId"], "provider-call")
        self.assertEqual(conversation["messageCount"], len(history))

    async def test_interactive_queue_fixed_message_page_and_old_turn_cancel_is_scoped(self):
        first_started, release_first, second_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
        calls = 0

        async def stream(_request):
            nonlocal calls
            calls += 1
            if calls == 1:
                first_started.set()
                await release_first.wait()
                yield {"type": "result", "text": "first answer", "stop": "stop"}
            else:
                second_started.set()
                await asyncio.Event().wait()
                yield {"type": "result", "text": "second answer", "stop": "stop"}

        server = await self.open_server(channels=[chat(limits={"maxQueuedInputs": 2})], protocol=Protocol(stream))
        session = await self.create(server, "chat")
        first = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="one", content="first question"))
        await within(first_started.wait())
        before = await within(session.messages(limit=1))
        second = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="two", content="second question"))
        self.assertEqual(second.input["delivery"], "queued")
        release_first.set()
        await within(second_started.wait())
        old_page = await within(session.messages(until_commit=before["untilCommit"], limit=10))
        self.assertEqual([item["content"] for item in old_page["items"]], [item["content"] for item in before["items"]])
        old_turn = first.input["turnId"]
        self.assertEqual((await within(session.abort(branch_id=session._stored.records.get("current", {}).get("branchId"), turn_id=old_turn)))["status"], "completed")
        self.assertEqual((await within(session.find_input("two")))["status"], "working")
        self.assertEqual(calls, 2)
        await within(session.abort(branch_id=session._stored.records.get("current", {}).get("branchId"), ))

    async def test_loop_runs_on_interval_and_stop_prevents_later_ticks(self):
        interval = 40
        rounds = 0
        next_round = asyncio.Event()

        async def advance(_checkpoint, context):
            nonlocal rounds
            rounds += 1
            if rounds == 2:
                next_round.set()
            await context.finish("done")

        loop = define_loop_channel(name="ticker", version="1", interval_ms=interval,
                                   roles={}, initial=lambda value: value, advance=advance,
                                   read_output=lambda text, _value: {"text": text})
        server = await self.open_server(channels=[loop])
        session = await self.create(server, "ticker")
        first = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="start", content="fixed"))
        self.assertEqual((await self.finish(first))["status"], "completed")
        await within(next_round.wait())
        self.assertEqual((await within(session.view()))["loop"]["status"], "working")
        self.assertEqual((await within(session.abort(branch_id=session._stored.records.get("current", {}).get("branchId"), )))["status"], "stopped")
        stopped_count = len((await within(session.list_inputs()))["items"])
        await within(asyncio.sleep(interval / 1000 * 2))
        self.assertEqual(len((await within(session.list_inputs()))["items"]), stopped_count)
        self.assertEqual((await within(session.view()))["loop"]["status"], "stopped")

    async def test_compaction_preserves_original_question_and_rejects_bad_candidate(self):
        compact_endpoint = {**ENDPOINT, "models": [{"id": "text", "contextTokens": 2000, "maxOutputTokens": 256}]}
        channel = define_interactive_channel(
            name="compact", version="1", conversation={**ROLE, "context": {"headroomTokens": 0, "keepRecentTokens": 300}},
            limits={"timeoutMs": 10000},
        )
        invalid = "任务与约束\n只保留范围。\n事实与证据\n历史事实。\n已完成动作\n已完成查询。\n未决问题\n无记录。\n工作位置\n历史位置。"
        summary_requests = []
        regular_requests = []

        async def stream(request):
            messages = request["payload"]["messages"]
            if messages[0]["content"].startswith("Summarize only"):
                summary_requests.append(request)
                yield {"type": "result", "text": invalid, "stop": "stop"}
            else:
                regular_requests.append(request)
                yield {"type": "result", "text": "answer " + "x" * 100, "stop": "stop"}

        server = await self.open_server(channels=[channel], endpoints=[compact_endpoint], protocol=Protocol(stream))
        session = await self.create(server, "compact")
        for index in range(4):
            receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id=f"q{index}", content=f"question {index}; preserve this exact text"))
            self.assertEqual((await self.finish(receipt))["status"], "completed")
        trigger = "question with an exact retained constraint " + "z" * 5000
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="trigger", content=trigger))
        result = await self.finish(session.submission("trigger"))
        self.assertEqual(result, {"status": "failed", "code": "context-budget"})
        self.assertEqual(len(summary_requests), 1)
        records = server._sessions[("compact", session.session_id)].records
        span = next(value for key, value in records.items() if key.startswith("compaction:"))
        self.assertNotIn("replacement", span)
        source = records["request:" + span["source"]]
        frozen = read_payload(records, source["payload"])["messages"]
        self.assertTrue(any(message["content"] == trigger for message in frozen))
        self.assertTrue(any(message["content"] == "question 0; preserve this exact text" for message in frozen))


if __name__ == "__main__":
    unittest.main()
