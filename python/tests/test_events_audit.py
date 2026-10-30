import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel, define_tool


PRINCIPAL = {"namespace": "events-audit", "id": "owner", "scope": "team"}
PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "key"},
    "models": [{"id": "text", "contextTokens": 4096, "maxOutputTokens": 128}],
}


async def within(awaitable):
    return await asyncio.wait_for(awaitable, 3)


class EventTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-events-audit-")
        self.first_poll = asyncio.Event()
        self.release_first = asyncio.Event()
        self.second_poll = asyncio.Event()
        self.release_delta = asyncio.Event()
        self.delta_read = asyncio.Event()
        self.release_read = asyncio.Event()
        self.armed = False
        self.calls = 0
        self.queue_case = False

        async def authorize(access):
            if access["action"] == "read" and self.armed:
                self.armed = False
                self.delta_read.set()
                await self.release_read.wait()
            return True

        async def stream(_request):
            self.calls += 1
            if self.calls == 1:
                self.first_poll.set()
                await self.release_first.wait()
                yield {"type": "result", "text": "", "stop": "tools", "toolCalls": [
                    {"id": "provider-call", "name": "query", "arguments": '{"token":"raw-tool-parameter"}'}
                ]}
            elif self.calls == 2:
                if self.queue_case:
                    yield {"type": "result", "text": "queued answer", "stop": "stop"}
                    return
                self.second_poll.set()
                await self.release_delta.wait()
                yield {"type": "delta", "text": "temporary"}
                await self.delta_read.wait()
                yield {"type": "result", "text": "final", "stop": "stop"}
            else:
                yield {"type": "result", "text": f"answer-{self.calls}", "stop": "stop"}

        async def execute(_args):
            return {"ok": True}

        self.core = await within(create_agent_server(
            data_dir=Path(self.temp.name), implementation_hashes={channel.name: "a" * 64 for channel in [define_interactive_channel(
                name="chat", version="1", tools=["query"],
                conversation={"model": "model/text",
                              "instructions": "Answer the user.", "sampling": {"maxOutputTokens": 64},
                              "tools": ["query"]},
            )]},
            channels=[define_interactive_channel(
                name="chat", version="1", tools=["query"],
                conversation={"model": "model/text",
                              "instructions": "Answer the user.", "sampling": {"maxOutputTokens": 64},
                              "tools": ["query"]},
            )], providers=[PROVIDER], authorize=authorize,
            resolve_credential=lambda _principal, _ref: "secret", protocol=type("Protocol", (), {"stream": staticmethod(stream)})(),
            registered_tools=[define_tool(
                name="query", description="Query records.",
                parameters={"type": "object", "properties": {"token": {"type": "string"}}, "required": ["token"]},
                execute=execute, replay="safe", sources=["records"],
            )],
        ))
        self.session = await within(self.core.create_session(channel="chat", session_id=str(uuid4()), principal=PRINCIPAL))

    async def asyncTearDown(self):
        await within(self.core.close())
        self.temp.cleanup()

    async def test_persistent_final_message_survives_a_slow_read_gate(self):
        receipt = await within(self.session.submit(branch_id=self.session._stored.records.get("current", {}).get("branchId"), request_id="turn", content="investigate"))
        await within(self.first_poll.wait())
        events = []
        tool_message_seen = asyncio.Event()
        async def observe():
            async for event in self.session.watch(request_id="turn"):
                events.append(event)
                message = event.get("message", {})
                if message.get("role") == "assistant" and not message.get("content"):
                    tool_message_seen.set()
        observer = asyncio.create_task(observe())
        self.release_first.set()
        await within(tool_message_seen.wait())
        await within(self.second_poll.wait())
        self.armed = True
        self.release_delta.set()
        await within(self.delta_read.wait())
        self.delta_read.set()
        self.assertEqual(await within(receipt.wait()), {"status": "completed", "output": "final"})
        self.release_read.set()
        await within(observer)

        final_index = next(i for i, event in enumerate(events) if event.get("type") == "message" and event["message"].get("content") == "final")
        result_index = next(i for i, event in enumerate(events) if event.get("type") == "result")
        self.assertLess(final_index, result_index)
        final_event = events[final_index]
        self.assertEqual(final_event["message"]["turnId"], final_event["input"]["turnId"])
        self.assertEqual(final_event["input"]["commitSeq"], final_event["message"]["position"]["commitSeq"])
        self.assertEqual(events[result_index]["input"]["commitSeq"], final_event["message"]["position"]["commitSeq"])
        self.assertNotIn("raw-tool-parameter", json.dumps(events))

    async def test_queued_input_is_published_as_a_user_message(self):
        first = await within(self.session.submit(branch_id=self.session._stored.records.get("current", {}).get("branchId"), request_id="first", content="first prompt"))
        await within(self.first_poll.wait())
        queued = await within(self.session.submit(branch_id=self.session._stored.records.get("current", {}).get("branchId"), request_id="queued", content="queued prompt"))
        self.assertEqual(queued.input["delivery"], "queued")
        events = []
        snapshot_seen = asyncio.Event()
        async def observe_queued():
            async for event in self.session.watch(request_id="queued"):
                events.append(event)
                if event.get("type") == "snapshot":
                    snapshot_seen.set()
        observer = asyncio.create_task(observe_queued())
        await within(snapshot_seen.wait())
        self.queue_case = True
        self.release_first.set()
        self.assertEqual((await within(first.wait()))["status"], "completed")
        self.assertEqual((await within(queued.wait()))["status"], "completed")
        await within(observer)
        user_event = next(event for event in events if event.get("type") == "message" and event["message"].get("role") == "user")
        self.assertEqual(user_event["message"]["content"], "queued prompt")
        self.assertEqual(user_event["input"]["commitSeq"], user_event["message"]["position"]["commitSeq"])
        self.assertLess(events.index(user_event), next(i for i, event in enumerate(events) if event.get("type") == "result"))


if __name__ == "__main__":
    unittest.main()
