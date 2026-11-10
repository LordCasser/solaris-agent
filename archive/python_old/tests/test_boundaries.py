import asyncio
import json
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
    define_tool,
)


OWNER = {"namespace": "boundary-test", "id": "owner", "scope": "team"}
HASH = "b" * 64
PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "test-key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 1024}],
}
ROLE = {"model": "model/text", "instructions": "Use supplied context.",
        "sampling": {"maxOutputTokens": 256}}


async def within(awaitable):
    return await asyncio.wait_for(awaitable, 2)


class Protocol:
    def __init__(self, stream):
        self.stream = stream


def success(text="answer"):
    async def stream(_request):
        yield {"type": "result", "text": text, "stop": "stop"}
    return Protocol(stream)


def gen_channel():
    return define_generation_channel(
        name="generation", version="1",
        generate={"model": ROLE["model"], "instructions": "Generate", "sampling": {"maxOutputTokens": 128}},
        parse_input=lambda value: value,
        render_input=lambda value: value["prompt"],
        read_output=lambda text, _input: {"text": text},
    )


def interactive_channel(*, tools=(), limits=None):
    return define_interactive_channel(name="interactive", version="1", conversation={**ROLE, **({"tools": list(tools)} if tools else {})},
                                      tools=list(tools), limits=limits or {})


class BoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-boundaries-")
        self.data_dir = Path(self.temp.name)
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await within(server.close())
        self.temp.cleanup()

    async def open_server(self, *, channels=None, protocol=None, authorize=None, tools=()):
        server = await within(create_agent_server(
            data_dir=self.data_dir, channels=channels or [gen_channel()], providers=[PROVIDER],
            implementation_hashes={channel.name: HASH for channel in channels or [gen_channel()]}, authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _owner, _ref: "test-secret", protocol=protocol or success(), registered_tools=tools,
        ))
        self.servers.append(server)
        return server

    async def create(self, server, channel="generation"):
        return await within(server.create_session(channel=channel, session_id=str(uuid4()), principal=OWNER))

    async def test_concurrent_close_rejects_old_handles_and_releases_volume(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def slow(_request):
            started.set()
            await release.wait()
            yield {"type": "result", "text": "done", "stop": "stop"}

        server = await self.open_server(protocol=Protocol(slow))
        session = await self.create(server)
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="old", content={"prompt": "input"}))
        await within(started.wait())
        await within(asyncio.gather(server.close(), server.close()))
        with self.assertRaises(ServiceError) as error:
            await within(session.view())
        self.assertEqual(error.exception.code, "server-closed")
        with self.assertRaises(ServiceError) as error:
            await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="new", content={"prompt": "late"}))
        self.assertEqual(error.exception.code, "server-closed")

        reopened = await self.open_server(protocol=success("resumed"))
        handle = await within(reopened.open_session(channel="generation", session_id=session.session_id, principal=OWNER))
        await within(handle.resume())
        result = await within(handle.submission("old").wait())
        self.assertEqual(result, {"status": "completed", "output": {"text": "resumed"}})
        release.set()

    async def test_close_during_resume_authorization_never_enables_old_resume(self):
        gate, entered = asyncio.Event(), asyncio.Event()
        block_execute = False

        async def authorize(access):
            if block_execute and access["action"] == "execute":
                entered.set()
                await gate.wait()
            return True

        server = await self.open_server(authorize=authorize)
        session = await self.create(server)
        await within(server.close())
        block_execute = True
        reopened = await self.open_server(authorize=authorize)
        handle = await within(reopened.open_session(channel="generation", session_id=session.session_id, principal=OWNER))
        resuming = asyncio.create_task(handle.resume())
        await within(entered.wait())
        await within(reopened.close())
        gate.set()
        await within(resuming)
        stored = reopened._sessions[("generation", session.session_id)]
        self.assertFalse(stored.ready)
        self.assertEqual(stored.blocked, "session-closed")

    async def test_close_during_submit_authorization_does_not_persist_input(self):
        block, entered, release = False, asyncio.Event(), asyncio.Event()

        async def authorize(access):
            if block and access["action"] == "execute":
                entered.set()
                await release.wait()
            return True

        server = await self.open_server(authorize=authorize)
        session = await self.create(server)
        block = True
        submission = asyncio.create_task(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="during-close", content={"prompt": "must not persist"}))
        await within(entered.wait())
        await within(server.close())
        release.set()
        with self.assertRaises(ServiceError) as error:
            await within(submission)
        self.assertEqual(error.exception.code, "server-closed")
        self.assertNotIn("input:during-close", session._stored.records)

    async def test_execution_is_rechecked_after_attempt_registration(self):
        allow = True
        calls = 0

        async def authorize(access):
            return allow if access["action"] == "execute" else True

        async def stream(_request):
            nonlocal calls
            calls += 1
            yield {"type": "result", "text": "must not arrive", "stop": "stop"}

        server = await self.open_server(authorize=authorize, protocol=Protocol(stream))
        session = await self.create(server)
        stored = session._stored
        commit = stored.journal.acommit

        async def commit_then_revoke(changes):
            nonlocal allow
            seq = await commit(changes)
            if any(entry["id"].startswith("attempt:") for entry in changes):
                allow = False
            return seq

        stored.journal.acommit = commit_then_revoke
        result = await within((await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="race", content={"prompt": "x"}))).wait())
        self.assertEqual(result, {"status": "failed", "code": "authorization-revoked"})
        self.assertEqual(calls, 0)
        self.assertTrue(any(key.startswith("attempt:") for key in stored.records))

    async def test_saved_model_result_recovers_without_resampling(self):
        after_result, waiting_auth = False, asyncio.Event()
        release_auth = asyncio.Event()
        calls = 0

        async def authorize(access):
            if after_result and access["action"] == "execute":
                waiting_auth.set()
                await release_auth.wait()
            return True

        async def stream(_request):
            nonlocal calls, after_result
            calls += 1
            after_result = True
            yield {"type": "result", "text": "durable candidate", "stop": "stop"}

        server = await self.open_server(authorize=authorize, protocol=Protocol(stream))
        session = await self.create(server)
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="saved", content={"prompt": "persist this result"}))
        await within(waiting_auth.wait())
        stored = session._stored
        self.assertTrue(any(key.startswith("request:") and record.get("result", {}).get("text") == "durable candidate"
                             for key, record in stored.records.items()))
        self.assertNotIn("terminal", stored.input("saved"))
        await within(server.close())
        release_auth.set()

        reopened = await self.open_server(protocol=Protocol(stream))
        handle = await within(reopened.open_session(channel="generation", session_id=session.session_id, principal=OWNER))
        await within(handle.resume())
        self.assertEqual(await within(handle.submission("saved").wait()),
                         {"status": "completed", "output": {"text": "durable candidate"}})
        self.assertEqual(calls, 1)

    async def test_completed_success_wins_over_later_generic_cancel(self):
        server = await self.open_server()
        session = await self.create(server)
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="finished", content={"prompt": "done"}))
        result = await within(receipt.wait())
        self.assertEqual(result["status"], "completed")
        self.assertEqual((await within(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), )))["status"], "completed")
        self.assertEqual((await within(session.find_input("finished")))["output"], result["output"])

    async def test_queued_interactive_input_never_enters_the_current_frozen_request(self):
        first_started, release_first, second_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
        payloads = []

        async def stream(request):
            payloads.append(request["payload"])
            if len(payloads) == 1:
                first_started.set()
                await release_first.wait()
            else:
                second_started.set()
            yield {"type": "result", "text": f"answer {len(payloads)}", "stop": "stop"}

        server = await self.open_server(channels=[interactive_channel()], protocol=Protocol(stream))
        session = await self.create(server, "interactive")
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="first", content="original question"))
        await within(first_started.wait())
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="queued", content="must remain queued"))
        self.assertEqual((await within(session.view()))["latestInput"]["requestId"], "first")
        release_first.set()
        await within(second_started.wait())
        contents = [message["content"] for message in payloads[0]["messages"]]
        self.assertIn("original question", contents)
        self.assertNotIn("must remain queued", contents)
        next_contents = [message["content"] for message in payloads[1]["messages"]]
        self.assertIn("original question", next_contents)
        self.assertIn("answer 1", next_contents)
        self.assertIn("must remain queued", next_contents)

    async def test_cancel_discards_queue_then_new_turn_keeps_only_closed_tool_pair(self):
        tool_started, release_second_model, second_model_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
        payloads = []
        model_calls = 0

        tool = define_tool(name="lookup", description="Fetch evidence", parameters={
            "type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"],
        }, sources=["records"], replay="safe", execute=lambda _args: {"fact": "kept"})

        async def stream(request):
            nonlocal model_calls
            model_calls += 1
            payloads.append(request["payload"])
            if model_calls == 1:
                yield {"type": "result", "text": "", "stop": "tools",
                       "toolCalls": [{"id": "provider-1", "name": "lookup", "arguments": '{"key":"x"}'}]}
            elif model_calls == 2:
                second_model_started.set()
                await release_second_model.wait()
                yield {"type": "result", "text": "late result", "stop": "stop"}
            else:
                yield {"type": "result", "text": "new result", "stop": "stop"}

        # The tool is synchronous and deliberately signals only after its durable call attempt begins.
        original_execute = tool.execute

        async def execute(args, _context):
            tool_started.set()
            return original_execute(args)

        tool = type(tool)(tool.spec, tool.parse_arguments, execute)
        server = await self.open_server(channels=[interactive_channel(tools=["lookup"])], tools=[tool], protocol=Protocol(stream))
        session = await self.create(server, "interactive")
        first = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="first", content="investigate evidence"))
        await within(tool_started.wait())
        queued = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="queued", content="discard this input"))
        turn_id = first.input["turnId"]
        await within(second_model_started.wait())
        stopped = await within(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), turn_id=turn_id))
        self.assertEqual(stopped["status"], "cancelled")
        self.assertEqual(await within(session.submission("queued").wait()), {"status": "discarded", "code": "cancelled"})
        follow = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="follow", content="new question"))
        self.assertEqual((await within(follow.wait()))["status"], "completed")
        history = payloads[-1]["messages"]
        assistant = next(message for message in history if message.get("toolCalls"))
        receipt = next(message for message in history if message["role"] == "tool")
        self.assertEqual(assistant["toolCalls"][0]["id"], "provider-1")
        self.assertEqual(receipt["callId"], "provider-1")
        contents = [message["content"] for message in history]
        self.assertIn("investigate evidence", contents)
        self.assertIn("new question", contents)
        self.assertFalse(any("discard this input" in content or "late result" in content for content in contents))
        self.assertEqual(model_calls, 3)
        release_second_model.set()

    async def test_interactive_model_failure_discards_queue_before_accepting_new_turn(self):
        first_started, release_first = asyncio.Event(), asyncio.Event()
        calls, payloads = 0, []

        async def stream(request):
            nonlocal calls
            calls += 1
            payloads.append(request["payload"])
            if calls == 1:
                first_started.set()
                await release_first.wait()
                raise ModelError("provider-failed")
            yield {"type": "result", "text": "fresh answer", "stop": "stop"}

        server = await self.open_server(channels=[interactive_channel()], protocol=Protocol(stream))
        session = await self.create(server, "interactive")
        first = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="first", content="failing question"))
        await within(first_started.wait())
        queued = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="queued", content="drop this queued input"))
        release_first.set()
        self.assertEqual(await within(first.wait()), {"status": "failed", "code": "provider-failed"})
        self.assertEqual(await within(queued.wait()), {"status": "discarded", "code": "provider-failed"})
        fresh = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="fresh", content="new independent question"))
        self.assertEqual(await within(fresh.wait()), {"status": "completed", "output": "fresh answer"})
        contents = [message["content"] for message in payloads[-1]["messages"]]
        self.assertIn("failing question", contents)
        self.assertIn("new independent question", contents)
        self.assertFalse(any("drop this queued input" in content for content in contents))
        self.assertEqual(calls, 2)

    async def test_terminal_write_fault_keeps_saved_stop_and_blocks_queue_until_recovery(self):
        started, release = asyncio.Event(), asyncio.Event()
        calls = 0

        async def stream(_request):
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            yield {"type": "result", "text": "late", "stop": "stop"}

        server = await self.open_server(channels=[interactive_channel()], protocol=Protocol(stream))
        session = await self.create(server, "interactive")
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="active", content="stop me"))
        await within(started.wait())
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="queued", content="must not dispatch"))
        journal = session._stored.journal
        handle = journal._handle
        original_write = handle.write

        class FailingWriter:
            def write(self, data):
                row = json.loads(bytes(data))
                if any(entry["id"] == "input:active" and "terminal" in entry["value"] for entry in row["changes"]):
                    raise OSError("injected terminal write failure")
                return original_write(data)

            def close(self):
                handle.close()

        journal._handle = FailingWriter()
        with self.assertRaises(ServiceError) as error:
            await within(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), ))
        self.assertEqual(error.exception.code, "storage-failed")
        self.assertTrue(journal.faulted)
        self.assertEqual(calls, 1)
        self.assertEqual(session._stored.input("active")["stop"]["status"], "cancelled")
        self.assertEqual(session._stored.input("queued")["delivery"], "discarded")
        with self.assertRaises(ServiceError) as error:
            await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="later", content="must remain blocked"))
        self.assertEqual(error.exception.code, "storage-failed")

        await within(server.close())
        reopened = await self.open_server(channels=[interactive_channel()], protocol=Protocol(stream))
        await within(reopened.recover())
        handle = await within(reopened.open_session(channel="interactive", session_id=session.session_id, principal=OWNER))
        self.assertEqual(await within(handle.submission("active").wait()), {"status": "cancelled", "code": "cancelled"})
        self.assertEqual(await within(handle.submission("queued").wait()), {"status": "discarded", "code": "cancelled"})
        self.assertEqual(calls, 1)
        release.set()


if __name__ == "__main__":
    unittest.main()
