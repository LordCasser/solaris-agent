import asyncio
import tempfile
import time
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (
    ServiceError,
    create_agent_server,
    define_generation_channel,
    define_interactive_channel,
    define_loop_channel,
    define_workflow_channel,
)


OWNER = {"namespace": "runtime-audit", "id": "alice", "scope": "team"}
HASH = "a" * 64
MODEL = "model/text"
PROVIDER = {
    "id": "model", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
    "auth": {"scheme": "bearer", "credentialRef": "test-key"},
    "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 1024}],
}
ROLE = {"model": MODEL, "instructions": "Use supplied evidence.", "sampling": {"maxOutputTokens": 256}}


async def within(awaitable):
    return await asyncio.wait_for(awaitable, 3)


class Protocol:
    def stream(self, _request):
        async def result():
            yield {"type": "result", "text": "answer", "stop": "stop"}
        return result()


class StallingProtocol:
    def __init__(self, started, calls):
        self.started, self.calls = started, calls

    def stream(self, _request):
        async def result():
            self.calls[0] += 1
            self.started.set()
            await asyncio.Event().wait()
            yield {"type": "result", "text": "late", "stop": "stop"}
        return result()


class RuntimeAuditTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-runtime-audit-")
        self.servers = []

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await within(server.close())
        self.temp.cleanup()

    async def open_server(self, *, channels, authorize, protocol=None):
        server = await within(create_agent_server(
            data_dir=Path(self.temp.name), channels=channels, providers=[PROVIDER],
            implementation_hashes={channel.name: HASH for channel in channels}, authorize=authorize,
            resolve_credential=lambda _owner, _ref: "test-secret", protocol=protocol or Protocol(),
        ))
        self.servers.append(server)
        return server

    async def create(self, server, channel):
        return await within(server.create_session(channel=channel, session_id=str(uuid4()), principal=OWNER))

    async def test_ready_waiting_loop_resume_does_not_move_next_at(self):
        gate_on = False
        timer_auth_started = asyncio.Event()
        release_timer_auth = asyncio.Event()
        calls = 0

        async def authorize(access):
            nonlocal calls
            if gate_on and access["action"] == "execute" and "input" not in access:
                calls += 1
                if calls == 1:
                    timer_auth_started.set()
                    await release_timer_auth.wait()
            return True

        async def advance(_checkpoint, context):
            await context.finish("done")

        loop = define_loop_channel(name="ticker", version="1", interval_ms=500, configurations={},
                                   initial=lambda value: value, advance=advance,
                                   read_output=lambda text, _value: {"text": text})
        server = await self.open_server(channels=[loop], authorize=authorize)
        session = await self.create(server, "ticker")
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="start", content="fixed"))
        self.assertEqual((await within(receipt.wait()))["status"], "completed")
        gate_on = True
        await within(timer_auth_started.wait())

        before = (await within(session.view()))["loop"]["nextAt"]
        await within(session.resume())
        after = (await within(session.view()))["loop"]["nextAt"]
        release_timer_auth.set()
        self.assertEqual(after, before)

    async def test_unknown_execution_auth_keeps_loop_blocked_and_deadline_finishes_input(self):
        authorize_execution = True
        advance_started = asyncio.Event()
        try_to_finish = asyncio.Event()
        advances = 0

        async def authorize(access):
            if access["action"] == "execute":
                return authorize_execution
            return True

        async def advance(_checkpoint, context):
            nonlocal advances, authorize_execution
            advances += 1
            advance_started.set()
            await try_to_finish.wait()
            authorize_execution = "unknown"
            try:
                await context.finish("must not finish")
            except ServiceError:
                pass

        loop = define_loop_channel(name="ticker", version="1", interval_ms=60_000,
                                   limits={"timeoutMs": 180}, configurations={},
                                   initial=lambda value: value, advance=advance,
                                   read_output=lambda text, _value: {"text": text})
        server = await self.open_server(channels=[loop], authorize=authorize)
        session = await self.create(server, "ticker")
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="start", content="fixed"))
        await within(advance_started.wait())
        stored = server._sessions[("ticker", session.session_id)]
        original_deadline = stored.input("start")["deadlineAt"]
        try_to_finish.set()

        for _ in range(100):
            view = await within(session.find_input("start"))
            if view["status"] == "blocked":
                break
            await within(asyncio.sleep(0.005))
        self.assertEqual(view["status"], "blocked")
        self.assertGreater(original_deadline, time.time_ns() // 1_000_000)
        delay = max(0, (original_deadline - time.time_ns() // 1_000_000) / 1000) + 0.01
        await within(asyncio.sleep(delay))
        await within(session.resume())

        terminal = await within(session.find_input("start"))
        self.assertEqual((terminal["status"], terminal["error"]["code"]), ("cancelled", "deadline"))
        state = (await within(session.view()))["loop"]
        self.assertEqual(state["status"], "blocked")
        self.assertEqual(state["reason"], "authorization-unavailable")
        self.assertEqual(advances, 1)
        self.assertEqual((await within(receipt.wait()))["code"], "deadline")

    async def test_generation_access_includes_model_for_create_read_and_execute(self):
        accesses = []

        async def authorize(access):
            accesses.append(access)
            return True

        channel = define_generation_channel(
            name="generate", version="1",
            generate={"model": MODEL, "instructions": "Generate.", "sampling": {"maxOutputTokens": 128}},
            parse_input=lambda value: value, render_input=lambda value: value["prompt"],
            read_output=lambda text, _value: {"text": text},
        )
        server = await self.open_server(channels=[channel], authorize=authorize)
        session = await self.create(server, "generate")
        await within(session.view())
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="q", content={"prompt": "hello"}))
        await within(receipt.wait())

        required = {"create", "read", "execute"}
        observed = {
            action: [access.get("model") for access in accesses if access["action"] == action]
            for action in required
        }
        self.assertTrue(observed["create"] and all(value == MODEL for value in observed["create"]), observed)
        self.assertTrue(observed["execute"] and all(value == MODEL for value in observed["execute"]), observed)
        self.assertTrue(observed["read"] and None in observed["read"] and MODEL in observed["read"], observed)

    async def test_concurrent_workflow_requests_claim_only_one_active_call(self):
        model_auth_calls = 0
        both_model_checks = asyncio.Event()
        release_model_checks = asyncio.Event()
        outcomes = []
        advanced = asyncio.Event()

        async def authorize(access):
            nonlocal model_auth_calls
            if access["action"] == "execute" and access.get("model") == MODEL:
                model_auth_calls += 1
                if model_auth_calls == 2:
                    both_model_checks.set()
                await release_model_checks.wait()
            return True

        async def advance(_checkpoint, context):
            results = await asyncio.gather(
                context.request("a", "writer", "first"),
                context.request("b", "writer", "second"),
                return_exceptions=True,
            )
            outcomes.extend(results)
            advanced.set()

        workflow = define_workflow_channel(
            name="workflow", version="1", configurations={"writer": ROLE}, parse_input=lambda value: value,
            initial=lambda _value: {},
            advance=advance, read_output=lambda text, _input: {"text": text},
        )
        server = await self.open_server(channels=[workflow], authorize=authorize)
        session = await self.create(server, "workflow")
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="run", content={"prompt": "work"}))
        await within(both_model_checks.wait())
        release_model_checks.set()
        await within(advanced.wait())

        working = [value for value in outcomes if isinstance(value, dict) and value.get("status") == "working"]
        conflicts = [value for value in outcomes if isinstance(value, ServiceError) and value.code == "workflow-active-call"]
        records = server._sessions[("workflow", session.session_id)].records
        created = [key for key in records if key.startswith("request:w:")]
        self.assertEqual((len(working), len(conflicts), len(created)), (1, 1, 1), outcomes)

    async def test_expired_loop_input_finishes_once_and_restores_future_schedule(self):
        started = asyncio.Event()
        calls = [0]

        async def advance(_checkpoint, context):
            await context.request("first", "writer", "fixed material")

        loop = define_loop_channel(
            name="ticker", version="1", interval_ms=60_000, limits={"timeoutMs": 250},
            configurations={"writer": ROLE}, initial=lambda value: value, advance=advance,
            read_output=lambda text, _value: {"text": text},
        )
        server = await self.open_server(
            channels=[loop], authorize=lambda _access: True,
            protocol=StallingProtocol(started, calls),
        )
        session = await self.create(server, "ticker")
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="start", content="fixed input"))
        await within(started.wait())
        deadline = server._sessions[("ticker", session.session_id)].input("start")["deadlineAt"]
        await within(server.close())
        await within(asyncio.sleep(max(0, (deadline - time.time_ns() // 1_000_000) / 1000) + 0.02))

        recovered = await self.open_server(channels=[loop], authorize=lambda _access: True)
        await within(recovered.recover())
        handle = await within(recovered.open_session(channel="ticker", session_id=session.session_id, principal=OWNER))
        terminal = await within(handle.find_input("start"))
        state = (await within(handle.view()))["loop"]
        self.assertEqual((terminal["status"], terminal["error"]["code"]), ("cancelled", "deadline"))
        self.assertEqual(state["status"], "waiting")
        self.assertGreater(state["nextAt"], time.time_ns() // 1_000_000)
        self.assertEqual(calls[0], 1)

    async def test_expired_interactive_turn_recovers_ready_for_next_input(self):
        started = asyncio.Event()
        calls = [0]
        channel = define_interactive_channel(name="chat", version="1", limits={"timeoutMs": 250},
                                             conversation=ROLE)
        server = await self.open_server(
            channels=[channel], authorize=lambda _access: True,
            protocol=StallingProtocol(started, calls),
        )
        session = await self.create(server, "chat")
        await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="first", content="first question"))
        await within(started.wait())
        deadline = server._sessions[("chat", session.session_id)].input("first")["deadlineAt"]
        await within(server.close())
        await within(asyncio.sleep(max(0, (deadline - time.time_ns() // 1_000_000) / 1000) + 0.02))

        recovered = await self.open_server(channels=[channel], authorize=lambda _access: True)
        await within(recovered.recover())
        handle = await within(recovered.open_session(channel="chat", session_id=session.session_id, principal=OWNER))
        terminal = await within(handle.find_input("first"))
        self.assertEqual((terminal["status"], terminal["error"]["code"]), ("cancelled", "deadline"))

        next_receipt = await within(handle.submit(branch_id=handle._stored.records.get("current", {}).get("branchId"), request_id="next", content="next question"))
        self.assertEqual((await within(next_receipt.wait()))["status"], "completed")
        self.assertEqual(calls[0], 1)

    async def test_max_safe_loop_interval_rejects_first_input_without_persisting_schedule(self):
        loop = define_loop_channel(name="ticker", version="1", interval_ms=2**53 - 1, configurations={},
                                   initial=lambda value: value, advance=lambda *_args: None,
                                   read_output=lambda text, _value: {"text": text})
        server = await self.open_server(channels=[loop], authorize=lambda _access: True)
        session = await self.create(server, "ticker")

        with self.assertRaises(ServiceError) as error:
            await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="too-late", content="fixed"))
        self.assertEqual(error.exception.code, "loop-time-overflow")
        stored = server._sessions[("ticker", session.session_id)]
        self.assertEqual(stored.inputs(), [])
        self.assertNotIn("first", stored.records["loop"])

    async def test_empty_interactive_turn_id_is_rejected_without_cancelling_active_model(self):
        started, release, cancelled = asyncio.Event(), asyncio.Event(), asyncio.Event()
        calls = [0]

        class ReleasableProtocol:
            def stream(self, _request):
                async def result():
                    calls[0] += 1
                    started.set()
                    try:
                        await release.wait()
                    except asyncio.CancelledError:
                        cancelled.set()
                        raise
                    yield {"type": "result", "text": "completed", "stop": "stop"}
                return result()

        channel = define_interactive_channel(name="chat", version="1", conversation=ROLE)
        server = await self.open_server(channels=[channel], authorize=lambda _access: True,
                                        protocol=ReleasableProtocol())
        session = await self.create(server, "chat")
        receipt = await within(session.submit(branch_id=session._stored.records.get("current", {}).get("branchId"), request_id="q", content="question"))
        await within(started.wait())

        with self.assertRaises(ServiceError) as error:
            await within(session.cancel(branch_id=session._stored.records.get("current", {}).get("branchId"), turn_id=""))
        self.assertEqual(error.exception.code, "invalid-session-id")
        self.assertFalse(cancelled.is_set())
        self.assertEqual(calls[0], 1)
        release.set()
        self.assertEqual((await within(receipt.wait()))["status"], "completed")


if __name__ == "__main__":
    unittest.main()
