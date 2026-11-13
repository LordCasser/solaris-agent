"""S7 invocation revocation and bounded host/investigation cleanup."""

import asyncio
import json
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server, define_tool,
                           define_loop_channel, define_workflow_channel)
from solaris_agent.session import session as session_module

from .fakes import PRINCIPAL, PROVIDER
from .test_parallel_investigations import CallbackClock, HeldProtocol, inline
from .test_workflow import END_SCHEMA, ScriptProtocol, text_result, tool_result


class ControlledProtocol(HeldProtocol):
    """Counted lanes with observable, optionally swallowed cancellation."""

    def __init__(self, count=2, *, with_tools=False):
        super().__init__(with_tools)
        self.entered = {f"K{index}": asyncio.Event() for index in range(1, count + 1)}
        self.release = {key: asyncio.Event() for key in self.entered}
        self.cancelled = {key: asyncio.Event() for key in self.entered}
        self.swallow = set()
        self.errors = {}

    async def _stream(self, key, number):
        self.entered[key].set()
        while not self.release[key].is_set():
            try:
                await self.release[key].wait()
            except asyncio.CancelledError:
                self.cancelled[key].set()
                if key not in self.swallow:
                    raise
        if key in self.errors:
            raise self.errors[key]
        if self.with_tools and number == 1:
            yield tool_result(("fetch", json.dumps({"q": key})))
        else:
            yield tool_result(("end", json.dumps({"answer": key})))


class WorkflowInvocationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-invocation-")
        self.servers = []
        self.tasks = []
        self.gates = []
        self.bound = mock.patch.object(session_module, "STOP_WAIT_SECONDS", .02)
        self.bound.start()
        from solaris_agent.util import time as time_util
        self.time_util = time_util
        self.previous_clock = time_util.clock()
        self.clock = CallbackClock(self.previous_clock)
        time_util.use_clock(self.clock)

    async def asyncTearDown(self):
        self.clock.hook = None
        for gate in self.gates:
            gate.set()
        for server in self.servers:
            await server.close()
        if self.tasks:
            await asyncio.wait(self.tasks, timeout=1)
            for task in self.tasks:
                if not task.done():
                    task.cancel()
        self.bound.stop()
        self.time_util.use_clock(self.previous_clock)
        self.temp.cleanup()

    def create(self, advance, protocol, *, kind="workflow", tools=(),
               authorize=None, limits=None, delegation=None):
        define = define_workflow_channel if kind == "workflow" else define_loop_channel
        options = {"interval_ms": 3600000} if kind == "loop" else {}
        channel = define(
            name="flow", version="1", initial=lambda _content: {}, advance=advance,
            execute={"configurations": {"probe": {
                "model": "prov/text", "instructions": "Probe.",
                "tools": [tool.name for tool in tools], "end": END_SCHEMA}}},
            limits=limits, delegation=delegation, **options)
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(len(self.servers)),
            channels=[channel], providers=[PROVIDER],
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=list(tools))
        self.servers.append(server)
        return server.create_session(channel="flow", session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    async def test_saved_phase_return_with_detached_investigation_fails(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = HeldProtocol()
                self.gates.extend(protocol.release.values())
                phases = []
                contexts = []

                async def advance(state, ctx):
                    phases.append(dict(state["saved"]))
                    contexts.append(ctx)
                    if not state["saved"]:
                        ctx.save("before detached work")
                        task = asyncio.create_task(ctx.investigate("K2", "probe", "K2"))
                        self.tasks.append(task)
                        await protocol.entered["K2"].wait()
                    else:
                        ctx.finish("must not advance")

                session = self.create(advance, protocol, kind=kind)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 1), {
                    "status": "failed", "code": "invalid-workflow-call"})
                self.assertEqual(phases, [{}])
                await submission._join(1)
                self.assertTrue(contexts[0]._closed)
                self.assertTrue(self.tasks[-1].done())
                self.assertEqual(session._workflow["saved"], {
                    "1": "before detached work"})

    async def test_host_swallowing_cancel_cannot_hold_close_or_publish_late(self):
        entered = asyncio.Event()
        cancelled = asyncio.Event()
        release = asyncio.Event()
        finished = asyncio.Event()
        self.gates.append(release)
        errors = []
        contexts = []

        async def advance(_state, ctx):
            contexts.append(ctx)
            entered.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
            try:
                ctx.finish("late")
            except ServiceError as error:
                errors.append(error.code)
            finished.set()

        session = self.create(advance, HeldProtocol())
        submission = await session.submit(request_id="r1", content="input")
        await asyncio.wait_for(entered.wait(), 1)
        await asyncio.wait_for(session.close(), 1)
        self.assertTrue(contexts[0]._closed)
        self.assertTrue(cancelled.is_set())
        self.assertTrue(await submission._join(1))
        self.assertTrue(submission._task.done())
        before = session._journal.path.read_bytes()
        release.set()
        await asyncio.wait_for(finished.wait(), 1)
        self.assertEqual(errors, ["invalid-workflow-call"])
        self.assertEqual(session._journal.path.read_bytes(), before)
        self.assertEqual(session._journal.records["input:r1"]["status"], "accepted")

    async def test_two_and_four_investigations_still_overlap_and_reverse_complete(self):
        for kind in ("workflow", "loop"):
            for count in (2, 4):
                with self.subTest(kind=kind, count=count):
                    protocol = ControlledProtocol(count)
                    self.gates.extend(protocol.release.values())
                    completed = {key: asyncio.Event() for key in protocol.entered}
                    contexts = []

                    async def advance(_state, ctx):
                        contexts.append(ctx)
                        async def one(key):
                            answer = await ctx.investigate(key, "probe", key)
                            completed[key].set()
                            return answer
                        ctx.finish(await asyncio.gather(
                            *(one(key) for key in protocol.entered)))

                    session = self.create(advance, protocol, kind=kind)
                    submission = await session.submit(request_id="r1", content="input")
                    await asyncio.wait_for(asyncio.gather(
                        *(event.wait() for event in protocol.entered.values())), 1)
                    self.assertEqual(len(protocol.requests), count)
                    for key in reversed(protocol.entered):
                        protocol.release[key].set()
                        await asyncio.wait_for(completed[key].wait(), 1)
                        entry = session._workflow["investigations"][key]
                        self.assertEqual(entry["candidate"], {"answer": key})
                    self.assertEqual(await asyncio.wait_for(submission.wait(), 1), {
                        "status": "completed", "output": [
                            {"answer": key} for key in protocol.entered]})
                    self.assertTrue(await submission._join(1))
                    self.assertTrue(contexts[0]._closed)
                    self.assertEqual(len(session._workflow["investigations"]), count)
                    owners = [value["owner"] for key, value in session._journal.records.items()
                              if key.startswith("request:")]
                    self.assertEqual(len({owner["turnId"] for owner in owners}), count)

    async def test_failure_and_unknown_revoke_held_sibling_before_late_result(self):
        for failure in ("model", "unknown"):
            with self.subTest(failure=failure):
                protocol = ControlledProtocol()
                protocol.swallow.add("K2")
                self.gates.extend(protocol.release.values())
                if failure == "model":
                    protocol.errors["K1"] = ModelError("invalid-stream")
                contexts = []

                def authorize(access):
                    if (failure == "unknown" and access.get("tool", {}).get("name") == "end"
                            and access["tool"]["arguments"] == {"answer": "K1"}):
                        return None
                    return True

                async def advance(_state, ctx):
                    contexts.append(ctx)
                    waits = [asyncio.create_task(ctx.investigate(key, "probe", key))
                             for key in protocol.entered]
                    self.tasks.extend(waits)
                    await asyncio.gather(*waits)

                session = self.create(advance, protocol, authorize=authorize)
                submission = await session.submit(request_id="r1", content="input")
                await asyncio.wait_for(asyncio.gather(
                    *(event.wait() for event in protocol.entered.values())), 1)
                protocol.release["K1"].set()
                expected = ({"status": "failed", "code": "invalid-stream", "retryable": False}
                            if failure == "model" else {
                                "status": "blocked", "code": "authorization-unavailable"})
                self.assertEqual(await asyncio.wait_for(submission.wait(), 1), expected)
                await asyncio.wait_for(protocol.cancelled["K2"].wait(), 1)
                self.assertTrue(contexts[0]._closed)
                self.assertTrue(await submission._join(1))
                before = session._journal.path.read_bytes()
                protocol.release["K2"].set()
                await asyncio.wait(self.tasks[-2:], timeout=1)
                self.assertTrue(all(task.done() for task in self.tasks[-2:]))
                self.assertEqual(session._journal.path.read_bytes(), before)
                self.assertEqual(len(protocol.requests), 2)
                self.assertNotIn("candidate", session._workflow["investigations"]["K2"])

    async def test_parked_host_deadline_and_cancel_have_finite_finally(self):
        for cause in ("deadline", "cancel"):
            with self.subTest(cause=cause):
                entered, cancelled, release, finished = [asyncio.Event() for _ in range(4)]
                self.gates.append(release)
                contexts = []

                async def advance(_state, ctx):
                    contexts.append(ctx)
                    entered.set()
                    try:
                        while not release.is_set():
                            try:
                                await release.wait()
                            except asyncio.CancelledError:
                                cancelled.set()
                    finally:
                        finished.set()

                from .test_parallel_tools import (DeadlineClock,
                                                   bind_deadline_clock)
                clock = DeadlineClock()
                previous_base = self.clock.base
                if cause == "deadline":
                    # advance 进入之后才推进。60s 期限，不靠 20ms 墙钟。
                    self.clock.base = clock
                try:
                    limits = ({"timeoutMs": 60_000}
                              if cause == "deadline" else None)
                    with (bind_deadline_clock(clock) if cause == "deadline"
                          else nullcontext()):
                        session = self.create(
                            advance, ControlledProtocol(), kind="loop",
                            limits=limits)
                        submission = await session.submit(
                            request_id="r1", content="input")
                        await asyncio.wait_for(entered.wait(), 10)
                        if cause == "cancel":
                            self.assertEqual(
                                await asyncio.wait_for(session.cancel(), 10),
                                {"status": "cancelled"})
                        else:
                            clock.advance(120_000)
                            self.assertEqual(
                                await asyncio.wait_for(submission.wait(), 10),
                                {"status": "failed", "code": "deadline"})
                        await asyncio.wait_for(cancelled.wait(), 10)
                finally:
                    self.clock.base = previous_base
                self.assertTrue(contexts[0]._closed)
                self.assertTrue(await submission._join(1))
                release.set()
                await asyncio.wait_for(finished.wait(), 1)

    async def test_late_tool_return_has_no_new_evidence_candidate_or_dispatch(self):
        entered, cancelled, release = [asyncio.Event() for _ in range(3)]
        self.gates.append(release)
        contexts = []

        async def fetch(_context):
            entered.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
            return {"large": "x" * 12000}

        tool = define_tool(name="fetch", description="Fetch.",
                           parameters={"type": "object"}, execute=fetch)

        async def advance(_state, ctx):
            contexts.append(ctx)
            ctx.save("ready")
            task = asyncio.create_task(ctx.investigate("K1", "probe", "K1"))
            self.tasks.append(task)
            await entered.wait()

        protocol = ScriptProtocol([tool_result(("fetch", "{}"))])
        session = self.create(advance, protocol, tools=[tool])
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1), {
            "status": "failed", "code": "invalid-workflow-call"})
        await asyncio.wait_for(cancelled.wait(), 1)
        self.assertTrue(await submission._join(1))
        before = session._journal.path.read_bytes()
        release.set()
        await asyncio.wait(self.tasks, timeout=1)
        self.assertTrue(self.tasks[-1].done())
        self.assertEqual(session._journal.path.read_bytes(), before)
        self.assertEqual(protocol.calls, 1)
        directory = session._journal.path.with_suffix(".artifacts")
        self.assertFalse(directory.exists())
        self.assertTrue(all("evidence" not in call for call in session._calls.values()))
        self.assertTrue(all(call["status"] != "running" for call in session._calls.values()))

    @staticmethod
    def callback_cancel(session):
        """Execute the public stop commit before its asynchronous join."""
        cancellation = session.cancel()
        try:
            cancellation.send(None)
        except StopIteration:
            pass
        finally:
            cancellation.close()

    async def test_execute_callback_revokes_before_returned_coroutine_runs(self):
        for width in (1, 2):
            with self.subTest(width=width):
                external = []

                def execute(_context):
                    self.callback_cancel(session)
                    async def external_wait():
                        external.append(True)
                        return {"value": "too late"}
                    return external_wait()

                tool = define_tool(name="fetch", description="Fetch.",
                                   parameters={"type": "object"}, execute=execute)
                async def advance(_state, ctx):
                    ctx.finish(await ctx.investigate("K1", "probe", "K1"))

                protocol = ScriptProtocol([tool_result(("fetch", "{}"))])
                session = self.create(advance, protocol, tools=[tool],
                                      limits={"maxConcurrentTools": width})
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                                 {"status": "cancelled"})
                self.assertTrue(await submission._join(1))
                self.assertEqual(external, [])
                self.assertTrue(all("evidence" not in call
                                    for call in session._calls.values()))

    async def test_projection_reentrant_cancel_writes_no_late_artifact(self):
        callbacks = []

        def project(value):
            callbacks.append(value)
            self.callback_cancel(session)
            return "x" * 20000

        tool = define_tool(name="fetch", description="Fetch.",
                           parameters={"type": "object"},
                           execute=lambda _ctx: {"value": "small"}, to_model=project)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "K1"))

        protocol = ScriptProtocol([tool_result(("fetch", "{}"))])
        session = self.create(advance, protocol, tools=[tool])
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                         {"status": "cancelled"})
        self.assertTrue(await submission._join(1))
        self.assertEqual(callbacks, [{"value": "small"}])
        self.assertEqual(protocol.calls, 1)
        self.assertFalse(session._journal.path.with_suffix(".artifacts").exists())
        self.assertTrue(all("evidence" not in call for call in session._calls.values()))
        self.assertTrue(all(call["status"] != "running" for call in session._calls.values()))
        self.assertNotIn("candidate", session._workflow["investigations"]["K1"])

    async def test_parse_and_credential_callback_cancellation_prevents_dispatch(self):
        for callback in ("parse", "credential"):
            with self.subTest(callback=callback):
                executed = []

                def parse(value):
                    self.callback_cancel(session)
                    return value

                tool = define_tool(name="fetch", description="Fetch.",
                                   parameters={"type": "object"},
                                   parse=parse if callback == "parse" else None,
                                   execute=lambda _ctx: executed.append(True))

                async def advance(_state, ctx):
                    ctx.finish(await ctx.investigate("K1", "probe", "K1"))

                protocol = ScriptProtocol([tool_result(("fetch", "{}"))])
                session = self.create(advance, protocol, tools=[tool])
                if callback == "credential":
                    def credential(_principal, _ref):
                        self.callback_cancel(session)
                        return "secret"
                    session.resolve_credential = credential
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                                 {"status": "cancelled"})
                self.assertTrue(await submission._join(1))
                self.assertEqual(executed, [])
                self.assertEqual(protocol.calls, 1 if callback == "parse" else 0)
                self.assertFalse(session._journal.path.with_suffix(".artifacts").exists())

    async def test_candidate_clock_public_close_revokes_before_end_append(self):
        contexts = []
        close_started = []

        def close():
            coroutine = session.close()
            try:
                coroutine.send(None)
            except StopIteration:
                pass
            finally:
                coroutine.close()
            close_started.append(True)

        def authorize(access):
            if access.get("tool", {}).get("name") == "end":
                self.clock.hook = close
            return True

        async def advance(_state, ctx):
            contexts.append(ctx)
            ctx.finish(await ctx.investigate("K1", "probe", "K1"))

        protocol = ScriptProtocol([tool_result(("end", '{"answer":"late"}'))])
        session = self.create(advance, protocol, authorize=authorize)
        submission = await session.submit(request_id="r1", content="input")
        self.assertTrue(await submission._join(1))
        self.assertEqual(close_started, [True])
        self.assertTrue(contexts[0]._closed)
        self.assertEqual(session._inputs["r1"]["status"], "accepted")
        self.assertNotIn("candidate", session._workflow["investigations"]["K1"])
        self.assertTrue(all(call["status"] != "succeeded"
                            for call in session._calls.values()))

    async def test_loop_dispatch_clock_close_never_calls_protocol_stream(self):
        from solaris_agent.core.model import attempt as attempt_module
        from .test_loop import FakeClock
        self.clock.base = FakeClock()
        closing = []
        close_started = []

        def begin_close():
            coroutine = session.close()
            try:
                coroutine.send(None)
            except StopIteration:
                coroutine.close()
            else:
                closing.append(coroutine)
            close_started.append(True)

        original_seconds = attempt_module.seconds_until
        def dispatch_seconds(deadline):
            self.clock.hook = begin_close
            return original_seconds(deadline)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "K1"))

        protocol = ScriptProtocol([tool_result(("end", '{"answer":"too late"}'))])
        session = self.create(advance, protocol, kind="loop",
                              limits={"timeoutMs": 60000})
        with mock.patch.object(attempt_module, "seconds_until", dispatch_seconds):
            submission = await session.submit(request_id="r1", content="input")
            self.assertTrue(await submission._join(1))
        for coroutine in closing:
            inline(coroutine)
        self.assertEqual(close_started, [True])
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(session._journal.records["input:r1"]["status"], "accepted")
        attempts = [value for key, value in session._journal.records.items()
                    if key.startswith("attempt:")]
        self.assertEqual(len(attempts), 1)
        self.assertEqual(attempts[0]["error"]["code"], "stop-unknown")

    async def test_child_creation_real_journal_rejection_leaves_no_carrier(self):
        from solaris_agent.core.conversation.delegation import child
        from solaris_agent.storage.journal import MAX_RECORD_BYTES
        from .test_delegation import create_call
        delegation = {"maxGeneration": 2, "maxChildren": 4,
                      "targets": {"probe": {
                          "model": "prov/text", "end": END_SCHEMA,
                          "instructions": "x" * MAX_RECORD_BYTES}}}
        child_tasks = []
        create_task = asyncio.create_task

        def record_task(coroutine, *args, **kwargs):
            if getattr(coroutine, "cr_code", None) is child.drive.__code__:
                child_tasks.append(coroutine)
            return create_task(coroutine, *args, **kwargs)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "K1"))

        protocol = ScriptProtocol([create_call("child")])
        session = self.create(advance, protocol, delegation=delegation)
        with mock.patch.object(child.asyncio, "create_task", record_task):
            submission = await session.submit(request_id="r1", content="input")
            self.assertEqual(await asyncio.wait_for(submission.wait(), 1), {
                "status": "failed", "code": "record-too-large"})
            self.assertTrue(await submission._join(1))
        self.assertEqual(session._children, {})
        self.assertEqual(child_tasks, [])
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(session._inputs["r1"]["status"], "failed")
        self.assertFalse(any(key.startswith("conversation:child:")
                             for key in session._journal.records))
        self.assertEqual(len(session._turns), 1)
        [call] = [value for value in session._calls.values()
                  if value["name"] == "conversation_create"]
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("not-executed", "record-too-large"))
        [receipt] = [value for key, value in session._journal.records.items()
                     if key.startswith("message:") and value.get("role") == "tool"
                     and value.get("callRef") == call["callRef"]]
        self.assertTrue(receipt["isError"])
        self.assertTrue(all(len(line) <= MAX_RECORD_BYTES for line in
                            session._journal.path.read_bytes().splitlines(keepends=True)))

    async def test_child_creation_receipt_clock_cancel_leaves_no_carrier(self):
        from solaris_agent.core.conversation.delegation import child, receipts
        from .test_delegation import DELEGATION, create_call
        from .test_loop import FakeClock
        self.clock.base = FakeClock()
        child_tasks = []
        create_task = asyncio.create_task
        succeed = receipts.succeed
        cancelled = []

        def record_task(coroutine, *args, **kwargs):
            if getattr(coroutine, "cr_code", None) is child.drive.__code__:
                child_tasks.append(coroutine)
            return create_task(coroutine, *args, **kwargs)

        def cancel():
            cancelled.append(True)
            self.callback_cancel(session)

        def stage_receipt(carrier, record, call, *args, **kwargs):
            if call["name"] == "conversation_create":
                # create has returned; use the real receipt qualifier's clock.
                self.clock.hook = cancel
            return succeed(carrier, record, call, *args, **kwargs)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "K1"))

        protocol = ScriptProtocol([create_call("child")])
        session = self.create(advance, protocol, kind="loop", delegation=DELEGATION,
                              limits={"timeoutMs": 60000})
        with (mock.patch.object(child.asyncio, "create_task", record_task),
              mock.patch.object(receipts, "succeed", stage_receipt)):
            submission = await session.submit(request_id="r1", content="input")
            self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                             {"status": "cancelled"})
            self.assertTrue(await submission._join(1))
        self.assertEqual(cancelled, [True])
        self.assertEqual(session._children, {})
        self.assertEqual(child_tasks, [])
        self.assertEqual(protocol.calls, 1)
        self.assertFalse(any(key.startswith("conversation:child:")
                             for key in session._journal.records))
        self.assertEqual(len(session._turns), 1)
        [call] = [value for value in session._calls.values()
                  if value["name"] == "conversation_create"]
        self.assertEqual((call["status"], call["error"]["code"]),
                         ("not-executed", "cancelled"))
        [receipt] = [value for key, value in session._journal.records.items()
                     if key.startswith("message:") and value.get("role") == "tool"
                     and value.get("callRef") == call["callRef"]]
        self.assertTrue(receipt["isError"])

    async def test_child_creation_adopts_full_opening_before_one_driver_starts(self):
        from solaris_agent.core.conversation.delegation import child
        from .test_delegation import DELEGATION, Lane, create_call
        parent = Lane([create_call("child"), create_call("child"),
                       tool_result(("end", '{"answer":"parent"}'))])
        child_lane = Lane([tool_result(("end", '{"answer":"child"}'))])
        child_tasks = []
        create_task = asyncio.create_task

        class Protocol:
            def stream(_self, request):
                if "Probe deeply." in request["payload"]["messages"][0]["content"]:
                    return child_lane.stream(request)
                return parent.stream(request)

        def record_task(coroutine, *args, **kwargs):
            if getattr(coroutine, "cr_code", None) is child.drive.__code__:
                run = coroutine.cr_frame.f_locals["carrier"]
                adopted = session._children[run.key]
                self.assertIs(run._carrier, adopted)
                self.assertEqual(adopted.conversation, session._journal.records[run.key])
                self.assertEqual(session._turns[run.turn_id],
                                 session._journal.records["turn:" + run.turn_id])
                self.assertEqual(len(adopted._messages), 2)
                self.assertEqual([message["role"] for message in adopted._messages],
                                 ["system", "user"])
                [call] = [value for value in session._calls.values()
                          if value["name"] == "conversation_create"]
                self.assertEqual(call["status"], "succeeded")
                self.assertTrue(any(message.get("role") == "tool"
                                    and message.get("callRef") == call["callRef"]
                                    for carrier in session._investigations.values()
                                    for message in carrier._messages))
                child_tasks.append(coroutine)
            return create_task(coroutine, *args, **kwargs)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "K1"))

        session = self.create(advance, Protocol(), delegation=DELEGATION)
        with mock.patch.object(child.asyncio, "create_task", record_task):
            submission = await session.submit(request_id="r1", content="input")
            self.assertEqual(await asyncio.wait_for(submission.wait(), 1), {
                "status": "completed", "output": {"answer": "parent"}})
            self.assertTrue(await submission._join(1))
        self.assertEqual(len(session._children), 1)
        self.assertEqual(len(child_tasks), 1)
        self.assertEqual(child_lane.streams, 1)
        [adopted] = session._children.values()
        self.assertTrue(adopted.task.done())
        self.assertEqual(adopted.conversation["candidate"], {"answer": "child"})
        calls = [value for value in session._calls.values()
                 if value["name"] == "conversation_create"]
        self.assertEqual(len(calls), 2)
        self.assertTrue(all(call["status"] == "succeeded" for call in calls))
        self.assertEqual(len({call["evidence"]["value"]["conversationId"]
                              for call in calls}), 1)

    async def test_child_create_clock_revocation_does_not_register_a_child(self):
        from .test_delegation import DELEGATION, create_call

        def authorize(access):
            if access.get("tool", {}).get("name") == "conversation_create":
                self.clock.hook = lambda: self.callback_cancel(session)
            return True

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "K1"))

        protocol = ScriptProtocol([create_call("child")])
        session = self.create(advance, protocol, delegation=DELEGATION,
                              authorize=authorize)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                         {"status": "cancelled"})
        self.assertTrue(await submission._join(1))
        self.assertEqual(session._children, {})
        self.assertEqual(protocol.calls, 1)
        self.assertFalse(any(key.startswith("conversation:child:")
                             for key in session._journal.records))
        self.assertTrue(all(call["status"] != "running"
                            for call in session._calls.values()))

    async def test_late_delegated_ask_cannot_publish_evidence(self):
        from .test_delegation import DELEGATION, Lane, create_call, message_call
        entered, cancelled, release = [asyncio.Event() for _ in range(3)]
        self.gates.append(release)
        parent = Lane([create_call("child"), message_call("ask", "question")])

        class AskProtocol:
            def __init__(self):
                self.requests = []
            def stream(_self, request):
                _self.requests.append(request)
                if not request["payload"].get("tools"):
                    return _self.ask()
                if "Probe deeply." in request["payload"]["messages"][0]["content"]:
                    return _self.child()
                return parent.stream(request)
            async def child(_self):
                yield tool_result(("end", '{"answer":"child"}'))
            async def ask(_self):
                entered.set()
                while not release.is_set():
                    try:
                        await release.wait()
                    except asyncio.CancelledError:
                        cancelled.set()
                yield text_result("x" * 20000)

        async def advance(_state, ctx):
            ctx.save("before ask")
            task = asyncio.create_task(ctx.investigate("K1", "probe", "K1"))
            self.tasks.append(task)
            await entered.wait()

        protocol = AskProtocol()
        session = self.create(advance, protocol, delegation=DELEGATION)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1), {
            "status": "failed", "code": "invalid-workflow-call"})
        await asyncio.wait_for(cancelled.wait(), 1)
        self.assertTrue(await submission._join(1))
        before = session._journal.path.read_bytes()
        requests = len(protocol.requests)
        release.set()
        await asyncio.wait(self.tasks, timeout=1)
        self.assertTrue(self.tasks[-1].done())
        self.assertEqual(session._journal.path.read_bytes(), before)
        self.assertEqual(len(protocol.requests), requests)
        calls = [call for call in session._calls.values()
                 if call["name"] == "conversation_message"]
        self.assertEqual(len(calls), 1)
        self.assertNotEqual(calls[0]["status"], "running")
        self.assertNotIn("evidence", calls[0])
        self.assertFalse(session._journal.path.with_suffix(".artifacts").exists())

    async def test_unknown_reclaims_held_child_and_cold_open_is_read_only(self):
        from .test_delegation import DELEGATION, Lane, create_call
        entered, cancelled, release = [asyncio.Event() for _ in range(3)]
        self.gates.append(release)
        parent = Lane([create_call("child"),
                       (entered, tool_result(("end", '{"answer":"parent"}')))])
        contexts = []

        class ChildProtocol:
            def __init__(self):
                self.requests = []
            def stream(_self, request):
                _self.requests.append(request)
                if "Probe deeply." in request["payload"]["messages"][0]["content"]:
                    return _self.child()
                return parent.stream(request)
            async def child(_self):
                entered.set()
                while not release.is_set():
                    try:
                        await release.wait()
                    except asyncio.CancelledError:
                        cancelled.set()
                yield text_result("late child plain text")

        def authorize(access):
            if (access.get("tool", {}).get("name") == "end"
                    and access["tool"]["arguments"] == {"answer": "parent"}):
                return None
            return True

        async def advance(_state, ctx):
            contexts.append(ctx)
            ctx.finish(await ctx.investigate("K1", "probe", "K1"))

        protocol = ChildProtocol()
        session = self.create(advance, protocol, delegation=DELEGATION,
                              authorize=authorize)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1), {
            "status": "blocked", "code": "authorization-unavailable"})
        await asyncio.wait_for(cancelled.wait(), 1)
        self.assertTrue(contexts[0]._closed)
        self.assertTrue(await submission._join(1))
        before = session._journal.path.read_bytes()
        child_tasks = [child.task for child in session._children.values()]
        self.assertEqual(len(child_tasks), 1)
        release.set()
        await asyncio.wait(child_tasks, timeout=1)
        self.assertTrue(child_tasks[0].done())
        self.assertEqual(session._journal.path.read_bytes(), before)
        self.assertEqual(session._inputs["r1"]["status"], "blocked")
        self.assertTrue(all(child.conversation["status"] == "working"
                            for child in session._children.values()))
        await self.servers[-1].close()
        cold_protocol = ScriptProtocol([])
        server = create_agent_server(
            data_dir=session._journal.path.parent.parent, channels=[session.channel],
            providers=[PROVIDER], authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret", protocol=cold_protocol)
        self.servers.append(server)
        cold = server.create_session(channel="flow", session_id=session.session_id,
                                     principal=PRINCIPAL)
        self.assertEqual(cold_protocol.calls, 0)
        self.assertEqual(cold._journal.path.read_bytes(), before)
        self.assertEqual(cold.view()["status"], "blocked")

    async def test_cached_candidate_current_read_can_revoke_delivery(self):
        armed = False
        delivered = []

        def authorize(access):
            nonlocal armed
            if armed and access["action"] == "read":
                armed = False
                self.callback_cancel(session)
            return True

        async def advance(_state, ctx):
            nonlocal armed
            delivered.append(await ctx.investigate("K1", "probe", "K1"))
            armed = True
            delivered.append(await ctx.investigate("K1", "probe", "cached"))
            ctx.finish("late")

        protocol = ScriptProtocol([tool_result(("end", '{"answer":"first"}'))])
        session = self.create(advance, protocol, authorize=authorize)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                         {"status": "cancelled"})
        self.assertTrue(await submission._join(1))
        self.assertEqual(delivered, [{"answer": "first"}])
        self.assertEqual(protocol.calls, 1)

    async def test_a_closed_investigation_asks_no_source_question(self):
        """A late end on a closed investigation reaches no source check.

        The entry is the shape a send leaves behind — accepted while the
        investigation turn was open, with the sources it froze — and the
        investigation is already closed, so the candidate is refused. The
        refusal must not reach the host with a read of those sources first:
        stop/closure decisions win before any new callback.
        """
        from solaris_agent.core.conversation.delegation import message
        from solaris_agent.core.execution.workflow import investigation

        checks = []

        def authorize(access):
            if (access.get("action") == "read" and access.get("sources")
                    and "tool" not in access):
                checks.append(list(access["sources"]))
            return True

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("K1", "probe", "K1"))

        protocol = ScriptProtocol([tool_result(("end", '{"answer":"first"}'))])
        session = self.create(advance, protocol, authorize=authorize)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                         {"status": "completed", "output": {"answer": "first"}})
        carrier = session._investigations["conversation:investigation:K1"]
        session._inbox["late-message"] = {
            "messageId": "late-message", "senderConversationId": "sender",
            "targetKey": carrier.record_key, "targetTurn": carrier.turn_id,
            "content": "relay", "delivery": "pending", "sources": ["doc:a"]}
        before = list(checks)
        gate = []
        original = message.completion_pending

        def spy(*args):
            gate.append(args[2])
            return original(*args)

        with mock.patch.object(message, "completion_pending", side_effect=spy):
            committed = investigation.commit_candidate(
                session, carrier, {"answer": "LATE"}, [])
        self.assertFalse(committed)
        # 已闭合的调查不因迟到 end 再问宿主来源,entry 也不被这个拒绝改写
        self.assertEqual(gate, [])
        self.assertEqual(checks, before)
        self.assertEqual(session._inbox["late-message"]["delivery"], "pending")

    async def test_host_exception_revokes_before_failure_clock_callback(self):
        contexts = []
        codes = []

        def callback():
            try:
                inline(contexts[0].investigate("K1", "probe", "late"))
            except ServiceError as error:
                codes.append(error.code)

        def advance(_state, ctx):
            contexts.append(ctx)
            self.clock.hook = callback
            raise ValueError("host failure")

        protocol = ScriptProtocol([])
        session = self.create(advance, protocol)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1), {
            "status": "failed", "code": "internal-error"})
        self.assertEqual(codes, ["invalid-workflow-call"])
        self.assertTrue(contexts[0]._closed)
        self.assertEqual(protocol.calls, 0)

    async def test_caught_local_deadline_revocation_still_settles_parent(self):
        from .test_loop import FakeClock
        self.clock.base = FakeClock()
        protocol = ControlledProtocol()
        self.gates.extend(protocol.release.values())
        parked = asyncio.Event()

        async def stream(key, _number):
            protocol.entered[key].set()
            await protocol.release[key].wait()
            yield text_result("late direct text")
        protocol._stream = stream

        async def advance(_state, ctx):
            try:
                await ctx.request("direct", "probe", "K1")
            except ServiceError as error:
                self.assertEqual(error.code, "deadline")
                parked.set()
                await asyncio.Event().wait()

        session = self.create(advance, protocol, kind="loop",
                              limits={"timeoutMs": 60000})
        submission = await session.submit(request_id="r1", content="input")
        await asyncio.wait_for(protocol.entered["K1"].wait(), 1)
        self.clock.base.at("2026-01-01T10:02:00+00:00")
        protocol.release["K1"].set()
        await asyncio.wait_for(parked.wait(), 1)
        self.assertEqual(await asyncio.wait_for(submission.wait(), .2), {
            "status": "failed", "code": "deadline"})
        self.assertTrue(await submission._join(1))

    async def test_detached_direct_request_cannot_overwrite_next_phase(self):
        protocol = ControlledProtocol()
        protocol.swallow.add("K1")
        self.gates.extend(protocol.release.values())
        phase_two = asyncio.Event()
        finish = asyncio.Event()
        self.gates.append(finish)
        contexts = []

        # The direct request returns text, even after swallowing cancellation.
        async def direct_stream(key, _number):
            protocol.entered[key].set()
            while not protocol.release[key].is_set():
                try:
                    await protocol.release[key].wait()
                except asyncio.CancelledError:
                    protocol.cancelled[key].set()
            yield text_result("late text")
        protocol._stream = direct_stream

        async def advance(state, ctx):
            contexts.append(ctx)
            if not state["saved"]:
                task = asyncio.create_task(ctx.request("old", "probe", "K1"))
                self.tasks.append(task)
                await protocol.entered["K1"].wait()
                ctx.save("phase one")
            else:
                phase_two.set()
                await finish.wait()
                ctx.finish("done")

        session = self.create(advance, protocol)
        submission = await session.submit(request_id="r1", content="input")
        await asyncio.wait_for(phase_two.wait(), 1)
        self.assertTrue(contexts[0]._closed)
        self.assertFalse(contexts[1]._closed)
        self.assertTrue(protocol.cancelled["K1"].is_set())
        before = session._journal.path.read_bytes()
        protocol.release["K1"].set()
        await asyncio.wait(self.tasks, timeout=1)
        self.assertTrue(self.tasks[-1].done())
        self.assertEqual(session._journal.path.read_bytes(), before)
        self.assertEqual(session._workflow["requests"], {})
        self.assertEqual(session._workflow["saved"], {"1": "phase one"})
        for operation in (contexts[0].save, contexts[0].finish):
            with self.assertRaises(ServiceError) as raised:
                operation("old handle")
            self.assertEqual(raised.exception.code, "invalid-workflow-call")
        finish.set()
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1), {
            "status": "completed", "output": "done"})
