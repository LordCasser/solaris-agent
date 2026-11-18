"""S7 save/finish gates through the public workflow and loop hosts."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_loop_channel,
                           define_workflow_channel)
from solaris_agent.storage.journal import MAX_RECORD_BYTES
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, PROVIDER
from .test_parallel_investigations import CallbackClock, HeldProtocol, inline
from .test_workflow import END_SCHEMA, ScriptProtocol, text_result, tool_result


class WorkflowPhaseGateTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-phase-gate-")
        self.servers = []
        self.previous_clock = time_util.clock()
        self.clock = CallbackClock(self.previous_clock)
        time_util.use_clock(self.clock)

    async def asyncTearDown(self):
        self.clock.hook = None
        for server in self.servers:
            await server.close()
        time_util.use_clock(self.previous_clock)
        self.temp.cleanup()

    def create(self, advance, protocol, *, kind="workflow", authorize=None,
               read_output=None, limits=None):
        define = (define_workflow_channel if kind == "workflow"
                  else define_loop_channel)
        options = {"interval_ms": 3600000} if kind == "loop" else {}
        channel = define(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance, read_output=read_output, limits=limits,
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, **options)
        server = create_agent_server(
            data_dir=Path(self.temp.name) / str(len(self.servers)),
            channels=[channel], providers=[PROVIDER],
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        self.servers.append(server)
        return server.create_session(channel="flow", session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    def unchanged(self, session):
        return (session._journal.path.read_bytes(), session._journal.snapshot(),
                json.loads(json.dumps(session._workflow)),
                json.loads(json.dumps(session._inputs)),
                json.loads(json.dumps(session._loop)))

    def reject(self, session, ctx, operation, code="invalid-workflow-call", *,
               value=None):
        before = self.unchanged(session)
        changed = ctx._changed
        with self.assertRaises(ServiceError) as raised:
            operation({"phase": "too early"} if value is None else value)
        self.assertEqual(raised.exception.code, code)
        self.assertEqual(self.unchanged(session), before)
        self.assertEqual(ctx._changed, changed)

    async def test_two_pending_then_one_pending_reject_both_methods(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = HeldProtocol()
                authorizations = []
                outputs = []

                def authorize(access):
                    authorizations.append(access)
                    return True

                def read_output(output, _state):
                    outputs.append(output)
                    return output

                async def advance(_state, ctx):
                    first = asyncio.create_task(ctx.investigate("K2", "probe", "K2"))
                    second = asyncio.create_task(ctx.investigate("K4", "probe", "K4"))
                    try:
                        await asyncio.wait_for(asyncio.gather(
                            *(event.wait() for event in protocol.entered.values())), 1)
                        for _pending in (2, 1):
                            before_access = len(authorizations)
                            self.reject(session, ctx, ctx.save)
                            self.reject(session, ctx, ctx.finish)
                            self.assertEqual(len(authorizations), before_access)
                            self.assertEqual(outputs, [])
                            if _pending == 2:
                                protocol.release["K4"].set()
                                self.assertEqual(await second, {"answer": "K4"})
                        protocol.release["K2"].set()
                        self.assertEqual(await first, {"answer": "K2"})
                        ctx.save({"phase": "ready"})
                        ctx.finish({"answer": "ready"})
                    finally:
                        for gate in protocol.release.values():
                            gate.set()
                        await asyncio.gather(first, second, return_exceptions=True)

                session = self.create(advance, protocol, kind=kind,
                                      authorize=authorize, read_output=read_output)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "completed", "output": {"answer": "ready"}})
                self.assertEqual(session._workflow["saved"], {
                    "1": {"phase": "ready"}})
                self.assertEqual(outputs, [{"answer": "ready"}])
                if kind == "workflow":
                    points = [value for key, value in session._journal.records.items()
                              if key.startswith("point:")]
                    self.assertEqual(sum(point["kind"] == "workflow-checkpoint"
                                         for point in points), 1)
                else:
                    batches = [json.loads(line)["changes"] for line in
                               session._journal.path.read_text().splitlines()]
                    completed = next(batch for batch in batches if any(
                        change["id"] == "input:r1"
                        and change["value"]["status"] == "completed"
                        for change in batch))
                    self.assertTrue(any(change["id"] == "loop" for change in completed))

    async def test_callbacks_start_real_investigation_before_final_gate(self):
        for kind in ("workflow", "loop"):
            for boundary, method in (("authorize", "save"),
                                     ("authorize", "finish"),
                                     ("clone", "save"), ("clone", "finish"),
                                     ("read_output", "finish"),
                                     ("completed_at", "finish"),
                                     ("schedule", "finish")):
                if boundary == "schedule" and kind != "loop":
                    continue
                with self.subTest(kind=kind, boundary=boundary, method=method):
                    protocol = HeldProtocol()
                    context = None
                    pending = []
                    armed = False
                    execute_accesses = []

                    def start():
                        coroutine = context.investigate("K2", "probe", "K2")
                        waiting = coroutine.send(None)
                        pending.append(coroutine)
                        self.assertFalse(waiting.done())
                        self.assertTrue(protocol.entered["K2"].is_set())
                        self.assertEqual(context._active_investigations, {"K2"})

                    def authorize(access):
                        nonlocal armed
                        if access["action"] == "execute":
                            execute_accesses.append(access)
                            if armed and boundary == "authorize":
                                armed = False
                                start()
                        return True

                    def read_output(output, _state):
                        if armed:
                            if boundary == "read_output":
                                start()
                            elif boundary == "completed_at":
                                self.clock.hook = start
                            elif boundary == "schedule":
                                self.clock.hook = lambda: setattr(self.clock, "hook", start)
                        return output

                    class ReenterDict(dict):
                        def items(value):
                            if armed:
                                start()
                            return super().items()

                    async def advance(_state, ctx):
                        nonlocal context, armed
                        context = ctx
                        armed = True
                        value = (ReenterDict(phase="race") if boundary == "clone"
                                 else {"phase": "race"})
                        operation = getattr(ctx, method)
                        before = dict(session._workflow["saved"])
                        try:
                            with self.assertRaises(ServiceError) as raised:
                                operation(value)
                            self.assertEqual(raised.exception.code, "invalid-workflow-call")
                            self.assertFalse(ctx._changed)
                            self.assertEqual(session._workflow["saved"], before)
                            self.assertEqual(session._inputs["r1"]["status"], "accepted")
                            self.assertEqual(len(pending), 1)
                            # One phase authority plus the actually started model
                            # round; final qualification must not ask a third time.
                            self.assertEqual(len(execute_accesses), 2)
                            self.assertEqual(len(protocol.requests), 1)
                            if kind == "loop":
                                self.assertEqual(session._loop["active"], "r1")
                        finally:
                            armed = False
                            self.clock.hook = None
                            protocol.release["K2"].set()
                            for coroutine in pending:
                                self.assertEqual(inline(coroutine), {"answer": "K2"})
                        ctx.save({"phase": "ready"})
                        ctx.finish({"answer": "ready"})

                    session = self.create(advance, protocol, kind=kind,
                                          authorize=authorize, read_output=read_output)
                    submission = await session.submit(request_id="r1", content="input")
                    self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                        "status": "completed", "output": {"answer": "ready"}})
                    self.assertEqual(session._workflow["saved"], {"1": {"phase": "ready"}})

    async def test_save_clone_reentry_completed_sibling_uses_latest_checkpoint(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                context = None
                returned = []

                class ReenterDict(dict):
                    def items(value):
                        returned.append(inline(context.investigate("K4", "probe", "K4")))
                        return super().items()

                async def advance(_state, ctx):
                    nonlocal context
                    context = ctx
                    ctx.save(ReenterDict(phase="ready"))
                    self.assertEqual(ctx._active_investigations, set())
                    ctx.finish(await ctx.investigate("K4", "probe", "cached"))

                protocol = ScriptProtocol([tool_result(("end", '{"answer":"K4"}'))])
                session = self.create(advance, protocol, kind=kind)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "completed", "output": {"answer": "K4"}})
                self.assertEqual(returned, [{"answer": "K4"}])
                self.assertEqual(protocol.calls, 1)
                self.assertEqual(session._workflow["investigations"]["K4"]["status"],
                                 "completed")

    async def test_final_save_clock_completes_sibling_before_latest_revision(self):
        from .test_loop import FakeClock
        self.clock.base = FakeClock()
        context = None
        armed = False
        returned = []

        def authorize(access):
            nonlocal armed
            if armed and access["action"] == "execute":
                armed = False
                self.clock.hook = lambda: returned.append(
                    inline(context.investigate("K4", "probe", "K4")))
            return True

        async def advance(_state, ctx):
            nonlocal context, armed
            context = ctx
            armed = True
            ctx.save({"phase": "ready"})
            ctx.finish(await ctx.investigate("K4", "probe", "cached"))

        protocol = ScriptProtocol([tool_result(("end", '{"answer":"K4"}'))])
        session = self.create(advance, protocol, kind="loop", authorize=authorize,
                              limits={"timeoutMs": 60000})
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
            "status": "completed", "output": {"answer": "K4"}})
        self.assertEqual(returned, [{"answer": "K4"}])
        self.assertEqual(protocol.calls, 1)
        workflow = session._journal.records["workflow"]
        self.assertEqual(workflow["saved"], {"1": {"phase": "ready"}})
        self.assertEqual(workflow["investigations"]["K4"]["candidate"],
                         {"answer": "K4"})

    async def test_final_qualification_clock_reentry_is_checked_after_clock(self):
        from .test_loop import FakeClock
        self.clock.base = FakeClock()
        protocol = HeldProtocol()
        context = None
        pending = []
        armed = False

        def start():
            coroutine = context.investigate("K2", "probe", "K2")
            waiting = coroutine.send(None)
            pending.append(coroutine)
            self.assertFalse(waiting.done())

        def authorize(access):
            nonlocal armed
            if armed and access["action"] == "execute":
                armed = False
                self.clock.hook = start
            return True

        async def advance(_state, ctx):
            nonlocal context, armed
            context = ctx
            armed = True
            with self.assertRaises(ServiceError) as raised:
                ctx.save({"phase": "too early"})
            self.assertEqual(raised.exception.code, "invalid-workflow-call")
            self.assertFalse(ctx._changed)
            self.assertTrue(protocol.entered["K2"].is_set())
            self.assertEqual(session._workflow["saved"], {})
            protocol.release["K2"].set()
            self.assertEqual(inline(pending.pop()), {"answer": "K2"})
            ctx.finish({"answer": "ready"})

        session = self.create(advance, protocol, kind="loop", authorize=authorize,
                              limits={"timeoutMs": 60000})
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
            "status": "completed", "output": {"answer": "ready"}})

    async def test_deadline_crossed_during_authority_or_output_never_commits(self):
        from .test_loop import FakeClock
        for method in ("save", "finish"):
            with self.subTest(method=method):
                base = FakeClock()
                self.clock.base = base
                armed = False

                def expire():
                    base.at("2026-01-01T10:00:02+00:00")

                def authorize(access):
                    if armed and method == "save" and access["action"] == "execute":
                        expire()
                    return True

                def read_output(output, _state):
                    if armed:
                        expire()
                    return output

                def advance(_state, ctx):
                    nonlocal armed
                    armed = True
                    try:
                        self.reject(session, ctx, getattr(ctx, method), "deadline")
                    finally:
                        armed = False
                    # Keep the original deadline failure on the real driver path.
                    getattr(ctx, method)({"phase": "still late"})

                session = self.create(
                    advance, ScriptProtocol([]), kind="loop", authorize=authorize,
                    read_output=read_output, limits={"timeoutMs": 1000})
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "failed", "code": "deadline"})
                self.assertEqual(session._workflow["saved"], {})

    async def test_public_close_and_cancel_win_over_late_stage_attempts(self):
        for kind in ("workflow", "loop"):
            for stop in ("close", "cancel"):
                with self.subTest(kind=kind, stop=stop):
                    entered = asyncio.Event()
                    contexts = []
                    checked = []

                    async def advance(_state, ctx):
                        contexts.append(ctx)
                        entered.set()
                        try:
                            await asyncio.Event().wait()
                        except asyncio.CancelledError:
                            self.reject(session, ctx, ctx.save)
                            self.reject(session, ctx, ctx.finish)
                            checked.append(True)
                            raise

                    session = self.create(advance, ScriptProtocol([]), kind=kind)
                    submission = await session.submit(request_id="r1", content="input")
                    await asyncio.wait_for(entered.wait(), 1)
                    if stop == "close":
                        await asyncio.wait_for(session.close(), 2)
                        self.assertEqual(session._journal.records["input:r1"]["status"],
                                         "accepted")
                    else:
                        self.assertEqual(await asyncio.wait_for(session.cancel(), 2),
                                         {"status": "cancelled"})
                        self.assertEqual(await submission.wait(), {"status": "cancelled"})
                    self.assertEqual(checked, [True])
                    self.assertEqual(session._workflow["saved"], {})
                    self.assertFalse(contexts[0]._changed)

    async def test_terminal_clock_public_cancel_prevents_changed_and_success(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                armed = False
                cancellation = []
                contexts = []
                checked = []

                def begin_cancel():
                    coroutine = session.cancel()
                    try:
                        coroutine.send(None)
                    except StopIteration:
                        coroutine.close()
                    else:
                        cancellation.append(coroutine)

                def read_output(output, _state):
                    if armed:
                        self.clock.hook = begin_cancel
                    return output

                def advance(_state, ctx):
                    nonlocal armed
                    contexts.append(ctx)
                    armed = True
                    with self.assertRaises(ServiceError) as raised:
                        ctx.finish({"answer": "too late"})
                    self.assertEqual(raised.exception.code, "invalid-workflow-call")
                    self.assertFalse(ctx._changed)
                    self.assertEqual(session._inputs["r1"]["status"], "cancelled")
                    checked.append(True)
                    raise asyncio.CancelledError

                session = self.create(advance, ScriptProtocol([]), kind=kind,
                                      read_output=read_output)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2),
                                 {"status": "cancelled"})
                await submission._join(1)
                for coroutine in cancellation:
                    coroutine.close()
                self.assertEqual(checked, [True])
                self.assertFalse(contexts[0]._changed)
                records = [change["value"] for line in
                           session._journal.path.read_text().splitlines()
                           for change in json.loads(line)["changes"]
                           if change["id"] == "input:r1"]
                self.assertFalse(any(record["status"] == "completed" for record in records))

    async def test_real_journal_rejections_do_not_set_changed_or_apply(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                checked = []

                def advance(_state, ctx):
                    for operation in (ctx.save, ctx.finish):
                        self.reject(session, ctx, operation, "record-too-large",
                                    value={"padding": "x" * MAX_RECORD_BYTES})
                        checked.append(True)
                    ctx.finish({"answer": "small"})

                session = self.create(advance, ScriptProtocol([]), kind=kind)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "completed", "output": {"answer": "small"}})
                self.assertEqual(checked, [True, True])
                self.assertEqual(session._workflow["saved"], {})

    async def test_pending_direct_request_still_allows_save(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = HeldProtocol()

                async def advance(_state, ctx):
                    request = asyncio.create_task(ctx.request("direct", "probe", "K2"))
                    try:
                        await asyncio.wait_for(protocol.entered["K2"].wait(), 1)
                        self.assertEqual(ctx._active_investigations, set())
                        # 在途直接请求落在自己的集合里,save/finish 的门不看它。
                        self.assertEqual(ctx._active_requests, {"direct"})
                        ctx.save({"phase": "direct request remains allowed"})
                    finally:
                        protocol.release["K2"].set()
                    await request
                    self.assertEqual(ctx._active_requests, set())
                    ctx.finish({"answer": "ready"})

                # Direct requests consume ordinary text completions.
                async def direct_stream(key, number):
                    protocol.entered[key].set()
                    await protocol.release[key].wait()
                    yield text_result("direct answer")
                protocol._stream = direct_stream
                session = self.create(advance, protocol, kind=kind)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "completed", "output": {"answer": "ready"}})
                self.assertEqual(session._workflow["saved"], {
                    "1": {"phase": "direct request remains allowed"}})
