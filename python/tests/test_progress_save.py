"""Explicit save commits business progress with its prospective checkpoint."""

import asyncio
import copy
import unittest

from solaris_agent import ServiceError
from solaris_agent.storage.journal import MAX_RECORD_BYTES
from solaris_agent.util import time as time_util

from . import test_progress_initial as initial_helpers
from .test_parallel_investigations import CallbackClock, HeldProtocol, inline
from .test_workflow import ScriptProtocol, text_result, tool_result


class ProgressSaveTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = initial_helpers.ProgressInitialTests.asyncSetUp
    asyncTearDown = initial_helpers.ProgressInitialTests.asyncTearDown
    channel = initial_helpers.ProgressInitialTests.channel
    create = initial_helpers.ProgressInitialTests.create
    batches = initial_helpers.ProgressInitialTests.batches

    def unchanged(self, session):
        return (session._journal.seq, session._journal.path.read_bytes(),
                copy.deepcopy(session._workflow))

    async def test_each_save_projects_prospective_saved_with_original_caches_and_candidates(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                seen, outputs, checked = [], [], []
                session = None

                def progress(value):
                    self.assertNotIn("progress", value)
                    seen.append(copy.deepcopy(value))
                    if value["saved"]:
                        self.assertEqual(value["requests"]["direct"]["text"], "cached")
                        self.assertEqual(value["investigations"]["scan"]["candidate"],
                                         {"answer": "candidate"})
                    result = {"round": value.get("round"),
                              "saved": copy.deepcopy(value["saved"])}
                    outputs.append(result)
                    value["state"]["input"] = "callback mutation"
                    value["saved"]["injected"] = "callback mutation"
                    return result

                async def advance(value, ctx):
                    self.assertNotIn("progress", value)
                    self.assertEqual(value["state"], {"input": "input"})
                    if not value["saved"]:
                        await ctx.request("direct", "probe", "material")
                        await ctx.investigate("scan", "probe", "material")
                        self.assertEqual(len(seen), 1)
                    phase = len(value["saved"]) + 1
                    ctx.save({"phase": phase})
                    self.assertEqual(session._workflow["saved"], {
                        str(index): {"phase": index} for index in range(1, phase + 1)})
                    self.assertEqual(session._workflow["progress"]["saved"],
                                     session._workflow["saved"])
                    outputs[-1]["saved"]["host mutation"] = True
                    self.assertNotIn("host mutation", session._workflow["progress"]["saved"])
                    checked.append(phase)
                    if phase == 2:
                        ctx.finish("done")

                session = self.create(self.channel(kind, advance, progress=progress),
                                      protocol=ScriptProtocol([
                                          text_result("cached"),
                                          tool_result(("end", '{"answer":"candidate"}'))]))
                submission = await session.submit(request_id="first", content="input")
                self.assertEqual(await submission.wait(), {"status": "completed", "output": "done"})
                self.assertEqual(checked, [1, 2])
                self.assertEqual([len(value["saved"]) for value in seen], [0, 1, 2])
                saves = [(seq, value) for seq, value in session._journal.versions("workflow")
                         if value["saved"]]
                self.assertEqual(len(saves), 2)
                for seq, value in saves:
                    self.assertEqual(value["progress"]["saved"], value["saved"])
                    batch = next(batch for batch in self.batches(session)
                                 if batch["seq"] == seq)
                    saved = next(change["value"] for change in batch["changes"]
                                 if change["id"] == "workflow")
                    logical_direct = value["requests"]["direct"]
                    self.assertEqual(logical_direct["text"], "cached")
                    self.assertTrue(logical_direct["responseRef"])
                    physical_direct = saved["requests"]["direct"]
                    self.assertEqual(physical_direct["status"], logical_direct["status"])
                    self.assertEqual(physical_direct["responseRef"],
                                     logical_direct["responseRef"])
                    self.assertNotIn("text", physical_direct)
                    expected_physical = copy.deepcopy(value)
                    del expected_physical["requests"]["direct"]["text"]
                    self.assertEqual(saved, expected_physical)
                expected = {"phase": "completed", "details": {
                    "round": 1 if kind == "loop" else None,
                    "saved": {"1": {"phase": 1}, "2": {"phase": 2}}}}
                self.assertEqual(session.find_input("first")["progress"], expected)
                self.assertEqual(session.list_inputs()["items"][0]["progress"], expected)

    async def test_falsey_saved_projections_replace_initial_by_key(self):
        for kind in ("workflow", "loop"):
            for details in (None, False, 0):
                with self.subTest(kind=kind, details=details):
                    calls = []

                    def progress(value):
                        calls.append(value)
                        return details if value["saved"] else "initial"

                    def advance(_value, ctx):
                        ctx.save("saved")
                        ctx.finish("done")

                    session = self.create(self.channel(kind, advance, progress=progress))
                    submission = await session.submit(request_id="first", content="input")
                    await submission.wait()
                    public = session.find_input("first")["progress"]
                    self.assertIn("details", public)
                    self.assertIs(type(public["details"]), type(details))
                    self.assertEqual(public["details"], details)
                    self.assertEqual(len(calls), 2)

    async def test_nested_save_keeps_inner_batch_and_rejects_outer_without_retry(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                context, session = None, None
                calls, committed, checked = [], [], []

                def progress(value):
                    calls.append(copy.deepcopy(value["saved"]))
                    if value["saved"] == {"1": "outer"}:
                        context.save("inner")
                        committed.append(self.unchanged(session))
                    return value["saved"]

                def advance(_value, ctx):
                    nonlocal context
                    context = ctx
                    with self.assertRaises(ServiceError) as raised:
                        ctx.save("outer")
                    self.assertEqual(raised.exception.code, "invalid-workflow-call")
                    self.assertEqual(self.unchanged(session), committed[0])
                    self.assertTrue(ctx._changed)  # Only the inner real save changed it.
                    checked.append(True)
                    ctx.finish("done")

                session = self.create(self.channel(kind, advance, progress=progress))
                submission = await session.submit(request_id="first", content="input")
                await submission.wait()
                self.assertEqual(checked, [True])
                self.assertEqual(calls, [{}, {"1": "outer"}, {"1": "inner"}])
                self.assertEqual(session._workflow["saved"], {"1": "inner"})
                self.assertEqual(session.find_input("first")["progress"]["details"],
                                 {"1": "inner"})
                self.assertEqual(len(session._journal.versions("workflow")), 2)

    async def test_callback_or_result_clone_or_final_clock_checkpoint_change_refuses_stale_save(self):
        for boundary, operation in (("callback", "request"), ("callback", "candidate"),
                                    ("result-clone", "request"), ("final-clock", "request")):
            with self.subTest(boundary=boundary, operation=operation):
                context, session = None, None
                committed, calls, checked = [], [], []
                clock = CallbackClock(self.clock)
                time_util.use_clock(clock)

                def revise_checkpoint():
                    if operation == "request":
                        self.assertEqual(inline(context.request("direct", "probe", "material")),
                                         "cached")
                    else:
                        self.assertEqual(inline(context.investigate("scan", "probe", "material")),
                                         {"answer": "candidate"})
                    committed.append(self.unchanged(session))

                class Result(dict):
                    def items(self):
                        revise_checkpoint()
                        return super().items()

                def progress(value):
                    calls.append(value)
                    if not value["saved"]:
                        return "initial"
                    if boundary == "callback":
                        revise_checkpoint()
                    elif boundary == "final-clock":
                        clock.hook = revise_checkpoint
                    else:
                        return Result(stage="outer")
                    return "outer"

                def advance(_value, ctx):
                    nonlocal context
                    context = ctx
                    with self.assertRaises(ServiceError) as raised:
                        ctx.save("outer")
                    self.assertEqual(raised.exception.code, "invalid-workflow-call")
                    self.assertEqual(self.unchanged(session), committed[0])
                    self.assertFalse(ctx._changed)
                    self.assertEqual(session._workflow["saved"], {})
                    self.assertEqual(session._workflow["progress"], "initial")
                    checked.append(True)
                    ctx.finish("done")

                try:
                    event = (text_result("cached") if operation == "request" else
                             tool_result(("end", '{"answer":"candidate"}')))
                    kind = "loop" if boundary == "final-clock" else "workflow"
                    channel = self.channel(kind, advance, progress=progress)
                    if kind == "loop":
                        channel.limits["timeoutMs"] = 3600000
                    session = self.create(channel, protocol=ScriptProtocol([event]))
                    submission = await session.submit(request_id="first", content="input")
                    await submission.wait()
                    self.assertEqual(checked, [True])
                    self.assertEqual(len(calls), 2)
                finally:
                    clock.hook = None
                    time_util.use_clock(self.clock)

    async def test_unrelated_request_attempt_commits_do_not_invalidate_checkpoint_basis(self):
        context, session = None, None
        pending, checked = [], []

        def progress(value):
            if value["saved"]:
                coroutine = context.request("direct", "probe", "K2")
                waiting = coroutine.send(None)
                self.assertFalse(waiting.done())
                pending.append(coroutine)
            return value["saved"]

        async def advance(_value, ctx):
            nonlocal context
            context = ctx
            before = session._journal.seq
            ctx.save("saved")
            self.assertGreater(session._journal.seq, before + 1)
            self.assertEqual(session._workflow["saved"], {"1": "saved"})
            self.assertTrue(ctx._changed)
            protocol.release["K2"].set()
            self.assertEqual(inline(pending.pop()), "cached")
            checked.append(True)
            ctx.finish("done")

        # Use a held text stream for the direct request rather than an end call.
        class TextProtocol(HeldProtocol):
            async def _stream(self, key, number):
                self.entered[key].set()
                await self.release[key].wait()
                yield text_result("cached")

        protocol = TextProtocol()
        session = self.create(self.channel("workflow", advance, progress=progress),
                              protocol=protocol)
        submission = await session.submit(request_id="first", content="input")
        await submission.wait()
        self.assertEqual(checked, [True])

    async def test_callback_finish_cancel_close_or_inflight_investigation_prevents_outer_save(self):
        for action in ("finish", "cancel", "close", "investigation"):
            with self.subTest(action=action):
                context, session = None, None
                pending, committed, checked = [], [], []
                protocol = HeldProtocol()

                def progress(value):
                    if not value["saved"]:
                        return "initial"
                    if action == "finish":
                        context.finish("inner completion")
                    elif action in ("cancel", "close"):
                        coroutine = session.cancel() if action == "cancel" else session.close()
                        try:
                            coroutine.send(None)
                        except StopIteration:
                            pass
                        else:
                            pending.append(coroutine)
                    else:
                        coroutine = context.investigate("K2", "probe", "K2")
                        waiting = coroutine.send(None)
                        self.assertFalse(waiting.done())
                        pending.append(coroutine)
                    committed.append(self.unchanged(session))
                    return "outer"

                def advance(_value, ctx):
                    nonlocal context
                    context = ctx
                    try:
                        with self.assertRaises(ServiceError) as raised:
                            ctx.save("outer")
                        self.assertEqual(raised.exception.code, "invalid-workflow-call")
                        self.assertEqual(self.unchanged(session), committed[0])
                        self.assertEqual(session._workflow["saved"], {})
                        self.assertEqual(session._workflow["progress"], "initial")
                        self.assertEqual(ctx._changed, action == "finish")
                        checked.append(True)
                    finally:
                        for coroutine in pending:
                            coroutine.close()
                    if action == "investigation":
                        ctx.finish("done")

                session = self.create(self.channel("workflow", advance, progress=progress),
                                      protocol=protocol)
                submission = await session.submit(request_id="first", content="input")
                await submission._join(1)
                self.assertEqual(checked, [True])
                self.assertEqual(session._workflow["saved"], {})
                self.assertEqual(session._workflow["progress"], "initial")
                if action == "finish":
                    self.assertEqual(await submission.wait(), {
                        "status": "completed", "output": "inner completion"})
                elif action == "cancel":
                    self.assertEqual((await submission.wait())["status"], "cancelled")

    async def test_progress_crossing_original_loop_deadline_cannot_commit(self):
        checked = []
        session = None

        def progress(value):
            if value["saved"]:
                self.clock.at("2026-01-01T10:00:02+00:00")
            return "stale"

        def advance(_value, ctx):
            before = self.unchanged(session)
            with self.assertRaises(ServiceError) as raised:
                ctx.save("outer")
            self.assertEqual(raised.exception.code, "deadline")
            self.assertEqual(self.unchanged(session), before)
            self.assertFalse(ctx._changed)
            checked.append(True)
            raise ServiceError("deadline")

        channel = self.channel("loop", advance, progress=progress)
        channel.limits["timeoutMs"] = 1000
        session = self.create(channel)
        submission = await session.submit(request_id="first", content="input")
        self.assertEqual(await submission.wait(), {"status": "failed", "code": "deadline"})
        self.assertEqual(checked, [True])
        self.assertEqual(session._workflow["saved"], {})

    async def test_saved_loop_details_remain_original_in_find_and_fixed_list(self):
        calls = []

        def progress(value):
            calls.append((value["round"], len(value["saved"])))
            return {"round": value["round"], "count": len(value["saved"])}

        def advance(value, ctx):
            ctx.save({"round": value["round"]})
            ctx.finish(value["round"])

        session = self.create(self.channel("loop", advance, progress=progress))
        first = await session.submit(request_id="first", content="input")
        await first.wait()
        old_page = session.list_inputs()
        self.clock.at("2026-01-01T11:00:00+00:00")
        self.clock.fire_due()
        second_id = next(key for key in session._submissions if key != "first")
        await session._submissions[second_id].wait()
        self.assertEqual(calls, [(1, 0), (1, 1), (2, 0), (2, 1)])
        self.assertEqual(session.find_input("first")["progress"], {
            "phase": "completed", "details": {"round": 1, "count": 1}})
        details = [value["progress"]["details"] for value in session.list_inputs()["items"]]
        self.assertEqual(details, [{"round": 1, "count": 1}, {"round": 2, "count": 1}])
        self.assertEqual(old_page["items"][0]["progress"]["details"], {"round": 1, "count": 1})

    async def test_continuation_and_cold_recovery_inherit_saved_details_until_new_legal_save(self):
        calls, contexts = [], []
        entered = asyncio.Event()

        def progress(value):
            calls.append(copy.deepcopy(value["saved"]))
            return {"count": len(value["saved"])}

        def advance(value, ctx):
            if not value["saved"]:
                ctx.save("first")
            ctx.finish("done")

        channel = self.channel("workflow", advance, progress=progress)
        session = self.create(channel)
        original = await session.submit(request_id="first", content="input")
        await original.wait()
        point = next(value for value in session.safe_points()["items"]
                     if value["kind"] == "workflow-checkpoint")
        branch = session.rewind(operation_id="fork", point_id=point["pointId"],
                                expected_head=dict(session._journal.records["current"]))["branch"]

        async def park(value, ctx):
            self.assertNotIn("progress", value)
            contexts.append(ctx)
            entered.set()
            await asyncio.Event().wait()

        session.channel.advance = park
        continued = await session.continue_workflow(request_id="continued",
                                                    branch_id=branch["branchId"])
        await asyncio.wait_for(entered.wait(), 1)
        self.assertEqual(session.find_input("continued")["progress"]["details"], {"count": 1})
        self.assertEqual(calls, [{}, {"1": "first"}])
        await self.servers[-1].close()

        def trap(*_args):
            self.fail("cold open/read/recovery preparation must not rerun projection")

        def resume(value, ctx):
            self.assertIn("scope", value)
            self.assertNotIn("progress", value)
            ctx.save("resumed")
            ctx.finish("recovered")

        restored = self.create(self.channel("workflow", resume, initial=trap, progress=trap),
                               session_id=session.session_id)
        self.assertEqual(restored.find_input("continued")["progress"], {
            "phase": "blocked", "details": {"count": 1}})
        self.assertEqual(restored.list_inputs()["items"][-1]["progress"]["details"], {"count": 1})
        self.assertTrue(restored.recover())  # Only schedules advance; no callback here.
        self.assertEqual(calls, [{}, {"1": "first"}])
        restored.channel.progress = progress
        result = await restored._submissions["continued"].wait()
        self.assertEqual(result, {"status": "completed", "output": "recovered"})
        self.assertEqual(restored.find_input("continued")["progress"], {
            "phase": "completed", "details": {"count": 2}})
        self.assertEqual(calls, [{}, {"1": "first"}, {"1": "first", "2": "resumed"}])
        with self.assertRaises(ServiceError) as raised:
            contexts[0].save("old invocation")
        self.assertEqual(raised.exception.code, "invalid-workflow-call")

    async def test_invalid_projection_and_real_journal_rejection_leave_no_half_revision(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                mode = ["initial"]
                session = None
                coroutines, checked = [], []
                future = asyncio.get_running_loop().create_future()
                original = ServiceError("forbidden", 403)

                async def never_run():
                    self.fail("progress awaitable must not execute")

                def progress(value):
                    if not value["saved"]:
                        return "initial"
                    if mode[0] == "object":
                        return object()
                    if mode[0] == "exception":
                        raise ValueError("bad projection")
                    if mode[0] == "service-error":
                        raise original
                    if mode[0] == "coroutine":
                        coroutine = never_run()
                        coroutines.append(coroutine)
                        return coroutine
                    if mode[0] == "future":
                        return future
                    if mode[0] == "large":
                        return "x" * MAX_RECORD_BYTES
                    return {"saved": value["saved"]}

                def advance(_value, ctx):
                    for bad in ("object", "exception", "service-error", "coroutine",
                                "future", "large"):
                        mode[0] = bad
                        before = self.unchanged(session)
                        with self.assertRaises(ServiceError) as raised:
                            ctx.save("rejected")
                        if bad == "service-error":
                            self.assertIs(raised.exception, original)
                        else:
                            self.assertEqual((raised.exception.code, raised.exception.status),
                                             ("record-too-large", 413) if bad == "large"
                                             else ("invalid-progress", 400))
                        self.assertEqual(self.unchanged(session), before)
                        self.assertFalse(ctx._changed)
                        self.assertFalse(future.done())
                        checked.append(bad)
                    mode[0] = "small"
                    ctx.save("small")
                    self.assertTrue(ctx._changed)
                    ctx.finish("done")

                session = self.create(self.channel(kind, advance, progress=progress))
                submission = await session.submit(request_id="first", content="input")
                self.assertEqual((await submission.wait())["status"], "completed")
                self.assertEqual(len(checked), 6)
                self.assertEqual(session._workflow["saved"], {"1": "small"})
                self.assertEqual(session._workflow["progress"], {"saved": {"1": "small"}})
                for coroutine in coroutines:
                    self.assertIsNone(coroutine.cr_frame)
