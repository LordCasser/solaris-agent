"""Initial business progress is part of the original workflow admission batch."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_loop_channel, define_workflow_channel)
from solaris_agent.session import loop as loop_session
from solaris_agent.storage.journal import MAX_RECORD_BYTES
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, PROVIDER
from .test_loop import FakeClock, HOUR_MS
from .test_workflow import END_SCHEMA, ScriptProtocol, text_result, tool_result


class ProgressInitialTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-progress-initial-")
        self.data_dir = Path(self.temp.name)
        self.servers = []
        self.clock = FakeClock()
        self.previous_clock = time_util.clock()
        time_util.use_clock(self.clock)

    async def asyncTearDown(self):
        for server in reversed(self.servers):
            await server.close()
        time_util.use_clock(self.previous_clock)
        self.temp.cleanup()

    def channel(self, kind, advance, *, progress=None, initial=None):
        arguments = {
            "name": "flow", "version": "1",
            "execute": {"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA},
            }},
            "initial": initial or (lambda content: {"input": content}),
            "advance": advance, "progress": progress,
        }
        if kind == "loop":
            return define_loop_channel(interval_ms=HOUR_MS, **arguments)
        return define_workflow_channel(**arguments)

    def create(self, channel, *, protocol=None, session_id=None):
        session_id = session_id or str(uuid4())
        server = create_agent_server(
            data_dir=self.data_dir / session_id, channels=[channel], providers=[PROVIDER],
            protocol=protocol or ScriptProtocol([]),
            authorize=lambda _: True,
            resolve_credential=lambda _principal, _ref: "secret")
        self.servers.append(server)
        return server.create_session(channel=channel.name,
                                     session_id=session_id,
                                     principal=PRINCIPAL)

    def batches(self, session):
        return [json.loads(line) for line in
                session._journal.path.read_text().splitlines()]

    def unchanged(self, session):
        return (session._journal.seq, session._journal.path.read_bytes(),
                dict(session._inputs), dict(session._submissions),
                session._workflow, session._loop, session._active)

    async def test_projection_is_same_batch_isolated_and_private_to_callbacks(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                parsed = {"nested": ["original"]}
                projected = {"stage": ["initial"]}
                inputs, advances = [], []

                def progress(value):
                    inputs.append(value)
                    self.assertEqual(value["state"], parsed)
                    self.assertEqual(value["saved"], {})
                    self.assertEqual(value["requests"], {})
                    self.assertEqual(value["investigations"], {})
                    self.assertNotIn("progress", value)
                    if kind == "loop":
                        self.assertEqual(value["round"], 1)
                        self.assertEqual(value["schedule"], {
                            "source": "external",
                            "scheduledAt": "2026-01-01T10:00:00+00:00"})
                    else:
                        self.assertNotIn("round", value)
                        self.assertNotIn("schedule", value)
                    value["state"]["nested"].append("callback mutation")
                    return projected

                def advance(value, ctx):
                    advances.append(value)
                    self.assertNotIn("progress", value)
                    self.assertEqual(value["state"], {"nested": ["original"]})
                    ctx.finish({"done": True})

                session = self.create(self.channel(
                    kind, advance, progress=progress, initial=lambda _: parsed))
                submitted = await session.submit(request_id="first", content="input")
                accepted_seq = session._journal.seq
                admission = self.batches(session)[-1]
                changes = {change["id"]: change["value"]
                           for change in admission["changes"]}
                self.assertIn("input:first", changes)
                self.assertEqual(changes["workflow"]["progress"], projected)
                self.assertEqual(changes["workflow"]["state"], parsed)
                self.assertEqual(session._journal.versions("workflow")[0][0],
                                 accepted_seq)
                self.assertEqual(session._journal.versions("input:first")[0][0],
                                 accepted_seq)
                parsed["nested"].append("initial result mutation")
                projected["stage"].append("result mutation")
                self.assertEqual(session._workflow["progress"], {"stage": ["initial"]})
                self.assertEqual((await submitted.wait())["status"], "completed")
                self.assertEqual(len(inputs), 1)
                self.assertEqual(len(advances), 1)
                view = session.find_input("first")
                self.assertEqual(view["progress"], {
                    "phase": "completed", "details": {"stage": ["initial"]}})
                view["progress"]["details"]["stage"].append("reader mutation")
                self.assertEqual(session.find_input("first")["progress"]["details"],
                                 {"stage": ["initial"]})

    async def test_null_false_zero_and_undeclared_progress(self):
        for kind in ("workflow", "loop"):
            for declared, value in ((False, None), (True, None),
                                    (True, False), (True, 0)):
                with self.subTest(kind=kind, declared=declared, value=value):
                    called = []

                    def progress(checkpoint):
                        called.append(checkpoint)
                        return value

                    session = self.create(self.channel(
                        kind, lambda _value, ctx: ctx.finish("done"),
                        progress=progress if declared else None))
                    submitted = await session.submit(request_id="first", content="input")
                    self.assertEqual("progress" in session._workflow, declared)
                    await submitted.wait()
                    public = session.find_input("first")["progress"]
                    self.assertEqual("details" in public, declared)
                    self.assertEqual(len(called), int(declared))
                    if declared:
                        self.assertIs(type(public["details"]), type(value))
                        self.assertEqual(public["details"], value)

    async def test_invalid_progress_rejects_without_adoption_or_advancing(self):
        for kind in ("workflow", "loop"):
            for bad in ("object", "nan", "exception", "coroutine", "future",
                        "service-error"):
                with self.subTest(kind=kind, bad=bad):
                    advances, coroutines = [], []
                    future = asyncio.get_running_loop().create_future()
                    original_error = ServiceError("forbidden", 403)

                    async def async_result():
                        self.fail("progress coroutine was awaited")

                    def progress(_value):
                        if bad == "object":
                            return object()
                        if bad == "nan":
                            return float("nan")
                        if bad == "exception":
                            raise ValueError("business callback failed")
                        if bad == "service-error":
                            raise original_error
                        if bad == "future":
                            return future
                        coroutine = async_result()
                        coroutines.append(coroutine)
                        return coroutine

                    session = self.create(self.channel(
                        kind, lambda *_: advances.append(True), progress=progress))
                    before = self.unchanged(session)
                    with self.assertRaises(ServiceError) as raised:
                        await session.submit(request_id="first", content="input")
                    if bad == "service-error":
                        self.assertIs(raised.exception, original_error)
                    else:
                        self.assertEqual((raised.exception.code, raised.exception.status),
                                         ("invalid-progress", 400))
                    self.assertEqual(self.unchanged(session), before)
                    self.assertEqual(advances, [])
                    self.assertFalse(future.cancelled())
                    self.assertFalse(future.done())
                    for coroutine in coroutines:
                        self.assertIsNone(coroutine.cr_frame)

    async def test_real_journal_limit_rejects_then_same_id_small_retry_succeeds(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                details = ["x" * MAX_RECORD_BYTES]
                calls, advances = [], []

                def progress(value):
                    calls.append(value)
                    return details[0]

                def advance(_value, ctx):
                    advances.append(True)
                    ctx.finish("done")

                session = self.create(self.channel(kind, advance, progress=progress))
                before = self.unchanged(session)
                with self.assertRaises(ServiceError) as raised:
                    await session.submit(request_id="first", content="input")
                self.assertEqual((raised.exception.code, raised.exception.status),
                                 ("record-too-large", 413))
                self.assertEqual(self.unchanged(session), before)
                self.assertEqual(advances, [])
                details[0] = {"stage": "small"}
                submitted = await session.submit(request_id="first", content="input")
                self.assertEqual((await submitted.wait())["status"], "completed")
                self.assertEqual(session.find_input("first")["progress"]["details"],
                                 {"stage": "small"})
                self.assertEqual((len(calls), len(advances)), (2, 1))

    async def test_round_two_resets_projection_and_old_find_keeps_first_details(self):
        calls = []

        def progress(value):
            calls.append(value)
            self.assertNotIn("progress", value)
            self.assertEqual(value["saved"], {})
            return {"round": value["round"]}

        def advance(value, ctx):
            self.assertNotIn("progress", value)
            ctx.finish(value["round"])

        session = self.create(self.channel("loop", advance, progress=progress))
        first = await session.submit(request_id="first", content="fixed")
        await first.wait()
        self.clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(self.clock.fire_due(), 1)
        second_id = next(key for key in session._submissions if key != "first")
        await session._submissions[second_id].wait()
        self.assertEqual([value["round"] for value in calls], [1, 2])
        self.assertEqual(calls[1]["schedule"]["source"], "schedule")
        self.assertEqual(session.find_input("first")["progress"], {
            "phase": "completed", "details": {"round": 1}})
        self.assertEqual(session.find_input(second_id)["progress"], {
            "phase": "completed", "details": {"round": 2}})
        batch = next(batch for batch in self.batches(session)
                     if any(change["id"] == "input:" + second_id
                            and change["value"]["status"] == "accepted"
                            for change in batch["changes"]))
        self.assertTrue({"workflow", "loop", "input:" + second_id}
                        <= {change["id"] for change in batch["changes"]})

    async def test_only_initial_and_save_project_requests_candidates_finish_and_continuation_do_not(self):
        calls, seen = [], []

        def progress(value):
            calls.append(value)
            return {"stage": "initial"}

        async def advance(value, ctx):
            seen.append(value)
            self.assertNotIn("progress", value)
            if not value["saved"]:
                await ctx.request("direct", "probe", "direct material")
                await ctx.investigate("scan", "probe", "investigation material")
                ctx.save({"raw": "saved must not become public details"})
            else:
                ctx.finish({"done": True})

        channel = self.channel("workflow", advance, progress=progress)
        session = self.create(channel, protocol=ScriptProtocol([
            text_result("direct text"), tool_result(("end", '{"answer":"candidate"}'))]))
        original = await session.submit(request_id="first", content="input")
        await original.wait()
        self.assertEqual(len(calls), 2)
        self.assertEqual([len(value["saved"]) for value in calls], [0, 1])
        self.assertEqual(session.find_input("first")["progress"], {
            "phase": "completed", "details": {"stage": "initial"}})
        self.assertTrue(all(value["progress"] == {"stage": "initial"}
                            for _seq, value in session._journal.versions("workflow")))
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-checkpoint")
        branch = session.rewind(operation_id="fork", point_id=point["pointId"],
                                expected_head=dict(session._journal.records["current"]))["branch"]
        continued = await session.continue_workflow(request_id="continued",
                                                    branch_id=branch["branchId"])
        self.assertEqual(session._workflow["progress"], {"stage": "initial"})
        await continued.wait()
        self.assertIn("scope", seen[-1])
        self.assertEqual(len(calls), 2)
        await self.servers[-1].close()

        def trap(*_args):
            self.fail("cold open/read/recover must not call initial or progress")

        restored = self.create(self.channel("workflow", advance, initial=trap,
                                            progress=trap), session_id=session.session_id)
        self.assertEqual(restored.find_input("continued")["progress"], {
            "phase": "completed", "details": {"stage": "initial"}})
        self.assertFalse(restored.recover())

    async def test_cold_recovery_resumes_committed_projection_without_callbacks(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                entered = asyncio.Event()
                calls = []

                async def park(value, _ctx):
                    self.assertNotIn("progress", value)
                    entered.set()
                    await asyncio.Event().wait()

                def progress(value):
                    calls.append(value)
                    return {"stage": "initial"}

                session = self.create(self.channel(kind, park, progress=progress))
                await session.submit(request_id="first", content="input")
                await asyncio.wait_for(entered.wait(), 1)
                await self.servers[-1].close()

                def trap(*_args):
                    self.fail("cold recovery must not rerun initial or progress")

                def resume(value, ctx):
                    self.assertNotIn("progress", value)
                    self.assertEqual(value["state"], {"input": "input"})
                    ctx.finish("recovered")

                restored = self.create(self.channel(kind, resume, initial=trap,
                                                    progress=trap),
                                       session_id=session.session_id)
                self.assertEqual(restored.find_input("first")["progress"], {
                    "phase": "blocked", "details": {"stage": "initial"}})
                self.assertTrue(restored.recover())
                result = await restored._submissions["first"].wait()
                self.assertEqual(result, {"status": "completed", "output": "recovered"})
                self.assertEqual(restored.find_input("first")["progress"], {
                    "phase": "completed", "details": {"stage": "initial"}})
                self.assertEqual(len(calls), 1)

    async def test_same_id_progress_reentry_keeps_inner_submission_for_both_kinds(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                nested, calls = [], []
                session = None

                def progress(value):
                    calls.append(value)
                    if value["state"]["input"] == "outer":
                        coroutine = session.submit(request_id="same", content="inner")
                        with self.assertRaises(StopIteration) as raised:
                            coroutine.send(None)
                        nested.append(raised.exception.value)
                    return value["state"]["input"]

                session = self.create(self.channel(
                    kind, lambda value, ctx: ctx.finish(value["state"]),
                    progress=progress))
                outer = await session.submit(request_id="same", content="outer")
                self.assertIs(outer, nested[0])
                self.assertEqual(session._workflow["progress"], "inner")
                self.assertEqual(len(session._journal.versions("workflow")), 1)
                self.assertEqual(len(calls), 2)
                await outer.wait()

    async def test_progress_rewind_refuses_outer_admission_without_extra_write(self):
        after_rewind, cancellations, inner = [], [], []
        session = None

        def progress(value):
            if value["state"]["input"] == "inner":
                return "inner"
            # A newborn workflow has no safe point. Create and cancel a real
            # nested input first, then rewind its committed start point.
            coroutine = session.submit(request_id="inner", content="inner")
            with self.assertRaises(StopIteration) as submitted:
                coroutine.send(None)
            inner.append(submitted.exception.value)
            cancellation = session.cancel()
            try:
                cancellation.send(None)
            except StopIteration:
                pass
            else:
                cancellations.append(cancellation)
            point = session.safe_points()["items"][0]
            session.rewind(operation_id="fork", point_id=point["pointId"],
                           expected_head=dict(session._journal.records["current"]))
            after_rewind.append(self.unchanged(session))
            return "stale"

        session = self.create(self.channel(
            "workflow", lambda *_: self.fail("advance must not run"), progress=progress))
        try:
            with self.assertRaises(ServiceError) as raised:
                await session.submit(request_id="outer", content="outer")
            self.assertEqual(raised.exception.code, "stale-branch")
            self.assertEqual(self.unchanged(session), after_rewind[0])
            self.assertNotIn("outer", session._inputs)
            self.assertEqual(set(session._inputs), {"inner"})
            self.assertEqual(session._workflow["progress"], "inner")
            self.assertEqual(len(session._journal.versions("workflow")), 1)
        finally:
            for cancellation in cancellations:
                cancellation.close()
            for submission in inner:
                await submission._join(1)

    async def test_round_progress_cancel_or_nested_fire_cannot_overwrite_schedule(self):
        for action in ("cancel", "nested-fire", "invalid"):
            with self.subTest(action=action):
                staged, advanced, nested = [], [], []
                self.clock.at("2026-01-01T10:00:00+00:00")
                session = None

                def progress(value):
                    staged.append(value["round"])
                    if value["round"] == 2 and staged.count(2) == 1:
                        if action == "cancel":
                            coroutine = session.cancel(scope="session")
                            with self.assertRaises(StopIteration):
                                coroutine.send(None)
                        elif action == "nested-fire":
                            loop_session.fire(session)
                        else:
                            raise ValueError("invalid projection")
                        nested.append(self.unchanged(session))
                    return {"round": value["round"]}

                def advance(value, ctx):
                    advanced.append(value["round"])
                    ctx.finish(value["round"])

                session = self.create(self.channel("loop", advance, progress=progress))
                first = await session.submit(request_id="first", content="input")
                await first.wait()
                self.clock.at("2026-01-01T11:00:00+00:00")
                self.clock.fire_due()
                if action == "cancel":
                    self.assertEqual(self.unchanged(session), nested[0])
                    self.assertEqual(session.view()["loop"]["status"], "stopped")
                    self.assertEqual(set(session._submissions), {"first"})
                    self.assertEqual(advanced, [1])
                elif action == "nested-fire":
                    self.assertEqual(self.unchanged(session), nested[0])
                    self.assertNotIn("blocked", session._loop)
                    second = next(value for key, value in session._submissions.items()
                                  if key != "first")
                    await second.wait()
                    self.assertEqual(advanced, [1, 2])
                    self.assertEqual(len(session._submissions), 2)
                    self.assertEqual(len(session._journal.versions("workflow")), 2)
                else:
                    self.assertEqual(session.view()["loop"]["status"], "blocked")
                    self.assertEqual(session._loop["blocked"], "invalid-progress")
                    self.assertEqual(set(session._submissions), {"first"})
                    self.assertEqual(advanced, [1])
