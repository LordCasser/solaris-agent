"""Workflow deadline declaration through the real admission and recovery entries.

Clock injection covers the eight cases of the deadline-declaration plan:
a declared admission writes `deadlineAt` and live save/finish/sample reject
after it, an undeclared channel stays field-free, a crash past the deadline
settles `failed/deadline` without a new dispatch or a refreshed deadline,
blocked checkpoints expire or resume on the original deadline, a continuation
takes its own window, configuration can only tighten a declared ceiling,
a stop decision beats a deadline that has also expired, and an old volume
that never stored `deadlineAt` cold-opens unchanged.
"""

import asyncio
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_tool,
                           define_workflow_channel)
from solaris_agent.util import time as time_util

from .fakes import PRINCIPAL, PROVIDER
from .test_loop import START, FakeClock
from .test_workflow import END_SCHEMA, FETCH_SCHEMA, ScriptProtocol, tool_result

TIMEOUT_MS = 60_000
PAST = "2026-01-01T10:02:00+00:00"
LATER = "2026-01-01T10:05:00+00:00"


def plus(instant, milliseconds):
    """The persisted instant that many milliseconds after one ISO timestamp."""
    return (datetime.fromisoformat(instant)
            + timedelta(milliseconds=milliseconds)).isoformat()


class WorkflowDeadlineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-wf-deadline-")
        self.data_dir = Path(self.temp.name)
        self.clock = FakeClock()
        self.previous_clock = time_util.clock()
        time_util.use_clock(self.clock)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        time_util.use_clock(self.previous_clock)
        self.temp.cleanup()

    def channel(self, advance, *, limits=None, configuration=None):
        return define_workflow_channel(
            name="flow", version="1",
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "tools": ["fetch"], "end": END_SCHEMA},
                "ask": {"model": "prov/text", "instructions": "Ask."},
            }},
            initial=lambda content: {"question": content},
            advance=advance, limits=limits, configuration=configuration)

    async def shutdown(self):
        if self.server is not None:
            await self.server.close()
            self.server = None

    def open(self, protocol, channel, *, authorize=None, session_id=None,
             registered=None):
        if registered is None:
            registered = [define_tool(
                name="fetch", description="Fetch.", parameters=FETCH_SCHEMA,
                execute=lambda _context: {"data": "D"})]
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=registered)
        return self.server.create_session(
            channel="flow", session_id=session_id or str(uuid4()),
            principal=PRINCIPAL)

    def record(self, session, request_id):
        return session._journal.records["input:" + request_id]

    async def test_declaration_rejects_a_non_positive_timeout(self):
        def advance(_state, ctx):
            ctx.finish({"done": True})

        for value in (0, -1, True, False, 1.5, "1000", 2**53, None):
            with self.subTest(value=value):
                with self.assertRaises(ServiceError) as raised:
                    self.channel(advance, limits={"timeoutMs": value})
                self.assertEqual(raised.exception.code, "invalid-limits")
        with self.assertRaises(ServiceError) as raised:
            self.channel(advance, limits={"timeoutMs": 1000,
                                          "maxQueuedInputs": 1})
        self.assertEqual(raised.exception.code, "invalid-limits")
        declared = self.channel(advance, limits={"timeoutMs": 2**53 - 1})
        self.assertEqual(declared.limits["timeoutMs"], 2**53 - 1)
        self.assertNotIn("timeoutMs", self.channel(advance).limits)

    async def test_declared_admission_expires_save_finish_and_sample(self):
        """Plan 1: admission stores the deadline; later commits cannot pass it."""
        expected = plus(START, TIMEOUT_MS)
        for action in ("save", "finish", "request"):
            with self.subTest(action=action):
                self.clock.at(START)
                protocol = ScriptProtocol([{"type": "result", "text": "late",
                                            "stop": "stop"}])
                started = asyncio.Event()
                release = asyncio.Event()

                async def advance(_state, ctx):
                    started.set()
                    await release.wait()
                    if action == "save":
                        ctx.save({"phase": 1})
                    elif action == "finish":
                        ctx.finish({"done": True})
                    else:
                        await ctx.request("k", "ask", "material")

                session = self.open(
                    protocol, self.channel(advance, limits={"timeoutMs": TIMEOUT_MS}))
                submission = await session.submit(request_id="r1", content="daily")
                await asyncio.wait_for(started.wait(), 1)
                admitted = self.record(session, "r1")
                self.assertEqual(admitted["acceptedAt"], START)
                self.assertEqual(admitted["deadlineAt"], expected)
                self.clock.at(PAST)
                again = await session.submit(request_id="r1", content="other")
                self.assertIs(again, submission)
                self.assertEqual(self.record(session, "r1")["deadlineAt"], expected)
                release.set()
                self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                                 {"status": "failed", "code": "deadline"})
                self.assertEqual(self.record(session, "r1")["deadlineAt"], expected)
                self.assertEqual(protocol.calls, 0)
                self.assertEqual(session._workflow["saved"], {})
                self.assertFalse(any(key.startswith("attempt:")
                                     for key in session._journal.records))
                await self.shutdown()

    async def test_undeclared_channel_keeps_the_current_behavior(self):
        """Plan 2: no timeoutMs means no deadlineAt, even after the clock jumps."""
        self.clock.at(START)
        runs = []

        async def advance(state, ctx):
            runs.append(dict(state["saved"]))
            ctx.finish({"done": True})

        protocol = ScriptProtocol([])
        session = self.open(protocol, self.channel(advance))
        submission = await session.submit(request_id="r1", content="daily")
        self.assertNotIn("deadlineAt", self.record(session, "r1"))
        self.clock.at(LATER)
        self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                         {"status": "completed", "output": {"done": True}})
        self.assertNotIn("deadlineAt", self.record(session, "r1"))
        session_id = session.session_id
        await self.shutdown()
        restored = self.open(ScriptProtocol([]), self.channel(advance),
                             session_id=session_id)
        replayed = await restored.submit(request_id="r1", content="daily")
        self.assertEqual(await replayed.wait(),
                         {"status": "completed", "output": {"done": True}})
        self.assertNotIn("deadlineAt", self.record(restored, "r1"))
        self.assertEqual(runs, [{}])

    async def test_crash_past_the_deadline_settles_without_dispatch(self):
        """Plan 3: recover keeps the original deadline and does not dispatch."""
        self.clock.at(START)
        entered = asyncio.Event()
        release = asyncio.Event()
        runs = []

        async def advance(_state, ctx):
            runs.append(ctx._record["requestId"])
            await ctx.investigate("k", "probe", "material")

        async def fetch(_context):
            entered.set()
            await release.wait()
            return {"data": "D"}

        tool = define_tool(name="fetch", description="Fetch.",
                           parameters=FETCH_SCHEMA, execute=fetch)
        protocol = ScriptProtocol([tool_result(("fetch", '{"q": "x"}'))])
        channel = self.channel(advance, limits={"timeoutMs": TIMEOUT_MS})
        session = self.open(protocol, channel, registered=[tool])
        submission = await session.submit(request_id="r1", content="daily")
        await asyncio.wait_for(entered.wait(), 1)
        deadline = self.record(session, "r1")["deadlineAt"]
        self.assertEqual(deadline, plus(START, TIMEOUT_MS))
        self.clock.at(PAST)
        session_id = session.session_id
        await self.shutdown()
        second = ScriptProtocol([tool_result(("end", '{"answer": "late"}'))])
        restored = self.open(second, channel, session_id=session_id,
                             registered=[tool])
        self.assertEqual(restored.view()["status"], "accepted")
        self.assertEqual(self.record(restored, "r1")["deadlineAt"], deadline)
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="daily")
        self.assertEqual(await asyncio.wait_for(resumed.wait(), 1),
                         {"status": "failed", "code": "deadline"})
        terminal = self.record(restored, "r1")
        self.assertEqual(terminal["deadlineAt"], deadline)
        self.assertEqual(terminal["code"], "deadline")
        self.assertEqual(second.calls, 0)
        self.assertEqual(runs, ["r1"])
        investigation = restored._workflow["investigations"]["k"]
        self.assertEqual((investigation["status"], investigation["code"]),
                         ("failed", "result-unknown"))
        fetches = [value for key, value in restored._journal.records.items()
                   if key.startswith("call:") and isinstance(value, dict)
                   and value.get("name") == "fetch"]
        self.assertEqual([value.get("status") for value in fetches], ["failed"])
        self.assertEqual(fetches[-1]["error"]["code"], "result-unknown")

    async def test_blocked_deadline_closes_and_a_live_block_resumes(self):
        """Plan 4: an expired block settles; a live one resumes in place."""
        for expired in (False, True):
            with self.subTest(expired=expired):
                self.clock.at(START)
                executes = []
                phases = []

                def authorize(access):
                    if access["action"] == "execute":
                        executes.append(True)
                        if len(executes) == 1:
                            return None
                    return True

                async def advance(state, ctx):
                    phases.append(dict(state["saved"]))
                    if "1" not in state["saved"]:
                        ctx.save({"phase": 1})
                    ctx.finish({"done": True})

                channel = self.channel(advance, limits={"timeoutMs": TIMEOUT_MS})
                session = self.open(ScriptProtocol([]), channel, authorize=authorize)
                submission = await session.submit(request_id="r1", content="daily")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 1),
                                 {"status": "blocked",
                                  "code": "authorization-unavailable"})
                deadline = self.record(session, "r1")["deadlineAt"]
                self.assertEqual(session._workflow["saved"], {})
                if expired:
                    self.clock.at(PAST)
                resumed_work = session.recover()
                result = await asyncio.wait_for(submission.wait(), 1)
                self.assertEqual(self.record(session, "r1")["deadlineAt"], deadline)
                if expired:
                    self.assertFalse(resumed_work)
                    self.assertEqual(result, {"status": "failed", "code": "deadline"})
                    self.assertEqual(phases, [{}])
                    self.assertEqual(session._workflow["saved"], {})
                else:
                    self.assertTrue(resumed_work)
                    self.assertEqual(result, {"status": "completed",
                                              "output": {"done": True}})
                    self.assertEqual(session._workflow["saved"],
                                     {"1": {"phase": 1}})
                    self.assertGreater(len(executes), 1)
                await self.shutdown()

    async def test_continuation_starts_a_new_window_on_an_expired_parent(self):
        """Plan 5: the new input does not inherit the expired parent's deadline."""
        self.clock.at(START)
        started = asyncio.Event()
        release = asyncio.Event()

        async def advance(state, ctx):
            if ctx._record["requestId"] == "parent":
                if not state["saved"]:
                    ctx.save({"phase": 1})
                    started.set()
                    await release.wait()
                ctx.finish({"done": True})
                return
            ctx.finish({"continued": True})

        channel = self.channel(advance, limits={"timeoutMs": TIMEOUT_MS})
        session = self.open(ScriptProtocol([]), channel)
        parent = await session.submit(request_id="parent", content="daily")
        await asyncio.wait_for(started.wait(), 1)
        parent_deadline = self.record(session, "parent")["deadlineAt"]
        self.clock.at(PAST)
        release.set()
        self.assertEqual(await asyncio.wait_for(parent.wait(), 1),
                         {"status": "failed", "code": "deadline"})
        original = dict(self.record(session, "parent"))
        self.assertEqual(original["deadlineAt"], parent_deadline)
        points = session.safe_points()["items"]
        point = next(item for item in points
                     if item["kind"] == "workflow-checkpoint")
        branch = session.rewind(
            operation_id="fork-deadline", point_id=point["pointId"],
            expected_head=dict(session._journal.records["current"]))["branch"]
        self.clock.at(LATER)
        continued = await session.continue_workflow(
            request_id="next", branch_id=branch["branchId"])
        admitted = self.record(session, "next")
        self.assertEqual(admitted["acceptedAt"], LATER)
        self.assertEqual(admitted["deadlineAt"], plus(LATER, TIMEOUT_MS))
        self.assertNotEqual(admitted["deadlineAt"], parent_deadline)
        self.assertEqual(await asyncio.wait_for(continued.wait(), 1),
                         {"status": "completed", "output": {"continued": True}})
        self.assertEqual(self.record(session, "parent"), original)
        self.assertEqual(self.record(session, "next")["deadlineAt"],
                         plus(LATER, TIMEOUT_MS))

    async def test_configuration_tightens_only_a_declared_timeout(self):
        """Plan 6: the selected timeout lands at or under the channel ceiling."""
        ceiling = 5_000
        configuration = {"limits": {"timeoutMs": {"min": 1_000, "max": ceiling}}}

        def advance(_state, ctx):
            ctx.finish({"done": True})

        with self.assertRaises(ServiceError) as raised:
            self.channel(advance, configuration={
                "limits": {"timeoutMs": {"min": 1, "max": 1}}})
        self.assertEqual(raised.exception.code, "invalid-configuration")
        with self.assertRaises(ServiceError) as raised:
            self.channel(advance, limits={"timeoutMs": ceiling}, configuration={
                "limits": {"timeoutMs": {"min": 1_000, "max": ceiling - 1}}})
        self.assertEqual(raised.exception.code, "invalid-configuration")

        self.clock.at(START)
        channel = self.channel(advance, limits={"timeoutMs": ceiling},
                               configuration=configuration)
        session = self.open(ScriptProtocol([]), channel)
        branch_id = session._journal.records["current"]["branchId"]
        view = session.configuration()
        self.assertEqual(view["options"]["limits"]["timeoutMs"],
                         {"min": 1_000, "max": ceiling})
        self.assertEqual(view["values"]["limits"]["timeoutMs"], ceiling)
        with self.assertRaises(ServiceError) as raised:
            session.configure({"limits": {"timeoutMs": ceiling + 1}},
                              branch_id=branch_id)
        self.assertEqual(raised.exception.code, "invalid-configuration")
        session.configure({"limits": {"timeoutMs": 1_000}}, branch_id=branch_id)
        submission = await session.submit(request_id="r1", content="daily")
        admitted = self.record(session, "r1")
        self.assertEqual(admitted["selection"], {"limits": {"timeoutMs": 1_000}})
        self.assertEqual(admitted["deadlineAt"], plus(START, 1_000))
        self.assertLessEqual(admitted["deadlineAt"], plus(START, ceiling))
        await submission.wait()
        await self.shutdown()

        bare = self.open(ScriptProtocol([]), self.channel(
            advance, limits={"timeoutMs": ceiling}))
        with self.assertRaises(ServiceError) as raised:
            bare.configure({"limits": {"timeoutMs": 1_000}},
                           branch_id=bare._journal.records["current"]["branchId"])
        self.assertEqual(raised.exception.code, "invalid-configuration")
        untouched = await bare.submit(request_id="r1", content="daily")
        self.assertNotIn("selection", self.record(bare, "r1"))
        self.assertEqual(self.record(bare, "r1")["deadlineAt"],
                         plus(START, ceiling))
        await untouched.wait()

    async def test_stop_wins_when_the_deadline_has_also_expired(self):
        """Plan 7: a saved stop closes the input as cancelled, not deadline."""
        self.clock.at(START)
        entered = asyncio.Event()
        release = asyncio.Event()

        async def advance(_state, ctx):
            await ctx.investigate("k", "probe", "material")
            ctx.finish({"done": True})

        async def fetch(_context):
            entered.set()
            await release.wait()
            return {"data": "D"}

        tool = define_tool(name="fetch", description="Fetch.",
                           parameters=FETCH_SCHEMA, execute=fetch)
        protocol = ScriptProtocol([tool_result(("fetch", '{"q": "x"}'))])
        session = self.open(
            protocol, self.channel(advance, limits={"timeoutMs": TIMEOUT_MS}),
            registered=[tool])
        submission = await session.submit(request_id="r1", content="daily")
        await asyncio.wait_for(entered.wait(), 1)
        deadline = self.record(session, "r1")["deadlineAt"]
        calls = protocol.calls
        self.clock.at(PAST)
        self.assertEqual(await asyncio.wait_for(session.cancel(), 1),
                         {"status": "cancelled"})
        self.assertEqual(await submission.wait(), {"status": "cancelled"})
        terminal = self.record(session, "r1")
        self.assertEqual(terminal["status"], "cancelled")
        self.assertNotIn("code", terminal)
        self.assertEqual(terminal["deadlineAt"], deadline)
        investigation = session._workflow["investigations"]["k"]
        self.assertEqual((investigation["status"], investigation["code"]),
                         ("failed", "cancelled"))
        self.assertEqual(protocol.calls, calls)
        release.set()

    async def test_old_volume_without_a_deadline_cold_opens_unchanged(self):
        """Plan 8: a stored input with no deadlineAt is not backfilled."""
        self.clock.at(START)
        saved = asyncio.Event()
        release = asyncio.Event()
        runs = []

        async def advance(state, ctx):
            runs.append(dict(state["saved"]))
            if "1" not in state["saved"]:
                ctx.save({"phase": 1})
                saved.set()
                await release.wait()
            ctx.finish({"resumed": True})

        channel = self.channel(advance)
        session = self.open(ScriptProtocol([]), channel)
        await session.submit(request_id="r1", content="daily")
        await asyncio.wait_for(saved.wait(), 1)
        self.assertNotIn("deadlineAt", self.record(session, "r1"))
        session_id = session.session_id
        path = self.data_dir / "flow" / (session_id + ".jsonl")
        before = path.read_bytes()
        await self.shutdown()
        self.clock.at(LATER)
        restored = self.open(ScriptProtocol([]), channel, session_id=session_id)
        self.assertEqual(restored.view()["status"], "accepted")
        self.assertNotIn("deadlineAt", self.record(restored, "r1"))
        self.assertTrue(restored.recover())
        resumed = await restored.submit(request_id="r1", content="daily")
        self.assertEqual(await asyncio.wait_for(resumed.wait(), 1),
                         {"status": "completed", "output": {"resumed": True}})
        self.assertNotIn("deadlineAt", self.record(restored, "r1"))
        self.assertEqual(runs, [{}, {"1": {"phase": 1}}])
        self.assertTrue(path.read_bytes().startswith(before))
