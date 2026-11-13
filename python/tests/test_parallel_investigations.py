"""S7 first increment: unique in-flight keys and overlapping investigations."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server, define_tool,
                           define_loop_channel, define_workflow_channel)
from solaris_agent.util import time as time_util
from solaris_agent.storage.journal import MAX_RECORD_BYTES

from .fakes import PRINCIPAL, PROVIDER
from .test_workflow import END_SCHEMA, ScriptProtocol, tool_result


class HeldProtocol:
    """Hold each material's model result until the test releases it."""

    def __init__(self, with_tools=False):
        self.with_tools = with_tools
        self.requests = []
        self.entered = {key: asyncio.Event() for key in ("K2", "K4")}
        self.release = {key: asyncio.Event() for key in self.entered}

    def stream(self, request):
        key = request["payload"]["messages"][1]["content"]
        self.requests.append((key, request))
        number = sum(label == key for label, _request in self.requests)
        return self._stream(key, number)

    async def _stream(self, key, number):
        self.entered[key].set()
        await self.release[key].wait()
        if self.with_tools and number == 1:
            yield tool_result(("fetch", json.dumps({"q": key})))
        else:
            yield tool_result(("end", json.dumps({"answer": key})))


def inline(coroutine):
    """Drive a callback reentry that must finish without any external wait."""
    try:
        coroutine.send(None)
    except StopIteration as result:
        return result.value
    finally:
        coroutine.close()
    raise AssertionError("callback reentry unexpectedly suspended")


class CallbackClock:
    """Reenter once through the existing clock port; delegate normal time."""

    def __init__(self, base):
        self.base = base
        self.hook = None

    def now(self):
        hook, self.hook = self.hook, None
        if hook is not None:
            hook()
        return self.base.now()

    def call_later(self, seconds, callback):
        return self.base.call_later(seconds, callback)


class ParallelInvestigationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-parallel-inv-")
        self.data_dir = Path(self.temp.name)
        self.servers = []
        self.previous_clock = time_util.clock()
        self.clock = CallbackClock(self.previous_clock)
        time_util.use_clock(self.clock)

    async def asyncTearDown(self):
        for server in self.servers:
            await server.close()
        time_util.use_clock(self.previous_clock)
        self.temp.cleanup()

    def create(self, advance, protocol, *, kind="workflow", authorize=None,
               tools=(), limits=None):
        define = (define_workflow_channel if kind == "workflow"
                  else define_loop_channel)
        options = {"interval_ms": 3600000} if kind == "loop" else {}
        channel = define(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "tools": [tool.name for tool in tools],
                          "end": END_SCHEMA}}}, limits=limits, **options)
        server = create_agent_server(
            data_dir=self.data_dir / str(len(self.servers)), channels=[channel],
            providers=[PROVIDER], authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=list(tools))
        self.servers.append(server)
        return server.create_session(channel="flow", session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    async def test_same_key_rejects_second_driver_and_first_keeps_running(self):
        protocol = HeldProtocol()
        codes = []
        contexts = []

        async def advance(_state, ctx):
            contexts.append(ctx)
            first = asyncio.create_task(ctx.investigate("K2", "probe", "K2"))
            try:
                await asyncio.wait_for(protocol.entered["K2"].wait(), 1)
                before = session._journal.path.read_bytes()
                try:
                    await asyncio.wait_for(
                        ctx.investigate("K2", "probe", "K2"), .1)
                except ServiceError as error:
                    codes.append(error.code)
                except TimeoutError:
                    codes.append("second-driver-dispatched")
                self.assertEqual(session._journal.path.read_bytes(), before)
            finally:
                protocol.release["K2"].set()
            candidate = await first
            cached = await ctx.investigate("K2", "probe", "changed")
            ctx.finish([candidate, cached])

        session = self.create(advance, protocol)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
            "status": "completed", "output": [{"answer": "K2"}] * 2})
        self.assertEqual(codes, ["invalid-workflow-call"])
        self.assertEqual(len(protocol.requests), 1)
        self.assertEqual(len(session._turns), 1)
        self.assertEqual(contexts[0]._active_investigations, set())

    async def test_rejected_creation_does_not_register_a_ghost_carrier(self):
        checks = []

        async def advance(_state, ctx):
            before = session._journal.path.read_bytes()
            try:
                await ctx.investigate("K2", "probe", "x" * MAX_RECORD_BYTES)
            except ServiceError as error:
                checks.append((error.code,
                               session._journal.path.read_bytes() == before,
                               len(session._investigations),
                               dict(session._workflow["investigations"])))
            candidate = await ctx.investigate("K2", "probe", "small")
            ctx.finish(candidate)

        protocol = ScriptProtocol([tool_result(("end", '{"answer":"small"}'))])
        session = self.create(advance, protocol)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
            "status": "completed", "output": {"answer": "small"}})
        self.assertEqual(checks, [("record-too-large", True, 0, {})])
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(len(session._turns), 1)

    async def test_workflow_and_loop_gather_overlap_and_keep_key_identity(self):
        for kind in ("workflow", "loop"):
            with self.subTest(kind=kind):
                protocol = HeldProtocol(with_tools=True)
                tool_entered = {key: asyncio.Event() for key in ("K2", "K4")}
                tool_release = {key: asyncio.Event() for key in tool_entered}
                completed = {key: asyncio.Event() for key in tool_entered}
                identities = {}

                async def fetch(context):
                    key = context["arguments"]["q"]
                    identities[key] = context
                    tool_entered[key].set()
                    await tool_release[key].wait()
                    return {"key": key}

                tool = define_tool(
                    name="fetch", description="Read one key.",
                    parameters={"type": "object", "properties": {
                        "q": {"type": "string"}}, "required": ["q"]},
                    execute=fetch)

                async def advance(_state, ctx):
                    async def one(key):
                        result = await ctx.investigate(key, "probe", key)
                        completed[key].set()
                        return result
                    ctx.finish(await asyncio.gather(one("K2"), one("K4")))

                session = self.create(
                    advance, protocol, kind=kind, tools=[tool],
                    limits={"maxModelCalls": 2, "maxToolCalls": 2})
                submission = await session.submit(request_id="r1", content="input")
                try:
                    await asyncio.wait_for(asyncio.gather(
                        *(event.wait() for event in protocol.entered.values())), 1)
                    self.assertEqual(len(protocol.requests), 2)
                    self.assertFalse(submission._task.done())
                    requests = [value for key, value in session._journal.records.items()
                                if key.startswith("request:")]
                    self.assertEqual(len({request["owner"]["turnId"]
                                          for request in requests}), 2)
                    self.assertEqual(len({request["owner"]["conversationKey"]
                                          for request in requests}), 2)
                    for gate in protocol.release.values():
                        gate.set()
                    await asyncio.wait_for(asyncio.gather(
                        *(event.wait() for event in tool_entered.values())), 1)
                    self.assertNotEqual(identities["K2"]["conversationId"],
                                        identities["K4"]["conversationId"])
                    self.assertNotEqual(identities["K2"]["turnId"],
                                        identities["K4"]["turnId"])
                    tool_release["K4"].set()
                    await asyncio.wait_for(completed["K4"].wait(), 1)
                    entries = session._journal.records["workflow"]["investigations"]
                    self.assertEqual(entries["K4"]["candidate"], {"answer": "K4"})
                    self.assertEqual(entries["K2"]["status"], "active")
                    self.assertFalse(completed["K2"].is_set())
                finally:
                    for gate in (*protocol.release.values(), *tool_release.values()):
                        gate.set()
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "completed", "output": [
                        {"answer": "K2"}, {"answer": "K4"}]})
                entries = session._journal.records["workflow"]["investigations"]
                self.assertEqual({key: entry["candidate"]
                                  for key, entry in entries.items()}, {
                                      "K2": {"answer": "K2"},
                                      "K4": {"answer": "K4"}})
                calls = list(session._calls.values())
                self.assertEqual(len(calls), 4)
                self.assertEqual(len({call["callRef"] for call in calls}), 4)
                for key in ("K2", "K4"):
                    turn_id = identities[key]["turnId"]
                    self.assertEqual(sum(call["turnId"] == turn_id for call in calls), 2)
                    self.assertEqual(sum(label == key for label, _ in protocol.requests), 2)

    async def test_key_is_registered_before_creation_clock_and_cache_authority(self):
        codes = []
        context = None
        reenter_cache = False

        def duplicate():
            try:
                inline(context.investigate("K2", "probe", "duplicate"))
            except ServiceError as error:
                codes.append(error.code)

        def authorize(access):
            nonlocal reenter_cache
            if reenter_cache and access["action"] == "read":
                reenter_cache = False
                duplicate()
            return True

        async def advance(_state, ctx):
            nonlocal context, reenter_cache
            context = ctx
            self.clock.hook = duplicate
            first = await ctx.investigate("K2", "probe", "K2")
            reenter_cache = True
            cached = await ctx.investigate("K2", "probe", "cached")
            ctx.finish([first, cached])

        protocol = ScriptProtocol([tool_result(("end", '{"answer":"K2"}'))])
        session = self.create(advance, protocol, authorize=authorize)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
            "status": "completed", "output": [{"answer": "K2"}] * 2})
        self.assertEqual(codes, ["invalid-workflow-call"] * 2)
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(context._active_investigations, set())

    async def test_key_releases_after_invalid_configuration_and_cancelled_driver(self):
        protocol = HeldProtocol()
        released = []

        async def advance(_state, ctx):
            try:
                await ctx.investigate("K2", "unknown", "K2")
            except ServiceError as error:
                released.append((error.code, set(ctx._active_investigations)))
            first = asyncio.create_task(ctx.investigate("K2", "probe", "K2"))
            await asyncio.wait_for(protocol.entered["K2"].wait(), 1)
            first.cancel()
            try:
                await first
            except asyncio.CancelledError:
                released.append(("cancelled", set(ctx._active_investigations)))
            protocol.release["K2"].set()
            ctx.finish(await ctx.investigate("K2", "probe", "K2"))

        session = self.create(advance, protocol)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
            "status": "completed", "output": {"answer": "K2"}})
        self.assertEqual(released, [("invalid-workflow-call", set()),
                                    ("cancelled", set())])
        self.assertEqual(len(protocol.requests), 2)
        self.assertEqual(len(session._turns), 1)

    async def test_creation_and_candidate_clock_reentry_keep_sibling_checkpoint(self):
        for boundary in ("creation", "candidate"):
            with self.subTest(boundary=boundary):
                context = None
                sibling = []

                def finish_sibling():
                    sibling.append(inline(context.investigate("K4", "probe", "K4")))

                def authorize(access):
                    if (boundary == "candidate" and access["action"] == "execute"
                            and access.get("tool", {}).get("name") == "end"
                            and access["tool"]["arguments"] == {"answer": "K2"}):
                        self.clock.hook = finish_sibling
                    return True

                async def advance(_state, ctx):
                    nonlocal context
                    context = ctx
                    if boundary == "creation":
                        self.clock.hook = finish_sibling
                    first = await ctx.investigate("K2", "probe", "K2")
                    cached = await ctx.investigate("K4", "probe", "cached")
                    ctx.finish([first, cached])

                order = ("K4", "K2") if boundary == "creation" else ("K2", "K4")
                protocol = ScriptProtocol([
                    tool_result(("end", json.dumps({"answer": key}))) for key in order])
                session = self.create(advance, protocol, authorize=authorize)
                submission = await session.submit(request_id="r1", content="input")
                self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
                    "status": "completed", "output": [
                        {"answer": "K2"}, {"answer": "K4"}]})
                self.assertEqual(sibling, [{"answer": "K4"}])
                entries = session._journal.records["workflow"]["investigations"]
                self.assertEqual(set(entries), {"K2", "K4"})
                self.assertTrue(all(entry["status"] == "completed"
                                    for entry in entries.values()))
                self.assertEqual(protocol.calls, 2)

    async def test_candidate_clock_reentry_does_not_reopen_closed_entry(self):
        def authorize(access):
            if (access["action"] == "execute"
                    and access.get("tool", {}).get("name") == "end"):
                self.clock.hook = lambda: session._fail_input(
                    context._submission, context._record, "forbidden")
            return True

        context = None
        delivered = []

        async def advance(_state, ctx):
            nonlocal context
            context = ctx
            delivered.append(await ctx.investigate("K2", "probe", "K2"))

        protocol = ScriptProtocol([tool_result(("end", '{"answer":"K2"}'))])
        session = self.create(advance, protocol, authorize=authorize)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 2), {
            "status": "failed", "code": "forbidden"})
        await asyncio.wait_for(submission._join(), 2)
        entry = session._journal.records["workflow"]["investigations"]["K2"]
        self.assertEqual((entry["status"], entry["code"]), ("failed", "forbidden"))
        self.assertNotIn("candidate", entry)
        self.assertEqual(delivered, [])
        self.assertEqual(context._active_investigations, set())

    async def test_real_journal_candidate_rejection_publishes_no_result(self):
        delivered = []
        contexts = []

        async def advance(_state, ctx):
            contexts.append(ctx)
            ctx.save({"padding": "x" * 600000})
            delivered.append(await ctx.investigate("K2", "probe", "K2"))
            ctx.finish(delivered[-1])

        protocol = ScriptProtocol([
            tool_result(("end", json.dumps({"answer": "y" * 600000})))])
        session = self.create(advance, protocol)
        submission = await session.submit(request_id="r1", content="input")
        self.assertEqual(await asyncio.wait_for(submission.wait(), 3), {
            "status": "failed", "code": "record-too-large"})
        self.assertEqual(delivered, [])
        self.assertEqual(contexts[0]._active_investigations, set())
        self.assertEqual(session._workflow, session._journal.records["workflow"])
        entry = session._workflow["investigations"]["K2"]
        self.assertEqual(entry["status"], "failed")
        self.assertNotIn("candidate", entry)
        self.assertTrue(all(call["status"] != "succeeded"
                            for call in session._calls.values()))
        workflow_revisions = [change["value"]
                              for line in session._journal.path.read_text().splitlines()
                              for change in json.loads(line)["changes"]
                              if change["id"] == "workflow"]
        self.assertTrue(all("candidate" not in workflow["investigations"].get("K2", {})
                            for workflow in workflow_revisions))
