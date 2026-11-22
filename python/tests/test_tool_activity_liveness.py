"""Actual tool-chain liveness, independent of durable call status."""

import asyncio
import hashlib
import json
import unittest
from unittest import mock

from solaris_agent import define_tool
from solaris_agent.core.conversation.delegation import message, observe
from solaris_agent.core.tool import read_artifact

from . import test_parallel_tools as helpers
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child)
from .test_tools import ScriptProtocol, text_result, tool_result


class ToolActivityLivenessTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.ParallelToolTests.asyncSetUp
    asyncTearDown = helpers.ParallelToolTests.asyncTearDown
    _channel = helpers.ParallelToolTests._channel
    _open = helpers.ParallelToolTests._open
    _create = helpers.ParallelToolTests._create
    _rows = helpers.ParallelToolTests._rows
    _latest = helpers.ParallelToolTests._latest
    _started = helpers.ParallelToolTests._started

    def _work_refs(self, session):
        return {call["prepared"]["index"]: call["callRef"]
                for call in session._calls.values()
                if call["name"] == "work" and call.get("prepared") is not None}

    async def test_serial_and_parallel_waits_share_owner_and_release_per_ref(self):
        for kind, width in (("interactive", 1), ("interactive", 2),
                            ("workflow", 2)):
            with self.subTest(kind=kind, width=width):
                held = helpers.HeldTools(2)
                completion = (text_result("done") if kind == "interactive" else
                              tool_result(("end", '{"answer":"done"}')))
                session = self._create(
                    ScriptProtocol([helpers.ordinary_calls(2), completion]),
                    held.execute, kind=kind, limits={"maxConcurrentTools": width})
                self.assertEqual(session._active_tool_calls, set())
                submitted = await session.submit(request_id="r1", content="work")
                await self._started(held, 0)
                if width == 2:
                    await self._started(held, 1)
                refs = self._work_refs(session)
                self.assertEqual(session._active_tool_calls, set(refs.values()))
                if kind == "workflow":
                    carrier = next(iter(session._investigations.values()))
                    self.assertEqual(carrier._track_tool, session._track_tool)
                held.release[0].set()
                await asyncio.wait_for(held.finished[0].wait(), 1)
                if width == 1:
                    await self._started(held, 1)
                    refs = self._work_refs(session)
                self.assertEqual(session._active_tool_calls, {refs[1]})
                held.release[1].set()
                self.assertEqual((await asyncio.wait_for(submitted.wait(), 2))["status"], "completed")
                self.assertEqual(session._active_tool_calls, set())
                await self.server.close()
                self.server = None

    async def test_sync_execute_reentry_and_error_release(self):
        for width in (1, 2):
            with self.subTest(width=width):
                seen = []

                def execute(context):
                    self.assertEqual(session._active_tool_calls,
                                     {context["callRef"]})
                    seen.append(context["callRef"])
                    if context["arguments"]["index"] == 0:
                        raise ValueError("host failure")
                    return context["arguments"]

                session = self._create(
                    ScriptProtocol([helpers.ordinary_calls(2), text_result("done")]),
                    execute, kind="interactive",
                    limits={"maxConcurrentTools": width})
                submitted = await session.submit(request_id="r1", content="work")
                self.assertEqual((await asyncio.wait_for(submitted.wait(), 2))["status"], "completed")
                self.assertEqual(len(seen), 2)
                self.assertEqual(session._active_tool_calls, set())
                self.assertEqual([call["status"] for call in session._calls.values()],
                                 ["failed", "succeeded"])
                await self.server.close()
                self.server = None

    async def test_parse_denial_and_unknown_authorization_never_register(self):
        for width in (1, 2):
            with self.subTest(width=width):
                snapshots = []

                def parse(value):
                    snapshots.append(set(session._active_tool_calls))
                    return value

                def authorize(access):
                    if access.get("tool", {}).get("name") == "work":
                        snapshots.append(set(session._active_tool_calls))
                        index = access["tool"]["arguments"]["index"]
                        return False if index == 0 else None
                    return True

                session = self._create(ScriptProtocol([tool_result(
                    ("work", '{"index":"bad"}'), ("work", '{"index":0}'),
                    ("work", '{"index":1}'))]),
                    lambda _context: self.fail("must never execute"),
                    kind="interactive", limits={"maxConcurrentTools": width},
                    tool_options={"parse": parse}, authorize=authorize)
                submitted = await session.submit(request_id="r1", content="work")
                self.assertEqual(await submitted.wait(),
                                 {"status": "blocked",
                                  "code": "authorization-unavailable"})
                self.assertTrue(snapshots)
                self.assertTrue(all(value == set() for value in snapshots))
                self.assertEqual(session._active_tool_calls, set())
                await self.server.close()
                self.server = None

    async def test_async_error_releases_only_its_own_parallel_ref(self):
        held = helpers.HeldTools(2)

        def result(index):
            if index == 0:
                raise ValueError("asynchronous host failure")
            return {"index": index}

        held.result = result
        session = self._create(
            ScriptProtocol([helpers.ordinary_calls(2), text_result("done")]),
            held.execute, kind="interactive", limits={"maxConcurrentTools": 2})
        submitted = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        refs = self._work_refs(session)
        held.release[0].set()
        await asyncio.wait_for(held.finished[0].wait(), 1)
        self.assertEqual(session._active_tool_calls, {refs[1]})
        held.release[1].set()
        self.assertEqual((await asyncio.wait_for(submitted.wait(), 2))["status"],
                         "completed")
        self.assertEqual(session._active_tool_calls, set())
        self.assertEqual(session._calls[refs[0]]["status"], "failed")

    async def test_coordination_authorization_and_parse_are_not_active(self):
        from solaris_agent.core.tool import arguments

        snapshots = []
        prepare = arguments.prepare

        def parse(*args):
            snapshots.append(set(session._active_tool_calls))
            return prepare(*args)

        def authorize(access):
            tool = access.get("tool", {})
            if tool.get("name", "").startswith("conversation_"):
                snapshots.append(set(session._active_tool_calls))
                return None if tool["arguments"] == '{"wait":true}' else True
            return True

        session = self._create(ScriptProtocol([tool_result(
            ("conversation_observe", '{"wait":"bad"}'),
            ("conversation_observe", '{"wait":true}'))]),
            lambda _: self.fail("no user dispatch"), kind="interactive",
            delegation=DELEGATION, authorize=authorize)
        with mock.patch.object(arguments, "prepare", side_effect=parse):
            submitted = await session.submit(request_id="r1", content="work")
            self.assertEqual(await asyncio.wait_for(submitted.wait(), 2),
                             {"status": "blocked",
                              "code": "authorization-unavailable"})
        self.assertTrue(snapshots)
        self.assertTrue(all(value == set() for value in snapshots))
        self.assertEqual(session._active_tool_calls, set())

    async def test_cancel_and_close_keep_swallowed_waits_until_actual_exit(self):
        for stop in ("cancel", "close"):
            with self.subTest(stop=stop):
                held = helpers.HeldTools(2)
                held.swallow_cancel = True
                session = self._create(ScriptProtocol([helpers.ordinary_calls(3)]),
                                       held.execute, kind="interactive",
                                       limits={"maxConcurrentTools": 2})
                await session.submit(request_id="r1", content="work")
                await self._started(held, 0, 1)
                refs = self._work_refs(session)
                if stop == "cancel":
                    await asyncio.wait_for(session.cancel(), 1)
                    self.assertTrue(all(call["status"] != "running"
                                        for call in session._calls.values()))
                else:
                    await asyncio.wait_for(self.server.close(), 1)
                    self.server = None
                for event in held.cancelled:
                    await asyncio.wait_for(event.wait(), 1)
                self.assertEqual(session._active_tool_calls, set(refs.values()))
                before = self._rows(session)
                held.release[0].set()
                await asyncio.wait_for(held.finished[0].wait(), 1)
                self.assertEqual(session._active_tool_calls, {refs[1]})
                held.release[1].set()
                await asyncio.wait_for(asyncio.gather(*held.tasks), 1)
                self.assertEqual(session._active_tool_calls, set())
                self.assertEqual(self._rows(session), before)
                if self.server is not None:
                    await self.server.close()
                    self.server = None

    async def test_child_and_observe_wait_use_same_session_port(self):
        held = helpers.HeldTools(2)
        delegation = {**DELEGATION, "targets": {"probe": {
            **DELEGATION["targets"]["probe"], "tools": ["work"]}}}
        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("child"), observe_child(),
                                 text_result("done")]),
            CHILD_MARKER: Lane([helpers.ordinary_calls(2),
                                tool_result(("end", '{"answer":"done"}'))])})
        session = self._create(protocol, held.execute, kind="interactive",
                               limits={"maxConcurrentTools": 2},
                               delegation=delegation)
        submitted = await session.submit(request_id="r1", content="work")
        await self._started(held, 0, 1)
        child = next(iter(session._children.values()))
        self.assertEqual(child._track_tool, session._track_tool)
        wait = next(call for call in session._calls.values()
                    if call["name"] == "conversation_observe")
        self.assertEqual(session._active_tool_calls,
                         {*self._work_refs(session).values(), wait["callRef"]})
        for event in held.release:
            event.set()
        self.assertEqual((await asyncio.wait_for(submitted.wait(), 2))["status"], "completed")
        self.assertEqual(session._active_tool_calls, set())

    async def test_coordination_wait_releases_on_cancel_and_close(self):
        for stop in ("cancel", "close"):
            with self.subTest(stop=stop):
                gate = asyncio.Event()
                entered = asyncio.Event()
                original = observe._await_targets

                async def wait(*args):
                    entered.set()
                    return await original(*args)

                protocol = RouterProtocol({
                    PARENT_MARKER: Lane([create_call("child"), observe_child()]),
                    CHILD_MARKER: Lane([(gate, tool_result(
                        ("end", '{"answer":"never"}')))])})
                session = self._create(protocol, lambda _: None, kind="interactive",
                                       delegation=DELEGATION)
                with mock.patch.object(observe, "_await_targets", side_effect=wait):
                    await session.submit(request_id="r1", content="work")
                    await asyncio.wait_for(entered.wait(), 1)
                    ref = next(call["callRef"] for call in session._calls.values()
                               if call["name"] == "conversation_observe")
                    self.assertEqual(session._active_tool_calls, {ref})
                    if stop == "cancel":
                        await asyncio.wait_for(session.cancel(), 1)
                    else:
                        await asyncio.wait_for(self.server.close(), 1)
                        self.server = None
                self.assertEqual(session._active_tool_calls, set())
                if self.server is not None:
                    await self.server.close()
                    self.server = None

    async def test_recovered_observe_registers_original_ref_only_while_waiting(self):
        entered = asyncio.Event()
        gate = asyncio.Event()
        original = observe._await_targets

        async def wait(*args):
            entered.set()
            return await original(*args)

        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("child"), observe_child()]),
            CHILD_MARKER: Lane([(gate, tool_result(("end", '{"answer":"never"}')))])})
        session = self._create(protocol, lambda _: None, kind="interactive",
                               delegation=DELEGATION)
        with mock.patch.object(observe, "_await_targets", side_effect=wait):
            await session.submit(request_id="r1", content="work")
            await asyncio.wait_for(entered.wait(), 1)
        ref = next(call["callRef"] for call in session._calls.values()
                   if call["name"] == "conversation_observe")
        await self.server.close()
        self.server = None
        restored = self._open(
            RouterProtocol({PARENT_MARKER: Lane([text_result("resumed")]),
                            CHILD_MARKER: Lane([])}),
            self._channel("interactive", None, DELEGATION),
            define_tool(name="work", description="Work", parameters=helpers.INDEX_SCHEMA,
                        execute=lambda _: self.fail("cold tool dispatch")),
            session_id=session.session_id)
        self.assertEqual(restored._active_tool_calls, set())
        entered.clear()
        resumed_release = asyncio.Event()

        async def held_resume(*args):
            self.assertEqual(restored._active_tool_calls, {ref})
            entered.set()
            await resumed_release.wait()
            return await original(*args)

        with mock.patch.object(observe, "_await_targets", side_effect=held_resume):
            self.assertTrue(restored.recover())
            await asyncio.wait_for(entered.wait(), 1)
            self.assertEqual(restored._active_tool_calls, {ref})
            await asyncio.wait_for(restored.cancel(), 1)
        self.assertEqual(restored._active_tool_calls, set())

    async def test_read_artifact_wait_and_send_operation_register(self):
        blob = {"blob": "x" * 9000}
        reference = hashlib.sha256(json.dumps(
            blob, separators=(",", ":")).encode()).hexdigest()
        entered = asyncio.Event()
        release = asyncio.Event()
        original = read_artifact.run

        async def read(carrier, prepared, owned, *, continuation=None):
            self.assertEqual(len(carrier._active_tool_calls), 1)
            ref = next(iter(carrier._active_tool_calls))
            self.assertEqual(carrier._calls[ref]["name"], "read_artifact")
            entered.set()
            await release.wait()
            return await original(carrier, prepared, owned,
                                  continuation=continuation)

        session = self._create(ScriptProtocol([
            tool_result(("work", '{"index":0}')),
            tool_result(("read_artifact", json.dumps(
                {"artifactRef": reference, "offset": 0, "limit": 4}))),
            text_result("done")]), lambda _: blob, kind="interactive")
        with mock.patch.object(read_artifact, "run", side_effect=read):
            submitted = await session.submit(request_id="r1", content="work")
            await asyncio.wait_for(entered.wait(), 1)
            release.set()
            self.assertEqual((await asyncio.wait_for(submitted.wait(), 2))["status"], "completed")
        self.assertEqual(session._active_tool_calls, set())
        await self.server.close()
        self.server = None

        original_send = message.run
        entered.clear()
        release.clear()
        child_gate = asyncio.Event()

        async def send(owner, carrier, record, call, prepared, staged, plan=None):
            self.assertEqual(owner._active_tool_calls, {call["callRef"]})
            entered.set()
            await release.wait()
            return await original_send(owner, carrier, record, call, prepared, staged, plan)

        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("child"), message_call("send", "hello"),
                                 observe_child(), text_result("done")]),
            CHILD_MARKER: Lane([(child_gate, tool_result(
                ("end", '{"answer":"first"}'))),
                tool_result(("end", '{"answer":"done"}'))])})
        session = self._create(protocol, lambda _: None, kind="interactive",
                               delegation=DELEGATION)
        with mock.patch.object(message, "run", side_effect=send):
            submitted = await session.submit(request_id="r1", content="work")
            await asyncio.wait_for(entered.wait(), 1)
            release.set()
            child_gate.set()
            self.assertEqual((await asyncio.wait_for(submitted.wait(), 2))["status"], "completed")
        self.assertEqual(session._active_tool_calls, set())
