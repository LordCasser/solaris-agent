"""Real watch tool delivery: fixed groups, current reads and consumer lifetime."""

import asyncio
import copy
import hashlib
import json
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest import mock

from solaris_agent import ServiceError, define_tool, define_workflow_channel
from solaris_agent.core.tool import evidence
from solaris_agent.session import watch as watch_module
from solaris_agent.storage import journal as journal_module
from solaris_agent.storage import response as response_storage
from solaris_agent.util import time as time_util

from . import test_session_activity as activity_helpers
from . import test_session_tool_facts as fact_helpers
from . import test_session_usage as helpers
from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL
from .test_delegation import (
    CHILD_MARKER, DELEGATION, END_SCHEMA, PARENT_MARKER, Lane, RouterProtocol,
    create_call, observe_child, text_result, tool_result,
)
from .test_loop import FakeClock
from .test_workflow import FETCH_SCHEMA, ScriptProtocol

FIELDS = {"type", "sessionId", "commitSeq", "conversationId", "turnId",
          "callRef", "name", "status", "startedAt", "finishedAt", "argsDigest"}


class SessionWatchToolsTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    generation = helpers.SessionUsageTests.generation
    interactive = helpers.SessionUsageTests.interactive
    program = helpers.SessionUsageTests.program
    unchanged = helpers.SessionUsageTests.unchanged
    until = activity_helpers.SessionActivityTests.until
    cold_copy = activity_helpers.SessionActivityTests.cold_copy
    submit = fact_helpers.SessionToolFactsTests.submit
    fetch = fact_helpers.SessionToolFactsTests.fetch

    async def error(self, code, status, operation):
        with self.assertRaises(ServiceError) as caught:
            await operation
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    async def exhausted(self, observer):
        with self.assertRaises(StopAsyncIteration):
            await anext(observer)

    def released(self, observer):
        self.assertIsNone(observer._tools)
        self.assertIsNone(observer._notice_owner)
        self.assertEqual(observer._retained, 0)
        self.assertFalse(observer._queue)

    async def drain(self, observer):
        items = []
        while observer._retained:
            self.assertLess(len(items), 500)
            items.append(await asyncio.wait_for(anext(observer), 2))
        self.released(observer)
        return items

    async def ready(self, count=2, *, value=None):
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(*[("fetch", '{"q":"private-' + str(i) + '"}')
                          for i in range(count)]), text_result("private-answer")]),
            tools=[self.fetch(value=value)])
        await self.submit(session)
        return session

    async def test_real_main_batches_activity_then_changed_tools_same_seq(self):
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"one"}'), ("fetch", '{"q":"two"}')),
            text_result("done")]), tools=[self.fetch()])
        observer = session.watch()
        first_seq = session._journal.seq
        self.assertEqual((await anext(observer))["type"], "snapshot")
        self.released(observer)
        await self.submit(session)
        rows = [json.loads(line) for line in
                session._journal.path.read_text().splitlines()]
        calls = []
        reads = []
        session.authorize = lambda access: reads.append(copy.deepcopy(access)) or True
        for row in rows:
            if row["seq"] <= first_seq:
                continue
            activity = await anext(observer)
            self.assertEqual((activity["type"], activity["commitSeq"]),
                             ("activity", row["seq"]))
            self.assertEqual(activity["partials"], [])
            refs = list(dict.fromkeys(change["id"][5:] for change in row["changes"]
                                      if change["id"].startswith("call:")))
            for ref in refs:
                event = await anext(observer)
                self.assertEqual(set(event), FIELDS)
                self.assertEqual((event["type"], event["commitSeq"], event["callRef"]),
                                 ("tool", row["seq"], ref))
                self.assertEqual(event["conversationId"],
                                 session.conversation["conversationId"])
                calls.append(event)
        self.assertTrue(calls)
        self.assertEqual({e["status"] for e in calls}, {"unknown", "completed"})
        self.released(observer)
        self.assertEqual(len(reads), 2 * (len(rows) - first_seq + len(calls)))
        self.assertTrue(all(read == {
            "action": "read", "channel": "chat", "sessionId": session.session_id,
            "principal": PRINCIPAL, "sources": []} for read in reads))
        await observer.aclose()

    async def test_initial_original_order_changed_ids_order_duplicates_and_no_cache(self):
        session = await self.ready(3)
        refs = list(session._calls)
        observer = session.watch()
        snapshot = await anext(observer)
        initial = [await anext(observer) for _ in refs]
        self.assertEqual([e["callRef"] for e in initial], refs)
        self.assertTrue(all(e["commitSeq"] == snapshot["commitSeq"] for e in initial))
        self.released(observer)
        order = [refs[2], refs[0], refs[2]]
        batch = [{"id": "call:" + ref, "value": session._calls[ref]} for ref in order]
        # Journal rejects duplicate physical IDs before a notice can exist.
        with self.assertRaises(ServiceError) as caught:
            session._append(batch)
        self.assertEqual(caught.exception.code, "invalid-change")
        self.released(observer)
        batch = batch[:2]
        session._append(batch)
        seq = session._journal.seq
        self.assertEqual((await anext(observer))["type"], "activity")
        events = [await anext(observer), await anext(observer)]
        self.assertEqual([e["callRef"] for e in events], order[:2])
        self.assertTrue(all(e["commitSeq"] == seq for e in events))
        self.released(observer)
        # Identical updates still generate events; unrelated IDs do not replay calls.
        session._append(batch[:1])
        self.assertEqual((await anext(observer))["type"], "activity")
        self.assertEqual((await anext(observer))["callRef"], refs[2])
        self.released(observer)
        session._append([{"id": "watch-marker", "value": "unrelated"}])
        self.assertEqual((await anext(observer))["type"], "activity")
        self.released(observer)
        await observer.aclose()

    async def test_one_restoration_per_notice_and_runtime_frozen_across_group(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def execute(_context):
            entered.set()
            await release.wait()
            return {"done": True}

        tool = define_tool(name="fetch", description="Fetch.",
                           parameters=FETCH_SCHEMA, execute=execute)
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"held"}')), text_result("done")]), tools=[tool])
        submitted = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        observer = session.watch()
        seq = session._journal.seq
        original_snapshot = session._journal.snapshot
        with mock.patch.object(session._journal, "snapshot",
                               wraps=original_snapshot) as restore:
            snapshot = await anext(observer)
            count = restore.call_count
            self.assertEqual(count, 2)  # complete owner and selected branch path
            session._active_tool_calls.clear()
            with mock.patch.object(watch_module.activity, "_runtime",
                                   side_effect=AssertionError("latest runtime")), \
                    mock.patch.object(session, "activity",
                                      side_effect=AssertionError("public activity")):
                event = await anext(observer)
            self.assertEqual(restore.call_count, count)
        self.assertEqual((snapshot["commitSeq"], event["commitSeq"]), (seq, seq))
        self.assertEqual(event["status"], "running")
        self.released(observer)
        await observer.aclose()
        release.set()
        await submitted.wait()

    async def test_auth_reentry_new_notice_never_interleaves_or_changes_old_tool(self):
        session = await self.ready()
        refs = list(session._calls)
        observer = session.watch()
        original_seq = session._journal.seq
        await anext(observer)
        reads = 0
        update = {**session._calls[refs[1]], "status": "failed",
                  "error": {"code": "cancelled"}}

        def authorize(_access):
            nonlocal reads
            reads += 1
            if reads == 1:
                session._append([{"id": "call:" + refs[1], "value": update}])
            return True

        session.authorize = authorize
        first, second = await anext(observer), await anext(observer)
        self.assertEqual([first["callRef"], second["callRef"]], refs)
        self.assertEqual((first["commitSeq"], second["commitSeq"]),
                         (original_seq, original_seq))
        self.assertEqual(second["status"], "completed")
        activity, changed = await anext(observer), await anext(observer)
        self.assertEqual((activity["type"], changed["type"]), ("activity", "tool"))
        self.assertEqual((activity["commitSeq"], changed["commitSeq"]),
                         (original_seq + 1, original_seq + 1))
        self.assertEqual(changed["status"], "cancelled")
        self.assertEqual(reads, 8)
        self.released(observer)
        await observer.aclose()

    async def test_every_tool_independently_checks_both_current_metadata_reads(self):
        for position in (0, 1):
            for stage in (1, 2):
                for outcome, code, status in (
                        (False, "forbidden", 403),
                        (None, "authorization-unavailable", 503),
                        ("principal", "forbidden", 403),
                        ("close", "session-closed", 503)):
                    with self.subTest(position=position, stage=stage, outcome=outcome):
                        session = await self.ready()
                        observer = session.watch()
                        await anext(observer)
                        if position:
                            self.assertEqual((await anext(observer))["type"], "tool")
                        before = self.unchanged(session)
                        calls = []

                        def authorize(access):
                            calls.append(copy.deepcopy(access))
                            if len(calls) != stage:
                                return True
                            if outcome == "principal":
                                session.principal["id"] = "different"
                            elif outcome == "close":
                                helpers.synchronous(session.close())
                            else:
                                return outcome
                            return True

                        session.authorize = authorize
                        await self.error(code, status, anext(observer))
                        self.assertEqual(len(calls), stage)
                        self.assertTrue(all(call == {
                            "action": "read", "channel": "chat",
                            "sessionId": session.session_id,
                            "principal": PRINCIPAL, "sources": []} for call in calls))
                        self.assertEqual(self.unchanged(session), before)
                        self.released(observer)
                        self.assertFalse(session._watchers)
                        await self.exhausted(observer)

    async def test_aclose_in_each_tool_read_wins_over_same_callback_denial(self):
        session = await self.ready()
        for stage in (1, 2):
            for decision in (True, False, None):
                with self.subTest(stage=stage, decision=decision):
                    session.authorize = lambda _: True
                    observer = session.watch()
                    await anext(observer)
                    reads = 0

                    def authorize(_access):
                        nonlocal reads
                        reads += 1
                        if reads == stage:
                            helpers.synchronous(observer.aclose())
                            return decision
                        return True

                    session.authorize = authorize
                    await self.exhausted(observer)
                    self.assertEqual(reads, stage)
                    self.released(observer)
                    self.assertFalse(session._watchers)

    async def test_whole_notice_budget_release_at_empty_and_last_delivery(self):
        session = await self.ready()
        refs = list(session._calls)
        observer = session.watch()
        await anext(observer)
        self.assertEqual(observer._retained, 1)
        for number in range(31):
            session._append([{"id": "watch-marker", "value": number}])
        self.assertEqual(observer._retained, 32)
        await anext(observer)
        self.assertEqual(observer._retained, 32)  # first tool holds whole group
        await anext(observer)
        self.assertEqual(observer._retained, 31)  # last tool releases immediately
        self.assertIsNone(observer._tools)
        session._append([{"id": "watch-marker", "value": "fits after last tool"}])
        events = await self.drain(observer)
        self.assertEqual(len(events), 32)
        self.assertTrue(all(event["type"] == "activity" for event in events))
        await observer.aclose()
        # A changed group containing only missing refs/scope-excluded calls is
        # equally empty. A real no-call initial snapshot must free its slot now.
        empty = self.create(self.interactive(), FakeProtocol())
        observer = empty.watch()
        await anext(observer)
        self.released(observer)
        for number in range(32):
            empty._append([{"id": "watch-marker", "value": number}])
        self.assertEqual(len(await self.drain(observer)), 32)
        await observer.aclose()
        self.assertEqual(len(refs), 2)

    async def test_overflow_drops_active_cursor_queue_and_never_rejects_business(self):
        session = await self.ready()
        for stage in (1, 2):
            for decision in (True, False, None):
                with self.subTest(stage=stage, decision=decision):
                    session.authorize = lambda _: True
                    observer = session.watch()
                    await anext(observer)
                    for number in range(31):
                        session._append([{"id": "watch-marker", "value": number}])
                    before_seq = session._journal.seq
                    reads = 0

                    def authorize(_access):
                        nonlocal reads
                        reads += 1
                        if reads == stage:
                            session._append([{"id": "watch-marker", "value": "overflow"}])
                            return decision
                        return True

                    session.authorize = authorize
                    await self.error("slow-observer", 503, anext(observer))
                    self.assertEqual(session._journal.seq, before_seq + 1)
                    self.assertEqual(reads, stage)
                    self.released(observer)
                    self.assertFalse(session._watchers)
                    await self.exhausted(observer)
        session.authorize = lambda _: True
        self.assertEqual(session._append([{"id": "watch-marker", "value": "healthy"}]),
                         session._journal.seq)

    async def test_extra_next409_during_tool_read_then_idle_cancellation_unregisters(self):
        session = await self.ready()
        observer = session.watch()
        await anext(observer)
        reentered = []

        def authorize(_access):
            with self.assertRaises(ServiceError) as caught:
                helpers.synchronous(anext(observer))
            reentered.append((caught.exception.code, caught.exception.status))
            return True

        session.authorize = authorize
        self.assertEqual((await anext(observer))["type"], "tool")
        self.assertEqual(reentered, [("invalid-watch-call", 409)] * 2)
        self.assertIn(observer, session._watchers)
        session.authorize = lambda _: True
        await anext(observer)
        self.released(observer)
        pending = asyncio.create_task(anext(observer))
        await asyncio.sleep(0)
        await self.error("invalid-watch-call", 409, anext(observer))
        self.assertFalse(pending.done())
        before = self.unchanged(session)
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.assertEqual(self.unchanged(session), before)
        self.assertFalse(session._watchers)
        self.released(observer)
        await self.exhausted(observer)

    async def test_later_corrupt_tool_does_not_block_activity_or_first_tool(self):
        session = await self.ready()
        refs = list(session._calls)
        # Keep the activity timestamp inputs valid; argsDigest is a tool-only field.
        session._append([{"id": "call:" + refs[1], "value": {
            **session._calls[refs[1]], "argsDigest": "bad"}}])
        observer = session.watch()
        healthy = session.watch()
        self.assertEqual((await anext(observer))["type"], "snapshot")
        self.assertEqual((await anext(observer))["callRef"], refs[0])
        before = self.unchanged(session)
        await self.error("corrupt-session", 503, anext(observer))
        self.released(observer)
        self.assertEqual(self.unchanged(session), before)
        self.assertEqual((await anext(healthy))["type"], "snapshot")
        self.assertEqual((await anext(healthy))["callRef"], refs[0])
        await healthy.aclose()
        # An unexpected projection failure is isolated to this observer too.
        observed = session.watch()
        await anext(observed)
        with mock.patch.object(watch_module._ToolEventCursor, "__next__",
                               side_effect=RuntimeError("projection")):
            await self.error("observation-failed", 503, anext(observed))
        self.released(observed)
        session._append([{"id": "watch-marker", "value": "business remains accepted"}])

    async def test_committed_owner_for_current_notice_cannot_follow_changed_principal(self):
        session = await self.ready()
        observer = session.watch()
        await anext(observer)
        # Mutable latest mirrors cannot replace the fixed committed group owner.
        session._journal.records["session"]["owner"]["id"] = "replacement"
        session.principal["id"] = "replacement"
        await self.error("forbidden", 403, anext(observer))
        self.released(observer)
        session.principal["id"] = PRINCIPAL["id"]
        # A future physical owner change is checked from that notice, even when
        # the selected branch path still carries the previous owner.
        observer = session.watch()
        await self.drain(observer)
        owner_record = copy.deepcopy(session._journal.snapshot()["session"])
        owner_record["owner"]["id"] = "replacement"
        session._append([{"id": "session", "value": owner_record}])
        session.principal["id"] = "replacement"
        await self.error("forbidden", 403, anext(observer))
        self.released(observer)

    async def test_cold_existing_large_tools_metadata_only_without_execution_or_artifact_io(self):
        tool = self.fetch(value={"private-body": "x" * 20000})
        channel = self.interactive(tools=["fetch"])
        protocol = ScriptProtocol([
            tool_result(("fetch", json.dumps({"q": "字" * 25000}))),
            text_result("done")])
        session = self.create(channel, protocol, tools=[tool])
        await self.submit(session)
        call, = session._calls.values()
        self.assertIn("argumentsRef", call["rawArguments"])
        self.assertIn("preparedRef", call["prepared"])
        self.assertIn("artifactRef", call["evidence"])
        cold_protocol = mock.Mock()
        directory = Path(self.temp.name) / "cold-tools"
        path = directory / channel.name / session._journal.path.name
        path.parent.mkdir(parents=True)
        path.write_bytes(session._journal.path.read_bytes())
        cold = self.create(channel, cold_protocol, tools=[tool],
                           data_dir=directory, session_id=session.session_id)
        before = self.unchanged(cold)
        accesses = []
        cold.authorize = lambda access: accesses.append(copy.deepcopy(access)) or True
        with ExitStack() as stack:
            for target in (
                    "solaris_agent.core.tool.evidence.read",
                    "solaris_agent.core.tool.evidence.serialize",
                    "solaris_agent.core.surface.facts.serialize",
                    "solaris_agent.core.tool.arguments.prepare",
                    "solaris_agent.session.session.now",
                    "solaris_agent.util.time.now",
                    "solaris_agent.util.time.call_later",
                    "pathlib.Path.read_bytes", "pathlib.Path.read_text"):
                stack.enter_context(mock.patch(target, side_effect=AssertionError(target)))
            for target in ("_append", "recover", "resolve_credential",
                           "_check_tool"):
                stack.enter_context(mock.patch.object(
                    cold, target, side_effect=AssertionError(target)))
            stack.enter_context(mock.patch.object(
                tool, "parse", side_effect=AssertionError("tool.parse")))
            stack.enter_context(mock.patch.object(
                tool, "execute", side_effect=AssertionError("tool.execute")))
            observer = cold.watch()
            snapshot = await anext(observer)
            event = await anext(observer)
            self.assertEqual(event["status"], "completed")
            self.assertIsNone(event["argsDigest"])
            self.assertEqual(event["commitSeq"], snapshot["commitSeq"])
            self.released(observer)
            await observer.aclose()
        self.assertEqual(len(accesses), 4)
        self.assertTrue(all(access["sources"] == [] and "tool" not in access
                            and "model" not in access for access in accesses))
        self.assertEqual(set(event), FIELDS)
        self.assertNotIn("private", json.dumps(event))
        cold_protocol.stream.assert_not_called()
        self.assertEqual(self.unchanged(cold), before)

    async def test_group_tool_consumption_performs_no_second_snapshot_or_json_body_work(self):
        session = await self.ready(value={"private": "字" * 2000})
        observer = session.watch()
        await anext(observer)
        with ExitStack() as stack:
            for target in ("json.loads", "json.dumps",
                           "solaris_agent.core.surface.facts.serialize",
                           "solaris_agent.core.tool.evidence.serialize",
                           "solaris_agent.core.tool.evidence.read",
                           "solaris_agent.core.tool.arguments.prepare"):
                stack.enter_context(mock.patch(target, side_effect=AssertionError(target)))
            stack.enter_context(mock.patch.object(session._journal, "snapshot",
                                                 side_effect=AssertionError("recapture")))
            events = [await anext(observer), await anext(observer)]
        self.assertTrue(all(event["status"] == "completed" for event in events))
        self.released(observer)
        await observer.aclose()

    async def test_real_child_workflow_scope_and_frozen_branch_path(self):
        parent = Lane([create_call("child"), observe_child(), text_result("done")])
        child = Lane([tool_result(("end", '{"answer":"child"}'))])
        session = self.create(self.interactive(delegation=DELEGATION),
                              RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}))
        await self.submit(session)
        child_record = next(value for key, value in session._journal.records.items()
                            if key.startswith("conversation:child:"))
        observed = session.watch(conversation_id=child_record["conversationId"])
        initial = await self.drain(observed)
        self.assertEqual([event["type"] for event in initial], ["snapshot", "tool"])
        self.assertEqual(initial[1]["name"], "end")
        self.assertEqual(initial[1]["conversationId"], child_record["conversationId"])
        self.assertEqual(initial[1]["turnId"], child_record["turnId"])
        main_ref = next(ref for ref, call in session._calls.items()
                        if call["name"] == "conversation_create")
        child_ref = initial[1]["callRef"]
        session._append([{"id": "call:" + ref, "value": session._calls[ref]}
                        for ref in (main_ref, child_ref)])
        activity, tool = await anext(observed), await anext(observed)
        self.assertEqual((activity["type"], tool["callRef"]), ("activity", child_ref))
        self.released(observed)
        session._append([{"id": "call:" + main_ref, "value": session._calls[main_ref]}])
        self.assertEqual((await anext(observed))["type"], "activity")
        self.released(observed)
        start = session.safe_points()["items"][0]
        session.rewind(operation_id="watch-fork", point_id=start["pointId"],
                       expected_head=session.view()["branch"])
        # The old watch still follows its original fixed path, including child.
        item = await anext(observed)
        self.assertEqual(item["conversations"], initial[0]["conversations"])
        self.released(observed)
        await observed.aclose()
        with self.assertRaises(ServiceError):
            await anext(session.watch(conversation_id=child_record["conversationId"]))

        async def investigate(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        flow = self.create(self.program(investigate), ScriptProtocol([
            tool_result(("end", '{"answer":"done"}'))]))
        observed = flow.watch()
        await anext(observed)
        await self.submit(flow)
        events = await self.drain(observed)
        tools = [event for event in events if event["type"] == "tool"]
        self.assertTrue(tools)
        root, = flow.activity()["conversations"]
        self.assertTrue(all(event["conversationId"] == root["conversationId"]
                            and event["turnId"] == root["turnId"] for event in tools))
        self.assertEqual(tools[-1]["status"], "completed")
        for index, event in enumerate(events):
            if event["type"] == "tool":
                previous = events[index - 1]
                self.assertEqual(previous["commitSeq"], event["commitSeq"])
                self.assertEqual(previous["type"], "activity")
        await observed.aclose()

    async def test_loop_tools_only_original_visible_round_and_old_scope_not_rebound(self):
        clock = FakeClock()
        time_util.use_clock(clock)

        async def investigate(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        loop = self.create(self.program(investigate, kind="loop"), Lane([
            tool_result(("end", '{"answer":"one"}')),
            tool_result(("end", '{"answer":"two"}'))]))
        observed = loop.watch()
        await anext(observed)
        await self.submit(loop, "first")
        first = await self.drain(observed)
        first_tools = [event for event in first if event["type"] == "tool"]
        self.assertTrue(first_tools)
        cid = first_tools[0]["conversationId"]
        scoped = loop.watch(conversation_id=cid)
        initial = await self.drain(scoped)
        self.assertEqual([event["type"] for event in initial], ["snapshot", "tool"])
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await loop.when_idle()
        second = await self.drain(observed)
        second_tools = [event for event in second if event["type"] == "tool"]
        self.assertTrue(second_tools)
        self.assertTrue(all(event["conversationId"] != cid for event in second_tools))
        self.assertTrue({event["turnId"] for event in first_tools}.isdisjoint(
            {event["turnId"] for event in second_tools}))
        await self.error("conversation-not-found", 404, anext(scoped))
        self.released(scoped)
        current = loop.watch()
        current_events = await self.drain(current)
        self.assertEqual([event["type"] for event in current_events], ["snapshot", "tool"])
        self.assertEqual(current_events[1]["callRef"], second_tools[-1]["callRef"])
        await current.aclose()
        await observed.aclose()

    async def test_real_child_dispatch_batches_follow_its_original_scope(self):
        gate = asyncio.Event()
        parent = Lane([create_call("child"), observe_child(), text_result("done")])
        child = Lane([(gate, tool_result(("end", '{"answer":"child"}')))])
        session = self.create(self.interactive(delegation=DELEGATION),
                              RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}))
        submitted = await session.submit(request_id="owner", content="go")
        await self.until(lambda: parent.streams == 2 and child.streams == 1)
        record = next(value for key, value in session._journal.records.items()
                      if key.startswith("conversation:child:"))
        cid = record["conversationId"]
        observer = session.watch(conversation_id=cid)
        self.assertEqual((await anext(observer))["type"], "snapshot")
        self.released(observer)
        gate.set()
        self.assertEqual((await submitted.wait())["status"], "completed")
        await session.when_idle()
        events = await self.drain(observer)
        tools = [event for event in events if event["type"] == "tool"]
        self.assertTrue(tools)
        self.assertEqual(tools[-1]["status"], "completed")
        self.assertTrue(all(event["name"] == "end"
                            and event["conversationId"] == cid
                            and event["turnId"] == record["turnId"] for event in tools))
        for index, event in enumerate(events):
            if event["type"] == "tool":
                self.assertEqual(events[index - 1]["type"], "activity")
                self.assertEqual(events[index - 1]["commitSeq"], event["commitSeq"])
        await observer.aclose()

    async def test_recovered_root_lifecycle_never_renames_old_tool_cid(self):
        async def investigate(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        gate = asyncio.Event()
        parent = Lane([create_call("child"), observe_child(),
                       (gate, tool_result(("end", '{"answer":"lost"}')))])
        child = Lane([tool_result(("end", '{"answer":"child"}'))])
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: content,
            advance=investigate, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, delegation=DELEGATION)
        session = self.create(channel, RouterProtocol({"Probe.": parent,
                                                       CHILD_MARKER: child}))
        await session.submit(request_id="r1", content="go")
        await self.until(lambda: parent.streams == 3)
        root = next(row for row in session.activity()["conversations"]
                    if row["generation"] == 0)
        cold = self.cold_copy(session, channel, ScriptProtocol([
            tool_result(("end", '{"answer":"recovered"}'))]))
        observer = cold.watch()
        old_scope = cold.watch(conversation_id=root["conversationId"])
        initial = await self.drain(observer)
        old = await self.drain(old_scope)
        old_tools = [event for event in old if event["type"] == "tool"]
        self.assertTrue(old_tools)
        self.assertTrue(all(event["conversationId"] == root["conversationId"]
                            for event in old_tools))
        old_refs = {event["callRef"] for event in old_tools}
        self.assertTrue(cold.recover())
        self.assertEqual((await cold._submissions["r1"].wait())["status"], "completed")
        await cold.when_idle()
        events = await self.drain(observer)
        replacement = next(row for row in cold.activity()["conversations"]
                           if row["generation"] == 0)
        self.assertNotEqual(replacement["conversationId"], root["conversationId"])
        tools = [event for event in events if event["type"] == "tool"]
        self.assertTrue(tools)
        for event in tools:
            if event["callRef"] in old_refs:
                self.assertEqual(event["conversationId"], root["conversationId"])
            if event["conversationId"] == replacement["conversationId"]:
                self.assertNotIn(event["callRef"], old_refs)
        self.assertTrue(any(event["conversationId"] == replacement["conversationId"]
                            for event in tools))
        # Old-scope queued groups may still be delivered before the replacement
        # notice, but they must retain the old identity and eventually end404.
        while True:
            try:
                event = await asyncio.wait_for(anext(old_scope), 2)
            except ServiceError as error:
                self.assertEqual((error.code, error.status),
                                 ("conversation-not-found", 404))
                break
            if event["type"] == "tool":
                self.assertEqual(event["conversationId"], root["conversationId"])
            else:
                self.assertEqual([row["conversationId"] for row in event["conversations"]],
                                 [root["conversationId"]])
        self.assertTrue(initial)
        self.released(old_scope)
        await observer.aclose()

    async def test_real_rejected_batch_does_not_enqueue_or_disturb_current_group(self):
        session = await self.ready()
        observer = session.watch()
        await anext(observer)
        first = await anext(observer)
        before = self.unchanged(session)
        retained = observer._retained
        for batch in ([{"id": "bad/id", "value": 1}],
                      [{"id": "large", "value": "x" * (1024 * 1024)}]):
            with self.assertRaises(ServiceError):
                session._append(batch)
        request_key = next(key for key in session._journal.records
                           if key.startswith("request:"))
        request = session._journal.records[request_key]
        body = "x" * 10000
        with mock.patch.object(response_storage, "_write_body",
                               side_effect=ServiceError("storage-failed", 503)):
            with self.assertRaises(ServiceError):
                session._append([{"id": request_key, "value": {
                    **request, "result": {"text": body, "stop": "stop",
                                          "blocks": [{"type": "text", "text": body}]}}}])
        self.assertEqual(self.unchanged(session), before)
        self.assertEqual(observer._retained, retained)
        self.assertFalse(observer._queue)
        second = await anext(observer)
        self.assertEqual(first["commitSeq"], second["commitSeq"])
        self.released(observer)
        with mock.patch.object(journal_module.os, "fsync", side_effect=OSError("refused")):
            with self.assertRaises(ServiceError):
                session._append([{"id": "watch-marker", "value": 1}])
        self.assertEqual(session._journal.seq, before[1])
        self.released(observer)
        await observer.aclose()


if __name__ == "__main__":
    unittest.main()
