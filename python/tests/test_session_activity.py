"""Real Session activity reads, fixed runtime and current read qualification."""

import asyncio
import copy
import unittest
from pathlib import Path
from unittest import mock

from solaris_agent import (define_tool, define_workflow_channel)
from solaris_agent.core.tool import evidence
from solaris_agent.util import time as time_util

from . import test_session_usage as helpers
from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL
from .test_compaction_trigger import (MATERIAL, PROVIDER as SMALL_PROVIDER,
                                      ScriptedProtocol, TOOL_TEXT,
                                      _investigation_script)
from .test_delegation import (CHILD_MARKER, DELEGATION, END_SCHEMA,
                              PARENT_MARKER, Lane, RouterProtocol, create_call,
                              observe_child, text_result, tool_result)
from .test_loop import FakeClock
from .test_workflow import FETCH_SCHEMA, ScriptProtocol


class SessionActivityTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    generation = helpers.SessionUsageTests.generation
    interactive = helpers.SessionUsageTests.interactive
    program = helpers.SessionUsageTests.program
    assert_error = helpers.SessionUsageTests.assert_error
    unchanged = helpers.SessionUsageTests.unchanged

    async def until(self, predicate):
        async def wait():
            while not predicate():
                await asyncio.sleep(0)
        await asyncio.wait_for(wait(), 2)

    def cold_copy(self, session, channel, protocol):
        """Open a real committed crash prefix with no local runtime handles."""
        directory = Path(self.temp.name) / ("cold-" + str(len(self.servers)))
        path = directory / channel.name / session._journal.path.name
        path.parent.mkdir(parents=True)
        path.write_bytes(session._journal.path.read_bytes())
        return self.create(channel, protocol, data_dir=directory,
                           session_id=session.session_id)

    async def test_generation_direct_running_completed_and_cancelled(self):
        protocol = PendingProtocol()
        session = self.create(self.generation(), protocol)
        self.assertEqual(session.activity(), {
            "sessionId": session.session_id, "commitSeq": session._journal.seq,
            "conversations": [], "requests": []})
        submission = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        before = self.unchanged(session)
        view = session.activity()
        self.assertEqual(view["conversations"], [])
        self.assertEqual(len(view["requests"]), 1)
        request = view["requests"][0]
        self.assertEqual({k: v for k, v in request.items() if k != "requestRef"}, {
            "origin": "generation", "purpose": "answer", "status": "running",
            "conversationId": None})
        self.assertNotIn("partials", view)
        self.assertEqual(self.unchanged(session), before)
        protocol.release.set()
        await submission.wait()
        self.assertEqual(session.activity()["requests"][0]["status"], "completed")

        session = self.create(self.generation(), PendingProtocol())
        await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        await session.cancel()
        self.assertEqual(session.activity()["requests"][0]["status"], "cancelled")

    async def test_main_idle_model_terminal_and_cold_unknown_are_read_only(self):
        protocol = PendingProtocol()
        channel = self.interactive()
        session = self.create(channel, protocol)
        idle = session.activity()["conversations"][0]
        self.assertEqual((idle["turnId"], idle["status"], idle["activity"],
                          idle["modelCalls"], idle["toolCalls"]),
                         (None, "idle", "idle", 0, 0))
        self.assertIsNone(idle["lastEventAt"])
        submission = await session.submit(request_id="owner", content="secret")
        await asyncio.wait_for(protocol.started.wait(), 2)
        live = session.activity()
        row = live["conversations"][0]
        self.assertEqual((row["status"], row["activity"], row["modelCalls"]),
                         ("working", "model", 1))
        self.assertEqual(live["requests"][0]["conversationId"], row["conversationId"])
        cold_protocol = mock.Mock()
        cold = self.cold_copy(session, channel, cold_protocol)
        before = self.unchanged(cold)
        with mock.patch.object(cold, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(cold, "recover", side_effect=AssertionError), \
                mock.patch.object(evidence, "read", side_effect=AssertionError):
            view = cold.activity()
        self.assertEqual(view["requests"][0]["status"], "unknown")
        self.assertEqual((view["conversations"][0]["status"],
                          view["conversations"][0]["activity"]),
                         ("blocked", "waiting"))
        cold_protocol.stream.assert_not_called()
        self.assertEqual(self.unchanged(cold), before)
        protocol.release.set()
        await submission.wait()
        await session.when_idle()
        done = session.activity()["conversations"][0]
        self.assertEqual((done["status"], done["activity"]), ("completed", "idle"))
        await self.servers[0].close()
        self.assert_error("session-closed", 503, session.activity)
        reopened = self.create(channel, mock.Mock(),
                               data_dir=session._journal.path.parent.parent,
                               session_id=session.session_id)
        self.assertEqual(reopened.activity()["conversations"][0], done)
        reopened.protocol.stream.assert_not_called()

    async def test_failed_attempt_remains_failed_and_blocked_has_no_driver(self):
        class Truncated:
            async def stream(self, _request):
                yield {"type": "usage", "usage": {"input": 7}}

        session = self.create(self.interactive(), Truncated())
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait())["status"], "failed")
        view = session.activity()
        self.assertEqual(view["requests"][0]["status"], "failed")
        self.assertEqual((view["conversations"][0]["status"],
                          view["conversations"][0]["activity"]), ("failed", "idle"))

        session = self.create(self.interactive(), FakeProtocol())
        session.authorize = lambda access: None if access["action"] == "execute" else True
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait())["status"], "blocked")
        await session.when_idle()
        before = self.unchanged(session)
        row = session.activity()["conversations"][0]
        self.assertEqual((row["status"], row["activity"]), ("blocked", "waiting"))
        self.assertEqual(session.protocol.calls, 0)
        self.assertEqual(self.unchanged(session), before)

    async def test_ordinary_held_tool_and_coordination_wait_report_real_activity(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def execute(_context):
            entered.set()
            await release.wait()
            return {"value": "private"}

        tool = define_tool(name="fetch", description="Fetch", parameters=FETCH_SCHEMA,
                           sources=["private-source"], execute=execute)
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"private arguments"}')),
            text_result("done")]), tools=[tool])
        submitted = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        calls = []
        session.authorize = lambda access: calls.append(copy.deepcopy(access)) or True
        before = self.unchanged(session)
        view = session.activity()
        row = view["conversations"][0]
        self.assertEqual((row["status"], row["activity"], row["modelCalls"],
                          row["toolCalls"]), ("working", "tool", 1, 1))
        self.assertEqual(view["requests"][0]["status"], "completed")
        self.assertTrue(all(access["sources"] == [] and "tool" not in access
                            for access in calls))
        self.assertEqual(self.unchanged(session), before)
        release.set()
        await submitted.wait()

        child_gate = asyncio.Event()
        parent = Lane([create_call("child"), observe_child(), text_result("done")])
        child = Lane([(child_gate, tool_result(("end", '{"answer":"child"}')))])
        router = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self.create(self.interactive(delegation=DELEGATION), router)
        submitted = await session.submit(request_id="r1", content="go")
        await self.until(lambda: len(session._active_tool_calls) == 1
                         and child.streams == 1)
        view = session.activity()
        root = next(row for row in view["conversations"] if row["generation"] == 0)
        descendant = next(row for row in view["conversations"] if row["generation"] == 1)
        self.assertEqual((root["status"], root["activity"], root["modelCalls"],
                          root["toolCalls"]), ("working", "waiting", 2, 2))
        self.assertEqual((descendant["status"], descendant["activity"]),
                         ("working", "model"))
        self.assertEqual(descendant["parentConversationId"], root["conversationId"])
        scoped = session.activity(conversation_id=descendant["conversationId"])
        self.assertEqual(scoped["conversations"], [descendant])
        self.assertTrue(all(r["conversationId"] == descendant["conversationId"]
                            for r in scoped["requests"]))
        await session.cancel()
        self.assertTrue(all(row["status"] == "cancelled" and row["activity"] == "idle"
                            for row in session.activity()["conversations"]))

    async def test_parallel_roots_child_and_public_investigation_usage_chain(self):
        child_gate, other_gate = asyncio.Event(), asyncio.Event()

        async def advance(_state, ctx):
            results = await asyncio.gather(ctx.investigate("a", "one", "a"),
                                           ctx.investigate("b", "two", "b"))
            ctx.finish(results)

        channel = define_workflow_channel(
            name="parallel", version="1", initial=lambda content: content,
            advance=advance, execute={"configurations": {
                "one": {"model": "prov/text", "instructions": "Root one.",
                        "end": END_SCHEMA},
                "two": {"model": "prov/text", "instructions": "Root two.",
                        "end": END_SCHEMA}}}, delegation=DELEGATION)
        one = Lane([create_call("child"), observe_child(),
                    tool_result(("end", '{"answer":"a"}'))])
        two = Lane([(other_gate, tool_result(("end", '{"answer":"b"}')))])
        child = Lane([(child_gate, tool_result(("end", '{"answer":"child"}')))])
        protocol = RouterProtocol({"Root one.": one, "Root two.": two,
                                   CHILD_MARKER: child})
        session = self.create(channel, protocol)
        submitted = await session.submit(request_id="r1", content="go")
        await self.until(lambda: one.streams == 2 and two.streams == 1
                         and child.streams == 1 and session._active_tool_calls)
        before = self.unchanged(session)
        view = session.activity()
        roots = [r for r in view["conversations"] if r["generation"] == 0]
        descendant = next(r for r in view["conversations"] if r["generation"] == 1)
        self.assertEqual(len(roots), 2)
        parent = next(r for r in roots
                      if r["conversationId"] == descendant["parentConversationId"])
        sibling = next(r for r in roots if r is not parent)
        self.assertEqual((parent["status"], parent["activity"], parent["modelCalls"],
                          parent["toolCalls"]), ("working", "waiting", 2, 2))
        self.assertEqual((sibling["status"], sibling["activity"], sibling["modelCalls"]),
                         ("working", "model", 1))
        self.assertEqual((descendant["status"], descendant["activity"],
                          descendant["modelCalls"]), ("working", "model", 1))
        self.assertNotIn("investigationRef", descendant)
        self.assertEqual(session.usage(request_id="r1", investigation_ref=
                                       parent["investigationRef"])["totals"]["attempts"], 3)
        self.assertEqual(session.usage(request_id="r1", investigation_ref=
                                       sibling["investigationRef"])["totals"]["attempts"], 1)
        self.assertEqual(self.unchanged(session), before)
        child_gate.set()
        other_gate.set()
        self.assertEqual((await submitted.wait())["status"], "completed")
        rows = session.activity()["conversations"]
        self.assertTrue(all(r["status"] == "completed" and r["activity"] == "idle"
                            for r in rows))

    async def test_summary_attempt_counts_and_direct_workflow_identity(self):
        async def advance(_state, ctx):
            await ctx.request("direct", "direct", "material")
            ctx.finish(await ctx.investigate("scan", "probe", MATERIAL))

        fetch = define_tool(name="fetch", description="Fetch.",
                            parameters=FETCH_SCHEMA, execute=lambda _: TOOL_TEXT)
        session = self.create(self.program(advance, tools=["fetch"]),
                              ScriptedProtocol(["direct", *_investigation_script()]),
                              tools=[fetch], providers=[SMALL_PROVIDER])
        submitted = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submitted.wait())["status"], "completed")
        view = session.activity()
        root = view["conversations"][0]
        self.assertEqual(root["modelCalls"], 5)
        self.assertEqual(session.usage(request_id="r1", investigation_ref=
                                       root["investigationRef"])["totals"]["attempts"], 5)
        self.assertEqual(len([r for r in view["requests"]
                              if r["purpose"] == "summary"]), 1)
        direct = [r for r in view["requests"] if r["conversationId"] is None]
        self.assertEqual(len(direct), 1)
        scoped = session.activity(conversation_id=root["conversationId"])
        # The frozen pre-compaction source is visible even though replacement
        # dispatch owns its attempt; request rows and modelCalls differ here.
        self.assertEqual(len(scoped["requests"]), 6)
        self.assertEqual(sum(r["status"] == "pending"
                             for r in scoped["requests"]), 1)
        self.assertNotIn(direct[0], scoped["requests"])

    async def test_loop_selects_active_then_latest_admitted_round(self):
        clock = FakeClock()
        time_util.use_clock(clock)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        gate = asyncio.Event()
        lane = Lane([tool_result(("end", '{"answer":"one"}')),
                     (gate, tool_result(("end", '{"answer":"two"}')))])
        session = self.create(self.program(advance, kind="loop"), lane)
        submitted = await session.submit(request_id="first", content="go")
        await submitted.wait()
        first = session.activity()
        old_id = first["conversations"][0]["conversationId"]
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await self.until(lambda: lane.streams == 2)
        active = session.activity()
        self.assertEqual(len(active["conversations"]), 1)
        row = active["conversations"][0]
        self.assertNotEqual(row["conversationId"], old_id)
        self.assertEqual((row["status"], row["activity"]), ("working", "model"))
        self.assertEqual(len(active["requests"]), 1)
        self.assert_error("conversation-not-found", 404,
                          lambda: session.activity(conversation_id=old_id))
        gate.set()
        await session.when_idle()
        self.assertEqual(session.activity()["conversations"][0]["status"], "completed")
        self.assertEqual(len(session.activity()["requests"]), 1)
        self.assertEqual(session.usage()["totals"]["attempts"], 2)

    async def test_rewind_and_explicit_head_exclude_sibling_requests(self):
        session = self.create(self.interactive(), FakeProtocol())
        start = session.safe_points()["items"][0]
        first = await session.submit(request_id="a", content="a")
        await first.wait()
        await session.when_idle()
        branch_a = session.view()["branch"]
        a = session.activity()
        session.rewind(operation_id="fork", point_id=start["pointId"],
                       expected_head=branch_a)
        self.assertEqual(session.activity()["requests"], [])
        second = await session.submit(request_id="b", content="b")
        await second.wait()
        await session.when_idle()
        b = session.activity()
        self.assertEqual(len(b["requests"]), 1)
        old = session.activity(branch_id=branch_a["branchId"], head=branch_a["head"])
        self.assertEqual(old["requests"], a["requests"])
        self.assertEqual(old["conversations"], a["conversations"])
        self.assertNotEqual(b["requests"][0]["requestRef"], a["requests"][0]["requestRef"])
        self.assertEqual(session.activity(head=start["nodeId"])["requests"], [])

    async def test_reentrant_submit_rewind_and_view_keep_fixed_boundary(self):
        session = self.create(self.interactive(), FakeProtocol())
        expected = session.activity()
        calls, admitted = [], []

        def authorize(access):
            calls.append(copy.deepcopy(access))
            if len(calls) == 1:
                admitted.append(helpers.synchronous(
                    session.submit(request_id="new", content="go")))
            return True

        session.authorize = authorize
        self.assertEqual(session.activity(), expected)
        # F12:第一次 read 回调里重入的新 ID submit 记录自己的 submit 门。
        self.assertEqual(calls, [{"action": "read", "channel": "chat",
                                 "sessionId": session.session_id,
                                 "principal": PRINCIPAL, "sources": []},
                                {"action": "submit", "channel": "chat",
                                 "sessionId": session.session_id,
                                 "principal": PRINCIPAL},
                                {"action": "read", "channel": "chat",
                                 "sessionId": session.session_id,
                                 "principal": PRINCIPAL, "sources": []}])
        session.authorize = lambda _: True
        await admitted[0].wait()
        await session.when_idle()
        expected = session.activity()
        point = session.safe_points()["items"][0]
        branch = session.view()["branch"]
        switched = False

        def rewind(access):
            nonlocal switched
            if access.get("sources") == [] and not switched:
                switched = True
                session.rewind(operation_id="callback", point_id=point["pointId"],
                               expected_head=branch)
            return True

        session.authorize = rewind
        self.assertEqual(session.activity(), expected)
        self.assertTrue(switched)
        in_callback = False
        views = []

        def reentrant_view(access):
            nonlocal in_callback
            if not in_callback:
                in_callback = True
                views.append(session.view())
                in_callback = False
            return True

        session.authorize = reentrant_view
        self.assertEqual(session.activity()["requests"], [])
        self.assertEqual(len(views), 2)

    async def test_second_read_denial_unknown_close_and_identity_withhold_delivery(self):
        for outcome, code, status in ((False, "forbidden", 403),
                                      (None, "authorization-unavailable", 503),
                                      ("close", "session-closed", 503),
                                      ("identity", "forbidden", 403)):
            for stage in (1, 2):
                with self.subTest(outcome=outcome, stage=stage):
                    session = self.create(self.generation(), FakeProtocol())
                    before = self.unchanged(session)
                    reads = 0

                    def authorize(_access):
                        nonlocal reads
                        reads += 1
                        if reads != stage:
                            return True
                        if outcome == "close":
                            helpers.synchronous(session.close())
                        elif outcome == "identity":
                            session.principal["id"] = "different"
                        else:
                            return outcome
                        return True

                    session.authorize = authorize
                    self.assert_error(code, status, session.activity)
                    self.assertEqual(reads, stage)
                    self.assertEqual(self.unchanged(session), before)

    async def test_scope_errors_and_fixed_persistent_owner(self):
        session = self.create(self.interactive(), FakeProtocol())
        before = self.unchanged(session)
        for options, code in (({"conversation_id": ""}, "invalid-activity-scope"),
                              ({"conversation_id": []}, "invalid-activity-scope"),
                              ({"branch_id": ""}, "invalid-branch-id"),
                              ({"head": ""}, "invalid-head"),
                              ({"branch_id": "absent"}, "invalid-branch-id"),
                              ({"head": "absent"}, "invalid-head")):
            self.assert_error(code, 400, lambda: session.activity(**options))
        self.assert_error("conversation-not-found", 404,
                          lambda: session.activity(conversation_id="absent"))
        self.assertEqual(self.unchanged(session), before)
        for channel in (self.generation(), self.program(lambda _s, ctx: ctx.finish({}),
                                                       kind="loop")):
            other = self.create(channel, FakeProtocol())
            for options in ({"branch_id": "x"}, {"head": "x"}):
                self.assert_error("unsupported-capability", 400,
                                  lambda: other.activity(**options))
        # Editing the mutable mirror cannot change the committed owner used by read.
        session._journal.records["session"]["owner"]["id"] = "replacement"
        session.principal["id"] = "replacement"
        self.assert_error("forbidden", 403, session.activity)

    async def test_runtime_is_copied_before_read_callback(self):
        session = self.create(self.interactive(), PendingProtocol())
        await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        expected = session.activity()
        observations = session._attempt_observations
        reads = 0

        def authorize(_access):
            nonlocal reads
            reads += 1
            if reads == 1:
                session._attempt_observations = {}
            return True

        session.authorize = authorize
        self.assertEqual(session.activity(), expected)
        session._attempt_observations = observations

    async def test_recovered_root_replacement_keeps_old_request_conversation(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        gate = asyncio.Event()
        parent = Lane([create_call("child"), observe_child(),
                       (gate, tool_result(("end", '{"answer":"lost"}')))])
        child = Lane([tool_result(("end", '{"answer":"child"}'))])
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: content,
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, delegation=DELEGATION)
        session = self.create(channel, RouterProtocol({"Probe.": parent,
                                                        CHILD_MARKER: child}))
        await session.submit(request_id="r1", content="go")
        await self.until(lambda: parent.streams == 3)
        original = session.activity()
        root = next(row for row in original["conversations"] if row["generation"] == 0)
        descendant = next(row for row in original["conversations"] if row["generation"] == 1)
        old_requests = {row["requestRef"] for row in original["requests"]
                        if row["conversationId"] == root["conversationId"]}
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        protocol = ScriptProtocol([tool_result(("end", '{"answer":"recovered"}'))])
        cold = self.create(channel, protocol, data_dir=directory,
                           session_id=session.session_id)
        before = self.unchanged(cold)
        cold_view = cold.activity()
        self.assertTrue(all(row["status"] != "working"
                            for row in cold_view["conversations"]))
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(self.unchanged(cold), before)
        self.assertTrue(cold.recover())
        self.assertEqual((await cold._submissions["r1"].wait())["status"], "completed")
        view = cold.activity()
        replacement = next(row for row in view["conversations"] if row["generation"] == 0)
        preserved = next(row for row in view["conversations"] if row["generation"] == 1)
        self.assertNotEqual(replacement["conversationId"], root["conversationId"])
        self.assertNotEqual(replacement["turnId"], root["turnId"])
        self.assertEqual(preserved["parentConversationId"], root["conversationId"])
        self.assertEqual(preserved["conversationId"], descendant["conversationId"])
        self.assertEqual({row["conversationId"] for row in view["requests"]
                          if row["requestRef"] in old_requests}, {root["conversationId"]})
        self.assert_error("conversation-not-found", 404, lambda: cold.activity(
            conversation_id=root["conversationId"]))
        self.assertEqual(cold.usage(request_id="r1", investigation_ref=
                                   replacement["investigationRef"])["totals"]["attempts"], 5)

    async def test_root_and_child_need_live_matching_tasks(self):
        child_gate = asyncio.Event()

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: content,
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, delegation=DELEGATION)
        parent = Lane([create_call("child"), observe_child()])
        child = Lane([(child_gate, tool_result(("end", '{"answer":"child"}')))])
        session = self.create(channel, RouterProtocol({"Probe.": parent,
                                                        CHILD_MARKER: child}))
        await session.submit(request_id="r1", content="go")
        await self.until(lambda: parent.streams == 2 and child.streams == 1
                         and session._active_tool_calls)
        carrier = next(iter(session._children.values()))
        # A replayed carrier without an actual task cannot establish working.
        with mock.patch.object(session._submissions["r1"], "_task", None), \
                mock.patch.object(carrier, "task", None):
            self.assertTrue(all(row["status"] == "blocked"
                                for row in session.activity()["conversations"]))
        # Matching task alone cannot transfer activity to a different lifecycle.
        root_carrier = next(iter(session._investigations.values()))
        with mock.patch.object(root_carrier, "turn_id", "different"):
            root = next(row for row in session.activity()["conversations"]
                        if row["generation"] == 0)
            self.assertEqual(root["status"], "blocked")
        child_record = {**carrier.conversation, "conversationId": "different"}
        with mock.patch.object(carrier, "conversation", child_record):
            row = next(row for row in session.activity()["conversations"]
                       if row["generation"] == 1)
            self.assertEqual(row["status"], "blocked")
        await session.cancel()

    async def test_workflow_conversation_scope_uses_selected_path(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        session = self.create(self.program(advance), ScriptProtocol([
            tool_result(("end", '{"answer":"a"}')),
            tool_result(("end", '{"answer":"b"}'))]))
        submitted = await session.submit(request_id="a", content="go")
        await submitted.wait()
        await session.when_idle()
        original = session.activity()
        root = original["conversations"][0]
        branch = session.view()["branch"]
        start = session.safe_points()["items"][0]
        session.rewind(operation_id="fork", point_id=start["pointId"],
                       expected_head=branch)
        continued = await session.continue_workflow(
            request_id="b", branch_id=session.view()["branch"]["branchId"])
        self.assertEqual((await continued.wait())["status"], "completed")
        await session.when_idle()
        current = session.activity()
        self.assertNotEqual(current["conversations"][0]["conversationId"],
                            root["conversationId"])
        self.assert_error("conversation-not-found", 404, lambda: session.activity(
            conversation_id=root["conversationId"]))
        fixed = session.activity(conversation_id=root["conversationId"],
                                 branch_id=branch["branchId"], head=branch["head"])
        self.assertEqual(fixed["conversations"], original["conversations"])
        self.assertEqual(fixed["requests"], original["requests"])

    async def test_older_active_retry_never_makes_latest_pending_running(self):
        session = self.create(self.generation(), PendingProtocol())
        await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        view = session.activity()
        ref = view["requests"][0]["requestRef"]
        # A new registered retry can coexist with an abandoned old stream. This
        # precise identity regression supplements real dispatch tests above.
        session._append([{"id": "attempt:" + ref + ":2", "value": {
            "number": 2, "status": "pending"}}])
        self.assertEqual(session.activity()["requests"][0]["status"], "unknown")
        session._attempt_observations[(ref, 2)] = mock.Mock(active=True)
        self.assertEqual(session.activity()["requests"][0]["status"], "running")
        del session._attempt_observations[(ref, 2)]
