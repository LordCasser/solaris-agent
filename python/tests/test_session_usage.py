"""Public numeric usage: physical snapshots, execution scope and current read."""

import asyncio
import copy
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.core.tool import evidence
from solaris_agent.util import time as time_util

from .fakes import FakeProtocol, PRINCIPAL, PROVIDER
from .test_compaction_trigger import (MATERIAL, PROVIDER as SMALL_PROVIDER,
                                      ScriptedProtocol, TOOL_TEXT,
                                      _investigation_script)
from .test_delegation import (CHILD_MARKER, DELEGATION, END_SCHEMA,
                              PARENT_MARKER, Lane, RouterProtocol, create_call,
                              message_call, observe_child, text_result,
                              tool_result)
from .test_loop import FakeClock
from .test_workflow import FETCH_SCHEMA, ScriptProtocol


class MeteredProtocol:
    """Add an explicit, final measurement to each real scripted dispatch."""

    def __init__(self, protocol, values=None):
        self.protocol = protocol
        self.values = {"input": 10, "output": 2} if values is None else values

    def stream(self, request):
        return self._stream(self.protocol.stream(request))

    async def _stream(self, stream):
        yield {"type": "usage", "usage": self.values,
               "finalFields": list(self.values)}
        async for event in stream:
            yield event


def synchronous(coroutine):
    """Reenter a public async API whose admission has no await boundary."""
    try:
        coroutine.send(None)
    except StopIteration as result:
        return result.value
    raise AssertionError("expected a synchronous admission")


class SessionUsageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="solaris-session-usage-")
        self.servers = []
        self.previous_clock = time_util.clock()

    async def asyncTearDown(self):
        try:
            for server in self.servers:
                await server.close()
        finally:
            time_util.use_clock(self.previous_clock)
            self.temp.cleanup()

    def create(self, channel, protocol, *, tools=(), providers=None,
               data_dir=None, session_id=None):
        server = create_agent_server(
            data_dir=data_dir or Path(self.temp.name) / str(len(self.servers)),
            channels=[channel], providers=providers or [PROVIDER],
            registered_tools=tools, protocol=protocol,
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret")
        self.servers.append(server)
        return server.create_session(channel=channel.name,
                                     session_id=session_id or str(uuid4()),
                                     principal=dict(PRINCIPAL))

    def generation(self):
        return define_generation_channel(
            name="gen", version="1", model="prov/text", instructions="Answer.")

    def interactive(self, *, delegation=None, tools=None, model="prov/text"):
        return define_interactive_channel(
            name="chat", version="1", model=model,
            instructions=PARENT_MARKER, delegation=delegation, tools=tools)

    def program(self, advance, *, kind="workflow", tools=None):
        options = dict(
            name="flow", version="1", initial=lambda content: content,
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA, "tools": tools},
                "direct": {"model": "prov/text", "instructions": "Answer."}}})
        if kind == "loop":
            return define_loop_channel(interval_ms=3600000, **options)
        return define_workflow_channel(**options)

    def assert_error(self, code, status, call):
        with self.assertRaises(ServiceError) as caught:
            call()
        self.assertEqual((caught.exception.code, caught.exception.status),
                         (code, status))

    def unchanged(self, session):
        return (session._journal.path.read_bytes(), session._journal.seq,
                session._journal.snapshot(),
                copy.deepcopy(session._inputs), copy.deepcopy(session._turns))

    def assert_partition(self, view):
        for dimension in ("byModel", "byOrigin", "byPurpose"):
            self.assertEqual(sum(row["usage"]["attempts"]
                                 for row in view[dimension]),
                             view["totals"]["attempts"])
            self.assertEqual(sum(row["usage"]["tokens"]["input"]["observed"]
                                 for row in view[dimension]),
                             view["totals"]["tokens"]["input"]["observed"])

    async def test_generation_zero_unknown_and_confirmed_failure(self):
        class Truncated:
            def stream(self, _request):
                return self.events()

            async def events(self):
                yield {"type": "usage", "usage": {"input": 7},
                       "finalFields": ["input"]}

        cases = [(MeteredProtocol(FakeProtocol(), {"input": 0, "output": 0}),
                  "completed", 0, 0, 1),
                 (FakeProtocol(), "completed", None, None, 0),
                 (Truncated(), "failed", 7, None, 1)]
        for protocol, status, inputs, total, final in cases:
            with self.subTest(status=status, inputs=inputs):
                session = self.create(self.generation(), protocol)
                self.assertEqual(session.usage()["totals"]["attempts"], 0)
                submission = await session.submit(request_id="r1", content="go")
                self.assertEqual((await submission.wait())["status"], status)
                before = self.unchanged(session)
                view = session.usage(request_id="r1")
                tokens = view["totals"]["tokens"]
                self.assertEqual(tokens["input"]["observed"], inputs)
                self.assertEqual(tokens["input"]["finalAttempts"], final)
                self.assertEqual(tokens["total"], total)
                self.assertEqual(view["totals"]["attempts"], 1)
                self.assertEqual(view["byOrigin"][0]["origin"], "generation")
                self.assertEqual(self.unchanged(session), before)

    async def test_steer_members_share_children_and_sender_ask_after_rewind(self):
        gate = asyncio.Event()
        parent = Lane([(gate, create_call("a")), observe_child(),
                       message_call("ask", "what did you find"),
                       text_result("done")])
        child = Lane([tool_result(("end", '{"answer":"found"}')),
                      text_result("ask reply")])
        router = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self.create(self.interactive(delegation=DELEGATION),
                              MeteredProtocol(router))
        start = session.safe_points()["items"][0]
        owner = await session.submit(request_id="owner", content="go")
        # The driver's first frozen request must be held before steer arrives.
        for _ in range(100):
            if parent.streams:
                break
            await asyncio.sleep(0)
        self.assertEqual(parent.streams, 1)
        steer = await session.submit(request_id="steer", content="focus",
                                     mode="steer")
        self.assertEqual(session.usage(request_id="steer")["totals"]["attempts"], 0)
        gate.set()
        self.assertEqual((await owner.wait())["status"], "completed")
        self.assertEqual(await steer.wait(), await owner.wait())
        await session.when_idle()
        view = session.usage(request_id="steer")
        self.assertEqual(view["totals"]["attempts"], 6)
        self.assertEqual(view["totals"], session.usage(request_id="owner")["totals"])
        self.assertEqual(view["totals"], session.usage()["totals"])
        self.assertEqual({row["purpose"]: row["usage"]["attempts"]
                          for row in view["byPurpose"]}, {"answer": 5, "ask": 1})
        self.assert_partition(view)
        child_record = next(value for key, value in session._journal.records.items()
                            if key.startswith("conversation:child:"))
        for reference in ("conversation:main", child_record["key"],
                          child_record["conversationId"]):
            self.assert_error("usage-scope-not-found", 404,
                              lambda: session.usage(request_id="steer",
                                                    investigation_ref=reference))
        session.rewind(operation_id="rewind", point_id=start["pointId"],
                       expected_head=session.view()["branch"])
        self.assertEqual(session.usage()["totals"], view["totals"])
        self.assertEqual(session.usage(request_id="steer")["totals"], view["totals"])
        next_input = await session.submit(request_id="later", content="new branch")
        # No script left: even the new failed dispatch is one more physical fact.
        await next_input.wait()
        self.assertEqual(session.usage()["totals"]["attempts"], 7)
        self.assertEqual(session.usage(request_id="steer")["totals"], view["totals"])

    async def test_unbound_queued_and_discarded_inputs_are_empty(self):
        from .fakes import PendingProtocol

        protocol = PendingProtocol()
        session = self.create(self.interactive(), protocol)
        await session.submit(request_id="owner", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        queued = await session.submit(request_id="queued", content="later")
        self.assertEqual(session.usage(request_id="queued")["totals"]["tokens"]["total"], 0)
        await session.cancel()
        self.assertEqual((await queued.wait())["status"], "discarded")
        self.assertEqual(session.usage(request_id="queued")["totals"]["attempts"], 0)
        self.assertEqual(protocol.calls, 1)

    async def test_workflow_direct_root_and_summary_keep_original_owner(self):
        async def advance(_state, ctx):
            await ctx.request("direct", "direct", "material")
            result = await ctx.investigate("scan", "probe", MATERIAL)
            ctx.finish(result)

        fetch = define_tool(name="fetch", description="Fetch.",
                            parameters=FETCH_SCHEMA,
                            execute=lambda _context: TOOL_TEXT)
        protocol = ScriptedProtocol(["direct", *_investigation_script()])
        session = self.create(self.program(advance, tools=["fetch"]),
                              MeteredProtocol(protocol), tools=[fetch],
                              providers=[SMALL_PROVIDER])
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual(await submission.wait(),
                         {"status": "completed", "output": {"answer": "found"}})
        root = "conversation:investigation:scan"
        view = session.usage(request_id="r1", investigation_ref=root)
        self.assertEqual(view["totals"]["attempts"], 5)
        self.assertEqual(view["totals"]["tokens"]["total"], 60)
        self.assertEqual({row["purpose"]: row["usage"]["attempts"]
                          for row in view["byPurpose"]},
                         {"answer": 4, "summary": 1})
        self.assertEqual(session.usage(request_id="r1")["totals"]["attempts"], 6)
        self.assert_partition(view)
        self.assert_error("usage-scope-not-found", 404,
                          lambda: session.usage(request_id="r1",
                                                investigation_ref="scan"))

    async def test_program_root_includes_descendants_and_sender_ask_only(self):
        async def advance(_state, ctx):
            await ctx.investigate("a", "probe", "first")
            ctx.finish(await ctx.investigate("b", "probe", "second"))

        parent = Lane([create_call("child"), observe_child(),
                       message_call("ask", "report"),
                       tool_result(("end", '{"answer":"a"}')),
                       tool_result(("end", '{"answer":"b"}'))])
        child = Lane([tool_result(("end", '{"answer":"child"}')),
                      text_result("ask reply")])
        router = RouterProtocol({"Probe.": parent, CHILD_MARKER: child})
        provider = copy.deepcopy(PROVIDER)
        provider["models"].append({**provider["models"][0], "id": "worker"})
        declaration = copy.deepcopy(DELEGATION)
        declaration["targets"]["probe"]["model"] = "prov/worker"
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: content,
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, delegation=declaration)
        session = self.create(channel, MeteredProtocol(router),
                              providers=[provider])
        submission = await session.submit(request_id="r1", content="go")
        self.assertEqual((await submission.wait())["status"], "completed")
        root = session.usage(request_id="r1",
                             investigation_ref="conversation:investigation:a")
        sibling = session.usage(request_id="r1",
                                investigation_ref="conversation:investigation:b")
        self.assertEqual(root["totals"]["attempts"], 6)
        self.assertEqual(sibling["totals"]["attempts"], 1)
        self.assertEqual(session.usage(request_id="r1")["totals"]["attempts"], 7)
        self.assertEqual({row["model"]: row["usage"]["attempts"]
                          for row in root["byModel"]},
                         {"prov/text": 4, "prov/worker": 2})
        self.assertEqual({row["purpose"]: row["usage"]["attempts"]
                          for row in root["byPurpose"]},
                         {"answer": 5, "ask": 1})
        self.assert_partition(root)
        child_record = next(value for key, value in session._journal.records.items()
                            if key.startswith("conversation:child:"))
        for reference in (child_record["key"], child_record["conversationId"], "a"):
            self.assert_error("usage-scope-not-found", 404, lambda: session.usage(
                request_id="r1", investigation_ref=reference))

    async def test_recovery_rebuilds_root_without_losing_old_child_or_ask(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        gate = asyncio.Event()
        parent = Lane([create_call("child"), observe_child(),
                       message_call("ask", "report"),
                       (gate, tool_result(("end", '{"answer":"lost"}')))])
        child = Lane([tool_result(("end", '{"answer":"child"}')),
                      text_result("ask reply")])
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: content,
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, delegation=DELEGATION)
        router = RouterProtocol({"Probe.": parent, CHILD_MARKER: child})
        session = self.create(channel, MeteredProtocol(router))
        await session.submit(request_id="r1", content="go")
        for _ in range(200):
            if parent.streams == 4:
                break
            await asyncio.sleep(0)
        self.assertEqual(parent.streams, 4)
        root_key = "conversation:investigation:scan"
        old_root = copy.deepcopy(session._journal.records[root_key])
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        protocol = ScriptProtocol([tool_result(("end", '{"answer":"recovered"}'))])
        cold = self.create(channel, MeteredProtocol(protocol), data_dir=directory,
                           session_id=session.session_id)
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(cold.usage(request_id="r1")["totals"]["attempts"], 6)
        self.assertTrue(cold.recover())
        result = await cold._submissions["r1"].wait()
        self.assertEqual(result, {"status": "completed",
                                  "output": {"answer": "recovered"}})
        new_root = cold._journal.records[root_key]
        self.assertNotEqual(old_root["conversationId"], new_root["conversationId"])
        self.assertNotEqual(old_root["turnId"], new_root["turnId"])
        descendant = next(value for key, value in cold._journal.records.items()
                          if key.startswith("conversation:child:"))
        self.assertEqual(descendant["parent"]["conversationId"], old_root["conversationId"])
        view = cold.usage(request_id="r1", investigation_ref=root_key)
        self.assertEqual(view["totals"]["attempts"], 7)
        self.assertEqual(view["totals"], cold.usage(request_id="r1")["totals"])
        self.assertEqual(view["totals"], cold.usage()["totals"])
        self.assertEqual({row["purpose"]: row["usage"]["attempts"]
                          for row in view["byPurpose"]}, {"answer": 6, "ask": 1})

    async def test_reentrant_rewind_keeps_original_usage_commit(self):
        session = self.create(self.interactive(), MeteredProtocol(FakeProtocol()))
        point = session.safe_points()["items"][0]
        submission = await session.submit(request_id="r1", content="go")
        await submission.wait()
        await session.when_idle()
        before = session.usage()
        expected_head = session.view()["branch"]
        switched = False

        def authorize(access):
            nonlocal switched
            if access.get("sources") == [] and not switched:
                switched = True
                session.rewind(operation_id="read-rewind",
                               point_id=point["pointId"],
                               expected_head=expected_head)
            return True

        session.authorize = authorize
        self.assertEqual(session.usage(), before)
        self.assertTrue(switched)
        self.assertGreater(session._journal.seq, before["snapshot"]["commitSeq"])

    async def test_loop_equal_local_names_are_bound_to_original_round(self):
        clock = FakeClock()
        time_util.use_clock(clock)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))

        protocol = ScriptProtocol([
            tool_result(("end", '{"answer":"one"}')),
            tool_result(("end", '{"answer":"two"}'))])
        session = self.create(self.program(advance, kind="loop"),
                              MeteredProtocol(protocol))
        first = await session.submit(request_id="first", content="go")
        await first.wait()
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await session.when_idle()
        second = next(request_id for request_id in session._inputs
                      if request_id != "first")
        for request_id, round_number in (("first", 1), (second, 2)):
            reference = f"conversation:investigation:r{round_number}:scan"
            view = session.usage(request_id=request_id,
                                 investigation_ref=reference)
            self.assertEqual(view["totals"]["attempts"], 1)
            self.assertEqual(view["byOrigin"][0]["origin"], "loop-round")
        self.assertEqual(session.usage()["totals"]["attempts"], 2)
        self.assert_error("usage-scope-not-found", 404, lambda: session.usage(
            request_id="first", investigation_ref="conversation:investigation:r2:scan"))

    async def test_authorization_reentrant_submit_cannot_change_snapshot(self):
        protocol = FakeProtocol()
        session = self.create(self.interactive(), MeteredProtocol(protocol))
        before_seq = session._journal.seq
        calls = []
        admitted = []

        def authorize(access):
            calls.append(copy.deepcopy(access))
            if len(calls) == 1:
                admitted.append(synchronous(session.submit(request_id="new", content="go")))
            return True

        session.authorize = authorize
        view = session.usage()
        self.assertEqual(view["snapshot"], {"commitSeq": before_seq})
        self.assertEqual(view["totals"]["attempts"], 0)
        self.assertGreater(session._journal.seq, before_seq)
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
        session.authorize = lambda _access: True
        await admitted[0].wait()
        self.assertEqual(session.usage()["totals"]["attempts"], 1)

    async def test_reentrant_attempt_update_keeps_fixed_numbers_and_seq(self):
        session = self.create(self.generation(), MeteredProtocol(FakeProtocol()))
        submission = await session.submit(request_id="r1", content="go")
        await submission.wait()
        before = session.usage()
        key, attempt = next((key, value) for key, value in session._journal.records.items()
                            if key.startswith("attempt:"))
        reads = 0

        def authorize(_access):
            nonlocal reads
            reads += 1
            if reads == 1:
                session._journal.append([{"id": key, "value": {
                    **attempt, "usage": {"input": 99, "output": 1}}}])
            return True

        session.authorize = authorize
        self.assertEqual(session.usage(), before)
        self.assertEqual(reads, 2)
        self.assertEqual(session.usage()["totals"]["tokens"]["total"], 100)

    async def test_second_read_denial_unknown_and_lifecycle_withhold_delivery(self):
        for outcome, code, status in ((False, "forbidden", 403),
                                      (None, "authorization-unavailable", 503),
                                      ("closing", "session-closed", 503),
                                      ("closed", "session-closed", 503),
                                      ("principal", "forbidden", 403)):
            with self.subTest(outcome=outcome):
                session = self.create(self.generation(), FakeProtocol())
                before = self.unchanged(session)
                reads = 0

                def authorize(_access):
                    nonlocal reads
                    reads += 1
                    if reads == 1:
                        return True
                    if outcome == "closing":
                        session._closing = True
                    elif outcome == "closed":
                        synchronous(session.close())
                    elif outcome == "principal":
                        session.principal["id"] = "someone-else"
                    else:
                        return outcome
                    return True

                session.authorize = authorize
                self.assert_error(code, status, session.usage)
                self.assertEqual(reads, 2)
                self.assertEqual(self.unchanged(session), before)

    async def test_initial_denial_closed_scope_and_corrupt_owner_are_read_only(self):
        session = self.create(self.generation(), FakeProtocol())
        before = self.unchanged(session)
        for result, code, status in ((False, "forbidden", 403),
                                     (None, "authorization-unavailable", 503)):
            session.authorize = lambda _access: result
            self.assert_error(code, status, session.usage)
            self.assertEqual(self.unchanged(session), before)
        session.authorize = lambda _access: True
        for options in ({"request_id": ""}, {"request_id": []},
                        {"investigation_ref": "root"}):
            self.assert_error("invalid-usage-scope", 400,
                              lambda: session.usage(**options))
        self.assert_error("usage-scope-not-found", 404,
                          lambda: session.usage(request_id="absent"))
        original = session._journal.records["session"]
        session._journal.append([{"id": "session", "value": {**original, "owner": {}}}])
        corrupt = self.unchanged(session)
        self.assert_error("corrupt-session", 503, session.usage)
        self.assertEqual(self.unchanged(session), corrupt)
        session._journal.close()
        session.authorize = mock.Mock(side_effect=AssertionError("closed read"))
        self.assert_error("session-closed", 503, session.usage)
        session.authorize.assert_not_called()

    async def test_cold_read_needs_no_old_model_artifact_or_execution_hooks(self):
        fetch = define_tool(name="fetch", description="Fetch.",
                            parameters=FETCH_SCHEMA,
                            execute=lambda _context: {"data": "x" * 9000})
        script = ScriptProtocol([tool_result(("fetch", '{"q":"go"}')),
                                 text_result("done")])
        session = self.create(self.interactive(tools=["fetch"]),
                              MeteredProtocol(script), tools=[fetch])
        submission = await session.submit(request_id="r1", content="go")
        await submission.wait()
        expected = session.usage()
        directory = session._journal.path.parent.parent
        artifacts = list(evidence.artifacts_dir(session).iterdir())
        self.assertTrue(artifacts)
        for artifact in artifacts:
            artifact.unlink()
        await self.servers[-1].close()
        provider = copy.deepcopy(PROVIDER)
        provider["models"][0]["id"] = "replacement"
        protocol = mock.Mock()
        cold = self.create(self.interactive(model="prov/replacement"), protocol,
                           providers=[provider], data_dir=directory,
                           session_id=session.session_id)
        before = self.unchanged(cold)
        with mock.patch.object(cold, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(cold, "recover", side_effect=AssertionError), \
                mock.patch.object(evidence, "read", side_effect=AssertionError):
            self.assertEqual(cold.usage(), expected)
        protocol.stream.assert_not_called()
        self.assertEqual(expected["byModel"][0]["model"], "prov/text")
        self.assertEqual(self.unchanged(cold), before)
