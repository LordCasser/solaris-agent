"""Public original InputView capture and current material read checks."""

import asyncio
import copy
import unittest
from unittest import mock

from solaris_agent import define_generation_channel, define_tool
from solaris_agent.core.tool import evidence
from solaris_agent.util import time as time_util

from . import test_session_usage as helpers
from .fakes import FakeProtocol, PendingProtocol
from .test_input_projection import TwoStepProtocol
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child, text_result, tool_result)
from .test_loop import FakeClock
from .test_workflow import FETCH_SCHEMA, ScriptProtocol

ROOT = "conversation:investigation:scan"


class SessionFindInputTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    interactive = helpers.SessionUsageTests.interactive
    generation = helpers.SessionUsageTests.generation
    program = helpers.SessionUsageTests.program
    assert_error = helpers.SessionUsageTests.assert_error
    unchanged = helpers.SessionUsageTests.unchanged

    async def submit(self, session, request_id="r1"):
        submitted = await session.submit(request_id=request_id, content="private input")
        result = await submitted.wait()
        await session.when_idle()
        return result

    def tool(self, *, large=False):
        return define_tool(name="fetch", description="Original material.",
                           parameters=FETCH_SCHEMA, sources=["original-source"],
                           parse=(lambda value: {**value, "pad": "x" * 70000})
                           if large else None,
                           execute=lambda _: {"secret": True})

    async def fetch_session(self, *, large=False):
        tool = self.tool(large=large)
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"original"}')), text_result("output")]), tools=[tool])
        await self.submit(session)
        return session, tool

    async def until(self, predicate):
        async def wait():
            while not predicate():
                await asyncio.sleep(0)
        await asyncio.wait_for(wait(), 3)

    def boundary(self, session, identifier, terminal=True):
        versions = session._journal.versions(identifier)
        seq = next(seq for seq, value in versions
                   if not terminal or value.get("status") in
                   ("completed", "failed", "cancelled", "discarded"))
        return next(value["nodeId"] for key, value in session._journal.records.items()
                    if key.startswith("node:") and value["seq"] == seq)

    def progress_fixture(self, session, details):
        """Reader fixture only: commit a legal checkpoint with saved progress.

        The business progress writer is a separately delegated increment.
        """
        value = {**session._workflow, "progress": copy.deepcopy(details)}
        batch = [{"id": "workflow", "value": value}]
        session._append(batch)
        session._apply_batch(batch)

    async def test_generation_accepted_generating_validating_and_terminal(self):
        observed = []
        holder = {}
        def validate(text, content):
            session = holder["session"]
            before = self.unchanged(session)
            observed.append(session.find_input("r1"))
            self.assertEqual(self.unchanged(session), before)
            self.assertEqual(content, "private input")
            return {"text": text}
        channel = define_generation_channel(
            name="gen", version="original-version", model="prov/text",
            instructions="Answer.", read_output=validate)
        protocol = PendingProtocol()
        session = self.create(channel, protocol)
        holder["session"] = session
        submitted = await session.submit(request_id="r1", content="private input")
        accepted = session.find_input("r1")
        self.assertEqual((accepted["status"], accepted["progress"]),
                         ("accepted", {"phase": "accepted"}))
        await asyncio.wait_for(protocol.started.wait(), 2)
        generating = session.find_input("r1")
        self.assertEqual((generating["status"], generating["progress"]),
                         ("working", {"phase": "generating"}))
        protocol.release.set()
        result = await submitted.wait()
        self.assertEqual(observed[0]["progress"], {"phase": "validating"})
        self.assertNotIn("output", observed[0])
        before = self.unchanged(session)
        view = session.find_input("r1")
        self.assertEqual((view["status"], view["output"]), (result["status"], result["output"]))
        self.assertEqual(view["contentVersion"], "original-version")
        self.assertNotIn("content", view)
        self.assertNotIn("historyHead", view)
        self.assertEqual(self.unchanged(session), before)

    async def test_generation_business_failure_differs_from_protocol_success(self):
        seen = []
        holder = {}
        def invalid(_text, _content):
            seen.append(holder["session"].find_input("r1"))
            raise ValueError("invalid business output")
        channel = define_generation_channel(name="gen", version="1", model="prov/text",
                                             instructions="Answer.", read_output=invalid)
        session = self.create(channel, FakeProtocol())
        holder["session"] = session
        result = await self.submit(session)
        view = session.find_input("r1")
        self.assertEqual(seen[0]["progress"]["phase"], "validating")
        self.assertEqual((view["status"], view["error"]["code"]), ("failed", "invalid-output"))
        self.assertEqual(result["status"], "failed")
        self.assertTrue(any(value.get("status") == "succeeded"
                            for key, value in session._journal.records.items()
                            if key.startswith("attempt:")))
        self.assertNotIn("output", view)

    async def test_unknown_syntax_authorization_and_committed_content_version(self):
        session = self.create(self.generation(), FakeProtocol())
        await self.submit(session)
        for value in (None, [], {}, True, 1, "", ".", "bad/id", "x" * 129):
            self.assert_error("invalid-request-id", 400, lambda: session.find_input(value))
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            reads = []
            session.authorize = lambda access: reads.append(copy.deepcopy(access)) or decision
            for rid in ("r1", "unknown"):
                self.assert_error(code, status, lambda: session.find_input(rid))
            self.assertEqual(len(reads), 2)
            self.assertTrue(all(access["sources"] == [] and "tool" not in access for access in reads))
        session.authorize = lambda _: True
        self.assertIsNone(session.find_input("unknown"))
        session.channel.version = "new-deployment"
        self.assertEqual(session.find_input("r1")["contentVersion"], "1")
        original = session._journal.snapshot()["session"]
        for version in (None, "", 3, False, []):
            record = {**original, "contentVersion": version}
            if version is None:
                record.pop("contentVersion")
            session._journal.append([{"id": "session", "value": record}])
            self.assert_error("corrupt-session", 503, lambda: session.find_input("r1"))
            self.assertIsNone(session.find_input("unknown"))
        session._journal.close()
        session.authorize = mock.Mock(side_effect=AssertionError)
        self.assert_error("session-closed", 503, lambda: session.find_input("r1"))
        session.authorize.assert_not_called()

    async def test_interactive_queue_steer_claim_shared_result_and_original_heads(self):
        protocol = TwoStepProtocol()
        session = self.create(self.interactive(), protocol)
        original = await session.submit(request_id="owner", content="private input")
        await asyncio.wait_for(protocol.started.wait(), 2)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        queued = await session.submit(request_id="queued", content="next")
        pending = session.find_input("steer")
        self.assertEqual((pending["delivery"], pending["progress"]),
                         ("queued", {"phase": "queued"}))
        self.assertEqual(pending["historyHead"], self.boundary(session, "input:steer", False))
        self.assertNotIn("turnId", pending)
        protocol.release.set()
        await asyncio.wait_for(protocol.second_started.wait(), 2)
        shared = session.find_input("steer")
        owner = session.find_input("owner")
        self.assertEqual((shared["turnId"], shared["delivery"], shared["progress"]),
                         (owner["turnId"], "included", {"phase": "conversation"}))
        self.assertIsNone(session._submissions["steer"]._task)
        self.assertEqual(shared["status"], "working")
        await session.cancel()
        await original.wait()
        await steer.wait()
        await queued.wait()
        for rid in ("owner", "steer"):
            final = session.find_input(rid)
            self.assertEqual((final["status"], final["cancelRequested"]), ("cancelled", True))
            self.assertEqual(final["historyHead"], self.boundary(session, "turn:" + owner["turnId"]))
        discarded = session.find_input("queued")
        self.assertEqual((discarded["status"], discarded["delivery"]), ("discarded", "discarded"))
        self.assertEqual(discarded["historyHead"], self.boundary(session, "input:queued"))
        self.assertEqual(discarded["error"]["code"], "cancelled")

    async def test_shared_completion_and_exact_terminal_history_messages_survive_later_turn_and_rewind(self):
        gate = asyncio.Event()
        parent = Lane([(gate, text_result("first")), text_result("shared done"),
                       text_result("later"), text_result("branch B")])
        session = self.create(self.interactive(), parent)
        start = session.safe_points()["items"][0]
        owner = await session.submit(request_id="owner", content="private input")
        await self.until(lambda: parent.streams == 1)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        gate.set()
        await owner.wait()
        await steer.wait()
        await session.when_idle()
        first = session.find_input("owner")
        shared = session.find_input("steer")
        self.assertEqual((shared["turnId"], shared["output"], shared["historyHead"]),
                         (first["turnId"], first["output"], first["historyHead"]))
        messages = session.messages(branch_id=first["branchId"], head=first["historyHead"])
        await self.submit(session, "later")
        self.assertEqual(session.find_input("owner")["historyHead"], first["historyHead"])
        session.rewind(operation_id="fork", point_id=start["pointId"], expected_head=session.view()["branch"])
        await self.submit(session, "B")
        after = session.find_input("owner")
        self.assertEqual((after["branchId"], after["historyHead"], after["output"]),
                         (first["branchId"], first["historyHead"], first["output"]))
        fixed = session.messages(branch_id=after["branchId"], head=after["historyHead"])
        self.assertEqual(fixed["messages"], messages["messages"])
        self.assertEqual(after["commitSeq"], session._journal.seq)
        self.assertNotIn("later", [message.get("content") for message in fixed["messages"]])

    async def test_cold_unfinished_input_and_queued_stay_blocked_without_callbacks(self):
        session = self.create(self.interactive(), PendingProtocol())
        await session.submit(request_id="owner", content="private input")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        await session.submit(request_id="queued", content="next")
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        channel = self.interactive()
        protocol = mock.Mock()
        cold = self.create(channel, protocol, data_dir=directory, session_id=session.session_id)
        before = self.unchanged(cold)
        with mock.patch.object(cold, "recover", side_effect=AssertionError), \
                mock.patch.object(cold, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(channel, "read_output", side_effect=AssertionError):
            view = cold.find_input("owner")
            queued = cold.find_input("queued")
        self.assertEqual((view["status"], view["progress"]), ("blocked", {"phase": "blocked"}))
        self.assertEqual((queued["status"], queued["progress"]), ("accepted", {"phase": "queued"}))
        self.assertEqual(self.unchanged(cold), before)
        protocol.stream.assert_not_called()

    async def test_persistently_blocked_generation_keeps_error_and_original_deadline(self):
        session = self.create(self.generation(), FakeProtocol())
        session.authorize = lambda access: None if access["action"] == "execute" else True
        self.assertEqual((await self.submit(session))["status"], "blocked")
        before = self.unchanged(session)
        view = session.find_input("r1")
        self.assertEqual((view["status"], view["error"]["code"]),
                         ("blocked", "authorization-unavailable"))
        self.assertFalse(view["cancelRequested"])
        self.assertEqual(session.protocol.calls, 0)
        self.assertEqual(self.unchanged(session), before)

    async def test_interactive_original_materials_include_consumed_previous_turn_not_later_tool(self):
        tool = self.tool()
        protocol = ScriptProtocol([tool_result(("fetch", '{"q":"prefix"}')),
                                   text_result("first"), text_result("second"),
                                   tool_result(("fetch", '{"q":"later"}')), text_result("third")])
        session = self.create(self.interactive(tools=["fetch"]), protocol, tools=[tool])
        await self.submit(session, "prefix")
        await self.submit(session, "target")
        await self.submit(session, "later")
        reads = []
        def authorize(access):
            reads.append(copy.deepcopy(access))
            return access.get("tool", {}).get("arguments", {}).get("q") != "later"
        session.authorize = authorize
        before = self.unchanged(session)
        self.assertEqual(session.find_input("target")["output"], "second")
        self.assertEqual({access["tool"]["arguments"]["q"] for access in reads if "tool" in access}, {"prefix"})
        self.assertEqual(self.unchanged(session), before)
        session.authorize = lambda access: access.get("sources") != ["original-source"]
        self.assert_error("forbidden", 403, lambda: session.find_input("target"))

    async def test_metadata_only_working_and_queued_do_not_read_tools_or_later_terminal(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def execute(_context):
            entered.set()
            await release.wait()
            return {"done": True}
        tool = define_tool(name="fetch", description="Source.", parameters=FETCH_SCHEMA,
                           sources=["original-source"], execute=execute)
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"work"}')), text_result("done")]), tools=[tool])
        await session.submit(request_id="owner", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        await session.submit(request_id="queued", content="next")
        reads = []
        session.authorize = lambda access: reads.append(copy.deepcopy(access)) or ("tool" not in access)
        self.assertEqual(session.find_input("owner")["status"], "working")
        self.assertEqual(session.find_input("queued")["delivery"], "queued")
        self.assertTrue(all("tool" not in access for access in reads))
        await session.cancel()
        turn = session._turns[session._inputs["owner"]["turnId"]]
        # A legal error record with details is a reader fixture, not new writer behavior.
        session._append([{"id": "turn:" + turn["turnId"], "value": {
            **turn, "status": "failed", "code": "test", "details": False}}])
        # First terminal boundary intentionally remains the original cancelled
        # fact; it cannot be replaced by a later rewritten terminal.
        self.assertEqual(session.find_input("owner")["status"], "cancelled")

    async def test_error_details_and_falsey_workflow_progress_still_require_material(self):
        for details in (None, False):
            with self.subTest(details=details):
                holder = {}
                async def advance(_state, ctx):
                    await ctx.investigate("scan", "probe", "work")
                    self.progress_fixture(holder["session"], details)
                    ctx.finish("done")
                session = self.create(self.program(advance, tools=["fetch"]), ScriptProtocol([
                    tool_result(("fetch", '{"q":"work"}')),
                    tool_result(("end", '{"answer":"done"}'))]), tools=[self.tool()])
                holder["session"] = session
                await self.submit(session)
                self.assertIs(session.find_input("r1")["progress"]["details"], details)
                session.authorize = lambda access: access.get("sources") != ["original-source"]
                self.assert_error("forbidden", 403, lambda: session.find_input("r1"))
        gate = asyncio.Event()
        lane = Lane([tool_result(("fetch", '{"q":"error material"}')),
                     (gate, text_result("later"))])
        session = self.create(self.interactive(tools=["fetch"]), lane, tools=[self.tool()])
        await session.submit(request_id="r1", content="go")
        await self.until(lambda: lane.streams == 2)
        record = session._inputs["r1"]
        turn = session._turns[record["turnId"]]
        # Reader fixture: legitimate first terminal record containing falsey
        # error details. No new error/progress writer is implemented here.
        failed = {**turn, "status": "failed", "code": "fixture", "details": False}
        batch = [{"id": "turn:" + turn["turnId"], "value": failed}]
        session._append(batch)
        session._apply_batch(batch)
        self.assertIs(session.find_input("r1")["error"]["details"], False)
        session.authorize = lambda access: access.get("sources") != ["original-source"]
        self.assert_error("forbidden", 403, lambda: session.find_input("r1"))

    async def test_original_sources_ref_gate_missing_map_and_registry_removal(self):
        session, tool = await self.fetch_session(large=True)
        expected = session.find_input("r1")
        tool.sources = ["new-source"]
        session.tools.clear()
        accesses = []
        session.authorize = lambda access: accesses.append(copy.deepcopy(access)) or True
        self.assertEqual(session.find_input("r1"), expected)
        self.assertTrue(any(access.get("sources") == ["original-source"] and "tool" not in access
                            for access in accesses))
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            session.authorize = lambda access: decision if access.get("sources") else True
            with mock.patch.object(evidence, "read", side_effect=AssertionError):
                self.assert_error(code, status, lambda: session.find_input("r1"))
        session.authorize = lambda _: True
        # Missing original map in the fixed result prefix must not become [].
        record = session._journal.snapshot()["session"]
        record.pop("toolSources")
        # Write the damaged source map before a new result so it belongs to its prefix.
        session._append([{"id": "session", "value": record}])
        session.protocol = ScriptProtocol([text_result("later")])
        await self.submit(session, "later")
        self.assert_error("authorization-unavailable", 503, lambda: session.find_input("later"))

    async def test_final_metadata_material_revoke_principal_close_and_immutable_owner(self):
        for stage in ("metadata-first", "metadata-final", "producer-final"):
            for outcome, code, status in ((False, "forbidden", 403),
                                          (None, "authorization-unavailable", 503),
                                          ("principal", "forbidden", 403),
                                          ("close", "session-closed", 503)):
                with self.subTest(stage=stage, outcome=outcome):
                    session, _tool = await self.fetch_session()
                    metadata = producers = 0
                    def authorize(access):
                        nonlocal metadata, producers
                        if "tool" in access:
                            producers += 1
                            chosen = stage == "producer-final" and producers == 2
                        else:
                            metadata += 1
                            chosen = (stage == "metadata-first" and metadata == 1
                                      or stage == "metadata-final" and metadata == 2)
                        if chosen:
                            if outcome == "principal":
                                session.principal["id"] = "other"
                            elif outcome == "close":
                                helpers.synchronous(session.close())
                            else:
                                return outcome
                        return True
                    session.authorize = authorize
                    before = self.unchanged(session)
                    self.assert_error(code, status, lambda: session.find_input("r1"))
                    self.assertEqual(self.unchanged(session), before)
        session, _tool = await self.fetch_session()
        session._journal.records["session"]["owner"]["id"] = "replacement"
        session.principal["id"] = "replacement"
        self.assert_error("forbidden", 403, lambda: session.find_input("r1"))

    async def test_reentrant_submit_rewind_preserves_original_capture_and_materials(self):
        session, _tool = await self.fetch_session()
        expected = session.find_input("r1")
        branch = session.view()["branch"]
        start = session.safe_points()["items"][0]
        switched = False
        admitted = []
        def authorize(_access):
            nonlocal switched
            if not switched:
                switched = True
                session.rewind(operation_id="callback", point_id=start["pointId"], expected_head=branch)
                admitted.append(helpers.synchronous(session.submit(request_id="new", content="new")))
            return True
        session.authorize = authorize
        self.assertEqual(session.find_input("r1"), expected)
        session.authorize = lambda _: True
        await admitted[0].wait()
        final = session.find_input("r1")
        self.assertEqual((final["historyHead"], final["output"]),
                         (expected["historyHead"], expected["output"]))

    async def test_open_workflow_capture_ignores_reentrant_checkpoint_and_runtime_change(self):
        entered, release = asyncio.Event(), asyncio.Event()
        holder = {}
        async def advance(_state, ctx):
            self.progress_fixture(holder["session"], {"phase": ["old"]})
            entered.set()
            await release.wait()
            ctx.finish("done")
        session = self.create(self.program(advance), FakeProtocol())
        holder["session"] = session
        submitted = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        expected = session.find_input("r1")
        task = session._submissions["r1"]._task
        changed = False
        def authorize(_access):
            nonlocal changed
            if not changed:
                changed = True
                self.progress_fixture(session, {"phase": ["new"]})
                session._submissions["r1"]._task = None
            return True
        session.authorize = authorize
        self.assertEqual(session.find_input("r1"), expected)
        session.authorize = lambda _: True
        current = session.find_input("r1")
        self.assertEqual((current["status"], current["progress"]),
                         ("blocked", {"phase": "blocked", "details": {"phase": ["new"]}}))
        session._submissions["r1"]._task = task
        release.set()
        await submitted.wait()

    async def test_workflow_checkpoint_versions_continuation_and_old_parent_source_boundary(self):
        holder = {}
        async def advance(state, ctx):
            session = holder["session"]
            if not state["saved"]:
                candidate = await ctx.investigate("scan", "probe", "prefix")
                ctx.save(candidate)
                self.progress_fixture(session, {"steps": ["prefix"]})
                # Publish another safe checkpoint that carries the fixture progress.
                ctx.save("ready")
            elif ctx._record["requestId"] == "A":
                await ctx.investigate("suffix", "probe", "later")
                self.progress_fixture(session, {"steps": ["suffix"]})
                ctx.finish("parent output")
            else:
                ctx.finish("continued output")
        session = self.create(self.program(advance, tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"prefix"}')), tool_result(("end", '{"answer":"prefix"}')),
            tool_result(("fetch", '{"q":"suffix"}')), tool_result(("end", '{"answer":"suffix"}'))]), tools=[self.tool()])
        holder["session"] = session
        await self.submit(session, "A")
        original = session.find_input("A")
        points = session.safe_points()["items"]
        point = next(point for point in reversed(points) if point["kind"] == "workflow-checkpoint")
        session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=session.view()["branch"])
        branch = session.view()["branch"]
        await (await session.continue_workflow(request_id="B", branch_id=branch["branchId"])).wait()
        reads = []
        def authorize(access):
            reads.append(copy.deepcopy(access))
            return access.get("tool", {}).get("arguments", {}).get("q") != "suffix"
        session.authorize = authorize
        continued = session.find_input("B")
        self.assertEqual(continued["progress"]["details"], {"steps": ["prefix"]})
        self.assertEqual(continued["branchId"], branch["branchId"])
        self.assertNotIn("historyHead", continued)
        self.assertEqual({access["tool"]["arguments"]["q"] for access in reads
                          if access.get("tool", {}).get("name") == "fetch"}, {"prefix"})
        self.assert_error("forbidden", 403, lambda: session.find_input("A"))
        session.authorize = lambda _: True
        again = session.find_input("A")
        self.assertEqual((again["output"], again["progress"]), (original["output"], original["progress"]))
        continued["progress"]["details"]["steps"].append("mutated")
        self.assertEqual(session.find_input("B")["progress"]["details"], {"steps": ["prefix"]})

    async def test_loop_progress_reader_fixtures_keep_null_false_and_old_round_versions(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        holder = {}
        async def advance(_state, ctx):
            self.progress_fixture(holder["session"], None if ctx._record["requestId"] == "first" else False)
            ctx.finish({"request": ctx._record["requestId"]})
        session = self.create(self.program(advance, kind="loop"), FakeProtocol())
        holder["session"] = session
        await self.submit(session, "first")
        first = session.find_input("first")
        self.assertIsNone(first["progress"]["details"])
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await session.when_idle()
        second_id = next(rid for rid in session._inputs if rid != "first")
        second = session.find_input(second_id)
        self.assertIs(second["progress"]["details"], False)
        self.assertEqual(second["source"], "schedule")
        again = session.find_input("first")
        self.assertIsNone(again["progress"]["details"])
        self.assertEqual(again["output"], first["output"])
        self.assertEqual(again["scheduledAt"], first["scheduledAt"])

    async def test_system_ask_and_observe_material_closure_is_current_on_input_output(self):
        declaration = copy.deepcopy(DELEGATION)
        declaration["targets"]["probe"]["tools"] = ["fetch"]
        parent = Lane([create_call("child"), observe_child(), message_call("ask", "report"), text_result("done")])
        child = Lane([tool_result(("fetch", '{"q":"child"}')),
                      tool_result(("end", '{"answer":"child"}')), text_result("reply")])
        session = self.create(self.interactive(tools=["fetch"], delegation=declaration),
                              RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}), tools=[self.tool()])
        await self.submit(session)
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            reads = []
            def authorize(access):
                reads.append(copy.deepcopy(access))
                return decision if access.get("sources") == ["original-source"] else True
            session.authorize = authorize
            self.assert_error(code, status, lambda: session.find_input("r1"))
            self.assertTrue(any(access.get("tool", {}).get("name") == "fetch" for access in reads))

    async def test_cold_completed_material_read_needs_no_business_model_or_credentials(self):
        session, tool = await self.fetch_session(large=True)
        expected = session.find_input("r1")
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        channel = self.interactive()
        channel.version = "replacement"
        protocol = mock.Mock()
        cold = self.create(channel, protocol, data_dir=directory, session_id=session.session_id)
        before = self.unchanged(cold)
        with mock.patch.object(cold, "recover", side_effect=AssertionError), \
                mock.patch.object(cold, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(cold, "_sources_for", side_effect=AssertionError), \
                mock.patch.object(cold, "_check_tool", side_effect=AssertionError), \
                mock.patch.object(tool, "parse", side_effect=AssertionError), \
                mock.patch.object(tool, "execute", side_effect=AssertionError), \
                mock.patch.object(tool, "to_model", side_effect=AssertionError):
            self.assertEqual(cold.find_input("r1"), expected)
        self.assertEqual(self.unchanged(cold), before)
        protocol.stream.assert_not_called()
