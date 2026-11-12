"""Public input pages: physical order, fixed commits and current authority."""

import asyncio
import base64
import copy
import json
import unittest
from unittest import mock

from solaris_agent import define_tool
from solaris_agent.core.tool import evidence
from solaris_agent.util import time as time_util

from . import test_session_find_input as find_helpers
from . import test_session_usage as helpers
from .fakes import FakeProtocol, PendingProtocol
from .test_input_projection import TwoStepProtocol
from .test_loop import FakeClock
from .test_workflow import FETCH_SCHEMA, ScriptProtocol
from .test_delegation import Lane, text_result, tool_result


class SessionListInputsTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    interactive = helpers.SessionUsageTests.interactive
    generation = helpers.SessionUsageTests.generation
    program = helpers.SessionUsageTests.program
    assert_error = helpers.SessionUsageTests.assert_error
    unchanged = helpers.SessionUsageTests.unchanged
    submit = find_helpers.SessionFindInputTests.submit
    until = find_helpers.SessionFindInputTests.until
    progress_fixture = find_helpers.SessionFindInputTests.progress_fixture
    tool = find_helpers.SessionFindInputTests.tool
    fetch_session = find_helpers.SessionFindInputTests.fetch_session

    def token(self, cursor, **changes):
        binding = json.loads(base64.urlsafe_b64decode(
            cursor + "=" * (-len(cursor) % 4)))
        binding.update(changes)
        return base64.urlsafe_b64encode(evidence.serialize(binding)).rstrip(b"=").decode()

    def raw_token(self, text):
        return base64.urlsafe_b64encode(text.encode()).rstrip(b"=").decode()

    async def pair(self):
        session = self.create(self.interactive(), FakeProtocol())
        await self.submit(session, "z-first")
        await self.submit(session, "a-second")
        return session

    async def test_empty_page_bounds_and_two_metadata_reads(self):
        session = self.create(self.interactive(), FakeProtocol())
        reads = []
        session.authorize = lambda access: reads.append(copy.deepcopy(access)) or True
        before = self.unchanged(session)
        expected = {"untilCommit": session._journal.seq, "items": [], "nextCursor": None}
        self.assertEqual(session.list_inputs(), expected)
        self.assertEqual(len(reads), 2)
        self.assertTrue(all(access["sources"] == [] and "tool" not in access for access in reads))
        self.assertEqual(self.unchanged(session), before)
        for limit in (0, 201, True, 1.0, [], None, "50"):
            self.assert_error("invalid-input", 400, lambda: session.list_inputs(limit=limit))
        for limit in (1, 50, 200):
            self.assertEqual(session.list_inputs(limit=limit), expected)
        session._journal.close()
        session.authorize = mock.Mock(side_effect=AssertionError)
        self.assert_error("session-closed", 503, session.list_inputs)
        session.authorize.assert_not_called()

    async def test_reverse_ids_all_branches_and_terminal_history_heads(self):
        session = self.create(self.interactive(), FakeProtocol())
        start = session.safe_points()["items"][0]
        for rid in ("z-first", "m-second", "a-third"):
            await self.submit(session, rid)
        expected = [session.find_input(rid) for rid in ("z-first", "m-second", "a-third")]
        head = expected[0]["historyHead"]
        old_messages = session.messages(branch_id=expected[0]["branchId"], head=head)["messages"]
        first = session.list_inputs(limit=1)
        self.assertEqual(first["items"][0]["requestId"], "z-first")
        session.rewind(operation_id="fork", point_id=start["pointId"], expected_head=session.view()["branch"])
        await self.submit(session, "B")
        before = self.unchanged(session)
        second = session.list_inputs(cursor=first["nextCursor"], limit=200)
        self.assertEqual([item["requestId"] for item in second["items"]], ["m-second", "a-third"])
        self.assertEqual(second["untilCommit"], first["untilCommit"])
        self.assertIsNone(second["nextCursor"])
        self.assertTrue(all(item["commitSeq"] == first["untilCommit"] for item in second["items"]))
        all_rows = session.list_inputs()["items"]
        self.assertEqual([item["requestId"] for item in all_rows], ["z-first", "m-second", "a-third", "B"])
        self.assertEqual(len({item["branchId"] for item in all_rows}), 2)
        self.assertEqual(all_rows[0]["historyHead"], head)
        self.assertEqual(session.messages(branch_id=all_rows[0]["branchId"], head=head)["messages"], old_messages)
        self.assertEqual(self.unchanged(session), before)

    async def test_limit_one_default_fifty_and_max_two_hundred(self):
        session = self.create(self.interactive(), PendingProtocol())
        admitted = ["owner", *[f"q-{204-i:03}" for i in range(204)]]
        for rid in admitted:
            await session.submit(request_id=rid, content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        before = self.unchanged(session)
        default = session.list_inputs()
        self.assertEqual(len(default["items"]), 50)
        maximum = session.list_inputs(limit=200)
        self.assertEqual(len(maximum["items"]), 200)
        last = session.list_inputs(cursor=maximum["nextCursor"], limit=200)
        self.assertEqual(len(last["items"]), 5)
        self.assertIsNone(last["nextCursor"])
        self.assertEqual([row["requestId"] for row in maximum["items"] + last["items"]], admitted)
        one = session.list_inputs(limit=1)
        self.assertEqual(len(one["items"]), 1)
        self.assertEqual(session.list_inputs(cursor=one["nextCursor"], limit=1)["items"][0]["requestId"], admitted[1])
        self.assertEqual(self.unchanged(session), before)
        await session.cancel()

    async def test_same_batch_birth_order_uses_change_order(self):
        session = self.create(self.interactive(), PendingProtocol())
        await session.submit(request_id="owner", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        base = session._journal.snapshot()["input:owner"]
        # Reader fixture for a legitimate same-batch admission ordering edge;
        # normal public submit currently admits one input per batch.
        session._append([{"id": "input:" + rid, "value": {
            **base, "requestId": rid, "status": "queued", "turnId": None}}
            for rid in ("z-same-batch", "a-same-batch")])
        rows = session.list_inputs()["items"]
        self.assertEqual([row["requestId"] for row in rows],
                         ["owner", "z-same-batch", "a-same-batch"])
        self.assertTrue(all(row["delivery"] == "queued" for row in rows[1:]))
        await session.cancel()

    async def test_cursor_canonical_exact_fields_identity_range_and_position(self):
        session = await self.pair()
        first = session.list_inputs(limit=1)
        cursor = first["nextCursor"]
        binding = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        self.assertEqual(set(binding), {"kind", "channel", "sessionId", "untilCommit", "nextPosition"})
        self.assertEqual(binding["kind"], "inputs")
        raw = evidence.serialize(binding).decode()
        tokens = ["", "!", [], {}, True, "e30", cursor + "=",
                  self.token(cursor, kind="tool-facts"), self.token(cursor, channel="other"),
                  self.token(cursor, sessionId="other"), self.token(cursor, extra=1),
                  self.token(cursor, nextPosition=0), self.token(cursor, nextPosition=2),
                  self.token(cursor, nextPosition=999), self.token(cursor, nextPosition=True),
                  self.token(cursor, nextPosition=1.0), self.token(cursor, untilCommit=0),
                  self.token(cursor, untilCommit=True), self.token(cursor, untilCommit=2**53),
                  self.token(cursor, untilCommit=session._journal.seq + 1),
                  self.raw_token(json.dumps(binding)),
                  self.raw_token(evidence.serialize(dict(reversed(list(binding.items())))).decode()),
                  self.raw_token(raw[:-1] + ',"kind":"inputs"}'),
                  self.raw_token(raw.replace('"inputs"', '"\\u0069nputs"'))]
        missing = dict(binding)
        missing.pop("kind")
        tokens.append(self.raw_token(evidence.serialize(missing).decode()))
        before = self.unchanged(session)
        for token in tokens:
            self.assert_error("invalid-cursor", 400, lambda: session.list_inputs(cursor=token))
        self.assertEqual(self.unchanged(session), before)
        other = await self.pair()
        self.assert_error("invalid-cursor", 400, lambda: other.list_inputs(cursor=cursor))
        second = session.list_inputs(cursor=cursor, limit=200)
        self.assertEqual(second["items"][0]["requestId"], "a-second")

    async def test_basic_denial_precedes_position_future_and_resource_error(self):
        session = await self.pair()
        cursor = session.list_inputs(limit=1)["nextCursor"]
        resource_errors = [self.token(cursor, nextPosition=100),
                           self.token(cursor, untilCommit=session._journal.seq + 1)]
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            accesses = []
            session.authorize = lambda access: accesses.append(copy.deepcopy(access)) or decision
            for token in resource_errors:
                self.assert_error(code, status, lambda: session.list_inputs(cursor=token))
            self.assert_error(code, status, session.list_inputs)
            self.assertEqual(len(accesses), 3)
            self.assertTrue(all("tool" not in access for access in accesses))
        session.authorize = lambda _: True
        record = session._journal.snapshot()["session"]
        record.pop("contentVersion")
        session._journal.append([{"id": "session", "value": record}])
        session.authorize = lambda _: False
        self.assert_error("forbidden", 403, session.list_inputs)
        session.authorize = lambda _: True
        self.assert_error("corrupt-session", 503, session.list_inputs)

    async def test_queued_steer_shared_cancel_discard_and_fixed_committed_states(self):
        protocol = TwoStepProtocol()
        session = self.create(self.interactive(), protocol)
        owner = await session.submit(request_id="z-owner", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        steer = await session.submit(request_id="m-steer", content="focus", mode="steer")
        queued = await session.submit(request_id="a-queued", content="next")
        pending = session.list_inputs(limit=1)
        pending_rest = session.list_inputs(cursor=pending["nextCursor"])
        self.assertEqual([row["delivery"] for row in pending_rest["items"]], ["queued", "queued"])
        protocol.release.set()
        await asyncio.wait_for(protocol.second_started.wait(), 2)
        shared = session.list_inputs()["items"]
        self.assertEqual(shared[0]["turnId"], shared[1]["turnId"])
        self.assertEqual([row["delivery"] for row in shared], ["included", "included", "queued"])
        self.assertEqual(shared[1]["status"], "working")
        await session.cancel()
        await owner.wait()
        await steer.wait()
        await queued.wait()
        final = session.list_inputs()["items"]
        self.assertEqual([row["status"] for row in final], ["cancelled", "cancelled", "discarded"])
        self.assertEqual(final[0]["historyHead"], final[1]["historyHead"])
        fixed = session.list_inputs(cursor=pending["nextCursor"])
        self.assertEqual(fixed, pending_rest)

    async def test_cursor_after_cold_open_preserves_fixed_set_and_drops_local_liveness(self):
        session = self.create(self.interactive(), PendingProtocol())
        await session.submit(request_id="owner", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        await session.submit(request_id="queued", content="next")
        first = session.list_inputs(limit=1)
        # Position one targets queued metadata. A second valid token over the
        # same bound uses an earlier metadata-only input before a live owner.
        await session.cancel()
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        protocol = mock.Mock()
        cold = self.create(self.interactive(), protocol, data_dir=directory, session_id=session.session_id)
        before = self.unchanged(cold)
        with mock.patch.object(cold, "recover", side_effect=AssertionError):
            page = cold.list_inputs(cursor=first["nextCursor"])
        self.assertEqual(page["untilCommit"], first["untilCommit"])
        self.assertEqual(page["items"][0]["delivery"], "queued")
        self.assertEqual(page["items"][0]["commitSeq"], first["untilCommit"])
        self.assertEqual(self.unchanged(cold), before)
        protocol.stream.assert_not_called()

    async def test_loop_rounds_and_progress_remain_fixed_across_next_round_and_cold(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        holder = {}
        async def advance(_state, ctx):
            session = holder["session"]
            self.progress_fixture(session, {"round": session._workflow["round"], "values": [None, False]})
            ctx.finish("done")
        channel = self.program(advance, kind="loop")
        session = self.create(channel, FakeProtocol())
        holder["session"] = session
        await self.submit(session, "first")
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await session.when_idle()
        first = session.list_inputs(limit=1)
        expected = session.list_inputs(cursor=first["nextCursor"])
        self.assertEqual(first["items"][0]["progress"]["details"]["round"], 1)
        self.assertEqual(expected["items"][0]["progress"]["details"]["round"], 2)
        clock.at("2026-01-01T12:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await session.when_idle()
        self.assertEqual(len(session.list_inputs()["items"]), 3)
        self.assertEqual(session.list_inputs(cursor=first["nextCursor"]), expected)
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        cold = self.create(channel, mock.Mock(), data_dir=directory, session_id=session.session_id)
        self.assertEqual(cold.list_inputs(cursor=first["nextCursor"]), expected)
        expected["items"][0]["progress"]["details"]["values"].append("mutation")
        self.assertEqual(cold.list_inputs(cursor=first["nextCursor"])["items"][0]["progress"]["details"]["values"],
                         [None, False])

    async def test_only_selected_page_root_materials_are_asked_and_next_page_rechecks(self):
        holder = {}
        async def advance(state, ctx):
            if not state["saved"]:
                ctx.save(await ctx.investigate("first", "probe", "one"))
            elif ctx._record["requestId"] == "A":
                ctx.finish("original")
            else:
                ctx.finish(await ctx.investigate("later", "probe", "two"))
        session = self.create(self.program(advance, tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"original"}')), tool_result(("end", '{"answer":"one"}')),
            tool_result(("fetch", '{"q":"later"}')), tool_result(("end", '{"answer":"two"}'))]), tools=[self.tool()])
        await self.submit(session, "A")
        point = next(point for point in session.safe_points()["items"] if point["kind"] == "workflow-checkpoint")
        session.rewind(operation_id="fork", point_id=point["pointId"], expected_head=session.view()["branch"])
        await (await session.continue_workflow(request_id="B", branch_id=session.view()["branch"]["branchId"])).wait()
        reads = []
        def authorize(access):
            reads.append(copy.deepcopy(access))
            return access.get("tool", {}).get("arguments", {}).get("q") != "later"
        session.authorize = authorize
        first = session.list_inputs(limit=1)
        self.assertEqual(first["items"][0]["requestId"], "A")
        self.assertFalse(any(access.get("tool", {}).get("arguments", {}).get("q") == "later" for access in reads))
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            session.authorize = lambda access: (decision if access.get("tool", {}).get("arguments", {}).get("q") == "later"
                                                else True)
            self.assert_error(code, status, lambda: session.list_inputs(cursor=first["nextCursor"]))
        session.authorize = lambda _: True
        self.assertEqual(session.list_inputs(cursor=first["nextCursor"])["items"][0]["requestId"], "B")

    async def test_missing_map_source_only_and_registry_changes_are_page_local(self):
        session, tool = await self.fetch_session(large=True)
        expected = session.list_inputs()
        tool.sources = ["new-source"]
        session.tools.clear()
        self.assertEqual(session.list_inputs(), expected)
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            session.authorize = lambda access: decision if access.get("sources") else True
            before = self.unchanged(session)
            with mock.patch.object(evidence, "read", side_effect=AssertionError):
                self.assert_error(code, status, session.list_inputs)
            self.assertEqual(self.unchanged(session), before)
        session.authorize = lambda _: True
        original = session._journal.snapshot()["session"]
        record = {**original}
        record.pop("toolSources")
        session._append([{"id": "session", "value": record}])
        session.protocol = ScriptProtocol([text_result("next")])
        await self.submit(session, "later")
        first = session.list_inputs(limit=1)
        self.assertEqual(first["items"][0]["output"], "output")
        self.assert_error("authorization-unavailable", 503,
                          lambda: session.list_inputs(cursor=first["nextCursor"]))

    async def test_failed_page_does_not_publish_partial_results_and_final_qualification(self):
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
                                session.principal["id"] = "changed"
                            elif outcome == "close":
                                helpers.synchronous(session.close())
                            else:
                                return outcome
                        return True
                    session.authorize = authorize
                    before = self.unchanged(session)
                    self.assert_error(code, status, session.list_inputs)
                    self.assertEqual(self.unchanged(session), before)
        session = await self.pair()
        reads = 0
        def deny_final(_access):
            nonlocal reads
            reads += 1
            return reads != 2
        session.authorize = deny_final
        self.assert_error("forbidden", 403, session.list_inputs)

    async def test_reentrant_submit_rewind_and_runtime_changes_do_not_slide_page(self):
        session = await self.pair()
        expected = session.list_inputs(limit=1)
        branch = session.view()["branch"]
        point = session.safe_points()["items"][0]
        switched = False
        admitted = []
        def authorize(_access):
            nonlocal switched
            if not switched:
                switched = True
                session.rewind(operation_id="read-fork", point_id=point["pointId"], expected_head=branch)
                admitted.append(helpers.synchronous(session.submit(request_id="new", content="new")))
            return True
        session.authorize = authorize
        self.assertEqual(session.list_inputs(limit=1), expected)
        session.authorize = lambda _: True
        await admitted[0].wait()
        self.assertEqual([item["requestId"] for item in session.list_inputs(
            cursor=expected["nextCursor"])["items"]], ["a-second"])
        protocol = PendingProtocol()
        live = self.create(self.interactive(), protocol)
        await live.submit(request_id="owner", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        await live.submit(request_id="queued", content="later")
        task = live._submissions["owner"]._task
        live.authorize = lambda _access: setattr(live._submissions["owner"], "_task", None) or True
        self.assertEqual(live.list_inputs()["items"][0]["status"], "working")
        self.assertEqual(live.list_inputs()["items"][0]["status"], "blocked")
        live._submissions["owner"]._task = task
        live.authorize = lambda _: True
        await live.cancel()

    async def test_cursor_reuses_committed_facts_but_captures_current_runtime_each_page(self):
        session = self.create(self.interactive(), FakeProtocol())
        await self.submit(session, "first-completed")
        protocol = PendingProtocol()
        session.protocol = protocol
        await session.submit(request_id="second-live", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        first = session.list_inputs(limit=1)
        live = session.list_inputs(cursor=first["nextCursor"])
        self.assertEqual(live["items"][0]["status"], "working")
        upper = first["untilCommit"]
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        cold = self.create(self.interactive(), mock.Mock(), data_dir=directory,
                           session_id=session.session_id)
        before = self.unchanged(cold)
        blocked = cold.list_inputs(cursor=first["nextCursor"])
        self.assertEqual(blocked["untilCommit"], upper)
        self.assertEqual(blocked["items"][0]["commitSeq"], upper)
        self.assertEqual(blocked["items"][0]["status"], "blocked")
        self.assertEqual(blocked["items"][0]["progress"], {"phase": "blocked"})
        self.assertEqual(blocked["items"][0]["historyHead"], live["items"][0]["historyHead"])
        self.assertEqual(self.unchanged(cold), before)

    async def test_falsey_progress_and_error_details_authorize_selected_materials(self):
        for details in (None, False):
            with self.subTest(details=details):
                holder = {}
                async def advance(_state, ctx):
                    await ctx.investigate("first", "probe", "go")
                    self.progress_fixture(holder["session"], details)
                    ctx.finish("done")
                session = self.create(self.program(advance, tools=["fetch"]), ScriptProtocol([
                    tool_result(("fetch", '{"q":"original"}')),
                    tool_result(("end", '{"answer":"done"}'))]), tools=[self.tool()])
                holder["session"] = session
                await self.submit(session)
                self.assertIs(session.list_inputs()["items"][0]["progress"]["details"], details)
                session.authorize = lambda access: access.get("sources") != ["original-source"]
                self.assert_error("forbidden", 403, session.list_inputs)
        gate = asyncio.Event()
        lane = Lane([tool_result(("fetch", '{"q":"error"}')),
                     (gate, text_result("held"))])
        session = self.create(self.interactive(tools=["fetch"]), lane, tools=[self.tool()])
        await session.submit(request_id="owner", content="go")
        await self.until(lambda: lane.streams == 2)
        turn = session._turns[session._inputs["owner"]["turnId"]]
        # Reader fixture: first terminal with a false error detail, without
        # adding or changing the existing business error writer.
        batch = [{"id": "turn:" + turn["turnId"], "value": {
            **turn, "status": "failed", "code": "fixture", "details": False}}]
        session._append(batch)
        session._apply_batch(batch)
        self.assertIs(session.list_inputs()["items"][0]["error"]["details"], False)
        session.authorize = lambda access: access.get("sources") != ["original-source"]
        self.assert_error("forbidden", 403, session.list_inputs)

    async def test_entire_selected_page_prepares_before_first_host_callback(self):
        session = await self.pair()
        expected = session.list_inputs()
        calls = 0
        second = session._journal.snapshot()["input:a-second"]
        turn = session._journal.snapshot()["turn:" + second["turnId"]]
        # Reader fixture: a controlled ref-free terminal revision, not what a
        # plain answer producer writes. A ref-bearing turn must keep the
        # canonical result text, so this copy drops responseRef before
        # rewriting output instead of corrupting the stored reference.
        revision = {**turn, "output": "later replacement"}
        revision.pop("responseRef")
        def authorize(_access):
            nonlocal calls
            calls += 1
            if calls == 1:
                session._append([{"id": "turn:" + turn["turnId"], "value": revision}])
            return True
        session.authorize = authorize
        self.assertEqual(session.list_inputs(), expected)
        self.assertGreater(session._journal.seq, expected["untilCommit"])

    async def test_cold_cursor_read_uses_original_sources_zero_business_calls_and_writes(self):
        session, tool = await self.fetch_session(large=True)
        session.protocol = ScriptProtocol([text_result("later")])
        await self.submit(session, "later")
        first = session.list_inputs(limit=1)
        expected = session.list_inputs(cursor=first["nextCursor"])
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        protocol = mock.Mock()
        cold = self.create(self.interactive(), protocol, data_dir=directory, session_id=session.session_id)
        before = self.unchanged(cold)
        with mock.patch.object(cold, "find_input", side_effect=AssertionError), \
                mock.patch.object(cold, "recover", side_effect=AssertionError), \
                mock.patch.object(cold, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(cold, "_sources_for", side_effect=AssertionError), \
                mock.patch.object(cold, "_check_tool", side_effect=AssertionError), \
                mock.patch.object(tool, "parse", side_effect=AssertionError), \
                mock.patch.object(tool, "execute", side_effect=AssertionError), \
                mock.patch.object(tool, "to_model", side_effect=AssertionError):
            self.assertEqual(cold.list_inputs(cursor=first["nextCursor"]), expected)
        self.assertEqual(self.unchanged(cold), before)
        protocol.stream.assert_not_called()
