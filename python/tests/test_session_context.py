"""Public numeric request context reads at a fixed physical commit."""

import asyncio
import copy
import unittest
from unittest import mock

from solaris_agent import define_tool
from solaris_agent.core.tool import evidence
from solaris_agent.util import time as time_util

from . import test_compaction_trigger as compaction_helpers
from . import test_request_budget_snapshot as budget_helpers
from . import test_session_usage as helpers
from .fakes import FakeProtocol, PRINCIPAL, PROVIDER
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child, text_result, tool_result)
from .test_loop import FakeClock
from .test_workflow import FETCH_SCHEMA, ScriptProtocol


class SessionContextTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    generation = helpers.SessionUsageTests.generation
    interactive = helpers.SessionUsageTests.interactive
    program = helpers.SessionUsageTests.program
    assert_error = helpers.SessionUsageTests.assert_error
    assert_partition = helpers.SessionUsageTests.assert_partition
    unchanged = helpers.SessionUsageTests.unchanged

    def create(self, *args, **kwargs):
        session = helpers.SessionUsageTests.create(self, *args, **kwargs)
        self.latest = session
        return session

    def expected(self, session, ref, seq=None):
        request = session._journal.records["request:" + ref]
        budget = request["contextBudget"]
        return {"sessionId": session.session_id, "requestRef": ref,
                "commitSeq": session._journal.seq if seq is None else seq,
                "model": request["model"], **budget,
                "remainingInputTokens": (
                    None if budget["contextTokens"] is None else
                    max(0, budget["contextTokens"] - budget["estimatedInputTokens"]
                        - budget["reservedOutputTokens"] - budget["headroomTokens"]))}

    async def completed(self, channel=None, protocol=None):
        session = self.create(channel or self.generation(), protocol or FakeProtocol())
        submitted = await session.submit(request_id="first", content="private input")
        self.assertEqual((await submitted.wait())["status"], "completed")
        ref = session.activity()["requests"][0]["requestRef"]
        return session, ref

    def assert_numeric_read(self, session, ref):
        before = self.unchanged(session)
        self.assertEqual(session.context(ref), self.expected(session, ref))
        self.assertEqual(self.unchanged(session), before)

    async def test_activity_request_refs_for_four_kinds_and_estimate_is_not_usage(self):
        for kind in ("generation", "interactive", "workflow", "loop"):
            with self.subTest(kind=kind):
                channel = budget_helpers.RequestBudgetPublicTests.channel(self, kind)
                event = (tool_result(("end", '{"answer":"result"}')) if kind == "loop"
                         else text_result("result"))
                session, ref = await self.completed(
                    channel, helpers.MeteredProtocol(ScriptProtocol([event]),
                                                      {"input": 123456, "output": 1}))
                reads = []
                session.authorize = lambda access: reads.append(copy.deepcopy(access)) or True
                self.assert_numeric_read(session, ref)
                self.assertEqual(reads, [{"action": "read", "channel": channel.name,
                                         "sessionId": session.session_id,
                                         "principal": PRINCIPAL, "sources": []}] * 2)
                self.assertNotEqual(session.context(ref)["estimatedInputTokens"], 123456)
                result = session.context(ref)
                result["contextTokens"] = 1
                self.assertEqual(session.context(ref)["contextTokens"], 8192)

    async def test_frozen_request_without_attempt_is_readable_and_attempt_details_are_not_needed(self):
        session = self.create(self.generation(), FakeProtocol())
        session.authorize = lambda access: None if access["action"] == "execute" else True
        submitted = await session.submit(request_id="first", content="input")
        self.assertEqual((await submitted.wait())["status"], "blocked")
        ref = session.activity()["requests"][0]["requestRef"]
        self.assertFalse(any(key.startswith("attempt:") for key in session._journal.records))
        session._journal.append([{"id": "attempt:" + ref + ":1", "value": {"bad": "attempt"}}])
        try:
            self.assert_numeric_read(session, ref)
            self.assertEqual(session.protocol.calls, 0)
        finally:
            # Leave a settled valid row for Session's independent close scan.
            session._journal.append([{"id": "attempt:" + ref + ":1", "value": {
                "number": 1, "status": "failed", "code": "transport"}}])

    async def test_syntax_basic_denial_known_unknown_and_committed_owner(self):
        session, ref = await self.completed()
        before = self.unchanged(session)
        session.authorize = mock.Mock(side_effect=AssertionError("syntax precedes read"))
        for bad in (None, [], {}, True, False, 0, 1.5, ""):
            self.assert_error("invalid-context-scope", 400, lambda: session.context(bad))
        session.authorize.assert_not_called()
        for allowed, code, status in ((False, "forbidden", 403),
                                      (None, "authorization-unavailable", 503)):
            session.authorize = mock.Mock(return_value=allowed)
            for selected in (ref, "opaque unknown/ref is valid syntax"):
                self.assert_error(code, status, lambda: session.context(selected))
            self.assertEqual(session.authorize.call_count, 2)
        reads = []
        session.authorize = lambda access: reads.append(access) or True
        self.assert_error("request-not-found", 404, lambda: session.context("unknown"))
        self.assertEqual(len(reads), 1)
        self.assertEqual(self.unchanged(session), before)
        original = session._journal.records["session"]
        session._journal.append([{"id": "session", "value": {**original, "owner": None}}])
        session.authorize = mock.Mock(side_effect=AssertionError)
        self.assert_error("corrupt-session", 503, lambda: session.context(ref))
        session.authorize.assert_not_called()

    async def test_final_revoke_principal_or_public_close_withholds_delivery(self):
        for boundary in (1, 2):
            for action, code, status in ((False, "forbidden", 403),
                                          (None, "authorization-unavailable", 503),
                                          ("principal", "forbidden", 403),
                                          ("close", "session-closed", 503)):
                with self.subTest(boundary=boundary, action=action):
                    session, ref = await self.completed()
                    before = self.unchanged(session)
                    reads = []

                    def authorize(access):
                        reads.append(copy.deepcopy(access))
                        if len(reads) == boundary:
                            if action == "principal":
                                session.principal["id"] = "other"
                            elif action == "close":
                                helpers.synchronous(session.close())
                            else:
                                return action
                        return True

                    session.authorize = authorize
                    self.assert_error(code, status, lambda: session.context(ref))
                    self.assertEqual(len(reads), boundary)
                    self.assertEqual(self.unchanged(session), before)
                    session.principal = dict(PRINCIPAL)

    async def test_reentrant_append_rewind_and_new_input_keep_original_snapshot_and_seq(self):
        session, ref = await self.completed(self.interactive(), FakeProtocol())
        start = session.safe_points()["items"][0]
        expected = self.expected(session, ref)
        request = session._journal.records["request:" + ref]
        changed = {**request, "contextBudget": {**request["contextBudget"],
                                               "contextTokens": 12345}}
        reads, admitted = [], []

        def authorize(access):
            reads.append(access)
            if len(reads) == 1:
                session._journal.append([{"id": "request:" + ref, "value": changed}])
                session.rewind(operation_id="fork", point_id=start["pointId"],
                               expected_head=dict(session._journal.records["current"]))
                admitted.append(helpers.synchronous(
                    session.submit(request_id="later", content="new branch input")))
            return True

        session.authorize = authorize
        self.assertEqual(session.context(ref), expected)
        self.assertGreater(session._journal.seq, expected["commitSeq"])
        session.authorize = lambda _: True
        await admitted[0].wait()
        self.assertEqual(session.context(ref)["contextTokens"], 12345)
        self.assertEqual(session.context(ref)["requestRef"], ref)

    async def test_unknown_stays_unknown_when_read_callback_creates_a_new_request(self):
        session = self.create(self.interactive(), FakeProtocol())
        # Select a real committed requestRef from another Session's public activity.
        other, ref = await self.completed()
        reads = []

        def authorize(access):
            reads.append(access)
            if len(reads) == 1:
                helpers.synchronous(session.submit(request_id="later", content="input"))
            return True

        session.authorize = authorize
        self.assert_error("request-not-found", 404, lambda: session.context(ref))
        session.authorize = lambda _: True
        await session._submissions["later"].wait()
        self.assertNotEqual(session.activity()["requests"][0]["requestRef"], ref)
        self.assert_numeric_read(other, ref)

    async def test_missing_partial_unknown_and_clamped_budget_do_not_backfill(self):
        session, ref = await self.completed()
        key = "request:" + ref
        original = copy.deepcopy(session._journal.records[key])
        budget = original["contextBudget"]
        for value in (None, {}, {"contextTokens": None},
                      {**budget, "contextTokens": None},
                      {**budget, "estimatedInputTokens": budget["contextTokens"] + 1}):
            with self.subTest(budget=value):
                request = {**original, "contextBudget": value}
                if value is None:
                    request.pop("contextBudget")
                session._journal.append([{"id": key, "value": request}])
                before = self.unchanged(session)
                result = session.context(ref)
                self.assertEqual(result["reservedOutputTokens"], original["maxOutputTokens"])
                if value is None or not value or value == {"contextTokens": None}:
                    for field in ("contextTokens", "estimatedInputTokens", "headroomTokens",
                                  "remainingInputTokens"):
                        self.assertIsNone(result[field])
                elif value["contextTokens"] is None:
                    self.assertIsNone(result["remainingInputTokens"])
                    self.assertEqual(result["estimatedInputTokens"], budget["estimatedInputTokens"])
                else:
                    self.assertEqual(result["remainingInputTokens"], 0)
                self.assertEqual(self.unchanged(session), before)
        for field in budget:
            partial = {name: value for name, value in budget.items() if name != field}
            session._journal.append([{"id": key, "value": {**original, "contextBudget": partial}}])
            result = session.context(ref)
            self.assertEqual(result[field], original["maxOutputTokens"]
                             if field == "reservedOutputTokens" else None)
            if field != "reservedOutputTokens":
                self.assertIsNone(result["remainingInputTokens"])
            partial[field] = None
            session._journal.append([{"id": key, "value": {**original, "contextBudget": partial}}])
            null_result = session.context(ref)
            self.assertEqual(null_result[field], result[field])
        session._journal.append([{"id": key, "value": {
            **original, "maxOutputTokens": None,
            "contextBudget": {**budget, "reservedOutputTokens": None}}}])
        self.assertIsNone(session.context(ref)["reservedOutputTokens"])
        self.assertIsNone(session.context(ref)["remainingInputTokens"])

    async def test_invalid_budget_and_selected_owner_closure_are_corrupt(self):
        session, ref = await self.completed(self.interactive(), FakeProtocol())
        key = "request:" + ref
        original = copy.deepcopy(session._journal.records[key])
        for field in ("contextTokens", "estimatedInputTokens", "reservedOutputTokens", "headroomTokens"):
            bad_values = [-1, 0.5, True, "12", 2**53, 1e30]
            if field in ("contextTokens", "reservedOutputTokens"):
                bad_values.append(0)
            for bad in bad_values:
                with self.subTest(field=field, bad=bad):
                    request = {**original, "contextBudget": {**original["contextBudget"], field: bad}}
                    session._journal.append([{"id": key, "value": request}])
                    before = self.unchanged(session)
                    self.assert_error("corrupt-session", 503, lambda: session.context(ref))
                    self.assertEqual(self.unchanged(session), before)
        malformed = [[], "budget",
                     {**original["contextBudget"], "reservedOutputTokens": 1}]
        for bad in malformed:
            session._journal.append([{"id": key, "value": {**original, "contextBudget": bad}}])
            self.assert_error("corrupt-session", 503, lambda: session.context(ref))
        for owner in (None, {}, {"submissionId": "absent"},
                      {**original["owner"], "turnId": "missing"},
                      {**original["owner"], "conversationKey": "conversation:missing"}):
            session._journal.append([{"id": key, "value": {**original, "owner": owner}}])
            self.assert_error("corrupt-session", 503, lambda: session.context(ref))
        for changes in ({"model": ""}, {"maxOutputTokens": True},
                        {"summaryFor": "missing"}, {"summaryFor": ref}):
            session._journal.append([{"id": key, "value": {**original, **changes}}])
            self.assert_error("corrupt-session", 503, lambda: session.context(ref))
        session._journal.append([{"id": key, "value": original}])
        conversation = copy.deepcopy(session._journal.records[original["owner"]["conversationKey"]])
        for parent in ({"conversationKey": conversation["key"], "conversationId": "old",
                        "turnId": original["owner"]["turnId"]},
                       {"conversationKey": "conversation:missing", "conversationId": "old",
                        "turnId": original["owner"]["turnId"]}):
            session._journal.append([{"id": conversation["key"], "value": {**conversation, "parent": parent}}])
            self.assert_error("corrupt-session", 503, lambda: session.context(ref))

    async def test_shared_turn_child_ask_and_physical_rewind_keep_request_ownership(self):
        gate = asyncio.Event()
        parent = Lane([(gate, create_call("a")), observe_child(),
                       message_call("ask", "report"), text_result("done")])
        child = Lane([tool_result(("end", '{"answer":"found"}')), text_result("ask reply")])
        session = self.create(self.interactive(delegation=DELEGATION),
                              RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}))
        start = session.safe_points()["items"][0]
        first = await session.submit(request_id="owner", content="input")
        async def started():
            while not parent.streams:
                await asyncio.sleep(0)
        await asyncio.wait_for(started(), 2)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        gate.set()
        await first.wait()
        self.assertEqual(await steer.wait(), await first.wait())
        await session.when_idle()
        activity = session.activity()
        self.assertTrue(any(item["purpose"] == "ask" for item in activity["requests"]))
        self.assertTrue(any(item["origin"].startswith("child-") for item in activity["requests"]))
        expected = {item["requestRef"]: session.context(item["requestRef"])
                    for item in activity["requests"]}
        session.rewind(operation_id="fork", point_id=start["pointId"],
                       expected_head=dict(session._journal.records["current"]))
        self.assertEqual(session.activity()["requests"], [])
        for ref, old in expected.items():
            self.assertEqual(session.context(ref), {**old, "commitSeq": session._journal.seq})

    async def test_recovery_replaced_root_keeps_old_child_ask_budget_closures(self):
        # Reuse the existing real root/child/ask interruption and recovery chain.
        await helpers.SessionUsageTests.test_recovery_rebuilds_root_without_losing_old_child_or_ask(self)
        session = self.latest
        requests = session.activity()["requests"]
        self.assertEqual(len(requests), 7)
        for item in requests:
            self.assert_numeric_read(session, item["requestRef"])
        self.assertTrue(any(item["purpose"] == "ask" for item in requests))

    async def test_loop_old_round_and_compaction_source_summary_replacement_have_own_basis(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        async def advance(_value, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "input"))
        channel = self.program(advance, kind="loop")
        session = self.create(channel, ScriptProtocol([
            tool_result(("end", '{"answer":"one"}')), tool_result(("end", '{"answer":"two"}'))]))
        first = await session.submit(request_id="first", content="input")
        await first.wait()
        old_ref = session.activity()["requests"][0]["requestRef"]
        old = session.context(old_ref)
        clock.at("2026-01-01T11:00:00+00:00")
        clock.fire_due()
        await session.when_idle()
        new_ref = session.activity()["requests"][0]["requestRef"]
        self.assertNotEqual(old_ref, new_ref)
        self.assertEqual(session.context(old_ref), {**old, "commitSeq": session._journal.seq})
        self.assert_numeric_read(session, new_ref)

        protocol = compaction_helpers.ScriptedProtocol([
            compaction_helpers.REPLY, compaction_helpers.SUMMARY, "done"])
        session = self.create(self.interactive(), protocol, providers=[compaction_helpers.PROVIDER])
        first = await session.submit(request_id="first", content="q1")
        await first.wait()
        second = await session.submit(request_id="second", content=compaction_helpers.QUESTION)
        await second.wait()
        refs = [item["requestRef"] for item in session.activity()["requests"]]
        self.assertEqual(len(refs), 4)
        source = next(ref for ref in refs if session._journal.records["request:" + ref].get("compactionAttempted")
                      and "replaces" not in session._journal.records["request:" + ref])
        summary = next(ref for ref in refs if session._journal.records["request:" + ref]["purpose"] == "summary")
        replacement = next(ref for ref in refs if "replaces" in session._journal.records["request:" + ref])
        for ref in refs:
            self.assert_numeric_read(session, ref)
        self.assertGreater(session.context(source)["estimatedInputTokens"],
                           session.context(replacement)["estimatedInputTokens"])
        self.assertNotEqual(session.context(summary)["estimatedInputTokens"],
                            session.context(replacement)["estimatedInputTokens"])
        self.assertFalse(any(key.startswith("attempt:" + source) for key in session._journal.records))

    async def test_old_budget_survives_new_catalog_removed_tool_and_cold_reads_are_sealed(self):
        tool = define_tool(name="fetch", description="Fetch", parameters=FETCH_SCHEMA,
                           sources=["private"], execute=lambda _: "private result")
        channel = self.interactive(tools=["fetch"])
        protocol = ScriptProtocol([tool_result(("fetch", '{"q":"private"}')), text_result("done")])
        session = self.create(channel, protocol, tools=[tool])
        submitted = await session.submit(request_id="first", content="input")
        await submitted.wait()
        refs = [item["requestRef"] for item in session.activity()["requests"]]
        expected = {ref: session.context(ref) for ref in refs}
        # Replacing the current binding and removing its current tool list
        # cannot change metadata frozen for the original requests.
        session.model_entry = {"id": "new", "contextTokens": 64, "maxOutputTokens": 16}
        session.channel.model = "prov/new"
        session.channel.tools = []
        for ref in refs:
            self.assertEqual(session.context(ref), expected[ref])
        # A legal old request fixture retains output reservation but no basis.
        old = copy.deepcopy(session._journal.records["request:" + refs[0]])
        legacy = {key: value for key, value in old.items() if key != "contextBudget"}
        session._journal.append([{"id": "request:" + refs[0], "value": legacy}])
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        provider = copy.deepcopy(PROVIDER)
        provider["models"] = [{"id": "new", "contextTokens": 64, "maxOutputTokens": 16}]
        cold = self.create(self.interactive(model="prov/new"), mock.Mock(),
                           providers=[provider], data_dir=directory, session_id=session.session_id)
        before = self.unchanged(cold)
        reads = []
        cold.authorize = lambda access: reads.append(copy.deepcopy(access)) or True
        with mock.patch.object(cold, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(cold, "recover", side_effect=AssertionError), \
                mock.patch.object(cold, "_sources_for", side_effect=AssertionError), \
                mock.patch.object(evidence, "read", side_effect=AssertionError), \
                mock.patch("solaris_agent.llm.estimate_input_tokens", side_effect=AssertionError), \
                mock.patch("solaris_agent.core.model.request.estimate_input_tokens", side_effect=AssertionError), \
                mock.patch.object(time_util.clock(), "now", side_effect=AssertionError), \
                mock.patch.object(cold.channel, "read_output", side_effect=AssertionError), \
                mock.patch.object(cold._journal, "append", side_effect=AssertionError):
            legacy_view = cold.context(refs[0])
            self.assertEqual(legacy_view["reservedOutputTokens"], old["maxOutputTokens"])
            for field in ("contextTokens", "estimatedInputTokens", "headroomTokens", "remainingInputTokens"):
                self.assertIsNone(legacy_view[field])
            self.assertEqual(cold.context(refs[1]), {**expected[refs[1]], "commitSeq": cold._journal.seq})
        self.assertEqual(self.unchanged(cold), before)
        self.assertTrue(all(access["sources"] == [] and "tool" not in access
                            and "model" not in access for access in reads))
        cold.protocol.stream.assert_not_called()
