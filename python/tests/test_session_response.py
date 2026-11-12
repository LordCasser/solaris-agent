"""Public adopted responses: frozen original materials and current grants."""

import asyncio
import copy
import json
import unittest
from unittest import mock

from solaris_agent import define_tool
from solaris_agent.core.tool import evidence
from solaris_agent.session import request_material, usage
from solaris_agent.session.fact_read import MaterialRead
from solaris_agent.util import time as time_util

from . import test_compaction_trigger as compact
from . import test_session_usage as helpers
from . import test_session_tool_value as values
from . import test_ask_material_snapshot as asks
from .fakes import FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER
from .test_branch_artifact import read_call
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child, text_result, tool_result)
from .test_loop import FakeClock
from .test_workflow import ScriptProtocol


class SessionResponseTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    generation = helpers.SessionUsageTests.generation
    interactive = helpers.SessionUsageTests.interactive
    program = helpers.SessionUsageTests.program
    assert_error = helpers.SessionUsageTests.assert_error
    unchanged = helpers.SessionUsageTests.unchanged
    tool = values.SessionToolValueTests.tool
    completed_tool = values.SessionToolValueTests.completed

    def requests(self, session):
        return {key[len("request:"):]: value
                for key, value in session._journal.records.items()
                if key.startswith("request:")}

    def expected(self, session, ref, seq=None):
        request = self.requests(session)[ref]
        return {"sessionId": session.session_id, "requestRef": ref,
                "commitSeq": session._journal.seq if seq is None else seq,
                "model": request["model"], **copy.deepcopy(request["result"])}

    def assert_responses(self, session):
        before = self.unchanged(session)
        for ref, request in self.requests(session).items():
            if request.get("result") is None:
                self.assert_error("response-not-found", 404,
                                  lambda: session.response(ref))
            else:
                self.assertEqual(session.response(ref), self.expected(session, ref))
        self.assertEqual(self.unchanged(session), before)

    async def completed(self, channel=None, protocol=None):
        session = self.create(channel or self.generation(), protocol or FakeProtocol())
        result = await (await session.submit(request_id="first", content="go")).wait()
        await session.when_idle()
        ref = session.activity()["requests"][0]["requestRef"]
        return session, ref, result

    async def test_real_generation_main_direct_investigation_loop_blocks_and_activity_ref(self):
        event = {"type": "result", "text": "汉🙂tail", "stop": "stop", "blocks": [
            {"type": "reasoning", "text": "why"},
            {"type": "text", "text": "汉🙂"},
            {"type": "reasoning", "text": "then"},
            {"type": "text", "text": "tail"}]}
        async def direct(_checkpoint, ctx):
            ctx.finish(await ctx.request("one", "direct", "host material"))
        async def investigation(_checkpoint, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "material"))
        for kind in ("generation", "interactive", "direct", "investigation", "loop"):
            with self.subTest(kind=kind):
                channel = (self.generation() if kind == "generation" else
                           self.interactive() if kind == "interactive" else
                           self.program(direct) if kind == "direct" else
                           self.program(investigation, kind="loop" if kind == "loop"
                                        else "workflow"))
                protocol = ScriptProtocol([event] if kind in ("generation", "interactive", "direct")
                                          else [event, tool_result(("end", '{"answer":"done"}'))])
                session, ref, result = await self.completed(channel, protocol)
                self.assertEqual(result["status"], "completed")
                self.assert_responses(session)
                selected = next(ref for ref, req in self.requests(session).items()
                                if req.get("result", {}).get("text") == event["text"])
                self.assertEqual(session.response(selected)["blocks"], event["blocks"])
                delivered = session.response(selected)
                delivered["blocks"][0]["text"] = "mutated"
                self.assertEqual(session.response(selected)["blocks"], event["blocks"])
                self.assertIn(ref, self.requests(session))

    async def test_child_ask_and_protocol_adoption_survive_business_failure(self):
        parent = Lane([create_call("a"), observe_child(), message_call("ask", "status?"),
                       text_result("done")])
        child = Lane([tool_result(("end", '{"answer":"found"}')), text_result("reply")])
        session, _, result = await self.completed(
            self.interactive(delegation=DELEGATION),
            RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}))
        self.assertEqual(result["status"], "completed")
        self.assert_responses(session)
        self.assertEqual(len(self.requests(session)), 6)
        self.assertEqual(sum(req["purpose"] == "ask"
                             for req in self.requests(session).values()), 1)
        def reject(*_args):
            raise ValueError("business rejects adopted response")
        channel = self.generation()
        channel.read_output = reject
        session, ref, result = await self.completed(channel, ScriptProtocol([text_result("saved")]))
        self.assertEqual(result["status"], "failed")
        self.assertEqual(session.response(ref)["text"], "saved")

    async def test_real_summary_and_replacement_restore_original_answer_window(self):
        async def advance(_checkpoint, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", compact.MATERIAL))
        fetch = self.tool(compact.TOOL_TEXT)
        session = self.create(self.program(advance, tools=["fetch"]),
                              compact.ScriptedProtocol(compact._investigation_script()),
                              tools=[fetch], providers=[compact.PROVIDER])
        result = await (await session.submit(request_id="first", content="go")).wait()
        self.assertEqual(result["status"], "completed")
        await session.when_idle()
        self.assert_responses(session)
        requests = self.requests(session)
        summary_ref = next(ref for ref, req in requests.items() if req["purpose"] == "summary")
        replacement_ref = next(ref for ref, req in requests.items() if "replaces" in req)
        self.assertEqual(session.response(summary_ref)["text"], compact.SHORT_SUMMARY)
        self.assertEqual(session.response(replacement_ref)["stop"], "tools")
        summary = requests[summary_ref]
        source = summary["historySource"]
        span = source["range"]
        raw = session._journal.snapshot(until_seq=source["untilCommit"])
        receipts = [record for key, record in raw.items()
                    if key.startswith("message:" + source["conversationId"] + ":")
                    and record.get("role") == "tool"]
        in_range = {raw["call:" + item["callRef"]]["prepared"]["q"] for item in receipts
                    if span["from"] <= item["index"] < span["to"]}
        tail = {raw["call:" + item["callRef"]]["prepared"]["q"] for item in receipts
                if item["index"] >= span["to"]}
        self.assertTrue(in_range)
        self.assertTrue(tail)
        reads = []
        def deny_tail(access):
            reads.append(copy.deepcopy(access))
            return access.get("tool", {}).get("arguments", {}).get("q") not in tail
        session.authorize = deny_tail
        self.assertEqual(session.response(summary_ref)["text"], compact.SHORT_SUMMARY)
        self.assertEqual({a["tool"]["arguments"]["q"] for a in reads if "tool" in a}, in_range)
        self.assert_error("forbidden", 403, lambda: session.response(replacement_ref))
        session.authorize = lambda _: True
        self.assert_error("response-not-found", 404,
                          lambda: session.response(requests[replacement_ref]["replaces"]))

    async def test_syntax_pending_unknown_and_base_denial_precedence(self):
        session = self.create(self.generation(), PendingProtocol())
        await session.submit(request_id="first", content="go")
        await asyncio.wait_for(session.protocol.started.wait(), 2)
        ref = next(iter(self.requests(session)))
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            session.authorize = mock.Mock(return_value=decision)
            for candidate in (ref, "unknown opaque/reference"):
                self.assert_error(code, status, lambda: session.response(candidate))
            self.assertEqual(session.authorize.call_count, 2)
            self.assertTrue(all(call.args[0]["sources"] == []
                                and "model" not in call.args[0]
                                for call in session.authorize.call_args_list))
        session.authorize = lambda _: True
        self.assert_error("response-not-found", 404, lambda: session.response(ref))
        self.assert_error("response-not-found", 404, lambda: session.response("absent"))
        await session.close()
        session.authorize = mock.Mock(side_effect=AssertionError("invalid reference callback"))
        for invalid in (None, [], {}, True, 0, ""):
            self.assert_error("response-not-found", 404, lambda: session.response(invalid))
        session.authorize.assert_not_called()
        self.assert_error("session-closed", 503, lambda: session.response(ref))

    async def test_original_model_key_gate_and_exact_delivery_order(self):
        session, call, tool = await self.completed_tool({}, "saved")
        ref = list(self.requests(session))[-1]
        reads = []
        session.authorize = lambda access: reads.append(copy.deepcopy(access)) or True
        self.assertEqual(session.response(ref), self.expected(session, ref))
        self.assertEqual([("model" if "model" in a else "tool" if "tool" in a else "base")
                          for a in reads], ["base", "model", "tool", "base", "model", "tool"])
        for access in reads:
            self.assertEqual(access["action"], "read")
            if "model" in access:
                self.assertEqual(access["model"], "prov/text")
                self.assertEqual(access["sources"], [])
                self.assertNotIn("tool", access)
            if "tool" in access:
                self.assertEqual(access["sources"], ["original-source"])
                self.assertNotIn("model", access)
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            session.authorize = lambda access: decision if "model" in access else True
            self.assert_error(code, status, lambda: session.response(ref))
        tool.sources = ["new-source"]
        session.tools.clear()
        session.model_entry = {"id": "new", "contextTokens": 10}
        session.provider = {"id": "new"}
        reads.clear()
        session.authorize = lambda access: reads.append(copy.deepcopy(access)) or True
        self.assertEqual(session.response(ref)["model"], "prov/text")
        self.assertTrue(all(a["sources"] == ["original-source"] for a in reads if "tool" in a))

    async def test_source_only_prepared_ref_denial_precedes_artifact_io(self):
        session, _call, _tool = await self.completed_tool({"q": "x" * 70000}, "result")
        ref = list(self.requests(session))[-1]
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            reads = []
            def authorize(access):
                reads.append(copy.deepcopy(access))
                return decision if access["sources"] else True
            session.authorize = authorize
            before = self.unchanged(session)
            with mock.patch.object(evidence, "read", side_effect=AssertionError("early IO")):
                self.assert_error(code, status, lambda: session.response(ref))
            self.assertNotIn("tool", reads[-1])
            self.assertEqual(reads[-1]["sources"], ["original-source"])
            self.assertEqual(self.unchanged(session), before)

    async def test_each_callback_and_final_revocation_identity_and_close_withholds_result(self):
        for boundary in range(1, 7):
            for outcome, code, status in ((False, "forbidden", 403),
                                          (None, "authorization-unavailable", 503),
                                          ("principal", "forbidden", 403),
                                          ("close", "session-closed", 503)):
                with self.subTest(boundary=boundary, outcome=outcome):
                    session, _call, _tool = await self.completed_tool({}, "saved")
                    ref = list(self.requests(session))[-1]
                    count = 0
                    def authorize(_access):
                        nonlocal count
                        count += 1
                        if count == boundary:
                            if outcome == "principal":
                                session.principal["id"] = "other"
                            elif outcome == "close":
                                helpers.synchronous(session.close())
                            else:
                                return outcome
                        return True
                    session.authorize = authorize
                    before = self.unchanged(session)
                    self.assert_error(code, status, lambda: session.response(ref))
                    self.assertEqual(count, boundary)
                    self.assertEqual(self.unchanged(session), before)
                    session.principal = dict(PRINCIPAL)
                    session.authorize = lambda _: True
    async def test_reentrant_first_base_model_source_keeps_fixed_seq_and_producers(self):
        for stage in ("base", "model", "tool"):
            with self.subTest(stage=stage):
                session, call, _tool = await self.completed_tool({"q": "original"}, "saved")
                ref = list(self.requests(session))[-1]
                fixed = self.expected(session, ref)
                branch = session.view()["branch"]
                point = session.safe_points()["items"][0]
                entered, reads, admitted = False, [], []
                def authorize(access):
                    nonlocal entered
                    reads.append(copy.deepcopy(access))
                    label = "model" if "model" in access else "tool" if "tool" in access else "base"
                    if not entered and label == stage:
                        entered = True
                        session.rewind(operation_id="read-fork", point_id=point["pointId"],
                                       expected_head=branch)
                        admitted.append(helpers.synchronous(session.submit(
                            request_id="later", content="later")))
                        session._journal.append([{"id": "call:" + call["callRef"], "value": {
                            **call, "prepared": {"q": "changed after capture"}}}])
                    return True
                session.authorize = authorize
                self.assertEqual(session.response(ref), fixed)
                self.assertTrue(entered)
                self.assertTrue(all(access["tool"]["arguments"] == {"q": "original"}
                                    for access in reads if access.get("tool", {}).get("name") == "fetch"))
                self.assertGreater(session._journal.seq, fixed["commitSeq"])
                session.authorize = lambda _: True
                await admitted[0].wait()

    async def test_later_unrelated_sources_and_old_branch_cannot_change_original_selection(self):
        session, _call, _tool = await self.completed_tool({"q": "prefix"}, "saved")
        ref = list(self.requests(session))[-1]
        first = self.expected(session, ref)
        point = session.safe_points()["items"][-1]
        session.protocol = ScriptProtocol([tool_result(("fetch", '{"q":"later"}')),
                                           text_result("later")])
        await (await session.submit(request_id="later", content="later")).wait()
        await session.when_idle()
        later_ref = list(self.requests(session))[-1]
        reads = []
        def authorize(access):
            reads.append(copy.deepcopy(access))
            return access.get("tool", {}).get("arguments") != {"q": "later"}
        session.authorize = authorize
        self.assertEqual(session.response(ref), {**first, "commitSeq": session._journal.seq})
        self.assertFalse(any(a.get("tool", {}).get("arguments") == {"q": "later"} for a in reads))
        self.assert_error("forbidden", 403, lambda: session.response(later_ref))
        session.authorize = lambda _: True
        session.rewind(operation_id="old-branch", point_id=point["pointId"],
                       expected_head=session.view()["branch"])
        session.authorize = authorize
        self.assertEqual(session.response(ref), {**first, "commitSeq": session._journal.seq})

    async def test_cold_removed_catalog_callbacks_are_sealed_and_original_sources_survive(self):
        session, _call, tool = await self.completed_tool({"q": "x" * 70000}, {"secret": "x" * 9000})
        ref = list(self.requests(session))[-1]
        expected = self.expected(session, ref)
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        provider = copy.deepcopy(PROVIDER)
        provider["models"] = [{"id": "new", "contextTokens": 64, "maxOutputTokens": 16}]
        cold = self.create(self.interactive(model="prov/new"), mock.Mock(), providers=[provider],
                           data_dir=directory, session_id=session.session_id)
        reads = []
        cold.authorize = lambda access: reads.append(copy.deepcopy(access)) or True
        before = self.unchanged(cold)
        with mock.patch.object(cold, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(cold, "recover", side_effect=AssertionError), \
                mock.patch.object(cold, "_sources_for", side_effect=AssertionError), \
                mock.patch.object(cold, "_check_tool", side_effect=AssertionError), \
                mock.patch.object(cold._journal, "append", side_effect=AssertionError), \
                mock.patch.object(time_util, "now", side_effect=AssertionError), \
                mock.patch.object(tool, "parse", side_effect=AssertionError), \
                mock.patch.object(tool, "execute", side_effect=AssertionError), \
                mock.patch.object(tool, "to_model", side_effect=AssertionError):
            self.assertEqual(cold.response(ref), expected)
        self.assertEqual(self.unchanged(cold), before)
        cold.protocol.stream.assert_not_called()
        self.assertTrue(all(a["model"] == "prov/text" for a in reads if "model" in a))
        self.assertTrue(all(a["sources"] == ["original-source"] for a in reads if a["sources"]))
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            cold.authorize = lambda a: decision if a["sources"] else True
            self.assert_error(code, status, lambda: cold.response(ref))
        # A new tool with the old name cannot rename old material permissions.
        new_tool = self.tool("new")
        new_tool.sources = ["new-source"]
        cold.tools = [new_tool]
        cold.authorize = lambda a: a["sources"] != ["original-source"]
        self.assert_error("forbidden", 403, lambda: cold.response(ref))

    async def test_raw_selected_artifact_observe_and_ask_close_over_original_sources(self):
        value = {"private": "x" * 9000}
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{}')), tool_result(read_call(evidence.ref_for(value))),
            text_result("done")]), tools=[self.tool(value)])
        await (await session.submit(request_id="first", content="go")).wait()
        raw_refs = list(self.requests(session))[1:]
        declaration = copy.deepcopy(DELEGATION)
        declaration["targets"]["probe"]["tools"] = ["fetch"]
        parent = Lane([create_call("a"), observe_child(), message_call("ask", "status?"), text_result("done")])
        child = Lane([tool_result(("fetch", '{}')), tool_result(("end", '{"answer":"child"}')),
                      text_result("reply")])
        coordinated = self.create(self.interactive(tools=["fetch"], delegation=declaration),
                                  RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}),
                                  tools=[self.tool(value)])
        await (await coordinated.submit(request_id="first", content="go")).wait()
        selected = [(session, ref) for ref in raw_refs]
        selected.extend((coordinated, ref) for ref, req in self.requests(coordinated).items()
                        if req["purpose"] == "ask" or req.get("result", {}).get("text") == "done")
        for target, ref in selected:
            self.assertEqual(target.response(ref), self.expected(target, ref))
            for decision, code, status in ((False, "forbidden", 403),
                                           (None, "authorization-unavailable", 503)):
                reads = []
                def authorize(access):
                    reads.append(copy.deepcopy(access))
                    return decision if access["sources"] == ["original-source"] else True
                target.authorize = authorize
                before = self.unchanged(target)
                self.assert_error(code, status, lambda: target.response(ref))
                self.assertTrue(any(a["sources"] == ["original-source"] for a in reads))
                self.assertEqual(self.unchanged(target), before)
            target.authorize = lambda _: True

    async def test_pending_ask_material_uses_saved_target_without_its_own_receipt(self):
        declaration = copy.deepcopy(DELEGATION)
        declaration["targets"]["probe"]["tools"] = ["fetch"]
        protocol = asks.HeldAskProtocol({
            PARENT_MARKER: Lane([create_call("a"), observe_child(), message_call("ask", "status?"),
                                 text_result("done")]),
            CHILD_MARKER: Lane([tool_result(("fetch", '{}')),
                                tool_result(("end", '{"answer":"child"}'))])})
        session = self.create(self.interactive(tools=["fetch"], delegation=declaration), protocol,
                              tools=[self.tool("child source")])
        submission = await session.submit(request_id="first", content="go")
        await asyncio.wait_for(protocol.started.wait(), 2)
        ref = next(ref for ref, req in self.requests(session).items() if req["purpose"] == "ask")
        full = session._journal.snapshot()
        owner = usage._metadata_owner(full)
        material = MaterialRead(session, owner, full)
        selected = request_material.producers(session, full, session._journal.seq, ref, material)
        self.assertTrue(selected)
        self.assertTrue(all(call["name"] != "conversation_message" for _, call, _ in selected))
        self.assertFalse(any(call["name"] == "conversation_message" for call in session._calls.values()))
        session.authorize = lambda a: a["sources"] != ["original-source"]
        self.assert_error("forbidden", 403, lambda: material.authorize(selected))
        self.assert_error("response-not-found", 404, lambda: session.response(ref))
        session.authorize = lambda _: True
        protocol.release.set()
        self.assertEqual((await submission.wait())["status"], "completed")
        self.assertEqual(session.response(ref)["text"], "frozen answer")

    async def test_loop_older_round_and_recovery_same_key_old_cid(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        async def advance(_checkpoint, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))
        session = self.create(self.program(advance, kind="loop"), ScriptProtocol([
            text_result("one"), tool_result(("end", '{"answer":"one"}')),
            tool_result(("end", '{"answer":"two"}'))]))
        await (await session.submit(request_id="first", content="go")).wait()
        originals = {ref: self.expected(session, ref) for ref in self.requests(session)}
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await session.when_idle()
        for ref, expected in originals.items():
            self.assertEqual(session.response(ref), {**expected, "commitSeq": session._journal.seq})
        # Reuse the real interrupted investigation/child/ask recovery fixture.
        # It explicitly recovers into a new lifecycle at the same root key.
        create = self.create
        def captured_create(*args, **kwargs):
            self.latest = create(*args, **kwargs)
            return self.latest
        self.create = captured_create
        self.assert_partition = helpers.SessionUsageTests.assert_partition.__get__(self)
        await helpers.SessionUsageTests.test_recovery_rebuilds_root_without_losing_old_child_or_ask(self)
        self.assert_responses(self.latest)
    async def test_missing_or_malformed_history_basis_payload_and_no_result_priority(self):
        session, _call, _tool = await self.completed_tool({}, "saved")
        ref = list(self.requests(session))[-1]
        key = "request:" + ref
        original = copy.deepcopy(self.requests(session)[ref])
        source = original["historySource"]
        corruptions = [None, [], {**source, "extra": True},
                       {**source, "untilCommit": True}, {**source, "untilCommit": 0},
                       {**source, "untilCommit": 2**53},
                       {**source, "untilCommit": session._journal.seq},
                       {**source, "branchId": None}, {**source, "head": "absent"},
                       {**source, "conversationKey": "conversation:missing"},
                       {**source, "conversationId": "other"}]
        variants = [({name: value for name, value in original.items() if name != "historySource"},
                     "authorization-unavailable")]
        variants.extend(({**original, "historySource": bad}, "corrupt-session")
                        for bad in corruptions)
        variants.append(({**original, "messages": [{"role": "user", "content": "equal text is no origin"}]},
                         "corrupt-session"))
        variants.append(({**original, "historySource": {**source, "branchId": None, "head": None}},
                         "corrupt-session"))
        self.assertTrue(any(message.get("responseRef")
                            for message in original["messages"]
                            if message.get("role") == "assistant"))
        for damaged, code in variants:
            with self.subTest(code=code, history=damaged.get("historySource")):
                basis = damaged.get("historySource")
                writer_rejects = (
                    not isinstance(basis, dict)
                    or basis.get("conversationKey") != source["conversationKey"]
                    or basis.get("conversationId") != source["conversationId"])
                if writer_rejects:
                    before = self.unchanged(session)
                    records = copy.deepcopy(session._journal.records)
                    self.assert_error("corrupt-session", 503, lambda:
                                      session._journal.append([
                                          {"id": key, "value": damaged}]))
                    self.assertEqual(self.unchanged(session), before)
                    self.assertEqual(session._journal.records, records)
                    # Legacy messages bypass only the explicit-ref writer gate;
                    # keep every body, block and original identity/pairing field.
                    damaged = copy.deepcopy(damaged)
                    for message in damaged["messages"]:
                        if message.get("role") == "assistant":
                            message.pop("responseRef", None)
                session._journal.append([{"id": key, "value": damaged}])
                before = self.unchanged(session)
                with mock.patch.object(
                        request_material.compaction, "source_messages",
                        wraps=request_material.compaction.source_messages) as match_payload:
                    self.assert_error(code, 503, lambda: session.response(ref))
                    if writer_rejects:
                        # These fail on source shape/identity before payload matching.
                        match_payload.assert_not_called()
                self.assertEqual(self.unchanged(session), before)
                no_result = {name: value for name, value in damaged.items() if name != "result"}
                session._journal.append([{"id": key, "value": no_result}])
                before = self.unchanged(session)
                self.assert_error("response-not-found", 404, lambda: session.response(ref))
                self.assertEqual(self.unchanged(session), before)
        session._journal.append([{"id": key, "value": original}])
        self.assertEqual(session.response(ref), self.expected(session, ref))

    async def test_known_content_owner_damage_and_irrelevant_budget_attempts(self):
        session, ref, _result = await self.completed()
        records = session._journal.snapshot()
        request = records["request:" + ref]
        damaged = copy.deepcopy(records)
        damaged["request:" + ref]["result"]["text"] = "not canonical blocks"
        with mock.patch.object(session._journal, "snapshot", return_value=damaged):
            session.authorize = lambda _: False
            self.assert_error("forbidden", 403, lambda: session.response(ref))
            session.authorize = lambda _: True
            self.assert_error("corrupt-session", 503, lambda: session.response(ref))
        damaged = copy.deepcopy(records)
        damaged["request:" + ref]["owner"]["submissionId"] = "unknown"
        with mock.patch.object(session._journal, "snapshot", return_value=damaged):
            self.assert_error("corrupt-session", 503, lambda: session.response(ref))
        # Response projects neither attempt details nor numeric budget values.
        damaged = copy.deepcopy(records)
        for key in list(damaged):
            if key.startswith("attempt:"):
                del damaged[key]
        damaged["request:" + ref]["contextBudget"] = {"contextTokens": "damaged"}
        with mock.patch.object(session._journal, "snapshot", return_value=damaged):
            self.assertEqual(session.response(ref), self.expected(session, ref))

    async def test_real_rolling_summary_and_replacement_exclude_future_material(self):
        class RollingProtocol(compact.ScriptedProtocol):
            def __init__(self):
                super().__init__([])
                self.fetches = 0
            def stream(self, request):
                self.requests.append(request)
                if "tools" not in request["payload"]:
                    return self._stream(compact.SHORT_SUMMARY)
                if self.fetches < 6:
                    self.fetches += 1
                    return self._stream(tool_result(("fetch", json.dumps({"q": str(self.fetches)}))))
                return self._stream(tool_result(("end", '{"answer":"done"}')))
        async def advance(_checkpoint, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", compact.MATERIAL))
        session = self.create(self.program(advance, tools=["fetch"]), RollingProtocol(),
                              tools=[self.tool(compact.TOOL_TEXT)], providers=[compact.PROVIDER])
        self.assertEqual((await (await session.submit(request_id="first", content="go")).wait())["status"],
                         "completed")
        await session.when_idle()
        spans = [value for key, value in session._journal.records.items() if key.startswith("compaction:")]
        self.assertGreaterEqual(len(spans), 2)
        self.assertTrue(any("previous" in span for span in spans))
        self.assert_responses(session)
        first = spans[0]
        first_replacement = self.requests(session)[first["replacement"]]
        original = session._journal.snapshot(until_seq=first_replacement["historySource"]["untilCommit"])
        earlier = {call["prepared"]["q"] for key, call in original.items()
                   if key.startswith("call:") and call.get("name") == "fetch"}
        reads = []
        def authorize(access):
            reads.append(copy.deepcopy(access))
            arguments = access.get("tool", {}).get("arguments", {})
            return "q" not in arguments or arguments["q"] in earlier
        session.authorize = authorize
        self.assertEqual(session.response(first["replacement"])["stop"], "tools")
        self.assertTrue(all(a["tool"]["arguments"]["q"] in earlier for a in reads if "tool" in a))
        self.assert_error("forbidden", 403, lambda: session.response(spans[-1]["replacement"]))

    async def test_no_grants_cache_after_metadata_or_model_revoke_material(self):
        for boundary in ("base", "model"):
            session, _call, _tool = await self.completed_tool({}, "saved")
            ref = list(self.requests(session))[-1]
            counts, revoked = {"base": 0, "model": 0}, False
            def authorize(access):
                nonlocal revoked
                if "tool" in access:
                    return not revoked
                label = "model" if "model" in access else "base"
                counts[label] += 1
                if label == boundary and counts[label] == 2:
                    revoked = True
                return True
            session.authorize = authorize
            self.assert_error("forbidden", 403, lambda: session.response(ref))
            self.assertTrue(revoked)


if __name__ == "__main__":
    unittest.main()
