"""Public original JSON value slices with fixed scope and current reads."""

import asyncio
import copy
import hashlib
import json
import unittest
from unittest import mock

from solaris_agent import define_tool
from solaris_agent.core.tool import evidence
from solaris_agent.util import time as time_util

from . import test_session_usage as helpers
from .fakes import FakeProtocol, PROVIDER
from .test_branch_artifact import read_call
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, message_call,
                              observe_child, text_result, tool_result)
from .test_loop import FakeClock
from .test_workflow import ScriptProtocol

ROOT = "conversation:investigation:scan"


class SessionToolValueTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    interactive = helpers.SessionUsageTests.interactive
    generation = helpers.SessionUsageTests.generation
    program = helpers.SessionUsageTests.program
    assert_error = helpers.SessionUsageTests.assert_error
    unchanged = helpers.SessionUsageTests.unchanged

    def tool(self, value, *, parse=None, execute=None):
        return define_tool(name="fetch", description="Fetch saved material.",
                           parameters={"type": "object"}, sources=["original-source"],
                           parse=parse, execute=(lambda _: value)
                           if execute is None else execute)

    async def completed(self, arguments, value, *, parse=None):
        tool = self.tool(value, parse=parse)
        provider = copy.deepcopy(PROVIDER)
        provider["models"][0]["contextTokens"] = 1000000
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", json.dumps(arguments, ensure_ascii=False))),
            text_result("done")]), tools=[tool], providers=[provider])
        self.assertEqual((await (await session.submit(request_id="r1", content="go")).wait())["status"],
                         "completed")
        await session.when_idle()
        [call] = session._calls.values()
        return session, call, tool

    def read(self, session, call, field="arguments", *, request_id="r1", **options):
        return session.read_tool_value(
            request_id=request_id, call_ref=call["callRef"], field=field,
            conversation_id=session.conversation["conversationId"], **options)

    def restore_bytes(self, session, call, field, expected, *, max_bytes=4093,
                      options=None):
        options = {} if options is None else options
        offset, chunks = 0, []
        digest = hashlib.sha256(expected).hexdigest()
        while True:
            page = (self.read(session, call, field, offset=offset,
                              max_bytes=max_bytes, **options)
                    if "investigation_ref" not in options else
                    session.read_tool_value(call_ref=call["callRef"], field=field,
                                            offset=offset, max_bytes=max_bytes,
                                            **options))
            self.assertEqual(set(page), {"text", "nextOffset", "done", "bytes", "sha256"})
            data = page["text"].encode("utf-8")
            self.assertLessEqual(len(data), max_bytes)
            self.assertEqual((page["bytes"], page["sha256"]), (len(expected), digest))
            self.assertEqual(page["nextOffset"], offset + len(data))
            chunks.append(data)
            if page["done"]:
                break
            self.assertGreater(page["nextOffset"], offset)
            offset = page["nextOffset"]
        self.assertEqual(b"".join(chunks), expected)
        return page

    async def until(self, predicate):
        async def wait():
            while not predicate():
                await asyncio.sleep(0)
        await asyncio.wait_for(wait(), 3)

    async def test_inline_null_false_nested_unicode_quotes_and_backslashes(self):
        values = [None, False, {"nested": [None, False, 0, "汉字🙂", '"\\\n']}]
        for value in values:
            with self.subTest(value=value):
                session, call, _tool = await self.completed({}, value)
                before = self.unchanged(session)
                self.restore_bytes(session, call, "arguments", b"{}", max_bytes=2)
                self.restore_bytes(session, call, "evidence", evidence.serialize(value), max_bytes=5)
                self.assertEqual(self.unchanged(session), before)
                fact = session.tool_facts(request_id="r1",
                                          conversation_id=session.conversation["conversationId"])["items"][0]
                page = self.read(session, call, "evidence")
                self.assertEqual((page["bytes"], page["sha256"]),
                                 (fact["evidence"]["ref"]["bytes"], fact["evidence"]["ref"]["sha256"]))
        session, call, _tool = await self.completed(None, {"exists": True})
        self.assert_error("tool-value-not-found", 404, lambda: self.read(session, call))

    async def test_large_inline_and_prepared_ref_and_evidence_artifact_restore_exact_addresses(self):
        for size in (9000, 70000):
            with self.subTest(size=size):
                prepared = {"q": "a" * size, "text": "汉🙂\\\""}
                value = {"secret": "字🙂" * 11000, "null": None}
                session, call, _tool = await self.completed(prepared, value)
                self.assertEqual("preparedRef" in call["prepared"], size == 70000)
                self.assertIn("artifactRef", call["evidence"])
                before = self.unchanged(session)
                for field, original in (("arguments", prepared), ("evidence", value)):
                    page = self.restore_bytes(session, call, field, evidence.serialize(original))
                    fact = session.tool_facts(request_id="r1", conversation_id=
                                              session.conversation["conversationId"])["items"][0]
                    self.assertEqual((page["bytes"], page["sha256"]),
                                     (fact["prepared" if field == "arguments" else "evidence"]["ref"]["bytes"],
                                      fact["prepared" if field == "arguments" else "evidence"]["ref"]["sha256"]))
                self.assertEqual(self.unchanged(session), before)

    async def test_utf8_start_end_eof_and_text_budget(self):
        session, call, _tool = await self.completed({"q": "汉🙂字"}, "汉🙂")
        data = evidence.serialize("汉🙂")
        first = self.read(session, call, "evidence", max_bytes=3)
        self.assertEqual(first["text"], '"')
        self.assertEqual(first["nextOffset"], 1)
        second = self.read(session, call, "evidence", offset=1, max_bytes=3)
        self.assertEqual(second["text"], "汉")
        self.assertEqual(second["nextOffset"], 4)
        for offset in (2, 3, 5, 6, 7, len(data) + 1):
            self.assert_error("invalid-fact-range", 400,
                              lambda: self.read(session, call, "evidence", offset=offset))
        self.assert_error("fact-page-too-small", 400,
                          lambda: self.read(session, call, "evidence", offset=4, max_bytes=3))
        eof = self.read(session, call, "evidence", offset=len(data), max_bytes=1)
        self.assertEqual((eof["text"], eof["nextOffset"], eof["done"]), ("", len(data), True))
        self.assertGreater(len(evidence.serialize(first)), 3)

    async def test_shape_range_scope_and_basic_read_precedence(self):
        session, call, _tool = await self.completed({}, None)
        cid = session.conversation["conversationId"]
        valid = dict(request_id="r1", call_ref=call["callRef"], field="evidence", conversation_id=cid)
        for replacement in ({"request_id": ""}, {"request_id": []}, {"call_ref": ""},
                            {"call_ref": []}, {"conversation_id": ""},
                            {"conversation_id": None}, {"investigation_ref": ROOT}):
            self.assert_error("invalid-fact-scope", 400,
                              lambda: session.read_tool_value(**{**valid, **replacement}))
        for replacement in ({"field": "rawArguments"}, {"field": []}, {"field": None},
                            *({"offset": value} for value in (-1, True, 0.0, [], 2**53)),
                            *({"max_bytes": value} for value in (0, True, 1.0, [], 65537))):
            self.assert_error("invalid-fact-range", 400,
                              lambda: session.read_tool_value(**{**valid, **replacement}))
        for value in (0, True, "1", [], session._journal.seq + 1, 2**53):
            self.assert_error("invalid-commit", 400,
                              lambda: self.read(session, call, until_commit=value))
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            reads = []
            session.authorize = lambda access: reads.append(copy.deepcopy(access)) or decision
            for replacement in ({}, {"request_id": "absent"}, {"call_ref": "absent"},
                                {"conversation_id": "absent"}):
                self.assert_error(code, status,
                                  lambda: session.read_tool_value(**{**valid, **replacement}))
            self.assertEqual(len(reads), 4)
            self.assertTrue(all("tool" not in access for access in reads))
        session.authorize = lambda _: True
        for replacement in ({"request_id": "absent"}, {"call_ref": "absent"},
                            {"conversation_id": "absent"}):
            self.assert_error("investigation-forbidden", 403,
                              lambda: session.read_tool_value(**{**valid, **replacement}))
        generation = self.create(self.generation(), FakeProtocol())
        self.assert_error("unsupported-capability", 400,
                          lambda: generation.read_tool_value(**valid))
        generation.authorize = lambda _: False
        self.assert_error("forbidden", 403, lambda: generation.read_tool_value(**valid))

    async def test_missing_fields_do_not_fall_back_to_raw_receipt_or_orphan_file(self):
        tool = self.tool(None)
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", 'not JSON'), ("unregistered", '{}')),
            text_result("done")]), tools=[tool])
        await (await session.submit(request_id="r1", content="go")).wait()
        evidence.materialize({"orphan": True}, evidence.artifacts_dir(session))
        for call in session._calls.values():
            for field in ("arguments", "evidence"):
                self.assert_error("tool-value-not-found", 404,
                                  lambda: self.read(session, call, field))
        session, call, _tool = await self.completed({}, None)
        # A top-level null is missing, whereas {value:null} above is saved JSON.
        session._append([{"id": "call:" + call["callRef"], "value": {**call, "evidence": None}}])
        self.assert_error("tool-value-not-found", 404, lambda: self.read(session, call, "evidence"))

    async def test_failed_and_unknown_calls_keep_readable_prepared_without_becoming_success(self):
        def fail(_context):
            raise ValueError("tool failed")
        tool = self.tool(None, execute=fail)
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"failed"}')), text_result("done")]), tools=[tool])
        await (await session.submit(request_id="r1", content="go")).wait()
        [call] = session._calls.values()
        self.assertEqual(call["status"], "failed")
        self.assertEqual(json.loads(self.read(session, call)["text"]), {"q": "failed"})
        self.assert_error("tool-value-not-found", 404, lambda: self.read(session, call, "evidence"))
        entered, release = asyncio.Event(), asyncio.Event()
        async def execute(_context):
            entered.set()
            await release.wait()
            return {"done": True}
        channel = self.interactive(tools=["fetch"])
        tool = self.tool(None, execute=execute)
        session = self.create(channel, ScriptProtocol([
            tool_result(("fetch", '{"q":"unknown"}')), text_result("done")]), tools=[tool])
        await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        [call] = session._calls.values()
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        cold = self.create(self.interactive(), mock.Mock(), data_dir=directory,
                           session_id=session.session_id)
        before = self.unchanged(cold)
        self.assertEqual(json.loads(self.read(cold, call)["text"]), {"q": "unknown"})
        self.assertEqual(self.unchanged(cold), before)
        self.assertEqual(cold.tool_facts(request_id="r1", conversation_id=
                                        cold.conversation["conversationId"])["items"][0]["status"], "unknown")

    async def test_saved_evidence_on_failed_or_unknown_call_remains_original_value(self):
        session, call, _tool = await self.completed({}, {"saved": [None, False, "字"]})
        expected = evidence.serialize({"saved": [None, False, "字"]})
        for code, status in (("tool-failed", "failed"), ("result-unknown", "unknown")):
            terminal = {**call, "status": "failed", "error": {"code": code, "message": code}}
            session._append([{"id": "call:" + call["callRef"], "value": terminal}])
            before = self.unchanged(session)
            self.restore_bytes(session, call, "evidence", expected, max_bytes=5)
            self.assertEqual(session.tool_facts(request_id="r1", conversation_id=
                                              session.conversation["conversationId"])["items"][0]["status"], status)
            self.assertEqual(self.unchanged(session), before)

    async def test_source_only_ref_denial_precedes_artifact_io_and_original_sources_survive(self):
        session, call, tool = await self.completed({"q": "x" * 70000}, {"result": "x" * 9000})
        tool.sources = ["changed-source"]
        session.tools.clear()
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            accesses = []
            def authorize(access):
                accesses.append(copy.deepcopy(access))
                return decision if access.get("sources") == ["original-source"] else True
            session.authorize = authorize
            before = self.unchanged(session)
            with mock.patch.object(evidence, "read", side_effect=AssertionError("premature artifact IO")):
                self.assert_error(code, status, lambda: self.read(session, call, "evidence"))
            self.assertEqual(self.unchanged(session), before)
            self.assertNotIn("tool", accesses[-1])
        accesses = []
        session.authorize = lambda access: accesses.append(copy.deepcopy(access)) or True
        page = self.read(session, call)
        self.assertEqual(page["bytes"], len(evidence.serialize({"q": "x" * 70000})))
        self.assertTrue(all(access["sources"] == ["original-source"] for access in accesses
                            if access.get("sources")))

    async def test_evidence_artifact_is_not_read_before_producer_grant(self):
        session, call, _tool = await self.completed({}, "x" * 9000)
        session.authorize = lambda access: False if "tool" in access else True
        with mock.patch.object(evidence, "read", side_effect=AssertionError("premature evidence IO")):
            self.assert_error("forbidden", 403, lambda: self.read(session, call, "evidence"))

    async def test_final_metadata_material_revoke_identity_close_withhold_buffers(self):
        for stage in ("producer", "metadata-final", "producer-final"):
            for outcome, code, status in ((False, "forbidden", 403),
                                          (None, "authorization-unavailable", 503),
                                          ("principal", "forbidden", 403),
                                          ("close", "session-closed", 503)):
                with self.subTest(stage=stage, outcome=outcome):
                    session, call, _tool = await self.completed({}, "x" * 9000)
                    metadata = producers = 0
                    def authorize(access):
                        nonlocal metadata, producers
                        if "tool" in access:
                            producers += 1
                            selected = (stage == "producer" and producers == 1
                                        or stage == "producer-final" and producers == 2)
                        else:
                            metadata += 1
                            selected = stage == "metadata-final" and metadata == 2
                        if selected:
                            if outcome == "principal":
                                session.principal["id"] = "changed"
                            elif outcome == "close":
                                helpers.synchronous(session.close())
                            else:
                                return outcome
                        return True
                    session.authorize = authorize
                    before = self.unchanged(session)
                    self.assert_error(code, status, lambda: self.read(session, call, "evidence"))
                    self.assertEqual(self.unchanged(session), before)
        session, call, _tool = await self.completed({}, {"secret": True})
        revoked, metadata = False, 0
        def revoke(access):
            nonlocal metadata, revoked
            if "tool" not in access:
                metadata += 1
                if metadata == 2:
                    revoked = True
                return True
            return not revoked
        session.authorize = revoke
        self.assert_error("forbidden", 403, lambda: self.read(session, call, "evidence"))

    async def test_missing_malformed_digest_size_utf8_and_non_json_artifacts_are_corrupt(self):
        for field in ("arguments", "evidence"):
            for failure in ("missing", "digest", "size", "utf8", "json", "constant"):
                with self.subTest(field=field, failure=failure):
                    session, call, _tool = await self.completed({"q": "x" * 70000}, "x" * 9000)
                    name = "prepared" if field == "arguments" else "evidence"
                    ref_name = "preparedRef" if field == "arguments" else "artifactRef"
                    marker = call[name]
                    path = evidence.artifacts_dir(session) / (marker[ref_name] + ".json")
                    if failure == "missing":
                        path.unlink()
                    elif failure == "digest":
                        path.write_bytes(b"null")
                    elif failure == "size":
                        session._append([{"id": "call:" + call["callRef"], "value": {
                            **call, name: {**marker, "bytes": marker["bytes"] + 1}}}])
                    else:
                        raw = {"utf8": b'"\xff"', "json": b"{bad}", "constant": b"NaN"}[failure]
                        digest = hashlib.sha256(raw).hexdigest()
                        (evidence.artifacts_dir(session) / (digest + ".json")).write_bytes(raw)
                        session._append([{"id": "call:" + call["callRef"], "value": {
                            **call, name: {ref_name: digest, "bytes": len(raw)}}}])
                    before = self.unchanged(session)
                    self.assert_error("corrupt-session", 503, lambda: self.read(session, call, field))
                    self.assertEqual(self.unchanged(session), before)

    async def test_artifact_raw_bytes_are_preserved_without_parse_and_reserialize(self):
        session, call, _tool = await self.completed({"q": "x" * 70000}, "x" * 9000)
        # A valid content address is authoritative for original artifact text.
        # Equivalent JSON spellings must never replace those saved bytes.
        raw = b'{"q":"\\u6c49\\ud83d\\ude42","escaped":"\\\\\\\""}'
        self.assertEqual(json.loads(raw)["q"], "汉🙂")
        for field, record_field, ref_field in (("arguments", "prepared", "preparedRef"),
                                                ("evidence", "evidence", "artifactRef")):
            digest = hashlib.sha256(raw).hexdigest()
            (evidence.artifacts_dir(session) / (digest + ".json")).write_bytes(raw)
            fixed = {**call, record_field: {ref_field: digest, "bytes": len(raw)}}
            session._append([{"id": "call:" + call["callRef"], "value": fixed}])
            self.restore_bytes(session, call, field, raw, max_bytes=7)
            call = fixed

    async def test_fixed_until_original_branch_and_reentrant_submit_rewind(self):
        session, call, _tool = await self.completed({"q": "old"}, {"value": "original"})
        upper = session._journal.seq
        expected = self.read(session, call, "evidence")
        branch = session.view()["branch"]
        point = session.safe_points()["items"][0]
        switched = False
        admitted = []
        def authorize(_access):
            nonlocal switched
            if not switched:
                switched = True
                session.rewind(operation_id="during-read", point_id=point["pointId"],
                               expected_head=branch)
                admitted.append(helpers.synchronous(session.submit(request_id="new", content="new")))
            return True
        session.authorize = authorize
        self.assertEqual(self.read(session, call, "evidence"), expected)
        session.authorize = lambda _: True
        await admitted[0].wait()
        self.assertEqual(self.read(session, call, "evidence", until_commit=upper), expected)
        self.assertEqual(self.read(session, call, "evidence"), expected)
        self.assert_error("investigation-forbidden", 403,
                          lambda: self.read(session, call, "evidence", request_id="new"))
        # Reentrant same-call revision is excluded by the captured physical seq.
        changed = False
        def revise(_access):
            nonlocal changed
            if not changed:
                changed = True
                session._journal.append([{"id": "call:" + call["callRef"], "value": {
                    **call, "evidence": {"value": "replacement"}}}])
            return True
        session.authorize = revise
        self.assertEqual(self.read(session, call, "evidence"), expected)
        session.authorize = lambda _: True
        self.assertEqual(self.read(session, call, "evidence", until_commit=upper), expected)

    async def test_continuation_inherits_original_call_prefix_excludes_suffix(self):
        async def advance(state, ctx):
            if not state["saved"]:
                ctx.save(await ctx.investigate("scan", "probe", "original"))
            elif ctx._record["requestId"] == "A":
                ctx.finish(await ctx.investigate("suffix", "probe", "suffix"))
            else:
                ctx.finish("continued")
        session = self.create(self.program(advance), ScriptProtocol([
            tool_result(("end", '{"answer":"original"}')),
            tool_result(("end", '{"answer":"suffix"}'))]))
        await (await session.submit(request_id="A", content="go")).wait()
        original = next(call for call in session._calls.values()
                        if call["prepared"] == {"answer": "original"})
        suffix = next(call for call in session._calls.values()
                      if call["prepared"] == {"answer": "suffix"})
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-checkpoint")
        session.rewind(operation_id="fork", point_id=point["pointId"],
                       expected_head=session.view()["branch"])
        branch = session.view()["branch"]
        await (await session.continue_workflow(request_id="B", branch_id=branch["branchId"])).wait()
        options = {"request_id": "B", "investigation_ref": ROOT}
        self.restore_bytes(session, original, "evidence", evidence.serialize({"answer": "original"}),
                           max_bytes=5, options=options)
        upper = session._journal.records["node:" + branch["head"]]["seq"]
        self.assert_error("invalid-commit", 400, lambda: session.read_tool_value(
            call_ref=original["callRef"], field="evidence", until_commit=upper + 1, **options))
        for ref in (original["callRef"], suffix["callRef"]):
            self.assert_error("investigation-forbidden", 403, lambda: session.read_tool_value(
                request_id="B", investigation_ref="conversation:investigation:suffix",
                call_ref=ref, field="evidence"))

    async def test_loop_old_round_keeps_original_value_scope(self):
        clock = FakeClock()
        time_util.use_clock(clock)
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))
        session = self.create(self.program(advance, kind="loop"), ScriptProtocol([
            tool_result(("end", '{"answer":"one"}')),
            tool_result(("end", '{"answer":"two"}'))]))
        await (await session.submit(request_id="first", content="go")).wait()
        [call] = session._calls.values()
        options = {"request_id": "first", "investigation_ref": "conversation:investigation:r1:scan"}
        upper = session._journal.seq
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await session.when_idle()
        page = session.read_tool_value(call_ref=call["callRef"], field="arguments",
                                       until_commit=upper, **options)
        self.assertEqual(json.loads(page["text"]), {"answer": "one"})
        self.assert_error("investigation-forbidden", 403, lambda: session.read_tool_value(
            request_id="first", investigation_ref="conversation:investigation:r2:scan",
            call_ref=call["callRef"], field="evidence"))

    async def test_system_artifact_observe_and_ask_cannot_bypass_original_source(self):
        value = {"private": "x" * 9000}
        reference = evidence.ref_for(value)
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{}')), tool_result(read_call(reference)), text_result("done")]),
            tools=[self.tool(value)])
        await (await session.submit(request_id="r1", content="go")).wait()
        relay = next(call for call in session._calls.values() if call["name"] == "read_artifact")
        session.authorize = lambda access: access.get("sources") != ["original-source"]
        self.assert_error("forbidden", 403, lambda: self.read(session, relay, "evidence"))
        declaration = copy.deepcopy(DELEGATION)
        declaration["targets"]["probe"]["tools"] = ["fetch"]
        parent = Lane([create_call("child"), observe_child(), message_call("ask", "report"),
                       text_result("done")])
        child = Lane([tool_result(("fetch", '{}')), tool_result(("end", '{"answer":"child"}')),
                      text_result("reply")])
        session = self.create(self.interactive(tools=["fetch"], delegation=declaration),
                              RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}),
                              tools=[self.tool(value)])
        await (await session.submit(request_id="r1", content="go")).wait()
        descendant = next(record for key, record in session._journal.records.items()
                          if key.startswith("conversation:child:"))
        child_call = next(call for call in session._calls.values()
                          if call["name"] == "fetch")
        child_value = session.read_tool_value(
            request_id="r1", conversation_id=descendant["conversationId"],
            call_ref=child_call["callRef"], field="evidence")
        self.assertEqual(json.loads(child_value["text"]), value)
        self.assert_error("investigation-forbidden", 403,
                          lambda: self.read(session, child_call, "evidence"))
        for name in ("conversation_observe", "conversation_message"):
            relay = next(call for call in session._calls.values() if call["name"] == name)
            for decision, code, status in ((False, "forbidden", 403),
                                           (None, "authorization-unavailable", 503)):
                reads = []
                def authorize(access):
                    reads.append(copy.deepcopy(access))
                    return decision if access.get("sources") == ["original-source"] else True
                session.authorize = authorize
                self.assert_error(code, status, lambda: self.read(session, relay, "evidence"))
                self.assertEqual(next(access["tool"]["name"] for access in reads if "tool" in access), name)
                self.assertTrue(any(access.get("sources") == ["original-source"] for access in reads))

    async def test_cold_open_reads_original_prepared_and_artifact_with_no_execution_or_writes(self):
        prepared = {"q": "汉🙂" * 11000}
        value = {"result": "字🙂" * 11000}
        session, call, tool = await self.completed(prepared, value)
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        protocol = mock.Mock()
        cold = self.create(self.interactive(), protocol, data_dir=directory,
                           session_id=session.session_id)
        before = self.unchanged(cold)
        with mock.patch.object(cold, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(cold, "recover", side_effect=AssertionError), \
                mock.patch.object(cold, "_sources_for", side_effect=AssertionError), \
                mock.patch.object(cold, "_check_tool", side_effect=AssertionError), \
                mock.patch.object(tool, "parse", side_effect=AssertionError), \
                mock.patch.object(tool, "execute", side_effect=AssertionError), \
                mock.patch.object(tool, "to_model", side_effect=AssertionError):
            self.restore_bytes(cold, call, "arguments", evidence.serialize(prepared))
            self.restore_bytes(cold, call, "evidence", evidence.serialize(value))
        protocol.stream.assert_not_called()
        self.assertEqual(self.unchanged(cold), before)
