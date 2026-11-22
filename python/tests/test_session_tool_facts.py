"""Public fact reads: fixed scope/pages and current original material closure."""

import asyncio
import base64
import copy
import hashlib
import json
import unittest
from unittest import mock

from solaris_agent import define_tool, define_workflow_channel
from solaris_agent.core.tool import evidence
from solaris_agent.util import time as time_util

from . import test_ask_compaction_sources as ask_sources
from . import test_session_usage as helpers
from .fakes import FakeProtocol, PROVIDER
from .test_branch_artifact import read_call
from .test_delegation import (CHILD_MARKER, DELEGATION, END_SCHEMA,
                              PARENT_MARKER, Lane, RouterProtocol, create_call,
                              message_call, observe_child, text_result,
                              tool_result)
from .test_loop import FakeClock
from .test_workflow import FETCH_SCHEMA, ScriptProtocol

ROOT = "conversation:investigation:scan"


class SessionToolFactsTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = helpers.SessionUsageTests.asyncSetUp
    asyncTearDown = helpers.SessionUsageTests.asyncTearDown
    create = helpers.SessionUsageTests.create
    generation = helpers.SessionUsageTests.generation
    interactive = helpers.SessionUsageTests.interactive
    program = helpers.SessionUsageTests.program
    assert_error = helpers.SessionUsageTests.assert_error
    unchanged = helpers.SessionUsageTests.unchanged

    async def submit(self, session, request_id="r1"):
        result = await (await session.submit(request_id=request_id, content="go")).wait()
        self.assertEqual(result["status"], "completed", result)
        await session.when_idle()
        return result

    def query(self, session, request_id="r1", **options):
        return session.tool_facts(request_id=request_id,
                                  conversation_id=session.conversation["conversationId"],
                                  **options)

    def fetch(self, *, sources=("original-source",), parse=None, value=None):
        return define_tool(name="fetch", description="Fetch.",
                           parameters=FETCH_SCHEMA, sources=list(sources),
                           parse=parse, execute=lambda _ctx: {"secret": "value"}
                           if value is None else value)

    def rewrite_cursor(self, cursor, **changes):
        binding = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        binding.update(changes)
        return base64.urlsafe_b64encode(evidence.serialize(binding)).rstrip(b"=").decode()

    async def until(self, predicate):
        async def wait():
            while not predicate():
                await asyncio.sleep(0)
        await asyncio.wait_for(wait(), 3)

    async def test_main_pages_bind_old_turn_path_and_do_no_dispatch_or_writes(self):
        tool = self.fetch()
        protocol = ScriptProtocol([
            tool_result(*[("fetch", json.dumps({"q": str(i)})) for i in range(3)]),
            text_result("one"), tool_result(("fetch", '{"q":"later"}')),
            text_result("two")])
        session = self.create(self.interactive(tools=["fetch"]), protocol, tools=[tool])
        start = session.safe_points()["items"][0]
        await self.submit(session)
        before = self.unchanged(session)
        with mock.patch.object(session, "resolve_credential", side_effect=AssertionError), \
                mock.patch.object(session, "recover", side_effect=AssertionError), \
                mock.patch.object(tool, "execute", side_effect=AssertionError), \
                mock.patch.object(tool, "parse", side_effect=AssertionError):
            page = self.query(session, limit=1)
        self.assertEqual(self.unchanged(session), before)
        self.assertEqual(len(page["items"]), 1)
        self.assertEqual(page["items"][0]["status"], "completed")
        self.assertIsInstance(page["nextCursor"], str)
        upper = page["untilCommit"]
        await self.submit(session, "r2")
        second = self.query(session, cursor=page["nextCursor"], limit=2)
        self.assertEqual(second["untilCommit"], upper)
        self.assertEqual(len(second["items"]), 2)
        self.assertIsNone(second["nextCursor"])
        expected = self.query(session)["items"]
        self.assertEqual(page["items"] + second["items"], expected)
        self.assertTrue(all(item["prepared"]["value"]["q"] != "later" for item in expected))
        session.rewind(operation_id="fork", point_id=start["pointId"],
                       expected_head=session.view()["branch"])
        self.assertEqual(self.query(session)["items"], expected)
        self.assertEqual(self.query(session, cursor=page["nextCursor"], limit=2), second)
        self.assertEqual(protocol.calls, 4)

    async def test_shared_steer_and_completed_child_keep_real_conversation(self):
        gate = asyncio.Event()
        parent = Lane([(gate, create_call("child")), observe_child(), text_result("done")])
        child = Lane([tool_result(("end", '{"answer":"child"}'))])
        session = self.create(self.interactive(delegation=DELEGATION),
                              RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}))
        owner = await session.submit(request_id="owner", content="go")
        await self.until(lambda: parent.streams == 1)
        steer = await session.submit(request_id="steer", content="focus", mode="steer")
        gate.set()
        self.assertEqual((await owner.wait())["status"], "completed")
        await steer.wait()
        main = self.query(session, "owner")["items"]
        self.assertEqual(self.query(session, "steer")["items"], main)
        self.assertEqual({row["name"] for row in main},
                         {"conversation_create", "conversation_observe"})
        descendant = next(value for key, value in session._journal.records.items()
                          if key.startswith("conversation:child:"))
        child_page = session.tool_facts(request_id="steer",
                                       conversation_id=descendant["conversationId"])
        self.assertEqual(len(child_page["items"]), 1)
        item = child_page["items"][0]
        self.assertEqual(item["conversationId"], descendant["conversationId"])
        self.assertNotEqual(item["turnId"], main[0]["turnId"])
        self.assertNotIn("investigationRef", item)

    async def test_scope_syntax_unknown_cross_scope_and_basic_read_precedence(self):
        session = self.create(self.interactive(), FakeProtocol())
        await self.submit(session)
        for options, code in (({"request_id": ""}, "invalid-fact-scope"),
                              ({"request_id": []}, "invalid-fact-scope"),
                              ({"request_id": "r1"}, "invalid-fact-scope"),
                              ({"request_id": "r1", "conversation_id": "x",
                                "investigation_ref": ROOT}, "invalid-fact-scope")):
            self.assert_error(code, 400, lambda: session.tool_facts(**options))
        for options in ({"limit": False}, {"limit": 101}, {"max_bytes": 255},
                        {"max_bytes": 65537}, {"max_bytes": []}):
            self.assert_error("invalid-fact-range", 400,
                              lambda: self.query(session, **options))
        for value in (0, True, "1", [], 2**53, session._journal.seq + 1):
            self.assert_error("invalid-commit", 400,
                              lambda: self.query(session, until_commit=value))
        for decision, code, status in ((False, "forbidden", 403),
                                       (None, "authorization-unavailable", 503)):
            reads = []
            session.authorize = lambda access: reads.append(copy.deepcopy(access)) or decision
            for request in ("r1", "absent"):
                self.assert_error(code, status, lambda: self.query(session, request))
            self.assertEqual(len(reads), 2)
            self.assertTrue(all("tool" not in access for access in reads))
        session.authorize = lambda _: True
        self.assert_error("investigation-forbidden", 403,
                          lambda: self.query(session, "absent"))
        self.assert_error("investigation-forbidden", 403, lambda: session.tool_facts(
            request_id="r1", conversation_id="absent"))
        generation = self.create(self.generation(), FakeProtocol())
        self.assert_error("unsupported-capability", 400, lambda: generation.tool_facts(
            request_id="absent", conversation_id="absent"))
        self.assertEqual(self.query(session)["items"], [])

    async def test_cursor_strict_binding_and_position_cannot_fake_empty_success(self):
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"1"}'), ("fetch", '{"q":"2"}')),
            text_result("done"), text_result("next")]), tools=[self.fetch()])
        await self.submit(session)
        page = self.query(session, limit=1)
        cursor = page["nextCursor"]
        for token in ("", "!", "e30", cursor + "=", self.rewrite_cursor(cursor, kind="messages"),
                      self.rewrite_cursor(cursor, nextPosition=0),
                      self.rewrite_cursor(cursor, nextPosition=2),
                      self.rewrite_cursor(cursor, nextPosition=999),
                      self.rewrite_cursor(cursor, nextPosition=True),
                      self.rewrite_cursor(cursor, branchId="other"),
                      self.rewrite_cursor(cursor, head="other")):
            self.assert_error("invalid-cursor", 400,
                              lambda: self.query(session, cursor=token))
        self.assert_error("invalid-cursor", 400, lambda: self.query(
            session, cursor=cursor, until_commit=page["untilCommit"] - 1))
        await self.submit(session, "next")
        self.assert_error("invalid-cursor", 400,
                          lambda: self.query(session, "next", cursor=cursor))
        self.assert_error("invalid-cursor", 400, lambda: session.tool_facts(
            request_id="r1", investigation_ref=ROOT, cursor=cursor))

    async def test_full_page_budget_force_refs_trim_and_forward_progress(self):
        provider = copy.deepcopy(PROVIDER)
        provider["models"][0]["contextTokens"] = 100000
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(*[("fetch", json.dumps({"q": "字" * 1000})) for _ in range(4)]),
            text_result("done")]), tools=[self.fetch()], providers=[provider])
        await self.submit(session)
        inline = self.query(session)
        self.assertIn("value", inline["items"][0]["prepared"])
        page = self.query(session, max_bytes=1700)
        self.assertLessEqual(len(evidence.serialize(page)), 1700)
        self.assertIn("ref", page["items"][0]["prepared"])
        self.assertIsNotNone(page["nextCursor"])
        rows = page["items"][:]
        while page["nextCursor"] is not None:
            page = self.query(session, max_bytes=1700, cursor=page["nextCursor"])
            self.assertTrue(page["items"])
            self.assertLessEqual(len(evidence.serialize(page)), 1700)
            rows.extend(page["items"])
        self.assertEqual([row["callRef"] for row in rows],
                         [row["callRef"] for row in inline["items"]])
        self.assert_error("fact-page-too-small", 400,
                          lambda: self.query(session, max_bytes=256))
        # The measured final token is part of the exact byte budget.
        single = self.query(session, limit=1, max_bytes=1700)
        exact = len(evidence.serialize(single))
        self.assertEqual(self.query(session, limit=1, max_bytes=exact), single)
        self.assert_error("fact-page-too-small", 400,
                          lambda: self.query(session, limit=1, max_bytes=exact - 1))

    async def test_original_sources_survive_removed_definitions_and_host_mutation(self):
        tool = self.fetch()
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"original"}')), text_result("done")]), tools=[tool])
        await self.submit(session)
        expected = self.query(session)
        tool.sources = ["replacement-source"]
        session.tools.clear()
        reads = []
        def authorize(access):
            reads.append(copy.deepcopy(access))
            if "tool" in access:
                access["tool"]["arguments"]["q"] = "host mutation"
                access["sources"].append("host source")
            return True
        session.authorize = authorize
        before = self.unchanged(session)
        self.assertEqual(self.query(session), expected)
        material = [access for access in reads if "tool" in access]
        self.assertEqual(len(material), 2)
        self.assertTrue(all(access["sources"] == ["original-source"]
                            and access["tool"]["arguments"] == {"q": "original"}
                            for access in material))
        self.assertEqual(self.unchanged(session), before)

    async def test_prepared_ref_source_only_precedes_io_and_verifies_bytes_and_hash(self):
        huge = {"q": "字" * 25000}
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", json.dumps(huge))), text_result("done")]), tools=[self.fetch()])
        await self.submit(session)
        call = next(iter(session._calls.values()))
        self.assertIn("preparedRef", call["prepared"])
        events = []
        original = evidence.read
        def authorize(access):
            events.append(copy.deepcopy(access))
            return True
        def read(directory, ref):
            events.append("artifact")
            return original(directory, ref)
        session.authorize = authorize
        with mock.patch.object(evidence, "read", side_effect=read):
            page = self.query(session)
        self.assertIn("ref", page["items"][0]["prepared"])
        self.assertEqual(events[1]["sources"], ["original-source"])
        self.assertNotIn("tool", events[1])
        self.assertEqual(events[2], "artifact")
        self.assertEqual(events[3]["tool"]["arguments"], huge)
        session.authorize = lambda access: False if access.get("sources") else True
        with mock.patch.object(evidence, "read", side_effect=AssertionError):
            self.assert_error("forbidden", 403, lambda: self.query(session))
        session.authorize = lambda _: True
        bad = {**call, "prepared": {**call["prepared"], "bytes": 1}}
        session._append([{"id": "call:" + call["callRef"], "value": bad}])
        self.assert_error("corrupt-session", 503, lambda: self.query(session))

    async def test_source_map_empty_missing_unknown_material_and_metadata_only(self):
        for sources in ([], ["original-source"]):
            session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
                tool_result(("fetch", '{"q":"x"}')), text_result("done")]),
                tools=[self.fetch(sources=sources)])
            await self.submit(session)
            self.assertEqual(len(self.query(session)["items"]), 1)
            record = copy.deepcopy(session._journal.records["session"])
            record["toolSources"].pop("fetch")
            session._append([{"id": "session", "value": record}])
            self.assert_error("authorization-unavailable", 503, lambda: self.query(session))
            record.pop("toolSources")
            session._append([{"id": "session", "value": record}])
            self.assert_error("authorization-unavailable", 503, lambda: self.query(session))
            record["toolSources"] = {"fetch": [""]}
            session._append([{"id": "session", "value": record}])
            self.assert_error("corrupt-session", 503, lambda: self.query(session))
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("undeclared", '{}')), text_result("done")]), tools=[self.fetch()])
        await self.submit(session)
        self.assertEqual(self.query(session)["items"][0]["status"], "not-executed")
        record = copy.deepcopy(session._journal.records["session"])
        record.pop("toolSources")
        session._append([{"id": "session", "value": record}])
        self.assertNotIn("prepared", self.query(session)["items"][0])

    async def test_final_revoke_unknown_principal_and_close_deliver_nothing(self):
        for stage in ("basic-final", "producer", "producer-final"):
            for outcome, code, status in ((False, "forbidden", 403),
                                          (None, "authorization-unavailable", 503),
                                          ("principal", "forbidden", 403),
                                          ("close", "session-closed", 503)):
                with self.subTest(stage=stage, outcome=outcome):
                    session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
                        tool_result(("fetch", '{"q":"secret"}')), text_result("done")]),
                        tools=[self.fetch()])
                    await self.submit(session)
                    before = self.unchanged(session)
                    metadata = producers = 0
                    def authorize(access):
                        nonlocal metadata, producers
                        if "tool" in access:
                            producers += 1
                            selected = (stage == "producer" and producers == 1
                                        or stage == "producer-final" and producers == 2)
                        else:
                            metadata += 1
                            selected = stage == "basic-final" and metadata == 2
                        if selected:
                            if outcome == "principal":
                                session.principal["id"] = "changed"
                            elif outcome == "close":
                                helpers.synchronous(session.close())
                            else:
                                return outcome
                        return True
                    session.authorize = authorize
                    self.assert_error(code, status, lambda: self.query(session))
                    self.assertEqual(self.unchanged(session), before)

    async def test_reentrant_rewind_and_submit_preserve_captured_path_and_runtime(self):
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"original"}')), text_result("done"),
            text_result("later")]), tools=[self.fetch()])
        start = session.safe_points()["items"][0]
        await self.submit(session)
        expected = self.query(session)
        branch = session.view()["branch"]
        switched = False
        admitted = []
        def authorize(access):
            nonlocal switched
            if not switched:
                switched = True
                session.rewind(operation_id="callback", point_id=start["pointId"],
                               expected_head=branch)
                admitted.append(helpers.synchronous(session.submit(request_id="new", content="new")))
            return True
        session.authorize = authorize
        self.assertEqual(self.query(session), expected)
        session.authorize = lambda _: True
        await admitted[0].wait()
        self.assertEqual(self.query(session)["items"], expected["items"])

    async def test_artifact_relay_authorizes_first_original_producer_only(self):
        value = {"blob": "secret" * 2000}
        reference = evidence.ref_for(value)
        other = define_tool(name="other", description="Other.", parameters=FETCH_SCHEMA,
                            sources=["unrelated-source"], execute=lambda _: value)
        session = self.create(self.interactive(tools=["fetch", "other"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"producer"}'), ("other", '{"q":"later-owner"}')),
            tool_result(read_call(reference)), text_result("done")]),
            tools=[self.fetch(value=value), other])
        await self.submit(session)
        all_items = self.query(session)["items"]
        relay = next(item for item in all_items if item["name"] == "read_artifact")
        position = all_items.index(relay)
        cursor = None
        if position:
            first = self.query(session, limit=position)
            cursor = first["nextCursor"]
        reads = []
        def authorize(access):
            reads.append(copy.deepcopy(access))
            return access.get("sources") != ["original-source"]
        session.authorize = authorize
        # 新页把生产者 sources 冻在自己的调用上，撤掉该来源停在第一道门，
        # 不会再去授权后面那个碰巧写出相同字节的 other。
        self.assert_error("forbidden", 403,
                          lambda: self.query(session, cursor=cursor, limit=1))
        tool_reads = [access for access in reads if "tool" in access]
        self.assertEqual([access["tool"]["name"] for access in tool_reads],
                         ["read_artifact"])
        self.assertEqual(tool_reads[0]["sources"], ["original-source"])
        self.assertEqual(tool_reads[0]["tool"]["arguments"]["artifactRef"], reference)
        self.assertFalse(any(access.get("sources") == ["unrelated-source"] for access in reads))
        page = session._calls[relay["callRef"]]
        legacy = {key: value for key, value in page.items()
                  if key not in ("producerCallRef", "sources")}
        session._append([{"id": "call:" + page["callRef"], "value": legacy}])
        # 游标把 untilCommit 冻在改写之前，旧页记录里仍有 producerCallRef。
        session.authorize = lambda _access: True
        rewritten = self.query(session)["items"]
        legacy_relay = next(item for item in rewritten if item["name"] == "read_artifact")
        legacy_at = rewritten.index(legacy_relay)
        legacy_cursor = (None if legacy_at == 0
                         else self.query(session, limit=legacy_at)["nextCursor"])
        session.authorize = authorize
        reads.clear()
        # 无 producerCallRef、无冻结 sources 的裸摘要仍从最早拥有者递归到 fetch。
        self.assert_error("forbidden", 403,
                          lambda: self.query(session, cursor=legacy_cursor, limit=1))
        self.assertEqual([access["tool"]["name"] for access in reads if "tool" in access],
                         ["read_artifact", "fetch"])
        self.assertFalse(any(access.get("sources") == ["unrelated-source"] for access in reads))

    async def test_page_gates_precede_the_producer_snapshot(self):
        blob = "A" * 70_000
        value = "S" * 18_000
        artifact = evidence.ref_for(value)
        page_args = {"artifactRef": artifact, "offset": 0, "limit": 32}
        mode = "off"
        artifact_reads = {"n": 0}
        reads = []
        tool = define_tool(
            name="work", description="Source.",
            parameters={"type": "object",
                        "properties": {"blob": {"type": "string"}},
                        "required": ["blob"]},
            sources=["vault"], execute=lambda _context: value)
        session = self.create(self.interactive(tools=["work"]), ScriptProtocol([
            tool_result(("work", json.dumps({"blob": blob}))),
            tool_result(("read_artifact", json.dumps(page_args))),
            text_result("done")]), tools=[tool])
        await self.submit(session)
        page_call = next(call for call in session._calls.values()
                         if call["name"] == "read_artifact")
        producer = next(call for call in session._calls.values()
                        if call["name"] == "work")
        self.assertEqual(page_call["producerCallRef"], producer["callRef"])
        self.assertEqual(page_call["sources"], ["vault"])
        query_items = self.query(session)["items"]
        position = next(index for index, item in enumerate(query_items)
                        if item["name"] == "read_artifact")
        cursor = None if position == 0 else self.query(session, limit=position)["nextCursor"]

        def authorize(access):
            if mode == "off" or access.get("action") != "read":
                return True
            name = access.get("tool", {}).get("name") if "tool" in access else None
            source_only = ("tool" not in access
                           and access.get("sources") == ["vault"])
            if name in ("read_artifact", "work") or source_only:
                reads.append({"name": name or "(sources)",
                              "sources": list(access.get("sources") or []),
                              "arguments": copy.deepcopy(
                                  access.get("tool", {}).get("arguments")),
                              "artifactReads": artifact_reads["n"]})
            if mode == "operation" and name == "read_artifact":
                return False
            if mode == "resource" and name == "work":
                return False
            if mode == "both" and name in ("read_artifact", "work"):
                return False
            if (mode == "sources" and access.get("sources") == ["vault"]
                    and (name in ("read_artifact", "work") or source_only)):
                return False
            return True

        session.authorize = authorize
        original_read = evidence.read

        def read(directory, ref):
            artifact_reads["n"] += 1
            return original_read(directory, ref)

        def refuse(read_call, names, opened):
            reads.clear()
            artifact_reads["n"] = 0
            self.assert_error("forbidden", 403, read_call)
            self.assertEqual([item["name"] for item in reads], names)
            self.assertEqual(artifact_reads["n"], opened)

        with mock.patch.object(evidence, "read", side_effect=read):
            mode = "operation"
            refuse(lambda: self.query(session, cursor=cursor, limit=1),
                   ["read_artifact"], 0)
            self.assertEqual(reads[0]["arguments"], page_args)
            self.assertEqual(reads[0]["sources"], ["vault"])
            self.assertEqual(reads[0]["artifactReads"], 0)
            refuse(lambda: session.messages(limit=200), ["read_artifact"], 0)
            mode = "both"
            refuse(lambda: self.query(session, cursor=cursor, limit=1),
                   ["read_artifact"], 0)
            refuse(lambda: session.messages(limit=200), ["read_artifact"], 0)
            mode = "sources"
            refuse(lambda: self.query(session, cursor=cursor, limit=1),
                   ["read_artifact"], 0)
            refuse(lambda: session.messages(limit=200), ["read_artifact"], 0)
            mode = "resource"
            refuse(lambda: self.query(session, cursor=cursor, limit=1),
                   ["read_artifact", "(sources)", "work"], 1)
            self.assertEqual(reads[0]["artifactReads"], 0)
            self.assertEqual(reads[1]["artifactReads"], 0)
            self.assertEqual(reads[2]["arguments"], {"blob": blob})
            self.assertEqual(reads[2]["sources"], ["vault"])
            self.assertEqual(reads[2]["artifactReads"], 1)
            refuse(lambda: session.messages(limit=200),
                   ["read_artifact", "work"], 1)
            self.assertEqual(reads[0]["artifactReads"], 0)
            self.assertEqual(reads[1]["arguments"], {"blob": blob})
            self.assertEqual(reads[1]["artifactReads"], 1)

    async def test_observe_and_ask_relay_do_not_bypass_child_source_revocation(self):
        declaration = copy.deepcopy(DELEGATION)
        declaration["targets"]["probe"]["tools"] = ["fetch"]
        parent = Lane([create_call("child"), observe_child(), message_call("ask", "report"),
                       text_result("done")])
        child = Lane([tool_result(("fetch", '{"q":"child original"}')),
                      tool_result(("end", '{"answer":"child"}')), text_result("reply")])
        session = self.create(self.interactive(tools=["fetch"], delegation=declaration),
                              RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child}),
                              tools=[self.fetch()])
        await self.submit(session)
        rows = self.query(session)["items"]
        for name in ("conversation_observe", "conversation_message"):
            index = next(i for i, row in enumerate(rows) if row["name"] == name)
            cursor = None if index == 0 else self.query(session, limit=index)["nextCursor"]
            for decision, code, status in ((False, "forbidden", 403),
                                           (None, "authorization-unavailable", 503)):
                reads = []
                def authorize(access):
                    reads.append(copy.deepcopy(access))
                    return decision if access.get("sources") == ["original-source"] else True
                session.authorize = authorize
                self.assert_error(code, status,
                                  lambda: self.query(session, limit=1, cursor=cursor))
                named = [access["tool"]["name"] for access in reads if "tool" in access]
                self.assertEqual(named[0], name)
                self.assertIn("fetch", named)
            session.authorize = lambda _: True

    async def test_workflow_roots_descendants_empty_and_loop_fixed_round(self):
        async def advance(_state, ctx):
            await ctx.investigate("scan", "probe", "go")
            ctx.finish(await ctx.investigate("other", "probe", "other"))
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: content,
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, delegation=DELEGATION)
        parent = Lane([create_call("child"), observe_child(),
                       tool_result(("end", '{"answer":"one"}')),
                       tool_result(("end", '{"answer":"two"}'))])
        child = Lane([tool_result(("end", '{"answer":"child"}'))])
        session = self.create(channel, RouterProtocol({"Probe.": parent, CHILD_MARKER: child}))
        await self.submit(session)
        page = session.tool_facts(request_id="r1", investigation_ref=ROOT)
        self.assertEqual(len(page["items"]), 4)
        self.assertEqual(len({row["conversationId"] for row in page["items"]}), 2)
        self.assertTrue(all(row["investigationRef"] == ROOT for row in page["items"]))
        self.assertEqual(len(session.tool_facts(request_id="r1", investigation_ref=
                                               "conversation:investigation:other")["items"]), 1)
        self.assert_error("investigation-forbidden", 403, lambda: session.tool_facts(
            request_id="r1", conversation_id=page["items"][0]["conversationId"]))
        clock = FakeClock()
        time_util.use_clock(clock)
        async def round_advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))
        loop = self.create(self.program(round_advance, kind="loop"), ScriptProtocol([
            tool_result(("end", '{"answer":"one"}')),
            tool_result(("end", '{"answer":"two"}'))]))
        await self.submit(loop, "first")
        first = loop.tool_facts(request_id="first", investigation_ref=
                                "conversation:investigation:r1:scan")
        clock.at("2026-01-01T11:00:00+00:00")
        self.assertEqual(clock.fire_due(), 1)
        await loop.when_idle()
        self.assertEqual(loop.tool_facts(request_id="first", investigation_ref=
                                        "conversation:investigation:r1:scan")["items"], first["items"])
        self.assert_error("investigation-forbidden", 403, lambda: loop.tool_facts(
            request_id="first", investigation_ref="conversation:investigation:r2:scan"))

    async def test_empty_root_and_live_tool_snapshot_capture_actual_registration(self):
        gate = asyncio.Event()
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))
        lane = Lane([(gate, tool_result(("end", '{"answer":"done"}')))])
        session = self.create(self.program(advance), lane)
        submission = await session.submit(request_id="r1", content="go")
        await self.until(lambda: lane.streams == 1)
        before = self.unchanged(session)
        self.assertEqual(session.tool_facts(request_id="r1", investigation_ref=ROOT)["items"], [])
        self.assertEqual(self.unchanged(session), before)
        gate.set()
        await submission.wait()

        entered, release = asyncio.Event(), asyncio.Event()
        async def execute(_context):
            entered.set()
            await release.wait()
            return {"done": True}
        tool = define_tool(name="fetch", description="Fetch.", parameters=FETCH_SCHEMA,
                           sources=["original-source"], execute=execute)
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"running"}')), text_result("done")]), tools=[tool])
        submission = await session.submit(request_id="r1", content="go")
        await asyncio.wait_for(entered.wait(), 2)
        def authorize(_access):
            session._active_tool_calls.clear()
            return True
        session.authorize = authorize
        self.assertEqual(self.query(session)["items"][0]["status"], "running")
        self.assertEqual(self.query(session)["items"][0]["status"], "unknown")
        release.set()
        await submission.wait()

    async def test_observe_ask_and_create_exclude_later_unrelated_material(self):
        declaration = copy.deepcopy(DELEGATION)
        declaration["targets"]["probe"]["tools"] = ["fetch", "other"]
        other = define_tool(name="other", description="Later source.", parameters=FETCH_SCHEMA,
                            sources=["later-source"], execute=lambda _: {"later": True})
        observe_gate, child_gate, parent_finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
        parent = Lane([create_call("child"), (observe_gate, observe_child(wait=False)),
                       message_call("ask", "original report"), (parent_finish, text_result("done"))])
        child = Lane([tool_result(("fetch", '{"q":"original"}')),
                      (child_gate, tool_result(("other", '{"q":"later"}'))),
                      text_result("frozen reply"), tool_result(("end", '{"answer":"child"}'))])
        protocol = RouterProtocol({PARENT_MARKER: parent, CHILD_MARKER: child})
        session = self.create(self.interactive(tools=["fetch", "other"], delegation=declaration),
                              protocol, tools=[self.fetch(), other])
        submitted = await session.submit(request_id="r1", content="go")
        await self.until(lambda: parent.streams == 2 and child.streams == 2)
        observe_gate.set()
        await self.until(lambda: parent.streams == 4 and child.streams == 3)
        child_gate.set()
        await self.until(lambda: child.streams == 4 and
                         any(call["name"] == "other" and call["status"] == "succeeded"
                             for call in session._calls.values()))
        parent_finish.set()
        self.assertEqual((await submitted.wait())["status"], "completed")
        rows = self.query(session)["items"]
        for name in ("conversation_create", "conversation_observe", "conversation_message"):
            index = next(i for i, row in enumerate(rows) if row["name"] == name)
            cursor = None if index == 0 else self.query(session, limit=index)["nextCursor"]
            reads = []
            def authorize(access):
                reads.append(copy.deepcopy(access))
                if name == "conversation_create":
                    return not access.get("sources")
                return access.get("sources") != ["later-source"]
            session.authorize = authorize
            page = self.query(session, cursor=cursor, limit=1)
            self.assertEqual(page["items"][0]["name"], name)
            self.assertFalse(any(access.get("sources") == ["later-source"] for access in reads))
            material = [access["tool"]["name"] for access in reads if "tool" in access]
            if name == "conversation_create":
                self.assertEqual(material, [name, name])
            else:
                self.assertIn("fetch", material)
            session.authorize = lambda _: True

    async def test_ask_uses_original_compaction_sources_after_later_adoption(self):
        parent_release, ask_release = asyncio.Event(), asyncio.Event()
        parent_finish, child_finish = asyncio.Event(), asyncio.Event()
        def ask_parent(request):
            parent_id = ask_sources.PARENT_ID.search(
                request["payload"]["messages"][0]["content"]).group(1)
            return tool_result(("conversation_message", json.dumps({
                "mode": "ask", "conversationId": parent_id,
                "content": "original report"})))
        parent = Lane([tool_result(("fetch", '{"q":"prefix"}')),
                       create_call("child"),
                       (parent_release, tool_result(("fetch", '{"q":"future"}'))),
                       text_result("frozen reply"),
                       (parent_finish, tool_result(("end", '{"answer":"parent"}')))])
        child = Lane([(ask_release, ask_parent),
                      (child_finish, tool_result(("end", '{"answer":"child"}')))])
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: content,
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "tools": ["fetch"], "end": END_SCHEMA}}},
            delegation=DELEGATION)
        protocol = RouterProtocol({"Probe.": parent, CHILD_MARKER: child})
        session = self.create(channel, protocol, tools=[self.fetch()])
        await session.submit(request_id="r1", content="go")
        await self.until(lambda: parent.streams == 3 and child.streams == 1)
        [target] = session._investigations.values()
        first = ask_sources.AskCompactionSourcesTests.adopt(self, session, target, 4, "first")
        ask_release.set()
        await self.until(lambda: child.streams == 2)
        parent_release.set()
        await self.until(lambda: parent.streams == 5)
        ask_sources.AskCompactionSourcesTests.adopt(
            self, session, target, 8, "second", first["source"])
        rows = session.tool_facts(request_id="r1", investigation_ref=ROOT)["items"]
        index = next(i for i, row in enumerate(rows) if row["name"] == "conversation_message")
        cursor = (None if index == 0 else session.tool_facts(
            request_id="r1", investigation_ref=ROOT, limit=index)["nextCursor"])
        reads = []
        def authorize(access):
            reads.append(copy.deepcopy(access))
            return access.get("tool", {}).get("arguments", {}).get("q") != "future"
        session.authorize = authorize
        before = self.unchanged(session)
        calls = protocol.calls
        page = session.tool_facts(request_id="r1", investigation_ref=ROOT,
                                   cursor=cursor, limit=1)
        self.assertEqual(page["items"][0]["name"], "conversation_message")
        self.assertEqual({read["tool"]["arguments"]["q"] for read in reads
                          if read.get("tool", {}).get("name") == "fetch"}, {"prefix"})
        self.assertEqual(self.unchanged(session), before)
        self.assertEqual(protocol.calls, calls)
        session.authorize = lambda access: access.get("tool", {}).get("arguments", {}).get("q") != "prefix"
        self.assert_error("forbidden", 403, lambda: session.tool_facts(
            request_id="r1", investigation_ref=ROOT, cursor=cursor, limit=1))
        session.authorize = lambda _: True
        parent_finish.set()
        child_finish.set()
        await session.when_idle()

    async def test_recovery_replaced_root_preserves_original_child_and_calls(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("scan", "probe", "go"))
        gate = asyncio.Event()
        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: content,
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "end": END_SCHEMA}}}, delegation=DELEGATION)
        parent = Lane([create_call("child"), observe_child(),
                       (gate, tool_result(("end", '{"answer":"lost"}')))])
        child = Lane([tool_result(("end", '{"answer":"child"}'))])
        session = self.create(channel, RouterProtocol({"Probe.": parent, CHILD_MARKER: child}))
        await session.submit(request_id="r1", content="go")
        await self.until(lambda: parent.streams == 3)
        old = session.tool_facts(request_id="r1", investigation_ref=ROOT)
        old_root = copy.deepcopy(session._journal.records[ROOT])
        directory = session._journal.path.parent.parent
        await self.servers[-1].close()
        protocol = ScriptProtocol([tool_result(("end", '{"answer":"recovered"}'))])
        cold = self.create(channel, protocol, data_dir=directory, session_id=session.session_id)
        before = self.unchanged(cold)
        cold_page = cold.tool_facts(request_id="r1", investigation_ref=ROOT)
        self.assertEqual(cold_page["items"], old["items"])
        self.assertEqual(protocol.calls, 0)
        self.assertEqual(self.unchanged(cold), before)
        self.assertTrue(cold.recover())
        self.assertEqual((await cold._submissions["r1"].wait())["status"], "completed")
        rows = cold.tool_facts(request_id="r1", investigation_ref=ROOT)["items"]
        self.assertNotEqual(cold._journal.records[ROOT]["conversationId"], old_root["conversationId"])
        self.assertTrue({row["callRef"] for row in old["items"]} < {row["callRef"] for row in rows})
        self.assertIn(old_root["conversationId"], {row["conversationId"] for row in rows})

    async def test_nested_continuation_cursor_keeps_original_owner_branch_and_bound(self):
        async def advance(state, ctx):
            if not state["saved"]:
                ctx.save(await ctx.investigate("scan", "probe", "original"))
            elif ctx._record["requestId"] == "B" and "2" not in state["saved"]:
                ctx.save({"nested": True})
            else:
                ctx.finish("done")
        session = self.create(self.program(advance, tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"original"}')),
            tool_result(("end", '{"answer":"original"}'))]), tools=[self.fetch()])
        await self.submit(session, "A")
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-checkpoint")
        session.rewind(operation_id="first-fork", point_id=point["pointId"],
                       expected_head=session.view()["branch"])
        submitted = await session.continue_workflow(request_id="B", branch_id=session.view()["branch"]["branchId"])
        await submitted.wait()
        first = session.tool_facts(request_id="B", investigation_ref=ROOT, limit=1)
        self.assertIsInstance(first["nextCursor"], str)
        binding = json.loads(base64.urlsafe_b64decode(first["nextCursor"] + "=" * (-len(first["nextCursor"]) % 4)))
        self.assertEqual(binding["requestId"], "B")
        self.assertEqual(binding["branchId"], session._journal.records["input:A"]["branchId"])
        nested_point = session.safe_points()["items"][-1]
        session.rewind(operation_id="nested-fork", point_id=nested_point["pointId"],
                       expected_head=session.view()["branch"])
        submitted = await session.continue_workflow(request_id="C", branch_id=session.view()["branch"]["branchId"])
        await submitted.wait()
        self.assertEqual(session._journal.records["input:C"]["continuation"]["requestId"], "B")
        nested = session.tool_facts(request_id="C", investigation_ref=ROOT)
        self.assertEqual(nested["untilCommit"], first["untilCommit"])
        last = session.tool_facts(request_id="B", investigation_ref=ROOT, cursor=first["nextCursor"])
        self.assertEqual(first["items"] + last["items"], nested["items"])
        self.assert_error("invalid-cursor", 400, lambda: session.tool_facts(
            request_id="C", investigation_ref=ROOT, cursor=first["nextCursor"]))

    async def test_second_metadata_revoke_is_seen_by_final_material_walk(self):
        session = self.create(self.interactive(tools=["fetch"]), ScriptProtocol([
            tool_result(("fetch", '{"q":"original"}')), text_result("done")]), tools=[self.fetch()])
        await self.submit(session)
        revoked = False
        metadata = 0
        def authorize(access):
            nonlocal metadata, revoked
            if "tool" not in access:
                metadata += 1
                if metadata == 2:
                    revoked = True
                return True
            return not revoked
        session.authorize = authorize
        self.assert_error("forbidden", 403, lambda: self.query(session))

    async def test_continuation_inherits_completed_prefix_and_excludes_suffix_and_sibling(self):
        async def advance(state, ctx):
            if not state["saved"]:
                ctx.save(await ctx.investigate("scan", "probe", "original"))
            elif ctx._record["requestId"] == "A":
                ctx.finish(await ctx.investigate("suffix", "probe", "suffix"))
            else:
                ctx.finish(await ctx.investigate("new", "probe", "new"))
        session = self.create(self.program(advance), ScriptProtocol([
            tool_result(("end", '{"answer":"original"}')),
            tool_result(("end", '{"answer":"suffix"}')),
            tool_result(("end", '{"answer":"new"}')),
            tool_result(("end", '{"answer":"sibling"}'))]))
        await self.submit(session, "A")
        original = session.tool_facts(request_id="A", investigation_ref=ROOT)
        point = next(item for item in session.safe_points()["items"]
                     if item["kind"] == "workflow-checkpoint")
        session.rewind(operation_id="fork", point_id=point["pointId"],
                       expected_head=session.view()["branch"])
        branch = session.view()["branch"]
        continuation = await session.continue_workflow(request_id="B", branch_id=branch["branchId"])
        self.assertEqual((await continuation.wait())["status"], "completed")
        page = session.tool_facts(request_id="B", investigation_ref=ROOT)
        self.assertEqual(page["items"], original["items"])
        self.assertEqual(page["untilCommit"], session._journal.records["node:" + branch["head"]]["seq"])
        self.assert_error("invalid-commit", 400, lambda: session.tool_facts(
            request_id="B", investigation_ref=ROOT, until_commit=page["untilCommit"] + 1))
        self.assert_error("investigation-forbidden", 403, lambda: session.tool_facts(
            request_id="B", investigation_ref="conversation:investigation:suffix"))
        new_root = next(value["conversationKey"] for value in session._workflow["investigations"].values()
                        if value["conversationKey"] != ROOT)
        session.rewind(operation_id="sibling", point_id=point["pointId"],
                       expected_head=session.view()["branch"])
        sibling = await session.continue_workflow(request_id="C", branch_id=session.view()["branch"]["branchId"])
        await sibling.wait()
        self.assert_error("investigation-forbidden", 403,
                          lambda: session.tool_facts(request_id="C", investigation_ref=new_root))
