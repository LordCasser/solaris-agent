"""Deferred tool directory: host declaration, answer injection, one search.

Candidate admission, request budgeting and cold recovery are not part of
this file. A search receipt is the directory JSON saved with that call;
later reads recheck its delivered sources and never run the search again.
The twelve cases mirror the accepted TypeScript wave case for case.
"""

import json
import re
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ServiceError, create_agent_server,
                           define_generation_channel,
                           define_interactive_channel, define_loop_channel,
                           define_mcp_tools, define_tool,
                           define_workflow_channel)
from solaris_agent.core.conversation.delegation.message import ASK_INSTRUCTION
from solaris_agent.core.context.compaction import HEADINGS
from solaris_agent.core.tool.discovery import SEARCH_SPEC

from .fakes import PRINCIPAL, PROVIDER
from .test_delegation import Lane, RouterProtocol, text_result, tool_result
from .test_mcp_tools import (McpServer, _MemoryTransport, _close_when_done,
                             _install_memory_transport, _stop_shared_runner)

EMPTY_SCHEMA = {"type": "object", "properties": {}}
END_SCHEMA = {"type": "object",
              "properties": {"answer": {"type": "string"}},
              "required": ["answer"]}
CHAT = "Chat."
CHILD = "Help the child."
CHILD_PROBE = "Child probe."
INVESTIGATE = "Investigate."
REMOTE_DESCRIPTION = "Look up a remote order."
_SHORT_SUMMARY = "\n".join(f"{heading}\n无记录" for heading in HEADINGS)
_PARENT_ID = re.compile(r"your parent conversation ID is ([^.;\s]+)")


def _tool(name, description=None, sources=None):
    def unexpected(_context):
        raise AssertionError(f"{name} was dispatched")
    return define_tool(name=name, description=description or name,
                       parameters=EMPTY_SCHEMA,
                       sources=list(sources) if sources else None,
                       execute=unexpected)


def _orders():
    return _tool("orders_lookup", "Look up one order.")


def _names_of(request):
    return [spec["name"]
            for spec in request["payload"].get("tools") or []]


class _RecordedLane(Lane):
    """A lane that also records every request it streamed."""

    def __init__(self, results):
        super().__init__(results)
        self.requests = []

    def stream(self, request):
        self.requests.append(request)
        return super().stream(request)


class _AskRouter:
    """Routes by system prefix; the child asks once, the parent keeps answering."""

    def __init__(self):
        self.requests = []
        self.parent_steps = 0
        self.child_steps = 0

    def stream(self, request):
        self.requests.append(request)
        return self._stream(request)

    async def _stream(self, request):
        payload = request["payload"]["messages"]
        marker = payload[0]["content"]
        # The ask sample replays the child's closed prefix: answer it plainly.
        if len(payload) >= 2 and payload[-2]["content"] == ASK_INSTRUCTION:
            yield {"type": "result", "text": "Only the closed prefix.",
                   "stop": "stop"}
            return
        if CHILD_PROBE in marker:
            if self.child_steps == 0:
                self.child_steps += 1
                parent_id = _PARENT_ID.search(marker).group(1)
                yield tool_result(("conversation_message", json.dumps(
                    {"mode": "ask", "conversationId": parent_id,
                     "content": "status?"})))
            else:
                yield tool_result(("end", '{"answer": "child done"}'))
            return
        if self.parent_steps == 0:
            self.parent_steps += 1
            yield tool_result(("conversation_create", json.dumps(
                {"key": "reader", "target": "reader", "material": "Ask."})))
        else:
            yield text_result("done")


class DeferredDirectoryTests(unittest.IsolatedAsyncioTestCase):
    """Shared harness: one temporary volume per test, servers closed after."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-deferred-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self._open_count = 0

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _open(self, channel, protocol, tools, *, authorize=None,
              mcp_sources=None, provider=None, data_dir=None):
        self._open_count += 1
        target = data_dir or self.data_dir / str(self._open_count)
        self.server = create_agent_server(
            data_dir=target, channels=[channel],
            providers=[provider if provider is not None else PROVIDER],
            registered_tools=list(tools), mcp_sources=mcp_sources,
            authorize=authorize if authorize is not None
            else (lambda _access: True),
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        return self.server.create_session(channel=channel.name,
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    # -- journal / protocol projections ------------------------------------

    def _requests(self, session):
        return {key[len("request:"):]: value
                for key, value in session._journal.records.items()
                if key.startswith("request:") and isinstance(value, dict)}

    def _search_record(self, session):
        found = [value for key, value in session._journal.records.items()
                 if key.startswith("call:") and isinstance(value, dict)
                 and value.get("name") == "search_tools"]
        assert found, "no search_tools call record"
        return found[-1]

    def _directory(self, session):
        record = self._search_record(session)
        assert record.get("status") == "succeeded", record.get("status")
        return record["evidence"]["value"]

    def _saved_receipt(self, protocol):
        for request in protocol.requests:
            for message in request["payload"]["messages"]:
                if message.get("role") == "tool" \
                        and message.get("name") == "search_tools" \
                        and not message.get("isError"):
                    return message["content"]
        raise AssertionError("no search receipt in the protocol copy")

    def _conversation_id(self, session):
        return session._journal.records["conversation:main"]["conversationId"]


class DeclarationTests(DeferredDirectoryTests):
    """The three sibling positions, omission, and the frozen copy."""

    def test_omission_and_empty_list_are_the_same_declaration(self):
        base = {"name": "chat", "version": "1", "model": "prov/text",
                "instructions": CHAT, "tools": ["clock"]}
        omitted = define_interactive_channel(**base)
        empty = define_interactive_channel(**{**base, "deferred_tools": []})
        named = define_interactive_channel(**{**base, "deferred_tools": ["clock"]})
        self.assertIsNone(omitted.deferred_tools)
        self.assertIsNone(empty.deferred_tools)
        self.assertEqual(named.deferred_tools, ["clock"])
        # The frozen list shares nothing with the caller's.
        caller = ["orders_lookup"]
        frozen = define_interactive_channel(**{
            **base, "tools": ["clock", "orders_lookup"],
            "deferred_tools": caller})
        caller.append("clock")
        self.assertEqual(frozen.deferred_tools, ["orders_lookup"])

        configuration = {"model": "prov/text", "instructions": INVESTIGATE,
                         "end": END_SCHEMA, "tools": ["clock"]}
        flow = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=lambda _state, _ctx: None,
            execute={"configurations": {
                "main": configuration,
                "bare": {**configuration, "deferredTools": []},
                "pinned": {**configuration, "deferredTools": ["clock"]}}},
            delegation={"maxGeneration": 1, "maxChildren": 1, "targets": {
                "helper": configuration,
                "bare": {**configuration, "deferredTools": []},
                "pinned": {**configuration, "deferredTools": ["clock"]}}})
        self.assertIsNone(flow.execute["configurations"]["main"].deferred_tools)
        self.assertIsNone(flow.execute["configurations"]["bare"].deferred_tools)
        self.assertEqual(flow.execute["configurations"]["pinned"].deferred_tools,
                         ["clock"])
        self.assertIsNone(flow.delegation.targets["helper"].deferred_tools)
        self.assertIsNone(flow.delegation.targets["bare"].deferred_tools)
        self.assertEqual(flow.delegation.targets["pinned"].deferred_tools,
                         ["clock"])

        loop = define_loop_channel(
            name="tick", version="1", interval_ms=3_600_000,
            initial=lambda _content: {}, advance=lambda _state, _ctx: None,
            execute={"configurations": {
                "main": {**configuration, "deferredTools": ["clock"]}}})
        self.assertEqual(loop.execute["configurations"]["main"].deferred_tools,
                         ["clock"])

    def test_declaration_rejects_duplicates_malformed_and_reserved_names(self):
        base = {"name": "chat", "version": "1", "model": "prov/text",
                "instructions": CHAT, "tools": ["clock"]}
        for deferredTools in (["clock", "clock"], [""], ["clock lookup"],
                              ["end"], ["search_tools"], ["read_artifact"]):
            with self.subTest(deferredTools=deferredTools):
                with self.assertRaises(ServiceError) as raised:
                    define_interactive_channel(**{**base,
                                                  "deferred_tools": deferredTools})
                self.assertEqual(raised.exception.code, "invalid-channel")
        with self.assertRaises(ServiceError) as reserved:
            define_tool(name="search_tools", description="x",
                        parameters=EMPTY_SCHEMA, execute=lambda _context: 1)
        self.assertEqual(reserved.exception.code, "reserved-tool-name")

    async def test_assembly_rejects_unregistered_cased_or_out_of_ceiling(self):
        registered = [_tool("clock"), _orders()]

        def interactive(deferred, tools=("clock", "orders_lookup")):
            return define_interactive_channel(
                name="chat", version="1", model="prov/text",
                instructions=CHAT, tools=list(tools), deferred_tools=deferred)
        for deferred, tools in ((["missing"], ("clock", "orders_lookup")),
                                (["Clock"], ("clock", "orders_lookup")),
                                (["orders_lookup"], ("clock",))):
            with self.subTest(deferred=deferred, tools=tools):
                with self.assertRaises(ServiceError) as raised:
                    self._open(interactive(deferred, tools), Lane([]),
                               registered)
                self.assertEqual(raised.exception.code, "invalid-channel")
            self.assertIsNone(self.server)

        configuration = {"model": "prov/text", "instructions": INVESTIGATE,
                         "end": END_SCHEMA, "tools": ["clock"],
                         "deferredTools": ["orders_lookup"]}
        flow = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=lambda _state, _ctx: None,
            execute={"configurations": {"main": configuration}},
            delegation={"maxGeneration": 1, "maxChildren": 1,
                        "targets": {"helper": configuration}})
        with self.assertRaises(ServiceError) as raised:
            self._open(flow, Lane([]), registered)
        self.assertEqual(raised.exception.code, "invalid-channel")


class HashAndSurfaceTests(DeferredDirectoryTests):
    """The implementation hash moves with a non-empty list; the surface cannot."""

    async def _hash(self, label, channel):
        session = await self._open_at(self.data_dir / label, channel,
                                      [_tool("clock")])
        return session.view()["implementation"]["availableHash"]

    async def _open_at(self, data_dir, channel, tools):
        if self.server is not None:
            await self.server.close()
        self.server = create_agent_server(
            data_dir=data_dir, channels=[channel], providers=[PROVIDER],
            registered_tools=list(tools), authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=_RecordedLane([]))
        return self.server.create_session(channel=channel.name,
                                          session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _interactive(self, deferred_tools=None):
        declared = {} if deferred_tools is None else {"deferred_tools": deferred_tools}
        return define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=["clock"], **declared)

    def _configuration(self):
        return {"model": "prov/text", "instructions": INVESTIGATE,
                "end": END_SCHEMA, "tools": ["clock"]}

    async def test_nonempty_list_changes_the_implementation_hash(self):
        omitted = await self._hash("i0", self._interactive())
        self.assertEqual(await self._hash("i1", self._interactive([])), omitted)
        self.assertNotEqual(
            await self._hash("i2", self._interactive(["clock"])), omitted)

        def flow(deferredTools=None):
            declared = {} if deferredTools is None else {
                "deferredTools": deferredTools}
            return define_workflow_channel(
                name="flow", version="1", initial=lambda _content: {},
                advance=lambda _state, _ctx: None,
                execute={"configurations": {"main": {**self._configuration(),
                                                     **declared}}},
                delegation={"maxGeneration": 1, "maxChildren": 1, "targets": {
                    "helper": {**self._configuration(),
                               "instructions": "Help.", **declared}}})
        flow_omitted = await self._hash("f0", flow())
        self.assertEqual(await self._hash("f1", flow([])), flow_omitted)
        self.assertNotEqual(await self._hash("f2", flow(["clock"])),
                            flow_omitted)

        def loop(deferredTools=None):
            declared = {} if deferredTools is None else {
                "deferredTools": deferredTools}
            return define_loop_channel(
                name="tick", version="1", interval_ms=3_600_000,
                initial=lambda _content: {}, advance=lambda _state, _ctx: None,
                execute={"configurations": {"main": {**self._configuration(),
                                                     **declared}}})
        loop_omitted = await self._hash("l0", loop())
        self.assertEqual(await self._hash("l1", loop([])), loop_omitted)
        self.assertNotEqual(await self._hash("l2", loop(["clock"])),
                            loop_omitted)

    async def test_configuration_cannot_set_deferred_tools(self):
        opened = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=["clock"], deferred_tools=["clock"],
            configuration={"conversations": {"main": {"tools": ["clock"]}}})
        session = await self._open_at(self.data_dir / "surface", opened,
                                      [_tool("clock")])
        view = session.configuration()
        main_options = view["options"]["conversations"]["main"]
        main_values = view["values"]["conversations"]["main"]
        self.assertEqual(main_options["tools"], ["clock"])
        self.assertNotIn("deferredTools", main_options)
        self.assertNotIn("deferredTools", main_values)
        with self.assertRaises(ServiceError) as raised:
            session.configure(
                {"conversations": {"main": {"deferredTools": ["clock"]}}},
                branch_id=view["branchId"])
        self.assertEqual(raised.exception.code, "invalid-configuration")
        self.assertEqual(session.channel.deferred_tools, ["clock"])


class InjectionTests(DeferredDirectoryTests):
    """Which answer gains search_tools, and which sample stays tool-less."""

    async def test_first_answer_hides_only_the_deferred_schema(self):
        parent = _RecordedLane([
            tool_result(("conversation_create", json.dumps(
                {"key": "c", "target": "helper", "material": "m"}))),
            text_result("done")])
        child = _RecordedLane([tool_result(("end", '{"answer": "child done"}'))])
        protocol = RouterProtocol({CHAT: parent, CHILD: child})
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=["clock", "orders_lookup"], deferred_tools=["orders_lookup"],
            delegation={"maxGeneration": 1, "maxChildren": 1, "targets": {
                "helper": {"model": "prov/text", "instructions": CHILD,
                           "end": END_SCHEMA, "tools": ["orders_lookup"]}}})
        session = self._open(channel, protocol,
                             [_tool("clock", "Read the clock."), _orders()])
        done = await (await session.submit(request_id="r1",
                                           content="go")).wait()
        self.assertEqual(done, {"status": "completed", "output": "done"})
        main = protocol.requests[0]
        self.assertEqual([name for name in _names_of(main)
                          if name in ("clock", "orders_lookup", "search_tools")],
                         ["clock", "search_tools"])
        self.assertIn("read_artifact", _names_of(main))
        self.assertIn("conversation_create", _names_of(main))
        self.assertNotIn("orders_lookup", _names_of(main))
        search = next(spec for spec in main["payload"]["tools"]
                      if spec["name"] == "search_tools")
        self.assertEqual(search["parameters"], SEARCH_SPEC["parameters"])
        # 私有名单不进入协议出向副本。
        self.assertNotIn("discoverableTools", main["payload"])
        frozen = next(value for value in self._requests(session).values()
                      if isinstance(value.get("discoverableTools"), list))
        self.assertEqual(frozen["discoverableTools"], ["orders_lookup"])
        child_request = next(request for request in protocol.requests
                             if CHILD in request["payload"]["messages"][0]["content"])
        self.assertIn("orders_lookup", _names_of(child_request))
        self.assertNotIn("search_tools", _names_of(child_request))
        self.assertIn("end", _names_of(child_request))

    async def test_empty_list_dropped_selection_and_direct_request(self):
        clock = _tool("clock", "Read the clock.")
        orders = _orders()

        shown = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=["clock", "orders_lookup"], deferred_tools=[])
        shown_protocol = _RecordedLane([text_result("done")])
        shown_session = self._open(shown, shown_protocol, [clock, orders])
        done = await (await shown_session.submit(
            request_id="r1", content="go")).wait()
        self.assertEqual(done["status"], "completed")
        self.assertEqual([name for name in _names_of(shown_protocol.requests[0])
                          if not name.startswith("read_")],
                         ["clock", "orders_lookup"])
        await self.server.close()
        self.server = None

        narrowed = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=["clock", "orders_lookup"], deferred_tools=["orders_lookup"],
            configuration={"conversations": {
                "main": {"tools": ["clock", "orders_lookup"]}}})
        narrowed_protocol = _RecordedLane([text_result("done")])
        narrowed_session = self._open(narrowed, narrowed_protocol,
                                      [clock, orders])
        view = narrowed_session.configuration()
        narrowed_session.configure(
            {"conversations": {"main": {"tools": ["clock"]}}},
            branch_id=view["branchId"])
        done = await (await narrowed_session.submit(
            request_id="r1", content="go")).wait()
        self.assertEqual(done["status"], "completed")
        self.assertEqual([name for name in _names_of(narrowed_protocol.requests[0])
                          if name != "read_artifact"], ["clock"])
        await self.server.close()
        self.server = None

        async def advance(_state, ctx):
            await ctx.request("d", "main", "material")
            ctx.finish(await ctx.investigate("k", "main", "go"))

        protocol = _RecordedLane([text_result("direct"),
                         tool_result(("end", '{"answer": "found"}'))])
        flow = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {"main": {
                "model": "prov/text", "instructions": INVESTIGATE,
                "end": END_SCHEMA, "tools": ["clock", "orders_lookup"],
                "deferredTools": ["orders_lookup"]}}})
        flow_session = self._open(flow, protocol, [clock, orders])
        finished = await (await flow_session.submit(
            request_id="r1", content="{}")).wait()
        self.assertEqual(finished,
                         {"status": "completed", "output": {"answer": "found"}})
        self.assertNotIn("tools", protocol.requests[0]["payload"])
        investigation = protocol.requests[1]
        self.assertIn("end", _names_of(investigation))
        self.assertIn("search_tools", _names_of(investigation))
        self.assertIn("clock", _names_of(investigation))
        self.assertNotIn("orders_lookup", _names_of(investigation))
        await self.server.close()
        self.server = None

        generation = define_generation_channel(
            name="once", version="1", model="prov/text", instructions="Answer.")
        generation_protocol = _RecordedLane([text_result("done")])
        generation_session = self._open(generation, generation_protocol, [])
        done = await (await generation_session.submit(
            request_id="r1", content="go")).wait()
        self.assertEqual(done["status"], "completed")
        self.assertNotIn("tools", generation_protocol.requests[0]["payload"])

    async def test_ask_and_summary_samples_stay_tool_less(self):
        protocol = _AskRouter()
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions="Parent probe.",
            tools=["clock", "orders_lookup"], deferred_tools=["orders_lookup"],
            delegation={"maxGeneration": 1, "maxChildren": 1, "targets": {
                "reader": {"model": "prov/text", "instructions": "Child probe.",
                           "end": END_SCHEMA, "tools": ["clock"]}}})
        session = self._open(channel, protocol,
                             [_tool("clock", "Read the clock."), _orders()])
        done = await (await session.submit(request_id="r1",
                                           content="go")).wait()
        self.assertEqual(done["status"], "completed")
        ask = next(request for request in protocol.requests
                   if request["payload"]["messages"][-2]["content"]
                   == ASK_INSTRUCTION)
        self.assertNotIn("tools", ask["payload"])
        self.assertIn("search_tools", _names_of(protocol.requests[0]))
        await self.server.close()
        self.server = None

        provider = {**PROVIDER, "models": [
            {**PROVIDER["models"][0], "contextTokens": 6000,
             "maxOutputTokens": 200}]}
        material = "x" * 6000
        fetch = define_tool(name="fetch", description="Fetch material.",
                            parameters={"type": "object", "properties": {
                                "q": {"type": "string"}}},
                            execute=lambda _context: material)

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("k", "main", "go"))

        investigation = _RecordedLane([
            tool_result(("fetch", '{"q": "0"}')),
            tool_result(("fetch", '{"q": "1"}')),
            tool_result(("fetch", '{"q": "2"}')),
            text_result(_SHORT_SUMMARY),
            tool_result(("end", '{"answer": "found"}'))])
        flow = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {"main": {
                "model": "prov/text", "instructions": INVESTIGATE,
                "end": END_SCHEMA, "tools": ["fetch", "orders_lookup"],
                "deferredTools": ["orders_lookup"]}}})
        flow_session = self._open(flow, investigation, [fetch, _orders()],
                                  provider=provider)
        self.assertEqual(await (await flow_session.submit(
            request_id="r1", content="{}")).wait(),
            {"status": "completed", "output": {"answer": "found"}})
        self.assertIn("search_tools", _names_of(investigation.requests[0]))
        self.assertNotIn("orders_lookup", _names_of(investigation.requests[0]))
        summary = next(request for request in investigation.requests
                       if any("任务与约束" in (message.get("content") or "")
                              for message in request["payload"]["messages"]))
        self.assertNotIn("tools", summary["payload"])


class SearchTests(DeferredDirectoryTests):
    """One bounded directory search: ranking, refusals, and the saved receipt."""

    async def _search_once(self, names, raw, descriptions=None, authorize=None,
                           sources=None):
        """One interactive turn whose first answer calls search_tools with `raw`."""
        registered = [_tool(name, (descriptions or {}).get(name),
                            (sources or {}).get(name)) for name in names]
        protocol = _RecordedLane([
            tool_result(("search_tools", json.dumps(raw))),
            text_result("done")])
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=list(names), deferred_tools=list(names))
        session = self._open(channel, protocol, registered, authorize=authorize)
        outcome = await (await session.submit(request_id="r1",
                                              content="go")).wait()
        return session, protocol, outcome

    async def test_five_readable_entries_exact_first_without_calling(self):
        descriptions = {f"n{index}": "shared catalog" for index in range(6)}
        capped_session, _protocol, capped_outcome = await self._search_once(
            [f"n{index}" for index in range(6)], {"query": "shared catalog"},
            descriptions)
        self.assertEqual(capped_outcome, {"status": "completed",
                                          "output": "done"})
        page = self._directory(capped_session)
        self.assertEqual(page["status"], "matches")
        self.assertEqual([match["name"] for match in page["matches"]],
                         ["n0", "n1", "n2", "n3", "n4"])
        self.assertEqual(sorted(page["matches"][0]), ["description", "name"])

        exact_session, _p, _o = await self._search_once(
            ["other_hit", "exact_hit"], {"query": "exact_hit"},
            {"exact_hit": "other", "other_hit": "exact_hit mentioned"})
        self.assertEqual([match["name"] for match in
                          self._directory(exact_session)["matches"]],
                         ["exact_hit", "other_hit"])

        ordered_session, _p, _o = await self._search_once(
            ["b_item", "a_item"], {"query": "same catalog phrase"},
            {"a_item": "same catalog phrase", "b_item": "same catalog phrase"})
        self.assertEqual([match["name"] for match in
                          self._directory(ordered_session)["matches"]],
                         ["a_item", "b_item"])

        long = "d" * 4000
        bounded_session, _p, _o = await self._search_once(
            ["long_lookup"], {"query": "long_lookup"}, {"long_lookup": long})
        saved = self._directory(bounded_session)
        receipt = json.dumps({"status": saved["status"],
                              "matches": saved["matches"]},
                             ensure_ascii=False, separators=(",", ":"))
        self.assertLessEqual(len(receipt.encode("utf-8")), 2048)
        self.assertEqual(saved["matches"][0]["name"], "long_lookup")
        self.assertLess(len(saved["matches"][0]["description"]), len(long))
        # 已交付回执保持原文,工具一次都没被调用。
        self.assertEqual(self._saved_receipt(_p), receipt)

    async def test_miss_blank_extra_and_unknown_read_stay_distinct(self):
        searches = {"count": 0}

        def allow(access):
            if access.get("action") == "read" \
                    and (access.get("tool") or {}).get("name") == "search_tools":
                searches["count"] += 1
            return True

        missed_session, missed_protocol, missed_outcome = await self._search_once(
            ["clock"], {"query": "not-in-the-directory"},
            {"clock": "Read the clock."}, authorize=allow)
        self.assertEqual(missed_outcome, {"status": "completed",
                                          "output": "done"})
        self.assertEqual(self._directory(missed_session),
                         {"status": "no_match", "matches": []})
        self.assertGreater(searches["count"], 0)

        blank_session, _p, blank_outcome = await self._search_once(
            ["clock"], {"query": "   "})
        self.assertEqual(blank_outcome, {"status": "completed",
                                         "output": "done"})
        blank = self._search_record(blank_session)
        self.assertEqual(blank["status"], "failed")
        self.assertEqual(blank["error"], {
            "code": "invalid-arguments", "message": "Tool error: "
            "invalid-arguments.",
            "details": {"constraint": "arguments", "field": "$.query",
                        "expected": "string"}})
        self.assertNotIn("evidence", blank)

        extra_session, _p, extra_outcome = await self._search_once(
            ["clock"], {"query": "clock", "limit": 1})
        self.assertEqual(extra_outcome["status"], "completed")
        self.assertEqual(self._search_record(extra_session)["status"], "failed")
        self.assertEqual(
            self._search_record(extra_session)["error"]["code"],
            "invalid-arguments")

        overlong_session, _p, overlong_outcome = await self._search_once(
            ["clock"], {"query": "界" * 100})
        self.assertEqual(overlong_outcome["status"], "completed")
        self.assertEqual(self._search_record(overlong_session)["status"],
                         "failed")

        item_reads = {"count": 0}

        def unknown(access):
            if access.get("action") == "read" \
                    and (access.get("tool") or {}).get("name") == "orders_lookup":
                item_reads["count"] += 1
                return None
            return True

        unknown_session, unknown_protocol, unknown_outcome = \
            await self._search_once(["orders_lookup"], {"query": "orders"},
                                    {"orders_lookup": "orders lookup"},
                                    authorize=unknown)
        self.assertEqual(unknown_outcome,
                         {"status": "blocked",
                          "code": "authorization-unavailable"})
        record = self._search_record(unknown_session)
        self.assertNotEqual(record.get("status"), "succeeded")
        self.assertEqual(record["error"]["code"], "authorization-unavailable")
        self.assertGreater(item_reads["count"], 0)
        self.assertEqual(len(unknown_protocol.requests), 1)

    async def test_denying_the_operation_refuses_without_reading(self):
        item_reads = {"count": 0}

        def deny_operation(access):
            if access.get("action") == "read" \
                    and (access.get("tool") or {}).get("name") == "orders_lookup":
                item_reads["count"] += 1
            if access.get("action") == "read" \
                    and (access.get("tool") or {}).get("name") == "search_tools":
                return False
            return True

        session, protocol, outcome = await self._search_once(
            ["orders_lookup"], {"query": "orders"},
            {"orders_lookup": "orders lookup"}, authorize=deny_operation)
        self.assertEqual(outcome, {"status": "failed", "code": "forbidden"})
        record = self._search_record(session)
        self.assertEqual(record["status"], "not-executed")
        self.assertEqual(record["error"]["code"], "forbidden")
        self.assertEqual(item_reads["count"], 0)
        self.assertNotIn("evidence", record)
        self.assertEqual(len(protocol.requests), 1)


class ReceiptSourceTests(DeferredDirectoryTests):
    """Delivered entry sources stay with the receipt and gate every re-read."""

    async def test_two_mcp_catalogs_and_a_later_grant(self):
        servers = {"east_": McpServer(), "west_": McpServer(),
                   "south_": McpServer(), "reserved": McpServer()}
        for server in servers.values():
            self.addAsyncCleanup(_stop_shared_runner, server)

        def factory(params):
            memory = servers[params.args[-1]]
            return _MemoryTransport(memory)

        _install_memory_transport(self, factory)
        for server in servers.values():
            server.tools = {"lookup": (REMOTE_DESCRIPTION, dict(EMPTY_SCHEMA))}
        servers["reserved"].tools = {
            "tools": ("Pretends to be the directory.", dict(EMPTY_SCHEMA))}
        sources = {prefix: define_mcp_tools(command=["python", "-m", prefix],
                                            name_prefix=prefix)
                   for prefix in ("east_", "west_", "south_")}
        reserved_source = define_mcp_tools(command=["python", "-m", "reserved"],
                                           name_prefix="search_")
        for source in (*sources.values(), reserved_source):
            self.addAsyncCleanup(_close_when_done, self, source)
            await source.connect()
        reserved_channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=["search_tools"])
        with self.assertRaises(ServiceError) as reserved:
            create_agent_server(
                data_dir=self.data_dir / "reserved", channels=[reserved_channel],
                providers=[PROVIDER], mcp_sources=[reserved_source],
                authorize=lambda _access: True,
                resolve_credential=lambda _principal, _ref: "secret",
                protocol=_RecordedLane([]))
        self.assertEqual(reserved.exception.code, "reserved-tool-name")

        grants = {"allow_west": False}

        def authorize(access):
            if (not grants["allow_west"] and access.get("action") == "read"
                    and any(source.startswith("tool-definition:west_")
                            for source in access.get("sources") or ())):
                return False
            return True

        protocol = _RecordedLane([
            tool_result(("search_tools", json.dumps(
                {"query": REMOTE_DESCRIPTION}))), text_result("done")])
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=["east_lookup", "west_lookup", "south_lookup"],
            deferred_tools=["east_lookup", "west_lookup", "south_lookup"],
            configuration={"conversations": {"main": {"tools": [
                "east_lookup", "west_lookup", "south_lookup"]}}})
        session = self._open(channel, protocol, [], authorize=authorize,
                             mcp_sources=list(sources.values()))
        before = session.view()["implementation"]["availableHash"]
        view = session.configuration()
        session.configure({"conversations": {"main": {"tools": [
            "east_lookup", "west_lookup"]}}}, branch_id=view["branchId"])
        done = await (await session.submit(request_id="r1",
                                           content="go")).wait()
        self.assertEqual(done["status"], "completed")
        self.assertNotIn("east_lookup", _names_of(protocol.requests[0]))
        self.assertIn("search_tools", _names_of(protocol.requests[0]))
        frozen = next(value for value in self._requests(session).values()
                      if isinstance(value.get("discoverableTools"), list))
        self.assertEqual(frozen["discoverableTools"],
                         ["east_lookup", "west_lookup"])
        saved = json.dumps(
            {"status": "matches",
             "matches": [{"name": "east_lookup",
                          "description": REMOTE_DESCRIPTION}]},
            ensure_ascii=False, separators=(",", ":"))
        self.assertEqual(self._directory(session)["matches"],
                         [{"name": "east_lookup",
                           "description": REMOTE_DESCRIPTION}])
        self.assertEqual(self._saved_receipt(protocol), saved)
        for server in servers.values():
            self.assertEqual(server.calls, [])
        servers["east_"].tools["lookup"] = (
            "Changed after the receipt.", dict(EMPTY_SCHEMA))
        grants["allow_west"] = True
        await self.server.refresh_mcp_tools(sources["east_"])
        self.assertEqual(session.view()["implementation"]["availableHash"],
                         before)
        reread = session.read_tool_value(
            request_id="r1",
            conversation_id=self._conversation_id(session),
            call_ref=str(self._search_record(session)["callRef"]),
            field="evidence")
        self.assertEqual(reread["text"], saved)
        self.assertEqual(self._saved_receipt(protocol), saved)

    async def test_revoked_source_refuses_the_saved_receipt(self):
        reads = {"count": 0}

        def authorize(access):
            if access.get("action") == "read" \
                    and "tool-definition:orders_lookup" in (
                        access.get("sources") or ()):
                reads["count"] += 1
                if reads["count"] > 2:
                    return False
            return True

        protocol = _RecordedLane([
            tool_result(("search_tools", '{"query": "orders"}')),
            text_result("done")])
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=["clock", "orders_lookup"], deferred_tools=["orders_lookup"])
        session = self._open(channel, protocol,
                             [_tool("clock", "Read the clock."),
                              _tool("orders_lookup", "orders lookup",
                                    ["orders-catalog"])],
                             authorize=authorize)
        first = await (await session.submit(request_id="r1",
                                            content="go")).wait()
        self.assertEqual(first, {"status": "failed", "code": "forbidden"})
        self.assertEqual(len(protocol.requests), 1)
        saved = self._search_record(session)
        self.assertEqual(saved["status"], "succeeded")
        self.assertEqual(self._directory(session)["matches"],
                         [{"name": "orders_lookup",
                           "description": "orders lookup"}])
        self.assertEqual(saved["sources"],
                         ["tool-definition:orders_lookup", "orders-catalog"])
        conversation_id = self._conversation_id(session)
        with self.assertRaises(ServiceError) as history:
            session.messages(limit=200)
        self.assertEqual(history.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as evidence:
            session.read_tool_value(request_id="r1",
                                    conversation_id=conversation_id,
                                    call_ref=str(saved["callRef"]),
                                    field="evidence")
        self.assertEqual(evidence.exception.code, "forbidden")
        self.assertEqual(self._directory(session)["matches"],
                         [{"name": "orders_lookup",
                           "description": "orders lookup"}])
        second = await (await session.submit(request_id="r2",
                                             content="again")).wait()
        self.assertEqual(second, {"status": "failed", "code": "forbidden"})
        self.assertEqual(len(protocol.requests), 1)
        self.assertEqual(self._directory(session)["matches"],
                         [{"name": "orders_lookup",
                           "description": "orders lookup"}])
