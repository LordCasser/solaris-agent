"""Candidate replacement, frozen admission, original-name dispatch, and recovery.

The scenarios are the last two added requirements of discover-deferred-tools.
Search receipts stay the directory JSON; admission is what the next ordinary
answer of that same turn actually sends. A guessed or unadmitted name is
refused with `tool-not-allowed` consistently across TS, Python, and Rust.
"""

import asyncio
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (ModelError, ServiceError, create_agent_server,
                           define_interactive_channel, define_loop_channel,
                           define_mcp_tools, define_tool,
                           define_workflow_channel)
from solaris_agent.core.context.compaction import HEADINGS
from solaris_agent.core.tool.discovery import committed_discovery

from .fakes import PRINCIPAL, PROVIDER
from .test_compaction_trigger import ScriptedProtocol
from .test_delegation import text_result, tool_result
from .test_mcp_tools import (McpServer, _close_when_done,
                             _install_memory_transport, _memory_factory)

EMPTY = {"type": "object", "properties": {}}
END = {"type": "object", "properties": {"answer": {"type": "string"}},
       "required": ["answer"]}
CHAT = "Chat."
CHILD = "Help the child."
TIGHT = {**PROVIDER, "models": [{"id": "text", "contextTokens": 3000,
                                 "maxOutputTokens": 256}]}
SHORT = "\n".join(f"{heading}\n无记录" for heading in HEADINGS)
HUGE = "\n".join(f"{heading}\n{'x' * 4000}" for heading in HEADINGS)
FAT = {"type": "object", "properties": {
    "blob": {"type": "string", "description": "x" * 20_000}}}


def _tool(name, description=None, execute=None, parameters=None):
    def default(_context):
        return "ok"

    return define_tool(name=name, description=description or name,
                       parameters=dict(parameters or EMPTY),
                       execute=execute or default)


def _call(name, arguments):
    return tool_result((name, json.dumps(arguments)))


def _names(request):
    return [spec["name"] for spec in request["payload"].get("tools") or []]


def _schema(request, name):
    return next(spec["parameters"] for spec in request["payload"]["tools"]
                if spec["name"] == name)


def _note(request):
    for message in request["payload"]["messages"]:
        content = message.get("content")
        if (message.get("role") == "system" and isinstance(content, str)
                and content.startswith("Deferred tools:")):
            return content
    return None


def _calls(session, name):
    return [value for key, value in session._journal.records.items()
            if key.startswith("call:") and isinstance(value, dict)
            and value.get("name") == name]


def _code(record):
    error = record.get("error") if isinstance(record, dict) else None
    return error.get("code") if isinstance(error, dict) else None


def _chat(deferred, tools, **extra):
    return define_interactive_channel(
        name="chat", version="1", model="prov/text", instructions=CHAT,
        tools=list(tools), deferred_tools=list(deferred), **extra)


class _Held(ScriptedProtocol):
    """Hold the first send so a steer can be queued before its tool batch."""

    def __init__(self, script):
        super().__init__(script)
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def _stream(self, outcome):
        if len(self.requests) == 1:
            self.started.set()
            await self.release.wait()
        async for event in super()._stream(outcome):
            yield event


class DeferredAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-admission-")
        self.data_dir = Path(self._temp.name)
        self._opens = 0

    async def asyncTearDown(self):
        self._temp.cleanup()

    def _server(self, channel, protocol, tools, *, authorize=None,
                provider=None, mcp_sources=None, data_dir=None):
        self._opens += 1
        directory = data_dir or (self.data_dir / str(self._opens))
        server = create_agent_server(
            data_dir=directory, channels=[channel],
            providers=[provider or PROVIDER], registered_tools=list(tools),
            mcp_sources=mcp_sources,
            authorize=authorize or (lambda _access: True),
            resolve_credential=lambda _principal, _reference: "secret",
            protocol=protocol)
        self.addAsyncCleanup(server.close)
        return server

    def _session(self, channel, protocol, tools, **kwargs):
        server = self._server(channel, protocol, tools, **kwargs)
        return server.create_session(channel=channel.name,
                                     session_id=str(uuid4()),
                                     principal=PRINCIPAL)

    def _freeze(self, session) -> Path:
        source = Path(session._journal.path)
        dest = self.data_dir / f"cold-{self._opens}"
        self._opens += 1
        target = dest / source.parent.name
        target.mkdir(parents=True)
        shutil.copy(source, target / source.name)
        artifacts = Path(str(source).removesuffix(".jsonl") + ".artifacts")
        if artifacts.is_dir():
            shutil.copytree(artifacts, target / artifacts.name)
        return dest

    def _reopen(self, data_dir, session_id, protocol, tools, channel):
        server = self._server(channel, protocol, tools, data_dir=data_dir)
        return server.create_session(channel=channel.name,
                                     session_id=session_id,
                                     principal=PRINCIPAL)

    async def test_same_batch_searches_guess_and_steer_admit_only_the_later_hit(self):
        executed = []
        alpha = _tool("alpha", "alpha orders",
                      lambda _context: executed.append("alpha"))
        beta = _tool("beta", "beta orders",
                     lambda _context: executed.append("beta"))
        clock = _tool("clock", "Read the clock.",
                      lambda _context: executed.append("clock"))
        protocol = _Held([
            tool_result(("search_tools", json.dumps({"query": "alpha"})),
                        ("alpha", "{}"),
                        ("search_tools", json.dumps({"query": "beta"}))),
            text_result("done"),
            text_result("after"),
        ])
        session = self._session(
            _chat(["alpha", "beta"], ["clock", "alpha", "beta"]), protocol,
            [clock, alpha, beta])
        original = await session.submit(request_id="r1", content="go")
        await protocol.started.wait()
        steer = await session.submit(request_id="r2", content="direction",
                                     mode="steer")
        protocol.release.set()
        self.assertEqual((await original.wait())["status"], "completed")
        self.assertEqual((await steer.wait())["status"], "completed")
        self.assertEqual(executed, [])
        self.assertNotIn("alpha", _names(protocol.requests[0]))
        self.assertNotIn("beta", _names(protocol.requests[0]))
        self.assertIn("clock", _names(protocol.requests[0]))
        self.assertIn("search_tools", _names(protocol.requests[0]))
        admitted = protocol.requests[1]
        self.assertIn("clock", _names(admitted))
        self.assertIn("search_tools", _names(admitted))
        self.assertNotIn("alpha", _names(admitted))
        self.assertEqual(_schema(admitted, "beta"), EMPTY)
        self.assertIn("admitted beta", _note(admitted) or "")
        self.assertTrue(any(message.get("content") == "direction"
                            for message in admitted["payload"]["messages"]))
        guessed = _calls(session, "alpha")
        self.assertEqual(len(guessed), 1)
        self.assertEqual(guessed[0]["status"], "not-executed")
        self.assertEqual(_code(guessed[0]), "tool-not-allowed")
        self.assertEqual([record["status"] for record in _calls(session, "search_tools")],
                         ["succeeded", "succeeded"])

    async def test_steer_that_misses_the_open_turn_starts_without_candidates(self):
        protocol = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            text_result("first"),
            text_result("second"),
        ])
        session = self._session(
            _chat(["alpha"], ["clock", "alpha"]), protocol,
            [_tool("clock", "Read the clock."), _tool("alpha", "alpha orders")])
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        self.assertIn("alpha", _names(protocol.requests[1]))
        await session.when_idle()
        self.assertEqual((await (await session.submit(
            request_id="r2", content="later", mode="steer")).wait())["status"],
            "completed")
        self.assertNotIn("alpha", _names(protocol.requests[2]))
        self.assertIn("search_tools", _names(protocol.requests[2]))
        self.assertIsNone(_note(protocol.requests[2]))

    async def test_second_empty_search_clears_the_candidate(self):
        executed = []
        alpha = _tool("alpha", "alpha orders",
                      lambda _context: executed.append("alpha") or "found")
        protocol = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            tool_result(("alpha", "{}"),
                        ("search_tools", json.dumps({"query": "zzzz-absent"}))),
            text_result("done"),
        ])
        session = self._session(
            _chat(["alpha"], ["clock", "alpha"]), protocol,
            [_tool("clock", "Read the clock."), alpha])
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        self.assertEqual(executed, ["alpha"])
        self.assertIn("alpha", _names(protocol.requests[1]))
        self.assertNotIn("alpha", _names(protocol.requests[2]))
        self.assertIn("admitted none", _note(protocol.requests[2]) or "")
        self.assertEqual(_calls(session, "alpha")[0]["status"], "succeeded")

        async def advance(_state, context):
            await context.investigate("first", "main", "one")
            context.finish(await context.investigate("second", "main", "two"))

        flow = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {"main": {
                "model": "prov/text", "instructions": "Investigate.",
                "end": END, "tools": ["alpha"], "deferredTools": ["alpha"]}}})
        flow_protocol = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            _call("end", {"answer": "one"}),
            _call("end", {"answer": "two"}),
        ])
        flow_session = self._session(flow, flow_protocol, [_tool("alpha", "alpha orders")])
        self.assertEqual(await (await flow_session.submit(
            request_id="w1", content="{}")).wait(),
            {"status": "completed", "output": {"answer": "two"}})
        self.assertIn("alpha", _names(flow_protocol.requests[1]))
        self.assertNotIn("alpha", _names(flow_protocol.requests[2]))
        self.assertIn("search_tools", _names(flow_protocol.requests[2]))

    async def test_invalid_search_does_not_replace_a_committed_candidate(self):
        protocol = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            _call("search_tools", {"query": " "}),
            text_result("still"),
        ])
        session = self._session(
            _chat(["alpha"], ["alpha"]), protocol,
            [_tool("alpha", "alpha orders")])
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        self.assertIn("alpha", _names(protocol.requests[1]))
        self.assertIn("alpha", _names(protocol.requests[2]))
        second = _calls(session, "search_tools")[1]
        self.assertEqual(second["status"], "failed")
        self.assertEqual(_code(second), "invalid-arguments")
        self.assertNotIn("discovery", second)

    async def test_oversized_schema_is_skipped_and_a_sole_hit_stays_explicit(self):
        alpha = _tool("alpha", "alpha orders", lambda _context: "no", FAT)
        beta = _tool("beta", "beta orders")
        both = ScriptedProtocol([
            _call("search_tools", {"query": "orders"}),
            _call("beta", {}),
            text_result("done"),
        ])
        session = self._session(
            _chat(["alpha", "beta"], ["clock", "alpha", "beta"]), both,
            [_tool("clock", "Read the clock."), alpha, beta], provider=TIGHT)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        self.assertNotIn("alpha", _names(both.requests[1]))
        self.assertEqual(_schema(both.requests[1], "beta"), EMPTY)
        self.assertIn("clock", _names(both.requests[1]))
        note = _note(both.requests[1]) or ""
        self.assertIn("admitted beta", note)
        self.assertIn("budget omitted alpha", note)
        self.assertEqual(_calls(session, "beta")[0]["status"], "succeeded")

        only = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            text_result("baseline"),
        ])
        alone = self._session(
            _chat(["alpha"], ["clock", "alpha"]), only,
            [_tool("clock", "Read the clock."), alpha], provider=TIGHT)
        self.assertEqual((await (await alone.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        self.assertNotIn("alpha", _names(only.requests[1]))
        self.assertIn("clock", _names(only.requests[1]))
        empty = _note(only.requests[1]) or ""
        self.assertIn("admitted none", empty)
        self.assertIn("budget omitted alpha", empty)
        self.assertFalse(any("x" * 100 in json.dumps(spec.get("parameters"))
                             for spec in only.requests[1]["payload"]["tools"]))

    async def test_definition_drift_drops_the_changed_tool_and_keeps_the_pin(self):
        seen = []
        alpha = _tool("alpha", "alpha orders")
        beta = _tool("beta", "beta orders",
                     lambda _context: seen.append("original") or "beta")
        clock = _tool("clock", "Read the clock.")
        holder = {}

        def touch(_context):
            registered = next(tool for tool in holder["session"].tools
                              if tool.name == "alpha")
            registered.description = "alpha changed after the search"
            return "marked"

        protocol = ScriptedProtocol([
            tool_result(("search_tools", json.dumps({"query": "orders"})),
                        ("touch", "{}")),
            _call("beta", {}),
            text_result("done"),
        ])

        def swap():
            replacement = _tool(
                "beta", "beta orders",
                lambda _context: seen.append("replacement") or "other")
            holder["session"].tools[:] = [
                replacement if tool.name == "beta" else tool
                for tool in holder["session"].tools]

        original_stream = protocol.stream

        def stream(request):
            if len(protocol.requests) == 1:
                swap()
            return original_stream(request)

        protocol.stream = stream
        session = self._session(
            _chat(["alpha", "beta"], ["clock", "touch", "alpha", "beta"]),
            protocol, [clock, _tool("touch", "Mark the drift.", touch), alpha, beta])
        holder["session"] = session
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        self.assertNotIn("alpha", _names(protocol.requests[1]))
        self.assertEqual(_schema(protocol.requests[1], "beta"), EMPTY)
        note = _note(protocol.requests[1]) or ""
        self.assertIn("definition changed, search again for alpha", note)
        self.assertIn("admitted beta", note)
        self.assertEqual(seen, ["original"])

    async def test_summary_replacement_keeps_the_admitted_tool(self):
        holder = {}

        def touch(_context):
            registered = next(tool for tool in holder["session"].tools
                              if tool.name == "alpha")
            registered.description = "changed before the next answer"
            return "marked"

        protocol = _Held([
            tool_result(("search_tools", json.dumps({"query": "orders"})),
                        ("touch", "{}")),
            ModelError("context-overflow"),
            SHORT,
            text_result("done"),
        ])
        session = self._session(
            _chat(["alpha", "beta"], ["clock", "touch", "alpha", "beta"]),
            protocol,
            [_tool("clock", "Read the clock."),
             _tool("touch", "Mark the drift.", touch),
             _tool("alpha", "alpha orders"), _tool("beta", "beta orders")])
        holder["session"] = session
        original = await session.submit(request_id="r1", content="go")
        await protocol.started.wait()
        steer = await session.submit(request_id="r2", content="x" * 8000,
                                     mode="steer")
        protocol.release.set()
        kept = await original.wait()
        self.assertEqual(kept["status"], "completed", kept)
        self.assertEqual((await steer.wait())["status"], "completed")
        carrying = [request for request in protocol.requests
                    if "definition changed" in (_note(request) or "")]
        self.assertGreaterEqual(len(carrying), 2)
        for request in carrying:
            self.assertNotIn("alpha", _names(request))
            self.assertEqual(_schema(request, "beta"), EMPTY)
            self.assertIn("clock", _names(request))
            self.assertIn("admitted beta", _note(request) or "")
        summaries = [request for request in protocol.requests
                     if any("<summary_task>" in (message.get("content") or "")
                            for message in request["payload"]["messages"])]
        self.assertEqual(len(summaries), 1)
        self.assertIsNone(summaries[0]["payload"].get("tools"))
        self.assertEqual(len(_calls(session, "search_tools")), 1)

    async def test_summary_that_no_longer_fits_is_not_retried(self):
        holder = {}

        def touch(_context):
            registered = next(tool for tool in holder["session"].tools
                              if tool.name == "alpha")
            registered.description = "changed before the next answer"
            return "marked"

        protocol = _Held([
            tool_result(("search_tools", json.dumps({"query": "orders"})),
                        ("touch", "{}")),
            ModelError("context-overflow"),
            HUGE,
            text_result("second summary must not run"),
        ])
        session = self._session(
            _chat(["alpha", "beta"], ["clock", "touch", "alpha", "beta"]),
            protocol,
            [_tool("clock", "Read the clock."),
             _tool("touch", "Mark the drift.", touch),
             _tool("alpha", "alpha orders"), _tool("beta", "beta orders")])
        holder["session"] = session
        original = await session.submit(request_id="r1", content="go")
        await protocol.started.wait()
        await session.submit(request_id="r2", content="x" * 8000, mode="steer")
        protocol.release.set()
        self.assertEqual(await original.wait(),
                         {"status": "failed", "code": "context-budget",
                          "retryable": False})
        self.assertIn("beta", _names(protocol.requests[1]))
        self.assertNotIn("alpha", _names(protocol.requests[1]))
        self.assertIn("definition changed, search again for alpha",
                      _note(protocol.requests[1]) or "")
        summaries = [request for request in protocol.requests
                     if any("<summary_task>" in (message.get("content") or "")
                            for message in request["payload"]["messages"])]
        self.assertEqual(len(summaries), 1)
        self.assertIsNone(summaries[0]["payload"].get("tools"))
        replaced = [value for key, value in session._journal.records.items()
                    if key.startswith("request:") and isinstance(value, dict)
                    and isinstance(value.get("replaces"), str)]
        self.assertEqual(replaced, [])
        self.assertEqual(len(_calls(session, "search_tools")), 1)
        self.assertFalse(any(
            any(message.get("content") == "second summary must not run"
                for message in request["payload"]["messages"])
            for request in protocol.requests))

    async def test_execute_denial_cancellation_and_steer_do_not_call_remote(self):
        memory = McpServer()
        memory.tools = {"lookup": ("Look up a remote order.", dict(EMPTY))}
        _install_memory_transport(self, _memory_factory(self, memory))
        source = define_mcp_tools(command=["python", "-m", "orders"],
                                  name_prefix="orders_")
        self.addAsyncCleanup(_close_when_done, self, source)
        await source.connect()

        def deny(access):
            tool = access.get("tool") or {}
            return not (access.get("action") == "execute"
                        and tool.get("name") == "orders_lookup")

        denied = ScriptedProtocol([
            _call("search_tools", {"query": "orders_lookup"}),
            _call("orders_lookup", {}),
            text_result("done"),
        ])
        denied_session = self._session(
            _chat(["orders_lookup"], ["clock", "orders_lookup"]), denied,
            [_tool("clock", "Read the clock.")], authorize=deny,
            mcp_sources=[source])
        self.assertEqual((await (await denied_session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        self.assertEqual(memory.calls, [])
        denied_call = _calls(denied_session, "orders_lookup")[0]
        self.assertEqual(denied_call["status"], "not-executed")
        self.assertEqual(_code(denied_call), "forbidden")

        entered = asyncio.Event()
        release = asyncio.Event()

        async def pause(_context):
            entered.set()
            await release.wait()
            return "late"

        cancel_protocol = ScriptedProtocol([
            _call("search_tools", {"query": "orders_lookup"}),
            tool_result(("pause", "{}"), ("orders_lookup", "{}")),
        ])
        cancelling = self._session(
            _chat(["orders_lookup"], ["pause", "orders_lookup"]),
            cancel_protocol, [_tool("pause", "Wait.", pause)],
            mcp_sources=[source])
        pending = await cancelling.submit(request_id="c1", content="go")
        await entered.wait()
        await cancelling.cancel()
        release.set()
        self.assertEqual((await pending.wait())["status"], "cancelled")
        self.assertEqual(memory.calls, [])
        cancelled = _calls(cancelling, "orders_lookup")[0]
        self.assertEqual(cancelled["status"], "not-executed")
        self.assertEqual(_code(cancelled), "cancelled")

        signed = {"count": 0}

        def sign(_claims):
            signed["count"] += 1
            return "proof"

        attested = define_mcp_tools(
            command=["python", "-m", "attested"], name_prefix="orders_",
            submitter_attestations={"lookup": {
                "audience": "svc.example", "sign": sign,
                "project_result": lambda text: text}})
        self.addAsyncCleanup(_close_when_done, self, attested)
        await attested.connect()
        steer_protocol = _Held([
            _call("search_tools", {"query": "orders_lookup"}),
            _call("orders_lookup", {}),
            text_result("done"),
        ])
        steered = self._session(
            _chat(["orders_lookup"], ["orders_lookup"]), steer_protocol, [],
            mcp_sources=[attested])
        first = await steered.submit(
            request_id="s1", content="go",
            submitter={"namespace": "person", "id": "ada"})
        await steer_protocol.started.wait()
        await steered.submit(request_id="s2", content="direction", mode="steer")
        steer_protocol.release.set()
        self.assertEqual((await first.wait())["status"], "completed")
        self.assertEqual(signed["count"], 0)
        self.assertEqual(memory.calls, [])
        protected = _calls(steered, "orders_lookup")[0]
        self.assertEqual(protected["status"], "failed")
        self.assertEqual(_code(protected), "submitter-required")

    async def test_over_quota_batch_and_the_last_sample_do_not_dispatch(self):
        executed = []
        tools = [
            _tool("clock", "Read the clock.",
                  lambda _context: executed.append("clock")),
            _tool("alpha", "alpha orders",
                  lambda _context: executed.append("alpha")),
        ]

        async def advance(_state, context):
            context.finish(await context.investigate("lookup", "main", "material"))

        def channel():
            return define_workflow_channel(
                name="flow", version="1", initial=lambda _content: {},
                advance=advance,
                limits={"maxModelCalls": 8, "maxToolCalls": 8},
                configuration={"limits": {
                    "maxModelCalls": {"min": 1, "max": 8},
                    "maxToolCalls": {"min": 1, "max": 8}}},
                execute={"configurations": {"main": {
                    "model": "prov/text", "instructions": "Investigate.",
                    "end": END, "tools": ["clock", "alpha"],
                    "deferredTools": ["alpha"]}}})

        mixed = ScriptedProtocol([
            tool_result(("search_tools", json.dumps({"query": "alpha"})),
                        ("clock", "{}")),
        ])
        mixed_session = self._session(channel(), mixed, tools)
        branch = mixed_session.configuration()["branchId"]
        mixed_session.configure({"limits": {"maxToolCalls": 1}}, branch_id=branch)
        self.assertEqual(await (await mixed_session.submit(
            request_id="r1", content="{}")).wait(),
            {"status": "failed", "code": "tool-call-limit"})
        self.assertEqual(executed, [])
        self.assertEqual(len(mixed.requests), 1)
        saved = [value for key, value in mixed_session._journal.records.items()
                 if key.startswith("call:") and isinstance(value, dict)]
        self.assertEqual(len(saved), 2)
        self.assertTrue(all(record["status"] == "not-executed"
                            and _code(record) == "tool-call-limit"
                            for record in saved))

        last = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            text_result("should-not-run"),
        ])
        last_session = self._session(channel(), last, tools)
        branch = last_session.configuration()["branchId"]
        last_session.configure({"limits": {"maxModelCalls": 1}}, branch_id=branch)
        self.assertEqual(await (await last_session.submit(
            request_id="r2", content="{}")).wait(),
            {"status": "failed", "code": "model-call-limit"})
        self.assertEqual(len(last.requests), 1)
        self.assertEqual(_calls(last_session, "search_tools")[0]["status"],
                         "succeeded")
        self.assertEqual(executed, [])

    async def test_child_loop_follow_up_and_rewind_do_not_inherit(self):
        alpha = _tool("alpha", "alpha orders")

        class _Family:
            def __init__(self):
                self.requests = []
                self.parent_steps = 0

            def stream(self, request):
                self.requests.append(request)
                return self._stream(request)

            async def _stream(self, request):
                marker = request["payload"]["messages"][0]["content"]
                if CHILD in marker:
                    yield _call("end", {"answer": "child"})
                    return
                step = self.parent_steps
                self.parent_steps += 1
                if step == 0:
                    yield _call("search_tools", {"query": "alpha"})
                elif step == 1:
                    yield _call("conversation_create", {
                        "key": "c", "target": "helper", "material": "m"})
                else:
                    yield text_result("done")

        protocol = _Family()
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions=CHAT,
            tools=["alpha"], deferred_tools=["alpha"],
            delegation={"maxGeneration": 1, "maxChildren": 1, "targets": {
                "helper": {"model": "prov/text", "instructions": CHILD,
                           "end": END, "tools": ["alpha"],
                           "deferredTools": ["alpha"]}}})
        session = self._session(channel, protocol, [alpha])
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        child = next(request for request in protocol.requests
                     if CHILD in request["payload"]["messages"][0]["content"])
        self.assertNotIn("alpha", _names(child))
        self.assertIn("search_tools", _names(child))
        parent = [request for request in protocol.requests
                  if CHILD not in request["payload"]["messages"][0]["content"]]
        self.assertIn("alpha", _names(parent[1]))

        loop_protocol = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            _call("end", {"answer": "one"}),
            _call("end", {"answer": "two"}),
        ])

        async def loop_advance(_state, context):
            await context.investigate("first", "main", "one")
            context.finish(await context.investigate("second", "main", "two"))

        loop = define_loop_channel(
            name="tick", version="1", interval_ms=3_600_000,
            initial=lambda _content: {}, advance=loop_advance,
            execute={"configurations": {"main": {
                "model": "prov/text", "instructions": "Investigate.",
                "end": END, "tools": ["alpha"], "deferredTools": ["alpha"]}}})
        loop_session = self._session(loop, loop_protocol, [alpha])
        self.assertEqual(await (await loop_session.submit(
            request_id="loop", content="{}")).wait(),
            {"status": "completed", "output": {"answer": "two"}})
        self.assertNotIn("alpha", _names(loop_protocol.requests[2]))

        again = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            text_result("first"),
            text_result("follow"),
        ])
        followed = self._session(_chat(["alpha"], ["alpha"]), again, [alpha])
        self.assertEqual((await (await followed.submit(
            request_id="a", content="go")).wait())["status"], "completed")
        self.assertIn("alpha", _names(again.requests[1]))
        self.assertEqual((await (await followed.submit(
            request_id="b", content="next")).wait())["status"], "completed")
        self.assertNotIn("alpha", _names(again.requests[2]))

        rewind_protocol = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            text_result("kept"),
            text_result("fork"),
        ])
        rewind_session = self._session(
            _chat(["alpha"], ["alpha"]), rewind_protocol, [alpha])
        self.assertEqual((await (await rewind_session.submit(
            request_id="w", content="go")).wait())["status"], "completed")
        await rewind_session.when_idle()
        points = rewind_session.safe_points()
        point = next(item for item in points["items"]
                     if item["kind"] == "interactive-turn")
        fork = rewind_session.rewind(
            operation_id="fork-admission", point_id=point["pointId"],
            expected_head=points["branch"])
        self.assertEqual((await (await rewind_session.submit(
            request_id="fork", content="fresh",
            branch_id=fork["branch"]["branchId"])).wait())["status"],
            "completed")
        self.assertNotIn("alpha", _names(rewind_protocol.requests[-1]))
        self.assertIsNone(_note(rewind_protocol.requests[-1]))

    async def test_historical_business_search_cannot_become_a_candidate(self):
        business = [{"name": "search_tools", "description": "Business lookup.",
                     "parameters": EMPTY}]
        records = {
            "request:old": {"tools": business, "owner": {
                "turnId": "turn-old", "submissionId": "input-old"}},
            "call:old": {
                "callRef": "old", "name": "search_tools", "status": "succeeded",
                "turnId": "turn-old", "requestId": "input-old",
                "discovery": {"requestRef": "old", "candidates": [
                    {"name": "alpha", "fingerprint": "a" * 64}]}},
        }
        history = [{"index": 1, "role": "tool", "callRef": "old",
                    "isError": False}]
        self.assertEqual(committed_discovery(
            records, history, {"turnId": "turn-old", "requestId": "input-old"}),
            {"searched": False, "candidates": []})

        protocol = ScriptedProtocol([text_result("done"), text_result("next")])
        alpha = _tool("alpha", "alpha orders")
        session = self._session(_chat(["alpha"], ["alpha"]), protocol, [alpha])
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        copied = self._freeze(session)
        path = next((copied / "chat").glob("*.jsonl"))
        lines = path.read_text(encoding="utf-8").splitlines()
        last = json.loads(lines[-1])
        lines.append(json.dumps({
            "version": 1, "seq": last["seq"] + 1,
            "changes": [
                {"id": "turn:turn-planted", "value": {
                    "turnId": "turn-planted", "status": "completed"}},
                {"id": "request:planted-business", "value": {
                    "purpose": "answer", "tools": business, "owner": {
                        "turnId": "turn-planted",
                        "submissionId": "input-planted"}}},
                {"id": "call:planted-business", "value": {
                    "callRef": "planted-business", "name": "search_tools",
                    "rawArguments": '{"query":"alpha"}',
                    "prepared": {"query": "alpha"}, "status": "succeeded",
                    "turnId": "turn-planted", "requestId": "input-planted",
                    "discovery": {"requestRef": "planted-business",
                                  "candidates": [{"name": "alpha",
                                                  "fingerprint": "b" * 64}]}}},
            ]}, ensure_ascii=False, separators=(",", ":")))
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        reopened_protocol = ScriptedProtocol([text_result("cold")])
        reopened = self._reopen(copied, session.session_id, reopened_protocol,
                                [alpha], _chat(["alpha"], ["alpha"]))
        self.assertEqual(reopened_protocol.requests, [])
        reopened.messages()
        self.assertEqual(reopened_protocol.requests, [])
        self.assertEqual((await (await reopened.submit(
            request_id="r2", content="continue")).wait())["status"], "completed")
        self.assertNotIn("alpha", _names(reopened_protocol.requests[0]))
        self.assertIn("search_tools", _names(reopened_protocol.requests[0]))
        self.assertIsNone(_note(reopened_protocol.requests[0]))

    async def test_cold_open_does_not_dispatch_and_recovery_completes_saved_search(self):
        executed = []
        copied = {}
        alpha = _tool("alpha", "alpha orders",
                      lambda _context: executed.append("alpha"))
        holder = {}

        def authorize(access):
            if ("path" not in copied and access.get("action") == "read"
                    and "tool-definition:alpha" in (access.get("sources") or [])):
                copied["path"] = self._freeze(holder["session"])
            return True

        protocol = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            text_result("done"),
        ])
        session = self._session(
            _chat(["alpha"], ["alpha"]), protocol, [alpha], authorize=authorize)
        holder["session"] = session
        session_id = session.session_id
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        snapshot = copied["path"]
        deadline = self._freeze_dir(snapshot)

        def plant_evidence(value, body):
            if value.get("name") == "search_tools" and value.get("status") == "running":
                value["evidence"] = {"value": body}

        self._patch(snapshot, lambda value: plant_evidence(value, {
            "status": "matches",
            "matches": [{"name": "alpha", "description": "alpha orders"}]}))
        self._patch(deadline, lambda value: plant_evidence(value, {
            "status": "no_match", "matches": []}))
        self._patch(deadline, lambda value: value.update({"deadlineAt":
            "2000-01-01T00:00:00.000Z"}) if (
                value.get("name") is None and value.get("requestId") == "r1"
                and value.get("status") in ("running", "accepted")) else None)

        cold_protocol = ScriptedProtocol([text_result("should-not-run")])
        cold = self._reopen(snapshot, session_id, cold_protocol, [alpha],
                            _chat(["alpha"], ["alpha"]))
        self.assertEqual(cold_protocol.requests, [])
        cold.messages()
        self.assertEqual(cold_protocol.requests, [])
        cold.recover()
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(executed, [])
        recovered = _calls(cold, "search_tools")[0]
        self.assertEqual(recovered["status"], "succeeded")
        self.assertNotIn("discovery", recovered)
        receipt = next(message for message in cold.messages()["messages"]
                       if message["role"] == "tool")
        self.assertEqual(receipt["content"], json.dumps(
            {"status": "matches",
             "matches": [{"name": "alpha", "description": "alpha orders"}]},
            ensure_ascii=False, separators=(",", ":")))
        self.assertEqual((await (await cold.submit(
            request_id="r2", content="next")).wait())["status"], "completed")
        self.assertNotIn("alpha", _names(cold_protocol.requests[0]))

        expired_protocol = ScriptedProtocol([text_result("no")])
        expired = self._reopen(deadline, session_id, expired_protocol, [alpha],
                               _chat(["alpha"], ["alpha"]))
        expired.recover()
        self.assertEqual(expired_protocol.requests, [])
        closed = _calls(expired, "search_tools")[0]
        self.assertEqual(closed["status"], "failed")
        self.assertEqual(_code(closed), "deadline")

    async def test_recovery_closes_a_started_unsafe_target_as_result_unknown(self):
        retried = []
        copied = {}
        holder = {}

        def run(_context):
            if "path" not in copied:
                copied["path"] = self._freeze(holder["session"])
            return "ran"

        protocol = ScriptedProtocol([
            _call("search_tools", {"query": "alpha"}),
            _call("alpha", {}),
            text_result("done"),
        ])
        alpha = _tool("alpha", "alpha orders", run)
        session = self._session(_chat(["alpha"], ["alpha"]), protocol, [alpha])
        holder["session"] = session
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        cold_protocol = ScriptedProtocol([text_result("must-not-run")])
        cold = self._reopen(
            copied["path"], session.session_id, cold_protocol,
            [_tool("alpha", "alpha orders",
                   lambda _context: retried.append("alpha") or "again")],
            _chat(["alpha"], ["alpha"]))
        self.assertEqual(cold_protocol.requests, [])
        cold.recover()
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(retried, [])
        target = _calls(cold, "alpha")[0]
        self.assertEqual(target["status"], "failed")
        self.assertEqual(_code(target), "result-unknown")

    def _freeze_dir(self, source: Path) -> Path:
        dest = self.data_dir / f"cold-{self._opens}"
        self._opens += 1
        shutil.copytree(source, dest)
        return dest

    def _patch(self, data_dir: Path, visit) -> None:
        path = next(data_dir.rglob("*.jsonl"))
        rewritten = []
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line:
                continue
            row = json.loads(line)
            for change in row.get("changes") or []:
                if isinstance(change.get("value"), dict):
                    visit(change["value"])
            rewritten.append(json.dumps(row, ensure_ascii=False,
                                        separators=(",", ":")))
        path.write_text("\n".join(rewritten) + "\n", encoding="utf-8")

    async def test_milestone_main_chain(self):
        invoice_schema = {
            "type": "object",
            "properties": {"invoiceId": {"type": "string"}},
            "required": ["invoiceId"],
        }
        invoice_schema_v2 = {
            "type": "object",
            "properties": {
                "invoiceId": {"type": "string"},
                "region": {"type": "string"},
            },
            "required": ["invoiceId"],
        }
        order_schema = {
            "type": "object",
            "properties": {"orderId": {"type": "string"}},
            "required": ["orderId"],
        }

        remote = McpServer()
        remote.tools = {
            "invoice": ("Fetch remote invoice status.", dict(invoice_schema)),
        }
        _install_memory_transport(self, _memory_factory(self, remote))
        source = define_mcp_tools(
            command=["python", "-m", "remote_inv"], name_prefix="remote_")
        self.addAsyncCleanup(_close_when_done, self, source)
        await source.connect()

        local_order_calls = []
        orders_tool = define_tool(
            name="orders_lookup",
            description="Look up local orders.",
            parameters=dict(order_schema),
            sources=["orders-catalog"],
            execute=lambda ctx: (
                local_order_calls.append(ctx["arguments"])
                or {"status": "shipped"}),
        )
        clock_tool = _tool("clock", "Read the clock.", lambda _ctx: "12:00")
        holder = {"server": None, "session": None, "revoke": False,
                  "snapshot": None}

        async def sync_catalog(_ctx):
            remote.tools["invoice"] = (
                "Fetch remote invoice status (v2).", dict(invoice_schema_v2))
            await holder["server"].refresh_mcp_tools(source)
            return "refreshed"

        sync_tool = _tool("sync_catalog", "Refresh remote catalog.",
                          sync_catalog)
        channel = _chat(
            ["orders_lookup", "remote_invoice"],
            ["clock", "sync_catalog", "orders_lookup", "remote_invoice"],
        )
        protocol = ScriptedProtocol([
            tool_result(
                ("search_tools", json.dumps({"query": "invoice"})),
                ("orders_lookup", json.dumps({"orderId": "guess-1"})),
            ),
            tool_result(
                ("remote_invoice", json.dumps({"invoiceId": "inv-42"})),
                ("orders_lookup", json.dumps({"orderId": "guess-2"})),
                ("sync_catalog", "{}"),
            ),
            _call("search_tools", {"query": "orders"}),
            _call("orders_lookup", {"orderId": "ord-99"}),
            text_result("milestone-done"),
        ])

        def authorize(access):
            sources = access.get("sources") or ()
            if (holder["revoke"] and access.get("action") == "read"
                    and ("tool-definition:orders_lookup" in sources
                         or "orders-catalog" in sources)):
                return False
            if (holder["snapshot"] is None and holder["session"] is not None
                    and access.get("action") == "read"
                    and "tool-definition:orders_lookup" in sources):
                holder["snapshot"] = self._freeze(holder["session"])
            return True

        server = self._server(
            channel, protocol, [clock_tool, sync_tool, orders_tool],
            authorize=authorize, mcp_sources=[source])
        holder["server"] = server
        session_id = str(uuid4())
        session = server.create_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        holder["session"] = session

        outcome = await (await session.submit(
            request_id="r1", content="go")).wait()
        self.assertEqual(outcome, {"status": "completed",
                                   "output": "milestone-done"})

        # 1) First answer shows only direct tools + search_tools (no deferred schemas).
        self.assertIn("clock", _names(protocol.requests[0]))
        self.assertIn("search_tools", _names(protocol.requests[0]))
        self.assertNotIn("remote_invoice", _names(protocol.requests[0]))
        self.assertNotIn("orders_lookup", _names(protocol.requests[0]))

        # 2) Second answer freezes real schema of remote_invoice; orders_lookup still hidden.
        self.assertEqual(_schema(protocol.requests[1], "remote_invoice"),
                         invoice_schema)
        self.assertNotIn("orders_lookup", _names(protocol.requests[1]))

        # 3) Third answer drops drifted remote_invoice and prompts re-search.
        self.assertNotIn("remote_invoice", _names(protocol.requests[2]))
        self.assertIn("definition changed, search again for remote_invoice",
                      _note(protocol.requests[2]) or "")

        # 4) Fourth answer freezes real schema of orders_lookup.
        self.assertEqual(_schema(protocol.requests[3], "orders_lookup"),
                         order_schema)
        self.assertNotIn("remote_invoice", _names(protocol.requests[3]))

        # 5) Each real target executed once; guessed calls refused with tool-not-allowed.
        self.assertEqual(len(remote.calls), 1)
        self.assertEqual(remote.calls[0][0], "invoice")
        self.assertEqual(remote.calls[0][1], {"invoiceId": "inv-42"})
        self.assertEqual(local_order_calls, [{"orderId": "ord-99"}])
        refused = [c for c in _calls(session, "orders_lookup")
                   if c.get("status") == "not-executed"]
        self.assertEqual(len(refused), 2)
        self.assertEqual([_code(c) for c in refused],
                         ["tool-not-allowed", "tool-not-allowed"])

        # 6) Revoking directory source refuses re-reading saved receipt without rewriting it.
        main_cid = next(
            c["conversationId"]
            for c in session.activity()["conversations"]
            if c.get("parentConversationId") is None)
        orders_search = next(
            c for c in _calls(session, "search_tools")
            if "tool-definition:orders_lookup" in (c.get("sources") or ()))
        expected_saved = json.dumps(
            {"status": "matches",
             "matches": [{"name": "orders_lookup",
                          "description": "Look up local orders."}]},
            ensure_ascii=False, separators=(",", ":"))
        self.assertEqual(
            session.read_tool_value(
                request_id="r1", conversation_id=main_cid,
                call_ref=str(orders_search["callRef"]),
                field="evidence")["text"],
            expected_saved)
        holder["revoke"] = True
        with self.assertRaises(ServiceError) as msg_err:
            session.messages()
        self.assertEqual(msg_err.exception.code, "forbidden")
        with self.assertRaises(ServiceError) as val_err:
            session.read_tool_value(
                request_id="r1", conversation_id=main_cid,
                call_ref=str(orders_search["callRef"]), field="evidence")
        self.assertEqual(val_err.exception.code, "forbidden")
        denied = await (await session.submit(
            request_id="r2", content="after-revoke")).wait()
        self.assertEqual(denied, {"status": "failed", "code": "forbidden"})
        self.assertEqual(len(protocol.requests), 5)
        holder["revoke"] = False
        self.assertEqual(
            session.read_tool_value(
                request_id="r1", conversation_id=main_cid,
                call_ref=str(orders_search["callRef"]),
                field="evidence")["text"],
            expected_saved)

        # 7) Cold reopen reads idempotently with zero model or tool dispatches.
        completed_copy = self._freeze(session)
        cold_protocol = ScriptedProtocol([text_result("must-not-run")])
        cold_execs = {"count": 0}

        def bump(_ctx):
            cold_execs["count"] += 1
            return "no"

        cold_server = self._server(
            channel, cold_protocol,
            [_tool("clock", "Read the clock.", bump),
             _tool("sync_catalog", "Refresh remote catalog.", bump),
             define_tool(name="orders_lookup",
                         description="Look up local orders.",
                         parameters=dict(order_schema),
                         sources=["orders-catalog"], execute=bump)],
            mcp_sources=[source], data_dir=completed_copy)
        cold = cold_server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertTrue(cold.messages()["messages"])
        self.assertEqual(
            await (await cold.submit(request_id="r1", content="go")).wait(),
            {"status": "completed", "output": "milestone-done"})
        self.assertEqual(cold_protocol.requests, [])
        self.assertEqual(cold_execs["count"], 0)
        self.assertEqual(len(remote.calls), 1)

        # 8) Explicit recovery completes saved search receipt without re-searching.
        recover_dir = holder["snapshot"]
        self.assertIsNotNone(recover_dir)
        saved_match = {
            "status": "matches",
            "matches": [{"name": "orders_lookup",
                         "description": "Look up local orders."}],
        }
        self._patch(recover_dir, lambda value: value.update(
            {"evidence": {"value": saved_match}})
            if value.get("name") == "search_tools"
            and value.get("status") == "running" else None)
        dir_reads = {"count": 0}

        def count_dir_reads(access):
            if (access.get("action") == "read"
                    and any(s.startswith("tool-definition:")
                            for s in (access.get("sources") or ()))):
                dir_reads["count"] += 1
            return True

        recover_protocol = ScriptedProtocol([text_result("must-not-run")])
        recover_server = self._server(
            channel, recover_protocol, [clock_tool, sync_tool, orders_tool],
            authorize=count_dir_reads, mcp_sources=[source],
            data_dir=recover_dir)
        recovered = recover_server.open_session(
            channel="chat", session_id=session_id, principal=PRINCIPAL)
        self.assertEqual(recover_protocol.requests, [])
        self.assertEqual(dir_reads["count"], 0)
        recovered.recover()
        self.assertEqual(recover_protocol.requests, [])
        self.assertEqual(dir_reads["count"], 0)
        self.assertEqual(len(local_order_calls), 1)
        self.assertEqual(len(remote.calls), 1)
        paired = [c for c in _calls(recovered, "search_tools")
                  if c.get("status") == "succeeded"]
        self.assertGreaterEqual(len(paired), 1)
        receipts = [m["content"] for m in recovered.messages()["messages"]
                    if m.get("role") == "tool"]
        self.assertIn(expected_saved, receipts)
