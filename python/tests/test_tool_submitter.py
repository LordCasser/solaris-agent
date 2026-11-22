"""Ordinary tool dispatch reads the submitter frozen with the main request.

The identity is copied into the execute authorization and the native tool
context only. Provider payloads, public reads, model arguments, children
and investigations do not receive it.
"""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool, define_workflow_channel)
from solaris_agent.core.execution import round as model_round
from solaris_agent.core.tool import dispatch

from .fakes import PRINCIPAL, PROVIDER, make_interactive_server
from .test_compaction_trigger import (QUESTION, REPLY, SUMMARY, ScriptedProtocol)
from .test_compaction_trigger import PROVIDER as COMPACT_PROVIDER
from .test_delegation import (CHILD_MARKER, END_SCHEMA, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, observe_child)
from .test_tool_context import ScriptProtocol, text_result, tool_result

ALICE = {"namespace": "org", "id": "submitter-alice#group-chat"}
BLAKE = {"namespace": "org", "id": "submitter-blake#group-chat"}
_ECHO = {"type": "object", "properties": {"word": {"type": "string"}},
         "required": ["word"]}
_FETCH = {"type": "object", "properties": {"q": {"type": "string"}},
          "required": ["q"]}


def _contains(value, needle) -> bool:
    return needle in json.dumps(value)


class GateProtocol:
    """Hold the first stream so a later input can arrive after the freeze."""

    def __init__(self, results):
        self.results = list(results)
        self.requests = []
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self._held = False

    def stream(self, request):
        self.requests.append(request)
        return self._stream()

    async def _stream(self):
        if not self._held:
            self._held = True
            self.started.set()
            await self.release.wait()
        yield dict(self.results.pop(0))


class ToolSubmitterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-tool-submitter-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.contexts = []
        self.accesses = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def authorize(self, access):
        self.accesses.append(dict(access))
        return True

    def _echo(self):
        def run(context):
            self.contexts.append(context)
            return {"echo": context["arguments"]["word"]}
        return define_tool(name="echo", description="Echo one word.",
                           parameters=_ECHO, execute=run)

    def _requests(self, session):
        return {key[len("request:"):]: value
                for key, value in session._journal.records.items()
                if key.startswith("request:")}

    def _executes(self, name=None):
        found = [access for access in self.accesses
                 if access.get("action") == "execute" and "tool" in access]
        if name is None:
            return found
        return [access for access in found if access["tool"]["name"] == name]

    def _assert_snapshot(self, context, access, stored):
        self.assertEqual(context["submitter"], ALICE)
        self.assertEqual(access["submitter"], ALICE)
        self.assertIsNot(context["submitter"], access["submitter"])
        self.assertIsNot(context["submitter"], stored)
        self.assertIsNot(access["submitter"], stored)
        context["submitter"]["id"] = "mutated"
        self.assertEqual(stored["id"], ALICE["id"])
        self.assertEqual(access["submitter"]["id"], ALICE["id"])

    async def test_ordinary_execute_copies_the_frozen_input(self):
        protocol = GateProtocol([
            tool_result(("echo", '{"word": "hi"}')), text_result("done"),
            text_result("later")])
        protocol.results[0]["submitterInputId"] = "forged"
        self.server = make_interactive_server(
            self.data_dir, protocol, authorize=self.authorize, tools=["echo"],
            registered=[self._echo()])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(
            request_id="a", content="go", submitter=dict(ALICE))
        await protocol.started.wait()
        queued = await session.submit(
            request_id="b", content="later", submitter=dict(BLAKE))
        self.assertEqual(queued.request_id, "b")
        queued_input = session._journal.records["input:b"]
        self.assertEqual(queued_input["status"], "queued")
        self.assertNotIn("turnId", queued_input)
        self.assertEqual(queued_input["submitter"], BLAKE)
        protocol.release.set()
        view = await submission.wait()
        self.assertEqual(view, {"status": "completed", "output": "done"})
        later = await queued.wait()
        self.assertEqual(later, {"status": "completed", "output": "later"})

        stored = session._journal.records["input:a"]["submitter"]
        context = self.contexts[0]
        self.assertEqual(context["arguments"], {"word": "hi"})
        self.assertNotIn("submitter", context["arguments"])
        [access] = self._executes("echo")
        self._assert_snapshot(context, access, stored)
        for item in self.accesses:
            if item.get("action") == "submit":
                continue
            if (item.get("action") == "execute"
                    and item.get("tool", {}).get("name") == "echo"):
                self.assertIn("submitter", item)
            else:
                self.assertNotIn("submitter", item)

        answers = [value for value in self._requests(session).values()
                   if value.get("purpose") == "answer"]
        owned = {}
        for value in answers:
            owner = (value.get("owner") or {}).get("submissionId")
            owned.setdefault(owner, set()).add(value.get("submitterInputId"))
        self.assertEqual(owned, {"a": {"a"}, "b": {"b"}})
        self.assertTrue(all("submitter" not in value for value in answers))
        self.assertFalse(hasattr(session, "_submitter_request"))

        for request in protocol.requests:
            blob = json.dumps(request)
            self.assertNotIn("submitterInputId", blob)
            self.assertNotIn(ALICE["id"], blob)
            self.assertNotIn(BLAKE["id"], blob)
        for request_id in ("a", "b"):
            self.assertFalse(_contains(session.find_input(request_id), ALICE["id"]))
            self.assertFalse(_contains(session.find_input(request_id), BLAKE["id"]))
        for ref in self._requests(session):
            self.assertFalse(_contains(session.context(ref), "submitter"))
            self.assertFalse(_contains(session.response(ref), ALICE["id"]))
            self.assertFalse(_contains(session.response(ref), BLAKE["id"]))
        named = [key for key, value in session._journal.records.items()
                 if _contains(value, ALICE["id"])]
        self.assertEqual(named, ["input:a"])

    async def test_claimed_steer_drops_the_later_round(self):
        protocol = GateProtocol([
            tool_result(("echo", '{"word": "one"}')),
            tool_result(("echo", '{"word": "two"}')),
            text_result("done")])
        self.server = make_interactive_server(
            self.data_dir, protocol, authorize=self.authorize, tools=["echo"],
            registered=[self._echo()])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        submission = await session.submit(
            request_id="a", content="go", submitter=dict(ALICE))
        await protocol.started.wait()
        await session.submit(request_id="s", content="focus", mode="steer")
        protocol.release.set()
        view = await submission.wait()
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual([item["arguments"]["word"] for item in self.contexts],
                         ["one", "two"])
        self.assertIn("submitter", self.contexts[0])
        self.assertNotIn("submitter", self.contexts[1])
        self.assertEqual([access.get("submitter") for access in self._executes()],
                         [ALICE, None])
        by_word = {}
        for value in self._requests(session).values():
            if value.get("purpose") != "answer":
                continue
            text = value["messages"][-1]["content"]
            by_word[text] = "submitterInputId" in value
        self.assertEqual(by_word["go"], True)
        self.assertIn(False, by_word.values())

    async def test_parallel_execute_uses_the_same_request(self):
        protocol = ScriptProtocol([
            tool_result(("echo", '{"word": "one"}'), ("echo", '{"word": "two"}')),
            text_result("done")])
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["echo"], limits={"maxConcurrentTools": 2})
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[self._echo()])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        view = await (await session.submit(
            request_id="a", content="go", submitter=dict(ALICE))).wait()
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(len(self.contexts), 2)
        self.assertIsNot(self.contexts[0]["submitter"],
                         self.contexts[1]["submitter"])
        executes = self._executes("echo")
        self.assertEqual(len(executes), 2)
        for context, access in zip(self.contexts, executes):
            self.assertEqual(context["submitter"], ALICE)
            self.assertEqual(access["submitter"], ALICE)
            self.assertIsNot(context["submitter"], access["submitter"])

    async def test_child_and_investigation_omit_the_snapshot(self):
        protocol = RouterProtocol({
            PARENT_MARKER: Lane([
                create_call("kid"), observe_child(), text_result("done")]),
            CHILD_MARKER: Lane([
                tool_result(("echo", '{"word": "hi"}')),
                tool_result(("end", '{"answer": "found"}'))]),
        })
        delegation = {"maxGeneration": 2, "maxChildren": 4, "targets": {
            "probe": {"model": "prov/text", "instructions": CHILD_MARKER,
                      "tools": ["echo"], "end": END_SCHEMA}}}
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", tools=["echo"],
            instructions=PARENT_MARKER, delegation=delegation)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[self._echo()])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        view = await (await session.submit(
            request_id="a", content="go", submitter=dict(ALICE))).wait()
        self.assertEqual(view, {"status": "completed", "output": "done"})
        self.assertEqual(len(self.contexts), 1)
        self.assertNotIn("submitter", self.contexts[0])
        echo = self._executes("echo")
        self.assertTrue(echo)
        self.assertTrue(all("submitter" not in access for access in echo))
        for value in self._requests(session).values():
            owner = value.get("owner") or {}
            if (owner.get("conversationKey") == "conversation:main"
                    and value.get("purpose") == "answer"):
                self.assertEqual(value.get("submitterInputId"), "a")
            else:
                self.assertNotIn("submitterInputId", value)
        for access in self.accesses:
            if access.get("action") == "submit":
                continue
            self.assertNotIn("submitter", access)

        self.contexts.clear()
        self.accesses.clear()
        await self.server.close()
        self.server = None

        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "find"))

        def fetch(context):
            self.contexts.append(context)
            return {"data": context["arguments"]["q"]}

        workflow = define_workflow_channel(
            name="flow", version="1", initial=lambda content: json.loads(content),
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": "Probe.",
                          "tools": ["fetch"], "end": END_SCHEMA}}})
        protocol = ScriptProtocol([
            tool_result(("fetch", '{"q": "x"}')),
            tool_result(("end", '{"answer": "found"}'))])
        self.server = create_agent_server(
            data_dir=self.data_dir / "flow", channels=[workflow],
            providers=[PROVIDER], authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[define_tool(
                name="fetch", description="Fetch.", parameters=_FETCH,
                execute=fetch)])
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        view = await (await session.submit(request_id="w", content="{}")).wait()
        self.assertEqual(view["status"], "completed")
        self.assertNotIn("submitter", self.contexts[0])
        self.assertTrue(all("submitterInputId" not in value
                            for value in self._requests(session).values()))
        self.assertTrue(all("submitter" not in access for access in self.accesses))

    async def test_compaction_replacement_keeps_the_input_id(self):
        protocol = ScriptedProtocol([
            REPLY, SUMMARY, tool_result(("echo", '{"word": "z"}')), "done"])
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text", instructions="Chat.",
            tools=["echo"])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel],
            providers=[COMPACT_PROVIDER], authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[self._echo()])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        first = await (await session.submit(request_id="r1", content="q1")).wait()
        self.assertEqual(first, {"status": "completed", "output": REPLY})
        second = await (await session.submit(
            request_id="r2", content=QUESTION, submitter=dict(ALICE))).wait()
        self.assertEqual(second, {"status": "completed", "output": "done"})
        span = next(value for key, value in session._journal.records.items()
                    if key.startswith("compaction:") and "replacement" in value)
        source = session._journal.records["request:" + span["source"]]
        summary = session._journal.records["request:" + span["summary"]]
        replacement = session._journal.records["request:" + span["replacement"]]
        self.assertEqual(source.get("submitterInputId"), "r2")
        self.assertEqual(replacement.get("submitterInputId"), "r2")
        self.assertNotIn("submitterInputId", summary)
        self.assertEqual(self.contexts[0]["submitter"], ALICE)
        for request in protocol.requests:
            self.assertNotIn("submitterInputId", json.dumps(request))
            self.assertNotIn(ALICE["id"], json.dumps(request))
            self.assertNotIn(BLAKE["id"], json.dumps(request))

    async def test_handler_receives_the_request_only_when_the_input_is_bound(self):
        seen = {}

        async def main(result, *, request=None):
            del result
            seen["request"] = request
            return "main"

        async def plain(result):
            seen["plain"] = result
            return "plain"

        request = {"submitterInputId": "a"}
        self.assertEqual(await model_round._deliver(main, {"n": 1}, request),
                         "main")
        self.assertIs(seen["request"], request)
        self.assertEqual(await model_round._deliver(main, {"n": 2}, {}), "main")
        self.assertIsNone(seen["request"])
        self.assertEqual(await model_round._deliver(plain, {"n": 3}, {}),
                         "plain")
        self.assertEqual(seen["plain"], {"n": 3})

    def test_missing_submitter_does_not_scan_the_turn(self):
        class Frozen(dict):
            def items(self):
                raise AssertionError("scanned")

        record = {"requestId": "a", "turnId": "t"}
        request = {"origin": "interactive-turn", "purpose": "answer",
                   "owner": {"submissionId": "a", "turnId": "t",
                             "conversationKey": "conversation:main"}}
        records = Frozen({"input:a": {"requestId": "a", "turnId": "t",
                                      "status": "accepted"}})
        self.assertIsNone(model_round._submitter_input_id(
            records, record, request))
        records = {"input:a": {"requestId": "a", "turnId": "t",
                               "status": "accepted", "submitter": dict(ALICE)},
                   "input:q": {"requestId": "q", "turnId": "t",
                               "status": "queued"}}
        self.assertEqual(model_round._submitter_input_id(
            records, record, request), "a")
        records["input:s"] = {"requestId": "s", "turnId": "t",
                              "status": "accepted"}
        self.assertIsNone(model_round._submitter_input_id(
            records, record, request))

    def test_read_authorization_ignores_a_submitter(self):
        seen = []

        def authorize(access):
            seen.append(access)
            return True

        carrier = SimpleNamespace(
            channel=SimpleNamespace(name="chat"), session_id="s",
            principal=PRINCIPAL, authorize=authorize)
        given = dict(ALICE)
        prepared = {"word": "hi"}
        tool = {"name": "echo", "arguments": prepared}
        dispatch.authorize(carrier, "read", tool, [], submitter=given)
        dispatch.authorize(carrier, "execute", tool, [])
        dispatch.authorize(carrier, "execute", tool, [], submitter=given)
        self.assertNotIn("submitter", seen[0])
        self.assertIs(seen[0]["tool"], tool)
        self.assertIs(seen[1]["tool"], tool)
        self.assertIsNot(seen[2]["tool"], tool)
        self.assertIsNot(seen[2]["tool"]["arguments"], prepared)
        seen[2]["tool"]["arguments"]["word"] = "mutated"
        self.assertEqual(prepared, {"word": "hi"})
        self.assertEqual(seen[2]["submitter"], ALICE)
        self.assertIsNot(seen[2]["submitter"], given)
