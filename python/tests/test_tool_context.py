"""Tool execution context facts: configuration, generation, and parent.

The three fields are read from the conversation record that actually owns
the call. They do not enter the authorization access.
"""

import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import (create_agent_server, define_interactive_channel,
                           define_tool, define_workflow_channel)

from .fakes import PRINCIPAL, PROVIDER, make_interactive_server
from .test_delegation import (CHILD_MARKER, END_SCHEMA, PARENT_MARKER, Lane,
                              RouterProtocol, create_call, observe_child)


def text_result(text):
    """One plain completion result event."""
    return {"type": "result", "text": text, "stop": "stop"}


def tool_result(*calls):
    """One tool-call result event; each call is a (name, raw-arguments) pair."""
    return {"type": "result", "text": "", "stop": "tools",
            "toolCalls": [{"id": f"call_{index}", "name": name,
                           "arguments": arguments}
                          for index, (name, arguments) in enumerate(calls)]}


class ScriptProtocol:
    """Protocol double yielding a scripted sequence of full result events."""

    def __init__(self, results):
        self.calls = 0
        self._results = list(results)

    def stream(self, _request):
        self.calls += 1
        return self._stream()

    async def _stream(self):
        yield dict(self._results.pop(0))


_ECHO_SCHEMA = {"type": "object", "properties": {"word": {"type": "string"}},
                "required": ["word"]}
_FETCH_SCHEMA = {"type": "object", "properties": {"q": {"type": "string"}},
                 "required": ["q"]}
_IDENTITY = ("callRef", "name", "sessionId", "conversationId", "turnId",
             "requestId")
_KEYS = {"callRef", "name", "arguments", "sessionId", "channel",
         "conversationId", "turnId", "requestId", "principal",
         "configurationKey", "generation", "parentConversationId"}
_ROOT_PROBE = "Root probe."
_CHILD_WORKER = "Child worker."


class ToolContextTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-tool-context-")
        self.data_dir = Path(self._temp.name)
        self.server = None
        self.contexts = []
        self.accesses = []

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def authorize(self, access):
        self.accesses.append(set(access))
        return True

    def _echo(self):
        def run(context):
            self.contexts.append(context)
            return {"echo": context["arguments"]["word"]}
        return define_tool(name="echo", description="Echo one word.",
                           parameters=_ECHO_SCHEMA, execute=run)

    def _fetch(self):
        def run(context):
            self.contexts.append(context)
            return {"data": context["arguments"]["q"]}
        return define_tool(name="fetch", description="Fetch material.",
                           parameters=_FETCH_SCHEMA, execute=run)

    def _assert_identity(self, context, session, conversation, name):
        call = next(value for value in session._journal.records.values()
                    if isinstance(value, dict)
                    and value.get("callRef") == context["callRef"]
                    and value.get("status") == "succeeded")
        self.assertEqual(set(context), _KEYS)
        self.assertEqual(context["name"], name)
        self.assertEqual(context["callRef"], call["callRef"])
        self.assertEqual(context["sessionId"], session.session_id)
        self.assertEqual(context["conversationId"],
                         conversation["conversationId"])
        self.assertEqual(context["turnId"], call["turnId"])
        self.assertEqual(context["requestId"], call["requestId"])
        for key in _IDENTITY:
            self.assertIn(key, context)

    def _assert_authorization_unchanged(self):
        self.assertTrue(self.accesses)
        extra = {"configurationKey", "generation", "parentConversationId"}
        self.assertTrue(all(extra.isdisjoint(access) for access in self.accesses))

    async def test_interactive_root_has_no_configuration_or_parent(self):
        protocol = ScriptProtocol([
            tool_result(("echo", '{"word": "hi"}')), text_result("done")])
        self.server = make_interactive_server(
            self.data_dir, protocol, authorize=self.authorize, tools=["echo"],
            registered=[self._echo()])
        session = self.server.create_session(
            channel="chat", session_id=str(uuid4()), principal=PRINCIPAL)
        view = await (await session.submit(request_id="r1", content="q")).wait()
        self.assertEqual(view, {"status": "completed", "output": "done"})
        context = self.contexts[0]
        conversation = session._journal.records["conversation:main"]
        self._assert_identity(context, session, conversation, "echo")
        self.assertEqual(context["arguments"], {"word": "hi"})
        self.assertEqual(context["channel"], "chat")
        self.assertEqual(context["generation"], 0)
        self.assertIsNone(context["parentConversationId"])
        self.assertIsNone(context["configurationKey"])
        self.assertIsNone(conversation.get("parent"))
        self.assertNotIn("configuration", conversation)
        self._assert_authorization_unchanged()

    async def test_workflow_investigation_reports_its_configuration(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "find"))

        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda content: json.loads(content),
            advance=advance, execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": _ROOT_PROBE,
                          "tools": ["fetch"], "end": END_SCHEMA}}})
        protocol = ScriptProtocol([
            tool_result(("fetch", '{"q": "x"}')),
            tool_result(("end", '{"answer": "found"}'))])
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[self._fetch()])
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        view = await (await session.submit(request_id="r1", content="{}")).wait()
        self.assertEqual(view["status"], "completed")
        context = self.contexts[0]
        conversation = session._journal.records["conversation:investigation:lookup"]
        self._assert_identity(context, session, conversation, "fetch")
        self.assertEqual(context["arguments"], {"q": "x"})
        self.assertEqual(context["channel"], "flow")
        self.assertEqual(conversation["configuration"], "probe")
        self.assertEqual(context["configurationKey"], "probe")
        self.assertEqual(context["generation"], 0)
        self.assertIsNone(context["parentConversationId"])
        self._assert_authorization_unchanged()

    async def test_workflow_child_reports_its_target_as_configuration_key(self):
        async def advance(_state, ctx):
            ctx.finish(await ctx.investigate("lookup", "probe", "find"))

        channel = define_workflow_channel(
            name="flow", version="1", initial=lambda _content: {},
            advance=advance,
            execute={"configurations": {
                "probe": {"model": "prov/text", "instructions": _ROOT_PROBE,
                          "end": END_SCHEMA}}},
            delegation={"maxGeneration": 2, "maxChildren": 4, "targets": {
                "worker": {"model": "prov/text", "instructions": _CHILD_WORKER,
                           "tools": ["fetch"], "end": END_SCHEMA}}})
        protocol = RouterProtocol({
            _ROOT_PROBE: Lane([
                create_call("kid", target="worker"), observe_child(),
                tool_result(("end", '{"answer": "done"}'))]),
            _CHILD_WORKER: Lane([
                tool_result(("fetch", '{"q": "x"}')),
                tool_result(("end", '{"answer": "ok"}'))]),
        })
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=self.authorize,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol, registered_tools=[self._fetch()])
        session = self.server.create_session(
            channel="flow", session_id=str(uuid4()), principal=PRINCIPAL)
        view = await (await session.submit(request_id="r1", content="{}")).wait()
        self.assertEqual(view["status"], "completed")
        parent = session._journal.records["conversation:investigation:lookup"]
        child = next(value for key, value in session._journal.records.items()
                     if key.startswith("conversation:child:"))
        context = self.contexts[0]
        self._assert_identity(context, session, child, "fetch")
        self.assertGreaterEqual(child["generation"], 1)
        self.assertEqual(context["generation"], child["generation"])
        self.assertEqual(context["parentConversationId"],
                         parent["conversationId"])
        self.assertEqual(context["parentConversationId"],
                         child["parent"]["conversationId"])
        self.assertEqual(context["configurationKey"], child["target"])
        self.assertEqual(context["configurationKey"], "worker")
        self.assertNotIn("configuration", child)
        self._assert_authorization_unchanged()

    async def test_delegated_child_reports_its_parent_and_generation(self):
        delegation = {"maxGeneration": 2, "maxChildren": 4, "targets": {
            "probe": {"model": "prov/text", "instructions": CHILD_MARKER,
                      "tools": ["echo"], "end": END_SCHEMA}}}
        protocol = RouterProtocol({
            PARENT_MARKER: Lane([
                create_call("kid"), observe_child(), text_result("done")]),
            CHILD_MARKER: Lane([
                tool_result(("echo", '{"word": "hi"}')),
                tool_result(("end", '{"answer": "found"}'))]),
        })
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
        view = await (await session.submit(request_id="r1", content="go")).wait()
        self.assertEqual(view, {"status": "completed", "output": "done"})
        parent = session._journal.records["conversation:main"]
        child = next(value for key, value in session._journal.records.items()
                     if key.startswith("conversation:child:"))
        context = self.contexts[0]
        self._assert_identity(context, session, child, "echo")
        self.assertEqual(context["arguments"], {"word": "hi"})
        self.assertGreaterEqual(context["generation"], 1)
        self.assertEqual(context["generation"], child["generation"])
        self.assertEqual(context["parentConversationId"],
                         parent["conversationId"])
        self.assertEqual(context["parentConversationId"],
                         child["parent"]["conversationId"])
        self.assertEqual(context["configurationKey"], child["target"])
        self.assertEqual(context["configurationKey"], "probe")
        self._assert_authorization_unchanged()
