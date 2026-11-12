"""Tool-call error details stay on the original call, receipt, and facts."""

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from solaris_agent import create_agent_server, define_interactive_channel, define_tool
from solaris_agent.core.conversation.delegation.message import require_material_read
from solaris_agent.core.tool.evidence import ref_for
from solaris_agent.errors import ServiceError

from .fakes import PRINCIPAL, PROVIDER, make_interactive_server
from .test_delegation import (CHILD_MARKER, DELEGATION, PARENT_MARKER,
                              Lane, RouterProtocol, create_call, text_result,
                              tool_result)
from .test_tools import ScriptProtocol, _ECHO_SCHEMA


SECRET = "sekret-value"
MATERIAL = "private-material-body"


def _echo(word):
    return tool_result(("echo", json.dumps({"word": word, "token": SECRET})))


class ToolErrorDetailTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-tool-details-")
        self.data_dir = Path(self._temp.name)
        self.server = None

    async def asyncTearDown(self):
        if self.server is not None:
            await self.server.close()
        self._temp.cleanup()

    def _tool(self, execute=None):
        def run(context):
            if execute is not None:
                return execute(context)
            return {"echo": context["arguments"]["word"]}

        return define_tool(name="echo", description="Echo one word.",
                           parameters=_ECHO_SCHEMA, execute=run, sources=["notes"])

    def _session(self, protocol, *, execute=None, authorize=None, limits=None):
        self.server = make_interactive_server(
            self.data_dir, protocol,
            authorize=authorize if authorize is not None else (lambda _access: True),
            tools=["echo"], registered=[self._tool(execute)], limits=limits)
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _calls(self, session, name):
        return [record for record in session._calls.values() if record["name"] == name]

    def _receipt(self, session, call):
        for message in session._journal.records.values():
            if (isinstance(message, dict) and message.get("role") == "tool"
                    and message.get("callRef") == call["callRef"]):
                return message
        raise AssertionError("missing receipt for " + call["callRef"])

    def _facts(self, session):
        return session.tool_facts(
            request_id="r1",
            conversation_id=session.conversation["conversationId"])["items"]

    async def test_argument_failures_name_the_field_and_use_a_json_receipt(self):
        protocol = ScriptProtocol([
            _echo(1),
            tool_result(("echo", "{}")),
            text_result("done")])
        session = self._session(protocol)
        result = await (await session.submit(request_id="r1", content="q")).wait()
        self.assertEqual(result, {"status": "completed", "output": "done"})
        calls = self._calls(session, "echo")
        self.assertEqual([call["status"] for call in calls], ["failed", "failed"])
        typed, missing = calls
        self.assertEqual(typed["error"]["details"], {
            "constraint": "arguments", "field": "$.word", "expected": "string"})
        self.assertEqual(missing["error"]["details"], {
            "constraint": "arguments", "field": "$.word", "expected": "string"})
        self.assertEqual(typed["error"]["message"], "Tool error: invalid-arguments.")
        for call in calls:
            body = json.loads(self._receipt(session, call)["content"])
            self.assertEqual(body["error"], call["error"])
            self.assertNotIn(SECRET, self._receipt(session, call)["content"])
        echoed = protocol.requests[1]["payload"]["messages"][-1]
        self.assertEqual(echoed["content"], self._receipt(session, typed)["content"])
        self.assertEqual([item["details"] for item in self._facts(session)],
                         [call["error"]["details"] for call in calls])

    async def test_source_read_denial_records_material_read_without_the_body(self):
        evidence = {"echo": SECRET}
        reference = ref_for(evidence)
        holder = []

        def authorize(access):
            session = holder[0] if holder else None
            reading = session is not None and any(
                call["name"] == "read_artifact" and call["status"] == "running"
                for call in session._calls.values())
            if (reading and access["action"] == "read"
                    and access.get("tool", {}).get("name") == "echo"):
                return False
            return True

        protocol = ScriptProtocol([
            tool_result(("echo", json.dumps({"word": SECRET}))),
            tool_result(("read_artifact", json.dumps({
                "artifactRef": reference, "offset": 0, "limit": 8}))),
            text_result("done")])
        session = self._session(protocol, authorize=authorize)
        holder.append(session)
        result = await (await session.submit(request_id="r1", content="q")).wait()
        self.assertEqual(result, {"status": "completed", "output": "done"})
        producer = self._calls(session, "echo")[-1]
        denied = self._calls(session, "read_artifact")[-1]
        self.assertEqual(denied["status"], "not-executed")
        self.assertEqual(denied["error"]["code"], "forbidden")
        self.assertEqual(denied["error"]["details"], {
            "constraint": "material-read",
            "sourceTool": "echo",
            "sourceCallRef": producer["callRef"],
            "conversationId": session.conversation["conversationId"]})
        rendered = json.dumps(denied["error"]["details"])
        self.assertNotIn(SECRET, rendered)
        self.assertNotIn(reference, rendered)
        body = json.loads(self._receipt(session, denied)["content"])
        self.assertEqual(body["error"]["details"], denied["error"]["details"])
        fact = next(item for item in self._facts(session)
                    if item["callRef"] == denied["callRef"])
        self.assertEqual(fact["details"], denied["error"]["details"])

    async def test_failure_without_details_keeps_the_legacy_receipt(self):
        def execute(_context):
            raise RuntimeError("credential=" + SECRET)

        protocol = ScriptProtocol([
            tool_result(("echo", json.dumps({"word": "hi"}))),
            text_result("done")])
        session = self._session(protocol, execute=execute)
        result = await (await session.submit(request_id="r1", content="q")).wait()
        self.assertEqual(result, {"status": "completed", "output": "done"})
        call = self._calls(session, "echo")[-1]
        self.assertEqual(call["error"], {
            "code": "tool-failed", "message": "Tool error: tool-failed."})
        self.assertNotIn("details", call["error"])
        self.assertEqual(self._receipt(session, call)["content"],
                         "Tool error: tool-failed.")
        fact = self._facts(session)[0]
        self.assertEqual(fact["code"], "tool-failed")
        self.assertNotIn("details", fact)
        self.assertNotIn(SECRET, json.dumps(fact))

    async def test_details_remain_readable_from_facts_after_a_cold_reopen(self):
        protocol = ScriptProtocol([
            tool_result(("echo", '{"word": false}')),
            text_result("done")])
        session = self._session(protocol)
        await (await session.submit(request_id="r1", content="q")).wait()
        original = self._facts(session)[0]["details"]
        session_id = session.session_id
        await self.server.close()
        self.server = make_interactive_server(
            self.data_dir, ScriptProtocol([]), tools=["echo"],
            registered=[self._tool()])
        restored = self.server.create_session(channel="chat", session_id=session_id,
                                              principal=PRINCIPAL)
        self.assertEqual(restored.tool_facts(
            request_id="r1",
            conversation_id=restored.conversation["conversationId"])["items"][0]["details"],
            original)
        self.assertEqual(original, {
            "constraint": "arguments", "field": "$.word", "expected": "string"})

    async def test_unknown_tool_uses_conversation_tools_without_arguments(self):
        protocol = ScriptProtocol([
            tool_result(("nope", json.dumps({"password": SECRET}))),
            text_result("done")])
        session = self._session(protocol)
        await (await session.submit(request_id="r1", content="q")).wait()
        call = next(record for record in session._calls.values()
                    if record["name"] == "nope")
        self.assertEqual(call["error"]["details"], {
            "constraint": "conversation-tools",
            "tool": "nope",
            "conversationId": session.conversation["conversationId"],
            "callRef": call["callRef"]})
        self.assertNotIn(SECRET, json.dumps(call["error"]))
        body = json.loads(self._receipt(session, call)["content"])
        self.assertEqual(body["error"]["details"]["constraint"], "conversation-tools")

    async def test_parallel_argument_failure_keeps_the_same_details(self):
        protocol = ScriptProtocol([
            tool_result(("echo", '{"missing": true}'), ("echo", '{"word": "ok"}')),
            text_result("done")])
        session = self._session(protocol, limits={"maxConcurrentTools": 2})
        result = await (await session.submit(request_id="r1", content="q")).wait()
        self.assertEqual(result["status"], "completed")
        failed = next(call for call in self._calls(session, "echo")
                      if call["status"] == "failed")
        self.assertEqual(failed["error"]["details"]["constraint"], "arguments")
        self.assertEqual(failed["error"]["details"]["field"], "$.word")
        self.assertEqual(json.loads(self._receipt(session, failed)["content"])["error"],
                         failed["error"])

    def _delegation(self, protocol, delegation):
        channel = define_interactive_channel(
            name="chat", version="1", model="prov/text",
            instructions=PARENT_MARKER, delegation=delegation)
        self.server = create_agent_server(
            data_dir=self.data_dir, channels=[channel], providers=[PROVIDER],
            authorize=lambda _access: True,
            resolve_credential=lambda *_args: "test-secret", protocol=protocol)
        return self.server.create_session(channel="chat", session_id=str(uuid4()),
                                          principal=PRINCIPAL)

    def _failed(self, session, code):
        return next(call for call in session._calls.values()
                    if call.get("error", {}).get("code") == code)

    async def test_target_generation_and_capacity_use_the_spec_vocabulary(self):
        protocol = RouterProtocol({
            PARENT_MARKER: Lane([
                create_call("a", target="missing", material=MATERIAL),
                text_result("done")]),
            CHILD_MARKER: Lane([])})
        session = self._delegation(protocol, DELEGATION)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        denied = self._failed(session, "delegation-target-not-allowed")
        self.assertEqual(denied["error"]["details"], {
            "constraint": "target", "target": "missing",
            "conversationId": session.conversation["conversationId"]})
        self.assertNotIn(MATERIAL, json.dumps(denied["error"]["details"]))
        self.assertEqual(json.loads(self._receipt(session, denied)["content"])["error"],
                         denied["error"])

        await self.server.close()
        self.server = None
        gate = asyncio.Event()

        def finish(_request):
            gate.set()
            return text_result("done")

        protocol = RouterProtocol({
            PARENT_MARKER: Lane([create_call("a", material=MATERIAL),
                                 create_call("b", material=MATERIAL), finish]),
            CHILD_MARKER: Lane([(gate, tool_result(("end", '{"answer": "ok"}')))])})
        bounded = {**DELEGATION, "maxChildren": 1}
        session = self._delegation(protocol, bounded)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        capacity = self._failed(session, "delegation-capacity")
        self.assertEqual(capacity["error"]["details"], {
            "constraint": "capacity", "limit": 1, "actual": 1,
            "conversationId": session.conversation["conversationId"]})
        self.assertNotIn(MATERIAL, json.dumps(capacity["error"]))

        await self.server.close()
        self.server = None
        protocol = RouterProtocol({
            PARENT_MARKER: Lane([
                create_call("a", material=MATERIAL),
                tool_result(("conversation_observe", json.dumps({"wait": True}))),
                text_result("done")]),
            CHILD_MARKER: Lane([
                tool_result(("conversation_create", json.dumps({
                    "key": "grand", "target": "probe", "material": MATERIAL}))),
                tool_result(("end", '{"answer": "ok"}'))])})
        shallow = {**DELEGATION, "maxGeneration": 1}
        session = self._delegation(protocol, shallow)
        self.assertEqual((await (await session.submit(
            request_id="r1", content="go")).wait())["status"], "completed")
        generation = self._failed(session, "delegation-generation-limit")
        child_id = next(iter(session._children.values())).conversation["conversationId"]
        self.assertEqual(generation["error"]["details"], {
            "constraint": "generation", "limit": 1, "actual": 2,
            "conversationId": child_id})
        self.assertNotIn(MATERIAL, json.dumps(generation["error"]))
        self.assertEqual(
            json.loads(self._receipt(session, generation)["content"])["error"]["details"],
            generation["error"]["details"])


class MaterialReadDetailTests(unittest.TestCase):
    def test_decided_delivery_denial_names_material_read_without_a_source(self):
        class Carrier:
            conversation = {"conversationId": "conv-1"}

            def _check(self, action):
                self.action = action
                raise ServiceError("forbidden")

        carrier = Carrier()
        with self.assertRaises(ServiceError) as raised:
            require_material_read(carrier)
        self.assertEqual(carrier.action, "read")
        self.assertEqual(raised.exception.code, "conversation-forbidden")
        self.assertEqual(raised.exception.details, {
            "constraint": "material-read", "conversationId": "conv-1"})
        self.assertNotIn(MATERIAL, json.dumps(raised.exception.details))

    def test_unknown_delivery_decision_is_not_rewritten(self):
        class Carrier:
            conversation = {"conversationId": "conv-1"}

            def _check(self, _action):
                raise ServiceError("authorization-unavailable")

        with self.assertRaises(ServiceError) as raised:
            require_material_read(Carrier())
        self.assertEqual(raised.exception.code, "authorization-unavailable")
        self.assertIsNone(raised.exception.details)
